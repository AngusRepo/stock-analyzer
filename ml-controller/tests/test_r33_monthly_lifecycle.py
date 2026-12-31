"""R33 monthly candidate lifecycle: gate, skipped steps, full-fit cutoff, pointers, captures."""
from __future__ import annotations

import asyncio
import hashlib
import inspect
import io
import json
from pathlib import Path

import numpy as np
import pytest

from services.alpha_model_roster import R33_MODELS

ROOT = Path(__file__).resolve().parents[1]
POINTER_TABLES = ("model_champion_pointers", "active8_ensemble_pointer_v1")


class Blob:
    def __init__(self, store, name):
        self.store, self.name = store, name

    def exists(self):
        return self.name in self.store

    def upload_from_string(self, data, content_type=None, if_generation_match=None):
        if if_generation_match == 0 and self.name in self.store:
            from google.api_core.exceptions import PreconditionFailed
            raise PreconditionFailed("exists")
        self.store[self.name] = data.encode() if isinstance(data, str) else data

    def download_as_bytes(self):
        return self.store[self.name]

    def download_as_text(self):
        return self.store[self.name].decode()


class Bucket:
    name = "bucket"

    def __init__(self, store=None):
        self.store = {} if store is None else store

    def blob(self, name):
        return Blob(self.store, name)

    def list_blobs(self, prefix="", match_glob=None):
        import fnmatch
        return [Blob(self.store, n) for n in sorted(self.store)
                if n.startswith(prefix) and (match_glob is None or fnmatch.fnmatchcase(n, match_glob))]


class Recorder:
    def __init__(self):
        self.sql = []

    def execute(self, sql, params=None, *args, **kwargs):
        self.sql.append(sql)
        return {"success": True}

    def query(self, sql, params=None, *args, **kwargs):
        self.sql.append(sql)
        return []


def _fake_deployment_epochs(manifest, models, read_json, **kwargs):
    from services.r33_full_fit_epochs import applicable_aliases
    aliases = applicable_aliases(models)
    return {
        a: {
            "fold_values": [3, 4, 4, 5, 6, 7, 9],
            "window_ids": list(range(7)),
            "metadata_sha256": [f"{i:064x}" for i in range(1, 8)],
            "epochs": 5,
        }
        for a in aliases
    }


def _rows(run_id="run-1"):
    from services.r33_full_fit_epochs import requires_fold_early_stop_epochs
    out = []
    for name in R33_MODELS:
        row = {"artifact_id": f"{name}:v1", "model_name": name, "version": "v1", "candidate_type": "oof_full_fit_release",
               "state": "offline_passed", "artifact_path": f"gs://b/{name}.bin", "metadata_path": f"gs://b/{name}.json",
               "checksum": "c" * 64, "training_run_id": run_id, "promotion_decision": "not_evaluated",
               "approval_state": "not_required"}
        if requires_fold_early_stop_epochs(name):
            row["offline_evidence_json"] = json.dumps({
                "registration": {
                    "metadata": {
                        "deployment_fit": {"performed": True, "epochs": 5},
                        "fit_report": {"mode": "full_fit", "full_fit_epochs": 5, "fold_early_stop_epochs": [3, 4, 4, 5, 6, 7, 9]},
                    },
                },
            })
        out.append(row)
    return out


def _assert_no_pointer_write(sqls):
    assert not [sql for sql in sqls if any(table in sql for table in POINTER_TABLES)]


def test_register_candidates_marks_one_row_per_release_model_for_wei_without_pointer_write(monkeypatch):
    from services import model_artifact_registry
    from services.r33_monthly_lifecycle import PROMOTION_DECISION, candidate_registry_complete, register_candidates
    recorder = Recorder()
    monkeypatch.setattr(model_artifact_registry, "d1_client", recorder)
    registry = register_candidates(_rows(), release_models=R33_MODELS, expected_run_id="run-1")
    assert registry["ensemble_candidate"] is None and set(registry["artifacts"]) == set(R33_MODELS)
    assert len(recorder.sql) == len(R33_MODELS) and all("INSERT INTO model_artifact_registry" in sql for sql in recorder.sql)
    _assert_no_pointer_write(recorder.sql)
    assert candidate_registry_complete(registry, R33_MODELS)
    assert not candidate_registry_complete({"status": "materialized"}, R33_MODELS)
    captured = []
    register_candidates(_rows(), release_models=R33_MODELS, expected_run_id="run-1", upsert=captured.append)
    assert {row["promotion_decision"] for row in captured} == {PROMOTION_DECISION}
    assert {row["candidate_type"] for row in captured} == {"oof_full_fit_release"}  # no new candidate_type
    with pytest.raises(RuntimeError, match="r33_candidate_sources_invalid"):
        register_candidates(_rows("other-run"), release_models=R33_MODELS, expected_run_id="run-1", upsert=captured.append)


def _plan():
    return {"status": "ready", "tree_models": [], "release_models": sorted(R33_MODELS), "promotion_eligible_models": [],
            "artifact_lifecycle_targets": [], "train_model_groups": ["tree"],
            "model_profile_schema_version": "active8-release-model-profiles-v7-r33-exo131", "promotion_evidence": {}}


def _patch_dispatch(monkeypatch):
    import routers.walk_forward as wf
    from services import active8_full_fit_reuse, r33_full_fit_epochs
    monkeypatch.setattr(wf, "build_oof_full_fit_dispatch_plan", lambda manifest: _plan())
    monkeypatch.setattr(active8_full_fit_reuse, "find_prior_full_fit_receipt", lambda **kwargs: None)
    monkeypatch.setattr(active8_full_fit_reuse, "full_fit_input_identity", lambda manifest, plan: {"id": 1})
    monkeypatch.setattr(r33_full_fit_epochs, "resolve_fold_early_stop_epochs", _fake_deployment_epochs)

    def aliases(**kwargs):
        raise AssertionError("candidate-only must not build the P3 ensemble or aliases")
    monkeypatch.setattr(wf, "_materialize_completed_oof_release_aliases", aliases)
    return wf


def test_candidate_only_full_fit_uses_latest_mature_signal_cutoff(monkeypatch):
    wf = _patch_dispatch(monkeypatch)
    from routers import retrain_trigger
    from services import training_source_preflight
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda bucket, **kw: {})
    seen = {}

    async def trigger(req, request=None):
        seen["request"] = req
        return {"status": "triggered", "run_id": "run-1"}
    monkeypatch.setattr(retrain_trigger, "trigger_universal_retrain", trigger)
    manifest = {"cohort_id": "c-r33", "end_date": "2026-10-20", "manifest_checksum": "m"}
    result = asyncio.run(wf.dispatch_oof_full_fit_training(
        manifest=manifest, knowledge_cutoff_date="2026-10-30", bucket=Bucket(), lifecycle_cadence="monthly",
        signal_date_max="2026-10-23", candidate_only=True))
    assert result["status"] == "dispatched" and result["retry_required"] is True
    assert seen["request"].signal_date_max == "2026-10-23"
    assert seen["request"].label_known_at_max == "2026-10-30"


@pytest.mark.parametrize("plan_extra,roster,lifecycle_only", [
    ({}, None, False),
    ({"release_models": ["GNN", "LightGBM", "TabM"], "deselected_models": ["ExtraTrees"]},
     ["LightGBM", "TabM", "GNN"], False),
    ({"release_models": ["GNN", "TabM"], "deselected_models": ["ExtraTrees", "LightGBM"], "train_model_groups": [],
      "artifact_lifecycle_targets": ["GNN", "TabM"], "feature_lineage_ready": True,
      "feature_consensus": {"artifact_checksum": "d" * 64, "selected_count": 40, "fold_count": 7, "min_votes": 4}},
     ["TabM", "GNN"], True),
])
def test_full_fit_request_carries_the_selected_roster_only_when_it_is_a_subset(monkeypatch, plan_extra, roster,
                                                                              lifecycle_only):
    wf = _patch_dispatch(monkeypatch)
    monkeypatch.setattr(wf, "build_oof_full_fit_dispatch_plan", lambda manifest, **_: {**_plan(), **plan_extra})
    from routers import retrain_trigger
    from services import training_source_preflight
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda bucket, **kw: {})
    seen = {}

    async def trigger(req, request=None):
        seen["request"] = req
        return {"status": "triggered", "run_id": "run-1"}
    monkeypatch.setattr(retrain_trigger, "trigger_universal_retrain", trigger)
    asyncio.run(wf.dispatch_oof_full_fit_training(
        manifest={"cohort_id": "c-r33", "end_date": "2026-10-20", "manifest_checksum": "m"},
        knowledge_cutoff_date="2026-10-30", bucket=Bucket(), lifecycle_cadence="monthly",
        signal_date_max="2026-10-23", candidate_only=True, release_models=roster or list(R33_MODELS)))
    assert seen["request"].release_roster == roster
    assert seen["request"].artifact_lifecycle_only is lifecycle_only
    if plan_extra.get("feature_lineage_ready"):  # a roster without trees still binds the consensus pool
        assert seen["request"].prebuilt_feature_pool_checksum == "d" * 64
        assert seen["request"].prebuilt_feature_pool_path.endswith("/full_fit/feature_pool.json")


def test_candidate_only_completion_registers_candidates_not_ensemble(monkeypatch):
    wf = _patch_dispatch(monkeypatch)
    from services import model_artifact_registry
    recorder = Recorder()
    monkeypatch.setattr(model_artifact_registry, "d1_client", recorder)

    class Learning:
        def query(self, sql, params=None, *args, **kwargs):
            recorder.sql.append(sql)
            return _rows()
    monkeypatch.setattr(wf, "LEARNING_D1_CLIENT", Learning())
    monkeypatch.setattr(wf, "OPS_D1_CLIENT", Recorder())
    bucket = Bucket()
    for name in R33_MODELS:
        bucket.store[f"gs://b/{name}.json"] = json.dumps({
            "deployment_fit": {"performed": True, "epochs": 5},
            "fit_report": {"mode": "full_fit", "full_fit_epochs": 5, "fold_early_stop_epochs": [3, 4, 4, 5, 6, 7, 9]},
        }).encode()
    bucket.blob("walk_forward/oof_cohorts/c-r33/full_fit/2026-10-30.json").upload_from_string(json.dumps(
        {"run_id": "run-1", "attempt": 1, "status": "dispatched", "cohort_id": "c-r33",
         "knowledge_cutoff_date": "2026-10-30"}))
    result = asyncio.run(wf.dispatch_oof_full_fit_training(
        manifest={"cohort_id": "c-r33", "end_date": "2026-10-23"}, knowledge_cutoff_date="2026-10-30", bucket=bucket,
        lifecycle_cadence="monthly", candidate_only=True))
    assert result["status"] == "completed"
    assert result["release_registry"]["promotion_decision"] == "r33_candidate_pending_wei"
    _assert_no_pointer_write(recorder.sql)
    # The immutable receipt short-circuits a replay without re-registering.
    again = asyncio.run(wf.dispatch_oof_full_fit_training(
        manifest={"cohort_id": "c-r33", "end_date": "2026-10-23"}, knowledge_cutoff_date="2026-10-30", bucket=bucket,
        lifecycle_cadence="monthly", candidate_only=True))
    assert again["reason"] == "immutable_full_fit_receipt_complete"


def _manifest():
    return {"cohort_id": "c-r33", "model_set": list(R33_MODELS), "test_window_days": 21, "end_date": "2026-10-23",
            "manifest_checksum": "m" * 64, "sequence_gcs_prefix": "seq", "windows": [],
            "prep_gcs_prefix": "universal/prep-c/", "prep_manifest": {"manifest_checksum": "p" * 64},
            "aggregate": {"per_model_promotion_evidence": {m: _release_evidence() for m in R33_MODELS}}}


def _release_evidence(folds=7):
    return {"schema_version": "model-cpcv-evidence-v1", "method": "outer_purged_walk_forward_rank_ic",
            "folds": folds, "decision": "PASS"}


FEES = {"commission": 0.001425, "tax": 0.003, "dayTradeTax": 0.0015, "minCommission": 20}


def _trading_config(*, degraded=False, fees=FEES, source="worker_admin_config"):
    from services.trading_config_loader import TradingConfigContract, TradingConfigLoadResult
    config = {} if fees is None else {"fees": fees}
    return TradingConfigLoadResult(config=config, contract=TradingConfigContract(
        source=source, raw_present=True, degraded=degraded, missing_sections=[], defaulted_sections=[]))


class Learning:
    """learning-db fake: the roster selection evidence row (INSERT ... ON CONFLICT DO NOTHING + read-back)."""

    def __init__(self):
        self.rows, self.sql = {}, []

    def execute(self, sql, params=None, *args, **kwargs):
        self.sql.append(sql)
        if "INSERT INTO r33_roster_selection_v1" in sql:
            assert "ON CONFLICT(cohort_id) DO NOTHING" in sql
            self.rows.setdefault(params[0], list(params))
        return {"success": True}

    def query(self, sql, params=None, *args, **kwargs):
        self.sql.append(sql)
        if "FROM r33_roster_selection_v1" in sql:
            row = self.rows.get(params[0])
            return [{"receipt_checksum": row[8], "manifest_checksum": row[1], "status": row[4],
                     "selected_json": row[5]}] if row else []
        return []


def _selection_receipt(kw, selected):
    from services import r33_roster_selection as sel
    status = "selected" if selected else "fail_closed"
    return {"schema_version": sel.SCHEMA, "rule": sel.rule(), "seed": kw["seed"], "candidates": list(kw["candidates"]),
            "folds": ["w0"], "gate": {"signal_days": 0, "rw_family": [],
                                      "models": {m: {"model_name": m} for m in kw["candidates"]}},
            "passed_per_model": list(selected), "selected": list(selected) if selected else [],
            "composite": {"models": list(selected), "passed": bool(selected)}, "status": status,
            "reasons": [] if selected else ["no_candidate_passed"], "serving_at_selection": kw["serving"],
            "serving_kept": None if selected else kw["serving"], "nested_report": None}


def _patch_lifecycle(monkeypatch, *, checks_status="pass", full_fit=None, manifest=None, trading_config=None,
                     selected=None, precheck=None):
    from services import active8_oof_cohort_materializer as mat, l4_oof_index_receipt, l4_oof_lifecycle
    from services import r33_calibration_job, r33_monthly_lifecycle as life, r33_oof_checks, training_source_preflight
    from services import trading_config_loader
    import polars as pl
    import routers.walk_forward as wf
    calls = {"dispatch": [], "persist": 0}
    seen_oof = {}

    async def block_precheck(payload):
        seen_oof.setdefault("precheck_payloads", []).append(payload)
        if callable(precheck):
            return await precheck(payload)
        return {"schema_version": life.BLOCK_PRECHECK_SCHEMA, "through": payload["through"],
                "prep_manifest_checksum": payload["dataset_snapshot"]["manifest_checksum"], "gcs_bucket": "bucket",
                "results": {alias: (precheck or {}).get(alias) for alias in payload["aliases"]}}
    monkeypatch.setattr(life, "BLOCK_PRECHECK_CALL", block_precheck)
    monkeypatch.setattr(mat, "load_verified_oof_manifest", lambda path, **kw: (manifest or _manifest(), b""))
    monkeypatch.setattr(training_source_preflight, "require_oof_training_sources", lambda bucket, manifest: {})
    preds = [{"prediction_date": "2026-10-20", "symbol": "2330", "market_segment": "TWSE", "model_name": m,
              "raw_score": 0.1, "target_return": 0.01, "label_known_date": "2026-10-27", "fold_id": "w0"} for m in R33_MODELS]
    monkeypatch.setattr(mat, "load_oof_prediction_rows", lambda manifest, bucket: preds)
    monkeypatch.setattr(l4_oof_index_receipt, "reuse_index", lambda manifest, bucket, client: None)
    monkeypatch.setattr(l4_oof_index_receipt, "seal_index", lambda manifest, index, bucket, client: None)

    def persist(**kwargs):
        calls["persist"] += 1
        return {"status": "ready", "prediction_dates": 1, "min_date": "2026-10-20", "max_date": "2026-10-23"}
    monkeypatch.setattr(l4_oof_lifecycle, "persist_base_index", persist)
    monkeypatch.setattr(life, "load_raw_open_close", lambda bucket, prefix, start: (
        pl.DataFrame({"date": ["2026-10-20", "2026-10-21"], "symbol": ["2330", "2330"], "open": [100.0, 111.0],
                      "close": [100.0, 110.0]}), {"rows": 2}))
    from services import r33_full_fit_epochs, r33_roster_selection as sel
    monkeypatch.setattr(r33_full_fit_epochs, "resolve_fold_early_stop_epochs", _fake_deployment_epochs)
    monkeypatch.setattr(sel, "load_challenger_oof", lambda manifest, bucket: ([], {}))
    monkeypatch.setattr(sel, "family_attestations", lambda manifest, bucket: {
        m: {"w0": {"test_start": "2026-10-02", "train_label_known_max": "2026-10-01"}} for m in R33_MODELS})

    def select(**kw):
        seen_oof["selection_runs"] = seen_oof.get("selection_runs", 0) + 1
        seen_oof["selection_kwargs"] = kw
        return _selection_receipt(kw, list(R33_MODELS) if selected is None else list(selected))
    monkeypatch.setattr(sel, "select_roster", select)
    monkeypatch.setattr(r33_calibration_job, "load_l2_pool", lambda query, start, end: ({"2026-10-20": {"2330"}}, {"days": 1}))
    loaded = trading_config or _trading_config()
    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", lambda: loaded)

    from services import pit_certification
    receipt = {"receipt": {"capture": "c", "contract_version": "pit-availability-contract-v1"}, "receipt_sha256": "r" * 64}

    def checks(**kwargs):
        seen_oof["frame"] = kwargs["oof"]
        seen_oof["round_trip_cost"] = kwargs["round_trip_cost"]
        seen_oof["pit_certification"] = kwargs["pit_certification"]
        seen_oof["checks_runs"] = seen_oof.get("checks_runs", 0) + 1
        # Same contract as r33_oof_checks: no receipt or a binding reason fails pit_vintage.
        attached = kwargs["pit_certification"]
        passed = attached is not None and not kwargs.get("pit_binding_reasons")
        result = {**{name: {"passed": checks_status == "pass"} for name in ("leakage", "inversion", "tail_guard")},
                  "pit_vintage": {"passed": passed, "receipt_sha256": (attached or {}).get("receipt_sha256")}}
        return {"schema_version": r33_oof_checks.SCHEMA,
                "status": "pass" if all(c["passed"] for c in result.values()) else "fail", "checks": result}
    monkeypatch.setattr(r33_oof_checks, "run_checks", checks)
    def bound(bucket, *, sequence_gcs_prefix, prep_gcs_prefixes=(), contract=None):
        seen_oof["pit_bound"] = {"sequence": sequence_gcs_prefix, "preps": list(prep_gcs_prefixes)}
        if seen_oof.get("unreadable"):
            raise ValueError("Expecting value: line 1 column 1 (char 0)")
        attached, extra = seen_oof["receipt"], list(seen_oof.get("binding_reasons") or ())
        if attached is None:
            return {"certified": False, "reasons": ["receipt_missing"], "attached": None}
        return {"certified": not extra, "reasons": extra, "binding_reasons": extra,
                "receipt_sha256": attached["receipt_sha256"], "attached": attached}
    monkeypatch.setattr(pit_certification, "verify_bound_receipt", bound)
    seen_oof["receipt"] = receipt
    monkeypatch.setattr(r33_calibration_job, "fit_calibration",
                        lambda **kw: {"schema": "cal", "cost": kw["round_trip_cost"], "min_block_weight": kw["min_block_weight"]})

    async def dispatch(**kwargs):
        calls["dispatch"].append(kwargs)
        return full_fit
    monkeypatch.setattr(wf, "dispatch_oof_full_fit_training", dispatch)
    return calls, seen_oof


def _run(bucket, cadence="monthly", poll_only=False, calendar=None, learning=None):
    from services.r33_monthly_lifecycle import run_r33_monthly_lifecycle
    return asyncio.run(run_r33_monthly_lifecycle(
        manifest_path="walk_forward/oof_cohorts/c-r33/manifest.json", cohort_id="c-r33", as_of="2026-10-30",
        cadence=cadence, calendar={"mature_max_date": "2026-10-23"} if calendar is None else calendar, dry_run=False, poll_only=poll_only,
        bucket=bucket, client=Recorder(), ops_query=lambda *a: [], learning_client=learning or Learning()))


def test_non_monthly_cadence_is_skipped_without_work(monkeypatch):
    calls, _ = _patch_lifecycle(monkeypatch)
    result = _run(Bucket(), cadence="daily")
    assert result["status"] == "skipped" and result["training_dispatched"] is False
    assert calls == {"dispatch": [], "persist": 0}


def test_failed_oof_checks_never_dispatch_full_fit(monkeypatch):
    calls, seen = _patch_lifecycle(monkeypatch, checks_status="fail")
    bucket = Bucket()
    result = _run(bucket)
    assert result["status"] == "failed" and result["reason"] == "r33_oof_checks_failed"
    assert calls["dispatch"] == [] and result["training_dispatched"] is False
    assert seen["frame"].filter(seen["frame"]["entry_limit_up"]).height == len(R33_MODELS)  # 111/100 open gap
    assert "r33/monthly_candidates/c-r33/oof_checks.json" in bucket.store
    assert "r33/monthly_candidates/c-r33/bundle.json" not in bucket.store


def _pit_scope(**changes):
    return {"dataset": {"deployment_fit": {"input_scope": {
        "point_in_time_vintage_certified": True, "pit_certification_sha256": "r" * 64,
        "pit_contract_version": "pit-availability-contract-v1", **changes}}}}


def _registry_with_metadata(bucket, **per_model):
    artifacts = {m: {"artifact_id": f"{m}:v1", "checksum": "c" * 64, "metadata_path": f"meta/{m}.json"}
                 for m in R33_MODELS}
    for m in R33_MODELS:
        bucket.store[f"meta/{m}.json"] = json.dumps(per_model.get(m, _pit_scope())).encode()
    return {"status": "r33_candidates_registered", "promotion_decision": "r33_candidate_pending_wei",
            "training_run_id": "run-1", "artifacts": artifacts, "ensemble_candidate": None}


def test_passing_checks_seal_a_candidate_bundle(monkeypatch):
    from services.r33_monthly_lifecycle import CALIBRATION_COST_OWNER
    bucket = Bucket()
    registry = _registry_with_metadata(bucket)
    artifacts = registry["artifacts"]
    calls, _ = _patch_lifecycle(monkeypatch, full_fit={"status": "completed", "retry_required": False, "release_registry": registry})
    result = _run(bucket)
    assert result["status"] == "materialized" and result["promoted"] is False and result["serving_pointer_changed"] is False
    assert calls["dispatch"][0]["signal_date_max"] == "2026-10-23"
    assert calls["dispatch"][0]["candidate_only"] is True and calls["dispatch"][0]["allow_new_dispatch"] is True
    bundle = json.loads(bucket.store["r33/monthly_candidates/c-r33/bundle.json"])
    # Wei 12/1: 2 x 0.1425% x 0.25 + 0.3% = 0.37125% (fees from trading:config, discount from FEE_TERMS).
    assert bundle["status"] == "sealed" and bundle["calibration"]["cost"] == pytest.approx(0.0037125)
    assert bundle["calibration_contract"]["round_trip_cost"] == bundle["calibration"]["cost"]
    assert bundle["calibration_contract"]["round_trip_cost_receipt"] == {
        "round_trip_cost": pytest.approx(0.0037125), "owner": CALIBRATION_COST_OWNER, "source": "worker_admin_config",
        "commission": 0.001425, "tax": 0.003, "discount_factor": 0.25}
    assert bundle["calibration"]["min_block_weight"] == bundle["calibration_contract"]["min_block_days"] == 1.0
    assert bundle["artifacts"] == artifacts and bundle["serving_pointer_changed"] is False
    assert bundle["full_fit_signal_date_max"] == bundle["mature_max_date"] == "2026-10-23"
    assert result["r33_candidate_bundle"]["checksum"] == hashlib.sha256(bucket.store["r33/monthly_candidates/c-r33/bundle.json"]).hexdigest()
    assert result["physical_prediction_coverage"]["max_date"] == "2026-10-23"
    # Replays reuse both write-once receipts.
    assert _run(bucket)["r33_candidate_bundle"] == result["r33_candidate_bundle"]
    # The full-fit carries the PIT receipt the checks verified (C28-02 C6).
    assert calls["dispatch"][0]["pit_certification"]["receipt_sha256"] == "r" * 64
    # The bundle records the gate that admitted it and the receipt it was verified against.
    assert bundle["oof_checks"]["status"] == "pass" and bundle["oof_checks"]["pit_certification_sha256"] == "r" * 64
    # The roster is passed down explicitly (the selection will hand its S here), never read from R33_MODELS.
    assert calls["dispatch"][0]["release_models"] == tuple(R33_MODELS)


def test_a_fail_closed_selection_never_runs_checks_or_dispatches(monkeypatch):
    calls, seen = _patch_lifecycle(monkeypatch, selected=[])
    bucket, learning = Bucket(), Learning()
    result = _run(bucket, learning=learning)
    assert result["status"] == "failed" and result["reason"] == "r33_roster_selection_fail_closed"
    assert calls["dispatch"] == [] and result["training_dispatched"] is False and "checks_runs" not in seen
    assert result["full_fit_dispatch"] == {"status": "not_dispatched", "reason": "r33_roster_selection_fail_closed"}
    assert "r33/monthly_candidates/c-r33/oof_checks.json" not in bucket.store
    sealed = json.loads(bucket.store["r33/monthly_candidates/c-r33/roster_selection.json"])
    assert sealed["status"] == "fail_closed" and sealed["selected"] == [] and sealed["reasons"] == ["no_candidate_passed"]
    # The evidence row still lands, so Grafana shows why nothing was selected.
    row = learning.rows["c-r33"]
    assert row[4] == "fail_closed" and json.loads(row[5]) == [] and row[8] == result["r33_roster_selection"]["checksum"]


@pytest.mark.parametrize("evidence", [None, {"folds": 7}])
def test_a_candidate_without_release_evidence_stops_the_run_before_anything_is_sealed(monkeypatch, evidence):
    """A cohort from a Modal build that wrote no challenger_promotion_evidence, and S has a challenger: the
    full-fit release plan would block S after the receipt and checks were sealed (the month lost). The
    lifecycle checks S before sealing it, seals nothing, and the cohort can be rebuilt."""
    from services import r33_roster_selection as sel
    manifest = _manifest()
    if evidence is not None:
        manifest["aggregate"]["challenger_promotion_evidence"] = {"LightGBM_MKT0": evidence}
    calls, seen = _patch_lifecycle(monkeypatch, selected=["LightGBM", "LightGBM_MKT0"], manifest=manifest)
    rows = [{"prediction_date": "2026-10-20", "symbol": "2330", "model_name": "LightGBM_MKT0", "raw_score": 0.2,
             "target_return": 0.0, "fold_id": "w0"}]
    monkeypatch.setattr(sel, "load_challenger_oof", lambda manifest, bucket: (rows, {
        "LightGBM_MKT0": {"w0": {"test_start": "2026-10-02", "train_label_known_max": "2026-10-01"}}}))
    bucket, learning = Bucket(), Learning()
    result = _run(bucket, learning=learning)
    assert result["status"] == "failed" and result["reason"] == "r33_release_evidence_missing"
    assert result["release_evidence_gaps"] == {
        "LightGBM_MKT0": "release_evidence_missing" if evidence is None else "release_evidence_invalid"}
    assert result["full_fit_dispatch"] == {"status": "not_dispatched", "reason": "r33_release_evidence_missing"}
    unsealed = result["unsealed_selection"]
    assert unsealed["selected"] == ["LightGBM", "LightGBM_MKT0"] and len(unsealed["receipt_sha256"]) == 64
    assert unsealed["inputs"]["gate_cost"]["round_trip_cost"] == 0.00585
    assert seen["selection_runs"] == 1 and "checks_runs" not in seen
    assert calls["dispatch"] == [] and result["training_dispatched"] is False
    assert not [k for k in bucket.store if k.startswith("r33/monthly_candidates/")] and learning.rows == {}


def test_a_challenger_without_evidence_outside_s_does_not_stop_the_month(monkeypatch):
    """Only S needs release evidence (as the full-fit plan): a ready challenger that failed the gate does not."""
    from services import r33_roster_selection as sel
    calls, seen = _patch_lifecycle(monkeypatch, checks_status="fail", selected=["LightGBM"])
    rows = [{"prediction_date": "2026-10-20", "symbol": "2330", "model_name": "LightGBM_MKT0", "raw_score": 0.2,
             "target_return": 0.0, "fold_id": "w0"}]
    monkeypatch.setattr(sel, "load_challenger_oof", lambda manifest, bucket: (rows, {
        "LightGBM_MKT0": {"w0": {"test_start": "2026-10-02", "train_label_known_max": "2026-10-01"}}}))
    bucket = Bucket()
    result = _run(bucket)
    assert result["reason"] == "r33_oof_checks_failed" and "release_evidence_gaps" not in result
    assert "r33/monthly_candidates/c-r33/roster_selection.json" in bucket.store


def test_the_selection_receipt_is_write_once_and_seeded_by_the_manifest(monkeypatch):
    from services import r33_roster_selection as sel
    from services.alpha_model_roster import R33_CANDIDATE_MODELS
    calls, seen = _patch_lifecycle(monkeypatch, checks_status="fail", selected=["LightGBM", "ExtraTrees"])
    bucket, learning = Bucket(), Learning()
    first = _run(bucket, learning=learning)
    kw = seen["selection_kwargs"]
    assert kw["candidates"] == R33_CANDIDATE_MODELS and kw["seed"] == sel.selection_seed("m" * 64)
    assert kw["attestations"]["LightGBM"]["w0"]["train_label_known_max"] == "2026-10-01"
    sealed = bucket.store["r33/monthly_candidates/c-r33/roster_selection.json"]
    assert first["r33_roster_selection"]["checksum"] == hashlib.sha256(sealed).hexdigest()
    # A rerun reads the sealed receipt; the gate is not re-rolled even if the inputs moved.
    _patch_lifecycle(monkeypatch, checks_status="fail", selected=["TabM"])
    second = _run(bucket, learning=learning)
    assert bucket.store["r33/monthly_candidates/c-r33/roster_selection.json"] == sealed
    assert second["r33_roster_selection"]["selected"] == ["LightGBM", "ExtraTrees"]
    assert sum("INSERT INTO r33_roster_selection_v1" in q for q in learning.sql) == 2 and len(learning.rows) == 1


def test_the_selected_roster_is_what_the_checks_and_full_fit_run_on(monkeypatch):
    bucket = Bucket()
    registry = _registry_with_metadata(bucket)
    registry["artifacts"] = {m: a for m, a in registry["artifacts"].items() if m in ("LightGBM", "ExtraTrees")}
    calls, seen = _patch_lifecycle(monkeypatch, selected=["LightGBM", "ExtraTrees"],
                                   full_fit={"status": "completed", "retry_required": False, "release_registry": registry})
    result = _run(bucket)
    assert calls["dispatch"][0]["release_models"] == ("LightGBM", "ExtraTrees")
    # The full-fit rows are registered under the sealed receipt (the registry's only performance gate).
    sealed = bucket.store["r33/monthly_candidates/c-r33/roster_selection.json"]
    assert calls["dispatch"][0]["selection_stamp"] == {
        "schema_version": "r33-roster-selection-stamp-v1", "cohort_id": "c-r33", "manifest_checksum": "m" * 64,
        "receipt_path": "r33/monthly_candidates/c-r33/roster_selection.json",
        "receipt_checksum": hashlib.sha256(sealed).hexdigest()}
    report = json.loads(bucket.store["r33/monthly_candidates/c-r33/oof_checks.json"])
    assert report["roster"] == ["LightGBM", "ExtraTrees"]
    assert result["r33_roster_selection"]["status"] == "selected"


def test_a_selection_evidence_row_for_another_receipt_fails(monkeypatch):
    _patch_lifecycle(monkeypatch, checks_status="fail")
    learning = Learning()
    learning.rows["c-r33"] = ["c-r33", "m" * 64, "2026-10-23", "s", "selected", "[]", "{}", "p", "x" * 64]
    with pytest.raises(ValueError, match="r33_roster_selection_evidence_row_mismatch"):
        _run(Bucket(), learning=learning)
    # Same receipt checksum, another decision stored: also a mismatch.
    bucket, good = Bucket(), Learning()
    _run(bucket, learning=good)
    good.rows["c-r33"][4] = "fail_closed"
    with pytest.raises(ValueError, match="r33_roster_selection_evidence_row_mismatch"):
        _run(bucket, learning=good)


def test_a_selection_receipt_for_another_manifest_fails(monkeypatch):
    _patch_lifecycle(monkeypatch, checks_status="fail")
    bucket = Bucket()
    _run(bucket)
    path = "r33/monthly_candidates/c-r33/roster_selection.json"
    bucket.store[path] = json.dumps({**json.loads(bucket.store[path]), "manifest_checksum": "z" * 64}).encode()
    with pytest.raises(ValueError, match="r33_roster_selection_receipt_mismatch"):
        _run(bucket)


def test_roster_fold_receipts_drop_folds_with_an_unattested_member():
    from services.r33_monthly_lifecycle import roster_fold_receipts
    att = {"A": {"w0": {"test_start": "2026-09-01", "train_label_known_max": "2026-08-20"},
                 "w1": {"test_start": "2026-10-01", "train_label_known_max": "2026-09-20"}},
           "B": {"w0": {"test_start": "2026-09-01", "train_label_known_max": "2026-08-25"},
                 "w1": {"test_start": "2026-10-01", "train_label_known_max": None}},
           "C": {"w0": {"test_start": "2026-09-01", "train_label_known_max": "2026-08-25", "status": "not_ready"}}}
    got = roster_fold_receipts(att, ("A", "B"), ["w0", "w1"])
    assert got == [{"fold_id": "w0", "test_start": "2026-09-01", "train_label_known_max": "2026-08-25",
                    "per_model": {"A": "2026-08-20", "B": "2026-08-25"}}]
    assert [r["fold_id"] for r in roster_fold_receipts(att, ("A",), ["w0", "w1"])] == ["w0", "w1"]
    assert roster_fold_receipts(att, ("A", "C"), ["w0"]) == []
    # Disagreeing test starts cannot share one receipt.
    att["B"]["w0"]["test_start"] = "2026-09-02"
    assert roster_fold_receipts(att, ("A", "B"), ["w0"]) == []


@pytest.mark.parametrize("metadata", [{}, _pit_scope(point_in_time_vintage_certified=False),
                                      _pit_scope(pit_certification_sha256="s" * 64), _pit_scope(pit_contract_version=None),
                                      {"a": _pit_scope(), "b": _pit_scope(pit_contract_version="v0")}, None])
def test_a_full_fit_artifact_without_the_pit_binding_is_not_sealed(monkeypatch, metadata):
    # e.g. an older trainer image that dropped pit_certification / pit_contract_version.
    bucket = Bucket()
    first = sorted(R33_MODELS)[0]
    registry = _registry_with_metadata(bucket, **{first: metadata})
    if metadata is None:
        bucket.store[f"meta/{first}.json"] = b"not json"
    _patch_lifecycle(monkeypatch, full_fit={"status": "completed", "retry_required": False, "release_registry": registry})
    result = _run(bucket)
    assert result["status"] == "failed" and result["reason"] == "r33_full_fit_pit_metadata_missing"
    assert result["full_fit_dispatch"]["pit_metadata_missing"] == [first]
    assert "r33/monthly_candidates/c-r33/bundle.json" not in bucket.store


@pytest.mark.parametrize("sealed", [{}, {"pit_vintage": {"passed": True}},
                                    {"leakage": {"passed": True}, "inversion": {"passed": True}}])
def test_sealed_checks_missing_a_required_check_fail_closed(monkeypatch, sealed):
    from services import r33_oof_checks
    calls, _ = _patch_lifecycle(monkeypatch, full_fit={"status": "completed", "retry_required": False})
    bucket = Bucket()
    bucket.store["r33/monthly_candidates/c-r33/oof_checks.json"] = json.dumps(
        {"manifest_checksum": _manifest()["manifest_checksum"], "gate_cost": {"round_trip_cost": 0.00585},
         "result": {"schema_version": r33_oof_checks.SCHEMA, "status": "pass", "checks": sealed}}).encode()
    result = _run(bucket)
    assert result["status"] == "failed" and result["reason"] == "r33_oof_checks_failed" and calls["dispatch"] == []


@pytest.mark.parametrize("change", ["missing", "unbound", "unreadable", "replaced", "pre_gate_checks"])
def test_the_pit_gate_is_reverified_on_every_run(monkeypatch, change):
    from services import r33_oof_checks
    calls, seen = _patch_lifecycle(monkeypatch, full_fit={"status": "completed", "retry_required": False})
    bucket = Bucket()
    # Checks sealed earlier (current schema, so the cost line is in them): without a pit_vintage
    # entry, or against the original receipt. Receipts older than the cost line are stale (X11).
    gate = {name: {"passed": True} for name in ("leakage", "inversion", "tail_guard")}
    if change != "pre_gate_checks":
        gate["pit_vintage"] = {"passed": True, "receipt_sha256": "r" * 64}
    bucket.store["r33/monthly_candidates/c-r33/oof_checks.json"] = json.dumps(
        {"manifest_checksum": _manifest()["manifest_checksum"], "gate_cost": {"round_trip_cost": 0.00585},
         "result": {"schema_version": r33_oof_checks.SCHEMA, "status": "pass", "checks": gate}}).encode()
    if change == "missing":
        seen["receipt"] = None
    if change == "unbound":
        seen["binding_reasons"] = ["lane_manifest_changed:daily_price"]
    if change == "unreadable":  # a stored receipt that is not JSON fails the gate, not the job
        seen["unreadable"] = True
    if change == "replaced":  # a regenerated receipt for the same capture
        seen["receipt"] = {"receipt": {"capture": "c", "contract_version": "pit-availability-contract-v1", "generated_at": "later"},
                           "receipt_sha256": "s" * 64}
    result = _run(bucket)
    assert result["r33_oof_checks"]["pit_certified"] is (change in ("replaced", "pre_gate_checks"))
    if change in ("missing", "unbound", "unreadable"):
        assert result["status"] == "failed" and result["reason"] == "r33_pit_certification_unbound"
        assert calls["dispatch"] == [] and result["training_dispatched"] is False
        assert result["r33_oof_checks"]["status"] == "fail" and result["r33_oof_checks"]["sealed_status"] == "pass"
        if change == "unreadable":
            assert result["pit_certification"]["reasons"] == [
                "receipt_unreadable:ValueError:Expecting value: line 1 column 1 (char 0)"]
    else:
        # The full-fit carries the receipt verified now, not the one recorded at seal time.
        assert calls["dispatch"][0]["pit_certification"] == seen["receipt"]
    assert "checks_runs" not in seen  # sealed checks are never re-run



@pytest.mark.parametrize("missing", ["receipt", "binding"])
def test_a_failed_pit_check_is_sealed_and_recovers_once_the_receipt_binds(monkeypatch, missing):
    windows = [{"window_id": 0, "source_prep_gcs_prefix": "universal/prep/w0"},
               {"window_id": 1, "source_prep_gcs_prefix": "universal/prep/w1"}]
    calls, seen = _patch_lifecycle(monkeypatch, full_fit={"status": "completed", "retry_required": False},
                                   manifest={**_manifest(), "prep_gcs_prefix": "universal/prep/full", "windows": windows})
    if missing == "receipt":
        seen["receipt"] = None
    else:
        seen["binding_reasons"] = ["prep_not_built_under_contract:universal/prep/w0"]
    bucket = Bucket()
    result = _run(bucket)
    assert result["status"] == "failed" and result["reason"] == "r33_pit_certification_unbound"
    assert calls["dispatch"] == [] and result["r33_oof_checks"]["pit_certified"] is False
    # The OOF checks are sealed regardless, so leakage/inversion/tail-guard cannot be re-rolled.
    sealed = bucket.store["r33/monthly_candidates/c-r33/oof_checks.json"]
    assert result["r33_oof_checks"]["checksum"] == hashlib.sha256(sealed).hexdigest()
    # Every prep the cohort trained on is bound: the full-fit prep and each window's source prep.
    assert seen["pit_bound"] == {"sequence": "seq", "preps": ["universal/prep/full", "universal/prep/w0", "universal/prep/w1"]}
    seen["receipt"], seen["binding_reasons"] = {"receipt": {"capture": "c", "contract_version": "pit-availability-contract-v1"},
                                                "receipt_sha256": "r" * 64}, []
    result = _run(bucket)
    assert bucket.store["r33/monthly_candidates/c-r33/oof_checks.json"] == sealed and seen["checks_runs"] == 1
    assert calls["dispatch"][0]["pit_certification"]["receipt_sha256"] == "r" * 64
    # The file still says fail (its pit_vintage is from seal time); the gate applied now passed.
    assert result["r33_oof_checks"]["sealed_status"] == "fail" and result["r33_oof_checks"]["status"] == "pass"
    assert result["r33_oof_checks"]["pit_certification_sha256"] == "r" * 64


def test_checks_cost_line_reads_trading_config_fees_not_the_calibration_cost(monkeypatch):
    from services.r33_monthly_lifecycle import GATE_COST_OWNER
    _, seen = _patch_lifecycle(monkeypatch, checks_status="fail")
    bucket = Bucket()
    _run(bucket)
    # The gate keeps the full fees serving charges; the discount only reaches the calibration.
    assert seen["round_trip_cost"] == pytest.approx(0.00585)
    report = json.loads(bucket.store["r33/monthly_candidates/c-r33/oof_checks.json"])
    assert report["gate_cost"] == {"round_trip_cost": pytest.approx(0.00585), "owner": GATE_COST_OWNER,
                                   "source": "worker_admin_config", "commission": 0.001425, "tax": 0.003}
    # A different KV fee schedule moves the cost line with it (no copy of 0.585% in code).
    _, seen = _patch_lifecycle(monkeypatch, checks_status="fail", trading_config=_trading_config(
        fees={"commission": 0.0005, "tax": 0.0015}))
    _run(Bucket())
    assert seen["round_trip_cost"] == pytest.approx(0.0025)


def test_calibration_cost_is_the_fee_terms_discounted_round_trip(monkeypatch):
    from services import r33_monthly_lifecycle as lifecycle, strategy_ab, trading_config_loader
    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", lambda: _trading_config())
    factor = strategy_ab.FEE_TERMS["discount_factor"]
    assert factor == 0.25  # Wei 12/1: 2.5 discount, single owner of the rebate terms
    cost = lifecycle.calibration_round_trip_cost()
    assert cost["round_trip_cost"] == pytest.approx(2 * 0.001425 * factor + 0.003) == pytest.approx(0.0037125)
    assert cost["owner"] == lifecycle.CALIBRATION_COST_OWNER and cost["discount_factor"] == factor
    # A different FEE_TERMS factor moves it; 1.0 (no discount) is the full gate cost.
    for moved, expected in ((0.5, 0.004425), (1, 0.00585)):
        monkeypatch.setitem(strategy_ab.FEE_TERMS, "discount_factor", moved)
        assert lifecycle.calibration_round_trip_cost()["round_trip_cost"] == pytest.approx(expected)
    # The old 18 bps constant and a KV discount field are gone from the lifecycle.
    source = inspect.getsource(lifecycle)
    assert not hasattr(lifecycle, "ROUND_TRIP_COST") and "0.0018" not in source and "18 bps" not in source
    assert "commissionDiscountFactor" not in source


@pytest.mark.parametrize("factor,reason", [
    (None, "r33_calibration_cost_discount_missing"),
    ("0.25", "r33_calibration_cost_discount_invalid"),
    (True, "r33_calibration_cost_discount_invalid"),
    (0, "r33_calibration_cost_discount_invalid"),
    (-0.25, "r33_calibration_cost_discount_invalid"),
    (1.5, "r33_calibration_cost_discount_invalid"),
    (float("nan"), "r33_calibration_cost_discount_invalid"),
])
def test_missing_or_invalid_discount_fails_closed_before_any_sealed_step(monkeypatch, factor, reason):
    from services import strategy_ab
    if factor is None:
        monkeypatch.delitem(strategy_ab.FEE_TERMS, "discount_factor")
    else:
        monkeypatch.setitem(strategy_ab.FEE_TERMS, "discount_factor", factor)
    calls, seen = _patch_lifecycle(monkeypatch, full_fit={"status": "completed", "retry_required": False})
    bucket = Bucket()
    with pytest.raises(ValueError, match="^" + reason + "$"):
        _run(bucket)
    # No fallback to the full commission: nothing is selected, checked, dispatched or sealed.
    assert "frame" not in seen and "selection_runs" not in seen and calls["dispatch"] == []
    assert not [path for path in bucket.store if path.startswith("r33/monthly_candidates/")]


@pytest.mark.parametrize("trading_config,reason", [
    (dict(degraded=True, source="direct_kv_worker_fallback"), "r33_gate_cost_contract_degraded:direct_kv_worker_fallback"),
    (dict(fees=None), "r33_gate_cost_fees_missing"),
    (dict(fees={"commission": 0.001425}), "r33_gate_cost_fees_missing"),
    (dict(fees={"commission": "0.001425", "tax": 0.003}), "r33_gate_cost_fees_invalid"),
    (dict(fees={"commission": True, "tax": 0.003}), "r33_gate_cost_fees_invalid"),
    (dict(fees={"commission": -0.001, "tax": 0.008}), "r33_gate_cost_fees_invalid"),
    (dict(fees={"commission": float("nan"), "tax": 0.003}), "r33_gate_cost_fees_invalid"),
    (dict(fees={"commission": 0.0, "tax": 0.0}), "r33_round_trip_cost_invalid"),
    (dict(fees={"commission": 0.4, "tax": 0.3}), "r33_round_trip_cost_invalid"),
])
def test_unusable_cost_owner_fails_closed_before_checks_are_sealed(monkeypatch, trading_config, reason):
    calls, seen = _patch_lifecycle(monkeypatch, full_fit={"status": "completed", "retry_required": False},
                                   trading_config=_trading_config(**trading_config))
    bucket = Bucket()
    with pytest.raises(ValueError, match="^" + reason.replace(".", r"\.") + "$"):
        _run(bucket)
    assert "frame" not in seen and calls["dispatch"] == []
    assert "r33/monthly_candidates/c-r33/oof_checks.json" not in bucket.store
    # The lifecycle now stops at the calibration cost read; the gate's own read fails the same way.
    from services.r33_monthly_lifecycle import gate_round_trip_cost
    with pytest.raises(ValueError, match="^" + reason.replace(".", r"\.") + "$"):
        gate_round_trip_cost()


@pytest.mark.parametrize("calendar", [{}, {"mature_max_date": None}, {"oof_max_date": "2026-10-23"}])
def test_missing_mature_max_date_fails_closed_before_full_fit(monkeypatch, calendar):
    calls, _ = _patch_lifecycle(monkeypatch, full_fit={"status": "completed", "retry_required": False})
    bucket = Bucket()
    result = _run(bucket, calendar=calendar)
    assert result["status"] == "failed" and result["reason"] == "r33_mature_max_date_missing"
    assert calls["dispatch"] == [] and result["training_dispatched"] is False
    assert "r33/monthly_candidates/c-r33/bundle.json" not in bucket.store


def test_pending_full_fit_requests_continuation(monkeypatch):
    calls, _ = _patch_lifecycle(monkeypatch, full_fit={"status": "pending", "retry_required": True, "reason": "modal_full_fit_still_running"})
    result = _run(Bucket(), poll_only=True)
    assert result["status"] == "pending" and result["dependency_retry_required"] is True
    assert calls["dispatch"][0]["allow_new_dispatch"] is False


def test_fold_receipts_require_every_model_attestation():
    from services.r33_monthly_lifecycle import fold_receipts
    store, metrics = {}, {}
    for name in R33_MODELS:
        # both attestation spellings are accepted; the fold's receipt takes the latest one
        split = {"training_label_known_max": "2026-10-01"} if name == "GNN" else {"train_label_known_max": "2026-10-02"}
        buf = io.BytesIO()
        np.savez(buf, metadata=np.array(json.dumps({"model_name": name, "split_metadata": split})))
        store[f"a/{name}"] = buf.getvalue()
        metrics[name] = {"oof_artifact": f"a/{name}", "artifact_checksum": hashlib.sha256(buf.getvalue()).hexdigest()}
    manifest = {"model_set": list(R33_MODELS), "windows": [{"window_id": 3, "test_range": ["2026-10-09", "2026-10-30"], "model_metrics": metrics}]}
    receipts = fold_receipts(manifest, Bucket(store))
    assert receipts[0]["fold_id"] == "w3" and receipts[0]["train_label_known_max"] == "2026-10-02"
    buf = io.BytesIO()
    np.savez(buf, metadata=np.array(json.dumps({"model_name": "TabM", "split_metadata": {}})))
    store["a/TabM"] = buf.getvalue()
    metrics["TabM"]["artifact_checksum"] = hashlib.sha256(buf.getvalue()).hexdigest()
    assert fold_receipts(manifest, Bucket(store)) == []  # unattested fold: leakage check fails it
    for name, split in (("TabM", {"train_label_known_max": "2026-10-02"}), ("GNN", {"train_end": "2026-09-30"})):
        buf = io.BytesIO()
        np.savez(buf, metadata=np.array(json.dumps({"model_name": name, "split_metadata": split})))
        store[f"a/{name}"] = buf.getvalue()
        metrics[name]["artifact_checksum"] = hashlib.sha256(buf.getvalue()).hexdigest()
    assert fold_receipts(manifest, Bucket(store)) == []  # train_end alone is not an attestation


PIT = "9" * 64


def _full_fit_metadata(**fit):
    """The 11/9 full-fit metadata shape (no split_metadata; attestation in deployment_fit)."""
    scope = {"signal_date_max": "2026-10-29", "label_known_at_max": "2026-11-05", "scope": "explicit_full_fit_samples",
             "point_in_time_vintage_certified": True, "pit_contract_version": "pit-availability-contract-v1",
             "pit_certification_sha256": PIT}
    return {"model_name": "LightGBM", "deployment_fit": {
        "method": "full_known_history_refit_after_validation", "label_known_date_max": "2026-11-05",
        "knowledge_cutoff_date": "2026-11-05", "input_scope": scope, "performed": True, **fit}}


def _sequence_full_fit_metadata(model_name, **trainer):
    """timexer_job / neuralforecast_sequence_runtime full-fit shapes: the scope is top level."""
    scope = {"signal_date_max": "2026-10-29", "label_known_at_max": "2026-11-05", "scope": "explicit_full_fit_samples",
             "point_in_time_vintage_certified": True, "pit_contract_version": "pit-availability-contract-v1",
             "pit_certification_sha256": PIT}
    if model_name == "TimeXer":
        return {"model_name": model_name, "input_scope": scope, "deployment_fit": {
            "performed": True, "method": "purged_inner_epoch_then_full_train_refit",
            "training_label_known_max": "2026-11-04", **trainer}}
    scope.update({"actual_signal_date_max": "2026-10-28", "actual_label_known_at_max": "2026-11-04", **trainer})
    return {"model_name": model_name, "input_scope": scope, "deployment_fit": {
        "performed": True, "method": "full_known_history_refit_after_chronological_validation", "series": 10}}


@pytest.mark.parametrize("model", ["TimeXer", "PatchTST", "iTransformer"])
def test_full_fit_label_attestation_reads_each_sequence_trainer_shape(model):
    from services.r33_monthly_lifecycle import full_fit_label_known_max
    meta = _sequence_full_fit_metadata(model)
    assert full_fit_label_known_max(meta, model_name=model, knowledge_cutoff_date="2026-11-05", pit_certification_sha256=PIT) == "2026-11-04"
    key = "training_label_known_max" if model == "TimeXer" else "actual_label_known_at_max"
    # The trainer value never exceeds the controller's scope ceiling.
    over = _sequence_full_fit_metadata(model, **{key: "2026-11-06"})
    with pytest.raises(ValueError, match="full_fit_label_known_max_after_cutoff"):
        full_fit_label_known_max(over, model_name=model, knowledge_cutoff_date="2026-11-05", pit_certification_sha256=PIT)
    with pytest.raises(ValueError, match="full_fit_label_known_max_exceeds_scope:2026-11-06>2026-11-05"):
        full_fit_label_known_max(over, model_name=model, knowledge_cutoff_date="2026-11-07", pit_certification_sha256=PIT)
    # Uncertified or another receipt: fail closed.
    meta["input_scope"]["point_in_time_vintage_certified"] = False
    with pytest.raises(ValueError, match="full_fit_scope_not_pit_certified"):
        full_fit_label_known_max(meta, model_name=model, knowledge_cutoff_date="2026-11-05", pit_certification_sha256=PIT)
    with pytest.raises(ValueError, match="full_fit_scope_pit_receipt_mismatch"):
        full_fit_label_known_max(_sequence_full_fit_metadata(model), model_name=model, knowledge_cutoff_date="2026-11-05",
                                 pit_certification_sha256="8" * 64)
    # A sequence artifact read with the cross-sectional shape (scope inside deployment_fit) is not certified.
    moved = _sequence_full_fit_metadata(model)
    moved["deployment_fit"]["input_scope"] = moved.pop("input_scope")
    with pytest.raises(ValueError, match="full_fit_scope_not_pit_certified"):
        full_fit_label_known_max(moved, model_name=model, knowledge_cutoff_date="2026-11-05", pit_certification_sha256=PIT)


def test_full_fit_label_attestation_reads_challengers_like_their_base_trainer():
    from services.r33_monthly_lifecycle import full_fit_label_known_max
    meta = {**_full_fit_metadata(), "model_name": "LightGBM_MKT0"}
    assert full_fit_label_known_max(meta, model_name="LightGBM_MKT0", knowledge_cutoff_date="2026-11-05", pit_certification_sha256=PIT) == "2026-11-05"


def test_full_fit_label_attestation_reads_deployment_fit():
    from services.r33_monthly_lifecycle import _artifact_train_label_known_max, full_fit_label_known_max
    meta = _full_fit_metadata()
    assert full_fit_label_known_max(meta, model_name="LightGBM", knowledge_cutoff_date="2026-11-05", pit_certification_sha256=PIT) == "2026-11-05"
    assert full_fit_label_known_max(meta, model_name="LightGBM", knowledge_cutoff_date="2026-11-06", pit_certification_sha256=PIT) == "2026-11-05"
    assert _artifact_train_label_known_max(meta) is None    # the fold reader keeps its own contract
    only_trainer = _full_fit_metadata()
    del only_trainer["deployment_fit"]["input_scope"]["label_known_at_max"]
    assert full_fit_label_known_max(only_trainer, model_name="LightGBM", knowledge_cutoff_date="2026-11-05", pit_certification_sha256=PIT) == "2026-11-05"
    only_scope = _full_fit_metadata(label_known_date_max=None)
    assert full_fit_label_known_max(only_scope, model_name="LightGBM", knowledge_cutoff_date="2026-11-05", pit_certification_sha256=PIT) == "2026-11-05"


def test_full_fit_trainer_labels_may_sit_below_the_scope_ceiling():
    from services.r33_monthly_lifecycle import full_fit_label_known_max
    below = _full_fit_metadata(label_known_date_max="2026-11-03")    # scope ceiling 2026-11-05
    assert full_fit_label_known_max(below, model_name="LightGBM", knowledge_cutoff_date="2026-11-05", pit_certification_sha256=PIT) == "2026-11-03"
    equal = _full_fit_metadata(label_known_date_max="2026-11-05")
    assert full_fit_label_known_max(equal, model_name="LightGBM", knowledge_cutoff_date="2026-11-05", pit_certification_sha256=PIT) == "2026-11-05"


def test_full_fit_label_attestation_binds_the_model_and_an_iso_cutoff():
    from services.r33_monthly_lifecycle import full_fit_label_known_max
    with pytest.raises(ValueError, match="full_fit_metadata_model_mismatch"):
        full_fit_label_known_max(_full_fit_metadata(), model_name="TabM", knowledge_cutoff_date="2026-11-05", pit_certification_sha256=PIT)
    for pit in ("8" * 64, "", None):
        with pytest.raises(ValueError, match="full_fit_scope_pit_receipt_mismatch"):
            full_fit_label_known_max(_full_fit_metadata(), model_name="LightGBM", knowledge_cutoff_date="2026-11-05",
                                     pit_certification_sha256=pit)
    for cutoff in ("2026-11-05T23:59", "9999", None):
        with pytest.raises(ValueError, match="full_fit_knowledge_cutoff_not_a_date"):
            full_fit_label_known_max(_full_fit_metadata(), model_name="LightGBM", knowledge_cutoff_date=cutoff, pit_certification_sha256=PIT)


@pytest.mark.parametrize("mutate,reason", [
    (lambda m: m["deployment_fit"].update(performed=False), "full_fit_not_performed"),
    (lambda m: m["deployment_fit"].pop("performed"), "full_fit_not_performed"),
    (lambda m: m["deployment_fit"].update(performed="true"), "full_fit_not_performed"),
    (lambda m: m.pop("deployment_fit"), "full_fit_not_performed"),
    (lambda m: m["deployment_fit"]["input_scope"].update(point_in_time_vintage_certified=False),
     "full_fit_scope_not_pit_certified"),
    (lambda m: m["deployment_fit"].pop("input_scope"), "full_fit_scope_not_pit_certified"),
    (lambda m: (m["deployment_fit"].update(label_known_date_max=None),
                m["deployment_fit"]["input_scope"].pop("label_known_at_max")), "full_fit_label_known_max_missing"),
    # the trainer never saw a label the controller's scope did not hand it
    (lambda m: m["deployment_fit"]["input_scope"].update(label_known_at_max="2026-11-04"),
     "full_fit_label_known_max_exceeds_scope:2026-11-05>2026-11-04"),
    # a scope ceiling past the cutoff blocks even when the trainer value is inside it
    (lambda m: (m["deployment_fit"].update(label_known_date_max="2026-11-03"),
                m["deployment_fit"]["input_scope"].update(label_known_at_max="2026-11-06")),
     "full_fit_label_known_max_after_cutoff"),
    (lambda m: m["deployment_fit"]["input_scope"].update(label_known_at_max="2026-11-05T09:00"),
     "full_fit_label_known_max_not_a_date"),
    (lambda m: m["deployment_fit"].update(label_known_date_max=20261105), "full_fit_label_known_max_not_a_date"),
    (lambda m: (m["deployment_fit"].update(label_known_date_max="2026-11-06"),
                m["deployment_fit"]["input_scope"].update(label_known_at_max="2026-11-06")),
     "full_fit_label_known_max_after_cutoff"),
    (lambda m: (m["deployment_fit"].update(label_known_date_max="2026-11-05T09:00"),
                m["deployment_fit"]["input_scope"].update(label_known_at_max="2026-11-05T09:00")),
     "full_fit_label_known_max_not_a_date"),
])
def test_full_fit_label_attestation_fails_closed(mutate, reason):
    from services.r33_monthly_lifecycle import full_fit_label_known_max
    meta = _full_fit_metadata()
    mutate(meta)
    with pytest.raises(ValueError, match=reason):
        full_fit_label_known_max(meta, model_name="LightGBM", knowledge_cutoff_date="2026-11-05", pit_certification_sha256=PIT)
    with pytest.raises(ValueError, match="full_fit_not_performed"):
        full_fit_label_known_max(None, model_name="LightGBM", knowledge_cutoff_date="2026-11-05", pit_certification_sha256=PIT)


def test_r33_routing_gates_in_walk_forward():
    import routers.walk_forward as wf
    from services.formal_feature_contract import EXO131_PROFILE, R33_PROFILE
    assert wf._oof_test_sessions(R33_PROFILE) == 21 and wf._oof_test_sessions(EXO131_PROFILE) == wf.OOF_TEST_SESSIONS
    source = (ROOT / "routers" / "walk_forward.py").read_text(encoding="utf-8")
    assert source.count("(TIMEXER_EXO_PROFILE_SCHEMA, EXO131_PROFILE, R33_PROFILE)") == 2  # single_b gates
    gate = source.index('"reason": "r33_cohort_monthly_owner_only"')
    assert source.index("parent_manifest = parent[1] if parent is not None else {}") < gate < source.index("cohort_version = OOF_COHORT_ID_VERSION")
    r33_branch = source.index("from services.r33_monthly_lifecycle import run_r33_monthly_lifecycle")
    assert r33_branch < source.index("if new_distribution or uses_native_l4(manifest):")
    assert 'if manifest.get("model_profile_schema_version") == R33_PROFILE:' in source[r33_branch - 300:r33_branch]


def test_latest_manifest_hides_r33_unless_requested(monkeypatch):
    import routers.walk_forward as wf
    from services.formal_feature_contract import R33_PROFILE
    monkeypatch.setattr(wf, "_oof_forward_parent_contract", lambda *a, **k: {"ready": True})
    sha = "a" * 40
    common = {"status": "ready", "generation_mode": "purged_oof", "prep_manifest": {"producer_source_sha": sha}}
    store = {"walk_forward/oof_cohorts/old/manifest.json": json.dumps({**common, "end_date": "2026-10-01"}).encode(),
             "walk_forward/oof_cohorts/r33/manifest.json": json.dumps({**common, "end_date": "2026-10-23",
                                                                       "model_profile_schema_version": R33_PROFILE}).encode()}
    assert wf._latest_ready_oof_manifest(Bucket(store))[0].endswith("old/manifest.json")
    assert wf._latest_ready_oof_manifest(Bucket(store), model_profile_schema_version=R33_PROFILE)[0].endswith("r33/manifest.json")


def test_r33_prep_prefix_never_mixes_with_exo131(monkeypatch):
    import routers.walk_forward as wf
    from services.training_policy import R33_PREP_SUFFIX
    monkeypatch.setattr(wf, "_runtime_source_sha", lambda: "s")
    base = {"schema_version": next(iter(wf._OOF_PREP_SCHEMAS)), "status": "ready", "target_semantic_version": wf._OOF_TARGET_SEMANTIC_VERSION,
            "feature_semantic_version": "f", "feature_imputation_semantic": wf.OOF_FEATURE_IMPUTATION_SEMANTIC_VERSION,
            "producer_source_sha": "s", "roundtrip_cost_bps": 18.0}
    store = {"universal/canonical_adjusted/a/prep/manifest.json": json.dumps({**base, "signal_date_max": "2026-10-20", "output_gcs_prefix": "p-expanded1280"}).encode(),
             "universal/canonical_adjusted/b/prep/manifest.json": json.dumps({**base, "signal_date_max": "2026-10-23", "output_gcs_prefix": "p-expanded1280" + R33_PREP_SUFFIX}).encode()}
    assert wf._latest_canonical_prep_prefix(Bucket(store), expanded_history=True, expected_feature_semantic="f") == "p-expanded1280"
    assert wf._latest_canonical_prep_prefix(Bucket(store), expanded_history=True, expected_feature_semantic="f",
                                            required_suffix=R33_PREP_SUFFIX) == "p-expanded1280" + R33_PREP_SUFFIX


def _aux_manifest(capture, end, fields, sealed=True, sha=None):
    payload = {"schema_version": "finlab-training-auxiliary-single-capture-v1", "capture_id": capture, "end_date": end,
               "fields": {f: {"sha256": sha or hashlib.sha256(f"{capture}{f}".encode()).hexdigest()} for f in fields}}
    if sealed:
        payload["sealed_raw_source_sha256"] = "d" * 64
    return json.dumps(payload).encode()


AUX_ROOT = "raw/finlab"
PRICE = {"capture_manifest_path": f"{AUX_ROOT}/cap-p/raw/daily_price_full_vintage/manifest.json"}


def _aux_path(capture):
    return f"{AUX_ROOT}/{capture}/raw/training_auxiliary_full_vintage/manifest.json"


def test_each_auxiliary_field_uses_its_latest_content_addressed_capture():
    from services.training_auxiliary_capture import FIELDS, select_field_captures
    store = {_aux_path("cap-a"): _aux_manifest("cap-a", "2026-10-01", FIELDS),
             _aux_path("cap-b"): _aux_manifest("cap-b", "2026-10-29", ("margin_balance", "pe")),
             _aux_path("cap-c"): _aux_manifest("cap-c", "2026-10-30", ("revenue",), sealed=False),
             _aux_path("cap-d"): _aux_manifest("cap-d", "2026-11-02", FIELDS)}
    selected = select_field_captures(Bucket(store), price_capture=PRICE, run_date="2026-10-30")
    assert selected["margin_balance"]["capture_id"] == "cap-b" and selected["pe"]["capture_id"] == "cap-b"
    # Unsealed manifests qualify by per-field sha256; the sealed receipt is recorded, not required.
    assert selected["revenue"]["capture_id"] == "cap-c" and selected["revenue"]["sealed_raw_source_sha256"] is None
    assert selected["eps"]["capture_id"] == "cap-a" and selected["eps"]["sealed_raw_source_sha256"] == "d" * 64
    assert selected["eps"]["capture_manifest_sha256"] == hashlib.sha256(store[_aux_path("cap-a")]).hexdigest()
    assert all(v["end_date"] <= "2026-10-30" for v in selected.values())  # future cap-d ignored
    with pytest.raises(ValueError, match="root_auxiliary_field_capture_missing:short_balance"):
        select_field_captures(Bucket({_aux_path("cap-b"): store[_aux_path("cap-b")]}), price_capture=PRICE, run_date="2026-10-30")


def test_price_capture_own_auxiliary_wins_same_day_tie():
    from services.training_auxiliary_capture import FIELDS, select_field_captures
    # A root-level capture (not under the backfill parent) is still found via its own path.
    own = "r25-full/raw/training_auxiliary_full_vintage/manifest.json"
    price = {"capture_manifest_path": "r25-full/raw/daily_price_full_vintage/manifest.json"}
    store = {own: _aux_manifest("zz-full", "2026-10-30", FIELDS, sealed=False)}
    assert {v["capture_id"] for v in select_field_captures(Bucket(store), price_capture=price, run_date="2026-10-30").values()} == {"zz-full"}
    store = {_aux_path("cap-p"): _aux_manifest("a-full", "2026-10-30", FIELDS, sealed=False),
             _aux_path("finlab-v4-daily-z"): _aux_manifest("finlab-v4-daily-z", "2026-10-30", ("margin_balance", "pe"))}
    selected = select_field_captures(Bucket(store), price_capture=PRICE, run_date="2026-10-30")
    assert {v["capture_id"] for v in selected.values()} == {"a-full"}


def test_corrupt_latest_field_checksum_fails_closed_without_older_fallback():
    from services.training_auxiliary_capture import FIELDS, select_field_captures
    store = {_aux_path("cap-a"): _aux_manifest("cap-a", "2026-10-01", FIELDS),
             _aux_path("cap-b"): _aux_manifest("cap-b", "2026-10-29", ("revenue",), sha="not-a-sha")}
    with pytest.raises(ValueError, match="root_auxiliary_field_checksum_invalid:revenue"):
        select_field_captures(Bucket(store), price_capture=PRICE, run_date="2026-10-30")


def test_loader_rejects_field_parquet_bytes_that_mismatch_selected_sha():
    from services.training_auxiliary_capture import FIELDS, load_training_auxiliary_capture, select_field_captures
    store = {_aux_path("cap-a"): _aux_manifest("cap-a", "2026-10-01", FIELDS, sealed=False),
             f"{AUX_ROOT}/cap-a/raw/training_auxiliary_full_vintage/margin_balance.parquet": b"tampered"}
    bucket = Bucket(store)
    selected = select_field_captures(bucket, price_capture=PRICE, run_date="2026-10-30")
    with pytest.raises(ValueError, match="root_auxiliary_checksum_mismatch:margin_balance"):
        load_training_auxiliary_capture(bucket, price_capture={**PRICE, "capture_id": "cap-p"}, stock_rows=[],
                                        prices_map={"2330": [{"date": "2026-10-30"}]}, prior_ts={}, prior_chips={},
                                        run_date="2026-10-30", field_captures=selected)


def _per_field_proof(store, run_date="2026-10-30"):
    from services.training_auxiliary_capture import select_field_captures
    selected = select_field_captures(Bucket(store), price_capture=PRICE, run_date=run_date)
    keys = ("capture_id", "capture_manifest_path", "capture_manifest_sha256", "sealed_raw_source_sha256", "end_date")
    return {"schema_version": "training-auxiliary-capture-binding-v2-per-field", "capture_id": "cap-p",
            "field_captures": {k: {key: v[key] for key in keys} for k, v in selected.items()},
            "fields": {k: {"sha256": v["meta"]["sha256"]} for k, v in selected.items()}}


def test_v2_per_field_preflight_accepts_unsealed_and_rejects_tampering():
    from services.training_auxiliary_capture import FIELDS
    from services.training_source_preflight import verify_per_field_auxiliary
    store = {_aux_path("cap-a"): _aux_manifest("cap-a", "2026-10-01", FIELDS),
             _aux_path("cap-b"): _aux_manifest("cap-b", "2026-10-29", ("margin_balance", "pe"), sealed=False)}
    proof = _per_field_proof(store)
    verify_per_field_auxiliary(Bucket(store), proof, capture_id="cap-p")
    assert proof["field_captures"]["pe"]["sealed_raw_source_sha256"] is None

    def rejects(mutate, code, bucket_store=store):
        bad = json.loads(json.dumps(proof))
        mutate(bad)
        with pytest.raises(ValueError, match=code):
            verify_per_field_auxiliary(Bucket(bucket_store), bad, capture_id="cap-p")

    rejects(lambda p: p.update(capture_id="other"), "training_source_auxiliary_binding_required")
    rejects(lambda p: p["field_captures"].pop("eps"), "training_source_auxiliary_binding_required")
    # One field's bound sha differs from its own latest capture manifest.
    rejects(lambda p: p["fields"]["pe"].update(sha256="e" * 64), "training_source_auxiliary_field_binding_required:pe")
    rejects(lambda p: p["field_captures"]["pe"].update(capture_manifest_sha256="0" * 64), "training_source_auxiliary_manifest_mismatch:pe")
    rejects(lambda p: p["field_captures"]["pe"].update(sealed_raw_source_sha256="d" * 64), "training_source_auxiliary_owner_identity_mismatch:pe")
    rejects(lambda p: p["field_captures"]["eps"].update(end_date="2026-10-30"), "training_source_auxiliary_owner_identity_mismatch:eps")
    # The manifest bytes changed after binding (e.g. rewritten capture): manifest sha no longer matches.
    rewritten = {**store, _aux_path("cap-b"): _aux_manifest("cap-b", "2026-10-29", ("margin_balance", "pe"), sha="f" * 64)}
    rejects(lambda p: None, "training_source_auxiliary_manifest_mismatch:margin_balance", rewritten)


def _seal_r33_sequence(store, run, *, date_max, start, sessions, created, source_rows=None):
    """Seal a sequence plus its price capture manifest; `sessions` is the official-calendar count."""
    from services.active8_prep_lifecycle import SEQUENCE_PREFIX, _manifest_checksum
    prefix = SEQUENCE_PREFIX + run
    batch = f"{prefix}/prep/batch_0.npz"
    store[batch] = run.encode()
    price_root = f"finlab/v4/backfill/{run}/raw/daily_price_full_vintage"
    store[price_root + "/manifest.json"] = json.dumps({"capture_id": run, "end_date": date_max,
                                                      "sessions": sessions, "start": start}).encode()
    manifest = {"status": "ready", "contract": "sequence_records_v3", "output_gcs_prefix": prefix, "batch_count": 1,
                "created_at": created, "summary": {"date_min": start, "date_max": date_max},
                "lane_reports": [{"lane": "daily_price", "source_rows": source_rows or sessions,
                                  "source_uri": {"capture_id": run, "close": f"gs://bucket/{price_root}/adj_close.parquet"}}],
                "output_checksums": {batch: hashlib.sha256(run.encode()).hexdigest()}}
    manifest["manifest_checksum"] = _manifest_checksum(manifest)
    store[f"{prefix}/prep/sequence_manifest.json"] = json.dumps(manifest).encode()
    return prefix


@pytest.fixture
def official_calendar(monkeypatch):
    """Stand-in for verify_training_calendar: reads the counts sealed in the fake price manifest."""
    from services import training_session_calendar

    def verify(bucket, *, price_capture):
        raw = bucket.blob(price_capture["capture_manifest_path"]).download_as_bytes()
        assert hashlib.sha256(raw).hexdigest() == price_capture["capture_manifest_sha256"]
        meta = json.loads(raw)
        if meta.get("sessions") is None:
            raise ValueError("training_calendar_official_required")
        assert meta["capture_id"] == price_capture["capture_id"]
        return {"start": meta["start"], "end": meta["end_date"], "sessions": meta["sessions"], "calendar_sha256": "c" * 64}
    monkeypatch.setattr(training_session_calendar, "verify_training_calendar", verify)


def test_r33_required_history_is_the_full_consumed_window():
    from services import active8_prep_lifecycle as lifecycle
    # resolve_history 1280 rows + 252 warmup; 464 = 252 + 60 + 21 x 7 + 5 stays as a documented floor.
    assert lifecycle._r33_required_price_sessions() == 1532
    assert lifecycle._r33_minimum_runnable_price_sessions() == 464


def test_r33_long_vintage_wins_and_daily_or_r25_length_fail_closed(official_calendar):
    from services import active8_prep_lifecycle as lifecycle
    store = {}
    _seal_r33_sequence(store, "finlab-v4-daily-20261030-1", date_max="2026-10-30", start="2023-10-31",
                       sessions=729, created="2026-10-30T12:00:00+00:00")
    _seal_r33_sequence(store, "r25-like-20261030", date_max="2026-10-30", start="2023-04-06",
                       sessions=855, created="2026-10-30T13:00:00+00:00")
    _seal_r33_sequence(store, "finlab-v4-daily-20261029-1", date_max="2026-10-29", start="2019-01-02",
                       sessions=1900, created="2026-10-31T12:00:00+00:00")
    with pytest.raises(lifecycle.Active8PrepDependencyPending) as exc:
        lifecycle._r33_sequence_selection(Bucket(store), "2026-11-01")
    assert exc.value.reason == "r33_sequence_history_insufficient"
    seen = {c["capture_id"]: c["price_sessions"] for c in exc.value.evidence["candidates"]}
    assert seen["finlab-v4-daily-20261030-1"] == 729 and seen["r25-like-20261030"] == 855
    assert seen["finlab-v4-daily-20261029-1"] is None  # stale: never evaluated, never selected
    full = _seal_r33_sequence(store, "finlab-v4-3y-r33full-20261030", date_max="2026-10-30", start="2020-05-04",
                              sessions=1576, created="2026-10-30T08:00:00+00:00")
    prefix, _, evidence = lifecycle._r33_sequence_selection(Bucket(store), "2026-11-01")
    assert prefix == evidence["selected_sequence_gcs_prefix"] == full
    assert evidence["selected_capture_id"] == "finlab-v4-3y-r33full-20261030"
    assert evidence["required_price_sessions"] == 1532 and evidence["minimum_runnable_price_sessions"] == 464
    by_id = {c["capture_id"]: c for c in evidence["candidates"]}
    assert (by_id["finlab-v4-3y-r33full-20261030"]["price_start_date"], by_id["finlab-v4-3y-r33full-20261030"]["price_sessions"]) == ("2020-05-04", 1576)
    # The non-R33 selector ranks by created_at on the same date but never takes a 3y training run (KD-23).
    assert lifecycle._latest_immutable_sequence(Bucket(store), "2026-11-01")[0].endswith("r25-like-20261030")
    late = _seal_r33_sequence(store, "finlab-v4-3y-r33full-20261030b", date_max="2026-10-30", start="2020-05-04",
                              sessions=1576, created="2026-10-31T08:00:00+00:00")
    assert lifecycle._r33_sequence_selection(Bucket(store), "2026-11-01")[0] == late
    assert lifecycle._latest_immutable_sequence(Bucket(store), "2026-11-01")[0].endswith("r25-like-20261030")


def test_r33_session_count_comes_from_official_calendar_not_source_rows(official_calendar):
    from services import active8_prep_lifecycle as lifecycle
    store = {}
    # Wide frame has extra non-session rows: 1540 rows but only 1531 verified sessions.
    _seal_r33_sequence(store, "short-by-one", date_max="2026-10-30", start="2020-08-01",
                       sessions=1531, source_rows=1540, created="2026-10-30T00:00:00+00:00")
    with pytest.raises(lifecycle.Active8PrepDependencyPending):
        lifecycle._r33_sequence_selection(Bucket(store), "2026-11-01")
    exact = _seal_r33_sequence(store, "exact", date_max="2026-10-30", start="2020-07-31",
                               sessions=1532, source_rows=1532, created="2026-10-29T00:00:00+00:00")
    assert lifecycle._r33_sequence_selection(Bucket(store), "2026-11-01")[0] == exact
    # A capture whose calendar cannot be verified is ineligible, never estimated from source_rows.
    store2 = {}
    _seal_r33_sequence(store2, "no-calendar", date_max="2026-10-30", start="2019-01-02",
                       sessions=None, source_rows=1900, created="2026-10-30T00:00:00+00:00")
    with pytest.raises(lifecycle.Active8PrepDependencyPending) as exc:
        lifecycle._r33_sequence_selection(Bucket(store2), "2026-11-01")
    assert "training_calendar_official_required" in exc.value.evidence["candidates"][0]["calendar_error"]


def test_r33_never_falls_back_to_long_stale_capture(official_calendar):
    from services import active8_prep_lifecycle as lifecycle
    store = {}
    _seal_r33_sequence(store, "full-1029", date_max="2026-10-29", start="2019-01-02", sessions=1900, created="2026-10-29T00:00:00+00:00")
    _seal_r33_sequence(store, "daily-1030", date_max="2026-10-30", start="2023-10-31", sessions=729, created="2026-10-30T00:00:00+00:00")
    with pytest.raises(lifecycle.Active8PrepDependencyPending) as exc:
        lifecycle._r33_sequence_selection(Bucket(store), "2026-11-01")
    assert exc.value.evidence["latest_date_max"] == "2026-10-30"
    assert "selected_sequence_gcs_prefix" not in exc.value.evidence


def test_r33_corrupt_long_falls_back_only_within_same_date_max(official_calendar):
    from services import active8_prep_lifecycle as lifecycle
    store = {}
    full = _seal_r33_sequence(store, "full-1030", date_max="2026-10-30", start="2020-05-04", sessions=1576, created="2026-10-30T01:00:00+00:00")
    other = _seal_r33_sequence(store, "full-1030-b", date_max="2026-10-30", start="2020-05-04", sessions=1576, created="2026-10-30T00:00:00+00:00")
    store[f"{full}/prep/batch_0.npz"] = b"corrupt"
    assert lifecycle._r33_sequence_selection(Bucket(store), "2026-11-01")[0] == other


def test_r33_prep_wiring_is_profile_gated():
    source = (ROOT / "routers" / "retrain_trigger.py").read_text(encoding="utf-8")
    assert "r33_prep = req.prep_only and not req.inference_only and req.model_profile_schema_version == R33_PROFILE" in source
    assert source.count("feature_warmup_rows") == 2 and source.count("if r33_prep:") >= 4
    assert '**({"per_field_auxiliary": True, "require_aligned_history": True} if r33_prep else {})' in source
    assert '**({"historical_broker": True} if r33_prep else {}))' in source
    # C28-02: both prep paths build under the contract, the receipt binds it, rows carry the
    # venue's listing date and the capture sidecar joins the roster.
    assert source.count('prep_payload["pit_contract_version"] = PIT_CONTRACT_VERSION') == 1
    assert source.count("payload['pit_contract_version'] = PIT_CONTRACT_VERSION") == 1
    assert 'source_bindings["pit_contract_version"]=PIT_CONTRACT_VERSION' in source
    assert 'source_bindings["pit_contract_sha256"]=contract_content_sha256(load_contract())' in source
    # ml-service refuses another contract file and each batch reports what it applied.
    assert 'prep_payload["pit_contract_sha256"] = source_bindings["pit_contract_sha256"]' in source
    assert "payload['pit_contract_sha256'] = source_bindings['pit_contract_sha256']" in source
    assert "unapplied = prep_batches_not_under_contract(prep_results, source_bindings)" in source
    events = (ROOT / "services" / "pipeline_input_events.py").read_text(encoding="utf-8")
    assert "if prep_batches_not_under_contract(results, template):" in events
    assert 'source_bindings["roster_sidecar"]=roster_sidecar' in source
    assert '**({"market_since": row["listed_date"]} if r33_prep and row.get("listed_date") else {}),' in source
    assert 'start_date=metadata["start_date"], end_date=metadata["end_date"], with_listed_date=True)' in source
    assert "stock_rows = [*stock_rows, *sidecar_rows]" in source
    from services.training_policy import R33_FEATURE_WARMUP_SESSIONS
    assert R33_FEATURE_WARMUP_SESSIONS == 252
    job = (ROOT / "oof_materialize_job_main.py").read_text(encoding="utf-8")
    assert job.index("'r33_monthly_candidate'") < job.index("result.get('materialization_owner') == 'native_l3_new_l4'")


@pytest.mark.parametrize("stale", [{"result_schema": "r33-oof-checks-v1"}, {"result_schema": "r33-oof-checks-v2"},
                                   {"drop_gate_cost": True}])
def test_receipt_sealed_without_the_cost_line_never_admits_full_fit(monkeypatch, stale):
    from services import r33_oof_checks
    calls, _ = _patch_lifecycle(monkeypatch, full_fit={"status": "completed", "retry_required": False})
    bucket = Bucket()
    report = {"schema_version": "r33-monthly-oof-checks-receipt-v1", "cohort_id": "c-r33", "manifest_checksum": "m" * 64,
              "gate_cost": {"round_trip_cost": 0.00585},
              "result": {"schema_version": stale.get("result_schema", r33_oof_checks.SCHEMA), "status": "pass"}}
    if stale.get("drop_gate_cost"):
        report.pop("gate_cost")
    bucket.store["r33/monthly_candidates/c-r33/oof_checks.json"] = json.dumps(report).encode()
    with pytest.raises(ValueError, match="^r33_oof_checks_schema_stale$"):
        _run(bucket)
    assert calls["dispatch"] == []


def test_exact_r33_continuation_seals_the_dispatched_cohort(monkeypatch):
    # The continuation gate counts 5 folds; R33 dispatches 7. It must not re-derive a shorter cohort id.
    from datetime import date, timedelta
    import routers.walk_forward as wf
    from services import r33_monthly_lifecycle as life, trading_config_loader, walk_forward_retrain
    from services.formal_feature_contract import R33_PROFILE
    days = [d.isoformat() for d in (date(2025, 1, 1) + timedelta(days=n) for n in range(400)) if d.weekday() < 5][:260]
    start = days[-(wf.OOF_TRAIN_SESSIONS + 21 * wf._oof_training_min_folds(R33_PROFILE))]
    cohort = f"active8-oof-r33-{start}-{days[-1]}-tr60-te21"
    path = f"walk_forward/oof_cohorts/{cohort}/manifest.json"
    manifest = {"status": "ready", "cohort_id": cohort, "model_profile_schema_version": R33_PROFILE,
                "prep_gcs_prefix": "universal/canonical_adjusted_v6/p", "start_date": start, "end_date": days[-1]}
    dispatch_path = f"walk_forward/oof_cohorts/{cohort}/dispatch.json"
    dispatch_doc = {
        "cohort_id": cohort,
        "status": "external_requested",
        "oof_producer": "colab",
        "full_fit_producer": "colab",
    }
    bucket = Bucket({
        path: json.dumps(manifest).encode(),
        dispatch_path: json.dumps(dispatch_doc).encode(),
    })
    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", lambda: _trading_config())
    monkeypatch.setattr(wf, "_exact_ready_oof_manifest", lambda b, cohort_id: (path, manifest, "a" * 40))
    monkeypatch.setattr(wf, "_oof_lifecycle_calendar", lambda *a, **k: (days, {"cutoff": days[-1]}))
    seen = {}

    async def seal(**kwargs):
        seen.update(kwargs)
        return {"status": "sealed"}
    monkeypatch.setattr(life, "run_r33_monthly_lifecycle", seal)
    result = asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
        cadence="monthly", model_profile_schema_version=R33_PROFILE, end_date=days[-1], dry_run=False, promote=False,
        dispatch_full_fit=True, expected_cohort_id=cohort, continuation_attempt=1, continuation_only=True)))
    assert result["status"] == "sealed"
    assert (seen["cohort_id"], seen["manifest_path"], seen["poll_only"]) == (cohort, path, True)


def test_checks_sealed_for_another_roster_never_admit_this_one(monkeypatch):
    """The write-once checks judged their own roster's hard tail-guard set (ROSTER-MANIFEST)."""
    from services import r33_oof_checks
    calls, _ = _patch_lifecycle(monkeypatch, full_fit={"status": "completed", "retry_required": False})
    bucket = Bucket()
    gate = {name: {"passed": True} for name in ("leakage", "inversion", "tail_guard", "pit_vintage")}
    bucket.store["r33/monthly_candidates/c-r33/oof_checks.json"] = json.dumps(
        {"manifest_checksum": _manifest()["manifest_checksum"], "gate_cost": {"round_trip_cost": 0.00585},
         "roster": ["LightGBM", "TabM", "GNN"],
         "result": {"schema_version": r33_oof_checks.SCHEMA, "status": "pass", "checks": gate}}).encode()
    with pytest.raises(ValueError, match="^r33_oof_checks_roster_mismatch$"):
        _run(bucket)
    assert calls["dispatch"] == []


ALIASES = ("LightGBM_MKT0", "ExtraTrees_MKT0", "ExtraTrees_MKT9", "ExtraTrees_MKT16", "TabM_MKT9",
           "ExtraTrees_MKT18", "ExtraTrees_MKT16O", "ExtraTrees_MKT18O")


def test_the_block_precheck_runs_on_the_release_prep_before_selection_and_is_sealed(monkeypatch):
    # N13 checks market challengers plus MASTER / MASTER_RESID3 full-prep mkt16 coverage (Wei 12/20 AQ2).
    from services.alpha_model_roster import R33_MARKET_CHALLENGER_MODELS as R33_CHALLENGER_MODELS
    refused = "market_challenger_precheck_block_unavailable:mkt16:capture_missing"
    master_tail_refused = "market_challenger_precheck_dates_uncovered:history:end=2026-10-30"
    _, seen = _patch_lifecycle(
        monkeypatch,
        checks_status="fail",
        precheck={
            "ExtraTrees_MKT16": refused,
            "MASTER": master_tail_refused,
            "MASTER_RESID3": master_tail_refused,
        },
    )
    bucket = Bucket()
    _run(bucket)
    assert tuple(R33_CHALLENGER_MODELS) == ALIASES
    assert seen["precheck_payloads"] == [{
        "dataset_snapshot": {"manifest_path": "universal/prep-c/prep/manifest.json", "manifest_checksum": "p" * 64},
        "through": "2026-10-23", "aliases": [*ALIASES, "MASTER", "MASTER_RESID3", "MASTER_MKT16O", "MASTER_RESID3_MKT16O"]}]
    # Base family MASTER is NEVER refused by precheck (Wei 11/29); MASTER_RESID3 uses its own full-prep result.
    assert "MASTER" not in seen["selection_kwargs"]["block_precheck"]
    assert seen["selection_kwargs"]["block_precheck"] == {
        "ExtraTrees_MKT16": refused,
        "LightGBM_NOTECH": refused,
        "LightGBM_CHIPFUND": refused,
        "LightGBM_H20": refused,
        "MASTER_RESID3": master_tail_refused,
    }
    sealed = json.loads(bucket.store["r33/monthly_candidates/c-r33/roster_selection.json"])
    record = sealed["block_precheck_receipt"]
    assert record["status"] == "ok" and record["reason"] is None and len(record["receipt_sha256"]) == 64
    assert record["through"] == "2026-10-23" and record["prep_manifest_checksum"] == "p" * 64
    assert record["results"]["ExtraTrees_MKT16"] == refused and record["results"]["ExtraTrees_MKT9"] is None
    assert record["results"]["MASTER"] == master_tail_refused
    assert record["master_mkt16_early_report"]["master_would_fail_closed"] is True
    assert record["master_mkt16_early_report"]["master_reason"] == master_tail_refused
    # A rerun reads the sealed selection: no second precheck.
    _run(bucket)
    assert len(seen["precheck_payloads"]) == 1


def _refusing(exc):
    async def call(payload):
        raise exc
    return call


@pytest.mark.parametrize("precheck,detail", [
    (_refusing(RuntimeError("Modal lookup failed")), "call_failed:RuntimeError"),
    ("slow", "call_failed:TimeoutError"),
    ({"prep_manifest_checksum": "q" * 64}, "receipt_invalid:prep_manifest_checksum_echo"),
    ({"prep_manifest_checksum": None}, "receipt_invalid:prep_manifest_checksum_echo"),
    ({"through": "2026-10-22"}, "receipt_invalid:through_echo"),
    # A wrong bucket that exists answers "No such object" for every alias: not a fact about the prep.
    ({"gcs_bucket": "another-bucket"}, "receipt_invalid:bucket_echo"),
    ({"gcs_bucket": None}, "receipt_invalid:bucket_echo"),
    ({"drop_field": "gcs_bucket"}, "receipt_invalid:bucket_echo"),
    ({"schema_version": "v0"}, "receipt_invalid:schema_version"),
    ({"drop": "TabM_MKT9"}, "receipt_invalid:alias_missing:TabM_MKT9"),
    ({"results": None}, "receipt_invalid:results"),
    ({"value": 3}, "receipt_invalid:result_type:LightGBM_MKT0"),
    ({"value": "block_unavailable:mkt16"}, "receipt_invalid:result_type:LightGBM_MKT0"),
    ({"value": True}, "receipt_invalid:result_type:LightGBM_MKT0"),
    ({"extra": float("nan")}, "receipt_invalid:not_canonical"),
    ("not_a_dict", "receipt_invalid:not_an_object"),
])
def test_a_precheck_that_fails_or_does_not_answer_seals_nothing_and_the_rerun_prechecks_again(
        monkeypatch, precheck, detail):
    """Wei 11/29: a call failure is not a fact about the prep. The run fails before the selection
    (nothing sealed, no select_roster, no dispatch); the rerun calls the precheck again and seals once."""
    from services import r33_monthly_lifecycle as life
    import asyncio as aio
    broken = {"on": True}

    async def answer(payload):
        receipt = {"schema_version": life.BLOCK_PRECHECK_SCHEMA, "through": payload["through"],
                   "prep_manifest_checksum": payload["dataset_snapshot"]["manifest_checksum"], "gcs_bucket": "bucket",
                   "results": {alias: None for alias in payload["aliases"]}}
        if not broken["on"]:
            return receipt
        if callable(precheck):
            return await precheck(payload)
        if precheck == "slow":
            await aio.sleep(1)
        if precheck == "not_a_dict":
            return ["no"]
        edits = dict(precheck)
        receipt["results"].pop(edits.pop("drop", None), None)
        receipt.pop(edits.pop("drop_field", None), None)
        if "value" in edits:
            receipt["results"]["LightGBM_MKT0"] = edits.pop("value")
        return {**receipt, **edits}
    calls, seen = _patch_lifecycle(monkeypatch, checks_status="fail", precheck=answer)
    monkeypatch.setattr(life, "BLOCK_PRECHECK_TIMEOUT_S", 0.05)
    loads = []
    read_prices = life.load_raw_open_close
    monkeypatch.setattr(life, "load_raw_open_close", lambda *a, **kw: loads.append(1) or read_prices(*a, **kw))
    bucket = Bucket()
    result = _run(bucket)
    assert loads == []
    assert result["status"] == "failed" and result["reason"] == "r33_block_precheck_unavailable"
    assert result["block_precheck"]["status"] == "unavailable" and result["block_precheck"]["detail"] == detail
    assert result["full_fit_dispatch"] == {"status": "not_dispatched", "reason": "r33_block_precheck_unavailable"}
    assert result["training_dispatched"] is False and calls["dispatch"] == []
    assert "selection_runs" not in seen and "checks_runs" not in seen
    assert not [key for key in bucket.store if key.startswith("r33/monthly_candidates/")]
    # Rerun after the call recovers: a fresh precheck, sealed once.
    broken["on"] = False
    _run(bucket)
    assert len(seen["precheck_payloads"]) == 2 and seen["selection_runs"] == 1
    record = json.loads(bucket.store["r33/monthly_candidates/c-r33/roster_selection.json"])["block_precheck_receipt"]
    assert record["status"] == "ok" and set(record["results"].values()) == {None}
    _run(bucket)
    assert len(seen["precheck_payloads"]) == 2 and seen["selection_runs"] == 1


@pytest.mark.parametrize("code", [
    "market_challenger_precheck_prep_unreadable:ValueError:market_challenger_release_prep_checksum_mismatch",
    "market_challenger_precheck_dates_uncovered:mkt16:session=2026-10-23:missing=1",
    "market_challenger_precheck_sessions_unreadable:NotFound:No such object",
])
def test_a_data_problem_in_a_valid_answer_refuses_that_alias_and_is_sealed(monkeypatch, code):
    """A valid answer carrying a market_challenger_precheck_* code is a fact about the prep: that alias
    is refused and the selection is sealed as usual (no rerun can change the prep)."""
    calls, seen = _patch_lifecycle(monkeypatch, checks_status="fail", precheck={"ExtraTrees_MKT9": code})
    bucket = Bucket()
    result = _run(bucket)
    assert result["reason"] == "r33_oof_checks_failed" and seen["selection_runs"] == 1
    assert seen["selection_kwargs"]["block_precheck"] == {"ExtraTrees_MKT9": code}
    record = json.loads(bucket.store["r33/monthly_candidates/c-r33/roster_selection.json"])["block_precheck_receipt"]
    assert record["status"] == "ok" and record["results"]["ExtraTrees_MKT9"] == code


@pytest.mark.parametrize("name,sealed", [("test-bucket-b", True), ("", False)])
def test_the_bucket_echo_is_compared_with_the_controllers_own_bucket(monkeypatch, name, sealed):
    """The echo must equal the bucket this run reads and writes; a run without a bucket name cannot
    verify the echo, so nothing is sealed."""
    from services import r33_monthly_lifecycle as life

    async def answer(payload):
        return {"schema_version": life.BLOCK_PRECHECK_SCHEMA, "through": payload["through"],
                "prep_manifest_checksum": payload["dataset_snapshot"]["manifest_checksum"], "gcs_bucket": name,
                "results": {alias: None for alias in payload["aliases"]}}
    _, seen = _patch_lifecycle(monkeypatch, checks_status="fail", precheck=answer)
    bucket = Bucket()
    bucket.name = name
    result = _run(bucket)
    assert ("r33/monthly_candidates/c-r33/roster_selection.json" in bucket.store) is sealed
    if not sealed:
        assert result["reason"] == "r33_block_precheck_unavailable"
        assert result["block_precheck"]["detail"] == "receipt_invalid:bucket_echo"


def test_without_a_mature_max_date_nothing_is_prechecked_or_sealed(monkeypatch):
    _, seen = _patch_lifecycle(monkeypatch)
    bucket = Bucket()
    result = _run(bucket, calendar={})
    assert result["reason"] == "r33_mature_max_date_missing" and "precheck_payloads" not in seen
    assert "r33/monthly_candidates/c-r33/roster_selection.json" not in bucket.store


def test_a_prep_without_a_bound_checksum_is_asked_as_is_and_its_answer_is_sealed(monkeypatch):
    """No bound checksum is a property of the prep, so N13 answers it per alias (prep_unreadable);
    the lifecycle passes the empty value through rather than inventing a call failure."""
    refused = "market_challenger_precheck_prep_unreadable:ValueError:market_challenger_release_prep_binding_missing"
    from services import r33_monthly_lifecycle as life
    manifest = {**_manifest(), "prep_manifest": {}}

    async def answer(payload):  # N13 echoes an empty payload checksum as None
        return {"schema_version": life.BLOCK_PRECHECK_SCHEMA, "through": payload["through"],
                "prep_manifest_checksum": payload["dataset_snapshot"]["manifest_checksum"] or None, "gcs_bucket": "bucket",
                "results": {alias: refused for alias in payload["aliases"]}}
    _, seen = _patch_lifecycle(monkeypatch, checks_status="fail", manifest=manifest, precheck=answer)
    bucket = Bucket()
    _run(bucket)
    assert seen["precheck_payloads"][0]["dataset_snapshot"]["manifest_checksum"] == ""
    assert set(seen["selection_kwargs"]["block_precheck"].values()) == {refused}
    record = json.loads(bucket.store["r33/monthly_candidates/c-r33/roster_selection.json"])["block_precheck_receipt"]
    assert record["status"] == "ok" and record["prep_manifest_checksum"] is None


def test_the_full_fit_trains_through_the_date_the_sealed_precheck_verified(monkeypatch):
    """Sealed on day D with the precheck through X; a later run sees a mature watermark Y > X. The
    full-fit still trains through X (a block checked through X says nothing about (X, Y]); a watermark
    behind X stops before dispatch."""
    pending = {"status": "pending", "retry_required": True, "reason": "modal_full_fit_still_running"}
    calls, _ = _patch_lifecycle(monkeypatch, full_fit=pending)
    bucket = Bucket()
    _run(bucket, calendar={"mature_max_date": "2026-10-23"})
    assert calls["dispatch"][-1]["signal_date_max"] == "2026-10-23"
    later = _run(bucket, calendar={"mature_max_date": "2026-10-28"})
    assert later["status"] == "pending" and calls["dispatch"][-1]["signal_date_max"] == "2026-10-23"
    assert later["full_fit_dispatch"]["signal_date_max"] == "2026-10-23"
    n = len(calls["dispatch"])
    behind = _run(bucket, calendar={"mature_max_date": "2026-10-22"})
    assert behind["status"] == "failed" and behind["reason"] == "r33_mature_max_date_behind_selection"
    assert len(calls["dispatch"]) == n
