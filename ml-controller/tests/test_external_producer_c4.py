"""Card #698 (#663-C4): controller external producer mode (OOF + full-fit + D11 rollback CLI).

Covers:
1. Producer parameter fail-closed validation and Modal default invariance.
2. 12-month (Dec) R33 cohort plan fixture: oof_request.json matches Modal spawn payload
   field-for-field plus deterministic request_sha256, write-once idempotency & conflict rejection.
3. External mode never imports or calls modal_client spawn/poll (poison-pill test).
4. External pending sets external_compute_pending=True and oof_continuation applies 64-poll cap.
5. Mac heartbeat missing / stale >30 min marks external_runner_stale=True while remaining pending.
6. Ready manifest transitions dispatch.json to terminal_completed seamlessly + G-B2 dry-run
   manifest index check with fake D1 client (index rows == manifest rows, 0 D1 writes).
7. Full-fit external request omits followup_webhook_url, omits function_call_id in receipt,
   preserves lock_key + webhook_log, polls terminal blob, and produces identical release_registry
   to Modal path (G-C3 fixture comparison with fake D1 client + candidate_registry_complete +
   artifacts_missing_pit_binding == []).
8. D11 rollback CLI marks external_abandoned (dry-run default, --apply writes, blocks invalid
   transitions) and lifecycle respects external_abandoned (blocks continuation/colab, allows
   Modal rollback).
"""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone
import hashlib
import io
import json
import sys
import types
from typing import Any

import numpy as np
import pytest
from pydantic import ValidationError

from services.alpha_model_roster import R33_MODELS
from services.formal_feature_contract import R33_PROFILE


TEST_SOURCE_SHA = "8" * 40
TEST_TARGET_SEMANTIC = "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4"
TEST_PIT_SHA = "e" * 64
TEST_PIT_CONTRACT = "pit-contract-v2"
TEST_FOLD_EARLY_STOP_EPOCHS = [3, 4, 4, 5, 6, 7, 9]  # 7-fold median -> 5


def _seed_7_fold_epoch_windows(
    bucket: FakeBucket,
    manifest: dict[str, Any],
    *,
    models: list[str] | tuple[str, ...] | None = None,
    fold_values: list[int] | tuple[int, ...] = TEST_FOLD_EARLY_STOP_EPOCHS,
    producer_sha: str = TEST_SOURCE_SHA,
) -> dict[str, dict[str, Any]]:
    """Seed 7 real fold-metadata blobs into `bucket`, populate `manifest['windows']`,
    and resolve deployment_epochs via the REAL `resolve_fold_early_stop_epochs`."""
    from services.r33_full_fit_epochs import (
        applicable_aliases,
        bucket_json_reader,
        resolve_fold_early_stop_epochs,
    )

    roster = list(models) if models is not None else list(R33_MODELS)
    targets = applicable_aliases(roster)
    cohort_id = str(manifest.get("cohort_id") or "c-r33")
    prep_manifest = dict(manifest.get("prep_manifest") or {})
    prep_manifest.setdefault("producer_source_sha", producer_sha)
    manifest["prep_manifest"] = prep_manifest

    windows: list[dict[str, Any]] = []
    for wid, ep in enumerate(fold_values):
        model_metrics: dict[str, Any] = {}
        win: dict[str, Any] = {
            "window_id": wid,
            "source_producer_source_sha": producer_sha,
            "model_metrics": model_metrics,
        }
        for alias in targets:
            meta_path = f"walk_forward/oof_cohorts/{cohort_id}/windows/w{wid}/{alias}.meta.json"
            fold_meta = {
                "model_name": alias,
                "producer_source_sha": producer_sha,
                "metrics": {
                    "oos_ic": 0.05,
                    "median_best_epochs_trained": int(ep),
                },
                "fit_report": {
                    "mode": "fold",
                    "window_id": wid,
                    "median_best_epochs_trained": int(ep),
                },
                "deployment_fit": None,
            }
            bucket.store[meta_path] = json.dumps(fold_meta, sort_keys=True).encode("utf-8")
            model_metrics[alias] = {
                "status": "ready",
                "metadata_path": meta_path,
            }
            win[f"{alias}_result"] = {"status": "ok", "metadata_path": meta_path}
        windows.append(win)

    manifest["windows"] = windows
    return resolve_fold_early_stop_epochs(
        manifest,
        roster,
        bucket_json_reader(bucket),
    )


class FakeBlob:
    def __init__(self, store: dict[str, bytes], name: str, generations: dict[str, int] | None = None):
        self.store = store
        self.name = name
        self._generations = generations if generations is not None else {}
        self.generation: int | None = self._generations.get(name)

    def exists(self) -> bool:
        return self.name in self.store

    def reload(self) -> None:
        if self.name not in self.store:
            from google.api_core.exceptions import NotFound

            raise NotFound(f"not found: {self.name}")
        if self.name not in self._generations:
            self._generations[self.name] = 1
        self.generation = self._generations[self.name]

    def upload_from_string(
        self,
        data: str | bytes,
        content_type: str | None = None,
        if_generation_match: int | None = None,
    ):
        from google.api_core.exceptions import PreconditionFailed

        current_gen = self._generations.get(self.name, 1 if self.name in self.store else 0)
        if if_generation_match is not None:
            if if_generation_match == 0 and self.name in self.store:
                raise PreconditionFailed(f"already exists: {self.name}")
            if if_generation_match != 0 and (self.name not in self.store or current_gen != if_generation_match):
                raise PreconditionFailed(
                    f"generation mismatch for {self.name}: expected={if_generation_match} actual={current_gen}"
                )
        self.store[self.name] = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        next_gen = current_gen + 1
        self._generations[self.name] = next_gen
        self.generation = next_gen

    def download_as_bytes(self) -> bytes:
        return self.store[self.name]

    def download_as_text(self) -> str:
        return self.store[self.name].decode("utf-8")


class FakeBucket:
    name = "fake-r33-bucket"

    def __init__(self, store: dict[str, bytes] | None = None):
        self.store: dict[str, bytes] = {} if store is None else dict(store)
        self.generations: dict[str, int] = {key: 1 for key in self.store}

    def blob(self, name: str) -> FakeBlob:
        if name in self.store and name not in self.generations:
            self.generations[name] = 1
        return FakeBlob(self.store, name, self.generations)

    def list_blobs(self, prefix: str = "", match_glob: str | None = None):
        import fnmatch

        return [
            self.blob(key)
            for key in sorted(self.store)
            if key.startswith(prefix) and (match_glob is None or fnmatch.fnmatchcase(key, match_glob))
        ]


class FakeD1Client:
    """In-memory fake D1 client that records SQL and stores model_artifact_registry + webhook_log rows."""

    def __init__(self):
        self.executed: list[tuple[str, list[Any]]] = []
        self.queried: list[tuple[str, list[Any]]] = []
        self.artifact_rows: dict[str, dict[str, Any]] = {}
        self.webhook_rows: dict[str, dict[str, Any]] = {}
        self.fold_artifact_rows: list[dict[str, Any]] = []

    def execute(self, sql: str, params: list[Any] | None = None, *args, **kwargs):
        params_list = list(params or [])
        self.executed.append((sql, params_list))
        normalized = " ".join(sql.split()).lower()
        if "insert into webhook_log" in normalized:
            idem = str(params_list[0])
            self.webhook_rows[idem] = {
                "idempotency_key": idem,
                "received_at": params_list[1],
                "source": params_list[2],
                "action": params_list[3],
                "payload_summary": params_list[4],
                "status": params_list[5],
                "downstream_notes": params_list[6],
            }
        elif "update webhook_log" in normalized:
            idem = str(params_list[-1])
            row = self.webhook_rows.setdefault(idem, {"idempotency_key": idem})
            row.update({
                "source": params_list[0],
                "payload_summary": params_list[1],
                "status": params_list[2],
                "downstream_notes": params_list[3],
            })
        elif "insert into model_artifact_registry" in normalized:
            artifact_id = str(params_list[0])
            self.artifact_rows[artifact_id] = {
                "artifact_id": artifact_id,
                "model_name": params_list[1],
                "version": params_list[2],
                "candidate_type": params_list[3],
                "state": params_list[4],
                "artifact_path": params_list[5],
                "metadata_path": params_list[6],
                "checksum": params_list[7],
                "training_run_id": params_list[8],
                "training_manifest_path": params_list[9],
                "source_run_date": params_list[10],
                "trained_from_snapshot": params_list[11],
                "feature_policy_version": params_list[12],
                "offline_gate_decision": params_list[13],
                "offline_evidence_json": params_list[14],
                "shadow_evidence_json": params_list[15],
                "promotion_decision": params_list[16],
                "approval_state": params_list[17],
            }
        elif "insert into active8_oof_fold_artifacts" in normalized:
            self.fold_artifact_rows.append({
                "cohort_id": params_list[0],
                "fold_id": params_list[1],
                "source_cohort_id": params_list[2],
                "source_manifest_checksum": params_list[3],
                "model_name": params_list[4],
                "artifact_path": params_list[5],
                "artifact_checksum": params_list[6],
                "artifact_rows": params_list[7],
            })
        return {"success": True, "meta": {"changes": 1}}

    def batch_execute(self, statements: list[tuple[str, list[Any]]] | list[dict[str, Any]], *args, **kwargs):
        results = []
        for stmt in statements:
            if isinstance(stmt, tuple):
                sql, params = stmt[0], list(stmt[1]) if len(stmt) > 1 else []
            else:
                sql, params = str(stmt.get("sql") or ""), list(stmt.get("params") or [])
            results.append(self.execute(sql, params))
        return {"success": True, "results": results}

    def query(self, sql: str, params: list[Any] | None = None, *args, **kwargs):
        params_list = list(params or [])
        self.queried.append((sql, params_list))
        normalized = " ".join(sql.split()).lower()
        if "from webhook_log" in normalized and params_list:
            row = self.webhook_rows.get(str(params_list[0]))
            return [dict(row)] if row else []
        if "from model_artifact_registry" in normalized and params_list:
            run_id = str(params_list[0])
            return [
                dict(row)
                for row in self.artifact_rows.values()
                if str(row.get("training_run_id") or "") == run_id
            ]
        if "from active8_oof_fold_artifacts" in normalized and params_list:
            cid = str(params_list[0])
            return [dict(row) for row in self.fold_artifact_rows if str(row.get("cohort_id") or "") == cid]
        return []


@pytest.fixture(autouse=True)
def _block_real_modal_calls(monkeypatch):
    """Hard safety net: tests in this module can never reach real Modal."""
    import services
    from services import modal_client as real_modal

    def _forbid(name: str):
        async def _deny(*args, **kwargs):
            raise AssertionError(f"real modal_client.{name} called in unit test")
        return _deny

    for attr in (
        "spawn_walk_forward_orchestrator",
        "probe_modal_function_call",
        "retrain_orchestrator",
        "poll_retrain_orchestrator",
    ):
        if hasattr(real_modal, attr):
            monkeypatch.setattr(real_modal, attr, _forbid(attr))
    monkeypatch.setattr(services, "modal_client", real_modal, raising=False)


def _install_modal_poison_pill(monkeypatch) -> None:
    """Poison services.modal_client on both sys.modules and services package attribute."""
    import services

    class _PoisonModalModule(types.ModuleType):
        def __getattr__(self, name: str):
            raise AssertionError(f"modal_client.{name} must never be imported or called in external mode")

    poison = _PoisonModalModule("services.modal_client")
    monkeypatch.setitem(sys.modules, "services.modal_client", poison)
    monkeypatch.setattr(services, "modal_client", poison, raising=False)


def _install_fake_modal(monkeypatch, **attrs) -> types.ModuleType:
    import services

    fake_modal = types.ModuleType("services.modal_client")
    for key, val in attrs.items():
        setattr(fake_modal, key, val)
    monkeypatch.setitem(sys.modules, "services.modal_client", fake_modal)
    monkeypatch.setattr(services, "modal_client", fake_modal, raising=False)
    return fake_modal


def _dec_trading_days() -> list[str]:
    days: list[str] = []
    cur = date(2025, 11, 3)
    while len(days) < 260:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur += timedelta(days=1)
    return days


# ---------------------------------------------------------------------------
# 1. Fail-closed producer validation
# ---------------------------------------------------------------------------


def test_invalid_producer_rejected_fail_closed():
    from routers.retrain_trigger import UniversalRetrainTriggerRequest
    from routers.walk_forward import OofLifecycleRequest, OofMaterializeRequest, WalkForwardRequest
    from services.external_producer import validate_producer_mode

    with pytest.raises(ValidationError):
        WalkForwardRequest(start_date="2026-01-19", end_date="2026-11-27", oof_producer="gcp")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        OofLifecycleRequest(cadence="monthly", oof_producer="local")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        OofLifecycleRequest(cadence="monthly", full_fit_producer="vertex")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        OofMaterializeRequest(cohort_id="c", knowledge_cutoff_date="2026-12-04", full_fit_producer="aws")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        UniversalRetrainTriggerRequest(full_fit_producer="ssh")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="oof_producer_invalid"):
        validate_producer_mode("bad", field_name="oof_producer")


def test_oof_materialize_job_rejects_invalid_producer_env(monkeypatch):
    import oof_materialize_job_main as job

    callbacks: list[dict[str, Any]] = []

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(job, "_callback_worker", fake_callback)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "monthly")
    monkeypatch.setenv("OOF_MATERIALIZE_OOF_PRODUCER", "unknown-cloud")

    assert asyncio.run(job._run()) == 1
    assert callbacks[0]["status"] == "error"
    assert "OOF_MATERIALIZE_OOF_PRODUCER_invalid" in callbacks[0]["error"]


# ---------------------------------------------------------------------------
# 2 & 3. Dec 12-month cohort plan fixture: oof_request.json == Modal payload
#        + write-once idempotency/conflict + modal_client never imported/called
# ---------------------------------------------------------------------------


def test_dec_cohort_oof_request_matches_modal_spawn_payload_field_for_field(monkeypatch):
    from routers import walk_forward as wf
    from services import hmm_market_inputs, training_source_preflight, walk_forward_retrain
    from services.external_producer import compute_request_sha256, oof_request_path

    days = _dec_trading_days()
    # 7 expanding folds with tr60-te21 -> 60 + 21*7 = 207 sessions
    cohort_days = days[-207:]
    start_date, end_date = cohort_days[0], cohort_days[-1]
    cohort_id = f"active8-oof-v5-r33-{start_date}-{end_date}-tr60-te21"
    prep_prefix = "universal/oof_forward_prep_v2/dec-20261204-r33"
    seq_prefix = "universal/sequence_long/dec-20261204"
    bucket = FakeBucket()

    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda *a, **k: {})
    monkeypatch.setattr(training_source_preflight, "sealed_batch_counts", lambda *a, **k: (5, 5))
    monkeypatch.setattr(
        wf,
        "_oof_lifecycle_calendar",
        lambda cutoff, **kw: (days, {"cutoff": end_date, "sequence_gcs_prefix": seq_prefix}),
    )

    def fake_hmm(window_dates, out):
        for wid, train_end in window_dates.items():
            out[str(wid)] = {"status": "ready", "train_end": train_end, "history_days": 120}

    monkeypatch.setattr(hmm_market_inputs, "load_hmm_window_envs", fake_hmm)

    common_kwargs = dict(
        start_date=start_date,
        end_date=end_date,
        train_window_days=60,
        test_window_days=21,
        model_profile_schema_version=R33_PROFILE,
        confirm=True,
        concurrent_windows=7,
        cohort_id=cohort_id,
        prep_gcs_prefix=prep_prefix,
        sequence_gcs_prefix=seq_prefix,
        knowledge_cutoff_date="2026-12-04",
        challenger_models=["LightGBM_MKT0", "ExtraTrees_MKT9", "LightGBM_NOETF"],
        research_arms_disabled=True,
    )

    # 1) Capture Modal spawn payload
    captured_modal_payloads: list[dict[str, Any]] = []

    class FakeCall:
        object_id = "fc-modal-dec-123"

    async def fake_spawn(payload: dict[str, Any]):
        captured_modal_payloads.append(payload)
        return FakeCall()

    _install_fake_modal(monkeypatch, spawn_walk_forward_orchestrator=fake_spawn)

    modal_resp = asyncio.run(wf.walk_forward_run(wf.WalkForwardRequest(**common_kwargs, oof_producer="modal")))
    assert modal_resp["status"] == "spawned"
    assert modal_resp["fn_call_id"] == "fc-modal-dec-123"
    assert len(captured_modal_payloads) == 1
    modal_payload = captured_modal_payloads[0]
    assert len(modal_payload["windows"]) == 7

    # 2) Poison-pill modal_client and run Colab external mode
    _install_modal_poison_pill(monkeypatch)

    colab_resp = asyncio.run(wf.walk_forward_run(wf.WalkForwardRequest(**common_kwargs, oof_producer="colab")))
    assert colab_resp["status"] == "external_requested"
    assert colab_resp["producer"] == "colab"
    assert colab_resp["external_compute_pending"] is True
    assert colab_resp["request_created"] is True
    req_path = oof_request_path(cohort_id)
    assert colab_resp["request_path"] == req_path
    assert req_path in bucket.store

    stored_request = json.loads(bucket.store[req_path].decode("utf-8"))
    # Card #1066 (Item 1 & Item 3): Colab sets fold-by-fold scheduling + computed challenger_tail_cap_s
    # + fail-closed tail cap while Modal keeps concurrent_windows=7 and default tail cap unchanged.
    from services.external_producer import compute_colab_challenger_tail_cap_s_for_request

    expected_colab_tail_cap = compute_colab_challenger_tail_cap_s_for_request(
        model_profile_schema_version=R33_PROFILE,
        challenger_models=common_kwargs["challenger_models"],
        challenger_models_disabled=False,
    )
    expected_colab_payload = {
        **modal_payload,
        "concurrent_windows": 1,
        "fold_by_fold": True,
        "challenger_tail_cap_s": expected_colab_tail_cap,
        "challenger_tail_cap_fail_closed": True,
    }
    expected_sha = compute_request_sha256(expected_colab_payload)
    assert stored_request["request_sha256"] == expected_sha
    assert colab_resp["request_sha256"] == expected_sha
    # Modal payload stays 100% unchanged (concurrent_windows=7, no Colab-only keys).
    assert modal_payload["concurrent_windows"] == 7
    assert "fold_by_fold" not in modal_payload
    assert "challenger_tail_cap_s" not in modal_payload
    assert "challenger_tail_cap_fail_closed" not in modal_payload
    # All non-scheduling fields match Modal field-for-field, and Colab scheduling fields match exact contract.
    assert {k: v for k, v in stored_request.items() if k != "request_sha256"} == expected_colab_payload

    # 3) Write-once idempotency on exact replay
    replay_resp = asyncio.run(wf.walk_forward_run(wf.WalkForwardRequest(**common_kwargs, oof_producer="colab")))
    assert replay_resp["request_created"] is False
    assert replay_resp["request_sha256"] == expected_sha

    # 4) Fail-closed conflict on mismatched existing oof_request.json
    from fastapi import HTTPException

    tampered = {**stored_request, "concurrent_windows": 99}
    bucket.store[req_path] = json.dumps(tampered, sort_keys=True).encode("utf-8")
    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(wf.walk_forward_run(wf.WalkForwardRequest(**common_kwargs, oof_producer="colab")))
    assert exc_info.value.status_code == 409
    assert "external_request_conflict" in str(exc_info.value.detail)


# ---------------------------------------------------------------------------
# 4 & 5. Lifecycle external dispatch, continuation 64-cap, heartbeat staleness
# ---------------------------------------------------------------------------


def test_oof_lifecycle_colab_dispatch_heartbeat_and_continuation_cap(monkeypatch):
    from routers import walk_forward as wf
    from services import hmm_market_inputs, trading_config_loader, training_source_preflight, walk_forward_retrain
    from services.oof_continuation import (
        COMPUTE_WAIT_MAX_ATTEMPTS,
        FAILURE_MAX_ATTEMPTS,
        continuation_limit,
        probe_exact_cohort_wait,
    )
    import oof_materialize_job_main as job

    _install_modal_poison_pill(monkeypatch)
    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    days = _dec_trading_days()
    bucket = FakeBucket()
    prep_prefix = "universal/oof_forward_prep_v2/dec-r33"
    seq_prefix = "universal/sequence_long/dec"

    class _Cfg:
        config = {}

    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", lambda: _Cfg())
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda *a, **k: {})
    monkeypatch.setattr(training_source_preflight, "sealed_batch_counts", lambda *a, **k: (5, 5))
    monkeypatch.setattr(wf, "_latest_ready_oof_manifest", lambda *a, **k: None)
    monkeypatch.setattr(wf, "_latest_canonical_prep_prefix", lambda *a, **k: prep_prefix)
    monkeypatch.setattr(
        wf,
        "_oof_lifecycle_calendar",
        lambda cutoff, **kw: (days, {"cutoff": days[-1], "sequence_gcs_prefix": seq_prefix}),
    )
    monkeypatch.setattr(hmm_market_inputs, "load_hmm_window_envs", lambda wd, out: None)

    req = wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date=days[-1],
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
        oof_producer="colab",
        full_fit_producer="colab",
    )

    # Initial trigger writes oof_request.json and dispatch.json, returns pending + external_compute_pending
    first = asyncio.run(wf.run_walk_forward_oof_lifecycle(req))
    assert first["status"] == "pending"
    assert first["reason"] == "external_oof_requested"
    assert first["external_compute_pending"] is True
    assert first["producer"] == "colab"
    assert continuation_limit(first) == COMPUTE_WAIT_MAX_ATTEMPTS == 64

    cohort_id = first["cohort_id"]
    dispatch = json.loads(bucket.store[f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"].decode("utf-8"))
    assert dispatch["status"] == "external_requested"
    assert dispatch["producer"] == "colab"
    assert dispatch["oof_producer"] == "colab"
    assert dispatch["full_fit_producer"] == "colab"
    assert dispatch["request_path"] == f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json"
    assert dispatch["request_sha256"] == first["request_sha256"]
    assert "function_call_id" not in dispatch

    # Subsequent poll with missing heartbeat -> pending + external_runner_stale=True
    poll_missing = asyncio.run(wf.run_walk_forward_oof_lifecycle(req))
    assert poll_missing["status"] == "pending"
    assert poll_missing["external_compute_pending"] is True
    assert poll_missing["external_runner_stale"] is True
    assert poll_missing["external_heartbeat"]["reason"] == "external_heartbeat_missing"
    assert continuation_limit(poll_missing) == 64
    assert "external_runner_stale=true" in job._summary("run-1", poll_missing, mode="oof_lifecycle")

    # Stale heartbeat (> 30 min old) -> still pending + external_runner_stale=True
    stale_ts = (datetime.now(timezone.utc) - timedelta(minutes=31)).isoformat()
    bucket.store[f"walk_forward/oof_cohorts/{cohort_id}/external_heartbeat.json"] = json.dumps(
        {"updated_at": stale_ts, "stage": "oof_fold_w2"}
    ).encode("utf-8")
    poll_stale = asyncio.run(wf.run_walk_forward_oof_lifecycle(req))
    assert poll_stale["status"] == "pending"
    assert poll_stale["external_compute_pending"] is True
    assert poll_stale["external_runner_stale"] is True
    assert poll_stale["external_heartbeat"]["reason"] == "external_heartbeat_stale"

    # Fresh heartbeat (5 min old) -> pending + external_runner_stale=False
    fresh_ts = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
    bucket.store[f"walk_forward/oof_cohorts/{cohort_id}/external_heartbeat.json"] = json.dumps(
        {"updated_at": fresh_ts, "stage": "oof_fold_w3"}
    ).encode("utf-8")
    poll_fresh = asyncio.run(wf.run_walk_forward_oof_lifecycle(req))
    assert poll_fresh["status"] == "pending"
    assert poll_fresh["external_compute_pending"] is True
    assert poll_fresh["external_runner_stale"] is False
    assert "external_runner_stale=true" not in job._summary("run-1", poll_fresh, mode="oof_lifecycle")

    # Exact continuation wait probe also never touches modal_client and carries external_compute_pending=True
    probe = asyncio.run(probe_exact_cohort_wait(bucket, cohort_id))
    assert probe["external_compute_pending"] is True
    assert probe["producer"] == "colab"
    assert probe["external_runner_stale"] is False
    assert continuation_limit({"status": "pending", **probe}) == 64
    assert continuation_limit({"status": "pending", "nav_retry_required": True, **probe}) == FAILURE_MAX_ATTEMPTS == 12


# ---------------------------------------------------------------------------
# 6. G-B2: Ready manifest transitions dispatch.json -> terminal_completed and
#    dry-run manifest index matches manifest rows with fake D1 client (0 writes)
# ---------------------------------------------------------------------------


def _build_verified_r33_manifest_in_bucket(bucket: FakeBucket, *, cohort_id: str, dates: list[str]) -> tuple[str, dict[str, Any], int]:
    from services.active8_oof_cohort_materializer import _manifest_checksum
    from services.formal_feature_contract import FEATURE131_SEMANTIC

    prep_prefix = "universal/oof_forward_prep_v2/shadow-b-r33"
    seq_prefix = "universal/sequence_long/shadow-b"
    prep_unsigned = {
        "schema_version": "active8-canonical-adjusted-prep-v3",
        "status": "ready",
        "output_gcs_prefix": prep_prefix,
        "target_semantic_version": TEST_TARGET_SEMANTIC,
        "feature_semantic_version": FEATURE131_SEMANTIC,
        "feature_imputation_semantic": "prior_252_row_median_then_zero_v2",
        "producer_source_sha": TEST_SOURCE_SHA,
        "roundtrip_cost_bps": 18.0,
        "batch_count": 1,
    }
    prep_checksum = hashlib.sha256(json.dumps(prep_unsigned, sort_keys=True).encode("utf-8")).hexdigest()
    bucket.store[f"{prep_prefix}/prep/manifest.json"] = json.dumps(
        {**prep_unsigned, "manifest_checksum": prep_checksum}, sort_keys=True
    ).encode("utf-8")
    seq_checksum = "b" * 64
    batch_checksum = "c" * 64

    # Build real .npz fold prediction files for 7 expanding windows (2 disjoint test dates each)
    # plus real fold early-stop metadata for ModernNCA/MASTER families.
    from services.r33_full_fit_epochs import requires_fold_early_stop_epochs

    n_windows = len(TEST_FOLD_EARLY_STOP_EPOCHS)
    symbols = ["2330", "2317"]
    models = list(R33_MODELS)
    windows: list[dict[str, Any]] = []
    expected_total_rows = 0

    for wid, fold_ep in enumerate(TEST_FOLD_EARLY_STOP_EPOCHS):
        slice_start = len(dates) - n_windows * 2 + wid * 2
        test_dates = dates[slice_start : slice_start + 2]
        train_end = dates[slice_start - 1]
        buf_w_metrics: dict[str, Any] = {}
        win_extra: dict[str, Any] = {}
        for model_name in models:
            arr_dates = np.array([d for d in test_dates for _ in symbols])
            arr_syms = np.array([s for _ in test_dates for s in symbols])
            n = len(arr_dates)
            expected_total_rows += n
            raw_scores = np.linspace(0.01, 0.04, n, dtype=np.float64)
            rank_scores = np.linspace(0.2, 0.8, n, dtype=np.float64)
            targets = np.linspace(-0.01, 0.02, n, dtype=np.float64)
            markets = np.array(["TWSE"] * n)
            label_known_dates = np.array([test_dates[-1]] * n)
            meta_json = json.dumps({
                "schema_version": "active8-oof-predictions-v2",
                "generation_mode": "purged_oof",
                "cohort_id": cohort_id,
                "fold_id": f"w{wid}",
                "model_name": model_name,
                "target_semantic_version": TEST_TARGET_SEMANTIC,
                "feature_semantic_version": FEATURE131_SEMANTIC,
                "feature_imputation_semantic": "prior_252_row_median_then_zero_v2",
                "producer_source_sha": TEST_SOURCE_SHA,
                "artifact_version": "v-r33-test",
                "score_semantic": "cross_sectional_rank_v1",
                "rows": n,
            }, sort_keys=True)
            bio = io.BytesIO()
            np.savez_compressed(
                bio,
                metadata=np.array(meta_json),
                dates=arr_dates,
                symbols=arr_syms,
                markets=markets,
                label_known_dates=label_known_dates,
                raw_scores=raw_scores,
                rank_scores=rank_scores,
                targets=targets,
            )
            raw_bytes = bio.getvalue()
            art_path = f"walk_forward/oof_cohorts/{cohort_id}/windows/w{wid}/{model_name}.npz"
            bucket.store[art_path] = raw_bytes
            metric_entry: dict[str, Any] = {
                "status": "ready",
                "oof_artifact": art_path,
                "artifact_checksum": hashlib.sha256(raw_bytes).hexdigest(),
                "rows": n,
            }
            if requires_fold_early_stop_epochs(model_name):
                fold_meta_path = f"walk_forward/oof_cohorts/{cohort_id}/windows/w{wid}/{model_name}.meta.json"
                fold_meta_doc = {
                    "model_name": model_name,
                    "producer_source_sha": TEST_SOURCE_SHA,
                    "metrics": {
                        "oos_ic": 0.05,
                        "median_best_epochs_trained": int(fold_ep),
                    },
                    "fit_report": {
                        "mode": "fold",
                        "window_id": wid,
                        "median_best_epochs_trained": int(fold_ep),
                    },
                    "deployment_fit": None,
                }
                bucket.store[fold_meta_path] = json.dumps(fold_meta_doc, sort_keys=True).encode("utf-8")
                metric_entry["metadata_path"] = fold_meta_path
                win_extra[f"{model_name}_result"] = {"status": "ok", "metadata_path": fold_meta_path}
            buf_w_metrics[model_name] = metric_entry

        windows.append({
            "window_id": wid,
            "train_range": [dates[0], train_end],
            "test_range": [test_dates[0], test_dates[-1]],
            "source_prep_gcs_prefix": prep_prefix,
            "source_prep_manifest_checksum": prep_checksum,
            "source_sequence_gcs_prefix": seq_prefix,
            "source_sequence_manifest_checksum": seq_checksum,
            "source_producer_source_sha": TEST_SOURCE_SHA,
            "model_metrics": buf_w_metrics,
            **win_extra,
        })

    unsigned = {
        "schema_version": "active8-oof-cohort-manifest-v5",
        "cohort_id": cohort_id,
        "status": "ready",
        "generation_mode": "purged_oof",
        "model_profile_schema_version": R33_PROFILE,
        "model_set": models,
        "start_date": dates[0],
        "end_date": dates[-1],
        "train_window_days": 60,
        "test_window_days": 21,
        "target_semantic_version": TEST_TARGET_SEMANTIC,
        "score_semantic_version": "cross_sectional_rank_v1",
        "prep_gcs_prefix": prep_prefix,
        "sequence_gcs_prefix": seq_prefix,
        "sequence_batch_count": 1,
        "prep_manifest": {
            "schema_version": "active8-canonical-adjusted-prep-v3",
            "manifest_checksum": prep_checksum,
            "target_semantic_version": TEST_TARGET_SEMANTIC,
            "feature_semantic_version": FEATURE131_SEMANTIC,
            "feature_imputation_semantic": "prior_252_row_median_then_zero_v2",
            "producer_source_sha": TEST_SOURCE_SHA,
            "roundtrip_cost_bps": 18.0,
            "batch_count": 1,
        },
        "sequence_manifest": {
            "artifact_checksum": seq_checksum,
            "contract": "sequence_records_v3",
            "target_semantic_version": TEST_TARGET_SEMANTIC,
            "batch_count": 1,
            "batch_checksums": {"batch_0": batch_checksum},
        },
        "windows": windows,
    }
    manifest = {**unsigned, "manifest_checksum": _manifest_checksum(unsigned)}
    manifest_path = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
    bucket.store[manifest_path] = json.dumps(manifest, sort_keys=True).encode("utf-8")
    return manifest_path, manifest, expected_total_rows


def test_g_b2_dry_run_manifest_index_with_fake_d1_and_terminal_completed(monkeypatch):
    """G-B2: ready Colab manifest transitions dispatch.json to terminal_completed and dry-run index == manifest rows."""
    from routers import walk_forward as wf
    from services import trading_config_loader, training_source_preflight, walk_forward_retrain

    _install_modal_poison_pill(monkeypatch)
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", TEST_SOURCE_SHA)
    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")

    days = _dec_trading_days()
    cohort_days = days[-207:]
    start_date, end_date = cohort_days[0], cohort_days[-1]
    cohort_id = (
        f"active8-oof-{wf.OOF_COHORT_ID_VERSION}-"
        f"{R33_PROFILE.removeprefix('active8-release-model-profiles-')}-"
        f"{wf.R33_ROSTER_COHORT_TAG}-{start_date}-{end_date}-tr60-te21"
    )
    bucket = FakeBucket()
    manifest_path, manifest, expected_rows = _build_verified_r33_manifest_in_bucket(
        bucket, cohort_id=cohort_id, dates=cohort_days
    )

    # Seed external_requested dispatch.json
    dispatch_path = f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"
    bucket.store[dispatch_path] = json.dumps({
        "schema_version": "active8-oof-dispatch-v1",
        "status": "external_requested",
        "producer": "colab",
        "cohort_id": cohort_id,
        "cadence": "monthly",
        "request_path": f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json",
        "request_sha256": "f" * 64,
    }, sort_keys=True).encode("utf-8")

    fake_learning_d1 = FakeD1Client()

    class _Cfg:
        config = {}

    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", lambda: _Cfg())
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(wf, "LEARNING_D1_CLIENT", fake_learning_d1)
    monkeypatch.setattr(training_source_preflight, "require_oof_training_sources", lambda *a, **k: {})
    monkeypatch.setattr(wf, "_latest_ready_oof_manifest", lambda *a, **k: (manifest_path, manifest))
    monkeypatch.setattr(wf, "_latest_canonical_prep_prefix", lambda *a, **k: manifest["prep_gcs_prefix"])
    monkeypatch.setattr(
        wf,
        "_oof_lifecycle_calendar",
        lambda cutoff, **kw: (days, {"cutoff": end_date, "mature_max_date": end_date}),
    )

    result = asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date=end_date,
        dry_run=True,
        promote=False,
        dispatch_full_fit=False,
        oof_producer="colab",
        full_fit_producer="colab",
    )))

    assert result["status"] == "dry_run"
    assert result["materialization_owner"] == "r33_monthly_candidate"
    assert result["cohort_id"] == cohort_id
    # Index rows == manifest rows
    assert result["persistence"]["status"] == "dry_run"
    assert result["persistence"]["prediction_rows"] == expected_rows
    assert result["persistence"]["fold_artifact_rows"] == len(manifest["windows"]) * len(R33_MODELS)
    assert result["physical_prediction_coverage"]["declared_end_matches_physical"] is True
    # Fake D1 recorded 0 writes
    assert fake_learning_d1.executed == []

    # dispatch.json seamlessly transitioned to terminal_completed preserving producer metadata
    updated_dispatch = json.loads(bucket.store[dispatch_path].decode("utf-8"))
    assert updated_dispatch["status"] == "terminal_completed"
    assert updated_dispatch["producer"] == "colab"
    assert updated_dispatch["request_sha256"] == "f" * 64
    assert updated_dispatch["manifest_checksum"] == manifest["manifest_checksum"]


# ---------------------------------------------------------------------------
# 7. Full-fit external request payload & G-C3 side-by-side Modal vs Colab parity
# ---------------------------------------------------------------------------


def test_full_fit_colab_request_omits_webhook_and_preserves_lock_and_webhook_log(monkeypatch):
    from google.cloud import storage
    from routers import retrain_trigger as rt
    from services import training_source_preflight
    from services.external_producer import compute_request_sha256, full_fit_request_path

    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", TEST_SOURCE_SHA)
    monkeypatch.setenv("GCS_BUCKET_NAME", "fake-r33-bucket")

    bucket = FakeBucket()
    fake_ops = FakeD1Client()
    monkeypatch.setattr(rt, "OPS_D1_CLIENT", fake_ops)
    monkeypatch.setattr(storage, "Client", lambda: types.SimpleNamespace(bucket=lambda _name: bucket))
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda *a, **k: {})

    verified_prep = {
        "gcs_prefix": "universal/oof_forward_prep_v2/dec-r33",
        "batch_count": 5,
        "manifest_checksum": "a" * 64,
        "sequence_gcs_prefix": "universal/sequence_long/dec",
        "sequence_manifest_checksum": "b" * 64,
        "target_semantic_version": TEST_TARGET_SEMANTIC,
        "producer_source_sha": TEST_SOURCE_SHA,
        "schema_version": rt.ACTIVE8_ADJUSTED_PREP_SCHEMA_VERSION,
        "pit_contract_version": TEST_PIT_CONTRACT,
    }
    verified_seq = {
        "gcs_prefix": "universal/sequence_long/dec",
        "batch_count": 5,
        "manifest_checksum": "b" * 64,
        "artifact_checksum": "b" * 64,
        "lineage_manifest_checksum": "b" * 64,
    }
    verified_pool = {
        "path": "walk_forward/oof_cohorts/c-r33/full_fit/feature_pool.json",
        "artifact_checksum": "d" * 64,
    }
    monkeypatch.setattr(rt, "_verify_prebuilt_canonical_prep", lambda **kw: verified_prep)
    monkeypatch.setattr(rt, "_verify_prebuilt_sequence_prep", lambda **kw: verified_seq)
    monkeypatch.setattr(rt, "_verify_prebuilt_feature_pool", lambda **kw: verified_pool)
    monkeypatch.setattr(
        "services.pit_certification.verify_bound_receipt",
        lambda *a, **k: {
            "certified": True,
            "reasons": [],
            "receipt_sha256": TEST_PIT_SHA,
            "attached": {"receipt": {"contract_version": TEST_PIT_CONTRACT}, "receipt_sha256": TEST_PIT_SHA},
        },
    )

    from services.active8_release_training_contract import release_execution_scope
    canonical_groups, canonical_targets = release_execution_scope(R33_MODELS)
    epoch_manifest = {
        "cohort_id": "c-r33",
        "model_profile_schema_version": R33_PROFILE,
    }
    dep_epochs = _seed_7_fold_epoch_windows(bucket, epoch_manifest, models=list(R33_MODELS))

    base_req_kwargs = dict(
        limit=2500,
        run_date="2026-12-04",
        signal_date_max="2026-11-27",
        label_known_at_max="2026-12-04",
        pit_certification={"receipt": {"contract_version": TEST_PIT_CONTRACT}, "receipt_sha256": TEST_PIT_SHA},
        candidate_type="oof_full_fit_release",
        drift_target_models=list(R33_MODELS),
        train_model_groups=list(canonical_groups),
        model_profile_schema_version=R33_PROFILE,
        artifact_lifecycle_targets=list(canonical_targets),
        artifact_lifecycle_contracts={},
        artifact_lifecycle_only=False,
        require_exact_dataset_snapshot=True,
        prebuilt_prep_gcs_prefix=verified_prep["gcs_prefix"],
        prebuilt_prep_manifest_checksum="a" * 64,
        prebuilt_prep_target_semantic_version=TEST_TARGET_SEMANTIC,
        prebuilt_prep_producer_source_sha=TEST_SOURCE_SHA,
        prebuilt_prep_source_cohort_id="c-r33",
        prebuilt_prep_source_manifest_checksum="1" * 64,
        prebuilt_feature_pool_path=verified_pool["path"],
        prebuilt_feature_pool_checksum="d" * 64,
        prebuilt_sequence_manifest_checksum="b" * 64,
        prebuilt_sequence_batch_checksums={"batch_0": "c" * 64},
        sequence_gcs_prefix=verified_seq["gcs_prefix"],
        sequence_batch_count=5,
        register_challengers=True,
        promotion_eligible_models=list(R33_MODELS),
        oof_promotion_evidence={m: {"decision": "PASS"} for m in R33_MODELS},
        deployment_epochs=dep_epochs,
        oof_lifecycle_resume={
            "schema_version": "active8-oof-lifecycle-resume-v1",
            "cohort_id": "c-r33",
            "source_manifest_checksum": "1" * 64,
            "knowledge_cutoff_date": "2026-12-04",
            "cadence": "monthly",
        },
    )

    # 1) Capture Modal retrain_orchestrator payload
    modal_payloads: list[dict[str, Any]] = []

    async def fake_retrain_orch(*, payload, fire_and_forget=True):
        modal_payloads.append(payload)
        return {"function_call_id": "fc-full-fit-001"}

    _install_fake_modal(monkeypatch, retrain_orchestrator=fake_retrain_orch)

    modal_res = asyncio.run(rt._dispatch_prebuilt_oof_full_fit(
        req=rt.UniversalRetrainTriggerRequest(**base_req_kwargs, full_fit_producer="modal"),
        request=None,
        run_id="universal-shared-run-1",
        run_date="2026-12-04",
        lock_key="retrain:2026-12-04",
    ))
    assert modal_res["orchestrator_result"] == {"function_call_id": "fc-full-fit-001"}
    modal_payload = modal_payloads[0]
    assert "followup_webhook_url" in modal_payload

    # 2) Poison-pill modal_client and run Colab full-fit dispatch
    _install_modal_poison_pill(monkeypatch)
    colab_res = asyncio.run(rt._dispatch_prebuilt_oof_full_fit(
        req=rt.UniversalRetrainTriggerRequest(**base_req_kwargs, full_fit_producer="colab"),
        request=None,
        run_id="universal-shared-run-1",
        run_date="2026-12-04",
        lock_key="retrain:2026-12-04",
    ))

    req_path = full_fit_request_path("c-r33", "2026-12-04", "universal-shared-run-1")
    assert req_path == "walk_forward/oof_cohorts/c-r33/full_fit/2026-12-04.universal-shared-run-1.request.json"
    assert colab_res["status"] == "dispatched"
    assert colab_res["producer"] == "colab"
    assert colab_res["external_compute_pending"] is True
    assert colab_res["lock_key"] == "retrain:2026-12-04"
    assert "followup_webhook_url" not in colab_res
    assert colab_res["orchestrator_result"]["producer"] == "colab"
    assert colab_res["orchestrator_result"]["request_path"] == req_path
    assert "function_call_id" not in colab_res["orchestrator_result"]

    stored = json.loads(bucket.store[req_path].decode("utf-8"))
    assert "followup_webhook_url" not in stored
    assert "deployment_epochs" in stored["release_training_contract"]
    assert stored["release_training_contract"]["deployment_epochs"] == dep_epochs
    assert (
        stored["release_training_contract"]["contract_checksum"]
        == modal_payload["release_training_contract"]["contract_checksum"]
    )
    expected_without_webhook = {k: v for k, v in modal_payload.items() if k != "followup_webhook_url"}
    assert {k: v for k, v in stored.items() if k != "request_sha256"} == expected_without_webhook
    assert stored["request_sha256"] == compute_request_sha256(expected_without_webhook)
    assert colab_res["orchestrator_result"]["request_sha256"] == stored["request_sha256"]

    # webhook_log row written with lock_key intact
    wh_row = fake_ops.webhook_rows["universal-shared-run-1"]
    assert wh_row["status"] == "orchestrator_dispatched"
    assert json.loads(wh_row["payload_summary"])["lock_key"] == "retrain:2026-12-04"


def _make_full_fit_terminal_fixture(
    bucket: FakeBucket,
    *,
    cohort_id: str,
    run_id: str,
    cutoff: str,
    manifest_checksum: str,
    roster: list[str],
    deployment_epochs: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build a realistic durable_followup_payload + PIT-bound artifact metadata blobs in GCS."""
    registrations: dict[str, Any] = {}
    for model_name in roster:
        meta_path = f"universal/artifacts/{run_id}/{model_name}.meta.json"
        art_path = f"universal/artifacts/{run_id}/{model_name}.bin"
        meta_doc: dict[str, Any] = {
            "model_name": model_name,
            "version": "v-r33-1",
            "target_semantic_version": TEST_TARGET_SEMANTIC,
            "point_in_time_vintage_certified": True,
            "pit_certification_sha256": TEST_PIT_SHA,
            "pit_contract_version": TEST_PIT_CONTRACT,
        }
        dep_entry = (deployment_epochs or {}).get(model_name)
        if isinstance(dep_entry, dict):
            meta_doc["deployment_fit"] = {"performed": True, "epochs": int(dep_entry["epochs"])}
            meta_doc["fit_report"] = {
                "mode": "full_fit",
                "full_fit_epochs": int(dep_entry["epochs"]),
                "fold_early_stop_epochs": list(dep_entry["fold_values"]),
            }
        bucket.store[meta_path] = json.dumps(meta_doc, sort_keys=True).encode("utf-8")
        bucket.store[art_path] = f"weights:{model_name}".encode("utf-8")
        registrations[model_name] = {
            "artifact_id": f"{model_name}:v-r33-1:oof_full_fit_release",
            "model_name": model_name,
            "version": "v-r33-1",
            "candidate_type": "oof_full_fit_release",
            "state": "offline_strong_pass",
            "artifact_path": art_path,
            "metadata_path": meta_path,
            "checksum": "sha256:" + hashlib.sha256(bucket.store[art_path]).hexdigest(),
            "training_run_id": run_id,
            "training_manifest_path": f"walk_forward/oof_cohorts/{cohort_id}/manifest.json",
            "source_run_date": cutoff,
            "trained_from_snapshot": f"oof_full_fit:{cohort_id}:{manifest_checksum}",
            "feature_policy_version": "formal131-v1",
            "offline_gate_decision": "PASS",
            "metadata": meta_doc,
            "oof_promotion_evidence": {
                "schema_version": "model-cpcv-evidence-v1",
                "method": "outer_purged_walk_forward_rank_ic",
                "decision": "PASS",
                "passed": True,
                "failed_gates": [],
                "folds": 7,
                "min_test_rows": 100,
                "coverage_mean": 1.0,
            },
        }
    return {
        "status": "completed",
        "run_id": run_id,
        "run_date": cutoff,
        "candidate_type": "oof_full_fit_release",
        "cohort_id": cohort_id,
        "oof_lifecycle_resume": {
            "schema_version": "active8-oof-lifecycle-resume-v1",
            "cohort_id": cohort_id,
            "source_manifest_checksum": manifest_checksum,
            "knowledge_cutoff_date": cutoff,
            "cadence": "monthly",
        },
        "registrations": registrations,
    }


def test_g_c3_colab_terminal_blob_produces_identical_release_registry_to_modal(monkeypatch):
    """G-C3: Colab external terminal blob path produces identical release_registry to Modal poll path."""
    from routers import retrain_trigger as rt
    from routers import walk_forward as wf
    from services import active8_full_fit_reuse, model_artifact_registry, retrain_lock
    from services.oof_continuation import COMPUTE_WAIT_MAX_ATTEMPTS, continuation_limit
    from services.r33_monthly_lifecycle import artifacts_missing_pit_binding, candidate_registry_complete

    roster = list(R33_MODELS)
    cohort_id = "c-r33-gc3"
    cutoff = "2026-12-04"
    run_id = "universal-20261204-gc3"
    manifest_checksum = "1" * 64
    manifest = {
        "cohort_id": cohort_id,
        "manifest_checksum": manifest_checksum,
        "end_date": "2026-11-27",
        "model_profile_schema_version": R33_PROFILE,
    }
    selection_stamp = {"cohort_id": cohort_id, "manifest_checksum": manifest_checksum, "receipt_checksum": "9" * 64}
    pit_cert = {"receipt": {"contract_version": TEST_PIT_CONTRACT}, "receipt_sha256": TEST_PIT_SHA}
    plan = {
        "status": "ready",
        "release_models": roster,
        "model_profile_schema_version": R33_PROFILE,
        "promotion_eligible_models": roster,
        "tree_models": [],
        "feature_consensus": {},
        "train_model_groups": ["tree"],
        "artifact_lifecycle_targets": [],
        "promotion_evidence": {m: {"decision": "PASS"} for m in roster},
    }

    monkeypatch.setattr(wf, "build_oof_full_fit_dispatch_plan", lambda _m, **_kw: plan)
    monkeypatch.setattr(active8_full_fit_reuse, "find_prior_full_fit_receipt", lambda **kw: None)
    monkeypatch.setattr(active8_full_fit_reuse, "full_fit_input_identity", lambda m, p: "id-gc3")
    released_locks: list[tuple[str, dict[str, Any] | None]] = []
    monkeypatch.setattr(retrain_lock, "release", lambda key, expected_metadata=None: released_locks.append((key, expected_metadata)))
    monkeypatch.setattr(rt, "retrain_lock", retrain_lock)

    def _run_side(mode: str) -> tuple[dict[str, Any], FakeBucket, FakeD1Client, FakeD1Client]:
        bucket = FakeBucket()
        learning_d1 = FakeD1Client()
        ops_d1 = FakeD1Client()
        monkeypatch.setattr(wf, "LEARNING_D1_CLIENT", learning_d1)
        monkeypatch.setattr(wf, "OPS_D1_CLIENT", ops_d1)
        monkeypatch.setattr(model_artifact_registry, "d1_client", learning_d1)

        side_manifest = dict(manifest)
        dep_epochs = _seed_7_fold_epoch_windows(bucket, side_manifest, models=roster)

        terminal_payload = _make_full_fit_terminal_fixture(
            bucket,
            cohort_id=cohort_id,
            run_id=run_id,
            cutoff=cutoff,
            manifest_checksum=manifest_checksum,
            roster=roster,
            deployment_epochs=dep_epochs,
        )

        # Real registry repair writes rows into fake learning_d1 from terminal payload
        def fake_repair(**kwargs):
            parsed = json.loads(kwargs["payload_summary"])
            for reg in parsed["registrations"].values():
                learning_d1.artifact_rows[reg["artifact_id"]] = {
                    **reg,
                    "offline_evidence_json": json.dumps({"registration": reg}, sort_keys=True),
                    "promotion_decision": "not_evaluated",
                    "approval_state": "not_required",
                }
            return {"status": "repaired", "run_id": kwargs["expected_run_id"], "models": roster, "written": len(roster)}

        monkeypatch.setattr(wf, "_repair_completed_oof_registry_owner", fake_repair)

        receipt_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.json"
        if mode == "modal":
            orch_result = {"function_call_id": "fc-modal-gc3"}

            async def fake_poll(fc_id: str):
                assert fc_id == "fc-modal-gc3"
                return {"status": "completed", "result": {"durable_followup_payload": terminal_payload}}

            _install_fake_modal(monkeypatch, poll_retrain_orchestrator=fake_poll)
        else:
            _install_modal_poison_pill(monkeypatch)
            orch_result = {
                "producer": "colab",
                "request_path": f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.{run_id}.request.json",
                "request_sha256": "7" * 64,
            }

        receipt = {
            "schema_version": "active8-oof-full-fit-receipt-v1",
            "input_identity": "id-gc3",
            "status": "dispatched",
            "cohort_id": cohort_id,
            "knowledge_cutoff_date": cutoff,
            "run_id": run_id,
            "attempt": 1,
            "release_models": roster,
            "promotion_eligible_models": roster,
            "pit_certification_sha256": TEST_PIT_SHA,
            "dispatch": {
                "status": "dispatched",
                "run_id": run_id,
                "lock_key": f"retrain:{cutoff}",
                "orchestrator_result": orch_result,
            },
        }
        bucket.store[receipt_path] = json.dumps(receipt, sort_keys=True).encode("utf-8")

        if mode == "colab":
            # Before terminal blob arrives -> pending + external_compute_pending=True + 64 cap
            pending = asyncio.run(wf.dispatch_oof_full_fit_training(
                manifest=side_manifest,
                knowledge_cutoff_date=cutoff,
                bucket=bucket,
                lifecycle_cadence="monthly",
                allow_new_dispatch=False,
                candidate_only=True,
                pit_certification=pit_cert,
                release_models=roster,
                selection_stamp=selection_stamp,
                full_fit_producer="colab",
                deployment_epochs=dep_epochs,
            ))
            assert pending["status"] == "pending"
            assert pending["reason"] == "external_full_fit_still_running"
            assert pending["external_compute_pending"] is True
            assert pending["retry_required"] is True
            assert continuation_limit({"status": "pending", "full_fit_dispatch": pending}) == COMPUTE_WAIT_MAX_ATTEMPTS == 64

            # Now Mac verifier uploads terminal JSON (sort_keys=True) to the deterministic path
            terminal_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.{run_id}.terminal.json"
            bucket.store[terminal_path] = json.dumps(terminal_payload, sort_keys=True).encode("utf-8")

        completed = asyncio.run(wf.dispatch_oof_full_fit_training(
            manifest=side_manifest,
            knowledge_cutoff_date=cutoff,
            bucket=bucket,
            lifecycle_cadence="monthly",
            allow_new_dispatch=False,
            candidate_only=True,
            pit_certification=pit_cert,
            release_models=roster,
            selection_stamp=selection_stamp,
            full_fit_producer=mode,
            deployment_epochs=dep_epochs,
        ))
        return completed, bucket, learning_d1, ops_d1

    modal_completed, modal_bucket, _modal_ld1, _modal_od1 = _run_side("modal")
    colab_completed, colab_bucket, _colab_ld1, colab_od1 = _run_side("colab")

    assert modal_completed["status"] == "completed"
    assert colab_completed["status"] == "completed"
    assert colab_completed["retry_required"] is False
    # Exact release_registry identity between Modal and Colab paths!
    assert colab_completed["release_registry"] == modal_completed["release_registry"]
    assert candidate_registry_complete(colab_completed["release_registry"], roster) is True
    assert artifacts_missing_pit_binding(
        colab_bucket,
        colab_completed["release_registry"],
        receipt_sha256=TEST_PIT_SHA,
        contract_version=TEST_PIT_CONTRACT,
    ) == []

    # Receipt records terminal_payload_path & checksum matching Modal, with NO function_call_id
    colab_receipt = json.loads(
        colab_bucket.store[f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.json"].decode("utf-8")
    )
    modal_receipt = json.loads(
        modal_bucket.store[f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.json"].decode("utf-8")
    )
    assert colab_receipt["terminal_payload_path"] == modal_receipt["terminal_payload_path"]
    assert colab_receipt["terminal_payload_checksum"] == modal_receipt["terminal_payload_checksum"]
    assert "function_call_id" not in colab_receipt
    assert colab_od1.webhook_rows[run_id]["status"] == "completed"
    assert colab_od1.webhook_rows[run_id]["source"] == "ml-controller-external-terminal-poll"
    assert (f"retrain:{cutoff}", {"run_id": run_id}) in released_locks


# ---------------------------------------------------------------------------
# 8. D11 Rollback CLI + external_abandoned lifecycle handling
# ---------------------------------------------------------------------------


def test_d11_rollback_cli_oof_and_full_fit_and_invalid_transitions(capsys):
    from scripts import abandon_external_producer as cli

    cohort_id = "active8-oof-r33-2026-01-19-2026-11-27-tr60-te21"
    cutoff = "2026-12-04"
    run_id = "universal-20261204-colab1"
    bucket = FakeBucket()

    # Seed OOF external_requested dispatch
    dispatch_path = f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"
    bucket.store[dispatch_path] = json.dumps({
        "schema_version": "active8-oof-dispatch-v1",
        "status": "external_requested",
        "producer": "colab",
        "cohort_id": cohort_id,
        "cadence": "monthly",
        "request_path": f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json",
        "request_sha256": "a" * 64,
    }, sort_keys=True).encode("utf-8")

    # Dry-run does not mutate
    rc = cli.main(["--target", "oof", "--cohort-id", cohort_id, "--reason", "wei_d11_l4_6h"], bucket=bucket)
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "dry_run" and out["applied"] is False
    assert json.loads(bucket.store[dispatch_path])["status"] == "external_requested"

    # --apply transitions to external_abandoned
    rc = cli.main(["--target", "oof", "--cohort-id", cohort_id, "--reason", "wei_d11_l4_6h", "--apply"], bucket=bucket)
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "abandoned" and out["applied"] is True
    abandoned_dispatch = json.loads(bucket.store[dispatch_path])
    assert abandoned_dispatch["status"] == "external_abandoned"
    assert abandoned_dispatch["abandoned_reason"] == "wei_d11_l4_6h"

    # Re-abandoning already abandoned dispatch fails closed
    rc = cli.main(["--target", "oof", "--cohort-id", cohort_id, "--reason", "again", "--apply"], bucket=bucket)
    assert rc == 1
    err = json.loads(capsys.readouterr().err)
    assert "external_abandon_invalid_status:external_abandoned" in err["error"]

    # Non-external Modal dispatch fails closed
    modal_cid = "active8-oof-modal-only"
    bucket.store[f"walk_forward/oof_cohorts/{modal_cid}/dispatch.json"] = json.dumps({
        "status": "spawned",
        "function_call_id": "fc-123",
        "cohort_id": modal_cid,
    }).encode("utf-8")
    rc = cli.main(["--target", "oof", "--cohort-id", modal_cid, "--reason", "nope", "--apply"], bucket=bucket)
    assert rc == 1
    assert "external_abandon_not_external_producer" in json.loads(capsys.readouterr().err)["error"]

    # Full-fit external receipt: dry-run then apply
    receipt_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.json"
    bucket.store[receipt_path] = json.dumps({
        "schema_version": "active8-oof-full-fit-receipt-v1",
        "status": "dispatched",
        "cohort_id": cohort_id,
        "knowledge_cutoff_date": cutoff,
        "run_id": run_id,
        "dispatch": {
            "lock_key": f"retrain:{cutoff}",
            "orchestrator_result": {"producer": "colab", "request_path": "p", "request_sha256": "b" * 64},
        },
    }, sort_keys=True).encode("utf-8")

    # Wrong expected-run-id fails closed
    rc = cli.main(
        ["--target", "full-fit", "--cohort-id", cohort_id, "--cutoff", cutoff, "--expected-run-id", "wrong", "--reason", "d11"],
        bucket=bucket,
    )
    assert rc == 1
    assert "external_abandon_run_id_mismatch" in json.loads(capsys.readouterr().err)["error"]

    # Dry-run succeeds without write
    rc = cli.main(
        ["--target", "full-fit", "--cohort-id", cohort_id, "--cutoff", cutoff, "--expected-run-id", run_id, "--reason", "d11"],
        bucket=bucket,
    )
    assert rc == 0
    assert json.loads(capsys.readouterr().out)["applied"] is False
    assert json.loads(bucket.store[receipt_path])["status"] == "dispatched"

    # --apply writes external_abandoned and releases retrain_lock
    released_calls: list[tuple[str, dict[str, Any] | None]] = []

    def fake_lock_release(key: str, *, expected_metadata: dict[str, Any] | None = None) -> bool:
        released_calls.append((key, expected_metadata))
        return True

    rc = cli.main(
        ["--target", "full-fit", "--cohort-id", cohort_id, "--cutoff", cutoff, "--expected-run-id", run_id, "--reason", "d11", "--apply"],
        bucket=bucket,
        lock_release_fn=fake_lock_release,
    )
    assert rc == 0
    apply_out = json.loads(capsys.readouterr().out)
    assert apply_out["status"] == "abandoned"
    assert apply_out["lock_release"] == {
        "attempted": True,
        "released": True,
        "lock_key": f"retrain:{cutoff}",
        "expected_metadata": {"run_id": run_id},
    }
    assert released_calls == [(f"retrain:{cutoff}", {"run_id": run_id})]
    abandoned_receipt = json.loads(bucket.store[receipt_path])
    assert abandoned_receipt["status"] == "external_abandoned"
    assert abandoned_receipt["retry_required"] is False

    # Terminal payload already present blocks abandon
    cid2 = "active8-oof-terminal-present"
    bucket.store[f"walk_forward/oof_cohorts/{cid2}/full_fit/{cutoff}.json"] = json.dumps({
        "status": "dispatched",
        "cohort_id": cid2,
        "knowledge_cutoff_date": cutoff,
        "run_id": "run-term",
        "dispatch": {"orchestrator_result": {"producer": "colab", "request_path": "p", "request_sha256": "c" * 64}},
    }).encode("utf-8")
    bucket.store[f"walk_forward/oof_cohorts/{cid2}/full_fit/{cutoff}.run-term.terminal.json"] = b'{"status":"completed"}'
    rc = cli.main(
        ["--target", "full-fit", "--cohort-id", cid2, "--cutoff", cutoff, "--reason", "too_late", "--apply"],
        bucket=bucket,
    )
    assert rc == 1
    assert "external_abandon_terminal_payload_already_present" in json.loads(capsys.readouterr().err)["error"]


def test_external_abandoned_blocks_continuation_and_colab_but_allows_modal_rollback(monkeypatch):
    from routers import retrain_trigger as rt
    from routers import walk_forward as wf
    from services import active8_full_fit_reuse, training_source_preflight
    from services.oof_continuation import probe_exact_cohort_wait

    cohort_id = "c-r33-abandoned"
    cutoff = "2026-12-04"
    bucket = FakeBucket()

    # 1) OOF external_abandoned fails closed in probe_exact_cohort_wait
    bucket.store[f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"] = json.dumps({
        "status": "external_abandoned",
        "producer": "colab",
        "cohort_id": cohort_id,
        "abandoned_reason": "wei_d11",
    }).encode("utf-8")
    _install_modal_poison_pill(monkeypatch)
    with pytest.raises(ValueError, match="oof_exact_cohort_external_abandoned"):
        asyncio.run(probe_exact_cohort_wait(bucket, cohort_id))

    # 2) Full-fit external_abandoned skipped by find_prior_full_fit_receipt
    plan = {
        "status": "ready",
        "release_models": list(R33_MODELS),
        "model_profile_schema_version": R33_PROFILE,
        "promotion_eligible_models": list(R33_MODELS),
        "tree_models": [],
        "feature_consensus": {},
        "train_model_groups": ["tree"],
        "artifact_lifecycle_targets": [],
        "promotion_evidence": {m: {"decision": "PASS"} for m in R33_MODELS},
    }
    manifest = {
        "cohort_id": cohort_id,
        "manifest_checksum": "1" * 64,
        "end_date": "2026-11-27",
        "model_profile_schema_version": R33_PROFILE,
    }
    dep_epochs = _seed_7_fold_epoch_windows(bucket, manifest, models=list(R33_MODELS))
    identity = active8_full_fit_reuse.full_fit_input_identity(manifest, plan)
    receipt_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.json"
    bucket.store[receipt_path] = json.dumps({
        "schema_version": "active8-oof-full-fit-receipt-v1",
        "input_identity": identity,
        "status": "external_abandoned",
        "retry_required": False,
        "cohort_id": cohort_id,
        "knowledge_cutoff_date": cutoff,
        "run_id": "universal-abandoned-1",
        "release_models": list(R33_MODELS),
        "promotion_eligible_models": list(R33_MODELS),
        "dispatch": {"orchestrator_result": {"producer": "colab", "request_path": "p", "request_sha256": "d" * 64}},
    }, sort_keys=True).encode("utf-8")

    assert active8_full_fit_reuse.find_prior_full_fit_receipt(
        bucket=bucket, manifest=manifest, plan=plan, cutoff="2026-12-05"
    ) is None

    monkeypatch.setattr(wf, "build_oof_full_fit_dispatch_plan", lambda _m, **_kw: plan)
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda *a, **k: {})

    # Poll-only or colab re-dispatch on abandoned receipt -> blocked fail-closed
    blocked_poll = asyncio.run(wf.dispatch_oof_full_fit_training(
        manifest=manifest,
        knowledge_cutoff_date=cutoff,
        bucket=bucket,
        lifecycle_cadence="monthly",
        allow_new_dispatch=False,
        candidate_only=True,
        full_fit_producer="colab",
    ))
    assert blocked_poll["status"] == "blocked"
    assert blocked_poll["reason"] == "full_fit_external_abandoned"
    assert blocked_poll["retry_required"] is False

    blocked_colab = asyncio.run(wf.dispatch_oof_full_fit_training(
        manifest=manifest,
        knowledge_cutoff_date=cutoff,
        bucket=bucket,
        lifecycle_cadence="monthly",
        allow_new_dispatch=True,
        candidate_only=True,
        full_fit_producer="colab",
    ))
    assert blocked_colab["status"] == "blocked"
    assert blocked_colab["reason"] == "full_fit_external_abandoned"

    # Modal rollback (allow_new_dispatch=True, full_fit_producer="modal") replaces abandoned receipt cleanly
    seen_req: list[Any] = []

    async def fake_trigger(req, request=None):
        seen_req.append(req)
        return {
            "status": "dispatched",
            "run_id": "universal-modal-rollback-2",
            "lock_key": f"retrain:{cutoff}",
            "orchestrator_result": {"function_call_id": "fc-rollback-2"},
        }

    monkeypatch.setattr(rt, "trigger_universal_retrain", fake_trigger)
    rolled_back = asyncio.run(wf.dispatch_oof_full_fit_training(
        manifest=manifest,
        knowledge_cutoff_date=cutoff,
        bucket=bucket,
        lifecycle_cadence="monthly",
        allow_new_dispatch=True,
        candidate_only=True,
        full_fit_producer="modal",
    ))
    assert rolled_back["status"] == "dispatched"
    assert rolled_back["run_id"] == "universal-modal-rollback-2"
    assert rolled_back["replaced_abandoned_run_id"] == "universal-abandoned-1"
    assert seen_req[0].full_fit_producer == "modal"
    assert seen_req[0].deployment_epochs == dep_epochs


def test_lifecycle_propagates_producer_env_overrides_and_direct_r33_kwargs(monkeypatch):
    """Verify producers flow via Cloud Run env_overrides and direct kwargs to run_r33_monthly_lifecycle (no ContextVar)."""
    from routers import walk_forward as wf
    from services import cloud_run_jobs_client, r33_monthly_lifecycle, trading_config_loader, walk_forward_retrain

    _install_modal_poison_pill(monkeypatch)
    assert not hasattr(wf, "_CURRENT_FULL_FIT_PRODUCER")
    monkeypatch.delenv("OOF_MATERIALIZE_JOB_EXECUTION", raising=False)

    captured_env: list[dict[str, str]] = []

    class FakeJobClient:
        def __init__(self, job_name: str):
            self.job_name = job_name

        def run_job(self, *, env_overrides: dict[str, str]):
            captured_env.append(dict(env_overrides))
            return types.SimpleNamespace(execution_id="exec-1", execution_name="jobs/exec-1")

    class _Cfg:
        config = {}

    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", lambda: _Cfg())
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: FakeBucket())
    monkeypatch.setattr(cloud_run_jobs_client, "CloudRunJobsClient", FakeJobClient)

    # 1) Card #1040: monthly cadence omitting producers is blocked (never silently defaults to modal);
    # non-monthly cadence omitting producers still omits external producer env vars,
    # and explicit monthly modal propagates "modal" so Cloud Run Job knows it was explicit.
    with pytest.raises(wf.HTTPException) as exc_missing:
        asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
            cadence="monthly",
            model_profile_schema_version=R33_PROFILE,
            end_date="2026-12-04",
            dry_run=False,
            promote=False,
            dispatch_full_fit=True,
        )))
    assert exc_missing.value.status_code == 422
    assert "monthly_oof_lifecycle_requires_explicit_producers" in str(exc_missing.value.detail)

    res_weekly = asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
        cadence="weekly",
        model_profile_schema_version=R33_PROFILE,
        end_date="2026-12-04",
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
    )))
    assert res_weekly["status"] == "spawned"
    assert "OOF_MATERIALIZE_OOF_PRODUCER" not in captured_env[-1]
    assert "OOF_MATERIALIZE_FULL_FIT_PRODUCER" not in captured_env[-1]

    res_modal = asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date="2026-12-04",
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
        oof_producer="modal",
        full_fit_producer="modal",
    )))
    assert res_modal["status"] == "spawned"
    assert captured_env[-1]["OOF_MATERIALIZE_OOF_PRODUCER"] == "modal"
    assert captured_env[-1]["OOF_MATERIALIZE_FULL_FIT_PRODUCER"] == "modal"

    # 2) Colab mode propagates both producer env overrides
    res_colab = asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date="2026-12-04",
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
        oof_producer="colab",
        full_fit_producer="colab",
    )))
    assert res_colab["status"] == "spawned"
    assert captured_env[-1]["OOF_MATERIALIZE_OOF_PRODUCER"] == "colab"
    assert captured_env[-1]["OOF_MATERIALIZE_FULL_FIT_PRODUCER"] == "colab"

    # 3) Inside job execution, oof_producer and full_fit_producer are passed directly to run_r33_monthly_lifecycle
    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    days = _dec_trading_days()
    cohort_days = days[-207:]
    cohort_id = (
        f"active8-oof-{wf.OOF_COHORT_ID_VERSION}-"
        f"{R33_PROFILE.removeprefix('active8-release-model-profiles-')}-"
        f"{wf.R33_ROSTER_COHORT_TAG}-{cohort_days[0]}-{cohort_days[-1]}-tr60-te21"
    )
    manifest_path = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
    manifest = {
        "status": "ready",
        "cohort_id": cohort_id,
        "model_profile_schema_version": R33_PROFILE,
        "prep_gcs_prefix": "universal/oof_forward_prep_v2/dec-r33",
        "start_date": cohort_days[0],
        "end_date": cohort_days[-1],
    }
    bucket = FakeBucket({manifest_path: json.dumps(manifest).encode("utf-8")})
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(wf, "_latest_ready_oof_manifest", lambda *a, **k: (manifest_path, manifest))
    monkeypatch.setattr(wf, "_latest_canonical_prep_prefix", lambda *a, **k: manifest["prep_gcs_prefix"])
    monkeypatch.setattr(wf, "_oof_lifecycle_calendar", lambda *a, **k: (days, {"cutoff": cohort_days[-1]}))

    observed_kwargs: list[dict[str, Any]] = []

    async def fake_r33(**kwargs):
        observed_kwargs.append(dict(kwargs))
        return {"status": "pending", "materialization_owner": "r33_monthly_candidate"}

    monkeypatch.setattr(r33_monthly_lifecycle, "run_r33_monthly_lifecycle", fake_r33)
    asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date=cohort_days[-1],
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
        oof_producer="colab",
        full_fit_producer="colab",
    )))
    assert len(observed_kwargs) == 1
    assert observed_kwargs[0]["oof_producer"] == "colab"
    assert observed_kwargs[0]["full_fit_producer"] == "colab"


# ---------------------------------------------------------------------------
# 9. B1: dispatch.json producer persistence, continuation recovery & 409 conflict
# ---------------------------------------------------------------------------


def test_b1_continuation_recovers_persisted_producers_from_dispatch_and_rejects_conflict(monkeypatch):
    """Continuation omitting producers adopts dispatch.json; explicit conflicting producer -> HTTP 409."""
    from fastapi import HTTPException
    from routers import walk_forward as wf
    from services import r33_monthly_lifecycle, trading_config_loader, walk_forward_retrain
    import oof_materialize_job_main as job

    _install_modal_poison_pill(monkeypatch)
    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    monkeypatch.delenv("OOF_MATERIALIZE_OOF_PRODUCER", raising=False)
    monkeypatch.delenv("OOF_MATERIALIZE_FULL_FIT_PRODUCER", raising=False)

    days = _dec_trading_days()
    cohort_days = days[-207:]
    cohort_id = (
        f"active8-oof-{wf.OOF_COHORT_ID_VERSION}-"
        f"{R33_PROFILE.removeprefix('active8-release-model-profiles-')}-"
        f"{wf.R33_ROSTER_COHORT_TAG}-{cohort_days[0]}-{cohort_days[-1]}-tr60-te21"
    )
    manifest_path = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
    dispatch_path = f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"
    manifest = {
        "status": "ready",
        "cohort_id": cohort_id,
        "model_profile_schema_version": R33_PROFILE,
        "prep_gcs_prefix": "universal/oof_forward_prep_v2/dec-r33",
        "start_date": cohort_days[0],
        "end_date": cohort_days[-1],
        "manifest_checksum": "1" * 64,
    }
    dispatch = {
        "schema_version": "active8-oof-dispatch-v1",
        "status": "external_requested",
        "producer": "colab",
        "oof_producer": "colab",
        "full_fit_producer": "colab",
        "cohort_id": cohort_id,
        "cadence": "monthly",
        "request_path": f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json",
        "request_sha256": "f" * 64,
    }
    bucket = FakeBucket({
        manifest_path: json.dumps(manifest, sort_keys=True).encode("utf-8"),
        dispatch_path: json.dumps(dispatch, sort_keys=True).encode("utf-8"),
    })

    class _Cfg:
        config = {}

    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", lambda: _Cfg())
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(wf, "_exact_ready_oof_manifest", lambda b, cid: (manifest_path, manifest, TEST_SOURCE_SHA))
    monkeypatch.setattr(wf, "_latest_canonical_prep_prefix", lambda *a, **k: manifest["prep_gcs_prefix"])
    monkeypatch.setattr(wf, "_oof_lifecycle_calendar", lambda *a, **k: (days, {"cutoff": cohort_days[-1]}))

    seen: list[dict[str, Any]] = []

    async def fake_r33(**kwargs):
        seen.append(dict(kwargs))
        return {"status": "pending", "materialization_owner": "r33_monthly_candidate"}

    monkeypatch.setattr(r33_monthly_lifecycle, "run_r33_monthly_lifecycle", fake_r33)

    # 1) Continuation omitting oof_producer/full_fit_producer (and even model_profile_schema_version)
    #    recovers ("colab", "colab") from dispatch.json and passes them directly to run_r33_monthly_lifecycle.
    res = asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
        cadence="monthly",
        end_date=cohort_days[-1],
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
        expected_cohort_id=cohort_id,
        continuation_attempt=1,
        continuation_only=True,
    )))
    assert res["status"] == "pending"
    assert seen[-1]["oof_producer"] == "colab"
    assert seen[-1]["full_fit_producer"] == "colab"

    # 2) Same continuation executed via oof_materialize_job_main._execute_oof_lifecycle with unset env vars
    #    does NOT mark modal as explicit in model_fields_set and still recovers ("colab", "colab").
    monkeypatch.setenv("OOF_MATERIALIZE_MODEL_PROFILE_SCHEMA", R33_PROFILE)
    res_job = asyncio.run(job._execute_oof_lifecycle(
        cadence="monthly",
        end_date=cohort_days[-1],
        promote=False,
        dispatch_full_fit=True,
        expected_cohort_id=cohort_id,
        continuation_attempt=2,
        continuation_only=True,
    ))
    assert res_job["status"] == "pending"
    assert seen[-1]["oof_producer"] == "colab"
    assert seen[-1]["full_fit_producer"] == "colab"

    # 3) Explicit conflicting full_fit_producer="modal" fails closed with HTTP 409.
    with pytest.raises(HTTPException) as exc_ff:
        asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
            cadence="monthly",
            model_profile_schema_version=R33_PROFILE,
            end_date=cohort_days[-1],
            dry_run=False,
            promote=False,
            dispatch_full_fit=True,
            expected_cohort_id=cohort_id,
            continuation_attempt=2,
            continuation_only=True,
            full_fit_producer="modal",
        )))
    assert exc_ff.value.status_code == 409
    assert "full_fit_producer_dispatch_conflict" in str(exc_ff.value.detail)

    # 4) Explicit conflicting oof_producer="modal" fails closed with HTTP 409.
    with pytest.raises(HTTPException) as exc_oof:
        asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
            cadence="monthly",
            model_profile_schema_version=R33_PROFILE,
            end_date=cohort_days[-1],
            dry_run=False,
            promote=False,
            dispatch_full_fit=True,
            expected_cohort_id=cohort_id,
            continuation_attempt=2,
            continuation_only=True,
            oof_producer="modal",
        )))
    assert exc_oof.value.status_code == 409
    assert "oof_producer_dispatch_conflict" in str(exc_oof.value.detail)

    # 5) materialize_walk_forward_oof explicit conflict against dispatch.json -> HTTP 409.
    with pytest.raises(HTTPException) as exc_mat:
        asyncio.run(wf.materialize_walk_forward_oof(wf.OofMaterializeRequest(
            cohort_id=cohort_id,
            knowledge_cutoff_date=cohort_days[-1],
            lifecycle_cadence="monthly",
            full_fit_producer="modal",
        )))
    assert exc_mat.value.status_code == 409
    assert "full_fit_producer_dispatch_conflict" in str(exc_mat.value.detail)


# ---------------------------------------------------------------------------
# 10. B2: per-run full-fit request path allows clean attempt-2 colab retry
# ---------------------------------------------------------------------------


def test_b2_colab_full_fit_retry_after_terminal_error_uses_per_run_request_path(monkeypatch):
    """Attempt 1 colab full-fit terminal error -> attempt 2 with new run_id writes new per-run request.json cleanly."""
    from google.cloud import storage
    from routers import retrain_trigger as rt
    from routers import walk_forward as wf
    from services import active8_full_fit_reuse, retrain_lock, training_source_preflight
    from services.external_producer import full_fit_request_path, full_fit_terminal_path
    from services.r33_monthly_lifecycle import full_fit_execution_receipt_path

    _install_modal_poison_pill(monkeypatch)
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", TEST_SOURCE_SHA)
    monkeypatch.setenv("GCS_BUCKET_NAME", "fake-r33-bucket")

    cohort_id = "c-r33-b2-retry"
    cutoff = "2026-12-04"
    manifest_checksum = "1" * 64
    roster = list(R33_MODELS)
    bucket = FakeBucket()
    learning_d1 = FakeD1Client()
    ops_d1 = FakeD1Client()

    monkeypatch.setattr(wf, "LEARNING_D1_CLIENT", learning_d1)
    monkeypatch.setattr(wf, "OPS_D1_CLIENT", ops_d1)
    monkeypatch.setattr(rt, "OPS_D1_CLIENT", ops_d1)
    monkeypatch.setattr(storage, "Client", lambda: types.SimpleNamespace(bucket=lambda _name: bucket))
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda *a, **k: {})
    monkeypatch.setattr(active8_full_fit_reuse, "find_prior_full_fit_receipt", lambda **kw: None)
    monkeypatch.setattr(active8_full_fit_reuse, "full_fit_input_identity", lambda m, p: "id-b2")
    monkeypatch.setattr(retrain_lock, "release", lambda *a, **k: True)
    monkeypatch.setattr(rt, "retrain_lock", retrain_lock)

    verified_prep = {
        "gcs_prefix": "universal/oof_forward_prep_v2/dec-r33",
        "batch_count": 5,
        "manifest_checksum": "a" * 64,
        "sequence_gcs_prefix": "universal/sequence_long/dec",
        "sequence_manifest_checksum": "b" * 64,
        "target_semantic_version": TEST_TARGET_SEMANTIC,
        "producer_source_sha": TEST_SOURCE_SHA,
        "schema_version": rt.ACTIVE8_ADJUSTED_PREP_SCHEMA_VERSION,
        "pit_contract_version": TEST_PIT_CONTRACT,
    }
    verified_seq = {
        "gcs_prefix": "universal/sequence_long/dec",
        "batch_count": 5,
        "manifest_checksum": "b" * 64,
        "artifact_checksum": "b" * 64,
        "lineage_manifest_checksum": "b" * 64,
    }
    verified_pool = {
        "path": f"walk_forward/oof_cohorts/{cohort_id}/full_fit/feature_pool.json",
        "artifact_checksum": "d" * 64,
    }
    monkeypatch.setattr(rt, "_verify_prebuilt_canonical_prep", lambda **kw: verified_prep)
    monkeypatch.setattr(rt, "_verify_prebuilt_sequence_prep", lambda **kw: verified_seq)
    monkeypatch.setattr(rt, "_verify_prebuilt_feature_pool", lambda **kw: verified_pool)
    monkeypatch.setattr(
        "services.pit_certification.verify_bound_receipt",
        lambda *a, **k: {
            "certified": True,
            "reasons": [],
            "receipt_sha256": TEST_PIT_SHA,
            "attached": {"receipt": {"contract_version": TEST_PIT_CONTRACT}, "receipt_sha256": TEST_PIT_SHA},
        },
    )

    from services.active8_release_training_contract import release_execution_scope
    canonical_groups, canonical_targets = release_execution_scope(roster)
    plan = {
        "status": "ready",
        "release_models": roster,
        "model_profile_schema_version": R33_PROFILE,
        "promotion_eligible_models": roster,
        "tree_models": [],
        "feature_consensus": {},
        "feature_lineage_ready": False,
        "train_model_groups": list(canonical_groups),
        "artifact_lifecycle_targets": list(canonical_targets),
        "promotion_evidence": {m: {"decision": "PASS"} for m in roster},
    }
    manifest = {
        "cohort_id": cohort_id,
        "manifest_checksum": manifest_checksum,
        "end_date": "2026-11-27",
        "model_profile_schema_version": R33_PROFILE,
        "target_semantic_version": TEST_TARGET_SEMANTIC,
        "prep_gcs_prefix": verified_prep["gcs_prefix"],
        "sequence_gcs_prefix": verified_seq["gcs_prefix"],
        "sequence_batch_count": 5,
        "prep_manifest": {"manifest_checksum": "a" * 64, "producer_source_sha": TEST_SOURCE_SHA},
        "sequence_manifest": {"artifact_checksum": "b" * 64, "batch_checksums": {"batch_0": "c" * 64}},
    }
    dep_epochs = _seed_7_fold_epoch_windows(bucket, manifest, models=roster)
    pit_cert = {"receipt": {"contract_version": TEST_PIT_CONTRACT}, "receipt_sha256": TEST_PIT_SHA}
    monkeypatch.setattr(wf, "build_oof_full_fit_dispatch_plan", lambda _m, **_kw: plan)

    run_ids = iter(["universal-b2-attempt1", "universal-b2-attempt2"])

    async def fake_trigger_universal_retrain(req, request=None):
        rid = next(run_ids)
        return await rt._dispatch_prebuilt_oof_full_fit(
            req=req,
            request=request,
            run_id=rid,
            run_date=cutoff,
            lock_key=f"retrain:{cutoff}",
        )

    monkeypatch.setattr(rt, "trigger_universal_retrain", fake_trigger_universal_retrain)

    # Attempt 1 dispatches with run_id_1
    attempt1 = asyncio.run(wf.dispatch_oof_full_fit_training(
        manifest=manifest,
        knowledge_cutoff_date=cutoff,
        bucket=bucket,
        lifecycle_cadence="monthly",
        allow_new_dispatch=True,
        candidate_only=True,
        pit_certification=pit_cert,
        release_models=roster,
        full_fit_producer="colab",
        deployment_epochs=dep_epochs,
    ))
    assert attempt1["status"] == "dispatched"
    assert attempt1["attempt"] == 1
    assert attempt1["run_id"] == "universal-b2-attempt1"
    req_path_1 = full_fit_request_path(cohort_id, cutoff, "universal-b2-attempt1")
    assert attempt1["dispatch"]["orchestrator_result"]["request_path"] == req_path_1
    assert req_path_1 in bucket.store
    req_doc_1 = json.loads(bucket.store[req_path_1].decode("utf-8"))
    assert req_doc_1["release_training_contract"]["deployment_epochs"] == dep_epochs
    # Verify path alignment with C6 full_fit_execution_receipt_path
    exec_receipt_1 = full_fit_execution_receipt_path(cohort_id, cutoff, "universal-b2-attempt1")
    assert req_path_1.replace(".request.json", ".execution_receipt.json") == exec_receipt_1

    # Attempt 1 finishes with a valid identity-bound terminal error blob
    err_terminal_path = full_fit_terminal_path(cohort_id, cutoff, "universal-b2-attempt1")
    bucket.store[err_terminal_path] = json.dumps({
        "status": "error",
        "run_id": "universal-b2-attempt1",
        "cohort_id": cohort_id,
        "oof_lifecycle_resume": {
            "cohort_id": cohort_id,
            "source_manifest_checksum": manifest_checksum,
            "knowledge_cutoff_date": cutoff,
            "cadence": "monthly",
        },
        "error": "colab_session_preempted",
    }, sort_keys=True).encode("utf-8")

    # Attempt 2 retries cleanly with run_id_2 -> NO external_request_conflict!
    attempt2 = asyncio.run(wf.dispatch_oof_full_fit_training(
        manifest=manifest,
        knowledge_cutoff_date=cutoff,
        bucket=bucket,
        lifecycle_cadence="monthly",
        allow_new_dispatch=True,
        candidate_only=True,
        pit_certification=pit_cert,
        release_models=roster,
        full_fit_producer="colab",
        deployment_epochs=dep_epochs,
    ))
    assert attempt2["status"] == "dispatched"
    assert attempt2["attempt"] == 2
    assert attempt2["run_id"] == "universal-b2-attempt2"
    req_path_2 = full_fit_request_path(cohort_id, cutoff, "universal-b2-attempt2")
    assert attempt2["dispatch"]["orchestrator_result"]["request_path"] == req_path_2
    assert req_path_2 != req_path_1
    assert req_path_1 in bucket.store and req_path_2 in bucket.store
    req_doc_2 = json.loads(bucket.store[req_path_2].decode("utf-8"))
    assert req_doc_2["release_training_contract"]["deployment_epochs"] == dep_epochs
    assert (
        req_doc_2["release_training_contract"]["contract_checksum"]
        == req_doc_1["release_training_contract"]["contract_checksum"]
    )


# ---------------------------------------------------------------------------
# 11. B3: non-R33 or non-monthly external producer -> HTTP 422 fail-closed
# ---------------------------------------------------------------------------


def test_b3_non_r33_and_non_monthly_external_producer_rejected_422(monkeypatch):
    """Non-R33 profile or non-monthly cadence with colab producer must fail closed with HTTP 422."""
    from fastapi import HTTPException
    from routers import retrain_trigger as rt
    from routers import walk_forward as wf
    from services import walk_forward_retrain
    from services.formal_feature_contract import EXO131_PROFILE

    _install_modal_poison_pill(monkeypatch)
    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: FakeBucket())

    # 1) OofLifecycleRequest: non-R33 profile (monthly) with oof_producer=colab -> 422
    with pytest.raises(HTTPException) as exc1:
        asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
            cadence="monthly",
            model_profile_schema_version=EXO131_PROFILE,
            oof_producer="colab",
        )))
    assert exc1.value.status_code == 422
    assert "external_producer_requires_r33_profile" in str(exc1.value.detail)

    # 2) OofLifecycleRequest: non-R33 profile (monthly) with full_fit_producer=colab -> 422
    with pytest.raises(HTTPException) as exc2:
        asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
            cadence="monthly",
            model_profile_schema_version="active8-release-model-profiles-v3",
            full_fit_producer="colab",
        )))
    assert exc2.value.status_code == 422
    assert "external_producer_requires_r33_profile" in str(exc2.value.detail)

    # 3) OofLifecycleRequest: non-monthly cadence (daily / weekly) even with R33_PROFILE -> 422
    for bad_cadence in ("daily", "weekly"):
        with pytest.raises(HTTPException) as exc3:
            asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
                cadence=bad_cadence,
                model_profile_schema_version=R33_PROFILE,
                oof_producer="colab",
            )))
        assert exc3.value.status_code == 422
        assert "external_producer_requires_monthly_cadence" in str(exc3.value.detail)

        with pytest.raises(HTTPException) as exc4:
            asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
                cadence=bad_cadence,
                model_profile_schema_version=R33_PROFILE,
                full_fit_producer="colab",
            )))
        assert exc4.value.status_code == 422
        assert "external_producer_requires_monthly_cadence" in str(exc4.value.detail)

    # 4) WalkForwardRequest: non-R33 profile with oof_producer=colab -> 422
    with pytest.raises(HTTPException) as exc5:
        asyncio.run(wf.walk_forward_run(wf.WalkForwardRequest(
            start_date="2026-01-19",
            end_date="2026-11-27",
            model_profile_schema_version=EXO131_PROFILE,
            confirm=True,
            oof_producer="colab",
        )))
    assert exc5.value.status_code == 422
    assert "external_producer_requires_r33_profile" in str(exc5.value.detail)

    # 5) OofMaterializeRequest: non-monthly cadence with full_fit_producer=colab -> 422
    with pytest.raises(HTTPException) as exc6:
        asyncio.run(wf.materialize_walk_forward_oof(wf.OofMaterializeRequest(
            cohort_id="c-daily-1",
            knowledge_cutoff_date="2026-12-04",
            lifecycle_cadence="daily",
            full_fit_producer="colab",
        )))
    assert exc6.value.status_code == 422
    assert "external_producer_requires_monthly_cadence" in str(exc6.value.detail)

    # 6) dispatch_oof_full_fit_training: non-R33 or non-monthly -> 422
    monkeypatch.setattr(
        wf,
        "build_oof_full_fit_dispatch_plan",
        lambda _m, **_kw: {"status": "ready", "model_profile_schema_version": EXO131_PROFILE, "release_models": []},
    )
    with pytest.raises(HTTPException) as exc7:
        asyncio.run(wf.dispatch_oof_full_fit_training(
            manifest={"cohort_id": "c-exo", "model_profile_schema_version": EXO131_PROFILE},
            knowledge_cutoff_date="2026-12-04",
            bucket=FakeBucket(),
            lifecycle_cadence="monthly",
            full_fit_producer="colab",
        ))
    assert exc7.value.status_code == 422

    # 7) trigger_universal_retrain: non-R33 or non-monthly full_fit_producer=colab -> 422
    with pytest.raises(HTTPException) as exc8:
        asyncio.run(rt.trigger_universal_retrain(rt.UniversalRetrainTriggerRequest(
            model_profile_schema_version=EXO131_PROFILE,
            prebuilt_prep_gcs_prefix="universal/oof_forward_prep_v2/x",
            oof_lifecycle_resume={"cadence": "monthly"},
            full_fit_producer="colab",
        )))
    assert exc8.value.status_code == 422

    with pytest.raises(HTTPException) as exc9:
        asyncio.run(rt.trigger_universal_retrain(rt.UniversalRetrainTriggerRequest(
            model_profile_schema_version=R33_PROFILE,
            prebuilt_prep_gcs_prefix="universal/oof_forward_prep_v2/x",
            oof_lifecycle_resume={"cadence": "daily"},
            full_fit_producer="colab",
        )))
    assert exc9.value.status_code == 422


# ---------------------------------------------------------------------------
# 12. M1: external terminal branch identity checks fail-closed without retry
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "case_name,mutator,expected_err",
    [
        ("missing_run_id", lambda p: p.pop("run_id", None), "external_terminal_run_id_missing"),
        ("empty_run_id", lambda p: p.__setitem__("run_id", "   "), "external_terminal_run_id_missing"),
        ("mismatched_run_id", lambda p: p.__setitem__("run_id", "wrong-run"), "external_terminal_run_id_mismatch"),
        ("missing_resume", lambda p: p.pop("oof_lifecycle_resume", None), "external_terminal_oof_lifecycle_resume_missing"),
        (
            "mismatched_resume_cohort",
            lambda p: p["oof_lifecycle_resume"].__setitem__("cohort_id", "other-cohort"),
            "external_terminal_cohort_id_mismatch",
        ),
        (
            "mismatched_manifest_checksum",
            lambda p: p["oof_lifecycle_resume"].__setitem__("source_manifest_checksum", "9" * 64),
            "external_terminal_source_manifest_checksum_mismatch",
        ),
    ],
)
def test_m1_external_terminal_invalid_identity_fails_closed_without_retry(
    monkeypatch, case_name, mutator, expected_err
):
    """Missing/mismatched run_id, cohort_id, or source_manifest_checksum fails closed (blocked, 0 retries)."""
    from routers import retrain_trigger as rt
    from routers import walk_forward as wf
    from services import active8_full_fit_reuse

    _install_modal_poison_pill(monkeypatch)
    cohort_id = "c-r33-m1"
    cutoff = "2026-12-04"
    run_id = "universal-m1-run1"
    manifest_checksum = "1" * 64
    roster = list(R33_MODELS)
    bucket = FakeBucket()
    learning_d1 = FakeD1Client()
    ops_d1 = FakeD1Client()

    monkeypatch.setattr(wf, "LEARNING_D1_CLIENT", learning_d1)
    monkeypatch.setattr(wf, "OPS_D1_CLIENT", ops_d1)
    monkeypatch.setattr(active8_full_fit_reuse, "find_prior_full_fit_receipt", lambda **kw: None)
    monkeypatch.setattr(active8_full_fit_reuse, "full_fit_input_identity", lambda m, p: "id-m1")

    plan = {
        "status": "ready",
        "release_models": roster,
        "model_profile_schema_version": R33_PROFILE,
        "promotion_eligible_models": roster,
        "tree_models": [],
        "feature_consensus": {},
        "train_model_groups": ["tree"],
        "artifact_lifecycle_targets": [],
        "promotion_evidence": {m: {"decision": "PASS"} for m in roster},
    }
    manifest = {
        "cohort_id": cohort_id,
        "manifest_checksum": manifest_checksum,
        "end_date": "2026-11-27",
        "model_profile_schema_version": R33_PROFILE,
    }
    dep_epochs = _seed_7_fold_epoch_windows(bucket, manifest, models=roster)
    monkeypatch.setattr(wf, "build_oof_full_fit_dispatch_plan", lambda _m, **_kw: plan)

    receipt_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.json"
    bucket.store[receipt_path] = json.dumps({
        "schema_version": "active8-oof-full-fit-receipt-v1",
        "input_identity": "id-m1",
        "status": "dispatched",
        "cohort_id": cohort_id,
        "knowledge_cutoff_date": cutoff,
        "run_id": run_id,
        "attempt": 1,
        "release_models": roster,
        "promotion_eligible_models": roster,
        "dispatch": {
            "status": "dispatched",
            "run_id": run_id,
            "lock_key": f"retrain:{cutoff}",
            "orchestrator_result": {
                "producer": "colab",
                "request_path": f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.{run_id}.request.json",
                "request_sha256": "7" * 64,
            },
        },
    }, sort_keys=True).encode("utf-8")

    payload = {
        "status": "completed",
        "run_id": run_id,
        "cohort_id": cohort_id,
        "oof_lifecycle_resume": {
            "cohort_id": cohort_id,
            "source_manifest_checksum": manifest_checksum,
            "knowledge_cutoff_date": cutoff,
            "cadence": "monthly",
        },
    }
    mutator(payload)
    terminal_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.{run_id}.terminal.json"
    bucket.store[terminal_path] = json.dumps(payload, sort_keys=True).encode("utf-8")

    trigger_calls: list[Any] = []

    async def forbidden_trigger(req, request=None):
        trigger_calls.append(req)
        raise AssertionError("must never re-dispatch on invalid external terminal payload")

    monkeypatch.setattr(rt, "trigger_universal_retrain", forbidden_trigger)

    res = asyncio.run(wf.dispatch_oof_full_fit_training(
        manifest=manifest,
        knowledge_cutoff_date=cutoff,
        bucket=bucket,
        lifecycle_cadence="monthly",
        allow_new_dispatch=True,
        candidate_only=True,
        release_models=roster,
        full_fit_producer="colab",
        deployment_epochs=dep_epochs,
    ))
    assert res["status"] == "blocked", case_name
    assert res["reason"] == "external_terminal_payload_invalid", case_name
    assert expected_err in res["error"], case_name
    assert res["retry_required"] is False, case_name
    assert res["training_dispatched"] is False, case_name
    assert trigger_calls == [], case_name
    # Receipt must not be polluted with terminal_payload_path
    stored_receipt = json.loads(bucket.store[receipt_path].decode("utf-8"))
    assert "terminal_payload_path" not in stored_receipt


# ---------------------------------------------------------------------------
# 13. M2: D11 abandon CAS if_generation_match conflict + lock release
# ---------------------------------------------------------------------------


def test_m2_abandon_cas_prevents_overwriting_concurrent_terminal_update_and_releases_lock_only_on_apply(monkeypatch):
    """CAS rejects stale generation on both OOF dispatch & full-fit receipt; lock is never released on conflict/dry-run."""
    from services import retrain_lock
    from services.external_producer import (
        abandon_external_full_fit_receipt,
        abandon_external_oof_dispatch,
    )

    cohort_id = "c-r33-m2-cas"
    cutoff = "2026-12-04"
    run_id = "universal-m2-run1"

    class RacingBucket(FakeBucket):
        """Simulates a concurrent writer updating the object right after download_as_text."""

        def __init__(self, store: dict[str, bytes], race_path: str, concurrent_doc: dict[str, Any]):
            super().__init__(store)
            self.race_path = race_path
            self.concurrent_doc = concurrent_doc
            self.raced = False

        def blob(self, name: str) -> FakeBlob:
            base = super().blob(name)
            if name != self.race_path:
                return base
            parent = self
            orig_download = base.download_as_text

            def _racing_download() -> str:
                text = orig_download()
                if not parent.raced:
                    parent.raced = True
                    # Concurrent writer transitions to terminal state and bumps generation
                    parent.store[name] = json.dumps(parent.concurrent_doc, sort_keys=True).encode("utf-8")
                    parent.generations[name] = parent.generations.get(name, 1) + 1
                return text

            base.download_as_text = _racing_download  # type: ignore[method-assign]
            return base

    # 1) OOF dispatch CAS conflict preserves concurrent terminal_completed
    dispatch_path = f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"
    oof_bucket = RacingBucket(
        {
            dispatch_path: json.dumps({
                "status": "external_requested",
                "producer": "colab",
                "cohort_id": cohort_id,
                "request_sha256": "a" * 64,
            }, sort_keys=True).encode("utf-8")
        },
        race_path=dispatch_path,
        concurrent_doc={"status": "terminal_completed", "producer": "colab", "cohort_id": cohort_id},
    )
    with pytest.raises(ValueError, match="external_abandon_cas_conflict"):
        abandon_external_oof_dispatch(oof_bucket, cohort_id=cohort_id, reason="d11", apply=True)
    assert json.loads(oof_bucket.store[dispatch_path])["status"] == "terminal_completed"

    # 2) Full-fit receipt CAS conflict preserves concurrent completed AND does NOT release lock
    receipt_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.json"
    released: list[Any] = []
    monkeypatch.setattr(retrain_lock, "release", lambda key, expected_metadata=None: released.append((key, expected_metadata)) or True)
    ff_bucket = RacingBucket(
        {
            receipt_path: json.dumps({
                "status": "dispatched",
                "cohort_id": cohort_id,
                "knowledge_cutoff_date": cutoff,
                "run_id": run_id,
                "dispatch": {
                    "lock_key": f"retrain:{cutoff}",
                    "orchestrator_result": {"producer": "colab", "request_path": "p", "request_sha256": "b" * 64},
                },
            }, sort_keys=True).encode("utf-8")
        },
        race_path=receipt_path,
        concurrent_doc={"status": "completed", "cohort_id": cohort_id, "knowledge_cutoff_date": cutoff, "run_id": run_id},
    )
    with pytest.raises(ValueError, match="external_abandon_cas_conflict"):
        abandon_external_full_fit_receipt(ff_bucket, cohort_id=cohort_id, cutoff=cutoff, reason="d11", apply=True)
    assert json.loads(ff_bucket.store[receipt_path])["status"] == "completed"
    assert released == []

    # 3) Clean --apply calls services.retrain_lock.release by default and records lock_release in output
    clean_bucket = FakeBucket({
        receipt_path: json.dumps({
            "status": "dispatched",
            "cohort_id": cohort_id,
            "knowledge_cutoff_date": cutoff,
            "run_id": run_id,
            "dispatch": {
                "lock_key": f"retrain:{cutoff}",
                "orchestrator_result": {"producer": "colab", "request_path": "p", "request_sha256": "b" * 64},
            },
        }, sort_keys=True).encode("utf-8")
    })
    dry_res = abandon_external_full_fit_receipt(clean_bucket, cohort_id=cohort_id, cutoff=cutoff, reason="d11", apply=False)
    assert dry_res["lock_release"]["attempted"] is False
    assert dry_res["lock_release"]["reason"] == "dry_run"
    assert released == []

    apply_res = abandon_external_full_fit_receipt(clean_bucket, cohort_id=cohort_id, cutoff=cutoff, reason="d11", apply=True)
    assert apply_res["status"] == "abandoned"
    assert apply_res["lock_release"] == {
        "attempted": True,
        "released": True,
        "lock_key": f"retrain:{cutoff}",
        "expected_metadata": {"run_id": run_id},
    }
    assert released == [(f"retrain:{cutoff}", {"run_id": run_id})]


# ---------------------------------------------------------------------------
# 14. M3 & N2: Honest manifest comparison + Heartbeat schema constants/authorized_at
# ---------------------------------------------------------------------------


def test_m3_compare_oof_request_to_manifest_honestly_checks_persisted_fields_and_lists_unpersisted():
    """compare_oof_request_to_manifest checks manifest-persisted fields and explicitly lists unpersisted spawn fields."""
    from services.external_producer import (
        MANIFEST_COMPARABLE_REQUEST_FIELDS,
        UNPERSISTED_MODAL_SPAWN_ONLY_FIELDS,
        compare_oof_request_to_manifest,
    )

    windows_req = [
        {"window_id": i, "train_start": f"2026-01-{10 + i:02d}", "train_end": f"2026-04-{10 + i:02d}",
         "test_start": f"2026-04-{11 + i:02d}", "test_end": f"2026-05-{10 + i:02d}"}
        for i in range(7)
    ]
    windows_man = [
        {"window_id": i, "train_range": [w["train_start"], w["train_end"]],
         "test_range": [w["test_start"], w["test_end"]]}
        for i, w in enumerate(windows_req)
    ]
    oof_request = {
        "cohort_id": "active8-oof-v5-r33-2026-01-19-2026-11-27-tr60-te21",
        "start_date": "2026-01-19",
        "end_date": "2026-11-27",
        "train_window_days": 60,
        "test_window_days": 21,
        "model_profile_schema_version": R33_PROFILE,
        "models": list(R33_MODELS),
        "prep_gcs_prefix": "universal/oof_forward_prep_v2/2026-12-04-r33",
        "sequence_gcs_prefix": "universal/sequence_long/2026-12-04",
        "sequence_batch_count": 5,
        "windows": windows_req,
        "concurrent_windows": 7,
        "hmm_windows": {},
    }
    dec_manifest = {
        "schema_version": "active8-oof-cohort-manifest-v5",
        "cohort_id": oof_request["cohort_id"],
        "start_date": "2026-01-19",
        "end_date": "2026-11-27",
        "train_window_days": 60,
        "test_window_days": 21,
        "model_profile_schema_version": R33_PROFILE,
        "model_set": list(R33_MODELS),
        "prep_gcs_prefix": oof_request["prep_gcs_prefix"],
        "sequence_gcs_prefix": oof_request["sequence_gcs_prefix"],
        "sequence_batch_count": 5,
        "windows": windows_man,
    }
    ok = compare_oof_request_to_manifest(oof_request, dec_manifest)
    assert ok["matched"] is True
    assert ok["mismatches"] == {}
    assert tuple(ok["compared_fields"]) == MANIFEST_COMPARABLE_REQUEST_FIELDS
    assert tuple(ok["unpersisted_modal_spawn_only_fields"]) == UNPERSISTED_MODAL_SPAWN_ONLY_FIELDS
    assert "concurrent_windows" in ok["unpersisted_modal_spawn_only_fields"]

    # Detect mismatch on models, prefix, and windows
    bad_manifest = {
        **dec_manifest,
        "prep_gcs_prefix": "universal/oof_forward_prep_v2/other",
        "model_set": list(R33_MODELS)[:-1],
    }
    diff = compare_oof_request_to_manifest(oof_request, bad_manifest)
    assert diff["matched"] is False
    assert set(diff["mismatches"]) == {"prep_gcs_prefix", "models"}


def test_n2_heartbeat_schema_constants_and_authorized_at_surface():
    """Verify N2 heartbeat schema constants and authorized_at propagation for C4b 36h cap."""
    from services.external_producer import (
        EXTERNAL_HEARTBEAT_CANONICAL_TIMESTAMP_KEY,
        EXTERNAL_HEARTBEAT_COMPAT_TIMESTAMP_KEYS,
        EXTERNAL_HEARTBEAT_OPTIONAL_FIELDS,
        EXTERNAL_HEARTBEAT_REQUIRED_FIELDS,
        EXTERNAL_HEARTBEAT_SCHEMA_VERSION,
        external_heartbeat_path,
        inspect_external_heartbeat,
    )
    from services.oof_continuation import probe_exact_cohort_wait

    assert EXTERNAL_HEARTBEAT_SCHEMA_VERSION == "r33-external-heartbeat-v1"
    assert EXTERNAL_HEARTBEAT_CANONICAL_TIMESTAMP_KEY == "updated_at"
    assert EXTERNAL_HEARTBEAT_COMPAT_TIMESTAMP_KEYS[0] == "updated_at"
    assert {"schema_version", "cohort_id", "producer", "updated_at", "stage"} == set(EXTERNAL_HEARTBEAT_REQUIRED_FIELDS)
    assert "authorized_at" in EXTERNAL_HEARTBEAT_OPTIONAL_FIELDS

    cohort_id = "c-r33-n2"
    now = datetime(2026, 12, 20, 12, 0, 0, tzinfo=timezone.utc)
    auth_ts = "2026-12-20T10:00:00+00:00"
    hb_ts = "2026-12-20T11:55:00+00:00"
    bucket = FakeBucket({
        external_heartbeat_path(cohort_id): json.dumps({
            "schema_version": EXTERNAL_HEARTBEAT_SCHEMA_VERSION,
            "cohort_id": cohort_id,
            "producer": "colab",
            "updated_at": hb_ts,
            "stage": "oof_fold_w4",
            "authorized_at": auth_ts,
        }, sort_keys=True).encode("utf-8"),
        f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json": json.dumps({
            "status": "external_requested",
            "producer": "colab",
            "oof_producer": "colab",
            "full_fit_producer": "colab",
            "request_path": f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json",
            "request_sha256": "e" * 64,
        }, sort_keys=True).encode("utf-8"),
    })
    hb = inspect_external_heartbeat(bucket, cohort_id, now=now)
    assert hb["stale"] is False
    assert hb["schema_version"] == EXTERNAL_HEARTBEAT_SCHEMA_VERSION
    assert hb["authorized_at"] == auth_ts

    probe = asyncio.run(probe_exact_cohort_wait(bucket, cohort_id))
    assert probe["external_compute_pending"] is True
    assert probe["oof_producer"] == "colab"
    assert probe["full_fit_producer"] == "colab"
    assert probe["authorized_at"] == auth_ts


# ---------------------------------------------------------------------------
# 15. Cross-PR merged integration: C4 controller -> C6 r33_monthly_lifecycle guard
# ---------------------------------------------------------------------------


def test_merged_c4_c6_modal_oof_colab_full_fit_blocked_by_cross_env_guard(monkeypatch, tmp_path):
    """Real merged integration: oof_producer=modal + full_fit_producer=colab is blocked fail-closed by C6 guard."""
    from routers import walk_forward as wf
    from services import (
        r33_monthly_lifecycle as r33_life,
        r33_oof_checks,
        r33_roster_selection,
        trading_config_loader,
        training_source_preflight,
        walk_forward_retrain,
    )

    _install_modal_poison_pill(monkeypatch)
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", TEST_SOURCE_SHA)
    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")

    days = _dec_trading_days()
    cohort_days = days[-207:]
    start_date, end_date = cohort_days[0], cohort_days[-1]
    cohort_id = (
        f"active8-oof-{wf.OOF_COHORT_ID_VERSION}-"
        f"{R33_PROFILE.removeprefix('active8-release-model-profiles-')}-"
        f"{wf.R33_ROSTER_COHORT_TAG}-{start_date}-{end_date}-tr60-te21"
    )
    bucket = FakeBucket()
    manifest_path, manifest, _expected_rows = _build_verified_r33_manifest_in_bucket(
        bucket, cohort_id=cohort_id, dates=cohort_days
    )
    # Seed dispatch.json from initial run with oof_producer=modal, full_fit_producer=colab
    dispatch_path = f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"
    bucket.store[dispatch_path] = json.dumps({
        "schema_version": "active8-oof-dispatch-v1",
        "status": "spawned",
        "oof_producer": "modal",
        "full_fit_producer": "colab",
        "cohort_id": cohort_id,
        "cadence": "monthly",
        "function_call_id": "fc-modal-oof-1",
    }, sort_keys=True).encode("utf-8")

    # Seed write-once roster_selection.json and oof_checks.json so real run_r33_monthly_lifecycle
    # proceeds cleanly all the way to C6 evaluate_cross_env_full_fit_guard!
    from services.r33_full_fit_epochs import bucket_json_reader, resolve_fold_early_stop_epochs

    roster = list(R33_MODELS)
    dep_epochs = resolve_fold_early_stop_epochs(manifest, roster, bucket_json_reader(bucket))
    sel_doc = {
        "schema_version": r33_roster_selection.SCHEMA,
        "status": "selected",
        "reasons": [],
        "cohort_id": cohort_id,
        "manifest_checksum": manifest["manifest_checksum"],
        "selected": roster,
        "deployment_epochs": dep_epochs,
    }
    bucket.store[f"r33/monthly_candidates/{cohort_id}/roster_selection.json"] = json.dumps(
        sel_doc, sort_keys=True
    ).encode("utf-8")
    class _Cfg:
        config = {"fees": {"commission": 0.001425, "tax": 0.003}}
        contract = types.SimpleNamespace(degraded=False, source="kv")

    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", lambda: _Cfg())
    gate_cost = r33_life.gate_round_trip_cost()
    gate = {name: {"passed": True} for name in ("leakage", "inversion", "tail_guard", "pit_vintage")}
    checks_doc = {
        "manifest_checksum": manifest["manifest_checksum"],
        "gate_cost": gate_cost,
        "roster": roster,
        "result": {"schema_version": r33_oof_checks.SCHEMA, "status": "pass", "checks": gate},
    }
    bucket.store[f"r33/monthly_candidates/{cohort_id}/oof_checks.json"] = json.dumps(
        checks_doc, sort_keys=True
    ).encode("utf-8")

    fake_learning_d1 = FakeD1Client()
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(wf, "LEARNING_D1_CLIENT", fake_learning_d1)
    monkeypatch.setattr(training_source_preflight, "require_oof_training_sources", lambda *a, **k: {})
    monkeypatch.setattr(wf, "_exact_ready_oof_manifest", lambda b, cid: (manifest_path, manifest, TEST_SOURCE_SHA))
    monkeypatch.setattr(wf, "_latest_canonical_prep_prefix", lambda *a, **k: manifest["prep_gcs_prefix"])
    monkeypatch.setattr(
        wf,
        "_oof_lifecycle_calendar",
        lambda cutoff, **kw: (days, {"cutoff": end_date, "mature_max_date": end_date}),
    )
    from services import l4_oof_index_receipt, pit_certification

    monkeypatch.setattr(l4_oof_index_receipt, "seal_index", lambda *a, **k: {"status": "sealed"})
    monkeypatch.setattr(r33_life, "publish_selection_evidence", lambda *a, **k: {"status": "published"})
    monkeypatch.setattr(
        pit_certification,
        "verify_bound_receipt",
        lambda *a, **k: {
            "certified": True,
            "reasons": [],
            "binding_reasons": [],
            "receipt_sha256": TEST_PIT_SHA,
            "attached": {"receipt": {"contract_version": TEST_PIT_CONTRACT}, "receipt_sha256": TEST_PIT_SHA},
        },
    )

    full_fit_calls: list[dict[str, Any]] = []

    async def spy_dispatch_full_fit(**kwargs):
        full_fit_calls.append(dict(kwargs))
        return {"status": "dispatched", "retry_required": True}

    monkeypatch.setattr(wf, "dispatch_oof_full_fit_training", spy_dispatch_full_fit)

    # 1) Continuation omitting producers recovers oof_producer=modal, full_fit_producer=colab
    #    from dispatch.json -> C6 guard blocks cross-env mismatch fail-closed!
    blocked = asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date=end_date,
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
        expected_cohort_id=cohort_id,
        continuation_attempt=1,
        continuation_only=True,
    )))
    assert blocked["status"] == "failed"
    assert blocked["reason"] == r33_life.CROSS_ENV_BLOCKED_REASON
    assert blocked["cross_env_guard"]["triggered"] is True
    assert blocked["cross_env_guard"]["allowed"] is False
    assert "cross_env_producer_mismatch:modal->colab" in blocked["cross_env_guard"]["triggers"]
    assert blocked["training_dispatched"] is False
    assert full_fit_calls == []

    # 2) Same-env Colab OOF + Colab full-fit persisted in dispatch.json + valid execution_receipt
    #    + equivalence table -> continuation omitting producers recovers full_fit_producer=colab
    #    and C6 guard forwards full_fit_producer="colab" to dispatch_oof_full_fit_training!
    lock_sha = "1" * 64
    equiv_path = tmp_path / "equiv.json"
    equiv_path.write_text(
        json.dumps({lock_sha: {m: "E" for m in roster} | {"evidence": "audits/test"}}),
        encoding="utf-8",
    )
    monkeypatch.setattr(r33_life, "COLAB_EQUIVALENCE_TABLE_PATH", equiv_path)
    bucket.store[dispatch_path] = json.dumps({
        "schema_version": "active8-oof-dispatch-v1",
        "status": "terminal_completed",
        "producer": "colab",
        "oof_producer": "colab",
        "full_fit_producer": "colab",
        "cohort_id": cohort_id,
        "cadence": "monthly",
        "request_sha256": "f" * 64,
    }, sort_keys=True).encode("utf-8")
    bucket.store[r33_life.oof_execution_receipt_path(cohort_id)] = json.dumps({
        "producer_runtime": "colab",
        "lock_sha256": lock_sha,
    }, sort_keys=True).encode("utf-8")

    allowed = asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date=end_date,
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
        expected_cohort_id=cohort_id,
        continuation_attempt=2,
        continuation_only=True,
    )))
    assert allowed["status"] == "pending"
    assert allowed["cross_env_guard"]["triggered"] is True
    assert allowed["cross_env_guard"]["allowed"] is True
    assert len(full_fit_calls) == 1
    assert full_fit_calls[0]["full_fit_producer"] == "colab"
    assert full_fit_calls[0]["deployment_epochs"] == dep_epochs


def test_load_cohort_dispatch_handles_dict_backed_bucket_key_error_and_fails_closed_on_corrupt_json():
    """Stub buckets that raise KeyError on missing blob(path) return None; corrupt JSON still fails closed."""
    from services.external_producer import load_cohort_dispatch, oof_dispatch_path

    class DictLookupBucket:
        def __init__(self, payloads: dict[str, str]):
            self.payloads = payloads

        def blob(self, path: str):
            raw = self.payloads[path]

            class _Blob:
                def exists(self) -> bool:
                    return True

                def download_as_text(self) -> str:
                    return raw

            return _Blob()

    assert load_cohort_dispatch(DictLookupBucket({}), "fixture") is None

    bad_path = oof_dispatch_path("fixture")
    with pytest.raises(ValueError, match="dispatch_receipt_corrupt"):
        load_cohort_dispatch(DictLookupBucket({bad_path: "{not-json"}), "fixture")


# ---------------------------------------------------------------------------
# 16. CR r3: F1 (D11 full-fit rollback to Modal via formal lifecycle entry),
#     F1b (callback metadata top-level producers across all 4 states),
#     S1 (--terminal-invalid flag), S2 (_oof_dispatch_doc helper)
# ---------------------------------------------------------------------------


def test_f1_d11_full_fit_modal_rollback_via_formal_lifecycle_entry(monkeypatch):
    """F1: OOF=colab complete -> CLI abandon full-fit -> explicit full_fit_producer=modal re-trigger reaches C6 cleanly."""
    from fastapi import HTTPException
    from routers import walk_forward as wf
    from services import r33_monthly_lifecycle as r33_life
    from services import trading_config_loader, training_source_preflight, walk_forward_retrain
    from services.external_producer import abandon_external_full_fit_receipt

    _install_modal_poison_pill(monkeypatch)
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", TEST_SOURCE_SHA)
    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")

    days = _dec_trading_days()
    cohort_days = days[-207:]
    start_date, end_date = cohort_days[0], cohort_days[-1]
    cohort_id = (
        f"active8-oof-{wf.OOF_COHORT_ID_VERSION}-"
        f"{R33_PROFILE.removeprefix('active8-release-model-profiles-')}-"
        f"{wf.R33_ROSTER_COHORT_TAG}-{start_date}-{end_date}-tr60-te21"
    )
    cutoff = end_date
    run_id = "universal-colab-ff-run-1"
    bucket = FakeBucket()
    manifest_path, manifest, _expected_rows = _build_verified_r33_manifest_in_bucket(
        bucket, cohort_id=cohort_id, dates=cohort_days
    )
    dispatch_path = f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"
    bucket.store[dispatch_path] = json.dumps({
        "schema_version": "active8-oof-dispatch-v1",
        "status": "terminal_completed",
        "producer": "colab",
        "oof_producer": "colab",
        "full_fit_producer": "colab",
        "cohort_id": cohort_id,
        "cadence": "monthly",
        "request_sha256": "a" * 64,
    }, sort_keys=True).encode("utf-8")
    receipt_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.json"
    bucket.store[receipt_path] = json.dumps({
        "schema_version": "active8-oof-full-fit-receipt-v1",
        "status": "dispatched",
        "cohort_id": cohort_id,
        "knowledge_cutoff_date": cutoff,
        "run_id": run_id,
        "dispatch": {
            "lock_key": f"retrain:{cutoff}",
            "orchestrator_result": {
                "producer": "colab",
                "request_path": f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.{run_id}.request.json",
                "request_sha256": "b" * 64,
            },
        },
    }, sort_keys=True).encode("utf-8")

    class _Cfg:
        config = {"fees": {"commission": 0.001425, "tax": 0.003}}
        contract = types.SimpleNamespace(degraded=False, source="kv")

    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", lambda: _Cfg())
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(training_source_preflight, "require_oof_training_sources", lambda *a, **k: {})
    monkeypatch.setattr(wf, "_latest_ready_oof_manifest", lambda b, **kw: (manifest_path, manifest))
    monkeypatch.setattr(wf, "_latest_canonical_prep_prefix", lambda *a, **k: manifest["prep_gcs_prefix"])
    monkeypatch.setattr(
        wf,
        "_oof_lifecycle_calendar",
        lambda c, **kw: (days, {"cutoff": cutoff, "mature_max_date": cutoff}),
    )

    c6_calls: list[dict[str, Any]] = []

    async def spy_r33_lifecycle(**kwargs):
        c6_calls.append(dict(kwargs))
        return {
            "status": "pending",
            "dependency_retry_required": True,
            "cohort_id": cohort_id,
            "reason": "modal_full_fit_still_running",
            "full_fit_dispatch": {"status": "dispatched", "retry_required": True},
        }

    monkeypatch.setattr(r33_life, "run_r33_monthly_lifecycle", spy_r33_lifecycle)

    # 1) Before abandon: explicit full_fit_producer="modal" MUST fail closed with HTTP 409
    with pytest.raises(HTTPException) as exc_before:
        asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
            cadence="monthly",
            model_profile_schema_version=R33_PROFILE,
            end_date=cutoff,
            dry_run=False,
            promote=False,
            dispatch_full_fit=True,
            full_fit_producer="modal",
        )))
    assert exc_before.value.status_code == 409
    assert "full_fit_producer_dispatch_conflict:dispatch=colab:request=modal" in str(exc_before.value.detail)
    assert c6_calls == []

    # 2) Dry-run abandon lists planned dispatch.json CAS rollback without mutating GCS
    fixed_now = datetime(2026, 12, 16, 1, 2, 3, tzinfo=timezone.utc)
    dry = abandon_external_full_fit_receipt(
        bucket,
        cohort_id=cohort_id,
        cutoff=cutoff,
        reason="wei_d11_full_fit_back_to_modal",
        expected_run_id=run_id,
        apply=False,
        now=fixed_now,
    )
    assert dry["status"] == "dry_run"
    assert dry["applied"] is False
    assert dry["dispatch_cas_generation"] == 1
    assert dry["planned_dispatch_update"] == {
        "path": dispatch_path,
        "cas_generation": 1,
        "previous_full_fit_producer": "colab",
        "next_full_fit_producer": "modal",
        "full_fit_producer_rollback": {
            "from": "colab",
            "abandoned_run_id": run_id,
            "abandoned_at": fixed_now.isoformat(),
            "reason": "wei_d11_full_fit_back_to_modal",
        },
    }
    assert dry["dispatch_update"]["updated"] is False
    assert dry["dispatch_update"]["reason"] == "dry_run"
    assert json.loads(bucket.store[dispatch_path])["full_fit_producer"] == "colab"

    # 3) Apply abandon updates receipt + lock + dispatch.json via CAS
    released: list[tuple[str, dict[str, Any] | None]] = []
    applied = abandon_external_full_fit_receipt(
        bucket,
        cohort_id=cohort_id,
        cutoff=cutoff,
        reason="wei_d11_full_fit_back_to_modal",
        expected_run_id=run_id,
        apply=True,
        now=fixed_now,
        lock_release_fn=lambda key, expected_metadata=None: released.append((key, expected_metadata)) or True,
    )
    assert applied["status"] == "abandoned"
    assert applied["applied"] is True
    assert applied["dispatch_update"]["updated"] is True
    assert applied["dispatch_update"]["next_full_fit_producer"] == "modal"
    assert released == [(f"retrain:{cutoff}", {"run_id": run_id})]

    updated_dispatch = json.loads(bucket.store[dispatch_path])
    assert updated_dispatch["status"] == "terminal_completed"
    assert updated_dispatch["oof_producer"] == "colab"
    assert updated_dispatch["full_fit_producer"] == "modal"
    assert updated_dispatch["full_fit_producer_rollback"] == {
        "from": "colab",
        "abandoned_run_id": run_id,
        "abandoned_at": fixed_now.isoformat(),
        "reason": "wei_d11_full_fit_back_to_modal",
    }

    # 4) Formal lifecycle entry re-trigger with explicit full_fit_producer="modal" succeeds -> C6 receives (colab, modal)
    res = asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date=cutoff,
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
        full_fit_producer="modal",
    )))
    assert res["status"] == "pending"
    assert len(c6_calls) == 1
    assert c6_calls[0]["oof_producer"] == "colab"
    assert c6_calls[0]["full_fit_producer"] == "modal"

    # 5) Stale continuation carrying explicit full_fit_producer="colab" still fails closed with HTTP 409
    with pytest.raises(HTTPException) as exc_stale:
        asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
            cadence="monthly",
            model_profile_schema_version=R33_PROFILE,
            end_date=cutoff,
            dry_run=False,
            promote=False,
            dispatch_full_fit=True,
            full_fit_producer="colab",
        )))
    assert exc_stale.value.status_code == 409
    assert "full_fit_producer_dispatch_conflict:dispatch=modal:request=colab" in str(exc_stale.value.detail)


def test_f1_abandon_full_fit_dispatch_cas_conflict_missing_and_corrupt():
    """Verify dispatch.json CAS conflict raises clear error, missing dispatch is reported, corrupt fails before receipt write."""
    from services.external_producer import abandon_external_full_fit_receipt

    cohort_id = "c-r33-f1-edge"
    cutoff = "2026-12-04"
    run_id = "universal-f1-edge-1"
    dispatch_path = f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"
    receipt_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.json"
    receipt_bytes = json.dumps({
        "status": "dispatched",
        "cohort_id": cohort_id,
        "knowledge_cutoff_date": cutoff,
        "run_id": run_id,
        "dispatch": {
            "lock_key": f"retrain:{cutoff}",
            "orchestrator_result": {"producer": "colab", "request_path": "p", "request_sha256": "a" * 64},
        },
    }, sort_keys=True).encode("utf-8")

    # 1) Missing dispatch.json: clearly marked dispatch_update={"updated": False, "reason": "dispatch_missing", ...}
    missing_bucket = FakeBucket({receipt_path: receipt_bytes})
    dry_missing = abandon_external_full_fit_receipt(
        missing_bucket, cohort_id=cohort_id, cutoff=cutoff, reason="d11", apply=False
    )
    assert dry_missing["dispatch_cas_generation"] is None
    assert dry_missing["planned_dispatch_update"] is None
    assert dry_missing["dispatch_update"]["updated"] is False
    assert dry_missing["dispatch_update"]["reason"] == "dispatch_missing"

    applied_missing = abandon_external_full_fit_receipt(
        missing_bucket,
        cohort_id=cohort_id,
        cutoff=cutoff,
        reason="d11",
        apply=True,
        lock_release_fn=lambda *a, **k: True,
    )
    assert applied_missing["status"] == "abandoned"
    assert applied_missing["dispatch_update"]["updated"] is False
    assert applied_missing["dispatch_update"]["reason"] == "dispatch_missing"

    # 2) Corrupt dispatch.json: fails closed BEFORE mutating receipt
    corrupt_bucket = FakeBucket({receipt_path: receipt_bytes, dispatch_path: b"{not-json"})
    with pytest.raises(ValueError, match="external_abandon_dispatch_corrupt"):
        abandon_external_full_fit_receipt(
            corrupt_bucket,
            cohort_id=cohort_id,
            cutoff=cutoff,
            reason="d11",
            apply=True,
            lock_release_fn=lambda *a, **k: True,
        )
    assert json.loads(corrupt_bucket.store[receipt_path])["status"] == "dispatched"

    # 3) Concurrent dispatch.json CAS conflict raises external_abandon_dispatch_cas_conflict
    class DispatchRacingBucket(FakeBucket):
        def __init__(self, store: dict[str, bytes]):
            super().__init__(store)
            self.raced = False

        def blob(self, name: str) -> FakeBlob:
            base = super().blob(name)
            if name != dispatch_path:
                return base
            parent = self
            orig_download = base.download_as_text

            def _racing_download() -> str:
                text = orig_download()
                if not parent.raced:
                    parent.raced = True
                    parent.store[name] = json.dumps({
                        "status": "terminal_completed",
                        "oof_producer": "colab",
                        "full_fit_producer": "colab",
                        "concurrent_writer": True,
                    }, sort_keys=True).encode("utf-8")
                    parent.generations[name] = parent.generations.get(name, 1) + 1
                return text

            base.download_as_text = _racing_download  # type: ignore[method-assign]
            return base

    race_bucket = DispatchRacingBucket({
        receipt_path: receipt_bytes,
        dispatch_path: json.dumps({
            "status": "terminal_completed",
            "oof_producer": "colab",
            "full_fit_producer": "colab",
        }, sort_keys=True).encode("utf-8"),
    })
    with pytest.raises(ValueError, match="external_abandon_dispatch_cas_conflict"):
        abandon_external_full_fit_receipt(
            race_bucket,
            cohort_id=cohort_id,
            cutoff=cutoff,
            reason="d11",
            apply=True,
            lock_release_fn=lambda *a, **k: True,
        )
    assert json.loads(race_bucket.store[dispatch_path]).get("concurrent_writer") is True


def test_f1b_job_main_callback_metadata_top_level_producers_all_four_states(monkeypatch):
    """F1b: oof_materialize_job_main attaches top-level oof_producer/full_fit_producer across prep/OOF/full-fit/terminal."""
    import oof_materialize_job_main as job
    from services import active8_prep_lifecycle, oof_prep_events, walk_forward_retrain
    from services.external_producer import external_heartbeat_path
    from services.pipeline_input_events import InputDeferred

    _install_modal_poison_pill(monkeypatch)
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", TEST_SOURCE_SHA)
    cohort_id = "active8-oof-v5-r33-2026-01-19-2026-11-27-tr60-te21"
    auth_ts = "2026-12-20T10:00:00+00:00"
    dispatch_path = f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"

    def _reset_env():
        for key in (
            "OOF_MATERIALIZE_MODE",
            "OOF_MATERIALIZE_CADENCE",
            "OOF_MATERIALIZE_END_DATE",
            "OOF_MATERIALIZE_EXPECTED_COHORT_ID",
            "OOF_MATERIALIZE_OOF_PRODUCER",
            "OOF_MATERIALIZE_FULL_FIT_PRODUCER",
            "OOF_MATERIALIZE_CONTINUATION_ATTEMPT",
            "OOF_MATERIALIZE_CONTINUATION_ONLY",
            "OOF_MATERIALIZE_DISPATCH_FULL_FIT",
            "OOF_MATERIALIZE_PROMOTE",
            "OOF_MATERIALIZE_RUN_ID",
        ):
            monkeypatch.delenv(key, raising=False)

    # 1a) Prep pending (InputDeferred) BEFORE dispatch.json exists -> falls back to env producers
    _reset_env()
    callbacks: list[dict[str, Any]] = []
    empty_bucket = FakeBucket()
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: empty_bucket)
    monkeypatch.setattr(job, "_callback_worker", lambda payload: asyncio.sleep(0, result=callbacks.append(payload)))
    monkeypatch.setattr(oof_prep_events, "reconcile_current", lambda: (_ for _ in ()).throw(InputDeferred("prep", "gs://p/stage")))
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "monthly")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-12-04")
    monkeypatch.setenv("OOF_MATERIALIZE_OOF_PRODUCER", "colab")
    monkeypatch.setenv("OOF_MATERIALIZE_FULL_FIT_PRODUCER", "colab")
    assert asyncio.run(job._run()) == 0
    assert callbacks[-1]["status"] == "triggered"
    assert callbacks[-1]["metadata"]["oof_producer"] == "colab"
    assert callbacks[-1]["metadata"]["full_fit_producer"] == "colab"

    # 1b) Prep pending (Active8PrepDependencyPending) WITH existing dispatch.json -> dispatch.json wins over unset env
    _reset_env()
    bucket_p1 = FakeBucket({
        dispatch_path: json.dumps({
            "schema_version": "active8-oof-dispatch-v1",
            "status": "external_requested",
            "producer": "colab",
            "oof_producer": "colab",
            "full_fit_producer": "modal",
            "cohort_id": cohort_id,
        }, sort_keys=True).encode("utf-8"),
    })
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket_p1)
    monkeypatch.setattr(oof_prep_events, "reconcile_current", lambda: None)

    async def _prep_pending(**_kw):
        raise active8_prep_lifecycle.Active8PrepDependencyPending("prep_still_running", {"business_date": "2026-12-04"})

    monkeypatch.setattr(active8_prep_lifecycle, "ensure_active8_daily_prep", _prep_pending)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "monthly")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-12-04")
    monkeypatch.setenv("OOF_MATERIALIZE_EXPECTED_COHORT_ID", cohort_id)
    assert asyncio.run(job._run()) == 0
    assert callbacks[-1]["status"] == "triggered"
    assert callbacks[-1]["metadata"]["oof_producer"] == "colab"
    assert callbacks[-1]["metadata"]["full_fit_producer"] == "modal"

    # 2) OOF external pending (external_heartbeat.authorized_at extracted)
    _reset_env()
    bucket_colab = FakeBucket({
        dispatch_path: json.dumps({
            "schema_version": "active8-oof-dispatch-v1",
            "status": "external_requested",
            "producer": "colab",
            "oof_producer": "colab",
            "full_fit_producer": "colab",
            "cohort_id": cohort_id,
        }, sort_keys=True).encode("utf-8"),
    })
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket_colab)

    async def _fake_oof_pending(**_kw):
        return {
            "status": "pending",
            "reason": "external_oof_pending",
            "cohort_id": cohort_id,
            "external_compute_pending": True,
            "external_heartbeat": {"present": True, "stale": False, "authorized_at": auth_ts},
        }

    monkeypatch.setattr(job, "_execute_lifecycle", _fake_oof_pending)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "monthly")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-12-04")
    assert asyncio.run(job._run()) == 0
    assert callbacks[-1]["status"] == "triggered"
    assert callbacks[-1]["metadata"]["oof_producer"] == "colab"
    assert callbacks[-1]["metadata"]["full_fit_producer"] == "colab"
    assert callbacks[-1]["metadata"]["authorized_at"] == auth_ts

    # 3a) R33 full-fit pending (exact r33_monthly_lifecycle.py:1176 shape: NO top-level producer, unset env)
    _reset_env()
    bucket_ff_colab = FakeBucket({
        dispatch_path: json.dumps({
            "schema_version": "active8-oof-dispatch-v1",
            "status": "terminal_completed",
            "producer": "colab",
            "oof_producer": "colab",
            "full_fit_producer": "colab",
            "cohort_id": cohort_id,
        }, sort_keys=True).encode("utf-8"),
    })
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket_ff_colab)

    async def _fake_ff_pending_colab(**_kw):
        return {
            "materialization_owner": "r33_monthly_candidate",
            "status": "pending",
            "dependency_retry_required": True,
            "cohort_id": cohort_id,
            "reason": "external_full_fit_still_running",
            "full_fit_dispatch": {
                "status": "pending",
                "reason": "external_full_fit_still_running",
                "external_compute_pending": True,
                "external_heartbeat": {"present": True, "stale": False, "authorized_at": auth_ts},
                "retry_required": True,
            },
        }

    monkeypatch.setattr(job, "_execute_lifecycle", _fake_ff_pending_colab)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "monthly")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-12-04")
    monkeypatch.setenv("OOF_MATERIALIZE_EXPECTED_COHORT_ID", cohort_id)
    monkeypatch.setenv("OOF_MATERIALIZE_CONTINUATION_ONLY", "1")
    assert asyncio.run(job._run()) == 0
    assert callbacks[-1]["status"] == "triggered"
    assert callbacks[-1]["metadata"]["oof_producer"] == "colab"
    assert callbacks[-1]["metadata"]["full_fit_producer"] == "colab"
    assert callbacks[-1]["metadata"]["authorized_at"] == auth_ts

    # 3b) R33 full-fit pending in Part 1 / D11 rollback {oof=colab, full_fit=modal} with Modal full-fit running
    _reset_env()
    bucket_ff_modal = FakeBucket({
        dispatch_path: json.dumps({
            "schema_version": "active8-oof-dispatch-v1",
            "status": "terminal_completed",
            "producer": "colab",
            "oof_producer": "colab",
            "full_fit_producer": "modal",
            "cohort_id": cohort_id,
        }, sort_keys=True).encode("utf-8"),
        external_heartbeat_path(cohort_id): json.dumps({
            "schema_version": "r33-external-heartbeat-v1",
            "cohort_id": cohort_id,
            "producer": "colab",
            "updated_at": "2026-12-20T11:55:00+00:00",
            "stage": "oof_complete",
            "authorized_at": auth_ts,
        }, sort_keys=True).encode("utf-8"),
    })
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket_ff_modal)

    async def _fake_ff_pending_modal(**_kw):
        return {
            "materialization_owner": "r33_monthly_candidate",
            "status": "pending",
            "dependency_retry_required": True,
            "cohort_id": cohort_id,
            "reason": "modal_full_fit_still_running",
            "full_fit_dispatch": {
                "status": "pending",
                "reason": "modal_full_fit_still_running",
                "modal_poll": {"status": "pending"},
                "retry_required": True,
            },
        }

    monkeypatch.setattr(job, "_execute_lifecycle", _fake_ff_pending_modal)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "monthly")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-12-04")
    assert asyncio.run(job._run()) == 0
    assert callbacks[-1]["status"] == "triggered"
    assert callbacks[-1]["metadata"]["oof_producer"] == "colab"
    assert callbacks[-1]["metadata"]["full_fit_producer"] == "modal"
    assert callbacks[-1]["metadata"]["authorized_at"] == auth_ts

    # 4) Terminal materialized (and terminal failed) also carry top-level producers from dispatch.json
    _reset_env()
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket_ff_colab)

    async def _fake_terminal_success(**_kw):
        return {
            "materialization_owner": "r33_monthly_candidate",
            "status": "materialized",
            "cohort_id": cohort_id,
            "r33_candidate_bundle": {"status": "sealed", "checksum": "9" * 64},
            "calendar": {"mature_max_date": "2026-11-27", "calendar_source": "immutable_canonical_adjusted_prep"},
            "physical_prediction_coverage": {"max_date": "2026-11-27"},
        }

    monkeypatch.setattr(job, "_execute_lifecycle", _fake_terminal_success)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "monthly")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-12-04")
    assert asyncio.run(job._run()) == 0
    assert callbacks[-1]["status"] == "success"
    assert callbacks[-1]["metadata"]["oof_producer"] == "colab"
    assert callbacks[-1]["metadata"]["full_fit_producer"] == "colab"

    async def _fake_terminal_failed(**_kw):
        return {
            "materialization_owner": "r33_monthly_candidate",
            "status": "failed",
            "reason": "r33_full_fit_incomplete",
            "cohort_id": cohort_id,
        }

    monkeypatch.setattr(job, "_execute_lifecycle", _fake_terminal_failed)
    assert asyncio.run(job._run()) == 1
    assert callbacks[-1]["status"] == "error"
    assert callbacks[-1]["metadata"]["oof_producer"] == "colab"
    assert callbacks[-1]["metadata"]["full_fit_producer"] == "colab"

    # 5) Daily Modal default without env does not inject producer keys into metadata
    _reset_env()

    async def _fake_daily_modal(**_kw):
        return {
            "status": "materialized",
            "cohort_id": "daily-cohort-1",
            "calendar": {"mature_max_date": "2026-12-04", "calendar_source": "immutable_canonical_adjusted_prep"},
            "physical_prediction_coverage": {"max_date": "2026-12-04"},
        }

    monkeypatch.setattr(job, "_execute_lifecycle", _fake_daily_modal)
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "daily")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2026-12-04")
    assert asyncio.run(job._run()) == 0
    assert callbacks[-1]["status"] == "success"
    assert "oof_producer" not in callbacks[-1]["metadata"]
    assert "full_fit_producer" not in callbacks[-1]["metadata"]


def test_s1_abandon_full_fit_terminal_invalid_flag_records_sha256_and_default_rejects(capsys):
    """S1: --terminal-invalid allows abandoning an unaccepted/invalid terminal blob and records its SHA-256."""
    from scripts import abandon_external_producer as cli

    cohort_id = "active8-oof-s1-invalid-term"
    cutoff = "2026-12-04"
    run_id = "universal-s1-run"
    dispatch_path = f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"
    receipt_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.json"
    terminal_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.{run_id}.terminal.json"
    bad_terminal_bytes = b'{"status":"completed","missing_run_id":true}'
    expected_sha = hashlib.sha256(bad_terminal_bytes).hexdigest()

    bucket = FakeBucket({
        dispatch_path: json.dumps({
            "schema_version": "active8-oof-dispatch-v1",
            "status": "terminal_completed",
            "producer": "colab",
            "oof_producer": "colab",
            "full_fit_producer": "colab",
            "cohort_id": cohort_id,
        }, sort_keys=True).encode("utf-8"),
        receipt_path: json.dumps({
            "schema_version": "active8-oof-full-fit-receipt-v1",
            "status": "dispatched",
            "cohort_id": cohort_id,
            "knowledge_cutoff_date": cutoff,
            "run_id": run_id,
            "dispatch": {
                "lock_key": f"retrain:{cutoff}",
                "orchestrator_result": {"producer": "colab", "request_path": "p", "request_sha256": "c" * 64},
            },
        }, sort_keys=True).encode("utf-8"),
        terminal_path: bad_terminal_bytes,
    })

    # 1) Without --terminal-invalid -> rejected fail-closed
    rc = cli.main(
        ["--target", "full-fit", "--cohort-id", cohort_id, "--cutoff", cutoff, "--reason", "bad_term", "--apply"],
        bucket=bucket,
        lock_release_fn=lambda *a, **k: True,
    )
    assert rc == 1
    assert "external_abandon_terminal_payload_already_present" in json.loads(capsys.readouterr().err)["error"]
    assert json.loads(bucket.store[receipt_path])["status"] == "dispatched"

    # 2) --target oof --terminal-invalid -> rejected fail-closed
    rc = cli.main(
        ["--target", "oof", "--cohort-id", cohort_id, "--reason", "bad_term", "--terminal-invalid"],
        bucket=bucket,
    )
    assert rc == 1
    assert "external_abandon_terminal_invalid_full_fit_only" in json.loads(capsys.readouterr().err)["error"]

    # 3) Dry-run with --terminal-invalid surfaces sha256 without mutating receipt/dispatch
    rc = cli.main(
        ["--target", "full-fit", "--cohort-id", cohort_id, "--cutoff", cutoff, "--reason", "bad_term", "--terminal-invalid"],
        bucket=bucket,
    )
    assert rc == 0
    dry_out = json.loads(capsys.readouterr().out)
    assert dry_out["applied"] is False
    assert dry_out["abandoned_invalid_terminal_path"] == terminal_path
    assert dry_out["abandoned_invalid_terminal_sha256"] == expected_sha
    assert json.loads(bucket.store[receipt_path])["status"] == "dispatched"

    # 4) --apply with --terminal-invalid abandons receipt, records sha256, and rolls dispatch.json full_fit_producer to modal
    rc = cli.main(
        [
            "--target", "full-fit", "--cohort-id", cohort_id, "--cutoff", cutoff,
            "--reason", "bad_term", "--terminal-invalid", "--apply",
        ],
        bucket=bucket,
        lock_release_fn=lambda *a, **k: True,
    )
    assert rc == 0
    apply_out = json.loads(capsys.readouterr().out)
    assert apply_out["status"] == "abandoned"
    assert apply_out["abandoned_invalid_terminal_sha256"] == expected_sha
    saved_receipt = json.loads(bucket.store[receipt_path])
    assert saved_receipt["status"] == "external_abandoned"
    assert saved_receipt["abandoned_invalid_terminal_path"] == terminal_path
    assert saved_receipt["abandoned_invalid_terminal_sha256"] == expected_sha
    assert json.loads(bucket.store[dispatch_path])["full_fit_producer"] == "modal"

    # 5) Receipt that ALREADY accepted terminal_payload_path still fails closed even with --terminal-invalid
    cid_accepted = "active8-oof-s1-accepted"
    bucket.store[f"walk_forward/oof_cohorts/{cid_accepted}/full_fit/{cutoff}.json"] = json.dumps({
        "status": "dispatched",
        "cohort_id": cid_accepted,
        "knowledge_cutoff_date": cutoff,
        "run_id": "run-ok",
        "terminal_payload_path": f"walk_forward/oof_cohorts/{cid_accepted}/full_fit/{cutoff}.run-ok.terminal.json",
        "dispatch": {"orchestrator_result": {"producer": "colab", "request_path": "p", "request_sha256": "d" * 64}},
    }).encode("utf-8")
    rc = cli.main(
        [
            "--target", "full-fit", "--cohort-id", cid_accepted, "--cutoff", cutoff,
            "--reason", "nope", "--terminal-invalid", "--apply",
        ],
        bucket=bucket,
        lock_release_fn=lambda *a, **k: True,
    )
    assert rc == 1
    assert "external_abandon_terminal_payload_already_present" in json.loads(capsys.readouterr().err)["error"]


def test_s2_oof_dispatch_doc_helper_canonical_fields_across_all_writers():
    """S2: _oof_dispatch_doc unifies all 4 dispatch.json writers with canonical schema/producer fields."""
    import inspect
    from routers import walk_forward as wf

    doc = wf._oof_dispatch_doc(
        "external_requested",
        cohort_id="c-s2",
        cadence="monthly",
        oof_producer="colab",
        full_fit_producer="modal",
        spawned_at="2026-12-16T00:00:00+00:00",
        producer="colab",
        request_sha256="e" * 64,
    )
    assert doc == {
        "schema_version": "active8-oof-dispatch-v1",
        "status": "external_requested",
        "cohort_id": "c-s2",
        "cadence": "monthly",
        "oof_producer": "colab",
        "full_fit_producer": "modal",
        "spawned_at": "2026-12-16T00:00:00+00:00",
        "producer": "colab",
        "request_sha256": "e" * 64,
    }

    lifecycle_src = inspect.getsource(wf.run_walk_forward_oof_lifecycle)
    assert '"active8-oof-dispatch-v1"' not in lifecycle_src
    for state in ('"external_requested"', '"dispatching"', '"failed"', '"spawned"'):
        assert f"_build_dispatch(\n                            {state}" in lifecycle_src or f"_build_dispatch({state}" in lifecycle_src
