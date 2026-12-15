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


class FakeBlob:
    def __init__(self, store: dict[str, bytes], name: str):
        self.store = store
        self.name = name

    def exists(self) -> bool:
        return self.name in self.store

    def upload_from_string(self, data: str | bytes, content_type: str | None = None, if_generation_match: int | None = None):
        if if_generation_match == 0 and self.name in self.store:
            from google.api_core.exceptions import PreconditionFailed

            raise PreconditionFailed(f"already exists: {self.name}")
        self.store[self.name] = data.encode("utf-8") if isinstance(data, str) else bytes(data)

    def download_as_bytes(self) -> bytes:
        return self.store[self.name]

    def download_as_text(self) -> str:
        return self.store[self.name].decode("utf-8")


class FakeBucket:
    name = "fake-r33-bucket"

    def __init__(self, store: dict[str, bytes] | None = None):
        self.store: dict[str, bytes] = {} if store is None else dict(store)

    def blob(self, name: str) -> FakeBlob:
        return FakeBlob(self.store, name)

    def list_blobs(self, prefix: str = "", match_glob: str | None = None):
        import fnmatch

        return [
            FakeBlob(self.store, key)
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
        return {"success": True, "meta": {"changes": 1}}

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
    expected_sha = compute_request_sha256(modal_payload)
    assert stored_request["request_sha256"] == expected_sha
    assert colab_resp["request_sha256"] == expected_sha
    # Exact field-for-field identity with Modal spawn payload!
    assert {k: v for k, v in stored_request.items() if k != "request_sha256"} == modal_payload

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

    # Build real .npz fold prediction files for 2 test dates across all R33_MODELS
    test_dates = dates[-2:]
    symbols = ["2330", "2317"]
    models = list(R33_MODELS)
    windows: list[dict[str, Any]] = []
    expected_total_rows = 0

    buf_w0_metrics: dict[str, Any] = {}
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
            "fold_id": "w0",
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
        art_path = f"walk_forward/oof_cohorts/{cohort_id}/windows/w0/{model_name}.npz"
        bucket.store[art_path] = raw_bytes
        buf_w0_metrics[model_name] = {
            "status": "ready",
            "oof_artifact": art_path,
            "artifact_checksum": hashlib.sha256(raw_bytes).hexdigest(),
            "rows": n,
        }

    windows.append({
        "window_id": 0,
        "train_range": [dates[0], dates[-3]],
        "test_range": [test_dates[0], test_dates[-1]],
        "source_prep_gcs_prefix": prep_prefix,
        "source_prep_manifest_checksum": prep_checksum,
        "source_sequence_gcs_prefix": seq_prefix,
        "source_sequence_manifest_checksum": seq_checksum,
        "source_producer_source_sha": TEST_SOURCE_SHA,
        "model_metrics": buf_w0_metrics,
    })

    unsigned = {
        "schema_version": "active8-oof-cohort-manifest-v5",
        "cohort_id": cohort_id,
        "status": "ready",
        "generation_mode": "purged_oof",
        "model_profile_schema_version": R33_PROFILE,
        "model_set": models,
        "start_date": dates[0],
        "end_date": test_dates[-1],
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

    req_path = full_fit_request_path("c-r33")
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
) -> dict[str, Any]:
    """Build a realistic durable_followup_payload + PIT-bound artifact metadata blobs in GCS."""
    registrations: dict[str, Any] = {}
    for model_name in roster:
        meta_path = f"universal/artifacts/{run_id}/{model_name}.meta.json"
        art_path = f"universal/artifacts/{run_id}/{model_name}.bin"
        meta_doc = {
            "model_name": model_name,
            "version": "v-r33-1",
            "target_semantic_version": TEST_TARGET_SEMANTIC,
            "point_in_time_vintage_certified": True,
            "pit_certification_sha256": TEST_PIT_SHA,
            "pit_contract_version": TEST_PIT_CONTRACT,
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
    manifest = {"cohort_id": cohort_id, "manifest_checksum": manifest_checksum, "end_date": "2026-11-27"}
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

        terminal_payload = _make_full_fit_terminal_fixture(
            bucket,
            cohort_id=cohort_id,
            run_id=run_id,
            cutoff=cutoff,
            manifest_checksum=manifest_checksum,
            roster=roster,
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
                "request_path": f"walk_forward/oof_cohorts/{cohort_id}/full_fit_request.json",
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
                manifest=manifest,
                knowledge_cutoff_date=cutoff,
                bucket=bucket,
                lifecycle_cadence="monthly",
                allow_new_dispatch=False,
                candidate_only=True,
                pit_certification=pit_cert,
                release_models=roster,
                selection_stamp=selection_stamp,
                full_fit_producer="colab",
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
            manifest=manifest,
            knowledge_cutoff_date=cutoff,
            bucket=bucket,
            lifecycle_cadence="monthly",
            allow_new_dispatch=False,
            candidate_only=True,
            pit_certification=pit_cert,
            release_models=roster,
            selection_stamp=selection_stamp,
            full_fit_producer=mode,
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

    # --apply writes external_abandoned
    rc = cli.main(
        ["--target", "full-fit", "--cohort-id", cohort_id, "--cutoff", cutoff, "--expected-run-id", run_id, "--reason", "d11", "--apply"],
        bucket=bucket,
    )
    assert rc == 0
    assert json.loads(capsys.readouterr().out)["status"] == "abandoned"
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
    manifest = {"cohort_id": cohort_id, "manifest_checksum": "1" * 64, "end_date": "2026-11-27"}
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


def test_lifecycle_propagates_producer_env_overrides_and_r33_contextvar(monkeypatch):
    """Verify full_fit_producer flows through Cloud Run job env_overrides and R33 lifecycle without touching r33_monthly_lifecycle.py."""
    from routers import walk_forward as wf
    from services import cloud_run_jobs_client, r33_monthly_lifecycle, trading_config_loader, walk_forward_retrain

    _install_modal_poison_pill(monkeypatch)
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

    # 1) Modal default omits external producer env vars (100% unchanged)
    res_modal = asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date="2026-12-04",
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
    )))
    assert res_modal["status"] == "spawned"
    assert "OOF_MATERIALIZE_OOF_PRODUCER" not in captured_env[-1]
    assert "OOF_MATERIALIZE_FULL_FIT_PRODUCER" not in captured_env[-1]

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

    # 3) Inside job execution, _CURRENT_FULL_FIT_PRODUCER is bound around run_r33_monthly_lifecycle and reset afterwards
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

    observed_context_producer: list[str | None] = []

    async def fake_r33(**kwargs):
        observed_context_producer.append(wf._CURRENT_FULL_FIT_PRODUCER.get())
        return {"status": "pending", "materialization_owner": "r33_monthly_candidate"}

    monkeypatch.setattr(r33_monthly_lifecycle, "run_r33_monthly_lifecycle", fake_r33)
    assert wf._CURRENT_FULL_FIT_PRODUCER.get() is None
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
    assert observed_context_producer == ["colab"]
    assert wf._CURRENT_FULL_FIT_PRODUCER.get() is None
