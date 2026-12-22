"""Card #621 PR-A (HC-B7 Phase 2 — A-tier routes & OOF/Modal services):
Event-loop lag and per-endpoint Lock tests for:
1. POST /walk_forward/oof/lifecycle (pre-dispatch service path + _OOF_LIFECYCLE_LOCK)
2. POST /warmup (services/modal_client.py:_modal_batch_predict_v2 -> batch_predict_contract)
3. POST /model_pool/artifact_registry/auto_promote (_PROMOTION_CONTROLLER_LOCK)
4. D3 A-tier async service helpers:
   - services/oof_continuation.py:probe_exact_cohort_wait
   - services/l4_oof_lifecycle.py:materialize_native_base
   - services/r33_monthly_lifecycle.py:run_r33_monthly_lifecycle
"""
from __future__ import annotations

import asyncio
import json
import threading
import time
from types import SimpleNamespace

import pytest

import main as app_main
from routers import model_pool, walk_forward
from services import (
    active8_daily_dispatch_guard,
    active8_oof_cohort_materializer,
    cloud_run_jobs_client,
    l4_oof_index_receipt,
    l4_oof_lifecycle,
    modal_client,
    oof_continuation,
    r33_monthly_lifecycle,
    trading_config_loader,
    training_source_preflight,
    walk_forward_retrain,
)

LAG_SLEEP_SECONDS = 1.0
MAX_ALLOWED_TICK_GAP = 0.3


async def _measure_loop_lag(coro):
    """Start a 10 ms async ticker BEFORE `coro` begins so even first-step synchronous blocking is caught."""
    started = asyncio.Event()
    done = asyncio.Event()
    max_gap = 0.0
    ticks = 0

    async def ticker():
        nonlocal max_gap, ticks
        prev = time.perf_counter()
        started.set()
        while not done.is_set():
            await asyncio.sleep(0.01)
            now = time.perf_counter()
            gap = now - prev
            if gap > max_gap:
                max_gap = gap
            ticks += 1
            prev = now

    async def runner():
        await started.wait()
        await asyncio.sleep(0.02)
        try:
            return await coro
        finally:
            done.set()

    ticker_task = asyncio.create_task(ticker())
    result = await runner()
    await ticker_task
    assert ticks >= 1, "ticker never ran"
    return result, max_gap


def _setup_oof_lifecycle_stubs(
    monkeypatch,
    *,
    sleep_sec: float = 0.0,
    tracker: dict | None = None,
    cadence: str = "weekly",
):
    monkeypatch.delenv("OOF_MATERIALIZE_JOB_EXECUTION", raising=False)
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: SimpleNamespace(config={}),
    )
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: object())
    monkeypatch.setattr(walk_forward, "_pre_dispatch_completed_oof_lifecycle", lambda *a, **k: None)

    def _run_with_tracking():
        if tracker is not None:
            with tracker["lock"]:
                tracker["active"] += 1
                tracker["max_active"] = max(tracker["max_active"], tracker["active"])
        try:
            if sleep_sec:
                time.sleep(sleep_sec)
            return SimpleNamespace(execution_id="exec-1", execution_name="projects/p/executions/exec-1")
        finally:
            if tracker is not None:
                with tracker["lock"]:
                    tracker["active"] -= 1

    class FakeJobsClient:
        def __init__(self, job_name: str):
            self.job_name = job_name

        def run_job(self, env_overrides=None):
            return _run_with_tracking()

    monkeypatch.setattr(cloud_run_jobs_client, "CloudRunJobsClient", FakeJobsClient)
    if cadence == "daily":
        monkeypatch.setattr(
            active8_daily_dispatch_guard,
            "dispatch_daily_guarded",
            lambda *a, **k: _run_with_tracking(),
        )


# ---------------------------------------------------------------------------
# 1. POST /walk_forward/oof/lifecycle (pre-dispatch service path)
# ---------------------------------------------------------------------------

def test_oof_lifecycle_weekly_predispatch_offloads_run_job(monkeypatch):
    _setup_oof_lifecycle_stubs(monkeypatch, sleep_sec=LAG_SLEEP_SECONDS, cadence="weekly")
    req = walk_forward.OofLifecycleRequest(cadence="weekly", end_date="2026-12-11", dry_run=False)

    async def _run():
        if hasattr(walk_forward, "_OOF_LIFECYCLE_LOCK"):
            monkeypatch.setattr(walk_forward, "_OOF_LIFECYCLE_LOCK", asyncio.Lock())
        return await _measure_loop_lag(walk_forward.run_walk_forward_oof_lifecycle(req))

    payload, max_gap = asyncio.run(_run())
    assert payload["status"] == "spawned"
    assert payload["execution_id"] == "exec-1"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


def test_oof_lifecycle_daily_predispatch_offloads_guarded_dispatch(monkeypatch):
    _setup_oof_lifecycle_stubs(monkeypatch, sleep_sec=LAG_SLEEP_SECONDS, cadence="daily")
    req = walk_forward.OofLifecycleRequest(cadence="daily", end_date="2026-12-11", dry_run=False)

    async def _run():
        if hasattr(walk_forward, "_OOF_LIFECYCLE_LOCK"):
            monkeypatch.setattr(walk_forward, "_OOF_LIFECYCLE_LOCK", asyncio.Lock())
        return await _measure_loop_lag(walk_forward.run_walk_forward_oof_lifecycle(req))

    payload, max_gap = asyncio.run(_run())
    assert payload["status"] == "spawned"
    assert payload["cadence"] == "daily"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


def test_oof_lifecycle_serializes_concurrent_predispatch_with_lock(monkeypatch):
    tracker = {"active": 0, "max_active": 0, "lock": threading.Lock()}
    _setup_oof_lifecycle_stubs(monkeypatch, sleep_sec=0.25, tracker=tracker, cadence="weekly")

    async def _run():
        assert hasattr(walk_forward, "_OOF_LIFECYCLE_LOCK"), "_OOF_LIFECYCLE_LOCK missing"
        monkeypatch.setattr(walk_forward, "_OOF_LIFECYCLE_LOCK", asyncio.Lock())
        reqs = [
            walk_forward.OofLifecycleRequest(cadence="weekly", end_date="2026-12-11", dry_run=False)
            for _ in range(3)
        ]
        return await _measure_loop_lag(
            asyncio.gather(*(walk_forward.run_walk_forward_oof_lifecycle(r) for r in reqs))
        )

    results, max_gap = asyncio.run(_run())
    assert len(results) == 3
    assert all(r["status"] == "spawned" for r in results)
    assert tracker["max_active"] == 1, f"expected serialized execution, got max_active={tracker['max_active']}"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


# ---------------------------------------------------------------------------
# 2. POST /warmup (services/modal_client.py:batch_predict_contract)
# ---------------------------------------------------------------------------

def test_warmup_offloads_modal_batch_predict_contract(monkeypatch):
    monkeypatch.setattr(modal_client, "_USE_MODAL", True)
    monkeypatch.setattr(modal_client, "_modal_predict_batch_v2_enabled", lambda: True)

    def slow_contract(*, ab_key=None):
        time.sleep(LAG_SLEEP_SECONDS)
        return {"chunk_size": 10, "ab_key": ab_key}

    class FakeMap:
        async def aio(self, inputs, **_kwargs):
            for chunk in inputs:
                yield {"results": [{"stock_id": p["stock_id"], "signal": "HOLD"} for p in chunk["payloads"]]}

    class FakeFn:
        map = FakeMap()

    async def fake_gnn(payloads):
        return [{"stock_id": p["stock_id"], "signal": "HOLD"} for p in payloads]

    async def fake_sim(payload):
        return {"status": "ok", "n_input": 2, "n_success": 2}

    async def noop_obs(*_a, **_k):
        return None

    monkeypatch.setattr(modal_client, "batch_predict_contract", slow_contract)
    monkeypatch.setattr(modal_client, "_lookup", lambda _name: FakeFn())
    monkeypatch.setattr(modal_client, "_record_modal_observation", noop_obs)
    monkeypatch.setattr(modal_client, "gnn_graphsage_batch_predict", fake_gnn)
    monkeypatch.setattr(modal_client, "strategy_similarity_evidence", fake_sim)

    async def _run():
        return await _measure_loop_lag(app_main.warmup())

    payload, max_gap = asyncio.run(_run())
    assert payload["status"] == "warmup_complete"
    assert payload["targets"]["predict_batch_v2"]["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


# ---------------------------------------------------------------------------
# 3. POST /model_pool/artifact_registry/promotion_controller (_PROMOTION_CONTROLLER_LOCK)
#    & design-disabled POST /model_pool/artifact_registry/auto_promote
# ---------------------------------------------------------------------------

def _setup_promotion_controller_stubs(monkeypatch, *, sleep_sec: float = 0.0, tracker: dict | None = None):
    def fake_list_registry(limit=500):
        if tracker is not None:
            with tracker["lock"]:
                tracker["active"] += 1
                tracker["max_active"] = max(tracker["max_active"], tracker["active"])
        try:
            if sleep_sec:
                time.sleep(sleep_sec)
            return []
        finally:
            if tracker is not None:
                with tracker["lock"]:
                    tracker["active"] -= 1

    monkeypatch.setattr(model_pool, "list_artifact_registry", fake_list_registry)
    monkeypatch.setattr(model_pool, "list_champion_pointers", lambda: [])
    monkeypatch.setattr(
        model_pool,
        "run_promotion_controller",
        lambda **_k: {"status": "blocked", "can_promote": False, "decision": "not_found"},
    )


def test_auto_promote_offloads_blocking_d1_calls(monkeypatch):
    _setup_promotion_controller_stubs(monkeypatch, sleep_sec=LAG_SLEEP_SECONDS)
    req = model_pool.PromotionControllerRequest(artifact_id="art-1", confirm=False, reason="phase2_lag_test")

    async def _run():
        if hasattr(model_pool, "_PROMOTION_CONTROLLER_LOCK"):
            monkeypatch.setattr(model_pool, "_PROMOTION_CONTROLLER_LOCK", asyncio.Lock())
        return await _measure_loop_lag(model_pool.artifact_registry_promotion_controller(req))

    payload, max_gap = asyncio.run(_run())
    assert payload["status"] == "blocked"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


def test_auto_promote_serializes_concurrent_requests_with_lock(monkeypatch):
    tracker = {"active": 0, "max_active": 0, "lock": threading.Lock()}
    _setup_promotion_controller_stubs(monkeypatch, sleep_sec=0.25, tracker=tracker)

    async def _run():
        assert hasattr(model_pool, "_PROMOTION_CONTROLLER_LOCK"), "_PROMOTION_CONTROLLER_LOCK missing"
        monkeypatch.setattr(model_pool, "_PROMOTION_CONTROLLER_LOCK", asyncio.Lock())
        reqs = [
            model_pool.PromotionControllerRequest(artifact_id=f"art-{i}", confirm=False, reason=f"r-{i}")
            for i in range(3)
        ]
        return await _measure_loop_lag(
            asyncio.gather(*(model_pool.artifact_registry_promotion_controller(r) for r in reqs))
        )

    results, max_gap = asyncio.run(_run())
    assert len(results) == 3
    assert all(r["status"] == "blocked" for r in results)
    assert tracker["max_active"] == 1, f"expected serialized execution, got max_active={tracker['max_active']}"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


def test_auto_promote_endpoint_is_design_disabled_409(monkeypatch):
    from fastapi import HTTPException

    def forbidden(*_a, **_k):
        raise AssertionError("design-disabled auto_promote must not touch D1")

    monkeypatch.setattr(model_pool, "list_artifact_registry", forbidden)
    with pytest.raises(HTTPException) as exc:
        asyncio.run(model_pool.artifact_registry_auto_promote(model_pool.AutoPromotionRequest(confirm=True)))
    assert exc.value.status_code == 409
    assert exc.value.detail == "artifact_auto_promotion_design_disabled"


# ---------------------------------------------------------------------------
# 4. D3 A-tier async service helpers
# ---------------------------------------------------------------------------

def test_oof_continuation_probe_offloads_gcs_io(monkeypatch):
    class SlowBlob:
        def __init__(self, name: str):
            self.name = name

        def exists(self):
            time.sleep(LAG_SLEEP_SECONDS / 2)
            return True

        def download_as_text(self):
            time.sleep(LAG_SLEEP_SECONDS / 2)
            return json.dumps({"function_call_id": "fc-123"})

    class SlowBucket:
        def blob(self, name: str):
            return SlowBlob(name)

    async def fake_probe(call_id: str):
        assert call_id == "fc-123"
        return {"status": "completed"}

    monkeypatch.setattr(modal_client, "probe_modal_function_call", fake_probe)

    async def _run():
        return await _measure_loop_lag(oof_continuation.probe_exact_cohort_wait(SlowBucket(), "cohort-1"))

    result, max_gap = asyncio.run(_run())
    assert result == {"manifest_published": True}
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


def test_l4_oof_lifecycle_materialize_native_base_offloads_sync_io(monkeypatch):
    manifest = {
        "cohort_id": "cohort-native-1",
        "manifest_checksum": "chk-1",
        "end_date": "2026-12-11",
        "windows": [],
    }

    def slow_load_manifest(path, **_kwargs):
        time.sleep(LAG_SLEEP_SECONDS)
        return manifest, b"{}"

    monkeypatch.setattr(active8_oof_cohort_materializer, "load_verified_oof_manifest", slow_load_manifest)
    monkeypatch.setattr(active8_oof_cohort_materializer, "load_oof_prediction_rows", lambda *a, **k: [])
    monkeypatch.setattr(
        l4_oof_lifecycle,
        "persist_base_index",
        lambda **_k: {"prediction_dates": 1, "min_date": "2026-12-11", "max_date": "2026-12-11"},
    )

    async def _run():
        return await _measure_loop_lag(
            l4_oof_lifecycle.materialize_native_base(
                manifest_path="m.json",
                cohort_id="cohort-native-1",
                as_of="2026-12-11",
                cadence="daily",
                dry_run=True,
                dispatch_full_fit=False,
                poll_only=False,
                bucket=object(),
                client=object(),
            )
        )

    result, max_gap = asyncio.run(_run())
    assert result["status"] == "dry_run"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


def test_r33_monthly_lifecycle_offloads_sync_io(monkeypatch):
    from services.alpha_model_roster import R33_COHORT_MODEL_SETS

    manifest = {
        "cohort_id": "cohort-r33-1",
        "manifest_checksum": "chk-r33",
        "end_date": "2026-12-11",
        "model_set": list(next(iter(R33_COHORT_MODEL_SETS))),
        "test_window_days": walk_forward.R33_OOF_TEST_SESSIONS,
        "windows": [],
    }

    def slow_load_manifest(path, **_kwargs):
        time.sleep(LAG_SLEEP_SECONDS)
        return manifest, b"{}"

    monkeypatch.setattr(active8_oof_cohort_materializer, "load_verified_oof_manifest", slow_load_manifest)
    monkeypatch.setattr(training_source_preflight, "require_oof_training_sources", lambda *a, **k: {})
    monkeypatch.setattr(active8_oof_cohort_materializer, "load_oof_prediction_rows", lambda *a, **k: [])
    monkeypatch.setattr(l4_oof_index_receipt, "reuse_index", lambda *a, **k: None)
    monkeypatch.setattr(
        l4_oof_lifecycle,
        "persist_base_index",
        lambda **_k: {"prediction_dates": 1, "min_date": "2026-12-11", "max_date": "2026-12-11"},
    )

    async def _run():
        return await _measure_loop_lag(
            r33_monthly_lifecycle.run_r33_monthly_lifecycle(
                manifest_path="m.json",
                cohort_id="cohort-r33-1",
                as_of="2026-12-11",
                cadence="monthly",
                calendar={"mature_max_date": "2026-12-11"},
                dry_run=True,
                poll_only=False,
                bucket=object(),
                client=object(),
            )
        )

    result, max_gap = asyncio.run(_run())
    assert result["status"] == "dry_run"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


# ---------------------------------------------------------------------------
# 5. CR F1 regression guard: single_b exact continuation profile validation
# ---------------------------------------------------------------------------

def test_oof_lifecycle_single_b_exact_continuation_profile_validation(monkeypatch):
    """F1 regression guard: moving pre-dispatch into _resolve_and_dispatch_oof_lifecycle_sync
    must keep TIMEXER_EXO_PROFILE_SCHEMA in scope for run_walk_forward_oof_lifecycle's
    single_b exact-continuation profile check (both legal and illegal profiles)."""
    from fastapi import HTTPException
    from services.active8_release_model_profiles import MODEL_PROFILE_SCHEMA_VERSION, TIMEXER_EXO_PROFILE_SCHEMA
    from services.formal_feature_contract import R33_PROFILE
    from services.paper_strategy_mode import R33_MODE

    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: SimpleNamespace(config={"l4Distribution": {"operating_mode": R33_MODE}}),
    )
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: object())

    # (a) Legal profile (R33_PROFILE) proceeds past the single_b tuple check without NameError/409
    monkeypatch.setattr(
        walk_forward,
        "_exact_ready_oof_manifest",
        lambda bucket, cid: (
            f"walk_forward/oof_cohorts/{cid}/manifest.json",
            {"cohort_id": cid, "model_profile_schema_version": R33_PROFILE},
            "sha-legal",
        ),
    )
    legal_req = walk_forward.OofLifecycleRequest(
        cadence="daily",
        end_date="2026-12-11",
        dry_run=False,
        continuation_only=True,
        expected_cohort_id="cohort-r33-legal",
        model_profile_schema_version=TIMEXER_EXO_PROFILE_SCHEMA,
    )
    legal_res = asyncio.run(walk_forward.run_walk_forward_oof_lifecycle(legal_req))
    assert legal_res["status"] == "skipped"
    assert legal_res["reason"] == "r33_cohort_monthly_owner_only"
    assert legal_res["cohort_id"] == "cohort-r33-legal"

    # (b) Illegal legacy profile under single_b fails closed with 409 single_b_oof_continuation_profile_mismatch
    monkeypatch.setattr(
        walk_forward,
        "_exact_ready_oof_manifest",
        lambda bucket, cid: (
            f"walk_forward/oof_cohorts/{cid}/manifest.json",
            {"cohort_id": cid, "model_profile_schema_version": MODEL_PROFILE_SCHEMA_VERSION},
            "sha-illegal",
        ),
    )
    illegal_req = walk_forward.OofLifecycleRequest(
        cadence="daily",
        end_date="2026-12-11",
        dry_run=False,
        continuation_only=True,
        expected_cohort_id="cohort-legacy-illegal",
        model_profile_schema_version=TIMEXER_EXO_PROFILE_SCHEMA,
    )
    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(walk_forward.run_walk_forward_oof_lifecycle(illegal_req))
    assert exc_info.value.status_code == 409
    assert exc_info.value.detail == "single_b_oof_continuation_profile_mismatch"
