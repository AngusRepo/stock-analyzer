"""Card #621 PR-B (HC-B7 Phase 2 — B/C-tier 44 routes + D1 obsidian unmount):
Event-loop lag (`time.sleep(1.0)`, 10 ms ticker, `max_gap < 0.3 s`) and
per-endpoint Lock serialization (3 concurrent calls, `max_active == 1`,
`max_gap < 0.3 s`) tests for design.md §2.1 rows #3 and #5-#47, plus
deadlock-freedom (`#10 -> #1`) and D1 obsidian unmount checks.

(Rows #1, #2, #4 and D3 A-tier services are covered in
`test_async_route_offload_phase2_a.py`.)
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import threading
import time
from types import SimpleNamespace

import pytest
from starlette.requests import Request

import main as app_main
from routers import (
    allocator_ev_fusion,
    backtest,
    config_pool,
    finlab,
    meta_learning,
    model_pool,
    opb_arm_prior,
    paper_challenger,
    predict,
    research_benchmark,
    retrain_followup,
    retrain_trigger,
    s12_structure,
    sector_flow,
    strategy_mining,
    strategy_similarity,
    verify,
    walk_forward,
)
from services import (
    active8_oof_cohort_materializer,
    backtest_engine,
    cloud_run_jobs_client,
    modal_client,
    oof_hot_archive,
    position_risk_owner,
    r33_readiness,
    research_data_access,
    trading_config_loader,
    training_source_preflight,
    walk_forward_retrain,
)

LAG_SLEEP_SECONDS = 1.0
LOCK_SLEEP_SECONDS = 0.35
MAX_ALLOWED_TICK_GAP = 0.3


async def _measure_loop_lag(coro):
    """Run a 10 ms async ticker BEFORE `coro` starts so even immediate sync blocking is caught."""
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


async def _gather_lazy(factory, n: int = 3):
    return await asyncio.gather(*(factory() for _ in range(n)))


def _new_tracker() -> dict:
    return {"active": 0, "max_active": 0, "calls": 0, "lock": threading.Lock()}


def _tracked_sleep(seconds: float, tracker: dict | None = None):
    if tracker is not None:
        with tracker["lock"]:
            tracker["active"] += 1
            tracker["calls"] += 1
            tracker["max_active"] = max(tracker["max_active"], tracker["active"])
    try:
        time.sleep(seconds)
    finally:
        if tracker is not None:
            with tracker["lock"]:
                tracker["active"] -= 1


def _fake_request(headers: dict[str, str] | None = None) -> Request:
    raw_headers = [(k.lower().encode(), v.encode()) for k, v in (headers or {}).items()]
    return Request({"type": "http", "method": "POST", "path": "/", "headers": raw_headers})


def _make_fake_bucket(blob_texts: dict[str, str], *, sleep_sec: float = 0.0, tracker: dict | None = None):
    class FakeBlob:
        def __init__(self, path: str):
            self.path = path

        def exists(self):
            return self.path in blob_texts

        def download_as_text(self):
            _tracked_sleep(sleep_sec, tracker)
            return blob_texts[self.path]

        def upload_from_string(self, data, content_type=None):
            _tracked_sleep(sleep_sec, tracker)
            blob_texts[self.path] = data

    class FakeBucket:
        def blob(self, path: str):
            return FakeBlob(path)

    return FakeBucket()


# ── D1: obsidian router unmounted from main.app ─────────────────────────────


def test_d1_obsidian_routes_not_mounted_on_app():
    obsidian_paths = [
        getattr(route, "path", "")
        for route in app_main.app.routes
        if str(getattr(route, "path", "")).startswith("/obsidian")
    ]
    assert obsidian_paths == [], f"obsidian routes still mounted on main.app: {obsidian_paths}"


# ── #3 POST /batch-predict ──────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_p2_03_batch_predict_lag(monkeypatch):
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

    async def noop_obs(*_a, **_k):
        return None

    monkeypatch.setattr(modal_client, "batch_predict_contract", slow_contract)
    monkeypatch.setattr(modal_client, "_lookup", lambda _name: FakeFn())
    monkeypatch.setattr(modal_client, "_record_modal_observation", noop_obs)

    req = predict.BatchPredictRequest(stocks=[{"stock_id": "2330"}])
    res, max_gap = await _measure_loop_lag(predict.post_batch_predict(req))
    assert isinstance(res, dict)
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#3 /batch-predict blocked loop: max_gap={max_gap:.3f}s"


# ── #5, #6, #7, #8, #9: routers/model_pool.py ───────────────────────────────


def _setup_model_pool_05(monkeypatch, sleep_sec: float, tracker=None):
    monkeypatch.setattr(model_pool, "_PROMOTION_CONTROLLER_LOCK", asyncio.Lock())
    monkeypatch.setattr(model_pool, "list_artifact_registry", lambda limit=500: [])
    monkeypatch.setattr(model_pool, "list_champion_pointers", lambda: [])

    def slow_ctrl(**kwargs):
        _tracked_sleep(sleep_sec, tracker)
        return {"status": "dry_run", "can_promote": False, "model_name": "LGBM"}

    monkeypatch.setattr(model_pool, "run_promotion_controller", slow_ctrl)


@pytest.mark.asyncio
async def test_p2_05_promotion_controller_lag(monkeypatch):
    _setup_model_pool_05(monkeypatch, LAG_SLEEP_SECONDS)
    req = model_pool.PromotionControllerRequest(artifact_id="art-1", confirm=False)
    res, max_gap = await _measure_loop_lag(model_pool.artifact_registry_promotion_controller(req))
    assert res["status"] == "dry_run"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#5 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_05_promotion_controller_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_model_pool_05(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = model_pool.PromotionControllerRequest(artifact_id="art-1", confirm=False)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: model_pool.artifact_registry_promotion_controller(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


def _setup_model_pool_06(monkeypatch, sleep_sec: float, tracker=None):
    monkeypatch.setattr(model_pool, "_PROMOTION_CONTROLLER_LOCK", asyncio.Lock())
    monkeypatch.setattr(model_pool, "LEARNING_D1_CLIENT", SimpleNamespace(query=lambda sql, params=None: []))
    monkeypatch.setattr(model_pool, "list_champion_pointers", lambda: [])

    def slow_ctrl(**kwargs):
        _tracked_sleep(sleep_sec, tracker)
        return {"status": "dry_run", "can_promote": False, "artifacts": []}

    monkeypatch.setattr(model_pool, "run_active8_ensemble_bundle_promotion_controller", slow_ctrl)


@pytest.mark.asyncio
async def test_p2_06_active8_bundle_promotion_controller_lag(monkeypatch):
    _setup_model_pool_06(monkeypatch, LAG_SLEEP_SECONDS)
    req = model_pool.Active8BundlePromotionControllerRequest(training_run_id="run-1", confirm=False)
    res, max_gap = await _measure_loop_lag(
        model_pool.artifact_registry_active8_bundle_promotion_controller(req)
    )
    assert res["status"] == "dry_run"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#6 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_06_active8_bundle_promotion_controller_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_model_pool_06(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = model_pool.Active8BundlePromotionControllerRequest(training_run_id="run-1", confirm=False)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: model_pool.artifact_registry_active8_bundle_promotion_controller(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


def _setup_model_pool_07(monkeypatch, sleep_sec: float, tracker=None):
    monkeypatch.setattr(model_pool, "_PROMOTION_CONTROLLER_LOCK", asyncio.Lock())
    monkeypatch.setattr(model_pool, "list_artifact_registry", lambda limit=500: [])
    monkeypatch.setattr(model_pool, "list_champion_pointers", lambda: [])

    def slow_ctrl(**kwargs):
        _tracked_sleep(sleep_sec, tracker)
        return {"status": "dry_run", "can_promote": False, "artifacts": []}

    monkeypatch.setattr(model_pool, "run_feature_release_promotion_controller", slow_ctrl)


@pytest.mark.asyncio
async def test_p2_07_feature_release_promotion_controller_lag(monkeypatch):
    _setup_model_pool_07(monkeypatch, LAG_SLEEP_SECONDS)
    req = model_pool.FeatureReleasePromotionControllerRequest(training_run_id="run-1", confirm=False)
    res, max_gap = await _measure_loop_lag(
        model_pool.artifact_registry_feature_release_promotion_controller(req)
    )
    assert res["status"] == "dry_run"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#7 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_07_feature_release_promotion_controller_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_model_pool_07(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = model_pool.FeatureReleasePromotionControllerRequest(training_run_id="run-1", confirm=False)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: model_pool.artifact_registry_feature_release_promotion_controller(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


def _setup_model_pool_state_space(monkeypatch, sleep_sec: float, tracker=None):
    import google.cloud.storage as gcs_storage

    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    if hasattr(model_pool, "_STATE_SPACE_HYPERPARAMS_LOCK"):
        monkeypatch.setattr(model_pool, "_STATE_SPACE_HYPERPARAMS_LOCK", asyncio.Lock())
    store = {
        "per_stock_state_space/kalman/hyperparams_v1.json": json.dumps(
            model_pool._DEFAULT_STATE_SPACE["KalmanFilter"]
        )
    }
    bucket = _make_fake_bucket(store, sleep_sec=sleep_sec, tracker=tracker)

    class FakeClient:
        def bucket(self, name):
            return bucket

    monkeypatch.setattr(gcs_storage, "Client", FakeClient)


@pytest.mark.asyncio
async def test_p2_08_put_state_space_hyperparams_lag(monkeypatch):
    _setup_model_pool_state_space(monkeypatch, LAG_SLEEP_SECONDS)
    req = model_pool.PutStateSpaceHyperparamsRequest(
        model_name="KalmanFilter",
        hyperparams=dict(model_pool._DEFAULT_STATE_SPACE["KalmanFilter"]),
        confirm=True,
    )
    res, max_gap = await _measure_loop_lag(model_pool.put_state_space_hyperparams(req))
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#8 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_08_put_state_space_hyperparams_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_model_pool_state_space(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = model_pool.PutStateSpaceHyperparamsRequest(
        model_name="KalmanFilter",
        hyperparams=dict(model_pool._DEFAULT_STATE_SPACE["KalmanFilter"]),
        confirm=True,
    )
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: model_pool.put_state_space_hyperparams(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


@pytest.mark.asyncio
async def test_p2_09_get_state_space_hyperparams_lag(monkeypatch):
    _setup_model_pool_state_space(monkeypatch, LAG_SLEEP_SECONDS)
    res, max_gap = await _measure_loop_lag(model_pool.get_state_space_hyperparams("KalmanFilter", version="v1"))
    assert res["status"] == "loaded"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#9 blocked loop: max_gap={max_gap:.3f}s"


# ── #10, #11: routers/retrain_followup.py + deadlock freedom (#10 -> #1) ───


def _setup_retrain_followup_10(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(retrain_followup, "_RETRAIN_FOLLOWUP_LOCK"):
        monkeypatch.setattr(retrain_followup, "_RETRAIN_FOLLOWUP_LOCK", asyncio.Lock())
    monkeypatch.setattr(retrain_followup, "_check_token", lambda req: None)

    def slow_exec(sql, params=None):
        _tracked_sleep(sleep_sec, tracker)
        return {"meta": {"changes": 1}}

    monkeypatch.setattr(retrain_followup.OPS_D1_CLIENT, "execute", slow_exec)
    monkeypatch.setattr(retrain_followup, "build_artifact_records_from_retrain_followup", lambda p: [])
    monkeypatch.setattr(retrain_followup, "upsert_artifact_records", lambda rows: {"attempted": 0, "written": 0, "errors": []})

    async def fake_telemetry(items):
        return {"recorded": 0, "errors": []}

    async def fake_cb(payload):
        return {"called": False}

    monkeypatch.setattr(retrain_followup, "_record_modal_telemetry", fake_telemetry)
    monkeypatch.setattr(retrain_followup, "_callback_worker_scheduler", fake_cb)


@pytest.mark.asyncio
async def test_p2_10_retrain_followup_lag(monkeypatch):
    _setup_retrain_followup_10(monkeypatch, LAG_SLEEP_SECONDS)
    payload = retrain_followup.RetrainFollowupPayload(run_id="r-10", status="completed")
    res, max_gap = await _measure_loop_lag(retrain_followup.retrain_followup(payload, _fake_request()))
    assert res["status"] == "completed"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#10 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_10_retrain_followup_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_retrain_followup_10(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    payload = retrain_followup.RetrainFollowupPayload(run_id="r-10", status="completed")
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: retrain_followup.retrain_followup(payload, _fake_request())))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


@pytest.mark.asyncio
async def test_p2_10_retrain_followup_resumes_oof_lifecycle_no_deadlock(monkeypatch):
    """spec.md Scenario: /retrain/followup holding _RETRAIN_FOLLOWUP_LOCK while
    awaiting run_walk_forward_oof_lifecycle (_OOF_LIFECYCLE_LOCK) completes < 5s."""
    _setup_retrain_followup_10(monkeypatch, 0.05)
    monkeypatch.setattr(walk_forward, "_OOF_LIFECYCLE_LOCK", asyncio.Lock())
    monkeypatch.delenv("OOF_MATERIALIZE_JOB_EXECUTION", raising=False)

    from services.active8_release_model_profiles import MODEL_PROFILE_SCHEMA_VERSION

    unsigned = {"cohort_id": "cohort-deadlock-1", "model_profile_schema_version": MODEL_PROFILE_SCHEMA_VERSION}
    checksum = hashlib.sha256(json.dumps(unsigned, sort_keys=True).encode("utf-8")).hexdigest()
    manifest = {**unsigned, "manifest_checksum": checksum}
    bucket = _make_fake_bucket(
        {"walk_forward/oof_cohorts/cohort-deadlock-1/manifest.json": json.dumps(manifest)},
        sleep_sec=0.05,
    )
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: SimpleNamespace(config={}),
    )
    monkeypatch.setattr(walk_forward, "_pre_dispatch_completed_oof_lifecycle", lambda *a, **k: None)

    class FakeJobs:
        def __init__(self, job_name):
            self.job_name = job_name

        def run_job(self, env_overrides=None):
            time.sleep(0.05)
            return SimpleNamespace(execution_id="exec-dl-1", execution_name="exec/1")

    monkeypatch.setattr(cloud_run_jobs_client, "CloudRunJobsClient", FakeJobs)

    payload = retrain_followup.RetrainFollowupPayload(
        run_id="r-dl-1",
        status="completed",
        oof_lifecycle_resume={
            "schema_version": "active8-oof-lifecycle-resume-v1",
            "cohort_id": "cohort-deadlock-1",
            "source_manifest_checksum": checksum,
            "knowledge_cutoff_date": "2026-12-01",
            "cadence": "weekly",
        },
    )
    t0 = time.perf_counter()
    res, max_gap = await asyncio.wait_for(
        _measure_loop_lag(retrain_followup.retrain_followup(payload, _fake_request())),
        timeout=5.0,
    )
    elapsed = time.perf_counter() - t0
    assert elapsed < 5.0
    assert res["oof_lifecycle_resume"]["status"] == "spawned"
    assert max_gap < MAX_ALLOWED_TICK_GAP


def _setup_retrain_followup_11(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(retrain_followup, "_RETRAIN_FOLLOWUP_LOCK"):
        monkeypatch.setattr(retrain_followup, "_RETRAIN_FOLLOWUP_LOCK", asyncio.Lock())
    monkeypatch.setattr(retrain_followup, "_check_token", lambda req: None)

    def slow_query(sql, params=None):
        _tracked_sleep(sleep_sec, tracker)
        return [{"idempotency_key": "r-11", "payload_summary": json.dumps({"run_date": "2026-12-01", "stages": {}})}]

    monkeypatch.setattr(retrain_followup.OPS_D1_CLIENT, "query", slow_query)
    monkeypatch.setattr(
        retrain_followup,
        "latest_dataset_snapshot",
        lambda **k: {"snapshot_id": "s1", "business_date": "2026-12-01", "manifest_errors": []},
    )
    monkeypatch.setattr(retrain_followup, "hydrate_retrain_followup_artifact_metadata", lambda d: d)
    monkeypatch.setattr(retrain_followup, "_reconcile_release_completion_payload", lambda d, **k: {"status": "skipped"})
    monkeypatch.setattr(retrain_followup, "build_artifact_records_from_retrain_followup", lambda d: [])


@pytest.mark.asyncio
async def test_p2_11_retrain_followup_release_rebuild_lag(monkeypatch):
    _setup_retrain_followup_11(monkeypatch, LAG_SLEEP_SECONDS)
    req = retrain_followup.RetrainFollowupReleaseRebuildRequest(run_id="r-11", dry_run=True)
    res, max_gap = await _measure_loop_lag(
        retrain_followup.retrain_followup_release_rebuild(req, _fake_request())
    )
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#11 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_11_retrain_followup_release_rebuild_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_retrain_followup_11(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = retrain_followup.RetrainFollowupReleaseRebuildRequest(run_id="r-11", dry_run=True)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: retrain_followup.retrain_followup_release_rebuild(req, _fake_request())))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


# ── #12: routers/retrain_trigger.py ─────────────────────────────────────────


def _setup_retrain_trigger_12(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(retrain_trigger, "_UNIVERSAL_RETRAIN_LOCK"):
        monkeypatch.setattr(retrain_trigger, "_UNIVERSAL_RETRAIN_LOCK", asyncio.Lock())

    def slow_acquire(key, ttl_seconds=0, metadata=None):
        _tracked_sleep(sleep_sec, tracker)
        return SimpleNamespace(
            acquired=False,
            reason="already_locked",
            backend="gcs",
            existing_instance="other",
            elapsed_since_acquire=5.0,
        )

    monkeypatch.setattr(retrain_trigger.retrain_lock, "acquire", slow_acquire)


@pytest.mark.asyncio
async def test_p2_12_universal_retrain_lag(monkeypatch):
    _setup_retrain_trigger_12(monkeypatch, LAG_SLEEP_SECONDS)
    req = retrain_trigger.UniversalRetrainTriggerRequest(prebuilt_prep_gcs_prefix="universal/oof_forward_prep_v2/p1")
    res, max_gap = await _measure_loop_lag(retrain_trigger.trigger_universal_retrain(req, _fake_request()))
    assert res["status"] == "skipped"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#12 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_12_universal_retrain_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_retrain_trigger_12(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = retrain_trigger.UniversalRetrainTriggerRequest(prebuilt_prep_gcs_prefix="universal/oof_forward_prep_v2/p1")
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: retrain_trigger.trigger_universal_retrain(req, _fake_request())))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


# ── #13, #14: routers/allocator_ev_fusion.py ────────────────────────────────


def _setup_allocator_13(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(allocator_ev_fusion, "_ALLOCATOR_EV_FUSION_LOCK"):
        monkeypatch.setattr(allocator_ev_fusion, "_ALLOCATOR_EV_FUSION_LOCK", asyncio.Lock())
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: SimpleNamespace(config={}),
    )
    monkeypatch.setattr(allocator_ev_fusion, "_latest_mature_feature_date", lambda d=None: "2026-12-01")

    def slow_load(*args, **kwargs):
        _tracked_sleep(sleep_sec, tracker)
        return [{"snapshot_date": "2026-12-01", "symbol": "2330"}]

    monkeypatch.setattr(allocator_ev_fusion, "load_allocator_ev_fusion_training_rows", slow_load)
    monkeypatch.setattr(
        allocator_ev_fusion,
        "build_allocator_ev_fusion_artifact_from_rows",
        lambda rows, **k: {"artifact": {"model_version": "v1"}, "validation_packet": {"decision": "PASS"}},
    )


@pytest.mark.asyncio
async def test_p2_13_allocator_ev_fusion_refresh_lag(monkeypatch):
    _setup_allocator_13(monkeypatch, LAG_SLEEP_SECONDS)
    req = allocator_ev_fusion.AllocatorEvFusionRefreshReq(dry_run=True)
    res, max_gap = await _measure_loop_lag(allocator_ev_fusion.refresh_allocator_ev_fusion_artifact(req))
    assert res["status"] == "validated"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#13 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_13_allocator_ev_fusion_refresh_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_allocator_13(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = allocator_ev_fusion.AllocatorEvFusionRefreshReq(dry_run=True)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: allocator_ev_fusion.refresh_allocator_ev_fusion_artifact(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


def _setup_allocator_14(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(allocator_ev_fusion, "_ALLOCATOR_EV_BACKFILL_LOCK"):
        monkeypatch.setattr(allocator_ev_fusion, "_ALLOCATOR_EV_BACKFILL_LOCK", asyncio.Lock())
    monkeypatch.delenv("OOF_MATERIALIZE_JOB_EXECUTION", raising=False)

    class FakeJobs:
        def __init__(self, job_name):
            self.job_name = job_name

        def run_job(self, env_overrides=None, reject_if_running=False):
            _tracked_sleep(sleep_sec, tracker)
            return SimpleNamespace(execution_id="exec-14", execution_name="exec/14")

    monkeypatch.setattr(cloud_run_jobs_client, "CloudRunJobsClient", FakeJobs)


@pytest.mark.asyncio
async def test_p2_14_allocator_ev_backfill_lag(monkeypatch):
    _setup_allocator_14(monkeypatch, LAG_SLEEP_SECONDS)
    req = allocator_ev_fusion.AllocatorEvFeatureSnapshotBackfillReq(
        start_date="2026-11-01", end_date="2026-12-01", durable=True, dry_run=False
    )
    res, max_gap = await _measure_loop_lag(allocator_ev_fusion.backfill_allocator_ev_feature_snapshots_route(req))
    assert res["status"] == "spawned"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#14 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_14_allocator_ev_backfill_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_allocator_14(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = allocator_ev_fusion.AllocatorEvFeatureSnapshotBackfillReq(
        start_date="2026-11-01", end_date="2026-12-01", durable=True, dry_run=False
    )
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: allocator_ev_fusion.backfill_allocator_ev_feature_snapshots_route(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


# ── #15: routers/opb_arm_prior.py ───────────────────────────────────────────


def _setup_opb_15(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(opb_arm_prior, "_OPB_ARM_PRIOR_LOCK"):
        monkeypatch.setattr(opb_arm_prior, "_OPB_ARM_PRIOR_LOCK", asyncio.Lock())
    monkeypatch.setattr(opb_arm_prior.artifact_registry_d1, "query", lambda sql, params=None: [])

    def slow_load(**kwargs):
        _tracked_sleep(sleep_sec, tracker)
        return [], []

    monkeypatch.setattr(opb_arm_prior, "load_opb_counterfactual_inputs", slow_load)
    monkeypatch.setattr(
        opb_arm_prior,
        "build_opb_arm_prior_artifact",
        lambda rows, prices, **k: {
            "status": "validated",
            "artifact": {"expected_return_owner": k["expected_return_owner"], "trained_until": k["trained_until"]},
        },
    )
    monkeypatch.setattr(opb_arm_prior, "_seal_prior_before_publication", lambda art, preview=True: (art, None))


@pytest.mark.asyncio
async def test_p2_15_opb_arm_prior_refresh_lag(monkeypatch):
    _setup_opb_15(monkeypatch, LAG_SLEEP_SECONDS)
    req = opb_arm_prior.OpbArmPriorRefreshReq(end_date="2026-12-01", dry_run=True, reuse_registered=False)
    res, max_gap = await _measure_loop_lag(opb_arm_prior.refresh_opb_arm_prior(req))
    assert res["status"] == "preview"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#15 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_15_opb_arm_prior_refresh_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_opb_15(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = opb_arm_prior.OpbArmPriorRefreshReq(end_date="2026-12-01", dry_run=True, reuse_registered=False)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: opb_arm_prior.refresh_opb_arm_prior(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


# ── #16-#23: routers/backtest.py ────────────────────────────────────────────


def _setup_backtest_16(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(backtest, "_BACKTEST_BUNDLE_LOCK"):
        monkeypatch.setattr(backtest, "_BACKTEST_BUNDLE_LOCK", asyncio.Lock())
    monkeypatch.setattr(backtest, "preflight_weekly_backtest_source", lambda d: {"status": "ready"})

    class FakeJobs:
        def __init__(self, **kwargs):
            pass

        def run_job(self, env_overrides=None, reject_if_running=True):
            _tracked_sleep(sleep_sec, tracker)
            return SimpleNamespace(execution_id="exec-16", execution_name="exec/16")

    monkeypatch.setattr(cloud_run_jobs_client, "CloudRunJobsClient", FakeJobs)


@pytest.mark.asyncio
async def test_p2_16_backtest_research_bundle_run_lag(monkeypatch):
    _setup_backtest_16(monkeypatch, LAG_SLEEP_SECONDS)
    req = backtest.WeeklyBacktestResearchBundleRequest(
        run_date="2026-12-05", run_id="weekly-backtest-2026-12-05-1733356800000-abcdef12"
    )
    res, max_gap = await _measure_loop_lag(backtest.trigger_weekly_backtest_research_bundle(req))
    assert res["status"] == "triggered"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#16 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_16_backtest_research_bundle_run_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_backtest_16(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = backtest.WeeklyBacktestResearchBundleRequest(
        run_date="2026-12-05", run_id="weekly-backtest-2026-12-05-1733356800000-abcdef12"
    )
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: backtest.trigger_weekly_backtest_research_bundle(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


def _setup_backtest_17(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(backtest, "_BACKTEST_RUN_LOCK"):
        monkeypatch.setattr(backtest, "_BACKTEST_RUN_LOCK", asyncio.Lock())

    def slow_run(run_date=None):
        _tracked_sleep(sleep_sec, tracker)
        return {"status": "ok", "run_date": run_date}

    monkeypatch.setattr(backtest, "run_canonical_weekly_backtest", slow_run)


@pytest.mark.asyncio
async def test_p2_17_backtest_run_lag(monkeypatch):
    _setup_backtest_17(monkeypatch, LAG_SLEEP_SECONDS)
    res, max_gap = await _measure_loop_lag(backtest.trigger_backtest(run_date="2026-12-05"))
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#17 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_17_backtest_run_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_backtest_17(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: backtest.trigger_backtest(run_date="2026-12-05")))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


def _setup_backtest_18(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(backtest, "_BACKTEST_MONTE_CARLO_LOCK"):
        monkeypatch.setattr(backtest, "_BACKTEST_MONTE_CARLO_LOCK", asyncio.Lock())

    async def slow_mc(**kwargs):
        _tracked_sleep(sleep_sec, tracker)
        return {"status": "ok", "verdict": "PASS"}

    monkeypatch.setattr(backtest, "run_monte_carlo_mdd", slow_mc)


@pytest.mark.asyncio
async def test_p2_18_backtest_monte_carlo_lag(monkeypatch):
    _setup_backtest_18(monkeypatch, LAG_SLEEP_SECONDS)
    res, max_gap = await _measure_loop_lag(
        backtest.trigger_monte_carlo(
            n=1000, source="backtest", method="regime_block_bootstrap",
            block_size=None, expected_run_date=None, persist=False, evidence_scope="canonical_current",
        )
    )
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#18 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_18_backtest_monte_carlo_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_backtest_18(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: backtest.trigger_monte_carlo(
                n=1000, source="backtest", method="regime_block_bootstrap",
                block_size=None, expected_run_date=None, persist=False, evidence_scope="canonical_current",
            )))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


def _setup_backtest_19(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(backtest, "_BACKTEST_REPLAY_LOCK"):
        monkeypatch.setattr(backtest, "_BACKTEST_REPLAY_LOCK", asyncio.Lock())
    monkeypatch.setattr(backtest, "taiwan_today", lambda: "2026-12-01")
    monkeypatch.setattr(position_risk_owner, "with_formal_position_risk", lambda p, keep_existing=True: p)

    def slow_replay(**kwargs):
        _tracked_sleep(sleep_sec, tracker)
        return SimpleNamespace(
            mode="A", start_date="2026-11-01", end_date="2026-12-01",
            initial_capital=1_000_000, final_equity=1_010_000.0, total_return=0.01,
            cagr=0.1, sharpe=1.0, sortino=1.2, calmar=1.5, max_drawdown=0.05, max_dd_date="2026-11-15",
            total_trades=1, wins=1, losses=0, win_rate=1.0, profit_factor=2.0, expectancy=0.01,
            avg_holding_days=5.0, entry_attempts=1, entries_filled=1, fill_rate=1.0,
            skip_reasons={}, exit_distribution={}, per_regime={}, realism_warnings=[],
            absolute_confidence="low", sanity_flags=[], partition_returns=[], trades=[], equity_curve=[1_000_000],
        )

    monkeypatch.setattr(backtest, "replay_period_loading", slow_replay)
    monkeypatch.setattr(backtest, "backtest_metrics_to_dict", lambda m, **k: {"sharpe": 1.0})
    monkeypatch.setattr(backtest, "build_validation_packet", lambda **k: {"decision": "PASS"})
    monkeypatch.setattr(backtest, "explain_backtest_metrics", lambda b: {})
    monkeypatch.setattr(backtest, "build_strategy_replay_contract", lambda **k: {})
    monkeypatch.setattr(backtest, "build_strategy_lab_record", lambda **k: {})


@pytest.mark.asyncio
async def test_p2_19_backtest_replay_lag(monkeypatch):
    _setup_backtest_19(monkeypatch, LAG_SLEEP_SECONDS)
    req = backtest.ReplayRequest(start_date="2026-11-01", end_date="2026-12-01", params={"stopLoss": 0.05})
    res, max_gap = await _measure_loop_lag(backtest.trigger_replay(req))
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#19 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_19_backtest_replay_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_backtest_19(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = backtest.ReplayRequest(start_date="2026-11-01", end_date="2026-12-01", params={"stopLoss": 0.05})
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: backtest.trigger_replay(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


@pytest.mark.asyncio
async def test_p2_20_backtest_diagnose_lag(monkeypatch):
    def slow_load(**kwargs):
        time.sleep(LAG_SLEEP_SECONDS)
        return object(), {"source": "stub"}

    monkeypatch.setattr(backtest.BacktestDataset, "load_for_research", staticmethod(slow_load))
    monkeypatch.setattr(backtest.ScreenerParams, "from_trading_config", staticmethod(lambda p: object()))
    monkeypatch.setattr(backtest.RankingParams, "from_trading_config", staticmethod(lambda p: object()))
    monkeypatch.setattr(backtest, "diagnose_replay_for_date", lambda **k: {"funnel": {}})

    req = backtest.DiagnoseRequest(date="2026-12-01", params={"k": 1})
    res, max_gap = await _measure_loop_lag(backtest.trigger_diagnose(req))
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#20 blocked loop: max_gap={max_gap:.3f}s"


def _setup_backtest_21(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(backtest, "_BACKTEST_PBO_LOCK"):
        monkeypatch.setattr(backtest, "_BACKTEST_PBO_LOCK", asyncio.Lock())

    async def slow_pbo(**kwargs):
        _tracked_sleep(sleep_sec, tracker)
        return {"status": "ok", "pbo": 0.1}

    monkeypatch.setattr(backtest, "run_pbo_analysis", slow_pbo)


@pytest.mark.asyncio
async def test_p2_21_backtest_pbo_lag(monkeypatch):
    _setup_backtest_21(monkeypatch, LAG_SLEEP_SECONDS)
    res, max_gap = await _measure_loop_lag(
        backtest.trigger_pbo(
            partitions=10, source="backtest", expected_run_date=None,
            persist=False, evidence_scope="canonical_current",
        )
    )
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#21 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_21_backtest_pbo_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_backtest_21(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: backtest.trigger_pbo(
                partitions=10, source="backtest", expected_run_date=None,
                persist=False, evidence_scope="canonical_current",
            )))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


@pytest.mark.asyncio
async def test_p2_22_backtest_promotion_gate_lag(monkeypatch):
    def slow_gate(**kwargs):
        time.sleep(LAG_SLEEP_SECONDS)
        return {"decision": "PASS"}

    monkeypatch.setattr(backtest, "evaluate_latest_promotion_gate", slow_gate)
    res, max_gap = await _measure_loop_lag(backtest.get_promotion_gate(source="backtest", pbo_source=None))
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#22 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_23_backtest_alpha_promotion_gate_lag(monkeypatch):
    def slow_gate(*args, **kwargs):
        time.sleep(LAG_SLEEP_SECONDS)
        return {"decision": "PASS"}

    monkeypatch.setattr(backtest, "evaluate_alpha_policy_evidence_gate", slow_gate)
    req = backtest.AlphaPromotionGateRequest(candidate={"id": "c1"}, evidence={"ok": True})
    res, max_gap = await _measure_loop_lag(backtest.post_alpha_promotion_gate(req))
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#23 blocked loop: max_gap={max_gap:.3f}s"


# ── #24-#28: routers/config_pool.py ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_p2_24_config_pool_alpha_quality_lag(monkeypatch):
    async def fake_fetch(path, **k):
        return {}

    def slow_load(limit=1000):
        time.sleep(LAG_SLEEP_SECONDS)
        return []

    monkeypatch.setattr(config_pool, "fetch_worker_admin", fake_fetch)
    monkeypatch.setattr(
        config_pool,
        "resolve_alpha_quality_inputs",
        lambda cfg, **k: {
            "limit": 100, "min_samples": 10, "min_bucket_samples": 5,
            "return_pct_per_r": 0.02, "direction_correct_fallback_r": 0.0, "query_overrides": {},
        },
    )
    monkeypatch.setattr(config_pool, "load_alpha_outcome_rows", slow_load)
    monkeypatch.setattr(config_pool, "evaluate_alpha_quality", lambda rows, **k: {"status": "ok"})

    res, max_gap = await _measure_loop_lag(
        config_pool.alpha_quality_report(limit=100, min_samples=10, min_bucket_samples=5)
    )
    assert res["source"] == "alpha_quality"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#24 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_25_config_pool_market_structure_validation_lag(monkeypatch):
    def slow_load(limit=1000):
        time.sleep(LAG_SLEEP_SECONDS)
        return []

    monkeypatch.setattr(config_pool, "load_market_structure_rows", slow_load)
    monkeypatch.setattr(config_pool, "validate_market_structure", lambda rows, **k: {"status": "ok"})

    res, max_gap = await _measure_loop_lag(config_pool.market_structure_validation_report(limit=100, min_samples=30))
    assert res["source"] == "market_structure_validation"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#25 blocked loop: max_gap={max_gap:.3f}s"


def _setup_config_pool_26(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(config_pool, "_CONFIG_POOL_ALPHA_CHALLENGER_LOCK"):
        monkeypatch.setattr(config_pool, "_CONFIG_POOL_ALPHA_CHALLENGER_LOCK", asyncio.Lock())

    async def fake_fetch(path, **k):
        return {"source": "alpha_framework"}

    def slow_eval(sandbox, evidence):
        _tracked_sleep(sleep_sec, tracker)
        return {"decision": "PASS", "passed": True}

    monkeypatch.setattr(config_pool, "fetch_worker_admin", fake_fetch)
    monkeypatch.setattr(config_pool, "evaluate_alpha_policy_evidence_gate", slow_eval)


@pytest.mark.asyncio
async def test_p2_26_config_pool_alpha_challenger_lag(monkeypatch):
    _setup_config_pool_26(monkeypatch, LAG_SLEEP_SECONDS)
    req = config_pool.AlphaChallengerRequest(sandbox_id="sb-1", apply=False, generate_evidence=False)
    res, max_gap = await _measure_loop_lag(config_pool.alpha_challenger_gate(req))
    assert res["status"] == "dry_run"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#26 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_26_config_pool_alpha_challenger_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_config_pool_26(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = config_pool.AlphaChallengerRequest(sandbox_id="sb-1", apply=False, generate_evidence=False)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: config_pool.alpha_challenger_gate(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


def _setup_config_pool_27(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(config_pool, "_CONFIG_POOL_VALIDATION_CHAIN_LOCK"):
        monkeypatch.setattr(config_pool, "_CONFIG_POOL_VALIDATION_CHAIN_LOCK", asyncio.Lock())

    async def fake_fetch(path, **k):
        return {}

    def slow_rows(ids, limit):
        _tracked_sleep(sleep_sec, tracker)
        return []

    monkeypatch.setattr(config_pool, "fetch_worker_admin", fake_fetch)
    monkeypatch.setattr(config_pool, "_load_parameter_candidate_rows", slow_rows)


@pytest.mark.asyncio
async def test_p2_27_config_pool_validation_chain_lag(monkeypatch):
    _setup_config_pool_27(monkeypatch, LAG_SLEEP_SECONDS)
    req = config_pool.ParameterCandidateValidationChainRequest(persist=False)
    res, max_gap = await _measure_loop_lag(config_pool.parameter_candidates_validation_chain(req))
    assert res["status"] == "NO_CANDIDATE"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#27 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_27_config_pool_validation_chain_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_config_pool_27(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = config_pool.ParameterCandidateValidationChainRequest(persist=False)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: config_pool.parameter_candidates_validation_chain(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


def _setup_config_pool_28(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(config_pool, "_CONFIG_POOL_WEEKLY_EVAL_LOCK"):
        monkeypatch.setattr(config_pool, "_CONFIG_POOL_WEEKLY_EVAL_LOCK", asyncio.Lock())

    async def fake_fetch(path, **k):
        if "challenger?full=1" in path:
            return {
                "challenger": {
                    "config": {"k": 2},
                    "hash": "ch-hash",
                    "shadow_since": "2026-11-01T00:00:00Z",
                }
            }
        if "challenger/state" in path:
            return {"success": True, "state": {}}
        return {"k": 1}

    def slow_load(**kwargs):
        _tracked_sleep(sleep_sec, tracker)
        return SimpleNamespace(trading_days=["2026-12-01"]), {"source": "stub"}

    monkeypatch.setattr(config_pool, "fetch_worker_admin", fake_fetch)
    monkeypatch.setattr(backtest_engine.BacktestDataset, "load_for_research", staticmethod(slow_load))
    monkeypatch.setattr(position_risk_owner, "load_formal_position_risk", lambda: {})
    monkeypatch.setattr(position_risk_owner, "with_formal_position_risk", lambda cfg, formal=None: cfg)
    monkeypatch.setattr(backtest_engine, "replay_period", lambda **k: SimpleNamespace(
        sharpe=1.0, win_rate=0.55, max_drawdown=0.05, total_return=0.02, total_trades=10,
        profit_factor=1.5, equity_curve=[1_000_000],
    ))
    monkeypatch.setattr(config_pool, "_perf_summary", lambda m: {"sharpe": 1.0, "win_rate": 0.55, "max_drawdown": 0.05})
    monkeypatch.setattr(
        config_pool.ConfigPoolPolicy,
        "from_config",
        staticmethod(lambda c: SimpleNamespace(
            evaluate=lambda a, b, days: {"status": "ok", "action": "keep", "reason": "ok"},
            to_dict=lambda: {"policy_version": "v1"},
        )),
    )


@pytest.mark.asyncio
async def test_p2_28_config_pool_weekly_eval_lag(monkeypatch):
    _setup_config_pool_28(monkeypatch, LAG_SLEEP_SECONDS)
    req = config_pool.WeeklyEvalRequest(end_date="2026-12-01", apply=False)
    res, max_gap = await _measure_loop_lag(config_pool.weekly_eval(req, apply_query=None, lookback_query=None))
    assert res["status"] == "dry_run"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#28 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_28_config_pool_weekly_eval_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_config_pool_28(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = config_pool.WeeklyEvalRequest(end_date="2026-12-01", apply=False)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: config_pool.weekly_eval(req, apply_query=None, lookback_query=None)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


# ── #29-#35: routers/walk_forward.py ────────────────────────────────────────


@pytest.mark.asyncio
async def test_p2_29_walk_forward_dry_run_lag(monkeypatch):
    win = SimpleNamespace(window_id=1, train_start="2026-01-01", train_end="2026-06-01", test_start="2026-06-02", test_end="2026-07-01")

    def slow_cal(req):
        time.sleep(LAG_SLEEP_SECONDS)
        return ["2026-01-01"] * 120, {"source": "stub"}, [win]

    monkeypatch.setattr(walk_forward, "_walk_forward_calendar_and_windows", slow_cal)
    monkeypatch.setattr(walk_forward, "_load_resume_plan", lambda *a, **k: {"new_window_ids": [1]})

    req = walk_forward.WalkForwardRequest(start_date="2026-01-01", end_date="2026-07-01")
    res, max_gap = await _measure_loop_lag(walk_forward.walk_forward_dry_run(req))
    assert res["dry_run"] is True
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#29 blocked loop: max_gap={max_gap:.3f}s"


def _setup_walk_forward_30(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(walk_forward, "_WALK_FORWARD_RUN_LOCK"):
        monkeypatch.setattr(walk_forward, "_WALK_FORWARD_RUN_LOCK", asyncio.Lock())
    win = SimpleNamespace(window_id=1, train_start="2026-01-01", train_end="2026-06-01", test_start="2026-06-02", test_end="2026-07-01")

    def slow_bucket():
        _tracked_sleep(sleep_sec, tracker)
        return object()

    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", slow_bucket)
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda *a, **k: None)
    monkeypatch.setattr(training_source_preflight, "sealed_batch_counts", lambda *a, **k: (10, 10))
    monkeypatch.setattr(walk_forward, "_walk_forward_calendar_and_windows", lambda req: (["2026-01-01"] * 120, {"source": "stub"}, [win]))
    monkeypatch.setattr(walk_forward, "_load_resume_plan", lambda *a, **k: {"new_window_ids": [1]})

    from services import hmm_market_inputs
    monkeypatch.setattr(hmm_market_inputs, "load_hmm_window_envs", lambda w, out: None)

    async def fake_spawn(payload):
        return SimpleNamespace(object_id="fc-30")

    monkeypatch.setattr(modal_client, "spawn_walk_forward_orchestrator", fake_spawn)


@pytest.mark.asyncio
async def test_p2_30_walk_forward_run_lag(monkeypatch):
    _setup_walk_forward_30(monkeypatch, LAG_SLEEP_SECONDS)
    req = walk_forward.WalkForwardRequest(start_date="2026-01-01", end_date="2026-07-01", confirm=True)
    res, max_gap = await _measure_loop_lag(walk_forward.walk_forward_run(req))
    assert res["status"] == "spawned"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#30 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_30_walk_forward_run_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_walk_forward_30(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = walk_forward.WalkForwardRequest(start_date="2026-01-01", end_date="2026-07-01", confirm=True)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: walk_forward.walk_forward_run(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


@pytest.mark.asyncio
async def test_p2_31_materialize_walk_forward_oof_lag(monkeypatch):
    def slow_cfg():
        time.sleep(LAG_SLEEP_SECONDS)
        return SimpleNamespace(config={"l4Distribution": {"mode": "r33"}})

    from services import l4_oof_lifecycle, paper_strategy_mode

    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", slow_cfg)
    monkeypatch.setattr(paper_strategy_mode, "r33_native_refresh_skip", lambda *a, **k: {"status": "skipped_r33"})

    req = walk_forward.OofMaterializeRequest(cohort_id="c-31", knowledge_cutoff_date="2026-12-01", dry_run=True)
    res, max_gap = await _measure_loop_lag(walk_forward.materialize_walk_forward_oof(req))
    assert res["status"] == "skipped_r33"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#31 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_32_r33_readiness_lag(monkeypatch):
    def slow_bucket():
        time.sleep(LAG_SLEEP_SECONDS)
        return object()

    async def fake_readiness(end_date=None, bucket=None):
        return {"status": "pass", "checks": []}

    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", slow_bucket)
    monkeypatch.setattr(r33_readiness, "run_r33_readiness", fake_readiness)

    req = walk_forward.R33ReadinessRequest(end_date="2026-12-01")
    res, max_gap = await _measure_loop_lag(walk_forward.r33_readiness(req))
    assert res["status"] == "pass"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#32 blocked loop: max_gap={max_gap:.3f}s"


def _setup_walk_forward_33(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(walk_forward, "_OOF_RETENTION_ARCHIVE_LOCK"):
        monkeypatch.setattr(walk_forward, "_OOF_RETENTION_ARCHIVE_LOCK", asyncio.Lock())

    def slow_preflight(cid):
        _tracked_sleep(sleep_sec, tracker)
        return {"cohort_id": cid, "eligible": True}

    monkeypatch.setattr(oof_hot_archive, "load_oof_archive_preflight", slow_preflight)


@pytest.mark.asyncio
async def test_p2_33_archive_walk_forward_oof_lag(monkeypatch):
    _setup_walk_forward_33(monkeypatch, LAG_SLEEP_SECONDS)
    req = walk_forward.OofRetentionArchiveRequest(cohort_ids=["c-33"], confirm=False)
    res, max_gap = await _measure_loop_lag(walk_forward.archive_walk_forward_oof(req))
    assert res["status"] == "dry_run"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#33 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_33_archive_walk_forward_oof_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_walk_forward_33(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = walk_forward.OofRetentionArchiveRequest(cohort_ids=["c-33"], confirm=False)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: walk_forward.archive_walk_forward_oof(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


@pytest.mark.asyncio
async def test_p2_34_walk_forward_analyze_lag(monkeypatch):
    manifest = {
        "start_date": "2026-01-01", "end_date": "2026-06-01",
        "train_window_days": 60, "test_window_days": 30,
        "windows": [], "aggregate": {},
    }
    bucket = _make_fake_bucket(
        {"walk_forward/oof_cohorts/active8-oof-2026-01-01-2026-06-01/manifest.json": json.dumps(manifest)},
        sleep_sec=LAG_SLEEP_SECONDS,
    )
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(walk_forward_retrain, "load_current_universal_ic", lambda: {})
    monkeypatch.setattr(walk_forward_retrain, "build_report", lambda run, **k: "# report")

    req = walk_forward.AnalyzeRequest(start_date="2026-01-01", end_date="2026-06-01")
    res, max_gap = await _measure_loop_lag(walk_forward.walk_forward_analyze(req))
    assert res.body == b"# report"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#34 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_35_walk_forward_report_lag(monkeypatch):
    bucket = _make_fake_bucket(
        {"walk_forward/oof_cohorts/active8-oof-2026-01-01-2026-06-01/manifest.json": json.dumps({"ok": True})},
        sleep_sec=LAG_SLEEP_SECONDS,
    )
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)

    res, max_gap = await _measure_loop_lag(walk_forward.walk_forward_report("2026-01-01", "2026-06-01"))
    assert res["ok"] is True
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#35 blocked loop: max_gap={max_gap:.3f}s"


# ── #36, #37, #38: routers/finlab.py ────────────────────────────────────────


def _setup_finlab_36(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(finlab, "_FINLAB_EXECUTION_SMOKE_LOCK"):
        monkeypatch.setattr(finlab, "_FINLAB_EXECUTION_SMOKE_LOCK", asyncio.Lock())

    def slow_smoke(**kwargs):
        _tracked_sleep(sleep_sec, tracker)
        return {"status": "ok"}

    monkeypatch.setattr(finlab, "run_finlab_execution_smoke", slow_smoke)


@pytest.mark.asyncio
async def test_p2_36_finlab_execution_smoke_lag(monkeypatch):
    _setup_finlab_36(monkeypatch, LAG_SLEEP_SECONDS)
    req = finlab.FinLabExecutionSmokeRequest()
    res, max_gap = await _measure_loop_lag(finlab.run_finlab_execution_smoke_route(req))
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#36 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_36_finlab_execution_smoke_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_finlab_36(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = finlab.FinLabExecutionSmokeRequest()
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: finlab.run_finlab_execution_smoke_route(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


@pytest.mark.asyncio
async def test_p2_37_finlab_execution_preview_lag(monkeypatch):
    def slow_preview(**kwargs):
        time.sleep(LAG_SLEEP_SECONDS)
        return {"status": "blocked"}

    monkeypatch.setattr(finlab, "run_finlab_execution_preview", slow_preview)
    req = finlab.FinLabExecutionPreviewRequest()
    res, max_gap = await _measure_loop_lag(finlab.run_finlab_execution_preview_route(req))
    assert res["status"] == "blocked"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#37 blocked loop: max_gap={max_gap:.3f}s"


def _setup_finlab_38(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(finlab, "_FINLAB_LIVE_SUBMIT_LOCK"):
        monkeypatch.setattr(finlab, "_FINLAB_LIVE_SUBMIT_LOCK", asyncio.Lock())

    def slow_submit(**kwargs):
        _tracked_sleep(sleep_sec, tracker)
        return {"status": "blocked"}

    monkeypatch.setattr(finlab, "run_finlab_live_submit", slow_submit)


@pytest.mark.asyncio
async def test_p2_38_finlab_live_submit_lag(monkeypatch):
    _setup_finlab_38(monkeypatch, LAG_SLEEP_SECONDS)
    req = finlab.FinLabLiveSubmitRequest()
    res, max_gap = await _measure_loop_lag(finlab.run_finlab_live_submit_route(req, x_execution_signature=None))
    assert res["status"] == "blocked"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#38 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_38_finlab_live_submit_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_finlab_38(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = finlab.FinLabLiveSubmitRequest()
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: finlab.run_finlab_live_submit_route(req, x_execution_signature=None)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


# ── #39: routers/s12_structure.py ───────────────────────────────────────────


def _setup_s12_39(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(s12_structure, "_S12_STRUCTURE_BATCH_LOCK"):
        monkeypatch.setattr(s12_structure, "_S12_STRUCTURE_BATCH_LOCK", asyncio.Lock())

    def slow_run_job(env_overrides=None):
        _tracked_sleep(sleep_sec, tracker)
        return SimpleNamespace(execution_id="exec-39", execution_name="exec/39")

    monkeypatch.setattr(s12_structure._jobs, "run_job", slow_run_job)


@pytest.mark.asyncio
async def test_p2_39_s12_structure_batch_run_lag(monkeypatch):
    _setup_s12_39(monkeypatch, LAG_SLEEP_SECONDS)
    req = s12_structure.S12StructureRunRequest(run_date="2026-12-01")
    res, max_gap = await _measure_loop_lag(s12_structure.trigger_s12_structure_batch(req))
    assert res["status"] == "triggered"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#39 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_39_s12_structure_batch_run_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_s12_39(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = s12_structure.S12StructureRunRequest(run_date="2026-12-01")
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: s12_structure.trigger_s12_structure_batch(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


# ── #40: routers/strategy_mining.py ─────────────────────────────────────────


def _setup_strategy_mining_40(monkeypatch, sleep_sec: float, tracker=None):
    if hasattr(strategy_mining, "_STRATEGY_MINING_RUN_LOCK"):
        monkeypatch.setattr(strategy_mining, "_STRATEGY_MINING_RUN_LOCK", asyncio.Lock())
    monkeypatch.setenv("STRATEGY_MINING_EXECUTION_ENABLED", "1")
    monkeypatch.setenv("STRATEGY_MINING_BACKEND", "cloud_run")
    monkeypatch.setattr(strategy_mining, "_preflight_packet", lambda req: {"status": "preflight_ready"})

    class FakeJobs:
        def run_job(self, env_overrides=None):
            _tracked_sleep(sleep_sec, tracker)
            return SimpleNamespace(execution_id="exec-40", execution_name="exec/40")

    monkeypatch.setattr(strategy_mining, "_strategy_mining_job_client", lambda: FakeJobs())


@pytest.mark.asyncio
async def test_p2_40_strategy_mining_run_lag(monkeypatch):
    _setup_strategy_mining_40(monkeypatch, LAG_SLEEP_SECONDS)
    req = strategy_mining.MonthlyPymooRunReq(dry_run=False)
    res, max_gap = await _measure_loop_lag(strategy_mining.run_monthly_pymoo_strategy_mining(req))
    assert res["status"] == "triggered"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#40 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_40_strategy_mining_run_lock_serializes(monkeypatch):
    tracker = _new_tracker()
    _setup_strategy_mining_40(monkeypatch, LOCK_SLEEP_SECONDS, tracker)
    req = strategy_mining.MonthlyPymooRunReq(dry_run=False)
    _, max_gap = await _measure_loop_lag(_gather_lazy(lambda: strategy_mining.run_monthly_pymoo_strategy_mining(req)))
    assert tracker["calls"] == 3
    assert tracker["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


# ── #41, #42: routers/research_benchmark.py ─────────────────────────────────


@pytest.mark.asyncio
async def test_p2_41_research_benchmark_dry_run_lag(monkeypatch):
    def slow_build(**kwargs):
        time.sleep(LAG_SLEEP_SECONDS)
        return {"status": "ok"}

    monkeypatch.setattr(research_benchmark, "build_model_family_benchmark_report", slow_build)
    req = research_benchmark.ResearchModelBenchmarkRequest(experiment_id="e1", candidate_id="c1", dry_run=True)
    res, max_gap = await _measure_loop_lag(research_benchmark.research_model_benchmark_dry_run(req))
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#41 blocked loop: max_gap={max_gap:.3f}s"


@pytest.mark.asyncio
async def test_p2_42_research_benchmark_run_lag(monkeypatch):
    async def fake_modal(payload):
        return {"folds": []}

    def slow_build(**kwargs):
        time.sleep(LAG_SLEEP_SECONDS)
        return {"status": "ok"}

    monkeypatch.setattr(modal_client, "research_model_benchmark", fake_modal)
    monkeypatch.setattr(research_benchmark, "build_model_family_benchmark_report", slow_build)
    req = research_benchmark.ResearchModelBenchmarkRequest(experiment_id="e1", candidate_id="c1", confirm=True)
    res, max_gap = await _measure_loop_lag(research_benchmark.research_model_benchmark_run(req))
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#42 blocked loop: max_gap={max_gap:.3f}s"


# ── #43: routers/strategy_similarity.py ─────────────────────────────────────


@pytest.mark.asyncio
async def test_p2_43_strategy_similarity_hdbscan_lag(monkeypatch):
    def slow_audit(*args, **kwargs):
        time.sleep(LAG_SLEEP_SECONDS)
        return {"status": "ok", "clusters": []}

    monkeypatch.setattr(strategy_similarity.similarity_evidence, "hdbscan_research_audit", slow_audit)
    res, max_gap = await _measure_loop_lag(
        strategy_similarity.build_hdbscan_research_audit({"feature_matrix": [[1.0]], "labels": ["a"]})
    )
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#43 blocked loop: max_gap={max_gap:.3f}s"


# ── #44: routers/meta_learning.py ───────────────────────────────────────────


@pytest.mark.asyncio
async def test_p2_44_meta_learning_neural_shadow_train_lag(monkeypatch):
    orig_fit = meta_learning._fit_arm_models

    def slow_fit(*args, **kwargs):
        time.sleep(LAG_SLEEP_SECONDS)
        return orig_fit(*args, **kwargs)

    monkeypatch.setattr(meta_learning, "_fit_arm_models", slow_fit)
    req = meta_learning.NeuralShadowTrainRequest(
        policy_id="NeuralUCB",
        business_date="2026-12-01",
        contexts=[[0.1, 0.2], [0.3, 0.4]],
        arms=[0, 1],
        rewards=[0.01, 0.02],
        arm_names=["a", "b"],
    )
    res, max_gap = await _measure_loop_lag(meta_learning.train_neural_shadow(req))
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#44 blocked loop: max_gap={max_gap:.3f}s"


# ── #45: routers/verify.py ──────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_p2_45_verify_dry_run_lag(monkeypatch):
    def slow_workset(**kwargs):
        time.sleep(LAG_SLEEP_SECONDS)
        return {"rows": [], "pages": 1, "exhausted": True, "truncated": False}

    monkeypatch.setattr(verify.verify_service, "load_pending_prediction_workset", slow_workset)
    monkeypatch.setattr(verify.verify_service, "prepare_verification_updates", lambda rows: {"verify_updates": [], "errors": []})
    monkeypatch.setattr(verify.verify_service, "summarize_verification_updates", lambda n, u: {"pending": n, "verified": 0})

    res, max_gap = await _measure_loop_lag(verify.post_verify_dry_run(verify.VerifyRunRequest()))
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#45 blocked loop: max_gap={max_gap:.3f}s"


# ── #46: routers/paper_challenger.py ────────────────────────────────────────


@pytest.mark.asyncio
async def test_p2_46_paper_challenger_postmarket_report_lag(monkeypatch):
    def slow_report(**kwargs):
        time.sleep(LAG_SLEEP_SECONDS)
        return {"status": "ok"}

    monkeypatch.setattr(paper_challenger, "build_paper_challenger_postmarket_report", slow_report)
    res, max_gap = await _measure_loop_lag(
        paper_challenger.build_postmarket_report(paper_challenger.PaperChallengerPostmarketRequest())
    )
    assert res["status"] == "ok"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#46 blocked loop: max_gap={max_gap:.3f}s"


# ── #47: routers/sector_flow.py ─────────────────────────────────────────────


@pytest.mark.asyncio
async def test_p2_47_sector_flow_lag(monkeypatch):
    async def fake_twse_t86(client, d):
        return [{"stock_id": "2330", "net": 100}]

    async def fake_empty_list(client, d):
        return []

    async def fake_empty_dict(client, d):
        return {}

    def slow_agg(chips, prices, sector_of):
        time.sleep(LAG_SLEEP_SECONDS)
        return [], 0

    monkeypatch.setattr(sector_flow, "fetch_twse_t86", fake_twse_t86)
    monkeypatch.setattr(sector_flow, "fetch_tpex_chips", fake_empty_list)
    monkeypatch.setattr(sector_flow, "fetch_twse_prices", fake_empty_dict)
    monkeypatch.setattr(sector_flow, "fetch_tpex_prices", fake_empty_dict)
    monkeypatch.setattr(sector_flow, "fetch_sector_mapping", fake_empty_dict)
    monkeypatch.setattr(sector_flow, "aggregate_sector_flow", slow_agg)

    res, max_gap = await _measure_loop_lag(sector_flow.compute_sector_flow(sector_flow.SectorFlowRequest(date="2026-12-01")))
    assert res.date == "2026-12-01"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"#47 blocked loop: max_gap={max_gap:.3f}s"
