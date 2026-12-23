"""Card #621 Stage 3 (Acceptance #4): verify all 5 newly offloaded
`asyncio.to_thread(...)` call sites in Job paths run off the event loop thread
and propagate exceptions outward faithfully.
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, contextmanager
import threading

import pytest


def test_node_write_d1_r33_probability_table_propagates_exception(monkeypatch):
    import graphs.daily_pipeline_v2 as graph

    loop_tid = threading.get_ident()
    seen_tids: list[int] = []

    def boom(_state):
        seen_tids.append(threading.get_ident())
        raise RuntimeError("r33_prob_table_boom")

    monkeypatch.setattr(graph, "_assert_pipeline_canonical_window", lambda *_a, **_kw: None)
    monkeypatch.setattr(graph, "prune_predictions_outside_universe", lambda *_a, **_kw: 0)
    monkeypatch.setattr(graph, "_load_r33_probability_table", boom)

    state = {
        "run_date": "2026-12-22",
        "active_stocks": [{"symbol": "2330", "id": 1}],
        "screener_recs": [{"symbol": "2330"}],
        "predictions": {"2330": {"ensemble_v2": {"signal": "BUY"}}},
    }

    with pytest.raises(RuntimeError, match="r33_prob_table_boom"):
        asyncio.run(graph.node_write_d1(state))

    assert len(seen_tids) == 1
    assert seen_tids[0] != loop_tid


def test_continue_pipeline_after_l2_write_state_propagates_exception(monkeypatch):
    import graphs.daily_pipeline_v2 as graph
    from services import pipeline_input_events, pipeline_progress

    loop_tid = threading.get_ident()
    seen_tids: list[int] = []

    @asynccontextmanager
    async def noop_phase(*_a, **_kw):
        yield

    @contextmanager
    def noop_input_context(*_a, **_kw):
        yield

    async def fake_build_payload(_state, **_kw):
        return {"state_gcs_uri": ""}

    def boom(_state):
        seen_tids.append(threading.get_ident())
        raise RuntimeError("write_async_state_boom")

    monkeypatch.setattr(graph, "assert_canonical_window_open", lambda *_a, **_kw: None)
    monkeypatch.setattr(graph, "_seal_l2_inputs_sync", lambda _s: ("gs://b/orig", "gs://b/ckpt"))
    monkeypatch.setattr(graph, "_build_pipeline_modal_prediction_payload", fake_build_payload)
    monkeypatch.setattr(graph, "_write_pipeline_async_state_artifact", boom)
    monkeypatch.setattr(pipeline_progress, "phase", noop_phase)
    monkeypatch.setattr(pipeline_input_events, "input_context", noop_input_context)

    state = {"run_date": "2026-12-22", "producer_run_id": "run-1", "errors": [], "metrics": {}}

    with pytest.raises(RuntimeError, match="write_async_state_boom"):
        asyncio.run(graph._continue_pipeline_after_l2(state))

    assert len(seen_tids) == 1
    assert seen_tids[0] != loop_tid


def test_modal_prediction_callback_read_state_propagates_exception(monkeypatch):
    import graphs.daily_pipeline_v2 as graph

    loop_tid = threading.get_ident()
    seen_tids: list[int] = []

    def boom(_uri):
        seen_tids.append(threading.get_ident())
        raise RuntimeError("read_async_state_boom")

    monkeypatch.setattr(graph, "_read_pipeline_async_state_artifact", boom)

    callback_payload = {
        "state_gcs_uri": "gs://bucket/pipeline-v2/2026-12-22/run-1/partial_state.json.gz",
        "result": {},
    }

    with pytest.raises(RuntimeError, match="read_async_state_boom"):
        asyncio.run(graph.run_pipeline_v2_from_modal_prediction_callback(callback_payload))

    assert len(seen_tids) == 1
    assert seen_tids[0] != loop_tid


def test_execute_account_lifecycle_daily_nav_propagates_exception(monkeypatch):
    import oof_materialize_job_main as job
    from services import single_b_daily_closure

    loop_tid = threading.get_ident()
    seen_tids: list[int] = []

    def boom(**_kw):
        seen_tids.append(threading.get_ident())
        raise RuntimeError("daily_nav_boom")

    monkeypatch.setattr(single_b_daily_closure, "single_b_daily_closure", lambda *_a, **_kw: None)
    monkeypatch.setattr(job, "_execute_daily_nav", boom)

    with pytest.raises(RuntimeError, match="daily_nav_boom"):
        asyncio.run(
            job._execute_account_lifecycle(
                cadence="daily",
                end_date="2026-12-22",
                promote=False,
                dispatch_full_fit=False,
                expected_cohort_id=None,
                continuation_attempt=0,
                continuation_only=False,
                _daily_config={},
            )
        )

    assert len(seen_tids) == 1
    assert seen_tids[0] != loop_tid


def test_pipeline_job_premarket_input_read_propagates_exception(monkeypatch):
    import pipeline_job_main as job
    from graphs import daily_pipeline_v2
    from routers import pipeline as pipeline_router
    from services import allocator_contract_guard, pipeline_progress, premarket_pipeline

    loop_tid = threading.get_ident()
    seen_tids: list[int] = []
    payloads: list[dict] = []

    class BoomBlob:
        def download_as_bytes(self) -> bytes:
            seen_tids.append(threading.get_ident())
            raise RuntimeError("premarket_blob_read_boom")

    class BoomBucket:
        name = "local-fixture"

        def blob(self, _path: str):
            return BoomBlob()

    monkeypatch.setattr(premarket_pipeline, "bucket", lambda client=None: BoomBucket())

    # 1. Direct offloaded helper propagates the GCS read exception faithfully.
    with pytest.raises(RuntimeError, match="premarket_blob_read_boom"):
        asyncio.run(
            asyncio.to_thread(
                job._read_premarket_redispatch_decision,
                "gs://local-fixture/p/morning-input.json",
            )
        )
    assert len(seen_tids) == 1
    assert seen_tids[0] != loop_tid

    # 2. Through _run()'s fail-closed handler, the propagated exception sets
    # premarket_redispatchable=False and records the exact exception detail.
    seen_tids.clear()

    async def fake_callback_worker(payload: dict, **_kw):
        payloads.append(payload)

    async def fake_report(*_a, **_kw):
        return None

    async def fail_premarket(_uri):
        raise RuntimeError("premarket_phase_failed")

    for key in (
        "PIPELINE_RUN_DATE",
        "PIPELINE_PARENT_RUN_ID",
        "PIPELINE_PREMARKET_RESUME_MODE",
        "PIPELINE_PREMARKET_INPUT_GCS_URI",
        "PIPELINE_PREMARKET_COMPLETED_ONLY",
        "PIPELINE_MODAL_CONTINUATION_MODE",
        "PIPELINE_SNAPSHOT_RECOVERY_MODE",
        "PIPELINE_INPUT_CONTINUATION_MODE",
        "PIPELINE_SAVED_L2_RESUME_MODE",
        "PIPELINE_SAVED_PRE_L2_RESUME_MODE",
        "PIPELINE_MODAL_PREDICTION_CALLBACK_ENABLED",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("PIPELINE_RUN_DATE", "2026-12-22")
    monkeypatch.setenv("PIPELINE_PARENT_RUN_ID", "pipeline-dispatch:2026-12-22:run1")
    monkeypatch.setenv("PIPELINE_PREMARKET_RESUME_MODE", "1")
    monkeypatch.setenv("PIPELINE_PREMARKET_INPUT_GCS_URI", "gs://local-fixture/p/morning-input.json")

    monkeypatch.setattr(job, "_callback_worker", fake_callback_worker)
    monkeypatch.setattr(pipeline_router, "_callback_worker", fake_callback_worker)
    monkeypatch.setattr(allocator_contract_guard, "assert_allocator_contract_run_date", lambda *_a, **_kw: None)
    monkeypatch.setattr(pipeline_progress, "report", fake_report)
    monkeypatch.setattr(daily_pipeline_v2, "run_pipeline_v2_from_premarket", fail_premarket)

    exit_code = asyncio.run(job._run())
    assert exit_code == 1
    assert len(seen_tids) == 1
    assert seen_tids[0] != loop_tid
    overall = [p for p in payloads if p["task"] == "pipeline"][0]
    assert overall["premarket_redispatchable"] is False
    assert "RuntimeError: premarket_blob_read_boom" in overall["premarket_redispatch_reason"]
