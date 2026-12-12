import asyncio
import pytest
import sys
import types
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

try:
    import google.cloud as google_cloud
except ImportError:
    google_cloud = sys.modules.setdefault("google.cloud", types.ModuleType("google.cloud"))
# Stub only when the SDK is absent: an installed run_v2 must not be shadowed for
# modules collected later in the same xdist worker (test_pipeline_execution_status).
try:
    from google.cloud import run_v2  # noqa: F401
except ImportError:
    run_v2_stub = types.SimpleNamespace(JobsClient=object, ExecutionsClient=object)
    setattr(google_cloud, "run_v2", run_v2_stub)
    sys.modules.setdefault("google.cloud.run_v2", run_v2_stub)

from routers import pipeline


def test_pipeline_subtask_callbacks_include_run_date(monkeypatch):
    payloads = []

    async def fake_callback_worker(payload, client=None):
        payloads.append(payload)

    monkeypatch.setattr(pipeline, "_callback_worker", fake_callback_worker)

    asyncio.run(
        pipeline._emit_subtask_callbacks(
            "pipeline-v2-test",
            {"metrics": {"predictions_written": 10, "prediction_symbols": 3, "prediction_seed_symbols": 3, "prediction_symbol_closure_passed": True, "prediction_output_models": 8, "incomplete_active_model_symbols": 1, "recommendations_updated": 2, "sell_marked_non_buy": 1, "recommendation_seed_rows": 3}},
            "success",
            None,
            1234,
            run_date="2026-05-04",
        )
    )

    assert {payload["task"] for payload in payloads} == {"ml-predict", "recommendation"}
    assert all(payload["run_date"] == "2026-05-04" for payload in payloads)
    ml_payload = [p for p in payloads if p["task"] == "ml-predict"][0]
    assert ml_payload["status"] == "error"
    assert ml_payload["summary"] == "run_id=pipeline-v2-test symbols=3/3 rows=10 models=8 incomplete_active_model_symbols=1 symbol_closure=True active_model_closure=False"
    assert [p for p in payloads if p["task"] == "recommendation"][0]["summary"] == "run_id=pipeline-v2-test recos_updated=2 filtered=1 seed_rows=3 closure=True"


_PRE_ML_DONE = [{"phase": "node_load_inputs", "status": "completed"},
                {"phase": "node_load_market_env", "status": "completed"},
                {"phase": "node_attach_serving_context", "status": "completed"}]


@pytest.mark.parametrize("phases,expected", [
    # 2026-10-22: roster mismatch raised while capturing payload sources.
    (_PRE_ML_DONE + [{"phase": "node_prepare_l2_inputs", "status": "failed"}],
     {"ml-predict": "blocked", "recommendation": "blocked"}),
    (_PRE_ML_DONE + [{"phase": "node_prepare_l2_inputs", "status": "completed"},
                     {"phase": "node_build_payloads", "status": "failed"}],
     {"ml-predict": "blocked", "recommendation": "blocked"}),
    (_PRE_ML_DONE + [{"phase": "node_prepare_l2_inputs", "status": "completed"},
                     {"phase": "node_build_payloads", "status": "waiting"},
                     {"phase": "node_resume_l2_inputs", "status": "failed"}],
     {"ml-predict": "blocked", "recommendation": "blocked"}),
    # Error results carry no metrics: without phase evidence it is a child error.
    (None, {"ml-predict": "error", "recommendation": "error"}),
    ([], {"ml-predict": "error", "recommendation": "error"}),
    (_PRE_ML_DONE + [{"phase": "node_l3_formal_predict", "status": "failed"}],
     {"ml-predict": "error", "recommendation": "error"}),
])
def test_failed_pipeline_marks_children_blocked_only_on_pre_ml_failure(monkeypatch, phases, expected):
    payloads = []

    async def fake_callback_worker(payload, client=None):
        payloads.append(payload)

    monkeypatch.setattr(pipeline, "_callback_worker", fake_callback_worker)
    asyncio.run(pipeline._emit_subtask_callbacks(
        "pipeline-v2-test", {"status": "error", "error": "x"}, "error", "daily_capture_roster_identity_mismatch", 1234,
        run_date="2026-10-22", phases=phases))

    assert {p["task"]: p["status"] for p in payloads} == expected
    assert all(p["error"] == "daily_capture_roster_identity_mismatch" for p in payloads)
    blocked = [p for p in payloads if p["status"] == "blocked"]
    assert all(p["summary"].endswith("upstream_pipeline_failed_at=" + phases[-1]["phase"]) for p in blocked)


def test_job_entry_hands_phase_telemetry_to_subtask_callbacks():
    source = (Path(pipeline.__file__).parents[1] / "pipeline_job_main.py").read_text(encoding="utf-8")
    assert "phases=list(pipeline_phases)" in source


def test_pipeline_subtask_callbacks_do_not_overwrite_worker_owned_screener():
    source = Path(pipeline.__file__).read_text(encoding="utf-8")

    callback_body = source[source.index("subtasks = ["):source.index("async with httpx.AsyncClient")]
    assert '"screener"' not in callback_body
    assert "Screener is Worker-owned before" in source


def test_pipeline_terminal_callback_has_longer_timeout():
    source = Path(pipeline.__file__).read_text(encoding="utf-8")

    assert 'timeout_s = 60.0 if payload.get("task") == "pipeline" else 15.0' in source
    assert "httpx.AsyncClient(timeout=timeout_s)" in source
    assert "CallbackWorkerError" in source
    assert "cannot close scheduler callback" in source


def test_pipeline_callback_requires_worker_auth(monkeypatch):
    monkeypatch.setattr(pipeline, "WORKER_URL", "https://worker.example")
    monkeypatch.setattr(pipeline, "WORKER_AUTH", "")

    with pytest.raises(pipeline.CallbackWorkerError, match="STOCKVISION_AUTH_TOKEN missing"):
        asyncio.run(pipeline._callback_worker({"task": "pipeline", "status": "success"}))


def test_pipeline_callback_http_failure_raises(monkeypatch):
    class FakeResponse:
        status_code = 500
        text = "worker failed"

    class FakeClient:
        async def post(self, url, headers=None, json=None):
            return FakeResponse()

    monkeypatch.setattr(pipeline, "WORKER_URL", "https://worker.example")
    monkeypatch.setattr(pipeline, "WORKER_AUTH", "service-token")

    with pytest.raises(pipeline.CallbackWorkerError, match="HTTP 500"):
        asyncio.run(pipeline._callback_worker({"task": "pipeline", "status": "success"}, client=FakeClient()))


def _run_job_main_with_stubs(monkeypatch, *, env: dict[str, str], runner_fn, decision_fn=None, morning_body=None):
    import json as _json
    import pipeline_job_main
    from services import allocator_contract_guard, pipeline_progress, premarket_pipeline
    import graphs.daily_pipeline_v2 as daily_pipeline_v2

    payloads: list[dict] = []

    async def fake_callback_worker(payload, client=None):
        payloads.append(payload)

    async def fake_report(*args, **kwargs):
        return None

    class FakeBlob:
        def __init__(self, raw: bytes):
            self._raw = raw

        def download_as_bytes(self) -> bytes:
            return self._raw

    class FakeBucket:
        name = "local-fixture"

        def blob(self, _path: str):
            return FakeBlob(_json.dumps(morning_body).encode("utf-8"))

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
    for k, v in env.items():
        monkeypatch.setenv(k, v)

    monkeypatch.setattr(pipeline_job_main, "_callback_worker", fake_callback_worker)
    monkeypatch.setattr(pipeline, "_callback_worker", fake_callback_worker)
    monkeypatch.setattr(allocator_contract_guard, "assert_allocator_contract_run_date", lambda *a, **k: None)
    monkeypatch.setattr(pipeline_progress, "report", fake_report)
    monkeypatch.setattr(daily_pipeline_v2, "run_pipeline_v2_from_premarket", runner_fn)
    monkeypatch.setattr(daily_pipeline_v2, "run_pipeline_v2", runner_fn)
    if morning_body is not None:
        monkeypatch.setattr(premarket_pipeline, "bucket", lambda client=None: FakeBucket())
    if decision_fn is not None:
        monkeypatch.setattr(premarket_pipeline, "resume_redispatch_decision", decision_fn)

    exit_code = asyncio.run(pipeline_job_main._run())
    return exit_code, payloads


def test_premarket_resume_failure_callback_carries_redispatchable_and_reason(monkeypatch):
    async def fail_premarket(_uri):
        raise RuntimeError("transient_d1_overloaded")

    exit_code, payloads = _run_job_main_with_stubs(
        monkeypatch,
        env={
            "PIPELINE_RUN_DATE": "2026-11-06",
            "PIPELINE_PARENT_RUN_ID": "pipeline-dispatch:2026-11-06:run1",
            "PIPELINE_PREMARKET_RESUME_MODE": "1",
            "PIPELINE_PREMARKET_INPUT_GCS_URI": "gs://local-fixture/p/morning-input.json",
        },
        runner_fn=fail_premarket,
        morning_body={"receipt": {"run_date": "2026-11-06"}, "context": {"trade_date": "2026-11-09"}},
        decision_fn=lambda r, c: {"redispatchable": True, "reason": "phase_failed:node_recommend", "count": 1},
    )
    assert exit_code == 1
    overall = [p for p in payloads if p["task"] == "pipeline"][0]
    assert overall["status"] == "error"
    assert overall["premarket_redispatchable"] is True
    assert overall["premarket_redispatch_reason"] == "phase_failed:node_recommend"
    # Deferred failure must not emit premature error callbacks for ml-predict/recommendation.
    assert [p["task"] for p in payloads] == ["pipeline"]


def test_premarket_resume_failure_callback_fails_closed_when_decision_raises(monkeypatch, caplog):
    async def fail_premarket(_uri):
        raise RuntimeError("hmm_failed")

    def boom(_r, _c):
        raise RuntimeError("gcs_read_failed")

    with caplog.at_level("WARNING"):
        exit_code, payloads = _run_job_main_with_stubs(
            monkeypatch,
            env={
                "PIPELINE_RUN_DATE": "2026-11-06",
                "PIPELINE_PARENT_RUN_ID": "pipeline-dispatch:2026-11-06:run1",
                "PIPELINE_PREMARKET_RESUME_MODE": "1",
                "PIPELINE_PREMARKET_INPUT_GCS_URI": "gs://local-fixture/p/morning-input.json",
            },
            runner_fn=fail_premarket,
            morning_body={"receipt": {"run_date": "2026-11-06"}, "context": {"trade_date": "2026-11-09"}},
            decision_fn=boom,
        )
    assert exit_code == 1
    overall = [p for p in payloads if p["task"] == "pipeline"][0]
    assert overall["status"] == "error"
    assert overall["premarket_redispatchable"] is False
    assert "gcs_read_failed" in overall["premarket_redispatch_reason"]
    assert any("fail-closed" in rec.message for rec in caplog.records)


def test_non_premarket_or_success_callbacks_omit_redispatchable_keys(monkeypatch):
    # 1. Non-premarket failure
    async def fail_evening(**_kw):
        raise RuntimeError("evening_failed")

    _, non_pm_payloads = _run_job_main_with_stubs(
        monkeypatch,
        env={"PIPELINE_RUN_DATE": "2026-11-06", "PIPELINE_PARENT_RUN_ID": "pipeline-dispatch:2026-11-06:run1"},
        runner_fn=fail_evening,
    )
    non_pm_overall = [p for p in non_pm_payloads if p["task"] == "pipeline"][0]
    assert "premarket_redispatchable" not in non_pm_overall
    assert "premarket_redispatch_reason" not in non_pm_overall

    # 2. Premarket success
    async def ok_premarket(_uri):
        return {"status": "completed", "metrics": {}, "serving_publication_checksum": "a" * 64}

    exit_code, pm_ok_payloads = _run_job_main_with_stubs(
        monkeypatch,
        env={
            "PIPELINE_RUN_DATE": "2026-11-06",
            "PIPELINE_PARENT_RUN_ID": "pipeline-dispatch:2026-11-06:run1",
            "PIPELINE_PREMARKET_RESUME_MODE": "1",
            "PIPELINE_PREMARKET_INPUT_GCS_URI": "gs://local-fixture/p/morning-input.json",
        },
        runner_fn=ok_premarket,
    )
    assert exit_code == 0
    pm_ok_overall = [p for p in pm_ok_payloads if p["task"] == "pipeline"][0]
    assert pm_ok_overall["status"] == "success"
    assert "premarket_redispatchable" not in pm_ok_overall
    assert "premarket_redispatch_reason" not in pm_ok_overall
