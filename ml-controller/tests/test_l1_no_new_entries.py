"""board#519 option A: an empty L1 pool is an explicit no-new-entry session, never a watchlist fallback."""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from graphs import daily_pipeline_v2  # noqa: E402
from routers import pipeline  # noqa: E402
from services import l1_no_new_entries  # noqa: E402

RUN_DATE = "2026-12-08"


def _pool(**overrides):
    pool = {
        "l1_empty_reason": "bear_scope_zero_match",
        "regime_family": "bear",
        "in_scope_strategy_count": 2,
        "in_scope_hits_by_strategy": {"s1": 0, "s2": 0},
        "out_of_scope_setup_hits": 7,
        "entry_decision": "no_new_entries",
        "l1_seed_count": 0,
    }
    pool.update(overrides)
    return pool


def _funnel_run(pool, status="success"):
    return {"run_id": "screener-run-1", "status": status, "created_at": "2026-12-08 13:40:00",
            "metadata": json.dumps({"strategyCandidatePool": pool})}


class _OpsClient:
    def __init__(self, rows):
        self.rows, self.calls = rows, []

    def query(self, sql, params=None, timeout=60.0):
        self.calls.append((sql, params))
        return self.rows


def test_explicit_funnel_record_is_no_entry_evidence():
    client = _OpsClient([_funnel_run(_pool())])
    evidence = l1_no_new_entries.load_l1_no_new_entries(run_date=RUN_DATE, ops_client=client)
    assert evidence["entry_decision"] == "no_new_entries"
    assert evidence["l1_empty_reason"] == "bear_scope_zero_match"
    assert evidence["screener_run_id"] == "screener-run-1"
    assert evidence["in_scope_hits_by_strategy"] == {"s1": 0, "s2": 0}
    sql, params = client.calls[0]
    assert "status = 'success'" in sql and params == [RUN_DATE]


@pytest.mark.parametrize("run", [
    None,
    _funnel_run(_pool(), status="error"),
    _funnel_run(_pool(entry_decision=None)),
    _funnel_run(_pool(l1_empty_reason="")),
    _funnel_run(_pool(l1_empty_reason="strategy_label_matrix_missing")),
    _funnel_run(_pool(l1_seed_count=3)),
    _funnel_run(_pool(l1_seed_count=None)),
    {"run_id": "r", "status": "success", "metadata": "{not json"},
    {"run_id": "r", "status": "success", "metadata": json.dumps({})},
])
def test_without_explicit_record_there_is_no_evidence(run):
    assert l1_no_new_entries.no_new_entries_evidence(run) is None


def _empty_seed(monkeypatch, evidence):
    monkeypatch.setattr(daily_pipeline_v2, "load_screener_seed_domain_rows", lambda **_: [])

    def load(**kwargs):
        assert kwargs == {"run_date": RUN_DATE}
        if isinstance(evidence, Exception):
            raise evidence
        return evidence

    monkeypatch.setattr(l1_no_new_entries, "load_l1_no_new_entries", load)


def _evidence():
    return l1_no_new_entries.no_new_entries_evidence(_funnel_run(_pool()))


def test_load_inputs_returns_no_entry_marker_on_explicit_empty_pool(monkeypatch):
    _empty_seed(monkeypatch, _evidence())
    update = asyncio.run(daily_pipeline_v2.node_load_inputs({"run_date": RUN_DATE}))
    assert update["screener_recs"] == [] and update["active_stocks"] == []
    assert update["l1_no_new_entries"]["l1_empty_reason"] == "bear_scope_zero_match"
    assert update["screener_run_id"] == "screener-run-1"


@pytest.mark.parametrize("evidence", [None, RuntimeError("d1 down")])
def test_load_inputs_still_fails_closed_without_explicit_record(monkeypatch, evidence):
    _empty_seed(monkeypatch, evidence)
    with pytest.raises(RuntimeError, match="screener_recs_missing.*refusing watchlist fallback"):
        asyncio.run(daily_pipeline_v2.node_load_inputs({"run_date": RUN_DATE}))


def _spawn_runner(monkeypatch):
    async def preflight(*_, **__):
        return {"status": "verified"}

    async def downstream(_state):
        raise AssertionError("no node may run after an explicit no-entry session")

    import services.pipeline_runtime_preflight as preflight_module
    monkeypatch.setattr(preflight_module, "verify_pipeline_runtime", preflight)
    monkeypatch.setattr(daily_pipeline_v2, "node_load_market_env", downstream)
    return asyncio.run(daily_pipeline_v2.run_pipeline_v2_until_modal_prediction_spawn(
        run_date=RUN_DATE, producer_run_id="pipeline-dispatch:test"))


def test_modal_spawn_runner_completes_with_explicit_no_entry_outcome(monkeypatch):
    _empty_seed(monkeypatch, _evidence())
    result = _spawn_runner(monkeypatch)
    assert result["status"] == "completed"
    assert result["entry_decision"] == "no_new_entries"
    assert result["l1_empty_reason"] == "bear_scope_zero_match"
    assert result["critical_errors"] == [] and result["terminal_invariant_errors"] == []
    metrics = result["metrics"]
    assert metrics["l1_no_new_entries"]["screener_run_id"] == "screener-run-1"
    assert metrics["l4_plan_publication"]["status"] == "not_applicable"
    # No deferred snapshot follow-up is started for a session without a plan.
    assert metrics["dataset_snapshot_export"]["status"] == "not_applicable"
    assert metrics["runtime_preflight"] == {"status": "verified"}


def test_modal_spawn_runner_without_record_is_still_an_error(monkeypatch):
    _empty_seed(monkeypatch, None)
    result = _spawn_runner(monkeypatch)
    assert result["status"] == "error"
    assert "screener_recs_missing" in result["error"]
    assert "entry_decision" not in result


def test_graph_runner_ends_after_inputs_on_explicit_no_entry(monkeypatch):
    _empty_seed(monkeypatch, _evidence())
    monkeypatch.delenv("PIPELINE_DAILY_PLAN_OWNER", raising=False)

    async def downstream(_state):
        raise AssertionError("graph must end after load_inputs")

    monkeypatch.setattr(daily_pipeline_v2, "node_load_market_env", downstream)
    monkeypatch.setattr(daily_pipeline_v2, "_graph_singleton", None)
    try:
        result = asyncio.run(daily_pipeline_v2.run_pipeline_v2(run_date=RUN_DATE, producer_run_id="graph-test"))
    finally:
        daily_pipeline_v2._graph_singleton = None
    assert result["status"] == "completed" and result["entry_decision"] == "no_new_entries"


def test_terminal_result_with_critical_error_is_not_masked_by_no_entry():
    state = {"l1_no_new_entries": _evidence(), "errors": ["paired_nav: write failed"], "metrics": {}}
    result = daily_pipeline_v2._pipeline_terminal_result(state, run_date=RUN_DATE, elapsed=1.0)
    assert result["status"] == "error" and result["critical_errors"] == ["paired_nav: write failed"]


def _subtasks(monkeypatch, result, overall_status):
    payloads = []

    async def fake_callback_worker(payload, client=None):
        payloads.append(payload)

    monkeypatch.setattr(pipeline, "_callback_worker", fake_callback_worker)
    asyncio.run(pipeline._emit_subtask_callbacks("pipeline-v2-test", result, overall_status, None, 10,
                                                 run_date=RUN_DATE))
    return {payload["task"]: payload for payload in payloads}


def test_no_entry_session_closes_ml_predict_and_recommendation_children(monkeypatch):
    state = {"l1_no_new_entries": _evidence(), "metrics": {}}
    result = daily_pipeline_v2._pipeline_terminal_result(state, run_date=RUN_DATE, elapsed=1.0)
    by_task = _subtasks(monkeypatch, result, "success")
    for task in ("ml-predict", "recommendation"):
        assert by_task[task]["status"] == "success"
        assert "entry_decision=no_new_entries" in by_task[task]["summary"]
        assert "l1_empty_reason=bear_scope_zero_match" in by_task[task]["summary"]


def test_empty_metrics_without_no_entry_record_keep_children_in_error(monkeypatch):
    by_task = _subtasks(monkeypatch, {"metrics": {}}, "success")
    assert by_task["ml-predict"]["status"] == "error"
    assert by_task["recommendation"]["status"] == "error"


def test_job_entry_reports_no_entry_success_to_worker(monkeypatch):
    import pipeline_job_main
    import graphs.daily_pipeline_v2 as graph_module
    import services.pipeline_progress as progress

    state = {"l1_no_new_entries": _evidence(), "metrics": {}}
    no_entry = daily_pipeline_v2._pipeline_terminal_result(state, run_date=RUN_DATE, elapsed=1.0)
    callbacks, children = [], []

    async def spawn(**_):
        return no_entry

    async def fake_callback(payload, client=None):
        callbacks.append(payload)

    async def fake_children(*args, **kwargs):
        children.append(args)

    async def no_report(*_, **__):
        return None

    async def no_followup(**_):
        raise AssertionError("no dataset snapshot follow-up for a no-entry session")

    monkeypatch.setenv("PIPELINE_RUN_DATE", RUN_DATE)
    monkeypatch.setenv("PIPELINE_PARENT_RUN_ID", "pipeline-dispatch:test")
    monkeypatch.setenv("PIPELINE_MODAL_PREDICTION_CALLBACK_ENABLED", "1")
    for name in ("PIPELINE_SAVED_L2_RESUME_MODE", "PIPELINE_SAVED_PRE_L2_RESUME_MODE",
                 "PIPELINE_INPUT_CONTINUATION_MODE", "PIPELINE_PREMARKET_RESUME_MODE",
                 "PIPELINE_MODAL_CONTINUATION_MODE", "PIPELINE_SNAPSHOT_RECOVERY_MODE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(graph_module, "run_pipeline_v2_until_modal_prediction_spawn", spawn)
    monkeypatch.setattr(pipeline_job_main, "_callback_worker", fake_callback)
    monkeypatch.setattr(pipeline_job_main, "_emit_subtask_callbacks", fake_children)
    monkeypatch.setattr(pipeline_job_main, "_run_deferred_snapshot_followup", no_followup)
    monkeypatch.setattr(progress, "report", no_report)

    assert asyncio.run(pipeline_job_main._run()) == 0
    overall = callbacks[0]
    assert overall["task"] == "pipeline" and overall["status"] == "success"
    assert overall["entry_decision"] == "no_new_entries"
    assert overall["l1_empty_reason"] == "bear_scope_zero_match"
    assert "entry_decision=no_new_entries" in overall["summary"]
    assert children
