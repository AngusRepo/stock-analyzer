"""HC-B7 (Card #505 Stage 1): Event-loop lag and per-endpoint Lock tests for offloaded async routes.

Covers the 6 Stage 1 routes approved by Claude (D1 moved walk_forward.py lifecycle to Stage 2):
1. POST /finlab/execution/l5-market-data (no Lock, read-only concurrent)
2. POST /finlab/backfill/d1/query & /finlab/backfill/d1/batch (shared _D1_PROXY_LOCK)
3. POST /screener/v2/run (_SCREENER_RUN_LOCK)
4. POST /pipeline/v2/run (_PIPELINE_RUN_LOCK)
5. POST /regime/compute (_REGIME_COMPUTE_LOCK; both _fetch_market_env_via_payload_builder & push_optuna_result)
6. POST /paper/corporate-source (no Lock; production_objects() moved into thread)
"""
from __future__ import annotations

import asyncio
import json
import threading
import time
from types import SimpleNamespace

import pytest
from starlette.requests import Request

from routers import finlab, paper_corporate, pipeline, regime, screener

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


def _fake_request(headers: dict[str, str] | None = None) -> Request:
    raw_headers = [(k.lower().encode(), v.encode()) for k, v in (headers or {}).items()]
    return Request({"type": "http", "method": "POST", "path": "/pipeline/v2/run", "headers": raw_headers})


def _setup_regime_stubs(monkeypatch, *, fetch_sleep: float = 0.0, push_sleep: float = 0.0, tracker: dict | None = None):
    monkeypatch.setattr(regime, "ML_SERVICE_URL", "http://ml-service.test")
    monkeypatch.setattr(regime, "ml_service_headers", lambda: {"Authorization": "Bearer test"})

    def fake_fetch(run_date):
        if tracker is not None:
            with tracker["lock"]:
                tracker["active"] += 1
                tracker["max_active"] = max(tracker["max_active"], tracker["active"])
        try:
            if fetch_sleep:
                time.sleep(fetch_sleep)
            return {
                "requested_run_date": run_date or "2026-12-10",
                "history": [{"date": "2026-12-10", "close": 100.0}],
                "market_proxy_latest_date": "2026-12-10",
                "market_proxy_symbol": "0050",
                "market_proxy_source": "d1",
                "hmm_input_checksum": "chk-in",
                "risk_quality_checksum": "chk-rq",
                "inference_as_of": "2026-12-10T18:50:00+08:00",
            }
        finally:
            if tracker is not None:
                with tracker["lock"]:
                    tracker["active"] -= 1

    async def fake_request_current(client, *, market_env, force_retrain, headers, request_id):
        return {
            "regime_label_en": "sideways",
            "regime_index": 2,
            "hmm_state": 1,
            "label_zh": "盤整",
            "regime_surface": {"bull_market": 0.2, "volatile": 0.2, "sideways": 0.4, "bear_market": 0.2},
            "feature_date": "2026-12-10",
            "hmm_provenance": {
                "input_contract": regime.CONTRACT_HASH,
                "input_checksum": "chk-in",
                "risk_quality_checksum": "chk-rq",
                "inference_as_of": "2026-12-10T18:50:00+08:00",
            },
            "consensus_threshold": 0.60,
            "weight_multipliers": {},
            "computed_at": "2026-12-10T18:50:01+08:00",
        }

    def fake_push(*, source, params, meta):
        if tracker is not None:
            with tracker["lock"]:
                tracker["active"] += 1
                tracker["max_active"] = max(tracker["max_active"], tracker["active"])
        try:
            if push_sleep:
                time.sleep(push_sleep)
            return {"success": True}
        finally:
            if tracker is not None:
                with tracker["lock"]:
                    tracker["active"] -= 1

    monkeypatch.setattr(regime, "_fetch_market_env_via_payload_builder", fake_fetch)
    monkeypatch.setattr(regime, "_request_regime_current", fake_request_current)
    monkeypatch.setattr(
        regime,
        "build_regime_evidence_pack",
        lambda market_env, raw_label: {"effective_label": raw_label, "transition_guard": {}, "monitors": {}},
    )
    monkeypatch.setattr(regime, "_apply_transition_guard_to_surface", lambda surface, raw, eff: surface)
    monkeypatch.setattr(regime, "push_optuna_result", fake_push)


# ---------------------------------------------------------------------------
# Event-loop lag tests (all 6 Stage 1 routes / all blocking call sites)
# ---------------------------------------------------------------------------

def test_l5_market_data_offloads_blocking_call(monkeypatch):
    called = []

    def fake_l5(*, symbols, allow_broker_login):
        called.append((symbols, allow_broker_login))
        time.sleep(LAG_SLEEP_SECONDS)
        return {"status": "pass", "quotes": {"2330": {"bid": 1000.0}}}

    monkeypatch.setattr(finlab, "run_finlab_l5_market_data", fake_l5)
    req = finlab.FinLabL5MarketDataRequest(symbols=["2330"], allow_broker_login=False)

    async def _run():
        return await _measure_loop_lag(finlab.run_finlab_l5_market_data_route(req))

    payload, max_gap = asyncio.run(_run())
    assert called == [(["2330"], False)]
    assert payload["status"] == "pass"
    assert payload["production_like_market_data"] is True
    assert payload["live_submit_enabled"] is False
    assert payload["can_submit_real_order"] is False
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


@pytest.mark.parametrize("sql,op", [
    ("SELECT 1 AS ok FROM canonical_market_daily LIMIT 1", "query"),
    ("INSERT INTO canonical_market_daily(stock_id) VALUES (?)", "execute"),
])
def test_finlab_d1_query_and_execute_offload_blocking_call(monkeypatch, sql, op):
    calls = []

    class StubClient:
        def query(self, s, params, timeout=120.0):
            calls.append(("query", s, params, timeout))
            time.sleep(LAG_SLEEP_SECONDS)
            return [{"ok": 1}]

        def execute(self, s, params, timeout=120.0):
            calls.append(("execute", s, params, timeout))
            time.sleep(LAG_SLEEP_SECONDS)
            return {"results": [], "meta": {"changes": 1}}

    monkeypatch.setattr(finlab, "_d1_proxy_client", lambda domain=None: StubClient())
    req = finlab.FinLabD1QueryRequest(sql=sql, params=[1] if op == "execute" else [], domain="market")

    async def _run():
        if hasattr(finlab, "_D1_PROXY_LOCK"):
            monkeypatch.setattr(finlab, "_D1_PROXY_LOCK", asyncio.Lock())
        return await _measure_loop_lag(finlab.finlab_backfill_d1_query(req))

    resp, max_gap = asyncio.run(_run())
    assert calls and calls[0][0] == op
    assert resp["success"] is True
    assert resp["result"][0]["meta"]["operation"] == op
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


def test_finlab_d1_batch_offloads_blocking_call(monkeypatch):
    calls = []

    class StubClient:
        def batch_execute(self, statements, timeout=120.0, chunk_size=250):
            calls.append((statements, timeout, chunk_size))
            time.sleep(LAG_SLEEP_SECONDS)
            return {"total": len(statements), "success_count": len(statements), "error_count": 0}

    monkeypatch.setattr(finlab, "_d1_proxy_client", lambda domain=None: StubClient())
    req = finlab.FinLabD1BatchRequest(
        statements=[finlab.FinLabD1BatchStatement(sql="INSERT INTO canonical_market_daily(stock_id) VALUES (?)", params=[1])],
        domain="market",
    )

    async def _run():
        if hasattr(finlab, "_D1_PROXY_LOCK"):
            monkeypatch.setattr(finlab, "_D1_PROXY_LOCK", asyncio.Lock())
        return await _measure_loop_lag(finlab.finlab_backfill_d1_batch(req))

    resp, max_gap = asyncio.run(_run())
    assert len(calls) == 1
    assert resp["ok"] is True and resp["success_count"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


def test_screener_v2_run_offloads_blocking_call(monkeypatch):
    calls = []

    def fake_run_job(*, env_overrides):
        calls.append(env_overrides)
        time.sleep(LAG_SLEEP_SECONDS)
        return SimpleNamespace(execution_id="exec-s1", execution_name="jobs/screener-v2/executions/exec-s1")

    monkeypatch.setattr(screener._screener_jobs_client, "run_job", fake_run_job)

    async def _run():
        if hasattr(screener, "_SCREENER_RUN_LOCK"):
            monkeypatch.setattr(screener, "_SCREENER_RUN_LOCK", asyncio.Lock())
        return await _measure_loop_lag(
            screener.trigger_screener_v2(screener.ScreenerRunRequest(run_date="2026-12-10"), date="", chain_run_id="")
        )

    resp, max_gap = asyncio.run(_run())
    assert len(calls) == 1
    assert resp.status_code == 202
    assert json.loads(resp.body)["execution_id"] == "exec-s1"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


def test_pipeline_v2_run_offloads_blocking_call(monkeypatch):
    calls = []

    def fake_run_job(*, env_overrides):
        calls.append(env_overrides)
        time.sleep(LAG_SLEEP_SECONDS)
        return SimpleNamespace(execution_id="exec-p1", execution_name="jobs/pipeline-v2/executions/exec-p1")

    monkeypatch.setattr(pipeline, "_check_service_token", lambda req: None)
    monkeypatch.setattr(pipeline._jobs_client, "run_job", fake_run_job)

    async def _run():
        if hasattr(pipeline, "_PIPELINE_RUN_LOCK"):
            monkeypatch.setattr(pipeline, "_PIPELINE_RUN_LOCK", asyncio.Lock())
        return await _measure_loop_lag(pipeline.trigger_pipeline_v2(_fake_request(), date="2026-12-10"))

    resp, max_gap = asyncio.run(_run())
    assert len(calls) == 1
    assert resp.status_code == 202
    assert json.loads(resp.body)["execution_id"] == "exec-p1"
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


@pytest.mark.parametrize("fetch_sleep,push_sleep", [
    (LAG_SLEEP_SECONDS, 0.0),
    (0.0, LAG_SLEEP_SECONDS),
])
def test_regime_compute_offloads_market_env_and_kv_push(monkeypatch, fetch_sleep, push_sleep):
    _setup_regime_stubs(monkeypatch, fetch_sleep=fetch_sleep, push_sleep=push_sleep)

    async def _run():
        if hasattr(regime, "_REGIME_COMPUTE_LOCK"):
            monkeypatch.setattr(regime, "_REGIME_COMPUTE_LOCK", asyncio.Lock())
        return await _measure_loop_lag(regime.regime_compute(regime.RegimeComputeRequest(run_date="2026-12-10")))

    resp, max_gap = asyncio.run(_run())
    assert resp["regime_label_en"] == "sideways" and resp["kv_push_ok"] is True
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


def test_paper_corporate_source_offloads_production_objects(monkeypatch):
    called = []

    def fake_objects():
        called.append("production_objects")
        time.sleep(LAG_SLEEP_SECONDS)
        return object()

    def fake_materialize(**kwargs):
        called.append(("materialize", kwargs["session_date"]))
        return {"status": "ok", "session_date": kwargs["session_date"]}

    monkeypatch.setattr(paper_corporate, "production_objects", fake_objects)
    monkeypatch.setattr(paper_corporate, "materialize_corporate_source", fake_materialize)
    req = paper_corporate.CorporateSourceRequest(
        session_date="2026-12-10",
        scope_id="paper-account-1",
        symbols=["2330"],
        outstanding_action_ids=[],
    )

    async def _run():
        return await _measure_loop_lag(paper_corporate.corporate_source(req))

    resp, max_gap = asyncio.run(_run())
    assert called == ["production_objects", ("materialize", "2026-12-10")]
    assert resp == {"status": "ok", "session_date": "2026-12-10"}
    assert max_gap < MAX_ALLOWED_TICK_GAP, f"event loop blocked for {max_gap:.3f}s"


# ---------------------------------------------------------------------------
# Lock serialization tests (#2–#5) + unserialized concurrent L5 test (#1)
# ---------------------------------------------------------------------------

def test_l5_market_data_runs_concurrently_without_lock(monkeypatch):
    state = {"active": 0, "max_active": 0, "lock": threading.Lock()}

    def fake_l5(*, symbols, allow_broker_login):
        with state["lock"]:
            state["active"] += 1
            state["max_active"] = max(state["max_active"], state["active"])
        try:
            time.sleep(LAG_SLEEP_SECONDS)
            return {"status": "pass", "quotes": {s: {} for s in symbols}}
        finally:
            with state["lock"]:
                state["active"] -= 1

    monkeypatch.setattr(finlab, "run_finlab_l5_market_data", fake_l5)
    req1 = finlab.FinLabL5MarketDataRequest(symbols=["2330"], allow_broker_login=False)
    req2 = finlab.FinLabL5MarketDataRequest(symbols=["2317"], allow_broker_login=False)

    async def _run():
        t0 = time.perf_counter()
        results = await asyncio.gather(
            finlab.run_finlab_l5_market_data_route(req1),
            finlab.run_finlab_l5_market_data_route(req2),
        )
        return results, time.perf_counter() - t0

    results, elapsed = asyncio.run(_run())
    assert len(results) == 2
    assert state["max_active"] == 2
    assert elapsed < 1.5, f"expected parallel L5 (<1.5s), took {elapsed:.3f}s"


def test_finlab_d1_proxy_shared_lock_serializes_query_and_batch(monkeypatch):
    state = {"active": 0, "max_active": 0, "lock": threading.Lock()}

    class StubClient:
        def _enter(self):
            with state["lock"]:
                state["active"] += 1
                state["max_active"] = max(state["max_active"], state["active"])

        def _exit(self):
            with state["lock"]:
                state["active"] -= 1

        def query(self, sql, params, timeout=120.0):
            self._enter()
            try:
                time.sleep(0.25)
                return [{"ok": 1}]
            finally:
                self._exit()

        def batch_execute(self, statements, timeout=120.0, chunk_size=250):
            self._enter()
            try:
                time.sleep(0.25)
                return {"total": len(statements), "success_count": len(statements), "error_count": 0}
            finally:
                self._exit()

    monkeypatch.setattr(finlab, "_d1_proxy_client", lambda domain=None: StubClient())
    q_req = finlab.FinLabD1QueryRequest(sql="SELECT 1 FROM canonical_market_daily LIMIT 1", params=[], domain="market")
    b_req = finlab.FinLabD1BatchRequest(
        statements=[finlab.FinLabD1BatchStatement(sql="INSERT INTO canonical_market_daily(stock_id) VALUES (?)", params=[1])],
        domain="market",
    )

    async def _run():
        monkeypatch.setattr(finlab, "_D1_PROXY_LOCK", asyncio.Lock())
        return await _measure_loop_lag(
            asyncio.gather(
                finlab.finlab_backfill_d1_query(q_req),
                finlab.finlab_backfill_d1_batch(b_req),
                finlab.finlab_backfill_d1_query(q_req),
            )
        )

    results, max_gap = asyncio.run(_run())
    assert len(results) == 3
    assert state["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


def test_screener_v2_run_lock_serializes_concurrent_triggers(monkeypatch):
    state = {"active": 0, "max_active": 0, "lock": threading.Lock()}

    def fake_run_job(*, env_overrides):
        with state["lock"]:
            state["active"] += 1
            state["max_active"] = max(state["max_active"], state["active"])
        try:
            time.sleep(0.25)
            return SimpleNamespace(execution_id="exec-s", execution_name="jobs/screener-v2/executions/exec-s")
        finally:
            with state["lock"]:
                state["active"] -= 1

    monkeypatch.setattr(screener._screener_jobs_client, "run_job", fake_run_job)

    async def _run():
        monkeypatch.setattr(screener, "_SCREENER_RUN_LOCK", asyncio.Lock())
        return await _measure_loop_lag(
            asyncio.gather(
                screener.trigger_screener_v2(screener.ScreenerRunRequest(run_date="2026-12-10"), date="", chain_run_id=""),
                screener.trigger_screener_v2(screener.ScreenerRunRequest(run_date="2026-12-10"), date="", chain_run_id=""),
                screener.trigger_screener_v2(screener.ScreenerRunRequest(run_date="2026-12-10"), date="", chain_run_id=""),
            )
        )

    results, max_gap = asyncio.run(_run())
    assert [r.status_code for r in results] == [202, 202, 202]
    assert state["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


def test_pipeline_v2_run_lock_serializes_concurrent_triggers(monkeypatch):
    state = {"active": 0, "max_active": 0, "lock": threading.Lock()}

    def fake_run_job(*, env_overrides):
        with state["lock"]:
            state["active"] += 1
            state["max_active"] = max(state["max_active"], state["active"])
        try:
            time.sleep(0.25)
            return SimpleNamespace(execution_id="exec-p", execution_name="jobs/pipeline-v2/executions/exec-p")
        finally:
            with state["lock"]:
                state["active"] -= 1

    monkeypatch.setattr(pipeline, "_check_service_token", lambda req: None)
    monkeypatch.setattr(pipeline._jobs_client, "run_job", fake_run_job)

    async def _run():
        monkeypatch.setattr(pipeline, "_PIPELINE_RUN_LOCK", asyncio.Lock())
        return await _measure_loop_lag(
            asyncio.gather(
                pipeline.trigger_pipeline_v2(_fake_request(), date="2026-12-10"),
                pipeline.trigger_pipeline_v2(_fake_request(), date="2026-12-10"),
                pipeline.trigger_pipeline_v2(_fake_request(), date="2026-12-10"),
            )
        )

    results, max_gap = asyncio.run(_run())
    assert [r.status_code for r in results] == [202, 202, 202]
    assert state["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP


def test_regime_compute_lock_serializes_concurrent_requests(monkeypatch):
    state = {"active": 0, "max_active": 0, "lock": threading.Lock()}
    _setup_regime_stubs(monkeypatch, fetch_sleep=0.15, push_sleep=0.15, tracker=state)

    async def _run():
        monkeypatch.setattr(regime, "_REGIME_COMPUTE_LOCK", asyncio.Lock())
        return await _measure_loop_lag(
            asyncio.gather(
                regime.regime_compute(regime.RegimeComputeRequest(run_date="2026-12-10")),
                regime.regime_compute(regime.RegimeComputeRequest(run_date="2026-12-10")),
                regime.regime_compute(regime.RegimeComputeRequest(run_date="2026-12-10")),
            )
        )

    results, max_gap = asyncio.run(_run())
    assert len(results) == 3 and all(r["kv_push_ok"] is True for r in results)
    assert state["max_active"] == 1
    assert max_gap < MAX_ALLOWED_TICK_GAP
