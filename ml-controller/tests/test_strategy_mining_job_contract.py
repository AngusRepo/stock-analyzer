import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pytest


import strategy_mining_job_main as job
from strategy_mining_job_main import _callback_worker_scheduler, _deduped_finlab_confirm
from services import d1_client


def test_mining_preflight_failure_stops_compute_and_reaches_error_callback(monkeypatch, tmp_path):
    from types import SimpleNamespace
    import types

    called = []
    monkeypatch.setenv("STRATEGY_MINING_BACKEND", "modal")
    monkeypatch.setenv("STRATEGY_MINING_RUN_ID", "test-preflight")
    monkeypatch.setenv("STRATEGY_MINING_OUTPUT_DIR", str(tmp_path))
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    monkeypatch.setattr(job, "_assert_runtime_files", lambda: None)
    monkeypatch.setattr(job, "_login_finlab", lambda: None)
    monkeypatch.setattr(job, "_load_alpha_miner", lambda: SimpleNamespace(run=lambda args: called.append("compute")))
    monkeypatch.setattr(job, "_build_args", lambda *a, **k: SimpleNamespace())
    monkeypatch.setattr(job, "_insert_run", lambda *a: None)
    monkeypatch.setattr(job, "_update_run", lambda *a, **k: called.append(k["status"]))
    monkeypatch.setattr(job, "_callback_worker_scheduler", lambda p: called.append(p["status"]))
    module = types.ModuleType("app.gcs_preflight")
    def denied(*a, **k):
        raise PermissionError("WIF denied")
    module.verify_gcs_object_lifecycle = denied
    monkeypatch.setitem(sys.modules, "app.gcs_preflight", module)
    from google.cloud import storage
    monkeypatch.setattr(storage, "Client", lambda: SimpleNamespace(bucket=lambda name: object()))
    assert job.main() == 1
    assert called == ["error", "error"]


class _CallbackResponse:
    status_code = 200
    text = '{"ok":true}'


def test_completion_summary_keeps_adaptive_metrics_and_full_evidence_pointer():
    data = {
        "artifact_paths": {"gcs": {"json": "gs://test/report.json"}},
        "runtime_seconds": 100,
        "summary": {"algo": {"median_top10_novelty": 0.3, "pbo": {"pbo": 0.7}, "rows": ["x" * 1000] * 500}},
        "adaptive_strategy_families": {"eligible_count": 3, "family_count": 2, "evaluated_count": 500, "families": ["x"] * 10000},
        "strategy_research_evidence": {"status": "failed", "candidate_evidence": {str(i): "x" * 1000 for i in range(500)}},
        "ledger": {"candidates": {"selected": 300, "batch": {"success_count": 300, "results": ["x"] * 100000}}},
    }
    result = job._compact_completion_telemetry(data)
    assert len(job._json_dumps(result).encode()) < 10000
    assert result["strategy_research_evidence"]["status"] == "failed"
    assert result["strategy_research_evidence"]["candidate_evidence_count"] == 500
    assert result["full_report"] == "gs://test/report.json"
    assert result["adaptive_strategy_families"]["evaluated_count"] == 500
    assert result["ledger"]["candidates"]["batch"]["success_count"] == 300
    assert job._pbo_failure_rate(result["summary"]) == 1.0
    assert job._median_summary_metric(result["summary"], "median_top10_novelty") == 0.3
    assert "rows" in data["summary"]["algo"]


def test_completion_summary_requires_durable_full_report():
    with pytest.raises(RuntimeError, match="completion_full_report_missing"):
        job._compact_completion_telemetry({})


def test_finlab_confirm_dedupes_exact_factor_sets_before_backtest_persist():
    report = {
        "rows": [
            {
                "candidate_id": "pymoo_nsga3_novelty_0260",
                "factor_ids": ["l1_brokerNetAmount5d", "tech_sar", "mom_9m"],
            },
            {
                "candidate_id": "pymoo_nsga3_novelty_0108",
                "factor_ids": ["mom_9m", "tech_sar", "l1_brokerNetAmount5d"],
            },
            {
                "candidate_id": "pymoo_nsga3_novelty_0019",
                "factor_ids": ["l1_sectorFlowCore", "vwap_bias"],
            },
        ],
        "finlab_confirm": [
            {
                "id": "alpha_miner_pymoo_nsga3_novelty_0260",
                "monthly_sharpe": 1.28,
                "cagr": 0.46,
                "calmar": 1.47,
            },
            {
                "id": "alpha_miner_pymoo_nsga3_novelty_0108",
                "monthly_sharpe": 1.26,
                "cagr": 0.46,
                "calmar": 1.47,
            },
            {
                "id": "alpha_miner_pymoo_nsga3_novelty_0019",
                "monthly_sharpe": 1.29,
                "cagr": 0.53,
                "calmar": 2.19,
            },
        ],
    }

    deduped = _deduped_finlab_confirm(report)
    ids = {row["id"] for row in deduped}

    assert ids == {
        "alpha_miner_pymoo_nsga3_novelty_0260",
        "alpha_miner_pymoo_nsga3_novelty_0019",
    }


def test_strategy_mining_terminal_callback_uses_scheduler_contract(monkeypatch):
    observed = {}
    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.test")
    monkeypatch.setenv("STRATEGY_MINING_CALLBACK_TOKEN", "test-token")

    def fake_post(url, *, headers, content, timeout):
        observed["url"] = url
        observed["authorization"] = headers["Authorization"]
        observed["user_agent"] = headers["User-Agent"]
        observed["body"] = content.decode("utf-8")
        observed["timeout"] = timeout
        return _CallbackResponse()

    monkeypatch.setattr(job.httpx, "post", fake_post)
    result = _callback_worker_scheduler({
        "task": "monthly-strategy-mining",
        "status": "success",
        "run_id": "strategy-mining-2026-08-01-test",
    })

    assert result == {"attempted": True, "ok": True, "attempt": 1, "status_code": 200}
    assert observed["url"].endswith("/api/internal/strategy-mining/callback")
    assert observed["authorization"] == "Bearer test-token"
    assert '"task":"monthly-strategy-mining"' in observed["body"]
    assert observed["timeout"] == 15.0
    assert observed["user_agent"] == "StockVision-Strategy-Mining/1.0"


def test_strategy_mining_d1_gateway_uses_dedicated_token(monkeypatch):
    observed = {}

    class Response:
        status_code = 200
        text = '{"ok":true}'

        @staticmethod
        def json():
            return {
                "ok": True,
                "results": [{"success": True, "results": [{"run_id": "run-1"}], "meta": {}}],
            }

    def fake_post(url, *, headers, json, timeout):
        observed.update(url=url, headers=headers, json=json, timeout=timeout)
        return Response()

    monkeypatch.setattr(d1_client, "STRATEGY_MINING_D1_WORKER_ONLY", True)
    monkeypatch.setattr(d1_client, "WORKER_URL", "https://worker.example.test")
    monkeypatch.setattr(d1_client, "WORKER_AUTH", "dedicated-token")
    monkeypatch.setattr(d1_client.httpx, "post", fake_post)

    rows = d1_client.query("SELECT run_id FROM strategy_mining_runs LIMIT 1")

    assert rows == [{"run_id": "run-1"}]
    assert observed["url"].endswith("/api/internal/strategy-mining/d1")
    assert observed["headers"]["Authorization"] == "Bearer dedicated-token"


def test_strategy_mining_worker_only_never_falls_back_to_raw_d1(monkeypatch):
    raw_called = False

    def fail_worker(*_args, **_kwargs):
        raise RuntimeError("worker unavailable")

    def raw_transport(*_args, **_kwargs):
        nonlocal raw_called
        raw_called = True
        return {}

    monkeypatch.setattr(d1_client, "STRATEGY_MINING_D1_WORKER_ONLY", True)
    monkeypatch.setattr(d1_client, "WORKER_URL", "https://worker.example.test")
    monkeypatch.setattr(d1_client, "WORKER_AUTH", "dedicated-token")
    monkeypatch.setattr(d1_client, "_worker_batch_execute", fail_worker)
    monkeypatch.setattr(d1_client, "_raw_batch_execute", raw_transport)

    with pytest.raises(d1_client.D1DurableBatchRetryRequired, match="worker_only=true"):
        d1_client.batch_execute([("UPDATE strategy_mining_runs SET status = ? WHERE run_id = ?", ["error", "run-1"])])

    assert raw_called is False


def test_strategy_mining_modal_app_isolated_from_broad_cloudflare_secret():
    repo_root = Path(__file__).resolve().parents[2]
    dedicated = (repo_root / "ml-service" / "modal_strategy_mining_app.py").read_text(encoding="utf-8")
    legacy = (repo_root / "ml-service" / "modal_app.py").read_text(encoding="utf-8")

    assert 'modal.App(name="stockvision-strategy-mining"' in dedicated
    assert 'modal.Secret.from_name("stockvision-strategy-mining")' in dedicated
    assert 'modal.Secret.from_name("stockvision-finlab")' in dedicated
    assert 'modal.Secret.from_name("stockvision-modal-gcs-writer")' in dedicated
    assert 'setup_modal_container_env()' in dedicated
    assert '.add_local_dir(str(APP_DIR), remote_path="/root/app")' in dedicated
    assert "stockvision-cf" not in dedicated
    assert "CF_API_TOKEN" not in dedicated
    assert "STOCKVISION_AUTH_TOKEN" not in dedicated
    assert "def strategy_mining_research(payload" not in legacy

import pytest as _pytest_p0_routing  # noqa: E402
from services.pg_native_routing import (  # noqa: E402
    create_frozen_flow_routing as _create_frozen_flow_routing,
    flow_routing_scope as _flow_routing_scope,
)


@_pytest_p0_routing.fixture(autouse=True)
def _freeze_d1_routing_for_unit_tests():
    with _flow_routing_scope(_create_frozen_flow_routing({'research': "d1"})):
        yield
