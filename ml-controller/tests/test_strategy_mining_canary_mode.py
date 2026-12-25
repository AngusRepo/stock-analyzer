"""Tests for true zero-write canary mode in strategy-mining (board#597)."""
from __future__ import annotations

import argparse
import ast
import importlib
import json
import os
import re
import sys
import types
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "ml-controller"))
sys.path.insert(0, str(REPO_ROOT / "ml-service"))

import strategy_mining_job_main as job


def _sample_report() -> dict:
    return {
        "config": {"start_date": "2022-01-01", "end_date": "2026-12-11"},
        "rows": [
            {
                "candidate_id": "pymoo_nsga3_novelty_0001",
                "algorithm": "pymoo_nsga3_novelty",
                "status": "ok",
                "fitness": 1.42,
                "factor_ids": ["f_a", "f_b"],
                "weights": [0.5, 0.5],
                "novelty": 0.45,
                "similarity_novelty_penalty": 0.05,
                "max_similarity": 0.30,
                "deflated_sharpe": {"probability": 0.91},
                "finlab_confirm_gate": {"status": "pass"},
            },
            {
                "candidate_id": "pymoo_nsga3_novelty_0002",
                "algorithm": "pymoo_nsga3_novelty",
                "status": "ok",
                "fitness": 1.25,
                "factor_ids": ["f_a", "f_c"],
                "weights": [0.6, 0.4],
                "novelty": 0.50,
                "similarity_novelty_penalty": 0.03,
                "max_similarity": 0.25,
                "deflated_sharpe": {"probability": 0.88},
            },
        ],
        "finlab_confirm": [
            {
                "id": "alpha_miner_pymoo_nsga3_novelty_0001",
                "cagr": 0.25,
                "monthly_sharpe": 1.35,
                "max_drawdown": -0.12,
                "calmar": 2.08,
                "avg_turnover_proxy": 0.20,
            }
        ],
        "adaptive_strategy_families": {
            "eligible_count": 2,
            "family_count": 1,
            "evaluated_count": 2,
            "families": [
                {
                    "family_id": "fam_01",
                    "members": ["pymoo_nsga3_novelty_0001", "pymoo_nsga3_novelty_0002"],
                    "representative": {"candidate_id": "pymoo_nsga3_novelty_0001"},
                }
            ],
        },
        "summary": {"pymoo_nsga3_novelty": {"median_top10_novelty": 0.45, "pbo": {"pbo": 0.20}}},
        "multiple_testing": {
            "selection_start": "2023-01-01",
            "selection_end": "2026-06-30",
            "holdout_start": "2026-08-01",
            "holdout_end": "2026-12-11",
            "search_trials_raw": 32,
            "search_trials_effective": 12.0,
            "holdout_family_size": 1,
            "prior_holdout_family_size": 0,
        },
        "holdout_seal": {"status": "evaluated", "family_size": 1},
        "walk_forward_windows": {"train_start": "2023-01-01", "holdout_end": "2026-12-11"},
        "blocking_gates": [],
        "research_protocol": {"holdout_gate": {"holm_alpha": 0.05}},
        "factor_universe": {"eligible_count": 100},
        "runtime_seconds": 1.25,
    }


def _install_modal_stubs(monkeypatch):
    """Load ml-service/modal_strategy_mining_app.py with a pure-local fake modal SDK."""
    fake_modal = types.ModuleType("modal")

    class _FakeImage:
        @classmethod
        def debian_slim(cls, **_kwargs):
            return cls()

        def __getattr__(self, _name):
            return lambda *a, **k: self

    class _FakeApp:
        def __init__(self, **_kwargs):
            pass

        def function(self, **_kwargs):
            def decorator(fn):
                return fn

            return decorator

    class _FakeSecret:
        @staticmethod
        def from_name(name):
            return {"secret": name}

    fake_modal.Image = _FakeImage
    fake_modal.App = _FakeApp
    fake_modal.Secret = _FakeSecret
    monkeypatch.setitem(sys.modules, "modal", fake_modal)

    fake_runtime_env = types.ModuleType("app.runtime_env")
    fake_runtime_env.setup_modal_container_env = lambda: None
    monkeypatch.setitem(sys.modules, "app.runtime_env", fake_runtime_env)

    sys.modules.pop("modal_strategy_mining_app", None)
    return importlib.import_module("modal_strategy_mining_app")


class _FakeRecorder:
    def __init__(self, monkeypatch, *, report_factory=None, callback_status_code=200):
        self.d1_queries: list[tuple[str, list]] = []
        self.d1_executes: list[tuple[str, list]] = []
        self.d1_batches: list[list[tuple[str, list]]] = []
        self.gcs_preflights: list[dict] = []
        self.gcs_uploads: list[tuple[str, str, str]] = []
        self.callbacks: list[dict] = []
        self.alpha_args_seen: list[argparse.Namespace] = []
        self.local_dirs_seen: list[Path] = []
        self.callback_status_code = callback_status_code
        self._report_factory = report_factory or _sample_report

        monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.test")
        monkeypatch.setenv("STRATEGY_MINING_CALLBACK_TOKEN", "fake-callback-token")

        monkeypatch.setattr(job.d1_client, "query", self._query)
        monkeypatch.setattr(job.d1_client, "execute", self._execute)
        monkeypatch.setattr(job.d1_client, "batch_execute", self._batch_execute)
        monkeypatch.setattr(job, "_assert_runtime_files", lambda: None)
        monkeypatch.setattr(job, "_login_finlab", lambda: None)
        monkeypatch.setattr(job, "_load_alpha_miner", self._load_alpha)
        monkeypatch.setattr(job, "build_strategy_mining_evidence", lambda rows, **k: {
            "status": "pass",
            "candidate_evidence": {
                str(r.get("candidate_id")): {"status": "pass"}
                for r in rows
                if isinstance(r, dict) and r.get("candidate_id")
            },
        })
        monkeypatch.setattr(job.httpx, "post", self._httpx_post)

        orig_write_artifacts = job._write_artifacts

        def _spy_write_artifacts(run_id, output_dir, report):
            self.local_dirs_seen.append(Path(output_dir))
            return orig_write_artifacts(run_id, output_dir, report)

        monkeypatch.setattr(job, "_write_artifacts", _spy_write_artifacts)

        fake_preflight = types.ModuleType("app.gcs_preflight")
        fake_preflight.verify_gcs_object_lifecycle = self._verify_gcs_preflight
        monkeypatch.setitem(sys.modules, "app.gcs_preflight", fake_preflight)

        fake_storage_mod = types.ModuleType("google.cloud.storage")
        recorder = self

        class _FakeBlob:
            def __init__(self, bucket_name: str, blob_name: str):
                self._bucket_name = bucket_name
                self._blob_name = blob_name

            def upload_from_filename(self, filename: str, content_type: str = ""):
                recorder.gcs_uploads.append((self._bucket_name, self._blob_name, content_type))

        class _FakeBucket:
            def __init__(self, name: str):
                self.name = name

            def blob(self, blob_name: str):
                return _FakeBlob(self.name, blob_name)

        class _FakeClient:
            def bucket(self, name: str):
                return _FakeBucket(name)

        fake_storage_mod.Client = _FakeClient
        fake_cloud = types.ModuleType("google.cloud")
        fake_cloud.storage = fake_storage_mod
        fake_google = types.ModuleType("google")
        fake_google.cloud = fake_cloud
        monkeypatch.setitem(sys.modules, "google", fake_google)
        monkeypatch.setitem(sys.modules, "google.cloud", fake_cloud)
        monkeypatch.setitem(sys.modules, "google.cloud.storage", fake_storage_mod)

    def _query(self, sql, params=None, **_kwargs):
        self.d1_queries.append((sql, list(params or [])))
        return []

    def _execute(self, sql, params=None, **_kwargs):
        self.d1_executes.append((sql, list(params or [])))
        return {"ok": True}

    def _batch_execute(self, statements, **_kwargs):
        self.d1_batches.append([(sql, list(params)) for sql, params in statements])
        return {"success_count": len(statements)}

    def _verify_gcs_preflight(self, bucket, *, workload, run_id, prefix="health/preflight"):
        self.gcs_preflights.append({"bucket": bucket.name, "workload": workload, "run_id": run_id})
        return {"status": "pass", "bucket": bucket.name, "operations": ["create", "read", "delete"]}

    def _httpx_post(self, url, *, headers, content, timeout):
        payload = json.loads(content.decode("utf-8"))
        self.callbacks.append({"url": url, "payload": payload, "timeout": timeout})
        code = self.callback_status_code
        return SimpleNamespace(status_code=code, text='{"ok":true}' if code == 200 else '{"error":"conflict"}')

    def _load_alpha(self):
        recorder = self

        class _FakeAlpha:
            @staticmethod
            def _seed_from_date(end_date: str) -> int:
                return 12345

            @staticmethod
            def _apply_monthly_mining_config(args):
                return args

            @staticmethod
            def run(args):
                recorder.alpha_args_seen.append(argparse.Namespace(**vars(args)))
                return recorder._report_factory()

        return _FakeAlpha()

    @property
    def total_d1_writes(self) -> int:
        return len(self.d1_executes) + sum(len(batch) for batch in self.d1_batches)

    @property
    def total_gcs_writes(self) -> int:
        return len(self.gcs_preflights) + len(self.gcs_uploads)


def test_canary_mode_zero_d1_gcs_callback_writes_and_normal_mode_matches_main(monkeypatch, tmp_path):
    modal_app = _install_modal_stubs(monkeypatch)

    # 1) Canary mode: even with persist=True, GCS_BUCKET_NAME set, and callback returning 409.
    canary_rec = _FakeRecorder(monkeypatch, callback_status_code=409)
    canary_result = modal_app.strategy_mining_research({
        "canary": True,
        "persist": True,
        "run_date": "2026-12-11",
        "gcs_bucket_name": "test-bucket",
    })

    assert canary_result["status"] == "completed"
    assert canary_result["exit_code"] == 0
    assert canary_result["canary"] is True
    assert canary_result["run_id"].startswith("strategy-mining-canary-2026-12-11-")
    assert canary_rec.total_d1_writes == 0
    assert canary_rec.d1_executes == []
    assert canary_rec.d1_batches == []
    assert canary_rec.total_gcs_writes == 0
    assert canary_rec.gcs_preflights == []
    assert canary_rec.gcs_uploads == []
    assert canary_rec.callbacks == []
    # D1 reads still execute normally (adaptive previous run + prior multiple-testing runs).
    assert len(canary_rec.d1_queries) >= 2
    assert any("FROM strategy_mining_runs" in sql for sql, _ in canary_rec.d1_queries)
    # Local temp directory was used and cleaned up on exit.
    assert len(canary_rec.local_dirs_seen) == 1
    assert not canary_rec.local_dirs_seen[0].exists()
    # Small default canary parameters were applied.
    seen_args = canary_rec.alpha_args_seen[0]
    assert seen_args.pymoo_population == job.CANARY_DEFAULT_PYMOO_POPULATION
    assert seen_args.pymoo_generations == job.CANARY_DEFAULT_PYMOO_GENERATIONS
    assert seen_args.finlab_confirm_top_n == job.CANARY_DEFAULT_FINLAB_CONFIRM_TOP_N

    # 2) Normal mode (canary=False): exact same write sequence as origin/main (W1..W6 + 4 ledger tables).
    normal_rec = _FakeRecorder(monkeypatch, callback_status_code=200)
    normal_out_dir = tmp_path / "normal_out"
    normal_result = modal_app.strategy_mining_research({
        "canary": False,
        "persist": True,
        "run_date": "2026-12-11",
        "run_id": "strategy-mining-2026-12-11-normal",
        "gcs_bucket_name": "test-bucket",
        "output_dir": str(normal_out_dir),
    })

    assert normal_result == {
        "status": "completed",
        "exit_code": 0,
        "backend": "modal",
        "run_id": "strategy-mining-2026-12-11-normal",
    }
    assert "canary" not in normal_result
    assert "canary_summary" not in normal_result
    # W1 (INSERT), W2 (mark search started), W3 (completed UPDATE)
    assert len(normal_rec.d1_executes) == 3
    assert "INSERT OR REPLACE INTO strategy_mining_runs" in normal_rec.d1_executes[0][0]
    assert "UPDATE strategy_mining_runs SET telemetry_json = ?" in normal_rec.d1_executes[1][0]
    assert "UPDATE strategy_mining_runs" in normal_rec.d1_executes[2][0]
    assert normal_rec.d1_executes[2][1][0] == "completed"
    # 4 ledger tables (candidates, backtests, candidate_similarity, promotion_packets)
    batch_sqls = [sql for batch in normal_rec.d1_batches for sql, _ in batch]
    assert any("strategy_mining_candidates" in sql for sql in batch_sqls)
    assert any("strategy_backtest_results" in sql for sql in batch_sqls)
    assert any("strategy_similarity_matrix" in sql for sql in batch_sqls)
    assert any("strategy_promotion_ledger" in sql for sql in batch_sqls)
    # W4 (GCS preflight) + W5 (4 GCS artifacts)
    assert len(normal_rec.gcs_preflights) == 1
    assert len(normal_rec.gcs_uploads) == 4
    # W6 (Worker callback)
    assert len(normal_rec.callbacks) == 1
    assert normal_rec.callbacks[0]["payload"]["status"] == "success"
    # Normal defaults preserved (not shrunk by canary).
    normal_args = normal_rec.alpha_args_seen[0]
    assert normal_args.pymoo_population != job.CANARY_DEFAULT_PYMOO_POPULATION


def test_canary_error_paths_write_zero_d1_gcs_callback(monkeypatch):
    modal_app = _install_modal_stubs(monkeypatch)

    # Failure during alpha.run (compute/backtest stage)
    def boom_report():
        raise RuntimeError("adjusted_close_missing")

    rec_compute = _FakeRecorder(monkeypatch, report_factory=boom_report, callback_status_code=409)
    res_compute = modal_app.strategy_mining_research({
        "canary": True,
        "run_date": "2026-12-11",
        "gcs_bucket_name": "test-bucket",
    })
    assert res_compute["status"] == "error"
    assert res_compute["exit_code"] == 1
    assert rec_compute.total_d1_writes == 0
    assert rec_compute.total_gcs_writes == 0
    assert rec_compute.callbacks == []
    assert res_compute["canary_summary"]["status"] == "failed"
    assert res_compute["canary_summary"]["checks"]["search_and_backtest"] == "fail"
    assert "adjusted_close_missing" in res_compute["canary_summary"]["error"]

    # Failure during setup/login stage
    rec_login = _FakeRecorder(monkeypatch, callback_status_code=409)
    monkeypatch.setattr(job, "_login_finlab", lambda: (_ for _ in ()).throw(RuntimeError("finlab_login_failed")))
    res_login = modal_app.strategy_mining_research({
        "canary": True,
        "run_date": "2026-12-11",
        "gcs_bucket_name": "test-bucket",
    })
    assert res_login["status"] == "error"
    assert res_login["exit_code"] == 1
    assert rec_login.total_d1_writes == 0
    assert rec_login.total_gcs_writes == 0
    assert rec_login.callbacks == []
    assert res_login["canary_summary"]["status"] == "failed"
    assert res_login["canary_summary"]["checks"]["runtime_files"] == "pass"
    assert res_login["canary_summary"]["checks"]["finlab_login"] == "fail"


def test_centralized_d1_gcs_and_callback_guards_raise_in_canary_mode(monkeypatch, tmp_path):
    rec = _FakeRecorder(monkeypatch)
    monkeypatch.setenv("STRATEGY_MINING_CANARY", "1")
    report = _sample_report()

    # Every D1 write entrypoint routes through _d1_writer and raises CanaryWriteBlockedError.
    with pytest.raises(job.CanaryWriteBlockedError, match="d1_write_blocked:execute"):
        job._insert_run("canary-1", "2026-12-11", "monthly", argparse.Namespace(seed=1))
    with pytest.raises(job.CanaryWriteBlockedError, match="d1_write_blocked:execute"):
        job._mark_search_started("canary-1", {"started_at": "t"})
    with pytest.raises(job.CanaryWriteBlockedError, match="d1_write_blocked:execute"):
        job._update_run("canary-1", status="error", telemetry={"error": "boom"}, started={})
    with pytest.raises(job.CanaryWriteBlockedError, match="d1_write_blocked:batch_execute"):
        job._persist_candidates("canary-1", report, execute=True)
    with pytest.raises(job.CanaryWriteBlockedError, match="d1_write_blocked:batch_execute"):
        job._persist_backtests("canary-1", report, execute=True)
    with pytest.raises(job.CanaryWriteBlockedError, match="d1_write_blocked:batch_execute"):
        job._persist_candidate_similarity("canary-1", report, execute=True)
    with pytest.raises(job.CanaryWriteBlockedError, match="d1_write_blocked:batch_execute"):
        job._persist_promotion_packets("canary-1", report, execute=True)

    # _supersede_stale_attempt_rows with stale rows also routes through _d1_writer and raises.
    monkeypatch.setattr(job.d1_client, "query", lambda sql, params=None, **k: [{"candidate_id": "canary-1__old"}])
    with pytest.raises(job.CanaryWriteBlockedError, match="d1_write_blocked:batch_execute"):
        job._supersede_stale_attempt_rows("canary-1", {"candidates": {"statements": []}})

    # Direct proxy bypasses (fresh instance or unpatched module proxy) MUST also hard-block in canary mode (#639 S2).
    client_for_domain_calls: list[object] = []
    monkeypatch.setattr(job, "client_for_domain", lambda domain: client_for_domain_calls.append(domain))
    fresh_proxy = job._ResearchD1ClientProxy()
    with pytest.raises(job.CanaryWriteBlockedError, match="strategy_mining_canary_d1_write_blocked:proxy_execute"):
        fresh_proxy.execute("INSERT INTO strategy_mining_runs(run_id) VALUES (?)", ["canary-bypass"])
    with pytest.raises(job.CanaryWriteBlockedError, match="strategy_mining_canary_d1_write_blocked:proxy_batch_execute"):
        fresh_proxy.batch_execute([("INSERT INTO strategy_mining_runs(run_id) VALUES (?)", ["canary-bypass"])])
    with pytest.raises(
        job.CanaryWriteBlockedError,
        match="strategy_mining_canary_d1_write_blocked:proxy_atomic_batch_execute",
    ):
        fresh_proxy.atomic_batch_execute([("INSERT INTO strategy_mining_runs(run_id) VALUES (?)", ["canary-bypass"])])
    assert client_for_domain_calls == []

    # Centralized GCS upload helper and Worker callback helper also hard-block in canary mode.
    sample_file = tmp_path / "dummy.json"
    sample_file.write_text("{}", encoding="utf-8")
    with pytest.raises(job.CanaryWriteBlockedError, match="gcs_write_blocked"):
        job._upload_artifacts_to_gcs("test-bucket", "prefix", {"json": str(sample_file)})
    with pytest.raises(job.CanaryWriteBlockedError, match="callback_blocked"):
        job._callback_worker_scheduler({"task": "monthly-strategy-mining", "status": "success"})

    assert rec.total_d1_writes == 0
    assert rec.total_gcs_writes == 0
    assert rec.callbacks == []


def test_source_contract_routes_all_d1_writes_through_centralized_writer():
    source = Path(job.__file__).read_text(encoding="utf-8")
    modal_source = (REPO_ROOT / "ml-service" / "modal_strategy_mining_app.py").read_text(encoding="utf-8")
    tree = ast.parse(source)

    # 1 & 2 (Board #639 S2): AST-level enforcement for centralized D1 writer, proxy isolation, and raw client bans.
    counts = _assert_d1_writes_routed_through_centralized_writer(
        source,
        filename="ml-controller/strategy_mining_job_main.py",
        allow_writer_and_proxy=True,
    )
    assert counts["writer_execute"] == 3
    assert counts["writer_batch_execute"] == 5
    assert counts["proxy_client_for_domain"] == 4
    modal_counts = _assert_d1_writes_routed_through_centralized_writer(
        modal_source,
        filename="ml-service/modal_strategy_mining_app.py",
        allow_writer_and_proxy=False,
    )
    assert modal_counts == {"writer_execute": 0, "writer_batch_execute": 0, "proxy_client_for_domain": 0}

    # 3. All httpx.* usage (and S1 banned network / dynamic-import bypasses) enforced across both files.
    assert _assert_httpx_only_in_callback(
        source, filename="ml-controller/strategy_mining_job_main.py", allowed_fn="_callback_worker_scheduler"
    ) == 1
    assert _assert_httpx_only_in_callback(
        modal_source, filename="ml-service/modal_strategy_mining_app.py", allowed_fn=None
    ) == 0
    job_s1_counts = _assert_no_disallowed_network_or_dynamic_imports(
        source,
        filename="ml-controller/strategy_mining_job_main.py",
        allowed_sys_modules_store_fn="_load_alpha_miner",
        allowed_request_fn="_gcs_credentials_preflight",
        allowed_importlib_util_fn="_load_alpha_miner",
    )
    assert job_s1_counts == {
        "sys_modules_stores": 1,
        "request_imports": 1,
        "request_uses": 1,
        "importlib_util_attrs": 2,
        "exec_module_uses": 1,
    }
    _assert_no_disallowed_network_or_dynamic_imports(
        modal_source,
        filename="ml-service/modal_strategy_mining_app.py",
        allowed_import_module_literals=frozenset({"strategy_mining_job_main"}),
    )

    # 4. storage.Client( may appear ONLY inside _upload_artifacts_to_gcs or the `if not canary:` preflight block.
    storage_client_lines: list[int] = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "Client"
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "storage"
        ):
            storage_client_lines.append(node.lineno)
    assert len(storage_client_lines) == 2

    upload_fn = next(
        n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_upload_artifacts_to_gcs"
    )
    run_fn = next(
        n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_run_strategy_mining"
    )
    canary_guard_ifs = [
        n
        for n in ast.walk(run_fn)
        if isinstance(n, ast.If)
        and isinstance(n.test, ast.UnaryOp)
        and isinstance(n.test.op, ast.Not)
        and isinstance(n.test.operand, ast.Name)
        and n.test.operand.id == "canary"
    ]
    assert canary_guard_ifs, "expected `if not canary:` guard block in _run_strategy_mining"
    for lineno in storage_client_lines:
        in_upload = upload_fn.lineno <= lineno <= (upload_fn.end_lineno or upload_fn.lineno)
        in_preflight_guard = any(
            guard.lineno <= lineno <= (guard.end_lineno or guard.lineno) for guard in canary_guard_ifs
        )
        assert in_upload or in_preflight_guard, f"unguarded storage.Client() at line {lineno}"


def test_canary_enforces_completion_telemetry_compaction_and_size_check_without_writes(monkeypatch):
    modal_app = _install_modal_stubs(monkeypatch)

    # Oversized completion telemetry (> 100 KB after compaction) must fail canary with zero writes.
    def huge_blocking_gates_report():
        rep = _sample_report()
        rep["blocking_gates"] = ["gate_" + ("z" * 120_000)]
        return rep

    rec_big = _FakeRecorder(monkeypatch, report_factory=huge_blocking_gates_report, callback_status_code=409)
    res_big = modal_app.strategy_mining_research({
        "canary": True,
        "persist": False,
        "run_date": "2026-12-11",
        "gcs_bucket_name": "test-bucket",
    })
    assert res_big["status"] == "error"
    assert res_big["exit_code"] == 1
    assert rec_big.total_d1_writes == 0
    assert rec_big.total_gcs_writes == 0
    assert rec_big.callbacks == []
    assert res_big["canary_summary"]["checks"]["d1_param_size_check"] == "pass"
    assert res_big["canary_summary"]["checks"]["completion_telemetry"] == "fail"
    assert "strategy_mining_completion_summary_too_large" in res_big["canary_summary"]["error"]

    # Normal-sized report passes completion_telemetry compaction and records compacted byte size.
    rec_ok = _FakeRecorder(monkeypatch, callback_status_code=409)
    res_ok = modal_app.strategy_mining_research({
        "canary": True,
        "persist": False,
        "run_date": "2026-12-11",
        "gcs_bucket_name": "test-bucket",
    })
    assert res_ok["status"] == "completed"
    assert res_ok["exit_code"] == 0
    assert rec_ok.total_d1_writes == 0
    assert rec_ok.total_gcs_writes == 0
    assert rec_ok.callbacks == []
    assert res_ok["canary_summary"]["checks"]["completion_telemetry"] == "pass"
    assert res_ok["canary_summary"]["counts"]["completion_telemetry_bytes"] > 0


def test_normal_mode_frozen_clock_golden_parity(monkeypatch, tmp_path):
    """SPEC 2.1 frozen-clock golden parity: locks exact normal-mode D1/GCS/callback payloads."""
    modal_app = _install_modal_stubs(monkeypatch)
    fixed_dt = datetime(2026, 12, 11, 10, 0, 0, tzinfo=ZoneInfo("Asia/Taipei"))
    fixed_ts = fixed_dt.timestamp()

    monkeypatch.setattr(job, "_now_tw", lambda: fixed_dt)
    monkeypatch.setattr(job.time, "time", lambda: fixed_ts)
    monkeypatch.setattr(job.time, "monotonic", lambda: 100.0)
    for name in (
        "STRATEGY_MINING_START_DATE",
        "STRATEGY_MINING_END_DATE",
        "STRATEGY_MINING_TRAIN_START",
        "STRATEGY_MINING_TRAIN_END",
        "STRATEGY_MINING_VALIDATION_START",
        "STRATEGY_MINING_VALIDATION_END",
        "STRATEGY_MINING_HOLDOUT_START",
        "STRATEGY_MINING_HOLDOUT_END",
        "STRATEGY_MINING_UNIVERSE",
        "STRATEGY_MINING_TOP_K",
        "STRATEGY_MINING_MAX_SYMBOLS",
        "STRATEGY_MINING_RESAMPLE",
        "STRATEGY_MINING_POSITION_LIMIT",
        "STRATEGY_MINING_TRADE_AT_PRICE",
        "STRATEGY_MINING_WINDOW_MODE",
        "STRATEGY_MINING_SEED",
        "STRATEGY_MINING_PYMOO_POPULATION",
        "STRATEGY_MINING_PYMOO_GENERATIONS",
        "STRATEGY_MINING_FINLAB_CONFIRM_TOP_N",
    ):
        monkeypatch.delenv(name, raising=False)

    rec = _FakeRecorder(monkeypatch, callback_status_code=200)
    out_dir = tmp_path / "golden_normal"
    run_id = "strategy-mining-2026-12-11-golden"
    result = modal_app.strategy_mining_research({
        "persist": True,
        "run_date": "2026-12-11",
        "run_id": run_id,
        "gcs_bucket_name": "golden-bucket",
        "output_dir": str(out_dir),
    })

    # Modal return shape matches origin/main verbatim.
    assert result == {
        "status": "completed",
        "exit_code": 0,
        "backend": "modal",
        "run_id": run_id,
    }

    # Exact 3 D1 execute writes: W1 INSERT, W2 search_started_at UPDATE, W3 completed UPDATE.
    assert len(rec.d1_executes) == 3
    w1_sql, w1_params = rec.d1_executes[0]
    assert "INSERT OR REPLACE INTO strategy_mining_runs" in w1_sql
    assert w1_params[0:4] == [run_id, "2026-12-11", "monthly", "pymoo_nsga3_novelty"]
    assert json.loads(w1_params[9]) == {
        "started_at": "2026-12-11T10:00:00+08:00",
        "attempt_protocol": job.ATTEMPT_PROTOCOL,
    }

    w2_sql, w2_params = rec.d1_executes[1]
    assert w2_sql == "UPDATE strategy_mining_runs SET telemetry_json = ?, updated_at = CURRENT_TIMESTAMP WHERE run_id = ?"
    assert w2_params == [
        json.dumps(
            {
                "started_at": "2026-12-11T10:00:00+08:00",
                "attempt_protocol": job.ATTEMPT_PROTOCOL,
                "search_started_at": "2026-12-11T10:00:00+08:00",
            },
            ensure_ascii=False,
            separators=(",", ":"),
        ),
        run_id,
    ]

    w3_sql, w3_params = rec.d1_executes[2]
    assert "UPDATE strategy_mining_runs" in w3_sql
    assert w3_params[0] == "completed"
    assert w3_params[2] == run_id
    w3_telemetry = json.loads(w3_params[1])
    assert w3_telemetry["schema_version"] == "strategy-mining-completion-summary-v2"
    assert w3_telemetry["completed_at"] == "2026-12-11T10:00:00+08:00"
    assert w3_telemetry["runtime_seconds"] == 0.0
    assert w3_telemetry["attempt_protocol"] == job.ATTEMPT_PROTOCOL
    assert w3_telemetry["search_started_at"] == "2026-12-11T10:00:00+08:00"
    assert w3_telemetry["full_report"] == f"gs://golden-bucket/strategy_mining/monthly/2026-12-11/{run_id}/{run_id}.json"
    assert w3_telemetry["ledger"] == {
        "candidates": {"selected": 2, "batch": {"success_count": 2}},
        "backtests": {"selected": 1, "inserted": 1, "updated": 0, "batch": {"success_count": 1}},
        "candidate_similarity": {"selected": 1, "batch": {"success_count": 1}},
        "promotion_packets": {"selected": 1, "batch": {"success_count": 1}},
        "superseded_by_retry": {"candidates": 0, "backtests": 0, "promotion_packets": 0, "batch": {}},
    }

    # Exact 4 ledger batches (5 total statements in deterministic order).
    assert [len(batch) for batch in rec.d1_batches] == [2, 1, 1, 1]
    assert [params[0] for _sql, params in rec.d1_batches[0]] == [
        f"{run_id}__pymoo_nsga3_novelty_0001",
        f"{run_id}__pymoo_nsga3_novelty_0002",
    ]
    assert rec.d1_batches[1][0][1][0:2] == [f"{run_id}__pymoo_nsga3_novelty_0001", run_id]
    assert rec.d1_batches[2][0][1][0:3] == [
        run_id,
        f"{run_id}__pymoo_nsga3_novelty_0001",
        f"{run_id}__pymoo_nsga3_novelty_0002",
    ]
    assert rec.d1_batches[3][0][1][0:5] == [
        f"{run_id}__pymoo_nsga3_novelty_0001__challenger_packet",
        f"{run_id}__pymoo_nsga3_novelty_0001",
        run_id,
        "challenger_candidate",
        "auto_research_gate_passed_pending_review",
    ]

    # Exact GCS preflight + 4 artifact uploads.
    assert rec.gcs_preflights == [{"bucket": "golden-bucket", "workload": "strategy-mining", "run_id": run_id}]
    assert rec.gcs_uploads == [
        ("golden-bucket", f"strategy_mining/monthly/2026-12-11/{run_id}/{run_id}.json", "application/json"),
        ("golden-bucket", f"strategy_mining/monthly/2026-12-11/{run_id}/{run_id}_rows.csv", "text/csv"),
        ("golden-bucket", f"strategy_mining/monthly/2026-12-11/{run_id}/{run_id}_finlab_confirm.csv", "text/csv"),
        ("golden-bucket", f"strategy_mining/monthly/2026-12-11/{run_id}/{run_id}_summary.json", "application/json"),
    ]

    # Exact Worker callback payload.
    assert rec.callbacks == [
        {
            "url": "https://worker.example.test/api/internal/strategy-mining/callback",
            "timeout": 15.0,
            "payload": {
                "task": "monthly-strategy-mining",
                "status": "success",
                "summary": f"monthly Pymoo strategy mining success run_id={run_id} backend=modal",
                "duration_ms": 0,
                "run_id": run_id,
                "run_date": "2026-12-11",
                "metadata": {"cadence": "monthly", "backend": "modal"},
            },
        }
    ]


def test_canary_enforces_d1_param_size_check_without_writing(monkeypatch):
    modal_app = _install_modal_stubs(monkeypatch)

    def oversized_report():
        rep = _sample_report()
        rep["rows"][0]["selection"] = {"huge_blob": "x" * (job.D1_MAX_STRING_PARAM_CHARS + 5000)}
        return rep

    rec = _FakeRecorder(monkeypatch, report_factory=oversized_report, callback_status_code=409)
    result = modal_app.strategy_mining_research({
        "canary": True,
        "persist": False,
        "run_date": "2026-12-11",
        "gcs_bucket_name": "test-bucket",
    })

    assert result["status"] == "error"
    assert result["exit_code"] == 1
    assert rec.total_d1_writes == 0
    assert rec.total_gcs_writes == 0
    assert rec.callbacks == []
    summary = result["canary_summary"]
    assert summary["status"] == "failed"
    assert summary["checks"]["d1_param_size_check"] == "fail"
    assert summary["error_type"] == "RuntimeError"
    assert "strategy_mining_d1_param_too_large" in summary["error"]


def test_modal_entrypoint_canary_payload_parsing_and_env_isolation(monkeypatch):
    modal_app = _install_modal_stubs(monkeypatch)
    rec = _FakeRecorder(monkeypatch)

    # Explicit overrides win over canary defaults, and string "true" parses cleanly.
    res = modal_app.strategy_mining_research({
        "canary": "true",
        "run_date": "2026-12-11",
        "pymoo_population": 20,
        "pymoo_generations": 3,
        "finlab_confirm_top_n": 1,
    })
    assert res["exit_code"] == 0
    assert res["canary"] is True
    assert rec.alpha_args_seen[0].pymoo_population == 20
    assert rec.alpha_args_seen[0].pymoo_generations == 3
    assert rec.alpha_args_seen[0].finlab_confirm_top_n == 1
    assert os.environ.get("STRATEGY_MINING_CANARY") is None

    # Invalid boolean string fails closed.
    with pytest.raises(ValueError, match="invalid_boolean_payload"):
        modal_app.strategy_mining_research({"canary": "maybe"})

    # String "false" does NOT trigger canary mode.
    rec_normal = _FakeRecorder(monkeypatch)
    res_false = modal_app.strategy_mining_research({
        "canary": "false",
        "run_date": "2026-12-11",
        "run_id": "normal-after-canary",
    })
    assert res_false["exit_code"] == 0
    assert "canary" not in res_false
    assert len(rec_normal.d1_executes) == 3
    assert len(rec_normal.callbacks) == 1


def test_canary_summary_schema_contract(monkeypatch, capsys):
    modal_app = _install_modal_stubs(monkeypatch)
    _FakeRecorder(monkeypatch, callback_status_code=409)

    result = modal_app.strategy_mining_research({
        "canary": True,
        "run_date": "2026-12-11",
        "run_id": "strategy-mining-canary-schema-1",
        "gcs_bucket_name": "test-bucket",
    })

    assert result["exit_code"] == 0
    summary = result["canary_summary"]
    assert isinstance(summary, dict)

    # Stdout JSON line matches returned canary_summary.
    stdout_lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    printed = json.loads(stdout_lines[-1])
    assert printed == summary

    # Top-level schema
    required_top_keys = {
        "schema_version",
        "canary",
        "status",
        "run_id",
        "run_date",
        "cadence",
        "backend",
        "completed_at",
        "runtime_seconds",
        "stage_durations_seconds",
        "memory_peak_mb",
        "counts",
        "checks",
        "params",
        "blocking_gates",
    }
    assert required_top_keys.issubset(summary.keys())
    assert summary["schema_version"] == "strategy-mining-canary-summary-v1"
    assert summary["canary"] is True
    assert summary["status"] == "passed"
    assert summary["run_id"] == "strategy-mining-canary-schema-1"
    assert summary["run_date"] == "2026-12-11"
    assert summary["cadence"] == "monthly"
    assert summary["backend"] == "modal"
    assert isinstance(summary["runtime_seconds"], (int, float)) and summary["runtime_seconds"] >= 0
    assert isinstance(summary["memory_peak_mb"], (int, float)) and summary["memory_peak_mb"] > 0

    # Stage durations
    expected_stages = {
        "runtime_files",
        "finlab_login",
        "load_alpha_miner",
        "build_args",
        "prior_ledger_read",
        "alpha_run",
        "research_evidence",
        "local_artifacts",
        "d1_param_size_check",
        "completion_telemetry",
    }
    assert expected_stages == set(summary["stage_durations_seconds"].keys())
    for stage, duration in summary["stage_durations_seconds"].items():
        assert isinstance(duration, (int, float)) and duration >= 0, stage

    # Counts
    counts = summary["counts"]
    assert counts["evaluated_rows"] == 2
    assert counts["ok_rows"] == 2
    assert counts["finlab_confirm_rows"] == 1
    assert counts["family_count"] == 1
    assert counts["prior_runs_read"] == 0
    assert counts["local_artifact_files"] == 4
    assert counts["planned_d1_statements"] == {
        "candidates": 2,
        "backtests": 1,
        "candidate_similarity": 1,
        "promotion_packets": 1,
    }
    assert isinstance(counts["max_d1_string_param_chars"], int) and counts["max_d1_string_param_chars"] > 0
    assert isinstance(counts["completion_telemetry_bytes"], int) and counts["completion_telemetry_bytes"] > 0

    # Checks
    expected_checks = {
        "runtime_files",
        "finlab_login",
        "alpha_miner_import",
        "search_and_backtest",
        "research_evidence",
        "local_temp_artifacts",
        "d1_param_size_check",
        "completion_telemetry",
        "d1_zero_write",
        "gcs_zero_write",
        "worker_callback_skipped",
    }
    assert set(summary["checks"].keys()) == expected_checks
    assert all(val == "pass" for val in summary["checks"].values())

    # Params & round-trip JSON cleanliness
    assert summary["params"]["pymoo_population"] == job.CANARY_DEFAULT_PYMOO_POPULATION
    assert summary["params"]["pymoo_generations"] == job.CANARY_DEFAULT_PYMOO_GENERATIONS
    assert json.loads(json.dumps(summary)) == summary


_SELECT_PREFIX_RE = re.compile(r"^SELECT\s+", re.IGNORECASE)
_WRITE_SQL_KEYWORD_RE = re.compile(
    r"\b(INSERT|UPDATE|DELETE|REPLACE|DROP|ALTER|CREATE|PRAGMA|ATTACH|DETACH|VACUUM)\b",
    re.IGNORECASE,
)


def _extract_static_sql_prefix(expr: ast.expr) -> str | None:
    """Return the statically guaranteed leading SQL string literal, or None if dynamic."""
    if isinstance(expr, ast.Constant) and isinstance(expr.value, str):
        return expr.value
    if isinstance(expr, ast.JoinedStr):
        if expr.values and isinstance(expr.values[0], ast.Constant) and isinstance(expr.values[0].value, str):
            return expr.values[0].value
        return None
    if isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.Add):
        return _extract_static_sql_prefix(expr.left)
    return None


def _iter_static_string_literals(expr: ast.expr) -> list[str]:
    return [
        node.value
        for node in ast.walk(expr)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ]


def _assert_query_calls_are_select_only(
    source: str,
    *,
    filename: str,
    allow_proxy_class: str | None = None,
) -> int:
    """Assert every *.query(...) call in source executes a statically-proven SELECT-only SQL string."""
    tree = ast.parse(source, filename=filename)
    allowed_proxy_query_fn: ast.FunctionDef | None = None
    if allow_proxy_class is not None:
        for top in tree.body:
            if isinstance(top, ast.ClassDef) and top.name == allow_proxy_class:
                for member in top.body:
                    if isinstance(member, ast.FunctionDef) and member.name == "query":
                        allowed_proxy_query_fn = member
                        break

    parents: dict[ast.AST, ast.AST] = {}
    for parent in ast.walk(tree):
        for child in ast.iter_child_nodes(parent):
            parents[child] = parent

    checked = 0
    proxy_passthroughs = 0

    def _visit(node: ast.AST, in_proxy_query: bool) -> None:
        nonlocal checked, proxy_passthroughs
        now_in_proxy = in_proxy_query or (allowed_proxy_query_fn is not None and node is allowed_proxy_query_fn)
        if isinstance(node, ast.Attribute) and node.attr == "query" and not now_in_proxy:
            parent = parents.get(node)
            if not (isinstance(parent, ast.Call) and parent.func is node):
                raise AssertionError(
                    f"{filename}:{node.lineno}: uncalled '.query' attribute reference disallowed ({ast.unparse(node)})"
                )
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "getattr"
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and node.args[1].value == "query"
        ):
            raise AssertionError(f"{filename}:{node.lineno}: getattr(..., 'query') disallowed")
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "query":
            if now_in_proxy:
                proxy_passthroughs += 1
                if proxy_passthroughs > 1:
                    raise AssertionError(f"{filename}:{node.lineno}: unexpected extra .query() in {allow_proxy_class}")
                is_passthrough = (
                    len(node.args) == 1
                    and isinstance(node.args[0], ast.Starred)
                    and len(node.keywords) == 1
                    and node.keywords[0].arg is None
                )
                if not is_passthrough:
                    raise AssertionError(
                        f"{filename}:{node.lineno}: {allow_proxy_class}.query must pass through (*args, **kwargs)"
                    )
            else:
                sql_arg: ast.expr | None = None
                if node.args:
                    if isinstance(node.args[0], ast.Starred):
                        raise AssertionError(f"{filename}:{node.lineno}: starred *args disallowed in .query()")
                    sql_arg = node.args[0]
                else:
                    for kw in node.keywords:
                        if kw.arg == "sql":
                            sql_arg = kw.value
                            break
                if sql_arg is None:
                    raise AssertionError(f"{filename}:{node.lineno}: .query() missing static SQL argument")
                prefix = _extract_static_sql_prefix(sql_arg)
                if prefix is None:
                    raise AssertionError(
                        f"{filename}:{node.lineno}: .query() SQL must start with a static string literal "
                        f"(got {ast.unparse(sql_arg)})"
                    )
                if not _SELECT_PREFIX_RE.match(prefix.lstrip()):
                    raise AssertionError(
                        f"{filename}:{node.lineno}: .query() SQL must start with SELECT (got {prefix.strip()[:40]!r})"
                    )
                for fragment in _iter_static_string_literals(sql_arg):
                    if ";" in fragment:
                        raise AssertionError(
                            f"{filename}:{node.lineno}: semicolon disallowed in .query() SQL ({fragment!r})"
                        )
                    match = _WRITE_SQL_KEYWORD_RE.search(fragment)
                    if match:
                        raise AssertionError(
                            f"{filename}:{node.lineno}: write SQL keyword {match.group(0)!r} disallowed in .query()"
                        )
                checked += 1
        for child in ast.iter_child_nodes(node):
            _visit(child, now_in_proxy)

    _visit(tree, False)
    return checked


def _assert_httpx_only_in_callback(
    source: str,
    *,
    filename: str,
    allowed_fn: str | None = None,
) -> int:
    """Assert all httpx imports/references/calls appear only inside the top-level allowed_fn."""
    tree = ast.parse(source, filename=filename)
    httpx_aliases: set[str] = {"httpx"}

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "httpx" or alias.name.startswith("httpx."):
                    if allowed_fn is None:
                        raise AssertionError(f"{filename}:{node.lineno}: httpx import disallowed")
                    httpx_aliases.add(alias.asname or alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom):
            if node.module == "httpx" or (node.module or "").startswith("httpx."):
                raise AssertionError(
                    f"{filename}:{node.lineno}: 'from {node.module} import ...' disallowed "
                    f"(use httpx.* exclusively inside {allowed_fn or '<none>'})"
                )

    allowed_fn_node: ast.FunctionDef | ast.AsyncFunctionDef | None = None
    if allowed_fn is not None:
        for top in tree.body:
            if isinstance(top, (ast.FunctionDef, ast.AsyncFunctionDef)) and top.name == allowed_fn:
                allowed_fn_node = top
                break
        if allowed_fn_node is None:
            raise AssertionError(f"{filename}: expected top-level function {allowed_fn}")

    allowed_refs = 0

    def _visit(node: ast.AST, in_allowed_fn: bool) -> None:
        nonlocal allowed_refs
        now_in_allowed = in_allowed_fn or (allowed_fn_node is not None and node is allowed_fn_node)
        if isinstance(node, ast.Name) and node.id in httpx_aliases:
            if not now_in_allowed:
                raise AssertionError(
                    f"{filename}:{node.lineno}: httpx reference {node.id!r} outside {allowed_fn or '<none>'}"
                )
            allowed_refs += 1
        elif isinstance(node, ast.Attribute) and node.attr == "httpx":
            if not now_in_allowed:
                raise AssertionError(
                    f"{filename}:{node.lineno}: attribute access '.httpx' outside {allowed_fn or '<none>'}"
                )
            allowed_refs += 1
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "getattr"
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and node.args[1].value == "httpx"
            and not now_in_allowed
        ):
            raise AssertionError(
                f"{filename}:{node.lineno}: getattr(..., 'httpx') outside {allowed_fn or '<none>'}"
            )
        for child in ast.iter_child_nodes(node):
            _visit(child, now_in_allowed)

    _visit(tree, False)
    return allowed_refs


_BANNED_NETWORK_MODULES = ("requests", "urllib", "urllib3", "http", "aiohttp", "socket")
_D1_WRITE_ATTRS = frozenset({
    "execute",
    "batch_execute",
    "atomic_batch_execute",
    "_post",
    "_post_raw",
    "_raw_batch_execute",
    "_worker_batch_execute",
})
_BANNED_REFLECTION_ATTRS = _D1_WRITE_ATTRS | frozenset({
    "query",
    "httpx",
    "modules",
    "import_module",
    "find_spec",
    "exec_module",
    "spec_from_file_location",
    "module_from_spec",
    "Request",
})


def _matches_module_prefix(name: str, prefixes: tuple[str, ...]) -> str | None:
    for prefix in prefixes:
        if name == prefix or name.startswith(prefix + "."):
            return prefix
    return None


def _assert_no_disallowed_network_or_dynamic_imports(
    source: str,
    *,
    filename: str,
    allowed_import_module_literals: frozenset[str] = frozenset(),
    allowed_sys_modules_store_fn: str | None = None,
    allowed_request_fn: str | None = None,
    allowed_importlib_util_fn: str | None = None,
) -> dict[str, int]:
    """Board #639 S1 + CR F1a–d: ban alternate HTTP/socket libraries, AuthorizedSession, dynamic imports,
    sys.modules reads/aliases, unlocated Request/importlib.util uses, and import_module aliases."""
    tree = ast.parse(source, filename=filename)
    sys_aliases: set[str] = set()
    import_module_aliases: set[str] = set()
    importlib_aliases: set[str] = set()
    importlib_util_aliases: set[str] = set()

    def _find_top_fn(fn_name: str | None) -> ast.FunctionDef | ast.AsyncFunctionDef | None:
        if fn_name is None:
            return None
        for top in tree.body:
            if isinstance(top, (ast.FunctionDef, ast.AsyncFunctionDef)) and top.name == fn_name:
                return top
        return None

    allowed_store_fn_node = _find_top_fn(allowed_sys_modules_store_fn)
    allowed_request_fn_node = _find_top_fn(allowed_request_fn)
    allowed_importlib_util_fn_node = _find_top_fn(allowed_importlib_util_fn)

    # Track parent nodes so we can enforce exact structural contexts for whitelisted idioms.
    parents: dict[ast.AST, ast.AST] = {}
    for parent in ast.walk(tree):
        for child in ast.iter_child_nodes(parent):
            parents[child] = parent

    def _is_inside(node: ast.AST, ancestor: ast.AST | None) -> bool:
        if ancestor is None:
            return False
        cur: ast.AST | None = node
        while cur is not None:
            if cur is ancestor:
                return True
            cur = parents.get(cur)
        return False

    request_imports = 0

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                hit = _matches_module_prefix(alias.name, _BANNED_NETWORK_MODULES)
                if hit is not None:
                    raise AssertionError(f"{filename}:{node.lineno}: disallowed network import {alias.name!r}")
                if alias.name == "google.auth.transport.requests" or alias.name.startswith("google.auth.transport.requests."):
                    raise AssertionError(
                        f"{filename}:{node.lineno}: import {alias.name!r} disallowed "
                        "(only 'from google.auth.transport.requests import Request' inside "
                        f"{allowed_request_fn or '<none>'} is permitted)"
                    )
                if alias.name == "sys":
                    sys_aliases.add(alias.asname or "sys")
                elif alias.name == "importlib":
                    importlib_aliases.add(alias.asname or "importlib")
                elif alias.name == "importlib.util" or alias.name.startswith("importlib.util."):
                    if allowed_importlib_util_fn is None:
                        raise AssertionError(f"{filename}:{node.lineno}: import {alias.name!r} disallowed")
                    if alias.name != "importlib.util":
                        raise AssertionError(f"{filename}:{node.lineno}: import {alias.name!r} disallowed")
                    if alias.asname:
                        importlib_util_aliases.add(alias.asname)
                    else:
                        importlib_aliases.add("importlib")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            hit = _matches_module_prefix(mod, _BANNED_NETWORK_MODULES)
            if hit is not None:
                raise AssertionError(f"{filename}:{node.lineno}: disallowed network import from {mod!r}")
            if mod == "google.auth.transport":
                for alias in node.names:
                    if alias.name in {"requests", "*"}:
                        raise AssertionError(
                            f"{filename}:{node.lineno}: 'from google.auth.transport import {alias.name}' disallowed"
                        )
            elif mod == "google.auth.transport.requests":
                # F1a: at most 1 unaliased `from google.auth.transport.requests import Request`,
                # strictly inside allowed_request_fn.
                if allowed_request_fn_node is None or not _is_inside(node, allowed_request_fn_node):
                    raise AssertionError(
                        f"{filename}:{node.lineno}: 'from google.auth.transport.requests import ...' "
                        f"disallowed outside {allowed_request_fn or '<none>'}"
                    )
                if len(node.names) != 1 or node.names[0].name != "Request" or node.names[0].asname is not None:
                    raise AssertionError(
                        f"{filename}:{node.lineno}: only unaliased 'from google.auth.transport.requests import Request' "
                        f"is permitted (got {ast.unparse(node)})"
                    )
                request_imports += 1
                if request_imports > 1:
                    raise AssertionError(
                        f"{filename}:{node.lineno}: duplicate 'from google.auth.transport.requests import Request' disallowed"
                    )
            elif mod == "importlib":
                for alias in node.names:
                    if alias.name == "util":
                        if allowed_importlib_util_fn is None:
                            raise AssertionError(f"{filename}:{node.lineno}: 'from importlib import util' disallowed")
                        importlib_util_aliases.add(alias.asname or "util")
                    elif alias.name in {"import_module", "*"}:
                        if not allowed_import_module_literals:
                            raise AssertionError(f"{filename}:{node.lineno}: 'from importlib import {alias.name}' disallowed")
                        import_module_aliases.add(alias.asname or alias.name)
            elif mod == "importlib.util" or mod.startswith("importlib.util."):
                raise AssertionError(f"{filename}:{node.lineno}: 'from {mod} import ...' disallowed")
            elif mod == "sys":
                for alias in node.names:
                    if alias.name in {"modules", "*"}:
                        raise AssertionError(f"{filename}:{node.lineno}: 'from sys import {alias.name}' disallowed")

    counts = {
        "sys_modules_stores": 0,
        "request_imports": request_imports,
        "request_uses": 0,
        "importlib_util_attrs": 0,
        "exec_module_uses": 0,
    }

    def _is_whitelisted_import_module_call(call_node: ast.AST) -> bool:
        return (
            isinstance(call_node, ast.Call)
            and len(call_node.args) == 1
            and not call_node.keywords
            and isinstance(call_node.args[0], ast.Constant)
            and isinstance(call_node.args[0].value, str)
            and call_node.args[0].value in allowed_import_module_literals
        )

    def _is_importlib_util_base(expr: ast.AST) -> bool:
        if isinstance(expr, ast.Name) and expr.id in importlib_util_aliases:
            return True
        if (
            isinstance(expr, ast.Attribute)
            and expr.attr == "util"
            and isinstance(expr.value, ast.Name)
            and expr.value.id in (importlib_aliases or {"importlib"})
        ):
            return True
        return False

    def _visit(
        node: ast.AST,
        in_allowed_store_fn: bool,
        in_allowed_request_fn: bool,
        in_allowed_util_fn: bool,
    ) -> None:
        now_in_store_fn = in_allowed_store_fn or (allowed_store_fn_node is not None and node is allowed_store_fn_node)
        now_in_request_fn = in_allowed_request_fn or (
            allowed_request_fn_node is not None and node is allowed_request_fn_node
        )
        now_in_util_fn = in_allowed_util_fn or (
            allowed_importlib_util_fn_node is not None and node is allowed_importlib_util_fn_node
        )

        if isinstance(node, ast.Name) and node.id == "AuthorizedSession":
            raise AssertionError(f"{filename}:{node.lineno}: AuthorizedSession disallowed")
        if isinstance(node, ast.Attribute) and node.attr == "AuthorizedSession":
            raise AssertionError(f"{filename}:{node.lineno}: .AuthorizedSession disallowed")

        # F1b: find_spec is unconditionally banned everywhere.
        if (isinstance(node, ast.Name) and node.id == "find_spec") or (
            isinstance(node, ast.Attribute) and node.attr == "find_spec"
        ):
            raise AssertionError(f"{filename}:{node.lineno}: find_spec disallowed")

        # F1a: `Request` may ONLY appear inside allowed_request_fn as `credentials.refresh(Request())`.
        if isinstance(node, ast.Attribute) and node.attr == "Request":
            raise AssertionError(f"{filename}:{node.lineno}: .Request disallowed ({ast.unparse(node)})")
        if isinstance(node, ast.Name) and node.id == "Request":
            parent = parents.get(node)
            grandparent = parents.get(parent) if parent is not None else None
            is_allowed_refresh_arg = (
                now_in_request_fn
                and isinstance(parent, ast.Call)
                and parent.func is node
                and not parent.args
                and not parent.keywords
                and isinstance(grandparent, ast.Call)
                and isinstance(grandparent.func, ast.Attribute)
                and grandparent.func.attr == "refresh"
                and isinstance(grandparent.func.value, ast.Name)
                and grandparent.func.value.id == "credentials"
                and len(grandparent.args) == 1
                and grandparent.args[0] is parent
                and not grandparent.keywords
            )
            if not is_allowed_refresh_arg:
                raise AssertionError(
                    f"{filename}:{node.lineno}: Request may only appear as credentials.refresh(Request()) "
                    f"inside {allowed_request_fn or '<none>'}"
                )
            counts["request_uses"] += 1
            if counts["request_uses"] > 1:
                raise AssertionError(
                    f"{filename}:{node.lineno}: unexpected extra Request() use in {allowed_request_fn}"
                )

        # F1b: importlib.util.* and .exec_module restricted to allowed_importlib_util_fn with exact counts.
        if isinstance(node, ast.Name) and node.id in importlib_util_aliases:
            parent = parents.get(node)
            if not (now_in_util_fn and isinstance(parent, ast.Attribute) and parent.value is node):
                raise AssertionError(
                    f"{filename}:{node.lineno}: importlib.util alias {node.id!r} disallowed outside "
                    f"{allowed_importlib_util_fn or '<none>'}"
                )
        if isinstance(node, ast.Attribute) and _is_importlib_util_base(node):
            parent = parents.get(node)
            if not (
                now_in_util_fn
                and isinstance(parent, ast.Attribute)
                and parent.value is node
                and parent.attr in {"spec_from_file_location", "module_from_spec"}
            ):
                raise AssertionError(
                    f"{filename}:{node.lineno}: importlib.util reference disallowed outside "
                    f"spec_from_file_location/module_from_spec in {allowed_importlib_util_fn or '<none>'}"
                )
        if isinstance(node, ast.Attribute) and _is_importlib_util_base(node.value):
            if not now_in_util_fn or node.attr not in {"spec_from_file_location", "module_from_spec"}:
                raise AssertionError(
                    f"{filename}:{node.lineno}: disallowed importlib.util.{node.attr} "
                    f"(only spec_from_file_location/module_from_spec inside {allowed_importlib_util_fn or '<none>'})"
                )
            counts["importlib_util_attrs"] += 1
            if counts["importlib_util_attrs"] > 2:
                raise AssertionError(
                    f"{filename}:{node.lineno}: unexpected extra importlib.util attribute in {allowed_importlib_util_fn}"
                )
        if (isinstance(node, ast.Attribute) and node.attr == "exec_module") or (
            isinstance(node, ast.Name) and node.id == "exec_module"
        ):
            if not now_in_util_fn:
                raise AssertionError(
                    f"{filename}:{node.lineno}: exec_module disallowed outside {allowed_importlib_util_fn or '<none>'}"
                )
            counts["exec_module_uses"] += 1
            if counts["exec_module_uses"] > 1:
                raise AssertionError(
                    f"{filename}:{node.lineno}: unexpected extra exec_module in {allowed_importlib_util_fn}"
                )

        # F1c: ANY `.import_module` attribute (or imported alias) MUST be the direct func of a whitelisted literal Call.
        if isinstance(node, ast.Attribute) and node.attr == "import_module":
            parent = parents.get(node)
            if not (isinstance(parent, ast.Call) and parent.func is node and _is_whitelisted_import_module_call(parent)):
                raise AssertionError(
                    f"{filename}:{node.lineno}: uncalled or disallowed .import_module reference: "
                    f"{ast.unparse(parent if isinstance(parent, ast.Call) and parent.func is node else node)}"
                )
        if isinstance(node, ast.Name) and node.id in import_module_aliases:
            parent = parents.get(node)
            if not (isinstance(parent, ast.Call) and parent.func is node and _is_whitelisted_import_module_call(parent)):
                raise AssertionError(
                    f"{filename}:{node.lineno}: uncalled or disallowed import_module alias {node.id!r}"
                )

        if isinstance(node, ast.Call):
            if (isinstance(node.func, ast.Name) and node.func.id == "__import__") or (
                isinstance(node.func, ast.Attribute) and node.func.attr == "__import__"
            ):
                raise AssertionError(f"{filename}:{node.lineno}: __import__() disallowed")

            if (
                isinstance(node.func, ast.Name)
                and node.func.id == "getattr"
                and len(node.args) >= 2
                and isinstance(node.args[1], ast.Constant)
                and node.args[1].value in _BANNED_REFLECTION_ATTRS
            ):
                raise AssertionError(
                    f"{filename}:{node.lineno}: getattr(..., {node.args[1].value!r}) reflection bypass disallowed"
                )

        # F1d: ANY `.modules` attribute (regardless of base expression) must be the single allowed
        # `sys.modules[...] = ...` store inside allowed_sys_modules_store_fn.
        if isinstance(node, ast.Attribute) and node.attr == "modules":
            parent = parents.get(node)
            is_allowed_store = (
                now_in_store_fn
                and isinstance(node.value, ast.Name)
                and node.value.id in (sys_aliases or {"sys"})
                and isinstance(parent, ast.Subscript)
                and parent.value is node
                and isinstance(parent.ctx, ast.Store)
            )
            if is_allowed_store:
                counts["sys_modules_stores"] += 1
                if counts["sys_modules_stores"] > 1:
                    raise AssertionError(
                        f"{filename}:{node.lineno}: unexpected extra sys.modules[...] store in {allowed_sys_modules_store_fn}"
                    )
            else:
                raise AssertionError(
                    f"{filename}:{node.lineno}: .modules access disallowed outside single sys.modules[...] store in "
                    f"{allowed_sys_modules_store_fn or '<none>'} (got {ast.unparse(node)})"
                )

        for child in ast.iter_child_nodes(node):
            _visit(child, now_in_store_fn, now_in_request_fn, now_in_util_fn)

    _visit(tree, False, False, False)
    return counts


def _assert_d1_writes_routed_through_centralized_writer(
    source: str,
    *,
    filename: str,
    allow_writer_and_proxy: bool = False,
) -> dict[str, int]:
    """Board #639 S2: AST enforcement that every D1 write goes through _d1_writer and no raw D1 client is imported."""
    tree = ast.parse(source, filename=filename)

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "services.d1_client" or alias.name.startswith("services.d1_client."):
                    raise AssertionError(f"{filename}:{node.lineno}: raw import {alias.name!r} disallowed")
                if alias.name == "services.d1_domain_client":
                    raise AssertionError(f"{filename}:{node.lineno}: module import services.d1_domain_client disallowed")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod == "services.d1_client" or mod.startswith("services.d1_client."):
                raise AssertionError(f"{filename}:{node.lineno}: 'from {mod} import ...' disallowed")
            if mod == "services":
                for alias in node.names:
                    if alias.name in {"d1_client", "d1_domain_client", "*"}:
                        raise AssertionError(f"{filename}:{node.lineno}: 'from services import {alias.name}' disallowed")
            elif mod == "services.d1_domain_client":
                for alias in node.names:
                    if not allow_writer_and_proxy or alias.name not in {"D1DataDomain", "client_for_domain"}:
                        raise AssertionError(
                            f"{filename}:{node.lineno}: disallowed import {alias.name!r} from services.d1_domain_client"
                        )

    writer_cls: ast.ClassDef | None = None
    proxy_cls: ast.ClassDef | None = None
    if allow_writer_and_proxy:
        for top in tree.body:
            if isinstance(top, ast.ClassDef) and top.name == "_StrategyMiningD1Writer":
                writer_cls = top
            elif isinstance(top, ast.ClassDef) and top.name == "_ResearchD1ClientProxy":
                proxy_cls = top
        if writer_cls is None or proxy_cls is None:
            raise AssertionError(f"{filename}: expected _StrategyMiningD1Writer and _ResearchD1ClientProxy classes")

    counts = {"writer_execute": 0, "writer_batch_execute": 0, "proxy_client_for_domain": 0}

    def _visit(node: ast.AST, in_writer: bool, in_proxy: bool) -> None:
        now_in_writer = in_writer or (writer_cls is not None and node is writer_cls)
        now_in_proxy = in_proxy or (proxy_cls is not None and node is proxy_cls)

        if isinstance(node, ast.Name) and node.id in {"client_proxy_for_domain", "shadow_client_for_domain"}:
            raise AssertionError(f"{filename}:{node.lineno}: {node.id!r} disallowed")
        if isinstance(node, ast.Attribute) and node.attr in {"client_proxy_for_domain", "shadow_client_for_domain"}:
            raise AssertionError(f"{filename}:{node.lineno}: .{node.attr} disallowed")

        if isinstance(node, ast.Name) and node.id == "client_for_domain":
            if not now_in_proxy:
                raise AssertionError(f"{filename}:{node.lineno}: client_for_domain outside _ResearchD1ClientProxy")
            counts["proxy_client_for_domain"] += 1

        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "getattr"
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and node.args[1].value in _D1_WRITE_ATTRS
        ):
            raise AssertionError(
                f"{filename}:{node.lineno}: getattr(..., {node.args[1].value!r}) D1 write reflection disallowed"
            )

        if isinstance(node, ast.Attribute) and node.attr in _D1_WRITE_ATTRS:
            if now_in_writer or now_in_proxy:
                pass
            elif isinstance(node.value, ast.Name) and node.value.id == "_d1_writer" and node.attr in {
                "execute",
                "batch_execute",
            }:
                if node.attr == "execute":
                    counts["writer_execute"] += 1
                else:
                    counts["writer_batch_execute"] += 1
            else:
                raise AssertionError(
                    f"{filename}:{node.lineno}: D1 write attribute '.{node.attr}' must go through _d1_writer "
                    f"(got {ast.unparse(node)})"
                )

        for child in ast.iter_child_nodes(node):
            _visit(child, now_in_writer, now_in_proxy)

    _visit(tree, False, False)
    return counts


def test_source_contract_query_calls_are_select_only():
    """Board #636 rule 1: every .query() across job_main and modal_app must be statically SELECT-only."""
    job_source = Path(job.__file__).read_text(encoding="utf-8")
    modal_source = (REPO_ROOT / "ml-service" / "modal_strategy_mining_app.py").read_text(encoding="utf-8")

    job_queries = _assert_query_calls_are_select_only(
        job_source,
        filename="ml-controller/strategy_mining_job_main.py",
        allow_proxy_class="_ResearchD1ClientProxy",
    )
    assert job_queries >= 7
    assert _assert_query_calls_are_select_only(
        modal_source,
        filename="ml-service/modal_strategy_mining_app.py",
    ) == 0

    # Guard self-checks: non-SELECT, dynamic SQL, stacked statements, and kwarg bypasses all fail.
    bad_snippets = [
        'd1_client.query("DELETE FROM strategy_mining_runs WHERE run_id = ?", [run_id])',
        'd1_client.query("UPDATE strategy_mining_runs SET status = ? WHERE run_id = ?", ["x", run_id])',
        'd1_client.query("INSERT INTO strategy_mining_runs (run_id) VALUES (?)", [run_id])',
        'd1_client.query("PRAGMA table_info(strategy_mining_runs)")',
        'd1_client.query(sql="DELETE FROM strategy_mining_runs")',
        'd1_client.query(dynamic_sql, [run_id])',
        'd1_client.query(f"{verb} * FROM strategy_mining_runs")',
        'd1_client.query(prefix + " FROM strategy_mining_runs")',
        'd1_client.query("SELECT 1; DELETE FROM strategy_mining_runs")',
    ]
    for snippet in bad_snippets:
        with pytest.raises(AssertionError):
            _assert_query_calls_are_select_only(snippet, filename="<mutation>")


def test_source_contract_httpx_only_in_callback():
    """Board #636 rule 2: all httpx.* calls/refs across job_main and modal_app only inside _callback_worker_scheduler."""
    job_source = Path(job.__file__).read_text(encoding="utf-8")
    modal_source = (REPO_ROOT / "ml-service" / "modal_strategy_mining_app.py").read_text(encoding="utf-8")

    assert _assert_httpx_only_in_callback(
        job_source,
        filename="ml-controller/strategy_mining_job_main.py",
        allowed_fn="_callback_worker_scheduler",
    ) == 1
    assert _assert_httpx_only_in_callback(
        modal_source,
        filename="ml-service/modal_strategy_mining_app.py",
        allowed_fn=None,
    ) == 0

    # Guard self-checks: any httpx.* call, alias, from-import, or shadowed callback name fails.
    bad_job_snippets = [
        "import httpx\ndef _callback_worker_scheduler(): return httpx.post('https://x')\ndef other(): return httpx.get('https://x')\n",
        "import httpx\ndef _callback_worker_scheduler(): return httpx.post('https://x')\ndef other(): return httpx.Client()\n",
        "import httpx\ndef _callback_worker_scheduler(): return httpx.post('https://x')\ndef other(): return httpx.AsyncClient()\n",
        "import httpx as h\ndef _callback_worker_scheduler(): return h.post('https://x')\ndef other(): return h.put('https://x')\n",
        "from httpx import get\ndef _callback_worker_scheduler(): pass\ndef other(): return get('https://x')\n",
        "import httpx\ndef _callback_worker_scheduler(): return httpx.post('https://x')\ndef other():\n    def _callback_worker_scheduler(): return httpx.post('https://x')\n",
    ]
    for snippet in bad_job_snippets:
        with pytest.raises(AssertionError):
            _assert_httpx_only_in_callback(snippet, filename="<mutation>", allowed_fn="_callback_worker_scheduler")

    with pytest.raises(AssertionError):
        _assert_httpx_only_in_callback("import httpx\n", filename="<modal-mutation>", allowed_fn=None)


def test_source_contract_s1_network_and_dynamic_import_guards():
    """Board #639 S1 + CR F1a-d: AST guards block alternate HTTP libs, AuthorizedSession, dynamic imports,
    sys.modules reads/aliases, unlocated Request/importlib.util uses, import_module aliases, and .httpx."""
    job_source = Path(job.__file__).read_text(encoding="utf-8")
    modal_source = (REPO_ROOT / "ml-service" / "modal_strategy_mining_app.py").read_text(encoding="utf-8")

    # Legitimate production files pass with exact scoped whitelist counts.
    job_counts = _assert_no_disallowed_network_or_dynamic_imports(
        job_source,
        filename="ml-controller/strategy_mining_job_main.py",
        allowed_sys_modules_store_fn="_load_alpha_miner",
        allowed_request_fn="_gcs_credentials_preflight",
        allowed_importlib_util_fn="_load_alpha_miner",
    )
    assert job_counts == {
        "sys_modules_stores": 1,
        "request_imports": 1,
        "request_uses": 1,
        "importlib_util_attrs": 2,
        "exec_module_uses": 1,
    }
    modal_counts = _assert_no_disallowed_network_or_dynamic_imports(
        modal_source,
        filename="ml-service/modal_strategy_mining_app.py",
        allowed_import_module_literals=frozenset({"strategy_mining_job_main"}),
    )
    assert modal_counts == {
        "sys_modules_stores": 0,
        "request_imports": 0,
        "request_uses": 0,
        "importlib_util_attrs": 0,
        "exec_module_uses": 0,
    }

    # Positive controls: allowed scoped idioms pass cleanly.
    pos_counts = _assert_no_disallowed_network_or_dynamic_imports(
        "import importlib.util\nimport sys\n"
        "def _gcs_credentials_preflight(credentials):\n"
        "    from google.auth.transport.requests import Request\n"
        "    credentials.refresh(Request())\n"
        "def _load_alpha_miner(path):\n"
        "    spec = importlib.util.spec_from_file_location('m', path)\n"
        "    mod = importlib.util.module_from_spec(spec)\n"
        "    sys.modules[spec.name] = mod\n"
        "    spec.loader.exec_module(mod)\n",
        filename="<allowed>",
        allowed_sys_modules_store_fn="_load_alpha_miner",
        allowed_request_fn="_gcs_credentials_preflight",
        allowed_importlib_util_fn="_load_alpha_miner",
    )
    assert pos_counts == {
        "sys_modules_stores": 1,
        "request_imports": 1,
        "request_uses": 1,
        "importlib_util_attrs": 2,
        "exec_module_uses": 1,
    }

    # S1 + CR F1a-d bypass mutations MUST all fail.
    s1_bad_job_snippets = [
        "import requests\nrequests.put('https://x')\n",
        "from requests import post\npost('https://x')\n",
        "import urllib.request\nurllib.request.urlopen('https://x')\n",
        "import urllib3\n",
        "import http.client\n",
        "import aiohttp\n",
        "import socket\n",
        "from google.auth.transport.requests import AuthorizedSession\nAuthorizedSession(None).put('https://x')\n",
        "from google.auth.transport import requests\n",
        "def f(creds): return AuthorizedSession(creds).post('https://x')\n",
        "import importlib\nimportlib.import_module('httpx').put('https://x')\n",
        "from importlib import import_module\nimport_module('httpx')\n",
        "__import__('httpx').put('https://x')\n",
        "builtins.__import__('httpx').put('https://x')\n",
        "import sys\nsys.modules['httpx'].put('https://x')\n",
        "import sys\nsys.modules.get('httpx').put('https://x')\n",
        "from sys import modules\nmodules['httpx'].put('https://x')\n",
        "import sys\ndef _load_alpha_miner(): return sys.modules['httpx']\n",
        "import sys\ndef other(): sys.modules['x'] = 1\n",
        "def f(mod): return getattr(mod, 'httpx')\n",
        # F1a (X01 / X14 / W3): Request outside credentials.refresh(Request()), second import, or aliased import.
        "def _gcs_credentials_preflight():\n    from google.auth.transport.requests import Request\n    Request()(url='https://x', method='PUT')\n",
        "def other():\n    from google.auth.transport.requests import Request\n    Request()(url='https://x', method='POST')\n",
        "def _gcs_credentials_preflight(credentials):\n    from google.auth.transport.requests import Request\n    from google.auth.transport.requests import Request\n    credentials.refresh(Request())\n",
        "def _gcs_credentials_preflight(credentials):\n    from google.auth.transport.requests import Request as R\n    credentials.refresh(R())\n",
        # F1b (X02 / W2): importlib.util / exec_module outside _load_alpha_miner, extra uses, or find_spec anywhere.
        "import importlib.util\ndef other(p):\n    s = importlib.util.spec_from_file_location('x', p)\n    m = importlib.util.module_from_spec(s)\n    s.loader.exec_module(m)\n",
        "import importlib.util\ndef _load_alpha_miner():\n    return importlib.util.find_spec('httpx')\n",
        "import importlib.util\ndef _load_alpha_miner(p):\n    s1 = importlib.util.spec_from_file_location('a', p)\n    s2 = importlib.util.spec_from_file_location('b', p)\n    m = importlib.util.module_from_spec(s1)\n    s1.loader.exec_module(m)\n",
        "import importlib.util\ndef _load_alpha_miner(p):\n    s = importlib.util.spec_from_file_location('a', p)\n    m = importlib.util.module_from_spec(s)\n    s.loader.exec_module(m)\n    s.loader.exec_module(m)\n",
        "import importlib.util as iu\ndef other(p): return iu.spec_from_file_location('x', p)\n",
        "from importlib.util import spec_from_file_location\n",
        # F1c (B01b): import_module alias reference without direct whitelisted call.
        "import importlib\ndef other():\n    _im = importlib.import_module\n    return _im('httpx')\n",
        # F1d (X03): sys.modules via assigned alias `m = sys; m.modules[...]`.
        "import sys\ndef other():\n    m = sys\n    return m.modules['httpx']\n",
        "import sys\ndef _load_alpha_miner():\n    m = sys\n    m.modules['x'] = object()\n",
    ]
    for snippet in s1_bad_job_snippets:
        with pytest.raises(AssertionError, match="."):
            _assert_no_disallowed_network_or_dynamic_imports(
                snippet,
                filename="<s1-mutation>",
                allowed_sys_modules_store_fn="_load_alpha_miner",
                allowed_request_fn="_gcs_credentials_preflight",
                allowed_importlib_util_fn="_load_alpha_miner",
            )

    # Attribute-chain .httpx (H16: services.d1_client.httpx.put(...)) blocked by httpx guard.
    with pytest.raises(AssertionError):
        _assert_httpx_only_in_callback(
            "def _callback_worker_scheduler(): pass\ndef other(services): return services.d1_client.httpx.put('https://x')\n",
            filename="<h16-mutation>",
            allowed_fn="_callback_worker_scheduler",
        )
    with pytest.raises(AssertionError):
        _assert_httpx_only_in_callback(
            "def other(mod): return getattr(mod, 'httpx').put('https://x')\n",
            filename="<h16-getattr-mutation>",
            allowed_fn=None,
        )
    # Modal-specific S1 + F1a/F1b/F1c/F1d checks: any other import_module target, alias, Request, or importlib.util (MD03) fails.
    for modal_bad in [
        "import requests\nrequests.put('https://x')\n",
        "import importlib\nimportlib.import_module('httpx')\n",
        "import importlib\ndef f(name): return importlib.import_module(name)\n",
        "import importlib\n_im = importlib.import_module\n_im('httpx')\n",
        "import importlib.util\nimportlib.util.find_spec('httpx')\n",
        "from importlib import util\n",
        "from google.auth.transport.requests import Request\nRequest()(url='https://x')\n",
        "import sys\nm = sys\nm.modules['httpx']\n",
    ]:
        with pytest.raises(AssertionError):
            _assert_no_disallowed_network_or_dynamic_imports(
                modal_bad,
                filename="<modal-s1-mutation>",
                allowed_import_module_literals=frozenset({"strategy_mining_job_main"}),
            )


def test_source_contract_s2_d1_writer_ast_guards():
    """Board #639 S2: AST guards block proxy-direct, alias, raw d1_client._post, and client_proxy_for_domain bypasses."""
    base_classes = (
        "from services.d1_domain_client import D1DataDomain, client_for_domain\n"
        "class _ResearchD1ClientProxy:\n"
        "    def query(self, *a, **k): return client_for_domain(D1DataDomain.RESEARCH).query(*a, **k)\n"
        "    def execute(self, *a, **k): return client_for_domain(D1DataDomain.RESEARCH).execute(*a, **k)\n"
        "class _StrategyMiningD1Writer:\n"
        "    def execute(self, s): return d1_client.execute(s)\n"
        "d1_client = _ResearchD1ClientProxy()\n"
        "_d1_writer = _StrategyMiningD1Writer()\n"
    )
    # S2 bypass mutations (Q12-Q15 + variants) MUST all fail.
    s2_bad_snippets = [
        base_classes + "def leak(): _ResearchD1ClientProxy().execute('INSERT INTO t VALUES (1)')\n",
        base_classes + "def leak(): _ResearchD1ClientProxy().batch_execute([('INSERT INTO t VALUES (1)', [])])\n",
        base_classes + "def leak():\n    w = d1_client\n    w.execute('INSERT INTO t VALUES (1)')\n",
        base_classes + "def leak():\n    w = d1_client\n    w.batch_execute([('INSERT INTO t VALUES (1)', [])])\n",
        base_classes + "def leak(): d1_client.atomic_batch_execute([('INSERT INTO t VALUES (1)', [])])\n",
        base_classes + "from services import d1_client as raw\ndef leak(): raw._post({'sql': 'INSERT INTO t VALUES (1)'})\n",
        base_classes + "import services.d1_client\ndef leak(): services.d1_client._post({'sql': 'INSERT INTO t VALUES (1)'})\n",
        base_classes + "from services.d1_domain_client import client_proxy_for_domain\ndef leak(): client_proxy_for_domain(D1DataDomain.RESEARCH).execute('INSERT')\n",
        base_classes + "def leak(): client_for_domain(D1DataDomain.RESEARCH).execute('INSERT')\n",
        base_classes + "def leak(): getattr(d1_client, 'execute')('INSERT')\n",
        base_classes + "def leak(): getattr(d1_client, 'query')('INSERT')\n",
    ]
    for snippet in s2_bad_snippets:
        with pytest.raises(AssertionError):
            _assert_d1_writes_routed_through_centralized_writer(
                snippet,
                filename="<s2-mutation>",
                allow_writer_and_proxy=True,
            )
            _assert_no_disallowed_network_or_dynamic_imports(
                snippet,
                filename="<s2-mutation>",
            )


def test_runtime_proxy_query_guard_enforces_select_only_in_canary_and_preserves_non_canary(monkeypatch):
    """Board #639 F2 (Wei 12/11 AQ): proxy.query blocks non-SELECT / WITH-INSERT / multi-statement SQL
    in canary mode BEFORE calling client_for_domain, while leaving non-canary passthrough unchanged."""
    gateway_calls: list[tuple[tuple, dict]] = []

    class _FakeDomainClient:
        def query(self, *args, **kwargs):
            gateway_calls.append((args, kwargs))
            return [{"ok": 1}]

    def _fake_client_for_domain(_domain):
        return _FakeDomainClient()

    monkeypatch.setattr(job, "client_for_domain", _fake_client_for_domain)
    proxy = job._ResearchD1ClientProxy()

    # 1) Canary mode positive controls: legitimate SELECT queries pass through (including comments & quoted ';').
    monkeypatch.setenv("STRATEGY_MINING_CANARY", "1")
    for ok_sql in (
        "SELECT run_id, updated_at FROM strategy_mining_runs WHERE run_id = ?",
        "/* leading comment */ SELECT status FROM strategy_mining_runs WHERE note != 'delete;x';",
        "-- line comment\nSELECT 1",
    ):
        gateway_calls.clear()
        rows = proxy.query(ok_sql, ["r1"], timeout=15.0)
        assert rows == [{"ok": 1}]
        assert gateway_calls == [((ok_sql, ["r1"]), {"timeout": 15.0})]

    # 2) Canary mode negative controls: every non-SELECT, WITH...INSERT, multi-statement, comment-masked write,
    #    kwarg sql=, or non-string SQL MUST raise BEFORE calling client_for_domain.
    bad_sqls: list[tuple[tuple, dict]] = [
        (("INSERT INTO strategy_mining_runs (run_id) VALUES (?)", ["x"]), {}),
        (("UPDATE strategy_mining_runs SET status = 'x' WHERE run_id = ?", ["x"]), {}),
        (("DELETE FROM strategy_mining_runs WHERE run_id = ?", ["x"]), {}),
        (("WITH cte AS (SELECT 1) INSERT INTO strategy_mining_runs (run_id) SELECT * FROM cte",), {}),
        (("SELECT 1; DELETE FROM strategy_mining_runs",), {}),
        (("SELECT 1; SELECT 2",), {}),
        (("-- innocent comment\nDELETE FROM strategy_mining_runs",), {}),
        (("/* block comment */ UPDATE strategy_mining_runs SET status = 'x'",), {}),
        (("PRAGMA table_info(strategy_mining_runs)",), {}),
        ((), {"sql": "DELETE FROM strategy_mining_runs"}),
        ((None,), {}),
        (("SELECT 'unclosed",), {}),
    ]
    for args, kwargs in bad_sqls:
        gateway_calls.clear()
        with pytest.raises(job.CanaryWriteBlockedError, match="proxy_query_non_select"):
            proxy.query(*args, **kwargs)
        assert gateway_calls == [], f"gateway called despite canary block for {args!r} {kwargs!r}"

    # 3) Non-canary mode: passthrough is unchanged (exact args & kwargs forwarded without blocking).
    monkeypatch.setenv("STRATEGY_MINING_CANARY", "0")
    gateway_calls.clear()
    rows = proxy.query("PRAGMA table_info(strategy_mining_runs)", ["p"], timeout=7.5)
    assert rows == [{"ok": 1}]
    assert gateway_calls == [(("PRAGMA table_info(strategy_mining_runs)", ["p"]), {"timeout": 7.5})]

import pytest as _pytest_p0_routing  # noqa: E402
from services.pg_native_routing import (  # noqa: E402
    create_frozen_flow_routing as _create_frozen_flow_routing,
    flow_routing_scope as _flow_routing_scope,
)


@_pytest_p0_routing.fixture(autouse=True)
def _freeze_d1_routing_for_unit_tests():
    with _flow_routing_scope(_create_frozen_flow_routing({'research': "d1"})):
        yield
