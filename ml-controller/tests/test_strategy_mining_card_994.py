"""Permanent mutation-killable tests for Card #994:
1. modal_strategy_mining_app.py pins installs against scripts/r33_colab/env/lock/modal_lock.txt
   without modifying ml-service/requirements.txt, and executes a build-time import check for
   pyarrow, pandas, polars, finlab, pymoo, and alpha miner modules.
2. Modal startup/import failure during monthly strategy mining fails loudly (HTTP 503, never 200)
   and records a status='error' row in strategy_mining_runs + error callback to Worker.
"""
from __future__ import annotations

import asyncio
import importlib
import json
import shlex
import sys
import types
from pathlib import Path

import pytest
from fastapi import HTTPException

REPO_ROOT = Path(__file__).resolve().parents[2]
CONTROLLER_DIR = REPO_ROOT / "ml-controller"
SERVICE_DIR = REPO_ROOT / "ml-service"
for p in (str(REPO_ROOT), str(CONTROLLER_DIR), str(SERVICE_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

import strategy_mining_job_main as job
from routers import strategy_mining as sm_router
from services import kv_client, modal_client

D1_ROUTING = '{"mode":"d1_only"}'


def _load_modal_app_with_recorder(monkeypatch):
    """Import modal_strategy_mining_app with a fake modal SDK that records every image step."""
    steps: list[tuple[str, tuple, dict]] = []
    fake_modal = types.ModuleType("modal")

    class _RecordingImage:
        @classmethod
        def debian_slim(cls, **kwargs):
            steps.append(("debian_slim", (), kwargs))
            return cls()

        def __getattr__(self, name):
            def _record(*args, **kwargs):
                steps.append((name, args, kwargs))
                return self

            return _record

    class _FakeApp:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def function(self, **_kwargs):
            return lambda fn: fn

    class _FakeSecret:
        @staticmethod
        def from_name(name):
            return {"secret": name}

    fake_modal.Image = _RecordingImage
    fake_modal.App = _FakeApp
    fake_modal.Secret = _FakeSecret
    monkeypatch.setitem(sys.modules, "modal", fake_modal)
    sys.modules.pop("modal_strategy_mining_app", None)
    mod = importlib.import_module("modal_strategy_mining_app")
    return mod, steps


def test_modal_strategy_mining_image_pins_modal_lock_constraints_and_build_import_check(monkeypatch):
    mod, steps = _load_modal_app_with_recorder(monkeypatch)

    # 1. Constraints must derive directly from scripts/r33_colab/env/lock/modal_lock.txt
    lock_path = REPO_ROOT / "scripts" / "r33_colab" / "env" / "lock" / "modal_lock.txt"
    req_path = REPO_ROOT / "ml-service" / "requirements.txt"
    assert mod.MODAL_LOCK == lock_path
    assert lock_path.exists()

    # Exact upper bounds derived from modal_lock.txt must cap NumPy-1.26-sensitive packages.
    constraints = mod._build_modal_lock_constraints(lock_path, req_path)
    constraint_map = dict(item.split("<=", 1) for item in constraints if "<=" in item)
    assert constraint_map.get("pyarrow") == "25.0.1", "pyarrow must be capped at modal_lock 25.0.1 (Arrow>=26 needs NumPy 2)"
    assert constraint_map.get("pandas") == "2.3.3"
    assert constraint_map.get("polars") == "1.44.2"
    assert constraint_map.get("scipy") == "1.17.1"
    assert constraint_map.get("numpy") == "1.26.4"
    assert constraint_map.get("finlab") == "2.0.13"
    assert constraint_map.get("pymoo") == "0.6.1.6"

    # Exact-pinned newer packages in ml-service/requirements.txt (aiohttp, Mako) must not conflict.
    assert "aiohttp" not in constraint_map
    assert "Mako" not in constraint_map

    # Hard boundary: ml-service/requirements.txt itself stays untouched (no pyarrow pin added there).
    req_text = req_path.read_text(encoding="utf-8")
    assert "pyarrow==" not in req_text

    # 2. Every pip install step in modal_strategy_mining_app.py MUST pass -c /.modal_lock_constraints.txt
    #    AFTER writing the constraints file! Removing the constraint flag turns this test RED.
    step_names = [name for name, _, _ in steps]
    run_cmd_indices = [i for i, (name, _, _) in enumerate(steps) if name == "run_commands"]
    assert len(run_cmd_indices) >= 2, "Expected constraints-write and build-import-verify run_commands steps"

    constraints_cmd_idx = next(
        i for i in run_cmd_indices
        if mod.MODAL_CONSTRAINTS_REMOTE in str(steps[i][1][0])
    )
    constraints_cmd = str(steps[constraints_cmd_idx][1][0])
    assert "pyarrow<=25.0.1" in constraints_cmd
    assert "scipy<=1.17.1" in constraints_cmd
    assert "pandas<=2.3.3" in constraints_cmd

    pip_indices = [i for i, (name, _, _) in enumerate(steps) if name in {"pip_install", "pip_install_from_requirements"}]
    assert len(pip_indices) == 3
    for idx in pip_indices:
        assert idx > constraints_cmd_idx, "constraints file must be written before pip install"
        extra_opts = str(steps[idx][2].get("extra_options") or "")
        assert f"-c {mod.MODAL_CONSTRAINTS_REMOTE}" in extra_opts, (
            f"step {steps[idx][0]} missing -c {mod.MODAL_CONSTRAINTS_REMOTE}"
        )

    # 3. Build-time import verification MUST run AFTER pip install AND AFTER copying alpha miner files,
    #    and BEFORE deferred copy=False local mounts. Removing it turns this test RED.
    verify_cmd_idx = next(
        i for i in run_cmd_indices
        if "modal_strategy_mining_build_imports_ok" in str(steps[i][1][0])
    )
    verify_cmd = str(steps[verify_cmd_idx][1][0])
    assert verify_cmd_idx > max(pip_indices)

    for required_token in (
        "pyarrow",
        "pyarrow.compute",
        "pandas",
        "polars",
        "finlab",
        "finlab.data",
        "finlab.backtest",
        "pymoo.algorithms.moo.nsga3",
        "strategy_mining_job_main",
        "_load_alpha_miner",
        "finlab_alpha_miner_bakeoff.py",
        "finlab_alphabuilders_factor_backtest.py",
        "finlab_strategy_spec_backtest.py",
        "feature_strategy_overlap_numeric.py",
        "Table.from_pandas",
        "to_numpy",
    ):
        assert required_token in verify_cmd, f"build-time import verify missing {required_token}"

    # Verify copy=True layering: every add_local_* before verify_cmd_idx MUST have copy=True,
    # and .env() must precede the first add_local_*.
    env_idx = step_names.index("env")
    first_local_idx = next(i for i, n in enumerate(step_names) if n.startswith("add_local_"))
    assert env_idx < first_local_idx
    copied_before_verify = [
        steps[i] for i in range(first_local_idx, verify_cmd_idx)
        if steps[i][0].startswith("add_local_")
    ]
    assert len(copied_before_verify) >= 4
    for name, _args, kwargs in copied_before_verify:
        assert kwargs.get("copy") is True, f"{name} before run_commands must set copy=True"

    # Verify both Dockerfile RUN commands are single-line (no raw newlines that split RUN)
    # and the generated python -c command parses cleanly as valid Python syntax.
    assert "\n" not in constraints_cmd
    assert "\n" not in verify_cmd
    argv = shlex.split(verify_cmd)
    assert argv[:2] == ["python", "-c"]
    compile(argv[2], "<modal_build_import_verify>", "exec")


def test_modal_lock_constraints_fails_closed_if_pyarrow_missing(monkeypatch, tmp_path):
    mod, _ = _load_modal_app_with_recorder(monkeypatch)
    bad_lock = tmp_path / "modal_lock.txt"
    bad_lock.write_text("numpy==1.26.4\npandas==2.3.3\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="modal_lock_constraints_missing_pyarrow"):
        mod._build_modal_lock_constraints(bad_lock, REPO_ROOT / "ml-service" / "requirements.txt")


def test_modal_startup_import_error_fails_controller_non_200(monkeypatch):
    """Simulates Modal raising ImportError (pyarrow/NumPy 2 ABI) during startup -> HTTP 503, never 200."""
    monkeypatch.setenv("STRATEGY_MINING_EXECUTION_ENABLED", "true")
    monkeypatch.setenv("STRATEGY_MINING_BACKEND", "modal")
    monkeypatch.setattr(sm_router, "_preflight_packet", lambda _req: {"status": "preflight_ready"})

    class _ImportErrorGet:
        async def aio(self, *, timeout):
            raise ImportError("pyarrow requires NumPy 2.0 or newer, found 1.26.4")

    class _FakeCall:
        object_id = "fc-import-boom"
        get = _ImportErrorGet()

    class _FakeSpawn:
        async def aio(self, _payload):
            return _FakeCall()

    class _FakeFn:
        spawn = _FakeSpawn()

    monkeypatch.setattr(modal_client, "_USE_MODAL", True)
    monkeypatch.setattr(modal_client, "_lookup_in_app", lambda _app, _fn: _FakeFn())
    # Card #953: the dispatcher reads research routing from KV before it spawns the Modal job.
    monkeypatch.setattr(kv_client, "get", lambda key, **_k: D1_ROUTING if key == "db:routing:v1:research" else None)

    req = sm_router.MonthlyPymooRunReq(
        run_id="strategy-mining-2026-12-05-import-boom",
        run_date="2026-12-05",
        dry_run=False,
    )
    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(sm_router.run_monthly_pymoo_strategy_mining(req))
    assert exc_info.value.status_code == 503
    assert "strategy_mining_modal_trigger_failed" in str(exc_info.value.detail)
    assert "pyarrow requires NumPy 2.0" in str(exc_info.value.detail)


def test_modal_function_timeout_and_nonzero_exit_never_return_200(monkeypatch):
    """FunctionTimeoutError (subclasses TimeoutError) and nonzero exit_code must raise, never return accepted_running."""
    class FunctionTimeoutError(TimeoutError):
        pass

    class _TimeoutGet:
        async def aio(self, *, timeout):
            raise FunctionTimeoutError("container timed out")

    class _NonzeroExitGet:
        async def aio(self, *, timeout):
            return {"status": "completed", "exit_code": 1, "error": "ImportError: pyarrow"}

    monkeypatch.setattr(modal_client, "_USE_MODAL", True)

    for getter, expected_match in (
        (_TimeoutGet(), "strategy_mining_modal_dispatch_rejected:FunctionTimeoutError"),
        (_NonzeroExitGet(), "strategy_mining_modal_immediate_failure"),
    ):
        class _Call:
            object_id = "fc-fail"
            get = getter

        class _Spawn:
            async def aio(self, _payload):
                return _Call()

        class _Fn:
            spawn = _Spawn()

        monkeypatch.setattr(modal_client, "_lookup_in_app", lambda _app, _fn: _Fn())
        with pytest.raises(RuntimeError, match=expected_match):
            asyncio.run(modal_client.strategy_mining_research({"run_id": "strategy-mining-2026-12-05-fail"}))


def test_modal_startup_failure_before_insert_run_records_error_row_and_callback(monkeypatch, tmp_path):
    """When startup/import fails before _insert_run (the 12/05 zero-row pattern),
    normal mode MUST write status='error' to strategy_mining_runs AND send error callback;
    canary mode MUST still write zero D1 rows and zero callbacks.
    """
    executes: list[tuple[str, list]] = []
    callbacks: list[dict] = []

    monkeypatch.setenv("STRATEGY_MINING_BACKEND", "modal")
    monkeypatch.setenv("STRATEGY_MINING_RUN_DATE", "2026-12-05")
    monkeypatch.setenv("STRATEGY_MINING_RUN_ID", "strategy-mining-2026-12-05-startup-err")
    monkeypatch.setenv("STRATEGY_MINING_OUTPUT_DIR", str(tmp_path))
    monkeypatch.setenv("STRATEGY_MINING_CANARY", "0")
    monkeypatch.setattr(job, "_assert_runtime_files", lambda: None)
    monkeypatch.setattr(job, "_login_finlab", lambda: None)
    monkeypatch.setattr(
        job,
        "_load_alpha_miner",
        lambda: (_ for _ in ()).throw(ImportError("pyarrow requires NumPy 2.0 or newer, found 1.26.4")),
    )
    monkeypatch.setattr(job.d1_client, "query", lambda sql, params=None, **_k: [])
    monkeypatch.setattr(job.d1_client, "execute", lambda sql, params=None, **_k: executes.append((sql, list(params or []))) or {"ok": True})
    monkeypatch.setattr(job, "_callback_worker_scheduler", lambda payload: callbacks.append(payload) or {"ok": True})

    exit_code = job.main(research_routing_raw=D1_ROUTING)
    assert exit_code == 1
    assert len(executes) == 1, "startup failure before _insert_run MUST write an error row to strategy_mining_runs"
    sql, params = executes[0]
    assert "INSERT OR REPLACE INTO strategy_mining_runs" in sql
    assert params[0] == "strategy-mining-2026-12-05-startup-err"
    assert params[1] == "2026-12-05"
    assert params[10] == "error"
    telemetry = json.loads(params[9])
    assert telemetry["stage"] == "alpha_miner_import"
    assert telemetry["error_type"] == "ImportError"
    assert "pyarrow requires NumPy 2.0" in telemetry["error"]

    assert len(callbacks) == 1
    assert callbacks[0]["status"] == "error"
    assert "ImportError" in callbacks[0]["error"]
    assert "pyarrow requires NumPy 2.0" in (job.get_last_error_summary() or "")

    # Canary mode must still write ZERO D1 rows and ZERO callbacks on the exact same error.
    executes.clear()
    callbacks.clear()
    monkeypatch.setenv("STRATEGY_MINING_CANARY", "1")
    canary_exit = job.main(research_routing_raw=D1_ROUTING)
    assert canary_exit == 1
    assert executes == []
    assert callbacks == []
