"""Tests for `TaskScheduler`: GPU tokens, RAM budget queuing, timeout kill, .cancel() tail cap, CPU pinning."""
from __future__ import annotations

import ast
import asyncio
import datetime as dt
import math
import os
import threading
import time
from pathlib import Path

import numpy as np
import pytest

from scripts.r33_colab.shim.exceptions import (
    ColabStageMissingError,
    FunctionCancelledError,
    FunctionTimeoutError,
    OutboundNetworkBlockedError,
    SchedulerConfigError,
)
from scripts.r33_colab.shim.gcs_shim import GcsShimConfig, gcs_shim_context
from scripts.r33_colab.shim.modal_shim import modal_shim_context
from scripts.r33_colab.shim.scheduler import (
    ChildBootstrapConfig,
    DEFAULT_GPU_TOKENS,
    FunctionResourceSpec,
    MAX_GPU_TOKENS,
    TaskScheduler,
    pinned_cpu_context,
)
from scripts.r33_colab.shim.tests import _scheduler_workers


def _pid_is_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def test_gpu_token_bounds_default_2_max_3_reject_gt_3() -> None:
    sched_default = TaskScheduler(execution_mode="thread")
    try:
        assert sched_default.gpu_tokens_total == DEFAULT_GPU_TOKENS == 2
    finally:
        sched_default.shutdown()

    sched_max = TaskScheduler(gpu_tokens=MAX_GPU_TOKENS, execution_mode="thread")
    try:
        assert sched_max.gpu_tokens_total == 3
    finally:
        sched_max.shutdown()

    with pytest.raises(SchedulerConfigError):
        TaskScheduler(gpu_tokens=4)
    with pytest.raises(SchedulerConfigError):
        TaskScheduler(gpu_tokens=0)
    with pytest.raises(SchedulerConfigError):
        TaskScheduler(ram_budget_mb=0)


def test_gpu_token_concurrency_limit_enforced_while_cpu_runs_freely() -> None:
    sched = TaskScheduler(gpu_tokens=2, ram_budget_mb=32768, max_workers=8, execution_mode="thread")
    lock = threading.Lock()
    active_gpu = 0
    peak_gpu = 0
    cpu_ran_during_gpu = False

    def gpu_task(idx: int) -> int:
        nonlocal active_gpu, peak_gpu
        with lock:
            active_gpu += 1
            peak_gpu = max(peak_gpu, active_gpu)
        try:
            time.sleep(0.15)
            return idx
        finally:
            with lock:
                active_gpu -= 1

    def cpu_task() -> str:
        nonlocal cpu_ran_during_gpu
        with lock:
            if active_gpu > 0:
                cpu_ran_during_gpu = True
        return "cpu-ok"

    try:
        with modal_shim_context(scheduler=sched):
            import modal

            app = modal.App("gpu-test")
            gfn = app.function(gpu="L4", cpu=2, memory=2048, timeout=10)(gpu_task)
            cfn = app.function(cpu=1, memory=512, timeout=10)(cpu_task)

            gpu_calls = [gfn.spawn(i) for i in range(5)]
            time.sleep(0.03)
            # Check backlog stats reflect queued GPU tasks
            stats = gfn.get_current_stats()
            assert stats.num_total_runners <= 2
            cpu_call = cfn.spawn()
            assert cpu_call.get() == "cpu-ok"
            results = [c.get() for c in gpu_calls]
            assert results == [0, 1, 2, 3, 4]
            assert peak_gpu <= 2
            assert sched.peak_gpu_in_use <= 2
            assert cpu_ran_during_gpu is True
    finally:
        sched.shutdown()


def test_ram_budget_queuing_and_oversized_behavior() -> None:
    sched = TaskScheduler(gpu_tokens=3, ram_budget_mb=4096, max_workers=6, execution_mode="thread")
    lock = threading.Lock()
    active = 0
    peak = 0

    def mem_task(idx: int) -> int:
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        try:
            time.sleep(0.12)
            return idx
        finally:
            with lock:
                active -= 1

    try:
        spec = FunctionResourceSpec(name="mem_fn", cpu=1, memory_mb=2048, timeout_s=10)
        handles = [sched.submit(mem_task, spec, args=(i,)) for i in range(4)]
        assert [h.get() for h in handles] == [0, 1, 2, 3]
        assert peak <= 2
        assert sched.peak_ram_in_use_mb <= 4096

        # Oversized task runs exclusively when clamp_oversized_memory=True
        big_spec = FunctionResourceSpec(name="big_fn", cpu=1, memory_mb=16384, timeout_s=10)
        assert sched.submit(mem_task, big_spec, args=(99,)).get() == 99
    finally:
        sched.shutdown()

    strict_sched = TaskScheduler(ram_budget_mb=4096, clamp_oversized_memory=False, execution_mode="thread")
    try:
        big_spec = FunctionResourceSpec(name="big_fn", cpu=1, memory_mb=8192, timeout_s=10)
        with pytest.raises(SchedulerConfigError):
            strict_sched.submit(mem_task, big_spec, args=(1,))
    finally:
        strict_sched.shutdown()


def test_subprocess_per_function_timeout_kills_child_and_raises_function_timeout(tmp_path: Path) -> None:
    pid_file = tmp_path / "timeout_child.pid"
    sched = TaskScheduler(execution_mode="process", ipc_dir=tmp_path / "ipc")
    try:
        with modal_shim_context(scheduler=sched):
            import modal

            app = modal.App("timeout-test")
            slow = app.function(cpu=1, memory=512, timeout=0.6)(_scheduler_workers.sleep_and_record_pid)

            t0 = time.monotonic()
            with pytest.raises(modal.exception.FunctionTimeoutError):
                slow.remote(str(pid_file), 30.0)
            elapsed = time.monotonic() - t0
            assert elapsed < 6.0
            if pid_file.is_file():
                child_pid = int(pid_file.read_text(encoding="utf-8").strip())
                time.sleep(0.05)
                assert not _pid_is_alive(child_pid), f"Timed-out child PID {child_pid} still alive!"
    finally:
        sched.shutdown()


def test_subprocess_cancel_tail_cap_semantics_and_from_id_cancel(tmp_path: Path) -> None:
    """Cancelling running & queued tasks kills child process and raises FunctionCancelledError on .get()."""
    pid_file = tmp_path / "cancel_child.pid"
    sched = TaskScheduler(gpu_tokens=1, ram_budget_mb=8192, max_workers=4, execution_mode="process", ipc_dir=tmp_path / "ipc")
    try:
        with modal_shim_context(scheduler=sched):
            import modal

            app = modal.App("cancel-test")
            gpu_slow = app.function(gpu="L4", cpu=1, memory=512, timeout=30)(_scheduler_workers.sleep_and_record_pid)

            async def _exercise_tail_cap() -> None:
                c_running = await gpu_slow.spawn.aio(str(pid_file), 30.0)
                c_queued = await gpu_slow.spawn.aio(str(tmp_path / "never.pid"), 30.0)

                # Wait until first child process actually starts
                deadline = time.monotonic() + 10.0
                while not pid_file.is_file() and time.monotonic() < deadline:
                    await asyncio.sleep(0.05)
                assert pid_file.is_file(), "Child process did not start in time"
                child_pid = int(pid_file.read_text(encoding="utf-8").strip())

                # Cancel queued task directly + cancel running task via FunctionCall.from_id (matching modal_app.py:2768)
                await c_queued.cancel.aio(terminate_containers=True)
                modal.FunctionCall.from_id(c_running.object_id).cancel(terminate_containers=True)

                with pytest.raises(FunctionCancelledError):
                    await c_running.get.aio()
                with pytest.raises(FunctionCancelledError):
                    await c_queued.get.aio()

                await asyncio.sleep(0.1)
                assert not _pid_is_alive(child_pid), f"Cancelled child PID {child_pid} still alive!"
                assert not (tmp_path / "never.pid").exists()

            asyncio.run(_exercise_tail_cap())
    finally:
        sched.shutdown()


def test_cpu_pinning_thread_local_and_subprocess_and_c0_override(tmp_path: Path) -> None:
    host_cpus = os.cpu_count()
    had_affinity = hasattr(os, "sched_getaffinity")
    hook_calls: list[set[int]] = []

    # 1. Direct context manager + restoration
    with pinned_cpu_context(3, affinity_hook=hook_calls.append):
        assert os.cpu_count() == 3
        assert os.sched_getaffinity(0) == {0, 1, 2}
    assert os.cpu_count() == host_cpus
    assert hasattr(os, "sched_getaffinity") == had_affinity
    assert hook_calls == [{0, 1, 2}]

    # 2. Subprocess execution pins os.cpu_count & sched_getaffinity and honors C0 cpu_map override
    sched = TaskScheduler(
        cpu_map={"echo_cpu_and_ids": 2},
        execution_mode="process",
        ipc_dir=tmp_path / "ipc",
    )
    try:
        with modal_shim_context(scheduler=sched):
            import modal

            app = modal.App("cpu-pin-test")
            fn_override = app.function(cpu=8, memory=512, timeout=20)(_scheduler_workers.echo_cpu_and_ids)
            fn_declared = app.function(name="declared_4cpu", cpu=4, memory=512, timeout=20)(
                _scheduler_workers.echo_cpu_and_ids
            )

            res_override = fn_override.remote("override")
            assert res_override["pid"] != os.getpid()
            assert res_override["cpu_count"] == 2
            assert res_override["affinity"] == [0, 1]
            assert res_override["call_id"].startswith("fc-")
            assert res_override["input_id"].startswith("in-")

            res_declared = fn_declared.remote("declared")
            assert res_declared["cpu_count"] == 4
            assert res_declared["affinity"] == [0, 1, 2, 3]

            # .local() also pins and restores cleanly
            res_local = fn_declared.local("local")
            assert res_local["pid"] == os.getpid()
            assert res_local["cpu_count"] == 4
            assert res_local["affinity"] == [0, 1, 2, 3]
            assert os.cpu_count() == host_cpus
    finally:
        sched.shutdown()


def test_subprocess_inherits_gcs_shim_and_net_guard(tmp_path: Path) -> None:
    """Worker child processes share local GCS outbox/generation state and block outbound HTTP."""
    gcs_cfg = GcsShimConfig(staged_dir=tmp_path / "staged", outbox_dir=tmp_path / "outbox")
    bootstrap = ChildBootstrapConfig(
        gcs_config_payload=gcs_cfg.to_env_payload(),
        net_guard_enabled=True,
    )
    sched = TaskScheduler(execution_mode="process", ipc_dir=tmp_path / "ipc", bootstrap_config=bootstrap)
    try:
        with gcs_shim_context(gcs_cfg) as store, modal_shim_context(scheduler=sched):
            import modal

            app = modal.App("child-bootstrap-test")
            gcs_writer = app.function(cpu=1, memory=512, timeout=20)(_scheduler_workers.write_via_gcs_shim)
            net_probe = app.function(cpu=1, memory=512, timeout=20)(_scheduler_workers.attempt_outbound_http_in_child)

            wres = gcs_writer.remote("oof/from_child.txt", "hello-from-child")
            assert wres["pid"] != os.getpid()
            assert wres["generation"] == 1
            assert (tmp_path / "outbox" / "oof" / "from_child.txt").read_text(encoding="utf-8") == "hello-from-child"
            assert "oof/from_child.txt" in store.list_outbox_files()

            with pytest.raises(OutboundNetworkBlockedError):
                net_probe.remote("https://example.invalid/webhook")
    finally:
        sched.shutdown()


def test_process_mode_nested_spawn_and_from_id_no_deadlock(tmp_path: Path) -> None:
    """F2: nested `.spawn()` + `FunctionCall.from_id().get()` works cleanly in process/auto modes."""
    for mode in ("process", "auto"):
        sched = TaskScheduler(
            gpu_tokens=2,
            ram_budget_mb=8192,
            max_workers=4,
            execution_mode=mode,
            ipc_dir=tmp_path / f"ipc_{mode}",
        )
        try:
            with modal_shim_context(scheduler=sched):
                import modal

                app = modal.App(f"nested-test-{mode}")
                parent_fn = app.function(cpu=1, memory=1024, timeout=30)(
                    _scheduler_workers.nested_parent_spawns_children
                )
                out = parent_fn.remote([10, 20, 30])
                assert out["parent_pid"] != os.getpid()
                assert all(pid != os.getpid() and pid != out["parent_pid"] for pid in out["child_pids"])
                assert out["values"] == [11, 21, 31]
        finally:
            sched.shutdown()


def test_nested_spawn_shares_global_gpu_tokens_and_tight_ram_without_deadlock(tmp_path: Path) -> None:
    """S1 + F2: nested children share root GPU tokens & RAM budget; tight RAM does not deadlock."""
    # 1. Global GPU token cap (gpu_tokens=2 across 4 nested GPU children)
    sched_gpu = TaskScheduler(
        gpu_tokens=2,
        ram_budget_mb=16384,
        max_workers=8,
        execution_mode="process",
        ipc_dir=tmp_path / "ipc_gpu",
    )
    try:
        with modal_shim_context(scheduler=sched_gpu):
            import modal

            app = modal.App("nested-gpu-s1")
            parent_fn = app.function(cpu=1, memory=512, timeout=30)(
                _scheduler_workers.nested_gpu_fanout_parent
            )
            res = parent_fn.remote(str(tmp_path / "gpu_markers"), 4, 0.25)
            assert res["max_concurrent"] <= 2
            assert sched_gpu.peak_gpu_in_use <= 2
    finally:
        sched_gpu.shutdown()

    # 2. Tight RAM (parent=2048MB == ram_budget_mb=2048MB spawns 2 children each needing 2048MB)
    sched_ram = TaskScheduler(
        gpu_tokens=2,
        ram_budget_mb=2048,
        max_workers=2,
        execution_mode="process",
        ipc_dir=tmp_path / "ipc_ram",
    )
    try:
        with modal_shim_context(scheduler=sched_ram):
            import modal

            app = modal.App("nested-ram-s1")
            parent_fn = app.function(cpu=1, memory=2048, timeout=30)(
                _scheduler_workers.nested_tight_ram_parent
            )
            res = parent_fn.remote(str(tmp_path / "ram_markers"), 2, 0.2)
            assert res["max_concurrent"] == 1
            assert sched_ram.peak_ram_in_use_mb <= 2048
    finally:
        sched_ram.shutdown()


def test_parent_cancel_and_timeout_kill_nested_grandchild_processes(tmp_path: Path) -> None:
    """F2: cancelling or timing out a parent kills both child and nested grandchild processes."""
    sched = TaskScheduler(
        gpu_tokens=2,
        ram_budget_mb=8192,
        max_workers=4,
        execution_mode="process",
        ipc_dir=tmp_path / "ipc_cascade",
    )
    try:
        with modal_shim_context(scheduler=sched):
            import modal

            app = modal.App("cascade-kill")

            # 1. Explicit cancel cascades to grandchild
            p_pid_file = tmp_path / "cancel_parent.pid"
            c_pid_file = tmp_path / "cancel_grandchild.pid"
            fn_cancel = app.function(cpu=1, memory=512, timeout=30)(
                _scheduler_workers.nested_parent_slow_grandchild
            )
            call = fn_cancel.spawn(str(p_pid_file), str(c_pid_file), 30.0)
            deadline = time.monotonic() + 15.0
            while (not p_pid_file.is_file() or not c_pid_file.is_file()) and time.monotonic() < deadline:
                time.sleep(0.05)
            assert p_pid_file.is_file() and c_pid_file.is_file()
            p_pid = int(p_pid_file.read_text(encoding="utf-8").strip())
            c_pid = int(c_pid_file.read_text(encoding="utf-8").strip())

            call.cancel(terminate_containers=True)
            with pytest.raises(FunctionCancelledError):
                call.get()
            time.sleep(0.15)
            assert not _pid_is_alive(p_pid), f"Parent PID {p_pid} still alive after cancel"
            assert not _pid_is_alive(c_pid), f"Grandchild PID {c_pid} still alive after parent cancel"

            # 2. Parent timeout cascades to grandchild
            tp_pid_file = tmp_path / "timeout_parent.pid"
            tc_pid_file = tmp_path / "timeout_grandchild.pid"
            fn_timeout = app.function(name="nested_timeout", cpu=1, memory=512, timeout=1.5)(
                _scheduler_workers.nested_parent_slow_grandchild
            )
            with pytest.raises(FunctionTimeoutError):
                fn_timeout.remote(str(tp_pid_file), str(tc_pid_file), 30.0)
            time.sleep(0.15)
            if tp_pid_file.is_file():
                assert not _pid_is_alive(int(tp_pid_file.read_text(encoding="utf-8").strip()))
            if tc_pid_file.is_file():
                assert not _pid_is_alive(int(tc_pid_file.read_text(encoding="utf-8").strip()))
    finally:
        sched.shutdown()


def test_max_containers_concurrency_cap_enforced(tmp_path: Path) -> None:
    """S2: `@app.function(max_containers=1)` serializes concurrent calls even when workers/RAM allow more."""
    sched = TaskScheduler(
        gpu_tokens=3,
        ram_budget_mb=16384,
        max_workers=6,
        execution_mode="thread",
    )
    lock = threading.Lock()
    active = 0
    peak = 0

    def single_container_fn(idx: int) -> int:
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        try:
            time.sleep(0.1)
            return idx
        finally:
            with lock:
                active -= 1

    try:
        with modal_shim_context(scheduler=sched):
            import modal

            app = modal.App("max-containers-test")
            fn = app.function(cpu=1, memory=512, timeout=10, max_containers=1)(single_container_fn)
            calls = [fn.spawn(i) for i in range(4)]
            assert [c.get() for c in calls] == [0, 1, 2, 3]
            assert peak == 1
    finally:
        sched.shutdown()


def test_lifecycle_exception_settles_handle_immediately_without_hanging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """F2: unexpected exception inside `_execute_in_process` settles handle instead of hanging `.get()`."""
    sched = TaskScheduler(execution_mode="process", ipc_dir=tmp_path / "ipc_err")

    def _boom(*args, **kwargs):
        raise RuntimeError("injected_spawn_failure")

    monkeypatch.setattr(sched, "_execute_in_process", _boom)
    try:
        spec = FunctionResourceSpec(name="boom_fn", cpu=1, memory_mb=256, timeout_s=30)
        handle = sched.submit(_scheduler_workers.leaf_add_one, spec, args=(1,))
        t0 = time.monotonic()
        with pytest.raises(RuntimeError, match="injected_spawn_failure"):
            handle.get(timeout=5.0)
        assert (time.monotonic() - t0) < 2.0
    finally:
        sched.shutdown()


def test_zero_pickle_ipc_codec_roundtrip_and_exception_reconstruction(tmp_path: Path) -> None:
    """F1: zero-pickle JSON IPC round-trips complex Python/NumPy types & shim exceptions cleanly."""
    sched = TaskScheduler(execution_mode="process", ipc_dir=tmp_path / "ipc_codec")
    try:
        with modal_shim_context(scheduler=sched):
            import modal

            app = modal.App("codec-test")
            echo_fn = app.function(cpu=1, memory=512, timeout=20)(_scheduler_workers.echo_complex_types)
            err_fn = app.function(cpu=1, memory=512, timeout=20)(
                _scheduler_workers.raise_stage_missing_in_child
            )

            sample = {
                "tuple": (1, "two", (3, 4)),
                "set": {"a", "b"},
                "frozenset": frozenset({10, 20}),
                "path": Path("/tmp/sample/file.npz"),
                "bytes": b"\x00\x01\xfe\xff",
                "bytearray": bytearray(b"hello"),
                "date": dt.date(2026, 12, 16),
                "datetime": dt.datetime(2026, 12, 16, 10, 30, tzinfo=dt.timezone.utc),
                "nan": float("nan"),
                "inf": float("inf"),
                "ninf": float("-inf"),
                "int_keys": {1: "one", 2: "two"},
                "reserved_key": {"__r33_t__": "not_a_tag", "k": 1},
                "ndarray_f32": np.asarray([[1.5, 2.5], [3.5, 4.5]], dtype=np.float32),
                "ndarray_str": np.asarray(["2330", "2317"], dtype="<U4"),
            }
            got = echo_fn.remote(sample)
            assert got["tuple"] == sample["tuple"]
            assert got["set"] == sample["set"]
            assert got["frozenset"] == sample["frozenset"]
            assert got["path"] == sample["path"]
            assert got["bytes"] == sample["bytes"]
            assert got["bytearray"] == sample["bytearray"]
            assert got["date"] == sample["date"]
            assert got["datetime"] == sample["datetime"]
            assert math.isnan(got["nan"])
            assert math.isinf(got["inf"]) and got["inf"] > 0
            assert math.isinf(got["ninf"]) and got["ninf"] < 0
            assert got["int_keys"] == sample["int_keys"]
            assert got["reserved_key"] == sample["reserved_key"]
            assert np.array_equal(got["ndarray_f32"], sample["ndarray_f32"])
            assert got["ndarray_f32"].dtype == np.float32
            assert np.array_equal(got["ndarray_str"], sample["ndarray_str"])

            with pytest.raises(ColabStageMissingError) as exc_info:
                err_fn.remote("universal/prep/missing.npz")
            assert str(exc_info.value) == "colab_stage_missing:universal/prep/missing.npz"
    finally:
        sched.shutdown()


def test_shim_tree_has_zero_pickle_and_satisfies_m4_ast_contract() -> None:
    """F1: non-test files under `scripts/r33_colab/shim/` contain 0 pickle imports or unsafe loaders."""
    shim_root = Path(__file__).resolve().parents[1]
    forbidden_modules = {"pickle", "_pickle", "cloudpickle", "dill", "joblib"}
    violations: list[str] = []

    for py_file in sorted(shim_root.rglob("*.py")):
        rel = py_file.relative_to(shim_root).as_posix()
        if rel.startswith("tests/"):
            continue
        tree = ast.parse(py_file.read_text(encoding="utf-8-sig"), filename=rel)
        aliases: dict[str, str] = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    root_mod = alias.name.split(".")[0]
                    if root_mod in forbidden_modules:
                        violations.append(f"{rel}:{node.lineno}:import {alias.name}")
                    aliases[alias.asname or alias.name] = alias.name
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                if mod.split(".")[0] in forbidden_modules:
                    violations.append(f"{rel}:{node.lineno}:from {mod} import ...")
                for alias in node.names:
                    aliases[alias.asname or alias.name] = f"{mod}.{alias.name}" if mod else alias.name
            elif isinstance(node, ast.Call):
                parts: list[str] = []
                cur: ast.AST = node.func
                while isinstance(cur, ast.Attribute):
                    parts.append(cur.attr)
                    cur = cur.value
                if isinstance(cur, ast.Name):
                    parts.append(aliases.get(cur.id, cur.id))
                    resolved = ".".join(reversed(parts))
                    if resolved in ("numpy.load", "np.load"):
                        ap = next(
                            (
                                kw.value.value
                                for kw in node.keywords
                                if kw.arg == "allow_pickle" and isinstance(kw.value, ast.Constant)
                            ),
                            "<MISSING>",
                        )
                        if ap is not False:
                            violations.append(f"{rel}:{node.lineno}:{resolved}(allow_pickle={ap})")
                    elif resolved == "torch.load":
                        wo = next(
                            (
                                kw.value.value
                                for kw in node.keywords
                                if kw.arg == "weights_only" and isinstance(kw.value, ast.Constant)
                            ),
                            "<MISSING>",
                        )
                        if wo is not True:
                            violations.append(f"{rel}:{node.lineno}:torch.load(weights_only={wo})")

    assert violations == [], f"M4 zero-pickle violations in shim: {violations}"
