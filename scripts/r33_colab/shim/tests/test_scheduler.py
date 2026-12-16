"""Tests for `TaskScheduler`: GPU tokens, RAM budget queuing, timeout kill, .cancel() tail cap, CPU pinning."""
from __future__ import annotations

import asyncio
import os
import threading
import time
from pathlib import Path

import pytest

from scripts.r33_colab.shim.exceptions import (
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
