"""Local task scheduler for the R33 Colab execution shim (`#663-C2`).

Capabilities (SPEC §2.1–§2.3, SUBCARDS C2):
- Local process isolation (`execution_mode="process"` / `"auto"`) plus optional `"thread"` mode
  for in-process unit tests or non-picklable closures.
- GPU token pool: default 2, hard upper limit 3 (`gpu_tokens > 3` raises `SchedulerConfigError`).
- RAM budget allocation & queuing honoring `@app.function(memory=...)` declarations.
- Per-function timeout enforcement (`@app.function(timeout=...)`) that kills timed-out child
  processes and raises `FunctionTimeoutError`.
- `.cancel(terminate_containers=...)` semantics matching `walk_forward_orchestrator` tail cap
  (cancels queued tasks before start, kills running child processes, raises `FunctionCancelledError`
  on subsequent `.get()` / `.get.aio()`).
- Context-safe CPU pinning (`os.cpu_count` and `os.sched_getaffinity`) to each function's
  declared `cpu` (or C0 `cpu_map` override), restored cleanly on task exit.
"""
from __future__ import annotations

import asyncio
import contextlib
import contextvars
import dataclasses
import importlib
import json
import math
import multiprocessing
import os
import pickle
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Iterator, Literal, Mapping

from .exceptions import (
    FunctionCancelledError,
    FunctionTimeoutError,
    RemoteExecutionError,
    SchedulerConfigError,
)

DEFAULT_GPU_TOKENS = 2
MAX_GPU_TOKENS = 3
DEFAULT_RAM_BUDGET_MB = 48 * 1024  # 48 GiB default for Colab L4 (53 GiB host)

# ContextVar-backed CPU pinning so concurrent threads never clobber one another's pinned CPU count.
_PINNED_CPU_VAR: contextvars.ContextVar[int | None] = contextvars.ContextVar(
    "r33_shim_pinned_cpu_count", default=None
)
_CURRENT_CALL_ID_VAR: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "r33_shim_current_function_call_id", default=None
)
_CURRENT_INPUT_ID_VAR: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "r33_shim_current_input_id", default=None
)

_CPU_PATCH_LOCK = threading.RLock()
_CPU_PATCH_REFCOUNT = 0
_ORIG_CPU_COUNT: Callable[[], int | None] | None = None
_HAD_SCHED_GETAFFINITY = False
_ORIG_SCHED_GETAFFINITY: Callable[[int], set[int]] | None = None


def current_function_call_id() -> str | None:
    val = _CURRENT_CALL_ID_VAR.get()
    if val is not None:
        return val
    return os.environ.get("R33_SHIM_FUNCTION_CALL_ID") or None


def current_input_id() -> str | None:
    val = _CURRENT_INPUT_ID_VAR.get()
    if val is not None:
        return val
    return os.environ.get("R33_SHIM_INPUT_ID") or None


def parse_cpu_count(cpu_spec: Any, *, default: int = 1) -> int:
    """Normalize Modal `@app.function(cpu=...)` (int/float/tuple) to a positive integer CPU count."""
    if cpu_spec is None:
        return max(1, int(default))
    if isinstance(cpu_spec, (tuple, list)):
        if not cpu_spec:
            return max(1, int(default))
        cpu_spec = cpu_spec[0]
    val = float(cpu_spec)
    if not math.isfinite(val) or val <= 0:
        return max(1, int(default))
    return max(1, int(math.ceil(val)))


def parse_memory_mb(memory_spec: Any, *, default_mb: int = 1024) -> int:
    """Normalize Modal `@app.function(memory=...)` (int/tuple in MiB) to positive integer MiB."""
    if memory_spec is None:
        return max(1, int(default_mb))
    if isinstance(memory_spec, (tuple, list)):
        if not memory_spec:
            return max(1, int(default_mb))
        memory_spec = memory_spec[0]
    val = int(round(float(memory_spec)))
    return max(1, val)


def parse_uses_gpu(gpu_spec: Any) -> bool:
    if gpu_spec is None or gpu_spec is False:
        return False
    if isinstance(gpu_spec, str):
        return bool(gpu_spec.strip())
    if isinstance(gpu_spec, (list, tuple, set)):
        return len(gpu_spec) > 0
    return bool(gpu_spec)


def _install_cpu_patch_locked() -> None:
    global _CPU_PATCH_REFCOUNT, _ORIG_CPU_COUNT, _HAD_SCHED_GETAFFINITY, _ORIG_SCHED_GETAFFINITY
    if _CPU_PATCH_REFCOUNT == 0:
        _ORIG_CPU_COUNT = os.cpu_count
        _HAD_SCHED_GETAFFINITY = hasattr(os, "sched_getaffinity")
        _ORIG_SCHED_GETAFFINITY = getattr(os, "sched_getaffinity", None)

        orig_cpu_count = _ORIG_CPU_COUNT
        orig_sched_getaffinity = _ORIG_SCHED_GETAFFINITY

        def _patched_cpu_count() -> int | None:
            pinned = _PINNED_CPU_VAR.get()
            if pinned is not None:
                return pinned
            return orig_cpu_count() if orig_cpu_count is not None else None

        def _patched_sched_getaffinity(pid: int) -> set[int]:
            pinned = _PINNED_CPU_VAR.get()
            if pinned is not None and pid in (0, os.getpid()):
                return set(range(pinned))
            if orig_sched_getaffinity is not None:
                return orig_sched_getaffinity(pid)
            count = orig_cpu_count() if orig_cpu_count is not None else 1
            return set(range(max(1, int(count or 1))))

        os.cpu_count = _patched_cpu_count  # type: ignore[assignment]
        os.sched_getaffinity = _patched_sched_getaffinity  # type: ignore[attr-defined]
    _CPU_PATCH_REFCOUNT += 1


def _uninstall_cpu_patch_locked() -> None:
    global _CPU_PATCH_REFCOUNT
    if _CPU_PATCH_REFCOUNT <= 0:
        return
    _CPU_PATCH_REFCOUNT -= 1
    if _CPU_PATCH_REFCOUNT == 0:
        if _ORIG_CPU_COUNT is not None:
            os.cpu_count = _ORIG_CPU_COUNT  # type: ignore[assignment]
        if _HAD_SCHED_GETAFFINITY and _ORIG_SCHED_GETAFFINITY is not None:
            os.sched_getaffinity = _ORIG_SCHED_GETAFFINITY  # type: ignore[attr-defined]
        elif not _HAD_SCHED_GETAFFINITY and hasattr(os, "sched_getaffinity"):
            delattr(os, "sched_getaffinity")


@contextlib.contextmanager
def pinned_cpu_context(
    cpu_count: int,
    *,
    affinity_hook: Callable[[set[int]], None] | None = None,
) -> Iterator[int]:
    """Pin `os.cpu_count()` and `os.sched_getaffinity(0)` to `cpu_count` and restore on exit."""
    pinned = max(1, int(cpu_count))
    with _CPU_PATCH_LOCK:
        _install_cpu_patch_locked()
    token = _PINNED_CPU_VAR.set(pinned)
    if affinity_hook is not None:
        affinity_hook(set(range(pinned)))
    try:
        yield pinned
    finally:
        _PINNED_CPU_VAR.reset(token)
        with _CPU_PATCH_LOCK:
            _uninstall_cpu_patch_locked()


@dataclasses.dataclass(frozen=True)
class FunctionResourceSpec:
    """Normalized resource requirements extracted from `@app.function(...)`."""

    name: str
    cpu: int = 1
    memory_mb: int = 1024
    gpu: Any = None
    timeout_s: float = 300.0
    max_containers: int | None = None
    retries: int = 0

    @property
    def uses_gpu(self) -> bool:
        return parse_uses_gpu(self.gpu)


@dataclasses.dataclass(frozen=True)
class FunctionStats:
    """Modal `FunctionStats`-compatible snapshot returned by `get_current_stats()`."""

    backlog: int
    num_total_runners: int


@dataclasses.dataclass(frozen=True)
class ChildBootstrapConfig:
    """Serializable configuration forwarded to isolated worker subprocesses."""

    gcs_config_payload: dict[str, Any] | None = None
    net_guard_enabled: bool = True
    sys_path: tuple[str, ...] = ()
    env_overrides: dict[str, str] = dataclasses.field(default_factory=dict)
    cpu_map: dict[str, int] = dataclasses.field(default_factory=dict)
    gpu_tokens: int = DEFAULT_GPU_TOKENS
    ram_budget_mb: int = DEFAULT_RAM_BUDGET_MB


def _resolve_target(module_name: str, qualname: str) -> Callable[..., Any]:
    mod = importlib.import_module(module_name)
    obj: Any = mod
    for part in qualname.split("."):
        obj = getattr(obj, part)
    # Unwrap ModalShimFunction if the module attribute is decorated.
    raw = getattr(obj, "_raw_fn", None)
    if callable(raw):
        return raw
    if callable(obj):
        return obj
    raise RemoteExecutionError(f"target_not_callable:{module_name}.{qualname}")


def _subprocess_worker_entry(
    *,
    module_name: str | None,
    qualname: str | None,
    pickled_fn_path: str | None,
    args_path: str,
    result_path: str,
    cpu_count: int,
    call_id: str,
    input_id: str,
    bootstrap_payload: dict[str, Any] | None,
) -> None:
    """Top-level spawn worker entrypoint for isolated task execution."""
    try:
        if bootstrap_payload:
            for p in reversed(bootstrap_payload.get("sys_path") or ()):
                if p and p not in sys.path:
                    sys.path.insert(0, p)
            for k, v in (bootstrap_payload.get("env_overrides") or {}).items():
                os.environ[str(k)] = str(v)

            if bootstrap_payload.get("net_guard_enabled", True):
                from scripts.r33_colab.shim.net_guard import install_net_guard
                install_net_guard()

            gcs_payload = bootstrap_payload.get("gcs_config_payload")
            if gcs_payload:
                from scripts.r33_colab.shim.gcs_shim.mirror import GcsShimConfig, install_gcs_shim
                install_gcs_shim(GcsShimConfig.from_env_payload(gcs_payload))

            from scripts.r33_colab.shim.modal_shim.api import install_modal_shim
            child_sched = TaskScheduler(
                gpu_tokens=int(bootstrap_payload.get("gpu_tokens", DEFAULT_GPU_TOKENS)),
                ram_budget_mb=int(bootstrap_payload.get("ram_budget_mb", DEFAULT_RAM_BUDGET_MB)),
                cpu_map=dict(bootstrap_payload.get("cpu_map") or {}),
                execution_mode="auto",
                bootstrap_config=ChildBootstrapConfig(
                    gcs_config_payload=gcs_payload,
                    net_guard_enabled=bool(bootstrap_payload.get("net_guard_enabled", True)),
                    sys_path=tuple(bootstrap_payload.get("sys_path") or ()),
                    env_overrides=dict(bootstrap_payload.get("env_overrides") or {}),
                    cpu_map=dict(bootstrap_payload.get("cpu_map") or {}),
                    gpu_tokens=int(bootstrap_payload.get("gpu_tokens", DEFAULT_GPU_TOKENS)),
                    ram_budget_mb=int(bootstrap_payload.get("ram_budget_mb", DEFAULT_RAM_BUDGET_MB)),
                ),
            )
            install_modal_shim(scheduler=child_sched)

        os.environ["R33_SHIM_FUNCTION_CALL_ID"] = call_id
        os.environ["R33_SHIM_INPUT_ID"] = input_id
        call_tok = _CURRENT_CALL_ID_VAR.set(call_id)
        input_tok = _CURRENT_INPUT_ID_VAR.set(input_id)
        try:
            with open(args_path, "rb") as fh:
                args, kwargs = pickle.load(fh)
            if module_name and qualname:
                fn = _resolve_target(module_name, qualname)
            elif pickled_fn_path:
                with open(pickled_fn_path, "rb") as fh:
                    fn = pickle.load(fh)
            else:
                raise RemoteExecutionError("subprocess_worker_missing_target")

            with pinned_cpu_context(cpu_count):
                value = fn(*args, **kwargs)
            outcome = ("ok", value)
        finally:
            _CURRENT_CALL_ID_VAR.reset(call_tok)
            _CURRENT_INPUT_ID_VAR.reset(input_tok)
    except BaseException as exc:  # noqa: BLE001
        try:
            pickle.dumps(exc)
            outcome = ("exc", exc)
        except Exception:
            outcome = ("exc_str", (type(exc).__name__, str(exc)))

    tmp = result_path + ".tmp"
    with open(tmp, "wb") as fh:
        pickle.dump(outcome, fh, protocol=pickle.HIGHEST_PROTOCOL)
    os.replace(tmp, result_path)


class TaskHandle:
    """Handle for a scheduled task backing `ModalShimFunctionCall`."""

    def __init__(
        self,
        *,
        scheduler: TaskScheduler,
        spec: FunctionResourceSpec,
        object_id: str,
        input_id: str,
    ) -> None:
        self._scheduler = scheduler
        self.spec = spec
        self.object_id = object_id
        self.input_id = input_id

        self._lock = threading.RLock()
        self._done_event = threading.Event()
        self._cancel_event = threading.Event()
        self._state: Literal["queued", "running", "completed", "failed", "timed_out", "cancelled"] = "queued"
        self._result: Any = None
        self._exception: BaseException | None = None
        self._proc: Any = None
        self._callbacks: list[Callable[[TaskHandle], None]] = []

    @property
    def state(self) -> str:
        with self._lock:
            return self._state

    @property
    def cancelled(self) -> bool:
        with self._lock:
            return self._state == "cancelled" or self._cancel_event.is_set()

    def _set_running(self, proc: Any = None) -> None:
        with self._lock:
            if self._state == "queued":
                self._state = "running"
            self._proc = proc

    def _set_proc(self, proc: Any) -> None:
        with self._lock:
            self._proc = proc

    def _finish(
        self,
        *,
        state: Literal["completed", "failed", "timed_out", "cancelled"],
        result: Any = None,
        exception: BaseException | None = None,
    ) -> None:
        with self._lock:
            if self._done_event.is_set():
                return
            self._state = state
            self._result = result
            self._exception = exception
            self._proc = None
            self._done_event.set()
            callbacks = list(self._callbacks)
            self._callbacks.clear()
        for cb in callbacks:
            try:
                cb(self)
            except Exception:
                pass

    def add_done_callback(self, callback: Callable[[TaskHandle], None]) -> None:
        call_now = False
        with self._lock:
            if self._done_event.is_set():
                call_now = True
            else:
                self._callbacks.append(callback)
        if call_now:
            callback(self)

    def cancel(self, terminate_containers: bool = False) -> None:
        """Cancel a queued or running task (kills child process if running)."""
        proc_to_kill = None
        with self._lock:
            if self._done_event.is_set():
                return
            self._cancel_event.set()
            proc_to_kill = self._proc
            if self._state == "queued":
                # Transition immediately; scheduler wake-up drops it from queue.
                self._finish(
                    state="cancelled",
                    exception=FunctionCancelledError(f"function_call_cancelled:{self.spec.name}:{self.object_id}"),
                )
        if proc_to_kill is not None:
            try:
                if proc_to_kill.is_alive():
                    if terminate_containers:
                        proc_to_kill.kill()
                    else:
                        proc_to_kill.terminate()
            except Exception:
                pass
        self._scheduler._notify_state_change()

    def get(self, timeout: float | None = None) -> Any:
        """Block until the task settles and return its result or raise its exception."""
        finished = self._done_event.wait(timeout=timeout)
        if not finished:
            raise TimeoutError(f"function_call_get_timeout:{self.spec.name}:{self.object_id}")
        with self._lock:
            if self._exception is not None:
                raise self._exception
            return self._result

    async def get_async(self, timeout: float | None = None) -> Any:
        """Await task settlement without blocking the asyncio event loop."""
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()

        def _resolve(_h: TaskHandle) -> None:
            if fut.done():
                return
            with self._lock:
                exc = self._exception
                res = self._result
            if exc is not None:
                loop.call_soon_threadsafe(fut.set_exception, exc)
            else:
                loop.call_soon_threadsafe(fut.set_result, res)

        self.add_done_callback(_resolve)
        if timeout is not None:
            return await asyncio.wait_for(fut, timeout=timeout)
        return await fut


class TaskScheduler:
    """Resource-bounded local task scheduler for Modal shim execution."""

    def __init__(
        self,
        *,
        gpu_tokens: int = DEFAULT_GPU_TOKENS,
        ram_budget_mb: int = DEFAULT_RAM_BUDGET_MB,
        max_workers: int = 8,
        cpu_map: Mapping[str, int | float] | None = None,
        execution_mode: Literal["auto", "process", "thread"] = "auto",
        clamp_oversized_memory: bool = True,
        ipc_dir: Path | None = None,
        bootstrap_config: ChildBootstrapConfig | None = None,
        affinity_hook: Callable[[set[int]], None] | None = None,
    ) -> None:
        gpu_n = int(gpu_tokens)
        if gpu_n < 1 or gpu_n > MAX_GPU_TOKENS:
            raise SchedulerConfigError(
                f"invalid_gpu_tokens:{gpu_n}:must_be_between_1_and_{MAX_GPU_TOKENS}"
            )
        ram_n = int(ram_budget_mb)
        if ram_n <= 0:
            raise SchedulerConfigError(f"invalid_ram_budget_mb:{ram_n}")
        workers_n = int(max_workers)
        if workers_n < 1:
            raise SchedulerConfigError(f"invalid_max_workers:{workers_n}")
        if execution_mode not in {"auto", "process", "thread"}:
            raise SchedulerConfigError(f"invalid_execution_mode:{execution_mode!r}")

        self.gpu_tokens_total = gpu_n
        self.ram_budget_mb_total = ram_n
        self.max_workers = workers_n
        self.execution_mode = execution_mode
        self.clamp_oversized_memory = bool(clamp_oversized_memory)
        self.cpu_map: dict[str, int] = {
            str(k): parse_cpu_count(v) for k, v in (cpu_map or {}).items()
        }
        self.bootstrap_config = bootstrap_config
        self.affinity_hook = affinity_hook

        if ipc_dir is not None:
            self._ipc_dir = Path(ipc_dir).resolve()
            self._ipc_dir.mkdir(parents=True, exist_ok=True)
            self._owns_ipc_dir = False
        else:
            self._ipc_dir = Path(tempfile.mkdtemp(prefix="r33_shim_ipc_")).resolve()
            self._owns_ipc_dir = True

        self._cond = threading.Condition(threading.RLock())
        self._available_gpu_tokens = gpu_n
        self._available_ram_mb = ram_n
        self._active_workers = 0
        self._shutdown = False

        self._calls: dict[str, TaskHandle] = {}
        self._queued_by_fn: dict[str, int] = {}
        self._running_by_fn: dict[str, int] = {}
        self._threads: list[threading.Thread] = []

        # Telemetry counters (useful for scheduler tests & receipts).
        self.peak_gpu_in_use = 0
        self.peak_ram_in_use_mb = 0
        self.total_submitted = 0

    def resolve_cpu_for(self, spec: FunctionResourceSpec) -> int:
        if spec.name in self.cpu_map:
            return self.cpu_map[spec.name]
        return parse_cpu_count(spec.cpu)

    def _notify_state_change(self) -> None:
        with self._cond:
            self._cond.notify_all()

    def get_function_stats(self, fn_name: str) -> FunctionStats:
        with self._cond:
            return FunctionStats(
                backlog=int(self._queued_by_fn.get(fn_name, 0)),
                num_total_runners=int(self._running_by_fn.get(fn_name, 0)),
            )

    def get_call(self, object_id: str) -> TaskHandle | None:
        with self._cond:
            return self._calls.get(str(object_id))

    def _can_use_process(self, fn: Callable[..., Any]) -> bool:
        if self.execution_mode == "thread":
            return False
        mod = getattr(fn, "__module__", None)
        qual = getattr(fn, "__qualname__", None)
        importable = bool(mod and qual and "<locals>" not in qual and mod != "__main__")
        if self.execution_mode == "process":
            if importable:
                return True
            try:
                pickle.dumps(fn)
                return True
            except Exception as exc:
                raise SchedulerConfigError(
                    f"function_not_picklable_in_process_mode:{getattr(fn, '__name__', fn)}:{exc}"
                ) from exc
        # auto mode: prefer process for importable top-level functions, fall back to thread for closures.
        return importable

    def submit(
        self,
        fn: Callable[..., Any],
        spec: FunctionResourceSpec,
        args: tuple[Any, ...] = (),
        kwargs: dict[str, Any] | None = None,
    ) -> TaskHandle:
        call_kwargs = dict(kwargs or {})
        eff_ram_mb = int(spec.memory_mb)
        if eff_ram_mb > self.ram_budget_mb_total:
            if self.clamp_oversized_memory:
                eff_ram_mb = self.ram_budget_mb_total
            else:
                raise SchedulerConfigError(
                    f"task_memory_exceeds_ram_budget:{spec.name}:{eff_ram_mb}>{self.ram_budget_mb_total}"
                )

        use_process = self._can_use_process(fn)
        call_id = f"fc-{uuid.uuid4().hex[:16]}"
        input_id = f"in-{uuid.uuid4().hex[:16]}"
        handle = TaskHandle(scheduler=self, spec=spec, object_id=call_id, input_id=input_id)

        with self._cond:
            if self._shutdown:
                raise SchedulerConfigError("scheduler_already_shutdown")
            self._calls[call_id] = handle
            self._queued_by_fn[spec.name] = self._queued_by_fn.get(spec.name, 0) + 1
            self.total_submitted += 1

        worker_thread = threading.Thread(
            target=self._run_lifecycle,
            args=(handle, fn, spec, args, call_kwargs, eff_ram_mb, use_process),
            name=f"r33-sched-{spec.name}-{call_id[-6:]}",
            daemon=True,
        )
        with self._cond:
            self._threads.append(worker_thread)
        worker_thread.start()
        return handle

    def _run_lifecycle(
        self,
        handle: TaskHandle,
        fn: Callable[..., Any],
        spec: FunctionResourceSpec,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        eff_ram_mb: int,
        use_process: bool,
    ) -> None:
        acquired = False
        try:
            # 1. Wait until GPU token + RAM budget + worker slot are all available atomically.
            with self._cond:
                while True:
                    if handle._cancel_event.is_set() or self._shutdown:
                        self._queued_by_fn[spec.name] = max(0, self._queued_by_fn.get(spec.name, 1) - 1)
                        handle._finish(
                            state="cancelled",
                            exception=FunctionCancelledError(
                                f"function_call_cancelled:{spec.name}:{handle.object_id}"
                            ),
                        )
                        return
                    gpu_ok = (not spec.uses_gpu) or (self._available_gpu_tokens >= 1)
                    ram_ok = self._available_ram_mb >= eff_ram_mb
                    worker_ok = self._active_workers < self.max_workers
                    if gpu_ok and ram_ok and worker_ok:
                        if spec.uses_gpu:
                            self._available_gpu_tokens -= 1
                        self._available_ram_mb -= eff_ram_mb
                        self._active_workers += 1
                        self._queued_by_fn[spec.name] = max(0, self._queued_by_fn.get(spec.name, 1) - 1)
                        self._running_by_fn[spec.name] = self._running_by_fn.get(spec.name, 0) + 1
                        gpu_in_use = self.gpu_tokens_total - self._available_gpu_tokens
                        ram_in_use = self.ram_budget_mb_total - self._available_ram_mb
                        if gpu_in_use > self.peak_gpu_in_use:
                            self.peak_gpu_in_use = gpu_in_use
                        if ram_in_use > self.peak_ram_in_use_mb:
                            self.peak_ram_in_use_mb = ram_in_use
                        acquired = True
                        break
                    self._cond.wait(timeout=0.05)

            handle._set_running()
            pinned_cpus = self.resolve_cpu_for(spec)

            if use_process:
                self._execute_in_process(handle, fn, spec, args, kwargs, pinned_cpus)
            else:
                self._execute_in_thread(handle, fn, spec, args, kwargs, pinned_cpus)
        finally:
            if acquired:
                with self._cond:
                    if spec.uses_gpu:
                        self._available_gpu_tokens += 1
                    self._available_ram_mb += eff_ram_mb
                    self._active_workers = max(0, self._active_workers - 1)
                    self._running_by_fn[spec.name] = max(0, self._running_by_fn.get(spec.name, 1) - 1)
                    self._cond.notify_all()

    def _execute_in_process(
        self,
        handle: TaskHandle,
        fn: Callable[..., Any],
        spec: FunctionResourceSpec,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        pinned_cpus: int,
    ) -> None:
        self._ipc_dir.mkdir(parents=True, exist_ok=True)
        args_path = self._ipc_dir / f"{handle.object_id}.args.pkl"
        result_path = self._ipc_dir / f"{handle.object_id}.res.pkl"
        fn_path: Path | None = None

        try:
            with args_path.open("wb") as fh:
                pickle.dump((args, kwargs), fh, protocol=pickle.HIGHEST_PROTOCOL)

            mod = getattr(fn, "__module__", None)
            qual = getattr(fn, "__qualname__", None)
            importable = bool(mod and qual and "<locals>" not in qual and mod != "__main__")
            if not importable:
                fn_path = self._ipc_dir / f"{handle.object_id}.fn.pkl"
                with fn_path.open("wb") as fh:
                    pickle.dump(fn, fh, protocol=pickle.HIGHEST_PROTOCOL)
                mod = None
                qual = None

            bootstrap_payload = (
                dataclasses.asdict(self.bootstrap_config)
                if self.bootstrap_config is not None
                else None
            )

            ctx = multiprocessing.get_context("spawn")
            proc = ctx.Process(
                target=_subprocess_worker_entry,
                kwargs={
                    "module_name": mod,
                    "qualname": qual,
                    "pickled_fn_path": str(fn_path) if fn_path is not None else None,
                    "args_path": str(args_path),
                    "result_path": str(result_path),
                    "cpu_count": pinned_cpus,
                    "call_id": handle.object_id,
                    "input_id": handle.input_id,
                    "bootstrap_payload": bootstrap_payload,
                },
                daemon=True,
            )
            handle._set_proc(proc)
            proc.start()

            deadline = time.monotonic() + float(spec.timeout_s)
            while proc.is_alive():
                if handle._cancel_event.is_set():
                    try:
                        proc.kill()
                    except Exception:
                        pass
                    proc.join(timeout=2.0)
                    handle._finish(
                        state="cancelled",
                        exception=FunctionCancelledError(
                            f"function_call_cancelled:{spec.name}:{handle.object_id}"
                        ),
                    )
                    return

                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    try:
                        proc.kill()
                    except Exception:
                        pass
                    proc.join(timeout=2.0)
                    handle._finish(
                        state="timed_out",
                        exception=FunctionTimeoutError(
                            f"function_timeout:{spec.name}:timeout_s={spec.timeout_s}"
                        ),
                    )
                    return

                proc.join(timeout=min(0.05, remaining))

            if handle._cancel_event.is_set():
                handle._finish(
                    state="cancelled",
                    exception=FunctionCancelledError(
                        f"function_call_cancelled:{spec.name}:{handle.object_id}"
                    ),
                )
                return

            if result_path.is_file():
                with result_path.open("rb") as fh:
                    status, payload = pickle.load(fh)
                if status == "ok":
                    handle._finish(state="completed", result=payload)
                elif status == "exc":
                    handle._finish(state="failed", exception=payload)
                else:
                    exc_type_name, exc_msg = payload
                    handle._finish(
                        state="failed",
                        exception=RemoteExecutionError(f"{exc_type_name}:{exc_msg}"),
                    )
            else:
                handle._finish(
                    state="failed",
                    exception=RemoteExecutionError(
                        f"worker_process_exited_without_result:{spec.name}:exitcode={proc.exitcode}"
                    ),
                )
        finally:
            args_path.unlink(missing_ok=True)
            result_path.unlink(missing_ok=True)
            if fn_path is not None:
                fn_path.unlink(missing_ok=True)

    def _execute_in_thread(
        self,
        handle: TaskHandle,
        fn: Callable[..., Any],
        spec: FunctionResourceSpec,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        pinned_cpus: int,
    ) -> None:
        outcome: dict[str, Any] = {}
        done = threading.Event()

        def _runner() -> None:
            call_tok = _CURRENT_CALL_ID_VAR.set(handle.object_id)
            input_tok = _CURRENT_INPUT_ID_VAR.set(handle.input_id)
            try:
                with pinned_cpu_context(pinned_cpus, affinity_hook=self.affinity_hook):
                    outcome["result"] = fn(*args, **kwargs)
                    outcome["ok"] = True
            except BaseException as exc:  # noqa: BLE001
                outcome["exc"] = exc
                outcome["ok"] = False
            finally:
                _CURRENT_CALL_ID_VAR.reset(call_tok)
                _CURRENT_INPUT_ID_VAR.reset(input_tok)
                done.set()

        t = threading.Thread(target=_runner, daemon=True)
        t.start()

        deadline = time.monotonic() + float(spec.timeout_s)
        while not done.is_set():
            if handle._cancel_event.is_set():
                handle._finish(
                    state="cancelled",
                    exception=FunctionCancelledError(
                        f"function_call_cancelled:{spec.name}:{handle.object_id}"
                    ),
                )
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                handle._finish(
                    state="timed_out",
                    exception=FunctionTimeoutError(
                        f"function_timeout:{spec.name}:timeout_s={spec.timeout_s}"
                    ),
                )
                return
            done.wait(timeout=min(0.05, remaining))

        if handle._cancel_event.is_set():
            handle._finish(
                state="cancelled",
                exception=FunctionCancelledError(
                    f"function_call_cancelled:{spec.name}:{handle.object_id}"
                ),
            )
            return

        if outcome.get("ok"):
            handle._finish(state="completed", result=outcome["result"])
        else:
            handle._finish(state="failed", exception=outcome.get("exc"))

    def shutdown(self, *, cancel_pending: bool = True) -> None:
        with self._cond:
            self._shutdown = True
            calls = list(self._calls.values())
            self._cond.notify_all()
        if cancel_pending:
            for handle in calls:
                if handle.state in ("queued", "running"):
                    handle.cancel(terminate_containers=True)
        if self._owns_ipc_dir and self._ipc_dir.is_dir():
            for fp in self._ipc_dir.glob("*"):
                fp.unlink(missing_ok=True)
            try:
                self._ipc_dir.rmdir()
            except OSError:
                pass


__all__ = [
    "ChildBootstrapConfig",
    "DEFAULT_GPU_TOKENS",
    "DEFAULT_RAM_BUDGET_MB",
    "FunctionResourceSpec",
    "FunctionStats",
    "MAX_GPU_TOKENS",
    "TaskHandle",
    "TaskScheduler",
    "current_function_call_id",
    "current_input_id",
    "parse_cpu_count",
    "parse_memory_mb",
    "parse_uses_gpu",
    "pinned_cpu_context",
]
