"""Local task scheduler for the R33 Colab execution shim (`#663-C2`).

Capabilities (SPEC §2.1–§2.3, SUBCARDS C2):
- Zero-pickle process isolation (`subprocess.Popen(..., start_new_session=True)` + structured
  JSON IPC) with optional `"thread"` mode for in-process unit tests or local closures.
- Centralized loopback JSON-RPC broker in the root `TaskScheduler` so nested `.spawn()` /
  `.remote()` / `FunctionCall.from_id()` / `.cancel()` / stats calls inside child workers
  share ONE global GPU token pool, RAM budget, `max_workers`, and per-function `max_containers`
  without daemonic process deadlocks (`AssertionError`).
- GPU token pool: default 2, hard upper limit 3 (`gpu_tokens > 3` raises `SchedulerConfigError`).
- RAM budget allocation & queuing honoring `@app.function(memory=...)` declarations, with
  deadlock-free ancestor RAM lending when a parent is blocked waiting in `.get()`.
- Per-function `max_containers` concurrency cap honoring `@app.function(max_containers=...)`.
- Per-function timeout enforcement (`@app.function(timeout=...)`) and `.cancel()` tail-cap
  semantics killing the entire POSIX process group (`os.killpg`) AND transitively cancelling
  nested child tasks spawned via the broker (zero orphan grandchildren).
- Context-safe CPU pinning (`os.cpu_count` and `os.sched_getaffinity`) to each function's
  declared `cpu` (or C0 `cpu_map` override), restored cleanly on task exit.
"""
from __future__ import annotations

import asyncio
import contextlib
import contextvars
import dataclasses
from datetime import datetime, timezone
import importlib
import json
import math
import os
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Iterator, Literal, Mapping

from ._ipc_codec import (
    decode_exception,
    decode_value,
    dumps_json,
    encode_exception,
    encode_value,
    recv_json_frame,
    send_json_frame,
)
from .exceptions import (
    FunctionCancelledError,
    FunctionTimeoutError,
    RemoteExecutionError,
    SchedulerConfigError,
)

DEFAULT_GPU_TOKENS = 2
MAX_GPU_TOKENS = 3
DEFAULT_RAM_BUDGET_MB = 32 * 1024  # 32 GiB default for Colab L4 (53 GiB host; 21 GiB headroom)

_WORKER_SCRIPT = Path(__file__).resolve().parent / "_worker.py"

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


def normalize_mem_map(mem_map: Mapping[str, int | float] | None) -> dict[str, int]:
    """Validate and normalize per-function RAM admission overrides (positive integer MiB, fail-closed)."""
    if mem_map is None:
        return {}
    if not isinstance(mem_map, Mapping):
        raise SchedulerConfigError("invalid_mem_map:expected_mapping")
    normalized: dict[str, int] = {}
    for raw_key, raw_val in mem_map.items():
        fn_name = str(raw_key or "").strip()
        if not fn_name:
            raise SchedulerConfigError("invalid_mem_map:empty_function_name")
        if isinstance(raw_val, bool) or not isinstance(raw_val, (int, float)):
            raise SchedulerConfigError(f"invalid_mem_map_value:{fn_name}:expected_positive_int_mb")
        fval = float(raw_val)
        if not math.isfinite(fval) or fval <= 0.0 or not fval.is_integer():
            raise SchedulerConfigError(f"invalid_mem_map_value:{fn_name}:expected_positive_int_mb")
        normalized[fn_name] = int(fval)
    return normalized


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

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "cpu": int(self.cpu),
            "memory_mb": int(self.memory_mb),
            "gpu": self.gpu,
            "timeout_s": float(self.timeout_s),
            "max_containers": int(self.max_containers) if self.max_containers is not None else None,
            "retries": int(self.retries),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> FunctionResourceSpec:
        return cls(
            name=str(data["name"]),
            cpu=int(data.get("cpu", 1)),
            memory_mb=int(data.get("memory_mb", 1024)),
            gpu=data.get("gpu"),
            timeout_s=float(data.get("timeout_s", 300.0)),
            max_containers=(
                int(data["max_containers"]) if data.get("max_containers") is not None else None
            ),
            retries=int(data.get("retries", 0)),
        )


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
    mem_map: dict[str, int] = dataclasses.field(default_factory=dict)
    gpu_tokens: int = DEFAULT_GPU_TOKENS
    ram_budget_mb: int = DEFAULT_RAM_BUDGET_MB


class _DeferredImportTarget:
    """Lightweight placeholder representing an importable `(module_name, qualname)` target."""

    def __init__(self, module_name: str, qualname: str) -> None:
        self.__module__ = module_name
        self.__qualname__ = qualname
        self.__name__ = qualname.rsplit(".", 1)[-1]

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        fn = _resolve_target(self.__module__, self.__qualname__)
        return fn(*args, **kwargs)


def _is_importable_target(fn: Callable[..., Any]) -> tuple[bool, str | None, str | None]:
    mod = getattr(fn, "__module__", None)
    qual = getattr(fn, "__qualname__", None)
    if mod and qual and "<locals>" not in qual and mod != "__main__":
        return True, str(mod), str(qual)
    return False, None, None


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


def _kill_process_group(proc: subprocess.Popen[Any], *, hard: bool = True) -> None:
    """Terminate or kill the worker's entire POSIX process group (prevents orphan grandchildren)."""
    pid = getattr(proc, "pid", None)
    if pid is None:
        return
    sig = signal.SIGKILL if hard else signal.SIGTERM
    if hasattr(os, "killpg"):
        try:
            os.killpg(pid, sig)
            return
        except ProcessLookupError:
            return
        except PermissionError:
            pass
    try:
        if hard:
            proc.kill()
        else:
            proc.terminate()
    except OSError:
        pass


class TaskHandle:
    """Handle for a scheduled task backing `ModalShimFunctionCall`."""

    def __init__(
        self,
        *,
        scheduler: TaskScheduler,
        spec: FunctionResourceSpec,
        object_id: str,
        input_id: str,
        parent_call_id: str | None = None,
    ) -> None:
        self._scheduler = scheduler
        self.spec = spec
        self.object_id = object_id
        self.input_id = input_id
        self.parent_call_id = parent_call_id

        self._lock = threading.RLock()
        self._done_event = threading.Event()
        self._cancel_event = threading.Event()
        self._state: Literal["queued", "running", "completed", "failed", "timed_out", "cancelled"] = "queued"
        self._result: Any = None
        self._exception: BaseException | None = None
        self._proc: subprocess.Popen[Any] | None = None
        self._callbacks: list[Callable[[TaskHandle], None]] = []

        # Scheduler accounting fields (guarded by `self._scheduler._cond`).
        self._eff_ram_mb: int = 0
        self._held_ram_mb: int = 0
        self._waiter_suspend_count: int = 0
        self._worker_slot_suspended: bool = False
        self._resources_released: bool = False

    @property
    def state(self) -> str:
        with self._lock:
            return self._state

    @property
    def cancelled(self) -> bool:
        with self._lock:
            return self._state == "cancelled" or self._cancel_event.is_set()

    def _set_running(self, proc: subprocess.Popen[Any] | None = None) -> None:
        with self._lock:
            if self._state == "queued":
                self._state = "running"
            self._proc = proc

    def _set_proc(self, proc: subprocess.Popen[Any] | None) -> None:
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
        """Cancel a queued or running task, killing its process group & nested descendants."""
        proc_to_kill: subprocess.Popen[Any] | None = None
        with self._lock:
            if self._done_event.is_set():
                return
            self._cancel_event.set()
            proc_to_kill = self._proc
            if self._state == "queued":
                self._finish(
                    state="cancelled",
                    exception=FunctionCancelledError(
                        f"function_call_cancelled:{self.spec.name}:{self.object_id}"
                    ),
                )
        if proc_to_kill is not None and proc_to_kill.poll() is None:
            _kill_process_group(proc_to_kill, hard=bool(terminate_containers))
        self._scheduler._cancel_descendants(self.object_id, terminate_containers=True)
        self._scheduler._notify_state_change()

    def get(self, timeout: float | None = None) -> Any:
        """Block until the task settles and return its result or raise its exception."""
        waiter_id = _CURRENT_CALL_ID_VAR.get()
        suspended = False
        if waiter_id is not None and waiter_id != self.object_id:
            suspended = self._scheduler._suspend_waiter(waiter_id)
        try:
            finished = self._done_event.wait(timeout=timeout)
            if not finished:
                raise TimeoutError(f"function_call_get_timeout:{self.spec.name}:{self.object_id}")
            with self._lock:
                if self._exception is not None:
                    raise self._exception
                return self._result
        finally:
            if suspended and waiter_id is not None:
                self._scheduler._resume_waiter(waiter_id)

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


class RemoteTaskHandle:
    """Proxy handle inside worker subprocesses forwarding `.get()`/`.cancel()` to root broker."""

    def __init__(
        self,
        *,
        scheduler: RemoteBrokerScheduler,
        spec: FunctionResourceSpec,
        object_id: str,
        input_id: str,
    ) -> None:
        self._scheduler = scheduler
        self.spec = spec
        self.object_id = object_id
        self.input_id = input_id

    def get(self, timeout: float | None = None) -> Any:
        resp = self._scheduler._rpc({
            "op": "get",
            "object_id": self.object_id,
            "timeout": timeout,
            "waiter_call_id": self._scheduler.parent_call_id,
        })
        if resp.get("ok"):
            return decode_value(resp.get("value"))
        raise decode_exception(resp.get("exc") or {"type": "RemoteExecutionError", "message": "remote_get_failed"})

    async def get_async(self, timeout: float | None = None) -> Any:
        return await asyncio.to_thread(self.get, timeout)

    def cancel(self, terminate_containers: bool = False) -> None:
        self._scheduler._rpc({
            "op": "cancel",
            "object_id": self.object_id,
            "terminate_containers": bool(terminate_containers),
        })


class RemoteBrokerScheduler:
    """Worker-side scheduler proxy forwarding nested spawns/stats/from_id to root `TaskScheduler`."""

    def __init__(
        self,
        *,
        host: str,
        port: int,
        nonce: str,
        ipc_dir: Path,
        parent_call_id: str | None = None,
        cpu_map: Mapping[str, int | float] | None = None,
        mem_map: Mapping[str, int | float] | None = None,
        affinity_hook: Callable[[set[int]], None] | None = None,
    ) -> None:
        self._host = str(host)
        self._port = int(port)
        self._nonce = str(nonce)
        self._ipc_dir = Path(ipc_dir).resolve()
        self.parent_call_id = parent_call_id
        self.cpu_map: dict[str, int] = {
            str(k): parse_cpu_count(v) for k, v in (cpu_map or {}).items()
        }
        self.mem_map: dict[str, int] = normalize_mem_map(mem_map)
        self.affinity_hook = affinity_hook

    def _rpc(self, request: dict[str, Any]) -> dict[str, Any]:
        payload = dict(request)
        payload["nonce"] = self._nonce
        with socket.create_connection((self._host, self._port), timeout=None) as sock:
            send_json_frame(sock, payload)
            resp = recv_json_frame(sock)
            if resp is None:
                raise RemoteExecutionError("broker_connection_closed")
            return resp

    def resolve_cpu_for(self, spec: FunctionResourceSpec) -> int:
        if spec.name in self.cpu_map:
            return self.cpu_map[spec.name]
        return parse_cpu_count(spec.cpu)

    def resolve_memory_mb_for(self, spec: FunctionResourceSpec) -> int:
        if spec.name in self.mem_map:
            return self.mem_map[spec.name]
        return parse_memory_mb(spec.memory_mb)

    def submit(
        self,
        fn: Callable[..., Any],
        spec: FunctionResourceSpec,
        args: tuple[Any, ...] = (),
        kwargs: dict[str, Any] | None = None,
    ) -> RemoteTaskHandle:
        importable, mod, qual = _is_importable_target(fn)
        if not importable or not mod or not qual:
            raise SchedulerConfigError(
                f"nested_function_not_importable:{getattr(fn, '__name__', fn)}"
            )
        call_kwargs = dict(kwargs or {})
        prefix = f"rpc.{uuid.uuid4().hex[:10]}"
        resp = self._rpc({
            "op": "submit",
            "module_name": mod,
            "qualname": qual,
            "spec": spec.to_dict(),
            "args": encode_value(list(args), blob_dir=self._ipc_dir, blob_prefix=f"{prefix}.arg"),
            "kwargs": encode_value(call_kwargs, blob_dir=self._ipc_dir, blob_prefix=f"{prefix}.kw"),
            "parent_call_id": self.parent_call_id or current_function_call_id(),
        })
        if not resp.get("ok"):
            raise decode_exception(resp.get("exc") or {"type": "RemoteExecutionError", "message": "broker_submit_failed"})
        return RemoteTaskHandle(
            scheduler=self,
            spec=spec,
            object_id=str(resp["object_id"]),
            input_id=str(resp["input_id"]),
        )

    def get_call(self, object_id: str) -> RemoteTaskHandle | None:
        resp = self._rpc({"op": "exists_call", "object_id": str(object_id)})
        if not resp.get("ok") or not resp.get("found"):
            return None
        spec = FunctionResourceSpec.from_dict(resp["spec"])
        return RemoteTaskHandle(
            scheduler=self,
            spec=spec,
            object_id=str(object_id),
            input_id=str(resp.get("input_id") or ""),
        )

    def get_function_stats(self, fn_name: str) -> FunctionStats:
        resp = self._rpc({"op": "stats", "fn_name": str(fn_name)})
        if not resp.get("ok"):
            return FunctionStats(backlog=0, num_total_runners=0)
        return FunctionStats(
            backlog=int(resp.get("backlog", 0)),
            num_total_runners=int(resp.get("num_total_runners", 0)),
        )

    def shutdown(self, *, cancel_pending: bool = True) -> None:
        # Worker proxy never shuts down the root scheduler.
        return None


class TaskScheduler:
    """Resource-bounded local task scheduler for Modal shim execution."""

    def __init__(
        self,
        *,
        gpu_tokens: int = DEFAULT_GPU_TOKENS,
        ram_budget_mb: int = DEFAULT_RAM_BUDGET_MB,
        max_workers: int = 8,
        cpu_map: Mapping[str, int | float] | None = None,
        mem_map: Mapping[str, int | float] | None = None,
        execution_mode: Literal["auto", "process", "thread"] = "auto",
        clamp_oversized_memory: bool = True,
        ipc_dir: Path | None = None,
        bootstrap_config: ChildBootstrapConfig | None = None,
        affinity_hook: Callable[[set[int]], None] | None = None,
        rss_log_path: Path | None = None,
        preflight_check: Callable[[], None] | None = None,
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
        self.mem_map: dict[str, int] = normalize_mem_map(mem_map)
        self.bootstrap_config = bootstrap_config
        self.affinity_hook = affinity_hook
        self.rss_log_path: Path | None = (
            Path(rss_log_path).resolve() if rss_log_path is not None else None
        )
        self.preflight_check = preflight_check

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
        self._children_by_parent: dict[str, set[str]] = {}
        self._queued_by_fn: dict[str, int] = {}
        self._running_by_fn: dict[str, int] = {}
        self._threads: list[threading.Thread] = []

        # Lazy loopback TCP JSON-RPC broker for cross-process nested spawns & global resource accounting.
        self._broker_lock = threading.RLock()
        self._broker_sock: socket.socket | None = None
        self._broker_host: str | None = None
        self._broker_port: int | None = None
        self._broker_nonce: str = secrets.token_hex(16)
        self._broker_thread: threading.Thread | None = None

        # Telemetry counters (useful for scheduler tests & receipts).
        self.peak_gpu_in_use = 0
        self.peak_ram_in_use_mb = 0
        self.total_submitted = 0
        self._task_peak_rss_mb: dict[str, dict[str, Any]] = {}

    def _ensure_broker(self) -> tuple[str, int, str]:
        with self._broker_lock:
            if self._broker_sock is not None and self._broker_host and self._broker_port:
                return self._broker_host, self._broker_port, self._broker_nonce
            srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv.bind(("127.0.0.1", 0))
            srv.listen(64)
            srv.settimeout(0.2)
            host, port = srv.getsockname()
            self._broker_sock = srv
            self._broker_host = str(host)
            self._broker_port = int(port)
            t = threading.Thread(
                target=self._broker_accept_loop,
                args=(srv,),
                name="r33-sched-broker",
                daemon=True,
            )
            self._broker_thread = t
            t.start()
            return self._broker_host, self._broker_port, self._broker_nonce

    def _broker_accept_loop(self, srv: socket.socket) -> None:
        while not self._shutdown:
            try:
                conn, _ = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            handler = threading.Thread(
                target=self._broker_handle_conn,
                args=(conn,),
                name="r33-sched-rpc",
                daemon=True,
            )
            handler.start()

    def _broker_handle_conn(self, conn: socket.socket) -> None:
        with conn:
            try:
                req = recv_json_frame(conn)
                if req is None:
                    return
                if str(req.get("nonce") or "") != self._broker_nonce:
                    send_json_frame(conn, {
                        "ok": False,
                        "exc": encode_exception(PermissionError("invalid_broker_nonce")),
                    })
                    return
                op = str(req.get("op") or "")
                resp = self._dispatch_broker_op(op, req)
                send_json_frame(conn, resp)
            except BaseException as exc:  # noqa: BLE001
                try:
                    send_json_frame(conn, {"ok": False, "exc": encode_exception(exc)})
                except OSError:
                    pass

    def _dispatch_broker_op(self, op: str, req: dict[str, Any]) -> dict[str, Any]:
        if op == "submit":
            mod = str(req.get("module_name") or "")
            qual = str(req.get("qualname") or "")
            spec = FunctionResourceSpec.from_dict(req["spec"])
            args = tuple(decode_value(req.get("args", [])))
            kwargs = dict(decode_value(req.get("kwargs", {})))
            parent_call_id = str(req.get("parent_call_id") or "") or None
            target = _DeferredImportTarget(mod, qual)
            handle = self.submit(
                target,
                spec,
                args=args,
                kwargs=kwargs,
                parent_call_id=parent_call_id,
            )
            return {
                "ok": True,
                "object_id": handle.object_id,
                "input_id": handle.input_id,
            }

        if op == "get":
            object_id = str(req.get("object_id") or "")
            timeout = req.get("timeout")
            waiter_id = str(req.get("waiter_call_id") or "") or None
            handle = self.get_call(object_id)
            if handle is None:
                return {
                    "ok": False,
                    "exc": encode_exception(LookupError(f"modal_function_call_not_found:{object_id}")),
                }
            suspended = False
            if waiter_id is not None and waiter_id != object_id:
                suspended = self._suspend_waiter(waiter_id)
            try:
                value = handle.get(timeout=float(timeout) if timeout is not None else None)
                return {
                    "ok": True,
                    "value": encode_value(value, blob_dir=self._ipc_dir, blob_prefix=f"rpcres.{object_id}"),
                }
            except BaseException as exc:  # noqa: BLE001
                return {"ok": False, "exc": encode_exception(exc)}
            finally:
                if suspended and waiter_id is not None:
                    self._resume_waiter(waiter_id)

        if op == "cancel":
            object_id = str(req.get("object_id") or "")
            terminate = bool(req.get("terminate_containers", False))
            handle = self.get_call(object_id)
            if handle is not None:
                handle.cancel(terminate_containers=terminate)
            return {"ok": True}

        if op == "exists_call":
            object_id = str(req.get("object_id") or "")
            handle = self.get_call(object_id)
            if handle is None:
                return {"ok": True, "found": False}
            return {
                "ok": True,
                "found": True,
                "input_id": handle.input_id,
                "spec": handle.spec.to_dict(),
            }

        if op == "stats":
            fn_name = str(req.get("fn_name") or "")
            st = self.get_function_stats(fn_name)
            return {
                "ok": True,
                "backlog": st.backlog,
                "num_total_runners": st.num_total_runners,
            }

        return {
            "ok": False,
            "exc": encode_exception(ValueError(f"unknown_broker_op:{op!r}")),
        }

    def resolve_cpu_for(self, spec: FunctionResourceSpec) -> int:
        if spec.name in self.cpu_map:
            return self.cpu_map[spec.name]
        return parse_cpu_count(spec.cpu)

    def resolve_memory_mb_for(self, spec: FunctionResourceSpec) -> int:
        if spec.name in self.mem_map:
            return self.mem_map[spec.name]
        return parse_memory_mb(spec.memory_mb)

    def _record_task_peak_rss(
        self,
        fn_name: str,
        peak_rss_mb: Any,
        *,
        self_peak_rss_mb: Any = None,
        children_peak_rss_mb: Any = None,
    ) -> None:
        def _clean_mb(raw: Any, *, allow_zero: bool = False) -> float | None:
            if isinstance(raw, bool) or not isinstance(raw, (int, float)):
                return None
            val = float(raw)
            if not math.isfinite(val):
                return None
            if allow_zero:
                if val < 0.0:
                    return None
            elif val <= 0.0:
                return None
            return round(val, 2)

        self_val = _clean_mb(self_peak_rss_mb, allow_zero=True)
        children_val = _clean_mb(children_peak_rss_mb, allow_zero=True)
        peak_val = _clean_mb(peak_rss_mb, allow_zero=False)
        if peak_val is None:
            positive_parts = [v for v in (self_val, children_val) if v is not None and v > 0.0]
            if not positive_parts:
                return
            peak_val = round(max(positive_parts), 2)
        else:
            all_parts = [peak_val]
            if self_val is not None:
                all_parts.append(self_val)
            if children_val is not None:
                all_parts.append(children_val)
            peak_val = round(max(all_parts), 2)

        if self_val is None:
            self_val = peak_val
        if children_val is None:
            children_val = 0.0

        with self._cond:
            entry = self._task_peak_rss_mb.get(fn_name)
            if entry is None:
                self._task_peak_rss_mb[fn_name] = {
                    "count": 1,
                    "max_peak_rss_mb": peak_val,
                    "last_peak_rss_mb": peak_val,
                    "max_self_peak_rss_mb": self_val,
                    "max_children_peak_rss_mb": children_val,
                }
            else:
                entry["count"] = int(entry["count"]) + 1
                if peak_val > float(entry["max_peak_rss_mb"]):
                    entry["max_peak_rss_mb"] = peak_val
                entry["last_peak_rss_mb"] = peak_val
                if self_val > float(entry["max_self_peak_rss_mb"]):
                    entry["max_self_peak_rss_mb"] = self_val
                if children_val > float(entry["max_children_peak_rss_mb"]):
                    entry["max_children_peak_rss_mb"] = children_val

            if self.rss_log_path is not None:
                record = {
                    "ts": datetime.now(timezone.utc).isoformat(),
                    "fn": str(fn_name),
                    "peak_rss_mb": peak_val,
                    "self_peak_rss_mb": self_val,
                    "children_peak_rss_mb": children_val,
                }
                self.rss_log_path.parent.mkdir(parents=True, exist_ok=True)
                with self.rss_log_path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(record, sort_keys=True) + "\n")
                    fh.flush()

    def task_peak_rss_summary(self) -> dict[str, dict[str, Any]]:
        """Return a deterministic snapshot of per-function observed subprocess peak RSS (MiB)."""
        with self._cond:
            return {
                fn_name: {
                    "count": int(entry["count"]),
                    "max_peak_rss_mb": float(entry["max_peak_rss_mb"]),
                    "last_peak_rss_mb": float(entry["last_peak_rss_mb"]),
                    "max_self_peak_rss_mb": float(entry["max_self_peak_rss_mb"]),
                    "max_children_peak_rss_mb": float(entry["max_children_peak_rss_mb"]),
                }
                for fn_name, entry in sorted(self._task_peak_rss_mb.items())
            }

    @property
    def task_peak_rss_mb(self) -> dict[str, dict[str, Any]]:
        return self.task_peak_rss_summary()

    def _notify_state_change(self) -> None:
        with self._cond:
            self._cond.notify_all()

    def _suspend_waiter(self, waiter_call_id: str) -> bool:
        with self._cond:
            handle = self._calls.get(waiter_call_id)
            if handle is None or handle._resources_released:
                return False
            handle._waiter_suspend_count += 1
            if handle._waiter_suspend_count == 1 and not handle._worker_slot_suspended:
                self._active_workers = max(0, self._active_workers - 1)
                handle._worker_slot_suspended = True
                self._cond.notify_all()
            return True

    def _resume_waiter(self, waiter_call_id: str) -> None:
        with self._cond:
            handle = self._calls.get(waiter_call_id)
            if handle is None:
                return
            handle._waiter_suspend_count = max(0, handle._waiter_suspend_count - 1)
            if handle._resources_released:
                return
            if handle._waiter_suspend_count == 0 and handle._worker_slot_suspended:
                self._active_workers += 1
                handle._worker_slot_suspended = False
                # Best-effort top-up of any RAM temporarily borrowed by a descendant.
                if handle._held_ram_mb < handle._eff_ram_mb and self._available_ram_mb > 0:
                    reclaim = min(self._available_ram_mb, handle._eff_ram_mb - handle._held_ram_mb)
                    self._available_ram_mb -= reclaim
                    handle._held_ram_mb += reclaim
                self._cond.notify_all()

    def _suspended_ancestors_locked(self, handle: TaskHandle) -> list[TaskHandle]:
        ancestors: list[TaskHandle] = []
        seen: set[str] = {handle.object_id}
        cur_parent = handle.parent_call_id
        while cur_parent and cur_parent not in seen:
            seen.add(cur_parent)
            parent_h = self._calls.get(cur_parent)
            if parent_h is None:
                break
            if (
                parent_h._waiter_suspend_count > 0
                and not parent_h._resources_released
                and parent_h._held_ram_mb > 0
            ):
                ancestors.append(parent_h)
            cur_parent = parent_h.parent_call_id
        return ancestors

    def _try_acquire_ram_locked(self, handle: TaskHandle, eff_ram_mb: int) -> bool:
        if self._available_ram_mb >= eff_ram_mb:
            self._available_ram_mb -= eff_ram_mb
            handle._held_ram_mb = eff_ram_mb
            return True
        shortfall = eff_ram_mb - self._available_ram_mb
        ancestors = self._suspended_ancestors_locked(handle)
        borrowable = sum(anc._held_ram_mb for anc in ancestors)
        if borrowable < shortfall:
            return False
        # Exact RAM conservation: transfer `shortfall` from suspended ancestor(s) to descendant.
        remaining_need = shortfall
        for anc in ancestors:
            if remaining_need <= 0:
                break
            take = min(anc._held_ram_mb, remaining_need)
            anc._held_ram_mb -= take
            remaining_need -= take
        self._available_ram_mb = 0
        handle._held_ram_mb = eff_ram_mb
        return True

    def _cancel_descendants(self, parent_call_id: str, *, terminate_containers: bool = True) -> None:
        with self._cond:
            child_ids = list(self._children_by_parent.get(parent_call_id, ()))
        for cid in child_ids:
            child = self.get_call(cid)
            if child is not None and child.state in ("queued", "running"):
                child.cancel(terminate_containers=terminate_containers)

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
        importable, _, _ = _is_importable_target(fn)
        if self.execution_mode == "process":
            if importable:
                return True
            raise SchedulerConfigError(
                f"function_not_importable_in_process_mode:{getattr(fn, '__name__', fn)}"
            )
        # auto mode: prefer process for importable top-level functions, fall back to thread for closures.
        return importable

    def submit(
        self,
        fn: Callable[..., Any],
        spec: FunctionResourceSpec,
        args: tuple[Any, ...] = (),
        kwargs: dict[str, Any] | None = None,
        *,
        parent_call_id: str | None = None,
    ) -> TaskHandle:
        if self.preflight_check is not None:
            self.preflight_check()
        call_kwargs = dict(kwargs or {})
        eff_ram_mb = self.resolve_memory_mb_for(spec)
        if eff_ram_mb > self.ram_budget_mb_total:
            if self.clamp_oversized_memory:
                eff_ram_mb = self.ram_budget_mb_total
            else:
                raise SchedulerConfigError(
                    f"task_memory_exceeds_ram_budget:{spec.name}:{eff_ram_mb}>{self.ram_budget_mb_total}"
                )

        use_process = self._can_use_process(fn)
        resolved_parent = parent_call_id or _CURRENT_CALL_ID_VAR.get()
        call_id = f"fc-{uuid.uuid4().hex[:16]}"
        input_id = f"in-{uuid.uuid4().hex[:16]}"
        handle = TaskHandle(
            scheduler=self,
            spec=spec,
            object_id=call_id,
            input_id=input_id,
            parent_call_id=resolved_parent,
        )
        handle._eff_ram_mb = eff_ram_mb

        with self._cond:
            if self._shutdown:
                raise SchedulerConfigError("scheduler_already_shutdown")
            self._calls[call_id] = handle
            if resolved_parent:
                self._children_by_parent.setdefault(resolved_parent, set()).add(call_id)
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
        queued_decremented = False
        try:
            # 1. Wait until GPU token + RAM budget + worker slot + max_containers are all available atomically.
            with self._cond:
                while True:
                    if handle._cancel_event.is_set() or self._shutdown:
                        self._queued_by_fn[spec.name] = max(0, self._queued_by_fn.get(spec.name, 1) - 1)
                        queued_decremented = True
                        handle._finish(
                            state="cancelled",
                            exception=FunctionCancelledError(
                                f"function_call_cancelled:{spec.name}:{handle.object_id}"
                            ),
                        )
                        return
                    gpu_ok = (not spec.uses_gpu) or (self._available_gpu_tokens >= 1)
                    worker_ok = self._active_workers < self.max_workers
                    max_c = spec.max_containers
                    container_ok = (
                        (max_c is None)
                        or (max_c <= 0)
                        or (self._running_by_fn.get(spec.name, 0) < max_c)
                    )
                    if gpu_ok and worker_ok and container_ok and self._try_acquire_ram_locked(handle, eff_ram_mb):
                        if spec.uses_gpu:
                            self._available_gpu_tokens -= 1
                        self._active_workers += 1
                        self._queued_by_fn[spec.name] = max(0, self._queued_by_fn.get(spec.name, 1) - 1)
                        queued_decremented = True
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
        except BaseException as exc:  # noqa: BLE001
            handle._finish(state="failed", exception=exc)
        finally:
            if not handle._done_event.is_set():
                handle._finish(
                    state="failed",
                    exception=RemoteExecutionError(
                        f"task_lifecycle_exited_without_settlement:{spec.name}:{handle.object_id}"
                    ),
                )
            with self._cond:
                if not queued_decremented:
                    self._queued_by_fn[spec.name] = max(0, self._queued_by_fn.get(spec.name, 1) - 1)
                if acquired:
                    if spec.uses_gpu:
                        self._available_gpu_tokens += 1
                    self._available_ram_mb += handle._held_ram_mb
                    handle._held_ram_mb = 0
                    if not handle._worker_slot_suspended:
                        self._active_workers = max(0, self._active_workers - 1)
                    handle._worker_slot_suspended = False
                    handle._resources_released = True
                    self._running_by_fn[spec.name] = max(0, self._running_by_fn.get(spec.name, 1) - 1)
                else:
                    handle._resources_released = True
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
        in_path = self._ipc_dir / f"{handle.object_id}.in.json"
        result_path = self._ipc_dir / f"{handle.object_id}.out.json"
        proc: subprocess.Popen[Any] | None = None

        try:
            importable, mod, qual = _is_importable_target(fn)
            if not importable or not mod or not qual:
                raise SchedulerConfigError(
                    f"function_not_importable_in_process_mode:{getattr(fn, '__name__', fn)}"
                )

            host, port, nonce = self._ensure_broker()
            bootstrap_payload = (
                dataclasses.asdict(self.bootstrap_config)
                if self.bootstrap_config is not None
                else None
            )
            task_doc = {
                "module_name": mod,
                "qualname": qual,
                "args": encode_value(list(args), blob_dir=self._ipc_dir, blob_prefix=f"{handle.object_id}.arg"),
                "kwargs": encode_value(kwargs, blob_dir=self._ipc_dir, blob_prefix=f"{handle.object_id}.kw"),
                "result_path": str(result_path),
                "cpu_count": int(pinned_cpus),
                "call_id": handle.object_id,
                "input_id": handle.input_id,
                "bootstrap_payload": bootstrap_payload,
                "broker": {
                    "host": host,
                    "port": port,
                    "nonce": nonce,
                    "ipc_dir": str(self._ipc_dir),
                },
            }
            in_path.write_text(dumps_json(task_doc), encoding="utf-8")
            try:
                os.chmod(in_path, 0o600)
            except OSError:
                pass

            child_env = dict(os.environ)
            if bootstrap_payload and isinstance(bootstrap_payload.get("env_overrides"), Mapping):
                for k, v in bootstrap_payload["env_overrides"].items():
                    child_env[str(k)] = str(v)
            child_env["R33_SHIM_FUNCTION_CALL_ID"] = handle.object_id
            child_env["R33_SHIM_INPUT_ID"] = handle.input_id

            proc = subprocess.Popen(
                [sys.executable, str(_WORKER_SCRIPT), str(in_path)],
                env=child_env,
                start_new_session=True,
                close_fds=True,
            )
            handle._set_proc(proc)

            deadline = time.monotonic() + float(spec.timeout_s)
            while proc.poll() is None:
                if handle._cancel_event.is_set():
                    _kill_process_group(proc, hard=True)
                    self._cancel_descendants(handle.object_id, terminate_containers=True)
                    try:
                        proc.wait(timeout=2.0)
                    except subprocess.TimeoutExpired:
                        pass
                    handle._finish(
                        state="cancelled",
                        exception=FunctionCancelledError(
                            f"function_call_cancelled:{spec.name}:{handle.object_id}"
                        ),
                    )
                    return

                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    _kill_process_group(proc, hard=True)
                    self._cancel_descendants(handle.object_id, terminate_containers=True)
                    try:
                        proc.wait(timeout=2.0)
                    except subprocess.TimeoutExpired:
                        pass
                    handle._finish(
                        state="timed_out",
                        exception=FunctionTimeoutError(
                            f"function_timeout:{spec.name}:timeout_s={spec.timeout_s}"
                        ),
                    )
                    return

                try:
                    proc.wait(timeout=min(0.05, remaining))
                except subprocess.TimeoutExpired:
                    pass

            if handle._cancel_event.is_set():
                self._cancel_descendants(handle.object_id, terminate_containers=True)
                handle._finish(
                    state="cancelled",
                    exception=FunctionCancelledError(
                        f"function_call_cancelled:{spec.name}:{handle.object_id}"
                    ),
                )
                return

            if result_path.is_file():
                outcome = json.loads(result_path.read_text(encoding="utf-8"))
                self._record_task_peak_rss(
                    spec.name,
                    outcome.get("peak_rss_mb"),
                    self_peak_rss_mb=outcome.get("self_peak_rss_mb"),
                    children_peak_rss_mb=outcome.get("children_peak_rss_mb"),
                )
                if outcome.get("status") == "ok":
                    value = decode_value(outcome.get("value"))
                    handle._finish(state="completed", result=value)
                else:
                    exc = decode_exception(
                        outcome.get("exc")
                        or {"type": "RemoteExecutionError", "message": "worker_failed"}
                    )
                    handle._finish(state="failed", exception=exc)
            else:
                handle._finish(
                    state="failed",
                    exception=RemoteExecutionError(
                        f"worker_process_exited_without_result:{spec.name}:exitcode={proc.returncode}"
                    ),
                )
        finally:
            if proc is not None and proc.poll() is None:
                _kill_process_group(proc, hard=True)
                try:
                    proc.wait(timeout=1.0)
                except subprocess.TimeoutExpired:
                    pass
            in_path.unlink(missing_ok=True)
            result_path.unlink(missing_ok=True)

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
                self._cancel_descendants(handle.object_id, terminate_containers=True)
                handle._finish(
                    state="cancelled",
                    exception=FunctionCancelledError(
                        f"function_call_cancelled:{spec.name}:{handle.object_id}"
                    ),
                )
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                self._cancel_descendants(handle.object_id, terminate_containers=True)
                handle._finish(
                    state="timed_out",
                    exception=FunctionTimeoutError(
                        f"function_timeout:{spec.name}:timeout_s={spec.timeout_s}"
                    ),
                )
                return
            done.wait(timeout=min(0.05, remaining))

        if handle._cancel_event.is_set():
            self._cancel_descendants(handle.object_id, terminate_containers=True)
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
        with self._broker_lock:
            srv = self._broker_sock
            self._broker_sock = None
            broker_thread = self._broker_thread
            self._broker_thread = None
        if srv is not None:
            try:
                srv.close()
            except OSError:
                pass
        if broker_thread is not None and broker_thread.is_alive():
            broker_thread.join(timeout=1.0)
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
    "RemoteBrokerScheduler",
    "RemoteTaskHandle",
    "TaskHandle",
    "TaskScheduler",
    "current_function_call_id",
    "current_input_id",
    "normalize_mem_map",
    "parse_cpu_count",
    "parse_memory_mb",
    "parse_uses_gpu",
    "pinned_cpu_context",
]
