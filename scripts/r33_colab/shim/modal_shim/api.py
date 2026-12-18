"""Fail-closed fake `modal` module covering every API used by `ml-service/modal_app.py` (`#663-C2`).

Covers:
- `Secret.from_name`, `Secret.from_dict` (never loads or exposes real secrets)
- `Volume.from_name` (supports `.reload()`, `.commit()`, `.reload.aio()`, `.commit.aio()`)
- `Image.from_id` (exposes `.image_id`, supports chainable `.env`, `.add_local_dir`,
  `.add_local_file`, `.pip_install`, `.run_commands`)
- `App` & `@app.function(...)` (captures `cpu`, `memory`, `gpu`, `timeout`, `max_containers`,
  `retries`, `scaledown_window`, `volumes`, `region`, `min_containers`, `single_use_containers`,
  `nonpreemptible`, `secrets`, `image`)
- All 6 invocation modes + stats: `.remote`, `.remote.aio`, `.spawn`, `.spawn.aio`, `.map`,
  `.map.aio`, `.starmap`, `.starmap.aio`, `.cancel`, `.cancel.aio`, `.local`,
  `.get_current_stats`, `.get_current_stats.aio`
- `FunctionCall.from_id` (and `.from_id.aio`), `.object_id`, `.get`, `.get.aio`, `.cancel`, `.cancel.aio`
- `current_input_id`, `current_function_call_id`
- `concurrent`, `asgi_app` decorators
- `exception` submodule (`FunctionTimeoutError`, `ExecutionError`, `RemoteError`,
  `InputCancellation`, `InvalidError`, `NotFoundError`) + top-level `FunctionTimeoutError`
- Fail-closed `__getattr__` raising `UnsupportedModalApiError` on any unknown API access.
"""
from __future__ import annotations

import asyncio
import contextlib
import functools
import sys
import threading
import types
from typing import Any, AsyncIterator, Callable, Iterable, Iterator, Mapping

from ..exceptions import (
    FunctionCancelledError,
    FunctionTimeoutError,
    RemoteExecutionError,
    UnsupportedModalApiError,
)
from ..scheduler import (
    FunctionResourceSpec,
    FunctionStats,
    TaskHandle,
    TaskScheduler,
    current_function_call_id,
    current_input_id,
    parse_cpu_count,
    parse_memory_mb,
    pinned_cpu_context,
)


class _SyncAsyncMethod:
    """Callable supporting both `method(*a, **kw)` and `await method.aio(*a, **kw)`."""

    def __init__(self, sync_fn: Callable[..., Any], async_fn: Callable[..., Any]) -> None:
        self._sync_fn = sync_fn
        self._async_fn = async_fn

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._sync_fn(*args, **kwargs)

    def aio(self, *args: Any, **kwargs: Any) -> Any:
        return self._async_fn(*args, **kwargs)

    def __getattr__(self, attr: str) -> Any:
        if attr.startswith("__") and attr.endswith("__"):
            raise AttributeError(attr)
        raise UnsupportedModalApiError(f"unsupported_modal_api:method.{attr}")


class ModalShimSecret:
    """Zero-credential placeholder for `modal.Secret` (never resolves real secrets)."""

    def __init__(
        self,
        *,
        kind: str,
        name: str | None = None,
        required_keys: Iterable[str] | None = None,
        env_dict: Mapping[str, str] | None = None,
    ) -> None:
        self.kind = kind
        self.name = name
        self.required_keys = tuple(required_keys or ())
        self.env_dict = dict(env_dict or {})

    @classmethod
    def from_name(
        cls,
        name: str,
        *,
        required_keys: Iterable[str] | None = None,
        environment_name: str | None = None,
    ) -> ModalShimSecret:
        return cls(kind="from_name", name=str(name), required_keys=required_keys)

    @classmethod
    def from_dict(cls, env_dict: Mapping[str, str] | None = None) -> ModalShimSecret:
        return cls(kind="from_dict", env_dict=dict(env_dict or {}))

    def __getattr__(self, attr: str) -> Any:
        if attr.startswith("__") and attr.endswith("__"):
            raise AttributeError(attr)
        raise UnsupportedModalApiError(f"unsupported_modal_api:Secret.{attr}")


class ModalShimVolume:
    """Local no-op volume stub for `modal.Volume` (`.reload()` / `.commit()`)."""

    def __init__(self, *, name: str, create_if_missing: bool = False) -> None:
        self.name = str(name)
        self.create_if_missing = bool(create_if_missing)
        self.reload_count = 0
        self.commit_count = 0
        self.reload = _SyncAsyncMethod(self._reload_sync, self._reload_async)
        self.commit = _SyncAsyncMethod(self._commit_sync, self._commit_async)

    def _reload_sync(self) -> None:
        self.reload_count += 1

    async def _reload_async(self) -> None:
        self.reload_count += 1

    def _commit_sync(self) -> None:
        self.commit_count += 1

    async def _commit_async(self) -> None:
        self.commit_count += 1

    @classmethod
    def from_name(
        cls,
        label: str,
        *,
        create_if_missing: bool = False,
        environment_name: str | None = None,
    ) -> ModalShimVolume:
        return cls(name=str(label), create_if_missing=create_if_missing)

    def __getattr__(self, attr: str) -> Any:
        if attr.startswith("__") and attr.endswith("__"):
            raise AttributeError(attr)
        raise UnsupportedModalApiError(f"unsupported_modal_api:Volume.{attr}")


class ModalShimImage:
    """Chainable `modal.Image` record preserving `image_id` and local mount declarations."""

    def __init__(
        self,
        *,
        image_id: str,
        env_vars: Mapping[str, str] | None = None,
        local_dirs: tuple[tuple[str, str], ...] = (),
        local_files: tuple[tuple[str, str], ...] = (),
        pip_packages: tuple[str, ...] = (),
        commands: tuple[str, ...] = (),
    ) -> None:
        self.image_id = str(image_id)
        self.env_vars = dict(env_vars or {})
        self.local_dirs = tuple(local_dirs)
        self.local_files = tuple(local_files)
        self.pip_packages = tuple(pip_packages)
        self.commands = tuple(commands)

    @classmethod
    def from_id(cls, image_id: str) -> ModalShimImage:
        cleaned = str(image_id or "").strip()
        if not cleaned:
            raise ValueError("modal_image_from_id_empty")
        return cls(image_id=cleaned)

    def _clone(self, **updates: Any) -> ModalShimImage:
        return ModalShimImage(
            image_id=updates.get("image_id", self.image_id),
            env_vars=updates.get("env_vars", self.env_vars),
            local_dirs=updates.get("local_dirs", self.local_dirs),
            local_files=updates.get("local_files", self.local_files),
            pip_packages=updates.get("pip_packages", self.pip_packages),
            commands=updates.get("commands", self.commands),
        )

    def env(self, vars: Mapping[str, str]) -> ModalShimImage:  # noqa: A002
        merged = dict(self.env_vars)
        merged.update({str(k): str(v) for k, v in dict(vars).items()})
        return self._clone(env_vars=merged)

    def add_local_dir(
        self,
        local_path: str,
        remote_path: str,
        *,
        copy: bool = False,
        ignore: Any = None,
    ) -> ModalShimImage:
        return self._clone(local_dirs=(*self.local_dirs, (str(local_path), str(remote_path))))

    def add_local_file(
        self,
        local_path: str,
        remote_path: str,
        *,
        copy: bool = False,
    ) -> ModalShimImage:
        return self._clone(local_files=(*self.local_files, (str(local_path), str(remote_path))))

    def pip_install(self, *packages: str, **kwargs: Any) -> ModalShimImage:
        flat: list[str] = []
        for item in packages:
            if isinstance(item, (list, tuple)):
                flat.extend(str(p) for p in item)
            else:
                flat.append(str(item))
        return self._clone(pip_packages=(*self.pip_packages, *flat))

    def run_commands(self, *commands: str, **kwargs: Any) -> ModalShimImage:
        flat: list[str] = []
        for item in commands:
            if isinstance(item, (list, tuple)):
                flat.extend(str(c) for c in item)
            else:
                flat.append(str(item))
        return self._clone(commands=(*self.commands, *flat))

    def __getattr__(self, attr: str) -> Any:
        if attr.startswith("__") and attr.endswith("__"):
            raise AttributeError(attr)
        raise UnsupportedModalApiError(f"unsupported_modal_api:Image.{attr}")


class ModalShimFunctionCall:
    """`modal.FunctionCall` replacement backed by `TaskHandle`."""

    def __init__(self, handle: TaskHandle) -> None:
        self._handle = handle
        self.object_id = handle.object_id
        self.get = _SyncAsyncMethod(self._get_sync, self._get_async)
        self.cancel = _SyncAsyncMethod(self._cancel_sync, self._cancel_async)

    def _get_sync(self, timeout: float | None = None) -> Any:
        return self._handle.get(timeout=timeout)

    async def _get_async(self, timeout: float | None = None) -> Any:
        return await self._handle.get_async(timeout=timeout)

    def _cancel_sync(self, terminate_containers: bool = False) -> None:
        self._handle.cancel(terminate_containers=terminate_containers)

    async def _cancel_async(self, terminate_containers: bool = False) -> None:
        self._handle.cancel(terminate_containers=terminate_containers)

    @classmethod
    def _from_id_sync(cls, object_id: str) -> ModalShimFunctionCall:
        sched = get_active_scheduler()
        if sched is None:
            raise RuntimeError("modal_shim_scheduler_not_initialized")
        handle = sched.get_call(str(object_id))
        if handle is None:
            raise NotFoundError(f"modal_function_call_not_found:{object_id}")
        return cls(handle)

    @classmethod
    async def _from_id_async(cls, object_id: str) -> ModalShimFunctionCall:
        return cls._from_id_sync(object_id)

    def __getattr__(self, attr: str) -> Any:
        if attr.startswith("__") and attr.endswith("__"):
            raise AttributeError(attr)
        raise UnsupportedModalApiError(f"unsupported_modal_api:FunctionCall.{attr}")


ModalShimFunctionCall.from_id = _SyncAsyncMethod(  # type: ignore[attr-defined]
    ModalShimFunctionCall._from_id_sync,
    ModalShimFunctionCall._from_id_async,
)


class ModalShimFunction:
    """Wrapper returned by `@app.function(...)` exposing Modal's full call surface."""

    def __init__(
        self,
        raw_fn: Callable[..., Any],
        *,
        app: ModalShimApp,
        spec: FunctionResourceSpec,
        decorator_kwargs: Mapping[str, Any],
    ) -> None:
        self._raw_fn = raw_fn
        self._app = app
        self.spec = spec
        self.decorator_kwargs = dict(decorator_kwargs)
        self.__name__ = getattr(raw_fn, "__name__", spec.name)
        self.__qualname__ = getattr(raw_fn, "__qualname__", spec.name)
        self.__doc__ = getattr(raw_fn, "__doc__", None)
        self.__module__ = getattr(raw_fn, "__module__", None)
        self.__wrapped__ = raw_fn

        self.remote = _SyncAsyncMethod(self._remote_sync, self._remote_async)
        self.spawn = _SyncAsyncMethod(self._spawn_sync, self._spawn_async)
        self.map = _SyncAsyncMethod(self._map_sync, self._map_async)
        self.starmap = _SyncAsyncMethod(self._starmap_sync, self._starmap_async)
        self.get_current_stats = _SyncAsyncMethod(self._stats_sync, self._stats_async)

    def _scheduler(self) -> TaskScheduler:
        sched = self._app.scheduler or get_active_scheduler()
        if sched is None:
            raise RuntimeError("modal_shim_scheduler_not_initialized")
        return sched

    def get_raw_f(self) -> Callable[..., Any]:
        return self._raw_fn

    def local(self, *args: Any, **kwargs: Any) -> Any:
        sched = self._app.scheduler or get_active_scheduler()
        cpu_count = sched.resolve_cpu_for(self.spec) if sched is not None else parse_cpu_count(self.spec.cpu)
        affinity_hook = sched.affinity_hook if sched is not None else None
        with pinned_cpu_context(cpu_count, affinity_hook=affinity_hook):
            return self._raw_fn(*args, **kwargs)

    def _spawn_sync(self, *args: Any, **kwargs: Any) -> ModalShimFunctionCall:
        handle = self._scheduler().submit(self._raw_fn, self.spec, args=args, kwargs=kwargs)
        return ModalShimFunctionCall(handle)

    async def _spawn_async(self, *args: Any, **kwargs: Any) -> ModalShimFunctionCall:
        return self._spawn_sync(*args, **kwargs)

    def _remote_sync(self, *args: Any, **kwargs: Any) -> Any:
        call = self._spawn_sync(*args, **kwargs)
        return call.get()

    async def _remote_async(self, *args: Any, **kwargs: Any) -> Any:
        call = self._spawn_sync(*args, **kwargs)
        try:
            return await call.get.aio()
        except asyncio.CancelledError:
            call.cancel(terminate_containers=True)
            raise

    def _map_sync(
        self,
        *input_iterators: Iterable[Any],
        kwargs: Mapping[str, Any] | None = None,
        order_outputs: bool = True,
        return_exceptions: bool = False,
    ) -> Iterator[Any]:
        kw = dict(kwargs or {})
        calls = [self._spawn_sync(*item_args, **kw) for item_args in zip(*input_iterators)]
        for call in calls:
            try:
                yield call.get()
            except BaseException as exc:  # noqa: BLE001
                if return_exceptions:
                    yield exc
                else:
                    raise

    async def _map_async(
        self,
        *input_iterators: Iterable[Any],
        kwargs: Mapping[str, Any] | None = None,
        order_outputs: bool = True,
        return_exceptions: bool = False,
    ) -> AsyncIterator[Any]:
        kw = dict(kwargs or {})
        calls = [self._spawn_sync(*item_args, **kw) for item_args in zip(*input_iterators)]
        for call in calls:
            try:
                yield await call.get.aio()
            except BaseException as exc:  # noqa: BLE001
                if return_exceptions:
                    yield exc
                else:
                    raise

    def _starmap_sync(
        self,
        input_iterator: Iterable[Iterable[Any]],
        *,
        kwargs: Mapping[str, Any] | None = None,
        order_outputs: bool = True,
        return_exceptions: bool = False,
    ) -> Iterator[Any]:
        kw = dict(kwargs or {})
        calls = [self._spawn_sync(*tuple(item), **kw) for item in input_iterator]
        for call in calls:
            try:
                yield call.get()
            except BaseException as exc:  # noqa: BLE001
                if return_exceptions:
                    yield exc
                else:
                    raise

    async def _starmap_async(
        self,
        input_iterator: Iterable[Iterable[Any]],
        *,
        kwargs: Mapping[str, Any] | None = None,
        order_outputs: bool = True,
        return_exceptions: bool = False,
    ) -> AsyncIterator[Any]:
        kw = dict(kwargs or {})
        calls = [self._spawn_sync(*tuple(item), **kw) for item in input_iterator]
        for call in calls:
            try:
                yield await call.get.aio()
            except BaseException as exc:  # noqa: BLE001
                if return_exceptions:
                    yield exc
                else:
                    raise

    def _stats_sync(self) -> FunctionStats:
        return self._scheduler().get_function_stats(self.spec.name)

    async def _stats_async(self) -> FunctionStats:
        return self._stats_sync()

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        # Allows calling a decorated function directly when stacked with `@modal.asgi_app` / `@modal.concurrent`.
        return self.local(*args, **kwargs)

    def __getattr__(self, attr: str) -> Any:
        if attr.startswith("__") and attr.endswith("__"):
            raise AttributeError(attr)
        raise UnsupportedModalApiError(f"unsupported_modal_api:Function({self.spec.name}).{attr}")


_ALLOWED_FUNCTION_KWARGS: frozenset[str] = frozenset({
    "cpu",
    "memory",
    "gpu",
    "timeout",
    "max_containers",
    "min_containers",
    "retries",
    "scaledown_window",
    "volumes",
    "region",
    "single_use_containers",
    "nonpreemptible",
    "secrets",
    "image",
    "name",
})


class ModalShimApp:
    """`modal.App` replacement recording all `@app.function` declarations and metadata."""

    def __init__(
        self,
        name: str | None = None,
        *,
        image: ModalShimImage | None = None,
        secrets: Iterable[ModalShimSecret] | None = None,
        scheduler: TaskScheduler | None = None,
    ) -> None:
        self.name = str(name or "stockvision-ml")
        self.image = image
        self.secrets = tuple(secrets or ())
        self.scheduler = scheduler
        self.functions: dict[str, ModalShimFunction] = {}

    def function(self, **kwargs: Any) -> Callable[[Callable[..., Any]], ModalShimFunction]:
        unknown = sorted(set(kwargs) - _ALLOWED_FUNCTION_KWARGS)
        if unknown:
            raise UnsupportedModalApiError(
                f"unsupported_modal_api:App.function_kwargs:{','.join(unknown)}"
            )

        def _decorator(fn: Callable[..., Any]) -> ModalShimFunction:
            raw = fn._raw_fn if isinstance(fn, ModalShimFunction) else fn
            fn_name = str(kwargs.get("name") or getattr(raw, "__name__", "anonymous"))
            spec = FunctionResourceSpec(
                name=fn_name,
                cpu=parse_cpu_count(kwargs.get("cpu"), default=1),
                memory_mb=parse_memory_mb(kwargs.get("memory"), default_mb=1024),
                gpu=kwargs.get("gpu"),
                timeout_s=float(kwargs.get("timeout") or 300.0),
                max_containers=int(kwargs["max_containers"]) if kwargs.get("max_containers") is not None else None,
                retries=int(kwargs.get("retries") or 0),
            )
            wrapped = ModalShimFunction(raw, app=self, spec=spec, decorator_kwargs=kwargs)
            self.functions[fn_name] = wrapped
            return wrapped

        return _decorator

    def __getattr__(self, attr: str) -> Any:
        if attr.startswith("__") and attr.endswith("__"):
            raise AttributeError(attr)
        raise UnsupportedModalApiError(f"unsupported_modal_api:App.{attr}")


def concurrent(*, max_inputs: int = 1, target_inputs: int | None = None) -> Callable[[Any], Any]:
    """Passthrough decorator matching `@modal.concurrent(max_inputs=...)`."""
    def _decorator(fn: Any) -> Any:
        setattr(fn, "_modal_concurrent_max_inputs", int(max_inputs))
        if target_inputs is not None:
            setattr(fn, "_modal_concurrent_target_inputs", int(target_inputs))
        return fn

    return _decorator


def asgi_app(*, label: str | None = None, custom_domains: Any = None, requires_proxy_auth: bool = False) -> Callable[[Any], Any]:
    """Passthrough decorator matching `@modal.asgi_app(...)`."""
    def _decorator(fn: Any) -> Any:
        setattr(fn, "_modal_asgi_app", True)
        return fn

    return _decorator


class ExecutionError(RemoteExecutionError):
    """Modal `exception.ExecutionError`-compatible error."""


class RemoteError(RemoteExecutionError):
    """Modal `exception.RemoteError`-compatible error."""


class InputCancellation(FunctionCancelledError):
    """Modal `exception.InputCancellation`-compatible error."""


class InvalidError(ValueError):
    """Modal `exception.InvalidError`-compatible error."""


class NotFoundError(LookupError):
    """Modal `exception.NotFoundError`-compatible error."""


class _FailClosedModalModule(types.ModuleType):
    def __getattr__(self, attr: str) -> Any:
        if attr.startswith("__") and attr.endswith("__"):
            raise AttributeError(attr)
        raise UnsupportedModalApiError(f"unsupported_modal_api:modal.{attr}")


class _FailClosedModalExceptionModule(types.ModuleType):
    def __getattr__(self, attr: str) -> Any:
        if attr.startswith("__") and attr.endswith("__"):
            raise AttributeError(attr)
        raise UnsupportedModalApiError(f"unsupported_modal_api:modal.exception.{attr}")


def build_modal_module(scheduler: TaskScheduler) -> tuple[types.ModuleType, types.ModuleType]:
    """Build fail-closed `modal` and `modal.exception` modules bound to `scheduler`."""
    exc_mod = _FailClosedModalExceptionModule("modal.exception")
    exc_mod.__file__ = __file__
    exc_mod.FunctionTimeoutError = FunctionTimeoutError  # type: ignore[attr-defined]
    exc_mod.ExecutionError = ExecutionError  # type: ignore[attr-defined]
    exc_mod.RemoteError = RemoteError  # type: ignore[attr-defined]
    exc_mod.InputCancellation = InputCancellation  # type: ignore[attr-defined]
    exc_mod.InvalidError = InvalidError  # type: ignore[attr-defined]
    exc_mod.NotFoundError = NotFoundError  # type: ignore[attr-defined]

    mod = _FailClosedModalModule("modal")
    mod.__file__ = __file__
    mod.__path__ = []  # type: ignore[attr-defined]

    class _BoundApp(ModalShimApp):
        def __init__(self, name: str | None = None, *, image: Any = None, secrets: Any = None) -> None:
            super().__init__(name=name, image=image, secrets=secrets, scheduler=scheduler)

    mod.App = _BoundApp  # type: ignore[attr-defined]
    mod.Secret = ModalShimSecret  # type: ignore[attr-defined]
    mod.Volume = ModalShimVolume  # type: ignore[attr-defined]
    mod.Image = ModalShimImage  # type: ignore[attr-defined]
    mod.FunctionCall = ModalShimFunctionCall  # type: ignore[attr-defined]
    mod.current_input_id = current_input_id  # type: ignore[attr-defined]
    mod.current_function_call_id = current_function_call_id  # type: ignore[attr-defined]
    mod.concurrent = concurrent  # type: ignore[attr-defined]
    mod.asgi_app = asgi_app  # type: ignore[attr-defined]
    mod.exception = exc_mod  # type: ignore[attr-defined]
    mod.FunctionTimeoutError = FunctionTimeoutError  # type: ignore[attr-defined]
    mod._r33_scheduler = scheduler  # type: ignore[attr-defined]
    return mod, exc_mod


_INSTALL_LOCK = threading.RLock()
_ACTIVE_SCHEDULER: TaskScheduler | None = None
_SAVED_MODAL_MODULES: dict[str, Any] = {}
_INSTALLED = False


def get_active_scheduler() -> TaskScheduler | None:
    with _INSTALL_LOCK:
        return _ACTIVE_SCHEDULER


def install_modal_shim(*, scheduler: TaskScheduler | None = None) -> TaskScheduler:
    """Install the fail-closed fake `modal` module into `sys.modules`."""
    global _ACTIVE_SCHEDULER, _INSTALLED
    sched = scheduler or TaskScheduler()
    with _INSTALL_LOCK:
        if not _INSTALLED:
            for name in list(sys.modules):
                if name == "modal" or name.startswith("modal."):
                    _SAVED_MODAL_MODULES[name] = sys.modules[name]
            _INSTALLED = True
        else:
            for name in list(sys.modules):
                if name.startswith("modal.") and name != "modal.exception":
                    sys.modules.pop(name, None)

        _ACTIVE_SCHEDULER = sched
        modal_mod, exc_mod = build_modal_module(sched)
        sys.modules["modal"] = modal_mod
        sys.modules["modal.exception"] = exc_mod
        return sched


def uninstall_modal_shim(*, shutdown_scheduler: bool = True) -> None:
    """Restore original `modal` entries in `sys.modules`."""
    global _ACTIVE_SCHEDULER, _INSTALLED
    sched_to_close: TaskScheduler | None = None
    with _INSTALL_LOCK:
        if not _INSTALLED:
            return
        sched_to_close = _ACTIVE_SCHEDULER
        for name in list(sys.modules):
            if name == "modal" or name.startswith("modal."):
                sys.modules.pop(name, None)
        for name, orig in _SAVED_MODAL_MODULES.items():
            sys.modules[name] = orig
        _SAVED_MODAL_MODULES.clear()
        _ACTIVE_SCHEDULER = None
        _INSTALLED = False
    if shutdown_scheduler and sched_to_close is not None:
        sched_to_close.shutdown(cancel_pending=True)


@contextlib.contextmanager
def modal_shim_context(*, scheduler: TaskScheduler | None = None) -> Iterator[TaskScheduler]:
    """Context manager installing the fake `modal` module and cleaning up on exit."""
    sched = install_modal_shim(scheduler=scheduler)
    try:
        yield sched
    finally:
        uninstall_modal_shim(shutdown_scheduler=(scheduler is None))
