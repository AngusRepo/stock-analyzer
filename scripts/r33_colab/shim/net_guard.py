"""Fail-closed outbound network guard for the R33 Colab execution shim (`#663-C2`).

Blocks outbound network requests across:
- `httpx` (Sync/Async clients and top-level helpers, including `retrain_orchestrator` followup webhook)
- `urllib.request` (`urlopen`, `OpenerDirector.open`)
- `urllib3` (`HTTPConnectionPool.urlopen`, `PoolManager.urlopen`)
- `requests` (`Session.request`, `api.request`)
- Low-level `socket.create_connection`, `socket.socket.connect`, `socket.socket.connect_ex`
  for any non-loopback network target (while permitting `AF_UNIX` and loopback `127.0.0.0/8` / `::1`
  so local Python multiprocessing IPC continues to function safely).

Any blocked attempt raises `OutboundNetworkBlockedError`.
"""
from __future__ import annotations

import contextlib
import ipaddress
import socket
import sys
import threading
import urllib.request
from typing import Any, Iterator

from .exceptions import OutboundNetworkBlockedError

_LOCK = threading.RLock()
_ACTIVE_COUNT = 0
_SAVED_PATCHES: list[tuple[Any, str, Any]] = []


def _is_loopback_host(host: Any) -> bool:
    if not isinstance(host, str):
        return False
    cleaned = host.strip().lower()
    if cleaned in {"localhost", "127.0.0.1", "::1"}:
        return True
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1]
    try:
        return ipaddress.ip_address(cleaned).is_loopback
    except ValueError:
        return False


def _is_allowed_socket_address(sock: socket.socket, address: Any) -> bool:
    family = getattr(sock, "family", None)
    if family == getattr(socket, "AF_UNIX", -1):
        return True
    if isinstance(address, tuple) and len(address) >= 1:
        return _is_loopback_host(address[0])
    return False


def _blocked(layer: str, target: Any = "") -> None:
    label = str(target or "").strip()
    suffix = f":{label}" if label else ""
    raise OutboundNetworkBlockedError(f"outbound_network_blocked:{layer}{suffix}")


def _patch_attr(obj: Any, attr: str, replacement: Any) -> None:
    if not hasattr(obj, attr):
        return
    original = getattr(obj, attr)
    _SAVED_PATCHES.append((obj, attr, original))
    setattr(obj, attr, replacement)


def _install_patches() -> None:
    # 1. Low-level socket guards (allow AF_UNIX & loopback for multiprocessing IPC).
    orig_create_connection = socket.create_connection

    def _guarded_create_connection(address: Any, *args: Any, **kwargs: Any) -> Any:
        if isinstance(address, tuple) and address and _is_loopback_host(address[0]):
            return orig_create_connection(address, *args, **kwargs)
        _blocked("socket.create_connection", address)

    orig_connect = socket.socket.connect

    def _guarded_connect(self: socket.socket, address: Any) -> Any:
        if _is_allowed_socket_address(self, address):
            return orig_connect(self, address)
        _blocked("socket.connect", address)

    orig_connect_ex = socket.socket.connect_ex

    def _guarded_connect_ex(self: socket.socket, address: Any) -> Any:
        if _is_allowed_socket_address(self, address):
            return orig_connect_ex(self, address)
        _blocked("socket.connect_ex", address)

    orig_sendto = socket.socket.sendto

    def _guarded_sendto(self: socket.socket, *args: Any, **kwargs: Any) -> Any:
        # socket.sendto(data, address) or socket.sendto(data, flags, address)
        address = kwargs.get("address")
        if address is None:
            if len(args) == 2:
                address = args[1]
            elif len(args) >= 3:
                address = args[2]
        if address is not None and _is_allowed_socket_address(self, address):
            return orig_sendto(self, *args, **kwargs)
        _blocked("socket.sendto", address)

    _patch_attr(socket, "create_connection", _guarded_create_connection)
    _patch_attr(socket.socket, "connect", _guarded_connect)
    _patch_attr(socket.socket, "connect_ex", _guarded_connect_ex)
    _patch_attr(socket.socket, "sendto", _guarded_sendto)

    # 2. urllib.request
    def _guarded_urlopen(url: Any, *args: Any, **kwargs: Any) -> Any:
        target = getattr(url, "full_url", url)
        _blocked("urllib.request.urlopen", target)

    def _guarded_opener_open(self: Any, fullurl: Any, *args: Any, **kwargs: Any) -> Any:
        target = getattr(fullurl, "full_url", fullurl)
        _blocked("urllib.request.OpenerDirector.open", target)

    _patch_attr(urllib.request, "urlopen", _guarded_urlopen)
    _patch_attr(urllib.request.OpenerDirector, "open", _guarded_opener_open)

    # 3. httpx (import if available so deferred `import httpx` inside functions is also blocked)
    try:
        import httpx  # type: ignore[import-untyped]
    except ImportError:
        httpx = None
    if httpx is not None:
        def _guarded_httpx_sync(*args: Any, **kwargs: Any) -> Any:
            target = kwargs.get("url") or (args[1] if len(args) > 1 else (args[0] if args else ""))
            _blocked("httpx", target)

        async def _guarded_httpx_async(*args: Any, **kwargs: Any) -> Any:
            target = kwargs.get("url") or (args[1] if len(args) > 1 else (args[0] if args else ""))
            _blocked("httpx.AsyncClient", target)

        _patch_attr(httpx.Client, "send", _guarded_httpx_sync)
        _patch_attr(httpx.Client, "request", _guarded_httpx_sync)
        _patch_attr(httpx.AsyncClient, "send", _guarded_httpx_async)
        _patch_attr(httpx.AsyncClient, "request", _guarded_httpx_async)
        for fn_name in ("request", "get", "post", "put", "patch", "delete", "head", "options", "stream"):
            _patch_attr(httpx, fn_name, _guarded_httpx_sync)

    # 4. requests
    try:
        import requests  # type: ignore[import-untyped]
    except ImportError:
        requests = None
    if requests is not None:
        def _guarded_requests(*args: Any, **kwargs: Any) -> Any:
            target = kwargs.get("url") or (args[2] if len(args) > 2 else (args[1] if len(args) > 1 else ""))
            _blocked("requests", target)

        _patch_attr(requests.Session, "request", _guarded_requests)
        _patch_attr(requests.Session, "send", _guarded_requests)
        for fn_name in ("request", "get", "post", "put", "patch", "delete", "head", "options"):
            _patch_attr(requests, fn_name, _guarded_requests)
            if hasattr(requests, "api"):
                _patch_attr(requests.api, fn_name, _guarded_requests)

    # 5. urllib3
    try:
        import urllib3  # type: ignore[import-untyped]
    except ImportError:
        urllib3 = None
    if urllib3 is not None:
        def _guarded_urllib3(self: Any, method: Any, url: Any, *args: Any, **kwargs: Any) -> Any:
            _blocked("urllib3", f"{method} {url}")

        if hasattr(urllib3, "HTTPConnectionPool"):
            _patch_attr(urllib3.HTTPConnectionPool, "urlopen", _guarded_urllib3)
        if hasattr(urllib3, "PoolManager"):
            _patch_attr(urllib3.PoolManager, "urlopen", _guarded_urllib3)
        if hasattr(urllib3, "request"):
            _patch_attr(urllib3, "request", lambda method, url, *a, **kw: _blocked("urllib3", f"{method} {url}"))


def install_net_guard() -> None:
    """Install outbound network blocker (reentrant/reference-counted)."""
    global _ACTIVE_COUNT
    with _LOCK:
        if _ACTIVE_COUNT == 0:
            _SAVED_PATCHES.clear()
            _install_patches()
        _ACTIVE_COUNT += 1


def uninstall_net_guard(*, force: bool = False) -> None:
    """Restore patched network primitives."""
    global _ACTIVE_COUNT
    with _LOCK:
        if _ACTIVE_COUNT == 0 and not force:
            return
        if force:
            _ACTIVE_COUNT = 0
        else:
            _ACTIVE_COUNT = max(0, _ACTIVE_COUNT - 1)
        if _ACTIVE_COUNT == 0:
            for obj, attr, original in reversed(_SAVED_PATCHES):
                setattr(obj, attr, original)
            _SAVED_PATCHES.clear()


def is_net_guard_active() -> bool:
    with _LOCK:
        return _ACTIVE_COUNT > 0


@contextlib.contextmanager
def net_guard_context() -> Iterator[None]:
    """Context manager enabling outbound network blocking for the enclosed scope."""
    install_net_guard()
    try:
        yield
    finally:
        uninstall_net_guard()


__all__ = [
    "OutboundNetworkBlockedError",
    "install_net_guard",
    "is_net_guard_active",
    "net_guard_context",
    "uninstall_net_guard",
]
