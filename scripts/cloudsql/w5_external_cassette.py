#!/usr/bin/env python3
"""Card #991 (W5, Deliverable 1): Deterministic External Cassette Recorder/Replayer,
Strict Outbound-Network Kill-Switch & Explicit Unreplayable Steps Registry.

SPEC: output/cloudsql-wiring-20261227/SPEC.md §6 (W5)

Invariants:
  1. Zero live outbound network calls during E2E replay:
     `outbound_network_kill_switch()` fail-closes any non-loopback socket/HTTP/HTTPS
     attempt with `OutboundNetworkBlockedError` (`code="w5_outbound_network_blocked"`).
     Loopback (`127.0.0.1`, `localhost`, `::1`, local Unix domain socket) stays open
     so local ephemeral PG16 works cleanly.
  2. Deterministic cassette replay for external dependencies:
     - Broker quotes / Shioaji proxy HTTP responses (`broker_quotes`)
     - Modal ML inference / scoring HTTP responses (`modal_inference`)
     - Cloudflare KV reads & isolated per-run writes (`InMemoryKvStore`)
     - Generic recorded HTTP fixtures (`http_fixtures`)
     Any unrecorded key or URL fails closed with `w5_outbound_network_blocked`.
  3. Zero silent skips: every step that cannot be recorded/replayed offline is
     explicitly enumerated in `UNREPLAYABLE_STEPS` and included in every W5 report.
  4. Secret hygiene: `CassetteRecorder` strips Authorization/Cookie/API-key headers
     before persisting fixtures; errors never leak tokens, passwords, or DSNs.
"""
from __future__ import annotations

import base64
import contextlib
import copy
import hashlib
import http.client
import io
import ipaddress
import json
import re
import socket
import sys
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping

CASSETTE_SCHEMA_VERSION = "w5-external-cassette-v1"
OUTBOUND_NETWORK_BLOCKED_CODE = "w5_outbound_network_blocked"

# 12/28 12:12 SA ruling: every cassette fixture must disclose whether it was rebuilt from D1
# rows, synthetically generated, or directly recorded — never mislabeled as live website capture.
FIXTURE_SOURCE_REBUILT_FROM_D1 = "rebuilt_from_d1"
FIXTURE_SOURCE_REBUILT_FROM_KV = "rebuilt_from_kv"
FIXTURE_SOURCE_SYNTHETIC = "synthetic"
FIXTURE_SOURCE_RECORDED = "recorded"
VALID_FIXTURE_SOURCES: frozenset[str] = frozenset(
    {
        FIXTURE_SOURCE_REBUILT_FROM_D1,
        FIXTURE_SOURCE_REBUILT_FROM_KV,
        FIXTURE_SOURCE_SYNTHETIC,
        FIXTURE_SOURCE_RECORDED,
    }
)

FIXTURE_SOURCE_UNLABELED = "unlabeled"  # present in the cassette but nobody said where it came from

# Goes into every receipt: what a rebuilt cassette can and cannot show.
CASSETTE_REBUILD_LIMITS = (
    "重建的官網回應是從正式庫存下的列倒推回去的。能驗：格式能被正式解析函式讀懂、讀回的欄位和庫裡的列相同、"
    "兩個資料庫拿到同一份輸入後的結果相同。不能驗：官網當天真正回了什麼、解析函式當天有沒有漏列或讀錯、"
    "同一天內多次更新的先後。parser_verified 為空的項目沒有經過正式解析函式讀回。"
)


def fixture_sha256(fixture: Mapping[str, Any]) -> str:
    """Digest of what the replay serves (status + body), so an edit after generation is visible."""
    doc = {"status_code": int(fixture.get("status_code", 200)), "body": fixture.get("body")}
    return hashlib.sha256(json.dumps(doc, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()


_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1", "0:0:0:0:0:0:0:1"})
_SENSITIVE_HEADER_KEYS = frozenset(
    {
        "authorization",
        "proxy-authorization",
        "cookie",
        "set-cookie",
        "x-api-key",
        "x-auth-token",
        "x-pg-mirror-sig",
        "cf-access-client-secret",
    }
)


class OutboundNetworkBlockedError(RuntimeError):
    """Fail-closed exception raised when replay attempts an outbound or unrecorded external call."""

    def __init__(self, reason: str, *, host: str = "") -> None:
        self.code = OUTBOUND_NETWORK_BLOCKED_CODE
        self.host = host
        self.reason = reason
        detail = f"{self.code}:{reason}"
        if host:
            detail = f"{detail}:{host}"
        super().__init__(detail)


@dataclass(frozen=True)
class UnreplayableStep:
    step_id: str
    phase: str
    subsystem: str
    reason: str
    replay_disposition: str
    mitigation: str

    def to_dict(self) -> dict[str, str]:
        return asdict(self)


UNREPLAYABLE_STEPS: tuple[UnreplayableStep, ...] = (
    UnreplayableStep(
        step_id="telegram_line_notifications",
        phase="pre_market,intraday,post_market",
        subsystem="notifications",
        reason=(
            "Live Telegram/LINE webhook delivery mutates external user channels and "
            "cannot be replayed offline."
        ),
        replay_disposition="intercepted_noop",
        mitigation=(
            "Outbound webhook calls are blocked by w5_outbound_network_blocked; "
            "notification triggers are audited via ops.observability_events."
        ),
    ),
    UnreplayableStep(
        step_id="live_shioaji_order_submission",
        phase="intraday",
        subsystem="broker_gateway",
        reason=(
            "Live Shioaji broker order submission (place_order/cancel_order) and real-time "
            "exchange callbacks cannot execute against TWSE/TPEx during offline parity replay."
        ),
        replay_disposition="replayed_via_cassette_and_repo",
        mitigation=(
            "Quotes/snapshots/minute bars are served from recorded broker_quotes cassette; "
            "execution state machine is exercised via D1BrokerExecutionRepository reserve/claim/ack/callback."
        ),
    ),
    UnreplayableStep(
        step_id="live_modal_gpu_inference",
        phase="pre_market,post_market,strategy_learning",
        subsystem="modal_serving",
        reason=(
            "Live Modal GPU inference and model training jobs require remote cloud GPUs "
            "and cannot run deterministically in local offline parity replay."
        ),
        replay_disposition="replayed_via_cassette",
        mitigation=(
            "Modal serving scores/forecasts are served deterministically from the trading day's "
            "recorded modal_inference cassette."
        ),
    ),
    UnreplayableStep(
        step_id="live_r2_gcs_prod_writes",
        phase="post_market,strategy_learning",
        subsystem="cold_storage",
        reason=(
            "Live Cloudflare R2 / GCP GCS object writes and retention archive scrubs cannot "
            "mutate production buckets during offline replay."
        ),
        replay_disposition="intercepted_noop",
        mitigation=(
            "Database metadata & ledger checksums (including research_trial_* pointers) are "
            "verified in D1 vs PG without emitting live object-storage writes."
        ),
    ),
    UnreplayableStep(
        step_id="live_cloudflare_kv_prod_mutations",
        phase="pre_market,intraday,post_market,strategy_learning",
        subsystem="cloudflare_kv",
        reason=(
            "Live Cloudflare KV API reads/writes cannot touch production namespaces during replay."
        ),
        replay_disposition="isolated_in_memory_kv",
        mitigation=(
            "Each engine run (D1 and PG) receives an identical deep-copied InMemoryKvStore seeded "
            "from the day's recorded kv_snapshot, and post-run KV state is diffed between engines."
        ),
    ),
    UnreplayableStep(
        step_id="wall_clock_cron_scheduler_triggers",
        phase="pre_market,intraday,post_market,strategy_learning",
        subsystem="scheduler",
        reason=(
            "Cloudflare Cron Triggers and Cloud Scheduler wall-clock schedules cannot fire "
            "in real time across a compressed historical replay."
        ),
        replay_disposition="deterministic_sequential_driver",
        mitigation=(
            "W5 flow runner invokes pre_market -> intraday -> post_market -> strategy_learning "
            "in deterministic sequence for the target trade_date and records per-phase latency."
        ),
    ),
)


def _is_loopback_address(address: Any) -> tuple[bool, str]:
    """Return (is_loopback, sanitized_host_label) for a socket connect address."""
    if isinstance(address, (str, bytes)):
        # AF_UNIX local socket path (e.g. /tmp/.s.PGSQL.55553 or abstract \x00...)
        text = address.decode("utf-8", errors="replace") if isinstance(address, bytes) else address
        if text.startswith("/") or text.startswith("\x00"):
            return True, "unix_socket"
        return False, text[:64]

    if isinstance(address, tuple) and len(address) >= 1:
        host_raw = str(address[0] or "").strip().lower()
        # Strip IPv6 zone id if present
        host_no_zone = host_raw.split("%", 1)[0]
        if host_no_zone in _LOOPBACK_HOSTS:
            return True, host_no_zone
        try:
            ip = ipaddress.ip_address(host_no_zone)
            if ip.is_loopback:
                return True, str(ip)
            return False, str(ip)
        except ValueError:
            return False, host_no_zone[:64]

    return False, "unknown_address"


def _is_loopback_host_str(host: str) -> bool:
    norm = str(host or "").strip().lower().strip("[]").split("%", 1)[0]
    if norm in _LOOPBACK_HOSTS:
        return True
    try:
        return ipaddress.ip_address(norm).is_loopback
    except ValueError:
        return False


def _sanitize_url_host(url: str) -> str:
    try:
        parsed = urllib.parse.urlparse(str(url or ""))
        host = (parsed.hostname or "").strip().lower()
        return host or "unknown_host"
    except Exception:
        return "unknown_host"


def _scrub_headers(headers: Mapping[str, Any] | None) -> dict[str, str]:
    if not headers:
        return {}
    clean: dict[str, str] = {}
    for k, v in headers.items():
        ks = str(k)
        if ks.lower() in _SENSITIVE_HEADER_KEYS:
            continue
        clean[ks] = str(v)
    return clean


@contextlib.contextmanager
def outbound_network_kill_switch(
    *,
    allow_loopback: bool = True,
    http_interceptor: Callable[..., HttpFixtureResponse | None] | None = None,
    on_block: Callable[[str, str], None] | None = None,
) -> Iterator[None]:
    """Fail-closed context manager blocking ANY non-loopback socket/HTTP/HTTPS call.

    Raises `OutboundNetworkBlockedError` (`code="w5_outbound_network_blocked"`).
    Loopback connections (`127.0.0.1`, `localhost`, `::1`, AF_UNIX) remain permitted
    when `allow_loopback=True` so local ephemeral PG16 works without interference.

    When `http_interceptor` is supplied (by `CassetteReplayer.active`), non-loopback
    `httpx` / `urllib.request.urlopen` calls are first served deterministically from
    recorded cassette HTTP fixtures before failing closed; raw sockets remain blocked.
    """
    orig_connect = socket.socket.connect
    orig_connect_ex = socket.socket.connect_ex
    orig_sendto = socket.socket.sendto
    orig_create_connection = socket.create_connection
    orig_http_connect = http.client.HTTPConnection.connect
    orig_https_connect = http.client.HTTPSConnection.connect
    orig_urlopen = urllib.request.urlopen

    def _blocked(reason: str, host: str) -> OutboundNetworkBlockedError:
        if on_block is not None:  # production code may swallow the error; the run must still remember it
            on_block(reason, host)
        return OutboundNetworkBlockedError(reason, host=host)

    def _guard_sock_addr(sock: socket.socket, address: Any) -> None:
        if getattr(sock, "family", None) == getattr(socket, "AF_UNIX", -1):
            if allow_loopback:
                return
            raise OutboundNetworkBlockedError("unix_socket_blocked", host="unix_socket")
        is_lb, label = _is_loopback_address(address)
        if allow_loopback and is_lb:
            return
        raise _blocked("socket_connect_blocked", label)

    def _guarded_connect(self: socket.socket, address: Any) -> Any:
        _guard_sock_addr(self, address)
        return orig_connect(self, address)

    def _guarded_connect_ex(self: socket.socket, address: Any) -> int:
        _guard_sock_addr(self, address)
        return orig_connect_ex(self, address)

    def _guarded_sendto(self: socket.socket, data: Any, *args: Any) -> int:
        _guard_sock_addr(self, args[-1] if args else None)
        return orig_sendto(self, data, *args)

    def _guarded_create_connection(address: tuple[Any, Any], *args: Any, **kwargs: Any) -> socket.socket:
        host = str(address[0] if isinstance(address, tuple) and address else "")
        if not (allow_loopback and _is_loopback_host_str(host)):
            raise _blocked("create_connection_blocked", host[:64])
        return orig_create_connection(address, *args, **kwargs)

    def _guarded_http_connect(self: http.client.HTTPConnection) -> Any:
        host = str(getattr(self, "host", "") or "")
        if not (allow_loopback and _is_loopback_host_str(host)):
            raise _blocked("http_connect_blocked", host[:64])
        return orig_http_connect(self)

    def _guarded_https_connect(self: http.client.HTTPSConnection) -> Any:
        host = str(getattr(self, "host", "") or "")
        if not (allow_loopback and _is_loopback_host_str(host)):
            raise _blocked("https_connect_blocked", host[:64])
        return orig_https_connect(self)

    class _CassetteUrllibResponse:
        """Minimal urllib response wrapper for deterministic Python cassette playback."""

        def __init__(self, fixture: HttpFixtureResponse, url: str) -> None:
            raw_body = fixture.body
            if isinstance(raw_body, bytes):
                payload = raw_body
            elif isinstance(raw_body, str):
                payload = raw_body.encode("utf-8")
            else:
                payload = json.dumps(raw_body, ensure_ascii=False).encode("utf-8")
            self._buf = io.BytesIO(payload)
            self.status = int(fixture.status_code)
            self.code = int(fixture.status_code)
            self.url = url
            self.headers = dict(fixture.headers)

        def read(self, amt: int = -1) -> bytes:
            return self._buf.read(amt)

        def getcode(self) -> int:
            return self.status

        def geturl(self) -> str:
            return self.url

        def info(self) -> dict[str, str]:
            return dict(self.headers)

        def close(self) -> None:
            self._buf.close()

        def __enter__(self) -> "_CassetteUrllibResponse":
            return self

        def __exit__(self, *_exc: Any) -> None:
            self.close()

    def _guarded_urlopen(url: Any, *args: Any, **kwargs: Any) -> Any:
        raw_url = url.full_url if hasattr(url, "full_url") else str(url)
        method = str(getattr(url, "get_method", lambda: "POST" if (args or kwargs.get("data")) else "GET")()).upper()
        host = _sanitize_url_host(raw_url)
        if not (allow_loopback and _is_loopback_host_str(host)):
            if http_interceptor is not None:
                hit = http_interceptor(method, raw_url, kwargs.get("data") or (args[0] if args else getattr(url, "data", None)))
                if hit is not None:
                    return _CassetteUrllibResponse(hit, raw_url)
            raise OutboundNetworkBlockedError("urlopen_blocked", host=host[:64])
        return orig_urlopen(url, *args, **kwargs)

    httpx_mod = sys.modules.get("httpx")
    orig_httpx_send = None
    orig_httpx_async_send = None
    if httpx_mod is None:
        try:
            import httpx as _httpx  # type: ignore[import-not-found]
            httpx_mod = _httpx
        except Exception:
            httpx_mod = None

    def _build_httpx_response(fixture: HttpFixtureResponse, request: Any) -> Any:
        assert httpx_mod is not None
        raw_body = fixture.body
        if isinstance(raw_body, bytes):
            content = raw_body
        elif isinstance(raw_body, str):
            content = raw_body.encode("utf-8")
        else:
            content = json.dumps(raw_body, ensure_ascii=False).encode("utf-8")
        headers = dict(fixture.headers)
        if not any(k.lower() == "content-type" for k in headers) and not isinstance(raw_body, bytes):
            headers["Content-Type"] = "application/json"
        return httpx_mod.Response(
            status_code=int(fixture.status_code),
            content=content,
            headers=headers,
            request=request,
        )

    if httpx_mod is not None:
        orig_httpx_send = getattr(httpx_mod.Client, "send", None)
        orig_httpx_async_send = getattr(httpx_mod.AsyncClient, "send", None)

        def _guarded_httpx_send(self: Any, request: Any, *args: Any, **kwargs: Any) -> Any:
            raw_url = str(getattr(request, "url", ""))
            method = str(getattr(request, "method", "GET") or "GET").upper()
            host = _sanitize_url_host(raw_url)
            if not (allow_loopback and _is_loopback_host_str(host)):
                if http_interceptor is not None:
                    hit = http_interceptor(method, raw_url, getattr(request, "content", None))
                    if hit is not None:
                        return _build_httpx_response(hit, request)
                raise OutboundNetworkBlockedError("httpx_send_blocked", host=host[:64])
            assert orig_httpx_send is not None
            return orig_httpx_send(self, request, *args, **kwargs)

        async def _guarded_httpx_async_send(self: Any, request: Any, *args: Any, **kwargs: Any) -> Any:
            raw_url = str(getattr(request, "url", ""))
            method = str(getattr(request, "method", "GET") or "GET").upper()
            host = _sanitize_url_host(raw_url)
            if not (allow_loopback and _is_loopback_host_str(host)):
                if http_interceptor is not None:
                    hit = http_interceptor(method, raw_url, getattr(request, "content", None))
                    if hit is not None:
                        return _build_httpx_response(hit, request)
                raise OutboundNetworkBlockedError("httpx_async_send_blocked", host=host[:64])
            assert orig_httpx_async_send is not None
            return await orig_httpx_async_send(self, request, *args, **kwargs)

    socket.socket.connect = _guarded_connect  # type: ignore[method-assign]
    socket.socket.connect_ex = _guarded_connect_ex  # type: ignore[method-assign]
    socket.socket.sendto = _guarded_sendto  # type: ignore[method-assign]
    socket.create_connection = _guarded_create_connection  # type: ignore[assignment]
    http.client.HTTPConnection.connect = _guarded_http_connect  # type: ignore[method-assign]
    http.client.HTTPSConnection.connect = _guarded_https_connect  # type: ignore[method-assign]
    urllib.request.urlopen = _guarded_urlopen  # type: ignore[assignment]
    if httpx_mod is not None:
        if orig_httpx_send is not None:
            httpx_mod.Client.send = _guarded_httpx_send  # type: ignore[method-assign]
        if orig_httpx_async_send is not None:
            httpx_mod.AsyncClient.send = _guarded_httpx_async_send  # type: ignore[method-assign]

    try:
        yield
    finally:
        socket.socket.connect = orig_connect  # type: ignore[method-assign]
        socket.socket.connect_ex = orig_connect_ex  # type: ignore[method-assign]
        socket.socket.sendto = orig_sendto  # type: ignore[method-assign]
        socket.create_connection = orig_create_connection  # type: ignore[assignment]
        http.client.HTTPConnection.connect = orig_http_connect  # type: ignore[method-assign]
        http.client.HTTPSConnection.connect = orig_https_connect  # type: ignore[method-assign]
        urllib.request.urlopen = orig_urlopen  # type: ignore[assignment]
        if httpx_mod is not None:
            if orig_httpx_send is not None:
                httpx_mod.Client.send = orig_httpx_send  # type: ignore[method-assign]
            if orig_httpx_async_send is not None:
                httpx_mod.AsyncClient.send = orig_httpx_async_send  # type: ignore[method-assign]


_TELEMETRY_KV_PREFIXES: tuple[str, ...] = (
    "cron:log:",
    "scheduler:run:",
    "operator-alert:",
    "market:twse_holiday_schedule_unavailable:",
)
_VOLATILE_TELEMETRY_FIELDS: frozenset[str] = frozenset(
    {"duration_ms", "timestamp", "recorded_at", "checked_at", "updated_at", "sent_at", "observed_at", "started_at", "completed_at"}
)
_ISO_TS_VALUE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$")


def _strip_volatile_telemetry(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {
            k: _strip_volatile_telemetry(v)
            for k, v in obj.items()
            if k not in _VOLATILE_TELEMETRY_FIELDS
        }
    if isinstance(obj, list):
        return [_strip_volatile_telemetry(v) for v in obj]
    return obj


class InMemoryKvStore:
    """Isolated per-engine in-memory Cloudflare KV store for deterministic replay."""

    def __init__(self, initial: Mapping[str, str] | None = None) -> None:
        self._data: dict[str, str] = {
            str(k): str(v) for k, v in (initial or {}).items() if v is not None
        }
        self._seed: dict[str, str] = dict(self._data)
        self._reads: list[str] = []
        self._writes: list[str] = []

    def next_day(self, day_snapshot: Mapping[str, str]) -> "InMemoryKvStore":
        """Carry this store into the next day; only keys whose recorded value changed since the last day win."""
        store = InMemoryKvStore({**self._data, **{k: v for k, v in day_snapshot.items() if self._seed.get(k) != v}})
        store._seed = dict(day_snapshot)
        return store

    def get(self, key: str, timeout: float = 30.0, *, strict: bool = False) -> str | None:
        del timeout, strict
        ks = str(key)
        self._reads.append(ks)
        return self._data.get(ks)

    def get_json(
        self,
        key: str,
        default: Any = None,
        timeout: float = 30.0,
        *,
        strict: bool = False,
    ) -> Any:
        raw = self.get(key, timeout=timeout, strict=strict)
        if raw is None:
            return copy.deepcopy(default)
        try:
            return json.loads(raw.lstrip("\ufeff"))
        except json.JSONDecodeError:
            if strict:
                raise RuntimeError("kv_read_json_invalid") from None
            return copy.deepcopy(default)

    def put(self, key: str, value: Any) -> None:
        ks = str(key)
        serialized = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, sort_keys=True)
        self._data[ks] = serialized
        self._writes.append(ks)

    def delete(self, key: str) -> None:
        ks = str(key)
        self._data.pop(ks, None)
        self._writes.append(ks)

    def snapshot(self) -> dict[str, str]:
        return dict(self._data)

    @property
    def read_count(self) -> int:
        return len(self._reads)

    @property
    def write_count(self) -> int:
        return len(self._writes)

    def diff_keys(
        self,
        other: "InMemoryKvStore",
        *,
        normalize_telemetry_clock: bool = False,
    ) -> list[dict[str, str]]:
        """Return structured diff list between two KV store snapshots (redacting values)."""
        diffs: list[dict[str, str]] = []
        all_keys = sorted(set(self._data.keys()) | set(other._data.keys()))
        for key in all_keys:
            in_self = key in self._data
            in_other = key in other._data
            if in_self and not in_other:
                diffs.append({"key": key, "diff_code": "kv_only_in_d1"})
            elif in_other and not in_self:
                diffs.append({"key": key, "diff_code": "kv_only_in_pg"})
            elif self._data[key] != other._data[key]:
                is_telemetry = normalize_telemetry_clock and key.startswith(_TELEMETRY_KV_PREFIXES)
                if is_telemetry and _ISO_TS_VALUE_RE.match(self._data[key]) and _ISO_TS_VALUE_RE.match(other._data[key]):
                    continue
                # Compare JSON structurally if both parse as JSON
                try:
                    j1 = json.loads(self._data[key])
                    j2 = json.loads(other._data[key])
                    if j1 == j2:
                        continue
                    if is_telemetry and _strip_volatile_telemetry(j1) == _strip_volatile_telemetry(j2):
                        continue
                except Exception:
                    pass
                diffs.append({"key": key, "diff_code": "kv_value_mismatch"})
        return diffs


@dataclass
class HttpFixtureResponse:
    status_code: int
    body: Any
    headers: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "status_code": int(self.status_code),
            "headers": _scrub_headers(self.headers),
            "body": self.body,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "HttpFixtureResponse":
        return cls(
            status_code=int(data.get("status_code", 200)),
            body=data.get("body"),
            headers=_scrub_headers(data.get("headers") if isinstance(data.get("headers"), Mapping) else {}),
        )


class _FallbackGcsNotFound(Exception):
    pass


class _FallbackGcsPreconditionFailed(Exception):
    pass


def _gcs_exception_classes() -> tuple[type[Exception], type[Exception]]:
    try:
        from google.api_core.exceptions import NotFound, PreconditionFailed  # type: ignore[import-not-found]
        return NotFound, PreconditionFailed
    except Exception:
        return _FallbackGcsNotFound, _FallbackGcsPreconditionFailed


def _encode_gcs_object_value(data: bytes | str) -> str:
    if isinstance(data, bytes):
        return "b64:" + base64.b64encode(data).decode("ascii")
    return str(data)


def _decode_gcs_object_value(value: str | bytes) -> bytes:
    if isinstance(value, bytes):
        return value
    if value.startswith("b64:"):
        return base64.b64decode(value[4:].encode("ascii"))
    return value.encode("utf-8")


# Files the pre-market run itself seals: it probes for them (NotFound), then creates them.
_GCS_SELF_SEALED_OUTPUT_RE = re.compile(r"/pipeline-v2/premarket/[^/]+/[^/]+/(?:phases/[^/]+\.json\.gz|serving-publication\.json)$")


class InMemoryGcsStore:
    """Isolated per-engine in-memory GCS store seeded from `ExternalCassette.gcs_objects` (CR r3 #10)."""

    def __init__(self, initial: Mapping[str, str | bytes] | None = None) -> None:
        self._blobs: dict[str, bytes] = {}
        self._generations: dict[str, int] = {}
        for uri, val in (initial or {}).items():
            key = str(uri).strip()
            if not key:
                continue
            self._blobs[key] = _decode_gcs_object_value(val)
            self._generations[key] = 1
        self.read_hits = 0
        self.read_misses = 0
        self.write_count = 0
        self.on_missing: Callable[[str], None] | None = None
        self.on_write: Callable[[str], None] | None = None

    @staticmethod
    def _uri(bucket_name: str, blob_name: str) -> str:
        return f"gs://{bucket_name.strip().strip('/')}/{blob_name.lstrip('/')}"

    def exists(self, bucket_name: str, blob_name: str) -> bool:
        return self._uri(bucket_name, blob_name) in self._blobs

    def generation(self, bucket_name: str, blob_name: str) -> int | None:
        return self._generations.get(self._uri(bucket_name, blob_name))

    def download_bytes(self, bucket_name: str, blob_name: str) -> bytes:
        uri = self._uri(bucket_name, blob_name)
        if uri not in self._blobs:
            self.read_misses += 1
            if self.on_missing is not None:
                self.on_missing(uri)
            not_found_cls, _ = _gcs_exception_classes()
            raise not_found_cls(f"gcs_cassette_not_found:{uri}")
        self.read_hits += 1
        return bytes(self._blobs[uri])

    def upload_bytes(
        self,
        bucket_name: str,
        blob_name: str,
        raw: bytes | str,
        *,
        if_generation_match: int | None = None,
    ) -> int:
        uri = self._uri(bucket_name, blob_name)
        cur_gen = self._generations.get(uri, 0)
        if if_generation_match is not None and int(if_generation_match) != cur_gen:
            _, precond_cls = _gcs_exception_classes()
            raise precond_cls(f"gcs_cassette_generation_mismatch:{uri}:expected={if_generation_match}:actual={cur_gen}")
        payload = raw.encode("utf-8") if isinstance(raw, str) else bytes(raw)
        new_gen = cur_gen + 1
        self._blobs[uri] = payload
        self._generations[uri] = new_gen
        self.write_count += 1
        if self.on_write is not None and if_generation_match == 0:
            self.on_write(uri)
        return new_gen

    def list_uris(self, prefix: str = "") -> list[str]:
        return sorted(u for u in self._blobs if not prefix or u.startswith(prefix))


class _InMemoryGcsBlob:
    def __init__(self, store: InMemoryGcsStore, bucket_name: str, blob_name: str) -> None:
        self._store = store
        self._bucket_name = bucket_name
        self.name = blob_name
        self.generation: int | None = store.generation(bucket_name, blob_name)

    def exists(self) -> bool:
        return self._store.exists(self._bucket_name, self.name)

    def reload(self) -> None:
        self.generation = self._store.generation(self._bucket_name, self.name)
        if self.generation is None:
            not_found_cls, _ = _gcs_exception_classes()
            raise not_found_cls(f"gcs_cassette_not_found:gs://{self._bucket_name}/{self.name}")

    def download_as_bytes(self) -> bytes:
        return self._store.download_bytes(self._bucket_name, self.name)

    def download_as_text(self, encoding: str = "utf-8") -> str:
        return self.download_as_bytes().decode(encoding)

    def upload_from_string(
        self,
        data: bytes | str,
        content_type: str | None = None,
        if_generation_match: int | None = None,
        **_kwargs: Any,
    ) -> None:
        del content_type
        self.generation = self._store.upload_bytes(
            self._bucket_name,
            self.name,
            data,
            if_generation_match=if_generation_match,
        )

    def open(self, mode: str = "rb", encoding: str | None = None) -> Any:
        raw = self.download_as_bytes()
        if "b" in mode:
            return io.BytesIO(raw)
        return io.StringIO(raw.decode(encoding or "utf-8"))


class _InMemoryGcsBucket:
    def __init__(self, store: InMemoryGcsStore, name: str) -> None:
        self._store = store
        self.name = name

    def blob(self, blob_name: str) -> _InMemoryGcsBlob:
        return _InMemoryGcsBlob(self._store, self.name, blob_name)

    def list_blobs(self, prefix: str = "", **_kw: Any) -> list[_InMemoryGcsBlob]:
        base = f"gs://{self.name}/"
        full_prefix = base + prefix.lstrip("/")
        return [
            _InMemoryGcsBlob(self._store, self.name, uri[len(base) :])
            for uri in self._store.list_uris(full_prefix)
        ]


class InMemoryGcsClient:
    """Drop-in replacement for `google.cloud.storage.Client()` during deterministic W5 replay."""

    def __init__(self, store: InMemoryGcsStore) -> None:
        self._store = store

    def bucket(self, bucket_name: str) -> _InMemoryGcsBucket:
        return _InMemoryGcsBucket(self._store, bucket_name)


@dataclass
class ExternalCassette:
    """Recorded external dependencies for one trading day's deterministic E2E replay."""

    trade_date: str
    broker_quotes: dict[str, Any] = field(default_factory=dict)
    modal_inference: dict[str, Any] = field(default_factory=dict)
    kv_snapshot: dict[str, str] = field(default_factory=dict)
    http_fixtures: dict[str, dict[str, Any]] = field(default_factory=dict)
    gcs_objects: dict[str, str] = field(default_factory=dict)
    extra_unreplayable_steps: list[dict[str, str]] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)
    schema_version: str = CASSETTE_SCHEMA_VERSION

    def clone_kv_store(self) -> InMemoryKvStore:
        return InMemoryKvStore(copy.deepcopy(self.kv_snapshot))

    def clone_gcs_store(self) -> InMemoryGcsStore:
        return InMemoryGcsStore(copy.deepcopy(self.gcs_objects))

    def fixture_provenance(self) -> list[dict[str, Any]]:
        """Return normalized per-fixture provenance entries from `metadata.fixture_provenance`."""
        raw = (self.metadata or {}).get("fixture_provenance")
        if not isinstance(raw, list):
            raw = []
        out: list[dict[str, Any]] = []
        for item in raw:
            if not isinstance(item, Mapping):
                continue
            fkey = str(item.get("fixture_key") or "").strip()
            src = str(item.get("source") or "").strip()
            if not fkey:
                continue
            out.append(
                {
                    "fixture_key": fkey,
                    "source": src,
                    "source_table": str(item.get("source_table") or ""),
                    "source_filter": str(item.get("source_filter") or ""),
                    "row_count": int(item["row_count"]) if item.get("row_count") is not None else None,
                    "parser_verified": item.get("parser_verified"),
                    "parser_name": str(item.get("parser_name") or ""),
                    "note": str(item.get("note") or ""),
                    "body_sha256": str(item.get("body_sha256") or ""),
                }
            )
        labeled = {e["fixture_key"] for e in out}
        out.extend(
            {
                "fixture_key": k, "source": FIXTURE_SOURCE_UNLABELED, "source_table": "", "source_filter": "",
                "row_count": None, "parser_verified": None, "parser_name": "", "note": "", "body_sha256": "",
            }
            for k in self.http_fixtures
            if k not in labeled
        )
        return sorted(out, key=lambda e: e["fixture_key"])

    def fixture_provenance_blockers(self) -> list[str]:
        """Why this cassette's input labels cannot be trusted (empty = every fixture is labeled and unchanged)."""
        counts: dict[str, int] = {}
        for e in self.fixture_provenance():
            served = self.http_fixtures.get(e["fixture_key"])
            if e["source"] == FIXTURE_SOURCE_UNLABELED:
                why = "fixture_provenance_missing"
            elif e["source"] not in VALID_FIXTURE_SOURCES:
                why = "invalid_fixture_provenance_source"
            elif served is None:
                why = "fixture_provenance_without_fixture"
            elif e["body_sha256"] != fixture_sha256(served):
                why = "fixture_changed_after_generation"
            elif e["source"] in {FIXTURE_SOURCE_REBUILT_FROM_D1, FIXTURE_SOURCE_REBUILT_FROM_KV} and e["parser_name"] and e["parser_verified"] is not True:
                why = "official_fixture_roundtrip_unverified"
            else:
                continue
            counts[why] = counts.get(why, 0) + 1
        return [f"{why}:{n}" for why, n in sorted(counts.items())]

    def input_source_kind(self) -> str:
        """Summarize whether this cassette uses rebuilt_from_d1, rebuilt_from_kv, synthetic, or recorded inputs."""
        prov = self.fixture_provenance()
        sources = {e["source"] for e in prov if e.get("source")}
        if sources == {FIXTURE_SOURCE_UNLABELED}:
            return FIXTURE_SOURCE_UNLABELED
        if sources:
            if sources == {FIXTURE_SOURCE_REBUILT_FROM_D1}:
                return FIXTURE_SOURCE_REBUILT_FROM_D1
            if sources == {FIXTURE_SOURCE_REBUILT_FROM_KV}:
                return FIXTURE_SOURCE_REBUILT_FROM_KV
            if sources == {FIXTURE_SOURCE_SYNTHETIC}:
                return FIXTURE_SOURCE_SYNTHETIC
            if sources == {FIXTURE_SOURCE_RECORDED}:
                return FIXTURE_SOURCE_RECORDED
            has_d1 = FIXTURE_SOURCE_REBUILT_FROM_D1 in sources
            has_kv = FIXTURE_SOURCE_REBUILT_FROM_KV in sources
            has_syn = FIXTURE_SOURCE_SYNTHETIC in sources
            if has_d1 and has_kv and has_syn:
                return "rebuilt_from_d1_kv_and_synthetic"
            if has_d1 and has_kv:
                return "rebuilt_from_d1_and_kv"
            if has_kv and has_syn:
                return "rebuilt_from_kv_and_synthetic"
            if has_d1 and has_syn:
                return "rebuilt_from_d1_and_synthetic"
            if has_d1:
                return "mixed_rebuilt_from_d1"
            if has_kv:
                return "mixed_rebuilt_from_kv"
            if has_syn:
                return "mixed_synthetic"
            return "mixed_unlabeled"
        return FIXTURE_SOURCE_UNLABELED

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "trade_date": self.trade_date,
            "broker_quotes": copy.deepcopy(self.broker_quotes),
            "modal_inference": copy.deepcopy(self.modal_inference),
            "kv_snapshot": dict(self.kv_snapshot),
            "http_fixtures": copy.deepcopy(self.http_fixtures),
            "gcs_objects": dict(self.gcs_objects),
            "extra_unreplayable_steps": copy.deepcopy(self.extra_unreplayable_steps),
            "metadata": copy.deepcopy(self.metadata),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ExternalCassette":
        version = str(raw.get("schema_version") or "")
        if version and version != CASSETTE_SCHEMA_VERSION:
            raise ValueError(f"unsupported_cassette_schema_version:{version}")
        trade_date = str(raw.get("trade_date") or "").strip()
        if not trade_date:
            raise ValueError("cassette_missing_trade_date")
        kv_raw = raw.get("kv_snapshot") or {}
        kv_clean = {
            str(k): (v if isinstance(v, str) else json.dumps(v, ensure_ascii=False, sort_keys=True))
            for k, v in kv_raw.items()
            if v is not None
        }
        gcs_raw = raw.get("gcs_objects") or {}
        gcs_clean = {
            str(k): (v if isinstance(v, str) else json.dumps(v, ensure_ascii=False, sort_keys=True))
            for k, v in gcs_raw.items()
            if v is not None
        }
        return cls(
            trade_date=trade_date,
            broker_quotes=dict(raw.get("broker_quotes") or {}),
            modal_inference=dict(raw.get("modal_inference") or {}),
            kv_snapshot=kv_clean,
            http_fixtures=dict(raw.get("http_fixtures") or {}),
            gcs_objects=gcs_clean,
            extra_unreplayable_steps=list(raw.get("extra_unreplayable_steps") or []),
            metadata=dict(raw.get("metadata") or {}),
            schema_version=CASSETTE_SCHEMA_VERSION,
        )

    @classmethod
    def load(cls, path: str | Path) -> "ExternalCassette":
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(data, Mapping):
            raise ValueError("cassette_root_must_be_object")
        return cls.from_dict(data)

    def save(self, path: str | Path) -> Path:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(
            json.dumps(self.to_dict(), indent=2, sort_keys=True, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        return target


class CassetteRecorder:
    """Helper for M1-c / fixture builders to record external calls with secret scrubbing."""

    def __init__(self, trade_date: str, *, metadata: Mapping[str, Any] | None = None) -> None:
        self._cassette = ExternalCassette(
            trade_date=trade_date,
            metadata=dict(metadata or {}),
        )

    @staticmethod
    def _compound_key(endpoint: str, key: str) -> str:
        return f"{endpoint.strip()}::{key.strip()}"

    def record_broker_quote(self, endpoint: str, key: str, payload: Any) -> None:
        self._cassette.broker_quotes[self._compound_key(endpoint, key)] = copy.deepcopy(payload)

    def record_modal_inference(self, endpoint: str, key: str, payload: Any) -> None:
        self._cassette.modal_inference[self._compound_key(endpoint, key)] = copy.deepcopy(payload)

    def record_kv(self, key: str, value: Any) -> None:
        serialized = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, sort_keys=True)
        self._cassette.kv_snapshot[str(key)] = serialized

    def record_http_fixture(
        self,
        method: str,
        url: str,
        *,
        status_code: int = 200,
        body: Any = None,
        headers: Mapping[str, Any] | None = None,
        source: str | None = None,
        source_table: str = "",
        source_filter: str = "",
        row_count: int | None = None,
        parser_verified: bool | None = None,
        parser_name: str = "",
    ) -> None:
        fkey = f"{method.strip().upper()} {url.strip()}"
        self._cassette.http_fixtures[fkey] = HttpFixtureResponse(
            status_code=status_code,
            body=copy.deepcopy(body),
            headers=_scrub_headers(headers),
        ).to_dict()
        if source is not None:
            norm_src = str(source).strip()
            if norm_src not in VALID_FIXTURE_SOURCES:
                raise ValueError(f"invalid_fixture_source:{norm_src}")
            prov = list(self._cassette.metadata.get("fixture_provenance") or [])
            prov = [p for p in prov if not (isinstance(p, Mapping) and p.get("fixture_key") == fkey)]
            prov.append(
                {
                    "fixture_key": fkey,
                    "source": norm_src,
                    "source_table": source_table,
                    "source_filter": source_filter,
                    "row_count": row_count,
                    "parser_verified": parser_verified,
                    "parser_name": parser_name,
                    "body_sha256": fixture_sha256(self._cassette.http_fixtures[fkey]),
                }
            )
            self._cassette.metadata["fixture_provenance"] = prov

    def record_gcs_object(self, gs_uri: str, data: bytes | str) -> None:
        uri = str(gs_uri).strip()
        if not uri.startswith("gs://"):
            raise ValueError(f"invalid_gcs_uri:{uri}")
        self._cassette.gcs_objects[uri] = _encode_gcs_object_value(data)

    def build(self) -> ExternalCassette:
        return copy.deepcopy(self._cassette)


class CassetteReplayer:
    """Offline deterministic external-call replayer with active outbound-network kill-switch."""

    def __init__(
        self,
        cassette: ExternalCassette,
        *,
        engine_label: str = "replay",
        kv_store: InMemoryKvStore | None = None,
        gcs_store: InMemoryGcsStore | None = None,
    ) -> None:
        self.cassette = cassette
        self.engine_label = engine_label
        self.kv_store = kv_store if kv_store is not None else cassette.clone_kv_store()
        self.gcs_store = gcs_store if gcs_store is not None else cassette.clone_gcs_store()
        self.broker_hits = 0
        self.modal_hits = 0
        self.http_hits = 0
        self.unrecorded_http: dict[tuple[str, str, str], int] = {}
        # (function, method, target, sha of what was sent) -> count; both engines must send the same things.
        self.external_calls: dict[tuple[str, str, str, str], int] = {}
        # Only the run's own sealed outputs may clear a miss. Any other file that was missing and then written
        # (a state file read, defaulted and saved back) is a missing input and stays NO_GO.
        self._pending_gcs_misses: dict[str, tuple[str, str, str]] = {}

        def _on_gcs_missing(uri: str) -> None:
            miss = self._normalize_unrecorded("GCS", uri[5:])
            self.unrecorded_http[miss] = self.unrecorded_http.get(miss, 0) + 1
            self._pending_gcs_misses[uri] = miss

        def _on_gcs_write(uri: str) -> None:
            if not _GCS_SELF_SEALED_OUTPUT_RE.search(uri):
                return
            miss = self._pending_gcs_misses.pop(uri, None)
            if miss is not None and miss in self.unrecorded_http:
                rem = self.unrecorded_http[miss] - 1
                if rem <= 0:
                    del self.unrecorded_http[miss]
                else:
                    self.unrecorded_http[miss] = rem

        self.gcs_store.on_missing = _on_gcs_missing
        self.gcs_store.on_write = _on_gcs_write
        self.active_function: str = "unscoped"
        self.unreplayable_encounters: list[dict[str, str]] = []

    def _normalize_unrecorded(self, method: str, target: str) -> tuple[str, str, str]:
        return (self.active_function, method, re.sub(r"/[^/]*\d[^/]*(?=/|$)", "/<id>", target))

    def note_unrecorded(self, method: str, target: str) -> None:
        miss = self._normalize_unrecorded(method, target)
        self.unrecorded_http[miss] = self.unrecorded_http.get(miss, 0) + 1

    def note_external_call(self, function: str, method: str, target: str, payload: Any) -> None:
        raw = payload if isinstance(payload, bytes) else (
            payload.encode("utf-8") if isinstance(payload, str) else json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
        )
        key = (function, method, target, hashlib.sha256(raw).hexdigest()[:16] if payload else "")
        self.external_calls[key] = self.external_calls.get(key, 0) + 1

    @staticmethod
    def _compound_key(endpoint: str, key: str) -> str:
        return f"{endpoint.strip()}::{key.strip()}"

    def fetch_broker_quote(self, endpoint: str, key: str) -> Any:
        ckey = self._compound_key(endpoint, key)
        if ckey not in self.cassette.broker_quotes:
            raise OutboundNetworkBlockedError(
                f"unrecorded_broker_quote:{endpoint}:{key}",
                host="broker_proxy",
            )
        self.broker_hits += 1
        return copy.deepcopy(self.cassette.broker_quotes[ckey])

    def fetch_modal_inference(self, endpoint: str, key: str) -> Any:
        ckey = self._compound_key(endpoint, key)
        if ckey not in self.cassette.modal_inference:
            self.note_unrecorded("MODAL", endpoint.strip())
            raise OutboundNetworkBlockedError(
                f"unrecorded_modal_inference:{endpoint}:{key}",
                host="modal_serving",
            )
        self.modal_hits += 1
        return copy.deepcopy(self.cassette.modal_inference[ckey])

    def request_http(self, method: str, url: str) -> HttpFixtureResponse:
        norm_method = method.strip().upper()
        norm_url = url.strip()
        fkey = f"{norm_method} {norm_url}"
        raw = self.cassette.http_fixtures.get(fkey)
        if raw is None and "?" in norm_url:
            base_url = norm_url.split("?", 1)[0]
            raw = self.cassette.http_fixtures.get(f"{norm_method} {base_url}")
        if raw is None:
            raise OutboundNetworkBlockedError(
                f"unrecorded_http_request:{norm_method}",
                host=_sanitize_url_host(url),
            )
        self.http_hits += 1
        return HttpFixtureResponse.from_dict(raw)

    def kv_get(self, key: str, *, strict: bool = False) -> str | None:
        return self.kv_store.get(key, strict=strict)

    def kv_get_json(self, key: str, default: Any = None, *, strict: bool = False) -> Any:
        return self.kv_store.get_json(key, default=default, strict=strict)

    def kv_put(self, key: str, value: Any) -> None:
        self.kv_store.put(key, value)

    def kv_delete(self, key: str) -> None:
        self.kv_store.delete(key)

    def record_unreplayable_encounter(self, step_id: str, *, phase: str = "", note: str = "") -> None:
        self.unreplayable_encounters.append(
            {
                "step_id": str(step_id),
                "phase": str(phase),
                "note": str(note),
            }
        )

    def list_unreplayable_steps(self) -> list[dict[str, str]]:
        steps = [step.to_dict() for step in UNREPLAYABLE_STEPS]
        for extra in self.cassette.extra_unreplayable_steps:
            if isinstance(extra, Mapping):
                steps.append({str(k): str(v) for k, v in extra.items()})
        return steps

    def stats(self) -> dict[str, int]:
        return {
            "broker_hits": self.broker_hits,
            "modal_hits": self.modal_hits,
            "http_hits": self.http_hits,
            "gcs_read_hits": self.gcs_store.read_hits,
            "gcs_read_misses": self.gcs_store.read_misses,
            "gcs_writes": self.gcs_store.write_count,
            "kv_reads": self.kv_store.read_count,
            "kv_writes": self.kv_store.write_count,
            "unreplayable_encounters": len(self.unreplayable_encounters),
        }

    @contextlib.contextmanager
    def active(
        self,
        *,
        allow_loopback: bool = True,
        allow_missing_http_fallback: bool = False,
        allowed_missing_http_targets: set[str] | None = None,
    ) -> Iterator["CassetteReplayer"]:
        """Activate outbound-network kill-switch AND deterministic Python replay for:
        - `services.kv_client` -> isolated `InMemoryKvStore`
        - `httpx` / `urllib.request.urlopen` -> recorded `http_fixtures` (fail-closed on miss)
        - `google.cloud.storage.Client` -> isolated `InMemoryGcsStore` seeded from `gcs_objects`
        - `services.modal_client` -> recorded `modal_inference` fixtures (fail-closed on miss)
        """
        kv_mod = sys.modules.get("services.kv_client")
        orig_kv_get = getattr(kv_mod, "get", None) if kv_mod is not None else None
        orig_kv_get_json = getattr(kv_mod, "get_json", None) if kv_mod is not None else None

        if kv_mod is not None:
            kv_mod.get = self.kv_store.get  # type: ignore[assignment]
            kv_mod.get_json = self.kv_store.get_json  # type: ignore[assignment]

        # Patch `google.cloud.storage.Client` (CR r3 #10: GCS cassette replay for premarket/pipeline_v2)
        gcs_mod = sys.modules.get("google.cloud.storage")
        if gcs_mod is None:
            try:
                from google.cloud import storage as _gcs_storage  # type: ignore[import-not-found]
                gcs_mod = _gcs_storage
            except Exception:
                gcs_mod = None
        orig_gcs_client_cls = getattr(gcs_mod, "Client", None) if gcs_mod is not None else None
        if gcs_mod is not None and orig_gcs_client_cls is not None:
            store_ref = self.gcs_store

            def _cassette_gcs_client(*_args: Any, **_kwargs: Any) -> InMemoryGcsClient:
                return InMemoryGcsClient(store_ref)

            gcs_mod.Client = _cassette_gcs_client  # type: ignore[assignment]

        # Patch `services.modal_client` if loaded (CR r3 #10: Modal cassette replay for pipeline_v2)
        modal_mod = sys.modules.get("services.modal_client")
        orig_modal_attrs: dict[str, Any] = {}
        if modal_mod is not None:
            replayer_ref = self
            for attr_name in ("batch_predict", "batch_predict_contract", "spawn_pipeline_prediction_bundle"):
                if hasattr(modal_mod, attr_name):
                    orig_modal_attrs[attr_name] = getattr(modal_mod, attr_name)

            async def _replay_batch_predict(*_a: Any, **_kw: Any) -> Any:
                replayer_ref.note_external_call(replayer_ref.active_function, "MODAL", "batch_predict", [_a, _kw])
                return replayer_ref.fetch_modal_inference("batch_predict", replayer_ref.cassette.trade_date)

            async def _replay_batch_predict_contract(*_a: Any, **_kw: Any) -> Any:
                replayer_ref.note_external_call(replayer_ref.active_function, "MODAL", "batch_predict_contract", [_a, _kw])
                return replayer_ref.fetch_modal_inference("batch_predict_contract", replayer_ref.cassette.trade_date)

            def _replay_spawn_bundle(*_a: Any, **_kw: Any) -> Any:
                replayer_ref.note_external_call(replayer_ref.active_function, "MODAL", "spawn_pipeline_prediction_bundle", [_a, _kw])
                return replayer_ref.fetch_modal_inference("spawn_pipeline_prediction_bundle", replayer_ref.cassette.trade_date)

            if "batch_predict" in orig_modal_attrs:
                modal_mod.batch_predict = _replay_batch_predict  # type: ignore[assignment]
            if "batch_predict_contract" in orig_modal_attrs:
                modal_mod.batch_predict_contract = _replay_batch_predict_contract  # type: ignore[assignment]
            if "spawn_pipeline_prediction_bundle" in orig_modal_attrs:
                modal_mod.spawn_pipeline_prediction_bundle = _replay_spawn_bundle  # type: ignore[assignment]

        allowed_targets = set(allowed_missing_http_targets or ())
        url_id_re = re.compile(r"/[^/]*\d[^/]*(?=/|$)")

        def _http_intercept(method: str, url: str, body: Any = None) -> HttpFixtureResponse | None:
            self.note_external_call(self.active_function, method, url, body)
            try:
                return self.request_http(method, url)
            except OutboundNetworkBlockedError:
                parts = urllib.parse.urlsplit(url)
                target = f"{parts.hostname or ''}{url_id_re.sub('/<id>', parts.path)}"
                miss = (self.active_function, method, target)
                self.unrecorded_http[miss] = self.unrecorded_http.get(miss, 0) + 1
                gap_key = f"unrecorded_http:{method} {target}"
                if allow_missing_http_fallback or gap_key in allowed_targets:
                    return HttpFixtureResponse(
                        status_code=503,
                        headers={"Content-Type": "application/json"},
                        body='{"error":"unrecorded_fixture"}',
                    )
                raise

        try:
            with outbound_network_kill_switch(
                allow_loopback=allow_loopback,
                http_interceptor=_http_intercept,
                on_block=lambda reason, host: self.note_unrecorded("SOCKET", host),
            ):
                yield self
        finally:
            if kv_mod is not None:
                if orig_kv_get is not None:
                    kv_mod.get = orig_kv_get  # type: ignore[assignment]
                if orig_kv_get_json is not None:
                    kv_mod.get_json = orig_kv_get_json  # type: ignore[assignment]
            if gcs_mod is not None and orig_gcs_client_cls is not None:
                gcs_mod.Client = orig_gcs_client_cls  # type: ignore[assignment]
            if modal_mod is not None:
                for attr_name, orig_val in orig_modal_attrs.items():
                    setattr(modal_mod, attr_name, orig_val)
