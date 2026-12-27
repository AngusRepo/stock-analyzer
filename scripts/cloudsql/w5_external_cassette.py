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

import contextlib
import copy
import http.client
import ipaddress
import json
import re
import socket
import sys
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Iterator, Mapping

CASSETTE_SCHEMA_VERSION = "w5-external-cassette-v1"
OUTBOUND_NETWORK_BLOCKED_CODE = "w5_outbound_network_blocked"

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
def outbound_network_kill_switch(*, allow_loopback: bool = True) -> Iterator[None]:
    """Fail-closed context manager blocking ANY non-loopback socket/HTTP/HTTPS call.

    Raises `OutboundNetworkBlockedError` (`code="w5_outbound_network_blocked"`).
    Loopback connections (`127.0.0.1`, `localhost`, `::1`, AF_UNIX) remain permitted
    when `allow_loopback=True` so local ephemeral PG16 works without interference.
    """
    orig_connect = socket.socket.connect
    orig_connect_ex = socket.socket.connect_ex
    orig_sendto = socket.socket.sendto
    orig_create_connection = socket.create_connection
    orig_http_connect = http.client.HTTPConnection.connect
    orig_https_connect = http.client.HTTPSConnection.connect
    orig_urlopen = urllib.request.urlopen

    def _guard_sock_addr(sock: socket.socket, address: Any) -> None:
        if getattr(sock, "family", None) == getattr(socket, "AF_UNIX", -1):
            if allow_loopback:
                return
            raise OutboundNetworkBlockedError("unix_socket_blocked", host="unix_socket")
        is_lb, label = _is_loopback_address(address)
        if allow_loopback and is_lb:
            return
        raise OutboundNetworkBlockedError("socket_connect_blocked", host=label)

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
            raise OutboundNetworkBlockedError("create_connection_blocked", host=host[:64])
        return orig_create_connection(address, *args, **kwargs)

    def _guarded_http_connect(self: http.client.HTTPConnection) -> Any:
        host = str(getattr(self, "host", "") or "")
        if not (allow_loopback and _is_loopback_host_str(host)):
            raise OutboundNetworkBlockedError("http_connect_blocked", host=host[:64])
        return orig_http_connect(self)

    def _guarded_https_connect(self: http.client.HTTPSConnection) -> Any:
        host = str(getattr(self, "host", "") or "")
        if not (allow_loopback and _is_loopback_host_str(host)):
            raise OutboundNetworkBlockedError("https_connect_blocked", host=host[:64])
        return orig_https_connect(self)

    def _guarded_urlopen(url: Any, *args: Any, **kwargs: Any) -> Any:
        raw_url = url.full_url if hasattr(url, "full_url") else str(url)
        host = _sanitize_url_host(raw_url)
        if not (allow_loopback and _is_loopback_host_str(host)):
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

    if httpx_mod is not None:
        orig_httpx_send = getattr(httpx_mod.Client, "send", None)
        orig_httpx_async_send = getattr(httpx_mod.AsyncClient, "send", None)

        def _guarded_httpx_send(self: Any, request: Any, *args: Any, **kwargs: Any) -> Any:
            host = _sanitize_url_host(str(getattr(request, "url", "")))
            if not (allow_loopback and _is_loopback_host_str(host)):
                raise OutboundNetworkBlockedError("httpx_send_blocked", host=host[:64])
            assert orig_httpx_send is not None
            return orig_httpx_send(self, request, *args, **kwargs)

        async def _guarded_httpx_async_send(self: Any, request: Any, *args: Any, **kwargs: Any) -> Any:
            host = _sanitize_url_host(str(getattr(request, "url", "")))
            if not (allow_loopback and _is_loopback_host_str(host)):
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


@dataclass
class ExternalCassette:
    """Recorded external dependencies for one trading day's deterministic E2E replay."""

    trade_date: str
    broker_quotes: dict[str, Any] = field(default_factory=dict)
    modal_inference: dict[str, Any] = field(default_factory=dict)
    kv_snapshot: dict[str, str] = field(default_factory=dict)
    http_fixtures: dict[str, dict[str, Any]] = field(default_factory=dict)
    extra_unreplayable_steps: list[dict[str, str]] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)
    schema_version: str = CASSETTE_SCHEMA_VERSION

    def clone_kv_store(self) -> InMemoryKvStore:
        return InMemoryKvStore(copy.deepcopy(self.kv_snapshot))

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "trade_date": self.trade_date,
            "broker_quotes": copy.deepcopy(self.broker_quotes),
            "modal_inference": copy.deepcopy(self.modal_inference),
            "kv_snapshot": dict(self.kv_snapshot),
            "http_fixtures": copy.deepcopy(self.http_fixtures),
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
        return cls(
            trade_date=trade_date,
            broker_quotes=dict(raw.get("broker_quotes") or {}),
            modal_inference=dict(raw.get("modal_inference") or {}),
            kv_snapshot=kv_clean,
            http_fixtures=dict(raw.get("http_fixtures") or {}),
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
    ) -> None:
        fkey = f"{method.strip().upper()} {url.strip()}"
        self._cassette.http_fixtures[fkey] = HttpFixtureResponse(
            status_code=status_code,
            body=copy.deepcopy(body),
            headers=_scrub_headers(headers),
        ).to_dict()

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
    ) -> None:
        self.cassette = cassette
        self.engine_label = engine_label
        self.kv_store = kv_store if kv_store is not None else cassette.clone_kv_store()
        self.broker_hits = 0
        self.modal_hits = 0
        self.http_hits = 0
        self.unreplayable_encounters: list[dict[str, str]] = []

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
            "kv_reads": self.kv_store.read_count,
            "kv_writes": self.kv_store.write_count,
            "unreplayable_encounters": len(self.unreplayable_encounters),
        }

    @contextlib.contextmanager
    def active(self, *, allow_loopback: bool = True) -> Iterator["CassetteReplayer"]:
        """Activate outbound-network kill-switch AND patch `services.kv_client` to InMemoryKvStore."""
        kv_mod = sys.modules.get("services.kv_client")
        orig_kv_get = getattr(kv_mod, "get", None) if kv_mod is not None else None
        orig_kv_get_json = getattr(kv_mod, "get_json", None) if kv_mod is not None else None

        if kv_mod is not None:
            kv_mod.get = self.kv_store.get  # type: ignore[assignment]
            kv_mod.get_json = self.kv_store.get_json  # type: ignore[assignment]

        try:
            with outbound_network_kill_switch(allow_loopback=allow_loopback):
                yield self
        finally:
            if kv_mod is not None:
                if orig_kv_get is not None:
                    kv_mod.get = orig_kv_get  # type: ignore[assignment]
                if orig_kv_get_json is not None:
                    kv_mod.get_json = orig_kv_get_json  # type: ignore[assignment]
