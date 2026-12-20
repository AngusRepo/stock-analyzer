"""Cloud SQL Stage 1 (S1-4, board#788 / #581): OutboxStore interface, ops D1
implementation, in-memory test implementation, HMAC payload_mac verification,
and 30/30/45-day retention purge.

SPEC references:
  - SPEC §3.6 (outbox contract, payload_mac, capacity bounds, retention, OutboxStore)
  - SECURITY_REVIEW §10-7 (HMAC authentication, poison retention, OutboxStore abstraction)
  - SECURITY_REVIEW S-A (dedicated PG_MIRROR_HMAC_KEY with current/next key rotation)
  - SECURITY_REVIEW S-F (never log SQL text, params, payload, DSN, or raw PG errors)
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import re
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Protocol, Sequence

logger = logging.getLogger("pg_mirror.outbox")

# ── SPEC §3.6 capacity & retention constants ──────────────────────────────────
MAX_PART_BYTES = 512 * 1024                    # 512 KiB per part
MAX_INVOCATION_PAYLOAD_BYTES = 8 * 1024 * 1024 # 8 MiB per invocation
MAX_GLOBAL_PENDING_PAYLOAD_BYTES = 200 * 1024 * 1024  # 200 MiB global ops-db guard
MAX_KEY_DIRTY_COUNT = 500

OUTBOX_HEADER_RETENTION_DAYS = 30
POISON_PARTS_MAX_RETENTION_DAYS = 30
PG_APPLIED_FLUSH_RETENTION_DAYS = 45

PG_MIRROR_SIG_VERSION = "v1"
PG_MIRROR_SIG_WINDOW_SECONDS = 300

VALID_DOMAINS = frozenset({"learning"})
VALID_KINDS = frozenset({"payload", "table_dirty", "key_dirty"})
VALID_STATES = frozenset({"pending", "applied", "reconciled", "poison"})
TERMINAL_STATES = frozenset({"applied", "reconciled", "poison"})

_FLUSH_ID_RE = re.compile(r"^[A-Za-z0-9:._-]{1,128}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_UTC_FMT = "%Y-%m-%d %H:%M:%S"


def format_utc_ts(dt: datetime | None = None) -> str:
    """Format a UTC datetime as 'YYYY-MM-DD HH:MM:SS' matching SPEC §3.6."""
    resolved = dt or datetime.now(timezone.utc)
    if resolved.tzinfo is None:
        resolved = resolved.replace(tzinfo=timezone.utc)
    else:
        resolved = resolved.astimezone(timezone.utc)
    return resolved.strftime(_UTC_FMT)


def parse_utc_ts(raw: str | None) -> datetime | None:
    if not raw:
        return None
    s = raw.strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(s)
    except ValueError:
        try:
            parsed = datetime.strptime(s[:19], _UTC_FMT)
        except ValueError:
            return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _validate_flush_id(flush_id: str) -> str:
    if not isinstance(flush_id, str) or not _FLUSH_ID_RE.fullmatch(flush_id):
        raise ValueError("pg_mirror_invalid_flush_id")
    return flush_id


def _sanitize_tables(tables: Sequence[str]) -> list[str]:
    clean: set[str] = set()
    for t in tables:
        if isinstance(t, str):
            trimmed = t.strip()
            if _IDENT_RE.fullmatch(trimmed):
                clean.add(trimmed)
    return sorted(clean)


# ── Cross-language HMAC-SHA256 helpers (byte-exact with worker/src/lib/pgMirrorSign.ts) ─
# When S1-3's `pg_mirror.mac` is merged, delegate if its canonical helpers are exported;
# otherwise use the identical SPEC §3.4 / §3.6 canonical implementation here.
def _hmac_sha256_hex(key: str, message: bytes) -> str:
    return hmac.new(key.encode("utf-8"), message, hashlib.sha256).hexdigest()


def compute_payload_mac(key: str, flush_id: str, parts: Sequence[str]) -> str:
    """Compute SPEC §3.6 / §10-7 outbox `payload_mac` (`v1=<hex>`).

    Canonical message (UTF-8), byte-identical to `computePgMirrorPayloadMac` in TS:
        "v1\\n" + flush_id + "\\n" + "".join(parts)
    """
    if not isinstance(key, str) or not key:
        raise ValueError("pg_mirror_hmac_key_missing")
    _validate_flush_id(flush_id)
    canonical = f"{PG_MIRROR_SIG_VERSION}\n{flush_id}\n{''.join(parts)}".encode("utf-8")
    return f"{PG_MIRROR_SIG_VERSION}={_hmac_sha256_hex(key, canonical)}"


def verify_payload_mac(
    keys: Sequence[str | None],
    flush_id: str,
    parts: Sequence[str],
    payload_mac: str | None,
) -> tuple[bool, str]:
    """Fail-closed verification of outbox `payload_mac` with current/next key rotation."""
    valid_keys = [k for k in keys if isinstance(k, str) and len(k) > 0]
    if not valid_keys:
        return False, "hmac_key_not_configured"
    if not isinstance(flush_id, str) or not _FLUSH_ID_RE.fullmatch(flush_id):
        return False, "invalid_flush_id"
    raw = (payload_mac or "").strip()
    prefix = f"{PG_MIRROR_SIG_VERSION}="
    if not raw.startswith(prefix):
        return False, "invalid_mac_format"
    provided_hex = raw[len(prefix):]
    if not _HEX64_RE.fullmatch(provided_hex):
        return False, "invalid_mac_hex"
    canonical = f"{PG_MIRROR_SIG_VERSION}\n{flush_id}\n{''.join(parts)}".encode("utf-8")
    for key in valid_keys:
        expected_hex = _hmac_sha256_hex(key, canonical)
        if hmac.compare_digest(provided_hex, expected_hex):
            return True, "ok"
    return False, "mac_mismatch"


def sign_mirror_request(
    key: str,
    flush_id: str,
    body: bytes | str,
    ts: int,
) -> str:
    """Compute SPEC §3.4 / S-A HTTP `X-PG-Mirror-Sig` header value (`v1=<hex>`).

    Canonical message (UTF-8), byte-identical to `signPgMirrorRequest` in TS:
        "v1\\n" + str(ts) + "\\n" + flush_id + "\\n" + sha256(body).hexdigest()
    """
    if not isinstance(key, str) or not key:
        raise ValueError("pg_mirror_hmac_key_missing")
    _validate_flush_id(flush_id)
    body_bytes = body.encode("utf-8") if isinstance(body, str) else bytes(body)
    body_sha256 = hashlib.sha256(body_bytes).hexdigest()
    canonical = f"{PG_MIRROR_SIG_VERSION}\n{int(ts)}\n{flush_id}\n{body_sha256}".encode("utf-8")
    return f"{PG_MIRROR_SIG_VERSION}={_hmac_sha256_hex(key, canonical)}"


def verify_mirror_request(
    keys: Sequence[str | None],
    header_value: str | None,
    ts: int | str | None,
    flush_id: str | None,
    body: bytes | str,
    *,
    now_seconds: int | None = None,
    window_seconds: int = PG_MIRROR_SIG_WINDOW_SECONDS,
) -> tuple[bool, str]:
    """Fail-closed verification of HTTP `X-PG-Mirror-Sig` with ±300s window & key rotation."""
    valid_keys = [k for k in keys if isinstance(k, str) and len(k) > 0]
    if not valid_keys:
        return False, "hmac_key_not_configured"
    raw_sig = (header_value or "").strip()
    prefix = f"{PG_MIRROR_SIG_VERSION}="
    if not raw_sig.startswith(prefix):
        return False, "invalid_sig_format"
    provided_hex = raw_sig[len(prefix):]
    if not _HEX64_RE.fullmatch(provided_hex):
        return False, "invalid_sig_hex"
    ts_str = str(ts if ts is not None else "").strip()
    if not re.fullmatch(r"\d{1,16}", ts_str):
        return False, "invalid_ts"
    ts_int = int(ts_str)
    now_int = int(now_seconds if now_seconds is not None else datetime.now(timezone.utc).timestamp())
    if abs(now_int - ts_int) > window_seconds:
        return False, "ts_out_of_window"
    fid = (flush_id or "").strip()
    if not _FLUSH_ID_RE.fullmatch(fid):
        return False, "invalid_flush_id"
    body_bytes = body.encode("utf-8") if isinstance(body, str) else bytes(body)
    body_sha256 = hashlib.sha256(body_bytes).hexdigest()
    canonical = f"{PG_MIRROR_SIG_VERSION}\n{ts_str}\n{fid}\n{body_sha256}".encode("utf-8")
    for key in valid_keys:
        expected_hex = _hmac_sha256_hex(key, canonical)
        if hmac.compare_digest(provided_hex, expected_hex):
            return True, "ok"
    return False, "sig_mismatch"


def split_payload_into_parts(payload_text: str, max_part_bytes: int = MAX_PART_BYTES) -> list[str]:
    """Split UTF-8 text into parts each <= max_part_bytes without splitting codepoints."""
    if max_part_bytes <= 0:
        raise ValueError("max_part_bytes must be positive")
    if payload_text == "":
        return [""]
    raw = payload_text.encode("utf-8")
    if len(raw) <= max_part_bytes:
        return [payload_text]
    parts: list[str] = []
    start = 0
    n = len(raw)
    while start < n:
        end = min(start + max_part_bytes, n)
        # Step back if we landed in the middle of a UTF-8 continuation byte (10xxxxxx).
        while end > start and end < n and (raw[end] & 0xC0) == 0x80:
            end -= 1
        if end == start:
            raise ValueError("max_part_bytes too small for a single UTF-8 character")
        parts.append(raw[start:end].decode("utf-8"))
        start = end
    return parts


@dataclass
class OutboxEntry:
    flush_id: str
    domain: str
    source: str
    kind: str
    tables: list[str]
    entry_count: int
    error_class: str
    created_at: str
    keys: list[dict[str, Any]] | None = None
    payload_parts: int = 0
    payload_mac: str | None = None
    state: str = "pending"
    attempts: int = 0
    last_attempt_at: str | None = None
    resolved_at: str | None = None

    def __post_init__(self) -> None:
        _validate_flush_id(self.flush_id)
        if self.domain not in VALID_DOMAINS:
            raise ValueError(f"Unsupported outbox domain: {self.domain!r}")
        if self.kind not in VALID_KINDS:
            raise ValueError(f"Unsupported outbox kind: {self.kind!r}")
        if self.state not in VALID_STATES:
            raise ValueError(f"Unsupported outbox state: {self.state!r}")


@dataclass
class PurgeStats:
    parts_deleted: int = 0
    headers_deleted: int = 0
    pg_applied_flushes_deleted: int = 0


class OutboxStore(ABC):
    """Storage-agnostic interface for Stage 1 (ops D1) and Stage 3 (PG transactional outbox)."""

    @abstractmethod
    def put(self, entry: OutboxEntry, parts: Sequence[str] = ()) -> bool:
        """Idempotent insert (`INSERT OR IGNORE` by flush_id). Returns True if newly inserted."""

    @abstractmethod
    def get(self, flush_id: str) -> OutboxEntry | None:
        """Fetch header by flush_id."""

    @abstractmethod
    def get_parts(self, flush_id: str) -> list[str]:
        """Fetch ordered payload parts (`part_no ASC`) for flush_id."""

    @abstractmethod
    def list_pending(self, limit: int = 100, *, kind: str | None = None) -> list[OutboxEntry]:
        """List pending entries ordered by `created_at ASC, flush_id ASC`."""

    @abstractmethod
    def pending_payload_bytes(self) -> int:
        """Total UTF-8 byte length of parts belonging to `state='pending'` entries."""

    @abstractmethod
    def count_pending(self) -> int:
        """Return number of pending outbox headers."""

    @abstractmethod
    def mark(
        self,
        flush_id: str,
        *,
        state: str | None = None,
        error_class: str | None = None,
        attempts: int | None = None,
        last_attempt_at: str | None = None,
        resolved_at: str | None = None,
        delete_parts: bool = False,
    ) -> bool:
        """Update outbox header metadata and optionally delete its parts."""

    @abstractmethod
    def delete_parts(self, flush_id: str) -> int:
        """Delete all parts for flush_id; returns number of parts removed."""

    @abstractmethod
    def purge(
        self,
        now_utc: datetime,
        *,
        header_retention_days: int = OUTBOX_HEADER_RETENTION_DAYS,
        poison_parts_max_days: int = POISON_PARTS_MAX_RETENTION_DAYS,
    ) -> PurgeStats:
        """Enforce SPEC §3.6 retention rules on parts and headers."""


def enqueue_outbox_entry(
    store: OutboxStore,
    *,
    flush_id: str,
    source: str,
    kind: str,
    tables: Sequence[str],
    entry_count: int,
    error_class: str,
    created_at: str | None = None,
    payload_text: str | None = None,
    keys: list[dict[str, Any]] | None = None,
    hmac_key: str | None = None,
    max_part_bytes: int = MAX_PART_BYTES,
    max_invocation_bytes: int = MAX_INVOCATION_PAYLOAD_BYTES,
    max_global_pending_bytes: int = MAX_GLOBAL_PENDING_PAYLOAD_BYTES,
) -> OutboxEntry:
    """Construct and persist an outbox entry with SPEC §3.6 capacity & MAC enforcement.

    Automatic downgrade to `table_dirty`:
      - `kind='payload'` exceeds 8 MiB invocation cap or 200 MiB global pending cap
      - `kind='payload'` has no `hmac_key` (fail-closed: never store unsigned replayable payload)
      - `kind='key_dirty'` has > 500 keys
    """
    _validate_flush_id(flush_id)
    ts = created_at or format_utc_ts()
    clean_tables = _sanitize_tables(tables)
    effective_kind = kind
    parts: list[str] = []
    payload_mac: str | None = None
    effective_keys = keys

    if effective_kind == "payload":
        text = payload_text or ""
        payload_bytes = len(text.encode("utf-8"))
        global_pending = store.pending_payload_bytes()
        if not hmac_key:
            logger.warning(
                "[pg_mirror.outbox] missing_hmac_key_downgrade flush_id=%s tables=%d",
                flush_id,
                len(clean_tables),
            )
            effective_kind = "table_dirty"
        elif payload_bytes > max_invocation_bytes or (global_pending + payload_bytes) > max_global_pending_bytes:
            logger.warning(
                "[pg_mirror.outbox] payload_cap_downgrade flush_id=%s payload_bytes=%d pending_bytes=%d tables=%d",
                flush_id,
                payload_bytes,
                global_pending,
                len(clean_tables),
            )
            effective_kind = "table_dirty"
        else:
            parts = split_payload_into_parts(text, max_part_bytes=max_part_bytes)
            payload_mac = compute_payload_mac(hmac_key, flush_id, parts)
    elif effective_kind == "key_dirty":
        if not effective_keys or len(effective_keys) > MAX_KEY_DIRTY_COUNT:
            effective_kind = "table_dirty"
            effective_keys = None

    entry = OutboxEntry(
        flush_id=flush_id,
        domain="learning",
        source=source,
        kind=effective_kind,
        tables=clean_tables,
        keys=effective_keys if effective_kind == "key_dirty" else None,
        entry_count=max(0, int(entry_count)),
        payload_parts=len(parts) if effective_kind == "payload" else 0,
        payload_mac=payload_mac if effective_kind == "payload" else None,
        error_class=error_class,
        state="pending",
        attempts=0,
        created_at=ts,
    )
    store.put(entry, parts if effective_kind == "payload" else ())
    return entry


# ── In-memory OutboxStore (unit & contract tests) ─────────────────────────────
class InMemoryOutboxStore(OutboxStore):
    """Deterministic in-memory OutboxStore sharing exact semantics with OpsD1OutboxStore."""

    def __init__(self) -> None:
        self._headers: dict[str, OutboxEntry] = {}
        self._parts: dict[str, list[str]] = {}

    def put(self, entry: OutboxEntry, parts: Sequence[str] = ()) -> bool:
        if entry.flush_id in self._headers:
            return False
        stored = OutboxEntry(
            flush_id=entry.flush_id,
            domain=entry.domain,
            source=entry.source,
            kind=entry.kind,
            tables=list(entry.tables),
            keys=json.loads(json.dumps(entry.keys)) if entry.keys is not None else None,
            entry_count=entry.entry_count,
            payload_parts=len(parts) if entry.kind == "payload" else entry.payload_parts,
            payload_mac=entry.payload_mac,
            error_class=entry.error_class,
            state=entry.state,
            attempts=entry.attempts,
            created_at=entry.created_at,
            last_attempt_at=entry.last_attempt_at,
            resolved_at=entry.resolved_at,
        )
        self._headers[entry.flush_id] = stored
        if parts:
            self._parts[entry.flush_id] = [str(p) for p in parts]
        return True

    def get(self, flush_id: str) -> OutboxEntry | None:
        entry = self._headers.get(flush_id)
        if entry is None:
            return None
        return OutboxEntry(
            flush_id=entry.flush_id,
            domain=entry.domain,
            source=entry.source,
            kind=entry.kind,
            tables=list(entry.tables),
            keys=json.loads(json.dumps(entry.keys)) if entry.keys is not None else None,
            entry_count=entry.entry_count,
            payload_parts=entry.payload_parts,
            payload_mac=entry.payload_mac,
            error_class=entry.error_class,
            state=entry.state,
            attempts=entry.attempts,
            created_at=entry.created_at,
            last_attempt_at=entry.last_attempt_at,
            resolved_at=entry.resolved_at,
        )

    def get_parts(self, flush_id: str) -> list[str]:
        return list(self._parts.get(flush_id, []))

    def list_pending(self, limit: int = 100, *, kind: str | None = None) -> list[OutboxEntry]:
        items = [
            e for e in self._headers.values()
            if e.state == "pending" and (kind is None or e.kind == kind)
        ]
        items.sort(key=lambda e: (e.created_at, e.flush_id))
        return [self.get(e.flush_id) for e in items[: max(0, limit)] if self.get(e.flush_id) is not None]

    def pending_payload_bytes(self) -> int:
        total = 0
        for fid, entry in self._headers.items():
            if entry.state == "pending":
                for p in self._parts.get(fid, []):
                    total += len(p.encode("utf-8"))
        return total

    def count_pending(self) -> int:
        return sum(1 for e in self._headers.values() if e.state == "pending")

    def mark(
        self,
        flush_id: str,
        *,
        state: str | None = None,
        error_class: str | None = None,
        attempts: int | None = None,
        last_attempt_at: str | None = None,
        resolved_at: str | None = None,
        delete_parts: bool = False,
    ) -> bool:
        entry = self._headers.get(flush_id)
        if entry is None:
            return False
        if state is not None:
            if state not in VALID_STATES:
                raise ValueError(f"Unsupported outbox state: {state!r}")
            entry.state = state
        if error_class is not None:
            entry.error_class = error_class
        if attempts is not None:
            entry.attempts = int(attempts)
        if last_attempt_at is not None:
            entry.last_attempt_at = last_attempt_at
        if resolved_at is not None:
            entry.resolved_at = resolved_at
        if delete_parts:
            self._parts.pop(flush_id, None)
        return True

    def delete_parts(self, flush_id: str) -> int:
        removed = self._parts.pop(flush_id, None)
        return len(removed) if removed else 0

    def purge(
        self,
        now_utc: datetime,
        *,
        header_retention_days: int = OUTBOX_HEADER_RETENTION_DAYS,
        poison_parts_max_days: int = POISON_PARTS_MAX_RETENTION_DAYS,
    ) -> PurgeStats:
        header_cutoff = now_utc.astimezone(timezone.utc) - timedelta(days=header_retention_days)
        poison_cutoff = now_utc.astimezone(timezone.utc) - timedelta(days=poison_parts_max_days)
        stats = PurgeStats()

        # 1. Delete parts for applied/reconciled entries immediately, and for poison entries
        #    either after reconcile (resolved_at set) or after poison_parts_max_days.
        for fid, entry in list(self._headers.items()):
            if fid not in self._parts:
                continue
            created_dt = parse_utc_ts(entry.created_at)
            should_delete_parts = False
            if entry.state in ("applied", "reconciled"):
                should_delete_parts = True
            elif entry.state == "poison":
                if entry.resolved_at is not None:
                    should_delete_parts = True
                elif created_dt is not None and created_dt <= poison_cutoff:
                    should_delete_parts = True
            if should_delete_parts:
                stats.parts_deleted += len(self._parts.pop(fid, []))

        # 2. Delete terminal headers older than header_retention_days (along with any leftover parts).
        for fid, entry in list(self._headers.items()):
            if entry.state not in TERMINAL_STATES:
                continue
            created_dt = parse_utc_ts(entry.created_at)
            if created_dt is not None and created_dt <= header_cutoff:
                stats.parts_deleted += len(self._parts.pop(fid, []))
                del self._headers[fid]
                stats.headers_deleted += 1

        return stats


# ── Ops D1 OutboxStore (Stage 1 production + local SQLite clone tests) ────────
class D1ExecutorProtocol(Protocol):
    def query(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]: ...
    def execute(self, sql: str, params: list[Any] | None = None) -> dict[str, Any]: ...


class SqliteOpsD1Executor:
    """Local SQLite adapter implementing D1ExecutorProtocol against ops.sql schema."""

    def __init__(self, conn: Any) -> None:
        self._conn = conn

    def query(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        cur = self._conn.execute(sql, list(params or []))
        cols = [d[0] for d in (cur.description or [])]
        return [dict(zip(cols, row)) for row in cur.fetchall()]

    def execute(self, sql: str, params: list[Any] | None = None) -> dict[str, Any]:
        cur = self._conn.execute(sql, list(params or []))
        self._conn.commit()
        return {"success": True, "meta": {"changes": cur.rowcount}, "results": []}


def _default_ops_d1_executor() -> D1ExecutorProtocol:
    from services.d1_domain_client import D1DataDomain, DomainD1Client
    return DomainD1Client(D1DataDomain.OPS)


def _row_to_entry(row: dict[str, Any]) -> OutboxEntry:
    tables_raw = row.get("tables_json") or "[]"
    try:
        tables = json.loads(tables_raw) if isinstance(tables_raw, str) else list(tables_raw)
    except (TypeError, ValueError):
        tables = []
    keys_raw = row.get("keys_json")
    keys: list[dict[str, Any]] | None = None
    if keys_raw is not None:
        try:
            parsed_keys = json.loads(keys_raw) if isinstance(keys_raw, str) else keys_raw
            if isinstance(parsed_keys, list):
                keys = parsed_keys
        except (TypeError, ValueError):
            keys = None
    return OutboxEntry(
        flush_id=str(row["flush_id"]),
        domain=str(row["domain"]),
        source=str(row["source"]),
        kind=str(row["kind"]),
        tables=[str(t) for t in tables],
        keys=keys,
        entry_count=int(row.get("entry_count") or 0),
        payload_parts=int(row.get("payload_parts") or 0),
        payload_mac=row.get("payload_mac"),
        error_class=str(row.get("error_class") or ""),
        state=str(row.get("state") or "pending"),
        attempts=int(row.get("attempts") or 0),
        created_at=str(row.get("created_at") or ""),
        last_attempt_at=row.get("last_attempt_at"),
        resolved_at=row.get("resolved_at"),
    )


class OpsD1OutboxStore(OutboxStore):
    """Stage 1 ops D1 implementation of OutboxStore."""

    def __init__(self, executor: D1ExecutorProtocol | None = None) -> None:
        self._exec = executor if executor is not None else _default_ops_d1_executor()

    def put(self, entry: OutboxEntry, parts: Sequence[str] = ()) -> bool:
        res = self._exec.execute(
            """
            INSERT OR IGNORE INTO pg_mirror_outbox_v1 (
              flush_id, domain, source, kind, tables_json, keys_json,
              entry_count, payload_parts, payload_mac, error_class,
              state, attempts, created_at, last_attempt_at, resolved_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                entry.flush_id,
                entry.domain,
                entry.source,
                entry.kind,
                json.dumps(entry.tables, separators=(",", ":")),
                json.dumps(entry.keys, separators=(",", ":")) if entry.keys is not None else None,
                int(entry.entry_count),
                len(parts) if entry.kind == "payload" else int(entry.payload_parts),
                entry.payload_mac,
                entry.error_class,
                entry.state,
                int(entry.attempts),
                entry.created_at,
                entry.last_attempt_at,
                entry.resolved_at,
            ],
        )
        changes = int((res.get("meta") or {}).get("changes") or 0)
        if changes <= 0:
            return False
        for part_no, text in enumerate(parts):
            self._exec.execute(
                """
                INSERT OR IGNORE INTO pg_mirror_outbox_parts_v1 (flush_id, part_no, payload_text)
                VALUES (?, ?, ?)
                """,
                [entry.flush_id, part_no, str(text)],
            )
        return True

    def get(self, flush_id: str) -> OutboxEntry | None:
        rows = self._exec.query(
            """
            SELECT flush_id, domain, source, kind, tables_json, keys_json,
                   entry_count, payload_parts, payload_mac, error_class,
                   state, attempts, created_at, last_attempt_at, resolved_at
              FROM pg_mirror_outbox_v1
             WHERE flush_id = ?
             LIMIT 1
            """,
            [flush_id],
        )
        return _row_to_entry(rows[0]) if rows else None

    def get_parts(self, flush_id: str) -> list[str]:
        rows = self._exec.query(
            """
            SELECT part_no, payload_text
              FROM pg_mirror_outbox_parts_v1
             WHERE flush_id = ?
             ORDER BY part_no ASC
            """,
            [flush_id],
        )
        return [str(r["payload_text"]) for r in rows]

    def list_pending(self, limit: int = 100, *, kind: str | None = None) -> list[OutboxEntry]:
        safe_limit = max(1, int(limit))
        if kind is not None:
            if kind not in VALID_KINDS:
                raise ValueError(f"Unsupported outbox kind: {kind!r}")
            rows = self._exec.query(
                """
                SELECT flush_id, domain, source, kind, tables_json, keys_json,
                       entry_count, payload_parts, payload_mac, error_class,
                       state, attempts, created_at, last_attempt_at, resolved_at
                  FROM pg_mirror_outbox_v1
                 WHERE state = 'pending' AND kind = ?
                 ORDER BY created_at ASC, flush_id ASC
                 LIMIT ?
                """,
                [kind, safe_limit],
            )
        else:
            rows = self._exec.query(
                """
                SELECT flush_id, domain, source, kind, tables_json, keys_json,
                       entry_count, payload_parts, payload_mac, error_class,
                       state, attempts, created_at, last_attempt_at, resolved_at
                  FROM pg_mirror_outbox_v1
                 WHERE state = 'pending'
                 ORDER BY created_at ASC, flush_id ASC
                 LIMIT ?
                """,
                [safe_limit],
            )
        return [_row_to_entry(r) for r in rows]

    def pending_payload_bytes(self) -> int:
        rows = self._exec.query(
            """
            SELECT COALESCE(SUM(LENGTH(CAST(p.payload_text AS BLOB))), 0) AS total_bytes
              FROM pg_mirror_outbox_parts_v1 p
              JOIN pg_mirror_outbox_v1 o ON o.flush_id = p.flush_id
             WHERE o.state = 'pending'
            """,
            [],
        )
        if not rows:
            return 0
        return int(rows[0].get("total_bytes") or 0)

    def count_pending(self) -> int:
        rows = self._exec.query(
            "SELECT COUNT(*) AS cnt FROM pg_mirror_outbox_v1 WHERE state = 'pending'",
            [],
        )
        return int(rows[0].get("cnt") or 0) if rows else 0

    def mark(
        self,
        flush_id: str,
        *,
        state: str | None = None,
        error_class: str | None = None,
        attempts: int | None = None,
        last_attempt_at: str | None = None,
        resolved_at: str | None = None,
        delete_parts: bool = False,
    ) -> bool:
        sets: list[str] = []
        params: list[Any] = []
        if state is not None:
            if state not in VALID_STATES:
                raise ValueError(f"Unsupported outbox state: {state!r}")
            sets.append("state = ?")
            params.append(state)
        if error_class is not None:
            sets.append("error_class = ?")
            params.append(error_class)
        if attempts is not None:
            sets.append("attempts = ?")
            params.append(int(attempts))
        if last_attempt_at is not None:
            sets.append("last_attempt_at = ?")
            params.append(last_attempt_at)
        if resolved_at is not None:
            sets.append("resolved_at = ?")
            params.append(resolved_at)
        updated = False
        if sets:
            params.append(flush_id)
            res = self._exec.execute(
                f"UPDATE pg_mirror_outbox_v1 SET {', '.join(sets)} WHERE flush_id = ?",
                params,
            )
            updated = int((res.get("meta") or {}).get("changes") or 0) > 0
        else:
            updated = self.get(flush_id) is not None
        if delete_parts:
            self.delete_parts(flush_id)
        return updated

    def delete_parts(self, flush_id: str) -> int:
        res = self._exec.execute(
            "DELETE FROM pg_mirror_outbox_parts_v1 WHERE flush_id = ?",
            [flush_id],
        )
        return int((res.get("meta") or {}).get("changes") or 0)

    def purge(
        self,
        now_utc: datetime,
        *,
        header_retention_days: int = OUTBOX_HEADER_RETENTION_DAYS,
        poison_parts_max_days: int = POISON_PARTS_MAX_RETENTION_DAYS,
    ) -> PurgeStats:
        header_cutoff = format_utc_ts(now_utc.astimezone(timezone.utc) - timedelta(days=header_retention_days))
        poison_cutoff = format_utc_ts(now_utc.astimezone(timezone.utc) - timedelta(days=poison_parts_max_days))
        stats = PurgeStats()

        # 1. Parts of applied/reconciled entries + reconciled or >30d poison entries.
        r1 = self._exec.execute(
            """
            DELETE FROM pg_mirror_outbox_parts_v1
             WHERE flush_id IN (
               SELECT flush_id
                 FROM pg_mirror_outbox_v1
                WHERE state IN ('applied', 'reconciled')
                   OR (state = 'poison' AND (resolved_at IS NOT NULL OR created_at <= ?))
             )
            """,
            [poison_cutoff],
        )
        stats.parts_deleted += int((r1.get("meta") or {}).get("changes") or 0)

        # 2. Clean any remaining parts before removing >30d terminal headers.
        r2 = self._exec.execute(
            """
            DELETE FROM pg_mirror_outbox_parts_v1
             WHERE flush_id IN (
               SELECT flush_id
                 FROM pg_mirror_outbox_v1
                WHERE state IN ('applied', 'reconciled', 'poison')
                  AND created_at <= ?
             )
            """,
            [header_cutoff],
        )
        stats.parts_deleted += int((r2.get("meta") or {}).get("changes") or 0)

        # 3. Delete >30d terminal headers.
        r3 = self._exec.execute(
            """
            DELETE FROM pg_mirror_outbox_v1
             WHERE state IN ('applied', 'reconciled', 'poison')
               AND created_at <= ?
            """,
            [header_cutoff],
        )
        stats.headers_deleted += int((r3.get("meta") or {}).get("changes") or 0)
        return stats


def purge_pg_applied_flushes(
    pg_conn: Any,
    now_utc: datetime,
    *,
    retention_days: int = PG_APPLIED_FLUSH_RETENTION_DAYS,
    schema: str = "pg_mirror",
) -> int:
    """Purge PG `pg_mirror.applied_flush_v1` rows older than 45 days (SPEC §3.6 / §10-7)."""
    if not _IDENT_RE.fullmatch(schema):
        raise ValueError("invalid_pg_schema")
    cutoff = now_utc.astimezone(timezone.utc) - timedelta(days=retention_days)
    with pg_conn.cursor() as cur:
        cur.execute(
            f'DELETE FROM "{schema}"."applied_flush_v1" WHERE applied_at <= %s',
            (cutoff,),
        )
        deleted = int(cur.rowcount or 0)
    pg_conn.commit()
    return deleted
