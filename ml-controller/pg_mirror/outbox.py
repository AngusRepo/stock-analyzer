"""Cloud SQL Stage 1 (S1-4, board#788 / #581): OutboxStore interface, ops D1
implementation, in-memory test implementation, and 30/30/45-day retention purge.

SPEC & CR r3 alignments:
  - F1: Default PG control-plane schema is `sv_mirror` (never `pg_mirror`).
  - F2: `sv_mirror.applied_flush_v1.applied_at` is TEXT (`YYYY-MM-DD HH:MM:SS` UTC);
    `purge_pg_applied_flushes` binds UTC TEXT strings matching S1-3 `apply.py`.
  - G10 (§12-11): Python HMAC signing/verification has a SINGLE owner (`pg_mirror.mac`
    from S1-3). `outbox.py` directly imports `pg_mirror.mac` with ZERO local fallback
    (fail-closed if `pg_mirror.mac` is unavailable).
  - F9 / F10: `VALID_STATES` includes `dirty_recorded` and `quarantined_unknown_table`.
  - G7 (§12-8): `list_pending` orders by `(attempts ASC, created_at ASC, flush_id ASC)`
    so fresh 0-attempt items are never starved by retried/backed-off entries.
  - Malformed outbox rows encountered during `list_pending` are returned as quarantined
    records (never crashing an entire catch-up pass).
  - SECURITY_REVIEW S-F: never log SQL text, bound parameters, payloads, DSNs, or keys.
"""
from __future__ import annotations

import json
import logging
import os
import re
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping, Protocol, Sequence

from pg_mirror import mac as pg_mac  # type: ignore[import-not-found]  # G10 (§12-11): single owner, fail-closed

logger = logging.getLogger("pg_mirror.outbox")

# ── SPEC §3.6 capacity & retention constants ──────────────────────────────────
DEFAULT_MIRROR_SCHEMA = "sv_mirror"  # SA 12/21 ruling (F1): PG16 rejects `pg_*` schemas (42939)

MAX_PART_BYTES = 512 * 1024                    # 512 KiB per part
MAX_INVOCATION_PAYLOAD_BYTES = 8 * 1024 * 1024 # 8 MiB per invocation
MAX_GLOBAL_PENDING_PAYLOAD_BYTES = 200 * 1024 * 1024  # 200 MiB global ops-db guard
MAX_KEY_DIRTY_COUNT = 500

OUTBOX_HEADER_RETENTION_DAYS = 30
POISON_PARTS_MAX_RETENTION_DAYS = 30
PG_APPLIED_FLUSH_RETENTION_DAYS = 45

MAX_FLUSH_ID_LENGTH = 256
PG_MIRROR_SIG_VERSION = "v1"

VALID_DOMAINS = frozenset({"learning"})
VALID_KINDS = frozenset({"payload", "table_dirty", "key_dirty"})
VALID_STATES = frozenset({
    "pending",
    "applied",
    "reconciled",
    "poison",
    "dirty_recorded",
    "quarantined_unknown_table",
})
TERMINAL_STATES = frozenset({
    "applied",
    "reconciled",
    "poison",
    "dirty_recorded",
    "quarantined_unknown_table",
})

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_UTC_FMT = "%Y-%m-%d %H:%M:%S"


def format_utc_ts(dt: datetime | None = None) -> str:
    """Format a UTC datetime as 'YYYY-MM-DD HH:MM:SS' matching S1-3 `apply.utc_now_text()`."""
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


def is_valid_flush_id(flush_id: Any) -> bool:
    """Flush ID rule aligned with S1-3 `pg_mirror.mac._validate_flush_id` (F6)."""
    if not isinstance(flush_id, str):
        return False
    if not flush_id or len(flush_id) > MAX_FLUSH_ID_LENGTH:
        return False
    if any(ch in flush_id for ch in ("\n", "\r", "\x00")):
        return False
    return True


def _validate_flush_id(flush_id: str) -> str:
    if not is_valid_flush_id(flush_id):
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


# ── G10 (§12-11): Single-owner MAC delegation to S1-3 `pg_mirror.mac` (ZERO fallback) ─
def normalize_hmac_keys(keys: Sequence[bytes | str | None] | None) -> tuple[bytes, ...]:
    """Normalize key sequence (`bytes` or `str`, stripped) via S1-3 `pg_mirror.mac`."""
    if keys is None:
        return tuple(pg_mac.load_hmac_keys())
    normalized: list[bytes] = []
    for k in keys:
        if k is None:
            continue
        if isinstance(k, bytes):
            raw = k.strip()
        elif isinstance(k, str):
            raw = k.strip().encode("utf-8")
        else:
            continue
        if raw and raw not in normalized:
            normalized.append(raw)
    return tuple(normalized)


def compute_outbox_payload_mac(key: bytes | str, flush_id: str, parts: Sequence[str]) -> str:
    """Delegate outbox `payload_mac` computation strictly to S1-3 `pg_mirror.mac` (G10)."""
    return str(pg_mac.compute_payload_mac(key, flush_id, parts))


def verify_outbox_payload_mac(
    keys: Sequence[bytes | str | None] | None,
    flush_id: str,
    parts: Sequence[str],
    payload_mac: str | None,
) -> tuple[bool, str]:
    """Delegate outbox `payload_mac` verification strictly to S1-3 `pg_mirror.mac` (G10)."""
    active_keys = normalize_hmac_keys(keys)
    return pg_mac.verify_payload_mac(
        flush_id=flush_id,
        parts=parts,
        payload_mac=payload_mac or "",
        keys=active_keys,
    )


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
    malformed_reason: str | None = None

    def __post_init__(self) -> None:
        if self.malformed_reason is not None:
            return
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
        """List pending entries ordered by `attempts ASC, created_at ASC, flush_id ASC`."""

    @abstractmethod
    def list_weekend_reload(
        self,
        *,
        created_before: str | None = None,
        limit: int = 500,
    ) -> list[OutboxEntry]:
        """List unresolved `state='dirty_recorded' AND error_class='needs_weekend_reload'` entries (SPEC §14-2)."""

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
    hmac_key: bytes | str | None = None,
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
        has_key = bool(
            (isinstance(hmac_key, bytes) and hmac_key.strip())
            or (isinstance(hmac_key, str) and hmac_key.strip())
        )
        if not has_key:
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
            assert hmac_key is not None
            payload_mac = compute_outbox_payload_mac(hmac_key, flush_id, parts)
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
            payload_parts=len(parts) if (entry.kind == "payload" and entry.payload_parts == 0) else entry.payload_parts,
            payload_mac=entry.payload_mac,
            error_class=entry.error_class,
            state=entry.state,
            attempts=entry.attempts,
            created_at=entry.created_at,
            last_attempt_at=entry.last_attempt_at,
            resolved_at=entry.resolved_at,
            malformed_reason=entry.malformed_reason,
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
            malformed_reason=entry.malformed_reason,
        )

    def get_parts(self, flush_id: str) -> list[str]:
        return list(self._parts.get(flush_id, []))

    def list_pending(self, limit: int = 100, *, kind: str | None = None) -> list[OutboxEntry]:
        items = [
            e for e in self._headers.values()
            if e.state == "pending" and (kind is None or e.kind == kind)
        ]
        items.sort(key=lambda e: (e.attempts, e.created_at, e.flush_id))
        return [self.get(e.flush_id) for e in items[: max(0, limit)] if self.get(e.flush_id) is not None]

    def list_weekend_reload(
        self,
        *,
        created_before: str | None = None,
        limit: int = 500,
    ) -> list[OutboxEntry]:
        items = [
            e for e in self._headers.values()
            if e.state == "dirty_recorded"
            and e.error_class == "needs_weekend_reload"
            and (created_before is None or e.created_at <= created_before)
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
        elif state == "reconciled" and entry.error_class == "needs_weekend_reload":
            entry.error_class = "reconciled"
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

        for fid, entry in list(self._headers.items()):
            if fid not in self._parts:
                continue
            created_dt = parse_utc_ts(entry.created_at)
            should_delete_parts = False
            if entry.state in ("applied", "reconciled", "dirty_recorded", "quarantined_unknown_table"):
                should_delete_parts = True
            elif entry.state == "poison":
                if entry.resolved_at is not None:
                    should_delete_parts = True
                elif created_dt is not None and created_dt <= poison_cutoff:
                    should_delete_parts = True
            if should_delete_parts:
                stats.parts_deleted += len(self._parts.pop(fid, []))

        for fid, entry in list(self._headers.items()):
            if entry.state not in TERMINAL_STATES:
                continue
            if entry.state == "dirty_recorded" and entry.error_class == "needs_weekend_reload":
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
    # SPEC §8.1 #6 / Card #1044 SA #1: pg_mirror_outbox_v1 stays on OPS D1 permanently,
    # even when `ops` is routed to PostgreSQL (`pg_only`).
    from services.d1_domain_client import d1_mirror_outbox_client
    return d1_mirror_outbox_client()


def _row_to_entry(row: Mapping[str, Any]) -> OutboxEntry:
    """Parse an ops D1 row into OutboxEntry without crashing the batch on malformed rows (F6)."""
    raw_fid = str(row.get("flush_id") or "")
    tables_raw = row.get("tables_json") or "[]"
    try:
        parsed_tables = json.loads(tables_raw) if isinstance(tables_raw, str) else list(tables_raw)
        tables = [str(t) for t in parsed_tables] if isinstance(parsed_tables, list) else []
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

    domain = str(row.get("domain") or "learning")
    kind = str(row.get("kind") or "table_dirty")
    state = str(row.get("state") or "pending")
    malformed_reason: str | None = None
    if not is_valid_flush_id(raw_fid):
        malformed_reason = "invalid_flush_id"
    elif domain not in VALID_DOMAINS:
        malformed_reason = "invalid_domain"
    elif kind not in VALID_KINDS:
        malformed_reason = "invalid_kind"
    elif state not in VALID_STATES:
        malformed_reason = "invalid_state"

    return OutboxEntry(
        flush_id=raw_fid,
        domain=domain,
        source=str(row.get("source") or ""),
        kind=kind,
        tables=tables,
        keys=keys,
        entry_count=int(row.get("entry_count") or 0),
        payload_parts=int(row.get("payload_parts") or 0),
        payload_mac=row.get("payload_mac"),
        error_class=str(row.get("error_class") or ""),
        state=state,
        attempts=int(row.get("attempts") or 0),
        created_at=str(row.get("created_at") or ""),
        last_attempt_at=row.get("last_attempt_at"),
        resolved_at=row.get("resolved_at"),
        malformed_reason=malformed_reason,
    )


class OpsD1OutboxStore(OutboxStore):
    """Stage 1 ops D1 implementation of OutboxStore."""

    def __init__(self, executor: D1ExecutorProtocol | None = None) -> None:
        self._exec = executor if executor is not None else _default_ops_d1_executor()

    def put(self, entry: OutboxEntry, parts: Sequence[str] = ()) -> bool:
        payload_parts_val = (
            len(parts)
            if (entry.kind == "payload" and entry.payload_parts == 0)
            else int(entry.payload_parts)
        )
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
                payload_parts_val,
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
                 ORDER BY attempts ASC, created_at ASC, flush_id ASC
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
                 ORDER BY attempts ASC, created_at ASC, flush_id ASC
                 LIMIT ?
                """,
                [safe_limit],
            )
        return [_row_to_entry(r) for r in rows]

    def list_weekend_reload(
        self,
        *,
        created_before: str | None = None,
        limit: int = 500,
    ) -> list[OutboxEntry]:
        safe_limit = max(1, min(int(limit), 1000))
        if created_before is not None:
            rows = self._exec.query(
                """
                SELECT flush_id, domain, source, kind, tables_json, keys_json,
                       entry_count, payload_parts, payload_mac, error_class,
                       state, attempts, created_at, last_attempt_at, resolved_at
                  FROM pg_mirror_outbox_v1
                 WHERE state = 'dirty_recorded'
                   AND error_class = 'needs_weekend_reload'
                   AND created_at <= ?
                 ORDER BY created_at ASC, flush_id ASC
                 LIMIT ?
                """,
                [created_before, safe_limit],
            )
        else:
            rows = self._exec.query(
                """
                SELECT flush_id, domain, source, kind, tables_json, keys_json,
                       entry_count, payload_parts, payload_mac, error_class,
                       state, attempts, created_at, last_attempt_at, resolved_at
                  FROM pg_mirror_outbox_v1
                 WHERE state = 'dirty_recorded'
                   AND error_class = 'needs_weekend_reload'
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
        elif state == "reconciled":
            sets.append("error_class = CASE WHEN error_class = 'needs_weekend_reload' THEN 'reconciled' ELSE error_class END")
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

        r1 = self._exec.execute(
            """
            DELETE FROM pg_mirror_outbox_parts_v1
             WHERE flush_id IN (
               SELECT flush_id
                 FROM pg_mirror_outbox_v1
                WHERE state IN ('applied', 'reconciled', 'dirty_recorded', 'quarantined_unknown_table')
                   OR (state = 'poison' AND (resolved_at IS NOT NULL OR created_at <= ?))
             )
            """,
            [poison_cutoff],
        )
        stats.parts_deleted += int((r1.get("meta") or {}).get("changes") or 0)

        r2 = self._exec.execute(
            """
            DELETE FROM pg_mirror_outbox_parts_v1
             WHERE flush_id IN (
               SELECT flush_id
                 FROM pg_mirror_outbox_v1
                WHERE state IN ('applied', 'reconciled', 'poison', 'dirty_recorded', 'quarantined_unknown_table')
                  AND NOT (state = 'dirty_recorded' AND error_class = 'needs_weekend_reload')
                  AND created_at <= ?
             )
            """,
            [header_cutoff],
        )
        stats.parts_deleted += int((r2.get("meta") or {}).get("changes") or 0)

        r3 = self._exec.execute(
            """
            DELETE FROM pg_mirror_outbox_v1
             WHERE state IN ('applied', 'reconciled', 'poison', 'dirty_recorded', 'quarantined_unknown_table')
               AND NOT (state = 'dirty_recorded' AND error_class = 'needs_weekend_reload')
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
    schema: str = DEFAULT_MIRROR_SCHEMA,
) -> int:
    """Purge PG `sv_mirror.applied_flush_v1` rows older than 45 days (SPEC §3.6, CR F1/F2).

    `applied_at` in S1-3 `pg_mirror_schema.sql` is TEXT (`YYYY-MM-DD HH:MM:SS` UTC),
    so the bound cutoff MUST be formatted as TEXT (never a Python `datetime` object).
    """
    if not _IDENT_RE.fullmatch(schema):
        raise ValueError("invalid_pg_schema")
    cutoff_text = format_utc_ts(now_utc.astimezone(timezone.utc) - timedelta(days=retention_days))
    with pg_conn.cursor() as cur:
        cur.execute(
            f'DELETE FROM "{schema}"."applied_flush_v1" WHERE applied_at <= %s',
            (cutoff_text,),
        )
        deleted = int(cur.rowcount or 0)
    pg_conn.commit()
    return deleted
