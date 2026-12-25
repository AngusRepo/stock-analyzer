"""Controller-side PostgreSQL shadow-write apply engine and node-runner spool processor.

Single owner: Card #787 (S1-3).

Contracts (SPEC §3.2–§3.6, §3.9b; SECURITY_REVIEW S-F, §10-3):
  - One flush executes inside ONE PostgreSQL transaction with:
      SET LOCAL statement_timeout = '10s'
      SET LOCAL lock_timeout = '2s'
    and records `pg_mirror.applied_flush_v1(flush_id PK, ...)` in the same
    transaction (A4, A5). Duplicate `flush_id` returns `duplicate` without re-running.
  - Zero runtime DDL: `pg_mirror` schema is applied out-of-band by M1-c admin.
  - Translator boundary with S1-1 (`pg_mirror.translate`): lazily resolves
    `pg_mirror.translate` or accepts an injected callable; fails closed to
    `unsupported` if the translator module is unavailable (never executes raw SQL).
  - Rowcount mismatch or `unsupported`/`ddl_seen` enqueues into
    `pg_mirror.reconcile_queue_v1` in the same transaction without aborting.
  - Any PG error rolls back the entire transaction, trips the circuit breaker
    (3 consecutive failures -> 5 min open), and writes a signed outbox record
    (or `table_dirty` fallback) without raising to business callers.
  - Logging strictly emits counts, table names, `flush_id`, `source`, `error_class`,
    and SQLSTATE — NEVER SQL text, parameters, DSNs, or raw PG error messages (S-F).
  - Node-runner parent spool helpers: `mkdtemp` 0700 dir / 0600 file (never inside
    `ATOMIC_CHECKPOINT_DIR`), 256 MiB cap, streaming line reader, last-line
    truncation tolerance -> `table_dirty`, immediate cleanup, and child env
    denylist stripping all `PG_*` / `PG_MIRROR_*` keys.
"""
from __future__ import annotations

import base64
import datetime as dt
import functools
import json
import logging
import math
import os
import re
import shutil
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from pg_mirror import connect as pg_connect
from pg_mirror import mac as pg_mac

logger = logging.getLogger("pg_mirror.apply")

MIRROR_SCHEMA = "sv_mirror"  # PG16 forbids `pg_*` user schema names (SQLSTATE 42939 ReservedName)
OUTBOX_MAX_PART_BYTES = 512 * 1024  # 512 KiB per part (SPEC §3.6)
OUTBOX_MAX_PAYLOAD_BYTES = 8 * 1024 * 1024  # 8 MiB per flush (SPEC §3.6)
SPOOL_MAX_BYTES = 256 * 1024 * 1024  # 256 MiB tmpfs cap (SPEC §3.3)
MAX_RECONCILE_KEYS = 500
MAX_DML_SCOPE_PK_BATCH = 250  # SPEC §15-2 (CR r5 F2): retention/DML PK batch ceiling
VALID_OUTBOX_KINDS = frozenset({"payload", "table_dirty", "key_dirty"})
ROW_IMAGE_ENTRY_TYPE = "row_image"
VALID_ROW_IMAGE_OPS = frozenset({"insert", "update", "delete"})
ROW_IMAGE_MAX_BATCH_BYTES = 2 * 1024 * 1024  # 2 MiB per batch (SPEC 12/25 #7)
_SAFE_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_FORBIDDEN_ROW_IMAGE_PREFIXES = ("pg_", "sqlite_", "_cf_")
_ISO_DATE_LIKE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?)?$")

_LEADING_COMMENT_RE = re.compile(
    r"^(?:\s+|--[^\r\n]*(?:\r?\n|$)|/\*.*?\*/)+",
    re.DOTALL,
)
_TOP_LEVEL_DML_TABLE_RE = re.compile(
    r"^(?:"
    r"INSERT(?:\s+OR\s+(?:IGNORE|REPLACE|ABORT|FAIL|ROLLBACK))?\s+INTO"
    r"|REPLACE\s+INTO"
    r"|UPDATE(?:\s+OR\s+(?:IGNORE|REPLACE|ABORT|FAIL|ROLLBACK))?"
    r"|DELETE\s+FROM"
    r")\s+(?:[\"`\[]?[A-Za-z_][A-Za-z0-9_]*[\"`\]]?\s*\.\s*)?[\"`\[]?([A-Za-z_][A-Za-z0-9_]*)[\"`\]]?",
    re.IGNORECASE,
)
_TOP_LEVEL_DDL_TABLE_RE = re.compile(
    r"^(?:CREATE|ALTER|DROP)\s+(?:TEMP(?:ORARY)?\s+)?(?:TABLE|VIEW|TRIGGER|INDEX)\s+"
    r"(?:IF\s+(?:NOT\s+)?EXISTS\s+)?"
    r"(?:[\"`\[]?[A-Za-z_][A-Za-z0-9_]*[\"`\]]?\s*\.\s*)?[\"`\[]?([A-Za-z_][A-Za-z0-9_]*)[\"`\]]?",
    re.IGNORECASE,
)
_CREATE_TABLE_NAME_RE = re.compile(
    r"\bCREATE\s+TABLE(?:\s+IF\s+NOT\s+EXISTS)?\s+[\"`\[]?([A-Za-z_][A-Za-z0-9_]*)[\"`\]]?",
    re.IGNORECASE,
)
_SQL_TABLE_HINT_DENYLIST = frozenset({
    "set",
    "select",
    "values",
    "where",
    "from",
    "into",
    "do",
    "nothing",
    "conflict",
    "or",
    "on",
    "as",
    "by",
    "table",
    "index",
    "trigger",
    "view",
})
_DDL_VERBS = frozenset({"create", "alter", "drop"})
_DML_VERBS = frozenset({"insert", "update", "delete", "replace"})


@dataclass(frozen=True)
class TranslationResult:
    """Normalized interface between S1-1 (`pg_mirror.translate`) and S1-3 (`apply`)."""

    supported: bool
    statements: tuple[tuple[str, tuple[Any, ...]], ...] = ()
    tables: tuple[str, ...] = ()
    primary_keys: tuple[dict[str, Any], ...] = ()
    reason: str | None = None
    is_ddl: bool = False


@dataclass(frozen=True)
class ApplyResult:
    status: str  # "applied" | "duplicate" | "failed"
    flush_id: str
    error_class: str | None = None
    entry_count: int = 0
    d1_changes: int = 0
    pg_changes: int = 0
    mismatch_count: int = 0
    unsupported_count: int = 0
    reconcile_enqueued: int = 0
    outbox_written: bool | None = None

    def to_http_response(self) -> dict[str, Any]:
        """Minimal HTTP response body per SPEC §3.4 & SECURITY_REVIEW S-A."""
        return {
            "status": self.status,
            "error_class": self.error_class,
        }


class MirrorCircuitBreaker:
    """Process-local circuit breaker (SPEC §3.2 #5: 3 consecutive failures -> 5 min open)."""

    def __init__(
        self,
        *,
        failure_threshold: int = 3,
        cooldown_seconds: float = 300.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._failure_threshold = max(1, int(failure_threshold))
        self._cooldown_seconds = max(0.0, float(cooldown_seconds))
        self._clock = clock
        self._lock = threading.Lock()
        self._consecutive_failures = 0
        self._open_until = 0.0

    def is_open(self) -> bool:
        with self._lock:
            now = self._clock()
            if self._open_until > 0.0 and now < self._open_until:
                return True
            if self._open_until > 0.0 and now >= self._open_until:
                self._open_until = 0.0
                self._consecutive_failures = 0
            return False

    def record_success(self) -> None:
        with self._lock:
            self._consecutive_failures = 0
            self._open_until = 0.0

    def record_failure(self) -> bool:
        with self._lock:
            self._consecutive_failures += 1
            if self._consecutive_failures >= self._failure_threshold:
                self._open_until = self._clock() + self._cooldown_seconds
                return True
            return False

    def reset(self) -> None:
        with self._lock:
            self._consecutive_failures = 0
            self._open_until = 0.0


DEFAULT_CIRCUIT_BREAKER = MirrorCircuitBreaker()


def utc_now_text() -> str:
    """UTC timestamp matching SPEC §3.6 `'YYYY-MM-DD HH:MM:SS'`."""
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def first_effective_sql_token(sql: str) -> str:
    """Return the first SQL keyword after stripping leading whitespace and comments."""
    if not isinstance(sql, str):
        return ""
    stripped = _LEADING_COMMENT_RE.sub("", sql).strip()
    if not stripped:
        return ""
    match = re.match(r"^[A-Za-z_][A-Za-z0-9_]*", stripped)
    return match.group(0).lower() if match else ""


def classify_sql_verb(sql: str) -> tuple[bool, bool]:
    """Return `(is_dml_write, is_ddl)` for SQLite SQL, including `WITH ... INSERT/UPDATE/DELETE`."""
    if not isinstance(sql, str):
        return False, False
    stripped = _LEADING_COMMENT_RE.sub("", sql).strip()
    first = first_effective_sql_token(stripped)
    if first in _DML_VERBS:
        return True, False
    if first in _DDL_VERBS:
        return False, True
    if first != "with":
        return False, False

    # Scan past top-level CTE definitions (depth 0 outside strings/comments) to find main verb.
    depth = 0
    in_single = False
    in_double = False
    i = len(first)
    n = len(stripped)
    while i < n:
        ch = stripped[i]
        if in_single:
            if ch == "'":
                if i + 1 < n and stripped[i + 1] == "'":
                    i += 2
                    continue
                in_single = False
            i += 1
            continue
        if in_double:
            if ch == '"':
                if i + 1 < n and stripped[i + 1] == '"':
                    i += 2
                    continue
                in_double = False
            i += 1
            continue
        if ch == "'":
            in_single = True
            i += 1
            continue
        if ch == '"':
            in_double = True
            i += 1
            continue
        if ch == "-" and i + 1 < n and stripped[i + 1] == "-":
            nl = stripped.find("\n", i + 2)
            i = n if nl < 0 else nl + 1
            continue
        if ch == "/" and i + 1 < n and stripped[i + 1] == "*":
            end = stripped.find("*/", i + 2)
            i = n if end < 0 else end + 2
            continue
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0 and (ch.isalpha() or ch == "_"):
            m = re.match(r"[A-Za-z_][A-Za-z0-9_]*", stripped[i:])
            if m:
                word = m.group(0).lower()
                if word in _DML_VERBS:
                    return True, False
                if word == "select":
                    return False, False
                i += len(word)
                continue
        i += 1
    return False, False


@functools.lru_cache(maxsize=1)
def load_valid_learning_tables() -> frozenset[str]:
    """Load the authoritative lowercase set of learning-domain tables from learning.sql (F8)."""
    here = Path(__file__).resolve()
    candidates = [
        here.parents[2] / "worker" / "domain-schemas" / "learning.sql",
        here.parents[1] / "worker" / "domain-schemas" / "learning.sql",
        Path("/app/worker/domain-schemas/learning.sql"),
    ]
    for path in candidates:
        if path.is_file():
            try:
                text = path.read_text(encoding="utf-8-sig")
                names = {m.group(1).lower() for m in _CREATE_TABLE_NAME_RE.finditer(text)}
                if names:
                    return frozenset(names)
            except Exception:
                continue
    return frozenset()


@functools.lru_cache(maxsize=1)
def _load_learning_table_pks() -> dict[str, tuple[str, ...]]:
    """Load lowercase table -> PK column tuple from learning.sql for F2 DML scope extraction."""
    import sqlite3

    here = Path(__file__).resolve()
    candidates = [
        here.parents[2] / "worker" / "domain-schemas" / "learning.sql",
        here.parents[1] / "worker" / "domain-schemas" / "learning.sql",
        Path("/app/worker/domain-schemas/learning.sql"),
    ]
    for path in candidates:
        if not path.is_file():
            continue
        conn = sqlite3.connect(":memory:")
        try:
            conn.executescript(path.read_text(encoding="utf-8-sig"))
            tables = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
            out: dict[str, tuple[str, ...]] = {}
            for (tname,) in tables:
                info = conn.execute(f'PRAGMA table_info("{tname}")').fetchall()
                pks = tuple(str(r[1]) for r in sorted((r for r in info if int(r[5] or 0) > 0), key=lambda r: int(r[5])))
                out[str(tname).lower()] = pks
            if out:
                return out
        except Exception:
            continue
        finally:
            conn.close()
    return {}


def _is_iso_date_like(value: Any) -> bool:
    return isinstance(value, str) and bool(_ISO_DATE_LIKE_RE.fullmatch(value.strip()))


def _tokenize_sql_for_where(sql: str) -> tuple[str, list[tuple[int, int]]]:
    """Return `(masked_sql, qmark_positions)` where comments/string literals are blanked to spaces
    of equal length and `qmark_positions` lists `(start_pos, param_index)` for every `?` outside strings/comments."""
    n = len(sql)
    masked: list[str] = [" "] * n
    qmarks: list[tuple[int, int]] = []
    i = 0
    param_idx = 0
    while i < n:
        ch = sql[i]
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            nl = sql.find("\n", i + 2)
            i = n if nl < 0 else nl + 1
            continue
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            end = sql.find("*/", i + 2)
            i = n if end < 0 else end + 2
            continue
        if ch == "'":
            i += 1
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "?":
            qmarks.append((i, param_idx))
            param_idx += 1
            masked[i] = "?"
            i += 1
            continue
        masked[i] = ch
        i += 1
    return "".join(masked), qmarks


def _extract_top_level_where_slice(sql: str, masked: str) -> tuple[int, int] | None:
    """Locate the top-level WHERE body `(start, end)` of the main UPDATE/DELETE statement."""
    main_stmt = _advance_to_main_statement(sql)
    if not main_stmt:
        return None
    offset = len(sql) - len(main_stmt)
    n = len(masked)
    depth = 0
    where_start: int | None = None
    i = offset
    while i < n:
        ch = masked[i]
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if ch == ";" and depth == 0:
            if where_start is not None:
                return where_start, i
            return None
        if depth == 0 and (ch.isalpha() or ch == "_"):
            m = re.match(r"[A-Za-z_][A-Za-z0-9_]*", masked[i:])
            if m:
                word = m.group(0).lower()
                if where_start is None and word == "where":
                    where_start = i + len(word)
                elif where_start is not None and word in ("returning", "order", "limit", "group", "having"):
                    return where_start, i
                i += len(word)
                continue
        i += 1
    if where_start is not None:
        return where_start, n
    return None


def _split_top_level_and(segment_masked: str, base_offset: int) -> tuple[list[tuple[int, int]], bool]:
    """Split a WHERE slice on top-level `AND`. Returns `(spans, has_top_level_or)`."""
    spans: list[tuple[int, int]] = []
    n = len(segment_masked)
    depth = 0
    cur_start = 0
    i = 0
    has_or = False
    while i < n:
        ch = segment_masked[i]
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0 and (ch.isalpha() or ch == "_"):
            m = re.match(r"[A-Za-z_][A-Za-z0-9_]*", segment_masked[i:])
            if m:
                word = m.group(0).lower()
                if word == "between":
                    # Consume the paired `AND` inside `col BETWEEN a AND b` without splitting on it.
                    i += len(word)
                    sub_depth = 0
                    while i < n:
                        sc = segment_masked[i]
                        if sc == "(":
                            sub_depth += 1
                            i += 1
                            continue
                        if sc == ")":
                            sub_depth = max(0, sub_depth - 1)
                            i += 1
                            continue
                        if sub_depth == 0 and (sc.isalpha() or sc == "_"):
                            sm = re.match(r"[A-Za-z_][A-Za-z0-9_]*", segment_masked[i:])
                            if sm and sm.group(0).lower() == "and":
                                i += len(sm.group(0))
                                break
                            if sm:
                                i += len(sm.group(0))
                                continue
                        i += 1
                    continue
                if word == "and":
                    spans.append((base_offset + cur_start, base_offset + i))
                    cur_start = i + len(word)
                elif word == "or":
                    has_or = True
                i += len(word)
                continue
        i += 1
    spans.append((base_offset + cur_start, base_offset + n))
    return spans, has_or


def _resolve_sql_value_token(
    raw_token: str,
    abs_token_start: int,
    qmark_map: Mapping[int, int],
    norm_params: Sequence[Any],
) -> tuple[bool, Any]:
    tok = raw_token.strip()
    if tok == "?":
        pidx = qmark_map.get(abs_token_start)
        if pidx is not None and 0 <= pidx < len(norm_params):
            return True, norm_params[pidx]
        return False, None
    if len(tok) >= 2 and tok[0] == "'" and tok[-1] == "'":
        return True, tok[1:-1].replace("''", "'")
    if re.fullmatch(r"-?\d+", tok):
        return True, int(tok)
    if re.fullmatch(r"-?\d+\.\d+", tok):
        return True, float(tok)
    return False, None


def extract_dml_reconcile_scope(
    sql: str,
    norm_params: Sequence[Any],
    table_name: str,
    *,
    table_pks: Sequence[str] | None = None,
) -> tuple[dict[str, Any] | None, str]:
    """Extract precise PK batch (`<= 250`) or bounded date range for unsupported/mismatched UPDATE/DELETE (SPEC §15-2, F2).

    Returns `(scope_dict, target_queue_state)`:
      - Non-UPDATE/DELETE (e.g. INSERT/REPLACE): `(None, "pending")`
      - Retention `json_each(?)` with `<= 250` PKs: `({"op": verb, "pk_batch": [...], ...}, "pending")`
      - WHERE binds exact PK(s) `<= 250`: `({"op": verb, "pk_batch": [...]}, "pending")`
      - WHERE binds bounded date range (`[min_date, max_date]`): `({"op": verb, "date_col": col, "min_date": ..., "max_date": ...}, "pending")`
      - Cannot prove bounded scope (e.g. `date < ?`, `OR`, no PK/date): `({"op": verb, "unbounded": True}, "needs_weekend_reload")`
    """
    main_clause = _advance_to_main_statement(sql)
    verb = first_effective_sql_token(main_clause)
    if verb not in ("update", "delete"):
        return None, "pending"

    pks = tuple(table_pks) if table_pks is not None else _load_learning_table_pks().get(table_name.lower(), ())

    # 1. Retention exact-delete pattern (`WITH expected AS ... json_each(?)`, <= 250 rows with PKs / __cursor_key).
    if "json_each" in sql.lower():
        for val in norm_params:
            if not isinstance(val, str):
                continue
            stripped = val.strip()
            if not stripped.startswith("["):
                continue
            try:
                arr = json.loads(stripped)
            except (TypeError, ValueError):
                continue
            if not isinstance(arr, list) or not arr:
                continue
            if len(arr) > MAX_DML_SCOPE_PK_BATCH:
                return {"op": verb, "unbounded": True, "reason": "pk_batch_exceeded_250"}, "needs_weekend_reload"
            if all(isinstance(item, dict) for item in arr):
                pk_batch: list[dict[str, Any]] = []
                archive_dates: list[str] = []
                valid_all = True
                for item in arr:
                    ad = item.get("__archive_date")
                    if _is_iso_date_like(ad):
                        archive_dates.append(str(ad).strip())
                    if pks and all(c in item and item[c] is not None for c in pks):
                        pk_batch.append({c: item[c] for c in pks})
                    elif "__cursor_key" in item and item["__cursor_key"] is not None:
                        if len(pks) == 1 and pks[0] in ("id", "legacy_rowid"):
                            pk_batch.append({pks[0]: item["__cursor_key"]})
                        else:
                            pk_batch.append({"_rowid_": item["__cursor_key"]})
                    else:
                        valid_all = False
                        break
                if valid_all and pk_batch:
                    scope: dict[str, Any] = {"op": verb, "pk_batch": pk_batch}
                    if archive_dates:
                        scope["min_date"] = min(archive_dates)
                        scope["max_date"] = max(archive_dates)
                    return scope, "pending"

    # 2. Top-level WHERE clause extraction.
    masked, qmarks = _tokenize_sql_for_where(sql)
    qmark_map = {pos: pidx for pos, pidx in qmarks}
    where_slice = _extract_top_level_where_slice(sql, masked)
    if where_slice is None:
        return {"op": verb, "unbounded": True}, "needs_weekend_reload"

    w_start, w_end = where_slice
    conjuncts, has_or = _split_top_level_and(masked[w_start:w_end], w_start)
    if has_or:
        return {"op": verb, "unbounded": True}, "needs_weekend_reload"

    eq_vals: dict[str, Any] = {}
    in_vals: dict[str, list[Any]] = {}
    date_lowers: dict[str, list[str]] = {}
    date_uppers: dict[str, list[str]] = {}

    col_prefix = r"(?:[\"`\[]?[A-Za-z_][A-Za-z0-9_]*[\"`\]]?\s*\.\s*)?[\"`\[]?([A-Za-z_][A-Za-z0-9_]*)[\"`\]]?"
    val_pat = r"(\?|'(?:''|[^'])*'|-?\d+(?:\.\d+)?)"
    cmp_re = re.compile(rf"^\s*{col_prefix}\s*(=|>=|<=|>|<)\s*{val_pat}\s*$", re.IGNORECASE)
    between_re = re.compile(rf"^\s*{col_prefix}\s+BETWEEN\s+{val_pat}\s+AND\s+{val_pat}\s*$", re.IGNORECASE)
    in_re = re.compile(rf"^\s*{col_prefix}\s+IN\s*\(([^()]+)\)\s*$", re.IGNORECASE)

    for c_start, c_end in conjuncts:
        raw_conj = sql[c_start:c_end]
        m_cmp = cmp_re.match(raw_conj)
        if m_cmp:
            col = m_cmp.group(1)
            op = m_cmp.group(2)
            v_ok, v_val = _resolve_sql_value_token(m_cmp.group(3), c_start + m_cmp.start(3), qmark_map, norm_params)
            if not v_ok:
                continue
            if op == "=":
                eq_vals[col] = v_val
                if _is_iso_date_like(v_val):
                    s = str(v_val).strip()
                    date_lowers.setdefault(col, []).append(s)
                    date_uppers.setdefault(col, []).append(s)
            elif op in (">=", ">") and _is_iso_date_like(v_val):
                date_lowers.setdefault(col, []).append(str(v_val).strip())
            elif op in ("<=", "<") and _is_iso_date_like(v_val):
                date_uppers.setdefault(col, []).append(str(v_val).strip())
            continue

        m_btw = between_re.match(raw_conj)
        if m_btw:
            col = m_btw.group(1)
            ok1, v1 = _resolve_sql_value_token(m_btw.group(2), c_start + m_btw.start(2), qmark_map, norm_params)
            ok2, v2 = _resolve_sql_value_token(m_btw.group(3), c_start + m_btw.start(3), qmark_map, norm_params)
            if ok1 and ok2 and _is_iso_date_like(v1) and _is_iso_date_like(v2):
                s1, s2 = str(v1).strip(), str(v2).strip()
                date_lowers.setdefault(col, []).append(min(s1, s2))
                date_uppers.setdefault(col, []).append(max(s1, s2))
            continue

        m_in = in_re.match(raw_conj)
        if m_in:
            col = m_in.group(1)
            inner_start = c_start + m_in.start(2)
            inner_raw = m_in.group(2)
            items: list[Any] = []
            ok_all = True
            for part_m in re.finditer(r"[^,]+", inner_raw):
                part_text = part_m.group(0)
                lead_ws = len(part_text) - len(part_text.lstrip())
                v_ok, v_val = _resolve_sql_value_token(
                    part_text.strip(),
                    inner_start + part_m.start() + lead_ws,
                    qmark_map,
                    norm_params,
                )
                if not v_ok:
                    ok_all = False
                    break
                items.append(v_val)
            if ok_all and items:
                if len(items) <= MAX_DML_SCOPE_PK_BATCH:
                    in_vals[col] = items
                if all(_is_iso_date_like(x) for x in items):
                    ds = [str(x).strip() for x in items]
                    date_lowers.setdefault(col, []).append(min(ds))
                    date_uppers.setdefault(col, []).append(max(ds))
            continue

    # 2a. Check exact PK binding (equality or single-column IN <= 250).
    if pks:
        if all(c in eq_vals and eq_vals[c] is not None for c in pks):
            return {"op": verb, "pk_batch": [{c: eq_vals[c] for c in pks}]}, "pending"
        if len(pks) == 1 and pks[0] in in_vals:
            return {"op": verb, "pk_batch": [{pks[0]: v} for v in in_vals[pks[0]] if v is not None]}, "pending"

    # 2b. Check bounded date/timestamp range (BOTH min_date and max_date required!).
    for col, lowers in date_lowers.items():
        uppers = date_uppers.get(col)
        if lowers and uppers:
            min_d = max(lowers)
            max_d = min(uppers)
            if min_d <= max_d:
                return {"op": verb, "date_col": col, "min_date": min_d, "max_date": max_d}, "pending"

    return {"op": verb, "unbounded": True}, "needs_weekend_reload"


def _advance_to_main_statement(sql: str) -> str:
    """Return SQL sliced at the top-level DML/DDL statement verb (skipping leading comments & WITH CTEs)."""
    stripped = _LEADING_COMMENT_RE.sub("", sql).lstrip()
    if not stripped:
        return ""
    first_m = re.match(r"^[A-Za-z]+", stripped)
    if not first_m:
        return ""
    first_kw = first_m.group(0).lower()
    if first_kw != "with":
        return stripped

    # Scan past top-level WITH [RECURSIVE] CTE bodies (depth 0 keywords only).
    n = len(stripped)
    i = first_m.end()
    depth = 0
    while i < n:
        ch = stripped[i]
        if ch == "-" and i + 1 < n and stripped[i + 1] == "-":
            nl = stripped.find("\n", i + 2)
            i = n if nl == -1 else nl + 1
            continue
        if ch == "/" and i + 1 < n and stripped[i + 1] == "*":
            end = stripped.find("*/", i + 2)
            i = n if end == -1 else end + 2
            continue
        if ch in ("'", '"', "`"):
            quote = ch
            i += 1
            while i < n:
                if stripped[i] == quote:
                    if i + 1 < n and stripped[i + 1] == quote:
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0 and (ch.isalpha() or ch == "_"):
            m = re.match(r"[A-Za-z_][A-Za-z0-9_]*", stripped[i:])
            if m:
                word = m.group(0).lower()
                if word in _DML_VERBS or word in _DDL_VERBS:
                    return stripped[i:]
                if word == "select":
                    return ""
                i += len(word)
                continue
        i += 1
    return ""


def extract_table_hints(
    sql: str,
    *,
    valid_tables: frozenset[str] | None = None,
) -> tuple[str, ...]:
    """Extract ONLY the top-level DML/DDL target table name intersected with valid learning tables (F8).

    Never scans into `ON CONFLICT ... DO UPDATE SET ...` or `SELECT ... FROM ...` subqueries.
    """
    if not isinstance(sql, str):
        return ()
    main_clause = _advance_to_main_statement(sql)
    if not main_clause:
        return ()
    match = _TOP_LEVEL_DML_TABLE_RE.match(main_clause) or _TOP_LEVEL_DDL_TABLE_RE.match(main_clause)
    if not match:
        return ()
    name = match.group(1)
    if not name or name.lower() in _SQL_TABLE_HINT_DENYLIST:
        return ()
    allowed = load_valid_learning_tables() if valid_tables is None else valid_tables
    if allowed and name.lower() not in allowed:
        return ()
    return (name,)


def normalize_param(value: Any) -> Any:
    """Normalize JSON-transported SQLite bind parameters for psycopg 3."""
    if value is None or isinstance(value, (str, int, bytes)):
        if isinstance(value, bool):
            return 1 if value else 0
        return value
    if isinstance(value, float):
        if math.isnan(value):
            return None
        return value
    if isinstance(value, dict):
        tag = value.get("__pg_mirror_type__") or value.get("$type")
        if tag == "bigint" and "value" in value:
            return int(str(value["value"]))
        if tag == "float" and "value" in value:
            raw = str(value["value"])
            if raw == "Infinity":
                return float("inf")
            if raw == "-Infinity":
                return float("-inf")
            if raw == "NaN":
                return None
            return float(raw)
        if tag in ("bytes", "blob", "uint8array") and "base64" in value:
            return base64.b64decode(str(value["base64"]))
    return value


def classify_pg_error(exc: BaseException) -> str:
    """Map driver/PG exceptions to safe error_class without ever exposing raw messages."""
    if isinstance(exc, pg_connect.PgMirrorConnectError):
        return exc.error_class
    sqlstate = getattr(exc, "sqlstate", None)
    if isinstance(sqlstate, str) and len(sqlstate) == 5:
        if sqlstate in {"57014", "55P03"}:
            return "timeout"
        return f"pg_{sqlstate}"
    if isinstance(exc, TimeoutError):
        return "timeout"
    exc_name = type(exc).__name__.lower()
    if "operationalerror" in exc_name or "connection" in exc_name or isinstance(exc, OSError):
        return "connect"
    return "pg_error"


def _extract_statement_pair(item: Any) -> tuple[str, tuple[Any, ...]]:
    """Extract `(sql, tuple(params))` from S1-1 `TranslatedStatement` or a 2-tuple."""
    if hasattr(item, "sql") and hasattr(item, "params"):
        return str(item.sql), tuple(item.params or ())
    if isinstance(item, (tuple, list)) and len(item) == 2:
        return str(item[0]), tuple(item[1] or ())
    raise TypeError(f"Unsupported translated statement shape: {type(item).__name__}")


def _coerce_translation_result(raw: Any, sql: str) -> TranslationResult:
    """Adapt S1-1 `pg_mirror.translate.TranslationResult` (status='ok'|'unsupported',
    statements=tuple[TranslatedStatement, ...], table, tables, reason) cleanly."""
    if isinstance(raw, TranslationResult):
        return raw
    if isinstance(raw, dict):
        if "status" in raw:
            supported = raw.get("status") == "ok"
        else:
            supported = bool(raw.get("supported", raw.get("ok", False)))
        is_ddl = bool(raw.get("is_ddl", False))
        reason = raw.get("reason") or raw.get("error_class")
        # F7 / #749 Suggestion 2: prefer `table` (sole write target) so pure-read source tables
        # in `tables` are never mis-attributed into `sv_mirror.reconcile_queue_v1`.
        target_tbl = raw.get("table")
        if isinstance(target_tbl, str) and target_tbl.strip():
            tables_raw: Any = (target_tbl.strip(),)
        else:
            tables_raw = raw.get("tables")
        tables = tuple(str(t) for t in (tables_raw or extract_table_hints(sql)))
        pks = tuple(raw.get("primary_keys") or ())
        stmts_raw = raw.get("statements") or ()
        stmts = tuple(_extract_statement_pair(item) for item in stmts_raw)
        return TranslationResult(
            supported=supported and bool(stmts),
            statements=stmts,
            tables=tables,
            primary_keys=pks,
            reason=str(reason) if reason else None,
            is_ddl=is_ddl,
        )
    # S1-1 `pg_mirror.translate.TranslationResult`: status ('ok'|'unsupported'),
    # statements (tuple[TranslatedStatement]), table, tables, reason.
    status_attr = getattr(raw, "status", None)
    if status_attr is not None:
        supported = status_attr == "ok"
        # F10 contract: require `.table` directly on S1-1 TranslationResult objects so
        # any upstream rename fails loudly instead of silently falling back.
        target_attr = raw.table
    else:
        supported = bool(getattr(raw, "supported", False))
        target_attr = getattr(raw, "table", None)
    is_ddl = bool(getattr(raw, "is_ddl", False))
    reason = getattr(raw, "reason", None)
    if isinstance(target_attr, str) and target_attr.strip():
        tables_attr: Any = (target_attr.strip(),)
    else:
        tables_attr = getattr(raw, "tables", None)
    tables = tuple(str(t) for t in (tables_attr or extract_table_hints(sql)))
    pks = tuple(getattr(raw, "primary_keys", None) or ())
    stmts_raw = getattr(raw, "statements", None) or ()
    stmts = tuple(_extract_statement_pair(item) for item in stmts_raw)
    return TranslationResult(
        supported=supported and bool(stmts),
        statements=stmts,
        tables=tables,
        primary_keys=pks,
        reason=str(reason) if reason else None,
        is_ddl=is_ddl,
    )


def _default_translate(sql: str, params: list[Any], *, d1_meta: dict[str, Any] | None = None) -> TranslationResult:
    """Single-statement bridge to S1-1 `pg_mirror.translate.translate_dml` (F1)."""
    from pg_mirror.translate import translate_dml  # type: ignore[import-not-found]

    res = translate_dml(sql, params, d1_meta=d1_meta or {})
    return _coerce_translation_result(res, sql)


def _default_translate_flush_entries(entries: Sequence[Mapping[str, Any]]) -> list[TranslationResult]:
    """Direct group bridge to S1-1 `pg_mirror.translate.translate_flush_entries` (F7).

    Passes the ordered flush entries as a single group so `#749` propagates
    `d1_meta.prev_changes` across consecutive statements (e.g. retention exact-delete
    followed by a receipt statement using SQLite `changes()`). Never guesses via
    `getattr` and never silently downgrades missing `pg_mirror.translate` — ImportError
    propagates loudly.
    """
    from pg_mirror.translate import translate_flush_entries  # type: ignore[import-not-found]

    raw_results = translate_flush_entries(entries)
    if len(raw_results) != len(entries):
        raise RuntimeError(f"translate_flush_entries_length_mismatch:{len(raw_results)}!={len(entries)}")
    return [
        _coerce_translation_result(raw, str(entry.get("sql", "")))
        for raw, entry in zip(raw_results, entries)
    ]


def _open_raw_cursor(conn: Any) -> Any:
    """Open a psycopg.RawCursor for `$1..$n` translated DML statements (F2).

    Control-plane SQL (`sv_mirror.applied_flush_v1`, `sv_mirror.reconcile_queue_v1`)
    stays on the standard `%s` cursor so placeholder formats never collide.
    """
    raw_factory = getattr(conn, "raw_cursor", None)
    if callable(raw_factory):
        return raw_factory()
    try:
        import psycopg  # type: ignore[import-not-found]
    except ImportError:
        psycopg = None
    if psycopg is not None and isinstance(conn, psycopg.Connection):
        return psycopg.RawCursor(conn)
    return conn.cursor()


# Fallback process table lists aligned with S1-0 `scripts/cloudsql/learning_writer_inventory.json`.
SCREENER_NODE_TABLES: tuple[str, ...] = (
    "canonical_selection_label_rejections_v4",
    "canonical_selection_label_runs_v4",
    "canonical_selection_labels_v4",
    "dataset_snapshots",
    "learning_retention_releases_v1",
    "price_horizon_label_rejections_v1",
    "price_horizon_label_rejections_v2",
    "price_horizon_labels_v1",
    "price_horizon_labels_v2",
    "selection_evidence_staging_runs_v1",
    "selection_reference_snapshots_staging_v1",
    "selection_reference_snapshots_v1",
    "strategy_adaptive_policy_history_v2",
    "strategy_candidate_contexts",
    "strategy_decision_log",
    "strategy_evidence_metric_snapshot_rows_v2",
    "strategy_evidence_metric_snapshot_runs_v2",
    "strategy_evidence_metrics_v1",
    "strategy_evidence_owner_calibration_artifacts_v1",
    "strategy_evidence_owner_calibration_head_v1",
    "strategy_evidence_owner_calibration_runs_v1",
    "strategy_evidence_rebuild_runs_v5",
    "strategy_label_matrix_runs_v4",
    "strategy_label_matrix_staging_v4",
    "strategy_label_matrix_v4",
    "strategy_learning_daily_stats",
    "strategy_learning_head",
    "strategy_marginal_edge_dates_v4",
    "strategy_marginal_edge_head_v4",
    "strategy_marginal_edge_runs_v4",
    "strategy_marginal_edge_v4",
    "strategy_policy_state",
    "strategy_production_policy_history_v1",
    "strategy_redundancy_artifacts_v1",
    "strategy_replacement_cutover_guards_v5",
    "strategy_replacement_decisions_v5",
    "strategy_reward_ledger",
    "strategy_route_backfill_eligibility_v1",
    "strategy_route_calibration_head_v1",
    "strategy_route_calibration_runs_v1",
    "strategy_spec_registry",
)

S12_NODE_TABLES: tuple[str, ...] = (
    "canonical_selection_label_rejections_v4",
    "canonical_selection_label_runs_v4",
    "canonical_selection_labels_v4",
    "dataset_snapshots",
    "price_horizon_label_rejections_v1",
    "price_horizon_label_rejections_v2",
    "price_horizon_labels_v1",
    "price_horizon_labels_v2",
    "s12_structure_snapshots",
    "s12_tw_calibration_artifacts",
    "s12_tw_calibration_runs",
    "selection_evidence_staging_runs_v1",
    "selection_reference_snapshots_staging_v1",
    "selection_reference_snapshots_v1",
    "strategy_label_matrix_runs_v4",
    "strategy_label_matrix_staging_v4",
    "strategy_label_matrix_v4",
)


def load_process_tables(
    process_key: str,
    *,
    fallback: Sequence[str] = (),
    inventory_path: Path | None = None,
) -> tuple[str, ...]:
    """Load deduplicated learning table names for `process_key` from S1-0 inventory if present."""
    candidates: list[Path] = []
    if inventory_path is not None:
        candidates.append(inventory_path)
    else:
        here = Path(__file__).resolve()
        candidates.extend(
            [
                here.parents[2] / "scripts" / "cloudsql" / "learning_writer_inventory.json",
                here.parents[1] / "scripts" / "cloudsql" / "learning_writer_inventory.json",
                Path("/app/scripts/cloudsql/learning_writer_inventory.json"),
            ]
        )
    for cand in candidates:
        if not cand.is_file():
            continue
        try:
            doc = json.loads(cand.read_text(encoding="utf-8"))
            entry = (doc.get("process_table_lists") or {}).get(process_key)
            if isinstance(entry, dict):
                tables = entry.get("tables")
                if isinstance(tables, list):
                    dedup = tuple(sorted({str(t).strip() for t in tables if str(t).strip()}))
                    if dedup:
                        return dedup
        except Exception:
            break
    return tuple(sorted({str(t).strip() for t in fallback if str(t).strip()}))


def resolve_real_learning_tables(
    preferred: Sequence[str] = (),
    *,
    touched: Sequence[str] = (),
    fallback_all: bool = True,
) -> tuple[str, ...]:
    """Resolve concrete, non-sentinel learning table names for outbox `table_dirty` markers (F11).

    Never emits synthetic placeholders like `__all_learning__` or `__unknown_learning__`, which
    would be quarantined by S1-4 catch-up (`quarantined_unknown_table`). If `preferred` and
    `touched` yield zero real table names and `fallback_all=True`, expands to the real learning
    schema table list from `worker/domain-schemas/learning.sql`; if even that catalog is absent,
    returns `()` so callers fail closed instead of emitting an unknown sentinel.
    """
    ordered: list[str] = []
    for seq in (preferred, touched):
        for raw in seq:
            name = str(raw or "").strip()
            if not name or name.startswith("__"):
                continue
            if name not in ordered:
                ordered.append(name)
    if ordered:
        return tuple(ordered)
    if fallback_all:
        valid = load_valid_learning_tables()
        if valid:
            return tuple(sorted(valid))
    return ()


def _split_utf8_parts(text: str, max_bytes: int = OUTBOX_MAX_PART_BYTES) -> list[str]:
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return [text]
    parts: list[str] = []
    start = 0
    n = len(encoded)
    while start < n:
        end = min(n, start + max_bytes)
        while end > start and (encoded[end - 1] & 0xC0) == 0x80 and end < n and (encoded[end] & 0xC0) == 0x80:
            end -= 1
        while end > start:
            try:
                parts.append(encoded[start:end].decode("utf-8"))
                break
            except UnicodeDecodeError:
                end -= 1
        else:
            raise ValueError("Unable to split UTF-8 payload")
        start = end
    return parts


def _ops_d1_post(
    sql: str,
    params: list[Any],
    *,
    env: Mapping[str, str] | None = None,
    timeout: float = 15.0,
    max_attempts: int | None = 1,
) -> None:
    """Write directly to ops D1 without recursing into the learning hook.

    SPEC Appendix 12/23 #4 (S1): marker/outbox writes attempt AT MOST ONCE and are
    bounded to <= 15s so a failing D1/ops API never adds retry minutes to caller paths.
    """
    source = os.environ if env is None else env
    ops_db_id = (source.get("CF_D1_OPS_DB_ID") or "").strip()
    if not ops_db_id:
        raise RuntimeError("ops_d1_db_id_missing")
    from services import d1_client

    raw_post = getattr(d1_client._post, "__wrapped__", d1_client._post)
    effective_timeout = max(0.1, min(float(timeout), 15.0))
    if max_attempts is not None:
        try:
            raw_post(
                {"sql": sql, "params": params},
                timeout=effective_timeout,
                database_id=ops_db_id,
                max_attempts=max(1, int(max_attempts)),
            )
            return
        except TypeError:
            # Test stub `_post` without `max_attempts` parameter.
            pass
    raw_post({"sql": sql, "params": params}, timeout=effective_timeout, database_id=ops_db_id)


def write_outbox_entry(
    *,
    flush_id: str,
    source: str,
    kind: str,
    tables: Sequence[str],
    entry_count: int,
    error_class: str,
    payload: dict[str, Any] | None = None,
    keys: Sequence[dict[str, Any]] | None = None,
    env: Mapping[str, str] | None = None,
    d1_post: Callable[[str, list[Any]], Any] | None = None,
    timeout: float | None = None,
    max_attempts: int | None = None,
) -> bool:
    """Persist an outbox record to ops D1 per SPEC §3.6 (with `payload_mac` for payloads).

    Returns True on success, False if ops D1 write fails (logs safe counter only).
    """
    if kind not in VALID_OUTBOX_KINDS:
        kind = "table_dirty"
    dedup_tables = sorted({str(t) for t in tables if str(t).strip()})
    if not dedup_tables:
        dedup_tables = ["__unknown_learning__"]

    effective_kind = kind
    parts: list[str] = []
    payload_mac: str | None = None

    if effective_kind == "payload":
        if payload is None:
            effective_kind = "table_dirty"
        else:
            signing_key = pg_mac.get_signing_key(env)
            if not signing_key:
                # Never write an unsigned payload that catch-up would reject as poison.
                effective_kind = "table_dirty"
            else:
                serialized = json.dumps(payload, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
                if len(serialized.encode("utf-8")) > OUTBOX_MAX_PAYLOAD_BYTES:
                    effective_kind = "table_dirty"
                else:
                    parts = _split_utf8_parts(serialized, OUTBOX_MAX_PART_BYTES)
                    payload_mac = pg_mac.compute_payload_mac(signing_key, flush_id, parts)

    keys_json: str | None = None
    if effective_kind == "key_dirty" and keys:
        keys_json = json.dumps(list(keys)[:MAX_RECONCILE_KEYS], separators=(",", ":"), ensure_ascii=False)

    created_at = utc_now_text()
    tables_json = json.dumps(dedup_tables, separators=(",", ":"), ensure_ascii=False)
    if d1_post is not None:
        poster = d1_post
    elif timeout is not None or max_attempts is not None:
        post_kwargs: dict[str, Any] = {"env": env}
        if timeout is not None:
            post_kwargs["timeout"] = timeout
        if max_attempts is not None:
            post_kwargs["max_attempts"] = max_attempts
        poster = lambda s, p: _ops_d1_post(s, p, **post_kwargs)  # noqa: E731
    else:
        poster = lambda s, p: _ops_d1_post(s, p, env=env)  # noqa: E731

    try:
        poster(
            (
                "INSERT OR IGNORE INTO pg_mirror_outbox_v1 "
                "(flush_id, domain, source, kind, tables_json, keys_json, entry_count, "
                "payload_parts, payload_mac, error_class, state, attempts, created_at) "
                "VALUES (?, 'learning', ?, ?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?)"
            ),
            [
                flush_id,
                source,
                effective_kind,
                tables_json,
                keys_json,
                max(0, int(entry_count)),
                len(parts),
                payload_mac,
                error_class,
                created_at,
            ],
        )
        for idx, part_text in enumerate(parts):
            poster(
                (
                    "INSERT OR IGNORE INTO pg_mirror_outbox_parts_v1 "
                    "(flush_id, part_no, payload_text) VALUES (?, ?, ?)"
                ),
                [flush_id, idx, part_text],
            )
        return True
    except Exception:
        logger.error(
            "[pg_mirror] outbox_write_failed flush_id=%s source=%s kind=%s error_class=%s tables=%s",
            flush_id,
            source,
            effective_kind,
            error_class,
            dedup_tables,
        )
        return False


def mark_outbox_state(
    flush_id: str,
    *,
    state: str = "applied",
    env: Mapping[str, str] | None = None,
    d1_post: Callable[[str, list[Any]], Any] | None = None,
) -> bool:
    """Update an existing outbox marker state (e.g. W3 `inflight` -> `applied` | `dirty_recorded`)."""
    if state not in {"applied", "dirty_recorded", "reconciled", "poison"}:
        raise ValueError(f"Unsupported outbox terminal state: {state}")
    poster = d1_post if d1_post is not None else (lambda s, p: _ops_d1_post(s, p, env=env))
    try:
        poster(
            "UPDATE pg_mirror_outbox_v1 SET state = ?, resolved_at = ? WHERE flush_id = ? AND state = 'pending'",
            [state, utc_now_text(), flush_id],
        )
        return True
    except Exception:
        logger.error("[pg_mirror] outbox_mark_failed flush_id=%s target_state=%s", flush_id, state)
        return False


def _is_safe_row_image_ident(value: Any, *, allow_system_prefix: bool = False) -> bool:
    if not isinstance(value, str) or not _SAFE_SQL_IDENT_RE.fullmatch(value):
        return False
    if not allow_system_prefix and value.lower().startswith(_FORBIDDEN_ROW_IMAGE_PREFIXES):
        return False
    return True


def _validate_row_image_entry(item: Mapping[str, Any]) -> tuple[bool, str | None]:
    op = item.get("op")
    if not isinstance(op, str) or op not in VALID_ROW_IMAGE_OPS:
        return False, "invalid_payload"
    table = item.get("table")
    if not _is_safe_row_image_ident(table):
        return False, "invalid_payload"
    pk = item.get("pk")
    if not isinstance(pk, list) or not pk or len(pk) > 32:
        return False, "invalid_payload"
    if not all(_is_safe_row_image_ident(c, allow_system_prefix=True) for c in pk) or len(set(pk)) != len(pk):
        return False, "invalid_payload"
    columns = item.get("columns")
    if not isinstance(columns, list) or len(columns) > 256:
        return False, "invalid_payload"
    if not all(_is_safe_row_image_ident(c, allow_system_prefix=True) for c in columns) or len(set(columns)) != len(columns):
        return False, "invalid_payload"
    if op == "delete" and columns:
        return False, "invalid_payload"
    if op in ("insert", "update") and not columns:
        return False, "invalid_payload"
    conflict_keys = item.get("conflict_keys")
    if conflict_keys is not None:
        if op != "insert":
            return False, "invalid_payload"
        if not isinstance(conflict_keys, list) or not conflict_keys or len(conflict_keys) > 32:
            return False, "invalid_payload"
        if not all(_is_safe_row_image_ident(c, allow_system_prefix=True) for c in conflict_keys) or len(set(conflict_keys)) != len(conflict_keys):
            return False, "invalid_payload"
    rows = item.get("rows")
    if not isinstance(rows, list):
        return False, "invalid_payload"
    for row in rows:
        if not isinstance(row, dict):
            return False, "invalid_payload"
    meta = item.get("d1_meta")
    if meta is not None and not isinstance(meta, dict):
        return False, "invalid_payload"
    return True, None


def _validate_flush_payload(payload: Any) -> tuple[bool, str | None]:
    if not isinstance(payload, dict):
        return False, "invalid_payload"
    flush_id = payload.get("flush_id")
    if not isinstance(flush_id, str) or not flush_id.strip() or len(flush_id) > 256:
        return False, "invalid_payload"
    source = payload.get("source")
    if not isinstance(source, str) or not source.strip() or len(source) > 128:
        return False, "invalid_payload"
    entries = payload.get("entries")
    if not isinstance(entries, list):
        return False, "invalid_payload"
    for item in entries:
        if not isinstance(item, dict):
            return False, "invalid_payload"
        entry_type = item.get("type")
        if entry_type == ROW_IMAGE_ENTRY_TYPE:
            ok_ri, err_ri = _validate_row_image_entry(item)
            if not ok_ri:
                return False, err_ri
            continue
        if entry_type is not None and entry_type != "sql":
            return False, "invalid_payload"
        if not isinstance(item.get("sql"), str) or not item["sql"].strip():
            return False, "invalid_payload"
        params = item.get("params", [])
        if params is not None and not isinstance(params, list):
            return False, "invalid_payload"
        meta = item.get("d1_meta")
        if meta is not None and not isinstance(meta, dict):
            return False, "invalid_payload"
    return True, None


def _collect_payload_tables(entries: Sequence[dict[str, Any]]) -> list[str]:
    tables: list[str] = []
    for entry in entries:
        if entry.get("type") == ROW_IMAGE_ENTRY_TYPE:
            tbl = str(entry.get("table") or "").strip()
            if tbl and _is_safe_row_image_ident(tbl) and tbl not in tables:
                tables.append(tbl)
            continue
        for t in extract_table_hints(entry.get("sql", "")):
            if t not in tables:
                tables.append(t)
    return tables


ROW_IMAGE_PG_SQL_BATCH_ROWS = 1000
_PG_UNNEST_ARRAY_TYPES: dict[str, str] = {
    "TEXT": "text[]",
    "BIGINT": "bigint[]",
    "INTEGER": "integer[]",
    "DOUBLE PRECISION": "double precision[]",
    "REAL": "double precision[]",
    "BOOLEAN": "boolean[]",
    "BYTEA": "bytea[]",
}


def _pg_unnest_array_type(pg_type: str) -> str:
    return _PG_UNNEST_ARRAY_TYPES.get(str(pg_type).upper(), "text[]")


@functools.lru_cache(maxsize=1)
def _load_row_image_table_catalog() -> dict[
    str,
    tuple[tuple[str, ...], frozenset[str], dict[str, str], frozenset[tuple[str, ...]]],
]:
    """Authoritative learning table -> `(pk_columns, allowed_columns, col_pg_types, allowed_conflict_key_sets)`."""
    from pg_mirror.translate import default_learning_schema  # type: ignore[import-not-found]

    schema = default_learning_schema()
    catalog: dict[
        str,
        tuple[tuple[str, ...], frozenset[str], dict[str, str], frozenset[tuple[str, ...]]],
    ] = {}
    for tname, tschema in schema.tables.items():
        cols = tuple(c.name for c in tschema.columns)
        pg_types = {c.name: str(c.pg_type).upper() for c in tschema.columns}
        pk_cols = tuple(tschema.pk_columns)
        conflict_sets: set[tuple[str, ...]] = set()
        if pk_cols:
            conflict_sets.add(pk_cols)
        for uc in getattr(tschema, "unique_constraints", ()) or ():
            if not getattr(uc, "is_partial", False) and getattr(uc, "columns", None):
                conflict_sets.add(tuple(uc.columns))
        catalog[tname.lower()] = (pk_cols, frozenset(cols), pg_types, frozenset(conflict_sets))
    return catalog


def _coerce_row_image_value(value: Any, pg_type: str) -> Any:
    norm = normalize_param(value)
    if norm is None:
        return None
    t = str(pg_type).upper()
    if t in ("BIGINT", "INTEGER"):
        if isinstance(norm, bool):
            return int(norm)
        if isinstance(norm, int):
            return norm
        if isinstance(norm, float) and math.isfinite(norm) and norm.is_integer():
            return int(norm)
        if isinstance(norm, str):
            try:
                return int(norm)
            except ValueError:
                pass
    elif t in ("DOUBLE PRECISION", "REAL"):
        if isinstance(norm, bool):
            return float(int(norm))
        if isinstance(norm, (int, float)):
            return float(norm)
        if isinstance(norm, str):
            try:
                return float(norm)
            except ValueError:
                pass
    elif t == "TEXT":
        if not isinstance(norm, str):
            return str(norm)
    return norm


def _dedupe_rows_keep_last(
    rows: Sequence[Mapping[str, Any]],
    key_cols: tuple[str, ...],
    pg_types: Mapping[str, str],
) -> list[Mapping[str, Any]]:
    """Keep the last row for each unique key so multi-row UNNEST SQL preserves last-write-wins semantics."""
    last_idx: dict[tuple[Any, ...], int] = {}
    keys: list[tuple[Any, ...]] = []
    for idx, row in enumerate(rows):
        k = tuple(_coerce_row_image_value(row[c], pg_types.get(c, "TEXT")) for c in key_cols)
        keys.append(k)
        last_idx[k] = idx
    return [row for idx, row in enumerate(rows) if last_idx[keys[idx]] == idx]


def _apply_row_image_entry(
    cur: Any,
    entry: Mapping[str, Any],
    *,
    applied_at: str,
    flush_id: str,
    source: str,
    target_schema: str = "learning",
) -> tuple[int, int, int, int]:
    """Apply one `type='row_image'` entry directly to PG inside the active transaction.

    Uses multi-row `UNNEST` batched SQL (up to `ROW_IMAGE_PG_SQL_BATCH_ROWS` rows per round-trip,
    CR r1 F3) so 21,000-row flushes complete in milliseconds even over Cloud Run <-> Cloud SQL RTT.
    Supports optional non-PK UNIQUE `conflict_keys` on `op='insert'` (CR r1 F2).
    """
    op = str(entry["op"])
    table_raw = str(entry["table"]).strip()
    table_key = table_raw.lower()
    pk_cols = tuple(str(c) for c in entry["pk"])
    cols = tuple(str(c) for c in entry["columns"])
    raw_conflict_keys = entry.get("conflict_keys")
    conflict_keys: tuple[str, ...] | None = (
        tuple(str(c) for c in raw_conflict_keys) if raw_conflict_keys is not None else None
    )
    rows = entry["rows"]
    d1_meta = entry.get("d1_meta") or {}
    d1_entry_changes = d1_meta.get("changes")

    catalog = _load_row_image_table_catalog()
    meta = catalog.get(table_key)
    if meta is None:
        logger.warning(
            "[pg_mirror] row_image_rejected flush_id=%s source=%s table=%s reason=table_not_whitelisted",
            flush_id,
            source,
            table_raw,
        )
        cur.execute(
            (
                f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                "(table_name, key_json, reason, enqueued_at, state) "
                "VALUES (%s, NULL, %s, %s, 'pending')"
            ),
            (table_raw, "row_image_table_not_whitelisted", applied_at),
        )
        return 0, 0, 1, 1

    schema_pks, allowed_cols, pg_types, allowed_conflict_sets = meta
    conflict_valid = (
        conflict_keys is None
        or (
            op == "insert"
            and conflict_keys in allowed_conflict_sets
            and all(c in allowed_cols for c in conflict_keys)
        )
    )
    if not schema_pks or pk_cols != schema_pks or any(c not in allowed_cols for c in cols) or not conflict_valid:
        logger.warning(
            "[pg_mirror] row_image_rejected flush_id=%s source=%s table=%s reason=schema_mismatch",
            flush_id,
            source,
            table_key,
        )
        cur.execute(
            (
                f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                "(table_name, key_json, reason, enqueued_at, state) "
                "VALUES (%s, NULL, %s, %s, 'pending')"
            ),
            (table_key, "row_image_schema_mismatch", applied_at),
        )
        return 0, 0, 1, 1

    if not rows:
        if isinstance(d1_entry_changes, int) and not isinstance(d1_entry_changes, bool) and d1_entry_changes > 0:
            logger.warning(
                "[pg_mirror] row_image_empty_rows_mismatch flush_id=%s source=%s table=%s d1_changes=%d",
                flush_id,
                source,
                table_key,
                d1_entry_changes,
            )
            cur.execute(
                (
                    f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                    "(table_name, key_json, reason, enqueued_at, state) "
                    "VALUES (%s, NULL, 'rowcount_mismatch', %s, 'pending')"
                ),
                (table_key, applied_at),
            )
            return 0, 1, 0, 1
        return 0, 0, 0, 0

    safe_target_schema = target_schema if _SAFE_SQL_IDENT_RE.fullmatch(target_schema) else "learning"
    quoted_table = f'"{safe_target_schema}"."{table_key}"'
    pk_set = set(pk_cols)
    pg_changes = 0
    mismatch_delta = 0
    reconcile_enqueued = 0

    if op == "insert":
        conflict_cols = conflict_keys or pk_cols
        conflict_set = set(conflict_cols)
        insert_cols = tuple(dict.fromkeys([*pk_cols, *conflict_cols, *cols]))
        update_cols = tuple(c for c in insert_cols if c not in conflict_set)
        for row in rows:
            if any(c not in row for c in insert_cols):
                logger.warning(
                    "[pg_mirror] row_image_missing_column flush_id=%s source=%s table=%s op=insert",
                    flush_id,
                    source,
                    table_key,
                )
                cur.execute(
                    (
                        f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                        "(table_name, key_json, reason, enqueued_at, state) "
                        "VALUES (%s, NULL, 'row_image_missing_column', %s, 'pending')"
                    ),
                    (table_key, applied_at),
                )
                return pg_changes, 1, 1, reconcile_enqueued + 1
        cols_sql = ", ".join(f'"{c}"' for c in insert_cols)
        unnest_sql = ", ".join(
            f"%s::{_pg_unnest_array_type(pg_types.get(c, 'TEXT'))}" for c in insert_cols
        )
        conflict_sql = ", ".join(f'"{k}"' for k in conflict_cols)
        if update_cols:
            set_sql = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in update_cols)
            stmt_sql = (
                f"INSERT INTO {quoted_table} ({cols_sql}) "
                f"SELECT {cols_sql} FROM unnest({unnest_sql}) AS __v({cols_sql}) "
                f"ON CONFLICT ({conflict_sql}) DO UPDATE SET {set_sql}"
            )
        else:
            stmt_sql = (
                f"INSERT INTO {quoted_table} ({cols_sql}) "
                f"SELECT {cols_sql} FROM unnest({unnest_sql}) AS __v({cols_sql}) "
                f"ON CONFLICT ({conflict_sql}) DO NOTHING"
            )
        for offset in range(0, len(rows), ROW_IMAGE_PG_SQL_BATCH_ROWS):
            chunk = _dedupe_rows_keep_last(
                rows[offset : offset + ROW_IMAGE_PG_SQL_BATCH_ROWS],
                conflict_cols,
                pg_types,
            )
            col_arrays = [
                [_coerce_row_image_value(r[c], pg_types.get(c, "TEXT")) for r in chunk]
                for c in insert_cols
            ]
            cur.execute(stmt_sql, col_arrays)
            rc = cur.rowcount if isinstance(cur.rowcount, int) and cur.rowcount >= 0 else 0
            pg_changes += rc
    elif op == "update":
        set_cols = tuple(c for c in cols if c not in pk_set)
        if not set_cols:
            logger.warning(
                "[pg_mirror] row_image_rejected flush_id=%s source=%s table=%s reason=update_no_set_columns",
                flush_id,
                source,
                table_key,
            )
            cur.execute(
                (
                    f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                    "(table_name, key_json, reason, enqueued_at, state) "
                    "VALUES (%s, NULL, 'row_image_no_set_columns', %s, 'pending')"
                ),
                (table_key, applied_at),
            )
            return 0, 0, 1, 1
        for row in rows:
            if any(c not in row for c in (*set_cols, *pk_cols)):
                logger.warning(
                    "[pg_mirror] row_image_missing_column flush_id=%s source=%s table=%s op=update",
                    flush_id,
                    source,
                    table_key,
                )
                cur.execute(
                    (
                        f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                        "(table_name, key_json, reason, enqueued_at, state) "
                        "VALUES (%s, NULL, 'row_image_missing_column', %s, 'pending')"
                    ),
                    (table_key, applied_at),
                )
                return pg_changes, 1, 1, reconcile_enqueued + 1
        pk_aliases = tuple(f"__pk_{i}" for i in range(len(pk_cols)))
        set_aliases = tuple(f"__set_{i}" for i in range(len(set_cols)))
        unnest_sql = ", ".join(
            [f"%s::{_pg_unnest_array_type(pg_types.get(k, 'TEXT'))}" for k in pk_cols]
            + [f"%s::{_pg_unnest_array_type(pg_types.get(c, 'TEXT'))}" for c in set_cols]
        )
        all_aliases_sql = ", ".join((*pk_aliases, *set_aliases))
        set_sql = ", ".join(f'"{c}" = __in.{alias}' for c, alias in zip(set_cols, set_aliases))
        where_sql = " AND ".join(f'__t."{k}" = __in.{alias}' for k, alias in zip(pk_cols, pk_aliases))
        ret_sql = ", ".join(f'__t."{k}" AS {alias}' for k, alias in zip(pk_cols, pk_aliases))
        sel_missing_sql = ", ".join(f"__in.{alias}" for alias in pk_aliases)
        not_exists_sql = " AND ".join(f"__upd.{alias} = __in.{alias}" for alias in pk_aliases)
        stmt_sql = (
            f"WITH __in AS ("
            f"SELECT {all_aliases_sql} FROM unnest({unnest_sql}) AS __v({all_aliases_sql})"
            f"), __upd AS ("
            f"UPDATE {quoted_table} AS __t SET {set_sql} FROM __in WHERE {where_sql} RETURNING {ret_sql}"
            f") "
            f"SELECT {sel_missing_sql} FROM __in "
            f"WHERE NOT EXISTS (SELECT 1 FROM __upd WHERE {not_exists_sql})"
        )
        missing_pks: list[dict[str, Any]] = []
        for offset in range(0, len(rows), ROW_IMAGE_PG_SQL_BATCH_ROWS):
            chunk = _dedupe_rows_keep_last(
                rows[offset : offset + ROW_IMAGE_PG_SQL_BATCH_ROWS],
                pk_cols,
                pg_types,
            )
            col_arrays = [
                [_coerce_row_image_value(r[k], pg_types.get(k, "TEXT")) for r in chunk]
                for k in pk_cols
            ] + [
                [_coerce_row_image_value(r[c], pg_types.get(c, "TEXT")) for r in chunk]
                for c in set_cols
            ]
            cur.execute(stmt_sql, col_arrays)
            missing_rows = cur.fetchall()
            pg_changes += max(0, len(chunk) - len(missing_rows))
            for mrow in missing_rows:
                missing_pks.append({k: v for k, v in zip(pk_cols, mrow)})
        if missing_pks:
            mismatch_delta = 1
            logger.warning(
                "[pg_mirror] row_image_update_missing flush_id=%s source=%s table=%s missing_count=%d",
                flush_id,
                source,
                table_key,
                len(missing_pks),
            )
            for pk_dict in missing_pks[:MAX_RECONCILE_KEYS]:
                cur.execute(
                    (
                        f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                        "(table_name, key_json, reason, enqueued_at, state) "
                        "VALUES (%s, %s, 'row_image_update_missing', %s, 'pending')"
                    ),
                    (table_key, json.dumps(pk_dict, separators=(",", ":"), ensure_ascii=False), applied_at),
                )
                reconcile_enqueued += 1
            if len(missing_pks) > MAX_RECONCILE_KEYS:
                cur.execute(
                    (
                        f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                        "(table_name, key_json, reason, enqueued_at, state) "
                        "VALUES (%s, NULL, 'row_image_update_missing_overflow', %s, 'pending')"
                    ),
                    (table_key, applied_at),
                )
                reconcile_enqueued += 1
    else:  # delete
        for row in rows:
            if any(k not in row for k in pk_cols):
                logger.warning(
                    "[pg_mirror] row_image_missing_column flush_id=%s source=%s table=%s op=delete",
                    flush_id,
                    source,
                    table_key,
                )
                cur.execute(
                    (
                        f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                        "(table_name, key_json, reason, enqueued_at, state) "
                        "VALUES (%s, NULL, 'row_image_missing_column', %s, 'pending')"
                    ),
                    (table_key, applied_at),
                )
                return pg_changes, 1, 1, reconcile_enqueued + 1
        pk_aliases = tuple(f"__pk_{i}" for i in range(len(pk_cols)))
        unnest_sql = ", ".join(
            f"%s::{_pg_unnest_array_type(pg_types.get(k, 'TEXT'))}" for k in pk_cols
        )
        pk_aliases_sql = ", ".join(pk_aliases)
        where_sql = " AND ".join(f'__t."{k}" = __in.{alias}' for k, alias in zip(pk_cols, pk_aliases))
        ret_sql = ", ".join(f'__t."{k}" AS {alias}' for k, alias in zip(pk_cols, pk_aliases))
        sel_missing_sql = ", ".join(f"__in.{alias}" for alias in pk_aliases)
        not_exists_sql = " AND ".join(f"__del.{alias} = __in.{alias}" for alias in pk_aliases)
        stmt_sql = (
            f"WITH __in AS ("
            f"SELECT {pk_aliases_sql} FROM unnest({unnest_sql}) AS __v({pk_aliases_sql})"
            f"), __del AS ("
            f"DELETE FROM {quoted_table} AS __t USING __in WHERE {where_sql} RETURNING {ret_sql}"
            f") "
            f"SELECT {sel_missing_sql} FROM __in "
            f"WHERE NOT EXISTS (SELECT 1 FROM __del WHERE {not_exists_sql})"
        )
        missing_delete_pks: list[dict[str, Any]] = []
        for offset in range(0, len(rows), ROW_IMAGE_PG_SQL_BATCH_ROWS):
            chunk = _dedupe_rows_keep_last(
                rows[offset : offset + ROW_IMAGE_PG_SQL_BATCH_ROWS],
                pk_cols,
                pg_types,
            )
            col_arrays = [
                [_coerce_row_image_value(r[k], pg_types.get(k, "TEXT")) for r in chunk]
                for k in pk_cols
            ]
            cur.execute(stmt_sql, col_arrays)
            missing_rows = cur.fetchall()
            pg_changes += max(0, len(chunk) - len(missing_rows))
            for mrow in missing_rows:
                missing_delete_pks.append({k: v for k, v in zip(pk_cols, mrow)})
        if missing_delete_pks or (
            isinstance(d1_entry_changes, int)
            and not isinstance(d1_entry_changes, bool)
            and pg_changes != d1_entry_changes
        ):
            mismatch_delta = 1
            logger.warning(
                "[pg_mirror] row_image_delete_mismatch flush_id=%s source=%s table=%s missing_count=%d pg_changes=%d",
                flush_id,
                source,
                table_key,
                len(missing_delete_pks),
                pg_changes,
            )
            for pk_dict in missing_delete_pks[:MAX_RECONCILE_KEYS]:
                cur.execute(
                    (
                        f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                        "(table_name, key_json, reason, enqueued_at, state) "
                        "VALUES (%s, %s, 'rowcount_mismatch', %s, 'pending')"
                    ),
                    (table_key, json.dumps(pk_dict, separators=(",", ":"), ensure_ascii=False), applied_at),
                )
                reconcile_enqueued += 1
            if not missing_delete_pks or len(missing_delete_pks) > MAX_RECONCILE_KEYS:
                cur.execute(
                    (
                        f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                        "(table_name, key_json, reason, enqueued_at, state) "
                        "VALUES (%s, NULL, 'rowcount_mismatch', %s, 'pending')"
                    ),
                    (table_key, applied_at),
                )
                reconcile_enqueued += 1

    if (
        mismatch_delta == 0
        and isinstance(d1_entry_changes, int)
        and not isinstance(d1_entry_changes, bool)
        and pg_changes != d1_entry_changes
    ):
        mismatch_delta = 1
        cur.execute(
            (
                f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                "(table_name, key_json, reason, enqueued_at, state) "
                "VALUES (%s, NULL, 'rowcount_mismatch', %s, 'pending')"
            ),
            (table_key, applied_at),
        )
        reconcile_enqueued += 1

    return pg_changes, mismatch_delta, 0, reconcile_enqueued


def apply_flush(
    payload: dict[str, Any],
    *,
    conn_factory: Callable[[], Any] | None = None,
    translator: Callable[..., Any] | None = None,
    entries_translator: Callable[[Sequence[Mapping[str, Any]]], Sequence[Any]] | None = None,
    outbox_writer: Callable[..., bool] | None = None,
    breaker: MirrorCircuitBreaker | None = None,
    write_outbox_on_failure: bool = True,
    env: Mapping[str, str] | None = None,
) -> ApplyResult:
    """Apply a single flush batch to PostgreSQL inside one atomic transaction.

    Guarantees:
      - Never raises mirror errors to business callers; returns ApplyResult.
      - Never logs SQL text, bind parameters, DSNs, or raw PG error messages (S-F).
    """
    ok, err = _validate_flush_payload(payload)
    if not ok:
        fid = str(payload.get("flush_id", "")) if isinstance(payload, dict) else ""
        logger.warning("[pg_mirror] apply_rejected flush_id=%s error_class=%s", fid[:64], err)
        return ApplyResult(status="failed", flush_id=fid, error_class=err or "invalid_payload")

    flush_id = payload["flush_id"].strip()
    source = payload["source"].strip()
    entries = sorted(
        payload["entries"],
        key=lambda item: int(item.get("seq", 0)) if isinstance(item.get("seq"), int) else 0,
    )
    entry_count = len(entries)
    touched_tables = _collect_payload_tables(entries)
    active_breaker = DEFAULT_CIRCUIT_BREAKER if breaker is None else breaker
    writer = outbox_writer if outbox_writer is not None else (lambda **kw: write_outbox_entry(env=env, **kw))

    if active_breaker.is_open():
        logger.warning(
            "[pg_mirror] apply_skipped_breaker_open flush_id=%s source=%s entry_count=%d tables=%s",
            flush_id,
            source,
            entry_count,
            touched_tables,
        )
        outbox_ok: bool | None = None
        if write_outbox_on_failure:
            outbox_ok = bool(
                writer(
                    flush_id=flush_id,
                    source=source,
                    kind="table_dirty",
                    tables=touched_tables,
                    entry_count=entry_count,
                    error_class="breaker_open",
                    payload=None,
                )
            )
        return ApplyResult(
            status="failed",
            flush_id=flush_id,
            error_class="breaker_open",
            entry_count=entry_count,
            outbox_written=outbox_ok,
        )

    connector = conn_factory if conn_factory is not None else (lambda: pg_connect.connect(env=env))

    conn: Any = None
    try:
        conn = connector()
        d1_changes_total = 0
        pg_changes_total = 0
        mismatch_count = 0
        unsupported_count = 0
        reconcile_enqueued = 0
        applied_at = utc_now_text()

        with conn.cursor() as cur, _open_raw_cursor(conn) as raw_cur:
            cur.execute("SET LOCAL statement_timeout = '10s'")
            cur.execute("SET LOCAL lock_timeout = '2s'")

            # Idempotency guard in the SAME transaction (handles concurrent retries cleanly).
            cur.execute(
                (
                    f"INSERT INTO {MIRROR_SCHEMA}.applied_flush_v1 "
                    "(flush_id, source, entry_count, d1_changes, pg_changes, mismatch_count, applied_at) "
                    "VALUES (%s, %s, %s, 0, 0, 0, %s) "
                    "ON CONFLICT (flush_id) DO NOTHING RETURNING flush_id"
                ),
                (flush_id, source, entry_count, applied_at),
            )
            inserted = cur.fetchone()
            if not inserted:
                conn.rollback()
                active_breaker.record_success()
                logger.info(
                    "[pg_mirror] apply_duplicate flush_id=%s source=%s entry_count=%d",
                    flush_id,
                    source,
                    entry_count,
                )
                return ApplyResult(
                    status="duplicate",
                    flush_id=flush_id,
                    error_class=None,
                    entry_count=entry_count,
                )

            # F7: Pre-normalize DML entries and translate as a single ordered flush group via
            # `#749` `translate_flush_entries(entries)` so `d1_meta.prev_changes` propagates
            # across statements in the same flush (e.g. exact retention DELETE + receipt).
            prepared_dml_indices: list[int] = []
            prepared_dml_entries: list[dict[str, Any]] = []
            ddl_flags: list[bool] = []
            row_image_flags: list[bool] = []
            norm_params_list: list[list[Any]] = []
            for idx, entry in enumerate(entries):
                if entry.get("type") == ROW_IMAGE_ENTRY_TYPE:
                    row_image_flags.append(True)
                    ddl_flags.append(False)
                    norm_params_list.append([])
                    continue
                row_image_flags.append(False)
                sql = entry["sql"]
                norm_params = [normalize_param(v) for v in (entry.get("params") or [])]
                norm_params_list.append(norm_params)
                _, is_ddl = classify_sql_verb(sql)
                ddl_flags.append(is_ddl)
                if not is_ddl:
                    prepared_dml_indices.append(idx)
                    prepared_dml_entries.append(
                        {
                            "seq": entry.get("seq", idx + 1),
                            "group": entry.get("group"),
                            "sql": sql,
                            "params": norm_params,
                            "d1_meta": dict(entry.get("d1_meta") or {}),
                        }
                    )

            translated_by_idx: dict[int, TranslationResult] = {}
            if prepared_dml_entries:
                if entries_translator is not None:
                    raw_batch = entries_translator(prepared_dml_entries)
                    if len(raw_batch) != len(prepared_dml_entries):
                        raise RuntimeError(
                            f"entries_translator_length_mismatch:{len(raw_batch)}!={len(prepared_dml_entries)}"
                        )
                    batch_results = [
                        _coerce_translation_result(raw, item["sql"])
                        for raw, item in zip(raw_batch, prepared_dml_entries)
                    ]
                elif translator is None:
                    batch_results = _default_translate_flush_entries(prepared_dml_entries)
                else:
                    batch_results = []
                    for item in prepared_dml_entries:
                        try:
                            raw_one = translator(item["sql"], item["params"], d1_meta=item["d1_meta"])
                        except TypeError:
                            raw_one = translator(item["sql"], item["params"], item["d1_meta"])
                        batch_results.append(_coerce_translation_result(raw_one, item["sql"]))
                for idx, tr in zip(prepared_dml_indices, batch_results):
                    translated_by_idx[idx] = tr

            for idx, entry in enumerate(entries):
                d1_meta = entry.get("d1_meta") or {}
                d1_entry_changes = d1_meta.get("changes")
                if isinstance(d1_entry_changes, int) and not isinstance(d1_entry_changes, bool):
                    d1_changes_total += max(0, d1_entry_changes)

                if row_image_flags[idx]:
                    ri_pg_changes, ri_mismatch, ri_unsupported, ri_reconcile = _apply_row_image_entry(
                        cur,
                        entry,
                        applied_at=applied_at,
                        flush_id=flush_id,
                        source=source,
                    )
                    pg_changes_total += ri_pg_changes
                    mismatch_count += ri_mismatch
                    unsupported_count += ri_unsupported
                    reconcile_enqueued += ri_reconcile
                    continue

                sql = entry["sql"]

                if ddl_flags[idx]:
                    unsupported_count += 1
                    tables_for_entry = extract_table_hints(sql) or ("__ddl_learning__",)
                    for tbl in tables_for_entry:
                        cur.execute(
                            (
                                f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                                "(table_name, key_json, reason, enqueued_at, state) "
                                "VALUES (%s, NULL, %s, %s, 'pending')"
                            ),
                            (tbl, "ddl_seen", applied_at),
                        )
                        reconcile_enqueued += 1
                    continue

                translated = translated_by_idx[idx]
                if translated.is_ddl or not translated.supported:
                    unsupported_count += 1
                    reason = "ddl_seen" if translated.is_ddl else (translated.reason or "translate_unsupported")
                    tables_for_entry = translated.tables or extract_table_hints(sql) or ("__unknown_learning__",)
                    for tbl in tables_for_entry:
                        scope_obj, target_state = (
                            (None, "pending")
                            if translated.is_ddl
                            else extract_dml_reconcile_scope(sql, norm_params_list[idx], tbl)
                        )
                        scope_json = (
                            json.dumps(scope_obj, separators=(",", ":"), ensure_ascii=False)
                            if scope_obj is not None
                            else None
                        )
                        cur.execute(
                            (
                                f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                                "(table_name, key_json, reason, enqueued_at, state) "
                                "VALUES (%s, %s, %s, %s, %s)"
                            ),
                            (tbl, scope_json, reason[:64], applied_at, target_state),
                        )
                        reconcile_enqueued += 1
                    continue

                entry_pg_changes = 0
                for stmt_sql, stmt_params in translated.statements:
                    # F2: Translated DML uses native PG `$1..$n` placeholders via psycopg.RawCursor.
                    raw_cur.execute(stmt_sql, list(stmt_params))
                    rc = raw_cur.rowcount if isinstance(raw_cur.rowcount, int) and raw_cur.rowcount >= 0 else 0
                    # For multi-statement translations (e.g. OR REPLACE -> DELETE + INSERT),
                    # the final DML statement's rowcount represents the inserted/affected rows.
                    entry_pg_changes = rc
                pg_changes_total += entry_pg_changes

                if (
                    isinstance(d1_entry_changes, int)
                    and not isinstance(d1_entry_changes, bool)
                    and entry_pg_changes != d1_entry_changes
                ):
                    mismatch_count += 1
                    tables_for_entry = translated.tables or extract_table_hints(sql) or ("__unknown_learning__",)
                    if translated.primary_keys:
                        for pk_item in translated.primary_keys[:MAX_RECONCILE_KEYS]:
                            tbl = str(pk_item.get("table") or tables_for_entry[0])
                            key_json = json.dumps(
                                pk_item.get("pk", pk_item),
                                separators=(",", ":"),
                                ensure_ascii=False,
                            )
                            cur.execute(
                                (
                                    f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                                    "(table_name, key_json, reason, enqueued_at, state) "
                                    "VALUES (%s, %s, 'rowcount_mismatch', %s, 'pending')"
                                ),
                                (tbl, key_json, applied_at),
                            )
                            reconcile_enqueued += 1
                    else:
                        for tbl in tables_for_entry:
                            scope_obj, target_state = extract_dml_reconcile_scope(sql, norm_params_list[idx], tbl)
                            scope_json = (
                                json.dumps(scope_obj, separators=(",", ":"), ensure_ascii=False)
                                if scope_obj is not None
                                else None
                            )
                            cur.execute(
                                (
                                    f"INSERT INTO {MIRROR_SCHEMA}.reconcile_queue_v1 "
                                    "(table_name, key_json, reason, enqueued_at, state) "
                                    "VALUES (%s, %s, 'rowcount_mismatch', %s, %s)"
                                ),
                                (tbl, scope_json, applied_at, target_state),
                            )
                            reconcile_enqueued += 1

            cur.execute(
                (
                    f"UPDATE {MIRROR_SCHEMA}.applied_flush_v1 "
                    "SET d1_changes = %s, pg_changes = %s, mismatch_count = %s "
                    "WHERE flush_id = %s"
                ),
                (d1_changes_total, pg_changes_total, mismatch_count, flush_id),
            )

        conn.commit()
        active_breaker.record_success()
        logger.info(
            "[pg_mirror] apply_ok flush_id=%s source=%s entry_count=%d d1_changes=%d pg_changes=%d "
            "mismatch_count=%d unsupported_count=%d reconcile_enqueued=%d",
            flush_id,
            source,
            entry_count,
            d1_changes_total,
            pg_changes_total,
            mismatch_count,
            unsupported_count,
            reconcile_enqueued,
        )
        return ApplyResult(
            status="applied",
            flush_id=flush_id,
            error_class=None,
            entry_count=entry_count,
            d1_changes=d1_changes_total,
            pg_changes=pg_changes_total,
            mismatch_count=mismatch_count,
            unsupported_count=unsupported_count,
            reconcile_enqueued=reconcile_enqueued,
        )
    except ImportError:
        # F1: Missing `pg_mirror.translate` must fail loudly instead of silently downgrading.
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass
        raise
    except Exception as exc:
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass
        error_class = classify_pg_error(exc)
        tripped = active_breaker.record_failure()
        logger.error(
            "[pg_mirror] apply_failed flush_id=%s source=%s entry_count=%d error_class=%s "
            "breaker_tripped=%s tables=%s",
            flush_id,
            source,
            entry_count,
            error_class,
            tripped,
            touched_tables,
        )
        outbox_ok = None
        if write_outbox_on_failure:
            outbox_ok = bool(
                writer(
                    flush_id=flush_id,
                    source=source,
                    kind="payload",
                    tables=touched_tables,
                    entry_count=entry_count,
                    error_class=error_class,
                    payload={"flush_id": flush_id, "source": source, "entries": entries},
                )
            )
        return ApplyResult(
            status="failed",
            flush_id=flush_id,
            error_class=error_class,
            entry_count=entry_count,
            outbox_written=outbox_ok,
        )
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


# ── Node-runner parent spool helpers (SPEC §3.3, SECURITY_REVIEW §10-3) ──────

def strip_pg_env(base_env: Mapping[str, str]) -> dict[str, str]:
    """Return a copy of `base_env` with ALL `PG_*` and `PG_MIRROR_*` keys removed."""
    return {
        key: value
        for key, value in base_env.items()
        if not key.startswith("PG_")
    }


def _is_under_dir(path: Path, forbidden_root: str) -> bool:
    root_raw = (forbidden_root or "").strip()
    if not root_raw:
        return False
    try:
        path.resolve().relative_to(Path(root_raw).resolve())
        return True
    except (ValueError, OSError):
        return False


def create_spool_file(*, env: Mapping[str, str] | None = None) -> tuple[Path, Path]:
    """Create a 0700 mkdtemp directory and 0600 spool file outside ATOMIC_CHECKPOINT_DIR."""
    source = os.environ if env is None else env
    checkpoint_dir = (source.get("ATOMIC_CHECKPOINT_DIR") or "").strip()

    base_tmp = Path(tempfile.gettempdir())
    if checkpoint_dir and _is_under_dir(base_tmp, checkpoint_dir):
        base_tmp = Path("/tmp")

    spool_dir = Path(tempfile.mkdtemp(prefix="pg_mirror_spool_", dir=str(base_tmp)))
    os.chmod(spool_dir, 0o700)
    if checkpoint_dir and _is_under_dir(spool_dir, checkpoint_dir):
        shutil.rmtree(spool_dir, ignore_errors=True)
        raise RuntimeError("spool_dir_inside_atomic_checkpoint_dir")

    spool_path = spool_dir / "events.jsonl"
    fd = os.open(str(spool_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)
    os.chmod(spool_path, 0o600)
    return spool_dir, spool_path


def cleanup_spool(spool_dir: Path | None, spool_path: Path | None = None) -> None:
    """Remove spool file and its temporary directory immediately after processing."""
    if spool_path is not None:
        try:
            spool_path.unlink(missing_ok=True)
        except OSError:
            pass
    if spool_dir is not None:
        shutil.rmtree(spool_dir, ignore_errors=True)


def prepare_node_child_env(
    base_env: Mapping[str, str],
    *,
    spool_path: Path | None = None,
) -> dict[str, str]:
    """Build node-runner child env: strip all PG_* / PG_MIRROR_* keys, optionally add PG_MIRROR_SPOOL."""
    child_env = strip_pg_env(base_env)
    if spool_path is not None:
        child_env["PG_MIRROR_SPOOL"] = str(spool_path)
    return child_env


def apply_spool_file(
    spool_path: Path,
    *,
    source: str,
    job_tables: Sequence[str] = (),
    inflight_flush_id: str | None = None,
    conn_factory: Callable[[], Any] | None = None,
    translator: Callable[..., Any] | None = None,
    outbox_writer: Callable[..., bool] | None = None,
    outbox_marker: Callable[..., bool] | None = None,
    breaker: MirrorCircuitBreaker | None = None,
    max_bytes: int = SPOOL_MAX_BYTES,
    cleanup: bool = True,
    spool_dir: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Stream-read a node-runner JSONL spool file, apply flushes, tolerate truncation, and clean up.

    Never raises to the parent job; any truncation/overflow/corruption degrades cleanly
    to an ops outbox `table_dirty` marker.
    """
    writer = outbox_writer if outbox_writer is not None else (lambda **kw: write_outbox_entry(env=env, **kw))
    marker = outbox_marker if outbox_marker is not None else (lambda fid, **kw: mark_outbox_state(fid, env=env, **kw))

    stats: dict[str, Any] = {
        "source": source,
        "applied_flushes": 0,
        "duplicate_flushes": 0,
        "failed_flushes": 0,
        "outbox_failures": 0,
        "truncated": False,
        "overflow": False,
        "bytes_read": 0,
        "inflight_resolved": False,
    }
    observed_inflight_id = inflight_flush_id
    accumulated_tables: list[str] = list(dict.fromkeys(str(t) for t in job_tables if str(t).strip()))
    all_durably_handled = True

    try:
        if not spool_path.is_file():
            return stats

        with spool_path.open("rb") as fh:
            line_no = 0
            while True:
                raw_line = fh.readline()
                if not raw_line:
                    break
                line_no += 1
                stats["bytes_read"] += len(raw_line)
                if stats["bytes_read"] > max_bytes:
                    stats["overflow"] = True
                    fid = f"spool-overflow-{uuid.uuid4().hex}"
                    ok = writer(
                        flush_id=fid,
                        source=source,
                        kind="table_dirty",
                        tables=accumulated_tables or ["__unknown_learning__"],
                        entry_count=0,
                        error_class="spool_overflow",
                        payload=None,
                    )
                    all_durably_handled = all_durably_handled and ok
                    logger.warning(
                        "[pg_mirror] spool_overflow source=%s bytes_read=%d max_bytes=%d",
                        source,
                        stats["bytes_read"],
                        max_bytes,
                    )
                    break

                stripped_bytes = raw_line.strip()
                if not stripped_bytes:
                    continue

                try:
                    record = json.loads(stripped_bytes.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    # Tolerate truncated tail (or corrupted line) -> degrade to table_dirty, never crash.
                    stats["truncated"] = True
                    fid = f"spool-truncated-{uuid.uuid4().hex}"
                    ok = writer(
                        flush_id=fid,
                        source=source,
                        kind="table_dirty",
                        tables=accumulated_tables or ["__unknown_learning__"],
                        entry_count=0,
                        error_class="spool_truncated",
                        payload=None,
                    )
                    all_durably_handled = all_durably_handled and ok
                    logger.warning(
                        "[pg_mirror] spool_truncated source=%s line_no=%d bytes_read=%d",
                        source,
                        line_no,
                        stats["bytes_read"],
                    )
                    break

                if not isinstance(record, dict):
                    stats["truncated"] = True
                    fid = f"spool-truncated-{uuid.uuid4().hex}"
                    ok = writer(
                        flush_id=fid,
                        source=source,
                        kind="table_dirty",
                        tables=accumulated_tables or ["__unknown_learning__"],
                        entry_count=0,
                        error_class="spool_truncated",
                        payload=None,
                    )
                    all_durably_handled = all_durably_handled and ok
                    break

                event_kind = record.get("event")
                if event_kind == "inflight":
                    fid_val = str(record.get("flush_id") or "").strip()
                    if fid_val:
                        observed_inflight_id = fid_val
                    for tbl in record.get("tables") or ():
                        if isinstance(tbl, str) and tbl and tbl not in accumulated_tables:
                            accumulated_tables.append(tbl)
                    continue

                if event_kind == "overflow":
                    stats["overflow"] = True
                    overflow_tables = [
                        str(t) for t in (record.get("tables") or accumulated_tables or ["__unknown_learning__"])
                    ]
                    ok = writer(
                        flush_id=str(record.get("flush_id") or f"spool-overflow-{uuid.uuid4().hex}"),
                        source=source,
                        kind="table_dirty",
                        tables=overflow_tables,
                        entry_count=0,
                        error_class="spool_overflow",
                        payload=None,
                    )
                    all_durably_handled = all_durably_handled and ok
                    continue

                # Standard flush record
                flush_payload = {
                    "flush_id": record.get("flush_id") or f"spool-{uuid.uuid4().hex}",
                    "source": record.get("source") or source,
                    "entries": record.get("entries") if isinstance(record.get("entries"), list) else [],
                }
                for tbl in _collect_payload_tables(flush_payload["entries"]):
                    if tbl not in accumulated_tables:
                        accumulated_tables.append(tbl)

                result = apply_flush(
                    flush_payload,
                    conn_factory=conn_factory,
                    translator=translator,
                    outbox_writer=writer,
                    breaker=breaker,
                    write_outbox_on_failure=True,
                    env=env,
                )
                if result.status == "applied":
                    stats["applied_flushes"] += 1
                elif result.status == "duplicate":
                    stats["duplicate_flushes"] += 1
                else:
                    stats["failed_flushes"] += 1
                    # F3: if PG failed AND outbox write failed, this flush was NOT durably handled!
                    if result.outbox_written is not True:
                        stats["outbox_failures"] += 1
                        all_durably_handled = False

        if observed_inflight_id and all_durably_handled:
            # F3: truncation or overflow MUST mark `dirty_recorded`, NEVER `applied`.
            target_state = "dirty_recorded" if (stats["truncated"] or stats["overflow"]) else "applied"
            resolved = bool(marker(observed_inflight_id, state=target_state))
            stats["inflight_resolved"] = resolved
            stats["inflight_state"] = target_state if resolved else "pending"
        elif observed_inflight_id:
            stats["inflight_resolved"] = False
            stats["inflight_state"] = "pending"
    except Exception:
        logger.error("[pg_mirror] spool_apply_unexpected_error source=%s", source)
        writer(
            flush_id=f"spool-error-{uuid.uuid4().hex}",
            source=source,
            kind="table_dirty",
            tables=accumulated_tables or ["__unknown_learning__"],
            entry_count=0,
            error_class="spool_error",
            payload=None,
        )
        stats["inflight_resolved"] = False
        stats["inflight_state"] = "pending"
    finally:
        if cleanup:
            cleanup_spool(spool_dir or spool_path.parent, spool_path)

    return stats
