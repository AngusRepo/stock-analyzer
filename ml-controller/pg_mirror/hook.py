"""Process-entry hook for controller learning D1 shadow writes.

Single owner: Card #787 (S1-3).

Contracts (SPEC §3.4, §3.7; SECURITY_REVIEW §10-1; CR r1 F5 + Suggestion 1):
  - Lives strictly under `ml-controller/pg_mirror/`; NEVER modifies `ml-controller/services/`.
  - Patches ONLY the lowest-level transports `services.d1_client._post` and
    `services.d1_client._post_raw`, filtering by `database_id == CF_D1_LEARNING_DB_ID`.
  - Write detection runs BEFORE KV routing lookup (reads incur 0 KV calls and 0 lock wait).
  - KV network calls execute OUTSIDE the state lock (Suggestion 1).
  - Routing KV read errors are strictly distinguished from KV 404 / `d1_only` (F5):
      - Retries transient read failures (default 2 retries).
      - If retries still fail: caches for a short error TTL (5s, NEVER pinned for the
        entire job run and NEVER cached for 60s), emits an ops outbox `unmirrored_context`
        `table_dirty` marker covering process/touched tables + ERROR log, then continues
        in `d1_only` without breaking D1 business execution.
  - Install failure (renamed target function, missing learning DB id) NEVER crashes
    the process; emits an alert log and writes an `unmirrored_context` outbox marker.
"""
from __future__ import annotations

import functools
import json
import logging
import os
import re
import threading
import time
import uuid
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from pg_mirror import apply as pg_apply

logger = logging.getLogger("pg_mirror.hook")

ROUTING_KV_KEY = "db:routing:v1:learning"
DUAL_WRITE_MODE = "dual_write_read_d1"
D1_ONLY_MODE = "d1_only"
D1_COMMIT_UNKNOWN_ERROR_CLASS = "d1_commit_unknown"
D1_COMMIT_UNKNOWN_MARKER_MAX_ATTEMPTS = 1
D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_SECONDS = 15.0
SERVICE_ROUTING_TTL_SECONDS = 60.0
ERROR_ROUTING_TTL_SECONDS = 5.0
ROUTING_READ_MAX_RETRIES = 2
ROUTING_RETRY_DELAY_SECONDS = 0.05

_IN_HOOK: ContextVar[bool] = ContextVar("pg_mirror_in_hook", default=False)
_INSTALL_LOCK = threading.Lock()

# Card #925 / SPEC Appendix 12/23 #1 & #2 ("D1 結果不明"):
# Shared rule lists live in `scripts/cloudsql/d1_commit_outcome_rules.json` (single source
# of truth shared with Worker / node-runner PR #752). Capacity substrings are imported
# directly from `services.d1_client.D1_CAPACITY_EXHAUSTED_SUBSTRINGS` (CR S3).
_D1_HTTP_STATUS_RE = re.compile(
    r"D1 (?:raw )?request failed: HTTP (\d{3}):(.*)",
    re.IGNORECASE | re.DOTALL,
)
_D1_UNSUCCESSFUL_RE = re.compile(
    r"D1 (?:raw )?request unsuccessful:(.*)",
    re.IGNORECASE | re.DOTALL,
)
_D1_NETWORK_OR_RETRY_RE = re.compile(
    r"D1 (?:raw )?request failed:\s*(?:network error:|exhausted retries)",
    re.IGNORECASE,
)

_FALLBACK_UNKNOWN_SUBSTRINGS: tuple[str, ...] = (
    "d1 db is overloaded",
    "requests queued for too long",
    "sqlite_busy",
    "sqlite_locked",
    "sqlite_ioerr",
    "sqlite_protocol",
    "database is locked",
    "database table is locked",
    "exceeded timeout",
    "connection lost",
    "was reset",
    "to be reset",
    "d1 db reset",
    "db reset",
    "transient issue",
    "exceeded its cpu time limit",
    "exceeded its memory limit",
    "timed out",
    "request timeout",
    "gateway timeout",
    "read timeout",
    "connect timeout",
    "internal server error",
    "internal error",
    "network error",
    "exhausted retries",
    "socket hang up",
    "econnreset",
    "etimedout",
    "fetch failed",
)
_FALLBACK_UNKNOWN_D1_ERROR_CODES: tuple[int, ...] = (7429, 7403)
_FALLBACK_PREFLIGHT_PREFIXES: tuple[str, ...] = (
    "missing env vars for d1 client:",
    "d1 request failed: httpx not installed",
    "d1 raw request failed: httpx not installed",
)
_FALLBACK_DEFINITE_HTTP_STATUSES: frozenset[int] = frozenset({401, 403, 404, 413})
_FALLBACK_DEFINITE_SQL_SUBSTRINGS: tuple[str, ...] = (
    "sqlite_constraint",
    "sqlite_mismatch",
    "sqlite_range",
    "sqlite_toobig",
    "sqlite_readonly",
    "sqlite_abort",
    "sqlite_schema",
    "d1_type_error",
    "syntax error",
    "no such table",
    "no such column",
    "no such function",
    "no such index",
    "no such trigger",
    "has no column named",
    "values were supplied",
    "constraint failed",
    "unique constraint",
    "not null constraint",
    "foreign key constraint",
    "check constraint",
    "datatype mismatch",
    "too many sql variables",
    "too many columns",
    "like or glob pattern",
    "wrong number of arguments",
    "duplicate column name",
)


def _load_d1_capacity_substrings() -> tuple[str, ...]:
    """Share canonical capacity substrings directly from `services.d1_client` (CR S3)."""
    try:
        from services.d1_client import D1_CAPACITY_EXHAUSTED_SUBSTRINGS

        return tuple(str(s).lower() for s in D1_CAPACITY_EXHAUSTED_SUBSTRINGS)
    except Exception:
        return (
            "exceeded maximum db size",
            "maximum account storage limit",
            "sqlite_full",
            "database or disk is full",
        )


@functools.lru_cache(maxsize=1)
def load_d1_commit_outcome_rules() -> dict[str, Any]:
    """Load canonical D1 commit-outcome rules from `scripts/cloudsql/d1_commit_outcome_rules.json`."""
    here = Path(__file__).resolve()
    candidates = (
        here.parents[2] / "scripts" / "cloudsql" / "d1_commit_outcome_rules.json",
        here.parents[1] / "scripts" / "cloudsql" / "d1_commit_outcome_rules.json",
        Path("/app/scripts/cloudsql/d1_commit_outcome_rules.json"),
    )
    raw: dict[str, Any] = {}
    for cand in candidates:
        if cand.is_file():
            try:
                loaded = json.loads(cand.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    raw = loaded
                    break
            except Exception:
                continue

    unknown_substrings = tuple(
        str(s).lower() for s in (raw.get("unknown_substrings") or _FALLBACK_UNKNOWN_SUBSTRINGS)
    )
    unknown_codes = tuple(
        int(c) for c in (raw.get("unknown_d1_error_codes") or _FALLBACK_UNKNOWN_D1_ERROR_CODES)
    )
    preflight_prefixes = tuple(
        str(s).lower() for s in (raw.get("preflight_prefixes") or _FALLBACK_PREFLIGHT_PREFIXES)
    )
    definite_http_statuses = frozenset(
        int(c) for c in (raw.get("definite_http_statuses") or _FALLBACK_DEFINITE_HTTP_STATUSES)
    )
    definite_sql_substrings = tuple(
        str(s).lower() for s in (raw.get("definite_sql_substrings") or _FALLBACK_DEFINITE_SQL_SUBSTRINGS)
    )
    code_alt = "|".join(str(c) for c in unknown_codes) if unknown_codes else "7429|7403"
    unknown_code_re = re.compile(rf"['\"]?code['\"]?\s*[:=]\s*(?:{code_alt})\b", re.IGNORECASE)
    return {
        "unknown_substrings": unknown_substrings,
        "unknown_d1_error_codes": unknown_codes,
        "unknown_code_re": unknown_code_re,
        "capacity_substrings": _load_d1_capacity_substrings(),
        "preflight_prefixes": preflight_prefixes,
        "definite_http_statuses": definite_http_statuses,
        "definite_sql_substrings": definite_sql_substrings,
    }


@dataclass(frozen=True)
class InstallResult:
    installed: bool
    reason: str
    already_installed: bool = False
    outbox_recorded: bool = False


class _RoutingState:
    """Routing mode cache: 60s TTL in service, per-run pin in jobs (SPEC §3.7 D2, F5).

    Network I/O runs strictly outside `self._lock`. Read failures use a short
    non-pinned TTL and report `read_failed=True` so callers emit `unmirrored_context`.
    """

    def __init__(
        self,
        *,
        pin_per_run: bool,
        ttl_seconds: float = SERVICE_ROUTING_TTL_SECONDS,
        error_ttl_seconds: float = ERROR_ROUTING_TTL_SECONDS,
        max_retries: int = ROUTING_READ_MAX_RETRIES,
        retry_delay_seconds: float = ROUTING_RETRY_DELAY_SECONDS,
        provider: Callable[[], Any] | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._pin_per_run = pin_per_run
        self._ttl_seconds = ttl_seconds
        self._error_ttl_seconds = error_ttl_seconds
        self._max_retries = max(0, int(max_retries))
        self._retry_delay_seconds = max(0.0, float(retry_delay_seconds))
        self._provider = provider
        self._clock = clock
        self._sleep_fn = sleep_fn
        self._lock = threading.Lock()
        self._cached_mode: str | None = None
        self._cached_from_error: bool = False
        self._expires_at = 0.0
        self._warned_invalid = False

    def _read_strict(self, *, timeout: float = 5.0) -> Any:
        """Return parsed JSON dict, None if key absent (404), or raise on transport/HTTP/JSON error."""
        if self._provider is not None:
            return self._provider()
        from services import kv_client

        raw = kv_client.get(ROUTING_KV_KEY, timeout=max(0.1, float(timeout)), strict=True)
        if raw is None:
            return None
        try:
            return json.loads(raw.lstrip("\ufeff"))
        except (ValueError, TypeError) as exc:
            raise RuntimeError("kv_read_json_invalid") from exc

    def current_mode(
        self,
        *,
        max_attempts_override: int | None = None,
        deadline: float | None = None,
    ) -> tuple[str, bool]:
        """Return `(mode, read_failed)`.

        `read_failed` is True ONLY when a fresh KV lookup failed after retries
        (signalling the caller to record an `unmirrored_context` marker).
        """
        with self._lock:
            now = self._clock()
            if self._cached_mode is not None:
                if self._cached_from_error:
                    if now < self._expires_at:
                        # Still within short error cooldown: signal read_failed=True so each write
                        # records its touched tables dirty without hammering KV on every single statement.
                        return self._cached_mode, True
                elif self._pin_per_run or now < self._expires_at:
                    return self._cached_mode, False

        # Network I/O strictly OUTSIDE lock (CR Suggestion 1)
        last_error: Exception | None = None
        raw: Any = None
        total_attempts = (
            max(1, int(max_attempts_override))
            if max_attempts_override is not None
            else (self._max_retries + 1)
        )
        attempts_made = 0
        for attempt in range(total_attempts):
            attempt_timeout = 5.0
            if deadline is not None:
                remaining = deadline - self._clock()
                if remaining <= 0.1:
                    last_error = TimeoutError("routing_kv_budget_exhausted")
                    break
                attempt_timeout = min(5.0, remaining)
            attempts_made += 1
            try:
                raw = self._read_strict(timeout=attempt_timeout)
                last_error = None
                break
            except Exception as exc:
                last_error = exc
                if attempt + 1 < total_attempts and self._retry_delay_seconds > 0.0:
                    if deadline is not None and (deadline - self._clock()) <= self._retry_delay_seconds:
                        break
                    self._sleep_fn(self._retry_delay_seconds)

        now_after = self._clock()
        if last_error is not None:
            with self._lock:
                self._cached_mode = D1_ONLY_MODE
                self._cached_from_error = True
                self._expires_at = now_after + self._error_ttl_seconds
            logger.error(
                "[pg_mirror] routing_kv_read_failed key=%s attempts=%d error_type=%s",
                ROUTING_KV_KEY,
                attempts_made,
                type(last_error).__name__,
            )
            return D1_ONLY_MODE, True

        mode = raw.get("mode") if isinstance(raw, dict) else None
        if mode == DUAL_WRITE_MODE:
            resolved = DUAL_WRITE_MODE
        elif mode == D1_ONLY_MODE or raw is None:
            resolved = D1_ONLY_MODE
        else:
            resolved = D1_ONLY_MODE
            with self._lock:
                if not self._warned_invalid:
                    self._warned_invalid = True
                    logger.warning(
                        "[pg_mirror] invalid_routing_mode_fallback_d1_only key=%s",
                        ROUTING_KV_KEY,
                    )

        with self._lock:
            self._cached_mode = resolved
            self._cached_from_error = False
            self._expires_at = now_after + self._ttl_seconds
        return resolved, False


@dataclass
class _HookRuntime:
    source: str
    learning_db_id: str
    process_tables: tuple[str, ...]
    routing: _RoutingState
    conn_factory: Callable[[], Any] | None
    translator: Callable[..., Any] | None
    outbox_writer: Callable[..., bool] | None
    breaker: pg_apply.MirrorCircuitBreaker | None
    orig_post: Callable[..., Any]
    orig_post_raw: Callable[..., Any]
    d1_module: Any


_ACTIVE_HOOK: _HookRuntime | None = None


def _iter_explicit_cause_chain(exc: BaseException) -> list[BaseException]:
    """Walk ONLY `exc` and explicit `exc.__cause__` (NEVER implicit `exc.__context__`).

    CR r1 F2: walking `__context__` allows an unrelated earlier capacity exception
    in the same `except` block to misclassify a subsequent HTTP 503 as definite no-commit.
    """
    chain: list[BaseException] = []
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        chain.append(cur)
        seen.add(id(cur))
        cur = cur.__cause__
    return chain


def classify_d1_error_message(
    *,
    message: str,
    http_status: int | None = None,
    prior_attempt_unknown: bool = False,
) -> bool:
    """Classify a D1 write error message/status using the shared JSON rule table.

    Returns True when commit outcome is UNKNOWN (emit `d1_commit_unknown` marker),
    False ONLY when D1 definitely did NOT commit (SPEC Appendix 12/23 #1 & #2).

    Fixed order (SPEC Appendix 12/23 #2 rule 7):
      1) `prior_attempt_unknown` -> True
      2) `unknown_substrings` / `unknown_d1_error_codes` -> True
      3) `capacity_substrings` -> False (even on HTTP 500)
      4) `preflight_prefixes` -> False
      5) `http_status` rules:
           - in `definite_http_statuses` ({401, 403, 404, 413}) -> False
           - == 400 -> False ONLY if `definite_sql_substrings` matches; else True
           - any other non-200 status (408, 429, 5xx, ...) -> True
      6) `definite_sql_substrings` (for status None or 200) -> False
      7) Default -> True
    """
    if prior_attempt_unknown:
        return True

    rules = load_d1_commit_outcome_rules()
    text = message or ""
    lowered = text.lower()
    stripped_lower = lowered.strip()

    # Unknown list ALWAYS checked BEFORE definite SQL / capacity / HTTP status (SPEC 補二 #7).
    if any(sub in lowered for sub in rules["unknown_substrings"]):
        return True
    if rules["unknown_code_re"].search(text):
        return True

    # Explicit D1 storage capacity exhaustion (even wrapped in HTTP 500) -> definite no-commit.
    if any(sub in lowered for sub in rules["capacity_substrings"]):
        return False

    # Local pre-flight errors before any HTTP request left the process -> definite no-commit.
    if any(stripped_lower.startswith(prefix) for prefix in rules["preflight_prefixes"]):
        return False

    def _has_concrete_sql_error() -> bool:
        return any(sub in lowered for sub in rules["definite_sql_substrings"])

    if http_status is not None:
        if http_status in rules["definite_http_statuses"]:
            return False
        if http_status == 400:
            return not _has_concrete_sql_error()
        if http_status != 200:
            return True

    if _has_concrete_sql_error():
        return False

    return True


def is_d1_commit_outcome_unknown(exc: BaseException) -> bool:
    """Classify whether a D1 write exception has an unknown commit outcome (Card #925 / SPEC 12/23 #1 & #2).

    Checks ONLY `exc` and explicit `exc.__cause__` (never implicit `exc.__context__`).
    `d1_prior_attempt_unknown=True` (set by `d1_client._post` / `_post_raw` when an earlier
    retried attempt had an unknown commit outcome) always takes precedence (CR r1 F1).
    """
    try:
        import httpx as _httpx  # type: ignore[import-not-found]
    except Exception:
        _httpx = None

    chain = _iter_explicit_cause_chain(exc)
    rules = load_d1_commit_outcome_rules()

    # 1. CR r1 F1: Any prior retried attempt with unknown commit outcome wins unconditionally.
    for item in chain:
        if getattr(item, "d1_prior_attempt_unknown", False) is True:
            return True

    # 2. Explicit transport / timeout / JSON parse exceptions are always unknown outcome.
    for item in chain:
        if isinstance(item, (TimeoutError, ConnectionError, OSError, json.JSONDecodeError)):
            return True
        if _httpx is not None and isinstance(item, _httpx.RequestError):
            return True
        if _D1_NETWORK_OR_RETRY_RE.search(str(item)):
            return True

    # 3. SPEC 補二 #7: Unknown substrings / codes across the entire explicit cause chain win first.
    for item in chain:
        msg = str(item)
        lowered = msg.lower()
        if any(sub in lowered for sub in rules["unknown_substrings"]):
            return True
        if rules["unknown_code_re"].search(msg):
            return True

    # 4. Evaluate structured HTTP / D1 unsuccessful / direct messages against shared rule table.
    for item in chain:
        msg = str(item)
        m_http = _D1_HTTP_STATUS_RE.search(msg)
        if m_http:
            return classify_d1_error_message(
                message=m_http.group(2),
                http_status=int(m_http.group(1)),
                prior_attempt_unknown=False,
            )
        m_unsuc = _D1_UNSUCCESSFUL_RE.search(msg)
        if m_unsuc:
            return classify_d1_error_message(
                message=m_unsuc.group(1),
                http_status=200,
                prior_attempt_unknown=False,
            )
        if not classify_d1_error_message(message=msg, http_status=None, prior_attempt_unknown=False):
            return False

    # 5. SPEC Appendix 12/23 rule #3: when uncertain, treat as unknown outcome.
    return True


def _extract_single_write_intent(body: Any) -> tuple[tuple[str, ...], int, bool]:
    """Inspect a single-statement D1 request body without needing a response."""
    if not isinstance(body, dict):
        return (), 0, False
    sql = body.get("sql")
    if not isinstance(sql, str) or not sql.strip():
        return (), 0, False
    is_write, is_ddl = pg_apply.classify_sql_verb(sql)
    if not is_write and not is_ddl:
        return (), 0, False
    return pg_apply.extract_table_hints(sql), 1, True


def _extract_batch_write_intent(body: Any) -> tuple[tuple[str, ...], int, bool]:
    """Inspect a batch D1 `/raw` request body without needing a response."""
    if not isinstance(body, dict):
        return (), 0, False
    batch = body.get("batch")
    if not isinstance(batch, list) or not batch:
        return _extract_single_write_intent(body)
    tables: list[str] = []
    write_count = 0
    for stmt in batch:
        if not isinstance(stmt, dict):
            continue
        sql = stmt.get("sql")
        if not isinstance(sql, str) or not sql.strip():
            continue
        is_write, is_ddl = pg_apply.classify_sql_verb(sql)
        if not is_write and not is_ddl:
            continue
        write_count += 1
        for tbl in pg_apply.extract_table_hints(sql):
            if tbl not in tables:
                tables.append(tbl)
    return tuple(tables), write_count, write_count > 0


def _record_d1_commit_unknown_marker(
    runtime: _HookRuntime,
    *,
    touched_tables: Sequence[str],
    entry_count: int,
    exc: BaseException,
) -> None:
    """SPEC Appendix 12/23 (Card #925): write `table_dirty` (`error_class=d1_commit_unknown`)
    before rethrowing an unknown-outcome D1 learning write error under dual-write.

    SPEC Appendix 12/23 #2 rule 4 (CR S1): single 15s total budget across KV check and
    at-most-1-attempt ops D1 marker write. NEVER raises and NEVER masks the original D1
    exception; logs S-F-safe ERROR on failure.
    """
    try:
        clock = runtime.routing._clock
        deadline = clock() + D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_SECONDS
        mode, read_failed = runtime.routing.current_mode(
            max_attempts_override=D1_COMMIT_UNKNOWN_MARKER_MAX_ATTEMPTS,
            deadline=deadline,
        )
        remaining = deadline - clock()
        if read_failed:
            if remaining <= 0.1:
                logger.error(
                    "[pg_mirror] d1_commit_unknown_marker_budget_exhausted source=%s reason=routing_kv_read_failed error_type=%s",
                    runtime.source,
                    type(exc).__name__,
                )
                return
            if runtime.outbox_writer is not None:
                writer = runtime.outbox_writer
            else:
                bounded_timeout = min(D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_SECONDS, remaining)
                writer = lambda **kw: pg_apply.write_outbox_entry(  # noqa: E731
                    timeout=bounded_timeout,
                    max_attempts=D1_COMMIT_UNKNOWN_MARKER_MAX_ATTEMPTS,
                    **kw,
                )
            _write_unmirrored_marker(
                writer=writer,
                source=runtime.source,
                reason="routing_kv_read_failed",
                process_tables=runtime.process_tables,
                touched_tables=touched_tables,
                entry_count=entry_count,
                flush_prefix="routing-kv-err",
            )
            return
        if mode != DUAL_WRITE_MODE:
            return
        if remaining <= 0.1:
            logger.error(
                "[pg_mirror] d1_commit_unknown_marker_budget_exhausted source=%s error_type=%s",
                runtime.source,
                type(exc).__name__,
            )
            return

        real_tables = pg_apply.resolve_real_learning_tables(
            preferred=touched_tables,
            fallback_all=False,
        )
        if not real_tables:
            real_tables = pg_apply.resolve_real_learning_tables(
                preferred=runtime.process_tables,
                fallback_all=True,
            )
        if not real_tables:
            logger.critical(
                "[pg_mirror] d1_commit_unknown_fail_closed_no_catalog source=%s error_type=%s",
                runtime.source,
                type(exc).__name__,
            )
            return

        flush_id = f"d1-unknown-{uuid.uuid4().hex}"
        token = _IN_HOOK.set(True)
        try:
            if runtime.outbox_writer is not None:
                ok = bool(
                    runtime.outbox_writer(
                        flush_id=flush_id,
                        source=runtime.source,
                        kind="table_dirty",
                        tables=real_tables,
                        entry_count=entry_count,
                        error_class=D1_COMMIT_UNKNOWN_ERROR_CLASS,
                        payload=None,
                    )
                )
            else:
                ok = bool(
                    pg_apply.write_outbox_entry(
                        flush_id=flush_id,
                        source=runtime.source,
                        kind="table_dirty",
                        tables=real_tables,
                        entry_count=entry_count,
                        error_class=D1_COMMIT_UNKNOWN_ERROR_CLASS,
                        payload=None,
                        timeout=min(D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_SECONDS, remaining),
                        max_attempts=D1_COMMIT_UNKNOWN_MARKER_MAX_ATTEMPTS,
                    )
                )
        finally:
            _IN_HOOK.reset(token)

        if ok:
            logger.warning(
                "[pg_mirror] d1_commit_unknown_marked flush_id=%s source=%s tables=%s entry_count=%d error_type=%s",
                flush_id,
                runtime.source,
                list(real_tables),
                entry_count,
                type(exc).__name__,
            )
        else:
            logger.error(
                "[pg_mirror] d1_commit_unknown_marker_write_failed flush_id=%s source=%s tables=%s entry_count=%d error_type=%s",
                flush_id,
                runtime.source,
                list(real_tables),
                entry_count,
                type(exc).__name__,
            )
    except Exception as marker_exc:
        logger.error(
            "[pg_mirror] d1_commit_unknown_marker_exception source=%s entry_count=%d error_type=%s marker_error_type=%s",
            runtime.source,
            entry_count,
            type(exc).__name__,
            type(marker_exc).__name__,
        )


from services.row_image_sql import RowImageSpec, RowImageSql, mark_row_image_sql  # noqa: F401


def build_returning_sql(sql: str, spec: RowImageSpec) -> str:
    """Append `RETURNING ...` for dual-write capture ONLY when dual-write is ON (SPEC 12/25 #2)."""
    base = sql.rstrip()
    if base.endswith(";"):
        base = base[:-1].rstrip()
    if re.search(r"\bRETURNING\b", base, re.IGNORECASE):
        return base
    if spec.op == "delete":
        ret_cols = spec.pk
    else:
        ret_cols = tuple(dict.fromkeys([*spec.pk, *(spec.conflict_keys or ()), *spec.columns]))
    quoted = ", ".join(f'"{c}"' for c in ret_cols)
    return f"{base} RETURNING {quoted}"


def _extract_returning_rows_from_item(item: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Extract row dicts from either D1 `/query` (`list[dict]`) or `/raw` (`{columns, rows}`)."""
    raw = item.get("results")
    if isinstance(raw, list):
        return [dict(r) for r in raw if isinstance(r, Mapping)]
    if isinstance(raw, Mapping):
        cols = raw.get("columns")
        rows = raw.get("rows")
        if isinstance(cols, list) and isinstance(rows, list):
            out: list[dict[str, Any]] = []
            for row in rows:
                if isinstance(row, (list, tuple)) and len(row) == len(cols):
                    out.append(dict(zip(cols, row)))
            return out
    return []


def _sanitize_returning_result_item(item: dict[str, Any], captured_count: int, *, original_had_returning: bool) -> None:
    """Restore caller-visible D1 result shape and `meta.changes` when `RETURNING` was injected (SPEC #6)."""
    if not original_had_returning:
        if isinstance(item.get("results"), dict):
            item["results"] = {"columns": [], "rows": []}
        elif isinstance(item.get("results"), list):
            item["results"] = []
    meta = item.get("meta")
    if isinstance(meta, dict):
        raw_changes = meta.get("changes")
        if not isinstance(raw_changes, int) or isinstance(raw_changes, bool) or (raw_changes == 0 and captured_count > 0):
            meta["changes"] = captured_count
        if captured_count > 0 and "changed_db" in meta:
            meta["changed_db"] = True
    else:
        item["meta"] = {"changes": captured_count}


def _split_row_image_entries(
    *,
    spec: RowImageSpec,
    rows: Sequence[dict[str, Any]],
    seq_start: int,
    group: str,
    max_batch_bytes: int = pg_apply.ROW_IMAGE_MAX_BATCH_BYTES,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Convert captured `RETURNING` rows into <=2 MiB `row_image` entries (SPEC 12/25 #7).

    Returns `(entries, oversized_tables)`. If a single row alone exceeds `max_batch_bytes`,
    it cannot fit in a single flush -> degrades cleanly to `oversized_tables` (`table_dirty`).
    """
    ck_field = {"conflict_keys": list(spec.conflict_keys)} if spec.conflict_keys else {}
    if not rows:
        return (
            [
                {
                    "seq": seq_start,
                    "group": group,
                    "type": pg_apply.ROW_IMAGE_ENTRY_TYPE,
                    "op": spec.op,
                    "table": spec.table,
                    "pk": list(spec.pk),
                    "columns": list(spec.columns),
                    **ck_field,
                    "rows": [],
                    "d1_meta": {"changes": 0, "last_row_id": None},
                }
            ],
            [],
        )

    entries: list[dict[str, Any]] = []
    oversized_tables: list[str] = []
    seq = seq_start
    current_rows: list[dict[str, Any]] = []
    overhead = len(
        json.dumps(
            {
                "seq": seq,
                "group": group,
                "type": pg_apply.ROW_IMAGE_ENTRY_TYPE,
                "op": spec.op,
                "table": spec.table,
                "pk": list(spec.pk),
                "columns": list(spec.columns),
                **ck_field,
                "rows": [],
                "d1_meta": {"changes": 0, "last_row_id": None},
            },
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")
    )
    current_bytes = overhead

    def _flush_chunk() -> None:
        nonlocal seq, current_rows, current_bytes
        if not current_rows:
            return
        entries.append(
            {
                "seq": seq,
                "group": group,
                "type": pg_apply.ROW_IMAGE_ENTRY_TYPE,
                "op": spec.op,
                "table": spec.table,
                "pk": list(spec.pk),
                "columns": list(spec.columns),
                **ck_field,
                "rows": current_rows,
                "d1_meta": {"changes": len(current_rows), "last_row_id": None},
            }
        )
        seq += 1
        current_rows = []
        current_bytes = overhead

    for row in rows:
        row_bytes = len(json.dumps(row, separators=(",", ":"), ensure_ascii=False).encode("utf-8")) + 1
        if overhead + row_bytes > max_batch_bytes:
            if spec.table not in oversized_tables:
                oversized_tables.append(spec.table)
            logger.warning(
                "[pg_mirror] row_image_oversized_single_row table=%s row_bytes=%d max_bytes=%d",
                spec.table,
                row_bytes,
                max_batch_bytes,
            )
            continue
        if current_rows and current_bytes + row_bytes > max_batch_bytes:
            _flush_chunk()
        current_rows.append(row)
        current_bytes += row_bytes

    _flush_chunk()
    return entries, oversized_tables


def _prepare_single_returning_body(
    body: Any,
    runtime: _HookRuntime,
) -> tuple[Any, RowImageSpec | None, bool, tuple[str, bool] | None]:
    """When `body['sql']` is a `RowImageSql` and dual-write is ON, return a shallow copy
    with `RETURNING ...` appended. When dual-write is OFF, return `body` untouched."""
    if not isinstance(body, dict):
        return body, None, False, None
    sql = body.get("sql")
    if not isinstance(sql, RowImageSql):
        return body, None, False, None
    mode, read_failed = runtime.routing.current_mode()
    if read_failed or mode != DUAL_WRITE_MODE:
        return body, None, False, (mode, read_failed)
    spec = sql.row_image_spec
    orig_had_ret = bool(re.search(r"\bRETURNING\b", sql, re.IGNORECASE))
    exec_body = dict(body)
    exec_body["sql"] = build_returning_sql(str(sql), spec)
    return exec_body, spec, orig_had_ret, (mode, read_failed)


def _prepare_batch_returning_body(
    body: Any,
    runtime: _HookRuntime,
) -> tuple[Any, dict[int, tuple[RowImageSpec, bool]], tuple[str, bool] | None]:
    """When any statement in `body['batch']` is a `RowImageSql` and dual-write is ON,
    return a shallow copy with `RETURNING ...` appended ONLY to marked statements."""
    if not isinstance(body, dict):
        return body, {}, None
    batch = body.get("batch")
    if not isinstance(batch, list) or not batch:
        return body, {}, None
    has_marked = any(isinstance(stmt, dict) and isinstance(stmt.get("sql"), RowImageSql) for stmt in batch)
    if not has_marked:
        return body, {}, None
    mode, read_failed = runtime.routing.current_mode()
    if read_failed or mode != DUAL_WRITE_MODE:
        return body, {}, (mode, read_failed)
    new_batch: list[Any] = []
    rewritten: dict[int, tuple[RowImageSpec, bool]] = {}
    for idx, stmt in enumerate(batch):
        if isinstance(stmt, dict) and isinstance(stmt.get("sql"), RowImageSql):
            sql_obj: RowImageSql = stmt["sql"]
            spec = sql_obj.row_image_spec
            orig_had_ret = bool(re.search(r"\bRETURNING\b", sql_obj, re.IGNORECASE))
            new_stmt = dict(stmt)
            new_stmt["sql"] = build_returning_sql(str(sql_obj), spec)
            new_batch.append(new_stmt)
            rewritten[idx] = (spec, orig_had_ret)
        else:
            new_batch.append(stmt)
    exec_body = dict(body)
    exec_body["batch"] = new_batch
    return exec_body, rewritten, (mode, read_failed)


def _extract_single_write_entry(
    body: Any,
    data: Any,
    *,
    row_image_spec: RowImageSpec | None = None,
    original_had_returning: bool = False,
) -> tuple[list[dict[str, Any]], bool, list[str], list[tuple[str, str, int, int]]]:
    if not isinstance(body, dict) or not isinstance(data, dict):
        return [], False, [], []
    sql = body.get("sql")
    if not isinstance(sql, str) or not sql.strip():
        return [], False, [], []
    is_write, is_ddl = pg_apply.classify_sql_verb(sql)
    if is_ddl:
        return [{"sql": str(sql), "params": list(body.get("params") or []), "d1_meta": {}}], True, [], []
    if not is_write:
        return [], False, [], []

    results = data.get("result") or []
    first_item = results[0] if isinstance(results, list) and results and isinstance(results[0], dict) else {}
    if first_item.get("success") is False:
        return [], False, [], []
    if row_image_spec is not None:
        captured_rows = _extract_returning_rows_from_item(first_item)
        raw_meta = first_item.get("meta") if isinstance(first_item.get("meta"), Mapping) else {}
        raw_changes = raw_meta.get("changes")
        changes_mismatches: list[tuple[str, str, int, int]] = []
        if isinstance(raw_changes, int) and not isinstance(raw_changes, bool) and raw_changes != len(captured_rows):
            changes_mismatches.append((row_image_spec.table, row_image_spec.op, raw_changes, len(captured_rows)))
        _sanitize_returning_result_item(first_item, len(captured_rows), original_had_returning=original_had_returning)
        ri_entries, oversized = _split_row_image_entries(
            spec=row_image_spec,
            rows=captured_rows,
            seq_start=1,
            group="g0",
        )
        return ri_entries, False, oversized, changes_mismatches

    meta = first_item.get("meta") if isinstance(first_item.get("meta"), dict) else {}
    return (
        [
            {
                "seq": 1,
                "group": "g0",
                "sql": str(sql),
                "params": list(body.get("params") or []),
                "d1_meta": {
                    "changes": meta.get("changes"),
                    "last_row_id": meta.get("last_row_id"),
                },
            }
        ],
        False,
        [],
        [],
    )


def _extract_batch_write_entries(
    body: Any,
    data: Any,
    *,
    rewritten_specs: Mapping[int, tuple[RowImageSpec, bool]] | None = None,
) -> tuple[list[dict[str, Any]], list[str], list[str], list[tuple[str, str, int, int]]]:
    if not isinstance(body, dict) or not isinstance(data, dict):
        return [], [], [], []
    batch = body.get("batch")
    if not isinstance(batch, list) or not batch:
        return [], [], [], []
    results = data.get("result") or []
    entries: list[dict[str, Any]] = []
    ddl_tables: list[str] = []
    oversized_tables: list[str] = []
    changes_mismatches: list[tuple[str, str, int, int]] = []
    seq = 0
    for idx, stmt in enumerate(batch):
        if not isinstance(stmt, dict):
            continue
        sql = stmt.get("sql")
        if not isinstance(sql, str) or not sql.strip():
            continue
        item = results[idx] if idx < len(results) and isinstance(results[idx], dict) else {}
        if item.get("success") is False:
            continue
        is_write, is_ddl = pg_apply.classify_sql_verb(sql)
        if is_ddl:
            for tbl in pg_apply.extract_table_hints(sql) or ("__ddl_learning__",):
                if tbl not in ddl_tables:
                    ddl_tables.append(tbl)
            continue
        if not is_write:
            continue
        if rewritten_specs and idx in rewritten_specs:
            spec, orig_had_ret = rewritten_specs[idx]
            captured_rows = _extract_returning_rows_from_item(item)
            raw_meta = item.get("meta") if isinstance(item.get("meta"), Mapping) else {}
            raw_changes = raw_meta.get("changes")
            if isinstance(raw_changes, int) and not isinstance(raw_changes, bool) and raw_changes != len(captured_rows):
                changes_mismatches.append((spec.table, spec.op, raw_changes, len(captured_rows)))
            _sanitize_returning_result_item(item, len(captured_rows), original_had_returning=orig_had_ret)
            ri_entries, oversized = _split_row_image_entries(
                spec=spec,
                rows=captured_rows,
                seq_start=seq + 1,
                group="batch0",
            )
            entries.extend(ri_entries)
            seq += len(ri_entries)
            for tbl in oversized:
                if tbl not in oversized_tables:
                    oversized_tables.append(tbl)
            continue
        seq += 1
        meta = item.get("meta") if isinstance(item.get("meta"), dict) else {}
        entries.append(
            {
                "seq": seq,
                "group": "batch0",
                "sql": str(sql),
                "params": list(stmt.get("params") or []),
                "d1_meta": {
                    "changes": meta.get("changes"),
                    "last_row_id": meta.get("last_row_id"),
                },
            }
        )
    return entries, ddl_tables, oversized_tables, changes_mismatches


def _write_unmirrored_marker(
    *,
    writer: Callable[..., bool],
    source: str,
    reason: str,
    process_tables: Sequence[str] = (),
    touched_tables: Sequence[str] = (),
    entry_count: int = 0,
    flush_prefix: str = "unmirrored",
) -> bool:
    """Write a concrete-table `table_dirty` marker carrying an explicit `unmirrored_context:<reason>` (F11).

    NEVER writes `__all_learning__` or any synthetic unknown table name that `#748` catch-up
    would quarantine. If no concrete learning tables can be resolved (missing both S1-0
    inventory and `learning.sql`), fails closed (logs CRITICAL and returns False without
    emitting a broken sentinel row).
    """
    real_tables = pg_apply.resolve_real_learning_tables(
        preferred=process_tables,
        touched=touched_tables,
        fallback_all=True,
    )
    error_class = f"unmirrored_context:{reason}" if reason else "unmirrored_context"
    if not real_tables:
        logger.critical(
            "[pg_mirror] unmirrored_marker_fail_closed_no_catalog source=%s error_class=%s",
            source,
            error_class,
        )
        return False
    token = _IN_HOOK.set(True)
    try:
        return bool(
            writer(
                flush_id=f"{flush_prefix}-{uuid.uuid4().hex}",
                source=source,
                kind="table_dirty",
                tables=real_tables,
                entry_count=entry_count,
                error_class=error_class,
                payload=None,
            )
        )
    except Exception:
        logger.error(
            "[pg_mirror] unmirrored_marker_write_failed source=%s error_class=%s",
            source,
            error_class,
        )
        return False
    finally:
        _IN_HOOK.reset(token)


def _record_routing_failure_marker(runtime: _HookRuntime, entries: Sequence[dict[str, Any]], ddl_tables: Sequence[str]) -> None:
    """F5 + F11: write visible `unmirrored_context:routing_kv_read_failed` marker with real tables."""
    touched: list[str] = list(ddl_tables)
    for tbl in pg_apply._collect_payload_tables(entries):
        if tbl not in touched:
            touched.append(tbl)
    writer = runtime.outbox_writer or pg_apply.write_outbox_entry
    _write_unmirrored_marker(
        writer=writer,
        source=runtime.source,
        reason="routing_kv_read_failed",
        process_tables=runtime.process_tables,
        touched_tables=touched,
        entry_count=len(entries) + len(ddl_tables),
        flush_prefix="routing-kv-err",
    )


def _dispatch_mirror(
    runtime: _HookRuntime,
    entries: list[dict[str, Any]],
    ddl_tables: list[str],
    *,
    oversized_tables: Sequence[str] = (),
    changes_mismatches: Sequence[tuple[str, str, int, int]] = (),
) -> None:
    token = _IN_HOOK.set(True)
    try:
        if changes_mismatches:
            writer = runtime.outbox_writer or pg_apply.write_outbox_entry
            mismatch_tables = list(dict.fromkeys(tbl for tbl, _, _, _ in changes_mismatches))
            real_mismatch = pg_apply.resolve_real_learning_tables(
                preferred=mismatch_tables,
                fallback_all=False,
            )
            if not real_mismatch:
                real_mismatch = pg_apply.resolve_real_learning_tables(
                    preferred=runtime.process_tables,
                    fallback_all=True,
                )
            if real_mismatch:
                writer(
                    flush_id=f"rowimg-mismatch-{uuid.uuid4().hex}",
                    source=runtime.source,
                    kind="table_dirty",
                    tables=real_mismatch,
                    entry_count=len(changes_mismatches),
                    error_class="unmirrored_context",
                    payload=None,
                )
            for tbl, op, d1_chg, ret_cnt in changes_mismatches:
                logger.warning(
                    "[pg_mirror] row_image_changes_mismatch source=%s table=%s op=%s d1_changes=%d returned_rows=%d",
                    runtime.source,
                    tbl,
                    op,
                    d1_chg,
                    ret_cnt,
                )
        if oversized_tables:
            writer = runtime.outbox_writer or pg_apply.write_outbox_entry
            real_oversized = pg_apply.resolve_real_learning_tables(
                preferred=oversized_tables,
                touched=runtime.process_tables,
                fallback_all=True,
            )
            if real_oversized:
                writer(
                    flush_id=f"rowimg-oversized-{uuid.uuid4().hex}",
                    source=runtime.source,
                    kind="table_dirty",
                    tables=real_oversized,
                    entry_count=len(real_oversized),
                    error_class="budget",
                    payload=None,
                )
            logger.warning(
                "[pg_mirror] row_image_oversized_fallback source=%s tables=%s",
                runtime.source,
                list(real_oversized),
            )
        if ddl_tables:
            writer = runtime.outbox_writer or pg_apply.write_outbox_entry
            real_ddl_tables = pg_apply.resolve_real_learning_tables(
                preferred=ddl_tables,
                touched=runtime.process_tables,
                fallback_all=True,
            )
            if real_ddl_tables:
                writer(
                    flush_id=f"ddl-{uuid.uuid4().hex}",
                    source=runtime.source,
                    kind="table_dirty",
                    tables=real_ddl_tables,
                    entry_count=len(ddl_tables),
                    error_class="ddl_seen",
                    payload=None,
                )
            logger.warning(
                "[pg_mirror] ddl_seen source=%s tables=%s",
                runtime.source,
                list(real_ddl_tables),
            )
        if entries:
            flush_id = f"ctrl-{uuid.uuid4().hex}"
            pg_apply.apply_flush(
                {
                    "flush_id": flush_id,
                    "source": runtime.source,
                    "entries": entries,
                },
                conn_factory=runtime.conn_factory,
                translator=runtime.translator,
                outbox_writer=runtime.outbox_writer,
                breaker=runtime.breaker,
                write_outbox_on_failure=True,
            )
    except ImportError:
        # CR r3 Suggestion 2 / F11: missing pg_mirror.translate must record visible unmirrored_context
        # marker (never silently skip mirroring for the whole process).
        logger.error("[pg_mirror] hook_translate_import_failed source=%s", runtime.source)
        touched = pg_apply._collect_payload_tables(entries)
        writer = runtime.outbox_writer or pg_apply.write_outbox_entry
        _write_unmirrored_marker(
            writer=writer,
            source=runtime.source,
            reason="translate_import_error",
            process_tables=runtime.process_tables,
            touched_tables=touched,
            entry_count=len(entries),
            flush_prefix="translate-import-err",
        )
    except Exception:
        # Mirror must NEVER disrupt D1 business execution (SPEC §3.2 #4), but must stay visible.
        logger.error("[pg_mirror] hook_dispatch_failed source=%s", runtime.source)
        touched = pg_apply._collect_payload_tables(entries)
        writer = runtime.outbox_writer or pg_apply.write_outbox_entry
        _write_unmirrored_marker(
            writer=writer,
            source=runtime.source,
            reason="hook_dispatch_failed",
            process_tables=runtime.process_tables,
            touched_tables=touched,
            entry_count=len(entries),
            flush_prefix="hook-dispatch-err",
        )
    finally:
        _IN_HOOK.reset(token)


def install(
    *,
    source: str = "controller:unknown",
    process_tables: Sequence[str] | None = None,
    pin_per_run: bool | None = None,
    d1_module: Any = None,
    conn_factory: Callable[[], Any] | None = None,
    translator: Callable[..., Any] | None = None,
    outbox_writer: Callable[..., bool] | None = None,
    routing_provider: Callable[[], Any] | None = None,
    routing_error_ttl_seconds: float = ERROR_ROUTING_TTL_SECONDS,
    routing_max_retries: int = ROUTING_READ_MAX_RETRIES,
    routing_retry_delay_seconds: float = ROUTING_RETRY_DELAY_SECONDS,
    routing_clock: Callable[[], float] = time.monotonic,
    breaker: pg_apply.MirrorCircuitBreaker | None = None,
    env: Mapping[str, str] | None = None,
) -> InstallResult:
    """Install the D1 -> PG mirror hook onto `services.d1_client._post` and `_post_raw`.

    Fail-visible (SECURITY_REVIEW §10-1): if target functions are missing/renamed or
    `CF_D1_LEARNING_DB_ID` is absent, logs an error and records an `unmirrored_context`
    outbox marker instead of crashing or silently ignoring the failure.
    """
    global _ACTIVE_HOOK
    env_map = os.environ if env is None else env
    inv_key = "controller:service" if source == "controller:ml-controller" else source
    tables_tuple = (
        tuple(str(t) for t in process_tables)
        if process_tables is not None
        else pg_apply.load_process_tables(inv_key)
    )
    writer = outbox_writer if outbox_writer is not None else (lambda **kw: pg_apply.write_outbox_entry(env=env_map, **kw))

    def _record_install_failure(reason: str) -> InstallResult:
        resolved_tables = pg_apply.resolve_real_learning_tables(
            preferred=tables_tuple,
            fallback_all=True,
        )
        logger.error(
            "[pg_mirror] hook_install_failed source=%s reason=%s table_count=%d",
            source,
            reason,
            len(resolved_tables),
        )
        recorded = _write_unmirrored_marker(
            writer=writer,
            source=source,
            reason=reason,
            process_tables=resolved_tables,
            entry_count=0,
            flush_prefix="unmirrored",
        )
        effective_reason = reason if resolved_tables else f"{reason}:no_real_learning_tables"
        return InstallResult(installed=False, reason=effective_reason, outbox_recorded=recorded)

    with _INSTALL_LOCK:
        target_mod = d1_module
        if target_mod is None:
            try:
                from services import d1_client as target_mod
            except Exception:
                return _record_install_failure("d1_client_import_failed")

        orig_post = getattr(target_mod, "_post", None)
        orig_post_raw = getattr(target_mod, "_post_raw", None)
        if not callable(orig_post) or not callable(orig_post_raw):
            return _record_install_failure("d1_client_transport_missing")

        learning_db_id = (env_map.get("CF_D1_LEARNING_DB_ID") or "").strip()
        if not learning_db_id:
            return _record_install_failure("learning_db_id_missing")

        if _ACTIVE_HOOK is not None and _ACTIVE_HOOK.d1_module is target_mod and getattr(orig_post, "_pg_mirror_wrapped", False):
            _ACTIVE_HOOK.source = source
            _ACTIVE_HOOK.learning_db_id = learning_db_id
            if tables_tuple:
                _ACTIVE_HOOK.process_tables = tables_tuple
            return InstallResult(installed=True, reason="already_installed", already_installed=True)

        # Unwrap if previously wrapped on a different runtime instance
        base_post = getattr(orig_post, "__wrapped__", orig_post)
        base_post_raw = getattr(orig_post_raw, "__wrapped__", orig_post_raw)

        effective_pin = (source != "controller:ml-controller") if pin_per_run is None else bool(pin_per_run)
        routing_state = _RoutingState(
            pin_per_run=effective_pin,
            error_ttl_seconds=routing_error_ttl_seconds,
            max_retries=routing_max_retries,
            retry_delay_seconds=routing_retry_delay_seconds,
            provider=routing_provider,
            clock=routing_clock,
        )
        runtime = _HookRuntime(
            source=source,
            learning_db_id=learning_db_id,
            process_tables=tables_tuple,
            routing=routing_state,
            conn_factory=conn_factory,
            translator=translator,
            outbox_writer=outbox_writer,
            breaker=breaker,
            orig_post=base_post,
            orig_post_raw=base_post_raw,
            d1_module=target_mod,
        )

        @functools.wraps(base_post)
        def wrapped_post(
            body: dict,
            timeout: float = 60.0,
            database_id: str | None = None,
            max_attempts: int | None = None,
        ) -> dict:
            kwargs: dict[str, Any] = {"timeout": timeout, "database_id": database_id}
            if max_attempts is not None:
                kwargs["max_attempts"] = max_attempts
            exec_body = body
            row_image_spec: RowImageSpec | None = None
            orig_had_ret = False
            pre_routing: tuple[str, bool] | None = None
            resolved_db = (database_id or getattr(target_mod, "CF_D1_DB_ID", "") or "").strip()
            if not _IN_HOOK.get() and resolved_db == runtime.learning_db_id:
                try:
                    exec_body, row_image_spec, orig_had_ret, pre_routing = _prepare_single_returning_body(body, runtime)
                except Exception as prep_exc:
                    logger.error(
                        "[pg_mirror] hook_post_row_image_prepare_failed source=%s error_type=%s",
                        runtime.source,
                        type(prep_exc).__name__,
                    )
                    exec_body = body
                    row_image_spec = None
                    orig_had_ret = False
                    pre_routing = None
            try:
                data = base_post(exec_body, **kwargs)
            except Exception as exc:
                if not _IN_HOOK.get():
                    try:
                        if resolved_db == runtime.learning_db_id:
                            touched_tables, write_count, is_write = _extract_single_write_intent(body)
                            if is_write and is_d1_commit_outcome_unknown(exc):
                                _record_d1_commit_unknown_marker(
                                    runtime,
                                    touched_tables=touched_tables,
                                    entry_count=write_count,
                                    exc=exc,
                                )
                    except Exception as guard_exc:
                        logger.error(
                            "[pg_mirror] d1_commit_unknown_guard_failed source=%s error_type=%s guard_error_type=%s",
                            runtime.source,
                            type(exc).__name__,
                            type(guard_exc).__name__,
                        )
                raise
            if _IN_HOOK.get():
                return data
            consume_prior = getattr(target_mod, "consume_last_post_prior_attempt_unknown", None)
            had_prior_unknown = bool(consume_prior()) if callable(consume_prior) else False
            try:
                if resolved_db != runtime.learning_db_id:
                    return data
                # Suggestion 1: classify write BEFORE touching KV routing (reads incur 0 KV calls).
                entries, is_ddl, oversized, changes_mismatches = _extract_single_write_entry(
                    body,
                    data,
                    row_image_spec=row_image_spec,
                    original_had_returning=orig_had_ret,
                )
                if not entries and not oversized and not changes_mismatches and not (had_prior_unknown and row_image_spec is not None):
                    return data
                mode, read_failed = pre_routing if pre_routing is not None else runtime.routing.current_mode()
                if read_failed:
                    ddl_tbls = (
                        list(pg_apply.extract_table_hints(entries[0]["sql"]) or ("__ddl_learning__",))
                        if is_ddl and entries
                        else []
                    )
                    _record_routing_failure_marker(runtime, [] if is_ddl else entries, ddl_tbls)
                    return data
                if mode != DUAL_WRITE_MODE:
                    return data
                if is_ddl and entries:
                    ddl_tables = list(pg_apply.extract_table_hints(entries[0]["sql"]) or ("__ddl_learning__",))
                    _dispatch_mirror(runtime, [], ddl_tables)
                else:
                    if entries or oversized or changes_mismatches:
                        _dispatch_mirror(
                            runtime,
                            entries,
                            [],
                            oversized_tables=oversized,
                            changes_mismatches=changes_mismatches,
                        )
                    if had_prior_unknown and row_image_spec is not None:
                        # CR r1 F4: D1 internal retry succeeded after an earlier unknown-outcome
                        # attempt (e.g. DELETE committed on attempt 1, retry returned 0 rows) ->
                        # emit table_dirty(d1_commit_unknown) so catch-up reconciles the table.
                        _record_d1_commit_unknown_marker(
                            runtime,
                            touched_tables=[row_image_spec.table],
                            entry_count=1,
                            exc=RuntimeError("d1_row_image_prior_attempt_unknown"),
                        )
            except Exception as hook_exc:
                logger.error(
                    "[pg_mirror] hook_post_mirror_failed source=%s error_type=%s",
                    runtime.source,
                    type(hook_exc).__name__,
                )
            return data

        @functools.wraps(base_post_raw)
        def wrapped_post_raw(
            body: dict,
            timeout: float = 60.0,
            database_id: str | None = None,
            max_attempts: int | None = None,
        ) -> dict:
            kwargs: dict[str, Any] = {"timeout": timeout, "database_id": database_id}
            if max_attempts is not None:
                kwargs["max_attempts"] = max_attempts
            exec_body = body
            rewritten_specs: dict[int, tuple[RowImageSpec, bool]] = {}
            pre_routing: tuple[str, bool] | None = None
            resolved_db = (database_id or getattr(target_mod, "CF_D1_DB_ID", "") or "").strip()
            if not _IN_HOOK.get() and resolved_db == runtime.learning_db_id:
                try:
                    exec_body, rewritten_specs, pre_routing = _prepare_batch_returning_body(body, runtime)
                except Exception as prep_exc:
                    logger.error(
                        "[pg_mirror] hook_post_raw_row_image_prepare_failed source=%s error_type=%s",
                        runtime.source,
                        type(prep_exc).__name__,
                    )
                    exec_body = body
                    rewritten_specs = {}
                    pre_routing = None
            try:
                data = base_post_raw(exec_body, **kwargs)
            except Exception as exc:
                if not _IN_HOOK.get():
                    try:
                        if resolved_db == runtime.learning_db_id:
                            touched_tables, write_count, has_write = _extract_batch_write_intent(body)
                            if has_write and is_d1_commit_outcome_unknown(exc):
                                _record_d1_commit_unknown_marker(
                                    runtime,
                                    touched_tables=touched_tables,
                                    entry_count=write_count,
                                    exc=exc,
                                )
                    except Exception as guard_exc:
                        logger.error(
                            "[pg_mirror] d1_commit_unknown_guard_failed source=%s error_type=%s guard_error_type=%s",
                            runtime.source,
                            type(exc).__name__,
                            type(guard_exc).__name__,
                        )
                raise
            if _IN_HOOK.get():
                return data
            consume_prior_raw = getattr(target_mod, "consume_last_post_prior_attempt_unknown", None)
            had_prior_unknown_raw = bool(consume_prior_raw()) if callable(consume_prior_raw) else False
            try:
                if resolved_db != runtime.learning_db_id:
                    return data
                # Suggestion 1: extract write entries BEFORE touching KV routing.
                entries, ddl_tables, oversized, changes_mismatches = _extract_batch_write_entries(
                    body,
                    data,
                    rewritten_specs=rewritten_specs,
                )
                if not entries and not ddl_tables and not oversized and not changes_mismatches and not (had_prior_unknown_raw and rewritten_specs):
                    return data
                mode, read_failed = pre_routing if pre_routing is not None else runtime.routing.current_mode()
                if read_failed:
                    _record_routing_failure_marker(runtime, entries, ddl_tables)
                    return data
                if mode != DUAL_WRITE_MODE:
                    return data
                if entries or ddl_tables or oversized or changes_mismatches:
                    _dispatch_mirror(
                        runtime,
                        entries,
                        ddl_tables,
                        oversized_tables=oversized,
                        changes_mismatches=changes_mismatches,
                    )
                if had_prior_unknown_raw and rewritten_specs:
                    ri_tables = list(dict.fromkeys(spec.table for spec, _ in rewritten_specs.values()))
                    _record_d1_commit_unknown_marker(
                        runtime,
                        touched_tables=ri_tables,
                        entry_count=len(rewritten_specs),
                        exc=RuntimeError("d1_row_image_prior_attempt_unknown"),
                    )
            except Exception as hook_exc:
                logger.error(
                    "[pg_mirror] hook_post_raw_mirror_failed source=%s error_type=%s",
                    runtime.source,
                    type(hook_exc).__name__,
                )
            return data

        setattr(wrapped_post, "_pg_mirror_wrapped", True)
        setattr(wrapped_post_raw, "_pg_mirror_wrapped", True)
        target_mod._post = wrapped_post
        target_mod._post_raw = wrapped_post_raw
        _ACTIVE_HOOK = runtime
        return InstallResult(installed=True, reason="installed")


def uninstall(d1_module: Any = None) -> None:
    """Restore original `d1_client._post` and `_post_raw` (for tests)."""
    global _ACTIVE_HOOK
    with _INSTALL_LOCK:
        target_mod = d1_module or (_ACTIVE_HOOK.d1_module if _ACTIVE_HOOK is not None else None)
        if target_mod is not None:
            for attr in ("_post", "_post_raw"):
                current = getattr(target_mod, attr, None)
                if current is not None and getattr(current, "_pg_mirror_wrapped", False):
                    setattr(target_mod, attr, getattr(current, "__wrapped__", current))
        _ACTIVE_HOOK = None


def is_installed(d1_module: Any = None) -> bool:
    """Return True when both `_post` and `_post_raw` on d1_client are hook wrappers."""
    target_mod = d1_module
    if target_mod is None:
        from services import d1_client as target_mod
    return bool(
        getattr(getattr(target_mod, "_post", None), "_pg_mirror_wrapped", False)
        and getattr(getattr(target_mod, "_post_raw", None), "_pg_mirror_wrapped", False)
    )


def record_unmirrored_modal_dispatch(
    process_key: str,
    *,
    process_tables: Sequence[str] | None = None,
    routing_provider: Callable[[], Any] | None = None,
    outbox_writer: Callable[..., bool] | None = None,
    env: Mapping[str, str] | None = None,
) -> bool:
    """Record an `unmirrored_context` table_dirty marker on the caller when dispatching
    a workload to Modal (which never mounts `pg_mirror/`).

    F4: reads the process table list from S1-0 `learning_writer_inventory.json`.
    If the workload has zero learning tables in S1-0 (e.g. strategy mining writes only
    to research/ops D1), returns False immediately with zero KV/D1 calls.
    """
    tables = (
        tuple(str(t) for t in process_tables if t)
        if process_tables is not None
        else pg_apply.load_process_tables(process_key)
    )
    if not tables:
        return False

    if routing_provider is not None:
        mode, read_failed = _RoutingState(pin_per_run=False, provider=routing_provider).current_mode()
    elif _ACTIVE_HOOK is not None:
        mode, read_failed = _ACTIVE_HOOK.routing.current_mode()
    else:
        mode, read_failed = _RoutingState(pin_per_run=False).current_mode()

    if not read_failed and mode != DUAL_WRITE_MODE:
        return False

    writer = outbox_writer or pg_apply.write_outbox_entry
    token = _IN_HOOK.set(True)
    try:
        return bool(
            writer(
                flush_id=f"unmirrored-modal-{uuid.uuid4()}",
                source=process_key,
                kind="table_dirty",
                tables=tables,
                entry_count=0,
                error_class="unmirrored_context",
                payload=None,
                env=env,
            )
        )
    except Exception:
        logger.error(
            "pg_mirror_modal_unmirrored_marker_failed source=%s table_count=%d",
            process_key,
            len(tables),
        )
        return False
    finally:
        _IN_HOOK.reset(token)
