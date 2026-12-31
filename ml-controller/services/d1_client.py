"""
d1_client.py — Direct Cloudflare D1 REST API client
2026-04-07 Phase 1.6 (Cloud Run version)

跟 ml-service 版相同邏輯，差別在於 Cloud Run 已有 CF env vars，不需要 Modal secret
Required env vars (Cloud Run env):
  CF_API_TOKEN
  CF_ACCOUNT_ID
  CF_D1_DB_ID
"""
from __future__ import annotations
import json
import os
import logging
import random
import re
import time
import types
from typing import Any, Optional
from contextlib import contextmanager
from contextvars import ContextVar

from services.allocator_contract_guard import allocator_contract_guard_enabled

try:
    import httpx
except ModuleNotFoundError:  # allow pure domain tests to import services without HTTP deps
    httpx = None

_READ_HTTP = ContextVar('d1_read_http', default=None)
_LAST_POST_PRIOR_ATTEMPT_UNKNOWN: ContextVar[bool] = ContextVar('d1_last_post_prior_attempt_unknown', default=False)


def consume_last_post_prior_attempt_unknown() -> bool:
    """Return & reset whether the immediately preceding `_post`/`_post_raw` succeeded after an unknown-outcome retry."""
    val = bool(_LAST_POST_PRIOR_ATTEMPT_UNKNOWN.get())
    _LAST_POST_PRIOR_ATTEMPT_UNKNOWN.set(False)
    return val


@contextmanager
def read_connection_scope():
    if httpx is None or _READ_HTTP.get() is not None:
        yield
        return
    with httpx.Client() as client:
        token = _READ_HTTP.set(client)
        try:
            yield
        finally:
            _READ_HTTP.reset(token)


logger = logging.getLogger(__name__)
_POOLED_HTTP: dict[int, Any] = {}
_READ_ONLY_SQL_MUTATION = re.compile(
    r"\b(alter|attach|create|delete|detach|drop|insert|replace|truncate|update|vacuum)\b", re.IGNORECASE)


def pooled_http_client(module: Any = None) -> Any:
    """PERF-D4: one keep-alive httpx.Client per process for idempotent reads.

    None when the given httpx module is absent or replaced (test stubs keep their
    own transport). Writes never reuse it: a stale keep-alive connection must not
    turn into a retried, possibly double-applied mutation."""
    module = httpx if module is None else module
    if not isinstance(module, types.ModuleType):
        return None
    pid = os.getpid()  # a forked child must not share the parent's sockets
    client = _POOLED_HTTP.get(pid)
    if client is None:
        client = _POOLED_HTTP.setdefault(pid, module.Client())
    return client


def _read_only_body(body: dict) -> bool:
    sql = body.get("sql")
    return (isinstance(sql, str) and _first_sql_token(sql) in {"select", "with", "explain"}
            and not _READ_ONLY_SQL_MUTATION.search(sql))


class WorkerD1BatchValidationError(RuntimeError):
    """Worker rejected the batch contract; raw REST must not bypass it."""

class D1DurableBatchRetryRequired(RuntimeError):
    """Both true batch transports failed; the owning job must retry idempotently."""


CF_API_TOKEN  = os.environ.get("CF_API_TOKEN", "")
CF_ACCOUNT_ID = os.environ.get("CF_ACCOUNT_ID", "")
CF_D1_DB_ID   = os.environ.get("CF_D1_DB_ID", "")
WORKER_URL = os.environ.get("STOCKVISION_WORKER_URL", "").strip()
STRATEGY_MINING_D1_WORKER_ONLY = os.environ.get(
    "STRATEGY_MINING_D1_WORKER_ONLY", ""
).strip().lower() in {"1", "true", "yes", "on"}
WORKER_AUTH = (
    os.environ.get("STRATEGY_MINING_CALLBACK_TOKEN", "").strip()
    if STRATEGY_MINING_D1_WORKER_ONLY
    else os.environ.get("STOCKVISION_AUTH_TOKEN", "").strip()
)
MAX_D1_RETRIES = int(os.environ.get("D1_CLIENT_MAX_RETRIES", "3"))
MAX_D1_OVERLOAD_RETRIES = 8


def _env_truthy(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes", "on"}


def _first_sql_token(sql: str) -> str:
    text = (sql or "").strip()
    while text.startswith("--"):
        line_end = text.find("\n")
        if line_end < 0:
            return ""
        text = text[line_end + 1 :].strip()
    return (text.split(None, 1)[0] if text else "").lower()


def _is_mutating_sql(sql: str) -> bool:
    return _first_sql_token(sql) in {
        "alter",
        "create",
        "delete",
        "drop",
        "insert",
        "replace",
        "truncate",
        "update",
        "vacuum",
    }


def _noop_write_meta(changes: int = 1) -> dict:
    changes = max(0, int(changes or 0))
    return {
        "changes": changes,
        "rows_written": changes,
        "duration": 0,
        "timings": {"sql_duration_ms": 0},
        "allocator_contract_noop": True,
    }


def _check_env(database_id: str | None = None):
    resolved_database_id = (database_id or CF_D1_DB_ID).strip()
    missing = [k for k, v in [
        ("CF_API_TOKEN", CF_API_TOKEN),
        ("CF_ACCOUNT_ID", CF_ACCOUNT_ID),
        ("CF_D1_DB_ID", resolved_database_id),
    ] if not v]
    if missing:
        raise RuntimeError(
            f"Missing env vars for D1 client: {missing}. Set in Cloud Run env."
        )


def _sleep_before_retry(attempt: int) -> None:
    delay = min(0.5 * (2 ** attempt), 4.0) + random.uniform(0.0, 0.25)
    time.sleep(delay)


# Cloudflare D1 storage-limit substrings (A0-6 / Card #200):
# - Official Cloudflare debug-d1 strings [verified]
# - SQLite engine fallback substrings [inferred]
# Hard rule: NEVER classify capacity exhaustion by generic code == 7500 alone.
D1_CAPACITY_EXHAUSTED_OFFICIAL_SUBSTRINGS: tuple[str, ...] = (
    "exceeded maximum db size",
    "maximum account storage limit",
)
D1_CAPACITY_EXHAUSTED_SQLITE_INFERRED_SUBSTRINGS: tuple[str, ...] = (
    "sqlite_full",
    "database or disk is full",
)
D1_CAPACITY_EXHAUSTED_SUBSTRINGS: tuple[str, ...] = (
    *D1_CAPACITY_EXHAUSTED_OFFICIAL_SUBSTRINGS,
    *D1_CAPACITY_EXHAUSTED_SQLITE_INFERRED_SUBSTRINGS,
)


def is_d1_capacity_exhausted_text(text: str | None) -> bool:
    lowered = (text or "").lower()
    return any(sub in lowered for sub in D1_CAPACITY_EXHAUSTED_SUBSTRINGS)


def is_d1_capacity_exhausted_error(error: BaseException | None) -> bool:
    """True only when an explicit D1/SQLite capacity substring appears in the error chain."""
    seen: set[int] = set()
    current = error
    while current is not None and id(current) not in seen:
        if is_d1_capacity_exhausted_text(str(current)):
            return True
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return False


def _is_retryable_d1_response(status_code: int, text: str) -> bool:
    if is_d1_capacity_exhausted_text(text):
        return False
    if status_code == 401:
        try:
            payload = json.loads(text or "{}")
        except (TypeError, ValueError):
            return False
        errors = payload.get("errors") if isinstance(payload, dict) else None
        return isinstance(errors, list) and any(
            isinstance(error, dict) and error.get("code") == 10000
            for error in errors
        )
    if status_code in {429, 500, 502, 503, 504}:
        return True
    lowered = (text or "").lower()
    return "d1 db is overloaded" in lowered or "requests queued for too long" in lowered


def _response_excerpt(resp, fallback: str) -> str:
    """First 200 characters of the response body (the error code tells D1 7429 from an API limit).

    Only the response body: never request headers. A token echoed back is masked anyway.
    """
    text = getattr(resp, "text", None)
    body = text if isinstance(text, str) and text else fallback or ""
    if CF_API_TOKEN:
        body = body.replace(CF_API_TOKEN, "[redacted]")
    return body[:200].replace("\n", " ")


def _retry_d1_response(resp, attempt: int, error_text: str) -> bool:
    """Give a congested D1 queue time to drain; other errors keep their budget."""
    overloaded = resp.status_code == 429 or any(term in error_text.lower() for term in
        ("d1 db is overloaded", "requests queued for too long"))
    limit = MAX_D1_OVERLOAD_RETRIES if overloaded else MAX_D1_RETRIES
    if attempt >= limit or not _is_retryable_d1_response(resp.status_code, error_text):
        return False
    if overloaded:
        delay = min(2.0 * 2 ** attempt, 30.0) + random.uniform(0.0, 1.0)
        try:
            retry_after = float(getattr(resp, "headers", {}).get("Retry-After", "0"))
            if 0 <= retry_after <= 120:
                delay = max(delay, retry_after)
        except (TypeError, ValueError):
            pass
        logger.warning("[d1_client] D1 overloaded retry=%s delay_s=%.2f http=%s body=%s",
                       attempt + 1, delay, resp.status_code, _response_excerpt(resp, error_text))
        time.sleep(delay)
    else:
        _sleep_before_retry(attempt)
    return True


# Exact messages _post/_post_raw raise after their retry budget for the same
# transient classes as _is_retryable_d1_response (auth flakes excluded).
_TRANSIENT_D1_ERROR = re.compile(
    r'D1 (?:raw )?request (?:failed: (?:network error: |HTTP (?:429|500|502|503|504): )'
    r'|unsuccessful: .*(?:d1 db is overloaded|requests queued for too long))',
    re.IGNORECASE | re.DOTALL)


def is_transient_d1_error(error: BaseException | None) -> bool:
    """True only for this client's exhausted transient errors, directly or as an explicit cause.

    Permanent D1 storage capacity exhaustion is never classified as transient.
    """
    if is_d1_capacity_exhausted_error(error):
        return False
    seen = set()
    while error is not None and id(error) not in seen:
        if isinstance(error, RuntimeError) and _TRANSIENT_D1_ERROR.match(str(error)):
            return True
        seen.add(id(error))
        error = error.__cause__
    return False


def _attempt_commit_outcome_unknown(resp) -> bool:
    """True if a retried non-success HTTP response could already have committed SQL on D1.

    HTTP 401 (rejected at API auth before D1) and HTTP 429 (rate-limited before execution)
    do not mark prior attempts unknown; HTTP 408 / 5xx / ambiguous 200 failures do.
    """
    code = getattr(resp, "status_code", 0)
    if code in {401, 429}:
        return False
    return code == 408 or code >= 500 or code == 200


def _attach_prior_unknown(err: BaseException, prior_attempt_unknown: bool) -> BaseException:
    if prior_attempt_unknown:
        setattr(err, "d1_prior_attempt_unknown", True)
    return err


def _post(
    body: dict,
    timeout: float = 60.0,
    database_id: str | None = None,
    max_attempts: int | None = None,
) -> dict:
    """Internal: POST to D1 /query endpoint, return parsed JSON.

    `max_attempts` (default: the retry budget) caps attempts for latency-bounded callers;
    with 1 a failure raises immediately without retry sleeps.
    """
    resolved_database_id = (database_id or CF_D1_DB_ID).strip()
    _check_env(resolved_database_id)
    if httpx is None:
        raise RuntimeError("D1 request failed: httpx not installed")
    url = (
        f"https://api.cloudflare.com/client/v4/accounts/{CF_ACCOUNT_ID}"
        f"/d1/database/{resolved_database_id}/query"
    )
    headers = {
        "Authorization": f"Bearer {CF_API_TOKEN}",
        "Content-Type": "application/json",
    }
    last_error: RuntimeError | None = None
    prior_attempt_unknown = False
    _LAST_POST_PRIOR_ATTEMPT_UNKNOWN.set(False)
    capped = max_attempts is not None
    effective_max_attempts = (
        max(1, int(max_attempts))
        if capped
        else max(1, MAX_D1_RETRIES + 1, MAX_D1_OVERLOAD_RETRIES + 1)
    )

    for attempt in range(effective_max_attempts):
        final = capped and attempt + 1 >= effective_max_attempts
        started = time.monotonic()
        try:
            transport = _READ_HTTP.get() or (_read_only_body(body) and pooled_http_client()) or httpx
            resp = transport.post(url, headers=headers, json=body, timeout=timeout)
        except httpx.RequestError as e:
            if _READ_HTTP.get() is not None:
                logger.warning("[d1_client] scoped_read_transport_retry attempt=%d elapsed_s=%.3f error_type=%s",
                               attempt + 1, time.monotonic() - started, type(e).__name__)
            last_error = RuntimeError(f"D1 request failed: network error: {e}")
            if attempt < MAX_D1_RETRIES and not final:
                prior_attempt_unknown = True
                _sleep_before_retry(attempt)
                continue
            raise _attach_prior_unknown(last_error, prior_attempt_unknown) from e

        elapsed = time.monotonic() - started
        if _READ_HTTP.get() is not None and elapsed >= 5.0:
            # Transport telemetry only: no SQL, parameters, body, URL or secrets.
            logger.warning("[d1_client] scoped_read_slow attempt=%d elapsed_s=%.3f http=%d bytes=%d",
                           attempt + 1, elapsed, resp.status_code, len(resp.content))
        if resp.status_code != 200:
            last_error = RuntimeError(f"D1 request failed: HTTP {resp.status_code}: {resp.text[:300]}")
            if not final and _retry_d1_response(resp, attempt, resp.text):
                if _attempt_commit_outcome_unknown(resp):
                    prior_attempt_unknown = True
                continue
            raise _attach_prior_unknown(last_error, prior_attempt_unknown)

        data = resp.json()
        if not data.get("success"):
            error_text = str(data.get("errors", data))
            last_error = RuntimeError(f"D1 request unsuccessful: {data.get('errors', data)}")
            if not final and _retry_d1_response(resp, attempt, error_text):
                if _attempt_commit_outcome_unknown(resp):
                    prior_attempt_unknown = True
                continue
            raise _attach_prior_unknown(last_error, prior_attempt_unknown)
        _LAST_POST_PRIOR_ATTEMPT_UNKNOWN.set(prior_attempt_unknown)
        return data

    raise _attach_prior_unknown(
        last_error or RuntimeError("D1 request failed: exhausted retries"),
        prior_attempt_unknown,
    )


def _post_raw(body: dict, timeout: float = 60.0, database_id: str | None = None,
              max_attempts: int | None = None) -> dict:
    """Internal: POST to D1 /raw endpoint.

    /raw supports a true batch body and avoids the legacy per-statement HTTP
    fallback when the Worker internal batch route is unavailable.

    `max_attempts` (default: the retry budget) caps the attempts for a caller that must give up quickly;
    with 1 a failure raises at once, without a retry sleep.
    """
    resolved_database_id = (database_id or CF_D1_DB_ID).strip()
    _check_env(resolved_database_id)
    if httpx is None:
        raise RuntimeError("D1 raw request failed: httpx not installed")
    url = (
        f"https://api.cloudflare.com/client/v4/accounts/{CF_ACCOUNT_ID}"
        f"/d1/database/{resolved_database_id}/raw"
    )
    headers = {
        "Authorization": f"Bearer {CF_API_TOKEN}",
        "Content-Type": "application/json",
    }
    last_error: RuntimeError | None = None
    prior_attempt_unknown = False
    _LAST_POST_PRIOR_ATTEMPT_UNKNOWN.set(False)
    capped = max_attempts is not None
    max_attempts = (max(1, int(max_attempts)) if capped
                    else max(1, MAX_D1_RETRIES + 1, MAX_D1_OVERLOAD_RETRIES + 1))

    for attempt in range(max_attempts):
        final = capped and attempt + 1 >= max_attempts
        started = time.monotonic()
        try:
            resp = (_READ_HTTP.get() or httpx).post(url, headers=headers, json=body, timeout=timeout)
        except httpx.RequestError as e:
            if _READ_HTTP.get() is not None:
                logger.warning("[d1_client] scoped_raw_transport_retry attempt=%d elapsed_s=%.3f error_type=%s",
                               attempt + 1, time.monotonic() - started, type(e).__name__)
            last_error = RuntimeError(f"D1 raw request failed: network error: {e}")
            if attempt < MAX_D1_RETRIES and not final:
                prior_attempt_unknown = True
                _sleep_before_retry(attempt)
                continue
            raise _attach_prior_unknown(last_error, prior_attempt_unknown) from e

        elapsed = time.monotonic() - started
        if _READ_HTTP.get() is not None and elapsed >= 1.0:
            # No SQL, parameters, response body, URLs or credentials in telemetry.
            logger.warning("[d1_client] scoped_raw_slow attempt=%d elapsed_s=%.3f http=%d bytes=%d",
                           attempt + 1, elapsed, resp.status_code, len(resp.content))
        if resp.status_code != 200:
            last_error = RuntimeError(f"D1 raw request failed: HTTP {resp.status_code}: {resp.text[:300]}")
            if not final and _retry_d1_response(resp, attempt, resp.text):
                if _attempt_commit_outcome_unknown(resp):
                    prior_attempt_unknown = True
                continue
            raise _attach_prior_unknown(last_error, prior_attempt_unknown)

        data = resp.json()
        if not data.get("success"):
            error_text = str(data.get("errors", data))
            last_error = RuntimeError(f"D1 raw request unsuccessful: {data.get('errors', data)}")
            if not final and _retry_d1_response(resp, attempt, error_text):
                if _attempt_commit_outcome_unknown(resp):
                    prior_attempt_unknown = True
                continue
            raise _attach_prior_unknown(last_error, prior_attempt_unknown)
        _LAST_POST_PRIOR_ATTEMPT_UNKNOWN.set(prior_attempt_unknown)
        return data

    raise _attach_prior_unknown(
        last_error or RuntimeError("D1 raw request failed: exhausted retries"),
        prior_attempt_unknown,
    )


def read_raw_batch(requests: list[dict], *, database_id: str, timeout: float = 60.0,
                   max_attempts: int | None = None, domain: str | None = None) -> list[list[dict]]:
    """One complete UI source recheck; malformed/partial results fail closed. `max_attempts` as _post_raw."""
    if not requests:
        return []
    from services.pg_d1_adapter import pg_read_raw_batch, resolve_pg_domain_if_routed
    pg_domain = resolve_pg_domain_if_routed(database_id=database_id, domain=domain, entry_hint="d1_client.read_raw_batch")
    if pg_domain is not None:
        return pg_read_raw_batch(pg_domain, requests, timeout=timeout)
    capped = {} if max_attempts is None else {'max_attempts': max_attempts}
    data = _post_raw({'batch': requests}, timeout=timeout, database_id=database_id, **capped)
    results = data.get('result')
    if not isinstance(results, list) or len(results) != len(requests):
        raise RuntimeError('d1_read_batch_incomplete')
    output = []
    for item in results:
        packet = item.get('results')
        if item.get('success') is not True or not isinstance(packet, dict):
            raise RuntimeError('d1_read_batch_failed')
        columns, rows = packet.get('columns'), packet.get('rows')
        if (not isinstance(columns, list) or not all(isinstance(c, str) for c in columns)
                or len(set(columns)) != len(columns) or not isinstance(rows, list)
                or any(not isinstance(row, list) or len(row) != len(columns) for row in rows)):
            raise RuntimeError('d1_read_batch_shape_invalid')
        output.append([dict(zip(columns, row)) for row in rows])
    return output


def query(
    sql: str,
    params: list[Any] | None = None,
    timeout: float = 60.0,
    *,
    database_id: str | None = None,
    domain: str | None = None,
) -> list[dict]:
    if allocator_contract_guard_enabled() and _is_mutating_sql(sql):
        logger.warning("[AllocatorContractGuard] D1 mutation passed to query() was no-op: %s", _first_sql_token(sql))
        return []
    """Read query — returns list of row dicts."""
    if STRATEGY_MINING_D1_WORKER_ONLY:
        result = _worker_strategy_mining_statement(sql, params or [], timeout=timeout)
        return result.get("results", []) or []
    from services.pg_d1_adapter import pg_query, resolve_pg_domain_if_routed
    pg_domain = resolve_pg_domain_if_routed(
        database_id=database_id or CF_D1_DB_ID,
        domain=domain,
        entry_hint="d1_client.query",
    )
    if pg_domain is not None:
        return pg_query(pg_domain, sql, params, timeout=timeout)
    body: dict = {"sql": sql}
    if params:
        body["params"] = params
    data = _post(body, timeout=timeout) if database_id is None else _post(body, timeout=timeout, database_id=database_id)
    result_list = data.get("result", [])
    if not result_list:
        return []
    return result_list[0].get("results", []) or []


def execute(
    sql: str,
    params: list[Any] | None = None,
    timeout: float = 60.0,
    *,
    database_id: str | None = None,
    domain: str | None = None,
    max_attempts: int | None = None,
) -> dict:
    """
    Write statement (INSERT/UPDATE/DELETE) — returns meta dict.
    CF D1 REST API uses same /query endpoint for read & write.

    Returns:
        {
          'success': True,
          'meta': {'changes': int, 'last_row_id': int, 'duration': float, ...},
          'results': []  # empty for write
        }
    """
    if allocator_contract_guard_enabled():
        logger.warning("[AllocatorContractGuard] D1 execute() no-op: %s", _first_sql_token(sql))
        return {"success": True, "meta": _noop_write_meta(1), "results": []}
    if STRATEGY_MINING_D1_WORKER_ONLY:
        result = _worker_strategy_mining_statement(sql, params or [], timeout=timeout)
        return {
            "success": bool(result.get("success", True)),
            "meta": result.get("meta", {}) or {},
            "results": result.get("results", []) or [],
        }
    from services.pg_d1_adapter import pg_execute, resolve_pg_domain_if_routed
    pg_domain = resolve_pg_domain_if_routed(
        database_id=database_id or CF_D1_DB_ID,
        domain=domain,
        entry_hint="d1_client.execute",
    )
    if pg_domain is not None:
        return pg_execute(pg_domain, sql, params, timeout=timeout)
    body: dict = {"sql": sql}
    if params:
        body["params"] = params
    post_kwargs: dict[str, Any] = {"timeout": timeout}
    if database_id is not None:
        post_kwargs["database_id"] = database_id
    if max_attempts is not None:
        post_kwargs["max_attempts"] = max_attempts
    data = _post(body, **post_kwargs)
    result_list = data.get("result", [])
    if not result_list:
        return {"success": True, "meta": {}}
    return {
        "success": True,
        "meta": result_list[0].get("meta", {}),
        "results": result_list[0].get("results", []),
    }


def batch_execute(
    statements: list[tuple[str, list[Any]]],
    timeout: float = 30.0,
    chunk_size: int = 250,
    *,
    database_id: str | None = None,
    domain: str | None = None,
) -> dict:
    """Execute multiple INSERT/UPDATE/DELETE statements.

    Prefer the Worker internal D1 binding endpoint, which uses `env.DB.batch()`
    and is a real Cloudflare-side batch. The D1 raw batch endpoint is the
    secondary transport. Both failures are surfaced for durable job retry;
    production never degrades into per-statement HTTP writes.

    Args:
        statements: list of (sql, params) tuples
        timeout: per-statement timeout

    Returns:
        {'total': N, 'success_count': K, 'error_count': E, 'changes_total': M}
    """
    if not statements:
        return {"total": 0, "success_count": 0, "error_count": 0, "changes_total": 0}

    if allocator_contract_guard_enabled():
        total = len(statements)
        logger.warning("[AllocatorContractGuard] D1 batch_execute() no-op statements=%s", total)
        return {
            "total": total,
            "success_count": total,
            "error_count": 0,
            "changes_total": total,
            "first_error": None,
            "partial_failure": False,
            "mode": "allocator_contract_noop",
            "rows_written_total": total,
            "sql_duration_ms_total": 0,
        }

    if not STRATEGY_MINING_D1_WORKER_ONLY:
        from services.pg_d1_adapter import pg_batch_execute, resolve_pg_domain_if_routed
        pg_domain = resolve_pg_domain_if_routed(
            database_id=database_id or CF_D1_DB_ID,
            domain=domain,
            entry_hint="d1_client.batch_execute",
        )
        if pg_domain is not None:
            return pg_batch_execute(pg_domain, statements, timeout=timeout, atomic=False)

    worker_error: RuntimeError | None = None
    if WORKER_URL and WORKER_AUTH:
        try:
            return _worker_batch_execute(statements, timeout=timeout, chunk_size=chunk_size)
        except WorkerD1BatchValidationError:
            raise
        except RuntimeError as e:
            worker_error = e
            action = "failing closed" if STRATEGY_MINING_D1_WORKER_ONLY else "falling back to D1 raw batch"
            logger.warning("[d1_client] worker batch failed, %s: %s", action, e)

    if STRATEGY_MINING_D1_WORKER_ONLY:
        detail = f"worker={worker_error or 'not_configured'}; worker_only=true; statements={len(statements)}"
        raise D1DurableBatchRetryRequired(detail) from worker_error

    try:
        if database_id is None:
            return _raw_batch_execute(statements, timeout=timeout, chunk_size=chunk_size)
        return _raw_batch_execute(statements, timeout=timeout, chunk_size=chunk_size, database_id=database_id)
    except RuntimeError as e:
        detail = (
            f"worker={worker_error or 'not_configured'}; raw={e}; "
            f"statements={len(statements)}"
        )
        logger.error("[d1_client] durable batch retry required: %s", detail)
        raise D1DurableBatchRetryRequired(detail) from e


def atomic_batch_execute(
    statements: list[tuple[str, list[Any]]],
    timeout: float = 30.0,
    *,
    database_id: str | None = None,
    domain: str | None = None,
) -> dict:
    """Execute one fail-closed D1 batch without per-statement fallback.

    Promotion pointers must move as one cohort. The ordinary batch helper is
    intentionally resilient across the Worker and raw D1 batch transports,
    but neither path falls back to independent per-statement REST writes.
    """
    if not statements:
        return {
            "total": 0,
            "success_count": 0,
            "error_count": 0,
            "changes_total": 0,
            "mode": "atomic_empty",
            "atomic": True,
        }
    if len(statements) > 500:
        raise RuntimeError(f"Atomic D1 batch exceeds 500 statements: {len(statements)}")
    if STRATEGY_MINING_D1_WORKER_ONLY and len(statements) > 100:
        raise RuntimeError("Atomic strategy mining gateway batch exceeds 100 statements")
    if allocator_contract_guard_enabled():
        raise RuntimeError("Atomic D1 batch cannot run while allocator contract guard is enabled")

    if not STRATEGY_MINING_D1_WORKER_ONLY:
        from services.pg_d1_adapter import pg_batch_execute, resolve_pg_domain_if_routed
        pg_domain = resolve_pg_domain_if_routed(
            database_id=database_id or CF_D1_DB_ID,
            domain=domain,
            entry_hint="d1_client.atomic_batch_execute",
        )
        if pg_domain is not None:
            return pg_batch_execute(pg_domain, statements, timeout=timeout, atomic=True)

    if not WORKER_URL or not WORKER_AUTH:
        raise RuntimeError("Atomic D1 batch requires the Worker D1 binding endpoint")

    result = _worker_batch_execute(
        statements,
        timeout=timeout,
        chunk_size=len(statements),
    )
    if (
        int(result.get("success_count") or 0) != len(statements)
        or int(result.get("error_count") or 0) != 0
        or bool(result.get("partial_failure"))
    ):
        raise RuntimeError(f"Atomic D1 batch did not fully commit: {result}")
    return {**result, "atomic": True}


def _raw_batch_execute(
    statements: list[tuple[str, list[Any]]],
    timeout: float = 30.0,
    chunk_size: int = 250,
    database_id: str | None = None,
) -> dict:
    if not statements:
        return {"total": 0, "success_count": 0, "error_count": 0, "changes_total": 0, "mode": "d1_raw_batch"}

    total = 0
    success_count = 0
    error_count = 0
    changes_total = 0
    first_error: str | None = None
    rows_read_total = 0
    rows_written_total = 0
    sql_duration_ms_total = 0.0
    chunk = max(1, min(int(chunk_size or 250), 500))

    for i in range(0, len(statements), chunk):
        part = statements[i:i + chunk]
        data = _post_raw(
            {
                "batch": [
                    {"sql": sql, "params": params or []}
                    for sql, params in part
                ]
            },
            timeout=timeout,
            database_id=database_id,
        )
        results = data.get("result") or []
        total += len(part)
        for idx, item in enumerate(results):
            if item.get("success", True):
                success_count += 1
            else:
                error_count += 1
                if first_error is None:
                    first_error = str(item)
            meta = item.get("meta") or {}
            changes_total += int(meta.get("changes") or 0)
            rows_read_total += int(meta.get("rows_read") or 0)
            rows_written_total += int(meta.get("rows_written") or 0)
            timings = meta.get("timings") or {}
            sql_duration_ms_total += float(timings.get("sql_duration_ms") or meta.get("duration") or 0)
        if len(results) < len(part):
            missing = len(part) - len(results)
            error_count += missing
            if first_error is None:
                first_error = f"D1 raw batch returned {len(results)}/{len(part)} result items"

    return {
        "total": total,
        "success_count": success_count,
        "error_count": error_count,
        "changes_total": changes_total,
        "first_error": first_error,
        "partial_failure": error_count > 0 and success_count > 0,
        "mode": "d1_raw_batch",
        "chunk_size": chunk,
        "chunk_count": (len(statements) + chunk - 1) // chunk,
        "rows_read_total": rows_read_total,
        "rows_written_total": rows_written_total,
        "sql_duration_ms_total": round(sql_duration_ms_total, 3),
    }


def _worker_batch_execute(
    statements: list[tuple[str, list[Any]]],
    timeout: float = 30.0,
    chunk_size: int = 250,
) -> dict:
    if not statements:
        return {"total": 0, "success_count": 0, "error_count": 0, "changes_total": 0, "mode": "worker_d1_batch"}
    if httpx is None:
        raise RuntimeError("Worker D1 batch failed: httpx not installed")

    path = (
        "/api/internal/strategy-mining/d1"
        if STRATEGY_MINING_D1_WORKER_ONLY
        else "/api/internal/d1/batch"
    )
    url = f"{WORKER_URL.rstrip('/')}{path}"
    headers = {
        "Authorization": f"Bearer {WORKER_AUTH}",
        "Content-Type": "application/json",
    }

    total = 0
    success_count = 0
    error_count = 0
    changes_total = 0
    first_error: str | None = None
    chunk = max(1, min(int(chunk_size or 250), 100 if STRATEGY_MINING_D1_WORKER_ONLY else 500))

    for i in range(0, len(statements), chunk):
        part = statements[i:i + chunk]
        body = {
            "statements": [{"sql": sql, "params": params or []} for sql, params in part],
            "max_statements": chunk,
        }
        try:
            resp = httpx.post(url, headers=headers, json=body, timeout=timeout)
        except httpx.RequestError as e:
            raise RuntimeError(f"Worker D1 batch failed: network error: {e}") from e
        if resp.status_code in {400, 422}:
            raise WorkerD1BatchValidationError(
                f"Worker D1 batch validation failed: HTTP {resp.status_code}: {resp.text[:300]}"
            )
        if resp.status_code != 200:
            raise RuntimeError(f"Worker D1 batch failed: HTTP {resp.status_code}: {resp.text[:300]}")
        data = resp.json()
        if not data.get("ok"):
            raise RuntimeError(f"Worker D1 batch unsuccessful: {data}")
        if STRATEGY_MINING_D1_WORKER_ONLY and (
            data.get("total") != len(part)
            or data.get("success_count") != len(part)
            or data.get("error_count") != 0
            or len(data.get("results") or []) != len(part)
            or any(item.get("success") is not True for item in data.get("results", []))
        ):
            raise RuntimeError("Strategy mining gateway incomplete batch acknowledgement")
        total += int(data["total"]) if data.get("total") is not None else len(part)
        success_count += int(data["success_count"]) if data.get("success_count") is not None else len(part)
        error_count += int(data.get("error_count") or 0)
        changes_total += int(data.get("changes_total") or 0)
        if data.get("first_error") and first_error is None:
            first_error = str(data["first_error"])

    return {
        "total": total,
        "success_count": success_count,
        "error_count": error_count,
        "changes_total": changes_total,
        "first_error": first_error,
        "partial_failure": error_count > 0 and success_count > 0,
        "mode": "worker_d1_batch",
        "chunk_size": chunk,
    }


def _worker_strategy_mining_statement(
    sql: str,
    params: list[Any],
    *,
    timeout: float,
) -> dict:
    if not WORKER_URL or not WORKER_AUTH:
        raise RuntimeError("Strategy mining D1 gateway requires Worker URL and dedicated callback token")
    if httpx is None:
        raise RuntimeError("Strategy mining D1 gateway failed: httpx not installed")
    url = f"{WORKER_URL.rstrip('/')}/api/internal/strategy-mining/d1"
    try:
        resp = httpx.post(
            url,
            headers={"Authorization": f"Bearer {WORKER_AUTH}", "Content-Type": "application/json"},
            json={"statements": [{"sql": sql, "params": params or []}], "max_statements": 1},
            timeout=timeout,
        )
    except httpx.RequestError as exc:
        raise RuntimeError(f"Strategy mining D1 gateway network error: {exc}") from exc
    if resp.status_code != 200:
        raise RuntimeError(f"Strategy mining D1 gateway HTTP {resp.status_code}: {resp.text[:300]}")
    payload = resp.json()
    results = payload.get("results") or []
    if not payload.get("ok") or len(results) != 1 or results[0].get("success") is not True:
        raise RuntimeError(f"Strategy mining D1 gateway invalid response: {payload}")
    return results[0]
