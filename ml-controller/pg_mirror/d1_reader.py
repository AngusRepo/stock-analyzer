"""Shared production D1 reader & hard-gate guard for Cloud SQL Stage 1 pg_mirror.

Single owner: Card #788 (S1-4, SA 12/21 ruling #1 & SPEC §11-1). Shared by S1-4
(`catchup.py`) and S1-5 (`parity.py`).

Hard-gate guarantees (SPEC §4.2, §4.3, §11-1, §12-10; CR r1 F7, CR r2 G1/G11):
  1. Zero-retry single-attempt HTTP POST to Cloudflare D1 `/query` endpoint:
     NEVER routes through `services.d1_client._post` (which retries 429/overload
     up to 8 times / ~154s). Any HTTP 429/502/503/504 or D1 error code 7429/7500
     raises `D1OverloadStopError` immediately after 1 request.
  2. Strict overload detection (§12-10 / G11): ONLY inspects HTTP status codes
     and D1 `errors` payloads when `success=false` (never scans row data on HTTP
     200 `success=true` responses, so rows containing `"overloaded"` never trigger
     false-positive 7429 aborts).
  3. Strict `meta.rows_read` parse mode (§11-1 / G1): `strict_meta=True` (or
     `mode="parity"`) fails closed with `CatchupError(error_class="rows_read_unavailable")`
     if `result[0]` is missing, `meta` is missing, or `meta.rows_read` is not a
     non-negative integer. Catch-up mode (`strict_meta=False`) falls back to
     `len(rows)` when `meta.rows_read` is absent.
  4. Mandatory `EXPLAIN QUERY PLAN` gate before every D1 read; rejects any plan
     containing a table `SCAN` (unless `allow_small_table_scan=True`) with
     `ExplainGateError` (exit_code=4).
  5. Single-statement `rows_read > 2x estimate` (`breaker_scope="single_stmt"`)
     and per-run `rows_read > 200,000` (`breaker_scope="run_cap"`) circuit
     breakers (`RowsReadCircuitBreakerError`, exit_code=6).
  6. `GuardedD1Reader.query_guarded_result(...)` returns full `D1QueryResult`
     (`rows`, `rows_read`, `duration_sec`, `explain_plan`) so S1-5 parity reuses
     the exact same guard without duplicating logic.
  7. Slow query cooldown: single-statement duration >= 5.0s sleeps 60.0s.
  8. S-F logging discipline: never logs SQL text, bound parameters, tokens, or
     raw D1 error payloads.
"""
from __future__ import annotations

import logging
import os
import re
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping, Protocol, Sequence

logger = logging.getLogger("pg_mirror.d1_reader")

EXIT_OK = 0
EXIT_OVERLOAD_7429 = 2
EXIT_EXPLAIN_FAILED = 4
EXIT_ROWS_READ_BREAKER = 6

DEFAULT_MAX_ROWS_READ_PER_RUN = 200_000
DEFAULT_SLOW_QUERY_THRESHOLD_SEC = 5.0
DEFAULT_SLOW_QUERY_COOLDOWN_SEC = 60.0
DEFAULT_HTTP_429_RETRY_AFTER_SEC = 300  # SPEC §15-7: wait 5 minutes on Cloudflare API HTTP 429

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_OVERLOAD_HTTP_STATUSES = frozenset({502, 503, 504})
# SPEC §14-11 (CR r4 F2): 7500 is a generic D1 SQL error (e.g., >100 columns, >50MB response, syntax),
# NEVER an overload/stop-all signal! Only 7429 and explicit overload messages trigger D1OverloadStopError.
_OVERLOAD_D1_ERROR_CODES = frozenset({7429})
_SQL_ERROR_D1_CODES = frozenset({7500})
_D1_DB_OVERLOAD_TOKENS = (
    "7429",
    "d1 db is overloaded",
    "overloaded",
    "requests queued for too long",
    "sqlite_busy",
)
_OVERLOAD_TOKENS = (
    *_D1_DB_OVERLOAD_TOKENS,
    "http 429",
    "too many requests",
    "rate limit",
)


class CatchupError(RuntimeError):
    exit_code: int = 1
    error_class: str = "catchup_error"

    def __init__(self, message: str, *, error_class: str | None = None) -> None:
        super().__init__(message)
        if error_class:
            self.error_class = error_class


class ExplainGateError(CatchupError):
    exit_code = EXIT_EXPLAIN_FAILED
    error_class = "explain_scan_rejected"


class RowsReadCircuitBreakerError(CatchupError):
    exit_code = EXIT_ROWS_READ_BREAKER
    error_class = "rows_read_breaker"

    def __init__(
        self,
        message: str,
        *,
        error_class: str | None = None,
        breaker_scope: str = "run_cap",
    ) -> None:
        super().__init__(message, error_class=error_class)
        self.breaker_scope = breaker_scope


class D1OverloadStopError(CatchupError):
    exit_code = EXIT_OVERLOAD_7429
    error_class = "d1_overload_7429"


class D1RateLimit429Error(D1OverloadStopError):
    """Cloudflare API HTTP 429 rate-limit (1,200 req/5m), distinct from D1 DB overload 7429 (SPEC §15-7, S3).

    Callers preserve cursor and resume after `retry_after_seconds` (default 300s).
    """

    exit_code = EXIT_OVERLOAD_7429
    error_class = "d1_http_429_rate_limited"

    def __init__(
        self,
        message: str = "d1_http_429_rate_limited",
        *,
        retry_after_seconds: int = DEFAULT_HTTP_429_RETRY_AFTER_SEC,
        error_class: str | None = None,
    ) -> None:
        super().__init__(message, error_class=error_class or "d1_http_429_rate_limited")
        self.retry_after_seconds = max(60, min(int(retry_after_seconds), 600))


class D1SqlError(CatchupError):
    """Generic D1 SQL error (e.g., code 7500); table-isolated, NEVER stops the whole pass (SPEC §14-11, F2)."""
    exit_code = 1
    error_class = "d1_sql_error"


def _safe_ident(name: str) -> str:
    if not isinstance(name, str) or not _IDENT_RE.fullmatch(name):
        raise ValueError("pg_mirror_unsafe_identifier")
    return name


def is_overload_7429_error(exc: BaseException | str) -> bool:
    text = str(exc).lower()
    return any(tok in text for tok in _OVERLOAD_TOKENS)


def _is_d1_db_overload_message(text: str) -> bool:
    low = text.lower()
    return any(tok in low for tok in _D1_DB_OVERLOAD_TOKENS)


def _errors_payload_is_d1_db_overload(errors: Any) -> bool:
    """True strictly when D1 `errors` indicates D1 DB overload (7429 / overloaded / sqlite_busy), NOT generic HTTP 429."""
    if isinstance(errors, Sequence) and not isinstance(errors, (str, bytes)):
        for item in errors:
            if isinstance(item, Mapping):
                code = item.get("code")
                if isinstance(code, int) and not isinstance(code, bool) and code in _OVERLOAD_D1_ERROR_CODES:
                    return True
                msg = item.get("message")
                if isinstance(msg, str) and _is_d1_db_overload_message(msg):
                    return True
            elif isinstance(item, str) and _is_d1_db_overload_message(item):
                return True
        return False
    if isinstance(errors, str):
        return _is_d1_db_overload_message(errors)
    return False


def _parse_retry_after_seconds(resp: Any, default: int = DEFAULT_HTTP_429_RETRY_AFTER_SEC) -> int:
    headers = getattr(resp, "headers", None)
    if isinstance(headers, Mapping):
        for key in ("Retry-After", "retry-after"):
            raw = headers.get(key)
            if raw is not None:
                try:
                    val = int(float(str(raw).strip()))
                    return max(60, min(val, 600))
                except (TypeError, ValueError):
                    pass
    return default


def _errors_payload_is_overload(errors: Any) -> bool:
    """Inspect ONLY D1 `errors` field for code 7429 or overload messages (NEVER 7500, §12-10 & §14-11)."""
    if isinstance(errors, Sequence) and not isinstance(errors, (str, bytes)):
        for item in errors:
            if isinstance(item, Mapping):
                code = item.get("code")
                if isinstance(code, int) and not isinstance(code, bool) and code in _OVERLOAD_D1_ERROR_CODES:
                    return True
                msg = item.get("message")
                if isinstance(msg, str) and is_overload_7429_error(msg):
                    return True
            elif isinstance(item, str) and is_overload_7429_error(item):
                return True
        return False
    if isinstance(errors, str):
        return is_overload_7429_error(errors)
    return False


def _errors_payload_is_sql_error(errors: Any) -> bool:
    """Return True when D1 `errors` carries a SQL error code such as 7500 (SPEC §14-11, F2)."""
    if isinstance(errors, Sequence) and not isinstance(errors, (str, bytes)):
        for item in errors:
            if isinstance(item, Mapping):
                code = item.get("code")
                if isinstance(code, int) and not isinstance(code, bool) and code in _SQL_ERROR_D1_CODES:
                    return True
    return False


def _is_non_negative_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def explain_plan_has_scan(plan_rows: Sequence[Mapping[str, Any]]) -> bool:
    """Detect table SCAN in SQLite EXPLAIN QUERY PLAN output (SPEC §4.2 / B2)."""
    for row in plan_rows:
        detail = str(row.get("detail") or row.get("plan") or "").upper()
        if re.search(r"\bSCAN\b", detail) and not re.search(r"\bSCAN\s+(?:SUBQUERY|CONSTANT)\b", detail):
            return True
    return False


@dataclass
class D1QueryResult:
    rows: list[dict[str, Any]]
    rows_read: int
    duration_sec: float = 0.0
    explain_plan: list[dict[str, Any]] = field(default_factory=list)


class LearningD1ReaderProtocol(Protocol):
    def explain(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]: ...
    def query(self, sql: str, params: Sequence[Any]) -> D1QueryResult: ...


class SqliteLearningD1Reader:
    """Local SQLite learning-clone reader for tests & offline verification."""

    def __init__(
        self,
        conn: Any,
        *,
        rows_read_override: Callable[[str, list[dict[str, Any]]], int] | None = None,
    ) -> None:
        self._conn = conn
        self._rows_read_override = rows_read_override

    def explain(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
        cur = self._conn.execute(f"EXPLAIN QUERY PLAN {sql}", list(params))
        cols = [d[0] for d in (cur.description or [])]
        return [dict(zip(cols, r)) for r in cur.fetchall()]

    def query(self, sql: str, params: Sequence[Any]) -> D1QueryResult:
        t0 = time.monotonic()
        cur = self._conn.execute(sql, list(params))
        cols = [d[0] for d in (cur.description or [])]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        elapsed = time.monotonic() - t0
        if self._rows_read_override is not None:
            rows_read = int(self._rows_read_override(sql, rows))
        else:
            rows_read = max(1, len(rows))
        return D1QueryResult(rows=rows, rows_read=rows_read, duration_sec=elapsed)


class RemoteLearningD1Reader:
    """Zero-retry production Cloudflare D1 `/query` reader (SPEC §11-1, §12-10; CR G1/G11).

    Sends at most 1 HTTP POST per call (NEVER retries 429/7429/overload).
    Reads exact `meta.rows_read` from the Cloudflare D1 JSON envelope:
      - `strict_meta=True` or `mode="parity"`: missing `result[0]` / `meta.rows_read`
        or non-(non-negative int) raises `CatchupError(error_class="rows_read_unavailable")`.
      - `strict_meta=False` / `mode="catchup"` (default): falls back to `len(rows)`.
    """

    def __init__(
        self,
        *,
        database_id: str | None = None,
        account_id: str | None = None,
        api_token: str | None = None,
        timeout: float = 30.0,
        env: Mapping[str, str] | None = None,
        http_post: Callable[..., Any] | None = None,
        strict_meta: bool = False,
        mode: str | None = None,
    ) -> None:
        if mode is not None and mode not in ("catchup", "parity"):
            raise ValueError(f"unsupported_d1_reader_mode:{mode}")
        self._database_id = database_id
        self._account_id = account_id
        self._api_token = api_token
        self._timeout = float(timeout)
        self._env = env
        self._http_post = http_post
        self._mode = mode or ("parity" if strict_meta else "catchup")
        self._strict_meta = bool(strict_meta or self._mode == "parity")

    @property
    def strict_meta(self) -> bool:
        return self._strict_meta

    @property
    def mode(self) -> str:
        return self._mode

    def _source_env(self) -> Mapping[str, str]:
        return os.environ if self._env is None else self._env

    def _resolve_credentials(self) -> tuple[str, str, str]:
        src = self._source_env()
        account_id = (self._account_id or src.get("CF_ACCOUNT_ID") or "").strip()
        api_token = (self._api_token or src.get("CF_API_TOKEN") or "").strip()
        db_id = (self._database_id or src.get("CF_D1_LEARNING_DB_ID") or "").strip()
        if not db_id:
            try:
                from services.d1_domain_client import D1DataDomain, database_id_for_domain
                db_id = database_id_for_domain(D1DataDomain.LEARNING)
            except Exception:
                db_id = ""
        if not account_id or not api_token or not db_id:
            raise CatchupError("d1_credentials_unconfigured", error_class="d1_credentials_unconfigured")
        return account_id, api_token, db_id

    def _single_post(self, sql: str, params: Sequence[Any]) -> tuple[dict[str, Any], float]:
        account_id, api_token, db_id = self._resolve_credentials()
        url = (
            f"https://api.cloudflare.com/client/v4/accounts/{account_id}"
            f"/d1/database/{db_id}/query"
        )
        headers = {
            "Authorization": f"Bearer {api_token}",
            "Content-Type": "application/json",
        }
        body: dict[str, Any] = {"sql": sql}
        if params:
            body["params"] = list(params)

        poster = self._http_post
        if poster is None:
            import httpx  # type: ignore[import-not-found]
            poster = httpx.post

        t0 = time.monotonic()
        try:
            resp = poster(url, headers=headers, json=body, timeout=self._timeout)
        except Exception as exc:
            if is_overload_7429_error(exc):
                raise D1OverloadStopError("d1_overload_7429") from None
            raise CatchupError("d1_network_error", error_class="d1_network_error") from None
        elapsed = time.monotonic() - t0

        status_code = int(getattr(resp, "status_code", 0) or 0)
        # G11 (§12-10) & S3 (§15-7): ONLY check HTTP status and non-200 error bodies; NEVER scan row data on HTTP 200!
        # Separate Cloudflare API HTTP 429 rate-limit from D1 DB overload (7429).
        if status_code == 429:
            retry_after = _parse_retry_after_seconds(resp, default=DEFAULT_HTTP_429_RETRY_AFTER_SEC)
            try:
                err_data_429 = resp.json()
            except Exception:
                err_data_429 = None
            if isinstance(err_data_429, Mapping) and _errors_payload_is_d1_db_overload(err_data_429.get("errors")):
                raise D1OverloadStopError("d1_overload_7429")
            raise D1RateLimit429Error("d1_http_429_rate_limited", retry_after_seconds=retry_after)
        if status_code in _OVERLOAD_HTTP_STATUSES:
            raise D1OverloadStopError(f"d1_overload_http_{status_code}")
        if status_code != 200:
            raw_text = str(getattr(resp, "text", "") or "")
            if is_overload_7429_error(raw_text):
                raise D1OverloadStopError(f"d1_overload_http_{status_code}")
            try:
                err_data = resp.json()
            except Exception:
                err_data = None
            if isinstance(err_data, Mapping):
                errs = err_data.get("errors")
                if _errors_payload_is_overload(errs):
                    raise D1OverloadStopError(f"d1_overload_http_{status_code}")
                if _errors_payload_is_sql_error(errs):
                    raise D1SqlError(f"d1_sql_error_http_{status_code}", error_class="d1_sql_error")
            raise CatchupError(f"d1_http_{status_code}", error_class=f"d1_http_{status_code}")

        try:
            data = resp.json()
        except Exception:
            raise CatchupError("d1_invalid_json", error_class="d1_invalid_json") from None

        if not isinstance(data, dict) or data.get("success") is not True:
            errors_payload = data.get("errors") if isinstance(data, dict) else None
            if _errors_payload_is_overload(errors_payload):
                raise D1OverloadStopError("d1_overload_7429")
            if _errors_payload_is_sql_error(errors_payload):
                raise D1SqlError("d1_sql_error", error_class="d1_sql_error")
            raise CatchupError("d1_query_unsuccessful", error_class="d1_query_unsuccessful")

        results = data.get("result")
        if isinstance(results, list) and results and isinstance(results[0], Mapping):
            first = results[0]
            if first.get("success") is False:
                errs = first.get("errors") or data.get("errors")
                if _errors_payload_is_overload(errs):
                    raise D1OverloadStopError("d1_overload_7429")
                if _errors_payload_is_sql_error(errs):
                    raise D1SqlError("d1_sql_error", error_class="d1_sql_error")
                raise CatchupError("d1_query_unsuccessful", error_class="d1_query_unsuccessful")

        return data, elapsed

    def explain(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
        data, _ = self._single_post(f"EXPLAIN QUERY PLAN {sql}", params)
        results = data.get("result") or []
        if not isinstance(results, list) or not results or not isinstance(results[0], Mapping):
            return []
        return list(results[0].get("results") or [])

    def query(self, sql: str, params: Sequence[Any]) -> D1QueryResult:
        data, elapsed = self._single_post(sql, params)
        results = data.get("result")
        if not isinstance(results, list) or not results or not isinstance(results[0], Mapping):
            if self._strict_meta:
                raise CatchupError("rows_read_unavailable", error_class="rows_read_unavailable")
            return D1QueryResult(rows=[], rows_read=0, duration_sec=elapsed)
        first = results[0]
        raw_rows = first.get("results")
        rows = list(raw_rows) if isinstance(raw_rows, list) else []
        meta = first.get("meta")
        if self._strict_meta:
            if not isinstance(meta, Mapping) or "rows_read" not in meta:
                raise CatchupError("rows_read_unavailable", error_class="rows_read_unavailable")
            raw_rr = meta.get("rows_read")
            if not _is_non_negative_int(raw_rr):
                raise CatchupError("rows_read_unavailable", error_class="rows_read_unavailable")
            rows_read = int(raw_rr)
        else:
            raw_rr = meta.get("rows_read") if isinstance(meta, Mapping) else None
            rows_read = int(raw_rr) if _is_non_negative_int(raw_rr) else len(rows)
        return D1QueryResult(rows=rows, rows_read=rows_read, duration_sec=elapsed)


@dataclass
class GuardedD1Reader:
    """Enforces SPEC §4.2 & §11-1 hard gates on every learning D1 read (shared by S1-4 & S1-5)."""

    reader: LearningD1ReaderProtocol
    max_rows_read_per_run: int = DEFAULT_MAX_ROWS_READ_PER_RUN
    slow_query_threshold_sec: float = DEFAULT_SLOW_QUERY_THRESHOLD_SEC
    slow_query_cooldown_sec: float = DEFAULT_SLOW_QUERY_COOLDOWN_SEC
    sleep_fn: Callable[[float], None] = time.sleep
    total_rows_read: int = 0
    explain_checks: int = 0
    explain_cache_hits: int = 0
    cooldown_count: int = 0
    cache_explain: bool = True
    _explain_cache: dict[tuple[str, str], list[dict[str, Any]]] = field(default_factory=dict, repr=False)

    def clear_explain_cache(self) -> None:
        self._explain_cache.clear()

    def remaining_rows_read_budget(self) -> int:
        return max(0, int(self.max_rows_read_per_run) - int(self.total_rows_read))

    def query_guarded_result(
        self,
        sql: str,
        params: Sequence[Any],
        *,
        table_name: str,
        estimated_rows_read: int,
        allow_small_table_scan: bool = False,
    ) -> D1QueryResult:
        """Execute EXPLAIN-gated, budget-checked D1 read returning full `D1QueryResult` (G1 / §11-1 / §15-7)."""
        safe_table = _safe_ident(table_name)
        cache_key = (safe_table, sql)
        # 1. EXPLAIN gate before any query execution (SPEC §4.2 / B2 / §15-7 per-SQL-template cache).
        if self.cache_explain and not allow_small_table_scan and cache_key in self._explain_cache:
            plan = list(self._explain_cache[cache_key])
            self.explain_cache_hits += 1
        else:
            try:
                plan = self.reader.explain(sql, params)
            except D1RateLimit429Error:
                logger.warning("[pg_mirror.d1_reader] d1_http_429_rate_limited stage=explain table=%s", safe_table)
                raise
            except D1OverloadStopError:
                logger.warning("[pg_mirror.d1_reader] d1_overload_7429_stop stage=explain table=%s", safe_table)
                raise
            except CatchupError:
                raise
            except Exception as exc:
                if is_overload_7429_error(exc):
                    logger.warning("[pg_mirror.d1_reader] d1_overload_7429_stop stage=explain table=%s", safe_table)
                    raise D1OverloadStopError("d1_overload_7429_during_explain") from None
                raise
            self.explain_checks += 1
            if not allow_small_table_scan and not plan:
                logger.error("[pg_mirror.d1_reader] explain_gate_empty_plan_rejected table=%s", safe_table)
                raise ExplainGateError(f"explain_plan_empty table={safe_table}", error_class="explain_plan_empty")
            if not allow_small_table_scan and explain_plan_has_scan(plan):
                logger.error("[pg_mirror.d1_reader] explain_gate_scan_rejected table=%s", safe_table)
                raise ExplainGateError(f"explain_scan_rejected table={safe_table}")
            if self.cache_explain and not allow_small_table_scan:
                self._explain_cache[cache_key] = list(plan)

        # 2. Execute query with 429 / 7429 immediate-stop detection.
        try:
            res = self.reader.query(sql, params)
        except D1RateLimit429Error:
            logger.warning("[pg_mirror.d1_reader] d1_http_429_rate_limited stage=query table=%s", safe_table)
            raise
        except D1OverloadStopError:
            logger.warning("[pg_mirror.d1_reader] d1_overload_7429_stop stage=query table=%s", safe_table)
            raise
        except CatchupError:
            raise
        except Exception as exc:
            if is_overload_7429_error(exc):
                logger.warning("[pg_mirror.d1_reader] d1_overload_7429_stop stage=query table=%s", safe_table)
                raise D1OverloadStopError("d1_overload_7429_during_query") from None
            raise

        # 3. Per-run total rows_read cap (default 200,000; checked BEFORE single-stmt so global cap always stops run).
        self.total_rows_read += max(0, int(res.rows_read))
        if self.total_rows_read > self.max_rows_read_per_run:
            logger.error(
                "[pg_mirror.d1_reader] rows_read_run_cap_breaker table=%s total_rows_read=%d cap=%d",
                safe_table,
                self.total_rows_read,
                self.max_rows_read_per_run,
            )
            raise RowsReadCircuitBreakerError(
                f"rows_read_run_cap_exceeded total={self.total_rows_read} cap={self.max_rows_read_per_run}",
                breaker_scope="run_cap",
            )

        # 4. Single-statement rows_read > 2x estimate circuit breaker (table-isolated in catch-up, G5).
        if estimated_rows_read > 0 and res.rows_read > estimated_rows_read * 2:
            logger.error(
                "[pg_mirror.d1_reader] rows_read_single_stmt_breaker table=%s rows_read=%d estimate=%d",
                safe_table,
                res.rows_read,
                estimated_rows_read,
            )
            raise RowsReadCircuitBreakerError(
                f"rows_read_exceeded_2x_estimate table={safe_table} rows_read={res.rows_read} estimate={estimated_rows_read}",
                breaker_scope="single_stmt",
            )

        # 5. Slow query cooldown (>= 5s -> sleep 60s).
        if res.duration_sec >= self.slow_query_threshold_sec:
            self.cooldown_count += 1
            logger.warning(
                "[pg_mirror.d1_reader] slow_query_cooldown table=%s duration_s=%.2f cooldown_s=%.0f",
                safe_table,
                res.duration_sec,
                self.slow_query_cooldown_sec,
            )
            self.sleep_fn(self.slow_query_cooldown_sec)

        return D1QueryResult(
            rows=res.rows,
            rows_read=res.rows_read,
            duration_sec=res.duration_sec,
            explain_plan=list(plan),
        )

    def query_guarded(
        self,
        sql: str,
        params: Sequence[Any],
        *,
        table_name: str,
        estimated_rows_read: int,
        allow_small_table_scan: bool = False,
    ) -> list[dict[str, Any]]:
        """Back-compatible wrapper returning rows list from `query_guarded_result`."""
        return self.query_guarded_result(
            sql,
            params,
            table_name=table_name,
            estimated_rows_read=estimated_rows_read,
            allow_small_table_scan=allow_small_table_scan,
        ).rows
