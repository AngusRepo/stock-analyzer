"""Shared production D1 reader & hard-gate guard for Cloud SQL Stage 1 pg_mirror.

Single owner: Card #788 (S1-4, SA 12/21 ruling #1). Shared by S1-4 (`catchup.py`)
and S1-5 (`parity.py`).

Hard-gate guarantees (SPEC §4.2, §4.3; CR r1 F7):
  1. Zero-retry single-attempt HTTP POST to Cloudflare D1 `/query` endpoint:
     NEVER routes through `services.d1_client._post` (which retries 429/overload
     up to 8 times / ~154s). Any HTTP 429/502/503/504 or D1 code 7429/7500/overload
     raises `D1OverloadStopError` immediately after 1 request.
  2. `rows_read` always reads authoritative `meta.rows_read` from the D1 response
     (falling back to `len(rows)` only when `meta.rows_read` is absent).
  3. Mandatory `EXPLAIN QUERY PLAN` gate before every D1 read; rejects any plan
     containing a table `SCAN` (unless `allow_small_table_scan=True`) with
     `ExplainGateError` (exit_code=4).
  4. Single-statement `rows_read > 2x estimate` and per-run `rows_read > 200,000`
     circuit breakers (`RowsReadCircuitBreakerError`, exit_code=6).
  5. Slow query cooldown: single-statement duration >= 5.0s sleeps 60.0s.
  6. S-F logging discipline: never logs SQL text, bound parameters, tokens, or
     raw D1 error payloads.
"""
from __future__ import annotations

import logging
import os
import re
import time
from dataclasses import dataclass
from typing import Any, Callable, Mapping, Protocol, Sequence

logger = logging.getLogger("pg_mirror.d1_reader")

EXIT_OK = 0
EXIT_OVERLOAD_7429 = 2
EXIT_EXPLAIN_FAILED = 4
EXIT_ROWS_READ_BREAKER = 6

DEFAULT_MAX_ROWS_READ_PER_RUN = 200_000
DEFAULT_SLOW_QUERY_THRESHOLD_SEC = 5.0
DEFAULT_SLOW_QUERY_COOLDOWN_SEC = 60.0

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_OVERLOAD_HTTP_STATUSES = frozenset({429, 502, 503, 504})
_OVERLOAD_TOKENS = (
    "7429",
    "d1 db is overloaded",
    "overloaded",
    "requests queued for too long",
    "code: 7500",
    "code 7500",
    "\"code\": 7500",
    "\"code\":7500",
    "http 429",
    "too many requests",
    "rate limit",
    "sqlite_busy",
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


class D1OverloadStopError(CatchupError):
    exit_code = EXIT_OVERLOAD_7429
    error_class = "d1_overload_7429"


def _safe_ident(name: str) -> str:
    if not isinstance(name, str) or not _IDENT_RE.fullmatch(name):
        raise ValueError("pg_mirror_unsafe_identifier")
    return name


def is_overload_7429_error(exc: BaseException | str) -> bool:
    text = str(exc).lower()
    return any(tok in text for tok in _OVERLOAD_TOKENS)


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
    """Zero-retry production Cloudflare D1 `/query` reader (CR r1 F7, SA ruling #1).

    Sends at most 1 HTTP POST per call (NEVER retries 429/7429/overload).
    Reads exact `meta.rows_read` from the Cloudflare D1 JSON envelope.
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
    ) -> None:
        self._database_id = database_id
        self._account_id = account_id
        self._api_token = api_token
        self._timeout = float(timeout)
        self._env = env
        self._http_post = http_post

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
        raw_text = str(getattr(resp, "text", "") or "")
        if status_code in _OVERLOAD_HTTP_STATUSES or is_overload_7429_error(raw_text):
            raise D1OverloadStopError(f"d1_overload_http_{status_code}")
        if status_code != 200:
            raise CatchupError(f"d1_http_{status_code}", error_class=f"d1_http_{status_code}")

        try:
            data = resp.json()
        except Exception:
            raise CatchupError("d1_invalid_json", error_class="d1_invalid_json") from None

        if not isinstance(data, dict) or not data.get("success"):
            err_text = str(data.get("errors") if isinstance(data, dict) else "")
            if is_overload_7429_error(err_text):
                raise D1OverloadStopError("d1_overload_7429")
            raise CatchupError("d1_query_unsuccessful", error_class="d1_query_unsuccessful")

        return data, elapsed

    def explain(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
        data, _ = self._single_post(f"EXPLAIN QUERY PLAN {sql}", params)
        results = data.get("result") or []
        return list((results[0].get("results") or [])) if results else []

    def query(self, sql: str, params: Sequence[Any]) -> D1QueryResult:
        data, elapsed = self._single_post(sql, params)
        results = data.get("result") or []
        if not results:
            return D1QueryResult(rows=[], rows_read=0, duration_sec=elapsed)
        first = results[0]
        rows = list(first.get("results") or [])
        meta = first.get("meta") or {}
        raw_rr = meta.get("rows_read")
        rows_read = int(raw_rr) if raw_rr is not None else len(rows)
        return D1QueryResult(rows=rows, rows_read=rows_read, duration_sec=elapsed)


@dataclass
class GuardedD1Reader:
    """Enforces SPEC §4.2 hard gates on every learning D1 read."""

    reader: LearningD1ReaderProtocol
    max_rows_read_per_run: int = DEFAULT_MAX_ROWS_READ_PER_RUN
    slow_query_threshold_sec: float = DEFAULT_SLOW_QUERY_THRESHOLD_SEC
    slow_query_cooldown_sec: float = DEFAULT_SLOW_QUERY_COOLDOWN_SEC
    sleep_fn: Callable[[float], None] = time.sleep
    total_rows_read: int = 0
    explain_checks: int = 0
    cooldown_count: int = 0

    def query_guarded(
        self,
        sql: str,
        params: Sequence[Any],
        *,
        table_name: str,
        estimated_rows_read: int,
        allow_small_table_scan: bool = False,
    ) -> list[dict[str, Any]]:
        safe_table = _safe_ident(table_name)
        # 1. EXPLAIN gate before any query execution (SPEC §4.2 / B2).
        try:
            plan = self.reader.explain(sql, params)
        except D1OverloadStopError:
            logger.warning("[pg_mirror.d1_reader] d1_overload_7429_stop stage=explain table=%s", safe_table)
            raise
        except Exception as exc:
            if is_overload_7429_error(exc):
                logger.warning("[pg_mirror.d1_reader] d1_overload_7429_stop stage=explain table=%s", safe_table)
                raise D1OverloadStopError("d1_overload_7429_during_explain") from None
            raise
        self.explain_checks += 1
        if not allow_small_table_scan and explain_plan_has_scan(plan):
            logger.error("[pg_mirror.d1_reader] explain_gate_scan_rejected table=%s", safe_table)
            raise ExplainGateError(f"explain_scan_rejected table={safe_table}")

        # 2. Execute query with 7429 immediate-stop detection.
        try:
            res = self.reader.query(sql, params)
        except D1OverloadStopError:
            logger.warning("[pg_mirror.d1_reader] d1_overload_7429_stop stage=query table=%s", safe_table)
            raise
        except Exception as exc:
            if is_overload_7429_error(exc):
                logger.warning("[pg_mirror.d1_reader] d1_overload_7429_stop stage=query table=%s", safe_table)
                raise D1OverloadStopError("d1_overload_7429_during_query") from None
            raise

        # 3. Single-statement rows_read > 2x estimate circuit breaker.
        if estimated_rows_read > 0 and res.rows_read > estimated_rows_read * 2:
            logger.error(
                "[pg_mirror.d1_reader] rows_read_single_stmt_breaker table=%s rows_read=%d estimate=%d",
                safe_table,
                res.rows_read,
                estimated_rows_read,
            )
            raise RowsReadCircuitBreakerError(
                f"rows_read_exceeded_2x_estimate table={safe_table} rows_read={res.rows_read} estimate={estimated_rows_read}"
            )

        # 4. Per-run total rows_read cap (default 200,000).
        self.total_rows_read += max(0, int(res.rows_read))
        if self.total_rows_read > self.max_rows_read_per_run:
            logger.error(
                "[pg_mirror.d1_reader] rows_read_run_cap_breaker table=%s total_rows_read=%d cap=%d",
                safe_table,
                self.total_rows_read,
                self.max_rows_read_per_run,
            )
            raise RowsReadCircuitBreakerError(
                f"rows_read_run_cap_exceeded total={self.total_rows_read} cap={self.max_rows_read_per_run}"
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

        return res.rows
