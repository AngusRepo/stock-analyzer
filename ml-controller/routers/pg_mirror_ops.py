"""Internal PostgreSQL shadow-write routes authenticated by dedicated HMAC key.

Single owner: Card #787 (S1-3). S1-4 and S1-5 provide `pg_mirror.catchup.run`
and `pg_mirror.parity.run` without modifying this router.

Security contracts (SPEC §3.4, §4.2, §4.3; SECURITY_REVIEW S-A, S-F, S-K):
  - Isolated from `X-Controller-Token` (`main.verify_token`): uses dedicated
    `PG_MIRROR_HMAC_KEY` (+ optional `PG_MIRROR_HMAC_KEY_NEXT`).
  - Fail-closed 503 when HMAC key is unconfigured, regardless of ENVIRONMENT.
  - Strict ±300s timestamp window + `hmac.compare_digest` verification.
  - Reads raw request body and validates manually so FastAPI NEVER emits a
    default 422 echoing `input` (SQL/parameters) back to callers.
  - Hard 4 MiB request size limit (below Cloud Run 32 MiB cap, C6).
  - Response bodies contain strictly allowlisted sanitized fields (`{status, error_class}`
    for apply/catchup; plus cursor, counts, and table names for parity per SPEC §11-2) —
    zero SQL, zero bind parameters, zero DSNs, zero raw PG error strings.
"""
from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

from pg_mirror import apply as pg_apply
from pg_mirror import mac as pg_mac

logger = logging.getLogger("pg_mirror.ops_router")

router = APIRouter(prefix="/internal/pg-mirror/learning", tags=["pg-mirror"])

MAX_REQUEST_BODY_BYTES = 4 * 1024 * 1024  # 4 MiB (SPEC §3.4)


class _HmacRejected(Exception):
    def __init__(self, status_code: int, error_class: str) -> None:
        super().__init__(error_class)
        self.status_code = status_code
        self.error_class = error_class


async def verify_pg_mirror_hmac(request: Request) -> bytes:
    """Dedicated HMAC dependency for all `/internal/pg-mirror/learning/*` routes."""
    content_length_raw = request.headers.get("content-length")
    if content_length_raw:
        try:
            if int(content_length_raw) > MAX_REQUEST_BODY_BYTES:
                request.state.pg_mirror_auth_error = (413, "payload_too_large")
                return b""
        except ValueError:
            request.state.pg_mirror_auth_error = (400, "invalid_content_length")
            return b""

    raw_body = await request.body()
    if len(raw_body) > MAX_REQUEST_BODY_BYTES:
        request.state.pg_mirror_auth_error = (413, "payload_too_large")
        return b""

    sig_header = request.headers.get(pg_mac.SIG_HEADER, "")
    ts_header = request.headers.get(pg_mac.TS_HEADER, "")
    flush_id_header = request.headers.get(pg_mac.FLUSH_ID_HEADER, "")

    ok, reason = pg_mac.verify_request_signature(
        sig_header=sig_header,
        ts_header=ts_header,
        flush_id=flush_id_header,
        body=raw_body,
    )
    if not ok:
        status_code = 503 if reason == "hmac_key_unconfigured" else 401
        logger.warning(
            "[pg_mirror] hmac_rejected path=%s status=%d error_class=%s",
            request.url.path,
            status_code,
            reason,
        )
        request.state.pg_mirror_auth_error = (status_code, reason)
        return b""

    request.state.pg_mirror_auth_error = None
    request.state.pg_mirror_flush_id = flush_id_header
    return raw_body


def _auth_error_response(request: Request) -> JSONResponse | None:
    err = getattr(request.state, "pg_mirror_auth_error", None)
    if err is None:
        return None
    status_code, error_class = err
    return JSONResponse(
        status_code=status_code,
        content={"status": "failed", "error_class": error_class},
    )


def _parse_json_object(raw_body: bytes) -> tuple[dict[str, Any] | None, JSONResponse | None]:
    try:
        parsed = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None, JSONResponse(
            status_code=422,
            content={"status": "failed", "error_class": "invalid_json"},
        )
    if not isinstance(parsed, dict):
        return None, JSONResponse(
            status_code=422,
            content={"status": "failed", "error_class": "invalid_payload"},
        )
    return parsed, None


@router.post("/apply")
async def apply_learning_mirror(
    request: Request,
    raw_body: bytes = Depends(verify_pg_mirror_hmac),
) -> JSONResponse:
    auth_err = _auth_error_response(request)
    if auth_err is not None:
        return auth_err

    payload, parse_err = _parse_json_object(raw_body)
    if parse_err is not None or payload is None:
        return parse_err  # type: ignore[return-value]

    ok, err_class = pg_apply._validate_flush_payload(payload)
    if not ok:
        return JSONResponse(
            status_code=422,
            content={"status": "failed", "error_class": err_class or "invalid_payload"},
        )

    signed_flush_id = getattr(request.state, "pg_mirror_flush_id", "")
    if payload["flush_id"].strip() != signed_flush_id:
        return JSONResponse(
            status_code=401,
            content={"status": "failed", "error_class": "flush_id_mismatch"},
        )

    result = await asyncio.to_thread(
        pg_apply.apply_flush,
        payload,
        write_outbox_on_failure=False,
    )
    status_code = 200 if result.status in {"applied", "duplicate"} else 500
    return JSONResponse(status_code=status_code, content=result.to_http_response())


@router.post("/catchup")
async def trigger_learning_catchup(
    request: Request,
    raw_body: bytes = Depends(verify_pg_mirror_hmac),
) -> JSONResponse:
    auth_err = _auth_error_response(request)
    if auth_err is not None:
        return auth_err

    payload: dict[str, Any] = {}
    if raw_body.strip():
        parsed, parse_err = _parse_json_object(raw_body)
        if parse_err is not None or parsed is None:
            return parse_err  # type: ignore[return-value]
        payload = parsed

    try:
        from pg_mirror import catchup as catchup_mod  # type: ignore[import-not-found]
    except ImportError:
        return JSONResponse(
            status_code=501,
            content={"status": "failed", "error_class": "catchup_not_implemented"},
        )

    run_fn = getattr(catchup_mod, "run", None)
    if not callable(run_fn):
        return JSONResponse(
            status_code=501,
            content={"status": "failed", "error_class": "catchup_not_implemented"},
        )

    try:
        result = await asyncio.to_thread(run_fn, payload)
    except Exception as exc:
        err_cls = pg_apply.classify_pg_error(exc)
        logger.error("[pg_mirror] catchup_failed error_class=%s", err_cls)
        return JSONResponse(
            status_code=500,
            content={"status": "failed", "error_class": err_cls},
        )
    if isinstance(result, dict):
        # CR r5 S1: Return S-F-safe summary counts & sanitized table names (zero SQL/params/DSNs)
        # so Worker scheduler logs report exact pending counts and `weekend_reload_required_tables`.
        raw_tables = result.get("weekend_reload_required_tables")
        safe_tables = (
            [str(t) for t in raw_tables if isinstance(t, str) and t.isidentifier()][:50]
            if isinstance(raw_tables, list)
            else []
        )
        content: dict[str, Any] = {
            "status": str(result.get("status") or "ok"),
            "error_class": result.get("error_class"),
            "exit_code": int(result.get("exit_code") or 0),
            "replayed": int(result.get("replayed") or 0),
            "replayed_duplicates": int(result.get("replayed_duplicates") or 0),
            "reconciled": int(result.get("reconciled") or 0),
            "reconcile_queue_processed": int(result.get("reconcile_queue_processed") or 0),
            "table_dirty_processed": int(result.get("table_dirty_processed") or 0),
            "poisoned": int(result.get("poisoned") or 0),
            "quarantined_unknown_tables": int(result.get("quarantined_unknown_tables") or 0),
            "isolated_errors": int(result.get("isolated_errors") or 0),
            "weekend_reload_required_tables": safe_tables,
            "rows_read": int(result.get("rows_read") or 0),
            "pending_remaining": int(result.get("pending_remaining") or 0),
            "trading_hours_deferred": bool(result.get("trading_hours_deferred", False)),
        }
        err_cls = content.get("error_class")
        status_code = 503 if err_cls in PARITY_TRANSIENT_503_ERROR_CLASSES else 200
        return JSONResponse(status_code=status_code, content=content)
    return JSONResponse(status_code=200, content={"status": "ok", "error_class": None})


# SPEC Appendix 12/23 (CR r9 F1): Transient "temporarily unreadable" parity errors MUST return
# HTTP 503 (body still carries `acceptance: False`) so Worker retries cleanly from original cursor.
PARITY_TRANSIENT_503_ERROR_CLASSES: frozenset[str] = frozenset(
    {
        "holiday_kv_unavailable",
        "routing_kv_read_failed",
        "rows_read_unavailable",
    }
)


@router.post("/parity")
async def trigger_learning_parity(
    request: Request,
    raw_body: bytes = Depends(verify_pg_mirror_hmac),
) -> JSONResponse:
    auth_err = _auth_error_response(request)
    if auth_err is not None:
        return auth_err

    payload: dict[str, Any] = {}
    if raw_body.strip():
        parsed, parse_err = _parse_json_object(raw_body)
        if parse_err is not None or parsed is None:
            return parse_err  # type: ignore[return-value]
        payload = parsed

    try:
        from pg_mirror import parity as parity_mod  # type: ignore[import-not-found]
    except ImportError:
        return JSONResponse(
            status_code=501,
            content={"status": "failed", "error_class": "parity_not_implemented"},
        )

    run_fn = getattr(parity_mod, "run", None)
    if not callable(run_fn):
        return JSONResponse(
            status_code=501,
            content={"status": "failed", "error_class": "parity_not_implemented"},
        )

    try:
        result = await asyncio.to_thread(run_fn, payload)
    except Exception as exc:
        err_cls = pg_apply.classify_pg_error(exc)
        logger.error("[pg_mirror] parity_failed error_class=%s", err_cls)
        return JSONResponse(
            status_code=500,
            content={"status": "failed", "error_class": err_cls},
        )
    if isinstance(result, dict):
        # Forward strictly allowlisted S-F safe parity summary & cursor fields (SPEC §11-2 / CR r2 N2).
        content: dict[str, Any] = {
            "status": str(result.get("status") or "ok"),
            "error_class": result.get("error_class"),
        }
        for key in (
            "run_id",
            "run_date",
            "mode",
            "complete",
            "next_cursor",
            "retry_after_sec",
            "tables_checked",
            "tables_vacuous",
            "tables_skipped",
            "tables_with_diff",
            "diff_count",
            "reconcile_enqueued",
            "rows_read",
            "explain_cache_hits",
            "diff_tables",
            "diff_tables_truncated",
            "vacuous_tables",
            "vacuous_tables_truncated",
            "unexpected_vacuous_tables",
            "unexpected_vacuous_tables_truncated",
            "expected_empty_tables",
            "expected_empty_tables_truncated",
            "vacuous_reason_counts",
            "skipped_tables",
            "skipped_tables_truncated",
            "skipped_reason_counts",
            "missing_tables",
            "missing_tables_truncated",
            "weekly_diff_direction",
            "reload_pending",
            "acceptance",
        ):
            if key in result:
                content[key] = result[key]
        err_cls = content.get("error_class")
        status_code = 503 if err_cls in PARITY_TRANSIENT_503_ERROR_CLASSES else 200
        return JSONResponse(status_code=status_code, content=content)
    return JSONResponse(status_code=200, content={"status": "ok", "error_class": None})
