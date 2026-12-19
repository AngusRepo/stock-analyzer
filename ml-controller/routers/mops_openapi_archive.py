"""Router for daily TWSE/TPEx MOPS OpenAPI & mopsfin dividend CSV archive (board#617 / #595)."""
from __future__ import annotations

import logging
import re
from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from services.mops_openapi_archive import (
    MopsArchiveUrlNotAllowed,
    run_mops_openapi_daily_archive,
)

logger = logging.getLogger(__name__)

_PUBLIC_ERROR_CODE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_PUBLIC_STATUS = re.compile(r"^[A-Za-z0-9_:.\-]{1,96}$")


def _public_result(obj: Any) -> Any:
    """Strip free-text exception messages before the result leaves the controller (CodeQL py/stack-trace-exposure).

    Short machine codes such as ``header_changed`` are kept; anything else in an ``error`` field becomes
    ``"redacted"``. ``status`` (which already carries the exception class name) is untouched, so the Worker's
    status/summary checks behave exactly as before. The full result is logged server-side when not ok.
    """
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            if k == "error" and isinstance(v, str) and not _PUBLIC_ERROR_CODE.match(v):
                out[k] = "redacted"
            elif k == "status" and isinstance(v, str) and not _PUBLIC_STATUS.match(v):
                # e.g. f"error:{exc}" carries a free-text message; keep the error: prefix the Worker checks for.
                out[k] = "error:redacted" if v.startswith("error") else "redacted"
            else:
                out[k] = _public_result(v)
        return out
    if isinstance(obj, list):
        return [_public_result(v) for v in obj]
    return obj
router = APIRouter(prefix="/archive/mops-openapi", tags=["mops-openapi-archive"])


class MopsOpenapiArchiveRequest(BaseModel):
    run_id: str = Field(..., pattern=r"^mops-openapi-archive-\d{4}-\d{2}-\d{2}-[a-f0-9]{8,32}$")
    run_date: str = Field(..., pattern=r"^\d{4}-\d{2}-\d{2}$")
    holidays: list[str] = Field(default_factory=list)
    capture_mode: str = Field(default="scheduled", pattern=r"^(scheduled|manual_prelaunch|seed_local)$")


@router.post("/run")
def run_mops_archive(req: MopsOpenapiArchiveRequest):
    if not req.run_id.startswith(f"mops-openapi-archive-{req.run_date}-"):
        raise HTTPException(
            status_code=422,
            detail={"error": "mops_archive_run_id_date_mismatch"},
        )
    try:
        result = run_mops_openapi_daily_archive(
            run_id=req.run_id,
            run_date=req.run_date,
            holidays=req.holidays,
            capture_mode=req.capture_mode,
        )
    except MopsArchiveUrlNotAllowed:
        logger.warning("mops_openapi_archive blocked disallowed URL (run_id=%s)", req.run_id)
        raise HTTPException(status_code=400, detail={"error": "mops_archive_url_not_allowed"})
    except ValueError:
        logger.warning("mops_openapi_archive invalid request (run_id=%s)", req.run_id)
        raise HTTPException(status_code=422, detail={"error": "mops_archive_invalid_request"})
    except RuntimeError:
        logger.exception("mops_openapi_archive runtime failure (run_id=%s)", req.run_id)
        raise HTTPException(status_code=503, detail={"error": "mops_archive_unavailable"})
    if not (isinstance(result, dict) and result.get("status") == "ok"):
        logger.warning("mops_openapi_archive non-ok result (run_id=%s): %r", req.run_id, result)
    return _public_result(result)
