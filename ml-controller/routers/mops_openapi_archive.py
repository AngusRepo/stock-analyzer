"""Router for daily TWSE/TPEx MOPS OpenAPI & mopsfin dividend CSV archive (board#617 / #595)."""
from __future__ import annotations

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from services.mops_openapi_archive import (
    MopsArchiveUrlNotAllowed,
    run_mops_openapi_daily_archive,
)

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
        return run_mops_openapi_daily_archive(
            run_id=req.run_id,
            run_date=req.run_date,
            holidays=req.holidays,
            capture_mode=req.capture_mode,
        )
    except MopsArchiveUrlNotAllowed as exc:
        raise HTTPException(status_code=400, detail={"error": str(exc)})
    except ValueError as exc:
        raise HTTPException(status_code=422, detail={"error": str(exc)})
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail={"error": str(exc)})
