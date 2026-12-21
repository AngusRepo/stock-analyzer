"""R33 monthly auto-promotion HTTP routes (SPEC §5 P2, board#838).

Endpoints (mounted with controller service-token auth ``verify_token`` in ``main.py``):
  - ``POST /r33/auto_promotion/run``: accepts ONLY ``as_of`` and dry_run-only ``rehearsal``.
  - ``GET  /r33/auto_promotion/status``: read-only status (optional ``cohort_id`` query param).
"""
from __future__ import annotations

import asyncio
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field

from services.r33_auto_promotion import (
    AutoPromotionBadRequest,
    get_auto_promotion_status,
    run_auto_promotion,
)

router = APIRouter(prefix="/r33/auto_promotion", tags=["r33-auto-promotion"])


class RehearsalPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    assume_live_cohort: str = Field(min_length=1, max_length=200)


class AutoPromotionRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    as_of: str | None = Field(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$")
    rehearsal: RehearsalPayload | None = None


@router.post("/run")
async def r33_auto_promotion_run(req: AutoPromotionRunRequest | None = None):
    payload = req or AutoPromotionRunRequest()
    rehearsal = payload.rehearsal.model_dump() if payload.rehearsal is not None else None
    try:
        return await asyncio.to_thread(
            run_auto_promotion,
            as_of=payload.as_of,
            rehearsal=rehearsal,
        )
    except AutoPromotionBadRequest as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/status")
async def r33_auto_promotion_status(cohort_id: str | None = Query(default=None, min_length=1, max_length=200)):
    return await asyncio.to_thread(get_auto_promotion_status, cohort_id=cohort_id)
