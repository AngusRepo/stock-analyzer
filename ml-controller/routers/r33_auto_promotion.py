"""R33 monthly auto-promotion HTTP routes (SPEC §5 P2, §14-1, §14-7; board#838).

Endpoints (mounted with controller service-token auth ``verify_token`` in ``main.py``):
  - ``POST /r33/auto_promotion/run``: validates ``as_of`` and dry_run-only ``rehearsal``
    (``assume_live_cohort`` + optional ``cohort_id``), checks ``ml:r33:auto_promotion:mode``
    (returning immediate ``off`` when disabled), and dispatches the Cloud Run Job
    ``r33-auto-promotion`` via ``CloudRunJobsClient(require_source_alignment=True)`` returning
    HTTP 202 + ``run_id`` (or ``status="already_running"`` when a Job execution is already active).
  - ``GET  /r33/auto_promotion/status``: read-only status (optional ``cohort_id`` query param).
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
import logging
import os
import uuid

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from services.cloud_run_jobs_client import CloudRunJobsClient, JobAlreadyRunningError
from services.r33_auto_promotion import (
    AutoPromotionBadRequest,
    _validate_rehearsal,
    get_auto_promotion_status,
    load_policy,
)
from services.r33_cutover_io import AUTO_PROMOTION_MODE_KEY, kv_read_raw, parse_auto_promotion_mode

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/r33/auto_promotion", tags=["r33-auto-promotion"])

R33_AUTO_PROMOTION_JOB_NAME = (
    os.environ.get("R33_AUTO_PROMOTION_JOB_NAME", "r33-auto-promotion").strip() or "r33-auto-promotion"
)
_DISPATCH_LOCK = asyncio.Lock()


def _jobs_client() -> CloudRunJobsClient:
    job_name = (
        os.environ.get("R33_AUTO_PROMOTION_JOB_NAME", R33_AUTO_PROMOTION_JOB_NAME).strip()
        or "r33-auto-promotion"
    )
    return CloudRunJobsClient(job_name=job_name, require_source_alignment=True)


def _read_mode() -> str:
    return parse_auto_promotion_mode(kv_read_raw(AUTO_PROMOTION_MODE_KEY))


class RehearsalPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    assume_live_cohort: str | None = Field(default=None, min_length=1, max_length=200)
    cohort_id: str | None = Field(default=None, min_length=1, max_length=200)


class AutoPromotionRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    as_of: str | None = Field(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$")
    rehearsal: RehearsalPayload | None = None
    run_id: str | None = Field(default=None, min_length=1, max_length=160)
    callback_task: str | None = Field(default=None, min_length=1, max_length=120)
    scheduler_ticket_id: str | None = Field(default=None, min_length=1, max_length=160)
    scheduler_run_id: str | None = Field(default=None, min_length=1, max_length=160)


@router.post("/run", status_code=202)
async def r33_auto_promotion_run(req: AutoPromotionRunRequest | None = None):
    payload = req or AutoPromotionRunRequest()
    rehearsal_raw = (
        payload.rehearsal.model_dump(exclude_none=True) if payload.rehearsal is not None else None
    )
    try:
        mode = await asyncio.to_thread(_read_mode)
        validated_rehearsal = _validate_rehearsal(rehearsal_raw, mode)
    except AutoPromotionBadRequest as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    # Fail-closed mode=off returns immediately with ZERO job dispatch and ZERO writes.
    if mode == "off":
        _, policy_checksum = load_policy()
        return JSONResponse(
            status_code=200,
            content={
                "status": "off",
                "mode": "off",
                "cohort_id": None,
                "policy_checksum": policy_checksum,
            },
        )

    resolved_as_of = (
        payload.as_of
        or (datetime.now(timezone.utc) + timedelta(hours=8)).date().isoformat()
    )
    run_id = (payload.run_id or "").strip() or f"r33-auto-promo-{resolved_as_of}-{uuid.uuid4().hex[:12]}"
    callback_task = (payload.callback_task or "").strip() or "r33-auto-promotion"
    env_overrides: dict[str, str] = {
        "R33_AUTO_PROMOTION_AS_OF": resolved_as_of,
        "R33_AUTO_PROMOTION_RUN_ID": run_id,
        "R33_AUTO_PROMOTION_CALLBACK_TASK": callback_task,
    }
    if payload.scheduler_ticket_id and payload.scheduler_ticket_id.strip():
        env_overrides["R33_AUTO_PROMOTION_SCHEDULER_TICKET_ID"] = payload.scheduler_ticket_id.strip()
    if payload.scheduler_run_id and payload.scheduler_run_id.strip():
        env_overrides["R33_AUTO_PROMOTION_SCHEDULER_RUN_ID"] = payload.scheduler_run_id.strip()
    if validated_rehearsal is not None:
        env_overrides["R33_AUTO_PROMOTION_REHEARSAL_JSON"] = json.dumps(
            validated_rehearsal, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        )

    async with _DISPATCH_LOCK:
        client = _jobs_client()
        try:
            execution = await asyncio.to_thread(client.run_job, env_overrides=env_overrides)
        except JobAlreadyRunningError as exc:
            return JSONResponse(
                status_code=200,
                content={
                    "status": "already_running",
                    "mode": mode,
                    "run_id": run_id,
                    "as_of": resolved_as_of,
                    "execution_id": exc.execution.execution_id,
                    "execution_name": exc.execution.execution_name,
                },
            )
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except Exception as exc:  # noqa: BLE001
            logger.exception("Failed to trigger r33-auto-promotion Cloud Run Job")
            raise HTTPException(
                status_code=502,
                detail=f"r33_auto_promotion_job_dispatch_failed:{type(exc).__name__}:{exc}",
            ) from exc

    return JSONResponse(
        status_code=202,
        content={
            "status": "triggered",
            "mode": mode,
            "run_id": run_id,
            "as_of": resolved_as_of,
            "execution_id": execution.execution_id,
            "execution_name": execution.execution_name,
        },
    )


@router.get("/status")
async def r33_auto_promotion_status(cohort_id: str | None = Query(default=None, min_length=1, max_length=200)):
    return await asyncio.to_thread(get_auto_promotion_status, cohort_id=cohort_id)
