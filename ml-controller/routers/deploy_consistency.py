"""Read-only GET /deploy/consistency route authenticated by dedicated monitoring token.

Implements SPEC §2a & Wei 12/14 AQ Q1(B):
  - Auth header: X-Monitoring-Read-Token compared via hmac.compare_digest against
    MONITORING_CONTROLLER_READ_TOKEN (isolated from ML_CONTROLLER_SECRET).
  - Fail-closed: missing/empty MONITORING_CONTROLLER_READ_TOKEN returns HTTP 503
    {"status": "unconfigured"}.
  - Missing/mismatched header (including ML_CONTROLLER_SECRET or non-ASCII values)
    returns HTTP 401 without echoing any token material.
"""
from __future__ import annotations

import hmac
import os

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse

from services import deploy_consistency as deploy_consistency_service

router = APIRouter()

MONITORING_READ_TOKEN_ENV = "MONITORING_CONTROLLER_READ_TOKEN"
MONITORING_READ_TOKEN_HEADER = "X-Monitoring-Read-Token"


@router.get("/deploy/consistency")
async def get_deploy_consistency(request: Request):
    expected = os.environ.get(MONITORING_READ_TOKEN_ENV, "").strip()
    if not expected:
        return JSONResponse(status_code=503, content={"status": "unconfigured"})

    provided = request.headers.get(MONITORING_READ_TOKEN_HEADER, "")
    if not provided or not hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8")):
        raise HTTPException(status_code=401, detail="Invalid monitoring read token")

    return await deploy_consistency_service.async_snapshot()
