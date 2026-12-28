"""
routers/status.py — GET /model-status

回傳 Controller 版本 + ML Service 連線狀態 + 停寫旗標 (`db:maintenance:write_freeze`) 唯讀狀態。
"""
import asyncio
import os
import logging
import httpx
from fastapi import APIRouter, Query
from services.write_freeze import get_write_freeze_status_report

_VERSION = "12.3.0"  # avoid circular import from main

logger = logging.getLogger(__name__)
router = APIRouter()

_ML_SERVICE_URL = os.environ.get("ML_SERVICE_URL", "")
_USE_MODAL      = bool(os.environ.get("MODAL_TOKEN_ID", ""))


def _is_truthy_fresh(value: str | None) -> bool:
    return (value or "").strip().lower() in {"1", "true", "yes"}


@router.get("/model-status")
async def get_model_status(fresh: str | None = Query(default=None)):
    backend = "modal" if _USE_MODAL else ("cloud_run" if _ML_SERVICE_URL else "none")
    ml_health = {"status": "unknown"}

    if _ML_SERVICE_URL:
        try:
            async with httpx.AsyncClient(timeout=10) as client:
                resp = await client.get(f"{_ML_SERVICE_URL}/health")
                ml_health = resp.json() if resp.status_code == 200 else {"status": "error", "http": resp.status_code}
        except Exception as e:
            ml_health = {"status": "error", "message": str(e)}

    write_freeze = await asyncio.to_thread(
        get_write_freeze_status_report,
        service_version=_VERSION,
        bypass_cache=_is_truthy_fresh(fresh),
    )

    return {
        "version":             _VERSION,
        "backend":             backend,
        "ml_service":          ml_health,
        "overall":             "ok" if ml_health.get("status") == "ok" else "degraded",
        "write_freeze_active": bool(write_freeze["active"]),
        "write_freeze":        write_freeze,
    }
