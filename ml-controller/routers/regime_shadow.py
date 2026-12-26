"""HMM v4 shadow daily execution router (board#733 S5).

POST /regime/shadow-v4/run {run_date}
  1. Confirm `run_date` is a trading day (via `market_trading_sessions`).
  2. Load causal TAIEX price series via `load_v4_env(run_date)`.
  3. If any shadow candidate model is missing/stale and policy is approved, spawn
     `maintain_shadow_hmm_v4` non-blocking (same pattern as `hmm_maintenance_dispatch`).
  4. Call ml-service `POST /regime/shadow-v4/infer` for each candidate (`v4c`, `v4d`, `a3`).
  5. Read previous session shadow JSON (or E0 seed with verified checksum on Day 1)
     and apply contract-locked posterior hysteresis.
  6. Write-once `market_regime_shadow_v4/daily/<candidate>/<run_date>.json`.

Strictly isolated from v2 serving:
- Never pushes to Worker KV or writes D1 tables.
- Never imports the v2 serving regime router or transition-guard evidence pack.
"""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone
import json
import logging
import math
import os
from typing import Any, Callable, Mapping

import httpx
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from services.hmm_input_contract import (
    SHADOW_CANDIDATES,
    SHADOW_CONTRACT_HASHES,
    checksum,
    get_shadow_contract,
    shadow_contract_hash,
)
from services.hmm_v4_inputs import is_trading_session, load_v4_env
from services.ml_service_auth import MlServiceTokenMissing, ml_service_headers

logger = logging.getLogger("regime_shadow")
router = APIRouter()

TW_TZ = timezone(timedelta(hours=8))
SHADOW_GCS_PREFIX = "market_regime_shadow_v4"
SHADOW_DAILY_SCHEMA = "hmm-shadow-v4-daily-v1"
SHADOW_POLICY_SCHEMA = "hmm-shadow-v4-maintenance-policy-v1"
SHADOW_REFRESH_AFTER_DAYS = 28
SHADOW_MAX_AGE_DAYS = 35
SHADOW_MAX_ATTEMPTS = 2
REGIME_LABELS = ("bull_market", "volatile", "sideways", "bear_market")
OFFICIAL_HOLIDAY_SCHEDULE_SOURCES = frozenset({
    "twse.openapi.holidaySchedule",
    "twse.rwd.holidaySchedule",
})


class ShadowV4RunRequest(BaseModel):
    run_date: str
    candidates: list[str] | None = None


def _assert_shadow_path(path: str) -> str:
    normalized = str(path or "").lstrip("/")
    if not normalized.startswith(f"{SHADOW_GCS_PREFIX}/") or normalized.startswith("market_regime/"):
        raise ValueError(f"HMM_SHADOW_V4_FORBIDDEN_PATH:{normalized}")
    return normalized


def _get_gcs_bucket():
    from google.cloud import storage

    return storage.Client().bucket(os.environ.get("GCS_BUCKET_NAME", "stockvision-models"))


def _read_gcs_json(bucket: Any, path: str) -> dict[str, Any] | None:
    from google.api_core.exceptions import NotFound

    blob = bucket.blob(_assert_shadow_path(path))
    try:
        return json.loads(blob.download_as_text())
    except NotFound:
        return None


def _write_once_gcs_json(bucket: Any, path: str, payload: dict[str, Any]) -> str:
    """Write-once JSON to GCS (`if_generation_match=0`).

    Returns `"written"` if newly created, `"already_written"` if existing object matches
    all deterministic fields (excluding `computed_at`), or raises HTTP 409 on conflict.
    """
    from google.api_core.exceptions import PreconditionFailed

    safe_path = _assert_shadow_path(path)
    blob = bucket.blob(safe_path)
    serialized = json.dumps(payload, sort_keys=True, allow_nan=False)
    try:
        blob.upload_from_string(
            serialized,
            content_type="application/json",
            if_generation_match=0,
        )
        return "written"
    except PreconditionFailed:
        existing = json.loads(blob.download_as_text())
        if _semantic_daily_view(existing) == _semantic_daily_view(payload):
            return "already_written"
        logger.error(
            "[regime_shadow] write-once conflict on %s (existing checksum=%s, new checksum=%s)",
            safe_path,
            existing.get("input_checksum"),
            payload.get("input_checksum"),
        )
        raise HTTPException(
            status_code=409,
            detail=f"HMM_SHADOW_DAILY_CONFLICT:{safe_path}",
        )


def _semantic_daily_view(record: Mapping[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in record.items() if k != "computed_at"}


def _parse_ts(value: Any) -> datetime:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("HMM_SHADOW_CLOCK_UNZONED")
    return parsed.astimezone(timezone.utc)


def _shadow_policy_enabled(policy: Any, candidates: tuple[str, ...]) -> bool:
    if not isinstance(policy, dict):
        return False
    if (
        policy.get("enabled") is not True
        or policy.get("schema_version") != SHADOW_POLICY_SCHEMA
        or policy.get("approved_by") != "Wei"
        or not str(policy.get("approval_ref") or "").strip()
        or policy.get("target_prefix") != SHADOW_GCS_PREFIX
        or policy.get("refresh_after_days") != SHADOW_REFRESH_AFTER_DAYS
        or policy.get("max_age_days") != SHADOW_MAX_AGE_DAYS
        or policy.get("max_attempts_per_input") != SHADOW_MAX_ATTEMPTS
        or "gate3_min_agreement" in policy
        or policy.get("gate3_mode") not in (None, "record_only")
    ):
        return False
    contracts = policy.get("contracts")
    if not isinstance(contracts, dict):
        return False
    for cand in candidates:
        contract = get_shadow_contract(cand)
        expected = SHADOW_CONTRACT_HASHES[contract["version"]]
        actual = contracts.get(cand) or contracts.get(contract["version"])
        if actual != expected:
            return False
    return True


def _candidate_refresh_due(metadata: Any, *, now: datetime, contract_hash: str) -> bool:
    try:
        if not isinstance(metadata, dict):
            return True
        if metadata.get("contract_hash") != contract_hash:
            return True
        if not str(metadata.get("artifact_generation") or "").isdigit():
            return True
        trained = _parse_ts(metadata["trained_at"])
        age = now - trained
        return age < timedelta(0) or age >= timedelta(days=SHADOW_REFRESH_AFTER_DAYS)
    except (ValueError, TypeError, KeyError, OverflowError):
        return True


def apply_shadow_hysteresis(
    prev_effective: str | None,
    posterior: Mapping[str, float],
    contract: Mapping[str, Any],
    *,
    prev_pending_label: str | None = None,
    prev_confirm_count: int = 0,
) -> dict[str, Any]:
    """Deterministic single-step hysteresis identical to `ml-service/app/regime_v4.py`."""
    if prev_effective not in REGIME_LABELS:
        raise ValueError(f"HMM_V4_HYSTERESIS_SEED_REQUIRED:{prev_effective}")
    prob_thresh = float(contract["posterior_threshold"])
    confirm_sessions = int(contract["confirm_sessions"])

    raw_l = max(REGIME_LABELS, key=lambda label: float(posterior.get(label, 0.0)))
    raw_prob = float(posterior.get(raw_l, 0.0))
    if not math.isfinite(raw_prob):
        raise ValueError("HMM_V4_POSTERIOR_NON_FINITE")

    pending_label = prev_pending_label
    confirm_count = int(prev_confirm_count)
    effective = prev_effective
    switched = False

    if raw_l != prev_effective and raw_prob >= prob_thresh:
        if raw_l == pending_label:
            confirm_count += 1
        else:
            pending_label = raw_l
            confirm_count = 1
        if confirm_count >= confirm_sessions:
            effective = raw_l
            pending_label = None
            confirm_count = 0
            switched = True
    else:
        pending_label = None
        confirm_count = 0

    return {
        "prev_effective_label": prev_effective,
        "raw_label": raw_l,
        "effective_label": effective,
        "pending_label": pending_label,
        "confirm_count": confirm_count,
        "switched": switched,
    }


def _load_previous_hysteresis_state(
    bucket: Any,
    candidate: str,
    prev_session_date: str,
    contract_hash: str,
) -> tuple[str, str | None, int, str | None]:
    """Return `(prev_effective, prev_pending_label, prev_confirm_count, seed_checksum_or_none)`.

    Uses previous trading session's shadow JSON if present; otherwise loads E0 seed
    (`market_regime_shadow_v4/seeds/<candidate>/seed.json`) and verifies its checksum.
    Never falls back to argmax.
    """
    prev_path = f"{SHADOW_GCS_PREFIX}/daily/{candidate}/{prev_session_date}.json"
    prev_doc = _read_gcs_json(bucket, prev_path)
    if prev_doc is not None:
        prev_eff = prev_doc.get("effective_label")
        if prev_eff not in REGIME_LABELS:
            raise HTTPException(
                status_code=500,
                detail=f"HMM_SHADOW_PREV_STATE_INVALID:{candidate}:{prev_session_date}",
            )
        return (
            str(prev_eff),
            prev_doc.get("pending_label"),
            int(prev_doc.get("confirm_count") or 0),
            None,
        )

    seed_path = f"{SHADOW_GCS_PREFIX}/seeds/{candidate}/seed.json"
    seed_doc = _read_gcs_json(bucket, seed_path)
    if not isinstance(seed_doc, dict):
        raise HTTPException(
            status_code=409,
            detail=f"HMM_SHADOW_SEED_MISSING:{candidate}:{prev_session_date}",
        )
    seed_checksum = str(seed_doc.get("seed_checksum") or "").strip()
    body_without_checksum = {k: v for k, v in seed_doc.items() if k != "seed_checksum"}
    if not seed_checksum or checksum(body_without_checksum) != seed_checksum:
        raise HTTPException(
            status_code=409,
            detail=f"HMM_SHADOW_SEED_CHECKSUM_MISMATCH:{candidate}",
        )
    if seed_doc.get("seed_date") != prev_session_date:
        raise HTTPException(
            status_code=409,
            detail=f"HMM_SHADOW_SEED_DATE_MISMATCH:{candidate}:{seed_doc.get('seed_date')}!={prev_session_date}",
        )
    if seed_doc.get("shadow_contract_hash") != contract_hash:
        raise HTTPException(
            status_code=409,
            detail=f"HMM_SHADOW_SEED_CONTRACT_MISMATCH:{candidate}",
        )
    seed_eff = seed_doc.get("effective_label")
    if seed_eff not in REGIME_LABELS:
        raise HTTPException(
            status_code=409,
            detail=f"HMM_SHADOW_SEED_LABEL_INVALID:{candidate}:{seed_eff}",
        )
    return (
        str(seed_eff),
        seed_doc.get("pending_label"),
        int(seed_doc.get("confirm_count") or 0),
        seed_checksum,
    )


async def _spawn_shadow_maintenance(payload: dict[str, Any]) -> str:
    from services.modal_client import _lookup

    fn = await asyncio.to_thread(_lookup, "maintain_shadow_hmm_v4")
    call = await fn.spawn.aio(payload)
    return str(call.object_id)


async def _call_ml_service_infer(candidate: str, market_env: dict[str, Any]) -> dict[str, Any]:
    base_url = os.environ.get("ML_SERVICE_URL", "").strip().rstrip("/")
    if not base_url:
        raise HTTPException(status_code=503, detail="ML_SERVICE_URL_NOT_CONFIGURED")
    try:
        headers = ml_service_headers()
    except MlServiceTokenMissing as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    async with httpx.AsyncClient(timeout=60.0) as client:
        resp = await client.post(
            f"{base_url}/regime/shadow-v4/infer",
            json={"candidate": candidate, "market_env": market_env, "force_retrain": False},
            headers=headers,
        )
    if resp.status_code != 200:
        raise HTTPException(
            status_code=resp.status_code,
            detail=f"HMM_SHADOW_INFER_FAILED:{candidate}:{resp.text[:300]}",
        )
    return resp.json()


def _default_kv_read(key: str) -> str | None:
    from services import kv_client

    return kv_client.get(key, strict=True)


def _confirm_non_trading_day(
    run_date: str,
    *,
    kv_read: Callable[[str], str | None] | None = None,
) -> tuple[bool, str]:
    """Confirm whether a date missing from `market_trading_sessions` is a known non-trading day.

    - Weekends (Sat/Sun) are confirmed non-trading days (`reason="weekend"`).
    - Weekdays require explicit confirmation from the authoritative TWSE holiday calendar in KV
      (`holiday:<date>` or `market:twse_holiday_schedule:v2:<year>`).
    - If a weekday is neither in `market_trading_sessions` nor confirmed as a holiday,
      returns `(False, "calendar_missing")` so the caller fails closed.
    """
    target = date.fromisoformat(run_date)
    if target.weekday() >= 5:
        return True, "weekend"

    reader = kv_read or _default_kv_read
    try:
        override = reader(f"holiday:{run_date}")
        if override:
            return True, "holiday_kv"
        raw_schedule = reader(f"market:twse_holiday_schedule:v2:{target.year}")
        if raw_schedule:
            packet = json.loads(raw_schedule)
            if (
                isinstance(packet, dict)
                and packet.get("schemaVersion") == "twse-holiday-schedule-v2"
                and packet.get("source") in OFFICIAL_HOLIDAY_SCHEDULE_SOURCES
                and isinstance(packet.get("dates"), list)
                and run_date in packet["dates"]
            ):
                return True, "twse_schedule"
    except Exception as exc:
        logger.warning(
            "[regime_shadow] calendar_missing holiday lookup failed for %s: %s",
            run_date,
            exc,
        )
        return False, "calendar_missing"

    return False, "calendar_missing"


async def run_shadow_v4(
    run_date: str,
    *,
    candidates: list[str] | None = None,
    market_client: Any = None,
    bucket: Any = None,
    infer_fn: Callable[[str, dict[str, Any]], Any] | None = None,
    spawn_fn: Callable[[dict[str, Any]], Any] | None = None,
    clock: Callable[[], datetime] | None = None,
    kv_read: Callable[[str], str | None] | None = None,
    min_sessions: int = 500,
) -> dict[str, Any]:
    """Execute one daily HMM v4 shadow run (GCS-only, zero KV/D1/serving writes)."""
    now = (clock or (lambda: datetime.now(timezone.utc)))()
    selected = tuple(candidates or SHADOW_CANDIDATES)
    for cand in selected:
        try:
            get_shadow_contract(cand)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    try:
        trading = await asyncio.to_thread(is_trading_session, run_date, market_client=market_client)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    if not trading:
        is_closed, closed_reason = await asyncio.to_thread(
            _confirm_non_trading_day,
            run_date,
            kv_read=kv_read,
        )
        if not is_closed:
            logger.error(
                "[regime_shadow] calendar_missing: weekday run_date=%s absent from market_trading_sessions and unconfirmed as holiday",
                run_date,
            )
            raise HTTPException(
                status_code=503,
                detail=f"HMM_V4_SESSION_NOT_READY:calendar_missing:{run_date}",
            )
        return {
            "status": "skipped_non_trading_day",
            "reason": closed_reason,
            "run_date": run_date,
            "candidates": {},
            "maintenance": "skipped",
        }

    try:
        env = await asyncio.to_thread(
            load_v4_env,
            run_date,
            market_client=market_client,
            min_sessions=min_sessions,
        )
    except ValueError as exc:
        logger.warning("[regime_shadow] input validation failed for %s: %s", run_date, exc)
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    run_date_eod = datetime.fromisoformat(f"{run_date}T23:59:59+08:00").astimezone(timezone.utc)
    now_utc = now.astimezone(timezone.utc)
    effective_as_of = min(now_utc, run_date_eod)
    env["inference_as_of"] = effective_as_of.astimezone(TW_TZ).isoformat()
    if len(env["dates"]) < 2:
        raise HTTPException(status_code=422, detail="HMM_V4_PRICE_GAP:no_previous_session")
    prev_session_date = env["dates"][-2]

    bkt = bucket or await asyncio.to_thread(_get_gcs_bucket)

    # Check if maintenance is due and spawn S4 non-blocking.
    # Only live runs for the current Taiwan date may dispatch maintenance; past-date
    # backfills carry a truncated market_env ending at run_date and must never retrain.
    now_tw_date = now.astimezone(TW_TZ).date().isoformat()
    maintenance_status = "not_due"
    maintenance_call_id: str | None = None
    if now_tw_date != run_date:
        maintenance_status = "skipped_backfill"
    else:
        policy = await asyncio.to_thread(_read_gcs_json, bkt, f"{SHADOW_GCS_PREFIX}/maintenance-policy.json")
        lease = await asyncio.to_thread(_read_gcs_json, bkt, f"{SHADOW_GCS_PREFIX}/maintenance-lease.json")
        due_candidates: list[str] = []
        for cand in selected:
            meta = await asyncio.to_thread(_read_gcs_json, bkt, f"{SHADOW_GCS_PREFIX}/{cand}/metadata.json")
            if _candidate_refresh_due(meta, now=now, contract_hash=shadow_contract_hash(cand)):
                due_candidates.append(cand)

        if due_candidates:
            if not _shadow_policy_enabled(policy, tuple(due_candidates)):
                maintenance_status = "not_approved"
            elif lease and _parse_ts(lease["expires_at"]) > now:
                maintenance_status = "running"
            else:
                spawner = spawn_fn or _spawn_shadow_maintenance
                try:
                    maint_payload = {
                        "mode": "live",
                        "candidates": due_candidates,
                        "market_env": env,
                        "required_until": (now + timedelta(days=1)).isoformat(),
                    }
                    maintenance_call_id = await asyncio.wait_for(spawner(maint_payload), timeout=15)
                    maintenance_status = "dispatched"
                except Exception:
                    logger.exception("[regime_shadow] shadow maintenance dispatch failed")
                    maintenance_status = "dispatch_failed"

    infer_callable = infer_fn or _call_ml_service_infer
    candidate_results: dict[str, Any] = {}

    for cand in selected:
        contract = get_shadow_contract(cand)
        c_hash = shadow_contract_hash(cand)
        infer_res = await infer_callable(cand, env)
        model_trained_at = (infer_res.get("model") or {}).get("trained_at")
        if not model_trained_at:
            raise HTTPException(
                status_code=503,
                detail=f"HMM_V4_TRAINED_AT_MISSING:{cand}",
            )
        try:
            trained_ts = _parse_ts(model_trained_at)
        except ValueError as exc:
            raise HTTPException(
                status_code=503,
                detail=f"HMM_V4_TRAINED_AT_INVALID:{cand}",
            ) from exc
        if trained_ts > effective_as_of:
            raise HTTPException(
                status_code=409,
                detail=f"HMM_V4_MODEL_TRAINED_AFTER_AS_OF:{cand}",
            )
        posterior = infer_res["posterior"]

        prev_eff, prev_pending, prev_confirm, seed_checksum = await asyncio.to_thread(
            _load_previous_hysteresis_state,
            bkt,
            cand,
            prev_session_date,
            c_hash,
        )
        hyst = apply_shadow_hysteresis(
            prev_eff,
            posterior,
            contract,
            prev_pending_label=prev_pending,
            prev_confirm_count=prev_confirm,
        )

        daily_record: dict[str, Any] = {
            "schema_version": SHADOW_DAILY_SCHEMA,
            "run_date": run_date,
            "candidate": cand,
            "shadow_contract_version": contract["version"],
            "shadow_contract_hash": c_hash,
            "input_checksum": env["hmm_v4_input_checksum"],
            "model": infer_res["model"],
            "raw_label": hyst["raw_label"],
            "posterior": {label: float(posterior[label]) for label in REGIME_LABELS},
            "prev_effective_label": hyst["prev_effective_label"],
            "effective_label": hyst["effective_label"],
            "pending_label": hyst["pending_label"],
            "confirm_count": hyst["confirm_count"],
            "computed_at": now.astimezone(TW_TZ).isoformat(),
        }
        if seed_checksum is not None:
            daily_record["hysteresis_seed_checksum"] = seed_checksum

        daily_path = f"{SHADOW_GCS_PREFIX}/daily/{cand}/{run_date}.json"
        write_status = await asyncio.to_thread(_write_once_gcs_json, bkt, daily_path, daily_record)
        candidate_results[cand] = {
            "status": write_status,
            "gcs_path": daily_path,
            "raw_label": daily_record["raw_label"],
            "effective_label": daily_record["effective_label"],
            "confirm_count": daily_record["confirm_count"],
            "used_seed": seed_checksum is not None,
        }

    return {
        "status": "ok",
        "run_date": run_date,
        "input_checksum": env["hmm_v4_input_checksum"],
        "maintenance": maintenance_status,
        "maintenance_call_id": maintenance_call_id,
        "candidates": candidate_results,
    }


@router.post("/regime/shadow-v4/run")
async def regime_shadow_v4_run_endpoint(req: ShadowV4RunRequest):
    return await run_shadow_v4(req.run_date, candidates=req.candidates)
