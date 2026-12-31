"""
regime.py — Market regime compute + KV push endpoint

POST /regime/compute
  1. Fetch latest market_env from Worker D1
  2. Call ml-service /regime/current (HMM predict)
  3. Push result to Worker KV via push_optuna_result(source='regime', ...)
     Worker writes market_regime_state and mirrors legacy ml:regime keys during migration.

Trigger: Worker cron `50 10 * * 1-5` (18:50 TW) — after adapt, before EOD
Design: memory/project_regime_pipeline_broken.md (Sprint 4-2 revisit / 2026-04-17 #30)
"""
from __future__ import annotations

import asyncio
import uuid
import os
import json
import logging
from datetime import datetime, timezone, timedelta
from typing import Any

import httpx
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
from services.kv_pusher import push_optuna_result
from services.market_regime_evidence import build_regime_evidence_pack
from services.hmm_market_inputs import load_hmm_market_env, latest_hmm_input_date
from services.hmm_input_contract import CONTRACT_HASH
from services.ml_service_auth import MlServiceTokenMissing, ml_service_headers

logger = logging.getLogger("regime")
router = APIRouter()
_REGIME_COMPUTE_LOCK = asyncio.Lock()
MARKET_D1_CLIENT = client_proxy_for_domain(D1DataDomain.MARKET)

TW_TZ = timezone(timedelta(hours=8))

ML_SERVICE_URL    = os.environ.get("ML_SERVICE_URL", "")
FINLAB_MACRO_CONTEXT_DATASETS = (
    "tw_business_indicators",
    "tw_total_pmi",
    "tw_total_nmi",
    "tw_monetary_aggregates",
)


# Card #955 Batch 955-b2: Additive PG-native SQL builder (Phase 1 — not wired at runtime).
def build_latest_finlab_macro_quality_rows_pg_sql(dataset_count: int) -> str:
    if dataset_count < 1:
        raise ValueError("dataset_count must be >= 1")
    placeholders = ", ".join(f"${idx}" for idx in range(1, dataset_count + 1))
    date_param = f"${dataset_count + 1}"
    limit_param = f"${dataset_count + 2}"
    return (
        "SELECT source, dataset, as_of_date, freshness_status, missing_rate, "
        "latest_materialization, metrics_json, created_at "
        "FROM market.source_quality_metrics "
        f"WHERE source = 'finlab' AND dataset IN ({placeholders}) "
        f"AND (latest_materialization IS NULL OR substr(latest_materialization, 1, 10) <= {date_param}) "
        "ORDER BY dataset ASC, latest_materialization DESC NULLS LAST, as_of_date DESC, created_at DESC "
        f"LIMIT {limit_param}"
    )


class RegimeComputeRequest(BaseModel):
    force_retrain: bool = False       # Rejected: maintenance owns training.
    run_date: str | None = None       # business date from Worker chain; do not infer during backfills
    live: bool = False                # Explicit live decisions may use a newly admitted model.


class RegimePreflightRequest(BaseModel):
    run_date: str | None = None
    required_until: str
    maintenance_only: bool = False


@router.post('/regime/preflight')
async def regime_preflight(req: RegimePreflightRequest):
    # The maintenance tick (TW 14:00 and 20:00, holidays included) also starts the
    # read-only Modal ephemeral-app inventory in the background; this response never waits for it.
    if req.maintenance_only:
        from services import modal_app_inventory
        modal_app_inventory.start_background()
    return await _regime_preflight(req)


async def _regime_preflight(req: RegimePreflightRequest):
    from services.hmm_maintenance_dispatch import (
        stamp, model_coverage, read_maintenance_state, read_maintenance_attempt, dispatch_maintenance, policy_enabled,
    )
    now = datetime.now(timezone.utc)
    try:
        required_until = stamp(req.required_until)
    except (ValueError, TypeError):
        raise HTTPException(400, 'HMM_DECISION_COVERAGE_INVALID')
    if required_until < now or required_until > now + timedelta(days=9):
        raise HTTPException(400, 'HMM_DECISION_COVERAGE_INVALID')
    latest = await asyncio.to_thread(latest_hmm_input_date, now.astimezone(TW_TZ).date().isoformat())
    if req.run_date is not None and req.run_date != latest:
        raise HTTPException(409, 'HMM_LIVE_REQUIRES_LATEST_QUALIFIED_SESSION')
    metadata, policy, lease = await asyncio.to_thread(read_maintenance_state)
    result = model_coverage(metadata, now, required_until)
    result.update(run_date=latest, required_until=required_until.isoformat(), maintenance='not_due')
    if req.maintenance_only and (not result['refresh_due'] or not policy_enabled(policy)):
        result['maintenance'] = 'not_due' if not result['refresh_due'] else 'not_approved'
        return result
    market_env = await asyncio.to_thread(_fetch_market_env_via_payload_builder, latest)
    market_env['inference_as_of'] = datetime.now(TW_TZ).isoformat()
    result.update(input_checksum=market_env['hmm_input_checksum'],
                  risk_quality_checksum=market_env.get('risk_quality_checksum'))
    if result['refresh_due']:
        if not policy_enabled(policy):
            result['maintenance'] = 'not_approved'
        elif lease and stamp(lease['expires_at']) > now:
            result['maintenance'] = 'running'
        else:
            from services.hmm_input_contract import training_input_key
            previous = await asyncio.to_thread(read_maintenance_attempt, training_input_key(market_env))
            if previous and int(previous.get('attempts', 0)) >= 2:
                result.update(maintenance='attempt_limit', maintenance_attempts=previous['attempts'],
                              maintenance_error=previous.get('error_type'))
                return result
            try:
                call_id = await asyncio.wait_for(dispatch_maintenance({
                    'mode': 'live', 'market_env': market_env, 'required_until': required_until.isoformat(),
                }), timeout=15)
                result.update(maintenance='dispatched', maintenance_call_id=call_id)
            except Exception:
                logger.exception('[Regime] maintenance_dispatch_failed')
                result['maintenance'] = 'dispatch_failed'
    return result


def _extract_regime_surface(info: dict) -> dict:
    raw = (
        info.get("regime_surface")
        or info.get("regime_probabilities")
        or info.get("probabilities")
        or info.get("state_probabilities")
        or {}
    )
    if isinstance(raw, list):
        labels = ["bull_market", "volatile", "sideways", "bear_market"]
        raw = {label: raw[idx] for idx, label in enumerate(labels) if idx < len(raw)}
    if not isinstance(raw, dict):
        return {}
    out: dict[str, float] = {}
    for key, value in raw.items():
        try:
            prob = float(value)
        except (TypeError, ValueError):
            continue
        if prob >= 0:
            out[str(key)] = prob
    return out


def _apply_transition_guard_to_surface(
    surface: dict[str, float], raw_label: str, effective_label: str,
) -> dict[str, float]:
    """Move a rejected raw label's mass to the guard fallback for downstream policy."""
    adjusted = dict(surface)
    if raw_label != effective_label:
        adjusted[effective_label] += adjusted[raw_label]
        adjusted[raw_label] = 0.0
    return adjusted


def _to_float(value: Any) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed == parsed and parsed not in (float("inf"), float("-inf")) else None


def _decode_metrics_json(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if not value:
        return {}
    try:
        parsed = json.loads(str(value))
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _metric_field_entries(metrics: dict[str, Any]) -> list[dict[str, Any]]:
    fields = metrics.get("fields")
    if not isinstance(fields, dict):
        return []
    return [item for item in fields.values() if isinstance(item, dict)]


def _metric_field_value(entry: dict[str, Any] | None) -> float | None:
    return _to_float((entry or {}).get("value"))


def _first_metric_value(metrics: dict[str, Any]) -> float | None:
    for key in ("latest_signal_score", "latest_value", "value"):
        value = _to_float(metrics.get(key))
        if value is not None:
            return value
    for entry in _metric_field_entries(metrics):
        value = _metric_field_value(entry)
        if value is not None:
            return value
    return None


def _first_metric_date(metrics: dict[str, Any], fallback: str | None = None) -> str | None:
    value = metrics.get("latest_signal_date") or metrics.get("latest_date")
    if value:
        return str(value)[:10]
    for entry in _metric_field_entries(metrics):
        date = entry.get("date")
        if date:
            return str(date)[:10]
    return fallback[:10] if fallback else None


def _business_score_for_macro(signal: float | None) -> float | None:
    if signal is None:
        return None
    return max(-1.0, min(1.0, (signal - 31.0) / 14.0))


def _latest_finlab_macro_quality_rows(run_date: str) -> dict[str, dict[str, Any]]:
    placeholders = ",".join("?" for _ in FINLAB_MACRO_CONTEXT_DATASETS)
    rows = MARKET_D1_CLIENT.query(
        f"""
        SELECT source, dataset, as_of_date, freshness_status, missing_rate,
               latest_materialization, metrics_json, created_at
          FROM source_quality_metrics
         WHERE source = 'finlab'
           AND dataset IN ({placeholders})
           AND (latest_materialization IS NULL OR substr(latest_materialization, 1, 10) <= ?)
         ORDER BY dataset ASC, latest_materialization DESC, as_of_date DESC, created_at DESC
         LIMIT ?
        """,
        [*FINLAB_MACRO_CONTEXT_DATASETS, run_date, len(FINLAB_MACRO_CONTEXT_DATASETS) * 5],
    )
    latest: dict[str, dict[str, Any]] = {}
    for row in rows:
        dataset = str(row.get("dataset") or "")
        if dataset and dataset not in latest:
            latest[dataset] = row
    return latest


def _merge_macro_into_latest_history(env_dict: dict[str, Any], run_date: str) -> None:
    history = env_dict.get("history")
    if not isinstance(history, dict) or not history:
        return
    keys = [str(key) for key in history.keys() if str(key) <= run_date]
    if not keys:
        return
    latest_key = sorted(keys)[-1]
    row = history.get(latest_key)
    if not isinstance(row, dict):
        return
    for key in (
        "tw_business_signal",
        "business_indicator_score",
        "tw_business_leading_index",
        "tw_business_coincident_index",
        "pmi",
        "nmi",
        "m1b_yoy",
    ):
        if env_dict.get(key) is not None:
            row[key] = env_dict[key]
    if env_dict.get("tw_business_signal_date"):
        row["tw_business_signal_date"] = env_dict["tw_business_signal_date"]


def _enrich_market_env_with_finlab_macro_context(env_dict: dict[str, Any], run_date: str) -> dict[str, Any]:
    try:
        rows_by_dataset = _latest_finlab_macro_quality_rows(run_date)
    except Exception as exc:
        logger.warning("[Regime] FinLab macro context unavailable: %s", exc)
        return env_dict

    sources: dict[str, Any] = {}
    for dataset, row in rows_by_dataset.items():
        metrics = _decode_metrics_json(row.get("metrics_json"))
        sources[dataset] = {
            "as_of_date": row.get("as_of_date"),
            "latest_materialization": row.get("latest_materialization"),
            "freshness_status": row.get("freshness_status"),
        }
        if dataset == "tw_business_indicators":
            fields = _metric_field_entries(metrics)
            signal = _to_float(metrics.get("latest_signal_score")) or _metric_field_value(fields[0] if fields else None)
            signal_date = str(metrics.get("latest_signal_date") or row.get("latest_materialization") or "")[:10] or None
            leading = _metric_field_value(fields[1] if len(fields) > 1 else None)
            coincident = _metric_field_value(fields[2] if len(fields) > 2 else None)
            env_dict["tw_business_signal"] = signal
            env_dict["tw_business_signal_date"] = signal_date
            env_dict["business_indicator_score"] = _business_score_for_macro(signal)
            env_dict["tw_business_leading_index"] = leading
            env_dict["tw_business_coincident_index"] = coincident
        elif dataset == "tw_total_pmi":
            env_dict["pmi"] = _first_metric_value(metrics)
        elif dataset == "tw_total_nmi":
            env_dict["nmi"] = _first_metric_value(metrics)
        elif dataset == "tw_monetary_aggregates":
            env_dict["m1b_yoy"] = _first_metric_value(metrics)

    if sources:
        env_dict["finlab_macro_context_source"] = sources
        _merge_macro_into_latest_history(env_dict, run_date)
    return env_dict


def _fetch_market_env_via_payload_builder(run_date: str | None = None) -> dict:
    """Use the dedicated single-benchmark HMM contract, separate from ML serving context."""
    now=datetime.now(TW_TZ)
    today=now.strftime("%Y-%m-%d")
    effective_date=run_date or latest_hmm_input_date(today)
    env_dict = load_hmm_market_env(effective_date)
    # Live inference may use a newly approved model on the latest completed session.
    # Explicit historical requests remain bound to that signal day's end.
    env_dict["inference_as_of"]=now.isoformat() if run_date is None or effective_date==today else effective_date+"T23:59:59+08:00"
    _enrich_market_env_with_finlab_macro_context(env_dict, effective_date)
    if run_date is None or effective_date==today:
        env_dict["inference_as_of"]=datetime.now(TW_TZ).isoformat()
    # Macro enrichment modifies history: refresh its checksum before inference.
    from services.hmm_input_contract import checksum
    env_dict["hmm_input_checksum"] = checksum(env_dict["history"])
    return env_dict


REGIME_TRANSIENT_UPSTREAM_STATUSES = {408, 429, 502, 503, 504}
REGIME_UPSTREAM_MAX_ATTEMPTS = 2


async def _request_regime_current(
    client: httpx.AsyncClient,
    *,
    market_env: dict[str, Any],
    force_retrain: bool,
    headers: dict[str, str],
    request_id: str,
    retry_delay_seconds: float = 0.75,
) -> dict[str, Any]:
    last_detail = "unknown upstream failure"
    for attempt in range(1, REGIME_UPSTREAM_MAX_ATTEMPTS + 1):
        try:
            response = await client.post(
                f"{ML_SERVICE_URL}/regime/current",
                headers=headers,
                json={"market_env": market_env, "force_retrain": force_retrain},
                timeout=120.0,
            )
        except httpx.RequestError as exc:
            last_detail = f"{type(exc).__name__}: {exc}"
            logger.error(
                "[Regime] upstream_request_error request_id=%s attempt=%s/%s detail=%s",
                request_id, attempt, REGIME_UPSTREAM_MAX_ATTEMPTS, last_detail,
            )
            if attempt < REGIME_UPSTREAM_MAX_ATTEMPTS:
                await asyncio.sleep(retry_delay_seconds)
                continue
            raise HTTPException(status_code=502, detail=f"ml-service /regime/current request failed: {last_detail}")

        if response.status_code == 200:
            try:
                return response.json()
            except ValueError as exc:
                logger.error("[Regime] upstream_invalid_json request_id=%s detail=%s", request_id, exc)
                raise HTTPException(status_code=502, detail="ml-service /regime/current returned invalid JSON")

        last_detail = f"HTTP {response.status_code}: {response.text[:200]}"
        logger.error(
            "[Regime] upstream_non_200 request_id=%s attempt=%s/%s status=%s body=%s",
            request_id, attempt, REGIME_UPSTREAM_MAX_ATTEMPTS, response.status_code, response.text[:200],
        )
        if response.status_code in REGIME_TRANSIENT_UPSTREAM_STATUSES and attempt < REGIME_UPSTREAM_MAX_ATTEMPTS:
            await asyncio.sleep(retry_delay_seconds)
            continue
        raise HTTPException(status_code=502, detail=f"ml-service /regime/current {last_detail}")
    raise HTTPException(status_code=502, detail=f"ml-service /regime/current {last_detail}")


@router.post("/regime/compute")
async def regime_compute(req: RegimeComputeRequest = RegimeComputeRequest()):
    """Compute current market regime via ml-service HMM and push Worker market_regime_state.

    Response:
      {
        "regime_label_en": "bull_market|volatile|sideways|bear_market",
        "regime_index":    int,
        "kv_push_ok":      bool,
        "computed_at":     ISO8601,
      }
    """
    if req.force_retrain:
        raise HTTPException(status_code=409, detail="HMM_INFERENCE_CANNOT_RETRAIN; use an explicitly approved training job")
    if not ML_SERVICE_URL:
        raise HTTPException(status_code=500, detail="ML_SERVICE_URL not set")
    try:
        headers = ml_service_headers()
    except MlServiceTokenMissing as exc:
        raise HTTPException(status_code=500, detail=str(exc))

    request_id = uuid.uuid4().hex
    logger.info("[Regime] compute_start request_id=%s force_retrain=%s run_date=%s", request_id, req.force_retrain, req.run_date)

    async with _REGIME_COMPUTE_LOCK:
        try:
            market_env = await asyncio.to_thread(_fetch_market_env_via_payload_builder, req.run_date)
        except Exception as e:
            logger.error("[Regime] load_market_env_failed request_id=%s detail=%s", request_id, e)
            raise HTTPException(status_code=502, detail=f"load_market_env failed: {e}")

        if req.live:
            latest = await asyncio.to_thread(latest_hmm_input_date, datetime.now(TW_TZ).date().isoformat())
            if market_env.get('requested_run_date') != latest:
                raise HTTPException(409, 'HMM_LIVE_REQUIRES_LATEST_QUALIFIED_SESSION')
            market_env['inference_as_of'] = datetime.now(TW_TZ).isoformat()

        if not market_env.get("history"):
            raise HTTPException(status_code=404, detail="market_env has empty history")

        async with httpx.AsyncClient() as client:
            info = await _request_regime_current(
                client,
                market_env=market_env,
                force_retrain=req.force_retrain,
                headers=headers,
                request_id=request_id,
            )
            label_en  = info.get("regime_label_en", "sideways")
            reg_idx   = int(info.get("regime_index", 2))
            hmm_state = info.get("hmm_state", -1)
            label_zh  = info.get("label_zh", "")
            regime_surface = _extract_regime_surface(info)
            surface_total = sum(regime_surface.values())
            expected_labels = {"bull_market", "volatile", "sideways", "bear_market"}
            if set(regime_surface) != expected_labels or not (0.999 <= surface_total <= 1.001):
                raise HTTPException(
                    status_code=502,
                    detail=f"ml-service returned invalid regime_surface: keys={sorted(regime_surface)} total={surface_total}",
                )
            feature_date = str(info.get("feature_date") or "")
            proxy_date = str(market_env.get("market_proxy_latest_date") or "")
            if proxy_date and feature_date != proxy_date:
                raise HTTPException(
                    status_code=502,
                    detail=f"regime feature lineage mismatch: feature_date={feature_date} proxy_date={proxy_date}",
                )
        provenance = info.get("hmm_provenance") or {}
        if provenance.get("input_contract") != CONTRACT_HASH or provenance.get("input_checksum") != market_env.get("hmm_input_checksum") or provenance.get("risk_quality_checksum") != market_env.get("risk_quality_checksum") or provenance.get("inference_as_of") != market_env.get("inference_as_of"):
            raise HTTPException(status_code=502, detail="HMM_PROVENANCE_MISMATCH")
        evidence_pack = build_regime_evidence_pack(market_env, raw_label=label_en)
        evidence_pack["hmm_provenance"] = provenance
        evidence_pack["hmm_semantic_mapping_version"] = info.get("semantic_mapping_version", "legacy_artifact_map_v1")
        evidence_pack["hmm_state_semantic_map"] = info.get("state_semantic_map", {})
        evidence_pack["hmm_raw_regime_index"] = reg_idx
        effective_label = evidence_pack["effective_label"]
        evidence_pack["hmm_raw_regime_surface"] = regime_surface
        regime_surface = _apply_transition_guard_to_surface(regime_surface, label_en, effective_label)
        effective_policy = (info.get("regime_policies") or {}).get(effective_label)
        if effective_label != label_en and (
            not isinstance(effective_policy, dict)
            or "consensus_threshold" not in effective_policy
            or not isinstance(effective_policy.get("weight_multipliers"), dict)
        ):
            raise HTTPException(status_code=502, detail="effective regime policy missing from HMM response")
        consensus_threshold = (effective_policy or info).get("consensus_threshold", 0.60)
        weight_multipliers = (effective_policy or info).get("weight_multipliers", {})
        if effective_label != label_en:
            reg_idx = {"bull_market": 0, "volatile": 1, "sideways": 2, "bear_market": 3}[effective_label]
            label_zh = effective_policy.get("label", label_zh)

        # Push to Worker KV — source='regime' → worker writes market_regime_state plus legacy mirrors
        kv_push_ok = False
        try:
            result = await asyncio.to_thread(
                push_optuna_result,
                source="regime",
                params={
                    "label":               effective_label,
                    "raw_label":           label_en,
                    "regime_index":        reg_idx,
                    "hmm_state":           hmm_state,
                    "label_zh":            label_zh,
                    "regime_surface":      regime_surface,
                    "consensus_threshold": consensus_threshold,
                    "weight_multipliers":  weight_multipliers,
                    "regime_evidence":     evidence_pack,
                    "transition_guard":    evidence_pack["transition_guard"],
                    "monitors":            evidence_pack["monitors"],
                },
                meta={
                    "computed_at": info.get("computed_at", datetime.now(TW_TZ).isoformat()),
                    "run_date": market_env.get("requested_run_date"),
                },
            )
            kv_push_ok = bool(result.get("success", False))
        except Exception as e:
            logger.error(f"[Regime] KV push failed: {e}")
            raise HTTPException(status_code=502, detail=f"market_regime_state push failed: {e}")
        if not kv_push_ok:
            raise HTTPException(status_code=502, detail="market_regime_state push returned success=false")
    logger.info(f"[Regime] compute done: raw={label_en} effective={effective_label} (idx={reg_idx}) kv_push_ok={kv_push_ok}")

    return {
        "regime_label_en": effective_label,
        "raw_regime_label_en": label_en,
        "regime_index":    reg_idx,
        "hmm_state":       hmm_state,
        "label_zh":        label_zh,
        "regime_surface":  regime_surface,
        "regime_evidence": evidence_pack,
        "transition_guard": evidence_pack["transition_guard"],
        "monitors":        evidence_pack["monitors"],
        "kv_push_ok":      kv_push_ok,
        "computed_at":     info.get("computed_at", datetime.now(TW_TZ).isoformat()),
        "run_date":        market_env.get("requested_run_date"),
        "feature_date":    feature_date,
        "market_proxy_symbol": market_env.get("market_proxy_symbol"),
        "market_proxy_source": market_env.get("market_proxy_source"),
    }
