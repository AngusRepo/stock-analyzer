"""
daily_pipeline_v2.py ??Real LangGraph StateGraph for daily prediction pipeline
2026-04-07 LangGraph A+B refactor

Replaces graphs/daily_pipeline.py which was a "fake LangGraph" ??fire-and-forget
HTTP shell where state held only step_status, not domain data.

Real LangGraph this time:
  - State is typed schema with full domain data (active_stocks, payloads, predictions, etc.)
  - Nodes are pure functions reading & writing state
  - All D1/ML calls done by ml-controller directly (no fire-and-forget to worker)
  - Checkpointer disabled until a durable async backend is selected
  - Linear edges screener_load ??market_env ??payloads ??ml_predict ??recommend ??llm_reasons ??write_d1
"""
from __future__ import annotations
from services.formal_feature_contract import FEATURE131_SEMANTIC, LEGACY_SEMANTIC, PRICE131_PROFILE, metadata_feature_valid
import asyncio
import gc
from services.pipeline_slate_artifacts import artifact_reads
import hashlib
import json
import logging
import math
import operator
import os
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Annotated, Any, TypedDict

from langgraph.graph import StateGraph, END
from langgraph.types import RetryPolicy

from services import kv_client
from services.pipeline_canonical_window import assert_canonical_window_open
from services.d1_domain_client import D1DataDomain, client_for_domain, client_proxy_for_domain
from services.ensemble_v2 import attach_ensemble_v2, build_formal_model_input_contract
from services.evidence_contracts import LABEL_SCHEMA_VERSION
from services.decision_owner_contract import resolve_decision_owner_contract
from services.l4_alpha_ev_producer import assess_l4_policy_cutover
from services.allocator_ev_fusion import assess_allocator_ev_fusion_policy
from services.expected_return_serving_forward_guard import (
    load_allocator_ev_fusion_forward_guard,
)
from services.payload_builder import (
    DAILY_RECOMMENDATION_PIPELINE_COLUMNS,
    PredictPayload,
    load_market_env,
    load_effective_adaptive_params,
    build_payloads,
    build_ml_universe,
)
from services.active_model_policy import (
    ACTIVE_ALPHA_MODELS,
    CORE_CROSS_SECTIONAL_ALPHA_MODELS,
    TIMESFM_L2_SIDECAR_MODELS,
    RETIRED_ALPHA_MODELS,
    daily_sequence_target_points,
)
from services.modal_client import batch_predict, batch_predict_contract
from services.pipeline_async_state_transport import (
    STATE_SCHEMA_V2,
    build_pipeline_payload_identity,
    decode_pipeline_state_envelope,
    encode_pipeline_state_envelope,
    validate_pipeline_payload_identity,
)
from services.pipeline_modal_request_transport import write_pipeline_modal_request_artifact
from services.model_score_quality import drop_degenerate_rank_scores
from services.active8_score_semantics import (
    normalize_active8_challenger_scores,
    normalize_active8_cross_sectional_scores,
)
from services.model_artifact_registry import (
    build_active8_observation_candidate_selection,
    list_artifact_registry,
)
from services.model_ic_tracker import IC_EVALUATION_SEMANTIC_VERSION
from services.market_regime_state import resolve_market_regime_contract
from services.market_segment_policy import normalize_segment
from services.prediction_dispersion import build_prediction_dispersion_report
from services.screener_sizing_policy import resolve_controller_screener_sizing
from services.state_space_series import (
    build_state_space_series_from_payloads,
    enrich_state_space_series_with_long_history,
)
from services.recommendation_service import (
    apply_core_family_evidence,
    build_return_history_from_payloads,
    filter_and_score_recommendations,
    apply_sparse_tangent_allocation,
    load_online_portfolio_bandit_reward_ledger,
    load_fundamental_quality_by_symbol,
    write_predictions_to_d1,
    write_serving_predictions_to_paper,
    write_layer3_formal_gate_audit,
    prune_predictions_outside_universe,
    update_recommendations_in_d1,
    delete_filtered_recommendations,
    re_rank_recommendations,
    merge_breeze2_reason_shadow_into_score_components,
    merge_llm_reasons_into_recommendations,
)
from services.llm_reason import build_canonical_candidate_payloads
from services.breeze2_reason_shadow import (
    breeze2_reason_shadow_metrics,
    build_breeze2_generation_shadow_for_canonical_payloads,
    build_breeze2_reason_shadow_for_canonical_payloads,
)
from services.sector_flow_service import ensure_sector_flow_daily_closure
from services.pit_residual_shadow_service import run_pit_residual_shadow
from services.pit_sector_alpha import load_pit_sector_alpha_experts, unavailable_sector_alpha
from services.persona_service import write_opinions as write_persona_opinions
from services.screener_seed_domain_shadow import load_screener_seed_domain_rows

logger = logging.getLogger(__name__)
MARKET_D1_CLIENT = client_proxy_for_domain(D1DataDomain.MARKET)
CORE_D1_CLIENT = client_proxy_for_domain(D1DataDomain.CORE)
LEARNING_D1_CLIENT = client_proxy_for_domain(D1DataDomain.LEARNING)
PAPER_D1_CLIENT = client_proxy_for_domain(D1DataDomain.PAPER)

# Narrow data-read exception classes raised by CORE/MARKET D1 queries in
# load_beta_reference_payload (d1_client._post/_post_raw raise RuntimeError for
# HTTP 5xx/429/network/unsuccessful/env failures, httpx.HTTPError for direct
# transport failures, TimeoutError/ConnectionError/OSError for socket errors,
# and json.JSONDecodeError for truncated JSON responses). Programmer errors
# (TypeError, KeyError, AttributeError, ValueError, etc.) are intentionally NOT
# caught so bugs fail fast.
try:
    import httpx as _httpx
    _BETA_REF_READ_ERRORS: tuple[type[BaseException], ...] = (
        RuntimeError,
        TimeoutError,
        ConnectionError,
        OSError,
        json.JSONDecodeError,
        _httpx.HTTPError,
    )
except ModuleNotFoundError:  # pragma: no cover - pure domain test env without httpx
    _BETA_REF_READ_ERRORS = (
        RuntimeError,
        TimeoutError,
        ConnectionError,
        OSError,
        json.JSONDecodeError,
    )


def _beta_floor_arm_ids(policy: dict[str, Any]) -> list[str]:
    constraints = policy.get('constraints') or {}
    arms = ((policy.get('opb') or {}).get('arms') or ()) if isinstance(policy.get('opb'), dict) else ()
    if isinstance(constraints, dict) and constraints.get('beta_exposure_floor') is not None:
        return ['base', *[str(arm['id']) for arm in arms if isinstance(arm, dict) and arm.get('id')]]
    return [
        str(arm['id'])
        for arm in arms
        if isinstance(arm, dict) and arm.get('beta_exposure_floor') is not None and arm.get('id')
    ]


def _evaluate_l4_beta_reference(
    return_history: dict[str, Any],
    *,
    distribution_policy: dict[str, Any],
    beta_reference_payload: dict[str, Any] | None,
) -> dict[str, Any]:
    """Pure evaluation of sealed beta reference availability (zero extra I/O)."""
    from services.l4_dated_risk import estimate_beta
    from services.l4_opb_selection import market_proxy

    symbol = market_proxy(distribution_policy)
    beta_window = int((distribution_policy.get('constraints') or {})['beta_window_sessions'])
    beta_arm_ids = _beta_floor_arm_ids(distribution_policy)
    raw_load_error = (beta_reference_payload or {}).get('load_error')
    load_error = str(raw_load_error) if isinstance(raw_load_error, str) and raw_load_error else None

    returns_map = return_history.get('returns') if isinstance(return_history, dict) else None
    if isinstance(returns_map, dict) and symbol in returns_map:
        beta_check = estimate_beta(
            return_history,
            [symbol],
            reference_symbol=symbol,
            window=beta_window,
        )
        reference_available = bool(beta_check.get('reference_available'))
        if reference_available:
            observations = int((beta_check.get('observations') or {}).get(symbol, 0))
        else:
            tail = (returns_map.get(symbol) or [])[-beta_window:]
            observations = sum(1 for v in tail if v is not None)
    else:
        reference_available = False
        observations = 0

    if not reference_available:
        status = 'reference_unavailable'
    elif load_error is not None:
        status = 'd1_load_failed'
    else:
        status = 'ok'

    return {
        'status': status,
        'symbol': symbol,
        'load_error': load_error,
        'observations': observations,
        'beta_arm_ids': beta_arm_ids,
    }


from services.l4_held_risk_degrade import (
    held_risk_load_error_code as _held_risk_load_error_code,
    load_held_risk_payloads_or_placeholders as _load_held_risk_payloads_or_placeholders,
)


def _l4_held_risk_load_status(allocator_history: dict | None) -> dict | None:
    """Read from the sealed context so a saved-context resume reports the same day."""
    held = (allocator_history or {}).get('held_payloads') or []
    failed = [p for p in held if p.get('load_error')]
    if not failed:
        return None
    return {'status': 'd1_load_failed', 'load_error': str(failed[0]['load_error']),
            'held_symbols': len(held), 'risk_price_source': 'sealed_capture'}


DEFAULT_TIMESFM_SEQUENCE_CONTRACT_POINTS = daily_sequence_target_points()
from services.alpha_model_roster import (
    model_order, validate_order, serving_roster_order, SUPPORTED_MODELS, SERVABLE_MODELS, R33_CHALLENGER_BASE,
)

ACTIVE_ALPHA_MODEL_SET = set(SUPPORTED_MODELS)
MODEL_POOL_REQUIRED_MODEL_SET = set(SERVABLE_MODELS)  # R33 rosters may hold challengers
TIMESFM_L2_SIDECAR_MODEL_SET = set(TIMESFM_L2_SIDECAR_MODELS)
RETIRED_ALPHA_MODEL_SET = set(RETIRED_ALPHA_MODELS)
MODEL_POOL_ALLOWED_STATUSES = {"active", "degraded", "challenger", "retired"}
MODEL_POOL_SERVING_STATUSES = {"active", "degraded"}

PIPELINE_MODAL_SERVING_MANIFEST_SCHEMA = "pipeline-modal-serving-manifest-v5"
ACTIVE8_ACTION_AUTHORITY_SCHEMA = "active8-action-authority-v1"
ACTIVE8_ACTION_MODE_PRODUCTION = "production_ensemble"
ACTIVE8_ACTION_MODE_EVIDENCE_ONLY = "evidence_only_no_action"
FORMAL_FEATURE_SEMANTIC_VERSION = "formal137-pit-asof-source-quality-v3"
FORMAL_GNN_GRAPH_SEMANTIC_VERSION = "gnn-same-date-feature-cosine-sector-v2"
ACTIVE8_OBSERVATION_ALLOWED_GATES = {"WEAK_PASS", "PASS", "STRONG_PASS"}

PIPELINE_MODAL_RESIDUAL_SHADOW_FIELDS = (
    "status",
    "version",
    "gcs_path",
    "metadata_path",
    "serving_artifact_id",
    "checksum",
    "model_type",
    "balance_family",
    "shadow_since",
    "weekly_ic",
    "ic_4w_avg",
    "consecutive_negative_weeks",
    "vote_weight",
)
PIPELINE_MODAL_ACTIVE8_SHADOW_FIELDS = (
    "model",
    "status",
    "effective_status",
    "version",
    "artifact_id",
    "artifact_path",
    "metadata_path",
    "checksum",
    "candidate_type",
    "registry_state",
    "offline_gate_decision",
    "live_gate_status",
    "source_run_date",
    "training_run_id",
    "selection_slot",
    "production_effect",
    "vote_weight",
    "schema",
)
PIPELINE_MODAL_FORMAL_SLOT_FIELDS = (
    "status", "version", "gcs_path", "metadata_path", "artifact_schema",
    "canonical_source", "direct_prediction", "vote_weight", "note",
)
PIPELINE_MODAL_COMPACT_FIELD_MAX_BYTES = 65_536
PIPELINE_MODAL_MANIFEST_MAX_BYTES = 1_048_576
PIPELINE_MODAL_COMPACT_MAX_DEPTH = 8
PIPELINE_MODAL_COMPACT_MAX_COLLECTION = 256

D1_RETRY_DELAYS_SECONDS = (3.0, 8.0, 15.0)
D1_RETRYABLE_MARKERS = (
    "HTTP 429",
    "D1 DB is overloaded",
    "Requests queued for too long",
    "Too Many Requests",
)
D1_IN_CLAUSE_CHUNK_SIZE = 80


def _d1_bind_chunks(values: list[Any], size: int = D1_IN_CLAUSE_CHUNK_SIZE) -> list[list[Any]]:
    clean = [value for value in values if value is not None and value != ""]
    return [clean[i : i + size] for i in range(0, len(clean), size)]


def _require_model_pool_status(entry: dict[str, Any], model_name: str, stage: str) -> str:
    status = str((entry or {}).get("status") or "").strip()
    if status not in MODEL_POOL_ALLOWED_STATUSES:
        raise RuntimeError(f"model_pool_contract:{stage}:invalid lifecycle status for {model_name}: {status or '<missing>'}")
    if (entry or {}).get("serving_eligible") is False or str((entry or {}).get("serving_block_reason") or "").strip():
        return "challenger"
    return status


def _require_serving_model_version(entry: dict[str, Any], model_name: str, stage: str) -> str:
    version = str((entry or {}).get("version") or "").strip()
    if not version:
        raise RuntimeError(f"model_pool_contract:{stage}:serving model {model_name} missing version")
    return version


def _require_loaded_model_status(model_status: dict[str, str], model_name: str, stage: str) -> str:
    status = str((model_status or {}).get(model_name) or "").strip()
    if status not in MODEL_POOL_ALLOWED_STATUSES:
        raise RuntimeError(f"model_pool_contract:{stage}:missing/invalid loaded status for {model_name}: {status or '<missing>'}")
    return status


def _is_loaded_serving_model(model_status: dict[str, str], model_name: str, stage: str) -> bool:
    return _require_loaded_model_status(model_status, model_name, stage) in MODEL_POOL_SERVING_STATUSES


def _is_optional_loaded_serving_model(model_status: dict[str, str], model_name: str, stage: str) -> bool:
    status = str((model_status or {}).get(model_name) or "retired").strip()
    if status not in MODEL_POOL_ALLOWED_STATUSES:
        raise RuntimeError(f"model_pool_contract:{stage}:invalid optional loaded status for {model_name}: {status}")
    return status in MODEL_POOL_SERVING_STATUSES


def _merge_model_status_preserving_sidecars(
    base_status: dict[str, str] | None,
    overlay_status: dict[str, str] | None,
) -> dict[str, str]:
    """Merge status maps without letting legacy formal slots retire canonical sidecars."""

    base = dict(base_status or {})
    overlay = dict(overlay_status or {})
    merged = {**base, **overlay}
    for name in TIMESFM_L2_SIDECAR_MODELS:
        base_value = str(base.get(name) or "").strip()
        overlay_value = str(overlay.get(name) or "").strip()
        if base_value in MODEL_POOL_SERVING_STATUSES and overlay_value == "retired":
            merged[name] = base_value
    return merged


def _require_loaded_serving_version(active_versions: dict[str, str], model_name: str, stage: str) -> str:
    version = str((active_versions or {}).get(model_name) or "").strip()
    if not version:
        raise RuntimeError(f"model_pool_contract:{stage}:serving model {model_name} missing loaded version")
    return version


def _daily_recommendation_select(alias: str = "dr") -> str:
    return ", ".join(
        f"{alias}.{column.strip()}"
        for column in DAILY_RECOMMENDATION_PIPELINE_COLUMNS.split(",")
    )


def _is_retryable_d1_overload(error: Exception) -> bool:
    message = str(error)
    return any(marker.lower() in message.lower() for marker in D1_RETRYABLE_MARKERS)


async def _load_market_env_with_backoff(run_date: str):
    """Retry the hot-path market environment read when D1 is temporarily saturated."""
    for attempt in range(len(D1_RETRY_DELAYS_SECONDS) + 1):
        try:
            return await asyncio.to_thread(load_market_env, run_date)
        except Exception as exc:  # noqa: BLE001
            if attempt >= len(D1_RETRY_DELAYS_SECONDS) or not _is_retryable_d1_overload(exc):
                raise
            delay = D1_RETRY_DELAYS_SECONDS[attempt]
            logger.warning(
                "[Pipeline V2] load_market_env D1 overload attempt=%s/%s; retry in %.1fs: %s",
                attempt + 1,
                len(D1_RETRY_DELAYS_SECONDS) + 1,
                delay,
                exc,
            )
            await asyncio.sleep(delay)


def _require_trading_config_contract(cfg_result: Any, stage: str) -> None:
    contract = getattr(cfg_result, "contract", None)
    if not getattr(contract, "degraded", False):
        return
    detail = contract.to_dict() if hasattr(contract, "to_dict") else {"degraded": True}
    raise RuntimeError(f"trading_config_contract_degraded:{stage}:{detail}")


def _modal_batch_result_summary(raw: Any) -> dict:
    if isinstance(raw, BaseException):
        return {
            "status": "exception",
            "n_input": None,
            "n_success": 0,
            "n_error": None,
            "error_summary": {
                "top_errors": [{"error": f"{type(raw).__name__}: {raw}", "count": 1}],
            },
        }
    if not isinstance(raw, dict):
        return {"status": "invalid_payload", "n_input": None, "n_success": 0, "n_error": None}
    summary = {
        "status": "ok" if not raw.get("error") else "error",
        "n_input": raw.get("n_input"),
        "n_success": raw.get("n_success"),
        "n_error": raw.get("n_error"),
        "error": raw.get("error"),
    }
    if isinstance(raw.get("error_summary"), dict):
        summary["error_summary"] = raw["error_summary"]
        return summary
    counts: dict[str, int] = {}
    for row in raw.get("results") or []:
        if isinstance(row, dict) and row.get("error"):
            message = str(row.get("error") or "unknown error")
            counts[message] = counts.get(message, 0) + 1
    if counts:
        ranked = sorted(counts.items(), key=lambda pair: (-pair[1], pair[0]))
        summary["error_summary"] = {
            "error_count": sum(counts.values()),
            "unique_error_count": len(counts),
            "top_errors": [
                {"error": message, "count": count}
                for message, count in ranked[:5]
            ],
        }
    return summary


def _sequence_contract_subset(
    series: list[dict],
    *,
    min_points: int,
) -> tuple[list[dict], list[dict[str, Any]]]:
    usable: list[dict] = []
    excluded: list[dict[str, Any]] = []
    for row in series or []:
        prices = row.get("prices") if isinstance(row, dict) else None
        point_count = len(prices) if isinstance(prices, list) else 0
        if point_count >= max(1, int(min_points)):
            usable.append(row)
            continue
        symbol = str(row.get("symbol") or row.get("stock_id") or "") if isinstance(row, dict) else ""
        excluded.append({
            "symbol": symbol,
            "points": point_count,
            "reason": "insufficient_sequence_points",
        })
    return usable, excluded


SEQUENCE_ALPHA_MODELS = ("DLinear", "PatchTST", "iTransformer")
SUPPORTED_SEQUENCE_MODELS = ("DLinear", "TimeXer", "PatchTST", "iTransformer")


def _sequence_model_contracts(
    *,
    pool: dict | None,
    model_status: dict[str, str],
) -> dict[str, dict[str, Any]]:
    """Resolve sequence length from each exact serving artifact."""
    models = (pool or {}).get("models")
    models = models if isinstance(models, dict) else {}
    contracts: dict[str, dict[str, Any]] = {}
    for model_name in SUPPORTED_SEQUENCE_MODELS:
        status = str(model_status.get(model_name) or "retired").strip()
        if status not in {"active", "degraded"}:
            continue
        entry = models.get(model_name)
        entry = entry if isinstance(entry, dict) else {}
        contract = entry.get("sequence_contract")
        contract = contract if isinstance(contract, dict) else {}
        version = str(entry.get("version") or "").strip()
        artifact_id = str(entry.get("serving_artifact_id") or "").strip()
        try:
            seq_len = int(contract.get("seq_len"))
            pred_len = int(contract.get("pred_len"))
        except (TypeError, ValueError):
            seq_len = 0
            pred_len = 0
        contract_valid = (
            contract.get("schema_version") == "model-serving-sequence-contract-v1"
            and contract.get("source") == "model_artifact_registry"
            and str(contract.get("model") or "") == model_name
            and str(contract.get("version") or "") == version
            and str(contract.get("artifact_id") or "") == artifact_id
            and seq_len > 0
            and pred_len > 0
        )
        if not contract_valid:
            raise RuntimeError(
                f"{model_name} active serving artifact missing valid version-bound sequence contract"
            )
        contracts[model_name] = {
            **({"timexer": contract["timexer"]} if model_name == "TimeXer" else {}),
            "seq_len": seq_len,
            "pred_len": pred_len,
            "version": version,
            "artifact_id": artifact_id,
            "artifact_path": str(
                entry.get("gcs_path") or entry.get("artifact_path") or ""
            ).strip(),
            "source": "serving_pool.models.sequence_contract",
        }
    return contracts


def _sequence_model_subsets(
    series: list[dict],
    *,
    contracts: dict[str, dict[str, Any]],
) -> tuple[dict[str, list[dict]], dict[str, list[dict[str, Any]]]]:
    usable_by_model: dict[str, list[dict]] = {}
    excluded_by_model: dict[str, list[dict[str, Any]]] = {}
    for model_name, contract in contracts.items():
        usable, excluded = _sequence_contract_subset(
            series,
            min_points=int(contract["seq_len"]),
        )
        usable_by_model[model_name] = usable
        excluded_by_model[model_name] = excluded
    return usable_by_model, excluded_by_model


def _dispatch_sequence_point_counts(payloads: list[dict], series: list[dict]) -> dict:
    """Capture actual dispatch counts, including absent histories (not zero)."""
    counts = {}
    for row in payloads:
        symbol = str(row.get("symbol") or row.get("stock_id") or "").strip()
        if not symbol or symbol in counts:
            raise RuntimeError("pipeline_modal_sequence_membership:invalid_payload_symbols")
        counts[symbol] = None
    seen = set()
    for row in series:
        symbol = str(row.get("symbol") or row.get("stock_id") or "").strip()
        if symbol not in counts or symbol in seen:
            raise RuntimeError("pipeline_modal_sequence_membership:invalid_history_symbols")
        seen.add(symbol)
        prices = row.get("prices")
        # Match the actual dispatch subset rule; a present malformed/empty
        # history has zero usable points, an absent row remains unknown.
        counts[symbol] = len(prices) if isinstance(prices, list) else 0
    return counts


def _frozen_sequence_membership(*, payloads, contract, bundle_contract,
                                manifest_digest, contracts):
    """Read sealed membership only. Never reconstruct prices during callback."""
    prefix = "pipeline_modal_sequence_membership:"
    if (not isinstance(contract, dict)
            or contract.get("schema_version") != "pipeline-modal-sequence-input-contract-v2"
            or contract.get("serving_manifest_digest") != manifest_digest
            or contract.get("digest") != _pipeline_modal_canonical_digest(
                {k: v for k, v in contract.items() if k != "digest"})
            or bundle_contract != contract):
        raise RuntimeError(prefix + "contract_mismatch")
    symbols = list(_dispatch_sequence_point_counts(payloads, []))
    points = contract.get("sequence_point_counts")
    if "sequence_point_counts" in contract:
        if (not isinstance(points, dict) or set(points) != set(symbols)
                or any(p is not None and (type(p) is not int or p < 0) for p in points.values())):
            raise RuntimeError(prefix + "point_counts_invalid")
    else:
        # Older sealed requests know eligibility, but not every stock's exact
        # point count. Do not turn a minimum or truncated diagnostic into fact.
        points = dict.fromkeys(symbols)
    by_model = contract.get("by_model")
    if not isinstance(by_model, dict) or set(by_model) != set(contracts):
        raise RuntimeError(prefix + "model_set_mismatch")
    usable, excluded = {}, {}
    for field in ("by_model", "shadow_by_model"):
        entries = contract.get(field)
        if not isinstance(entries, dict):
            raise RuntimeError(prefix + "models_missing")
        for name, entry in entries.items():
            if not isinstance(entry, dict):
                raise RuntimeError(prefix + "entry_invalid")
            model_contract = entry.get("sequence_contract")
            required = model_contract.get("seq_len") if isinstance(model_contract, dict) else None
            members = entry.get("symbols")
            if (type(required) is not int or required <= 0
                    or not isinstance(members, list)
                    or any(not isinstance(s, str) or s not in points for s in members)
                    or len(set(members)) != len(members)):
                raise RuntimeError(prefix + "symbols_or_contract_invalid")
            if field == "by_model" and model_contract != contracts[name]:
                raise RuntimeError(prefix + "artifact_contract_mismatch")
            eligible = set(members)
            if "sequence_point_counts" in contract and any(
                    (s in eligible) != (points[s] is not None and points[s] >= required)
                    for s in symbols):
                raise RuntimeError(prefix + "points_membership_mismatch")
            if field == "by_model":
                # These are membership rows, not invented zero/empty prices.
                usable[name] = [{"symbol": s} for s in members]
                excluded[name] = [{"symbol": s, "points": points[s],
                                   "reason": "insufficient_sequence_points"}
                                  for s in symbols if s not in eligible]
    return usable, excluded, points


def _sequence_coverage(series: list[dict], *, min_points: int = 50) -> dict[str, Any]:
    total = len(series or [])
    usable, _excluded = _sequence_contract_subset(series, min_points=min_points)
    usable_count = len(usable)
    ratio = usable_count / total if total else 0.0
    return {"total": total, "usable": usable_count, "ratio": round(ratio, 6), "min_points": min_points}


def _timesfm_artifact_sequence_contract_points(pool: dict | None) -> int | None:
    pool = pool or {}
    sidecars = pool.get("l2_feature_sidecars") if isinstance(pool.get("l2_feature_sidecars"), dict) else {}
    models = pool.get("models") if isinstance(pool.get("models"), dict) else {}
    entry = sidecars.get("TimesFM") or models.get("TimesFM") or {}
    gcs_path = str(entry.get("gcs_path") or "").strip()
    version = str(entry.get("version") or "").strip()
    if not gcs_path and version:
        gcs_path = f"universal/timesfm/{version}.json"
    if not gcs_path:
        raise RuntimeError("TimesFM L2 sidecar missing gcs_path/version for sequence contract")
    try:
        from google.cloud import storage

        bucket_name = os.environ.get("GCS_BUCKET_NAME", "").strip()
        if not bucket_name:
            raise RuntimeError("GCS_BUCKET_NAME not set for TimesFM sequence contract")
        blob = storage.Client().bucket(bucket_name).blob(gcs_path)
        if not blob.exists():
            raise RuntimeError(f"TimesFM sequence contract artifact missing: {gcs_path}")
        config = json.loads(blob.download_as_text().lstrip("\ufeff"))
        seq_len = int(config.get("seq_len") or 0)
        if seq_len <= 0:
            raise RuntimeError(f"TimesFM sequence contract artifact has invalid seq_len: {gcs_path}")
        return seq_len
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(f"TimesFM artifact sequence contract lookup failed: {exc}") from exc


def _timesfm_sequence_contract_points(pool: dict | None = None) -> int:
    raw = os.environ.get("TIMESFM_SEQUENCE_CONTRACT_POINTS")
    if raw is None or not str(raw).strip():
        return _timesfm_artifact_sequence_contract_points(pool)
    value = int(str(raw).strip())
    if value <= 0:
        raise ValueError("TIMESFM_SEQUENCE_CONTRACT_POINTS must be positive")
    return value


def _timesfm_sync_gate(
    *,
    model_status: dict[str, str],
    pool: dict | None,
    sequence_series: list[dict],
    sequence_contract_points: int | None = None,
) -> tuple[bool, dict[str, Any]]:
    status = model_status.get("TimesFM", "retired")
    if status not in {"active", "degraded"}:
        return False, {
            "allowed": False,
            "reason": "timesfm_l2_sidecar_not_serving_eligible",
            "status": status,
            "role": "l2_feature_sidecar",
        }

    if sequence_contract_points is None:
        sequence_contract_points = _timesfm_sequence_contract_points(pool)
    coverage = _sequence_coverage(sequence_series, min_points=sequence_contract_points)
    usable_series, excluded = _sequence_contract_subset(
        sequence_series,
        min_points=sequence_contract_points,
    )
    coverage["excluded_count"] = len(excluded)
    coverage["excluded_symbols"] = excluded[:20]
    if not usable_series:
        return False, {
            "allowed": False,
            "reason": "timesfm_sequence_contract_unmet",
            "status": status,
            "coverage": coverage,
            "sequence_contract_points": sequence_contract_points,
        }

    return True, {
        "allowed": True,
        "reason": "timesfm_l2_sidecar_sequence_contract_ok",
        "status": status,
        "coverage": coverage,
        "effective_weight": 0.0,
        "diagnostic": {"source": "l2_feature_sidecar", "direct_alpha_blocked": True},
        "sequence_contract_points": sequence_contract_points,
        "sequence_contract_mode": "per_symbol_subset",
        "ensemble_contribution_allowed": False,
        "direct_alpha_blocked": True,
    }


def _breeze2_reason_shadow_enabled() -> bool:
    return False


def _breeze2_reason_shadow_provider() -> str:
    provider = str(os.environ.get("BREEZE2_REASON_SHADOW_PROVIDER") or "context").strip().lower()
    return provider if provider in {"context", "modal_generation"} else "context"


def _float_env(name: str, default: float, *, minimum: float, maximum: float) -> float:
    try:
        value = float(os.environ.get(name, "") or default)
    except (TypeError, ValueError):
        value = default
    return max(minimum, min(maximum, value))


def _breeze2_reason_generation_timeout_seconds() -> float:
    return _float_env("BREEZE2_REASON_GENERATION_TIMEOUT_SECONDS", 75.0, minimum=5.0, maximum=180.0)


# ??????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????
# State schema ??typed, contains domain data (not just step_status)
# ??????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????

class PipelineStateV2(TypedDict, total=False):
    """
    Full pipeline state. Each node reads relevant fields and returns an update dict.
    LangGraph reducer merges updates back into state automatically.
    """
    run_date: str
    producer_run_id: str

    # Loaded inputs
    active_stocks: list[dict]              # from latest screener funnel candidate seed
    screener_recs: list[dict]              # screener-owned seed rows, enriched with optional daily_recommendations state
    screener_run_id: str                    # latest screener_funnel_runs.run_id used as candidate source
    decision_universe_frozen_at: str          # canonical L1.5 slate availability cutoff
    l1_no_new_entries: dict                   # board#519 A: explicit empty-L1 no-entry evidence; the run ends here
    paired_nav_l3_selection_context: dict    # independently frozen model inventory, never a revised L1.5 time
    paired_nav_l3_dispatch: dict             # frozen own-model request selection, retained through graph/callback
    opb_pre_plan_replay: dict                # W3: pre-plan OPB refresh status & failed/rejected dates
    premarket_baseline: dict
    premarket_context: dict
    premarket_information: dict
    market_env: dict                        # market_risk + twii + breadth + us + history
    adaptive_params: dict                   # from KV ml:adaptive_params
    barrier_params: dict                    # from KV trading:config.barrier
    lifecycle_weights: dict                 # from model_pool.json
    trading_config: dict                    # B12 fix: full KV trading:config (sltp/signal/circuit)

    # Computed
    payloads: list[dict]                    # PredictPayload as dict
    timexer_feature_source: dict           # sealed shared root/sequence/risk capture
    timexer_pit_feature_sources: dict      # C28-02 P2: PIT-lagged TimeXer sources (pit_daily_sources)
    payload_source_observations: dict       # Original bulk-read observations; retained by existing async state artifact
    pipeline_sequence_observations: dict    # Dated adjusted prices shared by L2, formal L3 and Atomic slates
    paired_nav_atomic_inputs: dict          # Canonical full replacement population and own pre-L2 stock slates
    paired_nav_atomic_pre_l2: dict           # Original payload builder output per candidate; not inference/NAV
    pipeline_slate_scope: dict             # Immutable per-slate objects, same run/source only
    pipeline_formal_payload_ref: dict      # Original pre-L2 formal payload identity
    pipeline_shared_payload_ref: dict      # Shared raw arrays, never shared peer features
    paired_nav_atomic_l2: dict              # Own-slate original L2 outputs, no native NAV credit
    paired_nav_atomic_dispatch: dict        # Frozen v2 request plus every unavailable definition
    paired_nav_atomic_ml: dict              # Own-slate original prediction merge, not allocation/NAV
    paired_nav_atomic_personas: dict        # Same persona owner, candidate-specific membership
    pipeline_persona_context: dict          # Immutable completed sentiment observations across retries
    pipeline_recommendation_source_context: dict  # Original fundamental/sector observations, shared across arms
    paired_nav_atomic_recommendation: dict  # Own recommendation execution, not native NAV completion
    pipeline_allocator_history_context: dict  # Original risk lookback and adjusted return history
    pipeline_fusion_market_context_pit: dict  # Point-in-time D1 market context loaded once per recommend run
    pipeline_hmm_contract: dict  # Frozen HMM version and certified input for this decision.
    paired_nav_atomic_allocation: dict      # Original sparse/OPB outputs; no native/ledger authority
    pipeline_screener_seed_context: dict    # Actual OPS/Core inputs and original merge, no historical PIT credit
    screener_seed_drop_audit: dict          # Audit of seed rows dropped during OPS/Core merge (non-blocking telemetry)
    persona_computation: dict               # Explicit missing/failed source diagnostics
    persona_opinions_write: dict            # Formal persona_opinions D1 write status (advisory)
    pipeline_timesfm_context: dict          # Frozen release policy/version/sequence requirement shared by all slates
    timesfm_l2_sidecars: dict                # symbol -> TimesFM L2 sidecar payload
    timesfm_l2_summary: dict                 # L2 feature enrichment telemetry
    timesfm_l175_sidecars: dict              # Legacy key for TimesFM L2 sidecar payload
    timesfm_l175_summary: dict               # Legacy key for TimesFM L2 enrichment telemetry
    sequence_input_summary: dict             # L3 sequence observation freeze telemetry
    modal_prediction_bundle: dict            # Raw Modal L3 bundle returned by async callback path
    modal_prediction_state_gcs_uri: str       # Durable partial state URI for async callback continuation
    pipeline_modal_serving_context: dict      # Frozen model_pool/trading context for async Modal split path
    snapshot_recovery_lineage: dict           # Explicit non-native PIT recovery evidence
    predictions: dict                       # symbol ??ml result
    r33_rank_pool: dict                     # R33 attested rank pool (z/score/E-hat owner) for this run
    r33_holdings: list[str]                 # L4 account holdings read for the R33 inference scope
    l2_input_staleness_report: dict         # C28-16 S3 stale-bar report (applied only under R33)
    nav_inference_receipt: dict             # Actual L3 outputs; not a publication or maturity grant
    l3_payloads: list[dict]                  # optional override; default is the full L1.5 slate
    l3_predictions: dict                     # symbol -> formal L3 merged result
    final_recommendations: list[dict]       # after filter + scoring + allocation
    layer2_recommendation_symbols: list[str] # symbols entering formal L3 family evidence
    layer3_formal_gate_target_size: int      # legacy audit field; now equals L3 evidence input count
    sell_filtered_symbols: list[str]        # symbols without usable formal prediction evidence
    sell_filtered_diagnostics: dict          # symbol -> diagnostic payload for preserved non-buy seed rows
    expected_return_serving_preflight: dict  # L4/Fusion compatibility before row materialization
    expected_return_owner_coverage: dict     # valid owner or explicit abstention for every screener seed
    pit_sector_alpha_coverage: dict          # prior completed PIT sector expert coverage
    l4_pending_plan: dict
    l4_held_risk_load: dict                 # board#673: held-risk D1 read degraded to sealed capture
    l4_beta_reference: dict                  # board#667: beta proxy status when policy uses beta_exposure_floor
    l4_extreme_vol_admission_alert: dict     # board#1015 CR r3 #3: non-statistical invalid extreme-vol admission gate
    paired_nav_collection: dict             # sealed allocation context; separate from EV/NAV maturity
    llm_reasons: dict                       # symbol ??{reason, watchPoints}

    breeze2_reason_shadow: dict             # symbol -> advisory-only Breeze2 shadow reason

    # Outputs
    sector_flow_summary: dict               # Legacy sector-flow compatibility snapshot
    pit_residual_shadow_summary: dict        # Prospective 10% residual challenger; no decision authority
    persona_opinions: dict                  # symbol ??{trust:{...}, retail:{...}} (Taiwan-persona augmentation)
    metrics: dict                           # timing, counts
    errors: Annotated[list[str], operator.add]


# ??????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????
# Nodes
# ??????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????

def _screener_universe_cutoff_utc(value: Any) -> str:
    """D1 screener_funnel_runs.created_at is UTC, including SQLite's naive format."""
    raw = str(value or "").strip()
    if not raw:
        return raw
    parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        # Only this known D1 source gets UTC assigned; NAV timestamp parsing stays strict.
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat()


async def node_load_inputs(state: PipelineStateV2) -> dict:
    """
    Load active_stocks + existing screener_recs from D1.
    """
    logger.info("[Pipeline V2] node_load_inputs")
    run_date = state["run_date"]

    seed_context = state.get("pipeline_screener_seed_context")
    if seed_context and seed_context.get("status") == "captured":
        from services.screener_seed_domain_merge import replay_screener_seed_context
        screener_recs = replay_screener_seed_context(seed_context, run_date=run_date,
            producer_run_id=state.get("screener_run_id"))
    else:
        seed_context = {}
        screener_recs = await asyncio.to_thread(
            load_screener_seed_domain_rows,
            run_date=run_date,
            captured_context=seed_context,
        )
    seed_drop_audit_schema = "screener_seed_drop_audit_v1"
    try:
        from services.screener_seed_drop_audit import SCHEMA as SEED_DROP_AUDIT_SCHEMA, audit_seed_drops
        seed_drop_audit_schema = SEED_DROP_AUDIT_SCHEMA
        if (
            isinstance(seed_context, dict)
            and seed_context.get("status") == "captured"
            and isinstance(seed_context.get("inputs"), dict)
        ):
            seed_drop_audit = audit_seed_drops(
                ops_seed_rows=seed_context["inputs"].get("ops_seed_rows") or [],
                daily_rows=seed_context["inputs"].get("daily_rows") or [],
                stock_rows=seed_context["inputs"].get("stock_rows") or [],
                merged_rows=screener_recs,
            )
        else:
            seed_drop_audit = {
                "schema_version": seed_drop_audit_schema,
                "status": "unavailable",
                "reason": "screener_seed_context_not_captured",
            }
    except Exception as exc:  # noqa: BLE001 - observation only; never fail seed loading
        seed_drop_audit = {
            "schema_version": seed_drop_audit_schema,
            "status": "audit_failed",
            "error": type(exc).__name__,
        }
    drop_count = int(seed_drop_audit.get("dropped_no_stock_id_count") or 0)
    if drop_count > 0:
        logger.warning(
            "[Pipeline V2] screener seed dropped symbols without stock_id: count=%d symbols=%s status=%s",
            drop_count,
            seed_drop_audit.get("dropped_no_stock_id_symbols") or [],
            seed_drop_audit.get("status"),
        )
    elif seed_drop_audit.get("status") != "balanced":
        logger.warning(
            "[Pipeline V2] screener seed drop audit degraded: status=%s detail=%s",
            seed_drop_audit.get("status"),
            seed_drop_audit.get("reason") or seed_drop_audit.get("error") or "unbalanced",
        )
    if not screener_recs:
        missing = (
            "screener_recs_missing: daily pipeline requires latest screener "
            "L1.5 router-owned l1_candidate_seed_after_overlay before ML/recommendation; "
            "refusing watchlist fallback"
        )
        # board#519 A: only the funnel's explicit no-entry record completes a run without a seed.
        from services.l1_no_new_entries import load_l1_no_new_entries
        try:
            evidence = await asyncio.to_thread(load_l1_no_new_entries, run_date=run_date)
        except Exception as exc:
            raise RuntimeError(f"{missing}; l1_no_new_entries_unverified:{type(exc).__name__}") from exc
        if evidence is None:
            raise RuntimeError(missing)
        logger.warning(
            "[Pipeline V2] L1 pool empty: no new entries this session reason=%s regime=%s screener_run_id=%s",
            evidence["l1_empty_reason"], evidence.get("regime_family"), evidence["screener_run_id"],
        )
        return {
            "active_stocks": [],
            "screener_recs": [],
            "pipeline_screener_seed_context": seed_context,
            "screener_seed_drop_audit": seed_drop_audit,
            "screener_run_id": evidence["screener_run_id"],
            "l1_no_new_entries": evidence,
        }
    active_stocks = build_ml_universe([], screener_recs)

    logger.info(
        f"[Pipeline V2] Loaded {len(active_stocks)} ML universe stocks "
        f"(source=split_domain_ops_core_screener_candidate_seed), "
        f"{len(screener_recs)} existing screener_recs"
    )
    return {
        "active_stocks": active_stocks,
        "screener_recs": screener_recs,
        "pipeline_screener_seed_context": seed_context,
        "screener_seed_drop_audit": seed_drop_audit,
        "screener_run_id": str(screener_recs[0].get("screener_run_id") or ""),
        "decision_universe_frozen_at": _screener_universe_cutoff_utc(
            screener_recs[0].get("decision_universe_frozen_at")
        ),
    }


async def node_load_market_env(state: PipelineStateV2) -> dict:
    """
    Load shared market data + adaptive_params + barrier_params + lifecycle_weights.
    """
    logger.info("[Pipeline V2] node_load_market_env")
    run_date = state["run_date"]
    market_env, adaptive, barrier, lifecycle, trading_cfg = await _load_market_env_with_backoff(run_date)
    hmm_contract = _resolve_runtime_regime_contract(state, scope='pipeline_preflight')
    adaptive_provenance = adaptive.get("provenance") if isinstance(adaptive, dict) else {}
    logger.info(
        "[Pipeline V2] adaptive params loaded: source=%s computed_at=%s provenance_computed_at=%s",
        adaptive.get("runtime_source_key") if isinstance(adaptive, dict) else None,
        adaptive.get("computed_at") if isinstance(adaptive, dict) else None,
        adaptive_provenance.get("computed_at") if isinstance(adaptive_provenance, dict) else None,
    )
    r33_scope = {}
    from services.l3_equal_weight_bundle import is_r33_bundle
    if is_r33_bundle(((trading_cfg or {}).get('l4Distribution') or {}).get('artifact')):
        # R33-NEW-03: inference scope = L2 pool + holdings (a held name outside the
        # pool needs E-hat for the decay exit); holdings join for inference only.
        from services.l4_distribution_context import worker_request
        from services.r33_serving_inputs import holding_stocks
        added, held = await asyncio.to_thread(holding_stocks, signal_date=run_date,
            active_stocks=state['active_stocks'], core_query=CORE_D1_CLIENT.query,
            account_reader=lambda day: worker_request('/api/internal/l4-distribution/account', {'signal_date': day}))
        r33_scope = {'r33_holdings': held, 'active_stocks': [*state['active_stocks'], *added]}
        logger.info("[Pipeline V2] R33 inference scope: holdings=%s added_outside_pool=%s", len(held), len(added))
    return {
        **r33_scope,
        "premarket_baseline": __import__('services.premarket_pipeline',fromlist=['capture_baseline']).capture_baseline(run_date,kv_client.get_json)
            if __import__('services.premarket_pipeline',fromlist=['enabled']).enabled() else {},
        "market_env": _to_dict(market_env),
        "pipeline_hmm_contract": hmm_contract,
        "adaptive_params": adaptive,
        "barrier_params": barrier,
        "lifecycle_weights": lifecycle,
        "trading_config": trading_cfg,  # B12 fix: forward to ml_predict
    }


async def node_capture_atomic_inputs(state: PipelineStateV2) -> dict:
    from services.paired_nav_atomic_inputs import read_daily_population, prepare_daily_inputs, validate_daily_inputs, distribution_atomic_wait
    from services.payload_builder import CORE_D1_CLIENT, capture_payload_sources
    from services.paired_nav_collection import shadow_failure
    try:
        saved = state.get('paired_nav_atomic_inputs')
        waiting = distribution_atomic_wait(state)
        if waiting is not None:
            if saved is not None and saved != waiting:
                raise ValueError('paired_nav_atomic_distribution_wait_changed')
            return {'paired_nav_atomic_inputs': waiting}
        if isinstance(saved, dict) and saved.get('status') == 'pre_l2_inputs_captured':
            validate_daily_inputs(saved, signal_date=state['run_date'], producer_run_id=state['screener_run_id'],
                                  formal_stocks=state['active_stocks'], readonly=True)
            if state.get('pipeline_screener_seed_context') is not None:
                from services.screener_seed_domain_merge import verify_canonical_seed_boundary
                boundary = verify_canonical_seed_boundary(saved['population'], state['pipeline_screener_seed_context'])
                if boundary != saved.get('screener_seed_boundary'):
                    raise ValueError('paired_nav_atomic_screener_boundary_changed')
            if not state.get('payload_source_observations'):
                raise ValueError('paired_nav_atomic_frozen_raw_sources_missing')
            return {}
        if state.get('payload_source_observations') is not None:
            # Do not add a freshly read candidate to an already-frozen baseline.
            raise ValueError('paired_nav_atomic_capture_after_formal_freeze')
        population = await read_daily_population(signal_date=state['run_date'], producer_run_id=state['screener_run_id'],
            query=LEARNING_D1_CLIENT.query)
        packet = await asyncio.to_thread(prepare_daily_inputs, population, signal_date=state['run_date'],
            producer_run_id=state['screener_run_id'], formal_stocks=state['active_stocks'], query=CORE_D1_CLIENT.query,
            screener_seed_context=state.get('pipeline_screener_seed_context'))
        from services.paired_nav_native_holdings import capture_native_holdings, attach_holding_scopes
        holdings = await asyncio.to_thread(capture_native_holdings, signal_date=state['run_date'],
            definition_checksums=[r['definition_checksum'] for r in population['replacements']],
            query=LEARNING_D1_CLIENT.query, writer=LEARNING_D1_CLIENT.batch_execute, paper_query=PAPER_D1_CLIENT.query)
        packet = await asyncio.to_thread(attach_holding_scopes, packet, holdings, core_query=CORE_D1_CLIENT.query)
        sources = await asyncio.to_thread(capture_payload_sources, packet['required_stocks'], state['run_date'])
        return {'paired_nav_atomic_inputs': packet, 'payload_source_observations': sources}
    except Exception as exc:
        # Candidate setup failure cannot suppress valid formal recommendations.
        # This explicit lane failure is retained for the terminal closure owner.
        logger.error('[AtomicCapture] failed error_type=%s', type(exc).__name__)
        return {'paired_nav_atomic_inputs': shadow_failure('atomic_daily_inputs', exc)}


def _pit_daily_versions(state) -> tuple[list[str], dict | None]:
    """PIT versions the legacy prep can build for this run's TimeXers, and the state value
    to record when none can. A predictor error or a version this controller does not know
    never reaches the legacy prep request; those TimeXers fail closed."""
    from services.pit_daily_sources import STATE_SCHEMA, required_versions, variant_specs
    try:
        from services.walk_forward_retrain import _get_bucket
        from services.pit_certification import CONTRACT_VERSION
        versions = required_versions(state, query=LEARNING_D1_CLIENT.query, bucket_factory=_get_bucket)
        known = [version for version in versions if version == CONTRACT_VERSION]
        variant_specs("", known)  # the trigger repeats this; a contract load error must surface here
    except Exception as exc:  # noqa: BLE001 - PIT TimeXers then fail closed for this run.
        logger.warning("[Pipeline V2] PIT TimeXer version prediction failed: %s", type(exc).__name__)
        return [], {"schema_version": STATE_SCHEMA, "required_versions": [], "sources": {}, "failures": {},
                    "prediction_error": f"{type(exc).__name__}: {exc}"[:300]}
    unknown = {version: "pit_variant_version_unknown" for version in versions if version not in known}
    if not versions:
        return [], None
    return known, {"schema_version": STATE_SCHEMA, "required_versions": sorted(versions), "sources": {},
                   "failures": unknown}


@artifact_reads
async def node_build_payloads(state: PipelineStateV2) -> dict:
    """
    Build PredictPayload list for all active stocks (bulk D1 reads).
    """
    logger.info("[Pipeline V2] node_build_payloads")
    started = time.monotonic()
    from services.payload_builder import MarketEnv, capture_payload_sources

    # Reconstruct MarketEnv from dict
    me_dict = state["market_env"]
    market_env = MarketEnv(**{k: v for k, v in me_dict.items() if k in MarketEnv.__dataclass_fields__})

    # Same-run retries reuse the captured raw observations. Never fetch a newer
    # accuracy/taxonomy/price snapshot for only one side of a NAV comparison.
    sources = state.get('payload_source_observations')
    if sources is None:
        sources = capture_payload_sources(state['active_stocks'], state['run_date'])
    capture_source = state.get("timexer_feature_source")
    pit_sources = state.get("timexer_pit_feature_sources")
    if sources.get("stocks"):
        from services.active8_prep_lifecycle import ensure_active8_daily_prep
        from services.daily_capture_sources import bind_daily_capture_sources
        if capture_source is None:
            if state.get("pipeline_sequence_observations") is not None:
                raise ValueError("daily_capture_cannot_replace_frozen_sequence")
            # PIT variants are decided and built only together with a fresh legacy prep,
            # so a resumed state never rebuilds them.
            pit_versions, pit_sources = await asyncio.to_thread(_pit_daily_versions, state)
            capture_source = await ensure_active8_daily_prep(end_date=state["run_date"], feature_only=True,
                model_profile_schema_version="active8-release-model-profiles-v4-timexer-price",
                **({"pit_variant_versions": tuple(pit_versions)} if pit_versions else {}))
            if pit_versions:
                from services.pit_daily_sources import variant_sources
                from services.walk_forward_retrain import _get_bucket
                try:
                    built = await asyncio.to_thread(variant_sources, _get_bucket(), capture_source, pit_versions)
                except Exception as exc:  # noqa: BLE001 - only these versions' TimeXers fail closed.
                    built = {"sources": {}, "failures": {v: f"{type(exc).__name__}: {exc}"[:300] for v in pit_versions}}
                pit_sources = {**pit_sources, "sources": built["sources"],
                               "failures": {**pit_sources["failures"], **built["failures"]}}
        from services.pipeline_slate_artifacts import scope_for, checkpoint_async, load
        capture_scope = scope_for({**state, 'payload_source_observations': sources})
        async def bind_sources():
            return await asyncio.to_thread(bind_daily_capture_sources, sources,
                capture_source=capture_source, decision_date=state["run_date"])
        binding_ref = await checkpoint_async(capture_scope, ['bind-source', capture_source], bind_sources)
        sources = load(binding_ref, capture_scope)
    logger.info("[Pipeline V2] node_build_payloads sources bound seconds=%.1f", time.monotonic() - started)
    global_history=sources.get("global_market_history")
    if global_history is not None:
        market_env.history=global_history
    from services.payload_builder import VerifiedPayloadSources
    from services.pipeline_slate_artifacts import scope_for, checkpoint, load
    view = VerifiedPayloadSources(sources, state['run_date'])
    scope = scope_for({**state, 'payload_source_observations': sources})
    from services.paired_nav_journal import digest
    build_context = digest([market_env.__dict__, *[state.get(k) or {} for k in
        ('adaptive_params', 'barrier_params', 'lifecycle_weights', 'trading_config')]])

    def build_slate(stocks):
        return build_payloads(
            active_stocks=stocks,
            market_env=market_env,
            adaptive_params=state.get("adaptive_params") or {},
            barrier_params=state.get("barrier_params") or {},
            lifecycle_weights=state.get("lifecycle_weights") or {},
            decision_date=state["run_date"],
            trading_config=state.get("trading_config") or {},
            frozen_sources=sources,
            verified_sources=view,
        )
    from services.daily_capture_sources import filter_serving_stocks_by_chip_reconcile
    serving_active_stocks, chip_reconcile_excluded = filter_serving_stocks_by_chip_reconcile(
        state['active_stocks'], sources
    )
    if chip_reconcile_excluded:
        logger.warning(
            "[Pipeline V2] node_build_payloads excluded %d stock(s) from L3 serving via chip_reconcile: %s",
            len(chip_reconcile_excluded), ",".join(chip_reconcile_excluded),
        )
    from services.pipeline_slate_artifacts import shared_payload_pool, put_payloads
    # When the captured universe is exactly the formal slate, one build serves both:
    # the pool keeps only raw fields and is just the delta base, so loaded rows are unchanged.
    same_universe = [(s['id'], s['symbol']) for s in sources['stocks']] == [
        (s['id'], s['symbol']) for s in serving_active_stocks]
    formal_rows = []

    def formal_slate():
        if not formal_rows:
            formal_rows.append([dict(vars(p)) for p in build_slate(serving_active_stocks)])
        return formal_rows[0]

    # This union supplies RAW fields only. Its stock_meta/runtime_options are
    # discarded; every real slate still computes its own peer features below.
    shared_ref = checkpoint(scope, ['shared-payloads', build_context],
        lambda: shared_payload_pool(formal_slate() if same_universe
                                    else [dict(vars(p)) for p in build_slate(sources['stocks'])]))
    shared = load(shared_ref, scope)
    logger.info("[Pipeline V2] node_build_payloads shared pool ready seconds=%.1f same_universe=%s",
                time.monotonic() - started, same_universe)

    def save_slate(stocks, build=None):
        # The builder only reads the verified source. Serialize immediately;
        # never pass these shared nested rows to a mutable consumer.
        return checkpoint(scope, ['pre-l2', build_context, stocks],
            build or (lambda: [dict(vars(p)) for p in build_slate(stocks)]),
            store=lambda rows, target_scope: put_payloads(rows, target_scope, shared_ref, shared))

    formal_reference = save_slate(serving_active_stocks, formal_slate if same_universe else None)
    logger.info("[Pipeline V2] node_build_payloads formal slate saved seconds=%.1f", time.monotonic() - started)
    result = {"payload_source_observations": sources,
              "timexer_feature_source": capture_source, 'pipeline_slate_scope': scope,
              'pipeline_formal_payload_ref': formal_reference, 'pipeline_shared_payload_ref': shared_ref}
    if pit_sources is not None:
        result["timexer_pit_feature_sources"] = pit_sources
    atomic = state.get('paired_nav_atomic_inputs')
    if isinstance(atomic, dict) and atomic.get('status') == 'pre_l2_inputs_captured':
        from services.paired_nav_atomic_inputs import validate_daily_inputs
        from services.paired_nav_collection import shadow_failure
        try:
            packet = validate_daily_inputs(atomic, signal_date=state['run_date'], producer_run_id=state['screener_run_id'],
                                           formal_stocks=state['active_stocks'], readonly=True)
            result['paired_nav_atomic_pre_l2'] = {'status': 'pre_l2_payloads_built',
                'input_checksum': packet['input_checksum'], 'source_checksum': sources['source_checksum'],
                'slates': {key: save_slate(stocks) for key, stocks in packet['candidate_stocks'].items()},
                'holding_slates': {key: save_slate(holding['stocks'])
                    for key, holding in packet.get('holding_scopes', {}).items()},
                'production_effect': False, 'promotion_allowed': False, 'nav_maturity_credit': 0}
        except Exception as exc:
            result['paired_nav_atomic_pre_l2'] = shadow_failure('atomic_pre_l2_payloads', exc)
    # Candidate checkpoints need the shared pool, not a decoded formal slate.
    # Release that pool before hydrating the one formal consumer.
    del shared, view
    result['payloads'] = load(formal_reference, scope)
    logger.info("[Pipeline V2] node_build_payloads done seconds=%.1f", time.monotonic() - started)
    return result


async def node_ml_predict(state: PipelineStateV2, *, research_only: bool = False) -> dict:
    """
    Single batch_predict call ??modal.map() (or httpx parallel concurrency=20).
    No serial sub-batching: all stocks at once, controller-side parallel.

    2026-06-24 ML_POOL L3 family:
    - Parallel batch: tree/tabular/graph alpha predictors + DLinear/PatchTST/iTransformer.
    - TimesFM is owned by L2 feature enrichment and must not run as an L3 direct alpha voter.
    - Per-stock merged signal: all Active-8 outputs receive same-run market
      cross-sectional percentile ranks, weighted by
      tie-safe within-date normalization.
    - One immutable learned ridge/isotonic/conformal artifact owns BUY/HOLD/SELL;
      no IC-vote, hand threshold, per-model fallback, or top-k branch exists.
    """
    import asyncio
    import json as _json
    import math
    from services import modal_client

    payloads = state["payloads"]
    n = len(payloads)
    logger.info(f"[Pipeline V2] node_ml_predict: {n} stocks (batch feature models + L3 sequence family)")

    if not payloads:
        return {"predictions": {}}

    modal_prediction_bundle = state.get("modal_prediction_bundle") or {}
    use_modal_prediction_bundle = (
        isinstance(modal_prediction_bundle, dict)
        and modal_prediction_bundle.get("schema_version") == "pipeline-modal-prediction-bundle-v1"
    )
    serving_context = state.get("pipeline_modal_serving_context") if isinstance(state.get("pipeline_modal_serving_context"), dict) else {}

    # Formal L3 is callback-only and bound to one immutable serving manifest.
    if not use_modal_prediction_bundle or not serving_context:
        raise RuntimeError("formal_layer3_modal_bundle_or_serving_context_missing")
    model_status = dict(serving_context.get("model_status") or {})
    active_versions = dict(serving_context.get("active_versions") or {})
    pool_versions_loaded = bool(serving_context.get("pool_versions_loaded"))
    serving_pool = dict(serving_context.get("serving_pool") or {})

    sequence_contracts = _sequence_model_contracts(
        pool=serving_pool,
        model_status=model_status,
    )
    sequence_series_by_model, sequence_excluded_by_model, sequence_point_counts = _frozen_sequence_membership(
        payloads=payloads,
        contract=state.get("pipeline_modal_sequence_input_contract"),
        bundle_contract=modal_prediction_bundle.get("sequence_input_contract"),
        manifest_digest=serving_context.get("serving_manifest_digest"),
        contracts=sequence_contracts,
    )
    sequence_eligible_by_model = {
        model_name: {
            str(row.get("symbol") or row.get("stock_id") or "")
            for row in rows
            if isinstance(row, dict) and (row.get("symbol") or row.get("stock_id"))
        }
        for model_name, rows in sequence_series_by_model.items()
    }
    sequence_dataset_meta = {
        **(modal_prediction_bundle.get("sequence_dataset_meta") or {}),
        "membership_source": "frozen_dispatch_sequence_input_contract",
        "sequence_point_counts": sequence_point_counts,
        "sequence_model_contracts": {
            model_name: {
                **contract,
                "usable": len(sequence_series_by_model.get(model_name) or []),
                "excluded_count": len(sequence_excluded_by_model.get(model_name) or []),
                "excluded_symbols": (sequence_excluded_by_model.get(model_name) or [])[:20],
            }
            for model_name, contract in sequence_contracts.items()
        },
    }

    logger.info(
        "[Pipeline V2] node_ml_predict using async Modal prediction bundle run_id=%s",
        modal_prediction_bundle.get("run_id"),
    )
    # Normalization/ensemble attachment mutate their inputs. Preserve raw
    # dispatch evidence for retries and NAV consumers; do not copy the much
    # larger nested candidate bundles, which are not inputs to this merge.
    from copy import deepcopy
    merge_outputs = deepcopy({key: modal_prediction_bundle.get(key) for key in (
        "predict_batch_v2_results", "gnn_graphsage_raw", "dlinear_raw",
        "timexer_raw", "patchtst_raw", "itransformer_raw", "alstm_raw",
        "modernnca_raw", "modernnca_mkt16o_raw", "master_raw", "master_resid3_raw",
        "master_mkt16o_raw", "master_resid3_mkt16o_raw", "active8_sequence_shadow_raw")})
    results = merge_outputs.get("predict_batch_v2_results") or []
    gnn_raw = merge_outputs.get("gnn_graphsage_raw") or {"results": []}
    dlinear_raw = merge_outputs.get("dlinear_raw") or {"results": []}
    timexer_raw = merge_outputs.get("timexer_raw") or {"results": []}
    patchtst_raw = merge_outputs.get("patchtst_raw") or {"results": []}
    itransformer_raw = merge_outputs.get("itransformer_raw") or {"results": []}
    alstm_raw = merge_outputs.get("alstm_raw") or {"results": []}
    modernnca_raw = merge_outputs.get("modernnca_raw") or {"results": []}
    modernnca_mkt16o_raw = merge_outputs.get("modernnca_mkt16o_raw") or {"results": []}
    master_raw = merge_outputs.get("master_raw") or {"results": []}
    master_resid3_raw = merge_outputs.get("master_resid3_raw") or {"results": []}
    master_mkt16o_raw = merge_outputs.get("master_mkt16o_raw") or {"results": []}
    master_resid3_mkt16o_raw = merge_outputs.get("master_resid3_mkt16o_raw") or {"results": []}
    active8_sequence_shadow_raw = (
        merge_outputs.get("active8_sequence_shadow_raw")
        if isinstance(merge_outputs.get("active8_sequence_shadow_raw"), dict)
        else {}
    )
    stage_timings = dict(modal_prediction_bundle.get("stage_timings") or {})
    for stage_name, raw_payload in (
        ("predict_batch_v2", results),
        ("gnn_graphsage_universal_predict", gnn_raw),
        ("dlinear_universal_predict", dlinear_raw),
        ("timexer_universal_predict", timexer_raw),
        ("patchtst_universal_predict", patchtst_raw),
        ("itransformer_universal_predict", itransformer_raw),
        ("alstm_universal_predict", alstm_raw),
        ("modernnca_universal_predict", modernnca_raw),
        ("modernnca_mkt16o_universal_predict", modernnca_mkt16o_raw),
        ("master_universal_predict", master_raw),
        ("master_resid3_universal_predict", master_resid3_raw),
        ("master_mkt16o_universal_predict", master_mkt16o_raw),
        ("master_resid3_mkt16o_universal_predict", master_resid3_mkt16o_raw),
    ):
        stage_timings.setdefault(stage_name, {
            "wall_sec": 0.0,
            "required_alpha": True,
            "status": "callback_bundle",
            "error": None if not (isinstance(raw_payload, dict) and raw_payload.get("error")) else raw_payload.get("error"),
        })
    gnn_result_summary = _modal_batch_result_summary(gnn_raw)
    modal_waiter = max((stage.get("wall_sec", 0.0) for stage in stage_timings.values()), default=0.0)
    critical_modal_waiter = max(
        (
            stage.get("wall_sec", 0.0)
            for stage in stage_timings.values()
            if stage.get("required_alpha")
        ),
        default=0.0,
    )
    slowest_stage = max(stage_timings.items(), key=lambda item: item[1].get("wall_sec", 0.0))[0] if stage_timings else None
    wait_telemetry = {
        "modal_waiter_sec": round(float(modal_waiter), 3),
        "critical_modal_waiter_sec": round(float(critical_modal_waiter), 3),
        "slowest_stage": slowest_stage,
        "stage_timings": stage_timings,
        "sequence_input_owner": "node_prepare_sequence_inputs",
        "sequence_dataset": sequence_dataset_meta,
        "gnn_result_summary": gnn_result_summary,
        "serving_calendar_receipts": {
            model_name: raw_stage.get("receipt")
            for model_name, raw_stage in (("TimeXer", timexer_raw), ("ALSTM", alstm_raw))
            if isinstance(raw_stage, dict) and isinstance(raw_stage.get("receipt"), dict)
        },
        "n_input": n,
    }
    logger.info("[Pipeline V2] Modal wait telemetry: %s", wait_telemetry)
    try:
        from services.cost_tracker import record_compute_profile_event

        profile_event = {
            "provider": "gcp_cloud_run",
            "job_name": "daily_pipeline_v2.ml_predict_wait",
            "source": "daily_pipeline_v2.node_ml_predict",
            "run_id": state.get("producer_run_id") or state.get("run_id"),
            "wall_sec": wait_telemetry["modal_waiter_sec"],
            "compute_sec": wait_telemetry["critical_modal_waiter_sec"],
            "cpu": 0,
            "memory_mb": 0,
            "gpu": None,
            "est_usd": 0.0,
            "symbols": n,
            "meta": wait_telemetry,
        }
        if not research_only:
            await record_compute_profile_event(profile_event)
    except Exception as exc:  # noqa: BLE001 - telemetry must never break serving.
        logger.debug("[Pipeline V2] Modal wait telemetry write skipped: %s", exc)


    # R33 (Wei 10/30, m-d): a model with no usable score all day is left to the coverage
    # check, which writes the error ops line first and then aborts with
    # r33_model_missing_for_day; batch failures and invalid payloads still raise here.
    from services.r33_ensemble import is_r33
    r33_served_ensemble = ((serving_context.get("serving_manifest") or {}) if isinstance(serving_context.get("serving_manifest"), dict)
                           else {}).get("active8_ensemble")
    r33_day_outage_to_coverage = is_r33(r33_served_ensemble)

    def _active_required_model(model_name: str, series: list[dict]) -> bool:
        # Under R33 the served roster (sealed ensemble model_order) says which models are
        # required; a model outside it (DLinear/XGBoost/sequence after G16) is not looked up.
        if r33_day_outage_to_coverage:
            if model_name not in tuple(r33_served_ensemble.get("model_order") or ()):
                return False
        elif model_name not in model_order(model_status):
            return False
        return _is_loaded_serving_model(model_status, model_name, "ml_predict_result_required") and bool(series)

    gnn_map: dict[str, dict] = {}
    if isinstance(gnn_raw, BaseException):
        if _active_required_model("GNN", payloads):
            raise RuntimeError(f"GNN active model batch failed entirely: {gnn_raw}") from gnn_raw
        logger.warning(f"[Pipeline V2] GNN GraphSAGE batch failed entirely: {gnn_raw}")
    elif isinstance(gnn_raw, dict) and not gnn_raw.get("error"):
        for gr in gnn_raw.get("results") or []:
            sym = gr.get("symbol")
            if sym and not gr.get("error") and gr.get("rank_score") is not None:
                gnn_map[sym] = gr
        if gnn_map:
            logger.info("[Pipeline V2] GNN GraphSAGE full-universe: %s/%s succeeded", len(gnn_map), len(payloads))
        else:
            if _active_required_model("GNN", payloads) and not r33_day_outage_to_coverage:
                raise RuntimeError(f"GNN active model returned zero usable predictions; summary={gnn_result_summary}")
            logger.warning("[Pipeline V2] GNN GraphSAGE full-universe: 0 succeeded summary=%s", gnn_result_summary)
    elif isinstance(gnn_raw, dict) and gnn_raw.get("results") == []:
        if _active_required_model("GNN", payloads):
            raise RuntimeError(f"GNN active model skipped unexpectedly: {gnn_raw.get('error')}")
        logger.debug(f"[Pipeline V2] GNN skipped: {gnn_raw.get('error')}")
    else:
        if _active_required_model("GNN", payloads):
            raise RuntimeError(f"GNN active model returned invalid payload: {gnn_raw}")
        logger.warning(f"[Pipeline V2] GNN batch returned error: {gnn_raw}")

    # Guard against DLinear total failure (Stage 0.2 ??may have no trained weights yet)
    dlinear_map: dict[str, dict] = {}
    if isinstance(dlinear_raw, BaseException):
        if _active_required_model("DLinear", sequence_series_by_model.get("DLinear") or []):
            raise RuntimeError(f"DLinear active model batch failed entirely: {dlinear_raw}") from dlinear_raw
        logger.warning(f"[Pipeline V2] DLinear batch failed entirely: {dlinear_raw}")
    elif isinstance(dlinear_raw, dict) and not dlinear_raw.get("error"):
        for dr in dlinear_raw.get("results") or []:
            sym = dr.get("symbol")
            if sym and not dr.get("error"):
                dlinear_map[sym] = dr
        if dlinear_map:
            logger.info(
                f"[Pipeline V2] DLinear universal: {len(dlinear_map)}/{len(sequence_series_by_model.get('DLinear') or [])} succeeded"
            )
        else:
            # Not an R33 model (model_order rejects DLinear beside TimeXer); never yields to the coverage abort.
            if _active_required_model("DLinear", sequence_series_by_model.get("DLinear") or []):
                raise RuntimeError("DLinear active model returned zero usable predictions")
            logger.info("[Pipeline V2] DLinear universal: 0 succeeded (likely no trained weights in GCS yet)")
    elif isinstance(dlinear_raw, dict) and dlinear_raw.get("results") == []:
        if _active_required_model("DLinear", sequence_series_by_model.get("DLinear") or []):
            raise RuntimeError(f"DLinear active model skipped unexpectedly: {dlinear_raw.get('error')}")
        logger.debug(f"[Pipeline V2] DLinear skipped: {dlinear_raw.get('error')}")
    else:
        if _active_required_model("DLinear", sequence_series_by_model.get("DLinear") or []):
            raise RuntimeError(f"DLinear active model returned invalid payload: {dlinear_raw}")
        logger.warning(f"[Pipeline V2] DLinear batch returned error: {dlinear_raw}")

    # Guard against PatchTST total failure (Stage 0.3 ??may have no trained weights yet)
    patchtst_map: dict[str, dict] = {}
    if isinstance(patchtst_raw, BaseException):
        if _active_required_model("PatchTST", sequence_series_by_model.get("PatchTST") or []):
            raise RuntimeError(f"PatchTST active model batch failed entirely: {patchtst_raw}") from patchtst_raw
        logger.warning(f"[Pipeline V2] PatchTST batch failed entirely: {patchtst_raw}")
    elif isinstance(patchtst_raw, dict) and not patchtst_raw.get("error"):
        for pr in patchtst_raw.get("results") or []:
            sym = pr.get("symbol")
            if sym and not pr.get("error"):
                patchtst_map[sym] = pr
        if patchtst_map:
            logger.info(
                f"[Pipeline V2] PatchTST universal: {len(patchtst_map)}/{len(sequence_series_by_model.get('PatchTST') or [])} succeeded"
            )
        else:
            if (_active_required_model("PatchTST", sequence_series_by_model.get("PatchTST") or [])
                    and not r33_day_outage_to_coverage):
                raise RuntimeError("PatchTST active model returned zero usable predictions")
            logger.info("[Pipeline V2] PatchTST universal: 0 succeeded (likely no trained weights in GCS yet)")
    elif isinstance(patchtst_raw, dict) and patchtst_raw.get("results") == []:
        if _active_required_model("PatchTST", sequence_series_by_model.get("PatchTST") or []):
            raise RuntimeError(f"PatchTST active model skipped unexpectedly: {patchtst_raw.get('error')}")
        logger.debug(f"[Pipeline V2] PatchTST skipped: {patchtst_raw.get('error')}")
    else:
        if _active_required_model("PatchTST", sequence_series_by_model.get("PatchTST") or []):
            raise RuntimeError(f"PatchTST active model returned invalid payload: {patchtst_raw}")
        logger.warning(f"[Pipeline V2] PatchTST batch returned error: {patchtst_raw}")

    def _drain_ts_result(raw, name: str, series: list[dict]) -> dict[str, dict]:
        out: dict[str, dict] = {}
        required = _active_required_model(name, series)
        if isinstance(raw, BaseException):
            if required:
                raise RuntimeError(f"{name} active model batch failed entirely: {raw}") from raw
            logger.warning(f"[Pipeline V2] {name} batch failed entirely: {raw}")
            return out
        if isinstance(raw, dict) and not raw.get("error"):
            for row in raw.get("results") or []:
                sym = row.get("symbol")
                if sym and not row.get("error"):
                    out[sym] = row
            summary = _modal_batch_result_summary(raw)
            error_summary = summary.get("error_summary")
            if len(out) == 0 and series and required and not r33_day_outage_to_coverage:
                raise RuntimeError(
                    f"{name} active model returned zero usable predictions; "
                    f"contract_error_summary={error_summary or 'none'}"
                )
            if error_summary:
                logger.warning(
                    "[Pipeline V2] %s: %s/%s succeeded error_summary=%s",
                    name,
                    len(out),
                    len(series),
                    error_summary,
                )
            else:
                logger.info(f"[Pipeline V2] {name}: {len(out)}/{len(series)} succeeded")
            receipt = raw.get("receipt")
            if isinstance(receipt, dict) and "calendar_status" in receipt:
                cal_status = str(receipt.get("calendar_status") or "ok")
                cal_log = {
                    "calendar_status": cal_status,
                    "calendar_sessions": receipt.get("calendar_sessions"),
                    "dropped_sessions": receipt.get("dropped_sessions") or [],
                    "missing_sessions": receipt.get("missing_sessions") or [],
                    "reason_counts": receipt.get("reason_counts") or {},
                }
                if cal_status != "ok":
                    logger.error("[Pipeline V2] %s serving calendar unavailable: %s", name, cal_log)
                elif cal_log["dropped_sessions"] or cal_log["reason_counts"]:
                    logger.warning("[Pipeline V2] %s serving calendar receipt: %s", name, cal_log)
                else:
                    logger.info("[Pipeline V2] %s serving calendar receipt: %s", name, cal_log)
        elif isinstance(raw, dict) and raw.get("results") == []:
            if required:
                raise RuntimeError(f"{name} active model skipped unexpectedly: {raw.get('error')}")
            logger.debug(f"[Pipeline V2] {name} skipped: {raw.get('error')}")
        else:
            if required:
                raise RuntimeError(f"{name} active model returned invalid payload: {raw}")
            logger.warning(f"[Pipeline V2] {name} batch returned error: {raw}")
        return out

    timexer_map = _drain_ts_result(timexer_raw, "TimeXer",
        sequence_series_by_model.get("TimeXer") or [])
    itransformer_map = _drain_ts_result(
        itransformer_raw,
        "iTransformer",
        sequence_series_by_model.get("iTransformer") or [],
    )
    # ALSTM (Alpha360 windows of every payload, like GNN's full universe): rank_score = raw / sqrt(12) + 0.5.
    alstm_map = {
        str(row["symbol"]): row
        for row in _drain_ts_result(alstm_raw, "ALSTM", payloads).values()
        if row.get("rank_score") is not None
    }
    modernnca_map = {
        str(row["symbol"]): row
        for row in _drain_ts_result(modernnca_raw, "ModernNCA", payloads).values()
        if row.get("rank_score") is not None
    }
    modernnca_mkt16o_map = {
        str(row["symbol"]): row
        for row in _drain_ts_result(modernnca_mkt16o_raw, "ModernNCA_MKT16O", payloads).values()
        if row.get("rank_score") is not None
    }
    master_map = {
        str(row["symbol"]): row
        for row in _drain_ts_result(master_raw, "MASTER", payloads).values()
        if row.get("rank_score") is not None
    }
    master_resid3_map = {
        str(row["symbol"]): row
        for row in _drain_ts_result(master_resid3_raw, "MASTER_RESID3", payloads).values()
        if row.get("rank_score") is not None
    }
    master_mkt16o_map = {
        str(row["symbol"]): row
        for row in _drain_ts_result(master_mkt16o_raw, "MASTER_MKT16O", payloads).values()
        if row.get("rank_score") is not None
    }
    master_resid3_mkt16o_map = {
        str(row["symbol"]): row
        for row in _drain_ts_result(master_resid3_mkt16o_raw, "MASTER_RESID3_MKT16O", payloads).values()
        if row.get("rank_score") is not None
    }
    # Guard against feature batch total failure
    if isinstance(results, BaseException):
        logger.error(f"[Pipeline V2] Feature batch_predict failed: {results}")
        return {"predictions": {}}

    alt_model_errors: dict[str, list[str]] = {}
    for _alt_name, _alt_raw in (("TimeXer", timexer_raw), ("ALSTM", alstm_raw)):
        if not isinstance(_alt_raw, dict):
            continue
        for _alt_row in _alt_raw.get("results") or []:
            if not isinstance(_alt_row, dict):
                continue
            _alt_sym = str(_alt_row.get("symbol") or "").strip()
            if not _alt_sym:
                continue
            _alt_err = _alt_row.get("error")
            if not _alt_err and _alt_row.get("available") is False:
                _alt_err = _alt_row.get("reason")
            if _alt_err:
                alt_model_errors.setdefault(_alt_sym, []).append(f"{_alt_name}: {_alt_err}")

    def _attach_alt_sources(row: dict, sym: str) -> None:
        if sym in alt_model_errors:
            existing_errors = row.get("model_errors")
            if not isinstance(existing_errors, list):
                existing_errors = []
                row["model_errors"] = existing_errors
            for _err_entry in alt_model_errors[sym]:
                if _err_entry not in existing_errors:
                    existing_errors.append(_err_entry)
        if sym in timexer_map:
            row["timexer"] = timexer_map[sym]
        if sym in dlinear_map:
            row["dlinear"] = dlinear_map[sym]
        if sym in patchtst_map:
            row["patchtst"] = patchtst_map[sym]
        if sym in itransformer_map:
            row["itransformer"] = itransformer_map[sym]
        if sym in alstm_map:
            row["alstm"] = alstm_map[sym]
            rank_scores = row.get("rank_scores")
            if not isinstance(rank_scores, dict):
                rank_scores = {}
                row["rank_scores"] = rank_scores
            rank_scores["ALSTM"] = float(alstm_map[sym]["rank_score"])
        for _fam_key, _row_field, _fam_map in (
            ("ModernNCA", "modernnca", modernnca_map),
            ("ModernNCA_MKT16O", "modernnca_mkt16o", modernnca_mkt16o_map),
            ("MASTER", "master", master_map),
            ("MASTER_RESID3", "master_resid3", master_resid3_map),
            ("MASTER_MKT16O", "master_mkt16o", master_mkt16o_map),
            ("MASTER_RESID3_MKT16O", "master_resid3_mkt16o", master_resid3_mkt16o_map),
        ):
            if sym in _fam_map:
                row[_row_field] = _fam_map[sym]
                rank_scores = row.get("rank_scores")
                if not isinstance(rank_scores, dict):
                    rank_scores = {}
                    row["rank_scores"] = rank_scores
                rank_scores[_fam_key] = float(_fam_map[sym]["rank_score"])
        if sym in gnn_map:
            row["gnn"] = gnn_map[sym]
            rank_scores = row.get("rank_scores")
            if not isinstance(rank_scores, dict):
                rank_scores = {}
                row["rank_scores"] = rank_scores
            rank_scores["GNN"] = float(gnn_map[sym]["rank_score"])

    feature_by_symbol: dict[str, dict] = {}
    feature_errors_by_symbol: dict[str, str] = {}
    for row in results:
        sym = row.get("symbol")
        if not sym:
            continue
        if row.get("error"):
            feature_errors_by_symbol[sym] = str(row.get("error"))
            continue
        feature_by_symbol[sym] = row

    pred_map: dict[str, dict] = {}
    feature_missing_count = 0
    # R33 (NEW-1030-06): a failed or absent feature row loses only the three feature models;
    # the name keeps a skeleton row so its GNN and sequence scores still count.
    # The served object's roster, not this checkout's training constant.
    r33_feature_models = tuple(m for m in ((r33_served_ensemble or {}).get("model_order") or ()) if r33_day_outage_to_coverage
                               and m not in ("GNN", "ALSTM", "ModernNCA", "ModernNCA_MKT16O", "MASTER", "MASTER_RESID3", "MASTER_MKT16O", "MASTER_RESID3_MKT16O") and m not in SUPPORTED_SEQUENCE_MODELS)
    feature_schemas = {str(r.get("feature_version") or "").split(":", 1)[0] for r in feature_by_symbol.values()} - {""}
    r33_feature_schema = next(iter(feature_schemas)) if len(feature_schemas) == 1 else None
    for payload in payloads:
        sym = payload.get("symbol") if isinstance(payload, dict) else None
        if not sym:
            continue
        row = feature_by_symbol.get(sym)
        if row is None:
            feature_missing_count += 1
            if not r33_day_outage_to_coverage:
                continue
            from services.r33_serving_inputs import feature_gap_row
            row = feature_gap_row(payload, feature_errors_by_symbol.get(sym), r33_feature_models,
                                  feature_schema=r33_feature_schema)
        if isinstance(payload, dict):
            row["stock_meta"] = payload.get("stock_meta") or {}
        sequence_model_eligibility = {}
        for model_name, contract in sequence_contracts.items():
            eligible = sym in (sequence_eligible_by_model.get(model_name) or set())
            sequence_model_eligibility[model_name] = {
                "eligible": eligible,
                "required_sequence_points": int(contract["seq_len"]),
                "available_sequence_points": sequence_point_counts[sym],
                "reason": (
                    "active8_sequence_history_contract_met"
                    if eligible
                    else "active8_sequence_history_contract_unmet_optional_masked"
                ),
            }
        sequence_eligible = any(
            item["eligible"] for item in sequence_model_eligibility.values()
        )
        row["l3_model_eligibility"] = {
            "schema_version": "l3-active8-universe-eligibility-v3",
            "eligible": True,
            "reason": "active8_core_cross_sectional_contract",
            "sequence_eligible": sequence_eligible,
            "sequence_reason": (
                "active8_sequence_history_contract_met"
                if sequence_eligible
                else "active8_sequence_history_contract_unmet_optional_masked"
            ),
            "sequence_models": sequence_model_eligibility,
            "coverage_policy": "core5-required_sequence-missingness-aware-oof-parity-v1",
        }
        _attach_alt_sources(row, sym)
        pred_map[sym] = row

    serving_manifest = (
        serving_context.get("serving_manifest")
        if isinstance(serving_context.get("serving_manifest"), dict)
        else {}
    )
    evidence_only = _active8_evidence_only_from_manifest(serving_manifest)
    active8_shadow_candidate_rows = (
        _active8_observation_candidates_from_manifest(serving_manifest)
        if evidence_only
        else {
            str(row.get("model") or ""): row
            for row in (serving_manifest.get("active8_shadow_candidates") or [])
            if isinstance(row, dict) and str(row.get("model") or "").strip()
        }
    )
    candidate_outputs = (
        active8_sequence_shadow_raw.get("candidates")
        if isinstance(active8_sequence_shadow_raw.get("candidates"), dict)
        else {}
    )
    for model_name, candidate_output in candidate_outputs.items():
        if (
            model_name not in SUPPORTED_SEQUENCE_MODELS
            or model_name not in active8_shadow_candidate_rows
            or not isinstance(candidate_output, dict)
            or candidate_output.get("status") != "complete"
        ):
            continue
        for candidate_signal in candidate_output.get("results") or []:
            if not isinstance(candidate_signal, dict) or candidate_signal.get("error"):
                continue
            symbol = str(candidate_signal.get("symbol") or "").strip()
            prediction = pred_map.get(symbol)
            if not isinstance(prediction, dict):
                continue
            prediction.setdefault("challenger_model_signals", {})[model_name] = candidate_signal

    if evidence_only:
        _stage_active8_observation_outputs(
            pred_map,
            candidate_rows=active8_shadow_candidate_rows,
        )

    rank_run_date = str(state.get("run_date") or "").strip()
    if not rank_run_date:
        payload_dates = [
            str(price.get("date") or "")
            for payload in payloads
            if isinstance(payload, dict)
            for price in ((payload.get("prices") or [])[-1:])
            if isinstance(price, dict) and price.get("date")
        ]
        rank_run_date = max(payload_dates, default="")
    if not rank_run_date:
        raise RuntimeError("active8_rank_run_date_missing")
    pool_models = serving_pool.get('models') if isinstance(serving_pool.get('models'), dict) else {}
    active8_ensemble = serving_manifest.get('active8_ensemble')
    nav_authority = None
    if serving_manifest.get('active8_nav_inference') is not None:
        from services.active8_nav_inference import restore_frozen_nav_inference
        nav_authority = restore_frozen_nav_inference(serving_manifest['active8_nav_inference'],
            artifact=active8_ensemble, pool_models=pool_models)
    rank_normalization = normalize_active8_cross_sectional_scores(
        pred_map,
        artifact_versions=active_versions,
        artifact_target_semantics={
            model_name: str(
                ((serving_pool.get("models") or {}).get(model_name) or {}).get("target_semantic_version")
                or (((serving_pool.get("models") or {}).get(model_name) or {}).get("last_artifact_evidence") or {}).get("target_semantic_version")
                or ""
            )
            for model_name in model_order(pool_models)
        },
        run_date=rank_run_date,
        active8_ensemble=active8_ensemble,
        pool_models=pool_models,
        nav_authority=nav_authority,
    )
    logger.info("[Pipeline V2] Active-8 rank normalization: %s", rank_normalization)

    challenger_normalization = normalize_active8_challenger_scores(
        pred_map,
        candidate_rows=active8_shadow_candidate_rows,
        run_date=rank_run_date,
    )
    logger.info(
        "[Pipeline V2] Active-8 challenger normalization: %s",
        challenger_normalization,
    )

    degenerate_scores = drop_degenerate_rank_scores(pred_map, score_field="rank_scores")
    degenerate_challengers = drop_degenerate_rank_scores(pred_map, score_field="challenger_rank_scores")
    if degenerate_scores:
        logger.warning(f"[Pipeline V2] Dropped degenerate active rank_scores: {degenerate_scores}")
    if degenerate_challengers:
        logger.warning(f"[Pipeline V2] Dropped degenerate challenger rank_scores: {degenerate_challengers}")

    error_count = sum(1 for r in results if r.get("error"))
    if error_count:
        sample_errors = [
            f"{sym}: {err}" for sym, err in list(feature_errors_by_symbol.items())[:5]
        ]
        logger.warning(f"[Pipeline V2] Feature batch returned {error_count} row errors; sample={sample_errors}")
    logger.info(
        f"[Pipeline V2] ML predict done: {len(pred_map)}/{n} succeeded, "
        f"{error_count} errors, "
        f"dlinear={sum(1 for v in pred_map.values() if 'dlinear' in v)}, "
        f"patchtst={sum(1 for v in pred_map.values() if 'patchtst' in v)}, "
        f"itransformer={sum(1 for v in pred_map.values() if 'itransformer' in v)}, "
        f"gnn={sum(1 for v in pred_map.values() if 'gnn' in v)}, "
        f"kalman={sum(1 for v in pred_map.values() if 'kalman_filter' in v)}, "
        f"markov={sum(1 for v in pred_map.values() if 'markov_switching' in v)}, "
        f"feature_missing_no_fallback={feature_missing_count}, "
        f"pool_versions={'ok' if pool_versions_loaded else 'missing'}, "
        f"challenger_shadow={sum(1 for v in pred_map.values() if v.get('challenger_rank_scores'))}"
    )

    from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
    r33, staleness, r33_rank_pool, r33_cost = await asyncio.to_thread(
        _r33_serving_inputs, state, payloads=payloads, predictions=pred_map, ensemble=active8_ensemble,
        serving_manifest=serving_manifest, run_date=rank_run_date, evidence_only=evidence_only,
        ops_query=client_proxy_for_domain(D1DataDomain.OPS).query, row_errors=feature_errors_by_symbol,
        ops_execute=None if research_only else client_proxy_for_domain(D1DataDomain.OPS).execute)

    if evidence_only:
        if active8_ensemble is not None:
            raise RuntimeError("formal_layer3_evidence_only_ensemble_must_be_absent")
        authority = dict(serving_manifest["active8_action_authority"])
        for row in pred_map.values():
            row["active8_action_authority"] = authority
        logger.info(
            "[Pipeline V2] Active-8 base evidence only: %s symbols; no ensemble signal or action authority",
            len(pred_map),
        )
    else:
        if not isinstance(active8_ensemble, dict):
            raise RuntimeError("formal_layer3_active8_ensemble_unavailable")
        for sym, row in pred_map.items():
            try:
                _attach_formal_ensemble(row, active8_ensemble, pool_models, r33=r33, r33_cost=r33_cost,
                                        nav_authority=nav_authority)
            except Exception as exc:
                row["ensemble_v2_error"] = f"{type(exc).__name__}: {exc}"
                raise RuntimeError(f"formal_layer3_active8_ensemble_failed:{sym}:{exc}") from exc
        merged_count = sum(1 for value in pred_map.values() if isinstance(value.get("ensemble_v2"), dict))
        if merged_count != len(pred_map):
            raise RuntimeError(f"formal_layer3_active8_ensemble_incomplete:{merged_count}/{len(pred_map)}")
        logger.info("[Pipeline V2] learned Active-8 ensemble attached: %s/%s", merged_count, len(pred_map))

    from services.active8_nav_execution import attach_execution_receipt
    nav_execution = None if research_only else attach_execution_receipt(predictions=pred_map, manifest=serving_manifest,
        pool_models=pool_models, run_id=state.get('producer_run_id') or state.get('run_id'),
        run_date=state['run_date'])
    dispersion = build_prediction_dispersion_report(pred_map)
    logger.info(
        "[Pipeline V2] Prediction dispersion: "
        f"symbols={dispersion.get('n_symbols')} models={dispersion.get('n_models_seen')} "
        f"active_avg={dispersion.get('avg_active_weight_count')} "
        f"rank_std={dispersion.get('avg_raw_rank_std')} "
        f"merge_compression={dispersion.get('avg_merge_compression')} "
        f"flags={dispersion.get('flags')}"
    )
    return {
        "predictions": pred_map,
        "nav_inference_receipt": nav_execution,
        "prediction_dispersion": dispersion,
        "modal_wait_telemetry": wait_telemetry,
        "r33_rank_pool": r33_rank_pool,
        "l2_input_staleness_report": staleness,
    }


def _r33_serving_inputs(state, *, payloads, predictions, ensemble, serving_manifest, run_date, evidence_only, ops_query,
                        row_errors=None, ops_execute=None):
    """(r33, staleness report, rank pool, round-trip cost) for node_ml_predict.

    Stale bars are reported in every mode and unscored only under R33 (HL2-1#a,
    C28-16 S3). Under R33 the attested rank pool is built from the OPS screener
    pool, the holdings read in load_market_env and the stale set, and the cost
    comes from trading:config.fees (LV5#2). The day's per-model coverage goes to ops
    system_logs (warn on any gap; a name with a Modal row error is prediction_missing); a model
    with no score on any pool row is an error line and aborts the day."""
    from services.r33_ensemble import is_r33, round_trip_cost
    from services.r33_serving_inputs import stale_inputs, staleness_report
    r33 = is_r33(ensemble)
    stale = stale_inputs(payloads, run_date)
    staleness = staleness_report(stale, payload_count=len(payloads), run_date=run_date, applied=r33)
    logger.info("[Pipeline V2] L2 input staleness: stale=%s/%s effect=%s stale_symbols=%s",
                staleness['stale_count'], len(payloads), staleness['effect'], staleness['stale'])
    if not r33 or evidence_only:
        return r33, staleness, None, None
    from services.paired_nav_collection import baseline_model_identity
    from services.r33_rank_pool import build_rank_pool, load_serving_pool
    pool = load_serving_pool(ops_query, signal_date=run_date, screener_run_id=str(state.get('screener_run_id') or ''))
    rank_pool = build_rank_pool(signal_date=run_date, pool=pool, predictions=predictions,
        holdings=state.get('r33_holdings') or [], ensemble=ensemble,
        l3_identity=baseline_model_identity(serving_manifest), stale=stale)
    cost = round_trip_cost((state.get('trading_config') or {})['fees'])
    logger.info("[Pipeline V2] R33 rank pool: %s", rank_pool['coverage'] | {'unscored': len(rank_pool['coverage']['unscored'])})
    from services.r33_serving_inputs import require_full_day_coverage, write_coverage_log
    model_errors = {s: p['model_errors'] for s, p in predictions.items() if isinstance(p, dict) and p.get('model_errors')}
    require_full_day_coverage(write_coverage_log(ops_execute, rank_pool, row_errors=dict(row_errors or {}), logger=logger,
                                                 model_errors=model_errors))
    return r33, staleness, rank_pool, cost


def _attach_formal_ensemble(row, ensemble, pool_models, *, r33, r33_cost, nav_authority):
    if r33:
        attach_ensemble_v2(row, ensemble, pool_models, round_trip_cost=r33_cost, nav_authority=nav_authority)
    elif nav_authority is None:
        _attach_ensemble_v2(row, ensemble, pool_models)
    else:
        _attach_ensemble_v2(row, ensemble, pool_models, nav_authority=nav_authority)


def _timesfm_l175_registry_release_policy() -> dict[str, Any]:
    try:
        rows = LEARNING_D1_CLIENT.query(
            """
            SELECT artifact_id, model_name, version, state, feature_policy_version, source_run_date, updated_at
            FROM model_artifact_registry
            WHERE candidate_type = 'timesfm_l175_l2_feature_release'
              AND state IN ('approved', 'production')
            ORDER BY updated_at DESC
            LIMIT 50
            """,
            [],
            timeout=30.0,
        )
    except Exception as exc:  # noqa: BLE001
        logger.debug("[Pipeline V2] TimesFM L2 registry release fallback skipped: %s", exc)
        return {}
    if not rows:
        return {}

    production_tree = [
        dict(row)
        for row in rows
        if str(row.get("state") or "") == "production"
        and str(row.get("model_name") or "") in {"LightGBM", "XGBoost", "ExtraTrees"}
    ]
    latest = dict(rows[0])
    return {
        "schema_version": "timesfm-l1-75-l2-feature-release-v1",
        "status": "production_approved" if production_tree else "approved",
        "source": "model_artifact_registry",
        "candidate_type": "timesfm_l175_l2_feature_release",
        "feature_schema": "formal137+timesfm_l175",
        "retrain_complete": True,
        "model_pool_released": bool(production_tree),
        "latest_artifact_id": latest.get("artifact_id"),
        "latest_model": latest.get("model_name"),
        "latest_version": latest.get("version"),
        "production_tree_artifacts": production_tree,
        "registry_rows": len(rows),
    }


def _timesfm_l175_release_policy() -> dict[str, Any]:
    try:
        policy = kv_client.get_json("ml:timesfm_l175_l2_feature_release", default={})
        if isinstance(policy, dict) and policy:
            return policy
    except Exception as exc:  # noqa: BLE001
        logger.debug("[Pipeline V2] TimesFM L2 release policy read skipped: %s", exc)
    return _timesfm_l175_registry_release_policy()


def _payload_with_timesfm_l175_sidecar(payload: dict, sidecar: dict[str, Any]) -> dict:
    out = dict(payload)
    stock_meta = dict(out.get("stock_meta") or {})
    runtime_options = dict(out.get("runtime_options") or {})
    active = bool(sidecar.get("l2_feature_input_active"))
    stock_meta["timesfm_l175_sidecar"] = sidecar
    stock_meta["timesfm_l175_l2_feature_input_active"] = active
    runtime_options["timesfm_l175_sidecar"] = sidecar
    runtime_options["timesfm_l175_l2_feature_input_active"] = active
    if active:
        stock_meta["timesfm_l175_features"] = dict(sidecar.get("features") or {})
        runtime_options["timesfm_l175_l2_feature_values"] = dict(sidecar.get("l2_feature_values") or {})
    out["stock_meta"] = stock_meta
    out["runtime_options"] = runtime_options
    return out


def _pipeline_sequence_inputs(state: PipelineStateV2, payloads: list[dict]):
    from services.paired_nav_journal import digest
    from services.state_space_series import sequence_input_fingerprints, read_frozen_sequence_inputs, VerifiedSequenceInputs
    saved = state.get('pipeline_sequence_observations')
    if saved is None:
        # A price-only union is safe for a univariate source read, NOT for peer
        # features, ranking, graph inference or a combined candidate payload.
        union = {row['symbol']: row for row in payloads}
        fingerprints = sequence_input_fingerprints(payloads)
        atomic = state.get('paired_nav_atomic_pre_l2') or {}
        if atomic.get('status') == 'pre_l2_payloads_built':
            from itertools import chain
            from services.pipeline_slate_artifacts import load, is_ref
            checked_refs = set()
            for reference in chain(atomic['slates'].values(), atomic.get('holding_slates', {}).values()):
                identity = digest(reference) if is_ref(reference) else None
                if identity is not None and identity in checked_refs:
                    continue
                rows = load(reference, state.get('pipeline_slate_scope'))
                for row in rows:
                    symbol = row['symbol']
                    fingerprint = sequence_input_fingerprints([row])[symbol]
                    if symbol in fingerprints and fingerprints[symbol] != fingerprint:
                        raise ValueError('sequence_snapshot_shared_raw_inputs_changed')
                    fingerprints[symbol] = fingerprint
                    union.setdefault(symbol, row)
                rows = row = None
                if identity is not None:
                    checked_refs.add(identity)
        raw = list(union.values())
        # The dated canonical path reads payload dates and verified adjusted
        # prices itself; eagerly parsing an unused raw series can abort the pool.
        source_packet = state.get("payload_source_observations") or {}
        if source_packet.get("single_capture_binding"):
            from services.daily_capture_sources import sequences_from_daily_capture
            series, metadata = sequences_from_daily_capture(raw,
                packet=source_packet, decision_date=state['run_date'], target_points=daily_sequence_target_points())
        else:
            # Historical diagnostic adapter only. New builds and dispatches
            # require a bound source and cannot enter this legacy branch.
            series, metadata = enrich_state_space_series_with_long_history([],
                target_points=daily_sequence_target_points(), payloads=raw, decision_date=state['run_date'])
        body = _json_safe({'schema_version': 'pipeline-sequence-observations-v1', 'signal_date': state['run_date'],
            'input_fingerprints': fingerprints, 'series': series, 'metadata': metadata,
            'observed_at': datetime.now(timezone.utc).isoformat()})
        saved = {**body, 'source_checksum': digest(body)}
        # Validate the complete union before publication, without constructing
        # a discarded union result and hashing the packet a third time. This
        # sealed view exists only in this synchronous new-capture block.
        verified = VerifiedSequenceInputs(saved, decision_date=state['run_date'])
        verified.validate_inputs(raw)
        result = verified.read(payloads)
        state['pipeline_sequence_observations'] = saved
        return result
    return read_frozen_sequence_inputs(saved, decision_date=state['run_date'], payloads=payloads)


async def _node_prepare_sequence_inputs(state: PipelineStateV2) -> dict:
    """Freeze L3 sequence observations before seal_l2_inputs; TimesFM L2 is retired."""
    payloads = state.get('payloads') or []
    if not payloads:
        return {'sequence_input_summary': {'status': 'skipped', 'reason': 'empty_payloads'}}
    _, metadata = _pipeline_sequence_inputs(state, payloads)
    return {'sequence_input_summary': {'status': 'ready', 'sequence_dataset_meta': metadata}}


@artifact_reads
async def node_prepare_sequence_inputs(state: PipelineStateV2) -> dict:
    async def formal():
        if state.get('pipeline_slate_scope'):
            from services.pipeline_slate_artifacts import content_digest
            from services.paired_nav_journal import digest
            if digest(state['payloads']) != content_digest(state['pipeline_formal_payload_ref']):
                raise ValueError('paired_nav_atomic_l2_retry_inputs_changed')
        result = await _node_prepare_sequence_inputs(state)
        if state.get('pipeline_sequence_observations') is not None:
            result['pipeline_sequence_observations'] = state['pipeline_sequence_observations']
        return result

    if state.get('pipeline_slate_scope'):
        from services.pipeline_slate_artifacts import checkpoint_async, load, content_digest
        from services.paired_nav_journal import digest
        original_hash = content_digest(state['pipeline_formal_payload_ref'])
        reference = await checkpoint_async(state['pipeline_slate_scope'],
            ['formal-sequence-inputs-v1', original_hash], formal,
            cacheable=lambda r: r.get('sequence_input_summary', {}).get('status') in {'ready', 'skipped'})
        result = load(reference, state['pipeline_slate_scope'])
        # formal() only runs on a checkpoint miss; a cache hit must re-check payloads too.
        if digest(state['payloads']) != original_hash:
            raise ValueError('paired_nav_atomic_l2_retry_inputs_changed')
        observed = result.get('pipeline_sequence_observations')
        if observed is not None:
            if state.get('pipeline_sequence_observations') is not None and state['pipeline_sequence_observations'] != observed:
                raise ValueError('paired_nav_atomic_l2_retry_context_changed')
            state['pipeline_sequence_observations'] = observed
    else:
        result = await formal()
    # LangGraph persists returned updates, not arbitrary input-dict mutations.
    if state.get('pipeline_sequence_observations') is not None:
        result['pipeline_sequence_observations'] = state['pipeline_sequence_observations']
    return result


@artifact_reads
async def node_l3_formal_predict(state: PipelineStateV2) -> dict:
    result = await _node_l3_formal_predict(state)
    if 'paired_nav_atomic_dispatch' in state:
        from services.paired_nav_atomic_dispatch import consume_atomic_results
        from services.paired_nav_collection import shadow_failure
        try:
            result['paired_nav_atomic_ml'] = await consume_atomic_results(state, result,
                validate=_validate_pipeline_modal_feature_bundle_before_writes, merge=node_ml_predict)
        except Exception as exc:
            result['paired_nav_atomic_ml'] = shadow_failure('atomic_ml_callback', exc)
    return result


async def _node_l3_formal_predict(state: PipelineStateV2) -> dict:
    """Run formal L3 families on the full post-L2 TimesFM-enriched slate."""
    l3_payloads = state.get("l3_payloads") or state.get("payloads") or []
    l2_predictions = dict(state.get("l2_predictions") or state.get("predictions") or {})
    if not l3_payloads:
        logger.warning("[Pipeline V2] node_l3_formal_predict skipped: no enriched slate payloads")
        return {
            "predictions": l2_predictions,
            "l3_predictions": {},
            "prediction_dispersion": build_prediction_dispersion_report(l2_predictions),
        }

    logger.info(
        "[Pipeline V2] node_l3_formal_predict: %s full-slate stocks after L2 TimesFM enrichment",
        len(l3_payloads),
    )
    l3_state = dict(state)
    l3_state["payloads"] = l3_payloads
    l3_result = await node_ml_predict(l3_state)
    l3_predictions = dict(l3_result.get("predictions") or {})
    merged_predictions = dict(l2_predictions)
    for symbol, row in l3_predictions.items():
        base = dict(l2_predictions.get(symbol) or {})
        merged = {**base, **row}
        merged["prediction_stage"] = "L3"
        merged_predictions[symbol] = merged

    dispersion = build_prediction_dispersion_report(merged_predictions)
    logger.info(
        "[Pipeline V2] L3 formal predict merged: %s/%s full-slate candidates, total predictions=%s",
        len(l3_predictions),
        len(l3_payloads),
        len(merged_predictions),
    )
    return {
        "predictions": merged_predictions,
        "l3_predictions": l3_predictions,
        "nav_inference_receipt": l3_result.get('nav_inference_receipt'),
        "prediction_dispersion": dispersion,
        "modal_wait_telemetry": l3_result.get("modal_wait_telemetry"),
        "l3_modal_wait_telemetry": l3_result.get("modal_wait_telemetry"),
        "r33_rank_pool": l3_result.get("r33_rank_pool"),
        "l2_input_staleness_report": l3_result.get("l2_input_staleness_report"),
    }


# ??????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????
# A: ML_POOL-aware ensemble merge helpers (pure Python, no Modal)
# ??????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????


def _load_model_pool_versions() -> tuple[dict[str, str], dict[str, str], dict[str, str], bool]:
    """Load active/challenger versions for batch predictors.

    Returns (status_by_model, active_version_by_model, challenger_version_by_model, used_pool).
    model_pool.json is required so model activation and artifact versions have a
    single source of truth.
    """
    try:
        from services.model_serving_resolver import resolve_serving_pool

        pool = resolve_serving_pool(
            sidecar_models=tuple(TIMESFM_L2_SIDECAR_MODELS),
        )
        _require_model_pool_required_contract(pool, "model_pool_versions")
        status: dict[str, str] = {}
        active_versions: dict[str, str] = {}
        challenger_versions: dict[str, str] = {}
        for name, entry in (pool.get("models") or {}).items():
            if name in RETIRED_ALPHA_MODEL_SET or name not in MODEL_POOL_REQUIRED_MODEL_SET:
                logger.warning("[Pipeline V2] Ignoring legacy/non-required model_pool entry: %s", name)
                continue
            lifecycle_status = _require_model_pool_status(entry, name, "model_pool_versions")
            status[name] = lifecycle_status
            if lifecycle_status in MODEL_POOL_SERVING_STATUSES:
                active_versions[name] = _require_serving_model_version(entry, name, "model_pool_versions")
            challenger = entry.get("challenger") or {}
            if challenger.get("version"):
                challenger_versions[name] = challenger["version"]
        sidecars = pool.get("l2_feature_sidecars") if isinstance(pool.get("l2_feature_sidecars"), dict) else {}
        models = pool.get("models") if isinstance(pool.get("models"), dict) else {}
        for name in TIMESFM_L2_SIDECAR_MODELS:
            entry = sidecars.get(name) or models.get(name)
            if not isinstance(entry, dict):
                continue
            lifecycle_status = _require_model_pool_status(entry, name, "model_pool_versions")
            status[name] = lifecycle_status
            if lifecycle_status in MODEL_POOL_SERVING_STATUSES:
                active_versions[name] = _require_serving_model_version(entry, name, "model_pool_versions")
        for name, entry in (pool.get("formal_layer3_slots") or {}).items():
            slot_status = str(entry.get("status") or "").strip()
            direct_prediction = bool(entry.get("direct_prediction")) or float(entry.get("vote_weight") or 0.0) > 0.0
            if direct_prediction and slot_status in {"production_adapter_active", "active"}:
                if name not in status:
                    status[name] = "retired"
                logger.warning(
                    "[Pipeline V2] Formal L3 slot %s ignored for activation: "
                    "production inference requires model_pool.models artifact path",
                    name,
                )
            elif name not in status:
                status[name] = "retired"
        for name, entry in (pool.get("state_overlays") or {}).items():
            lifecycle_status = _require_model_pool_status(entry, name, "model_pool_versions")
            status[name] = lifecycle_status
            if lifecycle_status in MODEL_POOL_SERVING_STATUSES:
                active_versions[name] = _require_serving_model_version(entry, name, "model_pool_versions")
        return status, active_versions, challenger_versions, True
    except Exception as e:
        raise RuntimeError(f"model_pool version load failed: {e}") from e


def _pool_roster(pool: dict) -> tuple[str, ...]:
    """Slot order the pool must hold: the published roster the resolver stamped on the pool
    (model_order), else the roster its supported entries form (an R33 roster or an eight-model
    set). Never R33_MODELS: that constant is the training roster, serving holds what was
    published. A set that is neither expands to the eight names, so the caller reports missing
    entries (model_order() alone would also expand an R33 roster to the legacy eight)."""
    models = pool["models"]
    if pool.get("model_order") is not None:
        # The published roster itself: the caller reports any roster model the pool lacks.
        return serving_roster_order(pool["model_order"], published=pool["model_order"])
    try:
        return serving_roster_order(set(models) & SERVABLE_MODELS)
    except ValueError:
        return model_order(models)


def _require_model_pool_required_contract(pool: dict, stage: str) -> None:
    models = pool.get("models") if isinstance(pool, dict) else None
    if not isinstance(models, dict):
        raise RuntimeError(f"model_pool_contract:{stage}:models must be an object")
    roster = _pool_roster(pool)
    missing = [
        name
        for name in roster
        if not isinstance(models.get(name), dict)
    ]
    sidecars = pool.get("l2_feature_sidecars") if isinstance(pool.get("l2_feature_sidecars"), dict) else {}
    missing.extend(
        name
        for name in TIMESFM_L2_SIDECAR_MODELS
        if not isinstance(sidecars.get(name), dict) and not isinstance(models.get(name), dict)
    )
    if missing:
        raise RuntimeError(
            f"model_pool_contract:{stage}:missing required model entries: {', '.join(missing)}"
        )
    invalid = [
        f"{name}={models[name].get('status')}"
        for name in roster
        if str(models[name].get("status") or "").strip() not in MODEL_POOL_ALLOWED_STATUSES
    ]
    invalid.extend(
        f"{name}={(sidecars.get(name) or models.get(name) or {}).get('status')}"
        for name in TIMESFM_L2_SIDECAR_MODELS
        if str(((sidecars.get(name) or models.get(name) or {}).get("status") or "")).strip()
        not in MODEL_POOL_ALLOWED_STATUSES
    )
    if invalid:
        raise RuntimeError(
            f"model_pool_contract:{stage}:invalid lifecycle status: {', '.join(invalid)}"
        )


def _normalize_market_segment(segment: Any) -> str | None:
    normalized = normalize_segment(segment)
    return None if normalized == "UNKNOWN" else normalized


def _prediction_market_segment(pred: dict) -> str | None:
    meta = pred.get("stock_meta") if isinstance(pred.get("stock_meta"), dict) else {}
    return _normalize_market_segment(meta.get("market_segment") or meta.get("market"))


def _resolve_core_family_evidence_target(
    input_count: int,
    screener_sizing: dict[str, Any],
    trading_config: dict[str, Any] | None = None,
) -> int:
    """Resolve Layer 3 evidence count; no longer a capacity gate."""
    if input_count <= 0:
        return 0
    return int(input_count)


def _resolve_core_family_rank_target(
    input_count: int,
    screener_sizing: dict[str, Any],
    trading_config: dict[str, Any] | None = None,
) -> int:
    """Deprecated compatibility wrapper; Layer 3 no longer rank-truncates."""
    return _resolve_core_family_evidence_target(input_count, screener_sizing, trading_config)


def _coerce_ic_value(value: Any) -> float | None:
    if isinstance(value, dict):
        for key in ("ic", "rolling_ic", "ic_4w_avg", "value"):
            if key in value:
                return _coerce_ic_value(value.get(key))
        return None
    try:
        if value is not None:
            return float(value)
    except (TypeError, ValueError):
        return None
    return None


def _entry_serving_ic(entry: dict, market_segment: str | None = None) -> tuple[float | None, str]:
    """Choose lane IC first; fall back to global lifecycle IC only when absent."""
    semantic = str(entry.get("last_ic_semantic_version") or "").strip()
    semantic_ready = semantic == IC_EVALUATION_SEMANTIC_VERSION
    live_status = str(entry.get("last_ic_status") or "").strip().lower()
    live_root_cause = str(entry.get("last_ic_root_cause") or "").strip().lower()
    live_ready = semantic_ready and (not live_status or (
        live_status == "computed" and live_root_cause in {"", "ok"}
    ))
    segment = _normalize_market_segment(market_segment)
    segment_map = entry.get("last_ic_by_segment")
    if live_ready and segment and isinstance(segment_map, dict):
        segment_ic = _coerce_ic_value(segment_map.get(segment))
        if segment_ic is not None:
            return segment_ic, f"last_ic_by_segment.{segment}"

    if live_ready:
        for key in ("rolling_ic", "ic_4w_avg", "weekly_ic"):
            value = entry.get(key)
            if key == "weekly_ic":
                history = value or []
                value = history[-1] if history else None
            ic_value = _coerce_ic_value(value)
            if ic_value is not None:
                return ic_value, key
    evidence = entry.get("last_artifact_evidence")
    if not live_ready and isinstance(evidence, dict):
        artifact_ic = _coerce_ic_value(evidence.get("oos_ic") or evidence.get("after_oos_ic"))
        if artifact_ic is not None:
            return artifact_ic, "last_artifact_evidence.oos_ic"
    return None, "ic_semantic_mismatch" if not semantic_ready else "missing"


def _coerce_sample_count(value: Any) -> int | None:
    try:
        if value is not None:
            return max(0, int(float(value)))
    except (TypeError, ValueError):
        return None
    return None


def _entry_ic_sample_count(entry: dict, source: str) -> int:
    if source.startswith("last_ic_by_segment."):
        segment = source.split(".", 1)[1]
        segment_map = entry.get("last_ic_by_segment")
        segment_value = segment_map.get(segment) if isinstance(segment_map, dict) else None
        if isinstance(segment_value, dict):
            for key in ("n_samples", "sample_count", "samples", "coverage"):
                count = _coerce_sample_count(segment_value.get(key))
                if count is not None:
                    return count
    if source == "last_artifact_evidence.oos_ic":
        evidence = entry.get("last_artifact_evidence")
        if isinstance(evidence, dict):
            for key in ("oos_samples", "validation_sample_count", "matched_rows", "sample_count"):
                count = _coerce_sample_count(evidence.get(key))
                if count is not None:
                    return count
            row_alignment = evidence.get("row_alignment")
            if isinstance(row_alignment, dict):
                count = _coerce_sample_count(row_alignment.get("matched_rows"))
                if count is not None:
                    return count
    for key in ("last_ic_sample_count", "active_ic_samples", "ic_sample_count", "sample_count", "coverage_samples"):
        count = _coerce_sample_count(entry.get(key))
        if count is not None:
            return count
    history = entry.get("weekly_ic") or []
    if source == "weekly_ic" and isinstance(history, list):
        return len(history)
    return 0






def _validation_multiplier(entry: dict) -> tuple[float, str, str]:
    evidence = (
        entry.get("model_cpcv")
        or entry.get("validation_packet")
        or entry.get("promotion_gate")
        or entry.get("validation")
        or {}
    )
    if not isinstance(evidence, dict) or not evidence:
        return 1.0, "MISSING", "no_model_validation_evidence"
    decision = str(
        evidence.get("decision")
        or evidence.get("go_live_verdict")
        or evidence.get("status")
        or ""
    ).strip().upper()
    try:
        pbo_fail = evidence.get("pbo") is not None and float(evidence.get("pbo")) >= 0.50
    except (TypeError, ValueError):
        pbo_fail = False
    if decision == "FAIL" or pbo_fail:
        return 0.0, "FAIL", "cpcv_pbo_failed"
    if decision in {"WARN", "WARNING"}:
        return 0.5, "WARN", "validation_warning"
    if decision == "PASS":
        return 1.0, "PASS", "validation_pass"
    return 1.0, "UNKNOWN", "validation_evidence_unrecognized"






def _resolve_alpha_regime_label(
    raw_regime: Any,
    regime_meta: dict | None,
    adaptive_params: dict | None,
) -> str:
    """Resolve alpha-framework regime from the canonical pre-pipeline contract."""
    candidates: list[Any] = [raw_regime]
    if isinstance(regime_meta, dict):
        candidates.extend([
            regime_meta.get("regime"),
            regime_meta.get("current_regime"),
            regime_meta.get("dominant_regime"),
        ])
    if isinstance(adaptive_params, dict):
        provenance = adaptive_params.get("provenance")
        components = adaptive_params.get("threshold_components")
        inputs = components.get("inputs") if isinstance(components, dict) else None
        if isinstance(provenance, dict):
            candidates.append(provenance.get("regime"))
        if isinstance(inputs, dict):
            candidates.append(inputs.get("regime"))

    for candidate in candidates:
        value = str(candidate or "").strip().lower()
        if value and value not in {"unknown", "none", "null", "n/a"}:
            return value
    return "unknown"


def _resolve_runtime_regime_contract(state: dict[str, Any], *, scope: str) -> dict[str, Any]:
    regime_contract = resolve_market_regime_contract(kv_client)
    regime_label = str(regime_contract.get("alpha_regime") or "unknown")
    if regime_contract.get("missing") or regime_label == "unknown":
        raise RuntimeError(
            f"market_regime_state missing before {scope}; run regime-compute before pipeline"
        )
    from services.hmm_decision_lineage import decision_lineage
    current = decision_lineage(regime_contract, state['run_date'])
    frozen = state.get('pipeline_hmm_contract')
    if frozen is not None:
        if decision_lineage(frozen, state['run_date']) != current:
            raise RuntimeError(f'HMM_CHANGED_AFTER_PIPELINE_PREFLIGHT:{scope}:resume_recommendation_with_new_hmm')
        return frozen
    return regime_contract




def _load_active8_serving_pool() -> tuple[dict[str, str], dict[str, Any]]:
    """Resolve the exact eight champion identities; learned ensemble owns aggregation."""
    try:
        from services.model_serving_resolver import resolve_serving_pool

        pool = resolve_serving_pool(
            sidecar_models=tuple(TIMESFM_L2_SIDECAR_MODELS),
        )
        _require_model_pool_required_contract(pool, "load_active8_serving_pool")
        model_status: dict[str, str] = {}
        for section_name in ("models", "l2_feature_sidecars", "state_overlays"):
            section = pool.get(section_name)
            if not isinstance(section, dict):
                continue
            for name, entry in section.items():
                if isinstance(entry, dict):
                    model_status[str(name)] = _require_model_pool_status(
                        entry, str(name), "load_active8_serving_pool"
                    )
        return model_status, pool
    except Exception as exc:
        raise RuntimeError(f"_load_active8_serving_pool failed: {exc}") from exc

def _attach_ensemble_v2(
    pred: dict,
    artifact: dict[str, Any],
    pool_models: dict[str, dict[str, Any]],
    *, nav_authority=None,
) -> None:
    """Attach only the immutable learned Active-8 ensemble; no legacy policy fallback."""
    if nav_authority is None:
        attach_ensemble_v2(pred, artifact, pool_models)
    else:
        attach_ensemble_v2(pred, artifact, pool_models, nav_authority=nav_authority)

@artifact_reads
async def node_compute_personas(state: PipelineStateV2) -> dict:
    """Same calculator for formal/candidate slates; persist only formal rows."""
    _assert_pipeline_canonical_window(state)
    logger.info("[Pipeline V2] node_compute_personas")
    from services.pipeline_persona_context import capture_persona_context, compute_payload_personas
    from services.paired_nav_collection import shadow_failure
    run_date = state["run_date"]
    payloads = state.get("payloads") or []
    prepared, extra_payloads, atomic_failure = None, [], None
    if 'paired_nav_atomic_ml' in state:
        try:
            from services.paired_nav_atomic_personas import atomic_persona_slates
            prepared = atomic_persona_slates(state)
            from services.pipeline_slate_artifacts import load_fields
            extra_payloads = (p for reference in prepared['slates'].values()
                              for p in load_fields(reference, ('symbol', 'chips'), state.get('pipeline_slate_scope')))
        except Exception as exc:
            atomic_failure = shadow_failure('atomic_persona_inputs', exc)
    context = capture_persona_context(run_date=run_date, formal_payloads=payloads,
        extra_payloads=extra_payloads, query=MARKET_D1_CLIENT.query,
        saved=state.get('pipeline_persona_context'),
        read_holiday=lambda key: kv_client.get(key, strict=True))
    opinions, computation = compute_payload_personas(payloads=payloads, run_date=run_date, context=context,
        allow_unavailable_sentiment=True)
    if computation['errors']:
        logger.warning('[Pipeline V2] persona evidence incomplete for %s', sorted(computation['errors']))
    # No candidate can write its opinion into the formal persona table.
    # The table is evidence only: a failed write stays non-fatal, but is reported.
    write_status = {'status': 'written', 'rows': 0, 'expected_rows': len(opinions)}
    advisory = []
    try:
        written = write_persona_opinions(client_for_domain(D1DataDomain.LEARNING), opinions)
        write_status['rows'] = written
        logger.info(f"[Pipeline V2] persona opinions written: {written}/{len(opinions)}")
    except Exception as e:
        logger.warning(f"[Pipeline V2] persona D1 write failed (non-fatal): {e}")
        write_status.update(status='failed', error_type=type(e).__name__)
        advisory.append(f'persona_opinions: d1_write_failed:{type(e).__name__}')

    result = {'persona_opinions': computation['opinions'], 'persona_computation': computation,
              'pipeline_persona_context': context, 'persona_opinions_write': write_status}
    if advisory:
        result['errors'] = advisory
    if prepared is not None:
        from services.paired_nav_atomic_personas import compute_atomic_personas
        result['paired_nav_atomic_personas'] = compute_atomic_personas(
            prepared=prepared, run_date=run_date, context=context)
    elif atomic_failure is not None:
        result['paired_nav_atomic_personas'] = atomic_failure
    return result


async def node_compute_sector_flow(state: PipelineStateV2) -> dict:
    """
    Close sector_flow(D) if the evening chain did not already do so before the
    screener. The L4 sector expert still reads only a prior completed
    generation, so this node cannot alter the current ML slate.

    Runs sync work in a thread to avoid blocking the event loop (d1_client is sync).
    """
    _assert_pipeline_canonical_window(state)
    logger.info("[Pipeline V2] node_compute_sector_flow")
    run_date = state["run_date"]
    last_error: Exception | None = None
    for attempt in range(1, 4):
        try:
            summary = await asyncio.to_thread(ensure_sector_flow_daily_closure, run_date)
            gc.collect()
            return {"sector_flow_summary": summary}
        except Exception as exc:
            last_error = exc
            logger.warning(
                "[Pipeline V2] sector_flow attempt %s/3 failed: %s",
                attempt,
                exc,
            )
            if attempt < 3:
                await asyncio.sleep(2 ** attempt)
    raise RuntimeError(f"sector_flow_daily_closure_failed:{last_error}") from last_error


async def node_compute_pit_residual_shadow(state: PipelineStateV2) -> dict:
    """Persist the prospective PIT residual-momentum snapshot.

    This node is deliberately non-fatal and has no current-session score,
    candidate-set, debate, sizing, or order authority.
    """
    _assert_pipeline_canonical_window(state)
    logger.info("[Pipeline V2] node_compute_pit_residual_shadow")
    try:
        summary = await asyncio.to_thread(run_pit_residual_shadow, state["run_date"])
        gc.collect()
        return {"pit_residual_shadow_summary": summary}
    except Exception as exc:
        logger.warning("[Pipeline V2] PIT residual shadow failed (non-fatal): %s", exc)
        return {
            "pit_residual_shadow_summary": {
                "status": "error",
                "decision_effect": "none",
                "error": str(exc),
            },
            "errors": [f"pit_residual_shadow:{exc}"],
        }


def _build_active8_evidence_only_recommendation_result(
    state: PipelineStateV2,
    screener_recs: list[dict[str, Any]],
    expected_return_serving_preflight: dict[str, Any],
) -> dict[str, Any] | None:
    manifest = _pipeline_frozen_serving_manifest(state)
    if not _active8_evidence_only_from_manifest(manifest):
        return None
    authority = dict(manifest["active8_action_authority"])
    predictions = state.get("predictions") if isinstance(state.get("predictions"), dict) else {}
    symbols = [
        str(row.get("symbol") or "").strip()
        for row in screener_recs
        if str(row.get("symbol") or "").strip()
    ]
    base_contract_blockers: list[str] = []
    for symbol in symbols:
        pred = predictions.get(symbol) if isinstance(predictions.get(symbol), dict) else None
        contract = build_formal_model_input_contract(pred)
        # Evidence-only observation follows the same missingness-aware input
        # contract used by the eventual ensemble: verified cross-sectional
        # models are required, while sequence models may be unavailable when a
        # symbol lacks the immutable history required by its serving artifact.
        # Requiring all eight here contradicts that contract and turns a legal
        # optional mask into a pipeline-wide failure.
        base_complete = bool(contract.get("complete"))
        if pred is None or not base_complete:
            base_contract_blockers.append(symbol)
            continue
        evidence = {
            "schema_version": "active8-base-observation-evidence-v1",
            "selection_role": "evidence_only_no_action",
            "formal_base_model_contract_passed": True,
            "formal_model_contract_passed": False,
            "ensemble_v2_available": False,
            "available_active_models": contract.get("available_models") or [],
            "missing_active_models": contract.get("missing_models") or [],
            "model_availability": contract.get("model_availability") or {},
            "formal_model_contract_blockers": ["active8_ensemble_pointer_missing"],
            "active8_action_authority": authority,
        }
        pred["core_family_evidence"] = evidence
        pred["core_family_vote"] = evidence
    if base_contract_blockers:
        raise RuntimeError(
            "active8_evidence_only_base_model_closure_failed:"
            + ",".join(base_contract_blockers[:20])
        )
    diagnostics = {
        symbol: {
            "filtered_signal": "NO_SIGNAL",
            "filtered_signal_source": "active8_evidence_only_no_promoted_ensemble",
            "filtered_confidence": 0.0,
            "sparse_decision_coverage": False,
            "decision_pool_reason": "active8_ensemble_action_authority_unavailable",
            "decision_expected_return_owner": "risk_abstention",
            "production_effect": False,
        }
        for symbol in symbols
    }
    serving_preflight = {
        **expected_return_serving_preflight,
        "selection_signal_owner": "active8_base_evidence_only",
        "action_gate": "active8_ensemble_unavailable_no_action",
        "active8_action_authority": authority,
    }
    return {
        "final_recommendations": [],
        "layer2_recommendation_symbols": symbols,
        "layer3_formal_gate_target_size": len(symbols),
        "sell_filtered_symbols": symbols,
        "sell_filtered_diagnostics": diagnostics,
        "expected_return_serving_preflight": serving_preflight,
        "expected_return_owner_coverage": {
            "schema_version": "expected-return-owner-coverage-v1",
            "seed_rows": len(symbols),
            "covered_rows": len(symbols),
            "owner_counts": {"risk_abstention": len(symbols)},
            "unresolved_symbols": [],
            "valid_owner_or_explicit_abstention_required": True,
            "expected_return_serving_preflight": serving_preflight,
        },
        "pit_sector_alpha_coverage": {
            "schema_version": "pit-sector-alpha-runtime-coverage-v1",
            "signal_date": state.get("run_date"),
            "candidate_rows": len(symbols),
            "available_rows": 0,
            "coverage": 0.0,
            "load_error": None,
            "application_scope": "not_evaluated_without_active8_action_authority",
            "candidate_set_mutation_allowed": False,
        },
        "active8_action_authority": authority,
    }


def _require_frozen_allocation_context(collection: dict | None) -> str:
    """L4 plan publication must have its immutable NAV parent before D1 writes."""
    if isinstance(collection, dict) and collection.get('status') == 'allocation_context_frozen':
        snapshot_id = collection.get('snapshot_id')
        if isinstance(snapshot_id, str) and re.fullmatch(r'[0-9a-f]{64}', snapshot_id):
            return snapshot_id
    stage = collection.get('stage') if isinstance(collection, dict) else None
    reason = collection.get('reason') if isinstance(collection, dict) else None
    if not isinstance(stage, str) or not re.fullmatch(r'[a-z0-9_]+', stage):
        stage = 'unknown'
    if not isinstance(reason, str) or not re.fullmatch(r'(?:paired_nav_|native_|paired_native_)[a-z0-9_]+', reason):
        reason = 'paired_nav_source_or_capture_failed'
    raise RuntimeError(f'paired_nav_allocation_context_unavailable:{stage}:{reason}')


from services.paired_nav_journal import reuse_published_allocation


def _load_runtime_fusion_market_context_pit(run_date: str) -> dict[str, Any]:
    """Load point-in-time D1 market context once per recommend run without failing premarket."""
    from services.fusion_market_context import (
        load_pit_market_contexts,
        serialize_pit_market_contexts,
    )
    try:
        contexts = load_pit_market_contexts(
            MARKET_D1_CLIENT.query,
            [run_date],
            core_query_fn=CORE_D1_CLIENT.query,
        )
        return serialize_pit_market_contexts(contexts)
    except Exception as exc:  # noqa: BLE001 - premarket recommendation must never fail on fusion context load.
        logger.warning(
            "[Pipeline V2] fusion_market_context_pit D1 load failed run_date=%s error=%s: %s",
            run_date,
            type(exc).__name__,
            exc,
        )
        return {
            "status": "load_failed",
            "signal_date": str(run_date)[:10],
            "error": f"{type(exc).__name__}:{exc}"[:200],
        }


def _attach_fusion_market_context_pit(
    payloads: list[dict[str, Any]],
    pit_context: dict[str, Any],
) -> list[dict[str, Any]]:
    attached: list[dict[str, Any]] = []
    for payload in payloads or []:
        if not isinstance(payload, dict):
            attached.append(payload)
            continue
        row = dict(payload)
        raw_env = row.get("market_env")
        env = dict(raw_env) if isinstance(raw_env, dict) else {}
        env["fusion_market_context_pit"] = pit_context
        row["market_env"] = env
        attached.append(row)
    return attached


@artifact_reads
@reuse_published_allocation
async def node_recommend(state: PipelineStateV2) -> dict:
    """
    Preserve ML advice, compute Score V2, then let L4 own sparse allocation.
    """
    if state.get('premarket_execution_scope') == 'postclose':
        raise ValueError('postclose_formal_allocation_forbidden')
    logger.info("[Pipeline V2] node_recommend")
    from services.premarket_pipeline import recommend_progress
    # Reads only until a seal may start; the premarket runner may then retry a
    # transient D1 read failure. Mark 'seal' before every allocation-context write.
    recommend_progress('pre_seal')

    # Phase 2: persona weight is KV-controllable for safe rollout
    #   ml:persona_score_weight ??float, default 1.0, 0 = disabled, 0.5 = shadow
    try:
        persona_weight = float(
            kv_client.get_json("ml:persona_score_weight", default=1.0) or 1.0
        )
    except Exception:
        persona_weight = 1.0
    persona_weight = max(0.0, min(2.0, persona_weight))  # clamp [0, 2] safety bound
    regime_contract = _resolve_runtime_regime_contract(state, scope="recommendation")
    regime_label = str(regime_contract.get("alpha_regime") or "unknown")
    regime_surface = regime_contract.get("regime_surface") if isinstance(regime_contract.get("regime_surface"), dict) else {}
    from services.hmm_decision_lineage import decision_lineage
    hmm_lineage = decision_lineage(regime_contract, state['run_date'])

    from services.trading_config_loader import load_merged_trading_config_with_contract
    cfg_result = load_merged_trading_config_with_contract()
    _require_trading_config_contract(cfg_result, "recommend")
    trading_cfg = cfg_result.config
    from services.paper_strategy_mode import single_b_policy
    single_b = single_b_policy(trading_cfg,signal_date=state['run_date'])
    from services.alpha_framework import raw_alpha_framework
    alpha_policy = raw_alpha_framework(trading_cfg)       # the Worker's alphaFramework ?? alpha_framework
    if trading_cfg.get('l4Distribution') is not None:
        alpha_policy = dict(alpha_policy or {})
        alpha_policy['l4Distribution'] = trading_cfg['l4Distribution']
    if trading_cfg.get('l4Distribution') is not None:
        from services.l4_distribution import validate_bundle
        from services.paired_nav_collection import baseline_model_identity
        validate_bundle(trading_cfg['l4Distribution']['artifact'],
            l3_identity=baseline_model_identity(_pipeline_frozen_serving_manifest(state)),signal_date=state['run_date'])
        l4_serving_preflight = {'ready':True,'owner':'l4_distribution'}
        fusion_serving_preflight = {'ready':False,'status':'disabled_by_design'}
        l4_ready, fusion_ready, serving_owner = True, False, 'l4_distribution'
    else:
        l4_alpha_ev_policy = (
            trading_cfg.get("l4AlphaEv")
            or trading_cfg.get("l4_alpha_ev")
            or trading_cfg.get("alphaEvResolver")
            or (trading_cfg.get("ensemble_v2", {}) or {}).get("l4AlphaEv")
            or (trading_cfg.get("ensemble_v2", {}) or {}).get("l4_alpha_ev")
        )
        if isinstance(l4_alpha_ev_policy, dict):
            alpha_policy = dict(alpha_policy) if isinstance(alpha_policy, dict) else {}
            alpha_policy.setdefault("l4_alpha_ev", l4_alpha_ev_policy)
        l4_serving_preflight = assess_l4_policy_cutover(alpha_policy)
        if l4_serving_preflight.get("ready") is not True:
            logger.error(
                "[Pipeline V2] configured L4 artifact is not serving-compatible; "
                "expected-return allocation will fail closed while evidence continues: %s",
                l4_serving_preflight,
            )
        allocator_ev_fusion_policy = (
            trading_cfg.get("allocatorEvFusion")
            or trading_cfg.get("allocator_ev_fusion")
            or (trading_cfg.get("ensemble_v2", {}) or {}).get("allocatorEvFusion")
            or (trading_cfg.get("ensemble_v2", {}) or {}).get("allocator_ev_fusion")
        )
        if isinstance(allocator_ev_fusion_policy, dict):
            allocator_ev_fusion_policy = dict(allocator_ev_fusion_policy)
            allocator_ev_fusion_policy["runtime_forward_guard"] = await asyncio.to_thread(
                load_allocator_ev_fusion_forward_guard,
                allocator_ev_fusion_policy,
            )
            alpha_policy = dict(alpha_policy) if isinstance(alpha_policy, dict) else {}
            alpha_policy.setdefault("allocatorEvFusion", allocator_ev_fusion_policy)
            alpha_policy.setdefault("allocator_ev_fusion", allocator_ev_fusion_policy)
        fusion_serving_preflight = assess_allocator_ev_fusion_policy(alpha_policy)
        l4_ready = l4_serving_preflight.get("ready") is True
        fusion_ready = l4_ready and fusion_serving_preflight.get("ready") is True
        serving_owner = (
            "allocator_ev_fusion"
            if fusion_ready
            else "l4_alpha_ev"
            if l4_ready
            else None
        )
    decision_owners = resolve_decision_owner_contract(serving_owner)
    expected_return_serving_preflight = {
        "schema_version": "expected-return-serving-preflight-v1",
        **decision_owners,
        "overlay_status": "applied" if fusion_ready else "abstained" if l4_ready else "unavailable",
        "artifacts": {
            "l4_alpha_ev": l4_serving_preflight,
            "allocator_ev_fusion": fusion_serving_preflight,
        },
    }
    screener_recs = state["screener_recs"]
    if not screener_recs:
        raise RuntimeError(
            "screener_recs_missing: daily pipeline requires full-market screener "
            "seeds before ML/recommendation; refusing watchlist fallback"
        )
    evidence_only_result = _build_active8_evidence_only_recommendation_result(
        state,
        screener_recs,
        expected_return_serving_preflight,
    )
    if evidence_only_result is not None:
        from services.paired_nav_journal import freeze_snapshot
        from services.paired_nav_collection import shadow_failure
        recommend_progress('seal')
        try:
            seal = await asyncio.to_thread(freeze_snapshot,
                signal_date=state["run_date"],
                source_run_id=str(state.get("producer_run_id") or f"daily:{state['run_date']}"),
                snapshot_kind="allocation_context", query=LEARNING_D1_CLIENT.query,
                writer=LEARNING_D1_CLIENT.batch_execute,
                paper_query=PAPER_D1_CLIENT.query,
                paper_writer=PAPER_D1_CLIENT.batch_execute,
                content={"status": "not_applicable_no_formal_ml_ensemble",
                         "serving_preflight": expected_return_serving_preflight,
                         "trading_config": trading_cfg,
                         "candidate_symbols": sorted(str(row["symbol"]) for row in screener_recs),
                         "production_effect": False, "promotion_allowed": False,
                         "nav_maturity_credit": 0},
            )
            evidence_only_result["paired_nav_collection"] = {
                "status": "not_applicable_no_formal_ml_ensemble",
                "snapshot_id": seal["snapshot_id"], "nav_maturity_credit": 0,
            }
        except Exception as exc:
            evidence_only_result["paired_nav_collection"] = shadow_failure('abstention_context_seal', exc)
        logger.warning(
            "[Pipeline V2] Active-8 evidence-only lane closed %s seeds with zero actionable recommendations",
            len(screener_recs),
        )
        return evidence_only_result

    decision_cutoff = str(state.get("decision_universe_frozen_at") or "").strip()
    from services.recommendation_source_context import capture_recommendation_sources
    from services.paired_nav_collection import shadow_failure
    atomic_prepared, atomic_recommendation, candidate_recs = None, None, {}
    if state.get('paired_nav_atomic_inputs') and state['paired_nav_atomic_inputs'].get('status') != 'awaiting_paired_l3_l4_release':
        try:
            from services.paired_nav_atomic_recommendation import prepare_atomic_recommendations
            atomic_prepared = prepare_atomic_recommendations(state)
            candidate_recs = {k: d['screener_recs'] for k, d in atomic_prepared['definitions'].items() if d['status'] == 'ready'}
        except Exception as exc:
            atomic_recommendation = shadow_failure('atomic_recommendation_inputs', exc)
    source_phase_started = time.perf_counter()
    recommendation_sources = await asyncio.to_thread(capture_recommendation_sources,
        run_date=state['run_date'], formal_recs=screener_recs, candidate_recs=candidate_recs,
        knowledge_cutoff=decision_cutoff, query=MARKET_D1_CLIENT.query,
        core_query=CORE_D1_CLIENT.query,
        saved=state.get('pipeline_recommendation_source_context'))
    logger.info('[Pipeline V2] recommend_sources seconds=%.3f', time.perf_counter() - source_phase_started)
    sector_experts = recommendation_sources['formal']['pit_sector_alpha_by_symbol']
    sector_load_error = recommendation_sources['formal']['sector_load_error']
    sector_loaded = sum(
        1
        for expert in sector_experts.values()
        if expert.get("status") == "loaded" and expert.get("point_in_time") is True
    )
    source_dates = sorted({
        str(expert.get("source_date") or "")
        for expert in sector_experts.values()
        if expert.get("status") == "loaded" and expert.get("source_date")
    })
    sector_alpha_coverage = {
        "schema_version": "pit-sector-alpha-runtime-coverage-v1",
        "signal_date": state["run_date"],
        "decision_universe_frozen_at": decision_cutoff or None,
        "candidate_rows": len(screener_recs),
        "available_rows": sector_loaded,
        "coverage": round(sector_loaded / max(1, len(screener_recs)), 8),
        "source_dates": source_dates,
        "load_error": sector_load_error,
        "producer_position": "post_recommendation_for_next_decision_session",
        "application_scope": "late_l4_fusion_feature_only",
        "candidate_set_mutation_allowed": False,
        "same_signal_date_sector_flow_allowed": False,
    }

    fundamental_quality_by_symbol = recommendation_sources['formal']['fundamental_quality_by_symbol']
    saved_fusion_pit = state.get("pipeline_fusion_market_context_pit")
    if isinstance(saved_fusion_pit, dict):
        fusion_market_context_pit = saved_fusion_pit
    else:
        fusion_market_context_pit = await asyncio.to_thread(
            _load_runtime_fusion_market_context_pit,
            state["run_date"],
        )
    recommend_payloads = _attach_fusion_market_context_pit(
        state["payloads"],
        fusion_market_context_pit,
    )

    from services.paired_nav_recommendation_path import run_and_capture_recommendation_path
    from services.paired_nav_l3_candidate import load_candidate_ensembles
    from services.paired_nav_l3_dispatch import capture_candidate_selection
    from services.pipeline_modal_handoff import prediction_source_state
    path_phase_started = time.perf_counter()
    recommendation_result, recommendation_context = run_and_capture_recommendation_path(
        inputs={
            "screener_recs": screener_recs, "predictions": state["predictions"],
            "payloads": recommend_payloads,
            "persona_context": state.get("pipeline_persona_context"),
            "screener_seed_context": state.get("pipeline_screener_seed_context"),
            "recommendation_source_context": recommendation_sources,
            "filter_options": {
                "persona_opinions": state.get("persona_opinions") or {},
                "persona_weight": persona_weight, "regime_label": regime_label,
                "regime_surface": regime_surface, "alpha_policy": alpha_policy,
                "fundamental_quality_by_symbol": fundamental_quality_by_symbol,
                "pit_sector_alpha_by_symbol": sector_experts, "run_date": state["run_date"],
            },
            # TimesFM L2 is retired. The path's default missing-sidecar evidence stays
            # until its l3 source identity changes; it never affects score or order.
            "l2_summary": None,
        },
        filter_rows=filter_and_score_recommendations,
        enrich_core=apply_core_family_evidence,
        candidate_reader=lambda: ({'schema_version':'paired-nav-l3-candidate-selection-v1',
            'signal_date':state['run_date'],'decision_cutoff':decision_cutoff,'base_artifacts':{},
            'candidates':[],'production_effect':False,'status':'disabled_by_single_b_policy'} if single_b else (
            capture_candidate_selection(state=prediction_source_state(state), predictions=state['predictions'])
            if 'paired_nav_l3_dispatch' in state else load_candidate_ensembles(
                manifest=_pipeline_frozen_serving_manifest(state), signal_date=state['run_date'],
                decision_cutoff=decision_cutoff, query=LEARNING_D1_CLIENT.query))),
    )
    logger.info('[Pipeline V2] recommend_path seconds=%.3f', time.perf_counter() - path_phase_started)
    if atomic_prepared is not None:
        try:
            from services.paired_nav_atomic_recommendation import run_atomic_recommendations
            atomic_recommendation = await asyncio.to_thread(run_atomic_recommendations,
                prepared=atomic_prepared, formal_context=recommendation_context, source_context=recommendation_sources)
        except Exception as exc:
            atomic_recommendation = shadow_failure('atomic_recommendation_execution', exc)
    final = recommendation_result["recommendations"]
    sell_count = recommendation_result["sell_count"]
    filter_stage_diagnostics = recommendation_result["filter_stage_diagnostics"]
    layer2_symbols = recommendation_result["layer2_symbols"]
    layer2_count = recommendation_result["layer2_count"]
    logger.info(
        "[Pipeline V2] Layer2 TimesFM evidence attached to %s/%s candidates (no L3 queue shrink)",
        layer2_count,
        len(screener_recs),
    )
    core_family_target_size = recommendation_result["core_family_target_size"]
    active_family_counts = [
        int(((row.get("core_family_evidence") or row.get("core_family_vote") or {}).get("active_family_count") or 0))
        for row in final
    ]
    logger.info(
        "[Pipeline V2] Layer3 core_family_evidence attached to %s/%s candidates "
        "(evidence_count=%s, active_family_counts=%s)",
        len(final),
        len(state["predictions"]),
        core_family_target_size,
        sorted(set(active_family_counts)),
    )
    from services.paired_nav_collection import capture_allocator_return_history
    if trading_cfg.get('l4Distribution') is not None:
        opb_reward_ledger = []
    else:
        # Legacy (rollback) OPB ledger: 180 days of predictions from hot D1 only; its reader in
        # recommendation_service is source-pinned. Past the 120-day retention drain it would lose its
        # oldest days without notice, so stop with an explicit reason instead.
        from services.retention_prediction_reads import require_hot_prediction_lookback
        require_hot_prediction_lookback(datetime.now(timezone.utc).date().isoformat(), 180, 'legacy_opb_reward_ledger')
        opb_reward_ledger = load_online_portfolio_bandit_reward_ledger()
    logger.info(
        "[Pipeline V2] OnlinePortfolioBandit reward ledger loaded arms=%s samples=%s",
        len(opb_reward_ledger),
        sum(int(float(row.get("samples") or 0)) for row in opb_reward_ledger),
    )

    ranking_cfg = trading_cfg.get("ranking", {"enabled": True,
                                              "alpha": 0.40, "beta": 0.40, "gamma": 0.20,
                                              "screenerDenominator": 60.0, "promoteMinConf": 0.60})
    ev2_cfg = trading_cfg.get("ensemble_v2", {}) or {}
    distribution_policy = trading_cfg.get('l4Distribution')
    l4_phase_started = time.perf_counter()
    opb_pre_plan_replay: dict[str, Any] | None = None
    recommend_advisories: list[str] = []
    if distribution_policy is not None:
        from services.l4_distribution_context import prepare_runtime_policy
        from services.l4_opb_arm_replay import refresh_before_plan
        # v3 OPB: price the session that closed on run_date for days already solved, before
        # the plan reads rewards. No snapshot read and no solve here (the nightly replay job
        # owns those), and its own deadline stops it starting days, so nothing is left
        # running in a thread after the plan moves on.
        opb_refresh = await asyncio.to_thread(refresh_before_plan, trading_cfg, state['run_date'])
        opb_pre_plan_replay = dict(opb_refresh) if isinstance(opb_refresh, dict) else {"status": str(opb_refresh)}
        if opb_refresh['status'] not in ('ok', 'skipped'):
            logger.warning("[Pipeline V2] L4 OPB pre-plan replay %s; plan uses booked evidence only: %s",
                           opb_refresh['status'], opb_refresh.get('failed_dates') or opb_refresh.get('reason'))
            recommend_advisories.append(f"opb_pre_plan_replay:{opb_refresh['status']}")
        if opb_refresh.get('rejected_dates'):
            logger.warning("[Pipeline V2] L4 OPB replay rejected (input digest mismatch, terminal): %s",
                           opb_refresh['rejected_dates'])
        alpha_policy = dict(alpha_policy or {})
        alpha_policy['l4Distribution'] = await asyncio.to_thread(prepare_runtime_policy,
            policy=distribution_policy, signal_date=state['run_date'],
            predictions=state['predictions'], manifest=_pipeline_frozen_serving_manifest(state),
            r33_rank_pool=state.get('r33_rank_pool'))
        if state.get('premarket_information'):
            alpha_policy['l4Distribution']['runtime']['premarket_information']=state['premarket_information']
            alpha_policy['l4Distribution']['runtime']['premarket_context_hash']=state['premarket_context']['checksum']
        opb_reward_ledger = alpha_policy['l4Distribution'].pop('_account_rewards')

    held_risk_payloads = None
    canonical_risk_payloads = None
    beta_reference_payload = None
    from services.l4_opb_selection import allocator_return_history_lookback, market_proxy, policy_uses_beta_floor
    risk_lookback = allocator_return_history_lookback(distribution_policy)
    needs_beta_ref = distribution_policy is not None and policy_uses_beta_floor(distribution_policy)
    if distribution_policy is not None and not state.get('pipeline_allocator_history_context'):
        from services.l4_risk_history import load_beta_reference_payload, load_canonical_risk_payloads
        held_risk_payloads = await asyncio.to_thread(_load_held_risk_payloads_or_placeholders,
            holdings=alpha_policy['l4Distribution']['runtime']['account']['holdings'],
            payloads=recommend_payloads, signal_date=state['run_date'], lookback=risk_lookback)
        if needs_beta_ref:
            beta_symbol = market_proxy(distribution_policy)
            try:
                beta_reference_payload = await asyncio.to_thread(load_beta_reference_payload,
                    symbol=beta_symbol, signal_date=state['run_date'], lookback=risk_lookback)
            except _BETA_REF_READ_ERRORS as exc:
                load_error = type(exc).__name__
                logger.warning(
                    '[Pipeline V2] l4_beta_reference_d1_load_failed symbol=%s error=%s',
                    beta_symbol, load_error,
                )
                beta_reference_payload = {
                    'symbol': beta_symbol,
                    'stock_id': None,
                    'prices': [],
                    'source': 'market.stock_prices.adj_close',
                    'as_of_date': state['run_date'],
                    'role': 'beta_reference_not_l3_candidate',
                    'load_error': load_error,
                }
        canonical_kwargs = dict(
            payloads=recommend_payloads, held_payloads=held_risk_payloads,
            signal_date=state['run_date'], lookback=risk_lookback,
            capture_source=state.get('timexer_feature_source'),
        )
        if beta_reference_payload is not None:
            canonical_kwargs['beta_reference_payload'] = beta_reference_payload
        canonical_risk_payloads = await asyncio.to_thread(load_canonical_risk_payloads, **canonical_kwargs)
    allocator_history = capture_allocator_return_history(payloads=recommend_payloads, signal_date=state['run_date'],
        saved=state.get('pipeline_allocator_history_context'), held_payloads=held_risk_payloads,
        canonical_risk_payloads=canonical_risk_payloads, lookback=risk_lookback,
        beta_reference_payload=beta_reference_payload)
    expected_history_schema = 'allocator-return-history-context-v4' if needs_beta_ref else 'allocator-return-history-context-v3'
    if distribution_policy is not None and (allocator_history['schema_version'] != expected_history_schema
            or 'canonical_risk_payloads' not in allocator_history):
        raise ValueError('l4_risk_dated_history_required')
    return_history = allocator_history['return_history']
    l4_held_risk_load = _l4_held_risk_load_status(allocator_history)
    l4_beta_reference: dict[str, Any] | None = None
    if needs_beta_ref:
        l4_beta_reference = _evaluate_l4_beta_reference(
            return_history,
            distribution_policy=distribution_policy,
            beta_reference_payload=allocator_history.get('beta_reference_payload'),
        )
    logger.info('[Pipeline V2] recommend_l4_context seconds=%.3f', time.perf_counter() - l4_phase_started)

    if distribution_policy is not None:
        alpha_policy['l4Distribution']['runtime']['hmm_lineage'] = hmm_lineage
    from services.paired_nav_collection import run_and_capture_allocation
    from services.paired_nav_execution_environment import capture_pipeline_execution_environment
    paired_nav_source_run_id = str(state.get("producer_run_id") or f"daily:{state['run_date']}")
    allocation_phase_started = time.perf_counter()
    recommend_progress('seal')
    # Read the independent risk owner, never infer it from trading:config.
    # Missing risk config is recorded as missing, not filled with current defaults.
    final, paired_nav_collection = await asyncio.to_thread(run_and_capture_allocation,
        recommendations=final,
        ranking_config=ranking_cfg,
        ensemble_v2_cfg=ev2_cfg,
        regime_label=regime_label,
        regime_surface=regime_surface,
        alpha_policy=alpha_policy,
        return_history=return_history,
        opb_reward_ledger=opb_reward_ledger,
        trading_config=trading_cfg,
        risk_config=None,
        risk_config_reader=lambda: kv_client.get_json("trading:risk_config", default=None, strict=True),
        execution_environment_reader=lambda: capture_pipeline_execution_environment(
            signal_date=state["run_date"], source_run_id=paired_nav_source_run_id),
        signal_date=state["run_date"],
        source_run_id=paired_nav_source_run_id,
        model_predictions=state.get('predictions'),
        formal_model_manifest=_pipeline_frozen_serving_manifest(state),
        recommendation_context=recommendation_context,
        allocator_history_context=allocator_history,
        risk_capture_source=state.get("timexer_feature_source"),
        atomic_recommendation_inputs=atomic_prepared,
        atomic_recommendation_result=atomic_recommendation,
        query=LEARNING_D1_CLIENT.query,
        writer=LEARNING_D1_CLIENT.batch_execute,
        paper_query=PAPER_D1_CLIENT.query,
        paper_writer=PAPER_D1_CLIENT.batch_execute,
        run_allocation=apply_sparse_tangent_allocation,
    )
    if (isinstance(paired_nav_collection, dict)
            and (paired_nav_collection.get('learning_projection') or {}).get('status') == 'deferred_to_outbox'):
        recommend_advisories.append(
            f"learning_outbox:allocation_context_projection_deferred:{paired_nav_collection.get('snapshot_id', '')[:12]}"
        )
    logger.info('[Pipeline V2] recommend_allocation_and_seal seconds=%.3f',
        time.perf_counter() - allocation_phase_started)
    if distribution_policy is not None:
        _require_frozen_allocation_context(paired_nav_collection)
    if distribution_policy is not None:
        plans = [row.pop('_l4_portfolio_plan') for row in final if '_l4_portfolio_plan' in row]
        if len(plans) != 1:
            raise RuntimeError('l4_distribution_portfolio_plan_missing')
        # Publish only after all formal recommendation writes are checked.
        l4_pending_plan = plans[0]
    else:
        l4_pending_plan = None

    # Atomic allocations run once, after formal D1 writes, inside
    # node_paired_nav_setup (collect_atomic_allocations). Running them here
    # duplicated that work and decoded the sealed parent inside the L4 phase.
    for row in final:
        allocation = row.get("alpha_allocation")
        if isinstance(allocation, dict):
            allocation['hmm_lineage'] = hmm_lineage
        symbol = row.get("symbol")
        if symbol in state["predictions"]:
            if allocation:
                state["predictions"][symbol]["alpha_allocation"] = allocation

    # Track which symbols were filtered out (for D1 delete in write_d1)
    final_syms = {r["symbol"] for r in final}
    filtered_syms = [r["symbol"] for r in screener_recs if r["symbol"] not in final_syms]
    filtered_diagnostics: dict[str, dict[str, Any]] = dict(filter_stage_diagnostics or {})
    for rec in screener_recs:
        symbol = str(rec.get("symbol") or "").strip()
        if not symbol or symbol not in filtered_syms or symbol in filtered_diagnostics:
            continue
        prediction = state["predictions"].get(symbol) if isinstance(state.get("predictions"), dict) else None
        ev2 = prediction.get("ensemble_v2") if isinstance(prediction, dict) and isinstance(prediction.get("ensemble_v2"), dict) else {}
        filtered_diagnostics[symbol] = {
            "filtered_signal": (
                ev2.get("signal")
                or (prediction or {}).get("signal")
                or rec.get("signal")
            ),
            "filtered_signal_source": (
                ev2.get("signal_source")
                or (prediction or {}).get("signal_source")
                or rec.get("signal_source")
            ),
            "filtered_confidence": (
                ev2.get("confidence")
                or (prediction or {}).get("confidence")
                or rec.get("confidence")
            ),
            "sparse_decision_coverage": False,
            "decision_pool_reason": "ml_filter_preserved_non_buy",
            "decision_expected_return_owner": "risk_abstention",
        }

    for symbol in filtered_syms:
        diagnostic = filtered_diagnostics.setdefault(symbol, {})
        diagnostic["decision_expected_return_owner"] = "risk_abstention"

    allowed_owners = {
        "l4_distribution",
        "l4_alpha_ev",
        "allocator_ev_fusion",
        "risk_abstention",
    }
    owner_counts: dict[str, int] = {}
    unresolved_symbols: list[str] = []
    for row in final:
        allocation = row.get("alpha_allocation") if isinstance(row.get("alpha_allocation"), dict) else {}
        owner = str(allocation.get("expected_return_owner") or "").strip()
        if owner not in allowed_owners:
            unresolved_symbols.append(str(row.get("symbol") or ""))
            continue
        owner_counts[owner] = owner_counts.get(owner, 0) + 1
    for symbol in filtered_syms:
        owner = str(
            (filtered_diagnostics.get(symbol) or {}).get("decision_expected_return_owner")
            or ""
        ).strip()
        if owner not in allowed_owners:
            unresolved_symbols.append(symbol)
            continue
        owner_counts[owner] = owner_counts.get(owner, 0) + 1
    owner_coverage = {
        "schema_version": "expected-return-owner-coverage-v1",
        "seed_rows": len(screener_recs),
        "covered_rows": sum(owner_counts.values()),
        "owner_counts": owner_counts,
        "unresolved_symbols": unresolved_symbols,
        "valid_owner_or_explicit_abstention_required": True,
        "expected_return_serving_preflight": expected_return_serving_preflight,
    }
    if unresolved_symbols or owner_coverage["covered_rows"] != len(screener_recs):
        raise RuntimeError(
            "expected_return_owner_coverage_incomplete: "
            f"covered={owner_coverage['covered_rows']} seeds={len(screener_recs)} "
            f"unresolved={unresolved_symbols[:20]}"
        )

    logger.info(
        "[Pipeline V2] Recommend done: %s kept, %s unavailable predictions, owner_coverage=%s",
        len(final),
        sell_count,
        owner_coverage,
    )
    node_output = {
        "final_recommendations": final,
        "pipeline_hmm_contract": regime_contract,
        "layer2_recommendation_symbols": layer2_symbols,
        "layer3_formal_gate_target_size": core_family_target_size,
        "sell_filtered_symbols": filtered_syms,
        "sell_filtered_diagnostics": filtered_diagnostics,
        "expected_return_serving_preflight": expected_return_serving_preflight,
        "expected_return_owner_coverage": owner_coverage,
        "pit_sector_alpha_coverage": sector_alpha_coverage,
        "paired_nav_collection": paired_nav_collection,
        "pipeline_recommendation_source_context": recommendation_sources,
        "paired_nav_atomic_recommendation": atomic_recommendation,
        "pipeline_allocator_history_context": allocator_history,
        "pipeline_fusion_market_context_pit": fusion_market_context_pit,
        "l4_pending_plan": l4_pending_plan,
        **({"l4_held_risk_load": l4_held_risk_load} if l4_held_risk_load is not None else {}),
        **({"opb_pre_plan_replay": opb_pre_plan_replay} if opb_pre_plan_replay is not None else {}),
        **({"errors": recommend_advisories} if recommend_advisories else {}),
    }
    if l4_beta_reference is not None:
        node_output["l4_beta_reference"] = l4_beta_reference
    return node_output


async def node_paired_nav_setup(state: PipelineStateV2) -> dict:
    """After formal D1 writes, before terminal closure; never an advisory error."""
    _assert_pipeline_canonical_window(state)
    from services.paired_nav_pipeline import complete_pipeline_shadow
    collection = await asyncio.to_thread(complete_pipeline_shadow,
        state.get('paired_nav_collection'), query=LEARNING_D1_CLIENT.query,
        writer=LEARNING_D1_CLIENT.batch_execute, enforce_execution_window=True)
    from services.paper_strategy_mode import STATUS
    if collection.get('status') == STATUS:
        return {'paired_nav_collection': collection}
    if 'paired_nav_atomic_inputs' in state:
        from services.paired_nav_atomic_inputs import daily_setup_status
        collection = {**collection, 'atomic_daily': daily_setup_status({**state, 'paired_nav_collection': collection})}
    # Terminal derives NAV errors from this latest state, so a successful retry
    # can resolve its own failure without clearing unrelated pipeline errors.
    return {'paired_nav_collection': collection}


async def node_llm_reasons(state: PipelineStateV2) -> dict:
    """
    Preserve template reasons and optional advisory-only trade-plan shadow.
    """
    logger.info("[Pipeline V2] node_llm_reasons")
    candidates = state["final_recommendations"]
    if not candidates:
        return {"llm_reasons": {}, "breeze2_reason_shadow": {}}

    canonical_candidate_payloads = build_canonical_candidate_payloads(candidates)

    try:
        reasons = {}  # Recommendation templates remain the primary reason source.
        breeze2_shadow = {}
        if _breeze2_reason_shadow_enabled():
            provider = _breeze2_reason_shadow_provider()
            if provider == "modal_generation":
                try:
                    timeout_s = _breeze2_reason_generation_timeout_seconds()
                    breeze2_shadow = await asyncio.wait_for(
                        build_breeze2_generation_shadow_for_canonical_payloads(
                            canonical_candidate_payloads,
                            run_date=state.get("run_date"),
                        ),
                        timeout=timeout_s,
                    )
                except TimeoutError:
                    logger.warning(
                        "[Pipeline V2] Breeze2 modal generation timed out after %.1fs; fallback to context shadow",
                        _breeze2_reason_generation_timeout_seconds(),
                    )
                    breeze2_shadow = build_breeze2_reason_shadow_for_canonical_payloads(canonical_candidate_payloads)
                except Exception as shadow_error:  # noqa: BLE001 - shadow provider must not block D1 writes.
                    logger.warning("[Pipeline V2] Breeze2 modal generation failed; fallback to context shadow: %s", shadow_error)
                    breeze2_shadow = build_breeze2_reason_shadow_for_canonical_payloads(canonical_candidate_payloads)
            else:
                try:
                    breeze2_shadow = build_breeze2_reason_shadow_for_canonical_payloads(canonical_candidate_payloads)
                except Exception as shadow_error:  # noqa: BLE001 - shadow provider must not block D1 writes.
                    logger.warning("[Pipeline V2] Breeze2 context shadow skipped: %s", shadow_error)
        if breeze2_shadow:
            logger.info("[Pipeline V2] Breeze2 reason shadow generated: %s", breeze2_reason_shadow_metrics(breeze2_shadow))
        return {"llm_reasons": reasons, "breeze2_reason_shadow": breeze2_shadow}
    except Exception as e:
        logger.error(f"[Pipeline V2] LLM reasons failed: {e}")
        return {"llm_reasons": {}, "errors": [f"llm_reasons: {e}"]}


async def node_write_d1(state: PipelineStateV2) -> dict:
    """
    Write predictions + update recommendations + delete SELL-filtered + re-rank.
    Predictions and recommendation projections use separate checked writes.
    NAV execution is reported only after exact prediction readback.
    """
    if state.get('premarket_execution_scope')=='postclose':
        raise ValueError('postclose_formal_publication_forbidden')
    if state.get('l4_pending_plan') is not None:
        _require_frozen_allocation_context(state.get('paired_nav_collection'))
        contract = _resolve_runtime_regime_contract(state, scope='publication')
        from services.hmm_decision_lineage import decision_lineage
        if state['l4_pending_plan'].get('hmm_lineage') != decision_lineage(contract, state['run_date']):
            raise ValueError('HMM_PLAN_PUBLICATION_LINEAGE_CHANGED')
    _assert_pipeline_canonical_window(state)
    logger.info("[Pipeline V2] node_write_d1")
    run_date = state["run_date"]

    # 1. Predictions
    stock_id_map = {s["symbol"]: s["id"] for s in state["active_stocks"]}
    prediction_seed_symbols = {
        str(row.get('symbol') or '').strip() for row in (state.get('screener_recs') or [])
        if str(row.get('symbol') or '').strip()
    }
    successful_prediction_symbols = {
        str(symbol) for symbol, prediction in (state.get('predictions') or {}).items()
        if isinstance(prediction, dict) and not prediction.get('error')
    }
    # R33 (spec §3.2, R33-NEW-03): a seed name the attested rank pool records as unscored
    # is a per-name gap (non-buy downstream, prediction_missing in the pool and the L3
    # audit), and a holding added for inference is expected outside the seed. Anything
    # else still fails the closure.
    r33_unscored, r33_held_outside_seed = set(), set()
    if state.get('r33_rank_pool') is not None:
        from services.r33_rank_pool import validate_rank_pool
        r33_pool = validate_rank_pool(state['r33_rank_pool'], state.get('predictions') or {})
        r33_unscored = set(r33_pool['coverage']['unscored'])
        r33_held_outside_seed = {r['symbol'] for r in r33_pool['rows'] if r['held']} - prediction_seed_symbols
    r33_tolerated_missing = sorted((prediction_seed_symbols - successful_prediction_symbols) & r33_unscored)
    missing_prediction_symbols = sorted(prediction_seed_symbols - successful_prediction_symbols - r33_unscored)
    unexpected_prediction_symbols = sorted(set(state.get('predictions') or {}) - prediction_seed_symbols
                                           - r33_held_outside_seed)
    unmapped_seed_symbols = sorted(prediction_seed_symbols - set(stock_id_map))
    foreign_stock_symbols = sorted(set(stock_id_map) - prediction_seed_symbols - r33_held_outside_seed)
    prediction_symbol_closure_passed = bool(prediction_seed_symbols) and not any((
        missing_prediction_symbols, unexpected_prediction_symbols, unmapped_seed_symbols, foreign_stock_symbols))
    if not prediction_symbol_closure_passed:
        # Check the original full seed identity before prune/write/recommendation
        # mutations. Do not intersect away unexpected outputs or silently drop
        # missing rows. L2-only/research eligibility is a separate later scope.
        raise RuntimeError('prediction_universe_closure_failed:' + json.dumps({
            'missing': missing_prediction_symbols[:20], 'unexpected': unexpected_prediction_symbols[:20],
            'unmapped_seed': unmapped_seed_symbols[:20], 'foreign_stock_map': foreign_stock_symbols[:20],
            'seed_count': len(prediction_seed_symbols), 'successful_count': len(successful_prediction_symbols)},
            sort_keys=True))
    nav_observations = []
    learning_write_statuses: list[dict[str, Any]] = []
    write_d1_advisories: list[str] = []
    from services.active8_nav_execution import pending_execution_receipt
    expected_nav_execution = pending_execution_receipt(state['predictions'])
    nav_context = ((state.get('pipeline_modal_serving_context') or {}).get('serving_manifest') or {}).get('active8_nav_inference')
    if (nav_context is not None or state.get('nav_inference_receipt') is not None) and expected_nav_execution is None:
        raise ValueError('active8_nav_execution_state_missing')
    if expected_nav_execution is not None:
        if expected_nav_execution != state.get('nav_inference_receipt'):
            raise ValueError('active8_nav_execution_state_mismatch')
    producer_run_id = str(state.get("producer_run_id") or f"daily:{run_date}")
    probability_table = await asyncio.to_thread(_load_r33_probability_table, state)
    serving_results: list[dict[str, Any]] = []
    # Wei AQ-1 Option A': write_predictions_to_d1 writes authoritative serving ensemble rows to
    # Paper D1 FIRST (fail-closed, readback + active8_nav_execution timing gate), then persists
    # Learning D1 evidence projection (prune + insert together; defer to GCS outbox on failure).
    predictions_written = write_predictions_to_d1(
        state['predictions'],
        stock_id_map,
        run_date,
        probability_table=probability_table,
        paper_query=PAPER_D1_CLIENT.query,
        paper_writer=PAPER_D1_CLIENT.batch_execute,
        execution_sink=nav_observations.append if expected_nav_execution is not None else None,
        serving_result_sink=serving_results.append,
        allow_outbox_defer=True,
        producer_run_id=producer_run_id,
        prune_stock_ids=list(stock_id_map.values()),
        write_status_sink=learning_write_statuses.append,
    )
    if expected_nav_execution is not None:
        if (
            len(nav_observations) != 1
            or nav_observations[0].get('readback_verified') is not True
            or nav_observations[0].get('observation_scope') != 'paper_serving_authority'
        ):
            raise ValueError('active8_nav_execution_readback_missing')
    serving_predictions_result = serving_results[0] if serving_results else None
    predictions_write_status = learning_write_statuses[0] if learning_write_statuses else {
        "status": "written",
        "predictions_persistence": "learning",
        "learning_execution_readback": "not_applicable",
        "learning_nav_observation": None,
        "stale_predictions_deleted": 0,
    }
    stale_predictions_deleted = int(predictions_write_status.get("stale_predictions_deleted") or 0)
    predictions_persistence = str(predictions_write_status.get("predictions_persistence") or "learning")
    if predictions_persistence == "outbox":
        err_info = predictions_write_status.get("error") or {}
        write_d1_advisories.append(
            f"learning_outbox:predictions_deferred:{err_info.get('error_type', 'unknown')}"
        )
    layer3_audit_rows = write_layer3_formal_gate_audit(
        predictions=state["predictions"],
        recommendations=state.get("final_recommendations") or [],
        layer2_symbols=[
            str(row.get("symbol") or "")
            for row in (state.get("screener_recs") or [])
            if str(row.get("symbol") or "").strip()
        ],
        run_date=run_date,
        screener_run_id=state.get("screener_run_id"),
        target_size=state.get("layer3_formal_gate_target_size"),
    )

    # 2. Merge LLM reasons into recommendations (overwrite template)
    final = state["final_recommendations"]
    merge_llm_reasons_into_recommendations(final, state.get("llm_reasons") or {})
    merge_breeze2_reason_shadow_into_score_components(final, state.get("breeze2_reason_shadow") or {})

    # 3. Update daily_recommendations
    rec_updated = update_recommendations_in_d1(final, run_date)

    # 4. Preserve screener seed rows while marking SELL/NO_SIGNAL outputs as non-buy.
    run_rfs_shadow_packet = next(
        (
            (row.get("alpha_allocation") or {}).get("rfs_shadow_challenger")
            for row in final
            if isinstance(row.get("alpha_allocation"), dict)
            and isinstance((row.get("alpha_allocation") or {}).get("rfs_shadow_challenger"), dict)
        ),
        None,
    )
    sell_marked_non_buy = delete_filtered_recommendations(
        state.get("sell_filtered_symbols") or [],
        run_date,
        filtered_diagnostics=state.get("sell_filtered_diagnostics") or {},
        rfs_shadow_packet=run_rfs_shadow_packet,
    )
    seed_rows = len(state.get("screener_recs") or [])
    closed_rows = rec_updated + sell_marked_non_buy
    if seed_rows <= 0 or closed_rows != seed_rows:
        raise RuntimeError(
            "recommendation_row_closure_failed: "
            f"updated={rec_updated} filtered={sell_marked_non_buy} seed_rows={seed_rows}"
        )

    # 5. Re-rank
    re_rank_recommendations(run_date)
    alpha_bucket_counts: dict[str, int] = {}
    alpha_selected_bucket_counts: dict[str, int] = {}
    alpha_skip_count = 0
    for row in final:
        ctx = row.get("alpha_context") or {}
        bucket = ctx.get("edge_bucket")
        if bucket:
            alpha_bucket_counts[bucket] = alpha_bucket_counts.get(bucket, 0) + 1
        allocation = row.get("alpha_allocation") or {}
        allocation_bucket = allocation.get("bucket")
        if allocation.get("selected") and allocation_bucket:
            alpha_selected_bucket_counts[allocation_bucket] = alpha_selected_bucket_counts.get(allocation_bucket, 0) + 1
        if (ctx.get("risk_overlay") or {}).get("skip"):
            alpha_skip_count += 1
    from services.alpha_framework import raw_alpha_framework
    extreme_vol_admission = extreme_vol_admission_summary(
        final, state.get("predictions"),
        policy=raw_alpha_framework(state.get("trading_config")))
    logger.info(f"[Pipeline V2] extreme_vol_admission: {extreme_vol_admission}")
    extreme_vol_admission_alert = extreme_vol_admission_alert_payload(extreme_vol_admission)
    if extreme_vol_admission_alert is not None:
        logger.warning(f"[Pipeline V2] extreme_vol_admission INVALID (alerting): {extreme_vol_admission_alert}")
    liquidity_gate = liquidity_gate_summary(final)
    logger.info(f"[Pipeline V2] liquidity_gate: {liquidity_gate}")

    dispersion = state.get("prediction_dispersion") or {}
    prediction_output_models = int(dispersion.get("n_models_seen") or 0) if isinstance(dispersion, dict) else 0
    if prediction_output_models <= 0:
        model_names: set[str] = set()
        for pred in (state.get("predictions") or {}).values():
            if not isinstance(pred, dict) or pred.get("error"):
                continue
            rank_scores = pred.get("rank_scores") or {}
            if isinstance(rank_scores, dict):
                model_names.update(str(name) for name in rank_scores if str(name))
            for src_key, model_name in (
                ("dlinear", "DLinear"),
                ("patchtst", "PatchTST"),
                ("itransformer", "iTransformer"),
            ):
                if isinstance(pred.get(src_key), dict):
                    model_names.add(model_name)
        prediction_output_models = len(model_names)
    prediction_rows_per_symbol = (
        round(predictions_written / len(successful_prediction_symbols), 3)
        if successful_prediction_symbols else 0
    )
    formal_evidence_symbols = {
        str(symbol).strip()
        for symbol in (state.get("layer2_recommendation_symbols") or [])
        if str(symbol).strip()
    }
    if not formal_evidence_symbols:
        formal_evidence_symbols = successful_prediction_symbols & prediction_seed_symbols
    formal_evidence_prediction_symbols = successful_prediction_symbols & formal_evidence_symbols
    l3_ineligible_symbols = {
        symbol
        for symbol in formal_evidence_prediction_symbols
        if (((state.get("predictions") or {}).get(symbol) or {}).get("l3_model_eligibility") or {}).get("eligible") is False
    }
    l3_eligible_prediction_symbols = formal_evidence_prediction_symbols - l3_ineligible_symbols
    action_authority = state.get("active8_action_authority")
    if not isinstance(action_authority, dict):
        manifest = _pipeline_frozen_serving_manifest(state)
        action_authority = manifest.get("active8_action_authority")
    observation_only = (
        isinstance(action_authority, dict)
        and action_authority.get("mode") == ACTIVE8_ACTION_MODE_EVIDENCE_ONLY
        and action_authority.get("buy_authorized") is False
        and action_authority.get("production_effect") is False
    )
    full_active_model_symbols = sum(
        1
        for symbol in l3_eligible_prediction_symbols
        if bool(
            ((((state.get("predictions") or {}).get(symbol) or {}).get("core_family_evidence") or {}).get(
                "formal_base_model_contract_passed" if observation_only else "formal_model_contract_passed"
            ))
        )
    )

    metrics = {
        "predictions_written": predictions_written,
        **(
            {
                "serving_predictions_count": serving_predictions_result["count"],
                "serving_predictions_checksum": serving_predictions_result["checksum"],
                "predictions_persistence": predictions_persistence,
            }
            if serving_predictions_result is not None
            else {}
        ),
        "predictions_write": predictions_write_status,
        **({'active8_nav_execution': nav_observations[0]} if nav_observations else {}),
        **(
            {'active8_nav_execution_learning': predictions_write_status.get('learning_nav_observation')
             or {'status': 'deferred', 'learning_execution_readback': predictions_write_status.get('learning_execution_readback')}}
            if expected_nav_execution is not None
            else {}
        ),
        **({'opb_pre_plan_replay': state['opb_pre_plan_replay']} if state.get('opb_pre_plan_replay') is not None else {}),
        "active8_action_authority": action_authority,
        "active8_observation_only": observation_only,
        "layer3_formal_gate_audit_rows": layer3_audit_rows,
        # Seed names with a prediction; under R33 the held names outside the seed and the
        # unscored seed names are counted separately so the terminal check still closes the seed.
        "prediction_symbols": len(successful_prediction_symbols & prediction_seed_symbols),
        "prediction_seed_symbols": len(prediction_seed_symbols),
        "r33_unscored_missing_prediction_count": len(r33_tolerated_missing),
        "r33_held_outside_seed_prediction_symbols": len(successful_prediction_symbols & r33_held_outside_seed),
        "prediction_symbol_closure_passed": prediction_symbol_closure_passed,
        "missing_prediction_symbols": missing_prediction_symbols[:20],
        "r33_unscored_missing_prediction_symbols": r33_tolerated_missing[:20],
        "unexpected_prediction_symbols": unexpected_prediction_symbols[:20],
        "full_active_model_symbols": full_active_model_symbols,
        "formal_evidence_prediction_symbols": len(formal_evidence_prediction_symbols),
        "incomplete_active_model_symbols": len(l3_eligible_prediction_symbols) - full_active_model_symbols,
        "l3_eligible_prediction_symbols": len(l3_eligible_prediction_symbols),
        "l3_ineligible_symbols": sorted(l3_ineligible_symbols)[:20],
        "l3_ineligible_symbol_count": len(l3_ineligible_symbols),
        "prediction_output_models": prediction_output_models,
        "prediction_rows_per_symbol": prediction_rows_per_symbol,
        "stale_predictions_deleted": stale_predictions_deleted,
        "recommendations_updated": rec_updated,
        "recommendation_seed_rows": seed_rows,
        "recommendation_closed_rows": closed_rows,
        "recommendation_row_closure_passed": closed_rows == seed_rows,
        "final_recommendations": len(final),
        "sell_marked_non_buy": sell_marked_non_buy,
        "llm_reasons_count": len(state.get("llm_reasons") or {}),
        "persona_opinions_write": state.get("persona_opinions_write"),
        "breeze2_reason_shadow": breeze2_reason_shadow_metrics(state.get("breeze2_reason_shadow") or {}),
        "alpha_bucket_counts": alpha_bucket_counts,
        "alpha_selected_bucket_counts": alpha_selected_bucket_counts,
        "alpha_skip_count": alpha_skip_count,
        "extreme_vol_admission": extreme_vol_admission,
        "liquidity_gate": liquidity_gate,
        "screener_seed_drop_audit": state.get("screener_seed_drop_audit"),
    }
    if dispersion:
        metrics["prediction_dispersion"] = {
            key: value for key, value in dispersion.items()
            if key != "symbols"
        }
    if state.get("sequence_input_summary"):
        metrics["sequence_input_summary"] = state["sequence_input_summary"]
    if state.get('l4_pending_plan') is not None:
        from services.l4_distribution_context import publish_plan
        metrics['l4_plan_publication'] = await asyncio.to_thread(publish_plan, state['l4_pending_plan'], state['paired_nav_collection']['snapshot_id'])
        from services.rfs_comparison_store import observe_safely
        metrics['rfs_sparse_comparison'] = await asyncio.to_thread(
            observe_safely, state['l4_pending_plan'], state['paired_nav_collection']['snapshot_id'])
    logger.info(f"[Pipeline V2] write_d1 done: {metrics}")
    return {
        "metrics": metrics,
        **({"l4_extreme_vol_admission_alert": extreme_vol_admission_alert} if extreme_vol_admission_alert is not None else {}),
        **({"errors": write_d1_advisories} if write_d1_advisories else {}),
    }


# ??????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????
# Helpers
# ??????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????

def extreme_vol_admission_summary(rows, predictions=None, *, policy=None) -> dict:
    """Daily extreme-vol counts under the E* gate (plan A) and the E* each serving table carried.

    gate_admitted counts names whose E-hat cleared E*; admitted_not_skipped also excludes the ones
    the overlay still skipped for low liquidity. The gates come from the predictions, so E* and
    why it is (not) valid show on days without any extreme-vol name. A gate's status is the
    verdict decide reaches under today's trading:config (l4_extreme_vol_admission.gate_block):
    a sealed gate whose parameters no longer match shows invalid / params_changed, not valid."""
    from services.l4_extreme_vol_admission import gate_block, policy_params_or_none
    policy_params = policy_params_or_none(policy)
    statuses: dict[str, int] = {}
    admitted_not_skipped = 0
    for row in rows or []:
        overlay = (row.get("alpha_context") or {}).get("risk_overlay") or {}
        record = overlay.get("extreme_vol_admission")
        if not isinstance(record, dict):
            continue
        status = str(record.get("status"))
        statuses[status] = statuses.get(status, 0) + 1
        admitted_not_skipped += int(status == "admitted" and overlay.get("skip") is not True)
    gates: dict[tuple, dict] = {}
    for prediction in (predictions or {}).values():
        view = prediction.get("extreme_vol_admission") if isinstance(prediction, dict) else None
        if not isinstance(view, dict):
            continue
        blocked = gate_block(view, policy_params=policy_params)
        item = {"source": "serving_calibration.extreme_vol_admission",
                **{k: view.get(k) for k in ("ehat_floor", "calibration_checksum", "gate_checksum",
                                            "params_checksum", "label_known_date_max")},
                "status": "valid" if blocked is None else "invalid",
                "reason": None if blocked is None else blocked.split(":", 1)[-1],
                "sealed_status": view.get("status"), "sealed_reason": view.get("reason")}
        gates.setdefault(tuple(sorted((k, str(v)) for k, v in item.items())), item)
    extreme = sum(statuses.values())
    return {"extreme_names": extreme, "gate_admitted": statuses.get("admitted", 0),
            "admitted_not_skipped": admitted_not_skipped, "skipped": extreme - admitted_not_skipped,
            "by_status": dict(sorted(statuses.items())), "gates": [gates[k] for k in sorted(gates)]}


NON_ALERT_EXTREME_VOL_ADMISSION_REASONS = frozenset({
    "insufficient_evidence",
    "no_floor_lower_bound_positive",
})


def extreme_vol_admission_alert_payload(summary: dict | None) -> dict | None:
    """Return a compact operator-alert payload when extreme_vol_admission_summary contains an invalid
    gate whose reason is NOT a normal statistical no-evidence outcome, or when rows were blocked with
    `blocked_gate_missing` (Card #1015 CR r3 #3 & CR r4 suggestion #3)."""
    if not isinstance(summary, dict):
        return None
    gates = summary.get("gates")
    alert_gates = [
        gate for gate in (gates if isinstance(gates, list) else [])
        if isinstance(gate, dict)
        and gate.get("status") == "invalid"
        and str(gate.get("reason") or "").strip() not in NON_ALERT_EXTREME_VOL_ADMISSION_REASONS
    ]
    by_status = summary.get("by_status")
    blocked_gate_missing_count = 0
    if isinstance(by_status, dict):
        raw_missing = by_status.get("blocked_gate_missing")
        if isinstance(raw_missing, (int, float)) and not isinstance(raw_missing, bool) and raw_missing > 0:
            blocked_gate_missing_count = int(raw_missing)
    if not alert_gates and blocked_gate_missing_count <= 0:
        return None
    reasons_set = {str(gate.get("reason") or "unknown").strip() or "unknown" for gate in alert_gates}
    if blocked_gate_missing_count > 0:
        reasons_set.add("blocked_gate_missing")
    reasons = sorted(reasons_set)
    checksums = sorted({
        str(gate["calibration_checksum"]).strip()[:16]
        for gate in alert_gates
        if isinstance(gate.get("calibration_checksum"), str) and gate["calibration_checksum"].strip()
    })
    return {
        "status": "invalid",
        "reasons": reasons,
        "gate_count": len(alert_gates),
        "extreme_names": int(summary.get("extreme_names") or 0),
        "skipped": int(summary.get("skipped") or 0),
        "calibration_checksums": checksums,
    }


def liquidity_gate_summary(rows) -> dict:
    """Daily counts of the relative liquidity ban (alpha_framework.liquidity_gate) by reason, and
    the pool median and ratio the day was judged with (one value each unless the rows disagree)."""
    reasons: dict[str, int] = {}
    pools: dict[tuple, dict] = {}
    judged = 0
    for row in rows or []:
        gate = ((row.get("alpha_context") or {}).get("risk_overlay") or {}).get("liquidity_gate")
        if not isinstance(gate, dict):
            continue
        judged += 1
        key = str(gate.get("reason") or gate.get("status"))
        reasons[key] = reasons.get(key, 0) + 1
        item = {k: gate.get(k) for k in ("schema_version", "ratio", "pool_median_lots20", "threshold_lots",
                                         "pool_size", "pool_lots20_observed", "window_start", "window_end")}
        pools.setdefault(tuple(sorted((k, str(v)) for k, v in item.items())), item)
    blocked = judged - reasons.get("admitted", 0)
    return {"judged": judged, "admitted": reasons.get("admitted", 0), "blocked": blocked,
            "by_reason": dict(sorted(reasons.items())), "pools": [pools[k] for k in sorted(pools)]}


def _snapshot_export_start_date(run_date: str) -> str:
    """Resolve the rolling research snapshot window from the pipeline run date."""
    try:
        lookback_days = int(os.getenv("STOCKVISION_RESEARCH_SNAPSHOT_LOOKBACK_DAYS", "504") or "504")
    except ValueError:
        lookback_days = 504
    lookback_days = max(30, min(lookback_days, 1600))
    return (datetime.strptime(run_date, "%Y-%m-%d") - timedelta(days=lookback_days)).strftime("%Y-%m-%d")


async def node_export_dataset_snapshot(state: PipelineStateV2) -> dict:
    """Export the post-recommendation research snapshot after serving D1 is written."""
    _assert_pipeline_canonical_window(state)
    logger.info("[Pipeline V2] node_export_dataset_snapshot")
    metrics = dict(state.get("metrics") or {})
    run_date = state["run_date"]
    producer_run_id = state.get("producer_run_id") or f"pipeline-v2:{run_date}"

    snapshot_enabled = os.getenv("STOCKVISION_EXPORT_RESEARCH_SNAPSHOT", "1").strip().lower() not in {"0", "false", "no", "off"}
    if not snapshot_enabled and not state.get("premarket_context"):
        metrics["dataset_snapshot_export"] = {
            "status": "skipped",
            "reason": "STOCKVISION_EXPORT_RESEARCH_SNAPSHOT disabled",
        }
        return {"metrics": metrics}

    mode = ("deferred" if state.get("premarket_context") else
            os.getenv("STOCKVISION_RESEARCH_SNAPSHOT_MODE", "deferred").strip().lower())
    if mode not in {"blocking", "sync", "synchronous"}:
        metrics["dataset_snapshot_export"] = {
            "status": "deferred",
            "mode": mode or "deferred",
            "snapshot_enabled": snapshot_enabled,
            "reason": "daily serving pipeline must not block on research/backtest snapshot export",
            "producer_run_id": producer_run_id,
        }
        return {"metrics": metrics}

    try:
        from services.dataset_snapshot_exporter import (
            DatasetSnapshotExportRequest,
            export_daily_research_snapshots,
        )

        request = DatasetSnapshotExportRequest(
            business_date=run_date,
            start_date=_snapshot_export_start_date(run_date),
            end_date=run_date,
            producer_run_id=producer_run_id,
            include_signals=True,
        )
        combined = await asyncio.to_thread(export_daily_research_snapshots, request)
        backtest_summary = (combined.get("snapshots") or {}).get("backtest_dataset") or {}
        price_summary = (combined.get("snapshots") or {}).get("price_history") or {}
        backtest_snapshot = backtest_summary.get("snapshot") or {}
        price_snapshot = price_summary.get("snapshot") or {}
        metrics["dataset_snapshot_export"] = {
            "status": "ready",
            "snapshots": {
                "backtest_dataset": {
                    "snapshot_id": backtest_snapshot.get("snapshot_id"),
                    "row_count": backtest_snapshot.get("row_count"),
                    "elapsed_s": backtest_summary.get("elapsed_s"),
                    "d1_query_counts": backtest_summary.get("d1_query_counts"),
                },
                "price_history": {
                    "snapshot_id": price_snapshot.get("snapshot_id"),
                    "row_count": price_snapshot.get("row_count"),
                    "elapsed_s": price_summary.get("elapsed_s"),
                    "d1_query_counts": price_summary.get("d1_query_counts"),
                },
            },
        }
        logger.info(
            "[Pipeline V2] dataset snapshots exported: backtest=%s price_history=%s",
            backtest_snapshot.get("snapshot_id"),
            price_snapshot.get("snapshot_id"),
        )
        return {"metrics": metrics}
    except Exception as e:  # noqa: BLE001
        metrics["dataset_snapshot_export"] = {
            "status": "error",
            "error": f"{type(e).__name__}: {e}",
        }
        logger.exception("[Pipeline V2] dataset snapshot export failed")
        return {
            "metrics": metrics,
            "errors": [f"dataset_snapshot_export: {type(e).__name__}: {e}"],
        }


def _to_dict(obj: Any) -> dict:
    """Convert dataclass or dict to plain dict (for state serialization)."""
    if isinstance(obj, dict):
        return obj
    if hasattr(obj, "__dataclass_fields__"):
        from dataclasses import asdict
        return asdict(obj)
    return dict(obj) if obj else {}


def _json_safe(obj: Any) -> Any:
    return json.loads(json.dumps(obj, ensure_ascii=False, default=str))


def _pipeline_modal_prediction_callback_url() -> str:
    base = (
        os.environ.get("ML_CONTROLLER_PUBLIC_URL", "")
        or os.environ.get("ML_CONTROLLER_URL", "")
        or ""
    ).strip().rstrip("/")
    if not base:
        raise RuntimeError("ML_CONTROLLER_PUBLIC_URL or ML_CONTROLLER_URL is required for async pipeline Modal callback")
    return f"{base}/pipeline/v2/modal-prediction/callback"


def _pipeline_modal_prediction_callback_token() -> str:
    token = (
        os.environ.get("ML_CONTROLLER_SECRET", "")
        or os.environ.get("ML_CONTROLLER_TOKEN", "")
        or os.environ.get("INTERNAL_TOKEN", "")
        or os.environ.get("STOCKVISION_AUTH_TOKEN", "")
    ).strip()
    if not token:
        raise RuntimeError("ML_CONTROLLER_SECRET/ML_CONTROLLER_TOKEN is required for async pipeline Modal callback")
    return token


def _pipeline_async_bucket_and_blob(*, run_date: str, producer_run_id: str) -> tuple[str, str]:
    bucket = os.environ.get("GCS_BUCKET_NAME", "").strip()
    if not bucket:
        raise RuntimeError("GCS_BUCKET_NAME is required for async pipeline state artifact")
    safe_run_id = "".join(ch if ch.isalnum() or ch in {"-", "_", "."} else "_" for ch in producer_run_id)
    prefix = os.environ.get("PIPELINE_ASYNC_STATE_GCS_PREFIX", "pipeline-v2/async-modal-prediction").strip().strip("/")
    return bucket, f"{prefix}/{run_date}/{safe_run_id}/partial_state.json.gz"


def _write_pipeline_async_state_artifact(state: PipelineStateV2) -> str:
    from google.cloud import storage

    run_date = state["run_date"]
    producer_run_id = state.get("producer_run_id") or f"pipeline-v2:{run_date}"
    bucket_name, blob_name = _pipeline_async_bucket_and_blob(run_date=run_date, producer_run_id=producer_run_id)
    # No concurrent mutation: this synchronous writer seals the state before
    # dispatch. Drop the optional alias before encoding, never clone the pool.
    persisted_state = {key: value for key, value in state.items() if key != "l3_payloads"}
    payloads = persisted_state.get("payloads") if isinstance(persisted_state.get("payloads"), list) else []
    persisted_state["pipeline_payload_identity"] = build_pipeline_payload_identity(payloads)
    payload = {
        "schema_version": STATE_SCHEMA_V2,
        "run_date": run_date,
        "producer_run_id": producer_run_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "state": persisted_state,
    }
    blob = storage.Client().bucket(bucket_name).blob(blob_name)
    blob.upload_from_string(
        encode_pipeline_state_envelope(payload),
        content_type="application/gzip",
    )
    return f"gs://{bucket_name}/{blob_name}"


def _read_pipeline_async_state_artifact(gcs_uri: str) -> PipelineStateV2:
    from google.cloud import storage

    if not gcs_uri.startswith("gs://"):
        raise ValueError(f"invalid pipeline async state uri: {gcs_uri}")
    bucket_name, blob_name = gcs_uri.removeprefix("gs://").split("/", 1)
    raw = storage.Client().bucket(bucket_name).blob(blob_name).download_as_bytes()
    payload = decode_pipeline_state_envelope(raw)
    state = payload.get("state")
    validate_pipeline_payload_identity(state)
    return state


def _pipeline_modal_canonical_digest(value: dict[str, Any]) -> str:
    from services.frozen_manifest_budget import canonical_manifest_bytes
    try:
        encoded = canonical_manifest_bytes(value)
    except ValueError as exc:
        raise RuntimeError(f"pipeline_modal_serving_manifest:{exc}") from exc
    return hashlib.sha256(encoded).hexdigest()


def _pipeline_modal_registry_checksum(value: Any, *, model_name: str) -> str:
    checksum = str(value or "").strip().lower()
    if len(checksum) == 64 and all(char in "0123456789abcdef" for char in checksum):
        checksum = f"sha256:{checksum}"
    digest = checksum.removeprefix("sha256:")
    if (
        not checksum.startswith("sha256:")
        or len(digest) != 64
        or any(char not in "0123456789abcdef" for char in digest)
    ):
        raise RuntimeError(
            f"pipeline_modal_serving_manifest:registry_checksum_invalid:{model_name}"
        )
    return checksum


def _pipeline_modal_compact_value(value: Any, *, label: str) -> Any:
    def visit(current: Any, *, depth: int, path: str) -> None:
        if depth > PIPELINE_MODAL_COMPACT_MAX_DEPTH:
            raise RuntimeError(f"pipeline_modal_serving_manifest:compact_depth:{path}")
        if current is None or isinstance(current, (str, bool)):
            if isinstance(current, str) and len(current) > 4096:
                raise RuntimeError(f"pipeline_modal_serving_manifest:compact_string:{path}")
            return
        if isinstance(current, (int, float)):
            if not math.isfinite(float(current)):
                raise RuntimeError(f"pipeline_modal_serving_manifest:compact_non_finite:{path}")
            return
        if isinstance(current, list):
            if len(current) > PIPELINE_MODAL_COMPACT_MAX_COLLECTION:
                raise RuntimeError(f"pipeline_modal_serving_manifest:compact_list:{path}")
            for index, item in enumerate(current):
                visit(item, depth=depth + 1, path=f"{path}[{index}]")
            return
        if isinstance(current, dict):
            if len(current) > PIPELINE_MODAL_COMPACT_MAX_COLLECTION:
                raise RuntimeError(f"pipeline_modal_serving_manifest:compact_object:{path}")
            for key, item in current.items():
                if not isinstance(key, str) or len(key) > 256:
                    raise RuntimeError(f"pipeline_modal_serving_manifest:compact_key:{path}")
                visit(item, depth=depth + 1, path=f"{path}.{key}")
            return
        raise RuntimeError(
            f"pipeline_modal_serving_manifest:compact_type:{path}:{type(current).__name__}"
        )

    visit(value, depth=0, path=label)
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    if len(encoded) > PIPELINE_MODAL_COMPACT_FIELD_MAX_BYTES:
        raise RuntimeError(
            f"pipeline_modal_serving_manifest:compact_bytes:{label}:{len(encoded)}"
        )
    return json.loads(encoded.decode("utf-8"))


def _pipeline_modal_registry_metadata(row: dict[str, Any]) -> dict[str, Any]:
    offline = row.get("offline_evidence_json")
    if isinstance(offline, str):
        try:
            offline = json.loads(offline)
        except json.JSONDecodeError:
            offline = {}
    offline = offline if isinstance(offline, dict) else {}
    registration = offline.get("registration")
    registration = registration if isinstance(registration, dict) else {}
    metadata = registration.get("metadata")
    return metadata if isinstance(metadata, dict) else {}


def _pipeline_modal_compact_shadow_suppressions(
    rows: list[dict[str, Any]],
    *,
    sample_limit: int = 32,
) -> list[dict[str, Any]]:
    """Keep audit visibility without shipping registry-scale diagnostics to Modal."""
    normalized = sorted(
        (
            {
                "model_name": str((row or {}).get("model_name") or "") or None,
                "artifact_id": str((row or {}).get("artifact_id") or "")[:256] or None,
                "reason": str((row or {}).get("reason") or "unknown")[:256],
            }
            for row in rows
            if isinstance(row, dict)
        ),
        key=lambda row: (
            str(row.get("model_name") or ""),
            str(row.get("artifact_id") or ""),
            str(row.get("reason") or ""),
        ),
    )
    samples = normalized[: max(0, sample_limit)]
    summary = {
        "schema_version": "active8-shadow-suppression-summary-v1",
        "total_count": len(normalized),
        "sample_count": len(samples),
        "omitted_count": max(0, len(normalized) - len(samples)),
        "full_evidence_owner": "model_artifact_registry",
    }
    return [summary, *samples]

def _pipeline_modal_active8_shadow_selection(
    serving_pool: dict[str, Any],
) -> dict[str, Any]:
    from services.paper_strategy_mode import from_manifest
    from datetime import datetime, timezone, timedelta
    day = datetime.now(timezone(timedelta(hours=8))).date().isoformat()
    if from_manifest(serving_pool, signal_date=day):
        return {'selected': [], 'suppressed': []}
    return build_active8_observation_candidate_selection(
        list_artifact_registry(limit=500),
    )


def _pipeline_modal_active8_shadow_projection(
    selection: dict[str, Any] | None,
) -> dict[str, list[dict[str, Any]]]:
    projected: list[dict[str, Any]] = []
    suppressed = list((selection or {}).get("suppressed") or [])
    seen: set[str] = set()
    for row in (selection or {}).get("selected") or []:
        model_name = str((row or {}).get("model_name") or "").strip()
        artifact_id = str((row or {}).get("artifact_id") or "").strip()
        try:
            if model_name not in ACTIVE_ALPHA_MODEL_SET or model_name in seen:
                raise RuntimeError("candidate_model_set_invalid")
            seen.add(model_name)
            metadata = _pipeline_modal_registry_metadata(row)
            identity = {
                "version": str(row.get("version") or "").strip(),
                "artifact_id": artifact_id,
                "artifact_path": str(row.get("artifact_path") or "").strip(),
                "metadata_path": str(row.get("metadata_path") or "").strip(),
            }
            missing = [key for key, value in identity.items() if not value]
            if missing:
                raise RuntimeError("candidate_identity_missing:" + ",".join(missing))
            target_semantic = str(metadata.get("target_semantic_version") or "").strip()
            if target_semantic != LABEL_SCHEMA_VERSION:
                raise RuntimeError(
                    "candidate_target_semantic_mismatch:"
                    + (target_semantic or "<missing>")
                )
            feature_semantic = str(metadata.get("feature_semantic_version") or "").strip()
            graph_semantic = str(
                (metadata.get("graph_context") or {}).get("semantic_version")
                if isinstance(metadata.get("graph_context"), dict)
                else None
                or ""
            ).strip()
            if (
                model_name in {"LightGBM", "XGBoost", "ExtraTrees", "TabM", "GNN"}
                and not metadata_feature_valid(metadata)
            ):
                raise RuntimeError(
                    "candidate_feature_semantic_mismatch:"
                    + (feature_semantic or "<missing>")
                )
            if model_name == "GNN" and graph_semantic != FORMAL_GNN_GRAPH_SEMANTIC_VERSION:
                raise RuntimeError(
                    "candidate_gnn_graph_semantic_mismatch:"
                    + (graph_semantic or "<missing>")
                )
            sequence_contract = None
            if model_name in SUPPORTED_SEQUENCE_MODELS:
                try:
                    seq_len = int(metadata.get("seq_len"))
                    pred_len = int(metadata.get("pred_len"))
                except (TypeError, ValueError):
                    seq_len = 0
                    pred_len = 0
                if seq_len <= 0 or pred_len <= 0:
                    raise RuntimeError("candidate_sequence_contract_missing_or_invalid")
                sequence_contract = {
                    "schema_version": "model-serving-sequence-contract-v1",
                    "source": "model_artifact_registry",
                    "model": model_name,
                    "version": identity["version"],
                    "artifact_id": artifact_id,
                    "seq_len": seq_len,
                    "pred_len": pred_len,
                }
            projection = {
                "model": model_name,
                "status": "challenger",
                "effective_status": "challenger",
                **identity,
                "checksum": _pipeline_modal_registry_checksum(
                    row.get("checksum"),
                    model_name=model_name,
                ),
                "candidate_type": str(row.get("candidate_type") or "").strip(),
                "registry_state": str(row.get("state") or "").strip(),
                "offline_gate_decision": str(row.get("offline_gate_decision") or "").strip(),
                "live_gate_status": str(row.get("live_gate_status") or "").strip(),
                "source_run_date": str(row.get("source_run_date") or "").strip(),
                "training_run_id": str(row.get("training_run_id") or "").strip(),
                "selection_slot": str(row.get("_selection_slot") or "paired_nav_candidate_observation").strip(),
                "production_effect": False,
                "vote_weight": 0.0,
                "schema": {
                    "target_semantic_version": target_semantic,
                    "feature_semantic_version": feature_semantic or None,
                    "gnn_graph_semantic_version": graph_semantic or None,
                    "sequence_contract": sequence_contract,
                },
            }
            if set(projection) != set(PIPELINE_MODAL_ACTIVE8_SHADOW_FIELDS):
                raise RuntimeError("candidate_projection_fields_invalid")
            projected.append(
                _pipeline_modal_compact_value(
                    projection,
                    label=f"active8_shadow.{model_name}",
                )
            )
        except Exception as exc:  # noqa: BLE001 - candidate failure cannot block champion serving.
            suppressed.append({
                "model_name": model_name or None,
                "artifact_id": artifact_id or None,
                "reason": str(exc)[:500],
            })
    return {
        "candidates": projected,
        "suppressions": _pipeline_modal_compact_value(
            _pipeline_modal_compact_shadow_suppressions(suppressed),
            label="active8_shadow_suppressions",
        ),
    }


def _pipeline_modal_active8_observation_models(
    projected_candidates: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Build one coherent 8/8 immutable observation bundle with zero action authority."""
    by_model = {
        str(row.get("model") or "").strip(): row
        for row in projected_candidates
        if isinstance(row, dict) and str(row.get("model") or "").strip()
    }
    order = model_order(by_model)
    missing = sorted(set(order) - set(by_model))
    unexpected = sorted(set(by_model) - set(order))
    if missing or unexpected or len(by_model) != len(projected_candidates):
        raise RuntimeError(
            "pipeline_modal_observation_bundle:model_set_invalid:"
            f":missing={missing}:unexpected={unexpected}"
        )
    common_versions = {str(row.get("version") or "").strip() for row in by_model.values()}
    common_training_runs = {str(row.get("training_run_id") or "").strip() for row in by_model.values()}
    common_source_dates = {str(row.get("source_run_date") or "").strip() for row in by_model.values()}
    if (
        len(common_versions) != 1
        or len(common_training_runs) != 1
        or len(common_source_dates) != 1
        or not next(iter(common_versions), "")
        or not next(iter(common_training_runs), "")
        or not next(iter(common_source_dates), "")
    ):
        raise RuntimeError("pipeline_modal_observation_bundle:cohort_identity_mismatch")

    models: list[dict[str, Any]] = []
    for model_name in order:
        candidate = by_model[model_name]
        gate = str(candidate.get("offline_gate_decision") or "").strip()
        if gate not in ACTIVE8_OBSERVATION_ALLOWED_GATES:
            raise RuntimeError(
                f"pipeline_modal_observation_bundle:offline_gate_invalid:{model_name}:{gate or '<missing>'}"
            )
        if (
            candidate.get("production_effect") is not False
            or float(candidate.get("vote_weight") or 0.0) != 0.0
            or str(candidate.get("candidate_type") or "") != "oof_full_fit_release"
        ):
            raise RuntimeError(
                f"pipeline_modal_observation_bundle:non_action_policy_invalid:{model_name}"
            )
        models.append({
            "model": model_name,
            "status": "active",
            "effective_status": "active",
            "version": candidate["version"],
            "artifact_id": candidate["artifact_id"],
            "artifact_path": candidate["artifact_path"],
            "metadata_path": candidate["metadata_path"],
            "checksum": candidate["checksum"],
            "candidate_type": candidate["candidate_type"],
            "source_run_date": candidate["source_run_date"],
            "training_run_id": candidate["training_run_id"],
            "selection_slot": candidate["selection_slot"],
            "selection_role": ACTIVE8_ACTION_MODE_EVIDENCE_ONLY,
            "production_effect": False,
            "vote_weight": 0.0,
            "health": {
                "registry_state": candidate["registry_state"],
                "offline_gate_decision": gate,
                "live_gate_status": candidate.get("live_gate_status"),
                "serving_eligible": True,
                "serving_block_reason": None,
            },
            "schema": candidate["schema"],
        })
    return models


def _pipeline_modal_shadow_projection(serving_pool: dict[str, Any]) -> list[dict[str, Any]]:
    shadows = serving_pool.get("shadow_models")
    shadows = shadows if isinstance(shadows, dict) else {}
    entry = shadows.get("ResidualMLP")
    if entry is None:
        return []
    if not isinstance(entry, dict):
        raise RuntimeError("pipeline_modal_serving_manifest:residual_shadow_invalid")
    projection = {
        field: entry.get(field)
        for field in PIPELINE_MODAL_RESIDUAL_SHADOW_FIELDS
    }
    required_identity = (
        "version", "gcs_path", "metadata_path", "serving_artifact_id", "checksum"
    )
    missing = [field for field in required_identity if not str(projection.get(field) or "").strip()]
    if missing:
        raise RuntimeError(
            "pipeline_modal_serving_manifest:residual_shadow_identity_missing:"
            + ",".join(missing)
        )
    if str(projection.get("status") or "").strip() != "challenger":
        raise RuntimeError("pipeline_modal_serving_manifest:residual_shadow_status_invalid")
    try:
        vote_weight = float(projection.get("vote_weight") or 0.0)
    except (TypeError, ValueError) as exc:
        raise RuntimeError("pipeline_modal_serving_manifest:residual_shadow_vote_invalid") from exc
    if not math.isfinite(vote_weight) or vote_weight != 0.0:
        raise RuntimeError("pipeline_modal_serving_manifest:residual_shadow_vote_nonzero")
    projection["checksum"] = _pipeline_modal_registry_checksum(
        projection["checksum"],
        model_name="ResidualMLP",
    )
    projection["model"] = "ResidualMLP"
    return [_pipeline_modal_compact_value(projection, label="shadow.ResidualMLP")]


def _pipeline_modal_formal_slot_projection(
    serving_pool: dict[str, Any],
) -> list[dict[str, Any]]:
    slots = serving_pool.get("formal_layer3_slots")
    slots = slots if isinstance(slots, dict) else {}
    projection: list[dict[str, Any]] = []
    for model_name in sorted(str(name) for name in slots):
        entry = slots.get(model_name)
        if not isinstance(entry, dict):
            raise RuntimeError(
                f"pipeline_modal_serving_manifest:formal_slot_invalid:{model_name}"
            )
        row = {
            "model": model_name,
            **{field: entry.get(field) for field in PIPELINE_MODAL_FORMAL_SLOT_FIELDS},
        }
        try:
            vote_weight = float(row.get("vote_weight") or 0.0)
        except (TypeError, ValueError) as exc:
            raise RuntimeError(
                f"pipeline_modal_serving_manifest:formal_slot_vote_invalid:{model_name}"
            ) from exc
        if not math.isfinite(vote_weight):
            raise RuntimeError(
                f"pipeline_modal_serving_manifest:formal_slot_vote_non_finite:{model_name}"
            )
        row["vote_weight"] = vote_weight
        row["direct_prediction"] = bool(row.get("direct_prediction"))
        if row["direct_prediction"] or vote_weight != 0.0:
            raise RuntimeError(
                f"pipeline_modal_serving_manifest:formal_slot_not_audit_only:{model_name}"
            )
        projection.append(
            _pipeline_modal_compact_value(row, label=f"formal_slot.{model_name}")
        )
    return projection








def _pipeline_modal_registry_identity_rows(serving_pool: dict[str, Any]) -> list[dict[str, Any]]:
    pool_models = serving_pool.get("models") if isinstance(serving_pool.get("models"), dict) else {}
    order = serving_roster_order(pool_models, published=serving_pool.get("model_order"))
    artifact_ids = [
        str((pool_models.get(model_name) or {}).get("serving_artifact_id") or "").strip()
        for model_name in order
    ]
    if any(not artifact_id for artifact_id in artifact_ids):
        missing = [
            model_name
            for model_name, artifact_id in zip(order, artifact_ids)
            if not artifact_id
        ]
        raise RuntimeError(
            "pipeline_modal_serving_manifest:artifact_id_missing:"
            + ",".join(missing)
        )
    placeholders = ", ".join("?" for _ in artifact_ids)
    return LEARNING_D1_CLIENT.query(
        f"""
        SELECT artifact_id, model_name, version, artifact_path, metadata_path,
               checksum, state, offline_gate_decision, live_gate_status,
               json_extract(
                   offline_evidence_json,
                   '$.registration.metadata.schema_version'
               ) AS metadata_schema_version,
               json_extract(
                   offline_evidence_json,
                   '$.registration.metadata.target_semantic_version'
               ) AS registry_target_semantic_version,
               json_extract(
                   offline_evidence_json,
                   '$.registration.metadata.feature_semantic_version'
               ) AS registry_feature_semantic_version,
               json_extract(
                   offline_evidence_json,
                   '$.registration.metadata.graph_context.semantic_version'
               ) AS registry_gnn_graph_semantic_version
          FROM model_artifact_registry
         WHERE artifact_id IN ({placeholders})
        """,
        artifact_ids,
    )


def _load_r33_probability_table(state) -> dict[str, Any] | None:
    """The served R33 cohort's P(excess > round trip | score) table for the ensemble row's
    direction_accuracy (NEW-1030-16-FU), or None. Never raises: the column is diagnostic."""
    try:
        from services.r33_probability_table import gcs_reader, load_for_ensemble
        from services.walk_forward_retrain import _get_bucket
        ensemble = (((state.get('pipeline_modal_serving_context') or {}).get('serving_manifest') or {})
                    .get('active8_ensemble'))
        from services.r33_ensemble import is_r33
        if not is_r33(ensemble):
            return None
        return load_for_ensemble(ensemble, read_bytes=gcs_reader(_get_bucket()))
    except Exception as exc:  # noqa: BLE001
        logger.warning("[Pipeline V2] R33 probability table unavailable: %s", str(exc)[:200])
        return None


def _load_active8_ensemble_snapshot(serving_pool: dict[str, Any]) -> dict[str, Any] | None:
    serving_pool.pop('active8_nav_inference', None)
    rows = LEARNING_D1_CLIENT.query(
        """
        SELECT a.payload_json, a.payload_checksum, a.state, a.production_effect,
               p.artifact_id, p.cohort_id, p.payload_checksum AS pointer_payload_checksum,
               p.base_artifact_set_checksum AS pointer_base_checksum, p.promotion_evidence_json
          FROM active8_ensemble_pointer_v1 AS p
          JOIN active8_ensemble_artifacts_v1 AS a ON a.artifact_id = p.artifact_id
         WHERE p.singleton_id = 1
        """
    )
    if not rows:
        return None
    if len(rows) != 1:
        raise RuntimeError(f"active8_ensemble_pointer_cardinality:{len(rows)}")
    row = rows[0]
    if row.get("state") != "production" or int(row.get("production_effect") or 0) != 1:
        raise RuntimeError("active8_ensemble_pointer_not_production")
    try:
        payload = json.loads(str(row.get("payload_json") or ""))
    except json.JSONDecodeError as exc:
        raise RuntimeError("active8_ensemble_payload_json_invalid") from exc
    if not isinstance(payload, dict):
        raise RuntimeError("active8_ensemble_payload_not_object")
    if (
        str(row.get("payload_checksum") or "") != str(row.get("pointer_payload_checksum") or "")
        or str(payload.get("payload_checksum") or "") != str(row.get("payload_checksum") or "")
        or str(payload.get("base_artifact_set_checksum") or "") != str(row.get("pointer_base_checksum") or "")
    ):
        raise RuntimeError("active8_ensemble_pointer_identity_mismatch")
    pool_models = serving_pool.get("models") if isinstance(serving_pool.get("models"), dict) else {}
    from services.ensemble_v2 import validate_active8_ensemble_artifact
    receipt = row.get('promotion_evidence_json') or '{}'
    receipt = json.loads(receipt) if isinstance(receipt, str) else receipt
    nav_authority = None
    if 'nav_validation' in receipt or 'paper_admission' in receipt:
        from services.active8_nav_adoption import load_committed_nav_serving_grant
        from services.active8_nav_inference import capture_frozen_nav_inference, restore_frozen_nav_inference
        grant = load_committed_nav_serving_grant(query=LEARNING_D1_CLIENT.query)
        context = capture_frozen_nav_inference(grant, artifact=payload, pool_models=pool_models)
        nav_authority = restore_frozen_nav_inference(context, artifact=payload, pool_models=pool_models)
        serving_pool['active8_nav_inference'] = context
    validate_active8_ensemble_artifact(payload, pool_models, nav_authority=nav_authority)
    return payload


def _active8_action_authority(
    active8_ensemble: dict[str, Any] | None,
) -> dict[str, Any]:
    if isinstance(active8_ensemble, dict):
        from services.ensemble_v2 import ensemble_artifact_id
        return {
            "schema_version": ACTIVE8_ACTION_AUTHORITY_SCHEMA,
            "mode": ACTIVE8_ACTION_MODE_PRODUCTION,
            "buy_authorized": True,
            "production_effect": True,
            "reason": "promoted_active8_ensemble_pointer",
            "artifact_id": active8_ensemble.get("artifact_id") or ensemble_artifact_id(active8_ensemble),
            "cohort_id": active8_ensemble.get("cohort_id"),
            "payload_checksum": active8_ensemble.get("payload_checksum"),
        }
    return {
        "schema_version": ACTIVE8_ACTION_AUTHORITY_SCHEMA,
        "mode": ACTIVE8_ACTION_MODE_EVIDENCE_ONLY,
        "buy_authorized": False,
        "production_effect": False,
        "reason": "no_promoted_active8_ensemble_pointer",
        "artifact_id": None,
        "cohort_id": None,
        "payload_checksum": None,
    }


def _active8_evidence_only_from_manifest(manifest: Any) -> bool:
    if not isinstance(manifest, dict):
        raise RuntimeError("active8_action_authority_manifest_missing")
    authority = manifest.get("active8_action_authority")
    if not isinstance(authority, dict):
        raise RuntimeError("active8_action_authority_missing")
    if authority.get("schema_version") != ACTIVE8_ACTION_AUTHORITY_SCHEMA:
        raise RuntimeError("active8_action_authority_schema_invalid")
    mode = str(authority.get("mode") or "")
    paper_receipt = 'paper_admission' in ((manifest.get('active8_nav_inference') or {}).get('publication_receipt') or {})
    if paper_receipt != (mode == 'paper_ensemble'):
        raise RuntimeError('active8_action_authority_paper_scope_mismatch')
    if mode == 'paper_ensemble':
        if (authority.get('execution_scope') != 'paper' or authority.get('buy_authorized') is not False
                or authority.get('live_buy_authorized') is not False
                or authority.get('paper_buy_authorized') is not True
                or authority.get('production_effect') is not True):
            raise RuntimeError('active8_action_authority_paper_invalid')
        context = manifest.get('active8_nav_inference') or {}
        from services.active8_paper_admission import validate_publication_receipt
        admission = validate_publication_receipt(context.get('publication_receipt') or {}, manifest['active8_ensemble'])
        if authority.get('admission_checksum') != admission['admission_checksum']:
            raise RuntimeError('active8_action_authority_paper_receipt_mismatch')
        return False
    if mode == ACTIVE8_ACTION_MODE_PRODUCTION:
        if authority.get("buy_authorized") is not True or authority.get("production_effect") is not True:
            raise RuntimeError("active8_action_authority_production_invalid")
        return False
    if mode == ACTIVE8_ACTION_MODE_EVIDENCE_ONLY:
        if authority.get("buy_authorized") is not False or authority.get("production_effect") is not False:
            raise RuntimeError("active8_action_authority_evidence_only_invalid")
        return True
    raise RuntimeError(f"active8_action_authority_mode_invalid:{mode or 'missing'}")


def _pipeline_frozen_serving_manifest(state: PipelineStateV2) -> dict[str, Any]:
    context = state.get("pipeline_modal_serving_context")
    if (
        not isinstance(context, dict)
        or context.get("schema_version") != "pipeline-modal-serving-context-v1"
    ):
        raise RuntimeError("pipeline_modal_serving_context:missing")
    manifest = context.get("serving_manifest")
    expected_digest = str(context.get("serving_manifest_digest") or "").strip()
    if (
        not isinstance(manifest, dict)
        or manifest.get("schema_version") != PIPELINE_MODAL_SERVING_MANIFEST_SCHEMA
        or not expected_digest
        or _pipeline_modal_canonical_digest(manifest) != expected_digest
    ):
        raise RuntimeError("pipeline_modal_serving_context:serving_manifest_invalid")
    return manifest


def _active8_observation_candidates_from_manifest(
    manifest: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    if not _active8_evidence_only_from_manifest(manifest):
        return {}
    rows = manifest.get("models")
    if not isinstance(rows, list):
        raise RuntimeError("active8_observation_bundle:models_missing")
    candidates: dict[str, dict[str, Any]] = {}
    for row in rows:
        if not isinstance(row, dict):
            raise RuntimeError("active8_observation_bundle:model_not_object")
        model_name = str(row.get("model") or "").strip()
        if (
            model_name not in ACTIVE_ALPHA_MODEL_SET
            or model_name in candidates
            or row.get("selection_role") != ACTIVE8_ACTION_MODE_EVIDENCE_ONLY
            or row.get("production_effect") is not False
            or float(row.get("vote_weight") or 0.0) != 0.0
        ):
            raise RuntimeError(
                f"active8_observation_bundle:model_policy_invalid:{model_name or '<missing>'}"
            )
        candidates[model_name] = {
            **row,
            "status": "challenger",
            "effective_status": "challenger",
        }
    # Evidence-only means no promoted ensemble pointer, so the observation bundle is the legacy
    # eight-model set (_pipeline_modal_active8_observation_models); never an R33 roster, so
    # neither the R33_MODELS training constant nor a published order applies.
    try:
        serving_roster_order(candidates)  # without a published order: an eight-model set only
    except ValueError:
        raise RuntimeError(
            "active8_observation_bundle:model_set_invalid:"
            f"missing={sorted(ACTIVE_ALPHA_MODEL_SET - set(candidates))}"
        ) from None
    return candidates


def _stage_active8_observation_outputs(
    predictions: dict[str, dict[str, Any]],
    *,
    candidate_rows: dict[str, dict[str, Any]],
) -> None:
    """Mirror one inference pass into candidate evidence without a second model run."""
    try:
        order = serving_roster_order(candidate_rows)  # the evidence-only bundle: eight models only
    except ValueError:
        raise RuntimeError("active8_observation_bundle:stage_model_set_invalid") from None
    feature_models = set(candidate_rows) - set(SUPPORTED_SEQUENCE_MODELS)
    for symbol, prediction in predictions.items():
        if not isinstance(prediction, dict) or prediction.get("error"):
            continue
        raw_feature_scores = (
            prediction.get("rank_scores")
            if isinstance(prediction.get("rank_scores"), dict)
            else {}
        )
        prediction["challenger_rank_scores"] = {
            model_name: raw_feature_scores[model_name]
            for model_name in feature_models
            if model_name in raw_feature_scores
        }
        challenger_signals: dict[str, dict[str, Any]] = {}
        for model_name, source_key in (
            ("DLinear", "dlinear"),
            ("TimeXer", "timexer"),
            ("PatchTST", "patchtst"),
            ("iTransformer", "itransformer"),
        ):
            signal = prediction.get(source_key)
            if isinstance(signal, dict) and not signal.get("error"):
                challenger_signals[model_name] = dict(signal)
        prediction["challenger_model_signals"] = challenger_signals
        prediction["active8_observation_bundle"] = {
            "schema_version": "active8-immutable-observation-bundle-v1",
            "selection_role": ACTIVE8_ACTION_MODE_EVIDENCE_ONLY,
            "models": list(order),
            "production_effect": False,
            "vote_weight": 0.0,
        }


def _build_pipeline_modal_serving_manifest(
    serving_pool: dict[str, Any],
    *,
    registry_rows: list[dict[str, Any]],
    active8_ensemble: dict[str, Any] | None,
    active8_shadow_selection: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], str]:
    """Project one frozen, compact Active-8 identity snapshot for Modal."""
    pool_models = serving_pool.get("models") if isinstance(serving_pool.get("models"), dict) else {}
    rows_by_id: dict[str, dict[str, Any]] = {}
    duplicate_ids: list[str] = []
    for row in registry_rows:
        artifact_id = str((row or {}).get("artifact_id") or "").strip()
        if not artifact_id:
            continue
        if artifact_id in rows_by_id:
            duplicate_ids.append(artifact_id)
        rows_by_id[artifact_id] = row
    if duplicate_ids:
        raise RuntimeError(
            "pipeline_modal_serving_manifest:duplicate_registry_artifact_id:"
            + ",".join(sorted(set(duplicate_ids)))
        )

    action_authority = _active8_action_authority(active8_ensemble)
    publication = ((serving_pool.get('active8_nav_inference') or {}).get('publication_receipt') or {})
    if 'paper_admission' in publication:
        from services.active8_paper_admission import validate_publication_receipt
        admission = validate_publication_receipt(publication, active8_ensemble)
        action_authority.update(mode='paper_ensemble', execution_scope='paper', buy_authorized=False,
            paper_buy_authorized=True, live_buy_authorized=False, efficacy_status='unproven',
            admission_checksum=admission['admission_checksum'], reason='operator_approved_paper_experiment')

    from services.paper_strategy_mode import from_manifest
    # Formal eight-model observations remain in execution_models below.
    # Only the additional comparison inference population is retired.
    mode = from_manifest(serving_pool, signal_date=admission['business_date']) if 'paper_admission' in publication else None
    active8_shadow = _pipeline_modal_active8_shadow_projection(None if mode else active8_shadow_selection)
    if action_authority["mode"] == ACTIVE8_ACTION_MODE_EVIDENCE_ONLY:
        observation_models = _pipeline_modal_active8_observation_models(
            active8_shadow["candidates"],
        )
        manifest = {
            "schema_version": PIPELINE_MODAL_SERVING_MANIFEST_SCHEMA,
            "source_of_truth": "immutable_active8_observation_bundle+active8_action_authority_v1",
            "models": observation_models,
            "shadow_models": _pipeline_modal_shadow_projection(serving_pool),
            "active8_shadow_candidates": [],
            "active8_shadow_suppressions": active8_shadow["suppressions"],
            "formal_layer3_slots": _pipeline_modal_formal_slot_projection(serving_pool),
            "active8_action_authority": action_authority,
            "active8_ensemble": None,
        }
        return manifest, _pipeline_modal_canonical_digest(manifest)

    # L3 weights govern aggregation. A reviewed whole L3/L4 strategy also
    # requires its exact zero-weight observations as L4 inputs.
    from services.ensemble_v2 import validate_active8_ensemble_artifact
    nav_context = serving_pool.get('active8_nav_inference')
    nav_authority = None
    if nav_context is not None:
        from services.active8_nav_inference import restore_frozen_nav_inference
        nav_authority = restore_frozen_nav_inference(
            nav_context, artifact=active8_ensemble, pool_models=pool_models)
    validate_active8_ensemble_artifact(active8_ensemble, pool_models, nav_authority=nav_authority)
    selected_models = set(active8_ensemble["selected_models"])
    execution_models = set(json.loads(nav_authority.base_json)) if nav_authority is not None else selected_models
    models: list[dict[str, Any]] = []
    for model_name in validate_order(active8_ensemble["model_order"]):
        entry = pool_models.get(model_name)
        if not isinstance(entry, dict):
            raise RuntimeError(
                f"pipeline_modal_serving_manifest:pool_entry_missing:{model_name}"
            )
        status = str(entry.get("status") or "").strip()
        if status not in MODEL_POOL_SERVING_STATUSES:
            raise RuntimeError(
                f"pipeline_modal_serving_manifest:active8_not_serving:{model_name}:{status or '<missing>'}"
            )
        serving_block_reason = str(entry.get("serving_block_reason") or "").strip()
        serving_eligible = entry.get("serving_eligible") is not False and not serving_block_reason
        if model_name in execution_models and not serving_eligible:
            raise RuntimeError(
                "pipeline_modal_serving_manifest:active8_base_not_serving:"
                f"{model_name}:{serving_block_reason or 'serving_eligible_false'}"
            )
        if model_name not in execution_models:
            serving_eligible = False
            serving_block_reason = "active8_ensemble_zero_weight_excluded"
        effective_status = status if serving_eligible else "challenger"
        if len(serving_block_reason) > 4096:
            raise RuntimeError(
                f"pipeline_modal_serving_manifest:exclusion_reason_too_large:{model_name}"
            )
        expected = {
            "model_name": model_name,
            "version": str(entry.get("version") or "").strip(),
            "artifact_id": str(entry.get("serving_artifact_id") or "").strip(),
            "artifact_path": str(entry.get("gcs_path") or "").strip(),
            "metadata_path": str(entry.get("metadata_path") or "").strip(),
        }
        missing = [key for key, value in expected.items() if not value]
        if missing:
            raise RuntimeError(
                f"pipeline_modal_serving_manifest:pool_identity_missing:{model_name}:"
                + ",".join(missing)
            )
        registry = rows_by_id.get(expected["artifact_id"])
        if not registry:
            raise RuntimeError(
                f"pipeline_modal_serving_manifest:registry_artifact_missing:{model_name}:"
                f"{expected['artifact_id']}"
            )
        actual = {
            "model_name": str(registry.get("model_name") or "").strip(),
            "version": str(registry.get("version") or "").strip(),
            "artifact_id": str(registry.get("artifact_id") or "").strip(),
            "artifact_path": str(registry.get("artifact_path") or "").strip(),
            "metadata_path": str(registry.get("metadata_path") or "").strip(),
        }
        mismatches = [
            key for key in expected
            if actual.get(key) != expected[key]
        ]
        if mismatches:
            raise RuntimeError(
                f"pipeline_modal_serving_manifest:pool_registry_identity_mismatch:{model_name}:"
                + ",".join(mismatches)
            )
        target_semantic_version = str(
            registry.get("registry_target_semantic_version")
            or entry.get("target_semantic_version")
            or ""
        ).strip()
        if serving_eligible and target_semantic_version != LABEL_SCHEMA_VERSION:
            raise RuntimeError(
                "pipeline_modal_serving_manifest:target_semantic_mismatch:"
                f"{model_name}:{target_semantic_version or '<missing>'}:"
                f"expected={LABEL_SCHEMA_VERSION}"
            )

        feature_semantic_version = str(
            registry.get("registry_feature_semantic_version")
            or entry.get("feature_semantic_version")
            or ""
        ).strip()
        if (
            serving_eligible
            # N13: a market-conditioner challenger carries its base family's feature semantic.
            and (model_name in {"LightGBM", "XGBoost", "ExtraTrees", "TabM", "GNN"} or model_name in R33_CHALLENGER_BASE)
            and feature_semantic_version not in (LEGACY_SEMANTIC, FEATURE131_SEMANTIC)
        ):
            raise RuntimeError(
                "pipeline_modal_serving_manifest:feature_semantic_mismatch:"
                f"{model_name}:{feature_semantic_version or '<missing>'}:"
                "expected=formal137-pit-asof-source-quality-v3"
            )
        gnn_graph_semantic_version = str(
            registry.get("registry_gnn_graph_semantic_version")
            or entry.get("gnn_graph_semantic_version")
            or ""
        ).strip()
        if serving_eligible and model_name == "GNN" and gnn_graph_semantic_version != FORMAL_GNN_GRAPH_SEMANTIC_VERSION:
            raise RuntimeError(
                "pipeline_modal_serving_manifest:gnn_graph_semantic_mismatch:"
                f"{gnn_graph_semantic_version or '<missing>'}:"
                f"expected={FORMAL_GNN_GRAPH_SEMANTIC_VERSION}"
            )

        checksum = _pipeline_modal_registry_checksum(
            registry.get("checksum"),
            model_name=model_name,
        )
        models.append({
            "model": model_name,
            "status": status,
            "effective_status": effective_status,
            "version": expected["version"],
            "artifact_id": expected["artifact_id"],
            "artifact_path": expected["artifact_path"],
            "metadata_path": expected["metadata_path"],
            "checksum": checksum,
            "health": {
                "registry_state": str(registry.get("state") or "").strip(),
                "offline_gate_decision": str(registry.get("offline_gate_decision") or "").strip(),
                "live_gate_status": str(registry.get("live_gate_status") or "").strip(),
                "serving_eligible": serving_eligible,
                "serving_block_reason": serving_block_reason or None,
            },
            "schema": {
                "metadata_schema_version": str(registry.get("metadata_schema_version") or "").strip() or None,
                "target_semantic_version": target_semantic_version or None,
                "feature_semantic_version": feature_semantic_version or None,
                "gnn_graph_semantic_version": gnn_graph_semantic_version or None if model_name == "GNN" else None,
                "sequence_contract": _json_safe(entry.get("sequence_contract"))
                if isinstance(entry.get("sequence_contract"), dict)
                else None,
            },
        })

    manifest = {
        "schema_version": PIPELINE_MODAL_SERVING_MANIFEST_SCHEMA,
        "source_of_truth": "model_champion_pointers+active8_action_authority_v1",
        "models": models,
        "shadow_models": _pipeline_modal_shadow_projection(serving_pool),
        "active8_shadow_candidates": active8_shadow["candidates"],
        "active8_shadow_suppressions": active8_shadow["suppressions"],
        "formal_layer3_slots": _pipeline_modal_formal_slot_projection(serving_pool),
        "active8_action_authority": action_authority,
        "active8_ensemble": (
            _pipeline_modal_compact_value(
                active8_ensemble,
                label="active8_ensemble",
            )
            if isinstance(active8_ensemble, dict)
            else None
        ),
    }
    if nav_context is not None:
        manifest['active8_nav_inference'] = json.loads(json.dumps(nav_context, allow_nan=False))
    return manifest, _pipeline_modal_canonical_digest(manifest)


def _pipeline_modal_manifest_identities(
    manifest: dict[str, Any],
    *,
    serving_only: bool = False,
) -> dict[str, dict[str, Any]]:
    return {
        str(row.get("model") or ""): {
            key: row.get(key)
            for key in (
                "version",
                "artifact_id",
                "artifact_path",
                "metadata_path",
                "checksum",
            )
        }
        for row in (manifest.get("models") or [])
        if isinstance(row, dict) and str(row.get("model") or "").strip()
        and (
            not serving_only
            or str(row.get("effective_status") or "") in MODEL_POOL_SERVING_STATUSES
        )
    }


def _pipeline_modal_active8_shadow_identities(
    manifest: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    return {
        str(row.get("model") or ""): {
            key: row.get(key)
            for key in (
                "version",
                "artifact_id",
                "artifact_path",
                "metadata_path",
                "checksum",
            )
        }
        for row in (manifest.get("active8_shadow_candidates") or [])
        if isinstance(row, dict) and str(row.get("model") or "").strip()
    }


def _pipeline_modal_manifest_coverage(manifest: dict[str, Any]) -> dict[str, Any]:
    rows = [row for row in (manifest.get("models") or []) if isinstance(row, dict)]
    excluded = [
        {
            "model": str(row.get("model") or ""),
            "effective_status": str(row.get("effective_status") or ""),
            "reason": str((row.get("health") or {}).get("serving_block_reason") or "")
            or "not_serving_eligible",
        }
        for row in rows
        if str(row.get("effective_status") or "") not in MODEL_POOL_SERVING_STATUSES
    ]
    return {
        "slot_count": len(rows),
        "serving_model_count": len(rows) - len(excluded),
        "excluded_models": excluded,
    }


def _pipeline_modal_runtime_pool_from_manifest(
    serving_pool: dict[str, Any],
    manifest: dict[str, Any],
) -> dict[str, Any]:
    """Use the frozen manifest identities for both payload construction and Modal."""
    runtime_pool = dict(serving_pool)
    runtime_models: dict[str, dict[str, Any]] = {}
    for row in manifest.get("models") or []:
        if not isinstance(row, dict):
            continue
        model_name = str(row.get("model") or "").strip()
        schema = row.get("schema") if isinstance(row.get("schema"), dict) else {}
        health = row.get("health") if isinstance(row.get("health"), dict) else {}
        entry = {
            "status": str(row.get("effective_status") or "").strip(),
            "lifecycle_status": str(row.get("status") or "").strip(),
            "effective_status": str(row.get("effective_status") or "").strip(),
            "version": str(row.get("version") or "").strip(),
            "gcs_path": str(row.get("artifact_path") or "").strip(),
            "metadata_path": str(row.get("metadata_path") or "").strip(),
            "checksum": str(row.get("checksum") or "").strip(),
            "serving_artifact_id": str(row.get("artifact_id") or "").strip(),
            "serving_owner": "frozen_pipeline_modal_serving_manifest",
            "serving_eligible": health.get("serving_eligible") is True,
            "serving_block_reason": health.get("serving_block_reason"),
            "offline_gate_decision": health.get("offline_gate_decision"),
            "live_gate_status": health.get("live_gate_status"),
            "target_semantic_version": schema.get("target_semantic_version"),
            "feature_semantic_version": schema.get("feature_semantic_version"),
            "gnn_graph_semantic_version": schema.get("gnn_graph_semantic_version"),
            "selection_role": row.get("selection_role"),
            "production_effect": row.get("production_effect"),
        }
        if isinstance(schema.get("sequence_contract"), dict):
            entry["sequence_contract"] = dict(schema["sequence_contract"])
            entry["seq_len"] = schema["sequence_contract"].get("seq_len")
            entry["pred_len"] = schema["sequence_contract"].get("pred_len")
        runtime_models[model_name] = entry
    try:
        order = serving_roster_order(
            runtime_models, published=(manifest.get("active8_ensemble") or {}).get("model_order"))
    except ValueError as exc:
        raise RuntimeError("pipeline_modal_runtime_pool:model_set_invalid") from exc
    runtime_pool["models"] = runtime_models
    # Modal checks this pool against its own model_order (prediction_runtime._pool_model_order):
    # the frozen manifest's published R33 roster, never one carried over from another read.
    runtime_pool.pop("model_order", None)
    from services.alpha_model_roster import LEGACY_MODELS as _LEGACY8, TIMEXER_MODELS as _TIMEXER8
    if order not in (_LEGACY8, _TIMEXER8):  # an R33 roster, eight names included (N13 challengers)
        runtime_pool["model_order"] = list(order)
    return runtime_pool


def _pipeline_modal_expected_source_sha() -> str:
    source_sha = str(os.environ.get("STOCKVISION_SOURCE_SHA") or "").strip().lower()
    if (
        len(source_sha) != 40 or any(char not in "0123456789abcdef" for char in source_sha)
    ):
        raise RuntimeError("pipeline_modal_source_sha_missing_or_invalid")
    return source_sha


async def _attach_pipeline_modal_serving_context(state: PipelineStateV2) -> dict:
    serving_model_status, _serving_pool = await asyncio.to_thread(
        _load_active8_serving_pool
    )
    if not isinstance(_serving_pool, dict) or not _serving_pool:
        raise RuntimeError("pipeline_modal_serving_context:serving_pool_missing")
    model_status = dict(serving_model_status or {})
    active_versions: dict[str, str] = {}
    for section_name in ("models", "l2_feature_sidecars", "state_overlays"):
        section = _serving_pool.get(section_name)
        if not isinstance(section, dict):
            continue
        for model_name, entry in section.items():
            if not isinstance(entry, dict):
                continue
            status = _require_model_pool_status(
                entry,
                str(model_name),
                "pipeline_modal_serving_context",
            )
            model_status[str(model_name)] = status
            if status in MODEL_POOL_SERVING_STATUSES:
                active_versions[str(model_name)] = _require_serving_model_version(
                    entry,
                    str(model_name),
                    "pipeline_modal_serving_context",
                )
    registry_rows, active8_ensemble, active8_shadow_selection = await asyncio.gather(
        asyncio.to_thread(_pipeline_modal_registry_identity_rows, _serving_pool),
        asyncio.to_thread(_load_active8_ensemble_snapshot, _serving_pool),
        asyncio.to_thread(_pipeline_modal_active8_shadow_selection, _serving_pool),
    )
    serving_manifest, serving_manifest_digest = _build_pipeline_modal_serving_manifest(
        _serving_pool,
        registry_rows=registry_rows,
        active8_ensemble=active8_ensemble,
        active8_shadow_selection=active8_shadow_selection,
    )
    expected_source_sha = _pipeline_modal_expected_source_sha()
    for row in serving_manifest.get("models") or []:
        if not isinstance(row, dict):
            continue
        model_name = str(row.get("model") or "").strip()
        effective_status = str(row.get("effective_status") or "").strip()
        model_status[model_name] = effective_status
        active_versions.pop(model_name, None)
        if effective_status in MODEL_POOL_SERVING_STATUSES:
            active_versions[model_name] = str(row.get("version") or "").strip()
    context = {
        "schema_version": "pipeline-modal-serving-context-v1",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "model_status": _json_safe(model_status),
        "active_versions": _json_safe(active_versions),
        "expected_source_sha": expected_source_sha,
        "pool_versions_loaded": True,
        "serving_model_status": _json_safe(serving_model_status),
        "serving_pool": _json_safe(_pipeline_modal_runtime_pool_from_manifest(_serving_pool, serving_manifest)),
        "serving_manifest": serving_manifest,
        "serving_manifest_digest": serving_manifest_digest,
    }
    state["pipeline_modal_serving_context"] = context
    return context


def _serving_expected_sessions(state: dict) -> list[str] | None:
    """Return verified full-market trading sessions <= run_date from the same sealed daily
    price capture (`price_session_dates(close.parquet)` + `official_calendar_sha256`, Card #649 F3).

    Fail-closed: returns None when `official_calendar_sha256` is absent/empty or
    `reference_sessions` is absent/empty so TimeXer and ALSTM return
    `serving_calendar_reference_missing`. Never substitutes another source.
    """
    run_date = str(state.get("run_date") or "")[:10]
    explicit = state.get("serving_expected_sessions")
    if isinstance(explicit, list):
        sessions = sorted(
            {
                str(d)[:10]
                for d in explicit
                if str(d or "").strip() and (not run_date or str(d)[:10] <= run_date)
            }
        )
        return sessions or None
    packet = state.get("payload_source_observations")
    binding = packet.get("single_capture_binding") if isinstance(packet, dict) else None
    price_capture = binding.get("price_capture") if isinstance(binding, dict) else None
    if not isinstance(price_capture, dict):
        return None
    if not str(price_capture.get("official_calendar_sha256") or "").strip():
        return None
    raw = price_capture.get("reference_sessions")
    if not isinstance(raw, list) or not raw:
        return None
    sessions = sorted(
        {
            str(d)[:10]
            for d in raw
            if str(d or "").strip() and (not run_date or str(d)[:10] <= run_date)
        }
    )
    return sessions or None


def _pit_feature_source_sets(state, semantics, *, research_only: bool) -> dict:
    """Request key for PIT-trained TimeXers; absent on legacy days and for research requests."""
    sources = ((state.get("timexer_pit_feature_sources") or {}).get("sources") or {})
    if research_only or not semantics or not sources:
        return {}
    from services.formal_feature_contract import inference_feature_sources
    return {"timexer_pit_feature_sources": {version: inference_feature_sources(source, semantics)
                                            for version, source in sorted(sources.items())}}


def _r33_feature_prep_sources(state, serving_manifest) -> dict:
    """R33-NEW-11: under R33 the feature models and GNN read their rows from the sealed prep
    (the legacy daily capture and its PIT variants); absent in every other mode."""
    from services.r33_ensemble import is_r33
    if not is_r33(serving_manifest.get("active8_ensemble")):
        return {}
    base = state.get("timexer_feature_source")
    if not isinstance(base, dict) or base.get("schema_version") != "timexer-feature-source-v1":
        raise ValueError("r33_prep_source_missing")
    pit = (state.get("timexer_pit_feature_sources") or {}).get("sources") or {}
    return {"r33_feature_prep_sources": {"schema_version": "r33-feature-prep-sources-v1",
                                         "base": base, "pit": dict(sorted(pit.items()))}}


@artifact_reads
async def _build_pipeline_modal_prediction_payload(state: PipelineStateV2, *, state_gcs_uri: str,
                                                  research_only: bool = False) -> dict:
    context = state.get("pipeline_modal_serving_context")
    if research_only and not context:
        raise ValueError('l4_native_pinned_serving_context_required')
    if not isinstance(context, dict) or context.get("schema_version") != "pipeline-modal-serving-context-v1":
        context = await _attach_pipeline_modal_serving_context(state)
    model_status = dict(context.get("model_status") or {})
    active_versions = dict(context.get("active_versions") or {})
    serving_pool = dict(context.get("serving_pool") or {})
    serving_manifest = context.get("serving_manifest")
    serving_manifest_digest = str(context.get("serving_manifest_digest") or "").strip()
    if (
        not isinstance(serving_manifest, dict)
        or serving_manifest.get("schema_version") != PIPELINE_MODAL_SERVING_MANIFEST_SCHEMA
        or _pipeline_modal_canonical_digest(serving_manifest) != serving_manifest_digest
    ):
        raise RuntimeError("pipeline_modal_prediction_request:serving_manifest_invalid")

    from services.paired_nav_journal import digest
    binding=(state.get("payload_source_observations") or {}).get("single_capture_binding") or {}
    if (binding.get("schema_version") != "daily-single-capture-binding-v1"
            or binding.get("feature_source_digest") != digest(state.get("timexer_feature_source"))):
        raise ValueError("pipeline_daily_single_capture_required")
    source_packet=state["payload_source_observations"]
    from services.payload_builder import _read_frozen_payload_sources
    _read_frozen_payload_sources(source_packet, source_packet["stocks"], state["run_date"])
    saved_sequence=state.get("pipeline_sequence_observations")
    if saved_sequence is not None and (saved_sequence.get("metadata") or {}).get("source_packet_checksum") != source_packet["source_checksum"]:
        raise ValueError("pipeline_daily_sequence_capture_mismatch")
    payloads = state.get("l3_payloads") or state.get("payloads") or []
    batch_ab_key = "|".join(sorted(
        str(p.get("symbol") or p.get("stock_id") or "")
        for p in payloads
        if isinstance(p, dict) and (p.get("symbol") or p.get("stock_id"))
    ))
    predict_contract = batch_predict_contract(ab_key=batch_ab_key)
    sequence_series, sequence_dataset_meta = _pipeline_sequence_inputs(state, payloads)
    sequence_contracts = _sequence_model_contracts(
        pool=serving_pool,
        model_status=model_status,
    )
    sequence_series_by_model, sequence_excluded_by_model = _sequence_model_subsets(
        sequence_series,
        contracts=sequence_contracts,
    )
    active8_shadow_rows = {
        str(row.get("model") or ""): row
        for row in (serving_manifest.get("active8_shadow_candidates") or [])
        if isinstance(row, dict) and str(row.get("model") or "").strip()
    }
    active8_shadow_sequence_contracts: dict[str, dict[str, Any]] = {}
    for model_name in SUPPORTED_SEQUENCE_MODELS:
        row = active8_shadow_rows.get(model_name)
        if not isinstance(row, dict):
            continue
        schema = row.get("schema") if isinstance(row.get("schema"), dict) else {}
        contract = (
            schema.get("sequence_contract")
            if isinstance(schema.get("sequence_contract"), dict)
            else {}
        )
        if (
            contract.get("schema_version") != "model-serving-sequence-contract-v1"
            or str(contract.get("source") or "") != "model_artifact_registry"
            or str(contract.get("model") or "") != model_name
            or str(contract.get("version") or "") != str(row.get("version") or "")
            or str(contract.get("artifact_id") or "") != str(row.get("artifact_id") or "")
        ):
            raise RuntimeError(
                f"pipeline_modal_active8_shadow_sequence_contract_invalid:{model_name}"
            )
        active8_shadow_sequence_contracts[model_name] = {
            **contract,
            "artifact_path": str(row.get("artifact_path") or "").strip(),
        }
    (
        active8_shadow_sequence_series_by_model,
        active8_shadow_sequence_excluded_by_model,
    ) = _sequence_model_subsets(
        sequence_series,
        contracts=active8_shadow_sequence_contracts,
    )
    nav_requests = None
    from services.paper_strategy_mode import from_manifest
    single_b = from_manifest(serving_manifest,signal_date=state['run_date'])
    if isinstance(serving_manifest.get('active8_ensemble'), dict) and not single_b and not research_only:
        from services.paired_nav_l3_dispatch import prepare_candidate_requests, freeze_candidate_selection_context
        from services import kv_client
        from services.paired_nav_collection import shadow_failure
        try:
            saved_selection = state.get('paired_nav_l3_selection_context')
            declarations = (saved_selection['declarations'] if saved_selection is not None
                else kv_client.get_json('l4:nav_candidate_bundles:v1',default=None,strict=True))
            selection_context = freeze_candidate_selection_context(signal_date=state['run_date'],
                universe_frozen_at=state['decision_universe_frozen_at'], declarations=declarations,
                saved=saved_selection)
            if selection_context is not None:
                state['paired_nav_l3_selection_context'] = selection_context
            selection = prepare_candidate_requests(signal_date=state['run_date'],
                decision_cutoff=(selection_context['candidate_frozen_at'] if selection_context is not None
                    else state['decision_universe_frozen_at']), sequence_series=_json_safe(sequence_series),
                query=LEARNING_D1_CLIENT.query, project=_pipeline_modal_active8_shadow_projection,
                subsets=_sequence_model_subsets,
                strategy_bundles=declarations)
            state['paired_nav_l3_dispatch'] = selection
            nav_requests = selection['requests']
        except Exception as exc:
            # Serving still computes; NAV setup later carries this explicit
            # failure into closure instead of substituting the newest bundle.
            state['paired_nav_l3_dispatch'] = shadow_failure('l3_candidate_dispatch', exc)
    timexer_feature_source = state.get("timexer_feature_source")
    needs_timexer = ("TimeXer" in sequence_contracts or "TimeXer" in active8_shadow_sequence_contracts
        or any("TimeXer" in item.get("sequence_contracts", {}) for item in (nav_requests or [])))
    if needs_timexer:
        from services.active8_prep_lifecycle import ensure_active8_daily_prep
        contracts = [sequence_contracts, active8_shadow_sequence_contracts,
                     *[item.get("sequence_contracts", {}) for item in (nav_requests or [])]]
        semantics = {(item["TimeXer"].get("timexer") or {}).get("feature_history_schema", LEGACY_SEMANTIC)
                     for item in contracts if "TimeXer" in item}
        if not semantics <= {LEGACY_SEMANTIC, FEATURE131_SEMANTIC}:
            raise ValueError("timexer_feature_history_schema_unknown")
        if timexer_feature_source is None:
            timexer_feature_source = await ensure_active8_daily_prep(end_date=state["run_date"],
                feature_only=True, model_profile_schema_version="active8-release-model-profiles-v4-timexer-price")
            state["timexer_feature_source"] = timexer_feature_source
        from services.formal_feature_contract import inference_feature_sources
        timexer_feature_source = inference_feature_sources(timexer_feature_source, semantics)
    recovery_lineage = state.get("snapshot_recovery_lineage") if isinstance(state.get("snapshot_recovery_lineage"), dict) else {}
    sequence_input_contract_core = {
        "schema_version": "pipeline-modal-sequence-input-contract-v2",
        "serving_manifest_digest": serving_manifest_digest,
        "sequence_point_counts": _dispatch_sequence_point_counts(payloads, sequence_series),
        "by_model": {
            model_name: {
                "symbols": [
                    str(row.get("symbol") or row.get("stock_id") or "").strip()
                    for row in rows
                    if isinstance(row, dict) and (row.get("symbol") or row.get("stock_id"))
                ],
                "sequence_contract": contract,
            }
            for model_name, rows in sequence_series_by_model.items()
            for contract in [sequence_contracts.get(model_name) or {}]
        },
    }
    sequence_input_contract_core["shadow_by_model"] = {
        model_name: {
            "symbols": [
                str(row.get("symbol") or row.get("stock_id") or "").strip()
                for row in rows
                if isinstance(row, dict) and (row.get("symbol") or row.get("stock_id"))
            ],
            "sequence_contract": contract,
        }
        for model_name, rows in active8_shadow_sequence_series_by_model.items()
        for contract in [active8_shadow_sequence_contracts.get(model_name) or {}]
    }
    sequence_input_contract = {
        **sequence_input_contract_core,
        "digest": _pipeline_modal_canonical_digest(sequence_input_contract_core),
    }
    state["pipeline_modal_sequence_input_contract"] = sequence_input_contract
    request = {
        "schema_version": "pipeline-modal-prediction-request-v1",
        **({'paired_nav_l3_requests': nav_requests} if nav_requests is not None else {}),
        "run_date": state["run_date"],
        "run_id": state.get("producer_run_id"),
        "state_gcs_uri": state_gcs_uri,
        "expected_sessions": _serving_expected_sessions(state),
        # Borrow frozen inputs only until the request is synchronously sealed.
        # The runner never mutates them between construction and upload.
        "payloads": payloads,
        "predict_batch_v2_contract": predict_contract,
        "predict_batch_v2_chunk_size": int(predict_contract.get("chunk_size") or len(payloads) or 1),
        "sequence_series": sequence_series,
        "timexer_feature_source": timexer_feature_source,
        **_pit_feature_source_sets(state, semantics if needs_timexer else None, research_only=research_only),
        **_r33_feature_prep_sources(state, serving_manifest),
        "sequence_model_series_by_model": sequence_series_by_model,
        "sequence_model_contracts": _json_safe(sequence_contracts),
        "active8_shadow_sequence_series_by_model": active8_shadow_sequence_series_by_model,
        "active8_shadow_sequence_contracts": _json_safe(
            active8_shadow_sequence_contracts
        ),
        "sequence_input_contract": _json_safe(sequence_input_contract),
        "sequence_dataset_meta": {
            **sequence_dataset_meta,
            "sequence_model_contracts": {
                model_name: {
                    **contract,
                    "usable": len(sequence_series_by_model.get(model_name) or []),
                    "excluded_count": len(sequence_excluded_by_model.get(model_name) or []),
                    "excluded_symbols": (sequence_excluded_by_model.get(model_name) or [])[:20],
                }
                for model_name, contract in sequence_contracts.items()
            },
            "pit_sequence_artifact_evidence": recovery_lineage.get("sequence_artifact_evidence"),
        },
        "model_status": model_status,
        "active_versions": active_versions,
        "serving_manifest": serving_manifest,
        "serving_manifest_digest": serving_manifest_digest,
        "slot_artifact_identities": _pipeline_modal_manifest_identities(serving_manifest),
        "expected_source_sha": str(context.get("expected_source_sha") or "").strip().lower(),
        "active8_shadow_artifact_identities": _pipeline_modal_active8_shadow_identities(
            serving_manifest
        ),
        "active_artifact_identities": _pipeline_modal_manifest_identities(
            serving_manifest,
            serving_only=True,
        ),
        "serving_coverage": _pipeline_modal_manifest_coverage(serving_manifest),
        **({} if research_only else {
            "callback_url": _pipeline_modal_prediction_callback_url(),
            "callback_token": _pipeline_modal_prediction_callback_token(),
        }),
        "snapshot_recovery_lineage": _json_safe(recovery_lineage) if recovery_lineage else None,
    }
    if not research_only and 'paired_nav_atomic_inputs' in state and state['paired_nav_atomic_inputs'].get('status') != 'awaiting_paired_l3_l4_release':
        from services.paired_nav_atomic_dispatch import prepare_atomic_request
        from services.paired_nav_collection import shadow_failure
        try:
            dispatch = prepare_atomic_request(state, request)
            state['paired_nav_atomic_dispatch'] = dispatch
            if dispatch['request'] is not None:
                request['paired_nav_atomic_slates'] = dispatch['request']
        except Exception as exc:
            state['paired_nav_atomic_dispatch'] = shadow_failure('atomic_ml_dispatch', exc)
    return request


def _validate_pipeline_modal_feature_bundle_before_writes(
    state: PipelineStateV2,
    bundle: dict,
) -> dict[str, Any]:
    """Fail closed on incomplete Modal feature results before downstream writes."""
    serving_context = state.get("pipeline_modal_serving_context")
    if not isinstance(serving_context, dict) or serving_context.get("schema_version") != "pipeline-modal-serving-context-v1":
        raise RuntimeError("pipeline_modal_prediction_bundle_contract:serving_context_missing")
    expected_manifest = serving_context.get("serving_manifest")
    expected_digest = str(serving_context.get("serving_manifest_digest") or "").strip()
    if (
        not isinstance(expected_manifest, dict)
        or expected_manifest.get("schema_version") != PIPELINE_MODAL_SERVING_MANIFEST_SCHEMA
        or _pipeline_modal_canonical_digest(expected_manifest) != expected_digest
    ):
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:expected_serving_manifest_invalid"
        )
    actual_digest = str(bundle.get("serving_manifest_digest") or "").strip()
    if actual_digest != expected_digest:
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:serving_manifest_digest_mismatch"
        )
    expected_slot_identities = _pipeline_modal_manifest_identities(expected_manifest)
    actual_slot_identities = bundle.get("slot_artifact_identities")
    if (
        not isinstance(actual_slot_identities, dict)
        or actual_slot_identities != expected_slot_identities
    ):
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:slot_artifact_identity_mismatch"
        )
    expected_identities = _pipeline_modal_manifest_identities(
        expected_manifest,
        serving_only=True,
    )
    actual_identities = bundle.get("active_artifact_identities")
    if not isinstance(actual_identities, dict) or actual_identities != expected_identities:
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:active_artifact_identity_mismatch"
        )
    expected_shadow_identities = _pipeline_modal_active8_shadow_identities(
        expected_manifest
    )
    actual_shadow_identities = bundle.get("active8_shadow_artifact_identities")
    if (
        not isinstance(actual_shadow_identities, dict)
        or actual_shadow_identities != expected_shadow_identities
    ):
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:"
            "active8_shadow_artifact_identity_mismatch"
        )
    shadow_raw = bundle.get("active8_sequence_shadow_raw")
    if (
        not isinstance(shadow_raw, dict)
        or shadow_raw.get("schema_version") != "active8-sequence-shadow-bundle-v1"
        or shadow_raw.get("production_effect") is not False
        or float(shadow_raw.get("vote_weight") or 0.0) != 0.0
        or not isinstance(shadow_raw.get("candidates"), dict)
    ):
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:"
            "active8_sequence_shadow_bundle_invalid"
        )
    expected_versions = {
        model_name: str(identity.get("version") or "")
        for model_name, identity in expected_identities.items()
    }
    actual_versions = bundle.get("active_artifact_versions")
    if not isinstance(actual_versions, dict) or actual_versions != expected_versions:
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:active_artifact_version_mismatch"
        )
    expected_coverage = _pipeline_modal_manifest_coverage(expected_manifest)
    actual_coverage = bundle.get("serving_coverage")
    if not isinstance(actual_coverage, dict) or actual_coverage != expected_coverage:
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:serving_coverage_mismatch"
        )
    expected_sequence_input_contract = state.get("pipeline_modal_sequence_input_contract")
    actual_sequence_input_contract = bundle.get("sequence_input_contract")
    if not isinstance(expected_sequence_input_contract, dict):
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:sequence_input_contract_missing"
        )
    expected_sequence_core = {
        key: value
        for key, value in expected_sequence_input_contract.items()
        if key != "digest"
    }
    if (
        expected_sequence_input_contract.get("schema_version")
        != "pipeline-modal-sequence-input-contract-v2"
        or expected_sequence_input_contract.get("serving_manifest_digest")
        != expected_digest
        or expected_sequence_input_contract.get("digest")
        != _pipeline_modal_canonical_digest(expected_sequence_core)
        or not isinstance(actual_sequence_input_contract, dict)
        or actual_sequence_input_contract != expected_sequence_input_contract
    ):
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:sequence_input_contract_mismatch"
        )
    shadow_inputs_by_model = expected_sequence_input_contract.get("shadow_by_model")
    if not isinstance(shadow_inputs_by_model, dict):
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:shadow_sequence_input_models_missing"
        )
    shadow_outputs = shadow_raw.get("candidates") or {}
    if set(shadow_outputs) != set(shadow_inputs_by_model):
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:"
            "active8_sequence_shadow_model_set_mismatch"
        )
    for model_name, contract in shadow_inputs_by_model.items():
        output = shadow_outputs.get(model_name)
        expected_identity = expected_shadow_identities.get(model_name)
        if (
            not isinstance(contract, dict)
            or not isinstance(output, dict)
            or not isinstance(expected_identity, dict)
            or output.get("identity") != expected_identity
        ):
            raise RuntimeError(
                "pipeline_modal_prediction_bundle_contract:"
                f"active8_sequence_shadow_identity_mismatch:{model_name}"
            )
        status = str(output.get("status") or "")
        results = output.get("results")
        if not isinstance(results, list):
            raise RuntimeError(
                "pipeline_modal_prediction_bundle_contract:"
                f"active8_sequence_shadow_results_invalid:{model_name}"
            )
        if status != "complete":
            if results:
                raise RuntimeError(
                    "pipeline_modal_prediction_bundle_contract:"
                    f"active8_sequence_shadow_partial_results:{model_name}"
                )
            continue
        expected_shadow_symbols = {
            str(symbol)
            for symbol in (contract.get("symbols") or [])
            if str(symbol).strip()
        }
        observed_shadow_symbols = {
            str(row.get("symbol") or "").strip()
            for row in results
            if isinstance(row, dict) and not row.get("error")
        }
        if (
            len(results) != len(expected_shadow_symbols)
            or len(observed_shadow_symbols) != len(expected_shadow_symbols)
            or observed_shadow_symbols != expected_shadow_symbols
        ):
            raise RuntimeError(
                "pipeline_modal_prediction_bundle_contract:"
                f"active8_sequence_shadow_cardinality_mismatch:{model_name}"
            )
        expected_candidate = next(
            (
                row
                for row in (expected_manifest.get("active8_shadow_candidates") or [])
                if isinstance(row, dict) and row.get("model") == model_name
            ),
            {},
        )
        for row in results:
            if (
                not isinstance(row, dict)
                or row.get("artifact_id") != expected_identity.get("artifact_id")
                or row.get("artifact_checksum") != expected_identity.get("checksum")
                or row.get("candidate_type") != expected_candidate.get("candidate_type")
                or row.get("production_effect") is not False
                or float(row.get("vote_weight") or 0.0) != 0.0
            ):
                raise RuntimeError(
                    "pipeline_modal_prediction_bundle_contract:"
                    f"active8_sequence_shadow_result_identity_mismatch:{model_name}"
                )

    sequence_inputs_by_model = expected_sequence_input_contract.get("by_model")
    if not isinstance(sequence_inputs_by_model, dict):
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:sequence_input_models_missing"
        )

    schema_version = str(bundle.get("schema_version") or "").strip()
    expected_source_sha = str(serving_context.get("expected_source_sha") or "").strip().lower()
    actual_source_sha = str(bundle.get("modal_source_sha") or "").strip().lower()
    if not expected_source_sha or actual_source_sha != expected_source_sha:
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:modal_source_sha_mismatch"
        )

    if schema_version != "pipeline-modal-prediction-bundle-v1":
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:invalid_schema:"
            f"{schema_version or '<missing>'}"
        )

    payloads = state.get("l3_payloads") or state.get("payloads") or []
    expected_symbols = [
        str(row.get("symbol") or row.get("stock_id") or "").strip()
        for row in payloads
        if isinstance(row, dict)
    ]
    expected_symbols = [symbol for symbol in expected_symbols if symbol]
    expected_symbol_set = set(expected_symbols)
    expected_duplicates = sorted({
        symbol for symbol in expected_symbols if expected_symbols.count(symbol) > 1
    })
    if not expected_symbols or expected_duplicates:
        raise RuntimeError(
            "pipeline_modal_prediction_bundle_contract:invalid_expected_symbols:"
            + json.dumps(
                {
                    "count": len(expected_symbols),
                    "duplicates": expected_duplicates[:20],
                },
                ensure_ascii=False,
                sort_keys=True,
            )
        )

    model_status = serving_context.get("model_status")
    if not isinstance(model_status, dict):
        raise RuntimeError("pipeline_modal_prediction_bundle_contract:model_status_missing")

    def _status(model_name: str) -> str:
        raw = model_status.get(model_name)
        if isinstance(raw, dict):
            raw = raw.get("status")
        return str(raw or "").strip()

    # GNN has its own formal full-universe validator; sequence models keep their
    # existing eligibility-aware validators. Shadow/challenger models are never
    # part of this feature-result closure contract.
    required_feature_models = [
        model_name
        for model_name in CORE_CROSS_SECTIONAL_ALPHA_MODELS
        if model_name != "GNN" and _status(model_name) in MODEL_POOL_SERVING_STATUSES
    ]
    if not required_feature_models:
        raise RuntimeError("pipeline_modal_prediction_bundle_contract:active_feature_models_missing")

    results = bundle.get("predict_batch_v2_results")
    if not isinstance(results, list):
        raise RuntimeError("pipeline_modal_prediction_bundle_contract:feature_results_not_list")

    observed_symbols: list[str] = []
    invalid_row_indexes: list[int] = []
    row_errors: dict[str, str] = {}
    missing_active_feature_ranks: dict[str, list[str]] = {}
    for index, row in enumerate(results):
        if not isinstance(row, dict):
            invalid_row_indexes.append(index)
            continue
        symbol = str(row.get("symbol") or row.get("stock_id") or "").strip()
        if not symbol:
            invalid_row_indexes.append(index)
            continue
        observed_symbols.append(symbol)
        if row.get("error"):
            row_errors[symbol] = str(row.get("error"))[:500]
            continue
        rank_scores = row.get("rank_scores")
        missing_models: list[str] = []
        for model_name in required_feature_models:
            value = rank_scores.get(model_name) if isinstance(rank_scores, dict) else None
            try:
                valid = value is not None and math.isfinite(float(value))
            except (TypeError, ValueError):
                valid = False
            if not valid:
                missing_models.append(model_name)
        if missing_models:
            missing_active_feature_ranks[symbol] = missing_models

    observed_symbol_set = set(observed_symbols)
    duplicate_symbols = sorted({
        symbol for symbol in observed_symbols if observed_symbols.count(symbol) > 1
    })
    missing_symbols = sorted(expected_symbol_set - observed_symbol_set)
    unexpected_symbols = sorted(observed_symbol_set - expected_symbol_set)
    try:
        bundle_n_input = int(bundle.get("n_input"))
    except (TypeError, ValueError):
        bundle_n_input = -1
    cardinality_mismatch = (
        bundle_n_input != len(expected_symbols)
        or len(results) != len(expected_symbols)
        or len(observed_symbols) != len(expected_symbols)
    )
    blockers = {
        "cardinality_mismatch": cardinality_mismatch,
        "expected_count": len(expected_symbols),
        "bundle_n_input": bundle_n_input,
        "result_count": len(results),
        "observed_symbol_count": len(observed_symbols),
        "invalid_row_indexes": invalid_row_indexes[:20],
        "duplicate_symbols": duplicate_symbols[:20],
        "missing_symbols": missing_symbols[:20],
        "unexpected_symbols": unexpected_symbols[:20],
        "row_errors": dict(list(row_errors.items())[:20]),
        "missing_active_feature_ranks": dict(list(missing_active_feature_ranks.items())[:20]),
        "required_feature_models": required_feature_models,
    }
    # R33: a symbol's row error or missing model rank is that symbol's coverage
    # (prediction_missing / z=0, spec §3.2), not the day's failure; the structural
    # closure (cardinality, duplicates, membership) stays fail-closed.
    from services.r33_ensemble import is_r33
    r33 = is_r33(expected_manifest.get("active8_ensemble"))
    blockers["r33_unscored_not_blocking"] = r33
    if any((
        cardinality_mismatch,
        invalid_row_indexes,
        duplicate_symbols,
        missing_symbols,
        unexpected_symbols,
        row_errors and not r33,
        missing_active_feature_ranks and not r33,
    )):
        raise RuntimeError(
            "pipeline_modal_active_feature_closure_failed:"
            + json.dumps(blockers, ensure_ascii=False, sort_keys=True)
        )
    runtime_model_bundle_keys = {
        "GNN": "gnn_graphsage_raw",
        "TimeXer": "timexer_raw",
        "DLinear": "dlinear_raw",
        "PatchTST": "patchtst_raw",
        "iTransformer": "itransformer_raw",
        "ALSTM": "alstm_raw",
        "ModernNCA": "modernnca_raw",
        "ModernNCA_MKT16O": "modernnca_mkt16o_raw",
        "MASTER": "master_raw",
        "MASTER_RESID3": "master_resid3_raw",
        "MASTER_MKT16O": "master_mkt16o_raw",
        "MASTER_RESID3_MKT16O": "master_resid3_mkt16o_raw",
    }
    # Full-universe runtime families: every payload symbol, no sequence-membership contract.
    universe_runtime_models = ("GNN", "ALSTM", "ModernNCA", "ModernNCA_MKT16O", "MASTER", "MASTER_RESID3", "MASTER_MKT16O", "MASTER_RESID3_MKT16O")
    required_runtime_models = [
        model_name
        for model_name in runtime_model_bundle_keys
        if _status(model_name) in MODEL_POOL_SERVING_STATUSES
        and (
            model_name in universe_runtime_models
            or bool(
                (sequence_inputs_by_model.get(model_name) or {}).get("symbols")
                if isinstance(sequence_inputs_by_model.get(model_name), dict)
                else []
            )
        )
    ]
    runtime_closure: dict[str, Any] = {}
    for model_name in required_runtime_models:
        bundle_key = runtime_model_bundle_keys[model_name]
        raw = bundle.get(bundle_key)
        rows = raw.get("results") if isinstance(raw, dict) else None
        observed: list[str] = []
        invalid_indexes: list[int] = []
        errors: dict[str, str] = {}
        model_expected_symbols = expected_symbols
        if model_name not in universe_runtime_models:
            model_contract = sequence_inputs_by_model.get(model_name)
            model_expected_symbols = (
                list(model_contract.get("symbols") or [])
                if isinstance(model_contract, dict)
                else []
            )
        model_expected_symbol_set = set(model_expected_symbols)
        if isinstance(rows, list):
            for index, row in enumerate(rows):
                if not isinstance(row, dict):
                    invalid_indexes.append(index)
                    continue
                symbol = str(row.get("symbol") or row.get("stock_id") or "").strip()
                if not symbol:
                    invalid_indexes.append(index)
                    continue
                observed.append(symbol)
                if row.get("error"):
                    errors[symbol] = str(row.get("error"))[:500]
        duplicates = sorted({
            symbol for symbol in observed if observed.count(symbol) > 1
        })
        observed_set = set(observed)
        model_blockers = {
            "payload_error": (
                str(raw.get("error"))[:500]
                if isinstance(raw, dict) and raw.get("error")
                else None
            ),
            "results_not_list": not isinstance(rows, list),
            "expected_count": len(model_expected_symbols),
            "result_count": len(rows) if isinstance(rows, list) else -1,
            "observed_symbol_count": len(observed),
            "invalid_row_indexes": invalid_indexes[:20],
            "duplicate_symbols": duplicates[:20],
            "missing_symbols": sorted(model_expected_symbol_set - observed_set)[:20],
            "unexpected_symbols": sorted(observed_set - model_expected_symbol_set)[:20],
            "row_errors": dict(list(errors.items())[:20]),
        }
        runtime_closure[model_name] = model_blockers
        if any((
            model_blockers["payload_error"],
            model_blockers["results_not_list"],
            model_blockers["result_count"] != len(model_expected_symbols),
            len(observed) != len(model_expected_symbols),
            invalid_indexes,
            duplicates,
            model_blockers["missing_symbols"],
            model_blockers["unexpected_symbols"],
            errors and not r33,
        )):
            raise RuntimeError(
                f"pipeline_modal_{model_name.lower()}_closure_failed:"
                + json.dumps(model_blockers, ensure_ascii=False, sort_keys=True)
            )
    blockers["required_runtime_models"] = required_runtime_models
    blockers["runtime_model_closure"] = runtime_closure
    return blockers


def _merge_pipeline_state_update(state: PipelineStateV2, update: dict | None) -> None:
    if not update:
        return
    errors = update.get("errors")
    for key, value in update.items():
        if key != "errors":
            state[key] = value
    if errors:
        state["errors"] = list(state.get("errors") or []) + list(errors)


PIPELINE_ADVISORY_ERROR_PREFIXES = (
    "llm_reasons:",
    "persona_opinions:",
    "opb_pre_plan_replay:",
    "learning_outbox:",
)


def classify_pipeline_terminal_errors(errors: Any) -> dict[str, list[str]]:
    """Separate advisory enrichment failures from data/serving closure failures."""
    normalized = [str(item).strip() for item in (errors or []) if str(item).strip()]
    advisory = [
        item
        for item in normalized
        if item.lower().startswith(PIPELINE_ADVISORY_ERROR_PREFIXES)
    ]
    critical = [item for item in normalized if item not in advisory]
    return {"critical": critical, "advisory": advisory}


def classify_pipeline_terminal_invariants(metrics: Any) -> list[str]:
    """Validate serving/data closure without treating safe abstention as failure."""
    values = metrics if isinstance(metrics, dict) else {}
    blockers: list[str] = []

    def _int(name: str) -> int:
        try:
            return int(values.get(name, 0) or 0)
        except (TypeError, ValueError):
            return 0

    prediction_seed_symbols = _int("prediction_seed_symbols")
    prediction_symbols = _int("prediction_symbols")
    # R33: a seed name the attested rank pool left unscored closes the seed as a per-name gap.
    closed_seed_symbols = prediction_symbols + _int("r33_unscored_missing_prediction_count")
    if prediction_seed_symbols <= 0:
        blockers.append("pipeline_terminal_invariant:prediction_seed_symbols_missing")
    if _int("predictions_written") <= 0:
        blockers.append("pipeline_terminal_invariant:prediction_rows_missing")
    if prediction_symbols <= 0:
        blockers.append("pipeline_terminal_invariant:prediction_symbols_missing")
    if prediction_seed_symbols > 0 and closed_seed_symbols != prediction_seed_symbols:
        blockers.append(
            "pipeline_terminal_invariant:prediction_symbol_count_mismatch:"
            f"actual={closed_seed_symbols}:expected={prediction_seed_symbols}"
        )
    if values.get("prediction_symbol_closure_passed") is not True:
        blockers.append("pipeline_terminal_invariant:prediction_symbol_closure_failed")
    if "incomplete_active_model_symbols" not in values:
        blockers.append("pipeline_terminal_invariant:active_model_symbol_closure_missing")
    else:
        incomplete_models = _int("incomplete_active_model_symbols")
        if incomplete_models != 0:
            blockers.append(
                "pipeline_terminal_invariant:active_model_symbol_closure_failed:"
                f"count={incomplete_models}"
            )

    recommendation_seed_rows = _int("recommendation_seed_rows")
    recommendation_closed_rows = _int("recommendation_closed_rows")
    if recommendation_seed_rows <= 0:
        blockers.append("pipeline_terminal_invariant:recommendation_seed_rows_missing")
    if "recommendation_closed_rows" not in values:
        blockers.append("pipeline_terminal_invariant:recommendation_closed_rows_missing")
    elif recommendation_seed_rows > 0 and recommendation_closed_rows != recommendation_seed_rows:
        blockers.append(
            "pipeline_terminal_invariant:recommendation_row_count_mismatch:"
            f"actual={recommendation_closed_rows}:expected={recommendation_seed_rows}"
        )
    if values.get("recommendation_row_closure_passed") is not True:
        blockers.append("pipeline_terminal_invariant:recommendation_row_closure_failed")
    return blockers


def _l1_no_new_entries_result(state: PipelineStateV2, *, run_date: str, elapsed: float) -> dict:
    """A completed session with no new entries: L2/L3/L4 never ran, so it has no predictions and no plan."""
    evidence = state["l1_no_new_entries"]
    errors = list(dict.fromkeys(state.get("errors") or []))
    classified = classify_pipeline_terminal_errors(errors)
    result = {
        "status": "error" if classified["critical"] else "completed",
        "run_date": run_date,
        "elapsed_s": round(elapsed, 1),
        "entry_decision": "no_new_entries",
        "l1_empty_reason": evidence["l1_empty_reason"],
        "metrics": {
            **(state.get("metrics") or {}),
            "entry_decision": "no_new_entries",
            "l1_no_new_entries": evidence,
            "predictions_written": 0,
            "recommendation_seed_rows": 0,
            "l4_plan_publication": {"status": "not_applicable", "reason": "l1_no_new_entries"},
            "dataset_snapshot_export": {"status": "not_applicable", "reason": "l1_no_new_entries"},
            "screener_seed_drop_audit": state.get("screener_seed_drop_audit"),
        },
        "errors": errors,
        "advisory_errors": classified["advisory"],
        "critical_errors": classified["critical"],
        "terminal_invariant_errors": [],
    }
    if classified["critical"]:
        result["error"] = "; ".join(classified["critical"][:3])
    return result


def _pipeline_terminal_result(state: PipelineStateV2, *, run_date: str, elapsed: float) -> dict:
    if state.get("l1_no_new_entries"):
        return _l1_no_new_entries_result(state, run_date=run_date, elapsed=elapsed)
    from services.paired_nav_pipeline import pipeline_shadow_errors
    if state.get('premarket_execution_scope') == 'postclose':
        # After-close research never owns NAV closure; the serving receipt closed the morning.
        nav_errors = []
    else:
        nav_errors = pipeline_shadow_errors(state.get('paired_nav_collection'))
    errors = list(dict.fromkeys([*list(state.get('errors') or []), *nav_errors]))
    classified = classify_pipeline_terminal_errors(errors)
    invariant_errors = classify_pipeline_terminal_invariants(state.get("metrics"))
    nav_context = ((state.get('pipeline_modal_serving_context') or {}).get('serving_manifest') or {}).get('active8_nav_inference')
    if nav_context is not None or state.get('nav_inference_receipt') is not None:
        expected = state.get('nav_inference_receipt') or {}
        observed = (state.get('metrics') or {}).get('active8_nav_execution') or {}
        if (not expected or not nav_context or expected.get('context_checksum') != nav_context.get('context_checksum')
                or expected.get('run_date') != run_date
                or observed.get('execution_checksum') != expected.get('execution_checksum')
                or observed.get('readback_verified') is not True or observed.get('executed') is not True):
            invariant_errors.append('pipeline_terminal_invariant:nav_inference_execution_unverified')
    critical_errors = list(dict.fromkeys([*classified["critical"], *invariant_errors]))
    result = {
        "status": "error" if critical_errors else "completed",
        "run_date": run_date,
        "elapsed_s": round(elapsed, 1),
        "metrics": state.get("metrics", {}),
        "errors": errors,
        "advisory_errors": classified["advisory"],
        "critical_errors": critical_errors,
        "terminal_invariant_errors": invariant_errors,
        "paired_nav_collection": state.get('paired_nav_collection'),
    }
    if state.get("l4_held_risk_load") is not None:
        result["l4_held_risk_load"] = state["l4_held_risk_load"]
    if state.get("l4_beta_reference") is not None:
        result["l4_beta_reference"] = state["l4_beta_reference"]
    if state.get("l4_extreme_vol_admission_alert") is not None:
        result["l4_extreme_vol_admission_alert"] = state["l4_extreme_vol_admission_alert"]
    if critical_errors:
        result["error"] = "; ".join(critical_errors[:3])
    return result


def _assert_pipeline_canonical_window(state: PipelineStateV2) -> None:
    if state.get('premarket_execution_scope')=='postclose':
        # Research can use the original published state after its allocation
        # window. It may not create another formal plan or write recommendations.
        from services.premarket_publication import read as read_publication
        receipt=read_publication(state['run_date'],state['producer_run_id'])
        if (not receipt or receipt['context_checksum']!=(state.get('premarket_context') or {}).get('checksum')
                or receipt['plan_id']!=(state.get('l4_pending_plan') or {}).get('plan_id')):
            raise ValueError('postclose_original_publication_unverified')
        if datetime.now(timezone.utc) < datetime.fromisoformat(receipt['trade_date']+'T13:30:00+08:00'):
            raise ValueError('postclose_before_market_close')
        return
    recovery = state.get("snapshot_recovery_lineage")
    if isinstance(recovery, dict) and (
        recovery.get("schema_version") == "pipeline-snapshot-recovery-lineage-v1"
        and recovery.get("recovery_scope") == "serving_contract_only"
        and recovery.get("eligible_for_native_learning") is False
    ):
        return
    assert_canonical_window_open(state["run_date"])


async def _run_pipeline_nodes(state: PipelineStateV2, nodes: list[Any]) -> PipelineStateV2:
    from services.runtime_phase_metrics import measured_phase
    from services.pipeline_progress import phase, node_result_status
    from services.pipeline_input_events import InputDeferred
    for node in nodes:
        name = getattr(node, "__name__", type(node).__name__)
        async with phase(name, deferred_exception=InputDeferred) as outcome:
            with measured_phase(name):
                update = await node(state)
                outcome['status'] = node_result_status(name, update)
                _merge_pipeline_state_update(state, update)
    return state


# ??????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????
# Build graph
# ??????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????

_graph_singleton: Any = None


def build_graph():
    """Build and compile the LangGraph StateGraph."""
    g = StateGraph(PipelineStateV2)

    # 2026-04-08 P2: Retry policy for ml_predict ??protects against transient
    # Modal infra failures (grpc disconnect, control plane hiccup). Per-task
    # timeouts are already caught per-item by P1 return_exceptions, so retry
    # only fires when batch_predict itself raises (rare).
    ml_retry = RetryPolicy(
        max_attempts=2,
        initial_interval=2.0,
        backoff_factor=2.0,
        jitter=True,
    )

    g.add_node("load_inputs",       node_load_inputs)
    g.add_node("load_market_env",   node_load_market_env)
    g.add_node("compute_sector_flow", node_compute_sector_flow)
    g.add_node("compute_pit_residual_shadow", node_compute_pit_residual_shadow)
    g.add_node("build_payloads",    node_build_payloads)
    g.add_node("prepare_sequence_inputs", node_prepare_sequence_inputs, retry=ml_retry)
    g.add_node("l3_formal_predict", node_l3_formal_predict, retry=ml_retry)
    g.add_node("compute_personas", node_compute_personas)
    g.add_node("recommend",         node_recommend)
    g.add_node("gen_llm_reasons",   node_llm_reasons)
    g.add_node("write_d1",          node_write_d1)
    g.add_node("paired_nav_setup",  node_paired_nav_setup)
    g.add_node("export_dataset_snapshot", node_export_dataset_snapshot)

    # Keep D1-heavy sector_flow out of the hot-path fan-out. The 22:00 chain
    # already runs indicator + screener writes, and parallel D1 readers can trip
    # Cloudflare D1 queued-too-long 429s.
    g.set_entry_point("load_inputs")
    # board#519 A: an explicit empty-L1 session ends after its inputs; nothing downstream has a candidate.
    g.add_conditional_edges("load_inputs",
        lambda state: END if state.get("l1_no_new_entries") else "load_market_env",
        {END: END, "load_market_env": "load_market_env"})
    # Strategy replacement evidence is evaluated outside the formal night.
    g.add_edge("load_market_env",     "build_payloads")
    g.add_edge("build_payloads",      "prepare_sequence_inputs")
    g.add_edge("prepare_sequence_inputs", "l3_formal_predict")
    g.add_edge("l3_formal_predict",   "compute_personas")
    g.add_edge("compute_personas",    "recommend")
    g.add_edge("recommend",           "gen_llm_reasons")
    g.add_edge("gen_llm_reasons",     "write_d1")
    g.add_edge("write_d1",            "paired_nav_setup")
    g.add_edge("paired_nav_setup",    "compute_sector_flow")
    g.add_edge("compute_sector_flow", "compute_pit_residual_shadow")
    g.add_edge("compute_pit_residual_shadow", "export_dataset_snapshot")
    g.add_edge("export_dataset_snapshot", END)

    # Checkpointer disabled for now:
    # - Local sqlite checkpointing is not durable in Cloud Run /tmp.
    # - langgraph-checkpoint-sqlite is intentionally not installed; adding it
    #   back would reintroduce an unused dependency owner and leave OSV debt.
    # - Cloud Run /tmp is ephemeral so checkpoint loses across restarts anyway
    # Phase 2 future: D1-backed AsyncSqliteSaver subclass for true resume support
    compiled = g.compile()
    logger.info("[Pipeline V2] Compiled without checkpointer (Cloud Run ephemeral /tmp)")
    return compiled


def get_graph():
    """Lazy singleton ??build once per Cloud Run container."""
    global _graph_singleton
    if _graph_singleton is None:
        _graph_singleton = build_graph()
    return _graph_singleton


# ??????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????
def _spawn_pipeline_prediction_bundle_from_artifact(modal_payload: dict[str, Any]) -> dict[str, Any]:
    from services import modal_client

    from services.pipeline_prediction_recovery import register_request
    request_ref = write_pipeline_modal_request_artifact(modal_payload)
    register_request(request_ref)
    try:
        spawn_info = modal_client.spawn_pipeline_prediction_bundle(request_ref)
    except Exception:
        # Registry is durable before dispatch; watchdog retries the SAME request.
        spawn_info = {'status': 'dispatch_uncertain', 'function_name': 'pipeline_prediction_bundle'}
    return {
        **spawn_info,
        "request_gcs_uri": request_ref["request_gcs_uri"],
        "request_generation": request_ref["request_generation"],
        "request_sha256": request_ref["request_sha256"],
        "request_uncompressed_bytes": request_ref["request_uncompressed_bytes"],
        "request_compressed_bytes": request_ref["request_compressed_bytes"],
    }


# Public runner
# ??????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????????

async def _best_effort_drain_learning_outbox(state: PipelineStateV2) -> None:
    """Evening-chain drain hook: replay any pending Learning outbox entries without blocking serving."""
    if not os.environ.get("GCS_BUCKET_NAME", "").strip():
        return
    try:
        from services.d1_domain_client import D1DataDomain, client_for_domain
        from services.learning_write_outbox import drain_pending

        summary = await asyncio.to_thread(
            drain_pending,
            learning_query=LEARNING_D1_CLIENT.query,
            learning_writer=LEARNING_D1_CLIENT.batch_execute,
            paper_query=client_for_domain(D1DataDomain.PAPER).query,
        )
        state.setdefault("metrics", {})["learning_outbox_drain"] = summary
        if summary.get("advisories"):
            state.setdefault("errors", []).extend(summary["advisories"])
        if summary.get("drained_count") or summary.get("failed_count"):
            logger.info("[Pipeline V2] Evening learning outbox drain: %s", summary)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[Pipeline V2] Evening learning outbox drain failed (non-blocking): %s", exc)
        state.setdefault("errors", []).append(f"learning_outbox:evening_drain_error:{type(exc).__name__}")


async def run_pipeline_v2(run_date: str = "", producer_run_id: str = "") -> dict:
    """
    Execute the full pipeline V2.

    Args:
        run_date: TW date YYYY-MM-DD (default: today TW)

    Returns:
        {status, run_date, metrics, errors}
    """
    if not run_date:
        from datetime import datetime, timezone, timedelta
        tw_now = datetime.now(timezone.utc) + timedelta(hours=8)
        run_date = tw_now.strftime("%Y-%m-%d")

    initial_state: PipelineStateV2 = {
        "run_date": run_date,
        "producer_run_id": producer_run_id or f"pipeline-v2:{run_date}",
        "errors": [],
        "metrics": {},
    }

    logger.info(f"[Pipeline V2] Starting for {run_date}")
    t0 = asyncio.get_event_loop().time()

    graph = get_graph()
    try:
        await _best_effort_drain_learning_outbox(initial_state)
        # No checkpointer ??no config needed
        from services.premarket_pipeline import enabled as premarket_enabled, seal_l3, l3_handoff_result
        if premarket_enabled():
            await _run_pipeline_nodes(initial_state,[node_load_inputs])
            if initial_state.get("l1_no_new_entries"):
                return _l1_no_new_entries_result(initial_state, run_date=run_date,
                    elapsed=asyncio.get_event_loop().time() - t0)
            await _run_pipeline_nodes(initial_state,[node_load_market_env,
                node_build_payloads,node_prepare_sequence_inputs,node_l3_formal_predict])
            receipt=await asyncio.to_thread(seal_l3,initial_state)
            return l3_handoff_result(initial_state,receipt)
        final_state = await graph.ainvoke(initial_state)
        elapsed = asyncio.get_event_loop().time() - t0
        logger.info(f"[Pipeline V2] Completed in {elapsed:.1f}s: {final_state.get('metrics', {})}")
        return _pipeline_terminal_result(final_state, run_date=run_date, elapsed=elapsed)
    except Exception as e:
        elapsed = asyncio.get_event_loop().time() - t0
        logger.exception(f"[Pipeline V2] Failed after {elapsed:.1f}s")
        return {
            "status": "error",
            "run_date": run_date,
            "elapsed_s": round(elapsed, 1),
            "error": str(e),
        }


def _seal_l2_inputs_sync(state: PipelineStateV2) -> tuple[str, str]:
    """Encode L2 state once, upload partial_state, and seal checkpoint from the same in-memory bytes (HC-07 P1-1/P1-3)."""
    from google.cloud import storage
    from services.pipeline_input_events import seal_checkpoint
    from services.runtime_phase_metrics import measured_phase

    run_date = state["run_date"]
    producer_run_id = state.get("producer_run_id") or f"pipeline-v2:{run_date}"
    bucket_name, blob_name = _pipeline_async_bucket_and_blob(run_date=run_date, producer_run_id=producer_run_id)
    with measured_phase("seal_l2_inputs.encode"):
        persisted_state = {key: value for key, value in state.items() if key != "l3_payloads"}
        payloads = persisted_state.get("payloads") if isinstance(persisted_state.get("payloads"), list) else []
        persisted_state["pipeline_payload_identity"] = build_pipeline_payload_identity(payloads)
        payload = {
            "schema_version": STATE_SCHEMA_V2,
            "run_date": run_date,
            "producer_run_id": producer_run_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "state": persisted_state,
        }
        raw = encode_pipeline_state_envelope(payload)
    with measured_phase("seal_l2_inputs.upload"):
        storage.Client().bucket(bucket_name).blob(blob_name).upload_from_string(
            raw,
            content_type="application/gzip",
        )
        original_uri = f"gs://{bucket_name}/{blob_name}"
    with measured_phase("seal_l2_inputs.seal"):
        checkpoint_uri = seal_checkpoint(state, raw)
    return original_uri, checkpoint_uri


async def _continue_pipeline_after_l2(state: PipelineStateV2) -> dict:
    from services.pipeline_input_events import InputDeferred
    from services.pipeline_progress import phase
    run_date = state['run_date']
    t0 = asyncio.get_event_loop().time()
    assert_canonical_window_open(run_date)
    try:
        # Seal observable L2 inputs before a detached dependency can complete.
        from services.pipeline_input_events import input_context
        async with phase('seal_l2_inputs'):
            original_uri, checkpoint_uri = await asyncio.to_thread(_seal_l2_inputs_sync, state)
        async with phase('prepare_prediction_request', deferred_exception=InputDeferred):
            with input_context(state, checkpoint_uri):
                modal_payload = await _build_pipeline_modal_prediction_payload(state, state_gcs_uri="")
            assert_canonical_window_open(run_date)
            state_gcs_uri = await asyncio.to_thread(_write_pipeline_async_state_artifact, state)
            modal_payload["state_gcs_uri"] = state_gcs_uri

        async with phase('dispatch_prediction'):
            spawn_info = await asyncio.to_thread(_spawn_pipeline_prediction_bundle_from_artifact, modal_payload)
        elapsed = asyncio.get_event_loop().time() - t0
        return {
            "status": "deferred",
            "deferred_reason": "modal_prediction_callback",
            "run_date": run_date,
            "elapsed_s": round(elapsed, 1),
            "metrics": {
                "async_modal_prediction": {
                    "status": "triggered",
                    "state_gcs_uri": state_gcs_uri,
                    "function_call_id": spawn_info.get("function_call_id"),
                    "function_name": spawn_info.get("function_name"),
                    "n_input": spawn_info.get("n_input"),
                    "callback_configured": spawn_info.get("callback_configured"),
                    "request_gcs_uri": spawn_info.get("request_gcs_uri"),
                    "request_generation": spawn_info.get("request_generation"),
                    "request_sha256": spawn_info.get("request_sha256"),
                    "request_uncompressed_bytes": spawn_info.get("request_uncompressed_bytes"),
                    "request_compressed_bytes": spawn_info.get("request_compressed_bytes"),
                },
                "sequence_input_summary": state.get("sequence_input_summary") or {},
            },
            "errors": list(state.get("errors") or []),
        }
    except InputDeferred as deferred:
        return deferred.result(run_date)


async def run_pipeline_v2_from_input_event(*, stage_path: str, run_date: str, producer_run_id: str) -> dict:
    from services.pipeline_input_events import resume_state, claim_consumption, finish_consumption, InputDeferred
    state = resume_state(stage_path, run_id=producer_run_id, run_date=run_date)
    try:
        previous = claim_consumption(stage_path)
    except InputDeferred as pending:
        return pending.result(run_date)
    if previous is not None:
        return previous
    resume_phase=state.pop('_pipeline_input_resume_phase', None)
    result = (await _continue_pipeline_before_l2(state) if resume_phase == 'pre_l2'
              else await _continue_pipeline_after_l2(state))
    finish_consumption(stage_path, result)
    return result


async def _continue_pipeline_before_l2(state: PipelineStateV2, *, first_capture: bool = False) -> dict:
    """Resume the same frozen pre-L2 inputs after snapshot/prep completion."""
    from services.pipeline_input_events import InputDeferred, input_context, seal_pre_l2_checkpoint
    from services.pipeline_progress import phase
    from services.pipeline_runtime_preflight import verify_pipeline_runtime
    context=state.get('pipeline_modal_serving_context') or {}
    # A resume re-verifies after the input wait; reporting it as the first
    # capture would stretch the input-freeze stage over that wait.
    async with phase('node_prepare_l2_inputs' if first_capture else 'node_resume_l2_inputs',
                     deferred_exception=InputDeferred):
        await verify_pipeline_runtime(expected_source_sha=context.get('expected_source_sha'))
        assert_canonical_window_open(state['run_date'])
        # Freeze raw observations before a dependency can suspend this invocation.
        # Otherwise a resumed build would capture newer observations for this run.
        if state.get('payload_source_observations') is None:
            from services.payload_builder import capture_payload_sources
            state['payload_source_observations']=await asyncio.to_thread(
                capture_payload_sources,state['active_stocks'],state['run_date'])
        checkpoint_uri=await asyncio.to_thread(seal_pre_l2_checkpoint,state)
    try:
        with input_context(state,checkpoint_uri,resume_phase='pre_l2'):
            await _run_pipeline_nodes(state,[node_build_payloads])
        await _run_pipeline_nodes(state,[node_prepare_sequence_inputs])
        state['pipeline_payload_identity']=build_pipeline_payload_identity(state.get('payloads') or [])
        return await _continue_pipeline_after_l2(state)
    except InputDeferred as deferred:
        return deferred.result(state['run_date'])


async def run_pipeline_v2_until_modal_prediction_spawn(run_date: str = "", producer_run_id: str = "") -> dict:
    """Run pipeline-v2 through L2 payload enrichment, then defer L3 raw prediction to Modal."""
    if not run_date:
        tw_now = datetime.now(timezone.utc) + timedelta(hours=8)
        run_date = tw_now.strftime("%Y-%m-%d")

    state: PipelineStateV2 = {
        "run_date": run_date,
        "producer_run_id": producer_run_id or f"pipeline-v2:{run_date}",
        "errors": [],
        "metrics": {},
    }
    t0 = asyncio.get_event_loop().time()
    try:
        await _best_effort_drain_learning_outbox(state)
        from services.pipeline_runtime_preflight import verify_pipeline_runtime
        state['metrics']['runtime_preflight'] = await verify_pipeline_runtime()
        await _run_pipeline_nodes(state, [node_load_inputs])
        if state.get("l1_no_new_entries"):
            return _l1_no_new_entries_result(state, run_date=run_date,
                elapsed=asyncio.get_event_loop().time() - t0)
        await _run_pipeline_nodes(state, [node_load_market_env])
        # Validate and freeze the exact serving contract before expensive L2 work.
        # The request builder below reuses this context, never recaptures it.
        from services.pipeline_progress import phase
        async with phase('node_attach_serving_context'):
            await _attach_pipeline_modal_serving_context(state)
        return await _continue_pipeline_before_l2(state, first_capture=True)
    except Exception as e:  # noqa: BLE001
        elapsed = asyncio.get_event_loop().time() - t0
        logger.exception("[Pipeline V2] async Modal prediction spawn failed after %.1fs", elapsed)
        return {
            "status": "error",
            "run_date": run_date,
            "elapsed_s": round(elapsed, 1),
            "error": str(e),
        }


async def run_pipeline_v2_from_snapshot_recovery(
    *,
    source_gcs_uri: str,
    run_date: str,
    producer_run_id: str,
) -> dict:
    """Resume only from a checksum-addressed pre-open PIT state."""
    from services import modal_client
    from services.pipeline_snapshot_recovery import run_pipeline_snapshot_recovery

    t0 = asyncio.get_event_loop().time()
    try:
        result = await run_pipeline_snapshot_recovery(
            source_gcs_uri=source_gcs_uri,
            run_date=run_date,
            producer_run_id=producer_run_id,
            query_fn=MARKET_D1_CLIENT.query,
            attach_serving_context=_attach_pipeline_modal_serving_context,
            write_state_artifact=_write_pipeline_async_state_artifact,
            build_modal_payload=_build_pipeline_modal_prediction_payload,
            spawn_prediction_bundle=_spawn_pipeline_prediction_bundle_from_artifact,
        )
        result["elapsed_s"] = round(asyncio.get_event_loop().time() - t0, 1)
        return result
    except Exception as exc:  # noqa: BLE001
        elapsed = asyncio.get_event_loop().time() - t0
        logger.exception("[Pipeline V2] snapshot recovery failed after %.1fs", elapsed)
        return {
            "status": "error",
            "run_date": run_date,
            "elapsed_s": round(elapsed, 1),
            "error": f"{type(exc).__name__}: {exc}",
        }


async def run_pipeline_v2_from_modal_prediction_callback(callback_payload: dict) -> dict:
    """Resume pipeline-v2 after Modal posts the raw L3 prediction bundle."""
    state_gcs_uri = str(callback_payload.get("state_gcs_uri") or "").strip()
    if not state_gcs_uri:
        raise ValueError("state_gcs_uri is required for pipeline Modal prediction callback")
    result = callback_payload.get("result") or callback_payload.get("modal_prediction_bundle") or {}
    if not isinstance(result, dict):
        raise ValueError("pipeline Modal prediction callback result must be an object")

    state = await asyncio.to_thread(_read_pipeline_async_state_artifact, state_gcs_uri)
    expected_lineage = {
        "run_id": str(state.get("producer_run_id") or "").strip(),
        "run_date": str(state.get("run_date") or "")[:10],
        "state_gcs_uri": state_gcs_uri,
    }
    callback_lineage = {
        "run_id": str(callback_payload.get("prediction_source_run_id") or callback_payload.get("run_id") or "").strip(),
        "run_date": str(callback_payload.get("run_date") or "")[:10],
        "state_gcs_uri": state_gcs_uri,
    }
    bundle_lineage = {
        "run_id": str(result.get("run_id") or "").strip(),
        "run_date": str(result.get("run_date") or "")[:10],
        "state_gcs_uri": str(result.get("state_gcs_uri") or "").strip(),
    }
    for key, expected in expected_lineage.items():
        if not expected or callback_lineage[key] != expected or bundle_lineage[key] != expected:
            raise ValueError(f"pipeline Modal prediction lineage mismatch: {key}")

    t0 = asyncio.get_event_loop().time()
    try:
        from services.premarket_pipeline import enabled as premarket_enabled, read_seal, digest, l3_handoff_result
        if premarket_enabled():
            state['modal_bundle_checksum']=digest(result)
            existing=await asyncio.to_thread(read_seal,state['run_date'],state['producer_run_id'])
            if existing:
                if existing.get('modal_bundle_checksum')!=state['modal_bundle_checksum']:
                    raise ValueError('premarket_modal_callback_divergent')
                return l3_handoff_result(state,existing)
        _assert_pipeline_canonical_window(state)
        _validate_pipeline_modal_feature_bundle_before_writes(state, result)
        state["modal_prediction_state_gcs_uri"] = state_gcs_uri
        state["modal_prediction_bundle"] = result
        await _run_pipeline_nodes(state, [node_l3_formal_predict])
        downstream_run_id = str(callback_payload.get("run_id") or "").strip()
        if not downstream_run_id:
            raise ValueError("pipeline continuation run identity missing")
        if downstream_run_id != expected_lineage["run_id"]:
            # Preserve the immutable prediction source; new downstream captures
            # use their own attempt identity and actual capture timestamps.
            state["metrics"]["prediction_bundle_reuse"] = {
                "source_run_id": expected_lineage["run_id"], "downstream_run_id": downstream_run_id,
                "state_gcs_uri": state_gcs_uri, "result_gcs_uri": callback_payload.get("result_gcs_uri"),
                "result_checksum": callback_payload.get("result_checksum"),
            }
            state["producer_run_id"] = downstream_run_id
        recovery_lineage = state.get("snapshot_recovery_lineage")
        if isinstance(recovery_lineage, dict):
            if recovery_lineage.get("eligible_for_native_learning") is not False:
                raise ValueError("pipeline snapshot recovery must be non-native learning evidence")
            for prediction in (state.get("predictions") or {}).values():
                if isinstance(prediction, dict):
                    prediction["pipeline_recovery_lineage"] = _json_safe(recovery_lineage)
        from services.premarket_pipeline import enabled as premarket_enabled, seal_l3, l3_handoff_result
        if premarket_enabled():
            from services.pipeline_progress import phase
            async with phase('seal_l3_results'):
                receipt=await asyncio.to_thread(seal_l3,state)
            return l3_handoff_result(state,receipt)
        # Paired NAV candidate selection in node_recommend still consumes the
        # immutable Modal inference. Keep it until that selection is frozen.
        await _run_pipeline_nodes(state, [node_compute_personas, node_recommend])
        # Keep the GCS URI and checksum for audit, but release the expanded raw
        # result before D1 writes and the postwrite NAV closure.
        state.pop("modal_prediction_bundle", None)
        callback_payload.pop("result", None)
        callback_payload.pop("modal_prediction_bundle", None)
        result = None
        import gc
        gc.collect()
        await _run_pipeline_nodes(state, [
            node_llm_reasons,
            node_write_d1,
            node_paired_nav_setup,
            node_compute_sector_flow,
            node_compute_pit_residual_shadow,
            node_export_dataset_snapshot,
        ])
        elapsed = asyncio.get_event_loop().time() - t0
        return _pipeline_terminal_result(state, run_date=state["run_date"], elapsed=elapsed)
    except Exception as e:  # noqa: BLE001
        elapsed = asyncio.get_event_loop().time() - t0
        logger.exception("[Pipeline V2] async Modal prediction continuation failed after %.1fs", elapsed)
        return {
            "status": "error",
            "run_date": state.get("run_date"),
            "elapsed_s": round(elapsed, 1),
            "error": str(e),
            "metrics": state.get("metrics", {}),
            "errors": state.get("errors", []),
        }


async def reconcile_completed_premarket(input_uri: str) -> dict:
    """Read-only closure of legacy six-phase checkpoints; never execute missing phases."""
    if os.environ.get('PIPELINE_PREMARKET_COMPLETED_ONLY') != '1':
        raise ValueError('premarket_terminal_reconciliation_mode_required')
    from services.premarket_pipeline import resume
    state = await resume(input_uri, nodes=[node_compute_personas, node_recommend,
        node_llm_reasons, node_write_d1, node_paired_nav_setup, node_export_dataset_snapshot],
        merge=_merge_pipeline_state_update)
    return _pipeline_terminal_result(state, run_date=state['run_date'], elapsed=0.)


async def run_pipeline_v2_from_premarket(input_uri: str) -> dict:
    """Serve before the open, then seal an immutable serving receipt.

    Only personas, recommend and write_d1 run here. Sector flow, PIT residual
    shadow, the dataset snapshot and verification resume after 13:30 through the
    postclose dispatcher on the same sealed state. No NAV step runs on this path.
    """
    from services.premarket_pipeline import resume
    from services.premarket_publication import read as read_publication
    from services.premarket_postclose import enqueue
    t0=asyncio.get_event_loop().time()
    state=await resume(input_uri,nodes=[node_compute_personas,node_recommend,node_write_d1],
        merge=_merge_pipeline_state_update,serving_only=True)
    publication=await asyncio.to_thread(read_publication,state['run_date'],state['producer_run_id'])
    if not publication:raise ValueError('premarket_serving_publication_missing')
    research=await asyncio.to_thread(enqueue,state)
    classified=classify_pipeline_terminal_errors(state.get('errors'))
    invariants=classify_pipeline_terminal_invariants(state.get('metrics'))
    critical=list(dict.fromkeys([*classified['critical'],*invariants]))
    metrics={**state.get('metrics',{}),'postclose_research':research,
             'dataset_snapshot_export':{'status':'queued_postclose','owner':'postclose_research'}}
    result={'status':'error' if critical else 'completed','run_date':state['run_date'],
        'elapsed_s':round(asyncio.get_event_loop().time()-t0,1),'metrics':metrics,
        'errors':list(state.get('errors') or []),'critical_errors':critical,
        'advisory_errors':classified['advisory'],'terminal_invariant_errors':invariants,
        'serving_publication_checksum':publication['checksum'],'postclose_research':research}
    if state.get('l4_held_risk_load') is not None:
        result['l4_held_risk_load']=state['l4_held_risk_load']
    if state.get('l4_beta_reference') is not None:
        result['l4_beta_reference']=state['l4_beta_reference']
    if state.get('l4_extreme_vol_admission_alert') is not None:
        result['l4_extreme_vol_admission_alert']=state['l4_extreme_vol_admission_alert']
    if critical:result['error']='; '.join(critical[:3])
    return result


async def run_pipeline_v2_postclose(input_uri: str) -> dict:
    """After-close research on the sealed morning state; formal phases are read, never rerun."""
    from services.premarket_pipeline import resume
    t0=asyncio.get_event_loop().time()
    state=await resume(input_uri,nodes=[node_compute_personas,node_recommend,node_write_d1,
        node_compute_sector_flow,node_compute_pit_residual_shadow],
        merge=_merge_pipeline_state_update,postclose_only=True)
    try:
        return _pipeline_terminal_result(state,run_date=state['run_date'],elapsed=asyncio.get_event_loop().time()-t0)
    finally:
        state.clear()
        del state
        gc.collect()
