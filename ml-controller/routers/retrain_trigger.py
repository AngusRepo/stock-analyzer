"""
routers/retrain_trigger.py ??POST /retrain/trigger

Sprint 6b: Self-contained retrain trigger.
Uses payload_builder to pull D1 data and build payloads,
then calls Modal retrain_single_stock for each stock.

Unlike /batch-retrain (which needs caller to supply payloads),
this endpoint builds everything server-side from D1.
"""
from services.formal_feature_contract import PROFILES131, FEATURE131_SEMANTIC, LEGACY_SEMANTIC, R33_PROFILE, semantic_for_profile, feature_count
import os
import time
import json
import uuid
import logging
import asyncio
import hashlib
import tempfile
import math
from urllib.parse import urlsplit, urlunsplit
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Iterable, Iterator, Literal, Optional

from fastapi import APIRouter, Body, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, model_validator
from dataclasses import asdict

from services import d1_client, retrain_lock
from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
from services.payload_builder import (
    load_market_env,
    _bulk_load_prices,
    _bulk_load_indicators,
    _bulk_load_chips,
    _bulk_load_sentiment,
    PredictPayload,
)
from services.active_model_policy import long_history_sequence_enabled, long_history_sequence_prefix
from services.active8_release_training_contract import (
    build_release_training_contract,
    normalize_release_execution_scope,
)
from services.training_calendar import monthly_revenue_available_date, normalize_daily_source_date, shareholding_available_date
from services.training_policy import (
    DEFAULT_PRICE_LOOKBACK_SESSIONS,
    R33_FEATURE_WARMUP_SESSIONS,
    TrainingLookback,
    TrainingPolicy,
    load_trading_config_for_lookback,
    resolve_training_lookback,
)
from services.pit_certification import CONTRACT_VERSION as PIT_CONTRACT_VERSION
from services.modal_client import prep_universal_batch, train_universal, shap_audit

logger = logging.getLogger(__name__)
OPS_D1_CLIENT = client_proxy_for_domain(D1DataDomain.OPS)
CORE_D1_CLIENT = client_proxy_for_domain(D1DataDomain.CORE)
MARKET_D1_CLIENT = client_proxy_for_domain(D1DataDomain.MARKET)
LEARNING_D1_CLIENT = client_proxy_for_domain(D1DataDomain.LEARNING)
router = APIRouter(prefix="/retrain", tags=["retrain"])

ACTIVE8_FEATURE_SEMANTIC_VERSION = "formal137-pit-asof-source-quality-v3"
ACTIVE8_FEATURE_IMPUTATION_SEMANTIC_VERSION = "prior_252_row_median_then_zero_v2"
ACTIVE8_PREP_RECEIPT_SCHEMA_VERSION = "active8-immutable-feature-prep-receipt-v2"
ACTIVE8_ADJUSTED_PREP_SCHEMA_VERSION = "active8-canonical-adjusted-prep-v3"

def _runtime_source_sha() -> str:
    source_sha = str(os.environ.get("STOCKVISION_SOURCE_SHA") or "").strip().lower()
    if len(source_sha) != 40 or any(char not in "0123456789abcdef" for char in source_sha):
        raise RuntimeError("stockvision_source_sha_missing_or_invalid")
    return source_sha

def _prep_receipt_lineage_matches(
    receipt: dict[str, Any],
    *,
    expected_producer_source_sha: str,
    expected_feature_semantic: str = LEGACY_SEMANTIC,
) -> bool:
    expected_source = str(expected_producer_source_sha or "").strip().lower()
    return (
        len(expected_source) == 40
        and all(char in "0123456789abcdef" for char in expected_source)
        and receipt.get("feature_semantic_version") == expected_feature_semantic
        and receipt.get("feature_imputation_semantic") == ACTIVE8_FEATURE_IMPUTATION_SEMANTIC_VERSION
        and receipt.get("producer_source_sha") == expected_source
    )

def _prep_receipt_lineage_current(receipt: dict[str, Any]) -> bool:
    return (
        receipt.get("feature_semantic_version") == ACTIVE8_FEATURE_SEMANTIC_VERSION
        and receipt.get("feature_imputation_semantic") == ACTIVE8_FEATURE_IMPUTATION_SEMANTIC_VERSION
        and receipt.get("producer_source_sha") == _runtime_source_sha()
    )

# ?? Idempotency lock (P0-4 + persistent GCS layer) ??????????????????????????
# Protects against duplicate cron triggers (e.g. 13:37 + 13:47) AND against
# cross-instance races that the old in-memory dict missed. See
# services.retrain_lock for design (GCS CAS via if_generation_match).
_LOCK_TTL_SECONDS = 600  # 10 ??
_UNIVERSAL_LOCK_TTL_SECONDS = int(os.environ.get("UNIVERSAL_RETRAIN_LOCK_TTL_SECONDS", str(12 * 3600)))
_PREP_ONLY_LOCK_TTL_SECONDS = int(os.environ.get("UNIVERSAL_PREP_ONLY_LOCK_TTL_SECONDS", str(2 * 3600)))
_UNIVERSAL_PREP_CONCURRENCY_DEFAULT = 3
_UNIVERSAL_PREP_CONCURRENCY_MAX = 5
_UNIVERSAL_PREP_BATCH_MAX_ATTEMPTS_DEFAULT = 3
_UNIVERSAL_PREP_BATCH_MAX_ATTEMPTS_LIMIT = 4
TIMESFM_L175_L2_FEATURE_RELEASE_CANDIDATE_TYPE = "timesfm_l175_l2_feature_release"
TIMESFM_L175_HISTORY_LOOKBACK_DAYS = int(os.environ.get("TIMESFM_L175_HISTORY_LOOKBACK_DAYS", "420"))
TIMESFM_L175_MIN_STOCK_COVERAGE = float(os.environ.get("TIMESFM_L175_MIN_STOCK_COVERAGE", "0.80"))
TIMESFM_L175_MIN_HISTORY_DATES = int(os.environ.get("TIMESFM_L175_MIN_HISTORY_DATES", "20"))
TIMESFM_L175_FEATURE_NAMES = (
    "timesfm_l175_forecast_return",
    "timesfm_l175_forecast_log_return",
    "timesfm_l175_forecast_slope",
    "timesfm_l175_forecast_curvature",
    "timesfm_l175_random_walk_residual",
    "timesfm_l175_quantile_width",
    "timesfm_l175_forecast_dispersion",
    "timesfm_l175_peer_sequence_mean_return",
    "timesfm_l175_market_excess_return",
    "timesfm_l175_sector_excess_return",
    "timesfm_l175_sign_flip_flag",
)


class UniversalRetrainTriggerRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    limit: int = 2500  # max stocks
    run_date: str | None = Field(default=None, description="Business date for scheduler/manual trigger lineage.")
    candidate_type: str | None = Field(default=None, description="Candidate type. Formal releases must use oof_full_fit_release.")
    signal_date_max: str | None = None
    label_known_at_max: str | None = None
    pit_certification: dict | None = Field(default=None, description="{receipt, receipt_sha256} from services.pit_certification; forwarded to trainers.")
    force_monthly: bool = Field(default=False, description="Explicit execution lineage. weekly_drift callers must remain false.")
    drift_target_models: list[str] = Field(default_factory=list)
    release_roster: list[str] | None = Field(default=None, description="Release roster S (slot order) when a subset of the profile's candidates is fit; omitted, the whole profile.")
    drift_target_families: list[str] = Field(default_factory=list)
    train_model_groups: list[str] = Field(default_factory=lambda: ["tree", "dlinear", "patchtst"])
    artifact_lifecycle_targets: list[str] = Field(default_factory=list)
    artifact_lifecycle_contracts: dict[str, str] = Field(default_factory=dict)
    model_profile_schema_version: str = "active8-release-model-profiles-v3"
    artifact_lifecycle_only: bool = False
    register_challengers: bool = False
    promotion_eligible_models: list[str] = Field(default_factory=list)
    oof_promotion_evidence: dict[str, dict] = Field(default_factory=dict)
    oof_lifecycle_resume: dict[str, Any] = Field(default_factory=dict)
    require_exact_dataset_snapshot: bool = Field(
        default=False,
        description="Fail closed unless the compute snapshot business date exactly matches run_date.",
    )
    sequence_gcs_prefix: str | None = Field(default=None, description="GCS prefix for sequence_records_v3 batches.")
    prebuilt_prep_gcs_prefix: str | None = Field(default=None, description="Immutable canonical prep prefix validated before OOF full-fit.")
    prebuilt_prep_manifest_checksum: str | None = None
    prebuilt_prep_target_semantic_version: str | None = None
    prebuilt_prep_producer_source_sha: str | None = None
    prebuilt_prep_source_cohort_id: str | None = None
    prebuilt_prep_source_manifest_checksum: str | None = None
    prebuilt_feature_pool_path: str | None = None
    prebuilt_feature_pool_checksum: str | None = None
    prebuilt_sequence_manifest_checksum: str | None = None
    prebuilt_sequence_batch_checksums: dict[str, str] = Field(default_factory=dict)
    sequence_batch_count: int | None = Field(default=None, description="Number of sequence_records_v3 batches.")
    sequence_seq_len: int | None = Field(default=None, description="Shared L3 sequence context override.")
    dlinear_seq_len: int | None = Field(default=None, description="DLinear sequence context override.")
    patchtst_seq_len: int | None = Field(default=None, description="PatchTST sequence context override.")
    itransformer_seq_len: int | None = Field(default=None, description="iTransformer sequence context override.")
    inference_only: bool = Field(default=False, description="Allow verified vendor baseline/delta composition only for no-fit inference prep.")
    pit_variant_versions: list[str] = Field(default_factory=list, description="C28-02 P2: inference prep also writes PIT-lagged copies under <prefix>-pit-<version>.")
    prep_only: bool = Field(
        default=False,
        description="Build immutable universal feature prep and stop before any model training.",
    )
    prep_output_gcs_prefix: str | None = Field(
        default=None,
        description="New immutable GCS prefix required by prep_only.",
    )
    full_fit_producer: Literal["modal", "colab"] = Field(
        default="modal",
        description="Full-fit compute producer: 'modal' (default) or 'colab' (external request).",
    )
    deployment_epochs: dict[str, dict[str, Any]] | None = Field(
        default=None,
        description="Per-alias 7-fold median early-stop epochs for ModernNCA/MASTER families.",
    )

    @model_validator(mode="after")
    def validate_full_fit_cutoff(self):
        if (self.signal_date_max is None) != (self.label_known_at_max is None):
            raise ValueError("training_dual_cutoff_requires_both_bounds")
        if self.signal_date_max is not None:
            from services.training_dual_cutoff import TrainingCutoff
            TrainingCutoff(self.signal_date_max, self.label_known_at_max)
            if self.candidate_type != "oof_full_fit_release" or self.run_date != self.label_known_at_max:
                raise ValueError("full_fit_scope_cutoff_mismatch")
        return self


def _verified_prep_only_receipt(bucket: object, prefix: str, run_date: str, *,
                                expected_producer_source_sha: str | None = None,
                                expected_feature_semantic: str = LEGACY_SEMANTIC,
                                expected_price_lookback_sessions: int | None = None) -> dict[str, Any] | None:
    # Default admission remains bound to the current runtime. Durable input
    # callbacks pass the producer from their checksum-validated immutable stage.
    expected_source = _runtime_source_sha() if expected_producer_source_sha is None else expected_producer_source_sha
    receipt_path = f"{prefix}/prep/immutable_receipt.json"
    receipt_blob = bucket.blob(receipt_path)
    if not receipt_blob.exists():
        return None
    receipt = json.loads(receipt_blob.download_as_text().lstrip("\ufeff"))
    unsigned = {key: value for key, value in receipt.items() if key != "receipt_checksum"}
    actual_checksum = hashlib.sha256(json.dumps(unsigned, sort_keys=True).encode("utf-8")).hexdigest()
    if (
        receipt.get("schema_version") != ACTIVE8_PREP_RECEIPT_SCHEMA_VERSION
        or not _prep_receipt_lineage_matches(receipt, expected_producer_source_sha=expected_source, expected_feature_semantic=expected_feature_semantic)
        or receipt.get("status") != "ready"
        or receipt.get("business_date") != run_date
        or str(receipt.get("output_gcs_prefix") or "").rstrip("/") != prefix
        or receipt.get("receipt_checksum") != actual_checksum
    ):
        raise ValueError("prep_only_sealed_receipt_invalid")
    if expected_price_lookback_sessions is not None:
        raw_lookback = receipt.get("price_lookback_sessions")
        if raw_lookback is None:
            # Legacy receipts predating board#214 only ever produced 1280-session preps.
            receipt_lookback = DEFAULT_PRICE_LOOKBACK_SESSIONS
        elif isinstance(raw_lookback, int) and not isinstance(raw_lookback, bool):
            receipt_lookback = raw_lookback
        else:
            raise ValueError(f"prep_only_lookback_mismatch:invalid={raw_lookback!r}")
        if receipt_lookback != expected_price_lookback_sessions:
            raise ValueError(
                f"prep_only_lookback_mismatch:receipt={receipt_lookback}:expected={expected_price_lookback_sessions}"
            )
    checksums = receipt.get("output_checksums") or {}
    if not isinstance(checksums, dict) or not checksums:
        raise ValueError("prep_only_sealed_inventory_missing")
    batch_count = receipt.get("batch_count")
    feature_names_path = str(receipt.get("feature_names_path") or "")
    if not isinstance(batch_count, int) or isinstance(batch_count, bool) or batch_count < 1:
        raise ValueError("prep_only_sealed_batch_inventory_invalid")
    expected_paths = {f"{prefix}/prep/batch_{i}.npz" for i in range(batch_count)}
    expected_paths.add(f"{prefix}/prep/feature_names.json")
    if set(checksums) != expected_paths or feature_names_path != f"{prefix}/prep/feature_names.json":
        raise ValueError("prep_only_sealed_batch_inventory_invalid")
    for path, expected in checksums.items():
        artifact = bucket.blob(str(path))
        if not artifact.exists() or hashlib.sha256(artifact.download_as_bytes()).hexdigest() != expected:
            raise ValueError(f"prep_only_sealed_checksum_mismatch:{path}")
    feature_names_path = str(receipt.get("feature_names_path") or "")
    if not feature_names_path or not bucket.blob(feature_names_path).exists():
        raise ValueError("prep_only_feature_names_missing")
    return receipt


_PREP_RECEIPT_REJECTIONS = (
    "prep_only_sealed_receipt_invalid", "prep_only_sealed_inventory_missing",
    "prep_only_sealed_batch_inventory_invalid", "prep_only_sealed_checksum_mismatch",
    "prep_only_feature_names_missing", "prep_only_lookback_mismatch",
)


def _rejection(exc: Exception, run_id: str, reason: str, known: tuple[str, ...] = ()) -> str:
    """Response code for a caught exception: its reason code when listed in `known`, else `reason`.
    The exception text goes only to the log (CodeQL py/stack-trace-exposure)."""
    logger.warning("[retrain/universal] %s run_id=%s: %s: %s", reason, run_id, type(exc).__name__, exc)
    code = str(exc).split(":", 1)[0]
    return next((name for name in known if name == code), reason)

def _exact_dataset_snapshot_rejection(
    *,
    require_exact: bool,
    run_date: str,
    snapshot_maps: tuple | None,
) -> dict[str, object] | None:
    if not require_exact:
        return None
    if not snapshot_maps:
        return {
            "reason": "exact_dataset_snapshot_missing",
            "required_business_date": run_date,
        }

    snapshot_info = snapshot_maps[-1]
    business_date = str(snapshot_info.get("business_date") or "").strip()
    if business_date != run_date:
        return {
            "reason": "exact_dataset_snapshot_business_date_mismatch",
            "required_business_date": run_date,
            "actual_business_date": business_date or None,
            "snapshot_id": snapshot_info.get("snapshot_id"),
        }
    if "canonical_fundamentals" not in set(snapshot_info.get("components") or []):
        return {
            "reason": "exact_dataset_snapshot_feature_component_missing",
            "required_component": "canonical_fundamentals",
            "snapshot_id": snapshot_info.get("snapshot_id"),
        }
    return None


def _force_https(url: str) -> str:
    parsed = urlsplit(url.strip())
    if parsed.scheme != "http":
        return url.rstrip("/")
    host = (parsed.hostname or "").lower()
    if host in {"localhost", "127.0.0.1"}:
        return url.rstrip("/")
    return urlunsplit(("https", parsed.netloc, parsed.path, parsed.query, parsed.fragment)).rstrip("/")


def _universal_prep_concurrency() -> int:
    raw = os.environ.get("UNIVERSAL_PREP_CONCURRENCY", str(_UNIVERSAL_PREP_CONCURRENCY_DEFAULT))
    try:
        value = int(raw)
    except (TypeError, ValueError):
        value = _UNIVERSAL_PREP_CONCURRENCY_DEFAULT
    return max(1, min(_UNIVERSAL_PREP_CONCURRENCY_MAX, value))


def _universal_prep_batches(payloads: list[dict], prices_lookback: int) -> tuple[list[list[dict]], int]:
    # Expanded histories retain the same rows but must not serialize three
    # 500-stock payloads concurrently in the Controller's 16 GiB container.
    expanded = prices_lookback >= 1280
    batch_size = 100 if expanded else 500
    batches = [payloads[i:i + batch_size] for i in range(0, len(payloads), batch_size)]
    concurrency = min(_universal_prep_concurrency(), max(1, len(batches)))
    return batches, 1 if expanded else concurrency


def _universal_prep_batch_max_attempts() -> int:
    raw = os.environ.get(
        "UNIVERSAL_PREP_BATCH_MAX_ATTEMPTS",
        str(_UNIVERSAL_PREP_BATCH_MAX_ATTEMPTS_DEFAULT),
    )
    try:
        value = int(raw)
    except (TypeError, ValueError):
        value = _UNIVERSAL_PREP_BATCH_MAX_ATTEMPTS_DEFAULT
    return max(1, min(_UNIVERSAL_PREP_BATCH_MAX_ATTEMPTS_LIMIT, value))


def _is_transient_prep_batch_error(error: Any) -> bool:
    normalized = str(error or "").strip().lower()
    return bool(normalized) and any(
        marker in normalized
        for marker in (
            "timeout",
            "timed out",
            "connection aborted",
            "connection reset",
            "deadline exceeded",
            "service unavailable",
            "temporarily unavailable",
            "internal server error",
            "http 429",
            "http 502",
            "http 503",
            "http 504",
        )
    )


async def _run_prep_batch_with_retry(
    run_once: Callable[[], Awaitable[dict[str, Any]]],
    *,
    batch_index: int,
) -> dict[str, Any]:
    max_attempts = _universal_prep_batch_max_attempts()
    result: dict[str, Any] = {"batch_index": batch_index, "error": "prep_not_started"}
    for attempt in range(1, max_attempts + 1):
        try:
            candidate = await run_once()
            result = candidate if isinstance(candidate, dict) else {
                "batch_index": batch_index,
                "error": f"invalid prep result type: {type(candidate).__name__}",
            }
        except Exception as exc:  # noqa: BLE001 - only classified transient failures retry.
            result = {"batch_index": batch_index, "error": f"{type(exc).__name__}: {exc}"}
        result.setdefault("batch_index", batch_index)
        result["attempts"] = attempt
        error = result.get("error")
        if not error or attempt >= max_attempts or not _is_transient_prep_batch_error(error):
            return result
        delay_seconds = min(4, 2 ** (attempt - 1))
        logger.warning(
            "[retrain/universal] Prep batch %s transient failure attempt=%s/%s; retrying in %ss: %s",
            batch_index, attempt, max_attempts, delay_seconds, error,
        )
        await asyncio.sleep(delay_seconds)
    return result


def _parse_gcs_uri(uri: str) -> tuple[str, str]:
    if not uri.startswith("gs://"):
        raise ValueError(f"invalid_gcs_uri:{uri}")
    raw = uri[5:]
    bucket, _, blob = raw.partition("/")
    if not bucket or not blob:
        raise ValueError(f"invalid_gcs_uri:{uri}")
    return bucket, blob


def _sequence_batch_count_from_manifest(manifest: dict, fallback: int) -> int:
    try:
        batch_size = int(manifest.get("batch_size") or 0)
    except (TypeError, ValueError):
        batch_size = 0
    records = 0
    for report in manifest.get("lane_reports") or []:
        if not isinstance(report, dict):
            continue
        try:
            records += int(report.get("sequence_records") or 0)
        except (TypeError, ValueError):
            continue
    if records <= 0:
        try:
            records = int((manifest.get("summary") or {}).get("symbols") or 0)
        except (TypeError, ValueError):
            records = 0
    if records <= 0 or batch_size <= 0:
        return max(1, int(fallback))
    return max(1, int((records + batch_size - 1) // batch_size))


def _infer_sequence_batch_count(sequence_gcs_prefix: str, fallback: int) -> int:
    if not sequence_gcs_prefix:
        return max(1, int(fallback))
    try:
        from google.cloud import storage as _gcs

        bucket_name = os.environ.get("GCS_BUCKET_NAME") or os.environ.get("RETRAIN_LOCK_BUCKET")
        if not bucket_name:
            return max(1, int(fallback))
        prefix = sequence_gcs_prefix.strip().rstrip("/")
        blob = _gcs.Client().bucket(bucket_name).blob(f"{prefix}/prep/sequence_manifest.json")
        if not blob.exists():
            return max(1, int(fallback))
        manifest = json.loads(blob.download_as_text().lstrip("\ufeff"))
        return _sequence_batch_count_from_manifest(manifest if isinstance(manifest, dict) else {}, fallback)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[retrain/universal] sequence manifest read failed: %s", exc)
        return max(1, int(fallback))


def _verify_prebuilt_canonical_prep(
    *,
    bucket: object,
    prefix: str,
    expected_manifest_checksum: str,
    expected_target_semantic_version: str,
    expected_producer_source_sha: str,
    expected_feature_semantic: str = LEGACY_SEMANTIC,
) -> dict[str, object]:
    import hashlib

    normalized_prefix = str(prefix or "").strip().rstrip("/")
    if not normalized_prefix or normalized_prefix == "universal":
        raise ValueError("prebuilt_canonical_prep_prefix_invalid")
    if len(str(expected_manifest_checksum or "")) != 64:
        raise ValueError("prebuilt_canonical_prep_manifest_checksum_missing")
    if not str(expected_target_semantic_version or "").strip():
        raise ValueError("prebuilt_canonical_prep_target_missing")

    manifest_path = f"{normalized_prefix}/prep/manifest.json"
    manifest = json.loads(bucket.blob(manifest_path).download_as_text().lstrip("\ufeff"))
    unsigned = {key: value for key, value in manifest.items() if key != "manifest_checksum"}
    actual_manifest_checksum = hashlib.sha256(
        json.dumps(unsigned, sort_keys=True).encode("utf-8")
    ).hexdigest()
    schema_version = str(manifest.get("schema_version") or "")
    if schema_version not in {
        ACTIVE8_ADJUSTED_PREP_SCHEMA_VERSION,
    }:
        raise ValueError("prebuilt_canonical_prep_manifest_mismatch:schema_version")
    producer_source_sha = str(expected_producer_source_sha or "").strip().lower()
    if len(producer_source_sha) != 40 or any(
        char not in "0123456789abcdef" for char in producer_source_sha
    ):
        raise ValueError("prebuilt_canonical_prep_producer_source_sha_invalid")
    required = {
        "status": "ready",
        "output_gcs_prefix": normalized_prefix,
        "target_semantic_version": expected_target_semantic_version,
        "roundtrip_cost_bps": 18.0,
        "feature_semantic_version": expected_feature_semantic,
        "feature_imputation_semantic": ACTIVE8_FEATURE_IMPUTATION_SEMANTIC_VERSION,
        "producer_source_sha": producer_source_sha,
    }
    for key, value in required.items():
        if manifest.get(key) != value:
            raise ValueError(f"prebuilt_canonical_prep_manifest_mismatch:{key}")
    if (
        manifest.get("manifest_checksum") != actual_manifest_checksum
        or actual_manifest_checksum != expected_manifest_checksum
    ):
        raise ValueError("prebuilt_canonical_prep_manifest_checksum_mismatch")

    batch_rows = [int(value) for value in (manifest.get("batch_rows") or [])]
    output_checksums = dict(manifest.get("output_checksums") or {})
    expected_paths = [f"{normalized_prefix}/prep/batch_{idx}.npz" for idx in range(len(batch_rows))]
    if not batch_rows or sorted(output_checksums) != sorted(expected_paths):
        raise ValueError("prebuilt_canonical_prep_batch_inventory_mismatch")
    if sum(batch_rows) != int(manifest.get("output_rows") or 0):
        raise ValueError("prebuilt_canonical_prep_row_count_mismatch")
    if int(manifest.get("output_rows") or 0) < 10000:
        raise ValueError("prebuilt_canonical_prep_rows_below_minimum")
    for path in expected_paths:
        raw = bucket.blob(path).download_as_bytes()
        if hashlib.sha256(raw).hexdigest() != str(output_checksums.get(path) or ""):
            raise ValueError(f"prebuilt_canonical_prep_batch_checksum_mismatch:{path}")

    sequence_prefix = str(manifest.get("sequence_gcs_prefix") or "").strip().rstrip("/")
    if not sequence_prefix:
        raise ValueError("prebuilt_canonical_prep_sequence_prefix_missing")

    if expected_feature_semantic == FEATURE131_SEMANTIC:
        from services.training_feature_admission import require_feature_source_observations
        require_feature_source_observations(bucket, manifest)
    source_receipt_checksum = ""
    sequence_manifest_checksum = ""
    if schema_version == ACTIVE8_ADJUSTED_PREP_SCHEMA_VERSION:
        if manifest.get("rank_semantic_version") != "same-market-same-date-global-percentile-v2":
            raise ValueError("prebuilt_canonical_prep_rank_semantic_invalid")
        source_prefix = str(manifest.get("source_gcs_prefix") or "").strip().rstrip("/")
        source_receipt_checksum = str(manifest.get("source_receipt_checksum") or "").strip()
        sequence_manifest_checksum = str(manifest.get("sequence_manifest_checksum") or "").strip()
        if not source_prefix or len(source_receipt_checksum) != 64:
            raise ValueError("prebuilt_canonical_prep_source_lineage_incomplete")
        if len(sequence_manifest_checksum) != 64:
            raise ValueError("prebuilt_canonical_prep_sequence_lineage_incomplete")
        receipt = json.loads(
            bucket.blob(f"{source_prefix}/prep/immutable_receipt.json")
            .download_as_text()
            .lstrip("\ufeff")
        )
        unsigned_receipt = {
            key: value for key, value in receipt.items() if key != "receipt_checksum"
        }
        actual_receipt_checksum = hashlib.sha256(
            json.dumps(unsigned_receipt, sort_keys=True).encode("utf-8")
        ).hexdigest()
        if (
            receipt.get("schema_version") != ACTIVE8_PREP_RECEIPT_SCHEMA_VERSION
            or not _prep_receipt_lineage_matches(
                receipt,
                expected_producer_source_sha=producer_source_sha,
                expected_feature_semantic=expected_feature_semantic,
            )
            or receipt.get("status") != "ready"
            or str(receipt.get("output_gcs_prefix") or "").rstrip("/") != source_prefix
            or receipt.get("receipt_checksum") != actual_receipt_checksum
            or actual_receipt_checksum != source_receipt_checksum
            or dict(receipt.get("output_checksums") or {})
            != dict(manifest.get("source_checksums") or {})
        ):
            raise ValueError("prebuilt_canonical_prep_source_receipt_invalid")
        date_fields = {
            key: str(manifest.get(key) or "")[:10]
            for key in (
                "source_business_date",
                "source_feature_date_max",
                "sequence_date_max",
                "signal_date_max",
                "label_known_date_max",
            )
        }
        if any(len(value) != 10 for value in date_fields.values()):
            raise ValueError("prebuilt_canonical_prep_date_lineage_incomplete")
        if (
            date_fields["signal_date_max"] > date_fields["source_feature_date_max"]
            or date_fields["signal_date_max"] > date_fields["sequence_date_max"]
            or date_fields["label_known_date_max"] <= date_fields["signal_date_max"]
        ):
            raise ValueError("prebuilt_canonical_prep_date_lineage_invalid")
    return {
        "schema_version": schema_version,
        "manifest_path": manifest_path,
        "manifest_checksum": actual_manifest_checksum,
        "gcs_prefix": normalized_prefix,
        "batch_count": len(batch_rows),
        "total_rows": int(manifest["output_rows"]),
        "sequence_gcs_prefix": sequence_prefix,
        "source_receipt_checksum": source_receipt_checksum,
        "sequence_manifest_checksum": sequence_manifest_checksum,
        "feature_semantic_version": manifest.get("feature_semantic_version"),
        "feature_imputation_semantic": manifest.get("feature_imputation_semantic"),
        "producer_source_sha": manifest.get("producer_source_sha"),
        "target_semantic_version": expected_target_semantic_version,
        "roundtrip_cost_bps": 18.0,
        **({"pit_contract_version": manifest["pit_contract_version"]}
           if manifest.get("pit_contract_version") is not None else {}),
    }

def _verify_prebuilt_feature_pool(
    *,
    bucket: object,
    path: str,
    expected_checksum: str,
    expected_cohort_id: str,
    expected_source_manifest_checksum: str,
    expected_target_semantic_version: str,
    model_profile_schema_version: str = "active8-release-model-profiles-v3",
) -> dict[str, object]:
    import hashlib

    from services.active8_release_model_profiles import TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA
    full137 = model_profile_schema_version in {TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA, *PROFILES131}
    normalized_path = str(path or "").strip()
    raw = bucket.blob(normalized_path).download_as_bytes()
    feature_pool = json.loads(raw.decode("utf-8").lstrip("\ufeff"))
    unsigned = {key: value for key, value in feature_pool.items() if key != "artifact_checksum"}
    actual_checksum = hashlib.sha256(json.dumps(unsigned, sort_keys=True).encode("utf-8")).hexdigest()
    required = {
        "schema_version": "active8-oof-full-fit-feature-consensus-v1",
        "status": "ready",
        "cohort_id": expected_cohort_id,
        "source_manifest_checksum": expected_source_manifest_checksum,
        "target_semantic_version": expected_target_semantic_version,
        "selection_method": ("predeclared_full131" if model_profile_schema_version in PROFILES131 else "predeclared_full137") if full137 else "outer_fold_majority_vote",
    }
    for key, value in required.items():
        if feature_pool.get(key) != value:
            raise ValueError(f"prebuilt_feature_pool_mismatch:{key}")
    if (
        feature_pool.get("artifact_checksum") != actual_checksum
        or actual_checksum != str(expected_checksum or "")
    ):
        raise ValueError("prebuilt_feature_pool_checksum_mismatch")
    if int(feature_pool.get("fold_count") or 0) < 5:
        raise ValueError("prebuilt_feature_pool_fold_count_insufficient")
    min_votes = int(feature_pool.get("min_votes") or 0)
    if min_votes <= int(feature_pool.get("fold_count") or 0) // 2:
        raise ValueError("prebuilt_feature_pool_majority_threshold_invalid")
    selected = sorted({str(name) for name in (feature_pool.get("tree_active") or []) if str(name)})
    if full137 and (len(selected) != feature_count(semantic_for_profile(model_profile_schema_version)) or min_votes != feature_pool["fold_count"] or
                    any(feature_pool.get("feature_votes", {}).get(name) != min_votes for name in selected)):
        raise ValueError("prebuilt_full137_evidence_invalid")
    if len(selected) < 10 or selected != list(feature_pool.get("tree_active") or []):
        raise ValueError("prebuilt_feature_pool_selection_invalid")
    return {
        "schema_version": feature_pool["schema_version"],
        "path": normalized_path,
        "artifact_checksum": actual_checksum,
        "selection_method": feature_pool["selection_method"],
        "fold_count": int(feature_pool["fold_count"]),
        "min_votes": min_votes,
        "selected_count": len(selected),
        "source_manifest_checksum": expected_source_manifest_checksum,
    }
def _verify_prebuilt_sequence_prep(
    *,
    bucket: object,
    prefix: str,
    expected_manifest_checksum: str,
    expected_batch_checksums: dict[str, str],
    expected_target_semantic_version: str,
) -> dict[str, object]:
    import hashlib

    normalized_prefix = str(prefix or "").strip().rstrip("/")
    manifest_path = f"{normalized_prefix}/prep/sequence_manifest.json"
    manifest_raw = bucket.blob(manifest_path).download_as_bytes()
    if hashlib.sha256(manifest_raw).hexdigest() != str(expected_manifest_checksum or ""):
        raise ValueError("prebuilt_sequence_manifest_checksum_mismatch")
    manifest = json.loads(manifest_raw.decode("utf-8").lstrip("\ufeff"))
    if (
        manifest.get("contract") != "sequence_records_v3"
        or manifest.get("target_semantic_version") != expected_target_semantic_version
        or str(manifest.get("output_gcs_prefix") or "").rstrip("/") != normalized_prefix
    ):
        raise ValueError("prebuilt_sequence_manifest_contract_invalid")
    checksums = dict(expected_batch_checksums or {})
    expected_paths = [f"{normalized_prefix}/prep/batch_{idx}.npz" for idx in range(len(checksums))]
    if not checksums or sorted(checksums) != sorted(expected_paths):
        raise ValueError("prebuilt_sequence_batch_inventory_mismatch")
    for path in expected_paths:
        raw = bucket.blob(path).download_as_bytes()
        if hashlib.sha256(raw).hexdigest() != str(checksums.get(path) or ""):
            raise ValueError(f"prebuilt_sequence_batch_checksum_mismatch:{path}")
    return {
        "manifest_path": manifest_path,
        "manifest_checksum": expected_manifest_checksum,
        "lineage_manifest_checksum": str(manifest.get("manifest_checksum") or ""),
        "gcs_prefix": normalized_prefix,
        "batch_count": len(checksums),
        "batch_checksums": checksums,
        "target_semantic_version": expected_target_semantic_version,
    }

def _snapshot_component_uris(snapshot: dict) -> dict[str, str]:
    try:
        metadata = json.loads(snapshot.get("metadata_json") or "{}")
    except json.JSONDecodeError:
        return {}
    component_meta = metadata.get("component_meta") or {}
    components = metadata.get("components") or {}
    out: dict[str, str] = {}
    for name, meta in component_meta.items():
        uri = meta.get("gcs_uri") if isinstance(meta, dict) else None
        if uri:
            out[str(name)] = str(uri)
    for name, uri in components.items():
        out.setdefault(str(name), str(uri))
    return out


def _training_stock_rows(req: UniversalRetrainTriggerRequest) -> list[dict]:
    from services.active8_release_model_profiles import TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA
    full_pool = req.model_profile_schema_version in (TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA, *PROFILES131)
    if req.prep_only:
        from services.dataset_snapshots import latest_dataset_snapshot
        from services.training_snapshot_integrity import verify_snapshot_manifest
        from services.training_stock_roster import select_training_stock_rows
        snapshot = latest_dataset_snapshot(kind="backtest_dataset", access_tier="compute", business_date=req.run_date)
        if not snapshot or snapshot.get("manifest_errors"):
            raise ValueError("training_roster_exact_snapshot_missing")
        components = verify_snapshot_manifest(snapshot, business_date=req.run_date)
        if "stocks" not in components:
            raise ValueError("training_roster_snapshot_component_missing")
        metadata = json.loads(snapshot["metadata_json"])
        rows = select_training_stock_rows(
            _read_gcs_parquet_rows(components["stocks"]["gcs_uri"], integrity_meta=components["stocks"]),
            start_date=metadata["start_date"], end_date=metadata["end_date"], with_listed_date=True)
        return rows if full_pool else rows[:req.limit]
    # listing_market owns the venue; legacy OTC also contains emerging ROTC.
    sql = "SELECT id, symbol, COALESCE(listing_market,market) AS market FROM stocks WHERE COALESCE(listing_market,market) IN ('TW','TWO','TWSE','OTC') ORDER BY id"
    # The accepted v4 policies use the complete market inventory. Bounded batch
    # transport owns memory limits; a stock-ID cutoff must not change the pool.
    rows = CORE_D1_CLIENT.query(sql if full_pool else sql + " LIMIT ?", [] if full_pool else [req.limit])
    logger.info("[retrain/universal] universe_policy=%s stock_count=%d", "full_market" if full_pool else "requested_limit", len(rows))
    return rows


def _read_gcs_parquet_rows(gcs_uri: str, *, integrity_meta: dict | None = None) -> Iterator[dict]:
    import polars as pl
    from google.cloud import storage

    bucket_name, blob_name = _parse_gcs_uri(gcs_uri)
    with tempfile.TemporaryDirectory(prefix="stockvision-retrain-snapshot-") as tmp:
        local_path = Path(tmp) / Path(blob_name).name
        storage.Client().bucket(bucket_name).blob(blob_name).download_to_filename(str(local_path))
        # Keep one columnar component resident; never expand a whole snapshot
        # into Python dictionaries before the consumer projects its columns.
        if integrity_meta is not None:
            from services.training_snapshot_integrity import verify_component_file
            frame = verify_component_file(local_path, integrity_meta)
        else:
            frame = pl.read_parquet(local_path)
        yield from frame.iter_rows(named=True)


def _group_rows_by_key(
    rows: Iterable[dict],
    *,
    key: str,
    allowed: set,
    limit: int,
    mapper,
) -> dict:
    grouped = {item: [] for item in allowed}
    for row in rows:
        value = row.get(key)
        if value not in grouped:
            continue
        grouped[value].append(mapper(row))
    for value in grouped:
        # Stable per-stock ordering preserves duplicate-date semantics while
        # avoiding a second global list of unprojected source dictionaries.
        grouped[value].sort(key=lambda row: str(row.get("date") or ""))
        if len(grouped[value]) > limit:
            grouped[value] = grouped[value][-limit:]
    return grouped


def _snapshot_sentiment_map(rows: Iterable[dict], stock_ids: list[int], limit: int = 45) -> dict[int, list[dict]]:
    return _group_rows_by_key(
        rows,
        key="stock_id",
        allowed=set(stock_ids),
        limit=limit,
        mapper=lambda r: {"date": r.get("date"), "score": r.get("score")},
    )


def _snapshot_per_stock_ts_map(
    *,
    monthly_revenue_rows: Iterable[dict] | None,
    canonical_fundamental_rows: Iterable[dict] | None,
    margin_rows: Iterable[dict] | None,
    shareholding_rows: Iterable[dict] | None,
    stock_ids: list[int],
    symbol_to_id: dict[str, int] | None = None,
) -> dict[int, dict[str, dict]]:
    stock_id_set = set(stock_ids)
    per_stock_ts: dict[int, dict[str, dict]] = {}

    def ensure_date(stock_id, date_key: str) -> dict:
        per_stock_ts.setdefault(stock_id, {})
        per_stock_ts[stock_id].setdefault(date_key, {})
        return per_stock_ts[stock_id][date_key]

    for row in monthly_revenue_rows or []:
        sid = row.get("stock_id")
        if sid not in stock_id_set:
            continue
        date_key = monthly_revenue_available_date(str(row.get("date") or ""))
        values = ensure_date(sid, date_key)
        for source, target in (
            ("revenue_yoy", "revenue_yoy"),
            ("revenue_mom", "revenue_mom"),
            ("revenue", "revenue"),
        ):
            if row.get(source) is not None:
                values[target] = row[source]

    symbol_to_id = symbol_to_id or {}
    for row in canonical_fundamental_rows or []:
        sid = symbol_to_id.get(str(row.get("stock_id") or ""))
        available_date = str(row.get("available_date") or "")
        if sid not in stock_id_set or not available_date:
            continue
        values = ensure_date(sid, available_date)
        for name in ("eps", "roe", "pe", "pb", "dividend_yield", "revenue_growth_yoy"):
            if row.get(name) is not None:
                values[name] = row[name]

    for row in margin_rows or []:
        sid = row.get("stock_id")
        if sid not in stock_id_set or not row.get("date"):
            continue
        values = ensure_date(sid, str(row.get("date")))
        if row.get("margin_balance") is not None:
            values["margin_balance"] = row["margin_balance"]
        if row.get("short_ratio") is not None:
            values["short_ratio"] = row["short_ratio"]

    for row in sorted(shareholding_rows or [], key=lambda r: str(r.get('date') or '').replace('-', '')):
        sid = row.get("stock_id")
        if sid not in stock_id_set or not row.get("date") or row.get("retail_pct") is None:
            continue
        available_date = shareholding_available_date(row)
        if available_date is not None:
            ensure_date(sid, available_date)["retail_pct"] = row.get("retail_pct")

    return per_stock_ts


def _truthy_env(name: str) -> bool:
    return str(os.environ.get(name, "")).strip().lower() in {"1", "true", "yes", "on"}


def _timesfm_l175_feature_release_requested(req: UniversalRetrainTriggerRequest) -> bool:
    return (
        (req.candidate_type or "").strip() == TIMESFM_L175_L2_FEATURE_RELEASE_CANDIDATE_TYPE
        or _truthy_env("TIMESFM_L175_RETRAIN_FEATURES_ENABLED")
    )


def _clean_timesfm_l175_features(features: object) -> dict[str, float] | None:
    if not isinstance(features, dict):
        return None
    cleaned: dict[str, float] = {}
    numeric_seen = 0
    for name in TIMESFM_L175_FEATURE_NAMES:
        source_key = name.replace("timesfm_l175_", "", 1)
        raw = features.get(source_key)
        if raw is None:
            raw = features.get(name)
        try:
            value = float(raw)
        except (TypeError, ValueError):
            value = 0.0
        if not math.isfinite(value):
            value = 0.0
        elif raw is not None:
            numeric_seen += 1
        cleaned[source_key] = value
    if numeric_seen <= 0:
        return None
    return cleaned


def _extract_timesfm_l175_features(forecast_data: object) -> dict[str, float] | None:
    if isinstance(forecast_data, str):
        try:
            forecast_data = json.loads(forecast_data)
        except json.JSONDecodeError:
            return None
    if not isinstance(forecast_data, dict):
        return None
    sidecar = forecast_data.get("timesfm_sidecar")
    if not isinstance(sidecar, dict):
        return None
    features = _clean_timesfm_l175_features(sidecar.get("features"))
    if features:
        return features
    return _clean_timesfm_l175_features(sidecar.get("l2_feature_values"))


def _load_timesfm_l175_history(
    *,
    stock_ids: list[int],
    run_date: str,
    lookback_days: int = TIMESFM_L175_HISTORY_LOOKBACK_DAYS,
) -> tuple[dict[int, dict[str, dict[str, float]]], dict[str, int | str]]:
    if not stock_ids:
        return {}, {"rows_scanned": 0, "rows_loaded": 0, "stocks_with_history": 0}

    try:
        run_dt = datetime.strptime(run_date, "%Y-%m-%d")
    except ValueError:
        run_dt = datetime.now(timezone.utc)
    start_date = (run_dt - timedelta(days=max(1, int(lookback_days)))).strftime("%Y-%m-%d")
    end_date = run_dt.strftime("%Y-%m-%d")
    # 420 days reach past the 120-day predictions hot window, and the R2 archive is not merged here
    # (TimesFM L1.75 is retired). Stop with a reason instead of training on a silently cut window.
    from services.retention_prediction_reads import require_hot_predictions
    require_hot_predictions(start_date, end_date, "timesfm_l175_history")

    history: dict[int, dict[str, dict[str, float]]] = {}
    rows_scanned = 0
    rows_loaded = 0
    for ci in range(0, len(stock_ids), 80):
        chunk_ids = stock_ids[ci:ci + 80]
        placeholders = ",".join("?" * len(chunk_ids))
        rows = LEARNING_D1_CLIENT.query(
            f"""
            SELECT stock_id, prediction_date, forecast_data
            FROM predictions
            WHERE model_name = 'ensemble'
              AND stock_id IN ({placeholders})
              AND prediction_date BETWEEN ? AND ?
              AND forecast_data LIKE '%"timesfm_sidecar"%'
            ORDER BY stock_id ASC, prediction_date ASC
            """,
            [*chunk_ids, start_date, end_date],
            timeout=120.0,
        )
        for row in rows or []:
            rows_scanned += 1
            features = _extract_timesfm_l175_features(row.get("forecast_data"))
            if not features:
                continue
            sid = int(row.get("stock_id"))
            date_key = str(row.get("prediction_date") or "")
            if not date_key:
                continue
            history.setdefault(sid, {})[date_key] = features
            rows_loaded += 1

    return history, {
        "source": "predictions.forecast_data.timesfm_sidecar.features",
        "lookback_days": int(lookback_days),
        "start_date": start_date,
        "end_date": end_date,
        "rows_scanned": rows_scanned,
        "rows_loaded": rows_loaded,
        "stocks_with_history": len(history),
        "history_dates": len({date_key for rows in history.values() for date_key in rows}),
    }


def _timesfm_l175_release_coverage(
    summary: dict[str, object],
    *,
    eligible_stocks: int,
    min_stock_coverage: float = TIMESFM_L175_MIN_STOCK_COVERAGE,
    min_history_dates: int = TIMESFM_L175_MIN_HISTORY_DATES,
) -> dict[str, object]:
    stocks_with_history = int(summary.get("stocks_with_history") or 0)
    history_dates = int(summary.get("history_dates") or 0)
    stock_coverage = stocks_with_history / eligible_stocks if eligible_stocks > 0 else 0.0
    blockers: list[str] = []
    if stock_coverage < min_stock_coverage:
        blockers.append("timesfm_l175_stock_coverage_below_minimum")
    if history_dates < min_history_dates:
        blockers.append("timesfm_l175_history_dates_below_minimum")
    return {
        "status": "pass" if not blockers else "fail",
        "eligible_stocks": int(eligible_stocks),
        "stocks_with_history": stocks_with_history,
        "stock_coverage": round(stock_coverage, 6),
        "min_stock_coverage": float(min_stock_coverage),
        "history_dates": history_dates,
        "min_history_dates": int(min_history_dates),
        "blockers": blockers,
    }


def _load_training_maps_from_snapshot(
    *,
    stock_ids: list[int],
    symbols: list[str],
    prices_lookback: int,
    as_of_business_date: str | None = None,
    verify_source: bool = False,
    require_full_stock_roster: bool = False,
    capture_replaces_prices: bool = False,
) -> tuple[
    dict[int, list[dict]],
    dict[int, list[dict]],
    dict[str, list[dict]],
    dict[int, list[dict]],
    dict[int, dict[str, dict]],
    dict,
] | None:
    from services.dataset_snapshots import latest_dataset_snapshot

    snapshot = latest_dataset_snapshot(
        kind="backtest_dataset",
        access_tier="compute",
        business_date=as_of_business_date,
    )
    if not snapshot or snapshot.get("manifest_errors"):
        return None
    integrity_meta = None
    if verify_source:
        from services.training_snapshot_integrity import verify_snapshot_manifest
        integrity_meta = verify_snapshot_manifest(snapshot, business_date=as_of_business_date)
    def read_component(name):
        uri=component_uris[name]
        return (_read_gcs_parquet_rows(uri, integrity_meta=integrity_meta[name])
                if integrity_meta is not None else _read_gcs_parquet_rows(uri))
    component_uris = _snapshot_component_uris(snapshot)
    required = {"prices", "indicators", "chips"}
    if not required.issubset(component_uris):
        return None

    if verify_source:
        from services.training_stock_roster import select_training_stock_rows
        if "stocks" not in integrity_meta:
            raise ValueError("training_roster_snapshot_component_missing")
        metadata = json.loads(snapshot["metadata_json"])
        roster = select_training_stock_rows(read_component("stocks"),
            start_date=metadata["start_date"], end_date=metadata["end_date"])
        identities = {row["id"]: row["symbol"] for row in roster}
        if (len(stock_ids) != len(symbols) or len(set(stock_ids)) != len(stock_ids)
                or len(set(symbols)) != len(symbols)
                or (require_full_stock_roster and set(stock_ids) != set(identities))
                or any(identities.get(sid) != symbol for sid, symbol in zip(stock_ids, symbols))):
            raise ValueError("training_roster_snapshot_identity_changed")
    stock_id_set = set(stock_ids)
    symbol_set = set(symbols)
    prices_rows = read_component("prices")
    indicators_rows = read_component("indicators")
    chips_rows = read_component("chips")
    sentiment_rows = read_component("sentiment") if component_uris.get("sentiment") else []
    monthly_revenue_rows = (
        read_component("monthly_revenue") if component_uris.get("monthly_revenue") else []
    )
    canonical_fundamental_rows = (
        read_component("canonical_fundamentals")
        if component_uris.get("canonical_fundamentals") else []
    )
    margin_rows = read_component("margin_data") if component_uris.get("margin_data") else []
    shareholding_rows = (
        read_component("shareholding") if component_uris.get("shareholding") else []
    )

    # A session without an observed close is absent, not a bar (same rule as
    # payload_builder._bulk_load_prices); keeping it crashes float(close) downstream.
    dropped_null_close = 0

    def observed_prices_rows():
        nonlocal dropped_null_close
        for r in prices_rows:
            if r.get("close") is None:
                dropped_null_close += 1
                continue
            yield r

    # capture_replaces_prices (prep_only): the sealed price capture replaces snapshot prices
    # and node rebuilds every indicator. Snapshot prices are only compared by date and
    # count, and snapshot indicators are never read, so neither is expanded (OOM-1106).
    price_mapper = (lambda r: {"date": r.get("date")}) if capture_replaces_prices else (lambda r: {
        "date": r.get("date"),
        "open": r.get("open"),
        "high": r.get("high"),
        "low": r.get("low"),
        "close": r.get("close"),
        "volume": r.get("volume"),
        "adj_close": r.get("adj_close"),
        "avg_price": r.get("avg_price"),
    })
    prices_map = _group_rows_by_key(
        observed_prices_rows(),
        key="stock_id",
        allowed=stock_id_set,
        limit=prices_lookback,
        mapper=price_mapper,
    )
    if dropped_null_close:
        logger.warning("[retrain/universal] dropped %d snapshot price rows with NULL close", dropped_null_close)
    if capture_replaces_prices:
        # Still read the component once so its integrity check runs as before.
        next(iter(indicators_rows), None)
        indicators_rows = ()
    indicators_map = _group_rows_by_key(
        indicators_rows,
        key="stock_id",
        allowed=stock_id_set,
        limit=prices_lookback,
        mapper=lambda r: {
            "date": r.get("date"),
            "ma5": r.get("ma5"),
            "ma10": r.get("ma10"),
            "ma20": r.get("ma20"),
            "ma60": r.get("ma60"),
            "rsi14": r.get("rsi14"),
            "macdHist": r.get("macd_hist", r.get("macdHist")),
            "bb_upper": r.get("bb_upper"),
            "bb_lower": r.get("bb_lower"),
            "atr14": r.get("atr14"),
            "plusDi14": r.get("plus_di14", r.get("plusDi14")),
            "minusDi14": r.get("minus_di14", r.get("minusDi14")),
            "adx14": r.get("adx14"),
            "parabolicSar": r.get("parabolic_sar", r.get("parabolicSar")),
            "cci20": r.get("cci20"),
            "volumeWeightedRsi14": r.get("volume_weighted_rsi14"),
            "volumeMomentumDivergence132710": r.get("volume_momentum_divergence_13_27_10"),
        },
    )
    chips_map = _group_rows_by_key(
        chips_rows,
        key="symbol",
        allowed=symbol_set,
        limit=prices_lookback,
        mapper=lambda r: {
            "date": r.get("date"),
            "foreign_net": r.get("foreign_net"),
            "trust_net": r.get("trust_net"),
            "dealer_net": r.get("dealer_net"),
            "margin_balance": r.get("margin_balance"),
            "short_balance": r.get("short_balance"),
        },
    )
    if component_uris.get("broker_flows"):
        broker_rows = read_component("broker_flows")
        by_symbol_date = {symbol: {row["date"]: row for row in rows} for symbol, rows in chips_map.items()}
        seen = set()
        for row in broker_rows:
            symbol, day = str(row.get("symbol") or ""), str(row.get("date") or "")
            available = str(row.get("as_of_date") or "")[:10]
            if symbol not in symbol_set or not day or not available or available > day:
                continue
            if (symbol, day) in seen:
                raise ValueError("feature_data_quality_duplicate_broker_keys")
            seen.add((symbol, day))
            target = by_symbol_date.setdefault(symbol, {}).setdefault(day, {"date": day})
            for source, destination in (("net_shares", "broker_net_shares"), ("estimated_amount", "broker_estimated_amount"), ("concentration", "broker_concentration"), ("broker_count", "broker_count")):
                target[destination] = row.get(source)
        chips_map = {symbol: sorted(rows.values(), key=lambda row: row["date"])[-prices_lookback:] for symbol, rows in by_symbol_date.items()}
    sentiment_map = _snapshot_sentiment_map(sentiment_rows, stock_ids) if sentiment_rows else {}
    per_stock_ts_map = _snapshot_per_stock_ts_map(
        monthly_revenue_rows=monthly_revenue_rows,
        canonical_fundamental_rows=canonical_fundamental_rows,
        margin_rows=margin_rows,
        shareholding_rows=shareholding_rows,
        stock_ids=stock_ids,
        symbol_to_id={symbol: stock_id for stock_id, symbol in zip(stock_ids, symbols)},
    )
    return prices_map, indicators_map, chips_map, sentiment_map, per_stock_ts_map, {
        "snapshot_id": snapshot.get("snapshot_id"),
        "kind": snapshot.get("kind"),
        "business_date": snapshot.get("business_date"),
        "schema_version": snapshot.get("schema_version"),
        "row_count": snapshot.get("row_count"),
        "checksum": snapshot.get("checksum"),
        "gcs_uri": snapshot.get("gcs_uri"),
        "producer_run_id": snapshot.get("producer_run_id"),
        "components": sorted(component_uris),
        "source_integrity": {"status": "verified" if integrity_meta is not None else "not_requested",
            "component_meta": integrity_meta, "snapshot_checksum": snapshot.get("checksum")},
    }


def _build_followup_webhook_url(request: Request | None) -> str:
    explicit = (
        os.environ.get("RETRAIN_FOLLOWUP_URL", "").strip()
        or os.environ.get("ML_CONTROLLER_PUBLIC_URL", "").strip()
    )
    if explicit:
        explicit = _force_https(explicit)
        if explicit.rstrip("/").endswith("/retrain/followup"):
            return explicit.rstrip("/")
        return f"{explicit.rstrip('/')}/retrain/followup"
    if request is not None:
        base = _force_https(str(request.base_url).rstrip("/"))
        return f"{base}/retrain/followup"
    return "http://localhost/retrain/followup"


def _build_prebuilt_oof_dataset_snapshot(
    *,
    verified_prep: dict[str, object],
    verified_feature_pool: dict[str, object],
    verified_sequence: dict[str, object],
    source_cohort_id: str,
    source_manifest_checksum: str,
    business_date: str,
) -> dict[str, object]:
    """Bind prep V2 evidence under the immutable full-fit lineage contract."""

    return {
        **verified_prep,
        "prep_schema_version": verified_prep.get("schema_version"),
        "schema_version": "active8-oof-full-fit-prep-lineage-v2",
        "snapshot_id": f"oof_full_fit:{source_cohort_id}:{source_manifest_checksum}",
        "business_date": business_date,
        "source_cohort_id": source_cohort_id,
        "source_manifest_checksum": source_manifest_checksum,
        "feature_pool": verified_feature_pool,
        "sequence": verified_sequence,
    }


def _upsert_retrain_status(
    run_id: str,
    *,
    status: str,
    summary: dict | None = None,
    source: str = "ml-controller",
    action: str = "retrain_followup",
    downstream_notes: str = "",
) -> None:
    payload_summary = json.dumps(summary or {}, ensure_ascii=False)
    sql = """
        INSERT INTO webhook_log
          (idempotency_key, received_at, source, action, payload_summary, status, downstream_notes)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(idempotency_key) DO UPDATE SET
          received_at = excluded.received_at,
          source = excluded.source,
          action = excluded.action,
          payload_summary = excluded.payload_summary,
          status = excluded.status,
          downstream_notes = excluded.downstream_notes
    """
    OPS_D1_CLIENT.execute(
        sql,
        [
            run_id,
            datetime.now(timezone.utc).isoformat(),
            source,
            action,
            payload_summary,
            status,
            downstream_notes,
        ],
    )


# ?? Universal Model Retrain ?????????????????????????????????????????????????

# Sector ??int encoding (must match ml-service/app/features/__init__.py)
_SECTOR_ENCODING: dict[str, int] = {}  # populated lazily from D1


def _build_sector_encoding() -> dict[str, int]:
    """Load distinct industry tags from D1 and assign integer codes."""
    global _SECTOR_ENCODING
    if _SECTOR_ENCODING:
        return _SECTOR_ENCODING
    rows = MARKET_D1_CLIENT.query(
        "SELECT DISTINCT tag FROM finlab_taxonomy_tags "
        "WHERE tag_type='industry' AND source='finlab.security_categories' ORDER BY tag"
    )
    _SECTOR_ENCODING = {r["tag"]: i for i, r in enumerate(rows)}
    logger.info(f"[universal] sector encoding: {len(_SECTOR_ENCODING)} industries")
    return _SECTOR_ENCODING


def _estimate_cap_bucket(prices: list[dict]) -> int:
    """Estimate market_cap_bucket from avg close ? avg volume (proxy).
    0=micro, 1=small, 2=mid, 3=large, 4=mega
    """
    if not prices:
        return 2
    recent = prices[-20:] if len(prices) >= 20 else prices
    avg_close = sum(float(p.get("close", 0)) for p in recent) / len(recent)
    avg_vol = sum(float(p.get("volume", 0)) for p in recent) / len(recent)
    proxy = avg_close * avg_vol  # ~daily turnover (NTD)
    if proxy > 5_000_000_000:
        return 4  # mega
    if proxy > 1_000_000_000:
        return 3  # large
    if proxy > 200_000_000:
        return 2  # mid
    if proxy > 50_000_000:
        return 1  # small
    return 0  # micro


def _volume_bucket(prices: list[dict]) -> int:
    """Avg volume bucket: 0=very low, 1=low, 2=mid, 3=high, 4=very high."""
    if not prices:
        return 2
    recent = prices[-20:] if len(prices) >= 20 else prices
    avg_vol = sum(float(p.get("volume", 0)) for p in recent) / len(recent)
    if avg_vol > 50_000_000:
        return 4
    if avg_vol > 10_000_000:
        return 3
    if avg_vol > 2_000_000:
        return 2
    if avg_vol > 500_000:
        return 1
    return 0


async def _dispatch_prebuilt_oof_full_fit(
    *,
    req: UniversalRetrainTriggerRequest,
    request: Request | None,
    run_id: str,
    run_date: str,
    lock_key: str,
) -> dict[str, object]:
    from google.cloud import storage
    from services.external_producer import (
        full_fit_request_path,
        validate_external_producer_scope,
        validate_producer_mode,
        write_once_external_request,
    )

    try:
        full_fit_producer = validate_producer_mode(req.full_fit_producer, field_name="full_fit_producer")
        validate_external_producer_scope(
            full_fit_producer=full_fit_producer,
            model_profile_schema_version=req.model_profile_schema_version,
            cadence=(req.oof_lifecycle_resume or {}).get("cadence") if isinstance(req.oof_lifecycle_resume, dict) else None,
            require_monthly=True,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    def _prepare_prebuilt_payload_sync():
        bucket_name = os.environ.get("GCS_BUCKET_NAME") or os.environ.get("RETRAIN_LOCK_BUCKET")
        if not bucket_name:
            raise RuntimeError("prebuilt_canonical_prep_bucket_missing")
        bucket = storage.Client().bucket(bucket_name)
        verified = _verify_prebuilt_canonical_prep(
            bucket=bucket,
            prefix=str(req.prebuilt_prep_gcs_prefix or ""),
            expected_manifest_checksum=str(req.prebuilt_prep_manifest_checksum or ""),
            expected_target_semantic_version=str(req.prebuilt_prep_target_semantic_version or ""),
            expected_producer_source_sha=str(req.prebuilt_prep_producer_source_sha or ""),
            expected_feature_semantic=semantic_for_profile(req.model_profile_schema_version),
        )
        from services.training_source_preflight import require_single_adjustment_capture
        require_single_adjustment_capture(bucket, prep_gcs_prefix=verified["gcs_prefix"],
                                          sequence_gcs_prefix=verified["sequence_gcs_prefix"])
        pit_attached = None
        if req.pit_certification is not None:
            # Trainers record the flag from this receipt, so it is re-derived and bound to this
            # capture and prep here; a receipt is never forwarded as given (C28-02 §4.4).
            from services.pit_certification import verify_bound_receipt
            bound = verify_bound_receipt(bucket, sequence_gcs_prefix=verified["sequence_gcs_prefix"],
                                         prep_gcs_prefixes=[verified["gcs_prefix"]])
            reasons = list(bound.get("reasons") or [])
            if bound.get("receipt_sha256") != req.pit_certification.get("receipt_sha256"):
                reasons.append("request_receipt_sha256_mismatch")
            if not bound["certified"] or reasons:
                raise ValueError(("pit_certification_not_verified:" + ",".join(reasons or ["not_certified"]))[:500])
            pit_attached = bound["attached"]
        elif verified.get("pit_contract_version") is not None:
            # Without a receipt the artifact would not record the lags its features carry.
            raise ValueError("pit_prep_requires_certification")
        sequence_verified = _verify_prebuilt_sequence_prep(
            bucket=bucket,
            prefix=str(req.sequence_gcs_prefix or ""),
            expected_manifest_checksum=str(req.prebuilt_sequence_manifest_checksum or ""),
            expected_batch_checksums=req.prebuilt_sequence_batch_checksums,
            expected_target_semantic_version=str(req.prebuilt_prep_target_semantic_version or ""),
        )
        if req.sequence_gcs_prefix and (
            str(req.sequence_gcs_prefix).strip().rstrip("/") != verified["sequence_gcs_prefix"]
        ):
            raise ValueError("prebuilt_canonical_prep_sequence_prefix_mismatch")
        if (
            verified.get("schema_version") == ACTIVE8_ADJUSTED_PREP_SCHEMA_VERSION
            and verified.get("sequence_manifest_checksum")
            != sequence_verified.get("lineage_manifest_checksum")
        ):
            raise ValueError("prebuilt_canonical_prep_sequence_checksum_mismatch")
        if len(str(req.prebuilt_prep_source_manifest_checksum or "")) != 64:
            raise ValueError("prebuilt_canonical_prep_source_manifest_checksum_missing")
        if not str(req.prebuilt_prep_source_cohort_id or "").strip():
            raise ValueError("prebuilt_canonical_prep_source_cohort_missing")
        feature_pool_verified: dict[str, object] = {}
        if (
            "tree" in {str(group).strip().lower() for group in req.train_model_groups}
            or req.prebuilt_feature_pool_path
        ):
            feature_pool_verified = _verify_prebuilt_feature_pool(
                bucket=bucket,
                path=str(req.prebuilt_feature_pool_path or ""),
                expected_checksum=str(req.prebuilt_feature_pool_checksum or ""),
                expected_cohort_id=str(req.prebuilt_prep_source_cohort_id),
                expected_source_manifest_checksum=str(req.prebuilt_prep_source_manifest_checksum),
                expected_target_semantic_version=str(req.prebuilt_prep_target_semantic_version),
                model_profile_schema_version=req.model_profile_schema_version,
            )

        lookback = resolve_training_lookback(
            load_trading_config_for_lookback(),
            req.model_profile_schema_version,
        )
        training_policy = TrainingPolicy.from_lookback(lookback)
        release_groups, release_targets = normalize_release_execution_scope(
            req.train_model_groups,
            req.artifact_lifecycle_targets,
            model_profile_schema_version=req.model_profile_schema_version,
            models=req.release_roster,
        )
        req.train_model_groups = release_groups
        req.artifact_lifecycle_targets = release_targets
        sequence_batch_count = int(sequence_verified["batch_count"])
        if req.sequence_batch_count and int(req.sequence_batch_count) != sequence_batch_count:
            raise ValueError("prebuilt_sequence_batch_count_mismatch")
        sequence_contract: dict[str, object] = {
            "sequence_gcs_prefix": sequence_verified["gcs_prefix"],
            "sequence_batch_count": sequence_batch_count,
        }
        for key in ("sequence_seq_len", "dlinear_seq_len", "patchtst_seq_len", "itransformer_seq_len"):
            value = getattr(req, key, None)
            if value:
                sequence_contract[key] = int(value)

        followup_webhook_url = ""
        payload = {
            "batch_count": verified["batch_count"],
            "candidate_type": req.candidate_type,
            "drift_target_models": req.drift_target_models,
            "drift_target_families": req.drift_target_families,
            "train_model_groups": req.train_model_groups,
            "artifact_lifecycle_targets": req.artifact_lifecycle_targets,
            "artifact_lifecycle_contracts": req.artifact_lifecycle_contracts,
            "artifact_lifecycle_only": req.artifact_lifecycle_only,
            "register_challengers": req.register_challengers,
            "promotion_eligible_models": req.promotion_eligible_models,
            "oof_promotion_evidence": req.oof_promotion_evidence,
            "oof_lifecycle_resume": req.oof_lifecycle_resume,
            "generation_mode": "oof_full_fit_release",
            "signal_date_max": req.signal_date_max,
            "label_known_at_max": req.label_known_at_max,
            **({"pit_certification": pit_attached} if pit_attached is not None else {}),
            # Trainers record the version the prep was built under (ml-service pit_contract.vintage_scope).
            **({"pit_contract_version": verified["pit_contract_version"]}
               if verified.get("pit_contract_version") is not None else {}),
            "cohort_id": str(req.prebuilt_prep_source_cohort_id),
            "label_horizon_days": 5,
            "training_policy": training_policy.to_dict(),
            "dataset_snapshot": _build_prebuilt_oof_dataset_snapshot(
                verified_prep=verified,
                verified_feature_pool=feature_pool_verified,
                verified_sequence=sequence_verified,
                source_cohort_id=str(req.prebuilt_prep_source_cohort_id),
                source_manifest_checksum=str(req.prebuilt_prep_source_manifest_checksum),
                business_date=run_date,
            ),
            "release_training_contract": build_release_training_contract(
                run_date=run_date,
                dataset_snapshot=_build_prebuilt_oof_dataset_snapshot(
                    verified_prep=verified,
                    verified_feature_pool=feature_pool_verified,
                    verified_sequence=sequence_verified,
                    source_cohort_id=str(req.prebuilt_prep_source_cohort_id),
                    source_manifest_checksum=str(req.prebuilt_prep_source_manifest_checksum),
                    business_date=run_date,
                ),
                producer_source_sha=_runtime_source_sha(),
                model_profile_schema_version=req.model_profile_schema_version,
                models=req.release_roster,
                deployment_epochs=req.deployment_epochs,
            ),
            "timesfm_l175_feature_release": {"requested": False},
            "followup_webhook_url": followup_webhook_url,
            "gcs_prefix": verified["gcs_prefix"],
            "feature_pool_path": feature_pool_verified.get("path"),
            "run_id": run_id,
            "lock_key": lock_key,
            "run_date": run_date,
            **sequence_contract,
        }
        return bucket, verified, feature_pool_verified, sequence_contract, followup_webhook_url, payload

    bucket, verified, feature_pool_verified, sequence_contract, followup_webhook_url, payload = await asyncio.to_thread(
        _prepare_prebuilt_payload_sync
    )
    if full_fit_producer == "colab":
        cohort_id = str(req.prebuilt_prep_source_cohort_id or "").strip()
        cutoff = str(
            (req.oof_lifecycle_resume or {}).get("knowledge_cutoff_date")
            if isinstance(req.oof_lifecycle_resume, dict)
            else ""
        ).strip() or run_date
        request_path = full_fit_request_path(cohort_id, cutoff, run_id)
        external_payload = {k: v for k, v in payload.items() if k != "followup_webhook_url"}
        _doc, request_sha256, _created = await asyncio.to_thread(
            write_once_external_request,
            bucket,
            request_path,
            external_payload,
        )
        orchestrator_result: dict[str, object] = {
            "producer": "colab",
            "request_path": request_path,
            "request_sha256": request_sha256,
        }
        await asyncio.to_thread(
            _upsert_retrain_status,
            run_id,
            status="orchestrator_dispatched",
            summary={
                "lock_key": lock_key,
                "run_date": run_date,
                "prebuilt_oof_full_fit": True,
                "producer": "colab",
                "verified_prep": verified,
                "verified_feature_pool": feature_pool_verified,
                "source_cohort_id": req.prebuilt_prep_source_cohort_id,
                "source_manifest_checksum": req.prebuilt_prep_source_manifest_checksum,
                "sequence_contract": sequence_contract,
                "orchestrator_result": orchestrator_result,
            },
            downstream_notes="await_external_full_fit_terminal",
        )
        return {
            "status": "dispatched",
            "prebuilt_oof_full_fit": True,
            "producer": "colab",
            "external_compute_pending": True,
            "run_id": run_id,
            "lock_key": lock_key,
            "verified_prep": verified,
            "sequence_contract": sequence_contract,
            "orchestrator_result": orchestrator_result,
        }

    from services.modal_client import retrain_orchestrator

    orchestrator_result = await retrain_orchestrator(payload=payload, fire_and_forget=True)
    function_call_id = str(orchestrator_result.get("function_call_id") or "")
    if not function_call_id.startswith("fc-"):
        raise RuntimeError("prebuilt_oof_full_fit_function_call_id_missing")
    await asyncio.to_thread(
        _upsert_retrain_status,
            run_id,
            status="orchestrator_dispatched",
            summary={
                "lock_key": lock_key,
                "run_date": run_date,
                "prebuilt_oof_full_fit": True,
                "verified_prep": verified,
                "verified_feature_pool": feature_pool_verified,
                "source_cohort_id": req.prebuilt_prep_source_cohort_id,
                "source_manifest_checksum": req.prebuilt_prep_source_manifest_checksum,
                "sequence_contract": sequence_contract,
                "orchestrator_result": orchestrator_result,
            },
            downstream_notes="await_modal_followup",
    )
    return {
        "status": "dispatched",
        "prebuilt_oof_full_fit": True,
        "run_id": run_id,
        "lock_key": lock_key,
        "verified_prep": verified,
        "sequence_contract": sequence_contract,
        "orchestrator_result": orchestrator_result,
        "followup_webhook_url": followup_webhook_url,
    }

_UNIVERSAL_RETRAIN_LOCK = asyncio.Lock()


@router.post("/universal/run")
@router.post("/universal")
async def trigger_universal_retrain(
    req: UniversalRetrainTriggerRequest = Body(default=UniversalRetrainTriggerRequest()),
    request: Request = None,
):
    """
    ?典???universal model retrain trigger.

    1. Load ALL stocks from D1 (no in_current_watchlist filter ??universal covers all)
    2. Bulk load prices/indicators/chips/sentiment
    3. Add stock_meta (sector_encoded, market_cap_bucket, avg_volume_bucket)
    4. Send pooled payload to Modal retrain_universal_model
    """
    async with _UNIVERSAL_RETRAIN_LOCK:
        return await _trigger_universal_retrain_impl(req, request)


async def _trigger_universal_retrain_impl(
    req: UniversalRetrainTriggerRequest,
    request: Request = None,
):
    t0 = time.time()
    tw_now = datetime.now(timezone.utc) + timedelta(hours=8)
    run_id = f"universal-{tw_now.strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:8]}"

    from services.external_producer import validate_external_producer_scope, validate_producer_mode
    try:
        _ff_producer = validate_producer_mode(req.full_fit_producer, field_name="full_fit_producer")
        validate_external_producer_scope(
            full_fit_producer=_ff_producer,
            model_profile_schema_version=req.model_profile_schema_version,
            cadence=(req.oof_lifecycle_resume or {}).get("cadence") if isinstance(req.oof_lifecycle_resume, dict) else None,
            require_monthly=True,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if _ff_producer != "modal" and (req.prep_only or not req.prebuilt_prep_gcs_prefix):
        raise HTTPException(status_code=422, detail="external_full_fit_requires_prebuilt_oof_full_fit")

    # ?? Idempotency check (P0-4, persistent via GCS) ?????????????????????????
    scheduler_date = tw_now.date().isoformat()
    run_date = req.run_date or scheduler_date
    prep_output_gcs_prefix = str(req.prep_output_gcs_prefix or "").strip().rstrip("/")
    if req.inference_only and (not req.prep_only or req.train_model_groups):
        return {"status":"rejected", "error":"inference_composition_cannot_train"}
    pit_variants: list[dict] = []
    if req.pit_variant_versions:
        # Lagged copies only of a no-fit inference prep; a training prep carries a receipt instead.
        if not (req.prep_only and req.inference_only) or req.model_profile_schema_version == R33_PROFILE:
            return {"status":"rejected", "error":"pit_variant_requires_inference_prep"}
        from services.pit_daily_sources import variant_specs
        try:
            pit_variants = variant_specs(prep_output_gcs_prefix, req.pit_variant_versions)
        except ValueError as exc:
            return {"status":"rejected", "error":_rejection(exc, run_id, "pit_variant_specs_invalid", ("pit_variant_version_unknown",)),
                    "run_id":run_id}
    if req.pit_certification is not None and not req.prebuilt_prep_gcs_prefix:
        # Only an OOF full-fit from a verified prebuilt prep can carry a PIT receipt.
        return {"status":"rejected", "error":"pit_certification_requires_prebuilt_prep"}
    if req.prep_only and (
        not prep_output_gcs_prefix
        or not prep_output_gcs_prefix.startswith("universal/oof_forward_prep_v2/")
    ):
        return {
            "status": "rejected",
            "error": "prep_only_immutable_output_prefix_required",
            "required_prefix": "universal/oof_forward_prep_v2/<run-id>",
        }
    if req.prep_only and not req.sequence_gcs_prefix:
        return {"status":"rejected", "error":"prep_only_single_price_capture_required"}
    if not req.prep_only and not req.prebuilt_prep_gcs_prefix:
        return {"status":"rejected", "error":"training_requires_verified_canonical_prep"}
    prep_bucket = None
    prep_lookback: Optional[TrainingLookback] = None
    if req.prep_only:
        def _check_prep_only_receipt_sync():
            from google.cloud import storage as _prep_storage

            prep_bucket = _prep_storage.Client().bucket(
                os.environ.get("GCS_BUCKET_NAME", "stockvision-models")
            )
            resolved_lookback = resolve_training_lookback(
                load_trading_config_for_lookback(),
                req.model_profile_schema_version,
            )
            try:
                sealed = _verified_prep_only_receipt(
                    prep_bucket,
                    prep_output_gcs_prefix,
                    run_date,
                    expected_feature_semantic=semantic_for_profile(req.model_profile_schema_version),
                    expected_price_lookback_sessions=resolved_lookback.sessions,
                )
            except (ValueError, json.JSONDecodeError) as exc:
                return prep_bucket, resolved_lookback, {
                    "status": "rejected",
                    "error": _rejection(exc, run_id, "prep_only_sealed_receipt_unreadable", _PREP_RECEIPT_REJECTIONS),
                    "output_gcs_prefix": prep_output_gcs_prefix,
                    "run_id": run_id,
                }
            if sealed is not None:
                if not sealed.get("global_capture"):
                    return prep_bucket, resolved_lookback, {"status":"rejected", "error":"prep_only_global_capture_required"}
                if not sealed.get("long_source_capture"):
                    return prep_bucket, resolved_lookback, {"status":"rejected", "error":"prep_only_long_source_capture_required"}
                if not sealed.get("auxiliary_capture"):
                    return prep_bucket, resolved_lookback, {"status":"rejected", "error":"prep_only_auxiliary_capture_required"}
                if not req.inference_only and sealed["auxiliary_capture"].get("schema_version") == "inference-auxiliary-composition-binding-v1":
                    return prep_bucket, resolved_lookback, {"status":"rejected", "error":"inference_composition_cannot_train"}
                if not sealed.get("market_cap_capture"):
                    return prep_bucket, resolved_lookback, {"status":"rejected", "error":"prep_only_market_cap_capture_required"}
                from services.training_source_preflight import _sealed_manifest
                sequence = _sealed_manifest(prep_bucket, req.sequence_gcs_prefix, "sequence_manifest.json", compact=True)
                if (sealed.get("price_capture") or {}).get("sequence_manifest_checksum") != sequence["manifest_checksum"]:
                    return prep_bucket, resolved_lookback, {"status":"rejected", "error":"prep_only_price_capture_binding_mismatch"}
                return prep_bucket, resolved_lookback, {
                    **sealed,
                    "status": "idempotent_ready",
                    "receipt_path": f"{prep_output_gcs_prefix}/prep/immutable_receipt.json",
                }
            return prep_bucket, resolved_lookback, None

        prep_bucket, prep_lookback, _early_receipt_resp = await asyncio.to_thread(_check_prep_only_receipt_sync)
        if _early_receipt_resp is not None:
            return _early_receipt_resp
    if req.prep_only and req.inference_only:
        # Telemetry only: no sealed receipt, so this call builds the inference batches; that
        # time belongs to the feature-batch stage card. A resumed input-event run never reaches
        # the report in produce_inference_snapshot, and the consuming run returns above.
        # The caller's substage('feature_preparation') times the build from here.
        from services.pipeline_progress import begin
        await begin('feature_preparation')
    # R33 training prep: per-field latest sealed auxiliary captures and a 252-session feature warmup.
    r33_prep = req.prep_only and not req.inference_only and req.model_profile_schema_version == R33_PROFILE
    lock_scope = hashlib.sha256(prep_output_gcs_prefix.encode("utf-8")).hexdigest()[:12]
    lock_key = f"prep-only:{run_date}:{lock_scope}" if req.prep_only else f"retrain:{run_date}"
    lock_ttl_seconds = _PREP_ONLY_LOCK_TTL_SECONDS if req.prep_only else _UNIVERSAL_LOCK_TTL_SECONDS

    def _inspect_inventory_and_acquire_lock_sync():
        if req.prep_only:
            from services.capture_inventory import inspect_capture_inventory
            inventory_started = time.time()
            try:
                inventory = inspect_capture_inventory(prep_bucket,
                    sequence_gcs_prefix=req.sequence_gcs_prefix, run_date=run_date, inference_only=req.inference_only,
                    **({"per_field_auxiliary": True, "require_aligned_history": True} if r33_prep else {}))
            except Exception as exc:
                return {"status": "rejected", "error": _rejection(exc, run_id, "prep_source_inventory_unreadable"),
                        "run_id": run_id}
            if inventory["status"] != "inventory_ready":
                return {"status": "rejected", "error": "prep_source_inventory_incomplete",
                        "detail": json.dumps(inventory["issues"], sort_keys=True),
                        "source_inventory": inventory, "run_id": run_id}
            logger.info("[retrain/universal] prep pre-lock checks receipt_seconds=%.1f inventory_seconds=%.1f",
                        inventory_started - t0, time.time() - inventory_started)
        lock_result = retrain_lock.acquire(
            lock_key,
            ttl_seconds=lock_ttl_seconds,
            metadata={
                "run_id": run_id,
                "run_date": run_date,
                "limit": req.limit,
                "candidate_type": req.candidate_type,
                "promotion_eligible_models": req.promotion_eligible_models,
                "tw_now": tw_now.isoformat(),
            },
        )
        if not lock_result.acquired:
            logger.info(
                f"[retrain/universal] {lock_result.reason} ??skip duplicate trigger "
                f"(backend={lock_result.backend})"
            )
            return {
                "status": "skipped",
                "reason": lock_result.reason,
                "lock_key": lock_key,
                "backend": lock_result.backend,
                "existing_instance": lock_result.existing_instance,
                "elapsed_since": lock_result.elapsed_since_acquire,
            }
        logger.info(
            f"[retrain/universal] Lock acquired: {lock_key} (backend={lock_result.backend}, "
            f"reason={lock_result.reason})"
        )

        _upsert_retrain_status(
            run_id,
            status="started",
            summary={
                "lock_key": lock_key,
                "run_date": run_date,
                "limit": req.limit,
                "lock_backend": lock_result.backend,
                "lock_ttl_seconds": lock_ttl_seconds,
            },
            downstream_notes="lock_acquired",
        )

        # ?? 1. All stocks (universal covers inactive too for training diversity) ??
        return None

    _early_lock_resp = await asyncio.to_thread(_inspect_inventory_and_acquire_lock_sync)
    if _early_lock_resp is not None:
        return _early_lock_resp

    if req.prebuilt_prep_gcs_prefix:
        try:
            return await _dispatch_prebuilt_oof_full_fit(
                req=req,
                request=request,
                run_id=run_id,
                run_date=run_date,
                lock_key=lock_key,
            )
        except Exception as exc:
            def _release_prebuilt_failure_sync():
                retrain_lock.release(lock_key, expected_metadata={"run_id": run_id})
                _upsert_retrain_status(
                    run_id,
                    status="prep_failed",
                    summary={
                        "lock_key": lock_key,
                        "run_date": run_date,
                        "reason": "prebuilt_oof_full_fit_validation_or_dispatch_failed",
                        "error": f"{type(exc).__name__}: {exc}",
                        "prebuilt_prep_gcs_prefix": req.prebuilt_prep_gcs_prefix,
                        "source_cohort_id": req.prebuilt_prep_source_cohort_id,
                    },
                    downstream_notes="prebuilt_oof_full_fit_rejected_before_training",
                )
            await asyncio.to_thread(_release_prebuilt_failure_sync)
            return {
                "status": "rejected",
                "error": _rejection(exc, run_id, "prebuilt_oof_full_fit_validation_or_dispatch_failed"),
                "run_id": run_id,
                "lock_key": lock_key,
            }
    def _load_and_build_universal_batches_sync():
        try:
            stock_rows = _training_stock_rows(req)
        except Exception as exc:
            retrain_lock.release(lock_key, expected_metadata={"run_id": run_id})
            _upsert_retrain_status(run_id, status="prep_failed",
                summary={"run_date": run_date, "reason": "training_roster_validation_failed",
                         "error_type": type(exc).__name__},
                downstream_notes="aborted_before_data_load")
            return None, {"status": "rejected", "error": "training_roster_validation_failed", "run_id": run_id}
        if not stock_rows:
            retrain_lock.release(lock_key, expected_metadata={"run_id": run_id})
            _upsert_retrain_status(
                run_id,
                status="prep_failed",
                summary={
                    "lock_key": lock_key,
                    "run_date": run_date,
                    "reason": "no_stocks_found",
                    "limit": req.limit,
                },
                downstream_notes="aborted_before_data_load",
            )
            return None, {"error": "No stocks found", "total": 0}

        stock_ids = [r["id"] for r in stock_rows]
        symbols = [r["symbol"] for r in stock_rows]
        id_to_sym = {r["id"]: r["symbol"] for r in stock_rows}
        sym_to_id = {r["symbol"]: r["id"] for r in stock_rows}

        logger.info(f"[retrain/universal] {len(stock_rows)} stocks, run_date={run_date}")

        # ?? 2. Shared market env ????????????????????????????????????????????????
        market_env_started = time.time()
        market_env, _adaptive, barrier_params, _lifecycle, _tc = load_market_env(run_date)
        logger.info("[retrain/universal] market env loaded seconds=%.1f", time.time() - market_env_started)

        # 2a. Fixed training price lookback from trading:config (board#214).
        # On prep_only, reuse prep_lookback resolved once during receipt verification so
        # receipt comparison and batch build length cannot diverge on mid-run config drift.
        lookback = (
            prep_lookback
            if prep_lookback is not None
            else resolve_training_lookback(_tc, req.model_profile_schema_version)
        )
        training_policy = TrainingPolicy.from_lookback(lookback)
        prices_lookback = lookback.sessions
        if r33_prep:
            prices_lookback += R33_FEATURE_WARMUP_SESSIONS  # warmup rows are sliced off after features
        logger.info(
            "[retrain/universal] prices_lookback=%d source=%s profile=%s",
            prices_lookback,
            lookback.source,
            lookback.profile,
        )

        # Native retrain is research/drift only. Formal releases enter through the immutable OOF full-fit dispatcher.
        release_training_contract = None

        # Prep writes the full canonical tabular matrix. Train-side policy owns
        # model-specific filtering: active tree models use feature_pool.tree_active;
        # retired tabular-neural paths are not scheduled.
        active_features = None
        logger.info("[retrain/universal] prep writes full canonical features; train-side feature policy filters active models")

        # ?? 3. Bulk load per-stock data (chunked ??CF D1 REST API binding limit ~100) ??
        D1_CHUNK = 80
        prices_map: dict = {}
        indicators_map: dict = {}
        chips_map: dict = {}
        sentiment_map: dict = {}
        per_stock_ts_map: dict[int, dict[str, dict]] = {}
        dataset_snapshot_info: dict | None = None
        try:
            snapshot_maps = _load_training_maps_from_snapshot(
                stock_ids=stock_ids,
                symbols=symbols,
                prices_lookback=prices_lookback,
                as_of_business_date=run_date,
                verify_source=req.prep_only,
                require_full_stock_roster=req.model_profile_schema_version in (*PROFILES131, "active8-release-model-profiles-v4-timexer-price", "active8-release-model-profiles-v4-timexer-exo137"),
                capture_replaces_prices=req.prep_only,
            )
        except Exception as snapshot_err:  # noqa: BLE001 - D1 fallback keeps retrain available.
            logger.warning("[retrain/universal] GCS snapshot load failed, falling back to D1: %s", snapshot_err)
            snapshot_maps = None

        snapshot_rejection = _exact_dataset_snapshot_rejection(
            require_exact=req.require_exact_dataset_snapshot or req.prep_only,
            run_date=run_date,
            snapshot_maps=snapshot_maps,
        )
        if snapshot_rejection:
            retrain_lock.release(lock_key, expected_metadata={"run_id": run_id})
            summary = {
                "lock_key": lock_key,
                "run_date": run_date,
                **snapshot_rejection,
            }
            _upsert_retrain_status(
                run_id,
                status="prep_failed",
                summary=summary,
                downstream_notes="aborted_before_data_load",
            )
            return None, {
                "status": "rejected",
                "error": summary["reason"],
                **summary,
            }

        if snapshot_maps:
            prices_map, indicators_map, chips_map, sentiment_map, per_stock_ts_map, dataset_snapshot_info = snapshot_maps
            # The tuple must not keep the snapshot maps alive after the captures replace them (OOM-1106).
            snapshot_maps = None
            logger.info(
                "[retrain/universal] GCS snapshot bulk load done: "
                f"snapshot={dataset_snapshot_info.get('snapshot_id')} "
                f"business_date={dataset_snapshot_info.get('business_date')} "
                f"prices={len(prices_map)} indicators={len(indicators_map)} chips={len(chips_map)} "
                f"sentiment={len(sentiment_map)} per_stock_ts={len(per_stock_ts_map)}"
            )

        roster_sidecar = None
        if r33_prep:
            # C28-02 C4: issuers the snapshot window dropped re-enter from the sealed capture.
            from services.training_stock_roster import capture_sidecar_rows
            try:
                sidecar_rows, roster_sidecar = capture_sidecar_rows(
                    prep_bucket, sequence_gcs_prefix=req.sequence_gcs_prefix, stock_rows=stock_rows,
                    run_date=run_date, query_fn=CORE_D1_CLIENT.query)
            except Exception as exc:
                retrain_lock.release(lock_key, expected_metadata={"run_id": run_id})
                _upsert_retrain_status(run_id, status="prep_failed",
                    summary={"reason": "roster_sidecar_rejected", "error": str(exc)},
                    downstream_notes="aborted_before_batch_prep")
                return None, {"status": "rejected", "error": _rejection(exc, run_id, "roster_sidecar_rejected"), "run_id": run_id}
            stock_rows = [*stock_rows, *sidecar_rows]
            stock_ids = [r["id"] for r in stock_rows]
            symbols = [r["symbol"] for r in stock_rows]
            id_to_sym = {r["id"]: r["symbol"] for r in stock_rows}
            sym_to_id = {r["symbol"]: r["id"] for r in stock_rows}

        price_capture = None
        institutional_capture = None
        market_cap_capture = None
        auxiliary_capture = None
        long_source_capture = None
        global_capture = None
        verified_market_history = None
        if req.prep_only:
            from services.training_price_capture import load_training_price_capture, load_training_institutional_capture, load_training_market_cap_capture
            from services.runtime_phase_metrics import measured_phase
            try:
                with measured_phase("prep_capture.price"):
                    prices_map, indicators_map, price_capture = load_training_price_capture(
                        prep_bucket, sequence_gcs_prefix=req.sequence_gcs_prefix, stock_rows=stock_rows,
                        prices_lookback=prices_lookback, run_date=run_date,
                        prior_prices=prices_map, prior_indicators=indicators_map, compact=True)
                with measured_phase("prep_capture.institutional"):
                    chips_map, institutional_capture = load_training_institutional_capture(
                        prep_bucket, price_capture=price_capture, run_date=run_date,
                        stock_rows=stock_rows, prices_map=prices_map, prior_chips=chips_map)
                with measured_phase("prep_capture.market_cap"):
                    per_stock_ts_map, market_cap_capture = load_training_market_cap_capture(
                        prep_bucket, price_capture=price_capture, stock_rows=stock_rows,
                        prices_map=prices_map, prior_ts=per_stock_ts_map, in_place=True)
                from services.training_auxiliary_capture import load_training_auxiliary_capture
                from services.daily_inference_composition import load_composition
                with measured_phase("prep_capture.auxiliary"):
                    composition = load_composition(prep_bucket,price_capture=price_capture,run_date=run_date) if req.inference_only else None
                    if r33_prep:
                        from services.training_auxiliary_capture import select_field_captures
                        aux_options = {"field_captures": select_field_captures(prep_bucket, price_capture=price_capture, run_date=run_date)}
                    else:
                        aux_options = {}
                    per_stock_ts_map, chips_map, auxiliary_capture = load_training_auxiliary_capture(
                        prep_bucket, price_capture=price_capture, stock_rows=stock_rows, prices_map=prices_map,
                        prior_ts=per_stock_ts_map, prior_chips=chips_map, run_date=run_date,inference_composition=composition,
                        in_place=True, **aux_options)
                from services.training_long_sources import bind_long_sources
                with measured_phase("prep_capture.long_sources"):
                    per_stock_ts_map, chips_map, long_source_capture = bind_long_sources(
                        prep_bucket, price_capture=price_capture, stock_rows=stock_rows, prices_map=prices_map,
                        prior_ts=per_stock_ts_map, prior_chips=chips_map, run_date=run_date,inference_composition=composition,
                        in_place=True, **({"historical_broker": True} if r33_prep else {}))
                from services.training_global_capture import read_market_history
                with measured_phase("prep_capture.global"):
                    verified_market_history, global_capture = read_market_history(prep_bucket,price_capture=price_capture,
                        us_component=dataset_snapshot_info["source_integrity"]["component_meta"]["us_market_signals"])
            except Exception as exc:
                retrain_lock.release(lock_key, expected_metadata={"run_id":run_id})
                _upsert_retrain_status(run_id, status="prep_failed",
                    summary={"reason":"root_price_capture_rejected", "error":str(exc)},
                    downstream_notes="aborted_before_batch_prep")
                return None, {"status":"rejected", "error":_rejection(exc, run_id, "root_price_capture_rejected"), "run_id":run_id}
            dataset_snapshot_info = {**(dataset_snapshot_info or {}), "price_capture":price_capture, "institutional_capture":institutional_capture, "market_cap_capture":market_cap_capture, "auxiliary_capture":auxiliary_capture, "long_source_capture":long_source_capture, "global_capture":global_capture}

        snapshot_components = set((dataset_snapshot_info or {}).get("components") or [])
        # One holiday cache for every chunk's trading-day sentiment buckets.
        from services.tw_trading_calendar import memoized_reader
        sentiment_holiday_reader = memoized_reader()
        for ci in range(0, len(stock_ids), D1_CHUNK):
            chunk_ids = stock_ids[ci:ci + D1_CHUNK]
            chunk_syms = [id_to_sym[sid] for sid in chunk_ids]
            if not dataset_snapshot_info:
                prices_map.update(_bulk_load_prices(chunk_ids, limit=prices_lookback, as_of_date=run_date))
                indicators_map.update(_bulk_load_indicators(chunk_ids, limit=prices_lookback, as_of_date=run_date))
                chips_map.update(_bulk_load_chips(chunk_syms, limit=prices_lookback, as_of_date=run_date, lookback_years=max(1, math.ceil(prices_lookback / 200))))
            if "sentiment" not in snapshot_components:
                sentiment_map.update(_bulk_load_sentiment(chunk_ids, limit=45, as_of_date=run_date,
                                                          read_holiday=sentiment_holiday_reader))
        source = "gcs_snapshot" if dataset_snapshot_info else "d1"
        if dataset_snapshot_info and "sentiment" not in snapshot_components:
            source += "+d1_sentiment"
        logger.info(
            f"[retrain/universal] Bulk load done: source={source} "
            f"prices={len(prices_map)} indicators={len(indicators_map)} chips={len(chips_map)}"
        )

        # ?? 3b. Bulk load per-stock time-series for Wave 3 features ????????????
        # revenue_yoy (monthly, per stock) + margin_data (daily, per stock)
        # monthly_revenue: all stocks ? all months
        rev_rows = []
        if "monthly_revenue" not in snapshot_components:
            rev_rows = MARKET_D1_CLIENT.query(
                "SELECT stock_id, date, revenue_yoy, revenue_mom, revenue FROM monthly_revenue "
                "ORDER BY stock_id, date ASC",
                timeout=120.0,
            )
            for r in (rev_rows or []):
                sid = r["stock_id"]
                ym = r["date"]  # Usually revenue period "YYYY-MM"; full publication date is also accepted.
                if sid not in per_stock_ts_map:
                    per_stock_ts_map[sid] = {}
                date_key = monthly_revenue_available_date(ym)
                if date_key not in per_stock_ts_map[sid]:
                    per_stock_ts_map[sid][date_key] = {}
                for field in ("revenue_yoy", "revenue_mom", "revenue"):
                    if r.get(field) is not None:
                        per_stock_ts_map[sid][date_key][field] = r[field]

        # margin_data: all stocks ? all dates (margin_balance, short_ratio)
        for ci in range(0, len(stock_ids), D1_CHUNK):
            chunk_ids = stock_ids[ci:ci + D1_CHUNK]
            placeholders = ",".join("?" * len(chunk_ids))
            if "margin_data" not in snapshot_components:
                margin_rows = MARKET_D1_CLIENT.query(
                    f"SELECT stock_id, date, margin_balance, short_ratio "
                    f"FROM margin_data WHERE stock_id IN ({placeholders}) "
                    f"ORDER BY stock_id, date ASC",
                    list(chunk_ids),
                    timeout=120.0,
                )
                for r in (margin_rows or []):
                    sid = r["stock_id"]
                    date_key = r["date"]
                    if sid not in per_stock_ts_map:
                        per_stock_ts_map[sid] = {}
                    if date_key not in per_stock_ts_map[sid]:
                        per_stock_ts_map[sid][date_key] = {}
                    if r.get("margin_balance") is not None:
                        per_stock_ts_map[sid][date_key]["margin_balance"] = r["margin_balance"]
                    if r.get("short_ratio") is not None:
                        per_stock_ts_map[sid][date_key]["short_ratio"] = r["short_ratio"]

            # shareholding: retail_pct (same chunk)
            if "shareholding" not in snapshot_components:
                sh_rows = MARKET_D1_CLIENT.query(
                    f"SELECT stock_id, date, retail_pct, created_at "
                    f"FROM shareholding WHERE stock_id IN ({placeholders}) "
                    f"ORDER BY stock_id, date ASC",
                    list(chunk_ids),
                    timeout=120.0,
                )
                for r in (sh_rows or []):
                    sid = r["stock_id"]
                    date_key = shareholding_available_date(r)
                    if date_key is None:
                        continue
                    if sid not in per_stock_ts_map:
                        per_stock_ts_map[sid] = {}
                    if date_key not in per_stock_ts_map[sid]:
                        per_stock_ts_map[sid][date_key] = {}
                    if r.get("retail_pct") is not None:
                        per_stock_ts_map[sid][date_key]["retail_pct"] = r["retail_pct"]

        logger.info(
            f"[retrain/universal] Per-stock TS: {len(per_stock_ts_map)} stocks with history, "
            f"{len(rev_rows or [])} revenue rows, margin+shareholding chunked"
        )
        from services.prep_compact_rows import CompactRowsMap, compact_mapping, materialize_prep_payload, rows_for_payload
        if isinstance(prices_map, CompactRowsMap):
            # OOM-1106 B: prices and indicators are already packed by the capture; pack the
            # last two per-stock sources too. Each batch is expanded only when it is sent.
            chips_map = compact_mapping(chips_map)
            per_stock_ts_map = compact_mapping(per_stock_ts_map)
            logger.info("[retrain/universal] packed prep rows bytes=%d",
                        sum(m.nbytes for m in (prices_map, indicators_map, chips_map, per_stock_ts_map)))

        # ?? 4. Sector encoding ??????????????????????????????????????????????????
        timesfm_l175_feature_release_requested = _timesfm_l175_feature_release_requested(req)
        if timesfm_l175_feature_release_requested:
            # TimesFM changes the governed tabular universe. TabM and GNN must be
            # trained in the same release run as the three tree models.
            req.artifact_lifecycle_targets = list(dict.fromkeys([
                *(req.artifact_lifecycle_targets or []),
                "TabM",
                "GNN",
            ]))
            req.artifact_lifecycle_contracts = {
                **(req.artifact_lifecycle_contracts or {}),
                "TabM": "formal137_plus_timesfm_l175_v1",
                "GNN": "formal137_plus_timesfm_l175_v1",
            }
        timesfm_l175_history_by_stock_id: dict[int, dict[str, dict[str, float]]] = {}
        timesfm_l175_history_summary: dict[str, int | str | bool] = {
            "requested": timesfm_l175_feature_release_requested,
            "candidate_type": req.candidate_type or "",
        }
        if timesfm_l175_feature_release_requested:
            timesfm_l175_history_by_stock_id, loaded_summary = _load_timesfm_l175_history(
                stock_ids=stock_ids,
                run_date=run_date,
            )
            timesfm_l175_history_summary.update(loaded_summary)
            logger.info(
                "[retrain/universal] TimesFM L2 feature-release history loaded: "
                f"stocks={loaded_summary.get('stocks_with_history')} rows={loaded_summary.get('rows_loaded')} "
                f"window={loaded_summary.get('start_date')}..{loaded_summary.get('end_date')}"
            )

        sector_enc = _build_sector_encoding()
        # Load per-symbol industry tag
        tag_rows = MARKET_D1_CLIENT.query(
            """
            SELECT symbol, tag
              FROM (
                SELECT symbol, tag,
                       ROW_NUMBER() OVER (
                         PARTITION BY symbol ORDER BY date(as_of_date) DESC, tag ASC
                       ) AS rn
                  FROM finlab_taxonomy_tags
                 WHERE tag_type='industry'
                   AND source='finlab.security_categories'
                   AND date(as_of_date)<=date(?)
              )
             WHERE rn=1
            """,
            [run_date],
        )
        sym_to_sector: dict[str, str] = {}
        for r in tag_rows:
            sym_to_sector[r["symbol"]] = r["tag"]

        # ?? 5. Build pooled payloads ????????????????????????????????????????????
        # ROSTER-PREP-60: the same minimum the prep and the screener read (schemas/, one owner).
        from services.price_history_contract import MIN_PRICE_ROWS
        per_stock_payloads = []
        skipped = []
        for row in stock_rows:
            sid, sym = row["id"], row["symbol"]
            px = prices_map.get(sid, [])
            if len(px) < MIN_PRICE_ROWS:
                skipped.append(f"{sym}(prices={len(px)}<{MIN_PRICE_ROWS})")
                continue
            sector_tag = sym_to_sector.get(sym, "")
            # market_env: lightweight per-stock (no history, no per_stock_ts)
            # shared data (history + per_stock_ts) passed at batch level to avoid 2500x deep copy
            me_lite = {
                "risk_score": market_env.risk_score,
                "risk_level": market_env.risk_level,
                "us_sox_return": market_env.us_sox_return,
                "us_vix": market_env.us_vix,
            }
            timesfm_l175_history = timesfm_l175_history_by_stock_id.get(sid, {})
            per_stock_payloads.append({
                "stock_id": sid,
                "symbol": sym,
                "market": row.get("market", "TW"),
                # R33 label venue is per date (C28-02 C3): rows before the current venue's
                # listing date carry no ranked market.
                **({"market_since": row["listed_date"]} if r33_prep and row.get("listed_date") else {}),
                "prices": rows_for_payload(prices_map, sid) if isinstance(prices_map, CompactRowsMap) else px,
                "_sector_px": px[-6:],  # the sector pass reads only the last six bars; removed there
                "indicators": rows_for_payload(indicators_map, sid),
                "chips": rows_for_payload(chips_map, sym),
                "sentiment_scores": sentiment_map.get(sid, []),
                "market_env": me_lite,
                "stock_meta": {
                    "sector_encoded": sector_enc.get(sector_tag, 0),
                    "market_cap_bucket": _estimate_cap_bucket(px),
                    "avg_volume_bucket": _volume_bucket(px),
                    "timesfm_l175_l2_feature_input_active": bool(timesfm_l175_history),
                    "timesfm_l175_history": timesfm_l175_history,
                },
            })

        if timesfm_l175_feature_release_requested:
            coverage_gate = _timesfm_l175_release_coverage(
                timesfm_l175_history_summary,
                eligible_stocks=len(per_stock_payloads),
            )
            timesfm_l175_history_summary["coverage_gate"] = coverage_gate
            if coverage_gate["status"] != "pass":
                retrain_lock.release(lock_key, expected_metadata={"run_id": run_id})
                _upsert_retrain_status(
                    run_id,
                    status="prep_failed",
                    summary={
                        "lock_key": lock_key,
                        "run_date": run_date,
                        "reason": "timesfm_l175_release_coverage_failed",
                        "timesfm_l175_feature_release": timesfm_l175_history_summary,
                    },
                    downstream_notes="aborted_before_batch_prep",
                )
                return None, {
                    "status": "rejected",
                    "error": "timesfm_l175_release_coverage_failed",
                    "run_id": run_id,
                    "lock_key": lock_key,
                    "timesfm_l175_feature_release": timesfm_l175_history_summary,
                }

        if len(per_stock_payloads) < 10:
            retrain_lock.release(lock_key, expected_metadata={"run_id": run_id})
            _upsert_retrain_status(
                run_id,
                status="prep_failed",
                summary={
                    "lock_key": lock_key,
                    "run_date": run_date,
                    "reason": "usable_stocks_below_threshold",
                    "usable_stocks": len(per_stock_payloads),
                    "stocks_skipped": len(skipped),
                },
                downstream_notes="aborted_before_batch_prep",
            )
            return None, {"error": f"Usable stocks < 10 ({len(per_stock_payloads)})", "skipped": skipped}

        # ?? 5b. Cross-sectional features: sector peer returns ????????????????????
        # MI-LSTM ?嚗?蝞??Ｘ平撟喳??梢嚗釣??stock_meta
        sector_returns: dict[str, list[tuple[float, float]]] = {}  # tag ??[(return_1d, return_5d), ...]
        for p in per_stock_payloads:
            px = p.pop("_sector_px")
            if len(px) < 6:
                continue
            close_last = float(px[-1].get("close", 0))
            close_1d = float(px[-2].get("close", 0)) if len(px) >= 2 else close_last
            close_5d = float(px[-6].get("close", 0)) if len(px) >= 6 else close_last
            r1d = (close_last - close_1d) / close_1d if close_1d > 0 else 0
            r5d = (close_last - close_5d) / close_5d if close_5d > 0 else 0
            sym = p["symbol"]
            tag = sym_to_sector.get(sym, "")
            if tag:
                sector_returns.setdefault(tag, []).append((r1d, r5d))
            # ?怠???梢靘?stock_vs_sector 閮?
            p["_r5d"] = r5d

        # 蝞?sector 撟喳?
        sector_avg: dict[str, tuple[float, float]] = {}
        for tag, returns in sector_returns.items():
            avg_1d = sum(r[0] for r in returns) / len(returns)
            avg_5d = sum(r[1] for r in returns) / len(returns)
            sector_avg[tag] = (avg_1d, avg_5d)

        # 瘜典 stock_meta
        for p in per_stock_payloads:
            tag = sym_to_sector.get(p["symbol"], "")
            avg = sector_avg.get(tag, (0.0, 0.0))
            p["stock_meta"]["sector_peer_return_1d"] = round(avg[0], 6)
            p["stock_meta"]["sector_peer_return_5d"] = round(avg[1], 6)
            p["stock_meta"]["stock_vs_sector"] = round(p.pop("_r5d", 0) - avg[1], 6)

        logger.info(
            f"[retrain/universal] {len(per_stock_payloads)} payloads built, "
            f"{len(skipped)} skipped, {len(sector_avg)} sectors. Starting batch prep..."
        )

        # ?? 6. Batch prep ?????Modal prep_universal_batch ????????????????????
        batches, prep_concurrency = _universal_prep_batches(per_stock_payloads, prices_lookback)
        batch_count = len(batches)
        # P0-3: guard log ??batch_count < 2 is unexpected for full-market retrain (should be 4-5)
        if batch_count < 2:
            logger.warning(
                f"[retrain/universal] ?? batch_count={batch_count} unexpectedly low "
                f"(payloads={len(per_stock_payloads)}, skipped={len(skipped)}, limit={req.limit}). "
                f"Verify D1 prices availability."
            )

        # Shared data: pass once per batch, not per stock (saves ~2.5GB memory)
        shared_history = verified_market_history if verified_market_history is not None else asdict(market_env).get("history", {})
        # per_stock_ts: convert int keys to str for JSON serialization
        if isinstance(per_stock_ts_map, CompactRowsMap):
            ps_ts_str = {str(k): per_stock_ts_map.packed(k) for k in per_stock_ts_map}
        else:
            ps_ts_str = {str(k): v for k, v in per_stock_ts_map.items()} if per_stock_ts_map else {}

        source_bindings={"price_capture":price_capture,"institutional_capture":institutional_capture,
            "market_cap_capture":market_cap_capture,"auxiliary_capture":auxiliary_capture,
            "long_source_capture":long_source_capture,"global_capture":global_capture}
        if r33_prep:
            # The receipt names the availability lags its features were built under (C28-02 C2).
            source_bindings["pit_contract_version"]=PIT_CONTRACT_VERSION
            from services.pit_certification import contract_content_sha256, load_contract
            source_bindings["pit_contract_sha256"]=contract_content_sha256(load_contract())
            source_bindings["roster_sidecar"]=roster_sidecar
        return {
            'barrier_params': barrier_params,
            'training_policy': training_policy,
            'release_training_contract': release_training_contract,
            'active_features': active_features,
            'dataset_snapshot_info': dataset_snapshot_info,
            'timesfm_l175_history_summary': timesfm_l175_history_summary,
            'per_stock_payloads': per_stock_payloads,
            'skipped': skipped,
            'batches': batches,
            'prep_concurrency': prep_concurrency,
            'batch_count': batch_count,
            'shared_history': shared_history,
            'ps_ts_str': ps_ts_str,
            'source_bindings': source_bindings,
            'materialize_prep_payload': materialize_prep_payload,
        }, None

    _prep_state, _early_prep_resp = await asyncio.to_thread(_load_and_build_universal_batches_sync)
    if _early_prep_resp is not None:
        return _early_prep_resp
    barrier_params = _prep_state['barrier_params']
    training_policy = _prep_state['training_policy']
    release_training_contract = _prep_state['release_training_contract']
    active_features = _prep_state['active_features']
    dataset_snapshot_info = _prep_state['dataset_snapshot_info']
    timesfm_l175_history_summary = _prep_state['timesfm_l175_history_summary']
    per_stock_payloads = _prep_state['per_stock_payloads']
    skipped = _prep_state['skipped']
    batches = _prep_state['batches']
    prep_concurrency = _prep_state['prep_concurrency']
    batch_count = _prep_state['batch_count']
    shared_history = _prep_state['shared_history']
    ps_ts_str = _prep_state['ps_ts_str']
    source_bindings = _prep_state['source_bindings']
    materialize_prep_payload = _prep_state['materialize_prep_payload']
    prep_results: list[dict] = []

    prep_semaphore = asyncio.Semaphore(prep_concurrency)

    async def _run_prep_batch(idx: int, batch_payloads: list[dict]) -> dict:
        async with prep_semaphore:
            # Only include per_stock_ts for stocks in this batch.
            batch_stock_ids = {str(p["stock_id"]) for p in batch_payloads}
            batch_ps_ts = {k: v for k, v in ps_ts_str.items() if k in batch_stock_ids}
            logger.info(
                f"[retrain/universal] Prep batch {idx}/{batch_count} "
                f"({len(batch_payloads)} stocks, {len(batch_ps_ts)} with per_stock_ts, "
                f"concurrency={prep_concurrency})"
            )
            prep_payload = {
                "payloads": batch_payloads,
                "barrier_params": barrier_params,
                "batch_index": idx,
                "shared_market_history": shared_history,
                "per_stock_ts_map": batch_ps_ts,
                "gcs_prefix": prep_output_gcs_prefix if req.prep_only else "universal",
                "retain_unlabeled_features": req.prep_only,
                "feature_semantic_version": semantic_for_profile(req.model_profile_schema_version),
            }
            if r33_prep:
                prep_payload["feature_warmup_rows"] = R33_FEATURE_WARMUP_SESSIONS
                prep_payload["pit_contract_version"] = PIT_CONTRACT_VERSION
                prep_payload["pit_contract_sha256"] = source_bindings["pit_contract_sha256"]
            if active_features:
                prep_payload["active_features"] = active_features
            if pit_variants:
                prep_payload["pit_variants"] = pit_variants
            result = await prep_universal_batch(materialize_prep_payload(prep_payload))
            if not isinstance(result, dict):
                return {"batch_index": idx, "error": f"invalid prep result type: {type(result).__name__}"}
            result.setdefault("batch_index", idx)
            return result

    async def _run_prep_batch_resilient(idx: int, batch_payloads: list[dict]) -> dict:
        return await _run_prep_batch_with_retry(
            lambda: _run_prep_batch(idx, batch_payloads),
            batch_index=idx,
        )

    from services.pipeline_input_events import current_context, defer_prep
    if req.prep_only and current_context():
        event_payloads = []
        for idx, batch_payloads in enumerate(batches):
            stock_ids = {str(item['stock_id']) for item in batch_payloads}
            payload = {'payloads': batch_payloads, 'barrier_params': barrier_params,
                       'batch_index': idx, 'shared_market_history': shared_history,
                       'per_stock_ts_map': {key: value for key, value in ps_ts_str.items() if key in stock_ids},
                       'gcs_prefix': prep_output_gcs_prefix, 'retain_unlabeled_features': True,
                       'feature_semantic_version': semantic_for_profile(req.model_profile_schema_version)}
            if r33_prep:
                payload['feature_warmup_rows'] = R33_FEATURE_WARMUP_SESSIONS
                payload['pit_contract_version'] = PIT_CONTRACT_VERSION
                payload['pit_contract_sha256'] = source_bindings['pit_contract_sha256']
            if active_features:
                payload['active_features'] = active_features
            if pit_variants:
                payload['pit_variants'] = pit_variants
            event_payloads.append(payload)
        # PERF-D6: GCS uploads and per-batch Modal spawn are blocking; keep them off the event loop.
        await asyncio.to_thread(defer_prep, payloads=event_payloads, lock_key=lock_key, lock_run_id=run_id, pit_variants=pit_variants,
                   receipt_template={**source_bindings, 'schema_version': ACTIVE8_PREP_RECEIPT_SCHEMA_VERSION,
                     'run_id': run_id, 'business_date': run_date, 'output_gcs_prefix': prep_output_gcs_prefix,
                     'price_lookback_sessions': training_policy.price_lookback_sessions,
                     'feature_semantic_version': semantic_for_profile(req.model_profile_schema_version),
                     'feature_imputation_semantic': ACTIVE8_FEATURE_IMPUTATION_SEMANTIC_VERSION,
                     'producer_source_sha': _runtime_source_sha()})

    prep_task_results = await asyncio.gather(
        *(
            _run_prep_batch_resilient(idx, batch_payloads)
            for idx, batch_payloads in enumerate(batches)
        ),
        return_exceptions=True,
    )
    for idx, result in enumerate(prep_task_results):
        if isinstance(result, Exception):
            result = {"batch_index": idx, "error": str(result)}
        prep_results.append(result)
        if result.get("error"):
            logger.warning(f"[retrain/universal] Batch {idx} error: {result['error']}")

    total_rows = sum(r.get("rows", 0) for r in prep_results)
    logger.info(
        f"[retrain/universal] Prep done: {batch_count} batches, "
        f"concurrency={prep_concurrency}, {total_rows} total rows"
    )
    def _record_prep_complete_sync():
        _upsert_retrain_status(
            run_id,
            status="prep_complete",
            summary={
                "lock_key": lock_key,
                "run_date": run_date,
                    "batch_count": batch_count,
                "prep_concurrency": prep_concurrency,
                "dataset_snapshot": dataset_snapshot_info,
                "timesfm_l175_feature_release": timesfm_l175_history_summary,
                "total_prep_rows": total_rows,
                "stocks_sent": len(per_stock_payloads),
                "stocks_skipped": len(skipped),
            },
            downstream_notes="await_orchestrator_dispatch",
        )

        if total_rows < 10000:
            # Abort before orchestrator spawn ??release lock so next retry can run.
            logger.warning(f"[retrain/universal] Aborting: total_rows={total_rows} < 10000; releasing lock")
            retrain_lock.release(lock_key, expected_metadata={"run_id": run_id})
            _upsert_retrain_status(
                run_id,
                status="prep_failed",
                summary={
                    "lock_key": lock_key,
                    "run_date": run_date,
                    "batch_count": batch_count,
                    "prep_concurrency": prep_concurrency,
                    "dataset_snapshot": dataset_snapshot_info,
                    "timesfm_l175_feature_release": timesfm_l175_history_summary,
                    "total_prep_rows": total_rows,
                },
                downstream_notes="aborted_before_orchestrator",
            )
            return {
                "error": f"Total prep rows {total_rows} < 10000, aborting train",
                "prep_results": prep_results,
                "run_id": run_id,
                "lock_key": lock_key,
            }
        return None

    _abort_resp = await asyncio.to_thread(_record_prep_complete_sync)
    if _abort_resp is not None:
        return _abort_resp


    # ?? 7. Flow B: Modal orchestrator (selection ??train ??SHAP) ??????????????
    # Cloud Run 閫貊銝甈?Modal retrain_orchestrator嚗??Ｗ??Modal ?批???
    if req.prep_only:
        def _seal_prep_only_sync():
            from google.cloud import storage as _prep_storage

            prep_bucket = _prep_storage.Client().bucket(
                os.environ.get("GCS_BUCKET_NAME", "stockvision-models")
            )
            feature_names_path = f"{prep_output_gcs_prefix}/prep/feature_names.json"
            expected_paths = [
                f"{prep_output_gcs_prefix}/prep/batch_{idx}.npz"
                for idx in range(batch_count)
            ]
            missing_paths = [
                path for path in [feature_names_path, *expected_paths]
                if not prep_bucket.blob(path).exists()
            ]
            if missing_paths:
                retrain_lock.release(lock_key, expected_metadata={"run_id": run_id})
                return {
                    "status": "rejected",
                    "error": "prep_only_output_inventory_incomplete",
                    "missing_paths": missing_paths,
                    "run_id": run_id,
                }
            from services.pit_certification import prep_batches_not_under_contract
            unapplied = prep_batches_not_under_contract(prep_results, source_bindings)
            if unapplied:
                retrain_lock.release(lock_key, expected_metadata={"run_id": run_id})
                return {
                    "status": "rejected",
                    "error": "prep_pit_contract_not_applied",
                    "batch_indexes": unapplied,
                    "run_id": run_id,
                }
            prep_checksums = {
                path: hashlib.sha256(prep_bucket.blob(path).download_as_bytes()).hexdigest()
                for path in [feature_names_path, *expected_paths]
            }
            receipt = {
                "schema_version": ACTIVE8_PREP_RECEIPT_SCHEMA_VERSION,
                "status": "ready",
                "created_at": datetime.now(timezone.utc).isoformat(),
                "run_id": run_id,
                "business_date": run_date,
                "output_gcs_prefix": prep_output_gcs_prefix,
                "price_lookback_sessions": training_policy.price_lookback_sessions,
                "batch_count": batch_count,
                "batch_rows": [int(row.get("rows") or 0) for row in prep_results],
                "output_rows": total_rows,
                "output_checksums": prep_checksums,
                **source_bindings,
                "feature_names_path": feature_names_path,
                "feature_semantic_version": semantic_for_profile(req.model_profile_schema_version),
                "feature_imputation_semantic": ACTIVE8_FEATURE_IMPUTATION_SEMANTIC_VERSION,
                "producer_source_sha": _runtime_source_sha(),
                "training_dispatched": False,
            }
            unsigned = json.dumps(receipt, sort_keys=True).encode("utf-8")
            receipt["receipt_checksum"] = hashlib.sha256(unsigned).hexdigest()
            receipt_path = f"{prep_output_gcs_prefix}/prep/immutable_receipt.json"
            prep_bucket.blob(receipt_path).upload_from_string(
                json.dumps(receipt, sort_keys=True, indent=2),
                content_type="application/json",
            )
            if pit_variants:
                from services.pit_daily_sources import seal_variants
                try:
                    seal_variants(prep_bucket, legacy_receipt=receipt, results=prep_results, specs=pit_variants)
                except Exception:  # noqa: BLE001 - an unsealed variant only fails that version closed.
                    logger.exception("[retrain/universal] PIT variant seal failed; legacy prep unaffected")
            retrain_lock.release(lock_key, expected_metadata={"run_id": run_id})
            _upsert_retrain_status(
                run_id,
                status="completed",
                summary=receipt,
                downstream_notes="prep_only_complete_no_training_dispatched",
            )
            return {**receipt, "receipt_path": receipt_path}
        return await asyncio.to_thread(_seal_prep_only_sync)
    from services.modal_client import retrain_orchestrator
    followup_webhook_url = _build_followup_webhook_url(request)
    sequence_required = (
        any(group in {"dlinear", "patchtst"} for group in (req.train_model_groups or []))
        or any(target in {"PatchTST", "iTransformer"} for target in (req.artifact_lifecycle_targets or []))
    )
    sequence_gcs_prefix = (req.sequence_gcs_prefix or "").strip().rstrip("/")
    if not sequence_gcs_prefix and sequence_required and long_history_sequence_enabled():
        sequence_gcs_prefix = long_history_sequence_prefix()
    sequence_batch_count = req.sequence_batch_count
    if sequence_gcs_prefix and not sequence_batch_count:
        sequence_batch_count = await asyncio.to_thread(_infer_sequence_batch_count, sequence_gcs_prefix, batch_count)
    sequence_contract: dict[str, object] = {}
    if sequence_gcs_prefix:
        sequence_contract["sequence_gcs_prefix"] = sequence_gcs_prefix
        sequence_contract["sequence_batch_count"] = int(sequence_batch_count or batch_count)
    for key in ("sequence_seq_len", "dlinear_seq_len", "patchtst_seq_len", "itransformer_seq_len"):
        value = getattr(req, key, None)
        if value:
            sequence_contract[key] = int(value)
    logger.info(f"[retrain/universal] Flow B: spawning Modal orchestrator "
                f"(batches={batch_count}, candidate_type={req.candidate_type}, sequence={sequence_contract or None}, "
                f"followup={followup_webhook_url})")
    try:
        orchestrator_result = await retrain_orchestrator(
            payload={
                "batch_count": batch_count,
                        "candidate_type": req.candidate_type,
                "force_monthly": req.force_monthly,
                "drift_target_models": req.drift_target_models,
                "drift_target_families": req.drift_target_families,
                "train_model_groups": req.train_model_groups,
                "artifact_lifecycle_targets": req.artifact_lifecycle_targets,
                "artifact_lifecycle_contracts": req.artifact_lifecycle_contracts,
                "artifact_lifecycle_only": req.artifact_lifecycle_only,
                "register_challengers": req.register_challengers,
                "promotion_eligible_models": req.promotion_eligible_models,
                "oof_promotion_evidence": req.oof_promotion_evidence,
                "release_training_contract": release_training_contract,
                "label_horizon_days": 5,
                "training_policy": training_policy.to_dict(),
                "dataset_snapshot": dataset_snapshot_info,
                "timesfm_l175_feature_release": timesfm_l175_history_summary,
                "followup_webhook_url": followup_webhook_url,
                "gcs_prefix": "universal",
                "run_id": run_id,
                "lock_key": lock_key,
                "run_date": run_date,
                **sequence_contract,
            },
            fire_and_forget=True,  # Cloud Run 銝? Modal 摰?嚗??3600s timeout
        )
    except Exception as orch_err:
        def _release_orch_failure_sync():
            # Orchestrator dispatch failed ??release lock so the next cron retry
            # is not blocked by our aborted attempt (matches pre-GCS behavior).
            logger.error(f"[retrain/universal] orchestrator dispatch failed: {orch_err}; releasing lock")
            retrain_lock.release(lock_key, expected_metadata={"run_id": run_id})
            _upsert_retrain_status(
                run_id,
                status="dispatch_failed",
                summary={
                    "lock_key": lock_key,
                    "run_date": run_date,
                    "batch_count": batch_count,
                    "prep_concurrency": prep_concurrency,
                    "dataset_snapshot": dataset_snapshot_info,
                    "timesfm_l175_feature_release": timesfm_l175_history_summary,
                    "total_prep_rows": total_rows,
                    "error": str(orch_err),
                },
                downstream_notes="orchestrator_dispatch_error",
            )
        await asyncio.to_thread(_release_orch_failure_sync)
        raise

    # ?? Lock stays held until the Modal followup releases it. The long TTL is
    # only a safety net if the callback is lost or the orchestrator crashes.
    logger.info(f"[retrain/universal] Lock held: {lock_key} (orchestrator dispatched)")
    await asyncio.to_thread(
        _upsert_retrain_status,
            run_id,
            status="orchestrator_dispatched",
            summary={
                "lock_key": lock_key,
                "run_date": run_date,
                    "batch_count": batch_count,
                "release_training_contract_checksum": (release_training_contract or {}).get("contract_checksum"),
                "prep_concurrency": prep_concurrency,
                "sequence_contract": sequence_contract or None,
                "dataset_snapshot": dataset_snapshot_info,
                "timesfm_l175_feature_release": timesfm_l175_history_summary,
                "total_prep_rows": total_rows,
                "followup_webhook_url": followup_webhook_url,
                "stocks_sent": len(per_stock_payloads),
                "stocks_skipped": len(skipped),
                "orchestrator_result": orchestrator_result,
            },
            downstream_notes="await_modal_followup",
    )

    elapsed = round(time.time() - t0, 2)
    logger.info(f"[retrain/universal] Done in {elapsed}s")

    return {
        "trigger_elapsed_s": elapsed,
        "stocks_sent": len(per_stock_payloads),
        "stocks_skipped": len(skipped),
        "skipped_sample": skipped[:20],
        "batch_count": batch_count,
        "prep_concurrency": prep_concurrency,
        "sequence_contract": sequence_contract or None,
        "dataset_snapshot": dataset_snapshot_info,
        "timesfm_l175_feature_release": timesfm_l175_history_summary,
        "total_prep_rows": total_rows,
        "prep_results": prep_results,
        "orchestrator_result": orchestrator_result,
        "run_id": run_id,
        "lock_key": lock_key,
        "followup_webhook_url": followup_webhook_url,
    }


# ---------------------------------------------------------------------------
# PG-native SQL constants & builders (Card #955 Batch `955-b4`, Phase 1 —
# additive only; NOT wired into live execution).
# ---------------------------------------------------------------------------

TRAINING_STOCK_ROWS_PG_SQL = (
    "SELECT id, symbol, COALESCE(listing_market, market) AS market "
    "FROM core.stocks "
    "WHERE COALESCE(listing_market, market) IN ('TW', 'TWO', 'TWSE', 'OTC') "
    "ORDER BY id ASC"
)

TRAINING_STOCK_ROWS_LIMIT_PG_SQL = (
    "SELECT id, symbol, COALESCE(listing_market, market) AS market "
    "FROM core.stocks "
    "WHERE COALESCE(listing_market, market) IN ('TW', 'TWO', 'TWSE', 'OTC') "
    "ORDER BY id ASC LIMIT $1"
)


def build_timesfm_l175_history_pg_sql(stock_count: int) -> str:
    """PG-native TimesFM L1.75 history read.

    Uses `ILIKE` to match SQLite's ASCII case-insensitive `LIKE` and adds
    deterministic tie-breaker `id ASC` matching `idx_pred_stock` scan order.
    """
    if stock_count <= 0:
        raise ValueError("stock_count must be positive")
    placeholders = ",".join(f"${i}" for i in range(1, stock_count + 1))
    start_p = stock_count + 1
    end_p = stock_count + 2
    return (
        "SELECT stock_id, prediction_date, forecast_data "
        "FROM learning.predictions "
        f"WHERE model_name = 'ensemble' AND stock_id IN ({placeholders}) "
        f"AND prediction_date BETWEEN ${start_p} AND ${end_p} "
        "AND forecast_data ILIKE '%\"timesfm_sidecar\"%' "
        "ORDER BY stock_id ASC, prediction_date ASC, id ASC"
    )


UPSERT_RETRAIN_STATUS_PG_SQL = (
    "INSERT INTO ops.webhook_log "
    "(idempotency_key, received_at, source, action, payload_summary, status, downstream_notes) "
    "VALUES ($1, $2, $3, $4, $5, $6, $7) "
    "ON CONFLICT (idempotency_key) DO UPDATE SET "
    "received_at = EXCLUDED.received_at, "
    "source = EXCLUDED.source, "
    "action = EXCLUDED.action, "
    "payload_summary = EXCLUDED.payload_summary, "
    "status = EXCLUDED.status, "
    "downstream_notes = EXCLUDED.downstream_notes"
)

SECTOR_ENCODING_TAGS_PG_SQL = (
    "SELECT DISTINCT tag FROM market.finlab_taxonomy_tags "
    "WHERE tag_type = 'industry' AND source = 'finlab.security_categories' "
    "ORDER BY tag ASC"
)

MONTHLY_REVENUE_ALL_PG_SQL = (
    "SELECT stock_id, date, revenue_yoy, revenue_mom, revenue "
    "FROM market.monthly_revenue "
    "ORDER BY stock_id ASC, date ASC"
)


def build_margin_data_by_stocks_pg_sql(stock_count: int) -> str:
    if stock_count <= 0:
        raise ValueError("stock_count must be positive")
    placeholders = ",".join(f"${i}" for i in range(1, stock_count + 1))
    return (
        "SELECT stock_id, date, margin_balance, short_ratio "
        f"FROM market.margin_data WHERE stock_id IN ({placeholders}) "
        "ORDER BY stock_id ASC, date ASC"
    )


def build_shareholding_by_stocks_pg_sql(stock_count: int) -> str:
    if stock_count <= 0:
        raise ValueError("stock_count must be positive")
    placeholders = ",".join(f"${i}" for i in range(1, stock_count + 1))
    return (
        "SELECT stock_id, date, retail_pct, created_at "
        f"FROM market.shareholding WHERE stock_id IN ({placeholders}) "
        "ORDER BY stock_id ASC, date ASC"
    )


INDUSTRY_TAXONOMY_ASOF_PG_SQL = (
    "SELECT symbol, tag FROM ("
    "SELECT symbol, tag, "
    "ROW_NUMBER() OVER ("
    "PARTITION BY symbol "
    "ORDER BY sv_compat.sqlite_date(as_of_date) DESC NULLS LAST, tag ASC"
    ") AS rn "
    "FROM market.finlab_taxonomy_tags "
    "WHERE tag_type = 'industry' "
    "AND source = 'finlab.security_categories' "
    "AND sv_compat.sqlite_date(as_of_date) <= sv_compat.sqlite_date($1)"
    ") AS ranked "
    "WHERE rn = 1 "
    "ORDER BY symbol ASC, tag ASC"
)
