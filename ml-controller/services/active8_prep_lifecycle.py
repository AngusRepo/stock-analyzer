"""Durable point-in-time feature/sequence prep owner for Active-8 OOF."""

from __future__ import annotations
from .formal_feature_contract import PROFILES131, FEATURE131_SEMANTIC, R33_PROFILE, semantic_for_profile

import hashlib
import json
import logging
import os
import re
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
from services.dataset_snapshots import latest_dataset_snapshot


SEQUENCE_PREFIX = "universal/sequence_long/runs/"
SEQUENCE_MANIFEST_READ_WORKERS = 8
# Long-history training captures (FinLab finlab-v4-3y-*/-5y-* runs, e.g. the K15 R33 sequence) can share date_max
# with the daily run and seal later. Only the R33 selector may take them; daily consumers must not (KD-23).
# Relies on the Worker naming finlab-v4-{daily|<years>y}-YYYYMMDD-<ms> with years in {3,5}; a manual recovery of a
# daily tail must run in daily mode, or the daily consumers wait on immutable_sequence_behind_compute_snapshot.
TRAINING_SEQUENCE_RUN = re.compile(r"-(?:3y|5y)-")
FEATURE_PREP_PREFIX = "universal/oof_forward_prep_v2"
ADJUSTED_PREP_PREFIX = "universal/canonical_adjusted_v6"
ADJUSTED_PREP_SCHEMA = "active8-canonical-adjusted-prep-v3"
FEATURE_SEMANTIC_VERSION = "formal137-pit-asof-source-quality-v3"
FEATURE_IMPUTATION_SEMANTIC_VERSION = "prior_252_row_median_then_zero_v2"
ACTIVE8_COMPUTE_SNAPSHOT_LOOKBACK_DAYS = 504
logger = logging.getLogger(__name__)


class Active8PrepDependencyPending(RuntimeError):
    """Raised when a legal upstream immutable artifact is not ready yet."""

    def __init__(self, reason: str, evidence: dict[str, Any] | None = None):
        super().__init__(reason)
        self.reason = reason
        self.evidence = evidence or {}


def _runtime_source_sha() -> str:
    source_sha = str(os.environ.get("STOCKVISION_SOURCE_SHA") or "").strip().lower()
    if len(source_sha) != 40 or any(char not in "0123456789abcdef" for char in source_sha):
        raise RuntimeError("stockvision_source_sha_missing_or_invalid")
    return source_sha

def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _normalize_sha256(value: Any) -> str:
    digest = str(value or "").strip().lower()
    if digest.startswith("sha256:"):
        digest = digest.removeprefix("sha256:")
    if len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
        return ""
    return digest


def _manifest_checksum(manifest: dict[str, Any]) -> str:
    unsigned = {key: value for key, value in manifest.items() if key != "manifest_checksum"}
    return _sha256(json.dumps(unsigned, sort_keys=True, separators=(",", ":")).encode("utf-8"))


def _read_sequence_manifests(
    bucket: Any,
    *,
    skip_training: bool,
) -> tuple[list[tuple[str, dict[str, Any] | None]], int]:
    targets: list[tuple[str, Any]] = []
    training = 0
    for blob in bucket.list_blobs(prefix=SEQUENCE_PREFIX):
        path = str(blob.name)
        if not path.endswith("/prep/sequence_manifest.json"):
            continue
        if skip_training and TRAINING_SEQUENCE_RUN.search(path.removeprefix(SEQUENCE_PREFIX).split("/", 1)[0]):
            training += 1
            continue
        targets.append((path, blob))
    if not targets:
        return [], training

    def _read_one(item: tuple[str, Any]) -> tuple[str, dict[str, Any] | None]:
        path, blob = item
        try:
            manifest = json.loads(blob.download_as_text().lstrip("\ufeff"))
            return path, manifest if isinstance(manifest, dict) else None
        except Exception:  # noqa: BLE001 - corrupt candidates are ignored, never selected.
            return path, None

    max_workers = max(1, min(SEQUENCE_MANIFEST_READ_WORKERS, len(targets)))
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        rows = list(pool.map(_read_one, targets))
    return rows, training


def _latest_immutable_sequence(bucket: Any, cutoff: str) -> tuple[str, dict[str, Any]]:
    # Explicit dated sources can live outside the legacy daily-export namespace.
    # A registered source must verify; never silently fall back to another vintage.
    registered = json.loads(Path(__file__).with_name("active8_sequence_sources.json").read_text())
    if cutoff in registered:
        return _registered_sequence(bucket, cutoff, registered[cutoff])
    candidates: list[tuple[str, str, dict[str, Any]]] = []
    started = time.monotonic()
    rows, training = _read_sequence_manifests(bucket, skip_training=True)
    scanned = len(rows)
    for path, manifest in rows:
        if manifest is None:
            continue
        try:
            prefix = path.removesuffix("/prep/sequence_manifest.json")
            date_max = str((manifest.get("summary") or {}).get("date_max") or "")[:10]
            if (
                manifest.get("status") != "ready"
                or manifest.get("contract") != "sequence_records_v3"
                or str(manifest.get("output_gcs_prefix") or "").rstrip("/") != prefix
                or manifest.get("manifest_checksum") != _manifest_checksum(manifest)
                or not date_max
                or date_max > cutoff
            ):
                continue
            checksums = manifest.get("output_checksums") or {}
            batch_count = int(manifest.get("batch_count") or 0)
            expected = [f"{prefix}/prep/batch_{index}.npz" for index in range(batch_count)]
            if batch_count < 1 or any(item not in checksums for item in expected):
                continue
            candidates.append((date_max, str(manifest.get("created_at") or ""), manifest))
        except Exception:  # noqa: BLE001 - corrupt candidates are ignored, never selected.
            continue
    logger.info(
        "[active8_prep] sequence manifests scanned=%d skipped_training=%d candidates=%d workers=%d seconds=%.1f",
        scanned, training, len(candidates), SEQUENCE_MANIFEST_READ_WORKERS, time.monotonic() - started,
    )
    # The old selector downloaded every historical batch before choosing the
    # latest valid seal. Rank the already-verified manifests first, then verify
    # every byte of the candidate we will actually use. Corrupt/missing newest
    # data still falls back through exactly the same ordered candidate set.
    for _, _, manifest in sorted(candidates, key=lambda item: (item[0], item[1]), reverse=True):
        prefix = str(manifest["output_gcs_prefix"]).rstrip("/")
        checksums = manifest["output_checksums"]
        try:
            if all(
                _sha256(bucket.blob(f"{prefix}/prep/batch_{index}.npz").download_as_bytes())
                == checksums[f"{prefix}/prep/batch_{index}.npz"]
                for index in range(int(manifest["batch_count"]))
            ):
                return prefix, manifest
        except Exception:  # Same invalid-artifact fallback as the previous selector.
            continue
    raise Active8PrepDependencyPending(
        "immutable_sequence_v3_missing",
        {"prefix": SEQUENCE_PREFIX, "cutoff": cutoff},
    )


def _registered_sequence(bucket: Any, cutoff: str, source: dict) -> tuple[str, dict]:
    prefix = source["prefix"]
    raw = bucket.blob(f"{prefix}/prep/sequence_manifest.json").download_as_bytes()
    if _sha256(raw) != source["manifest_sha256"]:
        raise ValueError("registered_sequence_manifest_checksum")
    manifest = json.loads(raw)
    if (manifest.get("status") != "ready" or manifest.get("contract") != "sequence_records_v3"
            or manifest.get("output_gcs_prefix") != prefix
            or manifest.get("manifest_checksum") != _manifest_checksum(manifest)
            or manifest.get("summary", {}).get("date_max") != cutoff):
        raise ValueError("registered_sequence_identity_or_date")
    daily = [r for r in manifest.get("lane_reports", []) if r.get("lane") == "daily_price"]
    capture = daily[0].get("source_uri", {}) if len(daily) == 1 else {}
    if (capture.get("capture_id") != source["capture_id"]
            or not isinstance(capture.get("close"), str)
            or not capture["close"].startswith(f"gs://{bucket.name}/")):
        raise ValueError("registered_sequence_single_capture")
    count = manifest.get("batch_count")
    if type(count) is not int or count < 1:
        raise ValueError("registered_sequence_batches_missing")
    for index in range(count):
        path = f"{prefix}/prep/batch_{index}.npz"
        expected = manifest.get("output_checksums", {}).get(path)
        if not expected or _sha256(bucket.blob(path).download_as_bytes()) != expected:
            raise ValueError("registered_sequence_batch_checksum")
    return prefix, manifest


def _r33_minimum_runnable_price_sessions() -> int:
    """Floor below which the R33 prep/OOF lifecycle cannot run at all (receipt evidence only).

    Warmup rows are sliced off after features; the OOF lifecycle refuses fewer than
    OOF_TRAIN_SESSIONS + test_sessions * min_folds mature dates; a signal date is
    mature only after its LABEL_HORIZON_SESSIONS outcome session.
    """
    from routers.walk_forward import OOF_TRAIN_SESSIONS, _oof_test_sessions, _oof_training_min_folds
    from services.active8_oof_release_validation import LABEL_HORIZON_SESSIONS
    from services.training_policy import R33_FEATURE_WARMUP_SESSIONS
    return (R33_FEATURE_WARMUP_SESSIONS + OOF_TRAIN_SESSIONS
            + _oof_test_sessions(R33_PROFILE) * _oof_training_min_folds(R33_PROFILE) + LABEL_HORIZON_SESSIONS)


def _r33_required_price_sessions(trading_config: dict[str, Any] | None = None) -> int:
    """Wei 10/25 + board#214: the full window the R33 prep consumes (fixed lookback + warmup)."""
    from services.training_policy import (
        R33_FEATURE_WARMUP_SESSIONS,
        load_trading_config_for_lookback,
        resolve_training_lookback,
    )
    cfg = load_trading_config_for_lookback() if trading_config is None else trading_config
    lookback = resolve_training_lookback(cfg, R33_PROFILE)
    return lookback.sessions + R33_FEATURE_WARMUP_SESSIONS


def _sequence_price_vintage(prefix: str, manifest: dict[str, Any], source: str) -> dict[str, Any]:
    daily = [r for r in manifest.get("lane_reports", []) if isinstance(r, dict) and r.get("lane") == "daily_price"]
    lane = daily[0] if len(daily) == 1 else {}
    rows = lane.get("source_rows")
    return {"sequence_gcs_prefix": prefix, "source": source,
            "capture_id": (lane.get("source_uri") or {}).get("capture_id"),
            "close_uri": (lane.get("source_uri") or {}).get("close"),
            "date_max": str((manifest.get("summary") or {}).get("date_max") or "")[:10],
            "price_start_date": str((manifest.get("summary") or {}).get("date_min") or "")[:10] or None,
            "source_rows": rows if type(rows) is int and rows > 0 else 0,
            "price_sessions": None, "created_at": str(manifest.get("created_at") or "")}


def _verified_price_sessions(bucket: Any, info: dict[str, Any]) -> None:
    """Count price sessions on the capture's own official TWSE/TPEX calendar.

    source_rows is the wide close frame height and can include non-session rows, so
    eligibility uses the calendar-verified count, which is exactly the number of rows
    the prep tail(prices_lookback) can load for a stock that trades every session.
    """
    from services.training_session_calendar import verify_training_calendar
    close = str(info.get("close_uri") or "")
    marker = "/daily_price_full_vintage/"
    try:
        if not close.startswith(f"gs://{bucket.name}/") or marker not in close:
            raise ValueError("r33_sequence_price_capture_uri_invalid")
        path = close.split("/", 3)[3].rsplit(marker, 1)[0] + marker + "manifest.json"
        raw = bucket.blob(path).download_as_bytes()
        verified = verify_training_calendar(bucket, price_capture={
            "capture_manifest_path": path, "capture_manifest_sha256": _sha256(raw), "capture_id": info["capture_id"]})
        if verified["end"] != info["date_max"]:
            raise ValueError("r33_sequence_calendar_end_mismatch")
        info.update(price_sessions=int(verified["sessions"]), price_start_date=verified["start"],
                    calendar_sha256=verified["calendar_sha256"])
    except Exception as exc:  # noqa: BLE001 - unverifiable vintage is ineligible, never guessed.
        info.update(price_sessions=None, calendar_error=str(exc)[:300])


def _r33_sequence_selection(
    bucket: Any,
    cutoff: str,
    *,
    trading_config: dict[str, Any] | None = None,
) -> tuple[str, dict[str, Any], dict[str, Any]]:
    """R33: freshest date_max first, then a price vintage covering the full consumed window.

    Never falls back to an older date_max: a long but stale capture would train on
    stale data. Too-short freshest vintages fail closed until a long one is sealed.
    """
    required = _r33_required_price_sessions(trading_config=trading_config)
    registered = json.loads(Path(__file__).with_name("active8_sequence_sources.json").read_text())
    found: list[tuple[dict[str, Any], dict[str, Any]]] = []
    if cutoff in registered:
        prefix, manifest = _registered_sequence(bucket, cutoff, registered[cutoff])
        found.append((_sequence_price_vintage(prefix, manifest, "registered"), manifest))
    started = time.monotonic()
    rows, training = _read_sequence_manifests(bucket, skip_training=False)
    for path, manifest in rows:
        if manifest is None:
            continue
        try:
            prefix = path.removesuffix("/prep/sequence_manifest.json")
            date_max = str((manifest.get("summary") or {}).get("date_max") or "")[:10]
            checksums = manifest.get("output_checksums") or {}
            batch_count = int(manifest.get("batch_count") or 0)
            if (manifest.get("status") != "ready" or manifest.get("contract") != "sequence_records_v3"
                    or str(manifest.get("output_gcs_prefix") or "").rstrip("/") != prefix
                    or manifest.get("manifest_checksum") != _manifest_checksum(manifest)
                    or not date_max or date_max > cutoff or batch_count < 1
                    or any(f"{prefix}/prep/batch_{i}.npz" not in checksums for i in range(batch_count))):
                continue
            found.append((_sequence_price_vintage(prefix, manifest, "scan"), manifest))
        except Exception:  # noqa: BLE001 - corrupt candidates are ignored, never selected.
            continue
    logger.info(
        "[active8_prep] r33 sequence manifests scanned=%d skipped_training=%d candidates=%d workers=%d seconds=%.1f",
        len(rows), training, len(found), SEQUENCE_MANIFEST_READ_WORKERS, time.monotonic() - started,
    )
    if not found:
        raise Active8PrepDependencyPending("immutable_sequence_v3_missing", {"prefix": SEQUENCE_PREFIX, "cutoff": cutoff})
    latest = max(info["date_max"] for info, _ in found)
    fresh = [(info, manifest) for info, manifest in found if info["date_max"] == latest]
    winners = [item for item in fresh if item[0]["source"] == "registered"] or fresh
    for info, _ in winners:
        _verified_price_sessions(bucket, info)
    # Every eligible vintage covers the whole consumed window, so a longer one adds
    # nothing the prep can load: the newest seal wins.
    ordered = sorted((item for item in winners if (item[0]["price_sessions"] or 0) >= required),
                     key=lambda item: item[0]["created_at"], reverse=True)
    evidence = {"schema_version": "r33-sequence-selection-v2", "cutoff": cutoff, "latest_date_max": latest,
                "required_price_sessions": required,
                "minimum_runnable_price_sessions": _r33_minimum_runnable_price_sessions(),
                "session_count_owner": "official_training_calendar_verified",
                "candidates": sorted(({k: v for k, v in info.items() if k != "close_uri"} for info, _ in found),
                                     key=lambda i: (i["date_max"], i["sequence_gcs_prefix"]))}
    for info, manifest in ordered:
        prefix = info["sequence_gcs_prefix"]
        try:
            if info["source"] == "registered" or all(
                _sha256(bucket.blob(f"{prefix}/prep/batch_{i}.npz").download_as_bytes())
                == manifest["output_checksums"][f"{prefix}/prep/batch_{i}.npz"]
                for i in range(int(manifest["batch_count"]))
            ):
                return prefix, manifest, {**evidence, "selected_sequence_gcs_prefix": prefix,
                                          "selected_capture_id": info["capture_id"]}
        except Exception:  # noqa: BLE001 - corrupt bytes: next same-date candidate only.
            continue
    raise Active8PrepDependencyPending("r33_sequence_history_insufficient", evidence)


def _receipt_checksum(receipt: dict[str, Any]) -> str:
    unsigned = {key: value for key, value in receipt.items() if key != "receipt_checksum"}
    return _sha256(json.dumps(unsigned, sort_keys=True, separators=(",", ":")).encode("utf-8"))


def _snapshot_metadata(snapshot: dict[str, Any]) -> dict[str, Any]:
    raw = snapshot.get("metadata_json")
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except json.JSONDecodeError:
            return {}
    return {}


# substr(date) alone cannot seek, so each call walked all of stock_prices (prod 2026-11-27:
# ~1.07M rows, 3-4 calls a day). The raw range is a superset of the substr() range (a date's
# first ten characters are its session day), the inner GROUP BY date follows the index order
# and substr() stays the exact filter and key: 70,530 rows, identical sessions. All four
# anonymous binds are the cutoff.
_SESSION_PRICE_ROWS_SQL = """
        SELECT substr(date, 1, 10) trading_date, SUM(n) price_rows
          FROM (SELECT date, COUNT(*) n FROM stock_prices
                 WHERE date >= date(?, '-45 days') AND date < date(?, '+1 day')
                 GROUP BY date)
         WHERE substr(date, 1, 10) BETWEEN date(?, '-45 days') AND date(?)
         GROUP BY substr(date, 1, 10)
         ORDER BY trading_date
        """


def _latest_market_session(
    cutoff: str,
    *,
    query_fn: Callable[..., list[dict[str, Any]]],
) -> tuple[str, dict[str, Any]]:
    rows = query_fn(_SESSION_PRICE_ROWS_SQL, [cutoff] * 4)
    counts = [
        max(0, int(row.get("price_rows") or 0))
        for row in rows or []
        if str(row.get("trading_date") or "")[:10]
    ]
    if not counts:
        raise Active8PrepDependencyPending(
            "market_session_calendar_missing",
            {"cutoff": cutoff},
        )
    reference = float(statistics.median(counts))
    threshold = max(100, int(reference * 0.20))
    sessions = [
        str(row.get("trading_date") or "")[:10]
        for row in rows
        if int(row.get("price_rows") or 0) >= threshold
    ]
    if not sessions:
        raise Active8PrepDependencyPending(
            "market_session_coverage_incomplete",
            {
                "cutoff": cutoff,
                "coverage_reference": reference,
                "coverage_threshold": threshold,
            },
        )
    official_rows = query_fn(
        """
        SELECT substr(date, 1, 10) trading_date, symbol, source
        FROM canonical_market_index_daily
        WHERE substr(date, 1, 10) BETWEEN date(?, '-45 days') AND date(?)
          AND close > 0
          AND ((symbol = 'TWII' AND source = 'twse.mi_5mins_hist.official')
            OR (symbol = 'TWOII' AND source IN ('tpex.openapi.tpex_index', 'TPEX OpenAPI tpex_index')))
        ORDER BY trading_date, symbol
        """, [cutoff, cutoff],
    )
    official_sessions = sorted({str(row.get("trading_date") or "")[:10] for row in official_rows
                                if row.get("trading_date")})
    if not official_sessions:
        raise Active8PrepDependencyPending("independent_market_calendar_missing", {"cutoff": cutoff})
    missing_prices = sorted(set(official_sessions) - set(sessions))
    unmatched_prices = sorted(set(sessions) - set(official_sessions))
    if missing_prices or unmatched_prices:
        raise Active8PrepDependencyPending("independent_market_calendar_disagreement", {
            "cutoff": cutoff, "official_sessions_missing_prices": missing_prices,
            "price_sessions_without_official_confirmation": unmatched_prices,
        })
    latest_row = next(row for row in reversed(rows) if str(row.get("trading_date") or "")[:10] == sessions[-1])
    return sessions[-1], {
        "market_session_dates": sessions,
        "independent_session_sources": sorted({str(row["source"]) for row in official_rows}),
        "independent_session_symbols": sorted({str(row["symbol"]) for row in official_rows}),
        "calendar_verified_lookback_days": 45,
        "market_session_coverage_reference": reference,
        "market_session_coverage_threshold": threshold,
        "market_session_price_rows": int(latest_row.get("price_rows") or 0),
    }


def _registered_feature_source(bucket, plan, model_profile_schema_version):
    """Reuse explicitly pinned inference inputs without rewriting their producer."""
    from routers.retrain_trigger import _verified_prep_only_receipt
    registry = json.loads(Path(__file__).with_name("active8_feature_sources.json").read_text())
    pin = registry.get(plan["business_date"])
    if pin is None:
        return None
    if (pin.get("model_profile_schema_version") != model_profile_schema_version
            or any(pin.get(key) != plan[key] for key in (
                "snapshot_checksum", "sequence_gcs_prefix", "sequence_manifest_checksum"))):
        raise ValueError("daily_feature_registered_input_mismatch")
    receipt = _verified_prep_only_receipt(
        bucket, pin["source_gcs_prefix"], plan["business_date"],
        expected_producer_source_sha=pin["producer_source_sha"],
        expected_feature_semantic=plan["feature_semantic_version"])
    if (receipt is None or receipt.get("receipt_checksum") != pin["receipt_checksum"]
            or receipt.get("training_dispatched") is not False
            or receipt.get("feature_imputation_semantic") != plan["feature_imputation_semantic"]
            or (receipt.get("price_capture") or {}).get("sequence_manifest_checksum")
                != plan["sequence_manifest_checksum"]):
        raise ValueError("daily_feature_registered_receipt_mismatch")
    return {"schema_version": "timexer-feature-source-v1", "status": "ready",
            "signal_date": plan["business_date"], "source_gcs_prefix": pin["source_gcs_prefix"],
            "source_receipt_checksum": pin["receipt_checksum"],
            "sequence_gcs_prefix": plan["sequence_gcs_prefix"],
            "sequence_manifest_checksum": plan["sequence_manifest_checksum"],
            "feature_semantic_version": plan["feature_semantic_version"], "training_dispatched": False}


async def ensure_active8_daily_prep(
    *,
    end_date: str | None,
    dry_run: bool = False,
    feature_only: bool = False,
    model_profile_schema_version: str = "active8-release-model-profiles-v3",
    query_fn: Callable[..., list[dict[str, Any]]] = client_proxy_for_domain(D1DataDomain.MARKET).query,
    pit_variant_versions: tuple[str, ...] = (),
    trading_config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """pit_variant_versions: feature-only prep also writes PIT-lagged copies of the same
    batches (services.pit_daily_sources). The returned legacy source is unchanged."""
    from routers.retrain_trigger import UniversalRetrainTriggerRequest, trigger_universal_retrain
    from services import modal_client
    from services.walk_forward_retrain import _get_bucket

    from services.active8_release_model_profiles import TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA, SUPPORTED_MODEL_PROFILE_SCHEMAS
    if model_profile_schema_version not in SUPPORTED_MODEL_PROFILE_SCHEMAS:
        raise ValueError('active8_prep_profile_unknown')
    if pit_variant_versions and not feature_only:
        raise ValueError('pit_variant_requires_feature_only_prep')
    expanded = model_profile_schema_version in {TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA, *PROFILES131}
    feature_semantic = semantic_for_profile(model_profile_schema_version)
    required_history = 1280 if expanded else ACTIVE8_COMPUTE_SNAPSHOT_LOOKBACK_DAYS
    cutoff = end_date or (datetime.now(timezone.utc) + timedelta(hours=8)).date().isoformat()
    expected_business_date, market_session_evidence = _latest_market_session(
        cutoff,
        query_fn=query_fn,
    )
    snapshot = latest_dataset_snapshot(
        kind="backtest_dataset",
        as_of_business_date=cutoff,
        access_tier="compute",
    )
    # TimeXer needs current observable inputs before prediction. The research
    # export after pipeline completion cannot satisfy this prerequisite.
    if feature_only and not dry_run and not (snapshot or {}).get("manifest_errors"):
        observed_date = str((snapshot or {}).get("business_date") or "")[:10]
        observed_start = str(_snapshot_metadata(snapshot or {}).get("start_date") or "")[:10]
        minimum_start = (datetime.strptime(expected_business_date, "%Y-%m-%d")
                         - timedelta(days=required_history)).date().isoformat()
        if (not snapshot or observed_date < expected_business_date
                or (observed_date == expected_business_date
                    and (not observed_start or observed_start > minimum_start))):
            from services.active8_snapshot_refresh import produce_inference_snapshot
            snapshot = await produce_inference_snapshot(
                business_date=expected_business_date, required_history=required_history,
            )
    if not snapshot or snapshot.get("manifest_errors"):
        raise Active8PrepDependencyPending(
            "exact_compute_snapshot_missing",
            {"cutoff": cutoff, "manifest_errors": (snapshot or {}).get("manifest_errors")},
        )
    business_date = str(snapshot.get("business_date") or "")[:10]
    snapshot_checksum = _normalize_sha256(snapshot.get("checksum"))
    if not business_date or not snapshot_checksum:
        raise Active8PrepDependencyPending(
            "compute_snapshot_lineage_invalid",
            {"snapshot_id": snapshot.get("snapshot_id"), "business_date": business_date},
        )
    if business_date != expected_business_date:
        raise Active8PrepDependencyPending(
            "compute_snapshot_behind_market_session",
            {
                "cutoff": cutoff,
                "expected_business_date": expected_business_date,
                "snapshot_business_date": business_date,
                "snapshot_id": snapshot.get("snapshot_id"),
                **market_session_evidence,
            },
        )

    snapshot_start_date = str(_snapshot_metadata(snapshot).get("start_date") or "")[:10]
    minimum_start_date = (
        datetime.strptime(business_date, "%Y-%m-%d")
        - timedelta(days=required_history)
    ).date().isoformat()
    if not snapshot_start_date or snapshot_start_date > minimum_start_date:
        raise Active8PrepDependencyPending(
            "compute_snapshot_history_insufficient",
            {
                "business_date": business_date,
                "snapshot_id": snapshot.get("snapshot_id"),
                "snapshot_start_date": snapshot_start_date or None,
                "minimum_start_date": minimum_start_date,
                "required_lookback_days": required_history,
            },
        )

    bucket = _get_bucket()
    if bucket is None:
        raise RuntimeError("GCS unavailable")
    from services.active8_snapshot_refresh import ensure_snapshot_price_dates

    snapshot = await ensure_snapshot_price_dates(
        snapshot, bucket=bucket,
        expected_dates=market_session_evidence["market_session_dates"], dry_run=dry_run,
    )
    snapshot_checksum = _normalize_sha256(snapshot.get("checksum"))
    sequence_prefix, sequence_checksum, sequence_date_max = "", "", ""
    r33_selection = None
    if model_profile_schema_version == R33_PROFILE:
        sequence_prefix, sequence_manifest, r33_selection = _r33_sequence_selection(
            bucket, cutoff, trading_config=trading_config,
        )
    else:
        sequence_prefix, sequence_manifest = _latest_immutable_sequence(bucket, cutoff)
    sequence_date_max = str((sequence_manifest.get("summary") or {}).get("date_max") or "")[:10]
    if sequence_date_max < business_date:
        raise Active8PrepDependencyPending(
            "immutable_sequence_behind_compute_snapshot",
            {
                "business_date": business_date,
                "sequence_date_max": sequence_date_max,
                "sequence_gcs_prefix": sequence_prefix,
            },
        )

    sequence_checksum = str(sequence_manifest["manifest_checksum"])
    producer_source_sha = _runtime_source_sha()
    source_prefix = (
        f"{FEATURE_PREP_PREFIX}/{business_date}-{snapshot_checksum[:12]}-"
        f"{producer_source_sha[:12]}-{sequence_checksum[:12]}"
    )
    adjusted_prefix = (
        f"{ADJUSTED_PREP_PREFIX}/{business_date}-"
        f"{snapshot_checksum[:12]}-{sequence_checksum[:12]}-{producer_source_sha[:12]}"
    )
    if model_profile_schema_version in PROFILES131:
        source_prefix += '-formal131'
        adjusted_prefix += '-formal131'
    if expanded:
        source_prefix += '-expanded1280'
        adjusted_prefix += '-expanded1280'
    if model_profile_schema_version == R33_PROFILE:
        from services.training_policy import R33_PREP_SUFFIX
        source_prefix += R33_PREP_SUFFIX
        adjusted_prefix += R33_PREP_SUFFIX
    plan = {
        "cutoff": cutoff,
        "business_date": business_date,
        "expected_business_date": expected_business_date,
        "snapshot_business_date": business_date,
        **market_session_evidence,
        "snapshot_id": snapshot.get("snapshot_id"),
        "snapshot_checksum": snapshot_checksum,
        "snapshot_start_date": snapshot_start_date,
        "snapshot_required_lookback_days": required_history,
        "feature_semantic_version": feature_semantic,
        "feature_imputation_semantic": FEATURE_IMPUTATION_SEMANTIC_VERSION,
        "producer_source_sha": producer_source_sha,
        "source_gcs_prefix": source_prefix,
        "sequence_gcs_prefix": sequence_prefix,
        "sequence_manifest_checksum": sequence_checksum,
        "sequence_date_max": sequence_date_max,
        "output_gcs_prefix": adjusted_prefix,
    }
    if r33_selection is not None:
        plan["r33_sequence_selection"] = r33_selection
    if dry_run:
        return {"status": "dry_run", **plan}

    if feature_only:
        registered = _registered_feature_source(bucket, plan, model_profile_schema_version)
        if registered is not None:
            return registered

    from services.pipeline_input_events import InputDeferred
    from services.pipeline_progress import substage
    # The feature-batch build runs inside node_build_payloads; this gives it its own receipt
    # (feature-batch card) instead of the assembly card's. A sealed-receipt return records none.
    async with substage("feature_preparation", deferred_exception=InputDeferred):
        prep_result = await trigger_universal_retrain(
            UniversalRetrainTriggerRequest(
                limit=2500,
                run_date=business_date,
                require_exact_dataset_snapshot=True,
                prep_only=True,
                inference_only=feature_only,
                sequence_gcs_prefix=sequence_prefix,
                sequence_batch_count=int(sequence_manifest.get("batch_count") or 0),
                model_profile_schema_version=model_profile_schema_version,
                prep_output_gcs_prefix=source_prefix,
                train_model_groups=[],
                pit_variant_versions=list(pit_variant_versions),
            ),
            request=None,
        )
        prep_status = str(prep_result.get("status") or "").lower()
        if prep_status in {"skipped", "pending"}:
            raise Active8PrepDependencyPending(
                "immutable_feature_prep_busy",
                {"prep_status": prep_status, "prep_result": prep_result},
            )
        if prep_status not in {"ready", "idempotent_ready"}:
            raise RuntimeError(
                f"immutable feature prep failed: {prep_result.get('error') or prep_status or 'unknown'}"
                f"; detail={prep_result.get('detail') or 'not_provided'}"
                # An exception's text is only in the controller log, under this run_id.
                f"; run_id={prep_result.get('run_id') or 'not_provided'}"
            )

    if feature_only:
        # Inference needs observable features, including the latest unlabeled
        # dates. It must not wait for outcomes, OOF, or dispatch a model fit.
        return {"schema_version": "timexer-feature-source-v1", "status": "ready",
                "signal_date": business_date, "source_gcs_prefix": source_prefix,
                "source_receipt_checksum": prep_result["receipt_checksum"],
                "sequence_gcs_prefix": sequence_prefix,
                "sequence_manifest_checksum": sequence_checksum,
                "feature_semantic_version": feature_semantic,
                "training_dispatched": False}

    adjusted_request = {
        "feature_semantic_version": feature_semantic,
        "source_gcs_prefix": source_prefix,
        "sequence_gcs_prefix": sequence_prefix,
        "output_gcs_prefix": adjusted_prefix,
        "batch_count": int(prep_result.get("batch_count") or 0),
        "sequence_batch_count": int(sequence_manifest.get("batch_count") or 0),
    }
    from services.pipeline_input_events import current_context
    if (current_context() or {}).get('oof_resume'):
        from services.oof_prep_events import adjusted_result
        adjusted = adjusted_result(adjusted_request)
    else:
        adjusted = await modal_client.rebuild_canonical_adjusted_prep(adjusted_request)
    if adjusted.get("error"):
        raise RuntimeError(f"canonical adjusted prep failed: {adjusted['error']}")
    if (
        adjusted.get("schema_version") != ADJUSTED_PREP_SCHEMA
        or adjusted.get("feature_semantic_version") != feature_semantic
        or adjusted.get("feature_imputation_semantic") != FEATURE_IMPUTATION_SEMANTIC_VERSION
        or adjusted.get("producer_source_sha") != producer_source_sha
    ):
        raise RuntimeError("canonical adjusted prep lineage mismatch")

    receipt = {
        "schema_version": "active8-daily-prep-lifecycle-v1",
        "status": "ready",
        "created_at": datetime.now(timezone.utc).isoformat(),
        **plan,
        "source_receipt_checksum": prep_result.get("receipt_checksum"),
        "adjusted_manifest_checksum": adjusted.get("manifest_checksum"),
        "source_feature_date_max": adjusted.get("source_feature_date_max"),
        "signal_date_max": adjusted.get("signal_date_max"),
        "label_known_date_max": adjusted.get("label_known_date_max"),
    }
    receipt["receipt_checksum"] = _receipt_checksum(receipt)
    receipt_path = (
        f"walk_forward/prep_lifecycle/{business_date}/"
        f"{snapshot_checksum[:12]}-{sequence_checksum[:12]}{'-formal131' if model_profile_schema_version in PROFILES131 else ''}"
        f"{R33_PREP_SUFFIX if model_profile_schema_version == R33_PROFILE else ''}.json"
    )
    bucket.blob(receipt_path).upload_from_string(
        json.dumps(receipt, sort_keys=True, indent=2),
        content_type="application/json",
    )
    return {**receipt, "receipt_path": receipt_path}


# ---------------------------------------------------------------------------
# PG-native SQL constants (Card #955 Batch `955-b4`, Phase 1 — additive only;
# NOT wired into live execution).
# ---------------------------------------------------------------------------

SESSION_PRICE_ROWS_PG_SQL = (
    "SELECT substr(date, 1, 10) AS trading_date, SUM(n)::bigint AS price_rows "
    "FROM ("
    "SELECT date, COUNT(*) AS n FROM market.stock_prices "
    "WHERE date >= left(sv_compat.sqlite_datetime($1, '-45 days'), 10) "
    "AND date < left(sv_compat.sqlite_datetime($2, '+1 day'), 10) "
    "GROUP BY date"
    ") AS per_date "
    "WHERE substr(date, 1, 10) BETWEEN left(sv_compat.sqlite_datetime($3, '-45 days'), 10) "
    "AND sv_compat.sqlite_date($4) "
    "GROUP BY substr(date, 1, 10) "
    "ORDER BY trading_date ASC"
)

OFFICIAL_MARKET_INDEX_SESSIONS_PG_SQL = (
    "SELECT substr(date, 1, 10) AS trading_date, symbol, source "
    "FROM market.canonical_market_index_daily "
    "WHERE substr(date, 1, 10) BETWEEN left(sv_compat.sqlite_datetime($1, '-45 days'), 10) "
    "AND sv_compat.sqlite_date($2) "
    "AND close > 0 "
    "AND ((symbol = 'TWII' AND source = 'twse.mi_5mins_hist.official') "
    "OR (symbol = 'TWOII' AND source IN ('tpex.openapi.tpex_index', 'TPEX OpenAPI tpex_index'))) "
    "ORDER BY trading_date ASC, symbol ASC, legacy_rowid ASC"
)
