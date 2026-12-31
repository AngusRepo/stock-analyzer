"""Canonical model artifact registry, D1 champion pointers, IC, and research overlays."""

from __future__ import annotations
import asyncio
import logging
import json
import os
import time
from datetime import date, datetime, timedelta, timezone

from fastapi import APIRouter, HTTPException
from starlette.concurrency import run_in_threadpool
from services.d1_client import read_connection_scope, read_raw_batch


async def _read_in_threadpool(reader, *, verify_sources=False):
    def bounded_read():
        with read_connection_scope():
            if verify_sources:
                from services.verified_read_observation import verified_read_observation
                with verified_read_observation():
                    return reader()
            return reader()
    return await run_in_threadpool(bounded_read)

from pydantic import BaseModel, Field

from services.active8_release_training_contract import ACTIVE8_MODEL_NAMES
from services.d1_domain_client import D1DataDomain, client_for_domain
from services import discord_alert  # 2026-04-19 Stage 5
from services.model_artifact_registry import (
    build_candidate_selection,
    build_live_shadow_candidate_selection,
    build_promotion_queue,
    list_artifact_registry,
    list_champion_pointers,
    list_active8_ensemble_artifacts,
    load_active8_ensemble_serving_bundle,
    run_active8_ensemble_bundle_promotion_controller,
    run_feature_release_promotion_controller,
    run_promotion_controller,
)
from services.model_ic_tracker import IC_TARGET_SEMANTIC_VERSION
from services.model_pool_registry_view import list_workbench_artifacts
from services.model_serving_resolver import load_d1_champion_pool
from services.model_upgrade_research_track import build_research_benchmark_manifest
from services.row_image_sql import mark_row_image_sql

LEARNING_D1_CLIENT = client_for_domain(D1DataDomain.LEARNING)
logger = logging.getLogger(__name__)

router = APIRouter(prefix="/model_pool", tags=["model_pool"])
_PROMOTION_CONTROLLER_LOCK = asyncio.Lock()


def _bucket_name() -> str:
    name = os.environ.get("GCS_BUCKET_NAME", "").strip()
    if not name:
        raise HTTPException(status_code=500, detail="GCS_BUCKET_NAME not configured")
    return name


class PromotionControllerRequest(BaseModel):
    artifact_id: str
    confirm: bool = False
    approved: bool = False
    approved_by: str | None = None
    reason: str = "promotion_controller"
    manual_override: bool = False


class AutoPromotionRequest(BaseModel):
    confirm: bool = True
    max_candidates: int = 16
    reason: str = "scheduled_evidence_based_auto_promotion"


class Active8BundlePromotionControllerRequest(BaseModel):
    training_run_id: str
    ensemble_artifact_id: str | None = None
    ensemble_payload_checksum: str | None = None
    evaluation_business_date: str | None = None
    confirm: bool = False
    reason: str = "active8_ensemble_atomic_bundle"


class FeatureReleasePromotionControllerRequest(BaseModel):
    training_run_id: str
    confirm: bool = False
    approved: bool = False
    approved_by: str | None = None
    reason: str = "feature_release_bundle_controller"

# Rolling IC reads only the forecast_data fields model_ic_tracker uses, one
# prediction day per query: whole forecast_data rows over the lookback exceeded
# D1's 50 MB result limit (2026-11-12 post-verify). `+model_name` keeps the
# planner on idx_pred_date_model_stock; the model_name index alone reads every
# model's full history. The date() predicates stay as the exact filter.
# json_valid() rejects NaN/Infinity that json.loads would accept; writers
# sanitize non-finite payloads, so such rows only lose their score.
# Transfer, not SQL, set the latency (2026-11-17: ~74k rows, 57 MB of keyed
# JSON over 36 requests): days now travel as /raw arrays, several per request,
# and the two label-semantic columns, which repeat one ~85-character constant on
# every row, come back as a flag that _restore_weekly_ic_targets reverses exactly.
_WEEKLY_IC_DAYS_PER_READ = 6
_WEEKLY_IC_TARGET_COLUMNS = ("fd_target_semantic_version", "verification_label_schema_version")
_WEEKLY_IC_FORECAST_PATHS = (
    ("fd_rank_score", "$.rank_score"),
    ("fd_artifact_version", "$.model_signal.artifact_version"),
    ("fd_target_semantic_version", "$.model_signal.target_semantic_version"),
    ("fd_artifact_id", "$.model_signal.artifact_id"),
    ("fd_artifact_checksum", "$.model_signal.artifact_checksum"),
    ("fd_market_segment", "$.stock_meta.market_segment"),
)


def _weekly_ic_forecast(row: dict) -> dict:
    fields = {alias: row.pop(alias, None) for alias, _ in _WEEKLY_IC_FORECAST_PATHS}
    return {
        "rank_score": fields["fd_rank_score"],
        "model_signal": {
            "artifact_version": fields["fd_artifact_version"],
            "target_semantic_version": fields["fd_target_semantic_version"],
            "artifact_id": fields["fd_artifact_id"],
            "artifact_checksum": fields["fd_artifact_checksum"],
        },
        "stock_meta": {"market_segment": fields["fd_market_segment"]},
    }


def _weekly_ic_column(expr: str, alias: str) -> str:
    if alias not in _WEEKLY_IC_TARGET_COLUMNS:
        return f"{expr} AS {alias}"
    return (f"CASE WHEN {expr} = ? THEN 1 ELSE 0 END AS {alias}__is_target,\n"
            f"                   CASE WHEN {expr} = ? THEN NULL ELSE {expr} END AS {alias}")


def _restore_weekly_ic_targets(row: dict) -> None:
    for alias in _WEEKLY_IC_TARGET_COLUMNS:
        if row.pop(f"{alias}__is_target") == 1:
            row[alias] = IC_TARGET_SEMANTIC_VERSION


def _load_weekly_ic_rows(all_tracked, run_date: str | None, lookback_days: int) -> list[dict]:
    if run_date:
        try:
            if len(str(run_date)) != 10:
                raise ValueError(run_date)
            anchor = date.fromisoformat(str(run_date))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=f"invalid run_date: {run_date}") from exc
    else:
        anchor = datetime.now(timezone.utc).date()
    from services.retention_prediction_reads import require_hot_predictions

    require_hot_predictions((anchor - timedelta(days=lookback_days)).isoformat(), anchor.isoformat(), 'weekly_ic')
    forecast_columns = ",\n                   ".join(
        _weekly_ic_column(f"CASE WHEN json_valid(forecast_data) THEN json_extract(forecast_data, '{path}') END", alias)
        for alias, path in _WEEKLY_IC_FORECAST_PATHS
    )
    target_params = [IC_TARGET_SEMANTIC_VERSION] * (2 * len(_WEEKLY_IC_TARGET_COLUMNS))
    placeholders = ",".join(["?"] * len(all_tracked))
    upper_filter = "AND date(prediction_date) <= date(?)" if run_date else ""
    # Without run_date the original query had no prediction_date upper bound,
    # so one open-ended range after the anchor day keeps that.
    ranges: list[tuple[str, str | None]] = []
    day = anchor - timedelta(days=lookback_days)
    while day <= anchor:
        ranges.append((day.isoformat(), (day + timedelta(days=1)).isoformat()))
        day += timedelta(days=1)
    if not run_date:
        ranges.append(((anchor + timedelta(days=1)).isoformat(), None))
    statements: list[dict] = []
    for lower, upper in ranges:
        sql = f"""
            SELECT id, stock_id, model_name, direction_accuracy,
                   {forecast_columns},
                   actual_return_pct, verified_at, prediction_date, generated_at,
                   {_weekly_ic_column("verification_label_schema_version", "verification_label_schema_version")},
                   verification_label_entry_price,
                   verification_label_end_date,
                   verification_label_known_date
            FROM predictions
            WHERE +model_name IN ({placeholders})
              AND prediction_date >= ?{" AND prediction_date < ?" if upper else ""}
              {upper_filter}
              AND date(verification_label_known_date) <= date(?)
              AND date(prediction_date) >= date(?, ?)
        """
        params = [*target_params, *all_tracked, lower, *([upper] if upper else []),
                  *[anchor.isoformat()] * (3 if run_date else 2), f"-{lookback_days} days"]
        statements.append({"sql": sql, "params": params})
    database_id = getattr(LEARNING_D1_CLIENT, "database_id", None)
    rows: list[dict] = []
    for start in range(0, len(statements), _WEEKLY_IC_DAYS_PER_READ):
        group = statements[start:start + _WEEKLY_IC_DAYS_PER_READ]
        chunks = (read_raw_batch(group, database_id=database_id) if database_id
                  else [LEARNING_D1_CLIENT.query(item["sql"], item["params"]) for item in group])
        if len(chunks) != len(group):
            raise RuntimeError("weekly_ic_read_batch_incomplete")
        for chunk in chunks:
            for row in chunk:
                _restore_weekly_ic_targets(row)
                row["forecast_data"] = _weekly_ic_forecast(row)
            rows.extend(chunk)
    logger.info("weekly IC rows=%d queries=%d anchor=%s lookback_days=%d",
                len(rows), len(ranges), anchor.isoformat(), lookback_days)
    return rows


def _load_serving_version_dates(requests, anchor: date) -> dict[str, list[str]]:
    """Prediction dates of each serving version after the model's newest labelled row, through the anchor: the
    rows the weekly IC read leaves out because their label is not known yet. One bounded date range per model
    (`(name, version, lower_iso)`, lower = the day after the newest labelled prediction date, else the window
    start) on idx_pred_date_model_stock; only the version tag of forecast_data is read, grouped by date."""
    requests = list(requests)
    if not requests:
        return {}
    sql = """
        SELECT prediction_date, COUNT(*) AS n
        FROM predictions
        WHERE prediction_date >= ? AND prediction_date < ?
          AND +model_name = ?
          AND date(prediction_date) <= date(?)
          AND CASE WHEN json_valid(forecast_data)
                   THEN json_extract(forecast_data, '$.model_signal.artifact_version') END = ?
        GROUP BY prediction_date
    """
    upper = (anchor + timedelta(days=1)).isoformat()
    statements = [{"sql": sql, "params": [lower, upper, name, anchor.isoformat(), version]}
                  for name, version, lower in requests]
    database_id = getattr(LEARNING_D1_CLIENT, "database_id", None)
    chunks = (read_raw_batch(statements, database_id=database_id) if database_id
              else [LEARNING_D1_CLIENT.query(item["sql"], item["params"]) for item in statements])
    if len(chunks) != len(statements):
        raise RuntimeError("serving_version_dates_read_incomplete")
    return {name: sorted({str(row.get("prediction_date") or "")[:10] for row in (chunk or []) if row.get("prediction_date")})
            for (name, _version, _lower), chunk in zip(requests, chunks)}


# Canonical rolling IC writer. D1 registry and exact champion pointers are the
# only lifecycle authority; this endpoint never mutates serving identity outside D1.
class ComputeWeeklyICRequest(BaseModel):
    lookback_days: int = Field(35, ge=1, le=120)
    min_samples: int = 50
    min_dates: int = 10
    append_history: bool = True
    run_date: str | None = None
    persist_daily_ic: bool = False


# Card #219 (OBS-IC): idempotent daily per-model IC upsert into existing `model_health_daily`
# (UNIQUE(date, model_name)). Wrapped with `mark_row_image_sql` so Cloud SQL dual-write captures
# exact D1 `RETURNING` rows (including the authoritative autoincrement `id` and `created_at`, and
# zero rows when `IS DISTINCT FROM` skips unchanged values), avoiding SQLite `last_insert_rowid()`
# PK collisions on PG16 during ON CONFLICT DO UPDATE.
_MODEL_HEALTH_DAILY_UPSERT_SQL = mark_row_image_sql(
    (
        "INSERT INTO model_health_daily (date, model_name, ic_mean) VALUES (?, ?, ?) "
        "ON CONFLICT(date, model_name) DO UPDATE SET ic_mean = excluded.ic_mean "
        "WHERE model_health_daily.ic_mean IS DISTINCT FROM excluded.ic_mean"
    ),
    op="insert",
    table="model_health_daily",
    pk=("id",),
    columns=(
        "date",
        "model_name",
        "accuracy_30d",
        "accuracy_90d",
        "profit_factor",
        "expectancy",
        "lifecycle_status",
        "lifecycle_weight",
        "ic_mean",
        "drift_detected",
        "created_at",
    ),
)


# The Worker aborts the whole route after 160 s (postMarketChain runTask 180 s - 20 s reserve) and a failed
# model-ic-rolling fails the post-verify chain, so this best-effort write is bounded: one attempt per batch with a short
# timeout (the client's default budget waits ~155 s on an overloaded D1), and none started once the route has run
# _DAILY_IC_PERSIST_START_BY_S. A missed night is refilled by the next one (35-day window).
_DAILY_IC_PERSIST_TIMEOUT_S = 10.0
_DAILY_IC_PERSIST_START_BY_S = 90.0


def _persist_daily_ic_rows(per_model_ic: dict, started_at: float) -> dict:
    """Persist per-(prediction_date, model_name) daily IC values via LEARNING_D1_CLIENT.

    Never raises: a D1 error is logged as warning and returned as status='failed' so
    /model_pool/compute_weekly_ic still returns HTTP 200 with all existing fields intact.
    """
    from services.model_ic_tracker import extract_daily_ic_rows

    try:
        rows, ambiguous = extract_daily_ic_rows(per_model_ic)
        if ambiguous:
            logger.warning(
                "weekly IC daily_ic ambiguous_version count=%d sample=%s",
                len(ambiguous),
                ambiguous[:5],
            )
        if not rows:
            return {
                "status": "ok",
                "rows": 0,
                "error": None,
                "ambiguous_version": len(ambiguous),
            }
        elapsed = time.monotonic() - started_at
        if elapsed >= _DAILY_IC_PERSIST_START_BY_S:
            logger.warning("weekly IC daily_ic persist not started: route elapsed_s=%.1f", elapsed)
            return {
                "status": "failed",
                "rows": 0,
                "error": "route_time_budget",
                "ambiguous_version": len(ambiguous),
            }
        statements = [
            (_MODEL_HEALTH_DAILY_UPSERT_SQL, [iso_date, model_name, ic_mean])
            for iso_date, model_name, ic_mean in rows
        ]
        res = LEARNING_D1_CLIENT.batch_execute(
            statements, timeout=_DAILY_IC_PERSIST_TIMEOUT_S, max_attempts=1)
        changes = int(res.get("changes_total") or 0)
        error_count = int(res.get("error_count") or 0)
        if error_count > 0 or bool(res.get("partial_failure")):
            err_msg = str(res.get("first_error") or f"batch_execute error_count={error_count}")[:200]
            logger.warning(
                "weekly IC daily_ic persist partial/error changes=%d error_count=%d error=%s",
                changes,
                error_count,
                err_msg,
            )
            return {
                "status": "failed",
                "rows": changes,
                "error": err_msg,
                "ambiguous_version": len(ambiguous),
            }
        return {
            "status": "ok",
            "rows": changes,
            "error": None,
            "ambiguous_version": len(ambiguous),
        }
    except Exception as exc:  # noqa: BLE001 - persist failure must never fail /compute_weekly_ic
        err_msg = f"{type(exc).__name__}: {str(exc)[:180]}"
        logger.warning("weekly IC daily_ic persist failed: %s", err_msg)
        return {
            "status": "failed",
            "rows": 0,
            "error": err_msg,
            "ambiguous_version": 0,
        }


def _load_registry_version_rows(pairs, *, timeout: float | None = None,
                                max_attempts: int | None = None) -> dict[tuple[str, str], list[dict]]:
    """Every registry row of each (model_name, version), one indexed lookup each
    (idx_model_artifact_registry_identity_v3), not the route's lifecycle snapshot: that read is capped at 500 rows,
    newest first, so past 500 it can drop a champion's row or a conflicting row of the same version.
    `timeout` / `max_attempts` bound a diagnostics-only read; the gate's lookup passes neither (D1 client default)."""
    pairs = sorted(set(pairs))
    if not pairs:
        return {}
    sql = "SELECT model_name, version, artifact_id, checksum FROM model_artifact_registry WHERE model_name = ? AND version = ?"
    statements = [{"sql": sql, "params": [model_name, version]} for model_name, version in pairs]
    database_id = getattr(LEARNING_D1_CLIENT, "database_id", None)
    bounded = {} if timeout is None and max_attempts is None else {
        "timeout": 60.0 if timeout is None else timeout, "max_attempts": max_attempts}
    chunks = (read_raw_batch(statements, database_id=database_id, **bounded) if database_id
              else [LEARNING_D1_CLIENT.query(item["sql"], item["params"]) for item in statements])
    if len(chunks) != len(statements):
        raise RuntimeError("registry_version_read_incomplete")
    return {pair: list(chunk or []) for pair, chunk in zip(pairs, chunks)}


# ic_by_version's registry binding read (diagnostics only). The Worker waits 120 s for the whole route
# (controllerDailyWorkflows runModelIcRollingRefresh), so this read is bounded: at most
# _IC_BY_VERSION_REGISTRY_MAX_PAIRS pairs (the rest reported as truncated), in batches of
# _IC_BY_VERSION_REGISTRY_PAIRS_PER_READ one-row index lookups, one attempt each with a short timeout, and none
# started once the route has run _IC_BY_VERSION_REGISTRY_START_BY_S. 12/2 prod: 8 pairs (35-day window).
_IC_BY_VERSION_REGISTRY_PAIRS_PER_READ = 20
_IC_BY_VERSION_REGISTRY_MAX_PAIRS = 60
_IC_BY_VERSION_REGISTRY_TIMEOUT_S = 5.0
_IC_BY_VERSION_REGISTRY_START_BY_S = 60.0


def _load_ic_by_version_registry(pairs, started_at: float) -> tuple[dict[tuple[str, str], list[dict]], dict]:
    """Registry rows of the diagnostics-only pairs, never raising: a failed, late or truncated read leaves the
    unread pairs out (ic_by_version then reports them registry_not_read) and says so in the status."""
    pairs = sorted(set(pairs))
    selected, truncated = pairs[:_IC_BY_VERSION_REGISTRY_MAX_PAIRS], len(pairs) - _IC_BY_VERSION_REGISTRY_MAX_PAIRS
    status: dict = {"status": "ok", "pairs": len(pairs), "read": 0, "truncated": max(0, truncated)}
    found: dict[tuple[str, str], list[dict]] = {}
    for start in range(0, len(selected), _IC_BY_VERSION_REGISTRY_PAIRS_PER_READ):
        if time.monotonic() - started_at >= _IC_BY_VERSION_REGISTRY_START_BY_S:
            status.update(status="skipped", reason="route_time_budget")
            break
        group = selected[start:start + _IC_BY_VERSION_REGISTRY_PAIRS_PER_READ]
        try:
            found.update(_load_registry_version_rows(
                group, timeout=_IC_BY_VERSION_REGISTRY_TIMEOUT_S, max_attempts=1))
        except Exception as exc:  # noqa: BLE001 - diagnostics must not fail the gate
            logger.warning("weekly IC ic_by_version registry read failed pairs=%d: %s", len(group), type(exc).__name__)
            status.update(status="failed", error=type(exc).__name__)
            break
        status["read"] += len(group)
    if status["status"] == "ok" and status["truncated"]:
        status["status"] = "truncated"
    return found, status


def _registry_binds_version(rows, artifact_id: str, checksum: str) -> bool:
    """True when the version has registry rows and every one is the pool's artifact (same id and checksum), so a
    row's artifact_version names that artifact. No rows, or any other id or checksum, is not bound and keeps the
    per-row id + checksum check (fail closed). An artifact re-registered in place under the same id with a new
    checksum is one row and still binds: the registry keeps no earlier checksum to tell them apart."""
    return bool(rows) and all(
        str(row.get("artifact_id") or "").strip() == artifact_id
        and str(row.get("checksum") or "").strip().lower() == checksum
        for row in rows)


@router.post("/compute_weekly_ic")
async def compute_weekly_ic(req: ComputeWeeklyICRequest):
    from services.model_ic_tracker import (
        CHALLENGER_SUFFIX, apply_serving_version_coverage, compute_weekly_ic_from_rows, prediction_artifact_lineage,
        serving_version_coverage, tracked_model_names)

    t0 = time.time()
    budget_t0 = time.monotonic()  # diagnostics time budget; wall-clock jumps must not move it
    all_tracked = tracked_model_names()
    stage_s: dict[str, float] = {}
    rows = await _read_in_threadpool(
        lambda: _load_weekly_ic_rows(all_tracked, req.run_date, req.lookback_days))
    stage_s["prediction_read"] = round(time.time() - t0, 1)

    # One lifecycle snapshot, read after the long prediction read, decides the
    # expected champion and challenger identities (previously the 468-row
    # registry, ~27 MB with offline evidence, was read twice per call).
    def read_lifecycle():
        return load_d1_champion_pool(), list_artifact_registry(limit=1000), list_champion_pointers()

    stage_started = time.time()
    pool, registry_rows, champion_pointers = await _read_in_threadpool(read_lifecycle)
    champion_versions = [(str(name), str(entry.get("version") or "").strip())
                         for name, entry in (pool.get("models") or {}).items()
                         if isinstance(entry, dict) and str(entry.get("version") or "").strip()]
    version_rows = await _read_in_threadpool(lambda: _load_registry_version_rows(champion_versions))
    stage_s["lifecycle_read"] = round(time.time() - stage_started, 1)

    # Diagnostics only (ic_by_version): the registry binding of every other (model, version) the window's rows
    # carry, from the rows already in memory; a challenger's registry rows are its base model's. Its own bounded
    # read, after the gate's lookup: if it fails, runs late or is truncated, only ic_by_version falls back to the
    # pre-registry rule for the unread versions (identity_binding=registry_not_read); the gate track is unchanged.
    observed_versions: dict[str, set[str]] = {}
    for row in rows:
        name = str(row.get("model_name") or "")
        version = prediction_artifact_lineage(row)[0]
        if name in all_tracked and version:
            observed_versions.setdefault(name, set()).add(version)

    def registry_model(tracked_name: str) -> str:
        return tracked_name.removesuffix(CHALLENGER_SUFFIX)

    diagnostic_pairs = sorted({(registry_model(name), version) for name, versions in observed_versions.items()
                               for version in versions} - set(version_rows))
    registry_by_pair = dict(version_rows)
    ic_by_version_registry: dict = {"status": "ok", "pairs": 0, "read": 0, "truncated": 0}
    if diagnostic_pairs:
        stage_started = time.time()
        diagnostic_rows, ic_by_version_registry = await _read_in_threadpool(
            lambda: _load_ic_by_version_registry(diagnostic_pairs, budget_t0))
        registry_by_pair.update(diagnostic_rows)
        stage_s["ic_by_version_registry_read"] = round(time.time() - stage_started, 1)
    version_identities = {
        name: {version: registry_by_pair[(registry_model(name), version)] for version in versions
               if (registry_model(name), version) in registry_by_pair}
        for name, versions in observed_versions.items()}
    expected_artifact_versions: dict[str, str] = {}
    expected_artifact_identities: dict[str, dict[str, str]] = {}
    champion_identity_binding: dict[str, str] = {}
    row_identity_required: set[str] = set()
    for name, entry in (pool.get("models") or {}).items():
        if not isinstance(entry, dict):
            continue
        version = str(entry.get("version") or "").strip()
        artifact_id = str(entry.get("serving_artifact_id") or "").strip()
        checksum = str(entry.get("checksum") or "").strip().lower()
        if version:
            expected_artifact_versions[str(name)] = version
        if artifact_id and checksum:
            # A champion row that attests an id + checksum is always held to it (model_ic_tracker).
            expected_artifact_identities[str(name)] = {
                "artifact_id": artifact_id,
                "checksum": checksum,
            }
            if version and _registry_binds_version(version_rows.get((str(name), version)), artifact_id, checksum):
                # Champion prediction rows carry only artifact_version (recommendation_service writes no id or
                # checksum for them). The registry binds this version to the pool's artifact alone, so the
                # version names that artifact and an unattested row counts.
                champion_identity_binding[str(name)] = "registry_version"
            else:
                # The version is shared with another id or checksum, or missing from the registry: it does not
                # name the serving artifact, so every row must attest the id + checksum (fail closed).
                champion_identity_binding[str(name)] = "row_identity"
                row_identity_required.add(str(name))
        elif version:
            # The pool names a version but no serving id + checksum (pointer artifact not in the registry, or a
            # malformed checksum): nothing ties the version to an artifact, so no row can count (fail closed).
            expected_artifact_identities[str(name)] = {"artifact_id": "", "checksum": ""}
            champion_identity_binding[str(name)] = "identity_unavailable"
            row_identity_required.add(str(name))

    registry_shadow_selection = build_live_shadow_candidate_selection(
        registry_rows,
        champion_pointers=champion_pointers,
    )
    for candidate in registry_shadow_selection.get("selected") or []:
        if not isinstance(candidate, dict):
            continue
        model_name = str(candidate.get("model_name") or "").strip()
        version = str(candidate.get("version") or "").strip()
        artifact_id = str(candidate.get("artifact_id") or "").strip()
        checksum = str(candidate.get("checksum") or "").strip().lower()
        if model_name and version and artifact_id and checksum:
            tracked_name = f"{model_name}::challenger"
            expected_artifact_versions[tracked_name] = version
            expected_artifact_identities[tracked_name] = {
                "artifact_id": artifact_id,
                "checksum": checksum,
            }

    # The pool holds exactly the published roster (load_d1_champion_pool required_models); a challenger slot
    # serves only when the registry selected a candidate for it. Every other tracked name is not_serving.
    serving_models = frozenset(
        {str(name) for name, entry in (pool.get("models") or {}).items() if isinstance(entry, dict)}
        | {name for name in expected_artifact_versions if name.endswith("::challenger")})
    # A roster name outside tracked_model_names() was never read: report it rather than drop it.
    untracked_serving = sorted(serving_models - set(all_tracked))
    per_model_ic = compute_weekly_ic_from_rows(
        rows,
        min_samples=req.min_samples,
        min_dates=req.min_dates,
        all_tracked=all_tracked,
        expected_artifact_versions=expected_artifact_versions,
        expected_artifact_identities=expected_artifact_identities,
        row_identity_required=frozenset(row_identity_required),
        serving_models=serving_models,
        version_identities=version_identities,
    )
    for name in untracked_serving:
        per_model_ic[name] = {"status": "not_tracked", "root_cause": "serving_model_not_tracked", "n_samples": 0}

    # After a promotion the window's labelled rows are all the previous version until the new version's labels
    # mature: read the serving version's unlabelled dates (only for a model with no labelled serving date) so a
    # label gap is told apart from a version that never served. The Worker bounds both waits with this coverage.
    stage_started = time.time()
    anchor = date.fromisoformat(str(req.run_date)) if req.run_date else datetime.now(timezone.utc).date()
    window_start = (anchor - timedelta(days=req.lookback_days)).isoformat()
    coverage = {name: serving_version_coverage(rows, name, expected_artifact_versions[name])
                for name in sorted(serving_models & set(all_tracked)) if expected_artifact_versions.get(name)}
    tail_requests = [
        (name, facts["version"], (date.fromisoformat(facts["latest_labelled_prediction_date"]) + timedelta(days=1)).isoformat()
         if facts["latest_labelled_prediction_date"] else window_start)
        for name, facts in coverage.items() if not facts["labelled_dates"]]
    if tail_requests:
        unlabelled = await _read_in_threadpool(lambda: _load_serving_version_dates(tail_requests, anchor))
        for name, dates in unlabelled.items():
            coverage[name]["unlabelled_dates"] = dates
    apply_serving_version_coverage(per_model_ic, coverage)
    stage_s["serving_coverage"] = round(time.time() - stage_started, 1)
    for name, info in per_model_ic.items():
        contract = info.get("evaluation_contract")
        if isinstance(contract, dict):
            contract.update({
                "requested_run_date": req.run_date,
                "lookback_days": req.lookback_days,
                "append_history": req.append_history,
                "lifecycle_owner": "model_artifact_registry/model_champion_pointers",
            })
            if name in champion_identity_binding:
                contract["champion_identity_binding"] = champion_identity_binding[name]
    daily_ic_persist: dict | None = None
    if req.persist_daily_ic:
        stage_started = time.time()
        daily_ic_persist = await run_in_threadpool(lambda: _persist_daily_ic_rows(per_model_ic, budget_t0))
        stage_s["daily_ic_persist"] = round(time.time() - stage_started, 1)
    response = {
        "status": "ok",
        "source_of_truth": "model_artifact_registry/model_champion_pointers",
        "run_date": req.run_date,
        "lookback_days": req.lookback_days,
        "min_dates": req.min_dates,
        "n_rows_total": len(rows),
        "per_model_ic": per_model_ic,
        "ic_by_version_registry": ic_by_version_registry,
        # 12/1: weekly IC only computes IC; it no longer writes the registry live gate (R33 weights the
        # seven models equally, IC opens or closes none). The Worker post-verify check
        # (postVerifyControllerEvidence.ts) still requires this field; an empty update set passes it.
        "artifact_registry_updates": {"status": "ok", "selected": 0, "updated": 0, "updates": [], "errors": []},
        "stage_s": stage_s,
        "elapsed_s": round(time.time() - t0, 1),
    }
    if daily_ic_persist is not None:
        response["daily_ic_persist"] = daily_ic_persist
    return response


# ---------------------------------------------------------------------------
# Stage 6: State-space hyperparams pool (KalmanFilter / MarkovSwitching)
# ---------------------------------------------------------------------------


_DEFAULT_STATE_SPACE = {
    "KalmanFilter": {
        "process_noise": 1e-4,
        "observation_noise": 1e-2,
        "init_cov_scale": 1.0,
        "smoothing": False,
    },
    "MarkovSwitching": {
        "n_regimes": 2,
        "transition_prior": 0.95,
        "switching_vol": True,
        "ar_order": 1,
    },
}


class PutStateSpaceHyperparamsRequest(BaseModel):
    model_name: str           # 'KalmanFilter' or 'MarkovSwitching'
    hyperparams: dict
    version: str = "v1"
    confirm: bool = False


_STATE_SPACE_HYPERPARAMS_LOCK = asyncio.Lock()


def _put_state_space_hyperparams_sync(req: PutStateSpaceHyperparamsRequest) -> dict:
    import json as _json
    from datetime import datetime, timezone
    from google.cloud import storage
    bucket = storage.Client().bucket(_bucket_name())
    folder = "kalman" if req.model_name == "KalmanFilter" else "markov_switching"
    path = f"per_stock_state_space/{folder}/hyperparams_{req.version}.json"
    payload = dict(req.hyperparams)
    payload["_meta"] = {
        "model": req.model_name,
        "version": req.version,
        "saved_at": datetime.now(timezone.utc).isoformat(),
        "schema_version": "1.0",
    }
    bucket.blob(path).upload_from_string(
        _json.dumps(payload, indent=2, ensure_ascii=False),
        content_type="application/json",
    )
    logger.info(f"[Stage 6] put_hyperparams saved {path}")
    return {"status": "ok", "path": path, "hyperparams": payload}


def _get_state_space_hyperparams_sync(model_name: str, version: str) -> dict:
    import json as _json
    from google.cloud import storage
    bucket = storage.Client().bucket(_bucket_name())
    folder = "kalman" if model_name == "KalmanFilter" else "markov_switching"
    blob = bucket.blob(f"per_stock_state_space/{folder}/hyperparams_{version}.json")
    if not blob.exists():
        return {"status": "default", "model": model_name, "version": version,
                "hyperparams": _DEFAULT_STATE_SPACE[model_name],
                "note": "no GCS file; serving in-code defaults"}
    return {"status": "loaded", "model": model_name, "version": version,
            "hyperparams": _json.loads(blob.download_as_text().lstrip("\ufeff"))}


@router.post("/state_space/put_hyperparams")
async def put_state_space_hyperparams(req: PutStateSpaceHyperparamsRequest):
    """Stage 6.1: persist shared hyperparams for a state-space model.

    State-space models can't be 'universal' (each stock needs own state),
    but hyperparameters CAN be shared. This endpoint writes the pool's
    canonical hyperparams JSON to GCS at:
      per_stock_state_space/{kalman|markov_switching}/hyperparams_v{N}.json

    Used by:
      - Initial bootstrap (Stage 6.1, manual put with default values)
      - Future Stage 6.3 Optuna search (writes search-optimal values)
      - Research/Optuna writes versioned hyperparameters; serving loads the exact requested version
    """
    if not req.confirm:
        raise HTTPException(status_code=400, detail="put_state_space_hyperparams requires confirm=true")
    if req.model_name not in _DEFAULT_STATE_SPACE:
        raise HTTPException(status_code=400, detail=f"{req.model_name} is not a state-space model; expected one of {list(_DEFAULT_STATE_SPACE)}")
    expected = set(_DEFAULT_STATE_SPACE[req.model_name].keys())
    missing = expected - set(req.hyperparams.keys())
    if missing:
        raise HTTPException(status_code=400, detail=f"Missing keys for {req.model_name}: {sorted(missing)}")

    async with _STATE_SPACE_HYPERPARAMS_LOCK:
        return await asyncio.to_thread(_put_state_space_hyperparams_sync, req)


@router.get("/state_space/hyperparams/{model_name}")
async def get_state_space_hyperparams(model_name: str, version: str = "v1"):
    """Read state-space hyperparams for the exact requested version."""
    if model_name not in _DEFAULT_STATE_SPACE:
        raise HTTPException(status_code=400, detail=f"{model_name} is not a state-space model")
    return await asyncio.to_thread(_get_state_space_hyperparams_sync, model_name, version)


@router.get("/status")
async def status():
    def read_snapshot():
        """Return the exact D1 champion snapshot used by production serving."""
        try:
            pool = load_d1_champion_pool()
            pool["research_benchmarks"] = build_research_benchmark_manifest(
                datetime.now(timezone.utc).date().isoformat()
            )
            return pool
        except Exception as exc:
            raise HTTPException(status_code=500, detail=f"D1 champion read failed: {exc}") from exc

    return await _read_in_threadpool(read_snapshot)


@router.get("/artifact_registry")
async def artifact_registry(
    model_name: str | None = None,
    state: str | None = None,
    candidate_type: str | None = None,
    limit: int = 100,
):
    def read_snapshot():
        """Read registered retrain artifacts and gate states.

        Production serving still uses model_pool active/champion pointers. This
        endpoint exposes the release-train registry so UI/OBS can show why a
        retrain artifact is registered, offline-passed, shadowing, or archived.
        """
        try:
            rows = list_artifact_registry(
                model_name=model_name,
                state=state,
                candidate_type=candidate_type,
                limit=limit,
            )
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"artifact_registry failed: {e}")
        return {
            "status": "ok",
            "source_of_truth": "model_artifact_registry",
            "count": len(rows),
            "artifacts": rows,
        }

    return await _read_in_threadpool(read_snapshot)


def _artifact_registry_selection_snapshot(model_name: str | None = None, limit: int = 200):
    """Read-only release-train candidate selection.

    This does not promote or shadow anything. It explains which registered
    monthly/weekly artifacts are eligible for the next gate.
    """
    try:
        pointers = list_champion_pointers(model_name=model_name)
        rows = list_workbench_artifacts(pointers=pointers, model_name=model_name, limit=limit)
        return build_candidate_selection(rows, champion_pointers=pointers)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"artifact_registry selection failed: {e}")


@router.get("/artifact_registry/selection")
async def artifact_registry_selection(model_name: str | None = None, limit: int = 200):
    return await _read_in_threadpool(lambda: _artifact_registry_selection_snapshot(model_name=model_name, limit=limit))


def _artifact_registry_promotion_queue_snapshot(model_name: str | None = None, limit: int = 200):
    """Read-only promotion queue owned by D1 registry and exact champion pointers."""
    try:
        pointers = list_champion_pointers(model_name=model_name)
        rows = list_workbench_artifacts(pointers=pointers, model_name=model_name, limit=limit)
        champion_versions = {
            str(pointer.get("model_name") or ""): str(pointer.get("champion_version") or "")
            for pointer in pointers
            if pointer.get("model_name") and pointer.get("champion_version")
        }
        return build_promotion_queue(rows, champion_versions=champion_versions, model_validation_publication=True)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"artifact_registry promotion queue failed: {e}")


@router.get("/artifact_registry/promotion_queue")
async def artifact_registry_promotion_queue(model_name: str | None = None, limit: int = 200):
    return await _read_in_threadpool(lambda: _artifact_registry_promotion_queue_snapshot(model_name=model_name, limit=limit))

def _run_artifact_registry_promotion_controller_sync(req: PromotionControllerRequest) -> dict:
    rows = list_artifact_registry(limit=500)
    pointers = list_champion_pointers()
    result = run_promotion_controller(
        artifact_id=req.artifact_id,
        registry_rows=rows,
        d1_pointers=pointers,
        confirm=req.confirm,
        approved=req.approved,
        approved_by=req.approved_by,
        reason=req.reason,
        manual_override=req.manual_override,
    )
    if req.confirm and (
        result.get("can_promote") is True
        or result.get("status") == "already_promoted"
    ):
        pointer = next(
            (
                row for row in list_champion_pointers()
                if str(row.get("model_name") or "") == str(result.get("model_name") or "")
            ),
            None,
        )
        if (
            not pointer
            or str(pointer.get("champion_artifact_id") or "") != req.artifact_id
            or str(pointer.get("champion_version") or "") != str(result.get("candidate_version") or "")
        ):
            raise RuntimeError("d1_champion_pointer_readback_mismatch")
    return {
        **result,
        "serving_reader": "model_champion_pointers/model_artifact_registry",
        "serving_model_pool_updated": False,
    }


@router.post("/artifact_registry/promotion_controller")
async def artifact_registry_promotion_controller(req: PromotionControllerRequest):
    """Compare against and optionally update the exact D1 champion pointer."""
    if not req.artifact_id:
        raise HTTPException(status_code=400, detail="artifact_id is required")
    try:
        async with _PROMOTION_CONTROLLER_LOCK:
            return await asyncio.to_thread(_run_artifact_registry_promotion_controller_sync, req)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"artifact_registry promotion controller failed: {e}")

def _run_artifact_registry_auto_promote_sync(req: AutoPromotionRequest) -> dict:
    rows = list_artifact_registry(limit=1000)
    pointers = list_champion_pointers()
    champion_versions = {
        str(pointer.get("model_name") or ""): str(pointer.get("champion_version") or "")
        for pointer in pointers
        if pointer.get("model_name") and pointer.get("champion_version")
    }
    queue = build_promotion_queue(rows, champion_versions=champion_versions, model_validation_publication=True)
    all_eligible = [
        row for row in queue.get("queue") or []
        if row.get("promotion_decision") == "auto_promote_candidate"
        and row.get("approval_required") is not True
    ]
    eligible = all_eligible[:max(1, min(int(req.max_candidates), 64))]
    by_id = {str(row.get("artifact_id")): dict(row) for row in rows}
    results: list[dict] = []
    promoted_artifacts: list[dict] = []

    # Model validation owns ML publication. Ambiguous cohorts require an
    # exact bundle request; do not choose a winner using today's NAV.
    run_ids = sorted({str(item.get("training_run_id") or "") for item in all_eligible
                      if item.get("candidate_type") == "oof_full_fit_release"})
    if len(run_ids) == 1 and run_ids[0]:
        bundle_rows = LEARNING_D1_CLIENT.query(
            "SELECT * FROM model_artifact_registry WHERE training_run_id=? AND candidate_type='oof_full_fit_release'",
            [run_ids[0]])
        bundle_result = run_active8_ensemble_bundle_promotion_controller(
            training_run_id=run_ids[0], registry_rows=bundle_rows, d1_pointers=pointers,
            model_validation_publication=True, confirm=True, reason=req.reason)
        artifacts = bundle_result.pop('artifacts', [])
        results.append(bundle_result)
        if bundle_result.get('readback_verified') is True:
            promoted_artifacts.extend(artifacts)
    elif run_ids:
        results.append({'status': 'blocked', 'can_promote': False,
            'decision': 'active8_exact_training_run_required', 'training_run_ids': run_ids})
    seen_models: set[str] = set()
    for item in eligible:
        if str(item.get("candidate_type") or "") in {"timesfm_l175_l2_feature_release", "oof_full_fit_release"}:
            continue
        model_name = str(item.get("model_name") or "")
        if not model_name or model_name in seen_models:
            continue
        seen_models.add(model_name)
        artifact_id = str(item.get("artifact_id") or "")
        result = run_promotion_controller(
            artifact_id=artifact_id,
            registry_rows=rows,
            d1_pointers=pointers,
            confirm=True,
            approved=False,
            approved_by="artifact_auto_promotion",
            reason=req.reason,
        )
        results.append(result)
        if result.get("can_promote") is True:
            promoted_artifacts.append(by_id[artifact_id])

    readback_by_model = {
        str(pointer.get("model_name") or ""): pointer
        for pointer in list_champion_pointers()
        if pointer.get("model_name")
    }
    readback_errors: list[str] = []
    for artifact in promoted_artifacts:
        model_name = str(artifact.get("model_name") or "")
        pointer = readback_by_model.get(model_name) or {}
        if str(pointer.get("champion_version") or "") != str(artifact.get("version") or ""):
            readback_errors.append(f"version_mismatch:{model_name}")
        if str(pointer.get("champion_artifact_id") or "") != str(artifact.get("artifact_id") or ""):
            readback_errors.append(f"artifact_id_mismatch:{model_name}")
    if readback_errors:
        raise RuntimeError("d1_champion_pointer_readback_failed:" + ",".join(readback_errors))

    for artifact in promoted_artifacts:
        discord_alert.alert_lifecycle(
            "promote",
            str(artifact.get("model_name") or "unknown"),
            from_status="candidate",
            to_status="active",
            reason=req.reason,
            metrics={
                "artifact_id": artifact.get("artifact_id"),
                "version": artifact.get("version"),
                "offline_gate": artifact.get("offline_gate_decision"),
                "live_gate": artifact.get("live_gate_status"),
                "promotion_basis": "canonical_oof_evidence_and_exact_d1_pointer_comparison",
            },
        )
    return {
        "status": "ok",
        "eligible": len(eligible),
        "promoted": len(promoted_artifacts),
        "results": results,
        "serving_reader": "model_champion_pointers/model_artifact_registry",
        "readback_verified": not readback_errors,
    }


@router.post("/artifact_registry/auto_promote")
async def artifact_registry_auto_promote(req: AutoPromotionRequest = AutoPromotionRequest()):
    """Legacy nightly auto-promote endpoint disabled by design (Wei 2026-12-05 #8, board#842)."""
    if not req.confirm:
        raise HTTPException(status_code=400, detail="auto_promote requires confirm=true; use promotion_queue for dry-run")
    raise HTTPException(status_code=409, detail="artifact_auto_promotion_design_disabled")

def _run_active8_bundle_promotion_controller_sync(
    req: Active8BundlePromotionControllerRequest,
) -> dict:
    evaluation_date = req.evaluation_business_date
    recovery_only = False
    if req.confirm and (not req.ensemble_artifact_id or not req.ensemble_payload_checksum):
        return {'status': 'blocked', 'can_promote': False,
                'decision': 'active8_ensemble_exact_identity_required', 'readback_verified': False}
    if req.confirm:
        committed = LEARNING_D1_CLIENT.query('''
            SELECT p.*, e.training_run_id, e.state, e.production_effect
            FROM active8_ensemble_pointer_v1 p
            JOIN active8_ensemble_artifacts_v1 e ON e.artifact_id=p.artifact_id
            WHERE p.singleton_id=1 AND p.artifact_id=? AND p.payload_checksum=?
              AND e.payload_checksum=p.payload_checksum AND e.training_run_id=?
              AND e.state='production' AND e.production_effect=1
            ''', [req.ensemble_artifact_id, req.ensemble_payload_checksum, req.training_run_id])
        if len(committed) > 1:
            raise ValueError('active8_committed_pointer_cardinality')
        recovery_only = len(committed) == 1
        evidence = json.loads(committed[0].get('promotion_evidence_json') or '{}') if committed else {}
        if recovery_only and 'nav_validation' in evidence:
            evaluation_date = evidence['evaluation_business_date']
            if not evaluation_date or evaluation_date != evidence['nav_validation']['as_of_date']:
                raise ValueError('active8_recovery_original_nav_date_invalid')
        # The original publisher must still prove receipt/history recovery.
        # A pointer change after this read must NEVER turn recovery into a
        # fresh publication using the original historical NAV date.
    # A named cohort must not disappear behind an unrelated latest-N page.
    rows = LEARNING_D1_CLIENT.query(
        "SELECT * FROM model_artifact_registry WHERE training_run_id=? AND candidate_type='oof_full_fit_release'",
        [req.training_run_id])
    result = run_active8_ensemble_bundle_promotion_controller(
        training_run_id=req.training_run_id,
        registry_rows=rows,
        d1_pointers=list_champion_pointers(),
        ensemble_artifact_id=req.ensemble_artifact_id,
        ensemble_payload_checksum=req.ensemble_payload_checksum,
        evaluation_business_date=evaluation_date,
        recovery_only=recovery_only,
        model_validation_publication=not recovery_only,
        confirm=req.confirm,
        reason=req.reason,
    )
    artifacts = [dict(row) for row in result.pop("artifacts", [])]
    if req.confirm and result.get("can_promote") is True:
        readback = {
            str(pointer.get("model_name") or ""): pointer
            for pointer in list_champion_pointers()
            if pointer.get("model_name")
        }
        mismatches = [
            str(row.get("model_name") or "")
            for row in artifacts
            if str((readback.get(str(row.get("model_name") or "")) or {}).get("champion_artifact_id") or "")
            != str(row.get("artifact_id") or "")
        ]
        ensemble_pointer = LEARNING_D1_CLIENT.query(
            "SELECT artifact_id FROM active8_ensemble_pointer_v1 WHERE singleton_id=1"
        )
        if (
            mismatches
            or len(ensemble_pointer) != 1
            or str(ensemble_pointer[0].get("artifact_id") or "")
            != str(result.get("ensemble_artifact_id") or "")
        ):
            raise RuntimeError("active8_bundle_d1_pointer_readback_mismatch:" + ",".join(mismatches))
    return {
        **result,
        "serving_reader": "model_champion_pointers+active8_ensemble_pointer_v1",
        "readback_verified": bool(req.confirm and result.get("can_promote") is True),
    }


@router.post("/artifact_registry/active8_bundle_promotion_controller")
async def artifact_registry_active8_bundle_promotion_controller(
    req: Active8BundlePromotionControllerRequest,
):
    if not req.training_run_id.strip():
        raise HTTPException(status_code=400, detail="training_run_id is required")
    try:
        async with _PROMOTION_CONTROLLER_LOCK:
            return await asyncio.to_thread(_run_active8_bundle_promotion_controller_sync, req)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Active8 bundle promotion controller failed: {e}")


def _run_feature_release_promotion_controller_sync(
    req: FeatureReleasePromotionControllerRequest,
) -> dict:
    rows = list_artifact_registry(limit=500)
    result = run_feature_release_promotion_controller(
        training_run_id=req.training_run_id,
        registry_rows=rows,
        d1_pointers=list_champion_pointers(),
        confirm=req.confirm,
        approved=req.approved,
        approved_by=req.approved_by,
        reason=req.reason,
    )
    artifacts = [dict(row) for row in result.pop("artifacts", [])]
    if req.confirm and result.get("can_promote") is True:
        readback = {
            str(pointer.get("model_name") or ""): pointer
            for pointer in list_champion_pointers()
            if pointer.get("model_name")
        }
        errors = [
            str(artifact.get("model_name") or "")
            for artifact in artifacts
            if (
                str((readback.get(str(artifact.get("model_name") or "")) or {}).get("champion_artifact_id") or "")
                != str(artifact.get("artifact_id") or "")
                or str((readback.get(str(artifact.get("model_name") or "")) or {}).get("champion_version") or "")
                != str(artifact.get("version") or "")
            )
        ]
        if errors:
            raise RuntimeError("feature_release_d1_pointer_readback_mismatch:" + ",".join(errors))
    return {
        **result,
        "serving_reader": "model_champion_pointers/model_artifact_registry",
        "readback_verified": bool(req.confirm and result.get("can_promote") is True),
    }


@router.post("/artifact_registry/feature_release_promotion_controller")
async def artifact_registry_feature_release_promotion_controller(
    req: FeatureReleasePromotionControllerRequest,
):
    """Report the retired five-base-model publisher without mutating serving."""
    if not req.training_run_id.strip():
        raise HTTPException(status_code=400, detail="training_run_id is required")
    try:
        async with _PROMOTION_CONTROLLER_LOCK:
            return await asyncio.to_thread(_run_feature_release_promotion_controller_sync, req)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"feature release promotion controller failed: {e}")

@router.get("/overview")
def model_pool_overview():
    """Optional read-only ensemble/cohort context; not a serving-health gate."""
    from google.cloud import storage
    from services.model_pool_overview import load_model_pool_overview

    # FastAPI runs this sync route in its thread pool. Reuse HTTP connections
    # within the read, exactly like lineage; never cache serving authority.
    with read_connection_scope():
        bundle = load_active8_ensemble_serving_bundle(include_observability=True)
        return load_model_pool_overview(bundle, storage.Client().bucket(_bucket_name()))


def _artifact_registry_champion_pointers_snapshot(model_name: str | None = None, limit: int = 200):
    """Return the V5 serving bundle plus legacy pointers as audit lineage."""
    try:
        pointers = list_champion_pointers(model_name=model_name)
        rows = list_workbench_artifacts(pointers=pointers, model_name=model_name, limit=limit)
        artifacts_by_id = {
            str(row.get("artifact_id") or ""): row
            for row in rows
            if row.get("artifact_id")
        }
        bundle = load_active8_ensemble_serving_bundle()
        serving_artifacts = bundle.get("serving_artifacts", bundle.get("base_artifacts"))
        base_artifacts = serving_artifacts if isinstance(serving_artifacts, dict) else {}
        from services.model_serving_resolver import build_pool_from_champion_pointers, _json_obj
        from services.model_artifact_registry import list_artifacts_by_ids
        missing_ids = [str(item.get("artifact_id") or "") for item in base_artifacts.values()
                       if isinstance(item, dict) and item.get("artifact_id") not in artifacts_by_id]
        if missing_ids:
            rows = [*[row for row in rows if row.get("artifact_id") not in missing_ids],
                    *list_artifacts_by_ids(missing_ids)]
            artifacts_by_id.update({str(row['artifact_id']): row for row in rows if row.get('artifact_id')})
        runtime_pointers = pointers if model_name is None else list_champion_pointers()
        nav_grant = None
        if any({'nav_validation', 'paper_admission'} & _json_obj(pointer.get('promotion_evidence_json')).keys()
               for pointer in runtime_pointers if pointer.get('model_name') in base_artifacts):
            from services import model_artifact_registry as artifact_registry
            from services.active8_nav_adoption import load_committed_nav_serving_grant
            nav_grant = load_committed_nav_serving_grant(query=artifact_registry.d1_client.query)
            if nav_grant is None:
                raise RuntimeError('active8_nav_serving_bundle_missing_for_readiness')
        runtime_pool = build_pool_from_champion_pointers(
            pointers=runtime_pointers, artifacts=rows, required_models=tuple(base_artifacts), sidecar_models=(),
            nav_grant=nav_grant,
        )
        bundle_status = str(bundle.get("status") or "")
        bundle_blockers = [str(item) for item in bundle.get("blockers") or []]
        pointer_by_model = {
            str(pointer.get("model_name") or ""): pointer
            for pointer in pointers
            if pointer.get("model_name")
        }
        # Current production slots are exactly Active-8. Legacy pointer names remain
        # available below as rollback/audit lineage, but must not expand the
        # serving readiness surface or its model_count.
        from services.alpha_model_roster import LEGACY_MODELS, validate_order
        model_names = validate_order(bundle.get("model_order", LEGACY_MODELS))
        models = {}
        for name in model_names:
            pointer = pointer_by_model.get(name) or {}
            serving = base_artifacts.get(name) if isinstance(base_artifacts.get(name), dict) else {}
            is_member = bundle.get("production_effect") is True and bool(serving)
            runtime = runtime_pool["models"].get(name) or {}
            runtime_identity_matches = (
                runtime.get("serving_artifact_id") == serving.get("artifact_id")
                and runtime.get("version") == serving.get("version")
                and runtime.get("checksum") == serving.get("checksum")
            )
            is_serving = is_member and runtime_identity_matches and runtime.get("serving_eligible") is True
            block_reason = (runtime.get("serving_block_reason") or "bundle_pointer_identity_mismatch") if is_member and not is_serving else None
            models[name] = {
                "serving_version": serving.get("version") if is_member else None,
                "serving_artifact_id": serving.get("artifact_id") if is_member else None,
                "serving_checksum": serving.get("checksum") if is_member else None,
                "d1_pointer_version": pointer.get("champion_version"),
                "d1_pointer_artifact_id": pointer.get("champion_artifact_id"),
                "serving_block_reason": block_reason,
                "artifact_link_status": "v5_bundle_bound" if is_member else "legacy_audit_only",
                "readiness": (
                    "v5_serving"
                    if is_serving
                    else "serving_contract_blocked" if is_member
                    else "validation_failed"
                    if bundle_status == "validation_failed"
                    else "evidence_only_no_action"
                ),
                "next_action": (
                    "V5 bundle is the production serving owner."
                    if is_serving
                    else "Resolve runtime serving contract: " + str(block_reason) if is_member
                    else "Latest V5 bundle failed held-out quality gates: " + ", ".join(bundle_blockers)
                    if bundle_status == "validation_failed"
                    else "Wait for a validated V5 bundle; the legacy champion pointer is rollback/audit lineage only."
                ),
            }
        return {
            "status": "ok",
            "source_of_truth": "active8_ensemble_pointer_v1/model_artifact_registry",
            "target_source_of_truth": "active8_ensemble_pointer_v1",
            "production_reader": "active8_ensemble_pointer_v1",
            "migration_ready": bundle.get("production_effect") is True and bool(base_artifacts) and all(models[name]["readiness"] == "v5_serving" for name in base_artifacts),
            "ready_count": sum(1 for row in models.values() if row["readiness"] == "v5_serving"),
            "model_count": len(models),
            "count": len(pointers),
            "models": models,
            "active8_bundle": bundle,
            "pointers": [
                {
                    **pointer,
                    "artifact": artifacts_by_id.get(str(pointer.get("champion_artifact_id") or "")),
                    "authority": "legacy_rollback_audit_only",
                }
                for pointer in pointers
            ],
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"artifact_registry champion pointers failed: {e}")


@router.get("/artifact_registry/champion_pointers")
async def artifact_registry_champion_pointers(model_name: str | None = None, limit: int = 200):
    return await _read_in_threadpool(lambda: _artifact_registry_champion_pointers_snapshot(model_name=model_name, limit=limit))

def _lineage_snapshot():
    """Return the exact D1 champion serving lineage."""
    try:
        pool = load_d1_champion_pool()
        models = {
            name: {
                "status": entry.get("status"),
                "model_slot_status": entry.get("model_slot_status"),
                "serving_eligible": entry.get("serving_eligible"),
                "version": entry.get("version"),
                "gcs_path": entry.get("gcs_path"),
                "metadata_path": entry.get("metadata_path"),
                "serving_owner": entry.get("serving_owner"),
                "serving_artifact_id": entry.get("serving_artifact_id"),
                "serving_block_reason": entry.get("serving_block_reason"),
                "target_semantic_version": entry.get("target_semantic_version"),
                "offline_gate_decision": entry.get("offline_gate_decision"),
                "live_gate_status": entry.get("live_gate_status"),
                "serving_ic_prior": entry.get("serving_ic_prior"),
                "serving_ic_source": entry.get("serving_ic_source"),
                "rolling_ic": entry.get("rolling_ic"),
                "weekly_ic": entry.get("weekly_ic") or [],
                "ic_4w_avg": entry.get("ic_4w_avg"),
                "last_ic_status": entry.get("last_ic_status"),
                "last_ic_root_cause": entry.get("last_ic_root_cause"),
                "last_ic_sample_count": entry.get("last_ic_sample_count") or 0,
            }
            for name, entry in (pool.get("models") or {}).items()
        }
        return {
            "status": "ok",
            "schema_version": pool.get("schema_version"),
            "last_updated": pool.get("last_updated"),
            "source_of_truth": "model_champion_pointers/model_artifact_registry",
            "production_reader": "model_champion_pointers/model_artifact_registry",
            "models": models,
            "l2_feature_sidecars": pool.get("l2_feature_sidecars") or {},
            "research_benchmarks": build_research_benchmark_manifest(
                datetime.now(timezone.utc).date().isoformat()
            ),
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"D1 champion lineage read failed: {e}")


@router.get("/lineage")
async def lineage():
    return await _read_in_threadpool(lambda: _lineage_snapshot(), verify_sources=True)


def _model_pool_workbench_snapshot():
    # Same public builders, one observation. Independent HTTP requests otherwise
    # load the same registry/pointers repeatedly and compete inside one instance.
    result = {
        'status': 'ok',
        'lineage': _lineage_snapshot(),
        'selection': _artifact_registry_selection_snapshot(),
        'promotion_queue': _artifact_registry_promotion_queue_snapshot(),
        'champion_pointers': _artifact_registry_champion_pointers_snapshot(),
    }
    try:
        result['overview'] = model_pool_overview()
    except Exception as exc:
        logger.warning('model_pool_optional_overview_unavailable error_type=%s', type(exc).__name__)
        result['overview'] = None
    return result


@router.get('/workbench')
async def workbench():
    return await _read_in_threadpool(_model_pool_workbench_snapshot, verify_sources=True)


# ── Card #954 (P1 learning Batch 3): PG-native SQL (additive; D1 unchanged) ──
# Read-only module (7 SELECT statements, 0 writes). All `SELECT *` on legacy_rowid
# tables (`model_artifact_registry`, `active8_ensemble_artifacts_v1`) are expanded
# to explicit columns. `_load_weekly_ic_rows` parses `forecast_data` ONCE in a
# `MATERIALIZED` CTE (Card #979 / duplicate JSON parsing rule).
#
# Known minor PG vs SQLite edge-case differences on malformed/non-production JSON:
#   - `fd_rank_score`: if JSON `rank_score` is boolean `true`, SQLite `json_extract`
#     returns `1` whereas PG `jsonb_typeof(...) = 'number'` returns `NULL` (production
#     writes numeric floats or null).
#   - `fd_artifact_version`: if JSON `artifact_version` is a JSON number, SQLite returns
#     a numeric value whereas PG `#>>` returns text (production writes string versions).
#   - Floating-point aggregates (SUM/AVG) across batch queries may differ at the 16th
#     decimal digit (ULP / SQLite Kahan-compensated summation vs PG IEEE-754 summation).

MODEL_POOL_ARTIFACT_REGISTRY_COLUMNS_PG = (
    "artifact_id, model_name, version, candidate_type, state, artifact_path, "
    "metadata_path, training_run_id, training_manifest_path, trained_from_snapshot, "
    "evaluation_baseline_version, final_compared_to, feature_policy_version, "
    "checksum, source_run_date, is_monthly, offline_gate_status, "
    "offline_gate_decision, offline_gate_failed_gates, offline_evidence_json, "
    "live_gate_status, live_evidence_json, promotion_decision, approval_state, "
    "created_at, updated_at"
)

MODEL_POOL_ACTIVE8_POINTER_COLUMNS_PG = (
    "p.singleton_id, p.artifact_id, p.cohort_id, p.payload_checksum, "
    "p.base_artifact_set_checksum, p.promoted_at, p.promotion_reason, "
    "p.promotion_evidence_json"
)


def build_weekly_ic_rows_pg_sql(
    model_count: int,
    *,
    has_upper: bool = True,
    has_run_date: bool = True,
) -> str:
    """PG-native SQL for `_load_weekly_ic_rows` with single-pass MATERIALIZED JSONB parse."""
    if not isinstance(model_count, int) or model_count < 1:
        raise ValueError(f"weekly_ic_invalid_model_count:{model_count}")
    # Bind order matches D1 `_load_weekly_ic_rows` verbatim:
    # $1, $2: IC_TARGET_SEMANTIC_VERSION (fd_target_semantic_version is_target + value)
    # $3, $4: IC_TARGET_SEMANTIC_VERSION (verification_label_schema_version is_target + value)
    # $5 .. $(4 + model_count): all_tracked model names
    # next: lower, [upper if has_upper], [anchor if has_run_date], anchor (known_date), anchor (lookback), modifier
    model_placeholders = ", ".join(f"${i}" for i in range(5, 5 + model_count))
    idx = 5 + model_count
    p_lower = f"${idx}"
    idx += 1
    upper_bound_clause = ""
    if has_upper:
        upper_bound_clause = f" AND prediction_date < ${idx}"
        idx += 1
    upper_date_clause = ""
    if has_run_date:
        upper_date_clause = f"\n      AND sv_compat.sqlite_date(prediction_date) <= sv_compat.sqlite_date(${idx}::text)"
        idx += 1
    p_known_anchor = f"${idx}"
    idx += 1
    p_lookback_anchor = f"${idx}"
    idx += 1
    p_lookback_mod = f"${idx}"
    return (
        "WITH matched AS MATERIALIZED (\n"
        "  SELECT id, stock_id, model_name, direction_accuracy,\n"
        "         CASE WHEN sv_compat.json_valid(forecast_data)\n"
        "              THEN forecast_data::jsonb END AS fd_json,\n"
        "         actual_return_pct, verified_at, prediction_date, generated_at,\n"
        "         verification_label_schema_version,\n"
        "         verification_label_entry_price,\n"
        "         verification_label_end_date,\n"
        "         verification_label_known_date\n"
        "    FROM learning.predictions\n"
        f"   WHERE model_name IN ({model_placeholders})\n"
        f"     AND prediction_date >= {p_lower}{upper_bound_clause}{upper_date_clause}\n"
        f"     AND sv_compat.sqlite_date(verification_label_known_date) <= sv_compat.sqlite_date({p_known_anchor}::text)\n"
        f"     AND sv_compat.sqlite_date(prediction_date) >= sv_compat.sqlite_date(sv_compat.sqlite_datetime({p_lookback_anchor}::text, {p_lookback_mod}::text))\n"
        ")\n"
        "SELECT id, stock_id, model_name, direction_accuracy,\n"
        "       CASE WHEN jsonb_typeof(fd_json -> 'rank_score') = 'number'\n"
        "            THEN (fd_json ->> 'rank_score')::double precision\n"
        "            ELSE NULL END AS fd_rank_score,\n"
        "       fd_json #>> '{model_signal,artifact_version}' AS fd_artifact_version,\n"
        "       CASE WHEN (fd_json #>> '{model_signal,target_semantic_version}') = $1 THEN 1 ELSE 0 END AS fd_target_semantic_version__is_target,\n"
        "       CASE WHEN (fd_json #>> '{model_signal,target_semantic_version}') = $2 THEN NULL ELSE (fd_json #>> '{model_signal,target_semantic_version}') END AS fd_target_semantic_version,\n"
        "       fd_json #>> '{model_signal,artifact_id}' AS fd_artifact_id,\n"
        "       fd_json #>> '{model_signal,artifact_checksum}' AS fd_artifact_checksum,\n"
        "       fd_json #>> '{stock_meta,market_segment}' AS fd_market_segment,\n"
        "       actual_return_pct, verified_at, prediction_date, generated_at,\n"
        "       CASE WHEN verification_label_schema_version = $3 THEN 1 ELSE 0 END AS verification_label_schema_version__is_target,\n"
        "       CASE WHEN verification_label_schema_version = $4 THEN NULL ELSE verification_label_schema_version END AS verification_label_schema_version,\n"
        "       verification_label_entry_price,\n"
        "       verification_label_end_date,\n"
        "       verification_label_known_date\n"
        "  FROM matched"
    )


MODEL_POOL_SERVING_VERSION_DATES_PG_SQL = """
SELECT prediction_date, COUNT(*) AS n
  FROM learning.predictions
 WHERE prediction_date >= $1
   AND prediction_date < $2
   AND model_name = $3
   AND sv_compat.sqlite_date(prediction_date) <= sv_compat.sqlite_date($4::text)
   AND CASE WHEN sv_compat.json_valid(forecast_data)
            THEN forecast_data::jsonb #>> '{model_signal,artifact_version}'
       END = $5
 GROUP BY prediction_date
""".strip()

MODEL_POOL_REGISTRY_VERSION_ROWS_PG_SQL = """
SELECT model_name, version, artifact_id, checksum
  FROM learning.model_artifact_registry
 WHERE model_name = $1
   AND version = $2
""".strip()

MODEL_POOL_OOF_FULL_FIT_RELEASE_ROWS_PG_SQL = (
    f"SELECT {MODEL_POOL_ARTIFACT_REGISTRY_COLUMNS_PG}\n"
    "  FROM learning.model_artifact_registry\n"
    " WHERE training_run_id = $1\n"
    "   AND candidate_type = 'oof_full_fit_release'"
)

MODEL_POOL_COMMITTED_ACTIVE8_POINTER_PG_SQL = (
    f"SELECT {MODEL_POOL_ACTIVE8_POINTER_COLUMNS_PG},\n"
    "       e.training_run_id, e.state, e.production_effect\n"
    "  FROM learning.active8_ensemble_pointer_v1 p\n"
    "  JOIN learning.active8_ensemble_artifacts_v1 e ON e.artifact_id = p.artifact_id\n"
    " WHERE p.singleton_id = 1\n"
    "   AND p.artifact_id = $1\n"
    "   AND p.payload_checksum = $2\n"
    "   AND e.payload_checksum = p.payload_checksum\n"
    "   AND e.training_run_id = $3\n"
    "   AND e.state = 'production'\n"
    "   AND e.production_effect = 1"
)

MODEL_POOL_ACTIVE8_POINTER_ARTIFACT_ID_PG_SQL = """
SELECT artifact_id
  FROM learning.active8_ensemble_pointer_v1
 WHERE singleton_id = 1
""".strip()

MODEL_POOL_DAILY_IC_UPSERT_PG_SQL = """
INSERT INTO learning.model_health_daily AS t (date, model_name, ic_mean)
VALUES ($1, $2, $3)
ON CONFLICT (date, model_name) DO UPDATE SET ic_mean = EXCLUDED.ic_mean
 WHERE t.ic_mean IS DISTINCT FROM EXCLUDED.ic_mean
""".strip()
