"""
walk_forward.py ??Sprint 6b walk-forward real orchestrator endpoints

POST /walk_forward/dry-run   preview plan
POST /walk_forward/run       execute full pipeline (requires confirm=true)
POST /walk_forward/analyze   aggregate latest run, produce markdown report
GET  /walk_forward/report/{start}/{end}  fetch persisted run

All endpoints require X-Controller-Token via main.py verify_token dependency.
"""
from __future__ import annotations
from services.formal_feature_contract import PROFILES131, EXO131_PROFILE, R33_PROFILE, FEATURE131_SEMANTIC, FEATURES131, LEGACY_SEMANTIC, cohort_semantic, semantic_for_profile, feature_count
import asyncio
import hashlib
import json
import logging
import os
import re
import statistics
from typing import Any, Literal
from fastapi import APIRouter, HTTPException, Response
from pydantic import BaseModel, Field

from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
from services.oof_continuation import COMPUTE_WAIT_MAX_ATTEMPTS

logger = logging.getLogger("walk_forward")
OPS_D1_CLIENT = client_proxy_for_domain(D1DataDomain.OPS)
LEARNING_D1_CLIENT = client_proxy_for_domain(D1DataDomain.LEARNING)
MARKET_D1_CLIENT = client_proxy_for_domain(D1DataDomain.MARKET)
CORE_D1_CLIENT = client_proxy_for_domain(D1DataDomain.CORE)
router = APIRouter()


class WalkForwardRequest(BaseModel):
    start_date: str
    end_date: str
    train_window_days: int = 60
    test_window_days: int = 30
    models: list[str] | None = None
    model_profile_schema_version: str = "active8-release-model-profiles-v3"
    confirm: bool = False
    concurrent_windows: int = 2
    batch_count: int = 5
    subset_size: int = 500
    # 2026-04-19 N2: per-window feature selection controls
    fs_max_rounds: int = 60          # lighter than production 100; trade speed for slight precision loss
    fs_force_refresh: bool = False   # True = re-run FS even if walk_forward/w{id}/feature_pool.json exists
    cohort_id: str | None = None
    prep_gcs_prefix: str = "universal"
    sequence_gcs_prefix: str = "universal/sequence_long/latest"
    sequence_batch_count: int = 5
    resume_manifest_path: str | None = None
    knowledge_cutoff_date: str | None = None
    expected_producer_source_sha: str | None = None
    # Fold-stage challengers: fold artifacts stay in GCS, outside model_set and D1. A servable
    # market-conditioner challenger the roster selects full-fits later through the release (N13).
    challenger_models: list[str] = Field(default_factory=list)
    challenger_models_disabled: bool = False
    challenger_tail_cap_s: float | None = None
    # C28-11 research A/B arms (ml-service app.research_arms): fold OOF only, spawned by the Modal
    # orchestrator after the manifest is published; never in the manifest, S, full-fit or the bundle.
    # Unset = every registered arm (R33 only); the fields reach the payload only when set.
    research_arms: list[str] | None = None
    research_arms_disabled: bool = False
    research_arms_deadline_utc: str | None = None
    oof_producer: Literal["modal", "colab"] = "modal"


def _window_split_key(window) -> tuple[str, str, str, str]:
    train_range = getattr(window, "train_range", None) or [
        getattr(window, "train_start", None), getattr(window, "train_end", None)
    ]
    test_range = getattr(window, "test_range", None) or [
        getattr(window, "test_start", None), getattr(window, "test_end", None)
    ]
    if isinstance(window, dict):
        train_range = window.get("train_range") or [window.get("train_start"), window.get("train_end")]
        test_range = window.get("test_range") or [window.get("test_start"), window.get("test_end")]
    return tuple(str(value or "")[:10] for value in (*train_range, *test_range))


def _load_resume_plan(
    manifest_path: str | None,
    windows: list,
    *,
    models: list[str],
    prep_gcs_prefix: str,
    sequence_gcs_prefix: str,
) -> dict:
    if not manifest_path:
        return {"manifest_path": None, "reused_window_ids": [], "new_window_ids": [w.window_id for w in windows]}
    from services.walk_forward_retrain import _get_bucket
    from services.active8_oof_cohort_materializer import load_verified_oof_manifest

    bucket = _get_bucket()
    if bucket is None:
        raise HTTPException(status_code=500, detail="GCS unavailable for OOF resume planning")
    try:
        manifest, _raw = load_verified_oof_manifest(manifest_path, bucket=bucket, require_formal_lineage=True)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"invalid OOF resume manifest: {exc}") from exc
    if list(manifest.get("model_set") or []) != list(models):
        raise HTTPException(status_code=400, detail="resume model set does not match requested Active-8 set")
    parent_prep = str(manifest.get("prep_gcs_prefix") or "").rstrip("/")
    parent_sequence = str(manifest.get("sequence_gcs_prefix") or "").rstrip("/")
    requested = {_window_split_key(window): window.window_id for window in windows}
    reused = []
    for parent_window in manifest.get("windows") or []:
        key = _window_split_key(parent_window)
        if key not in requested:
            raise HTTPException(status_code=400, detail=f"resume fold split not present in requested plan: {key}")
        requested_window_id = requested[key]
        reused.append(requested_window_id)
    reused_set = set(reused)
    return {
        "manifest_path": manifest_path,
        "parent_cohort_id": manifest["cohort_id"],
        "parent_manifest_checksum": manifest["manifest_checksum"],
        "reused_window_ids": sorted(reused_set),
        "new_window_ids": [w.window_id for w in windows if w.window_id not in reused_set],
        "artifact_preflight": "modal_sha256_metadata_before_retrain",
        "lineage_transition": {
            "parent_prep_gcs_prefix": parent_prep,
            "next_prep_gcs_prefix": prep_gcs_prefix.rstrip("/"),
            "parent_sequence_gcs_prefix": parent_sequence,
            "next_sequence_gcs_prefix": sequence_gcs_prefix.rstrip("/"),
            "cross_prep_resume": parent_prep != prep_gcs_prefix.rstrip("/"),
            "per_fold_lineage_required": True,
        },
    }


def _load_trading_calendar(start_date: str, end_date: str) -> tuple[list[str], dict]:
    """Load only observed market dates; OOF training data stays in immutable GCS prep."""
    from services import d1_client

    rows = MARKET_D1_CLIENT.query(
        """
        SELECT substr(date, 1, 10) AS trading_date, COUNT(*) AS price_rows
        FROM stock_prices
        WHERE substr(date, 1, 10) BETWEEN ? AND ?
        GROUP BY substr(date, 1, 10)
        ORDER BY trading_date
        """,
        [start_date, end_date],
    )
    observed = [
        (
            str(row.get("trading_date") or "")[:10],
            max(0, int(row.get("price_rows") or 0)),
        )
        for row in rows
        if str(row.get("trading_date") or "").strip()
    ]
    coverage_reference = float(statistics.median(count for _, count in observed)) if observed else 0.0
    coverage_threshold = max(1, int(coverage_reference * 0.20))
    excluded = [
        {"date": date, "price_rows": count}
        for date, count in observed
        if count < coverage_threshold
    ]
    trading_days = sorted({
        date for date, count in observed if count >= coverage_threshold
    })
    if not trading_days:
        raise HTTPException(
            status_code=400,
            detail=f"no observed stock-price trading dates for {start_date}..{end_date}",
        )
    return trading_days, {
        "lane": "walk_forward.calendar",
        "kind": "observed_trading_calendar",
        "mode": "d1_stock_prices_grouped",
        "source": "stock_prices",
        "required_start_date": start_date,
        "required_end_date": end_date,
        "observed_dates": len(trading_days),
        "observed_price_rows": sum(int(row.get("price_rows") or 0) for row in rows),
        "coverage_reference_rows": coverage_reference,
        "coverage_threshold_rows": coverage_threshold,
        "excluded_low_coverage_dates": excluded,
        "date_min": trading_days[0],
        "date_max": trading_days[-1],
        "training_data_source": "immutable_gcs_prep",
    }


def _walk_forward_calendar_and_windows(req: WalkForwardRequest):
    """Use verified training data dates; immutable parent folds never get replanned."""
    from services.backtest_engine import WalkForwardWindow, walk_forward_windows
    from services.walk_forward_retrain import _get_bucket
    from services.active8_oof_cohort_materializer import load_verified_oof_manifest

    from services.active8_release_model_profiles import TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA
    expanding = req.model_profile_schema_version in {TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA, *PROFILES131}
    history_start = req.start_date
    prefix = req.prep_gcs_prefix.strip().rstrip("/")
    if prefix and prefix != "universal":
        bucket = _get_bucket()
        if bucket is None:
            raise HTTPException(status_code=503, detail="GCS unavailable for immutable calendar")
        dates, evidence = _oof_lifecycle_calendar(
            req.knowledge_cutoff_date or req.end_date,
            bucket=bucket, prep_gcs_prefix=prefix,
            expected_producer_source_sha=req.expected_producer_source_sha,
            expected_feature_semantic=semantic_for_profile(req.model_profile_schema_version),
        )
        if expanding:
            if not dates:
                raise HTTPException(status_code=400, detail="expanding history calendar empty")
            history_start = dates[0]
            evidence = {**evidence, "history_policy": "expanding_verified_source", "history_start": history_start}
        dates = [day for day in dates if req.start_date <= day <= req.end_date]
    else:
        if expanding:
            raise HTTPException(status_code=400, detail="expanding history requires immutable prep calendar")
        if req.resume_manifest_path:
            raise HTTPException(status_code=400, detail="resume requires immutable prep calendar")
        dates, evidence = _load_trading_calendar(req.start_date, req.end_date)
        bucket = None
    def new_windows():
        result = walk_forward_windows(dates, req.train_window_days, req.test_window_days)
        if expanding:
            for window in result:
                window.train_start = history_start
        return result

    if not req.resume_manifest_path:
        return dates, evidence, new_windows()
    parent, _ = load_verified_oof_manifest(
        req.resume_manifest_path, bucket=bucket, require_formal_lineage=True,
    )
    if parent.get("model_profile_schema_version", "active8-release-model-profiles-v3") != req.model_profile_schema_version:
        raise HTTPException(status_code=400, detail="resume model profile mismatch")
    if (str(parent.get("start_date") or "") < req.start_date
        or int(parent.get("train_window_days") or 0) != req.train_window_days
        or int(parent.get("test_window_days") or 0) != req.test_window_days):
        raise HTTPException(status_code=400, detail="resume calendar contract mismatch")
    if req.start_date < str(parent.get("start_date") or ""):
        # The existing bootstrap path may prepend folds. Its exact split
        # reuse remains checked by _load_resume_plan before any training.
        return dates, evidence, new_windows()
    windows = []
    for row in parent.get("windows") or []:
        key = _window_split_key(row)
        wid = int(row["window_id"])
        if (wid != len(windows) or not (history_start <= key[0] <= key[1] < key[2] <= key[3] <= req.end_date)
            or (windows and key[2] <= windows[-1].test_end)):
            raise HTTPException(status_code=400, detail="resume parent fold order invalid")
        windows.append(WalkForwardWindow(wid, *key))
    if not windows:
        raise HTTPException(status_code=400, detail="resume parent folds missing")
    new_dates = [day for day in dates if day > windows[-1].test_end]
    for offset in range(0, len(new_dates) - req.test_window_days + 1, req.test_window_days):
        test = new_dates[offset:offset + req.test_window_days]
        train = [day for day in dates if day < test[0]][-req.train_window_days:]
        if len(train) != req.train_window_days:
            raise HTTPException(status_code=400, detail="resume immutable training sessions missing")
        windows.append(WalkForwardWindow(len(windows), history_start if expanding else train[0], train[-1], test[0], test[-1]))
    return dates, {**evidence, "parent_fold_policy": "preserve_verified_parent_append_mature_sessions_v1",
        "parent_manifest_checksum": parent["manifest_checksum"]}, windows


@router.post("/walk_forward/dry-run")
async def walk_forward_dry_run(req: WalkForwardRequest):
    """Preview window plan + compute budget without triggering retrains."""
    from services.walk_forward_retrain import MODELS_ALL, walk_forward_model_coverage
    from services.backtest_engine import walk_forward_windows

    def _build_dry_run_sync():
        trading_days, data_access, windows = _walk_forward_calendar_and_windows(req)
        if not windows:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"No windows generated. trading_days={len(trading_days)}, "
                    f"need >= {req.train_window_days + req.test_window_days}"
                ),
            )
        from services.active8_release_model_profiles import model_profiles
        from services.alpha_model_roster import model_order
        selected_order = model_order(model_profiles(schema_version=req.model_profile_schema_version),complete=True)
        if req.models:
            models = list(req.models)
        elif req.model_profile_schema_version == R33_PROFILE:
            try:
                models = list(_r33_active_training_model_set())
            except ValueError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
        else:
            models = list(selected_order)
        if set(models)-set(selected_order):
            raise HTTPException(status_code=422,detail="walk_forward_roster_profile_mismatch")
        if set(req.challenger_models) & set(selected_order):
            raise HTTPException(status_code=422,detail="walk_forward_challenger_in_release_roster")
        coverage = walk_forward_model_coverage(models)
        resume_plan = _load_resume_plan(
            req.resume_manifest_path,
            windows,
            models=models,
            prep_gcs_prefix=req.prep_gcs_prefix,
            sequence_gcs_prefix=req.sequence_gcs_prefix,
        )
        planned_windows = len(resume_plan["new_window_ids"])
        return {
            "dry_run": True,
            "windows_count": len(windows),
            "planned_retrains": planned_windows * len(coverage["native_retrain_models"]),
            "planned_new_windows": planned_windows,
            "resume_plan": resume_plan,
            "planned_model_evaluations": len(windows) * len(models),
            "estimated_tree_wall_clock_hours": planned_windows * 15 / 60 / max(1, req.concurrent_windows),
            "model_coverage": coverage,
            "model_set": list(models),
            "data_access": data_access,
            "cohort_id": req.cohort_id or (
                f"active8-oof-{req.start_date}-{req.end_date}-"
                f"tr{req.train_window_days}-te{req.test_window_days}"
            ),
            "prep_gcs_prefix": req.prep_gcs_prefix,
            "sequence_gcs_prefix": req.sequence_gcs_prefix,
            "sequence_batch_count": req.sequence_batch_count,
            "windows": [
                {
                    "window_id": w.window_id,
                    "train_range": (w.train_start, w.train_end),
                    "test_range": (w.test_start, w.test_end),
                }
                for w in windows
            ],
        }

    return await asyncio.to_thread(_build_dry_run_sync)


_WALK_FORWARD_RUN_LOCK = asyncio.Lock()


@router.post("/walk_forward/run")
async def walk_forward_run(req: WalkForwardRequest):
    """Execute full walk-forward ??fire-and-forget via Modal orchestrator.

    Returns 202-style response immediately with the spawn's fn_call_id. The
    orchestrator runs inside Modal for up to 4 hours and persists the
    aggregate JSON to walk_forward/runs/{start_date}_{end_date}.json.

    Poll GET /walk_forward/report/{start}/{end} for completion.
    """
    if not req.confirm:
        raise HTTPException(
            status_code=400,
            detail=(
                "walk_forward/run requires confirm=true ??triggers Modal walk-forward jobs "
                "(active-8 coverage: tree native retrain + non-tree artifact lifecycle evidence). "
                "Use /walk_forward/dry-run first."
            ),
        )
    async with _WALK_FORWARD_RUN_LOCK:
        return await _walk_forward_run_impl(req)


async def _walk_forward_run_impl(req: WalkForwardRequest):
    from services.walk_forward_retrain import MODELS_ALL, walk_forward_model_coverage
    from services.backtest_engine import walk_forward_windows
    from services.external_producer import (
        is_colab_cohort_artifact,
        oof_request_path,
        validate_external_producer_scope,
        validate_modal_resume_not_from_colab,
        validate_producer_mode,
        write_once_external_request,
    )

    from services.training_source_preflight import require_single_adjustment_capture, sealed_batch_counts
    from services.walk_forward_retrain import _get_bucket

    try:
        oof_producer = validate_producer_mode(req.oof_producer, field_name="oof_producer")
        validate_external_producer_scope(
            oof_producer=oof_producer,
            model_profile_schema_version=req.model_profile_schema_version,
            require_monthly=False,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    def _prepare_walk_forward_run_sync():
        try:
            source_bucket = _get_bucket()
            require_single_adjustment_capture(source_bucket, prep_gcs_prefix=req.prep_gcs_prefix,
                                              sequence_gcs_prefix=req.sequence_gcs_prefix)
            # The orchestrator rejects any count that differs from the sealed manifests.
            batch_count, sequence_batch_count = sealed_batch_counts(
                source_bucket, prep_gcs_prefix=req.prep_gcs_prefix, sequence_gcs_prefix=req.sequence_gcs_prefix)
            for field, sealed in (("batch_count", batch_count), ("sequence_batch_count", sequence_batch_count)):
                if field in req.model_fields_set and getattr(req, field) != sealed:
                    raise ValueError(f"walk_forward_{field}_mismatch:{getattr(req, field)}!={sealed}")
            if req.resume_manifest_path:
                from services.active8_oof_cohort_materializer import load_verified_oof_manifest
                from services.training_source_preflight import require_oof_training_sources
                parent_manifest, _ = load_verified_oof_manifest(
                    req.resume_manifest_path, bucket=source_bucket, require_formal_lineage=True)
                require_oof_training_sources(source_bucket, parent_manifest)
                if oof_producer == "modal":
                    try:
                        validate_modal_resume_not_from_colab(
                            source_bucket,
                            req.resume_manifest_path,
                            resume_manifest=parent_manifest,
                        )
                    except ValueError as exc:
                        raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

        trading_days, data_access, windows = _walk_forward_calendar_and_windows(req)
        if not windows:
            raise HTTPException(
                status_code=400,
                detail=f"No windows generated. trading_days={len(trading_days)}, need >= {req.train_window_days + req.test_window_days}",
            )

        windows_payload = [
            {
                "window_id": w.window_id,
                "train_start": w.train_start,
                "train_end":   w.train_end,
                "test_start":  w.test_start,
                "test_end":    w.test_end,
            }
            for w in windows
        ]
        from services.active8_release_model_profiles import model_profiles
        from services.alpha_model_roster import model_order
        selected_order = model_order(model_profiles(schema_version=req.model_profile_schema_version),complete=True)
        if req.models:
            models = list(req.models)
        elif req.model_profile_schema_version == R33_PROFILE:
            try:
                models = list(_r33_active_training_model_set())
            except ValueError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
        else:
            models = list(selected_order)
        if set(models)-set(selected_order):
            raise HTTPException(status_code=422,detail="walk_forward_roster_profile_mismatch")
        if set(req.challenger_models) & set(selected_order):
            raise HTTPException(status_code=422,detail="walk_forward_challenger_in_release_roster")
        cohort_id = req.cohort_id or (
            f"active8-oof-{req.start_date}-{req.end_date}-"
            f"tr{req.train_window_days}-te{req.test_window_days}"
        )
        if oof_producer == "modal" and is_colab_cohort_artifact(source_bucket, cohort_id):
            raise HTTPException(
                status_code=409,
                detail=f"modal_fallback_requires_new_cohort:{cohort_id}",
            )
        resume_plan = _load_resume_plan(
            req.resume_manifest_path,
            windows,
            models=models,
            prep_gcs_prefix=req.prep_gcs_prefix,
            sequence_gcs_prefix=req.sequence_gcs_prefix,
        )
        coverage = walk_forward_model_coverage(models)
        # Card #1066 Item 6: Automatically derive expected canonical prep row counts per fold & total
        # into oof_request.json so verify_publish never requires manual --expected-rows-per-family.
        expected_rows_per_family: int | None = None
        expected_rows_per_fold: dict[str, int] | None = None
        if oof_producer == "colab" and req.prep_gcs_prefix and source_bucket is not None:
            from services.oof_expected_rows import derive_prep_expected_row_counts

            derived_counts = derive_prep_expected_row_counts(
                source_bucket,
                prep_gcs_prefix=req.prep_gcs_prefix,
                windows=windows_payload,
                batch_count=batch_count,
            )
            if derived_counts is not None:
                expected_rows_per_family, expected_rows_per_fold = derived_counts
        return (
            source_bucket,
            batch_count,
            sequence_batch_count,
            data_access,
            windows,
            windows_payload,
            models,
            cohort_id,
            resume_plan,
            coverage,
            expected_rows_per_family,
            expected_rows_per_fold,
        )

    (
        source_bucket,
        batch_count,
        sequence_batch_count,
        data_access,
        windows,
        windows_payload,
        models,
        cohort_id,
        resume_plan,
        model_coverage,
        expected_rows_per_family,
        expected_rows_per_fold,
    ) = await asyncio.to_thread(_prepare_walk_forward_run_sync)

    # KD-03: each window's record-only HMM gets the live contract env cut at its own train_end.
    # The loader never raises; a window without enough verified sessions carries its reason instead.
    # Up to 6 D1 reads per window, each with its own timeout; a hung D1 must not hold dispatch past
    # HMM_WINDOW_ENV_DEADLINE_S, so windows not loaded by then are dispatched as not_trained.
    from services.hmm_market_inputs import load_hmm_window_envs
    hmm_loaded: dict = {}
    try:
        await asyncio.wait_for(asyncio.to_thread(
            load_hmm_window_envs, {w.window_id: w.train_end for w in windows}, hmm_loaded),
            timeout=HMM_WINDOW_ENV_DEADLINE_S)
    except asyncio.TimeoutError:
        logger.warning(f"[WalkForward] HMM window envs not loaded within {HMM_WINDOW_ENV_DEADLINE_S}s")
    hmm_windows = {str(w.window_id): hmm_loaded.get(str(w.window_id)) or {
        "status": "not_trained", "reason": f"hmm_env_deadline_exceeded:{HMM_WINDOW_ENV_DEADLINE_S}s",
        "history_days": 0} for w in windows}

    if req.challenger_tail_cap_s is not None:
        import math as _math
        if (
            isinstance(req.challenger_tail_cap_s, bool)
            or not _math.isfinite(float(req.challenger_tail_cap_s))
            or float(req.challenger_tail_cap_s) <= 0.0
        ):
            raise HTTPException(status_code=400, detail="challenger_tail_cap_s_invalid")

    orchestrator_payload = {
        "windows": windows_payload,
        # KD-14: dispatch does not load the pipeline market_env (ml:adaptive_params / trading:config).
        # Kept empty for an orchestrator deployed before KD-03, which still reads the key.
        "market_env": {},
        "hmm_windows": hmm_windows,
        "batch_count": batch_count,
        "models": models,
        "model_set": list(models),
        "model_profile_schema_version": req.model_profile_schema_version,
        "knowledge_cutoff_date": req.knowledge_cutoff_date,
        "concurrent_windows": req.concurrent_windows,
        "start_date": req.start_date,
        "end_date": req.end_date,
        "train_window_days": req.train_window_days,
        "test_window_days": req.test_window_days,
        "cohort_id": cohort_id,
        "prep_gcs_prefix": req.prep_gcs_prefix,
        "sequence_gcs_prefix": req.sequence_gcs_prefix,
        "sequence_batch_count": sequence_batch_count,
        "resume_manifest_path": req.resume_manifest_path,
        # 2026-04-19 N2: per-window FS to eliminate look-ahead bias
        "fs_max_rounds": req.fs_max_rounds,
        "fs_force_refresh": req.fs_force_refresh,
        **({"expected_rows_per_family": int(expected_rows_per_family)} if expected_rows_per_family is not None else {}),
        **({"expected_rows_per_fold": dict(expected_rows_per_fold)} if expected_rows_per_fold is not None else {}),
        **({"challenger_models": list(req.challenger_models)} if req.challenger_models else {}),
        **({"challenger_models_disabled": True} if req.challenger_models_disabled else {}),
        **({"challenger_tail_cap_s": float(req.challenger_tail_cap_s)} if req.challenger_tail_cap_s is not None else {}),
        # The env switch covers every dispatch path (monthly lifecycle and direct /run); the request
        # fields win over it.
        **_r33_research_arm_options(),
        **({"research_arms": list(req.research_arms)} if req.research_arms is not None else {}),
        **({"research_arms_disabled": True} if req.research_arms_disabled else {}),
        **({"research_arms_deadline_utc": req.research_arms_deadline_utc}
           if req.research_arms_deadline_utc else {}),
    }

    if oof_producer == "colab":
        if source_bucket is None:
            raise HTTPException(status_code=503, detail="GCS unavailable for external OOF request")
        from services.external_producer import compute_colab_challenger_tail_cap_s_for_request

        colab_tail_cap_s = (
            float(req.challenger_tail_cap_s)
            if req.challenger_tail_cap_s is not None
            else compute_colab_challenger_tail_cap_s_for_request(
                model_profile_schema_version=req.model_profile_schema_version,
                challenger_models=req.challenger_models,
                challenger_models_disabled=req.challenger_models_disabled,
            )
        )
        # Card #1066 (Item 1 & Item 3): Colab single-GPU executes strictly fold-by-fold
        # (concurrent_windows=1, fold_by_fold=True) with computed per-fold challenger_tail_cap_s
        # and fail-closed timeout enforcement. Modal payload above remains 100% unchanged.
        colab_orchestrator_payload = {
            **orchestrator_payload,
            "concurrent_windows": 1,
            "fold_by_fold": True,
            "challenger_tail_cap_s": colab_tail_cap_s,
            "challenger_tail_cap_fail_closed": True,
        }
        request_path = oof_request_path(cohort_id)
        try:
            _doc, request_sha256, request_created = await asyncio.to_thread(
                write_once_external_request,
                source_bucket,
                request_path,
                colab_orchestrator_payload,
            )
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        logger.info(
            "[WalkForward] wrote external OOF request: %d windows, cohort_id=%s, sha256=%s, created=%s",
            len(windows),
            cohort_id,
            request_sha256[:12],
            request_created,
        )
        return {
            "status": "external_requested",
            "producer": "colab",
            "external_compute_pending": True,
            "request_path": request_path,
            "request_sha256": request_sha256,
            "request_created": request_created,
            "windows_planned": len(windows),
            "models": models,
            "model_set": list(models),
            "model_coverage": model_coverage,
            "data_access": data_access,
            "resume_plan": resume_plan,
            "hmm_windows": {wid: {k: v for k, v in item.items() if k != "env"} for wid, item in hmm_windows.items()},
            "cohort_id": cohort_id,
            "gcs_result_path": f"walk_forward/oof_cohorts/{cohort_id}/manifest.json",
            "poll_endpoint": f"/walk_forward/report/{req.start_date}/{req.end_date}",
        }

    # Spawn Modal orchestrator (fire-and-forget)
    from services import modal_client
    try:
        fn_call = await modal_client.spawn_walk_forward_orchestrator(orchestrator_payload)
        fn_call_id = getattr(fn_call, "object_id", None) or str(fn_call)
    except Exception as e:
        logger.error(f"[WalkForward] spawn failed: {e}")
        raise HTTPException(status_code=500, detail=f"Modal spawn failed: {e}")

    logger.info(
        f"[WalkForward] spawned orchestrator: {len(windows)} windows, "
        f"fn_call_id={fn_call_id}"
    )

    return {
        "status": "spawned",
        "fn_call_id": fn_call_id,
        "windows_planned": len(windows),
        "models": models,
        "model_coverage": model_coverage,
        "data_access": data_access,
        "resume_plan": resume_plan,
        "hmm_windows": {wid: {k: v for k, v in item.items() if k != "env"} for wid, item in hmm_windows.items()},
        "cohort_id": cohort_id,
        "gcs_result_path": f"walk_forward/oof_cohorts/{cohort_id}/manifest.json",
        "poll_endpoint": f"/walk_forward/report/{req.start_date}/{req.end_date}",
        "poll_hint": (
            "Orchestrator runs up to 4 hrs inside Modal. Poll the GET /walk_forward/report "
            "endpoint above; 404 = still running, 200 = done."
        ),
    }


class AnalyzeRequest(BaseModel):
    start_date: str
    end_date: str


class OofForwardExtensionRequest(BaseModel):
    base_manifest_path: str
    prep_gcs_prefix: str
    sequence_gcs_prefix: str
    sequence_batch_count: int = 5
    start_date: str
    end_date: str
    knowledge_cutoff_date: str
    confirm: bool = False


@router.post("/walk_forward/oof/forward-extension")
async def build_walk_forward_oof_forward_extension(req: OofForwardExtensionRequest):
    """Build frozen forward OOS evidence without retraining or promotion.

    Colab-produced OOF cohorts are not supported by manual forward-extension
    (fail closed with `forward_extension_unsupported_for_colab_oof_cohort`).
    """
    if not req.confirm:
        raise HTTPException(
            status_code=400,
            detail="forward extension requires confirm=true; writes immutable shadow evidence",
        )
    from services import modal_client

    result = await modal_client.build_frozen_oof_forward_extension(req.model_dump())
    if result.get("error"):
        raise HTTPException(status_code=422, detail=result)
    if result.get("training_dispatched") is not False or result.get("promotion_eligible") is not False:
        raise HTTPException(status_code=422, detail="forward_extension_safety_contract_invalid")
    return result

class OofMaterializeRequest(BaseModel):
    cohort_id: str
    knowledge_cutoff_date: str
    manifest_path: str | None = None
    dry_run: bool = True
    confirm: bool = False
    promote: bool = True
    dispatch_full_fit: bool = False
    full_fit_poll_only: bool = False
    expected_producer_source_sha: str | None = None
    prediction_storage_mode: str = "gcs_indexed_v1"
    lifecycle_cadence: Literal["daily", "weekly", "monthly", "manual"] = "daily"
    forward_extension_manifest_path: str | None = None
    persist_forward_shadow_coverage: bool = False
    promote_exact_candidates: bool = False
    full_fit_producer: Literal["modal", "colab"] = "modal"


class OofRetentionArchiveRequest(BaseModel):
    cohort_ids: list[str]
    confirm: bool = False
    delete_hot: bool = False
    chunk_size: int = 2000
    delete_chunk_size: int = 5000


class OofStorageArchiveRequest(BaseModel):
    table: Literal['active8_oof_predictions', 'allocator_ev_oof_snapshots', 'l4_oof_predictions']
    cohort_id: str = Field(min_length=1, max_length=500)
    cutoff_date: str
    after_rowid: int = Field(default=0, ge=0)
    limit: int = Field(default=250, ge=1, le=250)
    confirm: bool = False


_ACTIVE8_TREE_MODELS = {"LightGBM", "XGBoost", "ExtraTrees"}
_ACTIVE8_LIFECYCLE_MODELS = {"GNN", "TabM", "PatchTST", "iTransformer", "ALSTM", "ModernNCA", "MASTER"}
_ACTIVE8_FULL_FIT_MODELS = _ACTIVE8_TREE_MODELS | _ACTIVE8_LIFECYCLE_MODELS | {"DLinear"}


def _slot_ordered(names) -> list[str]:
    from services.alpha_model_roster import LEGACY_MODELS, r33_slot_order
    names = set(names)
    if "DLinear" in names:
        return [name for name in LEGACY_MODELS if name in names]
    # Families in slot order, then servable challengers (N13); an unknown name raises.
    return list(r33_slot_order(names))


def build_oof_full_fit_feature_consensus(manifest: dict[str, Any]) -> dict[str, Any]:
    """Build a deterministic majority-vote tree feature set from outer OOF folds."""

    from services.active8_release_model_profiles import TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA
    full137 = manifest.get("model_profile_schema_version") in {TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA, *PROFILES131}
    aggregate = manifest.get("aggregate") if isinstance(manifest.get("aggregate"), dict) else {}
    expected_folds = int(aggregate.get("oof_ready_folds") or 0)
    fold_features: list[tuple[str, list[str]]] = []
    for window in sorted(
        (row for row in (manifest.get("windows") or []) if isinstance(row, dict)),
        key=lambda row: int(row.get("window_id") or 0),
    ):
        feature_pool = (
            (window.get("fs_result") or {}).get("feature_pool")
            if isinstance(window.get("fs_result"), dict)
            else {}
        )
        active = sorted({str(name) for name in ((feature_pool or {}).get("tree_active") or []) if str(name)})
        if full137 and (len(active) != feature_count(cohort_semantic(manifest)) or (window.get("fs_result") or {}).get("selection_method") != ("predeclared_full131" if cohort_semantic(manifest) == FEATURE131_SEMANTIC else "predeclared_full137")):
            return {"status": "blocked", "reason": "predeclared_full137_fold_evidence_invalid"}
        if active:
            fold_features.append((f"w{int(window.get('window_id') or 0)}", active))

    if expected_folds < OOF_PROMOTION_MIN_FOLDS or len(fold_features) != expected_folds:
        return {
            "status": "blocked",
            "reason": "outer_fold_feature_evidence_incomplete",
            "expected_folds": expected_folds,
            "observed_folds": len(fold_features),
        }
    if cohort_semantic(manifest) == FEATURE131_SEMANTIC and any(features != sorted(FEATURES131) for _, features in fold_features):
        return {"status": "blocked", "reason": "predeclared_full135_inventory_invalid"}
    if full137 and any(features != fold_features[0][1] for _, features in fold_features):
        return {"status": "blocked", "reason": "predeclared_full137_inventory_changed"}
    min_votes = len(fold_features) if full137 else len(fold_features) // 2 + 1
    votes: dict[str, int] = {}
    for _, features in fold_features:
        for feature in features:
            votes[feature] = votes.get(feature, 0) + 1
    selected = sorted(feature for feature, count in votes.items() if count >= min_votes)
    if len(selected) < 10:
        return {
            "status": "blocked",
            "reason": "outer_fold_feature_consensus_too_small",
            "expected_folds": expected_folds,
            "observed_folds": len(fold_features),
            "selected_count": len(selected),
        }

    artifact = {
        "schema_version": "active8-oof-full-fit-feature-consensus-v1",
        "status": "ready",
        "cohort_id": str(manifest.get("cohort_id") or ""),
        "source_manifest_checksum": str(manifest.get("manifest_checksum") or ""),
        "target_semantic_version": str(manifest.get("target_semantic_version") or ""),
        "selection_method": ("predeclared_full131" if cohort_semantic(manifest) == FEATURE131_SEMANTIC else "predeclared_full137") if full137 else "outer_fold_majority_vote",
        "fold_count": len(fold_features),
        "min_votes": min_votes,
        "fold_ids": [fold_id for fold_id, _ in fold_features],
        "feature_votes": dict(sorted(votes.items())),
        "tree_active": selected,
        "active": selected,
        "selected_count": len(selected),
    }
    artifact["artifact_checksum"] = hashlib.sha256(
        json.dumps(artifact, sort_keys=True).encode("utf-8")
    ).hexdigest()
    return artifact
def _chronological_oof_windows(windows: Any) -> bool:
    if not isinstance(windows, list) or len(windows) < 5:
        return False
    prior_test_end = ""
    seen_ids: set[str] = set()
    for window in windows:
        if not isinstance(window, dict):
            return False
        train_range = window.get("train_range")
        test_range = window.get("test_range")
        raw_window_id = window.get("window_id")
        window_id = "" if raw_window_id is None else str(raw_window_id)
        if (
            not window_id
            or window_id in seen_ids
            or not isinstance(train_range, list)
            or len(train_range) != 2
            or not isinstance(test_range, list)
            or len(test_range) != 2
        ):
            return False
        train_start, train_end = map(str, train_range)
        test_start, test_end = map(str, test_range)
        if not (train_start <= train_end < test_start <= test_end):
            return False
        if prior_test_end and prior_test_end >= test_start:
            return False
        seen_ids.add(window_id)
        prior_test_end = test_end
    return True


def build_oof_full_fit_dispatch_plan(manifest: dict[str, Any], *, release_models=None) -> dict[str, Any]:
    """release_models is the roster S the caller selected from the cohort's candidates
    (ROSTER-MANIFEST); omitted, the profile's whole candidate set trains. Only S needs outer-OOF
    evidence and only S is fit; a deselected candidate is reported, never fit or required."""
    aggregate = manifest.get("aggregate") if isinstance(manifest.get("aggregate"), dict) else {}
    evidence_by_model = (
        aggregate.get("per_model_promotion_evidence")
        if isinstance(aggregate.get("per_model_promotion_evidence"), dict)
        else {}
    )
    from services.alpha_model_roster import (
        R33_CHALLENGER_BASE,
        is_r33_training_model_set,
        model_order,
    )
    from services.active8_release_model_profiles import (
        MODEL_PROFILE_SCHEMA_VERSION, challenger_profiles, model_profiles)
    profile_schema = manifest.get("model_profile_schema_version") or MODEL_PROFILE_SCHEMA_VERSION
    from services.active8_release_training_contract import release_challenger_models, release_roster
    profiles = model_profiles(schema_version=profile_schema)
    cohort_raw = manifest.get("model_set")
    cohort_tuple = tuple(cohort_raw) if isinstance(cohort_raw, (list, tuple)) else ()
    cohort_set = set(cohort_tuple)
    challenger_pool = challenger_profiles(schema_version=profile_schema)
    if profile_schema == R33_PROFILE:
        # Any valid non-empty R33_MODELS subset cohort (historical 7/8/core4 or R33_FAMILY_DISABLED
        # over any proper subset of R33_MODELS, Card #865 / TY-11) full-fits only families present
        # in its own cohort model_set plus eligible challengers.
        if "model_set" in manifest and cohort_raw is not None:
            if not is_r33_training_model_set(cohort_raw) or not cohort_set <= set(profiles):
                raise ValueError("oof_full_fit_roster_profile_mismatch")
            prior_roster = cohort_set < set(profiles)
            candidate_order = cohort_tuple
        else:
            prior_roster = False
            candidate_order = model_order(profiles, complete=True)
        candidate_models = set(candidate_order)
        if release_models is None:
            release_order = candidate_order
        else:
            release_order = release_roster(profiles, list(release_models), challengers=challenger_pool)
            selected_families = {name for name in release_order if name not in R33_CHALLENGER_BASE}
            if not selected_families <= candidate_models:
                raise ValueError("release_training_roster_not_a_candidate_subset")
    else:
        prior_roster = False
        candidate_models = set(model_order(profiles, complete=True))
        if manifest.get("model_set") and cohort_set != candidate_models:
            raise ValueError("oof_full_fit_roster_profile_mismatch")
        release_order = release_roster(profiles, None if release_models is None else list(release_models),
                                       challengers=challenger_pool)
    expected_models = set(release_order)
    challenger_models = list(release_challenger_models(release_order))
    deselected_models = sorted(candidate_models - expected_models)
    release_models = sorted(expected_models)
    # N13: a servable challenger in S carries the same outer-OOF evidence as a family, from the
    # cohort aggregate's own key (modal_app walk-forward aggregate); a family's evidence is untouched.
    challenger_evidence = (
        aggregate.get("challenger_promotion_evidence")
        if isinstance(aggregate.get("challenger_promotion_evidence"), dict)
        else {}
    )
    evidence_by_model = {
        **evidence_by_model,
        **{name: challenger_evidence[name] for name in challenger_models if name in challenger_evidence},
    }
    requested_promotion_models = sorted([
        *(str(name) for name in (aggregate.get("full_fit_eligible_models") or [])),
        *(name for name in challenger_models
          if isinstance(challenger_evidence.get(name), dict) and challenger_evidence[name].get("decision") == "PASS"),
    ])
    unknown = sorted(set(requested_promotion_models) - candidate_models - set(challenger_models))
    promotion_eligible_models = sorted([
        name
        for name in requested_promotion_models
        if name in expected_models
        and isinstance(evidence_by_model.get(name), dict)
        and evidence_by_model[name].get("decision") == "PASS"
    ])
    evidence_missing = sorted(
        name for name in release_models
        if not isinstance(evidence_by_model.get(name), dict)
    )
    evidence_missing_or_failed = sorted(
        set(requested_promotion_models) - set(promotion_eligible_models) - set(unknown) - set(deselected_models)
    )
    # One release-evidence rule, shared with the roster's pre-seal check (release_evidence_gaps).
    from services.r33_roster_selection import release_evidence_gap
    invalid_outer_evidence = sorted(
        name
        for name in release_models
        if isinstance(evidence_by_model.get(name), dict)
        and release_evidence_gap(evidence_by_model[name], OOF_PROMOTION_MIN_FOLDS) is not None
    )
    window_rows = manifest.get("windows") if isinstance(manifest.get("windows"), list) else []
    chronological_windows = _chronological_oof_windows(window_rows)
    promotion_evidence: dict[str, dict[str, Any]] = {}
    for name in release_models:
        evidence = dict(evidence_by_model.get(name) or {})
        if not evidence:
            continue
        evidence["validation_design"] = {
            "schema_version": "active8-oof-validation-design-v1",
            "chronological": chronological_windows,
            "refit_each_fold": True,
            "refit_inside_test": False,
            "purge_horizon_sessions": 5,
            "fold_count": len(window_rows),
            "window_ids": [str(window.get("window_id")) for window in window_rows],
        }
        promotion_evidence[name] = evidence

    tree_models = sorted(_ACTIVE8_TREE_MODELS & expected_models)
    from services.active8_release_training_contract import release_execution_scope
    release_groups, release_targets = release_execution_scope(expected_models)
    train_groups = list(release_groups)
    lifecycle_targets = sorted(release_targets)
    feature_consensus = build_oof_full_fit_feature_consensus(manifest)
    feature_lineage_ready = feature_consensus.get("status") == "ready"
    prep = manifest.get("prep_manifest") if isinstance(manifest.get("prep_manifest"), dict) else {}
    prep_producer_source_sha = str(prep.get("producer_source_sha") or "").strip().lower()
    prep_lineage_ready = (
        manifest.get("schema_version") == "active8-oof-cohort-manifest-v5"
        and prep.get("schema_version") == "active8-canonical-adjusted-prep-v3"
        and len(str(prep.get("manifest_checksum") or "")) == 64
        and prep.get("feature_semantic_version") == cohort_semantic(manifest)
        and prep.get("feature_imputation_semantic") == OOF_FEATURE_IMPUTATION_SEMANTIC_VERSION
        and len(prep_producer_source_sha) == 40
        and all(char in "0123456789abcdef" for char in prep_producer_source_sha)
        and prep.get("target_semantic_version") == manifest.get("target_semantic_version")
        and float(prep.get("roundtrip_cost_bps") or 0.0) == 18.0
        and int(prep.get("batch_count") or 0) > 0
    )
    sequence = manifest.get("sequence_manifest") if isinstance(manifest.get("sequence_manifest"), dict) else {}
    sequence_checksums = sequence.get("batch_checksums") or {}
    sequence_lineage_ready = (
        len(str(sequence.get("artifact_checksum") or "")) == 64
        and sequence.get("contract") == "sequence_records_v3"
        and sequence.get("target_semantic_version") == manifest.get("target_semantic_version")
        and int(sequence.get("batch_count") or 0) > 0
        and len(sequence_checksums) == int(sequence.get("batch_count") or 0)
        and all(len(str(value or "")) == 64 for value in sequence_checksums.values())
    )
    status = (
        "ready"
        if (
            not evidence_missing
            and not invalid_outer_evidence
            and chronological_windows
            and prep_lineage_ready
            and sequence_lineage_ready
            and feature_lineage_ready
        )
        else "blocked"
    )
    if evidence_missing:
        reason = "release_model_oof_evidence_missing"
    elif invalid_outer_evidence:
        reason = "release_model_outer_oof_invalid"
    elif not prep_lineage_ready or not sequence_lineage_ready:
        reason = "immutable_oof_input_lineage_missing"
    elif not feature_lineage_ready:
        reason = "outer_fold_feature_consensus_missing"
    elif not chronological_windows:
        reason = "chronological_oof_windows_invalid"
    else:
        reason = "eight_model_release_ready"
    return {
        "status": status,
        "reason": reason,
        "prep_lineage_ready": prep_lineage_ready,
        "sequence_lineage_ready": sequence_lineage_ready,
        "feature_lineage_ready": feature_lineage_ready,
        "feature_consensus": feature_consensus,
        "sequence_manifest": sequence,
        "prep_manifest": prep,
        "release_models": release_models,
        **({"deselected_models": deselected_models} if deselected_models else {}),
        **({"challenger_models": challenger_models} if challenger_models else {}),
        **({"cohort_model_set": sorted(cohort_set)} if prior_roster else {}),
        "model_profile_schema_version":profile_schema,
        "promotion_eligible_models": promotion_eligible_models,
        "tree_models": tree_models,
        "train_model_groups": train_groups,
        "artifact_lifecycle_targets": lifecycle_targets,
        "promotion_evidence": promotion_evidence,
        "blocked_models": aggregate.get("full_fit_blocked_models") or {},
        "unknown_models": unknown,
        "evidence_missing": evidence_missing,
        "invalid_outer_evidence": invalid_outer_evidence,
        "evidence_missing_or_failed": evidence_missing_or_failed,
        "chronological_windows": chronological_windows,
        "folds": int(aggregate.get("oof_ready_folds") or 0),
    }

def _repair_completed_oof_registry_owner(
    *,
    payload_summary: Any,
    expected_run_id: str,
    expected_cohort_id: str,
    expected_manifest_checksum: str,
    expected_knowledge_cutoff_date: str,
    expected_models: list[str],
    expected_promotion_models: list[str],
) -> dict[str, Any]:
    """Rebind completed OOF artifacts to their checksum-bound lifecycle owner."""
    from services.model_artifact_registry import (
        build_artifact_records_from_retrain_followup,
        hydrate_retrain_followup_artifact_metadata,
        upsert_artifact_records,
    )

    try:
        payload = json.loads(payload_summary) if isinstance(payload_summary, str) else dict(payload_summary or {})
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        return {"status": "rejected", "reason": "callback_payload_invalid", "error": str(exc)}

    resume = payload.get("oof_lifecycle_resume")
    resume = resume if isinstance(resume, dict) else {}
    identity = {
        "run_id": str(payload.get("run_id") or ""),
        "status": str(payload.get("status") or "").lower(),
        "schema_version": str(resume.get("schema_version") or ""),
        "cohort_id": str(resume.get("cohort_id") or ""),
        "source_manifest_checksum": str(resume.get("source_manifest_checksum") or ""),
        "knowledge_cutoff_date": str(resume.get("knowledge_cutoff_date") or ""),
    }
    expected_identity = {
        "run_id": expected_run_id,
        "status": "completed",
        "schema_version": "active8-oof-lifecycle-resume-v1",
        "cohort_id": expected_cohort_id,
        "source_manifest_checksum": expected_manifest_checksum,
        "knowledge_cutoff_date": expected_knowledge_cutoff_date,
    }
    mismatches = {
        key: {"expected": expected, "actual": identity.get(key)}
        for key, expected in expected_identity.items()
        if identity.get(key) != expected
    }
    eligible_models = sorted({str(name) for name in payload.get("promotion_eligible_models") or [] if str(name)})
    expected_model_set = sorted({str(name) for name in expected_models if str(name)})
    expected_eligible_set = sorted({str(name) for name in expected_promotion_models if str(name)})
    if eligible_models != expected_eligible_set:
        mismatches["promotion_eligible_models"] = {
            "expected": expected_eligible_set,
            "actual": eligible_models,
        }
    if mismatches:
        return {
            "status": "rejected",
            "reason": "callback_lifecycle_identity_mismatch",
            "mismatches": mismatches,
        }

    hydrated = hydrate_retrain_followup_artifact_metadata(payload)
    records = build_artifact_records_from_retrain_followup(hydrated)
    by_model = {
        str(record.get("model_name") or ""): record
        for record in records
        if str(record.get("model_name") or "") in expected_model_set
    }
    missing = sorted(set(expected_model_set) - set(by_model))
    wrong_owner = sorted(
        model_name for model_name, record in by_model.items()
        if str(record.get("training_run_id") or "") != expected_run_id
    )
    if missing or wrong_owner:
        return {
            "status": "rejected",
            "reason": "callback_artifact_contract_incomplete",
            "missing_models": missing,
            "wrong_owner_models": wrong_owner,
        }

    write_result = upsert_artifact_records([by_model[name] for name in expected_model_set])
    if write_result.get("errors") or int(write_result.get("written") or 0) != len(expected_model_set):
        return {
            "status": "error",
            "reason": "registry_owner_repair_write_failed",
            "write_result": write_result,
        }
    return {
        "status": "repaired",
        "run_id": expected_run_id,
        "models": expected_model_set,
        "written": int(write_result.get("written") or 0),
    }

def _select_oof_full_fit_source_rows(
    registry_rows: list[dict[str, Any]],
    release_models: list[str],
) -> dict[str, dict[str, Any]]:
    expected = set(release_models)
    source_by_model: dict[str, dict[str, Any]] = {}
    for source_row in registry_rows:
        model_name = str(source_row.get("model_name") or "")
        if (
            model_name not in expected
            or str(source_row.get("candidate_type") or "") != "oof_full_fit_release"
        ):
            continue
        if model_name in source_by_model:
            raise RuntimeError(f"duplicate_oof_full_fit_source:{model_name}")
        source_by_model[model_name] = source_row
    return source_by_model

def _oof_release_registry_matches_active_policy(
    release_registry: dict[str, Any] | None,
) -> bool:
    registry = release_registry if isinstance(release_registry, dict) else {}
    ensemble = registry.get("ensemble_candidate") if isinstance(registry.get("ensemble_candidate"), dict) else {}
    return bool(
        registry.get("status") == "materialized"
        and registry.get("calibration_purge_policy") == "label_known_before_validation_start"
        and registry.get("selection_method") == "learned_chronological_oof_ensemble"
        and registry.get("validation_schema_version") == "active8-oof-ensemble-validation-v1"
        and ensemble.get("status") == "persisted"
        and str(ensemble.get("artifact_id") or "").startswith("active8-ensemble:")
        and len(str(ensemble.get("payload_checksum") or "")) == 64
    )


def _oof_release_registry_is_terminal_validation_blocked(
    release_registry: dict[str, Any] | None,
) -> bool:
    registry = release_registry if isinstance(release_registry, dict) else {}
    validation = registry.get("validation") if isinstance(registry.get("validation"), dict) else {}
    failed_gates = validation.get("failed_gates")
    return bool(
        registry.get("status") == "blocked"
        and registry.get("reason") == "active8_ensemble_validation_failed"
        and registry.get("retry_required") is False
        and validation.get("schema_version") == "active8-oof-ensemble-validation-v1"
        and validation.get("decision") == "FAIL"
        and isinstance(failed_gates, list) and bool(failed_gates)
    )


def _reconcile_tabm_oof_feature_semantic_metadata(
    metadata: dict[str, Any],
    *,
    manifest: dict[str, Any],
) -> dict[str, Any]:
    """Recover a missing TabM semantic only from its immutable OOF snapshot binding."""

    reconciled = dict(metadata)
    current_semantic = str(reconciled.get("feature_semantic_version") or "").strip()
    current_imputation = str(reconciled.get("feature_imputation_semantic") or "").strip()
    if current_semantic or current_imputation:
        if (
            current_semantic != cohort_semantic(manifest)
            or current_imputation != OOF_FEATURE_IMPUTATION_SEMANTIC_VERSION
        ):
            raise RuntimeError("TabM:oof_release_feature_semantic_mismatch")
        return reconciled

    prep = manifest.get("prep_manifest") if isinstance(manifest.get("prep_manifest"), dict) else {}
    manifest_checksum = str(manifest.get("manifest_checksum") or "").strip().lower()
    cohort_id = str(manifest.get("cohort_id") or "").strip()
    prep_checksum = str(prep.get("manifest_checksum") or "").strip().lower()
    prep_source_sha = str(prep.get("producer_source_sha") or "").strip().lower()
    attestation = (
        reconciled.get("model_training_config_attestation")
        if isinstance(reconciled.get("model_training_config_attestation"), dict)
        else {}
    )
    input_lineage = (
        attestation.get("input_lineage")
        if isinstance(attestation.get("input_lineage"), dict)
        else {}
    )
    model_spec = (
        attestation.get("model_spec")
        if isinstance(attestation.get("model_spec"), dict)
        else {}
    )
    expected_snapshot_id = f"oof_full_fit:{cohort_id}:{manifest_checksum}"
    valid = (
        prep.get("feature_semantic_version") == cohort_semantic(manifest)
        and prep.get("feature_imputation_semantic") == OOF_FEATURE_IMPUTATION_SEMANTIC_VERSION
        and len(manifest_checksum) == 64
        and len(prep_checksum) == 64
        and len(prep_source_sha) == 40
        and attestation.get("dataset_snapshot_schema_version")
        == "active8-oof-full-fit-prep-lineage-v2"
        and attestation.get("dataset_snapshot_id") == expected_snapshot_id
        and input_lineage.get("source_cohort_id") == cohort_id
        and input_lineage.get("source_manifest_checksum") == manifest_checksum
        and input_lineage.get("prep_manifest_checksum") == prep_checksum
        and input_lineage.get("prep_producer_source_sha") == prep_source_sha
        and model_spec.get("family") == "tabular_neural"
        and model_spec.get("feature_schema") == "formal137_selected_tabular_v1"
        and model_spec.get("trainer") == "tabm_artifact"
    )
    if not valid:
        raise RuntimeError("TabM:oof_release_feature_semantic_attestation_invalid")

    reconciled["feature_semantic_version"] = cohort_semantic(manifest)
    reconciled["feature_imputation_semantic"] = OOF_FEATURE_IMPUTATION_SEMANTIC_VERSION
    reconciled["feature_semantic_attestation"] = {
        "schema_version": "active8-oof-feature-semantic-attestation-v1",
        "source": "immutable_oof_snapshot_binding",
        "cohort_id": cohort_id,
        "source_manifest_checksum": manifest_checksum,
        "prep_manifest_checksum": prep_checksum,
        "prep_producer_source_sha": prep_source_sha,
    }
    return reconciled


def _materialize_completed_oof_release_aliases(
    *,
    manifest: dict[str, Any],
    registry_rows: list[dict[str, Any]],
    expected_run_id: str,
    knowledge_cutoff_date: str,
    lifecycle_cadence: str,
    release_models: list[str],
    bucket: object | None = None,
) -> dict[str, Any]:
    from services.r33_roster_selection import release_evidence_gap
    from services.active8_ensemble_artifact import (
        Active8EnsembleValidationError,
        build_active8_ensemble_artifact,
    )
    from services.active8_ensemble_repository import (
        persist_active8_ensemble_candidate,
        persist_active8_ensemble_validation_attempt,
    )
    from services.active8_oof_cohort_materializer import load_oof_prediction_rows
    from services.model_artifact_registry import ACTIVE8_TARGET_SEMANTIC_VERSION, upsert_artifact_record

    windows = manifest.get("windows") if isinstance(manifest.get("windows"), list) else []
    checksum = str(manifest.get("manifest_checksum") or "")
    cohort_id = str(manifest.get("cohort_id") or "")
    target_semantic = str(manifest.get("target_semantic_version") or "")
    chronological = (
        manifest.get("schema_version") == "active8-oof-cohort-manifest-v5"
        and len(checksum) == 64
        and bool(cohort_id)
        and target_semantic == ACTIVE8_TARGET_SEMANTIC_VERSION
        and (manifest.get("prep_manifest") or {}).get("feature_semantic_version") == cohort_semantic(manifest)
        and (manifest.get("prep_manifest") or {}).get("feature_imputation_semantic") == OOF_FEATURE_IMPUTATION_SEMANTIC_VERSION
        and len(str((manifest.get("prep_manifest") or {}).get("producer_source_sha") or "")) == 40
        and all(
            char in "0123456789abcdef"
            for char in str((manifest.get("prep_manifest") or {}).get("producer_source_sha") or "").lower()
        )
        and _chronological_oof_windows(windows)
    )
    if not chronological:
        raise RuntimeError("oof_release_alias_manifest_contract_invalid")
    if bucket is None:
        raise RuntimeError("active8_ensemble_archive_bucket_missing")

    prediction_rows = load_oof_prediction_rows(manifest, bucket=bucket)
    source_by_model = _select_oof_full_fit_source_rows(registry_rows, release_models)
    written: list[str] = []
    individual_oof_decisions: dict[str, str] = {}
    errors: list[str] = []
    normalized_sources: dict[str, dict[str, Any]] = {}
    for model_name in release_models:
        source_row = source_by_model.get(model_name)
        if source_row is None:
            errors.append(f"{model_name}:oof_release_source_missing")
            continue
        row = dict(source_row)
        offline = row.get("offline_evidence_json")
        if isinstance(offline, str):
            offline = json.loads(offline)
        offline = dict(offline or {})
        registration = dict(offline.get("registration") or {})
        evidence = dict(registration.get("oof_promotion_evidence") or {})
        metadata = dict(registration.get("metadata") or {})
        if model_name == "TabM":
            metadata = _reconcile_tabm_oof_feature_semantic_metadata(
                metadata,
                manifest=manifest,
            )
            registration["metadata"] = metadata
        checksum_value = str(row.get("checksum") or registration.get("checksum") or "")
        version = str(row.get("version") or "")
        valid = (
            str(row.get("training_run_id") or "") == expected_run_id
            and str(row.get("artifact_id") or "") == f"{model_name}:{version}:oof_full_fit_release"
            and str(row.get("state") or "") not in {"registration_failed", "rejected"}
            # The release-evidence rule (release_evidence_gap) plus this row's recorded decision.
            and release_evidence_gap(evidence, OOF_PROMOTION_MIN_FOLDS) is None
            and evidence.get("decision") in {"PASS", "FAIL"}
            and isinstance(evidence.get("passed"), bool)
            and str(metadata.get("target_semantic_version") or "") == target_semantic
            and checksum_value.startswith("sha256:")
            and len(checksum_value.removeprefix("sha256:")) == 64
            and bool(str(row.get("artifact_path") or ""))
            and bool(str(row.get("metadata_path") or ""))
        )
        if not valid:
            errors.append(f"{model_name}:oof_release_source_invalid")
            continue
        evidence["validation_design"] = {
            "schema_version": "active8-oof-validation-design-v1",
            "chronological": True,
            "refit_each_fold": True,
            "refit_inside_test": False,
            "purge_horizon_sessions": 5,
            "fold_count": len(windows),
            "window_ids": [str(window.get("window_id")) for window in windows],
        }
        registration["oof_promotion_evidence"] = evidence
        registration["ensemble_base_role"] = {
            "schema_version": "active8-ensemble-base-role-v1",
            "role": "learned_ensemble_feature",
            "individual_performance_selects_weight": False,
            "serving_requires_atomic_bundle": True,
        }
        registration["oof_lifecycle_resume"] = {
            "schema_version": "active8-oof-lifecycle-resume-v1",
            "cohort_id": cohort_id,
            "source_manifest_checksum": checksum,
            "knowledge_cutoff_date": knowledge_cutoff_date,
            "cadence": lifecycle_cadence,
        }
        offline["registration"] = registration
        row["offline_evidence_json"] = json.dumps(offline, sort_keys=True)
        row["promotion_decision"] = "awaiting_active8_ensemble_bundle"
        row["approval_state"] = "not_required"
        upsert_artifact_record(row)
        written.append(str(row["artifact_id"]))
        individual_oof_decisions[model_name] = str(evidence.get("decision") or "")
        normalized_sources[model_name] = row

    if errors or len(written) != len(release_models):
        raise RuntimeError("oof_release_bundle_incomplete:" + ",".join(errors or [f"written={len(written)} expected={len(release_models)}"]))
    try:
        ensemble_payload = build_active8_ensemble_artifact(
            prediction_rows,
            base_artifacts=normalized_sources,
            cohort_id=cohort_id,
            source_manifest_checksum=checksum,
            knowledge_cutoff_date=knowledge_cutoff_date,
        )
    except Active8EnsembleValidationError as exc:
        validation_attempt = persist_active8_ensemble_validation_attempt(
            exc.validation,
            base_artifacts=normalized_sources,
            cohort_id=cohort_id,
            training_run_id=expected_run_id,
            knowledge_cutoff_date=knowledge_cutoff_date,
            source_manifest_checksum=checksum,
        )
        return {
            "status": "blocked",
            "reason": "active8_ensemble_validation_failed",
            "retry_required": False,
            "candidate_type": "oof_full_fit_release",
            "written": len(written),
            "artifact_ids": written,
            "individual_oof_decisions": individual_oof_decisions,
            "cohort_id": cohort_id,
            "manifest_checksum": checksum,
            "validation_schema_version": "active8-oof-ensemble-validation-v1",
            "calibration_purge_policy": "label_known_before_validation_start",
            "selection_method": "learned_chronological_oof_ensemble",
            "selection_policy_version": "active8-ensemble-conformal-isotonic-v1",
            "validation": exc.validation,
            "validation_attempt": validation_attempt,
            "ensemble_candidate": None,
        }
    ensemble_candidate = persist_active8_ensemble_candidate(
        ensemble_payload,
        training_run_id=expected_run_id,
        bucket=bucket,
    )
    validation = ensemble_payload['validation']
    validation_attempt = None
    if validation['decision'] == 'FAIL':
        validation_attempt = persist_active8_ensemble_validation_attempt(
            validation,
            base_artifacts=normalized_sources,
            cohort_id=cohort_id,
            training_run_id=expected_run_id,
            knowledge_cutoff_date=knowledge_cutoff_date,
            source_manifest_checksum=checksum,
        )
    return {
        "status": "materialized",
        "completion_scope": "candidate_registration",
        "validation": validation,
        "validation_attempt": validation_attempt,
        "production_effect": False,
        "candidate_type": "oof_full_fit_release",
        "written": len(written),
        "artifact_ids": written,
        "individual_oof_decisions": individual_oof_decisions,
        "cohort_id": cohort_id,
        "manifest_checksum": checksum,
        "validation_schema_version": "active8-oof-ensemble-validation-v1",
        "calibration_purge_policy": "label_known_before_validation_start",
        "selection_method": "learned_chronological_oof_ensemble",
        "selection_policy_version": "active8-ensemble-conformal-isotonic-v1",
        "ensemble_candidate": ensemble_candidate,
    }

async def dispatch_oof_full_fit_training(
    *,
    manifest: dict[str, Any],
    knowledge_cutoff_date: str,
    bucket: Any,
    lifecycle_cadence: str,
    allow_new_dispatch: bool = True,
    signal_date_max: str | None = None,
    candidate_only: bool = False,
    pit_certification: dict[str, Any] | None = None,
    release_models=None,
    selection_stamp: dict[str, Any] | None = None,
    full_fit_producer: Literal["modal", "colab"] | None = None,
    deployment_epochs: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    from services.external_producer import (
        full_fit_terminal_path,
        inspect_external_heartbeat,
        validate_external_producer_scope,
        validate_producer_mode,
    )

    try:
        effective_producer = validate_producer_mode(
            full_fit_producer if full_fit_producer is not None else "modal",
            field_name="full_fit_producer",
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    plan = (build_oof_full_fit_dispatch_plan(manifest) if release_models is None
            else build_oof_full_fit_dispatch_plan(manifest, release_models=release_models))
    if effective_producer != "modal":
        try:
            plan_profile = plan.get("model_profile_schema_version") or manifest.get("model_profile_schema_version")
            validate_external_producer_scope(
                full_fit_producer=effective_producer,
                model_profile_schema_version=plan_profile,
                cadence=lifecycle_cadence,
                require_monthly=True,
            )
            if manifest.get("model_profile_schema_version"):
                validate_external_producer_scope(
                    full_fit_producer=effective_producer,
                    model_profile_schema_version=manifest.get("model_profile_schema_version"),
                    cadence=lifecycle_cadence,
                    require_monthly=True,
                )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
    if plan["status"] != "ready":
        return plan

    from services import r33_full_fit_epochs
    resolved_deployment_epochs: dict[str, dict[str, Any]] | None = None
    if r33_full_fit_epochs.applicable_aliases(plan["release_models"]):
        epoch_min_folds = max(
            int(OOF_PROMOTION_MIN_FOLDS),
            int(_oof_training_min_folds(str(plan.get("model_profile_schema_version") or manifest.get("model_profile_schema_version") or R33_PROFILE))),
        )
        recomputed = await asyncio.to_thread(
            r33_full_fit_epochs.resolve_fold_early_stop_epochs,
            manifest,
            plan["release_models"],
            r33_full_fit_epochs.bucket_json_reader(bucket),
            min_folds=epoch_min_folds,
        )
        if deployment_epochs is not None and deployment_epochs != recomputed:
            raise ValueError("r33_full_fit_epochs_dispatch_mismatch")
        resolved_deployment_epochs = recomputed
    elif deployment_epochs:
        raise ValueError("r33_full_fit_epochs_unexpected")

    def _registry_complete(registry: dict[str, Any] | None) -> bool:
        if candidate_only:
            from services.r33_monthly_lifecycle import candidate_registry_complete
            return candidate_registry_complete(registry, plan["release_models"])
        return _oof_release_registry_matches_active_policy(registry)

    def _release_registry(rows: list[dict[str, Any]], run_id: str) -> dict[str, Any]:
        if candidate_only:
            # Seven independent candidates for Wei; no learned ensemble or alias rows.
            from services.r33_monthly_lifecycle import register_candidates
            return register_candidates(rows, release_models=plan["release_models"], expected_run_id=run_id,
                                       selection_stamp=selection_stamp,
                                       deployment_epochs=resolved_deployment_epochs,
                                       bucket=bucket)
        return _materialize_completed_oof_release_aliases(
            manifest=manifest,
            registry_rows=rows,
            expected_run_id=run_id,
            knowledge_cutoff_date=knowledge_cutoff_date,
            lifecycle_cadence=lifecycle_cadence,
            release_models=plan["release_models"],
            bucket=bucket,
        )

    cohort_id = str(manifest.get("cohort_id") or "")
    feature_pool_contract: dict[str, Any] = {}
    # A release roster without trees still binds the outer-fold consensus pool: the prep-lineage
    # snapshot (and so the release contract) carries its checksum whatever the roster is.
    if plan["tree_models"] or plan.get("feature_lineage_ready"):
        feature_consensus = dict(plan.get("feature_consensus") or {})
        feature_pool_path = (
            f"walk_forward/oof_cohorts/{cohort_id}/full_fit/feature_pool.json"
        )
        await asyncio.to_thread(
            lambda: bucket.blob(feature_pool_path).upload_from_string(
                json.dumps(feature_consensus, sort_keys=True),
                content_type="application/json",
            )
        )
        feature_pool_contract = {
            "path": feature_pool_path,
            "artifact_checksum": feature_consensus["artifact_checksum"],
            "selected_count": feature_consensus["selected_count"],
            "fold_count": feature_consensus["fold_count"],
            "min_votes": feature_consensus["min_votes"],
        }
    receipt_path = (
        f"walk_forward/oof_cohorts/{cohort_id}/full_fit/"
        f"{knowledge_cutoff_date}.json"
    )
    def _load_receipt_blob_sync():
        nonlocal plan, receipt_path, knowledge_cutoff_date
        rb = bucket.blob(receipt_path)
        rc: dict[str, Any] = {}
        if not rb.exists():
            prior_path = find_prior_full_fit_receipt(
                bucket=bucket, manifest=manifest, plan=plan, cutoff=knowledge_cutoff_date,
                pit_certification_sha256=pit_sha,
            )
            if prior_path:
                # Re-enter the normal owner/poll/validation path with its original
                # cutoff. Do not relabel old evidence as newly matured evidence.
                plan = {**plan, "requested_knowledge_cutoff_date": knowledge_cutoff_date,
                        "reused_full_fit_inputs": True, "input_identity": input_identity}
                receipt_path = prior_path
                rb = bucket.blob(receipt_path)
                knowledge_cutoff_date = prior_path.rsplit('/', 1)[-1].removesuffix('.json')
        if rb.exists():
            rc = json.loads(rb.download_as_text())
        return rb, rc

    from services.active8_full_fit_reuse import find_prior_full_fit_receipt, full_fit_input_identity

    input_identity = full_fit_input_identity(manifest, plan)
    # A full fit reports the PIT flag of the receipt it was dispatched with (C28-02 §4.4).
    pit_sha = (pit_certification or {}).get("receipt_sha256") or None
    receipt_blob, receipt = await asyncio.to_thread(_load_receipt_blob_sync)
    abandoned_prior_run_id: str | None = None
    if receipt and receipt.get("status") == "external_abandoned":
        if not allow_new_dispatch or effective_producer != "modal":
            return {
                **plan,
                **receipt,
                "status": "blocked",
                "reason": "full_fit_external_abandoned",
                "retry_required": False,
                "receipt_path": receipt_path,
                "training_dispatched": False,
            }
        # D11 rollback: an explicitly abandoned external receipt may be replaced
        # by a fresh Modal dispatch when allow_new_dispatch=True.
        abandoned_prior_run_id = str(receipt.get("run_id") or "") or None
        receipt = {}
    if receipt:
        if (receipt.get("pit_certification_sha256") or None) != pit_sha:
            return {**plan, "status": "blocked", "reason": "full_fit_pit_certification_mismatch",
                    "receipt_path": receipt_path, "training_dispatched": False}

    release_registry = (
        receipt.get("release_registry")
        if isinstance(receipt.get("release_registry"), dict)
        else {}
    )
    receipt_release_models = {
        str(model_name)
        for model_name in (receipt.get("release_models") or [])
        if str(model_name)
    }
    receipt_promotion_models = {
        str(model_name)
        for model_name in (receipt.get("promotion_eligible_models") or [])
        if str(model_name)
    }
    completed_receipt = (
        receipt.get("status") == "completed"
        and receipt.get("retry_required") is False
        and str(receipt.get("cohort_id") or "") == cohort_id
        and str(receipt.get("knowledge_cutoff_date") or "") == knowledge_cutoff_date
        and receipt_release_models == set(plan["release_models"])
        and receipt_promotion_models == set(plan["promotion_eligible_models"])
        and not receipt.get("missing_models")
        and not receipt.get("training_failed_models")
        and _registry_complete(release_registry)
    )
    artifact_states = (
        receipt.get("artifact_states")
        if isinstance(receipt.get("artifact_states"), dict)
        else {}
    )
    recoverable_retry_limit = (
        receipt.get("status") == "blocked"
        and receipt.get("reason") == "full_fit_retry_limit_reached"
        and str(receipt.get("cohort_id") or "") == cohort_id
        and str(receipt.get("knowledge_cutoff_date") or "") == knowledge_cutoff_date
        and receipt_release_models == set(plan["release_models"])
        and receipt_promotion_models == set(plan["promotion_eligible_models"])
        and not receipt.get("missing_models")
        and set(artifact_states) == set(plan["release_models"])
        and all(
            state in {"offline_failed", "offline_passed", "offline_strong_pass"}
            for state in artifact_states.values()
        )
        and _registry_complete(release_registry)
    )
    if recoverable_retry_limit:
        terminal_path = str(receipt.get("terminal_payload_path") or "")
        terminal_checksum = str(receipt.get("terminal_payload_checksum") or "")
        terminal_raw = (
            await asyncio.to_thread(lambda: bucket.blob(terminal_path).download_as_text())
            if terminal_path
            else ""
        )
        terminal_payload = json.loads(terminal_raw) if terminal_raw else {}
        recoverable_retry_limit = (
            bool(terminal_raw)
            and hashlib.sha256(terminal_raw.encode("utf-8")).hexdigest() == terminal_checksum
            and terminal_payload.get("status") == "completed"
            and str(terminal_payload.get("run_id") or "") == str(receipt.get("run_id") or "")
        )
    terminal_validation_blocked = (
        receipt.get("status") == "blocked"
        and (release_registry.get("validation") or {}).get("calibration_purge_policy")
        == "label_known_before_validation_start"
        and receipt.get("reason") == "active8_ensemble_validation_failed"
        and receipt.get("retry_required") is False
        and str(receipt.get("cohort_id") or "") == cohort_id
        and str(receipt.get("knowledge_cutoff_date") or "") == knowledge_cutoff_date
        and receipt_release_models == set(plan["release_models"])
        and receipt_promotion_models == set(plan["promotion_eligible_models"])
        and not receipt.get("missing_models")
        and not receipt.get("training_failed_models")
        and _oof_release_registry_is_terminal_validation_blocked(release_registry)
    )
    if terminal_validation_blocked:
        prior_run_id = str(receipt.get("run_id") or "")
        rows = await asyncio.to_thread(
            lambda: LEARNING_D1_CLIENT.query(
                """
                SELECT *
                FROM model_artifact_registry
                WHERE training_run_id = ?
                """,
                [prior_run_id],
            )
        )
        source_rows = _select_oof_full_fit_source_rows(rows, plan["release_models"])
        if set(source_rows) != set(plan["release_models"]):
            raise RuntimeError("active8_terminal_validation_projection_source_incomplete")
        tabm_row = source_rows.get("TabM")
        tabm_registration: dict[str, Any] = {}
        if isinstance(tabm_row, dict):
            tabm_offline = tabm_row.get("offline_evidence_json")
            if isinstance(tabm_offline, str):
                tabm_offline = json.loads(tabm_offline)
            if isinstance(tabm_offline, dict):
                tabm_registration = (
                    tabm_offline.get("registration")
                    if isinstance(tabm_offline.get("registration"), dict)
                    else {}
                )
        tabm_metadata = (
            tabm_registration.get("metadata")
            if isinstance(tabm_registration.get("metadata"), dict)
            else {}
        )
        if (
            tabm_row is not None
            and str(tabm_metadata.get("feature_semantic_version") or "") != cohort_semantic(manifest)
        ):
            release_registry = _materialize_completed_oof_release_aliases(
                manifest=manifest,
                registry_rows=rows,
                expected_run_id=prior_run_id,
                knowledge_cutoff_date=knowledge_cutoff_date,
                lifecycle_cadence=lifecycle_cadence,
                release_models=plan["release_models"],
                bucket=bucket,
            )
            if not _oof_release_registry_is_terminal_validation_blocked(release_registry):
                raise RuntimeError("oof_release_terminal_reconciliation_changed_validation_outcome")
            receipt = {
                **receipt,
                "release_registry": release_registry,
                "semantic_reconciliation": {
                    "status": "complete",
                    "model": "TabM",
                    "source": "immutable_oof_snapshot_binding",
                    "source_manifest_checksum": str(manifest.get("manifest_checksum") or ""),
                },
            }
            await asyncio.to_thread(
                receipt_blob.upload_from_string,
                json.dumps(receipt, sort_keys=True),
                content_type="application/json",
            )
        validation_attempt = (
            release_registry.get("validation_attempt")
            if isinstance(release_registry.get("validation_attempt"), dict)
            else None
        )
        if validation_attempt is None:
            from services.active8_ensemble_repository import persist_active8_ensemble_validation_attempt

            validation_attempt = persist_active8_ensemble_validation_attempt(
                dict(release_registry.get("validation") or {}),
                base_artifacts=source_rows,
                cohort_id=cohort_id,
                training_run_id=prior_run_id,
                knowledge_cutoff_date=knowledge_cutoff_date,
                source_manifest_checksum=str(manifest.get("manifest_checksum") or ""),
            )
        return {
            **plan,
            **receipt,
            "retry_required": False,
            "receipt_path": receipt_path,
            "validation_attempt": validation_attempt,
        }
    if completed_receipt or recoverable_retry_limit:
        normalized = {
            **plan,
            **receipt,
            "status": "completed",
            "reason": "immutable_full_fit_receipt_complete",
            "missing_models": [],
            "training_failed_models": [],
            "retry_required": False,
            "receipt_path": receipt_path,
        }
        if recoverable_retry_limit:
            await asyncio.to_thread(
                receipt_blob.upload_from_string,
                json.dumps(
                    {key: value for key, value in normalized.items() if key != "receipt_path"},
                    sort_keys=True,
                ),
                content_type="application/json",
            )
        return normalized
    attempt = int(receipt.get("attempt") or 0)
    prior_run_id = str(receipt.get("run_id") or "")
    if prior_run_id and receipt_release_models and receipt_release_models != set(plan["release_models"]):
        # That run trained under another roster's release contract; reusing its rows for this
        # roster would seal artifacts whose contract never named it.
        return {**plan, "status": "blocked", "reason": "full_fit_receipt_release_roster_mismatch",
                "receipt_path": receipt_path, "training_dispatched": False}
    if prior_run_id:
        if release_registry and (
            release_registry.get("calibration_purge_policy") != "label_known_before_validation_start"
            and (release_registry.get("validation") or {}).get("calibration_purge_policy")
            != "label_known_before_validation_start"
        ):
            # Re-evaluate the existing base models below. Retain the original
            # evaluation inside the receipt in addition to immutable D1 audits.
            receipt = {**receipt, "superseded_evaluations": [
                *(receipt.get("superseded_evaluations") or []),
                {"release_registry": release_registry,
                 "reason": "calibration_label_known_purge_upgrade",
                 "knowledge_cutoff_date": knowledge_cutoff_date},
            ]}
        rows = await asyncio.to_thread(
            lambda: LEARNING_D1_CLIENT.query(
                """
                SELECT *
                FROM model_artifact_registry
                WHERE training_run_id = ?
                """,
                [prior_run_id],
            )
        )
        source_rows = _select_oof_full_fit_source_rows(rows, plan["release_models"])
        by_model = {
            model_name: str(row.get("state") or "")
            for model_name, row in source_rows.items()
        }
        missing = sorted(set(plan["release_models"]) - set(by_model))
        training_failed = sorted(
            model_name for model_name, state in by_model.items()
            if model_name in plan["release_models"]
            and state in {"registration_failed", "rejected"}
        )
        offline_failed = sorted(
            model_name for model_name, state in by_model.items()
            if model_name in plan["release_models"] and state == "offline_failed"
        )
        if not missing and not training_failed:
            release_registry = _release_registry(rows, prior_run_id)
            if _oof_release_registry_is_terminal_validation_blocked(release_registry):
                blocked = {
                    **receipt,
                    "release_registry": release_registry,
                    "schema_version": "active8-oof-full-fit-receipt-v1",
                    "status": "blocked",
                    "release_models": plan["release_models"],
                    "promotion_eligible_models": plan["promotion_eligible_models"],
                    "artifact_states": by_model,
                    "reason": "active8_ensemble_validation_failed",
                    "missing_models": [],
                    "training_failed_models": [],
                    "offline_failed_models": offline_failed,
                    "retry_required": False,
                }
                await asyncio.to_thread(
                    receipt_blob.upload_from_string,
                    json.dumps(blocked, sort_keys=True),
                    content_type="application/json",
                )
                return {**plan, **blocked, "retry_required": False, "receipt_path": receipt_path}
            completed = {
                **receipt,
                "release_registry": release_registry,
                "schema_version": "active8-oof-full-fit-receipt-v1",
                "status": "completed",
                "release_models": plan["release_models"],
                "promotion_eligible_models": plan["promotion_eligible_models"],
                "artifact_states": by_model,
                "reason": "artifact_registry_complete",
                "missing_models": [],
                "training_failed_models": [],
                "offline_failed_models": offline_failed,
                "retry_required": False,
            }
            await asyncio.to_thread(
                receipt_blob.upload_from_string,
                json.dumps(completed, sort_keys=True),
                content_type="application/json",
            )
            return {**plan, **completed, "retry_required": False, "receipt_path": receipt_path}

        def _load_webhook_sync():
            webhook = OPS_D1_CLIENT.query(
                "SELECT status, payload_summary FROM webhook_log WHERE idempotency_key = ? LIMIT 1",
                [prior_run_id],
            )
            return webhook

        webhook = await asyncio.to_thread(_load_webhook_sync)
        webhook_row = webhook[0] if webhook else {}
        webhook_status = str(webhook_row.get("status") or "").lower()
        registry_repair: dict[str, Any] | None = None
        terminal_payload_summary: str | None = None
        terminal_payload_path = str(receipt.get("terminal_payload_path") or "")
        terminal_payload_checksum = str(receipt.get("terminal_payload_checksum") or "")
        modal_poll: dict[str, Any] | None = None
        dispatch = receipt.get("dispatch") if isinstance(receipt.get("dispatch"), dict) else {}
        orchestrator_result = (
            dispatch.get("orchestrator_result")
            if isinstance(dispatch.get("orchestrator_result"), dict)
            else {}
        )
        receipt_producer = str(orchestrator_result.get("producer") or "").strip().lower()

        if terminal_payload_path:
            try:
                terminal_payload_summary = await asyncio.to_thread(
                    lambda: bucket.blob(terminal_payload_path).download_as_text()
                )
                actual_checksum = hashlib.sha256(
                    terminal_payload_summary.encode("utf-8")
                ).hexdigest()
                if actual_checksum != terminal_payload_checksum:
                    raise ValueError("oof_full_fit_terminal_payload_checksum_mismatch")
                terminal_payload = json.loads(terminal_payload_summary)
                webhook_status = str(terminal_payload.get("status") or "").lower()
                webhook_row["payload_summary"] = terminal_payload_summary
            except Exception as exc:  # noqa: BLE001 - corrupt terminal evidence is retryable infra failure.
                webhook_status = "error"
                modal_poll = {
                    "status": "error",
                    "error": f"terminal_payload_load_failed:{type(exc).__name__}:{exc}",
                }
        elif webhook_status not in {"completed", "error"}:
            function_call_id = str(orchestrator_result.get("function_call_id") or "")
            if receipt_producer == "colab" and not function_call_id:
                expected_terminal_path = full_fit_terminal_path(
                    cohort_id, knowledge_cutoff_date, prior_run_id
                )

                def _poll_external_terminal_sync():
                    terminal_blob = bucket.blob(expected_terminal_path)
                    if not terminal_blob.exists():
                        return None, inspect_external_heartbeat(bucket, cohort_id)
                    return terminal_blob.download_as_text(), None

                raw_terminal, heartbeat = await asyncio.to_thread(_poll_external_terminal_sync)
                if raw_terminal is None:
                    authorized_at = (heartbeat or {}).get("authorized_at")
                    return {
                        **plan,
                        **receipt,
                        "status": "pending",
                        "reason": "external_full_fit_still_running",
                        "producer": "colab",
                        "external_compute_pending": True,
                        "external_runner_stale": bool((heartbeat or {}).get("stale")),
                        "external_heartbeat": heartbeat,
                        **({"authorized_at": authorized_at} if authorized_at else {}),
                        "terminal_payload_path_expected": expected_terminal_path,
                        "missing_models": missing,
                        "retry_required": True,
                        "receipt_path": receipt_path,
                    }
                try:
                    terminal_payload = json.loads(raw_terminal)
                    if not isinstance(terminal_payload, dict):
                        raise ValueError("external_terminal_payload_not_object")
                    payload_run_id = str(terminal_payload.get("run_id") or "").strip()
                    if not payload_run_id:
                        raise ValueError("external_terminal_run_id_missing")
                    if payload_run_id != prior_run_id:
                        raise ValueError("external_terminal_run_id_mismatch")
                    top_cohort_id = str(terminal_payload.get("cohort_id") or "").strip()
                    if top_cohort_id and top_cohort_id != cohort_id:
                        raise ValueError("external_terminal_cohort_id_mismatch")
                    resume_meta = terminal_payload.get("oof_lifecycle_resume")
                    if not isinstance(resume_meta, dict):
                        raise ValueError("external_terminal_oof_lifecycle_resume_missing")
                    resume_cohort_id = str(resume_meta.get("cohort_id") or "").strip()
                    if resume_cohort_id != cohort_id:
                        raise ValueError("external_terminal_cohort_id_mismatch")
                    expected_manifest_checksum = str(manifest.get("manifest_checksum") or "").strip()
                    resume_manifest_checksum = str(
                        resume_meta.get("source_manifest_checksum") or ""
                    ).strip()
                    if (
                        not expected_manifest_checksum
                        or resume_manifest_checksum != expected_manifest_checksum
                    ):
                        raise ValueError("external_terminal_source_manifest_checksum_mismatch")
                    terminal_payload_summary = raw_terminal
                    terminal_payload_checksum = hashlib.sha256(
                        terminal_payload_summary.encode("utf-8")
                    ).hexdigest()
                    terminal_payload_path = expected_terminal_path
                    receipt = {
                        **receipt,
                        "terminal_payload_path": terminal_payload_path,
                        "terminal_payload_checksum": terminal_payload_checksum,
                    }
                    await asyncio.to_thread(
                        receipt_blob.upload_from_string,
                        json.dumps(receipt, sort_keys=True),
                        content_type="application/json",
                    )
                    webhook_status = str(terminal_payload.get("status") or "").lower()
                    webhook_row["payload_summary"] = terminal_payload_summary
                except Exception as exc:  # noqa: BLE001 - corrupt/mismatched terminal evidence fails closed without retry.
                    return {
                        **plan,
                        **receipt,
                        "status": "blocked",
                        "reason": "external_terminal_payload_invalid",
                        "error": f"external_terminal_payload_invalid:{type(exc).__name__}:{exc}",
                        "terminal_payload_path_expected": expected_terminal_path,
                        "retry_required": False,
                        "training_dispatched": False,
                        "receipt_path": receipt_path,
                    }
            elif function_call_id:
                from services import modal_client

                modal_poll = await modal_client.poll_retrain_orchestrator(function_call_id)
                if modal_poll.get("status") == "pending":
                    return {
                        **plan,
                        **receipt,
                        "status": "pending",
                        "reason": "modal_full_fit_still_running",
                        "modal_poll": modal_poll,
                        "missing_models": missing,
                        "retry_required": True,
                        "receipt_path": receipt_path,
                    }
                if modal_poll.get("status") == "completed":
                    modal_result = modal_poll.get("result")
                    modal_result = modal_result if isinstance(modal_result, dict) else {}
                    terminal_payload = modal_result.get("durable_followup_payload")
                    if not isinstance(terminal_payload, dict):
                        webhook_status = "error"
                        modal_poll = {
                            **modal_poll,
                            "status": "error",
                            "error": "durable_followup_payload_missing",
                        }
                    else:
                        terminal_payload_summary = json.dumps(terminal_payload, sort_keys=True)
                        terminal_payload_checksum = hashlib.sha256(
                            terminal_payload_summary.encode("utf-8")
                        ).hexdigest()
                        terminal_payload_path = (
                            f"walk_forward/oof_cohorts/{cohort_id}/full_fit/"
                            f"{knowledge_cutoff_date}.{prior_run_id}.terminal.json"
                        )
                        def _persist_terminal_blob_sync():
                            terminal_blob = bucket.blob(terminal_payload_path)
                            if terminal_blob.exists():
                                existing = terminal_blob.download_as_text()
                                if hashlib.sha256(existing.encode("utf-8")).hexdigest() != terminal_payload_checksum:
                                    raise RuntimeError("oof_full_fit_terminal_payload_immutable_conflict")
                            else:
                                terminal_blob.upload_from_string(
                                    terminal_payload_summary,
                                    content_type="application/json",
                                )

                        await asyncio.to_thread(_persist_terminal_blob_sync)
                        receipt = {
                            **receipt,
                            "function_call_id": function_call_id,
                            "terminal_payload_path": terminal_payload_path,
                            "terminal_payload_checksum": terminal_payload_checksum,
                        }
                        await asyncio.to_thread(
                            receipt_blob.upload_from_string,
                            json.dumps(receipt, sort_keys=True),
                            content_type="application/json",
                        )
                        webhook_status = str(terminal_payload.get("status") or "").lower()
                        webhook_row["payload_summary"] = terminal_payload_summary
                else:
                    webhook_status = "error"
            else:
                webhook_status = "error"
                modal_poll = {
                    "status": "error",
                    "error": "legacy_full_fit_dispatch_missing_function_call_id",
                }

        if (
            webhook_status in {"completed", "error"}
            and (modal_poll is not None or terminal_payload_path)
        ):
            from routers import retrain_trigger as retrain_trigger_router

            def _record_terminal_poll_sync():
                try:
                    retrain_trigger_router.retrain_lock.release(
                        str((receipt.get("dispatch") or {}).get("lock_key") or f"retrain:{knowledge_cutoff_date}"),
                        expected_metadata={"run_id": prior_run_id},
                    )
                except Exception as exc:  # noqa: BLE001 - lock TTL remains the final safety net.
                    logger.warning("OOF full-fit terminal lock release failed: %s", exc)
                OPS_D1_CLIENT.execute(
                """
                UPDATE webhook_log
                SET received_at = datetime('now'), source = ?, payload_summary = ?,
                    status = ?, downstream_notes = ?
                WHERE idempotency_key = ?
                """,
                    [
                        "ml-controller-external-terminal-poll" if receipt_producer == "colab" else "ml-controller-durable-modal-poll",
                        json.dumps({
                            "run_id": prior_run_id,
                            "cohort_id": cohort_id,
                            "terminal_payload_path": terminal_payload_path or None,
                            "terminal_payload_checksum": terminal_payload_checksum or None,
                            "modal_poll": modal_poll,
                        }, sort_keys=True),
                        webhook_status,
                        "external_terminal_poll" if receipt_producer == "colab" else "durable_modal_poll_terminal",
                        prior_run_id,
                    ],
                )

            await asyncio.to_thread(_record_terminal_poll_sync)
        # Repair only the checksum-bound canonical OOF owner. Historical candidate
        # types never participate in source selection or registry ownership.
        if webhook_status == "completed" and (missing or training_failed):
            registry_repair = _repair_completed_oof_registry_owner(
                payload_summary=webhook_row.get("payload_summary"),
                expected_run_id=prior_run_id,
                expected_cohort_id=cohort_id,
                expected_manifest_checksum=str(manifest.get("manifest_checksum") or ""),
                expected_knowledge_cutoff_date=knowledge_cutoff_date,
                expected_models=plan["release_models"],
                expected_promotion_models=plan["promotion_eligible_models"],
            )
            if registry_repair["status"] == "repaired":
                rows = await asyncio.to_thread(
                    lambda: LEARNING_D1_CLIENT.query(
                        """
                        SELECT *
                        FROM model_artifact_registry
                        WHERE training_run_id = ?
                        """,
                        [prior_run_id],
                    )
                )
                source_rows = _select_oof_full_fit_source_rows(rows, plan["release_models"])
                by_model = {
                    model_name: str(row.get("state") or "")
                    for model_name, row in source_rows.items()
                }
                missing = sorted(set(plan["release_models"]) - set(by_model))
                training_failed = sorted(
                    model_name for model_name, state in by_model.items()
                    if model_name in plan["release_models"]
                    and state in {"registration_failed", "rejected"}
                )
                offline_failed = sorted(
                    model_name for model_name, state in by_model.items()
                    if model_name in plan["release_models"] and state == "offline_failed"
                )
                if not missing and not training_failed:
                    release_registry = _release_registry(rows, prior_run_id)
                    if _oof_release_registry_is_terminal_validation_blocked(release_registry):
                        blocked = {
                            **receipt,
                            "release_registry": release_registry,
                            "schema_version": "active8-oof-full-fit-receipt-v1",
                            "status": "blocked",
                            "release_models": plan["release_models"],
                            "promotion_eligible_models": plan["promotion_eligible_models"],
                            "artifact_states": by_model,
                            "reason": "active8_ensemble_validation_failed",
                            "missing_models": [],
                            "training_failed_models": [],
                            "offline_failed_models": offline_failed,
                            "retry_required": False,
                            "registry_repair": registry_repair,
                        }
                        await asyncio.to_thread(
                            receipt_blob.upload_from_string,
                            json.dumps(blocked, sort_keys=True),
                            content_type="application/json",
                        )
                        return {
                            **plan, **blocked, "retry_required": False,
                            "receipt_path": receipt_path,
                        }
                    completed = {
                        **receipt,
                        "release_registry": release_registry,
                        "schema_version": "active8-oof-full-fit-receipt-v1",
                        "status": "completed",
                        "release_models": plan["release_models"],
                        "promotion_eligible_models": plan["promotion_eligible_models"],
                        "artifact_states": by_model,
                        "reason": "artifact_registry_complete",
                        "missing_models": [],
                        "training_failed_models": [],
                        "offline_failed_models": offline_failed,
                        "retry_required": False,
                        "registry_repair": registry_repair,
                    }
                    await asyncio.to_thread(
                        receipt_blob.upload_from_string,
                        json.dumps(completed, sort_keys=True),
                        content_type="application/json",
                    )
                    return {
                        **plan,
                        **completed,
                        "retry_required": False,
                        "receipt_path": receipt_path,
                    }
        terminal_failure = webhook_status == "error" or bool(training_failed) or (
            webhook_status == "completed" and bool(missing)
        )
        if not terminal_failure:
            return {
                **plan,
                **receipt,
                "status": "pending",
                "missing_models": missing,
                "retry_required": True,
                "receipt_path": receipt_path,
            }
        if attempt >= 3:
            blocked = {
                **receipt,
                "status": "blocked",
                "reason": "full_fit_retry_limit_reached",
                "missing_models": missing,
                "training_failed_models": training_failed,
                "webhook_status": webhook_status,
                "registry_repair": registry_repair,
                "retry_required": True,
                "receipt_path": receipt_path,
            }
            await asyncio.to_thread(
                receipt_blob.upload_from_string,
                json.dumps(blocked, sort_keys=True),
                content_type="application/json",
            )
            return {**plan, **blocked}

    # A durable continuation can be the first observer of a newly-ready OOF
    # manifest. It may create the initial full-fit receipt; after a receipt/run
    # exists, poll-only continuations must never dispatch replacement training.
    if not allow_new_dispatch and receipt.get("run_id"):
        return {
            **plan,
            **receipt,
            "status": "blocked",
            "reason": "full_fit_poll_only_terminal_failure",
            "missing_models": missing,
            "training_failed_models": training_failed,
            "retry_required": True,
            "receipt_path": receipt_path,
        }

    from services.training_source_preflight import require_single_adjustment_capture
    try:
        require_single_adjustment_capture(bucket,
            prep_gcs_prefix=str(manifest.get("prep_gcs_prefix") or ""),
            sequence_gcs_prefix=str(manifest.get("sequence_gcs_prefix") or ""))
    except ValueError as exc:
        return {**plan, "status":"blocked", "reason":str(exc), "training_dispatched":False}

    from routers.retrain_trigger import UniversalRetrainTriggerRequest, trigger_universal_retrain

    target_semantic = str(manifest.get("target_semantic_version") or "")
    lifecycle_contracts = {
        name: target_semantic for name in plan["artifact_lifecycle_targets"]
    }
    request = UniversalRetrainTriggerRequest(
        limit=2500,
        run_date=knowledge_cutoff_date,
        signal_date_max=signal_date_max or manifest.get("end_date") or None,
        label_known_at_max=knowledge_cutoff_date if (signal_date_max or manifest.get("end_date")) else None,
        pit_certification=pit_certification,
        candidate_type="oof_full_fit_release",
        drift_target_models=plan["release_models"],
        # The selected subset S only; a whole-candidate release keeps today's request and contract.
        # A prior-roster cohort (cohort_model_set) names its S too: the current profiles hold more families.
        release_roster=(_slot_ordered(plan["release_models"])
                        if plan.get("deselected_models") or plan.get("challenger_models") or plan.get("cohort_model_set")
                        else None),
        train_model_groups=plan["train_model_groups"],
        model_profile_schema_version=plan["model_profile_schema_version"],
        artifact_lifecycle_targets=plan["artifact_lifecycle_targets"],
        artifact_lifecycle_contracts=lifecycle_contracts,
        artifact_lifecycle_only=not plan["train_model_groups"],
        require_exact_dataset_snapshot=True,
        prebuilt_prep_gcs_prefix=str(manifest.get("prep_gcs_prefix") or "") or None,
        prebuilt_prep_manifest_checksum=str((manifest.get("prep_manifest") or {}).get("manifest_checksum") or "") or None,
        prebuilt_prep_target_semantic_version=target_semantic or None,
        prebuilt_prep_producer_source_sha=str((manifest.get("prep_manifest") or {}).get("producer_source_sha") or "") or None,
        prebuilt_prep_source_cohort_id=cohort_id,
        prebuilt_prep_source_manifest_checksum=str(manifest.get("manifest_checksum") or "") or None,
        prebuilt_feature_pool_path=str(feature_pool_contract.get("path") or "") or None,
        prebuilt_feature_pool_checksum=str(feature_pool_contract.get("artifact_checksum") or "") or None,
        prebuilt_sequence_manifest_checksum=str((manifest.get("sequence_manifest") or {}).get("artifact_checksum") or "") or None,
        prebuilt_sequence_batch_checksums=dict((manifest.get("sequence_manifest") or {}).get("batch_checksums") or {}),
        oof_lifecycle_resume={
            "schema_version": "active8-oof-lifecycle-resume-v1",
            "cohort_id": cohort_id,
            "source_manifest_checksum": str(manifest.get("manifest_checksum") or ""),
            "knowledge_cutoff_date": knowledge_cutoff_date,
            "cadence": lifecycle_cadence,
        },
        sequence_gcs_prefix=str(manifest.get("sequence_gcs_prefix") or "") or None,
        sequence_batch_count=int(manifest.get("sequence_batch_count") or 0) or None,
        register_challengers=bool(plan["tree_models"]),
        promotion_eligible_models=plan["promotion_eligible_models"],
        oof_promotion_evidence=plan["promotion_evidence"],
        full_fit_producer=effective_producer,
        **({"deployment_epochs": resolved_deployment_epochs} if resolved_deployment_epochs else {}),
    )
    result = await trigger_universal_retrain(request, request=None)
    if not isinstance(result, dict):
        raise RuntimeError("oof_full_fit_dispatch_invalid_response")
    if result.get("error"):
        raise RuntimeError(f"oof_full_fit_dispatch_failed:{result['error']}")
    if str(result.get("status") or "").lower() == "skipped":
        return {
            **plan,
            "status": "pending",
            "reason": result.get("reason") or "universal_retrain_lock_active",
            "retry_required": True,
            "dispatch": result,
            "receipt_path": receipt_path,
        }

    run_id = str(result.get("run_id") or "")
    if not run_id:
        raise RuntimeError("oof_full_fit_dispatch_run_id_missing")
    dispatched = {
        "schema_version": "active8-oof-full-fit-receipt-v1",
        "input_identity": input_identity,
        "status": "dispatched",
        "cohort_id": cohort_id,
        "knowledge_cutoff_date": knowledge_cutoff_date,
        "run_id": run_id,
        "attempt": attempt + 1,
        "release_models": plan["release_models"],
        "promotion_eligible_models": plan["promotion_eligible_models"],
        "feature_pool": feature_pool_contract,
        "dispatch": result,
        **({"pit_certification_sha256": pit_sha} if pit_sha else {}),
        **({"replaced_abandoned_run_id": abandoned_prior_run_id} if abandoned_prior_run_id else {}),
    }
    await asyncio.to_thread(
        receipt_blob.upload_from_string,
        json.dumps(dispatched, sort_keys=True),
        content_type="application/json",
    )
    return {
        **plan,
        **dispatched,
        **({"external_compute_pending": True, "producer": "colab"} if effective_producer == "colab" else {}),
        "retry_required": True,
        "receipt_path": receipt_path,
    }


async def reconcile_terminal_oof_feature_semantics(
    *,
    cohort_id: str,
    knowledge_cutoff_date: str,
    lifecycle_cadence: str = "monthly",
) -> dict[str, Any]:
    """Repair checksum-bound release metadata without training or promotion."""

    from services.walk_forward_retrain import _get_bucket

    if lifecycle_cadence not in {"daily", "weekly", "monthly"}:
        raise RuntimeError("oof_semantic_reconciliation_cadence_invalid")
    cutoff = str(knowledge_cutoff_date or "").strip()[:10]
    if len(cutoff) != 10:
        raise RuntimeError("oof_semantic_reconciliation_cutoff_invalid")
    bucket = _get_bucket()
    if bucket is None:
        raise RuntimeError("oof_semantic_reconciliation_bucket_missing")
    _path, manifest, _producer_sha = _exact_ready_oof_manifest(bucket, cohort_id)
    receipt_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.json"
    receipt_blob = bucket.blob(receipt_path)
    if not receipt_blob.exists():
        raise RuntimeError("oof_semantic_reconciliation_terminal_receipt_missing")
    receipt = json.loads(receipt_blob.download_as_text())
    release_registry = (
        receipt.get("release_registry")
        if isinstance(receipt.get("release_registry"), dict)
        else {}
    )
    terminal_blocked = (
        receipt.get("status") == "blocked"
        and receipt.get("reason") == "active8_ensemble_validation_failed"
        and receipt.get("retry_required") is False
        and str(receipt.get("cohort_id") or "") == cohort_id
        and str(receipt.get("knowledge_cutoff_date") or "") == cutoff
        and bool(str(receipt.get("run_id") or ""))
        and not receipt.get("missing_models")
        and not receipt.get("training_failed_models")
        and _oof_release_registry_is_terminal_validation_blocked(release_registry)
    )
    if not terminal_blocked:
        raise RuntimeError("oof_semantic_reconciliation_requires_terminal_blocked_receipt")

    result = await dispatch_oof_full_fit_training(
        manifest=manifest,
        knowledge_cutoff_date=cutoff,
        bucket=bucket,
        lifecycle_cadence=lifecycle_cadence,
        allow_new_dispatch=False,
    )
    reconciliation = (
        result.get("semantic_reconciliation")
        if isinstance(result.get("semantic_reconciliation"), dict)
        else {}
    )
    if (
        result.get("status") != "blocked"
        or result.get("reason") != "active8_ensemble_validation_failed"
        or result.get("retry_required") is not False
        or reconciliation.get("status") != "complete"
        or reconciliation.get("model") != "TabM"
        or not _oof_release_registry_is_terminal_validation_blocked(
            result.get("release_registry")
        )
    ):
        raise RuntimeError("oof_semantic_reconciliation_postcondition_failed")
    return {
        "status": "semantic_reconciled",
        "cohort_id": cohort_id,
        "knowledge_cutoff_date": cutoff,
        "training_dispatched": False,
        "promotion_attempted": False,
        "serving_pointer_changed": False,
        "validation_decision": "FAIL",
        "semantic_reconciliation": reconciliation,
        "receipt_path": receipt_path,
    }


def _without_frozen_forward_rows(
    rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Keep immutable base-fold rows separate from monitoring-only forward evidence."""

    return [row for row in rows if str(row.get("fold_id") or "") != "frozen_forward"]


def _candidate_base_training_rows(
    rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], str]:
    """Bind candidate fitting to the immutable base OOF prediction window."""

    base_rows = _without_frozen_forward_rows(rows)
    dates = sorted({
        str(
            row.get("prediction_date")
            or row.get("snapshot_date")
            or row.get("date")
            or ""
        )[:10]
        for row in base_rows
        if len(str(
            row.get("prediction_date")
            or row.get("snapshot_date")
            or row.get("date")
            or ""
        )[:10]) == 10
    })
    if not base_rows or not dates:
        raise ValueError("active8_oof_candidate_base_training_rows_missing")
    return base_rows, dates[-1]


def _can_reuse_indexed_oof_base(
    persisted: list[dict[str, Any]],
    materialized_indexes: list[dict[str, Any]],
    *,
    manifest_checksum: str,
    policy_version: str,
) -> bool:
    """Treat the checksum-verified base as immutable, including shadow replays."""

    return bool(
        persisted
        and persisted[0].get("status") == "ready"
        and persisted[0].get("prediction_storage_mode") == "gcs_indexed_v1"
        and len(materialized_indexes) == 2
        and {
            str(row.get("artifact_kind") or "")
            for row in materialized_indexes
        } == {"allocator_ev_snapshots", "l4_predictions"}
        and all(
            str(row.get("source_manifest_checksum") or "") == manifest_checksum
            and str(row.get("eligibility_policy_version") or "") == policy_version
            for row in materialized_indexes
        )
    )


def _indexed_oof_base_semantic_evidence(
    snapshot_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    """Require compact snapshots to match the current ensemble semantic before reuse."""

    from services.ev_lineage_contract import OOF_ENSEMBLE_SEMANTIC_VERSION

    semantic_counts: dict[str, int] = {}
    for row in snapshot_rows:
        payload = row.get("forecast_data")
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except json.JSONDecodeError:
                payload = {}
        payload = payload if isinstance(payload, dict) else {}
        ensemble = payload.get("ensemble_v2")
        ensemble = ensemble if isinstance(ensemble, dict) else {}
        semantic = str(ensemble.get("semantic_version") or "missing")
        semantic_counts[semantic] = semantic_counts.get(semantic, 0) + 1
    compatible = bool(snapshot_rows) and semantic_counts == {
        OOF_ENSEMBLE_SEMANTIC_VERSION: len(snapshot_rows)
    }
    return {
        "schema_version": "active8-oof-indexed-semantic-reuse-v1",
        "status": "compatible" if compatible else "rebuild_required",
        "compatible": compatible,
        "required_ensemble_semantic_version": OOF_ENSEMBLE_SEMANTIC_VERSION,
        "observed_ensemble_semantic_counts": dict(sorted(semantic_counts.items())),
        "snapshot_rows": len(snapshot_rows),
    }


@router.post("/walk_forward/oof/materialize")
async def materialize_walk_forward_oof(req: OofMaterializeRequest):
    """Verify one OOF manifest and build the L4/Fusion offline evidence chain."""

    if not req.dry_run and not req.confirm:
        raise HTTPException(status_code=400, detail="non-dry OOF materialization requires confirm=true")
    if (
        not req.dry_run
        and os.environ.get("OOF_MATERIALIZE_JOB_EXECUTION", "").strip() != "1"
    ):
        raise HTTPException(
            status_code=409,
            detail="non-dry OOF materialization must run in the durable Cloud Run Job",
        )
    if req.forward_extension_manifest_path and req.promote:
        raise HTTPException(
            status_code=400,
            detail="frozen forward extension is shadow evidence only and requires promote=false",
        )
    if (
        req.forward_extension_manifest_path
        and not req.dry_run
        and not req.persist_forward_shadow_coverage
    ):
        raise HTTPException(
            status_code=400,
            detail=(
                "non-dry frozen forward extension may only persist isolated shadow "
                "coverage"
            ),
        )
    if req.persist_forward_shadow_coverage and (
        not req.forward_extension_manifest_path
        or req.lifecycle_cadence != "daily"
        or os.environ.get("OOF_MATERIALIZE_JOB_EXECUTION", "").strip() != "1"
    ):
        raise HTTPException(
            status_code=409,
            detail="forward shadow coverage may only be recorded by the daily durable OOF lifecycle",
        )
    from services.external_producer import (
        load_cohort_dispatch,
        resolve_persisted_producers,
        validate_external_producer_scope,
        validate_producer_mode,
    )

    try:
        req_ff_producer = validate_producer_mode(req.full_fit_producer, field_name="full_fit_producer")
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if req_ff_producer != "modal" and str(req.lifecycle_cadence or "").strip().lower() != "monthly":
        raise HTTPException(
            status_code=422,
            detail=f"external_producer_requires_monthly_cadence:cadence={req.lifecycle_cadence!r}",
        )
    from services.trading_config_loader import load_merged_trading_config_with_contract
    native_config = (await asyncio.to_thread(load_merged_trading_config_with_contract)).config
    if native_config.get('l4Distribution') is not None:
        from services.paper_strategy_mode import refresh_family, r33_native_refresh_skip
        if skipped := r33_native_refresh_skip(native_config, cohort_id=req.cohort_id, as_of=req.knowledge_cutoff_date):
            return skipped
        from services.l4_oof_lifecycle import materialize_native_base
        from services.walk_forward_retrain import _get_bucket
        native_bucket = await asyncio.to_thread(_get_bucket)
        if str(req.lifecycle_cadence or "").strip().lower() == "monthly":
            try:
                native_dispatch = (
                    await asyncio.to_thread(load_cohort_dispatch, native_bucket, req.cohort_id)
                    if native_bucket is not None
                    else None
                )
                _n_oof, _n_ff, _n_p_oof, _n_p_ff = resolve_persisted_producers(
                    native_dispatch,
                    req_oof_producer="modal",
                    req_full_fit_producer=req_ff_producer,
                    oof_producer_explicit=False,
                    full_fit_producer_explicit="full_fit_producer" in req.model_fields_set,
                )
            except ValueError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            _require_explicit_or_persisted_monthly_producers(
                cadence=req.lifecycle_cadence,
                oof_producer_explicit=True,
                full_fit_producer_explicit="full_fit_producer" in req.model_fields_set,
                persisted_oof_producer=None,
                persisted_full_fit_producer=_n_p_ff,
            )
        return await materialize_native_base(manifest_path=req.manifest_path or f'walk_forward/oof_cohorts/{req.cohort_id}/manifest.json',
            cohort_id=req.cohort_id,as_of=req.knowledge_cutoff_date,cadence=req.lifecycle_cadence,dry_run=req.dry_run,
            dispatch_full_fit=req.dispatch_full_fit,poll_only=req.full_fit_poll_only,bucket=native_bucket,client=LEARNING_D1_CLIENT,model_family=refresh_family(native_config))
    from services.walk_forward_retrain import _get_bucket
    from services.active8_oof_cohort_materializer import (
        build_oof_snapshot_rows,
        build_fusion_oof_rows,
        OOF_PIT_ELIGIBILITY_POLICY_VERSION,
        archive_ev_shadow_evaluation_packets,
        archive_ev_candidate_artifacts,
        load_native_pit_component_rows,
        load_fundamental_quality_pit_by_key,
        load_indexed_oof_ev_rows,
        load_oof_forward_prediction_rows,
        load_oof_prediction_rows,
        load_verified_oof_forward_coverage,
        load_verified_oof_forward_extension,
        load_verified_oof_manifest,
        persist_oof_cohort,
        persist_verified_oof_forward_coverage,
    )
    from services.l4_alpha_ev_artifact_builder import (
        build_l4_alpha_ev_artifact_from_rows,
        build_l4_chronological_oof_predictions,
    )
    from services.allocator_ev_fusion_artifact_builder import (
        build_allocator_ev_fusion_artifact_from_rows,
    )
    from services.expected_return_serving_forward_guard import (
        evaluate_serving_forward_guard,
    )
    from services.expected_return_candidate_forward_evaluator import (
        evaluate_expected_return_candidates_forward,
    )
    from services.fusion_market_context import load_pit_market_contexts
    from services.d1_domain_client import D1DataDomain, client_for_domain
    from services import d1_client

    learning_client = client_for_domain(D1DataDomain.LEARNING)
    bucket = await asyncio.to_thread(_get_bucket)
    if bucket is None:
        raise HTTPException(status_code=500, detail="GCS unavailable")
    try:
        mat_dispatch = await asyncio.to_thread(load_cohort_dispatch, bucket, req.cohort_id)
        _mat_oof, effective_full_fit_producer, _mat_p_oof, _mat_p_ff = resolve_persisted_producers(
            mat_dispatch,
            req_oof_producer="modal",
            req_full_fit_producer=req_ff_producer,
            oof_producer_explicit=False,
            full_fit_producer_explicit="full_fit_producer" in req.model_fields_set,
        )
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    _require_explicit_or_persisted_monthly_producers(
        cadence=req.lifecycle_cadence,
        oof_producer_explicit=True,
        full_fit_producer_explicit="full_fit_producer" in req.model_fields_set,
        persisted_oof_producer=None,
        persisted_full_fit_producer=_mat_p_ff,
    )
    if effective_full_fit_producer != "modal" and str(req.lifecycle_cadence or "").strip().lower() != "monthly":
        raise HTTPException(
            status_code=422,
            detail=f"external_producer_requires_monthly_cadence:cadence={req.lifecycle_cadence!r}",
        )
    path = req.manifest_path or f"walk_forward/oof_cohorts/{req.cohort_id}/manifest.json"
    try:
        def _load_manifest_and_index_state_sync():
            mf, raw_mf = load_verified_oof_manifest(
                path,
                bucket=bucket,
                require_formal_lineage=True,
                expected_producer_source_sha=req.expected_producer_source_sha,
            )
            if mf["cohort_id"] != req.cohort_id:
                raise ValueError("requested_cohort_manifest_mismatch")
            persisted = learning_client.query(
                """
                SELECT status, prediction_storage_mode
                  FROM active8_oof_cohorts
                 WHERE cohort_id = ?
                """,
                [req.cohort_id],
            )
            materialized_indexes = learning_client.query(
                """
                SELECT artifact_kind, source_manifest_checksum,
                       eligibility_policy_version
                  FROM active8_oof_materialized_artifacts
                 WHERE cohort_id = ?
                   AND artifact_kind IN ('allocator_ev_snapshots', 'l4_predictions')
                """,
                [req.cohort_id],
            )
            return mf, raw_mf, persisted, materialized_indexes

        manifest, _raw, persisted, materialized_indexes = await asyncio.to_thread(
            _load_manifest_and_index_state_sync
        )
        try:
            validate_external_producer_scope(
                full_fit_producer=effective_full_fit_producer,
                model_profile_schema_version=manifest.get("model_profile_schema_version"),
                cadence=req.lifecycle_cadence,
                require_monthly=True,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        reuse_indexed = _can_reuse_indexed_oof_base(
            persisted,
            materialized_indexes,
            manifest_checksum=str(manifest["manifest_checksum"]),
            policy_version=OOF_PIT_ELIGIBILITY_POLICY_VERSION,
        )
        forward_extension = None
        forward_prediction_rows: list[dict[str, Any]] = []
        prediction_rows: list[dict[str, Any]] = []
        native_rows: list[dict[str, Any]] = []
        fundamental_quality_by_key: dict[tuple[str, str], dict[str, Any]] = {}
        indexed_l4_predictions: list[dict[str, Any]] = []
        indexed_loader_evidence: dict[str, Any] = {}
        indexed_base_rows: tuple[
            list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]
        ] | None = None
        indexed_base_semantic_evidence: dict[str, Any] | None = None
        if reuse_indexed:
            indexed_base_rows = load_indexed_oof_ev_rows(
                bucket=bucket,
                cohort_id=req.cohort_id,
                source_manifest_checksum=manifest["manifest_checksum"],
                knowledge_cutoff_date=req.knowledge_cutoff_date,
                query_fn=learning_client.query,
            )
            indexed_base_semantic_evidence = _indexed_oof_base_semantic_evidence(
                indexed_base_rows[0]
            )
            reuse_indexed = indexed_base_semantic_evidence["compatible"] is True
        if reuse_indexed:
            if indexed_base_rows is None:
                raise ValueError("active8_oof_indexed_base_load_missing")
            snapshot_rows, indexed_l4_predictions, indexed_loader_evidence = indexed_base_rows
            l4_predictions = list(indexed_l4_predictions)
            snapshot_evidence = {
                **indexed_loader_evidence,
                "indexed_base_semantic_evidence": indexed_base_semantic_evidence,
                "snapshot_dates": len({row["snapshot_date"] for row in snapshot_rows}),
                "reused_immutable_materialization": True,
            }
            if req.forward_extension_manifest_path:
                forward_extension = load_verified_oof_forward_extension(
                    req.forward_extension_manifest_path,
                    bucket=bucket,
                    base_manifest=manifest,
                )
                forward_prediction_rows = load_oof_forward_prediction_rows(
                    forward_extension,
                    bucket=bucket,
                    materialized_cohort=req.cohort_id,
                )
                prediction_rows = [
                    *load_oof_prediction_rows(manifest, bucket=bucket),
                    *forward_prediction_rows,
                ]
                native_rows = load_native_pit_component_rows(forward_prediction_rows)
                forward_dates = sorted({
                    str(row.get("prediction_date") or "")[:10]
                    for row in forward_prediction_rows if row.get("prediction_date")
                })
                market_context_by_date = load_pit_market_contexts(
                    MARKET_D1_CLIENT.query, forward_dates, core_query_fn=CORE_D1_CLIENT.query
                )
                fundamental_quality_by_key = load_fundamental_quality_pit_by_key(
                    forward_prediction_rows
                )
                from services.pit_sector_alpha import load_pit_sector_alpha_experts_by_key
                sector_alpha_by_key = load_pit_sector_alpha_experts_by_key(
                    MARKET_D1_CLIENT.query,
                    native_rows,
                    core_query_fn=CORE_D1_CLIENT.query,
                )
                forward_snapshot_rows, forward_snapshot_evidence = build_oof_snapshot_rows(
                    prediction_rows,
                    native_rows,
                    cohort_id=req.cohort_id,
                    source_manifest_checksum=manifest["manifest_checksum"],
                    fundamental_quality_by_key=fundamental_quality_by_key,
                    market_context_by_date=market_context_by_date,
                    sector_alpha_by_key=sector_alpha_by_key,
                )
                snapshot_rows.extend(forward_snapshot_rows)
                snapshot_evidence = {
                    **forward_snapshot_evidence,
                    "base_indexed_loader": indexed_loader_evidence,
                    "base_snapshot_rows": int(
                        indexed_loader_evidence.get("snapshot_rows_mature") or 0
                    ),
                    "forward_snapshot_rows": len(forward_snapshot_rows),
                    "reused_immutable_materialization": True,
                }
        else:
            prediction_rows = load_oof_prediction_rows(manifest, bucket=bucket)
            if req.forward_extension_manifest_path:
                forward_extension = load_verified_oof_forward_extension(
                    req.forward_extension_manifest_path,
                    bucket=bucket,
                    base_manifest=manifest,
                )
                forward_prediction_rows = load_oof_forward_prediction_rows(
                    forward_extension,
                    bucket=bucket,
                    materialized_cohort=req.cohort_id,
                )
                prediction_rows.extend(forward_prediction_rows)
            native_rows = load_native_pit_component_rows(prediction_rows)
            prediction_dates = sorted({
                str(row.get("prediction_date") or "")[:10]
                for row in prediction_rows if row.get("prediction_date")
            })
            market_context_by_date = load_pit_market_contexts(
                MARKET_D1_CLIENT.query, prediction_dates, core_query_fn=CORE_D1_CLIENT.query
            )
            fundamental_quality_by_key = load_fundamental_quality_pit_by_key(prediction_rows)
            from services.pit_sector_alpha import load_pit_sector_alpha_experts_by_key
            sector_alpha_by_key = load_pit_sector_alpha_experts_by_key(
                MARKET_D1_CLIENT.query,
                native_rows,
                core_query_fn=CORE_D1_CLIENT.query,
            )
            snapshot_rows, snapshot_evidence = build_oof_snapshot_rows(
                prediction_rows,
                native_rows,
                cohort_id=req.cohort_id,
                source_manifest_checksum=manifest["manifest_checksum"],
                fundamental_quality_by_key=fundamental_quality_by_key,
                market_context_by_date=market_context_by_date,
                sector_alpha_by_key=sector_alpha_by_key,
            )
            if indexed_base_semantic_evidence is not None:
                snapshot_evidence["indexed_base_semantic_evidence"] = (
                    indexed_base_semantic_evidence
                )
                snapshot_evidence["reused_immutable_materialization"] = False
                snapshot_evidence["deterministic_semantic_rebuild"] = True
        candidate_snapshot_rows, candidate_trained_until = (
            _candidate_base_training_rows(snapshot_rows)
        )
        l4_result = build_l4_alpha_ev_artifact_from_rows(
            candidate_snapshot_rows,
            trained_until=candidate_trained_until,
            generation_mode="purged_oof",
            cohort_id=req.cohort_id,
            artifact_generated_at=f"{req.knowledge_cutoff_date}T00:00:00+00:00",
        )
        if reuse_indexed and not forward_extension:
            l4_prediction_evidence = {
                "schema_version": "l4-chronological-oof-indexed-reuse-v1",
                "cohort_id": req.cohort_id,
                "prediction_rows": len(l4_predictions),
                "prediction_dates": len({row["prediction_date"] for row in l4_predictions}),
                "storage_mode": "gcs_indexed_v1",
            }
        else:
            rebuilt_l4_predictions, l4_prediction_evidence = build_l4_chronological_oof_predictions(
                snapshot_rows,
                cohort_id=req.cohort_id,
            )
            if reuse_indexed:
                forward_dates = {
                    str(value or "")[:10]
                    for value in (forward_extension or {}).get("dates") or []
                }
                forward_l4_predictions = [
                    row for row in rebuilt_l4_predictions
                    if str(row.get("prediction_date") or "")[:10] in forward_dates
                ]
                l4_predictions = [
                    *indexed_l4_predictions,
                    *forward_l4_predictions,
                ]
                l4_prediction_evidence = {
                    **l4_prediction_evidence,
                    "schema_version": "l4-chronological-oof-indexed-base-plus-forward-v1",
                    "base_rows_reused": len(indexed_l4_predictions),
                    "forward_rows_built": len(forward_l4_predictions),
                    "base_materialization_rewritten": False,
                }
            else:
                l4_predictions = rebuilt_l4_predictions
        candidate_l4_predictions = _without_frozen_forward_rows(l4_predictions)
        if not candidate_l4_predictions:
            raise ValueError("active8_oof_candidate_base_l4_predictions_missing")
        fusion_rows = build_fusion_oof_rows(
            candidate_snapshot_rows,
            candidate_l4_predictions,
            knowledge_cutoff_date=req.knowledge_cutoff_date,
            query_fn=learning_client.query,
        )
        fusion_result = build_allocator_ev_fusion_artifact_from_rows(
            fusion_rows,
            trained_until=candidate_trained_until,
            knowledge_cutoff_date=req.knowledge_cutoff_date,
            generation_mode="purged_oof",
            cohort_id=req.cohort_id,
            artifact_generated_at=f"{req.knowledge_cutoff_date}T00:00:00+00:00",
        )
        shadow_evaluation_packets = None
        forward_shadow_coverage = None
        serving_forward_guard = None
        candidate_forward_evaluation = None
        paired_nav_maturity = None
        if req.persist_forward_shadow_coverage:
            paired_nav_maturity = _materialize_nav_with_reviews(
                business_date=req.knowledge_cutoff_date, learning_client=learning_client)
        if forward_extension and req.persist_forward_shadow_coverage:
            forward_shadow_coverage = persist_verified_oof_forward_coverage(
                cohort_id=req.cohort_id,
                base_manifest_checksum=str(manifest["manifest_checksum"]),
                extension_manifest_path=str(req.forward_extension_manifest_path),
                extension_manifest=forward_extension,
                knowledge_cutoff_date=req.knowledge_cutoff_date,
                snapshot_rows=snapshot_rows,
                snapshot_evidence=snapshot_evidence,
                l4_predictions=l4_predictions,
                l4_prediction_evidence=l4_prediction_evidence,
                batch_fn=learning_client.batch_execute,
            )
        if forward_extension:
            # Never relabel the base-only candidate as an extended evaluation.
            # Daily diagnostic results have their own verified population.
            if req.persist_forward_shadow_coverage:
                from services.expected_return_rolling_diagnostic import build_rolling_diagnostics
                rolling = build_rolling_diagnostics(
                    snapshot_rows=snapshot_rows, l4_predictions=l4_predictions,
                    cohort_id=req.cohort_id, knowledge_cutoff_date=req.knowledge_cutoff_date,
                    extension_dates=forward_extension["dates"],
                    build_fusion_rows=build_fusion_oof_rows, query_fn=learning_client.query,
                )
                shadow_evaluation_packets = archive_ev_shadow_evaluation_packets(
                    bucket=bucket,
                    cohort_id=req.cohort_id,
                    business_date=req.knowledge_cutoff_date,
                    base_manifest_checksum=str(manifest["manifest_checksum"]),
                    extension_manifest=forward_extension,
                    l4_result=rolling["l4_alpha_ev"],
                    fusion_result=rolling["allocator_ev_fusion"],
                    forward_row_count=len(forward_prediction_rows),
                    execute_fn=learning_client.execute,
                )
                serving_forward_guard = evaluate_serving_forward_guard(
                    as_of_date=req.knowledge_cutoff_date,
                )
                candidate_forward_evaluation = evaluate_expected_return_candidates_forward(
                    bucket=bucket,
                    cohort_id=req.cohort_id,
                    business_date=req.knowledge_cutoff_date,
                    extension_manifest_checksum=str(forward_extension["manifest_checksum"]),
                    snapshot_rows=snapshot_rows,
                    native_rows=native_rows,
                    build_fusion_rows_fn=build_fusion_oof_rows,
                    query_fn=learning_client.query,
                    batch_fn=learning_client.batch_execute,
                    base_trained_until=candidate_trained_until,
                )
        elif reuse_indexed:
            forward_shadow_coverage = load_verified_oof_forward_coverage(
                cohort_id=req.cohort_id,
                base_manifest_checksum=str(manifest["manifest_checksum"]),
                knowledge_cutoff_date=req.knowledge_cutoff_date,
                query_fn=learning_client.query,
            )
        durable_shadow_base_materialization = bool(
            forward_extension and req.persist_forward_shadow_coverage
        )
        persistence_prediction_rows = (
            _without_frozen_forward_rows(prediction_rows)
            if durable_shadow_base_materialization else prediction_rows
        )
        persistence_snapshot_rows = (
            _without_frozen_forward_rows(snapshot_rows)
            if durable_shadow_base_materialization else snapshot_rows
        )
        persistence_l4_predictions = (
            _without_frozen_forward_rows(l4_predictions)
            if durable_shadow_base_materialization else l4_predictions
        )
        full_fit_plan = build_oof_full_fit_dispatch_plan(manifest)
        persistence = (
            {
                "status": "idempotent_ready",
                "cohort_id": req.cohort_id,
                "prediction_storage_mode": "gcs_indexed_v1",
                "source": "checksum_verified_indexed_loader",
                "counts": {
                    "materialized_artifact_rows": len(materialized_indexes),
                    "indexed_snapshot_rows": int(
                        indexed_loader_evidence.get("snapshot_rows_loaded") or 0
                    ),
                    "indexed_l4_prediction_rows": int(
                        indexed_loader_evidence.get("l4_rows_loaded") or 0
                    ),
                },
            }
            if reuse_indexed
            else persist_oof_cohort(
                manifest=manifest,
                prediction_rows=persistence_prediction_rows,
                snapshot_rows=persistence_snapshot_rows,
                l4_predictions=persistence_l4_predictions,
                bucket=bucket,
                knowledge_cutoff_date=req.knowledge_cutoff_date,
                dry_run=req.dry_run and not durable_shadow_base_materialization,
                prediction_storage_mode=req.prediction_storage_mode,
                query_fn=learning_client.query,
                batch_fn=learning_client.batch_execute,
                execute_fn=learning_client.execute,
            )
        )
        parity = None
        promoted = False
        promoted_by_owner = {"l4_alpha_ev": False, "allocator_ev_fusion": False}
        promotion_error = None
        promotion_errors_by_owner: dict[str, Any] = {}
        promotion_response: dict[str, Any] | None = None
        candidate_artifacts = None
        promotion_receipts = None
        promotion_receipt_error = None
        notification_sent = False
        opb_refresh: dict[str, Any] | None = None
        candidate_forward_promotion_response: dict[str, Any] | None = None
        candidate_forward_promotion_error: str | None = None
        if (
            req.promote_exact_candidates
            and isinstance(candidate_forward_evaluation, dict)
            and candidate_forward_evaluation.get("promotion_payload")
        ):
            from services.worker_config_client import worker_fetch

            try:
                from services.paired_nav_daily_adoption import nav_worker_timeout
                candidate_forward_promotion_response = await worker_fetch(
                    "/api/admin/config/expected-return/promote",
                    method="POST",
                    json_body=candidate_forward_evaluation["promotion_payload"],
                    timeout=nav_worker_timeout(2 * len(candidate_forward_evaluation['promotion_payload'])),
                )
                promotion_closure = _candidate_forward_promotion_closure(
                    candidate_forward_evaluation["promotion_payload"],
                    candidate_forward_promotion_response,
                    business_date=req.knowledge_cutoff_date,
                )
                promoted_by_owner.update(promotion_closure["promoted_by_owner"])
                promotion_errors_by_owner.update(promotion_closure["errors_by_owner"])
                promoted = bool(promotion_closure["promoted_any"])
                if not promotion_closure["processing_complete"]:
                    candidate_forward_promotion_error = (
                        "exact_candidate_forward_promotion_incomplete:"
                        + ",".join(promotion_closure["failed_owners"])
                    )
                if promoted:
                    try:
                        opb_refresh = await _refresh_expected_return_opb(req.knowledge_cutoff_date, 'auto')
                    except Exception as exc:  # noqa: BLE001 - promotion is durable; retry OPB closure.
                        opb_refresh = {"status": "failed", "error": str(exc)}
            except Exception as exc:  # noqa: BLE001 - evidence stays durable; promotion fails closed.
                candidate_forward_promotion_error = str(exc)
        opb_retry_owner = _candidate_forward_opb_retry_owner(
            candidate_forward_evaluation
        )
        if (
            req.promote_exact_candidates
            and not promoted
            and not candidate_forward_promotion_error
            and opb_retry_owner
        ):
            # A previous attempt may have committed the serving pointer and
            # then failed its OPB projection. Retry that closure idempotently
            # before writing the terminal lifecycle receipt.
            from services.worker_config_client import worker_fetch

            try:
                opb_refresh = await _refresh_expected_return_opb(req.knowledge_cutoff_date, 'auto')
            except Exception as exc:  # noqa: BLE001 - retry until OPB closure is durable.
                opb_refresh = {"status": "failed", "error": str(exc)}
        l4_artifact = l4_result.get("artifact") if isinstance(l4_result, dict) else None
        fusion_artifact = fusion_result.get("artifact") if isinstance(fusion_result, dict) else None
        l4_decision = str((l4_result.get("validation_packet") or {}).get("decision") or "")
        fusion_decision = str((fusion_result.get("validation_packet") or {}).get("decision") or "")
        fusion_tier = str(
            ((fusion_result.get("validation_packet") or {}).get("promotion") or {}).get("tier")
            or (fusion_artifact or {}).get("promotion_tier")
            or ""
        )
        l4_promotion_allowed = False
        fusion_promotion_allowed = False
        if (
            not req.dry_run
            and l4_decision == "PASS"
        ):
            from services.ev_operational_parity import assess_ev_operational_parity
            from services.worker_config_client import worker_fetch

            def _assess_ev_parity_sync():
                latest_rows = CORE_D1_CLIENT.query(
                    """
                    SELECT MAX(date) prediction_date
                    FROM daily_recommendations
                    WHERE json_extract(score_components, '$.semanticVersion') = ?
                    """,
                    ["score-v2-active8-components-v3"],
                )
                ld = str((latest_rows[0] if latest_rows else {}).get("prediction_date") or "")
                p_rows = load_native_pit_component_rows([{"prediction_date": ld}]) if ld else []
                return assess_ev_operational_parity(
                    l4_artifact=l4_artifact,
                    fusion_artifact=fusion_artifact,
                    native_rows=p_rows,
                )

            parity = await asyncio.to_thread(_assess_ev_parity_sync)
            owner_parity = (
                parity.get("owner_decisions")
                if isinstance(parity.get("owner_decisions"), dict)
                else {}
            )
            l4_promotion_allowed = bool(
                l4_decision == "PASS"
                and (owner_parity.get("l4_alpha_ev") or {}).get("decision") == "PASS"
            )
            fusion_promotion_allowed = bool(
                l4_promotion_allowed
                and fusion_decision == "PASS"
                and fusion_tier == "primary"
                and (owner_parity.get("allocator_ev_fusion") or {}).get("decision") == "PASS"
            )
            candidate_artifacts = archive_ev_candidate_artifacts(
                bucket=bucket,
                cohort_id=req.cohort_id,
                source_run_date=req.knowledge_cutoff_date,
                manifest_path=path,
                lifecycle_cadence=req.lifecycle_cadence,
                l4_result=l4_result,
                fusion_result=fusion_result,
                parity=parity,
                promoted=False,
            )
            if req.promote and l4_promotion_allowed:
                promotion_payload: dict[str, Any] = {
                    "l4_alpha_ev": {
                        "artifact_id": (candidate_artifacts.get("l4_alpha_ev") or {}).get("artifact_id"),
                        "artifact": l4_artifact,
                        "validation_packet": l4_result.get("validation_packet") or {},
                        "operational_parity": parity,
                        "cohort_id": req.cohort_id,
                        "source_run_date": req.knowledge_cutoff_date,
                        "cadence": req.lifecycle_cadence,
                        "artifact_path": (candidate_artifacts.get("l4_alpha_ev") or {}).get("path"),
                        "artifact_checksum": (candidate_artifacts.get("l4_alpha_ev") or {}).get("checksum"),
                    },
                }
                if fusion_promotion_allowed:
                    promotion_payload["allocator_ev_fusion"] = {
                        "artifact_id": (candidate_artifacts.get("allocator_ev_fusion") or {}).get("artifact_id"),
                        "artifact": fusion_artifact,
                        "validation_packet": fusion_result.get("validation_packet") or {},
                        "operational_parity": parity,
                        "cohort_id": req.cohort_id,
                        "source_run_date": req.knowledge_cutoff_date,
                        "cadence": req.lifecycle_cadence,
                        "artifact_path": (candidate_artifacts.get("allocator_ev_fusion") or {}).get("path"),
                        "artifact_checksum": (candidate_artifacts.get("allocator_ev_fusion") or {}).get("checksum"),
                    }
                try:
                    promotion_response = await worker_fetch(
                        "/api/admin/config/expected-return/promote",
                        method="POST",
                        json_body=promotion_payload,
                        timeout=30.0,
                    )
                    outcomes = (
                        promotion_response.get("outcomes")
                        if isinstance(promotion_response.get("outcomes"), dict)
                        else {}
                    )
                    for owner in promoted_by_owner:
                        outcome = outcomes.get(owner) if isinstance(outcomes.get(owner), dict) else {}
                        promoted_by_owner[owner] = outcome.get("promoted") is True
                        if outcome and outcome.get("promoted") is not True:
                            promotion_errors_by_owner[owner] = outcome.get("blockers") or ["promotion_not_confirmed"]
                    promoted = any(promoted_by_owner.values())
                    if not promoted:
                        promotion_error = "expected_return_owner_promotion_not_confirmed"
                    else:
                        try:
                            opb_refresh = await _refresh_expected_return_opb(req.knowledge_cutoff_date, 'auto')
                        except Exception as exc:  # noqa: BLE001 - EV promotion is durable; daily lifecycle retries OPB.
                            opb_refresh = {"status": "failed", "error": str(exc)}
                        try:
                            from services.discord_alert import alert_lifecycle

                            notification_sent = await asyncio.to_thread(
                                alert_lifecycle,
                                event="promote",
                                model_name=(
                                    "L4+Fusion OOF"
                                    if promoted_by_owner["allocator_ev_fusion"]
                                    else "L4 OOF"
                                ),
                                from_status="offline_candidate",
                                to_status="production",
                                reason="owner-specific purged OOF quality and native operational parity PASS",
                                metrics={
                                    "cohort_id": req.cohort_id,
                                    "knowledge_cutoff_date": req.knowledge_cutoff_date,
                                    "promoted_by_owner": promoted_by_owner,
                                    "l4_serving_coverage": parity.get("l4_serving_coverage"),
                                    "fusion_serving_coverage": parity.get("fusion_serving_coverage"),
                                    "feature_mismatch_count": parity.get("feature_mismatch_count"),
                                },
                            )
                        except Exception:  # noqa: BLE001 - alert is non-blocking after durable promotion evidence.
                            notification_sent = False
                except Exception as exc:  # noqa: BLE001
                    promotion_error = str(exc)
            if promoted:
                try:
                    promotion_receipts = archive_ev_candidate_artifacts(
                        bucket=bucket,
                        cohort_id=req.cohort_id,
                        source_run_date=req.knowledge_cutoff_date,
                        manifest_path=path,
                        lifecycle_cadence=req.lifecycle_cadence,
                        l4_result=l4_result,
                        fusion_result=fusion_result,
                        parity=parity,
                        promoted=promoted_by_owner,
                        register_candidate=False,
                    )
                except Exception as exc:  # noqa: BLE001 - config mutation already has Worker audit snapshot.
                    promotion_receipt_error = str(exc)
        full_fit_dispatch = full_fit_plan
        if not req.dry_run and req.dispatch_full_fit:
            full_fit_dispatch = await dispatch_oof_full_fit_training(
                manifest=manifest,
                knowledge_cutoff_date=req.knowledge_cutoff_date,
                bucket=bucket,
                lifecycle_cadence=req.lifecycle_cadence,
                allow_new_dispatch=not req.full_fit_poll_only,
                full_fit_producer=effective_full_fit_producer,
            )
        if (
            not req.dry_run
            and candidate_artifacts is None
            and not durable_shadow_base_materialization
        ):
            candidate_artifacts = archive_ev_candidate_artifacts(
                bucket=bucket,
                cohort_id=req.cohort_id,
                source_run_date=req.knowledge_cutoff_date,
                manifest_path=path,
                lifecycle_cadence=req.lifecycle_cadence,
                l4_result=l4_result,
                fusion_result=fusion_result,
                parity=parity,
                promoted=False,
            )
        physical_prediction_dates = sorted({
            str(row.get("prediction_date") or "")[:10]
            for row in prediction_rows
            if str(row.get("prediction_date") or "")[:10]
        })
        base_prediction_dates = sorted({
            str(row.get("prediction_date") or "")[:10]
            for row in prediction_rows[:len(prediction_rows) - len(forward_prediction_rows)]
            if str(row.get("prediction_date") or "")[:10]
        })
        persisted_forward_max = str(
            (forward_shadow_coverage or {}).get("max_date") or ""
        )[:10]
        base_prediction_max = (
            base_prediction_dates[-1]
            if base_prediction_dates
            else str(manifest.get("end_date") or "")[:10]
            if reuse_indexed
            else ""
        )
        effective_prediction_max = max(
            [
                value
                for value in (
                    physical_prediction_dates[-1] if physical_prediction_dates else "",
                    base_prediction_max,
                    persisted_forward_max,
                )
                if value
            ],
            default="",
        )
        return {
            "status": "dry_run" if req.dry_run else "materialized",
            "cohort_id": req.cohort_id,
            "prediction_rows": len(prediction_rows),
            "base_prediction_rows": len(prediction_rows) - len(forward_prediction_rows),
            "forward_prediction_rows": len(forward_prediction_rows),
            "forward_extension": forward_extension,
            "durable_shadow_base_materialization": durable_shadow_base_materialization,
            "forward_shadow_coverage": forward_shadow_coverage,
            "shadow_evaluation_packets": shadow_evaluation_packets,
            "serving_forward_guard": serving_forward_guard,
            "candidate_forward_evaluation": candidate_forward_evaluation,
            "paired_nav_maturity": paired_nav_maturity,
            "candidate_forward_promotion_response": candidate_forward_promotion_response,
            "candidate_forward_promotion_error": candidate_forward_promotion_error,
            "physical_prediction_coverage": {
                "date_count": len(physical_prediction_dates) or None,
                "min_date": physical_prediction_dates[0] if physical_prediction_dates else None,
                "max_date": effective_prediction_max or None,
                "base_max_date": base_prediction_max or None,
                "forward_max_date": persisted_forward_max or None,
                "manifest_declared_end_date": str(manifest.get("end_date") or "")[:10],
                "declared_end_matches_physical": bool(
                    base_prediction_max
                    and base_prediction_max == str(manifest.get("end_date") or "")[:10]
                ),
            },
            "native_pit_rows": len(native_rows),
            "fundamental_pit_rows": len(fundamental_quality_by_key),
            "snapshot_evidence": snapshot_evidence,
            "l4_result": l4_result,
            "l4_prediction_evidence": l4_prediction_evidence,
            "fusion_result": fusion_result,
            "fusion_rows": len(fusion_rows),
            "persistence": persistence,
            "operational_parity": parity,
            "promoted": promoted,
            "promoted_by_owner": promoted_by_owner,
            "promotion_error": promotion_error,
            "promotion_errors_by_owner": promotion_errors_by_owner,
            "promotion_response": promotion_response,
            "candidate_artifacts": candidate_artifacts,
            "promotion_receipts": promotion_receipts,
            "promotion_receipt_error": promotion_receipt_error,
            "notification_sent": notification_sent,
            "opb_refresh": opb_refresh,
            "full_fit_dispatch": full_fit_dispatch,
            "full_fit_retry_required": bool(full_fit_dispatch.get("retry_required")),
            "promotion_allowed": l4_promotion_allowed or fusion_promotion_allowed,
            "promotion_allowed_by_owner": {
                "l4_alpha_ev": l4_promotion_allowed,
                "allocator_ev_fusion": fusion_promotion_allowed,
            },
            "fusion_promotion_tier": fusion_tier,
            "promotion_reason": (
                "owner_specific_offline_oof_quality_and_native_operational_parity_pass"
                if promoted
                else "no_owner_passed_quality_parity_and_promotion_packet_gates"
            ),
        }
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


class OofLifecycleRequest(BaseModel):
    cadence: str = "daily"
    model_profile_schema_version: str = "active8-release-model-profiles-v3"
    end_date: str | None = None
    dry_run: bool = False
    promote: bool = True
    dispatch_full_fit: bool = False
    expected_cohort_id: str | None = None
    continuation_attempt: int = Field(default=0, ge=0, le=COMPUTE_WAIT_MAX_ATTEMPTS)
    continuation_only: bool = False
    scheduler_ticket_id: str | None = None
    scheduler_run_id: str | None = None
    oof_producer: Literal["modal", "colab"] = "modal"
    full_fit_producer: Literal["modal", "colab"] = "modal"
    # Card #996 §4: GPU the Colab full-fit must run on. Persisted in dispatch.json for continuations.
    full_fit_gpu_type: Literal["A100", "L4"] | None = None


def _require_explicit_or_persisted_monthly_producers(
    *,
    cadence: str,
    oof_producer_explicit: bool,
    full_fit_producer_explicit: bool,
    persisted_oof_producer: str | None,
    persisted_full_fit_producer: str | None,
) -> None:
    """Card #1040: Fail closed when `cadence == 'monthly'` omits `oof_producer`/`full_fit_producer`
    and has no persisted values in `dispatch.json` (never silently defaults to `'modal'`)."""
    if str(cadence or "").strip().lower() != "monthly":
        return
    missing: list[str] = []
    if not oof_producer_explicit and persisted_oof_producer is None:
        missing.append("oof_producer")
    if not full_fit_producer_explicit and persisted_full_fit_producer is None:
        missing.append("full_fit_producer")
    if missing:
        raise HTTPException(
            status_code=422,
            detail=(
                f"monthly_oof_lifecycle_requires_explicit_producers:missing={','.join(missing)}"
                ":monthly cadence must specify oof_producer and full_fit_producer explicitly "
                "(or continue a batch with persisted dispatch.json values; never defaults to modal)"
            ),
        )


# KD-03: normal load is ~6 indexed D1 reads per window (seconds); this only caps a hung D1.
HMM_WINDOW_ENV_DEADLINE_S = 180
OOF_TRAIN_SESSIONS = 60
OOF_TEST_SESSIONS = 10
# R33 candidates serve about one month (~21 sessions) after their full-fit. Each
# OOF test window spans the same distance so OOF is not more optimistic than serving.
R33_OOF_TEST_SESSIONS = 21
OOF_PROMOTION_MIN_FOLDS = 5
OOF_LABEL_PURGE_SESSIONS = 5


def _oof_training_min_folds(profile: str) -> int:
    # The formal131 profiles (TimeXer arms and the four-model R33) share enough history for nested L3/head/MLP OOF.
    # Five folds leave 30 native L4 dates, 19 anchor dates and zero MLP OOF dates.
    # Seven leave 50 native L4 dates, preserving all three purge boundaries.
    # This is training support, NOT a change to the five-fold offline/NAV gate.
    from services.active8_release_model_profiles import TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA
    return 7 if profile in (TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA, *PROFILES131) else OOF_PROMOTION_MIN_FOLDS
def _oof_test_sessions(profile: str) -> int:
    return R33_OOF_TEST_SESSIONS if profile == R33_PROFILE else OOF_TEST_SESSIONS


from services.alpha_model_roster import R33_MODELS as _R33_ROSTER_MODELS

R33_DISABLEABLE_FAMILIES = frozenset(_R33_ROSTER_MODELS)
R33_MIN_ACTIVE_FAMILIES = 1


def _r33_disabled_families() -> tuple[str, ...]:
    """Parse R33_FAMILY_DISABLED env (Card #713-D4F / Card #865 TY-11).

    Accepts any comma-separated subset of R33_MODELS (all 10 base families; subtract-only).
    Unknown tokens, retired/challenger names, case mismatches, or empty comma tokens fail closed
    with ValueError('r33_family_disable_invalid:...').
    """
    from services.alpha_model_roster import R33_MODELS

    raw = os.environ.get("R33_FAMILY_DISABLED", "")
    if not raw.strip():
        return ()
    parts = [part.strip() for part in raw.split(",")]
    if any(not part for part in parts):
        raise ValueError("r33_family_disable_invalid:empty_token")
    invalid = sorted({part for part in parts if part not in R33_DISABLEABLE_FAMILIES})
    if invalid:
        raise ValueError("r33_family_disable_invalid:" + ",".join(invalid))
    disabled = set(parts)
    return tuple(name for name in R33_MODELS if name in disabled)


def _r33_active_training_model_set() -> tuple[str, ...]:
    """Effective R33 training model_set = R33_MODELS minus R33_FAMILY_DISABLED.

    Subtract-only: preserves canonical R33_MODELS slot order and requires at least
    R33_MIN_ACTIVE_FAMILIES (1) remaining family; disabling all families fails closed.
    """
    from services.alpha_model_roster import R33_MODELS, is_r33_training_model_set

    disabled = set(_r33_disabled_families())
    model_set = tuple(name for name in R33_MODELS if name not in disabled)
    if len(model_set) < R33_MIN_ACTIVE_FAMILIES:
        raise ValueError(
            f"r33_family_disable_invalid:min_active_families_not_met:"
            f"remaining={len(model_set)}:min={R33_MIN_ACTIVE_FAMILIES}"
        )
    if not is_r33_training_model_set(model_set):
        raise ValueError("r33_family_disable_invalid:model_set_invalid")
    return model_set


def _r33_challenger_models() -> list[str]:
    return [name.strip() for name in os.environ.get("R33_OOF_CHALLENGER_MODELS", "").split(",") if name.strip()]


def _r33_challengers_disabled() -> bool:
    """Kill switch: an empty override cannot turn the Modal lifecycle slots off."""
    return os.environ.get("R33_OOF_CHALLENGERS_DISABLED", "").strip() == "1"


def _r33_research_arm_options() -> dict:
    """C28-11 research arms: on by default. R33_RESEARCH_ARMS_DISABLED=1 turns them off,
    R33_RESEARCH_ARMS=a,b runs a subset, R33_RESEARCH_ARMS_DEADLINE_UTC overrides the hard stop."""
    if os.environ.get("R33_RESEARCH_ARMS_DISABLED", "").strip() == "1":
        return {"research_arms_disabled": True}
    names = [name.strip() for name in os.environ.get("R33_RESEARCH_ARMS", "").split(",") if name.strip()]
    deadline = os.environ.get("R33_RESEARCH_ARMS_DEADLINE_UTC", "").strip()
    return {**({"research_arms": names} if names else {}),
            **({"research_arms_deadline_utc": deadline} if deadline else {})}
OOF_MIN_MATURE_SESSIONS = (
    OOF_TRAIN_SESSIONS + OOF_TEST_SESSIONS * OOF_PROMOTION_MIN_FOLDS
)
OOF_SCORE_SEMANTIC_VERSION = "same-market-same-date-average-tie-percentile-rank-v2"
OOF_FEATURE_SEMANTIC_VERSION = "formal137-pit-asof-source-quality-v3"
OOF_FEATURE_IMPUTATION_SEMANTIC_VERSION = "prior_252_row_median_then_zero_v2"
OOF_COHORT_ID_VERSION = "v9-feature-semantic-source-attested"
# R33 cohorts carry their roster: the seven-model G5 #3 cohort of 2026-11-07 keeps its own
# write-once OOF checks and fold artifacts, which a cohort of another roster must never read back.
# The tag is derived from the roster (Q4, Wei 2026-11-12); the November four-model roster keeps
# the "core4" name its 2026-11-09 cohort was written under.
_R33_LEGACY_COHORT_TAGS = {("LightGBM", "ExtraTrees", "TabM", "GNN"): "core4"}


def r33_roster_cohort_tag(roster) -> str:
    import hashlib
    from services.alpha_model_roster import validate_r33_roster
    roster = validate_r33_roster(tuple(roster))
    return _R33_LEGACY_COHORT_TAGS.get(roster) or "r" + hashlib.sha256(",".join(roster).encode()).hexdigest()[:8]


def _r33_training_roster_tag() -> str:
    from services.alpha_model_roster import R33_MODELS
    return r33_roster_cohort_tag(R33_MODELS)


R33_ROSTER_COHORT_TAG = _r33_training_roster_tag()
OOF_LIFECYCLE_RECEIPT_SCHEMA_VERSION = "active8-oof-lifecycle-receipt-v17-nav-inventory-native-frontier"


def _materialize_nav_with_reviews(*, business_date, learning_client, now=None, active_owners=None):
    """All daily/weekly callers share the same bounded verified-read scope."""
    from services.paired_nav_read_cache import reuse_verified_cold_reads
    from services.paired_nav_evidence import reuse_verified_nav_evidence
    with reuse_verified_cold_reads(), reuse_verified_nav_evidence():
        return _materialize_nav_with_reviews_scoped(
            business_date=business_date, learning_client=learning_client, now=now, active_owners=active_owners)


def _materialize_nav_with_reviews_scoped(*, business_date, learning_client, now=None, active_owners=None):
    """Accounting first, then owned daily reviews; never cache a verdict globally."""
    from services.paired_nav_journal import mature_staged_pairs
    from services.paired_nav_daily_review import run_daily_nav_reviews, NavDailyReviewIncomplete
    scope = None
    accounting_query = learning_client.query
    if active_owners is not None:
        from services.strategy_nav_accounting_scope import StrategyAccountingScope
        scope = StrategyAccountingScope(accounting_query, active_owners)
        accounting_query = scope.query
    result = mature_staged_pairs(business_date=business_date,
        query=accounting_query, writer=learning_client.batch_execute, now=now)
    if scope is not None:
        result['accounting_active_owners'] = sorted(scope.active_owners)
        result['retained_inactive_execution_snapshots'] = list(scope.retained.values())
    atomic_writer = getattr(learning_client, 'atomic_batch_execute', None)
    if not callable(atomic_writer):
        raise RuntimeError('paired_nav_review_atomic_writer_missing')
    result['family_reviews'] = run_daily_nav_reviews(business_date=business_date,
        query=learning_client.query, writer=atomic_writer, now=now,
        **({'active_owners':active_owners} if active_owners is not None else {}))
    if result['family_reviews']['failures']:
        raise NavDailyReviewIncomplete(result)
    return result


def _candidate_forward_promotion_closure(
    requested_payload: dict[str, Any],
    response: dict[str, Any],
    *, business_date: str | None = None,
) -> dict[str, Any]:
    owners = ("l4_alpha_ev", "allocator_ev_fusion")
    requested = [owner for owner in owners if isinstance(requested_payload.get(owner), dict)]
    outcomes = response.get("outcomes") if isinstance(response.get("outcomes"), dict) else {}
    promoted_by_owner = {owner: False for owner in owners}
    errors_by_owner: dict[str, list[str]] = {}
    waiting_by_owner: dict[str, dict[str, Any]] = {}
    for owner in requested:
        outcome = outcomes.get(owner) if isinstance(outcomes.get(owner), dict) else {}
        if outcome.get('status') == 'waiting':
            from services.paired_nav_daily_adoption import candidate_comparison_wait
            candidate = requested_payload[owner]
            waiting_by_owner[owner] = candidate_comparison_wait(candidate, outcome,
                business_date=business_date, owner=owner)
            continue
        promoted_by_owner[owner] = outcome.get("promoted") is True
        if promoted_by_owner[owner]:
            commit = outcome.get('pointer_commit') or {}
            candidate = requested_payload[owner]
            expected_version = (candidate.get('artifact') or {}).get('model_version')
            if (not isinstance(commit, dict) or not expected_version
                    or outcome.get('model_version') != expected_version
                    or commit.get('artifact_id') != candidate.get('artifact_id')
                    or not re.fullmatch('[0-9a-f]{64}', str(commit.get('payload_checksum') or ''))):
                promoted_by_owner[owner] = False
                errors_by_owner[owner] = ['pointer_commit_identity_unverified']
                continue
            if 'config_projection_error' not in outcome:
                errors_by_owner[owner] = ['config_projection_receipt_missing']
            elif outcome.get('config_projection_error'):
                # Pointer success is real; the remaining projection must retry.
                errors_by_owner[owner] = ['config_projection_incomplete']
        if not promoted_by_owner[owner]:
            blockers = outcome.get("blockers") if isinstance(outcome.get("blockers"), list) else []
            errors_by_owner[owner] = [str(value) for value in blockers] or [
                "promotion_outcome_missing_or_not_confirmed"
            ]
    return {
        "requested_owners": requested,
        "promoted_by_owner": promoted_by_owner,
        "errors_by_owner": errors_by_owner,
        "promoted_any": any(promoted_by_owner.values()),
        "complete": bool(requested) and not errors_by_owner and not waiting_by_owner,
        "processing_complete": bool(requested) and not errors_by_owner,
        "waiting_by_owner": waiting_by_owner,
        "failed_owners": list(errors_by_owner),
    }


def _candidate_forward_requires_retry(evaluation: Any) -> bool:
    """Main NAV decisions can be ready while diagnostic repair remains due."""
    return (not isinstance(evaluation, dict)
        or evaluation.get('status') not in {'waiting_for_preoutcome_locked_mature_dates', 'evaluated'}
        or bool(evaluation.get('diagnostics_retry_required'))
        or bool(evaluation.get('diagnostic_failures')))


async def _refresh_expected_return_opb(business_date: str, owner: str) -> dict[str, Any]:
    """Require the actual synchronous Worker owner/result, not transport ACK."""
    from services.worker_config_client import worker_fetch
    allowed_owners = {'l4_alpha_ev', 'allocator_ev_fusion'}
    if owner not in allowed_owners | {'auto'}:
        raise ValueError('opb_refresh_owner_invalid')
    response = await worker_fetch('/api/admin/trigger/opb-arm-prior-refresh'
        f'?sync=1&date={business_date}&expected_return_owner={owner}', method='POST', timeout=120.0)
    summary = response.get('result') if isinstance(response, dict) else None
    tokens = summary.split() if isinstance(summary, str) else []
    pairs = [token.split('=', 1) for token in tokens[1:] if '=' in token]
    fields = dict(pairs)
    if (not isinstance(response, dict) or response.get('success') is not True
            or response.get('mode') == 'async' or not tokens or tokens[0] != 'opb_arm_prior_refresh'
            or len(fields) != len(pairs) or fields.get('status') != 'candidate_registered'
            or fields.get('scope') != 'candidate_registration'
            or fields.get('receipt') != 'opb-candidate-registration-v1'
            or fields.get('registered') != '1' or fields.get('promotion_owner') != 'daily_nav'
            or fields.get('date') != business_date or not fields.get('artifact')
            or not re.fullmatch('[0-9a-f]{64}', fields.get('checksum', ''))
            or fields.get('owner') not in allowed_owners
            or (owner != 'auto' and fields.get('owner') != owner)
            or fields.get('promoted') != '0'):
        raise RuntimeError('opb_refresh_receipt_unverified')
    return {**response, 'status': 'completed', 'owner': fields['owner'],
            'completion_scope': 'candidate_registration', 'promoted': False}


def _candidate_forward_opb_retry_owner(
    candidate_forward_evaluation: dict[str, Any] | None,
) -> str | None:
    evaluation = (
        candidate_forward_evaluation
        if isinstance(candidate_forward_evaluation, dict)
        else {}
    )
    states = evaluation.get("candidate_states")
    states = states if isinstance(states, dict) else {}
    if str(states.get("allocator_ev_fusion") or "").lower() == "production":
        return "allocator_ev_fusion"
    if str(states.get("l4_alpha_ev") or "").lower() == "production":
        return "l4_alpha_ev"
    return None


def _runtime_source_sha() -> str:
    source_sha = str(os.environ.get("STOCKVISION_SOURCE_SHA") or "").strip().lower()
    if len(source_sha) != 40 or any(char not in "0123456789abcdef" for char in source_sha):
        raise RuntimeError("stockvision_source_sha_missing_or_invalid")
    return source_sha


def _oof_lifecycle_materialization_controls(
    *,
    cadence: str,
    requested_dry_run: bool,
    requested_promote: bool,
    requested_dispatch_full_fit: bool,
    forward_extension_manifest_path: str | None,
) -> dict[str, bool]:
    """Keep frozen forward inference shadow-only without blocking daily closure."""

    frozen_forward_shadow = bool(str(forward_extension_manifest_path or "").strip())
    if frozen_forward_shadow:
        return {
            "dry_run": True,
            "confirm": False,
            "promote": False,
            "dispatch_full_fit": False,
            "frozen_forward_shadow": True,
            # The materializer remains shadow-only, while the independent
            # exact-candidate evaluator may promote an already-passed packet.
            "exact_candidate_promotion_requested": bool(
                cadence == "daily" and requested_promote and not requested_dry_run
            ),
        }
    return {
        "dry_run": requested_dry_run,
        "confirm": not requested_dry_run,
        # Offline cohort materialization is candidate generation only. The
        # sole promotion path is promote_exact_candidates below, which is
        # bound to a daily post-freeze evaluator packet.
        "promote": False,
        "dispatch_full_fit": requested_dispatch_full_fit,
        "frozen_forward_shadow": False,
        "exact_candidate_promotion_requested": bool(
            cadence == "daily" and requested_promote and not requested_dry_run
        ),
    }


def _daily_cohort_batch_ready(manifest: dict, mature_dates: list[str], physical_dates: list[str]) -> bool:
    """Only a complete new physical OOS batch may advance the existing parent."""
    return bool(
        manifest.get("start_date") in mature_dates
        and int(manifest.get("train_window_days") or 0) == OOF_TRAIN_SESSIONS
        and int(manifest.get("test_window_days") or 0) == OOF_TEST_SESSIONS
        and manifest.get("target_semantic_version") == _OOF_TARGET_SEMANTIC_VERSION
        and manifest.get("score_semantic_version") == OOF_SCORE_SEMANTIC_VERSION
        and len(manifest.get("windows") or []) >= OOF_PROMOTION_MIN_FOLDS
        and physical_dates
        and len({day for day in mature_dates if day > max(physical_dates)}) >= OOF_TEST_SESSIONS
    )


def _active_oof_materialization_policy_version() -> str:
    from services.active8_oof_cohort_materializer import OOF_PIT_ELIGIBILITY_POLICY_VERSION

    return OOF_PIT_ELIGIBILITY_POLICY_VERSION


def _oof_lifecycle_receipt_path(
    cohort_id: str,
    knowledge_cutoff_date: str,
    cadence: str,
) -> str:
    return (
        f"walk_forward/oof_cohorts/{cohort_id}/lifecycle/"
        f"{knowledge_cutoff_date}.{cadence}.json"
    )


def _oof_lifecycle_receipt_matches_active_policy(
    receipt: dict[str, Any],
    *,
    cadence: str,
    require_full_fit: bool,
    expected_calendar: dict[str, Any] | None = None,
) -> bool:
    evidence = receipt.get("evidence_closure")
    evidence = evidence if isinstance(evidence, dict) else {}
    full_fit = receipt.get("full_fit_dispatch")
    full_fit = full_fit if isinstance(full_fit, dict) else {}
    receipt_calendar = receipt.get("calendar")
    receipt_calendar = receipt_calendar if isinstance(receipt_calendar, dict) else {}
    physical_coverage = receipt.get("physical_prediction_coverage")
    physical_coverage = (
        physical_coverage if isinstance(physical_coverage, dict) else {}
    )
    expected_mature_max = str(
        (expected_calendar or {}).get("mature_max_date") or ""
    )[:10]
    effective_physical_max = str(physical_coverage.get("max_date") or "")[:10]
    physical_watermark_current = (
        expected_calendar is None
        or bool(
            expected_mature_max
            and effective_physical_max
            and effective_physical_max >= expected_mature_max
        )
    )
    calendar_watermark_current = expected_calendar is None or all(
        receipt_calendar.get(key) == expected_calendar.get(key)
        for key in (
            "cutoff",
            "prep_manifest_checksum",
            "mature_max_date",
            "mature_dates",
        )
    )

    contract_current = (
        receipt.get("schema_version") == OOF_LIFECYCLE_RECEIPT_SCHEMA_VERSION
        and receipt.get("score_semantic_version") == OOF_SCORE_SEMANTIC_VERSION
        and receipt.get("materialization_policy_version") == _active_oof_materialization_policy_version()
        and receipt.get("cadence") == cadence
        and calendar_watermark_current
        and physical_watermark_current
    )
    materialized_complete = (
        receipt.get("status") == "materialized"
        and evidence.get("materialized") is True
        and evidence.get("candidate_artifacts") is True
    )
    forward = evidence.get("daily_forward_extension")
    forward = forward if isinstance(forward, dict) else {}
    forward_coverage = evidence.get("forward_shadow_coverage")
    forward_coverage = forward_coverage if isinstance(forward_coverage, dict) else {}
    coverage_artifacts = forward_coverage.get("artifacts")
    coverage_artifacts = coverage_artifacts if isinstance(coverage_artifacts, dict) else {}
    snapshot_coverage = coverage_artifacts.get("allocator_ev_snapshots")
    l4_coverage = coverage_artifacts.get("l4_predictions")
    shadow_packets = evidence.get("shadow_evaluation_packets")
    shadow_packets = shadow_packets if isinstance(shadow_packets, dict) else {}
    candidate_forward = evidence.get("candidate_forward_evaluation")
    candidate_forward = (
        candidate_forward if isinstance(candidate_forward, dict) else {}
    )
    persistence = receipt.get("persistence")
    persistence = persistence if isinstance(persistence, dict) else {}
    persistence_counts = persistence.get("counts")
    persistence_counts = (
        persistence_counts if isinstance(persistence_counts, dict) else {}
    )
    shadow_complete = (
        cadence == "daily"
        and receipt.get("status") == "shadow_evaluated"
        and evidence.get("shadow_evaluated") is True
        and bool(str(forward.get("manifest_path") or "").strip())
        and bool(str(forward.get("manifest_checksum") or "").strip())
        and forward.get("promotion_eligible") is False
        and forward.get("training_dispatched") is False
        and forward_coverage.get("status") == "verified"
        and forward_coverage.get("promotion_eligible") is False
        and forward_coverage.get("training_dispatched") is False
        and isinstance(snapshot_coverage, dict) and snapshot_coverage.get("status") == "verified"
        and isinstance(l4_coverage, dict) and l4_coverage.get("status") == "verified"
        and (not expected_mature_max or expected_mature_max < "2026-09-01" or (
            str(snapshot_coverage.get("max_date") or "")[:10] >= expected_mature_max
            and str(l4_coverage.get("max_date") or "")[:10] >= expected_mature_max
        ))
        and set(shadow_packets) == {"l4_alpha_ev", "allocator_ev_fusion"}
        and all(
            packet.get("policy_decision") == "shadow_only" for packet in shadow_packets.values()
        )
        and not _candidate_forward_requires_retry(candidate_forward)
        and candidate_forward.get("training_dispatched") is False
        and persistence.get("status") in {"ready", "ready_refreshed", "idempotent_ready"}
        and persistence.get("prediction_storage_mode") == "gcs_indexed_v1"
        and int(persistence_counts.get("materialized_artifact_rows") or 0) == 2
        and int(persistence_counts.get("indexed_snapshot_rows") or 0) > 0
        and int(persistence_counts.get("indexed_l4_prediction_rows") or 0) > 0
    )
    if not contract_current or not (materialized_complete or shadow_complete):
        return False
    if not require_full_fit:
        return True
    return (
        full_fit.get("status") == "completed"
        and _oof_release_registry_matches_active_policy(full_fit.get("release_registry"))
        and full_fit.get("retry_required") is False
    )


OOF_LIFECYCLE_MIN_SESSIONS = OOF_MIN_MATURE_SESSIONS
_OOF_TARGET_SEMANTIC_VERSION = (
    "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4"
)
_OOF_PREP_SCHEMAS = {"active8-canonical-adjusted-prep-v3"}


def _latest_canonical_prep_prefix(bucket: object, *, expanded_history: bool = False, expected_feature_semantic: str = LEGACY_SEMANTIC,
                                  required_suffix: str | None = None) -> str | None:
    suffix = required_suffix or ("-expanded1280" if expanded_history else None)
    candidates: list[tuple[str, str, str]] = []
    for blob in bucket.list_blobs(prefix="universal/canonical_adjusted"):
        if not str(blob.name).endswith("/prep/manifest.json"):
            continue
        try:
            manifest = json.loads(blob.download_as_text())
        except Exception:  # noqa: BLE001 - invalid prep candidates are ignored.
            continue
        if (
            manifest.get("schema_version") in _OOF_PREP_SCHEMAS
            and manifest.get("status") == "ready"
            and manifest.get("target_semantic_version") == _OOF_TARGET_SEMANTIC_VERSION
            and manifest.get("feature_semantic_version") == expected_feature_semantic
            and manifest.get("feature_imputation_semantic") == OOF_FEATURE_IMPUTATION_SEMANTIC_VERSION
            and manifest.get("producer_source_sha") == _runtime_source_sha()
            and float(manifest.get("roundtrip_cost_bps") or 0.0) == 18.0
            and str(manifest.get("signal_date_max") or "")[:10]
            and (not suffix or str(manifest.get("output_gcs_prefix") or "").endswith(suffix))
        ):
            candidates.append((
                str(manifest["signal_date_max"])[:10],
                str(manifest.get("created_at") or ""),
                str(manifest.get("output_gcs_prefix") or ""),
            ))
    if not candidates:
        return None
    # Semantic event time owns recency. Artifact creation time only breaks ties
    # between equivalent signal horizons and must never substitute for one.
    prefix = max(candidates)[2].strip().rstrip("/")
    return prefix or None


def _oof_lifecycle_calendar(
    end_date: str | None,
    *,
    bucket: object,
    prep_gcs_prefix: str,
    expected_producer_source_sha: str | None = None,
    expected_feature_semantic: str = LEGACY_SEMANTIC,
) -> tuple[list[str], dict[str, object]]:
    import hashlib
    import io
    from collections import Counter
    from datetime import datetime, timedelta, timezone

    import numpy as np

    cutoff = end_date or datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d")
    prefix = str(prep_gcs_prefix or "").strip().rstrip("/")
    if not prefix or prefix == "universal":
        raise ValueError("oof_lifecycle_immutable_prep_prefix_missing")
    manifest_path = f"{prefix}/prep/manifest.json"
    manifest = json.loads(bucket.blob(manifest_path).download_as_text())
    unsigned = {key: value for key, value in manifest.items() if key != "manifest_checksum"}
    actual_manifest_checksum = hashlib.sha256(
        json.dumps(unsigned, sort_keys=True).encode("utf-8")
    ).hexdigest()
    if (
        manifest.get("schema_version") not in _OOF_PREP_SCHEMAS
        or manifest.get("status") != "ready"
        or str(manifest.get("output_gcs_prefix") or "").rstrip("/") != prefix
        or manifest.get("target_semantic_version") != _OOF_TARGET_SEMANTIC_VERSION
        or manifest.get("feature_semantic_version") != expected_feature_semantic
        or manifest.get("feature_imputation_semantic") != OOF_FEATURE_IMPUTATION_SEMANTIC_VERSION
        or manifest.get("producer_source_sha")
        != str(expected_producer_source_sha or _runtime_source_sha()).strip().lower()
        or float(manifest.get("roundtrip_cost_bps") or 0.0) != 18.0
        or manifest.get("manifest_checksum") != actual_manifest_checksum
    ):
        raise ValueError("oof_lifecycle_immutable_prep_manifest_invalid")

    output_checksums = dict(manifest.get("output_checksums") or {})
    batch_rows = [int(value) for value in (manifest.get("batch_rows") or [])]
    expected_paths = [f"{prefix}/prep/batch_{index}.npz" for index in range(len(batch_rows))]
    if not batch_rows or sorted(output_checksums) != sorted(expected_paths):
        raise ValueError("oof_lifecycle_immutable_prep_inventory_invalid")

    coverage_by_date: Counter[str] = Counter()
    mature_rows = 0
    for path in expected_paths:
        raw = bucket.blob(path).download_as_bytes()
        if hashlib.sha256(raw).hexdigest() != str(output_checksums.get(path) or ""):
            raise ValueError(f"oof_lifecycle_immutable_prep_checksum_mismatch:{path}")
        data = np.load(io.BytesIO(raw), allow_pickle=True)
        required = {"dates", "markets", "label_known_dates"}
        if not required.issubset(data.files):
            raise ValueError(f"oof_lifecycle_immutable_prep_lineage_missing:{path}")
        dates = np.asarray(data["dates"]).astype(str)
        markets = np.asarray(data["markets"]).astype(str)
        known_dates = np.asarray(data["label_known_dates"]).astype(str)
        if len({len(dates), len(markets), len(known_dates)}) != 1:
            raise ValueError(f"oof_lifecycle_immutable_prep_array_mismatch:{path}")
        for signal_date, market, known_date in zip(dates, markets, known_dates):
            signal = str(signal_date)[:10]
            known = str(known_date)[:10]
            if signal and market and known and signal <= cutoff and known <= cutoff:
                coverage_by_date[signal] += 1
                mature_rows += 1

    counts = list(coverage_by_date.values())
    reference = float(statistics.median(counts)) if counts else 0.0
    threshold = max(1, int(reference * 0.20))
    dates = sorted(date for date, count in coverage_by_date.items() if count >= threshold)
    return dates, {
        "cutoff": cutoff,
        "calendar_source": "immutable_canonical_adjusted_prep",
        "prep_gcs_prefix": prefix,
        "prep_manifest_checksum": actual_manifest_checksum,
        "sequence_gcs_prefix": str(manifest.get("sequence_gcs_prefix") or ""),
        "observed_dates": len(coverage_by_date),
        "mature_dates": len(dates),
        "mature_min_date": dates[0] if dates else None,
        "mature_max_date": dates[-1] if dates else None,
        "mature_rows": mature_rows,
        "coverage_reference_rows": reference,
        "coverage_threshold_rows": threshold,
    }

def _oof_manifest_observed_core_dates(bucket: object, manifest: dict) -> tuple[list[str], dict]:
    """Verify physical core-model dates instead of trusting declared test_end."""

    import hashlib

    import numpy as np
    from services.active8_oof_stacker import CORE_CROSS_SECTIONAL_MODELS
    from services.oof_npz_safe import load_oof_npz, resolve_oof_legacy_mode

    use_legacy = resolve_oof_legacy_mode(manifest, context="walk_forward._oof_manifest_observed_core_dates")
    observed: set[str] = set()
    fold_evidence: list[dict[str, object]] = []
    for window in manifest.get("windows") or []:
        metrics = window.get("model_metrics") or {}
        by_model: dict[str, set[str]] = {}
        for model_name in CORE_CROSS_SECTIONAL_MODELS:
            model = metrics.get(model_name) or {}
            path = str(model.get("oof_artifact") or "")
            checksum = str(model.get("artifact_checksum") or "")
            if not path or len(checksum) != 64:
                raise ValueError(f"oof_physical_coverage_artifact_missing:{model_name}")
            raw = bucket.blob(path).download_as_bytes()
            if hashlib.sha256(raw).hexdigest() != checksum:
                raise ValueError(f"oof_physical_coverage_checksum_mismatch:{model_name}")
            artifact = load_oof_npz(raw, legacy=use_legacy)
            if "dates" not in artifact:
                raise ValueError(f"oof_physical_coverage_dates_missing:{model_name}")
            by_model[model_name] = {
                str(value)[:10] for value in np.asarray(artifact["dates"]).astype(str)
            }
        common_dates = set.intersection(*by_model.values()) if by_model else set()
        test_range = [str(value)[:10] for value in (window.get("test_range") or [])]
        if len(test_range) != 2 or any(
            date < test_range[0] or date > test_range[1] for date in common_dates
        ):
            raise ValueError("oof_physical_coverage_outside_declared_test_range")
        observed.update(common_dates)
        fold_evidence.append({
            "window_id": int(window.get("window_id") or 0),
            "declared_test_range": test_range,
            "core_common_dates": len(common_dates),
            "observed_min": min(common_dates) if common_dates else None,
            "observed_max": max(common_dates) if common_dates else None,
        })
    dates = sorted(observed)
    return dates, {
        "schema_version": "active8-oof-physical-date-coverage-v1",
        "core_models": list(CORE_CROSS_SECTIONAL_MODELS),
        "dates": len(dates),
        "min_date": dates[0] if dates else None,
        "max_date": dates[-1] if dates else None,
        "declared_end_date": str(manifest.get("end_date") or "")[:10],
        "declared_end_matches_physical": bool(
            dates and dates[-1] == str(manifest.get("end_date") or "")[:10]
        ),
        "folds": fold_evidence,
    }

def _sha256_contract_valid(value: object) -> bool:
    raw = str(value or "").strip().lower()
    if raw.startswith("sha256:"):
        raw = raw[7:]
    return len(raw) == 64 and all(char in "0123456789abcdef" for char in raw)


def _oof_forward_parent_contract(
    bucket: object,
    manifest: dict[str, Any],
    *,
    expected_producer_source_sha: str | None = None,
) -> dict[str, Any]:
    """Verify that the latest fold can serve immutable frozen-forward inference."""

    reasons: list[str] = []
    unsigned = {key: value for key, value in manifest.items() if key != "manifest_checksum"}
    actual_checksum = hashlib.sha256(
        json.dumps(unsigned, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()
    if manifest.get("schema_version") != "active8-oof-cohort-manifest-v5":
        reasons.append("manifest_schema_not_exact_artifact_capable")
    if str(manifest.get("manifest_checksum") or "") != actual_checksum:
        reasons.append("manifest_checksum_mismatch")
    if manifest.get("target_semantic_version") != _OOF_TARGET_SEMANTIC_VERSION:
        reasons.append("target_semantic_mismatch")
    if manifest.get("score_semantic_version") != OOF_SCORE_SEMANTIC_VERSION:
        reasons.append("score_semantic_mismatch")
    prep_lineage = manifest.get("prep_manifest") or {}
    if prep_lineage.get("feature_semantic_version") != cohort_semantic(manifest):
        reasons.append("feature_semantic_mismatch")
    if prep_lineage.get("feature_imputation_semantic") != OOF_FEATURE_IMPUTATION_SEMANTIC_VERSION:
        reasons.append("feature_imputation_semantic_mismatch")
    expected_source = str(expected_producer_source_sha or _runtime_source_sha()).strip().lower()
    if prep_lineage.get("producer_source_sha") != expected_source:
        reasons.append("producer_source_sha_mismatch")

    windows = [row for row in (manifest.get("windows") or []) if isinstance(row, dict)]
    if not windows:
        reasons.append("windows_missing")
        return {"ready": False, "reasons": reasons, "latest_window_id": None}
    latest = max(windows, key=lambda row: int(row.get("window_id") or 0))
    window_id = int(latest.get("window_id") or 0)
    try:
        from services.oof_forward_source_identity import verified_forward_source_version
        expected_version = verified_forward_source_version(bucket, manifest, latest)
    except Exception as exc:
        return {'ready': False, 'reasons': [*reasons, 'reused_forward_source_invalid:' + str(exc)],
                'latest_window_id': window_id}

    metrics = latest.get("model_metrics") if isinstance(latest.get("model_metrics"), dict) else {}

    def require_object(path: object, reason: str) -> None:
        normalized = str(path or "").strip()
        if not normalized:
            reasons.append(reason)
            return
        try:
            if not bucket.blob(normalized).exists():
                reasons.append(f"{reason}:object_missing")
        except Exception as exc:  # noqa: BLE001 - storage preflight must fail closed.
            reasons.append(f"{reason}:storage_error:{type(exc).__name__}")

    roster = set(manifest.get("model_set") or ("LightGBM", "XGBoost", "ExtraTrees", "TabM", "GNN"))
    for model_name in [m for m in ("LightGBM", "XGBoost", "ExtraTrees", "TabM", "GNN") if m in roster]:
        metric = metrics.get(model_name) if isinstance(metrics.get(model_name), dict) else {}
        if metric.get("status") != "ready":
            reasons.append(f"core_oof_metric_not_ready:{model_name}")
        require_object(metric.get("oof_artifact"), f"core_oof_artifact_missing:{model_name}")
        if not _sha256_contract_valid(metric.get("artifact_checksum")):
            reasons.append(f"core_oof_checksum_invalid:{model_name}")

    tree_result = latest.get("tree_result") if isinstance(latest.get("tree_result"), dict) else {}
    registrations = (
        tree_result.get("artifact_registrations")
        if isinstance(tree_result.get("artifact_registrations"), dict)
        else {}
    )
    for model_name in [m for m in ("LightGBM", "XGBoost", "ExtraTrees") if m in roster]:
        artifact = registrations.get(model_name) if isinstance(registrations.get(model_name), dict) else {}
        if artifact.get("status") != "shadow_source" or artifact.get("promotion_eligible") is not False:
            reasons.append(f"exact_tree_source_state_invalid:{model_name}")
        if str(artifact.get("version") or "") != expected_version:
            reasons.append(f"exact_tree_source_version_mismatch:{model_name}")
        if not _sha256_contract_valid(artifact.get("checksum")):
            reasons.append(f"exact_tree_source_checksum_invalid:{model_name}")
        require_object(artifact.get("gcs_path"), f"exact_tree_source_artifact_missing:{model_name}")
        require_object(artifact.get("metadata_path"), f"exact_tree_source_metadata_missing:{model_name}")

    for model_name in ("TabM", "GNN"):
        if model_name not in roster:
            continue
        result = latest.get(f"{model_name}_result")
        result = result if isinstance(result, dict) else {}
        if result.get("status") != "ok":
            reasons.append(f"exact_core_source_state_invalid:{model_name}")
        if str(result.get("version") or "") != expected_version:
            reasons.append(f"exact_core_source_version_mismatch:{model_name}")
        if not _sha256_contract_valid(result.get("checksum")):
            reasons.append(f"exact_core_source_checksum_invalid:{model_name}")
        require_object(result.get("artifact_path"), f"exact_core_source_artifact_missing:{model_name}")
        require_object(result.get("metadata_path"), f"exact_core_source_metadata_missing:{model_name}")

    return {
        "ready": not reasons,
        "reasons": reasons,
        "latest_window_id": window_id,
        "expected_version": expected_version,
        "manifest_checksum": actual_checksum,
    }


def _latest_ready_oof_manifest(bucket: object, *, model_profile_schema_version: str | None = None) -> tuple[str, dict] | None:
    import json

    ready: list[tuple[str, dict]] = []
    for blob in bucket.list_blobs(prefix="walk_forward/oof_cohorts/"):
        if not str(blob.name).endswith("/manifest.json"):
            continue
        try:
            manifest = json.loads(blob.download_as_text())
        except Exception:  # noqa: BLE001 - corrupt candidates are ignored, never promoted.
            continue
        if model_profile_schema_version is not None and manifest.get("model_profile_schema_version", "active8-release-model-profiles-v3") != model_profile_schema_version:
            continue
        if model_profile_schema_version is None and manifest.get("model_profile_schema_version") == R33_PROFILE:
            continue  # R33 cohorts are visible only to callers that request them.
        producer_source_sha = str(
            (manifest.get("prep_manifest") or {}).get("producer_source_sha") or ""
        ).strip().lower()
        producer_source_attested = (
            len(producer_source_sha) == 40
            and all(char in "0123456789abcdef" for char in producer_source_sha)
        )
        if (
            manifest.get("status") == "ready"
            and manifest.get("generation_mode") == "purged_oof"
            and producer_source_attested
            and _oof_forward_parent_contract(
                bucket,
                manifest,
                expected_producer_source_sha=producer_source_sha,
            )["ready"]
        ):
            ready.append((str(blob.name), manifest))
    if not ready:
        return None
    by_path = {path: manifest for path, manifest in ready}
    superseded_paths: set[str] = set()
    for _path, manifest in ready:
        revision = (
            manifest.get("evidence_revision")
            if isinstance(manifest.get("evidence_revision"), dict)
            else {}
        )
        base_path = str(revision.get("base_manifest_path") or "").strip()
        base_checksum = str(revision.get("base_manifest_checksum") or "").strip()
        base = by_path.get(base_path)
        if (
            revision.get("schema_version") == "active8-oof-evidence-revision-v1"
            and base is not None
            and len(base_checksum) == 64
            and str(base.get("manifest_checksum") or "") == base_checksum
        ):
            superseded_paths.add(base_path)
    eligible = [item for item in ready if item[0] not in superseded_paths]
    return max(
        eligible,
        key=lambda item: (
            str(item[1].get("end_date") or ""),
            str(item[1].get("generated_at") or item[1].get("completed_at") or ""),
            item[0],
        ),
    )


def _exact_ready_oof_manifest(
    bucket: object,
    cohort_id: str,
) -> tuple[str, dict, str]:
    normalized = str(cohort_id or "").strip()
    if not normalized or any(token in normalized for token in ("/", "\\", "..")):
        raise ValueError("oof_exact_cohort_id_invalid")
    path = f"walk_forward/oof_cohorts/{normalized}/manifest.json"
    blob = bucket.blob(path)
    if not blob.exists():
        raise ValueError("oof_exact_cohort_manifest_missing")
    manifest = json.loads(blob.download_as_text())
    if str(manifest.get("cohort_id") or "") == normalized and manifest.get("status") in {"pending", "running", "spawned", "building"}:
        raise ValueError("oof_exact_cohort_manifest_not_ready")
    producer_source_sha = str(
        (manifest.get("prep_manifest") or {}).get("producer_source_sha") or ""
    ).strip().lower()
    if (
        str(manifest.get("cohort_id") or "") != normalized
        or manifest.get("status") != "ready"
        or manifest.get("generation_mode") != "purged_oof"
        or len(producer_source_sha) != 40
        or any(char not in "0123456789abcdef" for char in producer_source_sha)
    ):
        raise ValueError("oof_exact_cohort_manifest_identity_invalid")
    contract = _oof_forward_parent_contract(
        bucket,
        manifest,
        expected_producer_source_sha=producer_source_sha,
    )
    if not contract["ready"]:
        raise ValueError(
            "oof_exact_cohort_manifest_contract_invalid:"
            + ",".join(str(reason) for reason in contract["reasons"])
        )
    return path, manifest, producer_source_sha


def _pre_dispatch_completed_oof_lifecycle(
    req: OofLifecycleRequest,
    *,
    cadence: str,
    bucket: Any,
) -> dict[str, Any] | None:
    """Return only a checksum-verified terminal receipt; never create work."""

    if cadence == "daily":
        # OOF completion does not attest the current original NAV journal or
        # review records. The durable daily job reconciles NAV first, then may
        # reuse the exact OOF receipt internally without retraining anything.
        return None
    if bucket is None:
        return None
    exact_producer_source_sha: str | None = None
    if req.continuation_only and req.expected_cohort_id:
        exact_path, exact_manifest, exact_producer_source_sha = _exact_ready_oof_manifest(
            bucket,
            req.expected_cohort_id,
        )
        parent: tuple[str, dict[str, Any]] | None = (exact_path, exact_manifest)
    else:
        parent = _latest_ready_oof_manifest(bucket)
    if parent is None:
        return None
    parent_path, manifest = parent
    if (not req.continuation_only and len(manifest.get("windows") or [])
            < _oof_training_min_folds(req.model_profile_schema_version)):
        return None
    pinned_prep = bool(exact_producer_source_sha and cadence != "daily")
    prep_gcs_prefix = (
        "" if pinned_prep else (_latest_canonical_prep_prefix(bucket, expected_feature_semantic=semantic_for_profile(req.model_profile_schema_version)) or "")
    )
    if not prep_gcs_prefix:
        prep_gcs_prefix = str(manifest.get("prep_gcs_prefix") or "").strip().rstrip("/")
    if not prep_gcs_prefix or prep_gcs_prefix == "universal":
        return None
    dates, calendar = _oof_lifecycle_calendar(
        req.end_date,
        bucket=bucket,
        prep_gcs_prefix=prep_gcs_prefix,
        expected_producer_source_sha=exact_producer_source_sha if pinned_prep else None,
        expected_feature_semantic=semantic_for_profile(req.model_profile_schema_version),
    )
    if len(dates) < OOF_LIFECYCLE_MIN_SESSIONS:
        return None
    if cadence == "daily" and req.dispatch_full_fit and not req.continuation_only:
        physical_dates, _ = _oof_manifest_observed_core_dates(bucket, manifest)
        if _daily_cohort_batch_ready(manifest, dates, physical_dates):
            return None
    cohort_id = str(manifest.get("cohort_id") or "")
    if not cohort_id or (req.expected_cohort_id and cohort_id != req.expected_cohort_id):
        return None
    cutoff = str(calendar.get("cutoff") or "")[:10]
    receipt_path = _oof_lifecycle_receipt_path(cohort_id, cutoff, cadence)
    blob = bucket.blob(receipt_path)
    if not blob.exists():
        return None
    receipt = json.loads(blob.download_as_text())
    if not _oof_lifecycle_receipt_matches_active_policy(
        receipt,
        cadence=cadence,
        require_full_fit=req.dispatch_full_fit,
        expected_calendar=calendar,
    ):
        return None
    return {
        "status": "idempotent_complete",
        "reason": "checksum_verified_terminal_receipt_before_dispatch",
        "cadence": cadence,
        "cohort_id": cohort_id,
        "manifest_path": parent_path,
        "knowledge_cutoff_date": cutoff,
        "calendar": calendar,
        "receipt": receipt,
    }


class R33ReadinessRequest(BaseModel):
    end_date: str | None = None


@router.post("/walk_forward/oof/r33-readiness")
async def r33_readiness(req: R33ReadinessRequest):
    """Read-only R33 monthly preflight: no Modal/Cloud Run dispatch, no GCS/D1/KV write."""
    from services.r33_readiness import run_r33_readiness
    from services.walk_forward_retrain import _get_bucket

    def _run_readiness_sync():
        bucket = _get_bucket()
        if bucket is None:
            raise HTTPException(status_code=500, detail="GCS unavailable")
        return asyncio.run(run_r33_readiness(end_date=req.end_date, bucket=bucket))

    return await asyncio.to_thread(_run_readiness_sync)


def _oof_dispatch_doc(
    status: str,
    *,
    cohort_id: str,
    cadence: str,
    oof_producer: str,
    full_fit_producer: str,
    spawned_at: str | None = None,
    **extra: Any,
) -> dict[str, Any]:
    """Build a canonical active8-oof-dispatch-v1 document shared by all OOF dispatch writers."""
    from datetime import datetime, timezone

    return {
        "schema_version": "active8-oof-dispatch-v1",
        "status": status,
        "cohort_id": cohort_id,
        "cadence": cadence,
        "oof_producer": oof_producer,
        "full_fit_producer": full_fit_producer,
        "spawned_at": spawned_at or datetime.now(timezone.utc).isoformat(),
        **extra,
    }


_OOF_LIFECYCLE_LOCK = asyncio.Lock()


@router.post("/walk_forward/oof/lifecycle")
async def run_walk_forward_oof_lifecycle(req: OofLifecycleRequest):
    """Idempotent cadence owner for OOF generation, materialization and promotion."""

    import json
    from datetime import datetime, timezone

    cadence = str(req.cadence or "daily").strip().lower()
    if cadence not in {"daily", "weekly", "monthly"}:
        raise HTTPException(status_code=400, detail="OOF lifecycle cadence must be daily, weekly, or monthly")
    from services.external_producer import (
        inspect_external_heartbeat,
        load_cohort_dispatch,
        resolve_persisted_producers,
        validate_external_producer_scope,
        validate_producer_mode,
    )
    oof_producer_explicit = "oof_producer" in req.model_fields_set
    full_fit_producer_explicit = "full_fit_producer" in req.model_fields_set
    deferred_continuation_profile = (
        bool(req.continuation_only and req.expected_cohort_id)
        and "model_profile_schema_version" not in req.model_fields_set
    )
    try:
        oof_producer = validate_producer_mode(req.oof_producer, field_name="oof_producer")
        full_fit_producer = validate_producer_mode(req.full_fit_producer, field_name="full_fit_producer")
        if deferred_continuation_profile:
            if (oof_producer != "modal" or full_fit_producer != "modal") and cadence != "monthly":
                raise ValueError(f"external_producer_requires_monthly_cadence:cadence={cadence!r}")
        else:
            validate_external_producer_scope(
                oof_producer=oof_producer,
                full_fit_producer=full_fit_producer,
                model_profile_schema_version=req.model_profile_schema_version,
                cadence=cadence,
                require_monthly=True,
            )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    persisted_oof_producer: str | None = None
    persisted_full_fit_producer: str | None = None

    def _reconcile_dispatch_producers(dispatch_doc: dict[str, Any] | None) -> None:
        nonlocal oof_producer, full_fit_producer, persisted_oof_producer, persisted_full_fit_producer
        try:
            oof_producer, full_fit_producer, p_oof, p_ff = resolve_persisted_producers(
                dispatch_doc,
                req_oof_producer=req.oof_producer,
                req_full_fit_producer=req.full_fit_producer,
                oof_producer_explicit=oof_producer_explicit,
                full_fit_producer_explicit=full_fit_producer_explicit,
            )
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        if p_oof is not None:
            persisted_oof_producer = p_oof
        if p_ff is not None:
            persisted_full_fit_producer = p_ff
    scheduler_ticket_id = str(req.scheduler_ticket_id or "").strip()
    scheduler_run_id = str(req.scheduler_run_id or "").strip()
    if bool(scheduler_ticket_id) != bool(scheduler_run_id):
        raise HTTPException(
            status_code=400,
            detail="OOF lifecycle scheduler ticket identity must be complete",
        )
    from services.active8_release_model_profiles import (
        MODEL_PROFILE_SCHEMA_VERSION,
        TIMEXER_EXO_PROFILE_SCHEMA,
        model_profiles,
    )
    model_profiles(schema_version=req.model_profile_schema_version)  # Validate before dispatch.
    allow_pre_dispatch = not req.dry_run and os.environ.get("OOF_MATERIALIZE_JOB_EXECUTION", "").strip() != "1"
    if allow_pre_dispatch:
        async with _OOF_LIFECYCLE_LOCK:
            config, new_distribution, single_b, bucket, dispatched = await asyncio.to_thread(
                _resolve_and_dispatch_oof_lifecycle_sync,
                req,
                cadence=cadence,
                scheduler_ticket_id=scheduler_ticket_id,
                scheduler_run_id=scheduler_run_id,
                allow_pre_dispatch=True,
            )
    else:
        config, new_distribution, single_b, bucket, dispatched = await asyncio.to_thread(
            _resolve_and_dispatch_oof_lifecycle_sync,
            req,
            cadence=cadence,
            scheduler_ticket_id=scheduler_ticket_id,
            scheduler_run_id=scheduler_run_id,
            allow_pre_dispatch=False,
        )
    if dispatched is not None:
        return dispatched
    if bucket is None:
        raise HTTPException(status_code=500, detail="GCS unavailable")
    exact_producer_source_sha: str | None = None
    if req.continuation_only and req.expected_cohort_id:
        try:
            expected_dispatch = await asyncio.to_thread(
                load_cohort_dispatch, bucket, req.expected_cohort_id
            )
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        _reconcile_dispatch_producers(expected_dispatch)
        try:
            exact_path, exact_manifest, exact_producer_source_sha = await asyncio.to_thread(
                _exact_ready_oof_manifest,
                bucket,
                req.expected_cohort_id,
            )
        except ValueError as exc:
            if str(exc) in {"oof_exact_cohort_manifest_missing", "oof_exact_cohort_manifest_not_ready"}:
                from services.oof_continuation import probe_exact_cohort_wait
                compute = await probe_exact_cohort_wait(bucket, req.expected_cohort_id)
                if compute.get('manifest_published'):
                    exact_path, exact_manifest, exact_producer_source_sha = await asyncio.to_thread(
                        _exact_ready_oof_manifest, bucket, req.expected_cohort_id
                    )
                else:
                    return {"status": "pending", "reason": str(exc), "cadence": cadence,
                            "cohort_id": req.expected_cohort_id, "training_dispatched": False,
                            "promotion_attempted": False, **compute}
            else:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
        parent = (exact_path, exact_manifest)
        # An exact continuation keeps its immutable cohort's recipe.
        req.model_profile_schema_version = exact_manifest.get("model_profile_schema_version", MODEL_PROFILE_SCHEMA_VERSION)
        try:
            validate_external_producer_scope(
                oof_producer=oof_producer,
                full_fit_producer=full_fit_producer,
                model_profile_schema_version=req.model_profile_schema_version,
                cadence=cadence,
                require_monthly=True,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        if single_b and req.model_profile_schema_version not in (TIMEXER_EXO_PROFILE_SCHEMA, EXO131_PROFILE, R33_PROFILE):
            raise HTTPException(409, 'single_b_oof_continuation_profile_mismatch')
    else:
        parent = await asyncio.to_thread(
            lambda: (_latest_ready_oof_manifest(bucket) if req.model_profile_schema_version == MODEL_PROFILE_SCHEMA_VERSION
                     else _latest_ready_oof_manifest(bucket, model_profile_schema_version=req.model_profile_schema_version))
        )
    parent_manifest = parent[1] if parent is not None else {}
    if cadence != "monthly" and R33_PROFILE in (req.model_profile_schema_version,
                                                parent_manifest.get("model_profile_schema_version")):
        # R33 cohorts are candidate-only and owned by the monthly lifecycle. Daily
        # dispatch_full_fit continuations must not materialize or train from them.
        return {"status": "skipped", "reason": "r33_cohort_monthly_owner_only", "cadence": cadence,
                "cohort_id": parent_manifest.get("cohort_id"), "training_dispatched": False,
                "promotion_attempted": False}
    r33_active_models: tuple[str, ...] | None = None
    if req.model_profile_schema_version == R33_PROFILE and not req.continuation_only:
        from services.r33_roster_selection import (
            parse_selection_excluded,
            planned_r33_training_models,
            serving_snapshot,
            validate_selection_excluded,
        )
        try:
            r33_active_models = _r33_active_training_model_set()
            r33_excluded = parse_selection_excluded()
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        if r33_excluded:
            try:
                serving = await asyncio.to_thread(serving_snapshot, LEARNING_D1_CLIENT.query)
            except Exception as exc:  # noqa: BLE001 - fail closed before training dispatch
                raise HTTPException(
                    status_code=422,
                    detail=f"r33_selection_excluded_invalid:serving_snapshot_unreadable:{exc}",
                ) from exc
            planned = planned_r33_training_models(active_families=r33_active_models)
            try:
                validate_selection_excluded(
                    r33_excluded,
                    serving_models=serving.get("model_order") if isinstance(serving, dict) else None,
                    trained_models=planned,
                    candidates=planned,
                )
            except ValueError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
    cohort_version = OOF_COHORT_ID_VERSION
    if req.model_profile_schema_version != MODEL_PROFILE_SCHEMA_VERSION:
        cohort_version += "-" + req.model_profile_schema_version.removeprefix("active8-release-model-profiles-")
    if req.model_profile_schema_version == R33_PROFILE:
        cohort_version += "-" + (
            r33_roster_cohort_tag(r33_active_models) if r33_active_models is not None else R33_ROSTER_COHORT_TAG
        )

    # Parent owns reusable fold lineage; the calendar and every new fold must
    # use the latest independently verified immutable prep.
    # Pin model lineage, not the daily maturity watermark, during release polling.
    pinned_prep = bool(exact_producer_source_sha and cadence != "daily")

    def _resolve_prep_and_calendar_sync():
        prep_gcs_prefix = "" if pinned_prep else (_latest_canonical_prep_prefix(bucket, expected_feature_semantic=semantic_for_profile(req.model_profile_schema_version)) or "")
        if not pinned_prep and req.model_profile_schema_version != MODEL_PROFILE_SCHEMA_VERSION:
            from services.training_policy import R33_PREP_SUFFIX
            prep_gcs_prefix = _latest_canonical_prep_prefix(
                bucket,
                expanded_history=True,
                expected_feature_semantic=semantic_for_profile(req.model_profile_schema_version),
                required_suffix=R33_PREP_SUFFIX if req.model_profile_schema_version == R33_PROFILE else None,
            ) or ""
        if not prep_gcs_prefix:
            prep_gcs_prefix = str(parent_manifest.get("prep_gcs_prefix") or "").strip().rstrip("/")
        if not prep_gcs_prefix or prep_gcs_prefix == "universal":
            raise HTTPException(status_code=422, detail="OOF lifecycle immutable canonical prep unavailable")
        try:
            dates, calendar_evidence = _oof_lifecycle_calendar(
                req.end_date,
                bucket=bucket,
                prep_gcs_prefix=prep_gcs_prefix,
                expected_producer_source_sha=exact_producer_source_sha if pinned_prep else None,
                expected_feature_semantic=semantic_for_profile(req.model_profile_schema_version),
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return prep_gcs_prefix, dates, calendar_evidence

    prep_gcs_prefix, dates, calendar_evidence = await asyncio.to_thread(_resolve_prep_and_calendar_sync)
    training_min_folds = (OOF_PROMOTION_MIN_FOLDS if req.continuation_only
        else _oof_training_min_folds(req.model_profile_schema_version))
    test_sessions = _oof_test_sessions(req.model_profile_schema_version)
    training_min_sessions = OOF_TRAIN_SESSIONS + test_sessions * training_min_folds
    if len(dates) < training_min_sessions:
        raise HTTPException(
            status_code=422,
            detail=(
                f"OOF lifecycle requires {training_min_sessions} mature immutable-prep sessions "
                f"for {training_min_folds} training folds, found {len(dates)}"
            ),
        )
    knowledge_cutoff_date = str(calendar_evidence["cutoff"])

    selected: tuple[str, dict] | None = None
    daily_forward_extension: dict[str, Any] | None = None
    daily_forward_extension_plan: dict[str, Any] | None = None
    daily_batch_ready = bool(cadence == "daily" and req.dispatch_full_fit and parent is None and req.model_profile_schema_version != MODEL_PROFILE_SCHEMA_VERSION)
    if cadence == "daily" and req.dispatch_full_fit and parent and not req.continuation_only:
        physical_dates, coverage = await asyncio.to_thread(_oof_manifest_observed_core_dates, bucket, parent_manifest)
        calendar_evidence["parent_physical_coverage"] = coverage
        daily_batch_ready = (len(parent_manifest.get("windows") or []) < training_min_folds
            or _daily_cohort_batch_ready(parent_manifest, dates, physical_dates))
    if cadence == "daily" and not daily_batch_ready:
        selected = parent
        if selected is None:
            return {
                "status": "skipped",
                "reason": "no_ready_purged_oof_manifest",
                "cadence": cadence,
                "calendar": calendar_evidence,
            }
        parent_path, parent_daily_manifest = selected
        try:
            parent_physical_dates, parent_physical_coverage = await asyncio.to_thread(
                _oof_manifest_observed_core_dates, bucket, parent_daily_manifest
            )
            parent_end = parent_physical_dates[-1] if parent_physical_dates else ""
            new_mature_dates = [date for date in dates if date > parent_end]
            calendar_evidence["parent_physical_coverage"] = parent_physical_coverage
            if new_mature_dates:
                daily_forward_extension_plan = {
                    "base_manifest_path": str(parent_path),
                    "prep_gcs_prefix": prep_gcs_prefix,
                    "sequence_gcs_prefix": str(
                        calendar_evidence.get("sequence_gcs_prefix")
                        or parent_daily_manifest.get("sequence_gcs_prefix")
                        or "universal/sequence_long/latest"
                    ),
                    "sequence_batch_count": int(parent_daily_manifest.get("sequence_batch_count") or 5),
                    "start_date": new_mature_dates[0],
                    "end_date": new_mature_dates[-1],
                    "knowledge_cutoff_date": knowledge_cutoff_date,
                    "confirm": True,
                }
                daily_forward_extension = {
                    "status": "planned",
                    "dates": new_mature_dates,
                    "promotion_eligible": False,
                    "training_dispatched": False,
                }
        except Exception as exc:  # noqa: BLE001 - keep canonical base materialization observable.
            daily_forward_extension = {
                "status": "blocked",
                "reason": str(exc),
                "promotion_eligible": False,
                "training_dispatched": False,
            }
    else:
        from services.backtest_engine import walk_forward_windows

        mature_dates = dates
        resume_manifest_path = None
        sequence_gcs_prefix = str(
            calendar_evidence.get("sequence_gcs_prefix")
            or parent_manifest.get("sequence_gcs_prefix")
            or "universal/sequence_long/latest"
        )
        if parent is not None:
            parent_path, parent_manifest = parent
            parent_start = str(parent_manifest.get("start_date") or "")[:10]
            # R33 builds a fresh cohort ending at the latest mature date every month.
            compatible_parent = (
                req.model_profile_schema_version != R33_PROFILE
                and parent_start in mature_dates
                and parent_manifest.get("model_profile_schema_version", MODEL_PROFILE_SCHEMA_VERSION) == req.model_profile_schema_version
                and int(parent_manifest.get("train_window_days") or 0) == 60
                and int(parent_manifest.get("test_window_days") or 0) == 10
                and parent_manifest.get("target_semantic_version")
                == "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4"
                and parent_manifest.get("score_semantic_version")
                == OOF_SCORE_SEMANTIC_VERSION
            )
        else:
            parent_path, parent_manifest, parent_start, compatible_parent = None, {}, "", False

        if compatible_parent:
            parent_windows = list(parent_manifest.get("windows") or [])
            parent_fold_count = len(parent_windows)
            try:
                parent_physical_dates, parent_physical_coverage = await asyncio.to_thread(
                    _oof_manifest_observed_core_dates, bucket, parent_manifest
                )
            except ValueError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
            parent_end = parent_physical_dates[-1] if parent_physical_dates else ""
            calendar_evidence["parent_physical_coverage"] = parent_physical_coverage
            new_mature_dates = [date for date in mature_dates if date > parent_end]
            if parent_fold_count < training_min_folds:
                parent_start_index = mature_dates.index(parent_start)
                prepend_sessions = OOF_TEST_SESSIONS * (
                    training_min_folds - parent_fold_count
                )
                cohort_start_index = parent_start_index - prepend_sessions
                if cohort_start_index < 0:
                    raise HTTPException(
                        status_code=422,
                        detail="OOF immutable prep lacks enough earlier mature sessions",
                    )
                start_date = mature_dates[cohort_start_index]
                signal_end_date = parent_end
            elif len(new_mature_dates) >= OOF_TEST_SESSIONS:
                start_date = parent_start
                signal_end_date = new_mature_dates[OOF_TEST_SESSIONS - 1]
            else:
                start_date = parent_start
                signal_end_date = parent_end

            if start_date == parent_start and signal_end_date == parent_end:
                cohort_id = str(parent_manifest["cohort_id"])
                manifest_path = str(parent_path)
            else:
                cohort_id = (
                    f"active8-oof-{cohort_version}-{start_date}-{signal_end_date}-"
                    f"tr{OOF_TRAIN_SESSIONS}-te{OOF_TEST_SESSIONS}"
                )
                manifest_path = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
                resume_manifest_path = str(parent_path)
                sequence_gcs_prefix = str(
                    calendar_evidence.get("sequence_gcs_prefix")
                    or parent_manifest.get("sequence_gcs_prefix")
                    or ""
                )
        elif req.continuation_only and exact_producer_source_sha:
            # An exact continuation seals the cohort it dispatched. R33 never resumes a
            # parent, and its dispatch fold count differs from the continuation gate's.
            cohort_id = str(parent_manifest["cohort_id"])
            manifest_path = str(parent_path)
        else:
            cohort_dates = mature_dates[-training_min_sessions:]
            start_date = cohort_dates[0]
            signal_end_date = cohort_dates[-1]
            cohort_id = (
                f"active8-oof-{cohort_version}-{start_date}-{signal_end_date}-"
                f"tr{OOF_TRAIN_SESSIONS}-te{test_sessions}"
            )
            manifest_path = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
        dispatch_path = f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"
        manifest_blob, dispatch_blob = await asyncio.to_thread(
            lambda: (bucket.blob(manifest_path), bucket.blob(dispatch_path))
        )
        def _dispatch_abandoned() -> bool:
            doc = json.loads(dispatch_blob.download_as_text()) if dispatch_blob.exists() else None
            return isinstance(doc, dict) and doc.get("status") == "external_abandoned"

        # An abandoned cohort stays abandoned even if its manifest is (or later becomes) ready.
        if await asyncio.to_thread(manifest_blob.exists) and not await asyncio.to_thread(_dispatch_abandoned):
            manifest = json.loads(await asyncio.to_thread(manifest_blob.download_as_text))
            if manifest.get("status") == "ready":
                if await asyncio.to_thread(dispatch_blob.exists):
                    dispatch = json.loads(await asyncio.to_thread(dispatch_blob.download_as_text))
                    _reconcile_dispatch_producers(dispatch)
                    if dispatch.get("status") != "terminal_completed":
                        await asyncio.to_thread(
                            dispatch_blob.upload_from_string,
                            json.dumps({
                                **dispatch,
                                "status": "terminal_completed",
                                "manifest_path": manifest_path,
                                "manifest_checksum": manifest.get("manifest_checksum"),
                                "terminal_observed_at": datetime.now(timezone.utc).isoformat(),
                            }, sort_keys=True),
                            content_type="application/json",
                        )
                selected = (manifest_path, manifest)
            else:
                return {
                    "status": "pending",
                    "reason": "cohort_manifest_not_ready",
                    "cadence": cadence,
                    "cohort_id": cohort_id,
                    "manifest_status": manifest.get("status"),
                }
        else:
            if await asyncio.to_thread(dispatch_blob.exists):
                dispatch = json.loads(await asyncio.to_thread(dispatch_blob.download_as_text))
                _reconcile_dispatch_producers(dispatch)
                # Provider liveness, not age, owns duplicate-training protection.
                # The OOF function may run eight hours, plus time in its queue.
                if dispatch.get("status") == "external_requested":
                    heartbeat = await asyncio.to_thread(
                        inspect_external_heartbeat, bucket, cohort_id
                    )
                    authorized_at = heartbeat.get("authorized_at") or dispatch.get("authorized_at")
                    return {
                        "status": "pending",
                        "reason": "external_oof_pending",
                        "external_compute_pending": True,
                        "external_runner_stale": bool(heartbeat["stale"]),
                        "external_heartbeat": heartbeat,
                        "producer": dispatch.get("producer") or "colab",
                        "oof_producer": oof_producer,
                        "full_fit_producer": full_fit_producer,
                        **({"authorized_at": authorized_at} if authorized_at else {}),
                        "cadence": cadence,
                        "cohort_id": cohort_id,
                        "request_path": dispatch.get("request_path"),
                        "request_sha256": dispatch.get("request_sha256"),
                        "training_dispatched": False,
                        "promotion_attempted": False,
                    }
                if dispatch.get("status") == "external_abandoned":
                    if req.continuation_only or oof_producer != "modal":
                        return {
                            "status": "blocked",
                            "reason": "oof_external_dispatch_abandoned",
                            "cadence": cadence,
                            "cohort_id": cohort_id,
                            "producer": dispatch.get("producer") or "colab",
                            "abandoned_at": dispatch.get("abandoned_at"),
                            "abandoned_reason": dispatch.get("abandoned_reason"),
                            "training_dispatched": False,
                            "promotion_attempted": False,
                        }
                    # Card #996 §4: Falling back from Colab to Modal MUST open a new cohort
                    # and MUST NOT reuse any Colab-completed folds.
                    from services.external_producer import allocate_modal_fallback_cohort_id

                    abandoned_cohort_id = cohort_id
                    cohort_id = await asyncio.to_thread(
                        allocate_modal_fallback_cohort_id, bucket, abandoned_cohort_id
                    )
                    resume_manifest_path = None
                    fallback_from_abandoned_cohort_id = abandoned_cohort_id
                    manifest_path = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
                    dispatch_path = f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"
                    manifest_blob, dispatch_blob = await asyncio.to_thread(
                        lambda: (bucket.blob(manifest_path), bucket.blob(dispatch_path))
                    )
                    if await asyncio.to_thread(manifest_blob.exists):
                        manifest = json.loads(await asyncio.to_thread(manifest_blob.download_as_text))
                        if manifest.get("status") == "ready":
                            selected = (manifest_path, manifest)
                        else:
                            return {
                                "status": "pending",
                                "reason": "cohort_manifest_not_ready",
                                "cadence": cadence,
                                "cohort_id": cohort_id,
                                "fallback_from_abandoned_cohort_id": abandoned_cohort_id,
                                "manifest_status": manifest.get("status"),
                            }
                    elif await asyncio.to_thread(dispatch_blob.exists):
                        dispatch = json.loads(await asyncio.to_thread(dispatch_blob.download_as_text))
                    else:
                        dispatch = {}
                else:
                    fallback_from_abandoned_cohort_id = None
                if selected is None and dispatch.get("status") == "spawned":
                    from services import modal_client

                    call_state = await modal_client.probe_modal_function_call(
                        str(dispatch.get("function_call_id") or "")
                    )
                    if call_state["status"] == "running":
                        return {
                            "status": "pending",
                            "reason": "cohort_orchestrator_active",
                            "external_compute_pending": True,
                            "cadence": cadence,
                            "cohort_id": cohort_id,
                            "function_call_id": dispatch.get("function_call_id"),
                        }
                    if call_state["status"] == "unknown":
                        return {
                            "status": "pending",
                            "reason": "cohort_orchestrator_status_unavailable",
                            "cadence": cadence,
                            "cohort_id": cohort_id,
                            "function_call_id": dispatch.get("function_call_id"),
                            "probe": call_state,
                        }
                    await asyncio.to_thread(
                        dispatch_blob.upload_from_string,
                        json.dumps({
                            **dispatch,
                            "status": f"terminal_{call_state['status']}",
                            "terminal_probe": call_state,
                            "terminal_observed_at": datetime.now(timezone.utc).isoformat(),
                        }, sort_keys=True),
                        content_type="application/json",
                    )
            else:
                fallback_from_abandoned_cohort_id = None
            if selected is None:
                if req.continuation_only:
                    return {
                        "status": "pending",
                        "reason": "cohort_manifest_not_ready_for_continuation",
                        "cadence": cadence,
                        "cohort_id": cohort_id,
                        "training_dispatched": False,
                        "promotion_attempted": False,
                    }
                _require_explicit_or_persisted_monthly_producers(
                    cadence=cadence,
                    oof_producer_explicit=oof_producer_explicit,
                    full_fit_producer_explicit=full_fit_producer_explicit,
                    persisted_oof_producer=persisted_oof_producer,
                    persisted_full_fit_producer=persisted_full_fit_producer,
                )
                plan = WalkForwardRequest(
                    model_profile_schema_version=req.model_profile_schema_version,
                    models=list(r33_active_models) if r33_active_models is not None else None,
                    start_date=start_date,
                    end_date=signal_end_date,
                    train_window_days=OOF_TRAIN_SESSIONS,
                    test_window_days=test_sessions,
                    cohort_id=cohort_id,
                    confirm=not req.dry_run,
                    concurrent_windows=1 if oof_producer == "colab" else 7,
                    prep_gcs_prefix=prep_gcs_prefix,
                    sequence_gcs_prefix=sequence_gcs_prefix,
                    resume_manifest_path=resume_manifest_path,
                    knowledge_cutoff_date=knowledge_cutoff_date,
                    expected_producer_source_sha=exact_producer_source_sha,
                    challenger_models=(_r33_challenger_models()
                                       if req.model_profile_schema_version == R33_PROFILE else []),
                    challenger_models_disabled=(req.model_profile_schema_version == R33_PROFILE
                                                and _r33_challengers_disabled()),
                    oof_producer=oof_producer,
                )
                if req.dry_run:
                    preview = await walk_forward_dry_run(plan)
                    return {
                        "status": "dry_run",
                        "cadence": cadence,
                        "plan": preview,
                        **(
                            {"fallback_from_abandoned_cohort_id": fallback_from_abandoned_cohort_id}
                            if fallback_from_abandoned_cohort_id
                            else {}
                        ),
                    }
                def _build_dispatch(status: str, **extra: Any) -> dict[str, Any]:
                    return _oof_dispatch_doc(
                        status,
                        cohort_id=cohort_id,
                        cadence=cadence,
                        oof_producer=oof_producer,
                        full_fit_producer=full_fit_producer,
                        **(
                            {"full_fit_gpu_type": req.full_fit_gpu_type}
                            if req.full_fit_gpu_type is not None and full_fit_producer == "colab"
                            else {}
                        ),
                        **({"model_set": list(r33_active_models)} if r33_active_models is not None else {}),
                        **(
                            {"fallback_from_abandoned_cohort_id": fallback_from_abandoned_cohort_id}
                            if fallback_from_abandoned_cohort_id
                            else {}
                        ),
                        **extra,
                    )

                if oof_producer == "colab":
                    requested = await walk_forward_run(plan)
                    requested_at = datetime.now(timezone.utc).isoformat()
                    await asyncio.to_thread(
                        dispatch_blob.upload_from_string,
                        json.dumps(
                            _build_dispatch("external_requested",
                                producer="colab",
                                request_path=requested.get("request_path"),
                                request_sha256=requested.get("request_sha256"),
                                requested_at=requested_at,
                                spawned_at=requested_at,
                            ),
                            sort_keys=True,
                        ),
                        content_type="application/json",
                    )
                    return {
                        **requested,
                        "status": "pending",
                        "dispatch_status": "external_requested",
                        "reason": "external_oof_requested",
                        "external_compute_pending": True,
                        "producer": "colab",
                        "oof_producer": oof_producer,
                        "full_fit_producer": full_fit_producer,
                        "cadence": cadence,
                    }
                await asyncio.to_thread(
                    dispatch_blob.upload_from_string,
                    json.dumps(_build_dispatch("dispatching"), sort_keys=True),
                    content_type="application/json",
                )
                try:
                    spawned = await walk_forward_run(plan)
                except Exception as exc:
                    await asyncio.to_thread(
                        dispatch_blob.upload_from_string,
                        json.dumps(_build_dispatch("failed", error=str(exc)), sort_keys=True),
                        content_type="application/json",
                    )
                    raise
                await asyncio.to_thread(
                    dispatch_blob.upload_from_string,
                    json.dumps(
                        _build_dispatch("spawned", function_call_id=spawned.get("fn_call_id")),
                        sort_keys=True,
                    ),
                    content_type="application/json",
                )
                return {
                    "status": "spawned",
                    "cadence": cadence,
                    **(
                        {"fallback_from_abandoned_cohort_id": fallback_from_abandoned_cohort_id}
                        if fallback_from_abandoned_cohort_id
                        else {}
                    ),
                    **spawned,
                }

    # A catch-up may have more than one batch. Preserve the residual daily
    # evidence beyond the formal cohort endpoint; never claim freshness from dates alone.
    if daily_batch_ready and selected is not None:
        ready_path, ready_manifest = selected
        physical_dates, coverage = await asyncio.to_thread(_oof_manifest_observed_core_dates, bucket, ready_manifest)
        remaining = [day for day in dates if physical_dates and day > max(physical_dates)]
        if remaining:
            daily_forward_extension_plan = {
                "base_manifest_path": ready_path, "prep_gcs_prefix": prep_gcs_prefix,
                "sequence_gcs_prefix": str(calendar_evidence.get("sequence_gcs_prefix")
                                           or ready_manifest.get("sequence_gcs_prefix") or ""),
                "sequence_batch_count": int(ready_manifest.get("sequence_batch_count") or 5),
                "start_date": remaining[0], "end_date": remaining[-1],
                "knowledge_cutoff_date": knowledge_cutoff_date, "confirm": True,
            }
    manifest_path, manifest = selected
    cohort_id = str(manifest.get("cohort_id") or "")
    if req.expected_cohort_id and cohort_id != req.expected_cohort_id:
        raise HTTPException(
            status_code=409,
            detail=(
                "OOF lifecycle cohort changed before durable resume: "
                f"expected={req.expected_cohort_id} selected={cohort_id}"
            ),
        )
    if cohort_id and (persisted_oof_producer is None and persisted_full_fit_producer is None):
        try:
            selected_dispatch = await asyncio.to_thread(load_cohort_dispatch, bucket, cohort_id)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        _reconcile_dispatch_producers(selected_dispatch)
    _require_explicit_or_persisted_monthly_producers(
        cadence=cadence,
        oof_producer_explicit=oof_producer_explicit,
        full_fit_producer_explicit=full_fit_producer_explicit,
        persisted_oof_producer=persisted_oof_producer,
        persisted_full_fit_producer=persisted_full_fit_producer,
    )
    try:
        validate_external_producer_scope(
            oof_producer=oof_producer,
            full_fit_producer=full_fit_producer,
            model_profile_schema_version=manifest.get("model_profile_schema_version"),
            cadence=cadence,
            require_monthly=True,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if manifest.get("model_profile_schema_version") == R33_PROFILE:
        # Candidate-only: no P3 ensemble, TabPack refresh or monthly L4 closure.
        from services.r33_monthly_lifecycle import run_r33_monthly_lifecycle
        r33_oof_producer = oof_producer if (oof_producer_explicit or persisted_oof_producer is not None) else None
        r33_full_fit_producer = (
            full_fit_producer if (full_fit_producer_explicit or persisted_full_fit_producer is not None) else None
        )
        return await run_r33_monthly_lifecycle(
            manifest_path=manifest_path, cohort_id=cohort_id, as_of=knowledge_cutoff_date,
            cadence=cadence, calendar=calendar_evidence, dry_run=req.dry_run,
            poll_only=req.continuation_only, bucket=bucket, client=LEARNING_D1_CLIENT,
            oof_producer=r33_oof_producer, full_fit_producer=r33_full_fit_producer,
            **({"full_fit_gpu_type": req.full_fit_gpu_type} if req.full_fit_gpu_type is not None else {}))
    from services.l4_oof_lifecycle import uses_native_l4
    if new_distribution or uses_native_l4(manifest):
        from services.l4_oof_lifecycle import materialize_native_base
        from services.paper_strategy_mode import refresh_family, r33_native_refresh_skip
        if skipped := r33_native_refresh_skip(config, cohort_id=cohort_id, as_of=knowledge_cutoff_date, cadence=cadence):
            return skipped
        if cadence == 'monthly':
            calendar_evidence['deferred_oof_dates'] = [d for d in dates if d > manifest['end_date']]
        return await materialize_native_base(manifest_path=manifest_path,cohort_id=cohort_id,
            as_of=knowledge_cutoff_date,cadence=cadence,dry_run=req.dry_run,
            dispatch_full_fit=req.dispatch_full_fit,poll_only=req.continuation_only,bucket=bucket,client=LEARNING_D1_CLIENT,calendar=calendar_evidence,model_family=refresh_family(config))
    lifecycle_path = _oof_lifecycle_receipt_path(
        cohort_id,
        knowledge_cutoff_date,
        cadence,
    )
    lifecycle_blob = await asyncio.to_thread(bucket.blob, lifecycle_path)
    if await asyncio.to_thread(lifecycle_blob.exists):
        receipt = json.loads(await asyncio.to_thread(lifecycle_blob.download_as_text))
        if _oof_lifecycle_receipt_matches_active_policy(
            receipt,
            cadence=cadence,
            require_full_fit=req.dispatch_full_fit,
            expected_calendar=calendar_evidence,
        ):
            return {
                "status": "idempotent_complete",
                "cadence": cadence,
                "cohort_id": cohort_id,
                "knowledge_cutoff_date": knowledge_cutoff_date,
                "calendar": calendar_evidence,
                "receipt": receipt,
            }
    # Formal release and frozen forward inference have separate evidence.
    # Existing full-fit input identity owns deduplication across cadences.
    canonical_release = None
    if daily_forward_extension_plan and req.dispatch_full_fit and not req.dry_run:
        canonical_release = await materialize_walk_forward_oof(OofMaterializeRequest(
            cohort_id=cohort_id, knowledge_cutoff_date=knowledge_cutoff_date,
            manifest_path=manifest_path, dry_run=False, confirm=True,
            promote=False, promote_exact_candidates=False, dispatch_full_fit=True,
            full_fit_poll_only=req.continuation_only,
            expected_producer_source_sha=exact_producer_source_sha,
            lifecycle_cadence=cadence,
        ))
    if daily_forward_extension_plan and not req.dry_run:
        try:
            from services import modal_client

            extension = await modal_client.build_frozen_oof_forward_extension(
                daily_forward_extension_plan
            )
            if extension.get("error"):
                raise ValueError(
                    "daily_forward_extension_failed:"
                    + str(extension.get("error"))[:500]
                )
            if extension.get("training_dispatched") is not False:
                raise ValueError("daily_forward_extension_dispatched_training")
            if extension.get("promotion_eligible") is not False:
                raise ValueError("daily_forward_extension_claimed_promotion_eligibility")
            daily_forward_extension = {
                "status": extension.get("status") or "ready",
                "manifest_path": extension.get("manifest_path"),
                "manifest_checksum": extension.get("manifest_checksum"),
                "dates": extension.get("dates") or [],
                "promotion_eligible": False,
                "training_dispatched": False,
            }
        except Exception as exc:  # noqa: BLE001 - persist explicit blocker without forging evidence.
            daily_forward_extension = {
                "status": "blocked",
                "reason": str(exc),
                "promotion_eligible": False,
                "training_dispatched": False,
            }
    forward_extension_manifest_path = str(
        (daily_forward_extension or {}).get("manifest_path") or ""
    ).strip() or None
    forward_extension_retry_required = bool(
        not req.dry_run and daily_forward_extension_plan and not forward_extension_manifest_path
    )
    if forward_extension_retry_required:
        return {
            "status": "pending",
            "reason": "daily_forward_extension_not_materialized",
            "cadence": cadence,
            "cohort_id": cohort_id,
            "knowledge_cutoff_date": knowledge_cutoff_date,
            "daily_forward_extension": daily_forward_extension,
            "dependency_retry_required": True,
        }
    materialization_controls = _oof_lifecycle_materialization_controls(
        cadence=cadence,
        requested_dry_run=req.dry_run,
        requested_promote=req.promote,
        requested_dispatch_full_fit=req.dispatch_full_fit,
        forward_extension_manifest_path=forward_extension_manifest_path,
    )
    result = await materialize_walk_forward_oof(OofMaterializeRequest(
        cohort_id=cohort_id,
        knowledge_cutoff_date=knowledge_cutoff_date,
        manifest_path=manifest_path,
        dry_run=materialization_controls["dry_run"],
        confirm=materialization_controls["confirm"],
        promote=materialization_controls["promote"],
        promote_exact_candidates=bool(
            materialization_controls.get("exact_candidate_promotion_requested")
        ),
        dispatch_full_fit=materialization_controls["dispatch_full_fit"],
        full_fit_poll_only=req.continuation_only,
        expected_producer_source_sha=exact_producer_source_sha,
        lifecycle_cadence=cadence,
        forward_extension_manifest_path=forward_extension_manifest_path,
        persist_forward_shadow_coverage=bool(
            materialization_controls["frozen_forward_shadow"] and not req.dry_run
        ),
    ))
    result["daily_forward_extension"] = daily_forward_extension
    if canonical_release is not None:
        result["full_fit_dispatch"] = canonical_release.get("full_fit_dispatch")
        result["full_fit_retry_required"] = bool(canonical_release.get("full_fit_retry_required"))
    if materialization_controls["frozen_forward_shadow"]:
        result["materialization_status"] = result.get("status")
        result["status"] = "shadow_evaluated"
        exact_evaluation = result.get("candidate_forward_evaluation")
        exact_evaluation = (
            exact_evaluation if isinstance(exact_evaluation, dict) else {}
        )
        result["promotion_allowed"] = bool(exact_evaluation.get("promotion_ready"))
        result["promotion_reason"] = (
            "exact_frozen_candidate_post_freeze_gate_promoted"
            if result.get("promoted")
            else "exact_frozen_candidate_post_freeze_evaluation_complete"
        )
    opb_failed = (
        isinstance(result.get("opb_refresh"), dict)
        and result["opb_refresh"].get("status") == "failed"
    )
    full_fit_retry_required = bool(result.get("full_fit_retry_required"))
    candidate_forward = result.get("candidate_forward_evaluation")
    candidate_forward = candidate_forward if isinstance(candidate_forward, dict) else {}
    candidate_forward_retry_required = bool(
        materialization_controls["frozen_forward_shadow"]
        and _candidate_forward_requires_retry(candidate_forward)
    )
    candidate_forward_promotion_failed = bool(
        result.get("candidate_forward_promotion_error")
        and candidate_forward.get("promotion_ready") is True
    )
    dependency_retry_required = (
        opb_failed
        or full_fit_retry_required
        or candidate_forward_retry_required
        or candidate_forward_promotion_failed
    )
    if not req.dry_run and not dependency_retry_required:
        await asyncio.to_thread(
            lifecycle_blob.upload_from_string,
            json.dumps({
                "schema_version": OOF_LIFECYCLE_RECEIPT_SCHEMA_VERSION,
                "materialization_policy_version": _active_oof_materialization_policy_version(),
                "status": result.get("status"),
                "cohort_id": cohort_id,
                "score_semantic_version": OOF_SCORE_SEMANTIC_VERSION,
                "cadence": cadence,
                "knowledge_cutoff_date": knowledge_cutoff_date,
                "calendar": calendar_evidence,
                "physical_prediction_coverage": result.get("physical_prediction_coverage"),
                "promoted": bool(result.get("promoted")),
                "promotion_reason": result.get("promotion_reason"),
                "evidence_closure": {
                    "materialized": result.get("status") == "materialized",
                    "shadow_evaluated": result.get("status") == "shadow_evaluated",
                    "candidate_artifacts": bool(result.get("candidate_artifacts")),
                    "daily_forward_extension": daily_forward_extension,
                    "forward_shadow_coverage": result.get("forward_shadow_coverage"),
                    "shadow_evaluation_packets": result.get("shadow_evaluation_packets"),
                    "serving_forward_guard": result.get("serving_forward_guard"),
                    "candidate_forward_evaluation": result.get("candidate_forward_evaluation"),
                },
                "serving_closure": {
                    "alpha_champion_promoted": bool(result.get("promoted")),
                    "status": (
                        "promoted"
                        if result.get("promoted")
                        else "shadow_evidence_only"
                        if result.get("status") == "shadow_evaluated"
                        else "quality_gate_not_passed_or_not_ready"
                    ),
                },
                "shadow_evaluation": (
                    {
                        "physical_prediction_coverage": result.get("physical_prediction_coverage"),
                        "forward_prediction_rows": result.get("forward_prediction_rows"),
                        "forward_shadow_coverage": result.get("forward_shadow_coverage"),
                        "evaluation_packets": result.get("shadow_evaluation_packets"),
                        "l4_validation_packet": (result.get("l4_result") or {}).get("validation_packet"),
                        "fusion_validation_packet": (result.get("fusion_result") or {}).get("validation_packet"),
                    }
                    if result.get("status") == "shadow_evaluated"
                    else None
                ),
                "opb_refresh": result.get("opb_refresh"),
                "full_fit_dispatch": result.get("full_fit_dispatch"),
                "persistence": result.get("persistence"),
                "snapshot_evidence": result.get("snapshot_evidence"),
                "completed_at": datetime.now(timezone.utc).isoformat(),
            }, sort_keys=True),
            content_type="application/json",
        )
    return {
        "cadence": cadence,
        "calendar": calendar_evidence,
        "dependency_retry_required": dependency_retry_required,
        **result,
    }


def _resolve_and_dispatch_oof_lifecycle_sync(
    req: OofLifecycleRequest,
    *,
    cadence: str,
    scheduler_ticket_id: str,
    scheduler_run_id: str,
    allow_pre_dispatch: bool,
) -> tuple[dict[str, Any], bool, bool, Any, dict[str, Any] | None]:
    """Run synchronous config/GCS/Cloud Run dispatch work for OOF lifecycle off the event loop."""
    from datetime import datetime, timedelta, timezone
    from services.active8_release_model_profiles import MODEL_PROFILE_SCHEMA_VERSION, TIMEXER_EXO_PROFILE_SCHEMA
    from services.paper_strategy_mode import is_single_b
    from services.trading_config_loader import load_merged_trading_config_with_contract
    from services.walk_forward_retrain import _get_bucket

    config = load_merged_trading_config_with_contract().config
    new_distribution = config.get('l4Distribution') is not None
    single_b = is_single_b(config.get('l4Distribution'))
    if single_b and 'model_profile_schema_version' not in req.model_fields_set:
        req.model_profile_schema_version = TIMEXER_EXO_PROFILE_SCHEMA
    if single_b and req.model_profile_schema_version not in (TIMEXER_EXO_PROFILE_SCHEMA, EXO131_PROFILE, R33_PROFILE):
        raise HTTPException(409, 'single_b_oof_requires_exogenous_profile')
    # Daily data maturity is independent of Paper plan activation. The durable
    # job owns both results; a pre-dispatch account check cannot skip data work.
    bucket = _get_bucket()
    if allow_pre_dispatch:
        try:
            completed = _pre_dispatch_completed_oof_lifecycle(
                req,
                cadence=cadence,
                bucket=bucket,
            )
        except Exception:  # noqa: BLE001 - durable job owns full error reporting.
            completed = None
        if completed is not None and not new_distribution and req.model_profile_schema_version == MODEL_PROFILE_SCHEMA_VERSION:
            return config, new_distribution, single_b, bucket, completed
        from services.cloud_run_jobs_client import CloudRunJobsClient, JobAlreadyRunningError

        run_date = req.end_date or datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d")
        callback_task = f"active8-oof-{cadence}"
        run_id = f"{callback_task}:{run_date}:resolve-after-prep"
        env_overrides = {
            "OOF_MATERIALIZE_CADENCE": cadence,
            "OOF_MATERIALIZE_MODEL_PROFILE_SCHEMA": req.model_profile_schema_version,
            "OOF_MATERIALIZE_END_DATE": run_date,
            "OOF_MATERIALIZE_PROMOTE": "1" if req.promote else "0",
            "OOF_MATERIALIZE_DISPATCH_FULL_FIT": "1" if req.dispatch_full_fit else "0",
            "OOF_MATERIALIZE_RUN_ID": run_id,
            "OOF_MATERIALIZE_CALLBACK_TASK": callback_task,
            "OOF_MATERIALIZE_CONTINUATION_ATTEMPT": str(req.continuation_attempt),
            "OOF_MATERIALIZE_CONTINUATION_ONLY": "1" if req.continuation_only else "0",
        }
        if req.expected_cohort_id:
            env_overrides["OOF_MATERIALIZE_EXPECTED_COHORT_ID"] = req.expected_cohort_id
        if cadence == "monthly" and req.model_profile_schema_version == R33_PROFILE:
            # Card #968 F1: propagate normalized 4-env parity snapshot to the Cloud Run Job so any
            # divergence between controller service and active8-oof-materialize fails closed before prep/training.
            from services.r33_roster_selection import (
                EXPECTED_R33_ENV_VAR,
                serialize_expected_r33_env,
            )
            env_overrides[EXPECTED_R33_ENV_VAR] = serialize_expected_r33_env()
        from services.external_producer import load_cohort_dispatch, resolve_persisted_producers

        pre_oof = req.oof_producer
        pre_ff = req.full_fit_producer
        pre_p_oof: str | None = None
        pre_p_ff: str | None = None
        if req.expected_cohort_id and bucket is not None:
            try:
                pre_dispatch = load_cohort_dispatch(bucket, req.expected_cohort_id)
                pre_oof, pre_ff, pre_p_oof, pre_p_ff = resolve_persisted_producers(
                    pre_dispatch,
                    req_oof_producer=req.oof_producer,
                    req_full_fit_producer=req.full_fit_producer,
                    oof_producer_explicit="oof_producer" in req.model_fields_set,
                    full_fit_producer_explicit="full_fit_producer" in req.model_fields_set,
                )
            except ValueError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc
        _require_explicit_or_persisted_monthly_producers(
            cadence=cadence,
            oof_producer_explicit="oof_producer" in req.model_fields_set,
            full_fit_producer_explicit="full_fit_producer" in req.model_fields_set,
            persisted_oof_producer=pre_p_oof,
            persisted_full_fit_producer=pre_p_ff,
        )
        if "oof_producer" in req.model_fields_set or pre_p_oof is not None or pre_oof != "modal":
            env_overrides["OOF_MATERIALIZE_OOF_PRODUCER"] = pre_oof
        if "full_fit_producer" in req.model_fields_set or pre_p_ff is not None or pre_ff != "modal":
            env_overrides["OOF_MATERIALIZE_FULL_FIT_PRODUCER"] = pre_ff
        if req.full_fit_gpu_type is not None:
            env_overrides["OOF_MATERIALIZE_FULL_FIT_GPU_TYPE"] = req.full_fit_gpu_type
        if scheduler_ticket_id:
            env_overrides["OOF_MATERIALIZE_SCHEDULER_TICKET_ID"] = scheduler_ticket_id
            env_overrides["OOF_MATERIALIZE_SCHEDULER_RUN_ID"] = scheduler_run_id
        job_name = os.environ.get("OOF_MATERIALIZE_JOB_NAME", "active8-oof-materialize").strip()
        try:
            job_client = CloudRunJobsClient(job_name=job_name)
            if cadence == 'daily':
                from services.active8_daily_dispatch_guard import dispatch_daily_guarded, DailyDispatchBlocked
                try:
                    execution = dispatch_daily_guarded(
                        job_client, bucket, env_overrides=env_overrides,
                        expected_source_sha=os.environ.get('STOCKVISION_SOURCE_SHA', '') if single_b else None,
                    )
                except DailyDispatchBlocked as exc:
                    return config, new_distribution, single_b, bucket, {
                        "status": "blocked", "job_dispatched": False,
                        "reason": f"active8_daily_dispatch_guard:{exc}",
                        "cadence": cadence, "run_date": run_date,
                    }
            else:
                execution = job_client.run_job(env_overrides=env_overrides)
        except JobAlreadyRunningError as exc:
            return config, new_distribution, single_b, bucket, {
                "status": "pending",
                "reason": "materialization_job_active",
                "cadence": cadence,
                "run_date": run_date,
                "execution_id": exc.execution.execution_id,
                "execution_name": exc.execution.execution_name,
            }
        except Exception as exc:
            raise HTTPException(
                status_code=502,
                detail=f"OOF materialization job dispatch failed: {type(exc).__name__}: {exc}",
            ) from exc
        return config, new_distribution, single_b, bucket, {
            "status": "spawned",
            "reason": "durable_prep_first_oof_job_dispatched",
            "cadence": cadence,
            "run_date": run_date,
            "execution_id": execution.execution_id,
            "execution_name": execution.execution_name,
            "run_id": run_id,
        }
    return config, new_distribution, single_b, bucket, None


@router.post('/walk_forward/oof/retention/storage-archive')
def archive_walk_forward_oof_storage(req: OofStorageArchiveRequest):
    """Storage-only backup, independent of training-eligibility retirement."""
    from datetime import date
    from services.oof_storage_archive import TABLES, HeldOofObjects, archive_storage_step
    from services.walk_forward_retrain import _get_bucket
    try:
        date.fromisoformat(req.cutoff_date)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail='oof_storage_cutoff_invalid') from exc
    if not req.confirm:
        rows = LEARNING_D1_CLIENT.query(f'SELECT COUNT(*) rows FROM {req.table} WHERE cohort_id=? AND {TABLES[req.table]}<? AND rowid>?',
            [req.cohort_id, req.cutoff_date, req.after_rowid])
        return {'status': 'dry_run', 'candidates': rows[0]['rows'], 'deleted_rows': 0,
                'eligibility_changed': False, 'storage_only': True}
    bucket = _get_bucket()
    if bucket is None:
        raise HTTPException(status_code=503, detail='oof_storage_unavailable')
    return archive_storage_step(query=LEARNING_D1_CLIENT.query, ops=OPS_D1_CLIENT,
        store=HeldOofObjects(bucket), table=req.table, cohort_id=req.cohort_id,
        cutoff_date=req.cutoff_date, after_rowid=req.after_rowid, limit=req.limit)


_OOF_RETENTION_ARCHIVE_LOCK = asyncio.Lock()


def _archive_walk_forward_oof_sync(req: OofRetentionArchiveRequest) -> dict:
    from datetime import datetime, timezone
    from services.oof_hot_archive import (
        archive_superseded_oof_cohort,
        load_oof_archive_preflight,
    )
    from services.walk_forward_retrain import _get_bucket

    cohort_ids = sorted({
        str(value or "").strip()
        for value in req.cohort_ids
        if str(value or "").strip()
    })
    if not cohort_ids:
        raise HTTPException(status_code=400, detail="oof archive cohort_ids required")
    if not req.confirm:
        return {
            "status": "dry_run",
            "delete_hot": req.delete_hot,
            "cohorts": [load_oof_archive_preflight(cohort_id) for cohort_id in cohort_ids],
        }
    bucket = _get_bucket()
    if bucket is None:
        raise HTTPException(status_code=500, detail="GCS unavailable")
    results = []
    retention_run_id = None
    business_date = datetime.now(timezone.utc).date().isoformat()
    if req.delete_hot:
        retention_run_id = (
            f"oof-hot-data-retirement:oof_lineage_cold_archive_v2:{business_date}:"
            f"{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S%f')}"
        )
        OPS_D1_CLIENT.execute(
            """
            INSERT INTO data_retention_runs(run_id,policy_id,business_date,status)
            VALUES (?, 'oof_lineage_cold_archive_v2', ?, 'running')
            """,
            [retention_run_id, business_date],
        )
    try:
        for cohort_id in cohort_ids:
            result = archive_superseded_oof_cohort(
                cohort_id=cohort_id,
                bucket=bucket,
                delete_hot=req.delete_hot,
                chunk_size=req.chunk_size,
                delete_chunk_size=req.delete_chunk_size,
            )
            results.append(result)
    except Exception as exc:
        if retention_run_id is not None:
            OPS_D1_CLIENT.execute(
                """
                UPDATE data_retention_runs
                   SET status='error',
                       scanned_rows=?,
                       archived_rows=?,
                       deleted_rows=?,
                       archived_bytes=?,
                       last_error=?,
                       completed_at=CURRENT_TIMESTAMP
                 WHERE run_id=?
                """,
                [
                    sum(int(item.get("archive_row_count") or 0) for item in results),
                    sum(int(item.get("archive_row_count") or 0) for item in results),
                    sum(sum(int(value or 0) for value in (item.get("deleted_rows") or {}).values()) for item in results),
                    sum(sum(int(component.get("compressed_bytes") or 0) for component in item.get("components") or []) for item in results),
                    str(exc)[:1000],
                    retention_run_id,
                ],
            )
        raise HTTPException(
            status_code=409,
            detail={"cohort_id": cohort_id, "error": str(exc), "completed": results},
        ) from exc
    if retention_run_id is not None:
        archived_rows = sum(int(item.get("archive_row_count") or 0) for item in results)
        OPS_D1_CLIENT.execute(
            """
            UPDATE data_retention_runs
               SET status='success',
                   scanned_rows=?,
                   archived_rows=?,
                   deleted_rows=?,
                   archived_bytes=?,
                   completed_at=CURRENT_TIMESTAMP
             WHERE run_id=?
            """,
            [
                archived_rows,
                archived_rows,
                sum(sum(int(value or 0) for value in (item.get("deleted_rows") or {}).values()) for item in results),
                sum(sum(int(component.get("compressed_bytes") or 0) for component in item.get("components") or []) for item in results),
                retention_run_id,
            ],
        )
    return {
        "status": "completed",
        "delete_hot": req.delete_hot,
        "retention_run_id": retention_run_id,
        "cohorts": results,
    }


@router.post("/walk_forward/oof/retention/archive")
async def archive_walk_forward_oof(req: OofRetentionArchiveRequest):
    """Archive superseded OOF payloads before bounded hot-D1 deletion."""
    async with _OOF_RETENTION_ARCHIVE_LOCK:
        return await asyncio.to_thread(_archive_walk_forward_oof_sync, req)


@router.post("/walk_forward/analyze")
async def walk_forward_analyze(req: AnalyzeRequest):
    """Rebuild report for an already-persisted run (no retrain)."""
    def _analyze_sync() -> str:
        from services.walk_forward_retrain import (
            WalkForwardRun,
            WalkForwardWindowResult,
            load_current_universal_ic,
            build_report,
            _get_bucket,
        )
        import json

        bucket = _get_bucket()
        if bucket is None:
            raise HTTPException(status_code=500, detail="GCS unavailable")
        cohort_id = f"active8-oof-{req.start_date}-{req.end_date}"
        blob = bucket.blob(f"walk_forward/oof_cohorts/{cohort_id}/manifest.json")
        if not blob.exists():
            raise HTTPException(
                status_code=404,
                detail=f"No persisted OOF cohort manifest for {cohort_id}",
            )

        data = json.loads(blob.download_as_text())
        run = WalkForwardRun(
            start_date=data["start_date"],
            end_date=data["end_date"],
            train_window_days=data.get("train_window_days", 60),
            test_window_days=data.get("test_window_days", 30),
        )
        for w in data.get("windows", []):
            tr = w.get("train_range") or [None, None]
            te = w.get("test_range") or [None, None]
            run.windows.append(WalkForwardWindowResult(
                window_id=w.get("window_id"),
                train_range=(tr[0], tr[1]),
                test_range=(te[0], te[1]),
                model_metrics=w.get("model_metrics", {}),
                error=w.get("error"),
            ))
        run.aggregate = data.get("aggregate", {})

        return build_report(run, current_universal_ic=load_current_universal_ic())

    report = await asyncio.to_thread(_analyze_sync)
    return Response(content=report, media_type="text/markdown")


@router.get("/walk_forward/report/{start_date}/{end_date}")
async def walk_forward_report(start_date: str, end_date: str):
    """Fetch the raw JSON for a persisted run."""
    def _load_report_sync():
        from services.walk_forward_retrain import _get_bucket
        bucket = _get_bucket()
        if bucket is None:
            raise HTTPException(status_code=500, detail="GCS unavailable")
        cohort_id = f"active8-oof-{start_date}-{end_date}"
        blob = bucket.blob(f"walk_forward/oof_cohorts/{cohort_id}/manifest.json")
        if not blob.exists():
            raise HTTPException(status_code=404, detail="run not found")
        import json
        return json.loads(blob.download_as_text())

    return await asyncio.to_thread(_load_report_sync)


# Legacy non-publishing diagnostic utility. Daily NAV inventory is the adoption owner.
def _candidate_forward_is_complete(evaluation: dict) -> bool:
    status = evaluation.get("status")
    if status in {"waiting_for_preoutcome_locked_mature_dates", "evaluated"}:
        return True
    if evaluation.get("promotion_ready") is not False:
        return False
    if status == "offline_admission_blocked":
        return bool(evaluation.get("offline_rejections"))
    if status == "prospective_candidates_exhausted":
        rejections = evaluation.get("terminal_rejections")
        return isinstance(rejections, list) and bool(rejections) and all(
            isinstance(item, dict) and bool(item.get("artifact_id"))
            and isinstance(item.get("gate"), dict)
            and item["gate"].get("candidate_artifact_id") == item["artifact_id"]
            and item["gate"].get("decision") == "FAIL"
            and bool(item["gate"].get("failed_gates"))
            for item in rejections
        )
    return False


# Legacy non-publishing diagnostic utility. Daily NAV inventory is the adoption owner.
async def _evaluate_active_candidate_on_original_cohort(
    *, request_cohort_id: str, business_date: str, query_fn: Any, evaluate_current: Any,
) -> dict[str, Any]:
    from services.expected_return_candidate_forward_evaluator import active_locked_candidate_lane

    lane = active_locked_candidate_lane(query_fn, business_date)
    if lane is None or lane["cohort_id"] == request_cohort_id:
        return evaluate_current()
    # This is continuation of the existing lane, never training or activation of
    # an additional challenger. The exact manifest loader verifies its producer.
    continuation = await run_walk_forward_oof_lifecycle(OofLifecycleRequest(
        cadence="daily", end_date=business_date, dry_run=False, promote=False,
        dispatch_full_fit=False, continuation_only=True,
        expected_cohort_id=lane["cohort_id"],
    ))
    receipt = continuation.get("receipt") or {}
    evaluation = (continuation.get("candidate_forward_evaluation")
                  or (receipt.get("evidence_closure") or {}).get("candidate_forward_evaluation") or {})
    ids = evaluation.get("candidate_artifact_ids") or {}
    gate = (evaluation.get("gates") or {}).get("l4_alpha_ev") or {}
    valid = (not continuation.get("dependency_retry_required")
             and evaluation.get("status") in {"evaluated", "waiting_for_preoutcome_locked_mature_dates"}
             and ids.get("l4_alpha_ev") == lane["artifact_id"]
             and gate.get("evaluated_as_of_date") == business_date
             and gate.get("evaluation_cohort_id") == lane["cohort_id"])
    if not valid:
        return {"status": "active_candidate_original_cohort_pending",
                "active_lane": lane, "continuation_status": continuation.get("status"),
                "continuation_reason": continuation.get("reason"),
                "promotion_ready": False, "training_dispatched": False}
    return {**evaluation, "active_lane": lane,
            "evaluation_cohort_id": lane["cohort_id"],
            "request_cohort_id": request_cohort_id,
            "continuation_policy": "exact_original_cohort_no_training"}
