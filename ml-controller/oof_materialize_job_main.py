"""Cloud Run Job entrypoint for durable Active-8 OOF materialization."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from typing import Any

from services.oof_continuation import COMPUTE_WAIT_MAX_ATTEMPTS, continuation_limit

# One JSON object per line (Cloud Logging jsonPayload, with root_ticket_id when set).
from services.json_logging import configure_json_logging  # noqa: E402

configure_json_logging(logging.INFO)
logger = logging.getLogger("oof_materialize_job")


OOF_CONTINUATION_MAX_ATTEMPTS = COMPUTE_WAIT_MAX_ATTEMPTS
# Lifecycle statuses the Worker scheduler callback re-enqueues as a continuation
# (worker/src/routes/adminControlRoutes.ts); any other "triggered" would never be retried.
WORKER_CONTINUED_LIFECYCLE_STATUSES = frozenset({"pending", "spawned", "materialized", "shadow_evaluated"})


async def _callback_worker(payload: dict[str, Any]) -> None:
    from routers.pipeline import _callback_worker as callback

    if payload.get('task') == 'active8-oof-monthly' and (payload.get('metadata') or {}).get('monthly_training_closure'):
        # Worker verifies GCS/D1 through Controller before settling the ticket.
        # The shared 15s callback budget is insufficient for this bounded readback.
        import httpx
        async with httpx.AsyncClient(timeout=150.0) as client:
            await callback(payload, client=client)
    else:
        await callback(payload)


def _truthy(value: str) -> bool:
    return value.strip().lower() not in {"0", "false", "no", "off"}


def _bounded_int(name: str, default: int, minimum: int, maximum: int) -> int:
    raw = os.environ.get(name, str(default)).strip()
    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError(f"invalid integer {name}={raw}") from exc
    if not minimum <= value <= maximum:
        raise RuntimeError(f"{name} outside [{minimum},{maximum}]: {value}")
    return value


async def _execute_lifecycle(**kwargs) -> dict[str, Any]:
    """Mature data independently even when the day's Paper plan is absent."""
    if kwargs['cadence'] != 'daily':
        return await _execute_account_lifecycle(**kwargs)
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from services.trading_config_loader import load_merged_trading_config_with_contract
    config = load_merged_trading_config_with_contract().config
    if config.get('l4Distribution') is None:
        return await _execute_account_lifecycle(**kwargs, _daily_config=config)
    from services.l4_forward_refresh import attach_daily_result
    business_date = kwargs.get('end_date') or datetime.now(ZoneInfo('Asia/Taipei')).date().isoformat()
    from services.l4_opb_arm_replay import attach_daily_replay
    data_task = asyncio.create_task(asyncio.to_thread(attach_daily_result, {}, config, business_date))
    # OPB arm replay is research evidence; its outcome never changes closure status.
    replay_task = asyncio.create_task(asyncio.to_thread(attach_daily_replay, config, business_date))
    try:
        result = await _execute_account_lifecycle(**kwargs, _daily_config=config)
    except Exception as exc:
        logger.exception('[OofMaterializeJob] account closure failed; independent label refresh continues')
        result = {'status': 'failed', 'reason': 'daily_account_closure_failed', 'error_type': type(exc).__name__}
    data_result = await data_task
    replay_result = await replay_task
    if isinstance(replay_result, dict):
        replay_result = dict(replay_result)
        replay_result.setdefault('business_date', business_date)
        if 'context_identity' not in replay_result:
            try:
                from services.l4_opb_replay_dispatch import _policy_is_v3, current_context_identity
                if _policy_is_v3(config):
                    replay_result['context_identity'] = current_context_identity(config)
            except Exception as exc:
                logger.warning(
                    '[OofMaterializeJob] failed to resolve opb replay context_identity error_type=%s error=%s',
                    type(exc).__name__, str(exc)[:200],
                )
    result['opb_arm_replay'] = replay_result
    result['forward_learning_data'] = data_result['forward_learning_data']
    if data_result.get('status') == 'failed':
        result.update(accounting_status=result.get('status'), status='failed',
                      dependency_retry_required=True, reason='l4_forward_refresh_failed')
    elif data_result.get('status') == 'pending':
        result['dependency_retry_required'] = True
        if result.get('status') not in ('failed', 'blocked'):
            result.update(accounting_status=result.get('status'), status='pending',
                reason=data_result.get('reason','l4_native_inference_pending'),
                external_compute_pending=data_result.get('external_compute_pending',False))
    return result


async def _execute_account_lifecycle(
    *,
    cadence: str,
    end_date: str | None,
    promote: bool,
    dispatch_full_fit: bool,
    expected_cohort_id: str | None,
    continuation_attempt: int,
    continuation_only: bool,
    oof_producer: str | None = None,
    full_fit_producer: str | None = None,
    _daily_config: dict | None = None,
) -> dict[str, Any]:
    """Run independent NAV reconciliation before prep can block the OOF branch.

    NAV reads only its original sealed receipts. OOF failures remain failures;
    NAV failures preserve healthy OOF evidence work but cannot certify closure.
    This reuses the same owner called by direct forward materialization.
    """
    kwargs = dict(cadence=cadence, end_date=end_date, promote=promote,
        dispatch_full_fit=dispatch_full_fit, expected_cohort_id=expected_cohort_id,
        continuation_attempt=continuation_attempt, continuation_only=continuation_only,
        oof_producer=oof_producer, full_fit_producer=full_fit_producer)
    if cadence != "daily":
        return await _execute_oof_lifecycle(**kwargs)
    from services.trading_config_loader import load_merged_trading_config_with_contract
    config=_daily_config if _daily_config is not None else load_merged_trading_config_with_contract().config
    from services.single_b_daily_closure import single_b_daily_closure
    single_result = single_b_daily_closure(config, end_date)
    if single_result is not None:
        # The formal Paper plan closure is the whole daily closure; a missing
        # plan stays blocked. Atomic paired NAV is retired for layered strategy
        # evaluation (R33 B#0), so no strategy NAV closure runs or gates here.
        return single_result
    new_distribution=config.get('l4Distribution') is not None
    nav = await asyncio.to_thread(
        _execute_daily_nav,
        end_date=end_date,
        retire_legacy_owners=new_distribution,
        publish_strategy_display=True,
    )
    nav_failed = nav.get("status") == "failed"
    candidates = nav.pop('_adoption_candidates', [])
    if promote and not nav_failed:
        from services.paired_nav_daily_adoption import run_daily_ev_adoption
        nav['adoption'] = await run_daily_ev_adoption(candidates=candidates, business_date=nav['as_of_date'])
        if nav['adoption']['status'] == 'incomplete':
            nav = {**nav, 'accounting_status': nav['status'], 'status': 'failed',
                   'reason': 'paired_nav_daily_closure_incomplete'}
            nav_failed = True
    else:
        nav['adoption'] = {'status': 'blocked_by_nav_failure' if nav_failed else 'disabled_by_request'}
    if new_distribution:
        from services.l4_oof_lifecycle import L4DailyPlanPending, daily_plan_closure, verified_paper_closure_with_incomplete_comparison
        from services.d1_domain_client import client_proxy_for_domain
        try:
            closure=daily_plan_closure(config,nav['as_of_date'],client_proxy_for_domain('paper'))
        except L4DailyPlanPending as exc:
            return {'status':'pending','dependency_retry_required':True,
                    'reason':str(exc),'nav_retry_required':nav_failed,
                    'paired_nav_maturity':nav,'promoted':False}
        if nav_failed and not verified_paper_closure_with_incomplete_comparison(nav,closure,client_proxy_for_domain):
            return {'status':'pending','dependency_retry_required':True,'nav_retry_required':True,'paired_nav_maturity':nav}
        return {'status':'native_l4_daily_accounted','native_l4_daily_closure':closure,
                'paired_nav_maturity':nav,'nav_retry_required':False,'promoted':False,
                'comparison_review_status':'incomplete_no_promotion' if nav_failed else 'current',
                'completion_scope':'verified_formal_paper_plan' if nav_failed else 'plan_and_nav'}
    # A failed NAV handoff must not authorize a challenger pointer transition.
    # Existing serving/trading is untouched; prep and shadow work still proceed.
    # Daily adoption has a single owner before OOF. Its diagnostics may continue,
    # but the old late path must not make a second, differently selected decision.
    kwargs["promote"] = False
    try:
        result = await _execute_oof_lifecycle(**kwargs)
    except Exception as exc:  # Keep NAV evidence on the existing error callback.
        logger.exception("[OofMaterializeJob] OOF branch failed after independent NAV")
        result = {"status": "failed", "reason": f"{type(exc).__name__}: {exc}"}
    result["paired_nav_maturity"] = nav
    result["nav_retry_required"] = nav_failed
    if nav_failed and result.get("status") != "failed":
        result["oof_lifecycle_status"] = result.get("status")
        # Worker continuation accepts pending, not an OOF-only cached complete.
        result["status"] = "pending"
        result["dependency_retry_required"] = True
    return result


def _nav_business_date(end_date: str | None, now=None) -> str:
    from datetime import date, datetime, timedelta, timezone

    today = (now or datetime.now(timezone.utc)).astimezone(timezone(timedelta(hours=8))).date()
    business_date = end_date or today.isoformat()
    parsed = date.fromisoformat(business_date)
    if parsed.isoformat() != business_date or parsed > today:
        raise ValueError("paired_nav_business_date_invalid_or_future")
    return business_date


def _execute_daily_nav(*, end_date: str | None, now=None, retire_legacy_owners=False, publish_strategy_display=False) -> dict[str, Any]:
    from services.paired_nav_evidence import reuse_verified_nav_evidence
    started = time.monotonic()
    # An invalid or future cutoff fails before the receipt reuse, accounting or
    # display publication can touch D1 or storage.
    try:
        _nav_business_date(end_date, now)
    except ValueError as exc:
        logger.error("[OofMaterializeJob] Independent NAV closure refused: %s", exc)
        return {"status": "failed", "as_of_date": end_date, "accounting_status": None,
                "reason": "paired_nav_daily_closure_incomplete", "error_type": type(exc).__name__}
    from services.paired_nav_scan_once import scan_each_snapshot_once
    from services.runtime_phase_metrics import measured_phase
    # Census, owner and display sweeps re-read the same 0.7-2.4 GB contexts with
    # different projections; scan each verified snapshot once for all of them.
    with measured_phase("daily_nav"), scan_each_snapshot_once(), reuse_verified_nav_evidence():
        if retire_legacy_owners and end_date and now is None:
            from services.daily_nav_read_receipt import run_with_receipt, GcsReceiptStore
            from services.d1_domain_client import D1DataDomain, client_for_domain
            from services.walk_forward_retrain import _get_bucket
            try:
                receipt_store = GcsReceiptStore(_get_bucket())
            except Exception:
                receipt_store = None  # Optional reuse must not block the original owner.
            result = run_with_receipt(business_date=end_date,
                client=client_for_domain(D1DataDomain.LEARNING), store=receipt_store,
                run=lambda client: _execute_daily_nav_scoped(end_date=end_date,
                    retire_legacy_owners=True, _client=client))
        else:
            result = _execute_daily_nav_scoped(end_date=end_date, now=now,
                retire_legacy_owners=retire_legacy_owners)
        # Also run on an unchanged daily-accounting retry: a missing display
        # artifact must not stay missing merely because accounting was cached.
        if publish_strategy_display and result.get('as_of_date'):
            try:
                from services.strategy_nav_read_model import refresh_strategy_nav_read_model, production_read_store
                from services.d1_domain_client import D1DataDomain, client_for_domain
                result['strategy_nav_read_model'] = refresh_strategy_nav_read_model(
                    business_date=result['as_of_date'], client=client_for_domain(D1DataDomain.LEARNING),
                    store=production_read_store(), now=now)
            except Exception as exc:
                logger.warning('[DailyNav] strategy NAV display unavailable error_type=%s', type(exc).__name__)
                result['strategy_nav_read_model'] = {'status': 'unavailable',
                    'reason': 'strategy_nav_display_publication_failed', 'promotion_allowed': False}
    logger.info('[DailyNav] finished seconds=%.2f status=%s', time.monotonic() - started, result.get('status'))
    return result


def _execute_daily_nav_scoped(*, end_date: str | None, now=None, retire_legacy_owners=False, _client=None) -> dict[str, Any]:
    from datetime import datetime, timedelta, timezone

    clock = now or datetime.now(timezone.utc)
    business_date = end_date or clock.astimezone(timezone(timedelta(hours=8))).date().isoformat()
    result = {}
    try:
        from routers.walk_forward import _materialize_nav_with_reviews
        from services.d1_domain_client import D1DataDomain, client_for_domain
        business_date = _nav_business_date(end_date, clock)
        client = _client or client_for_domain(D1DataDomain.LEARNING)
        from services.paired_nav_daily_review import NavDailyReviewIncomplete
        review_incomplete = False
        try:
            result = _materialize_nav_with_reviews(business_date=business_date, learning_client=client, now=clock)
        except NavDailyReviewIncomplete as exc:
            # Accounting already completed. Keep the review failure visible,
            # but do not strand candidate date/status projections behind it.
            result = exc.nav_maturity
            review_incomplete = True
        from services.paired_nav_daily_candidates import refresh_registered_ev_nav_decisions
        from services.walk_forward_retrain import _get_bucket
        from services.paired_nav_opb_daily import refresh_registered_opb_nav_decisions
        from services.paired_nav_l3_daily import refresh_registered_l3_nav_decisions
        from services.paired_nav_policy_daily import (
            refresh_registered_atomic_nav_decisions, refresh_registered_route_nav_decisions,
        )
        adoption_candidates = []
        projections = (
            ('candidate_decisions', refresh_registered_ev_nav_decisions,
             {'writer': client.batch_execute, 'bucket_factory': _get_bucket}),
            ('opb_candidate_decisions', refresh_registered_opb_nav_decisions,
             {'writer': client.batch_execute}),
            ('l3_candidate_decisions', refresh_registered_l3_nav_decisions, {}),
            ('atomic_candidate_decisions', refresh_registered_atomic_nav_decisions, {}),
            ('route_candidate_decisions', refresh_registered_route_nav_decisions, {}),
        )
        for component, refresh, extra in projections:
            active = {'route_candidate_decisions', 'atomic_candidate_decisions'}
            if retire_legacy_owners and component not in active:
                result[component]={'status':'retired_or_requires_paired_l3_l4_release','failures':[],
                    'promotion_allowed':False,'legacy_evidence_retained':True}
                continue
            try:
                result[component] = refresh(
                    business_date=business_date, query=client.query, now=clock,
                    adoption_candidates=adoption_candidates, **extra)
            except Exception as exc:
                # A failed inventory/projection must not starve healthy owners.
                # Unknown progress is not an empty successful inventory: partial
                # writes may exist. The outer lifecycle still blocks adoption
                # and retries the original idempotent owners without re-review.
                logger.exception('[OofMaterializeJob] NAV projection failed: %s', component)
                result[component] = {
                    'schema_version': 'paired-nav-daily-candidates-v1',
                    'as_of_date': business_date, 'status': 'partial_nav_candidate_decisions',
                    'candidate_count': None, 'evaluated_count': None,
                    'inventory_checksum': None, 'decisions_checksum': None,
                    'decisions': [], 'failure_count': 1,
                    'failures': [{'component': component, 'stage': 'refresh',
                        'reason': 'nav_candidate_projection_incomplete',
                        'error_type': type(exc).__name__}],
                    'registry_state_unchanged': None, 'promotion_allowed': False,
                }
        result['_adoption_candidates'] = adoption_candidates
        if review_incomplete or any(result[key]['failures'] for key, _, _ in projections):
            return {**result, 'status': 'failed', 'accounting_status': result['status'],
                'as_of_date': business_date, 'reason': 'paired_nav_daily_closure_incomplete'}
        return {**result, "as_of_date": business_date}
    except Exception as exc:
        logger.exception("[OofMaterializeJob] Independent NAV closure failed")
        maturity = getattr(exc, 'nav_maturity', None)
        preserved = maturity if isinstance(maturity, dict) else result
        return {**preserved, "status": "failed", "as_of_date": business_date,
            "accounting_status": preserved.get("status"),
            "reason": "paired_nav_daily_closure_incomplete", "error_type": type(exc).__name__}


def _nav_callback_summary(nav: dict[str, Any]) -> dict[str, Any]:
    """Callback carries closure evidence, not entire portfolios or row histories."""
    reviews = nav.get("family_reviews") or {}
    failure_counts: dict[str, int] = {}
    for failure in reviews.get("failures", []):
        reason = failure["reason"]
        failure_counts[reason] = failure_counts.get(reason, 0) + 1
    return {key: nav[key] for key in (
        "status", "accounting_status", "as_of_date", "reason", "error_type", "journal_chain_verified",
        "journal_chain_checksum", "accounted_pair_sessions", "recorded_pair_sessions",
        "processed_pair_sessions", "latest_nav_session", "latest_accounting_session",
    ) if key in nav} | {"family_reviews": {key: reviews[key] for key in (
        "status", "policy_checksum", "source_population_checksum", "promotion_allowed",
    ) if key in reviews} | {"failure_counts": failure_counts},
        'candidate_decisions': nav.get('candidate_decisions') or {},
        'opb_candidate_decisions': nav.get('opb_candidate_decisions') or {},
        'l3_candidate_decisions': nav.get('l3_candidate_decisions') or {},
        'atomic_candidate_decisions': nav.get('atomic_candidate_decisions') or {},
        'route_candidate_decisions': nav.get('route_candidate_decisions') or {},
        'adoption': nav.get('adoption') or {}}


async def _execute_oof_lifecycle(
    *, cadence: str, end_date: str | None, promote: bool, dispatch_full_fit: bool,
    expected_cohort_id: str | None, continuation_attempt: int, continuation_only: bool,
    oof_producer: str | None = None, full_fit_producer: str | None = None,
) -> dict[str, Any]:
    from routers.walk_forward import OofLifecycleRequest, run_walk_forward_oof_lifecycle
    from services.active8_prep_lifecycle import (
        Active8PrepDependencyPending,
        ensure_active8_daily_prep,
    )
    from services.external_producer import validate_producer_mode
    from services.r33_roster_selection import verify_expected_r33_env

    # Card #968 F1: verify 4-env parity against controller service BEFORE prep or training dispatch.
    # Skipped cleanly when OOF_MATERIALIZE_EXPECTED_R33_ENV is absent (manual direct Job run).
    verify_expected_r33_env()

    validated_oof_producer = (
        validate_producer_mode(oof_producer, field_name="oof_producer")
        if oof_producer is not None
        else None
    )
    validated_full_fit_producer = (
        validate_producer_mode(full_fit_producer, field_name="full_fit_producer")
        if full_fit_producer is not None
        else None
    )

    if continuation_only and expected_cohort_id and cadence != "daily":
        # Exact continuation reuses the checksum-bound cohort. Rebuilding a
        # current prep cannot change its evidence and would conflate the
        # orchestration deploy with the historical ML artifact producer.
        # Daily still verifies its separate current forward-evidence prep.
        prep = {
            "status": "reused_immutable_cohort",
            "cohort_id": expected_cohort_id,
            "training_dispatched": False,
        }
    else:
        try:
            profile = os.environ.get("OOF_MATERIALIZE_MODEL_PROFILE_SCHEMA", "active8-release-model-profiles-v3")
            prep_options = {} if profile == "active8-release-model-profiles-v3" else {"model_profile_schema_version":profile}
            if cadence in ('weekly', 'monthly'):
                from services.oof_prep_events import prep_context, reconcile_current
                from services.pipeline_input_events import InputDeferred
                with prep_context(cadence=cadence, end_date=end_date, profile=profile, controls={
                        'promote':promote, 'dispatch_full_fit':dispatch_full_fit,
                        'continuation_attempt':continuation_attempt, 'continuation_only':continuation_only,
                        'oof_producer':validated_oof_producer, 'full_fit_producer':validated_full_fit_producer}):
                    try:
                        reconcile_current()
                        prep = await ensure_active8_daily_prep(end_date=end_date, dry_run=False, **prep_options)
                    except InputDeferred as exc:
                        return {'status': 'pending', 'reason': 'awaiting_oof_' + exc.kind,
                                'dependency_retry_required': True,
                                'prep_lifecycle': {'stage_path': exc.path, 'cloud_compute_stopped': True}}
            else:
                prep = await ensure_active8_daily_prep(end_date=end_date, dry_run=False, **prep_options)
        except Active8PrepDependencyPending as exc:
            return {
                "status": "pending",
                "reason": exc.reason,
                "dependency_retry_required": True,
                "prep_lifecycle": exc.evidence,
            }
    lifecycle_req_kwargs: dict[str, Any] = {
        "model_profile_schema_version": os.environ.get("OOF_MATERIALIZE_MODEL_PROFILE_SCHEMA", "active8-release-model-profiles-v3"),
        "cadence": cadence,
        "end_date": end_date,
        "dry_run": False,
        "promote": promote,
        "dispatch_full_fit": dispatch_full_fit,
        "expected_cohort_id": expected_cohort_id,
        "continuation_attempt": continuation_attempt,
        "continuation_only": continuation_only,
    }
    if validated_oof_producer is not None:
        lifecycle_req_kwargs["oof_producer"] = validated_oof_producer
    if validated_full_fit_producer is not None:
        lifecycle_req_kwargs["full_fit_producer"] = validated_full_fit_producer
    full_fit_gpu_type = os.environ.get("OOF_MATERIALIZE_FULL_FIT_GPU_TYPE", "").strip()
    if full_fit_gpu_type:
        lifecycle_req_kwargs["full_fit_gpu_type"] = full_fit_gpu_type  # Literal["A100", "L4"]; else 422.
    result = await run_walk_forward_oof_lifecycle(OofLifecycleRequest(**lifecycle_req_kwargs))
    result["prep_lifecycle"] = prep
    return result


async def _execute_allocator_snapshot(
    *,
    start_date: str,
    end_date: str,
    lineage_cohort_id: str,
) -> dict[str, Any]:
    from services.allocator_ev_feature_snapshot_backfill import (
        backfill_allocator_ev_feature_snapshots,
    )

    return await asyncio.to_thread(
        backfill_allocator_ev_feature_snapshots,
        start_date=start_date,
        end_date=end_date,
        next_session_date=os.environ.get("OOF_MATERIALIZE_NEXT_SESSION_DATE", "").strip() or None,
        dry_run=False,
        candidate_limit=_bounded_int("OOF_MATERIALIZE_CANDIDATE_LIMIT", 1000, 1, 5000),
        l4_lookback_days=_bounded_int("OOF_MATERIALIZE_L4_LOOKBACK_DAYS", 90, 30, 365),
        l4_min_samples=_bounded_int("OOF_MATERIALIZE_L4_MIN_SAMPLES", 500, 50, 10000),
        l4_min_dates=_bounded_int("OOF_MATERIALIZE_L4_MIN_DATES", 20, 5, 252),
        l4_training_limit=_bounded_int("OOF_MATERIALIZE_L4_TRAINING_LIMIT", 6000, 500, 20000),
        lineage_cohort_id=lineage_cohort_id,
    )


async def _execute_semantic_reconciliation(
    *,
    expected_cohort_id: str | None,
    knowledge_cutoff_date: str | None,
    cadence: str,
) -> dict[str, Any]:
    from routers.walk_forward import reconcile_terminal_oof_feature_semantics

    if not expected_cohort_id or not knowledge_cutoff_date:
        raise RuntimeError(
            "semantic reconciliation requires exact cohort and knowledge cutoff"
        )
    return await reconcile_terminal_oof_feature_semantics(
        cohort_id=expected_cohort_id,
        knowledge_cutoff_date=knowledge_cutoff_date,
        lifecycle_cadence=cadence,
    )


async def _execute_forward_extension_resume(
    *,
    expected_cohort_id: str | None,
    knowledge_cutoff_date: str | None,
    forward_extension_manifest_path: str | None,
) -> dict[str, Any]:
    """Consume one verified immutable forward extension without rebuilding prep or models."""

    from routers.walk_forward import OofMaterializeRequest, materialize_walk_forward_oof

    if not expected_cohort_id or not knowledge_cutoff_date:
        raise RuntimeError(
            "forward extension resume requires exact cohort and knowledge cutoff"
        )
    if not forward_extension_manifest_path:
        raise RuntimeError("forward extension resume requires exact manifest path")
    result = await materialize_walk_forward_oof(OofMaterializeRequest(
        cohort_id=expected_cohort_id,
        knowledge_cutoff_date=knowledge_cutoff_date,
        # This mode is mutation-isolated from serving, but it must persist the
        # checksum-bound candidate artifact before the forward evaluator reads
        # the registry. A dry run rebuilt the corrected artifact only in
        # memory and then evaluated the stale pre-fix candidate instead.
        dry_run=False,
        confirm=True,
        promote=False,
        dispatch_full_fit=False,
        lifecycle_cadence="daily",
        forward_extension_manifest_path=forward_extension_manifest_path,
        persist_forward_shadow_coverage=True,
    ))
    extension = result.get("forward_extension")
    extension = extension if isinstance(extension, dict) else {}
    dates = sorted({
        str(value or "")[:10]
        for value in extension.get("dates") or []
        if len(str(value or "")[:10]) == 10
    })
    if not dates:
        raise RuntimeError("forward extension resume produced no verified dates")
    coverage = result.get("physical_prediction_coverage")
    coverage = coverage if isinstance(coverage, dict) else {}
    result.update({
        "status": "shadow_evaluated",
        "promoted": False,
        "promotion_allowed": False,
        "promotion_attempted": False,
        "training_dispatched": False,
        "serving_pointer_changed": False,
        "promotion_reason": "immutable_forward_extension_resume_shadow_only",
        "forward_extension_manifest_path": forward_extension_manifest_path,
        "calendar": {
            "cutoff": knowledge_cutoff_date,
            "mature_max_date": dates[-1],
            "calendar_source": "immutable_forward_extension_manifest",
            "parent_physical_coverage": {
                "max_date": coverage.get("base_max_date"),
            },
        },
        "prep_lifecycle": {
            "status": "reused_immutable_forward_extension",
            "business_date": knowledge_cutoff_date,
            "training_dispatched": False,
        },
    })
    return result


def _dependency_retry_reason(result: dict[str, Any]) -> str:
    if result.get("nav_retry_required"):
        return "paired_nav_daily_closure_incomplete"
    forward_extension = result.get("daily_forward_extension")
    forward_extension = forward_extension if isinstance(forward_extension, dict) else {}
    full_fit = result.get("full_fit_dispatch")
    full_fit = full_fit if isinstance(full_fit, dict) else {}
    opb_refresh = result.get("opb_refresh")
    opb_refresh = opb_refresh if isinstance(opb_refresh, dict) else {}
    for value in (
        forward_extension.get("reason"),
        full_fit.get("reason"),
        opb_refresh.get("error"),
        result.get("candidate_forward_promotion_error"),
        result.get("reason"),
    ):
        if str(value or "").strip():
            return str(value).strip()
    return "dependency_retry_required"


def _opb_deferred_subject(business_date: Any, context_identity: Any) -> str:
    """Suffix `@<business_date>:<fp8>` identifying which business date and OPB fingerprint
    deferred days belong to (board#824 Item 3). Empty when neither is valid."""
    import re
    day = str(business_date or "").strip()
    day = day if re.fullmatch(r"\d{4}-\d{2}-\d{2}", day) else ""
    fp = str(context_identity or "").strip()
    fp8 = fp[:8].lower() if re.fullmatch(r"[0-9a-fA-F]{8,64}", fp) else ""
    if day and fp8:
        return f"@{day}:{fp8}"
    if day:
        return f"@{day}"
    if fp8:
        return f"@{fp8}"
    return ""


def _opb_attention(replay: Any) -> str:
    """`attention=` token of the OPB arm replay (status classification unchanged), on the
    nightly OOF summary and the independent replay summary alike: terminal rejections,
    the failed, missing-price and deferred days left for the next business date (with
    `@<business_date>:<fp8>` on deferred when known), a run that failed before any day
    (config, D1), and warm-start outcomes (`opb_warm_*`).
    Matches the Worker's `opbReplayAttention` token set verbatim."""
    replay = replay if isinstance(replay, dict) else {}
    subject = _opb_deferred_subject(replay.get("business_date"), replay.get("context_identity"))
    keys = ("rejected", "failed", "missing_price", "deferred")
    parts = [
        f"opb_replay_{key}:{len(replay[key + '_dates'])}{subject if key == 'deferred' else ''}"
        for key in keys if replay.get(key + "_dates")
    ]
    if replay.get("status") == "failed" and not replay.get("failed_dates"):
        parts.append("opb_replay_run_failed")      # setup failure (config, D1): no day was tried
    warm = replay.get("warm_start")
    if isinstance(warm, dict):
        for key in ("rejected", "failed", "deferred"):
            if warm.get(key + "_dates"):
                parts.append(f"opb_warm_{key}:{len(warm[key + '_dates'])}")
        if warm.get("status") == "failed":
            parts.append("opb_warm_run_failed")
        elif warm.get("status") == "running":
            parts.append("opb_warm_unfinished")
    return "attention=" + ",".join(parts) if parts else ""


def _summary(run_id: str, result: dict[str, Any], *, mode: str) -> str:
    if mode == "opb_arm_replay":
        warm = result.get("warm_start") if isinstance(result.get("warm_start"), dict) else {}
        live_failed = sorted(result.get("failed_dates") or [])
        live_deferred = sorted(result.get("deferred_dates") or [])
        live_rejected = sorted(result.get("rejected_dates") or [])
        warm_failed = sorted(warm.get("failed_dates") or [])
        warm_deferred = sorted(warm.get("deferred_dates") or [])
        warm_rejected = sorted(warm.get("rejected_dates") or [])
        parts = [
            f"run_id={run_id}",
            f"opb_replay={result.get('status', 'unknown')}",
            f"failed={len(live_failed) + len(warm_failed)}",
            *(["failed_dates=" + ",".join(live_failed)] if live_failed else []),
            f"deferred={len(live_deferred) + len(warm_deferred)}",
            *(["rejected_dates=" + ",".join(live_rejected)] if live_rejected else []),
            f"rejected={len(live_rejected) + len(warm_rejected)}",
            f"progress={int(result.get('progress') or 0) + int(warm.get('progress') or 0)}",
        ]
        if warm:
            parts.extend([
                f"warm_status={warm.get('status', 'unknown')}",
                f"warm_failed={len(warm_failed)}",
                f"warm_rejected={len(warm_rejected)}",
                f"warm_deferred={len(warm_deferred)}",
                f"warm_progress={int(warm.get('progress') or 0)}",
            ])
            if warm_failed:
                parts.append("warm_failed_dates=" + ",".join(warm_failed))
            if warm_rejected:
                parts.append("warm_rejected_dates=" + ",".join(warm_rejected))
        attention = _opb_attention(result)
        if attention:
            parts.append(attention)
        return " ".join(parts)
    if mode == "allocator_snapshot":
        return " ".join([
            f"run_id={run_id}",
            f"status={result.get('status', 'unknown')}",
            f"built={result.get('snapshots_built', 0)}",
            f"written={result.get('written', 0)}",
            f"skipped_days={result.get('skipped_days', 0)}",
            f"without_l4={result.get('snapshots_without_l4', 0)}",
            "l4_blockers=" + json.dumps(
                result.get("l4_materialization_blockers") or {}, separators=(",", ":"), sort_keys=True
            ),
        ])
    if mode == "semantic_reconcile_only":
        return " ".join([
            f"run_id={run_id}",
            f"status={result.get('status', 'unknown')}",
            f"cohort={result.get('cohort_id', 'none')}",
            f"training_dispatched={bool(result.get('training_dispatched'))}",
            f"promotion_attempted={bool(result.get('promotion_attempted'))}",
            f"serving_pointer_changed={bool(result.get('serving_pointer_changed'))}",
        ])
    summary_reason = (
        result.get("promotion_reason")
        or (_dependency_retry_reason(result) if result.get("dependency_retry_required") else result.get("reason"))
        or "none"
    )
    parts = [
        f"run_id={run_id}",
        f"status={result.get('status', 'unknown')}",
        f"cohort={result.get('cohort_id', 'none')}",
        f"promoted={bool(result.get('promoted'))}",
        f"reason={summary_reason}",
        f"full_fit={str((result.get('full_fit_dispatch') or (result.get('receipt') or {}).get('full_fit_dispatch') or {}).get('status') or 'none')}",
    ]
    if (
        result.get("external_runner_stale") is True
        or (result.get("full_fit_dispatch") or {}).get("external_runner_stale") is True
    ):
        parts.append("external_runner_stale=true")
    incumbent_health = result.get("incumbent_health")
    if isinstance(incumbent_health, dict) and incumbent_health:
        parts.append(f"incumbent_health={incumbent_health.get('status') or 'unknown'}")
        if "incumbent_healthy" in incumbent_health:
            ih_val = incumbent_health.get("incumbent_healthy")
            parts.append(
                f"incumbent_healthy={'null' if ih_val is None else ('true' if ih_val else 'false')}"
            )
        if incumbent_health.get("reason"):
            parts.append(f"incumbent_health_reason={str(incumbent_health['reason'])[:120]}")
        comp_failures = incumbent_health.get("completeness_failures")
        if isinstance(comp_failures, list) and comp_failures:
            formatted = ",".join(
                f"{item.get('model_name')}:{item.get('reason')}"
                for item in comp_failures
                if isinstance(item, dict) and item.get("model_name")
            )
            if formatted:
                parts.append(f"incumbent_completeness_failed={formatted[:200]}")
    missing_declared = result.get("missing_declared_dates")
    if isinstance(missing_declared, dict) and missing_declared:
        formatted_missing = ";".join(
            f"{fold}={','.join(map(str, days))}"
            for fold, days in sorted(missing_declared.items())
            if days
        )
        if formatted_missing:
            parts.append(f"missing_declared_dates={formatted_missing[:200]}")
    if result.get('comparison_review_status'):
        parts.extend(['comparison_review=' + result['comparison_review_status'],
            'completion_scope=' + result['completion_scope']])
    if _opb_attention(result.get('opb_arm_replay')):
        parts.append(_opb_attention(result.get('opb_arm_replay')))
    forward = result.get('forward_learning_data')
    if isinstance(forward, dict):
        parts.extend([f"forward_data={forward.get('status', 'unknown')}",
            f"forward_observed={forward.get('latest_observed_signal_date') or 'none'}",
            f"forward_mature={forward.get('latest_mature_evaluation_date') or 'none'}",
            f"forward_training_eligible={forward.get('latest_training_eligible_date') or 'none'}",
            f"forward_excluded={','.join(forward.get('excluded_signal_dates') or []) or 'none'}"])
    adoption = (result.get('strategy_comparison_nav') or result.get('paired_nav_maturity') or {}).get('adoption')
    if isinstance(adoption, dict):
        committed = dict((adoption.get('closure') or {}).get('promoted_by_owner') or {})
        for key, owner in (('ensemble', 'ensemble'), ('route', 'l15_route'),
                           ('atomic', 'atomic_strategy'), ('opb', 'opb_arm_prior')):
            receipt = adoption.get(key)
            if (isinstance(receipt, dict) and receipt.get('complete') is True
                    and receipt.get('pointer_committed') is True and receipt.get('owner') == owner
                    and receipt.get('completion_scope') == 'publication'):
                committed[owner] = True
        waiting = sorted({f"{item['owner']}:{item.get('state') or item.get('reason') or 'pending'}"
            for item in adoption.get('waiting', []) if isinstance(item, dict) and item.get('owner')})
        parts.extend([f"nav_adoption={adoption.get('status', 'unknown')}",
            'nav_committed=' + (','.join(owner for owner in sorted(committed) if committed[owner]) or 'none'),
            'nav_waiting=' + (','.join(waiting) or 'none')])
        opb = adoption.get('opb') or {}
        if (opb.get('complete') is True and opb.get('completion_scope') == 'retirement'
                and opb.get('retired') is True and opb.get('pointer_committed') is False):
            parts.append('nav_retired=opb_arm_prior')
    prep_lifecycle = result.get("prep_lifecycle")
    prep_lifecycle = prep_lifecycle if isinstance(prep_lifecycle, dict) else {}
    if prep_lifecycle.get("expected_business_date") or prep_lifecycle.get("snapshot_business_date"):
        parts.extend([
            f"expected_snapshot_date={prep_lifecycle.get('expected_business_date') or 'missing'}",
            f"actual_snapshot_date={prep_lifecycle.get('snapshot_business_date') or prep_lifecycle.get('business_date') or 'missing'}",
            f"snapshot_id={prep_lifecycle.get('snapshot_id') or 'missing'}",
        ])
    freshness = _oof_freshness_evidence(result)
    if freshness.get("expected_max_date") or freshness.get("effective_max_date"):
        parts.extend([
            f"oof_base_max={freshness.get('base_max_date') or 'missing'}",
            f"effective_oof_max={freshness.get('effective_max_date') or 'missing'}",
            f"expected_oof_max={freshness.get('expected_max_date') or 'missing'}",
            f"coverage_mode={freshness.get('coverage_mode') or 'unknown'}",
        ])
    return " ".join(parts)


def _oof_freshness_evidence(result: dict[str, Any]) -> dict[str, Any]:
    prep_lifecycle = result.get("prep_lifecycle")
    prep_lifecycle = prep_lifecycle if isinstance(prep_lifecycle, dict) else {}
    receipt = result.get("receipt")
    receipt = receipt if isinstance(receipt, dict) else {}
    calendar = result.get("calendar")
    calendar = calendar if isinstance(calendar, dict) else receipt.get("calendar")
    calendar = calendar if isinstance(calendar, dict) else {}
    shadow = receipt.get("shadow_evaluation")
    shadow = shadow if isinstance(shadow, dict) else {}
    coverage = result.get("physical_prediction_coverage")
    coverage = coverage if isinstance(coverage, dict) else receipt.get("physical_prediction_coverage")
    coverage = coverage if isinstance(coverage, dict) else shadow.get("physical_prediction_coverage")
    coverage = coverage if isinstance(coverage, dict) else {}
    parent_coverage = calendar.get("parent_physical_coverage")
    parent_coverage = parent_coverage if isinstance(parent_coverage, dict) else {}
    expected_max = str(calendar.get("mature_max_date") or "")[:10]
    effective_max = str(coverage.get("max_date") or "")[:10]
    base_max = str(coverage.get("base_max_date") or parent_coverage.get("max_date") or "")[:10]
    coverage_mode = (
        "frozen_forward_shadow"
        if base_max and effective_max and effective_max > base_max
        else "base_materialized"
        if effective_max
        else "missing"
    )
    if not expected_max:
        status = "failed"
        reason = "expected_mature_max_missing"
    elif not effective_max:
        status = "failed"
        reason = "effective_oof_max_missing"
    elif effective_max < expected_max:
        status = "failed"
        reason = "effective_oof_max_behind_immutable_prep"
    else:
        status = "fresh"
        reason = "effective_oof_max_reached_immutable_prep"
    return {
        "schema_version": "active8-oof-freshness-v1",
        "status": status,
        "reason": reason,
        "business_date": str(prep_lifecycle.get("business_date") or "")[:10] or None,
        "source": calendar.get("calendar_source"),
        "prep_manifest_checksum": calendar.get("prep_manifest_checksum"),
        "expected_max_date": expected_max or None,
        "effective_max_date": effective_max or None,
        "base_max_date": base_max or None,
        "coverage_mode": coverage_mode,
        "cohort_id": result.get("cohort_id") or receipt.get("cohort_id"),
    }


def _extract_authorized_at(
    result: dict[str, Any],
    dispatch: dict[str, Any] | None = None,
) -> str | None:
    """Extract ISO-8601 authorized_at from lifecycle result, heartbeat, full_fit_dispatch, or dispatch.json."""
    full_fit = result.get("full_fit_dispatch")
    full_fit = full_fit if isinstance(full_fit, dict) else {}
    heartbeat = result.get("external_heartbeat")
    heartbeat = heartbeat if isinstance(heartbeat, dict) else {}
    ff_heartbeat = full_fit.get("external_heartbeat")
    ff_heartbeat = ff_heartbeat if isinstance(ff_heartbeat, dict) else {}
    dispatch_doc = dispatch if isinstance(dispatch, dict) else {}
    for candidate in (
        result.get("authorized_at"),
        heartbeat.get("authorized_at"),
        full_fit.get("authorized_at"),
        ff_heartbeat.get("authorized_at"),
        dispatch_doc.get("authorized_at"),
    ):
        text = str(candidate or "").strip()
        if text:
            return text
    return None


def _resolve_callback_producer_metadata_sync(
    *,
    cadence: str,
    result: dict[str, Any],
    expected_cohort_id: str | None,
    env_oof_producer: str | None,
    env_full_fit_producer: str | None,
) -> tuple[str | None, str | None, str | None]:
    """Resolve top-level (oof_producer, full_fit_producer, authorized_at) for callback metadata.

    Truth priority:
    1. Persisted GCS ``dispatch.json`` for the resolved cohort (single source of truth).
    2. Lifecycle ``result`` top-level / ``cross_env_guard`` / ``full_fit_dispatch`` fields.
    3. Validated job env (``OOF_MATERIALIZE_OOF_PRODUCER`` / ``OOF_MATERIALIZE_FULL_FIT_PRODUCER``),
       preserving producers on prep-pending callbacks before ``dispatch.json`` exists.

    For ``cadence == "monthly"`` or whenever any producer signal is present, both
    ``oof_producer`` and ``full_fit_producer`` are emitted (defaulting any unset side to ``"modal"``).
    Non-monthly Modal defaults remain untouched.
    """
    from services.external_producer import (
        inspect_external_heartbeat,
        load_cohort_dispatch,
        read_dispatch_producers,
        validate_producer_mode,
    )

    def _safe_producer(raw: Any) -> str | None:
        if raw is None or not str(raw).strip():
            return None
        try:
            return validate_producer_mode(raw)
        except ValueError:
            return None

    full_fit = result.get("full_fit_dispatch")
    full_fit = full_fit if isinstance(full_fit, dict) else {}
    cross_env_guard = result.get("cross_env_guard")
    cross_env_guard = cross_env_guard if isinstance(cross_env_guard, dict) else {}
    receipt = result.get("receipt")
    receipt = receipt if isinstance(receipt, dict) else {}
    ff_dispatch_inner = full_fit.get("dispatch")
    ff_dispatch_inner = ff_dispatch_inner if isinstance(ff_dispatch_inner, dict) else {}
    ff_orch = ff_dispatch_inner.get("orchestrator_result")
    ff_orch = ff_orch if isinstance(ff_orch, dict) else {}

    result_oof = (
        _safe_producer(result.get("oof_producer"))
        or _safe_producer(cross_env_guard.get("oof_producer"))
    )
    result_ff = (
        _safe_producer(result.get("full_fit_producer"))
        or _safe_producer(cross_env_guard.get("full_fit_producer"))
        or _safe_producer(full_fit.get("producer"))
        or _safe_producer(ff_orch.get("producer"))
    )
    env_oof = _safe_producer(env_oof_producer)
    env_ff = _safe_producer(env_full_fit_producer)

    has_producer_signal = (
        cadence == "monthly"
        or result_oof is not None
        or result_ff is not None
        or env_oof is not None
        or env_ff is not None
    )
    cohort_id = (
        str(result.get("cohort_id") or receipt.get("cohort_id") or expected_cohort_id or "").strip()
        or None
    )

    dispatch_doc: dict[str, Any] | None = None
    dispatch_oof: str | None = None
    dispatch_ff: str | None = None
    bucket: Any = None
    if has_producer_signal and cohort_id:
        try:
            from services.walk_forward_retrain import _get_bucket

            bucket = _get_bucket()
            if bucket is not None:
                dispatch_doc = load_cohort_dispatch(bucket, cohort_id)
                dispatch_oof, dispatch_ff = read_dispatch_producers(dispatch_doc)
        except Exception as exc:  # noqa: BLE001 - callback must close ticket even if GCS dispatch lookup fails.
            logger.warning(
                "[OofMaterializeJob] Unable to read dispatch.json producers for cohort=%s: %s",
                cohort_id,
                exc,
            )

    resolved_oof = dispatch_oof or result_oof or env_oof
    resolved_ff = dispatch_ff or result_ff or env_ff
    if has_producer_signal:
        resolved_oof = resolved_oof or "modal"
        resolved_ff = resolved_ff or "modal"

    authorized_at = _extract_authorized_at(result, dispatch_doc)
    if (
        authorized_at is None
        and bucket is not None
        and cohort_id
        and (resolved_oof == "colab" or resolved_ff == "colab")
    ):
        try:
            heartbeat = inspect_external_heartbeat(bucket, cohort_id)
            hb_auth = str(heartbeat.get("authorized_at") or "").strip()
            if hb_auth:
                authorized_at = hb_auth
        except Exception as exc:  # noqa: BLE001 - heartbeat lookup is best-effort for callback metadata.
            logger.warning(
                "[OofMaterializeJob] Unable to read external_heartbeat.json for cohort=%s: %s",
                cohort_id,
                exc,
            )

    return resolved_oof, resolved_ff, authorized_at


async def _run() -> int:
    mode = os.environ.get("OOF_MATERIALIZE_MODE", "oof_lifecycle").strip().lower()
    cadence = os.environ.get("OOF_MATERIALIZE_CADENCE", "daily").strip().lower()
    start_date = os.environ.get("OOF_MATERIALIZE_START_DATE", "").strip() or None
    end_date = os.environ.get("OOF_MATERIALIZE_END_DATE", "").strip() or None
    promote = _truthy(os.environ.get("OOF_MATERIALIZE_PROMOTE", "1"))
    dispatch_full_fit = _truthy(os.environ.get("OOF_MATERIALIZE_DISPATCH_FULL_FIT", "0"))
    expected_cohort_id = (
        os.environ.get("OOF_MATERIALIZE_EXPECTED_COHORT_ID", "").strip() or None
    )
    continuation_attempt = _bounded_int(
        "OOF_MATERIALIZE_CONTINUATION_ATTEMPT", 0, 0, OOF_CONTINUATION_MAX_ATTEMPTS
    )
    continuation_only = _truthy(
        os.environ.get("OOF_MATERIALIZE_CONTINUATION_ONLY", "0")
    )
    from services.external_producer import validate_producer_mode
    oof_producer_raw = os.environ.get("OOF_MATERIALIZE_OOF_PRODUCER", "").strip() or None
    full_fit_producer_raw = os.environ.get("OOF_MATERIALIZE_FULL_FIT_PRODUCER", "").strip() or None
    forward_extension_manifest_path = (
        os.environ.get("OOF_MATERIALIZE_FORWARD_EXTENSION_MANIFEST_PATH", "").strip()
        or None
    )
    callback_task = os.environ.get(
        "OOF_MATERIALIZE_CALLBACK_TASK",
        f"active8-oof-{cadence}",
    ).strip()
    execution_id = os.environ.get(
        "CLOUD_RUN_EXECUTION",
        f"active8-oof-materialize-{int(time.time())}-{uuid.uuid4().hex[:8]}",
    )
    run_id = os.environ.get("OOF_MATERIALIZE_RUN_ID", "").strip() or execution_id
    scheduler_ticket_id = os.environ.get(
        "OOF_MATERIALIZE_SCHEDULER_TICKET_ID", ""
    ).strip()
    scheduler_run_id = os.environ.get(
        "OOF_MATERIALIZE_SCHEDULER_RUN_ID", ""
    ).strip()
    started = time.time()
    callback_status = "error"
    error: str | None = None
    result: dict[str, Any] = {}
    freshness: dict[str, Any] | None = None
    oof_producer: str | None = None
    full_fit_producer: str | None = None

    try:
        if bool(scheduler_ticket_id) != bool(scheduler_run_id):
            raise RuntimeError("OOF scheduler ticket identity is incomplete")
        if mode == "allocator_snapshot":
            if not start_date or not end_date:
                raise RuntimeError("allocator snapshot mode requires start and end dates")
            result = await _execute_allocator_snapshot(
                start_date=start_date,
                end_date=end_date,
                lineage_cohort_id=run_id,
            )
            status = str(result.get("status") or "").lower()
            if (
                status == "ok"
                and int(result.get("snapshots_built") or 0) > 0
                and int(result.get("written") or 0) > 0
            ):
                callback_status = "success"
            else:
                raise RuntimeError(
                    "allocator snapshot incomplete "
                    f"status={status or 'unknown'} built={result.get('snapshots_built')} "
                    f"written={result.get('written')} "
                    f"skip_reasons={result.get('skip_reasons') or {}}"
                )
        elif mode == "opb_arm_replay":
            # Research evidence only: no scheduler ticket, no callback; the run receipt
            # in l4_opb_arm_replay_runs_v1 is what the Worker reads on its next tick.
            from services.l4_opb_replay_dispatch import JOB_DATE_ENV, independent_replay
            replay_date = os.environ.get(JOB_DATE_ENV, "").strip()
            if not replay_date:
                raise RuntimeError(f"opb_arm_replay mode requires {JOB_DATE_ENV}")
            result = await asyncio.to_thread(independent_replay, replay_date, execution_id=execution_id)
            if result.get("status") == "failed":
                raise RuntimeError(f"opb_arm_replay_failed:{result.get('failed_dates') or result.get('reason')}")
            callback_status = "success"
        elif mode == "semantic_reconcile_only":
            if promote or dispatch_full_fit or continuation_only:
                raise RuntimeError(
                    "semantic_reconcile_only forbids promote, dispatch, and continuation"
                )
            result = await _execute_semantic_reconciliation(
                expected_cohort_id=expected_cohort_id,
                knowledge_cutoff_date=end_date,
                cadence=cadence,
            )
            if (
                result.get("status") != "semantic_reconciled"
                or result.get("training_dispatched") is not False
                or result.get("promotion_attempted") is not False
                or result.get("serving_pointer_changed") is not False
            ):
                raise RuntimeError("semantic reconciliation postcondition failed")
            callback_status = "success"
        elif mode == "forward_extension_resume":
            if cadence != "daily":
                raise RuntimeError("forward_extension_resume requires daily cadence")
            if promote or dispatch_full_fit or continuation_only:
                raise RuntimeError(
                    "forward_extension_resume forbids promotion, training, and continuation"
                )
            result = await _execute_forward_extension_resume(
                expected_cohort_id=expected_cohort_id,
                knowledge_cutoff_date=end_date,
                forward_extension_manifest_path=forward_extension_manifest_path,
            )
            if (
                result.get("status") != "shadow_evaluated"
                or result.get("durable_shadow_base_materialization") is not True
                or result.get("training_dispatched") is not False
                or result.get("promotion_attempted") is not False
                or result.get("serving_pointer_changed") is not False
                or result.get("promoted") is not False
            ):
                raise RuntimeError("forward extension resume postcondition failed")
            freshness = _oof_freshness_evidence(result)
            if freshness["status"] != "fresh":
                raise RuntimeError(
                    "oof_freshness_closure_failed:"
                    f"{freshness['reason']}:expected={freshness['expected_max_date']}:"
                    f"effective={freshness['effective_max_date']}"
                )
            callback_status = "success"
        else:
            if mode != "oof_lifecycle":
                raise RuntimeError(f"invalid OOF materialize mode: {mode}")
            if cadence not in {"daily", "weekly", "monthly"}:
                raise RuntimeError(f"invalid OOF materialize cadence: {cadence}")
            from services.r33_roster_selection import verify_expected_r33_env
            verify_expected_r33_env()
            oof_producer = (
                validate_producer_mode(oof_producer_raw, field_name="OOF_MATERIALIZE_OOF_PRODUCER")
                if oof_producer_raw is not None
                else None
            )
            full_fit_producer = (
                validate_producer_mode(full_fit_producer_raw, field_name="OOF_MATERIALIZE_FULL_FIT_PRODUCER")
                if full_fit_producer_raw is not None
                else None
            )
            exec_kwargs: dict[str, Any] = dict(
                cadence=cadence,
                end_date=end_date,
                promote=promote,
                dispatch_full_fit=dispatch_full_fit,
                expected_cohort_id=expected_cohort_id,
                continuation_attempt=continuation_attempt,
                continuation_only=continuation_only,
            )
            if oof_producer is not None:
                exec_kwargs["oof_producer"] = oof_producer
            if full_fit_producer is not None:
                exec_kwargs["full_fit_producer"] = full_fit_producer
            result = await _execute_lifecycle(**exec_kwargs)
            status = str(result.get("status") or "").lower()
            continuation_max_attempts = continuation_limit(result)
            if result.get('materialization_owner') == 'r33_monthly_candidate' and status == 'failed':
                # Candidate-only: a failed R33 step is terminal with its own code, ahead of the FU2 guard.
                raise RuntimeError(f"r33_monthly_candidate_failed:{result.get('reason') or 'no_reason'}")
            if status == "failed" or (result.get("dependency_retry_required")
                                      and status not in WORKER_CONTINUED_LIFECYCLE_STATUSES):
                # FU2: "triggered" is only a retry when the Worker continues this lifecycle
                # status. Otherwise it left the ticket open and exited 0; the daily dispatch
                # guard then read the failed day as succeeded and every watchdog tick redispatched.
                reason = (_dependency_retry_reason(result) if result.get("dependency_retry_required")
                          else result.get("reason") or "no_reason")
                if status == "blocked":
                    raise RuntimeError(f"oof_daily_blocked:{result.get('reason')}:awaiting=paper_plan_activation")
                raise RuntimeError(f"oof_lifecycle_{status or 'unknown'}_not_continuable:{reason}"
                                   if status != "failed" else f"oof_lifecycle_failed:{reason}")
            if result.get("dependency_retry_required"):
                if continuation_attempt >= continuation_max_attempts:
                    reason = _dependency_retry_reason(result)
                    raise RuntimeError(
                        "oof_dependency_continuation_exhausted:"
                        f"{reason}:attempt={continuation_attempt}"
                    )
                callback_status = "triggered"
            elif status=='native_l4_daily_accounted' and cadence=='daily':
                if not result.get('native_l4_daily_closure') or result.get('nav_retry_required'):
                    raise RuntimeError('l4_daily_closure_incomplete')
                callback_status='success'
            elif status == 'blocked':
                # Missing morning-owned plan cannot be repaired by this job.
                raise RuntimeError(f"oof_daily_blocked:{result.get('reason')}:awaiting=paper_plan_activation")
            elif result.get('materialization_owner') == 'r33_monthly_candidate' and status == 'materialized':
                # Candidate-only: success needs the sealed bundle and fresh OOF.
                bundle = result.get('r33_candidate_bundle') or {}
                if bundle.get('status') != 'sealed' or not bundle.get('checksum'):
                    raise RuntimeError(f"r33_monthly_candidate_failed:{result.get('reason') or 'bundle_not_sealed'}")
                freshness = _oof_freshness_evidence(result)
                if freshness["status"] != "fresh":
                    raise RuntimeError(f"oof_freshness_closure_failed:{freshness['reason']}")
                callback_status = 'success'
            elif cadence == 'monthly' and status == 'materialized' and result.get('materialization_owner') == 'native_l3_new_l4':
                closure = result.get('monthly_training_closure') or {}
                if (closure.get('schema_version') != 'l4-monthly-training-closure-v1'
                        or closure.get('status') != 'complete' or not closure.get('receipt_checksum')
                        or closure.get('as_of') != end_date or closure.get('daily_freshness_credit') is not False):
                    raise RuntimeError('monthly_training_closure_incomplete')
                callback_status = 'success'
            elif status in {"materialized", "shadow_evaluated", "idempotent_complete"}:
                freshness = _oof_freshness_evidence(result)
                if freshness["status"] != "fresh":
                    raise RuntimeError(
                        "oof_freshness_closure_failed:"
                        f"{freshness['reason']}:expected={freshness['expected_max_date']}:"
                        f"effective={freshness['effective_max_date']}"
                    )
                callback_status = "success"
            elif status in {"pending", "spawned"} and cadence in {"daily", "weekly", "monthly"}:
                if continuation_attempt >= continuation_max_attempts:
                    raise RuntimeError(
                        "oof_cohort_continuation_exhausted:"
                        f"status={status}:attempt={continuation_attempt}"
                    )
                callback_status = "triggered"
            elif status in {"skipped", "pending", "spawned"}:
                callback_status = "skipped"
            else:
                raise RuntimeError(
                    f"unexpected OOF materialization status: {status or 'unknown'}:"
                    f"{result.get('reason') or 'no_reason'}"
                )
    except Exception as exc:  # noqa: BLE001 - callback must close every terminal job state.
        logger.exception("[OofMaterializeJob] Failed")
        error = f"{type(exc).__name__}: {exc}"

    summary = _summary(run_id, result, mode=mode)
    if error:
        summary = f"{summary} error={error[:180]}"
    payload: dict[str, Any] = {
        "task": callback_task,
        "status": callback_status,
        "summary": summary,
        "duration_ms": int((time.time() - started) * 1000),
        "run_id": run_id,
        "attempt_id": execution_id,
    }
    if mode in {"oof_lifecycle", "forward_extension_resume"}:
        freshness = freshness or _oof_freshness_evidence(result)
        payload["metadata"] = {
            "oof_freshness": freshness,
            "cadence": cadence,
            "lifecycle_status": str(result.get("status") or "").lower(),
            "cohort_id": result.get("cohort_id"),
            "mode": mode,
            "continuation_attempt": continuation_attempt,
            "continuation_max_attempts": continuation_limit(result),
            "continuation_only": continuation_only,
            "prep_lifecycle": result.get("prep_lifecycle") if isinstance(result.get("prep_lifecycle"), dict) else {},
        }
        if cadence == 'monthly' and result.get('monthly_training_closure'):
            payload['metadata']['monthly_training_closure'] = result['monthly_training_closure']
        if result.get('native_l4_daily_closure'):
            payload['metadata']['native_l4_daily_closure']=result['native_l4_daily_closure']
            payload['metadata'].pop('oof_freshness',None)
        if isinstance(result.get('forward_learning_data'), dict):
            from services.l4_forward_refresh import callback_summary
            payload['metadata']['forward_learning_data'] = callback_summary(result['forward_learning_data'])
        if isinstance(result.get("paired_nav_maturity"), dict):
            payload["metadata"]["paired_nav_maturity"] = _nav_callback_summary(result["paired_nav_maturity"])
            payload["metadata"]["nav_retry_required"] = bool(result.get("nav_retry_required"))
            payload["metadata"]["oof_lifecycle_status"] = result.get("oof_lifecycle_status", result.get("status"))
        if isinstance(result.get('strategy_comparison_nav'), dict):
            payload['metadata']['strategy_comparison_nav'] = _nav_callback_summary(result['strategy_comparison_nav'])
        if isinstance(result.get('strategy_nav_read_model'), dict):
            payload['metadata']['strategy_nav_read_model'] = result['strategy_nav_read_model']
        if result.get("dependency_retry_required"):
            payload["metadata"]["dependency_retry_reason"] = _dependency_retry_reason(result)
        if (
            result.get("external_runner_stale") is True
            or (result.get("full_fit_dispatch") or {}).get("external_runner_stale") is True
        ):
            payload["metadata"]["external_runner_stale"] = True
        incumbent_health = result.get("incumbent_health")
        if isinstance(incumbent_health, dict) and incumbent_health:
            ih_meta: dict[str, Any] = {
                "status": incumbent_health.get("status"),
                "incumbent_healthy": incumbent_health.get("incumbent_healthy"),
                "reason": incumbent_health.get("reason"),
                "path": incumbent_health.get("path"),
                "alert_triggered": bool(incumbent_health.get("alert_triggered")),
                "alert_sent": bool(incumbent_health.get("alert_sent")),
                "report_only": True,
            }
            if incumbent_health.get("elapsed_seconds") is not None:
                ih_meta["elapsed_seconds"] = incumbent_health.get("elapsed_seconds")
            comp_failures = incumbent_health.get("completeness_failures")
            if isinstance(comp_failures, list) and comp_failures:
                ih_meta["completeness_failures"] = comp_failures
            payload["metadata"]["incumbent_health"] = ih_meta
        if isinstance(result.get("missing_declared_dates"), dict) and result["missing_declared_dates"]:
            payload["metadata"]["missing_declared_dates"] = result["missing_declared_dates"]
        if isinstance(result.get("empty_declared_folds"), list) and result["empty_declared_folds"]:
            payload["metadata"]["empty_declared_folds"] = result["empty_declared_folds"]
        resolved_oof_producer, resolved_full_fit_producer, authorized_at = await asyncio.to_thread(
            _resolve_callback_producer_metadata_sync,
            cadence=cadence,
            result=result,
            expected_cohort_id=expected_cohort_id,
            env_oof_producer=oof_producer if oof_producer is not None else oof_producer_raw,
            env_full_fit_producer=full_fit_producer if full_fit_producer is not None else full_fit_producer_raw,
        )
        if authorized_at:
            payload["metadata"]["authorized_at"] = authorized_at
        if resolved_oof_producer:
            payload["metadata"]["oof_producer"] = resolved_oof_producer
        if resolved_full_fit_producer:
            payload["metadata"]["full_fit_producer"] = resolved_full_fit_producer
        calendar = result.get("calendar")
        calendar = calendar if isinstance(calendar, dict) else {}
        payload["run_date"] = end_date or str(calendar.get("cutoff") or "")[:10]
    elif mode == "semantic_reconcile_only":
        payload["metadata"] = {
            "mode": mode,
            "cohort_id": result.get("cohort_id"),
            "training_dispatched": False,
            "promotion_attempted": False,
            "serving_pointer_changed": False,
            "semantic_reconciliation": result.get("semantic_reconciliation") or {},
        }
    if end_date:
        payload["run_date"] = end_date
    if scheduler_ticket_id and scheduler_run_id:
        payload["scheduler_ticket_id"] = scheduler_ticket_id
        payload["scheduler_run_id"] = scheduler_run_id
    if error:
        payload["error"] = error
    if mode != "opb_arm_replay":
        await _callback_worker(payload)
    logger.info("[OofMaterializeJob] Finished %s", summary)
    return 0 if callback_status in {"success", "skipped", "triggered"} else 1


def main() -> None:
    from pg_mirror import connect as _pg_connect
    from pg_mirror.hook import install as install_pg_mirror_hook
    from services.pg_d1_adapter import controller_db_routing_scope, register_default_pg_connect_fn

    install_pg_mirror_hook(source="controller:active8-oof-materialize")
    register_default_pg_connect_fn(_pg_connect.connect)
    with controller_db_routing_scope("job:active8-oof-materialize"):
        raise SystemExit(asyncio.run(_run()))


if __name__ == "__main__":
    main()
