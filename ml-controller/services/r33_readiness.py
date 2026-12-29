"""R33 monthly readiness preflight.

Read-only: GCS reads and D1 SELECTs only. It dispatches no Modal, Cloud Run or
prep work and writes no GCS/D1/KV object. Every check reuses the owner the
monthly lifecycle itself calls, in its dry-run/read form, so the verdict is the
lifecycle's own admission, not a parallel re-implementation.
"""
from __future__ import annotations

import ast
import inspect
import os
import statistics
from typing import Any, Callable

SCHEMA_VERSION = "r33-readiness-v1"

# Card #955 Batch 955-b2: Additive PG-native SQL constant (Phase 1 — not wired at runtime).
PLANNED_PREDICTION_DATES_PG_SQL = (
    "SELECT substr(date, 1, 10) AS trading_date, SUM(n)::bigint AS price_rows FROM ("
    "SELECT date, COUNT(*)::bigint AS n FROM market.stock_prices "
    "WHERE date >= left(sv_compat.sqlite_datetime($1, '-400 days'), 10) "
    "AND date < left(sv_compat.sqlite_datetime($2, '+1 day'), 10) GROUP BY date) AS sub "
    "WHERE substr(date, 1, 10) BETWEEN left(sv_compat.sqlite_datetime($3, '-400 days'), 10) "
    "AND sv_compat.sqlite_date($4) "
    "GROUP BY substr(date, 1, 10) ORDER BY trading_date ASC"
)


def _check(name: str, status: str, **evidence: Any) -> dict[str, Any]:
    return {"name": name, "status": status, **evidence}


def check_profile_roster() -> dict[str, Any]:
    from routers.walk_forward import (
        R33_OOF_TEST_SESSIONS,
        _oof_test_sessions,
        _oof_training_min_folds,
        _r33_active_training_model_set,
        _r33_disabled_families,
    )
    from services.active8_release_model_profiles import model_profiles
    from services.alpha_model_roster import R33_MODELS, model_order
    from services.formal_feature_contract import PROFILES131, R33_PROFILE

    order = list(model_order(model_profiles(schema_version=R33_PROFILE), complete=True))
    disable_error: str | None = None
    try:
        disabled = list(_r33_disabled_families())
        active_training = list(_r33_active_training_model_set())
    except ValueError as exc:
        disabled = []
        active_training = []
        disable_error = str(exc)
    ok = (order == list(R33_MODELS) and len(order) == len(R33_MODELS) and R33_PROFILE in PROFILES131
          and _oof_test_sessions(R33_PROFILE) == R33_OOF_TEST_SESSIONS and disable_error is None)
    extra: dict[str, Any] = {
        "disabled_families": disabled,
        "active_training_models": active_training,
        "active_training_model_count": len(active_training),
    }
    if disable_error is not None:
        extra["reason"] = disable_error
        extra["disabled_families_raw"] = os.environ.get("R33_FAMILY_DISABLED", "")
    return _check("profile_roster", "pass" if ok else "fail", profile=R33_PROFILE, models=order,
                  model_count=len(order), test_sessions=_oof_test_sessions(R33_PROFILE),
                  min_folds=_oof_training_min_folds(R33_PROFILE), **extra)


def check_sequence_selection(
    plan: dict | None,
    pending: Exception | None,
    *,
    trading_config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    from services.active8_prep_lifecycle import _r33_required_price_sessions

    required = _r33_required_price_sessions(trading_config=trading_config)
    if plan is None:
        reason = getattr(pending, "reason", str(pending))
        evidence = getattr(pending, "evidence", {})
        if reason == "r33_sequence_history_insufficient":
            return _check("sequence_selection", "fail", reason=reason, required_price_sessions=required,
                          receipt=evidence)
        return _check("sequence_selection", "blocked", reason=f"upstream:{reason}",
                      required_price_sessions=required, evidence=evidence)
    receipt = plan.get("r33_sequence_selection") or {}
    selected = receipt.get("selected_sequence_gcs_prefix")
    chosen = [c for c in receipt.get("candidates") or [] if c.get("sequence_gcs_prefix") == selected]
    sessions = (chosen[0].get("price_sessions") or 0) if len(chosen) == 1 else 0
    ok = bool(selected) and receipt.get("required_price_sessions") == required and sessions >= required
    return _check("sequence_selection", "pass" if ok else "fail", required_price_sessions=required,
                  selected_sequence_gcs_prefix=selected, selected_price_sessions=sessions,
                  selected_capture_id=receipt.get("selected_capture_id"), receipt=receipt)


def check_prep_reuse(
    bucket,
    plan: dict | None,
    *,
    trading_config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if plan is None:
        return _check("prep_plan", "blocked", reason="prep_plan_unavailable")
    from routers.retrain_trigger import _verified_prep_only_receipt
    from routers.walk_forward import _latest_canonical_prep_prefix
    from services.formal_feature_contract import R33_PROFILE, semantic_for_profile
    from services.training_policy import (
        R33_PREP_SUFFIX,
        load_trading_config_for_lookback,
        resolve_training_lookback,
    )

    semantic = semantic_for_profile(R33_PROFILE)
    cfg = load_trading_config_for_lookback() if trading_config is None else trading_config
    expected_lookback = resolve_training_lookback(cfg, R33_PROFILE).sessions
    try:
        sealed = _verified_prep_only_receipt(
            bucket,
            plan["source_gcs_prefix"],
            plan["business_date"],
            expected_feature_semantic=semantic,
            expected_price_lookback_sessions=expected_lookback,
        )
    except Exception as exc:  # noqa: BLE001 - an invalid seal is rejected by the real prep too.
        return _check("prep_plan", "fail", reason=f"source_prep_receipt_invalid:{exc}",
                      source_gcs_prefix=plan["source_gcs_prefix"])
    latest_adjusted = _latest_canonical_prep_prefix(bucket, expanded_history=True, expected_feature_semantic=semantic,
                                                    required_suffix=R33_PREP_SUFFIX)
    return _check("prep_plan", "pass", business_date=plan["business_date"],
                  source_gcs_prefix=plan["source_gcs_prefix"],
                  source_prep="reuse_sealed" if sealed else "build",
                  adjusted_gcs_prefix=plan["output_gcs_prefix"],
                  latest_r33_adjusted_prefix=latest_adjusted,
                  adjusted_prep="reuse_latest" if latest_adjusted == plan["output_gcs_prefix"] else "build",
                  sequence_gcs_prefix=plan["sequence_gcs_prefix"], snapshot_id=plan.get("snapshot_id"))


def check_capture_inventory(bucket, plan: dict | None, prep: dict) -> dict[str, Any]:
    if plan is None:
        return _check("capture_inventory", "blocked", reason="prep_plan_unavailable")
    from services.capture_inventory import inspect_capture_inventory

    try:
        inventory = inspect_capture_inventory(bucket, sequence_gcs_prefix=plan["sequence_gcs_prefix"],
                                              run_date=plan["business_date"], inference_only=False,
                                              per_field_auxiliary=True, require_aligned_history=True)
    except Exception as exc:  # noqa: BLE001 - the real prep rejects an unreadable inventory.
        inventory = {"status": "unreadable", "issues": [{"code": "prep_source_inventory_unreadable",
                                                          "detail": str(exc)[:500]}]}
    if inventory.get("status") == "inventory_ready":
        status = "pass"
    else:
        # A sealed source prep is reused before the inventory gate runs (retrain_trigger).
        status = "warn" if prep.get("source_prep") == "reuse_sealed" else "fail"
    return _check("capture_inventory", status, guards=["per_field_auxiliary", "require_aligned_history"],
                  inventory=inventory)


def _planned_prediction_dates(cutoff: str, query_fn: Callable, sessions_needed: int) -> list[str]:
    """Mature market sessions the next R33 cohort predicts (D1 SELECT only)."""
    from services.active8_oof_release_validation import LABEL_HORIZON_SESSIONS

    # Seekable raw range (superset), index-ordered GROUP BY date, substr() as the exact filter;
    # substr(date) alone walked all of stock_prices. All four anonymous binds are the cutoff.
    rows = query_fn(
        "SELECT substr(date, 1, 10) trading_date, SUM(n) price_rows FROM ("
        "SELECT date, COUNT(*) n FROM stock_prices "
        "WHERE date >= date(?, '-400 days') AND date < date(?, '+1 day') GROUP BY date) "
        "WHERE substr(date, 1, 10) BETWEEN date(?, '-400 days') AND date(?) "
        "GROUP BY substr(date, 1, 10) ORDER BY trading_date", [cutoff] * 4)
    counts = [int(r.get("price_rows") or 0) for r in rows or []]
    if not counts:
        return []
    threshold = max(100, int(statistics.median(counts) * 0.20))
    sessions = [str(r["trading_date"])[:10] for r in rows if int(r.get("price_rows") or 0) >= threshold]
    mature = sessions[:-LABEL_HORIZON_SESSIONS] if len(sessions) > LABEL_HORIZON_SESSIONS else []
    return mature[-sessions_needed:]


def check_l2_pool(cutoff: str, market_query: Callable, ops_query: Callable, roster: dict) -> dict[str, Any]:
    from services.r33_calibration_job import POOL_SOURCE, load_l2_pool

    needed = int(roster["test_sessions"]) * int(roster["min_folds"])
    dates = _planned_prediction_dates(cutoff, market_query, needed)
    if len(dates) < needed:
        return _check("l2_pool", "fail", reason="market_session_calendar_short", source=POOL_SOURCE,
                      planned_prediction_sessions=len(dates), required_sessions=needed)
    pool, receipt = load_l2_pool(ops_query, start=dates[0], end=dates[-1])
    missing = [d for d in dates if d not in pool]
    # A day without a pool silently leaves calibration (pool_score_table semi-join).
    status = "pass" if not missing else ("fail" if len(missing) == len(dates) else "warn")
    return _check("l2_pool", status, source=POOL_SOURCE, calendar_source="d1_market_stock_prices_planned",
                  planned_start=dates[0], planned_end=dates[-1], required_sessions=needed,
                  covered_sessions=needed - len(missing), missing_dates=missing,
                  receipt={k: receipt[k] for k in ("days", "rows", "decisions", "multi_run_days", "membership_sha256")})


def check_tabpack_closure_skipped() -> dict[str, Any]:
    """The R33 manifest branch returns before native L4/TabPack refresh, P3 and monthly closure."""
    from routers import walk_forward
    from services import r33_monthly_lifecycle

    source = inspect.getsource(walk_forward.run_walk_forward_oof_lifecycle)
    r33 = source.find("return await run_r33_monthly_lifecycle(")
    later = {name: source.find(name) for name in ("materialize_native_base(", "refresh_family(",
                                                  "materialize_walk_forward_oof(")}
    tree = ast.parse(inspect.getsource(r33_monthly_lifecycle))
    if tree.body and isinstance(tree.body[0], ast.Expr) and isinstance(getattr(tree.body[0], "value", None), ast.Constant):
        tree.body = tree.body[1:]  # the docstring names what the owner must not do
    tokens = " ".join(
        str(getattr(node, "id", None) or getattr(node, "attr", None) or getattr(node, "name", None)
            or (node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else ""))
        for node in ast.walk(tree)).lower()
    leaks = [name for name in ("tabpack", "materialize_native_base", "refresh_family", "monthly_training_closure",
                               "active8_ensemble_pointer", "model_champion_pointers") if name in tokens]
    ok = r33 >= 0 and all(pos > r33 for pos in later.values()) and not leaks
    return _check("tabpack_closure_skipped", "pass" if ok else "fail",
                  r33_branch_offset=r33, later_owner_offsets=later, r33_owner_forbidden_references=leaks)


def check_challenger_slots(roster: dict) -> dict[str, Any]:
    from routers.walk_forward import _r33_challenger_models, _r33_challengers_disabled

    override = _r33_challenger_models()
    overlap = sorted(set(override) & set(roster["models"]))
    disabled = _r33_challengers_disabled()
    return _check("challenger_slots", "fail" if overlap else "pass",
                  resolution="disabled" if disabled else "controller_override" if override else "modal_lifecycle_slots",
                  override_env="R33_OOF_CHALLENGER_MODELS", override=override, overlap_with_release=overlap,
                  disabled_env="R33_OOF_CHALLENGERS_DISABLED", disabled=disabled,
                  note=("Unset override: the Modal orchestrator resolves app.challenger_models.LIFECYCLE_SLOTS "
                        "(PR #71) and app.market_conditioner.LIFECYCLE_SLOTS (W4(a)); R33_OOF_CHALLENGERS_DISABLED=1 "
                        "runs none. Unknown override names are "
                        "reported as unsupported challenger metrics and never block the release folds."))


def check_pit_certification(bucket, plan: dict | None) -> dict[str, Any]:
    """The lifecycle's pit_vintage gate on the selected capture's receipt (C28-02)."""
    if plan is None:
        return _check("pit_certification", "blocked", reason="prep_plan_unavailable")
    from services.pit_certification import verify_bound_receipt

    try:
        # The new prep does not exist yet here; the lifecycle also binds it before dispatch.
        verified = verify_bound_receipt(bucket, sequence_gcs_prefix=plan["sequence_gcs_prefix"])
    except Exception as exc:  # noqa: BLE001 - a read-only probe reports any error; the lifecycle retries GCS errors.
        return _check("pit_certification", "fail", reason=f"pit_certification_unreadable:{exc}"[:500])
    verified.pop("attached", None)
    return _check("pit_certification", "pass" if verified["certified"] else "fail",
                  prep_binding="checked_by_lifecycle_before_dispatch", **verified)


def check_incumbent_training_coverage(learning_query: Callable, roster: dict[str, Any]) -> dict[str, Any]:
    """Pre-training check (Card #968 Part A #5/#6):
    1. Every member of the currently serving roster must be in this month's planned training set
       (otherwise monthly non-regression comparison fails with `serving_member_untrained`).
    2. R33_SELECTION_EXCLUDED must satisfy all 4 invariants (in the 30 candidates, serving-only,
       actually trained / not simultaneously disabled, and non-empty remaining candidates).
    """
    from services.r33_roster_selection import (
        SELECTION_EXCLUDED_ENV,
        planned_r33_training_models,
        serving_snapshot,
        validate_selection_excluded,
    )

    if roster.get("status") != "pass":
        return _check(
            "incumbent_training_coverage",
            "blocked",
            reason="profile_roster_failed",
            missing_serving_models=[],
        )

    planned = list(planned_r33_training_models(active_families=roster["active_training_models"]))
    planned_set = set(planned)
    try:
        serving = serving_snapshot(learning_query)
    except Exception as exc:  # noqa: BLE001 - fail-closed read-only preflight
        return _check(
            "incumbent_training_coverage",
            "fail",
            reason=f"serving_snapshot_unreadable:{exc}"[:500],
            planned_training_models=planned,
            missing_serving_models=[],
        )

    serving_models: list[str] | None
    if serving is None:
        serving_models = None
    else:
        raw_order = serving.get("model_order")
        if not isinstance(raw_order, list) or not raw_order or not all(isinstance(m, str) and m.strip() for m in raw_order):
            return _check(
                "incumbent_training_coverage",
                "fail",
                reason="serving_model_order_invalid",
                serving_at_readiness=serving,
                planned_training_models=planned,
                missing_serving_models=[],
            )
        serving_models = list(raw_order)

    missing_serving = [m for m in (serving_models or []) if m not in planned_set]

    excluded: list[str] = []
    excluded_error: str | None = None
    try:
        excluded = list(
            validate_selection_excluded(
                serving_models=serving_models,
                trained_models=planned,
                candidates=planned,
            )
        )
    except ValueError as exc:
        excluded_error = str(exc)

    reasons: list[str] = []
    if missing_serving:
        reasons.append("serving_member_not_in_training_plan:" + ",".join(missing_serving))
    if excluded_error is not None:
        reasons.append(excluded_error)

    extra: dict[str, Any] = {
        "serving_models": serving_models or [],
        "planned_training_models": planned,
        "planned_training_model_count": len(planned),
        "missing_serving_models": missing_serving,
        "selection_excluded": excluded,
        "selection_excluded_env": SELECTION_EXCLUDED_ENV,
    }
    if serving is None:
        extra["note"] = "no_published_serving_roster"
    if excluded_error is not None:
        extra["selection_excluded_error"] = excluded_error
        extra["selection_excluded_raw"] = os.environ.get(SELECTION_EXCLUDED_ENV, "")
    if reasons:
        extra["reason"] = ";".join(reasons)
        return _check("incumbent_training_coverage", "fail", **extra)
    return _check("incumbent_training_coverage", "pass", **extra)


async def run_r33_readiness(*, end_date: str | None, bucket, market_query: Callable | None = None,
                            ops_query: Callable | None = None,
                            learning_query: Callable | None = None,
                            trading_config: dict[str, Any] | None = None) -> dict[str, Any]:
    from datetime import datetime, timedelta, timezone

    from services.active8_prep_lifecycle import Active8PrepDependencyPending, ensure_active8_daily_prep
    from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
    from services.formal_feature_contract import R33_PROFILE
    from services.training_policy import load_trading_config_for_lookback

    cutoff = end_date or (datetime.now(timezone.utc) + timedelta(hours=8)).date().isoformat()
    market_query = market_query or client_proxy_for_domain(D1DataDomain.MARKET).query
    ops_query = ops_query or client_proxy_for_domain(D1DataDomain.OPS).query
    learning_query = learning_query or client_proxy_for_domain(D1DataDomain.LEARNING).query
    # Read trading:config once per readiness run so sequence selection, prep dry-run, and receipt check agree.
    cfg = load_trading_config_for_lookback() if trading_config is None else trading_config
    roster = check_profile_roster()
    plan, pending = None, None
    try:
        # dry_run=True: returns the plan before any prep dispatch or receipt write.
        plan = await ensure_active8_daily_prep(end_date=cutoff, dry_run=True, query_fn=market_query,
                                               model_profile_schema_version=R33_PROFILE,
                                               trading_config=cfg)
    except Active8PrepDependencyPending as exc:
        pending = exc
    prep = check_prep_reuse(bucket, plan, trading_config=cfg)
    checks = [
        roster,
        check_sequence_selection(plan, pending, trading_config=cfg),
        prep,
        check_capture_inventory(bucket, plan, prep),
        check_l2_pool(cutoff, market_query, ops_query, roster),
        check_tabpack_closure_skipped(),
        check_challenger_slots(roster),
        check_pit_certification(bucket, plan),
        check_incumbent_training_coverage(learning_query, roster),
    ]
    blocking = [c["name"] for c in checks if c["status"] in {"fail", "blocked"}]
    return {"schema_version": SCHEMA_VERSION, "profile": R33_PROFILE, "cutoff": cutoff,
            "verdict": "not_ready" if blocking else "ready", "blocking_checks": blocking,
            "warnings": [c["name"] for c in checks if c["status"] == "warn"],
            "prep_pending_reason": getattr(pending, "reason", None),
            "dispatched": False, "writes": [], "source_sha": os.environ.get("STOCKVISION_SOURCE_SHA", ""),
            "checks": checks}
