#!/usr/bin/env python3
"""Card #964 (W5 + CR r1 F6): Read-only pre-flight checklist CLI before Wei clicks '開始試單'.

Checks all 10 required items from SPEC W5 in one read-only pass (zero mutations,
zero order placements, zero secrets/account numbers/symbols/amounts in output):
  1. gateway_min_instances      — execution-gateway min-instances == 1 AND max-instances == 1
  2. three_switches             — LIVE_INTAKE_ENABLED, LIVE_TRIAL_ENABLED, FINLAB_LIVE_SUBMIT_ENABLED,
                                  AND EXECUTION_GATEWAY_LIVE_RELAY_ENABLED (all explicitly enabled)
  3. trial_authorization_fields — all 10 required fields valid (or Secret-mounted & verified via
                                  deployed controller status endpoint + confirmation_code)
  4. release_shas               — controller & gateway STOCKVISION_SOURCE_SHA match authorization SHAs
  5. trading_live_config        — valid live-config-v1, mode == 'paper', pause.enabled == False
  6. trading_fees               — trading:config fees.commission, fees.minCommission, executionQuoteMaxAgeMs
  7. execution_migrations       — execution D1 migrations 0005-0011 present (incl. 0010 index + 0011 lease)
  8. scheduler_states           — live-intake & live-intake-close Cloud Scheduler states
  9. latest_control_record      — live_submission_control_v1 chain valid + latest sequence/action/created_at
 10. broker_holdings_count      — Wei's broker holdings & open orders COUNT ONLY (0 symbols, 0 amounts, 0 accounts)

F6 Strict Deployed-Truth Rule:
- ``collect_live_readonly_snapshot`` NEVER falls back to local ``os.environ`` for deployed
  switches, release SHAs, or trial authorization content. Missing/unreadable deployed values
  ALWAYS fail closed.

Exit code: 0 iff all 10 checks PASS (`all_green == true`), 1 otherwise.

Usage:
  # Offline / snapshot mode (CI, M1-c dry-run, or pre-assembled read-only probe JSON):
  python3 tools/live/trial_preflight_check.py --snapshot-json /path/to/preflight_snapshot.json [--json]

  # Live read-only mode (requires gcloud + Cloudflare/gateway read credentials in env):
  python3 tools/live/trial_preflight_check.py --live [--expected-scheduler-state ENABLED|PAUSED] [--json]
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

if "live_db_reader" in sys.modules:
    live_db = sys.modules["live_db_reader"]
else:
    _db_spec = importlib.util.spec_from_file_location("live_db_reader", Path(__file__).with_name("live_db_reader.py"))
    live_db = importlib.util.module_from_spec(_db_spec)
    sys.modules[_db_spec.name] = live_db
    _db_spec.loader.exec_module(live_db)

try:
    from services.broker_execution_contract import extract_execution_quote_max_age_ms  # noqa: E402
    from services.execution_submission_control import GENESIS_SHA256, row_sha256  # noqa: E402
    from services.live_config import LiveConfigInvalid, buy_cash_required, validate_live_config  # noqa: E402
    from services.live_trial import (  # noqa: E402
        TrialAuthorizationError,
        check_trial_approved_at,
        check_trial_window,
        is_trial_scope,
        trial_authorization_confirmation_code,
        validate_trial_authorization,
    )
except (ModuleNotFoundError, ImportError):  # pragma: no cover - pre-PR-#913/#914 branch compatibility
    extract_execution_quote_max_age_ms = None  # type: ignore[assignment]
    GENESIS_SHA256 = "0" * 64
    row_sha256 = None  # type: ignore[assignment]
    LiveConfigInvalid = ValueError  # type: ignore[assignment,misc]
    buy_cash_required = None  # type: ignore[assignment]
    validate_live_config = None  # type: ignore[assignment]
    TrialAuthorizationError = ValueError  # type: ignore[assignment,misc]
    check_trial_approved_at = None  # type: ignore[assignment]
    check_trial_window = None  # type: ignore[assignment]
    is_trial_scope = None  # type: ignore[assignment]
    trial_authorization_confirmation_code = None  # type: ignore[assignment]
    validate_trial_authorization = None  # type: ignore[assignment]

EXECUTION_TABLES_SQL = "SELECT name FROM sqlite_master WHERE type='table'"
EXECUTION_INDEXES_SQL = "SELECT name FROM sqlite_master WHERE type='index'"
EXECUTION_CONTROL_CHAIN_SQL = (
    "SELECT sequence,action,request_id,actor,reason,approval_scope,approval_expires_at,"
    "gate_receipt_sha256,created_at,previous_sha256,row_sha256 "
    "FROM live_submission_control_v1 ORDER BY sequence"
)

REQUIRED_EXECUTION_TABLES = (
    "live_submission_control_v1",
    "live_account_observations_v1",
    "live_daily_snapshots_v1",
    "live_cash_flows_v1",
    "live_intake_orders_v1",
    "live_intake_alert_state_v1",
    "live_intake_lease_v1",
)

REQUIRED_EXECUTION_INDEXES = (
    "idx_broker_execution_intents_symbol_side",
)

REQUIRED_SCHEDULER_JOBS = ("live-intake", "live-intake-close")
TRUTHY = frozenset({"1", "true", "yes", "enabled", "on"})
_CONFIRMATION_CODE_RE = re.compile(r"^trial-confirm-[0-9a-f]{24}$")


def _is_truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in TRUTHY


def _check_item(item_id: str, label: str, ok: bool, detail: dict[str, Any], reason: str | None = None) -> dict[str, Any]:
    return {
        "id": item_id,
        "label": label,
        "status": "PASS" if ok else "FAIL",
        "ok": bool(ok),
        "reason": None if ok else (reason or "check_failed"),
        "detail": detail,
    }


def _validate_controller_trial_status(raw_status: Any) -> tuple[bool, dict[str, Any] | None, str | None]:
    """Validate Secret-mounted trial authorization via deployed controller status + confirmation_code."""
    if not isinstance(raw_status, Mapping):
        return False, None, "trial_authorization_missing"
    if raw_status.get("trial_enabled") is not True:
        return False, None, str(raw_status.get("reason") or "live_trial_disabled")
    if raw_status.get("valid") is not True:
        return False, None, str(raw_status.get("reason") or "trial_authorization_invalid")
    code = str(raw_status.get("confirmation_code") or "").strip()
    if not _CONFIRMATION_CODE_RE.fullmatch(code):
        return False, None, "trial_authorization_confirmation_code_missing"
    summary = raw_status.get("summary")
    if not isinstance(summary, Mapping):
        return False, None, "trial_authorization_summary_missing"
    start_date = str(summary.get("start_date") or "").strip()
    end_date = str(summary.get("end_date") or "").strip()
    max_single = summary.get("max_single_order_twd")
    max_cum = summary.get("max_cumulative_buy_twd")
    max_sym = summary.get("max_concurrent_symbols")
    if (
        not start_date
        or not end_date
        or not isinstance(max_single, (int, float))
        or isinstance(max_single, bool)
        or max_single <= 0
        or not isinstance(max_cum, (int, float))
        or isinstance(max_cum, bool)
        or max_cum <= 0
        or not isinstance(max_sym, int)
        or isinstance(max_sym, bool)
        or max_sym < 1
    ):
        return False, None, "trial_authorization_summary_invalid"
    return True, {
        "start_date": start_date,
        "end_date": end_date,
        "max_concurrent_symbols": max_sym,
        "caps_positive": True,
        "verified_via": "controller_status_endpoint",
        "confirmation_code_present": True,
    }, None


def _validate_gateway_trial_status(
    raw_status: Any,
    *,
    expected_confirmation_code: str | None,
) -> tuple[bool, dict[str, Any], str | None]:
    """R4: Validate gateway /v1/control/submission-state trial status (never exposes auth content/secrets).

    Verifies ALL 3 gateway requirements:
      1. Gateway LIVE_TRIAL_ENABLED is True;
      2. Gateway release_sha_match is True (actual revision match, NOT just secret mounted);
      3. Gateway confirmation_code matches controller confirmation_code.
    """
    if not isinstance(raw_status, Mapping):
        return False, {"gateway_status_present": False}, "gateway_trial_status_unavailable"
    gw_enabled = raw_status.get("trial_enabled") is True
    gw_valid = raw_status.get("valid") is True
    gw_sha_match = raw_status.get("release_sha_match") is True
    gw_code = str(raw_status.get("confirmation_code") or "").strip()
    gw_code_valid = bool(_CONFIRMATION_CODE_RE.fullmatch(gw_code))
    code_match = bool(expected_confirmation_code) and gw_code_valid and gw_code == expected_confirmation_code

    detail = {
        "gateway_status_present": True,
        "gateway_trial_enabled": gw_enabled,
        "gateway_trial_valid": gw_valid,
        "gateway_release_sha_match": gw_sha_match,
        "gateway_confirmation_code_match": code_match,
    }
    if not gw_enabled:
        return False, detail, "gateway_live_trial_disabled"
    if not gw_sha_match:
        return False, detail, "gateway_release_sha_mismatch"
    if not gw_valid:
        return False, detail, str(raw_status.get("reason") or "gateway_trial_authorization_invalid")
    if not gw_code_valid:
        return False, detail, "gateway_confirmation_code_missing"
    if not code_match:
        return False, detail, "gateway_controller_confirmation_code_mismatch"
    return True, detail, None


def evaluate_trial_preflight(
    snapshot: Mapping[str, Any],
    *,
    now: datetime | None = None,
    expected_scheduler_state: str = "ENABLED",
) -> dict[str, Any]:
    """Pure, read-only evaluation of all 10 SPEC W5 pre-flight checklist items.

    Never includes account numbers, symbol lists, share counts, TWD balances/amounts,
    or authorization secrets/hashes in its return value.
    """
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    checks: list[dict[str, Any]] = []

    # 1. Gateway min-instances == 1 AND max-instances == 1 (F6: unset/invalid max_instances MUST FAIL)
    gw_scaling = snapshot.get("gateway_scaling") if isinstance(snapshot.get("gateway_scaling"), Mapping) else {}
    min_inst = gw_scaling.get("min_instances")
    max_inst = gw_scaling.get("max_instances")
    gw_min_ok = isinstance(min_inst, int) and not isinstance(min_inst, bool) and min_inst == 1
    gw_max_ok = isinstance(max_inst, int) and not isinstance(max_inst, bool) and max_inst == 1
    gw_reason = None
    if not gw_min_ok:
        gw_reason = "gateway_min_instances_must_be_1"
    elif not gw_max_ok:
        gw_reason = "gateway_max_instances_must_be_1"
    checks.append(_check_item(
        "gateway_min_instances",
        "Gateway 常駐 1 台",
        gw_min_ok and gw_max_ok,
        {"min_instances": min_inst, "max_instances": max_inst},
        gw_reason,
    ))

    # 2. Switches & required secret presence (R4: BOTH controller & gateway LIVE_TRIAL_ENABLED,
    #    plus LIVE_TRIAL_RESUME_WORKER_SECRET & ADMIN_EMAIL presence where provided — never values!)
    switches = snapshot.get("switches") if isinstance(snapshot.get("switches"), Mapping) else {}
    gw_trial_status = snapshot.get("gateway_trial_status") if isinstance(snapshot.get("gateway_trial_status"), Mapping) else None
    resume_auth = snapshot.get("resume_auth") if isinstance(snapshot.get("resume_auth"), Mapping) else None
    intake_on = _is_truthy(switches.get("LIVE_INTAKE_ENABLED"))
    trial_on = _is_truthy(switches.get("LIVE_TRIAL_ENABLED"))
    gw_trial_on = (
        gw_trial_status.get("trial_enabled") is True
        if gw_trial_status is not None
        else _is_truthy(switches.get("GATEWAY_LIVE_TRIAL_ENABLED"))
    )
    submit_on = _is_truthy(switches.get("FINLAB_LIVE_SUBMIT_ENABLED"))
    relay_on = _is_truthy(switches.get("EXECUTION_GATEWAY_LIVE_RELAY_ENABLED"))

    worker_secret_ok = True
    admin_email_ok = True
    if resume_auth is not None:
        if "controller_worker_secret_present" in resume_auth:
            worker_secret_ok = resume_auth.get("controller_worker_secret_present") is True
        if "worker_secret_present" in resume_auth and resume_auth.get("worker_secret_present") is not None:
            worker_secret_ok = worker_secret_ok and (resume_auth.get("worker_secret_present") is True)
        if "admin_email_present" in resume_auth and resume_auth.get("admin_email_present") is not None:
            admin_email_ok = resume_auth.get("admin_email_present") is True

    all_switches_ok = intake_on and trial_on and gw_trial_on and submit_on and relay_on and worker_secret_ok and admin_email_ok
    switch_detail: dict[str, Any] = {
        "LIVE_INTAKE_ENABLED": intake_on,
        "LIVE_TRIAL_ENABLED": trial_on,
        "GATEWAY_LIVE_TRIAL_ENABLED": gw_trial_on,
        "FINLAB_LIVE_SUBMIT_ENABLED": submit_on,
        "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED": relay_on,
    }
    if resume_auth is not None:
        switch_detail["LIVE_TRIAL_RESUME_WORKER_SECRET_PRESENT"] = worker_secret_ok
        if "admin_email_present" in resume_auth and resume_auth.get("admin_email_present") is not None:
            switch_detail["ADMIN_EMAIL_PRESENT"] = admin_email_ok
    switch_reason = None
    if not all_switches_ok:
        if not gw_trial_on and intake_on and trial_on and submit_on and relay_on:
            switch_reason = "gateway_live_trial_disabled"
        elif intake_on and trial_on and gw_trial_on and submit_on and not relay_on:
            switch_reason = "execution_gateway_live_relay_disabled"
        elif not worker_secret_ok:
            switch_reason = "live_trial_resume_worker_secret_missing"
        elif not admin_email_ok:
            switch_reason = "admin_email_missing"
        else:
            switch_reason = "live_switches_not_all_enabled"
    checks.append(_check_item(
        "three_switches",
        "三個開關",
        all_switches_ok,
        switch_detail,
        switch_reason,
    ))

    # 3. Trial authorization fields (full deployed JSON OR verified via controller status + confirmation_code)
    raw_auth = snapshot.get("trial_authorization")
    ctrl_trial_status = snapshot.get("controller_trial_status")
    validated_auth: dict[str, Any] | None = None
    verified_secret_detail: dict[str, Any] | None = None
    auth_reason: str | None = None
    max_symbols: int | None = None
    controller_confirmation_code: str | None = None

    if raw_auth is not None:
        try:
            validated_auth = validate_trial_authorization(raw_auth)
            approved_err = check_trial_approved_at(validated_auth, now=current)
            if approved_err:
                auth_reason = approved_err
                validated_auth = None
            else:
                window_err = check_trial_window(validated_auth, now=current, side="buy")
                if window_err:
                    auth_reason = window_err
                else:
                    max_symbols = int(validated_auth["max_concurrent_symbols"])
                    controller_confirmation_code = trial_authorization_confirmation_code(validated_auth)
        except TrialAuthorizationError as exc:
            auth_reason = exc.reason
            validated_auth = None
    elif ctrl_trial_status is not None:
        secret_ok, verified_secret_detail, auth_reason = _validate_controller_trial_status(ctrl_trial_status)
        if secret_ok and verified_secret_detail is not None:
            max_symbols = int(verified_secret_detail["max_concurrent_symbols"])
            controller_confirmation_code = str(ctrl_trial_status.get("confirmation_code") or "").strip()
    else:
        auth_reason = "trial_authorization_missing"

    auth_ok = (validated_auth is not None or verified_secret_detail is not None) and auth_reason is None
    if validated_auth is not None:
        auth_detail: dict[str, Any] = {
            "start_date": validated_auth["start_date"],
            "end_date": validated_auth["end_date"],
            "max_concurrent_symbols": validated_auth["max_concurrent_symbols"],
            "caps_positive": True,
        }
    elif verified_secret_detail is not None:
        auth_detail = verified_secret_detail
    else:
        auth_detail = {"valid": False}
    checks.append(_check_item(
        "trial_authorization_fields",
        "試單授權欄位",
        auth_ok,
        auth_detail,
        auth_reason,
    ))

    # 4. Both release SHAs & gateway-controller authorization parity (R4: NEVER trust "secret mounted" alone!)
    runtime_shas = snapshot.get("release_shas") if isinstance(snapshot.get("release_shas"), Mapping) else {}
    ctrl_sha = str(runtime_shas.get("controller") or "").strip()
    gw_sha = str(runtime_shas.get("gateway") or "").strip()
    gw_ok, gw_detail, gw_err = _validate_gateway_trial_status(
        gw_trial_status,
        expected_confirmation_code=controller_confirmation_code,
    )
    if validated_auth is not None:
        ctrl_match = bool(ctrl_sha) and ctrl_sha == validated_auth["controller_release_sha"]
        gw_sha_expected_match = bool(gw_sha) and gw_sha == validated_auth["gateway_release_sha"]
        gw_match = gw_sha_expected_match and gw_ok
    elif verified_secret_detail is not None:
        # Controller status endpoint verified controller_release_sha == controller STOCKVISION_SOURCE_SHA.
        # Gateway status endpoint MUST verify gateway_release_sha == gateway STOCKVISION_SOURCE_SHA
        # AND identical confirmation_code!
        ctrl_match = bool(ctrl_sha)
        gw_match = bool(gw_sha) and gw_ok
    else:
        ctrl_match = False
        gw_match = False

    shas_ok = ctrl_match and gw_match
    sha_fail_reason: str | None = None
    if not shas_ok:
        if not ctrl_match:
            sha_fail_reason = "controller_release_sha_mismatch"
        elif gw_err is not None:
            sha_fail_reason = gw_err
        else:
            sha_fail_reason = "gateway_release_sha_mismatch"
    checks.append(_check_item(
        "release_shas",
        "兩邊 release SHA",
        shas_ok,
        {
            "controller_sha_short": ctrl_sha[:12] if ctrl_sha else None,
            "gateway_sha_short": gw_sha[:12] if gw_sha else None,
            "controller_match": ctrl_match,
            "gateway_match": gw_match,
            **gw_detail,
        },
        sha_fail_reason,
    ))

    # 5. KV trading:live_config (F6: valid live-config-v1, mode=='paper', AND pause.enabled MUST be False)
    raw_live_cfg = snapshot.get("trading_live_config")
    live_cfg_ok = False
    live_cfg_reason: str | None = None
    live_cfg_detail: dict[str, Any] = {}
    if raw_live_cfg is None:
        live_cfg_reason = "live_config_unavailable"
    else:
        try:
            validated_cfg = validate_live_config(raw_live_cfg)
            mode = validated_cfg.get("mode")
            pause_enabled = (validated_cfg.get("pause") or {}).get("enabled")
            live_cfg_detail = {"schema_version": validated_cfg.get("schema_version"), "mode": mode, "pause_enabled": pause_enabled}
            if mode != "paper":
                live_cfg_reason = (
                    "live_trial_conflicts_with_formal_mode"
                    if mode == "live" and trial_on
                    else "trial_requires_live_config_mode_paper"
                )
            elif pause_enabled is not False:
                live_cfg_reason = "live_config_pause_must_be_false"
            else:
                live_cfg_ok = True
        except LiveConfigInvalid as exc:
            live_cfg_reason = str(exc)
    checks.append(_check_item(
        "trading_live_config",
        "KV trading:live_config",
        live_cfg_ok,
        live_cfg_detail,
        live_cfg_reason,
    ))

    # 6. Fees & executionQuoteMaxAgeMs from trading:config
    trading_cfg = snapshot.get("trading_config") if isinstance(snapshot.get("trading_config"), Mapping) else {}
    fees = trading_cfg.get("fees") if isinstance(trading_cfg.get("fees"), Mapping) else None
    fees_ok = buy_cash_required(1000, 100.0, fees) is not None
    quote_limits = extract_execution_quote_max_age_ms(trading_cfg)
    quotes_ok = quote_limits is not None
    fees_all_ok = fees_ok and quotes_ok
    checks.append(_check_item(
        "trading_fees",
        "費率與報價時效設定",
        fees_all_ok,
        {
            "fees_valid": fees_ok,
            "execution_quote_max_age_valid": quotes_ok,
        },
        None if fees_all_ok else ("trading_fees_unavailable" if not fees_ok else "execution_quote_max_age_unavailable"),
    ))

    # 7. Execution D1 migrations (0005-0011: 7 live tables + 0010 symbol/side index)
    raw_tables = snapshot.get("execution_tables")
    present_tables = {str(t).strip() for t in raw_tables} if isinstance(raw_tables, list) else set()
    missing_tables = [tbl for tbl in REQUIRED_EXECUTION_TABLES if tbl not in present_tables]
    raw_indexes = snapshot.get("execution_indexes")
    missing_indexes: list[str] = []
    if isinstance(raw_indexes, list):
        present_indexes = {str(i).strip() for i in raw_indexes}
        missing_indexes = [idx for idx in REQUIRED_EXECUTION_INDEXES if idx not in present_indexes]
    migrations_ok = len(missing_tables) == 0 and len(missing_indexes) == 0
    mig_detail: dict[str, Any] = {"required_count": len(REQUIRED_EXECUTION_TABLES), "missing_tables": missing_tables}
    if isinstance(raw_indexes, list):
        mig_detail["missing_indexes"] = missing_indexes
    checks.append(_check_item(
        "execution_migrations",
        "Execution D1 Migration (0005–0011)",
        migrations_ok,
        mig_detail,
        None if migrations_ok else "execution_migrations_incomplete",
    ))

    # 8. Scheduler states (live-intake & live-intake-close)
    raw_sched = snapshot.get("scheduler_states") if isinstance(snapshot.get("scheduler_states"), Mapping) else {}
    sched_states = {job: str(raw_sched.get(job) or "MISSING").upper() for job in REQUIRED_SCHEDULER_JOBS}
    want_state = str(expected_scheduler_state or "ENABLED").upper()
    sched_ok = all(sched_states[job] == want_state for job in REQUIRED_SCHEDULER_JOBS)
    checks.append(_check_item(
        "scheduler_states",
        "排程狀態 (live-intake / live-intake-close)",
        sched_ok,
        {"expected_state": want_state, "jobs": sched_states},
        None if sched_ok else "scheduler_state_mismatch",
    ))

    # 9. Latest control record (chain valid, latest sequence/action/created_at; zero approval secrets)
    raw_chain = snapshot.get("control_chain")
    ctrl_ok = False
    ctrl_reason: str | None = None
    ctrl_detail: dict[str, Any] = {}
    if isinstance(raw_chain, list) and len(raw_chain) > 0:
        prev_sha = GENESIS_SHA256
        chain_valid = True
        for idx, row in enumerate(raw_chain, start=1):
            if not isinstance(row, Mapping):
                chain_valid = False
                break
            if (
                int(row.get("sequence") or 0) != idx
                or row.get("previous_sha256") != prev_sha
                or row.get("row_sha256") != row_sha256(row)
            ):
                chain_valid = False
                break
            prev_sha = str(row["row_sha256"])
        if chain_valid and raw_chain[0].get("action") == "pause":
            latest = raw_chain[-1]
            ctrl_ok = True
            ctrl_detail = {
                "chain_length": len(raw_chain),
                "latest_sequence": latest.get("sequence"),
                "latest_action": latest.get("action"),
                "latest_created_at": latest.get("created_at"),
            }
        else:
            ctrl_reason = "live_submission_control_chain_invalid"
    elif isinstance(snapshot.get("latest_control_record"), Mapping):
        rec = snapshot["latest_control_record"]
        seq = rec.get("sequence")
        action = rec.get("action")
        if isinstance(seq, int) and seq >= 1 and action in {"pause", "resume"}:
            ctrl_ok = True
            ctrl_detail = {
                "latest_sequence": seq,
                "latest_action": action,
                "latest_created_at": rec.get("created_at"),
            }
        else:
            ctrl_reason = "live_submission_control_record_invalid"
    else:
        ctrl_reason = "live_submission_control_unreadable"
    checks.append(_check_item(
        "latest_control_record",
        "控制紀錄最後一筆",
        ctrl_ok,
        ctrl_detail,
        ctrl_reason,
    ))

    # 10. Broker account holdings, open orders & alignment (SA #2/#3 + CR r3 F1) — COUNT ONLY (zero symbols/shares/amounts!)
    holdings_count: int | None = None
    if isinstance(snapshot.get("broker_holdings_count"), int) and not isinstance(snapshot.get("broker_holdings_count"), bool):
        holdings_count = int(snapshot["broker_holdings_count"])
    elif isinstance(snapshot.get("broker_positions"), list):
        # Extract ONLY positive-share symbol count; discard symbols, shares, and amounts immediately.
        holdings_count = sum(
            1
            for pos in snapshot["broker_positions"]
            if isinstance(pos, Mapping) and int(pos.get("shares") or 0) > 0
        )

    # CR r3 F1: open_orders MUST be explicitly present (NEVER default missing open_orders to 0/[]!).
    open_orders_count: int | None = None
    if isinstance(snapshot.get("broker_open_orders_count"), int) and not isinstance(snapshot.get("broker_open_orders_count"), bool):
        open_orders_count = int(snapshot["broker_open_orders_count"])
    elif isinstance(snapshot.get("broker_open_orders"), list):
        open_orders_count = len(snapshot["broker_open_orders"])

    has_prior_trial_resume = snapshot.get("has_prior_trial_resume") is True or (
        isinstance(raw_chain, list)
        and any(
            isinstance(row, Mapping)
            and row.get("action") == "resume"
            and is_trial_scope(row.get("approval_scope"))
            for row in raw_chain
        )
    )
    alignment_info = snapshot.get("broker_ledger_alignment") if isinstance(snapshot.get("broker_ledger_alignment"), Mapping) else None

    if holdings_count is None or holdings_count < 0:
        holdings_ok = False
        holdings_reason = "broker_holdings_unreadable"
    elif open_orders_count is None or open_orders_count < 0:
        holdings_ok = False
        holdings_reason = "broker_open_orders_unreadable"
    elif not has_prior_trial_resume:
        # SA Ruling #2 + CR r3 F1: First trial start REQUIRES BOTH holdings == 0 AND open_orders == 0!
        if holdings_count > 0:
            holdings_ok = False
            holdings_reason = "first_trial_start_requires_zero_broker_holdings"
        elif open_orders_count > 0:
            holdings_ok = False
            holdings_reason = "first_trial_start_requires_zero_broker_open_orders"
        else:
            holdings_ok = True
            holdings_reason = None
    else:
        # SA Ruling #3 + CR r3 F1: Resume after pause REQUIRES broker-ledger alignment (holdings + open orders)!
        if alignment_info is None:
            holdings_ok = False
            holdings_reason = "broker_ledger_alignment_required_before_resume"
        elif alignment_info.get("aligned") is not True or alignment_info.get("can_resume_buys") is not True:
            holdings_ok = False
            holdings_reason = "broker_ledger_alignment_required_before_resume"
        else:
            holdings_ok = True
            holdings_reason = None

    holdings_detail: dict[str, Any] = {
        "holdings_count": holdings_count,
        "open_orders_count": open_orders_count,
        "first_trial_start": not has_prior_trial_resume,
        "max_concurrent_symbols": max_symbols,
    }
    if has_prior_trial_resume:
        holdings_detail["aligned"] = bool(alignment_info and alignment_info.get("aligned") is True)
        holdings_detail["mismatch_count"] = len(alignment_info.get("mismatches") or []) if alignment_info else None
        holdings_detail["open_order_mismatch_count"] = (
            len(alignment_info.get("open_order_mismatches") or []) if alignment_info else None
        )
        holdings_detail["alignment_tool"] = "tools/live/live_position_align.py"
    checks.append(_check_item(
        "broker_holdings_count",
        "券商帳戶既有持股與未完成委託（僅列數量）",
        holdings_ok,
        holdings_detail,
        holdings_reason,
    ))

    all_green = all(item["ok"] for item in checks)
    return {
        "schema_version": "live-trial-preflight-v1",
        "checked_at": current.isoformat(),
        "all_green": all_green,
        "pass_count": sum(1 for item in checks if item["ok"]),
        "total_count": len(checks),
        "checks": checks,
    }


def _run_gcloud_json(args: list[str]) -> Any:
    proc = subprocess.run(["gcloud", *args, "--format=json"], capture_output=True, text=True, timeout=30, check=False)
    if proc.returncode != 0:
        return None
    try:
        return json.loads(proc.stdout)
    except Exception:
        return None


def _extract_service_env_and_secrets(desc: Any) -> tuple[dict[str, str], set[str]]:
    """Extract ONLY deployed Cloud Run container env values and secret-mounted env names (NEVER local os.environ)."""
    if not isinstance(desc, Mapping):
        return {}, set()
    containers = ((desc.get("spec") or {}).get("template") or {}).get("spec", {}).get("containers") or []
    if not containers or not isinstance(containers[0], Mapping):
        return {}, set()
    plain: dict[str, str] = {}
    secrets: set[str] = set()
    for entry in containers[0].get("env") or []:
        if not isinstance(entry, Mapping):
            continue
        name = str(entry.get("name") or "").strip()
        if not name:
            continue
        if "value" in entry and entry.get("value") is not None:
            plain[name] = str(entry["value"])
        elif isinstance(entry.get("valueFrom"), Mapping) and entry["valueFrom"].get("secretKeyRef"):
            secrets.add(name)
    return plain, secrets


def _fetch_gcloud_identity_token(audience: str) -> str | None:
    """CR r3 F4: Fetch Google OIDC identity token via gcloud CLI (works on Mac where metadata server does not exist)."""
    for cmd in (
        ["gcloud", "auth", "print-identity-token", f"--audiences={audience}"],
        ["gcloud", "auth", "print-identity-token"],
    ):
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=15, check=False)
        except Exception:
            continue
        tok = (proc.stdout or "").strip()
        if proc.returncode == 0 and tok:
            return tok
    return None


def _fetch_identity_token_with_gcloud_fallback(audience: str) -> str | None:
    """Try GCP metadata server first; fall back to `gcloud auth print-identity-token` on Mac/local CLI."""
    try:
        from services.execution_gateway_shadow_relay import fetch_google_identity_token

        token = fetch_google_identity_token(audience)
        if token and str(token).strip():
            return str(token).strip()
    except Exception:
        pass
    return _fetch_gcloud_identity_token(audience)


def _fetch_controller_preflight_status(controller_url: str) -> dict[str, Any] | None:
    """CR r3 F4: Query controller GET /finlab/execution/trial-preflight-status (read-only, persist=False, zero secrets).

    Lets Mac/local CLI obtain gateway trial status + broker holdings/open-orders count without needing
    metadata.google.internal or direct gateway IAM invoker rights.
    """
    url = str(controller_url or "").strip().rstrip("/")
    if not url:
        return None
    token = str(os.environ.get("ML_CONTROLLER_SECRET") or "").strip()
    if not token:
        return None
    try:
        import httpx

        headers: dict[str, str] = {"X-Controller-Token": token}
        id_token = _fetch_identity_token_with_gcloud_fallback(url)
        if id_token:
            headers["Authorization"] = f"Bearer {id_token}"
        resp = httpx.get(f"{url}/finlab/execution/trial-preflight-status", headers=headers, timeout=10.0)
        if resp.status_code != 200:
            return None
        payload = resp.json()
        return dict(payload) if isinstance(payload, Mapping) else None
    except Exception:
        return None


def _fetch_controller_trial_status(controller_url: str) -> dict[str, Any] | None:
    """Read-only probe of deployed controller /finlab/execution/submission-state for Secret-mounted auth."""
    url = str(controller_url or "").strip().rstrip("/")
    if not url:
        return None
    token = str(os.environ.get("ML_CONTROLLER_SECRET") or "").strip()
    if not token:
        return None
    try:
        import httpx

        headers: dict[str, str] = {"X-Controller-Token": token}
        id_token = _fetch_identity_token_with_gcloud_fallback(url)
        if id_token:
            headers["Authorization"] = f"Bearer {id_token}"
        resp = httpx.get(f"{url}/finlab/execution/submission-state", headers=headers, timeout=5.0)
        if resp.status_code != 200:
            return None
        payload = resp.json()
        ta = payload.get("trial_authorization") if isinstance(payload, Mapping) else None
        return dict(ta) if isinstance(ta, Mapping) else None
    except Exception:
        return None


def _fetch_gateway_trial_status(gateway_url: str) -> dict[str, Any] | None:
    """R4 + F4: Read-only probe of deployed gateway /v1/control/submission-state (with gcloud token fallback)."""
    url = str(gateway_url or "").strip().rstrip("/")
    if not url:
        return None
    gw_token = str(os.environ.get("EXECUTION_GATEWAY_SERVICE_TOKEN") or "").strip()
    if not gw_token:
        return None
    try:
        import httpx
        from services.execution_gateway_live_relay import _headers

        id_token = _fetch_identity_token_with_gcloud_fallback(url)
        if not id_token:
            return None
        resp = httpx.get(
            f"{url}/v1/control/submission-state",
            headers=_headers(id_token, gw_token),
            timeout=5.0,
        )
        if resp.status_code != 200:
            return None
        payload = resp.json()
        if not isinstance(payload, Mapping):
            return None
        ta = payload.get("trial_authorization")
        if isinstance(ta, Mapping):
            return dict(ta)
        return {
            "trial_enabled": payload.get("live_trial_enabled") is True,
            "valid": False,
            "release_sha_match": False,
            "confirmation_code": None,
            "reason": "gateway_trial_status_missing",
        }
    except Exception:
        return None


def collect_execution_db_readonly_snapshot(
    *,
    reader: Any = None,
    kv_get: Callable[[str], Any] | None = None,
    d1_query_factory: Callable[[str], Callable[[str, list[Any], float], list[Mapping[str, Any]]]] | None = None,
    pg_connect_fn: Callable[[], Any] | None = None,
) -> tuple[dict[str, Any], Any]:
    """Read execution schema/index presence and control chain via `db:routing:v1:execution`.

    Strictly read-only and fail-closed:
      - Routed to D1 (`d1_only` / `d1` / `dual_write_read_d1`) -> Shadow D1 `sqlite_master` + table read.
      - Routed to Cloud SQL PG (`pg_native` / `pg` / `pg_only`) -> PG `pg_catalog.pg_tables` /
        `pg_catalog.pg_indexes` (schema `execution`) + `execution.live_submission_control_v1`, 0 D1 queries.
      - Routing missing/unreadable/invalid OR PG unreachable -> `execution_data_source='not_received'`,
        `execution_db_status='not_received'`, 0 D1 fallback queries (causes pre-flight checks #7 & #9 to FAIL).
    """
    owns_reader = reader is None
    if reader is None:
        if kv_get is None:
            from services import kv_client

            kv_get = lambda key: kv_client.get(key, timeout=5.0, strict=True)
        reader = live_db.RoutedReadOnlyDbReader(
            ("execution",),
            kv_get=kv_get,
            d1_query_factory=d1_query_factory,
            pg_connect_fn=pg_connect_fn,
            timeout=5.0,
        )

    out: dict[str, Any] = {
        "execution_data_source": reader.domain_sources.get("execution", live_db.SOURCE_NOT_RECEIVED),
        "execution_routing": reader.routing_decisions_dict().get("execution"),
    }
    try:
        tbl_rows = reader.query("execution", EXECUTION_TABLES_SQL, [], timeout=5.0)
        idx_rows = reader.query("execution", EXECUTION_INDEXES_SQL, [], timeout=5.0)
        ctrl_rows = reader.query("execution", EXECUTION_CONTROL_CHAIN_SQL, [], timeout=5.0)
        out["execution_tables"] = [str(r["name"]) for r in tbl_rows if r.get("name")]
        out["execution_indexes"] = [str(r["name"]) for r in idx_rows if r.get("name")]
        out["control_chain"] = [dict(r) for r in ctrl_rows]
        out["execution_db_status"] = "ok"
    except live_db.DomainReadUnavailableError as exc:
        out["execution_data_source"] = live_db.SOURCE_NOT_RECEIVED
        out["execution_db_status"] = "not_received"
        out["execution_db_error"] = exc.reason
    except Exception:
        out["execution_data_source"] = live_db.SOURCE_NOT_RECEIVED
        out["execution_db_status"] = "not_received"
        out["execution_db_error"] = "execution_db_unreadable"
    return out, (reader if not owns_reader else reader)


def collect_live_readonly_snapshot(
    *,
    region: str = "asia-east1",
    gateway_service: str = "stockvision-execution-gateway",
    controller_service: str = "ml-controller",
    controller_status_fetcher: Any = None,
    gateway_status_fetcher: Any = None,
    controller_preflight_fetcher: Any = None,
) -> dict[str, Any]:
    """Read-only probe against GCP Cloud Run / Cloud Scheduler / KV / Execution DB (D1 or Cloud SQL) / Controller preflight.

    F6 + R4 + CR r3 F4:
    - NEVER reads local ``os.environ`` as a fallback for deployed switches, release SHAs,
      or trial authorization content.
    - Prefers controller's read-only ``GET /finlab/execution/trial-preflight-status`` (which
      uses ``persist=False`` and returns gateway trial status + broker holdings/open-orders counts
      with zero secrets and zero DB writes), falling back to ``gcloud auth print-identity-token``
      whenever ``metadata.google.internal`` is unavailable (e.g. on Mac).
    """
    snapshot: dict[str, Any] = {}

    gw_desc = _run_gcloud_json(["run", "services", "describe", gateway_service, f"--region={region}"])
    ctrl_desc = _run_gcloud_json(["run", "services", "describe", controller_service, f"--region={region}"])

    gw_ann = ((gw_desc or {}).get("spec") or {}).get("template", {}).get("metadata", {}).get("annotations") or {}
    min_raw = gw_ann.get("autoscaling.knative.dev/minScale")
    max_raw = gw_ann.get("autoscaling.knative.dev/maxScale")
    snapshot["gateway_scaling"] = {
        "min_instances": int(min_raw) if str(min_raw or "").isdigit() else None,
        "max_instances": int(max_raw) if str(max_raw or "").isdigit() else None,
    }

    gw_env, gw_secrets = _extract_service_env_and_secrets(gw_desc)
    ctrl_env, ctrl_secrets = _extract_service_env_and_secrets(ctrl_desc)

    # STRICT: Deployed service env ONLY — zero local os.environ fallbacks!
    snapshot["switches"] = {
        "LIVE_INTAKE_ENABLED": ctrl_env.get("LIVE_INTAKE_ENABLED"),
        "LIVE_TRIAL_ENABLED": ctrl_env.get("LIVE_TRIAL_ENABLED"),
        "GATEWAY_LIVE_TRIAL_ENABLED": gw_env.get("LIVE_TRIAL_ENABLED"),
        "FINLAB_LIVE_SUBMIT_ENABLED": gw_env.get("FINLAB_LIVE_SUBMIT_ENABLED"),
        "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED": ctrl_env.get("EXECUTION_GATEWAY_LIVE_RELAY_ENABLED"),
    }
    snapshot["resume_auth"] = {
        "controller_worker_secret_present": (
            "LIVE_TRIAL_RESUME_WORKER_SECRET" in ctrl_secrets
            or bool(ctrl_env.get("LIVE_TRIAL_RESUME_WORKER_SECRET"))
        ),
    }
    snapshot["release_shas"] = {
        "controller": ctrl_env.get("STOCKVISION_SOURCE_SHA", ""),
        "gateway": gw_env.get("STOCKVISION_SOURCE_SHA", ""),
    }

    ctrl_url = str(((ctrl_desc or {}).get("status") or {}).get("url") or "").strip().rstrip("/")
    gw_url = str(((gw_desc or {}).get("status") or {}).get("url") or "").strip().rstrip("/")

    # CR r3 F4: Query controller's read-only preflight endpoint (works on Mac without metadata server or direct gateway IAM).
    preflight_fetcher = controller_preflight_fetcher or _fetch_controller_preflight_status
    ctrl_preflight = preflight_fetcher(ctrl_url) if ctrl_url else None
    if isinstance(ctrl_preflight, Mapping):
        if isinstance(ctrl_preflight.get("gateway_trial_status"), Mapping):
            snapshot["gateway_trial_status"] = dict(ctrl_preflight["gateway_trial_status"])
        broker_r = ctrl_preflight.get("broker_readiness")
        if isinstance(broker_r, Mapping):
            if isinstance(broker_r.get("holdings_count"), int) and not isinstance(broker_r.get("holdings_count"), bool):
                snapshot["broker_holdings_count"] = int(broker_r["holdings_count"])
            if isinstance(broker_r.get("open_orders_count"), int) and not isinstance(broker_r.get("open_orders_count"), bool):
                snapshot["broker_open_orders_count"] = int(broker_r["open_orders_count"])
            if broker_r.get("mode") == "resume_after_pause":
                snapshot["has_prior_trial_resume"] = True
                snapshot["broker_ledger_alignment"] = {
                    "aligned": broker_r.get("aligned") is True,
                    "can_resume_buys": broker_r.get("can_resume_buys") is True,
                    "mismatches": [{} for _ in range(int(broker_r.get("mismatch_count") or 0))],
                    "open_order_mismatches": [{} for _ in range(int(broker_r.get("open_order_mismatch_count") or 0))],
                }
        chain_s = ctrl_preflight.get("control_chain_status")
        if isinstance(chain_s, Mapping) and chain_s.get("chain_valid") is True:
            snapshot["latest_control_record"] = {
                "sequence": chain_s.get("latest_sequence"),
                "action": chain_s.get("latest_action"),
                "created_at": chain_s.get("latest_created_at"),
            }
            if chain_s.get("has_prior_trial_resume") is True:
                snapshot["has_prior_trial_resume"] = True

    # Trial authorization: read ONLY from deployed service (plaintext env or Secret verified via controller status).
    raw_deployed_auth = ctrl_env.get("LIVE_TRIAL_AUTHORIZATION_JSON")
    if raw_deployed_auth:
        try:
            snapshot["trial_authorization"] = json.loads(raw_deployed_auth)
        except Exception:
            snapshot["trial_authorization"] = None
    elif "LIVE_TRIAL_AUTHORIZATION_JSON" in ctrl_secrets:
        if controller_status_fetcher is not None:
            status_obj = controller_status_fetcher(ctrl_url) if ctrl_url else None
        elif isinstance(ctrl_preflight, Mapping) and isinstance(ctrl_preflight.get("controller_trial_status"), Mapping):
            status_obj = dict(ctrl_preflight["controller_trial_status"])
        else:
            status_obj = _fetch_controller_trial_status(ctrl_url) if ctrl_url else None
        if isinstance(status_obj, Mapping):
            snapshot["controller_trial_status"] = dict(status_obj)

    # R4 + F4: If caller injected gateway_status_fetcher or controller preflight didn't supply gateway status, probe gateway directly.
    if gateway_status_fetcher is not None:
        gw_status_obj = gateway_status_fetcher(gw_url) if gw_url else None
        if isinstance(gw_status_obj, Mapping):
            snapshot["gateway_trial_status"] = dict(gw_status_obj)
    elif "gateway_trial_status" not in snapshot and gw_url:
        gw_status_obj = _fetch_gateway_trial_status(gw_url)
        if isinstance(gw_status_obj, Mapping):
            snapshot["gateway_trial_status"] = dict(gw_status_obj)

    sched_states: dict[str, str] = {}
    for job_id in REQUIRED_SCHEDULER_JOBS:
        job_desc = _run_gcloud_json(["scheduler", "jobs", "describe", job_id, f"--location={region}"])
        sched_states[job_id] = str(job_desc.get("state") or "UNKNOWN") if isinstance(job_desc, Mapping) else "MISSING"
    snapshot["scheduler_states"] = sched_states

    # Read-only KV & Execution D1 queries.
    try:
        from services import kv_client

        snapshot["trading_live_config"] = kv_client.get_json("trading:live_config", default=None, timeout=5.0, strict=True)
        snapshot["trading_config"] = kv_client.get_json("trading:config", default=None, timeout=5.0, strict=True)
    except Exception:
        pass

    exec_reader = None
    try:
        exec_part, exec_reader = collect_execution_db_readonly_snapshot()
        snapshot.update(exec_part)
    except Exception:
        snapshot["execution_data_source"] = live_db.SOURCE_NOT_RECEIVED
        snapshot["execution_db_status"] = "not_received"
        snapshot["execution_db_error"] = "execution_db_unreadable"

    # Fallback direct gateway observation ONLY if controller preflight didn't already supply broker counts
    # (uses persist=False + gcloud identity token fallback; F1 strict open_orders presence check!).
    gw_token = str(os.environ.get("EXECUTION_GATEWAY_SERVICE_TOKEN") or "").strip()
    try:
        if ("broker_holdings_count" not in snapshot or "broker_open_orders_count" not in snapshot) and gw_url and gw_token:
            try:
                import uuid
                import httpx
                from services.execution_gateway_live_relay import _headers

                id_token = _fetch_identity_token_with_gcloud_fallback(gw_url)
                if id_token:
                    resp = httpx.post(
                        f"{gw_url}/v1/account/observations",
                        headers=_headers(id_token, gw_token),
                        json={"request_id": f"trial-preflight-{uuid.uuid4().hex}", "persist": False},
                        timeout=8.0,
                    )
                    if resp.status_code == 200:
                        obs = resp.json()
                        positions = obs.get("positions") if isinstance(obs, Mapping) else None
                        raw_open_orders = obs.get("open_orders") if isinstance(obs, Mapping) else None
                        if isinstance(positions, list):
                            snapshot["broker_holdings_count"] = sum(
                                1 for p in positions if isinstance(p, Mapping) and int(p.get("shares") or 0) > 0
                            )
                        # CR r3 F1: NEVER default missing open_orders to []! Only set if explicitly a list.
                        if isinstance(raw_open_orders, list):
                            snapshot["broker_open_orders_count"] = len(raw_open_orders)
                        if isinstance(positions, list) and isinstance(raw_open_orders, list):
                            raw_chain = snapshot.get("control_chain") or []
                            if exec_reader is not None and is_trial_scope is not None and any(
                                isinstance(r, Mapping) and r.get("action") == "resume" and is_trial_scope(r.get("approval_scope"))
                                for r in raw_chain
                            ):
                                from services.live_position_alignment import check_broker_ledger_alignment
                                from services.pg_native_routing import PsycopgPgTransport, create_frozen_flow_routing

                                # Same engine as the reads above; this CLI has no registered PG pool.
                                on_pg = exec_reader.domain_sources.get("execution") == live_db.SOURCE_CLOUDSQL
                                routing = create_frozen_flow_routing(
                                    {"execution": "pg" if on_pg else "d1"},
                                    pg_transports={
                                        "execution": PsycopgPgTransport(connect_fn=live_db.read_only_pg_connect)
                                    } if on_pg else None,
                                )
                                alignment = check_broker_ledger_alignment(
                                    lambda sql, params=None, timeout=5.0: exec_reader.query("execution", sql, params, timeout=timeout),
                                    obs,
                                    broker_open_orders=raw_open_orders,
                                    routing=routing,
                                )
                                snapshot["broker_ledger_alignment"] = {
                                    "aligned": bool(alignment.get("aligned")),
                                    "can_resume_buys": bool(alignment.get("can_resume_buys")),
                                    "mismatches": [{} for _ in (alignment.get("mismatches") or [])],
                                    "open_order_mismatches": [{} for _ in (alignment.get("open_order_mismatches") or [])],
                                }
            except Exception:
                pass
    finally:
        if exec_reader is not None and hasattr(exec_reader, "close"):
            exec_reader.close()

    return snapshot


def format_human_report(report: Mapping[str, Any]) -> str:
    lines = [
        f"Live Trial Pre-Flight Checklist ({report['pass_count']}/{report['total_count']}) — "
        + ("ALL GREEN (可請 Wei 按「開始試單」)" if report["all_green"] else "BLOCKED (有未通過項目，禁止開啟)"),
        "",
        "| # | 檢查項目 | 狀態 | 摘要 / 原因 |",
        "|---|---|---|---|",
    ]
    for idx, item in enumerate(report["checks"], start=1):
        status = "✅ PASS" if item["ok"] else "❌ FAIL"
        summary = item["reason"] or json.dumps(item["detail"], ensure_ascii=False, sort_keys=True)
        lines.append(f"| {idx} | {item['label']} | {status} | `{summary}` |")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read-only pre-flight checklist before Wei clicks '開始試單' (Card #964 W5)")
    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--snapshot-json", type=Path, help="Read pre-collected read-only snapshot JSON")
    src.add_argument("--live", action="store_true", help="Collect live read-only status from GCP/KV/D1/gateway")
    parser.add_argument("--expected-scheduler-state", default="ENABLED", choices=["ENABLED", "PAUSED"],
                        help="Expected Cloud Scheduler state for live-intake & live-intake-close (default: ENABLED)")
    parser.add_argument("--json", action="store_true", help="Print JSON output only")
    args = parser.parse_args(argv)

    if args.snapshot_json:
        snapshot = json.loads(args.snapshot_json.read_text(encoding="utf-8"))
    else:
        snapshot = collect_live_readonly_snapshot()

    report = evaluate_trial_preflight(snapshot, expected_scheduler_state=args.expected_scheduler_state)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(format_human_report(report))
    return 0 if report["all_green"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
