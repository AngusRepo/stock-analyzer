"""R33 auto-promotion health checks: H0 (pre-write), H1 (post-write), H2 (post-pipeline).

Pure functions only (SPEC §5 P2-H, board#840): no D1, GCS, KV, network, filesystem, or
wall-clock I/O. Every function takes caller-supplied observations and returns a canonical
JSON-serializable ``HealthResult`` dict::

    {
        "status": "pass" | "fail_attributable" | "inconclusive" | "wait",
        "reasons": list[str],
        "evidence": dict[str, Any],
    }

Wei 12/05 #6 policy for H2:
  - Failures attributable to the newly promoted R33 bundle -> ``fail_attributable`` (rollback).
  - Unrelated pipeline failures or inconclusive observability -> ``inconclusive`` (do NOT
    rollback; notify operator and re-evaluate on the next trading day).
  - Non-trading days or not-yet-completed runs (within wait budget) -> ``wait``.
  - ``max_wait_trading_days`` is caller-supplied from ``r33_auto_promotion_policy.json``
    (never hardcoded in code); exceeding it escalates ``wait`` to ``inconclusive`` so the
    operator is alerted without triggering a spurious rollback.
"""
from __future__ import annotations

import hashlib
import json
import re
from typing import Any

from services.paired_nav_journal import digest
from services.r33_serving_inputs import COVERAGE_LOG_CRON, COVERAGE_SCHEMA
from services.r33_switch import IDENTITY_KEYS, STEPS, l3_identity

STATUS_PASS = "pass"
STATUS_FAIL_ATTRIBUTABLE = "fail_attributable"
STATUS_INCONCLUSIVE = "inconclusive"
STATUS_WAIT = "wait"
VALID_STATUSES = frozenset({
    STATUS_PASS,
    STATUS_FAIL_ATTRIBUTABLE,
    STATUS_INCONCLUSIVE,
    STATUS_WAIT,
})

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_ARTIFACT_CHECKSUM_RE = re.compile(r"^(?:sha256:)?([0-9a-f]{64})$")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

_PIPELINE_SUCCESS_STATUSES = frozenset({"success", "ok", "completed", "passed"})
_PIPELINE_WAIT_STATUSES = frozenset({"pending", "waiting", "running", "triggered", "in_progress", "not_started"})
_PIPELINE_FAILURE_STATUSES = frozenset({"error", "failed", "failure", "blocked", "aborted"})

# Error tokens / stages positively attributable to the newly promoted R33 bundle or cutover.
# Upstream data/screener failures (e.g. r33_rank_pool_empty, r33_rank_pool_no_scored_rows,
# r33_rank_pool_screener_run_mismatch) are deliberately excluded so they stay inconclusive.
_ATTRIBUTABLE_ERROR_TOKENS = (
    "r33_model_missing_for_day",
    "r33_rank_pool_l3_identity_mismatch",
    "r33_rank_pool_lineage_mismatch",
    "r33_rank_pool_artifact_version_mismatch",
    "r33_rank_pool_contract_mismatch",
    "r33_rank_pool_checksum_invalid",
    "r33_rank_pool_evidence_mismatch",
    "r33_bundle_",
    "r33_ensemble_",
    "r33_serving_",
    "r33_cutover_",
    "active8_paper_operator_approval_",
    "active8_nav_serving_snapshot_mismatch",
    "active8_nav_strategy_l3_identity_mismatch",
    "missing_registry_artifact",
    "artifact_checksum_",
    "artifact_load_failed",
    "model_artifact_load",
    "serving_calibration",
    "l3_identity_mismatch",
    "l3_identity_changed",
)
_ATTRIBUTABLE_STAGES = frozenset({
    "r33_serving",
    "r33_rank_pool",
    "model_serving_resolver",
    "l3_bundle_validation",
    "artifact_load",
})
# Unscored reasons in r33_serving_inputs.stale_inputs that come purely from upstream market bars.
_UPSTREAM_STALE_REASONS = frozenset({"stale", "no_bars", "bad_bar_date", "last_bar"})


def _result(status: str, reasons: list[str], evidence: dict[str, Any]) -> dict[str, Any]:
    if status not in VALID_STATUSES:
        raise ValueError(f"invalid_health_status:{status}")
    return {
        "status": status,
        "reasons": list(reasons),
        "evidence": evidence,
    }


def _reject_json_constant(token: str) -> None:
    raise ValueError(f"non_finite_json_constant:{token}")


def _is_hex_sha256(value: Any) -> bool:
    return isinstance(value, str) and _HEX64_RE.fullmatch(value) is not None


def _normalize_artifact_checksum(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    match = _ARTIFACT_CHECKSUM_RE.fullmatch(value.strip().lower())
    if match is None:
        return None
    return f"sha256:{match.group(1)}"


def _safe_digest(value: Any) -> str | None:
    try:
        return digest(value)
    except (TypeError, ValueError):
        return None


def _is_iso_date(value: Any) -> bool:
    return isinstance(value, str) and _ISO_DATE_RE.fullmatch(value) is not None


def _validate_step_states(step_states: Any, *, expected_value: str) -> tuple[bool, list[str], dict[str, Any]]:
    if not isinstance(step_states, dict):
        return False, ["step_states_invalid"], {"step_states_valid": False, "step_states": None}
    keys = set(step_states)
    expected_keys = set(STEPS)
    if keys != expected_keys:
        return (
            False,
            ["step_states_invalid"],
            {
                "step_states_valid": False,
                "missing_steps": sorted(expected_keys - keys),
                "unexpected_steps": sorted(keys - expected_keys),
            },
        )
    mismatched = {step: step_states[step] for step in STEPS if step_states[step] != expected_value}
    if mismatched:
        reason = "step_states_not_all_pending" if expected_value == "pending" else "step_states_not_all_done"
        return (
            False,
            [reason],
            {
                "step_states_valid": True,
                "expected_step_state": expected_value,
                "mismatched_steps": mismatched,
                "step_states": {step: step_states[step] for step in STEPS},
            },
        )
    return (
        True,
        [],
        {
            "step_states_valid": True,
            "expected_step_state": expected_value,
            "mismatched_steps": {},
            "step_states": {step: step_states[step] for step in STEPS},
        },
    )


def _extract_packet_model_order(packet: dict[str, Any]) -> tuple[list[str] | None, str | None]:
    ensemble = packet.get("ensemble")
    if not isinstance(ensemble, dict):
        return None, "packet_ensemble_missing"
    raw_order = ensemble.get("model_order")
    if (
        not isinstance(raw_order, list)
        or not raw_order
        or not all(isinstance(m, str) and m.strip() for m in raw_order)
        or len(set(raw_order)) != len(raw_order)
    ):
        return None, "packet_model_order_invalid"
    roster = packet.get("roster")
    if isinstance(roster, dict) and "model_order" in roster:
        if roster.get("model_order") != raw_order:
            return None, "packet_roster_model_order_mismatch"
    return list(raw_order), None


def _extract_packet_l3_identity(packet: dict[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    ensemble = packet.get("ensemble")
    if not isinstance(ensemble, dict):
        return None, "packet_ensemble_missing"
    if any(not isinstance(ensemble.get(k), str) or not ensemble[k].strip() for k in IDENTITY_KEYS):
        return None, "packet_ensemble_identity_invalid"
    expected = l3_identity(ensemble)
    ensemble_row = packet.get("ensemble_row")
    if ensemble_row is not None:
        if not isinstance(ensemble_row, dict) or any(ensemble_row.get(k) != ensemble[k] for k in IDENTITY_KEYS):
            return None, "packet_ensemble_row_identity_mismatch"
    return expected, None


def _extract_effective_signal_date(packet: dict[str, Any]) -> str | None:
    approval = packet.get("approval")
    if not isinstance(approval, dict):
        return None
    evidence = approval.get("approved_r33_cutover")
    if not isinstance(evidence, dict):
        return None
    first_night = evidence.get("first_night")
    if not isinstance(first_night, dict):
        return None
    eff = first_night.get("effective_signal_date")
    return eff if _is_iso_date(eff) else None


def h0(
    *,
    prepare_ok: bool,
    publisher_dry_run: dict[str, Any] | None,
    rebuilt_table_bytes: bytes | bytearray | None,
    sealed_table_bytes: bytes | bytearray | None,
    step_states: dict[str, str] | None,
) -> dict[str, Any]:
    """H0 (pre-write health check, SPEC §5 P2-H / TP §D).

    All four conditions must hold before any cutover write begins:
      1. ``prepare_ok`` is strictly ``True``.
      2. ``publisher_dry_run`` has ``status == "dry_run"`` and ``can_promote is True``.
      3. ``rebuilt_table_bytes`` and ``sealed_table_bytes`` are non-empty bytes and match byte-for-byte.
      4. ``step_states`` covers all 5 ``r33_switch.STEPS`` and every step is ``"pending"``.
    """
    reasons: list[str] = []
    evidence: dict[str, Any] = {"check": "h0"}

    # 1. prepare_ok
    prepare_passed = prepare_ok is True
    evidence["prepare_ok"] = prepare_passed
    if not prepare_passed:
        reasons.append("prepare_not_ok")

    # 2. publisher_dry_run
    if not isinstance(publisher_dry_run, dict):
        evidence["publisher_dry_run"] = {"present": False, "status": None, "can_promote": None}
        reasons.append("publisher_dry_run_missing")
    else:
        pub_status = publisher_dry_run.get("status")
        can_promote = publisher_dry_run.get("can_promote")
        evidence["publisher_dry_run"] = {
            "present": True,
            "status": pub_status,
            "can_promote": can_promote is True,
            "decision": publisher_dry_run.get("decision"),
        }
        if pub_status != "dry_run":
            reasons.append("publisher_dry_run_status_invalid")
        if can_promote is not True:
            reasons.append("publisher_dry_run_cannot_promote")

    # 3. serving table byte-for-byte equality
    rebuilt_ok = isinstance(rebuilt_table_bytes, (bytes, bytearray)) and len(rebuilt_table_bytes) > 0
    sealed_ok = isinstance(sealed_table_bytes, (bytes, bytearray)) and len(sealed_table_bytes) > 0
    if not (rebuilt_ok and sealed_ok):
        evidence["serving_table"] = {
            "rebuilt_present": rebuilt_ok,
            "sealed_present": sealed_ok,
            "bytes_match": False,
            "rebuilt_len": len(rebuilt_table_bytes) if isinstance(rebuilt_table_bytes, (bytes, bytearray)) else None,
            "sealed_len": len(sealed_table_bytes) if isinstance(sealed_table_bytes, (bytes, bytearray)) else None,
            "rebuilt_sha256": hashlib.sha256(bytes(rebuilt_table_bytes)).hexdigest() if rebuilt_ok else None,
            "sealed_sha256": hashlib.sha256(bytes(sealed_table_bytes)).hexdigest() if sealed_ok else None,
        }
        reasons.append("serving_table_bytes_missing")
    else:
        rebuilt_b = bytes(rebuilt_table_bytes)
        sealed_b = bytes(sealed_table_bytes)
        bytes_match = rebuilt_b == sealed_b
        evidence["serving_table"] = {
            "rebuilt_present": True,
            "sealed_present": True,
            "bytes_match": bytes_match,
            "rebuilt_len": len(rebuilt_b),
            "sealed_len": len(sealed_b),
            "rebuilt_sha256": hashlib.sha256(rebuilt_b).hexdigest(),
            "sealed_sha256": hashlib.sha256(sealed_b).hexdigest(),
        }
        if not bytes_match:
            reasons.append("serving_table_bytes_mismatch")

    # 4. step_states all pending
    steps_ok, step_reasons, step_evidence = _validate_step_states(step_states, expected_value="pending")
    evidence.update(step_evidence)
    if not steps_ok:
        reasons.extend(step_reasons)

    status = STATUS_PASS if not reasons else STATUS_FAIL_ATTRIBUTABLE
    return _result(status, reasons, evidence)


def h1(
    *,
    step_states: dict[str, str] | None,
    active_approval: dict[str, Any] | None,
    packet: dict[str, Any] | None,
    worker_merged_digest: str | None,
    resolver_checks: dict[str, Any] | None,
) -> dict[str, Any]:
    """H1 (immediate post-write health check, SPEC §5 P2-H / TP §D).

    All four conditions must hold immediately after the 5 cutover writes complete:
      1. ``step_states`` covers all 5 ``r33_switch.STEPS`` and every step is ``"done"``.
      2. ``active_approval`` (from ``verify_active_approval``) equals ``packet["approval"]``.
      3. ``worker_merged_digest`` equals ``digest(packet["approval"]["configuration"]["trading_config"])``.
      4. ``resolver_checks`` resolves every model in ``packet["ensemble"]["model_order"]`` as
         ``serving_eligible=True`` with matching artifact_id, version (when present), and checksum.
    """
    reasons: list[str] = []
    evidence: dict[str, Any] = {"check": "h1"}

    # 1. step_states all done
    steps_ok, step_reasons, step_evidence = _validate_step_states(step_states, expected_value="done")
    evidence.update(step_evidence)
    if not steps_ok:
        reasons.extend(step_reasons)

    # Validate packet structure
    if not isinstance(packet, dict):
        evidence["packet_valid"] = False
        reasons.append("invalid_packet")
        return _result(STATUS_FAIL_ATTRIBUTABLE, reasons, evidence)

    packet_approval = packet.get("approval")
    expected_approval_digest = _safe_digest(packet_approval) if isinstance(packet_approval, dict) else None
    granted_trading_config = (
        packet_approval.get("configuration", {}).get("trading_config")
        if isinstance(packet_approval, dict) and isinstance(packet_approval.get("configuration"), dict)
        else None
    )
    expected_merged_digest = _safe_digest(granted_trading_config) if isinstance(granted_trading_config, dict) else None
    expected_model_order, order_err = _extract_packet_model_order(packet)
    base_artifacts = (
        packet.get("ensemble", {}).get("base_artifacts")
        if isinstance(packet.get("ensemble"), dict)
        else None
    )
    packet_errors: list[str] = []
    if expected_approval_digest is None:
        packet_errors.append("packet_approval_invalid")
    if expected_merged_digest is None:
        packet_errors.append("packet_trading_config_invalid")
    if order_err is not None:
        packet_errors.append(order_err)
    if not isinstance(base_artifacts, dict) or (
        expected_model_order is not None and set(base_artifacts) != set(expected_model_order)
    ):
        packet_errors.append("packet_base_artifacts_invalid")

    evidence["packet_valid"] = not packet_errors
    if packet_errors:
        evidence["packet_errors"] = packet_errors
        reasons.append("invalid_packet")
        return _result(STATUS_FAIL_ATTRIBUTABLE, reasons, evidence)

    assert expected_model_order is not None
    assert isinstance(base_artifacts, dict)

    # 2. verify_active_approval == new grant
    if not isinstance(active_approval, dict):
        evidence["active_approval"] = {
            "present": False,
            "actual_digest": None,
            "expected_digest": expected_approval_digest,
            "match": False,
        }
        reasons.append("active_approval_missing")
    else:
        actual_approval_digest = _safe_digest(active_approval)
        approval_match = actual_approval_digest is not None and actual_approval_digest == expected_approval_digest
        evidence["active_approval"] = {
            "present": True,
            "actual_digest": actual_approval_digest,
            "expected_digest": expected_approval_digest,
            "match": approval_match,
        }
        if not approval_match:
            reasons.append("active_approval_mismatch")

    # 3. worker_merged_digest == grant trading_config digest
    digest_valid = _is_hex_sha256(worker_merged_digest)
    digest_match = digest_valid and worker_merged_digest == expected_merged_digest
    evidence["worker_merged_digest"] = {
        "actual": worker_merged_digest if isinstance(worker_merged_digest, str) else None,
        "expected": expected_merged_digest,
        "valid_format": digest_valid,
        "match": digest_match,
    }
    if not digest_valid:
        reasons.append("worker_merged_digest_invalid")
    elif not digest_match:
        reasons.append("worker_merged_digest_mismatch")

    # 4. resolver_checks: resolves every model in model_order with matching checksum & artifact identity
    if not isinstance(resolver_checks, dict):
        evidence["resolver"] = {"present": False, "expected_models": expected_model_order}
        reasons.append("resolver_checks_missing")
    else:
        resolved_order_mismatch = False
        if "models" in resolver_checks and isinstance(resolver_checks["models"], dict):
            resolved_models = resolver_checks["models"]
            if "model_order" in resolver_checks:
                raw_res_order = resolver_checks["model_order"]
                if not isinstance(raw_res_order, (list, tuple)) or list(raw_res_order) != expected_model_order:
                    resolved_order_mismatch = True
        else:
            resolved_models = resolver_checks

        missing_models = sorted(set(expected_model_order) - set(resolved_models))
        unexpected_models = sorted(set(resolved_models) - set(expected_model_order))
        ineligible_models: dict[str, Any] = {}
        artifact_id_mismatches: dict[str, dict[str, Any]] = {}
        version_mismatches: dict[str, dict[str, Any]] = {}
        checksum_mismatches: dict[str, dict[str, Any]] = {}

        for model_name in expected_model_order:
            if model_name not in resolved_models:
                continue
            entry = resolved_models[model_name]
            expected_base = base_artifacts.get(model_name)
            if not isinstance(entry, dict) or not isinstance(expected_base, dict):
                ineligible_models[model_name] = "invalid_entry"
                continue

            eligible = entry.get("serving_eligible") is True
            block_reason = entry.get("serving_block_reason")
            entry_status = entry.get("status")
            status_ok = entry_status is None or entry_status == "active"
            if not eligible or block_reason is not None or not status_ok:
                ineligible_models[model_name] = {
                    "serving_eligible": entry.get("serving_eligible"),
                    "serving_block_reason": block_reason,
                    "status": entry_status,
                }

            expected_id = expected_base.get("artifact_id")
            has_serving_id = "serving_artifact_id" in entry
            has_plain_id = "artifact_id" in entry
            if has_serving_id and has_plain_id and entry["serving_artifact_id"] != entry["artifact_id"]:
                artifact_id_mismatches[model_name] = {
                    "expected": expected_id,
                    "serving_artifact_id": entry["serving_artifact_id"],
                    "artifact_id": entry["artifact_id"],
                }
            else:
                actual_id = entry.get("serving_artifact_id") if has_serving_id else entry.get("artifact_id")
                if not isinstance(expected_id, str) or not expected_id or actual_id != expected_id:
                    artifact_id_mismatches[model_name] = {
                        "expected": expected_id,
                        "actual": actual_id,
                    }

            expected_version = expected_base.get("version")
            if expected_version is not None and "version" in entry and entry.get("version") != expected_version:
                version_mismatches[model_name] = {
                    "expected": expected_version,
                    "actual": entry.get("version"),
                }

            expected_cs = _normalize_artifact_checksum(expected_base.get("checksum"))
            actual_cs = _normalize_artifact_checksum(entry.get("checksum"))
            if expected_cs is None or actual_cs is None or actual_cs != expected_cs:
                checksum_mismatches[model_name] = {
                    "expected": expected_base.get("checksum"),
                    "actual": entry.get("checksum"),
                }

        evidence["resolver"] = {
            "present": True,
            "expected_models": expected_model_order,
            "model_order_mismatch": resolved_order_mismatch,
            "missing_models": missing_models,
            "unexpected_models": unexpected_models,
            "ineligible_models": ineligible_models,
            "artifact_id_mismatches": artifact_id_mismatches,
            "version_mismatches": version_mismatches,
            "checksum_mismatches": checksum_mismatches,
        }

        if resolved_order_mismatch:
            reasons.append("resolver_model_order_mismatch")
        if missing_models:
            reasons.append("resolver_models_missing")
        if unexpected_models:
            reasons.append("resolver_unexpected_models")
        if ineligible_models:
            reasons.append("resolver_model_not_serving_eligible")
        if artifact_id_mismatches:
            reasons.append("resolver_artifact_id_mismatch")
        if version_mismatches:
            reasons.append("resolver_version_mismatch")
        if checksum_mismatches:
            reasons.append("resolver_checksum_mismatch")

    status = STATUS_PASS if not reasons else STATUS_FAIL_ATTRIBUTABLE
    return _result(status, reasons, evidence)


def _parse_coverage_rows(
    coverage_rows: Any,
    *,
    effective_signal_date: str | None,
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Extract the latest valid post-cutover ``r33-serving-coverage-v1`` meta dict."""
    diag: dict[str, Any] = {
        "total_rows": 0,
        "ignored_other_cron_rows": 0,
        "malformed_rows": 0,
        "pre_cutover_rows": 0,
        "post_cutover_rows": 0,
    }
    if coverage_rows is None:
        return None, diag
    if not isinstance(coverage_rows, (list, tuple)):
        diag["malformed_rows"] = 1
        return None, diag

    diag["total_rows"] = len(coverage_rows)
    candidates: list[tuple[tuple[str, str, int], dict[str, Any]]] = []

    for idx, row in enumerate(coverage_rows):
        if not isinstance(row, dict):
            diag["malformed_rows"] += 1
            continue

        # Accept either a system_logs row or a pre-parsed r33-serving-coverage-v1 meta dict.
        if "cron_name" in row or "meta" in row:
            cron_name = row.get("cron_name")
            if cron_name is not None and cron_name != COVERAGE_LOG_CRON:
                diag["ignored_other_cron_rows"] += 1
                continue
            raw_meta = row.get("meta")
            if isinstance(raw_meta, str):
                try:
                    meta = json.loads(raw_meta, parse_constant=_reject_json_constant)
                except (ValueError, json.JSONDecodeError):
                    diag["malformed_rows"] += 1
                    continue
            elif isinstance(raw_meta, dict):
                meta = raw_meta
            else:
                diag["malformed_rows"] += 1
                continue
            created_at = str(row.get("created_at") or "")
        else:
            meta = row
            created_at = ""

        if not isinstance(meta, dict) or meta.get("schema_version") != COVERAGE_SCHEMA:
            diag["malformed_rows"] += 1
            continue

        signal_date = meta.get("signal_date")
        if not _is_iso_date(signal_date):
            diag["malformed_rows"] += 1
            continue

        if effective_signal_date is not None and signal_date < effective_signal_date:
            diag["pre_cutover_rows"] += 1
            continue

        diag["post_cutover_rows"] += 1
        candidates.append(((signal_date, created_at, idx), meta))

    if not candidates:
        return None, diag

    candidates.sort(key=lambda item: item[0])
    return candidates[-1][1], diag


def _parse_plan_head(plan_head: Any) -> tuple[dict[str, Any] | None, str | None]:
    """Unwrap an L4 plan head (parsed plan dict or ``l4_portfolio_plans_v1`` row)."""
    if plan_head is None:
        return None, "missing"
    if not isinstance(plan_head, dict):
        return None, "malformed"

    if "l3_identity" in plan_head:
        return plan_head, None

    payload_json = plan_head.get("payload_json")
    if isinstance(payload_json, dict):
        merged = {**plan_head, **payload_json}
        return merged, None
    if isinstance(payload_json, str):
        try:
            parsed = json.loads(payload_json, parse_constant=_reject_json_constant)
        except (ValueError, json.JSONDecodeError):
            return None, "malformed_payload_json"
        if not isinstance(parsed, dict):
            return None, "malformed_payload_json"
        return {**plan_head, **parsed}, None

    return plan_head, None


def _normalize_pipeline_status(pipeline_status: Any) -> dict[str, Any]:
    if pipeline_status is None:
        return {
            "raw_status": None,
            "category": "wait",
            "error": None,
            "stage": None,
            "run_date": None,
            "attributable_to_bundle": None,
            "text_blob": "",
        }
    if isinstance(pipeline_status, str):
        raw = pipeline_status.strip().lower()
        return _classify_pipeline_dict({"status": raw})
    if isinstance(pipeline_status, dict):
        return _classify_pipeline_dict(pipeline_status)
    return {
        "raw_status": None,
        "category": "invalid",
        "error": None,
        "stage": None,
        "run_date": None,
        "attributable_to_bundle": None,
        "text_blob": "",
    }


def _classify_pipeline_dict(ps: dict[str, Any]) -> dict[str, Any]:
    raw_status = str(ps.get("status") or "").strip().lower() or None
    if raw_status in _PIPELINE_SUCCESS_STATUSES:
        category = "success"
    elif raw_status in _PIPELINE_FAILURE_STATUSES:
        category = "failed"
    elif raw_status is None or raw_status in _PIPELINE_WAIT_STATUSES:
        category = "wait"
    else:
        category = "unknown"

    parts: list[str] = []
    for key in ("error", "error_code", "reason", "summary"):
        val = ps.get(key)
        if isinstance(val, str) and val.strip():
            parts.append(val.strip())
    details = ps.get("details")
    if isinstance(details, (list, tuple)):
        for item in details:
            if isinstance(item, str) and item.strip():
                parts.append(item.strip())
    text_blob = " | ".join(parts)

    stage = ps.get("failed_stage") or ps.get("stage")
    stage_norm = str(stage).strip().lower() if isinstance(stage, str) and stage.strip() else None

    run_date = ps.get("run_date") or ps.get("signal_date")
    run_date_norm = run_date if _is_iso_date(run_date) else None

    explicit_attr = ps.get("attributable_to_bundle")
    attr_flag = explicit_attr if isinstance(explicit_attr, bool) else None

    return {
        "raw_status": raw_status,
        "category": category,
        "error": ps.get("error") or ps.get("error_code") or ps.get("reason"),
        "stage": stage_norm,
        "run_date": run_date_norm,
        "attributable_to_bundle": attr_flag,
        "text_blob": text_blob,
    }


def _is_pipeline_failure_attributable(ps_info: dict[str, Any]) -> tuple[bool, str | None]:
    """Determine if a pipeline failure without coverage can be positively attributed to the new bundle."""
    if ps_info["attributable_to_bundle"] is True:
        return True, "explicit_attributable_flag"
    if ps_info["attributable_to_bundle"] is False:
        return False, "explicit_non_attributable_flag"

    lowered = ps_info["text_blob"].lower()
    for token in _ATTRIBUTABLE_ERROR_TOKENS:
        if token in lowered:
            return True, f"error_token:{token}"

    if ps_info["stage"] in _ATTRIBUTABLE_STAGES:
        return True, f"stage:{ps_info['stage']}"

    return False, None


def _is_pure_upstream_data_outage(meta: dict[str, Any]) -> tuple[bool, str | None]:
    """Detect when a coverage outage is clearly upstream data/screener failure, not the new bundle.

    Cases:
      1. ``pool_rows == 0`` (screener / upstream pool completely empty).
      2. ``pool_rows > 0`` and ``pool_scored_rows == 0``, with NO ``model_errors_by_model``
         and EVERY unscored row attributed exclusively to upstream bar staleness
         (``stale`` / ``no_bars`` / ``bad_bar_date`` / ``last_bar``).
    """
    pool_rows = meta.get("pool_rows")
    if type(pool_rows) is int and pool_rows == 0:
        return True, "empty_serving_pool"

    pool_scored_rows = meta.get("pool_scored_rows")
    unscored_by_reason = meta.get("unscored_by_reason")
    model_errors_by_model = meta.get("model_errors_by_model")
    if (
        type(pool_rows) is int
        and pool_rows > 0
        and type(pool_scored_rows) is int
        and pool_scored_rows == 0
        and isinstance(unscored_by_reason, dict)
        and unscored_by_reason
        and all(
            isinstance(k, str) and (k in _UPSTREAM_STALE_REASONS or k.startswith("last_bar"))
            for k in unscored_by_reason
        )
        and (not isinstance(model_errors_by_model, dict) or not any(model_errors_by_model.values()))
    ):
        return True, "all_pool_rows_stale_upstream_bars"

    return False, None


def _validate_wait_budget(
    *,
    max_wait_trading_days: int | None,
    waited_trading_days: int | None,
) -> dict[str, Any]:
    if max_wait_trading_days is not None:
        if type(max_wait_trading_days) is not int or max_wait_trading_days < 1:
            raise ValueError("h2_max_wait_trading_days_invalid")
    if waited_trading_days is not None:
        if max_wait_trading_days is None:
            raise ValueError("h2_max_wait_trading_days_required")
        if type(waited_trading_days) is not int or waited_trading_days < 0:
            raise ValueError("h2_waited_trading_days_invalid")
    if max_wait_trading_days is None:
        return {
            "max_wait_trading_days": None,
            "waited_trading_days": None,
            "remaining_wait_trading_days": None,
            "wait_budget_exceeded": None,
        }
    if waited_trading_days is None:
        return {
            "max_wait_trading_days": max_wait_trading_days,
            "waited_trading_days": None,
            "remaining_wait_trading_days": None,
            "wait_budget_exceeded": None,
        }
    exceeded = waited_trading_days >= max_wait_trading_days
    return {
        "max_wait_trading_days": max_wait_trading_days,
        "waited_trading_days": waited_trading_days,
        "remaining_wait_trading_days": max(0, max_wait_trading_days - waited_trading_days),
        "wait_budget_exceeded": exceeded,
    }


def _apply_wait_budget(
    status: str,
    reasons: list[str],
    evidence: dict[str, Any],
    budget: dict[str, Any],
) -> dict[str, Any]:
    """Escalate wait/inconclusive when trading-day wait budget is exhausted (never triggers rollback)."""
    evidence["wait_budget"] = budget
    if budget["wait_budget_exceeded"] is True and status in (STATUS_WAIT, STATUS_INCONCLUSIVE):
        if "max_wait_trading_days_exceeded" not in reasons:
            reasons.append("max_wait_trading_days_exceeded")
        return _result(STATUS_INCONCLUSIVE, reasons, evidence)
    return _result(status, reasons, evidence)


def h2(
    *,
    coverage_rows: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None,
    plan_head: dict[str, Any] | None,
    packet: dict[str, Any] | None,
    is_trading_day: bool,
    pipeline_status: dict[str, Any] | str | None,
    max_wait_trading_days: int | None = None,
    waited_trading_days: int | None = None,
) -> dict[str, Any]:
    """H2 (post-pipeline health check, SPEC §5 P2-H / TP §D / Wei 12/05 #6).

    Five structural conditions on post-cutover ``r33-serving-coverage`` + L4 ``plan_head``:
      1. ``models_fully_missing`` is empty.
      2. ``day_aborted`` is ``False``.
      3. ``set(by_model.keys()) == set(model_order)`` (keys match; ``write_coverage_log``
         serializes JSON with ``sort_keys=True``).
      4. ``set(uninformative_models) & set(model_order) == set()``.
      5. L4 ``plan_head``'s ``l3_identity`` equals the new pointer ``l3_identity``.

    ``max_wait_trading_days`` (policy-owned, Q3) and ``waited_trading_days`` are optional
    keyword parameters with no hardcoded numeric default in code.
    """
    budget = _validate_wait_budget(
        max_wait_trading_days=max_wait_trading_days,
        waited_trading_days=waited_trading_days,
    )
    evidence: dict[str, Any] = {"check": "h2", "is_trading_day": is_trading_day, "wait_budget": budget}

    # Non-trading day -> wait immediately (market closed / holiday).
    if type(is_trading_day) is not bool:
        return _result(STATUS_INCONCLUSIVE, ["invalid_is_trading_day"], evidence)
    if is_trading_day is False:
        return _result(STATUS_WAIT, ["non_trading_day"], evidence)

    # Validate packet inputs.
    if not isinstance(packet, dict):
        evidence["packet_valid"] = False
        return _result(STATUS_INCONCLUSIVE, ["invalid_packet"], evidence)

    expected_model_order, order_err = _extract_packet_model_order(packet)
    expected_l3_identity, id_err = _extract_packet_l3_identity(packet)
    effective_signal_date = _extract_effective_signal_date(packet)
    evidence["effective_signal_date"] = effective_signal_date

    if order_err is not None or id_err is not None or expected_model_order is None or expected_l3_identity is None:
        evidence["packet_valid"] = False
        evidence["packet_errors"] = [e for e in (order_err, id_err) if e is not None]
        return _result(STATUS_INCONCLUSIVE, ["invalid_packet"], evidence)

    evidence["packet_valid"] = True
    evidence["expected_model_order"] = expected_model_order
    evidence["expected_l3_identity"] = expected_l3_identity

    # Parse inputs.
    ps_info = _normalize_pipeline_status(pipeline_status)
    evidence["pipeline_status"] = {
        "raw_status": ps_info["raw_status"],
        "category": ps_info["category"],
        "stage": ps_info["stage"],
        "run_date": ps_info["run_date"],
        "error": ps_info["error"],
        "attributable_to_bundle": ps_info["attributable_to_bundle"],
    }

    coverage_meta, cov_diag = _parse_coverage_rows(
        coverage_rows,
        effective_signal_date=effective_signal_date,
    )
    evidence["coverage_scan"] = cov_diag

    parsed_plan, plan_parse_err = _parse_plan_head(plan_head)
    plan_signal_date = parsed_plan.get("signal_date") if isinstance(parsed_plan, dict) else None
    plan_l3_identity = parsed_plan.get("l3_identity") if isinstance(parsed_plan, dict) else None
    plan_is_pre_cutover = (
        effective_signal_date is not None
        and _is_iso_date(plan_signal_date)
        and plan_signal_date < effective_signal_date
    )
    evidence["plan_head"] = {
        "present": parsed_plan is not None,
        "parse_error": plan_parse_err,
        "signal_date": plan_signal_date,
        "pre_cutover": plan_is_pre_cutover,
        "l3_identity": plan_l3_identity,
        "l3_identity_match": (
            isinstance(plan_l3_identity, dict)
            and plan_l3_identity == expected_l3_identity
            and not plan_is_pre_cutover
        ),
    }

    # Case 1: No post-cutover coverage row yet.
    if coverage_meta is None:
        # Even without coverage, if a post-cutover L4 plan was already published with WRONG l3_identity,
        # that is directly attributable to the cutover / serving resolution.
        if (
            parsed_plan is not None
            and not plan_is_pre_cutover
            and plan_l3_identity is not None
            and plan_l3_identity != expected_l3_identity
        ):
            return _result(
                STATUS_FAIL_ATTRIBUTABLE,
                ["plan_head_l3_identity_mismatch", "coverage_row_missing"],
                evidence,
            )

        if ps_info["category"] == "failed":
            is_attr, attr_basis = _is_pipeline_failure_attributable(ps_info)
            evidence["attribution"] = {"attributable": is_attr, "basis": attr_basis}
            if is_attr:
                return _result(STATUS_FAIL_ATTRIBUTABLE, ["pipeline_failed_attributable"], evidence)
            return _apply_wait_budget(STATUS_INCONCLUSIVE, ["pipeline_failed_unrelated"], evidence, budget)

        if ps_info["category"] == "wait" or (
            effective_signal_date is not None
            and ps_info["run_date"] is not None
            and ps_info["run_date"] < effective_signal_date
        ):
            return _apply_wait_budget(STATUS_WAIT, ["pipeline_not_completed"], evidence, budget)

        if cov_diag["malformed_rows"] > 0:
            return _apply_wait_budget(STATUS_INCONCLUSIVE, ["coverage_row_malformed"], evidence, budget)

        if ps_info["category"] == "success":
            # Pipeline succeeded without writing r33-serving-coverage (e.g., ops system_logs write
            # failed silently per r33_serving_inputs.write_coverage_log, or coverage missing).
            # Cannot verify pass; without positive defect proof, classify inconclusive per Wei #6.
            return _apply_wait_budget(STATUS_INCONCLUSIVE, ["coverage_row_missing"], evidence, budget)

        return _apply_wait_budget(STATUS_INCONCLUSIVE, ["pipeline_status_unknown"], evidence, budget)

    # Case 2: Post-cutover r33-serving-coverage row IS present -> evaluate all 5 conditions.
    cov_signal_date = coverage_meta["signal_date"]
    models_fully_missing = coverage_meta.get("models_fully_missing")
    day_aborted = coverage_meta.get("day_aborted")
    by_model = coverage_meta.get("by_model")
    uninformative_models = coverage_meta.get("uninformative_models")

    pure_upstream_outage, upstream_basis = _is_pure_upstream_data_outage(coverage_meta)

    attributable_reasons: list[str] = []
    inconclusive_reasons: list[str] = []

    # Condition 1: models_fully_missing is empty
    if not isinstance(models_fully_missing, list):
        inconclusive_reasons.append("coverage_models_fully_missing_malformed")
    elif models_fully_missing:
        if pure_upstream_outage:
            inconclusive_reasons.append(f"upstream_data_outage:{upstream_basis}")
        else:
            attributable_reasons.append("models_fully_missing")

    # Condition 2: day_aborted is False
    if type(day_aborted) is not bool:
        inconclusive_reasons.append("coverage_day_aborted_malformed")
    elif day_aborted is not False:
        if pure_upstream_outage:
            if not any(r.startswith("upstream_data_outage:") for r in inconclusive_reasons):
                inconclusive_reasons.append(f"upstream_data_outage:{upstream_basis}")
        else:
            attributable_reasons.append("day_aborted")

    # Condition 3: set(by_model.keys()) == set(model_order)
    expected_set = set(expected_model_order)
    missing_in_by_model: list[str] = []
    unexpected_in_by_model: list[str] = []
    if not isinstance(by_model, dict):
        attributable_reasons.append("by_model_keys_mismatch")
    else:
        actual_keys = set(by_model)
        missing_in_by_model = sorted(expected_set - actual_keys)
        unexpected_in_by_model = sorted(actual_keys - expected_set)
        if missing_in_by_model or unexpected_in_by_model:
            attributable_reasons.append("by_model_keys_mismatch")

    # Condition 4: uninformative_models ∩ model_order == ∅
    uninformative_in_roster: list[str] = []
    if not isinstance(uninformative_models, list):
        inconclusive_reasons.append("coverage_uninformative_models_malformed")
    else:
        uninformative_in_roster = sorted(set(uninformative_models) & expected_set)
        if uninformative_in_roster:
            attributable_reasons.append("uninformative_models_in_roster")

    evidence["coverage"] = {
        "signal_date": cov_signal_date,
        "screener_run_id": coverage_meta.get("screener_run_id"),
        "models_fully_missing": models_fully_missing,
        "day_aborted": day_aborted,
        "by_model_keys": sorted(by_model) if isinstance(by_model, dict) else None,
        "missing_in_by_model": missing_in_by_model,
        "unexpected_in_by_model": unexpected_in_by_model,
        "uninformative_models": uninformative_models,
        "uninformative_in_roster": uninformative_in_roster,
        "pool_rows": coverage_meta.get("pool_rows"),
        "pool_scored_rows": coverage_meta.get("pool_scored_rows"),
        "pure_upstream_outage": pure_upstream_outage,
        "upstream_outage_basis": upstream_basis,
    }

    # Condition 5: L4 plan head l3_identity == new pointer
    plan_older_than_coverage = (
        _is_iso_date(plan_signal_date) and plan_signal_date < cov_signal_date
    )
    plan_stale = plan_is_pre_cutover or plan_older_than_coverage
    evidence["plan_head"]["older_than_coverage"] = plan_older_than_coverage
    evidence["plan_head"]["stale"] = plan_stale

    plan_missing_or_stale = parsed_plan is None or plan_parse_err is not None or plan_stale
    if not plan_missing_or_stale:
        if not isinstance(plan_l3_identity, dict) or plan_l3_identity != expected_l3_identity:
            attributable_reasons.append("plan_head_l3_identity_mismatch")

    # Any directly attributable defect on Conditions 1-5 immediately triggers fail_attributable.
    if attributable_reasons:
        return _result(STATUS_FAIL_ATTRIBUTABLE, attributable_reasons, evidence)

    # Pure upstream outage or malformed coverage fields -> inconclusive (Wei #6: no rollback).
    if inconclusive_reasons:
        return _apply_wait_budget(STATUS_INCONCLUSIVE, inconclusive_reasons, evidence, budget)

    # Check pipeline completion and Condition 5 when plan_head is missing/stale.
    if ps_info["category"] == "failed":
        is_attr, attr_basis = _is_pipeline_failure_attributable(ps_info)
        evidence["attribution"] = {"attributable": is_attr, "basis": attr_basis}
        if is_attr:
            return _result(STATUS_FAIL_ATTRIBUTABLE, ["pipeline_failed_attributable"], evidence)
        return _apply_wait_budget(STATUS_INCONCLUSIVE, ["pipeline_failed_unrelated"], evidence, budget)

    if ps_info["category"] == "wait":
        return _apply_wait_budget(STATUS_WAIT, ["pipeline_not_completed"], evidence, budget)

    if ps_info["category"] != "success":
        return _apply_wait_budget(STATUS_INCONCLUSIVE, ["pipeline_status_unknown"], evidence, budget)

    if plan_missing_or_stale:
        reason = (
            "plan_head_missing"
            if plan_parse_err == "missing"
            else "plan_head_malformed"
            if plan_parse_err is not None
            else "plan_head_stale"
            if plan_stale
            else "plan_head_missing"
        )
        return _result(STATUS_FAIL_ATTRIBUTABLE, [reason], evidence)

    return _result(STATUS_PASS, [], evidence)
