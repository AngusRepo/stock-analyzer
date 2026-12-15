"""External producer (Colab) request, heartbeat, and D11 rollback helpers.

Shared by walk_forward, retrain_trigger, oof_continuation, oof_materialize_job_main,
and the D11 rollback CLI. Never imports modal_client or logs bucket names/secrets.
"""
from __future__ import annotations

from datetime import date, datetime, timezone
import hashlib
import json
from typing import Any, Literal

ProducerMode = Literal["modal", "colab"]
VALID_PRODUCER_MODES: tuple[str, ...] = ("modal", "colab")
EXTERNAL_HEARTBEAT_MAX_AGE_SECONDS = 30 * 60


def validate_producer_mode(value: Any, *, field_name: str = "producer") -> ProducerMode:
    """Fail-closed validation for producer selector parameters."""
    if not isinstance(value, str):
        raise ValueError(f"{field_name}_invalid:{value!r}")
    normalized = value.strip().lower()
    if normalized not in VALID_PRODUCER_MODES:
        raise ValueError(f"{field_name}_invalid:{value!r}")
    return normalized  # type: ignore[return-value]


def validate_cohort_id(cohort_id: str) -> str:
    normalized = str(cohort_id or "").strip()
    if not normalized or any(token in normalized for token in ("/", "\\", "..")):
        raise ValueError("external_producer_cohort_id_invalid")
    return normalized


def oof_request_path(cohort_id: str) -> str:
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/oof_request.json"


def oof_dispatch_path(cohort_id: str) -> str:
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/dispatch.json"


def oof_manifest_path(cohort_id: str) -> str:
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/manifest.json"


def external_heartbeat_path(cohort_id: str) -> str:
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/external_heartbeat.json"


def full_fit_request_path(cohort_id: str) -> str:
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/full_fit_request.json"


def full_fit_receipt_path(cohort_id: str, knowledge_cutoff_date: str) -> str:
    cutoff = _validate_iso_date(knowledge_cutoff_date)
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/full_fit/{cutoff}.json"


def full_fit_terminal_path(cohort_id: str, knowledge_cutoff_date: str, run_id: str) -> str:
    cutoff = _validate_iso_date(knowledge_cutoff_date)
    rid = str(run_id or "").strip()
    if not rid or any(token in rid for token in ("/", "\\", "..")):
        raise ValueError("external_producer_run_id_invalid")
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/full_fit/{cutoff}.{rid}.terminal.json"


def _validate_iso_date(value: str) -> str:
    normalized = str(value or "").strip()[:10]
    try:
        parsed = date.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError(f"external_producer_date_invalid:{value!r}") from exc
    if parsed.isoformat() != normalized:
        raise ValueError(f"external_producer_date_invalid:{value!r}")
    return normalized


def canonical_request_json(payload: dict[str, Any]) -> str:
    """Canonical JSON encoding of a request payload excluding request_sha256."""
    unsigned = {key: value for key, value in payload.items() if key != "request_sha256"}
    return json.dumps(unsigned, sort_keys=True, allow_nan=False)


def compute_request_sha256(payload: dict[str, Any]) -> str:
    """Deterministic SHA-256 over canonical_request_json(payload)."""
    return hashlib.sha256(canonical_request_json(payload).encode("utf-8")).hexdigest()


def build_external_request_document(payload: dict[str, Any]) -> tuple[dict[str, Any], str]:
    """Attach deterministic request_sha256 without mutating the caller's payload."""
    unsigned = {key: value for key, value in payload.items() if key != "request_sha256"}
    request_sha256 = compute_request_sha256(unsigned)
    return {**unsigned, "request_sha256": request_sha256}, request_sha256


def write_once_external_request(
    bucket: Any,
    path: str,
    payload: dict[str, Any],
) -> tuple[dict[str, Any], str, bool]:
    """Write an immutable external request JSON once.

    Idempotent when an existing object has the exact same request_sha256 and
    recomputed canonical hash; fails closed with ValueError on mismatch or
    unreadable content.
    """
    from google.api_core.exceptions import PreconditionFailed

    document, request_sha256 = build_external_request_document(payload)
    serialized = json.dumps(document, sort_keys=True, allow_nan=False)
    blob = bucket.blob(path)
    created = False
    if not blob.exists():
        try:
            blob.upload_from_string(
                serialized,
                content_type="application/json",
                if_generation_match=0,
            )
            created = True
        except PreconditionFailed:
            created = False
    if not created:
        try:
            existing = json.loads(blob.download_as_text())
        except Exception as exc:
            raise ValueError(f"external_request_corrupt:{path}") from exc
        if not isinstance(existing, dict):
            raise ValueError(f"external_request_corrupt:{path}")
        existing_sha = str(existing.get("request_sha256") or "")
        try:
            recomputed_sha = compute_request_sha256(existing)
        except Exception as exc:
            raise ValueError(f"external_request_corrupt:{path}") from exc
        if existing_sha != request_sha256 or recomputed_sha != request_sha256:
            raise ValueError(
                f"external_request_conflict:{path}:expected={request_sha256}:actual={existing_sha or recomputed_sha}"
            )
        return existing, request_sha256, False
    return document, request_sha256, True


def _parse_iso_utc(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def inspect_external_heartbeat(
    bucket: Any,
    cohort_id: str,
    *,
    max_age_seconds: int = EXTERNAL_HEARTBEAT_MAX_AGE_SECONDS,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Read Mac external runner heartbeat and detect missing/stale (>30 min) state."""
    path = external_heartbeat_path(cohort_id)
    now_utc = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    blob = bucket.blob(path)
    if not blob.exists():
        return {
            "present": False,
            "stale": True,
            "reason": "external_heartbeat_missing",
            "heartbeat_path": path,
            "updated_at": None,
            "age_seconds": None,
            "max_age_seconds": max_age_seconds,
        }
    try:
        payload = json.loads(blob.download_as_text())
    except Exception:
        return {
            "present": True,
            "stale": True,
            "reason": "external_heartbeat_unreadable",
            "heartbeat_path": path,
            "updated_at": None,
            "age_seconds": None,
            "max_age_seconds": max_age_seconds,
        }
    if not isinstance(payload, dict):
        return {
            "present": True,
            "stale": True,
            "reason": "external_heartbeat_unreadable",
            "heartbeat_path": path,
            "updated_at": None,
            "age_seconds": None,
            "max_age_seconds": max_age_seconds,
        }
    raw_ts = payload.get("updated_at") or payload.get("heartbeat_at") or payload.get("timestamp")
    parsed_ts = _parse_iso_utc(raw_ts)
    if parsed_ts is None:
        return {
            "present": True,
            "stale": True,
            "reason": "external_heartbeat_timestamp_invalid",
            "heartbeat_path": path,
            "updated_at": raw_ts if isinstance(raw_ts, str) else None,
            "age_seconds": None,
            "max_age_seconds": max_age_seconds,
        }
    age_seconds = max(0.0, (now_utc - parsed_ts).total_seconds())
    stale = age_seconds > float(max_age_seconds)
    return {
        "present": True,
        "stale": stale,
        "reason": "external_heartbeat_stale" if stale else "external_heartbeat_fresh",
        "heartbeat_path": path,
        "updated_at": parsed_ts.isoformat(),
        "age_seconds": round(age_seconds, 1),
        "max_age_seconds": max_age_seconds,
        **({"stage": payload.get("stage")} if payload.get("stage") else {}),
    }


def abandon_external_oof_dispatch(
    bucket: Any,
    *,
    cohort_id: str,
    reason: str,
    apply: bool = False,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Mark an external OOF dispatch.json as external_abandoned (D11 rollback)."""
    cid = validate_cohort_id(cohort_id)
    cleaned_reason = str(reason or "").strip()
    if not cleaned_reason:
        raise ValueError("external_abandon_reason_required")

    manifest_blob = bucket.blob(oof_manifest_path(cid))
    if manifest_blob.exists():
        try:
            manifest = json.loads(manifest_blob.download_as_text())
        except Exception as exc:
            raise ValueError("external_abandon_manifest_unreadable") from exc
        if isinstance(manifest, dict) and manifest.get("status") == "ready":
            raise ValueError("external_abandon_manifest_already_ready")

    dispatch_path = oof_dispatch_path(cid)
    dispatch_blob = bucket.blob(dispatch_path)
    if not dispatch_blob.exists():
        raise ValueError("external_abandon_dispatch_missing")
    dispatch = json.loads(dispatch_blob.download_as_text())
    if not isinstance(dispatch, dict):
        raise ValueError("external_abandon_dispatch_corrupt")
    if str(dispatch.get("producer") or "").strip().lower() != "colab" or dispatch.get("function_call_id"):
        raise ValueError("external_abandon_not_external_producer")
    current_status = str(dispatch.get("status") or "").strip()
    if current_status != "external_requested":
        raise ValueError(f"external_abandon_invalid_status:{current_status or 'missing'}")

    now_iso = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()
    updated = {
        **dispatch,
        "status": "external_abandoned",
        "previous_status": current_status,
        "abandoned_at": now_iso,
        "abandoned_reason": cleaned_reason,
    }
    if apply:
        dispatch_blob.upload_from_string(
            json.dumps(updated, sort_keys=True),
            content_type="application/json",
        )
    return {
        "status": "abandoned" if apply else "dry_run",
        "applied": bool(apply),
        "target": "oof",
        "cohort_id": cid,
        "path": dispatch_path,
        "previous_status": current_status,
        "next_status": "external_abandoned",
        "producer": "colab",
        "request_sha256": dispatch.get("request_sha256"),
        "abandoned_at": now_iso,
        "abandoned_reason": cleaned_reason,
    }


def abandon_external_full_fit_receipt(
    bucket: Any,
    *,
    cohort_id: str,
    cutoff: str,
    reason: str,
    expected_run_id: str | None = None,
    apply: bool = False,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Mark an external full-fit receipt as external_abandoned (D11 rollback)."""
    cid = validate_cohort_id(cohort_id)
    cutoff_date = _validate_iso_date(cutoff)
    cleaned_reason = str(reason or "").strip()
    if not cleaned_reason:
        raise ValueError("external_abandon_reason_required")

    receipt_path = full_fit_receipt_path(cid, cutoff_date)
    receipt_blob = bucket.blob(receipt_path)
    if not receipt_blob.exists():
        raise ValueError("external_abandon_receipt_missing")
    receipt = json.loads(receipt_blob.download_as_text())
    if not isinstance(receipt, dict):
        raise ValueError("external_abandon_receipt_corrupt")
    if (
        str(receipt.get("cohort_id") or "") != cid
        or str(receipt.get("knowledge_cutoff_date") or "") != cutoff_date
    ):
        raise ValueError("external_abandon_receipt_identity_mismatch")

    run_id = str(receipt.get("run_id") or "").strip()
    if expected_run_id is not None and run_id != str(expected_run_id).strip():
        raise ValueError("external_abandon_run_id_mismatch")

    dispatch = receipt.get("dispatch") if isinstance(receipt.get("dispatch"), dict) else {}
    orchestrator_result = (
        dispatch.get("orchestrator_result")
        if isinstance(dispatch.get("orchestrator_result"), dict)
        else {}
    )
    if (
        str(orchestrator_result.get("producer") or "").strip().lower() != "colab"
        or orchestrator_result.get("function_call_id")
        or receipt.get("function_call_id")
    ):
        raise ValueError("external_abandon_not_external_producer")

    current_status = str(receipt.get("status") or "").strip()
    if current_status not in {"dispatched", "pending"} or receipt.get("retry_required") is False:
        raise ValueError(f"external_abandon_invalid_status:{current_status or 'missing'}")

    if receipt.get("terminal_payload_path"):
        raise ValueError("external_abandon_terminal_payload_already_present")
    if run_id and bucket.blob(full_fit_terminal_path(cid, cutoff_date, run_id)).exists():
        raise ValueError("external_abandon_terminal_payload_already_present")

    now_iso = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()
    updated = {
        **receipt,
        "status": "external_abandoned",
        "previous_status": current_status,
        "retry_required": False,
        "abandoned_at": now_iso,
        "abandoned_reason": cleaned_reason,
    }
    if apply:
        receipt_blob.upload_from_string(
            json.dumps(updated, sort_keys=True),
            content_type="application/json",
        )
    return {
        "status": "abandoned" if apply else "dry_run",
        "applied": bool(apply),
        "target": "full-fit",
        "cohort_id": cid,
        "knowledge_cutoff_date": cutoff_date,
        "run_id": run_id or None,
        "lock_key": dispatch.get("lock_key"),
        "path": receipt_path,
        "previous_status": current_status,
        "next_status": "external_abandoned",
        "producer": "colab",
        "request_sha256": orchestrator_result.get("request_sha256"),
        "abandoned_at": now_iso,
        "abandoned_reason": cleaned_reason,
    }
