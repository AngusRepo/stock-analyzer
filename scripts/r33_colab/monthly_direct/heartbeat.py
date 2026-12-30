"""GCS external_heartbeat.json writer with C1 authorized_at readback & E1 shadow/formal separation.

Contract:
- Format matches poller/poller.py EXTERNAL_HEARTBEAT_SCHEMA_VERSION ("r33-external-heartbeat-v1").
- C1: `write_authorized_heartbeat_and_readback` writes `authorized_at` (UTC, tz-aware) and reads
  it back BEFORE VM boot; NEVER called before authorization passes.
- E1: `target == "shadow"` NEVER writes to `walk_forward/oof_cohorts/<cohort_id>/external_heartbeat.json`.
  Shadow heartbeats go strictly to `<shadow_prefix>/walk_forward/oof_cohorts/<cohort_id>/external_heartbeat.json`
  or are disabled entirely.
"""
from __future__ import annotations

from datetime import datetime, timezone
import time
from typing import Any, Callable, Iterable

from scripts.r33_colab.poller.poller import EXTERNAL_HEARTBEAT_SCHEMA_VERSION

from .auth import parse_strict_tz_iso
from .config import (
    MonthlyDirectError,
    REQUIRED_BOOT_BACKEND,
    REQUIRED_GPU_TYPE,
    REQUIRED_PUBLIC_API_MAX_RUNTIME_S,
    TargetKind,
    redact_monthly_text,
    validate_target_and_cohort,
)

FORMAL_COHORTS_PREFIX = "walk_forward/oof_cohorts/"


def resolve_heartbeat_gcs_path(
    *,
    cohort_id: str,
    target: TargetKind,
    shadow_prefix: str | None = None,
    cohorts_prefix: str = FORMAL_COHORTS_PREFIX,
) -> str:
    """Resolve GCS heartbeat path with fail-closed E1 shadow/formal boundary check."""
    validated_target, derived_shadow_prefix = validate_target_and_cohort(
        target=target,
        cohort_id=cohort_id,
    )
    norm_cohorts = str(cohorts_prefix or FORMAL_COHORTS_PREFIX).strip().strip("/") + "/"
    canonical = f"{norm_cohorts}{cohort_id}/external_heartbeat.json"
    if validated_target == "shadow":
        eff_prefix = str(shadow_prefix or derived_shadow_prefix or "").strip().strip("/")
        if not eff_prefix:
            raise MonthlyDirectError(
                "shadow_heartbeat_prefix_missing",
                "Shadow heartbeat requires a non-empty shadow_prefix",
            )
        shadow_path = f"{eff_prefix}/{canonical}"
        if shadow_path.startswith(FORMAL_COHORTS_PREFIX):
            raise MonthlyDirectError(
                "shadow_heartbeat_formal_collision",
                "Shadow heartbeat path must never start with formal walk_forward/oof_cohorts/",
            )
        return shadow_path
    return canonical


class MonthlyHeartbeatClient:
    """Writes & reads back C4-compatible external_heartbeat.json with E1 isolation."""

    def __init__(
        self,
        gcs_store: Any,
        *,
        boot_backend: str = REQUIRED_BOOT_BACKEND,
        gpu_type: str = REQUIRED_GPU_TYPE,
        max_runtime_s: int = REQUIRED_PUBLIC_API_MAX_RUNTIME_S,
        cohorts_prefix: str = FORMAL_COHORTS_PREFIX,
        shadow_heartbeat_disabled: bool = False,
        now_fn: Callable[[], datetime] | None = None,
        bucket_names: Iterable[str] = (),
        extra_secrets: Iterable[str] = (),
    ) -> None:
        self._gcs = gcs_store
        self._boot_backend = str(boot_backend).strip().lower()
        self._gpu_type = str(gpu_type).strip().upper()
        self._max_runtime_s = int(max_runtime_s)
        self._cohorts_prefix = cohorts_prefix
        self._shadow_heartbeat_disabled = bool(shadow_heartbeat_disabled)
        self._now_fn = now_fn or (lambda: datetime.now(timezone.utc))
        self._bucket_names = tuple(bucket_names)
        self._extra_secrets = tuple(extra_secrets)

    def _build_payload(
        self,
        *,
        cohort_id: str,
        stage: str,
        run_key: str,
        authorized_at: str | None = None,
        session_id: str | None = None,
        cu_used: float | None = None,
        detail: str | None = None,
    ) -> dict[str, Any]:
        now_iso = self._now_fn().astimezone(timezone.utc).isoformat()
        payload: dict[str, Any] = {
            "schema_version": EXTERNAL_HEARTBEAT_SCHEMA_VERSION,
            "cohort_id": cohort_id,
            "producer": "colab",
            "boot_backend": self._boot_backend,
            "gpu_type": self._gpu_type,
            "max_runtime_s": self._max_runtime_s,
            "updated_at": now_iso,
            "stage": str(stage),
            "run_key": run_key,
        }
        if authorized_at:
            # Ensure UTC timezone-aware string (C1).
            auth_dt = parse_strict_tz_iso(authorized_at, field_name="authorized_at")
            payload["authorized_at"] = auth_dt.isoformat()
        if session_id:
            payload["session_id"] = str(session_id)
        if cu_used is not None:
            payload["cu_used"] = round(float(cu_used), 4)
        if detail:
            payload["detail"] = redact_monthly_text(
                str(detail),
                extra_secrets=self._extra_secrets,
                bucket_names=self._bucket_names,
            )
        return payload

    def write_heartbeat(
        self,
        *,
        cohort_id: str,
        target: TargetKind,
        stage: str,
        run_key: str,
        authorized_at: str | None = None,
        session_id: str | None = None,
        cu_used: float | None = None,
        detail: str | None = None,
        shadow_prefix: str | None = None,
        verify_readback: bool = False,
    ) -> tuple[str | None, dict[str, Any] | None]:
        """Write heartbeat to GCS (or skip if shadow heartbeat disabled). Optionally read back."""
        validated_target, derived_shadow_prefix = validate_target_and_cohort(
            target=target,
            cohort_id=cohort_id,
        )
        if validated_target == "shadow" and self._shadow_heartbeat_disabled:
            return None, None

        eff_shadow_prefix = shadow_prefix or derived_shadow_prefix
        hb_path = resolve_heartbeat_gcs_path(
            cohort_id=cohort_id,
            target=validated_target,
            shadow_prefix=eff_shadow_prefix,
            cohorts_prefix=self._cohorts_prefix,
        )
        # Defense-in-depth E1 guard right at the write boundary.
        if validated_target == "shadow" and hb_path.startswith(FORMAL_COHORTS_PREFIX):
            raise MonthlyDirectError(
                "shadow_heartbeat_formal_collision",
                "Refusing to write shadow heartbeat to formal GCS path",
            )

        payload = self._build_payload(
            cohort_id=cohort_id,
            stage=stage,
            run_key=run_key,
            authorized_at=authorized_at,
            session_id=session_id,
            cu_used=cu_used,
            detail=detail,
        )
        self._gcs.write_json(hb_path, payload)

        if verify_readback:
            readback = self._gcs.read_json(hb_path)
            if not isinstance(readback, dict):
                raise MonthlyDirectError(
                    "heartbeat_readback_missing",
                    f"Heartbeat readback returned empty/non-dict at {hb_path}",
                )
            if str(readback.get("run_key") or "") != run_key:
                raise MonthlyDirectError(
                    "heartbeat_readback_mismatch",
                    "Heartbeat readback run_key does not match written payload",
                )
            if str(readback.get("cohort_id") or "") != cohort_id:
                raise MonthlyDirectError(
                    "heartbeat_readback_mismatch",
                    "Heartbeat readback cohort_id does not match written payload",
                )
            if authorized_at and str(readback.get("authorized_at") or "") != payload["authorized_at"]:
                raise MonthlyDirectError(
                    "heartbeat_readback_authorized_at_mismatch",
                    "Heartbeat readback authorized_at does not match written value",
                )
        return hb_path, payload

    def write_authorized_heartbeat_and_readback(
        self,
        *,
        cohort_id: str,
        target: TargetKind,
        request_kind: str,
        run_key: str,
        authorized_at: str,
        shadow_prefix: str | None = None,
        detail: str = "authorized_before_boot",
        max_attempts: int = 3,
        retry_backoff_s: float = 0.05,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> tuple[str | None, dict[str, Any] | None]:
        """C1 + CR r3 Must-Fix 1: Write authorized_at (UTC, tz-aware) and verify readback BEFORE VM boot.

        Retries transient GCS write/readback errors (e.g. 503, temporary readback-missing) up to
        `max_attempts` times, while failing immediately on deterministic validation/isolation/mismatch errors.
        """
        if not authorized_at or not str(authorized_at).strip():
            raise MonthlyDirectError(
                "authorized_at_required",
                "authorized_at is mandatory before VM boot",
            )
        attempts_limit = max(1, int(max_attempts))
        backoff_base = max(0.0, float(retry_backoff_s))
        for attempt in range(1, attempts_limit + 1):
            try:
                return self.write_heartbeat(
                    cohort_id=cohort_id,
                    target=target,
                    stage=f"{request_kind}_authorized",
                    run_key=run_key,
                    authorized_at=authorized_at,
                    detail=detail,
                    shadow_prefix=shadow_prefix,
                    verify_readback=True,
                )
            except MonthlyDirectError as exc:
                if exc.code == "heartbeat_readback_missing" and attempt < attempts_limit:
                    if backoff_base > 0:
                        sleep_fn(backoff_base * attempt)
                    continue
                raise
            except Exception:
                if attempt >= attempts_limit:
                    raise
                if backoff_base > 0:
                    sleep_fn(backoff_base * attempt)
        raise MonthlyDirectError("heartbeat_write_failed", "Exhausted authorized heartbeat attempts")
