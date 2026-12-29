"""R33 monthly auto-promotion engine (SPEC ML-AUTO-PROMO-IMPL §4, §5 P2, §6, §13; board#838).

State machine (Paper-only, Q7=A):
  1. Read KV ``ml:r33:auto_promotion:mode`` (``off`` | ``dry_run`` | ``on``; missing/invalid -> ``off``).
     When ``off``, perform ZERO GCS/D1/KV writes and return immediately.
  2. Acquire GCS lease lock (``if_generation_match=0`` with lease expiry takeover).
     ``dry_run`` uses ``r33/auto_promotion/dry_run/_lock.json`` so it NEVER touches the fixed prefix.
  3. In ``mode=on``, verify learning D1 table ``r33_auto_promotion_v1`` exists (Q4=A: fail-closed
     with ``hold:auto_promotion_table_missing`` if absent; ``dry_run`` NEVER touches D1).
  4. In ``mode=on``, check pending work first:
     - ``rolling_back`` / ``rollback_failed`` -> resume reverse cutover (AP-4).
     - ``applied_unverified`` -> run H2 (AP-5) -> ``verified`` | ``rolled_back`` | ``inconclusive`` | ``wait``.
     - ``applying`` -> resume 5-step cutover from ``r33_switch.step_states`` -> H1 (AP-5).
  5. Evaluate latest ``r33_roster_selection_v1`` cohort:
     - Decision gates (status=selected, sealed bundle & sha, not same cohort, newer than live,
       >= ``first_auto_cohort``, OPB ``cutover_warm_start.enabled``).
     - Non-regression check via ``r33_degradation_check.build_for_cohort`` (AP-6).
     - Build 5-step packet via ``r33_switch.prepare`` (policy wei_approval, live exit rules,
       ``config_changes=None``, live estimator, ``rebuild_and_check`` serving table).
     - H0 pre-write check (AP-5).
     - ``mode=dry_run`` -> write write-once receipts under ``r33/auto_promotion/dry_run/<cohort>/<run_id>/``
       and stop (ZERO fixed-prefix, D1, or live KV writes).
     - ``mode=on`` -> execute 5 steps (re-reading KV kill-switch BEFORE EVERY step write; drift
       fails closed; partial failure unwinds completed steps) -> H1 -> ``applied_unverified`` (or
       automatic reverse cutover on H1 failure).
"""
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import hashlib
import inspect
import json
import logging
import math
import os
from pathlib import Path
import re
import time
from typing import Any, Callable
import uuid

from services import r33_switch
from services.paired_nav_journal import _timestamp, digest
from services.r33_cutover_io import (
    AUTO_PROMOTION_MODE_KEY,
    KV_READBACK_INTERVAL_SECONDS,
    KV_READBACK_WINDOW_SECONDS,
    active_approval_readback_eventually,
    kv_read,
    kv_read_raw,
    kv_write,
    live_bundle_serving_models,
    merged_config_readback_eventually,
    parse_auto_promotion_mode,
    snapshot_config,
    upload_probability_table_for_packet,
)
from services.tw_trading_calendar import is_trading_day as tw_is_trading_day

logger = logging.getLogger(__name__)

POLICY_SCHEMA = "r33-auto-promotion-policy-v1"
DEFAULT_POLICY_PATH = Path(__file__).resolve().parent / "r33_auto_promotion_policy.json"
DEFAULT_WORKER_PROVENANCE_PATH = Path(__file__).resolve().parent / "r33_worker_unit_provenance.json"
WORKER_PROVENANCE_SCHEMA = "r33-worker-unit-provenance-v1"

AUTO_PROMOTION_TABLE = "r33_auto_promotion_v1"
AUTO_PROMOTION_PREFIX = "r33/auto_promotion"
DRY_RUN_PREFIX = f"{AUTO_PROMOTION_PREFIX}/dry_run"
LOCK_PATH_ON = f"{AUTO_PROMOTION_PREFIX}/_lock.json"
LOCK_PATH_DRY_RUN = f"{DRY_RUN_PREFIX}/_lock.json"

TW_TZ = timezone(timedelta(hours=8))
MAX_TRADING_LOOKAHEAD_DAYS = 21
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_YEAR_MONTH_RE = re.compile(r"^\d{4}-\d{2}$")
_HHMM_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)$")
_EMBEDDED_DATE_RE = re.compile(r"\b(\d{4}-\d{2}-\d{2})\b")
_EMBEDDED_YM_RE = re.compile(r"\b(\d{4}-\d{2})\b")
_HEX40_RE = re.compile(r"^[0-9a-f]{40}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")

TERMINAL_D1_STATUSES = frozenset({"verified", "held", "rolled_back"})
ACTIVE_D1_STATUSES = frozenset({"applying", "applied_unverified", "rolling_back", "rollback_failed"})
# Non-terminal hold reasons that must be re-evaluated on subsequent runs (SPEC §14-2, §14-6a, §14-15, F2, F11).
NON_TERMINAL_HOLD_REASONS = frozenset({
    "hold:opb_warm_start_disabled",
    "hold:controller_source_sha_missing",
    "hold:controller_source_sha_mismatch",
    "hold:auto_promotion_table_missing",
    "hold:worker_not_the_deployed_source",
})
# Deterministic degradation errors that represent sealed-content failures (permanent hold);
# any other exception (5xx, timeout, transport) is transient and retried on next run (SPEC §14-2, §14-10).
_PERMANENT_DEGRADATION_ERROR_TOKENS = (
    "prior_oof_missing",
    "serving_member_untrained",
    "incompatible_oof_semantics",
    "r33_degradation",
    "r33_nonregression",
    "checksum",
    "schema",
    "cohort_mismatch",
    "bundle_mismatch",
    "roster_mismatch",
)
_VOLATILE_RECEIPT_KEYS = frozenset({"checked_at", "decided_at", "approved_at", "completed_at", "recorded_at"})


class AutoPromotionBadRequest(ValueError):
    """Caller passed an invalid request payload (maps to HTTP 400 in router)."""


class AutoPromotionLockError(RuntimeError):
    """Raised when the GCS lease lock is currently held by another active run."""


class LockLostError(RuntimeError):
    """Raised when the GCS lease lock generation is no longer owned before a write (F9)."""

    def __init__(self, *, step: str):
        super().__init__(f"lock_lost:{step}")
        self.step = step


class ExecutionWindowClosed(RuntimeError):
    """Raised when the execution time window closes or max_run_seconds is exceeded before a step (F13 / §14-7)."""

    def __init__(self, *, step: str, reason: str):
        super().__init__(f"{reason}:{step}")
        self.step = step
        self.reason = reason


class KillSwitchHalted(RuntimeError):
    """Internal control-flow signal when KV mode flips away from 'on' before a step."""

    def __init__(self, *, step: str, observed_mode: str):
        super().__init__(f"halted_by_kill_switch:{step}:{observed_mode}")
        self.step = step
        self.observed_mode = observed_mode


class WorkerHealthUnreachableError(RuntimeError):
    """Raised when live Worker /api/health cannot be read after retries (distinct from version mismatch, F2)."""

    def __init__(self, detail: str = "unreadable"):
        super().__init__(f"worker_health_unreachable:{detail}")
        self.detail = detail


def _reject_json_constant(token: str) -> Any:
    raise ValueError(f"non_finite_json_constant:{token}")


def _canonical_bytes(payload: Any) -> bytes:
    return json.dumps(
        payload,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def _sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _parse_iso_utc(text: str) -> datetime:
    return _timestamp(text)


def _parse_utc_timestamp(value: Any) -> datetime | None:
    """Parse ISO-8601 (``Z`` / offset) OR SQLite ``YYYY-MM-DD HH:MM:SS`` UTC timestamps."""
    if not isinstance(value, str):
        return None
    s = value.strip()
    if not s:
        return None
    try:
        return _timestamp(s)
    except Exception:
        pass
    if " " in s and "T" not in s:
        candidate = s.replace(" ", "T", 1)
        if not (candidate.endswith("Z") or "+" in candidate[10:] or "-" in candidate[10:]):
            candidate += "Z"
        try:
            return _timestamp(candidate)
        except Exception:
            return None
    return None


def _parse_hhmm(value: Any) -> tuple[int, int]:
    if not isinstance(value, str):
        raise ValueError("invalid_hhmm")
    m = _HHMM_RE.fullmatch(value.strip())
    if not m:
        raise ValueError(f"invalid_hhmm:{value}")
    return int(m.group(1)), int(m.group(2))


def _hhmm_minutes(hhmm: str) -> int:
    h, m = _parse_hhmm(hhmm)
    return h * 60 + m


def _in_execution_window(now: datetime, policy: dict[str, Any]) -> tuple[bool, dict[str, Any]]:
    """Check TW wall-clock time against policy ``execution_window`` (F13)."""
    ew = policy.get("execution_window")
    if not isinstance(ew, dict):
        return False, {"reason": "execution_window_missing"}
    tw_now = now.astimezone(TW_TZ)
    cur_min = tw_now.hour * 60 + tw_now.minute
    cur_hhmm = f"{tw_now.hour:02d}:{tw_now.minute:02d}"
    start_min = _hhmm_minutes(ew["start_hhmm"])
    end_min = _hhmm_minutes(ew["end_hhmm"])
    for fw in ew.get("forbidden_windows") or []:
        f_start = _hhmm_minutes(fw["start_hhmm"])
        f_end = _hhmm_minutes(fw["end_hhmm"])
        if f_start <= cur_min <= f_end:
            return False, {
                "tw_time": cur_hhmm,
                "window": f"{ew['start_hhmm']}-{ew['end_hhmm']}",
                "forbidden_label": fw.get("label") or "forbidden",
            }
    allowed = start_min <= cur_min <= end_min
    return allowed, {
        "tw_time": cur_hhmm,
        "window": f"{ew['start_hhmm']}-{ew['end_hhmm']}",
    }


def _is_precondition_failed(exc: Exception) -> bool:
    name = type(exc).__name__
    if name == "PreconditionFailed":
        return True
    code = getattr(exc, "code", None)
    return code == 412


def _is_not_found(exc: Exception) -> bool:
    name = type(exc).__name__
    if name == "NotFound":
        return True
    code = getattr(exc, "code", None)
    return code == 404


def validate_policy(policy: Any) -> dict[str, Any]:
    """Fail-closed validation of ``r33-auto-promotion-policy-v1`` (Q3 single owner)."""
    if not isinstance(policy, dict):
        raise ValueError("auto_promotion_policy_invalid")
    if policy.get("schema_version") != POLICY_SCHEMA:
        raise ValueError("auto_promotion_policy_schema_invalid")
    if policy.get("scope") != "paper":
        raise ValueError("auto_promotion_policy_scope_must_be_paper")
    for field in ("approved_by", "approved_at", "source_reference", "first_auto_cohort"):
        val = policy.get(field)
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"auto_promotion_policy_missing:{field}")
    _timestamp(policy["approved_at"])

    retained = policy.get("min_prior_cohorts_retained")
    if type(retained) is not int or retained < 1:
        raise ValueError("auto_promotion_policy_invalid:min_prior_cohorts_retained")

    thresholds = policy.get("thresholds")
    if not isinstance(thresholds, dict):
        raise ValueError("auto_promotion_policy_missing:thresholds")
    nr = thresholds.get("l3_monthly_nonregression")
    if not isinstance(nr, dict):
        raise ValueError("auto_promotion_policy_missing:thresholds.l3_monthly_nonregression")
    hac_level = nr.get("hac_level")
    min_upper = nr.get("min_upper_bound")
    min_days = nr.get("min_paired_days")
    recipe_bh_q = nr.get("recipe_bh_q")
    recipe_insuff = nr.get("recipe_net_excess_insufficient")
    if (
        type(hac_level) not in (int, float)
        or not math.isfinite(float(hac_level))
        or not (0.0 < float(hac_level) < 1.0)
        or type(min_upper) not in (int, float)
        or not math.isfinite(float(min_upper))
        or type(min_days) is not int
        or min_days < 2
        or type(recipe_bh_q) not in (int, float)
        or not math.isfinite(float(recipe_bh_q))
        or not (0.0 < float(recipe_bh_q) <= 1.0)
        or recipe_insuff != "undetermined"
    ):
        raise ValueError("auto_promotion_policy_invalid:thresholds.l3_monthly_nonregression")

    ret = thresholds.get("research_retention")
    if not isinstance(ret, dict):
        raise ValueError("auto_promotion_policy_missing:thresholds.research_retention")
    bh_q = ret.get("bh_q")
    ret_hac = ret.get("hac_level")
    ret_days = ret.get("min_paired_days")
    if (
        type(bh_q) not in (int, float)
        or not math.isfinite(float(bh_q))
        or not (0.0 < float(bh_q) <= 1.0)
        or type(ret_hac) not in (int, float)
        or not math.isfinite(float(ret_hac))
        or not (0.0 < float(ret_hac) < 1.0)
        or type(ret_days) is not int
        or ret_days < 2
    ):
        raise ValueError("auto_promotion_policy_invalid:thresholds.research_retention")

    h2_cfg = policy.get("h2")
    if not isinstance(h2_cfg, dict):
        raise ValueError("auto_promotion_policy_missing:h2")
    max_wait = h2_cfg.get("max_wait_trading_days")
    if type(max_wait) is not int or max_wait < 1:
        raise ValueError("auto_promotion_policy_invalid:h2.max_wait_trading_days")

    lock_cfg = policy.get("lock")
    if not isinstance(lock_cfg, dict):
        raise ValueError("auto_promotion_policy_missing:lock")
    lease_sec = lock_cfg.get("lease_seconds")
    if type(lease_sec) is not int or lease_sec < 30:
        raise ValueError("auto_promotion_policy_invalid:lock.lease_seconds")

    ew = policy.get("execution_window")
    if not isinstance(ew, dict):
        raise ValueError("auto_promotion_policy_missing:execution_window")
    if ew.get("timezone") != "Asia/Taipei":
        raise ValueError("auto_promotion_policy_invalid:execution_window.timezone")
    try:
        start_m = _hhmm_minutes(ew.get("start_hhmm"))
        end_m = _hhmm_minutes(ew.get("end_hhmm"))
    except ValueError as exc:
        raise ValueError("auto_promotion_policy_invalid:execution_window.bounds") from exc
    if start_m >= end_m:
        raise ValueError("auto_promotion_policy_invalid:execution_window.bounds")
    forbidden = ew.get("forbidden_windows")
    if not isinstance(forbidden, list) or not forbidden:
        raise ValueError("auto_promotion_policy_invalid:execution_window.forbidden_windows")
    for fw in forbidden:
        if not isinstance(fw, dict):
            raise ValueError("auto_promotion_policy_invalid:execution_window.forbidden_windows")
        try:
            fs = _hhmm_minutes(fw.get("start_hhmm"))
            fe = _hhmm_minutes(fw.get("end_hhmm"))
        except ValueError as exc:
            raise ValueError("auto_promotion_policy_invalid:execution_window.forbidden_windows") from exc
        if fs > fe:
            raise ValueError("auto_promotion_policy_invalid:execution_window.forbidden_windows")

    runtime_cfg = policy.get("runtime")
    if not isinstance(runtime_cfg, dict):
        raise ValueError("auto_promotion_policy_missing:runtime")
    max_run = runtime_cfg.get("max_run_seconds")
    if type(max_run) is not int or max_run < 60:
        raise ValueError("auto_promotion_policy_invalid:runtime.max_run_seconds")

    # SPEC §14-13 (Wei 12/22 AQ): transient failure clean unwind auto-retry limit (owner: policy JSON).
    retry_cfg = policy.get("transient_unwind_retry")
    if not isinstance(retry_cfg, dict):
        raise ValueError("auto_promotion_policy_missing:transient_unwind_retry")
    max_retry_days = retry_cfg.get("max_trading_days")
    if type(max_retry_days) is not int or max_retry_days < 1:
        raise ValueError("auto_promotion_policy_invalid:transient_unwind_retry.max_trading_days")

    return policy


def policy_checksum_of(policy: dict[str, Any]) -> str:
    """Canonical SHA-256 checksum of a validated policy object."""
    return digest(policy)


def load_policy(policy_path: str | Path | None = None) -> tuple[dict[str, Any], str]:
    """Load, validate, and checksum ``r33_auto_promotion_policy.json``."""
    path = Path(policy_path) if policy_path is not None else DEFAULT_POLICY_PATH
    raw = path.read_bytes()
    doc = json.loads(raw.decode("utf-8").lstrip("\ufeff"), parse_constant=_reject_json_constant)
    validated = validate_policy(doc)
    return validated, policy_checksum_of(validated)


def next_trading_day(day: str, *, read_holiday: Callable[[str], Any] | None = None) -> str:
    """Next TW trading day strictly after ``day`` using ``holiday:YYYY-MM-DD`` KV."""
    current = date.fromisoformat(day)
    for offset in range(1, MAX_TRADING_LOOKAHEAD_DAYS + 1):
        candidate = (current + timedelta(days=offset)).isoformat()
        if tw_is_trading_day(candidate, read_holiday=read_holiday):
            return candidate
    raise ValueError("tw_trading_calendar_next_day_missing")


def prev_trading_day(day: str, *, read_holiday: Callable[[str], Any] | None = None) -> str:
    """Previous TW trading day strictly before ``day`` using ``holiday:YYYY-MM-DD`` KV."""
    current = date.fromisoformat(day)
    for offset in range(1, MAX_TRADING_LOOKAHEAD_DAYS + 1):
        candidate = (current - timedelta(days=offset)).isoformat()
        if tw_is_trading_day(candidate, read_holiday=read_holiday):
            return candidate
    raise ValueError("tw_trading_calendar_prev_day_missing")


def count_trading_days_between(
    start_day: str,
    end_day: str,
    *,
    read_holiday: Callable[[str], Any] | None = None,
) -> int:
    """Count TW trading days strictly in ``[start_day, end_day]`` (0 when ``end_day < start_day``)."""
    start = date.fromisoformat(start_day)
    end = date.fromisoformat(end_day)
    if end < start:
        return 0
    count = 0
    cur = start
    while cur <= end:
        if tw_is_trading_day(cur.isoformat(), read_holiday=read_holiday):
            count += 1
        cur += timedelta(days=1)
    return count


def _extract_cohort_date_key(cohort_id: str, knowledge_cutoff_date: str | None = None) -> str | None:
    if isinstance(knowledge_cutoff_date, str) and _ISO_DATE_RE.fullmatch(knowledge_cutoff_date.strip()):
        return knowledge_cutoff_date.strip()
    dates = _EMBEDDED_DATE_RE.findall(cohort_id)
    if dates:
        return dates[-1]
    yms = _EMBEDDED_YM_RE.findall(cohort_id)
    if yms:
        return yms[-1]
    return None


def _is_cohort_newer(
    *,
    candidate_cohort_id: str,
    candidate_cutoff: str | None,
    live_cohort_id: str,
    live_cutoff: str | None,
) -> bool:
    if candidate_cohort_id == live_cohort_id:
        return False
    if (
        isinstance(candidate_cutoff, str)
        and _ISO_DATE_RE.fullmatch(candidate_cutoff.strip())
        and isinstance(live_cutoff, str)
        and _ISO_DATE_RE.fullmatch(live_cutoff.strip())
    ):
        return candidate_cutoff.strip() > live_cutoff.strip()
    cand_key = _extract_cohort_date_key(candidate_cohort_id, candidate_cutoff)
    live_key = _extract_cohort_date_key(live_cohort_id, live_cutoff)
    if cand_key and live_key:
        if len(cand_key) == len(live_key):
            return cand_key > live_key
        min_len = min(len(cand_key), len(live_key))
        return cand_key[:min_len] > live_key[:min_len]
    return candidate_cohort_id > live_cohort_id


def _extract_cohort_month_key(archive_at: str | None = None) -> str | None:
    """Resolve cohort month strictly from sealing/selection timestamp in Asia/Taipei (F3 / SPEC §14-14).

    Never inspect embedded dates inside ``cohort_id`` because production cohort IDs embed the
    training signal end date (e.g. ``...-2027-01-29-tr60-te21`` for Feb 2027 monthly training).
    """
    if not isinstance(archive_at, str) or not archive_at.strip():
        return None
    s = archive_at.strip()
    parsed = _parse_utc_timestamp(s)
    if parsed is not None:
        return parsed.astimezone(TW_TZ).date().isoformat()
    if _ISO_DATE_RE.fullmatch(s):
        return s
    if _YEAR_MONTH_RE.fullmatch(s):
        return s
    return None


def _cohort_meets_first_auto(
    *,
    cohort_id: str,
    knowledge_cutoff_date: str | None = None,
    first_auto_cohort: str,
    archive_at: str | None = None,
) -> bool:
    """Check whether a cohort meets ``first_auto_cohort`` (F3 / SPEC §14-14).

    Exact ``cohort_id == first_auto_cohort`` matches directly; otherwise compare the cohort's
    sealing time (``sealed_at`` / selection ``created_at`` converted to Asia/Taipei) against
    ``first_auto_cohort``. Never parse embedded signal dates from ``cohort_id``.
    """
    del knowledge_cutoff_date  # unused by design (F3 / §14-14: cutoff/signal date may fall in prior month)
    target = first_auto_cohort.strip()
    if cohort_id == target:
        return True
    cand_key = _extract_cohort_month_key(archive_at)
    if cand_key is None:
        return False
    if _YEAR_MONTH_RE.fullmatch(target):
        return len(cand_key) >= 7 and cand_key[:7] >= target
    if _ISO_DATE_RE.fullmatch(target):
        return cand_key >= target if len(cand_key) == 10 else (cand_key + "-01") >= target
    return False


def _strip_volatile_receipt_keys(payload: dict[str, Any], volatile_keys: frozenset[str] = _VOLATILE_RECEIPT_KEYS) -> dict[str, Any]:
    return {k: v for k, v in payload.items() if k not in volatile_keys}


def _write_once_json(bucket: Any, path: str, payload: dict[str, Any]) -> tuple[bytes, str]:
    """Write JSON write-once (``if_generation_match=0``). Idempotent on byte-identical replay."""
    raw = _canonical_bytes(payload)
    sha = _sha256_bytes(raw)
    blob = bucket.blob(path)
    try:
        blob.upload_from_string(raw, content_type="application/json", if_generation_match=0)
        return raw, sha
    except Exception as exc:
        if not _is_precondition_failed(exc):
            raise
    existing = blob.download_as_bytes()
    if existing != raw:
        raise RuntimeError(f"write_once_receipt_conflict:{path}")
    return existing, sha


def _write_once_or_reuse_json(
    bucket: Any,
    path: str,
    payload: dict[str, Any],
    *,
    volatile_keys: frozenset[str] = _VOLATILE_RECEIPT_KEYS,
) -> tuple[bytes, str]:
    """Write JSON write-once, or reuse existing immutable receipt when only timestamp fields differ (F4)."""
    existing_raw = _read_gcs_bytes(bucket, path)
    if existing_raw is not None:
        try:
            existing_doc = json.loads(existing_raw.decode("utf-8").lstrip("\ufeff"), parse_constant=_reject_json_constant)
        except Exception as exc:
            raise RuntimeError(f"write_once_receipt_conflict:{path}") from exc
        if isinstance(existing_doc, dict) and _strip_volatile_receipt_keys(existing_doc, volatile_keys) == _strip_volatile_receipt_keys(payload, volatile_keys):
            return existing_raw, _sha256_bytes(existing_raw)
        raise RuntimeError(f"write_once_receipt_conflict:{path}")

    raw = _canonical_bytes(payload)
    sha = _sha256_bytes(raw)
    blob = bucket.blob(path)
    try:
        blob.upload_from_string(raw, content_type="application/json", if_generation_match=0)
        return raw, sha
    except Exception as exc:
        if not _is_precondition_failed(exc):
            raise
    existing_raw = blob.download_as_bytes()
    try:
        existing_doc = json.loads(existing_raw.decode("utf-8").lstrip("\ufeff"), parse_constant=_reject_json_constant)
    except Exception as exc:
        raise RuntimeError(f"write_once_receipt_conflict:{path}") from exc
    if isinstance(existing_doc, dict) and _strip_volatile_receipt_keys(existing_doc, volatile_keys) == _strip_volatile_receipt_keys(payload, volatile_keys):
        return existing_raw, _sha256_bytes(existing_raw)
    raise RuntimeError(f"write_once_receipt_conflict:{path}")


def _read_gcs_bytes(bucket: Any, path: str) -> bytes | None:
    blob = bucket.blob(path)
    try:
        if hasattr(blob, "exists") and not blob.exists():
            return None
        return blob.download_as_bytes()
    except Exception as exc:
        if _is_not_found(exc):
            return None
        raise


def _read_gcs_json(bucket: Any, path: str) -> tuple[dict[str, Any] | None, str | None]:
    raw = _read_gcs_bytes(bucket, path)
    if raw is None:
        return None, None
    doc = json.loads(raw.decode("utf-8").lstrip("\ufeff"), parse_constant=_reject_json_constant)
    if not isinstance(doc, dict):
        raise ValueError(f"gcs_json_not_object:{path}")
    return doc, _sha256_bytes(raw)


class GcsLeaseLock:
    """GCS write-once lock (``if_generation_match=0``) with lease expiry takeover."""

    def __init__(
        self,
        *,
        bucket: Any,
        path: str,
        holder: str,
        mode: str,
        lease_seconds: int,
        now_fn: Callable[[], datetime],
    ):
        self._bucket = bucket
        self._path = path
        self._holder = holder
        self._mode = mode
        self._lease_seconds = lease_seconds
        self._now_fn = now_fn
        self.generation: int | None = None
        self.payload: dict[str, Any] | None = None

    def acquire(self) -> tuple[bool, dict[str, Any]]:
        now = self._now_fn().astimezone(timezone.utc)
        expires = now + timedelta(seconds=self._lease_seconds)
        payload = {
            "holder": self._holder,
            "mode": self._mode,
            "acquired_at": _iso_utc(now),
            "expires_at": _iso_utc(expires),
            "lease_seconds": self._lease_seconds,
        }
        raw = _canonical_bytes(payload)
        blob = self._bucket.blob(self._path)
        try:
            blob.upload_from_string(raw, content_type="application/json", if_generation_match=0)
            if hasattr(blob, "reload"):
                try:
                    blob.reload()
                except Exception:
                    pass
            self.generation = getattr(blob, "generation", None)
            self.payload = payload
            return True, payload
        except Exception as exc:
            if not _is_precondition_failed(exc):
                raise

        # Lock exists: inspect holder & lease expiry.
        if hasattr(blob, "reload"):
            try:
                blob.reload()
            except Exception as exc:
                if _is_not_found(exc):
                    return False, {"reason": "lock_contended"}
                raise
        existing_gen = getattr(blob, "generation", None)
        try:
            existing_raw = blob.download_as_bytes()
        except Exception as exc:
            if _is_not_found(exc):
                return False, {"reason": "lock_contended"}
            raise
        try:
            existing = json.loads(existing_raw.decode("utf-8"))
        except Exception:
            existing = {}

        expires_at_raw = existing.get("expires_at") if isinstance(existing, dict) else None
        expired = False
        if isinstance(expires_at_raw, str):
            try:
                expired = now >= _parse_iso_utc(expires_at_raw)
            except ValueError:
                expired = True
        else:
            expired = True

        if not expired:
            return False, {
                "reason": "lock_held",
                "lock_holder": existing.get("holder"),
                "expires_at": expires_at_raw,
            }

        # Lease expired: atomic CAS takeover on existing generation.
        if existing_gen is None:
            return False, {"reason": "lock_generation_unavailable"}
        try:
            blob.upload_from_string(raw, content_type="application/json", if_generation_match=existing_gen)
            if hasattr(blob, "reload"):
                try:
                    blob.reload()
                except Exception:
                    pass
            self.generation = getattr(blob, "generation", None)
            self.payload = payload
            return True, payload
        except Exception as exc:
            if _is_precondition_failed(exc):
                return False, {"reason": "lock_contended"}
            raise

    def verify_and_renew(self) -> bool:
        """Verify this instance still owns the lock generation and extend the lease (F9).

        Must be called immediately before every KV/D1 write step. Returns False if another
        runner took over the lease or deleted the lock object (caller MUST stop without unwind).
        """
        if self.payload is None or self.generation is None:
            return False
        blob = self._bucket.blob(self._path)
        if hasattr(blob, "reload"):
            try:
                blob.reload()
            except Exception as exc:
                if _is_not_found(exc):
                    self.payload = None
                    self.generation = None
                    return False
                raise
        live_gen = getattr(blob, "generation", None)
        if live_gen is not None and live_gen != self.generation:
            self.payload = None
            self.generation = None
            return False
        now = self._now_fn().astimezone(timezone.utc)
        expires = now + timedelta(seconds=self._lease_seconds)
        renewed = {
            **self.payload,
            "renewed_at": _iso_utc(now),
            "expires_at": _iso_utc(expires),
        }
        raw = _canonical_bytes(renewed)
        try:
            blob.upload_from_string(raw, content_type="application/json", if_generation_match=self.generation)
            if hasattr(blob, "reload"):
                try:
                    blob.reload()
                except Exception:
                    pass
            self.generation = getattr(blob, "generation", None)
            self.payload = renewed
            return True
        except Exception as exc:
            if _is_precondition_failed(exc) or _is_not_found(exc):
                self.payload = None
                self.generation = None
                return False
            raise

    def release(self) -> None:
        if self.payload is None:
            return
        blob = self._bucket.blob(self._path)
        try:
            if self.generation is not None:
                blob.delete(if_generation_match=self.generation)
            else:
                blob.delete()
        except Exception as exc:
            if not (_is_not_found(exc) or _is_precondition_failed(exc)):
                raise
        finally:
            self.payload = None
            self.generation = None


# ── Sibling module integration helpers (AP-5 health, AP-6 degradation, AP-4 rollback) ──


def _resolve_health_module():
    """Return real AP-5 ``services.r33_auto_promotion_health``; fail-closed if unavailable (S1)."""
    try:
        from services import r33_auto_promotion_health as mod
    except ImportError as exc:
        raise RuntimeError("r33_auto_promotion:health_module_unavailable") from exc
    if not all(hasattr(mod, fn) for fn in ("h0", "h1", "h2")):
        raise RuntimeError("r33_auto_promotion:health_module_incomplete")
    return mod


def _call_r33_switch_prepare(policy: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
    """Call ``r33_switch.prepare``, forwarding v2 thresholds, provenance, serving models, and probability table."""
    sig = inspect.signature(r33_switch.prepare)
    if "nonregression_thresholds" in sig.parameters:
        kwargs["nonregression_thresholds"] = policy
    for opt_key in ("nonregression_provenance", "live_serving_models"):
        if opt_key not in sig.parameters:
            kwargs.pop(opt_key, None)
    prob_table = kwargs.pop("probability_table", None)
    if "probability_table" in sig.parameters and prob_table is not None:
        kwargs["probability_table"] = prob_table
    packet = r33_switch.prepare(**kwargs)
    if "probability_table" not in sig.parameters and prob_table is not None:
        packet["probability_table"] = deepcopy(prob_table)
        r33_switch.seal(packet)
    return packet


def _call_r33_switch_validate_packet(
    packet: dict[str, Any],
    *,
    now: datetime,
    rollback: bool = False,
    policy: dict[str, Any] | None = None,
) -> None:
    sig = inspect.signature(r33_switch.validate_packet)
    kwargs: dict[str, Any] = {"now": now, "rollback": rollback}
    if "nonregression_thresholds" in sig.parameters and not rollback and policy is not None:
        kwargs["nonregression_thresholds"] = policy
    r33_switch.validate_packet(packet, **kwargs)


def _call_check_nonregression_receipt(
    raw: bytes,
    *,
    expected_sha256: str,
    cohort_id: str,
    bundle_sha256: str,
    roster: list[str] | tuple[str, ...],
    policy: dict[str, Any],
) -> dict[str, Any]:
    sig = inspect.signature(r33_switch.check_nonregression_receipt)
    kwargs: dict[str, Any] = {
        "expected_sha256": expected_sha256,
        "cohort_id": cohort_id,
        "bundle_sha256": bundle_sha256,
        "roster": roster,
    }
    nr = policy["thresholds"]["l3_monthly_nonregression"]
    if "hac_level" in sig.parameters:
        kwargs["hac_level"] = nr["hac_level"]
        kwargs["min_upper"] = nr["min_upper_bound"]
        kwargs["min_paired_days"] = nr["min_paired_days"]
    if "recipe_bh_q" in sig.parameters:
        kwargs["recipe_bh_q"] = nr["recipe_bh_q"]
    if "recipe_net_excess_insufficient" in sig.parameters:
        kwargs["recipe_net_excess_insufficient"] = nr["recipe_net_excess_insufficient"]
    return r33_switch.check_nonregression_receipt(raw, **kwargs)


def _hold_reason_from_blocking(blocking: list[str]) -> str:
    """Format ``hold:degradation_<check>_<metric>`` per SPEC §5 P2."""
    if not blocking:
        return "hold:degradation_blocked"
    first = str(blocking[0])
    parts = first.split(":")
    if len(parts) == 3:
        check, _member, metric = parts
        return f"hold:degradation_{check}_{metric}"
    safe = re.sub(r"[^A-Za-z0-9_]+", "_", first).strip("_")
    return f"hold:degradation_{safe or 'blocked'}"


def _blocking_labels_from_result(deg_result: dict[str, Any]) -> list[str]:
    raw = deg_result.get("blocking_series")
    if isinstance(raw, list) and raw:
        labels: list[str] = []
        for item in raw:
            if isinstance(item, dict):
                check = item.get("check", "unknown")
                member = item.get("member")
                metric = item.get("metric", "unknown")
                labels.append(f"{check}:{member if member is not None else '-'}:{metric}")
            elif isinstance(item, str):
                labels.append(item)
        if labels:
            return labels
    return []


# ── Dependency container for clean runtime wiring & deterministic test injection ──


@dataclass
class AutoPromotionDeps:
    kv_read: Callable[[str], Any]
    kv_read_raw: Callable[[str], Any]
    kv_write: Callable[[str, Any], None]
    snapshot_config: Callable[[Any, Any, str], str]
    load_merged_config: Callable[[], dict[str, Any]]
    verify_active_approval: Callable[[dict[str, Any]], dict[str, Any] | None]
    learning_query: Callable[[str, list[Any]], list[dict[str, Any]]]
    learning_execute: Callable[[str, list[Any]], Any]
    paper_query: Callable[[str, list[Any]], list[dict[str, Any]]]
    ops_query: Callable[[str, list[Any]], list[dict[str, Any]]]
    bucket: Any
    runtime_key: Callable[[], str]
    promote_forward: Callable[[dict[str, Any], bool], dict[str, Any]]
    promote_reinstate: Callable[[dict[str, Any], bool], dict[str, Any]]
    rebuild_serving_table: Callable[[dict[str, Any], dict[str, Any], str, dict[str, Any] | None], tuple[dict[str, Any], dict[str, Any]]]
    resolve_serving_pool: Callable[[tuple[str, ...]], dict[str, Any]]
    precheck_forward: Callable[..., dict[str, Any]] | None = None
    check_worker_serves: Callable[[str], dict[str, Any]] | None = None
    expected_deployed_sha: Callable[[], str | None] | None = None
    degradation_runner: Callable[..., dict[str, Any]] | None = None
    prepare_probability_table: Callable[..., dict[str, Any]] | None = None
    health_module: Any = None
    pipeline_status_reader: Callable[..., dict[str, Any] | str | None] | None = None
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc)
    run_id_fn: Callable[[], str] = lambda: uuid.uuid4().hex[:12]
    controller_source_sha: Callable[[], str] = lambda: os.environ.get("STOCKVISION_SOURCE_SHA", "").strip()
    policy_path: str | Path | None = None
    worker_provenance_path: str | Path | None = None
    readback_window_seconds: float = KV_READBACK_WINDOW_SECONDS
    readback_interval_seconds: float = KV_READBACK_INTERVAL_SECONDS
    monotonic_fn: Callable[[], float] = time.monotonic
    sleep_fn: Callable[[float], None] = time.sleep


def _default_runtime_key() -> str:
    path = Path(__file__).resolve().parent / "native_execution_behavior_release.json"
    return str(json.loads(path.read_text(encoding="utf-8"))["runtime_admission"])


def _default_bucket() -> Any:
    from google.cloud import storage

    return storage.Client().bucket(os.environ.get("GCS_BUCKET_NAME") or "stockvision-models")


def _default_precheck_forward(
    packet: dict[str, Any],
    *,
    learning_query: Callable[[str, list[Any]], list[dict[str, Any]]] | None = None,
    expected_baseline_pointer: dict[str, Any] | None = None,
    allow_existing_target_row: bool = False,
) -> dict[str, Any]:
    """Read-only pre-write publisher precheck using ``packet['ensemble_row']`` as virtual candidate (F2 / §14-3)."""
    from services.d1_domain_client import client_for_domain
    from services.model_artifact_registry import precheck_active8_ensemble_bundle_promotion

    q = learning_query or client_for_domain("learning").query
    row = packet["ensemble_row"]
    registry = q(
        "SELECT * FROM model_artifact_registry WHERE training_run_id=? AND candidate_type='oof_full_fit_release'",
        [row["training_run_id"]],
    )
    pointers = q("SELECT * FROM model_champion_pointers", [])
    return precheck_active8_ensemble_bundle_promotion(
        training_run_id=row["training_run_id"],
        registry_rows=registry,
        d1_pointers=pointers,
        ensemble_row=row,
        evaluation_business_date=packet["admission"]["business_date"],
        paper_admission=packet["admission"],
        runtime_approval=packet.get("approval"),
        learning_query=q,
        expected_baseline_pointer=expected_baseline_pointer,
        allow_existing_target_row=allow_existing_target_row,
    )


def _load_worker_compatible_shas_from_manifest(
    source_sha: str,
    provenance_path: str | Path | None = None,
) -> tuple[set[str], str | None]:
    """Load build-time baked Worker-compatible SHAs from ``r33_worker_unit_provenance.json`` (F2 / §14-15)."""
    path = Path(provenance_path) if provenance_path is not None else DEFAULT_WORKER_PROVENANCE_PATH
    if not path.is_file():
        return set(), None
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return set(), None
    if not isinstance(doc, dict) or doc.get("schema_version") != WORKER_PROVENANCE_SCHEMA:
        return set(), None
    declared_head = str(doc.get("controller_source_sha") or "").strip().lower()
    if not declared_head or declared_head != source_sha.strip().lower():
        return set(), None
    raw_shas = doc.get("worker_unit_compatible_shas")
    if not isinstance(raw_shas, list):
        return set(), None
    valid = {
        s.strip().lower()
        for s in raw_shas
        if isinstance(s, str) and _HEX40_RE.fullmatch(s.strip().lower())
    }
    return valid, str(path)


def _load_worker_compatible_shas_from_env(source_sha: str) -> set[str]:
    raw = os.environ.get("STOCKVISION_WORKER_COMPATIBLE_SHAS", "").strip()
    if not raw:
        return set()
    parsed = {
        tok.strip().lower()
        for tok in raw.split(",")
        if _HEX40_RE.fullmatch(tok.strip().lower())
    }
    return parsed if source_sha.strip().lower() in parsed else set()


def _default_check_worker_serves(
    source_sha: str,
    *,
    provenance_path: str | Path | None = None,
    fetch_health: Callable[[str], dict[str, Any]] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    max_attempts: int = 3,
    retry_delays: tuple[float, ...] = (2.0, 4.0),
) -> dict[str, Any]:
    """Verify the live Worker serves this controller source's Worker unit (F2 / §14-15 / F11).

    1. Retries ``/api/health`` up to ``max_attempts`` times on transient read errors.
    2. Strictly separates ``unreachable`` (``worker_health_unreachable``) from version
       ``mismatch`` (``worker_not_the_deployed_source``).
    3. Accepts exact SHA match, OR a live Worker SHA listed in the build-time
       ``r33_worker_unit_provenance.json`` manifest (computed from ``deploy_units`` at
       image build time so Cloud Run never needs ``.git``), OR ``STOCKVISION_WORKER_COMPATIBLE_SHAS``
       env, OR local ``deploy_units`` git history when running outside Docker.
    """
    import urllib.request

    norm_source = str(source_sha or "").strip().lower()
    worker_base = os.environ.get("STOCKVISION_WORKER_URL", "").strip().rstrip("/")
    url = (
        f"{worker_base}/api/health"
        if worker_base
        else "https://stockvision-worker.angus-solo-dev.workers.dev/api/health"
    )

    def _http_fetch(target_url: str) -> dict[str, Any]:
        req = urllib.request.Request(
            target_url,
            headers={"Cache-Control": "no-cache", "User-Agent": "stockvision-r33-auto-promotion"},
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            doc = json.loads(resp.read().decode("utf-8"))
        if not isinstance(doc, dict):
            raise ValueError("worker_health_not_object")
        return doc

    fetcher = fetch_health or _http_fetch
    live_sha = ""
    error_detail: str | None = None
    attempts = 0
    total_attempts = max(1, int(max_attempts))
    for attempt in range(1, total_attempts + 1):
        attempts = attempt
        try:
            doc = fetcher(url)
            candidate = ((doc.get("provenance") or {}).get("sourceSha")) if isinstance(doc, dict) else None
            if isinstance(candidate, str) and _HEX40_RE.fullmatch(candidate.strip().lower()):
                live_sha = candidate.strip().lower()
                error_detail = None
                break
            error_detail = f"worker_source_sha_invalid:{candidate!r}"
        except Exception as exc:
            error_detail = f"worker_health_unreadable:{type(exc).__name__}:{exc}"
        if attempt < total_attempts:
            delay = retry_delays[min(attempt - 1, len(retry_delays) - 1)] if retry_delays else 0.0
            if delay > 0:
                sleep_fn(delay)

    if not live_sha:
        return {
            "status": "unreachable",
            "live_worker_sha": "unreadable",
            "controller_source_sha": norm_source,
            "serves_source": False,
            "kv_config_blocked": True,
            "unreachable": True,
            "reason": "worker_health_unreachable",
            "attempts": attempts,
            "error": error_detail or "worker_health_unreadable",
        }

    serves = False
    match_source: str | None = None
    if norm_source and live_sha == norm_source:
        serves = True
        match_source = "exact_sha"
    if not serves and norm_source:
        manifest_shas, _ = _load_worker_compatible_shas_from_manifest(norm_source, provenance_path)
        if live_sha in manifest_shas:
            serves = True
            match_source = "build_provenance_manifest"
    if not serves and norm_source:
        env_shas = _load_worker_compatible_shas_from_env(norm_source)
        if live_sha in env_shas:
            serves = True
            match_source = "env_compatible_shas"
    if not serves and norm_source:
        # Local/CI checkout fallback when .git and tools/deploy_units.py are available.
        try:
            import deploy_units as _du

            if _du.is_ancestor(live_sha, norm_source):
                changed = _du.git("diff", "--name-only", live_sha, norm_source).splitlines()
                touched = (
                    _du.worker_unit_touched(changed)
                    if hasattr(_du, "worker_unit_touched")
                    else _du.touched_units(changed)["worker"]
                )
                if not touched:
                    serves = True
                    match_source = "git_deploy_units"
        except Exception:
            pass

    return {
        "status": "ok" if serves else "mismatch",
        "live_worker_sha": live_sha,
        "controller_source_sha": norm_source,
        "serves_source": serves,
        "kv_config_blocked": not serves,
        "unreachable": False,
        "reason": None if serves else "worker_not_the_deployed_source",
        "match_source": match_source,
        "attempts": attempts,
    }


def _default_prepare_probability_table(
    *,
    bundle: dict[str, Any],
    bundle_path: str,
    serving_table: dict[str, Any],
    bucket: Any,
    ops_query: Callable[[str, list[Any]], list[dict[str, Any]]],
) -> dict[str, Any]:
    """Call PR #854's single-owner ``r33_probability_table.prepare_probability_table`` (board#838 / #413)."""
    from services import r33_probability_table

    prep_fn = getattr(r33_probability_table, "prepare_probability_table", None)
    if prep_fn is None:
        return {"error": "prepare_probability_table_unavailable"}
    return prep_fn(
        bundle=bundle,
        bundle_path=bundle_path,
        serving_table=serving_table,
        bucket=bucket,
        ops_query=ops_query,
    )


def _default_promote_forward(packet: dict[str, Any], confirm: bool) -> dict[str, Any]:
    from services.d1_domain_client import client_for_domain
    from services.model_artifact_registry import (
        list_champion_pointers,
        run_active8_ensemble_bundle_promotion_controller,
    )

    learning = client_for_domain("learning")
    row = packet["ensemble_row"]
    registry = learning.query(
        "SELECT * FROM model_artifact_registry WHERE training_run_id=? AND candidate_type='oof_full_fit_release'",
        [row["training_run_id"]],
    )
    result = run_active8_ensemble_bundle_promotion_controller(
        training_run_id=row["training_run_id"],
        registry_rows=registry,
        d1_pointers=list_champion_pointers(),
        ensemble_artifact_id=row["artifact_id"],
        ensemble_payload_checksum=row["payload_checksum"],
        evaluation_business_date=packet["admission"]["business_date"],
        paper_admission=packet["admission"],
        confirm=confirm,
        reason="r33_auto_promotion",
    )
    result.pop("artifacts", None)
    if confirm and result.get("status") != "ok":
        raise RuntimeError("promotion_not_committed:" + str(result.get("decision")))
    return result


def _default_promote_reinstate(packet: dict[str, Any], confirm: bool) -> dict[str, Any]:
    from services.d1_domain_client import client_for_domain

    fn = getattr(r33_switch, "promote_r33_reinstate", None)
    if fn is not None:
        sig = inspect.signature(fn)
        client = client_for_domain("learning")
        if "learning_client" in sig.parameters:
            return fn(packet, learning_client=client, confirm=confirm)
        return fn(packet, d1_client=client, confirm=confirm)
    raise RuntimeError("r33_auto_promotion:reinstate_publisher_not_available")


def _default_rebuild_serving_table(
    bundle: dict[str, Any],
    merged_config: dict[str, Any],
    estimator: str,
    admission_of: dict[str, Any] | None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
    from services.r33_crossfit_serving import rebuild_and_check
    from services.r33_ensemble import round_trip_cost

    return rebuild_and_check(
        bundle,
        bucket=_default_bucket(),
        ops_query=client_proxy_for_domain(D1DataDomain.OPS).query,
        round_trip_cost=round_trip_cost(merged_config["fees"]),
        estimator=estimator,
        admission_of=admission_of,
    )


def _default_pipeline_status_reader(
    ops_query: Callable[[str, list[Any]], list[dict[str, Any]]],
    kv_read_fn: Callable[[str], Any] | None = None,
):
    """Read authoritative daily pipeline terminal receipt by ``signal_date`` (F3 / SPEC §14-4).

    Checks canonical ops D1 ``pipeline_stage_runs`` (``stage='pipeline_execution'``) for the
    target ``signal_date`` (falling back to Worker KV ``scheduler:run:pipeline:<signal_date>``).
    NEVER infers pipeline success from ``r33-serving-coverage`` existence or ``created_at >= as_of``;
    D1/KV read exceptions surface as ``status='unknown'`` with the error reason (never swallowed to None).
    """

    def _read(
        target_signal_date: str,
        *,
        cutover_completed_at: datetime | None = None,
    ) -> dict[str, Any]:
        # 1. Canonical ops D1 terminal stage receipt: pipeline_stage_runs (stage='pipeline_execution').
        try:
            rows = ops_query(
                "SELECT business_date, stage, canonical_run_id, status, last_error, "
                "started_at, completed_at, updated_at "
                "FROM pipeline_stage_runs "
                "WHERE stage = 'pipeline_execution' AND business_date = ? "
                "ORDER BY updated_at DESC LIMIT 1",
                [target_signal_date],
            )
        except Exception as exc:
            return {
                "status": "unknown",
                "run_date": target_signal_date,
                "error": f"pipeline_status_d1_error:{type(exc).__name__}:{exc}",
            }

        if rows:
            row = rows[0]
            ts = (
                _parse_utc_timestamp(row.get("completed_at"))
                or _parse_utc_timestamp(row.get("started_at"))
                or _parse_utc_timestamp(row.get("updated_at"))
            )
            if cutover_completed_at is not None and ts is not None and ts <= cutover_completed_at:
                return {"status": "pending", "run_date": target_signal_date, "source": "pipeline_stage_runs_pre_cutover"}
            raw_status = str(row.get("status") or "").strip().lower()
            if raw_status == "success":
                return {
                    "status": "success",
                    "run_date": target_signal_date,
                    "canonical_run_id": row.get("canonical_run_id"),
                    "completed_at": row.get("completed_at"),
                    "source": "pipeline_stage_runs",
                }
            if raw_status == "error":
                return {
                    "status": "failed",
                    "run_date": target_signal_date,
                    "canonical_run_id": row.get("canonical_run_id"),
                    "error": str(row.get("last_error") or ""),
                    "source": "pipeline_stage_runs",
                }
            if raw_status in ("queued", "running", "waiting"):
                return {
                    "status": "running",
                    "run_date": target_signal_date,
                    "canonical_run_id": row.get("canonical_run_id"),
                    "source": "pipeline_stage_runs",
                }
            return {
                "status": "unknown",
                "run_date": target_signal_date,
                "error": f"pipeline_stage_runs_unrecognized_status:{raw_status}",
            }

        # 2. Secondary terminal receipt: Worker KV scheduler:run:pipeline:<signal_date>.
        if kv_read_fn is not None:
            try:
                kv_log = kv_read_fn(f"scheduler:run:pipeline:{target_signal_date}")
            except Exception as exc:
                return {
                    "status": "unknown",
                    "run_date": target_signal_date,
                    "error": f"pipeline_status_kv_error:{type(exc).__name__}:{exc}",
                }
            if isinstance(kv_log, dict):
                ts = _parse_utc_timestamp(kv_log.get("timestamp"))
                if cutover_completed_at is not None and ts is not None and ts <= cutover_completed_at:
                    return {"status": "pending", "run_date": target_signal_date, "source": "scheduler_kv_pre_cutover"}
                kv_status = str(kv_log.get("status") or "").strip().lower()
                if kv_status == "success":
                    return {"status": "success", "run_date": target_signal_date, "source": "scheduler_kv"}
                if kv_status in ("error", "blocked"):
                    return {
                        "status": "failed",
                        "run_date": target_signal_date,
                        "error": str(kv_log.get("error") or kv_log.get("summary") or ""),
                        "source": "scheduler_kv",
                    }
                if kv_status in ("triggered", "running", "waiting"):
                    return {"status": "running", "run_date": target_signal_date, "source": "scheduler_kv"}
                return {
                    "status": "unknown",
                    "run_date": target_signal_date,
                    "error": f"scheduler_kv_unrecognized_status:{kv_status}",
                }

        return {"status": "pending", "run_date": target_signal_date, "source": "no_terminal_receipt"}

    return _read


def build_default_deps(*, policy_path: str | Path | None = None) -> AutoPromotionDeps:
    from services.active8_paper_admission import verify_active_approval
    from services.d1_domain_client import D1DataDomain, client_for_domain, client_proxy_for_domain
    from services.model_serving_resolver import resolve_serving_pool
    from services.worker_config_client import load_active_trading_config

    learning = client_for_domain("learning")
    paper = client_for_domain("paper")
    ops = client_proxy_for_domain(D1DataDomain.OPS)
    bucket = _default_bucket()
    return AutoPromotionDeps(
        kv_read=kv_read,
        kv_read_raw=kv_read_raw,
        kv_write=kv_write,
        snapshot_config=snapshot_config,
        load_merged_config=load_active_trading_config,
        verify_active_approval=verify_active_approval,
        learning_query=learning.query,
        learning_execute=learning.execute,
        paper_query=paper.query,
        ops_query=ops.query,
        bucket=bucket,
        runtime_key=_default_runtime_key,
        promote_forward=_default_promote_forward,
        promote_reinstate=_default_promote_reinstate,
        rebuild_serving_table=_default_rebuild_serving_table,
        resolve_serving_pool=lambda models: resolve_serving_pool(required_models=tuple(models)),
        precheck_forward=lambda packet, **kw: _default_precheck_forward(packet, learning_query=learning.query, **kw),
        check_worker_serves=_default_check_worker_serves,
        degradation_runner=None,
        prepare_probability_table=_default_prepare_probability_table,
        health_module=None,
        pipeline_status_reader=_default_pipeline_status_reader(ops.query, kv_read_fn=kv_read),
        policy_path=policy_path,
    )


# ── D1 learning table helpers (literal table names for writer inventory scanner, SPEC §14-9) ──


def _auto_promotion_table_exists(learning_query: Callable[[str, list[Any]], list[dict[str, Any]]]) -> bool:
    try:
        rows = learning_query(
            "SELECT name FROM sqlite_master WHERE type='table' AND name=?",
            [AUTO_PROMOTION_TABLE],
        )
    except Exception:
        return False
    return bool(rows and any(r.get("name") == AUTO_PROMOTION_TABLE for r in rows))


def _d1_get_cohort(
    learning_query: Callable[[str, list[Any]], list[dict[str, Any]]],
    cohort_id: str,
) -> dict[str, Any] | None:
    rows = learning_query("SELECT * FROM r33_auto_promotion_v1 WHERE cohort_id=?", [cohort_id])
    return dict(rows[0]) if rows else None


def _d1_find_active(
    learning_query: Callable[[str, list[Any]], list[dict[str, Any]]],
) -> dict[str, Any] | None:
    rows = learning_query(
        "SELECT * FROM r33_auto_promotion_v1 "
        "WHERE status IN ('rolling_back','rollback_failed','applied_unverified','applying') "
        "ORDER BY updated_at DESC LIMIT 1",
        [],
    )
    return dict(rows[0]) if rows else None


def _d1_upsert(
    learning_execute: Callable[[str, list[Any]], Any],
    *,
    cohort_id: str,
    status: str,
    now_iso: str,
    decision_checksum: str | None = None,
    packet_checksum: str | None = None,
    receipt_checksum: str | None = None,
    degradation_status: str | None = None,
    degradation_receipt_checksum: str | None = None,
    policy_checksum: str | None = None,
    hold_reason: str | None = None,
) -> None:
    clean_hold = hold_reason.strip() if isinstance(hold_reason, str) and hold_reason.strip() else None
    clean_deg_status = (
        degradation_status.strip()
        if isinstance(degradation_status, str) and degradation_status.strip()
        else None
    )
    learning_execute(
        "INSERT INTO r33_auto_promotion_v1 "
        "(cohort_id, status, decision_checksum, packet_checksum, receipt_checksum, "
        "degradation_status, degradation_receipt_checksum, policy_checksum, hold_reason, "
        "created_at, updated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
        "ON CONFLICT(cohort_id) DO UPDATE SET "
        "status=excluded.status, "
        "decision_checksum=COALESCE(excluded.decision_checksum, decision_checksum), "
        "packet_checksum=COALESCE(excluded.packet_checksum, packet_checksum), "
        "receipt_checksum=COALESCE(excluded.receipt_checksum, receipt_checksum), "
        "degradation_status=COALESCE(excluded.degradation_status, degradation_status), "
        "degradation_receipt_checksum=COALESCE(excluded.degradation_receipt_checksum, degradation_receipt_checksum), "
        "policy_checksum=COALESCE(excluded.policy_checksum, policy_checksum), "
        "hold_reason=excluded.hold_reason, "
        "updated_at=excluded.updated_at",
        [
            cohort_id,
            status,
            decision_checksum,
            packet_checksum,
            receipt_checksum,
            clean_deg_status,
            degradation_receipt_checksum,
            policy_checksum,
            clean_hold,
            now_iso,
            now_iso,
        ],
    )


# ── Core helpers for cutover observation, step execution, and rollback ──


def _observe_live_state(packet: dict[str, Any], deps: AutoPromotionDeps) -> dict[str, Any]:
    observed = {w["key"]: deps.kv_read(w["key"]) for w in packet["writes"].values()}
    rows = deps.learning_query(
        "SELECT * FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?",
        [packet["ensemble_row"]["artifact_id"]],
    )
    observed["r33_row"] = rows[0] if rows else None
    pointers = deps.learning_query("SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1", [])
    if len(pointers) != 1:
        raise RuntimeError("r33_auto_promotion:ensemble_pointer_cardinality")
    observed["pointer"] = pointers[0]
    return observed


def _extract_live_estimator(prior_grant: dict[str, Any], live_ensemble: dict[str, Any] | None) -> str:
    """Resolve the live serving estimator; fail-closed if absent or unrecognized (S3)."""
    from services.r33_crossfit_serving import ESTIMATOR, HINGE_ESTIMATOR, estimator_of

    if isinstance(live_ensemble, dict) and isinstance(live_ensemble.get("serving_calibration"), dict):
        try:
            est = estimator_of(live_ensemble["serving_calibration"])
            if est:
                return est
        except Exception:
            pass
    cal_path = (
        ((prior_grant.get("approved_r33_cutover") or {}).get("calibration") or {}).get("serving_table_path")
        if isinstance(prior_grant, dict)
        else None
    )
    if isinstance(cal_path, str):
        if "hinge" in cal_path:
            return HINGE_ESTIMATOR
        if "crossfit_serving_table.json" in cal_path:
            return ESTIMATOR
    raise RuntimeError("r33_auto_promotion:live_estimator_unknown")


def _extract_live_exit_rules(merged_config: dict[str, Any]) -> dict[str, Any]:
    raw_exit = merged_config.get("exit") if isinstance(merged_config, dict) else None
    if not isinstance(raw_exit, dict):
        raise RuntimeError("r33_auto_promotion:live_exit_rules_missing")
    rules = {k: raw_exit.get(k) for k in r33_switch.EXIT_FIELDS}
    if not r33_switch.valid_exit_rules(rules):
        raise RuntimeError("r33_auto_promotion:live_exit_rules_invalid")
    return rules


def _load_artifact_labels(bundle: dict[str, Any], bucket: Any) -> str:
    from services.r33_monthly_lifecycle import full_fit_label_known_max

    labels: dict[str, str] = {}
    invalid: dict[str, str] = {}
    for name, item in sorted((bundle.get("artifacts") or {}).items()):
        try:
            meta_raw = bucket.blob(item["metadata_path"]).download_as_bytes()
            meta = json.loads(meta_raw.decode("utf-8").lstrip("\ufeff"), parse_constant=_reject_json_constant)
            labels[name] = full_fit_label_known_max(
                meta,
                model_name=name,
                knowledge_cutoff_date=bundle["knowledge_cutoff_date"],
                pit_certification_sha256=(bundle.get("oof_checks") or {}).get("pit_certification_sha256"),
            )
        except Exception as exc:
            invalid[name] = str(exc)
    if invalid or not labels:
        raise RuntimeError("r33_artifact_label_attestation_invalid:" + json.dumps(invalid, sort_keys=True))
    return max(labels.values())


def _run_degradation_check(
    *,
    new_cohort: str,
    prior_cohort: str,
    serving_snapshot: Any,
    policy: dict[str, Any],
    deps: AutoPromotionDeps,
) -> dict[str, Any]:
    if deps.degradation_runner is not None:
        return deps.degradation_runner(
            new_cohort,
            prior_cohort,
            serving_snapshot,
            gcs=deps.bucket,
            policy=policy,
            ops_query=deps.ops_query,
        )
    from services import r33_degradation_check

    build_fn = getattr(r33_degradation_check, "build_for_cohort", None)
    if build_fn is None:
        raise RuntimeError("degradation_build_for_cohort_unavailable")
    return build_fn(
        new_cohort,
        prior_cohort,
        serving_snapshot,
        gcs=deps.bucket,
        policy=policy,
        ops_query=deps.ops_query,
    )


def _comparison_live_serving_models(deg_result: dict[str, Any], *, bucket: Any, live_cohort_id: str) -> list[str]:
    """Live roster, only when the non-regression comparison itself ran against that roster and cohort.

    The roster authority is the live cohort's sealed bundle (same owner as the manual cutover tool). The
    comparison must state its own serving_models / prev_cohort_id; neither is ever filled in for it.
    """
    from services.alpha_model_roster import r33_slot_order

    live = live_bundle_serving_models(bucket, live_cohort_id)
    compared = deg_result.get("serving_models")
    if not isinstance(compared, (list, tuple)) or not compared:
        raise RuntimeError("r33_auto_promotion:nonregression_comparison_serving_models_missing")
    if len(set(compared)) != len(compared) or list(r33_slot_order(compared)) != live:
        raise RuntimeError("r33_auto_promotion:nonregression_comparison_serving_models_mismatch")
    if deg_result.get("prev_cohort_id") != live_cohort_id:
        raise RuntimeError("r33_auto_promotion:nonregression_comparison_prev_cohort_mismatch")
    return live


def _merged_config_matches_eventually(
    expected_config: dict[str, Any],
    deps: AutoPromotionDeps,
) -> tuple[bool, str | None]:
    return merged_config_readback_eventually(
        expected_config,
        load_merged_config=deps.load_merged_config,
        window=deps.readback_window_seconds,
        interval=deps.readback_interval_seconds,
        clock=deps.monotonic_fn,
        sleep=deps.sleep_fn,
    )


def _active_approval_matches_eventually(
    admission: dict[str, Any],
    expected_approval: dict[str, Any],
    deps: AutoPromotionDeps,
) -> tuple[bool, dict[str, Any] | None]:
    return active_approval_readback_eventually(
        admission,
        expected_approval,
        verify_active_approval=deps.verify_active_approval,
        window=deps.readback_window_seconds,
        interval=deps.readback_interval_seconds,
        clock=deps.monotonic_fn,
        sleep=deps.sleep_fn,
    )


def _assert_step_boundary_safe(
    *,
    step: str,
    policy: dict[str, Any],
    deps: AutoPromotionDeps,
    lock: GcsLeaseLock | None,
    run_started_mono: float | None,
) -> None:
    """Single pre-write checkpoint (F9 lock renew, F13 time window, §14-7 budget, kill switch)."""
    # 1. Kill-switch re-read BEFORE EVERY write (SPEC §5 P2).
    live_mode = parse_auto_promotion_mode(deps.kv_read_raw(AUTO_PROMOTION_MODE_KEY))
    if live_mode != "on":
        raise KillSwitchHalted(step=step, observed_mode=live_mode)
    # 2. Execution window guard (F13).
    in_win, _ = _in_execution_window(deps.now_fn(), policy)
    if not in_win:
        raise ExecutionWindowClosed(step=step, reason="halted_outside_execution_window")
    # 3. Runtime budget guard (§14-7).
    max_run = int((policy.get("runtime") or {}).get("max_run_seconds") or 1500)
    if run_started_mono is not None and (deps.monotonic_fn() - run_started_mono) >= max_run:
        raise ExecutionWindowClosed(step=step, reason="halted_max_run_seconds_exceeded")
    # 4. GCS lease lock generation verification & renewal (F9).
    if lock is not None and not lock.verify_and_renew():
        raise LockLostError(step=step)


def _evaluate_worker_serves(source_sha: str, deps: AutoPromotionDeps) -> dict[str, Any]:
    """Run Worker version check (supporting build-time provenance path when default checker is used)."""
    checker = deps.check_worker_serves
    if checker is None:
        return {
            "status": "ok",
            "skipped": True,
            "controller_source_sha": source_sha,
            "serves_source": True,
            "kv_config_blocked": False,
            "unreachable": False,
        }
    try:
        sig = inspect.signature(checker)
        kwargs: dict[str, Any] = {}
        if "provenance_path" in sig.parameters and deps.worker_provenance_path is not None:
            kwargs["provenance_path"] = deps.worker_provenance_path
        if "sleep_fn" in sig.parameters:
            kwargs["sleep_fn"] = deps.sleep_fn
        result = checker(source_sha, **kwargs)
    except Exception as exc:
        return {
            "status": "unreachable",
            "live_worker_sha": "unreadable",
            "controller_source_sha": source_sha,
            "serves_source": False,
            "kv_config_blocked": True,
            "unreachable": True,
            "reason": "worker_health_unreachable",
            "error": f"{type(exc).__name__}:{exc}",
        }
    if not isinstance(result, dict):
        return {
            "status": "unreachable",
            "live_worker_sha": "unreadable",
            "controller_source_sha": source_sha,
            "serves_source": False,
            "kv_config_blocked": True,
            "unreachable": True,
            "reason": "worker_health_unreachable",
            "error": "worker_check_returned_non_dict",
        }
    # Normalize unreachable vs mismatch if a test stub returned only live_worker_sha='unreadable'.
    out = dict(result)
    if "unreachable" not in out:
        out["unreachable"] = (
            out.get("live_worker_sha") == "unreadable"
            or str(out.get("reason") or "") == "worker_health_unreachable"
        )
    return out


def _assert_worker_serves_or_raise(source_sha: str, deps: AutoPromotionDeps) -> dict[str, Any]:
    """Verify live Worker serves controller source SHA before kv-config/grant writes (F2 / F11)."""
    check = _evaluate_worker_serves(source_sha, deps)
    if check.get("unreachable"):
        raise WorkerHealthUnreachableError(str(check.get("error") or check.get("live_worker_sha") or "unreadable"))
    if check.get("kv_config_blocked") or check.get("serves_source") is not True:
        live = check.get("live_worker_sha", "unknown")
        raise RuntimeError(f"worker_not_the_deployed_source:{live}")
    return check


def _forward_packet_pointer_path(cohort_id: str) -> str:
    return f"{AUTO_PROMOTION_PREFIX}/{cohort_id}/current_packet.json"


def _load_active_forward_packet(
    bucket: Any,
    cohort_id: str,
) -> tuple[dict[str, Any] | None, str | None, str | None, dict[str, Any] | None]:
    """Load active forward packet via mutable ``current_packet.json``, falling back to legacy ``packet.json`` (F4)."""
    prefix = f"{AUTO_PROMOTION_PREFIX}/{cohort_id}"
    ptr_doc, _ = _read_gcs_json(bucket, _forward_packet_pointer_path(cohort_id))
    if isinstance(ptr_doc, dict) and not ptr_doc.get("unwound"):
        pkt_path = ptr_doc.get("packet_path")
        if isinstance(pkt_path, str) and pkt_path.strip():
            pkt, sha = _read_gcs_json(bucket, pkt_path.strip())
            if isinstance(pkt, dict) and sha is not None:
                return pkt, sha, pkt_path.strip(), ptr_doc
    if ptr_doc is None:
        legacy_path = f"{prefix}/packet.json"
        pkt, sha = _read_gcs_json(bucket, legacy_path)
        if isinstance(pkt, dict) and sha is not None:
            return pkt, sha, legacy_path, None
    return None, None, None, ptr_doc if isinstance(ptr_doc, dict) else None


def _forward_packet_any_step_written(packet: dict[str, Any], deps: AutoPromotionDeps) -> bool:
    """True iff at least one of the 5 forward cutover steps has already written its target state (F4).

    Inspects target (``after``) states directly rather than calling ``step_states`` so overnight
    changes to runtime-owned ``trading:config`` fields while all 5 steps are still pending NEVER
    misclassify an untouched cutover as half-written.
    """
    obs = _observe_live_state(packet, deps)
    writes = packet.get("writes") or {}
    for step_name in ("kv-config", "admission", "grant"):
        w = writes.get(step_name)
        if isinstance(w, dict) and digest(obs.get(w["key"])) == digest(w.get("after")):
            return True
    # Also detect if kv-config's l3_identity already switched to candidate (even if runtime fields moved after).
    kv_w = writes.get("kv-config")
    cand_cid = (packet.get("ensemble_row") or {}).get("cohort_id")
    if isinstance(kv_w, dict) and cand_cid:
        live_cfg = obs.get(kv_w["key"])
        live_l3_cid = (
            (((live_cfg.get("l4Distribution") or {}).get("artifact") or {}).get("l3_identity") or {}).get("cohort_id")
            if isinstance(live_cfg, dict)
            else None
        )
        if live_l3_cid == cand_cid:
            return True
    if obs.get("r33_row") is not None:
        return True
    if _pointer_identity(obs.get("pointer")) == _pointer_identity(packet.get("ensemble_row")):
        return True
    return False


def _packet_short_tag(packet: dict[str, Any]) -> str:
    cs = str(packet.get("packet_checksum") or "").strip()
    return cs[:12] if len(cs) >= 12 else digest(packet)[:12]


def _step_receipt_paths(prefix: str, step: str, packet: dict[str, Any]) -> tuple[str, str]:
    """Return ``(attempt_scoped_path, legacy_path)`` for a forward step receipt."""
    return f"{prefix}/steps/{step}-{_packet_short_tag(packet)}.json", f"{prefix}/steps/{step}.json"


def _h1_receipt_paths(prefix: str, packet: dict[str, Any]) -> tuple[str, str]:
    """Return ``(attempt_scoped_path, legacy_path)`` for an H1 receipt."""
    return f"{prefix}/health/h1-{_packet_short_tag(packet)}.json", f"{prefix}/health/h1.json"


_NON_TRANSIENT_FAILURE_TOKENS = (
    "publisher_dry_run_not_promotable",
    "promotion_not_committed",
    "live_state_drift",
    "stored_serving_table_differs",
    "r33_row_readback_mismatch",
    "worker_not_the_deployed_source",
    "r33_switch:",
    "cannot_unwind_committed_promotion",
)

_TRANSIENT_PLATFORM_FAILURE_TOKENS = (
    "worker_health_unreachable",
    "worker_health_unreadable",
    "kv_write_failed",
    "kv_write_transport_failed",
    "kv_readback_failed",
    "kv_unreadable",
    "d1_unreadable",
    "storage_unreadable",
    "worker_merged_config_not_the_granted_config",
    "active_grant_not_the_cutover_grant",
    "timeout",
    "timed out",
    "overloaded",
    "temporarily unavailable",
    "service unavailable",
    "bad gateway",
    "gateway timeout",
    "internal server error",
    "too many requests",
    "connection reset",
    "connection refused",
    "connection aborted",
    "network error",
    "network is unreachable",
    "network unreachable",
    "network timeout",
    "temporary failure in name resolution",
)

_TRANSIENT_HTTP_STATUS_RE = re.compile(
    r"(?:^|[^a-z0-9])(?:http|status|code|err|error|d1|kv|gcs|worker|api|response|ops|release)"
    r"[_:\s=-]{0,6}(?:429|500|502|503|504)(?:[^0-9]|$)"
    r"|(?:^|[^0-9])(?:429|500|502|503|504)[\s_:-]+(?:too[\s_]+many|internal|bad[\s_]+gateway|service[\s_]+unavailable|gateway[\s_]+timeout)"
)


def _is_transient_platform_failure(exc: Exception) -> bool:
    """True iff ``exc`` represents a transient platform/network/5xx failure eligible for §14-13 retry."""
    if isinstance(exc, WorkerHealthUnreachableError):
        return True
    msg = str(exc).lower()
    if any(tok in msg for tok in _NON_TRANSIENT_FAILURE_TOKENS):
        return False
    if isinstance(exc, (TimeoutError, ConnectionError, OSError)):
        return True
    from urllib.error import HTTPError, URLError

    if isinstance(exc, HTTPError):
        return int(getattr(exc, "code", 0) or 0) in (408, 429) or int(getattr(exc, "code", 0) or 0) >= 500
    if isinstance(exc, URLError):
        return True
    exc_code = getattr(exc, "code", None)
    # google.api_core codes are http.HTTPStatus members (an int subclass); 600+ is an application code.
    if (
        isinstance(exc_code, int)
        and not isinstance(exc_code, bool)
        and (exc_code in (408, 429) or 500 <= exc_code <= 599)
    ):
        return True
    if any(tok in msg for tok in _TRANSIENT_PLATFORM_FAILURE_TOKENS):
        return True
    if _TRANSIENT_HTTP_STATUS_RE.search(msg):
        return True
    return False


def _verify_four_places_reverted_to_prior(packet: dict[str, Any], deps: AutoPromotionDeps) -> bool:
    """Verify all 4 live stores are back at the prior cohort after forward unwind (SPEC §14-13)."""
    try:
        obs = _observe_live_state(packet, deps)
        for step_name in ("kv-config", "admission", "grant"):
            w = packet["writes"][step_name]
            if digest(obs.get(w["key"])) != digest(w["before"]):
                return False
        if obs.get("r33_row") is not None:
            return False
        if _pointer_identity(obs.get("pointer")) != _pointer_identity(packet.get("baseline_pointer")):
            return False
        prior_approval = packet["approval"]["prior_runtime_approval"]
        prior_cfg = prior_approval["configuration"]["trading_config"]
        ok_cfg, _ = _merged_config_matches_eventually(prior_cfg, deps)
        if not ok_cfg:
            return False
        ok_adm, _ = _active_approval_matches_eventually(packet["writes"]["admission"]["before"], prior_approval, deps)
        if not ok_adm:
            return False
        return True
    except Exception:
        return False


def _transient_retry_state_path(prefix: str) -> str:
    return f"{prefix}/transient_retry_state.json"


def _load_transient_retry_state(bucket: Any, prefix: str) -> dict[str, Any]:
    doc, _ = _read_gcs_json(bucket, _transient_retry_state_path(prefix))
    if isinstance(doc, dict):
        days = [d for d in (doc.get("trading_days") or []) if isinstance(d, str)]
        attempts = [a for a in (doc.get("attempts") or []) if isinstance(a, dict)]
        return {"trading_days": days, "attempts": attempts}
    return {"trading_days": [], "attempts": []}


def _record_transient_retry_attempt(
    bucket: Any,
    *,
    prefix: str,
    cohort_id: str,
    as_of: str,
    failed_step: str,
    reason: str,
    max_trading_days: int,
    now_iso: str,
) -> tuple[int, int, dict[str, Any]]:
    state = _load_transient_retry_state(bucket, prefix)
    trading_days = list(state["trading_days"])
    if as_of not in trading_days:
        trading_days.append(as_of)
    attempts = list(state["attempts"])
    attempt_num = len(attempts) + 1
    attempts.append(
        {
            "attempt": attempt_num,
            "as_of": as_of,
            "failed_step": failed_step,
            "reason": reason[:300],
            "recorded_at": now_iso,
        }
    )
    updated = {
        "cohort_id": cohort_id,
        "trading_days": trading_days,
        "attempts": attempts,
        "max_trading_days": max_trading_days,
        "updated_at": now_iso,
    }
    _write_mutable_json(bucket, _transient_retry_state_path(prefix), updated)
    return attempt_num, len(trading_days), updated


def _h2_platform_error_streak_path(prefix: str) -> str:
    return f"{prefix}/health/h2_platform_error_streak.json"


def _extract_single_model_platform_errors(
    h2_result: dict[str, Any],
    packet: dict[str, Any],
) -> dict[str, list[str]]:
    """Extract per-model platform error codes when >=1 model is missing while sibling models are normal."""
    cov = (h2_result.get("evidence") or {}).get("coverage")
    if not isinstance(cov, dict) or cov.get("pure_upstream_outage") is True:
        return {}
    platform_outage = cov.get("platform_outage") if isinstance(cov.get("platform_outage"), dict) else {}
    reasons = [str(r) for r in (h2_result.get("reasons") or []) if isinstance(r, str)]
    has_platform_reason = bool(platform_outage.get("is_platform_outage")) or any(
        r.startswith("platform_model_outage:") for r in reasons
    )
    if not has_platform_reason:
        return {}

    missing = sorted(
        {str(m).strip() for m in (cov.get("models_fully_missing") or []) if isinstance(m, str) and m.strip()}
    )
    roster_raw = cov.get("by_model_keys") or (packet.get("ensemble") or {}).get("model_order") or []
    roster = {str(m).strip() for m in roster_raw if isinstance(m, str) and m.strip()}
    # Require at least one sibling model to be healthy ("其他模型正常").
    if not missing or not (roster - set(missing)):
        return {}

    fallback_codes: list[str] = []
    if isinstance(platform_outage.get("platform_reasons"), list):
        fallback_codes = sorted(
            {str(c).strip().lower() for c in platform_outage["platform_reasons"] if isinstance(c, str) and c.strip()}
        )
    if not fallback_codes:
        for r in reasons:
            if r.startswith("platform_model_outage:"):
                parts = [p.strip().lower() for p in r.split(":", 1)[1].split(",") if p.strip()]
                fallback_codes.extend(parts)
        fallback_codes = sorted(set(fallback_codes))

    by_model_err = cov.get("model_errors_by_model") if isinstance(cov.get("model_errors_by_model"), dict) else {}
    out: dict[str, list[str]] = {}
    for model in missing:
        raw_err = by_model_err.get(model)
        codes: list[str] = []
        if isinstance(raw_err, dict):
            codes = sorted(
                {
                    str(k).strip().lower()
                    for k, v in raw_err.items()
                    if isinstance(k, str) and k.strip() and (not isinstance(v, (int, float)) or v > 0)
                }
            )
        elif isinstance(raw_err, (list, tuple)):
            codes = sorted({str(c).strip().lower() for c in raw_err if isinstance(c, str) and c.strip()})
        elif isinstance(raw_err, str) and raw_err.strip():
            codes = [raw_err.strip().lower()]
        if not codes:
            codes = list(fallback_codes)
        if codes:
            out[model] = codes
    return out


def _update_h2_platform_error_streak(
    bucket: Any,
    *,
    prefix: str,
    cohort_id: str,
    as_of: str,
    model_errors: dict[str, list[str]],
    now_iso: str,
) -> list[dict[str, Any]]:
    """Track consecutive trading days of identical (model, platform_error) and return pairs with >=2 days."""
    state_path = _h2_platform_error_streak_path(prefix)
    prev_doc, _ = _read_gcs_json(bucket, state_path)
    prev_streaks: dict[str, list[str]] = {}
    prev_last_as_of: str | None = None
    if isinstance(prev_doc, dict):
        prev_last_as_of = str(prev_doc.get("last_as_of") or "").strip() or None
        raw_streaks = prev_doc.get("streaks")
        if isinstance(raw_streaks, dict):
            for k, v in raw_streaks.items():
                if isinstance(k, str) and isinstance(v, list):
                    days = [d for d in v if isinstance(d, str) and d]
                    if days:
                        prev_streaks[k] = days

    active_keys: dict[str, tuple[str, str]] = {
        f"{model}::{code}": (model, code)
        for model, codes in sorted(model_errors.items())
        for code in codes
    }

    if not active_keys and not prev_streaks:
        return []

    new_streaks: dict[str, list[str]] = {}
    if prev_last_as_of == as_of:
        # Same trading day re-run: preserve existing streaks without double-counting.
        new_streaks = {k: list(v) for k, v in prev_streaks.items()}
        for key in active_keys:
            days = list(new_streaks.get(key) or [])
            if as_of not in days:
                days.append(as_of)
            new_streaks[key] = days
    else:
        for key in active_keys:
            prior = list(prev_streaks.get(key) or [])
            if as_of not in prior:
                prior.append(as_of)
            new_streaks[key] = prior

    _write_mutable_json(
        bucket,
        state_path,
        {
            "cohort_id": cohort_id,
            "last_as_of": as_of,
            "streaks": new_streaks,
            "updated_at": now_iso,
        },
    )

    repeated: list[dict[str, Any]] = []
    for key, (model, code) in sorted(active_keys.items()):
        days = new_streaks.get(key) or []
        if len(days) >= 2:
            repeated.append(
                {
                    "model": model,
                    "error_code": code,
                    "consecutive_trading_days": len(days),
                    "trading_days": list(days),
                }
            )
    return repeated


def _validate_controller_source_sha(deps: AutoPromotionDeps) -> tuple[str | None, str | None]:
    """Validate controller STOCKVISION_SOURCE_SHA in mode=on (F11).

    Returns ``(sha, None)`` on pass, or ``(None, hold_reason)`` on fail-closed (retryable hold).
    """
    current_sha = str(deps.controller_source_sha() or "").strip().lower()
    if not _HEX40_RE.fullmatch(current_sha):
        return None, "hold:controller_source_sha_missing"
    if deps.expected_deployed_sha is not None:
        expected = str(deps.expected_deployed_sha() or "").strip().lower()
        if not _HEX40_RE.fullmatch(expected) or current_sha != expected:
            return None, "hold:controller_source_sha_mismatch"
    return current_sha, None


def _pointer_identity(pointer: dict[str, Any] | None) -> dict[str, Any]:
    return {k: (pointer or {}).get(k) for k in r33_switch.IDENTITY_KEYS}


def _unwind_partial_forward(
    packet: dict[str, Any],
    deps: AutoPromotionDeps,
    *,
    failed_step: str | None = None,
) -> dict[str, Any]:
    """Unwind partially written forward cutover steps (uses AP-4 ``unwind_cutover_steps`` if merged)."""
    unwind_fn = getattr(r33_switch, "unwind_cutover_steps", None)
    if unwind_fn is not None:
        sig = inspect.signature(unwind_fn)
        kwargs: dict[str, Any] = {
            "kv_read": deps.kv_read,
            "kv_write": deps.kv_write,
            "load_merged_config": deps.load_merged_config,
            "snapshot_config": deps.snapshot_config,
        }
        # #784 F1 compat: support both renamed learning_query/learning_execute and legacy d1_query/d1_execute.
        if "learning_query" in sig.parameters:
            kwargs["learning_query"] = deps.learning_query
        elif "d1_query" in sig.parameters:
            kwargs["d1_query"] = deps.learning_query
        if "learning_execute" in sig.parameters:
            kwargs["learning_execute"] = deps.learning_execute
        elif "d1_execute" in sig.parameters:
            kwargs["d1_execute"] = deps.learning_execute
        if "failed_step" in sig.parameters and failed_step is not None:
            kwargs["failed_step"] = failed_step
        if "readback_window" in sig.parameters:
            kwargs["readback_window"] = deps.readback_window_seconds
        if "readback_interval" in sig.parameters:
            kwargs["readback_interval"] = deps.readback_interval_seconds
        if "clock" in sig.parameters:
            kwargs["clock"] = deps.monotonic_fn
        if "sleep" in sig.parameters:
            kwargs["sleep"] = deps.sleep_fn
        return unwind_fn(packet, **kwargs)

    # SPEC fallback when AP-4 is not yet merged on origin/main.
    steps_unwound: list[str] = []
    try:
        observed = _observe_live_state(packet, deps)
    except Exception as exc:
        return {
            "status": "rollback_failed",
            "unwound": False,
            "steps_unwound": steps_unwound,
            "unwind_failed_step": "observe",
            "unwind_error": str(exc),
        }
    if _pointer_identity(observed["pointer"]) == _pointer_identity(packet["ensemble_row"]):
        return {
            "status": "rollback_failed",
            "unwound": False,
            "steps_unwound": steps_unwound,
            "unwind_failed_step": "promotion",
            "unwind_error": "r33_switch:cannot_unwind_committed_promotion",
        }
    for step in ("r33-row", "grant", "admission", "kv-config"):
        try:
            if step == "r33-row":
                if observed["r33_row"] is not None or failed_step == "r33-row":
                    deps.learning_execute(
                        "DELETE FROM active8_ensemble_artifacts_v1 WHERE artifact_id=? "
                        "AND state='candidate' AND production_effect=0",
                        [packet["ensemble_row"]["artifact_id"]],
                    )
                    after = deps.learning_query(
                        "SELECT artifact_id FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?",
                        [packet["ensemble_row"]["artifact_id"]],
                    )
                    if after:
                        raise RuntimeError("r33_row_not_removed")
                    steps_unwound.append("r33-row")
                continue
            write = packet["writes"][step]
            live_val = deps.kv_read(write["key"])
            if digest(live_val) == digest(write["before"]) and step != failed_step:
                continue
            if digest(live_val) != digest(write["after"]) and step != failed_step:
                raise RuntimeError("live_value_changed_before_unwind:" + write["key"])
            restored = r33_switch.rollback_value(packet, step)
            if step == "kv-config":
                deps.snapshot_config(write["after"], restored, "r33_cutover_unwind_" + packet["packet_checksum"][:16])
            deps.kv_write(write["key"], restored)
            if step == "kv-config":
                prior_cfg = packet["approval"]["prior_runtime_approval"]["configuration"]["trading_config"]
                ok, _ = _merged_config_matches_eventually(prior_cfg, deps)
                if not ok:
                    raise RuntimeError("worker_merged_config_not_the_prior_config")
            steps_unwound.append(step)
        except Exception as exc:
            return {
                "status": "rollback_failed",
                "unwound": False,
                "steps_unwound": steps_unwound,
                "unwind_failed_step": step,
                "unwind_error": str(exc),
            }
    return {
        "status": "rolled_back",
        "unwound": True,
        "steps_unwound": steps_unwound,
        "unwind_failed_step": None,
        "unwind_error": None,
    }


def _build_reverse_cutover_packet(
    *,
    forward_packet: dict[str, Any],
    policy: dict[str, Any],
    policy_checksum: str,
    as_of: str,
    deps: AutoPromotionDeps,
) -> dict[str, Any]:
    """Prepare the 5-step reverse cutover packet targeting ``forward_packet['baseline_pointer']``."""
    from services.active8_paper_admission import KEY
    from services.r33_crossfit_serving import table_bytes
    from services.r33_monthly_lifecycle import BUNDLE_PREFIX

    prior_cohort_id = forward_packet["baseline_pointer"]["cohort_id"]
    prior_bundle_path = f"{BUNDLE_PREFIX}/{prior_cohort_id}/bundle.json"
    prior_bundle_raw = _read_gcs_bytes(deps.bucket, prior_bundle_path)
    if prior_bundle_raw is None:
        raise RuntimeError(f"r33_auto_promotion:prior_bundle_missing:{prior_bundle_path}")
    prior_bundle_sha = _sha256_bytes(prior_bundle_raw)
    prior_bundle = json.loads(prior_bundle_raw.decode("utf-8").lstrip("\ufeff"), parse_constant=_reject_json_constant)
    oof_raw = _read_gcs_bytes(deps.bucket, prior_bundle["oof_checks"]["path"])
    if oof_raw is None:
        raise RuntimeError("r33_auto_promotion:prior_oof_checks_missing")
    oof_checks_report = r33_switch.check_oof_checks_report(oof_raw, prior_bundle)

    raw_cfg = deps.kv_read("trading:config")
    old_admission = deps.kv_read(KEY)
    merged_cfg = deps.load_merged_config()
    active_grant = deps.verify_active_approval(old_admission)
    if not isinstance(active_grant, dict):
        raise RuntimeError("r33_auto_promotion:active_grant_missing_for_rollback")
    runtime_key = deps.runtime_key()
    pointers = deps.learning_query("SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1", [])
    heads = deps.paper_query("SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1", [])
    if len(pointers) != 1 or len(heads) != 1:
        raise RuntimeError("r33_auto_promotion:pointer_or_plan_head_cardinality")

    prior_rows = deps.learning_query(
        "SELECT payload_json FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?",
        [forward_packet["baseline_pointer"]["artifact_id"]],
    )
    prior_ensemble = json.loads(prior_rows[0]["payload_json"]) if prior_rows else None
    estimator = _extract_live_estimator(active_grant, prior_ensemble)
    prior_table = prior_ensemble.get("serving_calibration") if isinstance(prior_ensemble, dict) else None
    rebuilt_table, sanity = deps.rebuild_serving_table(prior_bundle, merged_cfg, estimator, prior_table)
    if prior_table is not None and table_bytes(rebuilt_table) != table_bytes(prior_table):
        raise RuntimeError("r33_auto_promotion:prior_serving_table_mismatch")

    training_label_known_max = _load_artifact_labels(prior_bundle, deps.bucket)
    exit_rules = _extract_live_exit_rules(merged_cfg)
    effective_signal_date = next_trading_day(as_of, read_holiday=deps.kv_read_raw)
    source_ref = f"r33_auto_promotion_policy:{policy_checksum}"
    now = deps.now_fn().astimezone(timezone.utc)
    wei_approval = {
        "approved": True,
        "scope": "paper",
        "approved_at": policy["approved_at"],
        "source_reference": source_ref,
    }
    source_evidence = {
        "evidence_files": {
            "policy": policy_checksum,
            "forward_packet": forward_packet["packet_checksum"],
            "prior_bundle": prior_bundle_sha,
            "prior_oof_checks": prior_bundle["oof_checks"]["checksum"],
        }
    }
    prep_fn = getattr(r33_switch, "prepare_reverse_cutover", None)
    if prep_fn is None:
        raise RuntimeError("r33_auto_promotion:prepare_reverse_cutover_not_available")
    packet = prep_fn(
        raw_config=raw_cfg,
        merged_config=merged_cfg,
        prior=active_grant,
        old_admission=old_admission,
        pointer=pointers[0],
        current_plan_id=heads[0]["plan_id"],
        bundle=prior_bundle,
        bundle_path=prior_bundle_path,
        bundle_sha256=prior_bundle_sha,
        serving_table=rebuilt_table,
        training_label_known_max=training_label_known_max,
        source_evidence=source_evidence,
        exit_rules=exit_rules,
        business_date=as_of,
        effective_signal_date=effective_signal_date,
        wei_approval=wei_approval,
        source_reference=source_ref,
        approved_at=_iso_utc(now),
        runtime_key=runtime_key,
        runtime_before=deps.kv_read(runtime_key),
        archive_uri=f"gs://{getattr(deps.bucket, 'name', 'stockvision-models')}/{prior_bundle_path}",
        serving_sanity=sanity,
        oof_checks_report=oof_checks_report,
        now=now,
    )
    packet["controller_source_sha"] = deps.controller_source_sha()
    packet["policy_checksum"] = policy_checksum
    r33_switch.seal(packet)
    return packet


def _write_mutable_json(bucket: Any, path: str, payload: dict[str, Any]) -> None:
    """Write small mutable pointer/state file (e.g. rollback/current_packet.json)."""
    blob = bucket.blob(path)
    blob.upload_from_string(_canonical_bytes(payload), content_type="application/json")


def _load_or_build_rollback_packet(
    *,
    cohort_id: str,
    forward_packet: dict[str, Any],
    policy: dict[str, Any],
    policy_checksum: str,
    as_of: str,
    run_id: str,
    deps: AutoPromotionDeps,
) -> tuple[dict[str, Any], str, bool]:
    """Load an in-flight rollback packet ONLY if steps remain half-written; otherwise rebuild fresh (F8).

    Returns ``(rollback_packet, packet_path, reused_existing)``.
    """
    rb_prefix = f"{AUTO_PROMOTION_PREFIX}/{cohort_id}/rollback"
    state_path = f"{rb_prefix}/current_packet.json"
    state_doc, _ = _read_gcs_json(deps.bucket, state_path)

    candidate_path: str | None = None
    if isinstance(state_doc, dict) and not state_doc.get("unwound"):
        p = state_doc.get("packet_path")
        if isinstance(p, str) and p.strip():
            candidate_path = p.strip()
    elif state_doc is None:
        # Backward compat with legacy rollback/packet.json if already half-applied.
        legacy_path = f"{rb_prefix}/packet.json"
        if _read_gcs_bytes(deps.bucket, legacy_path) is not None:
            candidate_path = legacy_path

    if candidate_path is not None:
        existing_pkt, _ = _read_gcs_json(deps.bucket, candidate_path)
        if isinstance(existing_pkt, dict):
            try:
                obs = _observe_live_state(existing_pkt, deps)
                st = r33_switch.step_states(existing_pkt, obs)
                any_step_done = any(st.get(step) == "done" for step in r33_switch.STEPS)
            except Exception:
                any_step_done = False
            if any_step_done:
                return existing_pkt, candidate_path, True

    # No half-written steps (fresh rollback OR previous attempt unwound cleanly) -> build fresh packet!
    new_packet = _build_reverse_cutover_packet(
        forward_packet=forward_packet,
        policy=policy,
        policy_checksum=policy_checksum,
        as_of=as_of,
        deps=deps,
    )
    new_path = f"{rb_prefix}/packet-{run_id}.json"
    _write_once_json(deps.bucket, new_path, new_packet)
    _write_mutable_json(
        deps.bucket,
        state_path,
        {
            "packet_path": new_path,
            "packet_checksum": new_packet.get("packet_checksum"),
            "unwound": False,
            "updated_at": _iso_utc(deps.now_fn()),
        },
    )
    return new_packet, new_path, False


def _execute_rollback_for_cohort(
    *,
    cohort_id: str,
    forward_packet: dict[str, Any],
    trigger_reason: str,
    policy: dict[str, Any],
    policy_checksum: str,
    as_of: str,
    run_id: str,
    deps: AutoPromotionDeps,
    lock: GcsLeaseLock | None = None,
    run_started_mono: float | None = None,
) -> dict[str, Any]:
    """Execute (or resume) reverse cutover to the prior R33 cohort via AP-4 ``execute_reverse_cutover``."""
    # F13: Rollback must also avoid intraday trading and 21:40-00:10 CD/evening-chain windows.
    in_win, win_info = _in_execution_window(deps.now_fn(), policy)
    if not in_win:
        return {
            "status": "wait",
            "mode": "on",
            "cohort_id": cohort_id,
            "reason": "outside_execution_window",
            "window": win_info,
            "policy_checksum": policy_checksum,
        }

    # F11: Validate source SHA before rollback writes.
    current_sha, sha_hold = _validate_controller_source_sha(deps)
    if sha_hold is not None or current_sha is None:
        return {
            "status": "held",
            "mode": "on",
            "cohort_id": cohort_id,
            "hold_reason": sha_hold or "hold:controller_source_sha_missing",
            "reason": sha_hold or "hold:controller_source_sha_missing",
            "retryable": True,
            "policy_checksum": policy_checksum,
        }

    now_iso = _iso_utc(deps.now_fn())
    _d1_upsert(
        deps.learning_execute,
        cohort_id=cohort_id,
        status="rolling_back",
        now_iso=now_iso,
        packet_checksum=forward_packet.get("packet_checksum"),
        policy_checksum=policy_checksum,
        hold_reason=trigger_reason,
    )

    rb_prefix = f"{AUTO_PROMOTION_PREFIX}/{cohort_id}/rollback"
    state_path = f"{rb_prefix}/current_packet.json"
    try:
        rollback_packet, rollback_packet_path, reused_packet = _load_or_build_rollback_packet(
            cohort_id=cohort_id,
            forward_packet=forward_packet,
            policy=policy,
            policy_checksum=policy_checksum,
            as_of=as_of,
            run_id=run_id,
            deps=deps,
        )
    except Exception as exc:
        err_receipt = {
            "status": "rollback_failed",
            "cohort_id": cohort_id,
            "trigger_reason": trigger_reason,
            "error": str(exc),
            "policy_checksum": policy_checksum,
            "recorded_at": _iso_utc(deps.now_fn()),
        }
        _, r_sha = _write_once_json(deps.bucket, f"{rb_prefix}/result-{run_id}.json", err_receipt)
        _d1_upsert(
            deps.learning_execute,
            cohort_id=cohort_id,
            status="rollback_failed",
            now_iso=_iso_utc(deps.now_fn()),
            receipt_checksum=r_sha,
            policy_checksum=policy_checksum,
            hold_reason=f"rollback_prepare_failed:{exc}",
        )
        return {
            "status": "rollback_failed",
            "severity": "critical",
            "mode": "on",
            "cohort_id": cohort_id,
            "reason": f"rollback_prepare_failed:{exc}",
            "trigger_reason": trigger_reason,
            "policy_checksum": policy_checksum,
        }

    # F11: On resume of a mid-way rollback packet, verify controller source SHA has not drifted.
    if reused_packet:
        pkt_sha = str(rollback_packet.get("controller_source_sha") or "").strip().lower()
        if pkt_sha and pkt_sha != current_sha:
            halt_doc = {
                "status": "halted_by_source_sha_mismatch",
                "phase": "rollback",
                "cohort_id": cohort_id,
                "packet_source_sha": pkt_sha,
                "current_source_sha": current_sha,
                "policy_checksum": policy_checksum,
                "recorded_at": _iso_utc(deps.now_fn()),
            }
            _write_once_json(deps.bucket, f"{rb_prefix}/halt-sha-{run_id}.json", halt_doc)
            return {
                "status": "halted_by_source_sha_mismatch",
                "mode": "on",
                "cohort_id": cohort_id,
                "reason": "controller_source_sha_changed_since_prepare",
                "policy_checksum": policy_checksum,
            }

    exec_fn = getattr(r33_switch, "execute_reverse_cutover", None)
    if exec_fn is None:
        err = "r33_auto_promotion:execute_reverse_cutover_not_available"
        err_receipt = {
            "status": "rollback_failed",
            "cohort_id": cohort_id,
            "trigger_reason": trigger_reason,
            "error": err,
            "policy_checksum": policy_checksum,
            "recorded_at": _iso_utc(deps.now_fn()),
        }
        _, r_sha = _write_once_json(deps.bucket, f"{rb_prefix}/result-{run_id}.json", err_receipt)
        _d1_upsert(
            deps.learning_execute,
            cohort_id=cohort_id,
            status="rollback_failed",
            now_iso=_iso_utc(deps.now_fn()),
            receipt_checksum=r_sha,
            policy_checksum=policy_checksum,
            hold_reason=err,
        )
        return {
            "status": "rollback_failed",
            "severity": "critical",
            "mode": "on",
            "cohort_id": cohort_id,
            "reason": err,
            "trigger_reason": trigger_reason,
            "policy_checksum": policy_checksum,
        }

    def _before_rollback_step(step: str) -> None:
        _assert_step_boundary_safe(
            step=step,
            policy=policy,
            deps=deps,
            lock=lock,
            run_started_mono=run_started_mono,
        )

    exec_sig = inspect.signature(exec_fn)
    exec_kwargs: dict[str, Any] = {
        "now": deps.now_fn().astimezone(timezone.utc),
        "kv_read": deps.kv_read,
        "kv_write": deps.kv_write,
        "load_merged_config": deps.load_merged_config,
        "verify_active_approval": deps.verify_active_approval,
        "promote_reinstate": lambda pkt: deps.promote_reinstate(pkt, True),
        "snapshot_config": deps.snapshot_config,
        "read_serving_table": lambda p: _read_gcs_bytes(deps.bucket, p),
        "before_step": _before_rollback_step,
    }
    if "learning_query" in exec_sig.parameters:
        exec_kwargs["learning_query"] = deps.learning_query
    elif "d1_query" in exec_sig.parameters:
        exec_kwargs["d1_query"] = deps.learning_query
    if "check_worker_serves" in exec_sig.parameters and deps.check_worker_serves is not None:
        exec_kwargs["check_worker_serves"] = lambda: _assert_worker_serves_or_raise(current_sha, deps)
    if "readback_window" in exec_sig.parameters:
        exec_kwargs["readback_window"] = deps.readback_window_seconds
    if "readback_interval" in exec_sig.parameters:
        exec_kwargs["readback_interval"] = deps.readback_interval_seconds
    if "clock" in exec_sig.parameters:
        exec_kwargs["clock"] = deps.monotonic_fn
    if "sleep" in exec_sig.parameters:
        exec_kwargs["sleep"] = deps.sleep_fn

    try:
        rb_result = exec_fn(rollback_packet, **exec_kwargs)
    except KillSwitchHalted as halted:
        halt_doc = {
            "status": "halted_by_kill_switch",
            "phase": "rollback",
            "cohort_id": cohort_id,
            "halted_before_step": halted.step,
            "observed_mode": halted.observed_mode,
            "policy_checksum": policy_checksum,
            "recorded_at": _iso_utc(deps.now_fn()),
        }
        _write_once_json(deps.bucket, f"{rb_prefix}/halt-{halted.step}-{run_id}.json", halt_doc)
        return {
            "status": "halted_by_kill_switch",
            "mode": halted.observed_mode,
            "cohort_id": cohort_id,
            "halted_before_step": halted.step,
            "reason": "halted_by_kill_switch",
            "policy_checksum": policy_checksum,
        }
    except LockLostError as lost:
        return {
            "status": "lock_lost",
            "mode": "on",
            "cohort_id": cohort_id,
            "failed_step": lost.step,
            "reason": "lock_lost",
            "policy_checksum": policy_checksum,
        }
    except ExecutionWindowClosed as win_exc:
        halt_doc = {
            "status": "wait",
            "phase": "rollback",
            "cohort_id": cohort_id,
            "halted_before_step": win_exc.step,
            "reason": win_exc.reason,
            "policy_checksum": policy_checksum,
            "recorded_at": _iso_utc(deps.now_fn()),
        }
        _write_once_json(deps.bucket, f"{rb_prefix}/halt-window-{win_exc.step}-{run_id}.json", halt_doc)
        return {
            "status": "wait",
            "mode": "on",
            "cohort_id": cohort_id,
            "halted_before_step": win_exc.step,
            "reason": win_exc.reason,
            "policy_checksum": policy_checksum,
        }

    # Surface boundary-stop signals if execute_reverse_cutover returned them inside rb_result.
    if isinstance(rb_result, dict):
        rb_status = str(rb_result.get("status") or "")
        rb_err = str(rb_result.get("error") or "")
        if rb_status == "halted_by_kill_switch" or "halted_by_kill_switch:" in rb_err:
            err_parts = rb_err.split(":")
            step_name = (
                str(rb_result.get("halted_before_step") or "")
                or (err_parts[1] if len(err_parts) > 1 else str(rb_result.get("failed_step") or "unknown"))
            )
            obs_mode = err_parts[2] if len(err_parts) > 2 else "off"
            halt_doc = {
                "status": "halted_by_kill_switch",
                "phase": "rollback",
                "cohort_id": cohort_id,
                "halted_before_step": step_name,
                "observed_mode": obs_mode,
                "policy_checksum": policy_checksum,
                "recorded_at": _iso_utc(deps.now_fn()),
            }
            _write_once_json(deps.bucket, f"{rb_prefix}/halt-{step_name}-{run_id}.json", halt_doc)
            return {
                "status": "halted_by_kill_switch",
                "mode": obs_mode,
                "cohort_id": cohort_id,
                "halted_before_step": step_name,
                "reason": "halted_by_kill_switch",
                "policy_checksum": policy_checksum,
            }
        if rb_status == "lock_lost" or "lock_lost:" in rb_err:
            return {
                "status": "lock_lost",
                "mode": "on",
                "cohort_id": cohort_id,
                "failed_step": rb_result.get("failed_step"),
                "reason": "lock_lost",
                "policy_checksum": policy_checksum,
            }
        if "halted_outside_execution_window:" in rb_err or "halted_max_run_seconds_exceeded:" in rb_err:
            reason_tag = "halted_max_run_seconds_exceeded" if "halted_max_run_seconds_exceeded:" in rb_err else "halted_outside_execution_window"
            return {
                "status": "wait",
                "mode": "on",
                "cohort_id": cohort_id,
                "halted_before_step": rb_result.get("failed_step"),
                "reason": reason_tag,
                "policy_checksum": policy_checksum,
            }

    # F8: Record whether rollback unwound cleanly (so next retry discards stale rollback packet).
    if isinstance(rb_result, dict) and (rb_result.get("unwound") is True or rb_result.get("status") == "rolled_back"):
        _write_mutable_json(
            deps.bucket,
            state_path,
            {
                "packet_path": rollback_packet_path,
                "packet_checksum": rollback_packet.get("packet_checksum"),
                "unwound": True,
                "completed": rb_result.get("status") == "rolled_back",
                "updated_at": _iso_utc(deps.now_fn()),
            },
        )

    receipt = {
        "cohort_id": cohort_id,
        "trigger_reason": trigger_reason,
        "rollback_packet_path": rollback_packet_path,
        "rollback_result": rb_result,
        "policy_checksum": policy_checksum,
        "recorded_at": _iso_utc(deps.now_fn()),
    }
    _, r_sha = _write_once_json(deps.bucket, f"{rb_prefix}/result-{run_id}.json", receipt)
    final_status = "rolled_back" if rb_result.get("status") == "rolled_back" else "rollback_failed"
    _d1_upsert(
        deps.learning_execute,
        cohort_id=cohort_id,
        status=final_status,
        now_iso=_iso_utc(deps.now_fn()),
        receipt_checksum=r_sha,
        policy_checksum=policy_checksum,
        hold_reason=trigger_reason if final_status == "rolled_back" else str(rb_result.get("error") or "rollback_failed"),
    )
    out: dict[str, Any] = {
        "status": final_status,
        "mode": "on",
        "cohort_id": cohort_id,
        "reason": trigger_reason if final_status == "rolled_back" else str(rb_result.get("error") or "rollback_failed"),
        "trigger_reason": trigger_reason,
        "rollback": rb_result,
        "receipt_checksum": r_sha,
        "policy_checksum": policy_checksum,
    }
    if final_status == "rollback_failed":
        out["severity"] = "critical"
    return out


def _execute_forward_steps_and_h1(
    *,
    cohort_id: str,
    packet: dict[str, Any],
    policy: dict[str, Any],
    policy_checksum: str,
    as_of: str,
    run_id: str,
    deps: AutoPromotionDeps,
    health_mod: Any,
    h0_result: dict[str, Any] | None = None,
    lock: GcsLeaseLock | None = None,
    run_started_mono: float | None = None,
) -> dict[str, Any]:
    """Execute (or resume) the 5 forward cutover steps in ``mode=on``, then run H1."""
    now = deps.now_fn().astimezone(timezone.utc)
    _call_r33_switch_validate_packet(packet, now=now, rollback=False, policy=policy)
    granted_cfg = packet["approval"]["configuration"]["trading_config"]
    prefix = f"{AUTO_PROMOTION_PREFIX}/{cohort_id}"

    # F11: Verify controller source SHA matches the packet before continuing writes.
    current_sha, sha_hold = _validate_controller_source_sha(deps)
    if sha_hold is not None or current_sha is None:
        return {
            "status": "held",
            "mode": "on",
            "cohort_id": cohort_id,
            "hold_reason": sha_hold or "hold:controller_source_sha_missing",
            "reason": sha_hold or "hold:controller_source_sha_missing",
            "retryable": True,
            "policy_checksum": policy_checksum,
        }
    pkt_sha = str(packet.get("controller_source_sha") or "").strip().lower()
    if pkt_sha != current_sha:
        halt_doc = {
            "status": "halted_by_source_sha_mismatch",
            "phase": "forward",
            "cohort_id": cohort_id,
            "packet_source_sha": pkt_sha,
            "current_source_sha": current_sha,
            "policy_checksum": policy_checksum,
            "recorded_at": _iso_utc(deps.now_fn()),
        }
        _write_once_json(deps.bucket, f"{prefix}/halt-sha-{run_id}.json", halt_doc)
        return {
            "status": "halted_by_source_sha_mismatch",
            "mode": "on",
            "cohort_id": cohort_id,
            "reason": "controller_source_sha_changed_since_prepare",
            "policy_checksum": policy_checksum,
        }

    try:
        observed = _observe_live_state(packet, deps)
        states = r33_switch.step_states(packet, observed)
    except RuntimeError as exc:
        if "live_state_drift" in str(exc):
            return {
                "status": "drift",
                "mode": "on",
                "cohort_id": cohort_id,
                "reason": str(exc),
                "policy_checksum": policy_checksum,
            }
        raise

    # Pre-write check_prior remains strict single-read fail-closed (SPEC §14-5).
    if states["kv-config"] == "pending":
        old_adm = packet["writes"]["admission"]["before"]
        r33_switch.check_prior(
            packet["approval"]["prior_runtime_approval"],
            live_prior=deps.verify_active_approval(old_adm),
            merged_config=deps.load_merged_config(),
            admission=old_adm,
            pointer=observed["pointer"],
        )

    steps_executed: list[str] = []
    any_written = False
    probability_table_alert: str | None = None
    for step in r33_switch.STEPS:
        try:
            observed = _observe_live_state(packet, deps)
            states = r33_switch.step_states(packet, observed)
        except RuntimeError as exc:
            if "live_state_drift" in str(exc):
                return {
                    "status": "drift",
                    "mode": "on",
                    "cohort_id": cohort_id,
                    "reason": str(exc),
                    "steps_executed": steps_executed,
                    "policy_checksum": policy_checksum,
                }
            raise

        if states[step] == "done":
            # F7: Post-write verification on already-done step uses 90s bounded readback.
            if step == "kv-config":
                ok, _ = _merged_config_matches_eventually(granted_cfg, deps)
                if not ok:
                    raise RuntimeError("worker_merged_config_not_the_granted_config")
            if step == "grant":
                ok, _ = _active_approval_matches_eventually(packet["admission"], packet["approval"], deps)
                if not ok:
                    raise RuntimeError("active_grant_not_the_cutover_grant")
            # F4/F6: Ensure step receipt exists (e.g. crash after promotion commit before writing step receipt).
            step_path, legacy_step_path = _step_receipt_paths(prefix, step, packet)
            existing_step_doc, _ = _read_gcs_json(deps.bucket, step_path)
            if existing_step_doc is None:
                existing_step_doc, _ = _read_gcs_json(deps.bucket, legacy_step_path)
            if existing_step_doc is None:
                backfill_receipt = {
                    "step": step,
                    "status": "done",
                    "cohort_id": cohort_id,
                    "packet_checksum": packet["packet_checksum"],
                    "policy_checksum": policy_checksum,
                    "detail": {"recovered_from_live_state": True},
                    "completed_at": _iso_utc(deps.now_fn()),
                }
                _write_once_or_reuse_json(deps.bucket, step_path, backfill_receipt)
            elif step == "r33-row":
                prev_alert = (existing_step_doc.get("detail") or {}).get("probability_table_alert")
                if isinstance(prev_alert, str) and prev_alert:
                    probability_table_alert = prev_alert
            continue

        # Pre-write checkpoint: kill switch + execution window + runtime budget + lock verify/renew (F9/F13/§14-7).
        try:
            _assert_step_boundary_safe(
                step=step,
                policy=policy,
                deps=deps,
                lock=lock,
                run_started_mono=run_started_mono,
            )
        except KillSwitchHalted as halted:
            halt_receipt = {
                "status": "halted_by_kill_switch",
                "cohort_id": cohort_id,
                "halted_before_step": step,
                "observed_mode": halted.observed_mode,
                "step_states": states,
                "steps_executed": steps_executed,
                "policy_checksum": policy_checksum,
                "recorded_at": _iso_utc(deps.now_fn()),
            }
            _, halt_sha = _write_once_json(deps.bucket, f"{prefix}/halt-{step}-{run_id}.json", halt_receipt)
            return {
                "status": "halted_by_kill_switch",
                "mode": halted.observed_mode,
                "cohort_id": cohort_id,
                "halted_before_step": step,
                "reason": "halted_by_kill_switch",
                "step_states": states,
                "steps_executed": steps_executed,
                "receipt_checksum": halt_sha,
                "policy_checksum": policy_checksum,
            }
        except LockLostError:
            # F9: NEVER unwind on lock loss (another active runner may now own and mutate the cutover).
            return {
                "status": "lock_lost",
                "mode": "on",
                "cohort_id": cohort_id,
                "failed_step": step,
                "reason": "lock_lost",
                "step_states": states,
                "steps_executed": steps_executed,
                "policy_checksum": policy_checksum,
            }
        except ExecutionWindowClosed as win_exc:
            # F13 / §14-7: Stop cleanly at step boundary without unwinding.
            halt_receipt = {
                "status": "wait",
                "cohort_id": cohort_id,
                "halted_before_step": step,
                "reason": win_exc.reason,
                "step_states": states,
                "steps_executed": steps_executed,
                "policy_checksum": policy_checksum,
                "recorded_at": _iso_utc(deps.now_fn()),
            }
            _, halt_sha = _write_once_json(deps.bucket, f"{prefix}/halt-window-{step}-{run_id}.json", halt_receipt)
            return {
                "status": "wait",
                "mode": "on",
                "cohort_id": cohort_id,
                "halted_before_step": step,
                "reason": win_exc.reason,
                "step_states": states,
                "steps_executed": steps_executed,
                "receipt_checksum": halt_sha,
                "policy_checksum": policy_checksum,
            }

        try:
            step_detail: dict[str, Any] = {}
            if step in packet["writes"]:
                write = packet["writes"][step]
                if step != "kv-config":
                    ok, _ = _merged_config_matches_eventually(granted_cfg, deps)
                    if not ok:
                        raise RuntimeError("worker_merged_config_not_the_granted_config")
                if deps.kv_read(write["key"]) != write["before"]:
                    raise RuntimeError("live_state_drift:live_value_changed_before_write:" + write["key"])
                if step == "kv-config":
                    # F11: Worker must serve deployed controller source before kv-config write.
                    step_detail["worker_check"] = _assert_worker_serves_or_raise(current_sha, deps)
                    step_detail["snapshot_id"] = deps.snapshot_config(
                        write["before"],
                        write["after"],
                        "r33_auto_promotion_" + packet["packet_checksum"][:16],
                    )
                    if deps.kv_read(write["key"]) != write["before"]:
                        raise RuntimeError("live_state_drift:live_value_changed_before_write:" + write["key"])
                if step == "grant":
                    # F11: Re-verify Worker unit before grant write as well.
                    step_detail["worker_check"] = _assert_worker_serves_or_raise(current_sha, deps)
                deps.kv_write(write["key"], write["after"])
                any_written = True
                if step == "kv-config":
                    # F7: 90s bounded readback for Worker merged config.
                    ok, _ = _merged_config_matches_eventually(granted_cfg, deps)
                    if not ok:
                        raise RuntimeError("worker_merged_config_not_the_granted_config")
                if step == "grant":
                    ok, _ = _active_approval_matches_eventually(packet["admission"], packet["approval"], deps)
                    if not ok:
                        raise RuntimeError("active_grant_not_the_cutover_grant")
                step_detail["key"] = write["key"]
                step_detail["to_checksum"] = digest(write["after"])
            elif step == "r33-row":
                from services.r33_crossfit_serving import table_bytes

                ok_cfg, _ = _merged_config_matches_eventually(granted_cfg, deps)
                if not ok_cfg:
                    raise RuntimeError("worker_merged_config_not_the_granted_config")
                ok_grant, _ = _active_approval_matches_eventually(packet["admission"], packet["approval"], deps)
                if not ok_grant:
                    raise RuntimeError("active_grant_not_the_cutover_grant")
                st_path = packet["approval"]["approved_r33_cutover"]["calibration"]["serving_table_path"]
                st_body = table_bytes(packet["serving_table"])
                st_blob = deps.bucket.blob(st_path)
                try:
                    st_blob.upload_from_string(st_body, content_type="application/json", if_generation_match=0)
                except Exception as exc:
                    if not _is_precondition_failed(exc):
                        raise
                if st_blob.download_as_bytes() != st_body:
                    raise RuntimeError("stored_serving_table_differs")
                # Board#838 / #413: Upload checksum-bound direction probability table using shared helper;
                # failure MUST NOT block r33-row D1 INSERT, but records receipt & emits alert.
                prob_res = upload_probability_table_for_packet(deps.bucket, packet)
                if prob_res.get("probability_table_path"):
                    step_detail["probability_table_path"] = prob_res["probability_table_path"]
                if prob_res.get("probability_table"):
                    step_detail["probability_table"] = prob_res["probability_table"]
                if prob_res.get("alert"):
                    probability_table_alert = str(prob_res["alert"])
                    step_detail["probability_table_alert"] = probability_table_alert
                    logger.warning(
                        "[R33AutoPromo] probability table warning for cohort=%s (%s); continuing r33-row cutover",
                        cohort_id,
                        probability_table_alert,
                    )
                row = packet["ensemble_row"]
                expected_cols = (
                    "artifact_id",
                    "cohort_id",
                    "training_run_id",
                    "knowledge_cutoff_date",
                    "schema_version",
                    "payload_json",
                    "payload_checksum",
                    "base_artifact_set_checksum",
                    "validation_decision",
                    "validation_json",
                    "archive_uri",
                )
                if set(row) != set(expected_cols):
                    raise RuntimeError("r33_ensemble_row_columns_unexpected")
                deps.learning_execute(
                    """
                    INSERT INTO active8_ensemble_artifacts_v1 (
                      artifact_id, cohort_id, training_run_id, knowledge_cutoff_date,
                      schema_version, payload_json, payload_checksum,
                      base_artifact_set_checksum, validation_decision, validation_json,
                      archive_uri, state, production_effect
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'candidate', 0)
                    ON CONFLICT(artifact_id) DO NOTHING
                    """,
                    [row[c] for c in expected_cols],
                )
                any_written = True
                if r33_switch.step_states(packet, _observe_live_state(packet, deps))["r33-row"] != "done":
                    raise RuntimeError("r33_row_readback_mismatch")
                step_detail["serving_table_path"] = st_path
                step_detail["artifact_id"] = row["artifact_id"]
            elif step == "promotion":
                ok_cfg, _ = _merged_config_matches_eventually(granted_cfg, deps)
                if not ok_cfg:
                    raise RuntimeError("worker_merged_config_not_the_granted_config")
                ok_grant, _ = _active_approval_matches_eventually(packet["admission"], packet["approval"], deps)
                if not ok_grant:
                    raise RuntimeError("active_grant_not_the_cutover_grant")
                # F2 / SPEC §14-3: Real publisher dry-run AFTER r33-row INSERT and BEFORE commit;
                # failure here triggers unwind of the 4 prior steps.
                pub_dry = deps.promote_forward(packet, False)
                if not isinstance(pub_dry, dict) or pub_dry.get("status") != "dry_run" or pub_dry.get("can_promote") is not True:
                    raise RuntimeError("publisher_dry_run_not_promotable:" + str(pub_dry))
                step_detail["publisher_dry_run"] = pub_dry
                promo = deps.promote_forward(packet, True)
                any_written = True
                if not isinstance(promo, dict) or promo.get("status") != "ok":
                    raise RuntimeError("promotion_not_committed:" + str(promo))
                step_detail["promotion"] = promo

            post_states = r33_switch.step_states(packet, _observe_live_state(packet, deps))
            if post_states[step] != "done":
                raise RuntimeError("step_readback_not_done:" + step)
            step_receipt = {
                "step": step,
                "status": "done",
                "cohort_id": cohort_id,
                "packet_checksum": packet["packet_checksum"],
                "policy_checksum": policy_checksum,
                "detail": step_detail,
                "completed_at": _iso_utc(deps.now_fn()),
            }
            step_path_scoped, _ = _step_receipt_paths(prefix, step, packet)
            _write_once_or_reuse_json(deps.bucket, step_path_scoped, step_receipt)
            steps_executed.append(step)
        except Exception as exc:
            if "live_state_drift" in str(exc):
                return {
                    "status": "drift",
                    "mode": "on",
                    "cohort_id": cohort_id,
                    "failed_step": step,
                    "reason": str(exc),
                    "steps_executed": steps_executed,
                    "policy_checksum": policy_checksum,
                }
            # F6: If promotion already committed (e.g. crash while writing steps/promotion receipt),
            # DO NOT unwind or mark rollback_failed — stay in `applying` so next run completes receipt & runs H1!
            if step == "promotion":
                try:
                    cur_obs = _observe_live_state(packet, deps)
                    if _pointer_identity(cur_obs["pointer"]) == _pointer_identity(packet["ensemble_row"]):
                        raise
                except RuntimeError:
                    raise
            # Mid-way failure after partial writes (before promotion committed): unwind in reverse order.
            # Also unwind if prior steps were already written in an earlier run (e.g. promotion dry-run failed on resume).
            had_prior_writes = any_written or bool(steps_executed) or any(
                states.get(prev_step) == "done" for prev_step in ("kv-config", "admission", "grant", "r33-row")
            )
            if had_prior_writes:
                unwind = _unwind_partial_forward(packet, deps, failed_step=step)
                now_iso = _iso_utc(deps.now_fn())
                unwind_ok = unwind.get("status") == "rolled_back" and unwind.get("unwound") is not False
                transient_fail = _is_transient_platform_failure(exc)
                four_places_ok = _verify_four_places_reverted_to_prior(packet, deps) if unwind_ok else False
                eligible_for_retry = unwind_ok and transient_fail and four_places_ok
                unwind_receipt = {
                    "cohort_id": cohort_id,
                    "failed_step": step,
                    "error": str(exc),
                    "transient_platform_failure": transient_fail,
                    "four_places_verified_reverted": four_places_ok,
                    "eligible_for_transient_retry": eligible_for_retry,
                    "unwind": unwind,
                    "policy_checksum": policy_checksum,
                    "recorded_at": now_iso,
                }
                _, u_sha = _write_once_json(
                    deps.bucket,
                    f"{prefix}/rollback/unwind-{step}-{run_id}.json",
                    unwind_receipt,
                )
                if eligible_for_retry:
                    # Mark current forward packet unwound so next trading day rebuilds from live values.
                    ptr_doc, _ = _read_gcs_json(deps.bucket, _forward_packet_pointer_path(cohort_id))
                    _write_mutable_json(
                        deps.bucket,
                        _forward_packet_pointer_path(cohort_id),
                        {
                            **(ptr_doc if isinstance(ptr_doc, dict) else {}),
                            "packet_checksum": packet.get("packet_checksum"),
                            "unwound": True,
                            "updated_at": now_iso,
                        },
                    )
                    max_retry_days = int((policy.get("transient_unwind_retry") or {}).get("max_trading_days") or 3)
                    attempt_num, day_num, _ = _record_transient_retry_attempt(
                        deps.bucket,
                        prefix=prefix,
                        cohort_id=cohort_id,
                        as_of=as_of,
                        failed_step=step,
                        reason=f"step_failed:{step}:{exc}",
                        max_trading_days=max_retry_days,
                        now_iso=now_iso,
                    )
                    if day_num < max_retry_days:
                        # SPEC §14-13 (Wei 12/22 AQ): Retryable state (D1 'decided', NOT terminal 'rolled_back'),
                        # notify with attempt count, auto-retry next trading day up to max_trading_days.
                        retry_reason = f"transient_unwind_retry:{day_num}/{max_retry_days}:step_failed:{step}:{exc}"
                        _d1_upsert(
                            deps.learning_execute,
                            cohort_id=cohort_id,
                            status="decided",
                            now_iso=now_iso,
                            receipt_checksum=u_sha,
                            policy_checksum=policy_checksum,
                            hold_reason=retry_reason,
                        )
                        return {
                            "status": "error",
                            "mode": "on",
                            "cohort_id": cohort_id,
                            "failed_step": step,
                            "reason": retry_reason,
                            "retryable": True,
                            "retry_attempt": attempt_num,
                            "retry_trading_day": day_num,
                            "max_retry_trading_days": max_retry_days,
                            "unwind": unwind,
                            "receipt_checksum": u_sha,
                            "policy_checksum": policy_checksum,
                        }
                    # 3rd trading day still failed -> terminal rolled_back, notify manual cutover required.
                    exhausted_reason = (
                        f"transient_unwind_retry_exhausted:{day_num}/{max_retry_days}:"
                        f"manual_cutover_required:step_failed:{step}:{exc}"
                    )
                    _d1_upsert(
                        deps.learning_execute,
                        cohort_id=cohort_id,
                        status="rolled_back",
                        now_iso=now_iso,
                        receipt_checksum=u_sha,
                        policy_checksum=policy_checksum,
                        hold_reason=exhausted_reason,
                    )
                    return {
                        "status": "rolled_back",
                        "mode": "on",
                        "cohort_id": cohort_id,
                        "failed_step": step,
                        "reason": exhausted_reason,
                        "retryable": False,
                        "retry_attempt": attempt_num,
                        "retry_trading_day": day_num,
                        "max_retry_trading_days": max_retry_days,
                        "manual_cutover_required": True,
                        "unwind": unwind,
                        "receipt_checksum": u_sha,
                        "policy_checksum": policy_checksum,
                    }

                final_status = "rolled_back" if unwind_ok else "rollback_failed"
                _d1_upsert(
                    deps.learning_execute,
                    cohort_id=cohort_id,
                    status=final_status,
                    now_iso=now_iso,
                    receipt_checksum=u_sha,
                    policy_checksum=policy_checksum,
                    hold_reason=f"step_failed:{step}:{exc}",
                )
                out: dict[str, Any] = {
                    "status": final_status,
                    "mode": "on",
                    "cohort_id": cohort_id,
                    "failed_step": step,
                    "reason": f"step_failed:{step}:{exc}",
                    "unwind": unwind,
                    "receipt_checksum": u_sha,
                    "policy_checksum": policy_checksum,
                }
                if final_status == "rollback_failed":
                    out["severity"] = "critical"
                return out
            raise

    # All 5 steps done -> H1 immediate post-write health check (AP-5).
    # F4: Reuse already-written H1 receipt matching this packet_checksum on crash-before-D1 retry.
    h1_path, legacy_h1_path = _h1_receipt_paths(prefix, packet)
    existing_h1, existing_h1_sha = _read_gcs_json(deps.bucket, h1_path)
    if existing_h1 is None:
        existing_h1, existing_h1_sha = _read_gcs_json(deps.bucket, legacy_h1_path)
    if (
        isinstance(existing_h1, dict)
        and existing_h1_sha is not None
        and existing_h1.get("packet_checksum") == packet["packet_checksum"]
        and existing_h1.get("status") in ("pass", "fail_attributable", "inconclusive")
    ):
        h1_result = {
            "status": existing_h1["status"],
            "reasons": list(existing_h1.get("reasons") or []),
            "evidence": existing_h1.get("evidence") or {},
        }
        h1_sha = existing_h1_sha
    else:
        final_states = r33_switch.step_states(packet, _observe_live_state(packet, deps))
        # F7: Bounded 90s readback before H1 so KV edge cache lag never triggers spurious H1 rollback.
        _, active_approval = _active_approval_matches_eventually(packet["admission"], packet["approval"], deps)
        _, worker_merged_digest = _merged_config_matches_eventually(granted_cfg, deps)
        resolver_checks = deps.resolve_serving_pool(tuple(packet["ensemble"]["model_order"]))
        h1_result = health_mod.h1(
            step_states=final_states,
            active_approval=active_approval,
            packet=packet,
            worker_merged_digest=worker_merged_digest,
            resolver_checks=resolver_checks,
        )
        h1_receipt = {
            **h1_result,
            "cohort_id": cohort_id,
            "packet_checksum": packet["packet_checksum"],
            "policy_checksum": policy_checksum,
            "checked_at": _iso_utc(deps.now_fn()),
        }
        _, h1_sha = _write_once_or_reuse_json(deps.bucket, h1_path, h1_receipt)

    if h1_result["status"] != "pass":
        trigger = "h1_failed:" + ",".join(h1_result.get("reasons") or ["unknown"])
        return _execute_rollback_for_cohort(
            cohort_id=cohort_id,
            forward_packet=packet,
            trigger_reason=trigger,
            policy=policy,
            policy_checksum=policy_checksum,
            as_of=as_of,
            run_id=run_id,
            deps=deps,
            lock=lock,
            run_started_mono=run_started_mono,
        )

    _d1_upsert(
        deps.learning_execute,
        cohort_id=cohort_id,
        status="applied_unverified",
        now_iso=_iso_utc(deps.now_fn()),
        packet_checksum=packet["packet_checksum"],
        receipt_checksum=h1_sha,
        policy_checksum=policy_checksum,
        hold_reason=None,
    )
    res: dict[str, Any] = {
        "status": "applied_unverified",
        "mode": "on",
        "cohort_id": cohort_id,
        "packet_checksum": packet["packet_checksum"],
        "receipt_checksum": h1_sha,
        "steps_executed": steps_executed,
        "h0": h0_result,
        "h1": h1_result,
        "policy_checksum": policy_checksum,
    }
    if probability_table_alert:
        res["probability_table_alert"] = probability_table_alert
    return res


def _resolve_cutover_completed_at(
    *,
    cohort_id: str,
    packet: dict[str, Any],
    deps: AutoPromotionDeps,
) -> datetime | None:
    """Resolve the UTC timestamp when forward cutover completed (for §14-6b first-night H2)."""
    prefix = f"{AUTO_PROMOTION_PREFIX}/{cohort_id}"
    h1_scoped, h1_legacy = _h1_receipt_paths(prefix, packet)
    for h1_candidate in (h1_scoped, h1_legacy):
        h1_doc, _ = _read_gcs_json(deps.bucket, h1_candidate)
        if isinstance(h1_doc, dict):
            ts = _parse_utc_timestamp(h1_doc.get("checked_at"))
            if ts is not None:
                return ts
    promo_scoped, promo_legacy = _step_receipt_paths(prefix, "promotion", packet)
    for promo_candidate in (promo_scoped, promo_legacy):
        promo_doc, _ = _read_gcs_json(deps.bucket, promo_candidate)
        if isinstance(promo_doc, dict):
            ts = _parse_utc_timestamp(promo_doc.get("completed_at"))
            if ts is not None:
                return ts
    ts = _parse_utc_timestamp((packet.get("approval") or {}).get("approved_at"))
    return ts


def _filter_post_cutover_coverage_rows(
    coverage_rows: list[dict[str, Any]],
    *,
    cutover_completed_at: datetime | None,
    cutover_tw_date: str | None,
) -> list[dict[str, Any]]:
    """Keep ONLY coverage rows produced after cutover completion (Wei 12/22 AQ §14-6b)."""
    filtered: list[dict[str, Any]] = []
    for row in coverage_rows:
        if not isinstance(row, dict):
            continue
        ts = _parse_utc_timestamp(row.get("created_at"))
        if cutover_completed_at is not None and ts is not None:
            if ts > cutover_completed_at:
                filtered.append(row)
            continue
        # Fallback when row has no parseable created_at: compare signal_date >= cutover_tw_date.
        raw_meta = row.get("meta") if "meta" in row else row
        meta = None
        if isinstance(raw_meta, dict):
            meta = raw_meta
        elif isinstance(raw_meta, str):
            try:
                meta = json.loads(raw_meta)
            except Exception:
                meta = None
        sig_date = meta.get("signal_date") if isinstance(meta, dict) else None
        if cutover_tw_date is None or (isinstance(sig_date, str) and sig_date >= cutover_tw_date):
            filtered.append(row)
    return filtered


def _call_pipeline_status_reader(
    reader: Callable[..., Any],
    target_signal_date: str,
    *,
    cutover_completed_at: datetime | None,
) -> Any:
    try:
        sig = inspect.signature(reader)
        if "cutover_completed_at" in sig.parameters:
            return reader(target_signal_date, cutover_completed_at=cutover_completed_at)
    except (ValueError, TypeError):
        pass
    return reader(target_signal_date)


def _evaluate_h2_for_cohort(
    *,
    cohort_id: str,
    as_of: str,
    run_id: str,
    policy: dict[str, Any],
    policy_checksum: str,
    deps: AutoPromotionDeps,
    health_mod: Any,
    lock: GcsLeaseLock | None = None,
    run_started_mono: float | None = None,
) -> dict[str, Any]:
    """Run H2 post-pipeline verification for an ``applied_unverified`` cohort (F3 / §14-4 / §14-6b)."""
    prefix = f"{AUTO_PROMOTION_PREFIX}/{cohort_id}"
    packet, _, _, _ = _load_active_forward_packet(deps.bucket, cohort_id)
    if packet is None:
        return {
            "status": "inconclusive",
            "mode": "on",
            "cohort_id": cohort_id,
            "reason": "applied_packet_missing",
            "policy_checksum": policy_checksum,
        }

    trading_today = tw_is_trading_day(as_of, read_holiday=deps.kv_read_raw)
    cutover_completed_at = _resolve_cutover_completed_at(cohort_id=cohort_id, packet=packet, deps=deps)
    cutover_business_date = (packet.get("admission") or {}).get("business_date")
    cutover_tw_date = (
        cutover_completed_at.astimezone(TW_TZ).date().isoformat()
        if cutover_completed_at is not None
        else (cutover_business_date if isinstance(cutover_business_date, str) and _ISO_DATE_RE.fullmatch(cutover_business_date) else None)
    )
    eff_date = (
        ((packet.get("approval") or {}).get("approved_r33_cutover") or {})
        .get("first_night", {})
        .get("effective_signal_date")
    )
    # Wei 12/22 AQ §14-6b: Include the first night (evening D 21:45 after D 20:30 cutover) in H2!
    # At TW 20:30 on day as_of (e.g. D+1), evening-chain for as_of has NOT started yet (runs 21:45),
    # so the latest due signal_date is prev_trading_day(as_of) = D (or as_of itself if now is post-evening-chain
    # or as_of == cutover_tw_date).
    now_tw = deps.now_fn().astimezone(TW_TZ)
    first_night_date = cutover_tw_date or eff_date
    if now_tw.date().isoformat() == as_of and (now_tw.hour * 60 + now_tw.minute) < (21 * 60 + 45):
        if cutover_tw_date is not None and as_of > cutover_tw_date:
            target_signal_date = prev_trading_day(as_of, read_holiday=deps.kv_read_raw)
        else:
            target_signal_date = as_of
    else:
        target_signal_date = as_of

    # Count trading days whose evening-chain should have completed since first_night_date.
    if first_night_date is not None and _ISO_DATE_RE.fullmatch(first_night_date):
        if now_tw.date().isoformat() == as_of and (now_tw.hour * 60 + now_tw.minute) < (21 * 60 + 45) and as_of <= first_night_date:
            waited_days = 0
        else:
            waited_days = count_trading_days_between(first_night_date, target_signal_date, read_holiday=deps.kv_read_raw)
    else:
        waited_days = 0

    raw_coverage_rows = deps.ops_query(
        "SELECT level, cron_name, message, meta, created_at FROM system_logs "
        "WHERE cron_name = 'r33-serving-coverage' ORDER BY created_at DESC LIMIT 20",
        [],
    )
    coverage_rows = _filter_post_cutover_coverage_rows(
        raw_coverage_rows,
        cutover_completed_at=cutover_completed_at,
        cutover_tw_date=cutover_tw_date,
    )
    plan_rows = deps.paper_query(
        "SELECT p.* FROM l4_portfolio_head_v1 h "
        "JOIN l4_portfolio_plans_v1 p ON h.plan_id = p.plan_id "
        "WHERE h.account_id = 1",
        [],
    )
    plan_head = plan_rows[0] if plan_rows else None
    pipeline_status = (
        _call_pipeline_status_reader(
            deps.pipeline_status_reader,
            target_signal_date,
            cutover_completed_at=cutover_completed_at,
        )
        if deps.pipeline_status_reader is not None
        else None
    )

    # Pass cutover_completed_at to AP-5 h2() when supported; otherwise project an in-memory view
    # of packet with effective_signal_date = min(eff_date, first_night_date) ONLY for the H2 call
    # (sealed packet.json keeps its original effective_signal_date per §14-6b).
    h2_sig = inspect.signature(health_mod.h2)
    h2_kwargs: dict[str, Any] = {
        "coverage_rows": coverage_rows,
        "plan_head": plan_head,
        "is_trading_day": trading_today,
        "pipeline_status": pipeline_status,
        "max_wait_trading_days": policy["h2"]["max_wait_trading_days"],
        "waited_trading_days": waited_days,
    }
    if "cutover_completed_at" in h2_sig.parameters:
        h2_kwargs["packet"] = packet
        h2_kwargs["cutover_completed_at"] = _iso_utc(cutover_completed_at) if cutover_completed_at else None
    else:
        h2_packet = packet
        if first_night_date and eff_date and first_night_date < eff_date:
            h2_packet = deepcopy(packet)
            h2_packet["approval"]["approved_r33_cutover"]["first_night"]["effective_signal_date"] = first_night_date
        h2_kwargs["packet"] = h2_packet

    h2_result = health_mod.h2(**h2_kwargs)
    h2_receipt = {
        **h2_result,
        "cohort_id": cohort_id,
        "as_of": as_of,
        "target_signal_date": target_signal_date,
        "cutover_completed_at": _iso_utc(cutover_completed_at) if cutover_completed_at else None,
        "waited_trading_days": waited_days,
        "packet_checksum": packet["packet_checksum"],
        "policy_checksum": policy_checksum,
        "checked_at": _iso_utc(deps.now_fn()),
    }
    h2_path = f"{prefix}/health/h2-{as_of}.json"
    try:
        _, h2_sha = _write_once_or_reuse_json(deps.bucket, h2_path, h2_receipt)
    except RuntimeError as exc:
        if "write_once_receipt_conflict:" not in str(exc):
            raise
        _, h2_sha = _write_once_json(deps.bucket, f"{prefix}/health/h2-{as_of}-{run_id}.json", h2_receipt)

    h2_status = h2_result["status"]
    reasons = h2_result.get("reasons") or []

    if h2_status == "pass":
        _d1_upsert(
            deps.learning_execute,
            cohort_id=cohort_id,
            status="verified",
            now_iso=_iso_utc(deps.now_fn()),
            receipt_checksum=h2_sha,
            policy_checksum=policy_checksum,
            hold_reason=None,
        )
        return {
            "status": "verified",
            "mode": "on",
            "cohort_id": cohort_id,
            "receipt_checksum": h2_sha,
            "h2": h2_result,
            "policy_checksum": policy_checksum,
        }

    if h2_status == "wait":
        return {
            "status": "wait",
            "mode": "on",
            "cohort_id": cohort_id,
            "reason": ",".join(reasons) or "wait",
            "receipt_checksum": h2_sha,
            "h2": h2_result,
            "policy_checksum": policy_checksum,
        }

    if h2_status == "inconclusive":
        # Wei 12/05 #6: do NOT rollback on inconclusive; notify operator & re-evaluate next trading day.
        # PR #776 CR S1 / PR #785 CR r3 S1: Escalate when the same model hits the same platform error
        # on 2+ consecutive trading days while sibling models are healthy (possible new-cohort defect).
        single_model_errors = _extract_single_model_platform_errors(h2_result, packet)
        repeated = _update_h2_platform_error_streak(
            deps.bucket,
            prefix=prefix,
            cohort_id=cohort_id,
            as_of=as_of,
            model_errors=single_model_errors,
            now_iso=_iso_utc(deps.now_fn()),
        )
        out_inc: dict[str, Any] = {
            "status": "inconclusive",
            "mode": "on",
            "cohort_id": cohort_id,
            "reason": ",".join(reasons) or "inconclusive",
            "receipt_checksum": h2_sha,
            "h2": h2_result,
            "policy_checksum": policy_checksum,
        }
        if repeated:
            max_days = max(item["consecutive_trading_days"] for item in repeated)
            pair_labels = ",".join(f"{item['model']}:{item['error_code']}" for item in repeated)
            out_inc["severity"] = "high"
            out_inc["escalated_alert"] = True
            out_inc["repeated_model_platform_errors"] = repeated
            out_inc["operator_warning"] = (
                f"repeated_single_model_platform_error({max_days}d:{pair_labels}): "
                "同模型同一種平台錯誤連續發生且其他模型正常，可能是新名單造成的，請人工判斷要不要回滾"
            )
            out_inc["reason"] = (
                f"repeated_single_model_platform_error:{pair_labels}:{max_days}d|"
                + (",".join(reasons) or "inconclusive")
            )
        return out_inc

    # fail_attributable -> automatic reverse cutover to prior R33 cohort.
    trigger = "h2_fail_attributable:" + (",".join(reasons) or "unknown")
    return _execute_rollback_for_cohort(
        cohort_id=cohort_id,
        forward_packet=packet,
        trigger_reason=trigger,
        policy=policy,
        policy_checksum=policy_checksum,
        as_of=as_of,
        run_id=run_id,
        deps=deps,
        lock=lock,
        run_started_mono=run_started_mono,
    )


def _validate_rehearsal(rehearsal: Any, mode: str) -> dict[str, str] | None:
    """Validate dry_run-only ``rehearsal`` payload (SPEC §14-1: ``assume_live_cohort`` and/or ``cohort_id``)."""
    if rehearsal is None:
        return None
    if mode != "dry_run":
        raise AutoPromotionBadRequest("rehearsal_only_allowed_in_dry_run")
    if not isinstance(rehearsal, dict):
        raise AutoPromotionBadRequest("rehearsal_must_be_object")
    extra = set(rehearsal) - {"assume_live_cohort", "cohort_id"}
    if extra:
        raise AutoPromotionBadRequest("rehearsal_unexpected_keys:" + ",".join(sorted(extra)))
    out: dict[str, str] = {}
    assume = rehearsal.get("assume_live_cohort")
    if assume is not None:
        if not isinstance(assume, str) or not assume.strip():
            raise AutoPromotionBadRequest("rehearsal_assume_live_cohort_invalid")
        out["assume_live_cohort"] = assume.strip()
    target_cid = rehearsal.get("cohort_id")
    if target_cid is not None:
        if not isinstance(target_cid, str) or not target_cid.strip():
            raise AutoPromotionBadRequest("rehearsal_cohort_id_invalid")
        out["cohort_id"] = target_cid.strip()
    if not out:
        raise AutoPromotionBadRequest("rehearsal_assume_live_cohort_or_cohort_id_required")
    return out


def _is_permanent_degradation_error(exc: Exception) -> bool:
    """Distinguish permanent sealed-content errors from transient GCS/network/5xx errors (SPEC §14-2, §14-10)."""
    msg = str(exc).lower()
    if isinstance(exc, ValueError) and any(tok in msg for tok in _PERMANENT_DEGRADATION_ERROR_TOKENS):
        return True
    if any(
        tok in msg
        for tok in (
            "prior_oof_missing",
            "serving_member_untrained",
            "incompatible_oof_semantics",
            "checksum_mismatch",
            "schema_invalid",
        )
    ):
        return True
    return False


def _verify_min_prior_cohorts_retained(
    *,
    candidate_cohort_id: str,
    candidate_cutoff: str | None,
    effective_live_cohort: str,
    min_prior_retained: int,
    rehearsal_bypass: bool,
    deps: AutoPromotionDeps,
) -> tuple[bool, dict[str, Any]]:
    """Enforce ``min_prior_cohorts_retained`` before prepare (S2; strictly prior cohorts only)."""
    from services.r33_monthly_lifecycle import BUNDLE_PREFIX

    prior_candidates: list[str] = []
    if effective_live_cohort and effective_live_cohort != candidate_cohort_id:
        prior_candidates.append(effective_live_cohort)

    def _is_prior(cid: str, cutoff: str | None) -> bool:
        if not cid or cid == candidate_cohort_id or cid in prior_candidates:
            return False
        return _is_cohort_newer(
            candidate_cohort_id=candidate_cohort_id,
            candidate_cutoff=candidate_cutoff,
            live_cohort_id=cid,
            live_cutoff=cutoff,
        )

    # Collect prior distinct cohorts from ensemble artifacts & roster selection history.
    # F5: Never swallow D1 read exceptions as empty lists (must propagate -> retryable error, NOT terminal held!).
    art_rows = deps.learning_query(
        "SELECT cohort_id, knowledge_cutoff_date, created_at FROM active8_ensemble_artifacts_v1 "
        "WHERE cohort_id IS NOT NULL AND cohort_id != ? "
        "ORDER BY created_at DESC LIMIT 20",
        [candidate_cohort_id],
    )
    for row in art_rows:
        cid = str(row.get("cohort_id") or "").strip()
        if _is_prior(cid, row.get("knowledge_cutoff_date")):
            prior_candidates.append(cid)

    sel_rows = deps.learning_query(
        "SELECT cohort_id, knowledge_cutoff_date, created_at FROM r33_roster_selection_v1 "
        "WHERE cohort_id != ? ORDER BY knowledge_cutoff_date DESC, created_at DESC LIMIT 20",
        [candidate_cohort_id],
    )
    for row in sel_rows:
        cid = str(row.get("cohort_id") or "").strip()
        if _is_prior(cid, row.get("knowledge_cutoff_date")):
            prior_candidates.append(cid)

    required_count = 1 if rehearsal_bypass else min_prior_retained
    checked = prior_candidates[: max(min_prior_retained, required_count)]
    present: list[str] = []
    missing: list[str] = []
    for cid in checked:
        raw = _read_gcs_bytes(deps.bucket, f"{BUNDLE_PREFIX}/{cid}/bundle.json")
        if raw:
            present.append(cid)
        else:
            missing.append(cid)

    ok = len(present) >= required_count and not missing[:required_count]
    return ok, {
        "required": required_count,
        "policy_min_prior_cohorts_retained": min_prior_retained,
        "checked_cohorts": checked,
        "present_cohorts": present,
        "missing_cohorts": missing,
    }


def _record_hold(
    *,
    mode: str,
    cohort_id: str | None,
    hold_reason: str,
    prefix: str | None,
    policy_checksum: str,
    deps: AutoPromotionDeps,
    degradation_status: str | None = None,
    degradation_receipt_checksum: str | None = None,
    extra: dict[str, Any] | None = None,
    write_d1: bool = True,
    write_decision_receipt: bool = True,
    retryable: bool = False,
) -> dict[str, Any]:
    decision_sha: str | None = None
    if prefix is not None and write_decision_receipt:
        doc = {
            "status": "held",
            "mode": mode,
            "cohort_id": cohort_id,
            "hold_reason": hold_reason,
            "degradation_status": degradation_status,
            "degradation_receipt_checksum": degradation_receipt_checksum,
            "policy_checksum": policy_checksum,
            "decided_at": _iso_utc(deps.now_fn()),
            **(extra or {}),
        }
        _, decision_sha = _write_once_or_reuse_json(deps.bucket, f"{prefix}/decision.json", doc)
    if mode == "on" and write_d1 and cohort_id is not None:
        _d1_upsert(
            deps.learning_execute,
            cohort_id=cohort_id,
            status="held",
            now_iso=_iso_utc(deps.now_fn()),
            decision_checksum=decision_sha,
            degradation_status=degradation_status,
            degradation_receipt_checksum=degradation_receipt_checksum,
            policy_checksum=policy_checksum,
            hold_reason=hold_reason,
        )
    out: dict[str, Any] = {
        "status": "held",
        "mode": mode,
        "cohort_id": cohort_id,
        "hold_reason": hold_reason,
        "reason": hold_reason,
        "decision_checksum": decision_sha,
        "degradation_status": degradation_status,
        "degradation_receipt_checksum": degradation_receipt_checksum,
        "policy_checksum": policy_checksum,
        **(extra or {}),
    }
    if mode == "dry_run" and prefix is not None:
        out["receipt_prefix"] = prefix
    if retryable:
        out["retryable"] = True
    return out


def run_auto_promotion(
    *,
    as_of: str | None = None,
    rehearsal: dict[str, Any] | None = None,
    deps: AutoPromotionDeps | None = None,
) -> dict[str, Any]:
    """Main entry point for ``POST /r33/auto_promotion/run`` and Cloud Run Job ``r33-auto-promotion``."""
    rt = deps or build_default_deps()
    policy, policy_checksum = load_policy(rt.policy_path)
    run_started_mono = rt.monotonic_fn()

    mode = parse_auto_promotion_mode(rt.kv_read_raw(AUTO_PROMOTION_MODE_KEY))
    validated_rehearsal = _validate_rehearsal(rehearsal, mode)

    # 1. Mode off -> ZERO GCS/D1/KV writes.
    if mode == "off":
        return {
            "status": "off",
            "mode": "off",
            "cohort_id": None,
            "policy_checksum": policy_checksum,
        }

    health_mod = rt.health_module or _resolve_health_module()

    resolved_as_of = as_of or rt.now_fn().astimezone(TW_TZ).date().isoformat()
    if not _ISO_DATE_RE.fullmatch(resolved_as_of):
        raise AutoPromotionBadRequest("invalid_as_of")

    run_id = rt.run_id_fn()
    lock_path = LOCK_PATH_ON if mode == "on" else LOCK_PATH_DRY_RUN
    lock = GcsLeaseLock(
        bucket=rt.bucket,
        path=lock_path,
        holder=run_id,
        mode=mode,
        lease_seconds=policy["lock"]["lease_seconds"],
        now_fn=rt.now_fn,
    )
    acquired, lock_info = lock.acquire()
    if not acquired:
        return {
            "status": "wait",
            "mode": mode,
            "cohort_id": None,
            "reason": lock_info.get("reason") or "lock_held",
            "lock": lock_info,
            "policy_checksum": policy_checksum,
        }

    try:
        return _run_under_lock(
            mode=mode,
            as_of=resolved_as_of,
            run_id=run_id,
            rehearsal=validated_rehearsal,
            policy=policy,
            policy_checksum=policy_checksum,
            deps=rt,
            health_mod=health_mod,
            lock=lock,
            run_started_mono=run_started_mono,
        )
    finally:
        # S5: Lock release failure must NEVER clobber the engine's actual result or exception.
        try:
            lock.release()
        except Exception as rel_exc:
            logger.warning("[r33_auto_promotion] lock release failed (ignored): %s", rel_exc)


def _run_under_lock(
    *,
    mode: str,
    as_of: str,
    run_id: str,
    rehearsal: dict[str, str] | None,
    policy: dict[str, Any],
    policy_checksum: str,
    deps: AutoPromotionDeps,
    health_mod: Any,
    lock: GcsLeaseLock | None = None,
    run_started_mono: float | None = None,
) -> dict[str, Any]:
    from services.active8_paper_admission import KEY
    from services.r33_crossfit_serving import table_bytes
    from services.r33_monthly_lifecycle import BUNDLE_PREFIX, BUNDLE_SCHEMA, PROMOTION_DECISION

    # 2. In mode=on, verify D1 table r33_auto_promotion_v1 exists (Q4=A: fail-closed).
    if mode == "on":
        if not _auto_promotion_table_exists(deps.learning_query):
            return _record_hold(
                mode=mode,
                cohort_id=None,
                hold_reason="hold:auto_promotion_table_missing",
                prefix=None,
                policy_checksum=policy_checksum,
                deps=deps,
                write_d1=False,
                write_decision_receipt=False,
                retryable=True,
            )

        # 3. Check in-flight / pending-verification cohort first (SPEC §4 step 1).
        active = _d1_find_active(deps.learning_query)
        if active is not None:
            active_cohort = active["cohort_id"]
            active_status = active["status"]
            if active_status in ("rolling_back", "rollback_failed"):
                # F6: Check rollback/current_packet.json FIRST before inspecting forward packet or unwinding!
                # If reverse cutover already completed all 5 steps and only crashed on final receipt/D1 writes,
                # backfill current_packet.json + result receipt + D1 rolled_back instead of trying to unwind forward.
                rb_prefix = f"{AUTO_PROMOTION_PREFIX}/{active_cohort}/rollback"
                rb_state_path = f"{rb_prefix}/current_packet.json"
                rb_state_doc, _ = _read_gcs_json(deps.bucket, rb_state_path)
                rb_pkt_path: str | None = None
                if isinstance(rb_state_doc, dict) and isinstance(rb_state_doc.get("packet_path"), str) and rb_state_doc["packet_path"].strip():
                    rb_pkt_path = rb_state_doc["packet_path"].strip()
                elif rb_state_doc is None and _read_gcs_bytes(deps.bucket, f"{rb_prefix}/packet.json") is not None:
                    rb_pkt_path = f"{rb_prefix}/packet.json"

                rb_pkt: dict[str, Any] | None = None
                if rb_pkt_path is not None:
                    rb_pkt, _ = _read_gcs_json(deps.bucket, rb_pkt_path)

                if isinstance(rb_pkt, dict):
                    try:
                        rb_obs = _observe_live_state(rb_pkt, deps)
                        rb_states = r33_switch.step_states(rb_pkt, rb_obs)
                    except (RuntimeError, KeyError, TypeError):
                        rb_states = {}
                    if rb_states and all(rb_states.get(s) == "done" for s in r33_switch.STEPS):
                        now_iso = _iso_utc(deps.now_fn())
                        _write_mutable_json(
                            deps.bucket,
                            rb_state_path,
                            {
                                "packet_path": rb_pkt_path,
                                "packet_checksum": rb_pkt.get("packet_checksum"),
                                "unwound": True,
                                "completed": True,
                                "updated_at": now_iso,
                            },
                        )
                        trigger_reason = str(active.get("hold_reason") or "rollback_completed")
                        rec_receipt = {
                            "cohort_id": active_cohort,
                            "trigger_reason": trigger_reason,
                            "rollback_packet_path": rb_pkt_path,
                            "rollback_result": {
                                "status": "rolled_back",
                                "recovered_completed_rollback": True,
                                "step_states": rb_states,
                            },
                            "policy_checksum": policy_checksum,
                            "recorded_at": now_iso,
                        }
                        _, r_sha = _write_once_json(deps.bucket, f"{rb_prefix}/result-{run_id}.json", rec_receipt)
                        _d1_upsert(
                            deps.learning_execute,
                            cohort_id=active_cohort,
                            status="rolled_back",
                            now_iso=now_iso,
                            receipt_checksum=r_sha,
                            policy_checksum=policy_checksum,
                            hold_reason=trigger_reason,
                        )
                        return {
                            "status": "rolled_back",
                            "mode": "on",
                            "cohort_id": active_cohort,
                            "reason": trigger_reason,
                            "recovered_completed_rollback": True,
                            "receipt_checksum": r_sha,
                            "policy_checksum": policy_checksum,
                        }

                fwd_pkt, _, _, _ = _load_active_forward_packet(deps.bucket, active_cohort)
                if fwd_pkt is None:
                    return {
                        "status": "rollback_failed",
                        "severity": "critical",
                        "mode": "on",
                        "cohort_id": active_cohort,
                        "reason": "forward_packet_missing_for_rollback_resume",
                        "policy_checksum": policy_checksum,
                    }

                # If a reverse packet exists (not yet all 5 done), resume reverse cutover (NOT forward unwind).
                if isinstance(rb_pkt, dict):
                    return _execute_rollback_for_cohort(
                        cohort_id=active_cohort,
                        forward_packet=fwd_pkt,
                        trigger_reason=str(active.get("hold_reason") or "resume_rollback"),
                        policy=policy,
                        policy_checksum=policy_checksum,
                        as_of=as_of,
                        run_id=run_id,
                        deps=deps,
                        lock=lock,
                        run_started_mono=run_started_mono,
                    )

                # No reverse packet exists -> inspect live pointer for forward unwind retry vs H1 recovery vs rollback.
                live_obs = _observe_live_state(fwd_pkt, deps)
                live_ptr_id = _pointer_identity(live_obs["pointer"])
                baseline_ptr_id = _pointer_identity(fwd_pkt.get("baseline_pointer"))
                candidate_ptr_id = _pointer_identity(fwd_pkt.get("ensemble_row"))

                if live_ptr_id == baseline_ptr_id:
                    # Promotion NEVER committed -> retry forward unwind (NOT prepare_reverse_cutover!).
                    in_win, win_info = _in_execution_window(deps.now_fn(), policy)
                    if not in_win:
                        return {
                            "status": "wait",
                            "mode": "on",
                            "cohort_id": active_cohort,
                            "reason": "outside_execution_window",
                            "window": win_info,
                            "policy_checksum": policy_checksum,
                        }
                    unwind = _unwind_partial_forward(fwd_pkt, deps)
                    unwind_receipt = {
                        "cohort_id": active_cohort,
                        "phase": "resume_unwind",
                        "unwind": unwind,
                        "policy_checksum": policy_checksum,
                        "recorded_at": _iso_utc(deps.now_fn()),
                    }
                    _, u_sha = _write_once_json(
                        deps.bucket,
                        f"{AUTO_PROMOTION_PREFIX}/{active_cohort}/rollback/unwind-resume-{run_id}.json",
                        unwind_receipt,
                    )
                    final_status = "rolled_back" if unwind.get("status") == "rolled_back" else "rollback_failed"
                    _d1_upsert(
                        deps.learning_execute,
                        cohort_id=active_cohort,
                        status=final_status,
                        now_iso=_iso_utc(deps.now_fn()),
                        receipt_checksum=u_sha,
                        policy_checksum=policy_checksum,
                        hold_reason=(
                            str(active.get("hold_reason") or "unwind_resumed")
                            if final_status == "rolled_back"
                            else str(unwind.get("unwind_error") or "unwind_resume_failed")
                        ),
                    )
                    out: dict[str, Any] = {
                        "status": final_status,
                        "mode": "on",
                        "cohort_id": active_cohort,
                        "reason": (
                            str(active.get("hold_reason") or "unwind_resumed")
                            if final_status == "rolled_back"
                            else str(unwind.get("unwind_error") or "unwind_resume_failed")
                        ),
                        "unwind": unwind,
                        "receipt_checksum": u_sha,
                        "policy_checksum": policy_checksum,
                    }
                    if final_status == "rollback_failed":
                        out["severity"] = "critical"
                    return out

                if live_ptr_id == candidate_ptr_id:
                    # F6: If promotion committed and all 5 steps are done, and no H1 receipt exists
                    # (crash while writing promotion receipt), complete receipt & proceed to H1!
                    h1_scoped, h1_legacy = _h1_receipt_paths(f"{AUTO_PROMOTION_PREFIX}/{active_cohort}", fwd_pkt)
                    h1_existing, _ = _read_gcs_json(deps.bucket, h1_scoped)
                    if h1_existing is None:
                        h1_existing, _ = _read_gcs_json(deps.bucket, h1_legacy)
                    if h1_existing is None:
                        try:
                            fwd_states = r33_switch.step_states(fwd_pkt, live_obs)
                        except RuntimeError:
                            fwd_states = {}
                        if fwd_states and all(fwd_states.get(s) == "done" for s in r33_switch.STEPS):
                            return _execute_forward_steps_and_h1(
                                cohort_id=active_cohort,
                                packet=fwd_pkt,
                                policy=policy,
                                policy_checksum=policy_checksum,
                                as_of=as_of,
                                run_id=run_id,
                                deps=deps,
                                health_mod=health_mod,
                                lock=lock,
                                run_started_mono=run_started_mono,
                            )

                return _execute_rollback_for_cohort(
                    cohort_id=active_cohort,
                    forward_packet=fwd_pkt,
                    trigger_reason=str(active.get("hold_reason") or "resume_rollback"),
                    policy=policy,
                    policy_checksum=policy_checksum,
                    as_of=as_of,
                    run_id=run_id,
                    deps=deps,
                    lock=lock,
                    run_started_mono=run_started_mono,
                )
            if active_status == "applied_unverified":
                return _evaluate_h2_for_cohort(
                    cohort_id=active_cohort,
                    as_of=as_of,
                    run_id=run_id,
                    policy=policy,
                    policy_checksum=policy_checksum,
                    deps=deps,
                    health_mod=health_mod,
                    lock=lock,
                    run_started_mono=run_started_mono,
                )
            if active_status == "applying":
                fwd_pkt, _, _, _ = _load_active_forward_packet(deps.bucket, active_cohort)
                if fwd_pkt is not None and _forward_packet_any_step_written(fwd_pkt, deps):
                    return _execute_forward_steps_and_h1(
                        cohort_id=active_cohort,
                        packet=fwd_pkt,
                        policy=policy,
                        policy_checksum=policy_checksum,
                        as_of=as_of,
                        run_id=run_id,
                        deps=deps,
                        health_mod=health_mod,
                        lock=lock,
                        run_started_mono=run_started_mono,
                    )
                # F4: D1 was marked 'applying' but all 5 steps are STILL pending (zero cutover writes happened,
                # e.g. crash before kv-config). Discard stale packet & fall through to re-evaluate/rebuild fresh!

    # 4. Evaluate candidate cohort from r33_roster_selection_v1 (or rehearsal.cohort_id per §14-1).
    rehearsal_target_cohort = rehearsal.get("cohort_id") if rehearsal is not None else None
    if rehearsal_target_cohort:
        sel_rows = deps.learning_query(
            "SELECT cohort_id, manifest_checksum, knowledge_cutoff_date, schema_version, status, "
            "selected_json, evidence_json, receipt_path, receipt_checksum, created_at "
            "FROM r33_roster_selection_v1 WHERE cohort_id = ? ORDER BY created_at DESC LIMIT 1",
            [rehearsal_target_cohort],
        )
    else:
        sel_rows = deps.learning_query(
            "SELECT cohort_id, manifest_checksum, knowledge_cutoff_date, schema_version, status, "
            "selected_json, evidence_json, receipt_path, receipt_checksum, created_at "
            "FROM r33_roster_selection_v1 ORDER BY knowledge_cutoff_date DESC, created_at DESC LIMIT 1",
            [],
        )
    if not sel_rows:
        return {
            "status": "noop",
            "mode": mode,
            "cohort_id": rehearsal_target_cohort,
            "reason": "rehearsal_cohort_not_found" if rehearsal_target_cohort else "no_selection_row",
            "policy_checksum": policy_checksum,
        }
    sel = sel_rows[0]
    cohort_id = str(sel["cohort_id"])
    prefix = f"{AUTO_PROMOTION_PREFIX}/{cohort_id}" if mode == "on" else f"{DRY_RUN_PREFIX}/{cohort_id}/{run_id}"

    if mode == "on":
        existing_row = _d1_get_cohort(deps.learning_query, cohort_id)
        if existing_row is not None and existing_row.get("status") in TERMINAL_D1_STATUSES:
            # F5 / SPEC §14-6a: Non-terminal holds (e.g. OPB warm-start disabled, source SHA mismatch)
            # are re-evaluated on every run instead of returning noop already_held!
            if not (
                existing_row.get("status") == "held"
                and existing_row.get("hold_reason") in NON_TERMINAL_HOLD_REASONS
            ):
                return {
                    "status": "noop",
                    "mode": mode,
                    "cohort_id": cohort_id,
                    "reason": f"already_{existing_row['status']}",
                    "policy_checksum": policy_checksum,
                }

        # SPEC §14-13: After a clean transient unwind earlier on the same trading day, wait until next trading day.
        retry_state = _load_transient_retry_state(deps.bucket, prefix)
        if as_of in retry_state["trading_days"]:
            max_retry_days = int((policy.get("transient_unwind_retry") or {}).get("max_trading_days") or 3)
            return {
                "status": "wait",
                "mode": mode,
                "cohort_id": cohort_id,
                "reason": "transient_unwind_retry_waiting_next_trading_day",
                "retry_trading_day": len(retry_state["trading_days"]),
                "max_retry_trading_days": max_retry_days,
                "policy_checksum": policy_checksum,
            }

        # F13: Engine enforces execution time window before starting a new cutover (0 writes outside window).
        in_win, win_info = _in_execution_window(deps.now_fn(), policy)
        if not in_win:
            return {
                "status": "wait",
                "mode": mode,
                "cohort_id": cohort_id,
                "reason": "outside_execution_window",
                "window": win_info,
                "policy_checksum": policy_checksum,
            }

        # F11: Controller source SHA must be valid 40-hex & match deployed source before mode=on cutover.
        current_sha, sha_hold = _validate_controller_source_sha(deps)
        if sha_hold is not None or current_sha is None:
            return _record_hold(
                mode=mode,
                cohort_id=cohort_id,
                hold_reason=sha_hold or "hold:controller_source_sha_missing",
                prefix=None,
                policy_checksum=policy_checksum,
                deps=deps,
                write_d1=True,
                write_decision_receipt=False,
                retryable=True,
            )
    else:
        current_sha = str(deps.controller_source_sha() or "").strip().lower()

    # Gate 1: selection status == 'selected'.
    if sel.get("status") != "selected":
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason="hold:selection_fail_closed",
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
        )

    # Gate 2: GCS bundle.json sealed + readback sha consistent + manifest matches selection row.
    # F5 / SPEC §14-2: bundle missing or not yet sealed -> WAIT (0 D1/fixed-prefix writes!), NOT permanent held!
    bundle_path = f"{BUNDLE_PREFIX}/{cohort_id}/bundle.json"
    try:
        bundle_raw = _read_gcs_bytes(deps.bucket, bundle_path)
    except Exception as exc:
        return {
            "status": "error",
            "mode": mode,
            "cohort_id": cohort_id,
            "reason": f"bundle_read_transient_error:{type(exc).__name__}:{exc}",
            "retryable": True,
            "policy_checksum": policy_checksum,
        }
    if bundle_raw is None:
        return {
            "status": "wait",
            "mode": mode,
            "cohort_id": cohort_id,
            "reason": "bundle_not_sealed",
            "policy_checksum": policy_checksum,
        }
    bundle_sha256 = _sha256_bytes(bundle_raw)
    try:
        bundle_raw_2 = _read_gcs_bytes(deps.bucket, bundle_path)
    except Exception as exc:
        return {
            "status": "error",
            "mode": mode,
            "cohort_id": cohort_id,
            "reason": f"bundle_read_transient_error:{type(exc).__name__}:{exc}",
            "retryable": True,
            "policy_checksum": policy_checksum,
        }
    if bundle_raw_2 is None or _sha256_bytes(bundle_raw_2) != bundle_sha256:
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason="hold:bundle_sha_mismatch",
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
        )
    try:
        bundle = json.loads(bundle_raw.decode("utf-8").lstrip("\ufeff"), parse_constant=_reject_json_constant)
    except Exception:
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason="hold:bundle_invalid_json",
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
        )
    if isinstance(bundle, dict) and bundle.get("status") != "sealed":
        # Phase 2 selection written before Phase 3 full-fit bundle sealing completes -> wait, do NOT permanently hold!
        return {
            "status": "wait",
            "mode": mode,
            "cohort_id": cohort_id,
            "reason": "bundle_not_sealed",
            "policy_checksum": policy_checksum,
        }
    checks = bundle.get("oof_checks") if isinstance(bundle, dict) else None
    if (
        not isinstance(bundle, dict)
        or bundle.get("schema_version") != BUNDLE_SCHEMA
        or bundle.get("cohort_id") != cohort_id
        or bundle.get("promotion_decision") != PROMOTION_DECISION
        or not isinstance(checks, dict)
        or checks.get("status") != "pass"
        or checks.get("pit_certified") is not True
    ):
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason="hold:bundle_not_sealed",
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
        )
    if bundle.get("manifest_checksum") != sel.get("manifest_checksum"):
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason="hold:bundle_sha_mismatch",
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
        )

    # Read live pointer & live ensemble row.
    pointers = deps.learning_query("SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1", [])
    if len(pointers) != 1:
        raise RuntimeError("r33_auto_promotion:ensemble_pointer_cardinality")
    pointer = pointers[0]
    live_rows = deps.learning_query(
        "SELECT payload_json, payload_checksum, knowledge_cutoff_date FROM active8_ensemble_artifacts_v1 "
        "WHERE artifact_id=?",
        [pointer["artifact_id"]],
    )
    live_row = live_rows[0] if len(live_rows) == 1 else None
    live_ensemble = json.loads(live_row["payload_json"]) if live_row and live_row.get("payload_json") else None
    if (
        live_row is not None
        and live_ensemble is not None
        and live_row.get("payload_checksum")
        and live_ensemble.get("payload_checksum") != live_row["payload_checksum"]
    ):
        raise RuntimeError("r33_auto_promotion:live_ensemble_row_checksum_mismatch")

    effective_live_cohort = (
        rehearsal["assume_live_cohort"]
        if (rehearsal is not None and rehearsal.get("assume_live_cohort"))
        else str(pointer.get("cohort_id") or "")
    )
    effective_live_cutoff: str | None = None
    if rehearsal is not None and rehearsal.get("assume_live_cohort"):
        assumed_bundle, _ = _read_gcs_json(deps.bucket, f"{BUNDLE_PREFIX}/{effective_live_cohort}/bundle.json")
        if isinstance(assumed_bundle, dict):
            effective_live_cutoff = assumed_bundle.get("knowledge_cutoff_date")
    elif live_row is not None:
        effective_live_cutoff = live_row.get("knowledge_cutoff_date")

    # Gate 3: not same cohort (recalibration always requires Wei).
    if cohort_id == effective_live_cohort:
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason="hold:same_cohort_recalibration_requires_wei",
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
        )

    # Gate 4: cohort strictly newer than live pointer.
    cand_cutoff = bundle.get("knowledge_cutoff_date") or sel.get("knowledge_cutoff_date")
    if not _is_cohort_newer(
        candidate_cohort_id=cohort_id,
        candidate_cutoff=cand_cutoff,
        live_cohort_id=effective_live_cohort,
        live_cutoff=effective_live_cutoff,
    ):
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason="hold:cohort_not_newer_than_live",
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
        )

    # Gate 5: cohort >= first_auto_cohort (F3 / SPEC §14-14: judge by sealed_at / selection created_at
    # in Asia/Taipei; NEVER embedded signal date in cohort_id; bypassed only in dry_run with rehearsal).
    first_auto = policy["first_auto_cohort"]
    first_auto_bypassed = False
    if not _cohort_meets_first_auto(
        cohort_id=cohort_id,
        knowledge_cutoff_date=cand_cutoff,
        first_auto_cohort=first_auto,
        archive_at=bundle.get("sealed_at") or bundle.get("created_at") or sel.get("created_at"),
    ):
        if mode == "dry_run" and rehearsal is not None:
            first_auto_bypassed = True
        else:
            return _record_hold(
                mode=mode,
                cohort_id=cohort_id,
                hold_reason="hold:before_first_auto_cohort",
                prefix=prefix,
                policy_checksum=policy_checksum,
                deps=deps,
            )

    # Gate 6: OPB cutover_warm_start.enabled == True (Wei 12/05 #7; Wei 12/22 AQ §14-6a: NON-TERMINAL!).
    raw_cfg = deps.kv_read("trading:config")
    old_admission = deps.kv_read(KEY)
    merged_cfg = deps.load_merged_config()
    warm_start = ((merged_cfg.get("l4Distribution") or {}).get("opb") or {}).get("cutover_warm_start")
    if not isinstance(warm_start, dict) or warm_start.get("enabled") is not True:
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason="hold:opb_warm_start_disabled",
            prefix=prefix if mode == "dry_run" else None,
            policy_checksum=policy_checksum,
            deps=deps,
            write_d1=(mode == "on"),
            write_decision_receipt=(mode == "dry_run"),
            retryable=True,
        )

    # Gate 6b (S2 / F5): Confirm min_prior_cohorts_retained prior cohort bundles still exist in GCS.
    # Transient D1/GCS read errors propagate as retryable 'error' (NEVER terminal held!).
    try:
        prior_ok, prior_info = _verify_min_prior_cohorts_retained(
            candidate_cohort_id=cohort_id,
            candidate_cutoff=cand_cutoff,
            effective_live_cohort=effective_live_cohort,
            min_prior_retained=policy["min_prior_cohorts_retained"],
            rehearsal_bypass=(mode == "dry_run" and rehearsal is not None and first_auto_bypassed),
            deps=deps,
        )
    except Exception as exc:
        return {
            "status": "error",
            "mode": mode,
            "cohort_id": cohort_id,
            "reason": f"prior_cohorts_retention_read_error:{type(exc).__name__}:{exc}",
            "retryable": True,
            "policy_checksum": policy_checksum,
        }
    if not prior_ok:
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason="hold:min_prior_cohorts_not_retained",
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
            extra={"prior_cohorts_retention": prior_info},
        )

    # Gate 6c (F2 / SPEC §14-15): Verify live Worker serves this controller's Worker unit BEFORE
    # writing packet or D1 'applying', AND in dry_run (recording result into dry_run receipt).
    worker_check = _evaluate_worker_serves(current_sha, deps)
    if worker_check.get("unreachable"):
        if mode == "dry_run":
            _write_once_json(
                deps.bucket,
                f"{prefix}/worker_check.json",
                {
                    "cohort_id": cohort_id,
                    "mode": mode,
                    "worker_check": worker_check,
                    "policy_checksum": policy_checksum,
                    "checked_at": _iso_utc(deps.now_fn()),
                },
            )
        return {
            "status": "error",
            "mode": mode,
            "cohort_id": cohort_id,
            "reason": "worker_health_unreachable",
            "retryable": True,
            "worker_check": worker_check,
            "policy_checksum": policy_checksum,
        }
    if worker_check.get("kv_config_blocked") or worker_check.get("serves_source") is not True:
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason="hold:worker_not_the_deployed_source",
            prefix=prefix if mode == "dry_run" else None,
            policy_checksum=policy_checksum,
            deps=deps,
            write_d1=False,
            write_decision_receipt=(mode == "dry_run"),
            retryable=True,
            extra={"worker_check": worker_check},
        )

    # Gate 7: Non-regression check via AP-6 build_for_cohort.
    serving_snapshot: Any = (
        {"model_order": live_ensemble["model_order"]}
        if isinstance(live_ensemble, dict) and live_ensemble.get("model_order")
        else "prev-bundle"
    )
    if rehearsal is not None:
        serving_snapshot = "prev-bundle"
    try:
        deg_result = _run_degradation_check(
            new_cohort=cohort_id,
            prior_cohort=effective_live_cohort,
            serving_snapshot=serving_snapshot,
            policy=policy,
            deps=deps,
        )
    except Exception as exc:
        # F5 / SPEC §14-2 / §14-10: Transient read/5xx/timeout errors must retry next run (NEVER terminal held!).
        if not _is_permanent_degradation_error(exc):
            return {
                "status": "error",
                "mode": mode,
                "cohort_id": cohort_id,
                "reason": f"degradation_transient_error:{type(exc).__name__}:{exc}",
                "retryable": True,
                "policy_checksum": policy_checksum,
            }
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason=f"hold:degradation_failed:{exc}",
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
            degradation_status="error",
        )

    # Before the write-once series is sealed: a comparison against anything but live serving never counts.
    live_serving_models = _comparison_live_serving_models(
        deg_result, bucket=deps.bucket, live_cohort_id=effective_live_cohort
    )
    series_payload = deg_result["series"]
    diagnostics_payload = deg_result["diagnostics"]
    nr_path = (
        r33_switch.nonregression_path(cohort_id)
        if mode == "on"
        else f"{prefix}/{r33_switch.NONREGRESSION_NAME}"
    )
    nr_raw, nr_sha = _write_once_json(deps.bucket, nr_path, series_payload)
    deg_receipt = {
        "cohort_id": cohort_id,
        "prior_cohort_id": effective_live_cohort,
        "nonregression_path": nr_path,
        "nonregression_sha256": nr_sha,
        "diagnostics": diagnostics_payload,
        "policy_checksum": policy_checksum,
        "checked_at": _iso_utc(deps.now_fn()),
    }
    _, deg_sha = _write_once_or_reuse_json(deps.bucket, f"{prefix}/degradation_check.json", deg_receipt)

    try:
        nr_verified = _call_check_nonregression_receipt(
            nr_raw,
            expected_sha256=nr_sha,
            cohort_id=cohort_id,
            bundle_sha256=bundle_sha256,
            roster=sorted(bundle["artifacts"]),
            policy=policy,
        )
    except Exception as exc:
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason=f"hold:degradation_invalid:{exc}",
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
            degradation_status="invalid",
            degradation_receipt_checksum=deg_sha,
        )

    blocking = list(nr_verified.get("blocking") or []) or _blocking_labels_from_result(deg_result)
    if nr_verified.get("would_block_cutover") or deg_result.get("would_block_cutover") or blocking:
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason=_hold_reason_from_blocking(blocking),
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
            degradation_status="blocked",
            degradation_receipt_checksum=deg_sha,
            extra={"blocking": blocking},
        )

    # 5. Prepare 5-step packet via r33_switch.prepare (or reuse existing packet.json in mode=on per F4).
    prior_grant = deps.verify_active_approval(old_admission)
    if not isinstance(prior_grant, dict):
        raise RuntimeError("r33_auto_promotion:active_grant_missing")
    heads = deps.paper_query("SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1", [])
    if len(heads) != 1:
        raise RuntimeError("r33_auto_promotion:plan_head_cardinality")
    oof_raw = _read_gcs_bytes(deps.bucket, bundle["oof_checks"]["path"])
    if oof_raw is None:
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason="hold:oof_checks_missing",
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
            degradation_status="pass",
            degradation_receipt_checksum=deg_sha,
        )
    oof_checks_report = r33_switch.check_oof_checks_report(oof_raw, bundle)
    training_label_known_max = _load_artifact_labels(bundle, deps.bucket)
    exit_rules = _extract_live_exit_rules(merged_cfg)
    estimator = _extract_live_estimator(prior_grant, live_ensemble)
    live_serving_table = live_ensemble.get("serving_calibration") if isinstance(live_ensemble, dict) else None
    serving_table, sanity = deps.rebuild_serving_table(bundle, merged_cfg, estimator, live_serving_table)
    rebuilt_bytes = table_bytes(serving_table)

    from services.r33_crossfit_serving import estimator_of, table_name

    st_gcs_path = f"{BUNDLE_PREFIX}/{cohort_id}/{table_name(estimator_of(serving_table))}"
    sealed_bytes = _read_gcs_bytes(deps.bucket, st_gcs_path)
    sealed_table_absent = sealed_bytes is None
    sealed_table_extra: dict[str, Any] = {"sealed_table_absent": sealed_table_absent}
    if sealed_table_absent:
        # F10: Never silently compare rebuilt_bytes to itself! Verify (1) deterministic 2nd rebuild
        # AND (2) serving_table source_calibration_checksum == bundle['calibration']['payload_checksum'].
        serving_table_2, _ = deps.rebuild_serving_table(bundle, merged_cfg, estimator, live_serving_table)
        rebuilt_bytes_2 = table_bytes(serving_table_2)
        deterministic_ok = rebuilt_bytes_2 == rebuilt_bytes
        expected_cal_cs = (bundle.get("calibration") or {}).get("payload_checksum")
        actual_src_cs = (serving_table.get("inputs") or {}).get("source_calibration_checksum")
        cal_checksum_ok = (
            isinstance(expected_cal_cs, str)
            and bool(expected_cal_cs.strip())
            and (
                actual_src_cs == expected_cal_cs
                or (actual_src_cs is None and serving_table.get("payload_checksum") == expected_cal_cs)
            )
        )
        sealed_table_extra.update(
            {
                "deterministic_rebuild_verified": deterministic_ok,
                "source_calibration_checksum_verified": cal_checksum_ok,
                "expected_calibration_checksum": expected_cal_cs,
                "actual_source_calibration_checksum": actual_src_cs,
            }
        )
        # Pass rebuilt_bytes_2 ONLY when both deterministic rebuild and bundle calibration checksum hold;
        # otherwise pass empty bytes so H0 fails closed with serving_table_bytes_missing/mismatch!
        h0_sealed_bytes = rebuilt_bytes_2 if (deterministic_ok and cal_checksum_ok) else b""
    else:
        h0_sealed_bytes = sealed_bytes

    effective_signal_date = next_trading_day(as_of, read_holiday=deps.kv_read_raw)
    source_ref = f"r33_auto_promotion_policy:{policy_checksum}"
    wei_approval = {
        "approved": True,
        "scope": "paper",
        "approved_at": policy["approved_at"],
        "source_reference": source_ref,
    }
    source_evidence = {
        "evidence_files": {
            "policy": policy_checksum,
            "bundle": bundle_sha256,
            "oof_checks": bundle["oof_checks"]["checksum"],
            "nonregression": nr_sha,
            **({"selection_receipt": sel["receipt_checksum"]} if sel.get("receipt_checksum") else {}),
        }
    }
    runtime_key = deps.runtime_key()
    now = deps.now_fn().astimezone(timezone.utc)
    # In dry_run rehearsal when assumed live cohort differs from the real live pointer (e.g. AP-12
    # replaying 12月 bundle while 12月 or 1月 is live, with assume_live_cohort=11月), derive consistent
    # in-memory baseline inputs (walking prior_runtime_approval chain for effective_live_cohort; never
    # mutating any live state) (F7).
    prepare_raw = raw_cfg
    prepare_merged = merged_cfg
    prepare_prior = prior_grant
    prepare_old_admission = old_admission
    prepare_pointer = pointer
    prepare_runtime_before = deps.kv_read(runtime_key)
    rehearsal_baseline_virtual = (
        mode == "dry_run" and rehearsal is not None and str(pointer.get("cohort_id") or "") != effective_live_cohort
    )
    if rehearsal_baseline_virtual:
        matched_prior: dict[str, Any] | None = None
        cursor = prior_grant.get("prior_runtime_approval") if isinstance(prior_grant, dict) else None
        seen_depth = 0
        while isinstance(cursor, dict) and seen_depth < 16:
            seen_depth += 1
            c_adm = cursor.get("admission")
            c_l3 = (
                ((c_adm.get("strategy_bundle") or {}).get("candidate_l3_identity"))
                if isinstance(c_adm, dict)
                else None
            )
            if isinstance(c_adm, dict) and isinstance(c_l3, dict) and c_l3.get("cohort_id") == effective_live_cohort:
                matched_prior = cursor
                break
            cursor = cursor.get("prior_runtime_approval")

        if matched_prior is not None:
            matched_adm = matched_prior["admission"]
            matched_l3 = matched_adm["strategy_bundle"]["candidate_l3_identity"]
            prepare_prior = deepcopy(matched_prior)
            prepare_old_admission = deepcopy(matched_adm)
            prepare_merged = deepcopy(matched_prior["configuration"]["trading_config"])
            prepare_raw = deepcopy(raw_cfg)
            prepare_raw["l4Distribution"] = deepcopy(prepare_merged["l4Distribution"])
            if "exit" in prepare_merged:
                prepare_raw["exit"] = {**(prepare_raw.get("exit") or {}), **prepare_merged["exit"]}
            prepare_pointer = {**pointer, **{k: matched_l3[k] for k in r33_switch.IDENTITY_KEYS}}
            prepare_runtime_before = deepcopy(matched_prior)
        else:
            # Synthesize consistent virtual baseline for effective_live_cohort (using its D1 row identity if present).
            assumed_rows = deps.learning_query(
                "SELECT artifact_id, cohort_id, payload_checksum, base_artifact_set_checksum "
                "FROM active8_ensemble_artifacts_v1 WHERE cohort_id=? ORDER BY created_at DESC LIMIT 1",
                [effective_live_cohort],
            )
            assumed_id = (
                {k: assumed_rows[0][k] for k in r33_switch.IDENTITY_KEYS if k in assumed_rows[0]}
                if assumed_rows
                else {"cohort_id": effective_live_cohort}
            )
            prepare_pointer = {**pointer, **assumed_id}
            prepare_merged = deepcopy(merged_cfg)
            prepare_merged["l4Distribution"]["artifact"]["l3_identity"].update(assumed_id)
            prepare_raw = deepcopy(raw_cfg)
            prepare_raw["l4Distribution"] = deepcopy(prepare_merged["l4Distribution"])
            prepare_old_admission = deepcopy(old_admission)
            prepare_old_admission["strategy_bundle"]["candidate_l3_identity"].update(assumed_id)
            prepare_old_admission["configuration"]["trading_config"] = deepcopy(prepare_merged)
            prepare_prior = deepcopy(prior_grant)
            prepare_prior["admission"] = deepcopy(prepare_old_admission)
            prepare_prior["configuration"]["trading_config"] = deepcopy(prepare_merged)
            prepare_prior["approval_checksum"] = digest(
                {k: v for k, v in prepare_prior.items() if k != "approval_checksum"}
            )
            prepare_runtime_before = deepcopy(prepare_prior)

    # Board#838 / #413: Prepare checksum-bound direction probability table via PR #854 single owner.
    # Never blocks cutover: errors are recorded in packet['probability_table'] = {'error': ...}.
    prob_table: dict[str, Any] | None = None
    prob_table_summary: dict[str, Any] | None = None
    if deps.prepare_probability_table is not None:
        try:
            prob_table = deps.prepare_probability_table(
                bundle=bundle,
                bundle_path=bundle_path,
                serving_table=serving_table,
                bucket=deps.bucket,
                ops_query=deps.ops_query,
            )
        except Exception as exc:  # noqa: BLE001
            prob_table = {"error": (str(exc) or type(exc).__name__)[:200]}
    if isinstance(prob_table, dict):
        from services.r33_probability_table import probability_table_summary

        prob_table_summary = probability_table_summary(prob_table)

    # F4: In mode=on, ONLY reuse an existing packet when at least one step has already been written.
    # When all 5 steps are still pending (zero cutover writes happened), discard any old packet and
    # rebuild fresh with a run_id-scoped path so overnight runtime-owned config changes or controller
    # deploys NEVER lock out the month!
    reused_forward_packet = False
    existing_ptr_doc: dict[str, Any] | None = None
    if mode == "on":
        existing_packet, existing_packet_sha, existing_packet_path, existing_ptr_doc = _load_active_forward_packet(
            deps.bucket, cohort_id
        )
        if existing_packet is not None and existing_packet_sha is not None and _forward_packet_any_step_written(existing_packet, deps):
            reused_forward_packet = True
            packet = existing_packet
            packet_sha = existing_packet_sha
            packet_path = existing_packet_path or f"{prefix}/packet.json"
            try:
                _call_r33_switch_validate_packet(packet, now=now, rollback=False, policy=policy)
            except Exception as exc:
                return _record_hold(
                    mode=mode,
                    cohort_id=cohort_id,
                    hold_reason=f"hold:existing_packet_invalid:{exc}",
                    prefix=prefix,
                    policy_checksum=policy_checksum,
                    deps=deps,
                    degradation_status="pass",
                    degradation_receipt_checksum=deg_sha,
                )
            if str(packet.get("controller_source_sha") or "").strip().lower() != current_sha:
                return {
                    "status": "halted_by_source_sha_mismatch",
                    "mode": "on",
                    "cohort_id": cohort_id,
                    "reason": "controller_source_sha_changed_since_prepare",
                    "policy_checksum": policy_checksum,
                }
        else:
            packet_path = f"{prefix}/packet-{run_id}.json"
    else:
        packet_path = f"{prefix}/packet.json"

    if not reused_forward_packet:
        # PR #780 / #838 (#907): Build & persist deterministic nonregression provenance binding
        # outputs.series_sha256, prev_cohort_id, and live_serving_models before r33_switch.prepare.
        nr_prov_path = (
            r33_switch.nonregression_provenance_path(cohort_id)
            if mode == "on"
            else f"{prefix}/{r33_switch.NONREGRESSION_PROVENANCE_NAME}"
        )
        nr_prov_payload = {
            "schema_version": r33_switch.NONREGRESSION_PROVENANCE_SCHEMA,
            "new_cohort_id": cohort_id,
            "prev_cohort_id": deg_result["prev_cohort_id"],
            "serving_models": list(live_serving_models),
            "outputs": {
                "series_path": nr_path,
                "series_sha256": nr_sha,
            },
            "inputs": deg_result.get("inputs") or {},
            "policy_checksum": policy_checksum,
        }
        from services.r33_degradation_check import assert_provenance_sanitized

        assert_provenance_sanitized(nr_prov_payload, bucket_name=getattr(deps.bucket, "name", None))
        nr_prov_raw, _ = _write_once_or_reuse_json(deps.bucket, nr_prov_path, nr_prov_payload)

        packet = _call_r33_switch_prepare(
            policy,
            raw_config=prepare_raw,
            merged_config=prepare_merged,
            prior=prepare_prior,
            old_admission=prepare_old_admission,
            pointer=prepare_pointer,
            current_plan_id=heads[0]["plan_id"],
            bundle=bundle,
            bundle_path=bundle_path,
            bundle_sha256=bundle_sha256,
            serving_table=serving_table,
            training_label_known_max=training_label_known_max,
            source_evidence=source_evidence,
            exit_rules=exit_rules,
            business_date=as_of,
            effective_signal_date=effective_signal_date,
            wei_approval=wei_approval,
            source_reference=source_ref,
            approved_at=_iso_utc(now),
            runtime_key=runtime_key,
            runtime_before=prepare_runtime_before,
            archive_uri=f"gs://{getattr(deps.bucket, 'name', 'stockvision-models')}/{bundle_path}",
            serving_sanity=sanity,
            oof_checks_report=oof_checks_report,
            now=now,
            config_changes=None,
            nonregression_receipt=nr_raw,
            nonregression_sha256=nr_sha,
            nonregression_provenance=nr_prov_raw,
            live_serving_models=live_serving_models,
            probability_table=prob_table,
        )
        packet["controller_source_sha"] = current_sha
        packet["policy_checksum"] = policy_checksum
        r33_switch.seal(packet)
        _, packet_sha = _write_once_json(deps.bucket, packet_path, packet)
        if mode == "on":
            _write_mutable_json(
                deps.bucket,
                _forward_packet_pointer_path(cohort_id),
                {
                    "packet_path": packet_path,
                    "packet_checksum": packet["packet_checksum"],
                    "unwound": False,
                    "updated_at": _iso_utc(deps.now_fn()),
                },
            )

    # 6. H0 pre-write health check (AP-5 + F2 read-only virtual-candidate publisher precheck).
    # F4: Reuse existing H0 receipt matching this packet_checksum on crash-before-D1 retry;
    # fresh rebuilds write to run-scoped health/h0-<run_id>.json so write-once never conflicts.
    h0_path = f"{prefix}/health/h0-{run_id}.json" if mode == "on" else f"{prefix}/health/h0.json"
    existing_h0: dict[str, Any] | None = None
    existing_h0_sha: str | None = None
    if mode == "on" and reused_forward_packet:
        cand_h0_paths = [
            p
            for p in (
                (existing_ptr_doc or {}).get("h0_path"),
                f"{prefix}/health/h0.json",
            )
            if isinstance(p, str) and p.strip()
        ]
        for cand_p in cand_h0_paths:
            doc, sha = _read_gcs_json(deps.bucket, cand_p)
            if (
                isinstance(doc, dict)
                and sha is not None
                and doc.get("packet_checksum") == packet["packet_checksum"]
                and doc.get("status") in ("pass", "fail_attributable", "inconclusive")
            ):
                existing_h0, existing_h0_sha = doc, sha
                h0_path = cand_p
                break

    if existing_h0 is not None and existing_h0_sha is not None:
        h0_result_enriched = {
            "status": existing_h0["status"],
            "reasons": list(existing_h0.get("reasons") or []),
            "evidence": existing_h0.get("evidence") or {},
        }
        h0_sha = existing_h0_sha
    else:
        observed = _observe_live_state(packet, deps)
        # F7: In ANY dry_run rehearsal, if target's r33_row already exists in D1 (archived or live),
        # mask it in memory as unwritten AND pass allow_existing_target_row=True to precheck.
        rehearsal_target_row_exists = (
            mode == "dry_run" and rehearsal is not None and observed.get("r33_row") is not None
        )
        if rehearsal_baseline_virtual or rehearsal_target_row_exists:
            masked = dict(observed)
            if rehearsal_baseline_virtual:
                masked.update(
                    {
                        "trading:config": prepare_raw,
                        KEY: prepare_old_admission,
                        runtime_key: prepare_runtime_before,
                        "pointer": prepare_pointer,
                    }
                )
            if rehearsal_target_row_exists:
                masked["r33_row"] = None
            observed = masked
        initial_states = r33_switch.step_states(packet, observed)
        allow_existing_row = rehearsal_baseline_virtual or rehearsal_target_row_exists
        if deps.precheck_forward is not None:
            precheck_sig = inspect.signature(deps.precheck_forward)
            precheck_kwargs: dict[str, Any] = {}
            if "expected_baseline_pointer" in precheck_sig.parameters and rehearsal_baseline_virtual:
                precheck_kwargs["expected_baseline_pointer"] = prepare_pointer
            if "allow_existing_target_row" in precheck_sig.parameters and allow_existing_row:
                precheck_kwargs["allow_existing_target_row"] = True
            pub_precheck = deps.precheck_forward(packet, **precheck_kwargs)
        else:
            pub_precheck = _default_precheck_forward(
                packet,
                learning_query=deps.learning_query,
                expected_baseline_pointer=prepare_pointer if rehearsal_baseline_virtual else None,
                allow_existing_target_row=allow_existing_row,
            )
        h0_result = health_mod.h0(
            prepare_ok=True,
            publisher_dry_run=pub_precheck,
            rebuilt_table_bytes=rebuilt_bytes,
            sealed_table_bytes=h0_sealed_bytes,
            step_states=initial_states,
        )
        h0_evidence = {**(h0_result.get("evidence") or {}), **sealed_table_extra}
        h0_result_enriched = {**h0_result, "evidence": h0_evidence}
        h0_receipt = {
            **h0_result_enriched,
            "cohort_id": cohort_id,
            "packet_checksum": packet["packet_checksum"],
            "policy_checksum": policy_checksum,
            "checked_at": _iso_utc(deps.now_fn()),
        }
        _, h0_sha = _write_once_or_reuse_json(deps.bucket, h0_path, h0_receipt)

    if h0_result_enriched["status"] != "pass":
        reason = "hold:h0_failed:" + ",".join(h0_result_enriched.get("reasons") or ["unknown"])
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason=reason,
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
            degradation_status="pass",
            degradation_receipt_checksum=deg_sha,
            extra={"h0": h0_result_enriched, "packet_checksum": packet["packet_checksum"]},
        )

    # 7. Dry-run stops here: write decision.json under dry_run prefix, ZERO fixed-prefix/D1/live writes.
    if mode == "dry_run":
        decision_doc = {
            "status": "dry_run",
            "mode": "dry_run",
            "cohort_id": cohort_id,
            "prior_cohort_id": effective_live_cohort,
            "rehearsal": rehearsal,
            "before_first_auto_cohort_bypassed_for_rehearsal": first_auto_bypassed,
            "worker_check": worker_check,
            "probability_table": prob_table_summary,
            "packet_checksum": packet["packet_checksum"],
            "packet_receipt_sha256": packet_sha,
            "degradation_status": "pass",
            "degradation_receipt_checksum": deg_sha,
            "nonregression_sha256": nr_sha,
            "h0_status": h0_result_enriched["status"],
            "h0_receipt_sha256": h0_sha,
            "policy_checksum": policy_checksum,
            "decided_at": _iso_utc(deps.now_fn()),
        }
        _, decision_sha = _write_once_json(deps.bucket, f"{prefix}/decision.json", decision_doc)
        return {
            "status": "dry_run",
            "mode": "dry_run",
            "cohort_id": cohort_id,
            "run_id": run_id,
            "receipt_prefix": prefix,
            "decision_checksum": decision_sha,
            "packet_checksum": packet["packet_checksum"],
            "degradation_receipt_checksum": deg_sha,
            "worker_check": worker_check,
            "probability_table": prob_table_summary,
            "h0": h0_result_enriched,
            "policy_checksum": policy_checksum,
        }

    # 8. Mode=on: write run-scoped decision receipt, update pointer, mark applying in D1, execute 5 steps + H1.
    decision_path = f"{prefix}/decision-{run_id}.json"
    decision_doc = {
        "status": "decided",
        "mode": "on",
        "cohort_id": cohort_id,
        "prior_cohort_id": effective_live_cohort,
        "worker_check": worker_check,
        "probability_table": prob_table_summary,
        "packet_checksum": packet["packet_checksum"],
        "packet_receipt_sha256": packet_sha,
        "degradation_status": "pass",
        "degradation_receipt_checksum": deg_sha,
        "nonregression_sha256": nr_sha,
        "h0_status": h0_result_enriched["status"],
        "h0_receipt_sha256": h0_sha,
        "policy_checksum": policy_checksum,
        "decided_at": _iso_utc(deps.now_fn()),
    }
    _, decision_sha = _write_once_or_reuse_json(deps.bucket, decision_path, decision_doc)
    _write_mutable_json(
        deps.bucket,
        _forward_packet_pointer_path(cohort_id),
        {
            "packet_path": packet_path,
            "packet_checksum": packet["packet_checksum"],
            "h0_path": h0_path,
            "decision_path": decision_path,
            "unwound": False,
            "updated_at": _iso_utc(deps.now_fn()),
        },
    )
    _d1_upsert(
        deps.learning_execute,
        cohort_id=cohort_id,
        status="applying",
        now_iso=_iso_utc(deps.now_fn()),
        decision_checksum=decision_sha,
        packet_checksum=packet["packet_checksum"],
        degradation_status="pass",
        degradation_receipt_checksum=deg_sha,
        policy_checksum=policy_checksum,
        hold_reason=None,
    )
    return _execute_forward_steps_and_h1(
        cohort_id=cohort_id,
        packet=packet,
        policy=policy,
        policy_checksum=policy_checksum,
        as_of=as_of,
        run_id=run_id,
        deps=deps,
        health_mod=health_mod,
        h0_result=h0_result_enriched,
        lock=lock,
        run_started_mono=run_started_mono,
    )


def get_auto_promotion_status(
    *,
    cohort_id: str | None = None,
    deps: AutoPromotionDeps | None = None,
) -> dict[str, Any]:
    """Read-only status summary for ``GET /r33/auto_promotion/status``."""
    rt = deps or build_default_deps()
    policy, policy_checksum = load_policy(rt.policy_path)
    mode = parse_auto_promotion_mode(rt.kv_read_raw(AUTO_PROMOTION_MODE_KEY))
    table_exists = _auto_promotion_table_exists(rt.learning_query)

    record: dict[str, Any] | None = None
    recent: list[dict[str, Any]] = []
    if table_exists:
        if cohort_id:
            record = _d1_get_cohort(rt.learning_query, cohort_id)
        else:
            rows = rt.learning_query(
                "SELECT * FROM r33_auto_promotion_v1 ORDER BY updated_at DESC LIMIT 10",
                [],
            )
            recent = [dict(r) for r in rows]
            record = recent[0] if recent else None

    receipts: dict[str, Any] | None = None
    target_cohort = cohort_id or (record.get("cohort_id") if isinstance(record, dict) else None)
    if target_cohort:
        ptr_doc, _ = _read_gcs_json(rt.bucket, _forward_packet_pointer_path(target_cohort))
        decision_doc: dict[str, Any] | None = None
        decision_sha: str | None = None
        if isinstance(ptr_doc, dict) and isinstance(ptr_doc.get("decision_path"), str):
            decision_doc, decision_sha = _read_gcs_json(rt.bucket, ptr_doc["decision_path"])
        if decision_doc is None:
            decision_doc, decision_sha = _read_gcs_json(
                rt.bucket, f"{AUTO_PROMOTION_PREFIX}/{target_cohort}/decision.json"
            )
        receipts = {
            "decision_present": decision_doc is not None,
            "decision_checksum": decision_sha,
            "decision_status": decision_doc.get("status") if isinstance(decision_doc, dict) else None,
        }

    return {
        "mode": mode,
        "policy_schema": policy["schema_version"],
        "policy_checksum": policy_checksum,
        "first_auto_cohort": policy["first_auto_cohort"],
        "table_exists": table_exists,
        "cohort_id": target_cohort,
        "record": record,
        "recent": recent if not cohort_id else None,
        "receipts": receipts,
    }
