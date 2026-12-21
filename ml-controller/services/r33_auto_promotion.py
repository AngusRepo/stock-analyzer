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
import math
import os
from pathlib import Path
import re
from typing import Any, Callable
import uuid

from services import r33_switch
from services.paired_nav_journal import _timestamp, digest
from services.r33_cutover_io import (
    AUTO_PROMOTION_MODE_KEY,
    kv_read,
    kv_read_raw,
    kv_write,
    parse_auto_promotion_mode,
    snapshot_config,
)
from services.tw_trading_calendar import is_trading_day as tw_is_trading_day

POLICY_SCHEMA = "r33-auto-promotion-policy-v1"
DEFAULT_POLICY_PATH = Path(__file__).resolve().parent / "r33_auto_promotion_policy.json"

AUTO_PROMOTION_TABLE = "r33_auto_promotion_v1"
AUTO_PROMOTION_PREFIX = "r33/auto_promotion"
DRY_RUN_PREFIX = f"{AUTO_PROMOTION_PREFIX}/dry_run"
LOCK_PATH_ON = f"{AUTO_PROMOTION_PREFIX}/_lock.json"
LOCK_PATH_DRY_RUN = f"{DRY_RUN_PREFIX}/_lock.json"

MAX_TRADING_LOOKAHEAD_DAYS = 21
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_YEAR_MONTH_RE = re.compile(r"^\d{4}-\d{2}$")
_EMBEDDED_DATE_RE = re.compile(r"\b(\d{4}-\d{2}-\d{2})\b")
_EMBEDDED_YM_RE = re.compile(r"\b(\d{4}-\d{2})\b")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")

TERMINAL_D1_STATUSES = frozenset({"verified", "held", "rolled_back"})
ACTIVE_D1_STATUSES = frozenset({"applying", "applied_unverified", "rolling_back", "rollback_failed"})


class AutoPromotionBadRequest(ValueError):
    """Caller passed an invalid request payload (maps to HTTP 400 in router)."""


class AutoPromotionLockError(RuntimeError):
    """Raised when the GCS lease lock is currently held by another active run."""


class KillSwitchHalted(RuntimeError):
    """Internal control-flow signal when KV mode flips away from 'on' before a step."""

    def __init__(self, *, step: str, observed_mode: str):
        super().__init__(f"halted_by_kill_switch:{step}:{observed_mode}")
        self.step = step
        self.observed_mode = observed_mode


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
    if (
        type(hac_level) not in (int, float)
        or not math.isfinite(float(hac_level))
        or not (0.0 < float(hac_level) < 1.0)
        or type(min_upper) not in (int, float)
        or not math.isfinite(float(min_upper))
        or type(min_days) is not int
        or min_days < 2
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


def _cohort_meets_first_auto(
    *,
    cohort_id: str,
    knowledge_cutoff_date: str | None,
    first_auto_cohort: str,
) -> bool:
    target = first_auto_cohort.strip()
    if cohort_id == target:
        return True
    if _YEAR_MONTH_RE.fullmatch(target):
        cand_key = _extract_cohort_date_key(cohort_id, knowledge_cutoff_date)
        if cand_key is not None and len(cand_key) >= 7:
            return cand_key[:7] >= target
        return cohort_id >= target
    if _ISO_DATE_RE.fullmatch(target):
        cand_key = _extract_cohort_date_key(cohort_id, knowledge_cutoff_date)
        if cand_key is not None:
            return cand_key >= target if len(cand_key) == 10 else (cand_key + "-01") >= target
        return cohort_id >= target
    return cohort_id >= target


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
    """Return real AP-5 ``services.r33_auto_promotion_health`` when merged, else SPEC-interface stub."""
    try:
        from services import r33_auto_promotion_health as mod

        if all(hasattr(mod, fn) for fn in ("h0", "h1", "h2")):
            return mod
    except ImportError:
        pass
    return _HealthFallback()


class _HealthFallback:
    """Minimal SPEC §5 P2-H interface stub active only until AP-5 (PR #776) merges."""

    @staticmethod
    def h0(
        *,
        prepare_ok: bool,
        publisher_dry_run: dict[str, Any] | None,
        rebuilt_table_bytes: bytes | bytearray | None,
        sealed_table_bytes: bytes | bytearray | None,
        step_states: dict[str, str] | None,
    ) -> dict[str, Any]:
        reasons: list[str] = []
        if prepare_ok is not True:
            reasons.append("prepare_not_ok")
        if not isinstance(publisher_dry_run, dict):
            reasons.append("publisher_dry_run_missing")
        else:
            if publisher_dry_run.get("status") != "dry_run":
                reasons.append("publisher_dry_run_status_invalid")
            if publisher_dry_run.get("can_promote") is not True:
                reasons.append("publisher_dry_run_cannot_promote")
        if not isinstance(rebuilt_table_bytes, (bytes, bytearray)) or not isinstance(
            sealed_table_bytes, (bytes, bytearray)
        ) or not rebuilt_table_bytes or not sealed_table_bytes:
            reasons.append("serving_table_bytes_missing")
        elif bytes(rebuilt_table_bytes) != bytes(sealed_table_bytes):
            reasons.append("serving_table_bytes_mismatch")
        if not isinstance(step_states, dict) or set(step_states) != set(r33_switch.STEPS):
            reasons.append("step_states_invalid")
        elif any(step_states[s] != "pending" for s in r33_switch.STEPS):
            reasons.append("step_states_not_all_pending")
        return {
            "status": "pass" if not reasons else "fail_attributable",
            "reasons": reasons,
            "evidence": {"check": "h0", "stub": True},
        }

    @staticmethod
    def h1(
        *,
        step_states: dict[str, str] | None,
        active_approval: dict[str, Any] | None,
        packet: dict[str, Any] | None,
        worker_merged_digest: str | None,
        resolver_checks: dict[str, Any] | None,
    ) -> dict[str, Any]:
        reasons: list[str] = []
        if not isinstance(step_states, dict) or set(step_states) != set(r33_switch.STEPS):
            reasons.append("step_states_invalid")
        elif any(step_states[s] != "done" for s in r33_switch.STEPS):
            reasons.append("step_states_not_all_done")
        if not isinstance(packet, dict):
            reasons.append("invalid_packet")
            return {"status": "fail_attributable", "reasons": reasons, "evidence": {"check": "h1", "stub": True}}
        expected_approval = packet.get("approval")
        if not isinstance(active_approval, dict) or digest(active_approval) != digest(expected_approval):
            reasons.append("active_approval_mismatch")
        expected_cfg_digest = digest(expected_approval["configuration"]["trading_config"])
        if worker_merged_digest != expected_cfg_digest:
            reasons.append("worker_merged_digest_mismatch")
        expected_models = list(packet["ensemble"]["model_order"])
        base_artifacts = packet["ensemble"]["base_artifacts"]
        if not isinstance(resolver_checks, dict):
            reasons.append("resolver_checks_missing")
        else:
            models_map = (
                resolver_checks["models"]
                if isinstance(resolver_checks.get("models"), dict)
                else resolver_checks
            )
            for model in expected_models:
                entry = models_map.get(model)
                base = base_artifacts.get(model) or {}
                if not isinstance(entry, dict) or entry.get("serving_eligible") is not True:
                    reasons.append("resolver_model_not_serving_eligible")
                    break
                actual_id = entry.get("serving_artifact_id", entry.get("artifact_id"))
                if actual_id != base.get("artifact_id"):
                    reasons.append("resolver_artifact_id_mismatch")
                    break
                if str(entry.get("checksum") or "").lower() != str(base.get("checksum") or "").lower():
                    reasons.append("resolver_checksum_mismatch")
                    break
        return {
            "status": "pass" if not reasons else "fail_attributable",
            "reasons": reasons,
            "evidence": {"check": "h1", "stub": True},
        }

    @staticmethod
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
        if is_trading_day is False:
            return {"status": "wait", "reasons": ["non_trading_day"], "evidence": {"check": "h2", "stub": True}}
        if not isinstance(packet, dict):
            return {"status": "inconclusive", "reasons": ["invalid_packet"], "evidence": {"check": "h2", "stub": True}}
        expected_models = list(packet["ensemble"]["model_order"])
        expected_l3 = r33_switch.l3_identity(packet["ensemble"])
        eff = (
            ((packet.get("approval") or {}).get("approved_r33_cutover") or {})
            .get("first_night", {})
            .get("effective_signal_date")
        )
        cov_meta = None
        for row in coverage_rows or []:
            if not isinstance(row, dict):
                continue
            raw_meta = row.get("meta") if "meta" in row else row
            meta = json.loads(raw_meta) if isinstance(raw_meta, str) else raw_meta
            if isinstance(meta, dict) and meta.get("schema_version") == "r33-serving-coverage-v1":
                if eff is None or str(meta.get("signal_date") or "") >= eff:
                    cov_meta = meta
        ps = pipeline_status if isinstance(pipeline_status, dict) else {"status": pipeline_status}
        ps_status = str(ps.get("status") or "").strip().lower()
        exceeded = (
            max_wait_trading_days is not None
            and waited_trading_days is not None
            and waited_trading_days >= max_wait_trading_days
        )
        if cov_meta is None:
            if ps_status in ("failed", "error", "failure"):
                if ps.get("attributable_to_bundle") is True:
                    return {
                        "status": "fail_attributable",
                        "reasons": ["pipeline_failed_attributable"],
                        "evidence": {"check": "h2", "stub": True},
                    }
                return {
                    "status": "inconclusive",
                    "reasons": ["pipeline_failed_unrelated"],
                    "evidence": {"check": "h2", "stub": True},
                }
            if ps_status in ("", "pending", "waiting", "running", "not_started"):
                return {
                    "status": "inconclusive" if exceeded else "wait",
                    "reasons": (["pipeline_not_completed", "max_wait_trading_days_exceeded"] if exceeded else ["pipeline_not_completed"]),
                    "evidence": {"check": "h2", "stub": True},
                }
            return {"status": "inconclusive", "reasons": ["coverage_row_missing"], "evidence": {"check": "h2", "stub": True}}
        reasons: list[str] = []
        if cov_meta.get("models_fully_missing"):
            reasons.append("models_fully_missing")
        if cov_meta.get("day_aborted") is not False:
            reasons.append("day_aborted")
        if set((cov_meta.get("by_model") or {}).keys()) != set(expected_models):
            reasons.append("by_model_keys_mismatch")
        if set(cov_meta.get("uninformative_models") or []) & set(expected_models):
            reasons.append("uninformative_models_in_roster")
        plan_obj = plan_head
        if isinstance(plan_head, dict) and isinstance(plan_head.get("payload_json"), str):
            plan_obj = {**plan_head, **json.loads(plan_head["payload_json"])}
        if not isinstance(plan_obj, dict) or plan_obj.get("l3_identity") != expected_l3:
            reasons.append("plan_head_l3_identity_mismatch")
        return {
            "status": "pass" if not reasons else "fail_attributable",
            "reasons": reasons,
            "evidence": {"check": "h2", "stub": True},
        }


def _call_r33_switch_prepare(policy: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
    """Call ``r33_switch.prepare``, forwarding ``nonregression_thresholds`` when AP-6 is merged."""
    sig = inspect.signature(r33_switch.prepare)
    if "nonregression_thresholds" in sig.parameters:
        kwargs["nonregression_thresholds"] = policy
    return r33_switch.prepare(**kwargs)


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
    if "hac_level" in sig.parameters:
        nr = policy["thresholds"]["l3_monthly_nonregression"]
        kwargs["hac_level"] = nr["hac_level"]
        kwargs["min_upper"] = nr["min_upper_bound"]
        kwargs["min_paired_days"] = nr["min_paired_days"]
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
    degradation_runner: Callable[..., dict[str, Any]] | None = None
    health_module: Any = None
    pipeline_status_reader: Callable[[str], dict[str, Any] | str | None] | None = None
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc)
    run_id_fn: Callable[[], str] = lambda: uuid.uuid4().hex[:12]
    controller_source_sha: Callable[[], str] = lambda: os.environ.get("STOCKVISION_SOURCE_SHA", "").strip()
    policy_path: str | Path | None = None


def _default_runtime_key() -> str:
    path = Path(__file__).resolve().parent / "native_execution_behavior_release.json"
    return str(json.loads(path.read_text(encoding="utf-8"))["runtime_admission"])


def _default_bucket() -> Any:
    from google.cloud import storage

    return storage.Client().bucket(os.environ.get("GCS_BUCKET_NAME") or "stockvision-models")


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
        return fn(packet, d1_client=client_for_domain("learning"), confirm=confirm)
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


def _default_pipeline_status_reader(ops_query: Callable[[str, list[Any]], list[dict[str, Any]]]):
    def _read(as_of: str) -> dict[str, Any] | None:
        try:
            rows = ops_query(
                "SELECT level, cron_name, message, meta, created_at FROM system_logs "
                "WHERE cron_name IN ('daily-pipeline', 'evening-chain', 'r33-serving-coverage') "
                "AND created_at >= ? ORDER BY created_at DESC LIMIT 10",
                [as_of],
            )
        except Exception:
            return None
        if not rows:
            return {"status": "pending", "run_date": as_of}
        for row in rows:
            if row.get("cron_name") == "r33-serving-coverage":
                return {"status": "success", "run_date": as_of}
        latest = rows[0]
        lvl = str(latest.get("level") or "").lower()
        if lvl == "error":
            return {
                "status": "failed",
                "run_date": as_of,
                "error": str(latest.get("message") or ""),
            }
        return {"status": "success", "run_date": as_of}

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
        degradation_runner=None,
        health_module=None,
        pipeline_status_reader=_default_pipeline_status_reader(ops.query),
        policy_path=policy_path,
    )


# ── D1 learning table helpers ──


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
    rows = learning_query(f"SELECT * FROM {AUTO_PROMOTION_TABLE} WHERE cohort_id=?", [cohort_id])
    return dict(rows[0]) if rows else None


def _d1_find_active(
    learning_query: Callable[[str, list[Any]], list[dict[str, Any]]],
) -> dict[str, Any] | None:
    rows = learning_query(
        f"SELECT * FROM {AUTO_PROMOTION_TABLE} "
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
        f"INSERT INTO {AUTO_PROMOTION_TABLE} "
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
    return HINGE_ESTIMATOR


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


def _unwind_partial_forward(packet: dict[str, Any], deps: AutoPromotionDeps) -> dict[str, Any]:
    """Unwind partially written forward cutover steps (uses AP-4 ``unwind_cutover_steps`` if merged)."""
    unwind_fn = getattr(r33_switch, "unwind_cutover_steps", None)
    if unwind_fn is not None:
        return unwind_fn(
            packet,
            kv_read=deps.kv_read,
            kv_write=deps.kv_write,
            load_merged_config=deps.load_merged_config,
            d1_query=deps.learning_query,
            d1_execute=deps.learning_execute,
            snapshot_config=deps.snapshot_config,
        )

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
    candidate = {k: packet["ensemble_row"][k] for k in r33_switch.IDENTITY_KEYS}
    current = {k: (observed["pointer"] or {}).get(k) for k in r33_switch.IDENTITY_KEYS}
    if current == candidate:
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
                if observed["r33_row"] is not None:
                    deps.learning_execute(
                        "DELETE FROM active8_ensemble_artifacts_v1 WHERE artifact_id=? "
                        "AND state='candidate' AND production_effect=0",
                        [packet["ensemble_row"]["artifact_id"]],
                    )
                    steps_unwound.append("r33-row")
                continue
            write = packet["writes"][step]
            live_val = deps.kv_read(write["key"])
            if digest(live_val) == digest(write["before"]):
                continue
            if digest(live_val) != digest(write["after"]):
                raise RuntimeError("live_value_changed_before_unwind:" + write["key"])
            restored = r33_switch.rollback_value(packet, step)
            if step == "kv-config":
                deps.snapshot_config(write["after"], restored, "r33_cutover_unwind_" + packet["packet_checksum"][:16])
            deps.kv_write(write["key"], restored)
            if step == "kv-config":
                prior_cfg = packet["approval"]["prior_runtime_approval"]["configuration"]["trading_config"]
                if digest(deps.load_merged_config()) != digest(prior_cfg):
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
) -> dict[str, Any]:
    """Execute (or resume) reverse cutover to the prior R33 cohort via AP-4 ``execute_reverse_cutover``."""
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
    rollback_packet_path = f"{AUTO_PROMOTION_PREFIX}/{cohort_id}/rollback/packet.json"
    rollback_packet, _ = _read_gcs_json(deps.bucket, rollback_packet_path)
    if rollback_packet is None:
        try:
            rollback_packet = _build_reverse_cutover_packet(
                forward_packet=forward_packet,
                policy=policy,
                policy_checksum=policy_checksum,
                as_of=as_of,
                deps=deps,
            )
            _write_once_json(deps.bucket, rollback_packet_path, rollback_packet)
        except Exception as exc:
            err_receipt = {
                "status": "rollback_failed",
                "cohort_id": cohort_id,
                "trigger_reason": trigger_reason,
                "error": str(exc),
                "policy_checksum": policy_checksum,
                "recorded_at": _iso_utc(deps.now_fn()),
            }
            _, r_sha = _write_once_json(
                deps.bucket,
                f"{AUTO_PROMOTION_PREFIX}/{cohort_id}/rollback/result-{run_id}.json",
                err_receipt,
            )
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
        _, r_sha = _write_once_json(
            deps.bucket,
            f"{AUTO_PROMOTION_PREFIX}/{cohort_id}/rollback/result-{run_id}.json",
            err_receipt,
        )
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
        cur_mode = parse_auto_promotion_mode(deps.kv_read_raw(AUTO_PROMOTION_MODE_KEY))
        if cur_mode != "on":
            raise KillSwitchHalted(step=step, observed_mode=cur_mode)

    try:
        rb_result = exec_fn(
            rollback_packet,
            now=deps.now_fn().astimezone(timezone.utc),
            kv_read=deps.kv_read,
            kv_write=deps.kv_write,
            load_merged_config=deps.load_merged_config,
            verify_active_approval=deps.verify_active_approval,
            d1_query=deps.learning_query,
            promote_reinstate=lambda pkt: deps.promote_reinstate(pkt, True),
            snapshot_config=deps.snapshot_config,
            read_serving_table=lambda p: _read_gcs_bytes(deps.bucket, p),
            before_step=_before_rollback_step,
        )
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
        _write_once_json(
            deps.bucket,
            f"{AUTO_PROMOTION_PREFIX}/{cohort_id}/rollback/halt-{halted.step}-{run_id}.json",
            halt_doc,
        )
        return {
            "status": "halted_by_kill_switch",
            "mode": halted.observed_mode,
            "cohort_id": cohort_id,
            "halted_before_step": halted.step,
            "reason": "halted_by_kill_switch",
            "policy_checksum": policy_checksum,
        }

    # If execute_reverse_cutover caught KillSwitchHalted inside its try/except block, surface it cleanly.
    if isinstance(rb_result, dict) and "halted_by_kill_switch:" in str(rb_result.get("error") or ""):
        err_parts = str(rb_result["error"]).split(":")
        step_name = err_parts[1] if len(err_parts) > 1 else str(rb_result.get("failed_step") or "unknown")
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
        _write_once_json(
            deps.bucket,
            f"{AUTO_PROMOTION_PREFIX}/{cohort_id}/rollback/halt-{step_name}-{run_id}.json",
            halt_doc,
        )
        return {
            "status": "halted_by_kill_switch",
            "mode": obs_mode,
            "cohort_id": cohort_id,
            "halted_before_step": step_name,
            "reason": "halted_by_kill_switch",
            "policy_checksum": policy_checksum,
        }

    receipt = {
        "cohort_id": cohort_id,
        "trigger_reason": trigger_reason,
        "rollback_result": rb_result,
        "policy_checksum": policy_checksum,
        "recorded_at": _iso_utc(deps.now_fn()),
    }
    _, r_sha = _write_once_json(
        deps.bucket,
        f"{AUTO_PROMOTION_PREFIX}/{cohort_id}/rollback/result-{run_id}.json",
        receipt,
    )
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
) -> dict[str, Any]:
    """Execute (or resume) the 5 forward cutover steps in ``mode=on``, then run H1."""
    now = deps.now_fn().astimezone(timezone.utc)
    _call_r33_switch_validate_packet(packet, now=now, rollback=False, policy=policy)
    granted_cfg = packet["approval"]["configuration"]["trading_config"]
    prefix = f"{AUTO_PROMOTION_PREFIX}/{cohort_id}"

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
            if step == "kv-config":
                if digest(deps.load_merged_config()) != digest(granted_cfg):
                    raise RuntimeError("worker_merged_config_not_the_granted_config")
            if step == "grant":
                if digest(deps.verify_active_approval(packet["admission"])) != digest(packet["approval"]):
                    raise RuntimeError("active_grant_not_the_cutover_grant")
            continue

        # Kill-switch re-read BEFORE EVERY write (SPEC §5 P2).
        live_mode = parse_auto_promotion_mode(deps.kv_read_raw(AUTO_PROMOTION_MODE_KEY))
        if live_mode != "on":
            halt_receipt = {
                "status": "halted_by_kill_switch",
                "cohort_id": cohort_id,
                "halted_before_step": step,
                "observed_mode": live_mode,
                "step_states": states,
                "steps_executed": steps_executed,
                "policy_checksum": policy_checksum,
                "recorded_at": _iso_utc(deps.now_fn()),
            }
            _, halt_sha = _write_once_json(
                deps.bucket,
                f"{prefix}/halt-{step}-{run_id}.json",
                halt_receipt,
            )
            return {
                "status": "halted_by_kill_switch",
                "mode": live_mode,
                "cohort_id": cohort_id,
                "halted_before_step": step,
                "reason": "halted_by_kill_switch",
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
                    if digest(deps.load_merged_config()) != digest(granted_cfg):
                        raise RuntimeError("worker_merged_config_not_the_granted_config")
                if deps.kv_read(write["key"]) != write["before"]:
                    raise RuntimeError("live_state_drift:live_value_changed_before_write:" + write["key"])
                if step == "kv-config":
                    step_detail["snapshot_id"] = deps.snapshot_config(
                        write["before"],
                        write["after"],
                        "r33_auto_promotion_" + packet["packet_checksum"][:16],
                    )
                    if deps.kv_read(write["key"]) != write["before"]:
                        raise RuntimeError("live_state_drift:live_value_changed_before_write:" + write["key"])
                deps.kv_write(write["key"], write["after"])
                any_written = True
                if step == "kv-config":
                    if digest(deps.load_merged_config()) != digest(granted_cfg):
                        raise RuntimeError("worker_merged_config_not_the_granted_config")
                if step == "grant":
                    if digest(deps.verify_active_approval(packet["admission"])) != digest(packet["approval"]):
                        raise RuntimeError("active_grant_not_the_cutover_grant")
                step_detail["key"] = write["key"]
                step_detail["to_checksum"] = digest(write["after"])
            elif step == "r33-row":
                from services.r33_crossfit_serving import table_bytes

                if digest(deps.load_merged_config()) != digest(granted_cfg):
                    raise RuntimeError("worker_merged_config_not_the_granted_config")
                if digest(deps.verify_active_approval(packet["admission"])) != digest(packet["approval"]):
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
                row = packet["ensemble_row"]
                columns = list(row)
                deps.learning_execute(
                    f"INSERT INTO active8_ensemble_artifacts_v1 ({','.join(columns)},state,production_effect) "
                    f"VALUES ({','.join('?' for _ in columns)},'candidate',0) ON CONFLICT(artifact_id) DO NOTHING",
                    [row[c] for c in columns],
                )
                any_written = True
                if r33_switch.step_states(packet, _observe_live_state(packet, deps))["r33-row"] != "done":
                    raise RuntimeError("r33_row_readback_mismatch")
                step_detail["serving_table_path"] = st_path
                step_detail["artifact_id"] = row["artifact_id"]
            elif step == "promotion":
                if digest(deps.load_merged_config()) != digest(granted_cfg):
                    raise RuntimeError("worker_merged_config_not_the_granted_config")
                if digest(deps.verify_active_approval(packet["admission"])) != digest(packet["approval"]):
                    raise RuntimeError("active_grant_not_the_cutover_grant")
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
            _write_once_json(deps.bucket, f"{prefix}/steps/{step}.json", step_receipt)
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
            # Mid-way failure after partial writes (before promotion committed): unwind in reverse order.
            if any_written or steps_executed:
                unwind = _unwind_partial_forward(packet, deps)
                unwind_receipt = {
                    "cohort_id": cohort_id,
                    "failed_step": step,
                    "error": str(exc),
                    "unwind": unwind,
                    "policy_checksum": policy_checksum,
                    "recorded_at": _iso_utc(deps.now_fn()),
                }
                _, u_sha = _write_once_json(
                    deps.bucket,
                    f"{prefix}/rollback/unwind-{step}-{run_id}.json",
                    unwind_receipt,
                )
                final_status = "rolled_back" if unwind.get("status") == "rolled_back" else "rollback_failed"
                _d1_upsert(
                    deps.learning_execute,
                    cohort_id=cohort_id,
                    status=final_status,
                    now_iso=_iso_utc(deps.now_fn()),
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
    final_states = r33_switch.step_states(packet, _observe_live_state(packet, deps))
    active_approval = deps.verify_active_approval(packet["admission"])
    worker_merged_digest = digest(deps.load_merged_config())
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
    _, h1_sha = _write_once_json(deps.bucket, f"{prefix}/health/h1.json", h1_receipt)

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
    return {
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


def _evaluate_h2_for_cohort(
    *,
    cohort_id: str,
    as_of: str,
    run_id: str,
    policy: dict[str, Any],
    policy_checksum: str,
    deps: AutoPromotionDeps,
    health_mod: Any,
) -> dict[str, Any]:
    """Run H2 post-pipeline verification for an ``applied_unverified`` cohort."""
    prefix = f"{AUTO_PROMOTION_PREFIX}/{cohort_id}"
    packet, _ = _read_gcs_json(deps.bucket, f"{prefix}/packet.json")
    if packet is None:
        return {
            "status": "inconclusive",
            "mode": "on",
            "cohort_id": cohort_id,
            "reason": "applied_packet_missing",
            "policy_checksum": policy_checksum,
        }

    trading_today = tw_is_trading_day(as_of, read_holiday=deps.kv_read_raw)
    eff_date = (
        ((packet.get("approval") or {}).get("approved_r33_cutover") or {})
        .get("first_night", {})
        .get("effective_signal_date")
    )
    waited_days = (
        count_trading_days_between(eff_date, as_of, read_holiday=deps.kv_read_raw)
        if isinstance(eff_date, str) and _ISO_DATE_RE.fullmatch(eff_date)
        else 0
    )
    coverage_rows = deps.ops_query(
        "SELECT level, cron_name, message, meta, created_at FROM system_logs "
        "WHERE cron_name = 'r33-serving-coverage' ORDER BY created_at DESC LIMIT 20",
        [],
    )
    plan_rows = deps.paper_query(
        "SELECT p.* FROM l4_portfolio_head_v1 h "
        "JOIN l4_portfolio_plans_v1 p ON h.plan_id = p.plan_id "
        "WHERE h.account_id = 1",
        [],
    )
    plan_head = plan_rows[0] if plan_rows else None
    pipeline_status = (
        deps.pipeline_status_reader(as_of) if deps.pipeline_status_reader is not None else None
    )

    h2_result = health_mod.h2(
        coverage_rows=coverage_rows,
        plan_head=plan_head,
        packet=packet,
        is_trading_day=trading_today,
        pipeline_status=pipeline_status,
        max_wait_trading_days=policy["h2"]["max_wait_trading_days"],
        waited_trading_days=waited_days,
    )
    h2_receipt = {
        **h2_result,
        "cohort_id": cohort_id,
        "as_of": as_of,
        "waited_trading_days": waited_days,
        "packet_checksum": packet["packet_checksum"],
        "policy_checksum": policy_checksum,
        "checked_at": _iso_utc(deps.now_fn()),
    }
    h2_path = f"{prefix}/health/h2-{as_of}.json"
    try:
        _, h2_sha = _write_once_json(deps.bucket, h2_path, h2_receipt)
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
        return {
            "status": "inconclusive",
            "mode": "on",
            "cohort_id": cohort_id,
            "reason": ",".join(reasons) or "inconclusive",
            "receipt_checksum": h2_sha,
            "h2": h2_result,
            "policy_checksum": policy_checksum,
        }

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
    )


def _validate_rehearsal(rehearsal: Any, mode: str) -> dict[str, str] | None:
    if rehearsal is None:
        return None
    if mode != "dry_run":
        raise AutoPromotionBadRequest("rehearsal_only_allowed_in_dry_run")
    if not isinstance(rehearsal, dict):
        raise AutoPromotionBadRequest("rehearsal_must_be_object")
    extra = set(rehearsal) - {"assume_live_cohort"}
    if extra:
        raise AutoPromotionBadRequest("rehearsal_unexpected_keys:" + ",".join(sorted(extra)))
    assume = rehearsal.get("assume_live_cohort")
    if not isinstance(assume, str) or not assume.strip():
        raise AutoPromotionBadRequest("rehearsal_assume_live_cohort_required")
    return {"assume_live_cohort": assume.strip()}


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
) -> dict[str, Any]:
    decision_sha: str | None = None
    if prefix is not None:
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
        _, decision_sha = _write_once_json(deps.bucket, f"{prefix}/decision.json", doc)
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
    return {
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


def run_auto_promotion(
    *,
    as_of: str | None = None,
    rehearsal: dict[str, Any] | None = None,
    deps: AutoPromotionDeps | None = None,
) -> dict[str, Any]:
    """Main entry point for ``POST /r33/auto_promotion/run``."""
    rt = deps or build_default_deps()
    policy, policy_checksum = load_policy(rt.policy_path)
    health_mod = rt.health_module or _resolve_health_module()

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

    resolved_as_of = as_of or rt.now_fn().astimezone(timezone(timedelta(hours=8))).date().isoformat()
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
        )
    finally:
        lock.release()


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
            )

        # 3. Check in-flight / pending-verification cohort first (SPEC §4 step 1).
        active = _d1_find_active(deps.learning_query)
        if active is not None:
            active_cohort = active["cohort_id"]
            active_status = active["status"]
            if active_status in ("rolling_back", "rollback_failed"):
                fwd_pkt, _ = _read_gcs_json(deps.bucket, f"{AUTO_PROMOTION_PREFIX}/{active_cohort}/packet.json")
                if fwd_pkt is None:
                    return {
                        "status": "rollback_failed",
                        "severity": "critical",
                        "mode": "on",
                        "cohort_id": active_cohort,
                        "reason": "forward_packet_missing_for_rollback_resume",
                        "policy_checksum": policy_checksum,
                    }
                return _execute_rollback_for_cohort(
                    cohort_id=active_cohort,
                    forward_packet=fwd_pkt,
                    trigger_reason=str(active.get("hold_reason") or "resume_rollback"),
                    policy=policy,
                    policy_checksum=policy_checksum,
                    as_of=as_of,
                    run_id=run_id,
                    deps=deps,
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
                )
            if active_status == "applying":
                fwd_pkt, _ = _read_gcs_json(deps.bucket, f"{AUTO_PROMOTION_PREFIX}/{active_cohort}/packet.json")
                if fwd_pkt is None:
                    return {
                        "status": "drift",
                        "mode": "on",
                        "cohort_id": active_cohort,
                        "reason": "applying_packet_missing",
                        "policy_checksum": policy_checksum,
                    }
                return _execute_forward_steps_and_h1(
                    cohort_id=active_cohort,
                    packet=fwd_pkt,
                    policy=policy,
                    policy_checksum=policy_checksum,
                    as_of=as_of,
                    run_id=run_id,
                    deps=deps,
                    health_mod=health_mod,
                )

    # 4. Evaluate latest sealed candidate cohort from r33_roster_selection_v1.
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
            "cohort_id": None,
            "reason": "no_selection_row",
            "policy_checksum": policy_checksum,
        }
    sel = sel_rows[0]
    cohort_id = str(sel["cohort_id"])
    prefix = f"{AUTO_PROMOTION_PREFIX}/{cohort_id}" if mode == "on" else f"{DRY_RUN_PREFIX}/{cohort_id}/{run_id}"

    if mode == "on":
        existing_row = _d1_get_cohort(deps.learning_query, cohort_id)
        if existing_row is not None and existing_row.get("status") in TERMINAL_D1_STATUSES:
            return {
                "status": "noop",
                "mode": mode,
                "cohort_id": cohort_id,
                "reason": f"already_{existing_row['status']}",
                "policy_checksum": policy_checksum,
            }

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
    bundle_path = f"{BUNDLE_PREFIX}/{cohort_id}/bundle.json"
    bundle_raw = _read_gcs_bytes(deps.bucket, bundle_path)
    if bundle_raw is None:
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason="hold:bundle_missing",
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
        )
    bundle_sha256 = _sha256_bytes(bundle_raw)
    bundle_raw_2 = _read_gcs_bytes(deps.bucket, bundle_path)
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
    checks = bundle.get("oof_checks") if isinstance(bundle, dict) else None
    if (
        not isinstance(bundle, dict)
        or bundle.get("schema_version") != BUNDLE_SCHEMA
        or bundle.get("status") != "sealed"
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
        rehearsal["assume_live_cohort"] if rehearsal is not None else str(pointer.get("cohort_id") or "")
    )
    effective_live_cutoff: str | None = None
    if rehearsal is not None:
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

    # Gate 5: cohort >= first_auto_cohort (bypassed only in dry_run with explicit rehearsal).
    first_auto = policy["first_auto_cohort"]
    first_auto_bypassed = False
    if not _cohort_meets_first_auto(
        cohort_id=cohort_id,
        knowledge_cutoff_date=cand_cutoff,
        first_auto_cohort=first_auto,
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

    # Gate 6: OPB cutover_warm_start.enabled == True (Wei 12/05 #7).
    raw_cfg = deps.kv_read("trading:config")
    old_admission = deps.kv_read(KEY)
    merged_cfg = deps.load_merged_config()
    warm_start = ((merged_cfg.get("l4Distribution") or {}).get("opb") or {}).get("cutover_warm_start")
    if not isinstance(warm_start, dict) or warm_start.get("enabled") is not True:
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason="hold:opb_warm_start_disabled",
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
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
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason=f"hold:degradation_failed:{exc}",
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
            degradation_status="error",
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
    _, deg_sha = _write_once_json(deps.bucket, f"{prefix}/degradation_check.json", deg_receipt)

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

    # 5. Prepare 5-step packet via r33_switch.prepare.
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
    if sealed_bytes is None:
        sealed_bytes = rebuilt_bytes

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
    # In dry_run rehearsal when live pointer is already on target cohort (e.g. AP-12 replaying
    # 12/07 cutover with assume_live_cohort=<11月>), derive consistent in-memory baseline inputs
    # (preferring prior_grant.prior_runtime_approval if it matches effective_live_cohort; never
    # mutating any live state).
    prepare_raw = raw_cfg
    prepare_merged = merged_cfg
    prepare_prior = prior_grant
    prepare_old_admission = old_admission
    prepare_pointer = pointer
    prepare_runtime_before = deps.kv_read(runtime_key)
    if mode == "dry_run" and rehearsal is not None and pointer.get("cohort_id") == cohort_id:
        embedded_prior = prior_grant.get("prior_runtime_approval") if isinstance(prior_grant, dict) else None
        embedded_adm = embedded_prior.get("admission") if isinstance(embedded_prior, dict) else None
        embedded_l3 = (
            ((embedded_adm.get("strategy_bundle") or {}).get("candidate_l3_identity"))
            if isinstance(embedded_adm, dict)
            else None
        )
        if (
            isinstance(embedded_prior, dict)
            and isinstance(embedded_adm, dict)
            and isinstance(embedded_l3, dict)
            and embedded_l3.get("cohort_id") == effective_live_cohort
        ):
            prepare_prior = deepcopy(embedded_prior)
            prepare_old_admission = deepcopy(embedded_adm)
            prepare_merged = deepcopy(embedded_prior["configuration"]["trading_config"])
            prepare_raw = deepcopy(raw_cfg)
            prepare_raw["l4Distribution"] = deepcopy(prepare_merged["l4Distribution"])
            if "exit" in prepare_merged:
                prepare_raw["exit"] = {**(prepare_raw.get("exit") or {}), **prepare_merged["exit"]}
            prepare_pointer = {**pointer, **{k: embedded_l3[k] for k in r33_switch.IDENTITY_KEYS}}
            prepare_runtime_before = deepcopy(embedded_prior)
        else:
            prepare_pointer = {**pointer, "cohort_id": effective_live_cohort}
            prepare_merged = deepcopy(merged_cfg)
            prepare_merged["l4Distribution"]["artifact"]["l3_identity"]["cohort_id"] = effective_live_cohort
            prepare_raw = deepcopy(raw_cfg)
            prepare_raw["l4Distribution"] = deepcopy(prepare_merged["l4Distribution"])
            prepare_old_admission = deepcopy(old_admission)
            prepare_old_admission["strategy_bundle"]["candidate_l3_identity"]["cohort_id"] = effective_live_cohort
            prepare_old_admission["configuration"]["trading_config"] = deepcopy(prepare_merged)
            prepare_prior = deepcopy(prior_grant)
            prepare_prior["admission"] = deepcopy(prepare_old_admission)
            prepare_prior["configuration"]["trading_config"] = deepcopy(prepare_merged)
            prepare_prior["approval_checksum"] = digest(
                {k: v for k, v in prepare_prior.items() if k != "approval_checksum"}
            )
            prepare_runtime_before = deepcopy(prepare_prior)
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
    )
    packet["controller_source_sha"] = deps.controller_source_sha()
    packet["policy_checksum"] = policy_checksum
    r33_switch.seal(packet)
    _, packet_sha = _write_once_json(deps.bucket, f"{prefix}/packet.json", packet)

    # 6. H0 pre-write health check (AP-5).
    observed = _observe_live_state(packet, deps)
    if mode == "dry_run" and rehearsal is not None and observed["pointer"].get("cohort_id") == cohort_id:
        observed = {
            **observed,
            "trading:config": prepare_raw,
            KEY: prepare_old_admission,
            runtime_key: prepare_runtime_before,
            "pointer": prepare_pointer,
            "r33_row": None,
        }
    initial_states = r33_switch.step_states(packet, observed)
    pub_dry = deps.promote_forward(packet, False)
    h0_result = health_mod.h0(
        prepare_ok=True,
        publisher_dry_run=pub_dry,
        rebuilt_table_bytes=rebuilt_bytes,
        sealed_table_bytes=sealed_bytes,
        step_states=initial_states,
    )
    h0_receipt = {
        **h0_result,
        "cohort_id": cohort_id,
        "packet_checksum": packet["packet_checksum"],
        "policy_checksum": policy_checksum,
        "checked_at": _iso_utc(deps.now_fn()),
    }
    _, h0_sha = _write_once_json(deps.bucket, f"{prefix}/health/h0.json", h0_receipt)

    if h0_result["status"] != "pass":
        reason = "hold:h0_failed:" + ",".join(h0_result.get("reasons") or ["unknown"])
        return _record_hold(
            mode=mode,
            cohort_id=cohort_id,
            hold_reason=reason,
            prefix=prefix,
            policy_checksum=policy_checksum,
            deps=deps,
            degradation_status="pass",
            degradation_receipt_checksum=deg_sha,
            extra={"h0": h0_result, "packet_checksum": packet["packet_checksum"]},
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
            "packet_checksum": packet["packet_checksum"],
            "packet_receipt_sha256": packet_sha,
            "degradation_status": "pass",
            "degradation_receipt_checksum": deg_sha,
            "nonregression_sha256": nr_sha,
            "h0_status": h0_result["status"],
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
            "h0": h0_result,
            "policy_checksum": policy_checksum,
        }

    # 8. Mode=on: write decision.json, mark applying in D1, execute 5 steps + H1.
    decision_doc = {
        "status": "decided",
        "mode": "on",
        "cohort_id": cohort_id,
        "prior_cohort_id": effective_live_cohort,
        "packet_checksum": packet["packet_checksum"],
        "packet_receipt_sha256": packet_sha,
        "degradation_status": "pass",
        "degradation_receipt_checksum": deg_sha,
        "nonregression_sha256": nr_sha,
        "h0_status": h0_result["status"],
        "h0_receipt_sha256": h0_sha,
        "policy_checksum": policy_checksum,
        "decided_at": _iso_utc(deps.now_fn()),
    }
    _, decision_sha = _write_once_json(deps.bucket, f"{prefix}/decision.json", decision_doc)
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
        h0_result=h0_result,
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
                f"SELECT * FROM {AUTO_PROMOTION_TABLE} ORDER BY updated_at DESC LIMIT 10",
                [],
            )
            recent = [dict(r) for r in rows]
            record = recent[0] if recent else None

    receipts: dict[str, Any] | None = None
    target_cohort = cohort_id or (record.get("cohort_id") if isinstance(record, dict) else None)
    if target_cohort:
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
