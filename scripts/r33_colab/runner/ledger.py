"""CU dual-accounting ledger, stage caps, and immutable per-run version pin (`run.json`).

Provenance:
- CU accounting model (`wall_s / 3600 * 2.73` paired with `colab usage` delta, taking max)
  and conservative budget guardrails are ported from:
    `/Volumes/FireCuda/CloudCode/colab-mining/repo/research/seq_ablation/driver.py`
  and calibrated to SPEC §1.1, §4, §5.4 (Wei D8: 400 CU Dec validation, 250 CU monthly).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import re
from typing import Any, Mapping

from .transport import ColabUsageSnapshot, _redact_secrets, redact_structure

# Empirically calibrated L4 burn rate (#590 g5_4_stage1.log: 23.54 CU / 8.625 h = 2.73 CU/h).
L4_CU_PER_HOUR = 2.73

# Three-layer time & idle guardrails (SPEC §4 & C3).
MAX_VM_WALL_S = 30 * 3600  # 108,000 s hard self-kill inside VM detached wrapper
IDLE_ALERT_SECONDS = 45 * 60  # 2,700 s without task progress triggers idle alert
POLL_INTERVAL_SECONDS = 5 * 60  # 300 s Mac poll + GCS heartbeat interval
L4_WAIT_POLL_INTERVAL_S = 30 * 60  # 1,800 s L4 availability check interval (D9)
L4_WAIT_MAX_SECONDS = 6 * 3600  # 21,600 s max L4 wait before l4_unavailable_6h (D9)

# Stage CU caps from SPEC §5.4 (Wei D8).
DECEMBER_TOTAL_CU_CAP = 400.0
MONTHLY_TOTAL_CU_CAP = 250.0
DECEMBER_VALIDATION_STAGES: frozenset[str] = frozenset({
    "env_probe",
    "smoke",
    "shadow_a",
    "shadow_b",
    "gc2_gc4",
    "rerun_reserve",
})
MONTHLY_PRODUCTION_STAGES: frozenset[str] = frozenset({
    "monthly_staging_probe",
    "monthly_oof",
    "monthly_full_fit",
    "monthly_reserve",
})
STAGE_CU_CAPS: Mapping[str, float] = {
    # December validation stages (total 400 CU)
    "env_probe": 8.0,
    "smoke": 15.0,
    "shadow_a": 100.0,
    "shadow_b": 100.0,
    "gc2_gc4": 30.0,
    "rerun_reserve": 100.0,
    # Monthly production stages (total 250 CU)
    "monthly_staging_probe": 15.0,
    "monthly_oof": 150.0,
    "monthly_full_fit": 50.0,
    "monthly_reserve": 35.0,
}

RUN_RECORD_SCHEMA_VERSION = "r33-colab-run-v1"
_HEX40_RE = re.compile(r"^[0-9a-f]{40}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


class FrozenVersionDriftError(ValueError):
    """Raised fail-closed when resume detects drift in frozen lock/code_tar/shim/image versions."""


class RunRecordCorruptError(ValueError):
    """Raised when an existing immutable `run.json` cannot be parsed or fails schema validation."""


class MonthlyCuBudgetExceededError(ValueError):
    """Raised fail-closed before `colab new` when total monthly/December CU budget would be exceeded."""


def stage_budget_pool(stage: str) -> tuple[str, float]:
    """Return `(pool_name, total_cap_cu)` for a SPEC §5.4 stage."""
    key = str(stage or "").strip()
    if key in DECEMBER_VALIDATION_STAGES:
        return "december_validation", DECEMBER_TOTAL_CU_CAP
    if key in MONTHLY_PRODUCTION_STAGES:
        return "monthly_production", MONTHLY_TOTAL_CU_CAP
    raise ValueError(f"unknown_stage_for_cu_cap:{stage!r}")


def resolve_stage_cu_cap(stage: str, *, override_cap: float | None = None) -> float:
    """Resolve positive stage CU cap from SPEC §5.4; override may only tighten (never exceed SPEC cap)."""
    key = str(stage or "").strip()
    if key not in STAGE_CU_CAPS:
        raise ValueError(f"unknown_stage_for_cu_cap:{stage!r}")
    spec_cap = float(STAGE_CU_CAPS[key])
    if override_cap is not None:
        cap = float(override_cap)
        if not math.isfinite(cap) or cap <= 0.0:
            raise ValueError(f"invalid_stage_cu_cap:{override_cap!r}")
        if cap > spec_cap:
            raise ValueError(
                f"stage_cu_cap_override_exceeds_spec_cap:stage={key}:override={cap}:spec_cap={spec_cap}"
            )
        return cap
    return spec_cap


def compute_pool_cu_usage(
    runs_root: Path,
    *,
    stage: str,
    year_month: str,
    exclude_run_key: str | None = None,
) -> tuple[float, list[dict[str, Any]]]:
    """Scan `<runs_root>/*/session_state.json` + `run.json` for cumulative CU burned in the same month & pool.

    Implements SPEC §9 / S2 (250 CU monthly / 400 CU December validation cap enforcement).
    """
    pool_name, _ = stage_budget_pool(stage)
    root = Path(runs_root)
    if not root.is_dir():
        return 0.0, []
    total = 0.0
    entries: list[dict[str, Any]] = []
    for child in sorted(root.iterdir()):
        if not child.is_dir():
            continue
        state_file = child / "session_state.json"
        if not state_file.is_file():
            continue
        try:
            state_doc = json.loads(state_file.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(state_doc, Mapping):
            continue
        run_key = str(state_doc.get("run_key") or child.name).strip()
        if exclude_run_key and run_key == exclude_run_key:
            continue
        cum_cu = float(state_doc.get("cumulative_cu") or 0.0)
        if not math.isfinite(cum_cu) or cum_cu <= 0.0:
            continue

        run_stage = ""
        run_month = ""
        run_file = child / "run.json"
        if run_file.is_file():
            try:
                run_doc = json.loads(run_file.read_text(encoding="utf-8"))
                if isinstance(run_doc, Mapping):
                    run_stage = str(run_doc.get("stage") or "").strip()
                    created = str(run_doc.get("created_at") or "").strip()
                    if len(created) >= 7:
                        run_month = created[:7]
            except Exception:
                pass
        if not run_stage:
            run_stage = str(state_doc.get("stage") or "").strip()
        if not run_month:
            updated = str(state_doc.get("updated_at") or "").strip()
            if len(updated) >= 7:
                run_month = updated[:7]

        # Match same budget pool and same YYYY-MM month (if month recorded).
        if run_stage in STAGE_CU_CAPS:
            other_pool, _ = stage_budget_pool(run_stage)
            if other_pool != pool_name:
                continue
        if run_month and year_month and run_month != year_month:
            continue
        total = round(total + cum_cu, 6)
        entries.append({
            "run_key": run_key,
            "stage": run_stage or "unknown",
            "year_month": run_month or year_month,
            "cumulative_cu": round(cum_cu, 6),
        })
    return total, entries


def check_monthly_cu_budget(
    runs_root: Path,
    *,
    stage: str,
    stage_cu_cap: float,
    year_month: str,
    current_run_key: str,
    current_run_prior_cu: float = 0.0,
) -> dict[str, Any]:
    """Fail-closed check before `colab new` enforcing SPEC §5.4 / §9 monthly (250) & December (400) total CU cap.

    Ensures `other_runs_used_cu + max(stage_cu_cap, current_run_prior_cu) <= total_pool_cap`.
    Also refuses if `current_run_prior_cu >= stage_cu_cap` (stage already exhausted).
    """
    pool_name, total_cap = stage_budget_pool(stage)
    other_used, breakdown = compute_pool_cu_usage(
        runs_root,
        stage=stage,
        year_month=year_month,
        exclude_run_key=current_run_key,
    )
    prior = round(max(0.0, float(current_run_prior_cu)), 6)
    cap = float(stage_cu_cap)
    projected_total = round(other_used + max(cap, prior), 6)
    summary = {
        "pool": pool_name,
        "year_month": year_month,
        "total_cap_cu": total_cap,
        "other_runs_used_cu": other_used,
        "current_run_prior_cu": prior,
        "stage_cu_cap": cap,
        "projected_total_cu": projected_total,
        "remaining_after_stage_cu": round(total_cap - projected_total, 6),
        "other_runs": breakdown,
    }
    if prior >= cap:
        raise MonthlyCuBudgetExceededError(
            f"stage_cu_cap_already_exhausted:run_key={current_run_key}:prior={prior}:cap={cap}"
        )
    if projected_total > total_cap + 1e-6:
        raise MonthlyCuBudgetExceededError(
            f"monthly_cu_budget_exceeded:pool={pool_name}:month={year_month}"
            f":other_used={other_used}:stage_cap={cap}:projected={projected_total}:total_cap={total_cap}"
        )
    return summary


def compute_wall_cu(wall_seconds: float, *, rate_cu_per_hour: float = L4_CU_PER_HOUR) -> float:
    """Estimate L4 CU burned from wall-clock seconds (`wall_s / 3600 * 2.73`)."""
    secs = max(0.0, float(wall_seconds))
    if not math.isfinite(secs):
        raise ValueError(f"invalid_wall_seconds:{wall_seconds!r}")
    return round((secs / 3600.0) * float(rate_cu_per_hour), 6)


@dataclass(frozen=True)
class CuCheckResult:
    """Dual-accounted CU check snapshot (max of wall-clock estimate and `colab usage` delta)."""

    wall_s: float
    wall_cu: float
    usage_delta_cu: float | None
    session_effective_cu: float
    cumulative_prior_cu: float
    total_effective_cu: float
    stage_cu_cap: float
    exceeded: bool
    limiting_source: str  # "wall_clock" | "colab_usage" | "tied"

    def to_dict(self) -> dict[str, Any]:
        return {
            "wall_s": round(self.wall_s, 3),
            "wall_cu": self.wall_cu,
            "usage_delta_cu": self.usage_delta_cu,
            "session_effective_cu": self.session_effective_cu,
            "cumulative_prior_cu": self.cumulative_prior_cu,
            "total_effective_cu": self.total_effective_cu,
            "stage_cu_cap": self.stage_cu_cap,
            "exceeded": self.exceeded,
            "limiting_source": self.limiting_source,
        }


class DualCuMeter:
    """Dual CU accounting: tracks `wall_s / 3600 * 2.73` AND `colab usage` delta, enforcing max."""

    def __init__(
        self,
        *,
        stage_cu_cap: float,
        usage_start: ColabUsageSnapshot | None = None,
        cumulative_prior_cu: float = 0.0,
        rate_cu_per_hour: float = L4_CU_PER_HOUR,
    ) -> None:
        cap = float(stage_cu_cap)
        if not math.isfinite(cap) or cap <= 0.0:
            raise ValueError(f"invalid_stage_cu_cap:{stage_cu_cap!r}")
        prior = float(cumulative_prior_cu)
        if not math.isfinite(prior) or prior < 0.0:
            raise ValueError(f"invalid_cumulative_prior_cu:{cumulative_prior_cu!r}")
        self.stage_cu_cap = cap
        self.usage_start = usage_start
        self.cumulative_prior_cu = prior
        self.rate_cu_per_hour = float(rate_cu_per_hour)
        self.latest_usage: ColabUsageSnapshot | None = usage_start
        self.last_check: CuCheckResult | None = None

    def evaluate(
        self,
        *,
        wall_s: float,
        current_usage: ColabUsageSnapshot | None = None,
    ) -> CuCheckResult:
        if current_usage is not None:
            self.latest_usage = current_usage
        wall_cu = compute_wall_cu(wall_s, rate_cu_per_hour=self.rate_cu_per_hour)
        usage_delta: float | None = None
        if self.usage_start is not None and self.latest_usage is not None:
            usage_delta = self.latest_usage.delta_from(self.usage_start)

        if usage_delta is None:
            session_eff = wall_cu
            source = "wall_clock"
        elif usage_delta > wall_cu:
            session_eff = usage_delta
            source = "colab_usage"
        elif wall_cu > usage_delta:
            session_eff = wall_cu
            source = "wall_clock"
        else:
            session_eff = wall_cu
            source = "tied"

        total_eff = round(self.cumulative_prior_cu + session_eff, 6)
        res = CuCheckResult(
            wall_s=max(0.0, float(wall_s)),
            wall_cu=wall_cu,
            usage_delta_cu=usage_delta,
            session_effective_cu=round(session_eff, 6),
            cumulative_prior_cu=round(self.cumulative_prior_cu, 6),
            total_effective_cu=total_eff,
            stage_cu_cap=self.stage_cu_cap,
            exceeded=total_eff >= self.stage_cu_cap,
            limiting_source=source,
        )
        self.last_check = res
        return res


def _validate_hex40(value: str, field: str) -> str:
    clean = str(value or "").strip().lower()
    if not _HEX40_RE.fullmatch(clean):
        raise ValueError(f"invalid_{field}:expected_40_hex")
    return clean


def _validate_hex64(value: str, field: str) -> str:
    clean = str(value or "").strip().lower().removeprefix("sha256:")
    if not _HEX64_RE.fullmatch(clean):
        raise ValueError(f"invalid_{field}:expected_64_hex")
    return clean


@dataclass(frozen=True)
class ImmutableRunRecord:
    """Immutable `run.json` pinning lock, code_tar, shim, image_id, and caps for a run."""

    run_key: str
    cohort_id: str
    run_mode: str  # "oof" | "full_fit"
    stage: str
    producer_source_sha: str
    request_sha256: str
    lock_sha256: str
    code_tar_sha256: str
    shim_sha256: str
    image_id: str
    stage_cu_cap: float
    max_vm_wall_s: int = MAX_VM_WALL_S
    idle_alert_seconds: int = IDLE_ALERT_SECONDS
    created_at: str = ""
    schema_version: str = RUN_RECORD_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not str(self.run_key or "").strip():
            raise ValueError("invalid_run_key")
        if not str(self.cohort_id or "").strip():
            raise ValueError("invalid_cohort_id")
        if self.run_mode not in ("oof", "full_fit"):
            raise ValueError(f"invalid_run_mode:{self.run_mode!r}")
        if not str(self.stage or "").strip():
            raise ValueError("invalid_stage")
        _validate_hex40(self.producer_source_sha, "producer_source_sha")
        _validate_hex64(self.request_sha256, "request_sha256")
        _validate_hex64(self.lock_sha256, "lock_sha256")
        _validate_hex64(self.code_tar_sha256, "code_tar_sha256")
        _validate_hex64(self.shim_sha256, "shim_sha256")
        if not str(self.image_id or "").strip():
            raise ValueError("invalid_image_id")
        if not math.isfinite(float(self.stage_cu_cap)) or float(self.stage_cu_cap) <= 0.0:
            raise ValueError(f"invalid_stage_cu_cap:{self.stage_cu_cap!r}")
        if int(self.max_vm_wall_s) <= 0 or int(self.max_vm_wall_s) > MAX_VM_WALL_S:
            raise ValueError(f"invalid_max_vm_wall_s:{self.max_vm_wall_s!r}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "run_key": self.run_key,
            "cohort_id": self.cohort_id,
            "run_mode": self.run_mode,
            "stage": self.stage,
            "producer_source_sha": self.producer_source_sha.lower(),
            "request_sha256": self.request_sha256.lower(),
            "lock_sha256": self.lock_sha256.lower(),
            "code_tar_sha256": self.code_tar_sha256.lower(),
            "shim_sha256": self.shim_sha256.lower(),
            "image_id": self.image_id,
            "stage_cu_cap": float(self.stage_cu_cap),
            "max_vm_wall_s": int(self.max_vm_wall_s),
            "idle_alert_seconds": int(self.idle_alert_seconds),
            "created_at": self.created_at or datetime.now(timezone.utc).isoformat(),
            "frozen_versions": {
                "lock_sha256": self.lock_sha256.lower(),
                "code_tar_sha256": self.code_tar_sha256.lower(),
                "shim_sha256": self.shim_sha256.lower(),
            },
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ImmutableRunRecord:
        if not isinstance(data, Mapping):
            raise RunRecordCorruptError("run_json_not_an_object")
        try:
            return cls(
                schema_version=str(data.get("schema_version") or RUN_RECORD_SCHEMA_VERSION),
                run_key=str(data["run_key"]),
                cohort_id=str(data["cohort_id"]),
                run_mode=str(data["run_mode"]),
                stage=str(data["stage"]),
                producer_source_sha=str(data["producer_source_sha"]),
                request_sha256=str(data["request_sha256"]),
                lock_sha256=str(data["lock_sha256"]),
                code_tar_sha256=str(data["code_tar_sha256"]),
                shim_sha256=str(data["shim_sha256"]),
                image_id=str(data["image_id"]),
                stage_cu_cap=float(data["stage_cu_cap"]),
                max_vm_wall_s=int(data.get("max_vm_wall_s", MAX_VM_WALL_S)),
                idle_alert_seconds=int(data.get("idle_alert_seconds", IDLE_ALERT_SECONDS)),
                created_at=str(data.get("created_at") or ""),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise RunRecordCorruptError(f"run_json_invalid:{exc}") from exc


def write_or_verify_run_json(
    run_dir: Path,
    candidate: ImmutableRunRecord,
) -> tuple[ImmutableRunRecord, bool]:
    """Write immutable `run.json` once, or verify frozen versions match on resume.

    Returns `(persisted_record, created)`.
    If `run.json` already exists and ANY of the frozen version pins (`lock_sha256`,
    `code_tar_sha256`, `shim_sha256`, `image_id`, `producer_source_sha`, `request_sha256`,
    `cohort_id`, `run_mode`) differ, raises `FrozenVersionDriftError` fail-closed.
    """
    run_dir = Path(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    run_json_path = run_dir / "run.json"

    if run_json_path.exists():
        try:
            raw = json.loads(run_json_path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise RunRecordCorruptError(f"run_json_unreadable:{exc}") from exc
        existing = ImmutableRunRecord.from_dict(raw)
        drifted: list[str] = []
        for field_name in (
            "lock_sha256",
            "code_tar_sha256",
            "shim_sha256",
            "image_id",
            "producer_source_sha",
            "request_sha256",
            "cohort_id",
            "run_mode",
        ):
            if getattr(existing, field_name) != getattr(candidate, field_name):
                drifted.append(
                    f"{field_name}:frozen={getattr(existing, field_name)}!=current={getattr(candidate, field_name)}"
                )
        if drifted:
            raise FrozenVersionDriftError(
                _redact_secrets(f"run_version_freeze_drift:{';'.join(drifted)}")
            )
        return existing, False

    payload = candidate.to_dict()
    serialized = json.dumps(payload, sort_keys=True, indent=2) + "\n"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    try:
        fd = os.open(str(run_json_path), flags, 0o644)
    except FileExistsError:
        return write_or_verify_run_json(run_dir, candidate)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(serialized)
            fh.flush()
            os.fsync(fh.fileno())
    except Exception:
        run_json_path.unlink(missing_ok=True)
        raise
    return ImmutableRunRecord.from_dict(payload), True


def append_ledger_event(
    run_dir: Path,
    event_type: str,
    payload: Mapping[str, Any],
    *,
    extra_secrets: tuple[str, ...] = (),
) -> None:
    """Append a redacted JSONL audit entry to `<run_dir>/cu_ledger.jsonl`."""
    run_dir = Path(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    record = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "event": str(event_type),
        **redact_structure(dict(payload), extra_secrets=extra_secrets),
    }
    ledger_path = run_dir / "cu_ledger.jsonl"
    with ledger_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, sort_keys=True) + "\n")
        fh.flush()
