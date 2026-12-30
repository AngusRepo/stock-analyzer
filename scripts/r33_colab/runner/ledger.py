"""CU dual-accounting ledger, stage caps, and immutable per-run version pin (`run.json`).

Provenance:
- CU accounting model (`wall_s / 3600 * 2.73` paired with `colab usage` delta, taking max)
  and conservative budget guardrails are ported from:
    `/Volumes/FireCuda/CloudCode/colab-mining/repo/research/seq_ablation/driver.py`
  and calibrated to SPEC §1.1, §4, §5.4 (Wei D8 / Card #1040: 400 CU Dec validation, 1200 CU monthly).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import errno
import fcntl
import json
import math
import os
from pathlib import Path
import re
from typing import Any, Mapping, Sequence

from .transport import (
    ColabUsageSnapshot,
    DEFAULT_GPU_TYPE,
    VALID_GPU_TYPES,
    _redact_secrets,
    redact_structure,
    validate_gpu_type,
)

# Per-GPU CU burn rate table (Card #996 / SPEC §2):
# - L4: Empirically calibrated (#590 g5_4_stage1.log: 23.54 CU / 8.625 h = 2.73 CU/h).
# - A100: Conservative rate 11.77 CU/h from Card #933 `MACHINE_RATE_TABLE["a100"]`
#   (`colab-mining/repo/orchestrator/colab_vm_lifecycle.py:3209`, also used in
#   `colab-mining/work/gpu_eval_budget_ledger.json`). Note: 2026-12-27 runs in
#   `colab-mining/work/r33_ten_year_942/a100_oof/cu_ledger.json` had CPU high-mem + A100
#   concurrent (`active_assignments=2`, reported usage rate 9.85 CU/h, combined balance
#   delta ~10.24 CU/h) with no standalone single-A100 balance delta yet; per SPEC §2 we use
#   the higher conservative estimate (11.77 CU/h) rather than underestimating with 9.85 CU/h.
L4_CU_PER_HOUR = 2.73
A100_CU_PER_HOUR = 11.77
GPU_CU_PER_HOUR_TABLE: Mapping[str, float] = {
    "L4": L4_CU_PER_HOUR,
    "A100": A100_CU_PER_HOUR,
}
CONSERVATIVE_FALLBACK_CU_PER_HOUR = max(GPU_CU_PER_HOUR_TABLE.values())


def resolve_gpu_cu_per_hour(gpu_type: Any, *, allow_conservative_fallback: bool = False) -> float:
    """Resolve CU/hour burn rate from `GPU_CU_PER_HOUR_TABLE` (fail-closed by default)."""
    if isinstance(gpu_type, str) and gpu_type in GPU_CU_PER_HOUR_TABLE:
        return float(GPU_CU_PER_HOUR_TABLE[gpu_type])
    if allow_conservative_fallback:
        return float(CONSERVATIVE_FALLBACK_CU_PER_HOUR)
    validate_gpu_type(gpu_type, field_name="gpu_type")
    return float(GPU_CU_PER_HOUR_TABLE[str(gpu_type)])


# Three-layer time & idle guardrails (SPEC §4 & C3 & Card #996 §1.5 & Card #1040 / #1049 / #1054).
MAX_VM_WALL_S = 30 * 3600  # 108,000 s hard self-kill inside VM detached wrapper
IDLE_ALERT_SECONDS = 45 * 60  # 2,700 s without task progress triggers idle alert
POLL_INTERVAL_SECONDS = 5 * 60  # 300 s Mac poll + GCS heartbeat interval
GPU_WAIT_POLL_INTERVAL_MIN_S = 40 * 60  # 2,400 s (40 min) randomized inter-boot floor (Card #1040/#1049/#1054)
GPU_WAIT_POLL_INTERVAL_MAX_S = 50 * 60  # 3,000 s (50 min) randomized inter-boot ceiling (Card #1040/#1049/#1054)
GPU_WAIT_POLL_INTERVAL_S = GPU_WAIT_POLL_INTERVAL_MIN_S  # 2,400 s (40 min) floor
GPU_WAIT_MAX_ATTEMPTS = 10  # Max 10 boot attempts per run before `gpu_unavailable` (Card #1040/#1049/#1054)
GPU_WAIT_MAX_SECONDS = GPU_WAIT_MAX_ATTEMPTS * GPU_WAIT_POLL_INTERVAL_MAX_S  # 30,000 s (8.33h)
# Backwards-compatible aliases (kept for existing imports/tests).
L4_WAIT_POLL_INTERVAL_S = GPU_WAIT_POLL_INTERVAL_S
L4_WAIT_MAX_SECONDS = GPU_WAIT_MAX_SECONDS

# Hardware-agnostic capacity-wait statuses with legacy read compatibility (Card #996 §1.4).
STAGE_WAITING_GPU_CAPACITY = "waiting_gpu_capacity"
LEGACY_STAGE_WAITING_L4_CAPACITY = "waiting_l4_capacity"
WAITING_GPU_CAPACITY_STAGES: frozenset[str] = frozenset({
    STAGE_WAITING_GPU_CAPACITY,
    LEGACY_STAGE_WAITING_L4_CAPACITY,
})
STATUS_GPU_UNAVAILABLE = "gpu_unavailable"
LEGACY_STATUS_L4_UNAVAILABLE_6H = "l4_unavailable_6h"
GPU_UNAVAILABLE_STATUSES: frozenset[str] = frozenset({
    STATUS_GPU_UNAVAILABLE,
    LEGACY_STATUS_L4_UNAVAILABLE_6H,
})


def is_waiting_gpu_capacity_stage(stage: Any) -> bool:
    return isinstance(stage, str) and stage.strip() in WAITING_GPU_CAPACITY_STAGES


def is_gpu_unavailable_status(status: Any) -> bool:
    return isinstance(status, str) and status.strip() in GPU_UNAVAILABLE_STATUSES


def normalize_gpu_wait_status(status: Any) -> str:
    """Normalize legacy `waiting_l4_capacity` / `l4_unavailable_6h` to hardware-agnostic names."""
    token = str(status or "").strip()
    if token == LEGACY_STAGE_WAITING_L4_CAPACITY:
        return STAGE_WAITING_GPU_CAPACITY
    if token == LEGACY_STATUS_L4_UNAVAILABLE_6H:
        return STATUS_GPU_UNAVAILABLE
    return token

# Single-source Public API single-session CU caps (Card #1040):
# - L4 default stays 15 CU (unchanged).
# - A100 default & hard cap raised 150 -> 360 CU (covers 30h * 11.77 = 353.1 CU).
DEFAULT_PUBLIC_API_SESSION_CU_CAP = 15.0
HARD_PUBLIC_API_SESSION_CU_CAP = 360.0
DEFAULT_PUBLIC_API_SESSION_CU_CAP_BY_GPU: Mapping[str, float] = {
    "L4": DEFAULT_PUBLIC_API_SESSION_CU_CAP,
    "A100": HARD_PUBLIC_API_SESSION_CU_CAP,
}

# Stage CU caps from SPEC §5.4 (Wei D8) + Card #1040 monthly production cap update.
TAIPEI_TZ = timezone(timedelta(hours=8))
DECEMBER_VALIDATION_MONTH = "2026-12"
DECEMBER_TOTAL_CU_CAP = 400.0
MONTHLY_TOTAL_CU_CAP = 1200.0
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
    # December validation stages (total 400 CU: 8 + 15 + 100 + 150 + 30 + 97 = 400 — unchanged)
    "env_probe": 8.0,
    "smoke": 15.0,
    "shadow_a": 100.0,
    "shadow_b": 150.0,
    "gc2_gc4": 30.0,
    "rerun_reserve": 97.0,
    # Monthly production stages (Card #1040: OOF 600 / full-fit 200 / monthly total 1200)
    "monthly_staging_probe": 15.0,
    "monthly_oof": 600.0,
    "monthly_full_fit": 200.0,
    "monthly_reserve": 35.0,
}

RUN_RECORD_SCHEMA_VERSION = "r33-colab-run-v1"
RUNNER_LOCK_FILENAME = ".r33_colab_runner.lock"
_HEX40_RE = re.compile(r"^[0-9a-f]{40}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


class FrozenVersionDriftError(ValueError):
    """Raised fail-closed when resume detects drift in frozen lock/code_tar/shim/image versions."""


class RunRecordCorruptError(ValueError):
    """Raised when an existing immutable `run.json` cannot be parsed or fails schema validation."""


class MonthlyCuBudgetExceededError(ValueError):
    """Raised fail-closed before `colab new` when total monthly/December CU budget would be exceeded."""


class SiblingRunsRootError(ValueError):
    """Raised fail-closed before `colab new` when a `--sibling-runs-root` fails validation or cannot be read."""


_YM_RE = re.compile(r"^\d{4}-\d{2}$")


def to_taipei_year_month(value: datetime | str | None) -> str:
    """Convert a datetime or ISO-8601 timestamp to Asia/Taipei (`UTC+8`) `YYYY-MM` (F2)."""
    if value is None:
        return ""
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return dt.astimezone(TAIPEI_TZ).strftime("%Y-%m")
    text = str(value).strip()
    if not text:
        return ""
    if _YM_RE.fullmatch(text):
        return text
    iso = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        dt = datetime.fromisoformat(iso)
    except ValueError:
        return text[:7] if len(text) >= 7 and _YM_RE.fullmatch(text[:7]) else ""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(TAIPEI_TZ).strftime("%Y-%m")


def resolve_monthly_total_cu_cap(year_month: str) -> float:
    """Return calendar-month total CU cap across ALL stages (Wei D8 / SPEC §9 / Card #1040).

    `2026-12` (December validation month) shares a 400 CU cap across all stages;
    all other calendar months share a 1200 CU cap across all stages.
    """
    ym = to_taipei_year_month(year_month)
    if ym == DECEMBER_VALIDATION_MONTH:
        return DECEMBER_TOTAL_CU_CAP
    return MONTHLY_TOTAL_CU_CAP


def stage_budget_pool(stage: str) -> tuple[str, float]:
    """Validate stage and return its SPEC §5.4 classification `(pool_name, default_cap_cu)`."""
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


def _parse_finite_non_negative_float(raw: Any, *, field: str, path: Path) -> float:
    if isinstance(raw, bool):
        raise SiblingRunsRootError(f"sibling_session_state_invalid_{field}:{path}:bool_not_allowed")
    try:
        val = float(raw)
    except (TypeError, ValueError) as exc:
        raise SiblingRunsRootError(f"sibling_session_state_invalid_{field}:{path}:{exc}") from exc
    if not math.isfinite(val) or val < 0.0:
        raise SiblingRunsRootError(f"sibling_session_state_invalid_{field}:{path}:{val!r}")
    return val


@dataclass(frozen=True)
class SiblingRunsRootScanResult:
    """Validated CU accounting aggregated across all `--sibling-runs-root` directories."""

    resolved_roots: tuple[Path, ...]
    month_used_cu: float
    month_entries: tuple[dict[str, Any], ...]
    same_stage_cu: float
    same_stage_entries: tuple[dict[str, Any], ...]
    breakdown: tuple[dict[str, Any], ...] = ()


def _is_prepare_only_sibling_dir(child: Path) -> bool:
    """Return True iff `child` ONLY ran `prepare` with ZERO boot/session/runtime evidence.

    Fail-closed contract (Card #1042 SA Ruling #2):
    - Reject if ANY boot/session/runtime artifact exists (`session_state.json`, `run.json`,
      `cu_ledger.jsonl`, `vm_sha256_manifest.json`, `outbox/`, `poller_sessions/`,
      `monthly_direct_state.json`, or `*watchdog*` / `*boot_attempt*` files).
    - Require positive `prepare` evidence (`prepare_status.json`, `target_lock.json`,
      `prepared_stage_items_manifest.json`, `monthly_direct_saved/`, or `stage/`).
    """
    forbidden_names = (
        "session_state.json",
        "run.json",
        "cu_ledger.jsonl",
        "vm_sha256_manifest.json",
        "outbox",
        "poller_sessions",
        "monthly_direct_state.json",
    )
    for name in forbidden_names:
        p = child / name
        if p.exists() or p.is_symlink():
            return False
    try:
        for entry in child.iterdir():
            lower = entry.name.lower()
            if "watchdog" in lower or "boot_attempt" in lower:
                return False
    except OSError:
        return False

    return (
        (child / "prepare_status.json").is_file()
        or (child / "target_lock.json").is_file()
        or (child / "prepared_stage_items_manifest.json").is_file()
        or (child / "monthly_direct_saved").is_dir()
        or (child / "stage").is_dir()
    )


def _probe_sibling_lock_unlocked(sib_resolved: Path) -> None:
    """Non-blocking probe ensuring no active runner holds `<sib_resolved>/.r33_colab_runner.lock`."""
    lock_path = sib_resolved / RUNNER_LOCK_FILENAME
    if not lock_path.exists() and not lock_path.is_symlink():
        return
    if not lock_path.is_file():
        raise SiblingRunsRootError(
            f"sibling_lock_unreadable:{lock_path}:wait_for_sibling_run_to_finish_or_reconcile_first"
        )
    try:
        fd = os.open(str(lock_path), os.O_RDONLY)
    except OSError as exc:
        raise SiblingRunsRootError(
            f"sibling_lock_unreadable:{lock_path}:{exc}:wait_for_sibling_run_to_finish_or_reconcile_first"
        ) from exc
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES) or isinstance(
                exc, BlockingIOError
            ):
                raise SiblingRunsRootError(
                    f"sibling_lock_held:lock_path={lock_path}"
                    ":wait_for_sibling_run_to_finish_or_reconcile_first"
                ) from exc
            raise SiblingRunsRootError(f"sibling_lock_probe_failed:{lock_path}:{exc}") from exc
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
    finally:
        os.close(fd)


def validate_and_scan_sibling_runs_roots(
    runs_root: Path,
    sibling_runs_roots: Sequence[Path | str] = (),
    *,
    year_month: str,
    stage: str = "",
    current_run_key: str = "",
    check_sibling_locks: bool = True,
) -> SiblingRunsRootScanResult:
    """Fail-closed validation and CU aggregation across `--sibling-runs-root` directories (Card #915).

    Enforces SPEC Appendix §3 & CR r1 F1/F2 before `colab new`:
    - Each sibling directory must exist, be a readable directory, and NOT resolve to `runs_root`
      (including symlinks / `os.path.samefile`) or duplicate another sibling directory.
    - Must not point directly to a single `<run_key>` directory (top-level `session_state.json`/`run.json`).
    - When `check_sibling_locks=True`, no sibling `.r33_colab_runner.lock` may be held by another process.
    - Every non-hidden child directory under a sibling root must have a readable, valid JSON object
      `session_state.json` (and valid `run.json` if present), with at least one valid `session_state.json`
      under each sibling root.
    - F1: Any non-empty `active_session` or `pending_session` under a sibling root fails closed
      (`sibling_session_open`) until the sibling is reconciled/reconnected to settle its CU ledger.
    - F2: `cumulative_cu` must be present and non-null in every sibling `session_state.json`;
      `run_key` must be present as a non-empty string and match across directory name, `session_state.json`,
      and `run.json` (when present).
    - `exclude_run_key` is NEVER applied to siblings: all sibling runs in `year_month` count toward the
      monthly total cap, and sibling runs matching `(stage, current_run_key)` count toward the combined
      stage cap.
    """
    if not sibling_runs_roots:
        return SiblingRunsRootScanResult(
            resolved_roots=(),
            month_used_cu=0.0,
            month_entries=(),
            same_stage_cu=0.0,
            same_stage_entries=(),
            breakdown=(),
        )
    if isinstance(sibling_runs_roots, (str, bytes, os.PathLike)):
        raise SiblingRunsRootError("sibling_runs_roots_must_be_sequence")

    target_ym = to_taipei_year_month(year_month)
    target_stage = str(stage or "").strip()
    target_run_key = str(current_run_key or "").strip()
    self_root = Path(runs_root)
    self_exists = self_root.exists()
    self_resolved = self_root.resolve(strict=False)

    resolved_roots: list[Path] = []
    seen_roots: list[Path] = []
    month_total = 0.0
    month_entries: list[dict[str, Any]] = []
    same_stage_total = 0.0
    same_stage_entries: list[dict[str, Any]] = []
    breakdown: list[dict[str, Any]] = []

    for raw_sib in sibling_runs_roots:
        sib_str = str(raw_sib or "").strip()
        if not sib_str:
            raise SiblingRunsRootError("sibling_runs_root_empty")
        sib_path = Path(sib_str)
        if not sib_path.exists() or not sib_path.is_dir():
            raise SiblingRunsRootError(f"sibling_runs_root_missing:{sib_path}")
        try:
            sib_resolved = sib_path.resolve(strict=True)
        except OSError as exc:
            raise SiblingRunsRootError(f"sibling_runs_root_unresolvable:{sib_path}:{exc}") from exc

        is_same_as_self = sib_resolved == self_resolved
        if not is_same_as_self and self_exists:
            try:
                is_same_as_self = os.path.samefile(self_root, sib_path)
            except OSError:
                is_same_as_self = False
        if is_same_as_self:
            raise SiblingRunsRootError(f"sibling_runs_root_same_as_self:{sib_path}")

        for prev in seen_roots:
            is_dup = sib_resolved == prev
            if not is_dup:
                try:
                    is_dup = os.path.samefile(prev, sib_resolved)
                except OSError:
                    is_dup = False
            if is_dup:
                raise SiblingRunsRootError(f"sibling_runs_root_duplicate:{sib_path}")
        seen_roots.append(sib_resolved)
        resolved_roots.append(sib_resolved)

        # Reject accidentally passing `<runs_root>/<run_key>` instead of `<runs_root>`.
        if (sib_resolved / "session_state.json").exists() or (sib_resolved / "run.json").exists():
            raise SiblingRunsRootError(f"sibling_runs_root_is_run_dir_not_root:{sib_path}")

        if check_sibling_locks:
            _probe_sibling_lock_unlocked(sib_resolved)

        try:
            children = sorted(sib_resolved.iterdir())
        except OSError as exc:
            raise SiblingRunsRootError(f"sibling_runs_root_unreadable:{sib_path}:{exc}") from exc

        non_hidden_dir_count = 0
        for child in children:
            if child.name.startswith("."):
                continue
            if child.is_symlink() and not child.exists():
                raise SiblingRunsRootError(f"sibling_entry_broken_symlink:{child}")
            if not child.is_dir():
                continue
            non_hidden_dir_count += 1

            state_file = child / "session_state.json"
            if not state_file.is_file():
                if _is_prepare_only_sibling_dir(child):
                    breakdown.append({
                        "runs_root": str(sib_resolved),
                        "run_key": child.name,
                        "status": "prepare_only",
                        "cu_used": 0.0,
                    })
                    continue
                if (child / "run.json").exists():
                    raise SiblingRunsRootError(
                        f"sibling_session_state_missing:{state_file}"
                        ":run_json_present_without_session_state"
                        ":inspect_and_archive_or_remove_aborted_preboot_dir_if_no_vm_was_created"
                        " (偵測到已有 run.json 但缺 session_state.json；請先確認 colab sessions 沒有殘留 VM，"
                        "再封存或移除此未開機資料夾後重試)"
                    )
                evidence_hits: list[str] = []
                for ev_name in (
                    "monthly_direct_state.json",
                    "poller_sessions",
                    "cu_ledger.jsonl",
                    "vm_sha256_manifest.json",
                    "outbox",
                ):
                    p_ev = child / ev_name
                    if p_ev.exists() or p_ev.is_symlink():
                        evidence_hits.append(ev_name)
                if any(n in evidence_hits for n in ("monthly_direct_state.json", "poller_sessions")) and not any(
                    n in evidence_hits for n in ("cu_ledger.jsonl", "vm_sha256_manifest.json", "outbox")
                ):
                    raise SiblingRunsRootError(
                        f"sibling_session_state_missing:{state_file}"
                        f":consumed_grant_or_aborted_start_without_session_state:evidence={','.join(evidence_hits)}"
                        ":confirm_no_colab_vm_running_then_archive_or_remove_aborted_dir_before_retrying"
                        " (前次影子或啟動流程已用授權／進入啟動階段但未開機完成，留下缺少 session_state.json 的資料夾；"
                        "請先確認 colab sessions 沒有殘留 VM，再將此資料夾封存或移除後重試)"
                    )
                if evidence_hits:
                    raise SiblingRunsRootError(
                        f"sibling_session_state_missing:{state_file}"
                        f":boot_or_runtime_artifact_without_session_state:evidence={','.join(evidence_hits)}"
                        ":confirm_no_colab_vm_running_reconcile_cu_then_restore_or_archive_dir"
                        " (偵測到執行／帳本殘留檔案但缺少 session_state.json；請先確認沒有殘留 VM 並核對點數，"
                        "補齊狀態檔或封存該資料夾後重試)"
                    )
                raise SiblingRunsRootError(
                    f"sibling_session_state_missing:{state_file}"
                    ":unknown_sibling_dir_without_session_state"
                    ":confirm_no_vm_and_move_or_remove_unrelated_dir_from_sibling_runs_root"
                    " (影子目錄下存在非 prepare-only 且無 session_state.json 的不明資料夾；"
                    "請確認沒有殘留 VM 後將其移出或封存再重試)"
                )
            try:
                state_raw = state_file.read_text(encoding="utf-8")
                state_doc = json.loads(state_raw)
            except Exception as exc:
                raise SiblingRunsRootError(
                    f"sibling_session_state_unreadable:{state_file}:{type(exc).__name__}:{exc}"
                ) from exc
            if not isinstance(state_doc, Mapping):
                raise SiblingRunsRootError(f"sibling_session_state_not_object:{state_file}")

            # F2: Strict 3-way run_key consistency (dir name == session_state.json == run.json if present).
            dir_run_key = child.name.strip()
            raw_state_run_key = state_doc.get("run_key")
            if not isinstance(raw_state_run_key, str) or not raw_state_run_key.strip():
                raise SiblingRunsRootError(f"sibling_session_state_missing_run_key:{state_file}")
            run_key = raw_state_run_key.strip()
            if run_key != dir_run_key:
                raise SiblingRunsRootError(
                    f"sibling_run_key_mismatch:dir={dir_run_key}:session_state={run_key}:path={state_file}"
                )

            # F1: Any open active_session or pending_session means sibling CU is unsettled -> refuse.
            active_sess = state_doc.get("active_session")
            if bool(active_sess):
                raise SiblingRunsRootError(
                    f"sibling_session_open:active_session_present:run_key={run_key}:path={state_file}"
                    ":run_reconnect_or_reconcile_on_sibling_first_to_settle_cu"
                )
            pending_sess = state_doc.get("pending_session")
            if bool(pending_sess):
                raw_cum = _try_parse_non_negative_float(state_doc.get("cumulative_cu"))
                cum_str = f"{raw_cum:.6g}" if raw_cum is not None else repr(state_doc.get("cumulative_cu"))
                raise SiblingRunsRootError(
                    f"sibling_session_open:pending_session_present:run_key={run_key}"
                    f":cumulative_cu={cum_str}:path={state_file}"
                    ":confirm_no_vm_running_then_clear_pending_session_to_null_and_keep_dir"
                    f" (目前 cumulative_cu={cum_str}；確認沒有 VM 後，把 session_state.json 的"
                    " pending_session 清成 null；目錄留在原地，它的 CU 才會算進去)"
                )

            # Card #921 Item 2 + CR r1 F1:
            # - PR #860+ runs (which persist `vm_verification_status` in `session_state.json`):
            #   `session_state.json` is the single source of truth (`active_session`, `pending_session`,
            #   `unconfirmed_vm`). Never re-block on historical `cu_ledger.jsonl` `session_closed`
            #   after `reconnect()` recovery or operator clearing `unconfirmed_vm` to `null`.
            # - Pre-PR-#860 legacy runs (no `vm_verification_status` key in `session_state.json`):
            #   inspect last `session_closed` in `cu_ledger.jsonl`. Refuse if `session_stopped` is not
            #   True OR if `verification_status` is explicitly present and not `"confirmed"`. Do NOT
            #   refuse when `verification_status` is absent (normal pre-#860 runs) or when
            #   `sessions_verified_empty` is False (approved foreign CPU VM alive at teardown).
            if "vm_verification_status" in state_doc:
                unconf_vm = state_doc.get("unconfirmed_vm")
                if bool(unconf_vm):
                    raise SiblingRunsRootError(
                        f"sibling_session_unsettled:unconfirmed_vm_present:run_key={run_key}:path={state_file}"
                        ":confirm_colab_sessions_then_clear_unconfirmed_vm_to_null_in_session_state_keep_dir"
                        " (確認 `colab sessions` 沒有自己的 VM 後，把 session_state.json 的"
                        " unconfirmed_vm 清成 null；目錄留在原地，它的 CU 才會算進去)"
                    )
            else:
                ledger_file = child / "cu_ledger.jsonl"
                if ledger_file.exists() or ledger_file.is_symlink():
                    if not ledger_file.is_file():
                        raise SiblingRunsRootError(f"sibling_ledger_unreadable:{ledger_file}")
                    try:
                        ledger_lines = ledger_file.read_text(encoding="utf-8").splitlines()
                    except Exception as exc:
                        raise SiblingRunsRootError(
                            f"sibling_ledger_unreadable:{ledger_file}:{type(exc).__name__}:{exc}"
                        ) from exc
                    last_session_closed: Mapping[str, Any] | None = None
                    for line_no, raw_line in enumerate(ledger_lines, start=1):
                        stripped = raw_line.strip()
                        if not stripped:
                            continue
                        try:
                            evt = json.loads(stripped)
                        except Exception as exc:
                            raise SiblingRunsRootError(
                                f"sibling_ledger_unreadable:{ledger_file}:line={line_no}:{type(exc).__name__}:{exc}"
                            ) from exc
                        if not isinstance(evt, Mapping):
                            raise SiblingRunsRootError(
                                f"sibling_ledger_not_object:{ledger_file}:line={line_no}"
                            )
                        if evt.get("event") == "session_closed":
                            last_session_closed = evt
                    if last_session_closed is not None:
                        stopped_ok = last_session_closed.get("session_stopped") is True
                        verification_status = last_session_closed.get("verification_status")
                        verified_ok = (verification_status is None) or (verification_status == "confirmed")
                        if (not stopped_ok) or (not verified_ok):
                            raise SiblingRunsRootError(
                                f"sibling_session_unsettled:last_session_closed_not_confirmed"
                                f":run_key={run_key}:path={ledger_file}"
                                f":session_stopped={last_session_closed.get('session_stopped')!r}"
                                f":verification_status={verification_status!r}"
                                ":confirm_colab_sessions_stopped_then_reconcile_or_mark_vm_verification_status_confirmed_and_unconfirmed_vm_null_keep_dir"
                                " (確認 `colab sessions` 沒有自己的 VM 後，補跑 reconnect 結清，或在"
                                " session_state.json 確認 active_session/pending_session/unconfirmed_vm 皆為 null"
                                " 並加上 vm_verification_status=\"confirmed\"；目錄留在原地)"
                            )

            run_stage = ""
            run_created_at = ""
            run_file = child / "run.json"
            if run_file.exists() or run_file.is_symlink():
                if not run_file.is_file():
                    raise SiblingRunsRootError(f"sibling_run_json_unreadable:{run_file}")
                try:
                    run_doc = json.loads(run_file.read_text(encoding="utf-8"))
                except Exception as exc:
                    raise SiblingRunsRootError(
                        f"sibling_run_json_unreadable:{run_file}:{type(exc).__name__}:{exc}"
                    ) from exc
                if not isinstance(run_doc, Mapping):
                    raise SiblingRunsRootError(f"sibling_run_json_not_object:{run_file}")
                raw_run_json_key = run_doc.get("run_key")
                if not isinstance(raw_run_json_key, str) or not raw_run_json_key.strip():
                    raise SiblingRunsRootError(f"sibling_run_json_missing_run_key:{run_file}")
                run_json_key = raw_run_json_key.strip()
                if run_json_key != dir_run_key:
                    raise SiblingRunsRootError(
                        f"sibling_run_key_mismatch:dir={dir_run_key}:run_json={run_json_key}:path={run_file}"
                    )
                run_stage = str(run_doc.get("stage") or "").strip()
                run_created_at = str(run_doc.get("created_at") or "").strip()
            if not run_stage:
                run_stage = str(state_doc.get("stage") or "").strip()

            raw_monthly = state_doc.get("monthly_cu")
            monthly_sum = 0.0
            month_cu_from_map: float | None = None
            if raw_monthly is not None:
                if not isinstance(raw_monthly, Mapping):
                    raise SiblingRunsRootError(f"sibling_session_state_invalid_monthly_cu:{state_file}")
                for m_key, m_val in raw_monthly.items():
                    parsed_m = _parse_finite_non_negative_float(
                        m_val, field=f"monthly_cu[{m_key!r}]", path=state_file
                    )
                    monthly_sum = round(monthly_sum + parsed_m, 6)
                if raw_monthly:
                    raw_target_m = raw_monthly.get(target_ym)
                    month_cu_from_map = (
                        _parse_finite_non_negative_float(
                            raw_target_m, field=f"monthly_cu[{target_ym!r}]", path=state_file
                        )
                        if raw_target_m is not None
                        else 0.0
                    )

            # F2: `cumulative_cu` must be explicitly present and non-null (never silently default to 0.0).
            if "cumulative_cu" not in state_doc or state_doc["cumulative_cu"] is None:
                raise SiblingRunsRootError(f"sibling_session_state_missing_cumulative_cu:{state_file}")
            cum_cu = _parse_finite_non_negative_float(
                state_doc["cumulative_cu"], field="cumulative_cu", path=state_file
            )
            effective_run_total_cu = round(max(cum_cu, monthly_sum), 6)

            # Same-stage + same-run_key accumulation (if sibling omitted stage on matching run_key,
            # count conservatively so missing stage can never bypass the combined stage cap).
            if target_run_key and run_key == target_run_key:
                stage_matches = (not target_stage) or (not run_stage) or (run_stage == target_stage)
                if stage_matches and effective_run_total_cu > 0.0:
                    same_stage_total = round(same_stage_total + effective_run_total_cu, 6)
                    same_stage_entries.append({
                        "run_key": run_key,
                        "stage": run_stage or "unknown",
                        "cumulative_cu": effective_run_total_cu,
                        "source_root": str(sib_resolved),
                        "is_sibling": True,
                    })

            # Calendar-month accumulation across ALL stages (never excluding current_run_key).
            if month_cu_from_map is not None:
                rounded_map_cu = round(month_cu_from_map, 6)
                breakdown.append({
                    "runs_root": str(sib_resolved),
                    "run_key": run_key,
                    "status": "booted",
                    "cu_used": rounded_map_cu,
                })
                if month_cu_from_map > 0.0:
                    month_total = round(month_total + month_cu_from_map, 6)
                    month_entries.append({
                        "run_key": run_key,
                        "stage": run_stage or "unknown",
                        "year_month": target_ym,
                        "cumulative_cu": rounded_map_cu,
                        "source_root": str(sib_resolved),
                        "is_sibling": True,
                    })
                continue

            if cum_cu <= 0.0:
                breakdown.append({
                    "runs_root": str(sib_resolved),
                    "run_key": run_key,
                    "status": "booted",
                    "cu_used": 0.0,
                })
                continue

            active_sess = state_doc.get("active_session")
            active_started = (
                active_sess.get("started_at_iso") if isinstance(active_sess, Mapping) else None
            )
            run_month = (
                to_taipei_year_month(state_doc.get("last_session_started_at"))
                or to_taipei_year_month(active_started)
                or to_taipei_year_month(state_doc.get("updated_at"))
                or to_taipei_year_month(run_created_at)
            )
            if run_month and target_ym and run_month != target_ym:
                breakdown.append({
                    "runs_root": str(sib_resolved),
                    "run_key": run_key,
                    "status": "booted",
                    "cu_used": 0.0,
                })
                continue
            rounded_cum_cu = round(cum_cu, 6)
            month_total = round(month_total + cum_cu, 6)
            breakdown.append({
                "runs_root": str(sib_resolved),
                "run_key": run_key,
                "status": "booted",
                "cu_used": rounded_cum_cu,
            })
            month_entries.append({
                "run_key": run_key,
                "stage": run_stage or "unknown",
                "year_month": run_month or target_ym,
                "cumulative_cu": rounded_cum_cu,
                "source_root": str(sib_resolved),
                "is_sibling": True,
            })

        if non_hidden_dir_count == 0:
            # Card #1042 SA Ruling #2: Empty sibling runs_root (0 subdirs) is valid at 0.0 CU.
            breakdown.append({
                "runs_root": str(sib_resolved),
                "run_key": None,
                "status": "empty_root",
                "cu_used": 0.0,
            })

    return SiblingRunsRootScanResult(
        resolved_roots=tuple(resolved_roots),
        month_used_cu=month_total,
        month_entries=tuple(month_entries),
        same_stage_cu=same_stage_total,
        same_stage_entries=tuple(same_stage_entries),
        breakdown=tuple(breakdown),
    )


def _try_parse_non_negative_float(raw: Any) -> float | None:
    if isinstance(raw, bool) or raw is None:
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(val) or val < 0.0:
        return None
    return val


def read_sibling_same_stage_cu_by_root_best_effort(
    runs_root: Path,
    sibling_runs_roots: Sequence[Path | str] = (),
    *,
    stage: str = "",
    current_run_key: str = "",
) -> dict[str, float]:
    """Best-effort per-sibling-root read of live same-stage CU for `reconnect()` fallback (Card #921 / CR r1 S4).

    Unlike `validate_and_scan_sibling_runs_roots`, this helper intentionally tolerates open
    siblings (`active_session`/`pending_session`), held `.r33_colab_runner.lock`, unsettled
    state/ledger entries, and missing/corrupt sibling directories so `reconnect()` can
    enforce per-sibling `max(recorded_i, live_i)` without aborting an active VM.
    """
    if not sibling_runs_roots or isinstance(sibling_runs_roots, (str, bytes, os.PathLike)):
        return {}
    target_stage = str(stage or "").strip()
    target_run_key = str(current_run_key or "").strip()
    if not target_run_key:
        return {}

    self_root = Path(runs_root)
    self_exists = self_root.exists()
    self_resolved = self_root.resolve(strict=False)
    seen_roots: list[Path] = []
    by_root: dict[str, float] = {}

    for raw_sib in sibling_runs_roots:
        sib_str = str(raw_sib or "").strip()
        if not sib_str:
            continue
        sib_path = Path(sib_str)
        if not sib_path.exists() or not sib_path.is_dir():
            continue
        try:
            sib_resolved = sib_path.resolve(strict=True)
        except OSError:
            continue

        is_same_as_self = sib_resolved == self_resolved
        if not is_same_as_self and self_exists:
            try:
                is_same_as_self = os.path.samefile(self_root, sib_path)
            except OSError:
                is_same_as_self = False
        if is_same_as_self:
            continue

        is_dup = False
        for prev in seen_roots:
            if sib_resolved == prev:
                is_dup = True
                break
            try:
                if os.path.samefile(prev, sib_resolved):
                    is_dup = True
                    break
            except OSError:
                continue
        if is_dup:
            continue
        seen_roots.append(sib_resolved)

        if (sib_resolved / "session_state.json").exists() or (sib_resolved / "run.json").exists():
            continue

        try:
            children = sorted(sib_resolved.iterdir())
        except OSError:
            continue

        root_total = 0.0
        root_readable = False
        for child in children:
            if child.name.startswith(".") or not child.is_dir():
                continue
            dir_run_key = child.name.strip()
            if dir_run_key != target_run_key:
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
            raw_state_run_key = state_doc.get("run_key")
            if not isinstance(raw_state_run_key, str) or raw_state_run_key.strip() != dir_run_key:
                continue

            run_stage = ""
            run_file = child / "run.json"
            if run_file.is_file():
                try:
                    run_doc = json.loads(run_file.read_text(encoding="utf-8"))
                    if isinstance(run_doc, Mapping):
                        rj_key = run_doc.get("run_key")
                        if isinstance(rj_key, str) and rj_key.strip() == dir_run_key:
                            run_stage = str(run_doc.get("stage") or "").strip()
                except Exception:
                    pass
            if not run_stage:
                run_stage = str(state_doc.get("stage") or "").strip()

            stage_matches = (not target_stage) or (not run_stage) or (run_stage == target_stage)
            if not stage_matches:
                continue

            candidates: list[float] = []
            cum_cu = _try_parse_non_negative_float(state_doc.get("cumulative_cu"))
            if cum_cu is not None:
                candidates.append(cum_cu)

            raw_monthly = state_doc.get("monthly_cu")
            if isinstance(raw_monthly, Mapping):
                monthly_sum = 0.0
                valid_monthly = True
                for m_val in raw_monthly.values():
                    parsed_m = _try_parse_non_negative_float(m_val)
                    if parsed_m is None:
                        valid_monthly = False
                        break
                    monthly_sum = round(monthly_sum + parsed_m, 6)
                if valid_monthly and raw_monthly:
                    candidates.append(monthly_sum)

            active_sess = state_doc.get("active_session")
            if isinstance(active_sess, Mapping):
                prior_c = _try_parse_non_negative_float(active_sess.get("prior_cumulative_cu"))
                last_eff = _try_parse_non_negative_float(active_sess.get("last_session_effective_cu"))
                if prior_c is not None and last_eff is not None:
                    candidates.append(round(prior_c + last_eff, 6))

            if candidates:
                root_readable = True
                effective_cu = round(max(candidates), 6)
                if effective_cu > 0.0:
                    root_total = round(root_total + effective_cu, 6)

        if root_readable:
            by_root[str(sib_resolved)] = round(root_total, 6)

    return by_root


def read_sibling_same_stage_cu_best_effort(
    runs_root: Path,
    sibling_runs_roots: Sequence[Path | str] = (),
    *,
    stage: str = "",
    current_run_key: str = "",
) -> float:
    """Best-effort aggregate read of live sibling same-stage CU (delegates to per-root reader)."""
    by_root = read_sibling_same_stage_cu_by_root_best_effort(
        runs_root,
        sibling_runs_roots,
        stage=stage,
        current_run_key=current_run_key,
    )
    return round(sum(by_root.values()), 6)


def merge_sibling_prior_cu(
    recorded_total: float,
    recorded_by_root: Mapping[str, Any] | None,
    live_by_root: Mapping[str, Any] | None,
) -> tuple[float, dict[str, float]]:
    """Merge recorded and live sibling same-stage CU using per-sibling `max(recorded_i, live_i)` (CR r1 S4).

    When per-sibling recorded breakdown is available, compares each sibling root independently so an
    increase in sibling A is captured even when sibling B becomes unreadable/corrupt. Falls back cleanly
    to aggregate `max(recorded_total, sum(live_by_root))` for legacy state files without per-root breakdown.
    """
    rec_total = round(max(0.0, float(recorded_total or 0.0)), 6)
    rec_map: dict[str, float] = {}
    if isinstance(recorded_by_root, Mapping):
        for k, v in recorded_by_root.items():
            key = str(k or "").strip()
            parsed = _try_parse_non_negative_float(v)
            if key and parsed is not None:
                rec_map[key] = round(parsed, 6)
    live_map: dict[str, float] = {}
    if isinstance(live_by_root, Mapping):
        for k, v in live_by_root.items():
            key = str(k or "").strip()
            parsed = _try_parse_non_negative_float(v)
            if key and parsed is not None:
                live_map[key] = round(parsed, 6)

    if rec_map:
        merged_map: dict[str, float] = {}
        for root_key in sorted(set(rec_map.keys()) | set(live_map.keys())):
            merged_map[root_key] = round(max(rec_map.get(root_key, 0.0), live_map.get(root_key, 0.0)), 6)
        merged_total = round(max(rec_total, sum(merged_map.values())), 6)
        return merged_total, merged_map

    live_total = round(sum(live_map.values()), 6)
    return round(max(rec_total, live_total), 6), dict(live_map)


def compute_monthly_cu_usage(
    runs_root: Path,
    *,
    year_month: str,
    exclude_run_key: str | None = None,
    sibling_runs_roots: Sequence[Path | str] = (),
    check_sibling_locks: bool = True,
) -> tuple[float, list[dict[str, Any]]]:
    """Scan `<runs_root>/*/session_state.json` + `run.json` for CU burned in `year_month` across ALL stages.

    Implements SPEC §9 / Wei D8 / F2 / Card #915:
    - Aggregates ALL stages together by calendar month (Asia/Taipei `UTC+8`), never splitting by stage pool.
    - Prefers per-session-month `monthly_cu[year_month]` when recorded; falls back to `cumulative_cu`
      attributed by session start timestamp (`last_session_started_at` / `active_session.started_at_iso` /
      `updated_at` / `run.json.created_at`) in Taiwan time.
    - When `sibling_runs_roots` is supplied, validates each sibling directory fail-closed and includes
      ALL sibling usage in `year_month` WITHOUT applying `exclude_run_key` to siblings.
    """
    target_ym = to_taipei_year_month(year_month)
    sibling_scan = validate_and_scan_sibling_runs_roots(
        runs_root,
        sibling_runs_roots,
        year_month=target_ym,
        check_sibling_locks=check_sibling_locks,
    )
    root = Path(runs_root)
    total = 0.0
    entries: list[dict[str, Any]] = []
    if root.is_dir():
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

            run_stage = ""
            run_created_at = ""
            run_file = child / "run.json"
            if run_file.is_file():
                try:
                    run_doc = json.loads(run_file.read_text(encoding="utf-8"))
                    if isinstance(run_doc, Mapping):
                        run_stage = str(run_doc.get("stage") or "").strip()
                        run_created_at = str(run_doc.get("created_at") or "").strip()
                except Exception:
                    pass
            if not run_stage:
                run_stage = str(state_doc.get("stage") or "").strip()

            raw_monthly = state_doc.get("monthly_cu")
            if isinstance(raw_monthly, Mapping) and raw_monthly:
                month_cu = float(raw_monthly.get(target_ym) or 0.0)
                if not math.isfinite(month_cu) or month_cu <= 0.0:
                    continue
                total = round(total + month_cu, 6)
                entries.append({
                    "run_key": run_key,
                    "stage": run_stage or "unknown",
                    "year_month": target_ym,
                    "cumulative_cu": round(month_cu, 6),
                })
                continue

            cum_cu = float(state_doc.get("cumulative_cu") or 0.0)
            if not math.isfinite(cum_cu) or cum_cu <= 0.0:
                continue

            active_sess = state_doc.get("active_session")
            active_started = (
                active_sess.get("started_at_iso") if isinstance(active_sess, Mapping) else None
            )
            run_month = (
                to_taipei_year_month(state_doc.get("last_session_started_at"))
                or to_taipei_year_month(active_started)
                or to_taipei_year_month(state_doc.get("updated_at"))
                or to_taipei_year_month(run_created_at)
            )
            if run_month and target_ym and run_month != target_ym:
                continue
            total = round(total + cum_cu, 6)
            entries.append({
                "run_key": run_key,
                "stage": run_stage or "unknown",
                "year_month": run_month or target_ym,
                "cumulative_cu": round(cum_cu, 6),
            })

    if sibling_scan.month_entries or sibling_scan.month_used_cu > 0.0:
        total = round(total + sibling_scan.month_used_cu, 6)
        entries.extend(sibling_scan.month_entries)
    return total, entries


def compute_pool_cu_usage(
    runs_root: Path,
    *,
    stage: str,
    year_month: str,
    exclude_run_key: str | None = None,
    sibling_runs_roots: Sequence[Path | str] = (),
) -> tuple[float, list[dict[str, Any]]]:
    """Backwards-compatible wrapper delegating to calendar-month `compute_monthly_cu_usage` (F2)."""
    stage_budget_pool(stage)
    return compute_monthly_cu_usage(
        runs_root,
        year_month=year_month,
        exclude_run_key=exclude_run_key,
        sibling_runs_roots=sibling_runs_roots,
    )


def check_monthly_cu_budget(
    runs_root: Path,
    *,
    stage: str,
    stage_cu_cap: float,
    year_month: str,
    current_run_key: str,
    current_run_prior_cu: float = 0.0,
    current_run_month_cu: float | None = None,
    sibling_runs_roots: Sequence[Path | str] = (),
    check_sibling_locks: bool = True,
) -> dict[str, Any]:
    """Fail-closed check before `colab new` enforcing SPEC §5.4 / §9 / F2 / Card #915 CU caps.

    - Aggregates ALL stages together in the same calendar month (Asia/Taipei `UTC+8`),
      including all `--sibling-runs-root` directories (`exclude_run_key` applies ONLY to self).
    - Cap is 400 CU for `2026-12`, and 1200 CU for all other calendar months.
    - Combines `current_run_prior_cu + sibling_same_stage_cu` against `stage_cu_cap` so two runs
      sharing `(stage, run_key)` across separate `runs_root`s share the single stage cap (e.g. 150 CU).
    - Refuses if `combined_stage_prior >= stage_cu_cap` (stage already exhausted) OR if
      `other_runs_used_cu + current_run_projected_month_cu > total_month_cap`.
    """
    stage_budget_pool(stage)
    target_ym = to_taipei_year_month(year_month)
    total_cap = resolve_monthly_total_cu_cap(target_ym)
    budget_scope = "december_2026" if target_ym == DECEMBER_VALIDATION_MONTH else "monthly_calendar"

    sibling_scan = validate_and_scan_sibling_runs_roots(
        runs_root,
        sibling_runs_roots,
        year_month=target_ym,
        stage=stage,
        current_run_key=current_run_key,
        check_sibling_locks=check_sibling_locks,
    )
    self_other_used, self_breakdown = compute_monthly_cu_usage(
        runs_root,
        year_month=target_ym,
        exclude_run_key=current_run_key,
    )
    other_used = round(self_other_used + sibling_scan.month_used_cu, 6)
    breakdown = list(self_breakdown) + list(sibling_scan.month_entries)

    prior = round(max(0.0, float(current_run_prior_cu)), 6)
    sibling_same_stage_cu = round(max(0.0, float(sibling_scan.same_stage_cu)), 6)
    combined_stage_prior = round(prior + sibling_same_stage_cu, 6)
    cap = float(stage_cu_cap)
    effective_cap = min(cap, total_cap) if target_ym == DECEMBER_VALIDATION_MONTH else cap
    remaining_stage_headroom = round(max(0.0, effective_cap - combined_stage_prior), 6)

    if current_run_month_cu is None:
        current_run_projected = round(prior + remaining_stage_headroom, 6)
    else:
        month_prior = round(max(0.0, float(current_run_month_cu)), 6)
        current_run_projected = round(month_prior + remaining_stage_headroom, 6)
    projected_total = round(other_used + current_run_projected, 6)
    sibling_same_stage_by_root: dict[str, float] = {
        str(p): 0.0 for p in sibling_scan.resolved_roots
    }
    for entry in sibling_scan.same_stage_entries:
        src_root = str(entry.get("source_root") or "").strip()
        if src_root:
            sibling_same_stage_by_root[src_root] = round(
                sibling_same_stage_by_root.get(src_root, 0.0)
                + float(entry.get("cumulative_cu") or 0.0),
                6,
            )

    summary = {
        "pool": budget_scope,
        "year_month": target_ym,
        "total_cap_cu": total_cap,
        "other_runs_used_cu": other_used,
        "current_run_prior_cu": prior,
        "current_run_month_cu": prior if current_run_month_cu is None else round(max(0.0, float(current_run_month_cu)), 6),
        "stage_cu_cap": cap,
        "effective_stage_cu_cap": effective_cap,
        "sibling_runs_roots": [str(p) for p in sibling_scan.resolved_roots],
        "sibling_month_used_cu": sibling_scan.month_used_cu,
        "sibling_same_stage_cu": sibling_same_stage_cu,
        "sibling_same_stage_by_root": sibling_same_stage_by_root,
        "combined_stage_prior_cu": combined_stage_prior,
        "remaining_stage_headroom_cu": remaining_stage_headroom,
        "projected_total_cu": projected_total,
        "remaining_after_stage_cu": round(total_cap - projected_total, 6),
        "other_runs": breakdown,
    }
    if combined_stage_prior >= effective_cap:
        raise MonthlyCuBudgetExceededError(
            f"stage_cu_cap_already_exhausted:run_key={current_run_key}"
            f":prior={prior}:sibling_prior={sibling_same_stage_cu}"
            f":combined={combined_stage_prior}:cap={effective_cap}"
        )
    if projected_total > total_cap + 1e-6:
        raise MonthlyCuBudgetExceededError(
            f"monthly_cu_budget_exceeded:scope={budget_scope}:month={target_ym}"
            f":other_used={other_used}:sibling_month_used={sibling_scan.month_used_cu}"
            f":stage_cap={cap}:projected={projected_total}:total_cap={total_cap}"
        )
    return summary


def compute_wall_cu(
    wall_seconds: float,
    *,
    rate_cu_per_hour: float | None = None,
    gpu_type: str | None = None,
) -> float:
    """Estimate GPU CU burned from wall-clock seconds using per-GPU rate table (Card #996 §2)."""
    secs = max(0.0, float(wall_seconds))
    if not math.isfinite(secs):
        raise ValueError(f"invalid_wall_seconds:{wall_seconds!r}")
    if rate_cu_per_hour is not None:
        rate = float(rate_cu_per_hour)
        if not math.isfinite(rate) or rate <= 0.0:
            raise ValueError(f"invalid_rate_cu_per_hour:{rate_cu_per_hour!r}")
    elif gpu_type is not None:
        rate = resolve_gpu_cu_per_hour(gpu_type)
    else:
        rate = L4_CU_PER_HOUR
    return round((secs / 3600.0) * rate, 6)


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
    limiting_source: str  # "wall_clock" | "colab_usage" | "tied" | "wall_clock_foreign_vm_active"
    sibling_prior_cu: float = 0.0
    combined_effective_cu: float | None = None
    session_cu_cap: float | None = None
    gpu_type: str | None = None
    rate_cu_per_hour: float | None = None

    def __post_init__(self) -> None:
        if self.combined_effective_cu is None:
            object.__setattr__(
                self,
                "combined_effective_cu",
                round(float(self.total_effective_cu) + float(self.sibling_prior_cu), 6),
            )

    def to_dict(self) -> dict[str, Any]:
        combined = (
            self.combined_effective_cu
            if self.combined_effective_cu is not None
            else round(float(self.total_effective_cu) + float(self.sibling_prior_cu), 6)
        )
        out: dict[str, Any] = {
            "wall_s": round(self.wall_s, 3),
            "wall_cu": self.wall_cu,
            "usage_delta_cu": self.usage_delta_cu,
            "session_effective_cu": self.session_effective_cu,
            "cumulative_prior_cu": self.cumulative_prior_cu,
            "sibling_prior_cu": round(float(self.sibling_prior_cu), 6),
            "total_effective_cu": self.total_effective_cu,
            "combined_effective_cu": combined,
            "stage_cu_cap": self.stage_cu_cap,
            "exceeded": self.exceeded,
            "limiting_source": self.limiting_source,
        }
        if self.session_cu_cap is not None:
            out["session_cu_cap"] = float(self.session_cu_cap)
        if self.gpu_type is not None:
            out["gpu_type"] = self.gpu_type
        if self.rate_cu_per_hour is not None:
            out["rate_cu_per_hour"] = float(self.rate_cu_per_hour)
        return out


class DualCuMeter:
    """Dual CU accounting: tracks `wall_s / 3600 * GPU_RATE` AND `colab usage` delta, enforcing max.

    When `foreign_sessions_present=True` (Card #804 F1b), account-wide `colab usage` delta
    includes concurrent foreign research VM burn (~2x); in that mode `session_effective_cu`
    uses our own GPU `wall_cu` (`limiting_source="wall_clock_foreign_vm_active"`) while still
    recording raw `usage_delta_cu` for observability/audit.

    When `sibling_prior_cu > 0` (Card #915), mid-run `exceeded` enforces the combined total
    (`cumulative_prior_cu + sibling_prior_cu + session_effective_cu >= stage_cu_cap`) while
    keeping `total_effective_cu` equal to THIS run's own cumulative CU so `session_state.json`
    never double-counts sibling usage.
    """

    def __init__(
        self,
        *,
        stage_cu_cap: float,
        usage_start: ColabUsageSnapshot | None = None,
        cumulative_prior_cu: float = 0.0,
        sibling_prior_cu: float = 0.0,
        rate_cu_per_hour: float | None = None,
        gpu_type: str | None = None,
        foreign_sessions_present: bool = False,
        session_cu_cap: float | None = None,
    ) -> None:
        cap = float(stage_cu_cap)
        if not math.isfinite(cap) or cap <= 0.0:
            raise ValueError(f"invalid_stage_cu_cap:{stage_cu_cap!r}")
        prior = float(cumulative_prior_cu)
        if not math.isfinite(prior) or prior < 0.0:
            raise ValueError(f"invalid_cumulative_prior_cu:{cumulative_prior_cu!r}")
        sib_prior = float(sibling_prior_cu)
        if not math.isfinite(sib_prior) or sib_prior < 0.0:
            raise ValueError(f"invalid_sibling_prior_cu:{sibling_prior_cu!r}")
        sess_cap: float | None = None
        if session_cu_cap is not None:
            sess_cap = float(session_cu_cap)
            if not math.isfinite(sess_cap) or sess_cap <= 0.0:
                raise ValueError(f"invalid_session_cu_cap:{session_cu_cap!r}")
        validated_gpu: str | None = None
        if gpu_type is not None:
            validated_gpu = validate_gpu_type(gpu_type, field_name="gpu_type")
        if rate_cu_per_hour is not None:
            eff_rate = float(rate_cu_per_hour)
            if not math.isfinite(eff_rate) or eff_rate <= 0.0:
                raise ValueError(f"invalid_rate_cu_per_hour:{rate_cu_per_hour!r}")
        elif validated_gpu is not None:
            eff_rate = resolve_gpu_cu_per_hour(validated_gpu)
        else:
            eff_rate = L4_CU_PER_HOUR
        self.stage_cu_cap = cap
        self.session_cu_cap = sess_cap
        self.usage_start = usage_start
        self.cumulative_prior_cu = prior
        self.sibling_prior_cu = sib_prior
        self.gpu_type = validated_gpu
        self.rate_cu_per_hour = eff_rate
        self.foreign_sessions_present = bool(foreign_sessions_present)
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

        if self.foreign_sessions_present:
            session_eff = wall_cu
            source = "wall_clock_foreign_vm_active"
        elif usage_delta is None:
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
        combined_eff = round(self.cumulative_prior_cu + self.sibling_prior_cu + session_eff, 6)
        session_cap_hit = (
            self.session_cu_cap is not None and round(session_eff, 6) >= self.session_cu_cap
        )
        res = CuCheckResult(
            wall_s=max(0.0, float(wall_s)),
            wall_cu=wall_cu,
            usage_delta_cu=usage_delta,
            session_effective_cu=round(session_eff, 6),
            cumulative_prior_cu=round(self.cumulative_prior_cu, 6),
            total_effective_cu=total_eff,
            stage_cu_cap=self.stage_cu_cap,
            exceeded=(combined_eff >= self.stage_cu_cap) or session_cap_hit,
            limiting_source=source,
            sibling_prior_cu=round(self.sibling_prior_cu, 6),
            combined_effective_cu=combined_eff,
            session_cu_cap=self.session_cu_cap,
            gpu_type=self.gpu_type,
            rate_cu_per_hour=self.rate_cu_per_hour,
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
    """Immutable `run.json` pinning lock, code_tar, shim, env, shim_tar, image_id, and caps for a run."""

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
    gpu_type: str = DEFAULT_GPU_TYPE
    env_tree_sha256: str | None = None
    shim_tar_sha256: str | None = None
    max_vm_wall_s: int = MAX_VM_WALL_S
    idle_alert_seconds: int = IDLE_ALERT_SECONDS
    created_at: str = ""
    schema_version: str = RUN_RECORD_SCHEMA_VERSION
    stage_bucket_receipt: Mapping[str, Any] | None = None
    allowed_outbox_prefixes_sha256: str | None = None

    def __post_init__(self) -> None:
        if not str(self.run_key or "").strip():
            raise ValueError("invalid_run_key")
        if not str(self.cohort_id or "").strip():
            raise ValueError("invalid_cohort_id")
        if self.run_mode not in ("oof", "full_fit"):
            raise ValueError(f"invalid_run_mode:{self.run_mode!r}")
        if not str(self.stage or "").strip():
            raise ValueError("invalid_stage")
        validate_gpu_type(self.gpu_type, field_name="gpu_type")
        _validate_hex40(self.producer_source_sha, "producer_source_sha")
        _validate_hex64(self.request_sha256, "request_sha256")
        _validate_hex64(self.lock_sha256, "lock_sha256")
        _validate_hex64(self.code_tar_sha256, "code_tar_sha256")
        _validate_hex64(self.shim_sha256, "shim_sha256")
        if self.env_tree_sha256 is not None:
            _validate_hex64(self.env_tree_sha256, "env_tree_sha256")
        if self.shim_tar_sha256 is not None:
            _validate_hex64(self.shim_tar_sha256, "shim_tar_sha256")
        if self.allowed_outbox_prefixes_sha256 is not None:
            _validate_hex64(self.allowed_outbox_prefixes_sha256, "allowed_outbox_prefixes_sha256")
        if not str(self.image_id or "").strip():
            raise ValueError("invalid_image_id")
        if not math.isfinite(float(self.stage_cu_cap)) or float(self.stage_cu_cap) <= 0.0:
            raise ValueError(f"invalid_stage_cu_cap:{self.stage_cu_cap!r}")
        if int(self.max_vm_wall_s) <= 0 or int(self.max_vm_wall_s) > MAX_VM_WALL_S:
            raise ValueError(f"invalid_max_vm_wall_s:{self.max_vm_wall_s!r}")

    def to_dict(self) -> dict[str, Any]:
        frozen_versions: dict[str, Any] = {
            "lock_sha256": self.lock_sha256.lower(),
            "code_tar_sha256": self.code_tar_sha256.lower(),
            "shim_sha256": self.shim_sha256.lower(),
            "gpu_type": self.gpu_type,
        }
        payload: dict[str, Any] = {
            "schema_version": self.schema_version,
            "run_key": self.run_key,
            "cohort_id": self.cohort_id,
            "run_mode": self.run_mode,
            "stage": self.stage,
            "gpu_type": self.gpu_type,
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
        }
        if self.env_tree_sha256 is not None:
            env_sha = self.env_tree_sha256.lower().removeprefix("sha256:")
            payload["env_tree_sha256"] = env_sha
            frozen_versions["env_tree_sha256"] = env_sha
        if self.shim_tar_sha256 is not None:
            tar_sha = self.shim_tar_sha256.lower().removeprefix("sha256:")
            payload["shim_tar_sha256"] = tar_sha
            frozen_versions["shim_tar_sha256"] = tar_sha
        if self.stage_bucket_receipt is not None:
            payload["stage_bucket_receipt"] = dict(self.stage_bucket_receipt)
        if self.allowed_outbox_prefixes_sha256 is not None:
            allowlist_sha = self.allowed_outbox_prefixes_sha256.lower().removeprefix("sha256:")
            payload["allowed_outbox_prefixes_sha256"] = allowlist_sha
            frozen_versions["allowed_outbox_prefixes_sha256"] = allowlist_sha
        payload["frozen_versions"] = frozen_versions
        return payload

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ImmutableRunRecord:
        if not isinstance(data, Mapping):
            raise RunRecordCorruptError("run_json_not_an_object")
        try:
            if "gpu_type" not in data:
                raise ValueError("missing_required_field:gpu_type")
            raw_gpu_type = data["gpu_type"]
            validate_gpu_type(raw_gpu_type, field_name="gpu_type")
            raw_env_sha = data.get("env_tree_sha256")
            raw_shim_tar_sha = data.get("shim_tar_sha256")
            raw_stage_receipt = data.get("stage_bucket_receipt")
            raw_allowlist_sha = data.get("allowed_outbox_prefixes_sha256")
            return cls(
                schema_version=str(data.get("schema_version") or RUN_RECORD_SCHEMA_VERSION),
                run_key=str(data["run_key"]),
                cohort_id=str(data["cohort_id"]),
                run_mode=str(data["run_mode"]),
                stage=str(data["stage"]),
                gpu_type=raw_gpu_type,
                producer_source_sha=str(data["producer_source_sha"]),
                request_sha256=str(data["request_sha256"]),
                lock_sha256=str(data["lock_sha256"]),
                code_tar_sha256=str(data["code_tar_sha256"]),
                shim_sha256=str(data["shim_sha256"]),
                env_tree_sha256=str(raw_env_sha) if raw_env_sha is not None else None,
                shim_tar_sha256=str(raw_shim_tar_sha) if raw_shim_tar_sha is not None else None,
                image_id=str(data["image_id"]),
                stage_cu_cap=float(data["stage_cu_cap"]),
                max_vm_wall_s=int(data.get("max_vm_wall_s", MAX_VM_WALL_S)),
                idle_alert_seconds=int(data.get("idle_alert_seconds", IDLE_ALERT_SECONDS)),
                created_at=str(data.get("created_at") or ""),
                stage_bucket_receipt=(
                    dict(raw_stage_receipt) if isinstance(raw_stage_receipt, Mapping) else None
                ),
                allowed_outbox_prefixes_sha256=(
                    str(raw_allowlist_sha) if raw_allowlist_sha is not None else None
                ),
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
    `code_tar_sha256`, `shim_sha256`, `env_tree_sha256`, `shim_tar_sha256`, `image_id`,
    `producer_source_sha`, `request_sha256`, `cohort_id`, `run_mode`, `gpu_type`) differ,
    raises `FrozenVersionDriftError` fail-closed.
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
            "env_tree_sha256",
            "shim_tar_sha256",
            "image_id",
            "producer_source_sha",
            "request_sha256",
            "cohort_id",
            "run_mode",
            "gpu_type",
        ):
            if getattr(existing, field_name) != getattr(candidate, field_name):
                drifted.append(
                    f"{field_name}:frozen={getattr(existing, field_name)}!=current={getattr(candidate, field_name)}"
                )
        if (
            existing.allowed_outbox_prefixes_sha256 is not None
            and existing.allowed_outbox_prefixes_sha256 != candidate.allowed_outbox_prefixes_sha256
        ):
            drifted.append(
                f"allowed_outbox_prefixes_sha256:frozen={existing.allowed_outbox_prefixes_sha256}"
                f"!=current={candidate.allowed_outbox_prefixes_sha256}"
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


UNCLOSED_GAP_MANUAL_RECONCILE_THRESHOLD_CU = 5.0
UNCLOSED_GAP_STALE_ZERO_DROP_MIN_WALL_S = 600.0  # 10 minutes (Card #1040 CR r2 SA Ruling #3)


def apply_unclosed_gap_balance_cap(
    uncapped_gap_cu: float,
    *,
    last_balance_cu: float | None,
    current_balance_cu: float | None,
    wall_s: float | None = None,
    previously_recorded_cu: float = 0.0,
    diff_alert_threshold_cu: float = UNCLOSED_GAP_MANUAL_RECONCILE_THRESHOLD_CU,
    stale_zero_drop_min_wall_s: float = UNCLOSED_GAP_STALE_ZERO_DROP_MIN_WALL_S,
) -> dict[str, Any]:
    """Card #860 / Card #1040 CR r3 SA Rulings #4 & #5: Cap fresh unclosed-session gap CU while enforcing strict monotonic CU.

    Applies ONLY to unclosed-session crash/reconnect reconciliation (`_reconcile_unclosed_session_cu`);
    live runtime `DualCuMeter` max-of-two accounting is untouched.

    Rules (SA Rulings #4 & #5):
    - **Monotonic CU (SA Ruling #4)**: Previously recorded CU (`previously_recorded_cu`) can NEVER be
      decreased under ANY circumstance — regardless of whether `wall_s <= 600s` or `wall_s > 600s`.
    - When `last_balance_cu` and `current_balance_cu` are both finite and `current_balance_cu <= last_balance_cu`:
      - `balance_drop_cu = round(max(0.0, last_balance_cu - current_balance_cu), 6)`
      - **Stale zero balance drop after > 10 min (`wall_s > 600s` & `balance_drop_cu == 0.0`)**:
        Treat Colab's balance API as not yet updated: record `max(uncapped_gap_cu, previously_recorded_cu)`,
        set `balance_stale_zero_drop=True`, `pending_reconciliation=True`, and emit a manual
        reconciliation notice explicitly stating `「可能多算，請人工對帳」` (SA Ruling #5).
      - **Otherwise**:
        - Compute fresh gap `raw_gap_cu = min(uncapped_gap_cu, balance_drop_cu)` (capped when
          `balance_drop_cu < uncapped_gap_cu`).
        - Apply strict monotonic floor: `final_gap_cu = max(raw_gap_cu, previously_recorded_cu)`.
        - If `previously_recorded_cu > raw_gap_cu` (monotonic floor preserved a higher prior CU):
          never decrease it; when `previously_recorded_cu > balance_drop_cu` and either
          `abs(previously_recorded_cu - balance_drop_cu) > diff_alert_threshold_cu` or
          `wall_s > stale_zero_drop_min_wall_s`, set `pending_reconciliation=True` and emit a notice
          stating `「可能多算，請人工對帳」` (SA Ruling #5).
        - Otherwise when `abs(uncapped_gap_cu - balance_drop_cu) > diff_alert_threshold_cu` (> 5.0 CU),
          set `pending_reconciliation=True` and emit a non-blocking `「請人工對帳」` notice.
    - When balance increased (`current_balance_cu > last_balance_cu`, e.g. top-up) or is unreadable:
      - `balance_drop_cu = None`, `capped_by_balance_drop = False`, `balance_stale_zero_drop = False`,
        record `max(uncapped_gap_cu, previously_recorded_cu)`.
    """
    uncapped = round(max(0.0, float(uncapped_gap_cu)), 6)
    prev_recorded = round(max(0.0, float(previously_recorded_cu or 0.0)), 6)
    balance_drop_cu: float | None = None
    capped_by_balance_drop = False
    balance_stale_zero_drop = False
    pending_reconciliation = False
    final_gap_cu = round(max(uncapped, prev_recorded), 6)
    reconciliation_diff_cu: float | None = None
    reconciliation_notice: str | None = None

    if last_balance_cu is not None and current_balance_cu is not None:
        lb = float(last_balance_cu)
        cb = float(current_balance_cu)
        if math.isfinite(lb) and math.isfinite(cb) and cb <= lb + 1e-6:
            balance_drop_cu = round(max(0.0, lb - cb), 6)
            eff_wall_s = float(wall_s) if wall_s is not None and math.isfinite(float(wall_s)) else None
            if (
                eff_wall_s is not None
                and eff_wall_s > float(stale_zero_drop_min_wall_s)
                and balance_drop_cu <= 1e-9
            ):
                balance_stale_zero_drop = True
                capped_by_balance_drop = False
                pending_reconciliation = True
                final_gap_cu = round(max(uncapped, prev_recorded), 6)
                reconciliation_diff_cu = round(abs(final_gap_cu - balance_drop_cu), 6)
                reconciliation_notice = (
                    f"[CU Reconciliation] 可能多算，請人工對帳（待對帳）：前次未結帳已跑 {eff_wall_s:.1f}s"
                    f"（> {float(stale_zero_drop_min_wall_s):.0f}s），但帳面餘額完全未變（balance_drop_cu=0.0000 CU），"
                    f"視為餘額尚未更新；依時數×費率／已記下限記 {final_gap_cu:.4f} CU"
                    f"（uncapped_gap_cu={uncapped:.4f} CU），不擋本次開機"
                )
            else:
                raw_gap_cu = uncapped
                if balance_drop_cu < uncapped:
                    raw_gap_cu = balance_drop_cu
                    capped_by_balance_drop = True
                if prev_recorded > raw_gap_cu + 1e-9:
                    # SA Ruling #4: NEVER decrease previously recorded CU (neither <10m nor >=10m)!
                    final_gap_cu = prev_recorded
                    capped_by_balance_drop = False
                    abs_diff = round(abs(prev_recorded - balance_drop_cu), 6)
                    reconciliation_diff_cu = abs_diff
                    if (
                        prev_recorded > balance_drop_cu + 1e-9
                        and (
                            abs_diff > float(diff_alert_threshold_cu) + 1e-9
                            or (eff_wall_s is not None and eff_wall_s > float(stale_zero_drop_min_wall_s))
                        )
                    ):
                        pending_reconciliation = True
                        reconciliation_notice = (
                            f"[CU Reconciliation] 可能多算，請人工對帳：先前已記 {prev_recorded:.4f} CU，"
                            f"帳面餘額差 balance_drop_cu={balance_drop_cu:.4f} CU"
                            f"（差額 {abs_diff:.4f} CU；點數只加不減，維持 {final_gap_cu:.4f} CU，不擋本次開機）"
                        )
                else:
                    final_gap_cu = raw_gap_cu
                    abs_diff = round(abs(uncapped - balance_drop_cu), 6)
                    reconciliation_diff_cu = abs_diff
                    if abs_diff > float(diff_alert_threshold_cu) + 1e-9:
                        pending_reconciliation = True
                        reconciliation_notice = (
                            f"[CU Reconciliation] 請人工對帳：前次未結帳估算 uncapped_gap_cu={uncapped:.4f} CU，"
                            f"帳面餘額差 balance_drop_cu={balance_drop_cu:.4f} CU"
                            f"（差額 {abs_diff:.4f} CU > {float(diff_alert_threshold_cu):.1f} CU；"
                            f"已採 {final_gap_cu:.4f} CU，不擋本次開機）"
                        )

    return {
        "gap_cu": final_gap_cu,
        "uncapped_gap_cu": uncapped,
        "balance_drop_cu": balance_drop_cu,
        "capped_by_balance_drop": capped_by_balance_drop,
        "balance_stale_zero_drop": balance_stale_zero_drop,
        "pending_reconciliation": pending_reconciliation,
        "reconciliation_diff_cu": reconciliation_diff_cu,
        "reconciliation_notice": reconciliation_notice,
    }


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
