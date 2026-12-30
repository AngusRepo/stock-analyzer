"""Preflight verification (0 CU, 0 boots) for monthly_direct.

Implements SPEC.md + REVIEW.md:
- Request scanning & SHA-256 verification (reusing poller.py canonical SHA & run_key).
- A1: Cross-env full-fit guard trial via real ml-controller evaluate_cross_env_full_fit_guard.
- B1: Dedicated-user isolation explicitly disabled.
- B2: Read-only boot ledger permission check (never chmods) + explicit path required.
- B3: Mandatory secrets_config_path (outside repo, 0600, owner, non-symlink, parent dir).
- B5: Explicit boot_backend=public_api, gpu_type=A100, public_api_max_runtime_s=108000.
- D1: Monthly 1,200 CU cap with shadow runs_root in sibling_runs_roots,
  stage_cu_cap_override = min(600, 1200 - jan_used - 200), fail closed if < est * 1.15.
- D2: A100 burn-rate check + boot ledger block check + remaining daily boots < 3 warning.
- Runtime checks: disk free space, monthly mutex, ADC, Colab auth, Python verification pkgs.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
from typing import Any, Callable, Mapping, Sequence

from scripts.r33_colab.poller.auth_store import derive_run_key, validate_sha256_hex
from scripts.r33_colab.poller.c3_adapter import DetachedC3RunnerAdapter, is_runner_lock_held
from scripts.r33_colab.poller.keychain import validate_shared_boot_ledger_permissions
from scripts.r33_colab.poller.poller import (
    ExternalRequest,
    FULL_FIT_ESTIMATED_CU_RANGE,
    FULL_FIT_ESTIMATED_WALL_HOURS,
    OOF_ESTIMATED_CU_RANGE,
    OOF_ESTIMATED_WALL_HOURS,
    compute_request_sha256,
)
from scripts.r33_colab.runner.boot_ledger import (
    DEFAULT_DAILY_BOOT_CAP,
    DEFAULT_GOOGLE_DAY_BOOT_CAP,
    DEFAULT_ROLLING_4H_BOOT_CAP,
    classify_accelerator_class,
    read_boot_ledger_snapshot,
)
from scripts.r33_colab.runner.ledger import (
    MONTHLY_TOTAL_CU_CAP,
    SiblingRunsRootError,
    _parse_finite_non_negative_float,
    _probe_sibling_lock_unlocked,
    check_monthly_cu_budget,
    compute_monthly_cu_usage,
    resolve_gpu_cu_per_hour,
    to_taipei_year_month,
    validate_and_scan_sibling_runs_roots,
)
from scripts.r33_colab.runner.runner import (
    build_producer_code_tar,
    compute_shim_tree_sha256,
    load_lock_receipt_image_id,
)
from scripts.r33_colab.verify_publish.common import ensure_controller_on_sys_path

from .config import (
    AuthMode,
    FULL_FIT_STAGE_MAX_CAP_CU,
    LOW_REMAINING_BOOTS_WARN_THRESHOLD,
    MonthlyDirectConfig,
    MonthlyDirectError,
    OOF_STAGE_MAX_CAP_CU,
    OOF_STAGE_RESERVE_FOR_FULL_FIT_CU,
    REQUIRED_BOOT_BACKEND,
    REQUIRED_GPU_TYPE,
    REQUIRED_PUBLIC_API_MAX_RUNTIME_S,
    RequestKind,
    TargetKind,
    redact_monthly_structure,
    redact_monthly_text,
    resolve_equivalence_table,
    validate_consumed_grants_dir,
    validate_secrets_config_file,
    validate_target_and_cohort,
)
from .state import has_prior_run, read_target_lock, run_dir_for

_FF_RECEIPT_RE = re.compile(r"^(.+)/full_fit/(\d{4}-\d{2}-\d{2})\.json$")
_QUOTA_PROJECT_RE = re.compile(r"^[a-z][a-z0-9-]{3,61}[a-z0-9]$")
REQUIRED_VERIFY_PACKAGES: tuple[str, ...] = ("polars", "numpy")


@dataclass(frozen=True)
class LoadedRequest:
    """Verified GCS request plus parsed models × windows summary."""

    request: ExternalRequest
    dispatch_doc: dict[str, Any] | None
    models: tuple[str, ...]
    family_models: tuple[str, ...]
    challenger_models: tuple[str, ...]
    window_ids: tuple[int, ...]
    request_storage_created_at: str | None = None


@dataclass(frozen=True)
class MonthlyCuPlan:
    """D1 monthly CU accounting & stage_cu_cap_override computation."""

    year_month: str
    monthly_total_cu_cap: float
    other_runs_used_cu: float
    current_run_prior_cu: float
    jan_used_cu: float
    sibling_runs_roots: tuple[str, ...]
    stage_cu_cap_override: float
    estimated_stage_cu: float
    min_required_cu_with_margin: float
    gpu_cu_per_hour: float
    max_runtime_cu_needed: float
    session_cu_cap: float
    ok: bool
    errors: tuple[str, ...] = ()
    sibling_breakdown: tuple[dict[str, Any], ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "year_month": self.year_month,
            "monthly_total_cu_cap": self.monthly_total_cu_cap,
            "other_runs_used_cu": self.other_runs_used_cu,
            "current_run_prior_cu": self.current_run_prior_cu,
            "jan_used_cu": self.jan_used_cu,
            "sibling_runs_roots": list(self.sibling_runs_roots),
            "sibling_breakdown": list(self.sibling_breakdown),
            "stage_cu_cap_override": self.stage_cu_cap_override,
            "estimated_stage_cu": self.estimated_stage_cu,
            "min_required_cu_with_margin": self.min_required_cu_with_margin,
            "gpu_cu_per_hour": self.gpu_cu_per_hour,
            "max_runtime_cu_needed": self.max_runtime_cu_needed,
            "session_cu_cap": self.session_cu_cap,
            "ok": self.ok,
            "errors": list(self.errors),
        }


@dataclass(frozen=True)
class PreflightReport:
    """Structured redacted result of `monthly_direct preflight` (0 CU, 0 boots)."""

    ok: bool
    cohort_id: str
    kind: RequestKind
    target: TargetKind
    shadow_prefix: str | None
    request_path: str
    request_sha256: str
    run_key: str
    models: tuple[str, ...]
    family_models: tuple[str, ...]
    challenger_models: tuple[str, ...]
    window_ids: tuple[int, ...]
    effective_config: dict[str, Any]
    cu_plan: MonthlyCuPlan
    boot_ledger_status: dict[str, Any]
    cross_env_guard: dict[str, Any]
    runtime_checks: dict[str, Any]
    preboot_checks: dict[str, Any] = field(default_factory=dict)
    errors: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "cohort_id": self.cohort_id,
            "kind": self.kind,
            "target": self.target,
            "shadow_prefix": self.shadow_prefix,
            "request_path": self.request_path,
            "request_sha256": self.request_sha256,
            "run_key": self.run_key,
            "models": list(self.models),
            "family_models": list(self.family_models),
            "challenger_models": list(self.challenger_models),
            "window_ids": list(self.window_ids),
            "model_window_count": len(self.models) * max(1, len(self.window_ids)),
            "effective_config": self.effective_config,
            "cu_plan": self.cu_plan.to_dict(),
            "boot_ledger_status": self.boot_ledger_status,
            "cross_env_guard": self.cross_env_guard,
            "runtime_checks": self.runtime_checks,
            "preboot_checks": self.preboot_checks,
            "errors": list(self.errors),
            "warnings": list(self.warnings),
        }


def _extract_gcs_object_created_at(gcs_store: Any, gcs_path: str) -> str | None:
    """Best-effort read of storage object creation timestamp (必修 5 fallback)."""
    getter = getattr(gcs_store, "get_object_created_at", None)
    if callable(getter):
        try:
            val = getter(gcs_path)
            if isinstance(val, datetime) and val.tzinfo is not None:
                return val.astimezone(timezone.utc).isoformat()
            if isinstance(val, str) and val.strip():
                return val.strip()
        except Exception:
            pass
    bucket = getattr(gcs_store, "_bucket", None) or getattr(gcs_store, "bucket", None)
    if bucket is not None:
        try:
            get_blob = getattr(bucket, "get_blob", None)
            blob = get_blob(gcs_path) if callable(get_blob) else bucket.blob(gcs_path)
            if blob is not None:
                tc = getattr(blob, "time_created", None)
                if isinstance(tc, datetime) and tc.tzinfo is not None:
                    return tc.astimezone(timezone.utc).isoformat()
                if isinstance(tc, str) and tc.strip():
                    return tc.strip()
        except Exception:
            pass
    return None


def _is_prepare_only_subdir(child: Path) -> bool:
    """Return True iff `child` ONLY ran `prepare` (zero boot/session/runtime evidence)."""
    if (child / "session_state.json").exists():
        return False
    if (child / "run.json").exists() or (child / "cu_ledger.jsonl").exists():
        return False
    if (child / "vm_sha256_manifest.json").exists() or (child / "outbox").exists():
        return False
    if has_prior_run(child):
        return False
    has_prepare_evidence = (
        (child / "prepare_status.json").is_file()
        or (child / "target_lock.json").is_file()
        or (child / "prepared_stage_items_manifest.json").is_file()
        or (child / "monthly_direct_saved").is_dir()
        or (child / "stage").is_dir()
    )
    return has_prepare_evidence


def _scan_single_booted_sibling_child(
    child: Path,
    *,
    target_ym: str,
) -> float:
    """Validate a single sibling child that has `session_state.json` and return its month CU."""
    state_file = child / "session_state.json"
    try:
        state_doc = json.loads(state_file.read_text(encoding="utf-8"))
    except Exception as exc:
        raise SiblingRunsRootError(
            f"sibling_session_state_unreadable:{state_file}:{type(exc).__name__}:{exc}"
        ) from exc
    if not isinstance(state_doc, Mapping):
        raise SiblingRunsRootError(f"sibling_session_state_not_object:{state_file}")

    dir_run_key = child.name.strip()
    raw_rk = state_doc.get("run_key")
    if not isinstance(raw_rk, str) or not raw_rk.strip():
        raise SiblingRunsRootError(f"sibling_session_state_missing_run_key:{state_file}")
    if raw_rk.strip() != dir_run_key:
        raise SiblingRunsRootError(
            f"sibling_run_key_mismatch:dir={dir_run_key}:session_state={raw_rk.strip()}:path={state_file}"
        )
    if bool(state_doc.get("active_session")):
        raise SiblingRunsRootError(f"sibling_session_open:active_session_present:run_key={dir_run_key}")
    if bool(state_doc.get("pending_session")):
        raise SiblingRunsRootError(f"sibling_session_open:pending_session_present:run_key={dir_run_key}")
    if "vm_verification_status" in state_doc and bool(state_doc.get("unconfirmed_vm")):
        raise SiblingRunsRootError(f"sibling_session_unsettled:unconfirmed_vm_present:run_key={dir_run_key}")

    run_file = child / "run.json"
    run_created_at = ""
    if run_file.exists() or run_file.is_symlink():
        if not run_file.is_file():
            raise SiblingRunsRootError(f"sibling_run_json_unreadable:{run_file}")
        try:
            run_doc = json.loads(run_file.read_text(encoding="utf-8"))
        except Exception as exc:
            raise SiblingRunsRootError(f"sibling_run_json_unreadable:{run_file}:{type(exc).__name__}") from exc
        if not isinstance(run_doc, Mapping):
            raise SiblingRunsRootError(f"sibling_run_json_not_object:{run_file}")
        rj_key = str(run_doc.get("run_key") or "").strip()
        if not rj_key:
            raise SiblingRunsRootError(f"sibling_run_json_missing_run_key:{run_file}")
        if rj_key != dir_run_key:
            raise SiblingRunsRootError(f"sibling_run_key_mismatch:dir={dir_run_key}:run_json={rj_key}")
        run_created_at = str(run_doc.get("created_at") or "").strip()

    if "cumulative_cu" not in state_doc or state_doc.get("cumulative_cu") is None:
        raise SiblingRunsRootError(f"sibling_session_state_missing_cumulative_cu:{state_file}")
    cum_cu = _parse_finite_non_negative_float(
        state_doc.get("cumulative_cu"), field="cumulative_cu", path=state_file
    )
    raw_monthly = state_doc.get("monthly_cu")
    if isinstance(raw_monthly, Mapping) and raw_monthly:
        raw_target = raw_monthly.get(target_ym)
        if raw_target is not None:
            return _parse_finite_non_negative_float(
                raw_target, field=f"monthly_cu[{target_ym!r}]", path=state_file
            )
        return 0.0
    fallback_ym = to_taipei_year_month(
        state_doc.get("updated_at") or run_created_at or state_doc.get("created_at")
    )
    if not fallback_ym or fallback_ym == target_ym:
        return cum_cu
    return 0.0


def _scan_sibling_runs_roots_monthly(
    runs_root: Path,
    sibling_runs_roots: Sequence[Path],
    *,
    year_month: str,
    stage: str,
    current_run_key: str,
) -> tuple[float, list[dict[str, Any]], list[str]]:
    """Scan sibling runs roots supporting prepare-only subdirs as 0 CU while failing closed on booted missing state (必修 7)."""
    if not sibling_runs_roots:
        return 0.0, [], []
    target_ym = to_taipei_year_month(year_month)
    self_resolved = Path(runs_root).resolve(strict=False)
    seen_roots: list[Path] = []
    total_cu = 0.0
    breakdown: list[dict[str, Any]] = []
    errors: list[str] = []

    for raw_sib in sibling_runs_roots:
        sib_path = Path(raw_sib)
        if not sib_path.exists() or not sib_path.is_dir():
            errors.append(f"sibling_runs_root_missing:{sib_path}")
            continue
        sib_resolved = sib_path.resolve(strict=True)
        if sib_resolved == self_resolved:
            errors.append(f"sibling_runs_root_same_as_self:{sib_path}")
            continue
        if any(sib_resolved == prev for prev in seen_roots):
            errors.append(f"sibling_runs_root_duplicate:{sib_path}")
            continue
        seen_roots.append(sib_resolved)
        if (sib_resolved / "session_state.json").exists() or (sib_resolved / "run.json").exists():
            errors.append(f"sibling_runs_root_is_run_dir_not_root:{sib_path}")
            continue
        try:
            _probe_sibling_lock_unlocked(sib_resolved)
        except SiblingRunsRootError as exc:
            errors.append(str(exc))
            continue

        try:
            children = sorted(sib_resolved.iterdir())
        except OSError as exc:
            errors.append(f"sibling_runs_root_unreadable:{sib_path}:{exc}")
            continue

        non_hidden_dirs = [c for c in children if not c.name.startswith(".") and (c.is_dir() or c.is_symlink())]
        has_prepare_only = False
        booted_children: list[Path] = []
        for child in non_hidden_dirs:
            if child.is_symlink() and not child.exists():
                errors.append(f"sibling_entry_broken_symlink:{child}")
                continue
            if not child.is_dir():
                continue
            if (child / "session_state.json").is_file():
                booted_children.append(child)
            elif _is_prepare_only_subdir(child):
                has_prepare_only = True
                breakdown.append(
                    {
                        "runs_root": str(sib_resolved),
                        "run_key": child.name,
                        "status": "prepare_only",
                        "cu_used": 0.0,
                    }
                )
            else:
                errors.append(f"sibling_session_state_missing:{child / 'session_state.json'}")

        if not has_prepare_only and booted_children:
            try:
                scan = validate_and_scan_sibling_runs_roots(
                    runs_root,
                    (sib_resolved,),
                    year_month=target_ym,
                    stage=stage,
                    current_run_key=current_run_key,
                    check_sibling_locks=False,
                )
                total_cu = round(total_cu + float(scan.month_used_cu), 6)
                for entry in scan.month_entries:
                    breakdown.append(
                        {
                            "runs_root": str(sib_resolved),
                            "run_key": str(entry.get("run_key") or ""),
                            "status": "booted",
                            "cu_used": round(float(entry.get("month_cu") or entry.get("cu") or 0.0), 6),
                        }
                    )
                if not scan.month_entries:
                    for child in booted_children:
                        breakdown.append(
                            {
                                "runs_root": str(sib_resolved),
                                "run_key": child.name,
                                "status": "booted",
                                "cu_used": 0.0,
                            }
                        )
            except SiblingRunsRootError as exc:
                errors.append(str(exc))
        elif booted_children:
            for child in booted_children:
                try:
                    c_cu = _scan_single_booted_sibling_child(child, target_ym=target_ym)
                    total_cu = round(total_cu + c_cu, 6)
                    breakdown.append(
                        {
                            "runs_root": str(sib_resolved),
                            "run_key": child.name,
                            "status": "booted",
                            "cu_used": round(c_cu, 6),
                        }
                    )
                except SiblingRunsRootError as exc:
                    errors.append(str(exc))
        elif not non_hidden_dirs and not has_prepare_only:
            # Empty sibling root with 0 subdirs -> explicitly record 0 CU.
            breakdown.append(
                {
                    "runs_root": str(sib_resolved),
                    "run_key": None,
                    "status": "empty_root",
                    "cu_used": 0.0,
                }
            )

    return total_cu, breakdown, errors


def _dedupe_strs(items: Sequence[Any]) -> tuple[str, ...]:
    out: list[str] = []
    for raw in items:
        s = str(raw or "").strip()
        if s and s not in out:
            out.append(s)
    return tuple(out)


def _extract_window_ids(req_doc: Mapping[str, Any]) -> tuple[int, ...]:
    raw_windows = req_doc.get("windows")
    if isinstance(raw_windows, list) and raw_windows:
        wids: list[int] = []
        for idx, item in enumerate(raw_windows):
            if isinstance(item, Mapping) and item.get("window_id") is not None:
                wids.append(int(item["window_id"]))
            elif isinstance(item, int):
                wids.append(int(item))
            else:
                wids.append(idx)
        return tuple(sorted(set(wids)))
    return ()


def load_and_verify_request(
    gcs_store: Any,
    *,
    cohort_id: str,
    kind: RequestKind,
    cohorts_prefix: str = "walk_forward/oof_cohorts/",
    request_path_override: str | None = None,
) -> LoadedRequest:
    """Read OOF or full-fit request from GCS and verify canonical SHA-256 (reusing poller.py)."""
    clean_cohort = str(cohort_id or "").strip()
    if not clean_cohort or "/" in clean_cohort or "\\" in clean_cohort or ".." in clean_cohort:
        raise MonthlyDirectError("invalid_cohort_id", f"Invalid cohort_id: {cohort_id!r}")
    if kind not in {"oof", "full_fit"}:
        raise MonthlyDirectError("invalid_kind", f"kind must be 'oof' or 'full_fit', got {kind!r}")

    norm_prefix = str(cohorts_prefix or "walk_forward/oof_cohorts/").strip().strip("/") + "/"
    cohort_dir = f"{norm_prefix}{clean_cohort}"

    dispatch_doc: dict[str, Any] | None = None
    expected_dispatch_sha: str | None = None
    request_path: str | None = str(request_path_override).strip() if request_path_override else None
    cutoff: str | None = None
    run_id: str | None = None

    if kind == "oof":
        dispatch_path = f"{cohort_dir}/dispatch.json"
        if gcs_store.exists(dispatch_path):
            raw_dispatch = gcs_store.read_json(dispatch_path)
            if not isinstance(raw_dispatch, dict):
                raise MonthlyDirectError("dispatch_invalid", f"Corrupt dispatch.json at {dispatch_path}")
            dispatch_doc = raw_dispatch
            d_status = str(raw_dispatch.get("status") or "").strip()
            d_prod = str(raw_dispatch.get("producer") or "").strip().lower()
            if d_status != "external_requested":
                raise MonthlyDirectError(
                    "dispatch_not_external_requested",
                    f"OOF dispatch status is {d_status!r}, expected 'external_requested'",
                )
            if d_prod != "colab":
                raise MonthlyDirectError(
                    "dispatch_producer_not_colab",
                    f"OOF dispatch producer is {d_prod!r}, expected 'colab'",
                )
            if raw_dispatch.get("request_sha256"):
                expected_dispatch_sha = str(raw_dispatch["request_sha256"])
            if not request_path:
                request_path = str(raw_dispatch.get("request_path") or f"{cohort_dir}/oof_request.json")
        if not request_path:
            request_path = f"{cohort_dir}/oof_request.json"
    else:
        # Full-fit: scan cohort full_fit/<cutoff>.json receipts first, or fall back to direct request.
        if not request_path:
            ff_paths = gcs_store.list_paths(f"{cohort_dir}/full_fit/")
            receipt_candidates = sorted(p for p in ff_paths if _FF_RECEIPT_RE.match(p))
            for rpath in reversed(receipt_candidates):
                raw_receipt = gcs_store.read_json(rpath)
                if not isinstance(raw_receipt, dict):
                    continue
                r_status = str(raw_receipt.get("status") or "").strip()
                if r_status not in {"dispatched", "pending", "external_requested"}:
                    continue
                dispatch_obj = raw_receipt.get("dispatch") if isinstance(raw_receipt.get("dispatch"), dict) else {}
                orch = (
                    dispatch_obj.get("orchestrator_result")
                    if isinstance(dispatch_obj.get("orchestrator_result"), dict)
                    else {}
                )
                if str(orch.get("producer") or raw_receipt.get("producer") or "").strip().lower() != "colab":
                    continue
                dispatch_doc = raw_receipt
                m = _FF_RECEIPT_RE.match(rpath)
                if m:
                    cutoff = m.group(2)
                run_id = str(raw_receipt.get("run_id") or "").strip() or None
                expected_dispatch_sha = (
                    str(orch.get("request_sha256") or raw_receipt.get("request_sha256") or "").strip() or None
                )
                request_path = str(
                    orch.get("request_path")
                    or raw_receipt.get("request_path")
                    or (
                        f"{cohort_dir}/full_fit/{cutoff}.{run_id}.request.json"
                        if cutoff and run_id
                        else f"{cohort_dir}/full_fit/full_fit_request.json"
                    )
                )
                break
        if not request_path:
            for candidate in (
                f"{cohort_dir}/full_fit/full_fit_request.json",
                f"{cohort_dir}/full_fit_request.json",
            ):
                if gcs_store.exists(candidate):
                    request_path = candidate
                    break
        if not request_path:
            raise MonthlyDirectError(
                "full_fit_request_not_found",
                f"No pending Colab full-fit request found under {cohort_dir}",
            )

    req_doc = gcs_store.read_json(request_path)
    if not isinstance(req_doc, dict):
        raise MonthlyDirectError("request_not_found", f"Request not found or invalid JSON: {request_path}")

    try:
        recorded_sha = validate_sha256_hex(str(req_doc.get("request_sha256") or ""), field_name="request_doc_sha256")
    except Exception as exc:
        raise MonthlyDirectError("request_sha256_invalid", str(exc)) from None

    computed_sha = compute_request_sha256(req_doc)
    if recorded_sha != computed_sha:
        raise MonthlyDirectError(
            "request_sha256_tampered",
            f"Request SHA-256 mismatch at {request_path}",
        )
    if expected_dispatch_sha is not None:
        try:
            norm_disp_sha = validate_sha256_hex(expected_dispatch_sha, field_name="dispatch_request_sha256")
        except Exception as exc:
            raise MonthlyDirectError("dispatch_request_sha256_invalid", str(exc)) from None
        if norm_disp_sha != computed_sha:
            raise MonthlyDirectError(
                "dispatch_request_sha256_mismatch",
                "Dispatch/receipt request_sha256 does not match request document",
            )

    req_cohort = str(req_doc.get("cohort_id") or "").strip()
    if req_cohort and req_cohort != clean_cohort:
        raise MonthlyDirectError(
            "request_cohort_mismatch",
            f"Request cohort_id ({req_cohort!r}) != requested cohort ({clean_cohort!r})",
        )

    if kind == "oof":
        family_models = _dedupe_strs(req_doc.get("models") or req_doc.get("model_set") or ())
        challenger_models = _dedupe_strs(req_doc.get("challenger_models") or req_doc.get("challengers") or ())
        all_models = _dedupe_strs([*family_models, *challenger_models])
        window_ids = _extract_window_ids(req_doc)
        est_cu = OOF_ESTIMATED_CU_RANGE
        est_wall = OOF_ESTIMATED_WALL_HOURS
        stage_cap = int(OOF_STAGE_MAX_CAP_CU)
    else:
        contract = req_doc.get("release_training_contract")
        contract_models = contract.get("models") if isinstance(contract, Mapping) else None
        family_models = _dedupe_strs(
            contract_models or req_doc.get("promotion_eligible_models") or req_doc.get("models") or ()
        )
        challenger_models = ()
        all_models = family_models
        window_ids = ()
        resume = req_doc.get("oof_lifecycle_resume")
        if isinstance(resume, Mapping):
            cutoff = cutoff or str(resume.get("knowledge_cutoff_date") or "").strip() or None
        cutoff = cutoff or str(req_doc.get("run_date") or "").strip() or None
        run_id = run_id or str(req_doc.get("run_id") or "").strip() or None
        est_cu = FULL_FIT_ESTIMATED_CU_RANGE
        est_wall = FULL_FIT_ESTIMATED_WALL_HOURS
        stage_cap = int(FULL_FIT_STAGE_MAX_CAP_CU)

    run_key = derive_run_key(clean_cohort, kind, computed_sha)
    ext_req = ExternalRequest(
        cohort_id=clean_cohort,
        request_kind=kind,
        request_path=request_path,
        request_sha256=computed_sha,
        run_key=run_key,
        candidate_models=all_models,
        payload=req_doc,
        knowledge_cutoff_date=cutoff or req_doc.get("knowledge_cutoff_date"),
        run_id=run_id,
        estimated_cu_range=est_cu,
        estimated_wall_hours=est_wall,
        stage_cu_cap=stage_cap,
    )
    storage_created_at = _extract_gcs_object_created_at(gcs_store, request_path)
    return LoadedRequest(
        request=ext_req,
        dispatch_doc=dispatch_doc,
        models=all_models,
        family_models=family_models,
        challenger_models=challenger_models,
        window_ids=window_ids,
        request_storage_created_at=storage_created_at,
    )


def compute_monthly_cu_plan(
    config: MonthlyDirectConfig,
    *,
    kind: RequestKind,
    run_key: str,
    now_utc: datetime | None = None,
) -> MonthlyCuPlan:
    """Compute D1 + SPEC §審查後修正 #1 CU budget & stage_cu_cap_override using A100 burn rate."""
    eff_now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    ym = to_taipei_year_month(eff_now)
    stage = "monthly_oof" if kind == "oof" else "monthly_full_fit"
    errors: list[str] = []

    own_other_used, _ = compute_monthly_cu_usage(
        config.runs_root,
        year_month=ym,
        exclude_run_key=run_key,
        sibling_runs_roots=(),
    )
    own_total_incl_self, _ = compute_monthly_cu_usage(
        config.runs_root,
        year_month=ym,
        exclude_run_key=None,
        sibling_runs_roots=(),
    )
    sibling_used, sibling_breakdown, sibling_errors = _scan_sibling_runs_roots_monthly(
        config.runs_root,
        config.sibling_runs_roots,
        year_month=ym,
        stage=stage,
        current_run_key=run_key,
    )
    errors.extend(sibling_errors)

    other_used = round(own_other_used + sibling_used, 6)
    total_used_incl_self = round(own_total_incl_self + sibling_used, 6)
    current_prior = round(max(0.0, own_total_incl_self - own_other_used), 6)
    jan_used = round(total_used_incl_self, 6)

    if kind == "oof":
        raw_cap = min(
            OOF_STAGE_MAX_CAP_CU,
            float(MONTHLY_TOTAL_CU_CAP) - other_used - OOF_STAGE_RESERVE_FOR_FULL_FIT_CU,
        )
        stage_cap_override = round(max(0.0, raw_cap), 6)
        estimated_cu = float(config.estimated_oof_cu)
    else:
        raw_cap = min(
            FULL_FIT_STAGE_MAX_CAP_CU,
            float(MONTHLY_TOTAL_CU_CAP) - other_used,
        )
        stage_cap_override = round(max(0.0, raw_cap), 6)
        estimated_cu = float(config.estimated_full_fit_cu)

    min_required = round(estimated_cu * 1.15, 6)
    if stage_cap_override < min_required:
        errors.append(
            f"cu_cap_below_estimated_plus_15pct:cap={stage_cap_override}:min_required={min_required}"
            f":jan_used={jan_used}:monthly_total_cap={MONTHLY_TOTAL_CU_CAP}"
        )

    eff_gpu = str(config.gpu_type or REQUIRED_GPU_TYPE).strip().upper()
    gpu_rate = float(resolve_gpu_cu_per_hour(eff_gpu, allow_conservative_fallback=True))
    max_runtime_cu = round((float(config.public_api_max_runtime_s) / 3600.0) * gpu_rate, 4)
    session_cap = float(config.effective_session_cu_cap)
    if session_cap < max_runtime_cu:
        errors.append(
            f"session_cu_cap_below_a100_max_runtime:session_cap={session_cap}:needed={max_runtime_cu}"
        )

    if stage_cap_override > 0.0:
        if other_used + stage_cap_override > float(MONTHLY_TOTAL_CU_CAP) + 1e-6:
            errors.append(
                f"monthly_cu_budget_rejected:other_used={other_used}:cap={stage_cap_override}:total_cap={MONTHLY_TOTAL_CU_CAP}"
            )
        elif not sibling_errors:
            try:
                check_monthly_cu_budget(
                    config.runs_root,
                    stage=stage,
                    stage_cu_cap=stage_cap_override,
                    year_month=ym,
                    current_run_key=run_key,
                    current_run_prior_cu=current_prior,
                    sibling_runs_roots=(),
                    check_sibling_locks=False,
                )
            except Exception as exc:
                errors.append(f"monthly_cu_budget_rejected:{type(exc).__name__}:{exc}")
    else:
        errors.append(f"monthly_cu_budget_exhausted:jan_used={jan_used}:monthly_total_cap={MONTHLY_TOTAL_CU_CAP}")

    return MonthlyCuPlan(
        year_month=ym,
        monthly_total_cu_cap=float(MONTHLY_TOTAL_CU_CAP),
        other_runs_used_cu=round(other_used, 6),
        current_run_prior_cu=current_prior,
        jan_used_cu=jan_used,
        sibling_runs_roots=tuple(str(Path(p)) for p in config.sibling_runs_roots),
        stage_cu_cap_override=stage_cap_override,
        estimated_stage_cu=estimated_cu,
        min_required_cu_with_margin=min_required,
        gpu_cu_per_hour=gpu_rate,
        max_runtime_cu_needed=max_runtime_cu,
        session_cu_cap=session_cap,
        ok=not errors,
        errors=tuple(errors),
        sibling_breakdown=tuple(sibling_breakdown),
    )


def _default_check_adc() -> tuple[bool, str]:
    try:
        import google.auth  # type: ignore[import-not-found]

        creds, _ = google.auth.default()
        if creds is None:
            return False, "adc_credentials_none"
        return True, "ok"
    except Exception as exc:
        return False, f"adc_unavailable:{type(exc).__name__}"


def _default_check_colab_auth(colab_bin: str, which_fn: Callable[[str], str | None]) -> tuple[bool, str]:
    resolved = colab_bin if (os.path.sep in colab_bin and os.path.isfile(colab_bin)) else which_fn(colab_bin)
    if not resolved:
        return False, "colab_bin_not_found"
    try:
        proc = subprocess.run(
            [resolved, "usage"],
            capture_output=True,
            text=True,
            check=False,
            timeout=15.0,
        )
        if proc.returncode != 0:
            return False, f"colab_auth_failed:rc={proc.returncode}"
        return True, "ok"
    except Exception as exc:
        return False, f"colab_auth_error:{type(exc).__name__}"


def _default_check_verify_packages() -> tuple[bool, list[str]]:
    missing = [pkg for pkg in REQUIRED_VERIFY_PACKAGES if importlib.util.find_spec(pkg) is None]
    return not missing, missing


def evaluate_a1_cross_env_guard(
    config: MonthlyDirectConfig,
    *,
    roster_models: Sequence[str],
    equivalence_table_path: Path | None = None,
) -> dict[str, Any]:
    """A1: Run controller's real evaluate_cross_env_full_fit_guard with expected A100 receipt."""
    ensure_controller_on_sys_path(config.repo_root)
    from services.r33_monthly_lifecycle import evaluate_cross_env_full_fit_guard

    eff_gpu = str(config.gpu_type or REQUIRED_GPU_TYPE).strip().upper()
    eff_lock = str(config.lock_sha256 or "").strip().lower()
    expected_receipt = {
        "producer_runtime": config.producer_runtime,
        "gpu_type": eff_gpu,
        "lock_sha256": eff_lock,
    }
    return evaluate_cross_env_full_fit_guard(
        roster=list(roster_models),
        execution_receipt=expected_receipt,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type=eff_gpu,
        full_fit_lock_sha256=eff_lock,
        equivalence_table_path=(
            equivalence_table_path if equivalence_table_path is not None else config.equivalence_table_path
        ),
    )


def run_preflight(
    config: MonthlyDirectConfig,
    *,
    gcs_store: Any,
    cohort_id: str,
    kind: RequestKind,
    target: TargetKind = "formal",
    mode: AuthMode | None = None,
    manual_shadow_prefix: str | None = None,
    request_path_override: str | None = None,
    now_utc: datetime | None = None,
    which_fn: Callable[[str], str | None] = shutil.which,
    disk_usage_fn: Callable[[Path], Any] = shutil.disk_usage,
    adc_checker: Callable[[], tuple[bool, str]] | None = None,
    colab_auth_checker: Callable[[], tuple[bool, str]] | None = None,
    verify_pkgs_checker: Callable[[], tuple[bool, list[str]]] | None = None,
    skip_cross_env_guard: bool = False,
) -> PreflightReport:
    """Execute full zero-CU preflight checks for monthly_direct (SPEC + REVIEW A1/B1-B5/D1-D2/E1 + CR r1 必修 4/7 + SA #2/#4)."""
    eff_now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    errors: list[str] = []
    warnings: list[str] = []
    preboot_checks: dict[str, Any] = {}

    # 1. Target / cohort boundary check (E1).
    validated_target, shadow_prefix = validate_target_and_cohort(
        target=target,
        cohort_id=cohort_id,
        manual_shadow_prefix=manual_shadow_prefix,
    )

    # 1b. 必修 7: Formal mode MUST explicitly supply --sibling-runs-root OR --no-shadow-runs.
    if config.sibling_runs_roots and config.no_shadow_runs:
        errors.append("conflicting_shadow_runs_flags")
    if validated_target == "formal" and not config.sibling_runs_roots and not config.no_shadow_runs:
        errors.append("formal_requires_sibling_runs_root_or_no_shadow_runs")

    # 1c. SA #2 建議 2: Formal mode MUST use fixed global consumed-grants dir.
    try:
        validate_consumed_grants_dir(config, target=validated_target)
    except MonthlyDirectError as exc:
        errors.append(exc.code)

    # 2. Load & SHA-verify GCS request.
    loaded = load_and_verify_request(
        gcs_store,
        cohort_id=cohort_id,
        kind=kind,
        cohorts_prefix=config.cohorts_prefix,
        request_path_override=request_path_override,
    )
    request = loaded.request

    # 3. Check frozen target_lock & mode vs prior run state (E1 + SA #2 建議 1).
    rdir = run_dir_for(config.runs_root, request.run_key)
    if rdir.exists():
        existing_lock = read_target_lock(rdir)
        if existing_lock is not None:
            if str(existing_lock.get("target") or "").strip().lower() != validated_target:
                errors.append(
                    f"target_lock_mismatch:locked={existing_lock.get('target')}:requested={validated_target}"
                )
    if mode is not None:
        prior_exists = has_prior_run(rdir)
        if mode == "resume" and not prior_exists:
            errors.append("resume_requires_prior_run")
        elif mode == "start" and prior_exists:
            errors.append("start_rejected_prior_run_exists")

    # 4. B5: Explicit required settings check (fail closed if != 108000 or wrong backend/GPU).
    eff_cfg = config.effective_summary()
    if eff_cfg["boot_backend"] != REQUIRED_BOOT_BACKEND:
        errors.append(f"invalid_boot_backend:expected={REQUIRED_BOOT_BACKEND}:actual={eff_cfg['boot_backend']}")
    if eff_cfg["gpu_type"] != REQUIRED_GPU_TYPE:
        errors.append(f"invalid_gpu_type:expected={REQUIRED_GPU_TYPE}:actual={eff_cfg['gpu_type']}")
    if int(config.public_api_max_runtime_s) != REQUIRED_PUBLIC_API_MAX_RUNTIME_S:
        errors.append(
            f"public_api_max_runtime_s_must_be_108000:actual={config.public_api_max_runtime_s}"
        )

    # 5. B3: Mandatory secrets_config_path validation + 必修 4 check #4 (quota project).
    bucket_names: list[str] = []
    extra_secrets: list[str] = []
    secrets_cfg = None
    try:
        secrets_cfg = validate_secrets_config_file(
            config.secrets_config_path,
            repo_root=config.repo_root,
        )
        bucket_names.append(secrets_cfg.gcs_models_bucket)
        extra_secrets.append(secrets_cfg.discord_webhook_url)
        if secrets_cfg.colab_public_api_quota_project:
            extra_secrets.append(secrets_cfg.colab_public_api_quota_project)
    except MonthlyDirectError as exc:
        errors.append(exc.code)

    if secrets_cfg is None:
        preboot_checks["secrets_quota_project"] = {
            "ok": False,
            "error": "secrets_quota_project_unverifiable",
        }
        errors.append("secrets_quota_project_unverifiable")
    else:
        qp = str(secrets_cfg.colab_public_api_quota_project or "").strip()
        if not qp:
            preboot_checks["secrets_quota_project"] = {
                "ok": False,
                "error": "secrets_quota_project_missing",
            }
            errors.append("secrets_quota_project_missing")
        elif not _QUOTA_PROJECT_RE.fullmatch(qp):
            preboot_checks["secrets_quota_project"] = {
                "ok": False,
                "error": "secrets_quota_project_invalid",
            }
            errors.append("secrets_quota_project_invalid")
        else:
            preboot_checks["secrets_quota_project"] = {"ok": True}

    # 5b. 必修 4 checks #1-#3 (ALL evaluated independently, never short-circuiting!).
    # Check #1: producer_source_sha exists & builds cleanly via build_producer_code_tar.
    eff_producer_sha = str(
        config.producer_source_sha or request.payload.get("producer_source_sha") or ""
    ).strip().lower()
    built_modal_image_id: str | None = None
    try:
        with tempfile.TemporaryDirectory(prefix="r33_preflight_tar_") as tmpdir:
            tar_res = build_producer_code_tar(
                Path(config.repo_root),
                eff_producer_sha,
                Path(tmpdir) / "producer_code.tar",
            )
            built_modal_image_id = tar_res.modal_app_image_id
            preboot_checks["producer_source_sha_code_tar"] = {
                "ok": True,
                "producer_source_sha": tar_res.producer_source_sha,
                "code_tar_sha256": tar_res.tar_sha256,
                "modal_app_image_id": tar_res.modal_app_image_id,
            }
    except Exception as exc:
        err_msg = f"producer_source_sha_build_failed:{type(exc).__name__}:{exc}"
        preboot_checks["producer_source_sha_code_tar"] = {"ok": False, "error": err_msg}
        errors.append(err_msg)

    # Check #2: shim_sha256 matches actual scripts/r33_colab/shim/ tree.
    expected_shim_sha = str(config.shim_sha256 or "").strip().lower()
    try:
        actual_shim_sha = compute_shim_tree_sha256(Path(config.repo_root) / "scripts" / "r33_colab" / "shim")
        if not expected_shim_sha:
            err_msg = "shim_sha256_missing"
            preboot_checks["shim_sha256"] = {"ok": False, "actual": actual_shim_sha, "error": err_msg}
            errors.append(err_msg)
        elif expected_shim_sha != actual_shim_sha:
            err_msg = f"shim_sha256_mismatch:expected={expected_shim_sha}:actual={actual_shim_sha}"
            preboot_checks["shim_sha256"] = {
                "ok": False,
                "expected": expected_shim_sha,
                "actual": actual_shim_sha,
                "error": err_msg,
            }
            errors.append(err_msg)
        else:
            preboot_checks["shim_sha256"] = {"ok": True, "sha256": actual_shim_sha}
    except Exception as exc:
        err_msg = f"shim_sha256_check_failed:{type(exc).__name__}:{exc}"
        preboot_checks["shim_sha256"] = {"ok": False, "error": err_msg}
        errors.append(err_msg)

    # Check #3: Lock receipt contains valid image_id (and matches modal_app.py when check #1 succeeded).
    if config.lock_receipt_path is None:
        err_msg = "lock_receipt_image_id_missing:lock_receipt_path_not_set"
        preboot_checks["lock_receipt_image_id"] = {"ok": False, "error": err_msg}
        errors.append(err_msg)
    else:
        try:
            receipt_image_id = load_lock_receipt_image_id(Path(config.lock_receipt_path))
            if built_modal_image_id is not None and receipt_image_id != built_modal_image_id:
                err_msg = (
                    f"lock_receipt_image_id_mismatch:lock_receipt={receipt_image_id}"
                    f":modal_app={built_modal_image_id}"
                )
                preboot_checks["lock_receipt_image_id"] = {
                    "ok": False,
                    "lock_receipt_image_id": receipt_image_id,
                    "modal_app_image_id": built_modal_image_id,
                    "error": err_msg,
                }
                errors.append(err_msg)
            else:
                preboot_checks["lock_receipt_image_id"] = {
                    "ok": True,
                    "image_id": receipt_image_id,
                }
        except Exception as exc:
            err_msg = f"lock_receipt_image_id_invalid:{type(exc).__name__}:{exc}"
            preboot_checks["lock_receipt_image_id"] = {"ok": False, "error": err_msg}
            errors.append(err_msg)

    # 6. B2 + D2 + 必修 4 check #5: Boot attempts ledger permissions, caps, and active A100 runtimes.
    boot_ledger_status: dict[str, Any] = {
        "path": str(config.boot_attempts_ledger) if config.boot_attempts_ledger else None,
        "daily_cap": int(DEFAULT_DAILY_BOOT_CAP),
        "google_day_cap": int(DEFAULT_GOOGLE_DAY_BOOT_CAP),
        "rolling_4h_cap": int(DEFAULT_ROLLING_4H_BOOT_CAP),
    }
    if config.boot_attempts_ledger is None:
        errors.append("boot_attempts_ledger_required")
        preboot_checks["boot_ledger_active_runtimes"] = {
            "ok": False,
            "error": "boot_attempts_ledger_required",
        }
    else:
        perm_errs = validate_shared_boot_ledger_permissions(
            Path(config.boot_attempts_ledger),
            expected_group=None,
        )
        errors.extend(perm_errs)
        boot_ledger_status["permission_errors"] = list(perm_errs)
        if perm_errs:
            preboot_checks["boot_ledger_active_runtimes"] = {
                "ok": False,
                "error": "boot_ledger_permission_error",
            }
        else:
            try:
                snap = read_boot_ledger_snapshot(
                    Path(config.boot_attempts_ledger),
                    now_utc=eff_now,
                )
                rem_daily = max(0, int(DEFAULT_DAILY_BOOT_CAP) - int(snap.attempts_today))
                rem_google = max(0, int(DEFAULT_GOOGLE_DAY_BOOT_CAP) - int(snap.attempts_google_day))
                rem_4h = max(0, int(DEFAULT_ROLLING_4H_BOOT_CAP) - int(snap.attempts_last_4h))
                req_vm_class = classify_accelerator_class(config.gpu_type)
                conflicting_runtimes = [
                    {
                        "attempt_id": item.get("attempt_id"),
                        "runtime_id": item.get("runtime_id"),
                        "card_id": item.get("card_id"),
                        "accelerator": item.get("accelerator"),
                    }
                    for item in snap.active_public_api_runtimes
                    if classify_accelerator_class(str(item.get("accelerator") or "")) == req_vm_class
                ]
                boot_ledger_status.update(
                    {
                        "attempts_today": int(snap.attempts_today),
                        "remaining_daily_boots": rem_daily,
                        "attempts_google_day": int(snap.attempts_google_day),
                        "remaining_google_day_boots": rem_google,
                        "attempts_last_4h": int(snap.attempts_last_4h),
                        "remaining_4h_boots": rem_4h,
                        "unresolved_block": bool(snap.unresolved_block),
                        "active_conflicting_runtimes": conflicting_runtimes,
                    }
                )
                if conflicting_runtimes:
                    err_msg = (
                        f"boot_ledger_active_a100_runtime_conflict:count={len(conflicting_runtimes)}"
                        f":cards={[r.get('card_id') or r.get('attempt_id') for r in conflicting_runtimes]}"
                    )
                    preboot_checks["boot_ledger_active_runtimes"] = {
                        "ok": False,
                        "active_conflicting_runtimes": conflicting_runtimes,
                        "error": err_msg,
                    }
                    errors.append(err_msg)
                else:
                    preboot_checks["boot_ledger_active_runtimes"] = {
                        "ok": True,
                        "active_conflicting_runtimes": [],
                    }
                if snap.unresolved_block:
                    errors.append("boot_ledger_global_block_active")
                if rem_daily == 0:
                    errors.append("boot_ledger_daily_cap_exhausted")
                elif rem_daily < LOW_REMAINING_BOOTS_WARN_THRESHOLD:
                    warnings.append(
                        f"remaining_daily_boots_low:remaining={rem_daily}:cap={DEFAULT_DAILY_BOOT_CAP}"
                    )
                if rem_google == 0:
                    errors.append("boot_ledger_google_day_cap_exhausted")
                elif rem_google < LOW_REMAINING_BOOTS_WARN_THRESHOLD:
                    warnings.append(
                        f"remaining_google_day_boots_low:remaining={rem_google}:cap={DEFAULT_GOOGLE_DAY_BOOT_CAP}"
                    )
                if rem_4h == 0:
                    warnings.append("boot_ledger_rolling_4h_cap_currently_full")
            except Exception as exc:
                err_msg = f"boot_ledger_unreadable:{type(exc).__name__}"
                preboot_checks["boot_ledger_active_runtimes"] = {"ok": False, "error": err_msg}
                errors.append(err_msg)

    # 7. D1: Monthly CU plan with sibling_runs_roots & 1.15x headroom check.
    cu_plan = compute_monthly_cu_plan(
        config,
        kind=kind,
        run_key=request.run_key,
        now_utc=eff_now,
    )
    if not cu_plan.ok:
        errors.extend(cu_plan.errors)

    # 8. C3 adapter preflight (B1/B5/lock/shim/versions/runner lock/unconfirmed_vm/stage plan).
    adapter_cfg = config.build_c3_adapter_config(
        target=validated_target,
        shadow_prefix=shadow_prefix,
        stage_cu_cap_override=cu_plan.stage_cu_cap_override if cu_plan.stage_cu_cap_override > 0 else None,
    )
    adapter = DetachedC3RunnerAdapter(
        adapter_cfg,
        gcs_store=gcs_store,
        bucket_names=bucket_names,
        now_fn=lambda: eff_now,
        which_fn=which_fn,
    )
    adapter_errs = adapter.preflight_errors(request)
    for err in adapter_errs:
        if err not in errors:
            errors.append(err)

    # 9. Monthly mutex check (runner lock + sibling active lock).
    try:
        if is_runner_lock_held(config.runs_root):
            if "runner_busy" not in errors:
                errors.append("runner_busy")
    except Exception:
        errors.append("runner_lock_probe_failed")

    # 10. Disk free space check.
    disk_target = Path(config.runs_root)
    while not disk_target.exists() and disk_target.parent != disk_target:
        disk_target = disk_target.parent
    disk_ok = True
    disk_free_bytes = None
    try:
        usage = disk_usage_fn(disk_target)
        disk_free_bytes = int(getattr(usage, "free", 0))
        if disk_free_bytes < int(config.min_disk_free_bytes):
            disk_ok = False
            errors.append(
                f"insufficient_disk_space:free={disk_free_bytes}:required={int(config.min_disk_free_bytes)}"
            )
    except Exception as exc:
        disk_ok = False
        errors.append(f"disk_space_check_failed:{type(exc).__name__}")

    # 11. A1 + SA #4: Equivalence table guard & controller evaluate_cross_env_full_fit_guard trial.
    cross_env_guard: dict[str, Any]
    equiv_table_path: Path | None = None
    equiv_source: str | None = None
    equiv_sha256: str | None = None
    equiv_err: str | None = None
    try:
        equiv_table_path, equiv_source, equiv_sha256 = resolve_equivalence_table(
            config,
            target=validated_target,
        )
    except MonthlyDirectError as exc:
        equiv_err = exc.code
        errors.append(exc.code)

    if equiv_err is not None:
        cross_env_guard = {
            "allowed": False,
            "error": equiv_err,
            "equivalence_source": equiv_source,
            "equivalence_table_sha256": equiv_sha256,
        }
    elif skip_cross_env_guard:
        cross_env_guard = {
            "skipped": True,
            "allowed": True,
            "equivalence_source": equiv_source,
            "equivalence_table_sha256": equiv_sha256,
        }
    else:
        try:
            cross_env_guard = evaluate_a1_cross_env_guard(
                config,
                roster_models=loaded.models,
                equivalence_table_path=equiv_table_path,
            )
            cross_env_guard["equivalence_source"] = equiv_source
            cross_env_guard["equivalence_table_sha256"] = equiv_sha256
            if not cross_env_guard.get("allowed"):
                detail = str(cross_env_guard.get("detail") or cross_env_guard.get("reason") or "blocked")
                errors.append(f"cross_env_full_fit_guard_blocked:{detail}")
        except Exception as exc:
            cross_env_guard = {
                "allowed": False,
                "error": f"{type(exc).__name__}:{exc}",
                "equivalence_source": equiv_source,
                "equivalence_table_sha256": equiv_sha256,
            }
            errors.append(f"cross_env_full_fit_guard_error:{type(exc).__name__}")

    # 12. Runtime checks: ADC, Colab auth, Python verification packages (REVIEW §1/3).
    adc_ok, adc_detail = (adc_checker or _default_check_adc)()
    if not adc_ok:
        errors.append(f"gcs_adc_check_failed:{adc_detail}")
    colab_ok, colab_detail = (
        colab_auth_checker()
        if colab_auth_checker is not None
        else _default_check_colab_auth(config.colab_bin, which_fn)
    )
    if not colab_ok:
        errors.append(f"colab_auth_check_failed:{colab_detail}")
    pkgs_ok, missing_pkgs = (verify_pkgs_checker or _default_check_verify_packages)()
    if not pkgs_ok:
        errors.append(f"missing_verify_packages:{','.join(missing_pkgs)}")

    runtime_checks = {
        "disk_ok": disk_ok,
        "disk_free_bytes": disk_free_bytes,
        "adc_ok": adc_ok,
        "adc_detail": adc_detail,
        "colab_auth_ok": colab_ok,
        "colab_auth_detail": colab_detail,
        "verify_packages_ok": pkgs_ok,
        "missing_verify_packages": list(missing_pkgs),
    }

    safe_errors = tuple(
        dict.fromkeys(
            redact_monthly_text(e, extra_secrets=extra_secrets, bucket_names=bucket_names)
            for e in errors
        )
    )
    safe_warnings = tuple(
        dict.fromkeys(
            redact_monthly_text(w, extra_secrets=extra_secrets, bucket_names=bucket_names)
            for w in warnings
        )
    )
    return PreflightReport(
        ok=not safe_errors,
        cohort_id=request.cohort_id,
        kind=kind,
        target=validated_target,
        shadow_prefix=shadow_prefix,
        request_path=request.request_path,
        request_sha256=request.request_sha256,
        run_key=request.run_key,
        models=loaded.models,
        family_models=loaded.family_models,
        challenger_models=loaded.challenger_models,
        window_ids=loaded.window_ids,
        effective_config=redact_monthly_structure(
            eff_cfg, extra_secrets=extra_secrets, bucket_names=bucket_names
        ),
        cu_plan=cu_plan,
        boot_ledger_status=redact_monthly_structure(
            boot_ledger_status, extra_secrets=extra_secrets, bucket_names=bucket_names
        ),
        cross_env_guard=redact_monthly_structure(
            cross_env_guard, extra_secrets=extra_secrets, bucket_names=bucket_names
        ),
        runtime_checks=redact_monthly_structure(
            runtime_checks, extra_secrets=extra_secrets, bucket_names=bucket_names
        ),
        preboot_checks=redact_monthly_structure(
            preboot_checks, extra_secrets=extra_secrets, bucket_names=bucket_names
        ),
        errors=safe_errors,
        warnings=safe_warnings,
    )
