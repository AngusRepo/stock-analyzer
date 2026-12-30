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
import os
from pathlib import Path
import re
import shutil
import subprocess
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
    read_boot_ledger_snapshot,
)
from scripts.r33_colab.runner.ledger import (
    MONTHLY_TOTAL_CU_CAP,
    check_monthly_cu_budget,
    compute_monthly_cu_usage,
    resolve_gpu_cu_per_hour,
    to_taipei_year_month,
)
from scripts.r33_colab.verify_publish.common import ensure_controller_on_sys_path

from .config import (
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
    validate_secrets_config_file,
    validate_target_and_cohort,
)
from .state import read_target_lock, run_dir_for

_FF_RECEIPT_RE = re.compile(r"^(.+)/full_fit/(\d{4}-\d{2}-\d{2})\.json$")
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

    def to_dict(self) -> dict[str, Any]:
        return {
            "year_month": self.year_month,
            "monthly_total_cu_cap": self.monthly_total_cu_cap,
            "other_runs_used_cu": self.other_runs_used_cu,
            "current_run_prior_cu": self.current_run_prior_cu,
            "jan_used_cu": self.jan_used_cu,
            "sibling_runs_roots": list(self.sibling_runs_roots),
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
            "errors": list(self.errors),
            "warnings": list(self.warnings),
        }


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
    return LoadedRequest(
        request=ext_req,
        dispatch_doc=dispatch_doc,
        models=all_models,
        family_models=family_models,
        challenger_models=challenger_models,
        window_ids=window_ids,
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

    other_used, _ = compute_monthly_cu_usage(
        config.runs_root,
        year_month=ym,
        exclude_run_key=run_key,
        sibling_runs_roots=config.sibling_runs_roots,
    )
    total_used_incl_self, _ = compute_monthly_cu_usage(
        config.runs_root,
        year_month=ym,
        exclude_run_key=None,
        sibling_runs_roots=config.sibling_runs_roots,
    )
    current_prior = round(max(0.0, total_used_incl_self - other_used), 6)
    jan_used = round(total_used_incl_self, 6)

    if kind == "oof":
        # SPEC §審查後修正 #1 + REVIEW D1:
        # stage_cu_cap_override = min(600, 1200 - jan_used - 200)
        # Note: for a fresh run current_prior == 0 so jan_used == other_used.
        # For a resume, cap must be >= current_prior and other_used + cap <= 1200 - 200.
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
        try:
            check_monthly_cu_budget(
                config.runs_root,
                stage=stage,
                stage_cu_cap=stage_cap_override,
                year_month=ym,
                current_run_key=run_key,
                current_run_prior_cu=current_prior,
                sibling_runs_roots=config.sibling_runs_roots,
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
        equivalence_table_path=config.equivalence_table_path,
    )


def run_preflight(
    config: MonthlyDirectConfig,
    *,
    gcs_store: Any,
    cohort_id: str,
    kind: RequestKind,
    target: TargetKind = "formal",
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
    """Execute full zero-CU preflight checks for monthly_direct (SPEC + REVIEW A1/B1-B5/D1-D2/E1)."""
    eff_now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    errors: list[str] = []
    warnings: list[str] = []

    # 1. Target / cohort boundary check (E1).
    validated_target, shadow_prefix = validate_target_and_cohort(
        target=target,
        cohort_id=cohort_id,
        manual_shadow_prefix=manual_shadow_prefix,
    )

    # 2. Load & SHA-verify GCS request.
    loaded = load_and_verify_request(
        gcs_store,
        cohort_id=cohort_id,
        kind=kind,
        cohorts_prefix=config.cohorts_prefix,
        request_path_override=request_path_override,
    )
    request = loaded.request

    # 3. Check frozen target_lock if run_dir already exists (E1).
    rdir = run_dir_for(config.runs_root, request.run_key)
    if rdir.exists():
        existing_lock = read_target_lock(rdir)
        if existing_lock is not None:
            if str(existing_lock.get("target") or "").strip().lower() != validated_target:
                errors.append(
                    f"target_lock_mismatch:locked={existing_lock.get('target')}:requested={validated_target}"
                )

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

    # 5. B3: Mandatory secrets_config_path validation (outside repo, 0600, owner, non-symlink).
    bucket_names: list[str] = []
    extra_secrets: list[str] = []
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

    # 6. B2 + D2: Boot attempts ledger read-only permission check & remaining boots check.
    boot_ledger_status: dict[str, Any] = {
        "path": str(config.boot_attempts_ledger) if config.boot_attempts_ledger else None,
        "daily_cap": int(DEFAULT_DAILY_BOOT_CAP),
        "google_day_cap": int(DEFAULT_GOOGLE_DAY_BOOT_CAP),
        "rolling_4h_cap": int(DEFAULT_ROLLING_4H_BOOT_CAP),
    }
    if config.boot_attempts_ledger is None:
        errors.append("boot_attempts_ledger_required")
    else:
        perm_errs = validate_shared_boot_ledger_permissions(
            Path(config.boot_attempts_ledger),
            expected_group=None,
        )
        errors.extend(perm_errs)
        boot_ledger_status["permission_errors"] = list(perm_errs)
        if not perm_errs:
            try:
                snap = read_boot_ledger_snapshot(
                    Path(config.boot_attempts_ledger),
                    now_utc=eff_now,
                )
                rem_daily = max(0, int(DEFAULT_DAILY_BOOT_CAP) - int(snap.attempts_today))
                rem_google = max(0, int(DEFAULT_GOOGLE_DAY_BOOT_CAP) - int(snap.attempts_google_day))
                rem_4h = max(0, int(DEFAULT_ROLLING_4H_BOOT_CAP) - int(snap.attempts_last_4h))
                boot_ledger_status.update(
                    {
                        "attempts_today": int(snap.attempts_today),
                        "remaining_daily_boots": rem_daily,
                        "attempts_google_day": int(snap.attempts_google_day),
                        "remaining_google_day_boots": rem_google,
                        "attempts_last_4h": int(snap.attempts_last_4h),
                        "remaining_4h_boots": rem_4h,
                        "unresolved_block": bool(snap.unresolved_block),
                    }
                )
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
                errors.append(f"boot_ledger_unreadable:{type(exc).__name__}")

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

    # 11. A1: Controller evaluate_cross_env_full_fit_guard trial with expected A100 receipt.
    cross_env_guard: dict[str, Any]
    if skip_cross_env_guard:
        cross_env_guard = {"skipped": True, "allowed": True}
    else:
        try:
            cross_env_guard = evaluate_a1_cross_env_guard(
                config,
                roster_models=loaded.models,
            )
            if not cross_env_guard.get("allowed"):
                detail = str(cross_env_guard.get("detail") or cross_env_guard.get("reason") or "blocked")
                errors.append(f"cross_env_full_fit_guard_blocked:{detail}")
        except Exception as exc:
            cross_env_guard = {"allowed": False, "error": f"{type(exc).__name__}:{exc}"}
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
        errors=safe_errors,
        warnings=safe_warnings,
    )
