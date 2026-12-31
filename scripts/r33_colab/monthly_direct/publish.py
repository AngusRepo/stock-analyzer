"""Verification and write-once GCS publishing with readback verification (Phase 1 OOF + Phase 2 full-fit).

Implements SPEC.md + REVIEW.md (E1, F1, F2, F3, F4):
- Default is verify-only (`upload=False`, 0 GCS writes); ONLY with `--upload` writes to GCS.
- E1: Reads frozen `target_lock.json` from run_dir; REFUSES any CLI override of target or
  `--shadow-prefix`. Formal target rejects `shadow-` cohorts and shadow run dirs.
- F1: Reads saved `request.json` and `prep/manifest.json` from `<run_dir>/monthly_direct_saved/`
  and verifies SHA-256; falls back to GCS re-download + SHA verification if missing.
- Completeness: Explicitly checks every requested `model × window` (OOF) or `release_model`
  (full-fit) and lists exact missing model/window names on failure.
- F4: Reads `producer_runtime` & `gpu_type` from executor's `vm_sha256_manifest.json` + config
  (`colab-a100` / `A100`), NEVER hardcoded L4, NEVER trusting stale VM-side receipt.
- Provenance: Stamps `authorization_source="wei_chat_recorded_by_m1c"` in `execution_receipt.json`.
- F2: Persists canonical serialized receipt bytes to `<run_dir>/monthly_direct_publish_receipt.json`
  on first publish; retries reuse exact same bytes so idempotent retry never conflicts.
- F3: Delegates to `verify_publish.publisher.publish_verified_outbox(..., verify_readback=True)`:
  every object is uploaded write-once and read back to verify SHA-256; identical existing object
  succeeds idempotently; differing existing object fails closed; commit object (`manifest.json` /
  `terminal.json`) is uploaded STRICTLY LAST and read back!
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Callable, Mapping

from scripts.r33_colab.poller.poller import DiscordNotifier, FileDiscordNotifier, compute_request_sha256
from scripts.r33_colab.verify_publish.common import (
    ExecutionMetadata,
    VerificationError,
    normalize_rel_path,
    serialize_execution_receipt,
    sha256_bytes,
)
from scripts.r33_colab.verify_publish.full_fit_verifier import verify_full_fit_outbox
from scripts.r33_colab.verify_publish.oof_verifier import verify_oof_outbox
from scripts.r33_colab.verify_publish.publisher import (
    PublishConflictError,
    PublishReadbackMismatchError,
    PublishResult,
    PublishTransportError,
    open_gcs_bucket,
    publish_verified_outbox,
)

from .config import (
    AUTHORIZATION_SOURCE,
    MonthlyDirectConfig,
    MonthlyDirectError,
    RequestKind,
    TargetKind,
    redact_monthly_structure,
    redact_monthly_text,
    resolve_equivalence_table,
    validate_secrets_config_file,
    validate_target_and_cohort,
)
from .state import (
    atomic_write_bytes_0600,
    publish_receipt_path,
    read_monthly_state,
    read_saved_inputs_manifest,
    read_target_lock,
    run_dir_for,
    saved_inputs_dir,
    sha256_bytes_hex,
    utc_now_iso,
    write_monthly_state,
)


class _ReadOnlyStoreBlobProxy:
    """Strictly read-only blob adapter over a bucket or gcs_store for OOF prep/sequence derivation."""

    def __init__(self, *, name: str, bucket: Any | None = None, gcs_store: Any | None = None) -> None:
        self.name = name
        self._bucket = bucket
        self._gcs_store = gcs_store

    def exists(self) -> bool:
        if self._bucket is not None:
            return bool(self._bucket.blob(self.name).exists())
        if self._gcs_store is not None:
            return bool(self._gcs_store.exists(self.name))
        return False

    def download_as_bytes(self) -> bytes:
        if self._bucket is not None:
            return bytes(self._bucket.blob(self.name).download_as_bytes())
        if self._gcs_store is not None:
            read_bytes_fn = getattr(self._gcs_store, "read_bytes", None)
            if callable(read_bytes_fn):
                raw = read_bytes_fn(self.name)
                if raw is not None:
                    return bytes(raw)
            doc = self._gcs_store.read_json(self.name)
            if doc is not None:
                return json.dumps(doc, sort_keys=True).encode("utf-8")
        raise FileNotFoundError(self.name)

    def download_as_text(self, encoding: str = "utf-8") -> str:
        return self.download_as_bytes().decode(encoding)

    def upload_from_string(self, *args: Any, **kwargs: Any) -> Any:
        raise PermissionError("read_only_source_bucket_proxy")

    def upload_from_file(self, *args: Any, **kwargs: Any) -> Any:
        raise PermissionError("read_only_source_bucket_proxy")


class _ReadOnlySourceBucketProxy:
    """Strictly read-only bucket proxy passed to verify_oof_outbox for prep/sequence derivation (0 GCS writes)."""

    def __init__(self, *, bucket: Any | None = None, gcs_store: Any | None = None) -> None:
        self._bucket = bucket
        self._gcs_store = gcs_store

    def blob(self, name: str) -> _ReadOnlyStoreBlobProxy:
        return _ReadOnlyStoreBlobProxy(name=name, bucket=self._bucket, gcs_store=self._gcs_store)


class PublishVerificationError(MonthlyDirectError):
    """Raised when local verification, completeness check, or E1/F1-F4 invariant fails."""


class MonthlyPublishConflictError(PublishVerificationError, PublishConflictError):
    """Structured MonthlyDirectError + PublishConflictError with code='publish_remote_conflict' (SA #2 建議 5)."""


class MonthlyPublishReadbackMismatchError(PublishVerificationError, PublishReadbackMismatchError):
    """Structured MonthlyDirectError + PublishReadbackMismatchError with code='publish_readback_mismatch' (SA #2 建議 5)."""


@dataclass(frozen=True)
class MonthlyPublishResult:
    """Structured redacted result of `monthly_direct publish` (OOF or full-fit)."""

    ok: bool
    kind: RequestKind
    target: TargetKind
    shadow_prefix: str | None
    cohort_id: str
    run_key: str
    request_sha256: str
    producer_runtime: str
    gpu_type: str
    authorization_source: str
    dry_run: bool
    receipt_path: Path
    receipt_sha256: str
    publish_result: PublishResult
    discord_error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "kind": self.kind,
            "target": self.target,
            "shadow_prefix": self.shadow_prefix,
            "cohort_id": self.cohort_id,
            "run_key": self.run_key,
            "request_sha256": self.request_sha256,
            "producer_runtime": self.producer_runtime,
            "gpu_type": self.gpu_type,
            "authorization_source": self.authorization_source,
            "dry_run": self.dry_run,
            "receipt_path": str(self.receipt_path),
            "receipt_sha256": self.receipt_sha256,
            "publish_result": self.publish_result.to_dict(),
            "discord_error": self.discord_error,
        }


def _load_or_recover_saved_inputs(
    run_dir: Path,
    *,
    expected_request_sha256: str,
    request_gcs_path: str,
    gcs_store: Any | None,
) -> tuple[dict[str, Any], Path]:
    """F1: Load saved request.json & prep/manifest.json from run_dir, falling back to GCS + SHA check."""
    sdir = saved_inputs_dir(run_dir)
    sdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    saved_manifest = read_saved_inputs_manifest(run_dir) or {}

    req_file = sdir / "request.json"
    req_raw: bytes | None = None
    recovered_from_gcs = False
    if req_file.is_file():
        candidate = req_file.read_bytes()
        expected_bytes_sha = str(saved_manifest.get("saved_request_bytes_sha256") or "").strip().lower()
        if expected_bytes_sha and sha256_bytes_hex(candidate) != expected_bytes_sha:
            raise PublishVerificationError(
                "saved_request_bytes_corrupted",
                "Saved request.json sha256 does not match saved_inputs_manifest.json",
            )
        req_raw = candidate
    elif gcs_store is not None:
        read_bytes_fn = getattr(gcs_store, "read_bytes", None)
        if callable(read_bytes_fn):
            fetched = read_bytes_fn(request_gcs_path)
            if fetched is not None:
                req_raw = bytes(fetched)
        if req_raw is None:
            doc = gcs_store.read_json(request_gcs_path)
            if isinstance(doc, dict):
                req_raw = json.dumps(doc, sort_keys=True).encode("utf-8")
        recovered_from_gcs = req_raw is not None

    if req_raw is None:
        raise PublishVerificationError(
            "saved_request_missing",
            "Authorized request.json missing from saved dir and GCS fallback unavailable",
        )
    try:
        request_doc = json.loads(req_raw.decode("utf-8"))
    except Exception as exc:
        raise PublishVerificationError(
            "saved_request_invalid_json",
            f"Saved request.json is invalid JSON: {type(exc).__name__}",
        ) from None
    if not isinstance(request_doc, dict):
        raise PublishVerificationError("saved_request_not_object", "Saved request.json must be an object")

    computed_sha = compute_request_sha256(request_doc).lower()
    if computed_sha != expected_request_sha256.lower():
        raise PublishVerificationError(
            "saved_request_sha256_mismatch",
            "Recovered request.json canonical SHA-256 does not match frozen target_lock",
        )
    if recovered_from_gcs:
        atomic_write_bytes_0600(req_file, req_raw)

    # Ensure prep/manifest.json is present in saved_inputs_dir (for OOF verification).
    prep_prefix = str(request_doc.get("prep_gcs_prefix") or "").strip().rstrip("/")
    if prep_prefix:
        prep_rel = normalize_rel_path(f"{prep_prefix}/prep/manifest.json")
        prep_file = (sdir / prep_rel).resolve()
        if not prep_file.is_relative_to(sdir.resolve()):
            raise PublishVerificationError("saved_prep_path_traversal", f"Invalid prep path: {prep_rel}")
        expected_prep_sha = str(saved_manifest.get("prep_manifest_bytes_sha256") or "").strip().lower()
        if prep_file.is_file():
            if expected_prep_sha and sha256_bytes_hex(prep_file.read_bytes()) != expected_prep_sha:
                raise PublishVerificationError(
                    "saved_prep_manifest_corrupted",
                    "Saved prep/manifest.json sha256 does not match saved_inputs_manifest.json",
                )
        elif gcs_store is not None and gcs_store.exists(prep_rel):
            read_bytes_fn = getattr(gcs_store, "read_bytes", None)
            prep_raw: bytes | None = None
            if callable(read_bytes_fn):
                fetched = read_bytes_fn(prep_rel)
                if fetched is not None:
                    prep_raw = bytes(fetched)
            if prep_raw is None:
                pdoc = gcs_store.read_json(prep_rel)
                if isinstance(pdoc, dict):
                    prep_raw = json.dumps(pdoc, sort_keys=True).encode("utf-8")
            if prep_raw is not None:
                if expected_prep_sha and sha256_bytes_hex(prep_raw) != expected_prep_sha:
                    raise PublishVerificationError(
                        "gcs_prep_manifest_sha256_mismatch",
                        "Re-downloaded prep/manifest.json sha256 does not match saved pre-boot sha256",
                    )
                atomic_write_bytes_0600(prep_file, prep_raw)
    return request_doc, sdir


def check_oof_completeness(
    outbox_dir: Path,
    *,
    cohort_id: str,
    oof_request: Mapping[str, Any],
) -> None:
    """Explicitly verify EVERY requested model × window (families + challengers) is present in outbox."""
    families = [
        str(m).strip()
        for m in (oof_request.get("models") or oof_request.get("model_set") or ())
        if str(m).strip()
    ]
    challengers = [
        str(m).strip()
        for m in (oof_request.get("challenger_models") or oof_request.get("challengers") or ())
        if str(m).strip()
    ]
    raw_windows = oof_request.get("windows") or ()
    window_ids: list[int] = []
    for idx, item in enumerate(raw_windows):
        if isinstance(item, Mapping) and item.get("window_id") is not None:
            window_ids.append(int(item["window_id"]))
        elif isinstance(item, int):
            window_ids.append(int(item))
        else:
            window_ids.append(idx)
    window_ids = sorted(set(window_ids))

    manifest_path = outbox_dir / "walk_forward" / "oof_cohorts" / cohort_id / "manifest.json"
    if not manifest_path.is_file():
        raise PublishVerificationError(
            "oof_manifest_missing",
            f"OOF cohort manifest.json missing for cohort={cohort_id}",
        )
    try:
        manifest_doc = json.loads(manifest_path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise PublishVerificationError(
            "oof_manifest_unreadable",
            f"Failed to parse OOF manifest.json: {type(exc).__name__}",
        ) from None

    windows_by_id: dict[int, Mapping[str, Any]] = {}
    for w in manifest_doc.get("windows") or ():
        if isinstance(w, Mapping) and w.get("window_id") is not None:
            windows_by_id[int(w["window_id"])] = w

    missing_windows: list[str] = []
    missing_models: list[str] = []
    folds_root = outbox_dir / "walk_forward" / "oof_cohorts" / cohort_id / "folds"

    for wid in window_ids:
        fold_id = f"w{wid}"
        w_entry = windows_by_id.get(wid)
        if w_entry is None:
            missing_windows.append(fold_id)
            continue
        model_metrics = w_entry.get("model_metrics") if isinstance(w_entry.get("model_metrics"), Mapping) else {}
        for model_name in families:
            m_info = model_metrics.get(model_name)
            art_rel = (
                str(m_info.get("oof_artifact") or "").strip()
                if isinstance(m_info, Mapping)
                else ""
            )
            disk_path = (outbox_dir / art_rel) if art_rel else (folds_root / fold_id / f"{model_name}.npz")
            if not isinstance(m_info, Mapping) or not disk_path.is_file() or disk_path.stat().st_size <= 0:
                missing_models.append(f"{model_name}@{fold_id}")

        ch_metrics = (
            w_entry.get("challenger_metrics") if isinstance(w_entry.get("challenger_metrics"), Mapping) else {}
        )
        found_ch_by_name: dict[str, Mapping[str, Any]] = {}
        for slot, info in ch_metrics.items():
            if isinstance(info, Mapping):
                cname = str(info.get("model") or slot).strip()
                found_ch_by_name[cname] = info
                found_ch_by_name[str(slot)] = info
        for ch_name in challengers:
            c_info = found_ch_by_name.get(ch_name)
            art_rel = (
                str(c_info.get("oof_artifact") or "").strip()
                if isinstance(c_info, Mapping)
                else ""
            )
            disk_path = (outbox_dir / art_rel) if art_rel else None
            if (
                not isinstance(c_info, Mapping)
                or disk_path is None
                or not disk_path.is_file()
                or disk_path.stat().st_size <= 0
            ):
                missing_models.append(f"{ch_name}@{fold_id}")

    if missing_windows or missing_models:
        raise PublishVerificationError(
            "oof_incomplete_models_or_windows",
            f"OOF incomplete: missing_windows={missing_windows}, missing_models={missing_models}",
            details={"missing_windows": missing_windows, "missing_models": missing_models},
        )


def check_full_fit_completeness(
    outbox_dir: Path,
    *,
    cohort_id: str,
    full_fit_request: Mapping[str, Any],
) -> None:
    """Explicitly verify EVERY requested release_model artifact + metadata + terminal is present."""
    contract = full_fit_request.get("release_training_contract")
    expected_models = [
        str(m).strip()
        for m in (
            (contract.get("models") if isinstance(contract, Mapping) else None)
            or full_fit_request.get("promotion_eligible_models")
            or ()
        )
        if str(m).strip()
    ]
    run_id = str(full_fit_request.get("run_id") or "").strip()
    resume = full_fit_request.get("oof_lifecycle_resume")
    cutoff = (
        str(resume.get("knowledge_cutoff_date") or "").strip()[:10]
        if isinstance(resume, Mapping)
        else ""
    ) or str(full_fit_request.get("run_date") or "").strip()[:10]
    term_path = (
        outbox_dir
        / "walk_forward"
        / "oof_cohorts"
        / cohort_id
        / "full_fit"
        / f"{cutoff}.{run_id}.terminal.json"
    )
    if not term_path.is_file():
        raise PublishVerificationError(
            "full_fit_terminal_missing",
            f"Full-fit terminal payload missing: {term_path.name}",
        )
    try:
        term_doc = json.loads(term_path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise PublishVerificationError(
            "full_fit_terminal_unreadable",
            f"Failed to parse full-fit terminal payload: {type(exc).__name__}",
        ) from None

    stages = term_doc.get("stages") if isinstance(term_doc, Mapping) else {}
    regs: dict[str, Any] = {}
    if isinstance(stages, Mapping):
        tr = stages.get("train")
        lc = stages.get("artifact_lifecycle")
        if isinstance(tr, Mapping) and isinstance(tr.get("artifact_registrations"), Mapping):
            regs.update(tr["artifact_registrations"])
        if isinstance(lc, Mapping) and isinstance(lc.get("results"), Mapping):
            regs.update(lc["results"])
    ch_regs = term_doc.get("challenger_registrations") if isinstance(term_doc, Mapping) else None
    if isinstance(ch_regs, Mapping):
        regs.update(ch_regs)

    missing_models: list[str] = []
    for model_name in expected_models:
        entry = regs.get(model_name)
        if not isinstance(entry, Mapping):
            missing_models.append(model_name)
            continue
        art_rel = str(entry.get("artifact_path") or entry.get("gcs_path") or "").strip()
        meta_rel = str(entry.get("metadata_path") or "").strip()
        if (
            not art_rel
            or not meta_rel
            or not (outbox_dir / art_rel).is_file()
            or not (outbox_dir / meta_rel).is_file()
        ):
            missing_models.append(model_name)

    if missing_models:
        raise PublishVerificationError(
            "full_fit_incomplete_models",
            f"Full-fit incomplete: missing_models={missing_models}",
            details={"missing_models": missing_models},
        )


def _resolve_runtime_and_gpu_from_executor(
    vm_manifest: Mapping[str, Any],
    *,
    config_gpu_type: str,
) -> tuple[str, str]:
    """F4: Determine producer_runtime & gpu_type strictly from executor's vm_sha256_manifest.json + config."""
    eff_gpu = str(config_gpu_type or "").strip().upper()
    if eff_gpu not in {"A100", "L4"}:
        raise PublishVerificationError("invalid_config_gpu_type", f"Unsupported config gpu_type: {eff_gpu!r}")
    expected_runtime = f"colab-{eff_gpu.lower()}"
    vm_runtime = str(vm_manifest.get("producer_runtime") or "").strip()
    if not vm_runtime:
        raise PublishVerificationError(
            "vm_manifest_producer_runtime_missing",
            "Executor vm_sha256_manifest.json missing producer_runtime",
        )
    if vm_runtime != expected_runtime:
        raise PublishVerificationError(
            "executor_runtime_gpu_mismatch",
            f"Executor vm_sha256_manifest.json producer_runtime ({vm_runtime!r}) != expected ({expected_runtime!r}) for gpu_type={eff_gpu}",
            details={"vm_runtime": vm_runtime, "expected_runtime": expected_runtime, "gpu_type": eff_gpu},
        )
    return vm_runtime, eff_gpu


def _resolve_deterministic_execution_meta(
    run_dir: Path,
    *,
    config: MonthlyDirectConfig,
    producer_runtime: str,
    gpu_type: str,
    prior_fixed_receipt: Mapping[str, Any] | None,
    equivalence_source: str | None = None,
    equivalence_table_sha256: str | None = None,
    elapsed_s_override: float | None = None,
    cu_delta_override: float | None = None,
) -> ExecutionMetadata:
    """Resolve deterministic ExecutionMetadata from F2 fixed receipt or immutable run.json + session_state.json."""
    run_json: dict[str, Any] = {}
    run_json_path = run_dir / "run.json"
    if run_json_path.is_file():
        try:
            loaded = json.loads(run_json_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                run_json = loaded
        except Exception:
            pass

    session_state: dict[str, Any] = {}
    state_path = run_dir / "session_state.json"
    if state_path.is_file():
        try:
            loaded = json.loads(state_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                session_state = loaded
        except Exception:
            pass

    lock_sha = str(
        (prior_fixed_receipt or {}).get("lock_sha256")
        or run_json.get("lock_sha256")
        or config.lock_sha256
        or ""
    ).strip().lower()
    code_tar_sha = str(
        (prior_fixed_receipt or {}).get("code_tar_sha256")
        or run_json.get("code_tar_sha256")
        or ""
    ).strip().lower()
    shim_sha = str(
        (prior_fixed_receipt or {}).get("shim_sha256")
        or run_json.get("shim_sha256")
        or config.shim_sha256
        or ""
    ).strip().lower()

    if prior_fixed_receipt is not None and prior_fixed_receipt.get("elapsed_s") is not None:
        elapsed_s = float(prior_fixed_receipt["elapsed_s"])
    elif elapsed_s_override is not None:
        elapsed_s = float(elapsed_s_override)
    elif session_state.get("total_elapsed_s") is not None:
        elapsed_s = float(session_state["total_elapsed_s"])
    elif run_json.get("elapsed_s") is not None:
        elapsed_s = float(run_json["elapsed_s"])
    else:
        # Sum completed session wall_seconds if recorded in session_state.json.
        sessions = session_state.get("sessions")
        if isinstance(sessions, list) and sessions:
            elapsed_s = round(
                sum(float(s.get("wall_seconds") or s.get("elapsed_s") or 0.0) for s in sessions if isinstance(s, Mapping)),
                3,
            )
        else:
            elapsed_s = 0.0

    if prior_fixed_receipt is not None and prior_fixed_receipt.get("cu_delta") is not None:
        cu_delta = float(prior_fixed_receipt["cu_delta"])
    elif cu_delta_override is not None:
        cu_delta = float(cu_delta_override)
    elif session_state.get("cumulative_cu") is not None:
        cu_delta = float(session_state["cumulative_cu"])
    elif run_json.get("cu_delta") is not None:
        cu_delta = float(run_json["cu_delta"])
    else:
        cu_delta = 0.0

    eff_equiv_source = (
        equivalence_source
        if equivalence_source is not None
        else (prior_fixed_receipt or {}).get("equivalence_source")
    )
    eff_equiv_sha = (
        equivalence_table_sha256
        if equivalence_table_sha256 is not None
        else (prior_fixed_receipt or {}).get("equivalence_table_sha256")
    )

    return ExecutionMetadata(
        lock_sha256=lock_sha,
        code_tar_sha256=code_tar_sha,
        shim_sha256=shim_sha,
        elapsed_s=elapsed_s,
        cu_delta=cu_delta,
        producer_runtime=producer_runtime,
        gpu_type=gpu_type,
        authorization_source=AUTHORIZATION_SOURCE,
        equivalence_source=str(eff_equiv_source) if eff_equiv_source else None,
        equivalence_table_sha256=str(eff_equiv_sha).lower() if eff_equiv_sha else None,
    )


def _send_publish_failure_discord(
    config: MonthlyDirectConfig,
    *,
    run_dir: Path | None,
    run_key: str,
    cohort_id: str,
    kind: str,
    target: str,
    error_code: str,
    error_text: str,
    discord_notifier: DiscordNotifier | None,
    bucket_names: tuple[str, ...],
    extra_secrets: tuple[str, ...],
    now_utc: datetime,
) -> None:
    """SA #2 建議 5: Always send a redacted Discord alert on publish failure (never mask root error)."""
    safe_err = redact_monthly_text(
        error_text,
        extra_secrets=extra_secrets,
        bucket_names=bucket_names,
    )
    msg = redact_monthly_text(
        f"[R33 Monthly Direct] Publish 失敗（code=`{error_code}` / kind=`{kind}` / target=`{target}` / "
        f"cohort=`{cohort_id}` / run_key=`{run_key}`）：{safe_err}。",
        extra_secrets=extra_secrets,
        bucket_names=bucket_names,
    )
    notifier = discord_notifier
    if notifier is None:
        try:
            notifier = FileDiscordNotifier(
                secrets_config_path=config.secrets_config_path,
                bucket_names=bucket_names,
                timeout_seconds=5.0,
            )
        except Exception:
            notifier = None
    discord_err: str | None = None
    if notifier is not None:
        try:
            notifier.send_message(msg)
        except Exception as exc:
            discord_err = redact_monthly_text(
                f"discord_send_failed:{type(exc).__name__}:{exc}",
                extra_secrets=extra_secrets,
                bucket_names=bucket_names,
            )
    if run_dir is not None and run_dir.is_dir():
        try:
            mstate = read_monthly_state(run_dir)
            if isinstance(mstate, dict):
                mstate["publish_last_error"] = f"{error_code}:{safe_err}"
                if discord_err is not None:
                    mstate["discord_last_error"] = discord_err
                write_monthly_state(run_dir, mstate, now_utc=now_utc)
        except Exception:
            pass


def run_publish(
    config: MonthlyDirectConfig,
    *,
    run_key: str,
    upload: bool = False,
    manual_shadow_prefix: str | None = None,
    requested_target: str | None = None,
    gcs_store: Any | None = None,
    bucket: Any | None = None,
    discord_notifier: DiscordNotifier | None = None,
    expected_rows_per_family: int | None = None,
    elapsed_s_override: float | None = None,
    cu_delta_override: float | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> MonthlyPublishResult:
    """Verify OOF or full-fit outbox and (only with upload=True) write-once publish with readback (F1-F4, SA #2/#4)."""
    eff_now_fn = now_fn or (lambda: datetime.now(timezone.utc))
    rdir: Path | None = None
    cohort_id = ""
    kind_label = "unknown"
    target_label = str(requested_target or "unknown")
    bucket_names: tuple[str, ...] = ()
    extra_secrets: tuple[str, ...] = ()

    try:
        # E1: Reject any manual --shadow-prefix on publish!
        if manual_shadow_prefix is not None and str(manual_shadow_prefix).strip():
            raise PublishVerificationError(
                "manual_shadow_prefix_forbidden",
                "publish does not accept --shadow-prefix; target is read strictly from frozen target_lock.json",
            )

        rdir = run_dir_for(config.runs_root, run_key)
        if not rdir.is_dir():
            raise PublishVerificationError("run_dir_missing", f"Run directory does not exist for run_key={run_key}")

        # E1: Read frozen target_lock.json — NEVER allow switching target at publish time!
        tlock = read_target_lock(rdir)
        if tlock is None:
            raise PublishVerificationError(
                "target_lock_missing",
                f"Frozen target_lock.json missing in run_dir for run_key={run_key}; refusing to publish",
            )
        frozen_target_raw = str(tlock.get("target") or "").strip().lower()
        cohort_id = str(tlock.get("cohort_id") or "").strip()
        kind_raw = str(tlock.get("request_kind") or "").strip().lower()
        expected_req_sha = str(tlock.get("request_sha256") or "").strip().lower()
        request_gcs_path = str(tlock.get("request_path") or "").strip()
        frozen_shadow_prefix = tlock.get("shadow_prefix")
        locked_runs_root = str(tlock.get("runs_root") or "").strip()
        target_label = frozen_target_raw or target_label

        if kind_raw not in {"oof", "full_fit"}:
            raise PublishVerificationError("target_lock_invalid_kind", f"Invalid locked kind: {kind_raw!r}")
        kind: RequestKind = kind_raw  # type: ignore[assignment]
        kind_label = kind

        if requested_target is not None and str(requested_target).strip().lower() != frozen_target_raw:
            raise PublishVerificationError(
                "target_switch_forbidden",
                f"Cannot switch publish target from frozen {frozen_target_raw!r} to {requested_target!r}",
            )

        # Validate target + cohort_id boundary (formal rejects shadow-, shadow requires shadow-).
        target, expected_shadow_prefix = validate_target_and_cohort(
            target=frozen_target_raw,
            cohort_id=cohort_id,
        )
        target_label = target
        if frozen_shadow_prefix != expected_shadow_prefix:
            raise PublishVerificationError(
                "target_lock_shadow_prefix_mismatch",
                "Frozen target_lock shadow_prefix is inconsistent with cohort_id",
            )
        if locked_runs_root and Path(locked_runs_root).resolve() != Path(config.runs_root).resolve():
            raise PublishVerificationError(
                "target_lock_runs_root_mismatch",
                "Run directory was created under a different runs_root (refusing cross-root formal/shadow publish)",
            )

        # CR r2 Suggestion 6: Shadow publish omitting --equivalence-table when prior receipt/state
        # used a shadow override (or official table missing) MUST give an explicit error code instead
        # of falling through to opaque `fixed_publish_receipt_diverged`!
        fixed_receipt_file_pre = publish_receipt_path(rdir)
        prior_equiv_source: str | None = None
        if fixed_receipt_file_pre.is_file():
            try:
                pre_doc = json.loads(fixed_receipt_file_pre.read_text(encoding="utf-8"))
                if isinstance(pre_doc, Mapping):
                    prior_equiv_source = str(pre_doc.get("equivalence_source") or "").strip() or None
            except Exception:
                pass
        if prior_equiv_source is None:
            mstate_pre = read_monthly_state(rdir)
            if isinstance(mstate_pre, Mapping):
                prior_equiv_source = str(mstate_pre.get("equivalence_source") or "").strip() or None
        if target == "shadow" and config.equivalence_table_path is None and prior_equiv_source == "shadow_override":
            raise PublishVerificationError(
                "shadow_publish_missing_equivalence_table",
                "Shadow publish requires --equivalence-table matching the prior shadow_override table",
            )

        # SA #4: Reject --equivalence-table in formal mode; stamp source & SHA-256 into receipt!
        try:
            _, equiv_source, equiv_sha256 = resolve_equivalence_table(config, target=target)
        except MonthlyDirectError as exc:
            if target == "shadow" and config.equivalence_table_path is None and exc.code == "equivalence_table_missing":
                raise PublishVerificationError(
                    "shadow_publish_missing_equivalence_table",
                    "Shadow publish requires --equivalence-table (no official equivalence table found and --equivalence-table omitted)",
                ) from None
            raise

        # B3: Validate secrets config & obtain redaction handles.
        secrets_cfg = validate_secrets_config_file(
            config.secrets_config_path,
            repo_root=config.repo_root,
        )
        bucket_name = secrets_cfg.gcs_models_bucket
        bucket_names = (bucket_name,)
        extra_secrets = tuple(
            s for s in (secrets_cfg.discord_webhook_url, secrets_cfg.colab_public_api_quota_project) if s
        )

        # F1: Load saved request.json & prep/manifest.json (with verified GCS fallback if missing).
        request_doc, staged_dir = _load_or_recover_saved_inputs(
            rdir,
            expected_request_sha256=expected_req_sha,
            request_gcs_path=request_gcs_path,
            gcs_store=gcs_store,
        )

        # Locate outbox & executor-written vm_sha256_manifest.json.
        outbox_dir = rdir / "outbox"
        if not outbox_dir.is_dir():
            raise PublishVerificationError("outbox_dir_missing", "Local outbox directory is missing")

        vm_manifest_path = rdir / "vm_sha256_manifest.json"
        if not vm_manifest_path.is_file():
            raise PublishVerificationError(
                "vm_sha256_manifest_missing",
                "Executor vm_sha256_manifest.json is missing from run_dir",
            )
        try:
            vm_manifest = json.loads(vm_manifest_path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise PublishVerificationError(
                "vm_sha256_manifest_invalid",
                f"Failed to parse vm_sha256_manifest.json: {type(exc).__name__}",
            ) from None
        if not isinstance(vm_manifest, dict):
            raise PublishVerificationError("vm_sha256_manifest_invalid", "vm_sha256_manifest.json must be an object")

        # F4: Determine producer_runtime & gpu_type strictly from executor's vm_sha256_manifest + config.
        producer_runtime, gpu_type = _resolve_runtime_and_gpu_from_executor(
            vm_manifest,
            config_gpu_type=config.gpu_type,
        )

        # Explicit completeness check listing exact missing models / windows before full verification.
        if kind == "oof":
            check_oof_completeness(outbox_dir, cohort_id=cohort_id, oof_request=request_doc)
        else:
            check_full_fit_completeness(outbox_dir, cohort_id=cohort_id, full_fit_request=request_doc)

        # F2: Check if immutable canonical receipt file already exists from a prior publish attempt.
        fixed_receipt_file = publish_receipt_path(rdir)
        prior_receipt_bytes: bytes | None = None
        prior_receipt_doc: dict[str, Any] | None = None
        if fixed_receipt_file.is_file():
            prior_receipt_bytes = fixed_receipt_file.read_bytes()
            try:
                loaded_r = json.loads(prior_receipt_bytes.decode("utf-8"))
                if isinstance(loaded_r, dict):
                    prior_receipt_doc = loaded_r
            except Exception as exc:
                raise PublishVerificationError(
                    "fixed_publish_receipt_corrupted",
                    f"Existing fixed publish receipt is invalid JSON: {type(exc).__name__}",
                ) from None

        exec_meta = _resolve_deterministic_execution_meta(
            rdir,
            config=config,
            producer_runtime=producer_runtime,
            gpu_type=gpu_type,
            prior_fixed_receipt=prior_receipt_doc,
            equivalence_source=equiv_source,
            equivalence_table_sha256=equiv_sha256,
            elapsed_s_override=elapsed_s_override,
            cu_delta_override=cu_delta_override,
        )

        # Determine producer_source_sha from run.json or config or request.
        code_tar_commit_sha = str(config.producer_source_sha or "").strip().lower()
        if not code_tar_commit_sha:
            run_json_path = rdir / "run.json"
            if run_json_path.is_file():
                try:
                    rj = json.loads(run_json_path.read_text(encoding="utf-8"))
                    code_tar_commit_sha = str(rj.get("producer_source_sha") or "").strip().lower()
                except Exception:
                    pass
        if not code_tar_commit_sha:
            code_tar_commit_sha = str(request_doc.get("producer_source_sha") or "").strip().lower()
        if not code_tar_commit_sha and kind == "full_fit":
            contract = request_doc.get("release_training_contract")
            if isinstance(contract, Mapping):
                code_tar_commit_sha = str(contract.get("producer_source_sha") or "").strip().lower()

        # Run real verify_publish verifier (calls real ml-controller validators!).
        # Card #1066 Item 6/7: Provide a strictly read-only source bucket proxy (never writes to GCS)
        # so verify_oof_outbox can derive expected prep & sequence rows even after stage/inputs cleanup.
        source_bucket_proxy = (
            _ReadOnlySourceBucketProxy(bucket=bucket, gcs_store=gcs_store)
            if (bucket is not None or gcs_store is not None)
            else None
        )
        try:
            if kind == "oof":
                verified: Any = verify_oof_outbox(
                    outbox_dir=outbox_dir,
                    oof_request=request_doc,
                    expected_request_sha256=expected_req_sha,
                    vm_sha256_manifest=vm_manifest,
                    code_tar_commit_sha=code_tar_commit_sha,
                    execution_meta=exec_meta,
                    expected_producer_source_sha=code_tar_commit_sha,
                    expected_producer_runtime=producer_runtime,
                    expected_rows_per_family=expected_rows_per_family,
                    staged_inputs_dir=staged_dir,
                    source_bucket=source_bucket_proxy,
                    repo_root=config.repo_root,
                )
            else:
                verified = verify_full_fit_outbox(
                    outbox_dir=outbox_dir,
                    full_fit_request=request_doc,
                    expected_request_sha256=expected_req_sha,
                    vm_sha256_manifest=vm_manifest,
                    execution_meta=exec_meta,
                    code_tar_commit_sha=code_tar_commit_sha,
                    expected_producer_runtime=producer_runtime,
                    expected_gpu_type=gpu_type,
                    staged_inputs_dir=staged_dir,
                    repo_root=config.repo_root,
                )
        except VerificationError as exc:
            raise PublishVerificationError(exc.code, str(exc), details=exc.details) from None

        # Verify provenance fields in canonical receipt (SPEC §授權檔 + SA #4).
        if verified.execution_receipt.get("authorization_source") != AUTHORIZATION_SOURCE:
            raise PublishVerificationError(
                "receipt_authorization_source_invalid",
                f"Receipt authorization_source must equal {AUTHORIZATION_SOURCE!r}",
            )
        if verified.execution_receipt.get("gpu_type") != gpu_type:
            raise PublishVerificationError(
                "receipt_gpu_type_mismatch",
                f"Receipt gpu_type ({verified.execution_receipt.get('gpu_type')!r}) != {gpu_type!r}",
            )
        if verified.execution_receipt.get("producer_runtime") != producer_runtime:
            raise PublishVerificationError(
                "receipt_producer_runtime_mismatch",
                f"Receipt producer_runtime ({verified.execution_receipt.get('producer_runtime')!r}) != {producer_runtime!r}",
            )
        if verified.execution_receipt.get("equivalence_source") != equiv_source:
            raise PublishVerificationError(
                "receipt_equivalence_source_mismatch",
                f"Receipt equivalence_source ({verified.execution_receipt.get('equivalence_source')!r}) != {equiv_source!r}",
            )
        if verified.execution_receipt.get("equivalence_table_sha256") != equiv_sha256:
            raise PublishVerificationError(
                "receipt_equivalence_table_sha256_mismatch",
                "Receipt equivalence_table_sha256 does not match resolved equivalence table",
            )

        # F2: Persist immutable canonical receipt bytes on first publish; verify exact equality on retry.
        canonical_receipt_bytes = serialize_execution_receipt(
            verified.execution_receipt,
            bucket_name_to_redact=bucket_name,
        )
        receipt_sha = sha256_bytes(canonical_receipt_bytes)
        if prior_receipt_bytes is not None:
            if prior_receipt_bytes != canonical_receipt_bytes:
                raise PublishVerificationError(
                    "fixed_publish_receipt_diverged",
                    "Re-verified execution_receipt bytes differ from fixed first-publish receipt; halting fail-closed",
                    details={
                        "saved_sha256": sha256_bytes(prior_receipt_bytes),
                        "new_sha256": receipt_sha,
                    },
                )
        else:
            atomic_write_bytes_0600(fixed_receipt_file, canonical_receipt_bytes)

        # F3: Publish (dry-run by default; live write-once + per-object readback SHA + commit-last when upload=True).
        eff_bucket = bucket
        if upload and eff_bucket is None:
            eff_bucket = open_gcs_bucket(bucket_name)

        try:
            pub_result = publish_verified_outbox(
                verified,
                bucket=eff_bucket,
                upload=upload,
                shadow_prefix=expected_shadow_prefix,
                bucket_name_for_redaction=bucket_name,
                verify_readback=True,
            )
        except PublishConflictError as exc:
            raise MonthlyPublishConflictError(
                "publish_remote_conflict",
                f"gcs_write_once_sha256_conflict: {exc}",
                details=exc.details,
            ) from None
        except PublishReadbackMismatchError as exc:
            raise MonthlyPublishReadbackMismatchError(
                "publish_readback_mismatch",
                f"gcs_post_upload_readback_sha256_mismatch: {exc}",
                details=exc.details,
            ) from None
        except PublishTransportError as exc:
            raise PublishVerificationError(
                "publish_transport_error",
                str(exc),
            ) from None
        except VerificationError as exc:
            raise PublishVerificationError(exc.code, str(exc), details=exc.details) from None

        # Extra defense-in-depth E1 assertion on planned targets.
        if target == "shadow":
            for tpath in pub_result.planned_targets:
                if tpath.startswith("walk_forward/oof_cohorts/"):
                    raise PublishVerificationError(
                        "shadow_publish_formal_path_collision",
                        f"Shadow publish target hit formal prefix: {tpath}",
                    )

        discord_err: str | None = None
        if upload:
            mstate = read_monthly_state(rdir) or {}
            mstate["phase"] = "published"
            mstate["published_at"] = utc_now_iso(eff_now_fn())
            mstate["published_commit_target"] = pub_result.final_commit_target
            mstate["published_receipt_target"] = pub_result.execution_receipt_target
            mstate["published_receipt_sha256"] = receipt_sha
            mstate["equivalence_source"] = equiv_source
            mstate["equivalence_table_sha256"] = equiv_sha256

            notifier = discord_notifier
            if notifier is None:
                notifier = FileDiscordNotifier(
                    secrets_config_path=config.secrets_config_path,
                    bucket_names=bucket_names,
                )
            pub_msg = redact_monthly_text(
                f"[R33 Monthly Direct] Publish 完成並通過讀回驗證（{kind} / target=`{target}` / "
                f"cohort=`{cohort_id}` / run_key=`{run_key}` / "
                f"uploaded={len(pub_result.uploaded_targets)} / skipped={len(pub_result.skipped_identical_targets)} / "
                f"gpu={gpu_type} / runtime={producer_runtime}）。",
                extra_secrets=extra_secrets,
                bucket_names=bucket_names,
            )
            try:
                notifier.send_message(pub_msg)
                mstate["discord_last_error"] = None
            except Exception as exc:
                discord_err = redact_monthly_text(
                    f"discord_send_failed:{type(exc).__name__}:{exc}",
                    extra_secrets=extra_secrets,
                    bucket_names=bucket_names,
                )
                mstate["discord_last_error"] = discord_err
            write_monthly_state(rdir, mstate, now_utc=eff_now_fn())

        return MonthlyPublishResult(
            ok=discord_err is None,
            kind=kind,
            target=target,
            shadow_prefix=expected_shadow_prefix,
            cohort_id=cohort_id,
            run_key=run_key,
            request_sha256=expected_req_sha,
            producer_runtime=producer_runtime,
            gpu_type=gpu_type,
            authorization_source=AUTHORIZATION_SOURCE,
            dry_run=not upload,
            receipt_path=fixed_receipt_file,
            receipt_sha256=receipt_sha,
            publish_result=pub_result,
            discord_error=discord_err,
        )
    except MonthlyDirectError as exc:
        _send_publish_failure_discord(
            config,
            run_dir=rdir,
            run_key=run_key,
            cohort_id=cohort_id,
            kind=kind_label,
            target=target_label,
            error_code=exc.code,
            error_text=str(exc),
            discord_notifier=discord_notifier,
            bucket_names=bucket_names,
            extra_secrets=extra_secrets,
            now_utc=eff_now_fn().astimezone(timezone.utc),
        )
        raise
    except Exception as exc:
        _send_publish_failure_discord(
            config,
            run_dir=rdir,
            run_key=run_key,
            cohort_id=cohort_id,
            kind=kind_label,
            target=target_label,
            error_code="publish_failed",
            error_text=f"{type(exc).__name__}:{exc}",
            discord_notifier=discord_notifier,
            bucket_names=bucket_names,
            extra_secrets=extra_secrets,
            now_utc=eff_now_fn().astimezone(timezone.utc),
        )
        raise PublishVerificationError("publish_failed", f"{type(exc).__name__}:{exc}") from None
