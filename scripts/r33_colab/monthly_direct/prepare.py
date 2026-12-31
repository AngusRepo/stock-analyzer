"""Zero-CU input staging (`prepare`) with progress status (B6) and durable saved inputs (F1).

Implements SPEC §審查後修正 #4 & #7 + REVIEW.md B6 & F1:
- Downloads and SHA-256 verifies all planned stage inputs BEFORE asking Wei for authorization.
- Writes `prepare_status.json` throughout download progress (`preparing` -> `prepared` / `failed`).
- Saves durable copies of `request.json` and `prep/manifest.json` + their SHA-256s under
  `<run_dir>/monthly_direct_saved/` (outside `stage/inputs/` so worker cleanup never removes them!).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import time
from typing import Any, Callable

from scripts.r33_colab.poller.c3_adapter import (
    STAGE_MANIFEST_SCHEMA_VERSION,
    atomic_write_json_0600,
    plan_stage_objects_for_request,
)
from scripts.r33_colab.poller.poller import compute_request_sha256

from .config import (
    MonthlyDirectConfig,
    MonthlyDirectError,
    RequestKind,
    TargetKind,
    validate_target_and_cohort,
)
from .preflight import load_and_verify_request
from .state import (
    SAVED_INPUTS_SCHEMA,
    atomic_write_bytes_0600,
    ensure_private_run_dir,
    saved_inputs_dir,
    saved_inputs_manifest_path,
    sha256_bytes_hex,
    utc_now_iso,
    write_or_verify_target_lock,
    write_prepare_status,
)

_CHUNK_BYTES = 1024 * 1024


@dataclass(frozen=True)
class PrepareResult:
    """Result of zero-CU `monthly_direct prepare`."""

    ok: bool
    cohort_id: str
    kind: RequestKind
    target: TargetKind
    shadow_prefix: str | None
    run_key: str
    request_sha256: str
    run_dir: Path
    staged_file_count: int
    saved_request_path: Path
    saved_prep_manifest_path: Path | None
    stage_manifest_path: Path

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "cohort_id": self.cohort_id,
            "kind": self.kind,
            "target": self.target,
            "shadow_prefix": self.shadow_prefix,
            "run_key": self.run_key,
            "request_sha256": self.request_sha256,
            "run_dir": str(self.run_dir),
            "staged_file_count": self.staged_file_count,
            "saved_request_path": str(self.saved_request_path),
            "saved_prep_manifest_path": (
                str(self.saved_prep_manifest_path) if self.saved_prep_manifest_path else None
            ),
            "stage_manifest_path": str(self.stage_manifest_path),
        }


def _read_gcs_bytes(gcs_store: Any, gcs_path: str) -> bytes:
    read_bytes_fn = getattr(gcs_store, "read_bytes", None)
    if callable(read_bytes_fn):
        raw = read_bytes_fn(gcs_path)
        if raw is None:
            raise MonthlyDirectError("gcs_object_missing", f"GCS object missing: {gcs_path}")
        return bytes(raw)
    doc = gcs_store.read_json(gcs_path)
    if doc is None:
        raise MonthlyDirectError("gcs_object_missing", f"GCS object missing: {gcs_path}")
    return json.dumps(doc, sort_keys=True).encode("utf-8")


def _download_and_hash(
    gcs_store: Any,
    gcs_path: str,
    dest: Path,
    *,
    max_attempts: int = 3,
    retry_backoff_s: float = 0.05,
) -> str:
    dest.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    download_to_path_fn = getattr(gcs_store, "download_to_path", None)
    attempts_limit = max(1, int(max_attempts))
    backoff_base = max(0.0, float(retry_backoff_s))
    for attempt in range(1, attempts_limit + 1):
        if callable(download_to_path_fn):
            tmp = dest.parent / f".{dest.name}.tmp"
            try:
                ok = bool(download_to_path_fn(gcs_path, tmp))
                if not ok:
                    raise MonthlyDirectError("gcs_object_missing", f"GCS object missing: {gcs_path}")
                os.chmod(tmp, 0o600)
                hasher = hashlib.sha256()
                with tmp.open("rb") as fh:
                    while True:
                        chunk = fh.read(_CHUNK_BYTES)
                        if not chunk:
                            break
                        hasher.update(chunk)
                    os.fsync(fh.fileno())
                os.replace(tmp, dest)
                os.chmod(dest, 0o600)
                return hasher.hexdigest()
            except MonthlyDirectError:
                if tmp.exists():
                    tmp.unlink(missing_ok=True)
                raise
            except Exception:
                if tmp.exists():
                    tmp.unlink(missing_ok=True)
                if attempt >= attempts_limit:
                    raise
                if backoff_base > 0:
                    time.sleep(backoff_base * attempt)
        else:
            try:
                raw = _read_gcs_bytes(gcs_store, gcs_path)
                digest = sha256_bytes_hex(raw)
                atomic_write_bytes_0600(dest, raw)
                return digest
            except MonthlyDirectError:
                raise
            except Exception:
                if attempt >= attempts_limit:
                    raise
                if backoff_base > 0:
                    time.sleep(backoff_base * attempt)
    raise MonthlyDirectError("gcs_download_failed", f"GCS download failed: {gcs_path}")


def run_prepare(
    config: MonthlyDirectConfig,
    *,
    gcs_store: Any,
    cohort_id: str,
    kind: RequestKind,
    target: TargetKind = "formal",
    manual_shadow_prefix: str | None = None,
    request_path_override: str | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> PrepareResult:
    """Download & SHA-verify prep inputs (0 CU), write progress status (B6), and save durable F1 copies."""
    eff_now_fn = now_fn or (lambda: datetime.now(timezone.utc))
    validated_target, shadow_prefix = validate_target_and_cohort(
        target=target,
        cohort_id=cohort_id,
        manual_shadow_prefix=manual_shadow_prefix,
    )
    loaded = load_and_verify_request(
        gcs_store,
        cohort_id=cohort_id,
        kind=kind,
        cohorts_prefix=config.cohorts_prefix,
        request_path_override=request_path_override,
    )
    request = loaded.request
    rdir = ensure_private_run_dir(config.runs_root, request.run_key)

    # Freeze target_lock.json so shadow/formal can never be mixed for this run_dir (E1).
    write_or_verify_target_lock(
        rdir,
        target=validated_target,
        cohort_id=request.cohort_id,
        run_key=request.run_key,
        request_kind=kind,
        request_sha256=request.request_sha256,
        request_path=request.request_path,
        now_utc=eff_now_fn(),
    )

    planned, stage_errs = plan_stage_objects_for_request(request, gcs_store)
    if stage_errs:
        write_prepare_status(
            rdir,
            {
                "stage": "failed",
                "cohort_id": request.cohort_id,
                "run_key": request.run_key,
                "kind": kind,
                "target": validated_target,
                "detail": f"stage_plan_failed:{','.join(stage_errs)}",
                "downloaded_count": 0,
                "total_count": 0,
            },
            now_utc=eff_now_fn(),
        )
        raise MonthlyDirectError("prepare_stage_plan_failed", f"Stage planning failed: {stage_errs}")

    # B6: Write preparing status BEFORE downloading.
    write_prepare_status(
        rdir,
        {
            "stage": "preparing",
            "cohort_id": request.cohort_id,
            "run_key": request.run_key,
            "kind": kind,
            "target": validated_target,
            "downloaded_count": 0,
            "total_count": len(planned),
            "detail": "downloading_stage_inputs",
        },
        now_utc=eff_now_fn(),
    )

    inputs_root = (rdir / "stage" / "inputs").resolve()
    inputs_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    manifest_items: list[dict[str, Any]] = []
    downloaded_by_gcs: dict[str, tuple[Path, str]] = {}

    try:
        for idx, obj in enumerate(planned, start=1):
            dest_path = (inputs_root / obj.rel_path).resolve()
            if not dest_path.is_relative_to(inputs_root):
                raise MonthlyDirectError("stage_path_traversal_rejected", f"Invalid rel_path: {obj.rel_path}")
            if obj.gcs_path in downloaded_by_gcs:
                src_path, digest = downloaded_by_gcs[obj.gcs_path]
                if src_path != dest_path:
                    atomic_write_bytes_0600(dest_path, src_path.read_bytes())
            else:
                digest = _download_and_hash(gcs_store, obj.gcs_path, dest_path)
                downloaded_by_gcs[obj.gcs_path] = (dest_path, digest)

            manifest_items.append(
                {
                    "rel_path": obj.rel_path,
                    "gcs_path": obj.gcs_path,
                    "local_path": str(dest_path),
                    "sha256": digest,
                    "category": obj.category,
                    "cohort_id": request.cohort_id,
                }
            )
            # B6: Progress update throughout download.
            write_prepare_status(
                rdir,
                {
                    "stage": "preparing",
                    "cohort_id": request.cohort_id,
                    "run_key": request.run_key,
                    "kind": kind,
                    "target": validated_target,
                    "downloaded_count": idx,
                    "total_count": len(planned),
                    "last_rel_path": obj.rel_path,
                    "detail": f"downloaded_{idx}_of_{len(planned)}",
                },
                now_utc=eff_now_fn(),
            )

        # Save stage manifest under run_dir for reuse & audit.
        stage_manifest_path = rdir / "prepared_stage_items_manifest.json"
        atomic_write_json_0600(
            stage_manifest_path,
            {
                "schema_version": STAGE_MANIFEST_SCHEMA_VERSION,
                "cohort_id": request.cohort_id,
                "run_key": request.run_key,
                "request_kind": kind,
                "request_path": request.request_path,
                "request_sha256": request.request_sha256,
                "generated_at": utc_now_iso(eff_now_fn()),
                "items": manifest_items,
            },
        )

        # F1: Save durable copies of request.json + prep/manifest.json outside stage/inputs/.
        saved_root = saved_inputs_dir(rdir)
        saved_root.mkdir(parents=True, exist_ok=True, mode=0o700)

        req_raw = _read_gcs_bytes(gcs_store, request.request_path)
        req_parsed = json.loads(req_raw.decode("utf-8"))
        if compute_request_sha256(req_parsed).lower() != request.request_sha256.lower():
            raise MonthlyDirectError(
                "saved_request_sha256_mismatch",
                "Downloaded request.json digest disagrees with verified request_sha256",
            )
        saved_req_path = saved_root / "request.json"
        atomic_write_bytes_0600(saved_req_path, req_raw)
        saved_req_bytes_sha = sha256_bytes_hex(req_raw)

        saved_prep_path: Path | None = None
        saved_prep_rel: str | None = None
        saved_prep_sha: str | None = None
        prep_gcs_prefix = str(request.payload.get("prep_gcs_prefix") or "").strip().rstrip("/")
        if prep_gcs_prefix:
            prep_rel = f"{prep_gcs_prefix}/prep/manifest.json"
            if gcs_store.exists(prep_rel):
                prep_raw = _read_gcs_bytes(gcs_store, prep_rel)
                saved_prep_sha = sha256_bytes_hex(prep_raw)
                saved_prep_path = (saved_root / prep_rel).resolve()
                if not saved_prep_path.is_relative_to(saved_root.resolve()):
                    raise MonthlyDirectError("saved_prep_path_traversal", f"Invalid prep path: {prep_rel}")
                atomic_write_bytes_0600(saved_prep_path, prep_raw)
                saved_prep_rel = prep_rel

        dispatch_requested_at = None
        if isinstance(loaded.dispatch_doc, dict):
            for k in ("requested_at", "created_at", "dispatched_at"):
                v = loaded.dispatch_doc.get(k)
                if isinstance(v, str) and v.strip():
                    dispatch_requested_at = v.strip()
                    break

        atomic_write_json_0600(
            saved_inputs_manifest_path(rdir),
            {
                "schema_version": SAVED_INPUTS_SCHEMA,
                "cohort_id": request.cohort_id,
                "run_key": request.run_key,
                "request_kind": kind,
                "request_path": request.request_path,
                "request_sha256": request.request_sha256,
                "saved_request_file": "request.json",
                "saved_request_bytes_sha256": saved_req_bytes_sha,
                "prep_manifest_gcs_path": saved_prep_rel,
                "prep_manifest_bytes_sha256": saved_prep_sha,
                "dispatch_requested_at": dispatch_requested_at,
                "request_storage_created_at": loaded.request_storage_created_at,
                "saved_at": utc_now_iso(eff_now_fn()),
            },
        )

        write_prepare_status(
            rdir,
            {
                "stage": "prepared",
                "cohort_id": request.cohort_id,
                "run_key": request.run_key,
                "kind": kind,
                "target": validated_target,
                "downloaded_count": len(planned),
                "total_count": len(planned),
                "detail": "prepared_and_verified",
            },
            now_utc=eff_now_fn(),
        )
    except Exception as exc:
        write_prepare_status(
            rdir,
            {
                "stage": "failed",
                "cohort_id": request.cohort_id,
                "run_key": request.run_key,
                "kind": kind,
                "target": validated_target,
                "detail": f"prepare_failed:{type(exc).__name__}",
            },
            now_utc=eff_now_fn(),
        )
        raise

    return PrepareResult(
        ok=True,
        cohort_id=request.cohort_id,
        kind=kind,
        target=validated_target,
        shadow_prefix=shadow_prefix,
        run_key=request.run_key,
        request_sha256=request.request_sha256,
        run_dir=rdir,
        staged_file_count=len(planned),
        saved_request_path=saved_req_path,
        saved_prep_manifest_path=saved_prep_path,
        stage_manifest_path=stage_manifest_path,
    )
