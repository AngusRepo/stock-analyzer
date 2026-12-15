"""Write-once GCS publisher with strict dry-run default and commit-last ordering.

Implements SPEC §2.4 (publisher):
- Default mode is DRY (`upload=False`): performs 0 GCS write calls and returns the exact plan.
- Write-once via `if_generation_match=0`.
  * If remote object already exists (HTTP 412 / PreconditionFailed):
    - Remote sha256 == local sha256 -> skip (idempotent resume).
    - Remote sha256 != local sha256 -> STOP fail-closed immediately.
- Strict ordering guarantee:
  * OOF: `manifest.json` MUST be uploaded strictly LAST.
  * Full-fit: `terminal.json` MUST be uploaded strictly LAST.
  * Optional `execution_receipt.json` (if uploaded alongside) is uploaded BEFORE manifest/terminal.
- Supports `--shadow-prefix` override.
- NEVER prints, logs, or returns any GCS bucket name (always redacts any bucket references).
"""
from __future__ import annotations

import json
import mimetypes
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Union

from .common import (
    VerificationError,
    normalize_rel_path,
    redact_bucket_references,
    sha256_bytes,
)
from .full_fit_verifier import VerifiedFullFitOutbox
from .oof_verifier import VerifiedOofOutbox

VerifiedOutbox = Union[VerifiedOofOutbox, VerifiedFullFitOutbox]


class PublishConflictError(VerificationError):
    """Raised when an existing remote GCS object has a different sha256 than the local file."""


class PublishTransportError(RuntimeError):
    """GCS transport error with bucket names guaranteed redacted."""


@dataclass(frozen=True)
class UploadItem:
    """Single deterministic upload unit in the ordered publish plan."""

    rel_path: str
    target_path: str
    sha256: str
    content_type: str
    local_path: Path | None = None
    inline_bytes: bytes | None = None
    is_commit_object: bool = False


@dataclass(frozen=True)
class PublishResult:
    """Structured result of dry-run or live write-once publish (contains ZERO bucket names)."""

    run_mode: str
    dry_run: bool
    shadow_prefix: str | None
    planned_targets: tuple[str, ...]
    uploaded_targets: tuple[str, ...]
    skipped_identical_targets: tuple[str, ...]
    final_commit_target: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_mode": self.run_mode,
            "dry_run": self.dry_run,
            "shadow_prefix": self.shadow_prefix,
            "planned_count": len(self.planned_targets),
            "uploaded_count": len(self.uploaded_targets),
            "skipped_identical_count": len(self.skipped_identical_targets),
            "planned_targets": list(self.planned_targets),
            "uploaded_targets": list(self.uploaded_targets),
            "skipped_identical_targets": list(self.skipped_identical_targets),
            "final_commit_target": self.final_commit_target,
        }


def apply_shadow_prefix(rel_path: str, shadow_prefix: str | None) -> str:
    """Apply an optional shadow prefix cleanly, forbidding traversal or URI schemes."""
    norm_rel = normalize_rel_path(rel_path)
    if shadow_prefix is None or not str(shadow_prefix).strip():
        return norm_rel
    raw_prefix = str(shadow_prefix).strip()
    if "://" in raw_prefix:
        raise VerificationError(
            "invalid_shadow_prefix",
            "shadow_prefix must be an object path prefix without URI scheme or bucket name",
        )
    norm_prefix = normalize_rel_path(raw_prefix.rstrip("/"))
    return f"{norm_prefix}/{norm_rel}"


def _guess_content_type(rel_path: str) -> str:
    lower = rel_path.lower()
    if lower.endswith(".json"):
        return "application/json"
    if lower.endswith(".npz"):
        return "application/octet-stream"
    if lower.endswith(".parquet"):
        return "application/octet-stream"
    if lower.endswith(".txt") or lower.endswith(".log"):
        return "text/plain; charset=utf-8"
    guessed, _ = mimetypes.guess_type(rel_path)
    return guessed or "application/octet-stream"


def _is_precondition_failed(exc: BaseException) -> bool:
    try:
        from google.api_core.exceptions import PreconditionFailed
        if isinstance(exc, PreconditionFailed):
            return True
    except ImportError:
        pass
    return type(exc).__name__ == "PreconditionFailed" or getattr(exc, "code", None) == 412


def build_publish_plan(
    verified: VerifiedOutbox,
    *,
    shadow_prefix: str | None = None,
    execution_receipt_rel_path: str | None = None,
) -> tuple[str, list[UploadItem]]:
    """Construct the strict commit-last ordered upload plan for a verified outbox."""
    if isinstance(verified, VerifiedOofOutbox):
        run_mode = "oof"
        commit_rel_path = normalize_rel_path(verified.manifest_rel_path)
    elif isinstance(verified, VerifiedFullFitOutbox):
        run_mode = "full_fit"
        commit_rel_path = normalize_rel_path(verified.terminal_rel_path)
    else:
        raise VerificationError(
            "unverified_outbox_rejected",
            "Publisher requires a VerifiedOofOutbox or VerifiedFullFitOutbox",
        )

    if commit_rel_path not in verified.file_sha256_map:
        raise VerificationError(
            "commit_object_missing_from_verified_map",
            f"Commit object {commit_rel_path!r} not in verified file map",
        )

    items: list[UploadItem] = []
    # 1. All non-commit outbox files first (deterministic sorted order).
    for rel_path in sorted(verified.file_sha256_map):
        if rel_path == commit_rel_path:
            continue
        items.append(
            UploadItem(
                rel_path=rel_path,
                target_path=apply_shadow_prefix(rel_path, shadow_prefix),
                sha256=verified.file_sha256_map[rel_path],
                content_type=_guess_content_type(rel_path),
                local_path=verified.outbox_dir / rel_path,
                is_commit_object=False,
            )
        )

    # 2. Optional execution_receipt.json (ALWAYS before commit object so C6/controller never races).
    if execution_receipt_rel_path is not None and str(execution_receipt_rel_path).strip():
        norm_receipt_rel = normalize_rel_path(execution_receipt_rel_path)
        if norm_receipt_rel == commit_rel_path:
            raise VerificationError(
                "execution_receipt_collides_with_commit_object",
                "execution_receipt_rel_path cannot overwrite manifest/terminal commit object",
            )
        if norm_receipt_rel not in verified.file_sha256_map:
            receipt_bytes = (json.dumps(verified.execution_receipt, sort_keys=True, indent=2) + "\n").encode("utf-8")
            items.append(
                UploadItem(
                    rel_path=norm_receipt_rel,
                    target_path=apply_shadow_prefix(norm_receipt_rel, shadow_prefix),
                    sha256=sha256_bytes(receipt_bytes),
                    content_type="application/json",
                    inline_bytes=receipt_bytes,
                    is_commit_object=False,
                )
            )

    # 3. Commit object (manifest.json for OOF, terminal.json for full-fit) STRICTLY LAST.
    items.append(
        UploadItem(
            rel_path=commit_rel_path,
            target_path=apply_shadow_prefix(commit_rel_path, shadow_prefix),
            sha256=verified.file_sha256_map[commit_rel_path],
            content_type="application/json",
            local_path=verified.outbox_dir / commit_rel_path,
            is_commit_object=True,
        )
    )

    # Enforce invariant: commit object appears once and strictly last.
    commit_indices = [idx for idx, item in enumerate(items) if item.is_commit_object]
    if commit_indices != [len(items) - 1]:
        raise VerificationError(
            "publish_order_invariant_violated",
            "Commit object must be strictly last in the upload plan",
        )
    return run_mode, items


def open_gcs_bucket(bucket_name: str) -> Any:
    """Open a real GCS bucket handle without ever logging the bucket name."""
    cleaned = str(bucket_name or "").strip()
    if not cleaned:
        raise VerificationError("gcs_bucket_missing", "GCS bucket name is required when --upload is enabled")
    from google.cloud import storage

    return storage.Client().bucket(cleaned)


def publish_verified_outbox(
    verified: VerifiedOutbox,
    *,
    bucket: Any | None = None,
    upload: bool = False,
    shadow_prefix: str | None = None,
    execution_receipt_rel_path: str | None = None,
    bucket_name_for_redaction: str | None = None,
) -> PublishResult:
    """Publish a verified outbox write-once to GCS, or dry-run with 0 GCS writes (default)."""
    run_mode, plan = build_publish_plan(
        verified,
        shadow_prefix=shadow_prefix,
        execution_receipt_rel_path=execution_receipt_rel_path,
    )
    planned_targets = tuple(item.target_path for item in plan)
    final_commit_target = plan[-1].target_path
    clean_shadow = (
        normalize_rel_path(str(shadow_prefix).strip().rstrip("/"))
        if shadow_prefix is not None and str(shadow_prefix).strip()
        else None
    )

    if not upload:
        return PublishResult(
            run_mode=run_mode,
            dry_run=True,
            shadow_prefix=clean_shadow,
            planned_targets=planned_targets,
            uploaded_targets=(),
            skipped_identical_targets=(),
            final_commit_target=final_commit_target,
        )

    if bucket is None:
        raise VerificationError(
            "publish_bucket_required",
            "A GCS bucket handle is required when upload=True",
        )

    redact_name = bucket_name_for_redaction
    if not redact_name:
        candidate_name = getattr(bucket, "name", None)
        if isinstance(candidate_name, str) and candidate_name and not candidate_name.startswith("<"):
            redact_name = candidate_name

    uploaded: list[str] = []
    skipped_identical: list[str] = []

    for item in plan:
        if item.inline_bytes is not None:
            raw_bytes = item.inline_bytes
        else:
            assert item.local_path is not None
            raw_bytes = item.local_path.read_bytes()

        # Defense-in-depth TOCTOU check: ensure local bytes still match verified sha256.
        actual_local_sha = sha256_bytes(raw_bytes)
        if actual_local_sha != item.sha256:
            raise VerificationError(
                "publish_local_file_mutated",
                f"Local file mutated after verification: {item.rel_path}",
                details={"rel_path": item.rel_path},
            )

        blob = bucket.blob(item.target_path)
        try:
            blob.upload_from_string(
                raw_bytes,
                content_type=item.content_type,
                if_generation_match=0,
            )
            uploaded.append(item.target_path)
        except Exception as exc:
            if not _is_precondition_failed(exc):
                safe_msg = redact_bucket_references(str(exc), bucket_name=redact_name)
                raise PublishTransportError(
                    f"gcs_upload_failed:{item.target_path}:{type(exc).__name__}:{safe_msg}"
                ) from None

            # Object already exists: verify remote sha256 for idempotent resume vs fail-closed stop.
            try:
                remote_bytes = blob.download_as_bytes()
            except Exception as read_exc:
                safe_msg = redact_bucket_references(str(read_exc), bucket_name=redact_name)
                raise PublishTransportError(
                    f"gcs_existing_readback_failed:{item.target_path}:{type(read_exc).__name__}:{safe_msg}"
                ) from None

            remote_sha = sha256_bytes(remote_bytes)
            if remote_sha == item.sha256:
                skipped_identical.append(item.target_path)
            else:
                raise PublishConflictError(
                    "gcs_write_once_sha256_conflict",
                    f"Remote object {item.target_path!r} exists with different sha256; halting fail-closed",
                    details={
                        "target_path": item.target_path,
                        "local_sha256": item.sha256,
                        "remote_sha256": remote_sha,
                    },
                ) from None

    return PublishResult(
        run_mode=run_mode,
        dry_run=False,
        shadow_prefix=clean_shadow,
        planned_targets=planned_targets,
        uploaded_targets=tuple(uploaded),
        skipped_identical_targets=tuple(skipped_identical),
        final_commit_target=final_commit_target,
    )
