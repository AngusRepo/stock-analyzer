"""Write-once GCS publisher with strict dry-run default, path scope guard, and commit-last ordering.

Implements SPEC §2.4 (publisher) + CR r1 hardening (B1-B3, M2):
- Default mode is DRY (`upload=False`): performs 0 GCS write calls and returns the exact plan.
- Defense-in-depth upload whitelist & reference check inside `build_publish_plan`:
  rejects any out-of-scope or unreferenced file before ANY GCS write occurs.
- Fixed canonical `execution_receipt.json` path ALWAYS included before the commit object:
  * OOF: `walk_forward/oof_cohorts/<cohort_id>/execution_receipt.json`
  * Full-fit: `walk_forward/oof_cohorts/<cohort_id>/full_fit/<cutoff>.<run_id>.execution_receipt.json`
- Write-once via `if_generation_match=0`.
  * If remote object already exists (HTTP 412 / PreconditionFailed):
    - Remote sha256 == local sha256 -> skip (idempotent resume, including deterministic receipt).
    - Remote sha256 != local sha256 -> STOP fail-closed immediately.
- Strict ordering guarantee:
  * OOF: `manifest.json` MUST be uploaded strictly LAST.
  * Full-fit: `<cutoff>.<run_id>.terminal.json` MUST be uploaded strictly LAST.
  * `execution_receipt.json` is ALWAYS uploaded BEFORE manifest/terminal.
- R5d cohort producer attestation (fail-closed):
  * OOF `manifest.json` published by C5 MUST contain `"producer": "colab"` signed inside `manifest_checksum`
    and verified by `load_verified_oof_manifest`; missing/invalid/unsigned `producer` halts fail-closed with 0 GCS writes.
- Supports `--shadow-prefix` strictly as an outer prefix on top of canonical paths.
- NEVER prints, logs, or returns any GCS bucket name (always redacts any bucket references).
"""
from __future__ import annotations

import mimetypes
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Union

from .common import (
    CANONICAL_COLAB_PRODUCER,
    EXECUTION_RECEIPT_REQUIRED_FIELDS,
    FORBIDDEN_UPLOAD_EXACT_PATHS,
    FORBIDDEN_UPLOAD_PREFIXES,
    VerificationError,
    canonical_full_fit_execution_receipt_path,
    canonical_full_fit_terminal_path,
    canonical_oof_execution_receipt_path,
    canonical_oof_manifest_path,
    normalize_rel_path,
    redact_bucket_references,
    serialize_execution_receipt,
    sha256_bytes,
    stamp_oof_manifest_producer,
    validate_outbox_upload_scope,
    validate_published_oof_manifest_bytes,
)
from .full_fit_verifier import VerifiedFullFitOutbox
from .oof_verifier import VerifiedOofOutbox

VerifiedOutbox = Union[VerifiedOofOutbox, VerifiedFullFitOutbox]


class PublishConflictError(VerificationError):
    """Raised when an existing remote GCS object has a different sha256 than the local file."""


class PublishReadbackMismatchError(VerificationError):
    """Raised when post-upload GCS readback sha256 fails to match the local verified sha256."""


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
    execution_receipt_target: str
    final_commit_target: str
    verified_readback_targets: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_mode": self.run_mode,
            "dry_run": self.dry_run,
            "shadow_prefix": self.shadow_prefix,
            "planned_count": len(self.planned_targets),
            "uploaded_count": len(self.uploaded_targets),
            "skipped_identical_count": len(self.skipped_identical_targets),
            "verified_readback_count": len(self.verified_readback_targets),
            "planned_targets": list(self.planned_targets),
            "uploaded_targets": list(self.uploaded_targets),
            "skipped_identical_targets": list(self.skipped_identical_targets),
            "verified_readback_targets": list(self.verified_readback_targets),
            "execution_receipt_target": self.execution_receipt_target,
            "final_commit_target": self.final_commit_target,
        }


def apply_shadow_prefix(rel_path: str, shadow_prefix: str | None) -> str:
    """Apply an optional outer shadow prefix cleanly, forbidding traversal, URI schemes, or forbidden prefixes."""
    norm_rel = normalize_rel_path(rel_path)
    if shadow_prefix is None or not str(shadow_prefix).strip():
        target = norm_rel
    else:
        raw_prefix = str(shadow_prefix).strip()
        if "://" in raw_prefix:
            raise VerificationError(
                "invalid_shadow_prefix",
                "shadow_prefix must be an object path prefix without URI scheme or bucket name",
            )
        norm_prefix = normalize_rel_path(raw_prefix.rstrip("/"))
        target = f"{norm_prefix}/{norm_rel}"
    if target in FORBIDDEN_UPLOAD_EXACT_PATHS or any(
        target.startswith(fp) for fp in FORBIDDEN_UPLOAD_PREFIXES
    ):
        raise VerificationError(
            "forbidden_upload_prefix",
            f"Final upload target {target!r} hits a forbidden production prefix",
            details={"target_path": target},
        )
    return target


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


def _validate_receipt_contract(receipt: dict[str, Any]) -> None:
    if not isinstance(receipt, dict):
        raise VerificationError(
            "execution_receipt_invalid",
            "execution_receipt must be a dict",
        )
    missing = [
        field
        for field in EXECUTION_RECEIPT_REQUIRED_FIELDS
        if not isinstance(receipt.get(field), str) or not str(receipt.get(field)).strip()
    ]
    if missing:
        raise VerificationError(
            "execution_receipt_missing_required_fields",
            f"execution_receipt missing required fields: {missing}",
            details={"missing_fields": missing},
        )


def build_publish_plan(
    verified: VerifiedOutbox,
    *,
    shadow_prefix: str | None = None,
    execution_receipt_rel_path: str | None = None,
) -> tuple[str, list[UploadItem]]:
    """Construct the strict commit-last ordered upload plan for a verified outbox.

    Enforces:
    - Canonical commit object path (M2).
    - Canonical `execution_receipt.json` path ALWAYS included before commit object (B3).
    - Strict upload path whitelist + manifest/terminal reference check (B2).
    - Deterministic `execution_receipt.json` bytes (B1).
    """
    if isinstance(verified, VerifiedOofOutbox):
        run_mode = "oof"
        expected_commit_rel = canonical_oof_manifest_path(verified.cohort_id)
        commit_rel_path = normalize_rel_path(verified.manifest_rel_path)
        expected_receipt_rel = canonical_oof_execution_receipt_path(verified.cohort_id)
    elif isinstance(verified, VerifiedFullFitOutbox):
        run_mode = "full_fit"
        expected_commit_rel = canonical_full_fit_terminal_path(
            verified.cohort_id,
            verified.knowledge_cutoff_date,
            verified.run_id,
        )
        commit_rel_path = normalize_rel_path(verified.terminal_rel_path)
        expected_receipt_rel = canonical_full_fit_execution_receipt_path(
            verified.cohort_id,
            verified.knowledge_cutoff_date,
            verified.run_id,
        )
    else:
        raise VerificationError(
            "unverified_outbox_rejected",
            "Publisher requires a VerifiedOofOutbox or VerifiedFullFitOutbox",
        )

    if commit_rel_path != expected_commit_rel:
        raise VerificationError(
            "commit_object_path_noncanonical",
            f"Commit object path {commit_rel_path!r} != canonical {expected_commit_rel!r}",
        )
    if normalize_rel_path(verified.execution_receipt_rel_path) != expected_receipt_rel:
        raise VerificationError(
            "execution_receipt_path_noncanonical",
            f"execution_receipt path {verified.execution_receipt_rel_path!r} != canonical {expected_receipt_rel!r}",
        )
    if execution_receipt_rel_path is not None and str(execution_receipt_rel_path).strip():
        override_rel = normalize_rel_path(execution_receipt_rel_path)
        if override_rel != expected_receipt_rel:
            raise VerificationError(
                "execution_receipt_path_noncanonical",
                f"Requested execution_receipt_rel_path {override_rel!r} != canonical {expected_receipt_rel!r}",
                details={"actual": override_rel, "expected": expected_receipt_rel},
            )

    if commit_rel_path not in verified.file_sha256_map:
        raise VerificationError(
            "commit_object_missing_from_verified_map",
            f"Commit object {commit_rel_path!r} not in verified file map",
        )

    _validate_receipt_contract(verified.execution_receipt)

    # R5d fail-closed gate: OOF cohort manifest.json published by C5 MUST carry a signed
    # canonical `producer` ("colab") matching verified.manifest_checksum and execution_receipt.
    commit_inline_bytes: bytes | None = None
    if isinstance(verified, VerifiedOofOutbox):
        if not isinstance(verified.producer, str) or not verified.producer.strip():
            raise VerificationError(
                "oof_manifest_producer_missing",
                "VerifiedOofOutbox missing required R5d 'producer'; refusing to publish",
            )
        if verified.producer != CANONICAL_COLAB_PRODUCER:
            raise VerificationError(
                "oof_manifest_producer_invalid",
                f"VerifiedOofOutbox producer {verified.producer!r} != expected {CANONICAL_COLAB_PRODUCER!r}",
                details={"actual": verified.producer, "expected": CANONICAL_COLAB_PRODUCER},
            )
        validate_published_oof_manifest_bytes(
            verified.published_manifest_bytes,
            expected_producer=CANONICAL_COLAB_PRODUCER,
            expected_manifest_checksum=verified.manifest_checksum,
            expected_cohort_id=verified.cohort_id,
        )
        manifest_sha = sha256_bytes(verified.published_manifest_bytes)
        if manifest_sha != verified.file_sha256_map[commit_rel_path]:
            raise VerificationError(
                "oof_manifest_sha256_mismatch",
                "Published cohort manifest.json bytes sha256 does not match verified file_sha256_map",
                details={
                    "actual_sha256": manifest_sha,
                    "expected_sha256": verified.file_sha256_map[commit_rel_path],
                },
            )
        receipt_manifest_checksum = str(verified.execution_receipt.get("manifest_checksum") or "").strip().lower()
        if receipt_manifest_checksum != str(verified.manifest_checksum).strip().lower():
            raise VerificationError(
                "execution_receipt_manifest_checksum_mismatch",
                "execution_receipt manifest_checksum does not match verified producer-stamped cohort manifest",
                details={
                    "receipt_manifest_checksum": receipt_manifest_checksum,
                    "verified_manifest_checksum": verified.manifest_checksum,
                },
            )
        commit_inline_bytes = verified.published_manifest_bytes

    # Defense-in-depth upload scope, reference check (B2), and M7 Artifact Format Gate.
    explicit_allowlist = {commit_rel_path, expected_receipt_rel}
    all_planned_rel_paths = set(verified.file_sha256_map.keys()) | {expected_receipt_rel}
    validate_outbox_upload_scope(
        all_planned_rel_paths,
        allowed_prefixes=verified.allowed_gcs_prefixes,
        referenced_paths=set(verified.referenced_rel_paths) | explicit_allowlist,
        outbox_dir=verified.outbox_dir,
        inline_paths={expected_receipt_rel},
    )

    receipt_bytes = serialize_execution_receipt(verified.execution_receipt)
    receipt_sha = sha256_bytes(receipt_bytes)
    if expected_receipt_rel in verified.file_sha256_map:
        if verified.file_sha256_map[expected_receipt_rel] != receipt_sha:
            raise VerificationError(
                "execution_receipt_outbox_tampered",
                "Outbox execution_receipt.json does not match Mac-verified deterministic receipt",
            )

    items: list[UploadItem] = []
    # 1. All non-commit, non-receipt outbox files first (deterministic sorted order).
    for rel_path in sorted(verified.file_sha256_map):
        if rel_path in {commit_rel_path, expected_receipt_rel}:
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

    # 2. Canonical execution_receipt.json ALWAYS uploaded BEFORE commit object (B3).
    items.append(
        UploadItem(
            rel_path=expected_receipt_rel,
            target_path=apply_shadow_prefix(expected_receipt_rel, shadow_prefix),
            sha256=receipt_sha,
            content_type="application/json",
            inline_bytes=receipt_bytes,
            is_commit_object=False,
        )
    )

    # 3. Commit object (manifest.json for OOF, <cutoff>.<run_id>.terminal.json for full-fit) STRICTLY LAST.
    items.append(
        UploadItem(
            rel_path=commit_rel_path,
            target_path=apply_shadow_prefix(commit_rel_path, shadow_prefix),
            sha256=verified.file_sha256_map[commit_rel_path],
            content_type="application/json",
            local_path=None if commit_inline_bytes is not None else verified.outbox_dir / commit_rel_path,
            inline_bytes=commit_inline_bytes,
            is_commit_object=True,
        )
    )

    # Enforce invariant: commit object appears once and strictly last, preceded by execution_receipt.
    commit_indices = [idx for idx, item in enumerate(items) if item.is_commit_object]
    if commit_indices != [len(items) - 1]:
        raise VerificationError(
            "publish_order_invariant_violated",
            "Commit object must be strictly last in the upload plan",
        )
    if len(items) < 2 or items[-2].rel_path != expected_receipt_rel:
        raise VerificationError(
            "publish_order_invariant_violated",
            "Canonical execution_receipt.json must be scheduled immediately before the commit object",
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
    verify_readback: bool = False,
) -> PublishResult:
    """Publish a verified outbox write-once to GCS, or dry-run with 0 GCS writes (default)."""
    run_mode, plan = build_publish_plan(
        verified,
        shadow_prefix=shadow_prefix,
        execution_receipt_rel_path=execution_receipt_rel_path,
    )
    planned_targets = tuple(item.target_path for item in plan)
    execution_receipt_target = plan[-2].target_path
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
            execution_receipt_target=execution_receipt_target,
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
    verified_readback: list[str] = []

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
            if verify_readback:
                try:
                    readback_bytes = blob.download_as_bytes()
                except Exception as rb_exc:
                    safe_msg = redact_bucket_references(str(rb_exc), bucket_name=redact_name)
                    raise PublishTransportError(
                        f"gcs_post_upload_readback_failed:{item.target_path}:{type(rb_exc).__name__}:{safe_msg}"
                    ) from None
                readback_sha = sha256_bytes(readback_bytes)
                if readback_sha != item.sha256:
                    raise PublishReadbackMismatchError(
                        "gcs_post_upload_readback_sha256_mismatch",
                        f"Post-upload readback sha256 mismatch for {item.target_path!r}",
                        details={
                            "target_path": item.target_path,
                            "expected_sha256": item.sha256,
                            "readback_sha256": readback_sha,
                        },
                    )
                verified_readback.append(item.target_path)
            uploaded.append(item.target_path)
        except (PublishReadbackMismatchError, PublishTransportError):
            raise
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
                if verify_readback:
                    verified_readback.append(item.target_path)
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
        execution_receipt_target=execution_receipt_target,
        final_commit_target=final_commit_target,
        verified_readback_targets=tuple(verified_readback),
    )
