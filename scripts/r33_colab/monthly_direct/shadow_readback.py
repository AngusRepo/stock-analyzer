"""Standalone strictly read-only Shadow Readback verification tool (Card #1042 SA Ruling #5).

Reads shadow-published OOF or full-fit artifacts from GCS (or a local mirror root) under a
`<shadow_prefix>`, exercises the REAL `ml-controller` reader/validator functions, and verifies
model count, file count, and per-file SHA-256 integrity against the published manifest &
`execution_receipt.json` with ZERO writes.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import json
from pathlib import Path
from typing import Any, Mapping

from scripts.r33_colab.verify_publish.common import (
    LocalOutboxBucket,
    canonical_full_fit_execution_receipt_path,
    canonical_full_fit_prefix,
    canonical_full_fit_terminal_path,
    canonical_oof_execution_receipt_path,
    canonical_oof_manifest_path,
    ensure_controller_on_sys_path,
    normalize_rel_path,
    sha256_bytes,
)

from .config import (
    MonthlyDirectError,
    RequestKind,
    redact_monthly_structure,
    redact_monthly_text,
)


class _ReadOnlyShadowBlob:
    """Strictly read-only GCS-compatible blob adapter (any write raises PermissionError)."""

    def __init__(self, bucket: _ReadOnlyShadowBucket, rel_name: str, underlying_blob: Any) -> None:
        self._bucket = bucket
        self.name = rel_name
        self._blob = underlying_blob

    def exists(self) -> bool:
        return bool(self._blob.exists())

    def download_as_bytes(self) -> bytes:
        return bytes(self._blob.download_as_bytes())

    def download_as_text(self, encoding: str = "utf-8") -> str:
        return self.download_as_bytes().decode(encoding)

    def upload_from_string(self, *args: Any, **kwargs: Any) -> None:
        raise PermissionError("shadow_readback_is_strictly_read_only")

    def upload_from_filename(self, *args: Any, **kwargs: Any) -> None:
        raise PermissionError("shadow_readback_is_strictly_read_only")

    def upload_from_file(self, *args: Any, **kwargs: Any) -> None:
        raise PermissionError("shadow_readback_is_strictly_read_only")

    def delete(self, *args: Any, **kwargs: Any) -> None:
        raise PermissionError("shadow_readback_is_strictly_read_only")


class _ReadOnlyShadowBucket:
    """Strictly read-only bucket overlay scoping reads to `<shadow_prefix>/<rel_path>`."""

    name = "<redacted-shadow-readback-bucket>"

    def __init__(self, base_bucket: Any, *, shadow_prefix: str) -> None:
        clean_prefix = normalize_rel_path(str(shadow_prefix or "").strip().rstrip("/"))
        if clean_prefix.startswith("walk_forward/oof_cohorts"):
            raise MonthlyDirectError(
                "invalid_shadow_readback_prefix",
                f"Shadow readback prefix must not point directly at formal prefix: {clean_prefix!r}",
            )
        self._base = base_bucket
        self.shadow_prefix = clean_prefix

    def _prefixed(self, rel_path: str) -> str:
        norm = normalize_rel_path(rel_path)
        return f"{self.shadow_prefix}/{norm}"

    def blob(self, name: str) -> _ReadOnlyShadowBlob:
        norm = normalize_rel_path(name)
        shadow_blob = self._base.blob(self._prefixed(norm))
        if shadow_blob.exists():
            return _ReadOnlyShadowBlob(self, norm, shadow_blob)
        # Allow read-only fallback ONLY for shared immutable prep lineage manifests.
        if norm.endswith("/prep/manifest.json"):
            shared_blob = self._base.blob(norm)
            if shared_blob.exists():
                return _ReadOnlyShadowBlob(self, norm, shared_blob)
        return _ReadOnlyShadowBlob(self, norm, shadow_blob)

    def list_blobs(self, prefix: str = "", match_glob: str | None = None) -> list[_ReadOnlyShadowBlob]:
        sub = str(prefix or "").strip().lstrip("/")
        full_prefix = f"{self.shadow_prefix}/{sub}" if sub else f"{self.shadow_prefix}/"
        kwargs: dict[str, Any] = {"prefix": full_prefix}
        if match_glob is not None:
            kwargs["match_glob"] = match_glob
        out: list[_ReadOnlyShadowBlob] = []
        strip_head = f"{self.shadow_prefix}/"
        for b in self._base.list_blobs(**kwargs):
            bname = str(getattr(b, "name", ""))
            if not bname.startswith(strip_head):
                continue
            rel = bname[len(strip_head):]
            if rel:
                out.append(_ReadOnlyShadowBlob(self, rel, b))
        return out


@dataclass(frozen=True)
class ShadowReadbackResult:
    """Strictly read-only shadow verification report."""

    ok: bool
    kind: RequestKind
    shadow_prefix: str
    cohort_id: str
    model_count: int
    models: tuple[str, ...]
    file_count: int
    verified_file_count: int
    sha256_all_match: bool
    mismatched_files: tuple[dict[str, str], ...] = ()
    missing_files: tuple[str, ...] = ()
    window_count: int = 0
    prediction_row_count: int | None = None
    run_id: str | None = None
    knowledge_cutoff_date: str | None = None
    equivalence_source: str | None = None
    equivalence_table_sha256: str | None = None
    read_only: bool = True
    errors: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "kind": self.kind,
            "shadow_prefix": self.shadow_prefix,
            "cohort_id": self.cohort_id,
            "model_count": self.model_count,
            "models": list(self.models),
            "window_count": self.window_count,
            "file_count": self.file_count,
            "verified_file_count": self.verified_file_count,
            "sha256_all_match": self.sha256_all_match,
            "mismatched_files": list(self.mismatched_files),
            "missing_files": list(self.missing_files),
            "prediction_row_count": self.prediction_row_count,
            "run_id": self.run_id,
            "knowledge_cutoff_date": self.knowledge_cutoff_date,
            "equivalence_source": self.equivalence_source,
            "equivalence_table_sha256": self.equivalence_table_sha256,
            "read_only": self.read_only,
            "errors": list(self.errors),
        }


def _verify_sha_map(
    ro_bucket: _ReadOnlyShadowBucket,
    file_sha256_map: Mapping[str, str],
) -> tuple[int, list[dict[str, str]], list[str]]:
    verified = 0
    mismatched: list[dict[str, str]] = []
    missing: list[str] = []
    for rel_path, expected_sha in sorted(file_sha256_map.items()):
        norm_rel = normalize_rel_path(rel_path)
        exp = str(expected_sha or "").strip().lower()
        blob = ro_bucket.blob(norm_rel)
        if not blob.exists():
            missing.append(norm_rel)
            continue
        actual_sha = sha256_bytes(blob.download_as_bytes())
        if actual_sha != exp:
            mismatched.append(
                {
                    "path": norm_rel,
                    "expected_sha256": exp,
                    "actual_sha256": actual_sha,
                }
            )
        else:
            verified += 1
    return verified, mismatched, missing


def run_shadow_readback(
    *,
    shadow_prefix: str,
    cohort_id: str,
    kind: RequestKind,
    repo_root: Path,
    bucket: Any | None = None,
    local_root: Path | None = None,
    cutoff: str | None = None,
    run_id: str | None = None,
    full_fit_request: Mapping[str, Any] | None = None,
    bucket_names: tuple[str, ...] = (),
    extra_secrets: tuple[str, ...] = (),
) -> ShadowReadbackResult:
    """Read-only shadow verification using real `ml-controller` OOF / full-fit readers (0 writes)."""
    clean_cohort = str(cohort_id or "").strip()
    if not clean_cohort or "/" in clean_cohort or "\\" in clean_cohort or ".." in clean_cohort:
        raise MonthlyDirectError("invalid_cohort_id", f"Invalid cohort_id: {cohort_id!r}")
    if kind not in {"oof", "full_fit"}:
        raise MonthlyDirectError("invalid_kind", f"kind must be 'oof' or 'full_fit', got {kind!r}")

    if bucket is not None:
        base_bucket = bucket
    elif local_root is not None:
        root_path = Path(local_root).resolve()
        if not root_path.is_dir():
            raise MonthlyDirectError("shadow_local_root_missing", f"Local root directory not found: {root_path}")
        base_bucket = LocalOutboxBucket(root_path)
    else:
        raise MonthlyDirectError(
            "shadow_readback_source_missing",
            "Either GCS bucket or local_root must be supplied for shadow-readback",
        )

    ro_bucket = _ReadOnlyShadowBucket(base_bucket, shadow_prefix=shadow_prefix)
    ensure_controller_on_sys_path(repo_root)
    errors: list[str] = []

    if kind == "oof":
        from services.active8_oof_cohort_materializer import (
            load_oof_prediction_rows,
            load_verified_oof_manifest,
        )

        manifest_rel = canonical_oof_manifest_path(clean_cohort)
        receipt_rel = canonical_oof_execution_receipt_path(clean_cohort)
        receipt_doc: dict[str, Any] = {}
        receipt_blob = ro_bucket.blob(receipt_rel)
        if not receipt_blob.exists():
            errors.append(f"execution_receipt_missing:{receipt_rel}")
        else:
            try:
                loaded_rcpt = json.loads(receipt_blob.download_as_text())
                if isinstance(loaded_rcpt, dict):
                    receipt_doc = loaded_rcpt
                else:
                    errors.append("execution_receipt_not_object")
            except Exception as exc:
                errors.append(f"execution_receipt_unreadable:{type(exc).__name__}")

        manifest_doc: dict[str, Any] | None = None
        models: tuple[str, ...] = ()
        window_count = 0
        pred_row_count: int | None = None
        try:
            manifest_doc, _manifest_raw = load_verified_oof_manifest(
                manifest_rel,
                bucket=ro_bucket,
                require_formal_lineage=False,
            )
            models = tuple(str(m) for m in (manifest_doc.get("model_set") or ()))
            window_count = len(manifest_doc.get("windows") or ())
        except Exception as exc:
            errors.append(f"controller_oof_manifest_error:{type(exc).__name__}:{exc}")

        if manifest_doc is not None:
            try:
                rows = load_oof_prediction_rows(manifest_doc, bucket=ro_bucket)
                pred_row_count = len(rows)
            except Exception as exc:
                errors.append(f"controller_oof_rows_error:{type(exc).__name__}:{exc}")

        file_sha_map: dict[str, str] = {}
        raw_map = receipt_doc.get("file_sha256_map")
        if isinstance(raw_map, Mapping):
            file_sha_map = {str(k): str(v) for k, v in raw_map.items()}
        elif manifest_doc is not None:
            # Fallback to verifying manifest fold artifacts directly if receipt map absent.
            for w in manifest_doc.get("windows") or ():
                if not isinstance(w, Mapping):
                    continue
                for m_info in (w.get("model_metrics") or {}).values():
                    if isinstance(m_info, Mapping) and m_info.get("oof_artifact") and m_info.get("artifact_checksum"):
                        file_sha_map[str(m_info["oof_artifact"])] = str(m_info["artifact_checksum"])

        verified_count, mismatched, missing = _verify_sha_map(ro_bucket, file_sha_map)
        if mismatched:
            errors.append(f"sha256_mismatch_count:{len(mismatched)}")
        if missing:
            errors.append(f"missing_file_count:{len(missing)}")
        if receipt_doc and manifest_doc is not None:
            rcpt_ck = str(receipt_doc.get("manifest_checksum") or "").strip().lower()
            man_ck = str(manifest_doc.get("manifest_checksum") or "").strip().lower()
            if rcpt_ck and man_ck and rcpt_ck != man_ck:
                errors.append("receipt_manifest_checksum_mismatch")

        sha_all_match = (len(file_sha_map) > 0) and (not mismatched) and (not missing)
        safe_errors = tuple(
            redact_monthly_text(e, extra_secrets=extra_secrets, bucket_names=bucket_names)
            for e in dict.fromkeys(errors)
        )
        return ShadowReadbackResult(
            ok=(not safe_errors) and sha_all_match and len(models) > 0,
            kind="oof",
            shadow_prefix=ro_bucket.shadow_prefix,
            cohort_id=clean_cohort,
            model_count=len(models),
            models=models,
            window_count=window_count,
            file_count=len(file_sha_map),
            verified_file_count=verified_count,
            sha256_all_match=sha_all_match,
            mismatched_files=tuple(mismatched),
            missing_files=tuple(missing),
            prediction_row_count=pred_row_count,
            equivalence_source=receipt_doc.get("equivalence_source"),
            equivalence_table_sha256=receipt_doc.get("equivalence_table_sha256"),
            read_only=True,
            errors=safe_errors,
        )

    # Full-fit readback using real ml-controller validators.
    from services.active8_release_training_contract import (
        normalize_release_raw_artifact_receipt,
        validate_release_artifact_receipts,
    )
    from services.alpha_model_roster import validate_order
    from services.r33_monthly_lifecycle import artifacts_missing_pit_binding

    eff_cutoff = str(cutoff or "").strip()[:10] or None
    eff_run_id = str(run_id or "").strip() or None
    if eff_cutoff and eff_run_id:
        terminal_rel = canonical_full_fit_terminal_path(clean_cohort, eff_cutoff, eff_run_id)
        receipt_rel = canonical_full_fit_execution_receipt_path(clean_cohort, eff_cutoff, eff_run_id)
    else:
        ff_prefix = canonical_full_fit_prefix(clean_cohort)
        term_candidates = sorted(
            b.name for b in ro_bucket.list_blobs(prefix=ff_prefix) if b.name.endswith(".terminal.json")
        )
        if not term_candidates:
            raise MonthlyDirectError(
                "shadow_full_fit_terminal_not_found",
                f"No full-fit terminal.json found under {ro_bucket.shadow_prefix}/{ff_prefix}",
            )
        terminal_rel = term_candidates[-1]
        base_name = Path(terminal_rel).name[: -len(".terminal.json")]
        parts = base_name.split(".", 1)
        if len(parts) == 2:
            eff_cutoff, eff_run_id = parts[0], parts[1]
        receipt_rel = terminal_rel[: -len(".terminal.json")] + ".execution_receipt.json"

    terminal_doc: dict[str, Any] = {}
    term_blob = ro_bucket.blob(terminal_rel)
    if not term_blob.exists():
        errors.append(f"full_fit_terminal_missing:{terminal_rel}")
    else:
        try:
            loaded_term = json.loads(term_blob.download_as_text())
            if isinstance(loaded_term, dict):
                terminal_doc = loaded_term
            else:
                errors.append("full_fit_terminal_not_object")
        except Exception as exc:
            errors.append(f"full_fit_terminal_unreadable:{type(exc).__name__}")

    receipt_doc = {}
    rcpt_blob = ro_bucket.blob(receipt_rel)
    if not rcpt_blob.exists():
        errors.append(f"execution_receipt_missing:{receipt_rel}")
    else:
        try:
            loaded_rcpt = json.loads(rcpt_blob.download_as_text())
            if isinstance(loaded_rcpt, dict):
                receipt_doc = loaded_rcpt
            else:
                errors.append("execution_receipt_not_object")
        except Exception as exc:
            errors.append(f"execution_receipt_unreadable:{type(exc).__name__}")

    # Collect per-model registrations from terminal payload.
    stages = terminal_doc.get("stages") if isinstance(terminal_doc.get("stages"), Mapping) else {}
    regs: dict[str, dict[str, Any]] = {}
    for src in (
        terminal_doc.get("challenger_registrations"),
        (stages.get("artifact_lifecycle") or {}).get("results") if isinstance(stages.get("artifact_lifecycle"), Mapping) else None,
        (stages.get("train") or {}).get("artifact_registrations") if isinstance(stages.get("train"), Mapping) else None,
    ):
        if isinstance(src, Mapping):
            for k, v in src.items():
                if isinstance(v, Mapping):
                    regs[str(k)] = dict(v)

    contract = None
    if isinstance(full_fit_request, Mapping) and isinstance(full_fit_request.get("release_training_contract"), Mapping):
        contract = dict(full_fit_request["release_training_contract"])
    elif isinstance(terminal_doc.get("release_training_contract"), Mapping):
        contract = dict(terminal_doc["release_training_contract"])

    from services.alpha_model_roster import R33_SLOT_ORDER

    if contract is not None and isinstance(contract.get("models"), list) and contract["models"]:
        models_list = [str(m) for m in contract["models"] if str(m) in regs]
        for extra_m in regs:
            if extra_m not in models_list:
                models_list.append(extra_m)
    else:
        rank = {name: idx for idx, name in enumerate(R33_SLOT_ORDER)}
        models_list = sorted(regs.keys(), key=lambda m: (rank.get(m, 10_000), m))
    try:
        ordered_models = validate_order(models_list) if models_list else ()
    except Exception as exc:
        ordered_models = tuple(models_list)
        errors.append(f"controller_full_fit_model_order_error:{type(exc).__name__}:{exc}")

    # Build normalized receipts & verify metadata via real ml-controller helpers.
    normalized_receipts: dict[str, dict[str, Any]] = {}
    registry_for_pit: dict[str, dict[str, Any]] = {}
    pit_sha: str | None = None
    pit_ver: Any = None
    for model_name in ordered_models:
        entry = regs[model_name]
        meta_rel = str(entry.get("metadata_path") or "").strip()
        art_rel = str(entry.get("artifact_path") or entry.get("gcs_path") or "").strip()
        meta_doc: dict[str, Any] = {}
        if meta_rel:
            mblob = ro_bucket.blob(meta_rel)
            if mblob.exists():
                try:
                    loaded_meta = json.loads(mblob.download_as_text())
                    if isinstance(loaded_meta, dict):
                        meta_doc = loaded_meta
                except Exception as exc:
                    errors.append(f"full_fit_metadata_unreadable:{model_name}:{type(exc).__name__}")
            else:
                errors.append(f"full_fit_metadata_missing:{model_name}")
        if pit_sha is None and isinstance(meta_doc.get("pit_certification"), Mapping):
            pit_sha = str(meta_doc["pit_certification"].get("receipt_sha256") or "").strip() or None
            pit_ver = meta_doc["pit_certification"].get("contract_version")
        try:
            norm_rec = dict(normalize_release_raw_artifact_receipt(entry))
            if meta_doc and not norm_rec.get("metadata"):
                norm_rec["metadata"] = meta_doc
            normalized_receipts[model_name] = norm_rec
        except Exception as exc:
            errors.append(f"controller_receipt_normalize_error:{model_name}:{type(exc).__name__}:{exc}")
        registry_for_pit[model_name] = {
            "artifact_path": art_rel,
            "metadata_path": meta_rel,
            "version": entry.get("version"),
        }

    if contract is not None and normalized_receipts:
        try:
            validate_release_artifact_receipts(contract=contract, receipts=normalized_receipts)
        except Exception as exc:
            errors.append(f"controller_release_receipts_error:{type(exc).__name__}:{exc}")

    if pit_sha and pit_ver is not None and registry_for_pit:
        try:
            missing_pit = artifacts_missing_pit_binding(
                ro_bucket,
                registry_for_pit,
                receipt_sha256=pit_sha,
                contract_version=pit_ver,
            )
            if missing_pit:
                errors.append(f"controller_pit_binding_missing:{','.join(missing_pit)}")
        except Exception as exc:
            errors.append(f"controller_pit_binding_error:{type(exc).__name__}:{exc}")

    file_sha_map = {}
    raw_map = receipt_doc.get("file_sha256_map")
    if isinstance(raw_map, Mapping):
        file_sha_map = {str(k): str(v) for k, v in raw_map.items()}
    else:
        for entry in regs.values():
            art = str(entry.get("artifact_path") or entry.get("gcs_path") or "").strip()
            ck = str(entry.get("checksum") or "").strip().lower().removeprefix("sha256:")
            if art and len(ck) == 64:
                file_sha_map[art] = ck

    verified_count, mismatched, missing = _verify_sha_map(ro_bucket, file_sha_map)
    if mismatched:
        errors.append(f"sha256_mismatch_count:{len(mismatched)}")
    if missing:
        errors.append(f"missing_file_count:{len(missing)}")

    sha_all_match = (len(file_sha_map) > 0) and (not mismatched) and (not missing)
    safe_errors = tuple(
        redact_monthly_text(e, extra_secrets=extra_secrets, bucket_names=bucket_names)
        for e in dict.fromkeys(errors)
    )
    return ShadowReadbackResult(
        ok=(not safe_errors) and sha_all_match and len(ordered_models) > 0,
        kind="full_fit",
        shadow_prefix=ro_bucket.shadow_prefix,
        cohort_id=clean_cohort,
        model_count=len(ordered_models),
        models=tuple(ordered_models),
        window_count=1,
        file_count=len(file_sha_map),
        verified_file_count=verified_count,
        sha256_all_match=sha_all_match,
        mismatched_files=tuple(mismatched),
        missing_files=tuple(missing),
        run_id=eff_run_id or str(terminal_doc.get("run_id") or "") or None,
        knowledge_cutoff_date=eff_cutoff,
        equivalence_source=receipt_doc.get("equivalence_source"),
        equivalence_table_sha256=receipt_doc.get("equivalence_table_sha256"),
        read_only=True,
        errors=safe_errors,
    )
