"""Full-fit outbox & terminal payload verifier calling the real StockVision controller validators.

Implements SPEC §2.4 (full-fit verification) + CR r1 hardening (B1-B4, M1-M2):
- Authorized request binding: recomputes C4 canonical `request_sha256` and verifies exact match
  with `expected_request_sha256`.
- Canonical terminal path check: `walk_forward/oof_cohorts/<cohort_id>/full_fit/<cutoff>.<run_id>.terminal.json`.
- Mandatory producer SHA anchor: `code_tar_commit_sha` is required and must match
  `release_training_contract.producer_source_sha`.
- Strict upload path whitelist + terminal artifact reference check (rejects out-of-scope and stray files).
- Mac-vs-VM sha256 manifest integrity check across every outbox file.
- Single uniform `producer_runtime` across all outbox files, metadata, and terminal payload.
- Terminal payload (`terminal.json`) exact canonical serialization check:
  raw bytes MUST equal `json.dumps(payload, sort_keys=True).encode("utf-8")`
  (matching `ml-controller/routers/walk_forward.py:1705`).
- Terminal payload identity binding: `run_id`, `cohort_id`, `knowledge_cutoff_date`,
  `manifest_checksum`, and exact `release_models` match verified request.
- Real repo validators:
    * `active8_release_training_contract.validate_release_artifact_receipts`
    * `r33_monthly_lifecycle.artifacts_missing_pit_binding` -> MUST be empty!
- Emits deterministic `execution_receipt.json` targeting canonical
  `walk_forward/oof_cohorts/<cohort_id>/full_fit/<cutoff>.<run_id>.execution_receipt.json`.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping

from .artifact_gate import validate_artifact_extension
from .common import (
    ExecutionMetadata,
    LocalOutboxBucket,
    VerificationError,
    build_execution_receipt,
    canonical_full_fit_execution_receipt_path,
    canonical_full_fit_prefix,
    canonical_full_fit_terminal_path,
    derive_runner_intermediate_prefixes,
    ensure_controller_on_sys_path,
    is_forbidden_outbox_path,
    is_hex64,
    model_artifact_slug,
    normalize_allowed_prefix,
    normalize_commit_sha,
    normalize_rel_path,
    normalize_sha256,
    partition_verified_outbox_paths,
    sha256_bytes,
    validate_cohort_id,
    validate_iso_date,
    validate_run_id,
    validate_safe_segment,
    verify_authorized_request,
    verify_outbox_sha256_manifest,
    verify_uniform_producer_runtime,
    write_execution_receipt,
)


@dataclass(frozen=True)
class VerifiedFullFitOutbox:
    """Verified full-fit outbox ready for dry-run inspection or write-once publishing."""

    outbox_dir: Path
    terminal_rel_path: str
    execution_receipt_rel_path: str
    run_id: str
    cohort_id: str
    knowledge_cutoff_date: str
    request_sha256: str
    manifest_checksum: str
    terminal_payload_checksum: str
    producer_source_sha: str
    producer_runtime: str
    release_models: tuple[str, ...]
    file_sha256_map: dict[str, str]
    allowed_gcs_prefixes: tuple[str, ...]
    referenced_rel_paths: frozenset[str]
    execution_receipt: dict[str, Any]
    local_only_intermediate_files: tuple[dict[str, Any], ...] = ()
    receipt_output_path: Path | None = None


def _extract_request_identities(full_fit_request: Mapping[str, Any]) -> tuple[str, str, str, str]:
    raw_run_id = str(full_fit_request.get("run_id") or "").strip()
    if not raw_run_id:
        raise VerificationError("full_fit_request_run_id_missing", "full_fit_request missing run_id")
    run_id = validate_run_id(raw_run_id)

    resume = full_fit_request.get("oof_lifecycle_resume")
    resume = resume if isinstance(resume, Mapping) else {}
    top_cohort = str(full_fit_request.get("cohort_id") or "").strip()
    resume_cohort = str(resume.get("cohort_id") or "").strip()
    if top_cohort and resume_cohort and top_cohort != resume_cohort:
        raise VerificationError(
            "full_fit_request_cohort_id_conflict",
            f"full_fit_request cohort_id ({top_cohort!r}) != oof_lifecycle_resume.cohort_id ({resume_cohort!r})",
        )
    raw_cohort_id = top_cohort or resume_cohort
    if not raw_cohort_id:
        raise VerificationError("full_fit_request_cohort_id_missing", "full_fit_request missing cohort_id")
    cohort_id = validate_cohort_id(raw_cohort_id)

    contract = full_fit_request.get("release_training_contract")
    contract = contract if isinstance(contract, Mapping) else {}
    input_lineage = contract.get("input_lineage")
    input_lineage = input_lineage if isinstance(input_lineage, Mapping) else {}
    checksum_candidates = [
        str(val).strip().lower()
        for val in (
            full_fit_request.get("manifest_checksum"),
            resume.get("source_manifest_checksum"),
            input_lineage.get("source_manifest_checksum"),
        )
        if val is not None and str(val).strip()
    ]
    if not checksum_candidates:
        raise VerificationError(
            "full_fit_request_manifest_checksum_invalid",
            "full_fit_request missing valid 64-hex manifest_checksum",
        )
    if len(set(checksum_candidates)) > 1:
        raise VerificationError(
            "full_fit_request_manifest_checksum_conflict",
            f"Conflicting manifest_checksum values in full_fit_request: {sorted(set(checksum_candidates))}",
        )
    manifest_checksum = checksum_candidates[0]
    if not is_hex64(manifest_checksum):
        raise VerificationError(
            "full_fit_request_manifest_checksum_invalid",
            "full_fit_request missing valid 64-hex manifest_checksum",
        )

    resume_cutoff = str(resume.get("knowledge_cutoff_date") or "").strip()
    req_run_date = str(full_fit_request.get("run_date") or "").strip()
    if resume_cutoff and req_run_date and resume_cutoff[:10] != req_run_date[:10]:
        raise VerificationError(
            "full_fit_request_cutoff_conflict",
            f"oof_lifecycle_resume.knowledge_cutoff_date ({resume_cutoff!r}) != run_date ({req_run_date!r})",
        )
    raw_cutoff = resume_cutoff or req_run_date
    if not raw_cutoff:
        raise VerificationError(
            "full_fit_request_cutoff_missing",
            "full_fit_request missing knowledge_cutoff_date / run_date",
        )
    cutoff = validate_iso_date(raw_cutoff, field_name="knowledge_cutoff_date")
    return run_id, cohort_id, manifest_checksum, cutoff


def _extract_pit_binding_expectation(
    full_fit_request: Mapping[str, Any],
    *,
    pit_receipt_sha256: str | None = None,
    pit_contract_version: Any | None = None,
) -> tuple[str, Any]:
    pit_cert = full_fit_request.get("pit_certification")
    pit_cert = pit_cert if isinstance(pit_cert, Mapping) else {}
    pit_receipt = pit_cert.get("receipt")
    pit_receipt = pit_receipt if isinstance(pit_receipt, Mapping) else {}

    sha = str(pit_receipt_sha256 or pit_cert.get("receipt_sha256") or "").strip().lower()
    if not is_hex64(sha):
        raise VerificationError(
            "full_fit_pit_request_binding_missing",
            "PIT certification receipt_sha256 is missing or not 64-hex",
        )

    version = (
        pit_contract_version
        if pit_contract_version is not None
        else (
            pit_receipt.get("contract_version")
            if pit_receipt.get("contract_version") is not None
            else full_fit_request.get("pit_contract_version")
        )
    )
    if version is None or (isinstance(version, str) and not version.strip()):
        raise VerificationError(
            "full_fit_pit_request_binding_missing",
            "PIT certification contract_version is missing",
        )
    return sha, version


def _collect_terminal_registrations(terminal_payload: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Collect per-model raw receipts from terminal payload (matching retrain_orchestrator & registry)."""
    stages = terminal_payload.get("stages")
    stages = stages if isinstance(stages, Mapping) else {}
    train_stage = stages.get("train")
    train_stage = train_stage if isinstance(train_stage, Mapping) else {}
    lifecycle_stage = stages.get("artifact_lifecycle")
    lifecycle_stage = lifecycle_stage if isinstance(lifecycle_stage, Mapping) else {}

    train_regs = train_stage.get("artifact_registrations")
    train_regs = train_regs if isinstance(train_regs, Mapping) else {}
    lifecycle_regs = lifecycle_stage.get("results")
    lifecycle_regs = lifecycle_regs if isinstance(lifecycle_regs, Mapping) else {}
    challenger_regs = terminal_payload.get("challenger_registrations")
    challenger_regs = challenger_regs if isinstance(challenger_regs, Mapping) else {}

    combined: dict[str, dict[str, Any]] = {}
    for source in (challenger_regs, lifecycle_regs, train_regs):
        for model_name, entry in source.items():
            if not isinstance(entry, Mapping):
                continue
            combined[str(model_name)] = dict(entry)
    return combined


def _extract_full_fit_prep_and_sequence_prefixes(
    full_fit_request: Mapping[str, Any],
) -> tuple[str, str | None]:
    """Extract normalized `(prep_gcs_prefix, sequence_gcs_prefix)` matching `shim/run_job.py:610-612`."""
    raw_prep = full_fit_request.get("prep_gcs_prefix") or full_fit_request.get("gcs_prefix") or "universal"
    clean_prep = normalize_rel_path(str(raw_prep).strip().rstrip("/") or "universal")

    contract = full_fit_request.get("release_training_contract")
    contract = contract if isinstance(contract, Mapping) else {}
    lineage = contract.get("input_lineage")
    lineage = lineage if isinstance(lineage, Mapping) else {}
    raw_seq = full_fit_request.get("sequence_gcs_prefix") or lineage.get("sequence_gcs_prefix")
    clean_seq = (
        normalize_rel_path(str(raw_seq).strip().rstrip("/"))
        if raw_seq is not None and str(raw_seq).strip()
        else None
    )
    return clean_prep, clean_seq


def _derive_full_fit_allowed_prefixes(
    full_fit_request: Mapping[str, Any],
    *,
    cohort_id: str,
    release_models: Iterable[str],
    candidate_version: str | None = None,
) -> tuple[str, ...]:
    """Derive strict allowed GCS upload prefixes from verified request & authorized models."""
    prefixes: list[str] = [canonical_full_fit_prefix(cohort_id)]
    for key in ("artifact_gcs_prefix", "output_gcs_prefix"):
        raw = full_fit_request.get(key)
        if raw is not None and str(raw).strip():
            prefixes.append(normalize_allowed_prefix(str(raw)))
    raw_gcs_prefix = full_fit_request.get("prep_gcs_prefix") or full_fit_request.get("gcs_prefix")
    if raw_gcs_prefix is not None and str(raw_gcs_prefix).strip():
        clean_gcs_prefix = normalize_rel_path(str(raw_gcs_prefix).strip().rstrip("/"))
        prefixes.append(normalize_allowed_prefix(f"{clean_gcs_prefix}/frozen_models"))
    for model_name in release_models:
        prefixes.append(normalize_allowed_prefix(f"universal/{model_artifact_slug(model_name)}"))
    if candidate_version is not None and str(candidate_version).strip():
        safe_ver = validate_safe_segment(candidate_version, field_name="candidate_version")
        prefixes.append(normalize_allowed_prefix(f"models/candidates/{safe_ver}"))
    return tuple(sorted(set(prefixes)))


def verify_full_fit_outbox(
    *,
    outbox_dir: Path,
    full_fit_request: Mapping[str, Any],
    expected_request_sha256: str,
    vm_sha256_manifest: Mapping[str, Any],
    execution_meta: ExecutionMetadata,
    code_tar_commit_sha: str,
    terminal_rel_path: str | None = None,
    expected_producer_runtime: str | None = None,
    expected_gpu_type: str | None = None,
    release_models: Iterable[str] | None = None,
    pit_receipt_sha256: str | None = None,
    pit_contract_version: Any | None = None,
    staged_inputs_dir: Path | None = None,
    bucket: Any | None = None,
    ignore_outbox_paths: Iterable[str] = (),
    receipt_output_path: Path | None = None,
    repo_root: Path | None = None,
) -> VerifiedFullFitOutbox:
    """Run all C5 full-fit checks on a local outbox directory. Fail-closed on any violation."""
    ensure_controller_on_sys_path(repo_root)
    from services.active8_release_training_contract import (
        normalize_release_raw_artifact_receipt,
        validate_release_artifact_receipts,
        validate_release_training_contract,
    )
    from services.alpha_model_roster import validate_order
    from services.r33_monthly_lifecycle import artifacts_missing_pit_binding

    # 0. Verify authorized full_fit_request.json against expected_request_sha256 (B4, fail-closed).
    verified_request_sha256 = verify_authorized_request(full_fit_request, expected_request_sha256)
    expected_run_id, expected_cohort_id, expected_manifest_checksum, expected_cutoff = (
        _extract_request_identities(full_fit_request)
    )

    # Canonical terminal & execution_receipt paths (M2 & B3).
    canonical_terminal_path = canonical_full_fit_terminal_path(
        expected_cohort_id,
        expected_cutoff,
        expected_run_id,
    )
    if terminal_rel_path is not None:
        norm_terminal_path = normalize_rel_path(terminal_rel_path)
        if norm_terminal_path != canonical_terminal_path:
            raise VerificationError(
                "full_fit_terminal_path_noncanonical",
                f"Full-fit terminal path {norm_terminal_path!r} != canonical {canonical_terminal_path!r}",
                details={"actual": norm_terminal_path, "expected": canonical_terminal_path},
            )
    else:
        norm_terminal_path = canonical_terminal_path
    execution_receipt_rel_path = canonical_full_fit_execution_receipt_path(
        expected_cohort_id,
        expected_cutoff,
        expected_run_id,
    )

    norm_code_sha = normalize_commit_sha(code_tar_commit_sha, field_name="code_tar_commit_sha")

    # 1. Recompute Mac sha256 for every file in outbox and match VM sha256 manifest.
    mac_sha_map, parsed_vm = verify_outbox_sha256_manifest(
        outbox_dir,
        vm_sha256_manifest,
        ignore_paths=ignore_outbox_paths,
    )
    if norm_terminal_path not in mac_sha_map:
        raise VerificationError(
            "full_fit_terminal_not_in_outbox",
            f"Terminal payload {norm_terminal_path!r} is missing from verified outbox files",
        )

    # 1b. Early barrier against forbidden prod prefixes, prep/sequence poison inputs, and forbidden extensions.
    req_prep_prefix, req_seq_prefix = _extract_full_fit_prep_and_sequence_prefixes(full_fit_request)
    early_forbidden = [
        p
        for p in sorted(mac_sha_map.keys())
        if is_forbidden_outbox_path(
            p,
            prep_gcs_prefix=req_prep_prefix,
            sequence_gcs_prefix=req_seq_prefix,
        )
    ]
    if early_forbidden:
        raise VerificationError(
            "outbox_path_outside_allowed_prefix",
            f"Outbox contains forbidden or prep/sequence input path(s): {early_forbidden}",
            details={"disallowed_paths": early_forbidden},
        )
    for rel_path in sorted(mac_sha_map.keys()):
        validate_artifact_extension(rel_path)

    read_bucket = bucket if bucket is not None else LocalOutboxBucket(
        outbox_dir,
        staged_inputs_dir=staged_inputs_dir,
    )

    # 2. Validate terminal payload canonical serialization (`json.dumps(payload, sort_keys=True)`).
    try:
        terminal_raw_bytes = read_bucket.blob(norm_terminal_path).download_as_bytes()
        terminal_raw_text = terminal_raw_bytes.decode("utf-8")
        terminal_payload = json.loads(terminal_raw_text)
    except Exception as exc:
        raise VerificationError(
            "full_fit_terminal_unreadable",
            f"Failed to read/parse terminal payload: {exc}",
        ) from exc

    if not isinstance(terminal_payload, dict):
        raise VerificationError("full_fit_terminal_not_object", "Terminal payload JSON must be an object")

    canonical_text = json.dumps(terminal_payload, sort_keys=True)
    if terminal_raw_text != canonical_text:
        raise VerificationError(
            "full_fit_terminal_serialization_noncanonical",
            "Terminal payload bytes do not match exact json.dumps(payload, sort_keys=True)",
        )
    terminal_checksum = sha256_bytes(terminal_raw_bytes)

    # 3. Verify terminal payload run_id, cohort_id, cutoff, manifest_checksum match verified request.
    if str(terminal_payload.get("status") or "").strip().lower() != "completed":
        raise VerificationError(
            "full_fit_terminal_not_completed",
            f"Terminal payload status is {terminal_payload.get('status')!r}, expected 'completed'",
        )

    actual_run_id = str(terminal_payload.get("run_id") or "").strip()
    if actual_run_id != expected_run_id:
        raise VerificationError(
            "full_fit_terminal_run_id_mismatch",
            f"Terminal run_id ({actual_run_id!r}) != request ({expected_run_id!r})",
        )

    resume = terminal_payload.get("oof_lifecycle_resume")
    resume = resume if isinstance(resume, Mapping) else {}
    actual_cohort_id = str(resume.get("cohort_id") or "").strip()
    if actual_cohort_id != expected_cohort_id:
        raise VerificationError(
            "full_fit_terminal_cohort_id_mismatch",
            f"Terminal cohort_id ({actual_cohort_id!r}) != request ({expected_cohort_id!r})",
        )
    if terminal_payload.get("cohort_id") is not None and str(terminal_payload.get("cohort_id")).strip() != expected_cohort_id:
        raise VerificationError(
            "full_fit_terminal_cohort_id_mismatch",
            f"Terminal top-level cohort_id ({terminal_payload.get('cohort_id')!r}) != request ({expected_cohort_id!r})",
        )

    actual_manifest_checksum = str(resume.get("source_manifest_checksum") or "").strip().lower()
    if actual_manifest_checksum != expected_manifest_checksum:
        raise VerificationError(
            "full_fit_terminal_manifest_checksum_mismatch",
            f"Terminal manifest_checksum ({actual_manifest_checksum!r}) != request ({expected_manifest_checksum!r})",
        )
    actual_cutoff = str(resume.get("knowledge_cutoff_date") or "").strip()[:10]
    if actual_cutoff != expected_cutoff:
        raise VerificationError(
            "full_fit_terminal_cutoff_mismatch",
            f"Terminal knowledge_cutoff_date ({actual_cutoff!r}) != request ({expected_cutoff!r})",
        )

    # 4. Validate release_training_contract and exact release_models equality.
    raw_contract = full_fit_request.get("release_training_contract")
    if not isinstance(raw_contract, Mapping):
        raise VerificationError(
            "full_fit_release_contract_missing",
            "full_fit_request missing release_training_contract",
        )
    try:
        verified_contract = validate_release_training_contract(dict(raw_contract))
        expected_order = validate_order(verified_contract["models"])
    except Exception as exc:
        raise VerificationError(
            "full_fit_release_contract_invalid",
            f"validate_release_training_contract failed: {exc}",
        ) from exc

    if release_models is not None:
        explicit_models = tuple(str(m) for m in release_models)
        if set(explicit_models) != set(expected_order) or len(explicit_models) != len(expected_order):
            raise VerificationError(
                "full_fit_release_models_mismatch",
                f"Explicit release_models {list(explicit_models)} != contract models {list(expected_order)}",
            )

    req_promo_models = full_fit_request.get("promotion_eligible_models")
    if req_promo_models is not None:
        if not isinstance(req_promo_models, list):
            raise VerificationError(
                "full_fit_release_models_mismatch",
                "request promotion_eligible_models must be a list when provided",
            )
        promo_set = {str(m).strip() for m in req_promo_models}
        if "" in promo_set or not promo_set <= set(expected_order):
            extra_promo = sorted(promo_set - set(expected_order))
            raise VerificationError(
                "full_fit_release_models_mismatch",
                f"request promotion_eligible_models {req_promo_models} contains model(s) outside contract models {list(expected_order)}: {extra_promo}",
                details={"extra_models": extra_promo, "contract_models": list(expected_order)},
            )

    contract_producer_sha = normalize_commit_sha(
        verified_contract.get("producer_source_sha"),
        field_name="contract_producer_source_sha",
    )
    if norm_code_sha != contract_producer_sha:
        raise VerificationError(
            "full_fit_producer_sha_mismatch",
            f"code_tar_commit_sha ({norm_code_sha}) != contract producer_source_sha ({contract_producer_sha})",
        )

    # 4b. Derive allowed GCS upload prefixes + runner intermediate prefixes strictly from verified request (B2).
    candidate_version_raw = terminal_payload.get("candidate_version")
    candidate_version = str(candidate_version_raw).strip() if candidate_version_raw is not None and str(candidate_version_raw).strip() else None
    allowed_prefixes = _derive_full_fit_allowed_prefixes(
        full_fit_request,
        cohort_id=expected_cohort_id,
        release_models=expected_order,
        candidate_version=candidate_version,
    )
    runner_allowed_prefixes = derive_runner_intermediate_prefixes(
        run_mode="full_fit",
        cohort_id=expected_cohort_id,
        prep_gcs_prefix=req_prep_prefix,
        release_models=expected_order,
        repo_root=repo_root,
    )
    outside_early = [
        p
        for p in sorted(mac_sha_map.keys())
        if not (
            any(p.startswith(pfx) for pfx in allowed_prefixes)
            or any(
                (p.startswith(rp) if rp.endswith("/") else p == rp)
                for rp in runner_allowed_prefixes
            )
        )
    ]
    if outside_early:
        raise VerificationError(
            "outbox_path_outside_allowed_prefix",
            f"Outbox contains file(s) outside allowed GCS prefixes: {outside_early}",
            details={"disallowed_paths": outside_early, "allowed_prefixes": list(allowed_prefixes)},
        )

    # 5. Artifact list matches release_models exactly + hydrate from local outbox files.
    raw_registrations = _collect_terminal_registrations(terminal_payload)
    if set(raw_registrations) != set(expected_order):
        missing_models = sorted(set(expected_order) - set(raw_registrations))
        extra_models = sorted(set(raw_registrations) - set(expected_order))
        raise VerificationError(
            "full_fit_artifact_model_set_mismatch",
            f"Artifact registrations do not match release_models (missing={missing_models}, extra={extra_models})",
            details={"missing_models": missing_models, "extra_models": extra_models},
        )

    ordered_receipts: dict[str, dict[str, Any]] = {}
    metadata_runtimes: dict[str, str | None] = {}
    referenced_paths: set[str] = {norm_terminal_path, execution_receipt_rel_path}

    for model_name in expected_order:
        normalized = normalize_release_raw_artifact_receipt(raw_registrations[model_name])
        raw_art_path = str(normalized.get("artifact_path") or "").strip()
        raw_meta_path = str(normalized.get("metadata_path") or "").strip()
        if not raw_art_path or not raw_meta_path:
            raise VerificationError(
                "full_fit_artifact_path_missing",
                f"Model {model_name} missing artifact_path or metadata_path",
            )
        art_path = normalize_rel_path(raw_art_path)
        meta_path = normalize_rel_path(raw_meta_path)
        referenced_paths.add(art_path)
        referenced_paths.add(meta_path)
        if art_path not in mac_sha_map:
            raise VerificationError(
                "full_fit_artifact_missing_from_outbox",
                f"Artifact {art_path!r} for {model_name} missing from outbox",
            )
        if meta_path not in mac_sha_map:
            raise VerificationError(
                "full_fit_metadata_missing_from_outbox",
                f"Metadata {meta_path!r} for {model_name} missing from outbox",
            )

        declared_checksum = normalize_sha256(normalized.get("checksum"), field_name="artifact_checksum")
        if mac_sha_map[art_path] != declared_checksum:
            raise VerificationError(
                "full_fit_artifact_checksum_mismatch",
                f"On-disk artifact sha256 for {model_name} does not match receipt checksum",
                details={"model": model_name, "disk_sha256": mac_sha_map[art_path], "receipt_sha256": declared_checksum},
            )

        try:
            disk_meta = json.loads(read_bucket.blob(meta_path).download_as_text())
        except Exception as exc:
            raise VerificationError(
                "full_fit_metadata_unreadable",
                f"Failed to read metadata for {model_name}: {exc}",
            ) from exc
        if not isinstance(disk_meta, dict):
            raise VerificationError("full_fit_metadata_invalid", f"Metadata for {model_name} is not a JSON object")

        inline_meta = normalized.get("metadata")
        if isinstance(inline_meta, dict) and inline_meta and inline_meta != disk_meta:
            raise VerificationError(
                "full_fit_metadata_split_brain",
                f"Inline terminal metadata for {model_name} differs from outbox metadata file {meta_path!r}",
            )

        normalized["artifact_path"] = art_path
        normalized["metadata_path"] = meta_path
        normalized["metadata"] = disk_meta
        ordered_receipts[model_name] = normalized

        rt = disk_meta.get("producer_runtime")
        metadata_runtimes[f"artifact_meta:{model_name}"] = (
            str(rt).strip() if rt is not None and str(rt).strip() else None
        )

    # 5b. Partition verified outbox files into:
    # - Publish bucket (`referenced_paths`): uploaded & verified with full M7 Artifact Format Gate.
    # - Known local-only intermediate bucket: SHA-verified, listed in receipt, NOT uploaded.
    # - Anything in NEITHER bucket (or any prep/sequence input path): REJECTED fail-closed!
    frozen_referenced = frozenset(referenced_paths)
    publish_sha_map, local_only_intermediate_files = partition_verified_outbox_paths(
        mac_sha_map,
        outbox_dir=outbox_dir,
        run_mode="full_fit",
        cohort_id=expected_cohort_id,
        prep_gcs_prefix=req_prep_prefix,
        sequence_gcs_prefix=req_seq_prefix,
        allowed_upload_prefixes=allowed_prefixes,
        referenced_paths=frozen_referenced,
        runner_allowed_prefixes=runner_allowed_prefixes,
    )

    # 6. Run REAL repo validator: active8_release_training_contract.validate_release_artifact_receipts.
    try:
        validated_receipts = validate_release_artifact_receipts(
            contract=verified_contract,
            receipts=ordered_receipts,
        )
    except Exception as exc:
        raise VerificationError(
            "full_fit_release_receipts_invalid",
            f"validate_release_artifact_receipts rejected receipts: {exc}",
        ) from exc

    # 7. Run REAL repo validator: r33_monthly_lifecycle.artifacts_missing_pit_binding -> MUST be empty.
    expected_pit_sha, expected_pit_version = _extract_pit_binding_expectation(
        full_fit_request,
        pit_receipt_sha256=pit_receipt_sha256,
        pit_contract_version=pit_contract_version,
    )
    registry_for_pit = {
        "artifacts": {
            model_name: {"metadata_path": validated_receipts["receipts"][model_name]["metadata_path"]}
            for model_name in expected_order
        }
    }
    unbound_models = artifacts_missing_pit_binding(
        read_bucket,
        registry_for_pit,
        receipt_sha256=expected_pit_sha,
        contract_version=expected_pit_version,
    )
    if unbound_models:
        raise VerificationError(
            "full_fit_pit_binding_missing",
            f"artifacts_missing_pit_binding failed for models: {unbound_models}",
            details={"missing_models": unbound_models},
        )

    # 8. Enforce single uniform producer_runtime across ALL outbox files & metadata.
    optional_runtimes: dict[str, str | None] = {}
    if execution_meta.producer_runtime is not None:
        optional_runtimes["execution_meta"] = execution_meta.producer_runtime
    if terminal_payload.get("producer_runtime") is not None:
        optional_runtimes["terminal_payload"] = str(terminal_payload.get("producer_runtime"))

    required_runtimes: dict[str, str | None] = dict(parsed_vm.runtime_by_path)
    if any(v is not None for v in metadata_runtimes.values()):
        required_runtimes.update(metadata_runtimes)
    else:
        optional_runtimes.update(metadata_runtimes)

    uniform_runtime = verify_uniform_producer_runtime(
        required_observations=required_runtimes,
        optional_observations=optional_runtimes,
        expected_runtime=expected_producer_runtime,
    )

    # 8b. Card #996 §4: When expected_gpu_type is specified, verify actual GPU type before publishing.
    if expected_gpu_type is not None:
        from .common import validate_receipt_gpu_type

        exp_gpu = validate_receipt_gpu_type(expected_gpu_type, field_name="expected_gpu_type")
        if execution_meta.gpu_type != exp_gpu:
            raise VerificationError(
                "full_fit_gpu_type_mismatch",
                f"Expected full-fit gpu_type={exp_gpu!r}, got {execution_meta.gpu_type!r}",
                details={"expected_gpu_type": exp_gpu, "actual_gpu_type": execution_meta.gpu_type},
            )

    # 9. Emit deterministic execution_receipt.json (B1 & B3).
    receipt = build_execution_receipt(
        run_mode="full_fit",
        producer_runtime=uniform_runtime,
        execution_meta=execution_meta,
        file_sha256_map=publish_sha_map,
        local_only_intermediate_files=local_only_intermediate_files,
        request_sha256=verified_request_sha256,
        cohort_id=expected_cohort_id,
        run_id=expected_run_id,
        knowledge_cutoff_date=expected_cutoff,
        manifest_checksum=expected_manifest_checksum,
        terminal_payload_checksum=terminal_checksum,
        producer_source_sha=contract_producer_sha,
        verification_summary={
            "terminal_path": norm_terminal_path,
            "execution_receipt_path": execution_receipt_rel_path,
            "request_sha256": verified_request_sha256,
            "release_models": list(expected_order),
            "contract_checksum": validated_receipts["contract_checksum"],
            "pit_receipt_sha256": expected_pit_sha,
            "pit_contract_version": expected_pit_version,
            "artifacts_missing_pit_binding": [],
            "canonical_terminal_serialization": True,
        },
    )
    if receipt_output_path is not None:
        write_execution_receipt(receipt, receipt_output_path)

    return VerifiedFullFitOutbox(
        outbox_dir=Path(outbox_dir).resolve(),
        terminal_rel_path=norm_terminal_path,
        execution_receipt_rel_path=execution_receipt_rel_path,
        run_id=expected_run_id,
        cohort_id=expected_cohort_id,
        knowledge_cutoff_date=expected_cutoff,
        request_sha256=verified_request_sha256,
        manifest_checksum=expected_manifest_checksum,
        terminal_payload_checksum=terminal_checksum,
        producer_source_sha=contract_producer_sha,
        producer_runtime=uniform_runtime,
        release_models=expected_order,
        file_sha256_map=publish_sha_map,
        allowed_gcs_prefixes=allowed_prefixes,
        referenced_rel_paths=frozen_referenced,
        execution_receipt=receipt,
        local_only_intermediate_files=local_only_intermediate_files,
        receipt_output_path=Path(receipt_output_path).resolve() if receipt_output_path is not None else None,
    )
