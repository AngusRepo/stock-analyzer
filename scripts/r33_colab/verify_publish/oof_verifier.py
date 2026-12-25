"""OOF outbox verifier calling the real StockVision controller validators.

Implements SPEC §2.4 (OOF verification) + CR r1 hardening (B1-B4, M1-M2):
- Authorized request binding: recomputes C4 canonical `request_sha256` and verifies exact match
  with `expected_request_sha256`, plus binds `cohort_id`, `model_set`, challengers, windows
  (`train_start`/`test_end`), and `prep_gcs_prefix`.
- Canonical manifest path check: `walk_forward/oof_cohorts/<cohort_id>/manifest.json`.
- Mandatory external anchors: `expected_producer_source_sha` (explicit / request / staged
  `prep/manifest.json`) and `expected_rows_per_family` (fail-closed if missing).
- Strict upload path whitelist + manifest reference check (rejects out-of-scope and stray files).
- Mac-vs-VM sha256 manifest integrity check across every outbox file.
- Single uniform `producer_runtime` across all outbox files, manifest, and npz metadata.
- Real repo validators:
    * `load_verified_oof_manifest(require_formal_lineage=True, expected_producer_source_sha=...)`
    * `load_oof_prediction_rows`
    * `r33_roster_selection.family_attestations`
    * `r33_roster_selection.candidate_oof`
- 4-way `producer_source_sha` consistency anchored to independent expected SHA.
- Fold completeness, 100% row coverage, 0 challengers cancelled.
- R5d cohort producer stamping: stamps canonical `"producer": "colab"` into cohort `manifest.json`,
  re-signs `manifest_checksum`, and re-verifies the stamped bytes via `load_verified_oof_manifest`.
- Emits deterministic `execution_receipt.json` targeting canonical
  `walk_forward/oof_cohorts/<cohort_id>/execution_receipt.json`.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping

import polars as pl

from .common import (
    CANONICAL_COLAB_PRODUCER,
    ExecutionMetadata,
    LocalOutboxBucket,
    VerificationError,
    build_execution_receipt,
    canonical_oof_cohort_prefix,
    canonical_oof_execution_receipt_path,
    canonical_oof_manifest_path,
    ensure_controller_on_sys_path,
    is_hex40,
    normalize_allowed_prefix,
    normalize_commit_sha,
    normalize_producer_runtime,
    normalize_rel_path,
    scoped_source_sha,
    sha256_bytes,
    stamp_oof_manifest_producer,
    validate_cohort_id,
    validate_outbox_upload_scope,
    validate_published_oof_manifest_bytes,
    verify_authorized_request,
    verify_outbox_sha256_manifest,
    verify_uniform_producer_runtime,
    write_execution_receipt,
)
from .artifact_gate import load_oof_npz

_CANCEL_REASON_TOKENS = ("tail_cap", "cancel", "budget_exceeded", "timeout")


@dataclass(frozen=True)
class VerifiedOofOutbox:
    """Verified OOF outbox ready for dry-run inspection or write-once publishing."""

    outbox_dir: Path
    manifest_rel_path: str
    execution_receipt_rel_path: str
    cohort_id: str
    request_sha256: str
    manifest_checksum: str
    producer: str
    producer_source_sha: str
    producer_runtime: str
    file_sha256_map: dict[str, str]
    allowed_gcs_prefixes: tuple[str, ...]
    referenced_rel_paths: frozenset[str]
    execution_receipt: dict[str, Any]
    published_manifest_bytes: bytes
    window_ids: tuple[int, ...]
    family_models: tuple[str, ...]
    challenger_models: tuple[str, ...]
    rows_per_family: dict[str, int]
    rows_per_challenger: dict[str, int]
    receipt_output_path: Path | None = None


class _SingleBlobOverrideBlob:
    """Read-only blob returning in-memory stamped bytes for re-verification."""

    def __init__(self, name: str, raw: bytes) -> None:
        self.name = name
        self._raw = raw

    def exists(self) -> bool:
        return True

    def download_as_bytes(self) -> bytes:
        return self._raw

    def download_as_text(self, encoding: str = "utf-8") -> str:
        return self._raw.decode(encoding)


class _SingleBlobOverrideBucket:
    """Read-only bucket overlay substituting one in-memory blob path for real controller re-verification."""

    def __init__(self, base_bucket: Any, override_path: str, override_bytes: bytes) -> None:
        self._base = base_bucket
        self._override_path = normalize_rel_path(override_path)
        self._override_bytes = bytes(override_bytes)

    def blob(self, name: str) -> Any:
        if normalize_rel_path(name) == self._override_path:
            return _SingleBlobOverrideBlob(self._override_path, self._override_bytes)
        return self._base.blob(name)

    def list_blobs(self, *args: Any, **kwargs: Any) -> Any:
        return self._base.list_blobs(*args, **kwargs)


def _load_npz_metadata(bucket: Any, path: str) -> dict[str, Any]:
    raw = bucket.blob(path).download_as_bytes()
    data = load_oof_npz(raw, legacy=False)
    if "metadata" not in data:
        raise VerificationError(
            "oof_npz_metadata_missing",
            f"OOF npz {path!r} missing required 'metadata' array",
        )
    return json.loads(str(data["metadata"].item()))


def _is_cancel_reason(reason: Any) -> bool:
    text = str(reason or "").strip().lower()
    return any(token in text for token in _CANCEL_REASON_TOKENS)


def _read_staged_prep_manifest(staged_inputs_dir: Path | None, prep_gcs_prefix: str) -> dict[str, Any] | None:
    """Read trusted prep/manifest.json strictly from `staged_inputs_dir` (never `outbox_dir`)."""
    if staged_inputs_dir is None:
        return None
    base = Path(staged_inputs_dir).resolve()
    rel = normalize_rel_path(f"{prep_gcs_prefix.rstrip('/')}/prep/manifest.json")
    candidate = (base / rel).resolve()
    try:
        candidate.relative_to(base)
    except ValueError as exc:
        raise VerificationError("invalid_relative_path", f"Staged prep path escapes staged_inputs_dir: {rel}") from exc
    if not candidate.is_file():
        return None
    try:
        doc = json.loads(candidate.read_text(encoding="utf-8"))
    except Exception as exc:
        raise VerificationError("oof_staged_prep_manifest_unreadable", f"Failed to parse staged prep manifest: {exc}") from exc
    if not isinstance(doc, dict):
        raise VerificationError("oof_staged_prep_manifest_invalid", "Staged prep manifest must be a JSON object")
    return doc


def _normalize_challenger_names(
    raw_items: Iterable[Any],
    *,
    slots_map: Mapping[str, str],
) -> tuple[str, ...]:
    valid_names = set(slots_map.values())
    resolved: list[str] = []
    for raw in raw_items:
        token = str(raw or "").strip()
        if not token:
            raise VerificationError("oof_request_challengers_invalid", "Empty challenger entry in oof_request")
        if token in slots_map:
            name = slots_map[token]
        elif token in valid_names:
            name = token
        else:
            raise VerificationError(
                "oof_request_challengers_invalid",
                f"Unknown challenger in oof_request: {token!r}",
            )
        if name not in resolved:
            resolved.append(name)
    return tuple(sorted(resolved))


def _derive_oof_allowed_prefixes(oof_request: Mapping[str, Any], cohort_id: str) -> tuple[str, ...]:
    prefixes: list[str] = [canonical_oof_cohort_prefix(cohort_id)]
    for key in ("artifact_gcs_prefix", "output_gcs_prefix"):
        raw = oof_request.get(key)
        if raw is not None and str(raw).strip():
            prefixes.append(normalize_allowed_prefix(str(raw)))
    return tuple(sorted(set(prefixes)))


def verify_oof_outbox(
    *,
    outbox_dir: Path,
    oof_request: Mapping[str, Any],
    expected_request_sha256: str,
    vm_sha256_manifest: Mapping[str, Any],
    code_tar_commit_sha: str,
    execution_meta: ExecutionMetadata,
    manifest_rel_path: str | None = None,
    expected_producer_source_sha: str | None = None,
    expected_producer_runtime: str | None = None,
    expected_window_ids: Iterable[int] | None = None,
    expected_fold_count: int | None = None,
    expected_rows_per_family: int | None = None,
    expected_rows_per_fold: Mapping[str, int] | None = None,
    expected_challenger_slots: Iterable[str] | None = None,
    staged_inputs_dir: Path | None = None,
    bucket: Any | None = None,
    ignore_outbox_paths: Iterable[str] = (),
    receipt_output_path: Path | None = None,
    repo_root: Path | None = None,
) -> VerifiedOofOutbox:
    """Run all C5 OOF checks on a local outbox directory. Fail-closed on any violation."""
    ensure_controller_on_sys_path(repo_root)
    from services import r33_roster_selection
    from services.active8_oof_cohort_materializer import (
        load_oof_prediction_rows,
        load_verified_oof_manifest,
    )
    from services.active8_release_model_profiles import VARIANT_DATA_TRANSFORMS
    from services.alpha_model_roster import (
        R33_CHALLENGER_SLOTS,
        R33_RETIRED_CHALLENGER_SLOTS,
        R33_VARIANT_CHALLENGER_BASE,
    )
    from services.formal_feature_contract import R33_PROFILE
    from services.r33_monthly_lifecycle import oof_frame

    # 0. Verify authorized oof_request.json against expected_request_sha256 (B4, fail-closed).
    verified_request_sha256 = verify_authorized_request(oof_request, expected_request_sha256)
    req_cohort_id = validate_cohort_id(oof_request.get("cohort_id"))

    raw_req_models = oof_request.get("models") if oof_request.get("models") is not None else oof_request.get("model_set")
    if not isinstance(raw_req_models, list) or not raw_req_models or not all(
        isinstance(m, str) and m.strip() for m in raw_req_models
    ):
        raise VerificationError(
            "oof_request_models_missing",
            "Verified oof_request must contain a non-empty `models` (or `model_set`) list",
        )
    req_models = tuple(str(m).strip() for m in raw_req_models)

    raw_req_prep_prefix = str(oof_request.get("prep_gcs_prefix") or "").strip().rstrip("/")
    if not raw_req_prep_prefix:
        raise VerificationError(
            "oof_request_prep_prefix_missing",
            "Verified oof_request missing `prep_gcs_prefix`",
        )
    req_prep_prefix = normalize_rel_path(raw_req_prep_prefix)

    raw_req_seq_prefix = str(oof_request.get("sequence_gcs_prefix") or "").strip().rstrip("/")
    req_seq_prefix = normalize_rel_path(raw_req_seq_prefix) if raw_req_seq_prefix else None

    raw_req_windows = oof_request.get("windows")
    if not isinstance(raw_req_windows, list) or not raw_req_windows:
        raise VerificationError(
            "oof_request_windows_missing",
            "Verified oof_request must contain a non-empty `windows` list",
        )
    req_windows_by_id: dict[int, dict[str, Any]] = {}
    for entry in raw_req_windows:
        if not isinstance(entry, Mapping) or "window_id" not in entry:
            raise VerificationError("oof_request_windows_invalid", "Each request window must be a mapping with window_id")
        wid = int(entry["window_id"])
        if wid in req_windows_by_id:
            raise VerificationError("oof_request_duplicate_window_id", f"Duplicate window_id {wid} in oof_request")
        train_start = str(entry.get("train_start") or "").strip()
        test_end = str(entry.get("test_end") or "").strip()
        if not train_start or not test_end:
            raise VerificationError(
                "oof_request_window_bounds_missing",
                f"Request window w{wid} must specify train_start and test_end",
            )
        req_windows_by_id[wid] = {
            "window_id": wid,
            "train_start": train_start,
            "train_end": str(entry.get("train_end") or "").strip() or None,
            "test_start": str(entry.get("test_start") or "").strip() or None,
            "test_end": test_end,
        }
    req_window_ids = sorted(req_windows_by_id)

    active_r33_challengers = tuple(
        sorted(
            name
            for slot, name in R33_CHALLENGER_SLOTS.items()
            if slot not in R33_RETIRED_CHALLENGER_SLOTS
        )
    )
    req_profile_schema = str(oof_request.get("model_profile_schema_version") or "").strip()

    req_challengers: tuple[str, ...]
    if oof_request.get("challenger_models_disabled") is True:
        req_challengers = ()
    elif "challenger_models" in oof_request and oof_request.get("challenger_models") is not None:
        raw_req_challengers = oof_request.get("challenger_models")
        if not isinstance(raw_req_challengers, list):
            raise VerificationError("oof_request_challengers_invalid", "challenger_models must be a list")
        if raw_req_challengers:
            req_challengers = _normalize_challenger_names(
                raw_req_challengers,
                slots_map=R33_CHALLENGER_SLOTS,
            )
        elif expected_challenger_slots is not None:
            req_challengers = _normalize_challenger_names(
                expected_challenger_slots,
                slots_map=R33_CHALLENGER_SLOTS,
            )
        elif req_profile_schema == R33_PROFILE:
            # Matches modal_app.py:3958-3959: `payload.get("challenger_models") or list(challenger_slots)`.
            req_challengers = active_r33_challengers
        else:
            req_challengers = ()
    elif expected_challenger_slots is not None:
        req_challengers = _normalize_challenger_names(
            expected_challenger_slots,
            slots_map=R33_CHALLENGER_SLOTS,
        )
    elif req_profile_schema == R33_PROFILE:
        # F1: When prod omits `challenger_models` and `challenger_models_disabled` is not True under
        # R33_PROFILE, orchestrator runs all active R33 lifecycle challenger slots (all 7).
        req_challengers = active_r33_challengers
    else:
        req_challengers = ()

    # Canonical manifest & receipt paths (M2 & B3).
    canonical_manifest_path = canonical_oof_manifest_path(req_cohort_id)
    if manifest_rel_path is not None:
        norm_manifest_path = normalize_rel_path(manifest_rel_path)
        if norm_manifest_path != canonical_manifest_path:
            raise VerificationError(
                "oof_manifest_path_noncanonical",
                f"OOF manifest path {norm_manifest_path!r} != canonical {canonical_manifest_path!r}",
                details={"actual": norm_manifest_path, "expected": canonical_manifest_path},
            )
    else:
        norm_manifest_path = canonical_manifest_path
    execution_receipt_rel_path = canonical_oof_execution_receipt_path(req_cohort_id)

    norm_code_sha = normalize_commit_sha(code_tar_commit_sha, field_name="code_tar_commit_sha")

    # Mandatory independent anchors (M1 — no fail-open defaults!).
    staged_prep_manifest = _read_staged_prep_manifest(staged_inputs_dir, req_prep_prefix)
    producer_sha_anchors: dict[str, str] = {}
    if expected_producer_source_sha is not None and str(expected_producer_source_sha).strip():
        producer_sha_anchors["cli_arg"] = normalize_commit_sha(
            expected_producer_source_sha,
            field_name="expected_producer_source_sha",
        )
    if oof_request.get("producer_source_sha") is not None and str(oof_request.get("producer_source_sha")).strip():
        producer_sha_anchors["oof_request"] = normalize_commit_sha(
            oof_request.get("producer_source_sha"),
            field_name="oof_request_producer_source_sha",
        )
    if staged_prep_manifest is not None and str(staged_prep_manifest.get("producer_source_sha") or "").strip():
        producer_sha_anchors["staged_prep_manifest"] = normalize_commit_sha(
            staged_prep_manifest.get("producer_source_sha"),
            field_name="staged_prep_producer_source_sha",
        )
    if not producer_sha_anchors:
        raise VerificationError(
            "oof_expected_producer_sha_missing",
            "expected_producer_source_sha is required (provide --expected-producer-sha or staged prep/manifest.json)",
        )
    if len(set(producer_sha_anchors.values())) > 1:
        raise VerificationError(
            "oof_expected_producer_sha_conflict",
            f"Conflicting producer_source_sha anchors: {producer_sha_anchors}",
            details={"anchors": producer_sha_anchors},
        )
    anchored_expected_sha = next(iter(producer_sha_anchors.values()))

    rows_anchors: dict[str, int] = {}
    if expected_rows_per_family is not None:
        rows_val = int(expected_rows_per_family)
        if rows_val <= 0:
            raise VerificationError("oof_expected_rows_per_family_invalid", "expected_rows_per_family must be > 0")
        rows_anchors["cli_arg"] = rows_val
    if oof_request.get("expected_rows_per_family") is not None:
        rows_val = int(oof_request["expected_rows_per_family"])
        if rows_val <= 0:
            raise VerificationError("oof_expected_rows_per_family_invalid", "oof_request.expected_rows_per_family must be > 0")
        rows_anchors["oof_request"] = rows_val
    if staged_prep_manifest is not None and staged_prep_manifest.get("expected_rows_per_family") is not None:
        rows_val = int(staged_prep_manifest["expected_rows_per_family"])
        if rows_val <= 0:
            raise VerificationError("oof_expected_rows_per_family_invalid", "staged prep expected_rows_per_family must be > 0")
        rows_anchors["staged_prep_manifest"] = rows_val
    if expected_rows_per_fold is not None:
        req_fold_keys = {f"w{wid}" for wid in req_window_ids}
        if req_fold_keys.issubset(set(expected_rows_per_fold.keys())):
            total_from_folds = sum(int(expected_rows_per_fold[k]) for k in req_fold_keys)
            if total_from_folds <= 0:
                raise VerificationError("oof_expected_rows_per_family_invalid", "expected_rows_per_fold sum must be > 0")
            rows_anchors["expected_rows_per_fold"] = total_from_folds
    if not rows_anchors:
        raise VerificationError(
            "oof_expected_rows_per_family_missing",
            "expected_rows_per_family is required (provide --expected-rows-per-family or include it in verified request)",
        )
    if len(set(rows_anchors.values())) > 1:
        raise VerificationError(
            "oof_expected_rows_per_family_conflict",
            f"Conflicting expected_rows_per_family anchors: {rows_anchors}",
            details={"anchors": rows_anchors},
        )
    anchored_expected_rows_per_family = next(iter(rows_anchors.values()))

    # 1. Recompute Mac sha256 for every file in outbox and match VM sha256 manifest.
    mac_sha_map, parsed_vm = verify_outbox_sha256_manifest(
        outbox_dir,
        vm_sha256_manifest,
        ignore_paths=ignore_outbox_paths,
    )
    if norm_manifest_path not in mac_sha_map:
        raise VerificationError(
            "oof_manifest_not_in_outbox",
            f"OOF manifest {norm_manifest_path!r} is missing from verified outbox files",
        )

    # 1b. Early prefix whitelist + M7 Artifact Format Gate (B2 & M7):
    # Runs BEFORE any ml-controller validator touches outbox files (blocks dtype=object .npz & forbidden extensions).
    allowed_prefixes = _derive_oof_allowed_prefixes(oof_request, req_cohort_id)
    validate_outbox_upload_scope(
        mac_sha_map.keys(),
        allowed_prefixes=allowed_prefixes,
        outbox_dir=outbox_dir,
    )

    # 2. Point GCS shim/adapter at local outbox (+ optional read-only staged inputs for prep/manifest.json).
    read_bucket = bucket if bucket is not None else LocalOutboxBucket(
        outbox_dir,
        staged_inputs_dir=staged_inputs_dir,
    )

    # 3. Parse manifest and verify independent 4-way SHA anchor + request binding + REAL validator.
    try:
        raw_manifest = json.loads(read_bucket.blob(norm_manifest_path).download_as_bytes().decode("utf-8"))
    except Exception as exc:
        raise VerificationError("oof_manifest_unreadable", f"Failed to parse OOF manifest: {exc}") from exc

    prep_block = raw_manifest.get("prep_manifest") if isinstance(raw_manifest.get("prep_manifest"), dict) else {}
    prep_sha = str(prep_block.get("producer_source_sha") or "").strip().lower()
    if not is_hex40(prep_sha):
        raise VerificationError(
            "oof_prep_producer_sha_invalid",
            "prep_manifest.producer_source_sha is missing or not 40-hex",
        )
    if prep_sha != anchored_expected_sha:
        raise VerificationError(
            "oof_prep_producer_sha_mismatch",
            f"prep producer_source_sha ({prep_sha}) != expected ({anchored_expected_sha})",
            details={"prep_sha": prep_sha, "expected_sha": anchored_expected_sha},
        )
    if norm_code_sha != prep_sha:
        raise VerificationError(
            "oof_code_tar_producer_sha_mismatch",
            f"code_tar_commit_sha ({norm_code_sha}) != prep producer_source_sha ({prep_sha})",
            details={"code_tar_commit_sha": norm_code_sha, "prep_sha": prep_sha},
        )

    with scoped_source_sha(norm_code_sha):
        try:
            manifest, _ = load_verified_oof_manifest(
                norm_manifest_path,
                bucket=read_bucket,
                require_formal_lineage=True,
                expected_producer_source_sha=anchored_expected_sha,
            )
        except Exception as exc:
            raise VerificationError(
                "oof_manifest_validation_failed",
                f"load_verified_oof_manifest rejected manifest: {exc}",
            ) from exc

    # 3b. Bind manifest identity, model_set, prep_gcs_prefix, and optional schema fields to verified oof_request (B4).
    actual_cohort_id = validate_cohort_id(manifest.get("cohort_id"))
    if actual_cohort_id != req_cohort_id:
        raise VerificationError(
            "oof_request_cohort_id_mismatch",
            f"Manifest cohort_id ({actual_cohort_id!r}) != request ({req_cohort_id!r})",
            details={"manifest_cohort_id": actual_cohort_id, "request_cohort_id": req_cohort_id},
        )
    actual_models = tuple(str(m) for m in (manifest.get("model_set") or ()))
    if actual_models != req_models:
        raise VerificationError(
            "oof_request_model_set_mismatch",
            f"Manifest model_set {list(actual_models)} != request models {list(req_models)}",
            details={"manifest_models": list(actual_models), "request_models": list(req_models)},
        )
    actual_prep_prefix = normalize_rel_path(str(manifest.get("prep_gcs_prefix") or "").rstrip("/"))
    if actual_prep_prefix != req_prep_prefix:
        raise VerificationError(
            "oof_request_prep_prefix_mismatch",
            f"Manifest prep_gcs_prefix ({actual_prep_prefix!r}) != request ({req_prep_prefix!r})",
            details={"manifest_prep_prefix": actual_prep_prefix, "request_prep_prefix": req_prep_prefix},
        )
    if req_seq_prefix is not None:
        actual_seq_prefix = normalize_rel_path(str(manifest.get("sequence_gcs_prefix") or "").rstrip("/"))
        if actual_seq_prefix != req_seq_prefix:
            raise VerificationError(
                "oof_request_sequence_prefix_mismatch",
                f"Manifest sequence_gcs_prefix ({actual_seq_prefix!r}) != request ({req_seq_prefix!r})",
            )
    if oof_request.get("model_profile_schema_version"):
        req_profile = str(oof_request["model_profile_schema_version"]).strip()
        actual_profile = str(manifest.get("model_profile_schema_version") or "").strip()
        if actual_profile != req_profile:
            raise VerificationError(
                "oof_request_profile_schema_mismatch",
                f"Manifest model_profile_schema_version ({actual_profile!r}) != request ({req_profile!r})",
            )

    # 4. Fold completeness & exact request window bounds check (B4).
    windows = manifest.get("windows") or []
    if not isinstance(windows, list) or not windows:
        raise VerificationError("oof_windows_empty", "Manifest contains no windows")

    raw_window_ids = [int(w["window_id"]) for w in windows]
    if len(set(raw_window_ids)) != len(raw_window_ids):
        raise VerificationError(
            "oof_duplicate_window_id",
            f"Duplicate window_id values in manifest: {raw_window_ids}",
        )
    sorted_window_ids = sorted(raw_window_ids)

    aggregate = manifest.get("aggregate") if isinstance(manifest.get("aggregate"), dict) else {}
    if aggregate.get("oof_cohort_ready") is not True:
        raise VerificationError("oof_cohort_not_ready", "aggregate.oof_cohort_ready is not True")
    if aggregate.get("oof_failed_folds"):
        raise VerificationError(
            "oof_failed_folds_present",
            f"Manifest reports failed folds: {aggregate.get('oof_failed_folds')}",
        )
    if int(aggregate.get("n_windows_total") or 0) != len(windows):
        raise VerificationError(
            "oof_missing_fold",
            f"aggregate.n_windows_total ({aggregate.get('n_windows_total')}) != len(windows) ({len(windows)})",
        )
    if int(aggregate.get("oof_ready_folds") or 0) != len(windows):
        raise VerificationError(
            "oof_missing_fold",
            f"aggregate.oof_ready_folds ({aggregate.get('oof_ready_folds')}) != len(windows) ({len(windows)})",
        )

    if expected_window_ids is not None:
        exp_ids = sorted(int(w) for w in expected_window_ids)
        if sorted_window_ids != exp_ids:
            raise VerificationError(
                "oof_missing_fold",
                f"Manifest window_ids {sorted_window_ids} != expected {exp_ids}",
                details={"actual": sorted_window_ids, "expected": exp_ids},
            )
    if expected_fold_count is not None:
        exp_ids = list(range(int(expected_fold_count)))
        if sorted_window_ids != exp_ids:
            raise VerificationError(
                "oof_missing_fold",
                f"Manifest window_ids {sorted_window_ids} != expected 0..{int(expected_fold_count) - 1}",
                details={"actual": sorted_window_ids, "expected": exp_ids},
            )
    if sorted_window_ids != req_window_ids:
        raise VerificationError(
            "oof_missing_fold",
            f"Manifest window_ids {sorted_window_ids} != authorized request windows {req_window_ids}",
            details={"actual": sorted_window_ids, "expected": req_window_ids},
        )
    if expected_window_ids is None and expected_fold_count is None:
        contiguous = list(range(len(windows)))
        if sorted_window_ids != contiguous:
            raise VerificationError(
                "oof_missing_fold",
                f"Non-contiguous window_ids {sorted_window_ids}; expected {contiguous}",
                details={"actual": sorted_window_ids, "expected": contiguous},
            )

    for window in windows:
        wid = int(window["window_id"])
        fold_id = f"w{wid}"
        req_w = req_windows_by_id[wid]
        train_range = window.get("train_range")
        test_range = window.get("test_range")
        if not isinstance(train_range, list) or len(train_range) != 2 or not isinstance(test_range, list) or len(test_range) != 2:
            raise VerificationError(
                "oof_request_window_bounds_mismatch",
                f"Window {fold_id} missing valid train_range/test_range pairs",
            )
        if str(train_range[0]).strip() != req_w["train_start"]:
            raise VerificationError(
                "oof_request_window_bounds_mismatch",
                f"Window {fold_id} train_start ({train_range[0]!r}) != request ({req_w['train_start']!r})",
            )
        if req_w["train_end"] is not None and str(train_range[1]).strip() != req_w["train_end"]:
            raise VerificationError(
                "oof_request_window_bounds_mismatch",
                f"Window {fold_id} train_end ({train_range[1]!r}) != request ({req_w['train_end']!r})",
            )
        if req_w["test_start"] is not None and str(test_range[0]).strip() != req_w["test_start"]:
            raise VerificationError(
                "oof_request_window_bounds_mismatch",
                f"Window {fold_id} test_start ({test_range[0]!r}) != request ({req_w['test_start']!r})",
            )
        if str(test_range[1]).strip() != req_w["test_end"]:
            raise VerificationError(
                "oof_request_window_bounds_mismatch",
                f"Window {fold_id} test_end ({test_range[1]!r}) != request ({req_w['test_end']!r})",
            )

    # 5. Window-level producer_source_sha check (source #2 of 4-way SHA consistency).
    for window in windows:
        fold_id = f"w{window['window_id']}"
        win_sha = str(window.get("source_producer_source_sha") or "").strip().lower()
        if not is_hex40(win_sha) or win_sha != prep_sha:
            raise VerificationError(
                "oof_window_producer_sha_mismatch",
                f"Window {fold_id} source_producer_source_sha ({win_sha!r}) != prep SHA ({prep_sha})",
                details={"fold_id": fold_id, "window_sha": win_sha, "prep_sha": prep_sha},
            )

    # 6. Run REAL repo validator: load_oof_prediction_rows (also validates prep/manifest.json & family npz).
    try:
        prediction_rows = load_oof_prediction_rows(manifest, bucket=read_bucket)
    except Exception as exc:
        raise VerificationError(
            "oof_prediction_rows_failed",
            f"load_oof_prediction_rows rejected outbox: {exc}",
        ) from exc

    if not prediction_rows:
        raise VerificationError("oof_prediction_rows_empty", "No OOF prediction rows loaded")

    # 7. Run REAL repo validator: r33_roster_selection.family_attestations.
    try:
        fam_attestations = r33_roster_selection.family_attestations(manifest, read_bucket)
    except Exception as exc:
        raise VerificationError(
            "oof_family_attestations_failed",
            f"r33_roster_selection.family_attestations failed: {exc}",
        ) from exc

    family_models = tuple(manifest["model_set"])
    expected_folds = [f"w{wid}" for wid in sorted_window_ids]
    for model_name in family_models:
        model_att = fam_attestations.get(model_name) or {}
        for fold_id in expected_folds:
            entry = model_att.get(fold_id)
            if not isinstance(entry, dict) or not entry.get("train_label_known_max"):
                raise VerificationError(
                    "oof_family_attestation_missing",
                    f"Missing train_label_known_max attestation for {model_name}:{fold_id}",
                )
            if not (str(entry["train_label_known_max"]) < str(entry.get("test_start") or "")):
                raise VerificationError(
                    "oof_family_attestation_leakage",
                    f"train_label_known_max ({entry['train_label_known_max']}) >= test_start ({entry.get('test_start')}) for {model_name}:{fold_id}",
                )

    # 8. Run REAL repo validator: r33_roster_selection.candidate_oof.
    empty_limit_up = pl.DataFrame(
        {"prediction_date": [], "symbol": []},
        schema={"prediction_date": pl.String, "symbol": pl.String},
    )
    family_df = oof_frame(prediction_rows, empty_limit_up)
    try:
        combined_oof, challenger_attest, (challenger_rows_read, challenger_rows_dropped) = (
            r33_roster_selection.candidate_oof(manifest, bucket=read_bucket, family=family_df)
        )
    except Exception as exc:
        raise VerificationError(
            "oof_candidate_oof_failed",
            f"r33_roster_selection.candidate_oof failed: {exc}",
        ) from exc

    # 9. Verify 0 challengers cancelled & exact match with authorized request challengers (B4).
    if aggregate.get("cancelled_challengers"):
        raise VerificationError(
            "oof_challenger_cancelled",
            f"Aggregate reports cancelled challengers: {aggregate.get('cancelled_challengers')}",
        )

    expected_slots = (
        tuple(expected_challenger_slots)
        if expected_challenger_slots is not None
        else None
    )
    challenger_artifact_paths: list[tuple[str, str, str]] = []
    for window in windows:
        fold_id = f"w{window['window_id']}"
        if window.get("cancelled_challengers"):
            raise VerificationError(
                "oof_challenger_cancelled",
                f"Window {fold_id} reports cancelled challengers: {window.get('cancelled_challengers')}",
            )
        ch_metrics = window.get("challenger_metrics") or {}
        if expected_slots is not None:
            missing_slots = [slot for slot in expected_slots if slot not in ch_metrics]
            if missing_slots:
                raise VerificationError(
                    "oof_challenger_missing",
                    f"Window {fold_id} missing expected challenger slots: {missing_slots}",
                )
        active_window_challengers: list[str] = []
        for slot, metric in sorted(ch_metrics.items()):
            if slot in R33_RETIRED_CHALLENGER_SLOTS:
                continue
            name = R33_CHALLENGER_SLOTS.get(slot)
            if name is None:
                raise VerificationError("oof_challenger_slot_unknown", f"Unknown challenger slot {slot} in {fold_id}")
            metric = metric or {}
            status = str(metric.get("status") or "missing").strip().lower()
            reason = metric.get("reason")
            if status != "ready" or not metric.get("oof_artifact") or _is_cancel_reason(reason):
                raise VerificationError(
                    "oof_challenger_cancelled",
                    f"Challenger {name} ({slot}) not ready in {fold_id}: status={status!r}, reason={reason!r}",
                    details={"fold_id": fold_id, "slot": slot, "model": name, "status": status, "reason": reason},
                )
            active_window_challengers.append(name)
            challenger_artifact_paths.append((fold_id, name, normalize_rel_path(str(metric["oof_artifact"]))))

        if req_challengers is not None and tuple(sorted(active_window_challengers)) != req_challengers:
            raise VerificationError(
                "oof_request_challengers_mismatch",
                f"Window {fold_id} active challengers {sorted(active_window_challengers)} != request {list(req_challengers)}",
                details={
                    "fold_id": fold_id,
                    "actual": sorted(active_window_challengers),
                    "expected": list(req_challengers),
                },
            )

    for ch_name, fold_map in sorted(challenger_attest.items()):
        for fold_id, entry in sorted((fold_map or {}).items()):
            if entry.get("status") != "ready" or _is_cancel_reason(entry.get("reason")):
                raise VerificationError(
                    "oof_challenger_cancelled",
                    f"Challenger attestation not ready for {ch_name}:{fold_id}: {entry}",
                )
            if not entry.get("train_label_known_max") or not (
                str(entry["train_label_known_max"]) < str(entry.get("test_start") or "")
            ):
                raise VerificationError(
                    "oof_challenger_attestation_leakage",
                    f"Challenger attestation invalid for {ch_name}:{fold_id}: {entry}",
                )

    # 10. Source #3 of 4-way SHA consistency (all family & challenger npz metadata) + collect producer_runtime.
    optional_runtimes: dict[str, str | None] = {}
    if execution_meta.producer_runtime is not None:
        optional_runtimes["execution_meta"] = execution_meta.producer_runtime
    if manifest.get("producer_runtime") is not None:
        optional_runtimes["manifest"] = str(manifest.get("producer_runtime"))

    referenced_paths: set[str] = {norm_manifest_path, execution_receipt_rel_path}
    npz_runtimes: dict[str, str | None] = {}
    for window in windows:
        fold_id = f"w{window['window_id']}"
        if window.get("producer_runtime") is not None:
            optional_runtimes[f"window:{fold_id}"] = str(window.get("producer_runtime"))
        model_metrics = window.get("model_metrics") or {}
        for model_name in family_models:
            metric = model_metrics.get(model_name) or {}
            if metric.get("producer_runtime") is not None:
                optional_runtimes[f"model_metric:{fold_id}:{model_name}"] = str(metric.get("producer_runtime"))
            art_path = normalize_rel_path(str(metric["oof_artifact"]))
            referenced_paths.add(art_path)
            if art_path not in mac_sha_map:
                raise VerificationError(
                    "oof_artifact_not_in_outbox",
                    f"Family artifact {art_path!r} is missing from verified VM outbox manifest",
                )
            meta = _load_npz_metadata(read_bucket, art_path)
            npz_sha = str(meta.get("producer_source_sha") or "").strip().lower()
            if not is_hex40(npz_sha) or npz_sha != prep_sha:
                raise VerificationError(
                    "oof_npz_producer_sha_mismatch",
                    f"Family npz {model_name}:{fold_id} producer_source_sha ({npz_sha!r}) != prep SHA ({prep_sha})",
                    details={"fold_id": fold_id, "model": model_name, "npz_sha": npz_sha, "prep_sha": prep_sha},
                )
            npz_runtimes[f"npz:{fold_id}:{model_name}"] = (
                str(meta.get("producer_runtime")).strip()
                if meta.get("producer_runtime") is not None and str(meta.get("producer_runtime")).strip()
                else None
            )

        ch_metrics = window.get("challenger_metrics") or {}
        for slot, metric in sorted(ch_metrics.items()):
            if slot in R33_RETIRED_CHALLENGER_SLOTS:
                continue
            metric = metric or {}
            if metric.get("producer_runtime") is not None:
                optional_runtimes[f"challenger_metric:{fold_id}:{slot}"] = str(metric.get("producer_runtime"))

    for fold_id, ch_name, art_path in challenger_artifact_paths:
        referenced_paths.add(art_path)
        if art_path not in mac_sha_map:
            raise VerificationError(
                "oof_artifact_not_in_outbox",
                f"Challenger artifact {art_path!r} is missing from verified VM outbox manifest",
            )
        meta = _load_npz_metadata(read_bucket, art_path)
        npz_sha = str(meta.get("producer_source_sha") or "").strip().lower()
        if not is_hex40(npz_sha) or npz_sha != prep_sha:
            raise VerificationError(
                "oof_npz_producer_sha_mismatch",
                f"Challenger npz {ch_name}:{fold_id} producer_source_sha ({npz_sha!r}) != prep SHA ({prep_sha})",
                details={"fold_id": fold_id, "model": ch_name, "npz_sha": npz_sha, "prep_sha": prep_sha},
            )
        npz_runtimes[f"npz:{fold_id}:{ch_name}"] = (
            str(meta.get("producer_runtime")).strip()
            if meta.get("producer_runtime") is not None and str(meta.get("producer_runtime")).strip()
            else None
        )

    # 10b. Strict reference check (B2): reject ANY unreferenced stray file in outbox!
    frozen_referenced = frozenset(referenced_paths)
    validate_outbox_upload_scope(
        mac_sha_map.keys(),
        allowed_prefixes=allowed_prefixes,
        referenced_paths=frozen_referenced,
        outbox_dir=outbox_dir,
    )

    # If ANY npz carries producer_runtime, require ALL npz files to carry the same uniform runtime.
    any_npz_runtime = any(v is not None for v in npz_runtimes.values())
    required_runtimes: dict[str, str | None] = dict(parsed_vm.runtime_by_path)
    if any_npz_runtime:
        required_runtimes.update(npz_runtimes)
    else:
        optional_runtimes.update(npz_runtimes)

    uniform_runtime = verify_uniform_producer_runtime(
        required_observations=required_runtimes,
        optional_observations=optional_runtimes,
        expected_runtime=expected_producer_runtime,
    )

    # 11. 100% row coverage across folds, families, and challengers.
    if challenger_rows_dropped != 0:
        raise VerificationError(
            "oof_insufficient_row_coverage",
            f"Challenger OOF dropped {challenger_rows_dropped} rows unaligned with family keys",
            details={"challenger_rows_read": challenger_rows_read, "challenger_rows_dropped": challenger_rows_dropped},
        )

    for window in windows:
        fold_id = f"w{window['window_id']}"
        for model_name in family_models:
            metric = (window.get("model_metrics") or {}).get(model_name) or {}
            cov = metric.get("coverage")
            if cov is not None and float(cov) < 1.0 - 1e-12:
                raise VerificationError(
                    "oof_insufficient_row_coverage",
                    f"Family {model_name}:{fold_id} coverage={cov} < 1.0",
                    details={"fold_id": fold_id, "model": model_name, "coverage": float(cov)},
                )
        for slot, metric in sorted((window.get("challenger_metrics") or {}).items()):
            if slot in R33_RETIRED_CHALLENGER_SLOTS:
                continue
            cov = (metric or {}).get("coverage")
            if cov is not None and float(cov) < 1.0 - 1e-12:
                raise VerificationError(
                    "oof_insufficient_row_coverage",
                    f"Challenger {slot}:{fold_id} coverage={cov} < 1.0",
                    details={"fold_id": fold_id, "slot": slot, "coverage": float(cov)},
                )

    rows_per_family: dict[str, int] = {m: 0 for m in family_models}
    challenger_models = tuple(sorted(challenger_attest.keys()))
    rows_per_challenger: dict[str, int] = {m: 0 for m in challenger_models}

    for fold_id in expected_folds:
        fold_df = combined_oof.filter(pl.col("fold_id") == fold_id)
        reference_keys: set[tuple[str, str]] | None = None
        for model_name in family_models:
            part = fold_df.filter(pl.col("model_name") == model_name)
            n_rows = part.height
            if n_rows <= 0:
                raise VerificationError(
                    "oof_insufficient_row_coverage",
                    f"Zero rows for {model_name} in fold {fold_id}",
                )
            keys = set(zip(part["prediction_date"].to_list(), part["symbol"].to_list()))
            if len(keys) != n_rows:
                raise VerificationError(
                    "oof_duplicate_prediction_keys",
                    f"Duplicate (prediction_date, symbol) rows for {model_name} in {fold_id}",
                )
            if expected_rows_per_fold is not None and fold_id in expected_rows_per_fold:
                exp_n = int(expected_rows_per_fold[fold_id])
                if n_rows != exp_n:
                    raise VerificationError(
                        "oof_insufficient_row_coverage",
                        f"Fold {fold_id} {model_name} has {n_rows} rows, expected {exp_n}",
                        details={"fold_id": fold_id, "model": model_name, "actual": n_rows, "expected": exp_n},
                    )
            if reference_keys is None:
                reference_keys = keys
            elif keys != reference_keys:
                raise VerificationError(
                    "oof_insufficient_row_coverage",
                    f"Fold {fold_id} {model_name} key coverage mismatch ({len(keys)} vs {len(reference_keys)})",
                    details={
                        "fold_id": fold_id,
                        "model": model_name,
                        "missing_count": len(reference_keys - keys),
                        "extra_count": len(keys - reference_keys),
                    },
                )
            rows_per_family[model_name] += n_rows

        assert reference_keys is not None
        non_etf_keys = {(d, s) for (d, s) in reference_keys if not str(s).startswith("00")}
        for ch_name in challenger_models:
            part = fold_df.filter(pl.col("model_name") == ch_name)
            keys = set(zip(part["prediction_date"].to_list(), part["symbol"].to_list()))
            if len(keys) != part.height:
                raise VerificationError(
                    "oof_duplicate_prediction_keys",
                    f"Duplicate (prediction_date, symbol) rows for challenger {ch_name} in {fold_id}",
                )
            variant_info = R33_VARIANT_CHALLENGER_BASE.get(ch_name)
            variant_steps = (
                tuple(s.strip() for s in str(VARIANT_DATA_TRANSFORMS.get(variant_info[1], "")).split("+") if s.strip())
                if variant_info
                else ()
            )
            expected_ch_keys = non_etf_keys if "exclude_etf" in variant_steps else reference_keys
            if keys != expected_ch_keys:
                raise VerificationError(
                    "oof_insufficient_row_coverage",
                    f"Challenger {ch_name} in {fold_id} coverage mismatch ({len(keys)} vs {len(expected_ch_keys)})",
                    details={
                        "fold_id": fold_id,
                        "model": ch_name,
                        "missing_count": len(expected_ch_keys - keys),
                        "extra_count": len(keys - expected_ch_keys),
                    },
                )
            rows_per_challenger[ch_name] += part.height

    for model_name, actual_total in rows_per_family.items():
        if actual_total != anchored_expected_rows_per_family:
            raise VerificationError(
                "oof_insufficient_row_coverage",
                f"Total rows for {model_name} is {actual_total}, expected {anchored_expected_rows_per_family}",
                details={"model": model_name, "actual": actual_total, "expected": anchored_expected_rows_per_family},
            )

    # 11b. R5d: Stamp canonical `producer` ("colab") into cohort manifest.json, re-sign `manifest_checksum`,
    # and re-verify the stamped manifest bytes through the REAL controller `load_verified_oof_manifest`.
    canonical_producer = normalize_producer_runtime(uniform_runtime)
    if canonical_producer != CANONICAL_COLAB_PRODUCER:
        raise VerificationError(
            "oof_manifest_producer_invalid",
            f"Normalized producer must be {CANONICAL_COLAB_PRODUCER!r}, got {canonical_producer!r}",
            details={"producer_runtime": uniform_runtime, "normalized": canonical_producer},
        )
    stamped_manifest, published_manifest_bytes = stamp_oof_manifest_producer(
        manifest,
        producer=canonical_producer,
    )
    validate_published_oof_manifest_bytes(
        published_manifest_bytes,
        expected_producer=canonical_producer,
        expected_manifest_checksum=str(stamped_manifest["manifest_checksum"]),
        expected_cohort_id=actual_cohort_id,
    )
    with scoped_source_sha(norm_code_sha):
        try:
            reverified_manifest, _ = load_verified_oof_manifest(
                norm_manifest_path,
                bucket=_SingleBlobOverrideBucket(read_bucket, norm_manifest_path, published_manifest_bytes),
                require_formal_lineage=True,
                expected_producer_source_sha=anchored_expected_sha,
            )
        except Exception as exc:
            raise VerificationError(
                "oof_stamped_manifest_validation_failed",
                f"load_verified_oof_manifest rejected producer-stamped manifest: {exc}",
            ) from exc
    if reverified_manifest.get("producer") != canonical_producer:
        raise VerificationError(
            "oof_manifest_producer_missing",
            f"Re-verified cohort manifest producer {reverified_manifest.get('producer')!r} != {canonical_producer!r}",
        )
    published_manifest_checksum = str(reverified_manifest["manifest_checksum"])
    if published_manifest_checksum != str(stamped_manifest["manifest_checksum"]):
        raise VerificationError(
            "oof_manifest_checksum_mismatch",
            "Re-verified stamped manifest_checksum disagreed with stamped payload checksum",
        )

    vm_manifest_sha256 = mac_sha_map[norm_manifest_path]
    published_manifest_sha256 = sha256_bytes(published_manifest_bytes)
    published_file_sha_map = dict(mac_sha_map)
    published_file_sha_map[norm_manifest_path] = published_manifest_sha256

    # 12. Build (and optionally write) deterministic execution_receipt.json (B1 & B3).
    receipt = build_execution_receipt(
        run_mode="oof",
        producer_runtime=uniform_runtime,
        execution_meta=execution_meta,
        file_sha256_map=published_file_sha_map,
        request_sha256=verified_request_sha256,
        cohort_id=actual_cohort_id,
        manifest_checksum=published_manifest_checksum,
        producer_source_sha=prep_sha,
        verification_summary={
            "manifest_path": norm_manifest_path,
            "manifest_producer": canonical_producer,
            "vm_manifest_sha256": vm_manifest_sha256,
            "published_manifest_sha256": published_manifest_sha256,
            "execution_receipt_path": execution_receipt_rel_path,
            "request_sha256": verified_request_sha256,
            "window_ids": sorted_window_ids,
            "family_models": list(family_models),
            "challenger_models": list(challenger_models),
            "rows_per_family": rows_per_family,
            "rows_per_challenger": rows_per_challenger,
            "expected_rows_per_family": anchored_expected_rows_per_family,
            "challengers_cancelled": 0,
            "four_way_sha_verified": True,
        },
    )
    if receipt_output_path is not None:
        write_execution_receipt(receipt, receipt_output_path)

    return VerifiedOofOutbox(
        outbox_dir=Path(outbox_dir).resolve(),
        manifest_rel_path=norm_manifest_path,
        execution_receipt_rel_path=execution_receipt_rel_path,
        cohort_id=actual_cohort_id,
        request_sha256=verified_request_sha256,
        manifest_checksum=published_manifest_checksum,
        producer=canonical_producer,
        producer_source_sha=prep_sha,
        producer_runtime=uniform_runtime,
        file_sha256_map=published_file_sha_map,
        allowed_gcs_prefixes=allowed_prefixes,
        referenced_rel_paths=frozen_referenced,
        execution_receipt=receipt,
        published_manifest_bytes=published_manifest_bytes,
        window_ids=tuple(sorted_window_ids),
        family_models=family_models,
        challenger_models=challenger_models,
        rows_per_family=rows_per_family,
        rows_per_challenger=rows_per_challenger,
        receipt_output_path=Path(receipt_output_path).resolve() if receipt_output_path is not None else None,
    )
