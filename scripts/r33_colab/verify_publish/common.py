"""Shared verification primitives, local outbox GCS adapter, and execution receipt builder.

Strictly local/read-only helpers for C5 (`scripts/r33_colab/verify_publish/`).
Never logs, stores, or prints any GCS bucket name.
"""
from __future__ import annotations

import contextlib
import copy
import fnmatch
import hashlib
import json
import os
import re
import sys
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Sequence

EXECUTION_RECEIPT_SCHEMA = "r33-colab-execution-receipt-v1"
# Contract shared with C6 (`ml-controller/services/r33_monthly_lifecycle.py`):
# C6 cross-env guard strictly requires both `producer_runtime` and `lock_sha256`.
EXECUTION_RECEIPT_REQUIRED_FIELDS: tuple[str, ...] = ("producer_runtime", "lock_sha256")
CANONICAL_COLAB_PRODUCER = "colab"
REDACTED_BUCKET_TOKEN = "<redacted-bucket>"
VALID_GPU_TYPES: frozenset[str] = frozenset({"A100", "L4"})


def validate_receipt_gpu_type(value: Any, *, field_name: str = "gpu_type") -> str:
    """Strictly validate receipt GPU type (`'A100'` or `'L4'`, exact uppercase; fail-closed)."""
    if not isinstance(value, str) or value not in VALID_GPU_TYPES:
        raise VerificationError(
            f"invalid_{field_name}",
            f"{field_name} must be exact 'A100' or 'L4', got {value!r}",
            details={field_name: value},
        )
    return value

# Global production / serving prefixes that Colab outbox uploads MUST NEVER touch,
# even if referenced by a tampered manifest/terminal or request field.
FORBIDDEN_UPLOAD_PREFIXES: tuple[str, ...] = (
    "universal/serving/",
    "universal/registry/",
    "market_regime/",
)
FORBIDDEN_UPLOAD_EXACT_PATHS: frozenset[str] = frozenset({
    "universal/feature_pool.json",
    "universal/shap_audit.json",
})

_PREP_INPUT_SHARD_DIR_RE = re.compile(
    r"^universal/(?:canonical_adjusted_v\d+|oof_forward_prep_v\d+)/[^/]+/prep(?:/|$)"
)
_OOF_FOLD_RESULTS_SUFFIX_RE = re.compile(r"^fold_results/w\d+\.json$")
_OOF_FOLD_SIDECAR_SUFFIX_RE = re.compile(
    r"^w\d+/[a-z0-9_]+(?:\.evidence\.json|\.asof-predictions\.json|\.[0-9a-f]{64}\.zip)$"
)

_HEX40_RE = re.compile(r"^[0-9a-f]{40}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_GS_URI_RE = re.compile(r"gs://[^/\s\"'<>]+")
_GCS_API_BUCKET_RE = re.compile(r"(/b/)([^/\s\"'<>]+)")
_SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_MODEL_SLUG_RE = re.compile(r"^[a-z0-9_]+$")


class VerificationError(ValueError):
    """Fail-closed verification rejection with a stable machine-readable code."""

    def __init__(self, code: str, message: str, *, details: Mapping[str, Any] | None = None) -> None:
        self.code = str(code)
        self.details = dict(details or {})
        super().__init__(f"{self.code}: {message}")


@dataclass(frozen=True)
class ExecutionMetadata:
    """Deterministic provenance and resource metadata recorded in execution_receipt.json.

    All fields (including `elapsed_s` and CU values) MUST come from fixed run inputs
    (e.g. VM `run.json` or explicit CLI arguments), never from a live wall clock or live API.
    """

    lock_sha256: str
    code_tar_sha256: str
    shim_sha256: str
    elapsed_s: float
    cu_delta: float | None = None
    cu_before: float | None = None
    cu_after: float | None = None
    producer_runtime: str | None = None
    gpu_type: str | None = None
    authorization_source: str | None = None
    equivalence_source: str | None = None
    equivalence_table_sha256: str | None = None

    def resolved_cu_delta(self) -> float:
        if self.cu_delta is not None:
            return round(float(self.cu_delta), 6)
        if self.cu_before is not None and self.cu_after is not None:
            return round(float(self.cu_after) - float(self.cu_before), 6)
        raise VerificationError(
            "execution_metadata_cu_delta_missing",
            "cu_delta or both cu_before and cu_after must be provided",
        )


def ensure_controller_on_sys_path(repo_root: Path | None = None) -> Path:
    """Ensure `<repo>/ml-controller` is on `sys.path` so real repo validators can be imported."""
    root = Path(repo_root).resolve() if repo_root is not None else Path(__file__).resolve().parents[3]
    controller_dir = root / "ml-controller"
    if not controller_dir.is_dir():
        raise VerificationError(
            "controller_dir_missing",
            f"ml-controller directory not found under {root}",
        )
    controller_str = str(controller_dir)
    if controller_str not in sys.path:
        sys.path.insert(0, controller_str)
    return controller_dir


def is_hex40(value: Any) -> bool:
    return isinstance(value, str) and bool(_HEX40_RE.match(value.strip().lower()))


def is_hex64(value: Any) -> bool:
    return isinstance(value, str) and bool(_HEX64_RE.match(value.strip().lower()))


def normalize_sha256(value: Any, *, field_name: str = "sha256") -> str:
    raw = str(value or "").strip().lower().removeprefix("sha256:")
    if not is_hex64(raw):
        raise VerificationError(
            f"invalid_{field_name}",
            f"{field_name} must be a 64-char lowercase hex sha256",
        )
    return raw


def normalize_commit_sha(value: Any, *, field_name: str = "producer_source_sha") -> str:
    raw = str(value or "").strip().lower()
    if not is_hex40(raw):
        raise VerificationError(
            f"invalid_{field_name}",
            f"{field_name} must be a 40-char lowercase hex git commit SHA",
        )
    return raw


def normalize_rel_path(path: str) -> str:
    """Normalize a GCS-style relative object path and block path traversal."""
    cleaned = str(path or "").strip()
    if not cleaned or cleaned.startswith("/") or "\\" in cleaned or "://" in cleaned:
        raise VerificationError("invalid_relative_path", f"Disallowed relative path: {path!r}")
    parts = [part for part in cleaned.split("/") if part]
    if not parts or any(part in {".", ".."} for part in parts):
        raise VerificationError("invalid_relative_path", f"Path traversal disallowed: {path!r}")
    return "/".join(parts)


def validate_cohort_id(cohort_id: Any) -> str:
    normalized = str(cohort_id or "").strip()
    if not normalized or any(tok in normalized for tok in ("/", "\\", "..")) or normalized in {".", ".."}:
        raise VerificationError("invalid_cohort_id", f"Disallowed cohort_id: {cohort_id!r}")
    return normalized


def validate_run_id(run_id: Any) -> str:
    normalized = str(run_id or "").strip()
    if not normalized or any(tok in normalized for tok in ("/", "\\", "..")) or normalized in {".", ".."}:
        raise VerificationError("invalid_run_id", f"Disallowed run_id: {run_id!r}")
    return normalized


def validate_iso_date(value: Any, *, field_name: str = "knowledge_cutoff_date") -> str:
    normalized = str(value or "").strip()[:10]
    try:
        parsed = date.fromisoformat(normalized)
    except ValueError as exc:
        raise VerificationError(f"invalid_{field_name}", f"{field_name} must be YYYY-MM-DD, got {value!r}") from exc
    if parsed.isoformat() != normalized:
        raise VerificationError(f"invalid_{field_name}", f"{field_name} must be YYYY-MM-DD, got {value!r}")
    return normalized


def validate_safe_segment(value: Any, *, field_name: str = "segment") -> str:
    normalized = str(value or "").strip()
    if not normalized or normalized in {".", ".."} or not _SAFE_SEGMENT_RE.fullmatch(normalized):
        raise VerificationError(f"invalid_{field_name}", f"{field_name} is not a safe path segment: {value!r}")
    return normalized


def model_artifact_slug(model_name: str) -> str:
    """Match `ml-service/app/serving_resolver._folder` slug normalization."""
    slug = str(model_name or "").strip().lower().replace("-", "_")
    if not slug or not _MODEL_SLUG_RE.fullmatch(slug) or slug in {"serving", "registry"}:
        raise VerificationError("invalid_model_slug", f"Disallowed model artifact slug for {model_name!r}")
    return slug


# Canonical GCS path helpers matching C4 (`ml-controller/services/external_producer.py`)
# and C6 (`ml-controller/services/r33_monthly_lifecycle.py`).
def canonical_oof_cohort_prefix(cohort_id: str) -> str:
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/"


def canonical_oof_manifest_path(cohort_id: str) -> str:
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/manifest.json"


def canonical_oof_execution_receipt_path(cohort_id: str) -> str:
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/execution_receipt.json"


def canonical_full_fit_prefix(cohort_id: str) -> str:
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/full_fit/"


def canonical_full_fit_terminal_path(cohort_id: str, knowledge_cutoff_date: str, run_id: str) -> str:
    cid = validate_cohort_id(cohort_id)
    cutoff = validate_iso_date(knowledge_cutoff_date)
    rid = validate_run_id(run_id)
    return f"walk_forward/oof_cohorts/{cid}/full_fit/{cutoff}.{rid}.terminal.json"


def canonical_full_fit_execution_receipt_path(cohort_id: str, knowledge_cutoff_date: str, run_id: str) -> str:
    cid = validate_cohort_id(cohort_id)
    cutoff = validate_iso_date(knowledge_cutoff_date)
    rid = validate_run_id(run_id)
    return f"walk_forward/oof_cohorts/{cid}/full_fit/{cutoff}.{rid}.execution_receipt.json"


def canonical_request_json(payload: Mapping[str, Any]) -> str:
    """Canonical JSON encoding matching C4 `external_producer.canonical_request_json`."""
    unsigned = {key: value for key, value in payload.items() if key != "request_sha256"}
    return json.dumps(unsigned, sort_keys=True, allow_nan=False)


def compute_request_sha256(payload: Mapping[str, Any]) -> str:
    """Deterministic SHA-256 matching C4 `external_producer.compute_request_sha256`."""
    try:
        encoded = canonical_request_json(payload).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise VerificationError("request_canonicalization_failed", f"Request cannot be canonically encoded: {exc}") from exc
    return hashlib.sha256(encoded).hexdigest()


def verify_authorized_request(
    request_payload: Mapping[str, Any] | None,
    expected_request_sha256: str | None,
) -> str:
    """Verify request document matches Wei's authorized `expected_request_sha256` (fail-closed)."""
    if not isinstance(request_payload, Mapping) or not request_payload:
        raise VerificationError(
            "authorized_request_missing",
            "Authorized request JSON object is required",
        )
    if expected_request_sha256 is None or not str(expected_request_sha256).strip():
        raise VerificationError(
            "expected_request_sha256_missing",
            "expected_request_sha256 is required (fail-closed)",
        )
    expected_sha = normalize_sha256(expected_request_sha256, field_name="expected_request_sha256")
    computed_sha = compute_request_sha256(request_payload)

    embedded_raw = request_payload.get("request_sha256")
    if embedded_raw is not None:
        embedded_sha = normalize_sha256(embedded_raw, field_name="request_sha256")
        if embedded_sha != computed_sha:
            raise VerificationError(
                "request_embedded_sha256_mismatch",
                f"Request embedded request_sha256 ({embedded_sha}) != recomputed ({computed_sha})",
                details={"embedded_sha256": embedded_sha, "computed_sha256": computed_sha},
            )

    if computed_sha != expected_sha:
        raise VerificationError(
            "request_sha256_mismatch",
            f"Recomputed request_sha256 ({computed_sha}) != expected ({expected_sha})",
            details={"computed_sha256": computed_sha, "expected_sha256": expected_sha},
        )
    return computed_sha


def normalize_allowed_prefix(prefix: str) -> str:
    """Normalize an allowed upload prefix to `<clean>/` and reject forbidden global prefixes."""
    raw = str(prefix or "").strip()
    if not raw or "://" in raw:
        raise VerificationError("invalid_allowed_prefix", f"Disallowed upload prefix: {prefix!r}")
    norm = normalize_rel_path(raw.rstrip("/")) + "/"
    for forbidden in FORBIDDEN_UPLOAD_PREFIXES:
        if norm.startswith(forbidden) or forbidden.startswith(norm):
            raise VerificationError(
                "forbidden_upload_prefix",
                f"Upload prefix {norm!r} overlaps forbidden prefix {forbidden!r}",
            )
    return norm


def is_prep_or_sequence_input_path(
    path: str,
    *,
    prep_gcs_prefix: str | None = None,
    sequence_gcs_prefix: str | None = None,
) -> bool:
    """Return True iff `path` targets a prep or sequence INPUT location (CR r1 Must-Fix 1).

    Prep and sequence input paths MUST NEVER be accepted as allowed upload prefixes or
    known local-only intermediate files, preventing Colab-returned poison inputs from
    entering or bypassing the outbox boundary.
    """
    norm = normalize_rel_path(path)
    if prep_gcs_prefix is not None and str(prep_gcs_prefix).strip():
        clean_prep = normalize_rel_path(str(prep_gcs_prefix).strip().rstrip("/"))
        prep_input_root = f"{clean_prep}/prep"
        if norm == prep_input_root or norm.startswith(f"{prep_input_root}/"):
            return True
    if sequence_gcs_prefix is not None and str(sequence_gcs_prefix).strip():
        clean_seq = normalize_rel_path(str(sequence_gcs_prefix).strip().rstrip("/"))
        if norm == clean_seq or norm.startswith(f"{clean_seq}/"):
            return True
    if norm == "universal/sequence_long" or norm.startswith("universal/sequence_long/"):
        return True
    if _PREP_INPUT_SHARD_DIR_RE.match(norm):
        return True
    return False


def _matches_prefix_or_exact(norm_path: str, allowed_entries: Iterable[str]) -> bool:
    for raw in allowed_entries:
        cleaned = str(raw or "").strip()
        if not cleaned:
            continue
        if cleaned.endswith("/"):
            dir_prefix = normalize_rel_path(cleaned.rstrip("/")) + "/"
            if norm_path.startswith(dir_prefix):
                return True
        else:
            if norm_path == normalize_rel_path(cleaned):
                return True
    return False


def is_forbidden_outbox_path(
    path: str,
    *,
    prep_gcs_prefix: str | None = None,
    sequence_gcs_prefix: str | None = None,
) -> bool:
    """Return True iff `path` hits a forbidden prod prefix/path or prep/sequence input path."""
    norm = normalize_rel_path(path)
    if norm in FORBIDDEN_UPLOAD_EXACT_PATHS or any(
        norm.startswith(fp) for fp in FORBIDDEN_UPLOAD_PREFIXES
    ):
        return True
    return is_prep_or_sequence_input_path(
        norm,
        prep_gcs_prefix=prep_gcs_prefix,
        sequence_gcs_prefix=sequence_gcs_prefix,
    )


def derive_runner_intermediate_prefixes(
    *,
    run_mode: str,
    cohort_id: str,
    prep_gcs_prefix: str,
    window_ids: Sequence[int] = (),
    release_models: Sequence[str] | None = None,
    repo_root: Path | None = None,
) -> tuple[str, ...]:
    """Derive runner frozen `allowed_outbox_prefixes` from C2 shim / C3 outbox_filter."""
    from scripts.r33_colab.runner.outbox_filter import derive_allowed_outbox_prefixes_from_shim

    clean_prep = normalize_rel_path(str(prep_gcs_prefix or "universal").strip().rstrip("/"))
    return derive_allowed_outbox_prefixes_from_shim(
        run_mode=run_mode,
        cohort_id=validate_cohort_id(cohort_id),
        prep_prefix=clean_prep,
        window_ids=window_ids,
        release_models=release_models,
        repo_root=repo_root,
    )


def is_known_local_intermediate_path(
    path: str,
    *,
    run_mode: str,
    cohort_id: str,
    prep_gcs_prefix: str,
    sequence_gcs_prefix: str | None = None,
    runner_allowed_prefixes: Sequence[str] = (),
) -> bool:
    """Return True iff an unreferenced outbox path is a known runner local-only intermediate file.

    Security invariants:
    - NEVER accepts forbidden production prefixes/paths (`universal/serving/`, `universal/registry/`,
      `market_regime/`, `universal/feature_pool.json`, `universal/shap_audit.json`).
    - NEVER accepts prep or sequence input paths (CR r1 Must-Fix 1).
    - NEVER accepts arbitrary stray files under `walk_forward/oof_cohorts/<cohort>/` (only
      explicit `fold_results/w<id>.json` in OOF mode; NONE in full_fit mode).
    - In OOF mode under `{prep}/oof/<cohort>/`, accepts ONLY exact known runner sidecars
      (`.evidence.json`, `.asof-predictions.json`, `.<sha64>.zip`, `fold_results/w<id>.json`).
    - In full_fit mode, NEVER treats unreferenced files under `universal/<slug>/` or
      `walk_forward/oof_cohorts/<cohort>/` as known intermediates (those prefixes contain
      ONLY terminal-referenced release artifacts/metadata, terminal.json, and receipt).
    """
    norm = normalize_rel_path(path)
    if is_forbidden_outbox_path(
        norm,
        prep_gcs_prefix=prep_gcs_prefix,
        sequence_gcs_prefix=sequence_gcs_prefix,
    ):
        return False

    if not _matches_prefix_or_exact(norm, runner_allowed_prefixes):
        return False

    clean_cohort = validate_cohort_id(cohort_id)
    clean_prep = normalize_rel_path(str(prep_gcs_prefix or "universal").strip().rstrip("/"))
    cohort_prefix = canonical_oof_cohort_prefix(clean_cohort)

    if norm.startswith(cohort_prefix):
        if run_mode != "oof":
            return False
        suffix = norm[len(cohort_prefix):]
        return bool(_OOF_FOLD_RESULTS_SUFFIX_RE.fullmatch(suffix))

    oof_data_prefix = f"{clean_prep}/oof/{clean_cohort}/"
    if norm.startswith(oof_data_prefix):
        if run_mode != "oof":
            return False
        suffix = norm[len(oof_data_prefix):]
        return bool(
            _OOF_FOLD_SIDECAR_SUFFIX_RE.fullmatch(suffix)
            or _OOF_FOLD_RESULTS_SUFFIX_RE.fullmatch(suffix)
        )

    if run_mode == "full_fit":
        # In full_fit, unreferenced files under `universal/<slug>/` (serving artifact directory),
        # `universal/models/`, or `universal/model_pool.json` are NEVER silently ignored.
        if norm.startswith("universal/"):
            if clean_prep == "universal":
                # Only explicit bookkeeping dirs/files under bare `universal/` are intermediates.
                allowed_bare_universal = (
                    "universal/manifests/",
                    "universal/oos/",
                    "universal/frozen_models/",
                    "universal/ic_history/",
                    "universal/ic_tracking.json",
                )
                return _matches_prefix_or_exact(norm, allowed_bare_universal)
            # Nested prep prefix (e.g. `universal/canonical_adjusted_v6/<run>`): allow only
            # intermediate paths under `{clean_prep}/...`, NEVER arbitrary `universal/<slug>/...`!
            return norm.startswith(f"{clean_prep}/")
        return True

    # run_mode == "oof": remaining runner_allowed_prefixes are frozen_models/, manifests/, oos/,
    # ic_tracking.json, ic_history/, training_call_journal/, meta/, {prep}/{slug}/, universal/{non_tree_slug}/.
    return True


def partition_verified_outbox_paths(
    mac_sha_map: Mapping[str, str],
    *,
    outbox_dir: Path,
    run_mode: str,
    cohort_id: str,
    prep_gcs_prefix: str,
    sequence_gcs_prefix: str | None = None,
    allowed_upload_prefixes: Iterable[str],
    referenced_paths: Iterable[str],
    runner_allowed_prefixes: Sequence[str],
) -> tuple[dict[str, str], tuple[dict[str, Any], ...]]:
    """Partition verified outbox files into `(publish_sha_map, local_only_intermediate_entries)`.

    Every file in `mac_sha_map` must fall into EXACTLY ONE bucket:
    1. Publish bucket (`referenced_paths`): validated strictly against `allowed_upload_prefixes`,
       `referenced_paths`, and full M7 Artifact Format Gate.
    2. Local-only intermediate bucket: known runner intermediate files (SHA already verified
       against VM manifest, forbidden extensions rejected, prep/sequence inputs forbidden).
       Returned with deterministic `{path, sha256, bytes}` records for receipt listing and NOT uploaded.
    3. Anything else fails closed (`outbox_path_outside_allowed_prefix` or `outbox_unreferenced_file`).
    """
    from .artifact_gate import validate_artifact_extension

    norm_upload_prefixes = tuple(sorted({normalize_allowed_prefix(p) for p in allowed_upload_prefixes}))
    norm_referenced = frozenset(normalize_rel_path(p) for p in referenced_paths)
    root = Path(outbox_dir).resolve()

    publish_sha_map: dict[str, str] = {}
    local_only_entries: list[dict[str, Any]] = []
    outside_prefix: list[str] = []
    unreferenced: list[str] = []

    for raw_path in sorted(mac_sha_map.keys()):
        norm = normalize_rel_path(raw_path)
        if is_forbidden_outbox_path(
            norm,
            prep_gcs_prefix=prep_gcs_prefix,
            sequence_gcs_prefix=sequence_gcs_prefix,
        ):
            outside_prefix.append(norm)
            continue

        if norm in norm_referenced:
            if not any(norm.startswith(prefix) for prefix in norm_upload_prefixes):
                outside_prefix.append(norm)
                continue
            publish_sha_map[norm] = mac_sha_map[raw_path]
            continue

        if is_known_local_intermediate_path(
            norm,
            run_mode=run_mode,
            cohort_id=cohort_id,
            prep_gcs_prefix=prep_gcs_prefix,
            sequence_gcs_prefix=sequence_gcs_prefix,
            runner_allowed_prefixes=runner_allowed_prefixes,
        ):
            validate_artifact_extension(norm)
            disk_file = (root / norm).resolve()
            try:
                disk_file.relative_to(root)
            except ValueError as exc:
                raise VerificationError(
                    "invalid_relative_path",
                    f"Intermediate path escapes outbox_dir: {norm}",
                ) from exc
            size_bytes = int(disk_file.stat().st_size) if disk_file.is_file() else 0
            local_only_entries.append(
                {
                    "path": norm,
                    "sha256": mac_sha_map[raw_path],
                    "bytes": size_bytes,
                }
            )
            continue

        if any(norm.startswith(prefix) for prefix in norm_upload_prefixes) or _matches_prefix_or_exact(
            norm, runner_allowed_prefixes
        ):
            unreferenced.append(norm)
        else:
            outside_prefix.append(norm)

    if outside_prefix:
        raise VerificationError(
            "outbox_path_outside_allowed_prefix",
            f"Outbox contains file(s) outside allowed GCS prefixes: {outside_prefix}",
            details={
                "disallowed_paths": outside_prefix,
                "allowed_prefixes": list(norm_upload_prefixes),
            },
        )
    if unreferenced:
        raise VerificationError(
            "outbox_unreferenced_file",
            f"Outbox contains unreferenced stray file(s): {unreferenced}",
            details={"unreferenced_paths": unreferenced},
        )

    # Full M7 Artifact Format Gate + scope check on the publish bucket.
    validate_outbox_upload_scope(
        publish_sha_map.keys(),
        allowed_prefixes=norm_upload_prefixes,
        referenced_paths=norm_referenced,
        outbox_dir=outbox_dir,
    )
    return publish_sha_map, tuple(local_only_entries)


def validate_outbox_upload_scope(
    paths: Iterable[str],
    *,
    allowed_prefixes: Iterable[str],
    referenced_paths: Iterable[str] | None = None,
    outbox_dir: Path | None = None,
    inline_paths: Iterable[str] = (),
    allow_extension_only_dry_check: bool = False,
) -> None:
    """Fail-closed defense-in-depth whitelist, reference check, and M7 Artifact Format Gate."""
    from .artifact_gate import validate_artifact_extension, validate_outbox_artifact_formats

    norm_prefixes = tuple(sorted({normalize_allowed_prefix(p) for p in allowed_prefixes}))
    if not norm_prefixes:
        raise VerificationError("allowed_upload_prefixes_empty", "At least one allowed upload prefix is required")

    norm_referenced = (
        frozenset(normalize_rel_path(p) for p in referenced_paths)
        if referenced_paths is not None
        else None
    )
    norm_inline = frozenset(normalize_rel_path(p) for p in inline_paths)

    norm_paths = sorted({normalize_rel_path(p) for p in paths})
    outside_prefix: list[str] = []
    unreferenced: list[str] = []
    for raw_path in norm_paths:
        if raw_path in FORBIDDEN_UPLOAD_EXACT_PATHS or any(
            raw_path.startswith(fp) for fp in FORBIDDEN_UPLOAD_PREFIXES
        ):
            outside_prefix.append(raw_path)
            continue
        if not any(raw_path.startswith(prefix) for prefix in norm_prefixes):
            outside_prefix.append(raw_path)
            continue
        if norm_referenced is not None and raw_path not in norm_referenced:
            unreferenced.append(raw_path)

    if outside_prefix:
        raise VerificationError(
            "outbox_path_outside_allowed_prefix",
            f"Outbox contains file(s) outside allowed GCS prefixes: {outside_prefix}",
            details={"disallowed_paths": outside_prefix, "allowed_prefixes": list(norm_prefixes)},
        )
    if unreferenced:
        raise VerificationError(
            "outbox_unreferenced_file",
            f"Outbox contains unreferenced stray file(s): {unreferenced}",
            details={"unreferenced_paths": unreferenced},
        )

    # M7 Artifact Format Gate: always enforce extension policy; fail closed if outbox_dir is omitted
    # unless a unit test explicitly opts into allow_extension_only_dry_check=True (forbidden in prod).
    for raw_path in norm_paths:
        validate_artifact_extension(raw_path)
    if not allow_extension_only_dry_check:
        if outbox_dir is None:
            raise VerificationError(
                "outbox_dir_required",
                "outbox_dir is required to enforce M7 Artifact Format Gate (fail-closed)",
            )
        validate_outbox_artifact_formats(
            outbox_dir,
            norm_paths,
            inline_paths=norm_inline,
        )


def redact_bucket_references(text: str, *, bucket_name: str | None = None) -> str:
    """Strip any bucket name or `gs://<bucket>` authority from logs, errors, and receipts."""
    out = str(text)
    out = _GS_URI_RE.sub(f"gs://{REDACTED_BUCKET_TOKEN}", out)
    out = _GCS_API_BUCKET_RE.sub(rf"\1{REDACTED_BUCKET_TOKEN}", out)
    if bucket_name:
        cleaned = str(bucket_name).strip()
        if cleaned:
            out = out.replace(cleaned, REDACTED_BUCKET_TOKEN)
    return out


def sanitize_structure(value: Any, *, bucket_name: str | None = None) -> Any:
    """Recursively redact bucket names from nested JSON-compatible structures."""
    if isinstance(value, str):
        return redact_bucket_references(value, bucket_name=bucket_name)
    if isinstance(value, dict):
        return {
            redact_bucket_references(str(k), bucket_name=bucket_name): sanitize_structure(
                v, bucket_name=bucket_name
            )
            for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [sanitize_structure(item, bucket_name=bucket_name) for item in value]
    return value


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


@contextlib.contextmanager
def scoped_source_sha(source_sha: str) -> Iterator[str]:
    """Temporarily set STOCKVISION_SOURCE_SHA for repo validators that call _runtime_source_sha()."""
    normalized = normalize_commit_sha(source_sha, field_name="code_tar_commit_sha")
    previous = os.environ.get("STOCKVISION_SOURCE_SHA")
    os.environ["STOCKVISION_SOURCE_SHA"] = normalized
    try:
        yield normalized
    finally:
        if previous is None:
            os.environ.pop("STOCKVISION_SOURCE_SHA", None)
        else:
            os.environ["STOCKVISION_SOURCE_SHA"] = previous


@dataclass(frozen=True)
class ParsedVmManifest:
    """Normalized VM-computed outbox sha256 manifest."""

    sha256_by_path: dict[str, str]
    runtime_by_path: dict[str, str | None]
    top_level_runtime: str | None = None


def parse_vm_sha256_manifest(vm_manifest: Mapping[str, Any]) -> ParsedVmManifest:
    """Parse a VM-computed sha256 manifest into normalized maps.

    Accepted shapes:
    1. `{"producer_runtime": "colab-l4", "files": {"path": {"sha256": "...", "producer_runtime": "..."}}}`
    2. `{"producer_runtime": "colab-l4", "files": {"path": "<64-hex>"}}`
    3. `{"producer_runtime": "colab-l4", "files": [{"path": "...", "sha256": "...", "producer_runtime": "..."}]}`
    4. Flat `{"path": "<64-hex>"}` (only when `"files"` is not present).
    """
    if not isinstance(vm_manifest, Mapping):
        raise VerificationError("vm_manifest_invalid", "VM sha256 manifest must be a mapping")

    top_runtime_raw = vm_manifest.get("producer_runtime")
    top_runtime = str(top_runtime_raw).strip() if top_runtime_raw is not None and str(top_runtime_raw).strip() else None

    sha_map: dict[str, str] = {}
    runtime_map: dict[str, str | None] = {}

    if "files" in vm_manifest:
        files_obj = vm_manifest["files"]
        if isinstance(files_obj, Mapping):
            for raw_path, entry in files_obj.items():
                rel = normalize_rel_path(str(raw_path))
                if isinstance(entry, Mapping):
                    sha_map[rel] = normalize_sha256(entry.get("sha256"), field_name="vm_file_sha256")
                    rt = entry.get("producer_runtime")
                    runtime_map[rel] = str(rt).strip() if rt is not None and str(rt).strip() else top_runtime
                else:
                    sha_map[rel] = normalize_sha256(entry, field_name="vm_file_sha256")
                    runtime_map[rel] = top_runtime
        elif isinstance(files_obj, list):
            for entry in files_obj:
                if not isinstance(entry, Mapping):
                    raise VerificationError("vm_manifest_entry_invalid", "List entry must be a mapping")
                rel = normalize_rel_path(str(entry.get("path") or ""))
                if rel in sha_map:
                    raise VerificationError("vm_manifest_duplicate_path", f"Duplicate path in VM manifest: {rel}")
                sha_map[rel] = normalize_sha256(entry.get("sha256"), field_name="vm_file_sha256")
                rt = entry.get("producer_runtime")
                runtime_map[rel] = str(rt).strip() if rt is not None and str(rt).strip() else top_runtime
        else:
            raise VerificationError("vm_manifest_invalid", "`files` must be a mapping or list")
    else:
        for raw_path, raw_sha in vm_manifest.items():
            if raw_path == "producer_runtime":
                continue
            rel = normalize_rel_path(str(raw_path))
            if isinstance(raw_sha, Mapping):
                sha_map[rel] = normalize_sha256(raw_sha.get("sha256"), field_name="vm_file_sha256")
                rt = raw_sha.get("producer_runtime")
                runtime_map[rel] = str(rt).strip() if rt is not None and str(rt).strip() else top_runtime
            else:
                sha_map[rel] = normalize_sha256(raw_sha, field_name="vm_file_sha256")
                runtime_map[rel] = top_runtime

    if not sha_map:
        raise VerificationError("vm_manifest_empty", "VM sha256 manifest contains no files")

    return ParsedVmManifest(
        sha256_by_path=dict(sorted(sha_map.items())),
        runtime_by_path=dict(sorted(runtime_map.items())),
        top_level_runtime=top_runtime,
    )


def verify_outbox_sha256_manifest(
    outbox_dir: Path,
    vm_manifest: Mapping[str, Any],
    *,
    ignore_paths: Iterable[str] = (),
) -> tuple[dict[str, str], ParsedVmManifest]:
    """Recompute Mac sha256 for every file in outbox and verify exact match with VM manifest."""
    root = Path(outbox_dir).resolve()
    if not root.is_dir():
        raise VerificationError("outbox_dir_missing", f"Outbox directory does not exist: {root}")

    parsed = parse_vm_sha256_manifest(vm_manifest)
    ignored = {normalize_rel_path(p) for p in ignore_paths if str(p).strip()}

    actual_files: dict[str, Path] = {}
    for file_path in sorted(root.rglob("*")):
        if not file_path.is_file():
            continue
        rel = normalize_rel_path(file_path.relative_to(root).as_posix())
        if rel in ignored:
            continue
        actual_files[rel] = file_path

    expected_set = set(parsed.sha256_by_path)
    actual_set = set(actual_files)
    missing_files = sorted(expected_set - actual_set)
    extra_files = sorted(actual_set - expected_set)
    if missing_files:
        raise VerificationError(
            "outbox_files_missing",
            f"Files declared in VM manifest missing from local outbox: {missing_files}",
            details={"missing_files": missing_files},
        )
    if extra_files:
        raise VerificationError(
            "outbox_unexpected_files",
            f"Unattested files found in local outbox: {extra_files}",
            details={"extra_files": extra_files},
        )

    mac_sha_map: dict[str, str] = {}
    mismatches: list[dict[str, str]] = []
    for rel in sorted(expected_set):
        mac_sha = sha256_file(actual_files[rel])
        vm_sha = parsed.sha256_by_path[rel]
        if mac_sha != vm_sha:
            mismatches.append({"path": rel, "vm_sha256": vm_sha, "mac_sha256": mac_sha})
        mac_sha_map[rel] = mac_sha

    if mismatches:
        raise VerificationError(
            "outbox_sha256_mismatch",
            f"Mac sha256 differs from VM sha256 for {len(mismatches)} file(s)",
            details={"mismatches": mismatches},
        )
    return mac_sha_map, parsed


def normalize_producer_runtime(value: Any) -> str | None:
    """Normalize producer_runtime family matching C6 `r33_monthly_lifecycle._normalize_producer`."""
    if value is None:
        return None
    if not isinstance(value, str):
        return ""
    token = value.strip().lower()
    if not token:
        return ""
    if token == "colab" or token.startswith(("colab_", "colab-", "colab:")):
        return "colab"
    if token == "modal" or token.startswith(("modal_", "modal-", "modal:")):
        return "modal"
    return token


def verify_uniform_producer_runtime(
    *,
    required_observations: Mapping[str, str | None],
    optional_observations: Mapping[str, str | None] | None = None,
    expected_runtime: str | None = None,
    require_colab_family: bool = True,
) -> str:
    """Enforce a single uniform, non-empty `producer_runtime` across ALL outbox files & metadata.

    When `require_colab_family=True` (default), enforces that the normalized runtime family
    equals `'colab'` (aligned with C6 `r33_monthly_lifecycle._normalize_producer`).
    """
    missing_sources: list[str] = []
    runtimes_by_value: dict[str, list[str]] = {}

    for source, raw_rt in sorted(required_observations.items()):
        rt = str(raw_rt).strip() if raw_rt is not None and str(raw_rt).strip() else ""
        if not rt:
            missing_sources.append(source)
        else:
            runtimes_by_value.setdefault(rt, []).append(source)

    if missing_sources:
        raise VerificationError(
            "missing_producer_runtime",
            f"Missing producer_runtime for {len(missing_sources)} source(s)",
            details={"missing_sources": missing_sources},
        )

    for source, raw_rt in sorted((optional_observations or {}).items()):
        rt = str(raw_rt).strip() if raw_rt is not None and str(raw_rt).strip() else ""
        if rt:
            runtimes_by_value.setdefault(rt, []).append(source)

    if not runtimes_by_value:
        raise VerificationError(
            "missing_producer_runtime",
            "No producer_runtime attested across outbox files",
        )

    if len(runtimes_by_value) > 1:
        raise VerificationError(
            "mixed_producer_runtime",
            f"Mixed producer_runtime values detected: {sorted(runtimes_by_value)}",
            details={"runtimes": {k: sorted(v) for k, v in sorted(runtimes_by_value.items())}},
        )

    uniform_runtime = next(iter(runtimes_by_value))
    if expected_runtime is not None:
        exp = str(expected_runtime).strip()
        if not exp or uniform_runtime != exp:
            raise VerificationError(
                "unexpected_producer_runtime",
                f"Expected producer_runtime={exp!r}, got {uniform_runtime!r}",
                details={"expected": exp, "actual": uniform_runtime},
            )
    if require_colab_family:
        normalized_family = normalize_producer_runtime(uniform_runtime)
        if normalized_family != "colab":
            raise VerificationError(
                "non_colab_producer_runtime",
                f"Normalized producer_runtime must be 'colab' (C6 guard alignment), got {uniform_runtime!r} (normalized={normalized_family!r})",
                details={"producer_runtime": uniform_runtime, "normalized": normalized_family},
            )
    return uniform_runtime


def compute_oof_manifest_checksum(manifest: Mapping[str, Any]) -> str:
    """Compute canonical OOF cohort `manifest_checksum` matching `active8_oof_cohort_materializer._manifest_checksum`."""
    unsigned = {key: value for key, value in manifest.items() if key != "manifest_checksum"}
    payload = json.dumps(unsigned, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def stamp_oof_manifest_producer(
    manifest: Mapping[str, Any],
    *,
    producer: str = CANONICAL_COLAB_PRODUCER,
) -> tuple[dict[str, Any], bytes]:
    """Stamp canonical R5d `producer` into cohort `manifest.json` and re-sign `manifest_checksum`.

    Never mutates the caller's mapping or local outbox files on disk so idempotent
    re-verification against `vm_sha256_manifest` stays strictly deterministic.
    """
    if not isinstance(manifest, Mapping):
        raise VerificationError("oof_manifest_invalid", "Cohort manifest must be a JSON object")
    if not isinstance(producer, str) or producer != CANONICAL_COLAB_PRODUCER:
        raise VerificationError(
            "oof_manifest_producer_invalid",
            f"C5 cohort manifest producer must be {CANONICAL_COLAB_PRODUCER!r}, got {producer!r}",
            details={"producer": producer, "expected": CANONICAL_COLAB_PRODUCER},
        )
    if "producer" in manifest and manifest["producer"] is not None:
        existing = manifest["producer"]
        if not isinstance(existing, str) or not existing.strip():
            raise VerificationError(
                "oof_manifest_producer_invalid",
                f"Existing manifest.json producer is invalid: {existing!r}",
                details={"producer": existing},
            )
        if existing != producer:
            raise VerificationError(
                "oof_manifest_producer_conflict",
                f"Existing manifest.json producer {existing!r} conflicts with {producer!r}",
                details={"actual": existing, "expected": producer},
            )

    stamped = copy.deepcopy(dict(manifest))
    stamped["producer"] = producer
    stamped["manifest_checksum"] = compute_oof_manifest_checksum(stamped)
    try:
        raw_bytes = (json.dumps(stamped, sort_keys=True, indent=2, allow_nan=False) + "\n").encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise VerificationError(
            "oof_manifest_serialization_failed",
            f"Failed to serialize producer-stamped cohort manifest: {exc}",
        ) from exc
    return stamped, raw_bytes


def validate_published_oof_manifest_bytes(
    raw_bytes: bytes | None,
    *,
    expected_producer: str = CANONICAL_COLAB_PRODUCER,
    expected_manifest_checksum: str | None = None,
    expected_cohort_id: str | None = None,
) -> dict[str, Any]:
    """Fail-closed R5d validation that published cohort `manifest.json` carries a signed canonical `producer`."""
    if not isinstance(raw_bytes, (bytes, bytearray)) or not raw_bytes:
        raise VerificationError(
            "oof_manifest_producer_missing",
            "Published cohort manifest.json bytes missing; cannot attest R5d producer",
        )
    try:
        doc = json.loads(bytes(raw_bytes).decode("utf-8"))
    except Exception as exc:
        raise VerificationError(
            "oof_manifest_unreadable",
            f"Published cohort manifest.json is not valid UTF-8 JSON: {exc}",
        ) from exc
    if not isinstance(doc, dict):
        raise VerificationError("oof_manifest_invalid", "Published cohort manifest.json must be a JSON object")

    raw_producer = doc.get("producer")
    if raw_producer is None or (isinstance(raw_producer, str) and not raw_producer.strip()):
        raise VerificationError(
            "oof_manifest_producer_missing",
            "Published cohort manifest.json missing required R5d 'producer' field (fail-closed)",
        )
    if not isinstance(raw_producer, str) or raw_producer != expected_producer:
        raise VerificationError(
            "oof_manifest_producer_invalid",
            f"Published cohort manifest.json producer {raw_producer!r} != expected {expected_producer!r}",
            details={"actual": raw_producer, "expected": expected_producer},
        )

    declared_checksum = str(doc.get("manifest_checksum") or "").strip().lower()
    computed_checksum = compute_oof_manifest_checksum(doc)
    if not is_hex64(declared_checksum) or declared_checksum != computed_checksum:
        raise VerificationError(
            "oof_manifest_checksum_mismatch",
            "Published cohort manifest.json manifest_checksum does not sign the current manifest payload (including producer)",
            details={"declared": declared_checksum, "computed": computed_checksum},
        )
    if expected_manifest_checksum is not None:
        expected_norm = normalize_sha256(expected_manifest_checksum, field_name="manifest_checksum")
        if declared_checksum != expected_norm:
            raise VerificationError(
                "oof_manifest_checksum_mismatch",
                f"Published cohort manifest_checksum ({declared_checksum}) != verified ({expected_norm})",
                details={"declared": declared_checksum, "expected": expected_norm},
            )
    if expected_cohort_id is not None:
        actual_cid = str(doc.get("cohort_id") or "").strip()
        if actual_cid != expected_cohort_id:
            raise VerificationError(
                "oof_manifest_cohort_id_mismatch",
                f"Published cohort manifest cohort_id ({actual_cid!r}) != expected ({expected_cohort_id!r})",
            )
    return doc


class LocalOutboxBlob:
    """Read-only GCS-compatible blob backed by local outbox (+ optional staged input mirror)."""

    def __init__(self, bucket: LocalOutboxBucket, name: str) -> None:
        self._bucket = bucket
        self.name = normalize_rel_path(name)

    def _resolve_read_path(self) -> Path | None:
        return self._bucket.resolve_read_path(self.name)

    def exists(self) -> bool:
        return self._resolve_read_path() is not None

    def download_as_bytes(self) -> bytes:
        path = self._resolve_read_path()
        if path is None:
            raise FileNotFoundError(f"local_outbox_object_missing:{self.name}")
        return path.read_bytes()

    def download_as_text(self, encoding: str = "utf-8") -> str:
        return self.download_as_bytes().decode(encoding)

    def upload_from_string(self, *args: Any, **kwargs: Any) -> None:
        raise PermissionError("local_outbox_bucket_is_read_only")

    def upload_from_filename(self, *args: Any, **kwargs: Any) -> None:
        raise PermissionError("local_outbox_bucket_is_read_only")

    def upload_from_file(self, *args: Any, **kwargs: Any) -> None:
        raise PermissionError("local_outbox_bucket_is_read_only")


class LocalOutboxBucket:
    """Read-only GCS Bucket adapter pointing at a local outbox directory.

    Outbox paths ALWAYS take precedence over `staged_inputs_dir` (which is used solely
    for read-only pre-staged inputs such as `prep/manifest.json` referenced by
    `oof_fold_lineage.verified_fold_producer_sha`).
    """

    name = "<redacted-local-outbox>"

    def __init__(self, outbox_dir: Path, *, staged_inputs_dir: Path | None = None) -> None:
        self.outbox_dir = Path(outbox_dir).resolve()
        self.staged_inputs_dir = Path(staged_inputs_dir).resolve() if staged_inputs_dir is not None else None

    def _safe_child(self, base: Path, rel_path: str) -> Path:
        candidate = (base / rel_path).resolve()
        try:
            candidate.relative_to(base)
        except ValueError as exc:
            raise VerificationError("invalid_relative_path", f"Path escapes base directory: {rel_path}") from exc
        return candidate

    def resolve_read_path(self, rel_path: str) -> Path | None:
        norm = normalize_rel_path(rel_path)
        outbox_candidate = self._safe_child(self.outbox_dir, norm)
        if outbox_candidate.is_file():
            return outbox_candidate
        if self.staged_inputs_dir is not None:
            staged_candidate = self._safe_child(self.staged_inputs_dir, norm)
            if staged_candidate.is_file():
                return staged_candidate
        return None

    def resolve_staged_only_path(self, rel_path: str) -> Path | None:
        """Resolve a trusted staged input strictly from `staged_inputs_dir` (never `outbox_dir`)."""
        if self.staged_inputs_dir is None:
            return None
        norm = normalize_rel_path(rel_path)
        staged_candidate = self._safe_child(self.staged_inputs_dir, norm)
        if staged_candidate.is_file():
            return staged_candidate
        return None

    def blob(self, name: str) -> LocalOutboxBlob:
        return LocalOutboxBlob(self, name)

    def list_blobs(self, prefix: str = "", match_glob: str | None = None) -> list[LocalOutboxBlob]:
        seen: set[str] = set()
        for base in (self.outbox_dir, self.staged_inputs_dir):
            if base is None or not base.is_dir():
                continue
            for file_path in base.rglob("*"):
                if not file_path.is_file():
                    continue
                rel = file_path.relative_to(base).as_posix()
                if prefix and not rel.startswith(prefix):
                    continue
                if match_glob is not None and not fnmatch.fnmatchcase(rel, match_glob):
                    continue
                seen.add(rel)
        return [self.blob(name) for name in sorted(seen)]


def build_execution_receipt(
    *,
    run_mode: str,
    producer_runtime: str,
    execution_meta: ExecutionMetadata,
    file_sha256_map: Mapping[str, str],
    local_only_intermediate_files: Sequence[Mapping[str, Any]] | None = None,
    request_sha256: str | None = None,
    cohort_id: str | None = None,
    run_id: str | None = None,
    knowledge_cutoff_date: str | None = None,
    manifest_checksum: str | None = None,
    terminal_payload_checksum: str | None = None,
    producer_source_sha: str | None = None,
    gpu_type: str | None = None,
    authorization_source: str | None = None,
    equivalence_source: str | None = None,
    equivalence_table_sha256: str | None = None,
    verification_summary: Mapping[str, Any] | None = None,
    bucket_name_to_redact: str | None = None,
) -> dict[str, Any]:
    """Build a 100% deterministic `execution_receipt.json` payload (0 wall-clock fields, 0 bucket names).

    Two independent verify+publish invocations over the same run inputs MUST produce
    byte-identical receipt bytes so write-once GCS resume is strictly idempotent.
    """
    if run_mode not in {"oof", "full_fit"}:
        raise VerificationError("invalid_run_mode", f"Unsupported run_mode: {run_mode!r}")

    clean_runtime = str(producer_runtime or "").strip()
    if not clean_runtime:
        raise VerificationError("missing_producer_runtime", "execution_receipt requires non-empty producer_runtime")

    receipt: dict[str, Any] = {
        "schema_version": EXECUTION_RECEIPT_SCHEMA,
        "run_mode": run_mode,
        "producer_runtime": clean_runtime,
        "lock_sha256": normalize_sha256(execution_meta.lock_sha256, field_name="lock_sha256"),
        "code_tar_sha256": normalize_sha256(execution_meta.code_tar_sha256, field_name="code_tar_sha256"),
        "shim_sha256": normalize_sha256(execution_meta.shim_sha256, field_name="shim_sha256"),
        "cu_delta": execution_meta.resolved_cu_delta(),
        "elapsed_s": round(float(execution_meta.elapsed_s), 3),
        "file_count": len(file_sha256_map),
        "file_sha256_map": {
            normalize_rel_path(k): normalize_sha256(v, field_name="file_sha256")
            for k, v in sorted(file_sha256_map.items())
        },
    }
    if local_only_intermediate_files is not None:
        normalized_local_only = sorted(
            (
                {
                    "path": normalize_rel_path(str(entry["path"])),
                    "sha256": normalize_sha256(entry["sha256"], field_name="intermediate_file_sha256"),
                    "bytes": int(entry["bytes"]),
                }
                for entry in local_only_intermediate_files
            ),
            key=lambda item: item["path"],
        )
        receipt["local_only_intermediate_count"] = len(normalized_local_only)
        receipt["local_only_intermediate_files"] = normalized_local_only
    if request_sha256:
        receipt["request_sha256"] = normalize_sha256(request_sha256, field_name="request_sha256")
    if execution_meta.cu_before is not None:
        receipt["cu_before"] = round(float(execution_meta.cu_before), 6)
    if execution_meta.cu_after is not None:
        receipt["cu_after"] = round(float(execution_meta.cu_after), 6)
    if cohort_id:
        receipt["cohort_id"] = validate_cohort_id(cohort_id)
    if run_id:
        receipt["run_id"] = validate_run_id(run_id)
    if knowledge_cutoff_date:
        receipt["knowledge_cutoff_date"] = validate_iso_date(knowledge_cutoff_date)
    if manifest_checksum:
        receipt["manifest_checksum"] = normalize_sha256(manifest_checksum, field_name="manifest_checksum")
    if terminal_payload_checksum:
        receipt["terminal_payload_checksum"] = normalize_sha256(
            terminal_payload_checksum, field_name="terminal_payload_checksum"
        )
    if producer_source_sha:
        receipt["producer_source_sha"] = normalize_commit_sha(
            producer_source_sha, field_name="producer_source_sha"
        )
    eff_gpu_type = gpu_type if gpu_type is not None else execution_meta.gpu_type
    if eff_gpu_type is not None:
        receipt["gpu_type"] = validate_receipt_gpu_type(eff_gpu_type, field_name="gpu_type")
    eff_auth_source = (
        authorization_source
        if authorization_source is not None
        else execution_meta.authorization_source
    )
    if eff_auth_source is not None and str(eff_auth_source).strip():
        receipt["authorization_source"] = str(eff_auth_source).strip()
    eff_equiv_source = (
        equivalence_source
        if equivalence_source is not None
        else execution_meta.equivalence_source
    )
    if eff_equiv_source is not None and str(eff_equiv_source).strip():
        receipt["equivalence_source"] = str(eff_equiv_source).strip()
    eff_equiv_sha = (
        equivalence_table_sha256
        if equivalence_table_sha256 is not None
        else execution_meta.equivalence_table_sha256
    )
    if eff_equiv_sha is not None and str(eff_equiv_sha).strip():
        receipt["equivalence_table_sha256"] = normalize_sha256(
            eff_equiv_sha, field_name="equivalence_table_sha256"
        )
    if verification_summary:
        receipt["verification_summary"] = dict(verification_summary)

    sanitized = sanitize_structure(receipt, bucket_name=bucket_name_to_redact)
    for required_field in EXECUTION_RECEIPT_REQUIRED_FIELDS:
        val = sanitized.get(required_field)
        if not isinstance(val, str) or not val.strip():
            raise VerificationError(
                "execution_receipt_missing_required_fields",
                f"execution_receipt missing required field: {required_field}",
            )
    return sanitized


def serialize_execution_receipt(
    receipt: Mapping[str, Any],
    *,
    bucket_name_to_redact: str | None = None,
) -> bytes:
    """Serialize `execution_receipt.json` deterministically to UTF-8 bytes."""
    sanitized = sanitize_structure(dict(receipt), bucket_name=bucket_name_to_redact)
    return (json.dumps(sanitized, sort_keys=True, indent=2, allow_nan=False) + "\n").encode("utf-8")


def write_execution_receipt(
    receipt: Mapping[str, Any],
    output_path: Path,
    *,
    bucket_name_to_redact: str | None = None,
) -> str:
    """Serialize and write `execution_receipt.json` deterministically, returning its sha256."""
    raw = serialize_execution_receipt(receipt, bucket_name_to_redact=bucket_name_to_redact)
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_bytes(raw)
    return sha256_bytes(raw)
