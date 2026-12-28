"""Outbox download & upload scope filter for R33 Colab runner (C3 <-> C5 contract).

Implements the mandatory 2026-12-15 Claude SA supplement (`board#663`, from PR #670 r2 CR):
Running `walk_forward_orchestrator` unmodified produces two classes of non-manifest side-effect
files that C5 (`scripts/r33_colab/verify_publish/common.py:validate_outbox_upload_scope`)
fail-closed rejects:
  1. Per-window feature selection pool:
       `walk_forward/oof_cohorts/<cohort>/w<id>/feature_pool.json`
       (and cohort-relative `oof_cohorts/<cohort>/w<id>/feature_pool.json`)
  2. Global walk-forward HMM window snapshots:
       `walk_forward/w<id>/...` (e.g. `hmm_detector.joblib`, `hmm_detector.*`, `metadata.json`)

This module excludes both classes (plus C5's forbidden production prefixes as defense-in-depth)
during VM-to-Mac outbox synchronization and VM sha256 manifest assembly, ensuring local outbox
directories pass C5 verification cleanly without stray or forbidden files.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
from typing import Any, Iterable, Mapping, Sequence

from scripts.r33_colab.shim import run_job as _shim_run_job
from scripts.r33_colab.shim.run_job import (
    DEFAULT_MODEL_SLUGS,
    NON_TREE_UNIVERSAL_SLUGS,
    default_writable_prefixes,
)

# 1. Per-window feature_pool.json produced by feature_selection_per_window.
_WINDOW_FEATURE_POOL_RE = re.compile(
    r"^(?:walk_forward/)?oof_cohorts/[^/]+/w\d+/feature_pool\.json$"
)

# 2. Global walk_forward/w<id>/ HMM artifacts (hmm_detector.*, metadata.json, etc.).
_GLOBAL_WF_HMM_DIR_RE = re.compile(r"^walk_forward/w\d+/.+$")
_GLOBAL_WF_HMM_PREFIX_RE = re.compile(r"^walk_forward/w\d+/$")

# 3. Defense-in-depth: forbidden production serving/registry paths (aligned with C5 common.py).
FORBIDDEN_PROD_PREFIXES: tuple[str, ...] = (
    "universal/serving/",
    "universal/registry/",
    "market_regime/",
)
FORBIDDEN_PROD_EXACT_PATHS: frozenset[str] = frozenset({
    "universal/feature_pool.json",
    "universal/shap_audit.json",
})


def compute_allowed_outbox_prefixes_sha256(prefixes: Sequence[str]) -> str:
    """Return deterministic SHA-256 hex digest of a frozen `allowed_outbox_prefixes` sequence."""
    canonical = json.dumps(list(prefixes), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


class OutboxPathError(ValueError):
    """Raised when an outbox path is malformed or attempts directory traversal."""


def normalize_outbox_rel_path(path: str) -> str:
    """Normalize a GCS-style relative outbox path and reject absolute paths or traversal."""
    cleaned = str(path or "").strip()
    if not cleaned or cleaned.startswith("/") or "\\" in cleaned or "://" in cleaned:
        raise OutboxPathError(f"invalid_outbox_relative_path:{path!r}")
    parts = [part for part in cleaned.split("/") if part]
    if not parts or any(part in {".", ".."} for part in parts):
        raise OutboxPathError(f"outbox_path_traversal_disallowed:{path!r}")
    return "/".join(parts)


def classify_outbox_path(
    path: str,
    *,
    allowed_prefixes: Iterable[str] | None = None,
) -> tuple[bool, str | None]:
    """Return `(included, exclusion_reason)` for a candidate outbox relative path.

    When `included` is True, `exclusion_reason` is None.
    When `included` is False, `exclusion_reason` is a stable machine-readable reason code.
    """
    norm = normalize_outbox_rel_path(path)

    if _WINDOW_FEATURE_POOL_RE.fullmatch(norm):
        return False, "excluded_window_feature_pool"

    if _GLOBAL_WF_HMM_DIR_RE.fullmatch(norm):
        return False, "excluded_global_wf_hmm"

    if norm in FORBIDDEN_PROD_EXACT_PATHS or any(
        norm.startswith(prefix) for prefix in FORBIDDEN_PROD_PREFIXES
    ):
        return False, "excluded_forbidden_prod_path"

    if allowed_prefixes is not None:
        dir_prefixes: list[str] = []
        exact_entries: list[str] = []
        for raw_p in allowed_prefixes:
            cleaned_p = str(raw_p or "").strip()
            if not cleaned_p:
                continue
            if cleaned_p.endswith("/"):
                dir_prefixes.append(normalize_outbox_rel_path(cleaned_p.rstrip("/")) + "/")
            else:
                exact_entries.append(normalize_outbox_rel_path(cleaned_p))
        if not dir_prefixes and not exact_entries:
            return False, "excluded_outside_allowed_prefix"
        matched = any(norm.startswith(prefix) for prefix in dir_prefixes) or any(
            norm == entry for entry in exact_entries
        )
        if not matched:
            return False, "excluded_outside_allowed_prefix"

    return True, None


def derive_allowed_outbox_prefixes_from_shim(
    *,
    run_mode: str,
    cohort_id: str,
    prep_prefix: str = "universal",
    window_ids: Sequence[int] = (),
    model_slugs: Sequence[str] = (),
    release_models: Sequence[str] | None = None,
    repo_root: Path | None = None,
    roster: Any | None = None,
) -> tuple[str, ...]:
    """Derive C3 `allowed_outbox_prefixes` from C2 shim's single source of truth (`board#781` Issue 2, `board#803`, `board#702`).

    Delegates directly to `scripts.r33_colab.shim.run_job.default_writable_prefixes` (letting
    fail-closed `ValueError` for forbidden prep prefixes or slugs propagate directly without
    swallowing), then removes paths always excluded by C3/C5 (`walk_forward/w<id>/` HMM
    snapshots and `FORBIDDEN_PROD_PREFIXES` / `FORBIDDEN_PROD_EXACT_PATHS`).
    """
    shim_fn = getattr(_shim_run_job, "default_writable_prefixes", default_writable_prefixes)
    extra_kwargs: dict[str, Any] = {}
    if release_models is not None:
        extra_kwargs["release_models"] = release_models
    if repo_root is not None:
        extra_kwargs["repo_root"] = repo_root
    if roster is not None:
        extra_kwargs["roster"] = roster
    shim_prefixes = shim_fn(
        run_mode=run_mode,
        cohort_id=cohort_id,
        prep_prefix=prep_prefix,
        window_ids=window_ids,
        model_slugs=model_slugs,
        **extra_kwargs,
    )

    derived: list[str] = []
    for raw in shim_prefixes:
        cleaned = str(raw or "").strip()
        if not cleaned:
            continue
        if _GLOBAL_WF_HMM_PREFIX_RE.fullmatch(cleaned):
            continue
        norm_no_slash = normalize_outbox_rel_path(cleaned.rstrip("/"))
        if norm_no_slash in FORBIDDEN_PROD_EXACT_PATHS:
            continue
        if any((norm_no_slash + "/").startswith(forb) for forb in FORBIDDEN_PROD_PREFIXES):
            continue
        derived.append(cleaned)

    return tuple(dict.fromkeys(derived))


def should_include_outbox_path(
    path: str,
    *,
    allowed_prefixes: Iterable[str] | None = None,
) -> bool:
    """Boolean convenience wrapper around `classify_outbox_path`."""
    included, _ = classify_outbox_path(path, allowed_prefixes=allowed_prefixes)
    return included


@dataclass(frozen=True)
class OutboxFilterResult:
    """Partitioned outbox paths with deterministic exclusion reasons."""

    included: tuple[str, ...]
    excluded: dict[str, str]


def filter_outbox_paths(
    paths: Iterable[str],
    *,
    allowed_prefixes: Iterable[str] | None = None,
) -> OutboxFilterResult:
    """Filter candidate outbox relative paths using the SA-mandated exclusion rules."""
    included: list[str] = []
    excluded: dict[str, str] = {}
    for raw in sorted({normalize_outbox_rel_path(p) for p in paths}):
        ok, reason = classify_outbox_path(raw, allowed_prefixes=allowed_prefixes)
        if ok:
            included.append(raw)
        else:
            assert reason is not None
            excluded[raw] = reason
    return OutboxFilterResult(included=tuple(included), excluded=excluded)


def filter_vm_sha256_manifest(
    vm_manifest: Mapping[str, Any],
    *,
    allowed_prefixes: Iterable[str] | None = None,
) -> tuple[dict[str, Any], dict[str, str]]:
    """Filter a VM sha256 manifest dict (C5 shape) to remove excluded outbox paths.

    Returns `(filtered_manifest, excluded_reasons_by_path)`.
    """
    producer_runtime = str(vm_manifest.get("producer_runtime") or "").strip()
    raw_files = vm_manifest.get("files")
    if not isinstance(raw_files, Mapping):
        raise ValueError("vm_manifest_files_must_be_mapping")

    kept_files: dict[str, Any] = {}
    excluded: dict[str, str] = {}
    for raw_path in sorted(raw_files.keys()):
        norm = normalize_outbox_rel_path(str(raw_path))
        ok, reason = classify_outbox_path(norm, allowed_prefixes=allowed_prefixes)
        if ok:
            kept_files[norm] = raw_files[raw_path]
        else:
            assert reason is not None
            excluded[norm] = reason

    filtered: dict[str, Any] = {"files": kept_files}
    if producer_runtime:
        filtered["producer_runtime"] = producer_runtime
    return filtered, excluded
