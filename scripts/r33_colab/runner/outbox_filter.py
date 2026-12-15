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
import re
from typing import Any, Iterable, Mapping

# 1. Per-window feature_pool.json produced by feature_selection_per_window.
_WINDOW_FEATURE_POOL_RE = re.compile(
    r"^(?:walk_forward/)?oof_cohorts/[^/]+/w\d+/feature_pool\.json$"
)

# 2. Global walk_forward/w<id>/ HMM artifacts (hmm_detector.*, metadata.json, etc.).
_GLOBAL_WF_HMM_DIR_RE = re.compile(r"^walk_forward/w\d+/.+$")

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
        norm_prefixes = tuple(
            normalize_outbox_rel_path(p.rstrip("/")) + "/"
            for p in allowed_prefixes
            if str(p or "").strip()
        )
        if not norm_prefixes:
            return False, "excluded_outside_allowed_prefix"
        if not any(norm.startswith(prefix) for prefix in norm_prefixes):
            return False, "excluded_outside_allowed_prefix"

    return True, None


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
