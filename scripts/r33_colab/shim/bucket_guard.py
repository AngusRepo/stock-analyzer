"""Two-layer GCS bucket validation & VM staged-manifest bucket derivation (`#781`).

Design invariants:
- Layer 1 (Mac stager): `verify_staged_manifests_single_source_bucket` recursively scans
  EVERY `gs://` URI across staged manifest JSON files, verifies every URI matches
  `expected_bucket`, fails closed on missing manifests (`manifest_count == 0` or missing
  required manifest), malformed JSON/URI, or bucket mismatch, and returns a zero-leak receipt
  summary `{"manifest_count": int, "gs_uri_count": int, "single_source_bucket": True}`.
- Layer 2 (VM `run_job.py`): `resolve_staged_prep_bucket` recursively scans EVERY `gs://`
  URI in `<staged_dir>/<prep_prefix>/prep/manifest.json` (never short-circuiting on the
  first URI!):
  - Missing manifest OR valid JSON object with 0 `gs://` URIs -> `(DEFAULT_MIRROR_BUCKET_NAME, "sentinel")`
  - Valid JSON object with exactly 1 unique bucket -> `(bucket_name, "staged_manifest")`
  - Invalid JSON, non-object root, malformed `gs://` URI -> fail-closed `ValueError("invalid_staged_prep_manifest:...")`
  - 2+ distinct buckets -> fail-closed `ValueError("staged_manifest_multiple_buckets_disallowed")`
- Zero bucket-name leakage: NO exception message or returned receipt summary ever includes
  any bucket name or raw `gs://` URI.
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Literal, Mapping, Sequence

from .gcs_shim.mirror import DEFAULT_MIRROR_BUCKET_NAME, normalize_gcs_path

BucketSource = Literal["staged_manifest", "sentinel"]

# Valid GCS bucket authority characters (no whitespace, slashes, or path traversal).
_BUCKET_NAME_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9._-]{0,220}[A-Za-z0-9])?$")
_GS_TOKEN_RE = re.compile(r"gs://[^\s\"'<>]*", flags=re.IGNORECASE)
_WHITESPACE_OR_CTRL_RE = re.compile(r"[\s\x00-\x1f\x7f]")


def _is_valid_bucket_name(bucket: str) -> bool:
    if not bucket or ".." in bucket:
        return False
    return bool(_BUCKET_NAME_RE.fullmatch(bucket))


def _parse_gs_uri_bucket(uri: str, *, err_prefix: str) -> str:
    """Extract and validate the bucket segment from a single `gs://` URI token without leaking it."""
    if not uri or len(uri) < 5 or uri[:5].lower() != "gs://":
        raise ValueError(f"{err_prefix}:malformed_gs_uri")
    if _WHITESPACE_OR_CTRL_RE.search(uri):
        raise ValueError(f"{err_prefix}:malformed_gs_uri")
    rest = uri[5:]
    if not rest or rest.startswith("/"):
        raise ValueError(f"{err_prefix}:malformed_gs_uri")
    bucket = rest.split("/", 1)[0]
    if not _is_valid_bucket_name(bucket):
        raise ValueError(f"{err_prefix}:malformed_gs_uri")
    return bucket


def _collect_gs_buckets(node: Any, out: list[str], *, err_prefix: str) -> None:
    """Recursively scan the entire JSON structure and append the bucket for EVERY `gs://` URI."""
    if isinstance(node, str):
        if "gs://" not in node.lower():
            return
        stripped = node.strip()
        if stripped[:5].lower() == "gs://":
            out.append(_parse_gs_uri_bucket(stripped, err_prefix=err_prefix))
            return
        tokens = _GS_TOKEN_RE.findall(node)
        if not tokens:
            raise ValueError(f"{err_prefix}:malformed_gs_uri")
        for tok in tokens:
            out.append(_parse_gs_uri_bucket(tok, err_prefix=err_prefix))
        return

    if isinstance(node, Mapping):
        for k, v in node.items():
            if isinstance(k, str):
                _collect_gs_buckets(k, out, err_prefix=err_prefix)
            _collect_gs_buckets(v, out, err_prefix=err_prefix)
        return

    if isinstance(node, (list, tuple)):
        for item in node:
            _collect_gs_buckets(item, out, err_prefix=err_prefix)


def _safe_staged_child(staged_root: Path, rel_path: str) -> Path:
    norm = normalize_gcs_path(rel_path)
    candidate = (staged_root / norm).resolve()
    try:
        candidate.relative_to(staged_root)
    except ValueError as exc:
        raise ValueError("staged_manifest_path_escape") from exc
    return candidate


def _load_manifest_object(path: Path, *, err_prefix: str) -> dict[str, Any]:
    try:
        raw_text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(f"{err_prefix}:read_error") from exc
    try:
        doc = json.loads(raw_text)
    except (json.JSONDecodeError, ValueError) as exc:
        raise ValueError(f"{err_prefix}:json_decode_error") from exc
    if not isinstance(doc, dict):
        raise ValueError(f"{err_prefix}:root_not_object")
    return doc


def verify_staged_manifests_single_source_bucket(
    staged_dir: Path | str,
    expected_bucket: str,
    manifest_rel_paths: Sequence[str] | None = None,
    *,
    required_manifest_rel_path: str | None = None,
) -> dict[str, Any]:
    """Mac-side stager check verifying EVERY `gs://` URI in staged manifests matches `expected_bucket`.

    Fail-closed when:
    - `expected_bucket` is empty/invalid (`ValueError("invalid_expected_bucket")`),
    - `staged_dir` does not exist (`FileNotFoundError("staged_dir_missing")`),
    - zero manifests are found or `required_manifest_rel_path` is missing
      (`ValueError("staged_manifests_missing")`),
    - any explicit path in `manifest_rel_paths` is missing (`FileNotFoundError("staged_manifest_missing")`),
    - any manifest has corrupt JSON, non-object root, malformed `gs://` URI, or a bucket != `expected_bucket`.

    Returns a non-sensitive summary suitable for `STAGE_RECEIPT.json`:
    `{"manifest_count": int, "gs_uri_count": int, "single_source_bucket": True}`.
    Never echoes any bucket name or URI in returned values or raised exceptions.
    """
    clean_expected = str(expected_bucket or "").strip()
    if not _is_valid_bucket_name(clean_expected):
        raise ValueError("invalid_expected_bucket")

    root = Path(staged_dir).resolve()
    if not root.is_dir():
        raise FileNotFoundError("staged_dir_missing")

    manifest_paths: list[Path] = []
    if manifest_rel_paths is not None:
        for rel in manifest_rel_paths:
            cand = _safe_staged_child(root, str(rel))
            if not cand.is_file():
                raise FileNotFoundError("staged_manifest_missing")
            manifest_paths.append(cand)
        if required_manifest_rel_path is not None:
            req_cand = _safe_staged_child(root, str(required_manifest_rel_path))
            if not req_cand.is_file() or req_cand not in manifest_paths:
                raise ValueError("staged_manifests_missing")
    else:
        for fp in sorted(root.rglob("*.json")):
            if not fp.is_file():
                continue
            rel_parts = fp.relative_to(root).parts
            if any(part.startswith(".") for part in rel_parts):
                continue
            if "manifest" in fp.name.lower():
                manifest_paths.append(fp.resolve())
        if required_manifest_rel_path is not None:
            req_cand = _safe_staged_child(root, str(required_manifest_rel_path))
            if not req_cand.is_file():
                raise ValueError("staged_manifests_missing")
            if req_cand not in manifest_paths:
                manifest_paths.append(req_cand)

    manifest_paths = list(dict.fromkeys(manifest_paths))
    if not manifest_paths:
        raise ValueError("staged_manifests_missing")

    total_gs_uris = 0
    for manifest_path in manifest_paths:
        doc = _load_manifest_object(manifest_path, err_prefix="invalid_staged_manifest")
        buckets: list[str] = []
        _collect_gs_buckets(doc, buckets, err_prefix="invalid_staged_manifest")
        for found_bucket in buckets:
            if found_bucket != clean_expected:
                raise ValueError("staged_manifest_bucket_mismatch")
        total_gs_uris += len(buckets)

    return {
        "manifest_count": len(manifest_paths),
        "gs_uri_count": total_gs_uris,
        "single_source_bucket": True,
    }


def resolve_staged_prep_bucket(
    staged_dir: Path | str,
    prep_prefix: str = "universal",
) -> tuple[str, BucketSource]:
    """VM-side derivation of `(bucket_name, bucket_source)` from `<staged_dir>/<prep_prefix>/prep/manifest.json`.

    Recursively inspects EVERY `gs://` URI in the entire manifest JSON (never short-circuiting on
    the first match) and fails closed on corrupt JSON, non-object root, malformed `gs://` URIs,
    or multiple distinct buckets without ever leaking any bucket name in exception messages.
    """
    root = Path(staged_dir).resolve()
    clean_prefix = str(prep_prefix or "universal").strip().strip("/")
    if not clean_prefix:
        clean_prefix = "universal"
    manifest_rel = f"{clean_prefix}/prep/manifest.json"
    manifest_path = _safe_staged_child(root, manifest_rel)

    if not manifest_path.is_file():
        return DEFAULT_MIRROR_BUCKET_NAME, "sentinel"

    doc = _load_manifest_object(manifest_path, err_prefix="invalid_staged_prep_manifest")
    buckets: list[str] = []
    _collect_gs_buckets(doc, buckets, err_prefix="invalid_staged_prep_manifest")

    unique_buckets = set(buckets)
    if len(unique_buckets) > 1:
        raise ValueError("staged_manifest_multiple_buckets_disallowed")
    if len(unique_buckets) == 1:
        return next(iter(unique_buckets)), "staged_manifest"
    return DEFAULT_MIRROR_BUCKET_NAME, "sentinel"


__all__ = [
    "BucketSource",
    "resolve_staged_prep_bucket",
    "verify_staged_manifests_single_source_bucket",
]
