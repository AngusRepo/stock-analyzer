"""M1-c operator tool: inspect and register walk-forward HMM expected digests (Card #668 SPEC §1.5).

Default mode is `--plan` (read-only): reads each window's current GCS generation, downloads pinned bytes,
computes sha256, and cross-checks independent evidence before any write:
  - w5-w6: `metadata.json` (`artifact_sha256` and `artifact_generation`)
  - w7-w13: `hmm_detector.joblib.integrity.json` (`sha256`)
  - w0-w4: no independent sidecar evidence (`present_value_only`; skipped when `--only-verified` is set)

If ANY verified window fails cross-check, exits non-zero and registers NOTHING.
Never prints the GCS bucket name or auth token.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
import sys
from typing import Any, Iterable
import urllib.error
import urllib.request

METADATA_EVIDENCE_WINDOWS = frozenset({5, 6})
INTEGRITY_EVIDENCE_WINDOWS = frozenset(range(7, 14))
DEFAULT_WINDOWS = tuple(range(0, 14))
ARTIFACT_KIND = "walk_forward_hmm"
REGISTERED_BY = "m1c"
REQUEST_TIMEOUT_SECONDS = 15.0


@dataclass(frozen=True)
class WindowDigestPlan:
    window_id: int
    artifact_path: str
    generation: str
    sha256: str
    evidence_kind: str
    evidence_status: str
    mismatch_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "window_id": self.window_id,
            "artifact_path": self.artifact_path,
            "generation": self.generation,
            "sha256": self.sha256,
            "evidence_kind": self.evidence_kind,
            "evidence_status": self.evidence_status,
            "mismatch_reason": self.mismatch_reason,
        }


def _read_json_blob(bucket: Any, path: str) -> dict[str, Any] | None:
    blob = bucket.get_blob(path)
    if blob is None:
        return None
    raw = blob.download_as_bytes()
    parsed = json.loads(raw.decode("utf-8"))
    return parsed if isinstance(parsed, dict) else None


def inspect_window(bucket: Any, window_id: int) -> WindowDigestPlan:
    prefix = f"walk_forward/w{window_id}"
    artifact_path = f"{prefix}/hmm_detector.joblib"
    blob_meta = bucket.get_blob(artifact_path)
    if blob_meta is None:
        return WindowDigestPlan(
            window_id=window_id,
            artifact_path=artifact_path,
            generation="",
            sha256="",
            evidence_kind="missing_blob",
            evidence_status="mismatch",
            mismatch_reason="hmm_blob_missing",
        )

    generation = str(getattr(blob_meta, "generation", "") or "").strip()
    if not generation or not generation.isdigit():
        return WindowDigestPlan(
            window_id=window_id,
            artifact_path=artifact_path,
            generation=generation,
            sha256="",
            evidence_kind="invalid_generation",
            evidence_status="mismatch",
            mismatch_reason="generation_missing_or_non_numeric",
        )

    pinned_bytes = bucket.blob(artifact_path, generation=int(generation)).download_as_bytes()
    actual_sha256 = hashlib.sha256(pinned_bytes).hexdigest()

    if window_id in METADATA_EVIDENCE_WINDOWS:
        meta = _read_json_blob(bucket, f"{prefix}/metadata.json")
        if meta is None:
            return WindowDigestPlan(
                window_id=window_id,
                artifact_path=artifact_path,
                generation=generation,
                sha256=actual_sha256,
                evidence_kind="metadata.json",
                evidence_status="mismatch",
                mismatch_reason="metadata_json_missing",
            )
        meta_sha = str(meta.get("artifact_sha256") or "").strip()
        meta_gen = str(meta.get("artifact_generation") or "").strip()
        if meta_sha != actual_sha256:
            return WindowDigestPlan(
                window_id=window_id,
                artifact_path=artifact_path,
                generation=generation,
                sha256=actual_sha256,
                evidence_kind="metadata.json",
                evidence_status="mismatch",
                mismatch_reason="metadata_sha256_mismatch",
            )
        if meta_gen != generation:
            return WindowDigestPlan(
                window_id=window_id,
                artifact_path=artifact_path,
                generation=generation,
                sha256=actual_sha256,
                evidence_kind="metadata.json",
                evidence_status="mismatch",
                mismatch_reason="metadata_generation_mismatch",
            )
        return WindowDigestPlan(
            window_id=window_id,
            artifact_path=artifact_path,
            generation=generation,
            sha256=actual_sha256,
            evidence_kind="metadata.json",
            evidence_status="verified",
        )

    if window_id in INTEGRITY_EVIDENCE_WINDOWS:
        integrity = _read_json_blob(bucket, f"{prefix}/hmm_detector.joblib.integrity.json")
        if integrity is None:
            return WindowDigestPlan(
                window_id=window_id,
                artifact_path=artifact_path,
                generation=generation,
                sha256=actual_sha256,
                evidence_kind="integrity.json",
                evidence_status="mismatch",
                mismatch_reason="integrity_sidecar_missing",
            )
        sidecar_sha = str(integrity.get("sha256") or "").strip()
        if sidecar_sha != actual_sha256:
            return WindowDigestPlan(
                window_id=window_id,
                artifact_path=artifact_path,
                generation=generation,
                sha256=actual_sha256,
                evidence_kind="integrity.json",
                evidence_status="mismatch",
                mismatch_reason="integrity_sha256_mismatch",
            )
        return WindowDigestPlan(
            window_id=window_id,
            artifact_path=artifact_path,
            generation=generation,
            sha256=actual_sha256,
            evidence_kind="integrity.json",
            evidence_status="verified",
        )

    return WindowDigestPlan(
        window_id=window_id,
        artifact_path=artifact_path,
        generation=generation,
        sha256=actual_sha256,
        evidence_kind="present_value_only",
        evidence_status="unverified_present_value",
    )


def build_plan(
    bucket: Any,
    *,
    windows: Iterable[int] = DEFAULT_WINDOWS,
    only_verified: bool = False,
) -> tuple[list[WindowDigestPlan], list[WindowDigestPlan]]:
    entries: list[WindowDigestPlan] = []
    mismatches: list[WindowDigestPlan] = []
    for wid in windows:
        item = inspect_window(bucket, int(wid))
        if item.evidence_status == "mismatch":
            mismatches.append(item)
            entries.append(item)
        elif only_verified and item.evidence_status != "verified":
            continue
        else:
            entries.append(item)
    return entries, mismatches


def post_digest(
    item: WindowDigestPlan,
    *,
    worker_url: str,
    auth_token: str,
    source_ref: str,
    urlopen_fn: Any = urllib.request.urlopen,
) -> dict[str, Any]:
    endpoint = f"{worker_url.rstrip('/')}/api/admin/artifact-digests"
    body = json.dumps(
        {
            "artifact_path": item.artifact_path,
            "generation": item.generation,
            "sha256": item.sha256,
            "artifact_kind": ARTIFACT_KIND,
            "source_ref": source_ref,
            "registered_by": REGISTERED_BY,
        },
        ensure_ascii=False,
    ).encode("utf-8")
    req = urllib.request.Request(
        endpoint,
        data=body,
        headers={
            "Authorization": f"Bearer {auth_token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urlopen_fn(req, timeout=REQUEST_TIMEOUT_SECONDS) as resp:
            status = int(getattr(resp, "status", 0) or resp.getcode() or 0)
            return {
                "window_id": item.window_id,
                "artifact_path": item.artifact_path,
                "generation": item.generation,
                "http_status": status,
                "ok": status in (200, 201),
            }
    except urllib.error.HTTPError as exc:
        return {
            "window_id": item.window_id,
            "artifact_path": item.artifact_path,
            "generation": item.generation,
            "http_status": int(getattr(exc, "code", 0) or 0),
            "ok": False,
        }


def _parse_windows(raw: str | None) -> tuple[int, ...]:
    if not raw or not raw.strip():
        return DEFAULT_WINDOWS
    return tuple(int(part.strip()) for part in raw.split(",") if part.strip())


def _open_gcs_bucket() -> Any:
    bucket_name = (os.environ.get("GCS_BUCKET_NAME") or "").strip()
    if not bucket_name:
        raise RuntimeError("GCS_BUCKET_NAME env var is required")
    from google.cloud import storage

    return storage.Client().bucket(bucket_name)


def run_cli(
    argv: list[str] | None = None,
    *,
    bucket: Any = None,
    urlopen_fn: Any = urllib.request.urlopen,
) -> int:
    parser = argparse.ArgumentParser(
        description="Inspect and register walk-forward HMM expected digests in ops D1.",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--plan", action="store_true", help="Read-only plan (default).")
    mode.add_argument("--apply", action="store_true", help="POST verified digests to Worker admin API.")
    parser.add_argument("--windows", default="", help="Comma-separated window IDs (default: 0..13).")
    parser.add_argument(
        "--only-verified",
        action="store_true",
        help="Skip w0-w4 (windows without independent sidecar evidence).",
    )
    parser.add_argument(
        "--source-ref",
        default="",
        help="Audit source_ref (default: m1c-register-YYYYMMDD).",
    )
    args = parser.parse_args(argv)

    windows = _parse_windows(args.windows)
    source_ref = args.source_ref.strip() or f"m1c-register-{datetime.now(timezone.utc).strftime('%Y%m%d')}"
    gcs_bucket = bucket if bucket is not None else _open_gcs_bucket()
    entries, mismatches = build_plan(gcs_bucket, windows=windows, only_verified=args.only_verified)

    output: dict[str, Any] = {
        "mode": "apply" if args.apply else "plan",
        "source_ref": source_ref,
        "registered_by": REGISTERED_BY,
        "artifact_kind": ARTIFACT_KIND,
        "total_windows": len(entries),
        "mismatch_count": len(mismatches),
        "entries": [entry.to_dict() for entry in entries],
    }

    if mismatches:
        output["status"] = "aborted_mismatch"
        print(json.dumps(output, ensure_ascii=False, indent=2))
        return 2

    if not args.apply:
        output["status"] = "plan_ready"
        print(json.dumps(output, ensure_ascii=False, indent=2))
        return 0

    worker_url = (os.environ.get("STOCKVISION_WORKER_URL") or "").strip().rstrip("/")
    auth_token = (os.environ.get("STOCKVISION_AUTH_TOKEN") or "").strip()
    if not worker_url or not auth_token:
        output["status"] = "aborted_missing_worker_env"
        print(json.dumps(output, ensure_ascii=False, indent=2))
        return 3

    results: list[dict[str, Any]] = []
    for item in entries:
        res = post_digest(
            item,
            worker_url=worker_url,
            auth_token=auth_token,
            source_ref=source_ref,
            urlopen_fn=urlopen_fn,
        )
        results.append(res)
        if not res["ok"]:
            output["status"] = "apply_failed"
            output["results"] = results
            print(json.dumps(output, ensure_ascii=False, indent=2))
            return 4

    output["status"] = "applied"
    output["results"] = results
    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
