"""M1-c operator tool: inspect and register walk-forward HMM expected digests (Card #668 SPEC §1.5 + §8.1(5)).

Default mode is `--plan` (read-only) with `--evidence launch-1214`:
  - w5-w6: `metadata.json` (`artifact_sha256` and `artifact_generation`)
  - w7-w13: `hmm_detector.joblib.integrity.json` (`sha256`)
  - w0-w4: no independent sidecar evidence (`unverified_present_value`; skipped when `--only-verified` is set)

Post-retrain backfill mode (`--evidence manifest --cohort <cohort_id>` per SPEC §8.1(5)):
  - Reads `walk_forward/oof_cohorts/<cohort_id>/manifest.json` from GCS.
  - Cross-checks every requested window's pinned GCS bytes sha256 and generation against
    `manifest.windows[].hmm_result.artifact_sha256` and `artifact_generation` (and `artifact_path` if present).

If ANY window fails verification, exits 2 and registers NOTHING.
Never prints the GCS bucket name or auth token.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import hmac
import json
import os
import re
from typing import Any, Iterable
import urllib.error
import urllib.request

METADATA_EVIDENCE_WINDOWS = frozenset({5, 6})
INTEGRITY_EVIDENCE_WINDOWS = frozenset(range(7, 14))
DEFAULT_WINDOWS = tuple(range(0, 14))
ARTIFACT_KIND = "walk_forward_hmm"
REGISTERED_BY = "m1c"
REQUEST_TIMEOUT_SECONDS = 15.0

EVIDENCE_LAUNCH_1214 = "launch-1214"
EVIDENCE_MANIFEST = "manifest"
_COHORT_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_DIGITS_RE = re.compile(r"^[0-9]+$")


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


def _is_valid_cohort_id(cohort_id: str) -> bool:
    if not cohort_id or not _COHORT_ID_RE.fullmatch(cohort_id):
        return False
    if cohort_id in (".", "..") or ".." in cohort_id:
        return False
    return True


def _load_manifest_hmm_results(bucket: Any, cohort_id: str) -> dict[int, Any] | None:
    manifest_path = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
    try:
        manifest = _read_json_blob(bucket, manifest_path)
    except Exception:
        return None
    if not isinstance(manifest, dict):
        return None
    windows = manifest.get("windows")
    if not isinstance(windows, list):
        return None
    by_wid: dict[int, Any] = {}
    for entry in windows:
        if not isinstance(entry, dict) or "window_id" not in entry:
            continue
        try:
            wid = int(entry["window_id"])
        except (TypeError, ValueError):
            continue
        by_wid[wid] = entry.get("hmm_result")
    return by_wid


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
        if not hmac.compare_digest(meta_sha, actual_sha256):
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
        sidecar_sha = str(integrity.get("sha256") or "").strip().removeprefix("sha256:")
        if str(integrity.get("artifact_path") or "") != artifact_path or str(integrity.get("generation") or "") != generation:
            return WindowDigestPlan(
                window_id=window_id,
                artifact_path=artifact_path,
                generation=generation,
                sha256=actual_sha256,
                evidence_kind="integrity.json",
                evidence_status="mismatch",
                mismatch_reason="integrity_binding_mismatch",
            )
        if not hmac.compare_digest(sidecar_sha, actual_sha256):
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


def inspect_window_against_manifest(
    bucket: Any,
    window_id: int,
    *,
    cohort_id: str,
    hmm_result: Any,
) -> WindowDigestPlan:
    evidence_kind = f"manifest:{cohort_id}"
    artifact_path = f"walk_forward/w{window_id}/hmm_detector.joblib"
    blob_meta = bucket.get_blob(artifact_path)
    if blob_meta is None:
        return WindowDigestPlan(
            window_id=window_id,
            artifact_path=artifact_path,
            generation="",
            sha256="",
            evidence_kind=evidence_kind,
            evidence_status="mismatch",
            mismatch_reason="hmm_blob_missing",
        )

    generation = str(getattr(blob_meta, "generation", "") or "").strip()
    if not _DIGITS_RE.fullmatch(generation):
        return WindowDigestPlan(
            window_id=window_id,
            artifact_path=artifact_path,
            generation=generation,
            sha256="",
            evidence_kind=evidence_kind,
            evidence_status="mismatch",
            mismatch_reason="generation_missing_or_non_numeric",
        )

    pinned_bytes = bucket.blob(artifact_path, generation=int(generation)).download_as_bytes()
    actual_sha256 = hashlib.sha256(pinned_bytes).hexdigest()

    if not isinstance(hmm_result, dict):
        return WindowDigestPlan(
            window_id=window_id,
            artifact_path=artifact_path,
            generation=generation,
            sha256=actual_sha256,
            evidence_kind=evidence_kind,
            evidence_status="mismatch",
            mismatch_reason="manifest_hmm_result_missing",
        )

    manifest_sha = str(hmm_result.get("artifact_sha256") or "").strip()
    manifest_gen = str(hmm_result.get("artifact_generation") or "").strip()
    manifest_path = str(hmm_result.get("artifact_path") or "").strip()

    if not _SHA256_RE.fullmatch(manifest_sha):
        return WindowDigestPlan(
            window_id=window_id,
            artifact_path=artifact_path,
            generation=generation,
            sha256=actual_sha256,
            evidence_kind=evidence_kind,
            evidence_status="mismatch",
            mismatch_reason="manifest_artifact_sha256_missing_or_invalid",
        )
    if not _DIGITS_RE.fullmatch(manifest_gen):
        return WindowDigestPlan(
            window_id=window_id,
            artifact_path=artifact_path,
            generation=generation,
            sha256=actual_sha256,
            evidence_kind=evidence_kind,
            evidence_status="mismatch",
            mismatch_reason="manifest_artifact_generation_missing_or_invalid",
        )
    if manifest_path and manifest_path != artifact_path:
        return WindowDigestPlan(
            window_id=window_id,
            artifact_path=artifact_path,
            generation=generation,
            sha256=actual_sha256,
            evidence_kind=evidence_kind,
            evidence_status="mismatch",
            mismatch_reason="manifest_artifact_path_mismatch",
        )
    if not hmac.compare_digest(actual_sha256, manifest_sha):
        return WindowDigestPlan(
            window_id=window_id,
            artifact_path=artifact_path,
            generation=generation,
            sha256=actual_sha256,
            evidence_kind=evidence_kind,
            evidence_status="mismatch",
            mismatch_reason="manifest_sha256_mismatch",
        )
    if generation != manifest_gen:
        return WindowDigestPlan(
            window_id=window_id,
            artifact_path=artifact_path,
            generation=generation,
            sha256=actual_sha256,
            evidence_kind=evidence_kind,
            evidence_status="mismatch",
            mismatch_reason="manifest_generation_mismatch",
        )

    return WindowDigestPlan(
        window_id=window_id,
        artifact_path=artifact_path,
        generation=generation,
        sha256=actual_sha256,
        evidence_kind=evidence_kind,
        evidence_status="manifest_verified",
    )


def build_plan(
    bucket: Any,
    *,
    windows: Iterable[int] = DEFAULT_WINDOWS,
    only_verified: bool = False,
    evidence: str = EVIDENCE_LAUNCH_1214,
    cohort_id: str | None = None,
) -> tuple[list[WindowDigestPlan], list[WindowDigestPlan]]:
    entries: list[WindowDigestPlan] = []
    mismatches: list[WindowDigestPlan] = []

    if evidence == EVIDENCE_MANIFEST:
        resolved_cohort = str(cohort_id or "").strip()
        if not _is_valid_cohort_id(resolved_cohort):
            raise ValueError("manifest_cohort_id_missing_or_invalid")
        hmm_by_wid = _load_manifest_hmm_results(bucket, resolved_cohort)
        if hmm_by_wid is None:
            raise ValueError("manifest_missing_or_invalid")
        for wid in windows:
            item = inspect_window_against_manifest(
                bucket,
                int(wid),
                cohort_id=resolved_cohort,
                hmm_result=hmm_by_wid.get(int(wid)),
            )
            if item.evidence_status == "mismatch":
                mismatches.append(item)
            entries.append(item)
        return entries, mismatches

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
            "User-Agent": "stockvision-m1c-tool/1.0",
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
            "error": "HTTPError",
            "ok": False,
        }
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return {
            "window_id": item.window_id,
            "artifact_path": item.artifact_path,
            "generation": item.generation,
            "http_status": 0,
            "error": type(exc).__name__,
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
    parser.add_argument(
        "--evidence",
        choices=(EVIDENCE_LAUNCH_1214, EVIDENCE_MANIFEST),
        default=EVIDENCE_LAUNCH_1214,
        help="Verification source: launch-1214 (metadata/integrity sidecars) or manifest (cohort manifest.json).",
    )
    parser.add_argument(
        "--cohort",
        default="",
        help="Cohort ID for --evidence manifest (reads walk_forward/oof_cohorts/<cohort>/manifest.json).",
    )
    parser.add_argument("--windows", default="", help="Comma-separated window IDs (default: 0..13).")
    parser.add_argument(
        "--only-verified",
        action="store_true",
        help="Skip w0-w4 (windows without independent sidecar evidence) in launch-1214 mode.",
    )
    parser.add_argument(
        "--source-ref",
        default="",
        help="Audit source_ref (default: m1c-register-YYYYMMDD or m1c-backfill:<cohort_id>).",
    )
    args = parser.parse_args(argv)

    windows = _parse_windows(args.windows)
    cohort_id = str(args.cohort or "").strip()
    if args.evidence == EVIDENCE_MANIFEST and not _is_valid_cohort_id(cohort_id):
        print(json.dumps({
            "mode": "apply" if args.apply else "plan",
            "evidence": args.evidence,
            "status": "aborted_invalid_cohort",
            "error": "manifest_cohort_id_missing_or_invalid",
        }, ensure_ascii=False, indent=2))
        return 2
    if args.evidence != EVIDENCE_MANIFEST and cohort_id:
        print(json.dumps({
            "mode": "apply" if args.apply else "plan",
            "evidence": args.evidence,
            "status": "aborted_invalid_args",
            "error": "cohort_requires_manifest_evidence",
        }, ensure_ascii=False, indent=2))
        return 2

    if args.source_ref.strip():
        default_source_ref = args.source_ref.strip()
    elif args.evidence == EVIDENCE_MANIFEST:
        default_source_ref = f"m1c-backfill:{cohort_id}"
    else:
        default_source_ref = f"m1c-register-{datetime.now(timezone.utc).strftime('%Y%m%d')}"

    gcs_bucket = bucket if bucket is not None else _open_gcs_bucket()
    try:
        entries, mismatches = build_plan(
            gcs_bucket,
            windows=windows,
            only_verified=args.only_verified,
            evidence=args.evidence,
            cohort_id=cohort_id or None,
        )
    except ValueError as exc:
        print(json.dumps({
            "mode": "apply" if args.apply else "plan",
            "evidence": args.evidence,
            "cohort_id": cohort_id or None,
            "status": "aborted_mismatch",
            "error": str(exc),
        }, ensure_ascii=False, indent=2))
        return 2

    output: dict[str, Any] = {
        "mode": "apply" if args.apply else "plan",
        "evidence": args.evidence,
        "cohort_id": cohort_id or None,
        "source_ref": default_source_ref,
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
        item_source_ref = (
            f"{default_source_ref}:w{item.window_id}"
            if (args.evidence == EVIDENCE_MANIFEST and not args.source_ref.strip())
            else default_source_ref
        )
        res = post_digest(
            item,
            worker_url=worker_url,
            auth_token=auth_token,
            source_ref=item_source_ref,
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
