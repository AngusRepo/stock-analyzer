"""Read-only CLI for Wei 2026-12-20 AQ2: pre-trigger MASTER mkt16 coverage early report.

Inspects a sealed canonical prep manifest and its bound capture blocks in GCS strictly
read-only (never writes any GCS object, never calls Modal) and reports whether MASTER /
MASTER_RESID3 would fail closed at full-fit due to missing mkt16 coverage over
[signal_date_min, signal_date_max].

Exit codes:
  0  All mkt16 blocks cover [signal_date_min, signal_date_max] (master_would_fail_closed=false).
  2  Coverage gap or data fault detected (master_would_fail_closed=true); WARN emitted to stderr.
  1  Invalid arguments or transient GCS/read error (status=unavailable, master_would_fail_closed=true).
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import sys
from pathlib import Path
from typing import Any, Callable


def _ensure_ml_service_on_path() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    svc_dir = str(repo_root / "ml-service")
    if svc_dir not in sys.path:
        sys.path.insert(0, svc_dir)


def _normalize_manifest_path(prep_prefix: str) -> str:
    cleaned = str(prep_prefix or "").strip().strip("/")
    if not cleaned:
        raise ValueError("prep_prefix_empty")
    if cleaned.endswith("/manifest.json") or cleaned == "manifest.json":
        return cleaned
    return f"{cleaned}/manifest.json"


def _open_readonly_gcs_bucket(bucket_name: str):
    from google.cloud import storage

    return storage.Client().bucket(bucket_name)


def run_report(
    *,
    prep_prefix: str,
    manifest_checksum: str,
    bucket_name: str,
    bucket_factory: Callable[[str], Any] | None = None,
    block_builders=None,
    sessions_fn=None,
) -> tuple[int, dict[str, Any], str | None]:
    """Execute the read-only early coverage report and return (exit_code, payload, warn_msg)."""
    _ensure_ml_service_on_path()
    from app import market_conditioner_release as mcr

    manifest_path = _normalize_manifest_path(prep_prefix)
    checksum = str(manifest_checksum or "").strip().lower()
    if len(checksum) != 64:
        raise ValueError("manifest_checksum_must_be_64_hex")
    bname = str(bucket_name or "").strip()
    if not bname:
        raise ValueError("gcs_bucket_name_missing")

    snapshot = {
        "manifest_path": manifest_path,
        "manifest_checksum": checksum,
    }
    bucket = (bucket_factory or _open_readonly_gcs_bucket)(bname)
    try:
        with contextlib.redirect_stdout(sys.stderr):
            report = mcr.master_mkt16_coverage_early_report(
                bucket,
                snapshot,
                block_builders=block_builders,
                sessions_fn=sessions_fn,
            )
    except mcr.PrecheckUnavailable as exc:
        payload = {
            "schema_version": mcr.MKT16_EARLY_REPORT_SCHEMA,
            "status": "unavailable",
            "prep_manifest_path": manifest_path,
            "prep_manifest_checksum": checksum,
            "master_would_fail_closed": True,
            "error": str(exc),
        }
        return 1, payload, f"WARN: MASTER mkt16 early report unavailable ({exc}); master_would_fail_closed=true"

    payload = {
        "status": "gap_detected" if report.get("master_would_fail_closed") else "ok",
        "prep_manifest_path": manifest_path,
        **report,
    }
    if report.get("master_would_fail_closed"):
        warn = (
            "WARN: MASTER mkt16 coverage gap detected "
            f"(master_would_fail_closed=true; master_reason={report.get('master_reason')}; "
            f"range={report.get('signal_date_min')}..{report.get('signal_date_max')})"
        )
        return 2, payload, warn
    return 0, payload, None


def main(
    argv: list[str] | None = None,
    *,
    bucket_factory: Callable[[str], Any] | None = None,
    block_builders=None,
    sessions_fn=None,
) -> int:
    parser = argparse.ArgumentParser(
        description="Read-only pre-trigger MASTER mkt16 coverage early report (Wei 2026-12-20 AQ2)."
    )
    parser.add_argument(
        "--prep-prefix",
        required=True,
        help="GCS prefix of the sealed canonical prep (or full path ending with /manifest.json).",
    )
    parser.add_argument(
        "--manifest-checksum",
        required=True,
        help="Expected 64-char SHA-256 manifest_checksum of the sealed canonical prep.",
    )
    parser.add_argument(
        "--bucket",
        default=os.environ.get("GCS_BUCKET_NAME", ""),
        help="GCS bucket name (defaults to $GCS_BUCKET_NAME).",
    )
    parser.add_argument(
        "--output",
        default="",
        help="Optional local file path to save the JSON report (never writes to GCS).",
    )
    args = parser.parse_args(argv)

    try:
        exit_code, payload, warn_msg = run_report(
            prep_prefix=args.prep_prefix,
            manifest_checksum=args.manifest_checksum,
            bucket_name=args.bucket,
            bucket_factory=bucket_factory,
            block_builders=block_builders,
            sessions_fn=sessions_fn,
        )
    except Exception as exc:  # noqa: BLE001
        err_payload = {
            "status": "error",
            "master_would_fail_closed": True,
            "error": f"{type(exc).__name__}:{exc}",
        }
        print(json.dumps(err_payload, indent=2, ensure_ascii=False))
        print(f"WARN: MASTER mkt16 early report failed ({type(exc).__name__}: {exc})", file=sys.stderr)
        return 1

    text = json.dumps(payload, indent=2, ensure_ascii=False)
    print(text)
    if args.output:
        Path(args.output).write_text(text + "\n", encoding="utf-8")
    if warn_msg:
        print(warn_msg, file=sys.stderr)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
