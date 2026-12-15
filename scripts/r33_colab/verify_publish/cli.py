"""CLI entrypoint for C5 verifier / write-once publisher / equivalence comparator.

Usage:
    python -m scripts.r33_colab.verify_publish verify-oof ... [--upload] [--shadow-prefix ...]
    python -m scripts.r33_colab.verify_publish verify-full-fit ... [--upload] [--shadow-prefix ...]
    python -m scripts.r33_colab.verify_publish compare --mode arrays|fs --reference ... --candidate ...

Default mode is DRY (`--upload` not passed): 0 GCS writes occur.
Bucket names are NEVER printed to stdout, stderr, logs, or execution_receipt.json.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Sequence

from .common import (
    ExecutionMetadata,
    VerificationError,
    redact_bucket_references,
    sanitize_structure,
)
from .compare import (
    GRADE_DRIFT,
    compare_feature_lists,
    compare_files,
    load_feature_list,
)
from .full_fit_verifier import verify_full_fit_outbox
from .oof_verifier import verify_oof_outbox
from .publisher import open_gcs_bucket, publish_verified_outbox


def _add_common_verify_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--outbox", required=True, type=Path, help="Local outbox directory")
    parser.add_argument("--vm-sha-manifest", required=True, type=Path, help="VM-computed sha256 manifest JSON")
    parser.add_argument("--lock-sha256", required=True, help="Pinned venv lock sha256")
    parser.add_argument("--code-tar-sha256", required=True, help="Code tar sha256")
    parser.add_argument("--shim-sha256", required=True, help="Shim tree sha256")
    parser.add_argument("--elapsed-s", required=True, type=float, help="Wall-clock elapsed seconds")
    parser.add_argument("--cu-delta", type=float, default=None, help="Colab CU delta")
    parser.add_argument("--cu-before", type=float, default=None, help="Colab CU balance before run")
    parser.add_argument("--cu-after", type=float, default=None, help="Colab CU balance after run")
    parser.add_argument("--expected-runtime", default=None, help="Expected uniform producer_runtime")
    parser.add_argument("--staged-inputs", type=Path, default=None, help="Optional read-only staged inputs dir")
    parser.add_argument("--receipt-out", type=Path, default=None, help="Local path to write execution_receipt.json")
    parser.add_argument(
        "--execution-receipt-gcs-path",
        default=None,
        help="Optional relative GCS object path for execution_receipt.json (uploaded before manifest/terminal)",
    )
    parser.add_argument("--shadow-prefix", default=None, help="Optional GCS shadow prefix override")
    parser.add_argument(
        "--upload",
        action="store_true",
        default=False,
        help="Execute write-once GCS upload (default is DRY mode with 0 GCS writes)",
    )
    parser.add_argument(
        "--bucket-env",
        default="STOCKVISION_GCS_BUCKET",
        help="Environment variable holding target GCS bucket name (never printed or logged)",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="verify_publish",
        description="R33 Colab C5 verifier, write-once publisher, and E/N/D equivalence comparator",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_oof = sub.add_parser("verify-oof", help="Verify OOF outbox and optionally write-once publish")
    _add_common_verify_args(p_oof)
    p_oof.add_argument("--manifest-path", required=True, help="Relative path of OOF manifest.json in outbox")
    p_oof.add_argument("--code-tar-commit-sha", required=True, help="40-hex git commit SHA of code tar")
    p_oof.add_argument("--expected-producer-sha", default=None, help="Expected 40-hex prep producer_source_sha")
    p_oof.add_argument("--expected-fold-count", type=int, default=None, help="Expected number of folds (0..N-1)")
    p_oof.add_argument("--expected-rows-per-family", type=int, default=None, help="Expected total rows per family")

    p_ff = sub.add_parser("verify-full-fit", help="Verify full-fit outbox + terminal payload and optionally publish")
    _add_common_verify_args(p_ff)
    p_ff.add_argument("--terminal-path", required=True, help="Relative path of terminal.json in outbox")
    p_ff.add_argument("--request-json", required=True, type=Path, help="full_fit_request.json path")
    p_ff.add_argument("--code-tar-commit-sha", default=None, help="Optional 40-hex git commit SHA of code tar")

    p_cmp = sub.add_parser("compare", help="Compare arrays/forward outputs (E/N/D) or FS feature lists")
    p_cmp.add_argument("--mode", choices=("arrays", "fs"), default="arrays", help="Comparison mode")
    p_cmp.add_argument("--reference", required=True, type=Path, help="Reference artifact or feature list path")
    p_cmp.add_argument("--candidate", required=True, type=Path, help="Candidate artifact or feature list path")
    p_cmp.add_argument(
        "--fail-on-drift",
        action="store_true",
        default=False,
        help="Exit non-zero if array grade is D or FS feature sets differ",
    )
    return parser


def _resolve_bucket_for_upload(args: argparse.Namespace, *, injected_bucket: Any | None = None) -> tuple[Any | None, str | None]:
    bucket_name = os.environ.get(str(args.bucket_env), "").strip() or None
    if not args.upload:
        return None, bucket_name
    if injected_bucket is not None:
        return injected_bucket, bucket_name
    if not bucket_name:
        raise VerificationError(
            "gcs_bucket_env_missing",
            f"Environment variable {args.bucket_env!r} must be set when --upload is enabled",
        )
    return open_gcs_bucket(bucket_name), bucket_name


def _exec_meta_from_args(args: argparse.Namespace) -> ExecutionMetadata:
    return ExecutionMetadata(
        lock_sha256=args.lock_sha256,
        code_tar_sha256=args.code_tar_sha256,
        shim_sha256=args.shim_sha256,
        elapsed_s=args.elapsed_s,
        cu_delta=args.cu_delta,
        cu_before=args.cu_before,
        cu_after=args.cu_after,
        producer_runtime=args.expected_runtime,
    )


def run_cli(argv: Sequence[str] | None = None, *, injected_bucket: Any | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    bucket_name_for_redaction = (
        os.environ.get(str(getattr(args, "bucket_env", "STOCKVISION_GCS_BUCKET")), "").strip() or None
    )

    try:
        if args.command == "compare":
            if args.mode == "arrays":
                report = compare_files(args.reference, args.candidate)
                payload = report.to_dict()
                print(json.dumps(payload, sort_keys=True, indent=2))
                if args.fail_on_drift and report.grade == GRADE_DRIFT:
                    return 2
                return 0
            ref_feats = load_feature_list(args.reference)
            cand_feats = load_feature_list(args.candidate)
            payload = compare_feature_lists(ref_feats, cand_feats)
            print(json.dumps(payload, sort_keys=True, indent=2))
            if args.fail_on_drift and not payload["exact_set_match"]:
                return 2
            return 0

        vm_manifest = json.loads(Path(args.vm_sha_manifest).read_text(encoding="utf-8"))
        exec_meta = _exec_meta_from_args(args)

        if args.command == "verify-oof":
            verified = verify_oof_outbox(
                outbox_dir=args.outbox,
                manifest_rel_path=args.manifest_path,
                vm_sha256_manifest=vm_manifest,
                code_tar_commit_sha=args.code_tar_commit_sha,
                execution_meta=exec_meta,
                expected_producer_source_sha=args.expected_producer_sha,
                expected_producer_runtime=args.expected_runtime,
                expected_fold_count=args.expected_fold_count,
                expected_rows_per_family=args.expected_rows_per_family,
                staged_inputs_dir=args.staged_inputs,
                receipt_output_path=args.receipt_out,
            )
        elif args.command == "verify-full-fit":
            request_obj = json.loads(Path(args.request_json).read_text(encoding="utf-8"))
            verified = verify_full_fit_outbox(
                outbox_dir=args.outbox,
                terminal_rel_path=args.terminal_path,
                full_fit_request=request_obj,
                vm_sha256_manifest=vm_manifest,
                execution_meta=exec_meta,
                code_tar_commit_sha=args.code_tar_commit_sha,
                expected_producer_runtime=args.expected_runtime,
                staged_inputs_dir=args.staged_inputs,
                receipt_output_path=args.receipt_out,
            )
        else:
            raise VerificationError("unknown_command", f"Unsupported command: {args.command}")

        bucket, resolved_bucket_name = _resolve_bucket_for_upload(args, injected_bucket=injected_bucket)
        bucket_name_for_redaction = resolved_bucket_name or bucket_name_for_redaction
        publish_result = publish_verified_outbox(
            verified,
            bucket=bucket,
            upload=bool(args.upload),
            shadow_prefix=args.shadow_prefix,
            execution_receipt_rel_path=args.execution_receipt_gcs_path,
            bucket_name_for_redaction=bucket_name_for_redaction,
        )
        output = sanitize_structure(
            {
                "status": "ok",
                "execution_receipt": verified.execution_receipt,
                "publish": publish_result.to_dict(),
            },
            bucket_name=bucket_name_for_redaction,
        )
        print(json.dumps(output, sort_keys=True, indent=2))
        return 0
    except Exception as exc:
        safe_err = redact_bucket_references(str(exc), bucket_name=bucket_name_for_redaction)
        code = getattr(exc, "code", type(exc).__name__)
        err_payload = sanitize_structure(
            {"status": "rejected", "code": str(code), "error": safe_err},
            bucket_name=bucket_name_for_redaction,
        )
        print(json.dumps(err_payload, sort_keys=True), file=sys.stderr)
        return 1
