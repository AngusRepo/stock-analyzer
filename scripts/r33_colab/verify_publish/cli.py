"""CLI entrypoint for C5 verifier / write-once publisher / equivalence comparator.

Usage:
    python -m scripts.r33_colab.verify_publish verify-oof ... [--upload] [--shadow-prefix ...]
    python -m scripts.r33_colab.verify_publish verify-full-fit ... [--upload] [--shadow-prefix ...]
    python -m scripts.r33_colab.verify_publish compare --mode arrays|fs --reference ... --candidate ...

Default mode is DRY (`--upload` not passed): 0 GCS writes occur.
Canonical `execution_receipt.json` is ALWAYS scheduled before `manifest.json` / `terminal.json`.
Bucket names are NEVER printed to stdout, stderr, logs, or execution_receipt.json.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Mapping, Sequence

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
    parser.add_argument("--request-json", required=True, type=Path, help="Authorized request JSON path")
    parser.add_argument(
        "--expected-request-sha256",
        required=True,
        help="Authorized 64-hex canonical request_sha256 (fail-closed)",
    )
    parser.add_argument("--code-tar-commit-sha", required=True, help="40-hex git commit SHA of code tar")
    parser.add_argument(
        "--run-meta-json",
        type=Path,
        default=None,
        help="Optional VM run.json providing deterministic lock/code/shim sha256, elapsed_s, and CU fields",
    )
    parser.add_argument("--lock-sha256", default=None, help="Pinned venv lock sha256 (or from --run-meta-json)")
    parser.add_argument("--code-tar-sha256", default=None, help="Code tar sha256 (or from --run-meta-json)")
    parser.add_argument("--shim-sha256", default=None, help="Shim tree sha256 (or from --run-meta-json)")
    parser.add_argument("--elapsed-s", type=float, default=None, help="Fixed run elapsed seconds from VM run.json")
    parser.add_argument("--cu-delta", type=float, default=None, help="Fixed Colab CU delta from VM run.json")
    parser.add_argument("--cu-before", type=float, default=None, help="Fixed Colab CU balance before run")
    parser.add_argument("--cu-after", type=float, default=None, help="Fixed Colab CU balance after run")
    parser.add_argument("--expected-runtime", default=None, help="Expected uniform producer_runtime")
    parser.add_argument("--gpu-type", default=None, help="Actual GPU type ('A100' or 'L4', exact uppercase)")
    parser.add_argument("--staged-inputs", type=Path, default=None, help="Optional read-only staged inputs dir")
    parser.add_argument("--receipt-out", type=Path, default=None, help="Local path to write execution_receipt.json")
    parser.add_argument(
        "--shadow-prefix",
        default=None,
        help="Optional outer GCS shadow prefix applied on top of canonical paths",
    )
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
    p_oof.add_argument(
        "--manifest-path",
        default=None,
        help="Optional relative path of OOF manifest.json (defaults to canonical cohort manifest; must match if set)",
    )
    p_oof.add_argument(
        "--expected-producer-sha",
        default=None,
        help="Expected 40-hex prep producer_source_sha (required unless present in request or staged prep/manifest.json)",
    )
    p_oof.add_argument("--expected-fold-count", type=int, default=None, help="Expected number of folds (0..N-1)")
    p_oof.add_argument(
        "--expected-rows-per-family",
        type=int,
        default=None,
        help="Expected total rows per family (required unless present in verified request/staged prep manifest)",
    )

    p_ff = sub.add_parser("verify-full-fit", help="Verify full-fit outbox + terminal payload and optionally publish")
    _add_common_verify_args(p_ff)
    p_ff.add_argument(
        "--terminal-path",
        default=None,
        help="Optional relative path of terminal.json (defaults to canonical full-fit terminal; must match if set)",
    )

    p_cmp = sub.add_parser("compare", help="Compare arrays/forward outputs (E/N/D) or FS feature lists")
    p_cmp.add_argument("--mode", choices=("arrays", "fs"), default="arrays", help="Comparison mode")
    p_cmp.add_argument("--reference", required=True, type=Path, help="Reference artifact or feature list path")
    p_cmp.add_argument("--candidate", required=True, type=Path, help="Candidate artifact or feature list path")
    p_cmp.add_argument(
        "--legacy-reference",
        action="store_true",
        default=False,
        help="Allow restricted string-only legacy .npz decoding for historical Modal reference (candidate is always strict)",
    )
    p_cmp.add_argument(
        "--gpu-type",
        default=None,
        help="Optional candidate GPU type (pass 'A100' to enable Grade R rank-similar check)",
    )
    p_cmp.add_argument(
        "--model-name",
        default=None,
        help="Official alpha_model_roster model name (required when gpu_type='A100' enables Grade R)",
    )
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


def _load_run_meta_json(path: Path | None) -> Mapping[str, Any]:
    if path is None:
        return {}
    try:
        obj = json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception as exc:
        raise VerificationError("run_meta_json_unreadable", f"Failed to parse --run-meta-json: {exc}") from exc
    if not isinstance(obj, Mapping):
        raise VerificationError("run_meta_json_invalid", "--run-meta-json must be a JSON object")
    return obj


def _pick_meta(cli_val: Any, run_meta: Mapping[str, Any], key: str) -> Any:
    if cli_val is not None:
        return cli_val
    return run_meta.get(key)


def _exec_meta_from_args(args: argparse.Namespace) -> tuple[ExecutionMetadata, str | None]:
    run_meta = _load_run_meta_json(args.run_meta_json)

    lock_sha256 = _pick_meta(args.lock_sha256, run_meta, "lock_sha256")
    code_tar_sha256 = _pick_meta(args.code_tar_sha256, run_meta, "code_tar_sha256")
    shim_sha256 = _pick_meta(args.shim_sha256, run_meta, "shim_sha256")
    elapsed_s = _pick_meta(args.elapsed_s, run_meta, "elapsed_s")
    cu_delta = _pick_meta(args.cu_delta, run_meta, "cu_delta")
    cu_before = _pick_meta(args.cu_before, run_meta, "cu_before")
    cu_after = _pick_meta(args.cu_after, run_meta, "cu_after")

    cli_runtime = str(args.expected_runtime).strip() if args.expected_runtime is not None and str(args.expected_runtime).strip() else None
    raw_run_runtime = run_meta.get("producer_runtime")
    run_meta_runtime = str(raw_run_runtime).strip() if raw_run_runtime is not None and str(raw_run_runtime).strip() else None
    if cli_runtime and run_meta_runtime and cli_runtime != run_meta_runtime:
        raise VerificationError(
            "run_meta_producer_runtime_mismatch",
            f"run.json producer_runtime ({run_meta_runtime!r}) != --expected-runtime ({cli_runtime!r})",
            details={"run_meta_runtime": run_meta_runtime, "expected_runtime": cli_runtime},
        )
    effective_expected_runtime = cli_runtime or run_meta_runtime
    producer_runtime = effective_expected_runtime

    cli_gpu = args.gpu_type if getattr(args, "gpu_type", None) is not None else None
    run_meta_gpu = run_meta.get("gpu_type")
    if cli_gpu is not None and run_meta_gpu is not None and str(cli_gpu) != str(run_meta_gpu):
        raise VerificationError(
            "run_meta_gpu_type_mismatch",
            f"run.json gpu_type ({run_meta_gpu!r}) != --gpu-type ({cli_gpu!r})",
            details={"run_meta_gpu_type": run_meta_gpu, "cli_gpu_type": cli_gpu},
        )
    effective_gpu_type = cli_gpu if cli_gpu is not None else run_meta_gpu

    missing = [
        name
        for name, val in (
            ("lock_sha256", lock_sha256),
            ("code_tar_sha256", code_tar_sha256),
            ("shim_sha256", shim_sha256),
            ("elapsed_s", elapsed_s),
        )
        if val is None or (isinstance(val, str) and not val.strip())
    ]
    if missing:
        raise VerificationError(
            "execution_metadata_missing",
            f"Missing required execution metadata field(s): {missing}",
            details={"missing_fields": missing},
        )

    exec_meta = ExecutionMetadata(
        lock_sha256=str(lock_sha256),
        code_tar_sha256=str(code_tar_sha256),
        shim_sha256=str(shim_sha256),
        elapsed_s=float(elapsed_s),
        cu_delta=float(cu_delta) if cu_delta is not None else None,
        cu_before=float(cu_before) if cu_before is not None else None,
        cu_after=float(cu_after) if cu_after is not None else None,
        producer_runtime=producer_runtime,
        gpu_type=effective_gpu_type,
    )
    return exec_meta, effective_expected_runtime


def run_cli(argv: Sequence[str] | None = None, *, injected_bucket: Any | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    bucket_name_for_redaction = (
        os.environ.get(str(getattr(args, "bucket_env", "STOCKVISION_GCS_BUCKET")), "").strip() or None
    )

    try:
        if args.command == "compare":
            if args.mode == "arrays":
                report = compare_files(
                    args.reference,
                    args.candidate,
                    legacy_reference=bool(args.legacy_reference),
                    gpu_type=getattr(args, "gpu_type", None),
                    model_name=getattr(args, "model_name", None),
                )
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
        request_obj = json.loads(Path(args.request_json).read_text(encoding="utf-8"))
        exec_meta, effective_expected_runtime = _exec_meta_from_args(args)

        if args.command == "verify-oof":
            verified = verify_oof_outbox(
                outbox_dir=args.outbox,
                oof_request=request_obj,
                expected_request_sha256=args.expected_request_sha256,
                manifest_rel_path=args.manifest_path,
                vm_sha256_manifest=vm_manifest,
                code_tar_commit_sha=args.code_tar_commit_sha,
                execution_meta=exec_meta,
                expected_producer_source_sha=args.expected_producer_sha,
                expected_producer_runtime=effective_expected_runtime,
                expected_fold_count=args.expected_fold_count,
                expected_rows_per_family=args.expected_rows_per_family,
                staged_inputs_dir=args.staged_inputs,
                receipt_output_path=args.receipt_out,
            )
        elif args.command == "verify-full-fit":
            verified = verify_full_fit_outbox(
                outbox_dir=args.outbox,
                terminal_rel_path=args.terminal_path,
                full_fit_request=request_obj,
                expected_request_sha256=args.expected_request_sha256,
                vm_sha256_manifest=vm_manifest,
                execution_meta=exec_meta,
                code_tar_commit_sha=args.code_tar_commit_sha,
                expected_producer_runtime=effective_expected_runtime,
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
