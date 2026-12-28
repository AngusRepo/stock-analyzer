"""Thin real-upload wrapper for Gate G-B6 interrupted & resumed upload evidence (CR r2 F3 + Card #917).

Why this exists:
- `scripts/r33_colab/verify_publish/cli.py` raises `PublishTransportError` on mid-upload
  interruption and writes only `{"status": "rejected", ...}` to stderr (stdout empty),
  without emitting `planned_targets`, `uploaded_targets`, or `execution_receipt`, and does NOT
  enforce rehearsal-specific Shadow-B 150 CU guards (monthly production uses `verify_publish` directly).
- This wrapper leaves `verify_publish` completely untouched. For G-B6, BOTH Run 1 (with
  `--interrupt-after N`) AND Run 2 (without `--interrupt-after`) run through this wrapper so
  BOTH passes enforce the Shadow-B <= 150 CU guard (including verifying the published OOF
  `run_key` is present in the verified ledger) BEFORE opening any GCS bucket, and record
  `shadow_b_cu_check`, `publish`, `execution_receipt`, and provenance into `upload_run1.json`
  and `upload_run2.json`.
- Bucket names, tokens, and TOTP codes are NEVER written to stdout, stderr, or log files.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
from typing import Any, Mapping, Sequence

from scripts.r33_colab.poller.auth_store import derive_run_key
from scripts.r33_colab.verify_publish.common import (
    ExecutionMetadata,
    VerificationError,
    normalize_rel_path,
    redact_bucket_references,
)
from scripts.r33_colab.verify_publish.full_fit_verifier import verify_full_fit_outbox
from scripts.r33_colab.verify_publish.oof_verifier import verify_oof_outbox
from scripts.r33_colab.verify_publish.publisher import (
    PublishTransportError,
    build_publish_plan,
    open_gcs_bucket,
    publish_verified_outbox,
)

from .common import (
    REHEARSAL_SHADOW_PREFIX_ROOT,
    sanitize_report_payload,
    validate_rehearsal_shadow_prefix,
)
from .shadow_b_cu_guard import (
    SHADOW_B_MONTHLY_CU_CAP,
    ShadowBCuGuardError,
    assert_run_key_in_shadow_b_cu_check,
    verify_shadow_b_cu_cap,
)


class _RecordingInterruptibleUploadBucket:
    """Thin GCS bucket proxy that records actual write-once uploads and optionally interrupts after N writes."""

    def __init__(self, inner_bucket: Any, *, interrupt_after: int | None = None) -> None:
        self._inner = inner_bucket
        self.interrupt_after = interrupt_after
        self.uploaded_targets: list[str] = []
        self.skipped_or_existing_checks: list[str] = []

    def blob(self, blob_name: str) -> Any:
        parent = self
        inner_blob = self._inner.blob(blob_name)

        class _ProxyBlob:
            name = blob_name

            def exists(self) -> bool:
                return inner_blob.exists()

            def download_as_bytes(self) -> bytes:
                return inner_blob.download_as_bytes()

            def download_as_text(self) -> str:
                return inner_blob.download_as_text()

            def upload_from_string(
                self,
                data: str | bytes,
                content_type: str | None = None,
                if_generation_match: int | None = None,
            ) -> None:
                if parent.interrupt_after is not None and len(parent.uploaded_targets) >= parent.interrupt_after:
                    raise RuntimeError(f"gb6_controlled_mid_upload_interrupt_after_{parent.interrupt_after}")
                inner_blob.upload_from_string(
                    data,
                    content_type=content_type,
                    if_generation_match=if_generation_match,
                )
                parent.uploaded_targets.append(blob_name)

        return _ProxyBlob()


def _load_json_dict(path: Path, *, label: str) -> dict[str, Any]:
    obj = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(obj, dict):
        raise VerificationError(f"{label}_invalid", f"{label} must be a JSON object")
    return obj


def _exec_meta_from_meta_or_args(
    *,
    run_meta: Mapping[str, Any],
    lock_sha256: str | None = None,
    code_tar_sha256: str | None = None,
    shim_sha256: str | None = None,
    elapsed_s: float | None = None,
    cu_delta: float | None = None,
    cu_before: float | None = None,
    cu_after: float | None = None,
    expected_runtime: str | None = None,
) -> tuple[ExecutionMetadata, str | None]:
    def _pick(val: Any, key: str) -> Any:
        return val if val is not None else run_meta.get(key)

    eff_runtime = (
        str(expected_runtime).strip()
        if expected_runtime is not None and str(expected_runtime).strip()
        else (str(run_meta.get("producer_runtime") or "").strip() or None)
    )
    meta = ExecutionMetadata(
        lock_sha256=str(_pick(lock_sha256, "lock_sha256")),
        code_tar_sha256=str(_pick(code_tar_sha256, "code_tar_sha256")),
        shim_sha256=str(_pick(shim_sha256, "shim_sha256")),
        elapsed_s=float(_pick(elapsed_s, "elapsed_s")),
        cu_delta=float(_pick(cu_delta, "cu_delta")) if _pick(cu_delta, "cu_delta") is not None else None,
        cu_before=float(_pick(cu_before, "cu_before")) if _pick(cu_before, "cu_before") is not None else None,
        cu_after=float(_pick(cu_after, "cu_after")) if _pick(cu_after, "cu_after") is not None else None,
        producer_runtime=eff_runtime,
        gpu_type=run_meta.get("gpu_type"),
    )
    return meta, eff_runtime


def run_recorded_upload(
    *,
    mode: str,
    outbox_dir: Path,
    vm_sha_manifest_path: Path,
    request_json_path: Path,
    expected_request_sha256: str,
    code_tar_commit_sha: str,
    output_log_path: Path,
    run_meta_json_path: Path | None = None,
    staged_inputs_dir: Path | None = None,
    shadow_prefix: str | None = None,
    expected_producer_sha: str | None = None,
    expected_rows_per_family: int | None = None,
    expected_fold_count: int | None = None,
    expected_runtime: str | None = None,
    lock_sha256: str | None = None,
    code_tar_sha256: str | None = None,
    shim_sha256: str | None = None,
    elapsed_s: float | None = None,
    cu_delta: float | None = None,
    cu_before: float | None = None,
    cu_after: float | None = None,
    run_key: str | None = None,
    runs_roots: Sequence[Path | str] | None = None,
    sibling_runs_roots: Sequence[Path | str] | None = None,
    cu_month: str | None = None,
    shadow_b_cu_cap: float = SHADOW_B_MONTHLY_CU_CAP,
    upload: bool = False,
    interrupt_after: int | None = None,
    bucket_env: str = "STOCKVISION_GCS_BUCKET",
    injected_bucket: Any | None = None,
    repo_root: Path | None = None,
) -> tuple[int, dict[str, Any]]:
    """Run real verify+write-once publish, recording exact writes and emitting JSON log even on interrupt.

    Safety invariants (CR r4 F2/F3 + Card #917):
    - Defaults to `upload=False` (dry-run: 0 GCS opens, 0 writes, `dry_run: true` in log).
    - When `upload=True`, `--shadow-prefix` is MANDATORY and MUST be under `shadow/r33-`; empty or
      production/other prefixes are rejected BEFORE opening any GCS bucket.
    - When `upload=True`, `--runs-root` (plus any `--sibling-runs-root`) is MANDATORY and ALL
      same-month `shadow_b` runs MUST be settled (no open `active_session`/`pending_session`),
      carry valid `cumulative_cu`, and sum <= 150.0 CU BEFORE opening any GCS bucket (0 writes).
    - Non-transport errors (e.g. `gcs_write_once_sha256_conflict`) write `status: "rejected"` and
      `error_code` into the log and re-raise (rc 1) — NEVER written as `status: "ok"`.

    Returns `(exit_code, log_payload)`:
    - `exit_code == 0` when dry-run or live upload completed without interruption.
    - `exit_code == 2` when live upload was interrupted mid-flight (still writes valid `upload_run1.json` in `finally`).
    """
    if mode not in {"oof", "full_fit"}:
        raise ValueError(f"invalid_upload_mode:{mode}")
    if interrupt_after is not None and int(interrupt_after) < 1:
        raise ValueError(f"interrupt_after_must_be_ge_1:{interrupt_after}")

    # CR r4 F2: Reject missing or non-rehearsal shadow prefix BEFORE opening any bucket or verifying!
    clean_shadow: str | None
    if upload:
        clean_shadow = validate_rehearsal_shadow_prefix(shadow_prefix)
    elif shadow_prefix is not None and str(shadow_prefix).strip():
        clean_shadow = normalize_rel_path(str(shadow_prefix).strip().rstrip("/"))
    else:
        clean_shadow = None

    # Card #917: Fail-closed pre-publish check — sum of all same-month `shadow_b` runs <= 150 CU
    # BEFORE opening any GCS bucket (0 GCS writes on missing ledger, {}, open session, or > 150 CU).
    all_cu_roots: list[Path | str] = [*(runs_roots or ()), *(sibling_runs_roots or ())]
    shadow_b_cu_check: dict[str, Any] | None = None
    if upload or all_cu_roots:
        shadow_b_cu_check = verify_shadow_b_cu_cap(
            all_cu_roots,
            year_month=cu_month,
            cap_cu=shadow_b_cu_cap,
        )

    bucket_name = os.environ.get(str(bucket_env), "").strip() or None
    run_meta = _load_json_dict(run_meta_json_path, label="run_meta") if run_meta_json_path is not None else {}
    vm_manifest = _load_json_dict(vm_sha_manifest_path, label="vm_sha_manifest")
    request_obj = _load_json_dict(request_json_path, label="request_json")
    exec_meta, eff_runtime = _exec_meta_from_meta_or_args(
        run_meta=run_meta,
        lock_sha256=lock_sha256,
        code_tar_sha256=code_tar_sha256,
        shim_sha256=shim_sha256,
        elapsed_s=elapsed_s,
        cu_delta=cu_delta,
        cu_before=cu_before,
        cu_after=cu_after,
        expected_runtime=expected_runtime,
    )

    if mode == "oof":
        eff_prod_sha = expected_producer_sha or (str(run_meta.get("expected_producer_sha") or "").strip() or None)
        eff_rows = (
            expected_rows_per_family
            if expected_rows_per_family is not None
            else (int(run_meta["expected_rows_per_family"]) if run_meta.get("expected_rows_per_family") is not None else None)
        )
        verified = verify_oof_outbox(
            outbox_dir=Path(outbox_dir),
            oof_request=request_obj,
            expected_request_sha256=expected_request_sha256,
            vm_sha256_manifest=vm_manifest,
            code_tar_commit_sha=code_tar_commit_sha,
            execution_meta=exec_meta,
            expected_producer_source_sha=eff_prod_sha,
            expected_producer_runtime=eff_runtime,
            expected_fold_count=expected_fold_count,
            expected_rows_per_family=eff_rows,
            staged_inputs_dir=Path(staged_inputs_dir) if staged_inputs_dir is not None else None,
            repo_root=repo_root,
        )
        req_kind = "oof"
    else:
        verified = verify_full_fit_outbox(
            outbox_dir=Path(outbox_dir),
            full_fit_request=request_obj,
            expected_request_sha256=expected_request_sha256,
            vm_sha256_manifest=vm_manifest,
            execution_meta=exec_meta,
            code_tar_commit_sha=code_tar_commit_sha,
            expected_producer_runtime=eff_runtime,
            staged_inputs_dir=Path(staged_inputs_dir) if staged_inputs_dir is not None else None,
            repo_root=repo_root,
        )
        req_kind = "full_fit"

    run_mode, plan = build_publish_plan(verified, shadow_prefix=clean_shadow)
    planned_targets = [item.target_path for item in plan]
    execution_receipt_target = plan[-2].target_path
    final_commit_target = plan[-1].target_path

    resolved_run_key = (
        str(run_key).strip()
        if run_key is not None and str(run_key).strip()
        else (
            str(run_meta.get("run_key") or "").strip()
            or derive_run_key(verified.cohort_id, req_kind, expected_request_sha256)
        )
    )

    # CR r1 F2: For OOF (`shadow_b`) publishes, verify the run currently being published is actually
    # included in the verified `shadow_b` ledger runs BEFORE opening any GCS bucket or writing!
    # (`mode == "full_fit"` is exempt because full-fit belongs to `gc2_gc4`, not `shadow_b`.)
    if mode == "oof" and shadow_b_cu_check is not None:
        assert_run_key_in_shadow_b_cu_check(
            shadow_b_cu_check,
            required_run_key=resolved_run_key,
        )

    if not upload:
        # CR r4 F2: Dry-run default performs ZERO bucket opens and ZERO writes.
        res = publish_verified_outbox(
            verified,
            bucket=None,
            upload=False,
            shadow_prefix=clean_shadow,
            bucket_name_for_redaction=bucket_name,
        )
        payload = sanitize_report_payload(
            {
                "status": "ok",
                "dry_run": True,
                "interrupted": False,
                "live_sha": getattr(verified, "producer_source_sha", None) or code_tar_commit_sha,
                "cohort_id": verified.cohort_id,
                "run_key": resolved_run_key,
                **({"shadow_b_cu_check": shadow_b_cu_check} if shadow_b_cu_check is not None else {}),
                "execution_receipt": verified.execution_receipt,
                "publish": res.to_dict(),
            },
            bucket_name=bucket_name,
        )
        out_path = Path(output_log_path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        return 0, payload

    if injected_bucket is not None:
        raw_bucket = injected_bucket
    else:
        if not bucket_name:
            raise VerificationError(
                "gcs_bucket_env_missing",
                f"Environment variable {bucket_env!r} must be set for live upload",
            )
        raw_bucket = open_gcs_bucket(bucket_name)

    proxy_bucket = _RecordingInterruptibleUploadBucket(raw_bucket, interrupt_after=interrupt_after)

    publish_dict: dict[str, Any] | None = None
    status = "rejected"
    interrupted = False
    interrupt_error: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    exit_code = 1

    try:
        res = publish_verified_outbox(
            verified,
            bucket=proxy_bucket,
            upload=True,
            shadow_prefix=clean_shadow,
            bucket_name_for_redaction=bucket_name,
        )
        publish_dict = res.to_dict()
        status = "ok"
        exit_code = 0
    except PublishTransportError as exc:
        status = "interrupted"
        interrupted = True
        error_code = str(getattr(exc, "code", None) or type(exc).__name__)
        interrupt_error = redact_bucket_references(str(exc), bucket_name=bucket_name)
        exit_code = 2
    except Exception as exc:  # noqa: BLE001 - CR r4 F3: non-transport failures MUST record status=rejected
        status = "rejected"
        interrupted = False
        error_code = str(getattr(exc, "code", None) or type(exc).__name__)
        error_message = redact_bucket_references(str(exc), bucket_name=bucket_name)
        exit_code = 1
        raise
    finally:
        if publish_dict is None:
            uploaded = list(proxy_bucket.uploaded_targets)
            publish_dict = {
                "run_mode": run_mode,
                "dry_run": False,
                "shadow_prefix": clean_shadow,
                "planned_count": len(planned_targets),
                "uploaded_count": len(uploaded),
                "skipped_identical_count": 0,
                "planned_targets": planned_targets,
                "uploaded_targets": uploaded,
                "skipped_identical_targets": [],
                "execution_receipt_target": execution_receipt_target,
                "final_commit_target": final_commit_target,
            }
        payload = sanitize_report_payload(
            {
                "status": status,
                "dry_run": False,
                "interrupted": interrupted,
                **({"error_code": error_code} if error_code else {}),
                **({"interrupt_error": interrupt_error} if interrupt_error else {}),
                **({"error": error_message} if error_message else {}),
                "live_sha": getattr(verified, "producer_source_sha", None) or code_tar_commit_sha,
                "cohort_id": verified.cohort_id,
                "run_key": resolved_run_key,
                **({"shadow_b_cu_check": shadow_b_cu_check} if shadow_b_cu_check is not None else {}),
                "execution_receipt": verified.execution_receipt,
                "publish": publish_dict,
            },
            bucket_name=bucket_name,
        )
        out_path = Path(output_log_path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")

    return exit_code, payload


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gb6_upload_wrapper",
        description="Thin G-B6 write-once upload wrapper that emits redacted upload_run1/2.json even on interruption",
    )
    parser.add_argument("--mode", choices=("oof", "full_fit"), default="oof", help="Publish mode")
    parser.add_argument("--outbox", required=True, type=Path, help="Local outbox directory")
    parser.add_argument("--vm-sha-manifest", required=True, type=Path, help="VM sha256 manifest JSON path")
    parser.add_argument("--request-json", required=True, type=Path, help="Authorized request JSON path")
    parser.add_argument("--expected-request-sha256", required=True, help="Authorized 64-hex request_sha256")
    parser.add_argument("--code-tar-commit-sha", required=True, help="40-hex git commit SHA of code tar")
    parser.add_argument("--output-log", required=True, type=Path, help="Output upload_run1.json / upload_run2.json path")
    parser.add_argument("--run-meta-json", type=Path, default=None, help="Optional run_meta.json path")
    parser.add_argument("--staged-inputs", type=Path, default=None, help="Optional read-only staged inputs dir")
    parser.add_argument(
        "--upload",
        action="store_true",
        default=False,
        help="Perform live GCS writes (default: dry-run, 0 writes). Requires --shadow-prefix under shadow/r33-.",
    )
    parser.add_argument(
        "--shadow-prefix",
        default=None,
        help=f"Rehearsal GCS shadow prefix (REQUIRED with --upload; MUST start with {REHEARSAL_SHADOW_PREFIX_ROOT!r})",
    )
    parser.add_argument("--expected-producer-sha", default=None, help="Expected 40-hex producer_source_sha")
    parser.add_argument("--expected-rows-per-family", type=int, default=None, help="Expected rows per family (OOF)")
    parser.add_argument("--expected-fold-count", type=int, default=None, help="Expected fold count (OOF)")
    parser.add_argument("--expected-runtime", default=None, help="Expected producer_runtime")
    parser.add_argument("--lock-sha256", default=None, help="Pinned lock sha256")
    parser.add_argument("--code-tar-sha256", default=None, help="Code tar sha256")
    parser.add_argument("--shim-sha256", default=None, help="Shim tree sha256")
    parser.add_argument("--elapsed-s", type=float, default=None, help="Elapsed seconds")
    parser.add_argument("--cu-delta", type=float, default=None, help="Colab CU delta")
    parser.add_argument("--cu-before", type=float, default=None, help="Colab CU before")
    parser.add_argument("--cu-after", type=float, default=None, help="Colab CU after")
    parser.add_argument("--run-key", default=None, help="Optional run_key (derived deterministically if omitted)")
    parser.add_argument(
        "--runs-root",
        action="append",
        type=Path,
        default=None,
        help="Shadow-B runs_root directory (or direct run dir) for pre-publish 150 CU check (REQUIRED with --upload; repeatable)",
    )
    parser.add_argument(
        "--sibling-runs-root",
        action="append",
        type=Path,
        default=None,
        help="Additional sibling runs_root directory included in same-month Shadow-B <= 150 CU sum (repeatable)",
    )
    parser.add_argument(
        "--cu-month",
        default=None,
        help="Optional YYYY-MM calendar month (Asia/Taipei UTC+8) for Shadow-B CU sum check (defaults to current month)",
    )
    parser.add_argument(
        "--interrupt-after",
        type=int,
        default=None,
        help="Optional controlled interruption after N uploaded objects (Run 1 rehearsal)",
    )
    parser.add_argument(
        "--bucket-env",
        default="STOCKVISION_GCS_BUCKET",
        help="Environment variable holding target GCS bucket name (never printed or logged)",
    )
    return parser


def main(argv: Sequence[str] | None = None, *, injected_bucket: Any | None = None) -> int:
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    try:
        rc, payload = run_recorded_upload(
            mode=args.mode,
            outbox_dir=args.outbox,
            vm_sha_manifest_path=args.vm_sha_manifest,
            request_json_path=args.request_json,
            expected_request_sha256=args.expected_request_sha256,
            code_tar_commit_sha=args.code_tar_commit_sha,
            output_log_path=args.output_log,
            run_meta_json_path=args.run_meta_json,
            staged_inputs_dir=args.staged_inputs,
            shadow_prefix=args.shadow_prefix,
            expected_producer_sha=args.expected_producer_sha,
            expected_rows_per_family=args.expected_rows_per_family,
            expected_fold_count=args.expected_fold_count,
            expected_runtime=args.expected_runtime,
            lock_sha256=args.lock_sha256,
            code_tar_sha256=args.code_tar_sha256,
            shim_sha256=args.shim_sha256,
            elapsed_s=args.elapsed_s,
            cu_delta=args.cu_delta,
            cu_before=args.cu_before,
            cu_after=args.cu_after,
            run_key=args.run_key,
            runs_roots=args.runs_root,
            sibling_runs_roots=args.sibling_runs_root,
            cu_month=args.cu_month,
            upload=bool(args.upload),
            interrupt_after=args.interrupt_after,
            bucket_env=args.bucket_env,
            injected_bucket=injected_bucket,
        )
        sys.stdout.write(json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n")
        return rc
    except Exception as exc:  # noqa: BLE001
        bucket_name = os.environ.get(str(args.bucket_env), "").strip() or None
        safe_err = redact_bucket_references(str(exc), bucket_name=bucket_name)
        sys.stderr.write(json.dumps({"status": "rejected", "error": f"{type(exc).__name__}:{safe_err}"}) + "\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
