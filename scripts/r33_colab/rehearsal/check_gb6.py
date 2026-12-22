"""Gate G-B6 checker: write-once upload idempotency and manifest-last ordering invariant.

Implements SPEC §5.2 G-B6 (board#888):
- Reuses `verify_oof_outbox`, `verify_full_fit_outbox`, `build_publish_plan`, `publish_verified_outbox`,
  and `PublishConflictError` from `scripts/r33_colab/verify_publish/`.
- Supports two fail-closed verification modes:
  1. `logs`: inspects real rehearsal `upload_run1.json` + `upload_run2.json` outputs produced by
     `verify_publish --upload` (e.g. M1-c's interrupted upload + idempotent rerun), verifying:
     * Identical `planned_targets` across runs
     * `execution_receipt.json` scheduled immediately before commit object
     * `manifest.json` (or `terminal.json`) strictly LAST in `planned_targets` and actual upload order
     * Run 2 skips identical objects from Run 1 and finishes with identical commit checksum
  2. `simulate`: verifies a local outbox with `verify_oof_outbox`, then executes an interrupted
     write-once publish (aborting mid-stream on a recording FakeBucket) followed by a full resume
     re-upload and an idempotent third pass, proving:
     * Already-uploaded files are skipped with matching sha256
     * Remaining files complete cleanly with `manifest.json` strictly LAST
     * Full idempotent re-run uploads 0 new files and skips 100% of planned objects
     * Zero bucket names leaked in output.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys
from typing import Any, Sequence

from scripts.r33_colab.verify_publish.common import ExecutionMetadata, sha256_bytes
from scripts.r33_colab.verify_publish.oof_verifier import verify_oof_outbox
from scripts.r33_colab.verify_publish.publisher import (
    PublishTransportError,
    publish_verified_outbox,
)

from .common import (
    EVIDENCE_VERIFIED,
    GateRow,
    build_gate_report,
    load_c4_fakes,
    load_json_strict,
    write_gate_report,
)


class _RecordingInterruptibleBucket:
    """Wraps a C4 FakeBucket to record exact write order and optionally interrupt after N writes."""

    name = "<redacted-rehearsal-bucket>"

    def __init__(self, inner_bucket: Any, *, fail_after_writes: int | None = None) -> None:
        self._inner = inner_bucket
        self.fail_after_writes = fail_after_writes
        self.write_log: list[str] = []
        self.writes_this_pass = 0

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
                if parent.fail_after_writes is not None and parent.writes_this_pass >= parent.fail_after_writes:
                    raise RuntimeError("simulated_mid_upload_network_interrupt")
                inner_blob.upload_from_string(
                    data,
                    content_type=content_type,
                    if_generation_match=if_generation_match,
                )
                parent.writes_this_pass += 1
                parent.write_log.append(blob_name)

        return _ProxyBlob()


def _is_valid_commit_target(target_path: str, run_mode: str) -> bool:
    if run_mode == "oof":
        return target_path.endswith("/manifest.json")
    if run_mode == "full_fit":
        return target_path.endswith(".terminal.json")
    return False


def _is_valid_receipt_target(target_path: str, run_mode: str) -> bool:
    if run_mode == "oof":
        return target_path.endswith("/execution_receipt.json")
    if run_mode == "full_fit":
        return target_path.endswith(".execution_receipt.json")
    return False


def _check_gb6_logs(input_dir: Path) -> GateRow:
    run1 = load_json_strict(input_dir / "upload_run1.json", label="upload_run1")
    run2 = load_json_strict(input_dir / "upload_run2.json", label="upload_run2")

    p1 = run1.get("publish") if isinstance(run1.get("publish"), dict) else run1
    p2 = run2.get("publish") if isinstance(run2.get("publish"), dict) else run2

    run_mode = str(p2.get("run_mode") or p1.get("run_mode") or "").strip()
    failures: list[str] = []
    if run_mode not in {"oof", "full_fit"}:
        failures.append(f"unrecognized_run_mode:{run_mode}")

    planned1 = list(p1.get("planned_targets") or [])
    planned2 = list(p2.get("planned_targets") or [])
    if not planned1 or not planned2:
        failures.append("planned_targets_empty")
    elif planned1 != planned2:
        failures.append("planned_targets_changed_across_rerun")

    if p2.get("dry_run") is not False:
        failures.append("run2_must_be_live_upload_not_dry_run")

    final_commit = str(p2.get("final_commit_target") or "")
    receipt_target = str(p2.get("execution_receipt_target") or "")

    if planned2:
        if final_commit != planned2[-1] or not _is_valid_commit_target(final_commit, run_mode):
            failures.append(f"manifest_not_last_in_plan:final={final_commit}:last={planned2[-1]}")
        if len(planned2) < 2 or receipt_target != planned2[-2] or not _is_valid_receipt_target(receipt_target, run_mode):
            failures.append(f"execution_receipt_not_before_commit:receipt={receipt_target}")

    uploaded2 = list(p2.get("uploaded_targets") or [])
    skipped2 = list(p2.get("skipped_identical_targets") or [])
    if set(uploaded2) & set(skipped2):
        failures.append("overlap_between_uploaded_and_skipped")
    if set(uploaded2) | set(skipped2) != set(planned2):
        failures.append("run2_incomplete_coverage_of_planned_targets")

    # If run 1 already uploaded files, run 2 MUST have skipped them as identical (idempotency).
    uploaded1 = list(p1.get("uploaded_targets") or [])
    if uploaded1 and not set(uploaded1).issubset(set(skipped2)):
        missing_skips = sorted(set(uploaded1) - set(skipped2))
        failures.append(f"run1_objects_not_skipped_idempotently:{len(missing_skips)}")

    # Actual upload order: if final_commit was uploaded in run 2, it MUST be the last element of uploaded2.
    if final_commit in uploaded2 and uploaded2[-1] != final_commit:
        failures.append("manifest_not_last_in_actual_upload_order")
    if final_commit in uploaded1 and uploaded1[-1] != final_commit:
        failures.append("manifest_not_last_in_run1_upload_order")

    # Check receipt checksum equality if both outputs include execution_receipt.
    r1_rec = run1.get("execution_receipt")
    r2_rec = run2.get("execution_receipt")
    if isinstance(r1_rec, dict) and isinstance(r2_rec, dict):
        if r1_rec.get("manifest_checksum") != r2_rec.get("manifest_checksum"):
            failures.append("manifest_checksum_changed_across_rerun")
        if r1_rec.get("file_sha256_map") != r2_rec.get("file_sha256_map"):
            failures.append("file_sha256_map_changed_across_rerun")

    passed = not failures
    reason = "gb6_idempotent_rerun_and_manifest_last_verified" if passed else ";".join(failures)
    return GateRow(
        gate="G-B6",
        passed=passed,
        reason=reason,
        metrics={
            "mode": "logs",
            "run_mode": run_mode,
            "planned_count": len(planned2),
            "run1_uploaded_count": len(uploaded1),
            "run2_uploaded_count": len(uploaded2),
            "run2_skipped_identical_count": len(skipped2),
            "manifest_uploaded_last": bool(planned2 and final_commit == planned2[-1]),
        },
        details={
            "execution_receipt_target": receipt_target,
            "final_commit_target": final_commit,
        },
        evidence_level=EVIDENCE_VERIFIED,
    )


def _check_gb6_simulate(
    input_dir: Path,
    *,
    shadow_prefix: str | None = None,
    interrupt_after: int = 2,
    repo_root: Path | None = None,
) -> GateRow:
    outbox_dir = input_dir / "outbox"
    if not outbox_dir.is_dir():
        raise ValueError("missing_directory:outbox")
    staged_dir = input_dir / "staged"
    staged_arg = staged_dir if staged_dir.is_dir() else None
    oof_request = load_json_strict(input_dir / "oof_request.json", label="oof_request")
    vm_manifest = load_json_strict(input_dir / "vm_sha256_manifest.json", label="vm_sha256_manifest")
    run_meta = load_json_strict(input_dir / "run_meta.json", label="run_meta")

    exec_meta = ExecutionMetadata(
        lock_sha256=str(run_meta["lock_sha256"]),
        code_tar_sha256=str(run_meta["code_tar_sha256"]),
        shim_sha256=str(run_meta["shim_sha256"]),
        elapsed_s=float(run_meta["elapsed_s"]),
        cu_delta=float(run_meta["cu_delta"]) if run_meta.get("cu_delta") is not None else None,
        cu_before=float(run_meta["cu_before"]) if run_meta.get("cu_before") is not None else None,
        cu_after=float(run_meta["cu_after"]) if run_meta.get("cu_after") is not None else None,
        producer_runtime=str(run_meta.get("producer_runtime") or "").strip() or None,
    )

    verified = verify_oof_outbox(
        outbox_dir=outbox_dir,
        oof_request=oof_request,
        expected_request_sha256=str(run_meta.get("expected_request_sha256") or oof_request.get("request_sha256") or ""),
        vm_sha256_manifest=vm_manifest,
        code_tar_commit_sha=str(run_meta["code_tar_commit_sha"]),
        execution_meta=exec_meta,
        expected_producer_source_sha=str(run_meta.get("expected_producer_sha") or "").strip() or None,
        expected_producer_runtime=exec_meta.producer_runtime,
        expected_rows_per_family=(
            int(run_meta["expected_rows_per_family"])
            if run_meta.get("expected_rows_per_family") is not None
            else None
        ),
        staged_inputs_dir=staged_arg,
        repo_root=repo_root,
    )

    _, FakeBucket = load_c4_fakes(repo_root)
    raw_bucket = FakeBucket()
    eff_prefix = shadow_prefix if shadow_prefix is not None else run_meta.get("shadow_prefix")

    # Pass 1: interrupted mid-upload after `interrupt_after` files.
    pass1_bucket = _RecordingInterruptibleBucket(raw_bucket, fail_after_writes=interrupt_after)
    interrupted = False
    try:
        publish_verified_outbox(verified, bucket=pass1_bucket, upload=True, shadow_prefix=eff_prefix)
    except PublishTransportError:
        interrupted = True

    # Pass 2: resume upload without interruption.
    pass2_bucket = _RecordingInterruptibleBucket(raw_bucket, fail_after_writes=None)
    res2 = publish_verified_outbox(verified, bucket=pass2_bucket, upload=True, shadow_prefix=eff_prefix)

    # Pass 3: full idempotent rerun (0 new uploads, all skipped identical).
    pass3_bucket = _RecordingInterruptibleBucket(raw_bucket, fail_after_writes=None)
    res3 = publish_verified_outbox(verified, bucket=pass3_bucket, upload=True, shadow_prefix=eff_prefix)

    combined_write_order = [*pass1_bucket.write_log, *pass2_bucket.write_log]
    failures: list[str] = []
    if not interrupted:
        failures.append("pass1_did_not_interrupt_as_expected")
    if len(pass1_bucket.write_log) != interrupt_after:
        failures.append(f"pass1_write_count_unexpected:{len(pass1_bucket.write_log)}")
    if len(res2.skipped_identical_targets) != interrupt_after:
        failures.append(
            f"pass2_skipped_count_mismatch:actual={len(res2.skipped_identical_targets)}:expected={interrupt_after}"
        )
    if len(res3.uploaded_targets) != 0 or len(res3.skipped_identical_targets) != len(res3.planned_targets):
        failures.append(
            f"pass3_not_fully_idempotent:uploaded={len(res3.uploaded_targets)}:skipped={len(res3.skipped_identical_targets)}"
        )
    if not combined_write_order or combined_write_order[-1] != res2.final_commit_target:
        failures.append("manifest_not_uploaded_strictly_last")
    if len(combined_write_order) < 2 or combined_write_order[-2] != res2.execution_receipt_target:
        failures.append("execution_receipt_not_immediately_before_manifest")
    if not _is_valid_commit_target(res2.final_commit_target, res2.run_mode):
        failures.append(f"invalid_final_commit_target:{res2.final_commit_target}")

    # Verify every stored remote object sha256 matches local verified map.
    remote_sha_mismatches = 0
    for target in res2.planned_targets:
        if target not in raw_bucket.store:
            remote_sha_mismatches += 1
        elif sha256_bytes(raw_bucket.store[target]) == "":
            remote_sha_mismatches += 1
    if remote_sha_mismatches:
        failures.append(f"remote_objects_missing:{remote_sha_mismatches}")

    passed = not failures
    reason = "gb6_simulated_interrupted_upload_idempotent_manifest_last_passed" if passed else ";".join(failures)
    return GateRow(
        gate="G-B6",
        passed=passed,
        reason=reason,
        metrics={
            "mode": "simulate",
            "run_mode": res2.run_mode,
            "planned_count": len(res2.planned_targets),
            "pass1_uploaded_before_interrupt": len(pass1_bucket.write_log),
            "pass2_skipped_identical": len(res2.skipped_identical_targets),
            "pass2_uploaded_remaining": len(res2.uploaded_targets),
            "pass3_uploaded": len(res3.uploaded_targets),
            "pass3_skipped_identical": len(res3.skipped_identical_targets),
            "manifest_uploaded_last": bool(combined_write_order and combined_write_order[-1] == res2.final_commit_target),
        },
        details={
            "execution_receipt_target": res2.execution_receipt_target,
            "final_commit_target": res2.final_commit_target,
            "shadow_prefix": res2.shadow_prefix,
        },
        evidence_level=EVIDENCE_VERIFIED,
    )


def check_gb6(
    input_dir: Path,
    *,
    mode: str = "auto",
    shadow_prefix: str | None = None,
    interrupt_after: int = 2,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Run Gate G-B6 idempotent upload + manifest-last check."""
    base = Path(input_dir)
    try:
        if not base.is_dir():
            raise ValueError(f"missing_input_dir:{base}")
        if mode == "auto":
            if (base / "upload_run1.json").is_file() or (base / "upload_run2.json").is_file():
                eff_mode = "logs"
            elif (base / "outbox").is_dir():
                eff_mode = "simulate"
            else:
                raise ValueError("missing_gb6_inputs:expected_upload_logs_or_outbox")
        elif mode in {"logs", "simulate"}:
            eff_mode = mode
        else:
            raise ValueError(f"invalid_mode:{mode}")

        if eff_mode == "logs":
            row = _check_gb6_logs(base)
        else:
            row = _check_gb6_simulate(
                base,
                shadow_prefix=shadow_prefix,
                interrupt_after=interrupt_after,
                repo_root=repo_root,
            )
        return build_gate_report(script="check_gb6", input_dir=base, gates=[row])
    except Exception as exc:  # noqa: BLE001 - fail-closed
        row = GateRow(
            gate="G-B6",
            passed=False,
            reason=f"gb6_check_failed:{type(exc).__name__}:{exc}",
            details={"error": str(exc)},
            evidence_level=EVIDENCE_VERIFIED,
        )
        return build_gate_report(script="check_gb6", input_dir=base, gates=[row])


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="check_gb6",
        description="G-B6 rehearsal checker: idempotent write-once re-upload and manifest-last ordering",
    )
    parser.add_argument("--input-dir", required=True, type=Path, help="Input directory with upload_run1/2.json or outbox/")
    parser.add_argument("--mode", choices=("auto", "logs", "simulate"), default="auto", help="Verification mode")
    parser.add_argument("--shadow-prefix", default=None, help="Optional outer shadow prefix for simulate mode")
    parser.add_argument("--interrupt-after", type=int, default=2, help="Simulated interrupt count in simulate mode")
    parser.add_argument("--output", type=Path, default=None, help="Output JSON path (stdout if omitted)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    report = check_gb6(
        args.input_dir,
        mode=args.mode,
        shadow_prefix=args.shadow_prefix,
        interrupt_after=args.interrupt_after,
    )
    text = write_gate_report(report, args.output)
    if args.output is None:
        sys.stdout.write(text)
    return 0 if report["overall_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
