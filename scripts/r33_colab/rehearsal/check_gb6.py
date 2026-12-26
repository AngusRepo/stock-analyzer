"""Gate G-B6 checker: write-once upload idempotency, Shadow-B 150 CU guard, and manifest-last ordering.

Implements SPEC §5.2 G-B6 (board#888), CR r1 fixes F6 & S4, and Card #917 CR r1 F1:
- `auto` mode REQUIRES real upload logs (`upload_run1.json` + `upload_run2.json`) and NEVER silently
  falls back to in-memory FakeBucket simulation (fail-closed if upload logs are missing).
- `logs` mode verifies a real mid-upload interruption (Run 1 via `gb6_upload_wrapper --interrupt-after N`)
  followed by an idempotent completion rerun (Run 2 via `gb6_upload_wrapper` without `--interrupt-after`):
    * BOTH Run 1 and Run 2 MUST be live uploads (`dry_run is False`)
    * BOTH Run 1 and Run 2 MUST include `shadow_b_cu_check` with `within_cap is True` and
      finite `0 <= total_cu <= 150.0` (fail-closed if either pass bypassed the 150 CU guard)
    * Run 1 MUST have uploaded >= 1 file AND MUST NOT have uploaded the commit object (`manifest.json`
      or `.terminal.json`) and MUST be partial (`len(uploaded1) < len(planned1)`)
    * Run 2 MUST skip all Run 1 uploaded objects as identical, upload the remaining objects, and
      upload the commit object strictly LAST (`uploaded2[-1] == final_commit`)
    * `execution_receipt.json` MUST be scheduled immediately before the commit object (`planned[-2]`)
    * BOTH Run 1 and Run 2 MUST include valid, identical `execution_receipt` objects (with commit
      checksum and non-empty `file_sha256_map`)
- `simulate` mode exercises local FakeBucket interruption/resume mechanics (verifying every remote
  object's sha256 against local `build_publish_plan` sha256 per S4), but NEVER passes Gate G-B6
  (`passed=False`, `evidence_level=inferred`, `metrics["accepted_for_gb6"]=False`).
"""
from __future__ import annotations

import argparse
import math
from pathlib import Path
import sys
from typing import Any, Mapping, Sequence

from scripts.r33_colab.poller.auth_store import derive_run_key
from scripts.r33_colab.verify_publish.common import ExecutionMetadata, sha256_bytes
from scripts.r33_colab.verify_publish.oof_verifier import verify_oof_outbox
from scripts.r33_colab.verify_publish.publisher import (
    PublishTransportError,
    build_publish_plan,
    publish_verified_outbox,
)

from .common import (
    EVIDENCE_INFERRED,
    EVIDENCE_VERIFIED,
    REHEARSAL_SHADOW_PREFIX_ROOT,
    GateRow,
    build_gate_report,
    is_rehearsal_shadow_target,
    load_c4_fakes,
    load_json_strict,
    write_gate_report,
)
from .shadow_b_cu_guard import SHADOW_B_MONTHLY_CU_CAP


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


def _extract_receipt_checksum(rec: Mapping[str, Any], run_mode: str) -> str:
    if run_mode == "full_fit":
        val = rec.get("terminal_payload_checksum") or rec.get("terminal_checksum") or rec.get("manifest_checksum")
    else:
        val = rec.get("manifest_checksum")
    return str(val or "").strip().lower()


def _derive_receipt_run_key(rec: Mapping[str, Any] | None, run_mode: str) -> str | None:
    """Derive canonical `run_key` from a real C5 `execution_receipt` when `--run-key` is omitted (CR r2 F3)."""
    if not isinstance(rec, Mapping):
        return None
    cid = str(rec.get("cohort_id") or "").strip()
    req_sha = str(rec.get("request_sha256") or "").strip().lower()
    if not cid or len(req_sha) != 64 or run_mode not in {"oof", "full_fit"}:
        return None
    try:
        return derive_run_key(cid, "oof" if run_mode == "oof" else "full_fit", req_sha)
    except Exception:  # noqa: BLE001
        return None


def _check_gb6_logs(input_dir: Path) -> tuple[GateRow, dict[str, Any]]:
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

    # CR r4 F3: Run 1 MUST have status == "interrupted" (interrupted is True) and Run 2 MUST have status == "ok".
    r1_status = str(run1.get("status") or "").strip().lower()
    r2_status = str(run2.get("status") or "").strip().lower()
    if r1_status != "interrupted" or run1.get("interrupted") is not True:
        failures.append(
            f"run1_status_not_interrupted:status={r1_status or '<missing>'}:interrupted={run1.get('interrupted')!r}"
        )
    if r2_status != "ok" or run2.get("interrupted") is True:
        failures.append(
            f"run2_status_not_ok:status={r2_status or '<missing>'}:interrupted={run2.get('interrupted')!r}"
        )

    # F6 & CR r4 F2: BOTH Run 1 and Run 2 MUST be real live uploads (dry_run is False).
    if p1.get("dry_run") is not False or run1.get("dry_run") is True:
        failures.append("run1_must_be_live_upload_not_dry_run")
    if p2.get("dry_run") is not False or run2.get("dry_run") is True:
        failures.append("run2_must_be_live_upload_not_dry_run")

    # Card #917 CR r1 F1: BOTH Run 1 and Run 2 MUST include verified `shadow_b_cu_check`
    # (`within_cap is True` and finite `0 <= total_cu <= 150.0`), preventing pass-2 bypass!
    cu_totals: dict[str, float | None] = {"run1": None, "run2": None}
    for side_label, doc in (("run1", run1), ("run2", run2)):
        cu_check = doc.get("shadow_b_cu_check")
        if not isinstance(cu_check, Mapping):
            failures.append(f"{side_label}_missing_shadow_b_cu_check")
            continue
        if cu_check.get("within_cap") is not True:
            failures.append(f"{side_label}_shadow_b_cu_not_within_cap")
        raw_total = cu_check.get("total_cu")
        if raw_total is None or isinstance(raw_total, bool):
            failures.append(f"{side_label}_shadow_b_cu_total_missing")
            continue
        try:
            total_val = float(raw_total)
        except (TypeError, ValueError):
            failures.append(f"{side_label}_shadow_b_cu_total_invalid:{raw_total!r}")
            continue
        if not math.isfinite(total_val) or total_val < 0.0:
            failures.append(f"{side_label}_shadow_b_cu_total_invalid:{total_val!r}")
            continue
        cu_totals[side_label] = round(total_val, 6)
        if round(total_val, 6) > SHADOW_B_MONTHLY_CU_CAP:
            failures.append(
                f"{side_label}_shadow_b_cu_exceeds_cap:total={round(total_val, 6)}:cap={SHADOW_B_MONTHLY_CU_CAP}"
            )

    # CR r4 F2: EVERY planned target in Run 1 & Run 2 MUST stay strictly under the rehearsal shadow prefix (`shadow/r33-`).
    bad_shadow_targets = [
        t for t in (*planned1, *planned2)
        if not is_rehearsal_shadow_target(str(t))
    ]
    if bad_shadow_targets:
        failures.append(
            f"target_outside_rehearsal_shadow_prefix:expected_prefix={REHEARSAL_SHADOW_PREFIX_ROOT}:sample={bad_shadow_targets[0]}"
        )

    final_commit = str(p2.get("final_commit_target") or "")
    receipt_target = str(p2.get("execution_receipt_target") or "")

    if planned2:
        if final_commit != planned2[-1] or not _is_valid_commit_target(final_commit, run_mode):
            failures.append(f"manifest_not_last_in_plan:final={final_commit}:last={planned2[-1]}")
        if len(planned2) < 2 or receipt_target != planned2[-2] or not _is_valid_receipt_target(receipt_target, run_mode):
            failures.append(f"execution_receipt_not_before_commit:receipt={receipt_target}")

    uploaded1 = list(p1.get("uploaded_targets") or [])
    uploaded2 = list(p2.get("uploaded_targets") or [])
    skipped2 = list(p2.get("skipped_identical_targets") or [])

    # F6: Prove a real mid-upload interruption actually happened in Run 1!
    if len(uploaded1) < 1:
        failures.append("run1_uploaded_nothing_no_interruption_proven")
    if final_commit and final_commit in uploaded1:
        failures.append("run1_already_uploaded_commit_no_interruption")
    if planned1 and len(uploaded1) >= len(planned1):
        failures.append("run1_completed_all_targets_no_interruption")

    if set(uploaded2) & set(skipped2):
        failures.append("overlap_between_uploaded_and_skipped")
    if set(uploaded2) | set(skipped2) != set(planned2):
        failures.append("run2_incomplete_coverage_of_planned_targets")

    # Run 2 MUST skip everything Run 1 uploaded (idempotency).
    if uploaded1 and not set(uploaded1).issubset(set(skipped2)):
        missing_skips = sorted(set(uploaded1) - set(skipped2))
        failures.append(f"run1_objects_not_skipped_idempotently:{len(missing_skips)}")

    # Actual upload order: Run 2 MUST upload final_commit and it MUST be strictly LAST.
    if final_commit not in uploaded2:
        failures.append("run2_did_not_upload_final_commit")
    elif uploaded2[-1] != final_commit:
        failures.append("manifest_not_last_in_actual_upload_order")
    if receipt_target in uploaded2 and final_commit in uploaded2:
        if uploaded2.index(receipt_target) > uploaded2.index(final_commit):
            failures.append("execution_receipt_uploaded_after_commit")

    # F6: BOTH Run 1 and Run 2 MUST carry valid, matching execution_receipt objects.
    r1_rec = run1.get("execution_receipt")
    r2_rec = run2.get("execution_receipt")
    if not isinstance(r1_rec, dict) or not r1_rec:
        failures.append("run1_missing_execution_receipt")
    if not isinstance(r2_rec, dict) or not r2_rec:
        failures.append("run2_missing_execution_receipt")
    if isinstance(r1_rec, dict) and isinstance(r2_rec, dict) and r1_rec and r2_rec:
        c1 = _extract_receipt_checksum(r1_rec, run_mode)
        c2 = _extract_receipt_checksum(r2_rec, run_mode)
        if not c1 or not c2:
            failures.append("execution_receipt_missing_commit_checksum")
        elif c1 != c2:
            failures.append("manifest_checksum_changed_across_rerun")
        map1 = r1_rec.get("file_sha256_map")
        map2 = r2_rec.get("file_sha256_map")
        if not isinstance(map1, dict) or not map1 or not isinstance(map2, dict) or not map2:
            failures.append("execution_receipt_missing_file_sha256_map")
        elif map1 != map2:
            failures.append("file_sha256_map_changed_across_rerun")

    prov = {
        "live_sha": (r2_rec.get("producer_source_sha") if isinstance(r2_rec, dict) else None)
        or run2.get("live_sha")
        or run1.get("live_sha"),
        "cohort_id": (r2_rec.get("cohort_id") if isinstance(r2_rec, dict) else None)
        or run2.get("cohort_id")
        or run1.get("cohort_id"),
        "run_key": (r2_rec.get("run_key") if isinstance(r2_rec, dict) else None)
        or run2.get("run_key")
        or run1.get("run_key")
        or _derive_receipt_run_key(r2_rec if isinstance(r2_rec, dict) else None, run_mode)
        or _derive_receipt_run_key(r1_rec if isinstance(r1_rec, dict) else None, run_mode),
    }

    passed = not failures
    reason = "gb6_idempotent_rerun_and_manifest_last_verified" if passed else ";".join(failures)
    row = GateRow(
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
            "run1_shadow_b_total_cu": cu_totals["run1"],
            "run2_shadow_b_total_cu": cu_totals["run2"],
            "shadow_b_cu_cap": SHADOW_B_MONTHLY_CU_CAP,
            "manifest_uploaded_last": bool(uploaded2 and final_commit == uploaded2[-1]),
            "accepted_for_gb6": passed,
        },
        details={
            "execution_receipt_target": receipt_target,
            "final_commit_target": final_commit,
        },
        evidence_level=EVIDENCE_VERIFIED,
    )
    return row, prov


def _check_gb6_simulate(
    input_dir: Path,
    *,
    shadow_prefix: str | None = None,
    interrupt_after: int = 2,
    repo_root: Path | None = None,
) -> tuple[GateRow, dict[str, Any]]:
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

    expected_req_sha = str(run_meta.get("expected_request_sha256") or "").strip()
    if not expected_req_sha:
        raise ValueError("missing_run_meta_field:expected_request_sha256")
    verified = verify_oof_outbox(
        outbox_dir=outbox_dir,
        oof_request=oof_request,
        expected_request_sha256=expected_req_sha,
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

    # S4: Derive exact expected sha256 per target from canonical publish plan!
    _, plan_items = build_publish_plan(verified, shadow_prefix=eff_prefix)
    expected_sha_by_target = {item.target_path: item.sha256 for item in plan_items}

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
    sim_failures: list[str] = []
    if not interrupted:
        sim_failures.append("pass1_did_not_interrupt_as_expected")
    if len(pass1_bucket.write_log) != interrupt_after:
        sim_failures.append(f"pass1_write_count_unexpected:{len(pass1_bucket.write_log)}")
    if len(res2.skipped_identical_targets) != interrupt_after:
        sim_failures.append(
            f"pass2_skipped_count_mismatch:actual={len(res2.skipped_identical_targets)}:expected={interrupt_after}"
        )
    if len(res3.uploaded_targets) != 0 or len(res3.skipped_identical_targets) != len(res3.planned_targets):
        sim_failures.append(
            f"pass3_not_fully_idempotent:uploaded={len(res3.uploaded_targets)}:skipped={len(res3.skipped_identical_targets)}"
        )
    if not combined_write_order or combined_write_order[-1] != res2.final_commit_target:
        sim_failures.append("manifest_not_uploaded_strictly_last")
    if len(combined_write_order) < 2 or combined_write_order[-2] != res2.execution_receipt_target:
        sim_failures.append("execution_receipt_not_immediately_before_manifest")
    if not _is_valid_commit_target(res2.final_commit_target, res2.run_mode):
        sim_failures.append(f"invalid_final_commit_target:{res2.final_commit_target}")

    # S4: Verify every stored remote object's sha256 matches local verified sha256!
    remote_sha_mismatches: list[str] = []
    for target in res2.planned_targets:
        expected_sha = expected_sha_by_target.get(target)
        if target not in raw_bucket.store:
            remote_sha_mismatches.append(f"missing:{target}")
        elif not expected_sha or sha256_bytes(raw_bucket.store[target]) != expected_sha:
            remote_sha_mismatches.append(f"sha_mismatch:{target}")
    if remote_sha_mismatches:
        sim_failures.append(f"remote_sha_mismatches:{len(remote_sha_mismatches)}")

    simulation_passed = not sim_failures
    # F6: simulate mode NEVER counts as G-B6 PASS (must supply real upload logs for G-B6).
    reason = (
        "gb6_simulate_only_not_accepted_as_live_rehearsal_pass"
        if simulation_passed
        else ";".join(sim_failures)
    )
    prov = {
        "live_sha": verified.producer_source_sha,
        "cohort_id": verified.cohort_id,
        "run_key": run_meta.get("run_key"),
    }
    row = GateRow(
        gate="G-B6",
        passed=False,
        reason=reason,
        metrics={
            "mode": "simulate",
            "run_mode": res2.run_mode,
            "simulation_passed": simulation_passed,
            "accepted_for_gb6": False,
            "planned_count": len(res2.planned_targets),
            "pass1_uploaded_before_interrupt": len(pass1_bucket.write_log),
            "pass2_skipped_identical": len(res2.skipped_identical_targets),
            "pass2_uploaded_remaining": len(res2.uploaded_targets),
            "pass3_uploaded": len(res3.uploaded_targets),
            "pass3_skipped_identical": len(res3.skipped_identical_targets),
            "remote_sha_mismatch_count": len(remote_sha_mismatches),
            "manifest_uploaded_last": bool(combined_write_order and combined_write_order[-1] == res2.final_commit_target),
        },
        details={
            "execution_receipt_target": res2.execution_receipt_target,
            "final_commit_target": res2.final_commit_target,
            "shadow_prefix": res2.shadow_prefix,
            "remote_sha_mismatches": remote_sha_mismatches[:5],
        },
        evidence_level=EVIDENCE_INFERRED,
    )
    return row, prov


def check_gb6(
    input_dir: Path,
    *,
    mode: str = "auto",
    shadow_prefix: str | None = None,
    interrupt_after: int = 2,
    live_sha: str | None = None,
    cohort_id: str | None = None,
    run_key: str | None = None,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Run Gate G-B6 idempotent upload + manifest-last check."""
    base = Path(input_dir)
    inferred_notes: list[str] = []
    try:
        if not base.is_dir():
            raise ValueError(f"missing_input_dir:{base}")
        if mode == "auto":
            # F6: auto mode REQUIRES real upload logs — NEVER silently falls back to simulate!
            if not (base / "upload_run1.json").is_file() or not (base / "upload_run2.json").is_file():
                raise ValueError("missing_gb6_upload_logs:expected_upload_run1_and_upload_run2")
            eff_mode = "logs"
        elif mode in {"logs", "simulate"}:
            eff_mode = mode
        else:
            raise ValueError(f"invalid_mode:{mode}")

        if eff_mode == "logs":
            row, prov = _check_gb6_logs(base)
        else:
            row, prov = _check_gb6_simulate(
                base,
                shadow_prefix=shadow_prefix,
                interrupt_after=interrupt_after,
                repo_root=repo_root,
            )
            inferred_notes.append(
                "G-B6 simulate 模式僅在記憶體假 bucket 驗證上傳邏輯，依 fail-closed 規定不得作為 G-B6 通過證據。"
            )
        return build_gate_report(
            script="check_gb6",
            input_dir=base,
            gates=[row],
            inferred_notes=inferred_notes,
            live_sha=live_sha or prov.get("live_sha"),
            cohort_id=cohort_id or prov.get("cohort_id"),
            run_key=run_key or prov.get("run_key"),
        )
    except Exception as exc:  # noqa: BLE001 - fail-closed
        row = GateRow(
            gate="G-B6",
            passed=False,
            reason=f"gb6_check_failed:{type(exc).__name__}:{exc}",
            details={"error": str(exc)},
            evidence_level=EVIDENCE_VERIFIED,
        )
        return build_gate_report(
            script="check_gb6",
            input_dir=base,
            gates=[row],
            live_sha=live_sha,
            cohort_id=cohort_id,
            run_key=run_key,
        )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="check_gb6",
        description="G-B6 rehearsal checker: idempotent write-once re-upload and manifest-last ordering",
    )
    parser.add_argument("--input-dir", required=True, type=Path, help="Input directory with upload_run1.json & upload_run2.json")
    parser.add_argument("--mode", choices=("auto", "logs", "simulate"), default="auto", help="Verification mode (auto requires logs; simulate never passes G-B6)")
    parser.add_argument("--shadow-prefix", default=None, help="Optional outer shadow prefix for simulate mode")
    parser.add_argument("--interrupt-after", type=int, default=2, help="Simulated interrupt count in simulate mode")
    parser.add_argument("--live-sha", default=None, help="Optional live SHA provenance tag")
    parser.add_argument("--cohort-id", default=None, help="Optional cohort_id provenance tag")
    parser.add_argument("--run-key", default=None, help="Optional run_key provenance tag")
    parser.add_argument("--output", type=Path, default=None, help="Output JSON path (stdout if omitted)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    report = check_gb6(
        args.input_dir,
        mode=args.mode,
        shadow_prefix=args.shadow_prefix,
        interrupt_after=args.interrupt_after,
        live_sha=args.live_sha,
        cohort_id=args.cohort_id,
        run_key=args.run_key,
    )
    text = write_gate_report(report, args.output)
    if args.output is None:
        sys.stdout.write(text)
    return 0 if report["overall_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
