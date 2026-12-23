"""Gate G-B1 checker: live-roster OOF artifact count (N x 7), coverage, attestation, formal lineage.

Implements SPEC §5.2 G-B1 + V2 (board#888) and CR r1 fix F4:
- `--live-sha` is MANDATORY (fail-closed) and enforces a strict 3-way SHA match:
    1. `--live-sha` (explicitly passed rehearsal target SHA)
    2. Current git checkout `HEAD` (`git rev-parse HEAD`)
    3. Artifact `producer_source_sha` (anchored across prep, windows, npz metadata, and code tar commit)
- Dynamically imports live roster from `ml-controller/services/alpha_model_roster.py`
  (`len(R33_CANDIDATE_MODELS)` minus any configured exclusions) — NEVER hardcodes 15/21/23/30.
- Reuses `verify_oof_outbox` from `scripts/r33_colab/verify_publish/oof_verifier.py` directly.
- Emits rehearsal provenance (`live_sha`, `cohort_id`, `run_key`, `generated_at`) for `report.py`.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys
from typing import Any, Sequence

from scripts.r33_colab.verify_publish.common import (
    ExecutionMetadata,
    VerificationError,
    is_hex40,
    normalize_rel_path,
)
from scripts.r33_colab.verify_publish.compare import load_array_payload
from scripts.r33_colab.verify_publish.oof_verifier import verify_oof_outbox

from .common import (
    EVIDENCE_VERIFIED,
    GateRow,
    assert_finite_array_payload,
    build_gate_report,
    load_json_strict,
    load_live_roster,
    parse_candidate_list,
    resolve_git_head_sha,
    write_gate_report,
)

DEFAULT_EXPECTED_FOLDS = 7


def _load_execution_metadata(run_meta: dict[str, Any]) -> tuple[ExecutionMetadata, str | None]:
    required = ("lock_sha256", "code_tar_sha256", "shim_sha256", "elapsed_s")
    missing = [k for k in required if run_meta.get(k) is None or (isinstance(run_meta.get(k), str) and not str(run_meta.get(k)).strip())]
    if missing:
        raise ValueError(f"missing_run_meta_fields:{','.join(missing)}")
    runtime = str(run_meta.get("producer_runtime") or "").strip() or None
    meta = ExecutionMetadata(
        lock_sha256=str(run_meta["lock_sha256"]),
        code_tar_sha256=str(run_meta["code_tar_sha256"]),
        shim_sha256=str(run_meta["shim_sha256"]),
        elapsed_s=float(run_meta["elapsed_s"]),
        cu_delta=float(run_meta["cu_delta"]) if run_meta.get("cu_delta") is not None else None,
        cu_before=float(run_meta["cu_before"]) if run_meta.get("cu_before") is not None else None,
        cu_after=float(run_meta["cu_after"]) if run_meta.get("cu_after") is not None else None,
        producer_runtime=runtime,
    )
    return meta, runtime


def check_gb1(
    input_dir: Path,
    *,
    live_sha: str,
    candidates: Sequence[str] | None = None,
    expected_folds: int = DEFAULT_EXPECTED_FOLDS,
    disabled_families: Sequence[str] | None = None,
    explicit_challenger_slots: Sequence[str] | None = None,
    challengers_disabled: bool = False,
    run_key: str | None = None,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Run Gate G-B1 verification on a rehearsal input directory.

    Enforces F4 3-way SHA match: `live_sha == git HEAD == artifact producer_source_sha`.
    """
    base = Path(input_dir)
    norm_live_sha = str(live_sha or "").strip().lower()
    if not is_hex40(norm_live_sha):
        row = GateRow(
            gate="G-B1",
            passed=False,
            reason=f"invalid_or_missing_live_sha:{live_sha!r}",
            metrics={"formal_lineage_verified": False},
        )
        return build_gate_report(script="check_gb1", input_dir=base, gates=[row], run_key=run_key)

    if expected_folds <= 0:
        row = GateRow(
            gate="G-B1",
            passed=False,
            reason=f"invalid_expected_folds:{expected_folds}",
            metrics={"expected_folds": expected_folds},
        )
        return build_gate_report(
            script="check_gb1",
            input_dir=base,
            gates=[row],
            live_sha=norm_live_sha,
            run_key=run_key,
        )

    resolved_cohort_id: str | None = None
    resolved_run_key: str | None = run_key

    try:
        if not base.is_dir():
            raise ValueError(f"missing_input_dir:{base}")

        # F4: Verify `--live-sha` matches current git checkout HEAD before reading roster or artifacts.
        checkout_head_sha = resolve_git_head_sha(repo_root)
        if norm_live_sha != checkout_head_sha:
            raise ValueError(
                f"live_sha_mismatch_checkout_head:live_sha={norm_live_sha}:checkout_head={checkout_head_sha}"
            )

        roster = load_live_roster(
            repo_root,
            disabled_families=disabled_families,
            explicit_challenger_slots=explicit_challenger_slots,
            challengers_disabled=challengers_disabled,
        )
        known_candidates = set(roster["all_candidates"])

        if candidates is not None:
            expected_candidates = tuple(dict.fromkeys(str(c).strip() for c in candidates if str(c).strip()))
            if not expected_candidates:
                raise ValueError("candidate_list_empty")
            roster_source = "explicit_candidates"
            unknown = sorted(set(expected_candidates) - known_candidates)
        else:
            expected_candidates = tuple(roster["active_candidates"])
            roster_source = "live_import"
            unknown = []

        outbox_dir = base / "outbox"
        if not outbox_dir.is_dir():
            raise ValueError("missing_directory:outbox")

        staged_dir = base / "staged"
        staged_arg = staged_dir if staged_dir.is_dir() else None

        oof_request = load_json_strict(base / "oof_request.json", label="oof_request")
        vm_manifest = load_json_strict(base / "vm_sha256_manifest.json", label="vm_sha256_manifest")
        run_meta = load_json_strict(base / "run_meta.json", label="run_meta")

        resolved_cohort_id = str(oof_request.get("cohort_id") or "").strip() or None
        resolved_run_key = (
            run_key
            or str(run_meta.get("run_key") or oof_request.get("run_key") or "").strip()
            or None
        )

        # CR r4 F4: expected_request_sha256 MUST come from run_meta.json (NEVER fall back to oof_request.json!).
        expected_request_sha256 = str(run_meta.get("expected_request_sha256") or "").strip()
        code_tar_commit_sha = str(run_meta.get("code_tar_commit_sha") or "").strip().lower()
        if not expected_request_sha256:
            raise ValueError("missing_run_meta_field:expected_request_sha256")
        if not code_tar_commit_sha:
            raise ValueError("missing_run_meta_field:code_tar_commit_sha")
        if code_tar_commit_sha != norm_live_sha:
            raise ValueError(
                f"code_tar_commit_sha_mismatch_live_sha:code_tar={code_tar_commit_sha}:live_sha={norm_live_sha}"
            )

        meta_expected_sha = str(run_meta.get("expected_producer_sha") or "").strip().lower()
        if meta_expected_sha and meta_expected_sha != norm_live_sha:
            raise ValueError(
                f"run_meta_expected_producer_sha_mismatch_live_sha:run_meta={meta_expected_sha}:live_sha={norm_live_sha}"
            )

        exec_meta, expected_runtime = _load_execution_metadata(run_meta)
        expected_rows_per_family = (
            int(run_meta["expected_rows_per_family"])
            if run_meta.get("expected_rows_per_family") is not None
            else None
        )

        # Anchor verify_oof_outbox strictly to `norm_live_sha` (NEVER fail-open if run_meta omits expected_producer_sha).
        verified = verify_oof_outbox(
            outbox_dir=outbox_dir,
            oof_request=oof_request,
            expected_request_sha256=expected_request_sha256,
            vm_sha256_manifest=vm_manifest,
            code_tar_commit_sha=code_tar_commit_sha,
            execution_meta=exec_meta,
            expected_producer_source_sha=norm_live_sha,
            expected_producer_runtime=expected_runtime,
            expected_fold_count=expected_folds,
            expected_rows_per_family=expected_rows_per_family,
            staged_inputs_dir=staged_arg,
            repo_root=repo_root,
        )
        resolved_cohort_id = verified.cohort_id

        if verified.producer_source_sha.lower() != norm_live_sha:
            raise ValueError(
                f"artifact_producer_sha_mismatch_live_sha:artifact={verified.producer_source_sha}:live_sha={norm_live_sha}"
            )

        # Inspect manifest artifacts directly to verify exact candidate x fold artifact count.
        manifest_doc = load_json_strict(outbox_dir / verified.manifest_rel_path, label="manifest")
        windows = manifest_doc.get("windows") or []
        slots_map = roster["challenger_slots"]
        retired_slots = set(roster["retired_challenger_slots"])

        observed_pairs: set[tuple[int, str]] = set()
        artifact_entries: list[tuple[int, str, str]] = []
        for window in windows:
            wid = int(window["window_id"])
            for model_name, metric in (window.get("model_metrics") or {}).items():
                art = (metric or {}).get("oof_artifact")
                if art:
                    rel = normalize_rel_path(str(art))
                    if (outbox_dir / rel).is_file():
                        observed_pairs.add((wid, str(model_name)))
                        artifact_entries.append((wid, str(model_name), rel))
            for slot, metric in (window.get("challenger_metrics") or {}).items():
                if slot in retired_slots:
                    continue
                ch_name = str((metric or {}).get("model") or slots_map.get(slot) or "").strip()
                art = (metric or {}).get("oof_artifact")
                if ch_name and art:
                    rel = normalize_rel_path(str(art))
                    if (outbox_dir / rel).is_file():
                        observed_pairs.add((wid, ch_name))
                        artifact_entries.append((wid, ch_name, rel))

        # CR r4 F4: Verify every OOF .npz artifact's raw_scores / rank_scores / targets are finite (no NaN/Inf).
        non_finite_artifacts: list[str] = []
        finite_verified_count = 0
        for wid, model_name, rel in artifact_entries:
            try:
                payload = load_array_payload(outbox_dir / rel, legacy=False)
                assert_finite_array_payload(payload, label=f"w{wid}:{model_name}")
                finite_verified_count += 1
            except ValueError as exc:
                non_finite_artifacts.append(str(exc))

        expected_pairs = {
            (int(w["window_id"]), cand)
            for w in windows
            for cand in expected_candidates
        }
        missing_pairs = sorted(expected_pairs - observed_pairs)
        extra_pairs = sorted(observed_pairs - expected_pairs)

        expected_artifact_count = len(expected_candidates) * expected_folds
        actual_artifact_count = len(observed_pairs)

        failures: list[str] = []
        if roster_source == "explicit_candidates" and unknown:
            observed_models = set(verified.family_models) | set(verified.challenger_models)
            unrecognized = sorted(set(unknown) - observed_models)
            if unrecognized:
                failures.append(f"unrecognized_candidates:{','.join(unrecognized)}")
        if len(windows) != expected_folds:
            failures.append(f"fold_count_mismatch:actual={len(windows)}:expected={expected_folds}")
        if actual_artifact_count != expected_artifact_count:
            failures.append(
                f"artifact_count_mismatch:actual={actual_artifact_count}:expected={expected_artifact_count}"
            )
        if missing_pairs:
            failures.append(f"missing_candidate_fold_artifacts:{len(missing_pairs)}")
        if extra_pairs and roster_source == "live_import":
            failures.append(f"unexpected_extra_artifacts:{len(extra_pairs)}")
        if non_finite_artifacts:
            failures.append(f"non_finite_oof_arrays:{','.join(non_finite_artifacts[:5])}")

        passed = not failures
        reason = "all_gb1_checks_passed" if passed else ";".join(failures)
        metrics = {
            "live_sha": norm_live_sha,
            "checkout_head_sha": checkout_head_sha,
            "artifact_producer_sha": verified.producer_source_sha,
            "roster_source": roster_source,
            "expected_candidate_count": len(expected_candidates),
            "expected_folds": expected_folds,
            "expected_artifact_count": expected_artifact_count,
            "actual_artifact_count": actual_artifact_count,
            "finite_verified_artifact_count": finite_verified_count,
            "non_finite_artifact_count": len(non_finite_artifacts),
            "family_count": len(verified.family_models),
            "challenger_count": len(verified.challenger_models),
            "rows_per_family_min": min(verified.rows_per_family.values()) if verified.rows_per_family else 0,
            "rows_per_family_max": max(verified.rows_per_family.values()) if verified.rows_per_family else 0,
            "row_coverage_pct": 100.0,
            "attestations_complete": True,
            "challengers_cancelled": 0,
            "formal_lineage_verified": True,
            "cu_delta": exec_meta.resolved_cu_delta(),
            "elapsed_s": exec_meta.elapsed_s,
        }
        details = {
            "cohort_id": verified.cohort_id,
            "manifest_checksum": verified.manifest_checksum,
            "producer": verified.producer,
            "producer_runtime": verified.producer_runtime,
            "expected_candidates": list(expected_candidates),
            "observed_families": list(verified.family_models),
            "observed_challengers": list(verified.challenger_models),
            "missing_pairs": [[w, m] for w, m in missing_pairs],
            "extra_pairs": [[w, m] for w, m in extra_pairs],
            "non_finite_artifacts": non_finite_artifacts[:10],
            "wall_clock_by_config": run_meta.get("wall_clock_by_config") or {},
        }
        row = GateRow(
            gate="G-B1",
            passed=passed,
            reason=reason,
            metrics=metrics,
            details=details,
            evidence_level=EVIDENCE_VERIFIED,
        )
        return build_gate_report(
            script="check_gb1",
            input_dir=base,
            gates=[row],
            live_sha=norm_live_sha,
            cohort_id=resolved_cohort_id,
            run_key=resolved_run_key,
        )

    except VerificationError as exc:
        row = GateRow(
            gate="G-B1",
            passed=False,
            reason=f"verifier_rejected:{exc.code}",
            metrics={"formal_lineage_verified": False},
            details={"error": str(exc), "verifier_details": exc.details},
            evidence_level=EVIDENCE_VERIFIED,
        )
        return build_gate_report(
            script="check_gb1",
            input_dir=base,
            gates=[row],
            live_sha=norm_live_sha,
            cohort_id=resolved_cohort_id,
            run_key=resolved_run_key,
        )
    except Exception as exc:  # noqa: BLE001 - fail-closed gate report
        row = GateRow(
            gate="G-B1",
            passed=False,
            reason=f"gb1_check_failed:{type(exc).__name__}:{exc}",
            metrics={"formal_lineage_verified": False},
            details={"error": str(exc)},
            evidence_level=EVIDENCE_VERIFIED,
        )
        return build_gate_report(
            script="check_gb1",
            input_dir=base,
            gates=[row],
            live_sha=norm_live_sha,
            cohort_id=resolved_cohort_id,
            run_key=resolved_run_key,
        )


def build_parser() -> argparse.ArgumentParser:
    epilog = (
        "Required files inside --input-dir (assembled by M1-c from runner outputs):\n"
        "  outbox/                  : runner downloaded outbox (walk_forward/oof_cohorts/<cohort>/...)\n"
        "  oof_request.json         : authorized request JSON (from GCS request path)\n"
        "  vm_sha256_manifest.json  : emitted directly by runner/shim\n"
        "  run_meta.json            : assembled from runner run.json + session_state.json + execution_receipt.json;\n"
        "    REQUIRED fields:\n"
        "      expected_request_sha256 : authorized 64-hex request digest (from run.json.request_sha256; NO fallback)\n"
        "      code_tar_commit_sha     : 40-hex git HEAD commit SHA (from run.json.producer_source_sha)\n"
        "      lock_sha256             : from run.json.lock_sha256\n"
        "      code_tar_sha256         : from run.json.code_tar_sha256\n"
        "      shim_sha256             : from run.json.shim_sha256\n"
        "      elapsed_s               : run elapsed seconds (from runner execution telemetry)\n"
        "    OPTIONAL fields: run_key (from run.json), cu_delta / cu_before / cu_after, producer_runtime,\n"
        "                     expected_rows_per_family, wall_clock_by_config.\n"
        "Note: report.py requires expected_folds=7 and roster_source='live_import' (omit --candidates for formal pass)."
    )
    parser = argparse.ArgumentParser(
        prog="check_gb1",
        description="G-B1 rehearsal checker: live-roster N x 7 OOF artifacts, coverage, attestation, formal lineage",
        epilog=epilog,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--input-dir", required=True, type=Path, help="Rehearsal input directory")
    parser.add_argument("--live-sha", required=True, help="REQUIRED 40-hex live SHA (must match git HEAD and artifact producer SHA)")
    parser.add_argument("--output", type=Path, default=None, help="Output JSON path (stdout if omitted)")
    parser.add_argument("--candidates", default=None, help="Optional comma-separated candidate list override")
    parser.add_argument("--candidates-file", type=Path, default=None, help="Optional file containing candidate list")
    parser.add_argument("--expected-folds", type=int, default=DEFAULT_EXPECTED_FOLDS, help="Expected fold count (default 7)")
    parser.add_argument("--disabled-families", default=None, help="Comma-separated R33_FAMILY_DISABLED list")
    parser.add_argument("--challenger-slots", default=None, help="Comma-separated explicit R33_OOF_CHALLENGER_MODELS list")
    parser.add_argument("--challengers-disabled", action="store_true", default=False, help="R33_OOF_CHALLENGERS_DISABLED=1")
    parser.add_argument("--run-key", default=None, help="Optional rehearsal run_key provenance tag")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    try:
        candidates = parse_candidate_list(
            candidates_csv=args.candidates,
            candidates_file=args.candidates_file,
        )
    except ValueError as exc:
        report = build_gate_report(
            script="check_gb1",
            input_dir=args.input_dir,
            gates=[GateRow(gate="G-B1", passed=False, reason=str(exc))],
            live_sha=args.live_sha,
            run_key=args.run_key,
        )
        text = write_gate_report(report, args.output)
        if args.output is None:
            sys.stdout.write(text)
        return 1

    disabled_fams = [x.strip() for x in args.disabled_families.split(",") if x.strip()] if args.disabled_families else None
    challenger_slots = [x.strip() for x in args.challenger_slots.split(",") if x.strip()] if args.challenger_slots else None

    report = check_gb1(
        args.input_dir,
        live_sha=args.live_sha,
        candidates=candidates,
        expected_folds=args.expected_folds,
        disabled_families=disabled_fams,
        explicit_challenger_slots=challenger_slots,
        challengers_disabled=bool(args.challengers_disabled),
        run_key=args.run_key,
    )
    text = write_gate_report(report, args.output)
    if args.output is None:
        sys.stdout.write(text)
    return 0 if report["overall_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
