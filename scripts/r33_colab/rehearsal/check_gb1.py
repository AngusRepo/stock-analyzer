"""Gate G-B1 checker: live-roster OOF artifact count (N x 7), coverage, attestation, formal lineage.

Implements SPEC §5.2 G-B1 + V2 (board#888):
- Dynamically imports live roster from `ml-controller/services/alpha_model_roster.py`
  (`len(R33_CANDIDATE_MODELS)` minus any configured exclusions) — NEVER hardcodes 15/21/23/30.
- Supports `--candidates` / `--candidates-file` so 12/27's 7 new candidates run with the exact same CLI.
- Reuses `verify_oof_outbox` from `scripts/r33_colab/verify_publish/oof_verifier.py` directly
  (runs `load_verified_oof_manifest(require_formal_lineage=True)`, `load_oof_prediction_rows`,
  `r33_roster_selection.family_attestations`, `candidate_oof`, 4-way SHA, 100% row coverage,
  and 0 cancelled challengers).
- Fail-closed on missing files, unreadable JSON/npz, unknown candidates, or count mismatch.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys
from typing import Any, Sequence

from scripts.r33_colab.verify_publish.common import (
    ExecutionMetadata,
    VerificationError,
    normalize_rel_path,
)
from scripts.r33_colab.verify_publish.oof_verifier import verify_oof_outbox

from .common import (
    EVIDENCE_VERIFIED,
    GateRow,
    build_gate_report,
    load_json_strict,
    load_live_roster,
    parse_candidate_list,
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
    candidates: Sequence[str] | None = None,
    expected_folds: int = DEFAULT_EXPECTED_FOLDS,
    disabled_families: Sequence[str] | None = None,
    explicit_challenger_slots: Sequence[str] | None = None,
    challengers_disabled: bool = False,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Run Gate G-B1 verification on a rehearsal input directory.

    Expected layout under `input_dir`:
    - `outbox/` (local OOF outbox with manifest.json and fold .npz files)
    - `staged/` (optional read-only staged inputs containing `<prep_prefix>/prep/manifest.json`)
    - `oof_request.json`
    - `vm_sha256_manifest.json`
    - `run_meta.json` (contains `expected_request_sha256`, `code_tar_commit_sha`,
      `lock_sha256`, `code_tar_sha256`, `shim_sha256`, `elapsed_s`, `cu_delta`/`cu_before`/`cu_after`,
      optional `expected_producer_sha`, `expected_rows_per_family`, `producer_runtime`, `wall_clock_by_config`)
    """
    base = Path(input_dir)
    if expected_folds <= 0:
        row = GateRow(
            gate="G-B1",
            passed=False,
            reason=f"invalid_expected_folds:{expected_folds}",
            metrics={"expected_folds": expected_folds},
        )
        return build_gate_report(script="check_gb1", input_dir=base, gates=[row])

    try:
        if not base.is_dir():
            raise ValueError(f"missing_input_dir:{base}")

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

        expected_request_sha256 = str(run_meta.get("expected_request_sha256") or oof_request.get("request_sha256") or "").strip()
        code_tar_commit_sha = str(run_meta.get("code_tar_commit_sha") or "").strip()
        if not expected_request_sha256:
            raise ValueError("missing_run_meta_field:expected_request_sha256")
        if not code_tar_commit_sha:
            raise ValueError("missing_run_meta_field:code_tar_commit_sha")

        exec_meta, expected_runtime = _load_execution_metadata(run_meta)
        expected_producer_sha = str(run_meta.get("expected_producer_sha") or "").strip() or None
        expected_rows_per_family = (
            int(run_meta["expected_rows_per_family"])
            if run_meta.get("expected_rows_per_family") is not None
            else None
        )

        # Call REAL C5 OOF verifier (formal lineage, row coverage, attestations, 0 cancelled challengers).
        verified = verify_oof_outbox(
            outbox_dir=outbox_dir,
            oof_request=oof_request,
            expected_request_sha256=expected_request_sha256,
            vm_sha256_manifest=vm_manifest,
            code_tar_commit_sha=code_tar_commit_sha,
            execution_meta=exec_meta,
            expected_producer_source_sha=expected_producer_sha,
            expected_producer_runtime=expected_runtime,
            expected_fold_count=expected_folds,
            expected_rows_per_family=expected_rows_per_family,
            staged_inputs_dir=staged_arg,
            repo_root=repo_root,
        )

        # Inspect manifest artifacts directly to verify exact candidate x fold artifact count.
        manifest_doc = load_json_strict(outbox_dir / verified.manifest_rel_path, label="manifest")
        windows = manifest_doc.get("windows") or []
        slots_map = roster["challenger_slots"]
        retired_slots = set(roster["retired_challenger_slots"])

        observed_pairs: set[tuple[int, str]] = set()
        artifact_paths: list[str] = []
        for window in windows:
            wid = int(window["window_id"])
            for model_name, metric in (window.get("model_metrics") or {}).items():
                art = (metric or {}).get("oof_artifact")
                if art:
                    rel = normalize_rel_path(str(art))
                    if (outbox_dir / rel).is_file():
                        observed_pairs.add((wid, str(model_name)))
                        artifact_paths.append(rel)
            for slot, metric in (window.get("challenger_metrics") or {}).items():
                if slot in retired_slots:
                    continue
                ch_name = str((metric or {}).get("model") or slots_map.get(slot) or "").strip()
                art = (metric or {}).get("oof_artifact")
                if ch_name and art:
                    rel = normalize_rel_path(str(art))
                    if (outbox_dir / rel).is_file():
                        observed_pairs.add((wid, ch_name))
                        artifact_paths.append(rel)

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
            # Explicit candidates unknown to live roster still fail-closed unless they exist in verified manifest.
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

        passed = not failures
        reason = "all_gb1_checks_passed" if passed else ";".join(failures)
        metrics = {
            "live_sha": verified.producer_source_sha,
            "roster_source": roster_source,
            "expected_candidate_count": len(expected_candidates),
            "expected_folds": expected_folds,
            "expected_artifact_count": expected_artifact_count,
            "actual_artifact_count": actual_artifact_count,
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
        return build_gate_report(script="check_gb1", input_dir=base, gates=[row])

    except VerificationError as exc:
        row = GateRow(
            gate="G-B1",
            passed=False,
            reason=f"verifier_rejected:{exc.code}",
            metrics={"formal_lineage_verified": False},
            details={"error": str(exc), "verifier_details": exc.details},
            evidence_level=EVIDENCE_VERIFIED,
        )
        return build_gate_report(script="check_gb1", input_dir=base, gates=[row])
    except Exception as exc:  # noqa: BLE001 - fail-closed gate report
        row = GateRow(
            gate="G-B1",
            passed=False,
            reason=f"gb1_check_failed:{type(exc).__name__}:{exc}",
            metrics={"formal_lineage_verified": False},
            details={"error": str(exc)},
            evidence_level=EVIDENCE_VERIFIED,
        )
        return build_gate_report(script="check_gb1", input_dir=base, gates=[row])


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="check_gb1",
        description="G-B1 rehearsal checker: live-roster N x 7 OOF artifacts, coverage, attestation, formal lineage",
    )
    parser.add_argument("--input-dir", required=True, type=Path, help="Rehearsal input directory")
    parser.add_argument("--output", type=Path, default=None, help="Output JSON path (stdout if omitted)")
    parser.add_argument("--candidates", default=None, help="Optional comma-separated candidate list override")
    parser.add_argument("--candidates-file", type=Path, default=None, help="Optional file containing candidate list")
    parser.add_argument("--expected-folds", type=int, default=DEFAULT_EXPECTED_FOLDS, help="Expected fold count (default 7)")
    parser.add_argument("--disabled-families", default=None, help="Comma-separated R33_FAMILY_DISABLED list")
    parser.add_argument("--challenger-slots", default=None, help="Comma-separated explicit R33_OOF_CHALLENGER_MODELS list")
    parser.add_argument("--challengers-disabled", action="store_true", default=False, help="R33_OOF_CHALLENGERS_DISABLED=1")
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
        )
        text = write_gate_report(report, args.output)
        if args.output is None:
            sys.stdout.write(text)
        return 1

    disabled_fams = [x.strip() for x in args.disabled_families.split(",") if x.strip()] if args.disabled_families else None
    challenger_slots = [x.strip() for x in args.challenger_slots.split(",") if x.strip()] if args.challenger_slots else None

    report = check_gb1(
        args.input_dir,
        candidates=candidates,
        expected_folds=args.expected_folds,
        disabled_families=disabled_fams,
        explicit_challenger_slots=challenger_slots,
        challengers_disabled=bool(args.challengers_disabled),
    )
    text = write_gate_report(report, args.output)
    if args.output is None:
        sys.stdout.write(text)
    return 0 if report["overall_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
