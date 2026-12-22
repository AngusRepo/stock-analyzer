"""Gates G-B3 & G-C4 checker: interrupted-resume vs uninterrupted parity & no-recompute proof.

Implements SPEC §5.2 G-B3 & §5.3 G-C4 (board#888):
- G-B3 (OOF): compares an interrupted-and-resumed run against an uninterrupted reference run:
  * Completed windows prior to `colab stop` are NOT recomputed after resume.
  * Pre-resume staging uses real `select_oof_resume_artifacts` from `runner.py` when
    `pre_resume_outbox/` is provided (proving complete windows staged & partial windows skipped).
  * Session 1 and Session 2 use distinct D5 authorization grants (`go` then `resume`).
  * E-grade families produce byte-identical E-grade arrays via `verify_publish/compare.py`.
- G-C4 (full-fit): compares an interrupted-and-rerun full-fit against an uninterrupted reference:
  * Confirms `select_full_fit_resume_artifacts().full_rerun is True` and resume audit records full rerun.
  * Distinct D5 authorization grants across stop and rerun.
  * E-grade artifacts produce byte-identical E-grade forward outputs via `verify_publish/compare.py`.
- Supports `--candidates` / `--candidates-file` so 12/27's 7 new candidates run with the exact same CLI.
- Fail-closed on missing files, unreadable arrays, or unknown/missing candidates.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys
from typing import Any, Mapping, Sequence

from scripts.r33_colab.runner.runner import (
    select_full_fit_resume_artifacts,
    select_oof_resume_artifacts,
)
from scripts.r33_colab.verify_publish.common import normalize_rel_path
from scripts.r33_colab.verify_publish.compare import (
    GRADE_DRIFT,
    GRADE_EXACT,
    GRADE_NUMERIC,
    compare_files,
)

from .common import (
    EVIDENCE_VERIFIED,
    GateRow,
    build_gate_report,
    load_json_strict,
    load_live_roster,
    parse_candidate_list,
    write_gate_report,
)


def _discover_manifest_in_outbox(outbox_dir: Path) -> tuple[Path, dict[str, Any]]:
    candidates = sorted(outbox_dir.glob("walk_forward/oof_cohorts/*/manifest.json"))
    if not candidates:
        raise ValueError(f"missing_manifest_in_outbox:{outbox_dir.name}")
    if len(candidates) > 1:
        raise ValueError(f"ambiguous_manifests_in_outbox:{outbox_dir.name}")
    return candidates[0], load_json_strict(candidates[0], label=f"{outbox_dir.name}/manifest.json")


def _extract_oof_artifact_map(
    outbox_dir: Path,
    manifest: Mapping[str, Any],
    *,
    slots_map: Mapping[str, str],
    retired_slots: set[str],
) -> dict[tuple[int, str], Path]:
    mapping: dict[tuple[int, str], Path] = {}
    for window in manifest.get("windows") or ():
        wid = int(window["window_id"])
        for model_name, metric in (window.get("model_metrics") or {}).items():
            art = (metric or {}).get("oof_artifact")
            if art:
                mapping[(wid, str(model_name))] = outbox_dir / normalize_rel_path(str(art))
        for slot, metric in (window.get("challenger_metrics") or {}).items():
            if slot in retired_slots:
                continue
            name = str((metric or {}).get("model") or slots_map.get(slot) or "").strip()
            art = (metric or {}).get("oof_artifact")
            if name and art:
                mapping[(wid, name)] = outbox_dir / normalize_rel_path(str(art))
    return mapping


def _check_gb3_oof(
    oof_dir: Path,
    *,
    candidates: Sequence[str] | None = None,
    e_grade_models: Sequence[str] | None = None,
    repo_root: Path | None = None,
) -> GateRow:
    """Verify G-B3 OOF interrupted-resume parity and no-recompute invariant."""
    try:
        if not oof_dir.is_dir():
            raise ValueError(f"missing_directory:gb3_oof:{oof_dir}")

        ref_outbox = oof_dir / "uninterrupted" / "outbox"
        if not ref_outbox.is_dir():
            ref_outbox = oof_dir / "uninterrupted"
        cand_outbox = oof_dir / "resumed" / "outbox"
        if not cand_outbox.is_dir():
            cand_outbox = oof_dir / "resumed"

        if not ref_outbox.is_dir():
            raise ValueError("missing_directory:uninterrupted")
        if not cand_outbox.is_dir():
            raise ValueError("missing_directory:resumed")

        audit_path = oof_dir / "resumed" / "resume_audit.json"
        if not audit_path.is_file():
            audit_path = oof_dir / "resume_audit.json"
        audit = load_json_strict(audit_path, label="gb3_resume_audit")

        roster = load_live_roster(repo_root)
        slots_map = roster["challenger_slots"]
        retired_slots = set(roster["retired_challenger_slots"])

        _, ref_manifest = _discover_manifest_in_outbox(ref_outbox)
        _, cand_manifest = _discover_manifest_in_outbox(cand_outbox)

        ref_map = _extract_oof_artifact_map(ref_outbox, ref_manifest, slots_map=slots_map, retired_slots=retired_slots)
        cand_map = _extract_oof_artifact_map(cand_outbox, cand_manifest, slots_map=slots_map, retired_slots=retired_slots)

        ref_windows = sorted({wid for wid, _ in ref_map})
        cand_windows = sorted({wid for wid, _ in cand_map})
        if not ref_windows or ref_windows != cand_windows:
            raise ValueError(f"window_set_mismatch:ref={ref_windows}:resumed={cand_windows}")

        # Determine target candidates (parameterizable for 12/27's 7 new candidates).
        if candidates is not None:
            target_models = tuple(dict.fromkeys(str(c).strip() for c in candidates if str(c).strip()))
            if not target_models:
                raise ValueError("candidate_list_empty")
        else:
            target_models = tuple(sorted({m for _, m in ref_map}))
            if not target_models:
                raise ValueError("no_models_in_reference_manifest")

        # Models required to achieve exact E grade (default: all target models unless audit/arg narrows).
        raw_e_models = e_grade_models if e_grade_models is not None else audit.get("e_grade_families")
        if raw_e_models is not None:
            required_e_set = {str(m).strip() for m in raw_e_models if str(m).strip()}
        else:
            required_e_set = set(target_models)

        failures: list[str] = []

        # 1. Completed windows prior to stop MUST NOT be recomputed after resume.
        completed_before = [int(w) for w in (audit.get("completed_windows_before_stop") or [])]
        recomputed_after = [int(w) for w in (audit.get("recomputed_windows_after_resume") or [])]
        interrupted_window = audit.get("interrupted_window_id")
        if not completed_before:
            failures.append("completed_windows_before_stop_empty")
        if interrupted_window is None:
            failures.append("interrupted_window_id_missing")
        recomputed_completed = sorted(set(completed_before) & set(recomputed_after))
        if recomputed_completed:
            failures.append(f"completed_windows_recomputed:{recomputed_completed}")

        # 2. D5 distinct grants across stop & resume.
        g1 = str(audit.get("session_1_grant_id") or "").strip()
        g2 = str(audit.get("session_2_grant_id") or "").strip()
        if not g1 or not g2:
            failures.append("resume_grant_ids_missing")
        elif g1 == g2:
            failures.append("d5_violation_same_grant_reused_for_resume")
        action1 = str(audit.get("session_1_action") or "go").strip().lower()
        action2 = str(audit.get("session_2_action") or "").strip().lower()
        if action1 != "go" or action2 != "resume":
            failures.append(f"invalid_resume_actions:s1={action1}:s2={action2}")

        # 3. Optional real C3 `select_oof_resume_artifacts` verification on pre_resume_outbox snapshot.
        pre_resume_plan_summary: dict[str, Any] | None = None
        pre_resume_dir = oof_dir / "pre_resume_outbox"
        if pre_resume_dir.is_dir():
            cohort_id = str(ref_manifest.get("cohort_id") or "").strip()
            prep_prefix = str(ref_manifest.get("prep_gcs_prefix") or "universal").strip()
            req_fams = tuple(str(m) for m in (ref_manifest.get("model_set") or ()))
            req_challs = tuple(sorted({
                m for _, m in ref_map if m not in set(req_fams)
            }))
            plan = select_oof_resume_artifacts(
                pre_resume_dir,
                cohort_id=cohort_id,
                prep_prefix=prep_prefix,
                required_families=req_fams,
                required_challengers=req_challs,
                window_ids=ref_windows,
                require_recovery_evidence=bool(audit.get("require_recovery_evidence", False)),
            )
            pre_resume_plan_summary = {
                "complete_windows": list(plan.complete_windows),
                "partial_windows_skipped": list(plan.partial_windows_skipped),
                "missing_windows": list(plan.missing_windows),
                "staged_count": len(plan.staged_rel_paths),
            }
            if sorted(plan.complete_windows) != sorted(completed_before):
                failures.append(
                    f"pre_resume_complete_windows_mismatch:runner={list(plan.complete_windows)}:audit={completed_before}"
                )
            if interrupted_window is not None and int(interrupted_window) in plan.complete_windows:
                failures.append(f"interrupted_window_incorrectly_staged:{interrupted_window}")

        # 4. Compare every (window, candidate) pair via verify_publish/compare.py.
        grades: dict[str, str] = {}
        grade_counts = {GRADE_EXACT: 0, GRADE_NUMERIC: 0, GRADE_DRIFT: 0}
        missing_files: list[str] = []
        non_e_violations: list[str] = []
        drift_pairs: list[str] = []

        for wid in ref_windows:
            for model in target_models:
                pair_key = f"w{wid}:{model}"
                ref_path = ref_map.get((wid, model))
                cand_path = cand_map.get((wid, model))
                if ref_path is None or not ref_path.is_file():
                    missing_files.append(f"ref:{pair_key}")
                    continue
                if cand_path is None or not cand_path.is_file():
                    missing_files.append(f"resumed:{pair_key}")
                    continue
                rep = compare_files(ref_path, cand_path)
                grades[pair_key] = rep.grade
                grade_counts[rep.grade] = grade_counts.get(rep.grade, 0) + 1
                if rep.grade == GRADE_DRIFT:
                    drift_pairs.append(f"{pair_key}({rep.reason})")
                elif model in required_e_set and rep.grade != GRADE_EXACT:
                    non_e_violations.append(f"{pair_key}(grade={rep.grade})")

        if missing_files:
            failures.append(f"missing_comparison_artifacts:{len(missing_files)}")
        if drift_pairs:
            failures.append(f"drift_detected:{','.join(drift_pairs[:5])}")
        if non_e_violations:
            failures.append(f"e_grade_parity_failed:{','.join(non_e_violations[:5])}")

        passed = not failures
        reason = "gb3_resume_no_recompute_and_e_parity_passed" if passed else ";".join(failures)
        return GateRow(
            gate="G-B3",
            passed=passed,
            reason=reason,
            metrics={
                "windows_compared": len(ref_windows),
                "candidates_compared": len(target_models),
                "pairs_compared": len(grades),
                "completed_windows_before_stop": completed_before,
                "recomputed_completed_windows_count": len(recomputed_completed),
                "grade_E_count": grade_counts[GRADE_EXACT],
                "grade_N_count": grade_counts[GRADE_NUMERIC],
                "grade_D_count": grade_counts[GRADE_DRIFT],
                "missing_artifact_count": len(missing_files),
            },
            details={
                "interrupted_window_id": interrupted_window,
                "recomputed_windows_after_resume": recomputed_after,
                "pre_resume_plan": pre_resume_plan_summary,
                "missing_files": missing_files,
                "non_e_violations": non_e_violations,
                "drift_pairs": drift_pairs,
                "grades": grades,
            },
            evidence_level=EVIDENCE_VERIFIED,
        )
    except Exception as exc:  # noqa: BLE001 - fail-closed
        return GateRow(
            gate="G-B3",
            passed=False,
            reason=f"gb3_check_failed:{type(exc).__name__}:{exc}",
            details={"error": str(exc)},
            evidence_level=EVIDENCE_VERIFIED,
        )


def _find_forward_file(base_dir: Path, model_name: str) -> Path | None:
    for ext in (".json", ".npz"):
        candidate = base_dir / f"{model_name}{ext}"
        if candidate.is_file():
            return candidate
        nested = base_dir / "forward" / f"{model_name}{ext}"
        if nested.is_file():
            return nested
    return None


def _check_gc4_full_fit(
    ff_dir: Path,
    *,
    candidates: Sequence[str] | None = None,
    e_grade_models: Sequence[str] | None = None,
) -> GateRow:
    """Verify G-C4 full-fit interrupted-rerun parity against uninterrupted reference."""
    try:
        if not ff_dir.is_dir():
            raise ValueError(f"missing_directory:gc4_full_fit:{ff_dir}")

        ref_dir = ff_dir / "uninterrupted"
        cand_dir = ff_dir / "resumed"
        if not ref_dir.is_dir():
            raise ValueError("missing_directory:uninterrupted")
        if not cand_dir.is_dir():
            raise ValueError("missing_directory:resumed")

        audit_path = cand_dir / "resume_audit.json"
        if not audit_path.is_file():
            audit_path = ff_dir / "resume_audit.json"
        audit = load_json_strict(audit_path, label="gc4_resume_audit")

        # Verify runner policy invariant: full-fit interruptions ALWAYS do full_rerun=True.
        runner_plan = select_full_fit_resume_artifacts()

        failures: list[str] = []
        if not runner_plan.full_rerun:
            failures.append("runner_full_fit_resume_plan_not_full_rerun")
        if audit.get("full_rerun") is not True:
            failures.append("audit_full_rerun_not_true")

        g1 = str(audit.get("session_1_grant_id") or "").strip()
        g2 = str(audit.get("session_2_grant_id") or "").strip()
        if not g1 or not g2:
            failures.append("resume_grant_ids_missing")
        elif g1 == g2:
            failures.append("d5_violation_same_grant_reused_for_full_fit_rerun")

        if candidates is not None:
            target_models = tuple(dict.fromkeys(str(c).strip() for c in candidates if str(c).strip()))
            if not target_models:
                raise ValueError("candidate_list_empty")
        elif isinstance(audit.get("models"), list) and audit["models"]:
            target_models = tuple(str(m).strip() for m in audit["models"] if str(m).strip())
        else:
            discovered = sorted({
                p.stem
                for p in list(ref_dir.glob("*.json")) + list(ref_dir.glob("*.npz"))
                + list((ref_dir / "forward").glob("*.json")) + list((ref_dir / "forward").glob("*.npz"))
                if p.stem not in {"resume_audit", "run_meta", "terminal"}
            })
            if not discovered:
                raise ValueError("no_full_fit_forward_files_found")
            target_models = tuple(discovered)

        raw_e_models = e_grade_models if e_grade_models is not None else audit.get("e_grade_models")
        required_e_set = (
            {str(m).strip() for m in raw_e_models if str(m).strip()}
            if raw_e_models is not None
            else set(target_models)
        )

        grades: dict[str, str] = {}
        grade_counts = {GRADE_EXACT: 0, GRADE_NUMERIC: 0, GRADE_DRIFT: 0}
        missing_files: list[str] = []
        non_e_violations: list[str] = []
        drift_models: list[str] = []

        for model in target_models:
            ref_file = _find_forward_file(ref_dir, model)
            cand_file = _find_forward_file(cand_dir, model)
            if ref_file is None:
                missing_files.append(f"ref:{model}")
                continue
            if cand_file is None:
                missing_files.append(f"resumed:{model}")
                continue
            rep = compare_files(ref_file, cand_file)
            grades[model] = rep.grade
            grade_counts[rep.grade] = grade_counts.get(rep.grade, 0) + 1
            if rep.grade == GRADE_DRIFT:
                drift_models.append(f"{model}({rep.reason})")
            elif model in required_e_set and rep.grade != GRADE_EXACT:
                non_e_violations.append(f"{model}(grade={rep.grade})")

        if missing_files:
            failures.append(f"missing_full_fit_forward_files:{len(missing_files)}")
        if drift_models:
            failures.append(f"drift_detected:{','.join(drift_models[:5])}")
        if non_e_violations:
            failures.append(f"e_grade_parity_failed:{','.join(non_e_violations[:5])}")

        passed = not failures
        reason = "gc4_full_fit_rerun_e_parity_passed" if passed else ";".join(failures)
        return GateRow(
            gate="G-C4",
            passed=passed,
            reason=reason,
            metrics={
                "models_compared": len(grades),
                "expected_model_count": len(target_models),
                "full_rerun": bool(audit.get("full_rerun")),
                "grade_E_count": grade_counts[GRADE_EXACT],
                "grade_N_count": grade_counts[GRADE_NUMERIC],
                "grade_D_count": grade_counts[GRADE_DRIFT],
                "missing_file_count": len(missing_files),
            },
            details={
                "missing_files": missing_files,
                "non_e_violations": non_e_violations,
                "drift_models": drift_models,
                "grades": grades,
            },
            evidence_level=EVIDENCE_VERIFIED,
        )
    except Exception as exc:  # noqa: BLE001 - fail-closed
        return GateRow(
            gate="G-C4",
            passed=False,
            reason=f"gc4_check_failed:{type(exc).__name__}:{exc}",
            details={"error": str(exc)},
            evidence_level=EVIDENCE_VERIFIED,
        )


def check_gb3_gc4(
    input_dir: Path,
    *,
    mode: str = "both",
    candidates: Sequence[str] | None = None,
    e_grade_models: Sequence[str] | None = None,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Run G-B3 (OOF), G-C4 (full-fit), or both against `input_dir`."""
    base = Path(input_dir)
    if mode not in {"oof", "full-fit", "both"}:
        row = GateRow(gate="G-B3", passed=False, reason=f"invalid_mode:{mode}")
        return build_gate_report(script="check_gb3_gc4", input_dir=base, gates=[row])

    gates: list[GateRow] = []
    if mode in {"oof", "both"}:
        oof_dir = base / "oof" if (base / "oof").is_dir() or mode == "both" else base
        gates.append(
            _check_gb3_oof(
                oof_dir,
                candidates=candidates,
                e_grade_models=e_grade_models,
                repo_root=repo_root,
            )
        )
    if mode in {"full-fit", "both"}:
        ff_dir = base / "full_fit" if (base / "full_fit").is_dir() or mode == "both" else base
        gates.append(
            _check_gc4_full_fit(
                ff_dir,
                candidates=candidates,
                e_grade_models=e_grade_models,
            )
        )
    return build_gate_report(script="check_gb3_gc4", input_dir=base, gates=gates)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="check_gb3_gc4",
        description="G-B3 (OOF) & G-C4 (full-fit) interrupted-resume parity checker",
    )
    parser.add_argument("--input-dir", required=True, type=Path, help="Input directory with uninterrupted/ & resumed/")
    parser.add_argument("--mode", choices=("oof", "full-fit", "both"), default="both", help="Which gate(s) to check")
    parser.add_argument("--output", type=Path, default=None, help="Output JSON path (stdout if omitted)")
    parser.add_argument("--candidates", default=None, help="Optional comma-separated candidate list override")
    parser.add_argument("--candidates-file", type=Path, default=None, help="Optional file containing candidate list")
    parser.add_argument("--e-grade-models", default=None, help="Optional comma-separated models required to be grade E")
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
            script="check_gb3_gc4",
            input_dir=args.input_dir,
            gates=[GateRow(gate="G-B3", passed=False, reason=str(exc))],
        )
        text = write_gate_report(report, args.output)
        if args.output is None:
            sys.stdout.write(text)
        return 1

    e_models = [x.strip() for x in args.e_grade_models.split(",") if x.strip()] if args.e_grade_models else None
    report = check_gb3_gc4(
        args.input_dir,
        mode=args.mode,
        candidates=candidates,
        e_grade_models=e_models,
    )
    text = write_gate_report(report, args.output)
    if args.output is None:
        sys.stdout.write(text)
    return 0 if report["overall_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
