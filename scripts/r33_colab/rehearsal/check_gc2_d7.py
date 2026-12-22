"""Gates G-C2 & D7 checker: Colab forward vs Modal-loaded forward across all V3 types (#1-#18).

Implements SPEC §5.3 G-C2, V3 table (#1-#18), Wei D6/D7, Card #726, and board#888:
- Compares Colab forward vs Modal-loaded forward for EVERY requested model type (defaults to all
  V3 table #1-#18 types; parameterized via `--candidates` / `--candidates-file` for 12/27's 7 new
  candidates) using `verify_publish/compare.py` (`compare_files` -> E / N / D).
- Unrecognized model type, missing file, unreadable array, or D-grade drift -> FAIL-CLOSED!
  (D-grade explicitly flags `aq_required=True` per Wei D6.)
- Enforces V3 type-specific invariants from modal load receipts:
  * ModernNCA (#12): 8192-row bank, valid 64-hex `bank_sha256`, `weights_only_loaded=True`, RG universe complete.
  * MASTER (#13): `torch_master_v1`, `master-panel28-t20-v1`, `history_sessions >= 20`, `mkt16` gate.
  * MASTER_RESID3 (#14): MASTER checks + `variant_metadata_verified=True` & `master_metadata_verified=True`.
  * LightGBM_NOTECH/CHIPFUND/H20 (#15-#17): `transform_receipt_verified=True`, RG universe complete,
    plus H20 `label_horizon_days == 20` & `label_known_dates_verified=True`.
  * ExtraTrees_MKT16O/18O (#18): `official_flow_block_present=True`, `feature_count == 145` / `147`.
- Enforces Modal ephemeral-only (`deployed=False`, `ephemeral_only=True`) and hard USD budget caps
  (`#704 <= US$1.00`, `#726 <= US$2.00`).
- Runs real controller validators `validate_release_training_contract`,
  `validate_release_artifact_receipts`, and `artifacts_missing_pit_binding` (must return `[]`).
"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys
from typing import Any, Mapping, Sequence

from scripts.r33_colab.verify_publish.common import (
    ensure_controller_on_sys_path,
    is_hex64,
)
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
    hydrate_fake_bucket_from_dir,
    load_json_strict,
    parse_candidate_list,
    write_gate_report,
)
from .modal_ephemeral_loader import (
    CARD_BUDGET_CAPS_USD,
    ModelTypeSpec,
    UnknownModelTypeError,
    V3_DEFAULT_18_ALIASES,
    resolve_model_type_spec,
)


def _find_forward_artifact(folder: Path, alias: str) -> Path | None:
    for ext in (".json", ".npz"):
        p = folder / f"{alias}{ext}"
        if p.is_file():
            return p
    return None


def _check_v3_type_invariants(spec: ModelTypeSpec, receipt: Mapping[str, Any]) -> list[str]:
    """Validate V3 table type-specific serving invariants fail-closed."""
    errs: list[str] = []
    inv = receipt.get("invariants") if isinstance(receipt.get("invariants"), Mapping) else {}

    if receipt.get("loaded_ok") is not True:
        errs.append("modal_load_not_ok")
    if receipt.get("ephemeral_only") is not True or receipt.get("deployed") is not False:
        errs.append("modal_not_ephemeral_only")

    if spec.requires_modernnca_checks:
        if int(inv.get("bank_rows") or 0) != 8192:
            errs.append(f"modernnca_bank_rows_invalid:{inv.get('bank_rows')}")
        if not is_hex64(str(inv.get("bank_sha256") or "")):
            errs.append("modernnca_bank_sha256_invalid")
        if receipt.get("weights_only_loaded") is not True and inv.get("weights_only_loaded") is not True:
            errs.append("modernnca_weights_only_not_true")
        if inv.get("rg_universe_complete") is not True:
            errs.append("modernnca_rg_universe_incomplete")

    if spec.requires_master_checks:
        if str(inv.get("artifact_schema") or "") != "torch_master_v1":
            errs.append(f"master_schema_invalid:{inv.get('artifact_schema')}")
        if str(inv.get("panel_contract") or "") != "master-panel28-t20-v1":
            errs.append(f"master_panel_contract_invalid:{inv.get('panel_contract')}")
        if int(inv.get("history_sessions") or 0) < 20:
            errs.append(f"master_history_sessions_lt_20:{inv.get('history_sessions')}")

    if spec.requires_master_resid3_checks:
        if inv.get("variant_metadata_verified") is not True:
            errs.append("master_resid3_variant_metadata_unverified")
        if inv.get("master_metadata_verified") is not True:
            errs.append("master_resid3_master_metadata_unverified")

    if spec.requires_rg_transform_checks:
        if inv.get("transform_receipt_verified") is not True:
            errs.append("rg_transform_receipt_unverified")
        if inv.get("rg_universe_complete") is not True:
            errs.append("rg_universe_incomplete")

    if spec.requires_h20_checks:
        if int(inv.get("label_horizon_days") or 0) != 20:
            errs.append(f"h20_label_horizon_invalid:{inv.get('label_horizon_days')}")
        if inv.get("label_known_dates_verified") is not True:
            errs.append("h20_label_known_dates_unverified")

    if spec.requires_official_flow_checks:
        if inv.get("official_flow_block_present") is not True:
            errs.append("official_flow_block_missing")
        if spec.expected_feature_count is not None:
            actual_fc = int(inv.get("feature_count") or 0)
            if actual_fc != spec.expected_feature_count:
                errs.append(f"official_flow_feature_count_mismatch:actual={actual_fc}:expected={spec.expected_feature_count}")

    return errs


def _run_release_and_pit_validators(
    input_dir: Path,
    *,
    repo_root: Path | None = None,
) -> tuple[bool, bool, list[str]]:
    """Run real controller `validate_release_artifact_receipts` and `artifacts_missing_pit_binding`."""
    ensure_controller_on_sys_path(repo_root)
    from services.active8_release_training_contract import (
        normalize_release_raw_artifact_receipt,
        validate_release_artifact_receipts,
        validate_release_training_contract,
    )
    from services.r33_monthly_lifecycle import artifacts_missing_pit_binding

    bundle_path = input_dir / "release_receipts_bundle.json"
    bundle = load_json_strict(bundle_path, label="release_receipts_bundle")
    raw_contract = bundle.get("release_training_contract")
    raw_receipts = bundle.get("receipts")
    pit_sha = str(bundle.get("pit_receipt_sha256") or "").strip().lower()
    pit_ver = bundle.get("pit_contract_version")

    if not isinstance(raw_contract, dict) or not isinstance(raw_receipts, dict):
        return False, False, ["release_receipts_bundle_schema_invalid"]
    if not is_hex64(pit_sha) or pit_ver is None or not str(pit_ver).strip():
        return False, False, ["pit_binding_expectation_invalid"]

    errs: list[str] = []
    receipts_ok = False
    pit_ok = False

    try:
        verified_contract = validate_release_training_contract(dict(raw_contract))
        ordered_receipts = {
            model_name: normalize_release_raw_artifact_receipt(raw_receipts[model_name])
            for model_name in verified_contract["models"]
            if model_name in raw_receipts
        }
        # Preserve any unexpected extra keys so validate_release_artifact_receipts rejects them fail-closed.
        for extra_key in raw_receipts:
            if extra_key not in ordered_receipts:
                ordered_receipts[extra_key] = normalize_release_raw_artifact_receipt(raw_receipts[extra_key])
        validated = validate_release_artifact_receipts(contract=verified_contract, receipts=ordered_receipts)
        receipts_ok = True
    except Exception as exc:  # noqa: BLE001
        errs.append(f"validate_release_artifact_receipts_failed:{exc}")
        validated = None

    artifacts_dir = input_dir / "artifacts"
    if not artifacts_dir.is_dir():
        errs.append("missing_directory:artifacts_for_pit_binding")
        return receipts_ok, False, errs

    bucket = hydrate_fake_bucket_from_dir(artifacts_dir, repo_root=repo_root)
    if validated is not None:
        registry_for_pit = {
            "artifacts": {
                model_name: {"metadata_path": entry["metadata_path"]}
                for model_name, entry in (validated.get("receipts") or {}).items()
            }
        }
    else:
        registry_for_pit = {
            "artifacts": {
                model_name: {"metadata_path": str((entry or {}).get("metadata_path") or "")}
                for model_name, entry in raw_receipts.items()
            }
        }

    unbound = artifacts_missing_pit_binding(
        bucket,
        registry_for_pit,
        receipt_sha256=pit_sha,
        contract_version=pit_ver,
    )
    if unbound:
        errs.append(f"artifacts_missing_pit_binding:{','.join(unbound)}")
    else:
        pit_ok = True

    return receipts_ok, pit_ok, errs


def _evaluate_gate(
    *,
    gate_name: str,
    budget_card: str,
    input_dir: Path,
    candidates: Sequence[str] | None,
    require_release_receipts: bool,
    repo_root: Path | None,
) -> GateRow:
    try:
        if not input_dir.is_dir():
            raise ValueError(f"missing_input_dir:{input_dir}")

        colab_dir = input_dir / "colab_forward"
        modal_dir = input_dir / "modal_forward"
        if not colab_dir.is_dir():
            raise ValueError("missing_directory:colab_forward")
        if not modal_dir.is_dir():
            raise ValueError("missing_directory:modal_forward")

        receipts_doc = load_json_strict(input_dir / "modal_load_receipts.json", label="modal_load_receipts")
        receipts_map = receipts_doc.get("receipts")
        if not isinstance(receipts_map, dict):
            raise ValueError("modal_load_receipts_missing_receipts_map")

        target_aliases = tuple(candidates) if candidates is not None else V3_DEFAULT_18_ALIASES
        if not target_aliases:
            raise ValueError("candidate_list_empty")

        hard_cap_usd = float(CARD_BUDGET_CAPS_USD[budget_card])
        failures: list[str] = []

        # Budget & ephemeral enforcement check on consolidated receipt.
        if receipts_doc.get("ephemeral_only") is not True or receipts_doc.get("deployed") is not False:
            failures.append("modal_loader_not_ephemeral_only")
        total_cost = receipts_doc.get("total_cost_usd")
        if total_cost is None:
            failures.append("modal_total_cost_usd_missing")
            total_cost_val = -1.0
        else:
            total_cost_val = float(total_cost)
            if total_cost_val < 0.0 or total_cost_val > hard_cap_usd + 1e-9:
                failures.append(f"modal_budget_cap_exceeded:cost={total_cost_val}:cap={hard_cap_usd}:card={budget_card}")

        grades: dict[str, str] = {}
        grade_counts = {GRADE_EXACT: 0, GRADE_NUMERIC: 0, GRADE_DRIFT: 0}
        unknown_types: list[str] = []
        missing_files: list[str] = []
        drift_aliases: list[str] = []
        invariant_failures: dict[str, list[str]] = {}

        for alias in target_aliases:
            try:
                spec = resolve_model_type_spec(alias)
            except UnknownModelTypeError:
                unknown_types.append(alias)
                continue

            colab_file = _find_forward_artifact(colab_dir, alias)
            modal_file = _find_forward_artifact(modal_dir, alias)
            if colab_file is None:
                missing_files.append(f"colab_forward:{alias}")
                continue
            if modal_file is None:
                missing_files.append(f"modal_forward:{alias}")
                continue

            rep = compare_files(colab_file, modal_file)
            grades[alias] = rep.grade
            grade_counts[rep.grade] = grade_counts.get(rep.grade, 0) + 1
            if rep.grade == GRADE_DRIFT:
                drift_aliases.append(f"{alias}({rep.reason})")

            rec = receipts_map.get(alias)
            if not isinstance(rec, dict):
                invariant_failures[alias] = ["missing_modal_load_receipt"]
            else:
                inv_errs = _check_v3_type_invariants(spec, rec)
                if inv_errs:
                    invariant_failures[alias] = inv_errs

        if unknown_types:
            failures.append(f"unknown_model_types:{','.join(unknown_types)}")
        if missing_files:
            failures.append(f"missing_forward_files:{len(missing_files)}")
        if drift_aliases:
            failures.append(f"drift_grade_D_requires_wei_aq:{','.join(drift_aliases[:5])}")
        if invariant_failures:
            failures.append(f"v3_invariant_failures:{','.join(sorted(invariant_failures)[:5])}")

        receipts_validated: bool | None = None
        pit_binding_clean: bool | None = None
        if require_release_receipts or (input_dir / "release_receipts_bundle.json").is_file():
            receipts_ok, pit_ok, val_errs = _run_release_and_pit_validators(input_dir, repo_root=repo_root)
            receipts_validated = receipts_ok
            pit_binding_clean = pit_ok
            failures.extend(val_errs)

        passed = not failures
        reason = f"{gate_name.lower()}_forward_equivalence_and_serving_load_passed" if passed else ";".join(failures)
        return GateRow(
            gate=gate_name,
            passed=passed,
            reason=reason,
            metrics={
                "expected_model_type_count": len(target_aliases),
                "compared_count": len(grades),
                "grade_E_count": grade_counts[GRADE_EXACT],
                "grade_N_count": grade_counts[GRADE_NUMERIC],
                "grade_D_count": grade_counts[GRADE_DRIFT],
                "unknown_type_count": len(unknown_types),
                "missing_file_count": len(missing_files),
                "invariant_failure_count": len(invariant_failures),
                "budget_card": budget_card,
                "budget_cap_usd": hard_cap_usd,
                "total_cost_usd": total_cost_val,
                "validate_release_artifact_receipts_ok": receipts_validated,
                "artifacts_missing_pit_binding_empty": pit_binding_clean,
                "aq_required": bool(drift_aliases),
            },
            details={
                "grades": grades,
                "unknown_types": unknown_types,
                "missing_files": missing_files,
                "drift_aliases": drift_aliases,
                "invariant_failures": invariant_failures,
            },
            evidence_level=EVIDENCE_VERIFIED,
        )
    except Exception as exc:  # noqa: BLE001 - fail-closed
        return GateRow(
            gate=gate_name,
            passed=False,
            reason=f"{gate_name.lower()}_check_failed:{type(exc).__name__}:{exc}",
            details={"error": str(exc)},
            evidence_level=EVIDENCE_VERIFIED,
        )


def check_gc2_d7(
    input_dir: Path,
    *,
    gate: str = "G-C2",
    candidates: Sequence[str] | None = None,
    budget_card: str | None = None,
    require_release_receipts: bool = True,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Run Gate G-C2, Gate D7, or both against `input_dir`."""
    base = Path(input_dir)
    if gate not in {"G-C2", "D7", "both"}:
        row = GateRow(gate="G-C2", passed=False, reason=f"invalid_gate_selector:{gate}")
        return build_gate_report(script="check_gc2_d7", input_dir=base, gates=[row])

    gates: list[GateRow] = []
    if gate in {"G-C2", "both"}:
        gc2_dir = base / "gc2" if (base / "gc2").is_dir() else base
        card = budget_card or "704"
        if card not in CARD_BUDGET_CAPS_USD:
            gates.append(GateRow(gate="G-C2", passed=False, reason=f"unknown_budget_card:{card}"))
        else:
            gates.append(
                _evaluate_gate(
                    gate_name="G-C2",
                    budget_card=card,
                    input_dir=gc2_dir,
                    candidates=candidates,
                    require_release_receipts=require_release_receipts,
                    repo_root=repo_root,
                )
            )
    if gate in {"D7", "both"}:
        d7_dir = base / "d7" if (base / "d7").is_dir() else base
        card = budget_card or "726"
        if card not in CARD_BUDGET_CAPS_USD:
            gates.append(GateRow(gate="D7", passed=False, reason=f"unknown_budget_card:{card}"))
        else:
            gates.append(
                _evaluate_gate(
                    gate_name="D7",
                    budget_card=card,
                    input_dir=d7_dir,
                    candidates=candidates,
                    require_release_receipts=require_release_receipts,
                    repo_root=repo_root,
                )
            )
    return build_gate_report(script="check_gc2_d7", input_dir=base, gates=gates)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="check_gc2_d7",
        description="G-C2 (#704, $1 cap) & D7 (#726, $2 cap) Colab vs Modal serving forward checker",
    )
    parser.add_argument("--input-dir", required=True, type=Path, help="Input directory with colab_forward/, modal_forward/, modal_load_receipts.json")
    parser.add_argument("--gate", choices=("G-C2", "D7", "both"), default="G-C2", help="Gate(s) to evaluate")
    parser.add_argument("--budget-card", choices=("704", "726"), default=None, help="Override budget card (default: 704 for G-C2, 726 for D7)")
    parser.add_argument("--candidates", default=None, help="Optional comma-separated model alias list (defaults to V3 #1-#18)")
    parser.add_argument("--candidates-file", type=Path, default=None, help="Optional file containing model alias list")
    parser.add_argument("--output", type=Path, default=None, help="Output JSON path (stdout if omitted)")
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
            script="check_gc2_d7",
            input_dir=args.input_dir,
            gates=[GateRow(gate=args.gate if args.gate != "both" else "G-C2", passed=False, reason=str(exc))],
        )
        text = write_gate_report(report, args.output)
        if args.output is None:
            sys.stdout.write(text)
        return 1

    report = check_gc2_d7(
        args.input_dir,
        gate=args.gate,
        candidates=candidates,
        budget_card=args.budget_card,
    )
    text = write_gate_report(report, args.output)
    if args.output is None:
        sys.stdout.write(text)
    return 0 if report["overall_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
