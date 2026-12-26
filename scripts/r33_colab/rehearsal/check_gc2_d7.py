"""Gates G-C2 & D7 checker: Colab forward vs Modal-loaded forward across all V3 types (#1-#18).

Implements SPEC §5.3 G-C2, V3 table (#1-#18 incl. ExtraTrees_MKT16O & ExtraTrees_MKT18O), Wei D6/D7,
Card #726, board#888, and CR r1 fixes (F2 & S1):
- `G-C2` ALWAYS requires ALL SPEC V3 types (`V3_REQUIRED_ALIASES`, 19 aliases across rows #1-#18
  including both `ExtraTrees_MKT16O` and `ExtraTrees_MKT18O`). `--candidates` narrowing is forbidden
  on `G-C2` (fail-closed).
- `D7` defaults to `D7_REQUIRED_NEW_ALIASES` (or `--d7-scope dec29-new` -> `D7_DEC29_NEW_ALIASES`)
  and requires any `--candidates` / `--candidates-file` override to cover all required new types.
- Compares Colab forward vs Modal-loaded forward via `verify_publish/compare.py` (`E` / `N` / `D`),
  AND explicitly enforces:
    * Every score in both `colab_forward` and `modal_forward` is finite (both-NaN -> FAIL!).
    * Row count on both sides equals serving fixture row count and is >= 2 (1-row -> FAIL!).
- Verifies Modal `image_id` on BOTH consolidated receipt and every per-model receipt matches
  `resolve_verified_image_id` (`modal_app.py` == `lock_receipt.json`).
- Verifies Modal ephemeral-only (`deployed=False`, `ephemeral_only=True`), hard USD budget caps
  (`#704 <= US$1.00`, `#726 <= US$2.00`), AND that `total_cost_usd` equals the exact sum of
  per-model `cost_usd` across all receipts.
- Runs real controller validators `validate_release_training_contract`,
  `validate_release_artifact_receipts`, and `artifacts_missing_pit_binding` covering EVERY compared
  model type (fail-closed if release receipts omit any compared model).
"""
from __future__ import annotations

import argparse
import math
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
    compare_arrays,
    load_array_payload,
)

from .common import (
    EVIDENCE_VERIFIED,
    GateRow,
    assert_finite_array_payload,
    build_gate_report,
    hydrate_fake_bucket_from_dir,
    load_json_strict,
    parse_candidate_list,
    write_gate_report,
)
from .modal_container_worker import (
    _run_controller_metadata_blocker,
    _run_serving_artifact_block_reason,
)
from .modal_ephemeral_loader import (
    CARD_BUDGET_CAPS_USD,
    D7_DEC29_NEW_ALIASES,
    D7_REQUIRED_NEW_ALIASES,
    MIN_SERVING_FIXTURE_ROWS,
    ModelTypeSpec,
    UnknownModelTypeError,
    V3_REQUIRED_ALIASES,
    resolve_model_type_spec,
    resolve_verified_image_id,
)

D7_SCOPES: Mapping[str, tuple[str, ...]] = {
    "v3-new": D7_REQUIRED_NEW_ALIASES,
    "dec29-new": D7_DEC29_NEW_ALIASES,
}


def _find_forward_artifact(folder: Path, alias: str) -> Path | None:
    for ext in (".json", ".npz"):
        p = folder / f"{alias}{ext}"
        if p.is_file():
            return p
    return None


def _resolve_expected_forward_fixture(
    input_dir: Path,
    receipts_doc: Mapping[str, Any],
    *,
    explicit_rows: int | None = None,
) -> tuple[int, set[str] | None]:
    """Determine expected serving fixture row count (and optional symbol set) fail-closed."""
    fixture_symbols: set[str] | None = None
    fixture_rows: int | None = None

    fixture_file = input_dir / "serving_fixture.json"
    if fixture_file.is_file():
        fx_doc = load_json_strict(fixture_file, label="serving_fixture")
        raw_syms = fx_doc.get("symbols") or fx_doc.get("keys")
        if isinstance(raw_syms, list) and raw_syms:
            fixture_symbols = {str(s).strip() for s in raw_syms if str(s).strip()}
            fixture_rows = len(raw_syms)

    if fixture_rows is None:
        manifest_file = input_dir / "load_manifest.json"
        if manifest_file.is_file():
            lm_doc = load_json_strict(manifest_file, label="load_manifest")
            sf = lm_doc.get("serving_fixture")
            if isinstance(sf, Mapping):
                raw_syms = sf.get("symbols") or sf.get("keys")
                if isinstance(raw_syms, list) and raw_syms:
                    fixture_symbols = {str(s).strip() for s in raw_syms if str(s).strip()}
                    fixture_rows = len(raw_syms)

    if fixture_rows is None and receipts_doc.get("serving_fixture_row_count") is not None:
        raw_cnt = receipts_doc.get("serving_fixture_row_count")
        if isinstance(raw_cnt, bool) or not isinstance(raw_cnt, int):
            raise ValueError(f"invalid_serving_fixture_row_count:{raw_cnt!r}")
        fixture_rows = int(raw_cnt)

    if explicit_rows is not None:
        if fixture_rows is not None and int(explicit_rows) != fixture_rows:
            raise ValueError(
                f"serving_fixture_row_count_conflict:explicit={explicit_rows}:fixture={fixture_rows}"
            )
        fixture_rows = int(explicit_rows)

    if fixture_rows is None:
        raise ValueError("serving_fixture_row_count_missing")
    if fixture_rows < MIN_SERVING_FIXTURE_ROWS:
        raise ValueError(f"serving_fixture_too_small:rows={fixture_rows}:min={MIN_SERVING_FIXTURE_ROWS}")
    return fixture_rows, fixture_symbols


def _check_v3_type_invariants(
    spec: ModelTypeSpec,
    receipt: Mapping[str, Any],
    *,
    expected_image_id: str,
) -> list[str]:
    """Validate V3 table type-specific serving invariants and prod dependency image fail-closed."""
    errs: list[str] = []
    inv = receipt.get("invariants") if isinstance(receipt.get("invariants"), Mapping) else {}

    if receipt.get("loaded_ok") is not True:
        errs.append("modal_load_not_ok")
    if receipt.get("ephemeral_only") is not True or receipt.get("deployed") is not False:
        errs.append("modal_not_ephemeral_only")
    rec_image_id = str(receipt.get("image_id") or "").strip()
    if rec_image_id != expected_image_id:
        errs.append(f"modal_image_id_mismatch:actual={rec_image_id or '<missing>'}:expected={expected_image_id}")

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
        raw_horizon = inv.get("label_horizon_days")
        if isinstance(raw_horizon, bool) or not isinstance(raw_horizon, int) or raw_horizon != 20:
            errs.append(f"h20_label_horizon_invalid:{raw_horizon}")
        if inv.get("label_known_dates_verified") is not True:
            errs.append("h20_label_known_dates_unverified")

    if spec.requires_official_flow_checks:
        if inv.get("official_flow_block_present") is not True:
            errs.append("official_flow_block_missing")
        if spec.expected_feature_count is not None:
            actual_fc = int(inv.get("feature_count") or 0)
            if actual_fc != spec.expected_feature_count:
                errs.append(f"official_flow_feature_count_mismatch:actual={actual_fc}:expected={spec.expected_feature_count}")

    # CR r5 F4: Enforce live controller metadata blocker receipt (fail-closed if missing, blocked, or unverified).
    if spec.requires_controller_metadata_blocker:
        cmc = inv.get("controller_metadata_check")
        if not isinstance(cmc, Mapping):
            errs.append("controller_metadata_check_missing")
        else:
            cmc_status = str(cmc.get("status") or "").strip()
            cmc_fn = str(cmc.get("blocker_fn") or "").strip() or "unknown_blocker"
            cmc_blocker = cmc.get("blocker")
            if cmc_status == "unverified":
                errs.append(f"controller_metadata_unverified:{cmc.get('reason') or cmc_fn}")
            elif cmc_status != "passed" or cmc_blocker is not None:
                errs.append(f"controller_metadata_blocked:{cmc_fn}:{cmc_blocker or cmc_status}")

    # Card #917 / PR #802 S1: Enforce live `serving_resolver._artifact_block_reason` receipt for ALL model types.
    sac = inv.get("serving_artifact_check")
    if not isinstance(sac, Mapping):
        errs.append("serving_artifact_check_missing")
    else:
        sac_status = str(sac.get("status") or "").strip()
        sac_blocker = sac.get("blocker")
        if sac_status == "unverified":
            errs.append(f"serving_artifact_unverified:{sac.get('reason') or '_artifact_block_reason'}")
        elif sac_status != "passed" or sac_blocker is not None:
            errs.append(f"serving_artifact_blocked:{sac_blocker or sac_status}")

    return errs


def _validate_single_normalized_receipt(model_name: str, normalized: Mapping[str, Any]) -> list[str]:
    """Validate receipt completeness & metadata binding for any model not yet in pre-merge R33_SLOT_ORDER."""
    errs: list[str] = []
    missing = [
        key
        for key in ("version", "artifact_path", "metadata_path", "checksum", "metadata")
        if not normalized.get(key)
    ]
    if missing:
        errs.append(f"release_artifact_receipt_incomplete:{model_name}:{','.join(missing)}")
        return errs
    metadata = normalized["metadata"]
    if not isinstance(metadata, Mapping):
        errs.append(f"release_artifact_receipt_metadata_invalid:{model_name}")
        return errs
    rec_sha = str(normalized["checksum"]).lower().removeprefix("sha256:")
    meta_sha = str(metadata.get("checksum") or metadata.get("artifact_checksum") or "").lower().removeprefix("sha256:")
    if not is_hex64(rec_sha):
        errs.append(f"release_artifact_receipt_checksum_invalid:{model_name}")
    elif meta_sha != rec_sha:
        errs.append(f"release_artifact_receipt_metadata_checksum_mismatch:{model_name}")
    meta_ver = str(metadata.get("version") or metadata.get("model_pool_version") or "")
    if meta_ver != str(normalized["version"]):
        errs.append(f"release_artifact_receipt_metadata_version_mismatch:{model_name}")
    meta_art = str(metadata.get("artifact_path") or "")
    if meta_art and meta_art != str(normalized["artifact_path"]):
        errs.append(f"release_artifact_receipt_metadata_path_mismatch:{model_name}")
    return errs


def _run_release_and_pit_validators(
    input_dir: Path,
    *,
    target_aliases: Sequence[str],
    repo_root: Path | None = None,
) -> tuple[bool, bool, list[str]]:
    """Run real controller `validate_release_artifact_receipts` and `artifacts_missing_pit_binding`.

    Enforces complete coverage: EVERY compared alias in `target_aliases` MUST be covered by
    `release_receipts_bundle.json` receipts AND verified by `artifacts_missing_pit_binding`.
    All aliases present in the live `R33_SLOT_ORDER` MUST be in `release_training_contract["models"]`
    and pass `validate_release_artifact_receipts`.
    """
    ensure_controller_on_sys_path(repo_root)
    from services.active8_release_training_contract import (
        normalize_release_raw_artifact_receipt,
        validate_release_artifact_receipts,
        validate_release_training_contract,
    )
    from services.alpha_model_roster import R33_SLOT_ORDER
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
    target_set = set(target_aliases)
    missing_from_receipts = sorted(target_set - set(raw_receipts.keys()))
    if missing_from_receipts:
        errs.append(f"release_receipts_missing_compared_models:{','.join(missing_from_receipts)}")

    live_slot_set = set(R33_SLOT_ORDER)
    in_live_roster = [m for m in target_aliases if m in live_slot_set]
    not_yet_in_live_roster = [m for m in target_aliases if m not in live_slot_set]

    receipts_ok = False
    pit_ok = False
    validated: dict[str, Any] | None = None

    try:
        verified_contract = validate_release_training_contract(dict(raw_contract))
        contract_models = list(verified_contract["models"])
        contract_model_set = set(contract_models)
        missing_in_contract = sorted(set(in_live_roster) - contract_model_set)
        if missing_in_contract:
            errs.append(f"release_contract_missing_live_roster_models:{','.join(missing_in_contract)}")

        contract_receipts = {
            model_name: normalize_release_raw_artifact_receipt(raw_receipts[model_name])
            for model_name in contract_models
            if model_name in raw_receipts
        }
        validated = validate_release_artifact_receipts(contract=verified_contract, receipts=contract_receipts)

        # Also validate normalized receipt integrity for any pre-merge aliases outside current R33_SLOT_ORDER.
        extra_receipt_errs: list[str] = []
        for alias in not_yet_in_live_roster:
            if alias not in raw_receipts:
                continue
            norm = normalize_release_raw_artifact_receipt(raw_receipts[alias])
            extra_receipt_errs.extend(_validate_single_normalized_receipt(alias, norm))
        errs.extend(extra_receipt_errs)
        receipts_ok = (not missing_from_receipts) and (not missing_in_contract) and (not extra_receipt_errs)
    except Exception as exc:  # noqa: BLE001
        errs.append(f"validate_release_artifact_receipts_failed:{exc}")
        validated = None

    artifacts_dir = input_dir / "artifacts"
    if not artifacts_dir.is_dir():
        errs.append("missing_directory:artifacts_for_pit_binding")
        return receipts_ok, False, errs

    bucket = hydrate_fake_bucket_from_dir(artifacts_dir, repo_root=repo_root)
    validated_receipts = (validated.get("receipts") or {}) if isinstance(validated, dict) else {}
    registry_artifacts: dict[str, dict[str, str]] = {}
    for alias in target_aliases:
        if alias in validated_receipts:
            registry_artifacts[alias] = {"metadata_path": str(validated_receipts[alias]["metadata_path"])}
        elif alias in raw_receipts and isinstance(raw_receipts[alias], Mapping):
            norm = normalize_release_raw_artifact_receipt(dict(raw_receipts[alias]))
            registry_artifacts[alias] = {"metadata_path": str(norm.get("metadata_path") or "")}
        else:
            registry_artifacts[alias] = {"metadata_path": ""}

    unbound = artifacts_missing_pit_binding(
        bucket,
        {"artifacts": registry_artifacts},
        receipt_sha256=pit_sha,
        contract_version=pit_ver,
    )
    if unbound:
        errs.append(f"artifacts_missing_pit_binding:{','.join(unbound)}")
    else:
        pit_ok = not missing_from_receipts

    # CR r5 F4 + Card #917: Directly invoke live controller metadata blocker AND `serving_resolver._artifact_block_reason`
    # on every compared alias's release metadata (never duplicate rules!).
    for alias in target_aliases:
        try:
            spec = resolve_model_type_spec(alias)
        except UnknownModelTypeError:
            continue
        meta_doc: Mapping[str, Any] | None = None
        art_path_hint: str | None = None
        art_sha_hint: str | None = None
        if alias in validated_receipts and isinstance(validated_receipts[alias].get("metadata"), Mapping):
            meta_doc = validated_receipts[alias]["metadata"]
            art_path_hint = str(validated_receipts[alias].get("artifact_path") or "").strip() or None
            art_sha_hint = str(validated_receipts[alias].get("checksum") or "").strip() or None
        elif alias in raw_receipts and isinstance(raw_receipts[alias], Mapping):
            raw_meta = raw_receipts[alias].get("metadata")
            if isinstance(raw_meta, Mapping):
                meta_doc = raw_meta
            art_path_hint = str(raw_receipts[alias].get("artifact_path") or "").strip() or None
            art_sha_hint = str(raw_receipts[alias].get("checksum") or "").strip() or None

        if meta_doc is None:
            if spec.requires_controller_metadata_blocker:
                errs.append(f"release_metadata_missing_for_blocker:{alias}")
            errs.append(f"release_metadata_missing_for_serving_check:{alias}")
            continue

        if spec.requires_controller_metadata_blocker:
            cmc = _run_controller_metadata_blocker(
                alias=alias,
                base_family=spec.base_family,
                metadata=meta_doc,
            )
            if cmc["status"] == "unverified":
                errs.append(f"release_metadata_unverified:{alias}:{cmc.get('reason') or cmc.get('blocker_fn')}")
            elif cmc["status"] != "passed":
                errs.append(f"release_metadata_blocked:{alias}:{cmc.get('blocker_fn')}:{cmc.get('blocker')}")

        sac = _run_serving_artifact_block_reason(
            alias=alias,
            metadata=meta_doc,
            artifact_filename=art_path_hint,
            artifact_sha256=art_sha_hint,
        )
        if sac["status"] == "unverified":
            errs.append(f"release_serving_artifact_unverified:{alias}:{sac.get('reason') or '_artifact_block_reason'}")
        elif sac["status"] != "passed":
            errs.append(f"release_serving_artifact_blocked:{alias}:{sac.get('blocker')}")

    return receipts_ok, pit_ok, errs


def _evaluate_gate(
    *,
    gate_name: str,
    budget_card: str,
    input_dir: Path,
    candidates: Sequence[str] | None,
    d7_scope: str,
    expected_forward_rows: int | None,
    require_release_receipts: bool,
    repo_root: Path | None,
) -> tuple[GateRow, dict[str, Any]]:
    provenance: dict[str, Any] = {}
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

        provenance = {
            "live_sha": receipts_doc.get("live_sha"),
            "cohort_id": receipts_doc.get("cohort_id"),
            "run_key": receipts_doc.get("run_key"),
        }

        failures: list[str] = []

        # F2: G-C2 ALWAYS verifies ALL SPEC V3 types (never narrowed by --candidates);
        #     D7 uses D7 required new-type list and validates any --candidates against it.
        if gate_name == "G-C2":
            if candidates is not None:
                failures.append("gc2_candidates_override_disallowed:must_verify_all_v3_types")
            target_aliases = V3_REQUIRED_ALIASES
        else:
            if d7_scope not in D7_SCOPES:
                raise ValueError(f"unknown_d7_scope:{d7_scope}")
            required_d7 = D7_SCOPES[d7_scope]
            if candidates is not None:
                target_aliases = tuple(dict.fromkeys(str(c).strip() for c in candidates if str(c).strip()))
                if not target_aliases:
                    raise ValueError("candidate_list_empty")
                missing_req = sorted(set(required_d7) - set(target_aliases))
                if missing_req:
                    failures.append(f"d7_missing_required_new_types:{','.join(missing_req)}")
            else:
                target_aliases = required_d7

        hard_cap_usd = float(CARD_BUDGET_CAPS_USD[budget_card])
        expected_image_id = resolve_verified_image_id(repo_root=repo_root)
        expected_rows, expected_symbols = _resolve_expected_forward_fixture(
            input_dir,
            receipts_doc,
            explicit_rows=expected_forward_rows,
        )

        # Consolidated receipt checks: ephemeral-only, verified prod image_id, budget cap, and exact cost sum.
        if receipts_doc.get("ephemeral_only") is not True or receipts_doc.get("deployed") is not False:
            failures.append("modal_loader_not_ephemeral_only")

        top_image_id = str(receipts_doc.get("image_id") or "").strip()
        if top_image_id != expected_image_id:
            failures.append(f"modal_consolidated_image_id_mismatch:actual={top_image_id or '<missing>'}:expected={expected_image_id}")

        total_cost = receipts_doc.get("total_cost_usd")
        if total_cost is None or isinstance(total_cost, bool):
            failures.append("modal_total_cost_usd_missing")
            total_cost_val = -1.0
        else:
            total_cost_val = float(total_cost)
            if not math.isfinite(total_cost_val) or total_cost_val < 0.0:
                failures.append(f"modal_total_cost_usd_invalid:{total_cost_val}")
            elif total_cost_val > hard_cap_usd + 1e-9:
                failures.append(f"modal_budget_cap_exceeded:cost={total_cost_val}:cap={hard_cap_usd}:card={budget_card}")

        # Sum per-model cost_usd across ALL receipts (F2: prevent declared total hiding per-model spend!).
        summed_cost = 0.0
        cost_errors: list[str] = []
        for rec_alias, rec_obj in receipts_map.items():
            if not isinstance(rec_obj, Mapping):
                cost_errors.append(f"invalid_receipt_entry:{rec_alias}")
                continue
            raw_c = rec_obj.get("cost_usd")
            if raw_c is None or isinstance(raw_c, bool):
                cost_errors.append(f"missing_cost_usd:{rec_alias}")
                continue
            c_val = float(raw_c)
            if not math.isfinite(c_val) or c_val < 0.0:
                cost_errors.append(f"invalid_cost_usd:{rec_alias}:{c_val}")
                continue
            summed_cost = round(summed_cost + c_val, 6)
        if cost_errors:
            failures.append(f"modal_per_model_cost_errors:{','.join(cost_errors[:5])}")
        else:
            if summed_cost > hard_cap_usd + 1e-9:
                failures.append(f"modal_summed_cost_exceeds_cap:sum={summed_cost}:cap={hard_cap_usd}:card={budget_card}")
            if total_cost_val >= 0.0 and abs(total_cost_val - summed_cost) > 1e-5:
                failures.append(f"modal_total_cost_mismatch_sum:declared={total_cost_val}:sum={summed_cost}")

        grades: dict[str, str] = {}
        grade_counts = {GRADE_EXACT: 0, GRADE_NUMERIC: 0, GRADE_DRIFT: 0}
        unknown_types: list[str] = []
        missing_files: list[str] = []
        drift_aliases: list[str] = []
        forward_contract_errors: list[str] = []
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

            colab_payload = load_array_payload(colab_file, legacy=False)
            modal_payload = load_array_payload(modal_file, legacy=False)

            # F2: Reject NaN/Inf even when both sides are byte-identical!
            alias_forward_ok = True
            for side_label, side_payload in (("colab", colab_payload), ("modal", modal_payload)):
                try:
                    assert_finite_array_payload(side_payload, label=f"{side_label}:{alias}")
                except ValueError as exc:
                    forward_contract_errors.append(str(exc))
                    alias_forward_ok = False
                if len(side_payload.keys) != expected_rows:
                    forward_contract_errors.append(
                        f"forward_row_count_mismatch:{side_label}:{alias}:actual={len(side_payload.keys)}:expected={expected_rows}"
                    )
                    alias_forward_ok = False
                elif expected_symbols is not None:
                    observed_syms = {
                        str(k[1]) if isinstance(k, tuple) and len(k) >= 2 else str(k)
                        for k in side_payload.keys
                    }
                    if observed_syms != expected_symbols:
                        forward_contract_errors.append(f"forward_symbol_set_mismatch:{side_label}:{alias}")
                        alias_forward_ok = False

            if alias_forward_ok:
                rep = compare_arrays(colab_payload, modal_payload)
                grades[alias] = rep.grade
                grade_counts[rep.grade] = grade_counts.get(rep.grade, 0) + 1
                if rep.grade == GRADE_DRIFT:
                    drift_aliases.append(f"{alias}({rep.reason})")
            else:
                grades[alias] = GRADE_DRIFT
                grade_counts[GRADE_DRIFT] += 1

            rec = receipts_map.get(alias)
            if not isinstance(rec, dict):
                invariant_failures[alias] = ["missing_modal_load_receipt"]
            else:
                inv_errs = _check_v3_type_invariants(spec, rec, expected_image_id=expected_image_id)
                if inv_errs:
                    invariant_failures[alias] = inv_errs

        if unknown_types:
            failures.append(f"unknown_model_types:{','.join(unknown_types)}")
        if missing_files:
            failures.append(f"missing_forward_files:{len(missing_files)}")
        if forward_contract_errors:
            failures.append(f"forward_contract_violations:{','.join(forward_contract_errors[:5])}")
        if drift_aliases:
            failures.append(f"drift_grade_D_requires_wei_aq:{','.join(drift_aliases[:5])}")
        if invariant_failures:
            failures.append(f"v3_invariant_failures:{','.join(sorted(invariant_failures)[:5])}")

        unverified_aliases: list[str] = sorted({
            alias
            for alias, errs in invariant_failures.items()
            if any(
                str(e).startswith(("controller_metadata_unverified:", "serving_artifact_unverified:"))
                for e in errs
            )
        })

        receipts_validated: bool | None = None
        pit_binding_clean: bool | None = None
        if require_release_receipts or (input_dir / "release_receipts_bundle.json").is_file():
            receipts_ok, pit_ok, val_errs = _run_release_and_pit_validators(
                input_dir,
                target_aliases=target_aliases,
                repo_root=repo_root,
            )
            receipts_validated = receipts_ok
            pit_binding_clean = pit_ok
            for ve in val_errs:
                if ve.startswith(("release_metadata_unverified:", "release_serving_artifact_unverified:")):
                    parts = ve.split(":", 2)
                    if len(parts) >= 2 and parts[1] not in unverified_aliases:
                        unverified_aliases.append(parts[1])
            unverified_aliases.sort()
            failures.extend(val_errs)

        passed = not failures
        reason = f"{gate_name.lower()}_forward_equivalence_and_serving_load_passed" if passed else ";".join(failures)
        row = GateRow(
            gate=gate_name,
            passed=passed,
            reason=reason,
            metrics={
                "expected_model_type_count": len(target_aliases),
                "compared_count": len(grades),
                "expected_forward_rows": expected_rows,
                "grade_E_count": grade_counts[GRADE_EXACT],
                "grade_N_count": grade_counts[GRADE_NUMERIC],
                "grade_D_count": grade_counts[GRADE_DRIFT],
                "unknown_type_count": len(unknown_types),
                "missing_file_count": len(missing_files),
                "forward_contract_error_count": len(forward_contract_errors),
                "invariant_failure_count": len(invariant_failures),
                "unverified_type_count": len(unverified_aliases),
                "verified_image_id": expected_image_id,
                "budget_card": budget_card,
                "budget_cap_usd": hard_cap_usd,
                "total_cost_usd": total_cost_val,
                "summed_per_model_cost_usd": summed_cost,
                "validate_release_artifact_receipts_ok": receipts_validated,
                "artifacts_missing_pit_binding_empty": pit_binding_clean,
                "aq_required": bool(drift_aliases),
            },
            details={
                "grades": grades,
                "unknown_types": unknown_types,
                "missing_files": missing_files,
                "forward_contract_errors": forward_contract_errors,
                "drift_aliases": drift_aliases,
                "invariant_failures": invariant_failures,
                "unverified_aliases": unverified_aliases,
            },
            evidence_level=EVIDENCE_VERIFIED,
        )
        return row, provenance
    except Exception as exc:  # noqa: BLE001 - fail-closed
        row = GateRow(
            gate=gate_name,
            passed=False,
            reason=f"{gate_name.lower()}_check_failed:{type(exc).__name__}:{exc}",
            details={"error": str(exc)},
            evidence_level=EVIDENCE_VERIFIED,
        )
        return row, provenance


def check_gc2_d7(
    input_dir: Path,
    *,
    gate: str = "G-C2",
    candidates: Sequence[str] | None = None,
    d7_scope: str = "v3-new",
    expected_forward_rows: int | None = None,
    budget_card: str | None = None,
    require_release_receipts: bool = True,
    live_sha: str | None = None,
    cohort_id: str | None = None,
    run_key: str | None = None,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Run Gate G-C2, Gate D7, or both against `input_dir`."""
    base = Path(input_dir)
    if gate not in {"G-C2", "D7", "both"}:
        row = GateRow(gate="G-C2", passed=False, reason=f"invalid_gate_selector:{gate}")
        return build_gate_report(
            script="check_gc2_d7",
            input_dir=base,
            gates=[row],
            live_sha=live_sha,
            cohort_id=cohort_id,
            run_key=run_key,
        )

    gates: list[GateRow] = []
    merged_prov: dict[str, Any] = {}
    if gate in {"G-C2", "both"}:
        gc2_dir = base / "gc2" if (base / "gc2").is_dir() else base
        card = budget_card or "704"
        if card not in CARD_BUDGET_CAPS_USD:
            gates.append(GateRow(gate="G-C2", passed=False, reason=f"unknown_budget_card:{card}"))
        else:
            # When gate=="both", --candidates applies only to D7; when gate=="G-C2", passing --candidates fails closed.
            gc2_cands = candidates if gate == "G-C2" else None
            row, prov = _evaluate_gate(
                gate_name="G-C2",
                budget_card=card,
                input_dir=gc2_dir,
                candidates=gc2_cands,
                d7_scope=d7_scope,
                expected_forward_rows=expected_forward_rows,
                require_release_receipts=require_release_receipts,
                repo_root=repo_root,
            )
            gates.append(row)
            merged_prov.update({k: v for k, v in prov.items() if v})
    if gate in {"D7", "both"}:
        d7_dir = base / "d7" if (base / "d7").is_dir() else base
        card = budget_card or "726"
        if card not in CARD_BUDGET_CAPS_USD:
            gates.append(GateRow(gate="D7", passed=False, reason=f"unknown_budget_card:{card}"))
        else:
            row, prov = _evaluate_gate(
                gate_name="D7",
                budget_card=card,
                input_dir=d7_dir,
                candidates=candidates,
                d7_scope=d7_scope,
                expected_forward_rows=expected_forward_rows,
                require_release_receipts=require_release_receipts,
                repo_root=repo_root,
            )
            gates.append(row)
            merged_prov.update({k: v for k, v in prov.items() if v})

    return build_gate_report(
        script="check_gc2_d7",
        input_dir=base,
        gates=gates,
        live_sha=live_sha or merged_prov.get("live_sha"),
        cohort_id=cohort_id or merged_prov.get("cohort_id"),
        run_key=run_key or merged_prov.get("run_key"),
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="check_gc2_d7",
        description="G-C2 (#704, $1 cap) & D7 (#726, $2 cap) Colab vs Modal serving forward checker",
    )
    parser.add_argument("--input-dir", required=True, type=Path, help="Input directory with colab_forward/, modal_forward/, modal_load_receipts.json")
    parser.add_argument("--gate", choices=("G-C2", "D7", "both"), default="G-C2", help="Gate(s) to evaluate")
    parser.add_argument("--budget-card", choices=("704", "726"), default=None, help="Override budget card (default: 704 for G-C2, 726 for D7)")
    parser.add_argument("--candidates", default=None, help="D7 ONLY: comma-separated model alias list (must cover required D7 scope)")
    parser.add_argument("--candidates-file", type=Path, default=None, help="D7 ONLY: file containing model alias list")
    parser.add_argument("--d7-scope", choices=tuple(D7_SCOPES.keys()), default="v3-new", help="Required new-type list for D7")
    parser.add_argument("--expected-forward-rows", type=int, default=None, help="Expected serving fixture row count (>= 2)")
    parser.add_argument("--live-sha", default=None, help="Optional live SHA provenance tag")
    parser.add_argument("--cohort-id", default=None, help="Optional cohort_id provenance tag")
    parser.add_argument("--run-key", default=None, help="Optional run_key provenance tag")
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
            live_sha=args.live_sha,
            cohort_id=args.cohort_id,
            run_key=args.run_key,
        )
        text = write_gate_report(report, args.output)
        if args.output is None:
            sys.stdout.write(text)
        return 1

    report = check_gc2_d7(
        args.input_dir,
        gate=args.gate,
        candidates=candidates,
        d7_scope=args.d7_scope,
        expected_forward_rows=args.expected_forward_rows,
        budget_card=args.budget_card,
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
