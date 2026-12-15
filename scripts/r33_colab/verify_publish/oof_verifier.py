"""OOF outbox verifier calling the real StockVision controller validators.

Implements SPEC §2.4 (OOF verification):
- Mac-vs-VM sha256 manifest integrity check across every outbox file.
- Single uniform `producer_runtime` across all outbox files, manifest, and npz metadata.
- Real repo validators:
    * `load_verified_oof_manifest(require_formal_lineage=True, expected_producer_source_sha=...)`
    * `load_oof_prediction_rows`
    * `r33_roster_selection.family_attestations`
    * `r33_roster_selection.candidate_oof`
- 4-way `producer_source_sha` consistency:
    1. prep (`manifest["prep_manifest"]["producer_source_sha"]` + staged/outbox `prep/manifest.json`)
    2. every window's `source_producer_source_sha`
    3. every family & challenger `.npz` metadata `producer_source_sha`
    4. `code_tar_commit_sha`
- Fold completeness (no missing folds).
- 100% row coverage across families and challengers (respecting `noetf` variant semantics).
- 0 challengers cancelled (no tail-cap / budget cancellations).
- Emits `execution_receipt.json`.
"""
from __future__ import annotations

import io
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping

import numpy as np
import polars as pl

from .common import (
    ExecutionMetadata,
    LocalOutboxBucket,
    VerificationError,
    build_execution_receipt,
    ensure_controller_on_sys_path,
    is_hex40,
    normalize_commit_sha,
    normalize_rel_path,
    scoped_source_sha,
    verify_outbox_sha256_manifest,
    verify_uniform_producer_runtime,
    write_execution_receipt,
)

_CANCEL_REASON_TOKENS = ("tail_cap", "cancel", "budget_exceeded", "timeout")


@dataclass(frozen=True)
class VerifiedOofOutbox:
    """Verified OOF outbox ready for dry-run inspection or write-once publishing."""

    outbox_dir: Path
    manifest_rel_path: str
    cohort_id: str
    manifest_checksum: str
    producer_source_sha: str
    producer_runtime: str
    file_sha256_map: dict[str, str]
    execution_receipt: dict[str, Any]
    window_ids: tuple[int, ...]
    family_models: tuple[str, ...]
    challenger_models: tuple[str, ...]
    rows_per_family: dict[str, int]
    rows_per_challenger: dict[str, int]
    receipt_output_path: Path | None = None


def _load_npz_metadata(bucket: Any, path: str) -> dict[str, Any]:
    raw = bucket.blob(path).download_as_bytes()
    data = np.load(io.BytesIO(raw), allow_pickle=True)
    return json.loads(str(data["metadata"].item()))


def _is_cancel_reason(reason: Any) -> bool:
    text = str(reason or "").strip().lower()
    return any(token in text for token in _CANCEL_REASON_TOKENS)


def verify_oof_outbox(
    *,
    outbox_dir: Path,
    manifest_rel_path: str,
    vm_sha256_manifest: Mapping[str, Any],
    code_tar_commit_sha: str,
    execution_meta: ExecutionMetadata,
    expected_producer_source_sha: str | None = None,
    expected_producer_runtime: str | None = None,
    expected_window_ids: Iterable[int] | None = None,
    expected_fold_count: int | None = None,
    expected_rows_per_family: int | None = None,
    expected_rows_per_fold: Mapping[str, int] | None = None,
    expected_challenger_slots: Iterable[str] | None = None,
    staged_inputs_dir: Path | None = None,
    bucket: Any | None = None,
    ignore_outbox_paths: Iterable[str] = (),
    receipt_output_path: Path | None = None,
    repo_root: Path | None = None,
) -> VerifiedOofOutbox:
    """Run all C5 OOF checks on a local outbox directory. Fail-closed on any violation."""
    ensure_controller_on_sys_path(repo_root)
    from services import r33_roster_selection
    from services.active8_oof_cohort_materializer import (
        load_oof_prediction_rows,
        load_verified_oof_manifest,
    )
    from services.alpha_model_roster import (
        R33_CHALLENGER_SLOTS,
        R33_RETIRED_CHALLENGER_SLOTS,
        R33_VARIANT_CHALLENGER_BASE,
    )
    from services.r33_monthly_lifecycle import oof_frame

    norm_manifest_path = normalize_rel_path(manifest_rel_path)
    norm_code_sha = normalize_commit_sha(code_tar_commit_sha, field_name="code_tar_commit_sha")
    norm_expected_sha = (
        normalize_commit_sha(expected_producer_source_sha, field_name="expected_producer_source_sha")
        if expected_producer_source_sha is not None
        else None
    )

    # 1. Recompute Mac sha256 for every file in outbox and match VM sha256 manifest.
    mac_sha_map, parsed_vm = verify_outbox_sha256_manifest(
        outbox_dir,
        vm_sha256_manifest,
        ignore_paths=ignore_outbox_paths,
    )
    if norm_manifest_path not in mac_sha_map:
        raise VerificationError(
            "oof_manifest_not_in_outbox",
            f"OOF manifest {norm_manifest_path!r} is missing from verified outbox files",
        )

    # 2. Point GCS shim/adapter at local outbox (+ optional read-only staged inputs for prep/manifest.json).
    read_bucket = bucket if bucket is not None else LocalOutboxBucket(
        outbox_dir,
        staged_inputs_dir=staged_inputs_dir,
    )

    # 3. Run REAL repo validator: load_verified_oof_manifest(require_formal_lineage=True, ...).
    # Pass caller's expected_producer_source_sha when supplied, else enforce against code_tar_commit_sha
    # after first checking prep SHA explicitly so each of the 4 SHA sources yields a clear error.
    try:
        raw_manifest = json.loads(read_bucket.blob(norm_manifest_path).download_as_bytes().decode("utf-8"))
    except Exception as exc:
        raise VerificationError("oof_manifest_unreadable", f"Failed to parse OOF manifest: {exc}") from exc

    prep_block = raw_manifest.get("prep_manifest") if isinstance(raw_manifest.get("prep_manifest"), dict) else {}
    prep_sha = str(prep_block.get("producer_source_sha") or "").strip().lower()
    if not is_hex40(prep_sha):
        raise VerificationError(
            "oof_prep_producer_sha_invalid",
            "prep_manifest.producer_source_sha is missing or not 40-hex",
        )
    if norm_expected_sha is not None and prep_sha != norm_expected_sha:
        raise VerificationError(
            "oof_prep_producer_sha_mismatch",
            f"prep producer_source_sha ({prep_sha}) != expected ({norm_expected_sha})",
            details={"prep_sha": prep_sha, "expected_sha": norm_expected_sha},
        )
    if norm_code_sha != prep_sha:
        raise VerificationError(
            "oof_code_tar_producer_sha_mismatch",
            f"code_tar_commit_sha ({norm_code_sha}) != prep producer_source_sha ({prep_sha})",
            details={"code_tar_commit_sha": norm_code_sha, "prep_sha": prep_sha},
        )

    with scoped_source_sha(norm_code_sha):
        try:
            manifest, _ = load_verified_oof_manifest(
                norm_manifest_path,
                bucket=read_bucket,
                require_formal_lineage=True,
                expected_producer_source_sha=prep_sha,
            )
        except Exception as exc:
            raise VerificationError(
                "oof_manifest_validation_failed",
                f"load_verified_oof_manifest rejected manifest: {exc}",
            ) from exc

    # 4. Fold completeness check (no missing/duplicate/failed folds).
    windows = manifest.get("windows") or []
    if not isinstance(windows, list) or not windows:
        raise VerificationError("oof_windows_empty", "Manifest contains no windows")

    raw_window_ids = [int(w["window_id"]) for w in windows]
    if len(set(raw_window_ids)) != len(raw_window_ids):
        raise VerificationError(
            "oof_duplicate_window_id",
            f"Duplicate window_id values in manifest: {raw_window_ids}",
        )
    sorted_window_ids = sorted(raw_window_ids)

    aggregate = manifest.get("aggregate") if isinstance(manifest.get("aggregate"), dict) else {}
    if aggregate.get("oof_cohort_ready") is not True:
        raise VerificationError("oof_cohort_not_ready", "aggregate.oof_cohort_ready is not True")
    if aggregate.get("oof_failed_folds"):
        raise VerificationError(
            "oof_failed_folds_present",
            f"Manifest reports failed folds: {aggregate.get('oof_failed_folds')}",
        )
    if int(aggregate.get("n_windows_total") or 0) != len(windows):
        raise VerificationError(
            "oof_missing_fold",
            f"aggregate.n_windows_total ({aggregate.get('n_windows_total')}) != len(windows) ({len(windows)})",
        )
    if int(aggregate.get("oof_ready_folds") or 0) != len(windows):
        raise VerificationError(
            "oof_missing_fold",
            f"aggregate.oof_ready_folds ({aggregate.get('oof_ready_folds')}) != len(windows) ({len(windows)})",
        )

    if expected_window_ids is not None:
        exp_ids = sorted(int(w) for w in expected_window_ids)
        if sorted_window_ids != exp_ids:
            raise VerificationError(
                "oof_missing_fold",
                f"Manifest window_ids {sorted_window_ids} != expected {exp_ids}",
                details={"actual": sorted_window_ids, "expected": exp_ids},
            )
    elif expected_fold_count is not None:
        exp_ids = list(range(int(expected_fold_count)))
        if sorted_window_ids != exp_ids:
            raise VerificationError(
                "oof_missing_fold",
                f"Manifest window_ids {sorted_window_ids} != expected 0..{int(expected_fold_count) - 1}",
                details={"actual": sorted_window_ids, "expected": exp_ids},
            )
    else:
        contiguous = list(range(len(windows)))
        if sorted_window_ids != contiguous:
            raise VerificationError(
                "oof_missing_fold",
                f"Non-contiguous window_ids {sorted_window_ids}; expected {contiguous}",
                details={"actual": sorted_window_ids, "expected": contiguous},
            )

    # 5. Window-level producer_source_sha check (source #2 of 4-way SHA consistency).
    for window in windows:
        fold_id = f"w{window['window_id']}"
        win_sha = str(window.get("source_producer_source_sha") or "").strip().lower()
        if not is_hex40(win_sha) or win_sha != prep_sha:
            raise VerificationError(
                "oof_window_producer_sha_mismatch",
                f"Window {fold_id} source_producer_source_sha ({win_sha!r}) != prep SHA ({prep_sha})",
                details={"fold_id": fold_id, "window_sha": win_sha, "prep_sha": prep_sha},
            )

    # 6. Run REAL repo validator: load_oof_prediction_rows (also validates prep/manifest.json & family npz).
    try:
        prediction_rows = load_oof_prediction_rows(manifest, bucket=read_bucket)
    except Exception as exc:
        raise VerificationError(
            "oof_prediction_rows_failed",
            f"load_oof_prediction_rows rejected outbox: {exc}",
        ) from exc

    if not prediction_rows:
        raise VerificationError("oof_prediction_rows_empty", "No OOF prediction rows loaded")

    # 7. Run REAL repo validator: r33_roster_selection.family_attestations.
    try:
        fam_attestations = r33_roster_selection.family_attestations(manifest, read_bucket)
    except Exception as exc:
        raise VerificationError(
            "oof_family_attestations_failed",
            f"r33_roster_selection.family_attestations failed: {exc}",
        ) from exc

    family_models = tuple(manifest["model_set"])
    expected_folds = [f"w{wid}" for wid in sorted_window_ids]
    for model_name in family_models:
        model_att = fam_attestations.get(model_name) or {}
        for fold_id in expected_folds:
            entry = model_att.get(fold_id)
            if not isinstance(entry, dict) or not entry.get("train_label_known_max"):
                raise VerificationError(
                    "oof_family_attestation_missing",
                    f"Missing train_label_known_max attestation for {model_name}:{fold_id}",
                )
            if not (str(entry["train_label_known_max"]) < str(entry.get("test_start") or "")):
                raise VerificationError(
                    "oof_family_attestation_leakage",
                    f"train_label_known_max ({entry['train_label_known_max']}) >= test_start ({entry.get('test_start')}) for {model_name}:{fold_id}",
                )

    # 8. Run REAL repo validator: r33_roster_selection.candidate_oof.
    empty_limit_up = pl.DataFrame(
        {"prediction_date": [], "symbol": []},
        schema={"prediction_date": pl.String, "symbol": pl.String},
    )
    family_df = oof_frame(prediction_rows, empty_limit_up)
    try:
        combined_oof, challenger_attest, (challenger_rows_read, challenger_rows_dropped) = (
            r33_roster_selection.candidate_oof(manifest, bucket=read_bucket, family=family_df)
        )
    except Exception as exc:
        raise VerificationError(
            "oof_candidate_oof_failed",
            f"r33_roster_selection.candidate_oof failed: {exc}",
        ) from exc

    # 9. Verify 0 challengers cancelled (no tail-cap or budget cancellations).
    if aggregate.get("cancelled_challengers"):
        raise VerificationError(
            "oof_challenger_cancelled",
            f"Aggregate reports cancelled challengers: {aggregate.get('cancelled_challengers')}",
        )

    expected_slots = (
        tuple(expected_challenger_slots)
        if expected_challenger_slots is not None
        else None
    )
    challenger_artifact_paths: list[tuple[str, str, str]] = []
    for window in windows:
        fold_id = f"w{window['window_id']}"
        if window.get("cancelled_challengers"):
            raise VerificationError(
                "oof_challenger_cancelled",
                f"Window {fold_id} reports cancelled challengers: {window.get('cancelled_challengers')}",
            )
        ch_metrics = window.get("challenger_metrics") or {}
        if expected_slots is not None:
            missing_slots = [slot for slot in expected_slots if slot not in ch_metrics]
            if missing_slots:
                raise VerificationError(
                    "oof_challenger_missing",
                    f"Window {fold_id} missing expected challenger slots: {missing_slots}",
                )
        for slot, metric in sorted(ch_metrics.items()):
            if slot in R33_RETIRED_CHALLENGER_SLOTS:
                continue
            name = R33_CHALLENGER_SLOTS.get(slot)
            if name is None:
                raise VerificationError("oof_challenger_slot_unknown", f"Unknown challenger slot {slot} in {fold_id}")
            metric = metric or {}
            status = str(metric.get("status") or "missing").strip().lower()
            reason = metric.get("reason")
            if status != "ready" or not metric.get("oof_artifact") or _is_cancel_reason(reason):
                raise VerificationError(
                    "oof_challenger_cancelled",
                    f"Challenger {name} ({slot}) not ready in {fold_id}: status={status!r}, reason={reason!r}",
                    details={"fold_id": fold_id, "slot": slot, "model": name, "status": status, "reason": reason},
                )
            challenger_artifact_paths.append((fold_id, name, normalize_rel_path(str(metric["oof_artifact"]))))

    for ch_name, fold_map in sorted(challenger_attest.items()):
        for fold_id, entry in sorted((fold_map or {}).items()):
            if entry.get("status") != "ready" or _is_cancel_reason(entry.get("reason")):
                raise VerificationError(
                    "oof_challenger_cancelled",
                    f"Challenger attestation not ready for {ch_name}:{fold_id}: {entry}",
                )
            if not entry.get("train_label_known_max") or not (
                str(entry["train_label_known_max"]) < str(entry.get("test_start") or "")
            ):
                raise VerificationError(
                    "oof_challenger_attestation_leakage",
                    f"Challenger attestation invalid for {ch_name}:{fold_id}: {entry}",
                )

    # 10. Source #3 of 4-way SHA consistency (all family & challenger npz metadata) + collect producer_runtime.
    optional_runtimes: dict[str, str | None] = {}
    if execution_meta.producer_runtime is not None:
        optional_runtimes["execution_meta"] = execution_meta.producer_runtime
    if manifest.get("producer_runtime") is not None:
        optional_runtimes["manifest"] = str(manifest.get("producer_runtime"))

    npz_runtimes: dict[str, str | None] = {}
    for window in windows:
        fold_id = f"w{window['window_id']}"
        if window.get("producer_runtime") is not None:
            optional_runtimes[f"window:{fold_id}"] = str(window.get("producer_runtime"))
        model_metrics = window.get("model_metrics") or {}
        for model_name in family_models:
            metric = model_metrics.get(model_name) or {}
            if metric.get("producer_runtime") is not None:
                optional_runtimes[f"model_metric:{fold_id}:{model_name}"] = str(metric.get("producer_runtime"))
            art_path = normalize_rel_path(str(metric["oof_artifact"]))
            if art_path not in mac_sha_map:
                raise VerificationError(
                    "oof_artifact_not_in_outbox",
                    f"Family artifact {art_path!r} is missing from verified VM outbox manifest",
                )
            meta = _load_npz_metadata(read_bucket, art_path)
            npz_sha = str(meta.get("producer_source_sha") or "").strip().lower()
            if not is_hex40(npz_sha) or npz_sha != prep_sha:
                raise VerificationError(
                    "oof_npz_producer_sha_mismatch",
                    f"Family npz {model_name}:{fold_id} producer_source_sha ({npz_sha!r}) != prep SHA ({prep_sha})",
                    details={"fold_id": fold_id, "model": model_name, "npz_sha": npz_sha, "prep_sha": prep_sha},
                )
            npz_runtimes[f"npz:{fold_id}:{model_name}"] = (
                str(meta.get("producer_runtime")).strip()
                if meta.get("producer_runtime") is not None and str(meta.get("producer_runtime")).strip()
                else None
            )

        ch_metrics = window.get("challenger_metrics") or {}
        for slot, metric in sorted(ch_metrics.items()):
            if slot in R33_RETIRED_CHALLENGER_SLOTS:
                continue
            metric = metric or {}
            if metric.get("producer_runtime") is not None:
                optional_runtimes[f"challenger_metric:{fold_id}:{slot}"] = str(metric.get("producer_runtime"))

    for fold_id, ch_name, art_path in challenger_artifact_paths:
        if art_path not in mac_sha_map:
            raise VerificationError(
                "oof_artifact_not_in_outbox",
                f"Challenger artifact {art_path!r} is missing from verified VM outbox manifest",
            )
        meta = _load_npz_metadata(read_bucket, art_path)
        npz_sha = str(meta.get("producer_source_sha") or "").strip().lower()
        if not is_hex40(npz_sha) or npz_sha != prep_sha:
            raise VerificationError(
                "oof_npz_producer_sha_mismatch",
                f"Challenger npz {ch_name}:{fold_id} producer_source_sha ({npz_sha!r}) != prep SHA ({prep_sha})",
                details={"fold_id": fold_id, "model": ch_name, "npz_sha": npz_sha, "prep_sha": prep_sha},
            )
        npz_runtimes[f"npz:{fold_id}:{ch_name}"] = (
            str(meta.get("producer_runtime")).strip()
            if meta.get("producer_runtime") is not None and str(meta.get("producer_runtime")).strip()
            else None
        )

    # If ANY npz carries producer_runtime, require ALL npz files to carry the same uniform runtime.
    any_npz_runtime = any(v is not None for v in npz_runtimes.values())
    required_runtimes: dict[str, str | None] = dict(parsed_vm.runtime_by_path)
    if any_npz_runtime:
        required_runtimes.update(npz_runtimes)
    else:
        optional_runtimes.update(npz_runtimes)

    uniform_runtime = verify_uniform_producer_runtime(
        required_observations=required_runtimes,
        optional_observations=optional_runtimes,
        expected_runtime=expected_producer_runtime,
    )

    # 11. 100% row coverage across folds, families, and challengers.
    if challenger_rows_dropped != 0:
        raise VerificationError(
            "oof_insufficient_row_coverage",
            f"Challenger OOF dropped {challenger_rows_dropped} rows unaligned with family keys",
            details={"challenger_rows_read": challenger_rows_read, "challenger_rows_dropped": challenger_rows_dropped},
        )

    # Check declared coverage fields on window metrics.
    for window in windows:
        fold_id = f"w{window['window_id']}"
        for model_name in family_models:
            metric = (window.get("model_metrics") or {}).get(model_name) or {}
            cov = metric.get("coverage")
            if cov is not None and float(cov) < 1.0 - 1e-12:
                raise VerificationError(
                    "oof_insufficient_row_coverage",
                    f"Family {model_name}:{fold_id} coverage={cov} < 1.0",
                    details={"fold_id": fold_id, "model": model_name, "coverage": float(cov)},
                )
        for slot, metric in sorted((window.get("challenger_metrics") or {}).items()):
            if slot in R33_RETIRED_CHALLENGER_SLOTS:
                continue
            cov = (metric or {}).get("coverage")
            if cov is not None and float(cov) < 1.0 - 1e-12:
                raise VerificationError(
                    "oof_insufficient_row_coverage",
                    f"Challenger {slot}:{fold_id} coverage={cov} < 1.0",
                    details={"fold_id": fold_id, "slot": slot, "coverage": float(cov)},
                )

    # Physical key-set coverage per fold.
    rows_per_family: dict[str, int] = {m: 0 for m in family_models}
    challenger_models = tuple(sorted(challenger_attest.keys()))
    rows_per_challenger: dict[str, int] = {m: 0 for m in challenger_models}

    for fold_id in expected_folds:
        fold_df = combined_oof.filter(pl.col("fold_id") == fold_id)
        reference_keys: set[tuple[str, str]] | None = None
        for model_name in family_models:
            part = fold_df.filter(pl.col("model_name") == model_name)
            n_rows = part.height
            if n_rows <= 0:
                raise VerificationError(
                    "oof_insufficient_row_coverage",
                    f"Zero rows for {model_name} in fold {fold_id}",
                )
            keys = set(zip(part["prediction_date"].to_list(), part["symbol"].to_list()))
            if len(keys) != n_rows:
                raise VerificationError(
                    "oof_duplicate_prediction_keys",
                    f"Duplicate (prediction_date, symbol) rows for {model_name} in {fold_id}",
                )
            if expected_rows_per_fold is not None and fold_id in expected_rows_per_fold:
                exp_n = int(expected_rows_per_fold[fold_id])
                if n_rows != exp_n:
                    raise VerificationError(
                        "oof_insufficient_row_coverage",
                        f"Fold {fold_id} {model_name} has {n_rows} rows, expected {exp_n}",
                        details={"fold_id": fold_id, "model": model_name, "actual": n_rows, "expected": exp_n},
                    )
            if reference_keys is None:
                reference_keys = keys
            elif keys != reference_keys:
                raise VerificationError(
                    "oof_insufficient_row_coverage",
                    f"Fold {fold_id} {model_name} key coverage mismatch ({len(keys)} vs {len(reference_keys)})",
                    details={
                        "fold_id": fold_id,
                        "model": model_name,
                        "missing_count": len(reference_keys - keys),
                        "extra_count": len(keys - reference_keys),
                    },
                )
            rows_per_family[model_name] += n_rows

        assert reference_keys is not None
        non_etf_keys = {(d, s) for (d, s) in reference_keys if not str(s).startswith("00")}
        for ch_name in challenger_models:
            part = fold_df.filter(pl.col("model_name") == ch_name)
            keys = set(zip(part["prediction_date"].to_list(), part["symbol"].to_list()))
            if len(keys) != part.height:
                raise VerificationError(
                    "oof_duplicate_prediction_keys",
                    f"Duplicate (prediction_date, symbol) rows for challenger {ch_name} in {fold_id}",
                )
            variant_info = R33_VARIANT_CHALLENGER_BASE.get(ch_name)
            expected_ch_keys = non_etf_keys if (variant_info and variant_info[1] == "noetf") else reference_keys
            if keys != expected_ch_keys:
                raise VerificationError(
                    "oof_insufficient_row_coverage",
                    f"Challenger {ch_name} in {fold_id} coverage mismatch ({len(keys)} vs {len(expected_ch_keys)})",
                    details={
                        "fold_id": fold_id,
                        "model": ch_name,
                        "missing_count": len(expected_ch_keys - keys),
                        "extra_count": len(keys - expected_ch_keys),
                    },
                )
            rows_per_challenger[ch_name] += part.height

    if expected_rows_per_family is not None:
        exp_total = int(expected_rows_per_family)
        for model_name, actual_total in rows_per_family.items():
            if actual_total != exp_total:
                raise VerificationError(
                    "oof_insufficient_row_coverage",
                    f"Total rows for {model_name} is {actual_total}, expected {exp_total}",
                    details={"model": model_name, "actual": actual_total, "expected": exp_total},
                )

    # 12. Build (and optionally write) execution_receipt.json.
    receipt = build_execution_receipt(
        run_mode="oof",
        producer_runtime=uniform_runtime,
        execution_meta=execution_meta,
        file_sha256_map=mac_sha_map,
        cohort_id=str(manifest["cohort_id"]),
        manifest_checksum=str(manifest["manifest_checksum"]),
        producer_source_sha=prep_sha,
        verification_summary={
            "manifest_path": norm_manifest_path,
            "window_ids": sorted_window_ids,
            "family_models": list(family_models),
            "challenger_models": list(challenger_models),
            "rows_per_family": rows_per_family,
            "rows_per_challenger": rows_per_challenger,
            "challengers_cancelled": 0,
            "four_way_sha_verified": True,
        },
    )
    if receipt_output_path is not None:
        write_execution_receipt(receipt, receipt_output_path)

    return VerifiedOofOutbox(
        outbox_dir=Path(outbox_dir).resolve(),
        manifest_rel_path=norm_manifest_path,
        cohort_id=str(manifest["cohort_id"]),
        manifest_checksum=str(manifest["manifest_checksum"]),
        producer_source_sha=prep_sha,
        producer_runtime=uniform_runtime,
        file_sha256_map=mac_sha_map,
        execution_receipt=receipt,
        window_ids=tuple(sorted_window_ids),
        family_models=family_models,
        challenger_models=challenger_models,
        rows_per_family=rows_per_family,
        rows_per_challenger=rows_per_challenger,
        receipt_output_path=Path(receipt_output_path).resolve() if receipt_output_path is not None else None,
    )
