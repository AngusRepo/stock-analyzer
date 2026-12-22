"""Shared offline fixture builders for R33 Colab rehearsal gate tests (board#888).

Reuses C5 `verify_publish` fixture helpers and C4 `FakeD1Client`/`FakeBucket`.
All tests run 100% offline: ZERO VM, ZERO prod D1/KV/GCS, ZERO real Modal calls.
"""
from __future__ import annotations

import copy
from datetime import date, timedelta
import hashlib
import json
from pathlib import Path
import sys
from typing import Any, Sequence

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[4]
CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(REPO_ROOT), str(CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from scripts.r33_colab.rehearsal.common import load_live_roster
from scripts.r33_colab.rehearsal.modal_ephemeral_loader import (
    V3_DEFAULT_18_ALIASES,
    resolve_model_type_spec,
    resolve_verified_image_id,
)
from scripts.r33_colab.verify_publish.common import (
    compute_request_sha256,
    sha256_bytes,
)
from scripts.r33_colab.verify_publish.tests.conftest import (
    PRODUCER_SHA,
    RUNTIME_COLAB,
    build_full_fit_outbox_fixture,
    make_npz_bytes,
)


def _signed_manifest_checksum(doc: dict[str, Any]) -> str:
    unsigned = {k: v for k, v in doc.items() if k != "manifest_checksum"}
    return hashlib.sha256(json.dumps(unsigned, sort_keys=True, default=str).encode("utf-8")).hexdigest()


def build_rehearsal_oof_dir(
    root_dir: Path,
    *,
    cohort_id: str = "active8-oof-v5-r33-2026-01-19-2026-11-27-tr60-te21",
    producer_sha: str = PRODUCER_SHA,
    runtime: str = RUNTIME_COLAB,
    window_ids: Sequence[int] = (0, 1, 2, 3, 4, 5, 6),
    challenger_slots: dict[str, str] | None = None,
    seed_offset: int = 0,
    shadow_prefix: str | None = None,
) -> dict[str, Any]:
    """Build a complete, cryptographically valid rehearsal input dir for G-B1 / G-B2 / G-B3 / G-B6."""
    from services.active8_oof_cohort_materializer import (
        FEATURE_IMPUTATION_SEMANTIC_VERSION,
        TARGET_SEMANTIC_VERSION,
    )
    from services.formal_feature_contract import FEATURE131_SEMANTIC, R33_PROFILE

    roster = load_live_roster(REPO_ROOT)
    families = list(roster["all_families"])
    active_challengers = (
        dict(challenger_slots)
        if challenger_slots is not None
        else dict(roster["challenger_slots"])
    )

    root = Path(root_dir)
    outbox_dir = root / "outbox"
    staged_dir = root / "staged"
    outbox_dir.mkdir(parents=True, exist_ok=True)
    staged_dir.mkdir(parents=True, exist_ok=True)

    prep_prefix = "universal/oof_forward_prep_v2/shadow-b-20261204"
    seq_prefix = "universal/sequence_long/shadow-b-20261204"

    prep_manifest: dict[str, Any] = {
        "schema_version": "active8-canonical-adjusted-prep-v3",
        "status": "ready",
        "output_gcs_prefix": prep_prefix,
        "target_semantic_version": TARGET_SEMANTIC_VERSION,
        "feature_semantic_version": FEATURE131_SEMANTIC,
        "feature_imputation_semantic": FEATURE_IMPUTATION_SEMANTIC_VERSION,
        "roundtrip_cost_bps": 18.0,
        "batch_count": 2,
        "producer_source_sha": producer_sha,
    }
    prep_manifest["manifest_checksum"] = _signed_manifest_checksum(prep_manifest)
    prep_file = staged_dir / prep_prefix / "prep" / "manifest.json"
    prep_file.parent.mkdir(parents=True, exist_ok=True)
    prep_file.write_text(json.dumps(prep_manifest, sort_keys=True), encoding="utf-8")

    seq_manifest = {
        "artifact_checksum": "9" * 64,
        "contract": "sequence_records_v3",
        "target_semantic_version": TARGET_SEMANTIC_VERSION,
        "batch_count": 2,
        "batch_checksums": {"0": "7" * 64, "1": "8" * 64},
    }

    symbols_full = ["0050", "2330", "2317", "2454"]
    vm_files: dict[str, dict[str, str]] = {}
    windows: list[dict[str, Any]] = []
    base_test_start = date(2026, 4, 1)

    for wid in window_ids:
        fold_id = f"w{wid}"
        d1 = base_test_start + timedelta(days=wid * 30)
        d2 = d1 + timedelta(days=1)
        train_start = (d1 - timedelta(days=90)).isoformat()
        train_end = (d1 - timedelta(days=10)).isoformat()
        label_known_max = (d1 - timedelta(days=5)).isoformat()
        dates_full = [d1.isoformat(), d2.isoformat()]
        row_dates = [d for d in dates_full for _ in symbols_full]
        row_syms = [s for _ in dates_full for s in symbols_full]

        model_metrics: dict[str, Any] = {}
        for idx, model_name in enumerate(families):
            art_rel = f"walk_forward/oof_cohorts/{cohort_id}/folds/{fold_id}/{model_name}.npz"
            raw = make_npz_bytes(
                cohort_id=cohort_id,
                fold_id=fold_id,
                model_name=model_name,
                dates=row_dates,
                symbols=row_syms,
                feature_semantic=FEATURE131_SEMANTIC,
                imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
                target_semantic=TARGET_SEMANTIC_VERSION,
                producer_source_sha=producer_sha,
                producer_runtime=runtime,
                train_label_known_max=label_known_max,
                seed=seed_offset + wid * 100 + idx,
            )
            art_file = outbox_dir / art_rel
            art_file.parent.mkdir(parents=True, exist_ok=True)
            art_file.write_bytes(raw)
            art_sha = sha256_bytes(raw)
            vm_files[art_rel] = {"sha256": art_sha, "producer_runtime": runtime}
            model_metrics[model_name] = {
                "status": "ready",
                "oof_artifact": art_rel,
                "artifact_checksum": art_sha,
                "rows": len(row_dates),
                "coverage": 1.0,
                "oos_ic": 0.04,
            }

        challenger_metrics: dict[str, Any] = {}
        for c_idx, (slot, ch_name) in enumerate(sorted(active_challengers.items())):
            if ch_name == "LightGBM_NOETF":
                ch_pairs = [(d, s) for d, s in zip(row_dates, row_syms) if not s.startswith("00")]
            else:
                ch_pairs = list(zip(row_dates, row_syms))
            ch_dates = [d for d, _ in ch_pairs]
            ch_syms = [s for _, s in ch_pairs]
            art_rel = f"walk_forward/oof_cohorts/{cohort_id}/folds/{fold_id}/challengers/{slot}.npz"
            raw = make_npz_bytes(
                cohort_id=cohort_id,
                fold_id=fold_id,
                model_name=ch_name,
                dates=ch_dates,
                symbols=ch_syms,
                feature_semantic=FEATURE131_SEMANTIC,
                imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
                target_semantic=TARGET_SEMANTIC_VERSION,
                producer_source_sha=producer_sha,
                producer_runtime=runtime,
                train_label_known_max=label_known_max,
                seed=seed_offset + wid * 100 + 50 + c_idx,
            )
            art_file = outbox_dir / art_rel
            art_file.parent.mkdir(parents=True, exist_ok=True)
            art_file.write_bytes(raw)
            art_sha = sha256_bytes(raw)
            vm_files[art_rel] = {"sha256": art_sha, "producer_runtime": runtime}
            challenger_metrics[slot] = {
                "status": "ready",
                "model": ch_name,
                "oof_artifact": art_rel,
                "artifact_checksum": art_sha,
                "rows": len(ch_dates),
                "coverage": 1.0,
            }

        windows.append({
            "window_id": wid,
            "oof_fold_ready": True,
            "train_range": [train_start, train_end],
            "test_range": [dates_full[0], dates_full[-1]],
            "source_prep_gcs_prefix": prep_prefix,
            "source_prep_manifest_checksum": prep_manifest["manifest_checksum"],
            "source_sequence_gcs_prefix": seq_prefix,
            "source_sequence_manifest_checksum": seq_manifest["artifact_checksum"],
            "source_producer_source_sha": producer_sha,
            "model_metrics": model_metrics,
            "challenger_metrics": challenger_metrics,
        })

    manifest_end_date = windows[-1]["test_range"][1]
    manifest_rel = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
    manifest: dict[str, Any] = {
        "schema_version": "active8-oof-cohort-manifest-v5",
        "cohort_id": cohort_id,
        "start_date": windows[0]["train_range"][0],
        "end_date": manifest_end_date,
        "train_window_days": 60,
        "test_window_days": 21,
        "generation_mode": "purged_oof",
        "status": "ready",
        "producer_runtime": runtime,
        "target_semantic_version": TARGET_SEMANTIC_VERSION,
        "score_semantic_version": "same-market-same-date-average-tie-percentile-rank-v2",
        "model_set": families,
        "model_profile_schema_version": R33_PROFILE,
        "prep_gcs_prefix": prep_prefix,
        "prep_manifest": copy.deepcopy(prep_manifest),
        "sequence_gcs_prefix": seq_prefix,
        "sequence_batch_count": 2,
        "sequence_manifest": seq_manifest,
        "windows": windows,
        "aggregate": {
            "n_windows_total": len(windows),
            "n_windows_errored": 0,
            "oof_ready_folds": len(windows),
            "oof_failed_folds": [],
            "oof_cohort_ready": True,
        },
    }
    manifest["manifest_checksum"] = _signed_manifest_checksum(manifest)
    manifest_bytes = json.dumps(manifest, sort_keys=True, indent=2).encode("utf-8")
    manifest_file = outbox_dir / manifest_rel
    manifest_file.parent.mkdir(parents=True, exist_ok=True)
    manifest_file.write_bytes(manifest_bytes)
    vm_files[manifest_rel] = {"sha256": sha256_bytes(manifest_bytes), "producer_runtime": runtime}

    vm_manifest = {"producer_runtime": runtime, "files": vm_files}
    oof_request: dict[str, Any] = {
        "cohort_id": cohort_id,
        "start_date": manifest["start_date"],
        "end_date": manifest_end_date,
        "train_window_days": 60,
        "test_window_days": 21,
        "models": families,
        "challenger_models": sorted(active_challengers.values()),
        "model_profile_schema_version": R33_PROFILE,
        "prep_gcs_prefix": prep_prefix,
        "sequence_gcs_prefix": seq_prefix,
        "windows": [
            {
                "window_id": w["window_id"],
                "train_start": w["train_range"][0],
                "train_end": w["train_range"][1],
                "test_start": w["test_range"][0],
                "test_end": w["test_range"][1],
            }
            for w in windows
        ],
    }
    req_sha = compute_request_sha256(oof_request)
    oof_request["request_sha256"] = req_sha

    rows_per_fold = len(symbols_full) * 2
    expected_rows_per_family = rows_per_fold * len(windows)
    run_meta = {
        "expected_request_sha256": req_sha,
        "code_tar_commit_sha": producer_sha,
        "expected_producer_sha": producer_sha,
        "expected_rows_per_family": expected_rows_per_family,
        "lock_sha256": "1" * 64,
        "code_tar_sha256": "2" * 64,
        "shim_sha256": "3" * 64,
        "elapsed_s": 1200.0,
        "cu_before": 200.0,
        "cu_after": 212.5,
        "producer_runtime": runtime,
        "shadow_prefix": shadow_prefix,
        "wall_clock_by_config": {"LightGBM": 42.0, "TimeXer": 3600.0},
    }

    (root / "oof_request.json").write_text(json.dumps(oof_request, sort_keys=True, indent=2), encoding="utf-8")
    (root / "vm_sha256_manifest.json").write_text(json.dumps(vm_manifest, sort_keys=True, indent=2), encoding="utf-8")
    (root / "run_meta.json").write_text(json.dumps(run_meta, sort_keys=True, indent=2), encoding="utf-8")

    return {
        "root": root,
        "outbox_dir": outbox_dir,
        "staged_dir": staged_dir,
        "manifest_rel_path": manifest_rel,
        "manifest": manifest,
        "oof_request": oof_request,
        "vm_manifest": vm_manifest,
        "run_meta": run_meta,
        "cohort_id": cohort_id,
        "end_date": manifest_end_date,
        "expected_rows_per_family": expected_rows_per_family,
        "total_family_rows": expected_rows_per_family * len(families),
        "families": families,
        "challengers": sorted(active_challengers.values()),
    }


def make_forward_json_payload(seed: int = 0, n: int = 200, *, perturb: float = 0.0) -> dict[str, Any]:
    rng = np.random.default_rng(seed)
    raw = rng.normal(0.0, 1.0, size=n).astype(np.float64) + perturb
    order = np.argsort(raw)
    rank = np.empty(n, dtype=np.float64)
    rank[order] = np.linspace(0.0, 1.0, n)
    dates = ["2026-12-04"] * n
    symbols = [f"{1000 + i:04d}" for i in range(n)]
    return {
        "dates": dates,
        "symbols": symbols,
        "raw_scores": raw.tolist(),
        "rank_scores": rank.tolist(),
    }


def make_valid_v3_receipt_entry(alias: str, *, card_id: str = "704", cost_usd: float = 0.02) -> dict[str, Any]:
    spec = resolve_model_type_spec(alias)
    image_id = resolve_verified_image_id(repo_root=REPO_ROOT)
    invariants: dict[str, Any] = {}
    weights_only = None

    if spec.requires_modernnca_checks:
        weights_only = True
        invariants.update({
            "bank_rows": 8192,
            "bank_sha256": "a" * 64,
            "weights_only_loaded": True,
            "rg_universe_complete": True,
        })
    if spec.requires_master_checks:
        invariants.update({
            "artifact_schema": "torch_master_v1",
            "panel_contract": "master-panel28-t20-v1",
            "history_sessions": 20,
        })
    if spec.requires_master_resid3_checks:
        invariants.update({
            "variant_metadata_verified": True,
            "master_metadata_verified": True,
        })
    if spec.requires_rg_transform_checks:
        invariants.update({
            "transform_receipt_verified": True,
            "rg_universe_complete": True,
        })
    if spec.requires_h20_checks:
        invariants.update({
            "label_horizon_days": 20,
            "label_known_dates_verified": True,
        })
    if spec.requires_official_flow_checks:
        invariants.update({
            "official_flow_block_present": True,
            "feature_count": spec.expected_feature_count or 145,
        })

    return {
        "alias": alias,
        "v3_row": spec.v3_row,
        "release_type": spec.release_type,
        "image_id": image_id,
        "ephemeral_only": True,
        "deployed": False,
        "budget_card": card_id,
        "cost_usd": cost_usd,
        "loaded_ok": True,
        "weights_only_loaded": weights_only,
        "invariants": invariants,
    }


def build_gc2_d7_fixture(
    root_dir: Path,
    *,
    aliases: Sequence[str] = V3_DEFAULT_18_ALIASES,
    card_id: str = "704",
    per_model_cost: float = 0.02,
    include_release_bundle: bool = True,
) -> Path:
    """Build a complete passing G-C2 / D7 fixture directory including valid release receipts & PIT binding."""
    root = Path(root_dir)
    colab_dir = root / "colab_forward"
    modal_dir = root / "modal_forward"
    colab_dir.mkdir(parents=True, exist_ok=True)
    modal_dir.mkdir(parents=True, exist_ok=True)

    receipts: dict[str, Any] = {}
    for idx, alias in enumerate(aliases):
        payload = make_forward_json_payload(seed=100 + idx)
        raw_text = json.dumps(payload, sort_keys=True)
        (colab_dir / f"{alias}.json").write_text(raw_text, encoding="utf-8")
        (modal_dir / f"{alias}.json").write_text(raw_text, encoding="utf-8")
        receipts[alias] = make_valid_v3_receipt_entry(alias, card_id=card_id, cost_usd=per_model_cost)

    total_cost = round(len(aliases) * per_model_cost, 6)
    consolidated = {
        "schema_version": "r33-colab-modal-ephemeral-receipt-v1",
        "ephemeral_only": True,
        "deployed": False,
        "image_id": resolve_verified_image_id(repo_root=REPO_ROOT),
        "budget_card": card_id,
        "total_cost_usd": total_cost,
        "receipts": receipts,
    }
    (root / "modal_load_receipts.json").write_text(json.dumps(consolidated, sort_keys=True, indent=2), encoding="utf-8")

    if include_release_bundle:
        ff_tmp = root / "_ff_src"
        ff = build_full_fit_outbox_fixture(ff_tmp)
        artifacts_dir = root / "artifacts"
        artifacts_dir.mkdir(parents=True, exist_ok=True)
        # Copy artifact metadata files into artifacts/ for PIT binding checks.
        ff_outbox = ff["outbox_dir"]
        terminal_payload = ff["terminal_payload"]
        train_regs = dict(terminal_payload["stages"]["train"]["artifact_registrations"])
        train_regs.update(terminal_payload["stages"]["artifact_lifecycle"]["results"])
        receipts_for_contract: dict[str, Any] = {}
        for model_name, reg in train_regs.items():
            meta_rel = reg["metadata_path"]
            src_meta = ff_outbox / meta_rel
            dst_meta = artifacts_dir / meta_rel
            dst_meta.parent.mkdir(parents=True, exist_ok=True)
            dst_meta.write_bytes(src_meta.read_bytes())
            receipts_for_contract[model_name] = {
                **reg,
                "metadata": json.loads(src_meta.read_text(encoding="utf-8")),
            }

        pit_cert = ff["full_fit_request"]["pit_certification"]
        bundle = {
            "release_training_contract": ff["full_fit_request"]["release_training_contract"],
            "receipts": receipts_for_contract,
            "pit_receipt_sha256": pit_cert["receipt_sha256"],
            "pit_contract_version": pit_cert["receipt"]["contract_version"],
        }
        (root / "release_receipts_bundle.json").write_text(json.dumps(bundle, sort_keys=True, indent=2), encoding="utf-8")

    return root
