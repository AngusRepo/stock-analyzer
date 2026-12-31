"""Shared offline fixture builders for R33 Colab rehearsal gate tests (board#888).

Reuses C5 `verify_publish` fixture helpers and C4 `FakeD1Client`/`FakeBucket`.
All tests run 100% offline: ZERO VM, ZERO prod D1/KV/GCS, ZERO real Modal calls.
"""
from __future__ import annotations

import copy
from datetime import date, timedelta
import hashlib
import importlib.util
import inspect
import json
from pathlib import Path
import sys
from typing import Any, Sequence

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[4]
CONTROLLER_DIR = REPO_ROOT / "ml-controller"
SERVICE_DIR = REPO_ROOT / "ml-service"
for _p in (str(REPO_ROOT), str(CONTROLLER_DIR), str(SERVICE_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from scripts.r33_colab.poller.auth_store import derive_run_key
from scripts.r33_colab.rehearsal.common import load_live_roster, resolve_git_head_sha
from scripts.r33_colab.rehearsal.modal_ephemeral_loader import (
    V3_REQUIRED_ALIASES,
    resolve_model_type_spec,
    resolve_verified_image_id,
)
from scripts.r33_colab.runner.runner import model_slug
from scripts.r33_colab.verify_publish.common import (
    compute_request_sha256,
    sha256_bytes,
)
from scripts.r33_colab.verify_publish.tests.conftest import (
    PRODUCER_SHA,
    RUNTIME_COLAB,
    make_npz_bytes,
    make_valid_extratrees_npz_bytes,
    make_valid_lgbm_txt_bytes,
    make_valid_pt_bytes,
)

DEFAULT_TEST_LOCK_SHA256 = "1" * 64
DEFAULT_TEST_COHORT_ID = "active8-oof-v5-r33-2026-01-19-2026-11-27-tr60-te21"
DEFAULT_TEST_OOF_RUN_KEY = derive_run_key(DEFAULT_TEST_COHORT_ID, "oof", "a" * 64)
DEFAULT_TEST_FF_RUN_KEY = derive_run_key(DEFAULT_TEST_COHORT_ID, "full_fit", "b" * 64)
DEFAULT_TEST_D7_RUN_KEY = derive_run_key(DEFAULT_TEST_COHORT_ID, "full_fit", "c" * 64)
DEFAULT_TEST_RUN_KEY = DEFAULT_TEST_OOF_RUN_KEY


def live_head_sha() -> str:
    """Return the real current git HEAD SHA of the repo for F4 3-way SHA tests."""
    return resolve_git_head_sha(REPO_ROOT)


def _signed_manifest_checksum(doc: dict[str, Any]) -> str:
    unsigned = {k: v for k, v in doc.items() if k != "manifest_checksum"}
    return hashlib.sha256(json.dumps(unsigned, sort_keys=True, default=str).encode("utf-8")).hexdigest()


def write_c6_equivalence_table(
    path: Path,
    *,
    models: Sequence[str],
    lock_sha256: str = DEFAULT_TEST_LOCK_SHA256,
    grades_override: dict[str, str] | None = None,
) -> Path:
    """Write a valid C6 `r33_colab_equivalence_v1.json` table for G-B3 / G-C4 tests."""
    overrides = grades_override or {}
    entry: dict[str, str] = {"evidence": "audits/r33-colab-shadow-a-20261219/REPORT.md"}
    for m in models:
        entry[m] = overrides.get(m, "E")
    doc = {lock_sha256: entry}
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, sort_keys=True, indent=2), encoding="utf-8")
    return path


def build_rehearsal_oof_dir(
    root_dir: Path,
    *,
    cohort_id: str = "active8-oof-v5-r33-2026-01-19-2026-11-27-tr60-te21",
    producer_sha: str | None = None,
    runtime: str = RUNTIME_COLAB,
    window_ids: Sequence[int] = (0, 1, 2, 3, 4, 5, 6),
    challenger_slots: dict[str, str] | None = None,
    seed_offset: int = 0,
    shadow_prefix: str | None = None,
    run_key: str = DEFAULT_TEST_RUN_KEY,
    include_sequence_manifest: bool = False,
) -> dict[str, Any]:
    """Build a complete, cryptographically valid rehearsal input dir for G-B1 / G-B2 / G-B3 / G-B6.

    Uses runner-canonical paths (`walk_forward/oof_cohorts/<cohort>/w<id>/<slug>.npz`) so both
    C5 `verify_oof_outbox` and C3 `select_oof_resume_artifacts` work on the exact same tree.
    """
    from services.active8_oof_cohort_materializer import (
        FEATURE_IMPUTATION_SEMANTIC_VERSION,
        TARGET_SEMANTIC_VERSION,
    )
    from services.formal_feature_contract import FEATURE131_SEMANTIC, R33_PROFILE

    eff_producer_sha = producer_sha if producer_sha is not None else live_head_sha()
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
        "producer_source_sha": eff_producer_sha,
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
    if include_sequence_manifest:
        seq_file = staged_dir / seq_prefix / "manifest.json"
        seq_file.parent.mkdir(parents=True, exist_ok=True)
        seq_file.write_text(json.dumps(seq_manifest, sort_keys=True), encoding="utf-8")

    symbols_full = ["0050", "2330", "2317", "2454"]
    vm_files: dict[str, dict[str, str]] = {}
    windows: list[dict[str, Any]] = []
    base_test_start = date(2026, 4, 1)

    from services import r33_full_fit_epochs
    latest_wid = max(window_ids) if window_ids else 0
    epoch_challenger_aliases = set(r33_full_fit_epochs.applicable_aliases(active_challengers.values()))

    for wid in window_ids:
        fold_id = f"w{wid}"
        fold_version = f"v-oof-{cohort_id}-{fold_id}"
        d1 = base_test_start + timedelta(days=wid * 30)
        d2 = d1 + timedelta(days=1)
        train_start = (d1 - timedelta(days=90)).isoformat()
        train_end = (d1 - timedelta(days=10)).isoformat()
        label_known_max = (d1 - timedelta(days=5)).isoformat()
        dates_full = [d1.isoformat(), d2.isoformat()]
        row_dates = [d for d in dates_full for _ in symbols_full]
        row_syms = [s for _ in dates_full for s in symbols_full]

        model_metrics: dict[str, Any] = {}
        window_extra: dict[str, Any] = {}
        tree_regs: dict[str, Any] = {}
        for idx, model_name in enumerate(families):
            art_rel = f"walk_forward/oof_cohorts/{cohort_id}/{fold_id}/{model_slug(model_name)}.npz"
            raw = make_npz_bytes(
                cohort_id=cohort_id,
                fold_id=fold_id,
                model_name=model_name,
                dates=row_dates,
                symbols=row_syms,
                feature_semantic=FEATURE131_SEMANTIC,
                imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
                target_semantic=TARGET_SEMANTIC_VERSION,
                producer_source_sha=eff_producer_sha,
                producer_runtime=runtime,
                train_label_known_max=label_known_max,
                seed=seed_offset + wid * 100 + idx,
            )
            art_file = outbox_dir / art_rel
            art_file.parent.mkdir(parents=True, exist_ok=True)
            art_file.write_bytes(raw)
            art_sha = sha256_bytes(raw)
            vm_files[art_rel] = {"sha256": art_sha, "producer_runtime": runtime}
            metric_entry: dict[str, Any] = {
                "status": "ready",
                "oof_artifact": art_rel,
                "artifact_checksum": art_sha,
                "rows": len(row_dates),
                "coverage": 1.0,
                "oos_ic": 0.04,
            }
            slug = model_slug(model_name)
            if wid == latest_wid and model_name in ("LightGBM", "XGBoost", "ExtraTrees"):
                ext = "txt" if model_name == "LightGBM" else "npz"
                m_bytes = (
                    make_valid_lgbm_txt_bytes(model_name, fold_version)
                    if model_name == "LightGBM"
                    else make_valid_extratrees_npz_bytes(model_name, fold_version)
                )
                fm_art = f"{prep_prefix}/frozen_models/{slug}/{fold_version}.{ext}"
                fm_meta = f"{prep_prefix}/frozen_models/{slug}/metadata_{fold_version}.json"
                fm_art_file = outbox_dir / fm_art
                fm_art_file.parent.mkdir(parents=True, exist_ok=True)
                fm_art_file.write_bytes(m_bytes)
                fm_art_sha = sha256_bytes(m_bytes)
                vm_files[fm_art] = {"sha256": fm_art_sha, "producer_runtime": runtime}
                meta_bytes = json.dumps(
                    {
                        "model_name": model_name,
                        "version": fold_version,
                        "artifact_path": fm_art,
                        "artifact_checksum": f"sha256:{fm_art_sha}",
                        "producer_source_sha": eff_producer_sha,
                        "producer_runtime": runtime,
                    },
                    sort_keys=True,
                ).encode("utf-8")
                fm_meta_file = outbox_dir / fm_meta
                fm_meta_file.parent.mkdir(parents=True, exist_ok=True)
                fm_meta_file.write_bytes(meta_bytes)
                vm_files[fm_meta] = {"sha256": sha256_bytes(meta_bytes), "producer_runtime": runtime}
                tree_regs[model_name] = {
                    "status": "shadow_source",
                    "promotion_eligible": False,
                    "version": fold_version,
                    "gcs_path": fm_art,
                    "metadata_path": fm_meta,
                    "checksum": f"sha256:{fm_art_sha}",
                }
            elif wid == latest_wid and model_name in ("TabM", "GNN"):
                pt_rel = f"universal/{slug}/{fold_version}.pt"
                meta_rel = f"universal/{slug}/metadata_{fold_version}.json"
                pt_bytes = make_valid_pt_bytes()
                pt_file = outbox_dir / pt_rel
                pt_file.parent.mkdir(parents=True, exist_ok=True)
                pt_file.write_bytes(pt_bytes)
                pt_sha = sha256_bytes(pt_bytes)
                vm_files[pt_rel] = {"sha256": pt_sha, "producer_runtime": runtime}
                meta_bytes = json.dumps(
                    {
                        "model_name": model_name,
                        "version": fold_version,
                        "artifact_path": pt_rel,
                        "artifact_checksum": pt_sha,
                        "producer_source_sha": eff_producer_sha,
                        "producer_runtime": runtime,
                    },
                    sort_keys=True,
                ).encode("utf-8")
                meta_file = outbox_dir / meta_rel
                meta_file.parent.mkdir(parents=True, exist_ok=True)
                meta_file.write_bytes(meta_bytes)
                vm_files[meta_rel] = {"sha256": sha256_bytes(meta_bytes), "producer_runtime": runtime}
                window_extra[f"{model_name}_result"] = {
                    "status": "ok",
                    "version": fold_version,
                    "artifact_path": pt_rel,
                    "metadata_path": meta_rel,
                    "checksum": pt_sha,
                }
            elif model_name in ("ModernNCA", "MASTER"):
                meta_rel = f"universal/{slug}/metadata_{fold_version}.json"
                meta_bytes = json.dumps(
                    {
                        "model_name": model_name,
                        "version": fold_version,
                        "producer_source_sha": eff_producer_sha,
                        "producer_runtime": runtime,
                        "fit_report": {"mode": "fold", "window_id": wid, "median_best_epochs_trained": 7},
                        "metrics": {"median_best_epochs_trained": 7},
                    },
                    sort_keys=True,
                ).encode("utf-8")
                meta_file = outbox_dir / meta_rel
                meta_file.parent.mkdir(parents=True, exist_ok=True)
                meta_file.write_bytes(meta_bytes)
                vm_files[meta_rel] = {"sha256": sha256_bytes(meta_bytes), "producer_runtime": runtime}
                metric_entry["metadata_path"] = meta_rel
                window_extra[f"{model_name}_result"] = {
                    "status": "ok",
                    "version": fold_version,
                    "metadata_path": meta_rel,
                }
            model_metrics[model_name] = metric_entry

        if tree_regs:
            window_extra["tree_result"] = {"artifact_registrations": tree_regs}

        from services.active8_release_model_profiles import VARIANT_DATA_TRANSFORMS
        from services.alpha_model_roster import R33_VARIANT_CHALLENGER_BASE

        challenger_metrics: dict[str, Any] = {}
        for c_idx, (slot, ch_name) in enumerate(sorted(active_challengers.items())):
            variant_info = R33_VARIANT_CHALLENGER_BASE.get(ch_name)
            variant_steps = (
                tuple(s.strip() for s in str(VARIANT_DATA_TRANSFORMS.get(variant_info[1], "")).split("+") if s.strip())
                if variant_info
                else ()
            )
            if "exclude_etf" in variant_steps:
                ch_pairs = [(d, s) for d, s in zip(row_dates, row_syms) if not s.startswith("00")]
            else:
                ch_pairs = list(zip(row_dates, row_syms))
            ch_dates = [d for d, _ in ch_pairs]
            ch_syms = [s for _, s in ch_pairs]
            art_rel = f"walk_forward/oof_cohorts/{cohort_id}/{fold_id}/{model_slug(ch_name)}.npz"
            raw = make_npz_bytes(
                cohort_id=cohort_id,
                fold_id=fold_id,
                model_name=ch_name,
                dates=ch_dates,
                symbols=ch_syms,
                feature_semantic=FEATURE131_SEMANTIC,
                imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
                target_semantic=TARGET_SEMANTIC_VERSION,
                producer_source_sha=eff_producer_sha,
                producer_runtime=runtime,
                train_label_known_max=label_known_max,
                seed=seed_offset + wid * 100 + 50 + c_idx,
            )
            art_file = outbox_dir / art_rel
            art_file.parent.mkdir(parents=True, exist_ok=True)
            art_file.write_bytes(raw)
            art_sha = sha256_bytes(raw)
            vm_files[art_rel] = {"sha256": art_sha, "producer_runtime": runtime}
            ch_entry: dict[str, Any] = {
                "status": "ready",
                "model": ch_name,
                "oof_artifact": art_rel,
                "artifact_checksum": art_sha,
                "rows": len(ch_dates),
                "coverage": 1.0,
            }
            if ch_name in epoch_challenger_aliases:
                ch_slug = model_slug(ch_name)
                ch_meta_rel = f"universal/{ch_slug}/metadata_{fold_version}.json"
                ch_meta_bytes = json.dumps(
                    {
                        "model_name": ch_name,
                        "version": fold_version,
                        "producer_source_sha": eff_producer_sha,
                        "producer_runtime": runtime,
                        "fit_report": {"mode": "fold", "window_id": wid, "median_best_epochs_trained": 6},
                        "metrics": {"median_best_epochs_trained": 6},
                    },
                    sort_keys=True,
                ).encode("utf-8")
                ch_meta_file = outbox_dir / ch_meta_rel
                ch_meta_file.parent.mkdir(parents=True, exist_ok=True)
                ch_meta_file.write_bytes(ch_meta_bytes)
                vm_files[ch_meta_rel] = {"sha256": sha256_bytes(ch_meta_bytes), "producer_runtime": runtime}
                ch_entry["metadata_path"] = ch_meta_rel
            challenger_metrics[slot] = ch_entry

        windows.append({
            "window_id": wid,
            "oof_fold_ready": True,
            "train_range": [train_start, train_end],
            "test_range": [dates_full[0], dates_full[-1]],
            "source_prep_gcs_prefix": prep_prefix,
            "source_prep_manifest_checksum": prep_manifest["manifest_checksum"],
            "source_sequence_gcs_prefix": seq_prefix,
            "source_sequence_manifest_checksum": seq_manifest["artifact_checksum"],
            "source_producer_source_sha": eff_producer_sha,
            "model_metrics": model_metrics,
            "challenger_metrics": challenger_metrics,
            **window_extra,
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
        "run_key": run_key,
        "expected_request_sha256": req_sha,
        "code_tar_commit_sha": eff_producer_sha,
        "expected_producer_sha": eff_producer_sha,
        "expected_rows_per_family": expected_rows_per_family,
        "lock_sha256": DEFAULT_TEST_LOCK_SHA256,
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
        "producer_sha": eff_producer_sha,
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


def all_controller_blockers_merged(aliases: Sequence[str]) -> bool:
    """Return True iff every alias in `aliases` has its live controller metadata blocker AND
    `serving_resolver.SERVABLE_MODELS` entry merged.
    """
    from app import serving_resolver
    from services import active8_release_model_profiles as profiles
    from services import alpha_model_roster as roster

    challenger_base = getattr(roster, "R33_CHALLENGER_BASE", {})
    servable_models = getattr(serving_resolver, "SERVABLE_MODELS", frozenset())
    for alias in aliases:
        if alias not in servable_models:
            return False
        spec = resolve_model_type_spec(alias)
        if not spec.requires_controller_metadata_blocker:
            continue
        if alias == "ALSTM":
            if not hasattr(profiles, "alstm_metadata_blocker"):
                return False
        elif alias in ("ModernNCA", "ModernNCA_CHIPFUNDM"):
            if not hasattr(profiles, "modernnca_metadata_blocker"):
                return False
        elif alias in ("MASTER", "MASTER_MKT16_5D"):
            if not hasattr(profiles, "master_metadata_blocker"):
                return False
        else:
            if not hasattr(profiles, "market_challenger_metadata_blocker") or alias not in challenger_base:
                return False
    return True


def _build_step_receipts_for_transform(data_transform: str, *, rows_in: int = 200, rows_out: int = 190) -> list[dict[str, Any]]:
    steps = [s.strip() for s in data_transform.split("+") if s.strip()]
    out: list[dict[str, Any]] = []
    for step in steps:
        if step.startswith("label_horizon:"):
            horizon = int(step.split(":", 1)[1])
            out.append({
                "transform": step,
                "horizon": horizon,
                "rows_in": rows_in,
                "rows_out": rows_out,
                "label_known_date_max": "2026-12-04",
            })
        elif step.startswith("market_block:"):
            out.append({"transform": step, "arm": step.split(":", 1)[1], "rows_in": rows_in, "rows_out": rows_out})
        elif step.startswith("feature_pool:"):
            out.append({"transform": step, "pool": step.split(":", 1)[1]})
        elif step.startswith("stock_block:"):
            out.append({"transform": step, "block": step.split(":", 1)[1], "rows_in": rows_in, "rows_out": rows_out})
        else:
            out.append({"transform": step, "rows_in": rows_in, "rows_out": rows_out})
    return out


def build_real_model_metadata(
    alias: str,
    *,
    version: str = "v-r33-rehearsal-gc2",
    art_rel: str | None = None,
    meta_rel: str | None = None,
    art_sha: str | None = None,
    pit_sha: str | None = None,
    pit_ver: str | None = None,
) -> dict[str, Any]:
    """Build real model metadata using live ml-service contracts & metadata generators
    (`serving_resolver.LABEL_SCHEMA_VERSION`, `formal_feature_contract.FEATURES131`,
    `timexer_contract`, `artifact_conditioner_metadata`, `artifact_variant_metadata`,
    `arm_feature_names`, `master_channels`, `build_transform_config`) so BOTH live controller
    `*_metadata_blocker` AND live `serving_resolver._artifact_block_reason` pass cleanly (CR r5 F4 + Card #917).
    """
    from app import serving_resolver
    from app.formal_feature_contract import FEATURE131_SEMANTIC, FEATURES131, R33_PROFILE
    from app.market_conditioner import arm_feature_names, load_contract
    from app.market_conditioner_release import artifact_conditioner_metadata
    from app.timexer_contract import (
        ARCHITECTURE as TIMEXER_ARCHITECTURE,
        OFFICIAL_COMMIT as TIMEXER_OFFICIAL_COMMIT,
        SCHEMA as TIMEXER_SCHEMA,
        SCORE_SEMANTIC as TIMEXER_SCORE_SEMANTIC,
    )
    from app.variant_challengers import artifact_variant_metadata
    from scripts.r33_colab.rehearsal.modal_container_worker import _PREMERGE_VARIANT_IDENTITY
    from services.active8_release_model_profiles import VARIANT_DATA_TRANSFORMS
    from services.alpha_model_roster import R33_CHALLENGER_BASE, R33_VARIANT_CHALLENGER_BASE

    spec = resolve_model_type_spec(alias)
    slug = model_slug(alias)
    eff_art_rel = art_rel or f"universal/{slug}/{version}{spec.artifact_ext}"
    eff_meta_rel = meta_rel or f"universal/{slug}/metadata_{version}.json"
    eff_art_sha = art_sha or ("sha256:" + sha256_bytes(f"artifact:{alias}:{version}".encode("utf-8")))

    meta_doc: dict[str, Any] = {
        "model_name": alias,
        "version": version,
        "artifact_id": f"rehearsal-{alias}-{version}",
        "artifact_path": eff_art_rel,
        "metadata_path": eff_meta_rel,
        "checksum": eff_art_sha,
        "artifact_checksum": eff_art_sha,
        "target_semantic_version": serving_resolver.LABEL_SCHEMA_VERSION,
    }
    if pit_sha is not None and pit_ver is not None:
        meta_doc.update({
            "point_in_time_vintage_certified": True,
            "pit_certification_sha256": pit_sha,
            "pit_contract_version": pit_ver,
        })

    # Formal tabular feature models (`LightGBM`, `ExtraTrees`, `TabM`, `GNN`):
    # real `formal131` contract matching `serving_resolver._artifact_block_reason` -> `metadata_feature_valid`.
    if alias in serving_resolver.FORMAL_FEATURE_MODELS:
        meta_doc.update({
            "feature_semantic_version": FEATURE131_SEMANTIC,
            "feature_names": list(FEATURES131),
            "feature_count": len(FEATURES131),
            "model_training_config_attestation": {
                "model_profile_schema_version": R33_PROFILE,
            },
        })
        if alias == "GNN":
            meta_doc["graph_context"] = {
                "semantic_version": serving_resolver.FORMAL_GNN_GRAPH_SEMANTIC_VERSION,
                "top_k": 4,
                "threshold": 0.1,
            }
        return meta_doc

    # Sequence alpha models (`TimeXer`, `PatchTST`, `iTransformer`):
    # real sequence contract matching `serving_resolver._sequence_artifact_contract`.
    if alias == "TimeXer":
        meta_doc.update({
            "schema_version": f"{TIMEXER_SCHEMA}-metadata",
            "raw_score_semantic_version": TIMEXER_SCORE_SEMANTIC,
            "seq_len": int(TIMEXER_ARCHITECTURE["seq_len"]),
            "pred_len": int(TIMEXER_ARCHITECTURE["pred_len"]),
            "rank_ic_semantic_version": serving_resolver.FORMAL_RANK_IC_SEMANTIC_VERSION,
            "timexer": {
                "variant": "exo131",
                "official_commit": TIMEXER_OFFICIAL_COMMIT,
                "architecture": dict(TIMEXER_ARCHITECTURE),
                "inference_device": "cuda",
                "matmul_precision": "high",
                "feature_history_schema": FEATURE131_SEMANTIC,
                "max_exogenous_staleness_sessions": 1,
            },
        })
        return meta_doc

    if alias in ("PatchTST", "iTransformer"):
        meta_doc.update({
            "seq_len": 60,
            "pred_len": 5,
            "rank_ic_semantic_version": serving_resolver.FORMAL_RANK_IC_SEMANTIC_VERSION,
        })
        return meta_doc

    # 1. ALSTM metadata contract (`alstm_metadata_blocker`)
    if alias == "ALSTM":
        meta_doc.update({
            "artifact_schema": "torch_alstm_alpha360_v1",
            "input_contract": {"schema_version": "alstm-alpha360-input-v1", "seq_len": 60},
            "input_normalization": {
                "method": "robust_zscore_median_mad",
                "median": [0.0] * 360,
                "scale": [1.0] * 360,
                "clip": 3.0,
            },
            "price_capture": {
                "capture_id": "cap-rehearsal-alstm-v1",
                "checksums": {
                    field: "a" * 64
                    for field in ("open", "high", "low", "close", "volume", "value", "adj_open", "adj_close")
                },
            },
        })
        return meta_doc

    # 2. ModernNCA & ModernNCA_MKT16O (`modernnca_metadata_blocker`)
    if spec.base_family == "ModernNCA":
        market_arm = "mkt16o" if alias.endswith("_MKT16O") else None
        if importlib.util.find_spec("app.modernnca_family") is not None:
            from app import modernnca_family as mf

            sig = inspect.signature(mf.build_transform_config)
            if "market_arm" in sig.parameters:
                tcfg = mf.build_transform_config(use_rg=True, market_arm=market_arm)
            else:
                tcfg = mf.build_transform_config(use_rg=True)
                if market_arm:
                    tcfg = {**tcfg, "market_arm": market_arm}
        else:
            tcfg = {"use_rg": True, "pool_contract_sha256": "b" * 64}
            if market_arm:
                tcfg["market_arm"] = market_arm
        meta_doc.update({
            "artifact_schema": "torch_modernnca_v1",
            "input_contract_version": "modernnca-tabular-bank-v1",
            "transform_config": tcfg,
            "bank_sha256": "a" * 64,
            "n_seeds": 3,
        })
        if alias == "ModernNCA_MKT16O":
            tx = str(VARIANT_DATA_TRANSFORMS.get("mkt16o") or "market_block:mkt16o")
            meta_doc["variant_challenger"] = artifact_variant_metadata({
                "alias": alias,
                "model": "ModernNCA",
                "variant": "mkt16o",
                "data_transform": tx,
                "receipt": {
                    "transform": tx,
                    "rows_in": 200,
                    "rows_out": 190,
                    "step_receipts": _build_step_receipts_for_transform(tx),
                },
            })
        return meta_doc

    # 3. MASTER, MASTER_RESID3, MASTER_MKT16O, MASTER_RESID3_MKT16O (`master_metadata_blocker` + optional variant)
    if spec.base_family == "MASTER":
        if importlib.util.find_spec("app.master_family") is not None:
            from app import master_family as mmf

            channels = list(mmf.master_channels())
        else:
            channels = [f"ch_{i:02d}" for i in range(28)]
        gate_mode = "mkt16o" if alias.endswith("_MKT16O") else "mkt16"
        target_mode = "resid3" if "RESID3" in alias else "5d"
        meta_doc.update({
            "artifact_schema": "torch_master_v1",
            "input_contract_version": "master-panel28-t20-v1",
            "channels": channels,
            "seq_len": 20,
            "gate_mode": gate_mode,
            "target": target_mode,
            "n_seeds": 3,
        })
        if alias != "MASTER":
            if alias in R33_VARIANT_CHALLENGER_BASE:
                base_m, var_name = R33_VARIANT_CHALLENGER_BASE[alias]
                tx = str(VARIANT_DATA_TRANSFORMS[var_name])
            elif alias in _PREMERGE_VARIANT_IDENTITY:
                base_m, var_name, tx = _PREMERGE_VARIANT_IDENTITY[alias]
            else:
                base_m, var_name, tx = ("MASTER", "mkt16o", "market_block:mkt16o")
            meta_doc["variant_challenger"] = artifact_variant_metadata({
                "alias": alias,
                "model": base_m,
                "variant": var_name,
                "data_transform": tx,
                "receipt": {
                    "transform": tx,
                    "rows_in": 200,
                    "rows_out": 190,
                    "step_receipts": _build_step_receipts_for_transform(tx),
                },
            })
        return meta_doc

    # 4. Data-variant challengers (`artifact_variant_metadata`)
    is_variant_alias = (
        alias in R33_VARIANT_CHALLENGER_BASE
        or alias in _PREMERGE_VARIANT_IDENTITY
        or spec.release_type.startswith("variant_")
    )
    if is_variant_alias:
        if alias in R33_VARIANT_CHALLENGER_BASE:
            base_m, var_name = R33_VARIANT_CHALLENGER_BASE[alias]
            tx = str(VARIANT_DATA_TRANSFORMS[var_name])
        else:
            base_m, var_name, tx = _PREMERGE_VARIANT_IDENTITY[alias]
        step_receipts = _build_step_receipts_for_transform(tx)
        meta_doc["variant_challenger"] = artifact_variant_metadata({
            "alias": alias,
            "model": base_m,
            "variant": var_name,
            "data_transform": tx,
            "receipt": {
                "transform": tx,
                "steps": tx.split("+"),
                "rows_in": 200,
                "rows_out": 190,
                "step_receipts": step_receipts,
            },
        })
        if spec.requires_official_flow_checks:
            meta_doc["feature_names"] = [
                "f0",
                "foreign_net_5d_market_official",
                "foreign_consecutive_sell_official",
            ]
        return meta_doc

    # 5. Market-conditioner challengers (`artifact_conditioner_metadata`)
    if alias != spec.base_family:
        arm: str | None = None
        if alias in R33_CHALLENGER_BASE:
            arm = R33_CHALLENGER_BASE[alias][1]
        elif "_" in alias:
            arm = alias.rsplit("_", 1)[1].lower()
        if arm:
            arms_in_contract = load_contract().get("arms") or {}
            if arm in arms_in_contract:
                names = list(arm_feature_names(arm))
                names_sha = hashlib.sha256(json.dumps(names, separators=(",", ":")).encode("utf-8")).hexdigest()
                meta_doc["feature_names"] = names
                meta_doc["market_conditioner"] = artifact_conditioner_metadata({
                    "alias": alias,
                    "model": spec.base_family,
                    "arm": arm,
                    "receipt": {"arm": arm, "feature_names_sha256": names_sha},
                })
            else:
                mkt16_names = list(arm_feature_names("mkt16"))
                mkt16o_names = [
                    "foreign_net_5d_market_official"
                    if c == "foreign_net_5d_market"
                    else ("foreign_consecutive_sell_official" if c == "foreign_consecutive_sell" else c)
                    for c in mkt16_names
                ]
                names = [*mkt16o_names, "us_hy_proxy_chg_5d", "us_hy_proxy_chg_20d"] if arm == "mkt18o" else mkt16o_names
                names_sha = hashlib.sha256(json.dumps(names, separators=(",", ":")).encode("utf-8")).hexdigest()
                meta_doc["feature_names"] = names
                meta_doc["market_conditioner"] = {
                    "schema_version": "market-conditioner-artifact-v1",
                    "alias": alias,
                    "base_model": spec.base_family,
                    "arm": arm,
                    "release_mode": "market_conditioner_ablation_v1",
                    "feature_names": names,
                    "receipt": {"arm": arm, "feature_names_sha256": names_sha},
                }

    return meta_doc


def make_valid_v3_receipt_entry(
    alias: str,
    *,
    card_id: str = "704",
    cost_usd: float = 0.02,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    from scripts.r33_colab.rehearsal.modal_container_worker import (
        _run_controller_metadata_blocker,
        _run_serving_artifact_block_reason,
    )

    spec = resolve_model_type_spec(alias)
    image_id = resolve_verified_image_id(repo_root=REPO_ROOT)
    eff_meta = metadata if metadata is not None else build_real_model_metadata(alias)
    controller_check = _run_controller_metadata_blocker(
        alias=alias,
        base_family=spec.base_family,
        metadata=eff_meta,
    )
    serving_check = _run_serving_artifact_block_reason(
        alias=alias,
        metadata=eff_meta,
        artifact_filename=str(eff_meta.get("artifact_path") or "") or None,
        artifact_sha256=str(eff_meta.get("checksum") or "") or None,
    )
    invariants: dict[str, Any] = {
        "controller_metadata_check": controller_check,
        "serving_artifact_check": serving_check,
    }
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
        invariants["variant_metadata_verified"] = True
        if controller_check["status"] == "passed":
            invariants["master_metadata_verified"] = True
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
        "elapsed_s": 1.25,
        "gpu_type": "L4" if spec.requires_gpu else None,
        "compute_tier": "gpu_l4" if spec.requires_gpu else "cpu_2",
        "loaded_ok": True,
        "weights_only_loaded": weights_only,
        "invariants": invariants,
    }


def build_gc2_d7_fixture(
    root_dir: Path,
    *,
    aliases: Sequence[str] = V3_REQUIRED_ALIASES,
    card_id: str = "704",
    per_model_cost: float = 0.02,
    n_rows: int = 200,
    include_release_bundle: bool = True,
    live_sha: str | None = None,
    cohort_id: str = "active8-oof-v5-r33-2026-01-19-2026-11-27-tr60-te21",
    run_key: str = DEFAULT_TEST_RUN_KEY,
) -> Path:
    """Build a complete passing G-C2 / D7 fixture directory covering ALL compared aliases in receipts & PIT."""
    from services.active8_release_training_contract import (
        build_model_training_config_attestation,
        build_release_training_contract,
        contract_model_profile,
    )
    from services.alpha_model_roster import R33_SLOT_ORDER
    from services.formal_feature_contract import R33_PROFILE

    root = Path(root_dir)
    colab_dir = root / "colab_forward"
    modal_dir = root / "modal_forward"
    colab_dir.mkdir(parents=True, exist_ok=True)
    modal_dir.mkdir(parents=True, exist_ok=True)

    eff_live_sha = live_sha if live_sha is not None else live_head_sha()
    symbols = [f"{1000 + i:04d}" for i in range(n_rows)]
    (root / "serving_fixture.json").write_text(
        json.dumps({"as_of": "2026-12-04", "symbols": symbols}, sort_keys=True, indent=2),
        encoding="utf-8",
    )

    receipts: dict[str, Any] = {}
    for idx, alias in enumerate(aliases):
        payload = make_forward_json_payload(seed=100 + idx, n=n_rows)
        raw_text = json.dumps(payload, sort_keys=True)
        (colab_dir / f"{alias}.json").write_text(raw_text, encoding="utf-8")
        (modal_dir / f"{alias}.json").write_text(raw_text, encoding="utf-8")
        receipts[alias] = make_valid_v3_receipt_entry(alias, card_id=card_id, cost_usd=per_model_cost)

    total_cost = round(len(aliases) * per_model_cost, 6)
    consolidated = {
        "schema_version": "r33-colab-modal-ephemeral-receipt-v1",
        "live_sha": eff_live_sha,
        "cohort_id": cohort_id,
        "run_key": run_key,
        "ephemeral_only": True,
        "deployed": False,
        "image_id": resolve_verified_image_id(repo_root=REPO_ROOT),
        "budget_card": card_id,
        "total_cost_usd": total_cost,
        "serving_fixture_row_count": n_rows,
        "receipts": receipts,
    }
    (root / "modal_load_receipts.json").write_text(json.dumps(consolidated, sort_keys=True, indent=2), encoding="utf-8")

    if include_release_bundle:
        artifacts_dir = root / "artifacts"
        artifacts_dir.mkdir(parents=True, exist_ok=True)
        pit_sha = "e" * 64
        pit_ver = "pit-contract-v2"
        run_date = "2026-12-04"
        version = "v-r33-rehearsal-gc2"
        dataset_snapshot = {
            "schema_version": "active8-oof-full-fit-prep-lineage-v2",
            "snapshot_id": "snap-gc2-rehearsal-20261204",
            "business_date": run_date,
            "producer_source_sha": eff_live_sha,
            "manifest_checksum": "a" * 64,
            "source_manifest_checksum": "b" * 64,
            "source_cohort_id": cohort_id,
            "feature_pool": {"artifact_checksum": "c" * 64},
            "sequence": {"manifest_checksum": "d" * 64},
        }

        # Build real release_training_contract covering EVERY alias present in live R33_SLOT_ORDER
        # (fallback to ["LightGBM"] only when testing pre-12/23 D7 aliases none of which are in main R33_SLOT_ORDER yet).
        live_slot_set = set(R33_SLOT_ORDER)
        contract_models = [m for m in R33_SLOT_ORDER if m in set(aliases)]
        if not contract_models:
            contract_models = ["LightGBM"]

        contract_kwargs: dict[str, Any] = {}
        deployment_epochs_map: dict[str, dict[str, Any]] = {}
        if (
            "deployment_epochs" in inspect.signature(build_release_training_contract).parameters
            and importlib.util.find_spec("services.r33_full_fit_epochs") is not None
        ):
            from services.r33_full_fit_epochs import (
                applicable_aliases,
                max_epochs_for_alias,
                median_full_fit_epochs,
            )

            app_aliases = applicable_aliases(contract_models)
            for ep_alias in app_aliases:
                max_ep = max_epochs_for_alias(ep_alias, schema_version=R33_PROFILE)
                ep_val = min(10, max_ep)
                fold_vals = [ep_val] * 7
                deployment_epochs_map[ep_alias] = {
                    "fold_values": fold_vals,
                    "window_ids": list(range(7)),
                    "metadata_sha256": ["a" * 64] * 7,
                    "epochs": median_full_fit_epochs(fold_vals),
                }
            if deployment_epochs_map:
                contract_kwargs["deployment_epochs"] = deployment_epochs_map

        contract = build_release_training_contract(
            run_date=run_date,
            dataset_snapshot=dataset_snapshot,
            producer_source_sha=eff_live_sha,
            model_profile_schema_version=R33_PROFILE,
            models=contract_models,
            **contract_kwargs,
        )

        receipts_for_contract: dict[str, Any] = {}
        all_receipt_models = list(dict.fromkeys([*contract_models, *aliases]))
        for model_name in all_receipt_models:
            slug = model_slug(model_name)
            try:
                m_ext = resolve_model_type_spec(model_name).artifact_ext
            except Exception:
                m_ext = ".joblib"
            art_rel = f"universal/{slug}/{version}{m_ext}"
            meta_rel = f"universal/{slug}/metadata_{version}.json"
            art_bytes = f"artifact:{model_name}:{version}".encode("utf-8")
            art_sha = "sha256:" + sha256_bytes(art_bytes)

            meta_doc = build_real_model_metadata(
                model_name,
                version=version,
                art_rel=art_rel,
                meta_rel=meta_rel,
                art_sha=art_sha,
                pit_sha=pit_sha,
                pit_ver=pit_ver,
            )
            if model_name in deployment_epochs_map:
                dep_entry = deployment_epochs_map[model_name]
                meta_doc["deployment_fit"] = {"epochs": dep_entry["epochs"]}
                meta_doc["fit_report"] = {"fold_early_stop_epochs": list(dep_entry["fold_values"])}
            if model_name in contract_models:
                profile = contract_model_profile(contract, model_name)
                eff_cfg = copy.deepcopy(profile.get("required_effective_config") or {"seed": 42})
                meta_doc["model_training_config_attestation"] = build_model_training_config_attestation(
                    contract=contract,
                    model_name=model_name,
                    effective_config=eff_cfg,
                )

            dst_meta = artifacts_dir / meta_rel
            dst_meta.parent.mkdir(parents=True, exist_ok=True)
            dst_meta.write_text(json.dumps(meta_doc, sort_keys=True), encoding="utf-8")

            receipts_for_contract[model_name] = {
                "version": version,
                "artifact_path": art_rel,
                "metadata_path": meta_rel,
                "checksum": art_sha,
                "metadata": meta_doc,
            }

        bundle = {
            "release_training_contract": contract,
            "receipts": receipts_for_contract,
            "pit_receipt_sha256": pit_sha,
            "pit_contract_version": pit_ver,
        }
        (root / "release_receipts_bundle.json").write_text(json.dumps(bundle, sort_keys=True, indent=2), encoding="utf-8")

    return root


def build_shadow_b_runs_root(
    runs_root: Path,
    *,
    runs: Sequence[dict[str, Any]],
    year_month: str = "2026-12",
) -> Path:
    """Create a realistic runner-layout `runs_root/<run_key>/{run.json,session_state.json}` (with `monthly_cu`,
    `active_session: null`, `pending_session: null`, optional `cu_ledger.jsonl`) for Shadow-B CU guard tests.
    """
    root = Path(runs_root)
    root.mkdir(parents=True, exist_ok=True)
    default_ts = f"{year_month}-23T08:00:00+08:00"
    for idx, spec in enumerate(runs):
        rk = str(spec.get("run_key") or f"r33-oof-shadow-b-{idx:02d}")
        run_dir = root / rk
        run_dir.mkdir(parents=True, exist_ok=True)
        stage = spec.get("stage", "shadow_b")
        run_ym = str(spec.get("year_month") or (str(spec.get("created_at") or default_ts)[:7]))
        if spec.get("write_run_json", True):
            run_doc: dict[str, Any] = {
                "run_key": rk,
                "cohort_id": str(spec.get("cohort_id") or DEFAULT_TEST_COHORT_ID),
                "run_mode": str(spec.get("run_mode") or "oof"),
                "created_at": str(spec.get("created_at") or default_ts),
            }
            if stage is not None:
                run_doc["stage"] = stage
            (run_dir / "run.json").write_text(json.dumps(run_doc, sort_keys=True), encoding="utf-8")
        if spec.get("write_session_state", True):
            if "raw_state" in spec:
                state_doc = dict(spec["raw_state"])
            else:
                cum_val = spec["cumulative_cu"] if "cumulative_cu" in spec else 45.0
                state_doc = {
                    "run_key": rk,
                    "used_grant_ids": list(spec.get("used_grant_ids") or [f"grant-{rk}-1"]),
                    "active_session": spec.get("active_session", None),
                    "pending_session": spec.get("pending_session", None),
                    "updated_at": str(spec.get("updated_at") or default_ts),
                    "cumulative_cu": cum_val,
                }
                if stage is not None:
                    state_doc["stage"] = stage
                if "monthly_cu" in spec:
                    if spec["monthly_cu"] is not None:
                        state_doc["monthly_cu"] = spec["monthly_cu"]
                elif (
                    isinstance(cum_val, (int, float))
                    and not isinstance(cum_val, bool)
                    and cum_val >= 0.0
                    and not spec.get("omit_monthly_cu", False)
                ):
                    state_doc["monthly_cu"] = {run_ym: float(cum_val)}
                if "status" in spec:
                    state_doc["status"] = spec["status"]
            (run_dir / "session_state.json").write_text(json.dumps(state_doc, sort_keys=True), encoding="utf-8")
        if "cu_ledger_events" in spec and spec["cu_ledger_events"] is not None:
            lines = [json.dumps(ev, sort_keys=True) for ev in spec["cu_ledger_events"]]
            (run_dir / "cu_ledger.jsonl").write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
    return root
