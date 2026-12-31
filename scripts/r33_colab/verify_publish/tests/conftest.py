"""Shared fixtures & genuine repo-validator builders for C5 verify_publish tests.

All tests are strictly offline (ZERO network calls, ZERO real GCS access).
"""
from __future__ import annotations

import copy
import hashlib
import io
import json
import pickle
import struct
import sys
import zipfile
from pathlib import Path
from typing import Any

import numpy as np

# Ensure both repo root and ml-controller are importable.
REPO_ROOT = Path(__file__).resolve().parents[4]
CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(REPO_ROOT), str(CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from google.api_core.exceptions import PreconditionFailed

from scripts.r33_colab.verify_publish.common import (
    ExecutionMetadata,
    canonical_full_fit_execution_receipt_path,
    canonical_oof_execution_receipt_path,
    compute_request_sha256,
    sha256_bytes,
    sha256_file,
)

PRODUCER_SHA = "a" * 40
ALT_PRODUCER_SHA = "b" * 40
RUNTIME_COLAB = "colab-l4-py311"
RUNTIME_MODAL = "modal-l4-py311"
SENTINEL_BUCKET = "sentinel-secret-bucket-never-leak-9999"


def make_valid_lgbm_txt_bytes(model_name: str, version: str) -> bytes:
    return (
        f"tree\nversion=v4\nnum_class=1\nnum_tree_per_iteration=1\n"
        f"# model={model_name} version={version}\n"
    ).encode("utf-8")


def make_valid_extratrees_npz_bytes(model_name: str, version: str) -> bytes:
    buf = io.BytesIO()
    nodes = np.zeros((3, 5), dtype=np.int64)
    values = np.array([0.1, 0.2, 0.3], dtype=np.float64)
    meta = np.array(json.dumps({"model_name": model_name, "version": version, "sklearn": "1.6.1"}), dtype=str)
    np.savez_compressed(buf, nodes=nodes, values=values, meta=meta)
    return buf.getvalue()


def make_torch_like_data_pkl_bytes(
    *,
    protocol: int = 2,
    extra_globals: tuple[tuple[str, str], ...] = (),
) -> bytes:
    """Build a valid PyTorch-style `data.pkl` bytecode stream WITHOUT importing torch."""
    chunks: list[bytes] = []
    if protocol == 2:
        chunks.append(b"\x80\x02")
        # collections.OrderedDict()
        chunks.append(b"ccollections\nOrderedDict\n)R")
        # torch._utils._rebuild_tensor_v2(('storage', torch.FloatStorage, '0', 'cpu', 4), ...)
        chunks.append(b"(X\x06\x00\x00\x00weightctorch._utils\n_rebuild_tensor_v2\n")
        chunks.append(b"((X\x07\x00\x00\x00storagectorch\nFloatStorage\nX\x01\x00\x00\x000X\x03\x00\x00\x00cpuK\x04tQ")
        chunks.append(b"K\x00(K\x02K\x02t(K\x02K\x01t\x89ccollections\nOrderedDict\n)RtR")
        for idx, (mod, attr) in enumerate(extra_globals):
            key = f"extra_{idx}".encode("utf-8")
            chunks.append(b"X" + struct.pack("<I", len(key)) + key)
            chunks.append(f"c{mod}\n{attr}\n)R".encode("utf-8"))
        chunks.append(b"u.")
        return b"".join(chunks)

    # Protocol 4 with STACK_GLOBAL + MEMOIZE + BINGET
    def _su(text: str) -> bytes:
        raw = text.encode("utf-8")
        return b"\x8c" + bytes([len(raw)]) + raw

    chunks.append(b"\x80\x04")
    # Push ("collections", "OrderedDict") via STACK_GLOBAL, memoize at slots 0, 1, 2
    chunks.append(_su("collections") + b"\x94" + _su("OrderedDict") + b"\x94\x93\x94)R")
    chunks.append(b"(" + _su("weight") + _su("torch._utils") + _su("_rebuild_tensor_v2") + b"\x93")
    chunks.append(b"((" + _su("storage") + _su("torch") + _su("FloatStorage") + b"\x93" + _su("0") + _su("cpu") + b"K\x04tQ")
    chunks.append(b"K\x00(K\x02K\x02t(K\x02K\x01t\x89h\x00h\x01\x93)RtR")
    for idx, (mod, attr) in enumerate(extra_globals):
        chunks.append(_su(f"extra_{idx}") + _su(mod) + _su(attr) + b"\x93)R")
    chunks.append(b"u.")
    return b"".join(chunks)


def make_valid_pt_bytes(
    *,
    protocol: int = 2,
    extra_globals: tuple[tuple[str, str], ...] = (),
) -> bytes:
    """Build a valid PyTorch zip `.pt` archive without importing torch."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("archive/data.pkl", make_torch_like_data_pkl_bytes(protocol=protocol, extra_globals=extra_globals))
        zf.writestr("archive/version", b"3\n")
        zf.writestr("archive/byteorder", b"little")
        zf.writestr("archive/data/0", b"\x00" * 16)
    return buf.getvalue()


def make_valid_safetensors_bytes(tensor_name: str = "weight") -> bytes:
    payload = struct.pack("<4f", 1.0, 2.0, 3.0, 4.0)
    header = json.dumps({
        tensor_name: {"dtype": "F32", "shape": [2, 2], "data_offsets": [0, len(payload)]},
    }).encode("utf-8")
    return struct.pack("<Q", len(header)) + header + payload


def make_valid_nf_zip_safetensors_bytes(model_name: str, version: str) -> bytes:
    """Build a valid `nf-safetensors-v1` NF `.zip` aligned with `nf_artifact_safe._load_v1_safetensors_zip`."""
    model_class = model_name.strip().lower()
    hparams_path = "models/0/hparams.json"
    weights_path = "models/0/weights.safetensors"
    manifest = {
        "format_version": "nf-safetensors-v1",
        "neuralforecast_version": "3.0.0",
        "models": [
            {
                "index": 0,
                "alias": model_name,
                "model_class": model_class,
                "hparams_path": hparams_path,
                "weights_path": weights_path,
                "tensor_count": 1,
            }
        ],
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("manifest.json", json.dumps(manifest, sort_keys=True))
        zf.writestr("alias_to_model.json", json.dumps({model_name: model_class}, sort_keys=True))
        zf.writestr("configuration.json", json.dumps({"model": model_name, "version": version, "h": 5, "freq": "D", "_fitted": True}, sort_keys=True))
        zf.writestr(hparams_path, json.dumps({"h": 5, "input_size": 20, "loss": {"__nf_loss__": "MAE"}}, sort_keys=True))
        zf.writestr(weights_path, make_valid_safetensors_bytes())
    return buf.getvalue()


def make_valid_nf_zip_transitional_bytes(
    model_name: str,
    *,
    pkl_payload: Any = None,
    ckpt_extra_globals: tuple[tuple[str, str], ...] = (("neuralforecast.losses.pytorch", "MAE"),),
) -> bytes:
    """Build a legacy/transitional NF `.zip` (.pkl + .ckpt) for negative F1 rejection tests."""
    if pkl_payload is None:
        pkl_payload = {"alias": model_name, "h": 5, "freq": "D"}
    pkl_bytes = pickle.dumps(pkl_payload, protocol=4)
    ckpt_bytes = make_valid_pt_bytes(protocol=2, extra_globals=ckpt_extra_globals)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("alias_to_model.pkl", pkl_bytes)
        zf.writestr("configuration.pkl", pickle.dumps({"h": 5, "input_size": 20}, protocol=4))
        zf.writestr(f"{model_name.lower()}_0.ckpt", ckpt_bytes)
    return buf.getvalue()


def make_model_artifact_rel_and_bytes(model_name: str, version: str) -> tuple[str, bytes]:
    """Return canonical M7-compliant artifact filename & bytes for each model family."""
    if model_name.startswith("LightGBM"):
        return f"models/candidates/{version}/{model_name}.txt", make_valid_lgbm_txt_bytes(model_name, version)
    if model_name.startswith("ExtraTrees"):
        return f"models/candidates/{version}/{model_name}.npz", make_valid_extratrees_npz_bytes(model_name, version)
    if model_name in {"PatchTST", "iTransformer"}:
        return f"models/candidates/{version}/{model_name}.zip", make_valid_nf_zip_safetensors_bytes(model_name, version)
    return f"models/candidates/{version}/{model_name}.pt", make_valid_pt_bytes(protocol=2)


def make_exec_meta(runtime: str | None = RUNTIME_COLAB) -> ExecutionMetadata:
    return ExecutionMetadata(
        lock_sha256="1" * 64,
        code_tar_sha256="2" * 64,
        shim_sha256="3" * 64,
        elapsed_s=1234.5,
        cu_before=100.0,
        cu_after=112.25,
        producer_runtime=runtime,
    )


def make_npz_bytes(
    *,
    cohort_id: str,
    fold_id: str,
    model_name: str,
    dates: list[str],
    symbols: list[str],
    feature_semantic: str,
    imputation_semantic: str,
    target_semantic: str,
    producer_source_sha: str = PRODUCER_SHA,
    producer_runtime: str | None = RUNTIME_COLAB,
    train_label_known_max: str = "2026-06-30",
    seed: int = 0,
) -> bytes:
    n = len(dates)
    rng = np.random.default_rng(seed)
    raw_scores = rng.normal(0.0, 1.0, size=n).astype(np.float64)
    order = np.argsort(raw_scores)
    rank_scores = np.empty(n, dtype=np.float64)
    rank_scores[order] = np.linspace(0.0, 1.0, n)
    targets = rng.normal(0.005, 0.02, size=n).astype(np.float64)
    markets = np.array(["TWSE"] * n)
    label_known = np.array(["2026-08-15"] * n)

    metadata: dict[str, Any] = {
        "schema_version": "active8-oof-predictions-v2",
        "generation_mode": "purged_oof",
        "cohort_id": cohort_id,
        "fold_id": fold_id,
        "model_name": model_name,
        "target_semantic_version": target_semantic,
        "feature_semantic_version": feature_semantic,
        "feature_imputation_semantic": imputation_semantic,
        "producer_source_sha": producer_source_sha,
        "artifact_version": f"{cohort_id}:{fold_id}:{model_name}",
        "score_semantic": "same-market-same-date-average-tie-percentile-rank-v2",
        "rows": n,
        "split_metadata": {
            "train_label_known_max": train_label_known_max,
            "score_semantic_version": "same-market-same-date-average-tie-percentile-rank-v2",
            "checkpoint_selection": "best_val_ic",
        },
    }
    if producer_runtime is not None:
        metadata["producer_runtime"] = producer_runtime

    buf = io.BytesIO()
    np.savez_compressed(
        buf,
        raw_scores=raw_scores,
        rank_scores=rank_scores,
        targets=targets,
        dates=np.array(dates),
        symbols=np.array(symbols),
        markets=markets,
        label_known_dates=label_known,
        metadata=np.array(json.dumps(metadata, sort_keys=True)),
    )
    return buf.getvalue()


def _signed_manifest_checksum(doc: dict[str, Any]) -> str:
    unsigned = {k: v for k, v in doc.items() if k != "manifest_checksum"}
    return hashlib.sha256(json.dumps(unsigned, sort_keys=True, default=str).encode("utf-8")).hexdigest()


def build_oof_outbox_fixture(
    tmp_path: Path,
    *,
    cohort_id: str = "active8-oof-r33-2026-01-19-2026-11-27-tr60-te21",
    producer_sha: str = PRODUCER_SHA,
    runtime: str = RUNTIME_COLAB,
    window_ids: tuple[int, ...] = (0, 1, 2),
    challenger_slots: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Build a complete, cryptographically valid OOF outbox + staged prep manifest."""
    from services.active8_oof_cohort_materializer import (
        FEATURE_IMPUTATION_SEMANTIC_VERSION,
        TARGET_SEMANTIC_VERSION,
    )
    from services.alpha_model_roster import R33_MODELS
    from services.formal_feature_contract import FEATURE131_SEMANTIC

    outbox_dir = tmp_path / "outbox"
    staged_dir = tmp_path / "staged"
    outbox_dir.mkdir(parents=True, exist_ok=True)
    staged_dir.mkdir(parents=True, exist_ok=True)

    feature_semantic = FEATURE131_SEMANTIC
    profile_schema = "active8-release-model-profiles-v7-r33-exo131"
    prep_prefix = "universal/prep/2026-12-04"
    seq_prefix = "universal/sequence_long/2026-12-04"

    prep_manifest: dict[str, Any] = {
        "schema_version": "active8-canonical-adjusted-prep-v3",
        "status": "ready",
        "output_gcs_prefix": prep_prefix,
        "target_semantic_version": TARGET_SEMANTIC_VERSION,
        "feature_semantic_version": feature_semantic,
        "feature_imputation_semantic": FEATURE_IMPUTATION_SEMANTIC_VERSION,
        "roundtrip_cost_bps": 18.0,
        "batch_count": 2,
        "producer_source_sha": producer_sha,
        "price_capture": {
            "capture_id": "test-cap-20261204",
            "capture_manifest_path": "finlab/v4/backfill/test-cap-20261204/raw/daily_price_full_vintage/manifest.json",
            "checksums": {"close": "1" * 64},
        },
        "institutional_capture": {
            "capture_id": "test-cap-20261204",
            "capture_manifest_path": "finlab/v4/backfill/test-cap-20261204/raw/chip_diversity_full_vintage/manifest.json",
            "checksums": {"foreign_net": "2" * 64},
        },
        "global_capture": {
            "capture_id": "test-cap-20261204",
            "breadth_manifest_path": "finlab/v4/backfill/test-cap-20261204/raw/daily_price_full_vintage/training_breadth.json",
            "us_component": {
                "gcs_uri": "gs://fake-bucket/datasets/backtest_dataset/tw_market_us_features.parquet",
                "content_checksum": "sha256:" + "3" * 64,
            },
        },
    }
    prep_manifest["manifest_checksum"] = _signed_manifest_checksum(prep_manifest)
    prep_manifest_path = staged_dir / prep_prefix / "prep" / "manifest.json"
    prep_manifest_path.parent.mkdir(parents=True, exist_ok=True)
    prep_manifest_path.write_text(json.dumps(prep_manifest, sort_keys=True), encoding="utf-8")

    seq_manifest = {
        "artifact_checksum": "9" * 64,
        "contract": "sequence_records_v3",
        "target_semantic_version": TARGET_SEMANTIC_VERSION,
        "batch_count": 2,
        "batch_checksums": {"0": "7" * 64, "1": "8" * 64},
    }

    active_challengers = (
        challenger_slots
        if challenger_slots is not None
        else {"et_mkt9": "ExtraTrees_MKT9", "lgbm_noetf": "LightGBM_NOETF"}
    )

    symbols_full = ["0050", "2330", "2317", "2454"]
    vm_files: dict[str, dict[str, str]] = {}
    windows: list[dict[str, Any]] = []

    from services import r33_full_fit_epochs
    latest_wid = max(window_ids) if window_ids else 0
    epoch_challenger_aliases = set(r33_full_fit_epochs.applicable_aliases(active_challengers.values()))

    for wid in window_ids:
        fold_id = f"w{wid}"
        fold_version = f"v-oof-{cohort_id}-{fold_id}"
        dates_full = [f"2026-0{wid + 7}-01", f"2026-0{wid + 7}-02"]
        row_dates = [d for d in dates_full for _ in symbols_full]
        row_syms = [s for _ in dates_full for s in symbols_full]

        model_metrics: dict[str, Any] = {}
        window_extra: dict[str, Any] = {}
        tree_regs: dict[str, Any] = {}
        for idx, model_name in enumerate(R33_MODELS):
            art_rel = f"walk_forward/oof_cohorts/{cohort_id}/folds/{fold_id}/{model_name}.npz"
            raw = make_npz_bytes(
                cohort_id=cohort_id,
                fold_id=fold_id,
                model_name=model_name,
                dates=row_dates,
                symbols=row_syms,
                feature_semantic=feature_semantic,
                imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
                target_semantic=TARGET_SEMANTIC_VERSION,
                producer_source_sha=producer_sha,
                producer_runtime=runtime,
                train_label_known_max=f"2026-0{wid + 6}-25",
                seed=wid * 100 + idx,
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
                "coverage": 1.0,
                "oos_ic": 0.04,
            }
            slug = model_name.lower().replace("-", "_")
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
                        "producer_source_sha": producer_sha,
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
                        "checksum": pt_sha,
                        "producer_source_sha": producer_sha,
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
                        "producer_source_sha": producer_sha,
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

        challenger_metrics: dict[str, Any] = {}
        for c_idx, (slot, ch_name) in enumerate(sorted(active_challengers.items())):
            if ch_name in ("LightGBM_NOETF", "LightGBM_NOETF_CRASH"):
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
                feature_semantic=feature_semantic,
                imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
                target_semantic=TARGET_SEMANTIC_VERSION,
                producer_source_sha=producer_sha,
                producer_runtime=runtime,
                train_label_known_max=f"2026-0{wid + 6}-25",
                seed=wid * 100 + 50 + c_idx,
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
                "coverage": 1.0,
            }
            if ch_name in epoch_challenger_aliases:
                ch_slug = ch_name.lower().replace("-", "_")
                ch_meta_rel = f"universal/{ch_slug}/metadata_{fold_version}.json"
                ch_meta_bytes = json.dumps(
                    {
                        "model_name": ch_name,
                        "version": fold_version,
                        "producer_source_sha": producer_sha,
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

        windows.append(
            {
                "window_id": wid,
                "oof_fold_ready": True,
                "train_range": [f"2026-0{wid + 1}-01", f"2026-0{wid + 6}-20"],
                "test_range": [dates_full[0], dates_full[-1]],
                "source_prep_gcs_prefix": prep_prefix,
                "source_prep_manifest_checksum": prep_manifest["manifest_checksum"],
                "source_sequence_gcs_prefix": seq_prefix,
                "source_sequence_manifest_checksum": seq_manifest["artifact_checksum"],
                "source_producer_source_sha": producer_sha,
                "model_metrics": model_metrics,
                "challenger_metrics": challenger_metrics,
                **window_extra,
            }
        )

    manifest_rel = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
    manifest: dict[str, Any] = {
        "schema_version": "active8-oof-cohort-manifest-v5",
        "cohort_id": cohort_id,
        "start_date": "2026-01-19",
        "end_date": "2026-11-27",
        "train_window_days": 60,
        "test_window_days": 21,
        "generation_mode": "purged_oof",
        "status": "ready",
        "producer_runtime": runtime,
        "target_semantic_version": TARGET_SEMANTIC_VERSION,
        "score_semantic_version": "same-market-same-date-average-tie-percentile-rank-v2",
        "model_set": list(R33_MODELS),
        "model_profile_schema_version": profile_schema,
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

    manifest_file = outbox_dir / manifest_rel
    manifest_file.parent.mkdir(parents=True, exist_ok=True)
    manifest_bytes = json.dumps(manifest, sort_keys=True, indent=2).encode("utf-8")
    manifest_file.write_bytes(manifest_bytes)
    vm_files[manifest_rel] = {"sha256": sha256_bytes(manifest_bytes), "producer_runtime": runtime}

    vm_manifest = {"producer_runtime": runtime, "files": vm_files}
    oof_request: dict[str, Any] = {
        "cohort_id": cohort_id,
        "start_date": "2026-01-19",
        "end_date": "2026-11-27",
        "train_window_days": 60,
        "test_window_days": 21,
        "models": list(R33_MODELS),
        "challenger_models": sorted(active_challengers.values()),
        "model_profile_schema_version": profile_schema,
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
    oof_request_sha256 = compute_request_sha256(oof_request)
    oof_request["request_sha256"] = oof_request_sha256

    return {
        "outbox_dir": outbox_dir,
        "staged_dir": staged_dir,
        "manifest_rel_path": manifest_rel,
        "execution_receipt_rel_path": canonical_oof_execution_receipt_path(cohort_id),
        "manifest": manifest,
        "oof_request": oof_request,
        "oof_request_sha256": oof_request_sha256,
        "prep_manifest": prep_manifest,
        "vm_manifest": vm_manifest,
        "producer_sha": producer_sha,
        "runtime": runtime,
        "cohort_id": cohort_id,
        "rows_per_fold": len(symbols_full) * 2,
    }


def resign_oof_manifest(fixture: dict[str, Any], manifest: dict[str, Any]) -> None:
    """Re-sign manifest_checksum and update VM sha manifest entry after a deliberate test mutation."""
    manifest["manifest_checksum"] = _signed_manifest_checksum(manifest)
    manifest_rel = fixture["manifest_rel_path"]
    manifest_file = fixture["outbox_dir"] / manifest_rel
    raw = json.dumps(manifest, sort_keys=True, indent=2).encode("utf-8")
    manifest_file.write_bytes(raw)
    fixture["vm_manifest"]["files"][manifest_rel]["sha256"] = sha256_bytes(raw)


def build_full_fit_outbox_fixture(
    tmp_path: Path,
    *,
    cohort_id: str = "active8-oof-r33-2026-01-19-2026-11-27-tr60-te21",
    run_id: str = "universal-20261215T120000-deadbeef",
    cutoff_date: str = "2026-12-04",
    producer_sha: str = PRODUCER_SHA,
    runtime: str = RUNTIME_COLAB,
    release_models: tuple[str, ...] = ("LightGBM", "ExtraTrees", "TabM", "TimeXer", "ExtraTrees_MKT9"),
) -> dict[str, Any]:
    """Build a genuine, cryptographically valid full-fit outbox + full_fit_request.json."""
    from services.active8_release_training_contract import (
        build_model_training_config_attestation,
        build_release_training_contract,
        contract_model_profile,
    )

    outbox_dir = tmp_path / "ff_outbox"
    outbox_dir.mkdir(parents=True, exist_ok=True)

    manifest_checksum = "e" * 64
    pit_receipt_sha = "f" * 64
    pit_contract_version = "pit-vintage-contract-v2"
    profile_schema = "active8-release-model-profiles-v7-r33-exo131"
    version = f"v-r33-{cutoff_date}"

    dataset_snapshot = {
        "schema_version": "active8-oof-full-fit-prep-lineage-v2",
        "snapshot_id": f"snap-{cutoff_date}",
        "business_date": cutoff_date,
        "producer_source_sha": producer_sha,
        "manifest_checksum": "4" * 64,
        "source_manifest_checksum": manifest_checksum,
        "source_cohort_id": cohort_id,
        "feature_pool": {"artifact_checksum": "5" * 64},
        "sequence": {"manifest_checksum": "6" * 64},
    }

    contract = build_release_training_contract(
        run_date=cutoff_date,
        dataset_snapshot=dataset_snapshot,
        producer_source_sha=producer_sha,
        model_profile_schema_version=profile_schema,
        models=list(release_models),
    )

    pit_scope = {
        "point_in_time_vintage_certified": True,
        "pit_certification_sha256": pit_receipt_sha,
        "pit_contract_version": pit_contract_version,
        "signal_date_max": "2026-11-27",
        "label_known_at_max": cutoff_date,
    }

    vm_files: dict[str, dict[str, str]] = {}
    train_registrations: dict[str, Any] = {}
    lifecycle_results: dict[str, Any] = {}

    for model_name in contract["models"]:
        profile = contract_model_profile(contract, model_name)
        eff_cfg = copy.deepcopy(profile.get("required_effective_config") or {"seed": 42})
        if not eff_cfg:
            eff_cfg = {"seed": 42}
        attestation = build_model_training_config_attestation(
            contract=contract,
            model_name=model_name,
            effective_config=eff_cfg,
        )

        art_rel, art_bytes = make_model_artifact_rel_and_bytes(model_name, version)
        meta_rel = f"models/candidates/{version}/{model_name}.metadata.json"
        art_sha = sha256_bytes(art_bytes)
        art_file = outbox_dir / art_rel
        art_file.parent.mkdir(parents=True, exist_ok=True)
        art_file.write_bytes(art_bytes)
        vm_files[art_rel] = {"sha256": art_sha, "producer_runtime": runtime}

        metadata: dict[str, Any] = {
            "model_name": model_name,
            "version": version,
            "artifact_path": art_rel,
            "metadata_path": meta_rel,
            "checksum": art_sha,
            "producer_runtime": runtime,
            "model_training_config_attestation": attestation,
            "deployment_fit": {"performed": True},
        }
        if model_name in {"TimeXer", "PatchTST", "iTransformer"}:
            metadata["input_scope"] = copy.deepcopy(pit_scope)
        else:
            metadata["deployment_fit"]["input_scope"] = copy.deepcopy(pit_scope)

        meta_bytes = json.dumps(metadata, sort_keys=True, indent=2).encode("utf-8")
        meta_file = outbox_dir / meta_rel
        meta_file.write_bytes(meta_bytes)
        vm_files[meta_rel] = {"sha256": sha256_bytes(meta_bytes), "producer_runtime": runtime}

        raw_receipt = {
            "status": "registered",
            "version": version,
            "gcs_path": art_rel,
            "artifact_path": art_rel,
            "metadata_path": meta_rel,
            "checksum": art_sha,
            "metadata": metadata,
        }
        if model_name in {"TabM", "GNN", "iTransformer", "ALSTM"}:
            lifecycle_results[model_name] = raw_receipt
        else:
            train_registrations[model_name] = raw_receipt

    oof_resume = {
        "schema_version": "active8-oof-lifecycle-resume-v1",
        "cohort_id": cohort_id,
        "source_manifest_checksum": manifest_checksum,
        "knowledge_cutoff_date": cutoff_date,
    }
    terminal_payload: dict[str, Any] = {
        "run_id": run_id,
        "status": "completed",
        "candidate_version": version,
        "candidate_type": "oof_full_fit_release",
        "producer_runtime": runtime,
        "promotion_eligible_models": list(contract["models"]),
        "oof_lifecycle_resume": oof_resume,
        "stages": {
            "train": {
                "status": "ok",
                "artifact_registrations": train_registrations,
            },
            "artifact_lifecycle": {
                "status": "ok",
                "results": lifecycle_results,
            },
        },
    }

    terminal_rel = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff_date}.{run_id}.terminal.json"
    terminal_bytes = json.dumps(terminal_payload, sort_keys=True).encode("utf-8")
    terminal_file = outbox_dir / terminal_rel
    terminal_file.parent.mkdir(parents=True, exist_ok=True)
    terminal_file.write_bytes(terminal_bytes)
    vm_files[terminal_rel] = {"sha256": sha256_bytes(terminal_bytes), "producer_runtime": runtime}

    full_fit_request: dict[str, Any] = {
        "run_id": run_id,
        "cohort_id": cohort_id,
        "manifest_checksum": manifest_checksum,
        "run_date": cutoff_date,
        "oof_lifecycle_resume": oof_resume,
        "release_training_contract": contract,
        "pit_contract_version": pit_contract_version,
        "pit_certification": {
            "receipt_sha256": pit_receipt_sha,
            "receipt": {"contract_version": pit_contract_version},
        },
    }
    full_fit_request_sha256 = compute_request_sha256(full_fit_request)
    full_fit_request["request_sha256"] = full_fit_request_sha256
    vm_manifest = {"producer_runtime": runtime, "files": vm_files}
    return {
        "outbox_dir": outbox_dir,
        "terminal_rel_path": terminal_rel,
        "execution_receipt_rel_path": canonical_full_fit_execution_receipt_path(cohort_id, cutoff_date, run_id),
        "terminal_payload": terminal_payload,
        "full_fit_request": full_fit_request,
        "full_fit_request_sha256": full_fit_request_sha256,
        "vm_manifest": vm_manifest,
        "producer_sha": producer_sha,
        "runtime": runtime,
        "cohort_id": cohort_id,
        "cutoff_date": cutoff_date,
        "run_id": run_id,
        "release_models": tuple(contract["models"]),
    }


def refresh_vm_sha_for_path(outbox_dir: Path, vm_manifest: dict[str, Any], rel_path: str) -> None:
    vm_manifest["files"][rel_path]["sha256"] = sha256_file(outbox_dir / rel_path)


class FakeGcsBlob:
    """In-memory GCS blob implementing write-once `if_generation_match=0` and upload spy."""

    def __init__(self, bucket: FakeGcsBucket, name: str) -> None:
        self._bucket = bucket
        self.name = name

    def exists(self) -> bool:
        return self.name in self._bucket.store

    def download_as_bytes(self) -> bytes:
        self._bucket.read_calls.append(self.name)
        if self._bucket.fail_on_read_target == self.name:
            raise RuntimeError(f"simulated read error on gs://{self._bucket.name}/{self.name}")
        return self._bucket.store[self.name]

    def download_as_text(self) -> str:
        return self.download_as_bytes().decode("utf-8")

    def upload_from_string(self, data: bytes | str, content_type: str | None = None, if_generation_match: int | None = None) -> None:
        self._bucket.write_calls.append(
            {
                "name": self.name,
                "content_type": content_type,
                "if_generation_match": if_generation_match,
            }
        )
        if self._bucket.fail_after_n_writes is not None and len(self._bucket.upload_order) >= self._bucket.fail_after_n_writes:
            raise RuntimeError(
                f"simulated network drop for /b/{self._bucket.name}/o/{self.name}"
            )
        if if_generation_match == 0 and self.name in self._bucket.store:
            raise PreconditionFailed(f"412 object already exists in gs://{self._bucket.name}/{self.name}")
        raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        self._bucket.store[self.name] = raw
        self._bucket.upload_order.append(self.name)


class FakeGcsBucket:
    """In-memory GCS bucket with sentinel bucket name for leak testing."""

    def __init__(
        self,
        *,
        name: str = SENTINEL_BUCKET,
        store: dict[str, bytes] | None = None,
        fail_after_n_writes: int | None = None,
        fail_on_read_target: str | None = None,
    ) -> None:
        self.name = name
        self.store: dict[str, bytes] = {} if store is None else dict(store)
        self.upload_order: list[str] = []
        self.write_calls: list[dict[str, Any]] = []
        self.read_calls: list[str] = []
        self.fail_after_n_writes = fail_after_n_writes
        self.fail_on_read_target = fail_on_read_target

    def blob(self, name: str) -> FakeGcsBlob:
        return FakeGcsBlob(self, name)
