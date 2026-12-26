"""Formal ALSTM training: walk-forward fold OOF and deployment full fit (Wei 2026-12-06).

Inputs are the sealed prep only: batch_*.npz row keys (dates, symbols, markets, target_returns,
label_known_dates; checksums from prep/manifest.json output_checksums) and the prep's price capture
(manifest price_capture: the same eight daily_price_full_vintage parquets the prep read, sha256 per
field). Numerics live in app.alstm_family.
"""
from __future__ import annotations

import hashlib
import io
import json
import math
import time
from datetime import datetime, timezone
from typing import Any, Callable

import numpy as np

from . import alstm_family as fam
from .alstm_family import MODEL_NAME

ROW_KEYS = ("dates", "symbols", "markets", "target_returns", "label_known_dates")
ARTIFACT_FOLDER = "alstm"
DEFAULT_SEED = 0


def _version() -> str:
    return "v" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def load_prep(read_bytes: Callable[[str], bytes], prep_prefix: str, batch_count: int | None = None) -> tuple[dict, dict, str]:
    """(rows, manifest, manifest_checksum): every batch in manifest order, checksum-verified, concatenated
    in batch order with float64 target_returns (the research build_data row order)."""
    prefix = str(prep_prefix or "").strip().rstrip("/")
    manifest_raw = read_bytes(f"{prefix}/prep/manifest.json")
    manifest = json.loads(manifest_raw.decode("utf-8").lstrip("﻿"))
    unsigned = {k: v for k, v in manifest.items() if k != "manifest_checksum"}
    checksum = hashlib.sha256(json.dumps(unsigned, sort_keys=True).encode("utf-8")).hexdigest()
    if manifest.get("manifest_checksum") != checksum or manifest.get("status") != "ready":
        raise ValueError("alstm_prep_manifest_invalid")
    batch_rows = [int(v) for v in (manifest.get("batch_rows") or [])]
    if not batch_rows or (batch_count is not None and int(batch_count) != len(batch_rows)):
        raise ValueError("alstm_prep_batch_inventory_invalid")
    output_checksums = manifest.get("output_checksums") or {}
    parts: dict[str, list] = {k: [] for k in ROW_KEYS}
    for i, expected_rows in enumerate(batch_rows):
        path = f"{prefix}/prep/batch_{i}.npz"
        raw = read_bytes(path)
        if _sha(raw) != str(output_checksums.get(path) or ""):
            raise ValueError(f"alstm_prep_batch_checksum_mismatch:{path}")
        with np.load(io.BytesIO(raw), allow_pickle=True) as z:
            batch = {k: np.asarray(z[k]).reshape(-1) for k in ROW_KEYS}
        if any(len(v) != expected_rows for v in batch.values()):
            raise ValueError(f"alstm_prep_batch_rows_mismatch:{path}")
        for k in ROW_KEYS:
            parts[k].append(batch[k])
    rows = {k: np.concatenate(v) for k, v in parts.items()}
    for k in ("dates", "symbols", "markets", "label_known_dates"):
        rows[k] = rows[k].astype(str)
    rows["target_returns"] = rows["target_returns"].astype(np.float64)
    return rows, manifest, checksum


def build_inputs(read_bytes: Callable[[str], bytes], prep_prefix: str, batch_count: int | None = None) -> dict:
    """Panel, row positions, global rank target and the usable-row mask (research build_data)."""
    from .target_rank_scope import recompute_global_cross_sectional_rank

    rows, manifest, manifest_checksum = load_prep(read_bytes, prep_prefix, batch_count)
    capture = manifest.get("price_capture") or {}
    panel_dates, panel_symbols, fields, capture_receipt = fam.read_capture_wide(read_bytes, capture)
    capture_max = str(capture.get("date_max") or "")[:10]
    if capture_max and capture_max != capture_receipt["date_range"][1]:
        raise ValueError("alstm_price_capture_date_max_mismatch")
    panel = fam.build_panel(fields)
    del fields
    rank = recompute_global_cross_sectional_rank(rows["target_returns"], rows["dates"], rows["markets"])
    si, pos, mapped = fam.map_rows(panel_dates, panel_symbols, rows["dates"], rows["symbols"])
    close_t = fam.signal_close(panel, si, pos, mapped)
    usable = (mapped & np.isfinite(close_t) & (close_t > 0) & np.isfinite(rank)
              & np.isfinite(rows["target_returns"]))
    # PIT: a window is panel[pos-59 .. pos]; its last session is the row's own signal date.
    if (np.asarray(panel_dates)[pos[usable] - fam.PAD] != rows["dates"][usable]).any():
        raise ValueError("alstm_window_signal_date_mismatch")
    return {
        "rows": rows, "rank": rank, "y": fam.training_target(rank), "panel": panel,
        "sym": si.astype(np.int64), "pos": pos.astype(np.int64), "usable": usable,
        "manifest": manifest, "manifest_checksum": manifest_checksum,
        "capture": capture_receipt,
        "data_receipt": {"rows": int(len(rank)), "mapped": int(mapped.sum()), "usable": int(usable.sum()),
                         "unmapped_symbol": int((si < 0).sum()), "unmapped_date": int((pos < 0).sum())},
    }


def fold_indices(inputs: dict, payload: dict) -> tuple[np.ndarray, np.ndarray, np.ndarray, dict, dict]:
    """(inner, valid, test, split_meta, inner_valid_meta) as row indices of inputs['rows']."""
    from .purged_cv import purged_explicit_walk_forward_indices

    usable = np.flatnonzero(inputs["usable"])
    rows = inputs["rows"]
    train_u, test_u, split_meta = purged_explicit_walk_forward_indices(
        rows["dates"][usable],
        train_start=str(payload["train_start"]), train_end=str(payload["train_end"]),
        test_start=str(payload["test_start"]), test_end=str(payload["test_end"]),
        label_horizon_days=int(payload.get("label_horizon_days") or 5),
        label_known_dates=rows["label_known_dates"][usable],
    )
    train, test = usable[train_u], usable[test_u]
    inner, valid, iv_meta = fam.fold_inner_valid(rows["dates"], rows["label_known_dates"], train)
    split_meta = {**split_meta, "train_range": split_meta["effective_train_range"],
                  "validation_range": split_meta["test_range"], "early_stop_split": iv_meta}
    return inner, valid, test, split_meta, iv_meta


def _date_fold_metrics(dates, pred, y_actual):
    from .tabm_training import _date_fold_metrics as metrics
    return metrics(dates, pred, y_actual)


def _device(payload: dict, research_device=None):
    import torch
    if research_device is not None:
        return torch.device(research_device)
    requested = str(payload.get("device") or "").strip().lower()
    if requested == "cpu":
        return torch.device("cpu")
    if requested == "cuda" and not torch.cuda.is_available():
        # A CPU fold is 10x slower and would run the cohort past the orchestrator limit; fail now instead.
        raise RuntimeError("alstm_cuda_requested_but_unavailable")
    return torch.device("cuda" if torch.cuda.is_available() else "cpu")


def _json_native_clone(obj: Any) -> Any:
    def _default(value: Any) -> Any:
        if isinstance(value, np.integer):
            return int(value)
        if isinstance(value, np.floating):
            return float(value)
        if isinstance(value, np.bool_):
            return bool(value)
        if isinstance(value, np.ndarray):
            return value.tolist()
        raise TypeError(f"Unsupported non-JSON type in checkpoint metadata: {type(value).__name__}")

    return json.loads(json.dumps(obj, ensure_ascii=False, default=_default))


def _save_artifact(*, bucket, model, norm_stats: dict, version: str, metadata: dict) -> dict:
    import torch

    artifact_path = f"universal/{ARTIFACT_FOLDER}/{version}.pt"
    metadata_path = f"universal/{ARTIFACT_FOLDER}/metadata_{version}.json"
    clean_metadata = _json_native_clone(metadata)
    buf = io.BytesIO()
    torch.save({
        "state_dict": model.state_dict(),
        "architecture": _json_native_clone(metadata["architecture"]),
        "input_normalization": _json_native_clone(norm_stats),
        "metadata": clean_metadata,
    }, buf)
    raw = buf.getvalue()
    checksum = "sha256:" + _sha(raw)
    bucket.blob(artifact_path).upload_from_string(raw, content_type="application/octet-stream")
    metadata = {**clean_metadata, "checksum": checksum, "artifact_path": artifact_path, "metadata_path": metadata_path}
    bucket.blob(metadata_path).upload_from_string(json.dumps(metadata, ensure_ascii=False, indent=2, sort_keys=True),
                                                  content_type="application/json")
    return {"artifact_path": artifact_path, "metadata_path": metadata_path, "checksum": checksum, "metadata": metadata}


def train_alstm_universal(payload: dict | None = None, *, bucket=None, research_device=None,
                          read_bytes: Callable[[str], bytes] | None = None, save: bool = True) -> dict[str, Any]:
    """Fold (generation_mode purged_oof with explicit ranges) or deployment full fit
    (deployment_refit.requested). `read_bytes`/`save=False` serve the local parity check only."""
    from .deployment_refit import requested, validate_full_history
    from .formal_feature_contract import payload_semantic
    from .full_fit_scope import bounds, row_mask
    from .model_validation import build_model_cpcv_evidence
    from .prep_lineage import attach_prep_lineage_aliases, collect_prep_lineage
    from .research_benchmarks.common import direction_accuracy, rank_ic
    from .sequence_training import SEQUENCE_RETURN_SEMANTIC_VERSION
    from .target_rank_scope import GLOBAL_CROSS_SECTIONAL_RANK_VERSION
    from .training_policy import (build_model_feature_policy_metadata, build_model_training_config_attestation,
                                  validate_release_training_dataset_binding)
    from .training_reproducibility import configure_training_reproducibility

    payload = dict(payload or {})
    t0 = time.time()
    full_fit = requested(payload)
    generation_mode = str(payload.get("generation_mode") or "native").strip().lower()
    explicit = all(payload.get(k) for k in ("train_start", "train_end", "test_start", "test_end"))
    if not full_fit and not (explicit and generation_mode == "purged_oof"):
        raise ValueError("alstm_requires_purged_oof_fold_or_full_fit")
    if payload.get("release_training_contract") is not None:
        validate_release_training_dataset_binding(payload["release_training_contract"], payload.get("dataset_snapshot"))
    feature_semantic = payload_semantic(payload)
    if bucket is None and (read_bytes is None or save):
        from .model_store import _get_bucket
        bucket = _get_bucket()
        if bucket is None:
            raise RuntimeError("GCS bucket not available")
    if read_bytes is None:
        def read_bytes(path: str) -> bytes:
            return bucket.blob(path).download_as_bytes()
    gcs_prefix = str(payload.get("gcs_prefix") or (payload.get("data_slice") or {}).get("gcs_prefix") or "universal").strip().rstrip("/")
    version = str(payload.get("output_model_version") or payload.get("version") or _version())
    config = {**fam.DEFAULT_CONFIG, **{k: payload[k] for k in ("n_epochs", "early_stop", "full_fit_epochs") if payload.get(k) is not None}}
    seed = int(payload["seed"]) if payload.get("seed") is not None else DEFAULT_SEED
    threads = payload.get("torch_threads")
    if threads:
        import torch
        torch.set_num_threads(int(threads))
    reproducibility = configure_training_reproducibility(seed)
    device = _device(payload, research_device)
    log_lines: list[dict] = []

    def log(record: dict) -> None:
        record = {**record, "elapsed_s": round(time.time() - t0, 1)}
        log_lines.append(record)
        print(f"[ALSTMTrain] {json.dumps(record)}", flush=True)

    inputs = build_inputs(read_bytes, gcs_prefix, payload.get("batch_count"))
    rows = inputs["rows"]
    stage_timings = {"load_s": round(time.time() - t0, 3)}
    log({"event": "data", **inputs["data_receipt"], "device": str(device)})

    deployment_fit = None
    if full_fit:
        scope = row_mask(payload, rows["dates"], rows["label_known_dates"])
        fit_rows = np.flatnonzero(inputs["usable"] & scope)
        deployment_fit = validate_full_history(signal_dates=rows["dates"][fit_rows],
                                               label_known_dates=rows["label_known_dates"][fit_rows],
                                               cutoff=payload.get("as_of_date") or payload.get("run_date"))
        deployment_fit["input_scope"] = bounds(payload)
        t1 = time.time()
        model, win, fit_report = fam.train_full(inputs["panel"], inputs["sym"], inputs["pos"], inputs["y"], fit_rows,
                                                seed=seed, config=config, device=device, log=log)
        stage_timings["full_fit_s"] = round(time.time() - t1, 3)
        deployment_fit.update(performed=True, epochs=fit_report["epochs_run"],
                              loss_history=[h["train_loss"] for h in fit_report["history"]],
                              validation_split=None)
        split_meta, test_rows, pred, metrics, model_cpcv = None, np.zeros(0, dtype=np.int64), np.zeros(0), {}, None
        sample_count = int(len(fit_rows))
    else:
        inner, valid, test_rows, split_meta, iv_meta = fold_indices(inputs, payload)
        log({"event": "split", "inner": int(len(inner)), "valid": int(len(valid)), "test": int(len(test_rows)),
             "valid_start": iv_meta["valid_start"]})
        t1 = time.time()
        model, win, fit_report = fam.train_fold(inputs["panel"], inputs["sym"], inputs["pos"], inputs["y"], inner, valid,
                                                seed=seed, config=config, device=device, log=log)
        stage_timings["fold_fit_s"] = round(time.time() - t1, 3)
        t1 = time.time()
        pred = fam.predict(model, win, test_rows, int(config["predict_batch_size"])).astype(np.float64)
        y_test = np.clip(inputs["rank"][test_rows].astype(np.float32), 0.0, 1.0)
        fold_metrics = _date_fold_metrics(rows["dates"][test_rows], pred, y_test)
        model_cpcv = build_model_cpcv_evidence(model=MODEL_NAME, fold_metrics=fold_metrics,
                                               policy=payload.get("model_cpcv_policy") or None,
                                               family="learned_sequence", coverage_mode="date_symbol_panel")
        metrics = {
            "oos_ic": round(float(rank_ic(pred, y_test)), 6) if len(pred) else None,
            "direction_accuracy": round(float(direction_accuracy(pred, y_test - 0.5)), 6) if len(pred) else None,
            "samples": int(len(test_rows)), "pred_std": round(float(np.std(pred)), 6) if len(pred) else None,
            "best_epoch": fit_report["best_epoch"], "epochs_run": fit_report["epochs_run"],
            "best_valid_mse": fit_report["best_valid_mse"], "stop_reason": fit_report["stop_reason"],
            "model_cpcv_decision": model_cpcv.get("decision"),
        }
        stage_timings["predict_s"] = round(time.time() - t1, 3)
        sample_count = int(len(inner))

    norm_stats = win.norm_stats()
    training_params = {**config, "seed": seed, "device": str(device), "reproducibility": reproducibility,
                       "torch_threads": int(threads) if threads else None}
    attestation = build_model_training_config_attestation(MODEL_NAME, payload, {
        **{k: v for k, v in training_params.items() if k != "torch_threads"},
        "input_contract": fam.INPUT_CONTRACT,
        "validation_split": split_meta,
        "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
    })
    fit_rows_for_lineage = rows["dates"][np.flatnonzero(inputs["usable"])]
    prep_lineage = (collect_prep_lineage(bucket, gcs_prefix=gcs_prefix, batch_count=len(inputs["manifest"]["batch_rows"]),
                                         feature_names=[], rows=int(inputs["usable"].sum()), dates=fit_rows_for_lineage)
                    if bucket is not None else {"gcs_prefix": gcs_prefix, "local": True})
    metadata = attach_prep_lineage_aliases({
        "schema_version": "alstm_formal_artifact_v1",
        "artifact_schema": fam.ARTIFACT_SCHEMA,
        "version": version,
        "model_name": MODEL_NAME,
        "model_type": "learned_sequence_alstm",
        "family": "learned_sequence",
        "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
        "feature_semantic_version": feature_semantic,
        "target_rank_scope": GLOBAL_CROSS_SECTIONAL_RANK_VERSION,
        "training_target": config["target"],
        "trained_at": datetime.now(timezone.utc).isoformat(),
        "input_contract": fam.INPUT_CONTRACT,
        "input_normalization": norm_stats,
        "price_capture": inputs["capture"],
        "architecture": {"type": "alstm_gru", "d_feat": fam.N_FIELDS, "hidden_size": int(config["hidden_size"]),
                         "num_layers": int(config["num_layers"]), "dropout": float(config["dropout"]),
                         "seq_len": fam.SEQ_LEN},
        "output_transform": "rank_score=raw/sqrt(12)+0.5",
        "metrics": metrics,
        "model_cpcv": model_cpcv,
        "oos_ic": metrics.get("oos_ic"),
        "direction_accuracy": metrics.get("direction_accuracy"),
        "fit_report": {k: v for k, v in fit_report.items()},
        "train_range": deployment_fit["train_range"] if deployment_fit else split_meta["train_range"],
        "deployment_fit": deployment_fit,
        "validation_range": split_meta["validation_range"] if split_meta else None,
        "validation_split": split_meta,
        "split_metadata": split_meta,
        "sample_count": sample_count,
        "validation_sample_count": int(len(test_rows)),
        "dataset_snapshot": {"source": f"gs://<bucket>/{gcs_prefix}" if bucket is not None else gcs_prefix,
                             "prep_manifest_checksum": inputs["manifest_checksum"],
                             "batch_count": len(inputs["manifest"]["batch_rows"]),
                             "data_receipt": inputs["data_receipt"], "prep_lineage": prep_lineage},
        **build_model_feature_policy_metadata(MODEL_NAME, [f"{f}{i}" for f in fam.ALPHA360_FIELDS for i in range(fam.SEQ_LEN - 1, -1, -1)],
                                              selection_evidence={"selection_method": "alpha360_window_contract"}),
        **({"model_training_config_attestation": attestation} if attestation else {}),
        "training_params": training_params,
    }, prep_lineage)
    result: dict[str, Any] = {"status": "ok", "model": MODEL_NAME, "version": version, "metrics": metrics,
                              "model_cpcv": model_cpcv, "oos_ic": metrics.get("oos_ic"),
                              "train_samples": sample_count, "validation_samples": int(len(test_rows)),
                              "stage_timings": stage_timings, "elapsed_s": round(time.time() - t0, 3)}
    if not save:
        return {**result, "metadata": metadata, "oof": None if full_fit else {
            "dates": rows["dates"][test_rows], "symbols": rows["symbols"][test_rows], "raw_scores": pred,
            "targets": rows["target_returns"][test_rows]}, "log": log_lines}
    t1 = time.time()
    saved = _save_artifact(bucket=bucket, model=model.cpu(), norm_stats=norm_stats, version=version, metadata=metadata)
    oof_artifact = None
    if not full_fit:
        from .oof_lineage import save_oof_prediction_artifact
        oof_artifact = save_oof_prediction_artifact(
            feature_semantic_version=feature_semantic, bucket=bucket, gcs_prefix=gcs_prefix,
            cohort_id=str(payload.get("cohort_id") or ""),
            fold_id=str(payload.get("fold_id") or payload.get("window_id") or ""),
            model_name=MODEL_NAME, artifact_version=version, raw_scores=pred,
            targets=rows["target_returns"][test_rows], dates=rows["dates"][test_rows],
            symbols=rows["symbols"][test_rows], markets=rows["markets"][test_rows],
            label_known_dates=rows["label_known_dates"][test_rows], split_metadata=split_meta)
    stage_timings["save_s"] = round(time.time() - t1, 3)
    return {
        **result,
        "artifact_path": saved["artifact_path"], "metadata_path": saved["metadata_path"],
        "checksum": saved["checksum"], "metadata": saved["metadata"],
        "ic_tracking": {MODEL_NAME: {
            "oos_ic": metrics.get("oos_ic"), "oos_samples": int(len(test_rows)),
            "passed": float(metrics.get("oos_ic") or 0.0) > 0.0, "source": "alstm_date_panel_oos",
            "model_cpcv": model_cpcv}} if not full_fit else {},
        "oof_artifact": oof_artifact,
        "elapsed_s": round(time.time() - t0, 3),
    }


# ---------------------------------------------------------------- serving


def load_serving_model(bucket, entry: dict):
    """Frozen pool entry -> (model, norm_stats); bytes must match the pinned checksum."""
    from . import torch_safe_load

    path = str(entry.get("gcs_path") or "").strip()
    checksum = str(entry.get("checksum") or "").strip().lower()
    if not path or not checksum.startswith("sha256:"):
        raise ValueError("alstm_serving_identity_missing")
    raw = bucket.blob(path).download_as_bytes()
    if "sha256:" + _sha(raw) != checksum:
        raise ValueError("alstm_serving_artifact_checksum_mismatch")
    blob = torch_safe_load.load_torch_checkpoint_safe(io.BytesIO(raw), map_location="cpu")
    arch = blob.get("architecture") or {}
    if (blob.get("metadata") or {}).get("artifact_schema") != fam.ARTIFACT_SCHEMA or arch.get("type") != "alstm_gru":
        raise ValueError("alstm_serving_artifact_schema_invalid")
    model = fam.build_model({k: arch[k] for k in ("hidden_size", "num_layers", "dropout") if k in arch})
    model.load_state_dict(blob["state_dict"])
    model.eval()
    norm = blob.get("input_normalization") or {}
    if len(norm.get("median") or []) != fam.N_FIELDS * fam.SEQ_LEN or len(norm.get("scale") or []) != fam.N_FIELDS * fam.SEQ_LEN:
        raise ValueError("alstm_serving_normalization_missing")
    return model, norm


def alstm_batch_predict(payloads: list[dict], *, signal_date: str, entry: dict, bucket=None,
                        expected_sessions=None) -> dict:
    """Daily serving stage: {results: [...], n_input, n_success, receipt}."""
    if bucket is None:
        from .model_store import _get_bucket
        bucket = _get_bucket()
    model, norm = load_serving_model(bucket, entry)
    results, receipt = fam.predict_payloads(
        model,
        norm,
        payloads,
        signal_date=str(signal_date)[:10],
        expected_sessions=expected_sessions,
    )
    return {"results": results, "n_input": len(payloads),
            "n_success": sum(1 for r in results if not r.get("error")), "receipt": receipt,
            "version": entry.get("version"), "math": "alstm_alpha360_v1"}
