"""Formal MASTER training & serving adapter: walk-forward fold OOF, deployment full-fit,
and daily full-universe 20-session serving for MASTER (5d) and MASTER_RESID3 (resid3)
(Card #713-D4 / SPEC §3.7).

Numerics live in D3 `app.master_family` and transforms in D1 `app.variant_transforms`.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import time
from datetime import datetime, timezone
from typing import Any, Callable, Sequence

import numpy as np
from scipy.stats import rankdata

from . import master_family as fam
from .master_family import MODEL_NAME
from .modernnca_training import load_prep_matrix

ARTIFACT_FOLDER = "master"
_MASTER_ALIAS_CONTRACTS: dict[str, tuple[str, str]] = {
    "MASTER": ("mkt16", "5d"),
    "MASTER_RESID3": ("mkt16", "resid3"),
    "MASTER_MKT16O": ("mkt16o", "5d"),
    "MASTER_RESID3_MKT16O": ("mkt16o", "resid3"),
}


def _version() -> str:
    return "v" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")


def _device(payload: dict, research_device=None):
    import torch
    if research_device is not None:
        return torch.device(research_device)
    requested = str(payload.get("device") or "").strip().lower()
    if requested == "cpu":
        return torch.device("cpu")
    if requested == "cuda" and not torch.cuda.is_available():
        raise RuntimeError("master_cuda_requested_but_unavailable")
    return torch.device("cuda" if torch.cuda.is_available() else "cpu")


def _date_fold_metrics(dates, pred, y_actual):
    from .tabm_training import _date_fold_metrics as metrics
    return metrics(dates, pred, y_actual)


def _save_artifact(*, bucket, folder: str, bundle: dict[str, Any], version: str, metadata: dict[str, Any]) -> dict[str, Any]:
    artifact_path = f"universal/{folder}/{version}.pt"
    metadata_path = f"universal/{folder}/metadata_{version}.json"
    raw, checksum = fam.serialize_artifact(bundle, metadata=metadata)
    bucket.blob(artifact_path).upload_from_string(raw, content_type="application/octet-stream")
    full_meta = {**metadata, "checksum": checksum, "artifact_path": artifact_path, "metadata_path": metadata_path}
    bucket.blob(metadata_path).upload_from_string(
        json.dumps(full_meta, ensure_ascii=False, indent=2, sort_keys=True),
        content_type="application/json",
    )
    return {"artifact_path": artifact_path, "metadata_path": metadata_path, "checksum": checksum, "metadata": full_meta}


def _extract_base_mkt2_by_day(
    X: np.ndarray,
    feature_names: list[str],
    row_day_idx: np.ndarray,
    n_days: int,
) -> np.ndarray:
    idx = [feature_names.index(c) for c in fam.MKT16_BASE_MARKET_COLS]
    out = np.full((n_days, 2), np.nan, dtype=np.float32)
    for d in range(n_days):
        m = row_day_idx == d
        if m.any():
            vals = X[m][:, idx]
            for j in range(2):
                fin = vals[:, j][np.isfinite(vals[:, j])]
                if len(fin):
                    out[d, j] = float(np.median(fin))
    return out


def train_master_universal(
    payload: dict | None = None,
    *,
    bucket=None,
    research_device=None,
    read_bytes: Callable[[str], bytes] | None = None,
    save: bool = True,
) -> dict[str, Any]:
    """Fold OOF (`purged_oof`) or deployment full-fit for MASTER (5d) or MASTER_RESID3 (resid3)."""
    from .deployment_refit import requested, validate_full_history
    from .formal_feature_contract import payload_semantic
    from .full_fit_scope import bounds, row_mask
    from .model_validation import build_model_cpcv_evidence
    from .prep_lineage import attach_prep_lineage_aliases, collect_prep_lineage
    from .purged_cv import purged_explicit_walk_forward_indices
    from .research_benchmarks.common import direction_accuracy, rank_ic
    from .sequence_training import SEQUENCE_RETURN_SEMANTIC_VERSION
    from .target_rank_scope import GLOBAL_CROSS_SECTIONAL_RANK_VERSION, recompute_global_cross_sectional_rank
    from .training_policy import (
        build_model_feature_policy_metadata,
        build_model_training_config_attestation,
        validate_release_training_dataset_binding,
    )
    from .training_reproducibility import configure_training_reproducibility

    payload = dict(payload or {})
    t0 = time.time()
    alias = str(payload.get("oof_model_alias") or MODEL_NAME)
    is_variant = alias != MODEL_NAME
    _alias_contract = _MASTER_ALIAS_CONTRACTS.get(alias)
    default_gate, default_target = _alias_contract if _alias_contract is not None else ("mkt16", "5d")
    target_mode = str(payload.get("target_mode") or default_target).strip().lower()
    gate_mode = str(payload.get("gate_mode") or default_gate).strip().lower()
    if _alias_contract is not None and (gate_mode, target_mode) != _alias_contract:
        raise ValueError(
            f"master_alias_config_mismatch:{alias}:gate={gate_mode}:target={target_mode}:"
            f"expected={_alias_contract[0]}/{_alias_contract[1]}"
        )
    full_fit = requested(payload)
    generation_mode = str(payload.get("generation_mode") or "native").strip().lower()
    explicit = all(payload.get(k) for k in ("train_start", "train_end", "test_start", "test_end"))
    if not full_fit and not (explicit and generation_mode == "purged_oof"):
        raise ValueError("master_requires_purged_oof_fold_or_full_fit")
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

    folder = alias.lower() if is_variant else ARTIFACT_FOLDER

    gcs_prefix = str(payload.get("gcs_prefix") or (payload.get("data_slice") or {}).get("gcs_prefix") or "universal").strip().rstrip("/")
    base_ver = str(payload.get("output_model_version") or payload.get("version") or _version())
    version = f"{base_ver}-{alias.lower()}" if (is_variant and not full_fit and not base_ver.endswith(alias.lower())) else base_ver
    window_id = int(payload.get("window_id") or 0)
    cfg = {
        **fam.DEFAULT_CONFIG,
        "gate_mode": gate_mode,
        "target": target_mode,
        "use_bf16": bool(payload.get("use_bf16", False)),
        **{k: payload[k] for k in ("max_epochs", "early_stop", "n_seeds", "full_fit_epochs", "use_bf16") if payload.get(k) is not None},
    }
    reproducibility = configure_training_reproducibility(fam.seed_for(window_id, 0))
    device = _device(payload, research_device)

    rows, feature_names, manifest, manifest_checksum = load_prep_matrix(read_bytes, gcs_prefix, payload.get("batch_count"))
    X = rows["X"]
    dates = rows["dates"]
    symbols = rows["symbols"]
    markets = rows["markets"]
    target_returns = rows["target_returns"]
    label_known_dates = rows["label_known_dates"]

    channels = fam.master_channels()
    ch_idx = [feature_names.index(c) for c in channels]
    X_28_rg, rg_receipt = fam.daily_rg_28(X[:, ch_idx], dates, channels=channels)

    dates_vocab = sorted(set(dates.tolist()))
    syms_vocab = sorted(set(symbols.tolist()))
    d2i = {d: i for i, d in enumerate(dates_vocab)}
    s2i = {s: i for i, s in enumerate(syms_vocab)}
    row_day_idx = np.array([d2i[d] for d in dates.tolist()], dtype=np.int32)
    row_sym_idx = np.array([s2i[s] for s in symbols.tolist()], dtype=np.int32)
    panel = fam.build_panel(X_28_rg, row_day_idx, row_sym_idx, n_days=len(dates_vocab), n_syms=len(syms_vocab))

    y_target, keep_mask, target_receipt = fam.compute_target(
        target_returns,
        dates,
        markets,
        target=target_mode,
        X_base=X,
        feature_names=feature_names,
    )
    rank_5d = recompute_global_cross_sectional_rank(target_returns, dates, markets)

    mkt16_by_day = None
    mkt_receipt = None
    if gate_mode != "none":
        base_mkt2 = _extract_base_mkt2_by_day(X, feature_names, row_day_idx, len(dates_vocab))
        blocks = payload.get("market_conditioner_blocks")
        if blocks is None and bucket is not None:
            from .market_conditioner import build_blocks
            blocks = build_blocks(bucket, manifest)
        mkt16_by_day, _, mkt_receipt = fam.extract_mkt16_by_day(
            dates_vocab,
            base_mkt2_by_day=base_mkt2,
            blocks=blocks,
            arm=gate_mode,
        )

    usable = keep_mask & np.isfinite(y_target) & np.isfinite(target_returns)
    stage_timings = {"load_s": round(time.time() - t0, 3)}

    deployment_fit = None
    if full_fit:
        is_release = (
            payload.get("release_training_contract") is not None
            or str(payload.get("candidate_type") or "").strip() == "oof_full_fit_release"
            or payload.get("fold_early_stop_epochs") is not None
        )
        if is_release and "full_fit_epochs" in payload:
            raise ValueError("master_release_full_fit_epochs_forbidden")
        scope = row_mask(payload, dates, label_known_dates)
        fit_rows = np.flatnonzero(usable & scope)
        deployment_fit = validate_full_history(
            signal_dates=dates[fit_rows],
            label_known_dates=label_known_dates[fit_rows],
            cutoff=payload.get("as_of_date") or payload.get("run_date"),
        )
        deployment_fit["input_scope"] = bounds(payload)
        t1 = time.time()
        bundle, fit_report = fam.train_full(
            panel,
            row_day_idx,
            row_sym_idx,
            y_target,
            dates_vocab,
            fit_rows,
            keep_mask=keep_mask,
            mkt16_by_day=mkt16_by_day,
            full_fit_epochs=payload.get("full_fit_epochs"),
            fold_early_stop_epochs=payload.get("fold_early_stop_epochs"),
            window_id=window_id,
            config=cfg,
            device=device,
        )
        stage_timings["full_fit_s"] = round(time.time() - t1, 3)
        deployment_fit.update(performed=True, epochs=fit_report["full_fit_epochs"], validation_split=None)
        split_meta, test_rows, pred, metrics, model_cpcv = None, np.zeros(0, dtype=np.int64), np.zeros(0), {}, None
        sample_count = int(len(fit_rows))
    else:
        usable_idx = np.flatnonzero(usable)
        tr_u, te_u, split_meta = purged_explicit_walk_forward_indices(
            dates[usable_idx],
            train_start=str(payload["train_start"]),
            train_end=str(payload["train_end"]),
            test_start=str(payload["test_start"]),
            test_end=str(payload["test_end"]),
            label_horizon_days=int(payload.get("label_horizon_days") or 5),
            label_known_dates=label_known_dates[usable_idx],
        )
        tr_rows, test_rows = usable_idx[tr_u], usable_idx[te_u]
        t1 = time.time()
        bundle, fit_report = fam.train_fold(
            panel,
            row_day_idx,
            row_sym_idx,
            y_target,
            dates_vocab,
            label_known_dates,
            tr_rows,
            keep_mask=keep_mask,
            mkt16_by_day=mkt16_by_day,
            window_id=window_id,
            config=cfg,
            device=device,
        )
        stage_timings["fold_fit_s"] = round(time.time() - t1, 3)
        t1 = time.time()
        test_rows, pred = fam.predict_panel_days(
            bundle,
            panel,
            row_day_idx,
            row_sym_idx,
            test_rows,
            dates_vocab=dates_vocab,
            mkt16_by_day=mkt16_by_day,
            device=device,
        )
        y_test = np.clip(rank_5d[test_rows].astype(np.float32), 0.0, 1.0)
        fold_metrics = _date_fold_metrics(dates[test_rows], pred, y_test)
        model_cpcv = build_model_cpcv_evidence(
            model=alias,
            fold_metrics=fold_metrics,
            policy=payload.get("model_cpcv_policy") or None,
            family="learned_sequence",
            coverage_mode="date_symbol_panel",
        )
        split_meta = {
            **split_meta,
            "train_range": split_meta["effective_train_range"],
            "validation_range": split_meta["test_range"],
            "early_stop_split": fit_report["early_stop_split"],
        }
        metrics = {
            "oos_ic": round(float(rank_ic(pred, y_test)), 6) if len(pred) else None,
            "direction_accuracy": round(float(direction_accuracy(pred, y_test - 0.5)), 6) if len(pred) else None,
            "samples": int(len(test_rows)),
            "pred_std": round(float(np.std(pred)), 6) if len(pred) else None,
            "best_epochs_trained_per_seed": fit_report["best_epochs_trained_per_seed"],
            "median_best_epochs_trained": fit_report["median_best_epochs_trained"],
            "model_cpcv_decision": model_cpcv.get("decision"),
        }
        stage_timings["predict_s"] = round(time.time() - t1, 3)
        sample_count = int(len(tr_rows))

    variant_block = None
    variant_transform_key = None
    if is_variant:
        from .variant_challengers import ARTIFACT_SCHEMA as VAR_SCHEMA, variant_base
        _base_family, variant_name, variant_transform_key = variant_base(alias)
        if _base_family != MODEL_NAME:
            raise ValueError(f"master_alias_family_mismatch:{alias}")
        if payload.get("data_variant") not in (None, variant_name):
            raise ValueError(f"master_alias_variant_mismatch:{alias}:{payload.get('data_variant')}!={variant_name}")
        variant_block = {
            "schema_version": VAR_SCHEMA,
            "alias": alias,
            "base_model": MODEL_NAME,
            "variant": variant_name,
            "data_transform": variant_transform_key,
            "receipt": {
                **target_receipt,
                "transform": variant_transform_key,
                "gate_mode": gate_mode,
                "rows_in": int(len(dates)),
                "rows_out": int(usable.sum()),
            },
        }
    training_params = {**cfg, "window_id": window_id, "device": str(device), "reproducibility": reproducibility}
    attestation = build_model_training_config_attestation(
        alias,
        payload,
        {
            **training_params,
            "input_contract_version": fam.INPUT_CONTRACT_VERSION,
            "gate_mode": gate_mode,
            "target": target_mode,
            "validation_split": split_meta,
            "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
            **({"data_transform": variant_transform_key} if variant_transform_key is not None else {}),
        },
    )
    prep_lineage = (
        collect_prep_lineage(
            bucket,
            gcs_prefix=gcs_prefix,
            batch_count=len(manifest["batch_rows"]),
            feature_names=list(channels),
            rows=int(usable.sum()),
            dates=dates[usable],
        )
        if bucket is not None
        else {"gcs_prefix": gcs_prefix, "local": True}
    )
    source_sha = str(os.environ.get("STOCKVISION_SOURCE_SHA") or "").strip().lower()
    valid_source_sha = len(source_sha) == 40 and all(c in "0123456789abcdef" for c in source_sha)
    if save and not valid_source_sha:
        raise RuntimeError("stockvision_source_sha_missing_or_invalid")
    metadata = attach_prep_lineage_aliases({
        "schema_version": "master_formal_artifact_v1",
        "artifact_schema": fam.ARTIFACT_SCHEMA,
        "version": version,
        "model_name": alias,
        **({"producer_source_sha": source_sha} if valid_source_sha else {}),
        "model_type": "learned_sequence_master",
        "family": "learned_sequence",
        "input_contract_version": fam.INPUT_CONTRACT_VERSION,
        "channels": list(channels),
        "seq_len": fam.SEQ_LEN,
        "gate_mode": gate_mode,
        "target": target_mode,
        "n_seeds": int(len(bundle["seeds"])),
        "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
        "feature_semantic_version": feature_semantic,
        "target_rank_scope": GLOBAL_CROSS_SECTIONAL_RANK_VERSION,
        "trained_at": datetime.now(timezone.utc).isoformat(),
        "architecture": bundle["architecture"],
        "rg_receipt": rg_receipt,
        "target_receipt": target_receipt,
        "mkt16_receipt": mkt_receipt,
        "metrics": metrics,
        "model_cpcv": model_cpcv,
        "oos_ic": metrics.get("oos_ic"),
        "direction_accuracy": metrics.get("direction_accuracy"),
        "fit_report": fit_report,
        "train_range": deployment_fit["train_range"] if deployment_fit else split_meta["train_range"],
        "deployment_fit": deployment_fit,
        "validation_range": split_meta["validation_range"] if split_meta else None,
        "validation_split": split_meta,
        "split_metadata": split_meta,
        "sample_count": sample_count,
        "validation_sample_count": int(len(test_rows)),
        "dataset_snapshot": {
            "source": f"gs://<bucket>/{gcs_prefix}" if bucket is not None else gcs_prefix,
            "prep_manifest_checksum": manifest_checksum,
            "batch_count": len(manifest["batch_rows"]),
            "prep_lineage": prep_lineage,
        },
        **build_model_feature_policy_metadata(
            MODEL_NAME,
            list(channels),
            selection_evidence={"selection_method": "master_28ch_contract", "gate_mode": gate_mode, "target": target_mode},
        ),
        **({"variant_challenger": variant_block} if variant_block else {}),
        **({"model_training_config_attestation": attestation} if attestation else {}),
        "training_params": training_params,
    }, prep_lineage)

    result: dict[str, Any] = {
        "status": "ok",
        "model": alias,
        "version": version,
        "metrics": metrics,
        "model_cpcv": model_cpcv,
        "oos_ic": metrics.get("oos_ic"),
        "train_samples": sample_count,
        "validation_samples": int(len(test_rows)),
        "stage_timings": stage_timings,
        "elapsed_s": round(time.time() - t0, 3),
    }
    if not save:
        return {
            **result,
            "bundle": bundle,
            "metadata": metadata,
            "oof": None if full_fit else {
                "dates": dates[test_rows],
                "symbols": symbols[test_rows],
                "raw_scores": pred,
                "targets": target_returns[test_rows],
            },
        }
    t1 = time.time()
    saved = _save_artifact(bucket=bucket, folder=folder, bundle=bundle, version=version, metadata=metadata)
    oof_artifact = None
    if not full_fit:
        from .oof_lineage import save_oof_prediction_artifact
        oof_artifact = save_oof_prediction_artifact(
            feature_semantic_version=feature_semantic,
            bucket=bucket,
            gcs_prefix=gcs_prefix,
            cohort_id=str(payload.get("cohort_id") or ""),
            fold_id=str(payload.get("fold_id") or payload.get("window_id") or ""),
            model_name=alias,
            artifact_version=version,
            raw_scores=pred,
            targets=target_returns[test_rows],
            dates=dates[test_rows],
            symbols=symbols[test_rows],
            markets=markets[test_rows],
            label_known_dates=label_known_dates[test_rows],
            split_metadata=split_meta,
        )
    stage_timings["save_s"] = round(time.time() - t1, 3)
    return {
        **result,
        "artifact_path": saved["artifact_path"],
        "metadata_path": saved["metadata_path"],
        "checksum": saved["checksum"],
        "metadata": saved["metadata"],
        **({"variant_challenger": variant_block["receipt"]} if variant_block else {}),
        "ic_tracking": {
            alias: {
                "oos_ic": metrics.get("oos_ic"),
                "oos_samples": int(len(test_rows)),
                "passed": float(metrics.get("oos_ic") or 0.0) > 0.0,
                "source": "master_date_panel_oos",
                "model_cpcv": model_cpcv,
            }
        } if not full_fit else {},
        "oof_artifact": oof_artifact,
        "elapsed_s": round(time.time() - t0, 3),
    }


# ---------------------------------------------------------------- serving


def load_serving_artifact(bucket, entry: dict) -> dict[str, Any]:
    path = str(entry.get("gcs_path") or "").strip()
    checksum = str(entry.get("checksum") or "").strip().lower()
    if not path or not checksum.startswith("sha256:"):
        raise ValueError("master_serving_identity_missing")
    raw = bucket.blob(path).download_as_bytes()
    return fam.load_artifact_bytes(raw, expected_checksum=checksum)


def _attach_rank_scores(results: list[dict[str, Any]]) -> list[dict[str, Any]]:
    valid_idx = [i for i, r in enumerate(results) if r.get("available") and math.isfinite(float(r.get("raw_score", float("nan"))))]
    if valid_idx:
        vals = np.array([float(results[i]["raw_score"]) for i in valid_idx], dtype=np.float64)
        ranks = (rankdata(vals, method="average") - 0.5) / float(len(valid_idx))
        for idx, rk in zip(valid_idx, ranks.tolist()):
            results[idx]["rank_score"] = float(rk)
    return results


def master_batch_predict(
    payloads: list[dict],
    *,
    signal_date: str,
    entry: dict,
    source: dict[str, Any] | None = None,
    bucket=None,
    views: dict | None = None,
) -> dict[str, Any]:
    """Daily 20-session serving stage for MASTER / MASTER_RESID3: runs cross-sectional attention
    on the FULL sealed prep day universe (train == serve), then emits scores strictly for payloads."""
    from . import market_conditioner_release as release
    from .r33_prep_rows import PREP_VIEWS

    if bucket is None:
        from .model_store import _get_bucket
        bucket = _get_bucket()
    bundle = load_serving_artifact(bucket, entry)
    expected_alias = str(entry.get("model_name") or "").strip() if isinstance(entry, dict) else ""
    alias_contract = _MASTER_ALIAS_CONTRACTS.get(expected_alias)
    if alias_contract is not None and (bundle.get("gate_mode"), bundle.get("target")) != alias_contract:
        raise ValueError(
            f"master_alias_config_mismatch:{expected_alias}:gate={bundle.get('gate_mode')}:target={bundle.get('target')}"
        )
    sig_day = str(signal_date)[:10]
    payload_symbols = [str(p.get("symbol") or p.get("stock_id") or "").strip() for p in payloads]

    active_views = views if views is not None else PREP_VIEWS.get()
    if not isinstance(source, dict):
        raise ValueError("master_feature_history_incomplete:source_missing")
    if not isinstance(active_views, dict) or not active_views:
        raise ValueError("master_feature_history_incomplete:r33_prep_views_missing")

    pit_ver = entry.get("pit_contract_version") if isinstance(entry, dict) else None
    if pit_ver not in active_views:
        raise ValueError(f"master_feature_history_incomplete:prep_view_missing:{pit_ver}")
    view = active_views[pit_ver]
    if not isinstance(view, dict):
        raise ValueError(f"master_feature_history_incomplete:prep_view_failed:{view}")

    raw_day_syms = view.get("day_universe_symbols")
    if not isinstance(raw_day_syms, (list, tuple, set)):
        raise ValueError("master_feature_history_incomplete:day_universe_missing")
    day_universe = sorted({str(s).strip() for s in raw_day_syms if str(s).strip()})
    if not day_universe:
        raise ValueError("master_feature_history_incomplete:day_universe_missing")

    # CR r3 Must-Fix 2: match training's per-session floor (`min_stocks_per_day`, missing cells zero-filled by
    # build_panel) so IPOs / suspended symbols within the 20-day window do not fail-closed; signal_date completeness
    # stays strictly enforced via expected_universe_symbols=day_universe.
    min_session_floor = int(fam.DEFAULT_CONFIG["min_stocks_per_day"])
    seq_len = int((bundle.get("architecture") or {}).get("seq_len") or fam.SEQ_LEN)
    win_cache = view.setdefault("_master_serving_window_cache", {})
    win_key = (
        sig_day,
        str(source.get("source_gcs_prefix") or ""),
        str(source.get("source_receipt_checksum") or ""),
        seq_len,
        min_session_floor,
        tuple(day_universe),
    )
    serving_window = win_cache.get(win_key)
    if serving_window is None:
        serving_window = fam.read_serving_feature_history(
            bucket,
            source,
            signal_date=sig_day,
            target_symbols=day_universe,
            seq_len=seq_len,
            min_universe_size=min_session_floor,
            expected_universe_symbols=day_universe,
        )
        win_cache[win_key] = serving_window
    blocks = None
    if bundle.get("gate_mode") != "none":
        blocks = release.serving_blocks(active_views, bucket_factory=lambda: bucket)

    full_results, receipt = fam.predict_serving_universe(
        bundle,
        serving_window,
        blocks=blocks,
    )
    by_sym_result = {str(r.get("symbol") or ""): dict(r) for r in full_results}
    results: list[dict[str, Any]] = []
    for sym in payload_symbols:
        row = by_sym_result.get(sym)
        if row is None:
            results.append({
                "symbol": sym,
                "available": False,
                "error": f"master_symbol_missing_from_prep:{sym}",
            })
        else:
            results.append(row)
    results = _attach_rank_scores(results)
    return {
        "results": results,
        "n_input": len(payloads),
        "n_success": sum(1 for r in results if not r.get("error")),
        "receipt": receipt,
        "version": entry.get("version"),
        "math": fam.ARTIFACT_SCHEMA,
    }
