"""Formal ModernNCA training & serving adapter: walk-forward fold OOF, deployment full-fit,
and daily full-universe serving (Card #713-D4 / SPEC §3.7).

Numerics live in D2 `app.modernnca_family` and transforms in D1 `app.variant_transforms`.
"""
from __future__ import annotations

import hashlib
import io
import json
import math
import os
import time
from datetime import datetime, timezone
from typing import Any, Callable, Sequence

import numpy as np
from scipy.stats import rankdata

from . import modernnca_family as fam
from .modernnca_family import MODEL_NAME

ARTIFACT_FOLDER = "modernnca"
ROW_KEYS = ("X", "dates", "symbols", "markets", "target_returns", "label_known_dates")


def _version() -> str:
    return "v" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _device(payload: dict, research_device=None):
    import torch
    if research_device is not None:
        return torch.device(research_device)
    requested = str(payload.get("device") or "").strip().lower()
    if requested == "cpu":
        return torch.device("cpu")
    if requested == "cuda" and not torch.cuda.is_available():
        raise RuntimeError("modernnca_cuda_requested_but_unavailable")
    return torch.device("cuda" if torch.cuda.is_available() else "cpu")


def _date_fold_metrics(dates, pred, y_actual):
    from .tabm_training import _date_fold_metrics as metrics
    return metrics(dates, pred, y_actual)


def load_prep_matrix(
    read_bytes: Callable[[str], bytes],
    prep_prefix: str,
    batch_count: int | None = None,
) -> tuple[dict[str, Any], list[str], dict[str, Any], str]:
    """Load checksum-verified prep shards + feature_names from GCS."""
    prefix = str(prep_prefix or "").strip().rstrip("/")
    manifest_raw = read_bytes(f"{prefix}/prep/manifest.json")
    manifest = json.loads(manifest_raw.decode("utf-8").lstrip("\ufeff"))
    unsigned = {k: v for k, v in manifest.items() if k != "manifest_checksum"}
    checksum = hashlib.sha256(json.dumps(unsigned, sort_keys=True).encode("utf-8")).hexdigest()
    if manifest.get("manifest_checksum") != checksum or manifest.get("status") != "ready":
        raise ValueError("modernnca_prep_manifest_invalid")
    batch_rows = [int(v) for v in (manifest.get("batch_rows") or [])]
    if not batch_rows or (batch_count is not None and int(batch_count) != len(batch_rows)):
        raise ValueError("modernnca_prep_batch_inventory_invalid")
    output_checksums = manifest.get("output_checksums") or {}
    fn_path = f"{prefix}/prep/feature_names.json"
    fn_raw = read_bytes(fn_path)
    if fn_path in output_checksums and _sha(fn_raw) != str(output_checksums[fn_path]):
        raise ValueError("modernnca_prep_feature_names_checksum_mismatch")
    feature_names = [str(c) for c in json.loads(fn_raw.decode("utf-8"))]
    from .oof_npz_safe import load_oof_npz
    parts: dict[str, list] = {k: [] for k in ROW_KEYS}
    for i, expected_rows in enumerate(batch_rows):
        path = f"{prefix}/prep/batch_{i}.npz"
        raw = read_bytes(path)
        if _sha(raw) != str(output_checksums.get(path) or ""):
            raise ValueError(f"modernnca_prep_batch_checksum_mismatch:{path}")
        z = load_oof_npz(raw, legacy=True, keys=ROW_KEYS)
        bx = np.asarray(z["X"], dtype=np.float32)
        if bx.ndim != 2 or bx.shape[0] != expected_rows or bx.shape[1] != len(feature_names):
            raise ValueError(f"modernnca_prep_batch_shape_mismatch:{path}")
        parts["X"].append(bx)
        for k in ROW_KEYS[1:]:
            arr = np.asarray(z[k]).reshape(-1)
            if len(arr) != expected_rows:
                raise ValueError(f"modernnca_prep_batch_rows_mismatch:{path}")
            parts[k].append(arr)
    rows: dict[str, Any] = {"X": np.concatenate(parts["X"], axis=0)}
    for k in ("dates", "symbols", "markets", "label_known_dates"):
        rows[k] = np.concatenate(parts[k]).astype(str)
    rows["target_returns"] = np.concatenate(parts["target_returns"]).astype(np.float64)
    return rows, feature_names, manifest, checksum


def _default_incumbent_transforms() -> tuple[str, str, bool, tuple[str, ...]]:
    from .variant_transforms import load_pool_contract
    contract = load_pool_contract()
    inc = (contract.get("family_candidates") or {}).get("ModernNCA", {}).get("incumbent")
    if not isinstance(inc, dict) or not inc.get("pool") or not isinstance(inc.get("use_rg"), bool):
        raise ValueError("modernnca_pool_contract_incumbent_missing")
    pool_name = str(inc["pool"])
    market_arm = str(inc.get("market") or "none")
    use_rg = bool(inc["use_rg"])
    steps = tuple(str(s) for s in (inc.get("transforms") or ()))
    if not steps:
        seq = []
        if market_arm and market_arm != "none":
            seq.append(f"market_block:{market_arm}")
        seq.append(f"feature_pool:{pool_name}")
        if use_rg:
            seq.append("daily_rank_gauss")
        steps = tuple(seq)
    return pool_name, market_arm, use_rg, steps


def _resolve_incumbent_transforms(
    *,
    variant_market_arm: str | None = None,
) -> tuple[str, str, bool, tuple[str, ...]]:
    """Resolve ModernNCA incumbent transforms from `family_feature_pools_v1.json` (unchanged),
    optionally substituting the market block step with `variant_market_arm` (e.g. 'mkt16o')."""
    pool_name, market_arm, use_rg, steps = _default_incumbent_transforms()
    if variant_market_arm is not None:
        override = str(variant_market_arm).strip()
        if not override:
            raise ValueError("modernnca_variant_market_arm_empty")
        market_arm = override
        new_steps: list[str] = []
        replaced = False
        for step in steps:
            if step.startswith("market_block:"):
                if override != "none":
                    new_steps.append(f"market_block:{override}")
                replaced = True
            else:
                new_steps.append(step)
        if not replaced and override != "none":
            new_steps.insert(0, f"market_block:{override}")
        steps = tuple(new_steps)
    return pool_name, market_arm, use_rg, steps


def _save_artifact(*, bucket, folder: str = ARTIFACT_FOLDER, bundle: dict[str, Any], version: str, metadata: dict[str, Any]) -> dict[str, Any]:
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


def train_modernnca_universal(
    payload: dict | None = None,
    *,
    bucket=None,
    research_device=None,
    read_bytes: Callable[[str], bytes] | None = None,
    save: bool = True,
) -> dict[str, Any]:
    """Fold OOF (`purged_oof`) or deployment full-fit (`deployment_refit.requested`) for ModernNCA."""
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
    from .variant_transforms import apply_transform_chain

    payload = dict(payload or {})
    t0 = time.time()
    alias = str(payload.get("oof_model_alias") or MODEL_NAME)
    is_variant = alias != MODEL_NAME
    variant_name = None
    variant_transform_key = None
    expected_variant_arm = None
    if is_variant:
        from .variant_challengers import ARTIFACT_SCHEMA as VAR_SCHEMA, variant_base, variant_requires_market_block
        _base_family, variant_name, variant_transform_key = variant_base(alias)
        if _base_family != MODEL_NAME:
            raise ValueError(f"modernnca_alias_family_mismatch:{alias}")
        expected_variant_arm = variant_requires_market_block(alias)
        req_arm = payload.get("variant_market_arm")
        if req_arm is not None and str(req_arm).strip() != expected_variant_arm:
            raise ValueError(
                f"modernnca_alias_config_mismatch:{alias}:arm={req_arm}:expected={expected_variant_arm}"
            )
    full_fit = requested(payload)
    generation_mode = str(payload.get("generation_mode") or "native").strip().lower()
    explicit = all(payload.get(k) for k in ("train_start", "train_end", "test_start", "test_end"))
    if not full_fit and not (explicit and generation_mode == "purged_oof"):
        raise ValueError("modernnca_requires_purged_oof_fold_or_full_fit")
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
        **{k: payload[k] for k in ("max_epochs", "early_stop", "n_seeds", "full_fit_epochs", "use_bf16") if payload.get(k) is not None},
    }
    reproducibility = configure_training_reproducibility(fam.seed_for(window_id, 0))
    device = _device(payload, research_device)

    rows, raw_feature_names, manifest, manifest_checksum = load_prep_matrix(read_bytes, gcs_prefix, payload.get("batch_count"))
    variant_market_arm = str(payload["variant_market_arm"]).strip() if payload.get("variant_market_arm") is not None else expected_variant_arm
    pool_name, market_arm, use_rg, steps = _resolve_incumbent_transforms(variant_market_arm=variant_market_arm)
    if payload.get("pool_name"):
        pool_name = str(payload["pool_name"])
    if payload.get("market_arm") is not None:
        market_arm = str(payload["market_arm"])
    if payload.get("use_rg") is not None:
        use_rg = bool(payload["use_rg"])
    if payload.get("transform_steps"):
        steps = tuple(str(s) for s in payload["transform_steps"])

    ctx: dict[str, Any] = {"bucket": bucket, "prep_prefix": gcs_prefix, "feature_names": raw_feature_names}
    if payload.get("market_conditioner_blocks") is not None:
        ctx["blocks"] = payload["market_conditioner_blocks"]
    transformed, step_receipts = apply_transform_chain({**rows, "feature_names": raw_feature_names}, steps, ctx=ctx)
    X_prepped = np.asarray(transformed["X"], dtype=np.float32)
    feature_names = [str(c) for c in (transformed.get("feature_names") or raw_feature_names)]
    dates = transformed["dates"]
    symbols = transformed["symbols"]
    markets = transformed["markets"]
    target_returns = transformed["target_returns"]
    label_known_dates = transformed["label_known_dates"]
    tcfg = fam.build_transform_config(use_rg=use_rg, pool_name=pool_name, market_arm=market_arm)
    rank = recompute_global_cross_sectional_rank(target_returns, dates, markets)
    usable = np.isfinite(rank) & np.isfinite(target_returns)
    stage_timings = {"load_s": round(time.time() - t0, 3)}

    deployment_fit = None
    if full_fit:
        is_release = (
            payload.get("release_training_contract") is not None
            or str(payload.get("candidate_type") or "").strip() == "oof_full_fit_release"
            or payload.get("fold_early_stop_epochs") is not None
        )
        if is_release and "full_fit_epochs" in payload:
            raise ValueError("modernnca_release_full_fit_epochs_forbidden")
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
            X_prepped,
            target_returns,
            fit_rows,
            feature_names=feature_names,
            transform_config=tcfg,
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
            X_prepped,
            target_returns,
            dates,
            label_known_dates,
            tr_rows,
            feature_names=feature_names,
            transform_config=tcfg,
            window_id=window_id,
            config=cfg,
            device=device,
        )
        stage_timings["fold_fit_s"] = round(time.time() - t1, 3)
        t1 = time.time()
        pred = fam.predict_bundle(bundle, X_prepped[test_rows], feature_names=feature_names, device=device)
        y_test = np.clip(rank[test_rows].astype(np.float32), 0.0, 1.0)
        fold_metrics = _date_fold_metrics(dates[test_rows], pred, y_test)
        model_cpcv = build_model_cpcv_evidence(
            model=alias,
            fold_metrics=fold_metrics,
            policy=payload.get("model_cpcv_policy") or None,
            family="tabular_neural",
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
    if is_variant:
        variant_block = {
            "schema_version": VAR_SCHEMA,
            "alias": alias,
            "base_model": MODEL_NAME,
            "variant": variant_name,
            "data_transform": variant_transform_key,
            "receipt": {
                "transform": variant_transform_key,
                "steps": list(steps),
                "variant_market_arm": market_arm,
                "rows_in": int(len(rows["dates"])),
                "rows_out": int(usable.sum()),
                "feature_count": len(feature_names),
                "feature_names": feature_names,
            },
        }
    training_params = {**cfg, "window_id": window_id, "device": str(device), "reproducibility": reproducibility}
    attestation = build_model_training_config_attestation(
        alias,
        payload,
        {
            **training_params,
            "input_contract_version": fam.INPUT_CONTRACT_VERSION,
            "transform_config": tcfg,
            "validation_split": split_meta,
            "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
            **({"data_transform": variant_transform_key, "variant_market_arm": market_arm} if is_variant else {}),
        },
    )
    prep_lineage = (
        collect_prep_lineage(
            bucket,
            gcs_prefix=gcs_prefix,
            batch_count=len(manifest["batch_rows"]),
            feature_names=feature_names,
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
        "schema_version": "modernnca_formal_artifact_v1",
        "artifact_schema": fam.ARTIFACT_SCHEMA,
        "version": version,
        "model_name": alias,
        **({"producer_source_sha": source_sha} if valid_source_sha else {}),
        "model_type": "learned_tabular_modernnca",
        "family": "tabular_neural",
        "input_contract_version": fam.INPUT_CONTRACT_VERSION,
        "feature_names": feature_names,
        "feature_count": len(feature_names),
        "transform_config": tcfg,
        "transform_receipts": step_receipts,
        "bank_sha256": bundle["bank_sha256"],
        "n_seeds": int(len(bundle["seeds"])),
        "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
        "feature_semantic_version": feature_semantic,
        "target_rank_scope": GLOBAL_CROSS_SECTIONAL_RANK_VERSION,
        "trained_at": datetime.now(timezone.utc).isoformat(),
        "architecture": bundle["architecture"],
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
            feature_names,
            selection_evidence={"selection_method": "family_feature_pool_contract", "pool_name": pool_name},
            variant_alias=alias if is_variant else None,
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
                "source": "modernnca_date_panel_oos",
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
        raise ValueError("modernnca_serving_identity_missing")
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


def _extract_full_day_matrix(view: dict[str, Any]) -> tuple[list[str], np.ndarray, list[str]]:
    """Extract the full sealed prep cross-section `(day_symbols, day_matrix, feature_names)` for RG."""
    raw_names = view.get("names")
    if not isinstance(raw_names, list) or not raw_names:
        raise ValueError("modernnca_serving_prep_view_schema_invalid")
    names_list = [str(n) for n in raw_names]
    raw_day_syms = view.get("day_universe_symbols")
    day_matrix = view.get("day_matrix")
    if raw_day_syms is None or day_matrix is None:
        raise ValueError("variant_rg_universe_incomplete:day_universe_missing")
    day_syms = [str(s).strip() for s in raw_day_syms if str(s).strip()]
    mat = np.asarray(day_matrix, dtype=np.float32)
    if (
        not day_syms
        or len(set(day_syms)) != len(day_syms)
        or mat.ndim != 2
        or mat.shape != (len(day_syms), len(names_list))
    ):
        raise ValueError("variant_rg_universe_incomplete:day_matrix_invalid")
    return day_syms, mat, names_list


def modernnca_batch_predict(
    payloads: list[dict],
    *,
    signal_date: str,
    entry: dict,
    bucket=None,
    views: dict | None = None,
) -> dict[str, Any]:
    """Daily serving stage for ModernNCA: computes RG + prediction on the FULL sealed prep day
    universe (train == serve), then emits scores strictly for the requested payload symbols."""
    from . import market_conditioner_release as release
    from .r33_prep_rows import PREP_VIEWS
    from .variant_transforms import select_feature_pool

    if bucket is None:
        from .model_store import _get_bucket
        bucket = _get_bucket()
    bundle = load_serving_artifact(bucket, entry)
    tcfg = bundle["transform_config"]
    expected_alias = str(entry.get("model_name") or "").strip() if isinstance(entry, dict) else ""
    if expected_alias == "ModernNCA_MKT16O" and str(tcfg.get("market_arm") or "") != "mkt16o":
        raise ValueError(
            f"modernnca_alias_config_mismatch:{expected_alias}:arm={tcfg.get('market_arm')}:expected=mkt16o"
        )
    sig_day = str(signal_date)[:10]
    payload_symbols = [str(p.get("symbol") or p.get("stock_id") or "").strip() for p in payloads]

    active_views = views if views is not None else PREP_VIEWS.get()
    if not isinstance(active_views, dict) or not active_views:
        raise ValueError("modernnca_serving_requires_r33_prep_views")
    pit_ver = entry.get("pit_contract_version") if isinstance(entry, dict) else None
    if pit_ver not in active_views:
        raise ValueError(f"modernnca_serving_prep_view_missing:{pit_ver}")
    view = active_views[pit_ver]
    if not isinstance(view, dict):
        raise ValueError(f"modernnca_serving_prep_view_failed:{view}")

    day_syms, X_full, names_cur = _extract_full_day_matrix(view)

    market_arm = tcfg.get("market_arm")
    if market_arm and str(market_arm) != "none":
        from .market_conditioner import apply_block, conditioner_for_arm
        blocks = release.serving_blocks(active_views, bucket_factory=lambda: bucket)
        conditioner, reason = conditioner_for_arm(str(market_arm), blocks)
        if reason or conditioner is None:
            raise ValueError(f"modernnca_serving_market_conditioner_failed:{reason or 'missing'}")
        day_arr = np.full(len(day_syms), sig_day, dtype="<U10")
        X_full, names_cur, _ = apply_block(X_full, day_arr, names_cur, conditioner)

    pool_name = tcfg.get("pool_name")
    if pool_name:
        X_full, names_cur, _ = select_feature_pool(X_full, names_cur, str(pool_name))

    full_results, receipt = fam.predict_serving_universe(
        bundle,
        X_full,
        signal_date=sig_day,
        symbols=day_syms,
        feature_names=names_cur,
        min_universe_size=len(day_syms),
        expected_universe_symbols=day_syms,
    )
    by_sym_result = {str(r.get("symbol") or ""): dict(r) for r in full_results}
    results: list[dict[str, Any]] = []
    for sym in payload_symbols:
        row = by_sym_result.get(sym)
        if row is None:
            results.append({
                "symbol": sym,
                "available": False,
                "error": f"modernnca_symbol_missing_from_prep:{sym}",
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
