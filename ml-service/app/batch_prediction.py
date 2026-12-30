"""Batch prediction use-case helpers.

This module gives Modal a coarse-grained prediction contract without changing
the single-stock runtime owner. It preserves the same error envelope as
``predict_single_stock`` so downstream pipeline behavior stays stable.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from contextvars import ContextVar
from dataclasses import dataclass, field
import os
import time
from typing import Any, Sequence

import numpy as np

PredictRequest: Any = None
predict_stock_v2: Any = None


@dataclass
class _FeatureBatchContext:
    req: Any
    x_latest: np.ndarray
    feature_names: list[str]
    rank_scores: dict[str, float] = field(default_factory=dict)
    model_errors: list[str] = field(default_factory=list)
    challenger_rank_scores: dict[str, float] = field(default_factory=dict)
    challenger_errors: list[str] = field(default_factory=list)
    # The PIT contract version build_feature_matrix applied to x_latest (C28-02 C2).
    pit_contract_version: str | None = None
    # Serve each artifact with features built under its own contract version (C28-02 P2 A).
    # False keeps the strict Phase-1 rule: x_latest must already match the artifact.
    serve_artifact_versions: bool = False
    # version -> (x_latest, feature_names) or the error string from building that view.
    pit_views: dict = field(default_factory=dict)
    # C28-16 S1 reports: unclipped production scores (HL3-4e) and the features an
    # artifact needed that serving filled from training medians (NEW-76).
    raw_scores: dict[str, float] = field(default_factory=dict)
    median_filled: dict[str, list[str]] = field(default_factory=dict)
    # R33-NEW-11: every view comes from the sealed prep; a missing one is never rebuilt per stock.
    prep_only: bool = False


def _runtime():
    global PredictRequest, predict_stock_v2
    if PredictRequest is None:
        from .schemas import PredictRequest as _PredictRequest
        PredictRequest = _PredictRequest
    if predict_stock_v2 is None:
        from .prediction_runtime import predict_stock_v2 as _predict_stock_v2
        predict_stock_v2 = _predict_stock_v2
    return PredictRequest, predict_stock_v2


def _get_model_cache_stats() -> dict[str, int]:
    try:
        from .model_store import get_model_cache_stats

        return get_model_cache_stats()
    except Exception:
        return {}


def _get_ft_runtime_cache_stats() -> dict[str, int]:
    return {}


def _stats_delta(after: dict, before: dict) -> dict[str, int]:
    return {
        key: int(after.get(key, 0) or 0) - int(before.get(key, 0) or 0)
        for key in {"hits", "misses", "gcs_downloads"}
    }


def _true_batch_enabled() -> bool:
    return str(os.environ.get("PREDICT_BATCH_V2_TRUE_BATCH", "1")).strip().lower() not in {
        "0",
        "false",
        "no",
        "off",
    }


def _is_real_runtime(request_cls: Any, predict_fn: Any) -> bool:
    """Avoid surprising tests or callers that monkeypatch the runtime boundary."""
    return (
        getattr(request_cls, "__module__", "").endswith(".schemas")
        and getattr(predict_fn, "__module__", "").endswith(".prediction_runtime")
    )


class ModelPoolUnavailable(RuntimeError):
    """Raised when canonical D1 champion pool cannot be loaded."""


def _load_model_pool() -> dict:
    from .model_serving_contract import load_pool
    from .prediction_runtime import _require_model_pool_contract

    pool = load_pool()
    try:
        _require_model_pool_contract(pool, stage="batch_predict")
    except Exception as exc:
        raise ModelPoolUnavailable(f"d1_champion_pool_unavailable_for_batch_governance: {exc}") from exc
    return pool


def _get_pool_shadow_challenger_path(model_name: str, pool: dict | None) -> str | None:
    from .model_serving_contract import get_explicit_shadow_path

    return get_explicit_shadow_path(model_name, pool=pool)


def _shadow_challenger_names(pool: dict | None) -> tuple[str, ...]:
    shadow_models = (pool or {}).get("shadow_models", {}) if pool else {}
    if (
        isinstance(pool, dict)
        and str(pool.get("source_of_truth") or "") == "frozen_pipeline_modal_serving_manifest"
    ):
        return tuple(name for name in shadow_models if name == "ResidualMLP")
    if isinstance(shadow_models, dict) and shadow_models:
        return tuple(name for name in (str(name) for name in shadow_models.keys()) if name == "ResidualMLP")
    return ()


def _load_feature_artifact(
    model_name: str,
    explicit_path: str | None = None,
    *,
    explicit_metadata_path: str | None = None,
    expected_version: str | None = None,
    expected_artifact_id: str | None = None,
    expected_checksum: str | None = None,
    require_governed_artifact: bool = False,
) -> tuple[Any, dict | None]:
    from .model_store import load_model

    return load_model(
        0,
        model_name,
        explicit_path=explicit_path,
        explicit_metadata_path=explicit_metadata_path,
        expected_version=expected_version,
        expected_artifact_id=expected_artifact_id,
        expected_checksum=expected_checksum,
        require_governed_artifact=require_governed_artifact,
    )


def _active_model_artifact_identity(model_name: str, pool: dict) -> dict[str, str]:
    """Read the complete artifact identity from the frozen pool snapshot."""
    entry = (pool.get("models") or {}).get(model_name) if isinstance(pool, dict) else None
    if not isinstance(entry, dict):
        raise ModelPoolUnavailable(f"frozen model_pool entry missing for {model_name}")
    identity = {
        "artifact_path": str(entry.get("gcs_path") or "").strip(),
        "metadata_path": str(entry.get("metadata_path") or "").strip(),
        "version": str(entry.get("version") or "").strip(),
        "artifact_id": str(entry.get("serving_artifact_id") or "").strip(),
        "checksum": str(entry.get("checksum") or "").strip().lower(),
    }
    missing = [key for key, value in identity.items() if not value]
    if missing:
        raise ModelPoolUnavailable(
            f"frozen artifact identity incomplete for {model_name}:"
            + ",".join(missing)
        )
    return identity


def _shadow_model_artifact_identity(model_name: str, pool: dict) -> dict[str, str]:
    entry = (
        (pool.get("shadow_models") or {}).get(model_name)
        if isinstance(pool, dict)
        else None
    )
    if not isinstance(entry, dict):
        raise ModelPoolUnavailable(f"frozen shadow entry missing for {model_name}")
    identity = {
        "artifact_path": str(entry.get("gcs_path") or "").strip(),
        "metadata_path": str(entry.get("metadata_path") or "").strip(),
        "version": str(entry.get("version") or "").strip(),
        "artifact_id": str(entry.get("serving_artifact_id") or "").strip(),
        "checksum": str(entry.get("checksum") or "").strip().lower(),
    }
    missing = [key for key, value in identity.items() if not value]
    if missing:
        raise ModelPoolUnavailable(
            f"frozen shadow identity incomplete for {model_name}:"
            + ",".join(missing)
        )
    return identity


def _active8_shadow_candidate_names(pool: dict | None) -> tuple[str, ...]:
    candidates = (
        (pool or {}).get("active8_shadow_candidates", {})
        if isinstance(pool, dict)
        else {}
    )
    if not isinstance(candidates, dict):
        return ()
    return tuple(sorted(
        str(name)
        for name, entry in candidates.items()
        if isinstance(entry, dict)
        and str(entry.get("status") or "") == "challenger"
        and entry.get("production_effect") is False
        and float(entry.get("vote_weight") or 0.0) == 0.0
    ))


def _active8_shadow_candidate_entry(model_name: str, pool: dict) -> dict:
    entry = (
        (pool.get("active8_shadow_candidates") or {}).get(model_name)
        if isinstance(pool, dict)
        else None
    )
    if not isinstance(entry, dict):
        raise ModelPoolUnavailable(
            f"frozen Active-8 shadow entry missing for {model_name}"
        )
    for field in (
        "version", "gcs_path", "metadata_path", "serving_artifact_id", "checksum",
    ):
        if not str(entry.get(field) or "").strip():
            raise ModelPoolUnavailable(
                f"frozen Active-8 shadow identity incomplete for {model_name}:{field}"
            )
    if (
        str(entry.get("status") or "") != "challenger"
        or entry.get("production_effect") is not False
        or float(entry.get("vote_weight") or 0.0) != 0.0
    ):
        raise ModelPoolUnavailable(
            f"frozen Active-8 shadow policy invalid for {model_name}"
        )
    return entry


def _active8_shadow_candidate_pool(model_name: str, pool: dict) -> dict:
    entry = dict(_active8_shadow_candidate_entry(model_name, pool))
    entry["status"] = "active"
    entry["effective_status"] = "active"
    return {
        "schema_version": "model_pool_v2",
        "source_of_truth": "frozen_pipeline_modal_serving_manifest",
        "models": {model_name: entry},
    }


def _require_runtime_artifact_identity(model_name: str, artifact: Any, pool: dict) -> None:
    identity = _active_model_artifact_identity(model_name, pool)
    source_path = str(getattr(artifact, "source_path", "") or "").strip()
    version = str(getattr(artifact, "version", "") or "").strip()
    metadata = getattr(artifact, "metadata", None)
    metadata = metadata if isinstance(metadata, dict) else {}
    checksum = str(
        metadata.get("artifact_checksum") or metadata.get("checksum") or ""
    ).strip().lower()
    integrity = metadata.get("artifact_integrity_report")
    integrity = integrity if isinstance(integrity, dict) else {}
    if (
        source_path != identity["artifact_path"]
        or version != identity["version"]
        or checksum != identity["checksum"]
        or integrity.get("status") != "ok"
        or str(integrity.get("expected_checksum") or "").strip().lower()
        != identity["checksum"]
    ):
        raise ModelPoolUnavailable(
            f"runtime artifact identity mismatch for {model_name}"
        )


def _latest_feature_row(req: Any, pit_version: str | None) -> tuple[np.ndarray, list[str]]:
    from .features import build_feature_matrix, get_features

    chips_input = req.chips if req.market.upper() not in ("US", "NYSE", "NASDAQ") else []
    if pit_version is not None and "per_stock_ts" not in (req.market_env or {}):
        # Lagged fields never fall back to same-day scalars; without history they would be 0.
        raise ValueError("pit_lagged_history_missing")
    df = build_feature_matrix(
        req.prices,
        req.indicators,
        chips_input,
        req.sentiment_scores,
        req.market_env,
        barrier_params=req.barrier_params or None,
        stock_meta=getattr(req, "stock_meta", None),
        pit_contract_version=pit_version,
    )
    x, _y, feature_names = get_features(df, target_col="target_rank", allow_missing_target=True)
    if len(x) == 0:
        raise ValueError(f"Feature matrix empty for {req.symbol}")
    return x[-1].reshape(1, -1), feature_names


def _build_feature_batch_context(req: Any) -> _FeatureBatchContext:
    pit_version = getattr(req, "pit_contract_version", None)
    from .r33_prep_rows import PREP_VIEWS, context_views
    views = PREP_VIEWS.get()
    if views is not None:
        # R33-NEW-11: the serving row is the prep row the training rows came from.
        per_version = context_views(views, str(req.symbol))
        own = per_version.pop(pit_version, f"r33_prep_source_missing:{pit_version}")
        if isinstance(own, str):
            raise ValueError(own)
        return _FeatureBatchContext(
            req=req, x_latest=own[0], feature_names=own[1], pit_contract_version=pit_version,
            serve_artifact_versions=pit_version is None, pit_views=per_version, prep_only=True)
    x_latest, feature_names = _latest_feature_row(req, pit_version)
    return _FeatureBatchContext(
        req=req,
        x_latest=x_latest,
        feature_names=feature_names,
        pit_contract_version=pit_version,
        # A request that names a version pins every artifact to it (Phase-1 probe semantics).
        serve_artifact_versions=pit_version is None,
    )


# Set by the *_with_metrics/GNN entry points; collects per-version view counts (C28-02 P2).
_PIT_SERVING_TELEMETRY: ContextVar[list | None] = ContextVar("pit_serving_telemetry", default=None)


def _record_pit_views(contexts: list[_FeatureBatchContext]) -> None:
    sink = _PIT_SERVING_TELEMETRY.get()
    if sink is not None:
        sink.extend(ctx for ctx in contexts if ctx.pit_views)
    reports = _SERVING_REPORT_TELEMETRY.get()
    if reports is not None:
        reports.extend(contexts)


_SERVING_REPORT_TELEMETRY: ContextVar[list | None] = ContextVar("serving_report_telemetry", default=None)
SERVING_REPORT_SCHEMA = "l3-serving-robustness-report-v1"


def _serving_report(contexts: list[_FeatureBatchContext], results: list[dict]) -> dict:
    """Report only (C28-16 S1): nothing here changes a score or a row."""
    raw: dict[str, list[float]] = {}
    filled: dict[str, dict] = {}
    for ctx in contexts:
        for model, value in ctx.raw_scores.items():
            raw.setdefault(model, []).append(value)
        for model, names in ctx.median_filled.items():
            row = filled.setdefault(model, {"rows": 0, "features": set()})
            row["rows"] += 1
            row["features"].update(names)
    dispersion = {}
    for model, values in sorted(raw.items()):
        arr = np.asarray(values, dtype=float)
        finite = arr[np.isfinite(arr)]
        dispersion[model] = {
            "n": int(arr.size), "non_finite": int(arr.size - finite.size),
            "std": float(finite.std()) if finite.size else None,
            "unique": int(np.unique(finite).size),
            "below_0": int((finite < 0).sum()), "above_1": int((finite > 1).sum()),
        }
    return {
        "schema_version": SERVING_REPORT_SCHEMA,
        "feature_context_errors": sum(1 for row in results if "feature_context_failed" in str(row.get("error") or "")),
        "raw_score_dispersion": dispersion,
        "median_filled_features": {model: {"rows": v["rows"], "features": sorted(v["features"])}
                                   for model, v in sorted(filled.items())},
    }


def _pit_serving_metrics(contexts: list[_FeatureBatchContext]) -> dict:
    """Empty unless some artifact needed a non-request version, so legacy metrics stay unchanged."""
    views: dict[str, dict] = {}
    for ctx in contexts:
        for version, view in ctx.pit_views.items():
            row = views.setdefault(str(version), {"built": 0, "failed": 0, "_symbols": []})
            if isinstance(view, str):
                row["failed"] += 1
            else:
                row["built"] += 1
                row["_symbols"].append(ctx.req)
    for version, row in views.items():
        requests = row.pop("_symbols")
        try:
            # Q4: training nulls revised EPS quarters; serving reads the append-only value.
            from .pit_contract import reported_quarter, revision_mask_cells
            cells = revision_mask_cells(version, "eps")
            row["eps_revision_mask_current_quarter_stocks"] = sum(
                1 for req in requests
                if (str(getattr(req, "symbol", "") or "").split(".")[0],
                    reported_quarter(str(((getattr(req, "prices", None) or [{}])[-1] or {}).get("date") or "")[:10]))
                in cells
            )
        except Exception as exc:  # noqa: BLE001 - telemetry never fails a prediction.
            row["eps_revision_mask_error"] = f"{type(exc).__name__}: {exc}"[:200]
    return {"feature_views": views} if views else {}


def _feature_view(ctx: _FeatureBatchContext, version: str | None) -> tuple[np.ndarray, list[str]]:
    """Features for one artifact version, built on first use and cached per stock.

    Raises only for the calling artifact; callers keep that error per model and symbol.
    """
    if version == ctx.pit_contract_version:
        return ctx.x_latest, ctx.feature_names
    if not ctx.serve_artifact_versions:
        raise ValueError("pit_contract_version_serving_mismatch")
    if version not in ctx.pit_views and ctx.prep_only:
        raise ValueError(f"r33_prep_source_missing:{version}")
    if version not in ctx.pit_views:
        try:
            ctx.pit_views[version] = _latest_feature_row(ctx.req, version)
        except Exception as exc:  # noqa: BLE001 - cached so each artifact sees the same reason.
            ctx.pit_views[version] = f"pit_feature_view_failed:{version}:{type(exc).__name__}:{exc}"[:300]
    view = ctx.pit_views[version]
    if isinstance(view, str):
        raise ValueError(view)
    return view


_PIT_VERSION_SLOT: tuple = (None, None)


def _artifact_pit_version(meta: dict | None) -> str | None:
    # Batches align many stocks against one metadata object; the slot keeps it alive,
    # so identity cannot be reused by another object while cached.
    global _PIT_VERSION_SLOT
    cached, version = _PIT_VERSION_SLOT
    if meta is None or cached is not meta:
        from .pit_contract import artifact_contract_version
        version = artifact_contract_version(meta)
        _PIT_VERSION_SLOT = (meta, version)
    return version


def _align_latest_features(ctx: _FeatureBatchContext, meta: dict | None, model_name: str | None = None) -> np.ndarray:
    from .artifact_contract import ArtifactValidationError, validate_serving_feature_compatibility
    from .features import safe_float

    # Train/serve skew guard (C28-02 C2): features must carry the artifact's contract lags.
    x_latest, feature_names = _feature_view(ctx, _artifact_pit_version(meta))
    training_features = (meta or {}).get("feature_names", [])
    training_medians = (meta or {}).get("feature_medians", {})
    if training_features and training_features != feature_names:
        try:
            validate_serving_feature_compatibility(
                training_features=training_features,
                serving_features=feature_names,
                feature_medians=training_medians,
            )
        except ArtifactValidationError as exc:
            raise ValueError(f"artifact feature compatibility failed: {exc.report}") from exc
        pred_name_to_idx = {name: idx for idx, name in enumerate(feature_names)}
        defaults = np.array(
            [safe_float(training_medians.get(name), 0.0) for name in training_features],
            # Preserve tree input precision across feature-subset alignment.
            dtype=np.result_type(x_latest.dtype, np.float32),
        ).reshape(1, -1)
        aligned = defaults.copy()
        for idx, fname in enumerate(training_features):
            if fname in pred_name_to_idx:
                aligned[0, idx] = float(x_latest[0, pred_name_to_idx[fname]])
        missing = [name for name in training_features if name not in pred_name_to_idx]
        if model_name and missing:
            ctx.median_filled[model_name] = missing
        return aligned
    return x_latest


def _require_finite_r33_input(ctx: _FeatureBatchContext, row: np.ndarray, meta: dict | None) -> np.ndarray:
    """NEW-1030-06: under R33 (prep rows) a non-finite input is this model's gap for this symbol,
    named by field and count. The prep rows are finite by construction, so this is a guard:
    the model never scores a value its training rows could not contain (LightGBM and sklearn
    1.9 ExtraTrees route NaN down a learned branch; an inf fails ExtraTrees' whole batch; TabM
    standardization zero-fills both)."""
    if not getattr(ctx, "prep_only", False):
        return row
    bad = ~np.isfinite(np.asarray(row, dtype=float).reshape(-1))
    if not bad.any():
        return row
    names = list((meta or {}).get("feature_names") or [])
    if len(names) != bad.size:
        names = list(ctx.feature_names) if len(ctx.feature_names) == bad.size else [f"#{i}" for i in range(bad.size)]
    fields = [names[i] for i in np.flatnonzero(bad)]
    raise ValueError(f"r33_feature_input_non_finite:count={len(fields)}:fields={','.join(fields[:8])}")


def _clip_rank(value: Any) -> float:
    return float(np.clip(float(value), 0.0, 1.0))


def _dict_or_empty(value: Any) -> dict:
    return dict(value) if isinstance(value, dict) else {}


def _safe_context_float(value: Any) -> float | None:
    if isinstance(value, str):
        mapped = {
            "low": 0.25,
            "normal": 0.40,
            "medium": 0.50,
            "moderate": 0.50,
            "high": 0.75,
            "extreme": 1.0,
        }.get(value.strip().lower())
        if mapped is not None:
            return mapped
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    if not np.isfinite(out):
        return None
    return out


def _numeric_context(source: dict, fields: tuple[str, ...]) -> dict[str, float]:
    out: dict[str, float] = {}
    for field in fields:
        value = _safe_context_float(source.get(field))
        if value is not None:
            out[field] = value
    return out


def _first_context_record(req: Any, field: str, runtime_options: dict, stock_meta: dict) -> dict:
    for source in (
        getattr(req, field, None),
        runtime_options.get(field),
        stock_meta.get(field),
    ):
        if isinstance(source, dict) and source:
            return dict(source)
    return {}


def _latest_chip_flow_record(chips: Any) -> dict[str, float]:
    if not isinstance(chips, list):
        return {}
    aliases = {
        "foreign_net": ("foreign_net", "foreign_buy_sell", "foreign_investor_net"),
        "trust_net": ("trust_net", "investment_trust_net"),
        "dealer_net": ("dealer_net", "dealer_buy_sell"),
        "margin_balance": ("margin_balance", "margin"),
        "short_balance": ("short_balance", "short"),
    }
    out: dict[str, float] = {}
    for row in reversed(chips):
        if not isinstance(row, dict):
            continue
        for target, keys in aliases.items():
            if target in out:
                continue
            for key in keys:
                value = _safe_context_float(row.get(key))
                if value is not None:
                    out[target] = value
                    break
        if len(out) == len(aliases):
            break
    institutional_parts = [
        out.get("foreign_net"),
        out.get("trust_net"),
        out.get("dealer_net"),
    ]
    if any(value is not None for value in institutional_parts):
        out["institutional_net"] = float(sum(value or 0.0 for value in institutional_parts))
    return out


def _build_gnn_similarity_context_record(req: Any) -> dict[str, Any]:
    runtime_options = _dict_or_empty(getattr(req, "runtime_options", None))
    stock_meta = _dict_or_empty(getattr(req, "stock_meta", None))
    market_env = _dict_or_empty(getattr(req, "market_env", None))
    # market_segment is the listing venue, not a sector: the GraphSAGE training graph has no
    # sector, so falling back to LISTED/OTC adds edges serving never trained on (KD-04).
    sector_key = (
        stock_meta.get("sector")
        or stock_meta.get("sector_name")
        or stock_meta.get("industry")
        or stock_meta.get("industry_name")
    )
    return {
        "symbol": str(getattr(req, "symbol", "") or ""),
        "strategy_affinity_vector": _first_context_record(req, "strategy_affinity_vector", runtime_options, stock_meta),
        "family_affinity_vector": _first_context_record(req, "family_affinity_vector", runtime_options, stock_meta),
        "strategy_weak_label_vector": _first_context_record(req, "strategy_weak_label_vector", runtime_options, stock_meta),
        "strategy_hit_vector": _first_context_record(req, "strategy_hit_vector", runtime_options, stock_meta),
        "strategy_position_weight_vector": _first_context_record(req, "strategy_position_weight_vector", runtime_options, stock_meta),
        "strategy_overlap_vector": _first_context_record(req, "strategy_overlap_vector", runtime_options, stock_meta),
        "sector_factor": {
            **_numeric_context(
                stock_meta,
                (
                    "sector_encoded",
                    "market_cap_bucket",
                    "avg_volume_bucket",
                    "sector_peer_return_1d",
                    "sector_peer_return_5d",
                    "stock_vs_sector",
                ),
            ),
            "sector_key": str(sector_key or ""),
        },
        "finlab_chip_flow": _latest_chip_flow_record(getattr(req, "chips", None)),
        "regime": _numeric_context(
            market_env,
            (
                "risk_score",
                "risk_level",
                "us_sox_return",
                "us_gspc_return",
                "us_vix",
                "advance_ratio",
                "bull_alignment_pct",
                "revenue_yoy",
                "margin_balance",
                "short_ratio",
                "retail_pct",
            ),
        ),
    }


def _record_feature_score(
    ctx: _FeatureBatchContext,
    model_name: str,
    score: Any,
    *,
    challenger: bool = False,
) -> None:
    target = ctx.challenger_rank_scores if challenger else ctx.rank_scores
    if not challenger:
        ctx.raw_scores[model_name] = float(score)
    target[model_name] = _clip_rank(score)


def _record_feature_error(
    ctx: _FeatureBatchContext,
    message: str,
    *,
    challenger: bool = False,
) -> None:
    target = ctx.challenger_errors if challenger else ctx.model_errors
    target.append(message)


def _apply_artifact_batch_predictions(
    contexts: list[_FeatureBatchContext],
    model_name: str,
    model_obj: Any,
    meta: dict | None,
    *,
    challenger: bool = False,
) -> None:
    rows: list[tuple[_FeatureBatchContext, np.ndarray]] = []
    for ctx in contexts:
        try:
            row = _align_latest_features(ctx, meta, None if challenger else model_name)
            rows.append((ctx, row if challenger else _require_finite_r33_input(ctx, row, meta)))
        except Exception as exc:  # noqa: BLE001 - keep one bad symbol/model local.
            prefix = "challenger " if challenger else ""
            _record_feature_error(ctx, f"{model_name}: {prefix}{exc}", challenger=challenger)
    if not rows:
        return

    x_batch = np.vstack([row for _ctx, row in rows])
    try:
        preds = np.asarray(model_obj.predict(x_batch)).reshape(-1)
        for (ctx, _row), pred in zip(rows, preds):
            _record_feature_score(ctx, model_name, pred, challenger=challenger)
    except Exception as batch_exc:  # noqa: BLE001
        # Production artifacts must support matrix inference. Per-symbol retry
        # hides an incompatible serving contract and creates unbounded CPU work.
        prefix = "challenger " if challenger else ""
        message = (
            f"{model_name}: {prefix}batch_contract_failed:"
            f"{type(batch_exc).__name__}: {batch_exc}"
        )
        for ctx, _x_row in rows:
            _record_feature_error(ctx, message, challenger=challenger)


def _resolve_gnn_full_market_universe(
    *,
    artifact_metadata: dict[str, Any] | None,
    feature_source: dict[str, Any] | None = None,
    signal_date: str | None = None,
    require_full_market_graph: bool = False,
    bucket: Any = None,
) -> Any | None:
    """Resolve full-market (~2,040 stock) node context for Card #995 GNN online inference.

    Priority:
    1. Already-loaded R33 `PREP_VIEWS[pit_version]` (zero extra GCS I/O; fail-closed if bound & missing).
    2. Explicit `feature_source` + `signal_date` sealed `oof_forward_prep_v2` shards.
    3. If `require_full_market_graph=True` and neither is available, fail closed (never silently fall back
       to candidate-only graph).
    """
    from .r33_prep_rows import PREP_VIEWS

    views = PREP_VIEWS.get()
    if views is not None:
        from .gnn_batch_runtime import full_market_gnn_universe_from_prep_view

        pit_version = _artifact_pit_version(artifact_metadata)
        view, _day_syms, _day_mat, _names = _extract_full_day_prep_matrix(views, pit_version)
        return full_market_gnn_universe_from_prep_view(view)
    if feature_source is not None:
        if not str(signal_date or "").strip():
            raise RuntimeError("gnn_full_market_signal_date_required")
        from .gnn_batch_runtime import load_full_market_gnn_universe

        preferred_semantic = (
            str((artifact_metadata or {}).get("feature_semantic_version") or "").strip() or None
        )
        return load_full_market_gnn_universe(
            feature_source=feature_source,
            signal_date=str(signal_date),
            preferred_semantic=preferred_semantic,
            bucket=bucket,
        )
    if require_full_market_graph:
        raise RuntimeError("gnn_full_market_feature_source_required")
    return None


def _apply_gnn_batch_context_predictions(
    contexts: list[_FeatureBatchContext],
    pool: dict | None,
    model_status: dict[str, str],
    *,
    feature_source: dict[str, Any] | None = None,
    signal_date: str | None = None,
    require_full_market_graph: bool = False,
    bucket: Any = None,
) -> None:
    try:
        status = _require_model_status(model_status, "GNN")
    except ModelPoolUnavailable as exc:
        for ctx in contexts:
            _record_feature_error(ctx, f"GNN: {exc}")
        return
    if status in ("retired", "challenger"):
        for ctx in contexts:
            _record_feature_error(ctx, f"GNN: skipped by model_pool status={status}")
        return
    try:
        from .gnn_batch_runtime import load_graphsage_artifact, predict_graphsage_scores

        artifact = load_graphsage_artifact(pool=pool)
        rows: list[tuple[_FeatureBatchContext, np.ndarray]] = []
        for ctx in contexts:
            try:
                rows.append((ctx, _align_latest_features(ctx, artifact.metadata, "GNN")))
            except Exception as exc:  # noqa: BLE001
                _record_feature_error(ctx, f"GNN: {exc}")
        if not rows:
            return

        node_features = np.vstack([row for _ctx, row in rows])
        context_records = [_build_gnn_similarity_context_record(ctx.req) for ctx, _row in rows]
        full_market_universe = _resolve_gnn_full_market_universe(
            artifact_metadata=artifact.metadata,
            feature_source=feature_source,
            signal_date=signal_date,
            require_full_market_graph=require_full_market_graph,
            bucket=bucket,
        )
        if full_market_universe is not None:
            from .gnn_batch_runtime import predict_graphsage_full_market_scores

            candidate_symbols = [
                str(getattr(ctx.req, "symbol", "") or "").strip()
                for ctx, _row in rows
            ]
            candidate_sectors = [
                str((rec.get("sector_factor") or {}).get("sector_key") or "")
                for rec in context_records
            ]
            scores, graph_report = predict_graphsage_full_market_scores(
                artifact,
                candidate_symbols=candidate_symbols,
                candidate_features=node_features,
                candidate_sectors=candidate_sectors,
                full_market_universe=full_market_universe,
            )
        else:
            price_series = [getattr(ctx.req, "prices", []) or [] for ctx, _row in rows]
            scores, graph_report = predict_graphsage_scores(
                artifact,
                node_features=node_features,
                price_series=price_series,
                context_records=context_records,
            )
        for (ctx, _row), score in zip(rows, scores):
            _record_feature_score(ctx, "GNN", score)
        for ctx in contexts:
            runtime_options = dict(getattr(ctx.req, "runtime_options", {}) or {})
            runtime_options["gnn_batch_context"] = graph_report
            ctx.req.runtime_options = runtime_options
    except Exception as exc:  # noqa: BLE001
        for ctx in contexts:
            _record_feature_error(ctx, f"GNN: {exc}")


def _apply_tabm_torch_batch_predictions(
    contexts: list[_FeatureBatchContext],
    pool: dict | None,
    model_status: dict[str, str],
) -> None:
    try:
        status = _require_model_status(model_status, "TabM")
    except ModelPoolUnavailable as exc:
        for ctx in contexts:
            _record_feature_error(ctx, f"TabM: {exc}")
        return
    if status in ("retired", "challenger"):
        for ctx in contexts:
            _record_feature_error(ctx, f"TabM: skipped by model_pool status={status}")
        return
    try:
        from .tabm_batch_runtime import load_tabm_artifact, predict_tabm_scores

        artifact = load_tabm_artifact(pool=pool)
        _require_runtime_artifact_identity("TabM", artifact, pool or {})
        rows: list[tuple[_FeatureBatchContext, np.ndarray]] = []
        for ctx in contexts:
            try:
                row = _align_latest_features(ctx, artifact.metadata, "TabM")
                rows.append((ctx, _require_finite_r33_input(ctx, row, artifact.metadata)))
            except Exception as exc:  # noqa: BLE001
                _record_feature_error(ctx, f"TabM: {exc}")
        if not rows:
            return

        x_batch = np.vstack([row for _ctx, row in rows])
        scores = predict_tabm_scores(artifact, features=x_batch)
        for (ctx, _row), score in zip(rows, scores):
            _record_feature_score(ctx, "TabM", score)
    except Exception as exc:  # noqa: BLE001
        for ctx in contexts:
            _record_feature_error(ctx, f"TabM: {exc}")


def _apply_market_challenger_predictions(
    contexts: list[_FeatureBatchContext],
    pool: dict | None,
    model_status: dict[str, str],
) -> None:
    """N13: score each servable market-conditioner challenger the published roster holds.

    Its row is the stock's sealed prep row (the artifact's PIT view) passed through the same
    apply_block the trainer ran, with the day's block built from the serving prep's own sealed
    captures (app.market_conditioner_release). A failure is that alias's error for the day or the
    symbol, never another model's; nothing is median-filled."""
    from .alpha_model_roster import R33_MARKET_CHALLENGER_MODELS
    aliases = [name for name in R33_MARKET_CHALLENGER_MODELS if name in (model_status or {})]
    if not aliases:
        return
    from . import market_conditioner_release as release
    from .model_store import _get_bucket
    from .r33_prep_rows import PREP_VIEWS
    views = PREP_VIEWS.get()
    for alias in aliases:
        status = _require_model_status(model_status, alias)  # present: aliases come from model_status
        if status in ("retired", "challenger"):  # the families' rule
            for ctx in contexts:
                _record_feature_error(ctx, f"{alias}: skipped by model_pool status={status}")
            continue
        try:
            if views is None:
                raise ValueError("market_conditioner_requires_r33_prep_views")
            signal_date = str(views[None]["signal_date"])
            family, arm = release.challenger_base(alias)
            # An arm without added columns (mkt0) needs no capture, so it never fails on one.
            blocks = release.serving_blocks(views, bucket_factory=_get_bucket) if release.arm_blocks(arm) else {}
            conditioner = release.serving_conditioner(alias, blocks)
            if family == "TabM":
                from .tabm_batch_runtime import load_tabm_artifact, predict_tabm_scores
                artifact = load_tabm_artifact(pool=pool, model_name=alias)
                _require_runtime_artifact_identity(alias, artifact, pool or {})
                meta = artifact.metadata

                def predict(x_batch, artifact=artifact):
                    return predict_tabm_scores(artifact, features=x_batch)
            else:
                identity = _active_model_artifact_identity(alias, pool or {})
                model_obj, meta = _load_feature_artifact(
                    alias,
                    explicit_path=identity["artifact_path"],
                    explicit_metadata_path=identity["metadata_path"],
                    expected_version=identity["version"],
                    expected_artifact_id=identity["artifact_id"],
                    expected_checksum=identity["checksum"],
                    require_governed_artifact=True,
                )
                if model_obj is None:
                    raise ValueError("not found in GCS")

                def predict(x_batch, model_obj=model_obj):
                    return model_obj.predict(x_batch)
        except Exception as exc:  # noqa: BLE001 - this alias only.
            for ctx in contexts:
                _record_feature_error(ctx, f"{alias}: {exc}")
            continue
        rows: list[tuple[_FeatureBatchContext, np.ndarray]] = []
        for ctx in contexts:
            try:
                x_latest, feature_names = _feature_view(ctx, _artifact_pit_version(meta))
                rows.append((ctx, release.serving_row(x_latest, feature_names, signal_date, conditioner, meta)))
            except Exception as exc:  # noqa: BLE001
                _record_feature_error(ctx, f"{alias}: {exc}")
        if not rows:
            continue
        try:
            preds = np.asarray(predict(np.vstack([row for _ctx, row in rows]))).reshape(-1)
            for (ctx, _row), pred in zip(rows, preds):
                _record_feature_score(ctx, alias, pred)
        except Exception as exc:  # noqa: BLE001
            for ctx, _row in rows:
                _record_feature_error(ctx, f"{alias}: batch_contract_failed:{type(exc).__name__}: {exc}")


def _extract_full_day_prep_matrix(
    views: dict | None,
    pit_version: str | None,
) -> tuple[dict[str, Any], list[str], np.ndarray, list[str]]:
    """Return `(view, day_symbols, day_matrix, feature_names)` for the exact artifact PIT version.

    Never falls back to a different PIT version's view when the requested version failed (CR r2 S1).
    """
    if not isinstance(views, dict) or not views:
        raise ValueError("variant_challenger_requires_r33_prep_views")
    if pit_version not in views:
        raise ValueError(f"variant_challenger_prep_view_missing:{pit_version}")
    view = views[pit_version]
    if not isinstance(view, dict):
        raise ValueError(f"variant_challenger_prep_view_failed:{view}")
    names = view.get("names")
    if not isinstance(names, list) or not names:
        raise ValueError("variant_rg_universe_incomplete:day_names_missing")
    names_list = [str(n) for n in names]

    raw_day_syms = view.get("day_universe_symbols")
    day_matrix = view.get("day_matrix")
    if raw_day_syms is None or day_matrix is None:
        raise ValueError("variant_rg_universe_incomplete:day_universe_missing")
    day_syms = [str(s).strip() for s in raw_day_syms if str(s).strip()]
    mat = np.asarray(day_matrix, dtype=np.float64)
    if (
        not day_syms
        or len(set(day_syms)) != len(day_syms)
        or mat.ndim != 2
        or mat.shape != (len(day_syms), len(names_list))
    ):
        raise ValueError("variant_rg_universe_incomplete:day_matrix_invalid")
    return view, day_syms, mat, names_list


def _apply_variant_challenger_predictions(
    contexts: list[_FeatureBatchContext],
    pool: dict | None,
    model_status: dict[str, str],
) -> None:
    """Wei 12/06 & Card #713-D4: score each tabular data-variant challenger (app.variant_challengers)
    the published roster holds.

    Supports both row-exclusion variants (LightGBM_NOETF) and D1 transform-chain variants
    (LightGBM_NOTECH, LightGBM_CHIPFUND, LightGBM_H20) with fail-closed full-universe RG checks.
    Non-tabular variants (e.g. MASTER_RESID3) are served by their own runtime stage.
    """
    from .alpha_model_roster import R33_VARIANT_CHALLENGER_BASE
    from . import variant_challengers as variants

    aliases = [
        name for name in R33_VARIANT_CHALLENGER_BASE
        if name in (model_status or {}) and variants.is_tree_variant(name)
    ]
    if not aliases:
        return
    from . import market_conditioner_release as release
    from .model_store import _get_bucket
    from .r33_prep_rows import PREP_VIEWS
    views = PREP_VIEWS.get()

    for alias in aliases:
        status = _require_model_status(model_status, alias)
        if status in ("retired", "challenger"):  # the families' rule
            for ctx in contexts:
                _record_feature_error(ctx, f"{alias}: skipped by model_pool status={status}")
            continue
        try:
            identity = _active_model_artifact_identity(alias, pool or {})
            model_obj, meta = _load_feature_artifact(
                alias,
                explicit_path=identity["artifact_path"],
                explicit_metadata_path=identity["metadata_path"],
                expected_version=identity["version"],
                expected_artifact_id=identity["artifact_id"],
                expected_checksum=identity["checksum"],
                require_governed_artifact=True,
            )
            if model_obj is None:
                raise ValueError("not found in GCS")
            variants.require_serving_artifact(alias, meta)
        except Exception as exc:  # noqa: BLE001 - this alias only.
            for ctx in contexts:
                _record_feature_error(ctx, f"{alias}: {exc}")
            continue

        _family, _variant, transform = variants.variant_base(alias)
        steps = variants.transform_steps(transform)
        if len(steps) == 1 and steps[0] == "exclude_etf":
            scored = []
            for ctx in contexts:
                try:
                    reason = variants.serving_exclusion(alias, getattr(ctx.req, "symbol", None))
                except Exception as exc:  # noqa: BLE001
                    reason = f"{type(exc).__name__}: {exc}"
                if reason:
                    _record_feature_error(ctx, f"{alias}: {reason}")
                else:
                    scored.append(ctx)
            _apply_artifact_batch_predictions(scored, alias, model_obj, meta)
            continue

        # Transform-chain variant (market_block / feature_pool / daily_rank_gauss):
        # Compute transform & predictions ONCE per day on the full sealed prep universe (train == serve),
        # cache on the day's view, then look up each chunk's context symbols by symbol (chunk & slate invariant).
        try:
            pit_version = _artifact_pit_version(meta)
            view, day_syms, day_matrix, day_names = _extract_full_day_prep_matrix(views, pit_version)
            signal_date = str(view.get("signal_date") or "")[:10]
            if not signal_date and contexts:
                signal_date = str(
                    getattr(contexts[0].req, "as_of_date", "")
                    or getattr(contexts[0].req, "signal_date", "")
                    or ""
                )[:10]

            day_cache = view.setdefault("_variant_day_scores_cache", {})
            cache_key = (
                alias,
                str(identity["artifact_id"]),
                str(identity["checksum"]),
                signal_date,
                id(model_obj),
            )
            cached_day = day_cache.get(cache_key)
            if cached_day is None:
                keep_indices: list[int] = []
                kept_syms: list[str] = []
                row_error_by_sym: dict[str, str] = {}
                for idx, sym in enumerate(day_syms):
                    excl_reason = variants.serving_exclusion(alias, sym)
                    if excl_reason:
                        row_error_by_sym[sym] = excl_reason
                    else:
                        keep_indices.append(idx)
                        kept_syms.append(sym)
                kept_matrix = (
                    day_matrix[keep_indices]
                    if keep_indices
                    else np.empty((0, len(day_names)), dtype=np.float64)
                )

                arm = variants.variant_requires_market_block(alias)
                conditioner = None
                if arm:
                    from .market_conditioner import conditioner_for_arm
                    blocks = release.serving_blocks(views, bucket_factory=_get_bucket) if release.arm_blocks(arm) else {}
                    conditioner, reason = conditioner_for_arm(arm, blocks)
                    if reason or conditioner is None:
                        raise ValueError(f"variant_challenger_serving_market_conditioner_failed:{reason or 'missing'}")
                stock_block = None
                if variants.variant_requires_stock_block(alias):
                    stock_block = release.serving_stock_block(views, bucket_factory=_get_bucket)

                X_full, _out_names, transform_rec = variants.serving_transform_batch(
                    alias,
                    kept_matrix,
                    day_names,
                    signal_date=signal_date,
                    symbols=kept_syms,
                    meta=meta,
                    conditioner=conditioner,
                    stock_block=stock_block,
                    min_universe_size=len(kept_syms),
                    expected_universe_symbols=kept_syms,
                )
                unmapped_set = set(transform_rec.get("unmapped_symbols") or ())
                valid_indices = [i for i, s in enumerate(kept_syms) if s not in unmapped_set]
                valid_syms = [kept_syms[i] for i in valid_indices]
                for sym in unmapped_set:
                    row_error_by_sym[sym] = "crash_state_row_unmapped"

                score_by_sym: dict[str, float] = {}
                if valid_syms:
                    preds_valid = np.asarray(model_obj.predict(X_full[valid_indices]), dtype=np.float64).reshape(-1)
                    if len(preds_valid) != len(valid_syms):
                        raise ValueError(
                            f"variant_challenger_serving_prediction_length_mismatch:{len(preds_valid)}!={len(valid_syms)}"
                        )
                    score_by_sym = {sym: float(pred) for sym, pred in zip(valid_syms, preds_valid)}
                cached_day = (score_by_sym, row_error_by_sym)
                day_cache[cache_key] = cached_day

            score_by_sym, row_error_by_sym = cached_day
            for ctx in contexts:
                sym = str(getattr(ctx.req, "symbol", "") or "").strip()
                excl_reason = variants.serving_exclusion(alias, sym)
                if excl_reason:
                    _record_feature_error(ctx, f"{alias}: {excl_reason}")
                    continue
                if sym in row_error_by_sym:
                    _record_feature_error(ctx, f"{alias}: {row_error_by_sym[sym]}")
                    continue
                if sym not in score_by_sym:
                    _record_feature_error(ctx, f"{alias}: variant_challenger_symbol_missing_from_prep:{sym}")
                    continue
                _record_feature_score(ctx, alias, score_by_sym[sym])
        except Exception as exc:  # noqa: BLE001 - this alias only.
            for ctx in contexts:
                _record_feature_error(ctx, f"{alias}: {exc}")


def _apply_active8_shadow_feature_predictions(
    contexts: list[_FeatureBatchContext],
    pool: dict,
    *,
    feature_source: dict[str, Any] | None = None,
    signal_date: str | None = None,
    require_full_market_graph: bool = False,
    bucket: Any = None,
) -> None:
    """Run selected registry candidates with zero production effect."""
    for model_name in _active8_shadow_candidate_names(pool):
        if model_name in {"DLinear", "TimeXer", "PatchTST", "iTransformer"}:
            continue
        try:
            entry = _active8_shadow_candidate_entry(model_name, pool)
            if model_name in {"LightGBM", "XGBoost", "ExtraTrees"}:
                model_obj, meta = _load_feature_artifact(
                    model_name,
                    explicit_path=str(entry["gcs_path"]),
                    explicit_metadata_path=str(entry["metadata_path"]),
                    expected_version=str(entry["version"]),
                    expected_artifact_id=str(entry["serving_artifact_id"]),
                    expected_checksum=str(entry["checksum"]),
                    require_governed_artifact=True,
                )
                if model_obj is None:
                    raise RuntimeError("governed candidate artifact not found")
                _apply_artifact_batch_predictions(
                    contexts,
                    model_name,
                    model_obj,
                    meta,
                    challenger=True,
                )
                continue

            candidate_pool = _active8_shadow_candidate_pool(model_name, pool)
            if model_name == "TabM":
                from .tabm_batch_runtime import (
                    load_tabm_artifact,
                    predict_tabm_scores,
                )

                artifact = load_tabm_artifact(pool=candidate_pool)
                rows: list[tuple[_FeatureBatchContext, np.ndarray]] = []
                for ctx in contexts:
                    try:
                        rows.append((ctx, _align_latest_features(ctx, artifact.metadata)))
                    except Exception as exc:  # noqa: BLE001
                        _record_feature_error(
                            ctx,
                            f"{model_name}: shadow {exc}",
                            challenger=True,
                        )
                if rows:
                    scores = predict_tabm_scores(
                        artifact,
                        features=np.vstack([row for _ctx, row in rows]),
                    )
                    for (ctx, _row), score in zip(rows, scores):
                        _record_feature_score(
                            ctx,
                            model_name,
                            score,
                            challenger=True,
                        )
                continue

            if model_name == "GNN":
                from .gnn_batch_runtime import (
                    load_graphsage_artifact,
                    predict_graphsage_scores,
                )

                artifact = load_graphsage_artifact(pool=candidate_pool)
                rows = []
                for ctx in contexts:
                    try:
                        rows.append((ctx, _align_latest_features(ctx, artifact.metadata)))
                    except Exception as exc:  # noqa: BLE001
                        _record_feature_error(
                            ctx,
                            f"{model_name}: shadow {exc}",
                            challenger=True,
                        )
                if rows:
                    node_features = np.vstack([row for _ctx, row in rows])
                    context_records = [
                        _build_gnn_similarity_context_record(ctx.req)
                        for ctx, _row in rows
                    ]
                    full_market_universe = _resolve_gnn_full_market_universe(
                        artifact_metadata=artifact.metadata,
                        feature_source=feature_source,
                        signal_date=signal_date,
                        require_full_market_graph=require_full_market_graph,
                        bucket=bucket,
                    )
                    if full_market_universe is not None:
                        from .gnn_batch_runtime import predict_graphsage_full_market_scores

                        scores, _graph_report = predict_graphsage_full_market_scores(
                            artifact,
                            candidate_symbols=[
                                str(getattr(ctx.req, "symbol", "") or "").strip()
                                for ctx, _row in rows
                            ],
                            candidate_features=node_features,
                            candidate_sectors=[
                                str((rec.get("sector_factor") or {}).get("sector_key") or "")
                                for rec in context_records
                            ],
                            full_market_universe=full_market_universe,
                        )
                    else:
                        scores, _graph_report = predict_graphsage_scores(
                            artifact,
                            node_features=node_features,
                            price_series=[
                                getattr(ctx.req, "prices", []) or []
                                for ctx, _row in rows
                            ],
                            context_records=context_records,
                        )
                    for (ctx, _row), score in zip(rows, scores):
                        _record_feature_score(
                            ctx,
                            model_name,
                            score,
                            challenger=True,
                        )
                continue
            raise RuntimeError("unsupported Active-8 shadow model family")
        except Exception as exc:  # noqa: BLE001 - candidate cannot block champions.
            for ctx in contexts:
                _record_feature_error(
                    ctx,
                    f"{model_name}: Active-8 shadow {type(exc).__name__}: {exc}",
                    challenger=True,
                )


def _summarize_result_errors(results: list[dict | None], *, limit: int = 5) -> dict:
    counts: dict[str, int] = {}
    for item in results or []:
        if not isinstance(item, dict) or not item.get("error"):
            continue
        message = str(item.get("error") or "").strip() or "unknown error"
        counts[message] = counts.get(message, 0) + 1
    ranked = sorted(counts.items(), key=lambda pair: (-pair[1], pair[0]))
    return {
        "error_count": sum(counts.values()),
        "unique_error_count": len(counts),
        "top_errors": [
            {"error": message, "count": count}
            for message, count in ranked[: max(1, int(limit))]
        ],
    }


def _model_pool_status(pool: dict | None) -> dict[str, str]:
    from .prediction_runtime import _pool_model_order, _require_model_pool_contract

    pool_models, formal_slots = _require_model_pool_contract(pool, stage="batch_model_pool_status")

    def resolve(name: str) -> str:
        if isinstance(pool_models.get(name), dict):
            entry = pool_models.get(name) or {}
            status = str(entry.get("status") or "").strip()
            if not status:
                raise ModelPoolUnavailable(f"model_pool status missing for {name}")
            if entry.get("serving_eligible") is False or str(entry.get("serving_block_reason") or "").strip():
                return "challenger"
            return status
        slot = formal_slots.get(name) if isinstance(formal_slots, dict) else None
        if isinstance(slot, dict):
            slot_status = str(slot.get("status") or "").strip()
            try:
                vote_weight = float(slot.get("vote_weight") or 0.0)
            except (TypeError, ValueError):
                vote_weight = 0.0
            direct_prediction = bool(slot.get("direct_prediction")) or vote_weight > 0.0
            if direct_prediction and slot_status in {"production_adapter_active", "active"}:
                return "retired"
            return "retired"
        raise ModelPoolUnavailable(f"model_pool status missing for {name}")

    return {name: resolve(name) for name in _pool_model_order(pool_models, pool.get("model_order"))}


def _require_model_status(model_status: dict[str, str], model_name: str) -> str:
    status = str((model_status or {}).get(model_name) or "").strip()
    if not status:
        raise ModelPoolUnavailable(f"model_pool status missing for {model_name}")
    return status


def _active_feature_core_models(pool: dict) -> tuple[str, ...]:
    from .prediction_runtime import _FEATURE_MODEL_NAMES_V2

    model_status = _model_pool_status(pool)
    return tuple(
        name
        for name in _FEATURE_MODEL_NAMES_V2
        if name != "GNN"
        and _require_model_status(model_status, name) in {"active", "degraded"}
    )


BATCH_CONTEXT_ERROR_KEY = "_batch_feature_context_error"


def _feature_core_coverage_error(override: dict) -> str | None:
    from .prediction_runtime import _BATCH_FEATURE_RANK_SCORES_KEY, _BATCH_MODEL_POOL_KEY

    if BATCH_CONTEXT_ERROR_KEY in override:
        return override[BATCH_CONTEXT_ERROR_KEY]

    pool = override.get(_BATCH_MODEL_POOL_KEY)
    scores = override.get(_BATCH_FEATURE_RANK_SCORES_KEY)
    scores = scores if isinstance(scores, dict) else {}
    ensemble = (pool or {}).get("active8_ensemble") if isinstance(pool, dict) else None
    from .active8_ensemble_runtime import R33_KIND
    if isinstance(ensemble, dict) and ensemble.get("kind") == R33_KIND:
        # R33: a model missing for this symbol is z=0 downstream (denominator seven), so the
        # row keeps its other scores; the controller's rank pool unscores a name none of the
        # seven scored (NEW-1030-06).
        return None
    missing_or_invalid = [
        name
        for name in _active_feature_core_models(pool)
        if name not in scores
        or not np.isfinite(float(scores.get(name)))
    ]
    if not missing_or_invalid:
        return None
    return (
        "active_feature_model_coverage_incomplete:missing_or_invalid="
        + ",".join(missing_or_invalid)
    )


def _build_feature_model_batch_runtime_overrides(
    requests: list[Any],
    *,
    pool_snapshot: dict | None = None,
    feature_source: dict[str, Any] | None = None,
    signal_date: str | None = None,
    require_full_market_graph: bool = False,
    bucket: Any = None,
) -> list[dict]:
    from .prediction_runtime import (
        _BATCH_CHALLENGER_MODEL_ERRORS_KEY,
        _BATCH_CHALLENGER_RANK_SCORES_KEY,
        _BATCH_FEATURE_CONTEXT_KEY,
        _BATCH_FEATURE_MODEL_ERRORS_KEY,
        _BATCH_FEATURE_RANK_SCORES_KEY,
        _BATCH_MODEL_POOL_KEY,
        _FEATURE_MODEL_NAMES_V2,
    )

    from .r33_prep_rows import require_bound
    require_bound(pool_snapshot)
    # HL2-1b: one symbol whose feature row cannot be built is that symbol's error,
    # not the chunk's (the GNN path already isolates it the same way).
    contexts: list[_FeatureBatchContext] = []
    context_errors: dict[int, str] = {}
    for position, req in enumerate(requests):
        try:
            contexts.append(_build_feature_batch_context(req))
        except Exception as exc:  # noqa: BLE001
            context_errors[position] = f"feature_context_failed:{type(exc).__name__}:{exc}"
    pool = pool_snapshot if pool_snapshot is not None else _load_model_pool()
    model_status = _model_pool_status(pool)
    for model_name in _FEATURE_MODEL_NAMES_V2:
        # Outside the R33 roster (e.g. XGBoost); _model_pool_status already holds every roster model.
        if model_name == "GNN" or model_name not in model_status:
            continue
        if model_name == "TabM":
            _apply_tabm_torch_batch_predictions(contexts, pool, model_status)
            continue
        try:
            status = _require_model_status(model_status, model_name)
        except ModelPoolUnavailable as exc:
            for ctx in contexts:
                _record_feature_error(ctx, f"{model_name}: {exc}")
            continue
        if status in ("retired", "challenger"):
            for ctx in contexts:
                _record_feature_error(ctx, f"{model_name}: skipped by model_pool status={status}")
            continue
        try:
            identity = _active_model_artifact_identity(model_name, pool)
            model_obj, meta = _load_feature_artifact(
                model_name,
                explicit_path=identity["artifact_path"],
                explicit_metadata_path=identity["metadata_path"],
                expected_version=identity["version"],
                expected_artifact_id=identity["artifact_id"],
                expected_checksum=identity["checksum"],
                require_governed_artifact=True,
            )
        except Exception as exc:  # noqa: BLE001
            for ctx in contexts:
                _record_feature_error(ctx, f"{model_name}: {exc}")
            continue
        if model_obj is None:
            for ctx in contexts:
                _record_feature_error(ctx, f"{model_name}: not found in GCS")
            continue
        _apply_artifact_batch_predictions(contexts, model_name, model_obj, meta)
    _apply_market_challenger_predictions(contexts, pool, model_status)
    _apply_variant_challenger_predictions(contexts, pool, model_status)

    if pool:
        for model_name in _shadow_challenger_names(pool):
            try:
                if (
                    str(pool.get("source_of_truth") or "")
                    == "frozen_pipeline_modal_serving_manifest"
                ):
                    identity = _shadow_model_artifact_identity(model_name, pool)
                    shadow_path = identity["artifact_path"]
                    model_obj, meta = _load_feature_artifact(
                        model_name,
                        explicit_path=identity["artifact_path"],
                        explicit_metadata_path=identity["metadata_path"],
                        expected_version=identity["version"],
                        expected_artifact_id=identity["artifact_id"],
                        expected_checksum=identity["checksum"],
                        require_governed_artifact=True,
                    )
                else:
                    shadow_path = _get_pool_shadow_challenger_path(model_name, pool=pool)
                    if not shadow_path:
                        continue
                    model_obj, meta = _load_feature_artifact(
                        model_name,
                        explicit_path=shadow_path,
                    )
            except Exception as exc:  # noqa: BLE001
                for ctx in contexts:
                    _record_feature_error(ctx, f"{model_name}: shadow {exc}", challenger=True)
                continue
            if model_obj is None:
                for ctx in contexts:
                    _record_feature_error(
                        ctx,
                        f"{model_name}: shadow artifact missing at {shadow_path}",
                        challenger=True,
                    )
                continue
            _apply_artifact_batch_predictions(contexts, model_name, model_obj, meta, challenger=True)

    if feature_source is not None or signal_date is not None or require_full_market_graph or bucket is not None:
        _apply_active8_shadow_feature_predictions(
            contexts,
            pool,
            feature_source=feature_source,
            signal_date=signal_date,
            require_full_market_graph=require_full_market_graph,
            bucket=bucket,
        )
    else:
        _apply_active8_shadow_feature_predictions(contexts, pool)
    _record_pit_views(contexts)

    built = iter([
        {
            _BATCH_FEATURE_CONTEXT_KEY: {
                "x_latest": ctx.x_latest,
                "feature_names": list(ctx.feature_names),
            },
            _BATCH_FEATURE_RANK_SCORES_KEY: dict(ctx.rank_scores),
            _BATCH_FEATURE_MODEL_ERRORS_KEY: list(ctx.model_errors),
            _BATCH_CHALLENGER_RANK_SCORES_KEY: dict(ctx.challenger_rank_scores),
            _BATCH_CHALLENGER_MODEL_ERRORS_KEY: list(ctx.challenger_errors),
            _BATCH_MODEL_POOL_KEY: pool,
        }
        for ctx in contexts
    ])
    return [
        {BATCH_CONTEXT_ERROR_KEY: context_errors[position]} if position in context_errors else next(built)
        for position in range(len(requests))
    ]


def predict_gnn_graphsage_batch(
    payloads: list[dict],
    *,
    pool_snapshot: dict | None = None,
    feature_source: dict[str, Any] | None = None,
    signal_date: str | None = None,
    require_full_market_graph: bool = False,
    bucket: Any = None,
) -> dict:
    """Run GNN GraphSAGE over the full-market graph and emit candidate scores.

    This endpoint intentionally lives outside predict_batch_v2 chunking because
    GraphSAGE needs cross-stock graph context to build graph edges.
    """
    from .r33_prep_rows import require_bound
    require_bound(pool_snapshot)
    request_cls, _predict_fn = _runtime()
    contexts: list[_FeatureBatchContext] = []
    results: list[dict | None] = [None] * len(payloads or [])
    for idx, payload in enumerate(payloads or []):
        try:
            req = request_cls(**payload)
            contexts.append(_build_feature_batch_context(req))
        except Exception as exc:  # noqa: BLE001
            results[idx] = _error_result(payload, exc)

    if contexts:
        pool = pool_snapshot if pool_snapshot is not None else _load_model_pool()
        model_status = _model_pool_status(pool)
        if feature_source is not None or signal_date is not None or require_full_market_graph or bucket is not None:
            _apply_gnn_batch_context_predictions(
                contexts,
                pool,
                model_status,
                feature_source=feature_source,
                signal_date=signal_date,
                require_full_market_graph=require_full_market_graph,
                bucket=bucket,
            )
        else:
            _apply_gnn_batch_context_predictions(contexts, pool, model_status)

        context_idx = 0
        for idx, current in enumerate(results):
            if current is not None:
                continue
            ctx = contexts[context_idx]
            context_idx += 1
            score = ctx.rank_scores.get("GNN")
            if score is None:
                results[idx] = {
                    "stock_id": getattr(ctx.req, "stock_id", 0),
                    "symbol": getattr(ctx.req, "symbol", "?"),
                    "error": "; ".join(ctx.model_errors or ["GNN: no score emitted"]),
                }
                continue
            graph_report = (getattr(ctx.req, "runtime_options", {}) or {}).get("gnn_batch_context") or {}
            results[idx] = {
                "stock_id": getattr(ctx.req, "stock_id", 0),
                "symbol": getattr(ctx.req, "symbol", "?"),
                "rank_score": _clip_rank(score),
                "confidence": 0.5,
                "model": "GNN",
                "runtime": "graphsage_full_universe",
                "graph_context": graph_report,
                "source": "gnn_graphsage_universal_predict",
            }

    output = [item for item in results if item is not None]
    error_summary = _summarize_result_errors(output)
    pit_serving = _pit_serving_metrics(contexts)
    return {
        "results": output,
        "n_input": len(payloads or []),
        "n_success": sum(1 for item in output if not item.get("error")),
        "n_error": sum(1 for item in output if item.get("error")),
        "error_summary": error_summary,
        "metrics": {
            "runtime": "graphsage_full_universe",
            "contract": "gnn_graphsage_universal_predict_v1",
            "error_summary": error_summary,
            **({"pit_serving": pit_serving} if pit_serving else {}),
        },
    }


def _copy_request_with_runtime_overrides(req: Any, overrides: dict) -> Any:
    runtime_options = dict(getattr(req, "runtime_options", {}) or {})
    runtime_options.update(overrides)
    if hasattr(req, "model_copy"):
        return req.model_copy(update={"runtime_options": runtime_options})
    copied = req.__class__(**getattr(req, "__dict__", {}))
    copied.runtime_options = runtime_options
    return copied




def _error_result(payload: dict, exc: Exception) -> dict:
    return {
        "stock_id": payload.get("stock_id", 0),
        "symbol": payload.get("symbol", "?"),
        "error": f"{type(exc).__name__}: {exc}",
        "signal": "NO_SIGNAL",
        "direction": "neutral",
        "confidence": 0.0,
    }


def _predict_serial(payloads: list[dict], request_cls: Any, predict_fn: Any) -> list[dict]:
    results: list[dict] = []
    for payload in payloads or []:
        try:
            req = request_cls(**payload)
            results.append(predict_fn(req))
        except Exception as exc:  # noqa: BLE001 - one bad symbol must not kill the batch.
            results.append(_error_result(payload, exc))
    return results


def preload_batch_artifacts(
    payloads: list[dict],
    *,
    pool_snapshot: dict | None = None,
) -> dict:
    """Warm container-local artifact cache once before the per-symbol loop."""
    if not payloads:
        return {
            "active_attempted": 0,
            "active_loaded": 0,
            "challenger_attempted": 0,
            "challenger_loaded": 0,
            "errors": [],
        }

    from .prediction_runtime import _FEATURE_MODEL_NAMES_V2

    try:
        from .model_serving_contract import load_pool

        pool = pool_snapshot if pool_snapshot is not None else load_pool()
        model_status = _model_pool_status(pool)
    except Exception as exc:  # noqa: BLE001 - telemetry reports typed serving failure.
        return {
            "active_attempted": 0,
            "active_loaded": 0,
            "challenger_attempted": 0,
            "challenger_loaded": 0,
            "errors": [f"model_pool_resolution_failed: {type(exc).__name__}: {exc}"],
        }
    active_models = [
        name
        for name in _FEATURE_MODEL_NAMES_V2
        if name not in {"GNN", "TabM"}
        # Outside the R33 roster (e.g. XGBoost); _model_pool_status already holds every roster model.
        and name in model_status
        and _require_model_status(model_status, name) not in {"retired", "challenger"}
    ]
    errors: list[str] = []
    active_loaded = 0
    challenger_loaded = 0
    challenger_attempted = 0
    tabm_attempted = 0

    try:
        from .model_store import load_model
    except Exception as exc:  # noqa: BLE001 - telemetry must not block prediction.
        return {
            "active_attempted": len(active_models),
            "active_loaded": 0,
            "challenger_attempted": 0,
            "challenger_loaded": 0,
            "errors": [f"preload_import_failed: {type(exc).__name__}: {exc}"],
        }

    for model_name in active_models:
        try:
            identity = _active_model_artifact_identity(model_name, pool)
            model_obj, _meta = load_model(
                0,
                model_name,
                explicit_path=identity["artifact_path"],
                explicit_metadata_path=identity["metadata_path"],
                expected_version=identity["version"],
                expected_artifact_id=identity["artifact_id"],
                expected_checksum=identity["checksum"],
                require_governed_artifact=True,
            )
            if model_obj is not None:
                active_loaded += 1
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{model_name}: {type(exc).__name__}: {exc}")

    try:
        if _require_model_status(model_status, "TabM") not in {"retired", "challenger"}:
            tabm_attempted = 1
            from .tabm_batch_runtime import load_tabm_artifact

            load_tabm_artifact(pool=pool)
            active_loaded += 1
    except Exception as exc:  # noqa: BLE001 - preload telemetry only.
        errors.append(f"TabM: {type(exc).__name__}: {exc}")

    return {
        "active_attempted": len(active_models) + tabm_attempted,
        "active_loaded": active_loaded,
        "challenger_attempted": challenger_attempted,
        "challenger_loaded": challenger_loaded,
        "errors": errors,
    }


def predict_stock_v2_batch(
    payloads: list[dict],
    *,
    pool_snapshot: dict | None = None,
    feature_source: dict[str, Any] | None = None,
    signal_date: str | None = None,
    require_full_market_graph: bool = False,
    bucket: Any = None,
) -> list[dict]:
    request_cls, predict_fn = _runtime()
    if not payloads:
        return []
    if not _true_batch_enabled() or not _is_real_runtime(request_cls, predict_fn):
        return _predict_serial(payloads, request_cls, predict_fn)

    requests_by_position: dict[int, Any] = {}
    results: list[dict | None] = [None] * len(payloads)
    for idx, payload in enumerate(payloads):
        try:
            requests_by_position[idx] = request_cls(**payload)
        except Exception as exc:  # noqa: BLE001 - one bad symbol must not kill the batch.
            results[idx] = _error_result(payload, exc)

    valid_positions = list(requests_by_position)
    if valid_positions:
        valid_requests = [requests_by_position[idx] for idx in valid_positions]
        try:
            extra_gnn_kwargs: dict[str, Any] = {}
            if feature_source is not None or signal_date is not None or require_full_market_graph or bucket is not None:
                extra_gnn_kwargs = {
                    "feature_source": feature_source,
                    "signal_date": signal_date,
                    "require_full_market_graph": require_full_market_graph,
                    "bucket": bucket,
                }
            if pool_snapshot is None:
                overrides_by_request = _build_feature_model_batch_runtime_overrides(
                    valid_requests,
                    **extra_gnn_kwargs,
                )
            else:
                overrides_by_request = _build_feature_model_batch_runtime_overrides(
                    valid_requests,
                    pool_snapshot=pool_snapshot,
                    **extra_gnn_kwargs,
                )
            if len(overrides_by_request) != len(valid_requests):
                raise RuntimeError(
                    "batch override cardinality mismatch: "
                    f"{len(overrides_by_request)} != {len(valid_requests)}"
                )
            ready_pairs: list[tuple[int, Any]] = []
            for idx, req, overrides in zip(
                valid_positions,
                valid_requests,
                overrides_by_request,
            ):
                coverage_error = _feature_core_coverage_error(overrides)
                if coverage_error:
                    results[idx] = _error_result(
                        payloads[idx],
                        RuntimeError(coverage_error),
                    )
                    continue
                ready_pairs.append((
                    idx,
                    _copy_request_with_runtime_overrides(req, overrides),
                ))
            valid_positions = [idx for idx, _req in ready_pairs]
            valid_requests = [req for _idx, req in ready_pairs]
        except Exception as exc:
            error = RuntimeError(
                f"batch_override_build_failed:{type(exc).__name__}:{exc}"
            )
            for idx in valid_positions:
                results[idx] = _error_result(payloads[idx], error)
            print(
                f"[BatchPrediction] override_build_failed count={len(valid_positions)} "
                f"error={type(exc).__name__}:{exc}",
                flush=True,
            )
            return [result for result in results if result is not None]

        if not valid_requests:
            return [result for result in results if result is not None]

        finalize_started = time.time()
        finalize_total = len(valid_requests)
        workers = max(
            1,
            min(
                8,
                finalize_total,
                int(os.environ.get("PREDICT_BATCH_V2_FINALIZE_WORKERS", "4")),
            ),
        )
        print(
            f"[BatchPrediction] finalize_start count={finalize_total} "
            f"mode=parallel_shared_context workers={workers}",
            flush=True,
        )
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {
                executor.submit(predict_fn, req): idx
                for idx, req in zip(valid_positions, valid_requests)
            }
            for completed, future in enumerate(as_completed(futures), start=1):
                idx = futures[future]
                try:
                    results[idx] = future.result()
                except Exception as exc:  # noqa: BLE001
                    results[idx] = _error_result(payloads[idx], exc)
                if completed == finalize_total or completed % 16 == 0:
                    print(
                        f"[BatchPrediction] finalize_progress completed={completed}/{finalize_total} "
                        f"elapsed_s={time.time() - finalize_started:.3f}",
                        flush=True,
                    )

    return [result for result in results if result is not None]


def predict_stock_v2_batch_with_metrics(
    payloads: list[dict],
    *,
    pool_snapshot: dict | None = None,
    feature_source: dict[str, Any] | None = None,
    signal_date: str | None = None,
    require_full_market_graph: bool = False,
    bucket: Any = None,
) -> dict:
    """Run batch prediction and expose container cache telemetry."""
    before = _get_model_cache_stats()
    ft_before = _get_ft_runtime_cache_stats()
    preload_t0 = time.time()
    if pool_snapshot is None:
        preload = preload_batch_artifacts(payloads or [])
    else:
        preload = preload_batch_artifacts(
            payloads or [],
            pool_snapshot=pool_snapshot,
        )
    preload_elapsed_s = round(time.time() - preload_t0, 3)
    after_preload = _get_model_cache_stats()
    predict_t0 = time.time()
    pit_contexts: list = []
    report_contexts: list = []
    token = _PIT_SERVING_TELEMETRY.set(pit_contexts)
    report_token = _SERVING_REPORT_TELEMETRY.set(report_contexts)
    extra_gnn_kwargs: dict[str, Any] = {}
    if feature_source is not None or signal_date is not None or require_full_market_graph or bucket is not None:
        extra_gnn_kwargs = {
            "feature_source": feature_source,
            "signal_date": signal_date,
            "require_full_market_graph": require_full_market_graph,
            "bucket": bucket,
        }
    try:
        if pool_snapshot is None:
            results = predict_stock_v2_batch(payloads, **extra_gnn_kwargs)
        else:
            results = predict_stock_v2_batch(
                payloads,
                pool_snapshot=pool_snapshot,
                **extra_gnn_kwargs,
            )
    finally:
        _SERVING_REPORT_TELEMETRY.reset(report_token)
        _PIT_SERVING_TELEMETRY.reset(token)
    pit_serving = _pit_serving_metrics(pit_contexts)
    predict_elapsed_s = round(time.time() - predict_t0, 3)
    after = _get_model_cache_stats()
    ft_after = _get_ft_runtime_cache_stats()
    total_delta = _stats_delta(after, before)
    coverage_error_count = sum(
        1
        for row in results
        if "active_feature_model_coverage_incomplete"
        in str(row.get("error") or "")
    )
    return {
        "results": results,
        "metrics": {
            "batch": {
                "n_input": len(payloads or []),
                "n_error": sum(1 for r in results if r.get("error")),
                "contract": "modal_predict_batch_v2_shared_serving_context_v4",
                "finalize_mode": "parallel_signal_only_shared_serving_context",
                "active_feature_model_coverage": {
                    "status": "pass" if coverage_error_count == 0 else "fail",
                    "error_count": coverage_error_count,
                },
            },
            "preload": preload,
            "timing": {
                "preload_elapsed_s": preload_elapsed_s,
                "predict_loop_elapsed_s": predict_elapsed_s,
                "total_elapsed_s": round(preload_elapsed_s + predict_elapsed_s, 3),
            },
            "model_cache": {
                **total_delta,
                "preload_delta": _stats_delta(after_preload, before),
                "total_delta": total_delta,
                "after": after,
            },
            "ft_runtime_cache": {
                "hits": int(ft_after.get("hits", 0) or 0) - int(ft_before.get("hits", 0) or 0),
                "misses": int(ft_after.get("misses", 0) or 0) - int(ft_before.get("misses", 0) or 0),
                "after": ft_after,
            },
            **({"pit_serving": pit_serving} if pit_serving else {}),
            "serving_report": _serving_report(report_contexts, results),
        },
    }


def predict_stock_v2_chunked_with_metrics(
    payloads: list[dict],
    *,
    chunk_size: int,
    batch_contract: dict | None = None,
    pool_snapshot: dict | None = None,
    feature_source: dict[str, Any] | None = None,
    signal_date: str | None = None,
    require_full_market_graph: bool = False,
    bucket: Any = None,
) -> dict:
    """Freeze one governed pool snapshot across every chunk in a Modal bundle."""
    chunk_size = max(1, int(chunk_size))
    chunks = [
        payloads[index:index + chunk_size]
        for index in range(0, len(payloads), chunk_size)
    ]
    results: list[dict] = []
    batch_responses: list[dict] = []
    resolved_pool = (
        pool_snapshot
        if pool_snapshot is not None
        else _load_model_pool()
    ) if payloads else pool_snapshot
    from .r33_prep_rows import require_bound
    require_bound(resolved_pool)  # a stage-level failure, not one error row per chunk

    def chunk_error_rows(chunk: list[dict], reason: str) -> list[dict]:
        return [
            {
                "stock_id": item.get("stock_id", 0) if isinstance(item, dict) else 0,
                "symbol": item.get("symbol", "?") if isinstance(item, dict) else "?",
                "error": reason,
                "signal": "NO_SIGNAL",
                "direction": "neutral",
                "confidence": 0.0,
            }
            for item in chunk
        ]

    extra_gnn_kwargs: dict[str, Any] = {}
    if feature_source is not None or signal_date is not None or require_full_market_graph or bucket is not None:
        extra_gnn_kwargs = {
            "feature_source": feature_source,
            "signal_date": signal_date,
            "require_full_market_graph": require_full_market_graph,
            "bucket": bucket,
        }

    for chunk in chunks:
        try:
            batch = predict_stock_v2_batch_with_metrics(
                chunk,
                pool_snapshot=resolved_pool,
                **extra_gnn_kwargs,
            )
            batch_responses.append(batch)
            chunk_results = batch.get("results") if isinstance(batch, dict) else None
            if isinstance(chunk_results, list) and len(chunk_results) == len(chunk):
                results.extend(chunk_results)
            else:
                results.extend(chunk_error_rows(
                    chunk,
                    "predict_batch_v2 returned invalid payload",
                ))
        except Exception as exc:  # noqa: BLE001
            reason = f"predict_batch_v2 chunk error: {type(exc).__name__}: {exc}"
            results.extend(chunk_error_rows(chunk, reason))

    return {
        "results": results,
        "n_input": len(payloads),
        "n_error": sum(1 for row in results if row.get("error")),
        "chunk_count": len(chunks),
        "chunk_size": chunk_size,
        "batch_contract": batch_contract or {},
        "batch_metrics": [
            batch.get("metrics") or {}
            for batch in batch_responses
        ],
    }
