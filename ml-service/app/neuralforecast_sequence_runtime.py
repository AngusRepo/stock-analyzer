"""NeuralForecast-backed sequence artifact runtime for PatchTST/iTransformer."""

from __future__ import annotations
from .formal_feature_contract import payload_semantic

from importlib.metadata import version as package_version

import contextlib
import hashlib
import io
import json
import logging
import os
import shutil
import tempfile
import time
import warnings
import zipfile
from bisect import bisect_right
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import Any

import numpy as np

from .model_store import _get_bucket
from .prep_lineage import (
    attach_prep_lineage_aliases,
    collect_prep_lineage,
    validate_prep_lineage_for_registration,
)

from .research_benchmarks.common import cpcv_proxy_pbo, data_slice_report, direction_accuracy, load_sequence_dataset, rank_ic
from .sequence_training import (
    CANONICAL_ROUNDTRIP_COST_BPS,
    SEQUENCE_RETURN_SEMANTIC_VERSION,
    build_sequence_window_dataset,
    canonical_session_calendar,
)
from .sequence_semantic_contract import (
    RANK_IC_SEMANTIC_VERSION,
    SEQUENCE_WINDOW_SEMANTIC_CALENDAR_FFILL_V1,
    resolve_sequence_window_semantic,
)
from .model_validation import build_model_cpcv_evidence
from .oof_lineage import date_market_rank_ic_evidence
from .artifact_contract import ArtifactValidationError, verify_artifact_bytes
from .training_reproducibility import configure_training_reproducibility
from .training_policy import (
    build_model_feature_policy_metadata,
    build_model_training_config_attestation,
)

logger = logging.getLogger(__name__)

DEFAULT_SEQ_LEN = 512
DEFAULT_PRED_LEN = 5
DEFAULT_MAX_STEPS = 30
DEFAULT_BATCH_SIZE = 128
DEFAULT_MAX_SERIES = 0
DEFAULT_BATCH_COUNT = 5
OOF_MIN_PANEL_OBSERVED_RATIO = 0.95
_RUNTIME_CONFIGURED = False
MODEL_CONFIG: dict[str, dict[str, str]] = {
    "PatchTST": {
        "nf_model_name": "PatchTST",
        "gcs_prefix": "universal/patchtst",
        "artifact_schema": "neuralforecast_patchtst_universal_v1",
        "model_type": "time_series_transformer_neuralforecast_patchtst",
        "default_seq_len": "512",
    },
    "iTransformer": {
        "nf_model_name": "iTransformer",
        "gcs_prefix": "universal/itransformer",
        "artifact_schema": "neuralforecast_itransformer_universal_v1",
        "model_type": "time_series_transformer_neuralforecast_itransformer",
        "default_seq_len": "512",
    },
}

NF_MODEL_DEFAULTS: dict[str, dict[str, Any]] = {
    "PatchTST": {
        "learning_rate": 1e-4,
        "windows_batch_size": 1024,
        "inference_windows_batch_size": 1024,
        "scaler_type": "identity",
        "step_size": 1,
        "patch_len": 16,
        "stride": 8,
        "revin": True,
        "hidden_size": 128, "encoder_layers": 3, "n_heads": 16,
        "linear_hidden_size": 256, "dropout": 0.2,
    },
    "iTransformer": {
        "hidden_size": 512, "n_heads": 8, "e_layers": 2, "d_ff": 2048,
        "dropout": 0.1, "use_norm": True,
        "learning_rate": 1e-3,
        "windows_batch_size": 32,
        "inference_windows_batch_size": 32,
        "scaler_type": "identity",
        "step_size": 1,
    },
}


def _resolve_nf_training_options(payload: dict[str, Any], model_name: str) -> dict[str, Any]:
    defaults = dict(NF_MODEL_DEFAULTS[model_name])
    for key, caster in (
        ("learning_rate", float),
        ("windows_batch_size", int),
        ("inference_windows_batch_size", int),
        ("step_size", int),
        ("patch_len", int),
        ("stride", int),
        ("hidden_size", int), ("encoder_layers", int), ("n_heads", int),
        ("linear_hidden_size", int), ("e_layers", int), ("d_ff", int), ("dropout", float),
    ):
        if payload.get(key) is not None:
            defaults[key] = caster(payload[key])
    if payload.get("scaler_type") is not None:
        defaults["scaler_type"] = str(payload["scaler_type"])
    if payload.get("use_norm") is not None:
        defaults["use_norm"] = bool(payload["use_norm"])
    if payload.get("revin") is not None:
        defaults["revin"] = bool(payload["revin"])
    history_mode = str(payload.get("oof_training_history_mode") or "minimum_single_window").strip()
    if history_mode not in {"minimum_single_window", "full_pit_history"}:
        raise ValueError(f"oof_training_history_mode_invalid:{history_mode}")
    return {
        **defaults,
        "trainer_deterministic": bool(payload.get("trainer_deterministic", True)),
        "trainer_benchmark": False,
        "oof_training_history_mode": history_mode,
        **({"nf_require_complete_horizon": True} if payload.get("nf_require_complete_horizon") else {}),
    }


OOF_FOLD_MODEL_EVIDENCE_SCHEMA_VERSION = "active8-oof-fold-model-evidence-v1"


def _json_safe(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if isinstance(value, np.generic):
        return _json_safe(value.item())
    if isinstance(value, float) and not np.isfinite(value):
        return None
    return value


def _canonical_json_bytes(payload: dict[str, Any]) -> bytes:
    return json.dumps(
        _json_safe(payload),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def _save_immutable_oof_fold_evidence(
    bucket: Any,
    *,
    path: str,
    evidence: dict[str, Any],
) -> dict[str, Any]:
    unsigned = _json_safe(dict(evidence))
    unsigned.pop("evidence_checksum", None)
    evidence_checksum = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()
    payload = {**unsigned, "evidence_checksum": evidence_checksum}
    raw = _canonical_json_bytes(payload)
    blob = bucket.blob(path)

    def verify_existing() -> dict[str, Any]:
        existing = json.loads(blob.download_as_bytes().decode("utf-8").lstrip("\ufeff"))
        stored_checksum = str(existing.pop("evidence_checksum", "")).removeprefix("sha256:")
        actual_checksum = hashlib.sha256(_canonical_json_bytes(existing)).hexdigest()
        if stored_checksum != actual_checksum or stored_checksum != evidence_checksum:
            raise ValueError(f"oof_fold_evidence_immutable_conflict:{path}")
        return {**existing, "evidence_checksum": stored_checksum, "path": path}

    if blob.exists():
        return verify_existing()
    try:
        blob.upload_from_string(raw, content_type="application/json", if_generation_match=0)
    except Exception:
        if blob.exists():
            return verify_existing()
        raise
    return {**payload, "path": path}


def _utc_version() -> str:
    return "v" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")


def _require_model(model_name: str) -> dict[str, str]:
    if model_name not in MODEL_CONFIG:
        raise ValueError(f"unsupported NeuralForecast sequence model: {model_name}")
    return MODEL_CONFIG[model_name]


def default_seq_len_for_model(model_name: str) -> int:
    return int(_require_model(model_name).get("default_seq_len") or DEFAULT_SEQ_LEN)


def _configure_neuralforecast_runtime() -> None:
    global _RUNTIME_CONFIGURED
    if not _RUNTIME_CONFIGURED:
        warnings.filterwarnings(
            "ignore",
            message=r".*isinstance\(treespec, LeafSpec\).*",
            category=UserWarning,
            module=r"pytorch_lightning\.utilities\._pytree",
        )
        logging.getLogger("pytorch_lightning").setLevel(logging.WARNING)
        logging.getLogger("lightning.pytorch").setLevel(logging.WARNING)
        _RUNTIME_CONFIGURED = True
    try:
        import torch

        if torch.cuda.is_available():
            precision = os.environ.get("TORCH_FLOAT32_MATMUL_PRECISION", "high").strip() or "high"
            torch.set_float32_matmul_precision(precision)
    except Exception as exc:  # noqa: BLE001 - runtime tuning must never block training.
        logger.debug("NeuralForecast torch runtime tuning skipped: %s", exc)


def _coerce_close(row: dict[str, Any]) -> list[float]:
    close: list[float] = []
    for value in row.get("close") or row.get("series_close") or row.get("prices") or []:
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            continue
        if np.isfinite(parsed):
            close.append(parsed)
    return close


def _coerce_open(row: dict[str, Any]) -> list[float]:
    open_prices: list[float] = []
    for value in row.get("open") or row.get("series_open") or []:
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return []
        if not np.isfinite(parsed) or parsed <= 0:
            return []
        open_prices.append(parsed)
    return open_prices


def _sequence_series_limit(max_series: int, available: int) -> int:
    """Zero means all eligible series; a positive cap is research-only."""
    if max_series < 0:
        raise ValueError("sequence_max_series_must_be_nonnegative")
    return available if max_series == 0 else max_series


def _resolve_max_series(payload: dict[str, Any]) -> int:
    value = payload.get("max_series")
    if value is None:
        value = (payload.get("data_slice") or {}).get("max_series")
    result = int(DEFAULT_MAX_SERIES if value is None else value)
    _sequence_series_limit(result, 0)
    return result


def _panel_train_eval_rows(
    records: list[dict[str, Any]],
    *,
    seq_len: int,
    pred_len: int,
    max_series: int,
    holdout_offset: int = 0,
    fixed_panel_history: bool = False,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    train_rows: list[dict[str, Any]] = []
    eval_rows: list[dict[str, Any]] = []
    # Reserve one forecast horizon for the point-in-time outcome and another
    # inside the training panel so NeuralForecast can form a supervised window.
    min_history = int(seq_len) + (2 * int(pred_len))
    skipped_short_history = 0
    skipped_label_contract = 0
    considered = 0
    for record in records:
        considered += 1
        if len(eval_rows) >= _sequence_series_limit(max_series, len(records)):
            break
        close = _coerce_close(record)
        open_prices = _coerce_open(record)
        dates = [str(value) for value in (record.get("dates") or [])]
        end = len(close) - max(0, int(holdout_offset))
        close = close[:end]
        open_prices = open_prices[:end]
        if dates and len(dates) >= end:
            dates = dates[:end]
        if len(close) < min_history:
            skipped_short_history += 1
            continue
        if len(open_prices) != len(close) or len(dates) != len(close):
            skipped_label_contract += 1
            continue
        symbol = str(record.get("symbol") or f"series_{len(eval_rows)}")
        train_close = close[:-pred_len]
        actual_close = close[-pred_len:]
        if not train_close or not actual_close:
            continue
        if fixed_panel_history:
            train_close = train_close[-(seq_len + pred_len):]
        for ds_idx, y_value in enumerate(train_close):
            train_rows.append({"unique_id": symbol, "ds": int(ds_idx), "y": float(y_value)})
        eval_rows.append({
            "unique_id": symbol,
            "market": str(record.get("market") or record.get("market_type") or "TW").upper(),
            "last_close": float(train_close[-1]),
            "entry_open": float(open_prices[-pred_len]),
            "actual_last": float(actual_close[-1]),
            "history_len": int(len(close)),
            "signal_date": dates[-pred_len - 1] if len(dates) == len(close) else None,
            "outcome_date": dates[-1] if len(dates) == len(close) else None,
            "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
        })
    return train_rows, eval_rows, {
        "considered_series": int(considered),
        "valid_series": int(len(eval_rows)),
        "skipped_short_history": int(skipped_short_history),
        "skipped_label_contract": int(skipped_label_contract),
        "min_history": int(min_history),
        "seq_len": int(seq_len),
        "pred_len": int(pred_len),
        "max_series": int(max_series),
        "holdout_offset": int(max(0, holdout_offset)),
        "fixed_panel_history": bool(fixed_panel_history),
    }


def _panel_full_train_rows(
    records: list[dict[str, Any]],
    *,
    seq_len: int,
    pred_len: int,
    max_series: int,
    fixed_panel_history: bool = False,
) -> tuple[list[dict[str, Any]], int]:
    rows: list[dict[str, Any]] = []
    valid_series = 0
    for record in records:
        if valid_series >= _sequence_series_limit(max_series, len(records)):
            break
        close = _coerce_close(record)
        min_history = int(seq_len) + int(pred_len)
        if len(close) < min_history:
            continue
        if fixed_panel_history:
            close = close[-min_history:]
        symbol = str(record.get("symbol") or f"series_{valid_series}")
        for ds_idx, y_value in enumerate(close):
            rows.append({"unique_id": symbol, "ds": int(ds_idx), "y": float(y_value)})
        valid_series += 1
    return rows, valid_series


def _filter_panel_to_eval_rows(
    train_rows: list[dict[str, Any]],
    eval_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    eval_ids = {str(row.get("unique_id")) for row in eval_rows if row.get("unique_id") is not None}
    return [row for row in train_rows if str(row.get("unique_id")) in eval_ids]


def _canonical_sequence_calendar(records: list[dict[str, Any]]) -> list[str]:
    return canonical_session_calendar(records)


def _align_close_to_dates(
    dates: list[str],
    closes: list[float],
    target_dates: list[str],
) -> tuple[list[float], float]:
    if len(dates) != len(closes) or not target_dates or not dates:
        return [], 0.0
    values: list[float] = []
    observed = 0
    exact = dict(zip(dates, closes))
    for date in target_dates:
        idx = bisect_right(dates, date) - 1
        if idx < 0:
            return [], 0.0
        values.append(float(closes[idx]))
        observed += int(date in exact)
    return values, observed / len(target_dates)


def _aligned_close_values(record: dict[str, Any], dates: list[str]) -> tuple[list[float], float]:
    source_dates = [str(value)[:10] for value in (record.get("dates") or [])]
    source_close = _coerce_close(record)
    return _align_close_to_dates(source_dates, source_close, [str(value)[:10] for value in dates])


def calendar_aligned_window(
    dates: list[str],
    closes: list[float],
    calendar: list[str],
    signal_date: str,
    seq_len: int,
    *,
    min_observed_ratio: float = OOF_MIN_PANEL_OBSERVED_RATIO,
    require_signal_date_bar: bool = True,
) -> tuple[list[float], float, str | None]:
    """Build a causally forward-filled window on the last seq_len calendar dates <= signal_date."""
    seq_len = int(seq_len)
    if seq_len <= 0:
        return [], 0.0, "sequence_window_invalid_seq_len"
    sig = str(signal_date or "").strip()[:10]
    if not sig:
        return [], 0.0, "sequence_signal_date_missing"
    cal_dates = [str(value)[:10] for value in (calendar or []) if value]
    eligible_dates = [day for day in cal_dates if day <= sig]
    if len(eligible_dates) < seq_len:
        return [], 0.0, "sequence_calendar_insufficient"
    target_dates = eligible_dates[-seq_len:]
    source_dates = [str(value)[:10] for value in (dates or [])]
    if len(source_dates) != len(closes) or not source_dates:
        return [], 0.0, "sequence_dates_prices_mismatch"
    if any(source_dates[i] < source_dates[i - 1] for i in range(1, len(source_dates))):
        return [], 0.0, "sequence_dates_unsorted"
    if require_signal_date_bar:
        end = bisect_right(source_dates, sig)
        if end == 0 or source_dates[end - 1] != sig:
            return [], 0.0, "signal_date_bar_missing"
    values, observed_ratio = _align_close_to_dates(source_dates, closes, target_dates)
    if not values:
        return [], 0.0, "sequence_history_before_window_missing"
    if observed_ratio < float(min_observed_ratio):
        return [], observed_ratio, "sequence_window_observed_below_min"
    return values, observed_ratio, None


def _build_fixed_oof_panel(
    records: list[dict[str, Any]],
    *,
    calendar: list[str],
    train_end: str,
    seq_len: int,
    pred_len: int,
    max_series: int,
    training_history_mode: str = "minimum_single_window",
    train_start: str | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    available_train_dates = [date for date in calendar if date <= train_end]
    # train_start bounds the signal date (last input), not the context start.
    # Keep seq_len - 1 earlier sessions so short-history arms retain the same
    # architecture and full input context while excluding earlier fit windows.
    if train_start:
        first_signal = bisect_right(available_train_dates, str(train_start))
        if first_signal and available_train_dates[first_signal - 1] == str(train_start):
            first_signal -= 1
        available_train_dates = available_train_dates[max(0, first_signal - seq_len + 1):]
    train_dates = (
        available_train_dates
        if training_history_mode == "full_pit_history"
        else available_train_dates[-(seq_len + pred_len):]
    )
    if len(train_dates) < seq_len + pred_len:
        raise ValueError("oof_sequence_train_calendar_insufficient")
    candidates: list[tuple[float, str, dict[str, Any], list[float]]] = []
    for record in records:
        source_dates = [str(value)[:10] for value in (record.get("dates") or [])]
        source_close = _coerce_close(record)
        values, observed_ratio, reason = calendar_aligned_window(
            source_dates,
            source_close,
            train_dates,
            train_dates[-1],
            len(train_dates),
            min_observed_ratio=OOF_MIN_PANEL_OBSERVED_RATIO,
            require_signal_date_bar=False,
        )
        if reason is not None or not values:
            continue
        symbol = str(record.get("symbol") or "").strip()
        if not symbol:
            continue
        candidates.append((observed_ratio, symbol, record, values))
    candidates.sort(key=lambda item: (-item[0], item[1]))
    selected = candidates[:_sequence_series_limit(max_series, len(candidates))]
    train_rows = [
        {"unique_id": symbol, "ds": idx, "y": float(value)}
        for _ratio, symbol, _record, values in selected
        for idx, value in enumerate(values)
    ]
    selected_records = [record for _ratio, _symbol, record, _values in selected]
    unique_training_windows = sum(
        max(0, len(values) - seq_len - pred_len + 1)
        for _ratio, _symbol, _record, values in selected
    )
    if training_history_mode == "full_pit_history" and unique_training_windows <= len(selected):
        raise ValueError("oof_sequence_full_history_did_not_create_multiple_windows")
    return train_rows, selected_records, {
        "requested_signal_start": train_start,
        "first_training_signal_date": train_dates[seq_len - 1],
        "last_complete_training_signal_date": train_dates[-pred_len - 1],
        "calendar_start": train_dates[0],
        "calendar_end": train_dates[-1],
        "calendar_rows": len(train_dates),
        "eligible_series": len(candidates),
        "selected_series": len(selected),
        "unique_training_windows": int(unique_training_windows),
        "training_windows_per_selected_series": round(unique_training_windows / max(1, len(selected)), 6),
        "training_history_mode": training_history_mode,
        "min_observed_ratio": OOF_MIN_PANEL_OBSERVED_RATIO,
    }


def _dense_oof_eval_panel(
    records: list[dict[str, Any]],
    *,
    calendar: list[str],
    signal_date: str,
    seq_len: int,
    pred_len: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    signal_idx = calendar.index(signal_date)
    if signal_idx < seq_len - 1:
        return [], []
    entry_date = calendar[signal_idx + 1] if signal_idx + 1 < len(calendar) else None
    outcome_date = calendar[signal_idx + pred_len] if signal_idx + pred_len < len(calendar) else None
    context_rows: list[dict[str, Any]] = []
    labels: list[dict[str, Any]] = []
    for record in records:
        symbol = str(record.get("symbol") or "").strip()
        if not symbol:
            continue
        source_dates = [str(value)[:10] for value in (record.get("dates") or [])]
        source_close = _coerce_close(record)
        values, _observed_ratio, reason = calendar_aligned_window(
            source_dates,
            source_close,
            calendar,
            signal_date,
            seq_len,
            min_observed_ratio=OOF_MIN_PANEL_OBSERVED_RATIO,
            require_signal_date_bar=True,
        )
        if reason is not None:
            continue
        for idx, value in enumerate(values):
            context_rows.append({"unique_id": symbol, "ds": idx, "y": float(value)})
        source_open = _coerce_open(record)
        if len(source_dates) != len(source_open) or len(source_dates) != len(source_close):
            continue
        date_index = {date: idx for idx, date in enumerate(source_dates)}
        if entry_date not in date_index or outcome_date not in date_index:
            continue
        entry_open = float(source_open[date_index[entry_date]])
        outcome_close = float(source_close[date_index[outcome_date]])
        labels.append({
            "unique_id": symbol,
            "market": str(record.get("market") or record.get("market_type") or "TW").upper(),
            "entry_open": entry_open,
            "last_close": float(values[-1]),
            "actual_last": outcome_close,
            "signal_date": signal_date,
            "outcome_date": outcome_date,
        })
    return context_rows, labels


def _dense_oof_evaluation_records(
    model_name: str,
    records: list[dict[str, Any]],
    panel_records: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    # NeuralForecast 3.1.9 iTransformer projects each variate's temporal
    # embedding; its learned weights do not fix the number or identity of stocks.
    # Evaluation eligibility comes from the signal-date context, not membership
    # in the training panel. The predictor keeps all variates in one batch.
    return records


def _train_dense_purged_oof(
    payload: dict[str, Any],
    *,
    model_name: str,
    cfg: dict[str, str],
    bucket: Any,
    records: list[dict[str, Any]],
    version: str,
    seq_len: int,
    pred_len: int,
    max_steps: int,
    batch_size: int,
    seed: int,
    max_series: int,
    gcs_prefix: str,
    training_options: dict[str, Any],
) -> dict[str, Any]:
    train_end = str(payload.get("train_end") or "").strip()
    test_start = str(payload.get("test_start") or "").strip()
    test_end = str(payload.get("test_end") or "").strip()
    if not train_end or not test_start or not test_end:
        raise ValueError("oof_sequence_split_range_missing")
    market_map_blob = bucket.blob(f"{gcs_prefix.rstrip('/')}/prep/symbol_market.json")
    if not market_map_blob.exists():
        raise ValueError("oof_sequence_canonical_market_map_missing")
    market_by_symbol = json.loads(market_map_blob.download_as_text())
    records = [
        {
            **record,
            "market_type": market_by_symbol.get(str(record.get("symbol") or "")),
        }
        for record in records
        if market_by_symbol.get(str(record.get("symbol") or "")) in {"LISTED", "OTC", "EMERGING"}
    ]
    calendar = _canonical_sequence_calendar(records)
    train_rows, panel_records, panel_report = _build_fixed_oof_panel(
        records,
        calendar=calendar,
        train_end=train_end,
        seq_len=seq_len,
        pred_len=pred_len,
        max_series=max_series,
        training_history_mode=str(training_options["oof_training_history_mode"]),
        train_start=str(payload.get("train_start") or "") or None,
    )
    if len(panel_records) < 10:
        raise ValueError(f"oof_sequence_panel_requires_10_series:{len(panel_records)}")
    test_dates = [date for date in calendar if test_start <= date <= test_end]
    # A market research arm (app.research_market_arms, iTransformer only): one variate token per market column,
    # aligned to the panel calendar in training and to each signal date's context in evaluation.
    from . import research_arms
    market = research_arms.market_conditioner(payload)
    market_by_date: dict[str, dict[str, float]] = {}
    market_receipt = None
    if market is not None:
        if model_name != "iTransformer":
            raise ValueError(f"research_market_arm_unsupported:{model_name}")
        from .research_market_arms import variate_series
        first = calendar.index(str(panel_report["calendar_start"]))
        train_dates = calendar[first:first + int(panel_report["calendar_rows"])]
        needed = set(train_dates)
        for signal_date in test_dates:
            signal_idx = calendar.index(signal_date)
            needed.update(calendar[max(0, signal_idx - seq_len + 1):signal_idx + 1])
        needed_dates = sorted(needed)
        series, market_receipt = variate_series(market, needed_dates, train_dates=train_dates)
        market_by_date = {uid: dict(zip(needed_dates, values)) for uid, values in series.items()}
        train_rows = train_rows + [{"unique_id": uid, "ds": idx, "y": float(by_date[day])}
                                   for uid, by_date in market_by_date.items() for idx, day in enumerate(train_dates)]
        market_receipt.update(train_calendar=[train_dates[0], train_dates[-1], len(train_dates)],
                              panel_stock_series=len(panel_records))
        panel_report["market_variates"] = len(market_by_date)
    nf, _train_df = _train_nf(
        train_rows,
        model_name=cfg["nf_model_name"],
        pred_len=pred_len,
        seq_len=seq_len,
        max_steps=max_steps,
        batch_size=batch_size,
        seed=seed,
        n_series=len(panel_records) + len(market_by_date),
        training_options=training_options,
        require_complete_horizon=bool(training_options.get("nf_require_complete_horizon")),
    )
    evaluation_records = _dense_oof_evaluation_records(model_name, records, panel_records)
    all_rows: list[dict[str, Any]] = []
    asof_rows: list[dict[str, Any]] = []
    daily_metrics: list[dict[str, Any]] = []
    drops = {"context_rows": 0, "label_rows": 0, "labels_without_prediction": 0,
             "dates_below_min_labels": 0, "label_rows_on_dates_below_min_labels": 0}
    import pandas as pd

    for signal_date in test_dates:
        context_rows, labels = _dense_oof_eval_panel(
            evaluation_records,
            calendar=calendar,
            signal_date=signal_date,
            seq_len=seq_len,
            pred_len=pred_len,
        )
        drops["context_rows"] += len(context_rows)
        drops["label_rows"] += len(labels)
        if not context_rows:
            continue
        if market_by_date:
            signal_idx = calendar.index(signal_date)
            context_dates = calendar[signal_idx - seq_len + 1:signal_idx + 1]
            context_rows = context_rows + [{"unique_id": uid, "ds": idx, "y": float(by_date[day])}
                                           for uid, by_date in market_by_date.items()
                                           for idx, day in enumerate(context_dates)]
        pred_by_id, _pred_col = _predict_horizon_by_id_with_column(
            nf,
            pd.DataFrame(context_rows),
            horizon_idx=pred_len,
            model_name=model_name,
        )
        if market_by_date:  # the market tokens are inputs, never scored
            pred_by_id = {uid: value for uid, value in pred_by_id.items() if uid not in market_by_date}
        # Decision predictions exist before outcomes mature. Persist them apart
        # from labelled OOF rows so replay never selects on future availability.
        from .sequence_training import forecast_return_from_signal_close
        anchors = {str(row["unique_id"]): float(row["y"]) for row in context_rows}
        for uid, forecast in pred_by_id.items():
            asof_rows.append({
                "date": signal_date, "symbol": uid,
                "forecast_price": float(forecast), "signal_close": anchors[uid],
                "raw_score": float(forecast_return_from_signal_close(
                    np.asarray(float(forecast)), np.asarray(anchors[uid])
                )),
            })
        if len(labels) < 10:
            drops["dates_below_min_labels"] += 1
            drops["label_rows_on_dates_below_min_labels"] += len(labels)
            continue
        drops["labels_without_prediction"] += sum(str(label["unique_id"]) not in pred_by_id for label in labels)
        pred_return: list[float] = []
        actual_return: list[float] = []
        market_segments: list[str] = []
        for label in labels:
            uid = str(label["unique_id"])
            if uid not in pred_by_id:
                continue
            entry_open = float(label["entry_open"])
            cost = CANONICAL_ROUNDTRIP_COST_BPS / 10000.0
            from .sequence_training import forecast_return_from_signal_close
            predicted = float(forecast_return_from_signal_close(
                np.asarray(float(pred_by_id[uid])), np.asarray(float(label["last_close"]))
            ))
            actual = (float(label["actual_last"]) - entry_open) / max(entry_open, 1e-9) - cost
            pred_return.append(predicted)
            actual_return.append(actual)
            market_segments.append(str(label["market"]))
            all_rows.append({
                "raw_score": predicted,
                "target": actual,
                "date": signal_date,
                "symbol": uid,
                "market": str(label["market"]),
                "label_known_date": str(label["outcome_date"]),
            })
        daily_ic = date_market_rank_ic_evidence(
            raw_scores=np.asarray(pred_return, dtype=float),
            targets=np.asarray(actual_return, dtype=float),
            dates=np.asarray([signal_date] * len(actual_return), dtype=object),
            markets=np.asarray(market_segments, dtype=object),
        )
        daily_metrics.append({
            "fold_id": f"outer_test_{signal_date}",
            "oos_ic": float(daily_ic.get("fold_oos_ic") or 0.0),
            "date_cluster_ics": daily_ic.get("date_cluster_ics") or [],
            "direction_accuracy": direction_accuracy(np.asarray(pred_return), np.asarray(actual_return)),
            "test_rows": len(actual_return),
            "coverage": len(actual_return) / max(1, len(labels)),
        })
    panel_report["evaluation_universe_series"] = len(evaluation_records)
    panel_report["evaluation_prediction_rows"] = len(all_rows)
    panel_report["training_series_cap_applied"] = len(panel_records) < panel_report["eligible_series"]
    # R33 (complete-horizon) folds attest the latest observation the fitted panel saw
    # (the panel never extends past train_end). Older profiles keep their exact metadata.
    r33_attestation = {
        "train_label_known_max": str(panel_report["calendar_end"])[:10],
        "nf_require_complete_horizon": True,
        "evaluation_row_accounting": drops,
    } if training_options.get("nf_require_complete_horizon") else {}
    if r33_attestation:
        panel_report["evaluation_row_accounting"] = drops
    if not asof_rows:
        raise ValueError("oof_sequence_dense_predictions_empty")
    non_overlapping_metrics = daily_metrics[::max(1, pred_len)]
    model_cpcv = build_model_cpcv_evidence(
        model=model_name,
        fold_metrics=non_overlapping_metrics,
        policy=payload.get("model_cpcv_policy") or None,
        family="learned_sequence",
        coverage_mode="sequence_window",
        method="outer_train_fixed_dense_test_purged_rank_ic",
    )
    model_cpcv["rank_ic_semantic_version"] = RANK_IC_SEMANTIC_VERSION
    model_cpcv["validation_design"] = {
        "split_owner": "outer_walk_forward_train_end",
        "refit_each_outer_fold": True,
        "refit_inside_test": False,
        "dense_daily_predictions": True,
        "quality_folds_non_overlapping": True,
        "purge_horizon": pred_len,
    }
    persist_oof_artifact = bool(payload.get("persist_oof_artifact", True))
    oof_artifact = None
    asof_artifact = None
    fold_model_artifact = None
    # A research arm (app.research_arms) writes under its own prefix and alias; a formal fold keeps its paths.
    research = research_arms.spec_of(payload)
    out_prefix = research_arms.oof_output_prefix(payload, gcs_prefix)
    out_name = research_arms.oof_model_name(payload, model_name)
    if persist_oof_artifact:
        fold_prefix = (
            f"{out_prefix.rstrip('/')}/oof/{str(payload.get('cohort_id') or '')}/"
            f"{str(payload.get('fold_id') or payload.get('window_id') or '')}"
        )
        # Content addressing makes research recovery possible without overwriting
        # any serving model or a previously completed fold.
        with tempfile.TemporaryDirectory(prefix="nf_oof_replay_") as tmp:
            model_dir = Path(tmp) / "model"
            nf.save(path=str(model_dir), overwrite=True, save_dataset=False)
            raw_model = _zip_dir(model_dir)
        model_checksum = hashlib.sha256(raw_model).hexdigest()
        model_path = f"{fold_prefix}/{out_name.lower()}.{model_checksum}.zip"
        model_blob = bucket.blob(model_path)
        if not model_blob.exists():
            try:
                model_blob.upload_from_string(raw_model, content_type="application/zip", if_generation_match=0)
            except Exception:
                if not model_blob.exists():
                    raise
        if hashlib.sha256(model_blob.download_as_bytes()).hexdigest() != model_checksum:
            raise ValueError("oof_fold_model_checksum_mismatch")
        fold_model_artifact = {"path": model_path, "checksum": model_checksum}
        asof_artifact = _save_immutable_oof_fold_evidence(
            bucket, path=f"{fold_prefix}/{out_name.lower()}.asof-predictions.json",
            evidence={
                "schema_version": "sequence-asof-predictions-v1",
                "score_semantic_version": "forecast-t5-over-signal-close-gross-v1",
                "future_labels_required": False, "model": fold_model_artifact,
                "train_end": train_end, "rows": asof_rows,
            },
        )
        from .oof_lineage import save_oof_prediction_artifact

        oof_artifact = save_oof_prediction_artifact(
            feature_semantic_version=payload_semantic(payload),
            bucket=bucket,
            gcs_prefix=out_prefix,
            cohort_id=str(payload.get("cohort_id") or ""),
            fold_id=str(payload.get("fold_id") or payload.get("window_id") or ""),
            model_name=out_name,
            artifact_version=version,
            raw_scores=np.asarray([row["raw_score"] for row in all_rows]),
            targets=np.asarray([row["target"] for row in all_rows]),
            dates=np.asarray([row["date"] for row in all_rows], dtype=object),
            symbols=np.asarray([row["symbol"] for row in all_rows], dtype=object),
            markets=np.asarray([row["market"] for row in all_rows], dtype=object),
            label_known_dates=np.asarray([row["label_known_date"] for row in all_rows], dtype=object),
            split_metadata={
                "method": "outer_train_fixed_dense_test_purged_rank_ic",
                "score_semantic_version": "forecast-t5-over-signal-close-gross-v1",
                "train_start": payload.get("train_start"),
                "train_end": train_end,
                "test_start": test_start,
                "test_end": test_end,
                "purge_horizon": pred_len,
                "refit_inside_test": False,
                **r33_attestation,
            },
        ) if all_rows else None
    oos_ic = float(np.mean([metric["oos_ic"] for metric in daily_metrics])) if daily_metrics else 0.0
    cohort_id = str(payload.get("cohort_id") or "")
    fold_id = str(payload.get("fold_id") or payload.get("window_id") or "")
    evidence_path = (
        f"{out_prefix.rstrip('/')}/oof/{cohort_id}/{fold_id}/"
        f"{out_name.lower()}.evidence.json"
    )
    # T5 (NEW-64): the training image's library versions (record only).
    packages = research_arms.runtime_packages()
    fold_evidence = _save_immutable_oof_fold_evidence(
        bucket,
        path=evidence_path,
        evidence={
            "schema_version": OOF_FOLD_MODEL_EVIDENCE_SCHEMA_VERSION,
            "generation_mode": "purged_oof",
            "cohort_id": cohort_id,
            "fold_id": fold_id,
            "model_name": out_name,
            "version": version,
            "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
            # The formal evidence is immutable per (cohort, fold): library versions go into the returned
            # metadata (T5), never into a formal evidence body a resumed fold must reproduce byte for byte.
            **({"research_arm": research, "training_options": training_options, "runtime_packages": packages}
               if research is not None else {}),
            **({"research_market": market_receipt} if market_receipt is not None else {}),
            "model_cpcv": model_cpcv,
            "oos_ic": round(oos_ic, 6),
            "oos_samples": len(all_rows),
            "oos_dates": len({row["date"] for row in all_rows}),
            "oof_artifact": str((oof_artifact or {}).get("path") or ""),
            "oof_artifact_checksum": str((oof_artifact or {}).get("payload_checksum") or ""),
            "split_metadata": {
                "train_start": payload.get("train_start"),
                "train_end": train_end,
                "test_start": test_start,
                "test_end": test_end,
                "purge_horizon": pred_len,
                **r33_attestation,
            },
        },
    ) if persist_oof_artifact else None
    return {
        "allowed_use": "promotion_evidence" if persist_oof_artifact else "research_only",
        "production_effect": False,
        "research_source_bundle_checksum": (
            str(payload.get("research_source_bundle_checksum") or "") if not persist_oof_artifact else None
        ),
        "metadata": {
            "version": version,
            "model_name": model_name,
            "generation_mode": "purged_oof",
            "sequence_window_semantic": SEQUENCE_WINDOW_SEMANTIC_CALENDAR_FFILL_V1,
            "panel_report": panel_report,
            "validation_design": model_cpcv["validation_design"],
            "model_cpcv": model_cpcv,
            "runtime_packages": packages,
        },
        "ic_tracking": {
            model_name: {
                "oos_ic": round(oos_ic, 6),
                "oos_samples": len(all_rows),
                "passed": bool(model_cpcv.get("passed")),
                "source": "outer_train_fixed_dense_test_purged_rank_ic",
                "model_cpcv": model_cpcv,
            }
        },
        "metrics": {
            "oos_ic": round(oos_ic, 6),
            "oos_samples": len(all_rows),
            "oos_dates": len({row["date"] for row in all_rows}),
            "daily_metrics": daily_metrics,
            "model_cpcv_decision": model_cpcv.get("decision"),
        },
        "version": version,
        "type": f"{model_name.lower()}_purged_oof",
        "fold_model_artifact": fold_model_artifact,
        "asof_prediction_artifact": ({"path": asof_artifact["path"], "checksum": asof_artifact["evidence_checksum"], "rows": len(asof_rows)} if asof_artifact else None),
        "oof_artifact": oof_artifact,
        "oof_evidence_path": fold_evidence["path"] if fold_evidence else None,
        "oof_evidence_checksum": fold_evidence["evidence_checksum"] if fold_evidence else None,
        **({"research_market": market_receipt} if market_receipt is not None else {}),
    }


def _series_list_to_df_rows(series_list: list[dict[str, Any]], *, seq_len: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    rows: list[dict[str, Any]] = []
    eval_rows: list[dict[str, Any]] = []
    for idx, item in enumerate(series_list or []):
        close = _coerce_close(item)
        symbol = str(item.get("symbol") or f"series_{idx}")
        if len(close) < seq_len:
            eval_rows.append({"unique_id": symbol, "error": f"insufficient data ({len(close)} < {seq_len})"})
            continue
        window = close[-seq_len:]
        for ds_idx, y_value in enumerate(window):
            rows.append({"unique_id": symbol, "ds": int(ds_idx), "y": float(y_value)})
        eval_rows.append({
            "unique_id": symbol,
            "symbol": symbol,
            "last_close": float(window[-1]),
            "n_used": int(seq_len),
        })
    return rows, eval_rows


def _series_list_to_calendar_df_rows(
    series_list: list[dict[str, Any]],
    *,
    seq_len: int,
    signal_date: str | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    sig = str(signal_date or "").strip()[:10]
    if not sig:
        return [], [
            {
                "unique_id": str(item.get("symbol") or f"series_{idx}"),
                "error": "sequence_signal_date_missing",
            }
            for idx, item in enumerate(series_list or [])
        ]
    calendar = canonical_session_calendar(series_list or [])
    if not calendar or calendar[-1] != sig:
        return [], [
            {
                "unique_id": str(item.get("symbol") or f"series_{idx}"),
                "error": "sequence_calendar_signal_date_missing",
            }
            for idx, item in enumerate(series_list or [])
        ]
    rows: list[dict[str, Any]] = []
    eval_rows: list[dict[str, Any]] = []
    for idx, item in enumerate(series_list or []):
        symbol = str(item.get("symbol") or f"series_{idx}")
        dates = [str(value)[:10] for value in (item.get("dates") or [])]
        close = _coerce_close(item)
        window, observed_ratio, reason = calendar_aligned_window(
            dates,
            close,
            calendar,
            sig,
            seq_len,
            min_observed_ratio=OOF_MIN_PANEL_OBSERVED_RATIO,
            require_signal_date_bar=True,
        )
        if reason is not None:
            eval_rows.append({
                "unique_id": symbol,
                "error": reason,
                "observed_ratio": round(float(observed_ratio), 6),
            })
            continue
        for ds_idx, y_value in enumerate(window):
            rows.append({"unique_id": symbol, "ds": int(ds_idx), "y": float(y_value)})
        eval_rows.append({
            "unique_id": symbol,
            "symbol": symbol,
            "last_close": float(window[-1]),
            "n_used": int(seq_len),
            "observed_ratio": round(float(observed_ratio), 6),
        })
    return rows, eval_rows


def _fold_metrics(candidate_id: str, pred_return: np.ndarray, actual_return: np.ndarray) -> list[dict[str, Any]]:
    pred_return = np.asarray(pred_return, dtype=float).reshape(-1)
    actual_return = np.asarray(actual_return, dtype=float).reshape(-1)
    fold_count = min(5, max(1, len(actual_return) // 30))
    metrics: list[dict[str, Any]] = []
    for fold_id, idx in enumerate(np.array_split(np.arange(len(actual_return)), fold_count)):
        if len(idx) < 2:
            continue
        metrics.append({
            "fold_id": f"{candidate_id}_oos_{fold_id}",
            "oos_ic": rank_ic(pred_return[idx], actual_return[idx]),
            "direction_accuracy": direction_accuracy(pred_return[idx], actual_return[idx]),
            "test_rows": int(len(idx)),
            "coverage": float(len(idx) / max(1, len(actual_return))),
        })
    if metrics:
        return metrics
    return [{
        "fold_id": f"{candidate_id}_oos_holdout",
        "oos_ic": rank_ic(pred_return, actual_return),
        "direction_accuracy": direction_accuracy(pred_return, actual_return),
        "test_rows": int(len(actual_return)),
        "coverage": 1.0 if len(actual_return) else 0.0,
    }]


def deterministic_masked_median(x, mask, dim=-1, keepdim=True):
    """neuralforecast.common._scalers.masked_median without Tensor.nanmedian, whose indices output has no
    deterministic CUDA kernel (it raises under torch.use_deterministic_algorithms(True), which the trainer's
    deterministic=True sets). Same values: NaN-masked by `mask`, NaNs ignored, the lower middle element for an
    even count, an all-masked slice 0 (nan_to_num). sort puts NaN last; the median is gathered at (count-1)//2."""
    import torch

    x_nan = x.masked_fill(mask < 1, float("nan"))
    ordered = torch.sort(x_nan, dim=dim, stable=True).values
    count = (~torch.isnan(x_nan)).sum(dim=dim, keepdim=True)
    median = torch.gather(ordered, dim, (count - 1).clamp(min=0) // 2)
    if not keepdim:
        median = median.squeeze(dim)
    return torch.nan_to_num(median, nan=0.0)


@contextlib.contextmanager
def robust_scaler_deterministic_median(scaler_type: str | None):
    """For scaler_type robust only (the *_ROBUST research arms): neuralforecast's robust_statistics reads the
    module-level masked_median at call time, so it is swapped for deterministic_masked_median while this is
    open and restored after. Any other scaler (the formal identity models) touches nothing."""
    if str(scaler_type) != "robust":
        yield
        return
    from neuralforecast.common import _scalers

    original = _scalers.masked_median
    _scalers.masked_median = deterministic_masked_median
    try:
        yield
    finally:
        _scalers.masked_median = original


def _make_nf_model(
    model_name: str,
    *,
    pred_len: int,
    seq_len: int,
    max_steps: int,
    batch_size: int,
    seed: int,
    n_series: int,
    training_options: dict[str, Any] | None = None,
    require_complete_horizon: bool = False,
):
    configure_training_reproducibility(seed)
    _configure_neuralforecast_runtime()
    from neuralforecast.models import PatchTST, iTransformer
    from neuralforecast.losses.pytorch import MAE

    training_options = {**_resolve_nf_training_options({}, model_name), **(training_options or {})}
    val_check_steps = max(1, min(int(max_steps), 10))
    common = {
        "h": pred_len,
        "input_size": seq_len,
        "loss": MAE(),
        "hidden_size": int(training_options["hidden_size"]),
        "n_heads": int(training_options["n_heads"]),
        "dropout": float(training_options["dropout"]),
        "max_steps": max_steps,
        "val_check_steps": val_check_steps,
        "batch_size": batch_size,
        "random_seed": seed,
        "enable_checkpointing": False,
        "enable_model_summary": False,
        "enable_progress_bar": False,
        "logger": False,
        "learning_rate": float(training_options["learning_rate"]),
        "windows_batch_size": int(training_options["windows_batch_size"]),
        "inference_windows_batch_size": int(training_options["inference_windows_batch_size"]),
        "step_size": int(training_options["step_size"]),
        "scaler_type": str(training_options["scaler_type"]),
        "deterministic": bool(training_options["trainer_deterministic"]),
        "benchmark": bool(training_options["trainer_benchmark"]),
    }
    if require_complete_horizon:
        # A scoped release must not learn from partial right-padded horizons:
        # those windows can have signal dates after the declared cutoff.
        common.update(training_data_availability_threshold=1.0, start_padding_enabled=False)
    if model_name == "PatchTST":
        return PatchTST(
            encoder_layers=int(training_options["encoder_layers"]),
            linear_hidden_size=int(training_options["linear_hidden_size"]),
            patch_len=int(training_options["patch_len"]),
            stride=int(training_options["stride"]),
            revin=bool(training_options["revin"]),
            **common,
        )
    if model_name == "iTransformer":
        return iTransformer(n_series=max(1, n_series), e_layers=int(training_options["e_layers"]),
                            d_ff=int(training_options["d_ff"]), use_norm=bool(training_options["use_norm"]), **common)
    raise ValueError(f"unsupported NeuralForecast model: {model_name}")


def _train_nf(
    train_rows: list[dict[str, Any]],
    *,
    model_name: str,
    pred_len: int,
    seq_len: int,
    max_steps: int,
    batch_size: int,
    seed: int,
    n_series: int,
    training_options: dict[str, Any],
    require_complete_horizon: bool = False,
):
    _configure_neuralforecast_runtime()
    import pandas as pd
    from neuralforecast import NeuralForecast

    df = pd.DataFrame(train_rows)
    model = _make_nf_model(
        model_name,
        pred_len=pred_len,
        seq_len=seq_len,
        max_steps=max_steps,
        batch_size=batch_size,
        seed=seed,
        n_series=n_series,
        training_options=training_options,
        require_complete_horizon=require_complete_horizon,
    )
    if require_complete_horizon and (
        model.min_outsample_fraction != 1.0
        or model.h != pred_len
        or model.input_size != seq_len
        or model.hparams.get("start_padding_enabled") is not False
    ):
        raise ValueError("full_fit_nf_complete_horizon_not_enforced")
    nf = NeuralForecast(models=[model], freq=1)
    nf.fit(df=df)
    return nf, df


def _prediction_column(pred_df: Any, model_name: str | None = None) -> str | None:
    if model_name and model_name in pred_df.columns:
        return str(model_name)
    candidate_cols: list[str] = []
    for col in pred_df.columns:
        col_name = str(col)
        if col_name in {"unique_id", "ds", "index", "level_0"}:
            continue
        try:
            is_numeric = bool(np.issubdtype(pred_df[col].dtype, np.number))
        except Exception:  # noqa: BLE001 - non-pandas objects in tests.
            is_numeric = True
        if is_numeric:
            candidate_cols.append(col_name)
    return candidate_cols[0] if len(candidate_cols) == 1 else None


_ITRANSFORMER_PREDICT_LOCK = RLock()


def _predict_horizon_by_id_with_column(
    nf: Any,
    df: Any,
    *,
    horizon_idx: int,
    model_name: str | None = None,
) -> tuple[dict[str, float], str]:
    if model_name == "iTransformer":
        # NF uses the fitted valid_batch_size when predicting. A larger current
        # universe would otherwise split cross-stock attention by arbitrary
        # loader batches. Serialize its existing mutable predict call and restore
        # configuration even on error; model weights and identities are intact.
        with _ITRANSFORMER_PREDICT_LOCK:
            models = list(getattr(nf, "models", []))
            previous = [(model, model.valid_batch_size) for model in models]
            try:
                for model, _ in previous:
                    model.valid_batch_size = int(df["unique_id"].nunique())
                pred_df = nf.predict(df=df).reset_index()
            finally:
                for model, value in previous:
                    model.valid_batch_size = value
    else:
        pred_df = nf.predict(df=df).reset_index()
    pred_col = _prediction_column(pred_df, model_name)
    if not pred_col:
        columns = ",".join(str(col) for col in pred_df.columns)
        raise RuntimeError(f"NeuralForecast prediction column missing_or_ambiguous:{columns}")
    pred_by_id: dict[str, float] = {}
    for uid, group in pred_df.sort_values(["unique_id", "ds"]).groupby("unique_id", sort=False):
        idx = min(max(int(horizon_idx), 1), len(group)) - 1
        pred_by_id[str(uid)] = float(group.iloc[idx][pred_col])
    return pred_by_id, pred_col


def _predict_horizon_by_id(nf: Any, df: Any, *, horizon_idx: int, model_name: str | None = None) -> dict[str, float]:
    pred_by_id, _pred_col = _predict_horizon_by_id_with_column(
        nf,
        df,
        horizon_idx=horizon_idx,
        model_name=model_name,
    )
    return pred_by_id


def _zip_dir(path: Path) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for file_path in path.rglob("*"):
            if file_path.is_file():
                zf.write(file_path, file_path.relative_to(path).as_posix())
    return buf.getvalue()


def _unzip_bytes(raw: bytes, path: Path) -> None:
    with zipfile.ZipFile(io.BytesIO(raw), "r") as zf:
        zf.extractall(path)


def _save_nf_artifact(bucket: Any, nf: Any, *, model_name: str, version: str, metadata: dict[str, Any]) -> dict[str, Any]:
    cfg = _require_model(model_name)
    with tempfile.TemporaryDirectory(prefix=f"nf_{model_name.lower()}_") as tmp:
        model_dir = Path(tmp) / "model"
        nf.save(path=str(model_dir), overwrite=True, save_dataset=False)
        raw = _zip_dir(model_dir)
    artifact_path = f"{cfg['gcs_prefix']}/{version}.zip"
    metadata_path = f"{cfg['gcs_prefix']}/metadata_{version}.json"
    checksum = "sha256:" + hashlib.sha256(raw).hexdigest()
    bucket.blob(artifact_path).upload_from_string(raw, content_type="application/zip")
    payload = {
        **metadata,
        "checksum": checksum,
        "artifact_path": artifact_path,
        "metadata_path": metadata_path,
    }
    bucket.blob(metadata_path).upload_from_string(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True),
        content_type="application/json",
    )
    return {"artifact_path": artifact_path, "metadata_path": metadata_path, "checksum": checksum, "metadata": payload}


_MODEL_CACHE: dict[str, dict[str, Any]] = {}


def _governed_sequence_identity(
    model_name: str,
    version: str,
    artifact_identity: dict[str, Any] | None,
) -> dict[str, str] | None:
    if artifact_identity is None:
        return None
    if not isinstance(artifact_identity, dict):
        raise ValueError(f"{model_name} governed artifact identity must be an object")
    identity = {
        key: str(artifact_identity.get(key) or "").strip()
        for key in ("model", "version", "artifact_id", "artifact_path", "metadata_path", "checksum")
    }
    missing = [key for key, value in identity.items() if not value]
    if missing:
        raise ValueError(f"{model_name} governed artifact identity missing: {','.join(missing)}")
    if identity["model"] != model_name:
        raise ValueError(f"{model_name} governed artifact model mismatch: {identity['model']}")
    if str(version).strip() != identity["version"]:
        raise ValueError(
            f"{model_name} governed artifact version mismatch: requested={version} expected={identity['version']}"
        )
    return identity


def _validate_governed_sequence_metadata(
    metadata: dict[str, Any],
    *,
    model_name: str,
    identity: dict[str, str],
) -> None:
    metadata_model = str(metadata.get("model_name") or metadata.get("model") or "").strip()
    metadata_version = str(metadata.get("version") or metadata.get("model_version") or "").strip()
    metadata_checksum = str(metadata.get("checksum") or metadata.get("artifact_checksum") or "").strip().lower()
    if metadata_model != model_name:
        raise ValueError(
            f"{model_name} governed metadata model mismatch: actual={metadata_model or '<missing>'}"
        )
    if metadata_version != identity["version"]:
        raise ValueError(
            f"{model_name} governed metadata version mismatch: expected={identity['version']} actual={metadata_version or '<missing>'}"
        )
    if metadata_checksum != identity["checksum"].lower():
        raise ValueError(f"{model_name} governed metadata checksum mismatch")
    for field in ("artifact_path", "metadata_path"):
        actual = str(metadata.get(field) or "").strip()
        if actual and actual != identity[field]:
            raise ValueError(f"{model_name} governed metadata {field} mismatch")
    metadata_artifact_id = str(metadata.get("artifact_id") or metadata.get("serving_artifact_id") or "").strip()
    if metadata_artifact_id and metadata_artifact_id != identity["artifact_id"]:
        raise ValueError(f"{model_name} governed metadata artifact_id mismatch")


def load_neuralforecast_artifact(
    model_name: str,
    version: str = "v1",
    *,
    artifact_identity: dict[str, Any] | None = None,
) -> tuple[Any | None, dict[str, Any] | None]:
    _configure_neuralforecast_runtime()
    from neuralforecast import NeuralForecast

    cfg = _require_model(model_name)
    governed = _governed_sequence_identity(model_name, version, artifact_identity)
    cache_key = ":".join((
        model_name,
        str(version),
        *((governed or {}).get(key, "") for key in (
            "artifact_id", "artifact_path", "metadata_path", "checksum"
        )),
    ))
    if cache_key in _MODEL_CACHE:
        cached = _MODEL_CACHE[cache_key]
        return cached["model"], cached["metadata"]
    try:
        bucket = _get_bucket()
        if bucket is None:
            raise RuntimeError("GCS bucket not available")
        artifact_path = governed["artifact_path"] if governed else f"{cfg['gcs_prefix']}/{version}.zip"
        metadata_path = governed["metadata_path"] if governed else f"{cfg['gcs_prefix']}/metadata_{version}.json"
        artifact_blob = bucket.blob(artifact_path)
        meta_blob = bucket.blob(metadata_path)
        if not artifact_blob.exists():
            return None, None
        if governed and not meta_blob.exists():
            raise ValueError(f"{model_name} governed metadata object missing")
        metadata = json.loads(meta_blob.download_as_text()) if meta_blob.exists() else {}
        if governed:
            _validate_governed_sequence_metadata(metadata, model_name=model_name, identity=governed)
        raw = artifact_blob.download_as_bytes()
        try:
            metadata["artifact_integrity_report"] = verify_artifact_bytes(
                raw,
                governed["checksum"] if governed else metadata.get("checksum") or metadata.get("artifact_checksum"),
                artifact_name=str(getattr(artifact_blob, "name", artifact_path)),
            )
        except ArtifactValidationError as exc:
            raise RuntimeError(f"{model_name} artifact integrity failed: {exc.report}") from exc
        if governed:
            verify_artifact_bytes(
                raw,
                metadata.get("checksum") or metadata.get("artifact_checksum"),
                artifact_name=str(getattr(artifact_blob, "name", artifact_path)),
            )
        tmp = Path(tempfile.mkdtemp(prefix=f"nf_load_{model_name.lower()}_"))
        _unzip_bytes(raw, tmp)
        nf = NeuralForecast.load(path=str(tmp))
        _MODEL_CACHE[cache_key] = {"model": nf, "metadata": metadata, "tmp_dir": str(tmp)}
        return nf, metadata
    except Exception as exc:  # noqa: BLE001
        if governed:
            raise
        logger.warning("[%s NeuralForecast] load failed: %s", model_name, exc)
        return None, None


def clear_neuralforecast_cache() -> None:
    for cached in _MODEL_CACHE.values():
        tmp_dir = cached.get("tmp_dir")
        if tmp_dir:
            shutil.rmtree(str(tmp_dir), ignore_errors=True)
    _MODEL_CACHE.clear()


def neuralforecast_batch_predict(
    *,
    model_name: str,
    series_list: list[dict[str, Any]],
    horizon_used: int = DEFAULT_PRED_LEN,
    version: str = "v1",
    artifact_identity: dict[str, Any] | None = None,
    signal_date: str | None = None,
) -> list[dict[str, Any]]:
    nf, metadata = load_neuralforecast_artifact(
        model_name, version, artifact_identity=artifact_identity
    )
    cfg = _require_model(model_name)
    if nf is None:
        return [
            {
                "symbol": row.get("symbol", "?"),
                "error": f"{model_name} NeuralForecast artifact not in GCS at {cfg['gcs_prefix']}/{version}.zip",
            }
            for row in series_list
        ]

    import pandas as pd

    window_semantic = resolve_sequence_window_semantic(metadata)
    seq_len = int((metadata or {}).get("seq_len") or DEFAULT_SEQ_LEN)
    pred_len = int((metadata or {}).get("pred_len") or DEFAULT_PRED_LEN)
    if window_semantic == SEQUENCE_WINDOW_SEMANTIC_CALENDAR_FFILL_V1:
        rows, eval_rows = _series_list_to_calendar_df_rows(
            series_list,
            seq_len=seq_len,
            signal_date=signal_date,
        )
    else:
        rows, eval_rows = _series_list_to_df_rows(series_list, seq_len=seq_len)
    out_by_uid: dict[str, dict[str, Any]] = {
        str(row["unique_id"]): {
            "symbol": row.get("unique_id", "?"),
            "error": row["error"],
            **(
                {"available": False, "reason": row["error"]}
                if window_semantic is not None
                else {}
            ),
        }
        for row in eval_rows
        if row.get("error")
    }
    valid_eval = [row for row in eval_rows if not row.get("error")]
    if rows and valid_eval:
        h_idx = min(max(int(horizon_used), 1), pred_len)
        try:
            pred_by_id, pred_col = _predict_horizon_by_id_with_column(
                nf,
                pd.DataFrame(rows),
                horizon_idx=h_idx,
                model_name=model_name,
            )
        except Exception as exc:  # noqa: BLE001
            return [
                {"symbol": item.get("symbol", "?"), "error": f"{model_name} NeuralForecast inference failed: {type(exc).__name__}: {exc}"}
                for item in series_list
            ]
        for row in valid_eval:
            uid = str(row["unique_id"])
            if uid not in pred_by_id:
                out_by_uid[uid] = {"symbol": row.get("symbol", uid), "error": f"{model_name} prediction missing"}
                continue
            last_close = float(row["last_close"])
            forecast_price = float(pred_by_id[uid])
            forecast_pct = (forecast_price - last_close) / max(last_close, 1e-9)
            out_by_uid[uid] = {
                "symbol": row.get("symbol", uid),
                "model": model_name,
                "forecast_pct": round(float(forecast_pct), 4),
                "forecast_price": round(float(forecast_price), 4),
                "direction": "up" if forecast_pct > 0 else "down",
                "confidence": round(min(0.85, max(0.35, 0.5 + min(0.35, abs(forecast_pct) * 8))), 3),
                "n_used": int(row.get("n_used") or seq_len),
                "model_version": version,
                "artifact_schema": cfg["artifact_schema"],
                "horizon_used": h_idx,
                "prediction_col_used": pred_col,
            }
    return [
        out_by_uid.get(str(item.get("symbol") or f"series_{idx}"), {"symbol": item.get("symbol", "?"), "error": "prediction missing"})
        for idx, item in enumerate(series_list or [])
    ]


def train_neuralforecast_sequence_artifact(payload: dict[str, Any], *, model_name: str) -> dict[str, Any]:
    # Fit and the OOF/holdout predictions both scale through masked_median, so the swap spans the whole run.
    scaler_type = (str(payload["scaler_type"]) if payload.get("scaler_type") is not None
                   else NF_MODEL_DEFAULTS.get(model_name, {}).get("scaler_type"))
    with robust_scaler_deterministic_median(scaler_type):
        return _train_neuralforecast_sequence_artifact(payload, model_name=model_name)


def _train_neuralforecast_sequence_artifact(payload: dict[str, Any], *, model_name: str) -> dict[str, Any]:
    started_at = time.time()
    cfg = _require_model(model_name)
    bucket = _get_bucket()
    if bucket is None:
        raise RuntimeError("GCS bucket not available")

    version = str(payload.get("output_model_version") or payload.get("version") or _utc_version())
    seq_len = int(payload.get("seq_len") or payload.get("data_slice", {}).get("seq_len") or default_seq_len_for_model(model_name))
    pred_len = int(payload.get("pred_len") or payload.get("data_slice", {}).get("pred_len") or DEFAULT_PRED_LEN)
    max_steps = int(payload.get("max_steps") or payload.get("n_epochs") or payload.get("epochs") or DEFAULT_MAX_STEPS)
    batch_size = int(payload.get("batch_size") or DEFAULT_BATCH_SIZE)
    seed = int(payload.get("seed") or 42)
    reproducibility = configure_training_reproducibility(seed)
    try:
        import torch
        runtime_device = "cuda" if torch.cuda.is_available() else "cpu"
    except ImportError:
        runtime_device = "cpu"
    contract = payload.get("release_training_contract")
    if contract is not None and runtime_device != "cuda":
        if (contract.get("execution_profile") != "local-cpu-directml-v1"
                or ((contract.get("model_profiles") or {}).get(model_name) or {}).get(
                    "required_effective_config", {}).get("runtime_device") != runtime_device):
            raise RuntimeError(f"monthly_training_gpu_required:{model_name}")
    max_series = _resolve_max_series(payload)
    training_options = _resolve_nf_training_options(payload, model_name)
    gcs_prefix = str(payload.get("gcs_prefix") or payload.get("data_slice", {}).get("gcs_prefix") or "universal").strip().rstrip("/")
    sequence_gcs_prefix = str(
        payload.get("sequence_gcs_prefix")
        or payload.get("data_slice", {}).get("sequence_gcs_prefix")
        or gcs_prefix
    ).strip().rstrip("/")
    sequence_batch_count = int(
        payload.get("sequence_batch_count")
        or payload.get("data_slice", {}).get("sequence_batch_count")
        or payload.get("batch_count")
        or DEFAULT_BATCH_COUNT
    )

    generation_mode = str(payload.get("generation_mode") or "native").strip().lower()
    payload.setdefault("batch_count", int(payload.get("batch_count") or DEFAULT_BATCH_COUNT))
    from .research_arms import spec_of as _research_spec
    if _research_spec(payload) is not None and generation_mode != "purged_oof":
        raise ValueError("research_arm_requires_purged_oof_fold")

    dataset_source = load_sequence_dataset(payload)
    from .full_fit_scope import sequence_records as scoped_sequence_records
    dataset_source.records, input_scope = scoped_sequence_records(payload, dataset_source.records, horizon=pred_len)
    explicit_test_start = str(payload.get("test_start") or "").strip()
    explicit_test_end = str(payload.get("test_end") or "").strip()
    if generation_mode == "purged_oof":
        result = _train_dense_purged_oof(
            payload,
            model_name=model_name,
            cfg=cfg,
            bucket=bucket,
            records=dataset_source.records,
            version=version,
            seq_len=seq_len,
            pred_len=pred_len,
            max_steps=max_steps,
            batch_size=batch_size,
            seed=seed,
            max_series=max_series,
            gcs_prefix=gcs_prefix,
            training_options=training_options,
        )
        result["elapsed_s"] = round(time.time() - started_at, 3)
        return result
    validation_folds = max(3, int(payload.get("validation_folds") or 5))
    folds: list[dict[str, Any]] = []
    all_pred_return: list[float] = []
    all_actual_return: list[float] = []
    all_oof_rows: list[dict[str, Any]] = []
    pred_col = model_name
    series_filter: dict[str, Any] = {}
    fixed_panel_history = model_name == "iTransformer"
    full_history = training_options.get("oof_training_history_mode") == "full_pit_history"
    if input_scope is not None and not full_history:
        raise ValueError("full_fit_nf_scoped_panel_required")
    if full_history:
        from .sequence_full_fit import full_history_fold_rows, full_history_fit_rows
        cutoff = str(payload.get("run_date") or payload.get("as_of_date") or "")[:10]
        if cutoff and any(str(d)[:10] > cutoff for r in dataset_source.records for d in r.get("dates", [])):
            raise ValueError("full_fit_sequence_future_observations")
    for fold_index in range(validation_folds):
        holdout_offset = (validation_folds - 1 - fold_index) * pred_len if full_history else fold_index * pred_len
        if full_history:
            fold_train_rows, eval_rows, fold_filter = full_history_fold_rows(
                dataset_source.records, seq_len=seq_len, pred_len=pred_len,
                max_series=max_series, holdout_offset=holdout_offset)
        else:
            fold_train_rows, eval_rows, fold_filter = _panel_train_eval_rows(
                dataset_source.records, seq_len=seq_len, pred_len=pred_len,
                max_series=max_series, holdout_offset=holdout_offset,
                fixed_panel_history=fixed_panel_history)
        if fold_index == 0:
            series_filter = fold_filter
        if len(eval_rows) < 10:
            continue
        if generation_mode == "purged_oof":
            eval_rows = [
                row for row in eval_rows
                if explicit_test_start <= str(row.get("signal_date") or "") <= explicit_test_end
            ]
            if len(eval_rows) < 10:
                continue
            fold_train_rows = _filter_panel_to_eval_rows(fold_train_rows, eval_rows)
        fold_nf, fold_df = _train_nf(
            fold_train_rows,
            model_name=cfg["nf_model_name"],
            pred_len=pred_len,
            seq_len=seq_len,
            max_steps=max_steps,
            batch_size=batch_size,
            seed=seed + fold_index,
            n_series=int(fold_filter.get("selected_series", len(eval_rows))),
            training_options=training_options,
        )
        pred_by_id, pred_col = _predict_horizon_by_id_with_column(
            fold_nf,
            fold_df,
            horizon_idx=pred_len,
            model_name=model_name,
        )
        pred_return: list[float] = []
        actual_return: list[float] = []
        market_segments: list[str] = []
        signal_dates_per_row: list[str] = []
        for row in eval_rows:
            uid = str(row["unique_id"])
            if uid not in pred_by_id:
                continue
            entry_open = float(row["entry_open"])
            pred_return.append(float(pred_by_id[uid]) / float(row["last_close"]) - 1.0)
            actual_return.append(float(row["actual_last"]) / entry_open - 1.0 - CANONICAL_ROUNDTRIP_COST_BPS / 10000.0)
            market_segments.append(str(row.get("market") or ""))
            signal_dates_per_row.append(str(row.get("signal_date") or ""))
            all_oof_rows.append({
                "raw_score": pred_return[-1],
                "target": actual_return[-1],
                "date": str(row.get("signal_date") or ""),
                "symbol": uid,
                "market": str(row.get("market") or "TW"),
                "label_known_date": str(row.get("outcome_date") or ""),
            })
        pred_array = np.asarray(pred_return, dtype=float)
        actual_array = np.asarray(actual_return, dtype=float)
        all_pred_return.extend(pred_return)
        all_actual_return.extend(actual_return)
        outcome_dates = sorted({str(row.get("outcome_date")) for row in eval_rows if row.get("outcome_date")})
        signal_dates = sorted({str(row.get("signal_date")) for row in eval_rows if row.get("signal_date")})
        fold_ic = date_market_rank_ic_evidence(
            raw_scores=pred_array,
            targets=actual_array,
            dates=np.asarray(signal_dates_per_row, dtype=object),
            markets=np.asarray(market_segments, dtype=object),
        )
        folds.append({
            "fold_id": f"chronological_{fold_index + 1}",
            "oos_ic": float(fold_ic.get("fold_oos_ic") or 0.0),
            "date_cluster_ics": fold_ic.get("date_cluster_ics") or [],
            "direction_accuracy": direction_accuracy(pred_array, actual_array),
            "test_rows": int(len(actual_array)),
            "coverage": float(len(actual_array) / max(1, len(eval_rows))),
            "signal_date": signal_dates[-1] if signal_dates else None,
            "outcome_date": outcome_dates[-1] if outcome_dates else None,
            "holdout_offset": holdout_offset,
            "purge_horizon": pred_len,
            **({"training_panel": fold_filter} if full_history else {}),
        })
    if len(folds) < 3:
        raise ValueError(
            f"{model_name} chronological validation requires >=3 retrained folds, got {len(folds)} "
            f"(min_history={series_filter.get('min_history')}, "
            f"skipped_short_history={series_filter.get('skipped_short_history')})"
        )
    model_cpcv = build_model_cpcv_evidence(
        model=model_name,
        fold_metrics=folds,
        policy=payload.get("model_cpcv_policy") or None,
        family="learned_sequence",
        coverage_mode="sequence_window",
        method="purged_walk_forward_retrain_rank_ic",
    )
    model_cpcv["rank_ic_semantic_version"] = RANK_IC_SEMANTIC_VERSION
    model_cpcv["validation_design"] = {
        "split_owner": "chronological_signal_date",
        "refit_each_fold": True,
        "non_overlapping_horizons": True,
        "purge_horizon": pred_len,
        "fold_order": "oldest_to_newest",
    }
    oos_ic = float(np.mean([float(fold["oos_ic"]) for fold in folds]))
    all_pred_array = np.asarray(all_pred_return, dtype=float)
    all_actual_array = np.asarray(all_actual_return, dtype=float)
    metrics = {
        "oos_ic": round(float(oos_ic), 6),
        "direction_accuracy": round(float(direction_accuracy(all_pred_array, all_actual_array)), 6),
        "rank_ic_all": round(float(oos_ic), 6),
        "prediction_col_used": pred_col,
        "pbo": cpcv_proxy_pbo(folds),
        "oos_samples": int(len(all_actual_return)),
        "fold_metrics": folds,
        "model_cpcv_decision": model_cpcv.get("decision"),
    }
    oof_artifact = None
    if generation_mode == "purged_oof":
        from .oof_lineage import save_oof_prediction_artifact

        oof_artifact = save_oof_prediction_artifact(
            feature_semantic_version=payload_semantic(payload),
            bucket=bucket,
            gcs_prefix=gcs_prefix,
            cohort_id=str(payload.get("cohort_id") or ""),
            fold_id=str(payload.get("fold_id") or payload.get("window_id") or ""),
            model_name=model_name,
            artifact_version=version,
            raw_scores=np.asarray([row["raw_score"] for row in all_oof_rows], dtype=float),
            targets=np.asarray([row["target"] for row in all_oof_rows], dtype=float),
            dates=np.asarray([row["date"] for row in all_oof_rows], dtype=object),
            symbols=np.asarray([row["symbol"] for row in all_oof_rows], dtype=object),
            markets=np.asarray([row["market"] for row in all_oof_rows], dtype=object),
            label_known_dates=np.asarray([row["label_known_date"] for row in all_oof_rows], dtype=object),
            split_metadata={
                "method": "purged_walk_forward_retrain_rank_ic",
                "train_start": payload.get("train_start"),
                "train_end": payload.get("train_end"),
                "test_start": explicit_test_start,
                "test_end": explicit_test_end,
                "purge_horizon": pred_len,
                "refit_each_fold": True,
            },
        )

    # Validation models are discarded. The serving artifact is refit once on all
    # point-in-time data known at training time.
    deployment_panel = None
    if full_history:
        train_rows, selected_panel, deployment_panel = full_history_fit_rows(
            dataset_source.records, seq_len=seq_len, pred_len=pred_len, max_series=max_series)
        deployment_series = len(selected_panel)
    else:
        train_rows, deployment_series = _panel_full_train_rows(
            dataset_source.records, seq_len=seq_len, pred_len=pred_len,
            max_series=max_series, fixed_panel_history=fixed_panel_history)
    if deployment_series < 10:
        raise ValueError(f"{model_name} deployment refit requires >=10 valid series, got {deployment_series}")
    scoped_window_receipt = None
    if input_scope is not None:
        from .full_fit_scope import complete_nf_window_scope
        scoped_window_receipt = complete_nf_window_scope(input_scope, deployment_panel, horizon=pred_len)
    nf, _deployment_df = _train_nf(
        train_rows,
        model_name=cfg["nf_model_name"],
        pred_len=pred_len,
        seq_len=seq_len,
        max_steps=max_steps,
        batch_size=batch_size,
        seed=seed,
        n_series=deployment_series,
        training_options=training_options,
        require_complete_horizon=input_scope is not None or bool(training_options.get("nf_require_complete_horizon")),
    )
    if scoped_window_receipt is not None:
        input_scope = scoped_window_receipt

    lineage_dates = []
    for row in dataset_source.records[:_sequence_series_limit(max_series, len(dataset_source.records))]:
        dates = row.get("dates") or []
        if dates:
            lineage_dates.extend(str(v) for v in dates[-pred_len:])
    prep_lineage = collect_prep_lineage(
        bucket,
        gcs_prefix=sequence_gcs_prefix,
        batch_count=sequence_batch_count,
        feature_names=["close"],
        rows=len(train_rows),
        dates=lineage_dates,
    )
    prep_freshness = (
        validate_prep_lineage_for_registration(
            prep_lineage,
            as_of_date=payload.get("as_of_date") or payload.get("run_date"),
            max_stale_days=payload.get("max_prep_stale_days"),
            label_horizon_days=payload.get("label_horizon_days"),
        )
        if str(payload.get("candidate_type") or "") == "oof_full_fit_release"
        and dataset_source.source.startswith("gs://")
        and gcs_prefix == "universal"
        and payload.get("disable_stale_prep_guard") is not True
        else {"status": "skipped"}
    )
    training_config_attestation = build_model_training_config_attestation(
        model_name,
        payload,
        {
            "seq_len": seq_len,
            "pred_len": pred_len,
            "max_steps": max_steps,
            "batch_size": batch_size,
            "seed": seed,
            "max_series": max_series,
            "validation_folds": validation_folds,
            "runtime_package": "neuralforecast==" + package_version("neuralforecast"),
            "runtime_device": runtime_device,
            "reproducibility": reproducibility,
            "training_options": training_options,
            "deployment_training_panel": deployment_panel,
            "validation_design": model_cpcv["validation_design"],
            "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
        },
    )
    trained_at = datetime.now(timezone.utc).isoformat()
    metadata = attach_prep_lineage_aliases({
        "schema_version": f"{cfg['artifact_schema']}_metadata_v1",
        "artifact_schema": cfg["artifact_schema"],
        "version": version,
        "model_name": model_name,
        "model_type": cfg["model_type"],
        "family": "time_series",
        "runtime_package": "neuralforecast",
        "trained_at": trained_at,
        "feature_names": ["close"],
        "feature_count": 1,
        "seq_len": seq_len,
        "pred_len": pred_len,
        "max_steps": max_steps,
        "batch_size": batch_size,
        "seed": seed,
        "training_options": training_options,
        "deployment_training_panel": deployment_panel,
        "metrics": metrics,
        "model_cpcv": model_cpcv,
        "rank_ic_semantic_version": RANK_IC_SEMANTIC_VERSION,
        **({"sequence_window_semantic": SEQUENCE_WINDOW_SEMANTIC_CALENDAR_FFILL_V1} if full_history else {}),
        "validation_design": model_cpcv["validation_design"],
        "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
        "deployment_fit": {
            "method": "full_known_history_refit_after_chronological_validation",
            "performed": True,
            "series": deployment_series,
            "validation_models_are_not_served": True,
        },
        "oos_ic": metrics["oos_ic"],
        "direction_accuracy": metrics["direction_accuracy"],
        "input_scope": input_scope,
        "sample_count": int(len(train_rows)),
        "validation_sample_count": int(len(all_actual_return)),
        "dataset_snapshot": {
            "source": dataset_source.source,
            "gcs_prefix": gcs_prefix,
            "sequence_gcs_prefix": sequence_gcs_prefix,
            "batch_count": sequence_batch_count,
            "max_series": max_series,
            "series_filter": series_filter,
            "data_slice_report": data_slice_report(dataset=dataset_source, start_date=payload.get("start_date"), end_date=payload.get("end_date")),
            "prep_lineage": prep_lineage,
            "prep_freshness": prep_freshness,
        },
        **build_model_feature_policy_metadata(
            model_name,
            ["close"],
            selection_evidence={
                "selection_method": "production_artifact",
                "sequence_contract": "sequence_records_v3",
                "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
            },
        ),
        **({"model_training_config_attestation": training_config_attestation} if training_config_attestation else {}),
    }, prep_lineage)
    saved = _save_nf_artifact(bucket, nf, model_name=model_name, version=version, metadata=metadata)
    return {
        "status": "ok",
        "model": model_name,
        "oof_artifact": oof_artifact,
        "version": version,
        "artifact_path": saved["artifact_path"],
        "metadata_path": saved["metadata_path"],
        "checksum": saved["checksum"],
        "metadata": saved["metadata"],
        "metrics": metrics,
        "model_cpcv": model_cpcv,
        "ic_tracking": {
            model_name: {
                "oos_ic": metrics["oos_ic"],
                "oos_samples": metrics["oos_samples"],
                "pbo": metrics["pbo"],
                "passed": float(metrics["oos_ic"] or 0.0) > 0.0,
                "source": "neuralforecast_sequence_oos",
                "model_cpcv": model_cpcv,
            },
        },
        "oos_ic": metrics["oos_ic"],
        "train_samples": int(len(train_rows)),
        "validation_samples": int(len(all_actual_return)),
        "elapsed_s": round(time.time() - started_at, 3),
    }
