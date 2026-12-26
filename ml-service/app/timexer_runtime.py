"""Pinned official TimeXer: causal inputs and immutable checkpoint inference.

The two variants have the exact architecture/transforms used by the accepted
research comparison. Price-only does not consume exogenous values. Both retain
the same point-in-time feature-availability eligibility as that comparison.
"""
from __future__ import annotations

import hashlib
import io
from types import SimpleNamespace
from typing import Any

import numpy as np
from .formal_feature_contract import feature_count, timexer_semantic, FEATURE131_SEMANTIC

SCHEMA = "stockvision-official-timexer-v1"
OFFICIAL_COMMIT = "76011909357972bd55a27adba2e1be994d81b327"
SCORE_SEMANTIC = "forecast-t5-over-signal-close-gross-v1"
ARCHITECTURE = {
    "seq_len": 168, "patch_len": 24, "pred_len": 5, "d_model": 512,
    "d_ff": 512, "e_layers": 3, "n_heads": 8, "dropout": 0.1, "use_norm": True,
}


def validate_settings(settings: dict, exogenous: bool) -> None:
    timexer_semantic(settings)
    if type(exogenous) is not bool or settings.get("official_commit") != OFFICIAL_COMMIT:
        raise ValueError("timexer_source_or_variant_mismatch")
    if any(settings.get(key) != value for key, value in ARCHITECTURE.items()):
        raise ValueError("timexer_unapproved_architecture")
    if settings.get("max_exogenous_staleness_sessions", 1) != 1:
        raise ValueError("timexer_unapproved_asof_policy")


def official_model(settings: dict, exogenous: bool, *, exogenous_count: int | None = None):
    """exogenous_count: a market research arm's exogenous width (app.research_market_arms); None is the
    formal feature count."""
    from .vendor.timexer.models.TimeXer import Model
    validate_settings(settings, exogenous)
    if exogenous_count is not None and not exogenous:
        raise ValueError("timexer_exogenous_count_without_exogenous")
    width = feature_count(timexer_semantic(settings)) if exogenous_count is None else int(exogenous_count)
    return Model(SimpleNamespace(**ARCHITECTURE, features="MS" if exogenous else "M",
        task_name="short_term_forecast", enc_in=(width + 1) if exogenous else 1,
        factor=5, embed="timeF", freq="d", activation="gelu"))


def _causal_input_with_reason(history, features, calendar, day: str, *, settings: dict, exogenous: bool):
    """Return (causal_tuple, None) or (None, unavailable_reason)."""
    validate_settings(settings, exogenous)
    dates, prices = np.asarray(history[0], dtype=str), np.asarray(history[1], dtype=np.float32)
    feature_dates, matrix = np.asarray(features[0], dtype=str), np.asarray(features[1], dtype=np.float32)
    calendar = np.asarray(calendar, dtype=str)
    if (dates.ndim != 1 or prices.shape != dates.shape or feature_dates.ndim != 1
            or matrix.shape != (len(feature_dates), feature_count(timexer_semantic(settings))) or calendar.ndim != 1
            or any(np.any(values[1:] <= values[:-1]) for values in (dates, feature_dates, calendar))):
        raise ValueError("timexer_input_shape_or_order_invalid")
    end = int(np.searchsorted(dates, day, side="right"))
    length = settings["seq_len"]
    if end < length or dates[end - 1] != day:
        return None, "timexer_causal_context_unavailable"
    dates, prices = dates[end-length:end], prices[end-length:end]
    if not np.isin(dates, calendar).all():
        return None, "timexer_window_session_not_canonical"
    indices = np.searchsorted(feature_dates, dates, side="right") - 1
    if np.any(indices < 0):
        return None, "timexer_causal_context_unavailable"
    observed = feature_dates[indices]
    ages = np.searchsorted(calendar, dates, side="right") - np.searchsorted(calendar, observed, side="right")
    if observed[-1] != day or np.any(observed > dates) or np.any(ages > 1):
        return None, "timexer_causal_context_unavailable"
    if not np.isfinite(prices).all() or np.any(prices <= 0):
        raise ValueError("timexer_invalid_observed_prices")
    mean, scale = float(prices.mean()), float(prices.std()) + 1e-4
    price = ((prices - mean) / scale).reshape(-1, 1)
    values = np.concatenate([matrix[indices], price], axis=1) if exogenous else price
    if not np.isfinite(values).all():
        raise ValueError("timexer_nonfinite_causal_input")
    return (values.astype(np.float32), mean, scale, float(prices[-1])), None


def causal_input(history, features, calendar, day: str, *, settings: dict, exogenous: bool):
    """No outcomes, future filling, latest-price substitution or truncated pool."""
    item, _ = _causal_input_with_reason(history, features, calendar, day, settings=settings, exogenous=exogenous)
    return item


def load_checkpoint(raw: bytes, *, expected_checksum: str, expected_variant: str, device="cpu"):
    """Explicit immutable identity; no latest pointer, refit or model fallback."""
    import torch
    if expected_variant not in {"price", "exo137", "price131", "exo131"}:
        raise ValueError("timexer_unknown_variant")
    from .timexer_contract import canonical_checksum
    if canonical_checksum(hashlib.sha256(raw).hexdigest()) != canonical_checksum(expected_checksum):
        raise ValueError("timexer_artifact_checksum_mismatch")
    checkpoint = torch.load(io.BytesIO(raw), map_location="cpu", weights_only=True)
    if set(checkpoint) - {"state_dict", "settings", "exogenous", "stockvision"}:
        raise ValueError("timexer_checkpoint_fields_invalid")
    settings, exogenous = checkpoint["settings"], checkpoint["exogenous"]
    validate_settings(settings, exogenous)
    new_schema = timexer_semantic(settings) == FEATURE131_SEMANTIC
    if new_schema != (expected_variant in {"price131", "exo131"}):
        raise ValueError("timexer_artifact_feature_version_mismatch")
    if exogenous != (expected_variant in {"exo137", "exo131"}):
        raise ValueError("timexer_artifact_variant_mismatch")
    model = official_model(settings, exogenous)
    model.load_state_dict(checkpoint["state_dict"], strict=True)
    model.to(device)
    model.eval()
    return model, settings


def predict_inputs(model, inputs: list, *, device="cpu", batch_size=64) -> np.ndarray:
    import torch
    if not isinstance(batch_size, int) or not 1 <= batch_size <= 64:
        raise ValueError("timexer_inference_batch_out_of_bounds")
    output = []
    with torch.inference_mode():
        for start in range(0, len(inputs), batch_size):
            batch = inputs[start:start + batch_size]
            values = torch.from_numpy(np.stack([row[0] for row in batch])).to(device)
            forecasts = model(values, None, None, None)[:, -1, 0].cpu().numpy()
            output.extend(float((value * row[2] + row[1]) / row[3] - 1)
                          for row, value in zip(batch, forecasts, strict=True))
    result = np.asarray(output, dtype=float)
    if not np.isfinite(result).all():
        raise ValueError("timexer_nonfinite_prediction")
    return result


def predict_asof(model, *, settings: dict, exogenous: bool, histories: dict,
                 feature_histories: dict, calendar, symbols: list[str], signal_date: str,
                 device="cpu") -> list[dict[str, Any]]:
    if len(symbols) != len(set(symbols)):
        raise ValueError("timexer_duplicate_requested_symbol")
    output, pending = [], []
    for symbol in symbols:
        if symbol in histories and symbol in feature_histories:
            item, reason = _causal_input_with_reason(
                histories[symbol], feature_histories[symbol], calendar,
                signal_date, settings=settings, exogenous=exogenous,
            )
        else:
            item, reason = None, "timexer_causal_context_unavailable"
        row = {"symbol": symbol, "raw_score": None, "available": item is not None,
            "reason": None if item is not None else reason}
        output.append(row)
        if item is not None:
            pending.append((row, item))
        # Inference is streamed by batch rather than retaining every full tensor.
        if len(pending) == 64:
            predictions = predict_inputs(model, [item for _, item in pending], device=device)
            for (target, _), value in zip(pending, predictions, strict=True):
                target["raw_score"] = float(value)
            pending.clear()
    if pending:
        predictions = predict_inputs(model, [item for _, item in pending], device=device)
        for (target, _), value in zip(pending, predictions, strict=True):
            target["raw_score"] = float(value)
    return output
