"""Single owner of the crash-state stock feature block (`crash_ld5`, board#805 SPEC r1).

Computes past-5-trading-day limit-down count per (date, symbol) strictly from the prep-bound
sealed price capture (`raw/daily_price_full_vintage/{close,adj_close}.parquet`), verified by
sha256 through `alstm_family.read_capture_wide`.

One code path across walk-forward fold, full-fit release, daily serving, and ten-year screen:
  valid(t, s)     = close[t, s] > 0 and adj_close[t, s] > 0 (both finite)
  ret(t, s)       = round(adj_close[t, s] / adj_close[t - 1, s] - 1, 6)  # iff t and t-1 valid
  limit_down(t,s) = 1 if -0.105 <= ret(t, s) <= -0.095 else 0            # NaN ret -> 0
  crash_ld5(t, s) = sum_{k=t-4..t} limit_down(k, s)                      # NaN for t < 4
"""
from __future__ import annotations

import hashlib
import json
from typing import Any, Callable, Sequence

import numpy as np

STEP = "stock_block:crash_state_v1"
FORMULA = "crash-ld5-v1"
COLUMNS: tuple[str, ...] = ("crash_ld5",)
CAPTURE_FIELDS: tuple[str, ...] = ("close", "adj_close")
BAND: tuple[float, float] = (-0.105, -0.095)
WINDOW = 5
MAX_UNMAPPED_RATE = 0.001


def limit_down_flags(close: np.ndarray, adj_close: np.ndarray) -> np.ndarray:
    """Boolean [n_day, n_sym] matrix of limit-down days using adjusted close returns.

    Raw `close` only checks whether the stock traded on that session (> 0 and finite);
    adjusted close returns exclude ex-dividend / split / capital-reduction false limit-downs,
    and the [-10.5%, -9.5%] band with 6-decimal rounding avoids float edge flips (e.g. 10 -> 9.05)
    while excluding no-limit moves beyond -10.5%.
    """
    close_arr = np.asarray(close, dtype=np.float64)
    adj_arr = np.asarray(adj_close, dtype=np.float64)
    if close_arr.ndim != 2 or close_arr.shape != adj_arr.shape:
        raise ValueError("crash_state_price_shape_mismatch")

    valid = (
        np.isfinite(close_arr)
        & (close_arr > 0.0)
        & np.isfinite(adj_arr)
        & (adj_arr > 0.0)
    )
    adj = np.where(valid, adj_arr, np.nan)
    ret = np.full(adj.shape, np.nan, dtype=np.float64)
    if adj.shape[0] >= 2:
        with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
            ret[1:] = np.round(adj[1:] / adj[:-1] - 1.0, 6)
    with np.errstate(invalid="ignore"):
        return (ret >= BAND[0]) & (ret <= BAND[1])


def build(read_bytes: Callable[[str], bytes], capture: dict[str, Any]) -> dict[str, Any]:
    """Read sealed price capture (`close`, `adj_close`) and build the full (day x symbol) `crash_ld5` block."""
    if not isinstance(capture, dict):
        raise ValueError("crash_state_price_capture_missing")
    from .alstm_family import read_capture_wide

    dates, symbols, fields, base_receipt = read_capture_wide(
        read_bytes,
        capture,
        fields=CAPTURE_FIELDS,
    )
    flags = limit_down_flags(fields["close"], fields["adj_close"]).astype(np.float64)
    ld5 = np.full(flags.shape, np.nan, dtype=np.float64)
    if flags.shape[0] >= WINDOW:
        cumsum = np.vstack([np.zeros((1, flags.shape[1]), dtype=np.float64), np.cumsum(flags, axis=0)])
        ld5[WINDOW - 1 :] = cumsum[WINDOW:] - cumsum[:-WINDOW]
    ld5 = np.ascontiguousarray(ld5, dtype=np.float64)

    header = json.dumps([list(map(str, dates)), list(symbols)], separators=(",", ":")).encode("utf-8")
    block_sha256 = hashlib.sha256(header + ld5.tobytes()).hexdigest()
    receipt = {
        **base_receipt,
        "formula": FORMULA,
        "columns": list(COLUMNS),
        "window": int(WINDOW),
        "band": [float(BAND[0]), float(BAND[1])],
        "block_sha256": block_sha256,
    }
    return {
        "dates": dates,
        "symbols": symbols,
        "ld5": ld5,
        "receipt": receipt,
    }


def attach(
    X: np.ndarray,
    names: Sequence[str],
    dates: Sequence[Any],
    symbols: Sequence[Any],
    block: dict[str, Any],
) -> tuple[np.ndarray, list[str], np.ndarray, dict[str, Any]]:
    """Append `crash_ld5` as the last column aligned by (date, symbol).

    Rows unmapped to the capture or falling in the capture's first 4 sessions receive NaN
    (never zero-filled) and are flagged True in the returned `unmapped_mask`.
    """
    from .alstm_family import PAD, map_rows

    if not isinstance(block, dict) or not all(k in block for k in ("dates", "symbols", "ld5", "receipt")):
        raise ValueError("crash_state_block_invalid")
    X_arr = np.asarray(X)
    names_list = [str(c) for c in names]
    if X_arr.ndim != 2 or X_arr.shape[1] != len(names_list):
        raise ValueError("crash_state_feature_matrix_shape_mismatch")
    if len(dates) != X_arr.shape[0] or len(symbols) != X_arr.shape[0]:
        raise ValueError("crash_state_row_keys_length_mismatch")
    if set(COLUMNS) & set(names_list):
        raise ValueError("crash_state_column_already_present")

    si, pos, mapped = map_rows(block["dates"], block["symbols"], dates, symbols)
    di = pos - PAD
    ld5_grid = np.asarray(block["ld5"], dtype=np.float64)
    vals = np.where(mapped, ld5_grid[np.maximum(di, 0), np.maximum(si, 0)], np.nan)
    unmapped_mask = ~np.isfinite(vals)

    out_dtype = X_arr.dtype if np.issubdtype(X_arr.dtype, np.floating) else np.float64
    X_out = np.column_stack([X_arr.astype(out_dtype, copy=False), vals.astype(out_dtype)])
    names_out = [*names_list, *COLUMNS]

    with np.errstate(invalid="ignore"):
        ge1_count = int(np.sum(np.isfinite(vals) & (vals >= 1.0)))
    receipt = {
        "step": STEP,
        **block["receipt"],
        "rows": int(len(vals)),
        "rows_unmapped": int(unmapped_mask.sum()),
        "rows_ld5_ge1": ge1_count,
    }
    return X_out, names_out, unmapped_mask, receipt


def transform(data: dict[str, Any], *, ctx: dict[str, Any] | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
    """Training/fold/full-fit adapter for `stock_block:crash_state_v1` in `TRANSFORMS`."""
    from .research_data_arms import _checked, prep_manifest

    _checked(data)
    ctx_map = ctx or {}
    bucket = ctx_map.get("bucket")
    prep_prefix = ctx_map.get("prep_prefix")
    if bucket is None or not prep_prefix:
        raise ValueError("crash_state_transform_context_missing")

    manifest = prep_manifest(bucket, str(prep_prefix))
    capture = manifest.get("price_capture")
    if not isinstance(capture, dict):
        raise ValueError("crash_state_price_capture_missing")

    block = build(lambda path: bucket.blob(path).download_as_bytes(), capture)
    names = list(data.get("feature_names") or ctx_map.get("feature_names") or [])
    if len(names) != int(np.asarray(data["X"]).shape[1]):
        raise ValueError("crash_state_feature_names_mismatch")

    X_out, names_out, unmapped_mask, receipt = attach(
        data["X"],
        names,
        data["dates"],
        data["symbols"],
        block,
    )
    n_rows = int(len(unmapped_mask))
    if n_rows > 0 and float(unmapped_mask.mean()) > MAX_UNMAPPED_RATE:
        raise ValueError(f"crash_state_rows_unmapped:{int(unmapped_mask.sum())}/{n_rows}")

    return {**data, "X": X_out, "feature_names": names_out}, receipt
