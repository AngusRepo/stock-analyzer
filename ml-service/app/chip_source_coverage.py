"""Raw chip-source observation coverage and staleness age histogram (board#93 HL2-1#e).

Pure vectorized Polars/NumPy computation over raw prep inputs (`chips` and
`per_stock_ts`) without touching feature values, `_source_missing__*` masks,
or `missingness_rates`.
"""
from __future__ import annotations

import math
from typing import Any, Iterable, Mapping, Sequence

import numpy as np
import polars as pl

SCHEMA_VERSION = "chip-source-coverage-v1"

# Matches `chip_cols` in `ml-service/app/features/__init__.py:300-305`.
CHIP_FIELDS: tuple[str, ...] = (
    "foreign_net",
    "trust_net",
    "dealer_net",
    "margin_balance",
    "short_balance",
    "broker_net_shares",
    "broker_estimated_amount",
    "broker_count",
    "broker_concentration",
)

_FIELD_INDEX: dict[str, int] = {col: idx for idx, col in enumerate(CHIP_FIELDS)}
_CHIPS_FAST_SCHEMA: dict[str, Any] = {"date": pl.Utf8, **{col: pl.Float64 for col in CHIP_FIELDS}}
_FOREIGN_IDX = _FIELD_INDEX["foreign_net"]
_MARGIN_IDX = _FIELD_INDEX["margin_balance"]

FILL_MODE: dict[str, str] = {
    "foreign_net": "zero",
    "trust_net": "zero",
    "dealer_net": "zero",
    "margin_balance": "ffill",
    "short_balance": "ffill",
    "broker_net_shares": "ffill",
    "broker_estimated_amount": "ffill",
    "broker_count": "ffill",
    "broker_concentration": "ffill",
}

# Only chip columns present in `feature_data_quality.PIT_FIELDS`.
PER_STOCK_TS_CHIP_FIELDS: tuple[str, ...] = ("margin_balance", "short_balance")

BY_DATE_FIELDS: tuple[str, ...] = ("foreign_net", "margin_balance")

AGE_BUCKETS: tuple[str, ...] = ("1", "2", "3-5", "6-20", ">20", "never_observed")

# Matches `universal_training.py:765-766`, where US markets clear `chips_input`.
NO_CHIP_MARKETS: frozenset[str] = frozenset({"US", "NYSE", "NASDAQ"})


def _is_finite_number(value: Any) -> bool:
    if value is None or isinstance(value, bool):
        return False
    try:
        return math.isfinite(float(value))
    except (TypeError, ValueError):
        return False


def _empty_age_hist() -> dict[str, int]:
    return {bucket: 0 for bucket in AGE_BUCKETS}


def _empty_fields(pit_lags: Mapping[str, int] | None = None) -> dict[str, dict[str, Any]]:
    lags = pit_lags or {}
    return {
        col: {
            "rows": 0,
            "observed": 0,
            "age_hist": _empty_age_hist(),
            "fill_mode": FILL_MODE[col],
            "contract_lag_sessions": int(lags.get(col, 0)),
        }
        for col in CHIP_FIELDS
    }


def _normalize_date(raw: Any) -> str:
    if raw is None:
        return ""
    text = raw if isinstance(raw, str) else str(raw)
    if len(text) == 10 and text[4] == "-" and text[7] == "-":
        return text
    return text.strip()[:10]


def _extract_chip_observations(chips: list[dict]) -> tuple[list[str], np.ndarray]:
    """Return `(normalized_dates, bool_obs_matrix[M, 9])` using vectorized Polars."""
    try:
        raw_chips = pl.from_dicts(chips, schema=_CHIPS_FAST_SCHEMA, strict=False)
        if raw_chips.height == 0:
            return [], np.empty((0, len(CHIP_FIELDS)), dtype=bool)
        chip_dates = [_normalize_date(d) for d in raw_chips["date"].to_list()]
        obs_mat = np.isfinite(raw_chips.select(list(CHIP_FIELDS)).to_numpy())
        return chip_dates, obs_mat
    except (pl.exceptions.PolarsError, TypeError, ValueError):
        raw_chips = pl.DataFrame(chips, strict=False, infer_schema_length=None)
        if "date" not in raw_chips.columns or raw_chips.height == 0:
            return [], np.empty((0, len(CHIP_FIELDS)), dtype=bool)
        chip_dates = [
            _normalize_date(d)
            for d in raw_chips["date"].cast(pl.Utf8, strict=False).to_list()
        ]
        exprs: list[pl.Expr] = []
        for col in CHIP_FIELDS:
            if col not in raw_chips.columns or raw_chips.schema[col] in (pl.Boolean, pl.Null):
                exprs.append(pl.lit(False).alias(col))
            else:
                exprs.append(
                    pl.col(col)
                    .cast(pl.Float64, strict=False)
                    .is_finite()
                    .fill_null(False)
                    .alias(col)
                )
        obs_mat = raw_chips.select(exprs).to_numpy()
        return chip_dates, obs_mat


def chip_source_coverage(
    dates: list[str],
    chips: list[dict],
    per_stock_ts: dict | None,
    *,
    market: str,
    pit_lags: dict[str, int],
) -> dict[str, Any]:
    """Compute per-field same-day observation coverage and staleness age buckets.

    An observation counts ONLY when the exact session date carries a finite numeric
    value in raw `chips` (any of the 9 `CHIP_FIELDS`) or in `per_stock_ts[date]`
    (for PIT_FIELDS overlap: `margin_balance`, `short_balance`). Forward-filled or
    `join_asof`-carried values from earlier dates do NOT count as observed.
    """
    lags = pit_lags or {}
    market_norm = str(market or "TW").strip().upper()
    if market_norm in NO_CHIP_MARKETS:
        return {
            "schema_version": SCHEMA_VERSION,
            "fields": _empty_fields(lags),
            "by_date": {col: {} for col in BY_DATE_FIELDS},
            "no_chip_market_rows": len(dates),
        }

    n_rows = len(dates)
    if n_rows == 0:
        return {
            "schema_version": SCHEMA_VERSION,
            "fields": _empty_fields(lags),
            "by_date": {col: {} for col in BY_DATE_FIELDS},
            "no_chip_market_rows": 0,
        }

    date_strs = [_normalize_date(d) for d in dates]
    date_to_pos: dict[str, int] = {}
    dup_positions: dict[str, list[int]] | None = None
    for pos, d_val in enumerate(date_strs):
        if not d_val:
            continue
        prev = date_to_pos.get(d_val)
        if prev is None:
            date_to_pos[d_val] = pos
        else:
            if dup_positions is None:
                dup_positions = {}
            lst = dup_positions.get(d_val)
            if lst is None:
                dup_positions[d_val] = [prev, pos]
            else:
                lst.append(pos)

    obs_mat = np.zeros((n_rows, len(CHIP_FIELDS)), dtype=bool)

    if chips:
        chip_dates, raw_obs = _extract_chip_observations(chips)
        if chip_dates:
            if dup_positions is None:
                row_idxs = np.fromiter(
                    (date_to_pos.get(d, -1) for d in chip_dates),
                    dtype=np.int32,
                    count=len(chip_dates),
                )
                valid = row_idxs >= 0
                if valid.any():
                    np.logical_or.at(obs_mat, row_idxs[valid], raw_obs[valid])
            else:
                for src_idx, d_val in enumerate(chip_dates):
                    if d_val in dup_positions:
                        obs_mat[dup_positions[d_val]] |= raw_obs[src_idx]
                    else:
                        pos = date_to_pos.get(d_val)
                        if pos is not None:
                            obs_mat[pos] |= raw_obs[src_idx]

    if isinstance(per_stock_ts, Mapping) and per_stock_ts:
        for raw_d, entry in per_stock_ts.items():
            if not isinstance(entry, Mapping):
                continue
            d_norm = _normalize_date(raw_d)
            if not d_norm:
                continue
            if dup_positions is not None and d_norm in dup_positions:
                targets: Any = dup_positions[d_norm]
            else:
                pos = date_to_pos.get(d_norm)
                if pos is None:
                    continue
                targets = pos
            for col in PER_STOCK_TS_CHIP_FIELDS:
                if col in entry and _is_finite_number(entry.get(col)):
                    obs_mat[targets, _FIELD_INDEX[col]] = True

    idx_col = np.arange(n_rows, dtype=np.int32)[:, None]
    last_idx = np.maximum.accumulate(np.where(obs_mat, idx_col, -1), axis=0)
    age_mat = np.where(last_idx >= 0, idx_col - last_idx, -1)

    fields: dict[str, dict[str, Any]] = {}
    for col_idx, col in enumerate(CHIP_FIELDS):
        ages = age_mat[:, col_idx]
        never_cnt = int(np.count_nonzero(ages < 0))
        valid_ages = ages[ages >= 0]
        counts = np.bincount(np.minimum(valid_ages, 21), minlength=22)
        fields[col] = {
            "rows": n_rows,
            "observed": int(counts[0]),
            "age_hist": {
                "1": int(counts[1]),
                "2": int(counts[2]),
                "3-5": int(counts[3:6].sum()),
                "6-20": int(counts[6:21].sum()),
                ">20": int(counts[21]),
                "never_observed": never_cnt,
            },
            "fill_mode": FILL_MODE[col],
            "contract_lag_sessions": int(lags.get(col, 0)),
        }

    fn_list = obs_mat[:, _FOREIGN_IDX].tolist()
    mb_list = obs_mat[:, _MARGIN_IDX].tolist()
    if dup_positions is None:
        by_date_foreign = {d: [1 if f else 0, 1] for d, f in zip(date_strs, fn_list) if d}
        by_date_margin = {d: [1 if m else 0, 1] for d, m in zip(date_strs, mb_list) if d}
    else:
        by_date_foreign = {}
        by_date_margin = {}
        for d, f, m in zip(date_strs, fn_list, mb_list):
            if not d:
                continue
            pf = by_date_foreign.get(d)
            if pf is None:
                by_date_foreign[d] = [1 if f else 0, 1]
            else:
                pf[0] += 1 if f else 0
                pf[1] += 1
            pm = by_date_margin.get(d)
            if pm is None:
                by_date_margin[d] = [1 if m else 0, 1]
            else:
                pm[0] += 1 if m else 0
                pm[1] += 1

    return {
        "schema_version": SCHEMA_VERSION,
        "fields": fields,
        "by_date": {
            "foreign_net": by_date_foreign,
            "margin_balance": by_date_margin,
        },
        "no_chip_market_rows": 0,
    }


def merge_chip_source_coverage(
    items: Iterable[Mapping[str, Any]],
    *,
    pit_lags: Mapping[str, int] | None = None,
) -> dict[str, Any]:
    """Merge per-stock or per-batch `chip_source_coverage` dicts into one summary."""
    fields = _empty_fields(pit_lags)
    by_date_acc: dict[str, dict[str, list[int]]] = {col: {} for col in BY_DATE_FIELDS}
    no_chip_market_rows = 0
    errors = 0
    error_types: dict[str, int] = {}

    for item in items:
        if not isinstance(item, Mapping) or not item:
            continue
        err_name = item.get("error")
        if isinstance(err_name, str) and err_name.strip():
            key = err_name.strip()
            errors += 1
            error_types[key] = error_types.get(key, 0) + 1
            continue
        item_errors = int(item.get("errors") or 0)
        if item_errors > 0:
            errors += item_errors
        item_error_types = item.get("error_types")
        if isinstance(item_error_types, Mapping):
            for etype, ecnt in item_error_types.items():
                if isinstance(etype, str) and etype.strip() and int(ecnt or 0) > 0:
                    key = etype.strip()
                    error_types[key] = error_types.get(key, 0) + int(ecnt)
        no_chip_market_rows += int(item.get("no_chip_market_rows") or 0)
        item_fields = item.get("fields")
        if isinstance(item_fields, Mapping):
            for col in CHIP_FIELDS:
                src = item_fields.get(col)
                if not isinstance(src, Mapping):
                    continue
                dst = fields[col]
                dst["rows"] += int(src.get("rows") or 0)
                dst["observed"] += int(src.get("observed") or 0)
                if pit_lags is None and "contract_lag_sessions" in src:
                    dst["contract_lag_sessions"] = max(
                        dst["contract_lag_sessions"],
                        int(src.get("contract_lag_sessions") or 0),
                    )
                src_hist = src.get("age_hist")
                if isinstance(src_hist, Mapping):
                    for bucket in AGE_BUCKETS:
                        dst["age_hist"][bucket] += int(src_hist.get(bucket) or 0)

        item_by_date = item.get("by_date")
        if isinstance(item_by_date, Mapping):
            for col in BY_DATE_FIELDS:
                series = item_by_date.get(col)
                if not isinstance(series, Mapping):
                    continue
                target = by_date_acc[col]
                for d_key, pair in series.items():
                    if not isinstance(pair, Sequence) or len(pair) < 2:
                        continue
                    obs_cnt, row_cnt = int(pair[0]), int(pair[1])
                    existing = target.get(d_key)
                    if existing is None:
                        target[d_key] = [obs_cnt, row_cnt]
                    else:
                        existing[0] += obs_cnt
                        existing[1] += row_cnt

    return {
        "schema_version": SCHEMA_VERSION,
        "fields": fields,
        "by_date": {
            col: {d_key: by_date_acc[col][d_key] for d_key in sorted(by_date_acc[col])}
            for col in BY_DATE_FIELDS
        },
        "no_chip_market_rows": no_chip_market_rows,
        "errors": errors,
        "error_types": {k: error_types[k] for k in sorted(error_types)},
    }
