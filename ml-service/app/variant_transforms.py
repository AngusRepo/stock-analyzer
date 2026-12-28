"""Data-side feature, market-block, Rank-Gauss, and label transforms for R33 decoupling (#713-D1).

Registered in `app.research_data_arms.TRANSFORMS` (and automatically exposed via
`app.research_arms.DATA_TRANSFORMS`):

  daily_rank_gauss       within-day cross-sectional Rank-Gauss with market & constant-day passthrough
  feature_pool:all131    full FEATURES131 stock pool (preserves attached market block if present)
  feature_pool:notech38  38 non-technical features (chip 12 + fund_val 9 + size_liq_vol 17)
  feature_pool:chipfund21 21 chip + fundamental/valuation features (chip 12 + fund_val 9)
  market_block:mkt16     attaches sealed mkt16 market conditioner via market_conditioner.apply_block
  label_horizon:20       20-session adjusted target: adj_open(t+1) -> adj_close(t+20) - 18bp, lkd = t+20
  label_resid3           daily OLS residual of 5d rank target on (return_5d, l1_return20d, BETA_60), re-ranked

Transform ordering rule (SPEC §3.3, §12 #8):
  `market_block:mkt16` MUST execute BEFORE `feature_pool:<name>` because `market_conditioner.apply_block`
  requires its input columns to match `FEATURES131` exactly (`market_conditioner.py:447-448`).
"""
from __future__ import annotations

import hashlib
import json
from datetime import date
from functools import lru_cache
from pathlib import Path
from typing import Any

import numpy as np

from .formal_feature_contract import FEATURES131
from .target_rank_scope import recompute_global_cross_sectional_rank

SCHEMA = "variant-transform-v1"
CONTRACT_NAME = "family_feature_pools_v1.json"
CONTRACT_SCHEMA = "family-feature-pools-contract-v1"

MKT_BASE_COLUMNS: tuple[str, ...] = ("us_sentiment_score", "advance_ratio")
RESID3_FACTORS: tuple[str, ...] = ("return_5d", "l1_return20d", "BETA_60")
RG_MIN_DAY_FINITE = 5
RG_CLIP_LO = 1e-4
RG_CLIP_HI = 1.0 - 1e-4
RESID3_MIN_DAY_ROWS = 10


def _sha_json(obj: Any) -> str:
    return hashlib.sha256(json.dumps(obj, separators=(",", ":"), sort_keys=True).encode("utf-8")).hexdigest()


def _sha_list(items: list[str] | tuple[str, ...]) -> str:
    return hashlib.sha256(json.dumps(list(items), separators=(",", ":")).encode("utf-8")).hexdigest()


def _ndtri(u: np.ndarray) -> np.ndarray:
    """Inverse standard normal CDF (scipy.special.ndtri with torch.special.ndtri fallback)."""
    try:
        from scipy.special import ndtri
        return np.asarray(ndtri(u), dtype=np.float64)
    except ImportError:
        import torch
        return torch.special.ndtri(torch.as_tensor(u, dtype=torch.float64)).numpy()


def _rank_average(values: np.ndarray) -> np.ndarray:
    """1-based average-tie ranks, strictly invariant to input row permutation."""
    try:
        from scipy.stats import rankdata
        return np.asarray(rankdata(values, method="average"), dtype=np.float64)
    except ImportError:
        arr = np.asarray(values, dtype=np.float64)
        order = np.argsort(arr, kind="mergesort")
        sorted_vals = arr[order]
        n = len(arr)
        ranks = np.empty(n, dtype=np.float64)
        i = 0
        while i < n:
            j = i + 1
            while j < n and sorted_vals[j] == sorted_vals[i]:
                j += 1
            avg_rank = 0.5 * (i + 1 + j)
            ranks[order[i:j]] = avg_rank
            i = j
        return ranks


def _contract_paths() -> list[Path]:
    here = Path(__file__).resolve()
    return [
        Path("/root/data/feature_registry") / CONTRACT_NAME,
        Path("/app/data/feature_registry") / CONTRACT_NAME,
        here.parents[2] / "data" / "feature_registry" / CONTRACT_NAME,
    ]


@lru_cache(maxsize=1)
def load_pool_contract() -> dict[str, Any]:
    """Load and checksum-verify `data/feature_registry/family_feature_pools_v1.json`."""
    from .pit_contract import _exists
    for path in _contract_paths():
        if _exists(path):
            contract = json.loads(path.read_text(encoding="utf-8"))
            if contract.get("schema_version") != CONTRACT_SCHEMA:
                raise ValueError("family_feature_pools_contract_schema_invalid")
            unsigned = {k: v for k, v in contract.items() if k != "contract_sha256"}
            expected = _sha_json(unsigned)
            if contract.get("contract_sha256") != expected:
                raise ValueError("family_feature_pools_contract_checksum_invalid")
            return contract
    raise FileNotFoundError("family_feature_pools_contract_missing")


def default_rg_passthrough() -> frozenset[str]:
    """Market-level columns that pass through Rank-Gauss unchanged (SPEC §3.2; #747 PR-2b).

    Derives the union of `add` columns across every arm declared in
    `market_conditioner_contract_v1.json` so official-flow arms (`mkt16o`, `mkt18o`)
    and any future arms are preserved by `select_feature_pool` and passed through RG unchanged.
    """
    from .market_conditioner import arm_columns, load_contract
    cols: set[str] = set(MKT_BASE_COLUMNS)
    contract = load_contract()
    for arm in (contract.get("arms") or {}):
        try:
            added, _ = arm_columns(arm)
        except ValueError:
            continue
        cols.update(added)
    return frozenset(cols)


def _resolve_feature_names(data: dict, ctx: dict | None = None) -> list[str]:
    names = data.get("feature_names")
    if names is None and ctx:
        names = ctx.get("feature_names")
    if names is not None:
        resolved = [str(c) for c in names]
        if len(resolved) != np.asarray(data["X"]).shape[1]:
            raise ValueError("variant_transform_feature_names_length_mismatch")
        return resolved
    ncols = np.asarray(data["X"]).shape[1]
    if ncols == len(FEATURES131):
        return list(FEATURES131)
    raise ValueError(f"variant_transform_feature_names_required_for_width:{ncols}")


def _is_valid_iso_date(value: Any) -> bool:
    text = str(value or "").strip()
    if len(text) != 10:
        return False
    try:
        date.fromisoformat(text)
        return True
    except ValueError:
        return False


def _take_aligned(data: dict, keep: np.ndarray) -> dict:
    from .research_data_arms import ROW_KEYS
    out = {key: data[key][keep] for key in ROW_KEYS}
    if "feature_names" in data:
        out["feature_names"] = list(data["feature_names"])
    if "score_only" in data:
        out["score_only"] = np.asarray(data["score_only"], dtype=bool)[keep]
    return out


# ── Rank-Gauss (SPEC §3.2) ──────────────────────────────────────────────────────────────────────


def daily_rank_gauss(
    X: np.ndarray,
    dates: Any,
    feature_names: list[str] | tuple[str, ...],
    *,
    passthrough: set[str] | frozenset[str] | tuple[str, ...] | list[str] | None = None,
    min_universe_size: int | None = None,
    score_only: np.ndarray | None = None,
) -> tuple[np.ndarray, dict[str, Any]]:
    """Within-day cross-sectional Rank-Gauss transform with SPEC §3.2 passthrough rules.

    - Columns in `passthrough` (default: `us_sentiment_score`, `advance_ratio`, and all added
      `market_conditioner` block columns) pass through unchanged.
    - For non-passthrough columns, grouped by date (`YYYY-MM-DD`):
      * If daily finite count < 5: output 0.0.
      * If daily finite distinct count <= 1: finite values pass through unchanged (non-finite -> 0.0)
        and `receipt["constant_day_cells"]` is incremented.
      * Otherwise: `u = (rank_avg - 0.5) / cnt`, `ndtri(clip(u, 1e-4, 1 - 1e-4))` cast to float32
        (bit-exact with `wave1_mac_fast.py:98-123` on non-market, non-constant columns).
    - When `score_only` is provided (Card #981): trainable rows (`~score_only`) on mixed days are
      ranked strictly over `~score_only` so adding `score_only` rows NEVER alters any trainable
      feature value; `score_only` rows on mixed or pure score-only days are ranked over the full
      day cross-section (matching serving).
    - Strictly invariant to input row permutation.
    - When `min_universe_size` is set (serving guard), any day with fewer rows raises
      `ValueError("variant_rg_universe_incomplete")`.
    """
    X_in = np.asarray(X)
    if X_in.ndim != 2:
        raise ValueError("variant_rg_requires_2d_matrix")
    n, p = X_in.shape
    names = [str(c) for c in feature_names]
    if len(names) != p:
        raise ValueError(f"variant_rg_feature_names_mismatch:{len(names)}!={p}")
    date_keys = np.asarray([str(d)[:10] for d in np.asarray(dates).reshape(-1)])
    if len(date_keys) != n:
        raise ValueError(f"variant_rg_dates_length_mismatch:{len(date_keys)}!={n}")
    score_only_arr: np.ndarray | None = None
    if score_only is not None:
        score_only_arr = np.asarray(score_only, dtype=bool).reshape(-1)
        if len(score_only_arr) != n:
            raise ValueError(f"variant_rg_score_only_length_mismatch:{len(score_only_arr)}!={n}")
        if not score_only_arr.any():
            score_only_arr = None

    pt_set = default_rg_passthrough() if passthrough is None else frozenset(str(c) for c in passthrough)
    pt_mask = np.asarray([name in pt_set for name in names], dtype=bool)
    out_dtype = np.float32 if X_in.dtype == np.float32 else np.float64
    X_arr = X_in.astype(out_dtype, copy=False)
    X_out = np.zeros((n, p), dtype=out_dtype)
    if pt_mask.any():
        X_out[:, pt_mask] = X_arr[:, pt_mask]

    if n == 0:
        return X_out, {
            "schema_version": SCHEMA,
            "transform": "daily_rank_gauss",
            "rows": 0,
            "cols": int(p),
            "unique_dates": 0,
            "passthrough_cols": [names[j] for j in range(p) if pt_mask[j]],
            "transformed_cols_count": int((~pt_mask).sum()),
            "constant_day_cells": 0,
            "low_count_cells": 0,
            "transformed_cells": 0,
        }

    order = np.argsort(date_keys, kind="mergesort")
    sorted_dates = date_keys[order]
    splits = np.flatnonzero(sorted_dates[1:] != sorted_dates[:-1]) + 1
    starts = np.concatenate([[0], splits])
    ends = np.concatenate([splits, [n]])

    constant_day_cells = 0
    low_count_cells = 0
    transformed_cells = 0
    non_pt_cols = np.flatnonzero(~pt_mask)

    def _apply_day_group(group_idx: np.ndarray, write_mask: np.ndarray | None = None, count_stats: bool = True) -> None:
        nonlocal constant_day_cells, low_count_cells, transformed_cells
        gm = len(group_idx)
        if gm < RG_MIN_DAY_FINITE:
            if count_stats:
                low_count_cells += int(len(non_pt_cols))
            return
        block = X_arr[group_idx]
        for j in non_pt_cols:
            col = block[:, j]
            fin = np.isfinite(col)
            cnt = int(fin.sum())
            if cnt < RG_MIN_DAY_FINITE:
                if count_stats:
                    low_count_cells += 1
                continue
            vals = col[fin]
            if float(vals.min()) == float(vals.max()):
                if write_mask is None:
                    X_out[group_idx[fin], j] = vals
                else:
                    sel = fin & write_mask
                    X_out[group_idx[sel], j] = col[sel]
                if count_stats:
                    constant_day_cells += 1
                continue
            rk = _rank_average(vals)
            u = (rk - 0.5) / cnt
            rg_vals = _ndtri(np.clip(u, RG_CLIP_LO, RG_CLIP_HI)).astype(np.float32)
            if write_mask is None:
                X_out[group_idx[fin], j] = rg_vals
            else:
                sel = write_mask[fin]
                X_out[group_idx[fin][sel], j] = rg_vals[sel]
            if count_stats:
                transformed_cells += 1

    for s, e in zip(starts, ends):
        idx = order[s:e]
        m = len(idx)
        if min_universe_size is not None and m < int(min_universe_size):
            raise ValueError(f"variant_rg_universe_incomplete:{sorted_dates[s]}:{m}<{min_universe_size}")
        if score_only_arr is None:
            _apply_day_group(idx, write_mask=None, count_stats=True)
            continue
        so_day = score_only_arr[idx]
        if not so_day.any() or so_day.all():
            _apply_day_group(idx, write_mask=None, count_stats=True)
        else:
            # Mixed day: compute trainable rows over strictly trainable scope (bit-exact invariance),
            # and compute score_only rows over full day cross-section without touching trainable rows.
            _apply_day_group(idx[~so_day], write_mask=None, count_stats=True)
            _apply_day_group(idx, write_mask=so_day, count_stats=False)

    receipt = {
        "schema_version": SCHEMA,
        "transform": "daily_rank_gauss",
        "rows": int(n),
        "cols": int(p),
        "unique_dates": int(len(starts)),
        "passthrough_cols": [names[j] for j in range(p) if pt_mask[j]],
        "transformed_cols_count": int(len(non_pt_cols)),
        "constant_day_cells": int(constant_day_cells),
        "low_count_cells": int(low_count_cells),
        "transformed_cells": int(transformed_cells),
    }
    return X_out, receipt


def daily_rank_gauss_transform(data: dict, *, ctx: dict | None = None) -> tuple[dict, dict]:
    """`TRANSFORMS` adapter for `daily_rank_gauss`."""
    from .research_data_arms import ROW_KEYS, _checked
    rows = _checked(data)
    ctx = ctx or {}
    feature_names = _resolve_feature_names(data, ctx)
    X_rg, rg_receipt = daily_rank_gauss(
        data["X"],
        data["dates"],
        feature_names,
        passthrough=ctx.get("passthrough"),
        min_universe_size=ctx.get("min_universe_size"),
        score_only=data.get("score_only"),
    )
    out = {**{key: data[key] for key in ROW_KEYS}, "X": X_rg, "feature_names": feature_names}
    if "score_only" in data:
        out["score_only"] = np.asarray(data["score_only"], dtype=bool)
    receipt = {**rg_receipt, "rows_in": rows, "rows_out": rows}
    return out, receipt


# ── Market block (SPEC §3.3, Card #718) ─────────────────────────────────────────────────────────


def market_block_transform(data: dict, *, ctx: dict | None = None, arm: str = "mkt16") -> tuple[dict, dict]:
    """Attach sealed market conditioner block via `market_conditioner.apply_block` (without modifying it).

    Must run BEFORE `feature_pool:<name>` because `apply_block` enforces `feature_names == list(FEATURES131)`.
    """
    from .market_conditioner import apply_block, build_blocks, conditioner_for_arm
    from .research_data_arms import ROW_KEYS, _checked, prep_manifest

    rows = _checked(data)
    ctx = ctx or {}
    feature_names = _resolve_feature_names(data, ctx)

    conditioner = ctx.get("market_conditioner")
    if conditioner is None:
        blocks = ctx.get("blocks")
        if blocks is None and ctx.get("bucket") is not None and ctx.get("prep_prefix"):
            manifest = prep_manifest(ctx["bucket"], ctx["prep_prefix"])
            blocks = build_blocks(ctx["bucket"], manifest)
        if blocks is None:
            raise ValueError(f"variant_transform_market_block_context_missing:{arm}")
        conditioner, err = conditioner_for_arm(arm, blocks)
        if err is not None or conditioner is None:
            raise ValueError(f"variant_transform_market_block_unavailable:{arm}:{err}")

    if conditioner.get("arm") != arm:
        raise ValueError(f"variant_transform_market_block_arm_mismatch:{conditioner.get('arm')}!={arm}")

    X_out, names_out, mc_receipt = apply_block(data["X"], data["dates"], feature_names, conditioner)
    out = {**{key: data[key] for key in ROW_KEYS}, "X": X_out, "feature_names": list(names_out)}
    if "score_only" in data:
        out["score_only"] = np.asarray(data["score_only"], dtype=bool)
    receipt = {
        "schema_version": SCHEMA,
        "transform": f"market_block:{arm}",
        "arm": arm,
        "rows_in": rows,
        "rows_out": rows,
        "feature_count": len(names_out),
        "feature_names": list(names_out),
        "feature_names_sha256": _sha_list(names_out),
        "market_conditioner": mc_receipt,
    }
    return out, receipt


def market_block_mkt16(data: dict, *, ctx: dict | None = None) -> tuple[dict, dict]:
    return market_block_transform(data, ctx=ctx, arm="mkt16")


def market_block_mkt16o(data: dict, *, ctx: dict | None = None) -> tuple[dict, dict]:
    return market_block_transform(data, ctx=ctx, arm="mkt16o")


# ── Feature pools (SPEC §3.3) ───────────────────────────────────────────────────────────────────


def select_feature_pool(
    X: np.ndarray,
    feature_names: list[str] | tuple[str, ...],
    pool_name: str,
    *,
    include_market: bool | None = None,
) -> tuple[np.ndarray, list[str], dict[str, Any]]:
    """Select columns for `pool_name` (`all131` | `notech38` | `chipfund21`).

    When `market_block:mkt16` ran first, added market block columns are present in `feature_names`:
    with `include_market=None` (default), all market columns (`MKT_BASE_COLUMNS` + added market block
    columns) are preserved after the pool's stock columns. When no added market block columns are
    present: `all131` keeps all 131 columns, while `notech38` and `chipfund21` keep only their
    38 / 21 stock columns (matching `wave1_mac_fast.py:183-213`). Pass `include_market=False` to
    explicitly strip all market columns (e.g. `all131` without market = 129 stock columns).
    """
    contract = load_pool_contract()
    pools = contract["pools"]
    if pool_name not in pools:
        raise ValueError(f"variant_transform_feature_pool_unknown:{pool_name}")
    X_arr = np.asarray(X)
    names = [str(c) for c in feature_names]
    if X_arr.ndim != 2 or X_arr.shape[1] != len(names):
        raise ValueError("variant_transform_feature_pool_shape_mismatch")

    name_to_idx = {name: i for i, name in enumerate(names)}
    if len(name_to_idx) != len(names):
        raise ValueError("variant_transform_duplicate_feature_names")

    mkt_all = default_rg_passthrough()
    mkt_added_set = mkt_all - set(MKT_BASE_COLUMNS)
    present_added_mkt = [c for c in names if c in mkt_added_set]
    present_all_mkt = [c for c in names if c in mkt_all]

    if include_market is None:
        effective_include_market = bool(present_added_mkt) or (pool_name == "all131")
    else:
        effective_include_market = bool(include_market)

    pool_spec = pools[pool_name]
    stock_cols = list(pool_spec.get("stock_columns") if pool_name == "all131" else pool_spec["columns"])
    missing = [c for c in stock_cols if c not in name_to_idx]
    if missing:
        raise ValueError(f"variant_transform_pool_columns_missing:{pool_name}:{','.join(missing[:5])}")

    if pool_name == "all131" and effective_include_market:
        # Preserve exact FEATURES131 (+ attached market block) order.
        missing_full = [c for c in pool_spec["columns"] if c not in name_to_idx]
        if missing_full:
            raise ValueError(f"variant_transform_pool_columns_missing:{pool_name}:{','.join(missing_full[:5])}")
        selected_names = list(pool_spec["columns"]) + present_added_mkt
    elif effective_include_market:
        selected_names = stock_cols + [c for c in present_all_mkt if c not in set(stock_cols)]
    else:
        selected_names = stock_cols

    idx = [name_to_idx[c] for c in selected_names]
    X_out = X_arr[:, idx]
    receipt = {
        "schema_version": SCHEMA,
        "transform": f"feature_pool:{pool_name}",
        "pool": pool_name,
        "contract_schema_version": CONTRACT_SCHEMA,
        "contract_sha256": contract["contract_sha256"],
        "include_market": effective_include_market,
        "market_columns_kept": [c for c in selected_names if c in mkt_all],
        "feature_count_in": len(names),
        "feature_count": len(selected_names),
        "feature_names": selected_names,
        "feature_names_sha256": _sha_list(selected_names),
    }
    return X_out, selected_names, receipt


def _make_feature_pool_transform(pool_name: str):
    def _transform(data: dict, *, ctx: dict | None = None) -> tuple[dict, dict]:
        from .research_data_arms import ROW_KEYS, _checked
        rows = _checked(data)
        ctx = ctx or {}
        feature_names = _resolve_feature_names(data, ctx)
        X_out, selected_names, pool_receipt = select_feature_pool(
            data["X"],
            feature_names,
            pool_name,
            include_market=ctx.get("include_market"),
        )
        out = {**{key: data[key] for key in ROW_KEYS}, "X": X_out, "feature_names": selected_names}
        if "score_only" in data:
            out["score_only"] = np.asarray(data["score_only"], dtype=bool)
        return out, {**pool_receipt, "rows_in": rows, "rows_out": rows}

    _transform.__name__ = f"feature_pool_{pool_name}"
    return _transform


feature_pool_all131 = _make_feature_pool_transform("all131")
feature_pool_notech38 = _make_feature_pool_transform("notech38")
feature_pool_chipfund21 = _make_feature_pool_transform("chipfund21")


# ── Label horizon (SPEC §3.6) ───────────────────────────────────────────────────────────────────


def horizon_targets(
    records: list[dict[str, Any]],
    *,
    horizon: int = 20,
    cost: float | None = None,
) -> dict[str, dict[str, tuple[float, str]]]:
    """{symbol: {signal_date: (net_return, label_known_date)}} for an H-session holding window.

    Matches `canonical_adjusted_prep.build_adjusted_target_lookup` exactly, generalized from 5 to `horizon`:
    entry at `open(calendar[t+1])`, exit at `close(calendar[t+horizon])`, net of roundtrip `cost`
    (default `CANONICAL_ROUNDTRIP_COST_BPS / 10000.0` = 18bp), with `label_known_date = calendar[t+horizon]`.
    """
    from .sequence_training import CANONICAL_ROUNDTRIP_COST_BPS, canonical_session_calendar

    if int(horizon) < 1:
        raise ValueError(f"variant_transform_horizon_invalid:{horizon}")
    h = int(horizon)
    rt_cost = (CANONICAL_ROUNDTRIP_COST_BPS / 10000.0) if cost is None else float(cost)
    calendar = canonical_session_calendar(records)
    calendar_index = {day: idx for idx, day in enumerate(calendar)}
    output: dict[str, dict[str, tuple[float, str]]] = {}

    for record in records:
        symbol = str(record.get("symbol") or "").strip()
        dates = [str(value)[:10] for value in (record.get("dates") or [])]
        opens = np.asarray(record.get("open") or [], dtype=float)
        closes = np.asarray(record.get("close") or [], dtype=float)
        if not symbol or len(dates) != len(opens) or len(dates) != len(closes):
            continue
        row_index = {day: idx for idx, day in enumerate(dates)}
        targets: dict[str, tuple[float, str]] = {}
        for signal_date in dates:
            signal_idx = calendar_index.get(signal_date)
            if signal_idx is None or signal_idx + h >= len(calendar):
                continue
            entry_date = calendar[signal_idx + 1]
            outcome_date = calendar[signal_idx + h]
            if entry_date not in row_index or outcome_date not in row_index:
                continue
            entry_open = float(opens[row_index[entry_date]])
            outcome_close = float(closes[row_index[outcome_date]])
            if not np.isfinite(entry_open) or entry_open <= 0 or not np.isfinite(outcome_close):
                continue
            targets[signal_date] = (outcome_close / entry_open - 1.0 - rt_cost, outcome_date)
        if targets:
            output[symbol] = targets
    return output


def label_horizon_transform(data: dict, *, ctx: dict | None = None, horizon: int = 20) -> tuple[dict, dict]:
    """Rebuild `target_returns` and `label_known_dates` for an H-session adjusted target (SPEC §3.6; Card #981).

    Reads checksum-verified sequence records via `research_data_arms.load_sequence_records` (or
    `ctx["sequence_records"]` in tests).
    - Rows with a valid t+1..t+H bar pair keep the H-session target and `score_only = False`.
    - Rows lacking an H-session target (e.g. the final ~15 days of a 5-day-mature monthly cohort)
      that have a valid original 5-day target (`finite target_returns` and valid ISO
      `label_known_date > signal_date`) are retained with their original 5-day `target_returns` and
      `label_known_dates` and explicitly flagged `score_only = True` so trainers score them in test
      folds while strictly excluding them from outer train, inner validation, and full-fit.
    - Rows lacking even a valid original 5-day target remain dropped.
    """
    from .research_data_arms import _checked, load_sequence_records, prep_manifest
    from .sequence_training import CANONICAL_ROUNDTRIP_COST_BPS

    rows = _checked(data)
    ctx = ctx or {}
    records = ctx.get("sequence_records")
    sequence_prefix = None
    if records is None:
        if ctx.get("bucket") is None or not ctx.get("prep_prefix"):
            raise ValueError(f"variant_transform_horizon_context_missing:{horizon}")
        bucket = ctx["bucket"]
        manifest = prep_manifest(bucket, ctx["prep_prefix"])
        if float(manifest.get("roundtrip_cost_bps") or 0.0) != float(CANONICAL_ROUNDTRIP_COST_BPS):
            raise ValueError("variant_transform_horizon_cost_mismatch")
        sequence_prefix = str(manifest.get("sequence_gcs_prefix") or "").rstrip("/")
        records = load_sequence_records(bucket, manifest)

    cost_bps = float(ctx.get("cost_bps", CANONICAL_ROUNDTRIP_COST_BPS))
    lookup = horizon_targets(records, horizon=horizon, cost=cost_bps / 10000.0)

    symbols = np.asarray(data["symbols"]).astype(str)
    dates = np.asarray([str(d)[:10] for d in data["dates"]])
    orig_returns = np.asarray(data["target_returns"], dtype=float)
    orig_lkds = np.asarray(data["label_known_dates"], dtype=object)

    keep = np.zeros(rows, dtype=bool)
    score_only = np.zeros(rows, dtype=bool)
    new_returns = np.full(rows, np.nan, dtype=float)
    new_lkd = np.full(rows, "", dtype=object)
    originally_dropped = 0

    for i, (sym, day) in enumerate(zip(symbols, dates)):
        hit = lookup.get(sym, {}).get(day)
        if hit is not None and np.isfinite(hit[0]):
            keep[i] = True
            score_only[i] = False
            new_returns[i] = hit[0]
            new_lkd[i] = hit[1]
            continue
        originally_dropped += 1
        orig_ret = float(orig_returns[i])
        orig_lkd = str(orig_lkds[i] or "").strip()[:10]
        if np.isfinite(orig_ret) and _is_valid_iso_date(orig_lkd) and orig_lkd > day:
            keep[i] = True
            score_only[i] = True
            new_returns[i] = orig_ret
            new_lkd[i] = orig_lkd

    out = _take_aligned(data, keep)
    out["target_returns"] = new_returns[keep]
    out["label_known_dates"] = new_lkd[keep]
    out["score_only"] = score_only[keep]
    rows_out = int(keep.sum())
    so_mask = out["score_only"]
    trainable_mask = ~so_mask
    trainable_rows = int(trainable_mask.sum())
    score_only_rows = int(so_mask.sum())
    rows_still_dropped = int(rows - rows_out)
    score_only_date_values = (
        sorted({str(d)[:10] for d in out["dates"][so_mask]})
        if score_only_rows > 0
        else []
    )
    if trainable_rows > 0:
        # Verify global cross-sectional market|date rank materializes cleanly on trainable rows (exact prior scope).
        recompute_global_cross_sectional_rank(
            out["target_returns"][trainable_mask],
            out["dates"][trainable_mask],
            out["markets"][trainable_mask],
        )
    if score_only_rows > 0:
        recompute_global_cross_sectional_rank(
            out["target_returns"][so_mask],
            out["dates"][so_mask],
            out["markets"][so_mask],
        )

    trainable_lkds = out["label_known_dates"][trainable_mask].tolist() if trainable_rows > 0 else []
    lkd_max = (
        str(max(trainable_lkds))
        if trainable_lkds
        else (str(max(out["label_known_dates"].tolist())) if rows_out else None)
    )
    receipt = {
        "schema_version": SCHEMA,
        "transform": f"label_horizon:{horizon}",
        "horizon": int(horizon),
        "cost_bps": cost_bps,
        "rows_in": rows,
        "rows_out": rows_out,
        "trainable_rows": trainable_rows,
        "rows_dropped_no_horizon_label": int(originally_dropped),
        "rows_converted_to_score_only": int(score_only_rows),
        "rows_still_dropped_no_base_label": int(rows_still_dropped),
        "score_only_rows": int(score_only_rows),
        "score_only_dates": int(len(score_only_date_values)),
        "score_only_date_range": (
            [score_only_date_values[0], score_only_date_values[-1]]
            if score_only_date_values
            else None
        ),
        "label_known_date_max": lkd_max,
        "sequence_gcs_prefix": sequence_prefix,
    }
    return out, receipt


def label_horizon_20(data: dict, *, ctx: dict | None = None) -> tuple[dict, dict]:
    return label_horizon_transform(data, ctx=ctx, horizon=20)


# ── Label Resid3 (SPEC §3.6) ────────────────────────────────────────────────────────────────────


def resid3_targets(
    target_returns: np.ndarray,
    X: np.ndarray,
    dates: Any,
    markets: Any,
    feature_names: list[str] | tuple[str, ...],
) -> tuple[np.ndarray, np.ndarray, dict[str, Any]]:
    """SPEC §3.6 Resid3 target: daily OLS residual of 5d market|date rank target on
    FEATURES131 columns (`return_5d`, `l1_return20d`, `BETA_60`), then re-ranked per `market|date`.

    Returns `(ranked_residuals_kept, keep_mask, receipt)`.
    """
    names = [str(c) for c in feature_names]
    missing = [f for f in RESID3_FACTORS if f not in names]
    if missing:
        raise ValueError(f"variant_transform_resid3_factors_missing:{','.join(missing)}")
    factor_idx = [names.index(f) for f in RESID3_FACTORS]

    X_arr = np.asarray(X, dtype=np.float64)
    date_strs = np.asarray([str(d)[:10] for d in np.asarray(dates).reshape(-1)])
    mkt_strs = np.asarray([str(m) for m in np.asarray(markets).reshape(-1)])
    n = len(date_strs)
    if X_arr.ndim != 2 or X_arr.shape[0] != n or X_arr.shape[1] != len(names):
        raise ValueError("variant_transform_resid3_shape_mismatch")

    y_rank_5d = recompute_global_cross_sectional_rank(target_returns, date_strs, mkt_strs)
    resid = np.full(n, np.nan, dtype=np.float64)

    order = np.argsort(date_strs, kind="mergesort")
    sorted_dates = date_strs[order]
    splits = np.flatnonzero(sorted_dates[1:] != sorted_dates[:-1]) + 1
    starts = np.concatenate([[0], splits])
    ends = np.concatenate([splits, [n]])

    days_fit = 0
    days_skipped = 0
    for s, e in zip(starts, ends):
        idx = order[s:e]
        yy = y_rank_5d[idx]
        ok = np.isfinite(yy)
        if int(ok.sum()) < RESID3_MIN_DAY_ROWS:
            days_skipped += 1
            continue
        cols = [np.ones(int(ok.sum()), dtype=np.float64)]
        for col_pos in factor_idx:
            ff = X_arr[idx[ok], col_pos].copy()
            fin = np.isfinite(ff)
            if not fin.any():
                continue
            ff[~fin] = float(np.median(ff[fin]))
            sd = float(np.std(ff))
            if sd > 1e-12:
                cols.append((ff - float(np.mean(ff))) / sd)
        design = np.column_stack(cols)
        coef, *_ = np.linalg.lstsq(design, yy[ok], rcond=None)
        resid[idx[ok]] = yy[ok] - design @ coef
        days_fit += 1

    keep = np.isfinite(resid)
    if keep.any():
        y_out = recompute_global_cross_sectional_rank(resid[keep], date_strs[keep], mkt_strs[keep])
    else:
        y_out = np.zeros(0, dtype=float)

    receipt = {
        "schema_version": SCHEMA,
        "transform": "label_resid3",
        "factors": list(RESID3_FACTORS),
        "days_fit": int(days_fit),
        "days_skipped_small_cross_section": int(days_skipped),
        "rows_in": int(n),
        "rows_out": int(keep.sum()),
        "rows_dropped": int((~keep).sum()),
    }
    return y_out, keep, receipt


def label_resid3(data: dict, *, ctx: dict | None = None) -> tuple[dict, dict]:
    """`TRANSFORMS` entry for `label_resid3` (idempotent under subsequent global cross-sectional rank)."""
    from .research_data_arms import _checked
    _checked(data)
    feature_names = _resolve_feature_names(data, ctx)
    y_resid_rank, keep, receipt = resid3_targets(
        data["target_returns"],
        data["X"],
        data["dates"],
        data["markets"],
        feature_names,
    )
    out = _take_aligned(data, keep)
    out["target_returns"] = y_resid_rank
    return out, receipt


# ── Chaining helper & registry ──────────────────────────────────────────────────────────────────


def stock_block_crash_state_v1(data: dict, *, ctx: dict | None = None) -> tuple[dict, dict]:
    """`TRANSFORMS` entry for `stock_block:crash_state_v1` (board#805 `crash_ld5`)."""
    from .crash_state_block import transform
    return transform(data, ctx=ctx)


VARIANT_TRANSFORMS = {
    "daily_rank_gauss": daily_rank_gauss_transform,
    "feature_pool:all131": feature_pool_all131,
    "feature_pool:notech38": feature_pool_notech38,
    "feature_pool:chipfund21": feature_pool_chipfund21,
    "market_block:mkt16": market_block_mkt16,
    "market_block:mkt16o": market_block_mkt16o,
    "label_horizon:20": label_horizon_20,
    "label_resid3": label_resid3,
    "stock_block:crash_state_v1": stock_block_crash_state_v1,
}


def apply_transform_chain(
    data: dict,
    steps: list[str] | tuple[str, ...],
    *,
    ctx: dict | None = None,
) -> tuple[dict, list[dict[str, Any]]]:
    """Apply a sequence of registered transform keys while enforcing SPEC ordering invariants.

    Invariant: `market_block:*` must precede `feature_pool:*` (since `market_conditioner.apply_block`
    requires `FEATURES131`), `label_resid3` must precede `feature_pool:*`, and `exclude_etf` must
    precede `stock_block:*` (since `exclude_etf` returns `ROW_KEYS` only).
    """
    from .research_data_arms import TRANSFORMS

    seen_pool = False
    seen_stock_block = False
    for step in steps:
        if step not in TRANSFORMS:
            raise ValueError(f"variant_transform_unknown:{step}")
        if step.startswith("feature_pool:"):
            seen_pool = True
        elif step.startswith("stock_block:"):
            seen_stock_block = True
        elif seen_pool and step.startswith("market_block:"):
            raise ValueError("variant_transform_order_invalid:market_block_after_feature_pool")
        elif seen_pool and step == "label_resid3":
            raise ValueError("variant_transform_order_invalid:label_resid3_after_feature_pool")
        elif seen_stock_block and step == "exclude_etf":
            raise ValueError("variant_transform_order_invalid:exclude_etf_after_stock_block")

    current = data
    receipts: list[dict[str, Any]] = []
    for step in steps:
        current, receipt = TRANSFORMS[step](current, ctx=ctx or {})
        receipts.append(receipt)
    return current, receipts
