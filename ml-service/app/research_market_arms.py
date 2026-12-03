"""Market research arms (C28-11, Wei 12/2): the W4(a) market blocks on GNN, TimeXer and iTransformer.

Same contract, same sealed capture, same PIT rule as the tabular market challengers
(data/feature_registry/market_conditioner_contract_v1.json, app.market_conditioner): every column comes
from a block sealed by market_conditioner.build_blocks on the cohort's prep manifest (US quote date strictly
before the TW date, nothing past the capture), joined by TW date. Nothing here reads another market source.

How each family takes the arm (mkt0 / mkt9 / mkt16 as declared in the contract):
- GNN: node features = FEATURES131 minus the arm's drop plus its block columns (market_conditioner.apply_block,
  after the 131-column check). The date graphs stay the formal graph: edges are built from the formal 131
  standardized columns, so the arm changes the node features only.
- TimeXer: the block columns join its exogenous matrix (apply_block on each prep batch); one more exogenous
  token per added column (mkt0: two fewer).
- iTransformer: one extra variate token per market column the arm has (FEATURES131's advance_ratio and
  us_sentiment_score, read from the same sealed history as the block, plus the block columns), aligned to the
  panel calendar. Its formal input is close only, so mkt0 equals the formal model and is not an arm.

A sequence model cannot take a missing value: a null cell (null_fill null in the contract: warm-up days, the
foreign columns' low-coverage days) takes the last earlier value of the block, else 0.0 before the column's first
value. Only earlier days are read, so the fill adds no look-ahead; the receipt counts every filled cell.
"""
from __future__ import annotations

import hashlib
import json
import math

import numpy as np

from . import market_conditioner as mc
from .formal_feature_contract import FEATURES131

SCHEMA = "research-market-arm-v1"
# The block holding FEATURES131's own market columns for a model that reads no prep (iTransformer).
FORMAL_HISTORY_BLOCK = "history_formal131"
BASES = ("GNN", "TimeXer", "iTransformer")
SEQUENCE_VARIATE_PREFIX = "__mkt__"


def formal_market_columns() -> list[str]:
    """FEATURES131 columns the contract declares market-level (advance_ratio, us_sentiment_score)."""
    declared = {row["feature_id"]: row for row in mc.load_contract()["features"]}
    return [name for name in FEATURES131 if (declared.get(name) or {}).get("role") == "market_conditioner"]


def validate(base_model: str, arm: str) -> None:
    if base_model not in BASES:
        raise ValueError(f"research_market_base_unsupported:{base_model}")
    add, drop = mc.arm_columns(arm)
    if base_model == "iTransformer" and drop:
        # Close-only input: there is no market column to drop, so the arm would be the formal model.
        raise ValueError(f"research_market_arm_is_formal:{base_model}:{arm}")
    if base_model == "iTransformer" and not variate_columns(arm):
        raise ValueError(f"research_market_arm_empty:{base_model}:{arm}")


def variate_columns(arm: str) -> list[str]:
    """iTransformer: every market column the arm's feature set has (mkt9: 9, mkt16: 16)."""
    add, drop = mc.arm_columns(arm)
    return [name for name in formal_market_columns() if name not in drop] + add


def build_formal_history_block(bucket, prep_manifest: dict) -> dict:
    """FEATURES131's market columns per date from the same sealed history as the history block
    (read_market_history, bound to global_capture.history_sha256)."""
    from services.training_global_capture import read_market_history
    global_capture = prep_manifest.get("global_capture") or {}
    expected = global_capture.get("history_sha256")
    if not expected or not prep_manifest.get("price_capture"):
        raise ValueError("market_conditioner_history_binding_missing")
    history, proof = read_market_history(bucket, price_capture=prep_manifest["price_capture"],
                                         us_component=global_capture.get("us_component") or {})
    if proof["history_sha256"] != expected:
        raise ValueError("market_conditioner_history_sha_mismatch")
    declared = {row["feature_id"]: row for row in mc.load_contract()["features"]}
    columns = formal_market_columns()
    values = {}
    for day in sorted(history):
        row = []
        for name in columns:
            value = history[day].get(declared[name].get("history_key") or name)
            if value is None or not math.isfinite(float(value)):
                raise ValueError(f"market_conditioner_history_value_missing:{name}:{day}")
            row.append(float(value))
        values[day] = row
    return mc.seal_block(FORMAL_HISTORY_BLOCK, columns, values, history_sha256=expected,
                         capture_id=proof["capture_id"])


def build_blocks(bucket, prep_manifest: dict, *, with_formal_history: bool) -> dict:
    """market_conditioner.build_blocks, plus (for an iTransformer arm) the formal history block. Each block
    fails on its own (an arm whose block failed is recorded failed, never trained)."""
    blocks = mc.build_blocks(bucket, prep_manifest)
    if with_formal_history:
        try:
            blocks[FORMAL_HISTORY_BLOCK] = build_formal_history_block(bucket, prep_manifest)
        except Exception as exc:  # noqa: BLE001
            blocks[FORMAL_HISTORY_BLOCK] = {"error": f"{type(exc).__name__}:{str(exc)[:300]}"}
    return blocks


def cohort_blocks(bucket, request: dict, base_models) -> dict:
    """The blocks for a research run: from the prep manifest the cohort's folds read (request
    prep_manifest_checksum, set by the walk-forward), as the formal walk-forward builds them for the market
    challengers. A prep rebuilt since then raises (the runner records every market arm failed)."""
    from .research_data_arms import prep_manifest
    prefix = str((request.get("fold_payloads") or [{}])[0].get("prep_gcs_prefix") or "")
    manifest = prep_manifest(bucket, prefix)
    expected = request.get("prep_manifest_checksum")
    if not expected or manifest.get("manifest_checksum") != expected:
        raise ValueError("research_market_prep_manifest_not_the_cohorts")
    return build_blocks(bucket, manifest, with_formal_history="iTransformer" in set(base_models))


def conditioner_for(base_model: str, arm: str, blocks) -> tuple[dict | None, str | None]:
    """What a fold trainer needs for (base, arm), or why the arm cannot run on these blocks."""
    try:
        validate(base_model, arm)
    except Exception as exc:  # noqa: BLE001
        return None, f"research_market_arm_invalid:{exc}"
    conditioner, reason = mc.conditioner_for_arm(arm, blocks)
    if reason:
        return None, reason
    if base_model == "iTransformer" and set(formal_market_columns()) & set(variate_columns(arm)):
        block = (blocks or {}).get(FORMAL_HISTORY_BLOCK) if isinstance(blocks, dict) else None
        block = block if isinstance(block, dict) else {"error": "missing"}
        if block.get("error"):
            return None, f"market_conditioner_block_unavailable:{FORMAL_HISTORY_BLOCK}:{block['error']}"
        conditioner["blocks"][FORMAL_HISTORY_BLOCK] = block
    return {**conditioner, "schema_version": SCHEMA, "base_model": base_model}, None


def _checked_block(block: dict, source: str) -> dict:
    if (block.get("schema_version") != mc.BLOCK_SCHEMA
            or mc._block_sha(block["columns"], block["values"]) != block["block_sha256"]):
        raise ValueError(f"market_conditioner_block_checksum_mismatch:{source}")
    return block


def _source_of(name: str, conditioner: dict) -> str:
    if name in formal_market_columns():
        return FORMAL_HISTORY_BLOCK
    return {row["feature_id"]: row for row in mc.load_contract()["features"]}[name]["block"]


def filled_daily(conditioner: dict, names: list[str]) -> tuple[dict[str, dict[str, float]], dict]:
    """{name: {day: value}} over each column's block days, null cells filled from earlier days only."""
    out, filled = {}, {}
    shas = {}
    for name in names:
        source = _source_of(name, conditioner)
        block = _checked_block(conditioner["blocks"][source], source)
        shas[source] = block["block_sha256"]
        position = block["columns"].index(name)
        last, values, counts = None, {}, {"forward": 0, "zero": 0}
        for day in sorted(block["values"]):
            value = block["values"][day][position]
            if value is None:
                counts["forward" if last is not None else "zero"] += 1
                value = last if last is not None else 0.0
            else:
                last = float(value)
            values[day] = float(value)
        out[name] = values
        if counts["forward"] or counts["zero"]:
            filled[name] = counts
    return out, {"block_sha256": shas, "null_cells_filled": filled,
                 "null_fill": "last earlier block value, else 0.0 before the first value"}


def fill_added_nulls(matrix: np.ndarray, dates, names: list[str], conditioner: dict) -> dict:
    """In place: the NaN cells apply_block left in the arm's added columns (null_fill null) take the
    filled_daily value of their row's date. Returns the fill receipt."""
    add, _ = mc.arm_columns(conditioner["arm"])
    nullable = [name for name in add if np.isnan(matrix[:, names.index(name)]).any()]
    if not nullable:
        return {"null_cells_filled": {}}
    daily, receipt = filled_daily(conditioner, nullable)
    day_keys = np.asarray([str(day)[:10] for day in np.asarray(dates).reshape(-1)])
    for name in nullable:
        column = names.index(name)
        missing = np.flatnonzero(np.isnan(matrix[:, column]))
        matrix[missing, column] = np.asarray([daily[name][day] for day in day_keys[missing]], dtype=matrix.dtype)
    return receipt


def apply_sequence_exogenous(X: np.ndarray, dates, conditioner: dict) -> tuple[np.ndarray, list[str], dict]:
    """TimeXer: the FEATURES131 matrix of one prep batch -> the arm's exogenous matrix, no missing cell."""
    out, names, receipt = mc.apply_block(X, dates, list(FEATURES131), conditioner)
    out = np.array(out, dtype=np.float32, copy=True)
    receipt = {**receipt, "fill": fill_added_nulls(out, dates, names, conditioner)}
    if not np.isfinite(out).all():
        raise ValueError("research_market_exogenous_nonfinite")
    return out, names, receipt


def variate_series(conditioner: dict, dates: list[str], *, train_dates: list[str] | None = None
                   ) -> tuple[dict[str, list[float]], dict]:
    """iTransformer: {variate id: values aligned to `dates`} for every market column of the arm.

    train_dates: each variate is z-scored with the mean / std of its train_dates values only (std 0 -> 1). The
    market tokens are also NeuralForecast targets (multivariate loss on the raw scale, scaler identity), so an
    unscaled column (breadth counts, foreign net amounts) would otherwise outweigh every stock in the loss."""
    names = variate_columns(conditioner["arm"])
    daily, receipt = filled_daily(conditioner, names)
    missing = sorted({day for name in names for day in dates if day not in daily[name]})
    if missing:  # a date the block does not carry is never filled
        raise ValueError(f"market_conditioner_dates_uncovered:{len(missing)}/{len(dates)}:{missing[0]}")
    series = {SEQUENCE_VARIATE_PREFIX + name: [daily[name][day] for day in dates] for name in names}
    scaling = None
    if train_dates is not None:
        if not train_dates or any(day not in daily[name] for name in names for day in train_dates):
            raise ValueError("market_variate_train_dates_uncovered")
        scaling = {}
        for name in names:
            train = np.asarray([daily[name][day] for day in train_dates], dtype=np.float64)
            mean, std = float(train.mean()), float(train.std())
            std = std if math.isfinite(std) and std > 0 else 1.0
            uid = SEQUENCE_VARIATE_PREFIX + name
            series[uid] = [(value - mean) / std for value in series[uid]]
            scaling[name] = {"mean": mean, "std": std}
    return series, {**receipt, "arm": conditioner["arm"], "variates": names,
                    "variate_names_sha256": hashlib.sha256(json.dumps(names, separators=(",", ":")).encode()).hexdigest(),
                    **({"variate_scaling": "train_dates_zscore", "variate_scaling_stats": scaling,
                        "variate_scaling_train_range": [train_dates[0], train_dates[-1], len(train_dates)]}
                       if scaling is not None else {})}


def is_market_variate(unique_id) -> bool:
    return str(unique_id).startswith(SEQUENCE_VARIATE_PREFIX)
