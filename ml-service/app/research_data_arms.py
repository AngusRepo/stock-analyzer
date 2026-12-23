"""Data-side research A/B transforms (C28-11 T1 / T4): views on the sealed prep a fold trainer loaded.

Each transform takes the prep arrays a tree fold trainer concatenated (before its scope mask and its
global rank rebuild, so a changed row set or label re-ranks the label like the formal prep does) and
returns new arrays plus a receipt. Nothing here re-runs the prep, writes to the prep prefix or changes
the formal arrays: a formal run never calls a transform (app.research_arms.data_transform is None).

  exclude_etf          NEW-53  drop ETF rows (TW ETF codes start with "00") from train and test.
  suspension_label     NEW-54  Wei 10/28: a row whose decision day has no bar is excluded and counted;
                               a row whose holding window has a suspension takes the first tradable
                               price after resumption (rows the formal prep drops come back).
  adjusted_technicals  NEW-73  scale-free technical columns rebuilt from adjusted OHLC.

data = {"X", "target_returns", "dates", "symbols", "markets", "label_known_dates"} (row-aligned numpy
arrays). ctx = {"bucket", "prep_prefix", "spec"}; a transform reads the prep manifest itself and verifies
every extra input (sequence records, source prep, price capture) against the sealed checksums.
"""
from __future__ import annotations

import bisect
import hashlib
import io
import json
from collections import Counter
from typing import Any

import numpy as np

SCHEMA = "research-data-transform-v1"
ROW_KEYS = ("X", "target_returns", "dates", "symbols", "markets", "label_known_dates")
ETF_PREFIX = "00"


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _checked(data: dict) -> int:
    rows = {len(data[key]) for key in ROW_KEYS}
    if len(rows) != 1:
        raise ValueError("research_transform_rows_misaligned")
    return rows.pop()


def _take(data: dict, keep: np.ndarray) -> dict:
    return {key: data[key][keep] for key in ROW_KEYS}


def prep_manifest(bucket, prep_prefix: str) -> dict:
    """The canonical prep manifest, self-checksum verified (canonical_adjusted_prep._manifest_checksum)."""
    raw = bucket.blob(f"{prep_prefix.rstrip('/')}/prep/manifest.json").download_as_bytes()
    manifest = json.loads(raw.decode("utf-8").lstrip("﻿"))
    unsigned = {key: value for key, value in manifest.items() if key != "manifest_checksum"}
    if manifest.get("manifest_checksum") != _sha(json.dumps(unsigned, sort_keys=True).encode("utf-8")):
        raise ValueError("research_transform_prep_manifest_checksum_invalid")
    return manifest


# ── NEW-53 ────────────────────────────────────────────────────────────────────────────────────────
def is_etf(symbols) -> np.ndarray:
    """TWSE/TPEx ETF (and ETF-like beneficiary) codes start with "00"; ordinary shares never do."""
    return np.char.startswith(np.asarray(symbols).astype(str), ETF_PREFIX)


def exclude_etf(data: dict, *, ctx: dict | None = None) -> tuple[dict, dict]:
    rows = _checked(data)
    etf = is_etf(data["symbols"])
    dropped = sorted(set(np.asarray(data["symbols"]).astype(str)[etf].tolist()))
    return _take(data, ~etf), {
        "schema_version": SCHEMA, "transform": "exclude_etf", "item": "NEW-53",
        "rule": f"symbol starts with {ETF_PREFIX!r}", "rows_in": rows, "rows_out": int((~etf).sum()),
        "rows_dropped": int(etf.sum()), "symbols_dropped": len(dropped),
        "symbols_dropped_sha256": _sha(json.dumps(dropped).encode())}


# ── NEW-54 ────────────────────────────────────────────────────────────────────────────────────────
NORMAL = "normal"
RESUMED_CASES = ("entry_resumed", "exit_resumed", "entry_and_exit_resumed")


def load_sequence_records(bucket, manifest: dict) -> list[dict]:
    """The records the canonical prep built its labels from, every batch verified against the sealed
    sequence manifest whose checksum the prep manifest binds."""
    from .canonical_adjusted_prep import _sequence_manifest_checksum
    prefix = str(manifest["sequence_gcs_prefix"]).rstrip("/")
    raw = bucket.blob(f"{prefix}/prep/sequence_manifest.json").download_as_bytes()
    sequence = json.loads(raw.decode("utf-8").lstrip("﻿"))
    if (sequence.get("manifest_checksum") != _sequence_manifest_checksum(sequence)
            or sequence["manifest_checksum"] != manifest.get("sequence_manifest_checksum")):
        raise ValueError("research_transform_sequence_manifest_mismatch")
    records = []
    checksums = sequence.get("output_checksums") or {}
    for index in range(int(sequence["batch_count"])):
        path = f"{prefix}/prep/batch_{index}.npz"
        blob = bucket.blob(path).download_as_bytes()
        if _sha(blob) != checksums.get(path):
            raise ValueError(f"research_transform_sequence_checksum_mismatch:{path}")
        with np.load(io.BytesIO(blob), allow_pickle=True) as npz:
            records.extend(row for row in npz["sequence_records"].tolist() if isinstance(row, dict))
    return records


def suspension_targets(records: list[dict], *, cost: float) -> tuple[dict, Counter, dict]:
    """{symbol: {signal_date: (net_return, label_known_date, case)}} under the NEW-54 rule.

    The calendar and the bar-presence test are canonical_adjusted_prep.build_adjusted_target_lookup's
    (canonical_session_calendar; a bar is a dated open/close row of the symbol's record). case "normal"
    is exactly that lookup's value: open at calendar[t+1], close at calendar[t+5]. Otherwise:
    - entry: the first bar on or after calendar[t+1] (its open);
    - exit: the close at calendar[t+5] when that bar exists and is not before the entry; else, when the
      exit session is suspended, the open of the first bar after it (the first tradable price after
      resumption); when the whole window is suspended (entry after calendar[t+5]) the entry bar's close.
    A row with no bar after the suspension is "unresumed" and has no label (counted).
    Also returns each symbol's bar days (the decision-day test)."""
    from .sequence_training import canonical_session_calendar
    calendar = canonical_session_calendar(records)
    position = {day: index for index, day in enumerate(calendar)}
    counts: Counter = Counter()
    out: dict[str, dict] = {}
    bars: dict[str, set] = {}
    for record in records:
        symbol = str(record.get("symbol") or "").strip()
        dates = [str(value)[:10] for value in (record.get("dates") or [])]
        opens = np.asarray(record.get("open") or [], dtype=float)
        closes = np.asarray(record.get("close") or [], dtype=float)
        if not symbol or len(dates) != len(opens) or len(dates) != len(closes):
            continue
        row = {day: index for index, day in enumerate(dates)}
        bars[symbol] = set(dates)
        targets: dict[str, tuple] = {}
        for signal in dates:
            index = position.get(signal)
            if index is None or index + 5 >= len(calendar):
                continue
            nominal_entry, nominal_exit = calendar[index + 1], calendar[index + 5]
            at = bisect.bisect_left(dates, nominal_entry)
            if at >= len(dates):
                counts["unresumed"] += 1
                continue
            entry = dates[at]
            if nominal_exit in row and nominal_exit >= entry:
                exit_day, price = nominal_exit, closes[row[nominal_exit]]
            elif entry > nominal_exit:
                exit_day, price = entry, closes[at]
            else:
                after = bisect.bisect_right(dates, nominal_exit)
                if after >= len(dates):
                    counts["unresumed"] += 1
                    continue
                exit_day, price = dates[after], opens[after]
            entry_open = float(opens[at])
            if not np.isfinite(entry_open) or entry_open <= 0 or not np.isfinite(price):
                counts["price_invalid"] += 1
                continue
            entry_moved, exit_moved = entry != nominal_entry, exit_day != nominal_exit
            case = (NORMAL if not entry_moved and not exit_moved else "entry_and_exit_resumed"
                    if entry_moved and exit_moved else "entry_resumed" if entry_moved else "exit_resumed")
            counts[case] += 1
            targets[signal] = (float(price) / entry_open - 1.0 - cost, exit_day, case,
                               position.get(exit_day, len(calendar)) - (index + 5))
        if targets:
            out[symbol] = targets
    return out, counts, bars


def suspension_label(data: dict, *, ctx: dict) -> tuple[dict, dict]:
    """Formal rows keep their labels (verified equal); rows the formal prep dropped for a suspended
    entry or exit come back from the sealed source prep with the resumption label."""
    from .canonical_adjusted_prep import _row_markets
    from .sequence_training import CANONICAL_ROUNDTRIP_COST_BPS
    rows = _checked(data)
    bucket, manifest = ctx["bucket"], prep_manifest(ctx["bucket"], ctx["prep_prefix"])
    if float(manifest.get("roundtrip_cost_bps") or 0.0) != float(CANONICAL_ROUNDTRIP_COST_BPS):
        raise ValueError("research_transform_cost_mismatch")
    lookup, counts, bars = suspension_targets(load_sequence_records(bucket, manifest),
                                        cost=CANONICAL_ROUNDTRIP_COST_BPS / 10000.0)
    # Parity: every formal row is a "normal" case with the same label (a formula drift fails the arm).
    mismatch = 0
    for symbol, day, value in zip(np.asarray(data["symbols"]).astype(str), data["dates"], data["target_returns"]):
        hit = lookup.get(symbol, {}).get(str(day)[:10])
        if hit is None or hit[2] != NORMAL or not np.isclose(hit[0], float(value), rtol=0, atol=1e-12):
            mismatch += 1
    if mismatch:
        raise ValueError(f"research_transform_suspension_parity_failed:{mismatch}/{rows}")
    # The rows the formal prep left out: stream the sealed source prep one batch at a time.
    source_prefix = str(manifest["source_gcs_prefix"]).rstrip("/")
    checksums = manifest.get("source_checksums") or {}
    names_path = f"{source_prefix}/prep/feature_names.json"
    names_raw = bucket.blob(names_path).download_as_bytes()
    target_names = bucket.blob(f"{ctx['prep_prefix'].rstrip('/')}/prep/feature_names.json").download_as_bytes()
    if _sha(names_raw) != checksums.get(names_path) or json.loads(names_raw) != json.loads(target_names):
        raise ValueError("research_transform_source_feature_names_mismatch")
    added: dict[str, list] = {key: [] for key in ROW_KEYS}
    recovered: Counter = Counter()
    delays: list[int] = []
    no_bar = 0
    batch = 0
    while f"{source_prefix}/prep/batch_{batch}.npz" in checksums:
        path = f"{source_prefix}/prep/batch_{batch}.npz"
        raw = bucket.blob(path).download_as_bytes()
        if _sha(raw) != checksums[path]:
            raise ValueError(f"research_transform_source_checksum_mismatch:{path}")
        with np.load(io.BytesIO(raw), allow_pickle=True) as npz:
            symbols, dates = npz["symbols"].astype(str), np.asarray([str(d)[:10] for d in npz["dates"]])
            markets = _row_markets(npz["markets"])
            picks, labels = [], []
            for position, (symbol, day) in enumerate(zip(symbols, dates)):
                hit = lookup.get(symbol, {}).get(day)
                if hit is None:
                    continue
                if hit[2] == NORMAL or not markets[position]:
                    continue
                picks.append(position)
                labels.append(hit)
            # A feature row on a day its symbol has no bar is a decision-day suspension: excluded, counted.
            no_bar += sum(1 for symbol, day in zip(symbols, dates) if day not in bars.get(symbol, ()))
            if picks:
                index = np.asarray(picks, dtype=np.int64)
                added["X"].append(np.asarray(npz["X"])[index])
                added["symbols"].append(symbols[index].astype(object))
                added["dates"].append(dates[index].astype(object))
                added["markets"].append(markets[index].astype(object))
                added["target_returns"].append(np.asarray([hit[0] for hit in labels], dtype=float))
                added["label_known_dates"].append(np.asarray([hit[1] for hit in labels], dtype=object))
                recovered.update(hit[2] for hit in labels)
                delays.extend(int(hit[3]) for hit in labels)
        batch += 1
    if not batch:
        raise ValueError("research_transform_source_batches_missing")
    out = dict(data)
    if added["X"]:
        out = {key: np.concatenate([data[key], *added[key]]) for key in ROW_KEYS}
    delay = np.asarray(delays or [0])
    return out, {
        "schema_version": SCHEMA, "transform": "suspension_label", "item": "NEW-54",
        "rule": "decision-day suspension excluded and counted; holding-window suspension takes the first "
                "tradable price after resumption (exit session suspended: next bar's open; whole window "
                "suspended: entry bar's close)",
        "rows_in": rows, "rows_out": rows + int(sum(recovered.values())), "formal_label_parity_rows": rows,
        "rows_recovered": dict(sorted(recovered.items())), "decision_day_no_bar_rows": int(no_bar),
        "lookup_cases": dict(sorted(counts.items())),
        "exit_delay_sessions": {"max": int(delay.max()), "median": float(np.median(delay)),
                                "over_20": int((delay > 20).sum())},
        "source_gcs_prefix": source_prefix, "source_batches": batch}



# ── NEW-73 ────────────────────────────────────────────────────────────────────────────────────────
PRICE_FIELDS = ("open", "high", "low", "close", "volume", "value", "adj_close", "adj_open")
# FEATURES131 columns build_feature_matrix reproduces from the price rows alone (parity with the 11/5
# prep) that are scale-free (unchanged when every price is doubled), so adjusting the OHLC only moves
# them where a corporate action falls inside their window. Excluded: columns built from the Worker
# indicator capture or chips (no parity from prices alone: l1_macdHist, mom_macd_trend_10, tech_adx_14,
# tech_sar, l1_diTrend, ...), price-level columns (tech_atr_14, tech_emv_14, vol_money_flow_5d,
# liq_amihud_21d: their unit is the raw price), and raw-tick semantics (limit-up / locked-open streaks).
# Return / volatility columns (return_5d, mom_12m_1m, vola_*) already read adj_close in the prep, so they
# do not move and are not listed. Selection (11/5 prep, 60 symbols, 72,923 rows): parity >= 0.99,
# unchanged under a 2x price scale, and moved by the adjustment on some row.
ADJ_TECH_COLUMNS: tuple[str, ...] = (
    "l1_bbBandwidthPct", "l1_bestFvgStrength", "l1_bestOrderBlockStrength", "l1_bosBullish",
    "l1_closeAboveMa60Pct", "l1_smcBullishScore", "l1_smcNetScore", "l1_squeezeMomentum", "l1_squeezeRelease",
    "mom_close_to_52w_high", "mom_hl52", "mom_ma50_200_ratio", "mom_rsi_14", "tech_bbands_pctb_20", "tech_bbi",
    "tech_bias_20", "tech_bullish_streak_5", "tech_dma_10_50", "tech_donchian_pos_20", "tech_ema_12_pos",
    "tech_granville_score", "tech_kd9_k", "tech_kdj_j_9", "tech_keltner_pos_20", "tech_ma_convergence",
    "tech_mfi_14", "tech_mtm_10", "tech_obv", "tech_psy_12", "tech_roc_10", "tech_slow_kd_14", "tech_sma_20_pos",
    "tech_tower_3", "tech_trix_12", "tech_vr_26", "tech_williams_r_14", "tech_wma_10_pos", "vol_cv_volprice_20d",
    "vola_cv_90d", "CNTP_20", "RSQR_20", "CNTD_20", "RESI_5", "BETA_60", "rsi5_dulling", "RESI_20", "RESI_10",
    "RSQR_60", "IMXD_20", "RESI_60", "IMIN_20", "RSQR_10", "CNTP_5", "CORR_10", "ma10_bias", "CNTD_5", "CNTN_20",
    "CNTN_5", "ma60_bias")
PARITY_SAMPLE = 24
PARITY_FLOOR = 0.99


def price_bars(bucket, manifest: dict):
    """Long (symbol, date) bars of the prep's sealed price capture, as the prep loaded them:
    raw close is bar presence; avg_price = value / volume (training_price_capture)."""
    import polars as pl
    capture = manifest.get("price_capture") or {}
    root = str(capture.get("capture_manifest_path") or "").rsplit("/", 1)[0]
    checksums = capture.get("checksums") or {}
    if not root or any(len(str(checksums.get(field) or "")) != 64 for field in PRICE_FIELDS):
        raise ValueError("research_transform_price_capture_binding_missing")
    frames = []
    for field in PRICE_FIELDS:
        raw = bucket.blob(f"{root}/{field}.parquet").download_as_bytes()
        if _sha(raw) != checksums[field]:
            raise ValueError(f"research_transform_price_checksum_mismatch:{field}")
        wide = pl.read_parquet(io.BytesIO(raw)).with_columns(pl.col("date").cast(pl.String).str.slice(0, 10))
        frames.append(wide.unpivot(index="date", variable_name="symbol", value_name=field)
                      .with_columns(pl.col(field).cast(pl.Float64, strict=False).fill_nan(None)))
    bars = frames[3]
    for index, part in enumerate(frames):
        if index != 3:
            bars = bars.join(part, on=["date", "symbol"], how="left")
    end = str(capture.get("date_max") or manifest.get("source_business_date") or "")[:10]
    return (bars.filter(pl.col("close").is_finite() & (pl.col("close") > 0) & (pl.col("date") <= end))
            .with_columns(pl.when(pl.col("volume") > 0).then(pl.col("value") / pl.col("volume"))
                          .otherwise(None).alias("avg_price"))
            .sort("symbol", "date"))


def _positive(value) -> bool:
    return value is not None and np.isfinite(value) and value > 0


def adjusted_rows(rows: list[dict]) -> list[dict]:
    """OHLC (and the value/volume price) on the adjusted scale: open = adj_open, close = adj_close,
    high/low/avg_price times the same-day adj_close/close factor. Volume and value stay raw.
    A bar without a usable adjusted close carries the previous bar's factor (1.0 before the first);
    a missing adj_open is open times the factor (carried_factor_bars counts both)."""
    out = []
    factor = 1.0
    for row in rows:
        if _positive(row.get("adj_close")) and _positive(row.get("close")):
            factor, close = row["adj_close"] / row["close"], row["adj_close"]
        else:
            close = row["close"] * factor
        adj_open = row.get("adj_open")
        if not _positive(adj_open):
            adj_open = None if row.get("open") is None else row["open"] * factor
        out.append({**row, "open": adj_open, "close": close,
                    "high": None if row.get("high") is None else row["high"] * factor,
                    "low": None if row.get("low") is None else row["low"] * factor,
                    "avg_price": None if row.get("avg_price") is None else row["avg_price"] * factor})
    return out


def _technical_frames(job: tuple) -> dict:
    """Worker: {symbol: (dates, adjusted matrix, raw matrix or None)} for one chunk of symbols."""
    import polars as pl
    from .features import build_feature_matrix
    columns, version, chunk, raw_symbols = job
    out = {}
    for symbol, frame in chunk:
        rows = frame.to_dicts()
        carried = sum(1 for r in rows if not (_positive(r.get("adj_close")) and _positive(r.get("adj_open"))))
        built = {}
        for kind, payload in (("adj", adjusted_rows(rows)), ("raw", rows)):
            if kind == "raw" and symbol not in raw_symbols:
                continue
            df = build_feature_matrix(payload, [], [], [], {}, None, None, historical_training=True,
                                      pit_contract_version=version)
            built[kind] = df.select([pl.col(c).cast(pl.Float64) for c in columns]).to_numpy()
            dates = df["date"].cast(pl.String).to_list()
        out[symbol] = (dates, built["adj"], built.get("raw"), carried)
    return out


def _workers() -> int:
    import os
    cpus = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else (os.cpu_count() or 1)
    return max(1, min(8, cpus))


def adjusted_technicals(data: dict, *, ctx: dict, columns: tuple[str, ...] | None = None,
                        workers: int | None = None) -> tuple[dict, dict]:
    """ADJ_TECH_COLUMNS rebuilt per symbol (data["X"] is updated in place) from adjusted OHLC with the prep's own feature code and PIT
    contract; every other column and every label is the prep's. A cell whose adjusted value is not
    finite keeps the prep value (counted). A sample of symbols is also rebuilt from raw prices: a column
    below PARITY_FLOOR against the prep fails the arm (the replacement would not be like for like)."""
    import multiprocessing
    from concurrent.futures import ProcessPoolExecutor
    from concurrent.futures.process import BrokenProcessPool
    rows = _checked(data)
    columns = tuple(columns or ADJ_TECH_COLUMNS)
    bucket, prefix = ctx["bucket"], ctx["prep_prefix"].rstrip("/")
    manifest = prep_manifest(bucket, prefix)
    names = json.loads(bucket.blob(f"{prefix}/prep/feature_names.json").download_as_bytes())
    if not columns or any(name not in names for name in columns):
        raise ValueError("research_transform_adj_columns_invalid")
    position = [names.index(name) for name in columns]
    symbols = np.asarray(data["symbols"]).astype(str)
    dates = np.asarray([str(d)[:10] for d in data["dates"]])
    wanted = sorted(set(symbols.tolist()))
    sample = set(sorted(wanted, key=lambda s: _sha(s.encode()))[:PARITY_SAMPLE])
    bars = price_bars(bucket, manifest)
    groups = {key[0]: frame.drop("symbol") for key, frame in bars.partition_by("symbol", as_dict=True).items()
              if key[0] in set(wanted)}
    del bars
    count = workers or _workers()
    chunks = [[(s, groups[s]) for s in wanted[i::count] if s in groups] for i in range(count)]
    jobs = [(columns, manifest.get("pit_contract_version"), chunk, sample) for chunk in chunks if chunk]
    results: dict[str, tuple] = {}
    pool_fallback = None
    if count > 1:
        # spawn, not fork: the parent holds polars / BLAS thread pools. A pool that cannot start (e.g. an
        # unguarded __main__) or dies falls back to the serial path below: slower, same values.
        try:
            with ProcessPoolExecutor(max_workers=count, mp_context=multiprocessing.get_context("spawn")) as pool:
                for part in pool.map(_technical_frames, jobs):
                    results.update(part)
        except (BrokenProcessPool, OSError, RuntimeError) as exc:
            pool_fallback, results = f"{type(exc).__name__}: {str(exc)[:160]}", {}
    if count == 1 or pool_fallback:
        for job in jobs:
            results.update(_technical_frames(job))
    # In place (the trainer's own concatenated matrix; a copy would add a second 2.4M x 131 float64).
    X = data["X"]
    changed = np.zeros(len(columns), dtype=np.int64)
    kept_nonfinite = np.zeros(len(columns), dtype=np.int64)
    parity_hits = np.zeros(len(columns))
    parity_rows = np.zeros(len(columns))
    no_bars = carried_bars = 0
    order = np.argsort(symbols, kind="stable")
    bounds = np.searchsorted(symbols[order], wanted + ["\uffff"])
    for index, symbol in enumerate(wanted):
        rows_of = order[bounds[index]:bounds[index + 1]]
        if symbol not in results:
            no_bars += len(rows_of)
            continue
        built_dates, adj, raw, *extra = results[symbol]
        carried_bars += int(extra[0]) if extra else 0
        at = {day: k for k, day in enumerate(built_dates)}
        hits = np.asarray([at.get(day, -1) for day in dates[rows_of]])
        found = hits >= 0
        no_bars += int((~found).sum())
        rows_of, hits = rows_of[found], hits[found]
        if raw is not None:
            values, prep = raw[hits], X[rows_of][:, position]
            comparable = np.isfinite(values)
            parity_rows += comparable.sum(axis=0)
            parity_hits += (comparable & np.isclose(values, prep, rtol=1e-9, atol=1e-12)).sum(axis=0)
        new = adj[hits]
        finite = np.isfinite(new)
        kept_nonfinite += (~finite).sum(axis=0)
        block = X[np.ix_(rows_of, position)]
        merged = np.where(finite, new, block)
        changed += (~np.isclose(merged, block, rtol=1e-9, atol=1e-12, equal_nan=True)).sum(axis=0)
        X[np.ix_(rows_of, position)] = merged
    parity = {name: (round(float(parity_hits[k] / parity_rows[k]), 6) if parity_rows[k] else None)
              for k, name in enumerate(columns)}
    failed = [name for name, value in parity.items() if value is None or value < PARITY_FLOOR]
    if failed:
        raise ValueError("research_transform_adj_parity_failed:" + ",".join(failed))
    return {**{key: data[key] for key in ROW_KEYS}, "X": X}, {
        "schema_version": SCHEMA, "transform": "adjusted_technicals", "item": "NEW-73",
        "rule": "scale-free technical columns rebuilt from adjusted OHLC (adj_open/adj_close; high/low x "
                "adj_close/close); volume, labels and all other columns are the prep's",
        "columns": list(columns), "rows_in": rows, "rows_out": rows, "rows_without_bar": int(no_bars),
        "carried_factor_bars": int(carried_bars),
        "cells_changed": {name: int(changed[k]) for k, name in enumerate(columns)},
        "cells_kept_nonfinite": {name: int(kept_nonfinite[k]) for k, name in enumerate(columns) if kept_nonfinite[k]},
        "raw_parity_sample_symbols": len(sample), "raw_parity": parity,
        "pit_contract_version": manifest.get("pit_contract_version"), "workers": count,
        **({"pool_fallback_serial": pool_fallback} if pool_fallback else {})}


from .variant_transforms import VARIANT_TRANSFORMS as _VARIANT_TRANSFORMS

TRANSFORMS = {"exclude_etf": exclude_etf, "suspension_label": suspension_label,
              "adjusted_technicals": adjusted_technicals, **_VARIANT_TRANSFORMS}


# ── NEW-46: HMM regime split of a paired comparison (report side) ────────────────────────────────
# No NEW-46 arm: advance_ratio has no missing (0-filled) day in the R33 training window, so an arm
# would equal its control. The report instead splits every pair by the HMM regime (D1
# market_regime_state_history_v1, the only regime source); days without a regime row are "unlabeled".
UNLABELED = "unlabeled"


def _daily_ic(scores: np.ndarray, targets: np.ndarray, dates: np.ndarray) -> dict[str, float]:
    from scipy.stats import rankdata
    out = {}
    for day in np.unique(dates):
        at = dates == day
        if at.sum() < 3:
            continue
        # Average ranks (tie-neutral, as the repo's rank IC); a constant side has no IC that day.
        a, b = rankdata(scores[at]), rankdata(targets[at])
        if a.std() > 0 and b.std() > 0:
            out[str(day)] = float(np.corrcoef(a, b)[0, 1])
    return out


def regime_split_metrics(arm: dict, control: dict, regime_by_date: dict[str, str]) -> dict:
    """Mean daily rank IC per HMM regime for the arm and its control: on each side's own rows, and on
    the (symbol, date) rows both scored (the like-for-like pair). arm / control: OOF arrays
    {raw_scores, targets, dates, symbols}."""
    def side(oof):
        dates = np.asarray([str(d)[:10] for d in oof["dates"]])
        return (np.asarray(oof["raw_scores"], dtype=float), np.asarray(oof["targets"], dtype=float), dates,
                np.asarray(oof["symbols"]).astype(str))
    a_s, a_t, a_d, a_sym = side(arm)
    c_s, c_t, c_d, c_sym = side(control)
    c_index = {key: k for k, key in enumerate(zip(c_sym.tolist(), c_d.tolist()))}
    pairs = [(k, c_index[key]) for k, key in enumerate(zip(a_sym.tolist(), a_d.tolist())) if key in c_index]
    ai = np.asarray([p[0] for p in pairs], dtype=np.int64)
    ci = np.asarray([p[1] for p in pairs], dtype=np.int64)
    series = {"arm_own": _daily_ic(a_s, a_t, a_d), "control_own": _daily_ic(c_s, c_t, c_d),
              "arm_paired": _daily_ic(a_s[ai], a_t[ai], a_d[ai]),
              "control_paired": _daily_ic(c_s[ci], c_t[ci], c_d[ci])}
    regimes = sorted({regime_by_date.get(day, UNLABELED) for daily in series.values() for day in daily})
    table = {}
    for regime in regimes:
        row = {}
        for name, daily in series.items():
            values = [v for day, v in daily.items() if regime_by_date.get(day, UNLABELED) == regime]
            row[name] = {"days": len(values), "mean_ic": float(np.mean(values)) if values else None}
        table[regime] = row
    return {"schema_version": SCHEMA, "item": "NEW-46",
            "rows": {"arm": len(a_s), "control": len(c_s), "paired": len(ai)},
            "regime_source": "market_regime_state_history_v1", "by_regime": table}
