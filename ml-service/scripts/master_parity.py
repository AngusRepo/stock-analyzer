"""MASTER w6 production-code parity check against research OOF (read-only, local files only).

Runs `app.master_family.train_fold` on sealed `r0_packed` w6 (28 RG channels x T=20,
official mkt16 gate or "none", 5d or resid3 target, 3 seeds) and compares daily score
Spearman median against the CR-approved R0 research OOF (`r0_oof/s1/MASTER_*.npz`,
adapted from `colab_wave2_train.py` to official mkt16).

Also verifies pure `weights_only=True` `.pt` serialization & serving window forward parity.

Usage:
  PYTHONPATH=. ml-service/.venv/bin/python scripts/master_parity.py \
    --r0-packed /path/to/r0_packed \
    --ref-oof /path/to/r0_oof/s1/MASTER_MKT16_5D.npz \
    --gate-mode mkt16 --target 5d --device mps
"""
from __future__ import annotations

import argparse
import json
import math
import sys
import time
from pathlib import Path

import numpy as np
from scipy.stats import spearmanr

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app import master_family as fam  # noqa: E402

# Sealed w6 range (December cohort manifest window_id=6)
W6_TRAIN_START = 20210818
W6_TRAIN_END = 20261029
W6_TEST_START = 20261030
W6_TEST_END = 20261127


def _daily_spearman_summary(dates: np.ndarray, a: np.ndarray, b: np.ndarray) -> dict[str, float]:
    order = np.argsort(dates, kind="mergesort")
    sd = dates[order]
    splits = np.flatnonzero(sd[1:] != sd[:-1]) + 1
    starts = np.concatenate([[0], splits])
    ends = np.concatenate([splits, [len(sd)]])
    rhos = []
    for s, e in zip(starts, ends):
        if e - s < 10:
            continue
        r = float(spearmanr(a[order[s:e]], b[order[s:e]]).statistic)
        if math.isfinite(r):
            rhos.append(r)
    return {
        "days": int(len(rhos)),
        "daily_spearman_median": float(np.median(rhos)) if rhos else float("nan"),
        "daily_spearman_mean": float(np.mean(rhos)) if rhos else float("nan"),
        "daily_spearman_min": float(np.min(rhos)) if rhos else float("nan"),
        "pooled_spearman": float(spearmanr(a, b).statistic),
    }


def _load_npz_safe(path: Path) -> dict[str, np.ndarray]:
    """Load `.npz` without unrestricted pickle (uses C13-A `oof_npz_safe` when present, else `allow_pickle=False`)."""
    try:
        from app.oof_npz_safe import load_oof_npz
    except ImportError:
        with np.load(path, allow_pickle=False) as z:
            return {k: z[k] for k in z.files}
    return load_oof_npz(path, legacy=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--r0-packed", required=True, help="Directory holding r0_meta_and_targets.npz and r0_x131_raw.npz")
    ap.add_argument("--ref-oof", required=True, help="Research reference OOF .npz (e.g. MASTER_MKT16_5D.npz)")
    ap.add_argument("--gate-mode", choices=("mkt16", "none"), default="mkt16")
    ap.add_argument("--target", choices=("5d", "resid3"), default="5d")
    ap.add_argument("--device", default="cpu", help="cpu | mps | cuda")
    ap.add_argument("--out", default="", help="Optional JSON report path")
    args = ap.parse_args()

    t0 = time.time()
    packed = Path(args.r0_packed)
    meta = _load_npz_safe(packed / "r0_meta_and_targets.npz")
    x131 = _load_npz_safe(packed / "r0_x131_raw.npz")["X131"]

    dates_vocab = [str(d)[:10] for d in meta["dates_vocab"].tolist()]
    syms_vocab = [str(s) for s in meta["syms_vocab"].tolist()]
    row_day_idx = meta["row_day_idx"].astype(np.int64)
    row_sym_idx = meta["row_sym_idx"].astype(np.int64)
    row_date_int = meta["row_date_int"].astype(np.int32)
    lkd5_int = meta["lkd5_int"].astype(np.int32)
    y_all = (meta["y5"] if args.target == "5d" else meta["y_resid3"]).astype(np.float32)
    features131 = [str(c) for c in meta["features131"].tolist()]
    feat_to_i = {c: i for i, c in enumerate(features131)}

    ch_cols = [feat_to_i[c] for c in fam.MASTER_28_CHANNELS]
    row_dates = np.asarray(dates_vocab)[row_day_idx]
    X_28_rg, rg_receipt = fam.daily_rg_28(x131[:, ch_cols].astype(np.float32), row_dates)
    panel = fam.build_panel(X_28_rg, row_day_idx, row_sym_idx, n_days=len(dates_vocab), n_syms=len(syms_vocab))
    del X_28_rg

    lkd_str = np.asarray([f"{s[:4]}-{s[4:6]}-{s[6:8]}" for s in (f"{int(v):08d}" for v in lkd5_int)])
    tr_mask = (row_date_int >= W6_TRAIN_START) & (row_date_int <= W6_TRAIN_END) & (lkd5_int < W6_TEST_START) & np.isfinite(y_all)
    te_mask = (row_date_int >= W6_TEST_START) & (row_date_int <= W6_TEST_END)
    tr_idx = np.flatnonzero(tr_mask)
    te_idx = np.flatnonzero(te_mask)

    mkt16_by_day = meta["mkt16_by_day"].astype(np.float32) if args.gate_mode == "mkt16" else None
    cfg = {**fam.DEFAULT_CONFIG, "gate_mode": args.gate_mode, "target": args.target}

    bundle, fit_report = fam.train_fold(
        panel,
        row_day_idx,
        row_sym_idx,
        y_all,
        dates_vocab,
        lkd_str,
        tr_idx,
        mkt16_by_day=mkt16_by_day,
        window_id=6,
        config=cfg,
        device=args.device,
    )
    out_idx, fold_preds = fam.predict_panel_days(
        bundle,
        panel,
        row_day_idx,
        row_sym_idx,
        te_idx,
        dates_vocab=dates_vocab,
        mkt16_by_day=mkt16_by_day,
        device=args.device,
    )

    # Verify pure weights_only=True .pt artifact round-trip reproduces fold forward
    raw_pt, checksum = fam.serialize_artifact(bundle, metadata={"window_id": 6, "gate_mode": args.gate_mode, "target": args.target})
    loaded = fam.load_artifact_bytes(raw_pt, expected_checksum=checksum)
    _, serving_preds = fam.predict_panel_days(
        loaded,
        panel,
        row_day_idx,
        row_sym_idx,
        te_idx,
        dates_vocab=dates_vocab,
        mkt16_by_day=mkt16_by_day,
        device=args.device,
    )
    serving_max_abs_diff = float(np.max(np.abs(serving_preds - fold_preds)))

    ref = _load_npz_safe(Path(args.ref_oof))
    ref_dates = np.asarray([str(d)[:10] for d in ref["dates"]])
    ref_syms = np.asarray(ref["symbols"]).astype(str)
    ref_scores = np.asarray(ref["raw_scores"], dtype=np.float64)

    te_dates = np.asarray(dates_vocab)[row_day_idx[out_idx]]
    te_syms = np.asarray(syms_vocab)[row_sym_idx[out_idx]]
    prod_key = np.char.add(np.char.add(te_dates, "|"), te_syms)
    ref_key = np.char.add(np.char.add(ref_dates, "|"), ref_syms)
    common, pi, ri = np.intersect1d(prod_key, ref_key, return_indices=True)
    stats = _daily_spearman_summary(te_dates[pi], fold_preds[pi], ref_scores[ri])

    y_te = y_all[out_idx][pi]
    ok_y = np.isfinite(y_te)
    own_ic = _daily_spearman_summary(te_dates[pi][ok_y], fold_preds[pi][ok_y], y_te[ok_y])["daily_spearman_mean"]
    ref_ic = _daily_spearman_summary(te_dates[pi][ok_y], ref_scores[ri][ok_y], y_te[ok_y])["daily_spearman_mean"]

    report = {
        "gate_mode": args.gate_mode,
        "target": args.target,
        "window_id": 6,
        "device": args.device,
        "matched_rows": int(len(common)),
        "artifact_bytes": int(len(raw_pt)),
        "artifact_checksum": checksum,
        "serving_roundtrip_max_abs_diff": serving_max_abs_diff,
        "parity": stats,
        "own_w6_daily_ic": round(own_ic, 6),
        "ref_w6_daily_ic": round(ref_ic, 6),
        "fit_summary": {
            "n_seeds": fit_report["n_seeds"],
            "best_epochs_trained_per_seed": fit_report["best_epochs_trained_per_seed"],
            "median_best_epochs_trained": fit_report["median_best_epochs_trained"],
        },
        "rg_constant_day_cells": rg_receipt.get("constant_day_cells"),
        "elapsed_s": round(time.time() - t0, 1),
    }
    if args.out:
        Path(args.out).write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
