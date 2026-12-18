"""ModernNCA w6 production-code parity check against research OOF (read-only, local files only).

Supports two research reference modes:
  - r0 (default): compares app.modernnca_family (PeriodicEmbedding(8,0.2) + MLP residual,
    dropout=0.2, 3 seeds, chipfund21 + mkt16 + RG) on sealed r0_packed w6 against the
    CR-approved R0 research OOF (`r0_oof/s1/ModernNCA_CHIPFUNDM.npz` from colab_r0_train.py).
  - wave1: compares app.modernnca_family (`use_plr=False, dropout=0.25, n_seeds=1,
    early_stop_metric="valid_mse"`) on sealed r0_packed w6 against `wave1_modernnca_mps.py`
    (`oof_wave1/ModernNCA_ChipFund_5d.parquet`).

Also verifies pure `weights_only=True` `.pt` serialization & serving forward parity.

Usage:
  PYTHONPATH=. ml-service/.venv/bin/python scripts/modernnca_parity.py \
    --r0-packed /path/to/r0_packed \
    --ref-oof /path/to/r0_oof/s1/ModernNCA_CHIPFUNDM.npz \
    --mode r0 --device mps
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

from app import modernnca_family as fam  # noqa: E402

# Sealed w6 range (December cohort manifest window_id=6)
W6_TRAIN_START = 20210818
W6_TRAIN_END = 20261029
W6_TEST_START = 20261030
W6_TEST_END = 20261127

CHIPFUND_21_COLS = [
    "l1_brokerConcentration", "l1_brokerNetAmount5d", "l1_dealerNet5d", "l1_eps",
    "l1_foreignTrustNet5d", "l1_monthlyRevenueMoM", "l1_monthlyRevenueYoY",
    "l1_revenueGrowthYoY", "l1_roe", "val_bp", "val_dp", "val_ep", "val_sp",
    "margin_balance", "margin_change_5d_ts", "foreign_5d", "dealer_ratio_5d",
    "chip_5d", "institutional_net", "margin_ratio", "short_squeeze_proxy",
]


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


def _git_head_sha() -> str | None:
    import subprocess
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            cwd=str(Path(__file__).resolve().parents[2]),
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
    except Exception:
        return None


def _load_ref_oof(ref_path: Path) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    if ref_path.suffix == ".npz":
        z = _load_npz_safe(ref_path)
        return (
            np.asarray([str(d)[:10] for d in z["dates"]]),
            np.asarray(z["symbols"]).astype(str),
            np.asarray(z["raw_scores"], dtype=np.float64),
        )
    import polars as pl
    df = pl.read_parquet(ref_path)
    date_col = "prediction_date" if "prediction_date" in df.columns else "date"
    return (
        np.asarray([str(d)[:10] for d in df[date_col].to_list()]),
        np.asarray(df["symbol"].to_list(), dtype=str),
        df["raw_score"].to_numpy().astype(np.float64),
    )


def _run_r0_research_reference_w6(
    X_rg: np.ndarray,
    y5: np.ndarray,
    row_dates: np.ndarray,
    lkd_str: np.ndarray,
    tr_local: np.ndarray,
    te_local: np.ndarray,
    *,
    device_str: str,
    hp: dict,
) -> np.ndarray:
    """Exact research ModernNCA loop from colab_r0_train.py:755-951 using R0 matrix hyperparams."""
    import torch
    import torch.nn as nn
    import torch.nn.functional as F

    device = torch.device(device_str)

    class _PeriodicEmbedding(nn.Module):
        def __init__(self, in_features: int, n_freq: int = 8, sigma: float = 0.2):
            super().__init__()
            self.coeff = nn.Parameter(torch.randn(in_features, n_freq) * sigma)

        def forward(self, x: torch.Tensor) -> torch.Tensor:
            proj = 2.0 * math.pi * x.unsqueeze(-1) * self.coeff.unsqueeze(0)
            return torch.cat([torch.sin(proj), torch.cos(proj)], dim=-1).flatten(1)

    class _ModernNCANet(nn.Module):
        def __init__(self, in_features: int, d_embed: int = 128, d_hidden: int = 256, dropout: float = 0.2):
            super().__init__()
            self.plr = _PeriodicEmbedding(in_features, n_freq=8, sigma=0.2)
            self.in_proj = nn.Sequential(
                nn.Linear(in_features * 16, d_hidden), nn.LayerNorm(d_hidden), nn.SiLU(), nn.Dropout(dropout),
            )
            self.block1 = nn.Sequential(
                nn.Linear(d_hidden, d_hidden), nn.LayerNorm(d_hidden), nn.SiLU(), nn.Dropout(dropout),
                nn.Linear(d_hidden, d_hidden), nn.LayerNorm(d_hidden),
            )
            self.head = nn.Linear(d_hidden, d_embed)
            self.log_temp = nn.Parameter(torch.tensor(0.0))

        def encode(self, x: torch.Tensor) -> torch.Tensor:
            h = self.in_proj(self.plr(x))
            h = F.silu(h + self.block1(h))
            return F.normalize(self.head(h), p=2, dim=-1)

        def predict_from_bank(self, eq: torch.Tensor, eb: torch.Tensor, yb: torch.Tensor) -> torch.Tensor:
            dist2 = (2.0 - 2.0 * torch.matmul(eq, eb.T)).clamp(min=0.0)
            temp = torch.exp(self.log_temp).clamp(0.05, 5.0)
            return torch.matmul(F.softmax(-dist2 / temp, dim=-1), yb)

    uniq_d = np.unique(row_dates[tr_local])
    v_start = uniq_d[int(len(uniq_d) * 0.8)]
    in_sub = tr_local[(row_dates[tr_local] < v_start) & (lkd_str[tr_local] < v_start)]
    va_sub = tr_local[row_dates[tr_local] >= v_start]

    x_in_raw = X_rg[in_sub]
    med = np.nanmedian(x_in_raw, axis=0).astype(np.float32)
    sc = (np.nanpercentile(x_in_raw, 75, axis=0) - np.nanpercentile(x_in_raw, 25, axis=0)).astype(np.float32)
    sd = np.nanstd(x_in_raw, axis=0).astype(np.float32)
    sc = np.where(np.isfinite(sc) & (np.abs(sc) > 1e-9), sc, np.where(np.isfinite(sd) & (sd > 1e-9), sd, 1.0)).astype(np.float32)
    med = np.nan_to_num(med, nan=0.0, posinf=0.0, neginf=0.0).astype(np.float32)

    def _ap(a: np.ndarray) -> np.ndarray:
        o = (a - med.reshape(1, -1)) / sc.reshape(1, -1)
        np.nan_to_num(o, copy=False, nan=0.0, posinf=0.0, neginf=0.0)
        np.clip(o, -8.0, 8.0, out=o)
        return o.astype(np.float32, copy=False)

    X_in_s, X_va_s, X_tr_s, X_te_s = _ap(x_in_raw), _ap(X_rg[va_sub]), _ap(X_rg[tr_local]), _ap(X_rg[te_local])
    y_in = y5[in_sub].astype(np.float32)
    y_va = y5[va_sub].astype(np.float32)
    y_tr = y5[tr_local].astype(np.float32)
    va_days = row_dates[va_sub]
    y_mu, y_sd = float(np.mean(y_in)), max(float(np.std(y_in)), 1e-6)
    y_in_n = ((y_in - y_mu) / y_sd).astype(np.float32)
    y_tr_n = ((y_tr - y_mu) / y_sd).astype(np.float32)

    X_in_g = torch.from_numpy(X_in_s).to(device)
    y_in_g = torch.from_numpy(y_in_n).to(device)
    X_va_g = torch.from_numpy(X_va_s).to(device)
    n_in, n_feat = X_in_s.shape
    bs = int(hp["batch_size"])
    bank_sz = int(hp["train_bank_size"])
    eval_bank_sz = int(hp["eval_bank_size"])
    max_epochs = int(hp["max_epochs"])
    patience = int(hp["early_stop_patience"])
    n_seeds = int(hp["n_seeds"])
    steps_per_epoch = min(250, max(50, n_in // bs))

    seed_preds = []
    for k in range(n_seeds):
        seed = 42 + 6 + 1000 * k
        torch.manual_seed(seed)
        if torch.cuda.is_available():
            torch.cuda.manual_seed_all(seed)
        rng = np.random.default_rng(seed)

        model = _ModernNCANet(n_feat, d_embed=128, d_hidden=256, dropout=0.2).to(device)
        opt = torch.optim.AdamW(model.parameters(), lr=float(hp["lr"]), weight_decay=float(hp["weight_decay"]))
        va_bank_idx = torch.from_numpy(rng.choice(n_in, size=min(eval_bank_sz, n_in), replace=False)).long().to(device)
        X_va_bank, y_va_bank = X_in_g[va_bank_idx], y_in_g[va_bank_idx]

        best_ic, best_state, bad = -1e9, None, 0
        for _ep in range(max_epochs):
            model.train()
            for _ in range(steps_per_epoch):
                q_idx = torch.randint(0, n_in, (bs,), device=device)
                b_idx = torch.randint(0, n_in, (bank_sz,), device=device)
                opt.zero_grad(set_to_none=True)
                pred = model.predict_from_bank(model.encode(X_in_g[q_idx]), model.encode(X_in_g[b_idx]), y_in_g[b_idx])
                loss = F.smooth_l1_loss(pred, y_in_g[q_idx])
                loss.backward()
                torch.nn.utils.clip_grad_norm_(model.parameters(), 2.0)
                opt.step()

            model.eval()
            with torch.no_grad():
                e_bank = model.encode(X_va_bank)
                vp = [model.predict_from_bank(model.encode(X_va_g[s : s + 8192]), e_bank, y_va_bank).float().cpu().numpy()
                      for s in range(0, len(X_va_g), 8192)]
            val_ic = _daily_spearman_summary(va_days, np.concatenate(vp), y_va)["daily_spearman_mean"]
            if val_ic > best_ic + 1e-4:
                best_ic, bad = val_ic, 0
                best_state = {kk: vv.detach().cpu().clone() for kk, vv in model.state_dict().items()}
            else:
                bad += 1
                if bad >= patience:
                    break

        if best_state is not None:
            model.load_state_dict(best_state)
        model.eval()
        n_all = len(y_tr_n)
        rcut = int(n_all * 0.5)
        fb_idx = np.concatenate([
            rng.choice(n_all, size=min(eval_bank_sz // 2, n_all), replace=False),
            rng.choice(np.arange(rcut, n_all), size=min(eval_bank_sz // 2, n_all - rcut), replace=False),
        ])
        with torch.no_grad():
            e_bank_t = torch.cat([model.encode(torch.from_numpy(X_tr_s[fb_idx[s : s + 4096]]).to(device))
                                  for s in range(0, len(fb_idx), 4096)], dim=0)
            y_bank_t = torch.from_numpy(y_tr_n[fb_idx]).to(device)
            tp = [model.predict_from_bank(model.encode(torch.from_numpy(X_te_s[s : s + 4096]).to(device)),
                                          e_bank_t, y_bank_t).float().cpu().numpy()
                  for s in range(0, len(X_te_s), 4096)]
        seed_preds.append(np.concatenate(tp).astype(np.float64))
    return np.mean(np.stack(seed_preds, axis=0), axis=0)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--r0-packed", required=True, help="Directory holding r0_meta_and_targets.npz and r0_x131_raw.npz")
    ap.add_argument("--r0-matrix", default="", help="Optional path to r33_decouple_713_r0_matrix.json")
    ap.add_argument("--ref-oof", default="", help="Optional sealed cross-hardware research OOF (.npz or .parquet)")
    ap.add_argument("--same-device-ref", action="store_true", help="Run exact R0 research loop on same device for direct parity")
    ap.add_argument("--mode", choices=("r0", "wave1"), default="r0")
    ap.add_argument("--device", default="cpu", help="cpu | mps | cuda")
    ap.add_argument("--use-bf16", action="store_true", help="Enable CUDA bfloat16 autocast (matching colab_r0_train.py)")
    ap.add_argument("--out", default="", help="Optional JSON report path")
    args = ap.parse_args()

    hp_matrix = {
        "lr": fam.DEFAULT_CONFIG["lr"],
        "weight_decay": fam.DEFAULT_CONFIG["weight_decay"],
        "batch_size": fam.DEFAULT_CONFIG["batch_size"],
        "train_bank_size": fam.DEFAULT_CONFIG["train_bank_size"],
        "eval_bank_size": fam.DEFAULT_CONFIG["eval_bank_size"],
        "max_epochs": fam.DEFAULT_CONFIG["max_epochs"],
        "early_stop_patience": fam.DEFAULT_CONFIG["early_stop"],
        "n_seeds": fam.DEFAULT_CONFIG["n_seeds"],
    }
    if args.r0_matrix:
        hp_matrix = json.loads(Path(args.r0_matrix).read_text(encoding="utf-8"))["hyperparams"]["ModernNCA"]

    t0 = time.time()
    packed = Path(args.r0_packed)
    meta = _load_npz_safe(packed / "r0_meta_and_targets.npz")
    x131 = _load_npz_safe(packed / "r0_x131_raw.npz")["X131"]

    dates_vocab = np.asarray(meta["dates_vocab"]).astype(str)
    syms_vocab = np.asarray(meta["syms_vocab"]).astype(str)
    row_day_idx = meta["row_day_idx"].astype(np.int64)
    row_sym_idx = meta["row_sym_idx"].astype(np.int64)
    row_date_int = meta["row_date_int"].astype(np.int32)
    y5 = meta["y5"].astype(np.float32)
    lkd5_int = meta["lkd5_int"].astype(np.int32)
    features131 = [str(c) for c in meta["features131"].tolist()]
    feat_to_i = {c: i for i, c in enumerate(features131)}

    col_idx = [feat_to_i[c] for c in CHIPFUND_21_COLS]
    X_pool = x131[:, col_idx].astype(np.float32)
    col_names = list(CHIPFUND_21_COLS)

    tr_mask = (row_date_int >= W6_TRAIN_START) & (row_date_int <= W6_TRAIN_END) & (lkd5_int < W6_TEST_START) & np.isfinite(y5)
    te_mask = (row_date_int >= W6_TEST_START) & (row_date_int <= W6_TEST_END)
    use_idx = np.flatnonzero(tr_mask | te_mask)

    row_dates = dates_vocab[row_day_idx[use_idx]]
    row_syms = syms_vocab[row_sym_idx[use_idx]]
    lkd_str = np.asarray([f"{int(v):08d}" for v in lkd5_int[use_idx]])
    lkd_str = np.asarray([f"{s[:4]}-{s[4:6]}-{s[6:8]}" for s in lkd_str])

    X_sub = X_pool[use_idx]
    if args.mode == "r0":
        mkt16_by_day = meta["mkt16_by_day"].astype(np.float32)
        mkt16_names = [str(c) for c in meta["mkt16_all_names"].tolist()]
        X_mkt = mkt16_by_day[row_day_idx[use_idx]]
        X_sub = np.concatenate([X_sub, X_mkt], axis=1)
        col_names = col_names + mkt16_names
        passthrough = set(mkt16_names) | {"us_sentiment_score", "advance_ratio"}
        cfg = {**fam.DEFAULT_CONFIG, "use_bf16": bool(args.use_bf16)}
    else:
        passthrough = {"us_sentiment_score", "advance_ratio"}
        cfg = {
            **fam.DEFAULT_CONFIG,
            "use_plr": False,
            "dropout": 0.25,
            "n_seeds": 1,
            "early_stop_metric": "valid_mse",
            "early_stop_min_delta": 1e-5,
        }

    X_rg, rg_receipt = fam.prepare_features(
        X_sub,
        row_dates,
        col_names,
        use_rg=True,
        passthrough=list(passthrough),
        pool_name="chipfund21",
        market_arm="mkt16" if args.mode == "r0" else "none",
    )
    tr_local = np.flatnonzero(tr_mask[use_idx])
    te_local = np.flatnonzero(te_mask[use_idx])

    bundle, fit_report = fam.train_fold(
        X_rg,
        y5[use_idx],
        row_dates,
        lkd_str,
        tr_local,
        feature_names=col_names,
        transform_config=rg_receipt["transform_config"],
        window_id=6,
        config=cfg,
        device=args.device,
    )
    fold_preds = fam.predict_bundle(bundle, X_rg[te_local], feature_names=col_names, device=args.device)

    # Verify weights_only=True artifact round-trip reproduces fold forward on CPU
    raw_pt, checksum = fam.serialize_artifact(bundle, metadata={"mode": args.mode, "window_id": 6})
    loaded = fam.load_artifact_bytes(raw_pt, expected_checksum=checksum)
    serving_preds = fam.predict_bundle(loaded, X_rg[te_local], feature_names=col_names, device=args.device)
    serving_max_abs_diff = float(np.max(np.abs(serving_preds - fold_preds)))

    te_dates = row_dates[te_local]
    te_syms = row_syms[te_local]

    same_device_parity = None
    if args.same_device_ref and args.mode == "r0":
        ref_same = _run_r0_research_reference_w6(
            X_rg, y5[use_idx], row_dates, lkd_str, tr_local, te_local, device_str=args.device, hp=hp_matrix
        )
        same_device_parity = {
            **_daily_spearman_summary(te_dates, fold_preds, ref_same),
            "max_abs_diff": float(np.max(np.abs(fold_preds - ref_same))),
        }

    cross_hw_parity = None
    matched_rows = int(len(te_local))
    ref_ic = None
    if args.ref_oof:
        ref_dates, ref_syms, ref_scores = _load_ref_oof(Path(args.ref_oof))
        prod_key = np.char.add(np.char.add(te_dates, "|"), te_syms)
        ref_key = np.char.add(np.char.add(ref_dates, "|"), ref_syms)
        common, pi, ri = np.intersect1d(prod_key, ref_key, return_indices=True)
        matched_rows = int(len(common))
        cross_hw_parity = _daily_spearman_summary(te_dates[pi], fold_preds[pi], ref_scores[ri])
        y_te_ref = y5[use_idx[te_local]][pi]
        ok_ref = np.isfinite(y_te_ref)
        ref_ic = round(_daily_spearman_summary(te_dates[pi][ok_ref], ref_scores[ri][ok_ref], y_te_ref[ok_ref])["daily_spearman_mean"], 6)

    y_te = y5[use_idx[te_local]]
    ok_y = np.isfinite(y_te)
    own_ic = _daily_spearman_summary(te_dates[ok_y], fold_preds[ok_y], y_te[ok_y])["daily_spearman_mean"]

    import torch
    gpu_name = torch.cuda.get_device_name(0) if args.device.startswith("cuda") and torch.cuda.is_available() else args.device
    gpu_cap = list(torch.cuda.get_device_capability(0)) if args.device.startswith("cuda") and torch.cuda.is_available() else None
    report = {
        "git_head": _git_head_sha(),
        "mode": args.mode,
        "window_id": 6,
        "device": args.device,
        "gpu_device": gpu_name,
        "gpu_capability": gpu_cap,
        "torch_version": torch.__version__,
        "cuda_version": getattr(torch.version, "cuda", None),
        "use_bf16": bool(cfg.get("use_bf16", False)),
        "early_stop_patience": int(cfg["early_stop"]),
        "max_epochs": int(cfg["max_epochs"]),
        "n_features": len(col_names),
        "matched_rows": matched_rows,
        "artifact_bytes": int(len(raw_pt)),
        "artifact_checksum": checksum,
        "bank_sha256": bundle["bank_sha256"],
        "serving_roundtrip_max_abs_diff": serving_max_abs_diff,
        "same_device_parity": same_device_parity,
        "cross_hardware_ref_oof_parity": cross_hw_parity,
        "own_w6_daily_ic": round(own_ic, 6),
        "ref_w6_daily_ic": ref_ic,
        "fit_summary": {
            "n_seeds": fit_report["n_seeds"],
            "best_epochs_trained_per_seed": fit_report["best_epochs_trained_per_seed"],
            "median_best_epochs_trained": fit_report["median_best_epochs_trained"],
            "bank_rows_per_seed": fit_report["bank_rows_per_seed"],
        },
        "seed_receipts": [
            {
                "seed_k": int(sr["seed_k"]),
                "seed": int(sr["seed"]),
                "best_epoch": int(sr["best_epoch"]),
                "best_epochs_trained": int(sr["best_epochs_trained"]),
                "best_valid_daily_ic": round(float(sr["best_valid_metric"]), 5),
                "epochs_run": int(sr["epochs_run"]),
                "stop_reason": str(sr["stop_reason"]),
            }
            for sr in fit_report["seed_reports"]
        ],
        "rg_constant_day_cells": rg_receipt.get("constant_day_cells"),
        "elapsed_s": round(time.time() - t0, 1),
    }
    if args.out:
        Path(args.out).write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
