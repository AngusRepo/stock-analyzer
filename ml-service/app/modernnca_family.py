"""ModernNCA formal family core (Card #720 / #713-D2, SPEC §3.7).

Ported from wave1_modernnca_mps.py:38-230 and R0 colab_r0_train.py:755-966 so walk-forward
folds, deployment full-fit, and daily serving execute the exact same code path:

- Input: pool features (any pool width: all131 / notech38 / chipfund21, with or without mkt16)
  transformed via D1 single-owner `app.variant_transforms.daily_rank_gauss`.
- Feature scaler: robust IQR (fallback std -> 1.0), clip +-8.0, non-finite -> 0.0, fit strictly
  on inner train (fold) or full-fit train rows (deployment).
- Network: PeriodicEmbedding(n_freq=8, sigma=0.2) + MLP residual block (d_embed=128,
  d_hidden=256, dropout=0.2), L2-normalized embedding, learnable log_temp.
- Training: AdamW (lr=1.5e-3, wd=1e-4), SmoothL1Loss, batch=2048, train_bank=1024, max_epochs=12,
  purged inner valid (last 20% train dates, inner_lkd < valid_start) early stopping (patience=4,
  aligned with R0 preregistration `r33_decouple_713_r0_matrix.json`).
- Ensemble: 3 seeds (42 + window_id + 1000 * k, k=0,1,2) averaged.
- Full-fit: fixed epochs = median of 7-fold early-stop epochs (Wei 2026-12-15 22:xx).
- Artifact: pure `.pt` loaded strictly via `torch.load(..., map_location="cpu", weights_only=True)`
  (zero pickle/numpy; 8,192-row bank stored as `torch.Tensor` with `bank_sha256` and recorded
  `transform_config` verified at serving time).
"""
from __future__ import annotations

import hashlib
import io
import math
from typing import Any, Callable, Sequence

import numpy as np

from .variant_transforms import daily_rank_gauss, default_rg_passthrough, load_pool_contract

MODEL_NAME = "ModernNCA"
ARTIFACT_SCHEMA = "torch_modernnca_v1"
INPUT_CONTRACT_VERSION = "modernnca-tabular-bank-v1"
FOLD_VALID_FRACTION = 0.2
DEFAULT_SEEDS_PER_FOLD = 3

# Aligned with registrations/r33_decouple_713_r0_matrix.json hyperparams.ModernNCA.
# `use_bf16=False` matches sealed R0 OOF (run on Tesla T4, capability 7.5, where
# colab_r0_train.py disables bf16; note R0 auto-enabled bf16 only on capability >= 8 GPUs,
# whereas production stays FP32 by default for deterministic cross-GPU numerics).
DEFAULT_CONFIG: dict[str, Any] = {
    "d_embed": 128,
    "d_hidden": 256,
    "dropout": 0.2,
    "use_plr": True,
    "n_freq": 8,
    "plr_sigma": 0.2,
    "lr": 1.5e-3,
    "weight_decay": 1e-4,
    "batch_size": 2048,
    "train_bank_size": 1024,
    "eval_bank_size": 8192,
    "max_epochs": 12,
    "early_stop": 4,
    "early_stop_min_delta": 1e-4,
    "early_stop_metric": "valid_daily_ic",
    "steps_per_epoch_min": 50,
    "steps_per_epoch_max": 250,
    "grad_clip": 2.0,
    "scaler_clip": 8.0,
    "temp_min": 0.05,
    "temp_max": 5.0,
    "n_seeds": DEFAULT_SEEDS_PER_FOLD,
    "predict_batch_size": 4096,
    "inner_valid_fraction": FOLD_VALID_FRACTION,
    "full_fit_epochs": None,
    "use_bf16": False,
}


def _torch():
    import torch
    return torch


def seed_for(window_id: int, seed_k: int) -> int:
    """SPEC §3.7 deterministic seed schedule: 42 + window_id + 1000 * k."""
    return 42 + int(window_id) + 1000 * int(seed_k)


def median_full_fit_epochs(fold_early_stop_epochs: Sequence[int]) -> int:
    """Wei 2026-12-15 22:xx rule: deployment full-fit epochs = median of fold early-stop epochs.

    Uses Python's round-half-to-even (`round()`) when the median of an even-length sequence lands
    on `.5` (e.g. `4.5 -> 4`); for odd-length fold counts such as 7 folds, the median is exact.
    """
    vals: list[int] = []
    for v in fold_early_stop_epochs:
        if isinstance(v, bool) or not isinstance(v, (int, np.integer)):
            raise ValueError("modernnca_full_fit_epochs_invalid")
        iv = int(v)
        if iv < 1:
            raise ValueError("modernnca_full_fit_epochs_invalid")
        vals.append(iv)
    if not vals:
        raise ValueError("modernnca_full_fit_epochs_invalid")
    return max(1, int(round(float(np.median(vals)))))


def _resolve_full_fit_epochs(
    *,
    full_fit_epochs: int | None,
    fold_early_stop_epochs: Sequence[int] | None,
    cfg: dict[str, Any],
) -> int:
    has_explicit_epochs = full_fit_epochs is not None or cfg.get("full_fit_epochs") is not None
    if has_explicit_epochs and fold_early_stop_epochs is not None:
        raise ValueError("modernnca_full_fit_epochs_conflict")
    if full_fit_epochs is not None:
        if isinstance(full_fit_epochs, bool):
            raise ValueError("modernnca_full_fit_epochs_invalid")
        epochs = int(full_fit_epochs)
    elif fold_early_stop_epochs is not None:
        epochs = median_full_fit_epochs(fold_early_stop_epochs)
    elif cfg.get("full_fit_epochs") is not None:
        if isinstance(cfg["full_fit_epochs"], bool):
            raise ValueError("modernnca_full_fit_epochs_invalid")
        epochs = int(cfg["full_fit_epochs"])
    else:
        raise ValueError("modernnca_full_fit_epochs_missing")
    if epochs < 1:
        raise ValueError("modernnca_full_fit_epochs_invalid")
    return epochs


# ---------------------------------------------------------------- transforms (single owner: D1)


def build_transform_config(
    *,
    use_rg: bool = True,
    passthrough: Sequence[str] | None = None,
    pool_name: str | None = None,
    market_arm: str | None = None,
    pool_contract_sha256: str | None = None,
) -> dict[str, Any]:
    """Canonical transform record embedded in ModernNCA artifacts for train=serve verification."""
    if pool_contract_sha256 is None:
        pool_contract_sha256 = str(load_pool_contract()["contract_sha256"])
    if use_rg:
        pt_list = sorted(default_rg_passthrough()) if passthrough is None else sorted({str(c) for c in passthrough})
    else:
        pt_list = []
    return {
        "use_rg": bool(use_rg),
        "passthrough": pt_list,
        "pool_name": str(pool_name) if pool_name is not None else None,
        "market_arm": str(market_arm) if market_arm is not None else None,
        "pool_contract_sha256": str(pool_contract_sha256),
    }


def _normalize_transform_config(transform_config: dict[str, Any] | None) -> dict[str, Any]:
    if transform_config is None:
        raise ValueError("modernnca_artifact_transform_config_missing")
    if not isinstance(transform_config, dict) or not isinstance(transform_config.get("use_rg"), bool):
        raise ValueError("modernnca_transform_config_invalid")
    return build_transform_config(
        use_rg=bool(transform_config["use_rg"]),
        passthrough=transform_config.get("passthrough"),
        pool_name=transform_config.get("pool_name"),
        market_arm=transform_config.get("market_arm"),
        pool_contract_sha256=transform_config.get("pool_contract_sha256"),
    )


def prepare_features(
    X: np.ndarray,
    dates: np.ndarray,
    feature_names: Sequence[str],
    *,
    use_rg: bool = True,
    passthrough: Sequence[str] | None = None,
    min_universe_size: int | None = None,
    pool_name: str | None = None,
    market_arm: str | None = None,
) -> tuple[np.ndarray, dict[str, Any]]:
    """Apply D1 single-owner `daily_rank_gauss` or pass raw float32; returns `(X, receipt)`."""
    names = [str(n) for n in feature_names]
    tcfg = build_transform_config(
        use_rg=use_rg,
        passthrough=passthrough,
        pool_name=pool_name,
        market_arm=market_arm,
    )
    if not use_rg:
        arr = np.asarray(X, dtype=np.float32)
        if arr.ndim != 2 or arr.shape[1] != len(names):
            raise ValueError("modernnca_feature_shape_mismatch")
        return arr, {
            "use_rg": False,
            "rows": int(arr.shape[0]),
            "cols": int(arr.shape[1]),
            "transform_config": tcfg,
        }
    out, receipt = daily_rank_gauss(
        X,
        dates,
        names,
        passthrough=tcfg["passthrough"],
        min_universe_size=min_universe_size,
    )
    return np.asarray(out, dtype=np.float32), {"use_rg": True, **receipt, "transform_config": tcfg}


# ---------------------------------------------------------------- model


def build_model(in_features: int, config: dict[str, Any] | None = None):
    """Build PeriodicEmbedding + MLP residual ModernNCANet (SPEC §3.7)."""
    torch = _torch()
    nn = torch.nn
    F = torch.nn.functional
    cfg = {**DEFAULT_CONFIG, **(config or {})}

    in_dim = int(in_features)
    if in_dim < 1:
        raise ValueError("modernnca_in_features_invalid")

    class PeriodicEmbedding(nn.Module):
        def __init__(self, n_in: int, n_freq: int = 8, sigma: float = 0.2):
            super().__init__()
            self.coeff = nn.Parameter(torch.randn(n_in, n_freq) * float(sigma))

        def forward(self, x):
            proj = 2.0 * math.pi * x.unsqueeze(-1) * self.coeff.unsqueeze(0)
            return torch.cat([torch.sin(proj), torch.cos(proj)], dim=-1).flatten(1)

    class ModernNCANet(nn.Module):
        def __init__(
            self,
            n_in: int,
            *,
            d_embed: int = 128,
            d_hidden: int = 256,
            dropout: float = 0.2,
            use_plr: bool = True,
            n_freq: int = 8,
            plr_sigma: float = 0.2,
            temp_min: float = 0.05,
            temp_max: float = 5.0,
        ):
            super().__init__()
            self.in_features = n_in
            self.use_plr = bool(use_plr)
            self.temp_min = float(temp_min)
            self.temp_max = float(temp_max)
            if self.use_plr:
                self.plr = PeriodicEmbedding(n_in, n_freq=int(n_freq), sigma=float(plr_sigma))
                proj_in = n_in * 2 * int(n_freq)
            else:
                self.plr = None
                proj_in = n_in
            self.in_proj = nn.Sequential(
                nn.Linear(proj_in, d_hidden),
                nn.LayerNorm(d_hidden),
                nn.SiLU(),
                nn.Dropout(dropout),
            )
            self.block1 = nn.Sequential(
                nn.Linear(d_hidden, d_hidden),
                nn.LayerNorm(d_hidden),
                nn.SiLU(),
                nn.Dropout(dropout),
                nn.Linear(d_hidden, d_hidden),
                nn.LayerNorm(d_hidden),
            )
            self.head = nn.Linear(d_hidden, d_embed)
            self.log_temp = nn.Parameter(torch.tensor(0.0))

        def encode(self, x):
            x_in = self.plr(x) if self.plr is not None else x
            h = self.in_proj(x_in)
            h = F.silu(h + self.block1(h))
            return F.normalize(self.head(h), p=2, dim=-1)

        def predict_from_bank(self, e_query, e_bank, y_bank, exclude_self: bool = False):
            sim = torch.matmul(e_query, e_bank.T)
            dist2 = (2.0 - 2.0 * sim).clamp(min=0.0)
            temp = torch.exp(self.log_temp).clamp(self.temp_min, self.temp_max)
            logits = -dist2 / temp
            if exclude_self and e_query.shape[0] == e_bank.shape[0]:
                eye = torch.eye(e_query.shape[0], device=logits.device, dtype=torch.bool)
                logits = logits.masked_fill(eye, -1e9)
            w = F.softmax(logits, dim=-1)
            return torch.matmul(w, y_bank)

    return ModernNCANet(
        in_dim,
        d_embed=int(cfg["d_embed"]),
        d_hidden=int(cfg["d_hidden"]),
        dropout=float(cfg["dropout"]),
        use_plr=bool(cfg["use_plr"]),
        n_freq=int(cfg["n_freq"]),
        plr_sigma=float(cfg["plr_sigma"]),
        temp_min=float(cfg["temp_min"]),
        temp_max=float(cfg["temp_max"]),
    )


# ---------------------------------------------------------------- scaling & split


def fit_scaler(X_fit: np.ndarray, *, clip: float = 8.0) -> dict[str, Any]:
    """Robust IQR (fallback std -> 1.0) scaler stored as pure Python float lists."""
    arr = np.asarray(X_fit, dtype=np.float32)
    if arr.ndim != 2 or arr.shape[0] == 0:
        raise ValueError("modernnca_scaler_input_empty")
    with np.errstate(all="ignore"):
        med = np.nanmedian(arr, axis=0).astype(np.float32)
        q75 = np.nanpercentile(arr, 75, axis=0).astype(np.float32)
        q25 = np.nanpercentile(arr, 25, axis=0).astype(np.float32)
        iqr = (q75 - q25).astype(np.float32)
        sd = np.nanstd(arr, axis=0).astype(np.float32)
    scale = np.where(
        np.isfinite(iqr) & (np.abs(iqr) > 1e-9),
        iqr,
        np.where(np.isfinite(sd) & (sd > 1e-9), sd, 1.0),
    ).astype(np.float32)
    med = np.nan_to_num(med, nan=0.0, posinf=0.0, neginf=0.0).astype(np.float32)
    return {
        "method": "robust_iqr_fallback_std_clip",
        "clip": float(clip),
        "median": [float(v) for v in med.tolist()],
        "scale": [float(v) for v in scale.tolist()],
    }


def apply_scaler(X: np.ndarray, scaler: dict[str, Any]) -> np.ndarray:
    arr = np.asarray(X, dtype=np.float32)
    med = np.asarray(scaler["median"], dtype=np.float32).reshape(1, -1)
    scale = np.asarray(scaler["scale"], dtype=np.float32).reshape(1, -1)
    if arr.ndim != 2 or arr.shape[1] != med.shape[1]:
        raise ValueError("modernnca_scaler_width_mismatch")
    out = (arr - med) / scale
    np.nan_to_num(out, copy=False, nan=0.0, posinf=0.0, neginf=0.0)
    clip = float(scaler.get("clip", 8.0))
    np.clip(out, -clip, clip, out=out)
    return out.astype(np.float32, copy=False)


def fold_inner_valid(
    dates: np.ndarray,
    label_known: np.ndarray,
    train_idx: np.ndarray,
    *,
    valid_fraction: float = FOLD_VALID_FRACTION,
) -> tuple[np.ndarray, np.ndarray, dict[str, Any]]:
    """Purged 80/20 date split of train rows: inner label_known_dates < first valid date."""
    idx = np.sort(np.asarray(train_idx, dtype=np.int64))
    d = np.asarray([str(x)[:10] for x in dates])
    k = np.asarray([str(x)[:10] for x in label_known])
    days = sorted(set(d[idx].tolist()))
    if len(days) < 2:
        raise ValueError("modernnca_fold_train_days_insufficient")
    cut = int(len(days) * (1.0 - float(valid_fraction)))
    cut = min(max(cut, 1), len(days) - 1)
    valid_start = days[cut]
    inner = idx[(d[idx] < valid_start) & (k[idx] < valid_start)]
    valid = idx[d[idx] >= valid_start]
    if not len(inner) or not len(valid):
        raise ValueError("modernnca_fold_inner_or_valid_empty")
    inner_lkd_max = max(k[inner].tolist())
    valid_date_min = min(d[valid].tolist())
    if not (inner_lkd_max < valid_date_min):
        raise ValueError("modernnca_fold_inner_label_leaks_into_valid")
    return inner, valid, {
        "method": "train_days_last_20pct_valid_inner_label_known_before_valid_start",
        "valid_start": str(valid_start),
        "inner_rows": int(len(inner)),
        "valid_rows": int(len(valid)),
        "inner_label_known_max": str(inner_lkd_max),
        "purged_between_inner_and_valid": int(len(idx) - len(inner) - len(valid)),
    }


def _daily_mean_spearman(preds: np.ndarray, targets: np.ndarray, dates: np.ndarray) -> float:
    from scipy.stats import spearmanr

    d = np.asarray(dates)
    order = np.argsort(d, kind="mergesort")
    sd = d[order]
    splits = np.flatnonzero(sd[1:] != sd[:-1]) + 1
    starts = np.concatenate([[0], splits]) if len(d) else np.zeros(0, dtype=np.int64)
    ends = np.concatenate([splits, [len(d)]]) if len(d) else np.zeros(0, dtype=np.int64)
    ics: list[float] = []
    for s, e in zip(starts, ends):
        if e - s < 5:
            continue
        p = preds[order[s:e]]
        y = targets[order[s:e]]
        if np.std(p) > 0 and np.std(y) > 0:
            r = float(spearmanr(p, y).statistic)
            if math.isfinite(r):
                ics.append(r)
    return float(np.mean(ics)) if ics else -1.0


def _sample_inference_bank_indices(rng: np.random.Generator, n_all: int, eval_bank_size: int) -> np.ndarray:
    """50% uniform full train + 50% recent half (capped at n_all when small)."""
    if n_all < 1:
        raise ValueError("modernnca_bank_source_empty")
    half = max(1, int(eval_bank_size) // 2)
    recent_cut = int(n_all * 0.5)
    b1 = rng.choice(n_all, size=min(half, n_all), replace=False)
    recent_n = n_all - recent_cut
    if recent_n > 0:
        b2 = rng.choice(np.arange(recent_cut, n_all), size=min(half, recent_n), replace=False)
        return np.concatenate([b1, b2]).astype(np.int64)
    return b1.astype(np.int64)


def _encode_matrix(model, X_t, *, batch_size: int = 4096):
    torch = _torch()
    out = []
    with torch.no_grad():
        for s in range(0, len(X_t), batch_size):
            out.append(model.encode(X_t[s : s + batch_size]))
    return torch.cat(out, dim=0) if out else torch.zeros((0, model.head.out_features), dtype=torch.float32, device=X_t.device)


def predict_single_seed(
    model,
    x_bank_t,
    y_bank_t,
    X_scaled: np.ndarray,
    *,
    device=None,
    batch_size: int = 4096,
) -> np.ndarray:
    """Score scaled matrix using one ModernNCA seed + its tensor bank."""
    torch = _torch()
    dev = torch.device(device) if device is not None else next(model.parameters()).device
    model = model.to(dev)
    model.eval()
    xb = x_bank_t.to(dev, dtype=torch.float32)
    yb = y_bank_t.to(dev, dtype=torch.float32)
    x_arr = np.asarray(X_scaled, dtype=np.float32)
    if len(x_arr) == 0:
        return np.zeros(0, dtype=np.float32)
    out = []
    with torch.no_grad():
        e_bank = _encode_matrix(model, xb, batch_size=int(batch_size))
        for s in range(0, len(x_arr), int(batch_size)):
            xq = torch.from_numpy(np.ascontiguousarray(x_arr[s : s + int(batch_size)])).to(dev)
            eq = model.encode(xq)
            out.append(model.predict_from_bank(eq, e_bank, yb).float().cpu().numpy())
    return np.concatenate(out).astype(np.float32)


def _train_single_seed(
    X_fit_s: np.ndarray,
    y_fit_n: np.ndarray,
    X_bank_pool_s: np.ndarray,
    y_bank_pool_n: np.ndarray,
    *,
    seed: int,
    cfg: dict[str, Any],
    device,
    X_va_s: np.ndarray | None = None,
    y_va_raw: np.ndarray | None = None,
    y_va_n: np.ndarray | None = None,
    va_dates: np.ndarray | None = None,
    fixed_epochs: int | None = None,
    log: Callable[[dict[str, Any]], None] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    torch = _torch()
    F = torch.nn.functional

    torch.manual_seed(int(seed))
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(int(seed))
    rng = np.random.default_rng(int(seed))

    n_in, n_feat = X_fit_s.shape
    bs = int(cfg["batch_size"])
    bank_sz = int(cfg["train_bank_size"])
    eval_bank_sz = int(cfg["eval_bank_size"])
    pred_bs = int(cfg["predict_batch_size"])
    grad_clip = float(cfg["grad_clip"])
    use_bf16 = bool(cfg.get("use_bf16", False)) and device.type == "cuda" and torch.cuda.is_available() and torch.cuda.get_device_capability()[0] >= 8
    steps_per_epoch = min(
        int(cfg["steps_per_epoch_max"]),
        max(int(cfg["steps_per_epoch_min"]), n_in // max(bs, 1)),
    )

    X_in_g = torch.from_numpy(np.ascontiguousarray(X_fit_s)).to(device)
    y_in_g = torch.from_numpy(np.ascontiguousarray(y_fit_n)).to(device)

    model = build_model(n_feat, cfg).to(device)
    opt = torch.optim.AdamW(
        model.parameters(),
        lr=float(cfg["lr"]),
        weight_decay=float(cfg["weight_decay"]),
    )

    history: list[dict[str, Any]] = []
    if fixed_epochs is not None:
        epochs = int(fixed_epochs)
        for ep in range(epochs):
            model.train()
            losses = []
            for _ in range(steps_per_epoch):
                q_idx = torch.randint(0, n_in, (bs,), device=device)
                b_idx = torch.randint(0, n_in, (bank_sz,), device=device)
                opt.zero_grad(set_to_none=True)
                with torch.amp.autocast("cuda", dtype=torch.bfloat16, enabled=use_bf16):
                    eq = model.encode(X_in_g[q_idx])
                    eb = model.encode(X_in_g[b_idx])
                    pred = model.predict_from_bank(eq, eb, y_in_g[b_idx])
                    loss = F.smooth_l1_loss(pred, y_in_g[q_idx])
                loss.backward()
                torch.nn.utils.clip_grad_norm_(model.parameters(), grad_clip)
                opt.step()
                losses.append(float(loss.item()))
            rec = {"epoch": int(ep), "train_loss": round(float(np.mean(losses)), 6)}
            history.append(rec)
            if log is not None:
                log({"event": "full_fit_epoch", "seed": int(seed), **rec})
        report = {
            "seed": int(seed),
            "epochs_run": int(epochs),
            "best_epoch": int(epochs - 1),
            "best_epochs_trained": int(epochs),
            "stop_reason": "fixed_epochs",
            "history": history,
        }
    else:
        assert X_va_s is not None and y_va_raw is not None and y_va_n is not None and va_dates is not None
        X_va_g = torch.from_numpy(np.ascontiguousarray(X_va_s)).to(device)
        va_bank_idx = torch.from_numpy(rng.choice(n_in, size=min(eval_bank_sz, n_in), replace=False)).long().to(device)
        X_va_bank = X_in_g[va_bank_idx]
        y_va_bank = y_in_g[va_bank_idx]

        metric_mode = str(cfg.get("early_stop_metric") or "valid_daily_ic")
        patience = int(cfg["early_stop"])
        min_delta = float(cfg["early_stop_min_delta"])
        max_epochs = int(cfg["max_epochs"])

        best_score = -float("inf") if metric_mode == "valid_daily_ic" else float("inf")
        best_state = None
        best_ep = 0
        bad = 0
        stop_reason = "max_epochs"

        for ep in range(max_epochs):
            model.train()
            losses = []
            for _ in range(steps_per_epoch):
                q_idx = torch.randint(0, n_in, (bs,), device=device)
                b_idx = torch.randint(0, n_in, (bank_sz,), device=device)
                opt.zero_grad(set_to_none=True)
                with torch.amp.autocast("cuda", dtype=torch.bfloat16, enabled=use_bf16):
                    eq = model.encode(X_in_g[q_idx])
                    eb = model.encode(X_in_g[b_idx])
                    pred = model.predict_from_bank(eq, eb, y_in_g[b_idx])
                    loss = F.smooth_l1_loss(pred, y_in_g[q_idx])
                loss.backward()
                torch.nn.utils.clip_grad_norm_(model.parameters(), grad_clip)
                opt.step()
                losses.append(float(loss.item()))

            model.eval()
            with torch.no_grad():
                with torch.amp.autocast("cuda", dtype=torch.bfloat16, enabled=use_bf16):
                    e_bank = _encode_matrix(model, X_va_bank, batch_size=pred_bs)
                    vp_l = []
                    for s in range(0, len(X_va_g), pred_bs):
                        eq = model.encode(X_va_g[s : s + pred_bs])
                        vp_l.append(model.predict_from_bank(eq, e_bank, y_va_bank).float().cpu().numpy())
                p_va = np.concatenate(vp_l) if vp_l else np.zeros(0, dtype=np.float32)

            val_mse = float(np.mean((p_va - y_va_n) ** 2)) if len(p_va) else float("nan")
            val_ic = _daily_mean_spearman(p_va, y_va_raw, va_dates)
            improved = (
                (val_ic > best_score + min_delta)
                if metric_mode == "valid_daily_ic"
                else (val_mse < best_score - min_delta)
            )
            if improved or best_state is None:
                best_score = val_ic if metric_mode == "valid_daily_ic" else val_mse
                best_ep = int(ep)
                best_state = {k: v.detach().cpu().clone() for k, v in model.state_dict().items()}
                bad = 0
            else:
                bad += 1

            rec = {
                "epoch": int(ep),
                "train_loss": round(float(np.mean(losses)), 6),
                "valid_daily_ic": round(float(val_ic), 6),
                "valid_mse": round(float(val_mse), 6),
            }
            history.append(rec)
            if log is not None:
                log({"event": "epoch", "seed": int(seed), **rec, "best_epoch": best_ep})
            if bad >= patience:
                stop_reason = "early_stop"
                break

        if best_state is not None:
            model.load_state_dict(best_state)
        report = {
            "seed": int(seed),
            "epochs_run": int(len(history)),
            "best_epoch": int(best_ep),
            "best_epochs_trained": int(best_ep + 1),
            "best_valid_metric": float(best_score),
            "early_stop_metric": metric_mode,
            "stop_reason": stop_reason,
            "history": history,
        }

    # Build final inference bank (up to 8,192 rows) stored as pure CPU float32 torch.Tensor
    bank_idx = _sample_inference_bank_indices(rng, len(y_bank_pool_n), eval_bank_sz)
    x_bank_cpu = torch.from_numpy(np.ascontiguousarray(X_bank_pool_s[bank_idx], dtype=np.float32)).cpu()
    y_bank_cpu = torch.from_numpy(np.ascontiguousarray(y_bank_pool_n[bank_idx], dtype=np.float32)).cpu()
    state_cpu = {str(k): v.detach().cpu().contiguous() for k, v in model.state_dict().items()}
    return {"seed": int(seed), "state_dict": state_cpu, "x_bank": x_bank_cpu, "y_bank": y_bank_cpu}, report


def _compute_bank_sha256(seeds_payload: Sequence[dict[str, Any]]) -> str:
    h = hashlib.sha256()
    for entry in seeds_payload:
        xb = entry["x_bank"].detach().cpu().contiguous()
        yb = entry["y_bank"].detach().cpu().contiguous()
        h.update(f"seed={int(entry['seed'])};x={tuple(xb.shape)};y={tuple(yb.shape)};".encode("utf-8"))
        h.update(xb.numpy().tobytes())
        h.update(yb.numpy().tobytes())
    return h.hexdigest()


def _arch_config(cfg: dict[str, Any], in_features: int) -> dict[str, Any]:
    return {
        "type": "modernnca_plr_mlp",
        "in_features": int(in_features),
        "d_embed": int(cfg["d_embed"]),
        "d_hidden": int(cfg["d_hidden"]),
        "dropout": float(cfg["dropout"]),
        "use_plr": bool(cfg["use_plr"]),
        "n_freq": int(cfg["n_freq"]),
        "plr_sigma": float(cfg["plr_sigma"]),
        "temp_min": float(cfg["temp_min"]),
        "temp_max": float(cfg["temp_max"]),
        "eval_bank_size": int(cfg["eval_bank_size"]),
        "predict_batch_size": int(cfg["predict_batch_size"]),
    }


def _resolve_device(device=None):
    torch = _torch()
    if device is not None:
        return torch.device(device)
    return torch.device("cpu")


# ---------------------------------------------------------------- fold & full-fit


def train_fold(
    X: np.ndarray,
    y: np.ndarray,
    dates: np.ndarray,
    label_known: np.ndarray,
    train_idx: np.ndarray,
    *,
    feature_names: Sequence[str],
    transform_config: dict[str, Any] | None = None,
    window_id: int = 0,
    config: dict[str, Any] | None = None,
    device=None,
    log: Callable[[dict[str, Any]], None] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Train a 3-seed early-stopped fold bundle on already-prepared pool matrix X."""
    cfg = {**DEFAULT_CONFIG, **(config or {})}
    tcfg = (
        build_transform_config(use_rg=True)
        if transform_config is None
        else _normalize_transform_config(transform_config)
    )
    names = [str(n) for n in feature_names]
    arr = np.asarray(X, dtype=np.float32)
    y_arr = np.asarray(y, dtype=np.float32).reshape(-1)
    if arr.ndim != 2 or arr.shape[1] != len(names) or len(y_arr) != arr.shape[0]:
        raise ValueError("modernnca_train_fold_shape_mismatch")

    tr_idx = np.sort(np.asarray(train_idx, dtype=np.int64))
    tr_idx = tr_idx[np.isfinite(y_arr[tr_idx])]
    inner, valid, iv_meta = fold_inner_valid(
        dates, label_known, tr_idx, valid_fraction=float(cfg["inner_valid_fraction"])
    )

    scaler = fit_scaler(arr[inner], clip=float(cfg["scaler_clip"]))
    X_in_s = apply_scaler(arr[inner], scaler)
    X_va_s = apply_scaler(arr[valid], scaler)
    X_tr_s = apply_scaler(arr[tr_idx], scaler)

    y_in = y_arr[inner]
    y_va = y_arr[valid]
    y_tr = y_arr[tr_idx]
    y_mu = float(np.mean(y_in))
    y_sd = max(float(np.std(y_in)), 1e-6)
    y_in_n = ((y_in - y_mu) / y_sd).astype(np.float32)
    y_va_n = ((y_va - y_mu) / y_sd).astype(np.float32)
    y_tr_n = ((y_tr - y_mu) / y_sd).astype(np.float32)
    va_dates = np.asarray([str(d)[:10] for d in np.asarray(dates)[valid]])

    dev = _resolve_device(device)
    n_seeds = int(cfg["n_seeds"])
    if n_seeds < 1:
        raise ValueError("modernnca_n_seeds_invalid")

    seeds_payload: list[dict[str, Any]] = []
    seed_reports: list[dict[str, Any]] = []
    for k in range(n_seeds):
        sd = seed_for(window_id, k)
        sp, rep = _train_single_seed(
            X_in_s,
            y_in_n,
            X_tr_s,
            y_tr_n,
            seed=sd,
            cfg=cfg,
            device=dev,
            X_va_s=X_va_s,
            y_va_raw=y_va,
            y_va_n=y_va_n,
            va_dates=va_dates,
            fixed_epochs=None,
            log=log,
        )
        sp["seed_k"] = int(k)
        rep["seed_k"] = int(k)
        seeds_payload.append(sp)
        seed_reports.append(rep)

    bank_sha = _compute_bank_sha256(seeds_payload)
    best_epochs_trained = [int(r["best_epochs_trained"]) for r in seed_reports]
    fit_report = {
        "mode": "fold",
        "window_id": int(window_id),
        "n_seeds": int(n_seeds),
        "seed_reports": seed_reports,
        "best_epochs_trained_per_seed": best_epochs_trained,
        "median_best_epochs_trained": median_full_fit_epochs(best_epochs_trained),
        "early_stop_split": iv_meta,
        "bank_rows_per_seed": [int(sp["x_bank"].shape[0]) for sp in seeds_payload],
        "bank_sha256": bank_sha,
        "transform_config": tcfg,
    }
    bundle = {
        "schema_version": ARTIFACT_SCHEMA,
        "model_name": MODEL_NAME,
        "input_contract_version": INPUT_CONTRACT_VERSION,
        "feature_names": names,
        "transform_config": tcfg,
        "architecture": _arch_config(cfg, len(names)),
        "scaler": scaler,
        "target_stats": {"mean": float(y_mu), "std": float(y_sd)},
        "bank_sha256": bank_sha,
        "seeds": seeds_payload,
    }
    return bundle, fit_report


def train_full(
    X: np.ndarray,
    y: np.ndarray,
    train_idx: np.ndarray,
    *,
    feature_names: Sequence[str],
    transform_config: dict[str, Any] | None = None,
    full_fit_epochs: int | None = None,
    fold_early_stop_epochs: Sequence[int] | None = None,
    window_id: int = 0,
    config: dict[str, Any] | None = None,
    device=None,
    log: Callable[[dict[str, Any]], None] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Deployment full-fit: fixed epochs = median of 7-fold early-stop epochs, 3 seeds averaged."""
    cfg = {**DEFAULT_CONFIG, **(config or {})}
    tcfg = (
        build_transform_config(use_rg=True)
        if transform_config is None
        else _normalize_transform_config(transform_config)
    )
    epochs = _resolve_full_fit_epochs(
        full_fit_epochs=full_fit_epochs,
        fold_early_stop_epochs=fold_early_stop_epochs,
        cfg=cfg,
    )
    names = [str(n) for n in feature_names]
    arr = np.asarray(X, dtype=np.float32)
    y_arr = np.asarray(y, dtype=np.float32).reshape(-1)
    if arr.ndim != 2 or arr.shape[1] != len(names) or len(y_arr) != arr.shape[0]:
        raise ValueError("modernnca_train_full_shape_mismatch")

    rows = np.sort(np.asarray(train_idx, dtype=np.int64))
    rows = rows[np.isfinite(y_arr[rows])]
    if len(rows) == 0:
        raise ValueError("modernnca_train_full_rows_empty")

    scaler = fit_scaler(arr[rows], clip=float(cfg["scaler_clip"]))
    X_tr_s = apply_scaler(arr[rows], scaler)
    y_tr = y_arr[rows]
    y_mu = float(np.mean(y_tr))
    y_sd = max(float(np.std(y_tr)), 1e-6)
    y_tr_n = ((y_tr - y_mu) / y_sd).astype(np.float32)

    dev = _resolve_device(device)
    n_seeds = int(cfg["n_seeds"])
    if n_seeds < 1:
        raise ValueError("modernnca_n_seeds_invalid")

    seeds_payload: list[dict[str, Any]] = []
    seed_reports: list[dict[str, Any]] = []
    for k in range(n_seeds):
        sd = seed_for(window_id, k)
        sp, rep = _train_single_seed(
            X_tr_s,
            y_tr_n,
            X_tr_s,
            y_tr_n,
            seed=sd,
            cfg=cfg,
            device=dev,
            fixed_epochs=epochs,
            log=log,
        )
        sp["seed_k"] = int(k)
        rep["seed_k"] = int(k)
        seeds_payload.append(sp)
        seed_reports.append(rep)

    bank_sha = _compute_bank_sha256(seeds_payload)
    fit_report = {
        "mode": "full_fit",
        "window_id": int(window_id),
        "n_seeds": int(n_seeds),
        "full_fit_epochs": int(epochs),
        "fold_early_stop_epochs": [int(v) for v in fold_early_stop_epochs] if fold_early_stop_epochs is not None else None,
        "stop_reason": "fixed_epochs",
        "seed_reports": seed_reports,
        "bank_rows_per_seed": [int(sp["x_bank"].shape[0]) for sp in seeds_payload],
        "bank_sha256": bank_sha,
        "transform_config": tcfg,
    }
    bundle = {
        "schema_version": ARTIFACT_SCHEMA,
        "model_name": MODEL_NAME,
        "input_contract_version": INPUT_CONTRACT_VERSION,
        "feature_names": names,
        "transform_config": tcfg,
        "architecture": _arch_config(cfg, len(names)),
        "scaler": scaler,
        "target_stats": {"mean": float(y_mu), "std": float(y_sd)},
        "bank_sha256": bank_sha,
        "seeds": seeds_payload,
    }
    return bundle, fit_report


# ---------------------------------------------------------------- artifact I/O (weights_only=True)


def _sanitize_weights_only(obj: Any) -> Any:
    """Recursively ensure payload contains ONLY pure Python primitives and torch.Tensor (no numpy/pickle)."""
    torch = _torch()
    if obj is None or isinstance(obj, (bool, int, float, str)):
        return obj
    if isinstance(obj, torch.Tensor):
        return obj.detach().cpu().contiguous()
    if isinstance(obj, np.generic):
        return obj.item()
    if isinstance(obj, np.ndarray):
        raise TypeError("modernnca_artifact_numpy_ndarray_forbidden")
    if isinstance(obj, dict):
        return {str(k): _sanitize_weights_only(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_sanitize_weights_only(v) for v in obj]
    raise TypeError(f"modernnca_artifact_unsupported_type:{type(obj).__name__}")


def serialize_artifact(bundle: dict[str, Any], metadata: dict[str, Any] | None = None) -> tuple[bytes, str]:
    """Serialize ModernNCA bundle into pure weights_only=True `.pt` bytes + sha256 checksum."""
    torch = _torch()
    if bundle.get("schema_version") != ARTIFACT_SCHEMA:
        raise ValueError("modernnca_artifact_schema_invalid")
    seeds = bundle.get("seeds") or []
    if not seeds:
        raise ValueError("modernnca_artifact_seeds_empty")
    tcfg = _normalize_transform_config(bundle.get("transform_config"))
    bank_sha = _compute_bank_sha256(seeds)
    if bundle.get("bank_sha256") != bank_sha:
        raise ValueError("modernnca_artifact_bank_sha_mismatch")

    meta_out = {**dict(metadata or {}), "transform_config": tcfg, "bank_sha256": bank_sha}
    payload = _sanitize_weights_only({
        "schema_version": ARTIFACT_SCHEMA,
        "model_name": MODEL_NAME,
        "input_contract_version": INPUT_CONTRACT_VERSION,
        "feature_names": list(bundle["feature_names"]),
        "transform_config": tcfg,
        "architecture": dict(bundle["architecture"]),
        "scaler": dict(bundle["scaler"]),
        "target_stats": dict(bundle["target_stats"]),
        "bank_sha256": bank_sha,
        "seeds": seeds,
        "metadata": meta_out,
    })
    buf = io.BytesIO()
    torch.save(payload, buf)
    raw = buf.getvalue()
    checksum = "sha256:" + hashlib.sha256(raw).hexdigest()
    return raw, checksum


def load_artifact_bytes(raw: bytes, *, expected_checksum: str | None = None) -> dict[str, Any]:
    """Load `.pt` artifact strictly via `torch.load(..., weights_only=True)` and verify checksums."""
    torch = _torch()
    actual = "sha256:" + hashlib.sha256(raw).hexdigest()
    if expected_checksum is not None:
        exp = str(expected_checksum).strip().lower()
        if not exp.startswith("sha256:"):
            exp = "sha256:" + exp
        if actual != exp:
            raise ValueError("modernnca_artifact_checksum_mismatch")
    blob = torch.load(io.BytesIO(raw), map_location="cpu", weights_only=True)
    if not isinstance(blob, dict) or blob.get("schema_version") != ARTIFACT_SCHEMA:
        raise ValueError("modernnca_artifact_schema_invalid")
    tcfg = blob.get("transform_config")
    if not isinstance(tcfg, dict) or not isinstance(tcfg.get("use_rg"), bool):
        raise ValueError("modernnca_artifact_transform_config_missing")
    seeds = blob.get("seeds") or []
    if not seeds:
        raise ValueError("modernnca_artifact_seeds_empty")
    for entry in seeds:
        if not isinstance(entry, dict):
            raise ValueError("modernnca_artifact_seed_entry_invalid")
        if not isinstance(entry.get("x_bank"), torch.Tensor) or not isinstance(entry.get("y_bank"), torch.Tensor):
            raise ValueError("modernnca_artifact_bank_not_tensor")
        if not isinstance(entry.get("state_dict"), dict):
            raise ValueError("modernnca_artifact_state_dict_invalid")
    if _compute_bank_sha256(seeds) != blob.get("bank_sha256"):
        raise ValueError("modernnca_artifact_bank_sha_mismatch")
    return blob


# ---------------------------------------------------------------- inference & serving


def predict_bundle(
    bundle: dict[str, Any],
    X: np.ndarray,
    *,
    feature_names: Sequence[str] | None = None,
    device=None,
    batch_size: int | None = None,
    return_per_seed: bool = False,
) -> np.ndarray | tuple[np.ndarray, list[np.ndarray]]:
    """Predict with every seed in the bundle and average scores (shared by fold, full-fit, serving)."""
    expected_names = [str(n) for n in bundle["feature_names"]]
    arr = np.asarray(X, dtype=np.float32)
    if feature_names is not None:
        provided = [str(n) for n in feature_names]
        if provided != expected_names:
            idx_map = {n: i for i, n in enumerate(provided)}
            missing = [n for n in expected_names if n not in idx_map]
            if missing:
                raise ValueError("modernnca_predict_features_missing:" + ",".join(missing[:8]))
            arr = arr[:, [idx_map[n] for n in expected_names]]
    if arr.ndim != 2 or arr.shape[1] != len(expected_names):
        raise ValueError("modernnca_predict_width_mismatch")

    X_s = apply_scaler(arr, bundle["scaler"])
    arch = bundle["architecture"]
    bs = int(batch_size or arch.get("predict_batch_size") or DEFAULT_CONFIG["predict_batch_size"])
    dev = _resolve_device(device)

    per_seed: list[np.ndarray] = []
    for entry in bundle["seeds"]:
        model = build_model(len(expected_names), arch)
        model.load_state_dict(entry["state_dict"], strict=True)
        preds_k = predict_single_seed(
            model,
            entry["x_bank"],
            entry["y_bank"],
            X_s,
            device=dev,
            batch_size=bs,
        )
        per_seed.append(preds_k.astype(np.float64))

    avg = np.mean(np.stack(per_seed, axis=0), axis=0) if len(X_s) else np.zeros(0, dtype=np.float64)
    if return_per_seed:
        return avg, per_seed
    return avg


def predict_serving_universe(
    artifact: bytes | dict[str, Any],
    X_day: np.ndarray,
    *,
    signal_date: str,
    symbols: Sequence[str],
    feature_names: Sequence[str],
    use_rg: bool | None = None,
    passthrough: Sequence[str] | None = None,
    min_universe_size: int | None = None,
    expected_universe_symbols: Sequence[str] | None = None,
    expected_checksum: str | None = None,
    device=None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Serving entry point: loads pure `.pt` artifact (weights_only=True), enforces artifact's
    recorded transform contract and full-universe guard, and scores via `predict_bundle`."""
    bundle = load_artifact_bytes(artifact, expected_checksum=expected_checksum) if isinstance(artifact, (bytes, bytearray)) else artifact
    recorded = _normalize_transform_config(bundle.get("transform_config"))

    if use_rg is not None and bool(use_rg) != bool(recorded["use_rg"]):
        raise ValueError(
            f"modernnca_serving_transform_mismatch:use_rg:caller={bool(use_rg)}!=artifact={bool(recorded['use_rg'])}"
        )
    effective_use_rg = bool(recorded["use_rg"])

    if passthrough is not None:
        caller_pt = sorted({str(c) for c in passthrough})
        if effective_use_rg and caller_pt != recorded["passthrough"]:
            raise ValueError("modernnca_serving_transform_mismatch:passthrough")

    sym_list = [str(s) for s in symbols]
    if expected_universe_symbols is not None:
        expected_set = {str(s) for s in expected_universe_symbols}
        missing_syms = sorted(expected_set - set(sym_list))
        if missing_syms:
            raise ValueError(
                f"variant_rg_universe_incomplete:missing_symbols={len(missing_syms)}:{','.join(missing_syms[:5])}"
            )
        if min_universe_size is None:
            min_universe_size = len(expected_set)

    if effective_use_rg:
        if min_universe_size is None or int(min_universe_size) < 1:
            raise ValueError("variant_rg_universe_incomplete:min_universe_size_required")

    day_arr = np.full(len(sym_list), str(signal_date)[:10], dtype="<U10")
    X_prepped, prep_receipt = prepare_features(
        X_day,
        day_arr,
        feature_names,
        use_rg=effective_use_rg,
        passthrough=recorded["passthrough"] if effective_use_rg else None,
        min_universe_size=int(min_universe_size) if effective_use_rg else None,
        pool_name=recorded.get("pool_name"),
        market_arm=recorded.get("market_arm"),
    )
    scores = predict_bundle(bundle, X_prepped, feature_names=feature_names, device=device)
    results: list[dict[str, Any]] = []
    scored = 0
    for sym, sc in zip(sym_list, scores.tolist()):
        if math.isfinite(sc):
            results.append({"symbol": sym, "raw_score": float(sc), "available": True})
            scored += 1
        else:
            results.append({"symbol": sym, "error": "modernnca_non_finite_score", "available": False})
    current_contract_sha = str(load_pool_contract()["contract_sha256"])
    receipt = {
        "schema_version": ARTIFACT_SCHEMA,
        "signal_date": str(signal_date)[:10],
        "n_input": int(len(sym_list)),
        "scored": int(scored),
        "n_seeds": int(len(bundle["seeds"])),
        "bank_sha256": str(bundle["bank_sha256"]),
        "transform_config": recorded,
        "pool_contract_sha256_matches_current": recorded.get("pool_contract_sha256") == current_contract_sha,
        "prep_receipt": prep_receipt,
    }
    return results, receipt
