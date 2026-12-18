"""MASTER formal family core (Card #721 / #713-D3, SPEC §3.7).

Ported from colab_wave2_train.py:183-222,300-360 and R0 colab_r0_train.py:1007-1240 so
walk-forward folds, deployment full-fit, and daily serving execute the exact same code path:

- Input: 28 channels (12 chip + 16 price/volume from FEATURES131) x T=20 trading sessions,
  after daily cross-sectional Rank-Gauss (delegated to app.variant_transforms.daily_rank_gauss
  when merged, with a bit-identical fallback for standalone testing).
- Market gate:
  - "mkt16" (default): official 16-dim mkt16 vector (FEATURES131 us_sentiment_score, advance_ratio
    + 14 columns from market_conditioner.conditioner_for_arm("mkt16")), fail-closed if any date
    is uncovered or any block checksum fails.
  - "none": no-gate config with channel gate fixed strictly to 1.0.
- Targets: "5d" (5-day global rank) and "resid3" (D1 label_resid3 OLS residualized 5d rank).
- Network: MASTERNet (d_model=64, nhead=4, 1-layer temporal Transformer + temporal attention
  pooling + 1-layer spatial cross-sectional Transformer across all stocks on day t, dropout=0.2).
- Training: 1 trading day = 1 batch, AdamW (lr=4e-4, wd=1e-4), loss = (1 - corr) + 0.25 * MSE,
  purged inner valid (last 20% train days, inner_lkd < valid_start) early stopping on daily IC.
- Ensemble: 3 seeds (42 + window_id + 1000 * k, k=0,1,2) averaged.
- Full-fit: fixed epochs = median of 7-fold early-stop epochs (Wei 2026-12-15 22:xx).
- Artifact: pure `.pt` loaded strictly via `torch.load(..., map_location="cpu", weights_only=True)`
  (NO joblib/pickle, NO numpy scalars/ndarrays).
- Serving: 20-session feature history reader over sealed oof_forward_prep_v2 shards + official
  mkt16 captures; fails closed with `master_feature_history_incomplete` if history is incomplete.
"""
from __future__ import annotations

import hashlib
import io
import json
import math
from typing import Any, Callable, Sequence

import numpy as np

MODEL_NAME = "MASTER"
ARTIFACT_SCHEMA = "torch_master_v1"
INPUT_CONTRACT_VERSION = "master-panel28-t20-v1"
SEQ_LEN = 20
N_CHANNELS = 28
MKT16_DIM = 16
FOLD_VALID_FRACTION = 0.2
DEFAULT_SEEDS_PER_FOLD = 3

CHIP_12_CHANNELS: tuple[str, ...] = (
    "institutional_net",
    "foreign_5d",
    "l1_foreignTrustNet5d",
    "l1_dealerNet5d",
    "dealer_ratio_5d",
    "chip_5d",
    "l1_brokerConcentration",
    "l1_brokerNetAmount5d",
    "margin_balance",
    "margin_change_5d_ts",
    "margin_ratio",
    "short_squeeze_proxy",
)

MASTER_PV_16_CHANNELS: tuple[str, ...] = (
    "return_3d",
    "return_5d",
    "l1_return20d",
    "volatility_5d",
    "volatility_20d",
    "vol_ratio_20d",
    "tech_volume_ratio_5",
    "vwap_bias",
    "KMID",
    "KLEN",
    "KUP",
    "KLOW",
    "ma10_bias",
    "ma60_bias",
    "liq_amihud_21d",
    "vol_share_turnover_21d",
)

MASTER_28_CHANNELS: tuple[str, ...] = CHIP_12_CHANNELS + MASTER_PV_16_CHANNELS
MKT16_BASE_MARKET_COLS: tuple[str, ...] = ("us_sentiment_score", "advance_ratio")
RESID3_FACTORS: tuple[str, ...] = ("return_5d", "l1_return20d", "BETA_60")

# Explicit GCS read path inventory for #663 C2 shim stage list (Card #721 requirement).
SERVING_GCS_READ_PATHS: tuple[str, ...] = (
    "{prep_prefix}/prep/immutable_receipt.json",
    "{prep_prefix}/prep/feature_names.json",
    "{prep_prefix}/prep/batch_{i}.npz",
    "{price_capture_root}/*.parquet",
    "{institutional_capture_root}/*.parquet",
    "{global_capture_root}/*.parquet",
    "universal/master/{version}.pt",
    "universal/master/metadata_{version}.json",
)

DEFAULT_CONFIG: dict[str, Any] = {
    "c_in": N_CHANNELS,
    "m_dim": MKT16_DIM,
    "d_model": 64,
    "nhead": 4,
    "seq_len": SEQ_LEN,
    "dropout": 0.2,
    "gate_mode": "mkt16",  # "mkt16" | "none"
    "target": "5d",  # "5d" | "resid3"
    "lr": 4e-4,
    "weight_decay": 1e-4,
    "mse_weight": 0.25,
    "grad_clip": 2.0,
    "mkt_clip": 8.0,
    "max_epochs": 20,
    "early_stop": 4,
    "early_stop_min_delta": 1e-4,
    "min_stocks_per_day": 20,
    "n_seeds": DEFAULT_SEEDS_PER_FOLD,
    "inner_valid_fraction": FOLD_VALID_FRACTION,
    "full_fit_epochs": None,
}


def _torch():
    import torch
    return torch


def seed_for(window_id: int, seed_k: int) -> int:
    """SPEC §3.7 deterministic seed schedule: 42 + window_id + 1000 * k."""
    return 42 + int(window_id) + 1000 * int(seed_k)


def median_full_fit_epochs(fold_early_stop_epochs: Sequence[int]) -> int:
    """Wei 2026-12-15 22:xx rule: deployment full-fit epochs = median of fold early-stop epochs."""
    vals = [int(v) for v in fold_early_stop_epochs]
    if not vals or any(v < 1 for v in vals):
        raise ValueError("master_full_fit_epochs_invalid")
    return max(1, int(round(float(np.median(vals)))))


def _resolve_full_fit_epochs(
    *,
    full_fit_epochs: int | None,
    fold_early_stop_epochs: Sequence[int] | None,
    cfg: dict[str, Any],
) -> int:
    if full_fit_epochs is not None:
        epochs = int(full_fit_epochs)
    elif fold_early_stop_epochs is not None:
        epochs = median_full_fit_epochs(fold_early_stop_epochs)
    elif cfg.get("full_fit_epochs") is not None:
        epochs = int(cfg["full_fit_epochs"])
    else:
        raise ValueError("master_full_fit_epochs_missing")
    if epochs < 1:
        raise ValueError("master_full_fit_epochs_invalid")
    return epochs


def _validate_gate_mode(gate_mode: str) -> str:
    mode = str(gate_mode or "mkt16").strip().lower()
    if mode not in ("mkt16", "none"):
        raise ValueError(f"master_gate_mode_invalid:{mode}")
    return mode


def _validate_target_mode(target: str) -> str:
    t = str(target or "5d").strip().lower()
    if t not in ("5d", "resid3"):
        raise ValueError(f"master_target_invalid:{t}")
    return t


# ---------------------------------------------------------------- transforms (delegating to D1)


def _fallback_daily_rank_gauss(
    X: np.ndarray,
    dates: np.ndarray,
    feature_names: Sequence[str],
    *,
    passthrough: Sequence[str] | None = None,
    min_universe_size: int | None = None,
) -> tuple[np.ndarray, dict[str, Any]]:
    from scipy.special import ndtri
    from scipy.stats import rankdata

    arr = np.asarray(X, dtype=np.float32)
    if arr.ndim != 2:
        raise ValueError("variant_rg_matrix_not_2d")
    names = [str(n) for n in feature_names]
    if arr.shape[1] != len(names):
        raise ValueError("variant_rg_feature_names_mismatch")
    day_keys = np.asarray([str(d)[:10] for d in np.asarray(dates).reshape(-1)])
    if len(day_keys) != arr.shape[0]:
        raise ValueError("variant_rg_dates_length_mismatch")

    pt_set = {"us_sentiment_score", "advance_ratio"} if passthrough is None else {str(c) for c in passthrough}
    pt_mask = np.asarray([n in pt_set for n in names], dtype=bool)
    out = np.zeros_like(arr, dtype=np.float32)
    out[:, pt_mask] = arr[:, pt_mask]

    order = np.argsort(day_keys, kind="mergesort")
    sd = day_keys[order]
    splits = np.flatnonzero(sd[1:] != sd[:-1]) + 1
    starts = np.concatenate([[0], splits]) if len(day_keys) else np.zeros(0, dtype=np.int64)
    ends = np.concatenate([splits, [len(day_keys)]]) if len(day_keys) else np.zeros(0, dtype=np.int64)

    constant_day_cells = 0
    rg_cols = np.flatnonzero(~pt_mask)
    for s, e in zip(starts, ends):
        idx = order[s:e]
        n_day = int(len(idx))
        if min_universe_size is not None and n_day < int(min_universe_size):
            raise ValueError(f"variant_rg_universe_incomplete:day={day_keys[idx[0]]}:rows={n_day}<{int(min_universe_size)}")
        block = arr[idx]
        for j in rg_cols:
            col = block[:, j]
            fin = np.isfinite(col)
            cnt = int(fin.sum())
            if cnt < 5:
                continue
            vals = col[fin]
            if float(vals.min()) == float(vals.max()):
                out[idx[fin], j] = vals
                constant_day_cells += 1
                continue
            ranks = rankdata(vals, method="average")
            u = np.clip((ranks - 0.5) / float(cnt), 1e-4, 1.0 - 1e-4)
            out[idx[fin], j] = ndtri(u).astype(np.float32)
    return out, {"rows": int(arr.shape[0]), "cols": int(arr.shape[1]), "days": int(len(starts)),
                 "constant_day_cells": int(constant_day_cells)}


def daily_rg_28(
    X_28: np.ndarray,
    dates: np.ndarray,
    *,
    channels: Sequence[str] = MASTER_28_CHANNELS,
    min_universe_size: int | None = None,
) -> tuple[np.ndarray, dict[str, Any]]:
    """Run daily cross-sectional Rank-Gauss on the 28 MASTER channels (D1 when merged)."""
    names = [str(c) for c in channels]
    if len(names) != N_CHANNELS:
        raise ValueError(f"master_channel_count_invalid:{len(names)}")
    try:
        from .variant_transforms import daily_rank_gauss
    except ImportError:
        daily_rank_gauss = _fallback_daily_rank_gauss
    out, receipt = daily_rank_gauss(
        X_28,
        dates,
        names,
        passthrough=(),
        min_universe_size=min_universe_size,
    )
    return np.nan_to_num(np.asarray(out, dtype=np.float32), nan=0.0, posinf=0.0, neginf=0.0), receipt


def compute_target(
    y5: np.ndarray,
    dates: np.ndarray,
    markets: np.ndarray,
    *,
    target: str = "5d",
    X_base: np.ndarray | None = None,
    feature_names: Sequence[str] | None = None,
) -> np.ndarray:
    """Return 5d target or D1 OLS-residualized Resid3 target."""
    mode = _validate_target_mode(target)
    y_arr = np.asarray(y5, dtype=np.float32).reshape(-1)
    if mode == "5d":
        return y_arr
    if X_base is None or feature_names is None:
        raise ValueError("master_resid3_requires_base_features")
    try:
        from .variant_transforms import label_resid3
        res, _ = label_resid3(y_arr, X_base, dates, markets, list(feature_names))
        return np.asarray(res, dtype=np.float32)
    except ImportError:
        pass

    # Fallback bit-identical to D1 label_resid3 (OLS on return_5d, l1_return20d, BETA_60 + market|date rank)
    from .target_rank_scope import recompute_global_cross_sectional_rank

    names = [str(c) for c in feature_names]
    idx_map = {n: i for i, n in enumerate(names)}
    missing = [f for f in RESID3_FACTORS if f not in idx_map]
    if missing:
        raise ValueError("master_resid3_factors_missing:" + ",".join(missing))
    F_mat = np.asarray(X_base, dtype=np.float64)[:, [idx_map[f] for f in RESID3_FACTORS]]
    day_keys = np.asarray([str(d)[:10] for d in np.asarray(dates).reshape(-1)])
    mkt_keys = np.asarray([str(m) for m in np.asarray(markets).reshape(-1)])
    resid = np.full(len(y_arr), np.nan, dtype=np.float64)

    order = np.argsort(day_keys, kind="mergesort")
    sd = day_keys[order]
    splits = np.flatnonzero(sd[1:] != sd[:-1]) + 1
    starts = np.concatenate([[0], splits]) if len(day_keys) else np.zeros(0, dtype=np.int64)
    ends = np.concatenate([splits, [len(day_keys)]]) if len(day_keys) else np.zeros(0, dtype=np.int64)

    for s, e in zip(starts, ends):
        idx = order[s:e]
        yb = y_arr[idx].astype(np.float64)
        fb = F_mat[idx]
        ok = np.isfinite(yb)
        if int(ok.sum()) < 20:
            resid[idx[ok]] = yb[ok]
            continue
        f_ok = fb[ok].copy()
        for c in range(f_ok.shape[1]):
            col = f_ok[:, c]
            fin = np.isfinite(col)
            med = float(np.median(col[fin])) if fin.any() else 0.0
            col[~fin] = med
            f_ok[:, c] = col
        X_ols = np.column_stack([np.ones(int(ok.sum()), dtype=np.float64), f_ok])
        beta, *_ = np.linalg.lstsq(X_ols, yb[ok], rcond=None)
        resid[idx[ok]] = yb[ok] - X_ols @ beta

    ranked = recompute_global_cross_sectional_rank(resid, day_keys, mkt_keys)
    return np.asarray(ranked, dtype=np.float32)


# ---------------------------------------------------------------- official mkt16 gate


def mkt16_feature_names() -> list[str]:
    """Canonical 16-dim mkt16 order: 2 base FEATURES131 market cols + 14 sealed mkt16 block cols."""
    from . import market_conditioner as mc
    added, _ = mc.arm_columns("mkt16")
    names = list(MKT16_BASE_MARKET_COLS) + list(added)
    if len(names) != MKT16_DIM:
        raise ValueError(f"master_mkt16_dim_unexpected:{len(names)}")
    return names


def extract_mkt16_by_day(
    dates_vocab: Sequence[str],
    *,
    base_mkt2_by_day: np.ndarray,
    blocks: dict[str, Any] | None = None,
    conditioner: dict[str, Any] | None = None,
) -> tuple[np.ndarray, list[str], dict[str, Any]]:
    """Resolve official 16-dim mkt16 matrix for every date in dates_vocab.

    Uses `market_conditioner.conditioner_for_arm("mkt16", blocks)` and fails closed if any block
    is unavailable, fails SHA256 verification, or leaves any date in dates_vocab uncovered.
    """
    from . import market_conditioner as mc

    days = [str(d)[:10] for d in dates_vocab]
    base2 = np.asarray(base_mkt2_by_day, dtype=np.float32)
    if base2.ndim != 2 or base2.shape != (len(days), 2):
        raise ValueError("master_mkt16_base_mkt2_shape_mismatch")

    if conditioner is None:
        if blocks is None:
            raise ValueError("master_mkt16_blocks_missing")
        conditioner, reason = mc.conditioner_for_arm("mkt16", blocks)
        if reason or conditioner is None:
            raise ValueError(f"master_mkt16_unavailable:{reason}")
    if conditioner.get("arm") != "mkt16":
        raise ValueError("master_mkt16_conditioner_arm_invalid")

    added, _ = mc.arm_columns("mkt16")
    declared = mc._declared()
    block_shas: dict[str, str] = {}
    uncovered_dates: set[str] = set()
    cols_out: list[np.ndarray] = []

    for col_name in added:
        source = declared[col_name]["block"]
        block = (conditioner.get("blocks") or {}).get(source)
        if not isinstance(block, dict):
            raise ValueError(f"master_mkt16_block_missing:{source}")
        if (
            block.get("schema_version") != mc.BLOCK_SCHEMA
            or mc._block_sha(block["columns"], block["values"]) != block.get("block_sha256")
        ):
            raise ValueError(f"master_mkt16_block_checksum_mismatch:{source}")
        block_shas[source] = str(block["block_sha256"])
        pos = block["columns"].index(col_name)
        fill = declared[col_name].get("null_fill", 0.0)
        fill_val = math.nan if fill is None else float(fill)
        vals = np.empty(len(days), dtype=np.float32)
        for i, d in enumerate(days):
            row = block["values"].get(d)
            if row is None:
                uncovered_dates.add(d)
                vals[i] = math.nan
            else:
                v = row[pos]
                vals[i] = np.float32(fill_val if v is None else float(v))
        cols_out.append(vals)

    if uncovered_dates:
        sample = ",".join(sorted(uncovered_dates)[:5])
        raise ValueError(f"master_mkt16_dates_uncovered:{len(uncovered_dates)}/{len(days)}:{sample}")

    mat = np.column_stack([base2, *cols_out]).astype(np.float32)
    names = list(MKT16_BASE_MARKET_COLS) + list(added)
    receipt = {
        "arm": "mkt16",
        "columns": names,
        "days": int(len(days)),
        "block_sha256": block_shas,
        "uncovered_days": 0,
    }
    return mat, names, receipt


def fit_mkt_scaler(mkt_tr: np.ndarray, *, clip: float = 8.0) -> dict[str, Any]:
    arr = np.asarray(mkt_tr, dtype=np.float32)
    if arr.ndim != 2 or arr.shape[0] == 0:
        raise ValueError("master_mkt_scaler_empty")
    with np.errstate(all="ignore"):
        mu = np.nanmean(arr, axis=0).astype(np.float32)
        sd = np.nanstd(arr, axis=0).astype(np.float32)
    mu = np.nan_to_num(mu, nan=0.0, posinf=0.0, neginf=0.0).astype(np.float32)
    sd = np.where(np.isfinite(sd) & (sd > 1e-6), sd, 1.0).astype(np.float32)
    return {
        "method": "zscore_mean_std_clip",
        "clip": float(clip),
        "mean": [float(v) for v in mu.tolist()],
        "std": [float(v) for v in sd.tolist()],
    }


def apply_mkt_scaler(mkt: np.ndarray, scaler: dict[str, Any]) -> np.ndarray:
    arr = np.asarray(mkt, dtype=np.float32)
    mu = np.asarray(scaler["mean"], dtype=np.float32)
    sd = np.asarray(scaler["std"], dtype=np.float32)
    if arr.ndim == 1:
        if arr.shape[0] != mu.shape[0]:
            raise ValueError("master_mkt_scaler_dim_mismatch")
        out = (arr - mu) / sd
    elif arr.ndim == 2:
        if arr.shape[1] != mu.shape[0]:
            raise ValueError("master_mkt_scaler_dim_mismatch")
        out = (arr - mu.reshape(1, -1)) / sd.reshape(1, -1)
    else:
        raise ValueError("master_mkt_scaler_ndim_invalid")
    np.nan_to_num(out, copy=False, nan=0.0, posinf=0.0, neginf=0.0)
    clip = float(scaler.get("clip", 8.0))
    np.clip(out, -clip, clip, out=out)
    return out.astype(np.float32, copy=False)


# ---------------------------------------------------------------- model


def build_model(config: dict[str, Any] | None = None):
    """Build MASTERNet (SPEC §3.7: d_model=64, nhead=4, temporal + spatial Transformer)."""
    torch = _torch()
    nn = torch.nn
    F = torch.nn.functional
    cfg = {**DEFAULT_CONFIG, **(config or {})}
    gate_mode = _validate_gate_mode(cfg.get("gate_mode", "mkt16"))
    use_gate = gate_mode == "mkt16"

    class MASTERNet(nn.Module):
        def __init__(
            self,
            *,
            c_in: int = N_CHANNELS,
            m_dim: int = MKT16_DIM,
            d_model: int = 64,
            nhead: int = 4,
            seq_len: int = SEQ_LEN,
            dropout: float = 0.2,
            use_gate: bool = True,
        ):
            super().__init__()
            self.c_in = int(c_in)
            self.m_dim = int(m_dim)
            self.d_model = int(d_model)
            self.seq_len = int(seq_len)
            self.use_gate = bool(use_gate)
            if self.use_gate:
                self.market_gate = nn.Sequential(
                    nn.Linear(self.m_dim, self.d_model),
                    nn.SiLU(),
                    nn.Linear(self.d_model, self.c_in),
                )
            else:
                self.market_gate = None
            self.in_proj = nn.Linear(self.c_in, self.d_model)
            self.pos_emb = nn.Parameter(torch.randn(1, self.seq_len, self.d_model) * 0.02)
            t_layer = nn.TransformerEncoderLayer(
                d_model=self.d_model,
                nhead=int(nhead),
                dim_feedforward=self.d_model * 2,
                dropout=float(dropout),
                activation="gelu",
                batch_first=True,
                norm_first=True,
            )
            self.t_enc = nn.TransformerEncoder(t_layer, num_layers=1, enable_nested_tensor=False)
            self.t_attn = nn.Sequential(
                nn.Linear(self.d_model, self.d_model // 2),
                nn.Tanh(),
                nn.Linear(self.d_model // 2, 1),
            )
            s_layer = nn.TransformerEncoderLayer(
                d_model=self.d_model,
                nhead=int(nhead),
                dim_feedforward=self.d_model * 2,
                dropout=float(dropout),
                activation="gelu",
                batch_first=True,
                norm_first=True,
            )
            self.s_enc = nn.TransformerEncoder(s_layer, num_layers=1, enable_nested_tensor=False)
            self.head = nn.Sequential(
                nn.LayerNorm(self.d_model),
                nn.Dropout(float(dropout)),
                nn.Linear(self.d_model, 1),
            )

        def forward(self, x_seq, m_vec=None):
            # x_seq: (N_stocks, T, C)
            if self.use_gate:
                if m_vec is None:
                    raise ValueError("master_mkt16_vector_required_for_gated_model")
                gate = 2.0 * torch.sigmoid(self.market_gate(m_vec))  # (C,) centered around 1.0
                x_in = x_seq * gate.view(1, 1, -1)
            else:
                # "none" config: channel gate fixed strictly to 1.0
                x_in = x_seq
            h = self.in_proj(x_in) + self.pos_emb
            h = self.t_enc(h)  # (N, T, D)
            w = F.softmax(self.t_attn(h), dim=1)  # (N, T, 1)
            h_stock = (h * w).sum(dim=1)  # (N, D)
            h_cross = self.s_enc(h_stock.unsqueeze(0)).squeeze(0)  # (N, D)
            return self.head(h_cross).squeeze(-1)

    return MASTERNet(
        c_in=int(cfg["c_in"]),
        m_dim=int(cfg["m_dim"]),
        d_model=int(cfg["d_model"]),
        nhead=int(cfg["nhead"]),
        seq_len=int(cfg["seq_len"]),
        dropout=float(cfg["dropout"]),
        use_gate=use_gate,
    )


# ---------------------------------------------------------------- panel & split helpers


def build_panel(
    X_rg_28: np.ndarray,
    row_day_idx: np.ndarray,
    row_sym_idx: np.ndarray,
    *,
    n_days: int,
    n_syms: int,
) -> np.ndarray:
    """Assemble dense [n_days, n_syms, 28] float32 panel (missing/unlisted = 0.0)."""
    arr = np.asarray(X_rg_28, dtype=np.float32)
    if arr.ndim != 2 or arr.shape[1] != N_CHANNELS:
        raise ValueError("master_panel_input_shape_invalid")
    panel = np.zeros((int(n_days), int(n_syms), N_CHANNELS), dtype=np.float32)
    panel[np.asarray(row_day_idx, dtype=np.int64), np.asarray(row_sym_idx, dtype=np.int64), :] = np.nan_to_num(
        arr, nan=0.0, posinf=0.0, neginf=0.0
    )
    return panel


def slice_day_windows(panel_t, day_i: int, sym_t, *, seq_len: int = SEQ_LEN):
    """Gather causal (N_stocks, seq_len, C) windows ending on day_i with 0-padding before t=0."""
    torch = _torch()
    offsets = torch.arange(-(int(seq_len) - 1), 1, device=panel_t.device)
    t_grid = int(day_i) + offsets
    valid = (t_grid >= 0).float().view(1, int(seq_len), 1)
    t_clamped = t_grid.clamp(min=0)
    return panel_t[t_clamped][:, sym_t, :].permute(1, 0, 2) * valid


def _group_rows_by_day(row_day_idx: np.ndarray) -> dict[int, np.ndarray]:
    arr = np.asarray(row_day_idx, dtype=np.int64)
    order = np.argsort(arr, kind="mergesort")
    sd = arr[order]
    splits = np.flatnonzero(sd[1:] != sd[:-1]) + 1
    starts = np.concatenate([[0], splits]) if len(sd) else np.zeros(0, dtype=np.int64)
    ends = np.concatenate([splits, [len(sd)]]) if len(sd) else np.zeros(0, dtype=np.int64)
    return {int(arr[order[s]]): order[s:e] for s, e in zip(starts, ends)}


def fold_inner_valid_days(
    dates_vocab: Sequence[str],
    row_day_idx: np.ndarray,
    label_known: np.ndarray,
    train_idx: np.ndarray,
    *,
    valid_fraction: float = FOLD_VALID_FRACTION,
) -> tuple[list[int], list[int], dict[str, Any]]:
    """Purged 80/20 split by trading day: every row on an inner day has label_known < valid_start."""
    vocab = [str(d)[:10] for d in dates_vocab]
    lkd = np.asarray([str(x)[:10] for x in label_known])
    tr_idx = np.sort(np.asarray(train_idx, dtype=np.int64))
    tr_days = sorted({int(d) for d in np.asarray(row_day_idx)[tr_idx].tolist()})
    if len(tr_days) < 2:
        raise ValueError("master_fold_train_days_insufficient")
    cut = int(len(tr_days) * (1.0 - float(valid_fraction)))
    cut = min(max(cut, 1), len(tr_days) - 1)
    v_day = tr_days[cut]
    valid_start = vocab[v_day]

    day_to_tr: dict[int, list[int]] = {}
    for r in tr_idx.tolist():
        day_to_tr.setdefault(int(row_day_idx[r]), []).append(r)

    in_days = [
        d for d in tr_days[:cut]
        if max(lkd[day_to_tr[d]].tolist()) < valid_start
    ]
    va_days = list(tr_days[cut:])
    if not in_days or not va_days:
        raise ValueError("master_fold_inner_or_valid_empty")
    inner_lkd_max = max(max(lkd[day_to_tr[d]].tolist()) for d in in_days)
    if not (inner_lkd_max < valid_start):
        raise ValueError("master_fold_inner_label_leaks_into_valid")
    return in_days, va_days, {
        "method": "train_days_last_20pct_valid_inner_label_known_before_valid_start",
        "valid_start": valid_start,
        "inner_days": int(len(in_days)),
        "valid_days": int(len(va_days)),
        "inner_label_known_max": str(inner_lkd_max),
        "purged_days": int(len(tr_days) - len(in_days) - len(va_days)),
    }


def _resolve_device(device=None):
    torch = _torch()
    if device is not None:
        return torch.device(device)
    return torch.device("cpu")


def _arch_config(cfg: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": "master_transformer",
        "c_in": int(cfg["c_in"]),
        "m_dim": int(cfg["m_dim"]),
        "d_model": int(cfg["d_model"]),
        "nhead": int(cfg["nhead"]),
        "seq_len": int(cfg["seq_len"]),
        "dropout": float(cfg["dropout"]),
        "gate_mode": _validate_gate_mode(cfg["gate_mode"]),
        "target": _validate_target_mode(cfg["target"]),
    }


def _validate_mkt16_coverage(mkt16_by_day: np.ndarray | None, required_days: Sequence[int], *, dates_vocab: Sequence[str]) -> np.ndarray:
    if mkt16_by_day is None:
        raise ValueError("master_mkt16_by_day_required")
    arr = np.asarray(mkt16_by_day, dtype=np.float32)
    if arr.ndim != 2 or arr.shape[1] != MKT16_DIM:
        raise ValueError("master_mkt16_shape_invalid")
    bad_days = []
    for d in required_days:
        if d < 0 or d >= arr.shape[0] or not np.isfinite(arr[d]).any():
            bad_days.append(str(dates_vocab[d]) if 0 <= d < len(dates_vocab) else str(d))
    if bad_days:
        raise ValueError(f"master_mkt16_dates_uncovered:{len(bad_days)}:{','.join(bad_days[:5])}")
    return arr


# ---------------------------------------------------------------- training (fold & full-fit)


def _train_single_seed(
    panel_t,
    day_cache: dict[int, tuple[np.ndarray, Any, Any]],
    in_days_ok: list[int],
    mkt_norm_t,
    *,
    seed: int,
    cfg: dict[str, Any],
    device,
    use_gate: bool,
    va_days_ok: list[int] | None = None,
    y_all: np.ndarray | None = None,
    fixed_epochs: int | None = None,
    log: Callable[[dict[str, Any]], None] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    from scipy.stats import spearmanr

    torch = _torch()
    F = torch.nn.functional

    torch.manual_seed(int(seed))
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(int(seed))
    rng = np.random.default_rng(int(seed))

    seq_len = int(cfg["seq_len"])
    mse_w = float(cfg["mse_weight"])
    grad_clip = float(cfg["grad_clip"])

    model = build_model(cfg).to(device)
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
            for d in rng.permutation(in_days_ok):
                _, s_t, y_t = day_cache[int(d)]
                x_seq = slice_day_windows(panel_t, int(d), s_t, seq_len=seq_len)
                m_vec = mkt_norm_t[int(d)] if use_gate else None
                opt.zero_grad(set_to_none=True)
                pred = model(x_seq, m_vec)
                pc = pred - pred.mean()
                yc = y_t - y_t.mean()
                corr = (pc * yc).sum() / torch.sqrt((pc ** 2).sum() * (yc ** 2).sum() + 1e-8)
                loss = (1.0 - corr) + mse_w * F.mse_loss(pred, y_t)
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
        assert va_days_ok is not None and y_all is not None
        max_epochs = int(cfg["max_epochs"])
        patience = int(cfg["early_stop"])
        min_delta = float(cfg["early_stop_min_delta"])

        best_ic = -float("inf")
        best_state = None
        best_ep = 0
        bad = 0
        stop_reason = "max_epochs"

        for ep in range(max_epochs):
            model.train()
            losses = []
            for d in rng.permutation(in_days_ok):
                _, s_t, y_t = day_cache[int(d)]
                x_seq = slice_day_windows(panel_t, int(d), s_t, seq_len=seq_len)
                m_vec = mkt_norm_t[int(d)] if use_gate else None
                opt.zero_grad(set_to_none=True)
                pred = model(x_seq, m_vec)
                pc = pred - pred.mean()
                yc = y_t - y_t.mean()
                corr = (pc * yc).sum() / torch.sqrt((pc ** 2).sum() * (yc ** 2).sum() + 1e-8)
                loss = (1.0 - corr) + mse_w * F.mse_loss(pred, y_t)
                loss.backward()
                torch.nn.utils.clip_grad_norm_(model.parameters(), grad_clip)
                opt.step()
                losses.append(float(loss.item()))

            model.eval()
            va_ics: list[float] = []
            with torch.no_grad():
                for d in va_days_ok:
                    ridx_ok, s_t, _ = day_cache[int(d)]
                    x_seq = slice_day_windows(panel_t, int(d), s_t, seq_len=seq_len)
                    m_vec = mkt_norm_t[int(d)] if use_gate else None
                    p = model(x_seq, m_vec).float().cpu().numpy()
                    r = float(spearmanr(p, y_all[ridx_ok]).statistic)
                    if math.isfinite(r):
                        va_ics.append(r)
            val_ic = float(np.mean(va_ics)) if va_ics else -1.0
            if val_ic > best_ic + min_delta or best_state is None:
                best_ic = val_ic
                best_ep = int(ep)
                best_state = {k: v.detach().cpu().clone() for k, v in model.state_dict().items()}
                bad = 0
            else:
                bad += 1

            rec = {"epoch": int(ep), "train_loss": round(float(np.mean(losses)), 6), "valid_daily_ic": round(val_ic, 6)}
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
            "best_valid_daily_ic": float(best_ic),
            "stop_reason": stop_reason,
            "history": history,
        }

    state_cpu = {str(k): v.detach().cpu().contiguous() for k, v in model.state_dict().items()}
    return {"seed": int(seed), "state_dict": state_cpu}, report


def _build_day_cache(
    day_to_rows: dict[int, np.ndarray],
    days: Sequence[int],
    row_sym_idx: np.ndarray,
    y_all: np.ndarray,
    *,
    min_stocks_per_day: int,
    device,
) -> dict[int, tuple[np.ndarray, Any, Any]]:
    torch = _torch()
    cache: dict[int, tuple[np.ndarray, Any, Any]] = {}
    for d in days:
        ridx = day_to_rows.get(int(d))
        if ridx is None or len(ridx) == 0:
            continue
        yy = y_all[ridx]
        ok = np.isfinite(yy)
        if int(ok.sum()) < int(min_stocks_per_day):
            continue
        ridx_ok = ridx[ok]
        yy_ok = yy[ok].astype(np.float32)
        yy_n = (yy_ok - float(yy_ok.mean())) / max(float(yy_ok.std()), 1e-6)
        s_t = torch.from_numpy(np.ascontiguousarray(row_sym_idx[ridx_ok], dtype=np.int64)).long().to(device)
        y_t = torch.from_numpy(np.ascontiguousarray(yy_n, dtype=np.float32)).to(device)
        cache[int(d)] = (ridx_ok, s_t, y_t)
    return cache


def train_fold(
    panel: np.ndarray,
    row_day_idx: np.ndarray,
    row_sym_idx: np.ndarray,
    y_all: np.ndarray,
    dates_vocab: Sequence[str],
    label_known: np.ndarray,
    train_idx: np.ndarray,
    *,
    mkt16_by_day: np.ndarray | None = None,
    window_id: int = 0,
    config: dict[str, Any] | None = None,
    device=None,
    log: Callable[[dict[str, Any]], None] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Train a 3-seed early-stopped MASTER fold bundle."""
    torch = _torch()
    cfg = {**DEFAULT_CONFIG, **(config or {})}
    gate_mode = _validate_gate_mode(cfg["gate_mode"])
    target_mode = _validate_target_mode(cfg["target"])
    use_gate = gate_mode == "mkt16"

    y_arr = np.asarray(y_all, dtype=np.float32).reshape(-1)
    tr_idx = np.sort(np.asarray(train_idx, dtype=np.int64))
    tr_idx = tr_idx[np.isfinite(y_arr[tr_idx])]
    in_days, va_days, iv_meta = fold_inner_valid_days(
        dates_vocab, row_day_idx, label_known, tr_idx, valid_fraction=float(cfg["inner_valid_fraction"])
    )
    tr_days = sorted({int(d) for d in np.asarray(row_day_idx)[tr_idx].tolist()})

    dev = _resolve_device(device)
    panel_t = torch.from_numpy(np.ascontiguousarray(panel, dtype=np.float32)).to(dev)

    mkt_scaler = None
    mkt_norm_t = None
    if use_gate:
        mkt_arr = _validate_mkt16_coverage(mkt16_by_day, tr_days, dates_vocab=dates_vocab)
        mkt_scaler = fit_mkt_scaler(mkt_arr[tr_days], clip=float(cfg["mkt_clip"]))
        mkt_norm_t = torch.from_numpy(apply_mkt_scaler(mkt_arr, mkt_scaler)).to(dev)

    day_to_rows = _group_rows_by_day(row_day_idx)
    day_cache = _build_day_cache(
        day_to_rows,
        sorted(set(in_days) | set(va_days)),
        row_sym_idx,
        y_arr,
        min_stocks_per_day=int(cfg["min_stocks_per_day"]),
        device=dev,
    )
    in_days_ok = [d for d in in_days if d in day_cache]
    va_days_ok = [d for d in va_days if d in day_cache]
    if not in_days_ok or not va_days_ok:
        raise ValueError("master_fold_usable_days_empty")

    n_seeds = int(cfg["n_seeds"])
    if n_seeds < 1:
        raise ValueError("master_n_seeds_invalid")

    seeds_payload: list[dict[str, Any]] = []
    seed_reports: list[dict[str, Any]] = []
    for k in range(n_seeds):
        sd = seed_for(window_id, k)
        sp, rep = _train_single_seed(
            panel_t,
            day_cache,
            in_days_ok,
            mkt_norm_t,
            seed=sd,
            cfg=cfg,
            device=dev,
            use_gate=use_gate,
            va_days_ok=va_days_ok,
            y_all=y_arr,
            fixed_epochs=None,
            log=log,
        )
        sp["seed_k"] = int(k)
        rep["seed_k"] = int(k)
        seeds_payload.append(sp)
        seed_reports.append(rep)

    best_epochs_trained = [int(r["best_epochs_trained"]) for r in seed_reports]
    fit_report = {
        "mode": "fold",
        "window_id": int(window_id),
        "gate_mode": gate_mode,
        "target": target_mode,
        "n_seeds": int(n_seeds),
        "seed_reports": seed_reports,
        "best_epochs_trained_per_seed": best_epochs_trained,
        "median_best_epochs_trained": median_full_fit_epochs(best_epochs_trained),
        "early_stop_split": iv_meta,
    }
    bundle = {
        "schema_version": ARTIFACT_SCHEMA,
        "model_name": MODEL_NAME,
        "input_contract_version": INPUT_CONTRACT_VERSION,
        "channels": list(MASTER_28_CHANNELS),
        "gate_mode": gate_mode,
        "target": target_mode,
        "mkt16_columns": mkt16_feature_names() if use_gate else [],
        "architecture": _arch_config(cfg),
        "mkt_scaler": mkt_scaler,
        "seeds": seeds_payload,
    }
    return bundle, fit_report


def train_full(
    panel: np.ndarray,
    row_day_idx: np.ndarray,
    row_sym_idx: np.ndarray,
    y_all: np.ndarray,
    dates_vocab: Sequence[str],
    train_idx: np.ndarray,
    *,
    mkt16_by_day: np.ndarray | None = None,
    full_fit_epochs: int | None = None,
    fold_early_stop_epochs: Sequence[int] | None = None,
    window_id: int = 0,
    config: dict[str, Any] | None = None,
    device=None,
    log: Callable[[dict[str, Any]], None] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Deployment full-fit: fixed epochs = median of 7-fold early-stop epochs, 3 seeds averaged."""
    torch = _torch()
    cfg = {**DEFAULT_CONFIG, **(config or {})}
    gate_mode = _validate_gate_mode(cfg["gate_mode"])
    target_mode = _validate_target_mode(cfg["target"])
    use_gate = gate_mode == "mkt16"
    epochs = _resolve_full_fit_epochs(
        full_fit_epochs=full_fit_epochs,
        fold_early_stop_epochs=fold_early_stop_epochs,
        cfg=cfg,
    )

    y_arr = np.asarray(y_all, dtype=np.float32).reshape(-1)
    tr_idx = np.sort(np.asarray(train_idx, dtype=np.int64))
    tr_idx = tr_idx[np.isfinite(y_arr[tr_idx])]
    tr_days = sorted({int(d) for d in np.asarray(row_day_idx)[tr_idx].tolist()})
    if not tr_days:
        raise ValueError("master_full_fit_days_empty")

    dev = _resolve_device(device)
    panel_t = torch.from_numpy(np.ascontiguousarray(panel, dtype=np.float32)).to(dev)

    mkt_scaler = None
    mkt_norm_t = None
    if use_gate:
        mkt_arr = _validate_mkt16_coverage(mkt16_by_day, tr_days, dates_vocab=dates_vocab)
        mkt_scaler = fit_mkt_scaler(mkt_arr[tr_days], clip=float(cfg["mkt_clip"]))
        mkt_norm_t = torch.from_numpy(apply_mkt_scaler(mkt_arr, mkt_scaler)).to(dev)

    day_to_rows = _group_rows_by_day(row_day_idx)
    day_cache = _build_day_cache(
        day_to_rows,
        tr_days,
        row_sym_idx,
        y_arr,
        min_stocks_per_day=int(cfg["min_stocks_per_day"]),
        device=dev,
    )
    tr_days_ok = [d for d in tr_days if d in day_cache]
    if not tr_days_ok:
        raise ValueError("master_full_fit_usable_days_empty")

    n_seeds = int(cfg["n_seeds"])
    if n_seeds < 1:
        raise ValueError("master_n_seeds_invalid")

    seeds_payload: list[dict[str, Any]] = []
    seed_reports: list[dict[str, Any]] = []
    for k in range(n_seeds):
        sd = seed_for(window_id, k)
        sp, rep = _train_single_seed(
            panel_t,
            day_cache,
            tr_days_ok,
            mkt_norm_t,
            seed=sd,
            cfg=cfg,
            device=dev,
            use_gate=use_gate,
            fixed_epochs=epochs,
            log=log,
        )
        sp["seed_k"] = int(k)
        rep["seed_k"] = int(k)
        seeds_payload.append(sp)
        seed_reports.append(rep)

    fit_report = {
        "mode": "full_fit",
        "window_id": int(window_id),
        "gate_mode": gate_mode,
        "target": target_mode,
        "n_seeds": int(n_seeds),
        "full_fit_epochs": int(epochs),
        "fold_early_stop_epochs": [int(v) for v in fold_early_stop_epochs] if fold_early_stop_epochs is not None else None,
        "stop_reason": "fixed_epochs",
        "seed_reports": seed_reports,
    }
    bundle = {
        "schema_version": ARTIFACT_SCHEMA,
        "model_name": MODEL_NAME,
        "input_contract_version": INPUT_CONTRACT_VERSION,
        "channels": list(MASTER_28_CHANNELS),
        "gate_mode": gate_mode,
        "target": target_mode,
        "mkt16_columns": mkt16_feature_names() if use_gate else [],
        "architecture": _arch_config(cfg),
        "mkt_scaler": mkt_scaler,
        "seeds": seeds_payload,
    }
    return bundle, fit_report


# ---------------------------------------------------------------- artifact I/O (weights_only=True)


def _sanitize_weights_only(obj: Any) -> Any:
    torch = _torch()
    if obj is None or isinstance(obj, (bool, int, float, str)):
        return obj
    if isinstance(obj, torch.Tensor):
        return obj.detach().cpu().contiguous()
    if isinstance(obj, np.generic):
        return obj.item()
    if isinstance(obj, np.ndarray):
        raise TypeError("master_artifact_numpy_ndarray_forbidden")
    if isinstance(obj, dict):
        return {str(k): _sanitize_weights_only(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_sanitize_weights_only(v) for v in obj]
    raise TypeError(f"master_artifact_unsupported_type:{type(obj).__name__}")


def serialize_artifact(bundle: dict[str, Any], metadata: dict[str, Any] | None = None) -> tuple[bytes, str]:
    """Serialize MASTER bundle into pure weights_only=True `.pt` bytes + sha256 checksum."""
    torch = _torch()
    if bundle.get("schema_version") != ARTIFACT_SCHEMA:
        raise ValueError("master_artifact_schema_invalid")
    seeds = bundle.get("seeds") or []
    if not seeds:
        raise ValueError("master_artifact_seeds_empty")
    payload = _sanitize_weights_only({
        "schema_version": ARTIFACT_SCHEMA,
        "model_name": MODEL_NAME,
        "input_contract_version": INPUT_CONTRACT_VERSION,
        "channels": list(bundle["channels"]),
        "gate_mode": str(bundle["gate_mode"]),
        "target": str(bundle["target"]),
        "mkt16_columns": list(bundle.get("mkt16_columns") or []),
        "architecture": dict(bundle["architecture"]),
        "mkt_scaler": bundle.get("mkt_scaler"),
        "seeds": seeds,
        "metadata": dict(metadata or {}),
    })
    buf = io.BytesIO()
    torch.save(payload, buf)
    raw = buf.getvalue()
    checksum = "sha256:" + hashlib.sha256(raw).hexdigest()
    return raw, checksum


def load_artifact_bytes(raw: bytes, *, expected_checksum: str | None = None) -> dict[str, Any]:
    """Load `.pt` artifact strictly via `torch.load(..., weights_only=True)`."""
    torch = _torch()
    actual = "sha256:" + hashlib.sha256(raw).hexdigest()
    if expected_checksum is not None:
        exp = str(expected_checksum).strip().lower()
        if not exp.startswith("sha256:"):
            exp = "sha256:" + exp
        if actual != exp:
            raise ValueError("master_artifact_checksum_mismatch")
    blob = torch.load(io.BytesIO(raw), map_location="cpu", weights_only=True)
    if not isinstance(blob, dict) or blob.get("schema_version") != ARTIFACT_SCHEMA:
        raise ValueError("master_artifact_schema_invalid")
    if list(blob.get("channels") or []) != list(MASTER_28_CHANNELS):
        raise ValueError("master_artifact_channels_invalid")
    gate_mode = _validate_gate_mode(blob.get("gate_mode", ""))
    if gate_mode == "mkt16" and not isinstance(blob.get("mkt_scaler"), dict):
        raise ValueError("master_artifact_mkt_scaler_missing")
    seeds = blob.get("seeds") or []
    if not seeds or any(not isinstance(s.get("state_dict"), dict) for s in seeds):
        raise ValueError("master_artifact_seeds_invalid")
    return blob


# ---------------------------------------------------------------- inference (fold & serving)


def predict_day_windows(
    bundle: dict[str, Any],
    x_seq: np.ndarray,
    *,
    mkt16_vec: np.ndarray | None = None,
    device=None,
    return_per_seed: bool = False,
) -> np.ndarray | tuple[np.ndarray, list[np.ndarray]]:
    """Score one trading day's cross-sectional universe (N_stocks, T=20, C=28) across all seeds."""
    torch = _torch()
    arr = np.asarray(x_seq, dtype=np.float32)
    arch = bundle["architecture"]
    seq_len = int(arch["seq_len"])
    c_in = int(arch["c_in"])
    if arr.ndim != 3 or arr.shape[1] != seq_len or arr.shape[2] != c_in:
        raise ValueError("master_predict_window_shape_invalid")
    if arr.shape[0] == 0:
        empty = np.zeros(0, dtype=np.float64)
        return (empty, [empty for _ in bundle["seeds"]]) if return_per_seed else empty

    dev = _resolve_device(device)
    gate_mode = _validate_gate_mode(bundle["gate_mode"])
    x_t = torch.from_numpy(np.ascontiguousarray(arr, dtype=np.float32)).to(dev)
    if gate_mode == "mkt16":
        if mkt16_vec is None:
            raise ValueError("master_mkt16_dates_uncovered:missing_signal_day_vector")
        m_arr = np.asarray(mkt16_vec, dtype=np.float32).reshape(-1)
        if m_arr.shape != (MKT16_DIM,) or not np.isfinite(m_arr).any():
            raise ValueError("master_mkt16_dates_uncovered:invalid_signal_day_vector")
        m_norm = apply_mkt_scaler(m_arr, bundle["mkt_scaler"])
        m_t = torch.from_numpy(m_norm).to(dev)
    else:
        m_t = None

    per_seed: list[np.ndarray] = []
    with torch.no_grad():
        for entry in bundle["seeds"]:
            model = build_model(arch).to(dev)
            model.load_state_dict(entry["state_dict"], strict=True)
            model.eval()
            p = model(x_t, m_t).float().cpu().numpy().astype(np.float64)
            per_seed.append(p)
    avg = np.mean(np.stack(per_seed, axis=0), axis=0)
    if return_per_seed:
        return avg, per_seed
    return avg


def predict_panel_days(
    bundle: dict[str, Any],
    panel: np.ndarray,
    row_day_idx: np.ndarray,
    row_sym_idx: np.ndarray,
    test_idx: np.ndarray,
    *,
    dates_vocab: Sequence[str],
    mkt16_by_day: np.ndarray | None = None,
    device=None,
) -> tuple[np.ndarray, np.ndarray]:
    """Predict all rows in test_idx grouped by trading day (returns sorted_idx, scores)."""
    torch = _torch()
    te_idx = np.sort(np.asarray(test_idx, dtype=np.int64))
    te_days = sorted({int(d) for d in np.asarray(row_day_idx)[te_idx].tolist()})
    gate_mode = _validate_gate_mode(bundle["gate_mode"])
    mkt_arr = None
    if gate_mode == "mkt16":
        mkt_arr = _validate_mkt16_coverage(mkt16_by_day, te_days, dates_vocab=dates_vocab)

    dev = _resolve_device(device)
    panel_t = torch.from_numpy(np.ascontiguousarray(panel, dtype=np.float32)).to(dev)
    seq_len = int(bundle["architecture"]["seq_len"])
    day_to_te: dict[int, list[int]] = {}
    for r in te_idx.tolist():
        day_to_te.setdefault(int(row_day_idx[r]), []).append(r)

    out_idx: list[np.ndarray] = []
    out_preds: list[np.ndarray] = []
    for d in te_days:
        ridx = np.asarray(day_to_te[d], dtype=np.int64)
        s_t = torch.from_numpy(np.ascontiguousarray(row_sym_idx[ridx], dtype=np.int64)).long().to(dev)
        x_seq = slice_day_windows(panel_t, d, s_t, seq_len=seq_len).cpu().numpy()
        m_vec = mkt_arr[d] if mkt_arr is not None else None
        preds = predict_day_windows(bundle, x_seq, mkt16_vec=m_vec, device=dev)
        out_idx.append(ridx)
        out_preds.append(preds)
    if not out_idx:
        return np.zeros(0, dtype=np.int64), np.zeros(0, dtype=np.float64)
    return np.concatenate(out_idx), np.concatenate(out_preds)


# ---------------------------------------------------------------- serving 20-session history reader


def build_serving_window_from_rows(
    X_rows: np.ndarray,
    row_dates: Sequence[str],
    row_symbols: Sequence[str],
    feature_names: Sequence[str],
    *,
    signal_date: str,
    target_symbols: Sequence[str] | None = None,
    seq_len: int = SEQ_LEN,
    min_universe_size: int | None = None,
) -> dict[str, Any]:
    """Build serving (N_signal, seq_len=20, 28) window strictly from historical feature rows.

    Fails closed raising `ValueError("master_feature_history_incomplete:...")` whenever:
    - signal_date is absent from row_dates,
    - fewer than `seq_len` (20) distinct trading sessions <= signal_date exist,
    - any of MASTER_28_CHANNELS (or base market columns) is missing,
    - any session has fewer than `min_universe_size` rows (or 0 rows),
    - duplicate (date, symbol) rows exist within the 20-session window,
    - any requested target_symbol is absent on signal_date.
    """
    sig_day = str(signal_date)[:10]
    names = [str(n) for n in feature_names]
    idx_map = {n: i for i, n in enumerate(names)}
    missing_ch = [c for c in MASTER_28_CHANNELS if c not in idx_map]
    if missing_ch:
        raise ValueError("master_feature_history_incomplete:channels_missing:" + ",".join(missing_ch[:8]))

    arr = np.asarray(X_rows, dtype=np.float32)
    dates_arr = np.asarray([str(d)[:10] for d in row_dates])
    syms_arr = np.asarray([str(s) for s in row_symbols])
    if arr.ndim != 2 or arr.shape[1] != len(names) or len(dates_arr) != arr.shape[0] or len(syms_arr) != arr.shape[0]:
        raise ValueError("master_feature_history_incomplete:row_shape_mismatch")

    elig = dates_arr <= sig_day
    avail_days = sorted(set(dates_arr[elig].tolist()))
    if sig_day not in avail_days:
        raise ValueError(f"master_feature_history_incomplete:signal_date_missing:{sig_day}")
    if len(avail_days) < int(seq_len):
        raise ValueError(f"master_feature_history_incomplete:sessions={len(avail_days)}<{int(seq_len)}")

    window_days = avail_days[-int(seq_len) :]
    win_set = set(window_days)
    win_mask = np.asarray([d in win_set for d in dates_arr.tolist()], dtype=bool)
    win_dates = dates_arr[win_mask]
    win_syms = syms_arr[win_mask]
    win_X = arr[win_mask]

    # Per-session completeness and duplicate check
    day_to_i = {d: i for i, d in enumerate(window_days)}
    seen_pairs: set[tuple[str, str]] = set()
    per_day_counts: dict[str, int] = {d: 0 for d in window_days}
    for d, s in zip(win_dates.tolist(), win_syms.tolist()):
        pair = (d, s)
        if pair in seen_pairs:
            raise ValueError(f"master_feature_history_incomplete:duplicate_row:{d}:{s}")
        seen_pairs.add(pair)
        per_day_counts[d] += 1

    min_req = int(min_universe_size) if min_universe_size is not None else 1
    for d in window_days:
        if per_day_counts[d] < min_req:
            raise ValueError(f"master_feature_history_incomplete:session_rows={per_day_counts[d]}<{min_req}:day={d}")

    ch_idx = [idx_map[c] for c in MASTER_28_CHANNELS]
    X_28_rg, rg_receipt = daily_rg_28(win_X[:, ch_idx], win_dates, min_universe_size=min_universe_size)

    # Extract signal-day base market cols (us_sentiment_score, advance_ratio) if present
    base_mkt2 = None
    if all(c in idx_map for c in MKT16_BASE_MARKET_COLS):
        sig_mask = win_dates == sig_day
        sig_X = win_X[sig_mask]
        b0 = sig_X[:, idx_map[MKT16_BASE_MARKET_COLS[0]]]
        b1 = sig_X[:, idx_map[MKT16_BASE_MARKET_COLS[1]]]
        v0 = float(np.nanmedian(b0[np.isfinite(b0)])) if np.isfinite(b0).any() else math.nan
        v1 = float(np.nanmedian(b1[np.isfinite(b1)])) if np.isfinite(b1).any() else math.nan
        base_mkt2 = np.asarray([v0, v1], dtype=np.float32)

    all_syms = sorted(set(win_syms.tolist()))
    sym_to_i = {s: i for i, s in enumerate(all_syms)}
    r_di = np.asarray([day_to_i[d] for d in win_dates.tolist()], dtype=np.int64)
    r_si = np.asarray([sym_to_i[s] for s in win_syms.tolist()], dtype=np.int64)
    panel = build_panel(X_28_rg, r_di, r_si, n_days=int(seq_len), n_syms=len(all_syms))

    sig_present = sorted(set(win_syms[win_dates == sig_day].tolist()))
    if target_symbols is not None:
        ordered_syms = [str(s) for s in target_symbols]
        missing_syms = [s for s in ordered_syms if s not in set(sig_present)]
        if missing_syms:
            raise ValueError(
                f"master_feature_history_incomplete:signal_symbols_missing:{len(missing_syms)}:{','.join(missing_syms[:5])}"
            )
    else:
        ordered_syms = sig_present

    sym_indices = np.asarray([sym_to_i[s] for s in ordered_syms], dtype=np.int64)
    # panel is [seq_len, n_syms, 28] -> x_seq is [N_signal, seq_len, 28]
    x_seq = np.ascontiguousarray(panel[:, sym_indices, :].transpose(1, 0, 2), dtype=np.float32)
    return {
        "signal_date": sig_day,
        "window_days": window_days,
        "symbols": ordered_syms,
        "x_seq": x_seq,
        "base_mkt2": base_mkt2,
        "receipt": {
            "signal_date": sig_day,
            "sessions": int(len(window_days)),
            "window_start": window_days[0],
            "window_end": window_days[-1],
            "signal_universe": int(len(ordered_syms)),
            "min_session_rows": int(min(per_day_counts.values())),
            "rg_receipt": rg_receipt,
        },
    }


def read_serving_feature_history(
    bucket,
    source: dict[str, Any],
    *,
    signal_date: str,
    target_symbols: Sequence[str] | None = None,
    seq_len: int = SEQ_LEN,
    min_universe_size: int | None = None,
) -> dict[str, Any]:
    """Read the last `seq_len` (20) sessions from sealed oof_forward_prep_v2 shards in GCS.

    Uses the exact same GCS paths and SHA256 verification as `r33_prep_rows.load_view` and
    `timexer_inference.feature_receipt`. Fails closed with `master_feature_history_incomplete`.
    """
    from .formal_feature_contract import LEGACY_SEMANTIC
    from .timexer_inference import feature_receipt

    sig_day = str(signal_date)[:10]
    receipt = feature_receipt(
        bucket,
        source,
        sig_day,
        expected_semantic=source.get("feature_semantic_version", LEGACY_SEMANTIC),
    )
    prefix = str(source["source_gcs_prefix"]).rstrip("/")
    checksums = receipt["output_checksums"]
    names_raw = bucket.blob(receipt["feature_names_path"]).download_as_bytes()
    if receipt["feature_names_path"] in checksums and hashlib.sha256(names_raw).hexdigest() != checksums[receipt["feature_names_path"]]:
        raise ValueError("master_feature_history_incomplete:feature_names_checksum_mismatch")
    names = [str(n) for n in json.loads(names_raw)]
    idx_map = {n: i for i, n in enumerate(names)}
    needed_cols = list(MASTER_28_CHANNELS) + [c for c in MKT16_BASE_MARKET_COLS if c in idx_map]
    missing_ch = [c for c in MASTER_28_CHANNELS if c not in idx_map]
    if missing_ch:
        raise ValueError("master_feature_history_incomplete:channels_missing:" + ",".join(missing_ch[:8]))
    keep_idx = [idx_map[c] for c in needed_cols]

    # Single streaming pass keeping only rows in the trailing `seq_len` sessions <= sig_day
    all_dates_seen: set[str] = set()
    kept_chunks: list[tuple[np.ndarray, np.ndarray, np.ndarray]] = []
    for i in range(int(receipt["batch_count"])):
        path = f"{prefix}/prep/batch_{i}.npz"
        raw = bucket.blob(path).download_as_bytes()
        if hashlib.sha256(raw).hexdigest() != checksums[path]:
            raise ValueError(f"master_feature_history_incomplete:shard_checksum_mismatch:{path}")
        with np.load(io.BytesIO(raw), allow_pickle=True) as shard:
            s_dates = np.asarray([str(d)[:10] for d in shard["dates"]])
            s_syms = shard["symbols"].astype(str)
            s_X = shard["X"]
        if s_X.ndim != 2 or s_X.shape[1] != len(names):
            raise ValueError("master_feature_history_incomplete:shard_width_invalid")
        elig = s_dates <= sig_day
        if not elig.any():
            continue
        all_dates_seen.update(set(s_dates[elig].tolist()))
        top_days = set(sorted(all_dates_seen)[-int(seq_len) :])
        mask = np.asarray([d in top_days for d in s_dates.tolist()], dtype=bool)
        if mask.any():
            kept_chunks.append((s_X[mask][:, keep_idx].astype(np.float32), s_dates[mask], s_syms[mask]))

    if not kept_chunks:
        raise ValueError(f"master_feature_history_incomplete:empty_prep:{sig_day}")
    X_cat = np.concatenate([c[0] for c in kept_chunks], axis=0)
    d_cat = np.concatenate([c[1] for c in kept_chunks], axis=0)
    s_cat = np.concatenate([c[2] for c in kept_chunks], axis=0)

    window = build_serving_window_from_rows(
        X_cat,
        d_cat,
        s_cat,
        needed_cols,
        signal_date=sig_day,
        target_symbols=target_symbols,
        seq_len=seq_len,
        min_universe_size=min_universe_size,
    )
    window["receipt_checksum"] = receipt["receipt_checksum"]
    window["market_capture"] = {k: receipt.get(k) for k in ("price_capture", "institutional_capture", "global_capture")}
    return window


def predict_serving_universe(
    artifact: bytes | dict[str, Any],
    serving_window: dict[str, Any],
    *,
    blocks: dict[str, Any] | None = None,
    conditioner: dict[str, Any] | None = None,
    mkt16_vec: np.ndarray | None = None,
    expected_checksum: str | None = None,
    device=None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Score full serving universe from `.pt` (`weights_only=True`) + 20-session history + mkt16."""
    bundle = load_artifact_bytes(artifact, expected_checksum=expected_checksum) if isinstance(artifact, (bytes, bytearray)) else artifact
    sig_day = str(serving_window["signal_date"])[:10]
    symbols = [str(s) for s in serving_window["symbols"]]
    x_seq = np.asarray(serving_window["x_seq"], dtype=np.float32)

    gate_mode = _validate_gate_mode(bundle["gate_mode"])
    mkt_receipt = None
    m_vec = mkt16_vec
    if gate_mode == "mkt16" and m_vec is None:
        base_mkt2 = serving_window.get("base_mkt2")
        if base_mkt2 is None:
            raise ValueError("master_feature_history_incomplete:base_mkt2_missing")
        mkt_mat, _, mkt_receipt = extract_mkt16_by_day(
            [sig_day],
            base_mkt2_by_day=np.asarray(base_mkt2, dtype=np.float32).reshape(1, 2),
            blocks=blocks,
            conditioner=conditioner,
        )
        m_vec = mkt_mat[0]

    scores = predict_day_windows(bundle, x_seq, mkt16_vec=m_vec, device=device)
    results: list[dict[str, Any]] = []
    scored = 0
    for sym, sc in zip(symbols, scores.tolist()):
        if math.isfinite(sc):
            results.append({"symbol": sym, "raw_score": float(sc), "available": True})
            scored += 1
        else:
            results.append({"symbol": sym, "error": "master_non_finite_score", "available": False})
    receipt = {
        "schema_version": ARTIFACT_SCHEMA,
        "signal_date": sig_day,
        "gate_mode": gate_mode,
        "target": str(bundle["target"]),
        "n_input": int(len(symbols)),
        "scored": int(scored),
        "n_seeds": int(len(bundle["seeds"])),
        "history_receipt": serving_window.get("receipt"),
        "mkt16_receipt": mkt_receipt,
    }
    return results, receipt
