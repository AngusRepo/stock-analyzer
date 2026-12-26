"""ALSTM family core (Wei 2026-12-06): Qlib ALSTM (GRU) on Alpha360 windows.

One code path for the walk-forward fold, the deployment full fit and daily serving, matching the
research recipe (audits/seqrank-batchb-20261205/{build_data,train_rnn}.py) step for step:

- Alpha360 panel [n_sym, PAD + n_day, 6] float32 from the eight price-capture fields:
  CLOSE = adj_close, OPEN = adj_open, HIGH/LOW = raw x adj_close/close, VWAP = value/volume x factor,
  VOLUME = volume / factor; non-finite -> NaN.
- Window = panel[sym, pos-59 .. pos]: prices / signal-day CLOSE, volume / (signal-day VOLUME + 1e-12),
  field-major [N, 360].
- RobustZScoreNorm (median, MAD x 1.4826 + 1e-12) fit on a sorted 200k sample of the fitting rows,
  clip +-3, NaN -> 0.
- Target (clip(global rank, 0, 1) - 0.5) x sqrt(12); MSE, Adam lr 1e-3, batch 800.
- Fold: 80/20 day split of the purged train rows (inner rows' labels known before the valid start),
  early stop on valid MSE with patience 20, best-valid parameters kept.
- Full fit: every admitted row, FIXED 2 epochs, no validation split (Wei 2026-12-06).
RNG order (torch/numpy seed, default_rng(seed), norm sample, model init, one permutation per epoch)
is the research order, so a CPU run with the same seed and thread count reproduces its scores.
"""
from __future__ import annotations

import hashlib
import io
import json
import math
from typing import Any, Callable, Sequence

import numpy as np

from .sequence_training import canonical_session_calendar, validate_serving_calendar

MODEL_NAME = "ALSTM"
PAD = 60
SEQ_LEN = 60
N_FIELDS = 6
ALPHA360_FIELDS = ("CLOSE", "OPEN", "HIGH", "LOW", "VWAP", "VOLUME")
CAPTURE_FIELDS = ("adj_close", "adj_open", "open", "high", "low", "close", "volume", "value")
NORM_SAMPLE_ROWS = 200_000
NORM_CLIP = 3.0
FOLD_VALID_FRACTION = 0.2
DEFAULT_CONFIG = {
    "d_feat": N_FIELDS,
    "hidden_size": 64,
    "num_layers": 2,
    "dropout": 0.0,
    "lr": 1e-3,
    "batch_size": 800,
    "n_epochs": 200,
    "early_stop": 20,
    "early_stop_metric": "valid_mse",
    "full_fit_epochs": 2,
    "predict_batch_size": 8192,
    "seq_len": SEQ_LEN,
    "norm": "robust_zscore_mad1.4826_clip3_fillna0",
    "norm_sample_rows": NORM_SAMPLE_ROWS,
    "target": "(clip(global_rank,0,1)-0.5)*sqrt(12)",
}
ARTIFACT_SCHEMA = "torch_alstm_alpha360_v1"
INPUT_CONTRACT = {
    "schema_version": "alstm-alpha360-input-v1",
    "fields": list(ALPHA360_FIELDS),
    "capture_fields": list(CAPTURE_FIELDS),
    "seq_len": SEQ_LEN,
    "layout": "field_major_oldest_first",
    "price_scale": "signal_day_close",
    "volume_scale": "signal_day_volume_plus_1e-12",
    "calendar": "union_of_capture_sessions",
}


def _torch():
    import torch
    return torch


def build_model(config: dict | None = None):
    """qlib/contrib/model/pytorch_alstm.py ALSTMModel with rnn_type GRU."""
    torch = _torch()
    nn = torch.nn
    cfg = {**DEFAULT_CONFIG, **(config or {})}

    class ALSTMModel(nn.Module):
        def __init__(self, d_feat=6, hidden_size=64, num_layers=2, dropout=0.0):
            super().__init__()
            self.net = nn.Sequential(nn.Linear(d_feat, hidden_size), nn.Tanh())
            self.rnn = nn.GRU(hidden_size, hidden_size, num_layers, batch_first=True, dropout=dropout)
            self.fc_out = nn.Linear(hidden_size * 2, 1)
            self.att_net = nn.Sequential(nn.Linear(hidden_size, hidden_size // 2), nn.Dropout(dropout), nn.Tanh(),
                                         nn.Linear(hidden_size // 2, 1, bias=False), nn.Softmax(dim=1))
            self.d_feat = d_feat

        def forward(self, x):
            x = x.view(len(x), self.d_feat, -1).permute(0, 2, 1)
            rnn_out, _ = self.rnn(self.net(x))
            att = self.att_net(rnn_out)
            out = self.fc_out(torch.cat((rnn_out[:, -1, :], torch.sum(rnn_out * att.expand_as(rnn_out), dim=1)), dim=1))
            return out[..., 0]

    return ALSTMModel(int(cfg["d_feat"]), int(cfg["hidden_size"]), int(cfg["num_layers"]), float(cfg["dropout"]))


def alpha360_fields(fields: dict[str, np.ndarray]) -> dict[str, np.ndarray]:
    """[n_day, n_sym] float64 capture fields -> the six adjusted Alpha360 fields (features/__init__.py:885)."""
    missing = [name for name in CAPTURE_FIELDS if name not in fields]
    if missing:
        raise ValueError("alstm_capture_fields_missing:" + ",".join(missing))
    with np.errstate(divide="ignore", invalid="ignore"):
        factor = fields["adj_close"] / fields["close"]
        raw_vwap = np.where(fields["volume"] > 0, fields["value"] / fields["volume"], np.nan)
        return {
            "CLOSE": fields["adj_close"], "OPEN": fields["adj_open"],
            "HIGH": fields["high"] * factor, "LOW": fields["low"] * factor,
            "VWAP": raw_vwap * factor,
            "VOLUME": fields["volume"] / factor,
        }


def build_panel(fields: dict[str, np.ndarray]) -> np.ndarray:
    """[n_sym, PAD + n_day, 6] float32; the first PAD positions are NaN history padding."""
    adj = alpha360_fields(fields)
    n_day, n_sym = np.asarray(fields["close"]).shape
    panel = np.full((n_sym, PAD + n_day, N_FIELDS), np.nan, dtype=np.float32)
    for j, name in enumerate(ALPHA360_FIELDS):
        with np.errstate(invalid="ignore", over="ignore"):
            v = np.asarray(adj[name]).T.astype(np.float32)
        v[~np.isfinite(v)] = np.nan
        panel[:, PAD:, j] = v
    return panel


def read_capture_wide(
    read_bytes: Callable[[str], bytes],
    capture: dict,
    fields: Sequence[str] = CAPTURE_FIELDS,
) -> tuple[np.ndarray, list[str], dict, dict]:
    """The prep's sealed price capture (prep manifest price_capture), checksum-verified per field.

    Returns (dates [n_day] str, symbols, fields {name: [n_day, n_sym] float64}, receipt)."""
    import polars as pl

    selected_fields = tuple(fields)
    if not selected_fields:
        raise ValueError("alstm_price_capture_fields_empty")
    root = str(capture.get("capture_manifest_path") or "").rsplit("/", 1)[0]
    checksums = capture.get("checksums") or {}
    if not root or any(len(str(checksums.get(name) or "")) != 64 for name in selected_fields):
        raise ValueError("alstm_price_capture_binding_missing")
    dates = symbols = None
    out_fields: dict[str, np.ndarray] = {}
    for name in selected_fields:
        raw = read_bytes(f"{root}/{name}.parquet")
        if hashlib.sha256(raw).hexdigest() != checksums[name]:
            raise ValueError(f"alstm_price_capture_checksum_mismatch:{name}")
        frame = pl.read_parquet(io.BytesIO(raw))
        if "date" not in frame.columns:
            raise ValueError("alstm_price_capture_date_missing")
        day = frame["date"].cast(pl.String).str.slice(0, 10).to_numpy().astype(str)
        syms = [c for c in frame.columns if c != "date"]
        if dates is None:
            dates, symbols = day, syms
        elif not (len(day) == len(dates) and (day == dates).all() and syms == symbols):
            raise ValueError(f"alstm_price_capture_axis_mismatch:{name}")
        out_fields[name] = frame.select(syms).to_numpy().astype(np.float64)
    if len(dates) < 2 or not (np.diff(dates.astype("datetime64[D]")).astype(int) > 0).all():
        raise ValueError("alstm_price_capture_dates_not_increasing")
    receipt = {
        "capture_id": capture.get("capture_id"),
        "capture_manifest_path": capture.get("capture_manifest_path"),
        "checksums": {name: checksums[name] for name in selected_fields},
        "sessions": int(len(dates)),
        "symbols": int(len(symbols)),
        "date_range": [str(dates[0]), str(dates[-1])],
    }
    return dates, symbols, out_fields, receipt


def map_rows(panel_dates, panel_symbols, row_dates, row_symbols) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """(sym index, panel position = day index + PAD, mapped mask); unmapped rows get -1."""
    sym_index = {s: i for i, s in enumerate(panel_symbols)}
    day_index = {d: i for i, d in enumerate(np.asarray(panel_dates).astype(str))}
    si = np.array([sym_index.get(s, -1) for s in np.asarray(row_symbols).astype(str)], dtype=np.int64)
    di = np.array([day_index.get(d, -1) for d in np.asarray(row_dates).astype(str)], dtype=np.int64)
    mapped = (si >= 0) & (di >= 0)
    pos = np.where(mapped, di + PAD, -1)
    return si, pos, mapped


def signal_close(panel: np.ndarray, si: np.ndarray, pos: np.ndarray, mapped: np.ndarray) -> np.ndarray:
    return np.where(mapped, panel[np.maximum(si, 0), np.maximum(pos, 0), 0], np.nan)


def training_target(rank: np.ndarray) -> np.ndarray:
    rank = np.clip(np.asarray(rank).astype(np.float32), 0.0, 1.0)
    return ((rank - 0.5) * math.sqrt(12.0)).astype(np.float32)


def fold_inner_valid(dates: np.ndarray, label_known: np.ndarray, train_idx: np.ndarray) -> tuple[np.ndarray, np.ndarray, dict]:
    """Research split of the purged train rows: the last 20% of train days validate; an inner row's
    label must be known before the first valid day."""
    train_idx = np.sort(np.asarray(train_idx, dtype=np.int64))
    d, k = np.asarray(dates).astype(str), np.asarray(label_known).astype(str)
    days = sorted(set(d[train_idx].tolist()))
    if len(days) < 2:
        raise ValueError("alstm_fold_train_days_insufficient")
    valid_start = days[int(len(days) * (1.0 - FOLD_VALID_FRACTION))]
    inner = train_idx[k[train_idx] < valid_start]
    valid = train_idx[d[train_idx] >= valid_start]
    if not len(inner) or not len(valid):
        raise ValueError("alstm_fold_inner_or_valid_empty")
    if not max(k[inner].tolist()) < min(d[valid].tolist()):
        raise ValueError("alstm_fold_inner_label_leaks_into_valid")
    return inner, valid, {
        "method": "train_days_last_20pct_valid_inner_label_known_before_valid_start",
        "valid_start": valid_start,
        "inner_rows": int(len(inner)), "valid_rows": int(len(valid)),
        "inner_label_known_max": max(k[inner].tolist()),
        "purged_between_inner_and_valid": int(len(train_idx) - len(inner) - len(valid)),
    }


class Windows:
    """Alpha360 windows on demand (train_rnn.Windows); the panel may live on the training device."""

    def __init__(self, panel, sym: np.ndarray, pos: np.ndarray, device=None):
        torch = _torch()
        self.device = device if device is not None else torch.device("cpu")
        self.panel = (panel if isinstance(panel, torch.Tensor) else torch.from_numpy(np.ascontiguousarray(panel))).to(self.device)
        self.sym = torch.from_numpy(np.asarray(sym)).long().to(self.device)
        self.pos = torch.from_numpy(np.asarray(pos)).long().to(self.device)
        self.offsets = torch.arange(-(SEQ_LEN - 1), 1, device=self.device)
        self.med = self.scale = None

    def raw(self, idx):
        torch = _torch()
        idx = torch.as_tensor(np.asarray(idx), dtype=torch.long, device=self.device)
        s, p = self.sym[idx], self.pos[idx]
        w = self.panel[s[:, None], p[:, None] + self.offsets[None, :]]
        last = w[:, -1, :]
        price = w[:, :, :5] / last[:, None, 0:1]
        volume = w[:, :, 5:6] / (last[:, None, 5:6] + 1e-12)
        return torch.cat([price, volume], dim=2).permute(0, 2, 1).reshape(len(idx), N_FIELDS * SEQ_LEN)

    def fit_norm(self, idx) -> None:
        x = self.raw(idx).cpu().numpy().astype(np.float64)
        med = np.nanmedian(x, axis=0)
        mad = np.nanmedian(np.abs(x - med), axis=0)
        self.set_norm(med, mad * 1.4826 + 1e-12)

    def set_norm(self, med, scale) -> None:
        torch = _torch()
        self.med = torch.from_numpy(np.asarray(med, dtype=np.float64)).float().to(self.device)
        self.scale = torch.from_numpy(np.asarray(scale, dtype=np.float64)).float().to(self.device)

    def norm_stats(self) -> dict:
        return {"method": "robust_zscore_median_mad", "mad_scale": 1.4826, "epsilon": 1e-12, "clip": NORM_CLIP,
                "fillna": 0.0, "median": [float(v) for v in self.med.cpu().numpy().tolist()],
                "scale": [float(v) for v in self.scale.cpu().numpy().tolist()]}

    def __call__(self, idx):
        torch = _torch()
        x = (self.raw(idx) - self.med) / self.scale
        x = torch.clamp(x, -NORM_CLIP, NORM_CLIP)
        return torch.nan_to_num(x, nan=0.0)


def predict(model, win: Windows, idx: np.ndarray, batch_size: int = 8192) -> np.ndarray:
    torch = _torch()
    model.eval()
    out = []
    with torch.no_grad():
        for i in range(0, len(idx), batch_size):
            out.append(model(win(idx[i:i + batch_size])).detach().cpu().numpy())
    model.train()
    return np.concatenate(out) if out else np.zeros(0, dtype=np.float32)


def _norm_sample(rng, rows: np.ndarray) -> np.ndarray:
    return np.sort(rng.choice(rows, size=min(NORM_SAMPLE_ROWS, len(rows)), replace=False))


def _epoch(model, opt, win, order, y_t, batch_size):
    torch = _torch()
    losses = []
    for i in range(0, len(order), batch_size):
        idx = order[i:i + batch_size]
        pred = model(win(idx))
        loss = torch.mean((pred - y_t[torch.as_tensor(idx, dtype=torch.long, device=y_t.device)]) ** 2)
        opt.zero_grad()
        loss.backward()
        opt.step()
        losses.append(loss.item())
    return float(np.mean(losses)) if losses else float("nan")


def train_fold(panel, sym, pos, y_all, inner, valid, *, seed: int, config: dict | None = None,
               device=None, log: Callable[[dict], None] | None = None):
    """Early-stopped fold model (train_rnn.main). Seeds must already be set by the caller
    (training_reproducibility.configure_training_reproducibility), before this call, exactly once."""
    torch = _torch()
    cfg = {**DEFAULT_CONFIG, **(config or {})}
    win = Windows(panel, sym, pos, device=device)
    rng = np.random.default_rng(seed)
    win.fit_norm(_norm_sample(rng, inner))
    model = build_model(cfg).to(win.device)
    opt = torch.optim.Adam(model.parameters(), lr=float(cfg["lr"]))
    y_t = torch.from_numpy(np.asarray(y_all, dtype=np.float32)).to(win.device)
    best, best_state, best_epoch, stall = float("inf"), None, -1, 0
    history, stop_reason = [], "n_epochs"
    for epoch in range(int(cfg["n_epochs"])):
        order = inner[rng.permutation(len(inner))]
        train_loss = _epoch(model, opt, win, order, y_t, int(cfg["batch_size"]))
        vp = predict(model, win, valid, int(cfg["predict_batch_size"]))
        vloss = float(np.mean((vp - y_all[valid]) ** 2))
        if vloss < best:
            best, best_epoch, stall = vloss, epoch, 0
            best_state = {k: v.detach().clone() for k, v in model.state_dict().items()}
        else:
            stall += 1
        history.append({"epoch": epoch, "train_loss": round(train_loss, 6), "valid_mse": round(vloss, 6)})
        if log is not None:
            log({"event": "epoch", **history[-1], "best_epoch": best_epoch})
        if stall >= int(cfg["early_stop"]):
            stop_reason = "early_stop"
            break
    model.load_state_dict(best_state)
    return model, win, {"epochs_run": len(history), "best_epoch": best_epoch, "best_valid_mse": best,
                        "stop_reason": stop_reason, "history": history}


def train_full(panel, sym, pos, y_all, rows, *, seed: int, config: dict | None = None, device=None,
               log: Callable[[dict], None] | None = None):
    """Deployment fit: every admitted row, FIXED full_fit_epochs (2), no validation split."""
    torch = _torch()
    cfg = {**DEFAULT_CONFIG, **(config or {})}
    epochs = int(cfg["full_fit_epochs"])
    if epochs < 1:
        raise ValueError("alstm_full_fit_epochs_invalid")
    rows = np.sort(np.asarray(rows, dtype=np.int64))
    win = Windows(panel, sym, pos, device=device)
    rng = np.random.default_rng(seed)
    win.fit_norm(_norm_sample(rng, rows))
    model = build_model(cfg).to(win.device)
    opt = torch.optim.Adam(model.parameters(), lr=float(cfg["lr"]))
    y_t = torch.from_numpy(np.asarray(y_all, dtype=np.float32)).to(win.device)
    history = []
    for epoch in range(epochs):
        order = rows[rng.permutation(len(rows))]
        history.append({"epoch": epoch, "train_loss": round(_epoch(model, opt, win, order, y_t, int(cfg["batch_size"])), 6)})
        if log is not None:
            log({"event": "full_fit_epoch", **history[-1]})
    return model, win, {"epochs_run": epochs, "stop_reason": "fixed_epochs", "history": history}


# ---------------------------------------------------------------- serving


def serving_panel_from_payloads(payloads: list[dict], *, signal_date: str) -> tuple[np.ndarray, list[str], list[str], dict]:
    """Panel from the daily payloads' sealed price-capture rows (training_price_capture), sessions =
    canonical_session_calendar(payload dates <= signal_date); low-coverage (<20%) dates in the recent
    60-session window are dropped and reported in `dropped_sessions`. A missing bar is NaN, as in capture."""
    symbols: list[str] = []
    per_symbol: list[dict[str, dict]] = []
    sessions: set[str] = set()
    missing_fields: dict[str, list[str]] = {}
    for payload in payloads:
        symbol = str(payload.get("symbol") or payload.get("stock_id") or "").strip()
        bars: dict[str, dict] = {}
        for row in payload.get("prices") or []:
            if not isinstance(row, dict):
                continue
            day = str(row.get("date") or "")[:10]
            if not day or day > signal_date:
                continue
            absent = [name for name in CAPTURE_FIELDS if name not in row]
            if absent:
                missing_fields[symbol] = absent
                continue
            bars[day] = row
        symbols.append(symbol)
        per_symbol.append(bars)
        sessions.update(bars)
    union_calendar = sorted(sessions)
    calendar = canonical_session_calendar([{"dates": sorted(bars)} for bars in per_symbol])
    window_start = calendar[max(0, len(calendar) - SEQ_LEN)] if calendar else None
    all_dropped = sorted(set(union_calendar) - set(calendar))
    dropped_sessions = [d for d in all_dropped if window_start is None or d >= window_start]
    day_index = {d: i for i, d in enumerate(calendar)}
    fields = {name: np.full((len(calendar), len(symbols)), np.nan, dtype=np.float64) for name in CAPTURE_FIELDS}
    for j, bars in enumerate(per_symbol):
        for day, row in bars.items():
            i = day_index.get(day)
            if i is None:
                continue
            for name in CAPTURE_FIELDS:
                value = row.get(name)
                try:
                    fields[name][i, j] = float(value) if value is not None else np.nan
                except (TypeError, ValueError):
                    fields[name][i, j] = np.nan
    panel = build_panel(fields) if calendar else np.full((len(symbols), PAD, N_FIELDS), np.nan, dtype=np.float32)
    return panel, calendar, symbols, {
        "sessions": len(calendar),
        "calendar_sessions": len(calendar),
        "union_sessions": len(union_calendar),
        "dropped_sessions": dropped_sessions,
        "missing_capture_fields": dict(list(missing_fields.items())[:20]),
        "missing_capture_field_symbols": len(missing_fields),
    }


def predict_payloads(
    model,
    norm_stats: dict,
    payloads: list[dict],
    *,
    signal_date: str,
    expected_sessions: Sequence[str] | None = None,
    device=None,
) -> tuple[list[dict], dict]:
    """One row per payload: {symbol, rank_score, raw_score} or {symbol, error}. The signal-day bar
    (CLOSE finite > 0, the training row admission) is required; older gaps are NaN -> 0 as in training."""
    sig = str(signal_date)[:10]
    panel, calendar, symbols, receipt = serving_panel_from_payloads(payloads, signal_date=sig)
    cal_check = validate_serving_calendar(
        calendar=calendar,
        expected_sessions=expected_sessions,
        signal_date=sig,
        lookback_sessions=SEQ_LEN,
    )
    if not cal_check["ok"]:
        batch_reason = cal_check["reason"]
        missing_sessions = list(cal_check["missing_sessions"])
        reason_counts = {batch_reason: len(symbols)} if symbols else {}
        out_receipt = {
            **receipt,
            "calendar_status": batch_reason,
            "missing_sessions": missing_sessions,
            "reason_counts": reason_counts,
            "signal_session_present": bool(calendar and calendar[-1] == sig),
            "scored": 0,
            "unavailable": len(symbols),
            "expected_window_sessions": cal_check["expected_window_sessions"],
        }
        print("ALSTM_INFERENCE_CALENDAR", json.dumps(out_receipt, sort_keys=True), flush=True)
        return (
            [
                {
                    "symbol": s,
                    "error": batch_reason,
                    "reason": batch_reason,
                    "available": False,
                    **({"missing_sessions": missing_sessions} if missing_sessions else {}),
                }
                for s in symbols
            ],
            out_receipt,
        )
    if not calendar or calendar[-1] != sig:
        reason_counts = {"alstm_signal_session_missing": len(symbols)} if symbols else {}
        out_receipt = {
            **receipt,
            "calendar_status": "alstm_signal_session_missing",
            "missing_sessions": [sig] if sig else [],
            "reason_counts": reason_counts,
            "signal_session_present": False,
            "scored": 0,
            "unavailable": len(symbols),
            "expected_window_sessions": cal_check["expected_window_sessions"],
        }
        print("ALSTM_INFERENCE_CALENDAR", json.dumps(out_receipt, sort_keys=True), flush=True)
        return ([{"symbol": s, "error": "alstm_signal_session_missing", "available": False} for s in symbols],
                out_receipt)
    results: list[dict] = []
    pos_value = PAD + len(calendar) - 1
    sym = np.arange(len(symbols), dtype=np.int64)
    pos = np.full(len(symbols), pos_value, dtype=np.int64)
    close_t = panel[:, pos_value, 0]
    ok = np.isfinite(close_t) & (close_t > 0)
    win = Windows(panel, sym, pos, device=device)
    win.set_norm(norm_stats["median"], norm_stats["scale"])
    idx = np.flatnonzero(ok)
    scores = predict(model, win, idx) if len(idx) else np.zeros(0)
    by_row = dict(zip(idx.tolist(), scores.tolist()))
    reason_counts: dict[str, int] = {}
    for j, symbol in enumerate(symbols):
        if j in by_row and math.isfinite(by_row[j]):
            raw = float(by_row[j])
            results.append({"symbol": symbol, "raw_score": raw, "rank_score": raw / math.sqrt(12.0) + 0.5,
                            "available": True})
        else:
            reason_counts["alstm_signal_day_bar_missing"] = reason_counts.get("alstm_signal_day_bar_missing", 0) + 1
            results.append({"symbol": symbol, "error": "alstm_signal_day_bar_missing", "available": False})
    n_scored = sum(1 for r in results if r.get("available") is True)
    out_receipt = {
        **receipt,
        "calendar_status": "ok",
        "missing_sessions": [],
        "reason_counts": dict(sorted(reason_counts.items())),
        "signal_session_present": True,
        "scored": n_scored,
        "unavailable": len(symbols) - n_scored,
        "window_start": calendar[max(0, len(calendar) - SEQ_LEN)],
        "expected_window_sessions": cal_check["expected_window_sessions"],
    }
    print("ALSTM_INFERENCE_CALENDAR", json.dumps(out_receipt, sort_keys=True), flush=True)
    return results, out_receipt
