"""app.alstm_family on a synthetic capture: Alpha360 fields, windows and norm, the fold split, fold early
stop, the fixed-epoch full fit, and serving windows identical to the training windows."""
from __future__ import annotations

import math

import numpy as np
import pytest

torch = pytest.importorskip("torch")

from app import alstm_family as fam  # noqa: E402

N_DAY, N_SYM = 90, 12
TINY = {"hidden_size": 8, "num_layers": 1, "batch_size": 64, "predict_batch_size": 128}


def _dates(n=N_DAY):
    return np.array([str(np.datetime64("2026-01-01") + i) for i in range(n)])


def _fields(seed=0):
    rng = np.random.default_rng(seed)
    close = 50 * np.exp(np.cumsum(rng.normal(0, 0.02, (N_DAY, N_SYM)), axis=0))
    factor = np.linspace(1.0, 1.2, N_DAY)[:, None] * np.ones((1, N_SYM))
    volume = rng.integers(1_000, 10_000, (N_DAY, N_SYM)).astype(float)
    fields = {"close": close, "adj_close": close * factor, "open": close * 0.99, "adj_open": close * 0.99 * factor,
              "high": close * 1.02, "low": close * 0.97, "volume": volume, "value": volume * close * 1.001}
    fields["close"][5, 3] = np.nan  # a missing bar
    fields["adj_close"][5, 3] = np.nan
    return fields


def test_alpha360_fields_adjust_raw_prices_by_the_capture_factor():
    f = _fields()
    adj = fam.alpha360_fields(f)
    factor = f["adj_close"] / f["close"]
    assert np.allclose(adj["HIGH"][10], f["high"][10] * factor[10])
    assert np.allclose(adj["VWAP"][10], f["value"][10] / f["volume"][10] * factor[10])
    assert np.allclose(adj["VOLUME"][10], f["volume"][10] / factor[10])
    with pytest.raises(ValueError, match="alstm_capture_fields_missing:value"):
        fam.alpha360_fields({k: v for k, v in f.items() if k != "value"})


def test_the_panel_pads_sixty_sessions_and_keeps_missing_bars_nan():
    panel = fam.build_panel(_fields())
    assert panel.shape == (N_SYM, fam.PAD + N_DAY, fam.N_FIELDS) and panel.dtype == np.float32
    assert np.isnan(panel[:, :fam.PAD]).all()
    # No close that day: CLOSE and every factor-scaled field are NaN; OPEN is the capture's own adj_open.
    assert np.isnan(panel[3, fam.PAD + 5, [0, 2, 3, 4, 5]]).all() and np.isfinite(panel[3, fam.PAD + 5, 1])
    assert np.isfinite(panel[0, fam.PAD:]).all()


def test_windows_are_field_major_and_scaled_by_the_signal_day():
    f = _fields()
    panel = fam.build_panel(f)
    pos = fam.PAD + N_DAY - 1
    win = fam.Windows(panel, np.array([0]), np.array([pos]))
    x = win.raw([0]).numpy().reshape(fam.N_FIELDS, fam.SEQ_LEN)
    close = f["adj_close"][-fam.SEQ_LEN:, 0]
    assert np.allclose(x[0], close / close[-1], rtol=1e-5)  # CLOSE row, oldest first, 1.0 on the signal day
    vol = (f["volume"] / (f["adj_close"] / f["close"]))[-fam.SEQ_LEN:, 0]
    assert np.allclose(x[5], vol / (vol[-1] + 1e-12), rtol=1e-5)
    win.set_norm(np.zeros(360), np.full(360, 0.001))
    z = win([0]).numpy()
    assert z.max() <= fam.NORM_CLIP and z.min() >= -fam.NORM_CLIP
    # A window reaching into the padding has NaN raw values that normalize to 0.
    early = fam.Windows(panel, np.array([0]), np.array([fam.PAD + 10]))
    early.set_norm(np.zeros(360), np.ones(360))
    assert np.isnan(early.raw([0]).numpy()).any() and np.isfinite(early([0]).numpy()).all()


def test_norm_stats_are_median_and_scaled_mad():
    panel = fam.build_panel(_fields())
    pos = np.arange(fam.PAD + 60, fam.PAD + N_DAY)
    win = fam.Windows(panel, np.zeros(len(pos), dtype=np.int64), pos)
    win.fit_norm(np.arange(len(pos)))
    stats = win.norm_stats()
    x = win.raw(np.arange(len(pos))).numpy().astype(np.float64)
    med = np.nanmedian(x, axis=0)
    assert np.allclose(stats["median"], med, atol=1e-6)
    assert np.allclose(stats["scale"], np.nanmedian(np.abs(x - med), axis=0) * 1.4826 + 1e-12, atol=1e-6)
    assert len(stats["median"]) == len(stats["scale"]) == 360 and stats["clip"] == 3.0


def test_the_target_is_the_centered_uniform_rank():
    y = fam.training_target(np.array([0.0, 0.5, 1.0, 1.5]))
    assert np.allclose(y, [-0.5 * math.sqrt(12), 0.0, 0.5 * math.sqrt(12), 0.5 * math.sqrt(12)])


def test_the_fold_split_validates_the_last_fifth_of_train_days_and_purges_inner_labels():
    dates = np.repeat(_dates(20), 3)
    known = np.repeat(_dates(25)[5:], 3)  # label known five days later
    inner, valid, meta = fam.fold_inner_valid(dates, known, np.arange(len(dates)))
    assert meta["valid_start"] == _dates(20)[16]
    assert set(dates[valid]) == set(_dates(20)[16:]) and (known[inner] < meta["valid_start"]).all()
    assert meta["purged_between_inner_and_valid"] == len(dates) - len(inner) - len(valid) == 5 * 3
    with pytest.raises(ValueError, match="alstm_fold_train_days_insufficient"):
        fam.fold_inner_valid(dates[:3], known[:3], np.arange(3))


def _rows():
    days = np.arange(fam.PAD + 60, fam.PAD + N_DAY)
    sym = np.tile(np.arange(N_SYM), len(days))
    pos = np.repeat(days, N_SYM)
    rng = np.random.default_rng(1)
    y = fam.training_target(rng.random(len(sym)))
    return sym, pos, y


def test_the_fold_model_early_stops_and_is_deterministic():
    panel = fam.build_panel(_fields())
    sym, pos, y = _rows()
    inner, valid = np.arange(0, 240), np.arange(240, len(y))
    cfg = {**TINY, "n_epochs": 6, "early_stop": 2}

    def run():
        torch.manual_seed(0)
        model, win, info = fam.train_fold(panel, sym, pos, y, inner, valid, seed=0, config=cfg)
        return fam.predict(model, win, valid), info
    a, info = run()
    b, _ = run()
    assert np.array_equal(a, b)
    assert info["epochs_run"] <= 6 and info["best_epoch"] >= 0 and info["stop_reason"] in ("early_stop", "n_epochs")
    assert info["best_valid_mse"] == min(h["valid_mse"] for h in info["history"]) or info["best_valid_mse"] == pytest.approx(
        min(h["valid_mse"] for h in info["history"]), abs=1e-6)


def test_the_full_fit_runs_fixed_epochs_without_validation():
    panel = fam.build_panel(_fields())
    sym, pos, y = _rows()
    torch.manual_seed(0)
    _model, _win, info = fam.train_full(panel, sym, pos, y, np.arange(len(y)), seed=0,
                                        config={**TINY, "full_fit_epochs": 2, "n_epochs": 200})
    assert info["epochs_run"] == 2 and info["stop_reason"] == "fixed_epochs"
    assert [h["epoch"] for h in info["history"]] == [0, 1] and all("valid_mse" not in h for h in info["history"])
    with pytest.raises(ValueError, match="alstm_full_fit_epochs_invalid"):
        fam.train_full(panel, sym, pos, y, np.arange(len(y)), seed=0, config={**TINY, "full_fit_epochs": 0})


def _payloads(fields, symbols, *, drop=None):
    dates = _dates()
    out = []
    for j, s in enumerate(symbols):
        prices = []
        for i, d in enumerate(dates):
            row = {"date": d, **{name: (None if not np.isfinite(fields[name][i, j]) else float(fields[name][i, j]))
                                 for name in fam.CAPTURE_FIELDS}}
            if drop and drop == (s, d):
                continue
            prices.append(row)
        out.append({"symbol": s, "prices": prices})
    return out


def test_serving_windows_equal_the_training_windows():
    f = _fields()
    panel = fam.build_panel(f)
    sym, pos, y = _rows()
    torch.manual_seed(0)
    model, win, _ = fam.train_full(panel, sym, pos, y, np.arange(len(y)), seed=0, config={**TINY, "full_fit_epochs": 1})
    stats = win.norm_stats()
    last = fam.PAD + N_DAY - 1
    train_win = fam.Windows(panel, np.arange(N_SYM), np.full(N_SYM, last))
    train_win.set_norm(stats["median"], stats["scale"])
    expected = fam.predict(model, train_win, np.arange(N_SYM))
    symbols = [f"{1000 + j}" for j in range(N_SYM)]
    results, receipt = fam.predict_payloads(model, stats, _payloads(f, symbols), signal_date=_dates()[-1],
                                            expected_sessions=_dates().tolist())
    assert receipt["signal_session_present"] and receipt["scored"] == N_SYM
    assert [r["symbol"] for r in results] == symbols
    got = np.array([r["raw_score"] for r in results], dtype=np.float32)
    assert np.allclose(got, expected, atol=1e-6)
    assert all(r["rank_score"] == pytest.approx(r["raw_score"] / math.sqrt(12) + 0.5) for r in results)


def test_serving_errors_without_the_signal_day_bar_or_session():
    f = _fields()
    symbols = [f"{1000 + j}" for j in range(N_SYM)]
    model = fam.build_model(TINY)
    stats = {"median": [0.0] * 360, "scale": [1.0] * 360}
    results, _ = fam.predict_payloads(model, stats, _payloads(f, symbols, drop=("1002", _dates()[-1])),
                                      signal_date=_dates()[-1], expected_sessions=_dates().tolist())
    assert results[2] == {"symbol": "1002", "error": "alstm_signal_day_bar_missing", "available": False}
    assert all("raw_score" in r for i, r in enumerate(results) if i != 2)
    results, receipt = fam.predict_payloads(model, stats, _payloads(f, symbols), signal_date="2027-01-01",
                                            expected_sessions=[*_dates().tolist(), "2027-01-01"])
    assert {r.get("error") for r in results} == {"serving_calendar_session_missing"} and not receipt["signal_session_present"]
    # A payload without the capture fields is reported, never scored on partial prices.
    bare = [{"symbol": "1000", "prices": [{"date": _dates()[-1], "close": 10.0}]}]
    results, receipt = fam.predict_payloads(model, stats, bare, signal_date=_dates()[-1],
                                            expected_sessions=_dates().tolist())
    assert results[0]["error"] == "serving_calendar_session_missing" and receipt["missing_capture_field_symbols"] == 1
