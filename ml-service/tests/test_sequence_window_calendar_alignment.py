"""Card #96 (HL3-4#b): Sequence window calendar alignment tests (design §4 Tests 1-5 + fail-closed)."""

from __future__ import annotations

import ast
from bisect import bisect_right
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from app import itransformer_universal
from app import neuralforecast_sequence_runtime as rt
from app import oof_forward_extension as fwd
from app import patchtst_universal
from app.sequence_semantic_contract import (
    SEQUENCE_WINDOW_SEMANTIC_CALENDAR_FFILL_V1,
    resolve_sequence_window_semantic,
)


def _business_calendar(n_days: int = 600, start: date = date(2024, 1, 2)) -> list[str]:
    days: list[str] = []
    cur = start
    while len(days) < n_days:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur += timedelta(days=1)
    return days


def _three_stock_dataset(n_days: int = 600, seq_len: int = 512):
    """Test 1 fixture: 600-day calendar; A complete, B suspended 20d, C suspended 40d in last seq_len."""
    calendar = _business_calendar(n_days)
    # Place suspensions inside the last 512 days (e.g. indices 200..219 for B, 200..239 for C)
    # so they affect both full-history and last-seq_len windows without touching signal_date.
    b_gaps = set(range(200, 220))  # 20 missing -> 492/512 = 0.9609 >= 0.95
    c_gaps = set(range(200, 240))  # 40 missing -> 472/512 = 0.9219 < 0.95

    def make_record(symbol: str, base: float, gaps: set[int]) -> dict:
        dates = [calendar[i] for i in range(n_days) if i not in gaps]
        closes = [round(base + 0.25 * i + 0.01 * (i % 7), 4) for i in range(n_days) if i not in gaps]
        opens = [round(c - 0.1, 4) for c in closes]
        return {
            "symbol": symbol,
            "market_type": "LISTED",
            "dates": dates,
            "close": closes,
            "prices": closes,
            "open": opens,
        }

    rec_a = make_record("A", 100.0, set())
    rec_b = make_record("B", 200.0, b_gaps)
    rec_c = make_record("C", 300.0, c_gaps)
    assert len(rec_a["close"]) == n_days
    assert len(rec_b["close"]) == n_days - 20 >= seq_len
    assert len(rec_c["close"]) == n_days - 40 >= seq_len
    return calendar, [rec_a, rec_b, rec_c]


class _CapturingNF:
    """Fake NeuralForecast model that records the exact input df and returns deterministic forecasts."""

    def __init__(self, model_name: str):
        self.model_name = model_name
        self.models = [SimpleNamespace(valid_batch_size=4)]
        self.captured_dfs: list[pd.DataFrame] = []

    def predict(self, df: pd.DataFrame) -> pd.DataFrame:
        self.captured_dfs.append(df.copy())
        rows = []
        for uid, group in df.sort_values(["unique_id", "ds"]).groupby("unique_id", sort=False):
            ys = group["y"].to_numpy(dtype=float)
            # Hash-sensitive linear combination so any single bar shift changes forecast output.
            weights = np.linspace(1.0, 2.0, len(ys))
            score = float(np.dot(ys, weights) / np.sum(weights)) * 1.01
            last_ds = int(group["ds"].iloc[-1])
            for h in range(1, 6):
                rows.append({"unique_id": uid, "ds": last_ds + h, self.model_name: score + 0.01 * h})
        return pd.DataFrame(rows).set_index("unique_id")


def _extract_by_uid(rows: list[dict]) -> dict[str, list[float]]:
    out: dict[str, list[float]] = {}
    for row in rows:
        out.setdefault(str(row["unique_id"]), []).append(float(row["y"]))
    return out


# ---------------------------------------------------------------------------
# Test 1: Train / OOF eval / Serving (calendar_ffill_v1) exact parity for A, B; C excluded
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("model_name", ["PatchTST", "iTransformer"])
def test_1_train_oof_serving_windows_identical_for_a_b_and_exclude_c(monkeypatch, model_name):
    seq_len, pred_len = 512, 5
    calendar, records = _three_stock_dataset(n_days=600, seq_len=seq_len)
    signal_date = calendar[-1 - pred_len]  # leave pred_len sessions for OOF label maturity

    # 1. Training panel window ending at signal_date
    train_rows, selected_train, _report = rt._build_fixed_oof_panel(
        records,
        calendar=calendar,
        train_end=signal_date,
        seq_len=seq_len,
        pred_len=pred_len,
        max_series=0,
        training_history_mode="full_pit_history",
    )
    train_by_uid = {uid: vals[-seq_len:] for uid, vals in _extract_by_uid(train_rows).items()}
    assert set(train_by_uid.keys()) == {"A", "B"}
    assert "C" not in train_by_uid
    assert [r["symbol"] for r in selected_train] == ["A", "B"]

    # 2. OOF evaluation window at signal_date
    oof_rows, oof_labels = rt._dense_oof_eval_panel(
        records,
        calendar=calendar,
        signal_date=signal_date,
        seq_len=seq_len,
        pred_len=pred_len,
    )
    oof_by_uid = _extract_by_uid(oof_rows)
    assert set(oof_by_uid.keys()) == {"A", "B"}
    assert "C" not in oof_by_uid
    assert {row["unique_id"] for row in oof_labels} == {"A", "B"}

    # 3. Serving window under calendar_ffill_v1 at signal_date
    # Truncate series to <= signal_date to mirror real daily serving as-of signal_date.
    serving_series = []
    for rec in records:
        cut = bisect_right(rec["dates"], signal_date)
        serving_series.append({
            "symbol": rec["symbol"],
            "dates": rec["dates"][:cut],
            "prices": rec["close"][:cut],
        })

    fake_nf = _CapturingNF(model_name)
    monkeypatch.setattr(
        rt,
        "load_neuralforecast_artifact",
        lambda *_a, **_k: (
            fake_nf,
            {
                "seq_len": seq_len,
                "pred_len": pred_len,
                "sequence_window_semantic": SEQUENCE_WINDOW_SEMANTIC_CALENDAR_FFILL_V1,
            },
        ),
    )
    preds = rt.neuralforecast_batch_predict(
        model_name=model_name,
        series_list=serving_series,
        horizon_used=pred_len,
        version="vNew",
        signal_date=signal_date,
    )
    assert len(fake_nf.captured_dfs) == 1
    served_df = fake_nf.captured_dfs[0]
    served_by_uid = {
        str(uid): group.sort_values("ds")["y"].astype(float).tolist()
        for uid, group in served_df.groupby("unique_id", sort=False)
    }

    assert set(served_by_uid.keys()) == {"A", "B"}
    assert "C" not in served_by_uid

    # Element-by-element equality across Train, OOF eval, and Serving for both A and B.
    for sym in ("A", "B"):
        assert len(train_by_uid[sym]) == seq_len
        assert train_by_uid[sym] == oof_by_uid[sym] == served_by_uid[sym]

    # B's window MUST differ from naive close[-seq_len:] (proves ffill alignment happened).
    naive_b = serving_series[1]["prices"][-seq_len:]
    assert served_by_uid["B"] != naive_b

    # C returns unavailable with explicit reason in serving.
    by_sym = {row["symbol"]: row for row in preds}
    assert "error" not in by_sym["A"] and "error" not in by_sym["B"]
    assert by_sym["C"]["available"] is False
    assert by_sym["C"]["reason"] == "sequence_window_observed_below_min"
    assert by_sym["C"]["error"] == "sequence_window_observed_below_min"


# ---------------------------------------------------------------------------
# Test 2: Legacy artifact serving output bit-for-bit identical to origin/main golden
# ---------------------------------------------------------------------------
def _origin_main_series_list_to_df_rows(
    series_list: list[dict], *, seq_len: int
) -> tuple[list[dict], list[dict]]:
    """Exact copy of origin/main _series_list_to_df_rows as golden reference."""
    rows: list[dict] = []
    eval_rows: list[dict] = []
    for idx, item in enumerate(series_list or []):
        close = rt._coerce_close(item)
        symbol = str(item.get("symbol") or f"series_{idx}")
        if len(close) < seq_len:
            eval_rows.append({"unique_id": symbol, "error": f"insufficient data ({len(close)} < {seq_len})"})
            continue
        window = close[-seq_len:]
        for ds_idx, y_value in enumerate(window):
            rows.append({"unique_id": symbol, "ds": int(ds_idx), "y": float(y_value)})
        eval_rows.append({
            "unique_id": symbol,
            "symbol": symbol,
            "last_close": float(window[-1]),
            "n_used": int(seq_len),
        })
    return rows, eval_rows


def _origin_main_neuralforecast_batch_predict(
    nf,
    metadata: dict,
    *,
    model_name: str,
    series_list: list[dict],
    horizon_used: int,
    version: str,
) -> list[dict]:
    """Exact copy of origin/main neuralforecast_batch_predict return payload as golden reference."""
    cfg = rt._require_model(model_name)
    seq_len = int((metadata or {}).get("seq_len") or rt.DEFAULT_SEQ_LEN)
    pred_len = int((metadata or {}).get("pred_len") or rt.DEFAULT_PRED_LEN)
    rows, eval_rows = _origin_main_series_list_to_df_rows(series_list, seq_len=seq_len)
    out_by_uid: dict[str, dict] = {
        str(row["unique_id"]): {"symbol": row.get("unique_id", "?"), "error": row["error"]}
        for row in eval_rows
        if row.get("error")
    }
    valid_eval = [row for row in eval_rows if not row.get("error")]
    if rows and valid_eval:
        h_idx = min(max(int(horizon_used), 1), pred_len)
        pred_by_id, pred_col = rt._predict_horizon_by_id_with_column(
            nf, pd.DataFrame(rows), horizon_idx=h_idx, model_name=model_name
        )
        for row in valid_eval:
            uid = str(row["unique_id"])
            last_close = float(row["last_close"])
            forecast_price = float(pred_by_id[uid])
            forecast_pct = (forecast_price - last_close) / max(last_close, 1e-9)
            out_by_uid[uid] = {
                "symbol": row.get("symbol", uid),
                "model": model_name,
                "forecast_pct": round(float(forecast_pct), 4),
                "forecast_price": round(float(forecast_price), 4),
                "direction": "up" if forecast_pct > 0 else "down",
                "confidence": round(min(0.85, max(0.35, 0.5 + min(0.35, abs(forecast_pct) * 8))), 3),
                "n_used": int(row.get("n_used") or seq_len),
                "model_version": version,
                "artifact_schema": cfg["artifact_schema"],
                "horizon_used": h_idx,
                "prediction_col_used": pred_col,
            }
    return [
        out_by_uid.get(str(item.get("symbol") or f"series_{idx}"), {"symbol": item.get("symbol", "?"), "error": "prediction missing"})
        for idx, item in enumerate(series_list or [])
    ]


@pytest.mark.parametrize("model_name", ["PatchTST", "iTransformer"])
def test_2_legacy_artifact_serving_output_bit_identical_to_golden(monkeypatch, model_name):
    seq_len, pred_len = 512, 5
    calendar, records = _three_stock_dataset(n_days=600, seq_len=seq_len)
    signal_date = calendar[-1]
    # Include a short-history stock (< seq_len) so legacy error row schema is pinned verbatim (kills X2).
    short_series = {
        "symbol": "SHORT",
        "dates": calendar[-100:],
        "prices": [50.0 + 0.1 * i for i in range(100)],
    }
    serving_series = [
        {"symbol": r["symbol"], "dates": r["dates"], "prices": r["close"]}
        for r in records
    ] + [short_series]
    legacy_meta = {"seq_len": seq_len, "pred_len": pred_len}

    golden_rows, _golden_eval = _origin_main_series_list_to_df_rows(serving_series, seq_len=seq_len)
    golden_nf = _CapturingNF(model_name)
    golden_preds = _origin_main_neuralforecast_batch_predict(
        golden_nf,
        legacy_meta,
        model_name=model_name,
        series_list=serving_series,
        horizon_used=pred_len,
        version="vDec",
    )

    fake_nf = _CapturingNF(model_name)
    # Legacy metadata: NO sequence_window_semantic key
    monkeypatch.setattr(
        rt,
        "load_neuralforecast_artifact",
        lambda *_a, **_k: (fake_nf, dict(legacy_meta)),
    )
    # Works BOTH with signal_date omitted AND with signal_date provided!
    preds_no_date = rt.neuralforecast_batch_predict(
        model_name=model_name, series_list=serving_series, horizon_used=pred_len, version="vDec"
    )
    preds_with_date = rt.neuralforecast_batch_predict(
        model_name=model_name,
        series_list=serving_series,
        horizon_used=pred_len,
        version="vDec",
        signal_date=signal_date,
    )
    assert len(fake_nf.captured_dfs) == 2
    pd.testing.assert_frame_equal(fake_nf.captured_dfs[0], pd.DataFrame(golden_rows))
    pd.testing.assert_frame_equal(fake_nf.captured_dfs[1], pd.DataFrame(golden_rows))

    # Full list + dict equality (including exact error-row keys, no extra available/reason on legacy).
    assert preds_no_date == golden_preds
    assert preds_with_date == golden_preds
    assert [row["symbol"] for row in preds_with_date] == ["A", "B", "C", "SHORT"]
    short_row = preds_with_date[-1]
    assert set(short_row.keys()) == {"symbol", "error"}
    assert short_row["error"] == f"insufficient data (100 < {seq_len})"


# ---------------------------------------------------------------------------
# Test 3: _build_fixed_oof_panel refactored to shared helper produces row-for-row identical rows
# ---------------------------------------------------------------------------
def _origin_main_build_fixed_oof_panel(
    records, *, calendar, train_end, seq_len, pred_len, max_series,
    training_history_mode="minimum_single_window", train_start=None,
):
    """Exact pre-refactor origin/main reference implementation."""
    available_train_dates = [d for d in calendar if d <= train_end]
    if train_start:
        first_signal = bisect_right(available_train_dates, str(train_start))
        if first_signal and available_train_dates[first_signal - 1] == str(train_start):
            first_signal -= 1
        available_train_dates = available_train_dates[max(0, first_signal - seq_len + 1):]
    train_dates = (
        available_train_dates
        if training_history_mode == "full_pit_history"
        else available_train_dates[-(seq_len + pred_len):]
    )
    if len(train_dates) < seq_len + pred_len:
        raise ValueError("oof_sequence_train_calendar_insufficient")
    candidates = []
    for record in records:
        source_dates = [str(v) for v in (record.get("dates") or [])]
        source_close = rt._coerce_close(record)
        if len(source_dates) != len(source_close) or not train_dates:
            values, observed_ratio = [], 0.0
        else:
            values = []
            observed = 0
            exact = dict(zip(source_dates, source_close))
            for day in train_dates:
                idx = bisect_right(source_dates, day) - 1
                if idx < 0:
                    values, observed_ratio = [], 0.0
                    break
                values.append(float(source_close[idx]))
                observed += int(day in exact)
            else:
                observed_ratio = observed / len(train_dates)
        if not values or observed_ratio < rt.OOF_MIN_PANEL_OBSERVED_RATIO:
            continue
        symbol = str(record.get("symbol") or "").strip()
        if not symbol:
            continue
        candidates.append((observed_ratio, symbol, record, values))
    candidates.sort(key=lambda item: (-item[0], item[1]))
    selected = candidates[:rt._sequence_series_limit(max_series, len(candidates))]
    train_rows = [
        {"unique_id": symbol, "ds": idx, "y": float(value)}
        for _ratio, symbol, _record, values in selected
        for idx, value in enumerate(values)
    ]
    selected_records = [record for _ratio, _symbol, record, _values in selected]
    unique_training_windows = sum(
        max(0, len(values) - seq_len - pred_len + 1)
        for _ratio, _symbol, _record, values in selected
    )
    return train_rows, selected_records, {
        "requested_signal_start": train_start,
        "first_training_signal_date": train_dates[seq_len - 1],
        "last_complete_training_signal_date": train_dates[-pred_len - 1],
        "calendar_start": train_dates[0],
        "calendar_end": train_dates[-1],
        "calendar_rows": len(train_dates),
        "eligible_series": len(candidates),
        "selected_series": len(selected),
        "unique_training_windows": int(unique_training_windows),
        "training_windows_per_selected_series": round(unique_training_windows / max(1, len(selected)), 6),
        "training_history_mode": training_history_mode,
        "min_observed_ratio": rt.OOF_MIN_PANEL_OBSERVED_RATIO,
    }


@pytest.mark.parametrize("mode", ["full_pit_history", "minimum_single_window"])
def test_3_build_fixed_oof_panel_matches_origin_main_row_for_row(mode):
    calendar, records = _three_stock_dataset(n_days=600, seq_len=512)
    # Add a 4th stock missing its final 2 bars (observed > 95% -> still included in training panel)
    # and a 5th stock starting late (after calendar[0] -> excluded).
    rec_tail_missing = {
        "symbol": "D",
        "market_type": "LISTED",
        "dates": calendar[:-2],
        "close": [400.0 + i for i in range(len(calendar) - 2)],
        "open": [399.0 + i for i in range(len(calendar) - 2)],
    }
    rec_late_ipo = {
        "symbol": "E",
        "market_type": "LISTED",
        "dates": calendar[50:],
        "close": [500.0 + i for i in range(len(calendar) - 50)],
        "open": [499.0 + i for i in range(len(calendar) - 50)],
    }
    all_records = [*records, rec_tail_missing, rec_late_ipo]

    for train_start in (None, calendar[530]):
        if mode == "minimum_single_window" and train_start is not None:
            continue
        actual_rows, actual_sel, actual_rep = rt._build_fixed_oof_panel(
            all_records,
            calendar=calendar,
            train_end=calendar[-1],
            seq_len=512,
            pred_len=5,
            max_series=0,
            training_history_mode=mode,
            train_start=train_start,
        )
        expected_rows, expected_sel, expected_rep = _origin_main_build_fixed_oof_panel(
            all_records,
            calendar=calendar,
            train_end=calendar[-1],
            seq_len=512,
            pred_len=5,
            max_series=0,
            training_history_mode=mode,
            train_start=train_start,
        )
        assert actual_rows == expected_rows
        assert actual_sel == expected_sel
        assert actual_rep == expected_rep


def test_3b_oof_eval_panel_rejects_missing_signal_date_even_when_observed_above_min():
    """Standalone guard for OOF eval require_signal_date_bar=True (kills X3)."""
    calendar = _business_calendar(30)
    seq_len, pred_len = 20, 2
    sig_idx = 22
    signal_date = calendar[sig_idx]
    rec_ok = {
        "symbol": "A",
        "market_type": "LISTED",
        "dates": calendar,
        "close": [100.0 + i for i in range(30)],
        "open": [99.5 + i for i in range(30)],
    }
    # Missing ONLY signal_date itself: 19/20 = 0.95 >= OOF_MIN_PANEL_OBSERVED_RATIO (0.95),
    # and both entry_date (idx 23) and outcome_date (idx 24) ARE present.
    keep = [i for i in range(30) if i != sig_idx]
    rec_missing_sig = {
        "symbol": "MISSING_SIG",
        "market_type": "LISTED",
        "dates": [calendar[i] for i in keep],
        "close": [200.0 + i for i in keep],
        "open": [199.5 + i for i in keep],
    }
    context_rows, labels = rt._dense_oof_eval_panel(
        [rec_ok, rec_missing_sig],
        calendar=calendar,
        signal_date=signal_date,
        seq_len=seq_len,
        pred_len=pred_len,
    )
    assert {row["unique_id"] for row in context_rows} == {"A"}
    assert {row["unique_id"] for row in labels} == {"A"}
    assert "MISSING_SIG" not in {row["unique_id"] for row in context_rows}
    assert "MISSING_SIG" not in {row["unique_id"] for row in labels}


# ---------------------------------------------------------------------------
# Test 4: Serving signal_date bar missing -> unavailable (+ calendar guard & unknown fail-closed)
# ---------------------------------------------------------------------------
def test_4_serving_missing_signal_date_bar_and_fail_closed_guards(monkeypatch):
    seq_len, pred_len = 512, 5
    calendar, records = _three_stock_dataset(n_days=600, seq_len=seq_len)
    signal_date = calendar[-1]

    # B drops its final bar (signal_date), while A keeps signal_date.
    series_list = [
        {"symbol": "A", "dates": records[0]["dates"], "prices": records[0]["close"]},
        {"symbol": "B", "dates": records[1]["dates"][:-1], "prices": records[1]["close"][:-1]},
    ]
    fake_nf = _CapturingNF("PatchTST")
    monkeypatch.setattr(
        rt,
        "load_neuralforecast_artifact",
        lambda *_a, **_k: (
            fake_nf,
            {
                "seq_len": seq_len,
                "pred_len": pred_len,
                "sequence_window_semantic": SEQUENCE_WINDOW_SEMANTIC_CALENDAR_FFILL_V1,
            },
        ),
    )
    preds = rt.neuralforecast_batch_predict(
        model_name="PatchTST",
        series_list=series_list,
        horizon_used=pred_len,
        version="vNew",
        signal_date=signal_date,
    )
    by_sym = {row["symbol"]: row for row in preds}
    assert "error" not in by_sym["A"]
    assert by_sym["B"]["available"] is False
    assert by_sym["B"]["reason"] == "signal_date_bar_missing"
    assert by_sym["B"]["error"] == "signal_date_bar_missing"
    assert list(fake_nf.captured_dfs[0]["unique_id"].unique()) == ["A"]

    # Guard: serving calendar[-1] != signal_date -> entire batch unavailable, nf.predict not called.
    fake_nf2 = _CapturingNF("PatchTST")
    monkeypatch.setattr(
        rt,
        "load_neuralforecast_artifact",
        lambda *_a, **_k: (
            fake_nf2,
            {
                "seq_len": seq_len,
                "pred_len": pred_len,
                "sequence_window_semantic": SEQUENCE_WINDOW_SEMANTIC_CALENDAR_FFILL_V1,
            },
        ),
    )
    stale_series = [
        {"symbol": "A", "dates": records[0]["dates"][:-1], "prices": records[0]["close"][:-1]},
        {"symbol": "B", "dates": records[1]["dates"][:-1], "prices": records[1]["close"][:-1]},
    ]
    stale_preds = rt.neuralforecast_batch_predict(
        model_name="PatchTST",
        series_list=stale_series,
        horizon_used=pred_len,
        version="vNew",
        signal_date=signal_date,
    )
    assert fake_nf2.captured_dfs == []
    assert all(
        row["available"] is False
        and row["reason"] == "sequence_calendar_signal_date_missing"
        and row["error"] == "sequence_calendar_signal_date_missing"
        for row in stale_preds
    )

    # Guard: missing signal_date on v1 artifact -> entire batch unavailable.
    no_sig_preds = rt.neuralforecast_batch_predict(
        model_name="PatchTST",
        series_list=series_list,
        horizon_used=pred_len,
        version="vNew",
        signal_date=None,
    )
    assert all(row["error"] == "sequence_signal_date_missing" for row in no_sig_preds)

    # Guard: unknown sequence_window_semantic -> fail-closed ValueError.
    for bad in ("calendar_ffill_v999", "", "  ", 42):
        monkeypatch.setattr(
            rt,
            "load_neuralforecast_artifact",
            lambda *_a, _bad=bad, **_k: (
                fake_nf2,
                {"seq_len": seq_len, "pred_len": pred_len, "sequence_window_semantic": _bad},
            ),
        )
        with pytest.raises(ValueError, match="unsupported_sequence_window_semantic"):
            rt.neuralforecast_batch_predict(
                model_name="PatchTST",
                series_list=series_list,
                horizon_used=pred_len,
                version="vBad",
                signal_date=signal_date,
            )


# ---------------------------------------------------------------------------
# Test 5: oof_forward_extension passes dates + signal_date; new uses calendar, legacy unchanged
# ---------------------------------------------------------------------------
def test_5_forward_extension_passes_dates_and_branches_by_artifact_semantic(monkeypatch):
    seq_len, pred_len = 512, 5
    calendar, records = _three_stock_dataset(n_days=600, seq_len=seq_len)
    day = calendar[-6]
    sequence_map = {
        r["symbol"]: {"dates": r["dates"], "close": r["close"]}
        for r in records
    }

    # Verify _dated_prices_until and _prices_until contract
    d_a, p_a = fwd._dated_prices_until(sequence_map["A"], day)
    assert d_a[-1] == day
    assert len(d_a) == len(p_a)
    assert fwd._prices_until(sequence_map["A"], day) == p_a

    # Build the exact series_list oof_forward_extension constructs for PatchTST/iTransformer
    symbols = ["A", "B", "C"]
    series_list = []
    for sym in symbols:
        dates_u, prices_u = fwd._dated_prices_until(sequence_map[sym], day)
        series_list.append({"symbol": sym, "dates": dates_u, "prices": prices_u})

    # New semantic artifact -> calendar-aligned window (A, B scored with ffill; C unavailable)
    nf_new = _CapturingNF("PatchTST")
    monkeypatch.setattr(
        rt,
        "load_neuralforecast_artifact",
        lambda *_a, **_k: (
            nf_new,
            {
                "seq_len": seq_len,
                "pred_len": pred_len,
                "sequence_window_semantic": SEQUENCE_WINDOW_SEMANTIC_CALENDAR_FFILL_V1,
            },
        ),
    )
    preds_new = rt.neuralforecast_batch_predict(
        model_name="PatchTST",
        series_list=series_list,
        horizon_used=pred_len,
        version="vNew",
        signal_date=day,
    )
    by_sym_new = {row["symbol"]: row for row in preds_new}
    assert by_sym_new["A"].get("forecast_pct") is not None
    assert by_sym_new["B"].get("forecast_pct") is not None
    assert by_sym_new["C"].get("forecast_pct") is None
    assert by_sym_new["C"]["reason"] == "sequence_window_observed_below_min"

    # Match OOF eval window for A and B on the same day
    oof_rows, _ = rt._dense_oof_eval_panel(
        records, calendar=calendar, signal_date=day, seq_len=seq_len, pred_len=pred_len
    )
    oof_by_uid = _extract_by_uid(oof_rows)
    served_by_uid = {
        str(uid): group.sort_values("ds")["y"].astype(float).tolist()
        for uid, group in nf_new.captured_dfs[0].groupby("unique_id", sort=False)
    }
    assert served_by_uid["A"] == oof_by_uid["A"]
    assert served_by_uid["B"] == oof_by_uid["B"]

    # Legacy artifact -> unchanged close[-seq_len:] behavior (all 3 scored, identical to price-only)
    nf_old_with_dates = _CapturingNF("PatchTST")
    monkeypatch.setattr(
        rt,
        "load_neuralforecast_artifact",
        lambda *_a, **_k: (nf_old_with_dates, {"seq_len": seq_len, "pred_len": pred_len}),
    )
    preds_old_with_dates = rt.neuralforecast_batch_predict(
        model_name="PatchTST",
        series_list=series_list,
        horizon_used=pred_len,
        version="vOld",
        signal_date=day,
    )
    nf_old_prices_only = _CapturingNF("PatchTST")
    monkeypatch.setattr(
        rt,
        "load_neuralforecast_artifact",
        lambda *_a, **_k: (nf_old_prices_only, {"seq_len": seq_len, "pred_len": pred_len}),
    )
    preds_old_prices_only = rt.neuralforecast_batch_predict(
        model_name="PatchTST",
        series_list=[{"symbol": s["symbol"], "prices": s["prices"]} for s in series_list],
        horizon_used=pred_len,
        version="vOld",
    )
    assert preds_old_with_dates == preds_old_prices_only
    assert all(row.get("forecast_pct") is not None for row in preds_old_with_dates)


def test_forward_extension_source_passes_dates_and_signal_date():
    src = Path(fwd.__file__).read_text(encoding="utf-8")
    assert "_dated_prices_until(" in src
    assert '"dates": dates_u' in src
    assert "signal_date=day" in src


# ---------------------------------------------------------------------------
# Additional contract checks: wrapper forwarding, modal_app wiring, contract mirror, metadata
# ---------------------------------------------------------------------------
def test_wrappers_and_modal_app_forward_signal_date(monkeypatch):
    seen = []

    def fake_predict(**kwargs):
        seen.append(kwargs)
        return []

    monkeypatch.setattr(patchtst_universal, "neuralforecast_batch_predict", fake_predict)
    monkeypatch.setattr(itransformer_universal, "neuralforecast_batch_predict", fake_predict)
    patchtst_universal.patchtst_batch_predict([], signal_date="2026-12-04")
    itransformer_universal.itransformer_batch_predict([], signal_date="2026-12-04")
    assert [c["signal_date"] for c in seen] == ["2026-12-04", "2026-12-04"]

    # AST-level audit of EVERY patchtst_batch_predict / itransformer_batch_predict call in modal_app.py (kills X6).
    modal_path = Path(__file__).resolve().parents[1] / "modal_app.py"
    tree = ast.parse(modal_path.read_text(encoding="utf-8"), filename=str(modal_path))
    target_callees = {"patchtst_batch_predict", "itransformer_batch_predict"}

    calls_found: list[tuple[str, str, bool]] = []

    class _Visitor(ast.NodeVisitor):
        def __init__(self) -> None:
            self._scope: list[str] = []

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            self._scope.append(node.name)
            self.generic_visit(node)
            self._scope.pop()

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            self._scope.append(node.name)
            self.generic_visit(node)
            self._scope.pop()

        def visit_Call(self, node: ast.Call) -> None:
            callee = (
                node.func.id
                if isinstance(node.func, ast.Name)
                else (node.func.attr if isinstance(node.func, ast.Attribute) else None)
            )
            if callee in target_callees:
                kw_map = {kw.arg: kw.value for kw in node.keywords if kw.arg is not None}
                has_sig = "signal_date" in kw_map and not (
                    isinstance(kw_map["signal_date"], ast.Constant) and kw_map["signal_date"].value is None
                )
                calls_found.append((".".join(self._scope), callee, has_sig))
            self.generic_visit(node)

    _Visitor().visit(tree)
    expected_scopes = [
        ("_compute_pipeline_prediction_bundle._patchtst", "patchtst_batch_predict"),
        ("_compute_pipeline_prediction_bundle._itransformer", "itransformer_batch_predict"),
        ("_compute_pipeline_prediction_bundle._active8_sequence_shadows", "patchtst_batch_predict"),
        ("_compute_pipeline_prediction_bundle._active8_sequence_shadows", "itransformer_batch_predict"),
        ("patchtst_universal_predict", "patchtst_batch_predict"),
        ("itransformer_universal_predict", "itransformer_batch_predict"),
    ]
    assert [(scope, callee) for scope, callee, _ in calls_found] == expected_scopes
    missing = [(scope, callee) for scope, callee, has_sig in calls_found if not has_sig]
    assert missing == [], f"modal_app.py calls missing signal_date: {missing}"


def test_sequence_semantic_contract_mirror_and_resolver():
    root = Path(__file__).resolve().parents[2]
    assert (
        (root / "ml-service/app/sequence_semantic_contract.py").read_bytes()
        == (root / "ml-controller/services/sequence_semantic_contract.py").read_bytes()
    )
    assert resolve_sequence_window_semantic(None) is None
    assert resolve_sequence_window_semantic({}) is None
    assert resolve_sequence_window_semantic({"sequence_window_semantic": None}) is None
    assert (
        resolve_sequence_window_semantic({"sequence_window_semantic": "calendar_ffill_v1"})
        == SEQUENCE_WINDOW_SEMANTIC_CALENDAR_FFILL_V1
    )
    with pytest.raises(ValueError, match="unsupported_sequence_window_semantic"):
        resolve_sequence_window_semantic({"sequence_window_semantic": "unknown"})


@pytest.mark.parametrize("history_mode", ["full_pit_history", "minimum_single_window"])
def test_newly_trained_artifact_metadata_matches_training_window_semantic(monkeypatch, history_mode):
    dates = _business_calendar(60)
    records = [
        {
            "symbol": f"S{i:02d}",
            "market_type": "LISTED",
            "dates": dates,
            "close": [100.0 + i + j * 0.1 for j in range(60)],
            "open": [99.5 + i + j * 0.1 for j in range(60)],
        }
        for i in range(12)
    ]
    monkeypatch.setattr(rt, "_get_bucket", lambda: object())
    monkeypatch.setattr(rt, "load_sequence_dataset", lambda _p: SimpleNamespace(records=records, source="local:fixture"))
    monkeypatch.setattr(rt, "_train_nf", lambda rows, **_k: (object(), pd.DataFrame(rows)))
    monkeypatch.setattr(
        rt,
        "_predict_horizon_by_id_with_column",
        lambda _nf, df, **_k: (df.groupby("unique_id").y.last().to_dict(), "PatchTST"),
    )
    monkeypatch.setattr(rt, "collect_prep_lineage", lambda *_a, **_k: {})
    monkeypatch.setattr(rt, "data_slice_report", lambda **_k: {})
    monkeypatch.setattr(
        rt,
        "_save_nf_artifact",
        lambda _b, _nf, **k: {
            "artifact_path": "local:model",
            "metadata_path": "local:meta",
            "checksum": "test",
            "metadata": k["metadata"],
        },
    )
    result = rt.train_neuralforecast_sequence_artifact(
        {
            "generation_mode": "local_full_fit",
            "oof_training_history_mode": history_mode,
            "run_date": dates[-1],
            "as_of_date": dates[-1],
            "seq_len": 8,
            "pred_len": 5,
            "max_steps": 1,
            "validation_folds": 3,
            "max_series": 12,
        },
        model_name="PatchTST",
    )
    if history_mode == "full_pit_history":
        assert result["metadata"]["sequence_window_semantic"] == SEQUENCE_WINDOW_SEMANTIC_CALENDAR_FFILL_V1
    else:
        assert "sequence_window_semantic" not in result["metadata"]
