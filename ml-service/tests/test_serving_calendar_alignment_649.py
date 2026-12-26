"""Card #649 tests: TimeXer & ALSTM serving calendar alignment and fail-closed checks.

Covers SPEC §4.1 (both models for every scenario) and guards all four §4.2 mutations:
1. Normal calendar -> bit-for-bit identical output vs legacy union baseline.
2. 3%-stock non-canonical date -> dropped into `dropped_sessions`; TimeXer marks only
   affected symbol `timexer_window_session_not_canonical` (no exception) and keeps other
   stocks' staleness accurate; ALSTM drops the date and scores all stocks bit-for-bit
   identically to the clean panel (including the 3% stock).
3. Whole day missing within recent 60 sessions -> whole-batch unavailable
   `serving_calendar_session_missing` with `missing_sessions` (no exception).
4. 0050 missing signal_date -> whole-batch unavailable `serving_calendar_reference_missing`
   (no fallback to other symbols).
5. `expected_sessions` omitted or empty -> whole-batch unavailable
   `serving_calendar_reference_missing`.
6. TimeXer `predict_forward` uses `canonical_session_calendar` and does not raise on
   non-canonical window dates.
7. Local read-only replay script `scripts/replay_serving_calendar_649.py`.
"""
from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path

import numpy as np
import pytest

torch = pytest.importorskip("torch")
pl = pytest.importorskip("polars")

from app import alstm_family as alstm_fam  # noqa: E402
from app import alstm_training  # noqa: E402
from app import timexer_forward  # noqa: E402
from app import timexer_inference  # noqa: E402
from app import timexer_runtime  # noqa: E402
from app.features import FEATURE_COLS  # noqa: E402
from app.sequence_training import (  # noqa: E402
    SERVING_CALENDAR_REFERENCE_MISSING,
    SERVING_CALENDAR_SESSION_MISSING,
    canonical_session_calendar,
    dropped_window_sessions,
    validate_serving_calendar,
)

N_STOCKS = 40  # 1/40 = 2.5% (< 20% canonical threshold; also >= 10 stocks so min_obs=10)
TIMEXER_SETTINGS = {**timexer_runtime.ARCHITECTURE, "official_commit": timexer_runtime.OFFICIAL_COMMIT}


def _trading_days(n: int, *, start: str = "2025-01-02") -> list[str]:
    """Weekday dates only so we can inject a weekend date as a 3% non-canonical date."""
    out: list[str] = []
    cur = np.datetime64(start)
    while len(out) < n:
        # 1970-01-01 was Thursday (offset 3 -> Mon=0..Sun=6)
        dow = (cur.astype("datetime64[D]").astype(int) + 3) % 7
        if dow < 5:
            out.append(str(cur))
        cur = cur + np.timedelta64(1, "D")
    return out


def _weekend_between(a: str, b: str) -> str:
    cur = np.datetime64(a) + np.timedelta64(1, "D")
    end = np.datetime64(b)
    while cur < end:
        dow = (cur.astype("datetime64[D]").astype(int) + 3) % 7
        if dow >= 5:
            return str(cur)
        cur = cur + np.timedelta64(1, "D")
    raise AssertionError(f"no weekend between {a} and {b}")


class _FakeTimexerModel:
    """Deterministic lightweight replacement for official TimeXer model (CPU-safe)."""

    def __call__(self, x, *_args):
        # x: [batch, seq_len, channels] -> [batch, pred_len, 1]
        last = x[:, -1:, -1:]
        mean = x[:, :, -1:].mean(dim=1, keepdim=True)
        out = (last * 0.25 + mean * 0.1).expand(-1, 5, 1)
        return out


class _Bucket:
    def __init__(self, objects: dict[str, bytes]):
        self.objects = dict(objects)
        self.downloads: list[str] = []

    def blob(self, path: str):
        bucket = self

        class _Blob:
            def download_as_bytes(self):
                bucket.downloads.append(path)
                return bucket.objects[path]

        return _Blob()


def _timexer_fixture(
    monkeypatch,
    *,
    days: list[str],
    symbols: list[str],
    weird_symbol: str | None = None,
    weird_date: str | None = None,
    drop_day_all: str | None = None,
    stale_gap_symbol: str | None = None,
    stale_gap_day: str | None = None,
):
    rng = np.random.default_rng(7)
    series_list = []
    shard_syms = []
    shard_dates = []
    shard_X = []
    n_feat = len(FEATURE_COLS)
    for idx, sym in enumerate(symbols):
        sym_days = [d for d in days if d != drop_day_all]
        if sym == weird_symbol and weird_date is not None:
            sym_days = sorted(set(sym_days) | {weird_date})
        base = 50.0 + idx * 0.5
        prices = [float(base + 0.1 * i) for i in range(len(sym_days))]
        series_list.append({
            "symbol": sym,
            "price_basis": "finlab_adjusted_close",
            "dates": sym_days,
            "prices": prices,
        })
        for d_i, d in enumerate(sym_days):
            if sym == stale_gap_symbol and d == stale_gap_day:
                continue  # 1-session exogenous gap on a canonical day
            shard_syms.append(sym)
            shard_dates.append(d)
            shard_X.append(rng.normal(0.0, 0.1, size=n_feat).astype(np.float32) + idx * 0.01 + d_i * 1e-4)

    shard_buf = io.BytesIO()
    np.savez_compressed(
        shard_buf,
        symbols=np.array(shard_syms),
        dates=np.array(shard_dates),
        X=np.stack(shard_X).astype(np.float32),
    )
    prefix = "universal/oof_forward_prep_v2/2026-10-05-test649"
    shard_path = f"{prefix}/prep/batch_0.npz"
    names_path = f"{prefix}/prep/feature_names.json"
    names_raw = json.dumps(list(FEATURE_COLS)).encode()
    signal_date = days[-1]
    receipt = {
        "business_date": signal_date,
        "output_gcs_prefix": prefix,
        "status": "ready",
        "training_dispatched": False,
        "feature_semantic_version": "formal137-pit-asof-source-quality-v3",
        "feature_imputation_semantic": "prior_252_row_median_then_zero_v2",
        "batch_count": 1,
        "feature_names_path": names_path,
        "output_checksums": {
            shard_path: hashlib.sha256(shard_buf.getvalue()).hexdigest(),
            names_path: hashlib.sha256(names_raw).hexdigest(),
        },
    }
    receipt["receipt_checksum"] = hashlib.sha256(json.dumps(receipt, sort_keys=True).encode()).hexdigest()
    meta = {
        "schema_version": timexer_runtime.SCHEMA + "-metadata",
        "version": "v-test",
        "artifact_path": "model.pt",
        "checksum": "a" * 64,
        "seq_len": 168,
        "pred_len": 5,
        "raw_score_semantic_version": timexer_runtime.SCORE_SEMANTIC,
        "train_range": [days[0], days[100]],
        "training_label_known_max": days[100],
        "timexer": {
            "variant": "exo137",
            "official_commit": timexer_runtime.OFFICIAL_COMMIT,
            "architecture": timexer_runtime.ARCHITECTURE,
            "inference_device": "cuda",
            "matmul_precision": "high",
            "feature_history_schema": "formal137-pit-asof-source-quality-v3",
            "max_exogenous_staleness_sessions": 1,
        },
    }
    bucket = _Bucket({
        f"{prefix}/prep/immutable_receipt.json": json.dumps(receipt).encode(),
        shard_path: shard_buf.getvalue(),
        names_path: names_raw,
        "model.json": json.dumps(meta).encode(),
        "model.pt": b"fake-checkpoint",
    })
    feature_source = {
        "schema_version": "timexer-feature-source-v1",
        "signal_date": signal_date,
        "status": "ready",
        "training_dispatched": False,
        "source_gcs_prefix": prefix,
        "source_receipt_checksum": receipt["receipt_checksum"],
    }
    identity = {
        "model": "TimeXer",
        "version": "v-test",
        "artifact_id": "TimeXer:v-test",
        "artifact_path": "model.pt",
        "metadata_path": "model.json",
        "checksum": "a" * 64,
    }

    monkeypatch.setattr(torch.cuda, "is_available", lambda: True)
    monkeypatch.setattr(torch.cuda, "empty_cache", lambda: None)
    monkeypatch.setattr(timexer_inference, "load_checkpoint", lambda *a, **kw: (_FakeTimexerModel(), dict(TIMEXER_SETTINGS)))
    # Run predict_asof on cpu inside unit test while keeping batch_predict's cuda gate tested
    orig_predict_asof = timexer_runtime.predict_asof
    monkeypatch.setattr(
        timexer_inference,
        "predict_asof",
        lambda model, **kw: orig_predict_asof(model, **{**kw, "device": "cpu"}),
    )
    return bucket, series_list, identity, feature_source, signal_date


# ===================================================================== TimeXer tests


def test_timexer_normal_calendar_is_bit_identical_to_legacy_union(monkeypatch):
    days = _trading_days(180)
    symbols = [f"{2000 + i}" for i in range(N_STOCKS)]
    bucket, series_list, identity, feature_source, signal_date = _timexer_fixture(
        monkeypatch, days=days, symbols=symbols
    )
    results, receipt = timexer_inference.batch_predict_with_receipt(
        series_list=series_list,
        artifact_identity=identity,
        feature_source=feature_source,
        signal_date=signal_date,
        version="v-test",
        bucket=bucket,
        expected_sessions=days,
    )
    assert receipt["calendar_status"] == "ok"
    assert receipt["calendar_sessions"] == len(days)
    assert receipt["dropped_sessions"] == []
    assert receipt["missing_sessions"] == []
    assert receipt["reason_counts"] == {}
    assert receipt["scored"] == N_STOCKS

    # Compare bit-for-bit against direct union-calendar predict_asof
    histories = {r["symbol"]: (r["dates"], r["prices"]) for r in series_list}
    union_cal = sorted({d for dates, _ in histories.values() for d in dates})
    with np.load(io.BytesIO(bucket.objects[f"{feature_source['source_gcs_prefix']}/prep/batch_0.npz"]), allow_pickle=True) as z:
        s_sym, s_dt, s_X = z["symbols"].astype(str), z["dates"].astype(str), z["X"].astype(np.float32)
    features = {}
    for sym in symbols:
        m = (s_sym == sym) & (s_dt <= signal_date)
        o = np.argsort(s_dt[m], kind="stable")
        features[sym] = (s_dt[m][o], s_X[m][o])
    legacy = timexer_runtime.predict_asof(
        _FakeTimexerModel(),
        settings=TIMEXER_SETTINGS,
        exogenous=True,
        histories=histories,
        feature_histories=features,
        calendar=union_cal,
        symbols=symbols,
        signal_date=signal_date,
        device="cpu",
    )
    legacy_by_sym = {r["symbol"]: r["raw_score"] for r in legacy}
    for row in results:
        assert row["available"] is True
        assert row["raw_score"] == legacy_by_sym[row["symbol"]]
        assert row["forecast_pct"] == legacy_by_sym[row["symbol"]]


def test_timexer_three_percent_weird_date_marks_only_affected_stock_and_preserves_staleness(monkeypatch):
    days = _trading_days(180)
    symbols = [f"{2000 + i}" for i in range(N_STOCKS)]
    # Pick a Friday -> Monday gap inside the recent 60 days and inject Saturday for only 1/40 (2.5%) stock.
    idx_fri = next(
        i for i in range(130, 175)
        if (np.datetime64(days[i + 1]) - np.datetime64(days[i])).astype(int) >= 3
    )
    weird_date = _weekend_between(days[idx_fri], days[idx_fri + 1])
    # Stock 2001 has a 1-session feature gap on Monday (days[idx_fri + 1]).
    # Under legacy union calendar, Saturday sits between Friday & Monday -> age = 2 > 1 -> falsely unavailable!
    # Under canonical_session_calendar, Saturday is dropped -> age = 1 <= 1 -> scores normally!
    bucket_clean, series_clean, identity, feature_source_clean, signal_date = _timexer_fixture(
        monkeypatch, days=days, symbols=symbols, stale_gap_symbol="2001", stale_gap_day=days[idx_fri + 1]
    )
    clean_rows, _ = timexer_inference.batch_predict_with_receipt(
        series_list=series_clean, artifact_identity=identity, feature_source=feature_source_clean,
        signal_date=signal_date, version="v-test", bucket=bucket_clean, expected_sessions=days,
    )
    clean_scores = {r["symbol"]: r["raw_score"] for r in clean_rows}
    assert clean_scores["2001"] is not None

    bucket, series_list, identity, feature_source, signal_date = _timexer_fixture(
        monkeypatch,
        days=days,
        symbols=symbols,
        weird_symbol="2000",
        weird_date=weird_date,
        stale_gap_symbol="2001",
        stale_gap_day=days[idx_fri + 1],
    )
    rows, receipt = timexer_inference.batch_predict_with_receipt(
        series_list=series_list,
        artifact_identity=identity,
        feature_source=feature_source,
        signal_date=signal_date,
        version="v-test",
        bucket=bucket,
        expected_sessions=days,
    )
    by_sym = {r["symbol"]: r for r in rows}
    assert receipt["calendar_status"] == "ok"
    assert receipt["dropped_sessions"] == [weird_date]
    assert receipt["missing_sessions"] == []
    assert receipt["reason_counts"] == {"timexer_window_session_not_canonical": 1}
    assert by_sym["2000"]["available"] is False
    assert by_sym["2000"]["reason"] == "timexer_window_session_not_canonical"
    assert by_sym["2000"]["raw_score"] is None
    # Stock 2001 (with 1-day feature gap across weekend) MUST STILL BE AVAILABLE (proves union is not used!)
    assert by_sym["2001"]["available"] is True
    for sym in symbols[1:]:
        assert by_sym[sym]["available"] is True
        assert by_sym[sym]["raw_score"] == clean_scores[sym]


def test_timexer_whole_day_missing_returns_whole_batch_unavailable_without_raising(monkeypatch):
    days = _trading_days(180)
    symbols = [f"{2000 + i}" for i in range(N_STOCKS)]
    missing_day = days[-10]  # inside recent 60 sessions
    bucket, series_list, identity, feature_source, signal_date = _timexer_fixture(
        monkeypatch, days=days, symbols=symbols, drop_day_all=missing_day
    )
    rows, receipt = timexer_inference.batch_predict_with_receipt(
        series_list=series_list,
        artifact_identity=identity,
        feature_source=feature_source,
        signal_date=signal_date,
        version="v-test",
        bucket=bucket,
        expected_sessions=days,
    )
    assert len(rows) == N_STOCKS
    assert all(r["available"] is False for r in rows)
    assert {r["reason"] for r in rows} == {SERVING_CALENDAR_SESSION_MISSING}
    assert {r["error"] for r in rows} == {SERVING_CALENDAR_SESSION_MISSING}
    assert all(r["missing_sessions"] == [missing_day] for r in rows)
    assert receipt["calendar_status"] == SERVING_CALENDAR_SESSION_MISSING
    assert receipt["missing_sessions"] == [missing_day]
    assert receipt["reason_counts"] == {SERVING_CALENDAR_SESSION_MISSING: N_STOCKS}
    assert "model.pt" not in bucket.downloads


@pytest.mark.parametrize("bad_expected", [None, [], "missing_signal_day"])
def test_timexer_missing_or_stale_0050_reference_returns_whole_batch_unavailable(monkeypatch, bad_expected):
    days = _trading_days(180)
    symbols = [f"{2000 + i}" for i in range(N_STOCKS)]
    bucket, series_list, identity, feature_source, signal_date = _timexer_fixture(
        monkeypatch, days=days, symbols=symbols
    )
    expected = days[:-1] if bad_expected == "missing_signal_day" else bad_expected
    rows, receipt = timexer_inference.batch_predict_with_receipt(
        series_list=series_list,
        artifact_identity=identity,
        feature_source=feature_source,
        signal_date=signal_date,
        version="v-test",
        bucket=bucket,
        expected_sessions=expected,
    )
    assert len(rows) == N_STOCKS
    assert all(r["available"] is False for r in rows)
    assert {r["reason"] for r in rows} == {SERVING_CALENDAR_REFERENCE_MISSING}
    assert {r["error"] for r in rows} == {SERVING_CALENDAR_REFERENCE_MISSING}
    assert receipt["calendar_status"] == SERVING_CALENDAR_REFERENCE_MISSING
    assert receipt["reason_counts"] == {SERVING_CALENDAR_REFERENCE_MISSING: N_STOCKS}
    assert "model.pt" not in bucket.downloads


def test_timexer_forward_uses_canonical_calendar_and_skips_only_non_canonical_stock(monkeypatch):
    days = _trading_days(180)
    symbols = [f"{2000 + i}" for i in range(N_STOCKS)]
    idx_fri = next(
        i for i in range(130, 175)
        if (np.datetime64(days[i + 1]) - np.datetime64(days[i])).astype(int) >= 3
    )
    weird_date = _weekend_between(days[idx_fri], days[idx_fri + 1])
    bucket, series_list, identity, feature_source, signal_date = _timexer_fixture(
        monkeypatch,
        days=days,
        symbols=symbols,
        weird_symbol="2000",
        weird_date=weird_date,
        stale_gap_symbol="2001",
        stale_gap_day=days[idx_fri + 1],
    )
    # Remove feature_names.json from output_checksums? Keep shard only for forward's loop over output_checksums
    prefix = feature_source["source_gcs_prefix"]
    receipt = json.loads(bucket.objects[f"{prefix}/prep/immutable_receipt.json"])
    shard_path = f"{prefix}/prep/batch_0.npz"
    receipt = {k: v for k, v in receipt.items() if k != "receipt_checksum"}
    receipt["output_checksums"] = {shard_path: receipt["output_checksums"][shard_path]}
    receipt["receipt_checksum"] = hashlib.sha256(json.dumps(receipt, sort_keys=True).encode()).hexdigest()
    bucket.objects[f"{prefix}/prep/immutable_receipt.json"] = json.dumps(receipt).encode()

    monkeypatch.setattr(timexer_runtime, "load_checkpoint", lambda *a, **kw: (_FakeTimexerModel(), dict(TIMEXER_SETTINGS)))
    orig_predict_asof = timexer_runtime.predict_asof
    monkeypatch.setattr(
        timexer_runtime,
        "predict_asof",
        lambda model, **kw: orig_predict_asof(model, **{**kw, "device": "cpu"}),
    )

    sequence = {r["symbol"]: {"dates": r["dates"], "close": r["prices"]} for r in series_list}
    rows_arr = {"dates": np.array([signal_date] * N_STOCKS), "symbols": np.array(symbols)}
    scores = timexer_forward.predict_forward(
        bucket=bucket,
        prep={"source_gcs_prefix": prefix, "source_receipt_checksum": receipt["receipt_checksum"]},
        sequence=sequence,
        rows=rows_arr,
        source=identity,
        train_end=days[100],
    )
    assert np.isnan(scores[0])  # stock 2000 had non-canonical weekend date -> NaN, no exception
    assert np.isfinite(scores[1])  # stock 2001 had 1-day feature gap -> still valid under canonical calendar
    assert np.isfinite(scores[1:]).all()


# ===================================================================== ALSTM tests


def _alstm_payloads(days: list[str], symbols: list[str], *, weird_symbol=None, weird_date=None, drop_day_all=None, seed=11):
    rng = np.random.default_rng(seed)
    base_close = 50.0 * np.exp(np.cumsum(rng.normal(0.0, 0.015, (len(days), len(symbols))), axis=0))
    base_vol = rng.integers(1_000, 10_000, (len(days), len(symbols))).astype(float)
    payloads = []
    for j, sym in enumerate(symbols):
        prices = []
        for i, d in enumerate(days):
            if d == drop_day_all:
                continue
            c = float(base_close[i, j])
            v = float(base_vol[i, j])
            prices.append({
                "date": d,
                "close": c,
                "adj_close": c * 1.1,
                "open": c * 0.99,
                "adj_open": c * 0.99 * 1.1,
                "high": c * 1.02,
                "low": c * 0.97,
                "volume": v,
                "value": v * c,
            })
        if sym == weird_symbol and weird_date is not None:
            prices.append({
                "date": weird_date,
                "close": 999.0,
                "adj_close": 999.0,
                "open": 999.0,
                "adj_open": 999.0,
                "high": 999.0,
                "low": 999.0,
                "volume": 5000.0,
                "value": 5000.0 * 999.0,
            })
            prices.sort(key=lambda r: r["date"])
        payloads.append({"symbol": sym, "prices": prices})
    return payloads


def _alstm_model_and_stats():
    torch.manual_seed(0)
    model = alstm_fam.build_model({"hidden_size": 8, "num_layers": 1})
    model.eval()
    stats = {"median": [0.0] * 360, "scale": [1.0] * 360}
    return model, stats


def test_alstm_normal_calendar_is_bit_identical_to_legacy_union():
    days = _trading_days(90)
    symbols = [f"{3000 + i}" for i in range(N_STOCKS)]
    payloads = _alstm_payloads(days, symbols)
    model, stats = _alstm_model_and_stats()

    results, receipt = alstm_fam.predict_payloads(
        model, stats, payloads, signal_date=days[-1], expected_sessions=days
    )
    assert receipt["calendar_status"] == "ok"
    assert receipt["calendar_sessions"] == len(days)
    assert receipt["dropped_sessions"] == []
    assert receipt["missing_sessions"] == []
    assert receipt["reason_counts"] == {}
    assert receipt["scored"] == N_STOCKS

    # Compare bit-for-bit against legacy union panel
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "replay_649", Path(__file__).resolve().parents[1] / "scripts" / "replay_serving_calendar_649.py"
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    old_panel, old_cal, _ = mod._legacy_alstm_panel(payloads, signal_date=days[-1])
    win = alstm_fam.Windows(old_panel, np.arange(N_STOCKS, dtype=np.int64), np.full(N_STOCKS, alstm_fam.PAD + len(old_cal) - 1, dtype=np.int64))
    win.set_norm(stats["median"], stats["scale"])
    legacy_scores = alstm_fam.predict(model, win, np.arange(N_STOCKS, dtype=np.int64)).tolist()
    for row, expected_raw in zip(results, legacy_scores, strict=True):
        assert row["available"] is True
        assert row["raw_score"] == float(expected_raw)


def test_alstm_three_percent_weird_date_dropped_and_all_stocks_match_clean_panel_bit_for_bit():
    days = _trading_days(90)
    symbols = [f"{3000 + i}" for i in range(N_STOCKS)]
    idx_fri = next(
        i for i in range(40, 85)
        if (np.datetime64(days[i + 1]) - np.datetime64(days[i])).astype(int) >= 3
    )
    weird_date = _weekend_between(days[idx_fri], days[idx_fri + 1])
    model, stats = _alstm_model_and_stats()

    clean_payloads = _alstm_payloads(days, symbols)
    clean_results, _ = alstm_fam.predict_payloads(
        model, stats, clean_payloads, signal_date=days[-1], expected_sessions=days
    )

    weird_payloads = _alstm_payloads(days, symbols, weird_symbol="3000", weird_date=weird_date)
    weird_results, receipt = alstm_fam.predict_payloads(
        model, stats, weird_payloads, signal_date=days[-1], expected_sessions=days
    )
    assert receipt["calendar_status"] == "ok"
    assert receipt["dropped_sessions"] == [weird_date]
    assert receipt["missing_sessions"] == []
    assert receipt["scored"] == N_STOCKS
    # Every single stock — INCLUDING stock 3000 that had a bar on weird_date — matches clean bit-for-bit!
    assert weird_results == clean_results


def test_alstm_whole_day_missing_returns_whole_batch_unavailable_without_raising():
    days = _trading_days(90)
    symbols = [f"{3000 + i}" for i in range(N_STOCKS)]
    missing_day = days[-12]
    payloads = _alstm_payloads(days, symbols, drop_day_all=missing_day)
    model, stats = _alstm_model_and_stats()

    results, receipt = alstm_fam.predict_payloads(
        model, stats, payloads, signal_date=days[-1], expected_sessions=days
    )
    assert len(results) == N_STOCKS
    assert all(r["available"] is False for r in results)
    assert {r["error"] for r in results} == {SERVING_CALENDAR_SESSION_MISSING}
    assert {r["reason"] for r in results} == {SERVING_CALENDAR_SESSION_MISSING}
    assert all(r["missing_sessions"] == [missing_day] for r in results)
    assert receipt["calendar_status"] == SERVING_CALENDAR_SESSION_MISSING
    assert receipt["missing_sessions"] == [missing_day]
    assert receipt["reason_counts"] == {SERVING_CALENDAR_SESSION_MISSING: N_STOCKS}
    assert receipt["scored"] == 0


@pytest.mark.parametrize("bad_expected", [None, [], "missing_signal_day"])
def test_alstm_missing_or_stale_0050_reference_returns_whole_batch_unavailable(bad_expected):
    days = _trading_days(90)
    symbols = [f"{3000 + i}" for i in range(N_STOCKS)]
    payloads = _alstm_payloads(days, symbols)
    model, stats = _alstm_model_and_stats()
    expected = days[:-1] if bad_expected == "missing_signal_day" else bad_expected

    results, receipt = alstm_fam.predict_payloads(
        model, stats, payloads, signal_date=days[-1], expected_sessions=expected
    )
    assert len(results) == N_STOCKS
    assert all(r["available"] is False for r in results)
    assert {r["error"] for r in results} == {SERVING_CALENDAR_REFERENCE_MISSING}
    assert {r["reason"] for r in results} == {SERVING_CALENDAR_REFERENCE_MISSING}
    assert receipt["calendar_status"] == SERVING_CALENDAR_REFERENCE_MISSING
    assert receipt["reason_counts"] == {SERVING_CALENDAR_REFERENCE_MISSING: N_STOCKS}
    assert receipt["scored"] == 0


def test_alstm_batch_predict_forwards_expected_sessions_fail_closed(monkeypatch):
    days = _trading_days(90)
    symbols = [f"{3000 + i}" for i in range(N_STOCKS)]
    payloads = _alstm_payloads(days, symbols)
    model, stats = _alstm_model_and_stats()
    monkeypatch.setattr(alstm_training, "load_serving_model", lambda bucket, entry: (model, stats))
    res = alstm_training.alstm_batch_predict(
        payloads, signal_date=days[-1], entry={"version": "v1"}, bucket=object(), expected_sessions=None
    )
    assert res["n_success"] == 0
    assert res["receipt"]["calendar_status"] == SERVING_CALENDAR_REFERENCE_MISSING


# ===================================================================== Shared helper & replay script tests


def test_timexer_suspended_stock_old_dates_outside_168_window_produce_empty_dropped_sessions(monkeypatch):
    """Card #649 F2: suspended stock with long history reaching years before the last 168
    canonical sessions must NOT pollute dropped_sessions; rogue date INSIDE the 168-session
    window MUST be reported identically by both inference and replay."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "replay_649_f2", Path(__file__).resolve().parents[1] / "scripts" / "replay_serving_calendar_649.py"
    )
    replay_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(replay_mod)

    old_pre_history = _trading_days(120, start="2023-01-03")
    recent_days = _trading_days(180, start="2025-01-02")
    symbols = [f"{2000 + i}" for i in range(N_STOCKS)]

    bucket, series_list, identity, feature_source, signal_date = _timexer_fixture(
        monkeypatch, days=recent_days, symbols=symbols
    )
    # Give stock 2000 an extra 120 older pre-2025 trading days (mimicking a suspended stock whose
    # 1024-bar lookback reaches older dates where <20% of today's universe has bars).
    series_list[0]["dates"] = old_pre_history + series_list[0]["dates"]
    series_list[0]["prices"] = [45.0] * len(old_pre_history) + series_list[0]["prices"]

    rows, receipt = timexer_inference.batch_predict_with_receipt(
        series_list=series_list,
        artifact_identity=identity,
        feature_source=feature_source,
        signal_date=signal_date,
        version="v-test",
        bucket=bucket,
        expected_sessions=recent_days,
    )
    assert receipt["calendar_status"] == "ok"
    assert receipt["dropped_sessions"] == []
    assert all(r["available"] is True for r in rows)

    replay_res = replay_mod._replay_timexer_day(
        series_list, signal_date=signal_date, expected_sessions=recent_days
    )
    assert replay_res["dropped_sessions"] == []
    assert replay_res["dropped_sessions_count"] == 0
    assert replay_res["score_diff_stocks"] == 0

    # Now add a rogue date INSIDE the recent 168-session window -> BOTH inference & replay report it.
    idx_fri = next(
        i for i in range(130, 175)
        if (np.datetime64(recent_days[i + 1]) - np.datetime64(recent_days[i])).astype(int) >= 3
    )
    rogue_in_window = _weekend_between(recent_days[idx_fri], recent_days[idx_fri + 1])
    series_with_rogue = [dict(r) for r in series_list]
    series_with_rogue[0]["dates"] = sorted(set(series_with_rogue[0]["dates"]) | {rogue_in_window})
    series_with_rogue[0]["prices"] = [50.0] * len(series_with_rogue[0]["dates"])

    rows_rogue, receipt_rogue = timexer_inference.batch_predict_with_receipt(
        series_list=series_with_rogue,
        artifact_identity=identity,
        feature_source=feature_source,
        signal_date=signal_date,
        version="v-test",
        bucket=bucket,
        expected_sessions=recent_days,
    )
    assert receipt_rogue["dropped_sessions"] == [rogue_in_window]
    by_sym = {r["symbol"]: r for r in rows_rogue}
    assert by_sym["2000"]["available"] is False
    assert by_sym["2000"]["reason"] == "timexer_window_session_not_canonical"

    replay_rogue = replay_mod._replay_timexer_day(
        series_with_rogue, signal_date=signal_date, expected_sessions=recent_days
    )
    assert replay_rogue["dropped_sessions"] == [rogue_in_window]
    assert replay_rogue["non_canonical_window_stocks"] == 1


def test_f3_0050_halted_5_days_while_market_trades_scores_normally_for_both_models(monkeypatch):
    """Card #649 F3 (Claude Option A): reference calendar comes from full-market
    `training_session_calendar.price_session_dates(close.parquet)` (not 0050).
    When 0050 alone is halted for 5 consecutive trading days while >=100 market symbols
    trade normally, both TimeXer and ALSTM MUST score normally."""
    from services.training_session_calendar import price_session_dates

    days = _trading_days(180)
    # Build 110-column full-market close.parquet where 0050 is null for the last 5 sessions!
    cols: dict[str, list] = {"date": days}
    cols["0050"] = [180.0] * (len(days) - 5) + [None] * 5
    for i in range(109):
        cols[f"{2000 + i}"] = [50.0 + i * 0.1] * len(days)
    buf = io.BytesIO()
    pl.DataFrame(cols).write_parquet(buf)
    expected_sessions = price_session_dates(buf.getvalue())
    assert expected_sessions == days  # 0050 5-day halt does NOT drop those 5 market sessions!

    symbols = [f"{2000 + i}" for i in range(N_STOCKS)]
    bucket, series_list, identity, feature_source, signal_date = _timexer_fixture(
        monkeypatch, days=days, symbols=symbols
    )
    tx_rows, tx_receipt = timexer_inference.batch_predict_with_receipt(
        series_list=series_list,
        artifact_identity=identity,
        feature_source=feature_source,
        signal_date=signal_date,
        version="v-test",
        bucket=bucket,
        expected_sessions=expected_sessions,
    )
    assert tx_receipt["calendar_status"] == "ok"
    assert tx_receipt["scored"] == N_STOCKS
    assert all(r["available"] is True for r in tx_rows)

    alstm_days = days[-90:]
    payloads = _alstm_payloads(alstm_days, symbols)
    model, stats = _alstm_model_and_stats()
    al_rows, al_receipt = alstm_fam.predict_payloads(
        model, stats, payloads, signal_date=signal_date, expected_sessions=expected_sessions
    )
    assert al_receipt["calendar_status"] == "ok"
    assert al_receipt["scored"] == N_STOCKS
    assert all(r["available"] is True for r in al_rows)


def test_validate_serving_calendar_only_checks_recent_60_sessions():
    days = _trading_days(90)
    # Missing day at index 5 (85 sessions ago, outside last 60) -> ok
    cal_old_gap = [d for d in days if d != days[5]]
    assert validate_serving_calendar(calendar=cal_old_gap, expected_sessions=days, signal_date=days[-1])["ok"] is True
    # Missing day at index 35 (55 sessions ago, inside last 60) -> session_missing
    cal_recent_gap = [d for d in days if d != days[35]]
    chk = validate_serving_calendar(calendar=cal_recent_gap, expected_sessions=days, signal_date=days[-1])
    assert chk["ok"] is False and chk["reason"] == SERVING_CALENDAR_SESSION_MISSING and chk["missing_sessions"] == [days[35]]


def test_replay_script_reports_go_on_clean_and_hold_on_fault(tmp_path):
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "replay_649_cli", Path(__file__).resolve().parents[1] / "scripts" / "replay_serving_calendar_649.py"
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    days = _trading_days(180)
    symbols = [f"{4000 + i}" for i in range(N_STOCKS)]
    # Write local full-market close.parquet (>=100 stocks; 0050 halted last 5 days!) + manifest with official_calendar_sha256
    cap_dir = tmp_path / "capture" / "daily_price_full_vintage"
    cap_dir.mkdir(parents=True)
    close_cols: dict[str, list] = {"date": days, "0050": [150.0] * (len(days) - 5) + [None] * 5}
    for i in range(105):
        close_cols[f"{4000 + i}"] = [100.0 + i * 0.1] * len(days)
    close_path = cap_dir / "close.parquet"
    pl.DataFrame(close_cols).write_parquet(close_path)
    close_sha = hashlib.sha256(close_path.read_bytes()).hexdigest()
    (cap_dir / "manifest.json").write_text(
        json.dumps({
            "schema_version": "finlab-adjusted-price-single-capture-v1",
            "capture_id": "cap-replay",
            "end_date": days[-1],
            "official_calendar_sha256": "c" * 64,
            "checksums": {"close": close_sha},
        }),
        encoding="utf-8",
    )

    payloads = _alstm_payloads(days, symbols)
    series = [{"symbol": s, "dates": days, "prices": [100.0] * len(days)} for s in symbols]
    clean_req = tmp_path / "req_clean.json"
    clean_req.write_text(
        json.dumps({"run_date": days[-1], "payloads": payloads, "sequence_model_series_by_model": {"TimeXer": series}}),
        encoding="utf-8",
    )
    report = mod.replay_requests([clean_req], price_capture_root=tmp_path / "capture")
    assert report["go_no_go"] == "GO"
    assert report["totals"]["ALSTM"] == {
        "days": 1, "min_n_symbols": N_STOCKS, "total_dropped_sessions": 0, "total_missing_sessions": 0,
        "total_batch_unavailable": 0, "total_score_diff_stocks": 0,
    }
    assert report["totals"]["TimeXer"] == {
        "days": 1, "min_n_symbols": N_STOCKS, "total_dropped_sessions": 0, "total_missing_sessions": 0,
        "total_batch_unavailable": 0, "total_score_diff_stocks": 0,
    }

    # Missing official_calendar_sha256 in capture manifest -> fail-closed HOLD_ASK_CLAUDE_WEI!
    unverified_dir = tmp_path / "unverified" / "daily_price_full_vintage"
    unverified_dir.mkdir(parents=True)
    (unverified_dir / "close.parquet").write_bytes(close_path.read_bytes())
    (unverified_dir / "manifest.json").write_text(
        json.dumps({"schema_version": "finlab-adjusted-price-single-capture-v1", "checksums": {"close": close_sha}}),
        encoding="utf-8",
    )
    unverified_report = mod.replay_requests([clean_req], price_capture_root=tmp_path / "unverified")
    assert unverified_report["go_no_go"] == "HOLD_ASK_CLAUDE_WEI"
    assert unverified_report["days"][0]["ALSTM"]["calendar_status"] == SERVING_CALENDAR_REFERENCE_MISSING
    assert unverified_report["days"][0]["TimeXer"]["calendar_status"] == SERVING_CALENDAR_REFERENCE_MISSING

    # Inject a 3% weird date -> HOLD_ASK_CLAUDE_WEI with exact counts
    idx_fri = next(
        i for i in range(130, 175)
        if (np.datetime64(days[i + 1]) - np.datetime64(days[i])).astype(int) >= 3
    )
    weird_date = _weekend_between(days[idx_fri], days[idx_fri + 1])
    bad_payloads = _alstm_payloads(days, symbols, weird_symbol=symbols[0], weird_date=weird_date)
    bad_series = [
        {"symbol": s, "dates": sorted(days + ([weird_date] if s == symbols[0] else [])),
         "prices": [100.0] * (len(days) + (1 if s == symbols[0] else 0))}
        for s in symbols
    ]
    bad_req = tmp_path / "req_bad.json"
    bad_req.write_text(
        json.dumps({"run_date": days[-1], "payloads": bad_payloads, "sequence_model_series_by_model": {"TimeXer": bad_series}}),
        encoding="utf-8",
    )
    bad_report = mod.replay_requests([bad_req], price_capture_root=tmp_path / "capture")
    assert bad_report["go_no_go"] == "HOLD_ASK_CLAUDE_WEI"
    assert bad_report["totals"]["ALSTM"]["total_dropped_sessions"] == 1
    assert bad_report["totals"]["ALSTM"]["total_score_diff_stocks"] == N_STOCKS  # old union shifted every stock's 60d window!
    assert bad_report["totals"]["TimeXer"]["total_dropped_sessions"] == 1
    assert bad_report["days"][0]["TimeXer"]["non_canonical_window_stocks"] == 1
