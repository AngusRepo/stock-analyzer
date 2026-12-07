"""The vectorized load_windows / DeviceWindows statistics return exactly what the per-end Python loop and
the per-window _price_stats returned (kept below as the reference): same series arrays (values, dtype), same
row dicts (keys, value types, order), same coverage counters and the same failures."""
import json

import numpy as np
import pytest

pytest.importorskip("torch")

from app import timexer_training as tt
from app.timexer_runtime import ARCHITECTURE, OFFICIAL_COMMIT


def reference_load_windows(inputs, job):
    """load_windows before 2026-12-03, verbatim (only imports made absolute)."""
    from app.sequence_training import CANONICAL_ROUNDTRIP_COST_BPS, canonical_session_calendar
    from app.timexer_cutoff import admitted
    tt.validate_settings(job['settings'], job['exogenous'])
    from app.formal_feature_contract import feature_count, timexer_semantic
    expected_columns = feature_count(timexer_semantic(job['settings']))
    features = {}
    for path in sorted((inputs / 'features-ready/prep').glob('batch_*.npz')):
        with np.load(path, allow_pickle=True) as values:
            # NPZ members decompress on every indexing operation. Materialize
            # each column once per batch, not once per stock in that batch.
            symbols = values['symbols'].astype(str)
            dates = values['dates'].astype(str)
            matrix = values['X'].astype(np.float32)
            if matrix.shape != (len(dates), expected_columns) or len(symbols) != len(dates):
                raise ValueError('timexer_training_feature_shape_invalid')
            if not np.isfinite(matrix).all():
                raise ValueError('nonfinite_native_feature_matrix')
            for symbol in np.unique(symbols):
                mask = symbols == symbol
                order = np.argsort(dates[mask], kind='stable')
                if symbol in features:
                    raise ValueError('duplicate_feature_symbol')
                sorted_dates = dates[mask][order]
                if np.any(sorted_dates[1:] <= sorted_dates[:-1]):
                    raise ValueError('timexer_training_duplicate_feature_dates')
                features[symbol] = {'dates': sorted_dates, 'X': matrix[mask][order]}
    records = []
    for path in sorted((inputs / 'sequence/prep').glob('batch_*.npz')):
        with np.load(path, allow_pickle=True) as values:
            records.extend(values['sequence_records'].tolist())
    markets = json.loads((inputs / 'canonical/prep/symbol_market.json').read_text(encoding='utf-8'))
    calendar = canonical_session_calendar(records)
    positions = {day: i for i, day in enumerate(calendar)}
    series, rows, coverage = [], [], {'missing_features_or_market': [], 'insufficient_aligned_context': 0,
                                     'windows_with_one_session_stale_features': 0}
    length = job['settings']['seq_len']
    # Net label: the same round-trip cost the canonical prep labels and its manifest use.
    roundtrip_cost = CANONICAL_ROUNDTRIP_COST_BPS / 10000.0
    seen_symbols = set()
    for record in records:
        symbol = str(record['symbol'])
        if symbol in seen_symbols:
            raise ValueError('timexer_training_duplicate_price_symbol')
        seen_symbols.add(symbol)
        if symbol not in features or symbol not in markets:
            coverage['missing_features_or_market'].append(symbol)
            continue
        feature = features[symbol]
        dates = np.asarray(record['dates'], dtype=str)
        close = np.asarray(record['close'], dtype=np.float32)
        opening_values = np.asarray(record['open'], dtype=np.float32)
        if (close.shape != dates.shape or opening_values.shape != dates.shape
                or np.any(dates[1:] <= dates[:-1])
                or not np.isfinite(close).all() or np.any(close <= 0)
                or not np.isfinite(opening_values).all() or np.any(opening_values <= 0)):
            raise ValueError('timexer_training_price_order_or_values_invalid')
        # As-of alignment never backfills from future observations. A one-session
        # source gap may retain the last observed exogenous values; target prices
        # are never changed and a signal-day feature row is still mandatory.
        indices = np.searchsorted(feature['dates'], dates, side='right') - 1
        safe_indices = np.maximum(indices, 0)
        observed = feature['dates'][safe_indices]
        calendar_array = np.asarray(calendar)
        age = np.searchsorted(calendar_array, dates, side='right') - np.searchsorted(calendar_array, observed, side='right')
        invalid = (indices < 0) | (observed > dates) | (age > job['settings'].get('max_exogenous_staleness_sessions', 1))
        invalid_prefix = np.r_[0, np.cumsum(invalid)]
        stale_prefix = np.r_[0, np.cumsum(age > 0)]
        source = {'close': np.asarray(record['close'], dtype=np.float32), 'X': feature['X'],
                  'feature_indices': indices}
        series_index = len(series)
        series.append(source)
        for end in range(length - 1, len(dates) - 5):
            day = str(dates[end])
            if day < job['train_start'] or day > job['test_end']:
                continue
            if not admitted(day, str(dates[end + 5]), job.get('input_scope')):
                continue
            ci = positions[day]
            if ci + 5 >= len(calendar) or dates[end + 1] != calendar[ci + 1] or dates[end + 5] != calendar[ci + 5]:
                continue
            fend = int(indices[end])
            if observed[end] != day or invalid_prefix[end + 1] != invalid_prefix[end - length + 1]:
                coverage['insufficient_aligned_context'] += 1
                continue
            stale_points = int(stale_prefix[end + 1] - stale_prefix[end - length + 1])
            coverage['windows_with_one_session_stale_features'] += int(stale_points > 0)
            opening = float(record['open'][end + 1])
            target = float(record['close'][end + 5]) / opening - 1 - roundtrip_cost
            rows.append({'series': series_index, 'end': end, 'feature_end': fend, 'symbol': symbol,
                         'date': day, 'label_known_date': str(dates[end + 5]), 'market': markets[symbol],
                         'target': target, 'last_close': float(record['close'][end]), 'stale_feature_context_points': stale_points})
    rows.sort(key=lambda r: (r['date'], r['symbol']))
    return series, rows, coverage


def _same(a, b):
    sa, ra, ca = a
    sb, rb, cb = b
    assert ca == cb
    assert len(ra) == len(rb)
    for x, y in zip(ra, rb):
        assert list(x) == list(y)
        for key in x:
            assert type(x[key]) is type(y[key]), key
            assert x[key] == y[key], key
    assert len(sa) == len(sb)
    for x, y in zip(sa, sb):
        assert list(x) == list(y)
        for key in x:
            assert x[key].dtype == y[key].dtype and x[key].shape == y[key].shape, key
            assert np.array_equal(x[key], y[key]), key


def _write(tmp_path, *, seed, n_symbols=9, days=240, batches=3, gaps=True, sparse_days=0, as_arrays=False,
           width=None):
    rng = np.random.default_rng(seed)
    width = width or 137  # ARCHITECTURE: the exo137 feature history
    dates = np.array([str(np.datetime64("2025-01-01") + i) for i in range(days)])
    records, features = [], []
    for s in range(n_symbols):
        symbol = f"{1101 + s}"
        start = int(rng.integers(0, 30)) if s % 3 == 0 else 0
        own = dates[start:]
        if s == 4 and sparse_days:  # a few days only this symbol trades: outside the shared calendar
            own = np.sort(np.concatenate([own, np.array([str(np.datetime64("2026-06-01") + i) for i in range(sparse_days)])]))
        close = (float([8.37, 512.5, 3871.0, 41.2][s % 4]) * np.exp(np.cumsum(rng.normal(0, 0.03, len(own))))).astype(np.float32)
        opening = (close * (1 + rng.normal(0, 0.005, len(own)))).astype(np.float32)
        records.append({"symbol": symbol, "dates": own.tolist(),
                        "close": close if as_arrays else close.tolist(),
                        "open": opening if as_arrays else opening.tolist()})
        keep = np.ones(len(own), dtype=bool)
        if gaps:
            keep[rng.random(len(own)) < 0.04] = False  # one-session stale or missing feature rows
            keep[int(rng.integers(170, max(171, len(own) - 10))):][:3] = False  # a 3-session hole
        if s == 7:
            continue  # no features at all
        rows = rng.normal(0, 1, (int(keep.sum()), width)).astype(np.float32)
        features.append((np.array([symbol] * int(keep.sum())), own[keep], rows))
    order = rng.permutation(len(features))
    (tmp_path / "features-ready/prep").mkdir(parents=True)
    chunks = np.array_split(order, batches)
    for b, chunk in enumerate(chunks):
        if not len(chunk):
            continue
        sym = np.concatenate([features[i][0] for i in chunk])
        day = np.concatenate([features[i][1] for i in chunk])
        x = np.concatenate([features[i][2] for i in chunk])
        shuffle = rng.permutation(len(sym))  # batch rows in arbitrary order
        np.savez(tmp_path / f"features-ready/prep/batch_{b}.npz", symbols=sym[shuffle], dates=day[shuffle], X=x[shuffle])
    (tmp_path / "sequence/prep").mkdir(parents=True)
    half = len(records) // 2
    np.savez(tmp_path / "sequence/prep/batch_0.npz", sequence_records=np.array(records[:half], dtype=object))
    np.savez(tmp_path / "sequence/prep/batch_1.npz", sequence_records=np.array(records[half:], dtype=object))
    (tmp_path / "canonical/prep").mkdir(parents=True)
    markets = {r["symbol"]: ("TWSE" if i % 2 else "TPEX") for i, r in enumerate(records) if i != 5}  # 1106: no market
    (tmp_path / "canonical/prep/symbol_market.json").write_text(json.dumps(markets))
    return dates


def _job(dates, **extra):
    return {"settings": dict(ARCHITECTURE, official_commit=OFFICIAL_COMMIT), "exogenous": True,
            "train_start": str(dates[10]), "test_end": str(dates[-12]), **extra}


@pytest.mark.parametrize("seed", [1, 2, 3])
@pytest.mark.parametrize("as_arrays", [False, True])
def test_load_windows_equals_the_per_end_reference(tmp_path, seed, as_arrays):
    dates = _write(tmp_path, seed=seed, as_arrays=as_arrays)
    job = _job(dates)
    expected = reference_load_windows(tmp_path, job)
    assert expected[1] and expected[2]["insufficient_aligned_context"] and expected[2]["windows_with_one_session_stale_features"]
    _same(tt.load_windows(tmp_path, job), expected)


def test_load_windows_with_an_input_scope(tmp_path):
    dates = _write(tmp_path, seed=5)
    for scope in ({"signal_date_max": str(dates[200]), "label_known_at_max": str(dates[203])},
                  {"signal_date_max": str(dates[-1]), "label_known_at_max": str(dates[190])}):
        job = _job(dates, input_scope=scope)
        _same(tt.load_windows(tmp_path, job), reference_load_windows(tmp_path, job))


def test_window_outside_the_shared_calendar_raises_the_same_key_error(tmp_path):
    dates = _write(tmp_path, seed=6, n_symbols=12, sparse_days=12)  # >= 10 records: calendar needs 10 symbols
    job = _job(dates, test_end="2026-12-31")
    with pytest.raises(KeyError) as expected:
        reference_load_windows(tmp_path, job)
    with pytest.raises(KeyError) as actual:
        tt.load_windows(tmp_path, job)
    assert actual.value.args == expected.value.args


def test_no_rows_in_range(tmp_path):
    dates = _write(tmp_path, seed=7)
    job = _job(dates, train_start="2030-01-01", test_end="2030-02-01")
    _same(tt.load_windows(tmp_path, job), reference_load_windows(tmp_path, job))


@pytest.mark.parametrize("corrupt", ["duplicate_symbol", "duplicate_date"])
def test_feature_errors_are_the_same(tmp_path, corrupt):
    dates = _write(tmp_path, seed=8, batches=2)
    path = tmp_path / "features-ready/prep/batch_1.npz"
    with np.load(path) as v:
        sym, day, x = v["symbols"], v["dates"], v["X"]
    if corrupt == "duplicate_symbol":
        with np.load(tmp_path / "features-ready/prep/batch_0.npz") as v:
            sym = np.concatenate([sym, v["symbols"][:1]]); day = np.concatenate([day, v["dates"][:1]])
            x = np.concatenate([x, v["X"][:1]])
    else:
        sym = np.concatenate([sym, sym[:1]]); day = np.concatenate([day, day[:1]]); x = np.concatenate([x, x[:1]])
    np.savez(path, symbols=sym, dates=day, X=x)
    job = _job(dates)
    with pytest.raises(ValueError) as expected:
        reference_load_windows(tmp_path, job)
    with pytest.raises(ValueError) as actual:
        tt.load_windows(tmp_path, job)
    assert str(actual.value) == str(expected.value)


def test_device_window_statistics_equal_the_per_window_reference(tmp_path):
    dates = _write(tmp_path, seed=9, n_symbols=12, days=400)
    series, rows, _ = tt.load_windows(tmp_path, _job(dates))
    index = np.asarray([(r["series"], r["end"]) for r in rows], dtype=np.int64).reshape(-1, 2)
    expected = np.asarray([tt._price_stats(series[s]["close"][end - 167:end + 1]) for s, end in index],
                          dtype=np.float64).reshape(-1, 2)
    actual = tt._window_price_stats(series, index, 168)
    assert actual.dtype == expected.dtype and actual.tobytes() == expected.tobytes()
    # A window starting before its series (never produced by load_windows) takes the reference path.
    odd = np.array([[0, 10], [1, rows[0]["end"]]], dtype=np.int64)
    ref = np.asarray([tt._price_stats(series[s]["close"][e - 167:e + 1]) for s, e in odd], dtype=np.float64)
    assert tt._window_price_stats(series, odd, 168).tobytes() == ref.tobytes()
