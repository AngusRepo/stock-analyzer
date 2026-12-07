"""Official TimeXer training using the accepted causal windows and purged recipe.

Only explicit training jobs call this module. Inference never fits a model.
Fits gather windows on the device from resident source arrays (no per-sample
host tensors); Windows remains the reference definition of every window.
"""
from pathlib import Path
import json
import math
import time
import numpy as np
import torch
from torch.utils.data import Dataset, DataLoader
from torch.utils.data._utils.collate import default_collate
from .timexer_runtime import official_model, validate_settings, SCORE_SEMANTIC

TRAINING_SETTINGS = {"epochs": 10, "learning_rate": 0.0001, "batch_size": 64, "seed": 42}
EQUIVALENCE_PROBE_ROWS = 256
_capture_stream = None


def graph_enabled(device, rows, batch_size, epochs):
    """Full training batches replay one CUDA graph; there must be at least one to capture."""
    return device == 'cuda' and rows >= batch_size and epochs > 0


def _graph_stream():
    # Every fit warms up and captures on this one stream: cuBLAS keeps a workspace per stream,
    # so a new stream per fit would leave one behind each time.
    global _capture_stream
    if _capture_stream is None:
        _capture_stream = torch.cuda.Stream()
    return _capture_stream


def _price_stats(prices):
    return float(prices.mean()), float(prices.std()) + 1e-4


def _window_price_stats(series, index, length):
    """_price_stats of every (series, end) window, one series at a time: each window is a contiguous
    length-wide float32 row reduced along that row, as the 1-D slice is (same sums, same float32 division
    and sqrt), returned as float64 (mean, std + 1e-4). Any window outside its series uses the per-window
    reference, whose slice semantics differ there."""
    stats = np.empty((len(index), 2), dtype=np.float64)
    if not len(index):
        return stats
    order = np.argsort(index[:, 0], kind='stable')
    owners = index[order, 0]
    bounds = np.flatnonzero(np.r_[True, owners[1:] != owners[:-1], True])
    for start, stop in zip(bounds[:-1], bounds[1:]):
        positions = order[start:stop]
        close = series[int(owners[start])]['close']
        ends = index[positions, 1]
        if (not isinstance(close, np.ndarray) or close.ndim != 1 or len(close) < length
                or ends.min() < length - 1 or ends.max() >= len(close)):
            stats[positions] = [_price_stats(close[end - length + 1:end + 1]) for end in ends]
            continue
        windows = np.ascontiguousarray(np.lib.stride_tricks.sliding_window_view(close, length)[ends - length + 1])
        stats[positions, 0] = windows.mean(axis=1)
        stats[positions, 1] = windows.std(axis=1).astype(np.float64) + 1e-4
    return stats


class _Positions(Dataset):
    """Same length as the window dataset, so the sampler draws the same permutation."""

    def __init__(self, size):
        self.size = size

    def __len__(self):
        return self.size

    def __getitem__(self, index):
        return index


class DeviceWindows:
    """Every Windows sample, gathered on the device from resident close/feature arrays.

    Gathers copy the same float32 values. The price transform keeps Windows'
    float64 window statistics, rounded to float32 exactly as NumPy applies a
    Python float to a float32 array, and repeats its float32 subtract/divide.
    """

    def __init__(self, series, rows, exogenous, device, length=168):
        index = np.asarray([(r['series'], r['end']) for r in rows], dtype=np.int64).reshape(-1, 2)
        lengths = np.asarray([len(s['close']) for s in series], dtype=np.int64)
        price_offsets = np.concatenate([[0], np.cumsum(lengths)[:-1]]).astype(np.int64)
        stats = _window_price_stats(series, index, length)
        self.exogenous, self.device = exogenous, device
        end = price_offsets[index[:, 0]] + index[:, 1]
        self.end = torch.from_numpy(end).to(device)
        self.mean = torch.from_numpy(stats[:, 0].astype(np.float32)).to(device)
        self.scale = torch.from_numpy(stats[:, 1].astype(np.float32)).to(device)
        self.close = torch.from_numpy(np.concatenate([s['close'] for s in series]).astype(np.float32)
                                      if series else np.empty(0, np.float32)).to(device)
        self.window = torch.arange(-length + 1, 1, device=device)
        self.horizon = torch.arange(1, 6, device=device)
        if exogenous:
            heights = [len(s['X']) for s in series]
            feature_offsets = np.concatenate([[0], np.cumsum(heights)[:-1]]).astype(np.int64)
            local = (np.concatenate([np.asarray(s['feature_indices'], dtype=np.int64) for s in series])
                     if series else np.empty(0, np.int64))
            invalid = np.r_[0, np.cumsum((local < 0) | (local >= np.repeat(heights, lengths)))]
            # Windows indexes each series' own X; a window must never wrap into another series.
            if np.any(invalid[end + 1] != invalid[end - length + 1]):
                raise ValueError('timexer_window_feature_index_invalid')
            self.feature_rows = torch.from_numpy(local + np.repeat(feature_offsets, lengths)).to(device)
            width = series[0]['X'].shape[1] if series else 0
            self.X = torch.empty((sum(heights), width), dtype=torch.float32, device=device)
            for start, source in zip(feature_offsets, series):
                self.X[start:start + len(source['X'])].copy_(torch.from_numpy(np.asarray(source['X'], dtype=np.float32)))

    def batch(self, ids):
        """ids: device int64 row numbers into the rows this table was built from."""
        end = self.end[ids].unsqueeze(1)
        mean, scale = self.mean[ids].unsqueeze(1), self.scale[ids].unsqueeze(1)
        positions = end + self.window
        price = ((self.close[positions] - mean) / scale).unsqueeze(-1)
        x = torch.cat([self.X[self.feature_rows[positions]], price], dim=2) if self.exogenous else price
        return x, (self.close[end + self.horizon] - mean) / scale

    def assert_matches(self, reference, ids):
        """Fail closed unless device batches equal the reference Windows bit for bit."""
        if not len(ids):
            return
        expected_x, expected_y, _, _ = default_collate([reference[int(i)] for i in ids])
        x, y = self.batch(torch.as_tensor(np.asarray(ids, dtype=np.int64), device=self.device))
        if not (torch.equal(x.cpu(), expected_x) and torch.equal(y.cpu(), expected_y)):
            raise ValueError('timexer_device_window_mismatch')


class Windows(Dataset):
    def __init__(self, series, rows, exogenous, length=168):
        # Compact (series, end) index: workers never touch the row dicts.
        self.index = np.asarray([(r['series'], r['end']) for r in rows], dtype=np.int64).reshape(-1, 2)
        self.series, self.exogenous, self.length = series, exogenous, length

    def __len__(self):
        return len(self.index)

    def __getitem__(self, index):
        series_index, end = (int(v) for v in self.index[index])
        source = self.series[series_index]
        prices = source['close'][end - self.length + 1:end + 1]
        mean, scale = _price_stats(prices)
        price = ((prices - mean) / scale).reshape(-1, 1)
        indices = source['feature_indices'][end - self.length + 1:end + 1]
        x = np.concatenate([source['X'][indices], price], axis=1) if self.exogenous else price
        target = (source['close'][end + 1:end + 6] - mean) / scale
        return torch.from_numpy(np.asarray(x, dtype=np.float32)), torch.from_numpy(target.astype(np.float32)), mean, scale


def market_report(job):
    """One receipt for every prep batch's apply_block (they must agree on the arm and its columns)."""
    receipts = job.get('market_receipts') or []
    keys = ('arm', 'added', 'dropped', 'feature_count', 'feature_names_sha256', 'block_sha256')
    first = {key: receipts[0][key] for key in keys} if receipts else {}
    if any({key: r[key] for key in keys} != first for r in receipts):
        raise ValueError('timexer_market_receipts_disagree')
    filled = {}
    for receipt in receipts:
        for name, counts in ((receipt.get('fill') or {}).get('null_cells_filled') or {}).items():
            filled[name] = filled.get(name, 0) + 1
    return {**first, 'batches': len(receipts), 'exogenous_names': job.get('exogenous_names'),
            'batches_with_filled_nulls': filled,
            'null_fill': 'last earlier block value, else 0.0 before the first value'}


def load_windows(inputs, job):
    from .sequence_training import CANONICAL_ROUNDTRIP_COST_BPS, canonical_session_calendar
    from .timexer_cutoff import admitted_mask
    validate_settings(job['settings'], job['exogenous'])
    from .formal_feature_contract import feature_count, timexer_semantic, FEATURE131_SEMANTIC
    expected_columns = feature_count(timexer_semantic(job['settings']))
    market = job.get('market_conditioner')  # market research arm only (app.research_market_arms)
    if market is not None and (not job['exogenous'] or timexer_semantic(job['settings']) != FEATURE131_SEMANTIC):
        raise ValueError('timexer_market_arm_requires_exo131')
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
            if market is not None:  # after the 131-column check, joined by date (as apply_block for the challengers)
                from .research_market_arms import apply_sequence_exogenous
                matrix, names, receipt = apply_sequence_exogenous(matrix, dates, market)
                job.setdefault('market_receipts', []).append(receipt)
                job['exogenous_names'] = names
            # One stable sort by (symbol, date): each symbol's rows in date order, equal dates in batch order,
            # exactly what a per-symbol mask plus a stable date argsort gives (symbols in np.unique order).
            order = np.lexsort((dates, symbols))
            symbols, dates, matrix = symbols[order], dates[order], matrix[order]
            bounds = np.flatnonzero(np.r_[True, symbols[1:] != symbols[:-1], True])
            for start, stop in zip(bounds[:-1], bounds[1:]):
                symbol = symbols[start]
                if symbol in features:
                    raise ValueError('duplicate_feature_symbol')
                sorted_dates = dates[start:stop]
                if np.any(sorted_dates[1:] <= sorted_dates[:-1]):
                    raise ValueError('timexer_training_duplicate_feature_dates')
                features[symbol] = {'dates': sorted_dates, 'X': matrix[start:stop]}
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
    calendar_array = np.asarray(calendar)
    scope = job.get('input_scope')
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
        age = np.searchsorted(calendar_array, dates, side='right') - np.searchsorted(calendar_array, observed, side='right')
        invalid = (indices < 0) | (observed > dates) | (age > job['settings'].get('max_exogenous_staleness_sessions', 1))
        invalid_prefix = np.r_[0, np.cumsum(invalid)]
        stale_prefix = np.r_[0, np.cumsum(age > 0)]
        source = {'close': np.asarray(record['close'], dtype=np.float32), 'X': feature['X'],
                  'feature_indices': indices}
        series_index = len(series)
        series.append(source)
        # Every end at once, filtered in the order the per-end loop applied its checks (the coverage
        # counters only see ends that passed the earlier checks).
        ends = np.arange(length - 1, len(dates) - 5)
        signal_days = dates[ends]
        known_days = dates[ends + 5]
        keep = ((signal_days >= job['train_start']) & (signal_days <= job['test_end'])
                & admitted_mask(signal_days, known_days, scope))
        ends, signal_days = ends[keep], signal_days[keep]
        ci = np.searchsorted(calendar_array, signal_days)
        found = ci < len(calendar_array)
        found[found] = calendar_array[ci[found]] == signal_days[found]
        if not found.all():
            raise KeyError(str(signal_days[np.argmin(found)]))  # positions[day], as the per-end loop did
        session = ci + 5 < len(calendar_array)
        session[session] = ((dates[ends[session] + 1] == calendar_array[ci[session] + 1])
                            & (dates[ends[session] + 5] == calendar_array[ci[session] + 5]))
        ends, signal_days = ends[session], signal_days[session]
        aligned = (observed[ends] == signal_days) & (invalid_prefix[ends + 1] == invalid_prefix[ends - length + 1])
        coverage['insufficient_aligned_context'] += int((~aligned).sum())
        ends = ends[aligned]
        stale_points = stale_prefix[ends + 1] - stale_prefix[ends - length + 1]
        coverage['windows_with_one_session_stale_features'] += int((stale_points > 0).sum())
        if not len(ends):
            continue
        # Python-float arithmetic of float(record[...]) values, element by element in float64.
        close_values = np.asarray(record['close'], dtype=np.float64)
        open_values = np.asarray(record['open'], dtype=np.float64)
        targets = close_values[ends + 5] / open_values[ends + 1] - 1 - roundtrip_cost
        market = markets[symbol]
        rows.extend({'series': series_index, 'end': end, 'feature_end': fend, 'symbol': symbol,
                     'date': day, 'label_known_date': known, 'market': market,
                     'target': target, 'last_close': last_close, 'stale_feature_context_points': stale}
                    for end, fend, day, known, target, last_close, stale in zip(
                        ends.tolist(), indices[ends].tolist(), dates[ends].tolist(), dates[ends + 5].tolist(),
                        targets.tolist(), close_values[ends].tolist(), stale_points.tolist()))
    rows.sort(key=lambda r: (r['date'], r['symbol']))
    return series, rows, coverage


def train(job, inputs, *, device="cuda", full_fit=False):
    from .sequence_training import forecast_return_from_signal_close
    settings = job['settings']
    validate_settings(settings, job['exogenous'])
    if any(settings.get(key) != value for key, value in TRAINING_SETTINGS.items()):
        raise ValueError('timexer_unapproved_training_settings')
    if device not in ('cpu', 'cuda') or (device == 'cuda' and not torch.cuda.is_available()):
        raise ValueError('timexer_training_device_unavailable')
    series, rows, coverage = load_windows(inputs, job)
    market_width = len(job['exogenous_names']) if job.get('market_conditioner') is not None else None
    training = [r for r in rows if r['date'] <= job['train_end'] and r['label_known_date'] < job['test_start']]
    testing = [] if full_fit else [r for r in rows if job['test_start'] <= r['date'] <= job['test_end']]
    expected_market_dates = job.get('expected_market_dates')
    if expected_market_dates is not None:
        from .timexer_coverage import validate_market_coverage
        check_dates = (sorted(day for day in expected_market_dates if day <= job['train_end'])[-10:]
                       if full_fit else [day for day in expected_market_dates
                                         if job['test_start'] <= day <= job['test_end']])
        coverage['market_preflight'] = validate_market_coverage(
            training if full_fit else testing, expected_market_dates, set(check_dates))
    days = sorted({r['date'] for r in training})
    if len(days) < 20 or (not testing and not full_fit):
        raise ValueError('insufficient_timexer_train_or_test_dates')
    valid_start = days[int(len(days) * 0.8)]
    inner = [r for r in training if r['label_known_date'] < valid_start]
    valid = [r for r in training if r['date'] >= valid_start]
    assert inner and valid and max(r['label_known_date'] for r in inner) < min(r['date'] for r in valid)
    exogenous = job['exogenous']
    torch.set_num_threads(8)
    torch.set_float32_matmul_precision("high")
    data = DeviceWindows(series, rows, exogenous, device)
    data.assert_matches(Windows(series, rows, exogenous),
                        np.unique(np.linspace(0, len(rows) - 1, min(len(rows), EQUIVALENCE_PROBE_ROWS)).astype(np.int64)))
    row_number = {id(r): i for i, r in enumerate(rows)}

    def device_ids(fit_rows):
        return torch.as_tensor(np.fromiter((row_number[id(r)] for r in fit_rows), dtype=np.int64, count=len(fit_rows)),
                               device=device)

    def epoch_batches(loader, ids):
        # Iterating the loader draws the same base and sampler seeds, in the same order, as
        # iterating a DataLoader over Windows; the batches are then gathered on the device.
        order = list(loader)
        return ids[torch.cat(order).to(device)] if order else ids[:0], [len(b) for b in order]

    def fit(fit_rows, epochs, validation=None):
        torch.manual_seed(settings['seed'])
        torch.cuda.manual_seed_all(settings['seed']) if device == 'cuda' else None
        # The formal call is unchanged; only a market arm passes its exogenous width.
        model = (official_model(settings, exogenous) if market_width is None else
                 official_model(settings, exogenous, exogenous_count=market_width)).to(device)
        optimizer = torch.optim.Adam(model.parameters(), lr=settings['learning_rate'])
        loader = DataLoader(_Positions(len(fit_rows)), batch_size=settings['batch_size'], shuffle=True)
        validation_loader = DataLoader(_Positions(len(validation)), batch_size=settings['batch_size'],
                                       shuffle=False) if validation else None
        fit_ids = device_ids(fit_rows)
        validation_ids = device_ids(validation) if validation else None

        def train_step(ids):
            x, y = data.batch(ids)
            loss = torch.nn.functional.mse_loss(model(x, None, None, None).squeeze(-1), y)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 3.0)
            return loss
        graph = None
        if graph_enabled(device, len(fit_rows), settings['batch_size'], epochs):
            # Full batches replay one CUDA graph of train_step; Adam stays eager. Bit-identical
            # to the eager step: the step is launch-bound, so this halves its time.
            static_ids = fit_ids[:settings['batch_size']].clone()
            side = _graph_stream()
            side.wait_stream(torch.cuda.current_stream())
            with torch.cuda.stream(side):
                for _ in range(3):
                    optimizer.zero_grad(set_to_none=True)
                    train_step(static_ids)
            torch.cuda.current_stream().wait_stream(side)
            optimizer.zero_grad(set_to_none=True)
            graph = torch.cuda.CUDAGraph()
            with torch.cuda.graph(graph, stream=side):
                static_loss = train_step(static_ids)
            static_grads = [p.grad for p in model.parameters()]
            # Warm-up and capture drew dropout numbers; training starts the CUDA stream at the seed.
            torch.cuda.manual_seed_all(settings['seed'])
        best, selected, stale, history = float('inf'), 0, 0, []
        for epoch in range(1, epochs + 1):
            started = time.monotonic()
            model.train()
            order, sizes = epoch_batches(loader, fit_ids)
            # Per-step losses stay on the device: one host read per epoch instead of two syncs per step.
            losses = torch.empty(len(sizes), dtype=torch.float32, device=device)
            start = 0
            for step, size in enumerate(sizes):
                if graph is not None and size == settings['batch_size']:
                    static_ids.copy_(order[start:start + size])
                    start += size
                    graph.replay()
                    optimizer.step()
                    losses[step] = static_loss.detach()
                    continue
                optimizer.zero_grad(set_to_none=True)
                loss = train_step(order[start:start + size])
                start += size
                optimizer.step()
                losses[step] = loss.detach()
                if graph is not None:  # the graph writes its own gradient buffers
                    for parameter, grad in zip(model.parameters(), static_grads):
                        parameter.grad = grad
            values = losses.tolist()
            if not all(math.isfinite(value) for value in values):
                raise ValueError('nonfinite_timexer_loss')
            total, count = 0.0, 0
            for value, size in zip(values, sizes):
                total += value * size
                count += size
            item = {'epoch': epoch, 'training_mse': total / count}
            trained = time.monotonic()
            if validation_loader:
                model.eval()
                order, sizes = epoch_batches(validation_loader, validation_ids)
                sums = torch.empty(len(sizes), dtype=torch.float32, device=device)
                start, count = 0, 0
                with torch.inference_mode():
                    for step, size in enumerate(sizes):
                        x, y = data.batch(order[start:start + size])
                        start += size
                        forecast = model(x, None, None, None).squeeze(-1)
                        sums[step] = torch.nn.functional.mse_loss(forecast, y, reduction='sum')
                        count += y.numel()
                total = 0.0
                for value in sums.tolist():
                    total += value
                score = total / count
                item['validation_mse'] = score
                if score < best:
                    best, selected, stale = score, epoch, 0
                else:
                    stale += 1
            else:
                selected = epoch
            history.append(item)
            print('TIMEXER_EPOCH', job['name'], 'selection' if validation else 'refit', item, flush=True)
            print('TIMEXER_EPOCH_TIMING', job['name'], {'epoch': epoch, 'train_steps': len(losses),
                  'train_s': round(trained - started, 1), 'validation_s': round(time.monotonic() - trained, 1)},
                  flush=True)
            if validation_loader and stale >= 3:
                break
        return model, selected, history

    selection_model, epochs, inner_history = fit(inner, settings['epochs'], valid)
    del selection_model
    if device == 'cuda':
        torch.cuda.empty_cache()
    model, _, history = fit(training, epochs)
    del data
    model.eval()
    predictions = []
    with torch.inference_mode():
        loader = DataLoader(Windows(series, testing, exogenous), batch_size=settings['batch_size'], shuffle=False)
        for x, _, mean, scale in loader:
            forecast = model(x.to(device), None, None, None)[:, -1, 0].cpu().numpy()
            predictions.extend((forecast * scale.numpy() + mean.numpy()).tolist())
    scores = forecast_return_from_signal_close(np.asarray(predictions), np.asarray([r['last_close'] for r in testing])) if testing else np.empty(0)
    report = {'train_rows': len(training), 'inner_rows': len(inner), 'validation_rows': len(valid), 'test_rows': len(testing),
              'training_signal_date_min': min(r['date'] for r in training),
              'training_signal_date_max': max(r['date'] for r in training),
              'training_label_known_max': max(r['label_known_date'] for r in training), 'inner_validation_start': valid_start,
              'selected_epochs': epochs, 'inner_history': inner_history, 'refit_history': history, 'coverage': coverage,
              'settings': settings, 'price_scaling': 'input-window mean/std only; target uses same transform',
              'exogenous': exogenous, 'production_effect': False, 'full_fit_only': full_fit,
              'torch_float32_matmul_precision': 'high', 'device': device,
              'checkpoint_selection': 'purged_inner_epoch_then_full_train_refit',
              'score_semantic_version': SCORE_SEMANTIC}
    if market_width is not None:
        report['research_market'] = market_report(job)
    return {"checkpoint": {"state_dict": model.cpu().state_dict(), "settings": settings,
                           "exogenous": exogenous},
            "report": report, "oof_rows": testing, "oof_scores": scores}
