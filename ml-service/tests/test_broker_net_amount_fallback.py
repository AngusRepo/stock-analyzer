"""l1_brokerNetAmount5d: broker_net_shares is in lots, so the fallback amount is lots * close * 1000."""
from datetime import date, timedelta

from app.features import FEATURE_SEMANTIC_VERSION, build_feature_matrix


def _prices(n=40, close=100.0):
    days = [date(2026, 1, 5) + timedelta(days=i) for i in range(n * 2)]
    days = [d for d in days if d.weekday() < 5][:n]
    return [{'date': str(d), 'open': close, 'high': close, 'low': close, 'close': close, 'adj_close': close,
             'volume': 10000} for d in days]


def _chips(prices, amounts, net=10.0):
    tail = prices[-len(amounts):]
    return [{'date': p['date'], 'broker_net_shares': net, 'broker_estimated_amount': a} for p, a in zip(tail, amounts)]


def _amount5d(prices, chips, **kwargs):
    return build_feature_matrix(prices, [], chips, [], **kwargs)['l1_brokerNetAmount5d'].to_list()


def test_null_amount_falls_back_to_lots_times_close_times_1000():
    p = _prices()
    got = _amount5d(p, _chips(p, [1_000_000.0, 1_000_000.0, None, 1_000_000.0, 1_000_000.0]))
    assert got[-1] == 5_000_000.0  # was 4_001_000.0 before the fix


def test_zero_amount_takes_the_same_fallback_as_null():
    p = _prices()
    got = _amount5d(p, _chips(p, [1_000_000.0, 1_000_000.0, 0.0, 1_000_000.0, 1_000_000.0]))
    assert got[-1] == 5_000_000.0


def test_nonzero_amounts_are_summed_unchanged():
    p = _prices()
    amounts = [1_000_000.0, -2_500_000.0, 300_000.0, 4_000_000.0, -700_000.0]
    got = _amount5d(p, _chips(p, amounts))
    assert got[-1] == sum(amounts)


def test_zero_lots_and_zero_amount_stay_zero():
    p = _prices()
    chips = _chips(p, [1_000_000.0] * 4 + [0.0])
    chips[-1]['broker_net_shares'] = 0.0
    assert _amount5d(p, chips)[-1] == 4_000_000.0


def test_missing_close_gives_no_fake_number():
    p = _prices()
    p[-3]['close'] = None
    p[-3]['adj_close'] = None
    got = _amount5d(p, _chips(p, [1_000_000.0, 1_000_000.0, None, 1_000_000.0, 1_000_000.0]))
    # Without a close the window is sanitized to 0.0, exactly as before the fix (origin/main 9e4dd946).
    assert got[-6:] == [0.0] * 6


def test_training_rows_are_unchanged_and_semantic_version_is_kept():
    p = _prices()
    amounts = [10 * 100.0 * 1000, 0.0, -5 * 100.0 * 1000, 7 * 100.0 * 1000, 0.0]
    chips = _chips(p, amounts)
    chips[1]['broker_net_shares'] = 0.0
    chips[4]['broker_net_shares'] = 0.0
    got = _amount5d(p, chips, historical_training=True)
    assert got[-1] == sum(amounts)
    assert FEATURE_SEMANTIC_VERSION == 'formal137-pit-asof-source-quality-v3'
