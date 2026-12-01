import asyncio
from unittest.mock import AsyncMock
import pytest
from services import obsidian_writer as writer


def test_missing_config_fails_before_queries(monkeypatch):
    monkeypatch.setattr(writer, 'GITHUB_TOKEN', '')
    query = AsyncMock()
    monkeypatch.setattr(writer, '_d1_query', query)
    with pytest.raises(RuntimeError, match='configuration_missing'):
        asyncio.run(writer.ObsidianWriter().generate_daily('2026-09-24'))
    query.assert_not_called()


@pytest.mark.parametrize('push_ok', [True, False])
def test_bounded_parallel_reads_one_vault_commit_and_truthful_result(monkeypatch, push_ok):
    monkeypatch.setattr(writer, 'GITHUB_TOKEN', 'test-only')
    monkeypatch.setattr(writer, 'GITHUB_REPO_VAULT', 'test/vault')
    active = peak = 0
    async def query(*args, **kwargs):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.01)
        active -= 1
        return []
    monkeypatch.setattr(writer, '_d1_query', query)
    monkeypatch.setattr(writer, 'hydrate_position_valuations', AsyncMock(return_value=[]))
    monkeypatch.setattr(writer, 'read_model_pool_health_rows', lambda: [])
    monkeypatch.setattr(writer, '_render', lambda *args, **kwargs: 'rendered')
    push = AsyncMock(return_value=push_ok)
    monkeypatch.setattr(writer, '_push_to_github', push)
    if push_ok:
        result = asyncio.run(writer.ObsidianWriter().generate_daily('2026-09-24'))
        assert result['vault_pushed'] is result['progress_synced'] is True
    else:
        with pytest.raises(RuntimeError, match='sync_incomplete'):
            asyncio.run(writer.ObsidianWriter().generate_daily('2026-09-24'))
    assert peak == 3
    assert push.await_count == 1
    assert [item['path'] for item in push.call_args.args[2]] == [
        'Daily/2026-09-24.md', 'Pipeline/2026-09-24.md', 'Current-State.md']


def test_never_pushes_to_the_application_repo(monkeypatch):
    """GITHUB_REPO_MAIN is the public app repo; a push there would overwrite progress.md on main and run CD."""
    monkeypatch.setenv('GITHUB_REPO_MAIN', 'test/app')
    monkeypatch.setattr(writer, 'GITHUB_TOKEN', 'test-only')
    monkeypatch.setattr(writer, 'GITHUB_REPO_VAULT', 'test/vault')
    async def query(*args, **kwargs):
        return []
    monkeypatch.setattr(writer, '_d1_query', query)
    monkeypatch.setattr(writer, 'hydrate_position_valuations', AsyncMock(return_value=[]))
    monkeypatch.setattr(writer, 'read_model_pool_health_rows', lambda: [])
    monkeypatch.setattr(writer, '_render', lambda *args, **kwargs: 'rendered')
    push = AsyncMock(return_value=True)
    monkeypatch.setattr(writer, '_push_to_github', push)
    asyncio.run(writer.ObsidianWriter().generate_daily('2026-09-24'))
    assert [call.args[1] for call in push.await_args_list] == ['test/vault']
    assert not hasattr(writer, 'GITHUB_REPO_MAIN')


def test_late_run_reads_are_pinned_to_the_business_date(monkeypatch):
    """The chain runs date's note after the next session closes: risk, orders and positions stay at date."""
    monkeypatch.setattr(writer, 'GITHUB_TOKEN', 'test-only')
    monkeypatch.setattr(writer, 'GITHUB_REPO_VAULT', 'test/vault')
    sells = [
        {'id': 115, 'symbol': '2206', 'name': 'X', 'side': 'sell', 'shares': 60, 'price': 61.58,
         'created_at': '2026-12-01 01:11:18',
         'note': '{"entry_price": 63.0771855010661, "entry_date": "2026-11-27", "realized_pnl": -106}'},
        {'id': 117, 'symbol': '2206', 'name': 'X', 'side': 'sell', 'shares': 878, 'price': 61.3,
         'created_at': '2026-12-01 01:13:09', 'note': '{"entry_price": 63.0771855010661}'},
    ]
    day = [
        {'id': 112, 'symbol': '9925', 'name': 'Y', 'side': 'buy', 'shares': 500, 'price': 39.8,
         'source': 'auto_ml', 'signal': 'BUY', 'confidence': None, 'created_at': '2026-11-30 01:49:18',
         'note': '{"ml_entry": 40.1, "ml_stop": 37.2, "ml_t1": 44.0}'},
        {'id': 113, 'symbol': '9925', 'name': 'Y', 'side': 'buy', 'shares': 500, 'price': 39.9,
         'source': 'auto_ml', 'signal': 'BUY', 'confidence': None, 'created_at': '2026-11-30 02:01:00',
         'note': '{"ml_entry": 40.1, "ml_stop": 37.2, "ml_t1": 44.0}'},
    ]
    seen = []
    async def query(_client, sql, params=None, *, domain):
        seen.append((sql, params))
        if 'FROM paper_orders' in sql:
            return [*day, *sells]
        if 'FROM paper_positions' in sql:
            return [{'symbol': '9925', 'name': 'Y', 'shares': 1000, 'avg_cost': 39.856, 'entry_price': 39.8}]
        return []
    monkeypatch.setattr(writer, '_d1_query', query)
    hydrate = AsyncMock(side_effect=lambda _q, _c, rows, **kwargs: rows)
    monkeypatch.setattr(writer, 'hydrate_position_valuations', hydrate)
    monkeypatch.setattr(writer, 'read_model_pool_health_rows', lambda: [])
    push = AsyncMock(return_value=True)
    monkeypatch.setattr(writer, '_push_to_github', push)
    result = asyncio.run(writer.ObsidianWriter().generate_daily('2026-11-30'))

    risk_sql, risk_params = next(row for row in seen if 'FROM market_risk' in row[0])
    assert 'date<=?' in risk_sql and risk_params == ['2026-11-30']
    order_sql, order_params = next(row for row in seen if 'FROM paper_orders' in row[0])
    assert "created_at>=datetime(?, '-8 hours')" in order_sql and order_params == ['2026-11-30']
    rec_sql, _ = next(row for row in seen if 'FROM daily_recommendations' in row[0])
    assert 'SELECT *' not in rec_sql and "json_extract(score_components, '$.components')" in rec_sql

    positions = hydrate.await_args.args[2]
    assert [(p['symbol'], p['shares']) for p in positions] == [('2206', 938), ('9925', 1000)]
    assert positions[0]['avg_cost'] == 63.0771855010661
    # Only date's two split buys become trade notes, under distinct paths.
    assert result['details'] == ['Daily/2026-11-30.md', 'Trades/BUY-9925-2026-11-30.md',
                                 'Trades/BUY-9925-2026-11-30-113.md', 'Pipeline/2026-11-30.md']
    daily = push.await_args.args[2][0]['content']
    assert '| 2206 | X | 938 |' in daily
    assert 'Entry $40.1 / SL $37.2 / TP $44.0' in daily


def test_sell_trade_note_uses_the_recorded_paper_outcome(monkeypatch):
    monkeypatch.setattr(writer, 'GITHUB_TOKEN', 'test-only')
    monkeypatch.setattr(writer, 'GITHUB_REPO_VAULT', 'test/vault')
    sell = {'id': 118, 'symbol': '2206', 'name': 'X', 'side': 'sell', 'shares': 68, 'price': 61.3,
            'signal': 'EXIT', 'created_at': '2026-12-01 01:14:12',
            'note': '{"entry_price": 63.08, "entry_date": "2026-11-27", "realized_pnl": -139,'
                    ' "realized_pnl_pct": -3.24, "reason": "[intraday] swing_ehat_decay"}'}
    async def query(_client, sql, params=None, *, domain):
        return [sell] if 'FROM paper_orders' in sql else []
    monkeypatch.setattr(writer, '_d1_query', query)
    monkeypatch.setattr(writer, 'hydrate_position_valuations', AsyncMock(return_value=[]))
    monkeypatch.setattr(writer, 'read_model_pool_health_rows', lambda: [])
    push = AsyncMock(return_value=True)
    monkeypatch.setattr(writer, '_push_to_github', push)
    asyncio.run(writer.ObsidianWriter().generate_daily('2026-12-01'))
    trade = next(f['content'] for f in push.await_args.args[2] if f['path'] == 'Trades/SELL-2206-2026-12-01.md')
    assert 'hold_days: 4' in trade
    assert 'pnl: -139' in trade and 'pnl_pct: -3.24' in trade
    assert 'Exit Reason: [intraday] swing_ehat_decay' in trade


@pytest.mark.parametrize('flow,text', [(None, 'Neutral'), (-3, 'Consecutive Sell 3 days'), (1, 'Consecutive Buy 1 days')])
def test_daily_template_flow_line(flow, text):
    content = writer._render('daily.md.j2', date='2026-11-30', risk={'foreign_consecutive_sell': flow, 'risk_summary': 'S'},
                             recommendations=[], snapshot={}, orders=[], positions=[], t2_buys=[], generated_at='x')
    assert f'- Foreign Flow: {text}\n- Summary: S\n' in content
