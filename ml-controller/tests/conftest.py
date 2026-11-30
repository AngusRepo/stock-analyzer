import pytest


@pytest.fixture(autouse=True)
def isolated_slate_artifacts(tmp_path):
    """New slate I/O is local in tests, including graph integration fixtures."""
    from services.pipeline_slate_artifacts import local_store
    with local_store(tmp_path / 'slates'):
        yield


@pytest.fixture
def kv_position_risk(monkeypatch):
    """K16a: the trading:risk_config position contract replay entries read from KV."""
    from services import position_risk_owner
    formal = position_risk_owner.formal_position_risk({'position': {
        'maxPerSector': 2, 'maxSingleNamePct': 0.25, 'correlationThreshold': 0.7, 'correlationWindow': 60,
        'minCorrelationOverlap': 20}})
    monkeypatch.setattr(position_risk_owner, 'load_formal_position_risk', lambda **_: formal)
    return formal


@pytest.fixture(autouse=True)
def tw_holiday_calendar(monkeypatch):
    """Tests never read live KV for the TW calendar: recorded 2026 holiday:* closures.

    Mutate the returned dict to add a closure; `real` is the strict KV reader.
    """
    from types import SimpleNamespace
    from services import tw_trading_calendar
    holidays = {'2026-10-09': '國慶日補假', '2026-10-23': '颱風休市', '2026-10-26': '光復節補假'}
    real = tw_trading_calendar.strict_kv_holiday
    monkeypatch.setattr(tw_trading_calendar, 'strict_kv_holiday',
                        lambda key: holidays.get(key.removeprefix('holiday:')))
    return SimpleNamespace(holidays=holidays, real=real)
