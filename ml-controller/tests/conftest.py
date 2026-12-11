import pytest


@pytest.fixture(autouse=True)
def isolated_slate_artifacts(tmp_path):
    """New slate I/O is local in tests, including graph integration fixtures."""
    from services.pipeline_slate_artifacts import local_store
    with local_store(tmp_path / 'slates'):
        yield


@pytest.fixture(autouse=True)
def no_archived_predictions(monkeypatch):
    """Ops D1 holds no archived predictions chunk unless a test injects one (L-2 cold reads)."""
    from services import retention_history

    class _NoArchives:
        @staticmethod
        def query(sql, params=None, **_):
            if 'FROM run_artifacts' in sql:
                return []
            raise AssertionError('unexpected ops query in tests: ' + sql[:80])

    monkeypatch.setattr(retention_history, 'OPS', _NoArchives())


@pytest.fixture(autouse=True)
def no_roster_selection_receipts(monkeypatch):
    """R33 ROSTER-MANIFEST: registry reads of sealed roster receipts never reach GCS in tests; no
    cohort has one unless a test installs its own loader (test_r33_roster_registry_gate)."""
    from services import model_artifact_registry
    monkeypatch.setattr(model_artifact_registry, "ROSTER_SELECTION_RECEIPT_LOADER", lambda cohort_id: None)


@pytest.fixture
def kv_position_risk(monkeypatch):
    """K16a: the trading:risk_config position contract replay entries read from KV."""
    from services import position_risk_owner
    formal = position_risk_owner.formal_position_risk({'portfolio': {'drawdownHalt': 0.15}, 'position': {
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
