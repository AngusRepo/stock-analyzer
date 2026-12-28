import pytest


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "live_pg: requires local PostgreSQL 16 via CLOUDSQL_TEST_PG_DSN (fail-closed when unset)",
    )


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


_OFFICIAL_SITE_SUFFIXES = ('twse.com.tw', 'tpex.org.tw')


def _official_site_host(host) -> str | None:
    if not host:
        return None
    if isinstance(host, (bytes, bytearray)):
        host = host.decode('ascii', errors='ignore')
    normalized = str(host).strip().rstrip('.').lower()
    if normalized.startswith('[') and normalized.endswith(']'):
        normalized = normalized[1:-1]
    for suffix in _OFFICIAL_SITE_SUFFIXES:
        if normalized == suffix or normalized.endswith('.' + suffix):
            return normalized
    return None


def _reject_official_site_host(host) -> None:
    blocked = _official_site_host(host)
    if blocked is not None:
        pytest.fail(f'official_site_access_in_test:{blocked}')


@pytest.fixture(autouse=True)
def block_official_site_network(monkeypatch):
    """Fail immediately if a test attempts real network access to TWSE, TPEx, or MOPS."""
    import http.client
    import socket
    import urllib.request
    from urllib.parse import urlsplit

    real_urlopen = urllib.request.urlopen
    real_http_connect = http.client.HTTPConnection.connect
    real_create_connection = socket.create_connection
    real_getaddrinfo = socket.getaddrinfo
    real_gethostbyname = socket.gethostbyname

    def guarded_urlopen(url, *args, **kwargs):
        target = url.full_url if isinstance(url, urllib.request.Request) else str(url)
        _reject_official_site_host(urlsplit(target).hostname)
        return real_urlopen(url, *args, **kwargs)

    def guarded_http_connect(self):
        _reject_official_site_host(getattr(self, 'host', None))
        _reject_official_site_host(getattr(self, '_tunnel_host', None))
        return real_http_connect(self)

    def guarded_create_connection(address, *args, **kwargs):
        if isinstance(address, (tuple, list)) and address:
            _reject_official_site_host(address[0])
        return real_create_connection(address, *args, **kwargs)

    def guarded_getaddrinfo(host, *args, **kwargs):
        _reject_official_site_host(host)
        return real_getaddrinfo(host, *args, **kwargs)

    def guarded_gethostbyname(hostname):
        _reject_official_site_host(hostname)
        return real_gethostbyname(hostname)

    monkeypatch.setattr(urllib.request, 'urlopen', guarded_urlopen)
    monkeypatch.setattr(http.client.HTTPConnection, 'connect', guarded_http_connect)
    monkeypatch.setattr(socket, 'create_connection', guarded_create_connection)
    monkeypatch.setattr(socket, 'getaddrinfo', guarded_getaddrinfo)
    monkeypatch.setattr(socket, 'gethostbyname', guarded_gethostbyname)
