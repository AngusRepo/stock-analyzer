from __future__ import annotations


def pytest_configure(config) -> None:
    config.addinivalue_line(
        "markers",
        "live_pg: requires local PostgreSQL 16 via CLOUDSQL_TEST_PG_DSN (fail-closed when unset)",
    )
