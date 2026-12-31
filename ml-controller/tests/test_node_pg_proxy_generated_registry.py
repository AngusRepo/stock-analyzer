"""Node `routed*` reads reach PG through `/pg-registered`, looked up in the generated W2 registry."""
from __future__ import annotations

import re
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "ml-controller"))

from services.pg_d1_adapter import GeneratedPgSqlRegistry, PgSqlMissingError, _DEFAULT_GENERATED_REGISTRY_PATH  # noqa: E402
from services.pg_native_routing import PgExecutionError  # noqa: E402


def _screener_backtest_pg_sql() -> str:
    source = (REPO_ROOT / "worker/src/lib/strategyPortfolioMetrics.ts").read_text(encoding="utf-8")
    block = source[source.index("pgSql:"):source.index("export const STRATEGY_PORTFOLIO_METRICS_SOURCE_VERSION")]
    return "".join(re.findall(r"'([^']*)'", block))


def test_screener_routed_read_resolves_from_generated_registry() -> None:
    registry = GeneratedPgSqlRegistry(_DEFAULT_GENERATED_REGISTRY_PATH)
    sql = _screener_backtest_pg_sql()
    resolved = registry.resolve_registered_pg("research", sql, ("2026-12-27", 5))
    assert (resolved.pg_sql, resolved.direction, resolved.params) == (sql, "read", ("2026-12-27", 5))
    with pytest.raises(PgSqlMissingError):
        registry.resolve_registered_pg("execution", sql)
    with pytest.raises(PgSqlMissingError):
        registry.resolve_registered_pg("research", sql + " OFFSET 1")


def test_advisory_lock_statement_is_refused_by_pg_text() -> None:
    registry = GeneratedPgSqlRegistry(_DEFAULT_GENERATED_REGISTRY_PATH)
    locked = [i for i in registry._loader._static.values() if "advisory" in str(i.get("lock"))]
    assert locked
    for item in locked:
        with pytest.raises(PgExecutionError, match="pg_lock_required"):
            registry.resolve_registered_pg(item["domain"], item["pg_sql"])
