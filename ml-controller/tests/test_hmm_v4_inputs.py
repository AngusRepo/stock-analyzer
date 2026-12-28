"""Unit and EXPLAIN QUERY PLAN tests for `ml-controller/services/hmm_v4_inputs.py` (board#733 T2)."""
from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
import re
import sqlite3

import pytest

from services.hmm_input_contract import SOURCE, checksum
from services.hmm_v4_inputs import (
    V4_PRICES_SQL,
    V4_SESSIONS_SQL,
    V4_TRADING_DAY_SQL,
    build_v4_env,
    is_trading_session,
    load_v4_env,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


def _make_series(n: int = 120, start: str = "2020-05-04"):
    d0 = date.fromisoformat(start)
    days = [(d0 + timedelta(days=i)).isoformat() for i in range(n)]
    prices = [{"date": d, "close": 10000.0 + i * 5.0, "source": SOURCE} for i, d in enumerate(days)]
    sessions = [{"session_date": d} for d in days]
    return days, prices, sessions


def test_build_v4_env_happy_path_and_deterministic_checksum():
    days, prices, sessions = _make_series(100)
    env = build_v4_env(days[-1], prices, sessions, min_sessions=100)
    assert env["requested_run_date"] == days[-1]
    assert env["session_count"] == 100
    assert env["dates"] == days
    assert env["closes"][0] == 10000.0
    assert env["hmm_v4_input_checksum"] == checksum({d: 10000.0 + i * 5.0 for i, d in enumerate(days)})

    # Duplicate identical close on same date (e.g. TWII + TAIEX with identical value) is allowed
    dup_same = [*prices, {"date": days[10], "close": prices[10]["close"], "source": SOURCE}]
    env2 = build_v4_env(days[-1], dup_same, sessions, min_sessions=100)
    assert env2["hmm_v4_input_checksum"] == env["hmm_v4_input_checksum"]


def test_build_v4_env_fail_closed_on_missing_session_day():
    days, prices, sessions = _make_series(100)
    del prices[42]
    with pytest.raises(ValueError, match="HMM_V4_PRICE_GAP:missing_sessions"):
        build_v4_env(days[-1], prices, sessions, min_sessions=50)


@pytest.mark.parametrize("bad_close", [0, -100.0, float("nan"), float("inf"), float("-inf"), None, True, "bad"])
def test_build_v4_env_fail_closed_on_non_positive_or_non_finite_price(bad_close):
    days, prices, sessions = _make_series(100)
    prices[10] = {**prices[10], "close": bad_close}
    with pytest.raises(ValueError, match="HMM_V4_PRICE_GAP"):
        build_v4_env(days[-1], prices, sessions, min_sessions=50)


def test_build_v4_env_fail_closed_on_duplicate_conflicting_close():
    days, prices, sessions = _make_series(100)
    prices.append({"date": days[15], "close": prices[15]["close"] + 0.5, "source": SOURCE})
    with pytest.raises(ValueError, match="HMM_V4_PRICE_GAP:duplicate_conflicting_close"):
        build_v4_env(days[-1], prices, sessions, min_sessions=50)


def test_build_v4_env_fail_closed_on_future_date_and_wrong_source():
    days, prices, sessions = _make_series(100)
    future_day = (date.fromisoformat(days[-1]) + timedelta(days=1)).isoformat()

    with pytest.raises(ValueError, match="HMM_V4_PRICE_GAP:future_price_date"):
        build_v4_env(
            days[-1],
            [*prices, {"date": future_day, "close": 12000.0, "source": SOURCE}],
            sessions,
            min_sessions=50,
        )

    with pytest.raises(ValueError, match="HMM_V4_PRICE_GAP:future_session_date"):
        build_v4_env(
            days[-1],
            prices,
            [*sessions, {"session_date": future_day}],
            min_sessions=50,
        )

    bad_src = list(prices)
    bad_src[5] = {**bad_src[5], "source": "twse.other"}
    with pytest.raises(ValueError, match="HMM_V4_PRICE_GAP:source_mismatch"):
        build_v4_env(days[-1], bad_src, sessions, min_sessions=50)


def test_load_v4_env_and_explain_query_plan_use_search_zero_scan():
    schema_sql = (REPO_ROOT / "worker" / "domain-schemas" / "market.sql").read_text(encoding="utf-8")
    tables = {}
    for table_name in ("canonical_market_index_daily", "market_trading_sessions"):
        m = re.search(rf"CREATE TABLE IF NOT EXISTS {table_name}\s*\(.*?\);", schema_sql, re.S)
        assert m is not None, f"DDL for {table_name} not found in market.sql"
        tables[table_name] = m.group(0)

    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    for ddl in tables.values():
        conn.execute(ddl)

    # Verify EXPLAIN QUERY PLAN for all 3 SQL statements: SEARCH only, ZERO SCAN
    for label, sql, params in (
        ("prices", V4_PRICES_SQL, (SOURCE, "2020-05-04", "2026-12-21")),
        ("sessions", V4_SESSIONS_SQL, ("2020-05-04", "2026-12-21")),
        ("trading_day", V4_TRADING_DAY_SQL, ("2026-12-21",)),
    ):
        plan_rows = conn.execute(f"EXPLAIN QUERY PLAN {sql}", params).fetchall()
        details = [str(row["detail"]) for row in plan_rows]
        assert any("SEARCH" in d for d in details), f"{label} missing SEARCH: {details}"
        assert not any("SCAN" in d for d in details), f"{label} unexpectedly used SCAN: {details}"

    # End-to-end query via fake D1 client backed by in-memory SQLite
    days, prices, sessions = _make_series(60)
    for row in prices:
        conn.execute(
            "INSERT INTO canonical_market_index_daily (symbol, date, close, source, lineage_json, as_of_date) "
            "VALUES (?, ?, ?, ?, '{}', ?)",
            ("TAIEX", row["date"], row["close"], row["source"], row["date"]),
        )
    for row in sessions:
        conn.execute(
            "INSERT INTO market_trading_sessions (session_date, source, sample_size) VALUES (?, 'test', 1)",
            (row["session_date"],),
        )

    class SqliteClient:
        def query(self, sql, params=()):
            return [dict(r) for r in conn.execute(sql, params).fetchall()]

    client = SqliteClient()
    assert is_trading_session(days[-1], market_client=client) is True
    assert is_trading_session("2099-01-01", market_client=client) is False

    env = load_v4_env(days[-1], market_client=client, min_sessions=60)
    assert env["session_count"] == 60
    assert env["requested_run_date"] == days[-1]


def test_market_d1_proxy_is_query_only():
    from services.hmm_v4_inputs import MARKET

    assert hasattr(MARKET, "query")
    assert not hasattr(MARKET, "execute")
    assert not hasattr(MARKET, "batch_execute")
