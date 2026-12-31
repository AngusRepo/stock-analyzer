"""Card #1010 r1: daily FinLab writes go Modal -> controller /finlab/backfill/d1/batch; real PG16, real endpoint."""
import asyncio
import importlib.util
import os
import sys
import urllib.parse
from pathlib import Path

import pytest

from services.pg_d1_adapter import (PgConnectionPool, PgSqlRegistry, PgSqlRegistryEntry, register_pg_sql_registry, set_process_pg_pool)
from services.pg_native_routing import create_frozen_flow_routing, flow_routing_scope

SERVER = os.environ.get("PG16_TEST_URL", "").strip()
_REQUIRE = os.environ.get("CI", "").lower() == "true" or os.environ.get("REQUIRE_LIVE_PG_TESTS") == "1"
pytestmark = pytest.mark.skipif(not SERVER and not _REQUIRE, reason="PG16_TEST_URL not configured")
DB = f"sv_test_1010_proxy_{os.getpid()}"
DSN = urllib.parse.urlunsplit(urllib.parse.urlsplit(SERVER)._replace(path=f"/{DB}")) if SERVER else ""
RL = "pg_advisory_xact_lock(hashtextextended('market:canonical_trading_restrictions:' || $1::text, 0))"
HL = "pg_advisory_xact_lock(hashtext($1::text))"
CASES = {
    "restrictions": ("INSERT INTO canonical_trading_restrictions (symbol) VALUES (?)", "INSERT INTO market.canonical_trading_restrictions (symbol) VALUES ($1)", RL),
    "cnyes": ("INSERT INTO external_evidence_items (symbol) VALUES (?)", "INSERT INTO market.external_evidence_items (symbol) VALUES ($1)", HL),
    "taxonomy": ("INSERT INTO finlab_taxonomy_tags (symbol) VALUES (?)", "INSERT INTO market.finlab_taxonomy_tags (symbol) VALUES ($1)", HL),
}

@pytest.fixture
def pg(monkeypatch):
    for d in ("core","market","learning","ops","execution","paper","research"):
        monkeypatch.setenv(f"CF_D1_{d.upper()}_DB_ID", f"db-{d}")
    monkeypatch.setenv("MULTI_D1_ACTIVE_DOMAINS", "core,market,learning,ops,execution,paper,research")
    import psycopg

    with psycopg.connect(SERVER, autocommit=True) as c:
        c.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        c.execute(f"CREATE DATABASE {DB}")
    with psycopg.connect(DSN, autocommit=True) as c:
        c.execute("CREATE SCHEMA market")
        for t in ("canonical_trading_restrictions","external_evidence_items","finlab_taxonomy_tags"):
            c.execute(f"CREATE TABLE market.{t}(symbol text)")
    pool = PgConnectionPool(connect_fn=lambda: psycopg.connect(DSN, autocommit=False), max_size=4)
    prev = set_process_pg_pool(pool)
    register_pg_sql_registry(PgSqlRegistry([PgSqlRegistryEntry(domain="market", d1_sql=a, pg_sql=b, direction="write", locks=(l,)) for a, b, l in CASES.values()]))
    yield DSN
    register_pg_sql_registry(None); set_process_pg_pool(prev); pool.close_all()
    with psycopg.connect(SERVER, autocommit=True) as c:
        c.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")

@pytest.mark.parametrize("name", list(CASES))
def test_daily_finlab_batch_through_controller(pg, name):
    from routers import finlab
    req = finlab.FinLabD1BatchRequest(domain="market", statements=[{"sql": CASES[name][0], "params": ["A"]}])
    with flow_routing_scope(create_frozen_flow_routing({d: "pg" for d in ("core","market","learning","ops","execution","paper","research")})):
        out = asyncio.run(finlab.finlab_backfill_d1_batch(req))
    assert out["ok"] and out["success_count"] == 1


def test_d1_mode_takes_no_lock_and_passes_the_batch_through():
    from routers import finlab

    calls = []
    statements = [(CASES["restrictions"][0], ["A"])]
    assert finlab._run_d1_proxy_write("market", statements, lambda: calls.append(1) or {"ok": 1}) == {"ok": 1}
    assert calls == [1]


def test_tool_leaves_locking_to_the_controller_when_proxied(monkeypatch):
    path = Path(__file__).resolve().parents[2] / "tools" / "finlab_v4_remote_backfill.py"
    spec = importlib.util.spec_from_file_location("finlab_v4_remote_backfill_proxy_test", path)
    tool = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, tool)
    spec.loader.exec_module(tool)
    monkeypatch.setattr(tool, "controller_d1_proxy_configured", lambda: True)
    with flow_routing_scope(create_frozen_flow_routing({"market": "pg"})):
        with tool._optional_market_domain_tx(lock_key="market:canonical_trading_restrictions:finlab.trading_attention"):
            pass  # no PG pool in this process: taking the lock here would raise
