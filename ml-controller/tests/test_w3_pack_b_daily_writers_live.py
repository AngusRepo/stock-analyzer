"""Card #1010 r2: real daily functions on real PG16. Each write below has a PG lock rule in card #955;
a function that writes without its lock raises `pg_lock_required`, so the whole step is lost after cutover."""
import os
import re
import urllib.parse

import pytest

from services import pg_d1_adapter, recommendation_service, sector_flow_service
from services.pg_d1_adapter import (
    PgConnectionPool,
    PgSqlRegistry,
    PgSqlRegistryEntry,
    register_pg_sql_registry,
    set_process_pg_pool,
)
from services.pg_native_routing import create_frozen_flow_routing, flow_routing_scope

SERVER = os.environ.get("PG16_TEST_URL", "").strip()
_REQUIRE = os.environ.get("CI", "").lower() == "true" or os.environ.get("REQUIRE_LIVE_PG_TESTS") == "1"
pytestmark = pytest.mark.skipif(not SERVER and not _REQUIRE, reason="PG16_TEST_URL not configured")
DB = f"sv_test_1010_daily_{os.getpid()}"
DSN = urllib.parse.urlunsplit(urllib.parse.urlsplit(SERVER)._replace(path=f"/{DB}")) if SERVER else ""
DOMAINS = ("core", "market", "learning", "ops", "execution", "paper", "research")
DAY = "2027-01-11"
TAXONOMY_LOCK = "pg_advisory_xact_lock(hashtext($1::text))"
RECOMMENDATION_LOCK = "pg_advisory_xact_lock(hashtextextended('core:daily_recommendations:date:' || $1::text, 0))"


class _TestRegistry(PgSqlRegistry):
    """Test-only D1 -> PG text for the statements these functions send; the lock rule is the one in sql_write_locks.json."""

    def _resolve(self, domain, d1_sql, params=()):
        write = not d1_sql.lstrip().upper().startswith("SELECT")
        param_map = None
        if d1_sql.lstrip().startswith("UPDATE daily_recommendations"):
            # SQLite JSON functions are card #955's job; here only the row (date, stock) and the lock matter.
            key = "stock_id" if "stock_id=?" in d1_sql else "symbol"
            pg_sql = f"UPDATE core.daily_recommendations SET touched=touched+1 WHERE date=$1 AND {key}=$2"
            param_map = (len(params) - 2, len(params) - 1)
        else:
            count = iter(range(1, 1000))
            pg_sql = re.sub(r"\?", lambda _: f"${next(count)}", d1_sql)
            pg_sql = re.sub(r"\b(INTO|FROM|UPDATE)\s+(sector_\w+|daily_recommendations)", rf"\1 {domain}.\2", pg_sql)
            if "INSERT OR IGNORE" in pg_sql:
                pg_sql = pg_sql.replace("INSERT OR IGNORE", "INSERT") + " ON CONFLICT DO NOTHING"
        if write and domain == "market":
            # The adapter accepts any advisory lock for a hashtext rule, so check the key itself.
            tx = pg_d1_adapter._ACTIVE_PG_TX.get()
            assert tx is None or [h.key for h in tx.held_locks] == ["market:finlab_taxonomy_owner:repair"]
        lock = RECOMMENDATION_LOCK if domain == "core" else TAXONOMY_LOCK
        entry = PgSqlRegistryEntry(
            domain=domain, d1_sql=d1_sql, pg_sql=pg_sql, param_map=param_map,
            direction="write" if write else "read", locks=(lock,) if write else (),
        )
        return PgSqlRegistry([entry])._resolve(domain, d1_sql, params)


@pytest.fixture
def pg(monkeypatch):
    import psycopg

    for d in DOMAINS:
        monkeypatch.setenv(f"CF_D1_{d.upper()}_DB_ID", f"db-{d}")
    monkeypatch.setenv("MULTI_D1_ACTIVE_DOMAINS", ",".join(DOMAINS))
    with psycopg.connect(SERVER, autocommit=True) as c:
        c.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        c.execute(f"CREATE DATABASE {DB}")
    with psycopg.connect(DSN, autocommit=True) as c:
        c.execute("""
            CREATE SCHEMA market; CREATE SCHEMA core;
            CREATE TABLE market.sector_taxonomy_snapshot_runs_v1(snapshot_date text, tag_type text, snapshot_id text,
              membership_checksum text, expected_row_count int, persisted_row_count int, status text, error_code text,
              started_at text, completed_at text, updated_at text, PRIMARY KEY(snapshot_date, tag_type));
            CREATE TABLE market.sector_taxonomy_membership_snapshots_v1(snapshot_date text, snapshot_id text, tag_type text,
              tag text, symbol text CHECK (symbol <> 'BAD'), source text, source_as_of_date text, source_lineage_json text,
              membership_checksum text, PRIMARY KEY(snapshot_date, tag_type, tag, symbol));
            CREATE TABLE market.sector_flow_stocks(date text, theme text, symbol text, name text, net_amount float8,
              foreign_net float8, trust_net float8, volume_ratio float8, classification text);
            CREATE TABLE core.daily_recommendations(date text, stock_id int, symbol text, touched int DEFAULT 0);
            INSERT INTO core.daily_recommendations(date, stock_id, symbol) VALUES ('2027-01-11',1,'AAA'),('2027-01-11',2,'BBB');
            INSERT INTO market.sector_flow_stocks(date, theme, symbol) VALUES ('2027-01-11','old','ZZZ')
        """)
    pool = PgConnectionPool(connect_fn=lambda: psycopg.connect(DSN, autocommit=False), max_size=4)
    previous = set_process_pg_pool(pool)
    register_pg_sql_registry(_TestRegistry())

    def rows(sql):
        with psycopg.connect(DSN, autocommit=True) as c:
            return c.execute(sql).fetchall()

    with flow_routing_scope(create_frozen_flow_routing({d: "pg" for d in DOMAINS})):
        yield rows
    register_pg_sql_registry(None)
    set_process_pg_pool(previous)
    pool.close_all()
    with psycopg.connect(SERVER, autocommit=True) as c:
        c.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _persist(symbols):
    source = sector_flow_service.FINLAB_TAXONOMY_SOURCES["industry"]
    return sector_flow_service._persist_taxonomy_snapshot(
        "industry", DAY,
        [{"tag": "T", "symbol": s, "source": source, "source_as_of_date": DAY, "lineage_json": None} for s in symbols],
        {"T": symbols},
    )


def test_daily_taxonomy_snapshot_is_written(pg, monkeypatch):
    monkeypatch.setattr(sector_flow_service, "_write_unchanged_taxonomy_receipt", lambda *a: False)
    symbols = [f"S{i:04d}" for i in range(250)]
    snapshot_id, _ = _persist(symbols)
    assert pg("SELECT snapshot_id, status, persisted_row_count FROM market.sector_taxonomy_snapshot_runs_v1") == [
        (snapshot_id, "ready", 250)]
    assert _persist(symbols)[0] == snapshot_id  # same day again: read-only


def test_failed_taxonomy_snapshot_keeps_its_own_error_and_is_marked_failed(pg, monkeypatch):
    monkeypatch.setattr(sector_flow_service, "_write_unchanged_taxonomy_receipt", lambda *a: False)
    with pytest.raises(Exception) as caught:
        _persist(["AAA", "BAD"])
    assert "23514" in str(caught.value)
    assert pg("SELECT status FROM market.sector_taxonomy_snapshot_runs_v1") == [("failed",)]


@pytest.mark.parametrize("flow,expected", [(1.0, [("T", "AAA")]), (0.0, [])])
def test_daily_theme_stock_details_replace_the_day(pg, monkeypatch, flow, expected):
    monkeypatch.setattr(sector_flow_service, "_load_stock_names", lambda: {})
    sector_flow_service.write_sector_flow_stock_details(
        as_of_date=DAY, tag_members={"T": ["AAA"]},
        symbol_flows={"AAA": {"total_net": flow, "foreign_net": flow, "trust_net": 0.0}})
    assert pg("SELECT theme, symbol FROM market.sector_flow_stocks") == expected


def _recommendation_statement(stock_id):
    return ("UPDATE daily_recommendations SET symbol=? WHERE date=? AND stock_id=?", ["X", DAY, stock_id])


def _patch_recommendations(monkeypatch, stock_ids):
    monkeypatch.setattr(recommendation_service, "_filter_to_existing_recommendation_seed_rows", lambda recs, day: recs)
    monkeypatch.setattr(recommendation_service, "_delete_stale_recommendation_rows", lambda recs, day: 0)
    monkeypatch.setattr(recommendation_service, "build_recommendation_update_statements",
                        lambda recs, day: [_recommendation_statement(i) for i in stock_ids])


def test_daily_recommendations_are_updated(pg, monkeypatch):
    _patch_recommendations(monkeypatch, [1, 2])
    assert recommendation_service.update_recommendations_in_d1([{"stock_id": 1}, {"stock_id": 2}], DAY) == 2
    assert pg("SELECT touched FROM core.daily_recommendations") == [(1,), (1,)]


def test_partial_recommendation_update_is_rolled_back(pg, monkeypatch):
    _patch_recommendations(monkeypatch, [1, 99])
    with pytest.raises(RuntimeError, match="touched 1/2 rows"):
        recommendation_service.update_recommendations_in_d1([{"stock_id": 1}, {"stock_id": 99}], DAY)
    assert pg("SELECT sum(touched) FROM core.daily_recommendations") == [(0,)]


def test_filtered_recommendations_are_marked_non_buy(pg):
    assert recommendation_service.delete_filtered_recommendations(["BBB"], DAY, rfs_shadow_packet={}) == 1
    assert pg("SELECT symbol FROM core.daily_recommendations WHERE touched=1") == [("BBB",)]
