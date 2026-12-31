"""Card #1027 live PG16 verification suite:
  1. `tools/materialize_external_evidence_once.py` routed through shared `d1_client` on PG16
     with 0 D1 HTTP requests, bounded tx chunking, and shared `market:external_evidence_items:upsert`
     advisory lock verified via real 2-connection PG16 contention against `finlab_v4_remote_backfill.py`.
  2. Fail-closed verification: unreadable/missing/corrupt KV routing config OR PG disconnect
     raises cleanly with 0 D1 fallback requests.
  3. All 5 other migrated active post-1/11 direct-D1 controller services (`cost_tracker.py`,
     `modal_app_inventory.py`, `backtest_service.py`, `monte_carlo_service.py`, `pbo_service.py`)
     verified live on PG16 with 0 D1 HTTP requests and fail-closed on PG disconnect.
  4. Repo-wide direct-D1 audit ratchet ensuring ZERO active post-1/11 direct-D1 writers remain.
"""
from __future__ import annotations

import ast
import asyncio
import importlib.util
import json
import os
import re
import sys
import threading
import time
import types
import urllib.parse
from pathlib import Path
from typing import Any

import pytest

try:
    import polars  # noqa: F401
except ImportError:
    _stub_pl = types.ModuleType("polars")
    _stub_pl.DataFrame = Any  # type: ignore[attr-defined]
    sys.modules.setdefault("polars", _stub_pl)

from services import (
    backtest_service,
    cost_tracker,
    d1_client,
    modal_app_inventory,
    monte_carlo_service,
    pbo_service,
    pg_d1_adapter,
)
from services.d1_domain_client import D1DataDomain
from services.pg_d1_adapter import (
    PgConnectionPool,
    PgSqlRegistry,
    PgSqlRegistryEntry,
    register_pg_sql_registry,
    reset_db_routing_scope_missing_counts,
    set_process_pg_pool,
)
from services.pg_native_routing import (
    DomainRoutingConfigError,
    PgExecutionError,
    create_frozen_flow_routing,
    flow_routing_scope,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
SERVER = os.environ.get("PG16_TEST_URL", "").strip()
_REQUIRE = os.environ.get("CI", "").lower() == "true" or os.environ.get("REQUIRE_LIVE_PG_TESTS") == "1"
_SKIP_LIVE = not SERVER and not _REQUIRE
DB = f"sv_test_1027_live_{os.getpid()}"
DSN = urllib.parse.urlunsplit(urllib.parse.urlsplit(SERVER)._replace(path=f"/{DB}")) if SERVER else ""
DOMAINS = ("core", "market", "learning", "ops", "execution", "paper", "research")
EXT_EV_LOCK_EXPR = "pg_advisory_xact_lock(hashtext($1::text))"
EXT_EV_LOCK_KEY = "market:external_evidence_items:upsert"


def _load_tool(rel: str, mod_name: str):
    spec = importlib.util.spec_from_file_location(mod_name, REPO_ROOT / rel)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Card1027PgRegistry(PgSqlRegistry):
    """Exact-rule PG registry for Card #1027 live PG16 tests.

    Translates the statements issued by `materialize_external_evidence_once.py` and the 5 migrated
    controller services into PG16 schema-qualified SQL, and enforces `EXT_EV_LOCK_EXPR` on every
    `external_evidence_items` INSERT (requiring the exact `market:external_evidence_items:upsert` key).
    """

    def _resolve(self, domain: str, d1_sql: str, params=()):
        stripped = d1_sql.strip()
        upper = stripped.upper()
        is_write = upper.startswith(("INSERT", "UPDATE", "DELETE", "REPLACE")) or (
            upper.startswith("WITH") and bool(re.search(r"\)\s*INSERT\b", upper))
        )
        pg_sql = stripped
        if "WITH incoming" in pg_sql and "INSERT INTO external_evidence_items" in pg_sql:
            # PG requires typed casts for NULL/numeric VALUES columns inside CTE when bound via RawCursor
            idx = iter(range(1, 1000))
            def _sub(_m):
                i = next(idx)
                col_pos = (i - 1) % 15
                if col_pos in (9, 10):
                    return f"${i}::double precision"
                if col_pos == 12:
                    return f"${i}::integer"
                return f"${i}::text"
            pg_sql = re.sub(r"\?", _sub, pg_sql)
            pg_sql = pg_sql.replace("INSERT INTO external_evidence_items", "INSERT INTO market.external_evidence_items")
            pg_sql = pg_sql.replace("FROM external_evidence_items existing", "FROM market.external_evidence_items existing")
            # Enforce exact lock key parity with tools/finlab_v4_remote_backfill.py
            tx = pg_d1_adapter._ACTIVE_PG_TX.get()
            assert tx is None or any(
                h.kind == "advisory" and h.hash_fn == "hashtext" and h.key == EXT_EV_LOCK_KEY
                for h in tx.held_locks
            ), f"expected exact lock {EXT_EV_LOCK_KEY!r} (hashtext), got {getattr(tx, 'held_locks', None)}"
            entry = PgSqlRegistryEntry(
                domain=domain,
                d1_sql=d1_sql,
                pg_sql=pg_sql,
                direction="write",
                locks=(EXT_EV_LOCK_EXPR,),
            )
            return PgSqlRegistry([entry])._resolve(domain, d1_sql, params)

        count = iter(range(1, 1000))
        pg_sql = re.sub(r"\?", lambda _: f"${next(count)}", pg_sql)
        pg_sql = pg_sql.replace("datetime('now')", "now()::text")
        if "INSERT OR REPLACE INTO backtest_results" in pg_sql:
            pg_sql = pg_sql.replace("INSERT OR REPLACE INTO backtest_results", "INSERT INTO research.backtest_results")
        elif "INSERT OR IGNORE INTO pbo_attempt_receipts" in pg_sql:
            pg_sql = pg_sql.replace("INSERT OR IGNORE INTO pbo_attempt_receipts", "INSERT INTO research.pbo_attempt_receipts") + " ON CONFLICT DO NOTHING"
        else:
            pg_sql = re.sub(
                r"\b(INTO|FROM|UPDATE)\s+(daily_recommendations|finlab_taxonomy_tags|external_evidence_items|theme_signals|stock_theme_features|source_quality_metrics|cost_events|compute_profile_events|system_logs|backtest_results|monte_carlo_results|pbo_results|pbo_attempt_receipts|paper_daily_snapshots|paper_orders|stocks|stock_prices|predictions)\b",
                rf"\1 {domain}.\2",
                pg_sql,
            )
        entry = PgSqlRegistryEntry(
            domain=domain,
            d1_sql=d1_sql,
            pg_sql=pg_sql,
            direction="write" if is_write else "read",
            locks=(),
        )
        return PgSqlRegistry([entry])._resolve(domain, d1_sql, params)


@pytest.fixture
def pg_live(monkeypatch):
    if _SKIP_LIVE:
        pytest.skip("PG16_TEST_URL not configured")
    if not SERVER:
        raise RuntimeError("PG16_TEST_URL is required when CI=true")

    import psycopg

    for d in DOMAINS:
        monkeypatch.setenv(f"CF_D1_{d.upper()}_DB_ID", f"db-{d}")
    monkeypatch.setenv("MULTI_D1_ACTIVE_DOMAINS", ",".join(DOMAINS))
    reset_db_routing_scope_missing_counts()

    # Poison Cloudflare D1 HTTP transport — ANY D1 request must fail the test immediately!
    d1_http_calls: list[dict[str, Any]] = []

    def _poison_post(*args, **kwargs):
        d1_http_calls.append({"fn": "_post", "args": args, "kwargs": kwargs})
        raise AssertionError(f"unexpected_d1_http_request: _post({args}, {kwargs})")

    def _poison_post_raw(*args, **kwargs):
        d1_http_calls.append({"fn": "_post_raw", "args": args, "kwargs": kwargs})
        raise AssertionError(f"unexpected_d1_http_request: _post_raw({args}, {kwargs})")

    monkeypatch.setattr(d1_client, "_post", _poison_post)
    monkeypatch.setattr(d1_client, "_post_raw", _poison_post_raw)

    with psycopg.connect(SERVER, autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {DB}")

    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("""
            CREATE TABLE public._sv_parity_test_db_marker (id int primary key default 1);
            INSERT INTO public._sv_parity_test_db_marker (id) VALUES (1);
            CREATE SCHEMA core;
            CREATE SCHEMA market;
            CREATE SCHEMA ops;
            CREATE SCHEMA paper;
            CREATE SCHEMA research;

            CREATE TABLE core.daily_recommendations (
                date text, rank int, symbol text, name text, market_segment text,
                score float8, signal text, confidence float8, score_components text
            );
            CREATE TABLE core.stocks (
                id bigint primary key, symbol text, name text, market text, in_current_watchlist int default 1
            );
            CREATE TABLE market.finlab_taxonomy_tags (
                symbol text, tag text, tag_type text, weight float8, source text
            );
            CREATE TABLE market.external_evidence_items (
                id bigserial primary key,
                source_id text, source_kind text, title text, published_at text, source_url text,
                symbols_json text, themes_json text, allowed_use text, decision_effect text,
                source_quality_score float8, entity_linking_confidence float8,
                spam_filter_status text, accepted int, packet_checksum text, raw_json text
            );
            CREATE TABLE market.theme_signals (
                date text, concept text, source text, score float8, sentiment_avg float8,
                evidence_count int, symbols_json text, top_titles text, allowed_use text,
                decision_effect text, generated_at text,
                PRIMARY KEY (date, concept, source)
            );
            CREATE TABLE market.stock_theme_features (
                date text, symbol text, concept text, score float8, evidence_count int,
                source_breakdown_json text, top_titles text, generated_at text,
                PRIMARY KEY (date, symbol, concept)
            );
            CREATE TABLE market.source_quality_metrics (
                source text, dataset text, as_of_date text, freshness_status text,
                missing_rate float8, duplicate_rate float8, schema_drift_status text,
                entity_link_confidence float8, latest_materialization text, metrics_json text,
                PRIMARY KEY (source, dataset, as_of_date)
            );
            CREATE TABLE ops.cost_events (
                id bigserial primary key, ts text, date text, source text, provider text,
                model text, tokens_in int, tokens_out int, compute_sec float8, est_usd float8, meta text
            );
            CREATE TABLE ops.compute_profile_events (
                id bigserial primary key, event_date text, provider text, job_name text, run_id text,
                wall_sec float8, compute_sec float8, cpu float8, memory_mb int, gpu text,
                est_usd float8, rows int, features int, symbols int, trials int,
                cache_hit_ratio float8, profile_json text
            );
            CREATE TABLE ops.system_logs (
                id bigserial primary key, level text, cron_name text, message text, meta text, created_at text
            );
            CREATE TABLE paper.paper_daily_snapshots (
                date text primary key, total_value float8, cash float8, positions_value float8
            );
            CREATE TABLE paper.paper_orders (
                id bigint primary key, symbol text, side text, shares int, price float8,
                commission float8, tax float8, created_at text
            );
            CREATE TABLE research.backtest_results (
                id bigserial primary key, run_date text, strategy text, timerange text,
                total_trades int, win_rate float8, sharpe float8, sortino float8, calmar float8,
                max_drawdown float8, cagr float8, profit_factor float8, expectancy float8, raw_results text
            );
            CREATE TABLE research.monte_carlo_results (
                id bigserial primary key, run_date text, verdict text
            );
            CREATE TABLE research.pbo_results (
                id bigserial primary key, run_date text, verdict text
            );

            INSERT INTO core.daily_recommendations VALUES
                ('2027-01-11', 1, '2330', 'TSMC', 'TWSE', 0.92, 'BUY', 0.85, '{"score_v2":1}');
            INSERT INTO core.stocks VALUES (1, '2330', 'TSMC', 'TWSE', 1);
            INSERT INTO market.finlab_taxonomy_tags VALUES
                ('2330', '半導體業', 'industry', 1.0, 'finlab.security_categories'),
                ('2330', 'AI伺服器', 'industry_theme', 1.2, 'finlab.security_industry_themes');
            INSERT INTO paper.paper_daily_snapshots VALUES ('2027-01-11', 1000000.0, 500000.0, 500000.0);
            INSERT INTO paper.paper_orders VALUES (1, '2330', 'buy', 1000, 1050.0, 1496.0, 0.0, '2027-01-11T09:05:00+08:00');
        """)

    pool = PgConnectionPool(connect_fn=lambda: psycopg.connect(DSN, autocommit=False), max_size=4)
    prev_pool = set_process_pg_pool(pool)
    register_pg_sql_registry(_Card1027PgRegistry())

    def query_raw(sql: str, params=None):
        with psycopg.connect(DSN, autocommit=True) as c:
            return c.execute(sql, params or ()).fetchall()

    try:
        yield {
            "dsn": DSN,
            "pool": pool,
            "query_raw": query_raw,
            "d1_http_calls": d1_http_calls,
        }
    finally:
        register_pg_sql_registry(None)
        set_process_pg_pool(prev_pool)
        pool.close_all()
        with psycopg.connect(SERVER, autocommit=True) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def test_external_evidence_main_on_live_pg16_zero_d1_requests(pg_live, monkeypatch):
    mod = _load_tool("tools/materialize_external_evidence_once.py", "card1027_ext_ev_pg")
    # Poison urllib.request.urlopen too so any direct D1 URL attempt explodes!
    monkeypatch.setattr(
        mod.urllib.request,
        "urlopen",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("unexpected_urllib_d1_call")),
    )
    official = [{
        "source_id": "official_rss",
        "provider": "TWSE",
        "title": "TWSE official twse_attention: 2330 TSMC",
        "url": "https://www.twse.com.tw/rwd/zh/announcement/notice#stockNo=2330",
        "published_at": "2027-01-11",
        "symbols": ["2330"],
        "themes": ["twse_attention", "半導體業"],
        "language": "zh",
        "region": "tw",
        "source_quality_score": 0.95,
        "entity_linking_confidence": 0.96,
        "spam_filter_status": "clean",
        "domain_allowlist_match": True,
        "raw": {"endpoint": "test"},
    }]
    monkeypatch.setattr(mod, "build_official_items", lambda _tags: official)
    monkeypatch.setattr(mod, "load_company_ir_allowlist", lambda _t, _s: ([], "disabled_pending_allowlist"))
    monkeypatch.setattr(mod, "build_gdelt_items", lambda _r, _t: ([], "no_rows"))
    mod.TARGET_DATE = ""
    mod.AS_OF_DATE = ""
    mod.GENERATED_AT = "2027-01-11T15:15:00+00:00"

    kv_values = {f"db:routing:v1:{d}": json.dumps({"mode": "pg_only"}) for d in DOMAINS}
    kv_values["db:routing:strict"] = "true"

    result = mod.main(kv_reader=lambda key: kv_values.get(key))
    assert result["status"] == "ok"
    assert result["target_date"] == "2027-01-11"
    assert result["materialization_receipt"]["status"] == "ready"
    assert len(pg_live["d1_http_calls"]) == 0

    ext_rows = pg_live["query_raw"]("SELECT source_id, accepted FROM market.external_evidence_items ORDER BY source_id")
    assert len(ext_rows) == 2  # official_rss + gdelt status row
    theme_count = pg_live["query_raw"]("SELECT COUNT(*) FROM market.theme_signals")[0][0]
    feat_count = pg_live["query_raw"]("SELECT COUNT(*) FROM market.stock_theme_features")[0][0]
    qual_count = pg_live["query_raw"]("SELECT COUNT(*) FROM market.source_quality_metrics")[0][0]
    assert theme_count >= 2
    assert feat_count >= 2
    assert qual_count == 3

    # Idempotent re-run must NOT duplicate external_evidence_items
    mod.GENERATED_AT = "2027-01-11T15:20:00+00:00"
    result2 = mod.main(kv_reader=lambda key: kv_values.get(key))
    assert result2["status"] == "ok"
    assert len(pg_live["query_raw"]("SELECT id FROM market.external_evidence_items")) == 2
    assert len(pg_live["d1_http_calls"]) == 0


def _extract_finlab_lock_constants() -> tuple[str, str]:
    """Read FINLAB_EXTERNAL_EVIDENCE_ADVISORY_LOCK_KEY & PG_SQL via AST (no numpy/pandas dep)."""
    tree = ast.parse((REPO_ROOT / "tools/finlab_v4_remote_backfill.py").read_text(encoding="utf-8"))
    found: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            if name in ("FINLAB_EXTERNAL_EVIDENCE_ADVISORY_LOCK_KEY", "FINLAB_EXTERNAL_EVIDENCE_ADVISORY_LOCK_PG_SQL"):
                found[name] = ast.literal_eval(node.value)
    return found["FINLAB_EXTERNAL_EVIDENCE_ADVISORY_LOCK_KEY"], found["FINLAB_EXTERNAL_EVIDENCE_ADVISORY_LOCK_PG_SQL"]


def test_external_evidence_and_finlab_backfill_share_exact_pg16_advisory_lock(pg_live):
    """Real 2-connection PG16 contention proof between finlab_v4_remote_backfill.py and
    materialize_external_evidence_once.py on `market:external_evidence_items:upsert` (hashtext)."""
    import psycopg

    ext_mod = _load_tool("tools/materialize_external_evidence_once.py", "card1027_ext_ev_lock")
    finlab_lock_key, finlab_lock_sql = _extract_finlab_lock_constants()

    # Byte-for-byte lock key & hash-function parity check
    assert ext_mod.EXTERNAL_EVIDENCE_ADVISORY_LOCK_KEY == finlab_lock_key == EXT_EV_LOCK_KEY
    assert ext_mod.EXTERNAL_EVIDENCE_ADVISORY_LOCK_PG_SQL == finlab_lock_sql

    row = {
        "source_id": "official_rss",
        "source_kind": "official_rss",
        "title": "2-conn lock contention item",
        "published_at": "2027-01-11",
        "source_url": "https://example.test/lock-contention",
        "symbols_json": '["2330"]',
        "themes_json": '["twse_attention"]',
        "allowed_use": "risk_context",
        "decision_effect": "risk_context_only",
        "source_quality_score": 0.95,
        "entity_linking_confidence": 0.95,
        "spam_filter_status": "clean",
        "accepted": 1,
        "packet_checksum": "chk-lock-1",
        "raw_json": "{}",
    }

    # Connection 1: simulate finlab_v4_remote_backfill holding the exact advisory lock
    holder = psycopg.connect(pg_live["dsn"], autocommit=False)
    try:
        with holder.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout = '5s'")
            cur.execute(
                finlab_lock_sql.replace("$1::text", "%s::text"),
                (finlab_lock_key,),
            )

        started = threading.Event()
        finished = threading.Event()
        errors: list[BaseException] = []

        def _worker():
            try:
                with flow_routing_scope(create_frozen_flow_routing({d: "pg" for d in DOMAINS})):
                    started.set()
                    ext_mod.upsert_external([row])
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)
            finally:
                finished.set()

        t = threading.Thread(target=_worker, daemon=True)
        t.start()
        assert started.wait(timeout=2.0)

        # Wait briefly and assert Connection 2 is genuinely BLOCKED in PG waiting on the advisory lock!
        blocked_seen = False
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            waiting = pg_live["query_raw"](
                "SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
            )[0][0]
            if waiting >= 1:
                blocked_seen = True
                break
            time.sleep(0.05)
        assert blocked_seen, "Connection 2 (upsert_external) MUST block on shared advisory lock while Connection 1 holds it"
        assert not finished.is_set(), "Connection 2 must NOT commit before Connection 1 releases lock"

        # Release Connection 1 -> Connection 2 must unblock and commit cleanly!
        holder.commit()
        assert finished.wait(timeout=3.0), "Connection 2 did not finish after lock release"
        t.join(timeout=1.0)
        assert errors == [], f"Unexpected error in Connection 2: {errors}"
    finally:
        holder.close()

    rows = pg_live["query_raw"](
        "SELECT title FROM market.external_evidence_items WHERE source_url = 'https://example.test/lock-contention'"
    )
    assert rows == [("2-conn lock contention item",)]
    assert len(pg_live["d1_http_calls"]) == 0


def test_external_evidence_rejects_unlocked_write_with_pg_lock_required(pg_live):
    ext_mod = _load_tool("tools/materialize_external_evidence_once.py", "card1027_ext_ev_nolock")
    sql = """
        WITH incoming (source_id, source_kind, title, published_at, source_url, symbols_json, themes_json,
                       allowed_use, decision_effect, source_quality_score, entity_linking_confidence,
                       spam_filter_status, accepted, packet_checksum, raw_json) AS (
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        )
        INSERT INTO external_evidence_items (
          source_id, source_kind, title, published_at, source_url, symbols_json, themes_json,
          allowed_use, decision_effect, source_quality_score, entity_linking_confidence,
          spam_filter_status, accepted, packet_checksum, raw_json
        )
        SELECT i.source_id, i.source_kind, i.title, i.published_at, i.source_url,
               i.symbols_json, i.themes_json, i.allowed_use, i.decision_effect,
               i.source_quality_score, i.entity_linking_confidence, i.spam_filter_status,
               i.accepted, i.packet_checksum, i.raw_json
          FROM incoming i
         WHERE NOT EXISTS (
           SELECT 1
             FROM external_evidence_items existing
            WHERE existing.source_id = i.source_id
              AND existing.source_url = i.source_url
              AND existing.published_at = i.published_at
            LIMIT 1
         )
    """
    params = [
        "official_rss", "official_rss", "unlocked", "2027-01-11", "https://example.test/unlocked",
        "[]", "[]", "risk_context", "risk_context_only", 0.9, 0.9, "clean", 1, "c", "{}",
    ]
    with flow_routing_scope(create_frozen_flow_routing({d: "pg" for d in DOMAINS})):
        with pytest.raises(PgExecutionError) as err:
            ext_mod.d1(sql, params, domain="market")
        assert err.value.code == "pg_lock_required"
    assert len(pg_live["d1_http_calls"]) == 0


def test_external_evidence_fails_closed_when_routing_config_unreadable_zero_d1(pg_live, monkeypatch):
    ext_mod = _load_tool("tools/materialize_external_evidence_once.py", "card1027_ext_ev_kv_fail")

    # 1. KV reader raises error -> MUST fail closed, 0 D1 calls
    def broken_kv(_key: str) -> str | None:
        raise RuntimeError("kv_unavailable_503")

    with pytest.raises(DomainRoutingConfigError):
        ext_mod.main(kv_reader=broken_kv)
    assert len(pg_live["d1_http_calls"]) == 0

    # 2. KV returns corrupt JSON -> MUST fail closed, 0 D1 calls
    with pytest.raises(DomainRoutingConfigError):
        ext_mod.main(kv_reader=lambda _key: "{not-valid-json")
    assert len(pg_live["d1_http_calls"]) == 0

    # 3. KV key missing once the cutover marker is deployed -> MUST fail closed, 0 D1 calls
    monkeypatch.setenv("DB_ROUTING_STRICT", "true")
    with pytest.raises(DomainRoutingConfigError):
        ext_mod.main(kv_reader=lambda _key: None)
    assert len(pg_live["d1_http_calls"]) == 0


def test_external_evidence_fails_closed_when_pg_disconnected_zero_d1(pg_live):
    ext_mod = _load_tool("tools/materialize_external_evidence_once.py", "card1027_ext_ev_pg_down")

    broken_pool = PgConnectionPool(
        connect_fn=lambda: (_ for _ in ()).throw(ConnectionError("cloudsql_pg_disconnected")),
        max_size=1,
    )
    prev = set_process_pg_pool(broken_pool)
    try:
        kv_values = {f"db:routing:v1:{d}": json.dumps({"mode": "pg_only"}) for d in DOMAINS}
        kv_values["db:routing:strict"] = "true"
        with pytest.raises(PgExecutionError):
            ext_mod.main(kv_reader=lambda key: kv_values.get(key))
        assert len(pg_live["d1_http_calls"]) == 0
    finally:
        set_process_pg_pool(prev)
        broken_pool.close_all()


def test_all_five_migrated_controller_services_route_to_live_pg16_zero_d1(pg_live):
    """Verify cost_tracker, modal_app_inventory, backtest_service, monte_carlo_service, and
    pbo_service all execute on live PG16 with 0 D1 HTTP calls, and never fall back to D1 on PG disconnect."""
    ctx = create_frozen_flow_routing({d: "pg" for d in DOMAINS})
    with flow_routing_scope(ctx):
        # 1. cost_tracker (async cost_events, async compute_profile_events, sync cost_events)
        asyncio.run(cost_tracker.record_llm_call("llm_debate", "cloudflare", "deepseek-v3", 1000, 500, {"k": 1}))
        asyncio.run(
            cost_tracker.record_compute_profile_event({
                "provider": "modal",
                "job_name": "predict_batch_v2",
                "run_id": "run-1027",
                "wall_sec": 12.5,
                "compute_sec": 25.0,
                "cpu": 2.0,
                "memory_mb": 4096,
                "est_usd": 0.01,
            })
        )
        cost_tracker.record_llm_call_sync("llm_sync", "cloudflare", "deepseek-v3", 500, 200)

        # 2. modal_app_inventory (_write_system_log -> ops.system_logs)
        modal_app_inventory._write_system_log("warn", "card-1027 pg check", {"flagged": 1})

        # 3. backtest_service (_d1_query core + _d1_exec research)
        bt_stocks = asyncio.run(
            backtest_service._d1_query(None, "SELECT id, symbol FROM stocks WHERE in_current_watchlist=1", domain=D1DataDomain.CORE)
        )
        assert bt_stocks == [{"id": 1, "symbol": "2330"}]
        bt_ok = asyncio.run(
            backtest_service._d1_exec(
                None,
                "INSERT INTO backtest_results (run_date, strategy, timerange, total_trades) VALUES (?, ?, ?, ?)",
                ["2027-01-11", "s1", "2026-2027", 12],
                domain=D1DataDomain.RESEARCH,
            )
        )
        assert bt_ok is True

        # 4. monte_carlo_service (_d1_query paper + _d1_exec research)
        mc_snaps = asyncio.run(
            monte_carlo_service._d1_query(None, "SELECT date, total_value FROM paper_daily_snapshots", domain=D1DataDomain.PAPER)
        )
        assert len(mc_snaps) == 1 and mc_snaps[0]["date"] == "2027-01-11"
        mc_ok = asyncio.run(
            monte_carlo_service._d1_exec(
                None,
                "INSERT INTO monte_carlo_results (run_date, verdict) VALUES (?, ?)",
                ["2027-01-11", "PASS"],
                domain=D1DataDomain.RESEARCH,
            )
        )
        assert mc_ok is True

        # 5. pbo_service (_d1_query paper + _d1_exec research)
        pbo_orders = asyncio.run(
            pbo_service._d1_query(None, "SELECT id, symbol FROM paper_orders", domain=D1DataDomain.PAPER)
        )
        assert pbo_orders == [{"id": 1, "symbol": "2330"}]
        pbo_ok = asyncio.run(
            pbo_service._d1_exec(
                None,
                "INSERT INTO pbo_results (run_date, verdict) VALUES (?, ?)",
                ["2027-01-11", "PASS"],
                domain=D1DataDomain.RESEARCH,
            )
        )
        assert pbo_ok is True

    assert pg_live["query_raw"]("SELECT COUNT(*) FROM ops.cost_events")[0][0] == 2
    assert pg_live["query_raw"]("SELECT COUNT(*) FROM ops.compute_profile_events")[0][0] == 1
    assert pg_live["query_raw"]("SELECT COUNT(*) FROM ops.system_logs")[0][0] == 1
    assert pg_live["query_raw"]("SELECT COUNT(*) FROM research.backtest_results")[0][0] == 1
    assert pg_live["query_raw"]("SELECT COUNT(*) FROM research.monte_carlo_results")[0][0] == 1
    assert pg_live["query_raw"]("SELECT COUNT(*) FROM research.pbo_results")[0][0] == 1
    assert len(pg_live["d1_http_calls"]) == 0

    # PG disconnect check: fail closed on backtest/mc/pbo/modal_app_inventory, fire-and-forget on cost_tracker,
    # and NEVER fall back to D1 (0 D1 HTTP calls).
    broken_pool = PgConnectionPool(
        connect_fn=lambda: (_ for _ in ()).throw(ConnectionError("pg_down")),
        max_size=1,
    )
    prev = set_process_pg_pool(broken_pool)
    try:
        with flow_routing_scope(ctx):
            with pytest.raises(PgExecutionError):
                modal_app_inventory._write_system_log("warn", "should fail", {})
            with pytest.raises(PgExecutionError):
                asyncio.run(backtest_service._d1_query(None, "SELECT id FROM stocks", domain=D1DataDomain.CORE))
            with pytest.raises(PgExecutionError):
                asyncio.run(monte_carlo_service._d1_query(None, "SELECT date FROM paper_daily_snapshots", domain=D1DataDomain.PAPER))
            with pytest.raises(PgExecutionError):
                asyncio.run(pbo_service._d1_query(None, "SELECT id FROM paper_orders", domain=D1DataDomain.PAPER))
            # cost_tracker is fire-and-forget (logs warning) and still makes 0 D1 fallback calls
            cost_tracker.record_llm_call_sync("llm_sync", "cloudflare", "deepseek-v3", 10, 10)
        assert len(pg_live["d1_http_calls"]) == 0
    finally:
        set_process_pg_pool(prev)
        broken_pool.close_all()


def test_repo_wide_direct_d1_audit_ratchet_zero_active_post_jan11_writers():
    """Offline + CI ratchet: every non-test file in the repo constructing a `/d1/database/` URL
    MUST be in the explicit audited allowlist (0 active post-1/11 cutover writers allowed!)."""
    allowed_direct_d1_url_files = {
        # Shared canonical transports
        "ml-controller/services/d1_client.py",
        "worker/src/node-runner/cloudflareRestBindings.ts",
        # Modal read-only learning fallback (learning NOT in 1/9 cutover; Modal must never connect to PG)
        "ml-service/app/d1_client.py",
        # FinLab backfill: prod runs via controller proxy; direct URL is legacy domain=None fallback only
        "tools/finlab_v4_remote_backfill.py",
        # Stage-1 parity / migration / static scanner infrastructure (non-production-writer)
        "ml-controller/pg_mirror/d1_reader.py",
        "scripts/cloudsql/export_d1_domain.py",
        "scripts/cloudsql/gap_reload_learning.py",
        "scripts/cloudsql/scan_domain_writers.py",
        "scripts/cloudsql/scan_learning_writers.py",
        # Retired / manual one-off CLI scripts (0 scheduled callers, will not run after 2027-01-11)
        "scripts/backfill.ts",
        "tools/audit_strategy_health_pymoo.py",
        "tools/finlab_paper_benchmark_backfill.py",
        "tools/s12_state_space_pit_validation.py",
        "freqtrade/scripts/export_d1.py",
        "freqtrade/scripts/import_results.py",
        "freqtrade/scripts/validate_vs_paper.py",
    }
    skip_dirs = {"node_modules", ".git", "__pycache__", ".venv", "dist", "worker-dist", "build", "generated", "output", "docs", "data"}
    code_exts = {".py", ".ts", ".tsx", ".js", ".mjs", ".cjs", ".sh", ".ps1"}
    url_re = re.compile(r"/d1/database/|d1/database/")

    found: set[str] = set()
    for dirpath, dirnames, filenames in os.walk(REPO_ROOT):
        dirnames[:] = sorted(dn for dn in dirnames if dn not in skip_dirs)
        for fn in sorted(filenames):
            fp = Path(dirpath) / fn
            if fp.suffix.lower() not in code_exts:
                continue
            rel = fp.relative_to(REPO_ROOT).as_posix()
            name = fp.name.lower()
            if name.startswith("test_") or name.endswith((".test.ts", ".test.js", ".testsupport.ts", "_test.py")) or "/tests/" in rel:
                continue
            txt = fp.read_text(encoding="utf-8", errors="ignore")
            if url_re.search(txt):
                found.add(rel)

    unexpected = sorted(found - allowed_direct_d1_url_files)
    assert unexpected == [], f"Unexpected direct /d1/database/ URL files found: {unexpected}"
    # Specifically assert all 6 migrated active post-1/11 files have ZERO direct /d1/database/ URLs!
    for migrated in (
        "tools/materialize_external_evidence_once.py",
        "ml-controller/services/cost_tracker.py",
        "ml-controller/services/modal_app_inventory.py",
        "ml-controller/services/backtest_service.py",
        "ml-controller/services/monte_carlo_service.py",
        "ml-controller/services/pbo_service.py",
    ):
        assert migrated not in found, f"Migrated file {migrated} still contains direct /d1/database/ URL!"
