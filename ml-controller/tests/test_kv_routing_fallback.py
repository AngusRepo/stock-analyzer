"""Card #1030 tests: Controller, Jobs, Node proxy, Status endpoints, Pre-deploy & Live PG16 KV routing fallback."""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import subprocess
import sys
import urllib.request
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

from services import pg_d1_adapter as adapter  # noqa: E402
from services.node_pg_proxy import (  # noqa: E402
    LocalPgD1ProxyServer,
    build_frozen_node_routing_json,
    has_any_pg_domain,
)
from services.pg_d1_adapter import (  # noqa: E402
    DB_ROUTING_KV_FALLBACK_ALERT_INTERVAL_SECONDS,
    DB_ROUTING_KV_FALLBACK_ENV,
    DB_ROUTING_STRICT_KV_KEY,
    DbRoutingMiddleware,
    HTTP_ROUTING_CACHE_SECONDS,
    PgConnectionPool,
    PgSqlRegistry,
    PgSqlRegistryEntry,
    assert_kv_fallback_removed_for_rollback,
    build_pg_routing_status,
    controller_db_routing_scope,
    freeze_controller_db_routing,
    parse_db_routing_kv_fallback,
    register_pg_sql_registry,
    reset_db_routing_scope_missing_counts,
    set_db_routing_clock_for_testing,
    set_process_pg_pool,
)
from services.pg_native_routing import (  # noqa: E402
    DomainRoutingConfigError,
    VALID_DOMAINS,
    current_flow_routing,
    freeze_flow_routing,
)

LIVE_PG_DSN = os.environ.get("PG988_TEST_DSN") or os.environ.get("CLOUDSQL_TEST_PG_DSN") or ""

VALID_FALLBACK_DICT = {
    "core": "pg_only",
    "market": "pg_only",
    "learning": "d1_only",
    "ops": "pg_only",
    "execution": "pg_only",
    "paper": "pg_only",
    "research": "pg_only",
}
VALID_FALLBACK_JSON = json.dumps(VALID_FALLBACK_DICT, separators=(",", ":"))


def _kv_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("CF_API_TOKEN", "CF_ACCOUNT_ID", "CF_KV_NAMESPACE_ID"):
        monkeypatch.setenv(key, "test-kv")
    monkeypatch.delenv("DB_ROUTING_STRICT", raising=False)
    monkeypatch.delenv(DB_ROUTING_KV_FALLBACK_ENV, raising=False)
    monkeypatch.delenv("DISCORD_WEBHOOK_URL", raising=False)


def _kv_down(_key: str) -> str | None:
    raise RuntimeError("kv_503_outage")


def test_parse_and_runtime_reject_malformed_incomplete_unknown_or_bad_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    reset_db_routing_scope_missing_counts()
    _kv_env(monkeypatch)

    assert parse_db_routing_kv_fallback(None) is None
    assert parse_db_routing_kv_fallback("") is None

    parsed = parse_db_routing_kv_fallback(VALID_FALLBACK_JSON)
    assert parsed is not None
    assert parsed["paper"].engine == "pg"
    assert parsed["learning"].engine == "d1"

    bad_cases = [
        ("whitespace", "   ", "routing_kv_fallback_invalid_json"),
        ("malformed", "{bad", "routing_kv_fallback_invalid_json"),
        ("array", '["pg_only"]', "routing_kv_fallback_invalid_shape"),
        ("primitive", '"pg_only"', "routing_kv_fallback_invalid_shape"),
        (
            "missing_domain",
            json.dumps({k: v for k, v in VALID_FALLBACK_DICT.items() if k != "paper"}),
            "routing_kv_fallback_missing_domain",
        ),
        (
            "unknown_domain",
            json.dumps({**VALID_FALLBACK_DICT, "billing": "pg_only"}),
            "routing_kv_fallback_unknown_domain",
        ),
        (
            "invalid_mode",
            json.dumps({**VALID_FALLBACK_DICT, "paper": "dual_write_read_pg"}),
            "routing_kv_fallback_invalid_mode",
        ),
        (
            "non_string_mode",
            json.dumps({**VALID_FALLBACK_DICT, "ops": 42}),
            "routing_kv_fallback_invalid_mode",
        ),
    ]

    healthy_kv = {
        DB_ROUTING_STRICT_KV_KEY: "true",
        **{f"db:routing:v1:{d}": '{"mode":"d1_only"}' for d in VALID_DOMAINS},
    }

    for name, raw, code in bad_cases:
        with pytest.raises(DomainRoutingConfigError, match=code):
            parse_db_routing_kv_fallback(raw)
        monkeypatch.setenv("DB_ROUTING_STRICT", "true")
        monkeypatch.setenv(DB_ROUTING_KV_FALLBACK_ENV, raw)
        with pytest.raises(DomainRoutingConfigError, match=code):
            freeze_controller_db_routing(kv_reader=healthy_kv.get)
    reset_db_routing_scope_missing_counts()


def test_kv_readable_always_wins_and_missing_or_corrupt_kv_still_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    reset_db_routing_scope_missing_counts()
    _kv_env(monkeypatch)
    monkeypatch.setenv("DB_ROUTING_STRICT", "true")
    monkeypatch.setenv(DB_ROUTING_KV_FALLBACK_ENV, VALID_FALLBACK_JSON)
    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://discord.invalid/controller-kv-fallback")

    alerts: list[str] = []
    monkeypatch.setattr(adapter, "_post_kv_fallback_discord_alert", lambda _url, msg: alerts.append(msg) or True)

    # 1. Readable KV has different mode (all d1_only) -> KV wins, 0 alerts
    kv_all_d1 = {
        DB_ROUTING_STRICT_KV_KEY: "true",
        **{f"db:routing:v1:{d}": '{"mode":"d1_only"}' for d in VALID_DOMAINS},
    }
    ctx = freeze_controller_db_routing(kv_reader=kv_all_d1.get)
    assert {d: ctx.get_engine(d) for d in VALID_DOMAINS} == {d: "d1" for d in VALID_DOMAINS}
    assert alerts == []

    # 2. Readable KV missing a domain (strict ON) -> MUST error, NEVER override with fallback
    kv_missing_paper = {k: v for k, v in kv_all_d1.items() if k != "db:routing:v1:paper"}
    with pytest.raises(DomainRoutingConfigError, match="routing_config_missing:paper"):
        freeze_controller_db_routing(kv_reader=kv_missing_paper.get)
    assert alerts == []

    # 3. Readable KV malformed JSON -> MUST error, NEVER override with fallback
    kv_corrupt = {**kv_all_d1, "db:routing:v1:execution": "{corrupt"}
    with pytest.raises(DomainRoutingConfigError, match="routing_config_invalid_json:execution"):
        freeze_controller_db_routing(kv_reader=kv_corrupt.get)
    assert alerts == []
    reset_db_routing_scope_missing_counts()


def test_kv_down_after_30s_cache_expiry_uses_fallback_for_middleware_and_jobs_with_30m_discord_dedupe(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from services import kv_client

    reset_db_routing_scope_missing_counts()
    _kv_env(monkeypatch)
    monkeypatch.setenv("DB_ROUTING_STRICT", "true")
    monkeypatch.setenv(DB_ROUTING_KV_FALLBACK_ENV, VALID_FALLBACK_JSON)
    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://discord.invalid/controller-kv-fallback")

    now = [1000.0]
    set_db_routing_clock_for_testing(lambda: now[0])

    alerts: list[str] = []
    monkeypatch.setattr(adapter, "_post_kv_fallback_discord_alert", lambda _url, msg: alerts.append(msg) or True)

    outage = {"on": False}
    kv_values = {
        DB_ROUTING_STRICT_KV_KEY: "true",
        **{f"db:routing:v1:{d}": json.dumps({"mode": VALID_FALLBACK_DICT[d]}) for d in VALID_DOMAINS},
    }

    def fake_kv_get(key: str, timeout: float = 5.0, *, strict: bool = False) -> str | None:
        if outage["on"]:
            raise RuntimeError("kv_503")
        return kv_values.get(key)

    monkeypatch.setattr(kv_client, "get", fake_kv_get)

    observed_engines: list[dict[str, str]] = []

    async def inner_app(scope: Any, receive: Any, send: Any) -> None:
        ctx = current_flow_routing()
        assert ctx is not None
        observed_engines.append({d: ctx.get_engine(d) for d in VALID_DOMAINS})

    mw = DbRoutingMiddleware(inner_app)

    # 1. Warm cache while KV is healthy
    asyncio.run(mw({"type": "http", "path": "/recommend"}, None, None))
    assert observed_engines[-1]["paper"] == "pg"
    assert observed_engines[-1]["learning"] == "d1"
    assert len(alerts) == 0

    # 2. KV goes down AND 30s HTTP cache expires -> middleware falls back + emits structured log + 1 Discord alert
    outage["on"] = True
    now[0] += HTTP_ROUTING_CACHE_SECONDS + 1.0
    caplog.set_level("WARNING")
    asyncio.run(mw({"type": "http", "path": "/recommend"}, None, None))
    assert observed_engines[-1]["paper"] == "pg"
    assert observed_engines[-1]["execution"] == "pg"
    assert observed_engines[-1]["learning"] == "d1"
    assert len(alerts) == 1
    assert "DB Routing KV Fallback" in alerts[0]
    assert any("db_routing_kv_fallback_active" in rec.message for rec in caplog.records)

    # 3. 10 minutes later -> Cloud Run job with require=("research",) works via fallback; Discord alert deduped!
    now[0] += 600.0
    with controller_db_routing_scope("job:optuna-research-sweep", kv_reader=_kv_down, require=("research",)) as job_ctx:
        assert job_ctx.get_engine("research") == "pg"
        assert job_ctx.get_engine("learning") == "d1"
        # Nested freeze_flow_routing reuses the fallback decision cleanly
        nested = freeze_flow_routing(["research", "execution"])
        assert nested.get_engine("research") == "pg"
        assert nested.get_engine("execution") == "pg"
    assert len(alerts) == 1, "Discord alert must be deduped within 30 minutes"

    # 4. After 30 minutes -> Discord alert fires again
    now[0] += DB_ROUTING_KV_FALLBACK_ALERT_INTERVAL_SECONDS
    with controller_db_routing_scope("job:pipeline-v2", kv_reader=_kv_down) as job_ctx2:
        assert job_ctx2.get_engine("paper") == "pg"
    assert len(alerts) == 2

    # 5. Unset DB_ROUTING_KV_FALLBACK -> identical to existing fail-closed behavior
    monkeypatch.delenv(DB_ROUTING_KV_FALLBACK_ENV, raising=False)
    reset_db_routing_scope_missing_counts()
    monkeypatch.setenv("DB_ROUTING_STRICT", "true")
    with pytest.raises(DomainRoutingConfigError, match="routing_config_unreadable"):
        freeze_controller_db_routing(kv_reader=_kv_down)
    reset_db_routing_scope_missing_counts()


def test_controller_status_endpoints_report_kv_fallback_boolean_only_and_rollback_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DB_ROUTING_STRICT", raising=False)
    monkeypatch.delenv(DB_ROUTING_KV_FALLBACK_ENV, raising=False)
    assert build_pg_routing_status() == {"strict": False, "kv_fallback": False}

    monkeypatch.setenv("DB_ROUTING_STRICT", "true")
    monkeypatch.setenv(DB_ROUTING_KV_FALLBACK_ENV, VALID_FALLBACK_JSON)
    status_true = build_pg_routing_status()
    assert status_true == {"strict": True, "kv_fallback": True}
    assert isinstance(status_true["kv_fallback"], bool)
    assert "pg_only" not in json.dumps(status_true)

    # Static wiring contract on Controller status endpoints
    main_src = (ML_CONTROLLER_DIR / "main.py").read_text(encoding="utf-8")
    status_src = (ML_CONTROLLER_DIR / "routers" / "status.py").read_text(encoding="utf-8")
    assert '"pg_routing": build_pg_routing_status()' in main_src
    assert '"pg_routing": build_pg_routing_status()' in status_src

    # Full FastAPI TestClient verification when fastapi is available (e.g. Controller venv / CI)
    if importlib.util.find_spec("fastapi") is not None:
        from fastapi.testclient import TestClient
        import routers.status as status_router

        spec = importlib.util.spec_from_file_location("controller_main_1030_status", ML_CONTROLLER_DIR / "main.py")
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        monkeypatch.setenv("ENVIRONMENT", "development")
        monkeypatch.setenv("ML_CONTROLLER_SECRET", "unit-token-1030")
        spec.loader.exec_module(mod)
        client = TestClient(mod.app)

        health_resp = client.get("/health")
        assert health_resp.status_code == 200
        health_body = health_resp.json()
        assert health_body["pg_routing"] == {"strict": True, "kv_fallback": True}
        assert isinstance(health_body["pg_routing"]["kv_fallback"], bool)
        assert "pg_only" not in health_resp.text, "/health must never leak DB_ROUTING_KV_FALLBACK JSON contents"

        monkeypatch.setattr(status_router, "_ML_SERVICE_URL", "")
        model_status = asyncio.run(status_router.get_model_status())
        assert model_status["pg_routing"] == {"strict": True, "kv_fallback": True}
        assert "pg_only" not in json.dumps(model_status)

        monkeypatch.delenv(DB_ROUTING_KV_FALLBACK_ENV, raising=False)
        health_after = client.get("/health")
        assert health_after.status_code == 200
        assert health_after.json()["pg_routing"] == {"strict": True, "kv_fallback": False}

    # Rollback guard blocks while any service has kv_fallback=True
    with pytest.raises(DomainRoutingConfigError, match="routing_kv_fallback_still_active:controller"):
        assert_kv_fallback_removed_for_rollback({
            "worker": {"pg_routing": {"strict": True, "hyperdrive_bound": True, "kv_fallback": False}},
            "monitoring": {"pg_routing": {"strict": True, "hyperdrive_bound": True, "kv_fallback": False}},
            "controller": {"pg_routing": {"strict": True, "kv_fallback": True}},
        })
    assert_kv_fallback_removed_for_rollback({
        "worker": {"pg_routing": {"strict": True, "hyperdrive_bound": True, "kv_fallback": False}},
        "monitoring": {"pg_routing": {"strict": True, "hyperdrive_bound": True, "kv_fallback": False}},
        "controller": {"pg_routing": {"strict": True, "kv_fallback": False}},
    })


def test_deploy_ml_controller_preflight_validates_kv_fallback_and_preserves_json_commas() -> None:
    deploy_script = REPO_ROOT / "deploy_ml_controller.sh"
    src = deploy_script.read_text(encoding="utf-8")
    assert "DB_ROUTING_KV_FALLBACK" in src
    assert "parse_db_routing_kv_fallback" in src

    # Test gcloud_runtime_env_vars comma preservation in bash
    bash_snippet = f"""
set -euo pipefail
MULTI_D1_ACTIVE_DOMAINS="learning,ops,core,market,execution,paper,research"
DB_ROUTING_KV_FALLBACK='{VALID_FALLBACK_JSON}'
RUNTIME_ENV_VARS="A=1,MULTI_D1_ACTIVE_DOMAINS=${{MULTI_D1_ACTIVE_DOMAINS}},DB_ROUTING_KV_FALLBACK=${{DB_ROUTING_KV_FALLBACK}},B=2"
""" + src[src.index("gcloud_runtime_env_vars() {"):src.index("SCRIPT_DIR=")] + "\ngcloud_runtime_env_vars\n"

    res = subprocess.run(["bash", "-c", bash_snippet], capture_output=True, text=True, check=True)
    encoded = res.stdout.strip()
    assert encoded.startswith("^@^")
    pairs = encoded[3:].split("@")
    kv_map = dict(p.split("=", 1) for p in pairs)
    assert kv_map["MULTI_D1_ACTIVE_DOMAINS"] == "learning,ops,core,market,execution,paper,research"
    assert json.loads(kv_map["DB_ROUTING_KV_FALLBACK"]) == VALID_FALLBACK_DICT

    # Test invalid DB_ROUTING_KV_FALLBACK fails the exact preflight validation command
    bad_cmd = [
        sys.executable,
        "-c",
        'import os; from services.pg_d1_adapter import parse_db_routing_kv_fallback; parse_db_routing_kv_fallback(os.environ["DB_ROUTING_KV_FALLBACK"])',
    ]
    bad_res = subprocess.run(
        bad_cmd,
        env={**os.environ, "PYTHONPATH": str(ML_CONTROLLER_DIR), "DB_ROUTING_KV_FALLBACK": '{"core":"pg_only"}'},
        capture_output=True,
        text=True,
    )
    assert bad_res.returncode != 0
    assert "routing_kv_fallback_missing_domain" in bad_res.stderr


@pytest.mark.skipif(not LIVE_PG_DSN, reason="PG988_TEST_DSN / CLOUDSQL_TEST_PG_DSN not set")
def test_live_pg16_controller_and_node_proxy_fallback_on_kv_outage(monkeypatch: pytest.MonkeyPatch) -> None:
    import psycopg
    from services import d1_client

    reset_db_routing_scope_missing_counts()
    _kv_env(monkeypatch)
    monkeypatch.setenv("DB_ROUTING_STRICT", "true")
    monkeypatch.setenv(DB_ROUTING_KV_FALLBACK_ENV, VALID_FALLBACK_JSON)
    monkeypatch.setenv("CF_D1_PAPER_DB_ID", "test-paper-db-1030")
    monkeypatch.setenv("CF_D1_LEARNING_DB_ID", "test-learning-db-1030")

    d1_calls: list[str] = []
    monkeypatch.setattr(d1_client, "_post", lambda *a, **kw: d1_calls.append("d1") or {})

    with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
        admin.execute("DROP TABLE IF EXISTS ctl_kvfb_sells")
        admin.execute("CREATE TABLE ctl_kvfb_sells (id BIGSERIAL PRIMARY KEY, symbol TEXT NOT NULL, shares BIGINT NOT NULL)")

    D1_INS = "INSERT INTO ctl_kvfb_sells (symbol, shares) VALUES (?, ?)"
    D1_SEL = "SELECT symbol, shares FROM ctl_kvfb_sells ORDER BY id"
    registry = PgSqlRegistry([
        PgSqlRegistryEntry(d1_sql=D1_INS, pg_sql="INSERT INTO ctl_kvfb_sells (symbol, shares) VALUES ($1, $2) RETURNING id", domain="paper", direction="write"),
        PgSqlRegistryEntry(d1_sql=D1_SEL, pg_sql=D1_SEL, domain="paper", direction="read"),
    ])
    pool = PgConnectionPool(max_size=2, connect_fn=lambda: psycopg.connect(LIVE_PG_DSN))
    register_pg_sql_registry(registry)
    set_process_pg_pool(pool)
    proxy: LocalPgD1ProxyServer | None = None

    try:
        with controller_db_routing_scope("job:screener-v2", kv_reader=_kv_down) as ctx:
            assert has_any_pg_domain(ctx)
            # Direct Controller d1_client call routes to PG16 with 0 D1 calls
            res = d1_client.execute(D1_INS, ["2330", 1000], database_id="test-paper-db-1030")
            assert res["meta"]["changes"] == 1
            rows = d1_client.query(D1_SEL, database_id="test-paper-db-1030")
            assert rows == [{"symbol": "2330", "shares": 1000}]

            # Node loopback proxy also receives frozen fallback routing and executes on PG16
            frozen_json = json.loads(build_frozen_node_routing_json(ctx, strict=True))
            assert frozen_json["domains"]["paper"]["engine"] == "pg"
            assert frozen_json["domains"]["learning"]["engine"] == "d1"

            proxy = LocalPgD1ProxyServer(routing_ctx=ctx, pool=pool, registry=registry)
            proxy.start()
            req = urllib.request.Request(
                f"{proxy.url}/client/v4/accounts/acct/d1/database/test-paper-db-1030/query",
                data=json.dumps({"sql": D1_INS, "params": ["2317", 2000]}).encode("utf-8"),
                headers={"Authorization": f"Bearer {proxy.token}", "Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                body = json.loads(resp.read().decode("utf-8"))
                assert body["success"] is True
                assert body["result"][0]["meta"]["changes"] == 1

            assert d1_client.query(D1_SEL, database_id="test-paper-db-1030") == [
                {"symbol": "2330", "shares": 1000},
                {"symbol": "2317", "shares": 2000},
            ]
            assert d1_calls == [], "0 D1 calls allowed when PG domain executes via KV fallback"
    finally:
        if proxy is not None:
            proxy.shutdown_and_drain()
        register_pg_sql_registry(None)
        set_process_pg_pool(None)
        with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
            admin.execute("DROP TABLE IF EXISTS ctl_kvfb_sells")
        reset_db_routing_scope_missing_counts()
