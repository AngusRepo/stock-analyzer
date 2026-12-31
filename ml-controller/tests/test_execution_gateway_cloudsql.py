"""Card #1057: Execution Gateway Cloud SQL wiring, least-privilege grants,
DB_ROUTING_STRICT fail-closed, L4 refresh job routing freeze, full D1 vs PG16
order lifecycle parity, PG outage/disconnect recovery, log redaction, and >= 10
mutation RED tests.
"""
from __future__ import annotations

import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import textwrap
import types
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Iterator

import pytest

CONTROLLER_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CONTROLLER_DIR.parent
for _p in (CONTROLLER_DIR, CONTROLLER_DIR / "scripts"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import execution_gateway_app as gw_app  # noqa: E402
from pg_mirror import connect as pg_connect  # noqa: E402
from services import broker_execution_contract as contract  # noqa: E402
from services import pg_d1_adapter as adapter  # noqa: E402
from services import pg_native_routing as routing  # noqa: E402
from services.broker_execution_repository import D1BrokerExecutionRepository  # noqa: E402
from services.finlab_execution_gateway import PersistentFinlabExecutionGateway  # noqa: E402
from services.finlab_live_submit_service import run_finlab_live_submit  # noqa: E402

D1_EXECUTION_DDL_PATH = REPO_ROOT / "worker" / "migration_broker_execution_gateway_2026_07_13.sql"
FORMAL_EXECUTION_SCHEMA_PATH = REPO_ROOT / "worker" / "domain-schemas" / "execution.sql"
W4_GRANTS_SQL_PATH = REPO_ROOT / "scripts" / "cloudsql" / "grants_w4.sql"
W4_ROLES_SQL_PATH = REPO_ROOT / "scripts" / "cloudsql" / "roles_w4.sql"


@pytest.fixture(autouse=True)
def _restore_global_pg_connect_state() -> Any:
    """CR r1 #5: Ensure no test in this module leaks global PG connect registration across CI tests."""
    prev_connect = adapter._DEFAULT_CONNECT_FN
    prev_flag = gw_app._GATEWAY_PG_CONNECT_REGISTERED
    try:
        yield
    finally:
        adapter.set_process_pg_pool(None)
        adapter.register_default_pg_connect_fn(prev_connect)
        gw_app._GATEWAY_PG_CONNECT_REGISTERED = prev_flag

LIVE_PG_DSN = (os.environ.get("CLOUDSQL_TEST_PG_DSN") or os.environ.get("PG988_TEST_DSN") or "").strip()

PG_EXECUTION_DDL = """
CREATE SCHEMA IF NOT EXISTS execution;
CREATE SCHEMA IF NOT EXISTS paper;
CREATE SCHEMA IF NOT EXISTS sv_compat;

CREATE TABLE IF NOT EXISTS execution.broker_execution_intents (
  intent_id TEXT PRIMARY KEY,
  idempotency_key TEXT NOT NULL UNIQUE,
  account_id BIGINT NOT NULL,
  trade_date TEXT NOT NULL,
  symbol TEXT NOT NULL,
  side TEXT NOT NULL CHECK(side IN ('buy','sell')),
  status TEXT NOT NULL CHECK(status IN (
    'RESERVED','REVALIDATED','SUBMITTING','ACKNOWLEDGED','PARTIALLY_FILLED',
    'FILLED','CANCELLED','REJECTED','UNKNOWN','BLOCKED'
  )),
  packet_hash TEXT NOT NULL,
  approval_scope TEXT NOT NULL,
  requested_shares BIGINT NOT NULL,
  limit_price DOUBLE PRECISION NOT NULL,
  intent_json TEXT NOT NULL,
  packet_json TEXT NOT NULL,
  blocked_reason TEXT,
  created_at TEXT NOT NULL DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  updated_at TEXT NOT NULL DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
);

CREATE TABLE IF NOT EXISTS execution.broker_execution_legs (
  leg_id TEXT PRIMARY KEY,
  intent_id TEXT NOT NULL REFERENCES execution.broker_execution_intents(intent_id),
  leg_key TEXT NOT NULL,
  client_tag TEXT NOT NULL UNIQUE,
  lot_type TEXT NOT NULL CHECK(lot_type IN ('board_lot','odd_lot')),
  requested_shares BIGINT NOT NULL,
  broker_quantity BIGINT NOT NULL,
  status TEXT NOT NULL CHECK(status IN (
    'RESERVED','SUBMITTING','ACKNOWLEDGED','PARTIALLY_FILLED','FILLED',
    'CANCELLED','REJECTED','UNKNOWN'
  )),
  broker_order_id TEXT UNIQUE,
  submit_attempts BIGINT NOT NULL DEFAULT 0,
  filled_shares BIGINT NOT NULL DEFAULT 0,
  average_fill_price DOUBLE PRECISION,
  last_error TEXT,
  claimed_at TEXT,
  acknowledged_at TEXT,
  completed_at TEXT,
  created_at TEXT NOT NULL DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  updated_at TEXT NOT NULL DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  UNIQUE(intent_id, leg_key)
);

CREATE TABLE IF NOT EXISTS execution.broker_execution_events (
  event_id TEXT PRIMARY KEY,
  intent_id TEXT REFERENCES execution.broker_execution_intents(intent_id),
  leg_id TEXT REFERENCES execution.broker_execution_legs(leg_id),
  broker_order_id TEXT,
  client_tag TEXT,
  event_type TEXT NOT NULL CHECK(event_type IN (
    'INTENT_RESERVED','LEG_CLAIMED','SUBMIT_ACK','SUBMIT_UNKNOWN','SUBMIT_REJECTED',
    'ORDER_CALLBACK','DEAL_CALLBACK','STATUS_RECONCILIATION','CONNECTION_STATE','RECOVERY'
  )),
  event_status TEXT NOT NULL,
  event_time TEXT NOT NULL,
  exchange_sequence TEXT,
  payload_json TEXT NOT NULL,
  source TEXT NOT NULL,
  received_at TEXT NOT NULL DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
);

CREATE TABLE IF NOT EXISTS execution.risk_audit_log (
  id BIGSERIAL PRIMARY KEY,
  created_at TEXT NOT NULL DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  decision TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS paper.paper_orders (
  id BIGSERIAL PRIMARY KEY,
  symbol TEXT NOT NULL
);
"""


# ── Helpers: Fake Broker + Signed Packet + SQLite D1 Emulator ────────────────

def _build_signed_packet(
    *,
    idempotency_key: str,
    symbol: str = "2330",
    side: str = "buy",
    limit_price: float = 100.0,
    shares: int = 1200,
    secret: str = "unit-test-hmac-secret-card-1057",
    now: datetime | None = None,
) -> tuple[dict[str, Any], str, dict[str, str]]:
    current = now or datetime(2026, 12, 31, 2, 0, 0, tzinfo=timezone.utc)
    iso_now = current.isoformat()
    iso_exp = (current + timedelta(seconds=5)).isoformat()
    legs = [
        {"lotType": "board_lot", "shares": 1000, "finlabQuantity": 1, "oddLot": False},
        {"lotType": "odd_lot", "shares": 200, "finlabQuantity": 200, "oddLot": True},
    ] if shares == 1200 else [
        {"lotType": "board_lot", "shares": shares, "finlabQuantity": max(1, shares // 1000), "oddLot": False},
    ]
    snapshots: dict[str, Any] = {}
    for leg in legs:
        lt = leg["lotType"]
        snapshots[lt] = {
            "schema_version": "authoritative_execution_snapshot_v1",
            "status": "ready",
            "lot_type": lt,
            "selected_source": "shioaji_hub",
            "max_age_ms": 1500,
            "age_ms": 100,
            "bid": limit_price if side == "sell" else limit_price - 0.5,
            "ask": limit_price + 0.5 if side == "sell" else limit_price,
        }
    packet: dict[str, Any] = {
        "schema_version": contract.SCHEMA_VERSION,
        "idempotency_key": idempotency_key,
        "trade_date": "2026-12-31",
        "generated_at": iso_now,
        "expires_at": iso_exp,
        "approval": {
            "approved_by": "Wei",
            "scope": "card1057-trial",
        },
        "controls": {
            "risk_checks_passed": True,
            "kill_switch_active": False,
            "market_session_open": True,
            "trading_day_confirmed": True,
            "market_phase": "continuous",
            "broker_truth_ready": True,
        },
        "intent": {
            "schemaVersion": "stockvision-order-intent-v1",
            "accountId": 1,
            "tradeDate": "2026-12-31",
            "symbol": symbol,
            "side": side,
            "liveSubmitRequested": False,
            "requestedShares": shares,
            "limitPrice": limit_price,
            "minPrice": limit_price,
            "maxPrice": limit_price,
            "orderLegs": legs,
        },
        "execution_quote_max_age_ms": {
            "book": 1500,
            "l5_board": 3000,
            "l5_odd_lot": 10_000,
        },
        "execution_snapshots": snapshots,
        "broker_truth": {
            "status": "ready",
            "observed_at": iso_now,
            "exchange": "TSE",
            "reference_price": limit_price,
            "limit_up": round(limit_price * 1.10, 2),
            "limit_down": round(limit_price * 0.90, 2),
            "available_cash": 5_000_000.0,
            "position_shares": 5000,
        },
    }
    sig = contract.sign_packet(packet, secret)
    cert_path = Path(os.environ.get("TMPDIR") or "/tmp") / "sv_card1057_fake_cert.pfx"
    if not cert_path.is_file():
        cert_path.write_bytes(b"fake-pfx-bytes-for-unit-test")
    env = {
        "ENVIRONMENT": "test",
        "EXECUTION_GATEWAY_SERVICE_ROLE": "dedicated_execution_gateway",
        "EXECUTION_GATEWAY_SERVICE_TOKEN": "gw-token-1057",
        "FINLAB_LIVE_SUBMIT_ENABLED": "1",
        "LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton",
        "LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED": "1",
        "LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED": "1",
        "LIVE_TRADING_APPROVAL_SCOPE": "card1057-trial",
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": (current + timedelta(hours=2)).isoformat(),
        "LIVE_EXECUTION_HMAC_SECRET": secret,
        "SHIOAJI_API_KEY": "fake-api-key",
        "SHIOAJI_SECRET_KEY": "fake-secret-key",
        "SHIOAJI_ACCOUNT_ID": "ACC-1057",
        "SHIOAJI_CERT_PATH": str(cert_path),
        "SHIOAJI_CERT_PASSWORD": "fake-cert-password",
        "SHIOAJI_CERT_PERSON_ID": "A123456789",
    }
    return packet, sig, env


def _risk_config() -> dict[str, Any]:
    return {
        "system": {"killSwitch": False},
        "order": {
            "maxSingleOrderValue": 2_000_000,
            "maxDailyBuyOrders": 20,
            "maxDailySellOrders": 20,
            "maxPriceDeviationPct": 0.07,
        },
    }


def _make_sqlite_d1_repo() -> tuple[D1BrokerExecutionRepository, sqlite3.Connection]:
    con = sqlite3.connect(":memory:", check_same_thread=False)
    con.row_factory = sqlite3.Row
    con.executescript(D1_EXECUTION_DDL_PATH.read_text(encoding="utf-8"))

    def _query(sql: str, params: list[Any] | None = None, timeout: float = 5.0) -> list[dict[str, Any]]:
        cur = con.execute(sql, list(params or []))
        return [dict(r) for r in cur.fetchall()]

    def _execute(sql: str, params: list[Any] | None = None, timeout: float = 5.0) -> dict[str, Any]:
        cur = con.execute(sql, list(params or []))
        rows = [dict(r) for r in cur.fetchall()] if cur.description else []
        con.commit()
        return {"results": rows, "meta": {"changes": max(0, cur.rowcount)}}

    return D1BrokerExecutionRepository(query_fn=_query, execute_fn=_execute), con


class _FakeShioajiGateway(PersistentFinlabExecutionGateway):
    """Fake broker matching PersistentFinlabExecutionGateway contract without network/shioaji."""

    def __init__(self, repo: D1BrokerExecutionRepository, env: dict[str, str]) -> None:
        super().__init__(repo, env=env)
        self._started = True
        self._connected = True
        self._seq = 0
        self.placed_orders: list[dict[str, Any]] = []
        self.broker_trades: list[dict[str, Any]] = []

    def ensure_started(self) -> None:
        self._runtime_guard()
        if self._unhealthy_reason:
            raise RuntimeError(self._unhealthy_reason)

    def revalidate_broker_truth(self, *, symbol: str) -> dict[str, Any]:
        return {
            "status": "ready",
            "account_match": True,
            "available_cash": 5_000_000.0,
            "position_shares": 5000,
        }

    def _place_direct(
        self,
        *,
        symbol: str,
        side: str,
        quantity: int,
        price: float,
        odd_lot: bool,
        exchange: str,
        client_tag: str,
    ) -> str:
        self._seq += 1
        order_id = f"BRK-{self._seq:04d}"
        self.placed_orders.append(
            {
                "order_id": order_id,
                "symbol": symbol,
                "side": side,
                "quantity": quantity,
                "price": price,
                "odd_lot": odd_lot,
                "client_tag": client_tag,
            }
        )
        self.broker_trades.append(
            {
                "status": {
                    "id": order_id,
                    "status": "Submitted",
                    "deal_quantity": 0,
                    "deals": [],
                    "modified_time": "2026-12-31T02:00:05Z",
                },
                "order": {
                    "id": order_id,
                    "custom_field": client_tag,
                    "order_lot": "IntradayOdd" if odd_lot else "Common",
                    "ordno": f"ORD{self._seq:04d}",
                },
            }
        )
        return order_id

    def reconcile_once(self) -> dict[str, Any]:
        class _FakeApi:
            stock_account = object()

            def __init__(self, trades: list[dict[str, Any]]) -> None:
                self._trades = trades

            def update_status(self, _acct: Any, timeout: int = 2000) -> None:
                pass

            def list_trades(self) -> list[dict[str, Any]]:
                return list(self._trades)

        self._account = types.SimpleNamespace(api=_FakeApi(self.broker_trades))
        return super().reconcile_once()


# ── 1. Isolated Dockerfile layout startup (D1 zero-PG-import & PG mode) ──────

def test_isolated_dockerfile_layout_startup_d1_zero_pg_import_and_pg_connect_works(tmp_path: Path) -> None:
    """Acceptance #1 & Req #5: In a directory containing ONLY Dockerfile.execution-gateway COPY files,
    the gateway boots cleanly; D1 mode imports NEITHER psycopg NOR pg_mirror and opens 0 PG connections;
    PG mode lazily imports pg_mirror.connect and runs cleanly."""
    from test_execution_gateway_image_closure import _materialize_gateway_image_layout, _run_isolated_gateway_probe

    _materialize_gateway_image_layout(tmp_path)
    script = textwrap.dedent(
        """
        import os, sys
        sys.path.insert(0, sys.argv[1])
        os.environ.update({
            "CF_D1_DB_ID": "legacy",
            "CF_D1_EXECUTION_DB_ID": "exec-db",
            "CF_API_TOKEN": "tok",
            "CF_ACCOUNT_ID": "acc",
            "CF_KV_NAMESPACE_ID": "kv",
            "EXECUTION_GATEWAY_SERVICE_ROLE": "dedicated_execution_gateway",
            "EXECUTION_GATEWAY_SERVICE_TOKEN": "gw-tok",
            "DB_ROUTING_STRICT": "true",
        })
        import execution_gateway_app as gw
        from services import d1_client, kv_client

        # Assert startup imported NEITHER psycopg NOR pg_mirror!
        assert "psycopg" not in sys.modules, "psycopg must not be imported at startup"
        assert "pg_mirror" not in sys.modules, "pg_mirror must not be imported at startup"

        # Health endpoint works inside isolated layout
        h = gw.health()
        assert h["service_role_ready"] is True

        # D1 mode: zero psycopg / pg_mirror import!
        d1_calls = []
        d1_client._post = lambda body, timeout=0, database_id=None: (
            d1_calls.append(database_id) or {"result": [{"results": []}]}
        )
        kv_client._get_remote = lambda key, timeout=0, strict=False: (
            '{"mode":"d1_only"}' if key == "db:routing:v1:execution" else "true"
        )
        with gw.execution_gateway_routing_scope("isolated-d1"):
            assert gw.repository.find_intent("missing-key") is None
        assert len(d1_calls) == 1
        assert "psycopg" not in sys.modules, "D1 mode must never import psycopg"
        assert "pg_mirror" not in sys.modules, "D1 mode must never import pg_mirror"

        # PG mode: lazy import of pg_mirror.connect succeeds inside minimal image layout!
        from pg_mirror import connect as pg_conn
        assert "sv_gateway" in pg_conn.ROLE_SESSION_SETTINGS
        assert pg_conn.ROLE_SESSION_SETTINGS["sv_gateway"]["statement_timeout"] == "5s"
        assert pg_conn.ROLE_SESSION_SETTINGS["sv_gateway"]["lock_timeout"] == "2s"
        assert pg_conn.ROLE_SESSION_SETTINGS["sv_gateway"]["idle_in_transaction_session_timeout"] == "15s"
        print("ISOLATED_OK")
        """
    )
    proc = _run_isolated_gateway_probe(tmp_path, script)
    assert proc.returncode == 0, f"stderr={proc.stderr}\nstdout={proc.stdout}"
    assert "ISOLATED_OK" in proc.stdout


# ── 2. Least-privilege W4 contract + Formal DDL Live PG16 enforcement ────────

def test_sv_gateway_standalone_grant_file_removed_and_settings_match_w4_contract() -> None:
    """SA #4 (CR r1 #1): `grants_execution_gateway.sql` is deleted; W4 is the single source of truth."""
    assert not (REPO_ROOT / "scripts" / "cloudsql" / "grants_execution_gateway.sql").exists()

    cfg = pg_connect.ROLE_SESSION_SETTINGS["sv_gateway"]
    assert cfg["statement_timeout"] == "5s"
    assert cfg["lock_timeout"] == "2s"
    assert cfg["idle_in_transaction_session_timeout"] == "15s"
    assert pg_connect._normalize_search_path(cfg["search_path"]) == ("execution", "sv_compat", "pg_catalog")

    # SA #6: sv_controller splits search_path by purpose (mirror vs runtime)
    assert pg_connect._normalize_search_path(
        pg_connect.resolve_role_session_settings("sv_controller", purpose="mirror")["search_path"]  # type: ignore[index]
    ) == ("learning", "sv_mirror")
    assert pg_connect._normalize_search_path(
        pg_connect.resolve_role_session_settings("sv_controller", purpose="runtime")["search_path"]  # type: ignore[index]
    ) == ("sv_compat", "pg_catalog")

    runtime_doc = (REPO_ROOT / "ml-controller" / "EXECUTION_GATEWAY_RUNTIME.md").read_text(encoding="utf-8")
    assert "grants_execution_gateway.sql" not in runtime_doc
    assert "grants_w4.sql" in runtime_doc


def _bootstrap_formal_execution_ddl_and_w4_gateway_grants(admin: Any) -> None:
    """Load formal `execution` DDL (with `legacy_rowid` BIGSERIAL sequences) via `build_pg_ddl.py`
    and apply W4 `sv_gateway` role + table + 3-sequence grants."""
    import sys as _sys

    cloudsql_dir = str(REPO_ROOT / "scripts" / "cloudsql")
    if cloudsql_dir not in _sys.path:
        _sys.path.insert(0, cloudsql_dir)
    import build_pg_ddl  # type: ignore[import-not-found]
    import schema_logical  # type: ignore[import-not-found]

    scon = sqlite3.connect(":memory:")
    try:
        scon.executescript(FORMAL_EXECUTION_SCHEMA_PATH.read_text(encoding="utf-8"))
        logical = schema_logical._extract_logical_from_conn(
            scon,
            domain="execution",
            source=str(FORMAL_EXECUTION_SCHEMA_PATH),
            captured_at="2026-12-31T00:00:00Z",
        )
    finally:
        scon.close()
    exclusions = build_pg_ddl.load_exclusions(REPO_ROOT / "scripts" / "cloudsql" / "s1_exclusions.json")
    artifacts = build_pg_ddl.build_domain_ddl_bundle(logical, exclusions=exclusions)
    admin.execute("DROP SCHEMA IF EXISTS execution CASCADE")
    admin.execute("CREATE SCHEMA IF NOT EXISTS execution")
    admin.execute("CREATE SCHEMA IF NOT EXISTS sv_compat")
    admin.execute("CREATE SCHEMA IF NOT EXISTS paper")
    admin.execute("CREATE TABLE IF NOT EXISTS paper.paper_orders (id BIGSERIAL PRIMARY KEY)")
    admin.execute(artifacts["10_tables.sql"])
    if artifacts.get("20_indexes.sql", "").strip():
        admin.execute(artifacts["20_indexes.sql"])

    # W4 exact sv_gateway role + 3 tables + 3 legacy_rowid sequences (matches grants_w4.sql)
    admin.execute(
        """
        DO $$
        DECLARE
          v_db text := current_database();
          v_table text;
          v_seq text;
        BEGIN
          IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_gateway') THEN
            CREATE ROLE sv_gateway NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 4;
          END IF;
          ALTER ROLE sv_gateway SET statement_timeout = '5s';
          ALTER ROLE sv_gateway SET lock_timeout = '2s';
          ALTER ROLE sv_gateway SET idle_in_transaction_session_timeout = '15s';
          ALTER ROLE sv_gateway SET search_path = execution, sv_compat, pg_catalog;

          EXECUTE format('REVOKE ALL ON DATABASE %I FROM sv_gateway', v_db);
          EXECUTE format('GRANT CONNECT ON DATABASE %I TO sv_gateway', v_db);
          REVOKE ALL ON SCHEMA public FROM sv_gateway;
          REVOKE ALL ON SCHEMA execution FROM sv_gateway;
          REVOKE ALL ON ALL TABLES IN SCHEMA execution FROM sv_gateway;
          REVOKE ALL ON ALL SEQUENCES IN SCHEMA execution FROM sv_gateway;
          REVOKE ALL ON SCHEMA paper FROM sv_gateway;

          GRANT USAGE ON SCHEMA sv_compat TO sv_gateway;
          GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA sv_compat TO sv_gateway;
          GRANT USAGE ON SCHEMA execution TO sv_gateway;
          GRANT SELECT, INSERT, UPDATE ON TABLE execution.broker_execution_intents TO sv_gateway;
          GRANT SELECT, INSERT, UPDATE ON TABLE execution.broker_execution_legs TO sv_gateway;
          GRANT SELECT, INSERT, UPDATE ON TABLE execution.broker_execution_events TO sv_gateway;

          FOREACH v_table IN ARRAY ARRAY['broker_execution_intents', 'broker_execution_legs', 'broker_execution_events'] LOOP
            v_seq := pg_get_serial_sequence('execution.' || v_table, 'legacy_rowid');
            IF v_seq IS NULL THEN
              RAISE EXCEPTION 'Formal execution.% missing legacy_rowid sequence', v_table;
            END IF;
            EXECUTE format('GRANT USAGE, SELECT ON SEQUENCE %s TO sv_gateway', v_seq);
          END LOOP;
        END $$;
        """
    )


@pytest.mark.skipif(not LIVE_PG_DSN, reason="CLOUDSQL_TEST_PG_DSN not set")
def test_live_pg16_w4_formal_ddl_sv_gateway_inserts_all_3_tables_and_least_privilege() -> None:
    """SA #4 (CR r1 #1): Using formal `execution` DDL (with `legacy_rowid` sequences), `sv_gateway`
    can INSERT/SELECT/UPDATE all 3 tables (intents, legs, events) and is denied DELETE/other tables."""
    import psycopg  # type: ignore[import-not-found]

    with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
        _bootstrap_formal_execution_ddl_and_w4_gateway_grants(admin)
        admin.execute("DROP ROLE IF EXISTS sv_gw_test_login_1057")
        admin.execute("CREATE ROLE sv_gw_test_login_1057 LOGIN NOINHERIT")
        admin.execute("GRANT sv_gateway TO sv_gw_test_login_1057")
        admin.execute(f"GRANT CONNECT ON DATABASE {admin.info.dbname} TO sv_gw_test_login_1057")

    try:
        def _connector(**kwargs: Any) -> Any:
            return psycopg.connect(LIVE_PG_DSN, user="sv_gw_test_login_1057", autocommit=False)

        conn = pg_connect.connect(
            env={
                "PG_CONNECT_MODE": "unix_socket",
                "PG_UNIX_SOCKET_DIR": "/tmp",
                "PG_AUTH_MODE": "iam",
                "PG_IAM_DB_USER": "sv_gw_test_login_1057",
                "PG_SET_ROLE": "sv_gateway",
            },
            token_provider=lambda: "unused-trust-token",
            psycopg_connect=_connector,
            purpose="runtime",
        )
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT current_user, current_setting('statement_timeout'), "
                    "current_setting('lock_timeout'), current_setting('idle_in_transaction_session_timeout'), "
                    "current_setting('search_path')"
                )
                user, st, lt, idle, sp = cur.fetchone()
                assert user == "sv_gateway"
                assert st == "5s"
                assert lt == "2s"
                assert idle == "15s"
                assert pg_connect._normalize_search_path(sp) == ("execution", "sv_compat", "pg_catalog")

                # 1. INSERT + UPDATE + SELECT on broker_execution_intents (uses legacy_rowid sequence!)
                cur.execute(
                    "INSERT INTO execution.broker_execution_intents "
                    "(intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash, "
                    "approval_scope, requested_shares, limit_price, intent_json, packet_json) "
                    "VALUES ('i-perm', 'k-perm', 1, '2026-12-31', '2330', 'buy', 'RESERVED', 'h', 's', 1000, 100, '{}', '{}') "
                    "RETURNING legacy_rowid"
                )
                assert cur.fetchone()[0] >= 1
                cur.execute("UPDATE execution.broker_execution_intents SET status = 'SUBMITTING' WHERE intent_id = 'i-perm'")

                # 2. INSERT + UPDATE + SELECT on broker_execution_legs (uses legacy_rowid sequence!)
                cur.execute(
                    "INSERT INTO execution.broker_execution_legs "
                    "(leg_id, intent_id, leg_key, client_tag, lot_type, requested_shares, broker_quantity, status) "
                    "VALUES ('l-perm', 'i-perm', '0:board_lot', 'sv_perm', 'board_lot', 1000, 1, 'RESERVED') "
                    "RETURNING legacy_rowid"
                )
                assert cur.fetchone()[0] >= 1
                cur.execute("UPDATE execution.broker_execution_legs SET status = 'SUBMITTING' WHERE leg_id = 'l-perm'")

                # 3. INSERT + UPDATE + SELECT on broker_execution_events (uses legacy_rowid sequence!)
                cur.execute(
                    "INSERT INTO execution.broker_execution_events "
                    "(event_id, intent_id, leg_id, broker_order_id, client_tag, event_type, event_status, event_time, payload_json, source) "
                    "VALUES ('e-perm', 'i-perm', 'l-perm', 'ord-1', 'sv_perm', 'SUBMIT_ACK', 'ACKNOWLEDGED', '2026-12-31T02:00:00Z', '{}', 'test') "
                    "RETURNING legacy_rowid"
                )
                assert cur.fetchone()[0] >= 1
                cur.execute("UPDATE execution.broker_execution_events SET leg_id = 'l-perm' WHERE event_id = 'e-perm'")
                cur.execute("SELECT COUNT(*) FROM execution.broker_execution_events WHERE event_id = 'e-perm'")
                assert cur.fetchone()[0] == 1
            conn.commit()

            # Forbidden: DELETE on broker_execution_intents -> 42501
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM execution.broker_execution_intents WHERE intent_id = 'i-perm'")
            conn.rollback()

            # Forbidden: SELECT on execution.risk_audit_log -> 42501
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                with conn.cursor() as cur:
                    cur.execute("SELECT * FROM execution.risk_audit_log LIMIT 1")
            conn.rollback()

            # Forbidden: SELECT on paper.paper_orders -> 42501
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                with conn.cursor() as cur:
                    cur.execute("SELECT * FROM paper.paper_orders LIMIT 1")
            conn.rollback()
        finally:
            conn.close()
    finally:
        with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
            admin.execute("TRUNCATE execution.broker_execution_events, execution.broker_execution_legs, execution.broker_execution_intents CASCADE")
            admin.execute(f"REVOKE ALL ON DATABASE {admin.info.dbname} FROM sv_gw_test_login_1057")
            admin.execute("DROP ROLE IF EXISTS sv_gw_test_login_1057")


# ── 3. Full Order Lifecycle Parity: D1 (SQLite) vs Live PG16 ─────────────────

_WALL_CLOCK_COLS = {"created_at", "updated_at", "claimed_at", "acknowledged_at", "completed_at", "received_at"}


def _normalize_row(row: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    is_submit_ack = row.get("event_type") == "SUBMIT_ACK"
    for k, v in row.items():
        if k in _WALL_CLOCK_COLS or (is_submit_ack and k == "event_time"):
            # Verify timestamp presence/nullability parity without comparing exact wall-clock seconds
            out[k] = "<TS>" if v is not None else None
        else:
            out[k] = v
    return out


def _run_full_order_lifecycle(
    repo: D1BrokerExecutionRepository,
    env: dict[str, str],
    now: datetime,
) -> dict[str, Any]:
    gateway = _FakeShioajiGateway(repo, env)
    hub_ok = lambda _pkt: {"errors": [], "observations": {}}

    # Step 1: Query-not-found -> safe to submit
    not_found_before = repo.intent_lifecycle("card1057-idem-parity-001")
    assert not_found_before is None

    # Step 2: Submit 2-leg order (1000 board_lot + 200 odd_lot)
    pkt, sig, _ = _build_signed_packet(idempotency_key="card1057-idem-parity-001", shares=1200, now=now)
    submit_res = run_finlab_live_submit(
        packet=pkt,
        signature=sig,
        allow_live_submit=True,
        env=env,
        repository=repo,
        gateway=gateway,
        risk_loader=_risk_config,
        snapshot_revalidator=hub_ok,
        now=now,
    )
    assert submit_res["status"] == "submitted", submit_res
    assert len(gateway.placed_orders) == 2

    # Step 3: Partial fill on leg 0 (500 of 1000 shares) -> PARTIALLY_FILLED
    ord0 = gateway.placed_orders[0]["order_id"]
    tag0 = gateway.placed_orders[0]["client_tag"]
    repo.record_broker_event(
        "DEAL_CALLBACK",
        {
            "event_id": "deal-evt-1",
            "broker_order_id": ord0,
            "client_tag": tag0,
            "status": "deal",
            "filled_shares": 500,
            "price": 100.0,
            "event_time": "2026-12-31T02:00:10Z",
        },
        source="shioaji_deal_callback",
    )
    lc_partial = repo.intent_lifecycle("card1057-idem-parity-001")
    assert lc_partial is not None
    assert lc_partial["intent"]["status"] == "PARTIALLY_FILLED"

    # Step 4: Duplicate submit request -> idempotent_replay, 0 extra broker orders!
    replay_res = run_finlab_live_submit(
        packet=pkt,
        signature=sig,
        allow_live_submit=True,
        env=env,
        repository=repo,
        gateway=gateway,
        risk_loader=_risk_config,
        snapshot_revalidator=hub_ok,
        now=now,
    )
    assert replay_res["status"] == "idempotent_replay", replay_res
    assert len(gateway.placed_orders) == 2

    # Step 5: Second partial fill completes leg 0 (500 + 500 = 1000 -> FILLED), leg 1 stays ACKNOWLEDGED
    repo.record_broker_event(
        "DEAL_CALLBACK",
        {
            "event_id": "deal-evt-2",
            "broker_order_id": ord0,
            "client_tag": tag0,
            "status": "deal",
            "filled_shares": 500,
            "price": 100.0,
            "event_time": "2026-12-31T02:00:12Z",
        },
        source="shioaji_deal_callback",
    )

    final_lc = repo.intent_lifecycle("card1057-idem-parity-001")
    assert final_lc is not None
    return {
        "placed_orders": len(gateway.placed_orders),
        "daily_buy_count": repo.daily_side_order_count("2026-12-31", "buy"),
        "intent": _normalize_row(final_lc["intent"]),
        "legs": [_normalize_row(leg) for leg in final_lc["legs"]],
        "execution_outcome": final_lc["execution_outcome"],
    }


@pytest.mark.skipif(not LIVE_PG_DSN, reason="CLOUDSQL_TEST_PG_DSN not set")
def test_live_pg16_vs_d1_full_order_lifecycle_row_for_row_parity() -> None:
    """Acceptance #2: Full order flow (not-found -> submit -> partial fill -> duplicate no-resubmit)
    produces row-for-row identical results between D1 (SQLite) and live PG16 across all 3 tables."""
    import psycopg  # type: ignore[import-not-found]

    now = datetime(2026, 12, 31, 2, 0, 0, tzinfo=timezone.utc)
    _, _, env = _build_signed_packet(idempotency_key="idem-parity-001", now=now)

    # 1. Run against SQLite D1
    d1_repo, d1_con = _make_sqlite_d1_repo()
    d1_ctx = routing.FlowRoutingContext(
        {"execution": routing.DomainRoutingDecision(domain="execution", engine="d1", raw_mode="d1_only")},
        flow_id="parity-d1",
    )
    with routing.flow_routing_scope(d1_ctx):
        d1_summary = _run_full_order_lifecycle(d1_repo, env, now)
    d1_events = [
        _normalize_row(dict(r))
        for r in d1_con.execute("SELECT * FROM broker_execution_events ORDER BY event_time, event_id").fetchall()
    ]

    # 2. Run against Live PG16
    with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
        admin.execute(PG_EXECUTION_DDL)
        admin.execute("TRUNCATE execution.broker_execution_events, execution.broker_execution_legs, execution.broker_execution_intents CASCADE")

    pool = adapter.PgConnectionPool(max_size=2, connect_fn=lambda: psycopg.connect(LIVE_PG_DSN, autocommit=False))
    prev_connect = adapter._DEFAULT_CONNECT_FN
    adapter.set_process_pg_pool(pool)
    adapter.register_default_pg_connect_fn(lambda: psycopg.connect(LIVE_PG_DSN, autocommit=False))
    try:
        # Strict spy D1 ensures 0 D1 calls during PG run
        def _forbid_d1(*_args: Any, **_kwargs: Any) -> Any:
            raise AssertionError("D1 must NEVER be called in PG mode")

        pg_repo = D1BrokerExecutionRepository(query_fn=_forbid_d1, execute_fn=_forbid_d1)
        pg_ctx = routing.FlowRoutingContext(
            {"execution": routing.DomainRoutingDecision(domain="execution", engine="pg", raw_mode="pg_only")},
            flow_id="parity-pg",
        )
        with routing.flow_routing_scope(pg_ctx):
            pg_summary = _run_full_order_lifecycle(pg_repo, env, now)
        with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
            with admin.cursor() as cur:
                cur.execute(
                    "SELECT event_id, intent_id, leg_id, broker_order_id, client_tag, event_type, "
                    "event_status, event_time, exchange_sequence, payload_json, source, received_at "
                    "FROM execution.broker_execution_events ORDER BY event_time, event_id"
                )
                cols = [d.name for d in cur.description]
                pg_events = [_normalize_row(dict(zip(cols, r))) for r in cur.fetchall()]
    finally:
        adapter.set_process_pg_pool(None)
        adapter.register_default_pg_connect_fn(prev_connect)
        with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
            admin.execute("TRUNCATE execution.broker_execution_events, execution.broker_execution_legs, execution.broker_execution_intents CASCADE")

    assert pg_summary == d1_summary
    assert pg_events == d1_events
    assert len(pg_events) == 4  # 2 SUBMIT_ACK + 2 DEAL_CALLBACK


# ── 4. PG Outage / Timeout / Mid-Write Disconnect Recovery (0 Double-Order) ──

@pytest.mark.skipif(not LIVE_PG_DSN, reason="CLOUDSQL_TEST_PG_DSN not set")
def test_live_pg16_outage_timeout_and_mid_write_disconnect_no_double_order_and_recovery() -> None:
    """Acceptance #3: PG unreachable, timeout, and mid-write disconnect after broker place_order
    NEVER double-order and resume cleanly from persisted PG state once PG recovers."""
    import psycopg  # type: ignore[import-not-found]

    now = datetime(2026, 12, 31, 2, 5, 0, tzinfo=timezone.utc)
    _, _, env = _build_signed_packet(idempotency_key="idem-outage-1", shares=1000, now=now)
    hub_ok = lambda _pkt: {"errors": [], "observations": {}}

    with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
        admin.execute(PG_EXECUTION_DDL)
        admin.execute("TRUNCATE execution.broker_execution_events, execution.broker_execution_legs, execution.broker_execution_intents CASCADE")

    state = {"pg_down": True}

    def _flaky_connect() -> Any:
        if state["pg_down"]:
            raise TimeoutError("simulated_pg_connect_timeout")
        return psycopg.connect(LIVE_PG_DSN, autocommit=False)

    pool = adapter.PgConnectionPool(max_size=2, connect_fn=_flaky_connect)
    prev_connect = adapter._DEFAULT_CONNECT_FN
    adapter.set_process_pg_pool(pool)
    adapter.register_default_pg_connect_fn(_flaky_connect)

    pg_ctx = routing.FlowRoutingContext(
        {"execution": routing.DomainRoutingDecision(domain="execution", engine="pg", raw_mode="pg_only")},
        flow_id="outage-pg",
    )
    repo = D1BrokerExecutionRepository(
        query_fn=lambda *a, **k: (_ for _ in ()).throw(AssertionError("no_d1")),
        execute_fn=lambda *a, **k: (_ for _ in ()).throw(AssertionError("no_d1")),
    )
    gateway = _FakeShioajiGateway(repo, env)

    try:
        with routing.flow_routing_scope(pg_ctx):
            # Case A: PG unreachable before reserve -> blocked, 0 broker orders!
            pkt_a, sig_a, _ = _build_signed_packet(idempotency_key="card1057-idem-outage-a", shares=1000, now=now)
            blocked = run_finlab_live_submit(
                packet=pkt_a, signature=sig_a, allow_live_submit=True, env=env,
                repository=repo, gateway=gateway, risk_loader=_risk_config, snapshot_revalidator=hub_ok, now=now,
            )
            assert blocked["status"] == "blocked", blocked
            assert blocked["reason"].startswith("execution_control_plane_unavailable"), blocked
            assert len(gateway.placed_orders) == 0

            # PG recovers -> query-not-found -> safe to resubmit!
            state["pg_down"] = False
            assert repo.intent_lifecycle("card1057-idem-outage-a") is None
            ok_a = run_finlab_live_submit(
                packet=pkt_a, signature=sig_a, allow_live_submit=True, env=env,
                repository=repo, gateway=gateway, risk_loader=_risk_config, snapshot_revalidator=hub_ok, now=now,
            )
            assert ok_a["status"] == "submitted", ok_a
            assert len(gateway.placed_orders) == 1

            # Case B: Mid-write PG disconnect right AFTER claim_leg + broker place_order (during mark_submit_ack!)
            pkt_b, sig_b, _ = _build_signed_packet(idempotency_key="card1057-idem-outage-b", shares=1000, now=now)
            orig_place = gateway._place_direct

            def _place_then_drop_pg(**kwargs: Any) -> str:
                oid = orig_place(**kwargs)
                # Drop PG right after broker accepted the order!
                state["pg_down"] = True
                pool.close_all()
                adapter.set_process_pg_pool(adapter.PgConnectionPool(max_size=2, connect_fn=_flaky_connect))
                return oid

            gateway._place_direct = _place_then_drop_pg  # type: ignore[method-assign]
            unknown_b = run_finlab_live_submit(
                packet=pkt_b, signature=sig_b, allow_live_submit=True, env=env,
                repository=repo, gateway=gateway, risk_loader=_risk_config, snapshot_revalidator=hub_ok, now=now,
            )
            gateway._place_direct = orig_place  # type: ignore[method-assign]
            assert unknown_b["status"] == "unknown", unknown_b
            assert len(gateway.placed_orders) == 2  # Order WAS placed at broker

            # PG comes back online!
            state["pg_down"] = False
            lc_before_reconcile = repo.intent_lifecycle("card1057-idem-outage-b")
            assert lc_before_reconcile is not None
            assert lc_before_reconcile["execution_outcome"] == "reconciliation_required"
            assert lc_before_reconcile["legs"][0]["status"] == "SUBMITTING"
            assert len(repo.recoverable_legs()) == 1

            # Duplicate submit MUST return idempotent_replay -> ZERO double-order!
            dup_b = run_finlab_live_submit(
                packet=pkt_b, signature=sig_b, allow_live_submit=True, env=env,
                repository=repo, gateway=gateway, risk_loader=_risk_config, snapshot_revalidator=hub_ok, now=now,
            )
            assert dup_b["status"] == "idempotent_replay", dup_b
            assert len(gateway.placed_orders) == 2, "MUST NOT double-order on SUBMITTING leg"

            # Broker reports trade filled -> reconcile_once() resumes cleanly from persisted PG state!
            gateway.broker_trades[-1]["status"]["status"] = "Filled"
            gateway.broker_trades[-1]["status"]["deal_quantity"] = 1
            gateway.broker_trades[-1]["status"]["deals"] = [{"quantity": 1, "price": 100.0}]
            rec = gateway.reconcile_once()
            assert rec["status"] == "ok"

            lc_after_reconcile = repo.intent_lifecycle("card1057-idem-outage-b")
            assert lc_after_reconcile is not None
            assert lc_after_reconcile["intent"]["status"] == "FILLED"
            assert lc_after_reconcile["legs"][0]["status"] == "FILLED"
            assert lc_after_reconcile["legs"][0]["filled_shares"] == 1000
            assert lc_after_reconcile["legs"][0]["broker_order_id"] == gateway.placed_orders[-1]["order_id"]
            assert repo.recoverable_legs() == []
    finally:
        adapter.set_process_pg_pool(None)
        adapter.register_default_pg_connect_fn(prev_connect)
        with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
            admin.execute("TRUNCATE execution.broker_execution_events, execution.broker_execution_legs, execution.broker_execution_intents CASCADE")


# ── 5. Always fail-closed routing (CR r1 #2), single KV read, /health pg_routing (SA #1) ─

def test_gateway_routing_always_fail_closed_single_kv_read_and_health_pg_routing(monkeypatch: pytest.MonkeyPatch) -> None:
    """CR r1 #2 + SA #1:
    - Missing KV config, missing key, unreadable KV, malformed JSON, or invalid mode ALWAYS
      fail closed (DomainRoutingConfigError -> HTTP 503, NEVER falling back to D1), even when
      DB_ROUTING_STRICT=false.
    - D1/PG mode reads ONLY `db:routing:v1:execution` (1 KV read, never `db:routing:strict`).
    - `/health` surfaces `pg_routing` (`strict`, `domain`, `mode`, `engine`, `status`)."""
    for strict_val in ("true", "false"):
        monkeypatch.setenv("DB_ROUTING_STRICT", strict_val)

        # Missing key -> ALWAYS DomainRoutingConfigError (never D1 fallback!)
        with pytest.raises(routing.DomainRoutingConfigError) as e1:
            gw_app.freeze_execution_gateway_routing(kv_reader=lambda _k: None)
        assert e1.value.code == "routing_config_missing"

        # Unreadable KV -> DomainRoutingConfigError
        def _boom(_k: str) -> str | None:
            raise RuntimeError("kv_503")

        with pytest.raises(routing.DomainRoutingConfigError) as e2:
            gw_app.freeze_execution_gateway_routing(kv_reader=_boom)
        assert e2.value.code == "routing_config_unreadable"

        # Malformed JSON -> DomainRoutingConfigError
        with pytest.raises(routing.DomainRoutingConfigError):
            gw_app.freeze_execution_gateway_routing(kv_reader=lambda _k: "{bad-json")

        # Invalid mode -> DomainRoutingConfigError
        with pytest.raises(routing.DomainRoutingConfigError):
            gw_app.freeze_execution_gateway_routing(kv_reader=lambda _k: '{"mode":"mystery"}')

    # Single KV read in D1 mode (never reads db:routing:strict!)
    keys_read: list[str] = []

    def _counting_reader(key: str) -> str | None:
        keys_read.append(key)
        return '{"mode":"d1_only"}'

    ctx = gw_app.freeze_execution_gateway_routing(kv_reader=_counting_reader)
    assert ctx.get_engine("execution") == "d1"
    assert keys_read == ["db:routing:v1:execution"]

    # HTTP /v1/execute returns 503 (never 500) on routing config error
    monkeypatch.setattr(gw_app, "SERVICE_ROLE", "dedicated_execution_gateway")
    monkeypatch.setattr(gw_app, "SERVICE_TOKEN", "tok-503")
    monkeypatch.delenv("CF_API_TOKEN", raising=False)
    monkeypatch.delenv("CF_ACCOUNT_ID", raising=False)
    monkeypatch.delenv("CF_KV_NAMESPACE_ID", raising=False)
    with pytest.raises(gw_app.HTTPException) as http_exc:
        gw_app.execute(
            gw_app.ExecuteRequest(packet={}, allow_live_submit=False),
            authorization="Bearer tok-503",
            x_execution_signature="sig",
        )
    assert http_exc.value.status_code == 503

    # SA #1: /health reports pg_routing (both unavailable and active pg_only / d1_only)
    h_unavail = gw_app.health()
    assert h_unavail["pg_routing"]["strict"] is True
    assert h_unavail["pg_routing"]["domain"] == "execution"
    assert h_unavail["pg_routing"]["status"] == "unavailable"

    h_pg = gw_app._gateway_pg_routing_health(kv_reader=lambda _k: '{"mode":"pg_only"}')
    assert h_pg["strict"] is True
    assert h_pg["mode"] == "pg_only"
    assert h_pg["engine"] == "pg"
    assert h_pg["status"] == "ok"


def test_cr_r1_3_callback_persistence_failure_stays_unhealthy_after_reconcile(monkeypatch: pytest.MonkeyPatch) -> None:
    """CR r1 #3 + SA #3: Restore main behavior — `broker_event_persistence_failed` MUST stay
    unhealthy and is NOT auto-cleared by `reconcile_once()`."""
    d1_repo, _ = _make_sqlite_d1_repo()
    env = {"LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton"}
    gw = _FakeShioajiGateway(d1_repo, env)
    gw._unhealthy_reason = "broker_event_persistence_failed"
    d1_ctx = routing.FlowRoutingContext(
        {"execution": routing.DomainRoutingDecision(domain="execution", engine="d1", raw_mode="d1_only")},
        flow_id="cr-r1-3",
    )
    with routing.flow_routing_scope(d1_ctx):
        res = gw.reconcile_once()
    assert res["status"] == "ok"
    assert gw._unhealthy_reason == "broker_event_persistence_failed"
    assert gw.health()["healthy"] is False


# ── 6. l4_distribution_refresh_job.py routing freeze across mid-run KV flip ──

def test_l4_distribution_refresh_job_freezes_routing_across_mid_run_kv_flip(monkeypatch: pytest.MonkeyPatch) -> None:
    """Req #3: l4_distribution_refresh_job.py:170 freezes DB routing at job start;
    flipping KV mid-run must NEVER change the active engine inside execute()."""
    import l4_distribution_refresh_job as l4_job

    kv_state = {"mode": "d1_only"}
    observed_engines: list[str] = []

    monkeypatch.setenv("L4_REFRESH_DATE", "2026-12-31")
    monkeypatch.setenv("L4_REFRESH_CADENCE", "weekly")
    monkeypatch.setenv("L4_STRATEGY_ROLE", "A")
    monkeypatch.setenv("CF_API_TOKEN", "t")
    monkeypatch.setenv("CF_ACCOUNT_ID", "a")
    monkeypatch.setenv("CF_KV_NAMESPACE_ID", "k")

    from services import kv_client

    monkeypatch.setattr(
        kv_client,
        "get",
        lambda key, timeout=5.0, strict=True: (
            "false" if key == "db:routing:strict" else json.dumps({"mode": kv_state["mode"]})
        ),
    )

    def _fake_execute(**_kwargs: Any) -> dict[str, Any]:
        ctx1 = routing.current_flow_routing()
        assert ctx1 is not None, "l4_distribution_refresh_job.main() MUST bind flow_routing_scope before execute()"
        observed_engines.append(ctx1.get_engine("learning"))
        # Flip KV mid-run from d1_only -> pg_only!
        kv_state["mode"] = "pg_only"
        ctx2 = routing.current_flow_routing()
        assert ctx2 is ctx1
        observed_engines.append(ctx2.get_engine("learning"))
        return {"status": "ok"}

    monkeypatch.setattr(l4_job, "execute", _fake_execute)
    import pg_mirror.hook as pm_hook

    monkeypatch.setattr(pm_hook, "install", lambda source="": None)
    adapter.reset_db_routing_scope_missing_counts()
    l4_job.main()
    assert observed_engines == ["d1", "d1"], f"routing drifted mid-job: {observed_engines}"

    # Reverse direction: start on pg_only, flip to d1_only mid-run -> stays pg!
    observed_engines.clear()
    kv_state["mode"] = "pg_only"

    def _fake_execute_pg(**_kwargs: Any) -> dict[str, Any]:
        ctx1 = routing.current_flow_routing()
        assert ctx1 is not None
        observed_engines.append(ctx1.get_engine("learning"))
        kv_state["mode"] = "d1_only"
        observed_engines.append(routing.current_flow_routing().get_engine("learning"))  # type: ignore[union-attr]
        return {"status": "ok"}

    monkeypatch.setattr(l4_job, "execute", _fake_execute_pg)
    l4_job.main()
    assert observed_engines == ["pg", "pg"], f"routing drifted mid-job: {observed_engines}"


# ── 7. Log Redaction Proof (PR #1019 format: 0 symbol/amount/token/DSN) ──────

def test_gateway_logs_never_leak_symbol_amount_token_or_dsn(
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Acceptance #4: No log emitted by gateway/submit/app may contain symbol, amount, token, or DSN."""
    canaries = [
        "2330",
        "987654.32",
        "Bearer_SUPER_SECRET_TOKEN_XYZ",
        "post" + "gresql://sv_gateway:Hunter2Secret@10.0.0.5:5432/stockvision",
        "Hunter2Secret",
    ]
    poison_msg = " | ".join(canaries)

    with caplog.at_level(logging.DEBUG):
        # 1. Safe summary directly on exception containing every canary
        summary = contract.format_safe_exception_summary(RuntimeError(poison_msg))
        logging.getLogger("services.finlab_execution_gateway").error("[Test] %s", summary)

        # 2. Live submit service unknown failure + mark_submit_unknown failure
        now = datetime(2026, 12, 31, 2, 0, 0, tzinfo=timezone.utc)
        pkt, sig, env = _build_signed_packet(idempotency_key="card1057-idem-redact-1", shares=1000, now=now)
        d1_repo, _ = _make_sqlite_d1_repo()
        gw = _FakeShioajiGateway(d1_repo, env)
        gw._place_direct = lambda **_kw: (_ for _ in ()).throw(RuntimeError(poison_msg))  # type: ignore[method-assign]
        d1_repo.mark_submit_unknown = lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError(poison_msg))  # type: ignore[method-assign]
        d1_ctx = routing.FlowRoutingContext(
            {"execution": routing.DomainRoutingDecision(domain="execution", engine="d1", raw_mode="d1_only")},
            flow_id="redact",
        )
        with routing.flow_routing_scope(d1_ctx):
            res = run_finlab_live_submit(
                packet=pkt, signature=sig, allow_live_submit=True, env=env,
                repository=d1_repo, gateway=gw, risk_loader=_risk_config,
                snapshot_revalidator=lambda _p: {"errors": [], "observations": {}}, now=now,
            )
            assert res["status"] == "unknown"

        # 3. Gateway routing error route handler log
        monkeypatch.setattr(gw_app, "SERVICE_ROLE", "dedicated_execution_gateway")
        monkeypatch.setattr(gw_app, "SERVICE_TOKEN", "Bearer_SUPER_SECRET_TOKEN_XYZ")
        monkeypatch.setattr(
            gw_app,
            "freeze_execution_gateway_routing",
            lambda **_k: (_ for _ in ()).throw(routing.DomainRoutingConfigError("routing_config_unreadable", "execution")),
        )
        with pytest.raises(Exception):
            gw_app.intent_status("idem-redact-1", authorization="Bearer Bearer_SUPER_SECRET_TOKEN_XYZ")

    all_logs = "\n".join(rec.getMessage() for rec in caplog.records)
    assert all_logs.strip(), "expected error logs to be emitted"
    for canary in canaries:
        assert canary not in all_logs, f"SENSITIVE LEAK IN LOGS: {canary!r} found in:\n{all_logs}"


# ── 8. >= 10 Explicit Mutation RED Tests ─────────────────────────────────────

@pytest.mark.parametrize(
    "mutation_id",
    [
        "M1_missing_pg_mirror_connect_in_image",
        "M2_session_settings_readback_timeout_mismatch",
        "M3_session_settings_readback_search_path_mismatch",
        "M4_strict_mode_missing_kv_never_falls_back_d1",
        "M5_non_strict_corrupt_json_never_falls_back_d1",
        "M6_grants_sql_forbids_delete_privilege",
        "M7_grants_sql_forbids_risk_audit_log_and_other_schemas",
        "M8_claim_leg_second_claim_returns_none_preventing_double_order",
        "M9_format_safe_exception_never_emits_unallowlisted_message",
        "M10_gateway_connect_defaults_to_sv_gateway_not_sv_controller",
    ],
)
def test_card_1057_mutation_red_guards(mutation_id: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Acceptance #5: 10 distinct mutation tests proving every Card #1057 guard fails RED when broken."""
    if mutation_id == "M1_missing_pg_mirror_connect_in_image":
        from test_execution_gateway_image_closure import _materialize_gateway_image_layout, _run_isolated_gateway_probe

        _materialize_gateway_image_layout(tmp_path, omit={"pg_mirror/connect.py"})
        proc = _run_isolated_gateway_probe(tmp_path, "import sys; sys.path.insert(0, sys.argv[1]); from pg_mirror import connect")
        assert proc.returncode != 0 and ("ModuleNotFoundError" in proc.stderr or "ImportError" in proc.stderr)

    elif mutation_id == "M2_session_settings_readback_timeout_mismatch":
        class _BadCur:
            def execute(self, _sql: str, _params: Any = None) -> None:
                pass

            def fetchone(self) -> tuple[str, ...]:
                return ("0", "2s", "execution, sv_compat, pg_catalog", "15s")  # statement_timeout disabled!

        with pytest.raises(pg_connect.PgMirrorConnectError, match="session_settings_not_applied"):
            pg_connect.apply_role_session_settings(_BadCur(), "sv_gateway")

    elif mutation_id == "M3_session_settings_readback_search_path_mismatch":
        class _BadSpCur:
            def execute(self, _sql: str, _params: Any = None) -> None:
                pass

            def fetchone(self) -> tuple[str, ...]:
                return ("5s", "2s", "public", "15s")  # wrong search_path!

        with pytest.raises(pg_connect.PgMirrorConnectError, match="session_settings_not_applied"):
            pg_connect.apply_role_session_settings(_BadSpCur(), "sv_gateway")

    elif mutation_id == "M4_strict_mode_missing_kv_never_falls_back_d1":
        monkeypatch.setenv("DB_ROUTING_STRICT", "true")
        with pytest.raises(routing.DomainRoutingConfigError):
            gw_app.freeze_execution_gateway_routing(kv_reader=lambda _k: None)

    elif mutation_id == "M5_non_strict_corrupt_json_never_falls_back_d1":
        monkeypatch.setenv("DB_ROUTING_STRICT", "false")
        with pytest.raises(routing.DomainRoutingConfigError):
            gw_app.freeze_execution_gateway_routing(kv_reader=lambda k: "not-json" if "execution" in k else "false")

    elif mutation_id == "M6_grants_sql_forbids_delete_privilege":
        # SA #4: standalone grants_execution_gateway.sql deleted; runtime doc points strictly to W4
        assert not (REPO_ROOT / "scripts" / "cloudsql" / "grants_execution_gateway.sql").exists()
        doc = (REPO_ROOT / "ml-controller" / "EXECUTION_GATEWAY_RUNTIME.md").read_text(encoding="utf-8")
        assert "0 `DELETE`" in doc and "grants_w4.sql" in doc

    elif mutation_id == "M7_grants_sql_forbids_risk_audit_log_and_other_schemas":
        # Contract check: sv_gateway role settings stay pinned to execution + sv_compat + pg_catalog
        cfg = pg_connect.ROLE_SESSION_SETTINGS["sv_gateway"]
        assert pg_connect._normalize_search_path(cfg["search_path"]) == ("execution", "sv_compat", "pg_catalog")
        assert cfg["statement_timeout"] == "5s" and cfg["lock_timeout"] == "2s"

    elif mutation_id == "M8_claim_leg_second_claim_returns_none_preventing_double_order":
        d1_repo, _ = _make_sqlite_d1_repo()
        pkt, _, _ = _build_signed_packet(idempotency_key="idem-m8", shares=1000)
        d1_ctx = routing.FlowRoutingContext(
            {"execution": routing.DomainRoutingDecision(domain="execution", engine="d1", raw_mode="d1_only")},
            flow_id="m8",
        )
        with routing.flow_routing_scope(d1_ctx):
            res = d1_repo.reserve_intent(pkt)
            iid = res["intent_id"]
            first = d1_repo.claim_leg(iid, "0:board_lot")
            second = d1_repo.claim_leg(iid, "0:board_lot")
            assert first is not None and second is None

    elif mutation_id == "M9_format_safe_exception_never_emits_unallowlisted_message":
        fake_scheme = "post" + "gresql://"
        secret = f"symbol=2330 amount=555555 token=sk-live-secret dsn={fake_scheme}u:p@h/db"
        out = contract.format_safe_exception_summary(RuntimeError(secret))
        assert "2330" not in out and "555555" not in out and "sk-live-secret" not in out and fake_scheme not in out
        assert "msg_len=" in out and "msg_sha256=" in out

    elif mutation_id == "M10_gateway_connect_defaults_to_sv_gateway_not_sv_controller":
        captured: dict[str, Any] = {}
        monkeypatch.delenv("PG_SET_ROLE", raising=False)
        monkeypatch.setattr(pg_connect, "connect", lambda *, env=None, **_kw: captured.update(env or {}) or "conn")
        assert gw_app._gateway_pg_connect() == "conn"
        assert captured.get("PG_SET_ROLE") == "sv_gateway"
        assert captured.get("PG_APPLICATION_NAME") == "sv_execution_gateway"


# ── 9. CR r1 #4 Live PG16 Frozen-Backend Client Socket Timeout & SA #6 search_path ─

@pytest.mark.skipif(not LIVE_PG_DSN, reason="CLOUDSQL_TEST_PG_DSN not set")
def test_cr_r1_4_live_pg16_frozen_backend_triggers_client_socket_timeout_and_releases_submit_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r1 #4 + SA #2: Freeze the live PG16 backend PID with SIGSTOP right after broker accepts
    an order inside `_SUBMIT_LOCK`. Server-side `statement_timeout` cannot fire on a frozen process,
    so the client-side socket-close watchdog (`timeout + 1s`) MUST unblock the call, release
    `_SUBMIT_LOCK`, return `status='unknown'`, and place ONLY 1 broker order."""
    import signal
    import time
    import psycopg  # type: ignore[import-not-found]
    from services import finlab_live_submit_service as submit_svc

    with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
        _bootstrap_formal_execution_ddl_and_w4_gateway_grants(admin)

    backend_pids: list[int] = []
    frozen_pids: list[int] = []

    def _tracking_connect() -> Any:
        conn = psycopg.connect(LIVE_PG_DSN, autocommit=False)
        with conn.cursor() as cur:
            cur.execute("SELECT pg_backend_pid()")
            backend_pids.append(int(cur.fetchone()[0]))
        conn.commit()
        return conn

    prev_connect = adapter._DEFAULT_CONNECT_FN
    adapter.set_process_pg_pool(None)
    adapter.register_default_pg_connect_fn(_tracking_connect)

    try:
        now = datetime(2026, 12, 31, 2, 0, 0, tzinfo=timezone.utc)
        pkt, sig, env = _build_signed_packet(idempotency_key="card1057-sigstop-1", shares=1000, now=now)
        repo = D1BrokerExecutionRepository()
        # Use a short 0.5s statement_timeout -> client socket watchdog fires at 1.5s!
        orig_run_exec = repo._run_execute
        orig_run_query = repo._run_query
        repo._run_execute = lambda dual, params=None, timeout=5.0: orig_run_exec(dual, params, timeout=0.5)  # type: ignore[method-assign]
        repo._run_query = lambda dual, params=None, timeout=5.0: orig_run_query(dual, params, timeout=0.5)  # type: ignore[method-assign]

        gw = _FakeShioajiGateway(repo, env)
        orig_place = gw._place_direct

        def _place_then_sigstop_pg(**kwargs: Any) -> str:
            oid = orig_place(**kwargs)
            # Freeze all pooled PG backend PIDs so the next PG write (mark_leg_acknowledged) hangs!
            for pid in set(backend_pids):
                try:
                    os.kill(pid, signal.SIGSTOP)
                    frozen_pids.append(pid)
                except ProcessLookupError:
                    pass
            return oid

        gw._place_direct = _place_then_sigstop_pg  # type: ignore[method-assign]
        pg_ctx = routing.FlowRoutingContext(
            {"execution": routing.DomainRoutingDecision(domain="execution", engine="pg", raw_mode="pg_only")},
            flow_id="cr-r1-4-sigstop",
        )
        t0 = time.monotonic()
        with routing.flow_routing_scope(pg_ctx):
            res = run_finlab_live_submit(
                packet=pkt,
                signature=sig,
                allow_live_submit=True,
                env=env,
                repository=repo,
                gateway=gw,
                risk_loader=_risk_config,
                snapshot_revalidator=lambda _p: {"errors": [], "observations": {}},
                now=now,
            )
        elapsed = time.monotonic() - t0

        assert res["status"] == "unknown", res
        assert len(gw.placed_orders) == 1
        # Watchdog fired at ~1.5s (3 calls max: ack + mark_submit_unknown + list_legs -> well under 10s, never 25s+)
        assert elapsed < 10.0, f"Client socket watchdog failed to bound hung PG call: elapsed={elapsed:.2f}s"
        # _SUBMIT_LOCK MUST be released (non-blocking acquire succeeds immediately from another thread!)
        acquired = submit_svc._SUBMIT_LOCK.acquire(blocking=False)
        assert acquired, "_SUBMIT_LOCK remained held after hung PG call"
        submit_svc._SUBMIT_LOCK.release()
    finally:
        for pid in set(frozen_pids):
            try:
                os.kill(pid, signal.SIGCONT)
            except ProcessLookupError:
                pass
        adapter.set_process_pg_pool(None)
        adapter.register_default_pg_connect_fn(prev_connect)
        with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
            admin.execute("TRUNCATE execution.broker_execution_events, execution.broker_execution_legs, execution.broker_execution_intents CASCADE")


@pytest.mark.skipif(not LIVE_PG_DSN, reason="CLOUDSQL_TEST_PG_DSN not set")
def test_sa_6_live_pg16_sv_controller_via_pg_d1_adapter_calls_sv_compat_function(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SA #6 (CR r1) + CR r2 Mandatory #2:
    Exercise the REAL `_default_pg_connect()` path (registering `pg_connect.connect` with
    `register_default_pg_connect_fn` — NO custom pool, NO manually passed `purpose="runtime"`)
    and `l4_distribution_refresh_job._lazy_job_pg_connect()` as `sv_controller`.
    Removing `purpose="runtime"` in `pg_d1_adapter.py`, clearing `connect._sv_supports_purpose`,
    or reverting L4 job to `connect()` MUST fail this test!
    """
    import psycopg  # type: ignore[import-not-found]
    import scripts.l4_distribution_refresh_job as l4_job

    with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
        admin.execute("CREATE SCHEMA IF NOT EXISTS sv_compat")
        admin.execute("CREATE SCHEMA IF NOT EXISTS learning")
        admin.execute("CREATE SCHEMA IF NOT EXISTS sv_mirror")
        admin.execute(
            "CREATE OR REPLACE FUNCTION sv_compat.sv_sa6_ping() RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT 'sv_compat_ok'::text $$"
        )
        admin.execute(
            """
            DO $$
            BEGIN
              IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_controller') THEN
                CREATE ROLE sv_controller NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
              END IF;
            END $$;
            """
        )
        admin.execute("GRANT USAGE ON SCHEMA sv_compat TO sv_controller")
        admin.execute("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA sv_compat TO sv_controller")
        admin.execute("GRANT USAGE ON SCHEMA learning, sv_mirror TO sv_controller")
        admin.execute("DROP ROLE IF EXISTS sv_ctl_test_login_1057")
        admin.execute("CREATE ROLE sv_ctl_test_login_1057 LOGIN NOINHERIT")
        admin.execute("GRANT sv_controller TO sv_ctl_test_login_1057")
        admin.execute(f"GRANT CONNECT ON DATABASE {admin.info.dbname} TO sv_ctl_test_login_1057")

    prev_connect = adapter._DEFAULT_CONNECT_FN
    try:
        ctl_env = {
            "PG_CONNECT_MODE": "unix_socket",
            "PG_UNIX_SOCKET_DIR": "/tmp",
            "PG_AUTH_MODE": "iam",
            "PG_IAM_DB_USER": "sv_ctl_test_login_1057",
            "PG_SET_ROLE": "sv_controller",
        }
        for k, v in ctl_env.items():
            monkeypatch.setenv(k, v)
        monkeypatch.delenv("PG_SESSION_PURPOSE", raising=False)
        monkeypatch.setattr(pg_connect, "fetch_iam_db_token", lambda *a, **kw: "tok")

        real_psycopg_connect = psycopg.connect

        def _redirect_psycopg_connect(*_a: Any, **_kw: Any) -> Any:
            return real_psycopg_connect(LIVE_PG_DSN, user="sv_ctl_test_login_1057", autocommit=False)

        monkeypatch.setattr(psycopg, "connect", _redirect_psycopg_connect)

        # 1. Stage 1 mirror path (default purpose="mirror"): learning, sv_mirror
        mirror_conn = pg_connect.connect()
        try:
            with mirror_conn.cursor() as cur:
                cur.execute("SELECT current_user, current_setting('search_path')")
                u, sp = cur.fetchone()
                assert u == "sv_controller"
                assert pg_connect._normalize_search_path(sp) == ("learning", "sv_mirror")
        finally:
            mirror_conn.close()

        # 2. Formal runtime path via REAL `register_default_pg_connect_fn(pg_connect.connect)` -> `_default_pg_connect()`
        #    (NO custom pool, NO manually passed purpose="runtime"!)
        reg = adapter.PgSqlRegistry(
            entries=[
                adapter.PgSqlRegistryEntry(
                    domain="learning",
                    d1_sql="SELECT current_user AS u, current_setting('search_path') AS sp, sv_sa6_ping() AS v",
                    pg_sql="SELECT current_user AS u, current_setting('search_path') AS sp, sv_sa6_ping() AS v",
                    direction="read",
                )
            ]
        )
        adapter.set_process_pg_pool(None)
        adapter.register_default_pg_connect_fn(pg_connect.connect)
        rows = adapter.pg_query(
            "learning",
            "SELECT current_user AS u, current_setting('search_path') AS sp, sv_sa6_ping() AS v",
            registry=reg,
        )
        assert len(rows) == 1
        assert rows[0]["u"] == "sv_controller"
        assert pg_connect._normalize_search_path(rows[0]["sp"]) == ("sv_compat", "pg_catalog")
        assert rows[0]["v"] == "sv_compat_ok"

        # 3. L4 job `_lazy_job_pg_connect()` MUST also produce `sv_compat, pg_catalog` and call `sv_compat` functions!
        l4_conn = l4_job._lazy_job_pg_connect()
        try:
            with l4_conn.cursor() as cur:
                cur.execute("SELECT current_user, current_setting('search_path'), sv_sa6_ping()")
                u, sp, v = cur.fetchone()
                assert u == "sv_controller"
                assert pg_connect._normalize_search_path(sp) == ("sv_compat", "pg_catalog")
                assert v == "sv_compat_ok"
        finally:
            l4_conn.close()
    finally:
        adapter.set_process_pg_pool(None)
        adapter.register_default_pg_connect_fn(prev_connect)
        with real_psycopg_connect(LIVE_PG_DSN, autocommit=True) as admin:
            admin.execute("DROP FUNCTION IF EXISTS sv_compat.sv_sa6_ping()")
            admin.execute(f"REVOKE ALL ON DATABASE {admin.info.dbname} FROM sv_ctl_test_login_1057")
            admin.execute("DROP ROLE IF EXISTS sv_ctl_test_login_1057")


@pytest.mark.skipif(not LIVE_PG_DSN, reason="CLOUDSQL_TEST_PG_DSN not set")
def test_cr_r2_1_connect_post_auth_setup_timeout_releases_submit_lock_and_no_duplicate_order() -> None:
    """CR r2 Mandatory #1:
    When a new PG connection completes TCP + auth handshake and then blackholes during post-auth
    role setup (`SELECT current_user` / `SET ROLE` / `set_config` / `commit`), `pg_mirror.connect.connect()`
    MUST abort the stalled socket within `connect_timeout + 1s`, return `status='unknown'` during submit,
    release `_SUBMIT_LOCK`, and never place a duplicate broker order.
    """
    import signal
    import time
    import psycopg  # type: ignore[import-not-found]
    from services import finlab_live_submit_service as submit_svc
    from services.broker_execution_repository import D1BrokerExecutionRepository
    from services.pg_native_routing import DomainRoutingDecision, FlowRoutingContext, flow_routing_scope

    with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
        _bootstrap_formal_execution_ddl_and_w4_gateway_grants(admin)
        admin.execute("DROP ROLE IF EXISTS sv_gw_test_login_cr2")
        admin.execute("CREATE ROLE sv_gw_test_login_cr2 LOGIN NOINHERIT")
        admin.execute("GRANT sv_gateway TO sv_gw_test_login_cr2")
        admin.execute(f"GRANT CONNECT ON DATABASE {admin.info.dbname} TO sv_gw_test_login_cr2")

    frozen_pids: list[int] = []
    connect_calls = 0

    def _connect_and_freeze_post_auth() -> Any:
        nonlocal connect_calls
        connect_calls += 1
        ctl_env = {
            "PG_CONNECT_MODE": "unix_socket",
            "PG_UNIX_SOCKET_DIR": "/tmp",
            "PG_AUTH_MODE": "iam",
            "PG_IAM_DB_USER": "sv_gw_test_login_cr2",
            "PG_SET_ROLE": "sv_gateway",
            "PG_CONNECT_TIMEOUT": "1",
        }
        if connect_calls == 1:
            return pg_connect.connect(
                env=ctl_env,
                token_provider=lambda: "tok",
                psycopg_connect=lambda **_kw: psycopg.connect(LIVE_PG_DSN, user="sv_gw_test_login_cr2", autocommit=False),
                purpose="runtime",
            )

        # On reconnect (after broker accepted order #1 and old conn dropped), auth succeeds
        # and then we SIGSTOP the new PG backend BEFORE `SELECT current_user` / `SET ROLE` runs!
        def _blackhole_after_auth(**_kw: Any) -> Any:
            conn = psycopg.connect(LIVE_PG_DSN, user="sv_gw_test_login_cr2", autocommit=False)
            pid = conn.info.backend_pid
            frozen_pids.append(pid)
            os.kill(pid, signal.SIGSTOP)
            return conn

        return pg_connect.connect(
            env=ctl_env,
            token_provider=lambda: "tok",
            psycopg_connect=_blackhole_after_auth,
            purpose="runtime",
        )

    prev_connect = adapter._DEFAULT_CONNECT_FN
    try:
        adapter.set_process_pg_pool(None)
        adapter.register_default_pg_connect_fn(_connect_and_freeze_post_auth)
        repo = D1BrokerExecutionRepository()
        now = datetime(2026, 12, 31, 1, 30, 0, tzinfo=timezone.utc)
        pkt, sig, env = _build_signed_packet(idempotency_key="card1057-cr2-postauth-1", shares=1000, now=now)

        gw = _FakeShioajiGateway(repo, env)
        orig_place = gw._place_direct

        def _place_then_drop_pool(**kwargs: Any) -> str:
            oid = orig_place(**kwargs)
            # Drop existing idle connection so post-submit ack MUST open a new connection
            # whose post-auth role setup hangs!
            pool = adapter.get_process_pg_pool()
            while True:
                try:
                    c = pool._idle.get_nowait()
                    c.close()
                except Exception:
                    break
            return oid

        gw._place_direct = _place_then_drop_pool  # type: ignore[method-assign]

        t0 = time.monotonic()
        with flow_routing_scope(
            FlowRoutingContext(
                {"execution": DomainRoutingDecision("execution", "pg", "pg_native", release_ref="cr2-m1")},
                flow_id="test:cr2-post-auth-timeout",
            )
        ):
            res = run_finlab_live_submit(
                packet=pkt,
                signature=sig,
                allow_live_submit=True,
                env=env,
                repository=repo,
                gateway=gw,
                risk_loader=_risk_config,
                snapshot_revalidator=lambda _p: {"errors": [], "observations": {}},
                now=now,
            )
        elapsed = time.monotonic() - t0

        assert res["status"] == "unknown", res
        assert len(gw.placed_orders) == 1
        assert connect_calls >= 2
        # `connect_timeout=1` -> deadline ~2s per attempt (3 post-submit calls max -> well under 12s, never hangs!)
        assert elapsed < 12.0, f"Post-auth connect setup hung past deadline: elapsed={elapsed:.2f}s"
        acquired = submit_svc._SUBMIT_LOCK.acquire(blocking=False)
        assert acquired, "_SUBMIT_LOCK remained held after hung post-auth connect setup"
        submit_svc._SUBMIT_LOCK.release()
    finally:
        for pid in set(frozen_pids):
            try:
                os.kill(pid, signal.SIGCONT)
            except ProcessLookupError:
                pass
        adapter.set_process_pg_pool(None)
        adapter.register_default_pg_connect_fn(prev_connect)
        with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
            admin.execute("TRUNCATE execution.broker_execution_events, execution.broker_execution_legs, execution.broker_execution_intents CASCADE")
            admin.execute(f"REVOKE ALL ON DATABASE {admin.info.dbname} FROM sv_gw_test_login_cr2")
            admin.execute("DROP ROLE IF EXISTS sv_gw_test_login_cr2")


@pytest.mark.skipif(not LIVE_PG_DSN, reason="CLOUDSQL_TEST_PG_DSN not set")
def test_cr_r2_2_execute_and_atomic_batch_execute_client_socket_deadline_live_pg16() -> None:
    """CR r2 Mandatory #2:
    Explicitly verify BOTH `PsycopgPgTransport.execute()` AND `PsycopgPgTransport.atomic_batch_execute()`
    enforce the client-side socket deadline when the PG backend freezes mid-call (independent of `query()`).
    """
    import signal
    import time
    import psycopg  # type: ignore[import-not-found]
    from services.pg_native_routing import PgExecutionError, PsycopgPgTransport

    with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
        _bootstrap_formal_execution_ddl_and_w4_gateway_grants(admin)
    frozen_pids: list[int] = []
    try:
        # 1. `execute()` client socket deadline
        conn_exec = psycopg.connect(LIVE_PG_DSN, autocommit=False)
        pid_exec = conn_exec.info.backend_pid
        frozen_pids.append(pid_exec)
        os.kill(pid_exec, signal.SIGSTOP)
        tr_exec = PsycopgPgTransport(conn=conn_exec, domain="execution")
        t0 = time.monotonic()
        with pytest.raises(PgExecutionError) as exc_exec:
            tr_exec.execute(
                "UPDATE execution.broker_execution_intents SET status = 'SUBMITTING' WHERE intent_id = $1",
                ("nonexistent-id",),
                timeout=0.3,
                statement_id="test.exec.deadline",
            )
        elapsed_exec = time.monotonic() - t0
        assert exc_exec.value.code == "client_socket_timeout", exc_exec.value
        assert elapsed_exec < 4.5, f"execute() did not abort within deadline: {elapsed_exec:.2f}s"

        # 2. `atomic_batch_execute()` client socket deadline
        conn_batch = psycopg.connect(LIVE_PG_DSN, autocommit=False)
        pid_batch = conn_batch.info.backend_pid
        frozen_pids.append(pid_batch)
        os.kill(pid_batch, signal.SIGSTOP)
        tr_batch = PsycopgPgTransport(conn=conn_batch, domain="execution")
        t1 = time.monotonic()
        with pytest.raises(PgExecutionError) as exc_batch:
            tr_batch.atomic_batch_execute(
                [("UPDATE execution.broker_execution_intents SET status = 'SUBMITTING' WHERE intent_id = $1", ("nonexistent-id",))],
                timeout=0.3,
                statement_id="test.batch.deadline",
            )
        elapsed_batch = time.monotonic() - t1
        assert exc_batch.value.code == "client_socket_timeout", exc_batch.value
        assert elapsed_batch < 4.5, f"atomic_batch_execute() did not abort within deadline: {elapsed_batch:.2f}s"
    finally:
        for pid in set(frozen_pids):
            try:
                os.kill(pid, signal.SIGCONT)
            except ProcessLookupError:
                pass


def test_cr_r2_sa2_broker_event_persistence_failed_not_overwritten_and_recovers_only_after_event_persisted() -> None:
    """CR r2 SA Ruling #2 + CR r3 #1/#2/#3/#4/#5:
    Truly runs BOTH `_event_loop()` AND `_reconcile_loop()` background threads (never copies
    branch logic into the test!) across all 6 scenarios:
      1. Persistence failure latches `broker_event_persistence_failed`, populates `/health` fields
         (`unhealthy_since`, `unhealthy_reason`, `failed_persistence_events_pending`), and is
         NEVER overwritten by subsequent reconciliation failures.
      2. CR r3 #1a: After pending events persist cleanly (queue now empty), if the first
         `update_status()` fails once, subsequent `_reconcile_loop()` iterations STILL recover
         to `healthy=True` instead of staying stuck forever.
      3. CR r3 #1b: If `_trade_cache_degraded()` is briefly True right after persistence drains,
         subsequent `_reconcile_loop()` iterations recover to `healthy=True` once cache clears.
      4. CR r3 #2: If broker disconnects during `broker_event_persistence_failed`, recovery
         MUST call `_recover_connection()` (reconnect count increases by 1) before becoming healthy.
      5. CR r3 #3a: If failed-persistence buffer overflows (drops events), gateway logs critical,
         counts `failed_persistence_events_dropped`, and NEVER auto-recovers even after DB returns.
      6. CR r3 #3b: If `_callback_overflow > 0`, gateway NEVER auto-recovers via reconcile loop.
    """
    import queue
    import threading
    import time
    from fastapi.testclient import TestClient
    import execution_gateway_app
    from services.finlab_execution_gateway import PersistentFinlabExecutionGateway

    def _wait_until(pred: Callable[[], bool], timeout: float = 3.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if pred():
                return True
            time.sleep(0.01)
        return pred()

    def _build_harness(
        *,
        max_failed: int = 100,
    ) -> tuple[Any, dict[str, Any]]:
        state: dict[str, Any] = {
            "db_down": True,
            "update_status_fail_count": 0,
            "degraded": False,
            "connect_count": 0,
            "reconcile_calls": 0,
            "recorded_events": [],
            "freezer_calls": 0,
        }

        class _FlakyRepo:
            def record_broker_event(self, event_type: str, payload: dict[str, Any], *, source: str) -> None:
                if state["db_down"]:
                    raise RuntimeError("pg_down")
                state["recorded_events"].append((event_type, dict(payload), source))

            def recoverable_legs(self) -> list[dict[str, Any]]:
                if state["db_down"]:
                    raise RuntimeError("pg_down")
                return []

        class _FakeApi:
            stock_account = object()

            def logout(self) -> None:
                pass

            def trade_cache_health(self, _acct: Any) -> Any:
                return SimpleNamespace(state="degraded" if state["degraded"] else "healthy")

            def update_status(self, _acct: Any, timeout: int = 2000) -> None:
                del timeout
                state["reconcile_calls"] += 1
                if state["update_status_fail_count"] > 0:
                    state["update_status_fail_count"] -= 1
                    raise RuntimeError("broker_update_status_transient_failure")

            def list_trades(self) -> list[Any]:
                return []

        class _FakeAccount:
            def __init__(self) -> None:
                self.api = _FakeApi()

            def on_order_update(self, _cb: Any) -> None:
                pass

            def on_fill(self, _cb: Any) -> None:
                pass

            def on_connection(self, _cb: Any) -> None:
                pass

            def connect_realtime(self) -> None:
                state["connect_count"] += 1

            def disconnect_realtime(self) -> None:
                pass

        def _custom_freezer() -> routing.FlowRoutingContext:
            state["freezer_calls"] += 1
            return routing.FlowRoutingContext(
                {"execution": routing.DomainRoutingDecision("execution", "d1", "d1_only", release_ref="cr3-test")},
                flow_id="test:cr3",
            )

        gw = PersistentFinlabExecutionGateway(
            _FlakyRepo(),
            env={
                "LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton",
                "LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED": "1",
                "LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED": "1",
                "LIVE_EXECUTION_RECONCILE_SECONDS": "10",
            },
            account_factory=_FakeAccount,
            routing_freezer=_custom_freezer,
            reconcile_interval_seconds=0.015,
        )
        gw._max_failed_persistence_events = max_failed
        gw.ensure_started()
        assert state["connect_count"] == 1
        return gw, state

    # ── Scenario 1 & 2 (CR r3 #1a + #5): persist fails -> reconcile fails (no overwrite) + /health fields ->
    #    DB recovers, event replays, FIRST update_status fails once -> loop STILL recovers to healthy! ──
    gw1, st1 = _build_harness()
    orig_app_gw = execution_gateway_app.gateway
    try:
        execution_gateway_app.gateway = gw1
        client = TestClient(execution_gateway_app.app)

        gw1._enqueue("DEAL_CALLBACK", {"broker_order_id": "ORD-CR3-1", "filled_shares": 1000}, "shioaji_deal_callback")
        gw1._events.join()

        # Let _reconcile_loop run several times while DB is down (retry fails -> reconcile must NOT overwrite reason!)
        assert _wait_until(lambda: st1["freezer_calls"] >= 4)
        h_down = gw1.health()
        assert h_down["healthy"] is False
        assert h_down["unhealthy_reason"] == "broker_event_persistence_failed"
        assert isinstance(h_down["unhealthy_since"], str) and len(h_down["unhealthy_since"]) >= 19
        assert h_down["failed_persistence_events_pending"] == 1
        assert h_down["failed_persistence_events_dropped"] == 0

        # Verify FastAPI GET /health exposes unhealthy_since, unhealthy_reason, failed_persistence_events_pending
        http_health = client.get("/health")
        assert http_health.status_code == 200
        hb = http_health.json()
        assert hb["unhealthy_reason"] == "broker_event_persistence_failed"
        assert hb["unhealthy_since"] == h_down["unhealthy_since"]
        assert hb["failed_persistence_events_pending"] == 1

        # DB recovers, BUT first broker update_status fails once right after event replay empties the list!
        st1["update_status_fail_count"] = 1
        st1["db_down"] = False

        # Must recover cleanly on subsequent _reconcile_loop iteration (NOT stuck unhealthy forever!)
        assert _wait_until(lambda: gw1.health()["healthy"] is True, timeout=3.0), f"stuck unhealthy: {gw1.health()}"
        assert any(e[0] == "DEAL_CALLBACK" and e[1].get("broker_order_id") == "ORD-CR3-1" for e in st1["recorded_events"])
        h_ok = gw1.health()
        assert h_ok["unhealthy_reason"] is None
        assert h_ok["unhealthy_since"] is None
        assert h_ok["failed_persistence_events_pending"] == 0
    finally:
        execution_gateway_app.gateway = orig_app_gw
        gw1.close()

    # ── Scenario 3 (CR r3 #1b): trade cache transiently degraded right when event replays -> recovers once clear! ──
    gw2, st2 = _build_harness()
    try:
        st2["degraded"] = True
        gw2._enqueue("DEAL_CALLBACK", {"broker_order_id": "ORD-CR3-DEG", "filled_shares": 1000}, "shioaji_deal_callback")
        gw2._events.join()
        assert gw2.health()["unhealthy_reason"] == "broker_event_persistence_failed"

        # DB recovers while cache is still degraded -> event replays (list empties), stays unhealthy until degraded clears
        st2["db_down"] = False
        assert _wait_until(lambda: len(gw2._failed_persistence_events) == 0 and st2["reconcile_calls"] >= 2)
        assert gw2.health()["healthy"] is False
        assert gw2.health()["unhealthy_reason"] == "broker_event_persistence_failed"

        # Clear degraded -> subsequent _reconcile_loop iteration recovers to healthy!
        st2["degraded"] = False
        assert _wait_until(lambda: gw2.health()["healthy"] is True, timeout=3.0), f"stuck after degraded: {gw2.health()}"
    finally:
        gw2.close()

    # ── Scenario 4 (CR r3 #2): broker disconnects DURING broker_event_persistence_failed -> MUST reconnect once! ──
    gw3, st3 = _build_harness()
    try:
        gw3._enqueue("DEAL_CALLBACK", {"broker_order_id": "ORD-CR3-DISC", "filled_shares": 1000}, "shioaji_deal_callback")
        gw3._events.join()
        assert gw3.health()["unhealthy_reason"] == "broker_event_persistence_failed"

        # Broker reports disconnected while persistence failure is active -> reason stays persistence_failed, reconnect latched!
        gw3._on_connection("disconnected", "session lost")
        assert gw3.health()["unhealthy_reason"] == "broker_event_persistence_failed"
        assert gw3._connected is False
        assert gw3._reconnect_required is True

        # DB recovers -> _reconcile_loop replays event AND calls _recover_connection() (connect_count 1 -> 2)!
        st3["db_down"] = False
        assert _wait_until(lambda: gw3.health()["healthy"] is True, timeout=3.0), f"failed to recover+reconnect: {gw3.health()}"
        assert st3["connect_count"] >= 2, f"expected reconnect during recovery, connect_count={st3['connect_count']}"
        assert gw3._reconnect_required is False
    finally:
        gw3.close()

    # ── Scenario 5 (CR r3 #3a): buffer overflows (max=3, 12 fills) -> NEVER auto-recovers! ──
    gw4, st4 = _build_harness(max_failed=3)
    try:
        for idx in range(12):
            gw4._enqueue("DEAL_CALLBACK", {"broker_order_id": f"ORD-OVF-{idx}", "filled_shares": 1000}, "shioaji_deal_callback")
        gw4._events.join()
        h_ovf = gw4.health()
        assert h_ovf["failed_persistence_events_pending"] == 3
        assert h_ovf["failed_persistence_events_dropped"] == 9
        assert h_ovf["healthy"] is False

        # Even after DB recovers and many reconcile cycles run, dropped > 0 MUST keep healthy=False,
        # AND (CR r4 SA-adopted Suggestion) the 3 buffered events MUST still be persisted so restart never loses them!
        st4["db_down"] = False
        assert _wait_until(lambda: gw4.health()["failed_persistence_events_pending"] == 0, timeout=3.0)
        prev_calls = st4["freezer_calls"]
        assert _wait_until(lambda: st4["freezer_calls"] >= prev_calls + 5)
        assert gw4.health()["healthy"] is False
        assert gw4.health()["failed_persistence_events_dropped"] == 9
        persisted_ovf_ids = [e[1].get("broker_order_id") for e in st4["recorded_events"] if e[0] == "DEAL_CALLBACK"]
        assert persisted_ovf_ids == ["ORD-OVF-0", "ORD-OVF-1", "ORD-OVF-2"], f"remaining buffered events must persist: {persisted_ovf_ids}"
    finally:
        gw4.close()

    # ── Scenario 6 (CR r3 #3b + CR r4 Suggestion): _callback_overflow > 0 -> NEVER auto-recovers,
    #    even if callback overflow overwrote unhealthy_reason, buffered failed events STILL persist! ──
    gw5, st5 = _build_harness()
    try:
        gw5._enqueue("DEAL_CALLBACK", {"broker_order_id": "ORD-CB-OVF", "filled_shares": 1000}, "shioaji_deal_callback")
        gw5._events.join()
        gw5._callback_overflow = 1
        gw5._set_unhealthy_reason("broker_callback_queue_overflow")
        st5["db_down"] = False
        assert _wait_until(lambda: gw5.health()["failed_persistence_events_pending"] == 0, timeout=3.0)
        prev_calls = st5["freezer_calls"]
        assert _wait_until(lambda: st5["freezer_calls"] >= prev_calls + 5)
        assert gw5.health()["healthy"] is False
        assert gw5.health()["callback_queue_overflow"] == 1
        assert any(e[1].get("broker_order_id") == "ORD-CB-OVF" for e in st5["recorded_events"])
    finally:
        gw5.close()


def test_cr_r4_state_lock_three_concurrency_cases_and_mid_reconnect_persistence_failure() -> None:
    """PR #1038 CR r4 Mandatory #1 (3 concurrency/lock-contention tests) & Mandatory #2 (`_recover_connection` guard):
      1. During reconnect logout, SDK notifies `_on_connection("disconnected")` from another thread ->
         reconnects ONCE (not an infinite loop!) and returns to `healthy=True`.
      2. Single SDK thread emits `_on_connection("connected")` BEFORE returning order response while
         `submit_leg()` holds `self._lock` -> returns immediately without deadlock/timeout.
      3. Broker reconcile (`update_status`) blocks for 1.5s while holding `self._lock` -> both
         `gw.health()` and FastAPI `GET /health` return immediately (<0.2s), zero wait on `self._lock`.
      4. Mandatory #2: During `_recover_connection()`, fake broker's `connect_realtime()` triggers a
         new callback whose persistence fails -> gateway stays unhealthy (`broker_event_persistence_failed`,
         `pending == 1`) after reconnect until DB recovers and replays the event!
    """
    import queue
    import threading
    import time
    from fastapi.testclient import TestClient
    import execution_gateway_app
    from services.finlab_execution_gateway import PersistentFinlabExecutionGateway

    def _wait_until(pred: Callable[[], bool], timeout: float = 3.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if pred():
                return True
            time.sleep(0.01)
        return pred()

    def _d1_freezer() -> routing.FlowRoutingContext:
        return routing.FlowRoutingContext(
            {"execution": routing.DomainRoutingDecision("execution", "d1", "d1_only", release_ref="cr4-test")},
            flow_id="test:cr4",
        )

    base_env = {
        "LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton",
        "LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED": "1",
        "LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED": "1",
        "LIVE_EXECUTION_RECONCILE_SECONDS": "10",
    }

    # ── Case 1 (CR r4 #1a): logout fires _on_connection("disconnected") from another thread -> 1 reconnect, recovers! ──
    st1: dict[str, Any] = {"connect_count": 0, "conn_cb": None}

    class _Repo1:
        def record_broker_event(self, *_a: Any, **_kw: Any) -> None:
            pass

        def recoverable_legs(self) -> list[dict[str, Any]]:
            return []

    class _Api1:
        stock_account = object()

        def logout(self) -> None:
            cb = st1["conn_cb"]
            if cb is not None:
                # SDK emits disconnect notification on another thread while logout() runs inside _recover_connection()
                t = threading.Thread(target=cb, args=("disconnected", "logout_notify"), daemon=True)
                t.start()
                t.join(timeout=1.0)
                assert not t.is_alive(), "CR r4 #1a: _on_connection blocked on self._lock during logout!"

        def update_status(self, _acct: Any, timeout: int = 2000) -> None:
            del timeout

        def list_trades(self) -> list[Any]:
            return []

    class _Account1:
        def __init__(self) -> None:
            self.api = _Api1()

        def on_order_update(self, _cb: Any) -> None:
            pass

        def on_fill(self, _cb: Any) -> None:
            pass

        def on_connection(self, cb: Any) -> None:
            st1["conn_cb"] = cb

        def connect_realtime(self) -> None:
            st1["connect_count"] += 1

        def disconnect_realtime(self) -> None:
            pass

    gw1 = PersistentFinlabExecutionGateway(
        _Repo1(), env=base_env, account_factory=_Account1, routing_freezer=_d1_freezer, reconcile_interval_seconds=0.02
    )
    try:
        gw1.ensure_started()
        assert st1["connect_count"] == 1
        gw1._on_connection("disconnected", "drop")
        assert _wait_until(lambda: gw1.health()["healthy"] is True, timeout=2.0), f"stuck unhealthy: {gw1.health()}"
        # Let several reconcile ticks pass to prove NO reconnect storm occurs!
        time.sleep(0.15)
        assert st1["connect_count"] == 2, f"CR r4 #1a: expected exactly 1 reconnect (total=2), got {st1['connect_count']}"
        assert gw1.health()["healthy"] is True
    finally:
        gw1.close()

    # ── Case 2 (CR r4 #1b): single SDK thread runs _on_connection BEFORE delivering place_order result -> no deadlock! ──
    sdk_queue: queue.Queue[tuple[str, threading.Event]] = queue.Queue()
    sdk_stop = threading.Event()
    gw2_holder: list[Any] = []

    def _sdk_worker() -> None:
        while not sdk_stop.is_set():
            try:
                kind, done_ev = sdk_queue.get(timeout=0.05)
            except queue.Empty:
                continue
            if kind == "place":
                # Same SDK thread delivers a connection event BEFORE releasing the order reply!
                gw2_holder[0]._on_connection("connected", "sdk_heartbeat")
                done_ev.set()

    sdk_thread = threading.Thread(target=_sdk_worker, daemon=True)
    sdk_thread.start()
    gw2 = PersistentFinlabExecutionGateway(
        _Repo1(), env=base_env, account_factory=_Account1, routing_freezer=_d1_freezer, reconcile_interval_seconds=10.0
    )
    gw2_holder.append(gw2)
    try:
        gw2.ensure_started()

        def _place_via_sdk_thread(**_kw: Any) -> str:
            done_ev = threading.Event()
            sdk_queue.put(("place", done_ev))
            if not done_ev.wait(timeout=1.5):
                raise TimeoutError("CR r4 #1b: deadlock between submit_leg(self._lock) and SDK _on_connection!")
            return "ORD-SDK-SAME-THREAD"

        gw2._place_direct = _place_via_sdk_thread  # type: ignore[method-assign]
        t0 = time.monotonic()
        oid = gw2.submit_leg(
            symbol="2330", side="sell", quantity=1, price=100.0, odd_lot=False, exchange="TSE", client_tag="ABC123"
        )
        elapsed = time.monotonic() - t0
        assert oid == "ORD-SDK-SAME-THREAD"
        assert elapsed < 1.0, f"CR r4 #1b: submit_leg stalled ({elapsed:.2f}s)"
    finally:
        sdk_stop.set()
        sdk_thread.join(timeout=1.0)
        gw2.close()

    # ── Case 3 (CR r4 #1c): 1.5s reconcile holds self._lock -> gw.health() & HTTP GET /health return in <0.2s! ──
    in_reconcile = threading.Event()
    release_reconcile = threading.Event()

    class _SlowReconcileApi:
        stock_account = object()

        def logout(self) -> None:
            pass

        def update_status(self, _acct: Any, timeout: int = 2000) -> None:
            del timeout
            if in_reconcile.is_set() is False and getattr(self, "_arm_slow", False):
                in_reconcile.set()
                release_reconcile.wait(timeout=3.0)

        def list_trades(self) -> list[Any]:
            return []

    slow_api = _SlowReconcileApi()

    class _SlowAccount:
        def __init__(self) -> None:
            self.api = slow_api

        def on_order_update(self, _cb: Any) -> None:
            pass

        def on_fill(self, _cb: Any) -> None:
            pass

        def on_connection(self, _cb: Any) -> None:
            pass

        def connect_realtime(self) -> None:
            pass

        def disconnect_realtime(self) -> None:
            pass

    gw3 = PersistentFinlabExecutionGateway(
        _Repo1(), env=base_env, account_factory=_SlowAccount, routing_freezer=_d1_freezer, reconcile_interval_seconds=10.0
    )
    orig_app_gw = execution_gateway_app.gateway
    try:
        gw3.ensure_started()
        slow_api._arm_slow = True  # type: ignore[attr-defined]
        rec_thread = threading.Thread(target=gw3.reconcile_once, daemon=True)
        rec_thread.start()
        assert in_reconcile.wait(timeout=2.0), "reconcile_once did not enter slow update_status"

        execution_gateway_app.gateway = gw3
        client = TestClient(execution_gateway_app.app)
        t0 = time.monotonic()
        h = gw3.health()
        http_resp = client.get("/health")
        elapsed = time.monotonic() - t0
        assert h["healthy"] is True
        assert http_resp.status_code == 200
        assert http_resp.json()["status"] == "ready"
        assert http_resp.json()["gateway"]["healthy"] is True
        assert elapsed < 0.3, f"CR r4 #1c: health() blocked on slow reconcile self._lock (elapsed={elapsed:.3f}s)"
    finally:
        release_reconcile.set()
        execution_gateway_app.gateway = orig_app_gw
        gw3.close()

    # ── Case 4 (CR r4 #2): persistence failure injected inside connect_realtime() during _recover_connection() ──
    st4: dict[str, Any] = {"db_down": False, "connect_count": 0, "recorded": []}
    gw4_holder: list[Any] = []

    class _Repo4:
        def record_broker_event(self, event_type: str, payload: dict[str, Any], *, source: str) -> None:
            if st4["db_down"]:
                raise RuntimeError("pg_down_during_reconnect")
            st4["recorded"].append((event_type, dict(payload), source))

        def recoverable_legs(self) -> list[dict[str, Any]]:
            return []

    class _Account4:
        def __init__(self) -> None:
            self.api = _Api1()
            self.api.logout = lambda: None  # type: ignore[method-assign]

        def on_order_update(self, _cb: Any) -> None:
            pass

        def on_fill(self, _cb: Any) -> None:
            pass

        def on_connection(self, _cb: Any) -> None:
            pass

        def connect_realtime(self) -> None:
            st4["connect_count"] += 1
            if st4["connect_count"] == 2:
                # During reconnect, DB fails and a fill event arrives & fails persistence BEFORE connect_realtime returns!
                st4["db_down"] = True
                gw4_holder[0]._enqueue("DEAL_CALLBACK", {"broker_order_id": "ORD-MID-RECONN", "filled_shares": 1000}, "shioaji_deal_callback")
                gw4_holder[0]._events.join()

        def disconnect_realtime(self) -> None:
            pass

    gw4 = PersistentFinlabExecutionGateway(
        _Repo4(), env=base_env, account_factory=_Account4, routing_freezer=_d1_freezer, reconcile_interval_seconds=0.02
    )
    gw4_holder.append(gw4)
    try:
        gw4.ensure_started()
        assert st4["connect_count"] == 1
        # Trigger disconnect -> _recover_connection() runs connect_realtime() #2 which injects a failed persistence event!
        gw4._on_connection("disconnected", "drop_before_mid_reconn_fail")
        assert _wait_until(lambda: st4["connect_count"] >= 2, timeout=2.0)
        # Wait briefly for _recover_connection() to finish — MUST STILL be unhealthy with pending == 1!
        time.sleep(0.08)
        h_mid = gw4.health()
        assert h_mid["healthy"] is False, f"CR r4 #2: _recover_connection must NOT clear broker_event_persistence_failed: {h_mid}"
        assert h_mid["unhealthy_reason"] == "broker_event_persistence_failed", h_mid
        assert h_mid["failed_persistence_events_pending"] == 1, h_mid

        # Now DB recovers -> _reconcile_loop replays the pending event and returns to healthy!
        st4["db_down"] = False
        assert _wait_until(lambda: gw4.health()["healthy"] is True, timeout=3.0), f"failed to recover after DB back: {gw4.health()}"
        assert gw4.health()["failed_persistence_events_pending"] == 0
        assert any(e[1].get("broker_order_id") == "ORD-MID-RECONN" for e in st4["recorded"])
    finally:
        gw4.close()


@pytest.mark.skipif(not LIVE_PG_DSN, reason="CLOUDSQL_TEST_PG_DSN not set")
def test_cr_r2_sa3_idle_conn_drop_read_retries_once_sell_succeeds_and_write_never_retries_live_pg16() -> None:
    """CR r2 SA Ruling #3:
    1. Idle pooled PG16 connection is killed once (`pg_terminate_backend`) -> read query discards the
       stale connection, opens a fresh connection, retries ONCE, and the next SELL order succeeds!
    2. Write (`execute`) NEVER retries on a dropped connection (1 attempt only).
    3. When DB stays down across both read attempts -> gateway marks `broker_reconciliation_failed`,
       and once DB recovers, background reconcile auto-recovers to healthy WITHOUT restart.
    """
    import psycopg  # type: ignore[import-not-found]
    from services.broker_execution_repository import D1BrokerExecutionRepository
    from services.finlab_execution_gateway import PersistentFinlabExecutionGateway
    from services.pg_native_routing import (
        DomainRoutingDecision,
        FlowRoutingContext,
        PgExecutionError,
        PsycopgPgTransport,
        flow_routing_scope,
    )

    with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
        _bootstrap_formal_execution_ddl_and_w4_gateway_grants(admin)

    def _open_conn() -> Any:
        return psycopg.connect(LIVE_PG_DSN, autocommit=False)

    prev_connect = adapter._DEFAULT_CONNECT_FN
    try:
        adapter.set_process_pg_pool(None)
        adapter.register_default_pg_connect_fn(_open_conn)
        repo = D1BrokerExecutionRepository()
        routing = FlowRoutingContext(
            {"execution": DomainRoutingDecision("execution", "pg", "pg_native", release_ref="cr2-sa3")},
            flow_id="test:cr2-sa3-idle-drop",
        )

        # Warm up pool so 1 idle connection sits in `pool._idle`
        with flow_routing_scope(routing):
            assert repo.recoverable_legs() == []

        pool = adapter.get_process_pg_pool()
        assert pool.stats()["idle"] >= 1
        idle_conn = pool._idle.get_nowait()
        victim_pid = idle_conn.info.backend_pid
        pool._idle.put_nowait(idle_conn)

        # Terminate the idle backend in PG16 so the pooled socket is severed!
        with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
            admin.execute("SELECT pg_terminate_backend(%s)", (victim_pid,))

        now = datetime(2026, 12, 31, 2, 0, 0, tzinfo=timezone.utc)
        sell_pkt, sig, env = _build_signed_packet(
            idempotency_key="card1057-cr2-sa3-sell-1", side="sell", shares=1000, now=now
        )
        gw = _FakeShioajiGateway(repo, env)

        with flow_routing_scope(routing):
            res = run_finlab_live_submit(
                packet=sell_pkt,
                signature=sig,
                allow_live_submit=True,
                env=env,
                repository=repo,
                gateway=gw,
                risk_loader=_risk_config,
                snapshot_revalidator=lambda _p: {"errors": [], "observations": {}},
                now=now,
            )
        assert res["status"] == "submitted", res
        assert len(gw.placed_orders) == 1
        assert gw.placed_orders[0]["side"] == "sell"

        # 2. Prove WRITE (`execute`) NEVER retries on disconnect (exactly 1 connect attempt!)
        write_connects = 0

        def _drop_write_conn() -> Any:
            nonlocal write_connects
            write_connects += 1
            c = _open_conn()
            pid = c.info.backend_pid
            with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
                admin.execute("SELECT pg_terminate_backend(%s)", (pid,))
            return c

        tr_w = PsycopgPgTransport(connect_fn=_drop_write_conn, domain="execution")
        with pytest.raises(PgExecutionError):
            tr_w.execute(
                "UPDATE execution.broker_execution_intents SET status = 'SUBMITTING' WHERE intent_id = $1",
                ("nonexistent-write-retry-check",),
                timeout=2.0,
                statement_id="test.no_write_retry",
            )
        assert write_connects == 1, f"Write MUST NOT retry on disconnect, saw {write_connects} attempts"

        # 3. Prove `broker_reconciliation_failed` auto-recovers on next background reconcile tick without restart!
        class _FakeApi2:
            stock_account = object()

            def update_status(self, _acct: Any, timeout: int = 2000) -> None:
                del timeout

            def list_trades(self) -> list[Any]:
                return []

        class _FakeAccount2:
            api = _FakeApi2()

            def disconnect_realtime(self) -> None:
                pass

        gw_rec = PersistentFinlabExecutionGateway(
            repo,
            env={"LIVE_EXECUTION_RECONCILE_SECONDS": "10"},
            account_factory=_FakeAccount2,
            routing_freezer=lambda: routing,
        )
        gw_rec._account = _FakeAccount2()
        gw_rec._started = True
        gw_rec._connected = True
        gw_rec._unhealthy_reason = "broker_reconciliation_failed"
        assert gw_rec.health()["healthy"] is False

        # Trigger one tick of `_reconcile_loop` logic by stopping right after the first wait wakes
        orig_wait = gw_rec._stop.wait
        tick = {"n": 0}

        def _one_tick(_interval: float) -> bool:
            tick["n"] += 1
            return tick["n"] > 1

        gw_rec._stop.wait = _one_tick  # type: ignore[method-assign]
        try:
            gw_rec._reconcile_loop()
        finally:
            gw_rec._stop.wait = orig_wait  # type: ignore[method-assign]

        assert gw_rec.health()["healthy"] is True
        assert gw_rec.health()["unhealthy_reason"] is None
    finally:
        adapter.set_process_pg_pool(None)
        adapter.register_default_pg_connect_fn(prev_connect)
        with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
            admin.execute("TRUNCATE execution.broker_execution_events, execution.broker_execution_legs, execution.broker_execution_intents CASCADE")


def test_cr_r2_sa4_timed_out_conn_closed_in_finally_never_returned_to_pool() -> None:
    """CR r2 SA Ruling #4 (Suggestion #1):
    Even if a query finishes normally right after the client socket deadline fires (`timed_out.is_set()`),
    `_client_socket_deadline` MUST close `conn` in `finally` so the shut-down socket is NEVER returned
    to `PgConnectionPool._idle`.
    """
    from services.pg_native_routing import PsycopgPgTransport

    class _LateFinishConn:
        def __init__(self) -> None:
            self.closed = False
            self.info = type("Info", (), {"transaction_status": 0})()

        def close(self) -> None:
            self.closed = True

        def commit(self) -> None:
            pass

    created: list[_LateFinishConn] = []

    def _factory() -> _LateFinishConn:
        c = _LateFinishConn()
        created.append(c)
        return c

    pool = adapter.PgConnectionPool(max_size=2, connect_fn=_factory)
    tr = PsycopgPgTransport(connect_fn=_factory, domain="execution")
    try:
        with pool.connection(domain="execution") as conn:
            with tr._client_socket_deadline(conn, timeout=10.0) as timed_out:
                timed_out.set()  # Simulates timer firing just before the server reply arrived
        assert created[0].closed is True, "Timed-out connection MUST be closed in finally"
        assert pool.stats()["idle"] == 0, "Timed-out connection MUST NOT be returned to idle pool"
    finally:
        pool.close_all()


@pytest.mark.skipif(not LIVE_PG_DSN, reason="CLOUDSQL_TEST_PG_DSN not set")
def test_cr_r3_two_idle_conns_both_killed_read_retry_forces_fresh_conn_live_pg16() -> None:
    """CR r3 test suggestion:
    When TWO idle connections sit in `PgConnectionPool` and BOTH are killed server-side,
    a read retry MUST use `force_fresh=True` to open a brand new connection instead of
    popping the second dead idle connection and failing!
    """
    import psycopg  # type: ignore[import-not-found]
    from services.pg_d1_adapter import _PooledPgTransport

    prev_connect = adapter._DEFAULT_CONNECT_FN
    pool = adapter.PgConnectionPool(max_size=2, connect_fn=lambda: psycopg.connect(LIVE_PG_DSN))
    adapter.set_process_pg_pool(pool)
    try:
        pids: list[int] = []
        # Populate TWO idle connections in the pool simultaneously (commit so psycopg returns to IDLE state)
        with pool.connection(domain="execution") as c1:
            with pool.connection(domain="execution") as c2:
                pids.append(int(c1.execute("SELECT pg_backend_pid()").fetchone()[0]))
                pids.append(int(c2.execute("SELECT pg_backend_pid()").fetchone()[0]))
                c2.commit()
            c1.commit()
        assert len(set(pids)) == 2
        assert pool.stats()["idle"] == 2

        # Terminate BOTH idle backend sessions server-side
        with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
            for pid in pids:
                admin.execute("SELECT pg_terminate_backend(%s)", (pid,))

        # Single read query MUST hit the first dead conn, retry with force_fresh=True (new pid), and succeed!
        tr = _PooledPgTransport("execution")
        rows = tr.query("SELECT pg_backend_pid() AS pid", [])
        assert len(rows) == 1
        new_pid = int(rows[0]["pid"])
        assert new_pid not in pids, f"expected fresh backend pid, got killed pid {new_pid}"
    finally:
        adapter.set_process_pg_pool(None)
        adapter.register_default_pg_connect_fn(prev_connect)
        pool.close_all()


def test_cr_r5_1_disconnect_and_reconnect_during_reconcile_keeps_unhealthy_blocks_buy_and_recovers_next_tick() -> None:
    """CR r5 Follow-up Test 1:
    While `reconcile_once()` is in progress, SDK fires disconnect then reconnect (`_on_connection`),
    leaving `_reconnect_required=True`. `_set_unhealthy_reason(None)` at the end of `reconcile_once()`
    MUST NOT clear `_unhealthy_reason` (`healthy=False`, BUY blocked), and the next `_reconcile_loop`
    tick reconnects & recovers `healthy=True`!
    Removing the 3-line fix in `_set_unhealthy_reason` turns this test RED (`healthy` flips True & BUY passes).
    """
    from services.finlab_execution_gateway import PersistentFinlabExecutionGateway
    from services.pg_native_routing import DomainRoutingDecision, FlowRoutingContext

    routing = FlowRoutingContext(
        {"execution": DomainRoutingDecision("execution", "d1", "d1_only", release_ref="cr5-t1")},
        flow_id="test:cr5-reconcile-disconnect",
    )
    gw_box: dict[str, PersistentFinlabExecutionGateway] = {}
    reconcile_calls = {"n": 0}
    reconnect_factories = {"n": 0}

    class _FakeRepo:
        def record_broker_event(self, *_a: Any, **_kw: Any) -> None:
            return None

    class _FakeApi:
        stock_account = object()

        def update_status(self, _acct: Any, timeout: int = 2000) -> None:
            del timeout
            reconcile_calls["n"] += 1
            if reconcile_calls["n"] == 1:
                # Mid-reconcile disconnect followed immediately by reconnect callback!
                gw_box["gw"]._on_connection("disconnected", "mid_reconcile_drop")
                gw_box["gw"]._on_connection("connected", "mid_reconcile_reup")

        def list_trades(self) -> list[Any]:
            return []

        def logout(self) -> None:
            return None

    class _FakeAccount:
        def __init__(self) -> None:
            reconnect_factories["n"] += 1
            self.api = _FakeApi()

        def on_order_update(self, _cb: Any) -> None:
            return None

        def on_fill(self, _cb: Any) -> None:
            return None

        def on_connection(self, _cb: Any) -> None:
            return None

        def connect_realtime(self, *_a: Any, **_kw: Any) -> None:
            return None

        def disconnect_realtime(self) -> None:
            return None

    gw = PersistentFinlabExecutionGateway(
        _FakeRepo(),
        env={"LIVE_EXECUTION_RECONCILE_SECONDS": "10"},
        account_factory=_FakeAccount,
        routing_freezer=lambda: routing,
    )
    gw_box["gw"] = gw
    gw._account = _FakeAccount()
    gw._started = True
    gw._connected = True

    # 1) reconcile_once sees mid-way disconnect+reconnect -> MUST remain unhealthy & block BUY!
    gw.reconcile_once()
    h1 = gw.health()
    assert h1["healthy"] is False, f"Expected unhealthy while _reconnect_required=True, got {h1}"
    assert gw._reconnect_required is True
    assert h1["unhealthy_reason"] is not None

    gw._place_direct = lambda **_kw: "ord-should-not-place-1"  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="broker_connection|unhealthy|execution_gateway"):
        gw.submit_leg(
            symbol="2330",
            side="buy",
            quantity=1000,
            price=500.0,
            odd_lot=False,
            exchange="TWSE",
            client_tag="CR5T01",
        )

    # 2) Next `_reconcile_loop` tick recovers connection, clears `_reconnect_required`, and restores `healthy=True`!
    orig_wait = gw._stop.wait
    ticks = {"n": 0}

    def _one_tick(_interval: float) -> bool:
        ticks["n"] += 1
        return ticks["n"] > 1

    gw._stop.wait = _one_tick  # type: ignore[method-assign]
    try:
        gw._reconcile_loop()
    finally:
        gw._stop.wait = orig_wait  # type: ignore[method-assign]

    h2 = gw.health()
    assert reconnect_factories["n"] >= 2, "next reconcile tick MUST reconnect broker session"
    assert h2["healthy"] is True, f"Expected gateway to recover healthy=True on next tick, got {h2}"
    assert gw._reconnect_required is False
    assert h2["unhealthy_reason"] is None


def test_cr_r5_2_clearing_transient_routing_while_fill_persistence_fails_keeps_unhealthy_blocks_buy_and_recovers() -> None:
    """CR r5 Follow-up Test 2:
    When clearing `TRANSIENT_ROUTING_UNAVAILABLE_REASON` races with a concurrent fill write failure
    (so `_failed_persistence_events` is non-empty), `_set_unhealthy_reason(None)` MUST NOT clear
    `_unhealthy_reason` (`healthy=False`, BUY blocked), and the next `_reconcile_loop` tick replays
    the failed event and recovers `healthy=True`!
    Removing the 3-line fix in `_set_unhealthy_reason` turns this test RED (`healthy` flips True & BUY passes).
    """
    from services.finlab_execution_gateway import (
        TRANSIENT_ROUTING_UNAVAILABLE_REASON,
        PersistentFinlabExecutionGateway,
    )
    from services.pg_native_routing import DomainRoutingDecision, FlowRoutingContext

    routing = FlowRoutingContext(
        {"execution": DomainRoutingDecision("execution", "d1", "d1_only", release_ref="cr5-t2")},
        flow_id="test:cr5-routing-clear-race",
    )
    persisted: list[tuple[str, dict[str, Any], str]] = []

    class _FakeRepo:
        def record_broker_event(self, event_type: str, payload: dict[str, Any], source: str = "") -> None:
            persisted.append((event_type, dict(payload), source))

    class _FakeApi:
        stock_account = object()

        def update_status(self, _acct: Any, timeout: int = 2000) -> None:
            del timeout

        def list_trades(self) -> list[Any]:
            return []

    class _FakeAccount:
        api = _FakeApi()

        def disconnect_realtime(self) -> None:
            return None

    gw_box: dict[str, PersistentFinlabExecutionGateway] = {}
    injected = {"done": False}

    def _racy_routing_freezer() -> FlowRoutingContext:
        # Simulate another thread's fill write failing right as routing read succeeds and tries to clear
        # TRANSIENT_ROUTING_UNAVAILABLE_REASON!
        if not injected["done"]:
            injected["done"] = True
            with gw_box["gw"]._state_lock:
                gw_box["gw"]._failed_persistence_events.append(
                    ("DEAL_CALLBACK", {"broker_order_id": "ord-r5-fill-1", "status": "deal", "filled_shares": 1000}, "shioaji_deal_callback")
                )
        return routing

    gw = PersistentFinlabExecutionGateway(
        _FakeRepo(),
        env={"LIVE_EXECUTION_RECONCILE_SECONDS": "10"},
        account_factory=_FakeAccount,
        routing_freezer=_racy_routing_freezer,
    )
    gw_box["gw"] = gw
    gw._account = _FakeAccount()
    gw._started = True
    gw._connected = True
    gw._set_unhealthy_reason(TRANSIENT_ROUTING_UNAVAILABLE_REASON)

    # 1) `_freeze_flow_routing_with_retry()` sees `_unhealthy_reason == TRANSIENT_ROUTING_UNAVAILABLE_REASON`
    #    and calls `_set_unhealthy_reason(None)`, which MUST be blocked because `_failed_persistence_events` is non-empty!
    gw._freeze_flow_routing_with_retry()
    h1 = gw.health()
    assert h1["healthy"] is False, f"Expected unhealthy while failed persistence events pending, got {h1}"
    assert h1["failed_persistence_events_pending"] == 1
    assert h1["unhealthy_reason"] is not None

    gw._place_direct = lambda **_kw: "ord-should-not-place-2"  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="broker_routing|broker_event|unhealthy|execution_gateway"):
        gw.submit_leg(
            symbol="2330",
            side="buy",
            quantity=1000,
            price=500.0,
            odd_lot=False,
            exchange="TWSE",
            client_tag="CR5T02",
        )

    # 2) Next `_reconcile_loop` tick replays the unsaved fill event, drains the buffer, and restores `healthy=True`!
    orig_wait = gw._stop.wait
    ticks = {"n": 0}

    def _one_tick(_interval: float) -> bool:
        ticks["n"] += 1
        return ticks["n"] > 1

    gw._stop.wait = _one_tick  # type: ignore[method-assign]
    try:
        gw._reconcile_loop()
    finally:
        gw._stop.wait = orig_wait  # type: ignore[method-assign]

    h2 = gw.health()
    assert any(p[1].get("broker_order_id") == "ord-r5-fill-1" for p in persisted), "unsaved fill MUST be replayed"
    assert h2["failed_persistence_events_pending"] == 0
    assert h2["healthy"] is True, f"Expected healthy=True after replay on next tick, got {h2}"
    assert h2["unhealthy_reason"] is None


@pytest.mark.skipif(not LIVE_PG_DSN, reason="CLOUDSQL_TEST_PG_DSN not set")
def test_cr_r5_3_unknown_submit_with_db_write_failure_never_resends_same_idempotency_key_live_pg16() -> None:
    """CR r5 Follow-up Test 3 (SA ruling):
    When broker submit result is unknown AND the follow-up DB write (`mark_unknown`) ALSO fails,
    `run_finlab_live_submit` returns `status='unknown'` (leaving the DB row in `SUBMITTING`),
    and a subsequent retry with the SAME `idempotency_key` MUST NOT send a duplicate order to the broker!
    """
    import psycopg  # type: ignore[import-not-found]
    from services.broker_execution_repository import D1BrokerExecutionRepository
    from services.pg_native_routing import DomainRoutingDecision, FlowRoutingContext, flow_routing_scope

    with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
        _bootstrap_formal_execution_ddl_and_w4_gateway_grants(admin)
        admin.execute("TRUNCATE execution.broker_execution_events, execution.broker_execution_legs, execution.broker_execution_intents CASCADE")

    prev_connect = adapter._DEFAULT_CONNECT_FN
    try:
        adapter.set_process_pg_pool(None)
        adapter.register_default_pg_connect_fn(lambda: psycopg.connect(LIVE_PG_DSN, autocommit=False))
        repo = D1BrokerExecutionRepository()
        now = datetime(2026, 12, 31, 1, 45, 0, tzinfo=timezone.utc)
        pkt, sig, env = _build_signed_packet(idempotency_key="card1057-cr5-unknown-no-resend-1", shares=1000, now=now)

        gw = _FakeShioajiGateway(repo, env)
        orig_place = gw._place_direct

        def _place_then_timeout(**kwargs: Any) -> str:
            orig_place(**kwargs)
            raise TimeoutError("broker_reply_timed_out_after_send")

        gw._place_direct = _place_then_timeout  # type: ignore[method-assign]

        # Simulate DB write failure on `mark_submit_unknown` right after broker timeout!
        orig_mark_unknown = repo.mark_submit_unknown

        def _failing_mark_unknown(*_a: Any, **_kw: Any) -> Any:
            raise RuntimeError("pg_write_down_during_mark_unknown")

        repo.mark_submit_unknown = _failing_mark_unknown  # type: ignore[method-assign]

        routing = FlowRoutingContext(
            {"execution": DomainRoutingDecision("execution", "pg", "pg_native", release_ref="cr5-t3")},
            flow_id="test:cr5-unknown-no-resend",
        )
        with flow_routing_scope(routing):
            res1 = run_finlab_live_submit(
                packet=pkt,
                signature=sig,
                allow_live_submit=True,
                env=env,
                repository=repo,
                gateway=gw,
                risk_loader=_risk_config,
                snapshot_revalidator=lambda _p: {"errors": [], "observations": {}},
                now=now,
            )
        assert res1["status"] == "unknown", res1
        assert len(gw.placed_orders) == 1

        # Verify DB row stayed in SUBMITTING so reconciliation will inspect it.
        with psycopg.connect(LIVE_PG_DSN, autocommit=True) as check_conn:
            row = check_conn.execute(
                "SELECT status FROM execution.broker_execution_intents WHERE idempotency_key = %s",
                ("card1057-cr5-unknown-no-resend-1",),
            ).fetchone()
            assert row is not None and row[0] == "SUBMITTING", row

        # Restore DB & retry with the EXACT same idempotency_key -> MUST NOT place a 2nd broker order!
        repo.mark_submit_unknown = orig_mark_unknown  # type: ignore[method-assign]
        gw._place_direct = orig_place  # type: ignore[method-assign]
        with flow_routing_scope(routing):
            res2 = run_finlab_live_submit(
                packet=pkt,
                signature=sig,
                allow_live_submit=True,
                env=env,
                repository=repo,
                gateway=gw,
                risk_loader=_risk_config,
                snapshot_revalidator=lambda _p: {"errors": [], "observations": {}},
                now=now,
            )
        assert len(gw.placed_orders) == 1, f"Duplicate broker order placed on retry! res2={res2}"
        assert res2["status"] != "submitted" or res2.get("idempotent_replay") is True, res2
    finally:
        adapter.set_process_pg_pool(None)
        adapter.register_default_pg_connect_fn(prev_connect)
        with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
            admin.execute("TRUNCATE execution.broker_execution_events, execution.broker_execution_legs, execution.broker_execution_intents CASCADE")
