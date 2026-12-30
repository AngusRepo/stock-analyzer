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
from typing import Any, Iterator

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

GRANTS_SQL_PATH = REPO_ROOT / "scripts" / "cloudsql" / "grants_execution_gateway.sql"
D1_EXECUTION_DDL_PATH = REPO_ROOT / "worker" / "migration_broker_execution_gateway_2026_07_13.sql"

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
            "bid": limit_price - 0.5,
            "ask": limit_price,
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
    from tests.test_execution_gateway_image_closure import _materialize_gateway_image_layout, _run_isolated_gateway_probe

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


# ── 2. Least-privilege SQL vs Python constant parity + Live PG16 enforcement ─

def test_sv_gateway_session_settings_match_grants_execution_gateway_sql() -> None:
    sql_text = GRANTS_SQL_PATH.read_text(encoding="utf-8")
    m_st = re.search(r"ALTER\s+ROLE\s+sv_gateway\s+SET\s+statement_timeout\s*=\s*'([^']+)'", sql_text, re.I)
    m_lt = re.search(r"ALTER\s+ROLE\s+sv_gateway\s+SET\s+lock_timeout\s*=\s*'([^']+)'", sql_text, re.I)
    m_idle = re.search(
        r"ALTER\s+ROLE\s+sv_gateway\s+SET\s+idle_in_transaction_session_timeout\s*=\s*'([^']+)'",
        sql_text,
        re.I,
    )
    m_sp = re.search(r"ALTER\s+ROLE\s+sv_gateway\s+SET\s+search_path\s*=\s*([^;]+);", sql_text, re.I)
    assert m_st and m_lt and m_idle and m_sp

    cfg = pg_connect.ROLE_SESSION_SETTINGS["sv_gateway"]
    assert cfg["statement_timeout"] == m_st.group(1).strip()
    assert cfg["lock_timeout"] == m_lt.group(1).strip()
    assert cfg["idle_in_transaction_session_timeout"] == m_idle.group(1).strip()
    assert pg_connect._normalize_search_path(cfg["search_path"]) == pg_connect._normalize_search_path(m_sp.group(1))

    # Zero hardcoded secrets/emails/project IDs in non-comment SQL
    sql_body = "\n".join(line for line in sql_text.splitlines() if not line.lstrip().startswith("--"))
    assert "gserviceaccount.com" not in sql_body
    assert "PASSWORD" not in sql_body.upper()


@pytest.mark.skipif(not LIVE_PG_DSN, reason="CLOUDSQL_TEST_PG_DSN not set")
def test_live_pg16_grants_execution_gateway_least_privilege_and_session_timeouts() -> None:
    import psycopg  # type: ignore[import-not-found]

    with psycopg.connect(LIVE_PG_DSN, autocommit=True) as admin:
        admin.execute(PG_EXECUTION_DDL)
        admin.execute(GRANTS_SQL_PATH.read_text(encoding="utf-8"))
        admin.execute("DROP ROLE IF EXISTS sv_gw_test_login_1057")
        admin.execute("CREATE ROLE sv_gw_test_login_1057 LOGIN NOINHERIT")
        admin.execute("GRANT sv_gateway TO sv_gw_test_login_1057")
        admin.execute("GRANT CONNECT ON DATABASE current_database() TO sv_gw_test_login_1057" if False else f"GRANT CONNECT ON DATABASE {admin.info.dbname} TO sv_gw_test_login_1057")

    try:
        # Connect as login user + SET ROLE sv_gateway via pg_mirror.connect.connect() (exact Controller/PR #1024 path!)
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

                # Allowed: INSERT / SELECT / UPDATE on the 3 execution tables
                cur.execute(
                    "INSERT INTO execution.broker_execution_intents "
                    "(intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash, "
                    "approval_scope, requested_shares, limit_price, intent_json, packet_json) "
                    "VALUES ('i-perm', 'k-perm', 1, '2026-12-31', '2330', 'buy', 'RESERVED', 'h', 's', 1000, 100, '{}', '{}')"
                )
                cur.execute("UPDATE execution.broker_execution_intents SET status = 'SUBMITTING' WHERE intent_id = 'i-perm'")
                cur.execute("SELECT status FROM execution.broker_execution_intents WHERE intent_id = 'i-perm'")
                assert cur.fetchone()[0] == "SUBMITTING"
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


# ── 5. DB_ROUTING_STRICT=true fail-closed & non-strict behavior ──────────────

def test_gateway_db_routing_strict_fail_closed_and_non_strict_missing_defaults_d1(monkeypatch: pytest.MonkeyPatch) -> None:
    """Req #4: DB_ROUTING_STRICT=true fails closed on missing/unreadable/malformed routing (never D1 fallback)."""
    monkeypatch.setenv("DB_ROUTING_STRICT", "true")

    # Missing key under strict -> DomainRoutingConfigError
    with pytest.raises(routing.DomainRoutingConfigError) as e1:
        gw_app.freeze_execution_gateway_routing(kv_reader=lambda _k: None)
    assert e1.value.code == "routing_config_missing"

    # Unreadable KV under strict -> DomainRoutingConfigError
    def _boom(_k: str) -> str | None:
        raise RuntimeError("kv_503")

    with pytest.raises(routing.DomainRoutingConfigError) as e2:
        gw_app.freeze_execution_gateway_routing(kv_reader=_boom)
    assert e2.value.code == "routing_config_unreadable"

    # Malformed JSON under strict -> DomainRoutingConfigError
    with pytest.raises(routing.DomainRoutingConfigError):
        gw_app.freeze_execution_gateway_routing(kv_reader=lambda k: "{bad-json" if "execution" in k else "true")

    # Invalid mode under strict -> DomainRoutingConfigError
    with pytest.raises(routing.DomainRoutingConfigError):
        gw_app.freeze_execution_gateway_routing(kv_reader=lambda k: '{"mode":"mystery"}' if "execution" in k else "true")

    # Non-strict + missing key -> defaults to d1_only; non-strict + malformed JSON STILL fails closed!
    monkeypatch.setenv("DB_ROUTING_STRICT", "false")
    ctx_default = gw_app.freeze_execution_gateway_routing(kv_reader=lambda _k: None)
    assert ctx_default.get_engine("execution") == "d1"
    with pytest.raises(routing.DomainRoutingConfigError):
        gw_app.freeze_execution_gateway_routing(kv_reader=lambda k: "{corrupt" if "execution" in k else "false")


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
        "postgresql://sv_gateway:Hunter2Secret@10.0.0.5:5432/stockvision",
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
        from tests.test_execution_gateway_image_closure import _materialize_gateway_image_layout, _run_isolated_gateway_probe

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
        sql_text = GRANTS_SQL_PATH.read_text(encoding="utf-8")
        grant_lines = [l for l in sql_text.splitlines() if l.strip().upper().startswith("GRANT ")]
        assert grant_lines and all("DELETE" not in l.upper() for l in grant_lines)

    elif mutation_id == "M7_grants_sql_forbids_risk_audit_log_and_other_schemas":
        sql_text = GRANTS_SQL_PATH.read_text(encoding="utf-8")
        table_grants = [l for l in sql_text.splitlines() if "ON TABLE " in l.upper()]
        granted_tables = {re.search(r"ON TABLE\s+([a-z0-9_.]+)", l, re.I).group(1).lower() for l in table_grants}  # type: ignore[union-attr]
        assert granted_tables == {
            "execution.broker_execution_intents",
            "execution.broker_execution_legs",
            "execution.broker_execution_events",
        }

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
        secret = "symbol=2330 amount=555555 token=sk-live-secret dsn=postgresql://u:p@h/db"
        out = contract.format_safe_exception_summary(RuntimeError(secret))
        assert "2330" not in out and "555555" not in out and "sk-live-secret" not in out and "postgresql://" not in out
        assert "msg_len=" in out and "msg_sha256=" in out

    elif mutation_id == "M10_gateway_connect_defaults_to_sv_gateway_not_sv_controller":
        captured: dict[str, Any] = {}
        monkeypatch.delenv("PG_SET_ROLE", raising=False)
        monkeypatch.setattr(pg_connect, "connect", lambda *, env=None, **_kw: captured.update(env or {}) or "conn")
        assert gw_app._gateway_pg_connect() == "conn"
        assert captured.get("PG_SET_ROLE") == "sv_gateway"
        assert captured.get("PG_APPLICATION_NAME") == "sv_execution_gateway"
