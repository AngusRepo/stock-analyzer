"""Card #1021 live PostgreSQL 16 parity tests (sv_test_1021, LC_COLLATE=C).

Verifies against a REAL PG16 server:
  1. Same 20-trading-day fixture loaded into BOTH SQLite/D1 and PG16 (`paper`, `ops`,
     `execution` schemas) -> `r4_gate_collect.py` produces 100% item-for-item identical
     output (differing ONLY in `data_source` / `domain_sources`: "d1" vs "cloudsql").
  2. When routed to PG -> ZERO D1 queries executed.
  3. Mixed-domain live cutover (`paper=cloudsql`, `ops=d1`, `execution=cloudsql`) ->
     100% item-for-item parity with zero cross-routing leakage.
  4. Routing unreadable OR PG disconnected -> day recorded as `not_received` ("沒有收到"),
     NEVER pass (`r4_gate_check.evaluate` -> FAIL), ZERO D1 fallback queries.
  5. Live PG16 `SET TRANSACTION READ ONLY` rejects mutations at the database layer.
  6. Pre-cutover `12/24-1/8` D1 records preserved verbatim untouched when collecting
     `1/11+` from live PG16 (zero recalculation, zero D1 queries).
  7. `trial_preflight_check.py` live PG16 vs SQLite/D1 parity (0 D1 queries on PG,
     fail-closed `not_received` on PG disconnect).
"""
from __future__ import annotations

import copy
import hashlib
import importlib.util
import json
import os
import re
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
_TEST_DB_RE = re.compile(r"^sv_test_[a-z0-9_]+$")
_CI_TRUTHY = frozenset({"1", "true", "yes", "on"})


def _is_ci_env() -> bool:
    return str(os.environ.get("CI") or "").strip().lower() in _CI_TRUTHY


def _require_live_pg_dsn() -> str:
    dsn = (os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
    if not dsn:
        if _is_ci_env():
            pytest.fail(
                "CLOUDSQL_TEST_PG_DSN is required when CI=true (fail-closed guard: "
                "live PG16 parity tests must never silently skip in CI)"
            )
        pytest.skip("CLOUDSQL_TEST_PG_DSN not set (local non-CI run)")
    return dsn


def _load_tool(name: str):
    path = ROOT / "tools" / "live" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


live_db = _load_tool("live_db_reader")
collect = _load_tool("r4_gate_collect")
gate = collect.gate
preflight = _load_tool("trial_preflight_check")

DRAFT = json.loads((ROOT / "docs" / "live" / "r4_gate_policy_v2.json").read_text(encoding="utf-8"))
START = "2026-12-24"
OFFICIAL_CLOSURES = ("2026-12-25", "2027-01-01")  # Constitution Day + New Year's Day -> exact 20 trading days 12/24..01/22
PRE_CUTOVER_END = "2027-01-08"
AS_OF = "2027-01-22"  # Full 20 trading days: 2026-12-24 .. 2027-01-22
PREVIOUS = "2026-12-23"
NOW = datetime(2027, 1, 22, 13, 0, tzinfo=timezone.utc)  # 21:00 TW
POLICY = {
    **copy.deepcopy(DRAFT),
    "status": "frozen",
    "paper": {**DRAFT["paper"], "count_floor": START},
    "calendar": {**DRAFT["calendar"], "official_closures": list(OFFICIAL_CLOSURES)},
}
WINDOW = gate.trading_days(START, AS_OF, set(OFFICIAL_CLOSURES))
assert len(WINDOW) == 20, f"Expected 20 trading days, got {len(WINDOW)}"

L3 = {"artifact_id": "r33-pg16", "cohort_id": "c1", "payload_checksum": "p" * 8, "base_artifact_set_checksum": "b" * 8}
POLICY_ID = "e" * 64
COMMIT_1 = "1" * 40
RELEASE = {
    "effective_from": "2026-12-20",
    "grant_key": "ml:active8:paper_runtime_approval:v1:slice-a",
    "execution_owner_version": "native-v7",
    "manifest_commit": COMMIT_1,
    "authorization": "Wei 2026-12-20 AQ: go on slice-a",
    "source_ref": "git:11111111",
}
SLICE_A_ID = {
    "grant_key": RELEASE["grant_key"],
    "execution_owner_version": RELEASE["execution_owner_version"],
    "l3_identity": gate.sha256_of(L3),
    "allocator_identity": POLICY_ID,
}
SLICE_A = {
    "first_paper_day": START,
    "identity": dict(SLICE_A_ID),
    "evidence_ref": "receipt#slice-a",
}

SQLITE_DDL = {
    "paper": """
CREATE TABLE l4_portfolio_plans_v1 (plan_id TEXT PRIMARY KEY, account_id INTEGER, signal_date TEXT,
  policy_identity TEXT, activated INTEGER, payload_json TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE pending_buy_runs (id INTEGER PRIMARY KEY, trade_date TEXT, status TEXT);
CREATE TABLE pending_buy_items (id INTEGER PRIMARY KEY, run_id INTEGER, symbol TEXT, created_at TEXT);
CREATE TABLE paper_execution_events (id INTEGER PRIMARY KEY AUTOINCREMENT, account_id INTEGER, trade_date TEXT,
  event_type TEXT, status TEXT, reason TEXT, detail_json TEXT);
CREATE TABLE paper_daily_snapshots (account_id INTEGER, date TEXT, total_value REAL, benchmark_value REAL,
  twii_value REAL);
CREATE TABLE paper_orders (id INTEGER PRIMARY KEY, account_id INTEGER, side TEXT, shares INTEGER, price REAL,
  commission REAL, tax REAL, created_at TEXT);
""",
    "ops": """
CREATE TABLE pipeline_stage_runs (business_date TEXT, stage TEXT, last_error TEXT);
CREATE TABLE scheduler_execution_tickets_v1 (ticket_id TEXT PRIMARY KEY, scheduler_job_id TEXT, business_date TEXT,
  ticket_kind TEXT, status TEXT, last_error TEXT, updated_at TEXT);
CREATE TABLE ops_chain_stage_state_v1 (business_date TEXT NOT NULL, chain_id TEXT NOT NULL, stage_id TEXT NOT NULL,
  status TEXT NOT NULL, PRIMARY KEY (business_date, chain_id, stage_id));
""",
    "execution": """
CREATE TABLE live_account_observations_v1 (account_scope TEXT, request_id TEXT, observed_at TEXT, sha256 TEXT,
  payload_json TEXT);
CREATE TABLE live_submission_control_v1 (
  sequence INTEGER PRIMARY KEY, action TEXT, request_id TEXT, actor TEXT, reason TEXT,
  approval_scope TEXT, approval_expires_at TEXT, gate_receipt_sha256 TEXT,
  created_at TEXT, previous_sha256 TEXT, row_sha256 TEXT
);
CREATE TABLE live_daily_snapshots_v1 (id INTEGER PRIMARY KEY);
CREATE TABLE live_cash_flows_v1 (id INTEGER PRIMARY KEY);
CREATE TABLE live_intake_orders_v1 (id INTEGER PRIMARY KEY);
CREATE TABLE live_intake_alert_state_v1 (id INTEGER PRIMARY KEY);
CREATE TABLE live_intake_lease_v1 (id INTEGER PRIMARY KEY);
CREATE TABLE broker_execution_intents (id INTEGER PRIMARY KEY, symbol TEXT, side TEXT);
CREATE INDEX idx_broker_execution_intents_symbol_side ON broker_execution_intents(symbol, side);
""",
}

PG_DDL = """
DROP SCHEMA IF EXISTS paper CASCADE;
DROP SCHEMA IF EXISTS ops CASCADE;
DROP SCHEMA IF EXISTS execution CASCADE;
CREATE SCHEMA paper;
CREATE SCHEMA ops;
CREATE SCHEMA execution;

CREATE TABLE paper.l4_portfolio_plans_v1 (
  plan_id TEXT PRIMARY KEY, account_id BIGINT, signal_date TEXT,
  policy_identity TEXT, activated BIGINT, payload_json TEXT,
  created_at TEXT DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
);
CREATE TABLE paper.pending_buy_runs (id BIGINT PRIMARY KEY, trade_date TEXT, status TEXT);
CREATE TABLE paper.pending_buy_items (id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, run_id BIGINT, symbol TEXT, created_at TEXT);
CREATE TABLE paper.paper_execution_events (
  id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, account_id BIGINT, trade_date TEXT,
  event_type TEXT, status TEXT, reason TEXT, detail_json TEXT
);
CREATE TABLE paper.paper_daily_snapshots (
  account_id BIGINT, date TEXT, total_value DOUBLE PRECISION,
  benchmark_value DOUBLE PRECISION, twii_value DOUBLE PRECISION
);
CREATE TABLE paper.paper_orders (
  id BIGINT PRIMARY KEY, account_id BIGINT, side TEXT, shares BIGINT,
  price DOUBLE PRECISION, commission DOUBLE PRECISION, tax DOUBLE PRECISION, created_at TEXT
);

CREATE TABLE ops.pipeline_stage_runs (business_date TEXT, stage TEXT, last_error TEXT);
CREATE TABLE ops.scheduler_execution_tickets_v1 (
  ticket_id TEXT PRIMARY KEY, scheduler_job_id TEXT, business_date TEXT,
  ticket_kind TEXT, status TEXT, last_error TEXT, updated_at TEXT
);
CREATE TABLE ops.ops_chain_stage_state_v1 (
  business_date TEXT NOT NULL, chain_id TEXT NOT NULL, stage_id TEXT NOT NULL,
  status TEXT NOT NULL, PRIMARY KEY (business_date, chain_id, stage_id)
);

CREATE TABLE execution.live_account_observations_v1 (
  account_scope TEXT, request_id TEXT, observed_at TEXT, sha256 TEXT, payload_json TEXT
);
CREATE TABLE execution.live_submission_control_v1 (
  sequence BIGINT PRIMARY KEY, action TEXT, request_id TEXT, actor TEXT, reason TEXT,
  approval_scope TEXT, approval_expires_at TEXT, gate_receipt_sha256 TEXT,
  created_at TEXT, previous_sha256 TEXT, row_sha256 TEXT
);
CREATE TABLE execution.live_daily_snapshots_v1 (id BIGINT PRIMARY KEY);
CREATE TABLE execution.live_cash_flows_v1 (id BIGINT PRIMARY KEY);
CREATE TABLE execution.live_intake_orders_v1 (id BIGINT PRIMARY KEY);
CREATE TABLE execution.live_intake_alert_state_v1 (id BIGINT PRIMARY KEY);
CREATE TABLE execution.live_intake_lease_v1 (id BIGINT PRIMARY KEY);
CREATE TABLE execution.broker_execution_intents (id BIGINT PRIMARY KEY, symbol TEXT, side TEXT);
CREATE INDEX idx_broker_execution_intents_symbol_side ON execution.broker_execution_intents(symbol, side);
"""


def _canonical_obs(val: dict[str, Any]) -> str:
    return json.dumps(val, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _make_obs(scope_hex: str, request_id: str, observed_at: str) -> dict[str, Any]:
    payload = {
        "schema_version": "live-account-observation-v1",
        "account_scope": f"live:sinopac:{scope_hex}",
        "request_id": request_id,
        "observed_at": observed_at,
        "positions": [],
    }
    return {**payload, "sha256": hashlib.sha256(_canonical_obs(payload).encode()).hexdigest()}


def _manual() -> dict[str, Any]:
    return {
        "slice_a_identity": copy.deepcopy(SLICE_A),
        "release_timeline": [copy.deepcopy(RELEASE)],
        "d12_replay_receipts": [],
        "net_excess_benchmark": "benchmark_value",
        "allocator_decisions": {
            "R13": {"decided_by": "wei", "decided_at": START, "receipt_ref": "DEC#1"},
            "NEW-L08": {"decided_by": "wei", "decided_at": START, "receipt_ref": "DEC#2"},
        },
        "live_tests": {
            "release_sha": COMMIT_1,
            "results": {k: {"status": "pass", "release_sha": COMMIT_1} for k in POLICY["live_tests_required"]},
            "T8": {"wei_receipt_sha256": "8" * 64},
            "T9": {"receipt_sha256": "9" * 64, "orders_submitted": 0, "gateway_submit_flag": "0"},
        },
        "slippage_band": {"artifact_sha256": "c" * 64},
    }


def _seed_identical_fixture(pg_dsn: str) -> tuple[dict[str, sqlite3.Connection], dict[str, Any]]:
    """Seed the EXACT same 20-day dataset (incl. edge cases) into both SQLite and live PG16."""
    import psycopg

    dbs = {dom: sqlite3.connect(":memory:") for dom in SQLITE_DDL}
    for dom, ddl in SQLITE_DDL.items():
        dbs[dom].row_factory = sqlite3.Row
        dbs[dom].executescript(ddl)

    with psycopg.connect(pg_dsn, connect_timeout=5) as pg_conn:
        with pg_conn.cursor() as cur:
            cur.execute("SELECT current_database(), datcollate FROM pg_database WHERE datname = current_database()")
            dbname, collate = cur.fetchone()
            assert _TEST_DB_RE.fullmatch(dbname), f"Refusing non-test DB: {dbname}"
            assert collate == "C", f"Expected LC_COLLATE=C, got {collate}"
            cur.execute("SELECT marker_key FROM public._sv_parity_test_db_marker LIMIT 1")
            assert cur.fetchone() is not None, "Missing public._sv_parity_test_db_marker"
            cur.execute(PG_DDL)

            def both(dom: str, sqlite_sql: str, pg_sql: str, params: list[Any]) -> None:
                dbs[dom].execute(sqlite_sql, params)
                cur.execute(pg_sql, params)

            sessions = [PREVIOUS, *WINDOW]
            nav = 1_000_000.0
            for i, day in enumerate(sessions):
                both(
                    "paper",
                    "INSERT INTO paper_daily_snapshots VALUES (1,?,?,?,?)",
                    "INSERT INTO paper.paper_daily_snapshots VALUES (1,%s,%s,%s,%s)",
                    [day, nav, 100.0 + i * 0.1, 20000.0 + i],
                )
                nav *= 1.0025
                if day == PREVIOUS:
                    continue
                both(
                    "paper",
                    "INSERT INTO l4_portfolio_plans_v1 (plan_id,account_id,signal_date,policy_identity,activated,payload_json,created_at) VALUES (?,1,?,?,1,?,?)",
                    "INSERT INTO paper.l4_portfolio_plans_v1 (plan_id,account_id,signal_date,policy_identity,activated,payload_json,created_at) VALUES (%s,1,%s,%s,1,%s,%s)",
                    [f"plan-{day}", sessions[i - 1], POLICY_ID, json.dumps({"l3_identity": L3}), f"{day} 00:05:00"],
                )
                both(
                    "paper",
                    "INSERT INTO paper_execution_events (account_id,trade_date,event_type,status,reason,detail_json) VALUES (1,?,'snapshot_audit','verified','dated_marks_complete',?)",
                    "INSERT INTO paper.paper_execution_events (account_id,trade_date,event_type,status,reason,detail_json) VALUES (1,%s,'snapshot_audit','verified','dated_marks_complete',%s)",
                    [day, json.dumps({
                        "positions": {"2330": 1000},
                        "mark_evidence": {"2330": {"price": 1000, "price_date": day, "quote_time": f"{day}T05:30:00Z"}},
                    })],
                )
                if day == WINDOW[2]:
                    # Trade on day 2 to exercise paper_orders turnover & cost math
                    both(
                        "paper",
                        "INSERT INTO paper_orders VALUES (101,1,'buy',100,500.0,71.25,0.0,?)",
                        "INSERT INTO paper.paper_orders VALUES (101,1,'buy',100,500.0,71.25,0.0,%s)",
                        [f"{day} 01:15:00"],
                    )
                if day == WINDOW[3]:
                    # Superseded + ready pending_buy_runs around 08:45 TW (00:45 UTC)
                    both("paper", "INSERT INTO pending_buy_runs VALUES (1,?,'ready')", "INSERT INTO paper.pending_buy_runs VALUES (1,%s,'ready')", [day])
                    both("paper", "INSERT INTO pending_buy_runs VALUES (2,?,'superseded')", "INSERT INTO paper.pending_buy_runs VALUES (2,%s,'superseded')", [day])
                    both("paper", "INSERT INTO pending_buy_items (run_id,symbol,created_at) VALUES (2,'2330',?)", "INSERT INTO paper.pending_buy_items (run_id,symbol,created_at) VALUES (2,'2330',%s)", [f"{day} 00:44:59"])
                    both("paper", "INSERT INTO pending_buy_items (run_id,symbol,created_at) VALUES (1,'2330',?)", "INSERT INTO paper.pending_buy_items (run_id,symbol,created_at) VALUES (1,'2330',%s)", [f"{day} 05:21:00"])
                    both("paper", "INSERT INTO pending_buy_items (run_id,symbol,created_at) VALUES (1,'2317',?)", "INSERT INTO paper.pending_buy_items (run_id,symbol,created_at) VALUES (1,'2317',%s)", [f"{day} 00:45:01"])
                if day == WINDOW[4]:
                    # Mixed-case scope marker in pipeline_stage_runs to verify PG ILIKE == SQLite LIKE
                    both(
                        "ops",
                        "INSERT INTO pipeline_stage_runs VALUES (?,'verify_v2','MixedCase Clock_Regression detected')",
                        "INSERT INTO ops.pipeline_stage_runs VALUES (%s,'verify_v2','MixedCase Clock_Regression detected')",
                        [day],
                    )
                if day == AS_OF:
                    # as_of has in-progress root -> triggers same_evening_stages inspection!
                    both(
                        "ops",
                        "INSERT INTO scheduler_execution_tickets_v1 VALUES (?,'evening-chain',?,'physical_root','running',NULL,?)",
                        "INSERT INTO ops.scheduler_execution_tickets_v1 VALUES (%s,'evening-chain',%s,'physical_root','running',NULL,%s)",
                        [f"root-{day}", day, f"{day} 12:30:00"],
                    )
                    for stage in collect.SAME_EVENING_REQUIRED_STAGES:
                        chain_id = "intraday_guard" if stage == "daily-snapshot" else "daily_readiness"
                        both(
                            "ops",
                            "INSERT INTO ops_chain_stage_state_v1 VALUES (?,?,?,'success')",
                            "INSERT INTO ops.ops_chain_stage_state_v1 VALUES (%s,%s,%s,'success')",
                            [day, chain_id, stage],
                        )
                    both(
                        "ops",
                        "INSERT INTO ops_chain_stage_state_v1 VALUES (?,'daily_readiness','pipeline','pending')",
                        "INSERT INTO ops.ops_chain_stage_state_v1 VALUES (%s,'daily_readiness','pipeline','pending')",
                        [day],
                    )
                else:
                    both(
                        "ops",
                        "INSERT INTO scheduler_execution_tickets_v1 VALUES (?,'evening-chain',?,'physical_root','success',NULL,?)",
                        "INSERT INTO ops.scheduler_execution_tickets_v1 VALUES (%s,'evening-chain',%s,'physical_root','success',NULL,%s)",
                        [f"root-{day}", day, f"{day} 14:00:00"],
                    )

            # Two scopes in live_account_observations_v1 to exercise MIN(account_scope) range scan with LC_COLLATE=C
            obs1 = _make_obs("1" * 64, "req-old", "2027-01-21T05:00:00+00:00")
            obs2 = _make_obs("f" * 64, "req-latest", "2027-01-22T05:00:00+00:00")
            for obs in (obs1, obs2):
                both(
                    "execution",
                    "INSERT INTO live_account_observations_v1 VALUES (?,?,?,?,?)",
                    "INSERT INTO execution.live_account_observations_v1 VALUES (%s,%s,%s,%s,%s)",
                    [obs["account_scope"], obs["request_id"], obs["observed_at"], obs["sha256"], json.dumps(obs)],
                )

            both(
                "execution",
                "INSERT INTO live_submission_control_v1 VALUES (1,'pause','initial_seed','migration:0005','live_closed',NULL,NULL,NULL,'1970-01-01T00:00:00+00:00',?,?)",
                "INSERT INTO execution.live_submission_control_v1 VALUES (1,'pause','initial_seed','migration:0005','live_closed',NULL,NULL,NULL,'1970-01-01T00:00:00+00:00',%s,%s)",
                ["0" * 64, "e68bdd3b291c7771b50e3e2c9892002d0ef4fb98c9c69f1b67b012a90e1ec9dd"],
            )
        pg_conn.commit()

    kv = {
        **{f"holiday:{h}": "1" for h in OFFICIAL_CLOSURES},
        "trading:config": json.dumps({"fees": {"commission": 0.001425, "tax": 0.003, "minCommission": 20}}),
        "trading:live_config": json.dumps({
            "mode": "paper",
            "pause": {"enabled": False},
            "capital_source": "broker_nav_authoritative_marks",
        }),
    }
    return dbs, kv


def _d1_factory(dbs: dict[str, sqlite3.Connection]):
    def factory(domain: str):
        def _q(sql: str, params: list[Any], timeout: float) -> list[dict[str, Any]]:
            return [dict(r) for r in dbs[domain].execute(sql, params).fetchall()]
        return _q
    return factory


def _strip_provenance(ev: dict[str, Any]) -> dict[str, Any]:
    """Remove ONLY the data_source / domain_sources / routing_decisions provenance labels to verify 100% payload parity."""
    cleaned = copy.deepcopy(ev)
    cleaned.pop("data_source", None)
    cleaned.pop("domain_sources", None)
    for row in cleaned.get("paper_days", []):
        row.pop("data_source", None)
        row.pop("domain_sources", None)
    for row in cleaned.get("net_excess_days", []):
        row.pop("data_source", None)
    col = cleaned.get("collector", {})
    col.pop("data_source", None)
    col.pop("domain_sources", None)
    col.pop("routing_decisions", None)
    col.pop("day_data_sources", None)
    return cleaned


def _collect_with(reader, kv_get, *, now=NOW, prior_evidence=None):
    return collect.Collector(
        policy=POLICY,
        manual=_manual(),
        query=reader,
        kv_get=kv_get,
        now=now,
        read_manifest=lambda c: {
            "runtime_admission": RELEASE["grant_key"],
            "execution_owner_version": RELEASE["execution_owner_version"],
            "authorization": RELEASE["authorization"],
        },
        read_merged_at=lambda c: "2026-12-19T18:00:00+08:00",
        prior_evidence=prior_evidence,
    ).collect()


def test_live_pg16_vs_d1_item_for_item_parity_and_zero_d1_queries():
    dsn = _require_live_pg_dsn()
    import psycopg

    dbs, base_kv = _seed_identical_fixture(dsn)
    pg_connect = lambda: psycopg.connect(dsn, connect_timeout=5)

    # 1. Run with all 3 domains on D1
    kv_d1 = {**base_kv, **{f"db:routing:v1:{d}": json.dumps({"mode": "d1_only"}) for d in collect.COLLECTOR_DOMAINS}}
    r_d1 = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=kv_d1.get,
        d1_query_factory=_d1_factory(dbs),
        pg_connect_fn=pg_connect,
    )
    ev_d1 = _collect_with(r_d1, kv_d1.get)
    r_d1.close()

    # 2. Run with all 3 domains on real PG16
    kv_pg = {**base_kv, **{f"db:routing:v1:{d}": json.dumps({"mode": "pg_native"}) for d in collect.COLLECTOR_DOMAINS}}
    r_pg = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=kv_pg.get,
        d1_query_factory=_d1_factory(dbs),
        pg_connect_fn=pg_connect,
    )
    ev_pg = _collect_with(r_pg, kv_pg.get)
    r_pg.close()

    # Provenance labels differ as expected
    assert ev_d1["data_source"] == "d1"
    assert ev_pg["data_source"] == "cloudsql"
    assert ev_d1["domain_sources"] == {"paper": "d1", "ops": "d1", "execution": "d1"}
    assert ev_pg["domain_sources"] == {"paper": "cloudsql", "ops": "cloudsql", "execution": "cloudsql"}

    # ZERO D1 queries when routed to PG!
    assert r_pg.total_d1_queries == 0
    assert r_pg.total_pg_queries > 0
    assert r_d1.total_pg_queries == 0
    assert r_d1.total_d1_queries > 0

    # 100% ITEM-FOR-ITEM IDENTICAL output across all 20 days, edge cases, same_evening_stages & account_observation!
    assert _strip_provenance(ev_pg) == _strip_provenance(ev_d1)
    assert len(ev_pg["paper_days"]) == 20
    assert ev_pg["paper_days"][3]["health"]["pending_buys_after_0845"] == 1
    assert ev_pg["paper_days"][4]["health"]["paper_execution_scope_violation"] == 1
    assert ev_pg["collector"]["evening_chain_basis"]["basis"] == "same_evening_stages"
    assert ev_pg["collector"]["evening_chain_basis"]["incomplete"] == 0
    assert ev_pg["account_observation"]["request_id"] == "req-latest"

    # 3. Mixed-domain cutover (paper=cloudsql, ops=d1, execution=cloudsql) -> 100% parity too!
    kv_mix = {
        **base_kv,
        "db:routing:v1:paper": json.dumps({"mode": "pg_native"}),
        "db:routing:v1:ops": json.dumps({"mode": "d1_only"}),
        "db:routing:v1:execution": json.dumps({"mode": "pg_native"}),
    }
    r_mix = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=kv_mix.get,
        d1_query_factory=_d1_factory(dbs),
        pg_connect_fn=pg_connect,
    )
    ev_mix = _collect_with(r_mix, kv_mix.get)
    r_mix.close()
    assert ev_mix["data_source"] == "mixed"
    assert r_mix.d1_query_count_by_domain["paper"] == 0
    assert r_mix.d1_query_count_by_domain["execution"] == 0
    assert r_mix.pg_query_count_by_domain["ops"] == 0
    assert _strip_provenance(ev_mix) == _strip_provenance(ev_d1)


def test_live_pg16_disconnect_and_unreadable_kv_mark_not_received_zero_d1_fallback():
    dsn = _require_live_pg_dsn()
    import psycopg

    dbs, base_kv = _seed_identical_fixture(dsn)

    # 1. PG disconnected (unreachable localhost port)
    kv_pg = {**base_kv, **{f"db:routing:v1:{d}": json.dumps({"mode": "pg_native"}) for d in collect.COLLECTOR_DOMAINS}}
    r_down = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=kv_pg.get,
        d1_query_factory=_d1_factory(dbs),
        pg_connect_fn=lambda: psycopg.connect("postgresql://postgres@127.0.0.1:1/sv_test_1021", connect_timeout=1),
    )
    ev_down = _collect_with(r_down, kv_pg.get)
    r_down.close()
    assert r_down.total_d1_queries == 0
    assert ev_down["collection_status"] == "not_received"
    assert AS_OF not in {r["date"] for r in ev_down["paper_days"]}
    nr = {r["date"]: r for r in ev_down["not_received_days"]}
    assert AS_OF in nr and nr[AS_OF]["status"] == "not_received" and nr[AS_OF]["label"] == "沒有收到"
    assert gate.evaluate(POLICY, ev_down, NOW, gate.sha256_of(POLICY))["overall"] == "FAIL"

    # 2. KV routing unreadable while live PG16 is healthy -> 0 D1 queries & 0 PG queries on broken domain
    def _failing_kv(key: str):
        if key == "db:routing:v1:ops":
            raise RuntimeError("kv_unavailable")
        return kv_pg.get(key)

    r_kv_err = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=_failing_kv,
        d1_query_factory=_d1_factory(dbs),
        pg_connect_fn=lambda: psycopg.connect(dsn, connect_timeout=5),
    )
    ev_kv_err = _collect_with(r_kv_err, _failing_kv)
    r_kv_err.close()
    assert r_kv_err.total_d1_queries == 0
    assert r_kv_err.pg_query_count_by_domain["ops"] == 0
    assert ev_kv_err["collection_status"] == "not_received"
    assert AS_OF not in {r["date"] for r in ev_kv_err["paper_days"]}
    assert gate.evaluate(POLICY, ev_kv_err, NOW, gate.sha256_of(POLICY))["overall"] == "FAIL"


def test_live_pg16_enforces_read_only_transaction():
    dsn = _require_live_pg_dsn()
    import psycopg

    dbs, base_kv = _seed_identical_fixture(dsn)
    kv_pg = {**base_kv, "db:routing:v1:paper": json.dumps({"mode": "pg_native"})}
    reader = live_db.RoutedReadOnlyDbReader(
        ("paper",),
        kv_get=kv_pg.get,
        d1_query_factory=_d1_factory(dbs),
        pg_connect_fn=lambda: psycopg.connect(dsn, connect_timeout=5),
    )
    try:
        with pytest.raises(RuntimeError, match="read_only"):
            reader.query("paper", "DELETE FROM paper_orders", [])
        # Also verify PG's own `SET TRANSACTION READ ONLY` inside reader._query_pg rejects
        # state-mutating SELECT calls (e.g. nextval) with SQLSTATE 25006 (read_only_sql_transaction).
        with pytest.raises(live_db.DomainReadUnavailableError) as exc_info:
            reader._query_pg(
                "paper",
                "SELECT 1",
                (),
                pg_sql="SELECT nextval(pg_get_serial_sequence('paper.paper_execution_events', 'id'))",
            )
        assert exc_info.value.reason == "pg_unavailable:pg_25006"
        # Direct proof: PG rejects DML inside SET TRANSACTION READ ONLY with SQLSTATE 25006
        with psycopg.connect(dsn, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute("SET TRANSACTION READ ONLY")
                with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
                    cur.execute("DELETE FROM paper.paper_orders")
            conn.rollback()
    finally:
        reader.close()


def test_live_pg16_preserves_pre_cutover_records_untouched():
    dsn = _require_live_pg_dsn()
    import psycopg

    dbs, base_kv = _seed_identical_fixture(dsn)
    pg_connect = lambda: psycopg.connect(dsn, connect_timeout=5)

    # 1. Collect pre-cutover 12/24..01/08 from D1
    pre_now = datetime(2027, 1, 8, 13, 0, tzinfo=timezone.utc)
    kv_d1 = {**base_kv, **{f"db:routing:v1:{d}": json.dumps({"mode": "d1_only"}) for d in collect.COLLECTOR_DOMAINS}}
    r_pre = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=kv_d1.get,
        d1_query_factory=_d1_factory(dbs),
        pg_connect_fn=pg_connect,
    )
    prior_ev = _collect_with(r_pre, kv_d1.get, now=pre_now)
    r_pre.close()
    assert prior_ev["as_of"] == PRE_CUTOVER_END
    assert prior_ev["data_source"] == "d1"

    # 2. Tamper pre-cutover rows in PG16 to prove they are NEVER recalculated!
    with psycopg.connect(dsn, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE paper.paper_daily_snapshots SET total_value = 123456789.0 WHERE date < %s", [PRE_CUTOVER_END])
            cur.execute("UPDATE ops.scheduler_execution_tickets_v1 SET status = 'error' WHERE business_date <= %s", [PRE_CUTOVER_END])
        conn.commit()

    # 3. Cut over to PG16 and collect through 01/22 preserving <= 01/08
    kv_pg = {**base_kv, **{f"db:routing:v1:{d}": json.dumps({"mode": "pg_native"}) for d in collect.COLLECTOR_DOMAINS}}
    r_post = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=kv_pg.get,
        d1_query_factory=_d1_factory(dbs),
        pg_connect_fn=pg_connect,
    )
    post_ev = _collect_with(r_post, kv_pg.get, now=NOW, prior_evidence=prior_ev)
    r_post.close()

    assert r_post.total_d1_queries == 0
    assert r_post.total_pg_queries > 0
    assert post_ev["data_source"] == "cloudsql"
    assert post_ev["collector"]["preserved_through"] == PRE_CUTOVER_END

    post_paper = {r["date"]: r for r in post_ev["paper_days"]}
    post_net = {r["date"]: r for r in post_ev["net_excess_days"]}
    for old_row in prior_ev["paper_days"]:
        assert post_paper[old_row["date"]] == old_row
    for old_net in prior_ev["net_excess_days"]:
        assert post_net[old_net["date"]] == old_net
    for day in WINDOW:
        if day > PRE_CUTOVER_END:
            assert post_paper[day]["data_source"] == "cloudsql"
            assert post_net[day]["data_source"] == "cloudsql"


def test_live_pg16_trial_preflight_check_parity_and_fail_closed():
    dsn = _require_live_pg_dsn()
    import psycopg

    dbs, base_kv = _seed_identical_fixture(dsn)
    pg_connect = lambda: psycopg.connect(dsn, connect_timeout=5)

    kv_d1 = {**base_kv, "db:routing:v1:execution": json.dumps({"mode": "d1_only"})}
    snap_d1, r_d1 = preflight.collect_execution_db_readonly_snapshot(
        kv_get=kv_d1.get,
        d1_query_factory=_d1_factory(dbs),
        pg_connect_fn=pg_connect,
    )
    r_d1.close()

    kv_pg = {**base_kv, "db:routing:v1:execution": json.dumps({"mode": "pg_native"})}
    snap_pg, r_pg = preflight.collect_execution_db_readonly_snapshot(
        kv_get=kv_pg.get,
        d1_query_factory=_d1_factory(dbs),
        pg_connect_fn=pg_connect,
    )
    r_pg.close()

    assert snap_d1["execution_data_source"] == "d1"
    assert snap_pg["execution_data_source"] == "cloudsql"
    assert r_pg.total_d1_queries == 0 and r_pg.total_pg_queries == 3
    assert set(preflight.REQUIRED_EXECUTION_TABLES) <= set(snap_pg["execution_tables"])
    assert sorted(snap_pg["execution_tables"]) == sorted(snap_d1["execution_tables"])
    assert "idx_broker_execution_intents_symbol_side" in snap_pg["execution_indexes"]
    assert snap_pg["control_chain"] == snap_d1["control_chain"]

    # PG disconnect -> not_received, 0 D1 fallback queries
    snap_down, r_down = preflight.collect_execution_db_readonly_snapshot(
        kv_get=kv_pg.get,
        d1_query_factory=_d1_factory(dbs),
        pg_connect_fn=lambda: psycopg.connect("postgresql://postgres@127.0.0.1:1/sv_test_1021", connect_timeout=1),
    )
    r_down.close()
    assert snap_down["execution_data_source"] == "not_received"
    assert snap_down["execution_db_status"] == "not_received"
    assert "execution_tables" not in snap_down
    assert "control_chain" not in snap_down
    assert r_down.total_d1_queries == 0


def test_live_pg16_verify_history_against_d1_pass_and_missing_pending_buy_items_fail():
    """Live PG16 (LC_COLLATE=C) SA 裁示 #1 + SA 裁示 #4 tie-breaker verification:
      (a) Identical 12/24..01/08 D1 & PG16 history -> overall=PASS, 0 D1 reads.
      (b) Deleting paper.pending_buy_items on PG16 (turning WINDOW[3] FAIL->PASS) ->
          overall=FAIL with exact date, gate=G2_health, field=pending_buys_after_0845,
          d1_value=1, pg_value=0, 0 D1 reads.
      (c) Same-observed_at tie in live_account_observations_v1 picks identical request_id
          on both SQLite/D1 and live PG16 (LC_COLLATE=C).
    """
    dsn = _require_live_pg_dsn()
    import psycopg

    dbs, base_kv = _seed_identical_fixture(dsn)
    pg_connect = lambda: psycopg.connect(dsn, connect_timeout=5)

    # Collect pre-cutover 12/24..01/08 D1 receipt (WINDOW[3] has pending_buys_after_0845=1).
    pre_now = datetime(2027, 1, 8, 13, 0, tzinfo=timezone.utc)
    kv_d1 = {**base_kv, **{f"db:routing:v1:{d}": json.dumps({"mode": "d1_only"}) for d in collect.COLLECTOR_DOMAINS}}
    r_d1 = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=kv_d1.get,
        d1_query_factory=_d1_factory(dbs),
        pg_connect_fn=pg_connect,
    )
    d1_receipt = _collect_with(r_d1, kv_d1.get, now=pre_now)
    r_d1.close()
    breach_day = WINDOW[3]
    assert {r["date"]: r for r in d1_receipt["paper_days"]}[breach_day]["health"]["pending_buys_after_0845"] == 1

    # (a) Post-cutover PG16 history parity check: identical data -> overall=PASS, 0 D1 reads!
    post_now = datetime(2027, 1, 11, 13, 0, tzinfo=timezone.utc)
    kv_pg = {**base_kv, **{f"db:routing:v1:{d}": json.dumps({"mode": "pg_native"}) for d in collect.COLLECTOR_DOMAINS}}
    r_pg = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=kv_pg.get,
        d1_query_factory=_d1_factory(dbs),
        pg_connect_fn=pg_connect,
    )
    pass_report = collect.verify_history_against_d1(
        policy=POLICY,
        manual=_manual(),
        d1_evidence=d1_receipt,
        query=r_pg,
        kv_get=kv_pg.get,
        now=post_now,
        history_start=START,
        history_end=PRE_CUTOVER_END,
        read_manifest=lambda c: {
            "runtime_admission": RELEASE["grant_key"],
            "execution_owner_version": RELEASE["execution_owner_version"],
            "authorization": RELEASE["authorization"],
        },
        read_merged_at=lambda c: "2026-12-19T18:00:00+08:00",
    )
    assert pass_report["overall"] == "PASS"
    assert pass_report["d1_queries_executed"] == 0
    assert pass_report["pg_queries_executed"] > 0
    assert pass_report["mismatch_count"] == 0
    assert pass_report["days_checked"] == len(gate.trading_days(START, PRE_CUTOVER_END, set(OFFICIAL_CLOSURES)))
    assert r_pg.total_d1_queries == 0

    # (b) Delete paper.pending_buy_items on PG16 -> FAIL day would look like PASS on PG!
    with psycopg.connect(dsn, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM paper.pending_buy_items")
        conn.commit()

    fail_report = collect.verify_history_against_d1(
        policy=POLICY,
        manual=_manual(),
        d1_evidence=d1_receipt,
        query=r_pg,
        kv_get=kv_pg.get,
        now=post_now,
        history_start=START,
        history_end=PRE_CUTOVER_END,
        read_manifest=lambda c: {
            "runtime_admission": RELEASE["grant_key"],
            "execution_owner_version": RELEASE["execution_owner_version"],
            "authorization": RELEASE["authorization"],
        },
        read_merged_at=lambda c: "2026-12-19T18:00:00+08:00",
    )
    assert fail_report["overall"] == "FAIL"
    assert fail_report["d1_queries_executed"] == 0
    assert r_pg.total_d1_queries == 0
    assert fail_report["mismatches"] == [{
        "date": breach_day,
        "gate": "G2_health",
        "field": "pending_buys_after_0845",
        "d1_value": 1,
        "pg_value": 0,
    }]

    # (c) Same observed_at tie-breaker parity between SQLite and live PG16 (LC_COLLATE=C)
    tie_ts = "2027-01-22T06:00:00+00:00"
    obs_a = _make_obs("f" * 64, "req-tie-a", tie_ts)
    obs_z = _make_obs("f" * 64, "req-tie-z", tie_ts)
    with psycopg.connect(dsn, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            # Insert in opposite orders on SQLite vs PG to prove SQL ORDER BY tie-breaker (not insertion order) decides!
            for obs in (obs_a, obs_z):
                dbs["execution"].execute(
                    "INSERT INTO live_account_observations_v1 VALUES (?,?,?,?,?)",
                    [obs["account_scope"], obs["request_id"], obs["observed_at"], obs["sha256"], json.dumps(obs)],
                )
            for obs in (obs_z, obs_a):
                cur.execute(
                    "INSERT INTO execution.live_account_observations_v1 VALUES (%s,%s,%s,%s,%s)",
                    [obs["account_scope"], obs["request_id"], obs["observed_at"], obs["sha256"], json.dumps(obs)],
                )
        conn.commit()

    r_d1_tie = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS, kv_get=kv_d1.get, d1_query_factory=_d1_factory(dbs), pg_connect_fn=pg_connect
    )
    ev_d1_tie = _collect_with(r_d1_tie, kv_d1.get, now=NOW)
    ev_pg_tie = _collect_with(r_pg, kv_pg.get, now=NOW)
    r_d1_tie.close()
    r_pg.close()
    assert ev_d1_tie["account_observation"]["request_id"] == "req-tie-z"
    assert ev_pg_tie["account_observation"]["request_id"] == "req-tie-z"
