"""Card #1021 offline tests: per-domain db:routing:v1:<domain> routing, fail-closed
not_received (never pass, never D1 fallback), pre-cutover 12/24-1/8 preservation,
source provenance labels, trial_preflight_check migration, and tools/live audit inventory.
"""
from __future__ import annotations

import ast
import copy
import hashlib
import importlib.util
import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]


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
OFFICIAL = "2027-01-01"
CUTOVER_BEFORE_END = "2027-01-08"
POST_CUTOVER_DAY = "2027-01-11"
AS_OF_POST = "2027-01-12"
POLICY = {
    **copy.deepcopy(DRAFT),
    "status": "frozen",
    "paper": {**DRAFT["paper"], "count_floor": START},
    "calendar": {**DRAFT["calendar"], "official_closures": [OFFICIAL]},
}
L3 = {"artifact_id": "r33-a", "cohort_id": "c1", "payload_checksum": "p" * 8, "base_artifact_set_checksum": "b" * 8}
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

DDL = {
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


def _canonical_obs(val: dict[str, Any]) -> str:
    return json.dumps(val, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _make_obs(observed_at: str = "2027-01-12T05:00:00+00:00") -> dict[str, Any]:
    payload = {
        "schema_version": "live-account-observation-v1",
        "account_scope": "live:sinopac:" + "a" * 64,
        "request_id": "obs-req-1",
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


class SqliteDomainWorld:
    """In-memory SQLite fixture for paper/ops/execution covering 12/24..01/12."""

    def __init__(self, end_day: str = AS_OF_POST) -> None:
        self.dbs = {dom: sqlite3.connect(":memory:") for dom in DDL}
        for dom, ddl in DDL.items():
            self.dbs[dom].row_factory = sqlite3.Row
            self.dbs[dom].executescript(ddl)
        self.queries: list[tuple[str, str, list[Any]]] = []
        self.kv: dict[str, Any] = {
            f"holiday:{OFFICIAL}": "1",
            "trading:config": json.dumps({"fees": {"commission": 0.001425, "tax": 0.003, "minCommission": 20}}),
            "trading:live_config": json.dumps({
                "mode": "paper",
                "pause": {"enabled": False},
                "capital_source": "broker_nav_authoritative_marks",
            }),
            "db:routing:v1:paper": json.dumps({"mode": "d1_only", "updated_at": "2026-12-24T00:00:00Z"}),
            "db:routing:v1:ops": json.dumps({"mode": "d1_only", "updated_at": "2026-12-24T00:00:00Z"}),
            "db:routing:v1:execution": json.dumps({"mode": "d1_only", "updated_at": "2026-12-24T00:00:00Z"}),
        }
        prev_day = "2026-12-23"
        window = gate.trading_days(START, end_day, {OFFICIAL})
        sessions = [prev_day, *window]
        nav = 1_000_000.0
        for i, day in enumerate(sessions):
            self.dbs["paper"].execute(
                "INSERT INTO paper_daily_snapshots VALUES (1,?,?,?,?)",
                [day, nav, 100.0 + i * 0.1, 20000.0 + i],
            )
            nav *= 1.002
            if day == prev_day:
                continue
            self.dbs["paper"].execute(
                "INSERT INTO l4_portfolio_plans_v1 (plan_id,account_id,signal_date,policy_identity,activated,payload_json) "
                "VALUES (?,1,?,?,1,?)",
                [f"plan-{day}", sessions[i - 1], POLICY_ID, json.dumps({"l3_identity": L3})],
            )
            self.dbs["paper"].execute(
                "INSERT INTO paper_execution_events (account_id,trade_date,event_type,status,reason,detail_json) "
                "VALUES (1,?,'snapshot_audit','verified','dated_marks_complete',?)",
                [day, json.dumps({"mark_evidence": {"2330": {"price": 1000, "price_date": day, "quote_time": f"{day}T05:30:00Z"}}})],
            )
            self.dbs["ops"].execute(
                "INSERT INTO scheduler_execution_tickets_v1 VALUES (?,'evening-chain',?,'physical_root','success',NULL,?)",
                [f"root-{day}", day, f"{day} 14:00:00"],
            )
        obs = _make_obs()
        self.dbs["execution"].execute(
            "INSERT INTO live_account_observations_v1 VALUES (?,?,?,?,?)",
            [obs["account_scope"], obs["request_id"], obs["observed_at"], obs["sha256"], json.dumps(obs)],
        )
        self.dbs["execution"].execute(
            "INSERT INTO live_submission_control_v1 VALUES (1,'pause','initial_seed','migration:0005','init',NULL,NULL,NULL,'1970-01-01T00:00:00+00:00',?,?)",
            ["0" * 64, "f" * 64],
        )

    def make_d1_factory(self):
        def factory(domain: str):
            def _q(sql: str, params: list[Any], timeout: float) -> list[dict[str, Any]]:
                self.queries.append((domain, sql, list(params)))
                return [dict(r) for r in self.dbs[domain].execute(sql, params).fetchall()]
            return _q
        return factory

    def kv_get(self, key: str) -> Any:
        val = self.kv.get(key)
        if isinstance(val, Exception):
            raise val
        return val


def _fake_manifest(commit: str) -> dict[str, Any]:
    assert commit == COMMIT_1
    return {
        "runtime_admission": RELEASE["grant_key"],
        "execution_owner_version": RELEASE["execution_owner_version"],
        "authorization": RELEASE["authorization"],
    }


def _fake_merged_at(commit: str) -> str:
    assert commit == COMMIT_1
    return "2026-12-19T18:00:00+08:00"


def _run_collect(
    reader: Any,
    kv_get: Any,
    *,
    now: datetime,
    prior_evidence: dict[str, Any] | None = None,
    preserve_through: str | None = None,
) -> dict[str, Any]:
    c = collect.Collector(
        policy=POLICY,
        manual=_manual(),
        query=reader,
        kv_get=kv_get,
        now=now,
        read_manifest=_fake_manifest,
        read_merged_at=_fake_merged_at,
        prior_evidence=prior_evidence,
        preserve_through=preserve_through,
    )
    return c.collect()


def _eval_gate(evidence: dict[str, Any], now: datetime) -> dict[str, Any]:
    return gate.evaluate(POLICY, evidence, now, gate.sha256_of(POLICY))


class _FakePgCursor:
    """Minimal cursor adapting schema-qualified PG SQL back to SQLite for offline unit tests."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn
        self.description = None
        self._rows: list[tuple[Any, ...]] = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql: str, params=None):
        s = sql.strip()
        if s.upper().startswith("SET "):
            return
        # Adapt curated PG queries to in-memory SQLite for offline routing tests only
        # (real PG16 parity is tested in test_card_1021_r4_gate_pg16_live.py).
        import re
        adapted = s
        if "pg_catalog.pg_tables" in adapted:
            adapted = "SELECT name FROM sqlite_master WHERE type='table'"
            params = ()
        elif "pg_catalog.pg_indexes" in adapted:
            adapted = "SELECT name FROM sqlite_master WHERE type='index'"
            params = ()
        else:
            adapted = re.sub(r"\b(paper|ops|execution)\.", "", adapted)
            adapted = adapted.replace(" ILIKE ", " LIKE ")
            adapted = re.sub(r"\$\d+", "?", adapted)
        cur = self._conn.execute(adapted, list(params) if params else [])
        self.description = cur.description
        self._rows = cur.fetchall()

    def fetchall(self):
        return self._rows


class _FakePgConn:
    def __init__(self, worlds: dict[str, sqlite3.Connection]) -> None:
        self._worlds = worlds
        self.closed = False
        self._domain = "paper"

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        self.closed = True


def _patch_offline_pg_cursor(monkeypatch, worlds: dict[str, sqlite3.Connection]):
    """Route _open_fidelity_raw_cursor to SQLite-backed fake cursor for offline routing tests."""
    active_domain: dict[str, str] = {"cur": "paper"}

    def _open_cur(conn: Any):
        # Wrap execute to detect `SET LOCAL search_path = <domain>, public`.
        class _DispatchingCursor:
            def __init__(self) -> None:
                self.description = None
                self._rows: list[tuple[Any, ...]] = []

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def execute(self, sql: str, params=None):
                s = sql.strip()
                if s.startswith("SET LOCAL search_path = "):
                    dom = s.split("=", 1)[1].split(",")[0].strip()
                    active_domain["cur"] = dom
                    return
                inner = _FakePgCursor(worlds[active_domain["cur"]])
                inner.execute(sql, params)
                self.description = inner.description
                self._rows = inner.fetchall()

            def fetchall(self):
                return self._rows

        return _DispatchingCursor()

    monkeypatch.setattr(live_db, "_open_fidelity_raw_cursor", _open_cur)
    return lambda: _FakePgConn(worlds)


# ---- Tests -------------------------------------------------------------------

def test_per_domain_independent_routing_and_zero_d1_queries_on_pg(monkeypatch):
    world = SqliteDomainWorld(AS_OF_POST)
    pg_connect = _patch_offline_pg_cursor(monkeypatch, world.dbs)
    now = datetime(2027, 1, 12, 13, 0, tzinfo=timezone.utc)

    # 1. All D1
    r_d1 = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=world.kv_get,
        d1_query_factory=world.make_d1_factory(),
        pg_connect_fn=pg_connect,
    )
    ev_d1 = _run_collect(r_d1, world.kv_get, now=now)
    assert ev_d1["data_source"] == "d1"
    assert ev_d1["domain_sources"] == {"paper": "d1", "ops": "d1", "execution": "d1"}
    assert ev_d1["collection_status"] == "ok"
    assert ev_d1["not_received_days"] == []
    assert r_d1.total_d1_queries > 0 and r_d1.total_pg_queries == 0
    r_d1.close()

    # 2. All Cloud SQL (PG) -> ZERO D1 queries!
    for dom in collect.COLLECTOR_DOMAINS:
        world.kv[f"db:routing:v1:{dom}"] = json.dumps({"mode": "pg_native", "updated_at": "2027-01-10T00:00:00Z"})
    r_pg = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=world.kv_get,
        d1_query_factory=world.make_d1_factory(),
        pg_connect_fn=pg_connect,
    )
    ev_pg = _run_collect(r_pg, world.kv_get, now=now)
    assert ev_pg["data_source"] == "cloudsql"
    assert ev_pg["domain_sources"] == {"paper": "cloudsql", "ops": "cloudsql", "execution": "cloudsql"}
    assert ev_pg["collection_status"] == "ok"
    assert ev_pg["not_received_days"] == []
    assert r_pg.total_d1_queries == 0
    assert r_pg.total_pg_queries > 0
    r_pg.close()

    # 3. Mixed cutover: paper=pg, ops=d1, execution=pg (domains do NOT have to switch together)
    world.kv["db:routing:v1:ops"] = json.dumps({"mode": "d1_only"})
    r_mix = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=world.kv_get,
        d1_query_factory=world.make_d1_factory(),
        pg_connect_fn=pg_connect,
    )
    ev_mix = _run_collect(r_mix, world.kv_get, now=now)
    assert ev_mix["data_source"] == "mixed"
    assert ev_mix["domain_sources"] == {"paper": "cloudsql", "ops": "d1", "execution": "cloudsql"}
    assert r_mix.d1_query_count_by_domain["paper"] == 0
    assert r_mix.d1_query_count_by_domain["execution"] == 0
    assert r_mix.d1_query_count_by_domain["ops"] > 0
    assert r_mix.pg_query_count_by_domain["paper"] > 0
    assert r_mix.pg_query_count_by_domain["execution"] > 0
    assert r_mix.pg_query_count_by_domain["ops"] == 0
    r_mix.close()


@pytest.mark.parametrize("bad_domain", ["paper", "ops", "execution"])
@pytest.mark.parametrize("failure_mode", ["missing", "unreadable", "invalid_json", "invalid_mode"])
def test_routing_config_failure_marks_not_received_zero_d1_fallback(monkeypatch, bad_domain, failure_mode):
    world = SqliteDomainWorld(AS_OF_POST)
    pg_connect = _patch_offline_pg_cursor(monkeypatch, world.dbs)
    now = datetime(2027, 1, 12, 13, 0, tzinfo=timezone.utc)

    for dom in collect.COLLECTOR_DOMAINS:
        world.kv[f"db:routing:v1:{dom}"] = json.dumps({"mode": "pg_native"})

    key = f"db:routing:v1:{bad_domain}"
    if failure_mode == "missing":
        del world.kv[key]
    elif failure_mode == "unreadable":
        world.kv[key] = RuntimeError("kv_http_503")
    elif failure_mode == "invalid_json":
        world.kv[key] = "{broken json"
    else:
        world.kv[key] = json.dumps({"mode": "bogus_engine"})

    reader = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=world.kv_get,
        d1_query_factory=world.make_d1_factory(),
        pg_connect_fn=pg_connect,
    )
    ev = _run_collect(reader, world.kv_get, now=now)
    reader.close()

    # ZERO D1 fallback queries for the broken domain (and 0 D1 overall since healthy domains are on PG)!
    assert reader.d1_query_count_by_domain[bad_domain] == 0
    assert reader.pg_query_count_by_domain[bad_domain] == 0
    assert reader.total_d1_queries == 0
    assert ev["collection_status"] == "not_received"
    assert ev["data_source"] == "not_received"
    assert ev["domain_sources"][bad_domain] == "not_received"
    nr_by_day = {row["date"]: row for row in ev["not_received_days"]}
    assert AS_OF_POST in nr_by_day
    assert nr_by_day[AS_OF_POST]["status"] == "not_received"
    assert nr_by_day[AS_OF_POST]["label"] == "沒有收到"
    assert bad_domain in nr_by_day[AS_OF_POST]["failed_domains"]
    # paper/ops failures leave as_of out of both paper_days and net_excess_days (catches M4);
    # execution-only failure keeps already-read paper_days readable (SA 裁示 #4), while
    # gates["collection"] and G7 still fail closed (overall == FAIL).
    if bad_domain == "execution":
        assert AS_OF_POST in {r["date"] for r in ev["paper_days"]}
    else:
        assert AS_OF_POST not in {r["date"] for r in ev["paper_days"]}
        assert AS_OF_POST not in {r["date"] for r in ev["net_excess_days"]}
    gate_result = _eval_gate(ev, now)
    assert gate_result["gates"]["collection"]["status"] == "FAIL"
    assert gate_result["overall"] == "FAIL"


def test_pg_disconnect_marks_not_received_and_never_falls_back_to_d1():
    world = SqliteDomainWorld(AS_OF_POST)
    now = datetime(2027, 1, 12, 13, 0, tzinfo=timezone.utc)
    for dom in collect.COLLECTOR_DOMAINS:
        world.kv[f"db:routing:v1:{dom}"] = json.dumps({"mode": "pg_native"})

    def _broken_pg_connect():
        raise ConnectionRefusedError("pg_down")

    reader = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=world.kv_get,
        d1_query_factory=world.make_d1_factory(),
        pg_connect_fn=_broken_pg_connect,
    )
    ev = _run_collect(reader, world.kv_get, now=now)
    reader.close()

    assert reader.total_d1_queries == 0
    assert ev["collection_status"] == "not_received"
    assert ev["paper_days"] == []
    assert ev["net_excess_days"] == []
    assert "account_observation" not in ev
    nr_by_day = {r["date"]: r for r in ev["not_received_days"]}
    assert AS_OF_POST in nr_by_day
    assert nr_by_day[AS_OF_POST]["status"] == "not_received"
    assert nr_by_day[AS_OF_POST]["label"] == "沒有收到"
    assert any("pg_unavailable" in reason for reason in nr_by_day[AS_OF_POST]["reasons"])
    assert _eval_gate(ev, now)["overall"] == "FAIL"


def test_pre_cutover_records_preserved_untouched_when_collecting_post_cutover(monkeypatch, tmp_path):
    # Step 1: Collect 12/24..01/08 from D1 (pre-cutover receipt)
    pre_world = SqliteDomainWorld(CUTOVER_BEFORE_END)
    pre_now = datetime(2027, 1, 8, 13, 0, tzinfo=timezone.utc)
    pre_reader = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=pre_world.kv_get,
        d1_query_factory=pre_world.make_d1_factory(),
    )
    prior_ev = _run_collect(pre_reader, pre_world.kv_get, now=pre_now)
    pre_reader.close()
    assert prior_ev["as_of"] == CUTOVER_BEFORE_END
    assert prior_ev["data_source"] == "d1"
    pre_paper_days = copy.deepcopy(prior_ev["paper_days"])
    pre_net_days = copy.deepcopy(prior_ev["net_excess_days"])
    assert len(pre_paper_days) == 11  # 12/24..01/08 excluding 01/01

    # Step 2: Cutover weekend 1/9-1/10 -> all domains route to Cloud SQL PG.
    # Mutate pre-cutover rows in PG to sentinel values to prove they are NOT recalculated!
    post_world = SqliteDomainWorld(AS_OF_POST)
    post_world.dbs["paper"].execute(
        "UPDATE paper_daily_snapshots SET total_value = 999999999.0 WHERE date < ?",
        [CUTOVER_BEFORE_END],
    )
    post_world.dbs["ops"].execute(
        "UPDATE scheduler_execution_tickets_v1 SET status = 'error' WHERE business_date <= ?",
        [CUTOVER_BEFORE_END],
    )
    for dom in collect.COLLECTOR_DOMAINS:
        post_world.kv[f"db:routing:v1:{dom}"] = json.dumps({"mode": "pg_native", "updated_at": "2027-01-10T10:00:00Z"})

    pg_connect = _patch_offline_pg_cursor(monkeypatch, post_world.dbs)
    post_now = datetime(2027, 1, 12, 13, 0, tzinfo=timezone.utc)
    post_reader = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=post_world.kv_get,
        d1_query_factory=post_world.make_d1_factory(),
        pg_connect_fn=pg_connect,
    )
    post_ev = _run_collect(post_reader, post_world.kv_get, now=post_now, prior_evidence=prior_ev)
    post_reader.close()

    # Zero D1 queries on post-cutover run!
    assert post_reader.total_d1_queries == 0
    assert post_reader.total_pg_queries > 0
    assert post_ev["data_source"] == "cloudsql"
    assert post_ev["collector"]["preserved_through"] == CUTOVER_BEFORE_END

    # Pre-cutover 12/24..01/08 rows are preserved verbatim untouched!
    post_paper_by_day = {r["date"]: r for r in post_ev["paper_days"]}
    post_net_by_day = {r["date"]: r for r in post_ev["net_excess_days"]}
    for old_row in pre_paper_days:
        assert post_paper_by_day[old_row["date"]] == old_row
        assert post_ev["collector"]["day_data_sources"][old_row["date"]]["preserved"] is True
        assert post_ev["collector"]["day_data_sources"][old_row["date"]]["data_source"] == "d1"
    for old_net in pre_net_days:
        assert post_net_by_day[old_net["date"]] == old_net

    # Post-cutover 01/11 and 01/12 come fresh from Cloud SQL!
    for new_day in (POST_CUTOVER_DAY, AS_OF_POST):
        assert post_paper_by_day[new_day]["data_source"] == "cloudsql"
        assert post_paper_by_day[new_day]["domain_sources"] == {"paper": "cloudsql", "ops": "cloudsql"}
        assert post_net_by_day[new_day]["data_source"] == "cloudsql"
        assert post_ev["collector"]["day_data_sources"][new_day]["preserved"] is False
        assert post_ev["collector"]["day_data_sources"][new_day]["data_source"] == "cloudsql"

    # CLI --prior-evidence end-to-end check
    prior_path = tmp_path / "prior.json"
    manual_path = tmp_path / "manual.json"
    policy_path = tmp_path / "policy.json"
    out_path = tmp_path / "out.json"
    prior_path.write_text(json.dumps(prior_ev), encoding="utf-8")
    manual_path.write_text(json.dumps(_manual()), encoding="utf-8")
    policy_path.write_text(json.dumps(POLICY), encoding="utf-8")

    cli_reader = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=post_world.kv_get,
        d1_query_factory=post_world.make_d1_factory(),
        pg_connect_fn=pg_connect,
    )
    monkeypatch.setattr(collect, "_live_sources", lambda: (cli_reader, post_world.kv_get))
    monkeypatch.setattr(collect, "_default_read_manifest", _fake_manifest)
    monkeypatch.setattr(collect, "_default_read_merged_at", _fake_merged_at)

    class _Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return post_now

    monkeypatch.setattr(collect, "datetime", _Clock)
    rc = collect.main([
        "--manual", str(manual_path),
        "--policy", str(policy_path),
        "--prior-evidence", str(prior_path),
        "--out", str(out_path),
    ])
    assert rc == 0
    written = json.loads(out_path.read_text(encoding="utf-8"))
    assert written["data_source"] == "cloudsql"
    assert written["collector"]["preserved_through"] == CUTOVER_BEFORE_END
    assert cli_reader.total_d1_queries == 0


def test_read_only_and_zero_broker_calls_contract():
    # 1. Mutation SQL refused in both D1 and PG modes
    world = SqliteDomainWorld(AS_OF_POST)
    for mode in ("d1_only", "pg_native"):
        world.kv["db:routing:v1:paper"] = json.dumps({"mode": mode})
        reader = live_db.RoutedReadOnlyDbReader(
            ("paper",),
            kv_get=world.kv_get,
            d1_query_factory=world.make_d1_factory(),
        )
        for bad_sql in (
            "DELETE FROM paper_orders",
            "INSERT INTO paper_orders VALUES (1)",
            "UPDATE paper_orders SET shares=0",
            "DROP TABLE paper_orders",
        ):
            with pytest.raises(RuntimeError, match="read_only"):
                reader.query("paper", bad_sql, [])
        assert reader.total_d1_queries == 0
        assert reader.total_pg_queries == 0
        reader.close()

    # 2. Unregistered SELECT in PG mode fails closed (0 D1 fallback)
    world.kv["db:routing:v1:paper"] = json.dumps({"mode": "pg_native"})
    reader = live_db.RoutedReadOnlyDbReader(
        ("paper",),
        kv_get=world.kv_get,
        d1_query_factory=world.make_d1_factory(),
    )
    with pytest.raises(live_db.DomainReadUnavailableError, match="pg_sql_unregistered"):
        reader.query("paper", "SELECT * FROM unknown_table_xyz", [])
    assert reader.total_d1_queries == 0
    reader.close()

    # 3. Static AST check: zero broker/Shioaji imports or HTTP clients in r4_gate_collect & live_db_reader
    forbidden_modules = {"shioaji", "httpx", "requests", "aiohttp", "finlab_execution_gateway", "finlab_live_submit_service"}
    for rel in ("tools/live/r4_gate_collect.py", "tools/live/live_db_reader.py"):
        tree = ast.parse((ROOT / rel).read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] not in forbidden_modules, f"{rel} imports {alias.name}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                for part in node.module.split("."):
                    assert part not in forbidden_modules, f"{rel} imports from {node.module}"


def test_trial_preflight_check_routes_execution_via_kv_and_fails_closed(monkeypatch):
    world = SqliteDomainWorld(AS_OF_POST)
    pg_connect = _patch_offline_pg_cursor(monkeypatch, world.dbs)

    # 1. D1 mode
    snap_d1, r_d1 = preflight.collect_execution_db_readonly_snapshot(
        kv_get=world.kv_get,
        d1_query_factory=world.make_d1_factory(),
        pg_connect_fn=pg_connect,
    )
    r_d1.close()
    assert snap_d1["execution_data_source"] == "d1"
    assert snap_d1["execution_db_status"] == "ok"
    assert set(preflight.REQUIRED_EXECUTION_TABLES) <= set(snap_d1["execution_tables"])
    assert "idx_broker_execution_intents_symbol_side" in snap_d1["execution_indexes"]
    assert len(snap_d1["control_chain"]) == 1
    assert r_d1.total_d1_queries == 3 and r_d1.total_pg_queries == 0

    # 2. PG mode -> 0 D1 queries & identical data
    world.kv["db:routing:v1:execution"] = json.dumps({"mode": "pg_native"})
    snap_pg, r_pg = preflight.collect_execution_db_readonly_snapshot(
        kv_get=world.kv_get,
        d1_query_factory=world.make_d1_factory(),
        pg_connect_fn=pg_connect,
    )
    r_pg.close()
    assert snap_pg["execution_data_source"] == "cloudsql"
    assert snap_pg["execution_db_status"] == "ok"
    assert sorted(snap_pg["execution_tables"]) == sorted(snap_d1["execution_tables"])
    assert sorted(snap_pg["execution_indexes"]) == sorted(snap_d1["execution_indexes"])
    assert snap_pg["control_chain"] == snap_d1["control_chain"]
    assert r_pg.total_d1_queries == 0 and r_pg.total_pg_queries == 3

    # 3. Routing unreadable -> not_received, 0 D1 fallback queries, omits tables/chain
    world.kv["db:routing:v1:execution"] = RuntimeError("kv_down")
    snap_fail, r_fail = preflight.collect_execution_db_readonly_snapshot(
        kv_get=world.kv_get,
        d1_query_factory=world.make_d1_factory(),
        pg_connect_fn=pg_connect,
    )
    r_fail.close()
    assert snap_fail["execution_data_source"] == "not_received"
    assert snap_fail["execution_db_status"] == "not_received"
    assert "execution_tables" not in snap_fail
    assert "control_chain" not in snap_fail
    assert r_fail.total_d1_queries == 0 and r_fail.total_pg_queries == 0


def test_tools_live_audit_inventory_complete_and_sanitized():
    audit_path = ROOT / "tools" / "live" / "CARD_1021_D1_TOOLS_AUDIT.json"
    raw = audit_path.read_text(encoding="utf-8")
    assert "/Volumes/" not in raw
    assert "C:\\Users" not in raw
    audit = json.loads(raw)
    assert audit["schema_version"] == "card-1021-tools-live-audit-v1"
    paths = {entry["path"] for entry in audit["tools"]}
    # Every Python tool present in tools/live/ MUST be accounted for in the audit
    actual_py = {f"tools/live/{p.name}" for p in (ROOT / "tools" / "live").glob("*.py")}
    assert actual_py <= paths
    # Verify both read-only post-cutover D1 tools are migrated in Card #1021
    by_path = {entry["path"]: entry for entry in audit["tools"]}
    assert by_path["tools/live/r4_gate_collect.py"]["disposition"] == "migrated_in_card_1021"
    assert by_path["tools/live/trial_preflight_check.py"]["disposition"] == "migrated_in_card_1021"
    assert by_path["tools/live/t8_sim_harness.py"]["used_after_2027_01_11"] is False


# ---- CR r1 regressions -------------------------------------------------------

SETTLE_DAY = "2027-01-25"
SETTLE_NOW = datetime(2027, 1, 25, 13, 0, tzinfo=timezone.utc)
SECOND_DAY = "2026-12-25"  # a session in this fixture calendar; 20 sessions remain after it


def _d1_reader(world: SqliteDomainWorld):
    return live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS, kv_get=world.kv_get, d1_query_factory=world.make_d1_factory()
    )


def _with_unsourced_inputs(evidence: dict[str, Any]) -> dict[str, Any]:
    """Fill the inputs the collector has no source for yet, so every gate can reach PASS."""
    ev = copy.deepcopy(evidence)
    for row in ev["paper_days"]:
        row["health"].setdefault("ledger_cross_write", 0)
    days = gate.trading_days(START, SETTLE_DAY, {OFFICIAL})
    ev["signal"] = {
        "oos_days": [{"date": d, "tails": {"1.5": 0.01 + 0.001 * (i % 3), "2.0": 0.02 + 0.001 * (i % 2)}}
                     for i, d in enumerate(days)],
        "oof": {tail: {"point": 0.015, "ci_low": 0.0, "ci_high": 0.05} for tail in ("1.5", "2.0")},
    }
    return ev


def _settle(evidence: dict[str, Any]) -> dict[str, Any]:
    return _eval_gate(_with_unsourced_inputs(evidence), SETTLE_NOW)


def test_complete_collection_can_pass():
    world = SqliteDomainWorld(SETTLE_DAY)
    result = _settle(_run_collect(_d1_reader(world), world.kv_get, now=SETTLE_NOW))
    assert result["overall"] == "PASS"
    assert "collection" not in result["gates"]


def test_unreceived_early_day_cannot_hide_a_breach_by_shortening_the_window():
    world = SqliteDomainWorld(SETTLE_DAY)
    world.dbs["ops"].execute(
        "UPDATE scheduler_execution_tickets_v1 SET status='error' WHERE business_date=?", [SECOND_DAY])
    assert _settle(_run_collect(_d1_reader(world), world.kv_get, now=SETTLE_NOW))["overall"] == "FAIL"

    class Flaky:
        def __init__(self, inner):
            self._inner = inner

        def __getattr__(self, name):
            return getattr(self._inner, name)

        def __call__(self, domain, sql, params):
            if domain == "ops" and SECOND_DAY in params:
                raise live_db.DomainReadUnavailableError(
                    domain=domain, reason="pg_unavailable:timeout", source=live_db.SOURCE_CLOUDSQL)
            return self._inner(domain, sql, params)

    ev = _run_collect(Flaky(_d1_reader(world)), world.kv_get, now=SETTLE_NOW)
    assert [r["date"] for r in ev["not_received_days"]] == [SECOND_DAY]
    result = _settle(ev)
    assert result["gates"]["G1_identity"]["trading_days"] == 20  # the shortened streak alone still reaches 20
    assert result["gates"]["collection"] == {
        "status": "FAIL", "error": "evidence_not_received", "days": [SECOND_DAY]}
    assert result["overall"] == "FAIL"


def test_provisional_as_of_row_is_collected_again_not_preserved():
    pre = SqliteDomainWorld(CUTOVER_BEFORE_END)
    pre.dbs["ops"].execute(
        "UPDATE scheduler_execution_tickets_v1 SET status='running' WHERE business_date=?", [CUTOVER_BEFORE_END])
    for stage in collect.SAME_EVENING_REQUIRED_STAGES:
        pre.dbs["ops"].execute("INSERT INTO ops_chain_stage_state_v1 VALUES (?,'daily_readiness',?,'success')",
                               [CUTOVER_BEFORE_END, stage])
    prior = _run_collect(_d1_reader(pre), pre.kv_get, now=datetime(2027, 1, 8, 13, 0, tzinfo=timezone.utc))
    assert prior["collector"]["evening_chain_basis"]["basis"] == "same_evening_stages"
    assert prior["paper_days"][-1]["health"]["evening_chain_incomplete"] == 0

    post = SqliteDomainWorld(SETTLE_DAY)
    post.dbs["ops"].execute(
        "UPDATE scheduler_execution_tickets_v1 SET status='error' WHERE business_date=?", [CUTOVER_BEFORE_END])
    ev = _run_collect(_d1_reader(post), post.kv_get, now=SETTLE_NOW, prior_evidence=prior)
    by_day = {r["date"]: r for r in ev["paper_days"]}
    assert by_day[CUTOVER_BEFORE_END]["health"]["evening_chain_incomplete"] == 1
    assert ev["collector"]["day_data_sources"][CUTOVER_BEFORE_END]["preserved"] is False
    assert ev["collector"]["day_data_sources"]["2027-01-07"]["preserved"] is True
    assert _settle(ev)["overall"] == "FAIL"


@pytest.mark.parametrize("raw", [json.dumps({"mode": "pg_native"}), "{broken", RuntimeError("kv_down")])
def test_caller_supplied_d1_query_is_refused_once_the_domain_left_d1(raw):
    world = SqliteDomainWorld(SETTLE_DAY)
    factory = world.make_d1_factory()
    clients = {d: factory(d) for d in collect.COLLECTOR_DOMAINS}

    def plain_query(domain, sql, params):
        return clients[domain](sql, params, 30.0)

    assert _settle(_run_collect(plain_query, world.kv_get, now=SETTLE_NOW))["overall"] == "PASS"
    world.queries.clear()
    world.kv["db:routing:v1:ops"] = raw
    ev = _run_collect(plain_query, world.kv_get, now=SETTLE_NOW)
    assert not [q for q in world.queries if q[0] == "ops"]
    assert ev["domain_sources"]["ops"] == "not_received"
    assert _settle(ev)["overall"] == "FAIL"


# ---- SA 裁示 #1, SA 裁示 #4, and Mutation M4 regressions ---------------------


def test_mutation_m4_failed_ops_day_removed_from_net_excess_days():
    """Mutation M4 guard: when ops fails on a day while paper succeeds, that day
    MUST be removed from net_excess_days (not left behind as a partial record)."""
    world = SqliteDomainWorld(SETTLE_DAY)

    class FlakyOps:
        def __init__(self, inner):
            self._inner = inner

        def __getattr__(self, name):
            return getattr(self._inner, name)

        def __call__(self, domain, sql, params):
            if domain == "ops" and SECOND_DAY in params:
                raise live_db.DomainReadUnavailableError(
                    domain=domain, reason="pg_unavailable:timeout", source=live_db.SOURCE_CLOUDSQL
                )
            return self._inner(domain, sql, params)

    ev = _run_collect(FlakyOps(_d1_reader(world)), world.kv_get, now=SETTLE_NOW)
    assert [r["date"] for r in ev["not_received_days"]] == [SECOND_DAY]
    assert SECOND_DAY not in {r["date"] for r in ev["paper_days"]}
    assert SECOND_DAY not in {r["date"] for r in ev["net_excess_days"]}
    assert _settle(ev)["overall"] == "FAIL"


def test_execution_unavailable_preserves_paper_days_count_but_fails_closed():
    """SA 裁示 #4: execution outage does not strip Paper days (G1 count stays readable),
    while collection & G7 gates both FAIL closed."""
    world = SqliteDomainWorld(SETTLE_DAY)
    world.kv["db:routing:v1:execution"] = RuntimeError("kv_down")
    reader = _d1_reader(world)
    ev = _run_collect(reader, world.kv_get, now=SETTLE_NOW)
    reader.close()

    expected_days = len(gate.trading_days(START, SETTLE_DAY, {OFFICIAL}))
    assert len(ev["paper_days"]) == expected_days
    assert ev["collection_status"] == "not_received"
    assert [r["date"] for r in ev["not_received_days"]] == [SETTLE_DAY]
    assert ev["not_received_days"][0]["failed_domains"] == ["execution"]
    result = _settle(ev)
    assert result["gates"]["G1_identity"]["trading_days"] == expected_days
    assert result["gates"]["collection"]["status"] == "FAIL"
    assert result["gates"]["G7_config"]["status"] == "FAIL"
    assert result["overall"] == "FAIL"


def test_main_returns_nonzero_when_collection_is_not_received(monkeypatch, tmp_path):
    """SA 裁示 #4: CLI main() exits non-zero (1) when collection_status != 'ok'."""
    world = SqliteDomainWorld(AS_OF_POST)
    world.kv["db:routing:v1:ops"] = RuntimeError("kv_down")
    reader = _d1_reader(world)

    manual_path = tmp_path / "manual.json"
    policy_path = tmp_path / "policy.json"
    out_path = tmp_path / "out.json"
    manual_path.write_text(json.dumps(_manual()), encoding="utf-8")
    policy_path.write_text(json.dumps(POLICY), encoding="utf-8")

    monkeypatch.setattr(collect, "_live_sources", lambda: (reader, world.kv_get))
    monkeypatch.setattr(collect, "_default_read_manifest", _fake_manifest)
    monkeypatch.setattr(collect, "_default_read_merged_at", _fake_merged_at)

    class _Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2027, 1, 12, 13, 0, tzinfo=timezone.utc)

    monkeypatch.setattr(collect, "datetime", _Clock)
    rc = collect.main(["--manual", str(manual_path), "--policy", str(policy_path), "--out", str(out_path)])
    assert rc == 1
    written = json.loads(out_path.read_text(encoding="utf-8"))
    assert written["collection_status"] == "not_received"
    assert written["not_received_days"]


def test_account_observation_same_observed_at_uses_deterministic_secondary_sort(monkeypatch):
    """SA 裁示 #4: ties on observed_at break deterministically by request_id DESC on both D1 & PG."""
    world = SqliteDomainWorld(AS_OF_POST)
    world.dbs["execution"].execute("DELETE FROM live_account_observations_v1")
    same_ts = "2027-01-12T05:00:00+00:00"
    scope = "live:sinopac:" + "a" * 64
    for req_id in ("obs-req-a", "obs-req-z", "obs-req-m"):
        payload = {
            "schema_version": "live-account-observation-v1",
            "account_scope": scope,
            "request_id": req_id,
            "observed_at": same_ts,
            "positions": [],
        }
        obs = {**payload, "sha256": hashlib.sha256(_canonical_obs(payload).encode()).hexdigest()}
        world.dbs["execution"].execute(
            "INSERT INTO live_account_observations_v1 VALUES (?,?,?,?,?)",
            [obs["account_scope"], obs["request_id"], obs["observed_at"], obs["sha256"], json.dumps(obs)],
        )

    now = datetime(2027, 1, 12, 13, 0, tzinfo=timezone.utc)
    pg_connect = _patch_offline_pg_cursor(monkeypatch, world.dbs)

    ev_d1 = _run_collect(_d1_reader(world), world.kv_get, now=now)
    for dom in collect.COLLECTOR_DOMAINS:
        world.kv[f"db:routing:v1:{dom}"] = json.dumps({"mode": "pg_native"})
    r_pg = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=world.kv_get,
        d1_query_factory=world.make_d1_factory(),
        pg_connect_fn=pg_connect,
    )
    ev_pg = _run_collect(r_pg, world.kv_get, now=now)
    r_pg.close()

    assert ev_d1["account_observation"]["request_id"] == "obs-req-z"
    assert ev_pg["account_observation"]["request_id"] == "obs-req-z"
    assert "request_id DESC" in collect.ACCOUNT_OBSERVATION_LATEST_SQL


def _make_pg_reader(world: SqliteDomainWorld, monkeypatch) -> Any:
    for dom in collect.COLLECTOR_DOMAINS:
        world.kv[f"db:routing:v1:{dom}"] = json.dumps({"mode": "pg_native", "updated_at": "2027-01-10T00:00:00Z"})
    pg_connect = _patch_offline_pg_cursor(monkeypatch, world.dbs)
    return live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=world.kv_get,
        d1_query_factory=world.make_d1_factory(),
        pg_connect_fn=pg_connect,
    )


def test_verify_history_against_d1_identical_passes_and_cli_exits_zero(monkeypatch, tmp_path):
    """SA 裁示 #1: identical 12/24..1/8 D1 & PG history -> PASS with 0 D1 reads (including legacy D1 receipt)."""
    pre_world = SqliteDomainWorld(CUTOVER_BEFORE_END)
    pre_now = datetime(2027, 1, 8, 13, 0, tzinfo=timezone.utc)
    d1_ev = _run_collect(_d1_reader(pre_world), pre_world.kv_get, now=pre_now)

    # Also test legacy pre-Card-1021 D1 receipt (no `data_source` field).
    legacy_d1 = copy.deepcopy(d1_ev)
    legacy_d1.pop("data_source", None)

    post_world = SqliteDomainWorld(AS_OF_POST)
    pg_reader = _make_pg_reader(post_world, monkeypatch)
    post_now = datetime(2027, 1, 11, 13, 0, tzinfo=timezone.utc)

    for baseline, expected_src in ((d1_ev, "d1"), (legacy_d1, "d1_legacy")):
        report = collect.verify_history_against_d1(
            policy=POLICY,
            manual=_manual(),
            d1_evidence=baseline,
            query=pg_reader,
            kv_get=post_world.kv_get,
            now=post_now,
            history_start=START,
            history_end=CUTOVER_BEFORE_END,
            read_manifest=_fake_manifest,
            read_merged_at=_fake_merged_at,
        )
        assert report["schema_version"] == "r4-history-parity-v1"
        assert report["overall"] == "PASS"
        assert report["d1_data_source"] == expected_src
        assert report["d1_queries_executed"] == 0
        assert report["pg_queries_executed"] > 0
        assert report["days_checked"] == 11
        assert report["mismatch_count"] == 0
        assert report["mismatches"] == []
        assert report["errors"] == []
        assert all(v["status"] == "PASS" for v in report["per_day_status"].values())
    assert pg_reader.total_d1_queries == 0
    pg_reader.close()

    # End-to-end CLI check
    d1_path = tmp_path / "d1_0108.json"
    manual_path = tmp_path / "manual.json"
    policy_path = tmp_path / "policy.json"
    out_path = tmp_path / "parity.json"
    d1_path.write_text(json.dumps(d1_ev), encoding="utf-8")
    manual_path.write_text(json.dumps(_manual()), encoding="utf-8")
    policy_path.write_text(json.dumps(POLICY), encoding="utf-8")

    cli_pg = _make_pg_reader(post_world, monkeypatch)
    monkeypatch.setattr(collect, "_live_sources", lambda: (cli_pg, post_world.kv_get))
    monkeypatch.setattr(collect, "_default_read_manifest", _fake_manifest)
    monkeypatch.setattr(collect, "_default_read_merged_at", _fake_merged_at)

    class _Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return post_now

    monkeypatch.setattr(collect, "datetime", _Clock)
    rc = collect.main([
        "--manual", str(manual_path),
        "--policy", str(policy_path),
        "--verify-history-against-d1", str(d1_path),
        "--history-start", START,
        "--history-end", CUTOVER_BEFORE_END,
        "--out", str(out_path),
    ])
    assert rc == 0
    written = json.loads(out_path.read_text(encoding="utf-8"))
    assert written["overall"] == "PASS"
    assert written["d1_queries_executed"] == 0
    assert written["days_checked"] == 11


def test_verify_history_against_d1_missing_pending_buy_items_on_pg_fails(monkeypatch, tmp_path):
    """SA 裁示 #1 core scenario: missing `pending_buy_items` on PG turns a FAIL day (1)
    into PASS (0). Comparison mode MUST return overall=FAIL and list exact date, gate,
    d1_value=1, pg_value=0 with 0 D1 reads."""
    breach_day = "2026-12-30"
    pre_world = SqliteDomainWorld(CUTOVER_BEFORE_END)
    pre_world.dbs["paper"].execute("INSERT INTO pending_buy_runs VALUES (1, ?, 'ready')", [breach_day])
    pre_world.dbs["paper"].execute(
        "INSERT INTO pending_buy_items (id, run_id, symbol, created_at) VALUES (1, 1, '2330', ?)",
        [f"{breach_day} 00:46:00"],  # 08:46 TW > 08:45 TW
    )
    pre_now = datetime(2027, 1, 8, 13, 0, tzinfo=timezone.utc)
    d1_ev = _run_collect(_d1_reader(pre_world), pre_world.kv_get, now=pre_now)
    d1_by_day = {r["date"]: r for r in d1_ev["paper_days"]}
    assert d1_by_day[breach_day]["health"]["pending_buys_after_0845"] == 1

    # Post-cutover PG world is MISSING pending_buy_items (not imported!)
    post_world = SqliteDomainWorld(AS_OF_POST)
    pg_reader = _make_pg_reader(post_world, monkeypatch)
    post_now = datetime(2027, 1, 11, 13, 0, tzinfo=timezone.utc)

    report = collect.verify_history_against_d1(
        policy=POLICY,
        manual=_manual(),
        d1_evidence=d1_ev,
        query=pg_reader,
        kv_get=post_world.kv_get,
        now=post_now,
        read_manifest=_fake_manifest,
        read_merged_at=_fake_merged_at,
    )
    pg_reader.close()

    assert report["overall"] == "FAIL"
    assert report["d1_queries_executed"] == 0
    assert report["mismatch_count"] == 1
    assert report["mismatches"] == [{
        "date": breach_day,
        "gate": "G2_health",
        "field": "pending_buys_after_0845",
        "d1_value": 1,
        "pg_value": 0,
    }]
    assert report["per_day_status"][breach_day]["status"] == "FAIL"
    assert report["per_day_status"][breach_day]["gates"]["G2_health"] == "FAIL"

    # CLI must exit 1 on mismatch
    d1_path = tmp_path / "d1.json"
    manual_path = tmp_path / "manual.json"
    policy_path = tmp_path / "policy.json"
    out_path = tmp_path / "out.json"
    d1_path.write_text(json.dumps(d1_ev), encoding="utf-8")
    manual_path.write_text(json.dumps(_manual()), encoding="utf-8")
    policy_path.write_text(json.dumps(POLICY), encoding="utf-8")
    cli_pg = _make_pg_reader(post_world, monkeypatch)
    monkeypatch.setattr(collect, "_live_sources", lambda: (cli_pg, post_world.kv_get))
    monkeypatch.setattr(collect, "_default_read_manifest", _fake_manifest)
    monkeypatch.setattr(collect, "_default_read_merged_at", _fake_merged_at)

    class _Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return post_now

    monkeypatch.setattr(collect, "datetime", _Clock)
    rc = collect.main([
        "--manual", str(manual_path),
        "--policy", str(policy_path),
        "--verify-history-against-d1", str(d1_path),
        "--out", str(out_path),
    ])
    assert rc == 1


@pytest.mark.parametrize(
    "case,expected_gate,expected_field",
    [
        ("g1_missing_plan", "G1_identity", "paper_day_present"),
        ("g2_evening_chain", "G2_health", "evening_chain_incomplete"),
        ("g2_scope_violation", "G2_health", "paper_execution_scope_violation"),
        ("g4_missing_order", "G4_net_excess", "one_way_turnover"),
        ("g4_nav_drift", "G4_net_excess", "paper_account_return"),
    ],
)
def test_verify_history_against_d1_catches_single_gate_mismatch(monkeypatch, case, expected_gate, expected_field):
    target_day = "2027-01-05"
    pre_world = SqliteDomainWorld(CUTOVER_BEFORE_END)
    if case == "g2_scope_violation":
        pre_world.dbs["ops"].execute(
            "INSERT INTO pipeline_stage_runs VALUES (?,'verify','clock_regression detected')",
            [target_day],
        )
    elif case == "g4_missing_order":
        pre_world.dbs["paper"].execute(
            "INSERT INTO paper_orders VALUES (1,1,'buy',100,500.0,71.25,0.0,?)",
            [f"{target_day} 01:15:00"],
        )
    d1_ev = _run_collect(_d1_reader(pre_world), pre_world.kv_get, now=datetime(2027, 1, 8, 13, 0, tzinfo=timezone.utc))

    post_world = SqliteDomainWorld(AS_OF_POST)
    if case == "g1_missing_plan":
        post_world.dbs["paper"].execute("DELETE FROM l4_portfolio_plans_v1 WHERE plan_id=?", [f"plan-{target_day}"])
    elif case == "g2_evening_chain":
        post_world.dbs["ops"].execute(
            "UPDATE scheduler_execution_tickets_v1 SET status='error' WHERE business_date=?", [target_day]
        )
    elif case == "g4_nav_drift":
        post_world.dbs["paper"].execute(
            "UPDATE paper_daily_snapshots SET total_value = total_value + 5000.0 WHERE date=?", [target_day]
        )

    pg_reader = _make_pg_reader(post_world, monkeypatch)
    report = collect.verify_history_against_d1(
        policy=POLICY,
        manual=_manual(),
        d1_evidence=d1_ev,
        query=pg_reader,
        kv_get=post_world.kv_get,
        now=datetime(2027, 1, 11, 13, 0, tzinfo=timezone.utc),
        read_manifest=_fake_manifest,
        read_merged_at=_fake_merged_at,
    )
    pg_reader.close()

    assert report["overall"] == "FAIL"
    assert report["d1_queries_executed"] == 0
    matched = [
        m for m in report["mismatches"]
        if m["date"] == target_day and m["gate"] == expected_gate and m["field"] == expected_field
    ]
    assert matched, f"Expected mismatch ({target_day}, {expected_gate}, {expected_field}), got {report['mismatches']}"


def test_verify_history_against_d1_refuses_non_pg_routing_and_non_d1_baseline():
    pre_world = SqliteDomainWorld(CUTOVER_BEFORE_END)
    d1_ev = _run_collect(_d1_reader(pre_world), pre_world.kv_get, now=datetime(2027, 1, 8, 13, 0, tzinfo=timezone.utc))
    post_now = datetime(2027, 1, 11, 13, 0, tzinfo=timezone.utc)

    # 1. Domain still on D1 -> refused before any query (0 D1 reads!)
    still_d1 = _d1_reader(SqliteDomainWorld(AS_OF_POST))
    rep_d1 = collect.verify_history_against_d1(
        policy=POLICY,
        manual=_manual(),
        d1_evidence=d1_ev,
        query=still_d1,
        kv_get=pre_world.kv_get,
        now=post_now,
        read_manifest=_fake_manifest,
        read_merged_at=_fake_merged_at,
    )
    assert rep_d1["overall"] == "FAIL"
    assert rep_d1["d1_queries_executed"] == 0
    assert still_d1.total_d1_queries == 0
    assert any(e.startswith("domain_not_on_cloudsql:") for e in rep_d1["errors"])

    # 2. Passing a cloudsql receipt as D1 baseline -> refused fail-closed!
    fake_pg_ev = {**copy.deepcopy(d1_ev), "data_source": "cloudsql"}
    rep_src = collect.verify_history_against_d1(
        policy=POLICY,
        manual=_manual(),
        d1_evidence=fake_pg_ev,
        query=still_d1,
        kv_get=pre_world.kv_get,
        now=post_now,
        read_manifest=_fake_manifest,
        read_merged_at=_fake_merged_at,
    )
    assert rep_src["overall"] == "FAIL"
    assert "d1_evidence_not_from_d1:cloudsql" in rep_src["errors"]
    still_d1.close()

    # 3. PG disconnected during history verification -> overall=FAIL, 0 D1 reads!
    down_world = SqliteDomainWorld(AS_OF_POST)
    for dom in collect.COLLECTOR_DOMAINS:
        down_world.kv[f"db:routing:v1:{dom}"] = json.dumps({"mode": "pg_native"})
    r_down = live_db.RoutedReadOnlyDbReader(
        collect.COLLECTOR_DOMAINS,
        kv_get=down_world.kv_get,
        d1_query_factory=down_world.make_d1_factory(),
        pg_connect_fn=lambda: (_ for _ in ()).throw(ConnectionRefusedError("pg_down")),
    )
    rep_down = collect.verify_history_against_d1(
        policy=POLICY,
        manual=_manual(),
        d1_evidence=d1_ev,
        query=r_down,
        kv_get=down_world.kv_get,
        now=post_now,
        read_manifest=_fake_manifest,
        read_merged_at=_fake_merged_at,
    )
    r_down.close()
    assert rep_down["overall"] == "FAIL"
    assert rep_down["d1_queries_executed"] == 0
    assert r_down.total_d1_queries == 0
    assert rep_down["not_received_days"]


# ---- CR r2 regressions: history parity must not PASS on days or fields it never compared ----


def _history_receipt(world: SqliteDomainWorld, *, now: datetime | None = None) -> dict[str, Any]:
    return _run_collect(_d1_reader(world), world.kv_get, now=now or datetime(2027, 1, 8, 13, 0, tzinfo=timezone.utc))


def _verify_history(monkeypatch, d1_ev: dict[str, Any], world: SqliteDomainWorld, **kwargs: Any) -> dict[str, Any]:
    reader = _make_pg_reader(world, monkeypatch)
    try:
        return collect.verify_history_against_d1(
            policy=POLICY,
            manual=_manual(),
            d1_evidence=d1_ev,
            query=reader,
            kv_get=world.kv_get,
            now=datetime(2027, 1, 11, 13, 0, tzinfo=timezone.utc),
            read_manifest=_fake_manifest,
            read_merged_at=_fake_merged_at,
            **kwargs,
        )
    finally:
        reader.close()


def test_verify_history_refuses_a_receipt_that_stops_before_the_required_range(monkeypatch):
    d1_ev = _history_receipt(
        SqliteDomainWorld(CUTOVER_BEFORE_END), now=datetime(2026, 12, 30, 13, 0, tzinfo=timezone.utc))
    post = SqliteDomainWorld(AS_OF_POST)
    post.dbs["ops"].execute(
        "UPDATE scheduler_execution_tickets_v1 SET status='error' WHERE business_date>='2026-12-31'")
    report = _verify_history(monkeypatch, d1_ev, post)
    assert report["overall"] == "FAIL"
    assert report["errors"] == [
        "history_range_outside_d1_receipt:2026-12-24..2027-01-08!=2026-12-24..2026-12-30"]


def test_verify_history_reports_a_d1_day_the_current_calendar_dropped(monkeypatch):
    pre = SqliteDomainWorld(CUTOVER_BEFORE_END)
    pre.dbs["ops"].execute(
        "UPDATE scheduler_execution_tickets_v1 SET status='error' WHERE business_date=?", [CUTOVER_BEFORE_END])
    post = SqliteDomainWorld(AS_OF_POST)
    post.kv[f"holiday:{CUTOVER_BEFORE_END}"] = "1"
    report = _verify_history(monkeypatch, _history_receipt(pre), post)
    assert report["overall"] == "FAIL"
    assert report["mismatches"] == [{
        "date": CUTOVER_BEFORE_END, "gate": "calendar", "field": "trading_day", "d1_value": True, "pg_value": False}]


def test_verify_history_fails_when_neither_side_has_gross_excess(monkeypatch):
    day = "2027-01-05"
    pre, post = SqliteDomainWorld(CUTOVER_BEFORE_END), SqliteDomainWorld(AS_OF_POST)
    for world in (pre, post):
        world.dbs["paper"].execute("UPDATE paper_daily_snapshots SET benchmark_value=NULL WHERE date=?", [day])
    report = _verify_history(monkeypatch, _history_receipt(pre), post)
    assert report["overall"] == "FAIL"
    assert {(m["gate"], m["field"]) for m in report["mismatches"]} == {("G4_net_excess", "gross_excess")}
    assert day in {m["date"] for m in report["mismatches"]}
    assert f"benchmark_missing:{day}" in report["gaps"]


def test_verify_history_fails_on_a_health_field_only_one_side_has(monkeypatch):
    d1_ev = _history_receipt(SqliteDomainWorld(CUTOVER_BEFORE_END))
    d1_ev["paper_days"][2]["health"]["another_counter"] = 1
    report = _verify_history(monkeypatch, d1_ev, SqliteDomainWorld(AS_OF_POST))
    assert report["overall"] == "FAIL"
    assert [m["field"] for m in report["mismatches"]] == ["another_counter"]


@pytest.mark.parametrize("field", ["paper_days", "net_excess_days"])
def test_verify_history_refuses_a_receipt_with_a_duplicate_day(monkeypatch, field):
    d1_ev = _history_receipt(SqliteDomainWorld(CUTOVER_BEFORE_END))
    d1_ev[field].append(copy.deepcopy(d1_ev[field][3]))
    report = _verify_history(monkeypatch, d1_ev, SqliteDomainWorld(AS_OF_POST))
    assert report["overall"] == "FAIL"
    assert report["errors"] == [f"d1_evidence_duplicate_date:{field}:{d1_ev[field][3]['date']}"]


def test_default_pg_connect_fails_closed_without_pg_mirror_on_modal_and_never_falls_back_to_d1(monkeypatch):
    """CR r3 #2: Modal containers lack pg_mirror; default_pg_connect must fail closed, never read D1."""
    for env_key in ("PG_RO_DSN", "CLOUDSQL_RO_DSN", "CLOUDSQL_PG_DSN", "CLOUDSQL_DSN", "CLOUD_RUN_JOB", "K_SERVICE"):
        monkeypatch.delenv(env_key, raising=False)
    monkeypatch.setitem(sys.modules, "pg_mirror", None)
    monkeypatch.setitem(sys.modules, "pg_mirror.connect", None)

    with pytest.raises(RuntimeError, match="pg_dsn_not_configured"):
        live_db.default_pg_connect()

    # Inside Cloud Run without pg_mirror packaged -> also fails closed with explicit error.
    monkeypatch.setenv("CLOUD_RUN_JOB", "r4-gate-check")
    with pytest.raises(RuntimeError, match="pg_mirror_unavailable"):
        live_db.default_pg_connect()

    # RoutedReadOnlyDbReader routing to Cloud SQL fails closed with 0 D1 calls.
    d1_calls: list[tuple[str, str]] = []
    kv = {"db:routing:v1:paper": '{"mode":"pg_only"}'}
    reader = live_db.RoutedReadOnlyDbReader(
        ("paper",),
        kv_get=kv.get,
        d1_query_factory=lambda dom: lambda sql, params: d1_calls.append((dom, sql)) or [],
    )
    with pytest.raises(live_db.DomainReadUnavailableError):
        reader("paper", "SELECT 1", [])
    assert d1_calls == []
    assert reader.d1_query_count_by_domain["paper"] == 0
    assert reader.pg_query_count_by_domain["paper"] == 0
