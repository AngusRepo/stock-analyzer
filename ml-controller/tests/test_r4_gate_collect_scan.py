"""Card #629 PR-5 (#594 collector SCAN): verify ops/execution EXPLAIN QUERY PLAN uses index SEARCH with 0 SCAN."""
from __future__ import annotations

import hashlib
import importlib.util
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pytest

from services.d1_domain_client import _assert_shadow_read_only_sql
from services.live_account_snapshot import _canonical

ROOT = Path(__file__).resolve().parents[2]


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / f"tools/live/{name}.py")
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


collect = _load("r4_gate_collect")


def _explain(con: sqlite3.Connection, sql: str, params: list) -> list[str]:
    return [str(r[3]) for r in con.execute(f"EXPLAIN QUERY PLAN {sql}", params).fetchall()]


def _make_obs(scope: str, request_id: str, observed_at: str) -> dict:
    payload = {
        "schema_version": "live-account-observation-v1",
        "account_scope": scope,
        "request_id": request_id,
        "observed_at": observed_at,
        "positions": [],
    }
    return {**payload, "sha256": hashlib.sha256(_canonical(payload).encode()).hexdigest()}


def test_collector_ops_and_execution_queries_explain_as_index_search_zero_scan():
    ops = sqlite3.connect(":memory:")
    ops.executescript((ROOT / "worker" / "domain-schemas" / "ops.sql").read_text(encoding="utf-8"))
    exe = sqlite3.connect(":memory:")
    exe.executescript(
        (ROOT / "worker" / "domain-migrations" / "execution" / "0006_live_account_observations.sql").read_text(
            encoding="utf-8"
        )
    )
    try:
        like = " OR ".join("last_error LIKE ?" for _ in collect.SCOPE_ERROR_MARKERS)
        params = ["2026-12-08", *(f"%{m}%" for m in collect.SCOPE_ERROR_MARKERS)]

        # 1a. pipeline_stage_runs: PRIMARY KEY(business_date, stage) -> SEARCH
        stage_sql = f"SELECT COUNT(*) AS n FROM pipeline_stage_runs WHERE business_date=? AND ({like})"
        _assert_shadow_read_only_sql(stage_sql)
        stage_plan = _explain(ops, stage_sql, params)
        assert any("SEARCH pipeline_stage_runs USING INDEX" in line for line in stage_plan), stage_plan
        assert not any("SCAN pipeline_stage_runs" in line for line in stage_plan), stage_plan

        # 1b. scheduler_execution_tickets_v1: status IN ('error','blocked') AND business_date=? -> SEARCH
        ticket_sql = f"{collect.TICKET_SCOPE_VIOLATIONS_SQL_PREFIX}{like})"
        _assert_shadow_read_only_sql(ticket_sql)
        assert "status IN ('error','blocked')" in ticket_sql
        ticket_plan = _explain(ops, ticket_sql, params)
        assert any(
            "SEARCH scheduler_execution_tickets_v1 USING INDEX idx_scheduler_execution_tickets_status" in line
            for line in ticket_plan
        ), ticket_plan
        assert not any("SCAN scheduler_execution_tickets_v1" in line for line in ticket_plan), ticket_plan

        # 2a. live_account_observations_v1 scope skip-scan (FIRST & NEXT) -> COVERING INDEX SEARCH (0 table SCAN)
        for scope_sql, scope_params in (
            (collect.ACCOUNT_OBSERVATION_FIRST_SCOPE_SQL,
             [collect.LIVE_ACCOUNT_SCOPE_PREFIX, collect.LIVE_ACCOUNT_SCOPE_UPPER]),
            (collect.ACCOUNT_OBSERVATION_NEXT_SCOPE_SQL,
             ["live:sinopac:" + "a" * 64, collect.LIVE_ACCOUNT_SCOPE_UPPER]),
        ):
            assert scope_sql.lstrip().upper().startswith("SELECT")
            _assert_shadow_read_only_sql(scope_sql)
            scopes_plan = _explain(exe, scope_sql, scope_params)
            assert any(
                "SEARCH live_account_observations_v1 USING COVERING INDEX idx_live_account_observations_time" in line
                for line in scopes_plan
            ), scopes_plan
            assert not any("SCAN" in line for line in scopes_plan), scopes_plan

        # 2b. live_account_observations_v1 per-scope latest -> INDEX SEARCH (0 SCAN, 0 TEMP B-TREE)
        _assert_shadow_read_only_sql(collect.ACCOUNT_OBSERVATION_LATEST_SQL)
        assert "WHERE account_scope=?" in collect.ACCOUNT_OBSERVATION_LATEST_SQL
        latest_plan = _explain(exe, collect.ACCOUNT_OBSERVATION_LATEST_SQL, ["live:sinopac:" + "f" * 64])
        assert any(
            "SEARCH live_account_observations_v1 USING INDEX idx_live_account_observations_time" in line
            for line in latest_plan
        ), latest_plan
        assert not any("SCAN live_account_observations_v1" in line for line in latest_plan), latest_plan
        assert not any("TEMP B-TREE" in line for line in latest_plan), latest_plan
    finally:
        ops.close()
        exe.close()


def test_account_observation_uses_explicit_scope_directly_and_stays_read_only():
    exe = sqlite3.connect(":memory:")
    exe.row_factory = sqlite3.Row
    exe.executescript(
        (ROOT / "worker" / "domain-migrations" / "execution" / "0006_live_account_observations.sql").read_text(
            encoding="utf-8"
        )
    )
    scope_a = "live:sinopac:" + "a" * 64
    scope_b = "live:sinopac:" + "b" * 64
    obs_a1 = _make_obs(scope_a, "req-a1", "2026-12-07T05:00:00+00:00")
    obs_a2 = _make_obs(scope_a, "req-a2", "2026-12-08T05:00:00+00:00")
    obs_b1 = _make_obs(scope_b, "req-b1", "2026-12-09T05:00:00+00:00")
    for obs in (obs_a1, obs_a2, obs_b1):
        exe.execute(
            "INSERT INTO live_account_observations_v1 VALUES (?,?,?,?,?)",
            [obs["account_scope"], obs["request_id"], obs["observed_at"], obs["sha256"], json.dumps(obs)],
        )

    queries: list[tuple[str, list]] = []

    def q(domain: str, sql: str, params: list):
        assert domain == "execution"
        _assert_shadow_read_only_sql(sql)
        queries.append((sql, list(params)))
        return [dict(r) for r in exe.execute(sql, params).fetchall()]

    # Explicit scope in manual -> single WHERE account_scope=? query (no skip-scan needed) + store.get
    c_explicit = collect.Collector(
        policy={},
        manual={"account_scope": scope_a},
        query=q,
        kv_get=lambda _k: None,
        now=datetime(2026, 12, 9, 13, 0, tzinfo=timezone.utc),
    )
    res_a = c_explicit.account_observation()
    assert res_a is not None
    assert res_a["account_scope"] == scope_a
    assert res_a["request_id"] == "req-a2"
    assert any("WHERE account_scope=?" in sql and params == [scope_a] for sql, params in queries)
    assert not any("MIN(account_scope)" in sql for sql, _ in queries)

    # Without explicit scope -> skip-scan discovers both scopes, picks latest overall (scope_b req-b1)
    queries.clear()
    c_auto = collect.Collector(
        policy={},
        manual={},
        query=q,
        kv_get=lambda _k: None,
        now=datetime(2026, 12, 9, 13, 0, tzinfo=timezone.utc),
    )
    res_latest = c_auto.account_observation()
    assert res_latest is not None
    assert res_latest["account_scope"] == scope_b
    assert res_latest["request_id"] == "req-b1"
    assert any("MIN(account_scope)" in sql for sql, _ in queries)
    assert all(sql.lstrip().upper().startswith("SELECT") for sql, _ in queries)

    # Invalid explicit scope -> fails closed with gap and 0 queries
    queries.clear()
    c_bad = collect.Collector(
        policy={},
        manual={"account_scope": "paper:bad"},
        query=q,
        kv_get=lambda _k: None,
        now=datetime(2026, 12, 9, 13, 0, tzinfo=timezone.utc),
    )
    assert c_bad.account_observation() is None
    assert "live_account_scope_invalid" in c_bad.gaps
    assert queries == []
    exe.close()


def test_scope_violations_counts_error_and_blocked_tickets_and_uses_indexed_query():
    ops = sqlite3.connect(":memory:")
    ops.row_factory = sqlite3.Row
    ops.executescript((ROOT / "worker" / "domain-schemas" / "ops.sql").read_text(encoding="utf-8"))
    ops.execute(
        "INSERT INTO scheduler_execution_tickets_v1 "
        "(ticket_id,dedupe_key,root_ticket_id,scheduler_job_id,task,business_date,run_id,attempt_id,"
        "ticket_kind,status,status_authority,payload_checksum,last_error) VALUES "
        "('t1','dk1','t1','paper-x','paper','2026-12-08','r1','a1','logical_child','error','scheduler_http','c1','clock_regression'),"
        "('t2','dk2','t2','paper-y','paper','2026-12-08','r2','a1','logical_child','blocked','scheduler_http','c2','paper_execution_scope_missing'),"
        "('t3','dk3','t3','paper-z','paper','2026-12-08','r3','a1','logical_child','success','scheduler_http','c3',NULL)"
    )

    seen_sql: list[str] = []

    def q(domain: str, sql: str, params: list):
        assert domain == "ops"
        seen_sql.append(sql)
        return [dict(r) for r in ops.execute(sql, params).fetchall()]

    c = collect.Collector(
        policy={},
        manual={},
        query=q,
        kv_get=lambda _k: None,
        now=datetime(2026, 12, 8, 13, 0, tzinfo=timezone.utc),
    )
    assert c.scope_violations("2026-12-08") == 2
    assert any("status IN ('error','blocked')" in sql for sql in seen_sql)
    ops.close()


def test_card_949_pending_buys_and_same_evening_stages_explain_index_only_zero_scan():
    """Card #949 #1/#2: real-schema EXPLAIN QUERY PLAN proves index-only SEARCH and zero SCAN for
    pending_buys_after_0845 and ops_chain_stage_state_v1 same-evening stages queries."""
    paper = sqlite3.connect(":memory:")
    paper.executescript((ROOT / "worker" / "domain-schemas" / "paper.sql").read_text(encoding="utf-8"))
    ops = sqlite3.connect(":memory:")
    ops.executescript((ROOT / "worker" / "domain-schemas" / "ops.sql").read_text(encoding="utf-8"))
    # ops_chain_stage_state_v1 (production DDL from worker/domain-migrations/ops/0027_ops_chain_stage_state.sql).
    ops.executescript(
        """
        CREATE TABLE IF NOT EXISTS ops_chain_stage_state_v1 (
          business_date TEXT NOT NULL,
          chain_id TEXT NOT NULL,
          stage_id TEXT NOT NULL,
          status TEXT NOT NULL CHECK(status IN ('pending','running','success','error','skipped','blocked')),
          optional INTEGER NOT NULL DEFAULT 0,
          expected_by TEXT,
          attempt INTEGER NOT NULL DEFAULT 0,
          root_ticket_id TEXT,
          ticket_id TEXT,
          run_id TEXT,
          execution_name TEXT,
          summary TEXT,
          error TEXT,
          started_at TEXT,
          completed_at TEXT,
          heartbeat_at TEXT,
          updated_at TEXT NOT NULL,
          PRIMARY KEY (business_date, chain_id, stage_id)
        ) WITHOUT ROWID;
        """
    )
    try:
        # 1. pending_buys_after_0845: must use trade_date + run_id indexes only, zero SCAN.
        _assert_shadow_read_only_sql(collect.PENDING_BUYS_AFTER_0845_SQL)
        pb_plan = _explain(paper, collect.PENDING_BUYS_AFTER_0845_SQL, ["2026-12-24", "2026-12-24 00:45:00"])
        assert any(
            "SEARCH r USING" in line and "idx_pending_buy_runs_trade_date" in line for line in pb_plan
        ), pb_plan
        assert any(
            "SEARCH i USING INDEX idx_pending_buy_items_run" in line for line in pb_plan
        ), pb_plan
        assert not any("SCAN" in line for line in pb_plan), pb_plan

        # 2. ops_chain_stage_state_v1 same-evening stages (10 required + pipeline & recommendation):
        #    single PRIMARY KEY lookup, zero SCAN.
        _assert_shadow_read_only_sql(collect.SAME_EVENING_STAGES_SQL)
        assert "pipeline" in collect.SAME_EVENING_QUERY_STAGES
        assert "recommendation" in collect.SAME_EVENING_QUERY_STAGES
        assert len(collect.SAME_EVENING_QUERY_STAGES) == 12
        stages_params = [
            "2026-12-24",
            *collect.SAME_EVENING_CHAIN_IDS,
            *collect.SAME_EVENING_QUERY_STAGES,
        ]
        stages_plan = _explain(ops, collect.SAME_EVENING_STAGES_SQL, stages_params)
        assert any(
            "SEARCH ops_chain_stage_state_v1 USING PRIMARY KEY" in line for line in stages_plan
        ), stages_plan
        assert not any("SCAN" in line for line in stages_plan), stages_plan
    finally:
        paper.close()
        ops.close()
