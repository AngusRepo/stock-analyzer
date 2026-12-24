"""M12 collector (policy v2): read-only sources in, an r4-gate-evidence-v1 bundle out; gaps fail closed."""

from __future__ import annotations

import copy
import hashlib
import importlib.util
import json
import os
import sqlite3
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import pytest

from services.live_account_snapshot import _canonical

ROOT = Path(__file__).resolve().parents[2]


def _load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / f"tools/live/{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


collect = _load("r4_gate_collect")
gate = collect.gate

DRAFT = json.loads((ROOT / "docs/live/r4_gate_policy_v2.json").read_text())
OFFICIAL = "2026-11-26"
TYPHOON = "2026-11-20"
START = "2026-11-09"
POLICY = {
    **copy.deepcopy(DRAFT),
    "status": "frozen",
    "paper": {**DRAFT["paper"], "count_floor": START},
    "calendar": {**DRAFT["calendar"], "official_closures": [OFFICIAL]},
}
NOW = datetime(2026, 12, 8, 13, 0, tzinfo=timezone.utc)  # 21:00 Taiwan time
WINDOW = gate.trading_days(START, "2026-12-08", {OFFICIAL, TYPHOON})
PREVIOUS = "2026-11-06"  # the session before START
L3 = {"artifact_id": "r33-a", "cohort_id": "c1", "payload_checksum": "p" * 8, "base_artifact_set_checksum": "b" * 8}
POLICY_ID = "e" * 64
COMMIT_1 = "1" * 40
COMMIT_2 = "2" * 40
RELEASE = {
    "effective_from": "2026-11-01",
    "grant_key": "ml:active8:paper_runtime_approval:v1:slice-a",
    "execution_owner_version": "native-v7",
    "manifest_commit": COMMIT_1,
    "authorization": "Wei 2026-11-01 AQ: go on slice-a",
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

DEFAULT_MANIFESTS = {
    COMMIT_1: {
        "runtime_admission": RELEASE["grant_key"],
        "execution_owner_version": RELEASE["execution_owner_version"],
        "authorization": RELEASE["authorization"],
    },
    COMMIT_2: {
        "runtime_admission": RELEASE["grant_key"],
        "execution_owner_version": "native-v8",
        "authorization": "Wei 2026-11-23 AQ: go on v8",
    },
}

DEFAULT_MERGED_AT = {
    COMMIT_1: "2026-10-31T18:00:00+08:00",
    COMMIT_2: "2026-11-22T18:00:00+08:00",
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
  commission REAL, tax REAL, created_at TEXT);""",
    "ops": """
CREATE TABLE pipeline_stage_runs (business_date TEXT, stage TEXT, last_error TEXT);
CREATE TABLE scheduler_execution_tickets_v1 (ticket_id TEXT PRIMARY KEY, scheduler_job_id TEXT, business_date TEXT,
  ticket_kind TEXT, status TEXT, last_error TEXT, updated_at TEXT);
CREATE TABLE ops_chain_stage_state_v1 (business_date TEXT NOT NULL, chain_id TEXT NOT NULL, stage_id TEXT NOT NULL,
  status TEXT NOT NULL, PRIMARY KEY (business_date, chain_id, stage_id)) WITHOUT ROWID;""",
    "execution": """
CREATE TABLE live_account_observations_v1 (account_scope TEXT, request_id TEXT, observed_at TEXT, sha256 TEXT,
  payload_json TEXT);""",
}


def _observation():
    payload = {"schema_version": "live-account-observation-v1", "account_scope": "live:sinopac:" + "f" * 64,
               "request_id": "live-intake-x", "observed_at": "2026-12-08T05:00:00+00:00", "positions": []}
    return {**payload, "sha256": hashlib.sha256(_canonical(payload).encode()).hexdigest()}


class World:
    def __init__(self):
        self.dbs = {domain: sqlite3.connect(":memory:") for domain in DDL}
        for domain, ddl in DDL.items():
            self.dbs[domain].row_factory = sqlite3.Row
            self.dbs[domain].executescript(ddl)
        self.sql: list[tuple[str, str]] = []
        self.kv = {f"holiday:{TYPHOON}": json.dumps({"source": "twse_adhoc", "title": "颱風停止上班"}),
                   f"holiday:{OFFICIAL}": "1",
                   "trading:config": json.dumps({"fees": {"commission": 0.001425, "tax": 0.003, "minCommission": 20}}),
                   "trading:live_config": json.dumps({"mode": "paper", "pause": {"enabled": False},
                                                      "capital_source": "broker_nav_authoritative_marks"})}
        self.kv_reads: list[str] = []
        sessions = [PREVIOUS, *WINDOW]
        nav = 1_000_000.0
        for i, day in enumerate(sessions):
            self.run("paper", "INSERT INTO paper_daily_snapshots VALUES (1,?,?,?,?)",
                     [day, nav, 100 + i * 0.1, 20000 + i])
            nav *= 1.002
            if day == PREVIOUS:
                continue
            self.plan(sessions[i - 1], f"plan-{day}")
            self.run("paper", "INSERT INTO paper_execution_events (account_id,trade_date,event_type,status,reason,"
                              "detail_json) VALUES (1,?,'snapshot_audit','verified','dated_marks_complete',?)",
                     [day, json.dumps({"mark_evidence": {"2330": {"price": 1000, "price_date": day,
                                                                   "quote_time": f"{day}T05:30:00Z"},
                                                          "6488": {"price": 50, "price_date": day,
                                                                   "quote_time": None, "observed_at": None}}})])
            self.run("ops", "INSERT INTO scheduler_execution_tickets_v1 VALUES (?, 'evening-chain', ?, "
                            "'physical_root', 'success', NULL, ?)", [f"root-{day}", day, f"{day} 14:00:00"])
        self.run("execution", "INSERT INTO live_account_observations_v1 VALUES (?,?,?,?,?)",
                 [_observation()["account_scope"], "live-intake-x", "2026-12-08T05:00:00+00:00",
                  _observation()["sha256"], json.dumps(_observation())])

    def run(self, domain, sql, params=()):
        self.dbs[domain].execute(sql, list(params))

    def plan(self, signal_date, plan_id, l3=L3, policy=POLICY_ID, activated=1):
        self.run("paper", "INSERT INTO l4_portfolio_plans_v1 (plan_id,account_id,signal_date,policy_identity,"
                          "activated,payload_json) VALUES (?,1,?,?,?,?)",
                 [plan_id, signal_date, policy, activated, json.dumps({"l3_identity": l3})])

    def query(self, domain, sql, params):
        self.sql.append((domain, sql))
        return [dict(r) for r in self.dbs[domain].execute(sql, params).fetchall()]

    def kv_get(self, key):
        self.kv_reads.append(key)
        return self.kv.get(key)


def _signal():
    def wiggle(i, base):
        return base + (0.002 if i % 2 else -0.002)
    return {"oos_days": [{"date": d, "tails": {"1.5": wiggle(i, 0.008), "2.0": wiggle(i, 0.010)}}
                         for i, d in enumerate(WINDOW)],
            "oof": {"1.5": {"point": 0.007, "ci_low": 0.005, "ci_high": 0.009},
                    "2.0": {"point": 0.009, "ci_low": 0.006, "ci_high": 0.012}}}


def _manual(**changes):
    manual = {
        "slice_a_identity": copy.deepcopy(SLICE_A),
        "release_timeline": [dict(RELEASE)],
        "ad_hoc_closures_confirmed": [{"date": TYPHOON, "wei_confirmed": True, "reason": "typhoon closure"}],
        "allocator_decisions": {k: {"decided_by": "wei", "receipt_ref": f"DECISIONS#{k}", "decided_at": WINDOW[0]}
                                for k in POLICY["allocator_decisions_required"]},
        "live_tests": {"release_sha": "a" * 40,
                       "results": {k: {"status": "pass", "release_sha": "a" * 40} for k in POLICY["live_tests_required"]},
                       "T8": {"wei_receipt_sha256": "b" * 64},
                       "T9": {"receipt_sha256": "c" * 64, "orders_submitted": 0, "gateway_submit_flag": "0"}},
        "slippage_band": {"artifact_sha256": "9" * 64},
        "net_excess_benchmark": "benchmark_value",
    }
    manual.update(changes)
    return manual


def _fake_read_manifest(manifests=None):
    store = DEFAULT_MANIFESTS if manifests is None else manifests

    def _read(commit: str):
        if commit not in store:
            raise FileNotFoundError(f"commit not found: {commit}")
        return store[commit]

    return _read


def _fake_read_merged_at(merged_times=None):
    store = DEFAULT_MERGED_AT if merged_times is None else merged_times

    def _read(commit: str) -> str:
        if commit not in store:
            raise RuntimeError(f"commit not merged into main: {commit}")
        return store[commit]

    return _read


def _fake_verify_main_commit(known_commits=None, manifests=None):
    allowed = set(DEFAULT_MERGED_AT) if known_commits is None else set(known_commits)
    store = DEFAULT_MANIFESTS if manifests is None else manifests

    def _verify(commit: str, grant_key: str, execution_owner_version: str) -> None:
        if commit not in allowed:
            raise RuntimeError(f"main_sha_not_in_main:{commit}")
        manifest = store.get(commit)
        if (
            not isinstance(manifest, dict)
            or manifest.get("runtime_admission") != grant_key
            or manifest.get("execution_owner_version") != execution_owner_version
        ):
            raise RuntimeError(f"main_sha_manifest_mismatch:{commit}")

    return _verify


def _collect(world=None, manual=None, signal="default", now=NOW, read_manifest=None, read_merged_at=None,
             verify_main_commit=None, calendar_start="default"):
    world = world or World()
    collector = collect.Collector(
        policy=POLICY,
        manual=manual if manual is not None else _manual(),
        signal=_signal() if signal == "default" else signal,
        query=world.query,
        kv_get=world.kv_get,
        now=now,
        read_manifest=read_manifest if read_manifest is not None else _fake_read_manifest(),
        read_merged_at=read_merged_at if read_merged_at is not None else _fake_read_merged_at(),
        verify_main_commit=verify_main_commit if verify_main_commit is not None else _fake_verify_main_commit(),
    )
    start_arg = START if calendar_start == "default" else calendar_start
    return collector.collect(start_arg), collector, world


def _gate(evidence):
    return gate.evaluate(POLICY, evidence, NOW, gate.sha256_of(POLICY))


def _statuses(receipt):
    return {name: g["status"] for name, g in receipt["gates"].items()}


def test_a_full_collection_meets_every_gate_except_the_undefined_t3_counter():
    evidence, collector, world = _collect(calendar_start=None)
    assert collector.gaps == ["health_undefined:ledger_cross_write"]
    assert evidence["calendar_start"] == START
    assert evidence["as_of"] == WINDOW[-1] and len(evidence["paper_days"]) == 20
    assert evidence["ad_hoc_closures"] == [{"date": TYPHOON, "wei_confirmed": True, "reason": "typhoon closure"}]
    assert evidence["paper_days"][0]["identity"] == SLICE_A_ID
    assert evidence["release_timeline"] == [{**RELEASE, "merged_at": DEFAULT_MERGED_AT[COMMIT_1]}]
    assert "release_timeline (grant/owner/authorization, verified against manifest_commit)" in evidence["collector"]["manual_fields"]
    assert all(set(d["health"].values()) == {0} for d in evidence["paper_days"])
    receipt = _gate(evidence)
    assert _statuses(receipt) == {"policy": "PASS", "G1_identity": "PASS", "G2_health": "FAIL", "G3_signal": "PASS",
                                  "G4_net_excess": "PASS", "G5_allocator": "PASS", "G6_live_tests": "PASS",
                                  "G7_config": "PASS"}
    assert "missing:ledger_cross_write" in receipt["gates"]["G2_health"]["error"]
    patched = copy.deepcopy(evidence)
    for day in patched["paper_days"]:
        day["health"]["ledger_cross_write"] = 0
    assert _gate(patched)["overall"] == "PASS"
    assert world.sql and all(sql.lstrip().upper().startswith("SELECT") for _, sql in world.sql)
    assert evidence["collector"]["manual_sha256"] == gate.sha256_of(_manual())
    json.dumps(evidence, allow_nan=False)


def test_release_timeline_authorization_mismatch_voids_entire_timeline():
    tampered = {**RELEASE, "authorization": "forged wei approval"}
    evidence, collector, _ = _collect(manual=_manual(release_timeline=[tampered]))
    assert f"release_timeline_unverified:{RELEASE['effective_from']}" in collector.gaps
    assert f"paper_day_identity_unavailable:{WINDOW[0]}:release_timeline_malformed" in collector.gaps
    assert evidence["paper_days"] == []
    assert evidence["release_timeline"] == []
    assert _gate(evidence)["gates"]["G1_identity"]["status"] == "FAIL"


def test_unreadable_manifest_commit_adds_unverified_gap_and_fails_closed():
    missing_commit = {**RELEASE, "manifest_commit": "f" * 40}
    evidence, collector, _ = _collect(manual=_manual(release_timeline=[missing_commit]))
    assert f"release_timeline_unverified:{RELEASE['effective_from']}" in collector.gaps
    assert evidence["paper_days"] == []
    assert evidence["release_timeline"] == []


def test_legacy_d12_receipt_format_adds_collector_gap():
    legacy = [{"from_identity_sha256": "1" * 64, "to_identity_sha256": "2" * 64, "wei_confirmed": True,
               "receipt_sha256": "3" * 64}]
    evidence, collector, _ = _collect(manual=_manual(d12_replay_receipts=legacy))
    assert evidence["d12_replay_receipts"] == legacy
    assert "d12_receipt_legacy_format:0" in collector.gaps


def test_explicit_calendar_start_different_from_slice_a_raises():
    with pytest.raises(ValueError, match="calendar_start_mismatch_slice_a"):
        _collect(calendar_start="2026-11-10")


def test_an_unconfirmed_holiday_kv_closure_is_listed_unconfirmed_and_fails_g1():
    manual = _manual(ad_hoc_closures_confirmed=[])
    evidence, collector, _ = _collect(manual=manual)
    assert evidence["ad_hoc_closures"] == [{"date": TYPHOON, "wei_confirmed": False,
                                            "reason": json.dumps({"source": "twse_adhoc", "title": "颱風停止上班"})}]
    assert f"ad_hoc_closure_unconfirmed:{TYPHOON}" in collector.gaps
    assert _gate(evidence)["gates"]["G1_identity"]["status"] == "FAIL"


def test_a_closure_before_the_window_only_shapes_the_lookback():
    world = World()
    world.kv[f"holiday:{PREVIOUS}"] = "1"
    world.plan("2026-11-05", "plan-lookback")
    world.run("paper", "INSERT INTO paper_daily_snapshots VALUES (1,'2026-11-05',1000000,100,20000)")
    world.run("paper", "DELETE FROM l4_portfolio_plans_v1 WHERE signal_date=?", [PREVIOUS])
    evidence, collector, _ = _collect(world)
    assert all(row["date"] >= START for row in evidence["ad_hoc_closures"])
    assert evidence["paper_days"][0]["date"] == START and not any("unconfirmed" in g for g in collector.gaps)


def test_a_wei_confirmed_closure_missing_from_holiday_kv_is_flagged():
    world = World()
    del world.kv[f"holiday:{TYPHOON}"]
    evidence, collector, _ = _collect(world)
    assert evidence["ad_hoc_closures"][0]["wei_confirmed"] is True
    assert collector.gaps[0] == f"ad_hoc_closure_not_in_holiday_kv:{TYPHOON}"


def test_as_of_is_the_latest_session_before_now():
    sunday = datetime(2026, 12, 6, 4, 0, tzinfo=timezone.utc)
    evidence, _, _ = _collect(now=sunday)
    assert evidence["as_of"] == "2026-12-04"


@pytest.mark.parametrize("change,day", [
    ("no_plan", "2026-11-16"),
    ("two_identities", "2026-11-16"),
    ("plan_without_l3", "2026-11-16"),
    ("inactive_plan", "2026-11-16"),
])
def test_a_day_without_one_clear_paper_identity_is_left_out(change, day):
    world = World()
    signal_date = WINDOW[WINDOW.index(day) - 1]
    if change == "no_plan":
        world.run("paper", "DELETE FROM l4_portfolio_plans_v1 WHERE signal_date=?", [signal_date])
    elif change == "two_identities":
        world.plan(signal_date, "plan-extra", policy="f" * 64)
    elif change == "plan_without_l3":
        world.run("paper", "UPDATE l4_portfolio_plans_v1 SET payload_json='{}' WHERE signal_date=?", [signal_date])
    else:
        world.run("paper", "UPDATE l4_portfolio_plans_v1 SET activated=0 WHERE signal_date=?", [signal_date])
    evidence, collector, _ = _collect(world)
    assert day not in {row["date"] for row in evidence["paper_days"]}
    assert any(g.startswith(f"paper_day_identity_unavailable:{day}") for g in collector.gaps)
    assert _gate(evidence)["gates"]["G1_identity"]["trading_days"] < 20


def test_the_release_timeline_sets_grant_and_owner_per_day():
    later = {
        **RELEASE,
        "effective_from": "2026-11-23",
        "execution_owner_version": "native-v8",
        "manifest_commit": COMMIT_2,
        "authorization": "Wei 2026-11-23 AQ: go on v8",
    }
    evidence, _, _ = _collect(manual=_manual(release_timeline=[RELEASE, later]))
    owners = {row["date"]: row["identity"]["execution_owner_version"] for row in evidence["paper_days"]}
    assert owners["2026-11-19"] == "native-v7" and owners["2026-11-23"] == "native-v8"
    g1 = _gate(evidence)["gates"]["G1_identity"]
    # Policy v2: execution_owner_version is a decision identity field; without native_execution_attest the count restarts.
    assert g1["status"] == "FAIL" and g1["first_day"] == "2026-11-23" and g1["start_reason"] == "unbridged_change"
    evidence, collector, _ = _collect(manual=_manual(release_timeline=[]))
    assert evidence["paper_days"] == [] and any("no_release" in g for g in collector.gaps)


def test_health_counters():
    world = World()
    d1, d2, d3, d4, d5 = WINDOW[1:6]
    # Card #949: all runs (including superseded) count toward each symbol's earliest created_at (MIN).
    # 2330 first appeared before 08:45 TW in superseded run 2 and was rewritten in ready run 1 -> 0;
    # 2317 first appeared at 08:45:01 TW -> 1; 2454 only appeared at 11:00 TW in superseded run 2 -> 1.
    world.run("paper", "INSERT INTO pending_buy_runs VALUES (1,?,'ready'),(2,?,'superseded')", [d1, d1])
    world.run("paper", "INSERT INTO pending_buy_items (run_id,symbol,created_at) VALUES "
                       "(2,'2330',?),(1,'2330',?),(1,'2317',?),(2,'2454',?)",
              [f"{d1} 00:44:59", f"{d1} 05:21:00", f"{d1} 00:45:01", f"{d1} 03:00:00"])
    world.run("paper", "UPDATE paper_execution_events SET detail_json=? WHERE trade_date=?",
              [json.dumps({"mark_evidence": {"2330": {"price_date": WINDOW[0]},
                                             "2317": {"price_date": d2, "quote_time": f"{d2}T16:30:00Z"},
                                             "2454": {"price_date": d2, "observed_at": "yesterday"},
                                             "3008": {"price_date": d2, "observed_at": f"{d2}T15:59:00"}}}), d2])
    world.run("paper", "INSERT INTO paper_execution_events (account_id,trade_date,event_type,status) "
                       "VALUES (1,?,'snapshot_audit','pending_valuation')", [d3])
    world.run("paper", "DELETE FROM paper_execution_events WHERE trade_date=?", [d4])
    world.run("ops", "INSERT INTO pipeline_stage_runs VALUES (?,'verify_v2','paper_execution_scope_incomplete:x')", [d5])
    world.run("ops", "INSERT INTO scheduler_execution_tickets_v1 VALUES ('t-x','paper-x',?,'logical_child','error',"
                     "'clock_regression',?)", [d5, f"{d5} 10:00:00"])
    world.run("ops", "INSERT INTO scheduler_execution_tickets_v1 VALUES ('root-late','evening-chain',?,'physical_root',"
                     "'error',NULL,?)", [d3, f"{d3} 15:00:00"])
    world.run("ops", "DELETE FROM scheduler_execution_tickets_v1 WHERE ticket_id=?", [f"root-{d4}"])
    evidence, _, _ = _collect(world)
    health = {row["date"]: row["health"] for row in evidence["paper_days"]}
    assert health[d1]["pending_buys_after_0845"] == 2
    assert health[d2]["nav_quote_date_mismatch"] == 3
    assert health[d3]["nav_quote_date_mismatch"] == 1 and health[d3]["evening_chain_incomplete"] == 1
    assert health[d4]["nav_quote_date_mismatch"] == 1 and health[d4]["evening_chain_incomplete"] == 1
    assert health[d5]["paper_execution_scope_violation"] == 2
    assert health[WINDOW[6]] == {k: 0 for k in health[WINDOW[6]]}


def test_turnover_return_and_gross_excess():
    world = World()
    day, before = WINDOW[1], WINDOW[0]
    world.run("paper", "INSERT INTO paper_orders (account_id,side,shares,price,commission,tax,created_at) VALUES "
                       "(1,'buy',1000,100,142.5,0,?),(1,'sell',500,200,142.5,300,?),(1,'buy',1,1,0,0,?),"
                       "(1,'buy',7,7,0,0,?),(2,'buy',9,9,0,0,?)",
              [f"{before} 16:00:00", f"{day} 15:59:59", f"{day} 16:00:00", f"{before} 15:59:59", f"{day} 02:00:00"])
    evidence, _, _ = _collect(world)
    row = next(r for r in evidence["net_excess_days"] if r["date"] == day)
    snaps = {r["date"]: r for r in world.query("paper", "SELECT * FROM paper_daily_snapshots", [])}
    prev_nav, nav = snaps[before]["total_value"], snaps[day]["total_value"]
    assert row["one_way_turnover"] == pytest.approx(200_000 / prev_nav)
    assert row["paper_account_return"] == pytest.approx(nav / prev_nav - 1)
    bench = snaps[day]["benchmark_value"] / snaps[before]["benchmark_value"] - 1
    assert row["gross_excess"] == pytest.approx(nav / prev_nav - 1 + 585 / prev_nav - bench)
    twii, _, _ = _collect(world, manual=_manual(net_excess_benchmark="twii_value"))
    twii_row = next(r for r in twii["net_excess_days"] if r["date"] == day)
    assert twii_row["gross_excess"] == pytest.approx(
        nav / prev_nav - 1 + 585 / prev_nav - (snaps[day]["twii_value"] / snaps[before]["twii_value"] - 1))


@pytest.mark.parametrize("benchmark", [None, "0050", "pool_mean"])
def test_without_a_decided_benchmark_there_is_no_gross_excess(benchmark):
    manual = _manual()
    manual.pop("net_excess_benchmark")
    if benchmark:
        manual["net_excess_benchmark"] = benchmark
    evidence, collector, _ = _collect(manual=manual)
    assert all("gross_excess" not in r for r in evidence["net_excess_days"])
    assert "net_excess_benchmark_undecided" in collector.gaps
    assert _gate(evidence)["gates"]["G4_net_excess"]["status"] == "FAIL"


def test_missing_navs_and_benchmarks_leave_days_out():
    world = World()
    world.run("paper", "DELETE FROM paper_daily_snapshots WHERE date=?", [WINDOW[3]])
    world.run("paper", "UPDATE paper_daily_snapshots SET benchmark_value=NULL WHERE date=?", [WINDOW[8]])
    evidence, collector, _ = _collect(world)
    rows = {r["date"]: r for r in evidence["net_excess_days"]}
    assert WINDOW[3] not in rows and WINDOW[4] not in rows
    assert "gross_excess" not in rows[WINDOW[8]] and "gross_excess" not in rows[WINDOW[9]]
    assert {f"paper_nav_missing:{WINDOW[3]}", f"benchmark_missing:{WINDOW[8]}"} <= set(collector.gaps)
    assert _gate(evidence)["gates"]["G4_net_excess"]["status"] == "FAIL"


@pytest.mark.parametrize("config", [None, json.dumps({}), json.dumps({"fees": {"commission": 0.001425}})])
def test_fees_come_only_from_kv_never_from_defaults(config):
    world = World()
    world.kv["trading:config"] = config
    evidence, collector, _ = _collect(world)
    assert "trading_config_fees" not in evidence and "trading_config_fees_missing" in collector.gaps
    assert _gate(evidence)["gates"]["G4_net_excess"]["status"] == "FAIL"


def test_missing_manual_fields_signal_live_config_and_observation_are_gaps():
    world = World()
    world.run("execution", "DELETE FROM live_account_observations_v1")
    world.kv.pop("trading:live_config")
    evidence, collector, _ = _collect(world, manual={"release_timeline": [RELEASE]}, signal=None)
    for gap in ("manual_missing:slice_a_identity", "manual_missing:allocator_decisions", "manual_missing:live_tests",
                "manual_missing:slippage_band", "signal_artifact_missing", "live_config_missing",
                "live_account_observation_missing", "net_excess_benchmark_undecided"):
        assert gap in collector.gaps
    assert evidence["d12_replay_receipts"] == []
    statuses = _statuses(_gate(evidence))
    assert {k for k, v in statuses.items() if v == "FAIL"} == {"G1_identity", "G2_health", "G3_signal",
                                                               "G4_net_excess", "G5_allocator", "G6_live_tests",
                                                               "G7_config"}


def test_a_tampered_account_observation_stops_the_collection():
    world = World()
    world.run("execution", "UPDATE live_account_observations_v1 SET payload_json=?",
              [json.dumps({**_observation(), "positions": [{"symbol": "2330", "shares": 1}]})])
    with pytest.raises(RuntimeError, match="integrity"):
        _collect(world)


def test_the_latest_account_observation_is_used():
    world = World()
    newer = {**_observation(), "request_id": "live-intake-y", "observed_at": "2026-12-08T06:00:00+00:00"}
    newer.pop("sha256")
    newer["sha256"] = hashlib.sha256(_canonical(newer).encode()).hexdigest()
    world.run("execution", "INSERT INTO live_account_observations_v1 VALUES (?,?,?,?,?)",
              [newer["account_scope"], "live-intake-y", newer["observed_at"], newer["sha256"], json.dumps(newer)])
    evidence, _, _ = _collect(world)
    assert evidence["account_observation"]["request_id"] == "live-intake-y"


def test_the_live_sources_are_select_only_shadow_clients():
    query, _ = collect._live_sources()
    with pytest.raises(Exception, match="(?i)read.only|select"):
        query("paper", "DELETE FROM paper_orders", [])


def test_main_writes_the_bundle(tmp_path, monkeypatch):
    world = World()
    monkeypatch.setattr(collect, "_live_sources", lambda: (world.query, world.kv_get))
    monkeypatch.setattr(collect, "_default_read_manifest", _fake_read_manifest())
    monkeypatch.setattr(collect, "_default_read_merged_at", _fake_read_merged_at())

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW
    monkeypatch.setattr(collect, "datetime", Clock)
    manual, signal, out = tmp_path / "m.json", tmp_path / "s.json", tmp_path / "e.json"
    manual.write_text(json.dumps(_manual()))
    signal.write_text(json.dumps(_signal()))
    policy = tmp_path / "p.json"
    policy.write_text(json.dumps(POLICY))
    # --calendar-start omitted: defaults to manual.slice_a_identity.first_paper_day
    assert collect.main(["--manual", str(manual), "--signal", str(signal),
                         "--policy", str(policy), "--out", str(out)]) == 0
    evidence = gate._strict_json(out.read_text())
    assert evidence["calendar_start"] == START
    assert evidence["as_of"] == WINDOW[-1] and evidence["collector"]["gaps"] == ["health_undefined:ledger_cross_write"]
    assert evidence["collector"]["signal_sha256"] == gate.sha256_of(_signal())


def test_only_a_json_true_confirms_a_closure():
    manual = _manual(ad_hoc_closures_confirmed=[{"date": TYPHOON, "wei_confirmed": "true", "reason": "typhoon"}])
    evidence, collector, _ = _collect(manual=manual)
    assert evidence["ad_hoc_closures"][0]["wei_confirmed"] is False
    assert f"ad_hoc_closure_unconfirmed:{TYPHOON}" in collector.gaps


@pytest.mark.parametrize("signal", [{"oos_days": []}, {"oof": {}}, []])
def test_an_incomplete_signal_artifact_is_a_gap(signal):
    evidence, collector, _ = _collect(signal=signal)
    assert "signal" not in evidence and "signal_artifact_missing" in collector.gaps


@pytest.mark.parametrize("status,reason", [("error", "dated_marks_complete"), ("verified", "partial_marks")])
def test_only_a_verified_dated_valuation_counts(status, reason):
    world = World()
    day = WINDOW[2]
    world.run("paper", "UPDATE paper_execution_events SET status=?, reason=? WHERE trade_date=?", [status, reason, day])
    evidence, _, _ = _collect(world)
    assert next(r for r in evidence["paper_days"] if r["date"] == day)["health"]["nav_quote_date_mismatch"] == 1


def test_a_zero_previous_nav_or_benchmark_is_a_gap_not_a_division():
    world = World()
    world.run("paper", "UPDATE paper_daily_snapshots SET total_value=0 WHERE date=?", [WINDOW[3]])
    world.run("paper", "UPDATE paper_daily_snapshots SET benchmark_value=0 WHERE date=?", [WINDOW[8]])
    evidence, collector, _ = _collect(world)
    rows = {r["date"]: r for r in evidence["net_excess_days"]}
    assert WINDOW[4] not in rows and "gross_excess" not in rows[WINDOW[9]]
    assert {f"paper_nav_missing:{WINDOW[4]}", f"benchmark_missing:{WINDOW[9]}"} <= set(collector.gaps)


@pytest.mark.parametrize("column,value", [("total_value", 0), ("total_value", -5), ("benchmark_value", 0),
                                          ("benchmark_value", -50)])
def test_a_non_positive_nav_or_benchmark_on_the_day_itself_is_a_gap(column, value):
    world = World()
    day = WINDOW[-1]
    world.run("paper", f"UPDATE paper_daily_snapshots SET {column}=? WHERE date=?", [value, day])
    evidence, collector, _ = _collect(world)
    rows = {r["date"]: r for r in evidence["net_excess_days"]}
    if column == "total_value":
        assert day not in rows and f"paper_nav_missing:{day}" in collector.gaps
    else:
        assert "gross_excess" not in rows[day] and f"benchmark_missing:{day}" in collector.gaps
    assert _gate(evidence)["gates"]["G4_net_excess"]["status"] == "FAIL"


@pytest.mark.parametrize("timeline,reason", [
    ([RELEASE, {**RELEASE, "execution_owner_version": "native-v9"}], "release_ambiguous"),
    ([{**RELEASE, "grant_key": ""}], "release_incomplete"),
    ([{**RELEASE, "execution_owner_version": None}], "release_incomplete"),
    ([{**RELEASE, "grant_key": 7}], "release_incomplete"),
    ([{**RELEASE, "grant_key": "  "}], "release_incomplete"),
    ([{**RELEASE, "effective_from": "2026-11-1"}], "release_timeline_malformed"),
    ([RELEASE, {**RELEASE, "effective_from": "2026-11-23 ", "execution_owner_version": "native-v8"}],
     "release_timeline_malformed"),
    ([RELEASE, "native-v8 from 11-23"], "release_timeline_malformed"),
    ([RELEASE, {"grant_key": "g", "execution_owner_version": "v"}], "release_timeline_malformed"),
    ({"effective_from": "2026-11-01"}, "release_timeline_malformed"),
])
def test_a_malformed_release_timeline_names_no_identity(timeline, reason):
    evidence, collector, _ = _collect(manual=_manual(release_timeline=timeline))
    assert evidence["paper_days"] == []
    assert f"paper_day_identity_unavailable:{WINDOW[0]}:{reason}" in collector.gaps


def _marks(world, day, detail):
    world.run("paper", "UPDATE paper_execution_events SET detail_json=? WHERE trade_date=?", [json.dumps(detail), day])


def _mismatch(world, day):
    evidence, _, _ = _collect(world)
    return next(r for r in evidence["paper_days"] if r["date"] == day)["health"]["nav_quote_date_mismatch"]


def test_a_holding_without_a_mark_counts():
    world = World()
    day = WINDOW[2]
    _marks(world, day, {"positions": {"2330": 1000, "2317": 2000, "9999": 0},
                        "mark_evidence": {"2330": {"price_date": day}}})
    assert _mismatch(world, day) == 1


@pytest.mark.parametrize("stamp,count", [
    ("{day} 16:30:00", 0),
    ("{day}T13:30:00", 0),
    ("{next} 00:30:00", 1),
    ("{day}T16:00:00+00:00", 1),
    ("", 1),
])
def test_quote_stamps(stamp, count):
    world = World()
    day, nxt = WINDOW[2], WINDOW[3]
    _marks(world, day, {"mark_evidence": {"2330": {"price_date": day, "quote_time": stamp.format(day=day, next=nxt),
                                                   "observed_at": f"{day}T05:00:00Z"}}})
    assert _mismatch(world, day) == count


def test_the_latest_verified_valuation_is_the_one_checked():
    world = World()
    day = WINDOW[2]
    _marks(world, day, {"mark_evidence": {"2330": {"price_date": WINDOW[0]}}})
    world.run("paper", "INSERT INTO paper_execution_events (account_id,trade_date,event_type,status,reason,detail_json)"
                       " VALUES (1,?,'snapshot_audit','verified','dated_marks_complete',?)",
              [day, json.dumps({"mark_evidence": {"2330": {"price_date": day}}})])
    assert _mismatch(world, day) == 0


def test_pending_buys_exactly_at_0845_are_on_time():
    world = World()
    day = WINDOW[1]
    world.run("paper", "INSERT INTO pending_buy_runs VALUES (1,?,'ready')", [day])
    world.run("paper", "INSERT INTO pending_buy_items (run_id,symbol,created_at) VALUES (1,'2330',?)",
              [f"{day} 00:45:00"])
    evidence, _, _ = _collect(world)
    assert evidence["paper_days"][1]["health"]["pending_buys_after_0845"] == 0


def test_other_jobs_and_markers():
    world = World()
    day = WINDOW[2]
    world.run("ops", "UPDATE scheduler_execution_tickets_v1 SET status='error' WHERE ticket_id=?", [f"root-{day}"])
    world.run("ops", "INSERT INTO scheduler_execution_tickets_v1 VALUES ('other','premarket-v3',?,'physical_root',"
                     "'success',NULL,?)", [day, f"{day} 23:00:00"])
    world.run("ops", "INSERT INTO pipeline_stage_runs VALUES (?,'x','paper_execution_unscoped_database')", [day])
    evidence, _, _ = _collect(world)
    health = evidence["paper_days"][2]["health"]
    assert health["evening_chain_incomplete"] == 1 and health["paper_execution_scope_violation"] == 1


def test_as_of_follows_the_taiwan_date():
    after_midnight_taipei = datetime(2026, 12, 8, 16, 30, tzinfo=timezone.utc)
    assert _collect(now=after_midnight_taipei)[0]["as_of"] == "2026-12-09"
    before = datetime(2026, 12, 8, 15, 59, tzinfo=timezone.utc)
    assert _collect(now=before)[0]["as_of"] == "2026-12-08"


def test_main_refuses_a_non_finite_value(tmp_path, monkeypatch):
    world = World()
    world.kv["trading:live_config"] = '{"mode": "paper", "x": NaN}'
    monkeypatch.setattr(collect, "_live_sources", lambda: (world.query, world.kv_get))
    monkeypatch.setattr(collect, "_default_read_manifest", _fake_read_manifest())
    monkeypatch.setattr(collect, "_default_read_merged_at", _fake_read_merged_at())
    manual, out, policy = tmp_path / "m.json", tmp_path / "e.json", tmp_path / "p.json"
    manual.write_text(json.dumps(_manual()))
    policy.write_text(json.dumps(POLICY))
    with pytest.raises(ValueError):
        collect.main(["--manual", str(manual), "--policy", str(policy), "--out", str(out)])
    assert not out.exists()


def test_a_mark_with_a_wrong_date_and_a_wrong_stamp_counts_once():
    world = World()
    day = WINDOW[2]
    _marks(world, day, {"mark_evidence": {"2330": {"price_date": WINDOW[0], "quote_time": "garbage"}}})
    assert _mismatch(world, day) == 1


@pytest.mark.parametrize("detail", [{"positions": [["2330", 1000]], "mark_evidence": {}},
                                    {"positions": {}, "mark_evidence": [["2330", {}]]}])
def test_an_unreadable_valuation_receipt_counts(detail):
    world = World()
    day = WINDOW[2]
    _marks(world, day, detail)
    assert _mismatch(world, day) == 1


@pytest.mark.parametrize("mismatch_field", ["execution_owner_version", "runtime_admission"])
def test_release_timeline_owner_or_grant_mismatch_voids_entire_timeline(mismatch_field):
    # Covers CR M1 X6 (manifest execution_owner_version) and X13 (manifest runtime_admission / grant_key).
    bad_manifest = dict(DEFAULT_MANIFESTS[COMMIT_1])
    bad_manifest[mismatch_field] = "tampered-value"
    evidence, collector, _ = _collect(read_manifest=_fake_read_manifest({COMMIT_1: bad_manifest}))
    assert evidence["paper_days"] == []
    assert evidence["release_timeline"] == []
    assert f"release_timeline_unverified:{RELEASE['effective_from']}" in collector.gaps
    assert any("release_timeline_malformed" in g for g in collector.gaps)


# ---- Card #901: release_timeline[].merged_at from git, never hand-filled -----


@pytest.mark.parametrize("manual_merged_at", ["2026-10-31T18:00:00+08:00", "2099-01-01T00:00:00+08:00", None, ""])
def test_card_901_manual_merged_at_is_rejected_and_voids_timeline(manual_merged_at):
    hand_filled = {**RELEASE, "merged_at": manual_merged_at}
    evidence, collector, _ = _collect(manual=_manual(release_timeline=[hand_filled]))
    assert evidence["release_timeline"] == []
    assert evidence["paper_days"] == []
    assert f"release_timeline_unverified:{RELEASE['effective_from']}" in collector.gaps


def test_card_901_unmerged_or_naive_merged_at_fails_closed():
    # Commit missing from merged_at lookup (not merged into main).
    evidence, collector, _ = _collect(read_merged_at=_fake_read_merged_at({}))
    assert evidence["release_timeline"] == []
    assert evidence["paper_days"] == []
    assert f"release_timeline_unverified:{RELEASE['effective_from']}" in collector.gaps

    # Naive timestamp without timezone offset must also fail closed.
    evidence2, collector2, _ = _collect(read_merged_at=_fake_read_merged_at({COMMIT_1: "2026-10-31T18:00:00"}))
    assert evidence2["release_timeline"] == []
    assert evidence2["paper_days"] == []
    assert f"release_timeline_unverified:{RELEASE['effective_from']}" in collector2.gaps


def _write_repo_manifest(repo: Path, *, grant_key: str, owner: str, auth: str, extra: dict | None = None) -> None:
    path = repo / collect.MANIFEST_REL_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "runtime_admission": grant_key,
        "execution_owner_version": owner,
        "authorization": auth,
    }
    if extra:
        payload.update(extra)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _git_helper(repo: Path):
    def _git(*args: str, date_iso: str | None = None) -> str:
        env = {
            **os.environ,
            "GIT_AUTHOR_NAME": "Test",
            "GIT_AUTHOR_EMAIL": "test@example.com",
            "GIT_COMMITTER_NAME": "Test",
            "GIT_COMMITTER_EMAIL": "test@example.com",
        }
        if date_iso is not None:
            env["GIT_AUTHOR_DATE"] = date_iso
            env["GIT_COMMITTER_DATE"] = date_iso
        return subprocess.check_output(["git", "-C", str(repo), *args], text=True, env=env).strip()

    return _git


def test_card_901_default_read_merged_at_reads_git_merge_committer_time(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    _git = _git_helper(repo)

    _git("init", "-b", "main")
    _write_repo_manifest(repo, grant_key="g0", owner="v0", auth="auth-0")
    _git("add", ".")
    _git("commit", "-m", "initial on main", date_iso="2026-12-01T10:00:00+08:00")
    c0 = _git("rev-parse", "HEAD")

    # Side branch commit C1 committed at 14:00, merged into main via merge commit M1 at 19:30.
    _git("checkout", "-b", "release/train-1")
    _write_repo_manifest(repo, grant_key="g1", owner="v1", auth="auth-1")
    _git("add", ".")
    _git("commit", "-m", "manifest repin", date_iso="2026-12-10T14:00:00+08:00")
    c1 = _git("rev-parse", "HEAD")

    _git("checkout", "main")
    _git("merge", "--no-ff", "release/train-1", "-m", "Merge PR #101", date_iso="2026-12-10T19:30:00+08:00")
    m1 = _git("rev-parse", "HEAD")

    # Nested merge: pr-branch -> train-2 (15:00) -> main (20:15).
    _git("checkout", "-b", "pr/nested")
    _write_repo_manifest(repo, grant_key="g2", owner="v2", auth="auth-2")
    _git("add", ".")
    _git("commit", "-m", "nested pr", date_iso="2026-12-11T12:00:00+08:00")
    c_nested = _git("rev-parse", "HEAD")

    _git("checkout", "-b", "release/train-2", "main")
    _git("merge", "--no-ff", "pr/nested", "-m", "merge pr into train", date_iso="2026-12-11T15:00:00+08:00")
    _git("checkout", "main")
    _git("merge", "--no-ff", "release/train-2", "-m", "Merge PR #102", date_iso="2026-12-11T20:15:00+08:00")

    # Subsequent direct commit on main (C2 at 2026-12-12T09:00:00+08:00).
    _write_repo_manifest(repo, grant_key="g3", owner="v3", auth="auth-3")
    _git("add", ".")
    _git("commit", "-m", "direct commit on main", date_iso="2026-12-12T09:00:00+08:00")
    c2 = _git("rev-parse", "HEAD")

    # Unmerged side branch commit (never merged into main).
    _git("checkout", "-b", "unmerged")
    _write_repo_manifest(repo, grant_key="g4", owner="v4", auth="auth-4")
    _git("add", ".")
    _git("commit", "-m", "unmerged work", date_iso="2026-12-12T10:00:00+08:00")
    c_unmerged = _git("rev-parse", "HEAD")

    # Root commit c0 has no first parent -> treated as newly introduced.
    assert collect._default_read_merged_at(c0, repo=repo) == "2026-12-01T10:00:00+08:00"
    assert collect._default_read_merged_at(c1, repo=repo) == "2026-12-10T19:30:00+08:00"
    assert collect._default_read_merged_at(m1, repo=repo) == "2026-12-10T19:30:00+08:00"
    assert collect._default_read_merged_at(c_nested, repo=repo) == "2026-12-11T20:15:00+08:00"
    assert collect._default_read_merged_at(c2, repo=repo) == "2026-12-12T09:00:00+08:00"
    with pytest.raises(RuntimeError, match="commit_not_merged_into_main"):
        collect._default_read_merged_at(c_unmerged, repo=repo)


def test_card_901_merged_at_rejects_unrelated_later_merge_and_allows_first_introduction(tmp_path):
    """SPEC §9 item 1 (CR r1 F1): merged_at must be the commit that first introduced this manifest version
    into main; pointing manifest_commit at a later unrelated merge (whose first parent already has the same
    runtime_admission/execution_owner_version/authorization) fails closed with release_timeline_unverified."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _git = _git_helper(repo)

    # M0: initial main commit WITHOUT the manifest file (first parent missing file -> newly introduced).
    _git("init", "-b", "main")
    (repo / "README.md").write_text("init\n", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "initial commit without manifest", date_iso="2026-10-30T10:00:00+08:00")

    # M1: introducing merge for RELEASE (V1) at 2026-10-31T18:00:00+08:00.
    _git("checkout", "-b", "release/v1")
    _write_repo_manifest(
        repo,
        grant_key=RELEASE["grant_key"],
        owner=RELEASE["execution_owner_version"],
        auth=RELEASE["authorization"],
    )
    _git("add", ".")
    _git("commit", "-m", "add v1 manifest", date_iso="2026-10-31T15:00:00+08:00")
    c_v1 = _git("rev-parse", "HEAD")

    _git("checkout", "main")
    _git("merge", "--no-ff", "release/v1", "-m", "Merge train v1", date_iso="2026-10-31T18:00:00+08:00")
    m_v1 = _git("rev-parse", "HEAD")

    # M2: later unrelated merge that does not touch the manifest (same V1 triplet as M2^1 == M1).
    _git("checkout", "-b", "feat/unrelated-1")
    (repo / "other.txt").write_text("unrelated change\n", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "unrelated work", date_iso="2026-11-01T14:00:00+08:00")
    c_unrelated_1 = _git("rev-parse", "HEAD")

    _git("checkout", "main")
    _git("merge", "--no-ff", "feat/unrelated-1", "-m", "Merge unrelated PR", date_iso="2026-11-01T15:00:00+08:00")
    m_unrelated_1 = _git("rev-parse", "HEAD")

    # Stale branch off M1 (carries V1 manifest) — will be merged AFTER V2 lands on main.
    _git("checkout", "-b", "feat/stale-from-v1", m_v1)
    (repo / "stale.txt").write_text("stale branch\n", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "stale work on v1 base", date_iso="2026-11-22T12:00:00+08:00")
    c_stale = _git("rev-parse", "HEAD")

    # M3: introducing merge for V2 (execution_owner_version native-v8) at 2026-11-22T18:00:00+08:00.
    _git("checkout", "-b", "release/v2", "main")
    v2_auth = "Wei 2026-11-22 AQ: go on v8"
    _write_repo_manifest(repo, grant_key=RELEASE["grant_key"], owner="native-v8", auth=v2_auth)
    _git("add", ".")
    _git("commit", "-m", "repin v2 manifest", date_iso="2026-11-22T16:00:00+08:00")
    c_v2 = _git("rev-parse", "HEAD")

    _git("checkout", "main")
    _git("merge", "--no-ff", "release/v2", "-m", "Merge train v2", date_iso="2026-11-22T18:00:00+08:00")
    m_v2 = _git("rev-parse", "HEAD")

    # M4: later unrelated merge touching only a non-identity field in manifest (3 identity fields unchanged!).
    _git("checkout", "-b", "feat/unrelated-2")
    _write_repo_manifest(
        repo,
        grant_key=RELEASE["grant_key"],
        owner="native-v8",
        auth=v2_auth,
        extra={"note": "cosmetic metadata only"},
    )
    _git("add", ".")
    _git("commit", "-m", "unrelated metadata edit", date_iso="2026-11-23T08:00:00+08:00")
    _git("checkout", "main")
    _git("merge", "--no-ff", "feat/unrelated-2", "-m", "Merge unrelated PR 2", date_iso="2026-11-23T08:30:00+08:00")
    m_unrelated_2 = _git("rev-parse", "HEAD")

    # M5: merge stale branch into main (3-way merge keeps V2 manifest on main).
    _git("merge", "--no-ff", "feat/stale-from-v1", "-m", "Merge stale branch", date_iso="2026-11-24T12:00:00+08:00")

    read_manifest = lambda commit: collect._default_read_manifest(commit, repo=repo)
    read_merged_at = lambda commit: collect._default_read_merged_at(commit, repo=repo)
    verify_main_commit = lambda commit, grant, owner: collect._default_verify_main_commit(commit, grant, owner, repo=repo)

    # 1. Introducing merge (m_v1) and its branch commit (c_v1) both PASS (first parent had no manifest file).
    for good_v1 in (m_v1, c_v1):
        row_v1 = {**RELEASE, "manifest_commit": good_v1}
        ev, collector, _ = _collect(
            manual=_manual(release_timeline=[row_v1]),
            read_manifest=read_manifest,
            read_merged_at=read_merged_at,
        )
        assert not any(g.startswith("release_timeline_unverified:") for g in collector.gaps)
        assert ev["release_timeline"] == [{**row_v1, "merged_at": "2026-10-31T18:00:00+08:00"}]

    # 2. Unrelated later merge (m_unrelated_1), its branch commit (c_unrelated_1), and stale commit (c_stale) all FAIL.
    for bad_v1 in (m_unrelated_1, c_unrelated_1, c_stale):
        row_bad = {**RELEASE, "manifest_commit": bad_v1}
        ev_bad, col_bad, _ = _collect(
            manual=_manual(release_timeline=[row_bad]),
            read_manifest=read_manifest,
            read_merged_at=read_merged_at,
        )
        assert f"release_timeline_unverified:{RELEASE['effective_from']}" in col_bad.gaps
        assert ev_bad["release_timeline"] == []
        assert ev_bad["paper_days"] == []

    # 3. End-to-end CR r1 F1 bypass test: V2 merged at 18:00, Wei answered AFTER merge at 18:30.
    change_day = "2026-11-23"
    from_dec = {k: SLICE_A_ID[k] for k in POLICY["paper"]["decision_identity_fields"]}
    to_dec = {**from_dec, "execution_owner_version": "native-v8"}
    suites = {
        "worker": {"sha": m_v2, "tests": 100, "pass": 100, "fail": 0, "skipped": 0,
                   "base_sha": m_v1, "new_failures": []},
        "controller": {"sha": m_v2, "passed": 100, "failed": 0, "errors": 0, "skipped": 0,
                       "base_sha": m_v1, "new_failures": []},
    }
    body = {
        "schema_version": "d12-replay-receipt-v1",
        "generated_at": "2026-11-22T17:00:00+08:00",
        "effective_paper_day": change_day,
        "approval_option": "核准上車 (Recommended)",
        "release": {"grant_key": RELEASE["grant_key"], "main_sha": m_v2},
        "from_identity": from_dec,
        "to_identity": to_dec,
        "from_identity_sha256": gate.sha256_of(from_dec),
        "to_identity_sha256": gate.sha256_of(to_dec),
        "changed_fields": ["execution_owner_version"],
        "replays": [{
            "kind": "native_execution_attest",
            "from_release_sha": m_v1,
            "to_release_sha": m_v2,
            "native_identity_changes": ["worker/src/lib/riskChecks/p7Streak.ts"],
            "suites": suites,
            "metrics": gate.attest_metrics(suites),
        }],
    }
    sha = gate.sha256_of(body)
    late_receipt = {
        "receipt": body,
        "receipt_sha256": sha,
        "wei_confirmation": {
            "aq_question": f"Approve v8? receipt_sha256={sha}",
            "aq_options": ["核准上車 (Recommended)", "暫緩"],
            "aq_answer": "核准上車 (Recommended)",
            "answered_at": "2026-11-22T18:30:00+08:00",  # AFTER m_v2 (18:00), BEFORE m_unrelated_2 (next day 08:30)
            "aq_ref": "output/aq-v8.md",
        },
    }
    row_v1_ok = {**RELEASE, "manifest_commit": m_v1}
    row_v2_real = {
        **RELEASE,
        "effective_from": change_day,
        "execution_owner_version": "native-v8",
        "manifest_commit": c_v2,
        "authorization": v2_auth,
    }
    # With the true introducing commit (c_v2 -> m_v2 @ 18:00): collector verifies, gate rejects not_before_merge.
    ev_real, col_real, _ = _collect(
        manual=_manual(release_timeline=[row_v1_ok, row_v2_real], d12_replay_receipts=[late_receipt]),
        read_manifest=read_manifest,
        read_merged_at=read_merged_at,
        verify_main_commit=verify_main_commit,
    )
    assert not any(g.startswith("release_timeline_unverified:") for g in col_real.gaps)
    assert ev_real["release_timeline"][1]["merged_at"] == "2026-11-22T18:00:00+08:00"
    g1_real = _gate(ev_real)["gates"]["G1_identity"]
    assert g1_real["status"] == "FAIL"
    assert g1_real["unbridged_change"]["reason"] == "receipt_invalid:confirmation:not_before_merge"

    # Attempting to bypass by substituting later unrelated merge (m_unrelated_2 @ 08:30 next day): collector fails closed!
    row_v2_bypass = {**row_v2_real, "manifest_commit": m_unrelated_2}
    ev_bypass, col_bypass, _ = _collect(
        manual=_manual(release_timeline=[row_v1_ok, row_v2_bypass], d12_replay_receipts=[late_receipt]),
        read_manifest=read_manifest,
        read_merged_at=read_merged_at,
        verify_main_commit=verify_main_commit,
    )
    assert f"release_timeline_unverified:{change_day}" in col_bypass.gaps
    assert ev_bypass["release_timeline"] == []
    assert _gate(ev_bypass)["gates"]["G1_identity"]["status"] == "FAIL"


def test_card_901_collector_merged_at_enforces_pre_merge_in_gate_check():
    # End-to-end: collector populates release_timeline[].merged_at from git lookup,
    # and r4_gate_check enforces answered_at < merged_at on the bridged execution_owner_version change.
    change_day = "2026-11-23"
    later = {
        **RELEASE,
        "effective_from": change_day,
        "execution_owner_version": "native-v8",
        "manifest_commit": COMMIT_2,
        "authorization": "Wei 2026-11-23 AQ: go on v8",
    }
    from_dec = {k: SLICE_A_ID[k] for k in POLICY["paper"]["decision_identity_fields"]}
    to_dec = {**from_dec, "execution_owner_version": "native-v8"}
    suites = {
        "worker": {"sha": COMMIT_2, "tests": 100, "pass": 100, "fail": 0, "skipped": 0,
                   "base_sha": COMMIT_1, "new_failures": []},
        "controller": {"sha": COMMIT_2, "passed": 100, "failed": 0, "errors": 0, "skipped": 0,
                       "base_sha": COMMIT_1, "new_failures": []},
    }
    body = {
        "schema_version": "d12-replay-receipt-v1",
        "generated_at": "2026-11-22T16:00:00+08:00",
        "effective_paper_day": change_day,
        "approval_option": "核准上車 (Recommended)",
        "release": {"grant_key": later["grant_key"], "main_sha": COMMIT_2},
        "from_identity": from_dec,
        "to_identity": to_dec,
        "from_identity_sha256": gate.sha256_of(from_dec),
        "to_identity_sha256": gate.sha256_of(to_dec),
        "changed_fields": ["execution_owner_version"],
        "replays": [{
            "kind": "native_execution_attest",
            "from_release_sha": COMMIT_1,
            "to_release_sha": COMMIT_2,
            "native_identity_changes": ["worker/src/lib/riskChecks/p7Streak.ts"],
            "suites": suites,
            "metrics": gate.attest_metrics(suites),
        }],
    }
    sha = gate.sha256_of(body)

    def _entry(answered_at: str) -> dict:
        return {
            "receipt": body,
            "receipt_sha256": sha,
            "wei_confirmation": {
                "aq_question": f"Approve v8? receipt_sha256={sha}",
                "aq_options": ["核准上車 (Recommended)", "暫緩"],
                "aq_answer": "核准上車 (Recommended)",
                "answered_at": answered_at,
                "aq_ref": "output/aq-v8.md",
            },
        }

    # Answered at 17:30 < merged_at 18:00 -> G1 PASS.
    ev_ok, _, _ = _collect(
        manual=_manual(release_timeline=[RELEASE, later], d12_replay_receipts=[_entry("2026-11-22T17:30:00+08:00")]),
    )
    assert ev_ok["release_timeline"][1]["merged_at"] == DEFAULT_MERGED_AT[COMMIT_2]
    assert _gate(ev_ok)["gates"]["G1_identity"]["status"] == "PASS"

    # Answered at 18:05 > merged_at 18:00 -> G1 FAIL with not_before_merge.
    ev_late, _, _ = _collect(
        manual=_manual(release_timeline=[RELEASE, later], d12_replay_receipts=[_entry("2026-11-22T18:05:00+08:00")]),
    )
    g1_late = _gate(ev_late)["gates"]["G1_identity"]
    assert g1_late["status"] == "FAIL"
    assert g1_late["unbridged_change"]["reason"] == "receipt_invalid:confirmation:not_before_merge"


def test_card_901_merged_at_rejects_authorization_only_edit(tmp_path):
    """SPEC §10.1 (CR r2 F1): editing only authorization after initial introduction keeps the same
    (runtime_admission, execution_owner_version) pair and must be rejected (matches real cabbe3147 -> fe9b532bf)."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _git = _git_helper(repo)

    _git("init", "-b", "main")
    _write_repo_manifest(repo, grant_key="g0", owner="native-v6", auth="auth-0")
    _git("add", ".")
    _git("commit", "-m", "initial v0", date_iso="2026-12-20T10:00:00+08:00")

    # M1 introduces RELEASE (grant_key, execution_owner_version) at 2026-12-22 20:00.
    _git("checkout", "-b", "release/v1")
    _write_repo_manifest(
        repo,
        grant_key=RELEASE["grant_key"],
        owner=RELEASE["execution_owner_version"],
        auth="Wei initial wording",
    )
    _git("add", ".")
    _git("commit", "-m", "introduce v1", date_iso="2026-12-22T19:00:00+08:00")
    _git("checkout", "main")
    _git("merge", "--no-ff", "release/v1", "-m", "Merge v1", date_iso="2026-12-22T20:00:00+08:00")
    m_v1 = _git("rev-parse", "HEAD")

    # M2 edits ONLY authorization text at 2026-12-23 10:00 (same runtime_admission + execution_owner_version).
    _git("checkout", "-b", "chore/auth-wording")
    _write_repo_manifest(
        repo,
        grant_key=RELEASE["grant_key"],
        owner=RELEASE["execution_owner_version"],
        auth=RELEASE["authorization"],
    )
    _git("add", ".")
    _git("commit", "-m", "edit authorization text only", date_iso="2026-12-23T09:50:00+08:00")
    c_auth_only = _git("rev-parse", "HEAD")
    _git("checkout", "main")
    _git("merge", "--no-ff", "chore/auth-wording", "-m", "Merge auth edit", date_iso="2026-12-23T10:00:00+08:00")
    m_auth_only = _git("rev-parse", "HEAD")

    assert collect._default_read_merged_at(m_v1, repo=repo) == "2026-12-22T20:00:00+08:00"
    for bad_sha in (m_auth_only, c_auth_only):
        with pytest.raises(RuntimeError, match="manifest_already_on_main_before_commit"):
            collect._default_read_merged_at(bad_sha, repo=repo)

    # Through Collector: using m_auth_only fails closed with release_timeline_unverified.
    row_auth_only = {**RELEASE, "manifest_commit": m_auth_only}
    ev, collector, _ = _collect(
        manual=_manual(release_timeline=[row_auth_only]),
        read_manifest=lambda c: collect._default_read_manifest(c, repo=repo),
        read_merged_at=lambda c: collect._default_read_merged_at(c, repo=repo),
    )
    assert f"release_timeline_unverified:{RELEASE['effective_from']}" in collector.gaps
    assert ev["release_timeline"] == []
    assert ev["paper_days"] == []


def test_card_901_merged_at_rejects_revert_reintroduce_and_delete_readd(tmp_path):
    """SPEC §10.1 & §10.4 (CR r2 F1): reverting or deleting a manifest and later re-introducing the same
    (runtime_admission, execution_owner_version) must be rejected; re-introducing with a new runtime_admission passes."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _git = _git_helper(repo)

    _git("init", "-b", "main")
    _write_repo_manifest(repo, grant_key="g0", owner="native-v6", auth="auth-0")
    _git("add", ".")
    _git("commit", "-m", "base v0", date_iso="2026-12-20T10:00:00+08:00")

    # M1 introduces V1 at 2026-12-22 20:00.
    _git("checkout", "-b", "release/v1")
    _write_repo_manifest(
        repo,
        grant_key=RELEASE["grant_key"],
        owner=RELEASE["execution_owner_version"],
        auth=RELEASE["authorization"],
    )
    _git("add", ".")
    _git("commit", "-m", "introduce v1", date_iso="2026-12-22T19:00:00+08:00")
    _git("checkout", "main")
    _git("merge", "--no-ff", "release/v1", "-m", "Merge v1", date_iso="2026-12-22T20:00:00+08:00")
    m_v1 = _git("rev-parse", "HEAD")

    # M2 reverts V1 back to v0 at 2026-12-23 11:00.
    _git("checkout", "-b", "revert/v1")
    _write_repo_manifest(repo, grant_key="g0", owner="native-v6", auth="auth-0-reverted")
    _git("add", ".")
    _git("commit", "-m", "revert v1 to v0", date_iso="2026-12-23T10:50:00+08:00")
    _git("checkout", "main")
    _git("merge", "--no-ff", "revert/v1", "-m", "Merge revert v1", date_iso="2026-12-23T11:00:00+08:00")

    # M3 re-introduces the exact same (runtime_admission, execution_owner_version) at 2026-12-23 12:00.
    _git("checkout", "-b", "release/v1-reintro")
    _write_repo_manifest(
        repo,
        grant_key=RELEASE["grant_key"],
        owner=RELEASE["execution_owner_version"],
        auth="re-introduced wording",
    )
    _git("add", ".")
    _git("commit", "-m", "re-introduce v1", date_iso="2026-12-23T11:50:00+08:00")
    c_reintro = _git("rev-parse", "HEAD")
    _git("checkout", "main")
    _git("merge", "--no-ff", "release/v1-reintro", "-m", "Merge re-introduce v1", date_iso="2026-12-23T12:00:00+08:00")
    m_reintro = _git("rev-parse", "HEAD")

    # M4 deletes the manifest file completely; M5 re-adds it with the same (runtime_admission, execution_owner_version).
    _git("checkout", "-b", "chore/delete-manifest")
    (repo / collect.MANIFEST_REL_PATH).unlink()
    _git("add", "-A")
    _git("commit", "-m", "delete manifest", date_iso="2026-12-23T12:30:00+08:00")
    _git("checkout", "main")
    _git("merge", "--no-ff", "chore/delete-manifest", "-m", "Merge delete", date_iso="2026-12-23T12:40:00+08:00")

    _git("checkout", "-b", "release/v1-readd")
    _write_repo_manifest(
        repo,
        grant_key=RELEASE["grant_key"],
        owner=RELEASE["execution_owner_version"],
        auth="re-added after delete",
    )
    _git("add", ".")
    _git("commit", "-m", "re-add v1", date_iso="2026-12-23T12:50:00+08:00")
    _git("checkout", "main")
    _git("merge", "--no-ff", "release/v1-readd", "-m", "Merge re-add v1", date_iso="2026-12-23T13:00:00+08:00")
    m_readd = _git("rev-parse", "HEAD")

    # M6 re-introduces under a NEW runtime_admission (-ng2) per SPEC §10.4 -> MUST PASS.
    _git("checkout", "-b", "release/v1-ng2")
    _write_repo_manifest(
        repo,
        grant_key=f"{RELEASE['grant_key']}-ng2",
        owner=RELEASE["execution_owner_version"],
        auth="new grant after rollback",
    )
    _git("add", ".")
    _git("commit", "-m", "introduce ng2", date_iso="2026-12-23T13:50:00+08:00")
    _git("checkout", "main")
    _git("merge", "--no-ff", "release/v1-ng2", "-m", "Merge ng2", date_iso="2026-12-23T14:00:00+08:00")
    m_ng2 = _git("rev-parse", "HEAD")

    assert collect._default_read_merged_at(m_v1, repo=repo) == "2026-12-22T20:00:00+08:00"
    assert collect._default_read_merged_at(m_ng2, repo=repo) == "2026-12-23T14:00:00+08:00"
    for bad_sha in (m_reintro, c_reintro, m_readd):
        with pytest.raises(RuntimeError, match="manifest_already_on_main_before_commit"):
            collect._default_read_merged_at(bad_sha, repo=repo)

    # End-to-end Collector fail-closed check on revert + re-introduce.
    row_reintro = {**RELEASE, "manifest_commit": m_reintro, "authorization": "re-introduced wording"}
    ev, collector, _ = _collect(
        manual=_manual(release_timeline=[row_reintro]),
        read_manifest=lambda c: collect._default_read_manifest(c, repo=repo),
        read_merged_at=lambda c: collect._default_read_merged_at(c, repo=repo),
    )
    assert f"release_timeline_unverified:{RELEASE['effective_from']}" in collector.gaps
    assert ev["release_timeline"] == []


def test_card_901_merged_at_rejects_shallow_clone(tmp_path):
    """SPEC §10.2 (CR r2 F1): a shallow repository hides prior first-parent history and must be rejected."""
    origin = tmp_path / "origin"
    origin.mkdir()
    _git_origin = _git_helper(origin)

    _git_origin("init", "-b", "main")
    _write_repo_manifest(
        origin,
        grant_key=RELEASE["grant_key"],
        owner=RELEASE["execution_owner_version"],
        auth=RELEASE["authorization"],
    )
    _git_origin("add", ".")
    _git_origin("commit", "-m", "introduce v1", date_iso="2026-12-22T20:00:00+08:00")

    # Add a later unrelated commit so a depth-1 shallow clone sees only this commit as a fake root.
    (origin / "unrelated.txt").write_text("later change\n", encoding="utf-8")
    _git_origin("add", ".")
    _git_origin("commit", "-m", "unrelated later commit", date_iso="2026-12-23T10:00:00+08:00")
    head_sha = _git_origin("rev-parse", "HEAD")

    shallow = tmp_path / "shallow"
    subprocess.check_output(
        ["git", "clone", "--depth", "1", origin.as_uri(), str(shallow)],
        text=True,
        stderr=subprocess.STDOUT,
    )
    _git_shallow = _git_helper(shallow)
    assert _git_shallow("rev-parse", "--is-shallow-repository") == "true"

    with pytest.raises(RuntimeError, match="shallow_repository_not_allowed"):
        collect._default_read_merged_at(head_sha, repo=shallow)

    # Through Collector: shallow clone fails closed with release_timeline_unverified.
    row_shallow = {**RELEASE, "manifest_commit": head_sha}
    ev, collector, _ = _collect(
        manual=_manual(release_timeline=[row_shallow]),
        read_manifest=lambda c: collect._default_read_manifest(c, repo=shallow),
        read_merged_at=lambda c: collect._default_read_merged_at(c, repo=shallow),
    )
    assert f"release_timeline_unverified:{RELEASE['effective_from']}" in collector.gaps
    assert ev["release_timeline"] == []


# ---- Card #918: PR #832 CR follow-ups (blob:none offline + receipt main_sha) ----


def test_card_918_offline_blob_none_partial_clone_rejects_unreadable_prior_manifest(tmp_path):
    """Card #918 #1: a --filter=blob:none partial clone is not shallow, so when offline,
    ``git cat-file -e`` previously hid missing prior manifest blobs and falsely passed an
    authorization-only edit. Using ``git ls-tree`` must reject unreadable historical manifests."""
    import shutil

    origin = tmp_path / "origin"
    origin.mkdir()
    _git_origin = _git_helper(origin)

    _git_origin("init", "-b", "main")
    _git_origin("config", "uploadpack.allowFilter", "true")

    # Commit before manifest existed (verifies genuine absence still returns None).
    (origin / "README.md").write_text("init\n", encoding="utf-8")
    _git_origin("add", ".")
    _git_origin("commit", "-m", "initial without manifest", date_iso="2026-12-19T10:00:00+08:00")
    c_no_manifest = _git_origin("rev-parse", "HEAD")

    # M1 introduces RELEASE (grant_key, execution_owner_version) at 2026-12-22 20:00.
    _git_origin("checkout", "-b", "release/v1")
    _write_repo_manifest(
        origin,
        grant_key=RELEASE["grant_key"],
        owner=RELEASE["execution_owner_version"],
        auth="Wei initial wording",
    )
    _git_origin("add", ".")
    _git_origin("commit", "-m", "introduce v1", date_iso="2026-12-22T19:00:00+08:00")
    _git_origin("checkout", "main")
    _git_origin("merge", "--no-ff", "release/v1", "-m", "Merge v1", date_iso="2026-12-22T20:00:00+08:00")
    m_v1 = _git_origin("rev-parse", "HEAD")

    # M2 edits ONLY authorization text (same runtime_admission + execution_owner_version).
    _git_origin("checkout", "-b", "chore/auth-wording")
    _write_repo_manifest(
        origin,
        grant_key=RELEASE["grant_key"],
        owner=RELEASE["execution_owner_version"],
        auth=RELEASE["authorization"],
    )
    _git_origin("add", ".")
    _git_origin("commit", "-m", "edit authorization text only", date_iso="2026-12-23T09:50:00+08:00")
    _git_origin("checkout", "main")
    _git_origin("merge", "--no-ff", "chore/auth-wording", "-m", "Merge auth edit", date_iso="2026-12-23T10:00:00+08:00")
    m_auth_only = _git_origin("rev-parse", "HEAD")

    # Partial clone with --filter=blob:none (not shallow!), then take origin offline.
    partial = tmp_path / "partial"
    subprocess.check_output(
        ["git", "clone", "--filter=blob:none", origin.as_uri(), str(partial)],
        text=True,
        stderr=subprocess.STDOUT,
    )
    shutil.rmtree(origin)

    _git_partial = _git_helper(partial)
    assert _git_partial("rev-parse", "--is-shallow-repository") == "false"

    # Precondition: confirm old cat-file -e WOULD have failed on missing prior blob while ls-tree sees the file.
    cat_probe = subprocess.run(
        ["git", "-C", str(partial), "cat-file", "-e", f"{m_v1}:{collect.MANIFEST_REL_PATH}"],
        capture_output=True,
        check=False,
    )
    assert cat_probe.returncode != 0
    ls_probe = subprocess.check_output(
        ["git", "-C", str(partial), "ls-tree", m_v1, "--", collect.MANIFEST_REL_PATH],
        text=True,
    )
    assert collect.MANIFEST_REL_PATH in ls_probe

    # Genuine absence (commit before manifest was added) still returns None cleanly.
    assert collect._read_manifest_optional(c_no_manifest, repo=partial) is None
    # Tree lookup error on invalid commit raises RuntimeError instead of returning None.
    with pytest.raises(RuntimeError, match="manifest_tree_lookup_failed"):
        collect._read_manifest_optional("0" * 40, repo=partial)
    # Missing prior manifest blob must raise (never silently return None).
    with pytest.raises(subprocess.CalledProcessError):
        collect._read_manifest_optional(m_v1, repo=partial)
    # _default_read_merged_at must reject m_auth_only instead of falsely passing!
    with pytest.raises(subprocess.CalledProcessError):
        collect._default_read_merged_at(m_auth_only, repo=partial)

    # End-to-end through Collector + gate check: fails closed.
    row_auth_only = {**RELEASE, "manifest_commit": m_auth_only}
    ev, collector, _ = _collect(
        manual=_manual(release_timeline=[row_auth_only]),
        read_manifest=lambda c: collect._default_read_manifest(c, repo=partial),
        read_merged_at=lambda c: collect._default_read_merged_at(c, repo=partial),
        verify_main_commit=lambda c, g, o: collect._default_verify_main_commit(c, g, o, repo=partial),
    )
    assert f"release_timeline_unverified:{RELEASE['effective_from']}" in collector.gaps
    assert ev["release_timeline"] == []
    assert ev["paper_days"] == []
    assert _gate(ev)["gates"]["G1_identity"]["status"] == "FAIL"


# ---- Card #949 (832-G2b): pending_buys_after_0845 MIN across all runs & as_of same-evening stages ----

EXPECTED_SAME_EVENING_STAGES: tuple[str, ...] = (
    "market-close-refresh",
    "daily-snapshot",
    "finlab-v4-backfill",
    "update",
    "indicator-queue",
    "regime-compute",
    "strategy-learning-mature-evidence",
    "screener",
    "allocator-ev-readiness",
    "ml-predict",
)


def _seed_same_evening_stages(
    world: World,
    day: str,
    *,
    overrides: dict[str, str] | None = None,
    omit: set[str] | None = None,
    include_next_morning_pending: bool = True,
) -> None:
    """Populate ops_chain_stage_state_v1 with prod chain_ids (daily-snapshot in intraday_guard, others in daily_readiness)."""
    overrides = overrides or {}
    omit = omit or set()
    for stage in EXPECTED_SAME_EVENING_STAGES:
        if stage in omit:
            continue
        chain_id = "intraday_guard" if stage == "daily-snapshot" else "daily_readiness"
        status = overrides.get(stage, "success")
        world.run(
            "ops",
            "INSERT INTO ops_chain_stage_state_v1 (business_date, chain_id, stage_id, status) VALUES (?,?,?,?)",
            [day, chain_id, stage, status],
        )
    if include_next_morning_pending:
        for next_morning_stage in ("pipeline", "recommendation"):
            world.run(
                "ops",
                "INSERT INTO ops_chain_stage_state_v1 (business_date, chain_id, stage_id, status) VALUES (?,?,?,?)",
                [day, "daily_readiness", next_morning_stage, "pending"],
            )


def test_card_949_pending_buys_0729_superseded_rewritten_intraday_counts_zero():
    """Card #949 #1/#4: symbol entering at 07:29 TW (prev day 23:29 UTC) in a superseded run and
    rewritten repeatedly through 13:21 TW (05:21 UTC) in the latest ready run -> 0."""
    world = World()
    day = WINDOW[2]  # 2026-11-11
    prev_cal_day = collect._day_minus(day, 1)
    world.run(
        "paper",
        "INSERT INTO pending_buy_runs VALUES (10,?,'superseded'),(11,?,'superseded'),(12,?,'ready')",
        [day, day, day],
    )
    world.run(
        "paper",
        "INSERT INTO pending_buy_items (run_id,symbol,created_at) VALUES "
        "(10,'2330',?),(11,'2330',?),(12,'2330',?),"
        "(10,'2317',?),(12,'2317',?),"
        "(10,'2454',?),(12,'2454',?)",
        [
            f"{prev_cal_day} 23:29:00",  # 07:29 TW
            f"{day} 02:15:00",           # 10:15 TW rewrite
            f"{day} 05:21:00",           # 13:21 TW latest ready run
            f"{prev_cal_day} 23:29:05",  # 07:29:05 TW
            f"{day} 05:21:00",           # 13:21 TW
            f"{day} 00:45:00",           # exactly 08:45:00 TW -> on time
            f"{day} 05:21:00",           # 13:21 TW
        ],
    )
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == day)
    assert health["pending_buys_after_0845"] == 0


def test_card_949_pending_buys_first_seen_after_0845_counts_once_per_symbol():
    """Card #949 #1/#4: symbol first appearing at 10:00 TW (or 08:46 TW) across all runs -> 1 per symbol,
    even if rewritten multiple times; exactly 08:45:00 TW -> 0."""
    world = World()
    day = WINDOW[2]
    world.run(
        "paper",
        "INSERT INTO pending_buy_runs VALUES (20,?,'superseded'),(21,?,'ready')",
        [day, day],
    )
    world.run(
        "paper",
        "INSERT INTO pending_buy_items (run_id,symbol,created_at) VALUES "
        "(20,'2330',?),(21,'2330',?),"  # 08:45:00 TW then 13:21 TW -> 0
        "(20,'2317',?),(21,'2317',?),"  # first at 10:00:00 TW then 13:21 TW -> 1
        "(21,'2454',?)",                # first at 08:46:00 TW -> 1
        [
            f"{day} 00:45:00",
            f"{day} 05:21:00",
            f"{day} 02:00:00",
            f"{day} 05:21:00",
            f"{day} 00:46:00",
        ],
    )
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == day)
    assert health["pending_buys_after_0845"] == 2


def test_card_949_evening_chain_as_of_root_success_uses_root_basis():
    """Card #949 #2: on as_of when root is already success -> 0 with basis='root' and no stage query."""
    world = World()
    as_of = WINDOW[-1]
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == as_of)
    assert health["evening_chain_incomplete"] == 0
    assert evidence["collector"]["evening_chain_basis"] == {"day": as_of, "basis": "root", "stages": None}
    assert not any("ops_chain_stage_state_v1" in sql for _, sql in world.sql)


@pytest.mark.parametrize("root_status", ["triggered", "running", None])
def test_card_949_evening_chain_as_of_non_terminal_root_all_10_stages_success_is_zero(root_status):
    """Card #949 #2/#4: on as_of with root='triggered'/'running'/missing and all 10 required stages
    'success' (while pipeline & recommendation remain 'pending') -> 0, basis='same_evening_stages'."""
    world = World()
    as_of = WINDOW[-1]
    if root_status is None:
        world.run("ops", "DELETE FROM scheduler_execution_tickets_v1 WHERE ticket_id=?", [f"root-{as_of}"])
    else:
        world.run("ops", "UPDATE scheduler_execution_tickets_v1 SET status=? WHERE ticket_id=?", [root_status, f"root-{as_of}"])
    _seed_same_evening_stages(world, as_of, include_next_morning_pending=True)
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == as_of)
    assert health["evening_chain_incomplete"] == 0
    assert evidence["collector"]["evening_chain_basis"] == {
        "day": as_of,
        "basis": "same_evening_stages",
        "stages": {stage: "success" for stage in EXPECTED_SAME_EVENING_STAGES},
    }
    assert tuple(collect.SAME_EVENING_REQUIRED_STAGES) == EXPECTED_SAME_EVENING_STAGES
    assert "pipeline" not in collect.SAME_EVENING_REQUIRED_STAGES
    assert "recommendation" not in collect.SAME_EVENING_REQUIRED_STAGES
    assert len(collect.SAME_EVENING_REQUIRED_STAGES) == 10


def test_card_949_evening_chain_as_of_root_error_is_always_one_without_checking_stages():
    """Card #949 #2/#4: on as_of when root is 'error', ALWAYS return 1 even if all 10 stages are 'success',
    and do NOT query ops_chain_stage_state_v1."""
    world = World()
    as_of = WINDOW[-1]
    world.run("ops", "UPDATE scheduler_execution_tickets_v1 SET status='error' WHERE ticket_id=?", [f"root-{as_of}"])
    _seed_same_evening_stages(world, as_of)
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == as_of)
    assert health["evening_chain_incomplete"] == 1
    assert evidence["collector"]["evening_chain_basis"] == {"day": as_of, "basis": "root", "stages": None}
    assert not any("ops_chain_stage_state_v1" in sql for _, sql in world.sql)


@pytest.mark.parametrize("stage", EXPECTED_SAME_EVENING_STAGES)
def test_card_949_evening_chain_as_of_any_stage_missing_is_one(stage):
    """Card #949 #2/#4: missing ANY ONE of the 10 required stages on as_of -> 1."""
    world = World()
    as_of = WINDOW[-1]
    world.run("ops", "UPDATE scheduler_execution_tickets_v1 SET status='triggered' WHERE ticket_id=?", [f"root-{as_of}"])
    _seed_same_evening_stages(world, as_of, omit={stage})
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == as_of)
    assert health["evening_chain_incomplete"] == 1
    basis = evidence["collector"]["evening_chain_basis"]
    assert basis["day"] == as_of and basis["basis"] == "same_evening_stages"
    assert basis["stages"][stage] == "missing"


@pytest.mark.parametrize("stage", EXPECTED_SAME_EVENING_STAGES)
@pytest.mark.parametrize("bad_status", ["running", "pending", "error", "skipped", "blocked"])
def test_card_949_evening_chain_as_of_any_stage_non_success_is_one(stage, bad_status):
    """Card #949 #2/#4: ANY ONE of the 10 required stages with non-success status on as_of -> 1."""
    world = World()
    as_of = WINDOW[-1]
    world.run("ops", "UPDATE scheduler_execution_tickets_v1 SET status='triggered' WHERE ticket_id=?", [f"root-{as_of}"])
    _seed_same_evening_stages(world, as_of, overrides={stage: bad_status})
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == as_of)
    assert health["evening_chain_incomplete"] == 1
    basis = evidence["collector"]["evening_chain_basis"]
    assert basis["day"] == as_of and basis["basis"] == "same_evening_stages"
    assert basis["stages"][stage] == bad_status


def test_card_949_evening_chain_as_of_stage_table_unreadable_fails_closed():
    """Card #949 #2: if ops_chain_stage_state_v1 cannot be read on as_of, return 1 (fail closed)."""
    world = World()
    as_of = WINDOW[-1]
    world.run("ops", "UPDATE scheduler_execution_tickets_v1 SET status='triggered' WHERE ticket_id=?", [f"root-{as_of}"])
    world.run("ops", "DROP TABLE ops_chain_stage_state_v1")
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == as_of)
    assert health["evening_chain_incomplete"] == 1
    assert evidence["collector"]["evening_chain_basis"] == {
        "day": as_of,
        "basis": "same_evening_stages",
        "stages": {stage: "unreadable" for stage in EXPECTED_SAME_EVENING_STAGES},
    }


def test_card_949_evening_chain_non_as_of_day_still_requires_root_success():
    """Card #949 #2/#4: for any day != as_of, root='triggered' with all 10 stages 'success' is STILL 1."""
    world = World()
    earlier_day = WINDOW[-2]
    world.run("ops", "UPDATE scheduler_execution_tickets_v1 SET status='triggered' WHERE ticket_id=?", [f"root-{earlier_day}"])
    _seed_same_evening_stages(world, earlier_day)
    evidence, _, _ = _collect(world)
    health_earlier = next(r["health"] for r in evidence["paper_days"] if r["date"] == earlier_day)
    health_as_of = next(r["health"] for r in evidence["paper_days"] if r["date"] == WINDOW[-1])
    assert health_earlier["evening_chain_incomplete"] == 1
    assert health_as_of["evening_chain_incomplete"] == 0
    assert evidence["collector"]["evening_chain_basis"] == {"day": WINDOW[-1], "basis": "root", "stages": None}
    assert not any("ops_chain_stage_state_v1" in sql for _, sql in world.sql)


def test_card_918_receipt_main_sha_must_be_in_main_history(tmp_path):
    """Card #918 #3: receipt.release.main_sha must be in main's commit history; an unrelated
    unmerged branch SHA or nonexistent SHA must be rejected by Collector and fail G1."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _git = _git_helper(repo)

    _git("init", "-b", "main")
    _write_repo_manifest(
        repo,
        grant_key=RELEASE["grant_key"],
        owner=RELEASE["execution_owner_version"],
        auth=RELEASE["authorization"],
    )
    _git("add", ".")
    _git("commit", "-m", "v1 manifest", date_iso="2026-10-31T18:00:00+08:00")
    m_v1 = _git("rev-parse", "HEAD")

    # Unrelated side branch commit NEVER merged into main.
    _git("checkout", "-b", "feature/unrelated")
    (repo / "unrelated.txt").write_text("never merged\n", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "unrelated unmerged commit", date_iso="2026-11-22T15:00:00+08:00")
    c_unmerged = _git("rev-parse", "HEAD")

    # V2 branch merged into main at 2026-11-22 18:00.
    v2_auth = "Wei 2026-11-22 AQ: go on v8"
    _git("checkout", "main")
    _git("checkout", "-b", "release/v2")
    _write_repo_manifest(repo, grant_key=RELEASE["grant_key"], owner="native-v8", auth=v2_auth)
    _git("add", ".")
    _git("commit", "-m", "v2 manifest", date_iso="2026-11-22T17:00:00+08:00")
    c_v2 = _git("rev-parse", "HEAD")
    _git("checkout", "main")
    _git("merge", "--no-ff", "release/v2", "-m", "Merge v2", date_iso="2026-11-22T18:00:00+08:00")
    m_v2 = _git("rev-parse", "HEAD")

    # Direct helper checks: commits in main history with matching manifest pass; unmerged or nonexistent fail.
    collect._default_verify_main_commit(m_v1, RELEASE["grant_key"], RELEASE["execution_owner_version"], repo=repo)
    collect._default_verify_main_commit(c_v2, RELEASE["grant_key"], "native-v8", repo=repo)
    collect._default_verify_main_commit(m_v2, RELEASE["grant_key"], "native-v8", repo=repo)
    with pytest.raises(RuntimeError, match="main_sha_not_in_main"):
        collect._default_verify_main_commit(c_unmerged, RELEASE["grant_key"], "native-v8", repo=repo)
    with pytest.raises(RuntimeError, match="main_sha_not_found"):
        collect._default_verify_main_commit("e" * 40, RELEASE["grant_key"], "native-v8", repo=repo)
    with pytest.raises(ValueError, match="bad_main_sha"):
        collect._default_verify_main_commit("not-a-sha", RELEASE["grant_key"], "native-v8", repo=repo)

    # End-to-end Collector + r4_gate_check on an execution_owner_version transition.
    change_day = "2026-11-23"
    row_v1 = {**RELEASE, "manifest_commit": m_v1}
    row_v2 = {
        **RELEASE,
        "effective_from": change_day,
        "execution_owner_version": "native-v8",
        "manifest_commit": c_v2,
        "authorization": v2_auth,
    }
    from_dec = {k: SLICE_A_ID[k] for k in POLICY["paper"]["decision_identity_fields"]}
    to_dec = {**from_dec, "execution_owner_version": "native-v8"}

    def _build_receipt(main_sha: str) -> dict:
        suites = {
            "worker": {"sha": main_sha, "tests": 100, "pass": 100, "fail": 0, "skipped": 0,
                       "base_sha": m_v1, "new_failures": []},
            "controller": {"sha": main_sha, "passed": 100, "failed": 0, "errors": 0, "skipped": 0,
                           "base_sha": m_v1, "new_failures": []},
        }
        body = {
            "schema_version": "d12-replay-receipt-v1",
            "generated_at": "2026-11-22T16:00:00+08:00",
            "effective_paper_day": change_day,
            "approval_option": "核准上車 (Recommended)",
            "release": {"grant_key": row_v2["grant_key"], "main_sha": main_sha},
            "from_identity": from_dec,
            "to_identity": to_dec,
            "from_identity_sha256": gate.sha256_of(from_dec),
            "to_identity_sha256": gate.sha256_of(to_dec),
            "changed_fields": ["execution_owner_version"],
            "replays": [{
                "kind": "native_execution_attest",
                "from_release_sha": m_v1,
                "to_release_sha": main_sha,
                "native_identity_changes": ["worker/src/lib/riskChecks/p7Streak.ts"],
                "suites": suites,
                "metrics": gate.attest_metrics(suites),
            }],
        }
        sha = gate.sha256_of(body)
        return {
            "receipt": body,
            "receipt_sha256": sha,
            "wei_confirmation": {
                "aq_question": f"Approve v8? receipt_sha256={sha}",
                "aq_options": ["核准上車 (Recommended)", "暫緩"],
                "aq_answer": "核准上車 (Recommended)",
                "answered_at": "2026-11-22T17:30:00+08:00",
                "aq_ref": "output/aq-v8.md",
            },
        }

    hooks = dict(
        read_manifest=lambda c: collect._default_read_manifest(c, repo=repo),
        read_merged_at=lambda c: collect._default_read_merged_at(c, repo=repo),
        verify_main_commit=lambda c, g, o: collect._default_verify_main_commit(c, g, o, repo=repo),
    )

    # Valid main_sha in main history (both merge commit m_v2 and merged branch commit c_v2) -> G1 PASS.
    for valid_sha in (m_v2, c_v2):
        ev_ok, col_ok, _ = _collect(
            manual=_manual(release_timeline=[row_v1, row_v2], d12_replay_receipts=[_build_receipt(valid_sha)]),
            **hooks,
        )
        assert not any(g.startswith("d12_receipt_main_sha_unverified:") for g in col_ok.gaps)
        assert len(ev_ok["d12_replay_receipts"]) == 1
        assert _gate(ev_ok)["gates"]["G1_identity"]["status"] == "PASS"

    # Unrelated unmerged commit SHA and nonexistent 40-hex SHA -> rejected by Collector, G1 FAIL.
    for bad_sha in (c_unmerged, "e" * 40):
        ev_bad, col_bad, _ = _collect(
            manual=_manual(release_timeline=[row_v1, row_v2], d12_replay_receipts=[_build_receipt(bad_sha)]),
            **hooks,
        )
        assert "d12_receipt_main_sha_unverified:0" in col_bad.gaps
        assert ev_bad["d12_replay_receipts"] == []
        g1_bad = _gate(ev_bad)["gates"]["G1_identity"]
        assert g1_bad["status"] == "FAIL"
        assert g1_bad["unbridged_change"]["reason"] == "no_receipt"


def test_card_918_verify_main_commit_rejects_shallow_clone(tmp_path):
    """Card #918 #3: _default_verify_main_commit also rejects shallow repositories."""
    origin = tmp_path / "origin"
    origin.mkdir()
    _git_origin = _git_helper(origin)
    _git_origin("init", "-b", "main")
    (origin / "a.txt").write_text("1\n", encoding="utf-8")
    _git_origin("add", ".")
    _git_origin("commit", "-m", "c1", date_iso="2026-12-20T10:00:00+08:00")
    (origin / "a.txt").write_text("2\n", encoding="utf-8")
    _git_origin("add", ".")
    _git_origin("commit", "-m", "c2", date_iso="2026-12-21T10:00:00+08:00")
    head_sha = _git_origin("rev-parse", "HEAD")

    shallow = tmp_path / "shallow"
    subprocess.check_output(
        ["git", "clone", "--depth", "1", origin.as_uri(), str(shallow)],
        text=True,
        stderr=subprocess.STDOUT,
    )
    with pytest.raises(RuntimeError, match="shallow_repository_not_allowed"):
        collect._default_verify_main_commit(head_sha, RELEASE["grant_key"], RELEASE["execution_owner_version"], repo=shallow)


# ---- Card #929: receipt main_sha manifest match, corrupt prior manifest JSON, and missing test coverage ----


def _make_v1_attest_receipt(
    *,
    change_day: str,
    from_sha: str,
    main_sha: str,
    grant_key: str,
    to_owner: str,
    answered_at: str = "2026-11-22T17:30:00+08:00",
) -> dict:
    from_dec = {k: SLICE_A_ID[k] for k in POLICY["paper"]["decision_identity_fields"]}
    to_dec = {**from_dec, "execution_owner_version": to_owner}
    suites = {
        "worker": {"sha": main_sha, "tests": 100, "pass": 100, "fail": 0, "skipped": 0,
                   "base_sha": from_sha, "new_failures": []},
        "controller": {"sha": main_sha, "passed": 100, "failed": 0, "errors": 0, "skipped": 0,
                       "base_sha": from_sha, "new_failures": []},
    }
    body = {
        "schema_version": "d12-replay-receipt-v1",
        "generated_at": "2026-11-22T16:00:00+08:00",
        "effective_paper_day": change_day,
        "approval_option": "核准上車 (Recommended)",
        "release": {"grant_key": grant_key, "main_sha": main_sha},
        "from_identity": from_dec,
        "to_identity": to_dec,
        "from_identity_sha256": gate.sha256_of(from_dec),
        "to_identity_sha256": gate.sha256_of(to_dec),
        "changed_fields": ["execution_owner_version"],
        "replays": [{
            "kind": "native_execution_attest",
            "from_release_sha": from_sha,
            "to_release_sha": main_sha,
            "native_identity_changes": ["worker/src/lib/riskChecks/p7Streak.ts"],
            "suites": suites,
            "metrics": gate.attest_metrics(suites),
        }],
    }
    sha = gate.sha256_of(body)
    return {
        "receipt": body,
        "receipt_sha256": sha,
        "wei_confirmation": {
            "aq_question": f"Approve {to_owner}? receipt_sha256={sha}",
            "aq_options": ["核准上車 (Recommended)", "暫緩"],
            "aq_answer": "核准上車 (Recommended)",
            "answered_at": answered_at,
            "aq_ref": "output/aq-v8.md",
        },
    }


def test_card_929_receipt_main_sha_rejects_old_missing_mismatched_or_corrupt_manifest(tmp_path):
    """Card #929 #1: main_sha in main history must ALSO carry a readable JSON object manifest whose
    runtime_admission == receipt.release.grant_key and execution_owner_version == to_identity.execution_owner_version."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _git = _git_helper(repo)

    # C0: old commit on main BEFORE manifest existed (PR #851 S1 repro).
    _git("init", "-b", "main")
    (repo / "README.md").write_text("init\n", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "initial without manifest", date_iso="2026-10-30T10:00:00+08:00")
    c_no_manifest = _git("rev-parse", "HEAD")

    # M1: v1 manifest (grant=RELEASE['grant_key'], owner='native-v7').
    _write_repo_manifest(
        repo,
        grant_key=RELEASE["grant_key"],
        owner=RELEASE["execution_owner_version"],
        auth=RELEASE["authorization"],
    )
    _git("add", ".")
    _git("commit", "-m", "v1 manifest", date_iso="2026-10-31T18:00:00+08:00")
    m_v1 = _git("rev-parse", "HEAD")

    # M_wrong_grant: owner matches v8, but runtime_admission is an older grant.
    _write_repo_manifest(repo, grant_key="ml:active8:paper_runtime_approval:v1:old-grant", owner="native-v8", auth="old")
    _git("add", ".")
    _git("commit", "-m", "wrong grant manifest", date_iso="2026-11-10T18:00:00+08:00")
    m_wrong_grant = _git("rev-parse", "HEAD")

    # M_wrong_owner: runtime_admission matches new grant, but execution_owner_version is older.
    v2_grant = "ml:active8:paper_runtime_approval:v1:slice-b"
    v2_auth = "Wei 2026-11-22 AQ: go on v8"
    _write_repo_manifest(repo, grant_key=v2_grant, owner="native-v7-old", auth="old-owner")
    _git("add", ".")
    _git("commit", "-m", "wrong owner manifest", date_iso="2026-11-15T18:00:00+08:00")
    m_wrong_owner = _git("rev-parse", "HEAD")

    # M2: true v2 manifest (grant=v2_grant, owner='native-v8').
    _git("checkout", "-b", "release/v2")
    _write_repo_manifest(repo, grant_key=v2_grant, owner="native-v8", auth=v2_auth)
    _git("add", ".")
    _git("commit", "-m", "v2 manifest", date_iso="2026-11-22T17:00:00+08:00")
    c_v2 = _git("rev-parse", "HEAD")
    _git("checkout", "main")
    _git("merge", "--no-ff", "release/v2", "-m", "Merge v2", date_iso="2026-11-22T18:00:00+08:00")
    m_v2 = _git("rev-parse", "HEAD")

    # Later commits on main with corrupt JSON and non-dict JSON manifests (after m_v2 so m_v2's prior history stays valid).
    manifest_file = repo / collect.MANIFEST_REL_PATH
    manifest_file.write_text("{corrupt-json", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "corrupt manifest", date_iso="2026-11-24T10:00:00+08:00")
    m_corrupt = _git("rev-parse", "HEAD")

    manifest_file.write_text("[]\n", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "nondict manifest", date_iso="2026-11-24T11:00:00+08:00")
    m_nondict = _git("rev-parse", "HEAD")

    # Direct verifier assertions.
    collect._default_verify_main_commit(m_v2, v2_grant, "native-v8", repo=repo)
    collect._default_verify_main_commit(c_v2, v2_grant, "native-v8", repo=repo)
    with pytest.raises(subprocess.CalledProcessError):
        collect._default_verify_main_commit(c_no_manifest, v2_grant, "native-v8", repo=repo)
    for mismatched in (m_v1, m_wrong_grant, m_wrong_owner):
        with pytest.raises(RuntimeError, match="main_sha_manifest_mismatch"):
            collect._default_verify_main_commit(mismatched, v2_grant, "native-v8", repo=repo)
    with pytest.raises(json.JSONDecodeError):
        collect._default_verify_main_commit(m_corrupt, v2_grant, "native-v8", repo=repo)
    with pytest.raises(RuntimeError, match="manifest_invalid"):
        collect._default_verify_main_commit(m_nondict, v2_grant, "native-v8", repo=repo)

    # End-to-end Collector + r4_gate_check.
    change_day = "2026-11-23"
    row_v1 = {**RELEASE, "manifest_commit": m_v1}
    row_v2 = {
        **RELEASE,
        "effective_from": change_day,
        "grant_key": v2_grant,
        "execution_owner_version": "native-v8",
        "manifest_commit": c_v2,
        "authorization": v2_auth,
    }
    hooks = dict(
        read_manifest=lambda c: collect._default_read_manifest(c, repo=repo),
        read_merged_at=lambda c: collect._default_read_merged_at(c, repo=repo),
        verify_main_commit=lambda c, g, o: collect._default_verify_main_commit(c, g, o, repo=repo),
    )

    good_receipt = _make_v1_attest_receipt(
        change_day=change_day, from_sha=m_v1, main_sha=m_v2, grant_key=v2_grant, to_owner="native-v8",
    )
    ev_ok, col_ok, _ = _collect(
        manual=_manual(release_timeline=[row_v1, row_v2], d12_replay_receipts=[good_receipt]),
        **hooks,
    )
    assert not any(g.startswith("d12_receipt_main_sha_unverified:") for g in col_ok.gaps)
    assert len(ev_ok["d12_replay_receipts"]) == 1
    assert _gate(ev_ok)["gates"]["G1_identity"]["status"] == "PASS"

    for bad_main_sha in (c_no_manifest, m_v1, m_wrong_grant, m_wrong_owner, m_corrupt, m_nondict):
        bad_receipt = _make_v1_attest_receipt(
            change_day=change_day, from_sha=m_v1, main_sha=bad_main_sha, grant_key=v2_grant, to_owner="native-v8",
        )
        ev_bad, col_bad, _ = _collect(
            manual=_manual(release_timeline=[row_v1, row_v2], d12_replay_receipts=[bad_receipt]),
            **hooks,
        )
        assert "d12_receipt_main_sha_unverified:0" in col_bad.gaps
        assert ev_bad["d12_replay_receipts"] == []
        g1 = _gate(ev_bad)["gates"]["G1_identity"]
        assert g1["status"] == "FAIL"
        assert g1["unbridged_change"]["reason"] == "no_receipt"


@pytest.mark.parametrize("bad_sha", ["not-a-sha", "1234", "a" * 39, "a" * 41, "g" * 40, "A" * 40, "", None, 12345])
def test_card_929_receipt_malformed_main_sha_is_excluded_before_verifier(bad_sha):
    """Card #929 #4 (S3a): malformed main_sha is rejected by Collector with gap and excluded from evidence
    without even calling verify_main_commit."""
    change_day = "2026-11-23"
    later = {
        **RELEASE,
        "effective_from": change_day,
        "execution_owner_version": "native-v8",
        "manifest_commit": COMMIT_2,
        "authorization": "Wei 2026-11-23 AQ: go on v8",
    }
    receipt = _make_v1_attest_receipt(
        change_day=change_day,
        from_sha=COMMIT_1,
        main_sha=COMMIT_2,
        grant_key=later["grant_key"],
        to_owner="native-v8",
    )
    receipt["receipt"]["release"]["main_sha"] = bad_sha

    verifier_calls: list[tuple[str, str, str]] = []

    def _permissive_spy(commit: str, grant: str, owner: str) -> None:
        verifier_calls.append((commit, grant, owner))

    ev, collector, _ = _collect(
        manual=_manual(release_timeline=[RELEASE, later], d12_replay_receipts=[receipt]),
        verify_main_commit=_permissive_spy,
    )
    assert verifier_calls == []
    assert "d12_receipt_main_sha_unverified:0" in collector.gaps
    assert ev["d12_replay_receipts"] == []
    g1 = _gate(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL"
    assert g1["unbridged_change"]["reason"] == "no_receipt"


def test_card_929_collector_without_verify_main_commit_uses_default_verifier(tmp_path, monkeypatch):
    """Card #929 #4 (S3b): instantiating Collector without injecting verify_main_commit exercises the real
    _default_verify_main_commit wiring end-to-end."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _git = _git_helper(repo)

    _git("init", "-b", "main")
    _write_repo_manifest(
        repo,
        grant_key=RELEASE["grant_key"],
        owner=RELEASE["execution_owner_version"],
        auth=RELEASE["authorization"],
    )
    _git("add", ".")
    _git("commit", "-m", "v1 manifest", date_iso="2026-10-31T18:00:00+08:00")
    m_v1 = _git("rev-parse", "HEAD")

    _git("checkout", "-b", "feature/unmerged")
    _write_repo_manifest(repo, grant_key=RELEASE["grant_key"], owner="native-v8", auth="unmerged")
    _git("add", ".")
    _git("commit", "-m", "unmerged v2", date_iso="2026-11-22T15:00:00+08:00")
    c_unmerged = _git("rev-parse", "HEAD")

    v2_auth = "Wei 2026-11-22 AQ: go on v8"
    _git("checkout", "main")
    _git("checkout", "-b", "release/v2")
    _write_repo_manifest(repo, grant_key=RELEASE["grant_key"], owner="native-v8", auth=v2_auth)
    _git("add", ".")
    _git("commit", "-m", "v2 manifest", date_iso="2026-11-22T17:00:00+08:00")
    c_v2 = _git("rev-parse", "HEAD")
    _git("checkout", "main")
    _git("merge", "--no-ff", "release/v2", "-m", "Merge v2", date_iso="2026-11-22T18:00:00+08:00")
    m_v2 = _git("rev-parse", "HEAD")

    monkeypatch.setattr(collect, "ROOT", repo)

    change_day = "2026-11-23"
    row_v1 = {**RELEASE, "manifest_commit": m_v1}
    row_v2 = {
        **RELEASE,
        "effective_from": change_day,
        "execution_owner_version": "native-v8",
        "manifest_commit": c_v2,
        "authorization": v2_auth,
    }

    def _run_default_collector(receipt_sha: str):
        world = World()
        receipt = _make_v1_attest_receipt(
            change_day=change_day,
            from_sha=m_v1,
            main_sha=receipt_sha,
            grant_key=row_v2["grant_key"],
            to_owner="native-v8",
        )
        collector = collect.Collector(
            policy=POLICY,
            manual=_manual(release_timeline=[row_v1, row_v2], d12_replay_receipts=[receipt]),
            signal=_signal(),
            query=world.query,
            kv_get=world.kv_get,
            now=NOW,
        )
        assert collector._verify_main_commit is collect._default_verify_main_commit
        return collector.collect(START), collector

    ev_ok, col_ok = _run_default_collector(m_v2)
    assert not any(g.startswith("d12_receipt_main_sha_unverified:") for g in col_ok.gaps)
    assert len(ev_ok["d12_replay_receipts"]) == 1
    assert _gate(ev_ok)["gates"]["G1_identity"]["status"] == "PASS"

    for bad_sha in (c_unmerged, m_v1):
        ev_bad, col_bad = _run_default_collector(bad_sha)
        assert "d12_receipt_main_sha_unverified:0" in col_bad.gaps
        assert ev_bad["d12_replay_receipts"] == []
        assert _gate(ev_bad)["gates"]["G1_identity"]["status"] == "FAIL"


@pytest.mark.parametrize("bad_content,exc_type", [
    ("{corrupt-json", json.JSONDecodeError),
    ("[]\n", RuntimeError),
    ("null\n", RuntimeError),
])
def test_card_929_prior_manifest_corrupt_or_nondict_json_is_rejected(tmp_path, bad_content, exc_type):
    """Card #929 #3 (S2): a historical commit containing corrupt or non-object JSON in MANIFEST_REL_PATH
    must raise and fail closed instead of being silently skipped."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _git = _git_helper(repo)

    _git("init", "-b", "main")
    _write_repo_manifest(repo, grant_key="g0", owner="native-v6", auth="auth-0")
    _git("add", ".")
    _git("commit", "-m", "initial valid manifest", date_iso="2026-12-20T10:00:00+08:00")

    # Corrupt historical manifest commit on main.
    manifest_file = repo / collect.MANIFEST_REL_PATH
    manifest_file.write_text(bad_content, encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "corrupt prior manifest", date_iso="2026-12-21T10:00:00+08:00")
    c_bad = _git("rev-parse", "HEAD")

    # Later valid manifest commit on main.
    _write_repo_manifest(
        repo,
        grant_key=RELEASE["grant_key"],
        owner=RELEASE["execution_owner_version"],
        auth=RELEASE["authorization"],
    )
    _git("add", ".")
    _git("commit", "-m", "valid v1 manifest", date_iso="2026-12-22T18:00:00+08:00")
    c_v1 = _git("rev-parse", "HEAD")

    with pytest.raises(exc_type):
        collect._read_manifest_optional(c_bad, repo=repo)
    with pytest.raises(exc_type):
        collect._default_read_merged_at(c_v1, repo=repo)

    row_v1 = {**RELEASE, "manifest_commit": c_v1}
    ev, collector, _ = _collect(
        manual=_manual(release_timeline=[row_v1]),
        read_manifest=lambda c: collect._default_read_manifest(c, repo=repo),
        read_merged_at=lambda c: collect._default_read_merged_at(c, repo=repo),
        verify_main_commit=lambda c, g, o: collect._default_verify_main_commit(c, g, o, repo=repo),
    )
    assert f"release_timeline_unverified:{RELEASE['effective_from']}" in collector.gaps
    assert ev["release_timeline"] == []
    assert ev["paper_days"] == []
    assert _gate(ev)["gates"]["G1_identity"]["status"] == "FAIL"


# ---- Card #949 (832-G2b): pending_buys_after_0845 MIN across all runs & as_of same-evening stages ----

EXPECTED_SAME_EVENING_STAGES: tuple[str, ...] = (
    "market-close-refresh",
    "daily-snapshot",
    "finlab-v4-backfill",
    "update",
    "indicator-queue",
    "regime-compute",
    "strategy-learning-mature-evidence",
    "screener",
    "allocator-ev-readiness",
    "ml-predict",
)


def _seed_same_evening_stages(
    world: World,
    day: str,
    *,
    overrides: dict[str, str] | None = None,
    omit: set[str] | None = None,
    include_next_morning_pending: bool = True,
) -> None:
    """Populate ops_chain_stage_state_v1 with prod chain_ids (daily-snapshot in intraday_guard, others in daily_readiness)."""
    overrides = overrides or {}
    omit = omit or set()
    for stage in EXPECTED_SAME_EVENING_STAGES:
        if stage in omit:
            continue
        chain_id = "intraday_guard" if stage == "daily-snapshot" else "daily_readiness"
        status = overrides.get(stage, "success")
        world.run(
            "ops",
            "INSERT INTO ops_chain_stage_state_v1 (business_date, chain_id, stage_id, status) VALUES (?,?,?,?)",
            [day, chain_id, stage, status],
        )
    if include_next_morning_pending:
        for next_morning_stage in ("pipeline", "recommendation"):
            world.run(
                "ops",
                "INSERT INTO ops_chain_stage_state_v1 (business_date, chain_id, stage_id, status) VALUES (?,?,?,?)",
                [day, "daily_readiness", next_morning_stage, "pending"],
            )


def test_card_949_pending_buys_0729_superseded_rewritten_intraday_counts_zero():
    """Card #949 #1/#4: symbol entering at 07:29 TW (prev day 23:29 UTC) in a superseded run and
    rewritten repeatedly through 13:21 TW (05:21 UTC) in the latest ready run -> 0."""
    world = World()
    day = WINDOW[2]  # 2026-11-11
    prev_cal_day = collect._day_minus(day, 1)
    world.run(
        "paper",
        "INSERT INTO pending_buy_runs VALUES (10,?,'superseded'),(11,?,'superseded'),(12,?,'ready')",
        [day, day, day],
    )
    world.run(
        "paper",
        "INSERT INTO pending_buy_items (run_id,symbol,created_at) VALUES "
        "(10,'2330',?),(11,'2330',?),(12,'2330',?),"
        "(10,'2317',?),(12,'2317',?),"
        "(10,'2454',?),(12,'2454',?)",
        [
            f"{prev_cal_day} 23:29:00",  # 07:29 TW
            f"{day} 02:15:00",           # 10:15 TW rewrite
            f"{day} 05:21:00",           # 13:21 TW latest ready run
            f"{prev_cal_day} 23:29:05",  # 07:29:05 TW
            f"{day} 05:21:00",           # 13:21 TW
            f"{day} 00:45:00",           # exactly 08:45:00 TW -> on time
            f"{day} 05:21:00",           # 13:21 TW
        ],
    )
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == day)
    assert health["pending_buys_after_0845"] == 0


def test_card_949_pending_buys_first_seen_after_0845_counts_once_per_symbol():
    """Card #949 #1/#4: symbol first appearing at 10:00 TW (or 08:46 TW) across all runs -> 1 per symbol,
    even if rewritten multiple times; exactly 08:45:00 TW -> 0."""
    world = World()
    day = WINDOW[2]
    world.run(
        "paper",
        "INSERT INTO pending_buy_runs VALUES (20,?,'superseded'),(21,?,'ready')",
        [day, day],
    )
    world.run(
        "paper",
        "INSERT INTO pending_buy_items (run_id,symbol,created_at) VALUES "
        "(20,'2330',?),(21,'2330',?),"  # 08:45:00 TW then 13:21 TW -> 0
        "(20,'2317',?),(21,'2317',?),"  # first at 10:00:00 TW then 13:21 TW -> 1
        "(21,'2454',?)",                # first at 08:46:00 TW -> 1
        [
            f"{day} 00:45:00",
            f"{day} 05:21:00",
            f"{day} 02:00:00",
            f"{day} 05:21:00",
            f"{day} 00:46:00",
        ],
    )
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == day)
    assert health["pending_buys_after_0845"] == 2


def test_card_949_evening_chain_as_of_root_success_uses_root_basis():
    """Card #949 #2: on as_of when root is already success -> 0 with basis='root' and no stage query."""
    world = World()
    as_of = WINDOW[-1]
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == as_of)
    assert health["evening_chain_incomplete"] == 0
    assert evidence["collector"]["evening_chain_basis"] == {"day": as_of, "basis": "root", "stages": None}
    assert not any("ops_chain_stage_state_v1" in sql for _, sql in world.sql)


@pytest.mark.parametrize("root_status", ["triggered", "running", None])
def test_card_949_evening_chain_as_of_non_terminal_root_all_10_stages_success_is_zero(root_status):
    """Card #949 #2/#4: on as_of with root='triggered'/'running'/missing and all 10 required stages
    'success' (while pipeline & recommendation remain 'pending') -> 0, basis='same_evening_stages'."""
    world = World()
    as_of = WINDOW[-1]
    if root_status is None:
        world.run("ops", "DELETE FROM scheduler_execution_tickets_v1 WHERE ticket_id=?", [f"root-{as_of}"])
    else:
        world.run("ops", "UPDATE scheduler_execution_tickets_v1 SET status=? WHERE ticket_id=?", [root_status, f"root-{as_of}"])
    _seed_same_evening_stages(world, as_of, include_next_morning_pending=True)
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == as_of)
    assert health["evening_chain_incomplete"] == 0
    assert evidence["collector"]["evening_chain_basis"] == {
        "day": as_of,
        "basis": "same_evening_stages",
        "stages": {stage: "success" for stage in EXPECTED_SAME_EVENING_STAGES},
    }
    assert tuple(collect.SAME_EVENING_REQUIRED_STAGES) == EXPECTED_SAME_EVENING_STAGES
    assert "pipeline" not in collect.SAME_EVENING_REQUIRED_STAGES
    assert "recommendation" not in collect.SAME_EVENING_REQUIRED_STAGES
    assert len(collect.SAME_EVENING_REQUIRED_STAGES) == 10


def test_card_949_evening_chain_as_of_root_error_is_always_one_without_checking_stages():
    """Card #949 #2/#4: on as_of when root is 'error', ALWAYS return 1 even if all 10 stages are 'success',
    and do NOT query ops_chain_stage_state_v1."""
    world = World()
    as_of = WINDOW[-1]
    world.run("ops", "UPDATE scheduler_execution_tickets_v1 SET status='error' WHERE ticket_id=?", [f"root-{as_of}"])
    _seed_same_evening_stages(world, as_of)
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == as_of)
    assert health["evening_chain_incomplete"] == 1
    assert evidence["collector"]["evening_chain_basis"] == {"day": as_of, "basis": "root", "stages": None}
    assert not any("ops_chain_stage_state_v1" in sql for _, sql in world.sql)


@pytest.mark.parametrize("stage", EXPECTED_SAME_EVENING_STAGES)
def test_card_949_evening_chain_as_of_any_stage_missing_is_one(stage):
    """Card #949 #2/#4: missing ANY ONE of the 10 required stages on as_of -> 1."""
    world = World()
    as_of = WINDOW[-1]
    world.run("ops", "UPDATE scheduler_execution_tickets_v1 SET status='triggered' WHERE ticket_id=?", [f"root-{as_of}"])
    _seed_same_evening_stages(world, as_of, omit={stage})
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == as_of)
    assert health["evening_chain_incomplete"] == 1
    basis = evidence["collector"]["evening_chain_basis"]
    assert basis["day"] == as_of and basis["basis"] == "same_evening_stages"
    assert basis["stages"][stage] == "missing"


@pytest.mark.parametrize("stage", EXPECTED_SAME_EVENING_STAGES)
@pytest.mark.parametrize("bad_status", ["running", "pending", "error", "skipped", "blocked"])
def test_card_949_evening_chain_as_of_any_stage_non_success_is_one(stage, bad_status):
    """Card #949 #2/#4: ANY ONE of the 10 required stages with non-success status on as_of -> 1."""
    world = World()
    as_of = WINDOW[-1]
    world.run("ops", "UPDATE scheduler_execution_tickets_v1 SET status='triggered' WHERE ticket_id=?", [f"root-{as_of}"])
    _seed_same_evening_stages(world, as_of, overrides={stage: bad_status})
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == as_of)
    assert health["evening_chain_incomplete"] == 1
    basis = evidence["collector"]["evening_chain_basis"]
    assert basis["day"] == as_of and basis["basis"] == "same_evening_stages"
    assert basis["stages"][stage] == bad_status


def test_card_949_evening_chain_as_of_stage_table_unreadable_fails_closed():
    """Card #949 #2: if ops_chain_stage_state_v1 cannot be read on as_of, return 1 (fail closed)."""
    world = World()
    as_of = WINDOW[-1]
    world.run("ops", "UPDATE scheduler_execution_tickets_v1 SET status='triggered' WHERE ticket_id=?", [f"root-{as_of}"])
    world.run("ops", "DROP TABLE ops_chain_stage_state_v1")
    evidence, _, _ = _collect(world)
    health = next(r["health"] for r in evidence["paper_days"] if r["date"] == as_of)
    assert health["evening_chain_incomplete"] == 1
    assert evidence["collector"]["evening_chain_basis"] == {
        "day": as_of,
        "basis": "same_evening_stages",
        "stages": {stage: "unreadable" for stage in EXPECTED_SAME_EVENING_STAGES},
    }


def test_card_949_evening_chain_non_as_of_day_still_requires_root_success():
    """Card #949 #2/#4: for any day != as_of, root='triggered' with all 10 stages 'success' is STILL 1."""
    world = World()
    earlier_day = WINDOW[-2]
    world.run("ops", "UPDATE scheduler_execution_tickets_v1 SET status='triggered' WHERE ticket_id=?", [f"root-{earlier_day}"])
    _seed_same_evening_stages(world, earlier_day)
    evidence, _, _ = _collect(world)
    health_earlier = next(r["health"] for r in evidence["paper_days"] if r["date"] == earlier_day)
    health_as_of = next(r["health"] for r in evidence["paper_days"] if r["date"] == WINDOW[-1])
    assert health_earlier["evening_chain_incomplete"] == 1
    assert health_as_of["evening_chain_incomplete"] == 0
    assert evidence["collector"]["evening_chain_basis"] == {"day": WINDOW[-1], "basis": "root", "stages": None}
    assert not any("ops_chain_stage_state_v1" in sql for _, sql in world.sql)
