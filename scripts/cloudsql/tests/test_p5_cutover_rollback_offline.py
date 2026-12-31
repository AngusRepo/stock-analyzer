#!/usr/bin/env python3
"""Card #958 (P5 r2): Offline Unit, Contract & Mutation RED Tests for All P5 Cutover/Rollback Tools
(Covering Claude SA Decisions #1-#12, CR r1 #1-#25, and M1-c Card #991 Auto-Page-Shrink)."""
from __future__ import annotations

import datetime as dt
import io
import hashlib
import json
import sqlite3
import sys
from pathlib import Path
from typing import Any

import pytest

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import p5_common as common  # noqa: E402
import p5_export_import as export_import  # noqa: E402
import p5_freeze_writes as freeze_writes  # noqa: E402
import p5_pg_to_d1_backfill as backfill  # noqa: E402
import p5_rollback_to_d1 as rollback  # noqa: E402
import p5_verify_cutover as verify_cutover  # noqa: E402
import pg_native_routing_switch as switch_routing  # noqa: E402
import schema_logical  # noqa: E402


@pytest.fixture(autouse=True)
def _cutover_weekend_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Gate dates are checked against today; pin it to the cutover Saturday."""
    monkeypatch.setattr(verify_cutover, "_today_tw", lambda: dt.date(2027, 1, 9))


def _make_valid_paper_rollback_guard_payload(trade_date: str = "2027-01-09") -> dict[str, Any]:
    return {
        "trade_date": trade_date,
        "writes_stopped_confirmed": True,
        "snapshot_rows": [
            {
                "trade_date": trade_date,
                "invalidated_at": "2027-01-09T07:00:00Z",
                "invalidated_reason": "p5_rollback_to_d1",
            }
        ],
        "role_privileges": [
            {"role": role, "privilege": priv, "has_privilege": False}
            for role in switch_routing.CANONICAL_PAPER_WORKER_ROLES
            for priv in switch_routing.PAPER_WRITE_PRIVILEGES
        ],
    }


def _make_valid_verify_evidence() -> dict[str, Any]:
    return {
        "table_parity": {
            "domains": list(common.CUTOVER_DOMAIN_ORDER),
            "diff_count": 0,
            "checksum_verified": True,
        },
        "db_routing_scope_missing": 0,
        "registry_check_raw": {
            "ok": True,
            "errors": [],
            "inventory": {
                "by_domain": {
                    d: {"effective_missing": 0, "locked_writes": 0}
                    for d in common.CUTOVER_DOMAIN_ORDER
                }
            },
        },
        "w5_e2e_parity_3day": {
            "schema_version": verify_cutover.W5_PARITY_SCHEMA_VERSION,
            "target": "local_replay",
            "trading_days": ["2026-12-28", "2026-12-29", "2026-12-30"],
            "unexplained_diffs": 0,
            "cutover_verdict": "GO",
            "domain_verdicts": {d: "GO" for d in common.CUTOVER_DOMAIN_ORDER},
            "unexplained_diffs_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER},
        },
        "rollback_drill_receipt": {
            "schema_version": verify_cutover.ROLLBACK_SCHEMA_VERSION,
            "action": "apply",
            "domains": list(common.ROLLBACK_DOMAIN_ORDER),
            "status": "PASS",
            "rollback_wall_clock_sec": 42.5,
            "extrapolated_full_day_sec": 410.0,
            "reconciliation_diff_count": 0,
        },
        "prior_trading_day": {
            "schema_version": verify_cutover.PRIOR_DAY_SCHEMA_VERSION,
            "trading_date": "2027-01-08",
            "failures": 0,
        },
        "premarket_latency": {
            "schema_version": verify_cutover.PREMARKET_LATENCY_SCHEMA_VERSION,
            "projected_finish_tw": "08:38",
            "deadline_tw": "08:45",
            "deadline_met": True,
        },
        "strict_precheck_receipt": {
            "schema_version": verify_cutover.STRICT_PRECHECK_SCHEMA_VERSION,
            "domains": list(common.CUTOVER_DOMAIN_ORDER),
            "all_domain_keys_present": True,
            "strict_enableable": True,
            "kv_cache_ttl_waited_sec": 65.0,
        },
        "infra_prereqs_receipt": {
            "schema_version": verify_cutover.PREREQ_CHECKS_SCHEMA_VERSION,
            "role_grants_verified": True,
            "controller_strict_env_enabled": True,
            "main_worker_hyperdrive_bound": True,
            "monitoring_worker_hyperdrive_bound": True,
            "pg_migrations_clean": True,
        },
    }


def _go_receipt() -> dict[str, Any]:
    # These tests exercise the switch, not the gates; the raw-receipt path has its own test below.
    return {**verify_cutover.evaluate_cutover_gates(evidence=_make_valid_verify_evidence()), "raw_receipts_mode": True}


def _preseeded_kv() -> dict[str, str]:
    kv = {
        f"db:routing:v1:{d}": json.dumps({"mode": "d1_only", "routing_revision": 1})
        for d in common.CUTOVER_DOMAIN_ORDER
    }
    kv["db:routing:v1:learning"] = json.dumps({"mode": "dual_write_read_d1", "routing_revision": 1})
    kv["db:routing:strict"] = "false"
    return kv


# ── SA #1 & #5 & #6 & #8 Static Contracts ────────────────────────────────────


def test_sa1_changelog_migration_headers_and_additive_hygiene() -> None:
    sql = common.CHANGELOG_MIGRATION_PATH.read_text(encoding="utf-8")
    lines = [l.strip() for l in sql.splitlines()[:10]]
    assert "-- pg-migrate: kind=destructive" in lines
    assert "-- pg-migrate: tx=on" in lines
    assert "-- pg-migrate: baseline=run" in lines
    assert "SET search_path = sv_compat, pg_temp" in sql
    assert "p5_cutover_changelog_v1" in sql
    assert "BEFORE TRUNCATE" in sql
    assert "DROP TRIGGER" not in sql.upper()
    assert "AUTOINCREMENT" not in sql.upper()


def test_sa5_single_switch_tool_and_sa6_no_unused_outbox_kv_key() -> None:
    assert not (CLOUDSQL_DIR / "p5_switch_routing.py").exists()
    assert (CLOUDSQL_DIR / "pg_native_routing_switch.py").is_file()
    assert not hasattr(common, "OPS_LEARNING_MIRROR_OUTBOX_ROUTING_KEY")
    assert set(common.HARDCODED_D1_ONLY_OPS_TABLES) == {
        "pg_mirror_outbox_v1",
        "pg_mirror_outbox_parts_v1",
    }
    for tbl in common.HARDCODED_D1_ONLY_OPS_TABLES:
        assert common.is_excluded_backfill_table(tbl) is True


def test_sa8_kv_routing_runtime_registry_covers_all_7_domains_and_strict() -> None:
    reg = common.load_kv_routing_runtime_registry()
    assert set(reg["keys"].keys()) == set(common.REGISTERED_ROUTING_KV_KEYS)
    assert len(reg["keys"]) == 8
    for k, entry in reg["keys"].items():
        assert entry["ownership"] == "runtime_owned"
        assert entry["drift_policy"] == "alert_only_no_auto_writeback"
        assert entry["optuna"] is False
        assert entry["require_receipt"] is True


# ── Tool 1: p5_freeze_writes.py (SA #3, SA #9, CR #4, #17, #18) ──────────────


def test_freeze_writes_plan_and_prod_go_guard(tmp_path: Path) -> None:
    receipt = freeze_writes.run_freeze_writes(
        target="prod",
        apply=False,
        go=False,
        out_path=tmp_path / "freeze_plan.json",
    )
    assert receipt["status"] == "PLAN_OK"
    assert len(receipt["planned_pause_retention_jobs_10"]) == 10
    assert len(receipt["dormant_retention_jobs_8_verified_paused"]) == 8

    with pytest.raises(common.GoFlagRequiredError):
        freeze_writes.run_freeze_writes(target="prod", apply=True, go=False)


@pytest.mark.parametrize(
    "bad_probe",
    [
        {"cloud_run_jobs": lambda: None, "cloudflare_queues": lambda: 0, "worker_running_tickets": lambda: 0, "admin_apis": lambda: 0},
        {"cloud_run_jobs": lambda: -1, "cloudflare_queues": lambda: 0, "worker_running_tickets": lambda: 0, "admin_apis": lambda: 0},
        {"cloud_run_jobs": lambda: 0, "cloudflare_queues": lambda: (_ for _ in ()).throw(RuntimeError("cf_503")), "worker_running_tickets": lambda: 0, "admin_apis": lambda: 0},
        {"cloud_run_jobs": lambda: 0, "cloudflare_queues": lambda: 0, "worker_running_tickets": lambda: 0},  # missing admin_apis
    ],
)
def test_sa3_freeze_fails_closed_when_any_writer_probe_unknown(
    bad_probe: dict[str, Any], tmp_path: Path
) -> None:
    with pytest.raises(freeze_writes.WriteFreezeProbeUnknownError):
        freeze_writes.run_freeze_writes(
            domains=("core",),
            target="local",
            apply=True,
            scheduler_state_file=tmp_path / "sched.json",
            writer_probes=bad_probe,
        )


def test_sa9_cr17_cr18_freeze_skips_already_paused_and_unfreeze_restores_only_originally_enabled(
    tmp_path: Path,
) -> None:
    state_file = tmp_path / "sched_state.json"
    jobs = common.load_scheduler_jobs()
    init_state = freeze_writes._default_local_scheduler_state(jobs)
    # CR #18: simulate 2 write jobs that were ALREADY paused before cutover!
    writers = common.classify_freeze_targets(jobs)["write_schedulers"]
    pre_paused = writers[:2]
    for j in pre_paused:
        init_state["jobs"][j] = "PAUSED"
    common.atomic_write_json(state_file, init_state)

    paused_calls: list[str] = []
    freeze_rec = freeze_writes.run_freeze_writes(
        domains=("core",),
        target="local",
        apply=True,
        scheduler_state_file=state_file,
        pause_fn=paused_calls.append,
        out_path=tmp_path / "freeze.json",
    )
    assert freeze_rec["status"] == "FROZEN_OK"
    # Already-paused jobs MUST be skipped (not re-paused) and recorded!
    assert set(pre_paused) <= set(freeze_rec["already_paused_skipped"])
    for j in pre_paused:
        assert j not in paused_calls
        assert freeze_rec["original_job_states"][j] == "PAUSED"

    # SA #9 / CR #17: Unfreeze restores ONLY originally-ENABLED jobs, keeping pre-paused, hold-2, & dormant-8 PAUSED!
    resumed_calls: list[str] = []
    unfreeze_rec = freeze_writes.run_unfreeze_writes(
        freeze_receipt=freeze_rec,
        target="local",
        apply=True,
        scheduler_state_file=state_file,
        resume_fn=resumed_calls.append,
        now_utc=dt.datetime(2027, 1, 10, 10, 0, tzinfo=dt.timezone.utc),  # 18:00 TW < 20:00 TW
        out_path=tmp_path / "unfreeze.json",
    )
    assert unfreeze_rec["status"] == "UNFROZEN_OK"
    assert unfreeze_rec["completed_before_deadline"] is True
    st_after = json.loads(state_file.read_text(encoding="utf-8"))["jobs"]
    for j in pre_paused:
        assert st_after[j] == "PAUSED"
        assert j not in resumed_calls
    for j in common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS + common.DORMANT_RETENTION_JOBS_8:
        assert st_after[j] == "PAUSED"
    for j in common.RESUMABLE_RETENTION_JOBS_8:
        assert st_after[j] == "ENABLED"
    for j in writers[2:]:
        assert st_after[j] == "ENABLED"


def test_cr18_freeze_failure_midway_writes_incomplete_receipt(tmp_path: Path) -> None:
    state_file = tmp_path / "sched.json"
    out = tmp_path / "freeze_fail.json"
    seen: list[str] = []

    def boom_pause(jid: str) -> None:
        seen.append(jid)
        if len(seen) == 3:
            raise RuntimeError("gcloud pause error")

    with pytest.raises(freeze_writes.FreezeIncompleteError):
        freeze_writes.run_freeze_writes(
            domains=("core",),
            target="local",
            apply=True,
            scheduler_state_file=state_file,
            pause_fn=boom_pause,
            out_path=out,
        )
    rec = json.loads(out.read_text(encoding="utf-8"))
    assert rec["status"] == "FREEZE_INCOMPLETE"
    assert len(rec["paused_before_failure"]) == 2
    assert rec["original_job_states"]


def test_freeze_writes_local_apply_pauses_10_retention_and_drains(tmp_path: Path) -> None:
    state_file = tmp_path / "sched_state.json"
    sqlite_dir = tmp_path / "d1"
    sqlite_dir.mkdir()
    for dom in ("core", "market"):
        conn = sqlite3.connect(str(sqlite_dir / f"{dom}.sqlite"))
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY, val TEXT)")
        conn.execute("INSERT INTO t1 (id, val) VALUES (1, 'a'), (2, 'b')")
        conn.commit()
        conn.close()

    remaining = [2, 1, 0]
    receipt = freeze_writes.run_freeze_writes(
        domains=("core", "market"),
        target="local",
        apply=True,
        scheduler_state_file=state_file,
        sqlite_dir=sqlite_dir,
        inflight_probe_fn=lambda: remaining.pop(0) if remaining else 0,
        out_path=tmp_path / "freeze_apply.json",
    )
    assert receipt["status"] == "FROZEN_OK"
    assert len(receipt["paused_retention_jobs"]) == 10
    assert receipt["in_flight_drained"] is True
    assert receipt["drain_polls"] == 3
    assert receipt["baseline_row_counts"]["core"]["t1"] == 2
    assert receipt["baseline_table_digests"]["core"]["t1"]["rows"] == 2


def test_freeze_writes_drain_timeout_fails_closed(tmp_path: Path) -> None:
    state_file = tmp_path / "sched_state.json"
    with pytest.raises(freeze_writes.FreezeDrainTimeoutError):
        freeze_writes.run_freeze_writes(
            domains=("core",),
            target="local",
            apply=True,
            scheduler_state_file=state_file,
            drain_timeout_sec=0.05,
            inflight_probe_fn=lambda: 1,
        )


# ── Tool 2: p5_export_import.py (SA #7, Card #991 Auto-Page-Shrink, CR #1, #2) ─


def test_export_import_enforces_exact_spec_8_2_domain_order() -> None:
    assert export_import.validate_cutover_domain_order(common.CUTOVER_DOMAIN_ORDER) == list(
        common.CUTOVER_DOMAIN_ORDER
    )
    with pytest.raises(export_import.DomainOrderError):
        export_import.validate_cutover_domain_order(("market", "core"))
    with pytest.raises(export_import.DomainOrderError):
        export_import.validate_cutover_domain_order(("paper", "ops"))


def test_sa7_trial_import_must_target_sv_trial_20270102(tmp_path: Path) -> None:
    assert export_import.validate_formal_target_db("sv_trial_20270102", is_trial=True) == "sv_trial_20270102"
    assert export_import.validate_formal_target_db("stockvision", is_trial=False) == "stockvision"
    # Trial MUST NEVER touch prod `stockvision`!
    with pytest.raises(export_import.TrialTargetViolationError):
        export_import.validate_formal_target_db("stockvision", is_trial=True)
    # Prod cutover MUST NOT target trial DB!
    with pytest.raises(export_import.TrialTargetViolationError):
        export_import.validate_formal_target_db("sv_trial_20270102", is_trial=False)


def test_card_991_auto_page_shrink_defaults_and_adaptive_halving(tmp_path: Path) -> None:
    assert export_import.default_adaptive_page_size({"name": "l4_portfolio_plans_v1", "columns": []}) == 8
    assert export_import.default_adaptive_page_size({"name": "daily_recommendations", "columns": []}) == 200
    assert export_import.default_adaptive_page_size({"name": "foo_wide", "columns": [{"name": "payload_json"}]}) == 500
    assert export_import.default_adaptive_page_size({"name": "stocks", "columns": [{"name": "symbol"}]}) == 5000

    # Synthetic wide table starting at page_size=200 (daily_recommendations); simulate >50MB error when LIMIT > 25!
    logical = {
        "schema_version": "stockvision-cloudsql-logical-v2",
        "domain": "core",
        "source": "prod_d1",
        "sqlite_sequence": {},
        "tables": [
            {
                "name": "daily_recommendations",
                "without_rowid": False,
                "rowid_alias": "id",
                "autoincrement": False,
                "columns": [
                    {"name": "id", "decl_type": "INTEGER", "pk_pos": 1},
                    {"name": "payload_json", "decl_type": "TEXT", "pk_pos": 0},
                ],
                "checks": [],
            }
        ],
    }
    all_rows = [{"__d1_rowid": i, "id": i, "payload_json": f"row_{i}"} for i in range(1, 61)]
    seen_limits: list[int] = []

    def fake_query(sql: str) -> tuple[str, list[dict[str, Any]], int]:
        if "sqlite_sequence" in sql:
            return "[]", [], 0
        import re as _re

        m_lim = _re.search(r"LIMIT\s+(\d+)", sql)
        lim = int(m_lim.group(1)) if m_lim else 200
        seen_limits.append(lim)
        if lim > 25:
            raise RuntimeError("D1 REST page response exceeds 50 MB limit; lower --page-size")
        m_gt = _re.search(r"rowid\s*>\s*(-?\d+)", sql)
        after = int(m_gt.group(1)) if m_gt else 0
        page = [r for r in all_rows if r["__d1_rowid"] > after][:lim]
        return json.dumps(page), page, len(page)

    res = export_import.export_d1_domain_adaptive(
        domain="core",
        db_name="stockvision-core-db",
        logical_schema=logical,
        out_dir=tmp_path / "exp_adaptive",
        exclusions=export_import.ddl_builder.load_exclusions(),
        query_fn=fake_query,
    )
    assert res["total_rows"] == 60
    assert res["final_page_sizes"]["daily_recommendations"] == 25
    # Halving progression: 200 -> 100 -> 50 -> 25
    assert seen_limits[:4] == [200, 100, 50, 25]
    assert len(res["shrink_events"]) == 3
    lines = (tmp_path / "exp_adaptive" / "daily_recommendations.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 60
    assert [json.loads(l)["id"] for l in lines] == list(range(1, 61))

    # Mutation RED: if page_size=1 STILL fails with >50MB, fail closed with PageShrinkExhaustedError!
    with pytest.raises(export_import.PageShrinkExhaustedError):
        export_import.export_d1_domain_adaptive(
            domain="core",
            db_name="stockvision-core-db",
            logical_schema=logical,
            out_dir=tmp_path / "exp_fail",
            exclusions=export_import.ddl_builder.load_exclusions(),
            query_fn=lambda sql: ("[]", [], 0) if "sqlite_sequence" in sql else (_ for _ in ()).throw(RuntimeError("HTTP 413 payload too large")),
        )


def test_cr1_cr2_prod_export_import_rejects_repo_schema_and_missing_proxy_and_runs_with_real_runners(
    tmp_path: Path,
) -> None:
    good_deny = [{"startDate": "2027-01-02", "endDate": "2027-01-11"}]

    # Without --prod-schema-dir -> refuses repo@ schema for prod apply (CR #2)!
    sat_tw = dt.datetime(2027, 1, 9, 10, 0, tzinfo=dt.timezone(dt.timedelta(hours=8)))
    with pytest.raises(export_import.ProdSchemaProvenanceError):
        export_import.run_export_import(
            domains=("core",),
            mode="prod",
            apply=True,
            go=True,
            work_dir=tmp_path / "no_prod_schema",
            deny_periods=good_deny,
            now_tw=sat_tw,
        )

    # With repo@-sourced schema -> still refused!
    bad_schema_dir = tmp_path / "bad_schemas"
    bad_schema_dir.mkdir()
    for dom in ("core", "ops", "paper"):
        sc = schema_logical.extract_logical_from_repo(dom)
        sc["source"] = "repo@HEAD"
        (bad_schema_dir / f"{dom}.json").write_text(json.dumps(sc), encoding="utf-8")
    with pytest.raises(export_import.ProdSchemaProvenanceError):
        export_import.run_export_import(
            domains=("core",),
            mode="prod",
            apply=True,
            go=True,
            prod_schema_dir=bad_schema_dir,
            work_dir=tmp_path / "bad_src",
            deny_periods=good_deny,
            now_tw=sat_tw,
        )

    # With prod-captured schema + missing proxy port -> refused (CR #1: never fake OK!)
    prod_schema_dir = tmp_path / "prod_schemas"
    prod_schema_dir.mkdir()
    for dom in ("core", "ops", "paper"):
        sc = schema_logical.extract_logical_from_repo(dom)
        sc["source"] = "prod_d1_20270109"
        (prod_schema_dir / f"{dom}.json").write_text(json.dumps(sc), encoding="utf-8")
    with pytest.raises(ValueError, match="formal-proxy-port"):
        export_import.run_export_import(
            domains=("core",),
            mode="prod",
            apply=True,
            go=True,
            prod_schema_dir=prod_schema_dir,
            work_dir=tmp_path / "no_proxy",
            deny_periods=good_deny,
            now_tw=sat_tw,
        )

    # With real prod schema + runners -> executes export/import/verify/working_set/changelog cleanly!
    calls: list[str] = []
    rec = export_import.run_export_import(
        domains=("core",),
        mode="prod",
        apply=True,
        go=True,
        is_trial=True,
        formal_db="sv_trial_20270102",
        formal_proxy_port=54321,
        prod_schema_dir=prod_schema_dir,
        work_dir=tmp_path / "prod_ok",
        deny_periods=good_deny,
        now_tw=sat_tw,
        prod_export_runner=lambda **kw: (calls.append(f"exp:{kw['db_name']}"), {"table_count": 5, "total_rows": 100, "shrink_events": []})[1],
        prod_load_runner=lambda **kw: (calls.append(f"load:{kw['formal_db']}"), {"status": "LOAD_READBACK_OK"})[1],
        prod_verify_runner=lambda **kw: (calls.append("ver"), {"ok": True, "catalog_diff_count": 0, "data_mismatch_count": 0, "sequences_behind": []})[1],
        prod_working_set_runner=lambda doms: (calls.append("ws"), {"total_bytes": 1024})[1],
        prod_changelog_runner=lambda doms: (calls.append("chg"), {"ok": True, "tables_instrumented": 5, "changelog_trigger_count": 20})[1],
    )
    assert rec["status"] == "EXPORT_IMPORT_OK"
    assert rec["formal_db"] == "sv_trial_20270102"
    assert calls == ["exp:stockvision-core-db", "load:sv_trial_20270102", "ver", "ws", "chg"]


def test_export_import_recaptures_ops_paper_and_checks_deny_periods(tmp_path: Path) -> None:
    old_deny = [{"startDate": "2027-01-02", "endDate": "2027-01-04", "time": "00:00:00"}]
    bad_check = common.check_deny_period_coverage(old_deny)
    assert bad_check["ok"] is False
    assert "2027-01-09" in bad_check["uncovered_dates"]
    with pytest.raises(export_import.MaintenanceDenyPeriodError):
        export_import.run_export_import(
            domains=("core",),
            mode="local-rehearsal",
            apply=True,
            work_dir=tmp_path / "fail_deny",
            deny_periods=old_deny,
            require_deny_period_valid=True,
        )

    runbook_deny = [{"startDate": "2027-01-02", "endDate": "2027-01-11"}]
    assert common.check_deny_period_coverage(runbook_deny, common.CUTOVER_DENY_DATES)["ok"] is True

    plan = export_import.run_export_import(
        domains=("core", "execution"),
        mode="prod",
        apply=False,
        work_dir=tmp_path / "plan_ok",
        deny_periods=runbook_deny,
        out_path=tmp_path / "plan_receipt.json",
    )
    assert plan["status"] == "PLAN_OK"
    assert plan["domain_timings"][0]["db_name"] == "stockvision-core-db"
    assert "--db stockvision-core-db" in plan["domain_timings"][0]["prod_commands"][1]
    assert "capture_prod_schema.py" in plan["domain_timings"][0]["prod_commands"][0]


# ── Tool 3: p5_verify_cutover.py (SA #11, SA #12, CR §3) ─────────────────────


def test_sa12_verify_cutover_reads_all_8_raw_receipts_directly(tmp_path: Path) -> None:
    rdir = tmp_path / "receipts"
    rdir.mkdir()
    now_iso = common.utc_now_iso()
    ext_env = {
        "git_sha": common.git_head_sha(),
        "started_at": now_iso,
        "finished_at": now_iso,
        "target": "formal",
        "raw_output_sha256": "sha256:" + hashlib.sha256(b"{}").hexdigest(),
    }
    for name in ("scope_audit", "registry", "w5_parity", "prior_day", "w5_prev_day", "premarket_latency", "infra_prereqs"):
        (rdir / f"{name}_raw.json").write_text("{}", encoding="utf-8")
    (rdir / "export_import_receipt.json").write_text(
        json.dumps(
            {
                "schema_version": verify_cutover.EXPORT_IMPORT_SCHEMA_VERSION,
                "action": "apply",
                "status": "EXPORT_IMPORT_OK",
                "mode": "prod",
                "formal_db": "stockvision",
                "git_sha": common.git_head_sha(),
                "completed_at_utc": now_iso,
                "changelog_triggers": {"ok": True},
                "is_trial": False,
                "working_set": {"total_bytes": 4096},
                "domain_timings": [
                    {
                        "domain": d,
                        "verify_ok": True,
                        "catalog_diff_count": 0,
                        "data_mismatch_count": 0,
                        "sequences_behind": [],
                    }
                    for d in common.CUTOVER_DOMAIN_ORDER
                ],
            }
        ),
        encoding="utf-8",
    )
    (rdir / "scope_audit_receipt.json").write_text(
        json.dumps(
            {
                **ext_env,
                "schema_version": verify_cutover.SCOPE_AUDIT_SCHEMA_VERSION,
                "db_routing_scope_missing": 0,
            }
        ),
        encoding="utf-8",
    )
    reg_raw_obj = {
        "ok": True,
        "errors": [],
        "inventory": {
            "by_domain": {
                d: {"effective_missing": 0, "locked_writes": 0}
                for d in common.CUTOVER_DOMAIN_ORDER
            }
        },
    }
    reg_raw_bytes = json.dumps(reg_raw_obj).encode("utf-8")
    (rdir / "registry_raw.json").write_bytes(reg_raw_bytes)
    (rdir / "registry_receipt.json").write_text(
        json.dumps(
            {
                **ext_env,
                "raw_output_sha256": "sha256:" + hashlib.sha256(reg_raw_bytes).hexdigest(),
                "schema_version": verify_cutover.REGISTRY_AUDIT_SCHEMA_VERSION,
                **reg_raw_obj,
            }
        ),
        encoding="utf-8",
    )
    (rdir / "w5_parity_receipt.json").write_text(
        json.dumps(
            {
                **ext_env,
                "schema_version": verify_cutover.W5_PARITY_SCHEMA_VERSION,
                "target": "local_replay",
                "trading_days": ["2026-12-28", "2026-12-29", "2026-12-30"],
                "unexplained_diffs": 0,
                "cutover_verdict": "GO",
                "domain_verdicts": {d: "GO" for d in common.CUTOVER_DOMAIN_ORDER},
                "unexplained_diffs_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER},
            }
        ),
        encoding="utf-8",
    )
    (rdir / "rollback_drill_receipt.json").write_text(
        json.dumps(
            {
                "schema_version": verify_cutover.ROLLBACK_SCHEMA_VERSION,
                "action": "apply",
                "domains": list(common.ROLLBACK_DOMAIN_ORDER),
                "status": "PASS",
                "git_sha": common.git_head_sha(),
                "completed_at_utc": now_iso,
                "rollback_wall_clock_sec": 35.0,
                "extrapolated_full_day_sec": 420.0,
                "extrapolated_from_rows": 50000,
                "mutated_rows": 1200,
                "pre_flip_compare_requests": 300,
                "d1_batch_latency_source": "measured",
                "reconciliation_diff_count": 0,
            }
        ),
        encoding="utf-8",
    )
    (rdir / "prior_day_receipt.json").write_text(
        json.dumps(
            {
                **ext_env,
                "schema_version": verify_cutover.PRIOR_DAY_SCHEMA_VERSION,
                "trading_date": "2027-01-08",
                "verdict": "GO",
                "failures": 0,
                "domains": list(common.CUTOVER_DOMAIN_ORDER),
                "checks": {
                    k: {"ok": True}
                    for k in (
                        "pg_server_settings",
                        "role_logins",
                        "migration_manifest_sha",
                        "catalog_and_indexes",
                        "sv_compat_functions_and_triggers",
                        "permission_matrix",
                        "cloudsql_backup_and_pitr",
                        "connection_headroom",
                        "autovacuum_enabled",
                    )
                },
            }
        ),
        encoding="utf-8",
    )
    (rdir / "w5_prev_day_receipt.json").write_text(json.dumps({
            **ext_env,
            "schema_version": verify_cutover.W5_PREV_DAY_SCHEMA_VERSION,
            "target": "local_replay",
            "trading_days": ["2027-01-08"],
            "unexplained_diffs": 0,
            "cutover_verdict": "GO",
            "domain_verdicts": {d: "GO" for d in common.CUTOVER_DOMAIN_ORDER},
            "unexplained_diffs_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER},
        }), encoding="utf-8")
    (rdir / "premarket_latency_receipt.json").write_text(
        json.dumps(
            {
                **ext_env,
                "schema_version": verify_cutover.PREMARKET_LATENCY_SCHEMA_VERSION,
                "projected_finish_tw": "08:38",
                "deadline_tw": "08:45",
                "deadline_met": True,
            }
        ),
        encoding="utf-8",
    )
    (rdir / "strict_precheck_receipt.json").write_text(
        json.dumps(
            {
                "schema_version": verify_cutover.STRICT_PRECHECK_SCHEMA_VERSION,
                "target": "prod",
                "action": "apply",
                "git_sha": common.git_head_sha(),
                "evaluated_at_utc": now_iso,
                "domains": list(common.CUTOVER_DOMAIN_ORDER),
                "all_domain_keys_present": True,
                "strict_enableable": True,
                "kv_cache_ttl_waited_sec": 65.0,
            }
        ),
        encoding="utf-8",
    )
    (rdir / "infra_prereqs_receipt.json").write_text(
        json.dumps(
            {
                **ext_env,
                "schema_version": verify_cutover.PREREQ_CHECKS_SCHEMA_VERSION,
                "cloudsql_instance_ready": True,
                "cloudsql_deny_period_ok": True,
                "role_grants_verified": True,
                "controller_strict_env_enabled": True,
                "main_worker_hyperdrive_bound": True,
                "monitoring_worker_hyperdrive_bound": True,
                "pg_migrations_clean": True,
            }
        ),
        encoding="utf-8",
    )

    out_path = tmp_path / "verify_out.json"
    rc = verify_cutover.main(["--receipts-dir", str(rdir), "--out", str(out_path)])
    assert rc == 0
    rep = json.loads(out_path.read_text(encoding="utf-8"))
    assert rep["verdict"] == "GO"
    assert rep["raw_receipts_mode"] is True
    assert rep["failing_gate_count"] == 0
    assert len(rep["gates"]) == 8

    # Receipts from a local rehearsal, another commit, an old run or a drill without a full-day number are NO_GO.
    for name, gate, patch in (
        ("export_import_receipt", "table_parity", {"mode": "local-rehearsal", "formal_db": "local_test"}),
        ("export_import_receipt", "table_parity", {"changelog_triggers": None}),
        ("export_import_receipt", "table_parity", {"completed_at_utc": "2020-01-01T00:00:00Z"}),
        ("export_import_receipt", "table_parity", {"git_sha": "0" * 40}),
        ("rollback_drill_receipt", "rollback_drill_receipt", {"extrapolated_full_day_sec": None}),
        ("rollback_drill_receipt", "rollback_drill_receipt", {"git_sha": "0" * 40}),
        ("strict_precheck_receipt", "db_routing_strict_precheck", {"target": "local"}),
        ("strict_precheck_receipt", "db_routing_strict_precheck", {"action": "plan"}),
    ):
        path = rdir / f"{name}.json"
        original = path.read_text(encoding="utf-8")
        path.write_text(json.dumps({**json.loads(original), **patch}), encoding="utf-8")
        bad_out = tmp_path / "bad.json"
        assert verify_cutover.main(["--receipts-dir", str(rdir), "--out", str(bad_out)]) == 2, (name, patch)
        assert json.loads(bad_out.read_text(encoding="utf-8"))["failing_gates"] == [gate]
        path.write_text(original, encoding="utf-8")

    # Mutation RED: trial import receipt MUST NOT pass Gate 1 for prod cutover!
    ei = json.loads((rdir / "export_import_receipt.json").read_text(encoding="utf-8"))
    ei["is_trial"] = True
    (rdir / "export_import_receipt.json").write_text(json.dumps(ei), encoding="utf-8")
    rc_trial = verify_cutover.main(["--receipts-dir", str(rdir), "--out", str(tmp_path / "v_trial.json")])
    assert rc_trial == 2
    assert "table_parity" in json.loads((tmp_path / "v_trial.json").read_text(encoding="utf-8"))["failing_gates"]


@pytest.mark.parametrize(
    ("mutator_name", "expected_failed_gate"),
    [
        ("scope_missing_1", "db_routing_scope_missing"),
        ("registry_missing_1", "registry_missing"),
        ("missing_rollback_receipt", "rollback_drill_receipt"),
        ("rollback_over_30_min", "rollback_drill_receipt"),
        ("rollback_extrapolated_over_30_min", "rollback_drill_receipt"),
        ("rollback_reconcile_diff", "rollback_drill_receipt"),
        ("w5_only_2_days", "w5_e2e_parity_3day"),
        ("w5_unexplained_diff", "w5_e2e_parity_3day"),
        ("prior_day_failure", "prior_trading_day_clean"),
        ("premarket_past_0845", "premarket_latency_budget"),
        ("strict_not_enableable", "db_routing_strict_precheck"),
        ("hyperdrive_missing", "db_routing_strict_precheck"),
        ("table_parity_diff", "table_parity"),
    ],
)
def test_verify_cutover_mutation_reds_return_no_go(
    mutator_name: str,
    expected_failed_gate: str,
    tmp_path: Path,
) -> None:
    ev = _make_valid_verify_evidence()
    if mutator_name == "scope_missing_1":
        ev["db_routing_scope_missing"] = 1
    elif mutator_name == "registry_missing_1":
        ev["registry_check_raw"]["inventory"]["by_domain"]["ops"]["effective_missing"] = 1
    elif mutator_name == "missing_rollback_receipt":
        ev.pop("rollback_drill_receipt")
    elif mutator_name == "rollback_over_30_min":
        ev["rollback_drill_receipt"]["rollback_wall_clock_sec"] = 1801.0
    elif mutator_name == "rollback_extrapolated_over_30_min":
        ev["rollback_drill_receipt"]["extrapolated_full_day_sec"] = 1900.0
    elif mutator_name == "rollback_reconcile_diff":
        ev["rollback_drill_receipt"]["reconciliation_diff_count"] = 1
    elif mutator_name == "w5_only_2_days":
        ev["w5_e2e_parity_3day"]["trading_days"] = ["2026-12-28", "2026-12-29"]
    elif mutator_name == "w5_unexplained_diff":
        ev["w5_e2e_parity_3day"]["unexplained_diffs"] = 1
    elif mutator_name == "prior_day_failure":
        ev["prior_trading_day"]["failures"] = 1
    elif mutator_name == "premarket_past_0845":
        ev["premarket_latency"]["projected_finish_tw"] = "08:46"
    elif mutator_name == "strict_not_enableable":
        ev["strict_precheck_receipt"]["strict_enableable"] = False
    elif mutator_name == "hyperdrive_missing":
        ev["infra_prereqs_receipt"]["monitoring_worker_hyperdrive_bound"] = False
    elif mutator_name == "table_parity_diff":
        ev["table_parity"]["diff_count"] = 1

    ev_path = tmp_path / f"ev_{mutator_name}.json"
    ev_path.write_text(json.dumps(ev), encoding="utf-8")
    rc = verify_cutover.main(["--evidence-json", str(ev_path), "--out", str(tmp_path / f"out_{mutator_name}.json")])
    assert rc == 2
    out = json.loads((tmp_path / f"out_{mutator_name}.json").read_text(encoding="utf-8"))
    assert out["verdict"] == "NO_GO"
    assert expected_failed_gate in out["failing_gates"]


@pytest.mark.parametrize(
    ("gate", "patch"),
    [
        ("table_parity", {"table_parity": {"diff_count": False}}),
        ("table_parity", {"table_parity": {"checksum_verified": "no"}}),
        ("w5_e2e_parity_3day", {"w5_e2e_parity_3day": {"trading_days": ["a", "b", "c"]}}),
        ("w5_e2e_parity_3day", {"w5_e2e_parity_3day": {"trading_days": ["2027-01-02", "2027-01-03", "2027-01-04"]}}),
        ("w5_e2e_parity_3day", {"w5_e2e_parity_3day": {"unexplained_diffs_by_domain": {}}}),
        ("rollback_drill_receipt", {"rollback_drill_receipt": {"schema_version": None}}),
        ("rollback_drill_receipt", {"rollback_drill_receipt": {"domains": ["core"]}}),
        ("rollback_drill_receipt", {"rollback_drill_receipt": {"action": "plan"}}),
        ("rollback_drill_receipt", {"rollback_drill_receipt": {"reconciliation_diff_count": False}}),
        ("rollback_drill_receipt", {"rollback_drill_receipt": {"rollback_wall_clock_sec": 0}}),
        ("prior_trading_day_clean", {"prior_trading_day": {"trading_date": "2020-01-01"}}),
        ("premarket_latency_budget", {"premarket_latency": {"deadline_met": "false"}}),
    ],
)
def test_gate_rejects_fake_or_incomplete_evidence(gate: str, patch: dict[str, dict[str, Any]]) -> None:
    ev = _make_valid_verify_evidence()
    for key, change in patch.items():
        ev[key].update(change)
    assert gate in verify_cutover.evaluate_cutover_gates(evidence=ev)["failing_gates"]


# ── Tool 4: pg_native_routing_switch.py (SA #5, #6, #10, #11, CR #13-#15, #24) ─


def test_sa11_preseed_and_strict_precondition_and_retry_readback(tmp_path: Path) -> None:
    kv: dict[str, str] = {}
    slept: list[float] = []

    # Enabling strict=true BEFORE pre-seeding 6 keys as d1_only MUST fail closed (SA #11)!
    with pytest.raises(switch_routing.StrictPreconditionError):
        switch_routing.run_switch_routing(
            domains=common.CUTOVER_DOMAIN_ORDER,
            mode="pg_only",
            target="local",
            apply=True,
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            verify_receipt=_go_receipt(),
            set_strict=True,
            require_strict_true=True,
        )

    # Pre-seed with simulated transient 404 negative cache on first readback (CR #15)!
    read_counts: dict[str, int] = {}

    def flaky_get(k: str) -> str | None:
        read_counts[k] = read_counts.get(k, 0) + 1
        # Simulate stale None on 2nd read (first readback after put), then real value on 3rd read.
        if k in kv and read_counts[k] == 2:
            return None
        return kv.get(k)

    pre = switch_routing.preseed_d1_only_routing_keys(
        domains=common.CUTOVER_DOMAIN_ORDER,
        target="prod",
        apply=True,
        go=True,
        kv_get=flaky_get,
        kv_put=kv.__setitem__,
        readback_retry_timeout_sec=5.0,
        readback_retry_interval_sec=0.01,
        kv_cache_ttl_wait_sec=65.0,
        sleeper=slept.append,
        out_path=tmp_path / "preseed.json",
    )
    assert pre["status"] == "STRICT_PRECHECK_OK"
    assert pre["strict_enableable"] is True
    assert pre["kv_cache_ttl_waited_sec"] == 65.0
    assert 65.0 in slept
    assert all(json.loads(kv[f"db:routing:v1:{d}"])["mode"] == "d1_only" for d in common.CUTOVER_DOMAIN_ORDER)


def test_sa10_partial_switch_never_auto_rolls_back_and_writes_incomplete_receipt(tmp_path: Path) -> None:
    kv = {**_preseeded_kv(), common.ROUTING_STRICT_KEY: "true"}
    out = tmp_path / "switch.json"

    def put(key: str, value: str) -> None:
        if key.endswith(":execution"):
            raise RuntimeError("kv put failed")
        kv[key] = value

    with pytest.raises(switch_routing.RoutingReadbackError, match="SWITCH_INCOMPLETE"):
        switch_routing.run_switch_routing(
            domains=common.CUTOVER_DOMAIN_ORDER,
            mode="pg_only",
            target="prod",
            apply=True,
            go=True,
            kv_get=kv.get,
            kv_put=put,
            freeze_check_fn=lambda: 0,
            worker_pg_ready_fn=lambda: None,
            r4_d1_receipt_sha256="0" * 64,
            verify_receipt=_go_receipt(),
            readback_retry_timeout_sec=0.02,
            post_switch_ttl_wait_sec=0.0,
            out_path=out,
        )
    receipt = json.loads(out.read_text(encoding="utf-8"))
    assert receipt["status"] == "SWITCH_INCOMPLETE"
    assert receipt["auto_rollback_attempted"] is False
    assert receipt["writers_must_remain_paused"] is True
    assert [r["domain"] for r in receipt["switched_domains"]] == ["core", "market", "research"]
    assert receipt["unknown_or_not_switched_domains"] == ["execution", "ops", "paper"]
    # Confirm first 3 domains were NOT auto-rolled back!
    for d in ("core", "market", "research"):
        assert json.loads(kv[f"db:routing:v1:{d}"])["mode"] == "pg_only"


def test_cr24_pr919_paper_rollback_guard_blocks_unverified_paper_switch_to_d1(tmp_path: Path) -> None:
    kv = _preseeded_kv()
    kv["db:routing:v1:paper"] = json.dumps({"mode": "pg_only", "routing_revision": 2})

    # Missing guard payload -> MUST fail closed BEFORE mutating KV!
    with pytest.raises(switch_routing.PaperRollbackGuardError):
        switch_routing.run_switch_routing(
            domains=("paper",),
            mode="d1_only",
            target="prod",
            apply=True,
            go=True,
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            require_verify_go=False,
        )
    assert json.loads(kv["db:routing:v1:paper"])["mode"] == "pg_only"

    # Unrevoked worker privilege -> MUST fail closed!
    bad_payload = _make_valid_paper_rollback_guard_payload()
    bad_payload["role_privileges"][0]["has_privilege"] = True
    with pytest.raises(switch_routing.PaperRollbackGuardError):
        switch_routing.run_switch_routing(
            domains=("paper",),
            mode="d1_only",
            target="prod",
            apply=True,
            go=True,
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            require_verify_go=False,
            paper_rollback_readback_payload=bad_payload,
        )
    assert json.loads(kv["db:routing:v1:paper"])["mode"] == "pg_only"

    # Valid guard payload -> succeeds & flips to d1_only!
    ok_rec = switch_routing.run_switch_routing(
        domains=("paper",),
        mode="d1_only",
        target="prod",
        apply=True,
        go=True,
        kv_get=kv.get,
        kv_put=kv.__setitem__,
        require_verify_go=False,
        paper_rollback_readback_payload=_make_valid_paper_rollback_guard_payload(),
        post_switch_ttl_wait_sec=0.0,
    )
    assert ok_rec["status"] == "SWITCHED_OK"
    assert ok_rec["paper_rollback_guard"]["ok"] is True
    assert json.loads(kv["db:routing:v1:paper"])["mode"] == "d1_only"


def test_switch_rejects_split_mode_partial_go_receipt_and_stale_readback(tmp_path: Path) -> None:
    kv = _preseeded_kv()
    with pytest.raises(switch_routing.SplitOwnerModeError):
        switch_routing.run_switch_routing(
            domains=("core",),
            mode="dual_write_read_pg",
            apply=True,
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            require_verify_go=False,
        )
    for bad_patch in (
        {"schema_version": "x"},
        {"gates": {}},
        {"raw_receipts_mode": False},
        {"domains": ["core"]},
        {"git_sha": "0" * 40},
        {"evaluated_at_utc": "2026-01-01T00:00:00Z"},
        {"failing_gates": ["table_parity"]},
    ):
        with pytest.raises(switch_routing.CutoverGateNotGoError):
            switch_routing.run_switch_routing(
                domains=common.CUTOVER_DOMAIN_ORDER,
                mode="pg_only",
                target="prod",
                apply=True,
                go=True,
                kv_get=kv.get,
                kv_put=kv.__setitem__,
                verify_receipt={**_go_receipt(), **bad_patch},
            )
    with pytest.raises(switch_routing.CutoverGateNotGoError):
        switch_routing.run_switch_routing(
            domains=common.CUTOVER_DOMAIN_ORDER,
            mode="pg_only",
            target="prod",
            apply=True,
            go=True,
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            verify_receipt=None,
            require_verify_go=False,
        )
    # Readback mismatch caught:
    kv[common.ROUTING_STRICT_KEY] = "true"
    with pytest.raises(switch_routing.RoutingReadbackError, match="SWITCH_INCOMPLETE"):
        switch_routing.run_switch_routing(
            domains=common.CUTOVER_DOMAIN_ORDER,
            mode="pg_only",
            target="prod",
            apply=True,
            go=True,
            kv_get=kv.get,
            kv_put=lambda _k, _v: None,
            freeze_check_fn=lambda: 0,
            worker_pg_ready_fn=lambda: None,
            r4_d1_receipt_sha256="0" * 64,
            verify_receipt=_go_receipt(),
            readback_retry_timeout_sec=0.02,
        )


def test_sa6_ops_cutover_probes_hardcoded_d1_outbox_without_writing_kv_key(tmp_path: Path) -> None:
    kv = _preseeded_kv()
    ops_db = tmp_path / "ops.sqlite"
    conn = sqlite3.connect(str(ops_db))
    conn.executescript((REPO_ROOT / "worker" / "domain-schemas" / "ops.sql").read_text(encoding="utf-8"))
    conn.close()

    receipt = switch_routing.run_switch_routing(
        domains=("ops",),
        mode="pg_only",
        apply=True,
        kv_get=kv.get,
        kv_put=kv.__setitem__,
        verify_receipt=_go_receipt(),
        set_strict=True,
        require_strict_true=True,
        ops_sqlite_path=ops_db,
    )
    assert receipt["status"] == "SWITCHED_OK"
    assert receipt["learning_mirror_queue_guard"]["policy"] == "hardcoded_d1_only_in_code_sa6"
    assert receipt["learning_mirror_queue_guard"]["durability_probe"]["ok"] is True
    assert "db:routing:v1:ops:learning_mirror_outbox" not in kv


# ── Tool 5: SA #2 D1RestBatchWriter + Rollback Order + #798 §6 Rule 3 ────────


def test_sa2_d1_rest_batch_writer_parameterized_and_cap_100() -> None:
    posted: list[dict[str, Any]] = []

    class _FakeResp:
        def __init__(self, body: bytes) -> None:
            self._buf = io.BytesIO(body)

        def read(self, n: int = -1) -> bytes:
            return self._buf.read(n)

        def __enter__(self) -> "_FakeResp":
            return self

        def __exit__(self, *args: Any) -> None:
            return None

    def fake_opener(req: Any, timeout: int = 90) -> _FakeResp:
        payload = json.loads(req.data.decode("utf-8"))
        posted.append({"url": req.full_url, "payload": payload})
        return _FakeResp(json.dumps({"success": True, "result": [{"success": True, "results": []}]}).encode("utf-8"))

    writer = backfill.D1RestBatchWriter(
        account_id="a" * 32,
        api_token="cf-test-token-value",
        database_ids={"execution": "11111111-2222-4333-8444-555555555555"},
        opener=fake_opener,
    )
    stmts = [
        backfill.build_insert_statement(
            "execution", "risk_audit_log", ["id", "symbol"], ["id"], {"id": i, "symbol": f"SYM_{i}"}
        )
        for i in range(1, 101)
    ]
    res = writer.execute_batch("execution", stmts)
    assert res == {"batches": 1, "statements": 100}
    assert len(posted) == 1
    batch_items = posted[0]["payload"]["batch"]
    assert len(batch_items) == 100
    # Verify values are strictly parameterized (`?`), NEVER interpolated into SQL!
    assert "SYM_1" not in batch_items[0]["sql"]
    assert batch_items[0]["params"] == [1, "SYM_1"]

    # > 100 statements MUST fail closed!
    with pytest.raises(ValueError, match="exceeds max 100"):
        writer.execute_batch("execution", stmts + [stmts[0]])


def test_sa2_rollback_domain_order_enforced() -> None:
    assert backfill.validate_rollback_domain_order(common.ROLLBACK_DOMAIN_ORDER) == [
        "execution",
        "paper",
        "core",
        "research",
        "market",
        "ops",
    ]
    with pytest.raises(backfill.RollbackDomainOrderError):
        backfill.validate_rollback_domain_order(common.CUTOVER_DOMAIN_ORDER)


@pytest.mark.parametrize(
    ("table_name", "pg_row", "d1_row"),
    [
        ("market_retention_releases_v1", {"artifact_id": "a1", "dataset_id": "theme_signals"}, None),
        ("ops_retention_releases_v1", {"artifact_id": "a2", "dataset_id": "screener_funnel_items"}, None),
        ("prediction_cold_stats_v1", {"stock_id": 1, "model_name": "m"}, None),
        ("meta_shadow_cold_stats_v1", {"policy_id": "p1"}, None),
        ("s12_replay_cold_batches_v1", {"artifact_id": "a3"}, None),
        ("data_retention_runs", {"run_id": "r1", "status": "success"}, None),
        ("data_retention_run_items", {"run_id": "r1", "dataset_id": "hot-drain:theme_signals"}, None),
        ("data_retention_cursors", {"policy_id": "p1", "dataset_id": "theme_signals"}, None),
        ("pg_mirror_outbox_v1", {"flush_id": "f1"}, None),
        ("pg_mirror_outbox_parts_v1", {"flush_id": "f1", "part_no": 1}, None),
        ("some_table", {"artifact_id": "released-floor:theme_signals:2026-10-01", "dataset_id": "theme_signals:released_floor"}, None),
        (
            "run_artifacts",
            {
                "artifact_id": "art-ret-1",
                "retention_class": "ten_year_cold_archive",
                "schema_version": "d1-retention-hot-window-drain-v1",
                "domain": "retention_hot_theme_signals",
            },
            None,
        ),
        (
            "screener_funnel_items",
            {
                "id": 1,
                "evidence": json.dumps(
                    {"schema_version": "d1-audit-json-pointer-v1", "archived_to_r2": True, "r2_key": "audit-json/1.json"}
                ),
            },
            {"id": 1, "evidence": json.dumps({"factors": [1, 2, 3], "full_payload": True})},
        ),
    ],
)
def test_backfill_forbidden_artifact_mutation_reds(
    table_name: str,
    pg_row: dict[str, Any],
    d1_row: dict[str, Any] | None,
) -> None:
    with pytest.raises(backfill.ForbiddenBackfillArtifactError):
        backfill.assert_backfill_write_allowed(table_name, pg_row, d1_row)


# ── Canary Redaction & Prod Guards ───────────────────────────────────────────


def test_canary_secret_dsn_account_redaction_gate(tmp_path: Path) -> None:
    canary_dsn = "post" + "gresql://" + "canary_user" + ":" + "Sup3rS3cretCanary!" + "@" + "10.20.30.40:5432/prod_db"
    canary_sa = "runner-bot@" + "my-proj-123" + ".iam.gserviceaccount.com"
    canary_proj = "projects/" + "secret-gcp-project-999"
    canary_acct = "/accounts/" + ("a1b2c3d4" * 4)
    canary_bearer = "Bearer " + "eyJhbGciOiJIUzI1NiJ9_CANARY_TOKEN_VALUE"
    canary_amount = "TWD_987654321.50"

    for canary in (canary_dsn, canary_sa, canary_proj, canary_acct, canary_bearer):
        with pytest.raises(common.RedactionViolationError, match="redaction"):
            common.assert_receipt_clean({"bad_field": canary})
        assert canary not in common.sanitize_text(f"err={canary}", extra_secrets=(canary_amount,))

    with pytest.raises(common.RedactionViolationError):
        common.assert_receipt_clean({"note": f"leaked {canary_amount}"}, extra_forbidden=(canary_amount,))

    with pytest.raises(common.GoFlagRequiredError):
        rollback.run_rollback_to_d1(
            domains=("core",),
            t0_utc="2027-01-09T02:00:00Z",
            target="prod",
            apply=True,
            go=False,
            sqlite_dir=tmp_path,
            pg_dsn="host=127.0.0.1 dbname=sv_test_dummy",
            kv_get=lambda _k: None,
            kv_put=lambda _k, _v: None,
        )


@pytest.mark.parametrize(
    "leak",
    [
        "gs://my-private-bucket/x",
        "someone@example.com",
        "project my-proj-123",
        "123456789012",
        "PGPASSWORD=hunter2hunter2",
        "Key (account_id, avg_cost)=(1, 987.65)",
        "11111111-2222-4333-8444-555555555555",
    ],
)
def test_sanitize_text_covers_error_output(leak: str) -> None:
    assert leak not in common.sanitize_text(f"duplicate key\nDETAIL:  {leak}")
    if "Key (" not in leak:
        assert leak not in common.sanitize_text(f"failed: {leak}")


def test_prod_rollback_fails_closed_without_real_d1_or_retention_readback(tmp_path: Path) -> None:
    kv: dict[str, str] = {}
    # Without D1 creds or backend -> fails closed, KV untouched!
    with pytest.raises(RuntimeError):
        rollback.run_rollback_to_d1(
            domains=("core",),
            t0_utc="2027-01-09T02:00:00Z",
            target="prod",
            apply=True,
            go=True,
            pg_dsn="host=127.0.0.1 dbname=sv_test_dummy",
            kv_get=kv.get,
            kv_put=kv.__setitem__,
        )
    assert kv == {}

    # Even with a backend, missing pg_retention_readback_fn -> fails closed (CR #5: never fake true)!
    with pytest.raises(freeze_writes.WriteFreezeProbeUnknownError):
        rollback.run_rollback_to_d1(
            domains=("core",),
            t0_utc="2027-01-09T02:00:00Z",
            target="prod",
            apply=True,
            go=True,
            d1_backend=backfill.SqliteD1BatchWriter(tmp_path),
            pg_dsn="host=127.0.0.1 dbname=sv_test_dummy",
            kv_get=kv.get,
            kv_put=kv.__setitem__,
        )
    assert kv == {}


@pytest.mark.parametrize("target", ["prod", "local"])
def test_freeze_pauses_every_writer_and_takes_t0_after_drain(
    target: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = common.load_scheduler_jobs()
    classified = common.classify_freeze_targets(jobs)
    live_states: dict[str, str] = {
        j: "ENABLED" for j in classified["active_retention_jobs_10"] + classified["write_schedulers"]
    }
    for j in classified["dormant_retention_jobs_8"]:
        live_states[j] = "PAUSED"

    paused: list[str] = []

    def do_pause(jid: str) -> None:
        paused.append(jid)
        live_states[jid] = "PAUSED"

    remaining = [1, 0]
    ticks = iter(range(10, 60))
    monkeypatch.setattr(common, "utc_now_iso", lambda: f"2027-01-09T02:00:{next(ticks)}Z")
    drained_at: list[str] = []

    def probe() -> int:
        n = remaining.pop(0)
        if n == 0:
            drained_at.append(common.utc_now_iso())
        return n

    class _FakeQCtrl:
        queues = common.CLOUDFLARE_QUEUES_TO_PAUSE

        def __init__(self) -> None:
            self.paused = {q: False for q in self.queues}

        def pause_delivery(self, q: str) -> None:
            self.paused[q] = True

        def resume_delivery(self, q: str) -> None:
            self.paused[q] = False

        def read_delivery_status(self, q: str) -> dict[str, Any]:
            return {
                "queue_name": q,
                "delivery_paused": self.paused[q],
                "backlog_count": 0,
                "dlq_name": common.CLOUDFLARE_QUEUE_DLQ_MAP[q],
                "dlq_backlog_count": 0,
            }

    receipt = freeze_writes.run_freeze_writes(
        target=target,
        apply=True,
        go=True,
        pause_fn=do_pause,
        list_scheduler_states_fn=lambda: dict(live_states),
        writer_probes={k: (lambda: 0) for k in freeze_writes.REQUIRED_WRITER_PROBES},
        inflight_probe_fn=probe,
        queue_delivery_controller=_FakeQCtrl(),
        write_activity_probe_fn=lambda: "wm:0",
        quiet_write_window_sec=0.0,
        sleeper=lambda _s: None,
        scheduler_state_file=tmp_path / "s.json",
        out_path=tmp_path / "freeze.json",
    )
    if target == "local":
        rb = json.loads((tmp_path / "s.json").read_text(encoding="utf-8"))["jobs"]
        paused = [job for job, state in rb.items() if state == "PAUSED"]
    assert set(classified["write_schedulers"]) <= set(paused)
    assert receipt["t0_utc"] > drained_at[0]

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
