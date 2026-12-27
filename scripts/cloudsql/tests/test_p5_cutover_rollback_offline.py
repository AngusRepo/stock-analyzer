#!/usr/bin/env python3
"""Card #958 (P5): Offline Unit, Contract & Mutation RED Tests for All 6 P5 Cutover/Rollback Tools."""
from __future__ import annotations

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
import p5_switch_routing as switch_routing  # noqa: E402
import p5_verify_cutover as verify_cutover  # noqa: E402


def _make_valid_verify_evidence() -> dict[str, Any]:
    return {
        "table_parity": {
            "domains": list(common.CUTOVER_DOMAIN_ORDER),
            "diff_count": 0,
            "checksum_verified": True,
        },
        "db_routing_scope_missing": 0,
        "registry_missing_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER},
        "w5_e2e_parity_3day": {
            "trading_days": ["2026-12-28", "2026-12-29", "2026-12-30"],
            "unexplained_diffs": 0,
            "unexplained_diffs_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER},
        },
        "rollback_drill_receipt": {
            "status": "PASS",
            "rollback_wall_clock_sec": 42.5,
            "reconciliation_diff_count": 0,
        },
        "prior_trading_day": {
            "trading_date": "2027-01-08",
            "failures": 0,
        },
        "premarket_latency": {
            "projected_finish_tw": "08:38",
            "deadline_tw": "08:45",
            "deadline_met": True,
        },
        "db_routing_strict_readback": {
            "readback_ok": True,
            "strict_value": "true",
        },
    }


# ── Tool 1: p5_freeze_writes.py ──────────────────────────────────────────────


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

    # Prod --apply without --go MUST fail closed.
    with pytest.raises(common.GoFlagRequiredError):
        freeze_writes.run_freeze_writes(target="prod", apply=True, go=False)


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

    # Simulate 2 in-flight batches draining to 0 across polls.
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
    assert receipt["baseline_row_counts"]["market"]["t1"] == 2

    # Verify all 10 active + 8 dormant retention jobs are PAUSED in state file.
    st = json.loads(state_file.read_text(encoding="utf-8"))
    for j in common.ACTIVE_RETENTION_JOBS_10 + common.DORMANT_RETENTION_JOBS_8:
        assert st["jobs"][j] == "PAUSED"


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


# ── Tool 2: p5_export_import.py ──────────────────────────────────────────────


def test_export_import_enforces_exact_spec_8_2_domain_order() -> None:
    assert export_import.validate_cutover_domain_order(common.CUTOVER_DOMAIN_ORDER) == list(
        common.CUTOVER_DOMAIN_ORDER
    )
    # Subset preserving canonical order is allowed.
    assert export_import.validate_cutover_domain_order(("core", "ops", "paper")) == [
        "core",
        "ops",
        "paper",
    ]
    # Out-of-order MUST fail closed.
    with pytest.raises(export_import.DomainOrderError):
        export_import.validate_cutover_domain_order(("market", "core"))
    with pytest.raises(export_import.DomainOrderError):
        export_import.validate_cutover_domain_order(("paper", "ops"))


def test_export_import_recaptures_ops_paper_and_checks_deny_periods(tmp_path: Path) -> None:
    # Mutation RED: old 1/2-1/4 deny period MUST fail coverage for 1/9..1/11 and 2/6 (#798 §9).
    old_deny = [{"startDate": "2027-01-02", "endDate": "2027-01-04", "time": "00:00:00"}]
    bad_check = common.check_deny_period_coverage(old_deny)
    assert bad_check["ok"] is False
    assert "2027-01-09" in bad_check["uncovered_dates"]
    assert "2027-01-11" in bad_check["uncovered_dates"]
    assert "2027-02-06" in bad_check["uncovered_dates"]

    with pytest.raises(export_import.MaintenanceDenyPeriodError):
        export_import.run_export_import(
            domains=("core",),
            mode="local-rehearsal",
            apply=True,
            work_dir=tmp_path / "fail_deny",
            deny_periods=old_deny,
            require_deny_period_valid=True,
        )

    # Valid extended deny periods pass AND ops & paper are always recaptured via build_pg_ddl.py.
    good_deny = [
        {"startDate": "2027-01-02", "endDate": "2027-01-11", "time": "00:00:00"},
        {"startDate": "2027-02-05", "endDate": "2027-02-08", "time": "00:00:00"},
    ]
    plan = export_import.run_export_import(
        domains=("core", "execution"),
        mode="local-rehearsal",
        apply=False,
        work_dir=tmp_path / "plan_ok",
        deny_periods=good_deny,
        out_path=tmp_path / "plan_receipt.json",
    )
    assert plan["status"] == "PLAN_OK"
    assert plan["maintenance_deny_period_check"]["ok"] is True
    assert plan["schema_refresh"]["stale_ddl_reused"] is False
    assert "ops" in plan["schema_refresh"]["domain_logical_sha256"]
    assert "paper" in plan["schema_refresh"]["domain_logical_sha256"]
    assert (tmp_path / "plan_ok" / "ddl_fresh" / "ops" / "10_tables.sql").is_file()
    assert (tmp_path / "plan_ok" / "ddl_fresh" / "paper" / "10_tables.sql").is_file()


def test_export_import_prod_apply_requires_go(tmp_path: Path) -> None:
    with pytest.raises(common.GoFlagRequiredError):
        export_import.run_export_import(
            domains=("core",),
            mode="prod",
            apply=True,
            go=False,
            work_dir=tmp_path / "prod_no_go",
        )


# ── Tool 3: p5_verify_cutover.py (Mandatory Mutation REDs) ───────────────────


def test_verify_cutover_go_when_all_8_gates_clean(tmp_path: Path) -> None:
    ev = _make_valid_verify_evidence()
    report = verify_cutover.evaluate_cutover_gates(
        evidence=ev,
        out_path=tmp_path / "verify_go.json",
    )
    assert report["verdict"] == "GO"
    assert report["failing_gate_count"] == 0
    assert len(report["gates"]) == 8


@pytest.mark.parametrize(
    ("mutator_name", "expected_failed_gate"),
    [
        ("scope_missing_1", "db_routing_scope_missing"),
        ("registry_missing_1", "registry_missing"),
        ("missing_rollback_receipt", "rollback_drill_receipt"),
        ("rollback_over_30_min", "rollback_drill_receipt"),
        ("rollback_reconcile_diff", "rollback_drill_receipt"),
        ("w5_only_2_days", "w5_e2e_parity_3day"),
        ("w5_unexplained_diff", "w5_e2e_parity_3day"),
        ("prior_day_failure", "prior_trading_day_clean"),
        ("premarket_past_0845", "premarket_latency_budget"),
        ("strict_readback_false", "db_routing_strict_readback"),
        ("table_parity_diff", "table_parity"),
    ],
)
def test_verify_cutover_mutation_reds_return_no_go(
    mutator_name: str,
    expected_failed_gate: str,
    tmp_path: Path,
) -> None:
    """Mandatory Mutation RED: every failing SPEC §8 #7 / 母 SPEC gate MUST produce NO_GO (exit 2)."""
    ev = _make_valid_verify_evidence()
    if mutator_name == "scope_missing_1":
        ev["db_routing_scope_missing"] = 1
    elif mutator_name == "registry_missing_1":
        ev["registry_missing_by_domain"]["ops"] = 1
    elif mutator_name == "missing_rollback_receipt":
        ev.pop("rollback_drill_receipt")
    elif mutator_name == "rollback_over_30_min":
        ev["rollback_drill_receipt"]["rollback_wall_clock_sec"] = 1801.0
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
    elif mutator_name == "strict_readback_false":
        ev["db_routing_strict_readback"]["readback_ok"] = False
    elif mutator_name == "table_parity_diff":
        ev["table_parity"]["diff_count"] = 1

    ev_path = tmp_path / f"ev_{mutator_name}.json"
    ev_path.write_text(json.dumps(ev), encoding="utf-8")
    rc = verify_cutover.main(["--evidence-json", str(ev_path), "--out", str(tmp_path / f"out_{mutator_name}.json")])
    assert rc == 2
    out = json.loads((tmp_path / f"out_{mutator_name}.json").read_text(encoding="utf-8"))
    assert out["verdict"] == "NO_GO"
    assert expected_failed_gate in out["failing_gates"]


# ── Tool 4: p5_switch_routing.py (Atomic Single-Owner + SPEC §8 #3 Guard) ────


def test_switch_routing_rejects_split_mode_and_requires_go_receipt(tmp_path: Path) -> None:
    store = switch_routing.LocalFileKvStore(tmp_path / "kv.json")
    with pytest.raises(switch_routing.SplitOwnerModeError):
        switch_routing.run_switch_routing(
            domains=("core",),
            mode="dual_write_read_pg",
            apply=True,
            kv_get=store.get,
            kv_put=store.put,
            require_verify_go=False,
        )

    with pytest.raises(switch_routing.CutoverGateNotGoError):
        switch_routing.run_switch_routing(
            domains=("core",),
            mode="pg_only",
            apply=True,
            kv_get=store.get,
            kv_put=store.put,
            verify_receipt={"verdict": "NO_GO"},
            require_verify_go=True,
        )

    with pytest.raises(common.GoFlagRequiredError):
        switch_routing.run_switch_routing(
            domains=("core",),
            mode="pg_only",
            target="prod",
            apply=True,
            go=False,
            kv_get=store.get,
            kv_put=store.put,
            verify_receipt={"verdict": "GO"},
        )


def test_switch_routing_spec_8_3_learning_mirror_outbox_stays_on_d1(tmp_path: Path) -> None:
    kv_path = tmp_path / "kv.json"
    store = switch_routing.LocalFileKvStore(kv_path)
    store.put("db:routing:v1:learning", json.dumps({"mode": "dual_write_read_d1"}))

    # Build a minimal ops SQLite DB with real pg_mirror_outbox_v1 table.
    ops_db = tmp_path / "ops.sqlite"
    conn = sqlite3.connect(str(ops_db))
    conn.executescript((REPO_ROOT / "worker" / "domain-schemas" / "ops.sql").read_text(encoding="utf-8"))
    conn.close()

    # Mutation RED: refusing to pin mirror outbox to D1 while learning dual-writes MUST fail closed!
    with pytest.raises(switch_routing.LearningMirrorQueueGuardError):
        switch_routing.run_switch_routing(
            domains=("ops",),
            mode="pg_only",
            apply=True,
            kv_get=store.get,
            kv_put=store.put,
            verify_receipt={"verdict": "GO"},
            pin_learning_mirror_outbox_d1=False,
        )

    # Normal cutover pins mirror outbox to d1_only & proves D1 outbox write works with PG disconnected.
    receipt = switch_routing.run_switch_routing(
        domains=("ops",),
        mode="pg_only",
        apply=True,
        kv_get=store.get,
        kv_put=store.put,
        verify_receipt={"verdict": "GO"},
        set_strict=True,
        require_strict_true=True,
        ops_sqlite_path=ops_db,
        out_path=tmp_path / "switch_ops.json",
    )
    assert receipt["status"] == "SWITCHED_OK"
    assert receipt["strict_readback"]["after"] == "true"
    assert receipt["learning_mirror_queue_guard"]["mirror_outbox_pinned_d1"] is True
    assert receipt["learning_mirror_queue_guard"]["durability_probe"]["ok"] is True
    outbox_kv = json.loads(store.get(common.OPS_LEARNING_MIRROR_OUTBOX_ROUTING_KEY) or "{}")
    assert outbox_kv["mode"] == "d1_only"


# ── Tool 5: #798 §6 Rule 3 Forbidden Backfill Guards (Mandatory Mutation REDs) ──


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
                    {
                        "schema_version": "d1-audit-json-pointer-v1",
                        "archived_to_r2": True,
                        "r2_key": "audit-json/2026-10-01.json",
                    }
                ),
            },
            {"id": 1, "evidence": json.dumps({"factors": [1, 2, 3], "full_payload": True})},
        ),
        (
            "strategy_decision_log",
            {
                "id": 2,
                "context_json": json.dumps({"schema_version": "strategy-decision-json-ref-v2", "r2_key": "ref/1.json"}),
            },
            {"id": 2, "context_json": json.dumps({"schema_version": "decision-v1", "full": True})},
        ),
    ],
)
def test_backfill_forbidden_artifact_mutation_reds(
    table_name: str,
    pg_row: dict[str, Any],
    d1_row: dict[str, Any] | None,
) -> None:
    """Mandatory Mutation RED (#798 §6 Rule 3): attempting to backfill any retention receipt,
    floor, cold stats, retention ledger, archive run_artifact, or overwrite D1 full JSON with an
    R2 pointer MUST fail RED!
    """
    with pytest.raises(backfill.ForbiddenBackfillArtifactError):
        backfill.assert_backfill_write_allowed(table_name, pg_row, d1_row)


def test_backfill_allows_non_archive_run_artifacts_and_normal_json() -> None:
    backfill.assert_backfill_write_allowed(
        "run_artifacts",
        {
            "artifact_id": "art-exec-1",
            "retention_class": "canonical_execution",
            "schema_version": "execution-v1",
            "domain": "execution",
        },
        None,
    )
    backfill.assert_backfill_write_allowed(
        "screener_funnel_items",
        {"id": 1, "evidence": json.dumps({"factors": [4, 5]})},
        {"id": 1, "evidence": json.dumps({"factors": [1, 2]})},
    )


# ── Canary Secret / DSN / Account / Financial-Amount Redaction RED Tests ─────


def test_canary_secret_dsn_account_redaction_gate(tmp_path: Path) -> None:
    """Mandatory Mutation RED: canary secrets, DSNs, SA emails, GCP project paths, CF accounts,
    IPv4s, and financial amounts MUST be caught by assert_receipt_clean and scrubbed by sanitize_text.
    """
    # Construct canary strings dynamically so tracked source never contains literal secret shapes.
    canary_dsn = "post" + "gresql://" + "canary_user" + ":" + "Sup3rS3cretCanary!" + "@" + "10.20.30.40:5432/prod_db"
    canary_sa = "runner-bot@" + "my-proj-123" + ".iam.gserviceaccount.com"
    canary_proj = "projects/" + "secret-gcp-project-999"
    canary_acct = "/accounts/" + ("a1b2c3d4" * 4)
    canary_bearer = "Bearer " + "eyJhbGciOiJIUzI1NiJ9_CANARY_TOKEN_VALUE"
    canary_amount = "TWD_987654321.50"

    for label, canary in [
        ("dsn", canary_dsn),
        ("sa", canary_sa),
        ("proj", canary_proj),
        ("acct", canary_acct),
        ("bearer", canary_bearer),
    ]:
        with pytest.raises(common.RedactionViolationError, match="redaction"):
            common.assert_receipt_clean({"bad_field": canary})

        scrubbed = common.sanitize_text(f"err={canary}", extra_secrets=(canary_amount,))
        assert canary not in scrubbed, f"Failed to scrub canary {label}"

    # Verify extra_forbidden catches financial amount canary in receipts.
    with pytest.raises(common.RedactionViolationError):
        common.assert_receipt_clean(
            {"note": f"leaked {canary_amount}"},
            extra_forbidden=(canary_amount,),
        )

    # Verify rollback prod --apply without --go fails closed.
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
