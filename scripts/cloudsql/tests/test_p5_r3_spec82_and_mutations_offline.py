#!/usr/bin/env python3
"""PR #981 r3 (Card #958): Offline Unit, Contract & Mutation RED Tests for:
  - Claude CR r2 §4 (#17-#22)
  - Claude CR r2 §7 (all 7 missed mutations!)
  - SPEC §8.2 (#1-#8)
"""
from __future__ import annotations

import datetime as dt
import hashlib
import io
import json
import sys
from pathlib import Path
from typing import Any

import pytest

SCRIPT_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import export_d1_domain as d1_exporter  # noqa: E402
import p5_common as common  # noqa: E402
import p5_export_import as export_import  # noqa: E402
import p5_freeze_writes as freeze_writes  # noqa: E402
import p5_infra_prereqs_probe as infra_probe  # noqa: E402
import p5_pg_to_d1_backfill as backfill  # noqa: E402
import p5_rollback_to_d1 as rollback_mod  # noqa: E402
import p5_verify_cutover as verify_cutover  # noqa: E402
import pg_native_routing_switch as switch_mod  # noqa: E402
import schema_logical  # noqa: E402

TW_TZ = dt.timezone(dt.timedelta(hours=8))
DENY = [{"startDate": "2027-01-02", "endDate": "2027-01-11"}]
QUIET = {k: (lambda: 0) for k in freeze_writes.REQUIRED_WRITER_PROBES}


class _Resp:
    def __init__(self, obj: Any) -> None:
        self._b = io.BytesIO(json.dumps(obj).encode("utf-8"))

    def read(self, n: int = -1) -> bytes:
        return self._b.read(n)

    def __enter__(self) -> "_Resp":
        return self

    def __exit__(self, *a: Any) -> None:
        return None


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


def _job_states() -> dict[str, str]:
    k = common.classify_freeze_targets(common.load_scheduler_jobs())
    states = {j: "ENABLED" for j in k["active_retention_jobs_10"] + k["write_schedulers"]}
    states.update({j: "PAUSED" for j in k["dormant_retention_jobs_8"]})
    return states


@pytest.fixture(autouse=True)
def _pin_cutover_day(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(verify_cutover, "_today_tw", lambda: dt.date(2027, 1, 9))


# ── SPEC §8.2 #2-#3 & CR #17: Write-Freeze Ordering + Modal Active Calls == 0 ──


def test_spec82_2_write_freeze_flag_written_first_then_wait_120s_then_probe_services(tmp_path: Path) -> None:
    """SPEC §8.2 #2 & CR #17: write db:maintenance:write_freeze FIRST -> wait >= 120s -> verify services frozen.
    Must NOT require the flag to already be true before kv_put!
    """
    states = _job_states()
    kv: dict[str, str] = {}
    events: list[str] = []

    def kv_put(k: str, v: str) -> None:
        events.append(f"kv_put:{k}")
        kv[k] = v

    def sleeper(sec: float) -> None:
        events.append(f"sleep:{sec}")

    # Service status endpoint starts as frozen=False BEFORE kv_put + 120s wait, and returns frozen=True AFTER!
    def opener(req: Any, timeout: int = 30) -> _Resp:
        url = req.full_url
        if "/d1/database/" in url:
            events.append("probe:worker_running_tickets")
            return _Resp({"success": True, "result": [{"results": [{"cnt": 0}], "success": True}]})
        if "worker" in url or "controller" in url:
            events.append(f"probe:{url}")
            flag = json.loads(kv.get(common.WRITE_FREEZE_KV_KEY) or "{}")
            has_waited = any(e == "sleep:120.0" for e in events)
            return _Resp({"frozen": bool(flag.get("frozen") and has_waited), "version": flag.get("version")})
        raise AssertionError(f"unexpected url: {url}")

    probes = {
        "cloud_run_jobs": lambda: 0,
        "cloudflare_queues": lambda: 0,
        "worker_running_tickets": lambda: freeze_writes.probe_worker_running_tickets_d1(
            account_id="a" * 32,
            api_token="tok",
            ops_database_id="ops-db-id",
            opener=opener,
        ),
        "admin_apis": lambda: freeze_writes.probe_services_write_freeze_status(
            service_urls={
                "worker_admin_apis": "https://example.invalid/worker-freeze",
                "controller_write_freeze": "https://example.invalid/controller-freeze",
            },
            opener=opener,
        ),
    }

    out = tmp_path / "freeze.json"
    rec = freeze_writes.run_freeze_writes(
        target="prod",
        apply=True,
        go=True,
        list_scheduler_states_fn=lambda: dict(states),
        pause_fn=lambda j: states.__setitem__(j, "PAUSED"),
        kv_put=kv_put,
        kv_get=kv.get,
        sleeper=sleeper,
        writer_probes=probes,
        queue_delivery_controller=_FakeQCtrl(),
        write_activity_probe_fn=lambda: "wm:0",
        quiet_write_window_sec=0.0,
        out_path=out,
    )
    assert rec["status"] == "FROZEN_OK"
    assert rec["write_freeze_flag_written_before_probe"] is True
    assert rec["write_freeze_propagation_wait_sec"] == 120.0
    # Verify strict ordering: kv_put -> sleep:120.0 -> probes!
    idx_put = events.index(f"kv_put:{common.WRITE_FREEZE_KV_KEY}")
    idx_sleep = events.index("sleep:120.0")
    idx_probe_worker = events.index("probe:https://example.invalid/worker-freeze")
    idx_probe_ctrl = events.index("probe:https://example.invalid/controller-freeze")
    idx_probe_tickets = events.index("probe:worker_running_tickets")
    assert idx_put < idx_sleep < idx_probe_worker
    assert idx_sleep < idx_probe_ctrl
    assert idx_sleep < idx_probe_tickets


def test_spec82_3_modal_probe_requires_active_calls_and_fails_closed_if_unreadable() -> None:
    """SPEC §8.2 #3: Modal only checks active calls == 0; unreadable or missing active count fails closed!"""
    assert (
        freeze_writes.probe_http_inflight_endpoint(
            probe_name="modal_callbacks",
            url="https://example.invalid/modal",
            opener=lambda req, timeout=30: _Resp({"active_calls": 0}),
            require_active_count_only=True,
        )
        == 0
    )
    assert (
        freeze_writes.probe_http_inflight_endpoint(
            probe_name="modal_callbacks",
            url="https://example.invalid/modal",
            opener=lambda req, timeout=30: _Resp({"active_calls": 3}),
            require_active_count_only=True,
        )
        == 3
    )
    # Must NOT accept write_freeze_active without active_calls on Modal!
    with pytest.raises(freeze_writes.WriteFreezeProbeUnknownError, match="missing_active_calls_field"):
        freeze_writes.probe_http_inflight_endpoint(
            probe_name="modal_callbacks",
            url="https://example.invalid/modal",
            opener=lambda req, timeout=30: _Resp({"write_freeze_active": True}),
            require_active_count_only=True,
        )
    # Network error -> fail closed
    def _boom(req: Any, timeout: int = 30) -> Any:
        raise OSError("modal unreachable")

    with pytest.raises(freeze_writes.WriteFreezeProbeUnknownError, match="modal_callbacks_probe_failed"):
        freeze_writes.probe_http_inflight_endpoint(
            probe_name="modal_callbacks",
            url="https://example.invalid/modal",
            opener=_boom,
            require_active_count_only=True,
        )


# ── CR #21: Prod Export Window Enforcement (Sat 09:30-13:30 TW / Sun + proof) ──


def test_cr21_prod_export_enforces_sat_0930_1330_tw_window(tmp_path: Path) -> None:
    captured = tmp_path / "schema"
    captured.mkdir()
    for dom in ("core", "ops", "paper"):
        logical = schema_logical.extract_logical_from_repo(dom)
        logical["source"] = "prod"
        (captured / f"{dom}.json").write_text(json.dumps(logical), encoding="utf-8")

    common_kw: dict[str, Any] = {
        "domains": ("core",),
        "mode": "prod",
        "apply": True,
        "go": True,
        "is_trial": True,
        "prod_schema_dir": captured,
        "work_dir": tmp_path / "w",
        "deny_periods": DENY,
        "prod_export_runner": lambda **kw: {"table_count": 1, "total_rows": 1},
        "prod_load_runner": lambda **kw: {"status": "LOAD_OK"},
        "prod_verify_runner": lambda **kw: {"ok": True, "catalog_diff_count": 0, "data_mismatch_count": 0, "sequences_behind": []},
        "prod_working_set_runner": lambda doms: {"total_bytes": 4096},
        "prod_changelog_runner": lambda doms: {"ok": True},
    }

    # Weekday Monday 10:00 TW -> REFUSED!
    with pytest.raises(export_import.ExportWindowViolationError, match="CR #21"):
        export_import.run_export_import(**common_kw, now_tw=dt.datetime(2027, 1, 4, 10, 0, tzinfo=TW_TZ))

    # Saturday 14:15 TW (blocked optuna/outside whitelist) -> REFUSED!
    with pytest.raises(export_import.ExportWindowViolationError, match="CR #21"):
        export_import.run_export_import(**common_kw, now_tw=dt.datetime(2027, 1, 9, 14, 15, tzinfo=TW_TZ))

    # Sunday 10:00 TW without proof -> REFUSED!
    with pytest.raises(export_import.ExportWindowViolationError, match="CR #21"):
        export_import.run_export_import(**common_kw, now_tw=dt.datetime(2027, 1, 10, 10, 0, tzinfo=TW_TZ))

    # Saturday 10:00 TW -> ALLOWED!
    rec_sat = export_import.run_export_import(**common_kw, now_tw=dt.datetime(2027, 1, 9, 10, 0, tzinfo=TW_TZ))
    assert rec_sat["status"] == "EXPORT_IMPORT_OK"
    assert rec_sat["export_window_check"]["ok"] is True

    # Sunday 10:00 TW WITH fresh PAUSED drain proof -> ALLOWED!
    proof = tmp_path / "sun_proof.json"
    proof.write_text(json.dumps({"state": "PAUSED"}), encoding="utf-8")
    rec_sun = export_import.run_export_import(
        **common_kw,
        now_tw=dt.datetime(2027, 1, 10, 10, 0, tzinfo=TW_TZ),
        allow_sunday=True,
        sunday_drain_proof=proof,
    )
    assert rec_sun["status"] == "EXPORT_IMPORT_OK"
    assert rec_sun["export_window_check"]["ok"] is True


# ── CR #22: Unfreeze Deadline Missed & Mid-Way Failure Receipt ──


def test_cr22_unfreeze_past_deadline_is_not_unfrozen_ok_and_midway_failure_writes_receipt(tmp_path: Path) -> None:
    states = _job_states()
    freeze_rec = freeze_writes.run_freeze_writes(
        target="prod",
        apply=True,
        go=True,
        list_scheduler_states_fn=lambda: dict(states),
        pause_fn=lambda j: states.__setitem__(j, "PAUSED"),
        writer_probes=QUIET,
        queue_delivery_controller=_FakeQCtrl(),
        write_activity_probe_fn=lambda: "wm:0",
        quiet_write_window_sec=0.0,
        out_path=tmp_path / "freeze.json",
    )

    # 1. Mid-way resume failure MUST write UNFREEZE_INCOMPLETE receipt!
    resumed: list[str] = []
    inc_out = tmp_path / "unfreeze_inc.json"

    def boom_resume(jid: str) -> None:
        if len(resumed) == 3:
            raise RuntimeError("gcloud 503 mid-resume")
        resumed.append(jid)
        states[jid] = "ENABLED"

    with pytest.raises(freeze_writes.UnfreezeError, match="UNFREEZE_INCOMPLETE"):
        freeze_writes.run_unfreeze_writes(
            freeze_receipt=freeze_rec,
            target="prod",
            apply=True,
            go=True,
            list_scheduler_states_fn=lambda: dict(states),
            resume_fn=boom_resume,
            queue_delivery_controller=_FakeQCtrl(),
            verify_cutover_migrations_fn=lambda: {"ok": True, "missing": [], "mismatched": []},
            out_path=inc_out,
        )
    inc = json.loads(inc_out.read_text(encoding="utf-8"))
    assert inc["status"] == "UNFREEZE_INCOMPLETE"
    assert len(inc["resumed_before_failure"]) == 3
    assert len(inc["remaining_to_restore"]) > 0

    # 2. Completing past 2027-01-10 20:00 TW MUST write UNFROZEN_DEADLINE_MISSED and raise!
    late_out = tmp_path / "unfreeze_late.json"
    with pytest.raises(freeze_writes.UnfreezeDeadlineMissedError, match="UNFROZEN_DEADLINE_MISSED"):
        freeze_writes.run_unfreeze_writes(
            freeze_receipt=freeze_rec,
            target="prod",
            apply=True,
            go=True,
            list_scheduler_states_fn=lambda: dict(states),
            resume_fn=lambda j: states.__setitem__(j, "ENABLED"),
            queue_delivery_controller=_FakeQCtrl(),
            verify_cutover_migrations_fn=lambda: {"ok": True, "missing": [], "mismatched": []},
            now_utc=dt.datetime(2027, 1, 10, 12, 5, tzinfo=dt.timezone.utc),  # 20:05 TW > 20:00 TW!
            out_path=late_out,
        )
    late = json.loads(late_out.read_text(encoding="utf-8"))
    assert late["status"] == "UNFROZEN_DEADLINE_MISSED"
    assert late["completed_before_deadline"] is False


# ── SPEC §8.2 #6: Measured D1 Batch Latency CLI Parameter ──


def test_spec82_6_rollback_cli_passes_measured_d1_batch_latency(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}
    monkeypatch.setattr(rollback_mod, "run_rollback_to_d1", lambda **kw: seen.update(kw) or {"status": "PASS"})
    rc = rollback_mod.main(
        [
            "--plan",
            "--target",
            "local",
            "--t0-utc",
            "2027-01-09T02:00:00Z",
            "--pg-dsn",
            "postgresql://postgres@127.0.0.1:5432/sv_test_dummy",
            "--kv-store-file",
            str(tmp_path / "kv.json"),
            "--extrapolate-full-day-rows",
            "50000",
            "--measured-d1-batch-latency-sec",
            "0.85",
        ]
    )
    assert rc == 0
    assert seen["assumed_d1_batch_latency_sec"] == 0.85
    assert seen["extrapolate_full_day_rows"] == 50000


# ── SPEC §8.2 #7 & CR #18: 6-Receipt Schema, Infra Probe & Strict Validation ──


def test_spec82_7_receipt_schemas_json_covers_all_6_external_receipts() -> None:
    schemas = verify_cutover.load_external_receipt_schemas()
    assert set(schemas["receipts"].keys()) == {
        "scope_audit_receipt",
        "registry_receipt",
        "w5_parity_receipt",
        "prior_day_receipt",
        "w5_prev_day_receipt",
        "premarket_latency_receipt",
        "infra_prereqs_receipt",
    }
    for req in ("git_sha", "started_at", "finished_at", "target", "raw_output_sha256"):
        assert req in schemas["common_required_fields"]


def test_spec82_7_infra_prereqs_probe_ro_generates_valid_receipt_and_catches_failures(tmp_path: Path) -> None:
    raw_out = tmp_path / "infra_raw.json"
    rec_out = tmp_path / "infra_receipt.json"
    rec = infra_probe.run_infra_prereqs_probe(
        target="formal",
        cloudsql_probe_fn=lambda: {
            "cloudsql_instance_ready": True,
            "cloudsql_deny_period_ok": True,
            "raw": '{"state":"RUNNABLE"}',
        },
        controller_probe_fn=lambda: {
            "controller_strict_env_enabled": True,
            "raw": '{"DB_ROUTING_STRICT":"true"}',
        },
        hyperdrive_probe_fn=lambda: {
            "main_worker_hyperdrive_bound": True,
            "monitoring_worker_hyperdrive_bound": True,
            "raw": '{"live_config_count":1}',
        },
        pg_probe_fn=lambda: {
            "role_grants_verified": True,
            "pg_migrations_clean": True,
            "changelog_table_stats": {"exists": True, "row_count": 0, "total_bytes": 8192, "alert_required": False},
            "raw": '{"role_grants_verified":true}',
        },
        kv_get=lambda k: "false" if k == common.ROUTING_STRICT_KEY else '{"mode":"d1_only"}',
        raw_out_path=raw_out,
        out_path=rec_out,
    )
    assert rec["ok"] is True
    assert rec["status"] == "INFRA_PREREQS_OK"
    assert rec["target"] == "formal"
    assert rec["git_sha"] == common.git_head_sha()
    assert rec["raw_output_sha256"] == f"sha256:{hashlib.sha256(raw_out.read_bytes()).hexdigest()}"
    assert (
        verify_cutover.validate_external_receipt_envelope(
            rec,
            receipt_name="infra_prereqs_receipt",
            expected_schema_version=verify_cutover.PREREQ_CHECKS_SCHEMA_VERSION,
        )
        == []
    )

    # Fail-closed when Cloud SQL deny period is missing!
    bad = infra_probe.run_infra_prereqs_probe(
        target="formal",
        cloudsql_probe_fn=lambda: {"cloudsql_instance_ready": True, "cloudsql_deny_period_ok": False, "raw": "{}"},
        controller_probe_fn=lambda: {"controller_strict_env_enabled": True, "raw": "{}"},
        hyperdrive_probe_fn=lambda: {"main_worker_hyperdrive_bound": True, "monitoring_worker_hyperdrive_bound": True, "raw": "{}"},
        pg_probe_fn=lambda: {"role_grants_verified": True, "pg_migrations_clean": True, "changelog_table_stats": {}, "raw": "{}"},
    )
    assert bad["ok"] is False and bad["status"] == "INFRA_PREREQS_FAIL"


@pytest.mark.parametrize(
    ("receipt_file", "gate_id"),
    [
        ("scope_audit_receipt.json", "db_routing_scope_missing"),
        ("registry_receipt.json", "registry_missing"),
        ("w5_parity_receipt.json", "w5_e2e_parity_3day"),
        ("prior_day_receipt.json", "prior_trading_day_clean"),
        ("w5_prev_day_receipt.json", "prior_trading_day_clean"),
        ("premarket_latency_receipt.json", "premarket_latency_budget"),
        ("infra_prereqs_receipt.json", "db_routing_strict_precheck"),
    ],
)
@pytest.mark.parametrize(
    "bad_patch",
    [
        {"git_sha": "0" * 40},
        {"started_at": None},
        {"finished_at": "2020-01-01T00:00:00Z"},
        {"started_at": "2099-01-01T00:00:00Z"},
        {"target": "trial"},
        {"target": None},
        {"raw_output_sha256": "not-a-sha"},
        {"raw_output_sha256": None},
    ],
)
def test_spec82_7_verify_cutover_strictly_rejects_bad_envelope_on_all_6_receipts(
    tmp_path: Path, receipt_file: str, gate_id: str, bad_patch: dict[str, Any]
) -> None:
    rdir = tmp_path / "receipts"
    rdir.mkdir()
    now_iso = common.utc_now_iso()
    env = {
        "git_sha": common.git_head_sha(),
        "started_at": now_iso,
        "finished_at": now_iso,
        "target": "formal",
        "raw_output_sha256": "sha256:" + hashlib.sha256(b"{}").hexdigest(),
    }
    for name in ("scope_audit", "registry", "w5_parity", "prior_day", "w5_prev_day", "premarket_latency", "infra_prereqs"):
        (rdir / f"{name}_raw.json").write_text("{}", encoding="utf-8")
    docs = {
        "export_import_receipt.json": {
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
                {"domain": d, "verify_ok": True, "catalog_diff_count": 0, "data_mismatch_count": 0, "sequences_behind": []}
                for d in common.CUTOVER_DOMAIN_ORDER
            ],
        },
        "scope_audit_receipt.json": {**env, "schema_version": verify_cutover.SCOPE_AUDIT_SCHEMA_VERSION, "db_routing_scope_missing": 0},
        "registry_receipt.json": {
            **env,
            "schema_version": verify_cutover.REGISTRY_AUDIT_SCHEMA_VERSION,
            "ok": True,
            "errors": [],
            "inventory": {
                "by_domain": {
                    d: {"effective_missing": 0, "locked_writes": 0}
                    for d in common.CUTOVER_DOMAIN_ORDER
                }
            },
        },
        "w5_parity_receipt.json": {
            **env,
            "schema_version": verify_cutover.W5_PARITY_SCHEMA_VERSION,
            "target": "local_replay",
            "trading_days": ["2026-12-28", "2026-12-29", "2026-12-30"],
            "unexplained_diffs": 0,
            "cutover_verdict": "GO",
            "domain_verdicts": {d: "GO" for d in common.CUTOVER_DOMAIN_ORDER},
            "unexplained_diffs_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER},
        },
        "rollback_drill_receipt.json": {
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
        },
        "prior_day_receipt.json": {
            **env,
            "schema_version": verify_cutover.PRIOR_DAY_SCHEMA_VERSION,
            "trading_date": "2027-01-08",
            "verdict": "GO",
            "failures": 0,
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
        },
        "w5_prev_day_receipt.json": {
            **env,
            "schema_version": verify_cutover.W5_PREV_DAY_SCHEMA_VERSION,
            "target": "local_replay",
            "trading_days": ["2027-01-08"],
            "unexplained_diffs": 0,
            "cutover_verdict": "GO",
            "domain_verdicts": {d: "GO" for d in common.CUTOVER_DOMAIN_ORDER},
            "unexplained_diffs_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER},
        },
        "premarket_latency_receipt.json": {
            **env,
            "schema_version": verify_cutover.PREMARKET_LATENCY_SCHEMA_VERSION,
            "projected_finish_tw": "08:38",
            "deadline_tw": "08:45",
            "deadline_met": True,
        },
        "strict_precheck_receipt.json": {
            "schema_version": verify_cutover.STRICT_PRECHECK_SCHEMA_VERSION,
            "target": "prod",
            "action": "apply",
            "git_sha": common.git_head_sha(),
            "evaluated_at_utc": now_iso,
            "domains": list(common.CUTOVER_DOMAIN_ORDER),
            "all_domain_keys_present": True,
            "strict_enableable": True,
            "kv_cache_ttl_waited_sec": 65.0,
        },
        "infra_prereqs_receipt.json": {
            **env,
            "schema_version": verify_cutover.PREREQ_CHECKS_SCHEMA_VERSION,
            "cloudsql_instance_ready": True,
            "cloudsql_deny_period_ok": True,
            "role_grants_verified": True,
            "controller_strict_env_enabled": True,
            "main_worker_hyperdrive_bound": True,
            "monitoring_worker_hyperdrive_bound": True,
            "pg_migrations_clean": True,
        },
    }
    docs[receipt_file] = {**docs[receipt_file], **bad_patch}
    for fname, content in docs.items():
        (rdir / fname).write_text(json.dumps(content), encoding="utf-8")

    out_path = tmp_path / "verify.json"
    rc = verify_cutover.main(["--receipts-dir", str(rdir), "--out", str(out_path)])
    assert rc == 2
    rep = json.loads(out_path.read_text(encoding="utf-8"))
    assert rep["verdict"] == "NO_GO"
    assert gate_id in rep["failing_gates"]


# ── CR r2 §7: ALL 7 MISSED MUTATIONS COVERED EXPLICITLY ──────────────────────


def test_cr_r2_mut1_local_readback_rejects_unpaused_retention_job(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Missed Mutation #1: Retention job not paused on local readback MUST raise!"""
    state_file = tmp_path / "sched.json"
    real_write = common.atomic_write_json

    def corrupt_after_write(path: Path, payload: Any, **kw: Any) -> Path:
        if path == state_file and isinstance(payload, dict) and "jobs" in payload:
            bad = json.loads(json.dumps(payload))
            bad["jobs"][common.ACTIVE_RETENTION_JOBS_10[0]] = "ENABLED"
            return real_write(path, bad, **kw)
        return real_write(path, payload, **kw)

    monkeypatch.setattr(common, "atomic_write_json", corrupt_after_write)
    with pytest.raises(RuntimeError, match="freeze_readback_failed:retention_job_not_paused"):
        freeze_writes.run_freeze_writes(
            domains=("core",),
            target="local",
            apply=True,
            scheduler_state_file=state_file,
        )


def test_cr_r2_mut1b_local_rollback_step4_rejects_unpaused_hold_or_pg_retention(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Missed Mutation #1 (rollback Step 4 local readback): hold job or pg_retention still active MUST raise!"""
    state_file = tmp_path / "sched_rb.json"
    kv_file = tmp_path / "kv.json"
    kv = switch_mod.LocalFileKvStore(kv_file)
    kv.put("db:routing:v1:core", '{"mode":"pg_only","routing_revision":1}')

    monkeypatch.setattr(
        backfill,
        "run_pg_to_d1_backfill",
        lambda **kw: {
            "reconciliation_diff_count": 0,
            "changelog_mode": True,
            "totals": {},
            "unrecorded_diff_check": "two_phase_pre_flip",
            "unrecorded_diff_verification_modes": {},
        },
    )

    real_switch = switch_mod.run_switch_routing

    def switch_and_corrupt_hold(**kw: Any) -> dict[str, Any]:
        res = real_switch(**kw)
        st = json.loads(state_file.read_text(encoding="utf-8"))
        st["jobs"][common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS[0]] = "ENABLED"
        common.atomic_write_json(state_file, st)
        return res

    monkeypatch.setattr(switch_mod, "run_switch_routing", switch_and_corrupt_hold)
    with pytest.raises(RuntimeError, match="post_rollback_guard_failed"):
        rollback_mod.run_rollback_to_d1(
            domains=("core",),
            t0_utc="2027-01-09T02:00:00Z",
            target="local",
            apply=True,
            pg_dsn="postgresql://postgres@127.0.0.1:5432/sv_test_dummy",
            pg_readable_check_fn=lambda: True,
            kv_get=kv.get,
            kv_put=kv.put,
            scheduler_state_file=state_file,
            sqlite_dir=tmp_path,
        )


def test_cr_r2_mut2_prod_freeze_readback_catches_unpaused_write_scheduler(tmp_path: Path) -> None:
    """Missed Mutation #2: Prod readback MUST check every write_scheduler is PAUSED."""
    states = _job_states()
    writers = common.classify_freeze_targets(common.load_scheduler_jobs())["write_schedulers"]
    stubborn = writers[0]

    def pause_except_one(jid: str) -> None:
        if jid != stubborn:
            states[jid] = "PAUSED"

    with pytest.raises(RuntimeError, match=f"freeze_readback_failed:write_scheduler_not_paused:{stubborn}"):
        freeze_writes.run_freeze_writes(
            target="prod",
            apply=True,
            go=True,
            list_scheduler_states_fn=lambda: dict(states),
            pause_fn=pause_except_one,
            writer_probes=QUIET,
            queue_delivery_controller=_FakeQCtrl(),
            write_activity_probe_fn=lambda: "wm:0",
            quiet_write_window_sec=0.0,
            out_path=tmp_path / "freeze.json",
        )


def test_cr_r2_mut3_prod_probe_returning_none_fails_closed(tmp_path: Path) -> None:
    """Missed Mutation #3: Prod writer probe or inflight_probe_fn returning None MUST raise, NEVER 0!"""
    states = _job_states()
    with pytest.raises(freeze_writes.WriteFreezeProbeUnknownError):
        freeze_writes.run_freeze_writes(
            target="prod",
            apply=True,
            go=True,
            list_scheduler_states_fn=lambda: dict(states),
            pause_fn=lambda j: states.__setitem__(j, "PAUSED"),
            writer_probes={**QUIET, "worker_running_tickets": lambda: None},
            queue_delivery_controller=_FakeQCtrl(),
            write_activity_probe_fn=lambda: "wm:0",
            quiet_write_window_sec=0.0,
            out_path=tmp_path / "freeze_none1.json",
        )
    states2 = _job_states()
    with pytest.raises(freeze_writes.WriteFreezeProbeUnknownError):
        freeze_writes.run_freeze_writes(
            target="prod",
            apply=True,
            go=True,
            list_scheduler_states_fn=lambda: dict(states2),
            pause_fn=lambda j: states2.__setitem__(j, "PAUSED"),
            writer_probes=QUIET,
            inflight_probe_fn=lambda: None,  # type: ignore[return-value]
            queue_delivery_controller=_FakeQCtrl(),
            write_activity_probe_fn=lambda: "wm:0",
            quiet_write_window_sec=0.0,
            out_path=tmp_path / "freeze_none2.json",
        )


def test_cr_r2_mut4_prod_unfreeze_readback_catches_failed_resume_and_accidental_hold_enable(tmp_path: Path) -> None:
    """Missed Mutation #4: Prod unfreeze MUST read back scheduler states and reject mismatches."""
    states = _job_states()
    freeze_rec = freeze_writes.run_freeze_writes(
        target="prod",
        apply=True,
        go=True,
        list_scheduler_states_fn=lambda: dict(states),
        pause_fn=lambda j: states.__setitem__(j, "PAUSED"),
        writer_probes=QUIET,
        queue_delivery_controller=_FakeQCtrl(),
        write_activity_probe_fn=lambda: "wm:0",
        quiet_write_window_sec=0.0,
        out_path=tmp_path / "freeze.json",
    )

    # Case A: resume_fn silently does nothing -> readback sees PAUSED -> MUST raise!
    with pytest.raises(freeze_writes.UnfreezeError, match="unfreeze_readback_failed:not_enabled"):
        freeze_writes.run_unfreeze_writes(
            freeze_receipt=freeze_rec,
            target="prod",
            apply=True,
            go=True,
            list_scheduler_states_fn=lambda: dict(states),
            resume_fn=lambda _j: None,
            queue_delivery_controller=_FakeQCtrl(),
            verify_cutover_migrations_fn=lambda: {"ok": True, "missing": [], "mismatched": []},
            out_path=tmp_path / "unf_a.json",
        )

    # Case B: hold job accidentally flipped to ENABLED -> readback MUST catch & raise!
    def resume_and_leak_hold(j: str) -> None:
        states[j] = "ENABLED"
        states[common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS[0]] = "ENABLED"

    with pytest.raises(freeze_writes.UnfreezeError, match="unfreeze_readback_failed:must_stay_paused"):
        freeze_writes.run_unfreeze_writes(
            freeze_receipt=freeze_rec,
            target="prod",
            apply=True,
            go=True,
            list_scheduler_states_fn=lambda: dict(states),
            resume_fn=resume_and_leak_hold,
            verify_cutover_migrations_fn=lambda: {"ok": True, "missing": [], "mismatched": []},
            queue_delivery_controller=_FakeQCtrl(),
            out_path=tmp_path / "unf_b.json",
        )


def test_cr_r2_mut5_prod_rollback_enforces_paper_rollback_guard(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Missed Mutation #5: Prod rollback MUST refuse flipping paper KV without valid paper rollback guard!"""
    states = _job_states()
    kv = {"db:routing:v1:paper": '{"mode":"pg_only","routing_revision":2}'}
    monkeypatch.setattr(
        backfill,
        "run_pg_to_d1_backfill",
        lambda **kw: {
            "reconciliation_diff_count": 0,
            "changelog_mode": True,
            "totals": {},
            "unrecorded_diff_check": "two_phase_pre_flip",
            "unrecorded_diff_verification_modes": {},
        },
    )

    with pytest.raises(switch_mod.PaperRollbackGuardError):
        rollback_mod.run_rollback_to_d1(
            domains=("paper",),
            t0_utc="2027-01-09T02:00:00Z",
            target="prod",
            apply=True,
            go=True,
            pg_readable_check_fn=lambda: True,
            pg_dsn="postgresql://postgres@127.0.0.1:5432/sv_test_dummy",
            d1_backend=backfill.SqliteD1BatchWriter(tmp_path),
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            list_scheduler_states_fn=lambda: dict(states),
            pause_fn=lambda j: states.__setitem__(j, "PAUSED"),
            writer_probes=QUIET,
            queue_delivery_controller=_FakeQCtrl(),
            write_activity_probe_fn=lambda: "wm:0",
            quiet_write_window_sec=0.0,
            pg_retention_readback_fn=lambda: True,
            kv_fallback_check_fn=lambda: None,
            paper_rollback_readback_payload=None,  # Missing paper guard!
            sleeper=lambda _s: None,
            out_path=tmp_path / "rb_prod.json",
        )
    assert json.loads(kv["db:routing:v1:paper"])["mode"] == "pg_only"


def test_cr_r2_mut6_d1_rest_success_false_top_level_and_per_statement_raises() -> None:
    """Missed Mutation #6: D1 REST returning success=false (top-level OR per-statement) MUST raise!"""
    stmt = backfill.build_insert_statement("core", "stocks", ["id"], ["id"], {"id": 1})

    w_top = backfill.D1RestBatchWriter(
        account_id="a" * 32,
        api_token="t",
        database_ids={"core": "db"},
        opener=lambda req, timeout=90: _Resp({"success": False, "errors": [{"message": "fail"}]}),
        min_request_interval_sec=0.0,
    )
    with pytest.raises(RuntimeError, match="d1_rest_query_failed"):
        w_top.execute_batch("core", [stmt])

    w_stmt = backfill.D1RestBatchWriter(
        account_id="a" * 32,
        api_token="t",
        database_ids={"core": "db"},
        opener=lambda req, timeout=90: _Resp({"success": True, "result": [{"success": False, "results": []}]}),
        min_request_interval_sec=0.0,
    )
    with pytest.raises(RuntimeError, match="d1_rest_stmt_failed"):
        w_stmt.execute_batch("core", [stmt])


def test_cr_r2_mut7_prod_freeze_persists_original_states_before_first_pause(tmp_path: Path) -> None:
    """Missed Mutation #7: Prod freeze MUST write original_job_states to --out BEFORE the very first pause_fn call!"""
    states = _job_states()
    before = dict(states)
    out = tmp_path / "freeze.json"
    checked_first = False

    def pause_and_assert_persisted(jid: str) -> None:
        nonlocal checked_first
        if not checked_first:
            assert out.is_file(), "freeze receipt MUST already exist on disk before first pause_fn call!"
            on_disk = json.loads(out.read_text(encoding="utf-8"))
            assert on_disk["status"] == "FREEZE_INCOMPLETE"
            assert on_disk["original_job_states"] == before
            checked_first = True
        states[jid] = "PAUSED"

    rec = freeze_writes.run_freeze_writes(
        target="prod",
        apply=True,
        go=True,
        list_scheduler_states_fn=lambda: dict(states),
        pause_fn=pause_and_assert_persisted,
        writer_probes=QUIET,
        queue_delivery_controller=_FakeQCtrl(),
        write_activity_probe_fn=lambda: "wm:0",
        quiet_write_window_sec=0.0,
        out_path=out,
    )
    assert checked_first is True
    assert rec["status"] == "FROZEN_OK"


# ── CR #19 & #20: Runbook Dependency Order & Operator Command Completeness ────


def test_cr19_cr20_runbook_documents_pr_dependencies_and_operator_commands() -> None:
    rb_text = (SCRIPT_DIR / "P5_CUTOVER_ROLLBACK_RUNBOOK.md").read_text(encoding="utf-8")
    # CR #19: all 8 referenced files and their source PRs documented
    for token in (
        "PR #975",
        "pg_migrate.py",
        "PR #919",
        "p5_paper_rollback_guard.py",
        "PR #976",
        "roles_w4.sql",
        "grants_w4.sql",
        "apply_formal_sql.py",
        "PR #978",
        "0004_retention_autovacuum_tuning.sql",
        "pg_retention_check.py",
        "pg_retention_rehearse.ts",
    ):
        assert token in rb_text, f"CR #19 missing runbook reference: {token}"
    # CR #20: R2 mirror dir, failed-import cleanup, paper privilege restore commands
    for token in ("rclone copy", "DROP SCHEMA IF EXISTS", "grants_w4.sql", "p5_infra_prereqs_probe.py", "--post-flip-audit"):
        assert token in rb_text, f"CR #20 missing operator command: {token}"

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
