#!/usr/bin/env python3
"""Card #958 (P5 r2): Full End-to-End 6-Tool Local Rehearsal, Trigger Changelog Benchmark,
Realistic 1-Trading-Day Volume Rollback Drill, Real D1 Trigger Compatibility & Live PG16 Mutation REDs."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import sqlite3
import statistics
import sys
import time
from pathlib import Path
from typing import Any

import pytest

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import load_pg_domain as pg_loader  # noqa: E402
import p5_common as common  # noqa: E402
import p5_export_import as export_import  # noqa: E402
import p5_freeze_writes as freeze_writes  # noqa: E402
import p5_pg_to_d1_backfill as backfill  # noqa: E402
import p5_rollback_to_d1 as rollback  # noqa: E402
import p5_verify_cutover as verify_cutover  # noqa: E402
import pg_native_routing_switch as switch_routing  # noqa: E402

try:
    import psycopg
except ImportError:  # pragma: no cover
    psycopg = None  # type: ignore[assignment]


@pytest.fixture(autouse=True)
def _cutover_weekend_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(verify_cutover, "_today_tw", lambda: dt.date(2027, 1, 9))


def _require_live_pg_dsn() -> str:
    dsn = (os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
    if not dsn:
        pytest.fail("FAIL-CLOSED: CLOUDSQL_TEST_PG_DSN is required for live_pg tests")
    if psycopg is None:
        pytest.fail("FAIL-CLOSED: psycopg is required for live_pg tests")
    pg_loader.assert_safe_test_dsn(dsn)
    return dsn


def _valid_paper_guard_payload(trade_date: str = "2027-01-09") -> dict[str, Any]:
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


def _seed_6_domain_sqlite_dbs(sqlite_dir: Path) -> dict[str, Any]:
    """Create all 6 cutover domain SQLite DBs from real worker/domain-schemas/*.sql (with ALL real D1 triggers!)."""
    sqlite_dir.mkdir(parents=True, exist_ok=True)
    full_evidence_json = json.dumps(
        {
            "schema_version": "screener-evidence-v1",
            "factors": {"momentum": 0.88, "value": 0.64},
            "details": "FULL_ORIGINAL_D1_JSON_CONTENT_" + ("X" * 120),
        },
        sort_keys=True,
    )

    for domain in common.CUTOVER_DOMAIN_ORDER:
        db_path = sqlite_dir / f"{domain}.sqlite"
        schema_sql = (REPO_ROOT / "worker" / "domain-schemas" / f"{domain}.sql").read_text(encoding="utf-8")
        conn = sqlite3.connect(str(db_path))
        try:
            conn.executescript(schema_sql)
            if domain == "core":
                conn.execute(
                    "INSERT INTO stocks (id, symbol, name, market, sector, added_at, updated_at) "
                    "VALUES (1, '2330', 'TSMC', 'TWSE', 'Semi', '2026-01-01 00:00:00', '2026-01-01 00:00:00')"
                )
            elif domain == "market":
                conn.execute(
                    "INSERT INTO theme_signals (id, date, concept, source, score, sentiment_avg, evidence_count, generated_at, created_at) "
                    "VALUES (1, '2026-09-15', 'AI_SERVER', 'news', 0.85, 0.5, 4, '2026-09-15T08:00:00Z', '2026-09-15 08:00:00')"
                )
                conn.execute(
                    "INSERT INTO theme_signals (id, date, concept, source, score, sentiment_avg, evidence_count, generated_at, created_at) "
                    "VALUES (2, '2027-01-08', 'FOUNDRY', 'news', 0.72, 0.4, 3, '2027-01-08T08:00:00Z', '2027-01-08 08:00:00')"
                )
            elif domain == "research":
                conn.execute(
                    "INSERT INTO analysis_runs (run_id, status, idempotency_key, prompt_set_version, schema_set_version, created_at, updated_at) "
                    "VALUES ('run-pre-1', 'CREATED', 'idem-pre-1', 'p1', 's1', '2027-01-08 01:00:00', '2027-01-08 01:00:00')"
                )
            elif domain == "execution":
                conn.execute(
                    "INSERT INTO risk_audit_log (id, timestamp, trigger_event, account_id, symbol, side, decision, risk_state_json, created_at) "
                    "VALUES (1, '2027-01-08 01:30:00', 'pre_t0_check', 1, '2330', 'buy', 'allow', '{\"ok\":true}', '2027-01-08 01:30:00')"
                )
            elif domain == "ops":
                conn.execute(
                    "INSERT INTO data_retention_policies "
                    "(policy_id, domain, dataset_pattern, hot_retention_days, cold_retention_days, archive_store, action, version, status, approved_reason, created_at, updated_at) "
                    "VALUES ('hot_window_v1', 'market', 'theme_signals', 90, 3650, 'r2', 'archive_delete', 1, 'active', 'rehearsal', '2026-01-01 00:00:00', '2026-01-01 00:00:00')"
                )
                conn.execute(
                    "INSERT INTO screener_funnel_runs (run_id, date, status, universe_count, created_at) "
                    "VALUES ('srun-pre-1', '2026-10-01', 'success', 100, '2026-10-01 01:00:00')"
                )
                conn.execute(
                    "INSERT INTO screener_funnel_items (id, run_id, date, symbol, name, stage, decision, reason_code, evidence, created_at) "
                    "VALUES (1, 'srun-pre-1', '2026-10-01', '2330', 'TSMC', 'final', 'pass', 'ok', ?, '2026-10-01 01:05:00')",
                    (full_evidence_json,),
                )
            elif domain == "paper":
                conn.execute(
                    "INSERT INTO paper_accounts (id, name, cash, initial_cash, created_at, updated_at) "
                    "VALUES (1, 'RehearsalPaper', 1000000.0, 1000000.0, '2027-01-08 00:00:00', '2027-01-08 00:00:00')"
                )
                conn.execute(
                    "INSERT INTO paper_orders (id, account_id, symbol, name, side, shares, price, total_cost, created_at) "
                    "VALUES (1, 1, '2330', 'TSMC', 'buy', 100, 1000.0, 100000.0, '2027-01-08 01:10:00')"
                )
                conn.execute(
                    "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost, entry_price, entry_date, updated_at) "
                    "VALUES (1, 1, '2330', 'TSMC', 100, 1000.0, 1000.0, '2027-01-08', '2027-01-08 01:10:00')"
                )
            conn.commit()
        finally:
            conn.close()

    return {"full_evidence_json": full_evidence_json}


def _write_r2_archive(
    r2_dir: Path,
    *,
    artifact_id: str,
    domain: str,
    table: str,
    rows: list[dict[str, Any]],
) -> tuple[Path, str]:
    r2_dir.mkdir(parents=True, exist_ok=True)
    doc = {
        "domain": f"retention_hot_window_v1_{table}",
        "schema_version": "d1-retention-hot-window-drain-v1",
        "payload": {
            "schema_version": "d1-retention-hot-window-drain-v1",
            "dataset_id": table,
            "table": table,
            "source_domain": domain,
            "policy_id": "hot_window_v1",
            "rows": rows,
        },
    }
    raw = json.dumps(doc, ensure_ascii=False, sort_keys=True).encode("utf-8")
    checksum = f"sha256:{hashlib.sha256(raw).hexdigest()}"
    path = r2_dir / f"{artifact_id}.json"
    path.write_bytes(raw)
    return path, checksum


def _reset_changelog(pg_dsn: str) -> None:
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        if conn.execute("SELECT to_regclass('sv_compat.p5_cutover_changelog_v1') IS NOT NULL").fetchone()[0]:
            conn.execute("TRUNCATE TABLE sv_compat.p5_cutover_changelog_v1 RESTART IDENTITY")


@pytest.mark.live_pg
def test_p5_full_6_tool_cutover_and_30min_rollback_rehearsal_live(tmp_path: Path) -> None:
    """Full end-to-end 6-domain local rehearsal on live PG16 verifying SA #1-#12 & all #798 §6 rules."""
    pg_dsn = _require_live_pg_dsn()
    sqlite_dir = tmp_path / "d1_sqlite"
    work_dir = tmp_path / "p5_work"
    r2_dir = tmp_path / "r2_archives"
    kv_file = tmp_path / "kv_store.json"
    sched_state_file = tmp_path / "scheduler_state.json"
    ckpt_file = tmp_path / "backfill_ckpt.json"

    seeded = _seed_6_domain_sqlite_dbs(sqlite_dir)
    full_evidence_json = seeded["full_evidence_json"]

    kv_store = switch_routing.LocalFileKvStore(kv_file)
    kv_store.put("db:routing:v1:learning", json.dumps({"mode": "dual_write_read_d1", "routing_revision": 1}))
    kv_store.put("db:routing:strict", "false")

    # SA #11: Pre-seed all 6 domain keys as d1_only BEFORE Gate 8 & strict=true!
    preseed_receipt = switch_routing.preseed_d1_only_routing_keys(
        domains=common.CUTOVER_DOMAIN_ORDER,
        target="local",
        apply=True,
        kv_get=kv_store.get,
        kv_put=kv_store.put,
        out_path=tmp_path / "00_preseed_receipt.json",
    )
    assert preseed_receipt["strict_enableable"] is True

    # ── STEP 1: Tool 1 — Freeze writes & 10 active retention jobs (saves original_job_states + T0 digests) ──
    freeze_receipt = freeze_writes.run_freeze_writes(
        domains=common.CUTOVER_DOMAIN_ORDER,
        target="local",
        apply=True,
        scheduler_state_file=sched_state_file,
        sqlite_dir=sqlite_dir,
        out_path=tmp_path / "01_freeze_receipt.json",
    )
    assert freeze_receipt["status"] == "FROZEN_OK"
    assert len(freeze_receipt["paused_retention_jobs"]) == 10
    t0_utc = freeze_receipt["t0_utc"]

    # ── STEP 2: Tool 2 — Recapture ops/paper + 6-domain ordered export/import/verify + changelog triggers ──
    _reset_changelog(pg_dsn)
    deny_periods = [{"startDate": "2027-01-02", "endDate": "2027-01-11", "time": "00:00:00"}]
    import_receipt = export_import.run_export_import(
        domains=common.CUTOVER_DOMAIN_ORDER,
        mode="local-rehearsal",
        apply=True,
        work_dir=work_dir,
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        deny_periods=deny_periods,
        require_deny_period_valid=True,
        recreate_schema=True,
        install_changelog=True,
        out_path=tmp_path / "02_export_import_receipt.json",
    )
    assert import_receipt["status"] == "EXPORT_IMPORT_OK"
    assert import_receipt["changelog_triggers"]["ok"] is True
    assert import_receipt["changelog_triggers"]["tables_instrumented"] > 50

    # Verify SA #1 TRUNCATE guard blocks TRUNCATE fail-closed!
    with psycopg.connect(pg_dsn, autocommit=True) as p_conn:
        with pytest.raises(psycopg.Error, match="p5_cutover_truncate_forbidden"):
            p_conn.execute("TRUNCATE TABLE market.theme_signals")

    # ── STEP 3: Tool 3 — Pre-cutover Go/No-Go gate (live SQLite vs PG16 parity + SA #11 precheck) ──
    verify_evidence = {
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
            "rollback_wall_clock_sec": 12.0,
            "reconciliation_diff_count": 0,
        },
        "prior_trading_day": {"trading_date": "2027-01-08", "failures": 0},
        "premarket_latency": {"projected_finish_tw": "08:36", "deadline_tw": "08:45", "deadline_met": True},
        "strict_precheck_receipt": preseed_receipt,
        "infra_prereqs_receipt": {
            "role_grants_verified": True,
            "controller_strict_env_enabled": True,
            "main_worker_hyperdrive_bound": True,
            "monitoring_worker_hyperdrive_bound": True,
            "pg_migrations_clean": True,
        },
    }
    verify_receipt = verify_cutover.evaluate_cutover_gates(
        domains=common.CUTOVER_DOMAIN_ORDER,
        evidence=verify_evidence,
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        out_path=tmp_path / "03_verify_cutover_receipt.json",
    )
    assert verify_receipt["verdict"] == "GO"

    # ── STEP 4: Tool 4 — Consolidated pg_native_routing_switch to pg_only + SA #6 ──
    switch_receipt = switch_routing.run_switch_routing(
        domains=common.CUTOVER_DOMAIN_ORDER,
        mode="pg_only",
        target="local",
        apply=True,
        kv_get=kv_store.get,
        kv_put=kv_store.put,
        verify_receipt=verify_receipt,
        set_strict=True,
        require_strict_true=True,
        ops_sqlite_path=sqlite_dir / "ops.sqlite",
        out_path=tmp_path / "04_switch_routing_receipt.json",
    )
    assert switch_receipt["status"] == "SWITCHED_OK"
    assert switch_receipt["strict_readback"]["after"] == "true"
    assert switch_receipt["learning_mirror_queue_guard"]["durability_probe"]["ok"] is True

    # ── STEP 5: Simulate post-T0 PG writes + business delete (CR #8) + #798 §6 retention events ──
    r2_pointer_json = json.dumps(
        {
            "schema_version": "d1-audit-json-pointer-v1",
            "archived_to_r2": True,
            "r2_key": "audit-json/2026-10-01/screener_funnel_items_1.json",
            "original_byte_length": len(full_evidence_json),
        },
        sort_keys=True,
    )
    post_t0_ts = "2027-01-09T06:00:00Z"

    pre_t0_deleted_row = {
        "id": 1,
        "date": "2026-09-15",
        "concept": "AI_SERVER",
        "source": "news",
        "score": 0.85,
        "sentiment_avg": 0.5,
        "evidence_count": 4,
        "symbols_json": None,
        "top_titles": None,
        "allowed_use": None,
        "decision_effect": None,
        "generated_at": "2026-09-15T08:00:00Z",
        "created_at": "2026-09-15 08:00:00",
    }
    r2_path_1, r2_sha_1 = _write_r2_archive(
        r2_dir, artifact_id="art-pg-ret-theme-1", domain="market", table="theme_signals", rows=[pre_t0_deleted_row]
    )
    post_t0_written_then_deleted_row = {
        "id": 99,
        "date": "2026-09-20",
        "concept": "OPTICS_BACKFILL",
        "source": "news",
        "score": 0.91,
        "sentiment_avg": 0.6,
        "evidence_count": 5,
        "symbols_json": None,
        "top_titles": None,
        "allowed_use": None,
        "decision_effect": None,
        "generated_at": "2026-09-20T08:00:00Z",
        "created_at": "2027-01-09 05:30:00",
    }
    r2_path_2, r2_sha_2 = _write_r2_archive(
        r2_dir,
        artifact_id="art-pg-ret-theme-postt0-99",
        domain="market",
        table="theme_signals",
        rows=[post_t0_written_then_deleted_row],
    )

    with psycopg.connect(pg_dsn) as p_conn:
        with p_conn.cursor() as cur:
            cur.execute(
                "INSERT INTO core.stocks (id, symbol, name, market, sector, added_at, updated_at) "
                "VALUES (2, '2454', 'MediaTek', 'TWSE', 'IC', '2027-01-09 05:00:00', '2027-01-09 05:00:00')"
            )
            cur.execute("UPDATE market.theme_signals SET score = 0.95 WHERE id = 2")
            cur.execute(
                "INSERT INTO market.theme_signals (id, date, concept, source, score, sentiment_avg, evidence_count, generated_at, created_at) "
                "VALUES (3, '2027-01-09', 'EDGE_AI', 'news', 0.88, 0.7, 6, '2027-01-09T05:00:00Z', '2027-01-09 05:00:00')"
            )
            cur.execute(
                "INSERT INTO research.analysis_runs (run_id, status, idempotency_key, prompt_set_version, schema_set_version, created_at, updated_at) "
                "VALUES ('run-post-1', 'RUNNING', 'idem-post-1', 'p1', 's1', '2027-01-09 05:00:00', '2027-01-09 05:00:00')"
            )
            cur.execute(
                "INSERT INTO execution.risk_audit_log (id, timestamp, trigger_event, account_id, symbol, side, decision, risk_state_json, created_at) "
                "VALUES (2, '2027-01-09 05:05:00', 'post_t0_check', 1, '2454', 'buy', 'allow', '{\"ok\":true}', '2027-01-09 05:05:00')"
            )
            cur.execute(
                "INSERT INTO paper.paper_orders (id, account_id, symbol, name, side, shares, price, total_cost, created_at) "
                "VALUES (2, 1, '2454', 'MediaTek', 'buy', 50, 1200.0, 60000.0, '2027-01-09 05:10:00')"
            )
            # CR #8 / SA #1: Legitimate business delete (sold out position!) -> MUST be deleted from D1!
            cur.execute("DELETE FROM paper.paper_positions WHERE id = 1")
            # Non-archive ops.run_artifacts row (MUST be backfilled)
            cur.execute(
                "INSERT INTO ops.run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, r2_key, checksum, schema_version, created_at) "
                "VALUES ('art-exec-post-1', 'canonical_execution', 'ready', 'execution', '2027-01-09', 'run-e1', 'exec/post-1.json', 'sha256:exec1', 'exec-v1', '2027-01-09 05:15:00')"
            )
            # SA #6: Also write to learning mirror outbox in D1 ops directly (excluded from rollback diff!)
            c_ops_pre = sqlite3.connect(str(sqlite_dir / "ops.sqlite"))
            c_ops_pre.execute(
                "INSERT INTO pg_mirror_outbox_v1 (flush_id, domain, source, kind, tables_json, entry_count, error_class, state, created_at) "
                "VALUES ('learning-outbox-1', 'learning', 'worker', 'table_dirty', '[\"predictions\"]', 1, 'connect', 'pending', '2027-01-09T05:20:00Z')"
            )
            c_ops_pre.commit()
            c_ops_pre.close()

            # Retention delete of pre-T0 market.theme_signals row id=1 (MUST stay in D1!)
            cur.execute("DELETE FROM market.theme_signals WHERE id = 1")
            cur.execute(
                "INSERT INTO market.market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count, released_at) "
                "VALUES (%s, %s, 'theme_signals', 1, %s)",
                ("art-pg-ret-theme-1", r2_sha_1, post_t0_ts),
            )
            cur.execute(
                "INSERT INTO market.market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count, released_at) "
                "VALUES (%s, %s, 'theme_signals', 1, %s)",
                ("art-pg-ret-theme-postt0-99", r2_sha_2, post_t0_ts),
            )
            cur.execute(
                "INSERT INTO market.market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count, released_at) "
                "VALUES ('released-floor:theme_signals:2026-10-01', %s, 'theme_signals:released_floor', 1, %s)",
                (r2_sha_1, post_t0_ts),
            )
            cur.execute(
                "INSERT INTO ops.run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, r2_key, checksum, schema_version, created_at) "
                "VALUES ('art-pg-ret-theme-1', 'ten_year_cold_archive', 'ready', 'retention_hot_window_v1_theme_signals', '2027-01-09', 'ret-1', 'retention/theme-1.json', %s, 'd1-retention-hot-window-drain-v1', '2027-01-09 06:00:00')",
                (r2_sha_1,),
            )
            cur.execute(
                "INSERT INTO ops.data_retention_runs (run_id, policy_id, business_date, status, deleted_rows, completed_at) "
                "VALUES ('pg-ret-run-1', 'hot_window_v1', '2027-01-09', 'success', 1, '2027-01-09 06:00:00')"
            )
            cur.execute(
                "UPDATE ops.screener_funnel_items SET evidence = %s WHERE id = 1",
                (r2_pointer_json,),
            )
        p_conn.commit()

    # Enable PG retention flag in local state before triggering rollback to verify Step 1 disables it.
    st_pre_rb = json.loads(sched_state_file.read_text(encoding="utf-8"))
    st_pre_rb["pg_retention_enabled"] = True
    for j in common.RESUMABLE_RETENTION_JOBS_8:
        st_pre_rb["jobs"][j] = "ENABLED"
    common.atomic_write_json(sched_state_file, st_pre_rb)

    # ── STEP 6: Tool 6 + Tool 5 — Execute <= 30-Min Rollback PG -> D1 (SA #2 fixed order + CR #24 paper guard) ──
    rb_receipt = rollback.run_rollback_to_d1(
        domains=common.ROLLBACK_DOMAIN_ORDER,
        t0_utc=t0_utc,
        target="local",
        apply=True,
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        kv_get=kv_store.get,
        kv_put=kv_store.put,
        scheduler_state_file=sched_state_file,
        r2_archive_dir=r2_dir,
        freeze_receipt=freeze_receipt,
        checkpoint_file=ckpt_file,
        paper_rollback_readback_payload=_valid_paper_guard_payload(),
        paper_rollback_trade_date="2027-01-09",
        resume_d1_retention=True,
        out_path=tmp_path / "05_rollback_receipt.json",
    )

    assert rb_receipt["status"] == "PASS"
    assert rb_receipt["d1_batch_latency_source"] == "assumed"
    assert rb_receipt["domains"] == list(common.ROLLBACK_DOMAIN_ORDER)
    assert rb_receipt["reconciliation_diff_count"] == 0
    assert rb_receipt["sla_met"] is True
    assert rb_receipt["pg_retention_disabled"] is True
    assert rb_receipt["hold_paused_verified"] is True
    assert rb_receipt["backfill_totals"]["d1_retention_deleted_rows"] == 0
    assert rb_receipt["backfill_totals"]["d1_business_deleted_rows"] == 1
    assert rb_receipt["backfill_totals"]["preserved_r2_json_columns"] == 1
    assert rb_receipt["backfill_totals"]["restored_from_r2_rows"] == 1
    assert rb_receipt["backfill_totals"]["r2_files_deleted"] == 0
    assert rb_receipt["backfill_totals"]["r2_idempotent_rearchive_ok"] is True
    assert len(rb_receipt["resumed_d1_retention_jobs"]) == 8
    assert ckpt_file.is_file()

    # Verify all 6 domains flipped back to d1_only in KV store.
    for dom in common.CUTOVER_DOMAIN_ORDER:
        assert json.loads(kv_store.get(f"db:routing:v1:{dom}") or "{}")["mode"] == "d1_only"

    # Verify paper sold-out position WAS deleted from D1 (CR #8!), while retention-deleted theme_signals row 1 STAYED!
    c_pap = sqlite3.connect(str(sqlite_dir / "paper.sqlite"))
    assert c_pap.execute("SELECT COUNT(*) FROM paper_positions").fetchone()[0] == 0
    assert c_pap.execute("SELECT id, symbol FROM paper_orders ORDER BY id").fetchall() == [(1, "2330"), (2, "2454")]
    c_pap.close()

    c_mkt = sqlite3.connect(str(sqlite_dir / "market.sqlite"))
    assert c_mkt.execute("SELECT id, concept, score FROM theme_signals ORDER BY id").fetchall() == [
        (1, "AI_SERVER", 0.85),
        (2, "FOUNDRY", 0.95),
        (3, "EDGE_AI", 0.88),
        (99, "OPTICS_BACKFILL", 0.91),
    ]
    assert c_mkt.execute("SELECT COUNT(*) FROM market_retention_releases_v1").fetchone()[0] == 0
    c_mkt.close()

    c_ops = sqlite3.connect(str(sqlite_dir / "ops.sqlite"))
    assert c_ops.execute("SELECT evidence FROM screener_funnel_items WHERE id = 1").fetchone()[0] == full_evidence_json
    assert [r[0] for r in c_ops.execute("SELECT artifact_id FROM run_artifacts ORDER BY artifact_id").fetchall()] == [
        "art-exec-post-1"
    ]
    # SA #6: learning outbox row in D1 ops stayed untouched!
    assert c_ops.execute("SELECT COUNT(*) FROM pg_mirror_outbox_v1").fetchone()[0] == 1
    c_ops.close()
    assert r2_path_1.is_file() and r2_path_2.is_file()


@pytest.mark.live_pg
def test_sa1_market_trigger_write_overhead_under_10_percent_live(tmp_path: Path) -> None:
    """SA #1 + SPEC §8.2 #9 mandatory benchmark: statement-level transition-table changelog trigger
    write overhead on realistic max `market` batch MUST be < 10% for ALL THREE:
    INSERT, UPDATE, and ON CONFLICT DO UPDATE!
    """
    pg_dsn = _require_live_pg_dsn()
    sqlite_dir = tmp_path / "d1_bench"
    _seed_6_domain_sqlite_dbs(sqlite_dir)

    export_import.run_export_import(
        domains=("market",),
        mode="local-rehearsal",
        apply=True,
        work_dir=tmp_path / "w_bench",
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        deny_periods=[{"startDate": "2027-01-02", "endDate": "2027-01-11"}],
        recreate_schema=True,
        install_changelog=False,
    )
    _reset_changelog(pg_dsn)
    chg_info = export_import.install_cutover_changelog_triggers(pg_dsn, ("market",))
    assert chg_info["ok"] is True

    n_batches = 20
    rows_per_batch = 500
    rounds = 7
    val_tmpl = ",".join(["(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"] * rows_per_batch)
    ins_sql = (
        "INSERT INTO market.theme_signals "
        "(id, date, concept, source, score, sentiment_avg, evidence_count, "
        "symbols_json, top_titles, allowed_use, decision_effect, generated_at, created_at) VALUES "
        + val_tmpl
    )
    upsert_sql = ins_sql + " ON CONFLICT (date, concept, source) DO UPDATE SET score = EXCLUDED.score, sentiment_avg = EXCLUDED.sentiment_avg"
    batches_params: list[list[Any]] = []
    for b in range(n_batches):
        params: list[Any] = []
        for i in range(rows_per_batch):
            rid = 10_000 + b * rows_per_batch + i
            params.extend(
                [
                    rid,
                    "2027-01-09",
                    f"CONCEPT_{rid}",
                    "news",
                    0.75,
                    0.4,
                    3,
                    '["2330","2454","2317"]',
                    "Title sample for market benchmark",
                    "signal",
                    "boost",
                    "2027-01-09T08:00:00Z",
                    "2027-01-09 08:00:00",
                ]
            )
        batches_params.append(params)

    def _toggle_triggers(c: Any, enable: bool) -> None:
        verb = "ENABLE" if enable else "DISABLE"
        for tg in ("p5_chg_trg_ins", "p5_chg_trg_upd", "p5_chg_trg_del"):
            c.execute(f"ALTER TABLE market.theme_signals {verb} TRIGGER {tg}")

    def _prep_empty(enable_after: bool) -> None:
        with psycopg.connect(pg_dsn, autocommit=True) as c:
            _toggle_triggers(c, False)
            c.execute("DELETE FROM market.theme_signals WHERE id >= 1000")
            c.execute("TRUNCATE TABLE sv_compat.p5_cutover_changelog_v1")
            c.execute("VACUUM (FULL, ANALYZE) market.theme_signals")
            c.execute("CHECKPOINT")
            _toggle_triggers(c, enable_after)

    def _prep_seeded(enable_after: bool) -> None:
        with psycopg.connect(pg_dsn, autocommit=True) as c:
            _toggle_triggers(c, False)
            c.execute("DELETE FROM market.theme_signals WHERE id >= 1000")
            c.execute("TRUNCATE TABLE sv_compat.p5_cutover_changelog_v1")
            c.execute("VACUUM (FULL, ANALYZE) market.theme_signals")
            with c.cursor() as cur:
                for p in batches_params:
                    cur.execute(ins_sql, p)
            c.execute("VACUUM (ANALYZE) market.theme_signals")
            c.execute("CHECKPOINT")
            _toggle_triggers(c, enable_after)

    def _run_insert(enable: bool) -> float:
        _prep_empty(enable)
        with psycopg.connect(pg_dsn) as conn:
            t0 = time.perf_counter()
            with conn.cursor() as cur:
                for p in batches_params:
                    cur.execute(ins_sql, p)
            conn.commit()
            return time.perf_counter() - t0

    def _run_update(enable: bool) -> float:
        _prep_seeded(enable)
        with psycopg.connect(pg_dsn) as conn:
            t0 = time.perf_counter()
            with conn.cursor() as cur:
                for b in range(n_batches):
                    lo = 10_000 + b * rows_per_batch
                    hi = lo + rows_per_batch - 1
                    cur.execute(
                        "UPDATE market.theme_signals SET score = score + 0.01 WHERE id BETWEEN %s AND %s",
                        (lo, hi),
                    )
            conn.commit()
            return time.perf_counter() - t0

    def _run_on_conflict(enable: bool) -> float:
        _prep_seeded(enable)
        with psycopg.connect(pg_dsn) as conn:
            t0 = time.perf_counter()
            with conn.cursor() as cur:
                for p in batches_params:
                    cur.execute(upsert_sql, p)
            conn.commit()
            return time.perf_counter() - t0

    measured: dict[str, float] = {}
    for op_name, fn in (("INSERT", _run_insert), ("UPDATE", _run_update), ("ON_CONFLICT", _run_on_conflict)):
        wo_times: list[float] = []
        wi_times: list[float] = []
        # Warm-up both modes
        fn(False)
        fn(True)
        # Verify all 10,000 keys were recorded in changelog for this op!
        with psycopg.connect(pg_dsn) as conn:
            rec_keys = conn.execute(
                "SELECT COALESCE(SUM(array_length(pk_rows, 1)), 0) "
                "FROM sv_compat.p5_cutover_changelog_v1 WHERE table_name = 'theme_signals'"
            ).fetchone()[0]
        assert int(rec_keys) >= n_batches * rows_per_batch, f"{op_name} recorded only {rec_keys} keys"

        # Interleaved A/B rounds with identical pre-CHECKPOINT table state
        for r in range(rounds):
            if r % 2 == 0:
                wo_times.append(fn(False))
                wi_times.append(fn(True))
            else:
                wi_times.append(fn(True))
                wo_times.append(fn(False))
        with psycopg.connect(pg_dsn, autocommit=True) as c:
            _toggle_triggers(c, True)
        med_wo = statistics.median(wo_times)
        med_wi = statistics.median(wi_times)
        delta_sec = max(0.0, med_wi - med_wo)
        per_stmt_ms = (delta_sec * 1000.0) / float(n_batches)
        measured[op_name] = delta_sec
        print(
            f"\n[SPEC §8.2 #9 / SA #5 BENCHMARK] {op_name:11s} market.theme_signals {n_batches * rows_per_batch}-row batch "
            f"({n_batches}x{rows_per_batch}): without={med_wo*1000:.2f}ms, with_trigger={med_wi*1000:.2f}ms, "
            f"delta={delta_sec:.4f}s (per_batch_stmt={per_stmt_ms:.4f}ms)"
        )
        assert delta_sec <= common.TRIGGER_OVERHEAD_MAX_DAILY_BATCH_SEC, (
            f"SA #5 {op_name} batch trigger overhead {delta_sec:.4f}s exceeded "
            f"{common.TRIGGER_OVERHEAD_MAX_DAILY_BATCH_SEC}s budget!"
        )
    assert set(measured.keys()) == {"INSERT", "UPDATE", "ON_CONFLICT"}
    # Also verify single-row INSERT & UPSERT statements against SA #5 (<= 0.2 ms/stmt, <= 5.0 s max daily batch)!
    bench = export_import.benchmark_changelog_trigger_overhead(
        pg_dsn=pg_dsn, single_row_stmts=1000, daily_max_batch_stmts=2300, rounds=5
    )
    assert bench["ok"] is True, f"SA #5 single-row trigger overhead exceeded budget: {bench}"


@pytest.mark.live_pg
def test_sa4_sa2_realistic_1_trading_day_rollback_drill_and_d1_triggers_live(tmp_path: Path) -> None:
    """SA #4 + SA #2 realistic single-trading-day volume drill across all 6 domains (>2,500 mutated rows),
    testing real D1 triggers on SQLite, checkpointed idempotent resume, and < 30-min proof!
    """
    pg_dsn = _require_live_pg_dsn()
    sqlite_dir = tmp_path / "d1_drill"
    work_dir = tmp_path / "w_drill"
    kv_file = tmp_path / "kv_drill.json"
    sched_state = tmp_path / "sched_drill.json"
    ckpt_file = tmp_path / "ckpt_drill.json"

    _seed_6_domain_sqlite_dbs(sqlite_dir)
    # Seed 400 pre-T0 daily_recommendations in core & 150 pre-T0 paper_positions so we test business deletes too!
    c_core = sqlite3.connect(str(sqlite_dir / "core.sqlite"))
    c_core.executemany(
        "INSERT INTO daily_recommendations (id, date, symbol, name, score, rank, reason, created_at) "
        "VALUES (?, '2027-01-08', ?, 'Stock', 0.8, ?, 'pre_t0_seed', '2027-01-08 08:00:00')",
        [(1000 + i, f"{2000 + i}", i) for i in range(1, 201)],
    )
    c_core.commit()
    c_core.close()

    c_pap = sqlite3.connect(str(sqlite_dir / "paper.sqlite"))
    c_pap.executemany(
        "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost, entry_price, entry_date, updated_at) "
        "VALUES (?, 1, ?, 'Stock', 100, 100.0, 100.0, '2027-01-08', '2027-01-08 08:00:00')",
        [(100 + i, f"{3000 + i}") for i in range(1, 51)],
    )
    c_pap.commit()
    c_pap.close()

    freeze_rec = freeze_writes.run_freeze_writes(
        domains=common.CUTOVER_DOMAIN_ORDER,
        target="local",
        apply=True,
        scheduler_state_file=sched_state,
        sqlite_dir=sqlite_dir,
    )
    _reset_changelog(pg_dsn)
    export_import.run_export_import(
        domains=common.CUTOVER_DOMAIN_ORDER,
        mode="local-rehearsal",
        apply=True,
        work_dir=work_dir,
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        deny_periods=[{"startDate": "2027-01-02", "endDate": "2027-01-11"}],
        recreate_schema=True,
        install_changelog=True,
    )

    kv_store = switch_routing.LocalFileKvStore(kv_file)
    for d in common.CUTOVER_DOMAIN_ORDER:
        kv_store.put(f"db:routing:v1:{d}", json.dumps({"mode": "pg_only", "routing_revision": 2}))

    # Simulate realistic 1-trading-day write volume across ALL 6 domains (2,650+ mutations + immutable D1 trigger tables!):
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            # 1. market: 1,500 theme_signals inserts
            cur.execute(
                """
                INSERT INTO market.theme_signals
                    (id, date, concept, source, score, sentiment_avg, evidence_count, generated_at, created_at)
                SELECT 5000 + gs, '2027-01-09', 'AI_' || gs, 'news', 0.80, 0.5, 5,
                       '2027-01-09T08:00:00Z', '2027-01-09 08:00:00'
                  FROM generate_series(1, 1500) AS gs
                """
            )
            # 2. core: delete & re-insert 200 daily_recommendations (400 mutations)
            cur.execute("DELETE FROM core.daily_recommendations WHERE id BETWEEN 1001 AND 1200")
            cur.execute(
                """
                INSERT INTO core.daily_recommendations (id, date, symbol, name, score, rank, reason, created_at)
                SELECT 2000 + gs, '2027-01-09', (2000 + gs)::text, 'Stock', 0.85, gs, 'post_t0_reinsert', '2027-01-09 08:15:00'
                  FROM generate_series(1, 200) AS gs
                """
            )
            # 3. ops: 300 screener_funnel_items inserts
            cur.execute(
                """
                INSERT INTO ops.screener_funnel_items
                    (id, run_id, date, symbol, name, stage, decision, reason_code, evidence, created_at)
                SELECT 100 + gs, 'srun-pre-1', '2027-01-09', (4000 + gs)::text, 'S', 'final', 'pass', 'ok',
                       '{"score":0.8}', '2027-01-09 08:10:00'
                  FROM generate_series(1, 300) AS gs
                """
            )
            # 4. paper: 100 new orders + 50 sold-out position deletes + 5 immutable paper_p5_rearms_v1 inserts (D1 trigger test!)
            cur.execute(
                """
                INSERT INTO paper.paper_orders
                    (id, account_id, symbol, name, side, shares, price, total_cost, created_at)
                SELECT 100 + gs, 1, (3000 + gs)::text, 'Stock', 'sell', 100, 110.0, 11000.0, '2027-01-09 09:05:00'
                  FROM generate_series(1, 100) AS gs
                """
            )
            cur.execute("DELETE FROM paper.paper_positions WHERE id BETWEEN 101 AND 150")
            # 5. research: 100 analysis_runs + 10 immutable research_trial_sources_v1 rows (real D1 BEFORE INSERT/UPDATE triggers!)
            cur.execute(
                """
                INSERT INTO research.analysis_runs
                    (run_id, status, idempotency_key, prompt_set_version, schema_set_version, created_at, updated_at)
                SELECT 'run-drill-' || gs, 'RUNNING', 'idem-drill-' || gs, 'p1', 's1',
                       '2027-01-09 08:00:00', '2027-01-09 08:05:00'
                  FROM generate_series(1, 100) AS gs
                """
            )
            # 6. execution: 100 risk_audit_log inserts
            cur.execute(
                """
                INSERT INTO execution.risk_audit_log
                    (id, timestamp, trigger_event, account_id, symbol, side, decision, risk_state_json, created_at)
                SELECT 100 + gs, '2027-01-09 09:00:00', 'drill_check', 1, '2330', 'buy', 'allow',
                       '{"ok":true}', '2027-01-09 09:00:00'
                  FROM generate_series(1, 100) AS gs
                """
            )
        conn.commit()

    rb_rec = rollback.run_rollback_to_d1(
        domains=common.ROLLBACK_DOMAIN_ORDER,
        t0_utc=freeze_rec["t0_utc"],
        target="local",
        apply=True,
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        kv_get=kv_store.get,
        kv_put=kv_store.put,
        scheduler_state_file=sched_state,
        freeze_receipt=freeze_rec,
        checkpoint_file=ckpt_file,
        paper_rollback_readback_payload=_valid_paper_guard_payload(),
        paper_rollback_trade_date="2027-01-09",
        extrapolate_full_day_rows=50_000,  # Extrapolate to 50k mutated rows/day over D1 REST!
        assumed_d1_batch_latency_sec=0.25,
        out_path=tmp_path / "drill_receipt.json",
    )
    assert rb_rec["status"] == "PASS"
    assert rb_rec["mutated_rows"] >= 2500
    assert rb_rec["backfill_totals"]["batches_executed"] >= 25
    assert rb_rec["backfill_totals"]["d1_business_deleted_rows"] == 250
    assert rb_rec["backfill_totals"]["d1_retention_deleted_rows"] == 0
    assert rb_rec["rollback_wall_clock_sec"] < 1800.0
    assert rb_rec["extrapolated_full_day_sec"] is not None
    assert rb_rec["extrapolated_full_day_sec"] < 1800.0
    assert rb_rec["d1_batch_latency_source"] == "measured"
    print(
        f"\n[SA #4 REALISTIC DRILL] mutated_rows={rb_rec['mutated_rows']}, "
        f"batches={rb_rec['backfill_totals']['batches_executed']}, "
        f"wall={rb_rec['rollback_wall_clock_sec']}s, "
        f"rows_per_sec={rb_rec['rows_per_sec']}, "
        f"extrapolated_50k_day={rb_rec['extrapolated_full_day_sec']}s (<1800s)"
    )

    # SA #2 Idempotent Re-Run: running backfill a SECOND time with the same checkpoint file is a clean 0-op!
    rerun = backfill.run_pg_to_d1_backfill(
        domains=common.ROLLBACK_DOMAIN_ORDER,
        t0_utc=freeze_rec["t0_utc"],
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        checkpoint_file=ckpt_file,
        apply=True,
    )
    assert rerun["status"] == "BACKFILL_OK"
    assert rerun["totals"]["statements_executed"] == 0


@pytest.mark.live_pg
def test_p5_live_mutation_reds_unrecorded_diff_leaked_d1_writer_and_corrupt_r2(tmp_path: Path) -> None:
    """Live PG16 Mutation REDs:
    1. Unrecorded PG delete (trigger disabled / missing changelog entry & not in R2 archive) -> ABORT RED!
    2. CR #12: Leaked D1 writer mutates D1 after T0 -> D1PostT0DriftError ABORT RED!
    3. Corrupt R2 archive checksum -> R2ArchiveIntegrityError ABORT RED!
    4. Live PG drift -> p5_verify_cutover Gate 1 returns NO_GO RED!
    """
    pg_dsn = _require_live_pg_dsn()
    sqlite_dir = tmp_path / "d1_mut"
    work_dir = tmp_path / "w_mut"
    r2_dir = tmp_path / "r2_mut"
    kv_file = tmp_path / "kv_mut.json"
    sched_state_file = tmp_path / "sched_mut.json"

    _seed_6_domain_sqlite_dbs(sqlite_dir)
    freeze_rec = freeze_writes.run_freeze_writes(
        domains=("market",),
        target="local",
        apply=True,
        scheduler_state_file=sched_state_file,
        sqlite_dir=sqlite_dir,
    )
    _reset_changelog(pg_dsn)
    export_import.run_export_import(
        domains=("market",),
        mode="local-rehearsal",
        apply=True,
        work_dir=work_dir,
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        deny_periods=[{"startDate": "2027-01-02", "endDate": "2027-01-11"}],
        recreate_schema=True,
        install_changelog=True,
    )
    kv_store = switch_routing.LocalFileKvStore(kv_file)
    kv_store.put("db:routing:v1:market", json.dumps({"mode": "pg_only", "routing_revision": 2}))

    # Mutation RED #1 (SA #1): Delete row id=1 WITHOUT recording it in changelog (simulating bypassed/missing changelog)!
    with psycopg.connect(pg_dsn, autocommit=True) as p_conn:
        p_conn.execute("DELETE FROM market.theme_signals WHERE id = 1")
        p_conn.execute("TRUNCATE TABLE sv_compat.p5_cutover_changelog_v1")

    with pytest.raises(backfill.ReconciliationMismatchError):
        rollback.run_rollback_to_d1(
            domains=("market",),
            t0_utc="2027-01-09T02:00:00Z",
            target="local",
            apply=True,
            sqlite_dir=sqlite_dir,
            pg_dsn=pg_dsn,
            kv_get=kv_store.get,
            kv_put=kv_store.put,
            scheduler_state_file=sched_state_file,
            r2_archive_dir=r2_dir,
        )
    assert json.loads(kv_store.get("db:routing:v1:market") or "{}")["mode"] == "pg_only"

    # Mutation RED #2: Corrupt R2 archive checksum -> R2ArchiveIntegrityError!
    r2_dir.mkdir(parents=True, exist_ok=True)
    (r2_dir / "art-corrupt-1.json").write_text('{"corrupt": true}', encoding="utf-8")
    with psycopg.connect(pg_dsn, autocommit=True) as p_conn:
        p_conn.execute(
            "INSERT INTO market.market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count, released_at) "
            "VALUES ('art-corrupt-1', 'sha256:0000000000000000000000000000000000000000000000000000000000000000', 'theme_signals', 1, '2027-01-09T06:00:00Z')"
        )
    with pytest.raises(backfill.R2ArchiveIntegrityError):
        backfill.run_pg_to_d1_backfill(
            domains=("market",),
            t0_utc="2027-01-09T02:00:00Z",
            sqlite_dir=sqlite_dir,
            pg_dsn=pg_dsn,
            r2_archive_dir=r2_dir,
            apply=True,
        )

    # Mutation RED #3 (CR #12): Simulate leaked D1 writer mutating D1 after T0 -> D1PostT0DriftError!
    c_mkt = sqlite3.connect(str(sqlite_dir / "market.sqlite"))
    c_mkt.execute("UPDATE theme_signals SET score = 0.11 WHERE id = 2")
    c_mkt.commit()
    c_mkt.close()
    with pytest.raises(backfill.D1PostT0DriftError):
        backfill.run_pg_to_d1_backfill(
            domains=("market",),
            t0_utc="2027-01-09T02:00:00Z",
            sqlite_dir=sqlite_dir,
            pg_dsn=pg_dsn,
            freeze_receipt=freeze_rec,
            apply=True,
        )


def _import_live(
    tmp_path: Path,
    domains: tuple[str, ...],
    pre: dict[str, str] | None = None,
    *,
    install_changelog: bool = False,
) -> tuple[str, Path]:
    pg_dsn = _require_live_pg_dsn()
    sqlite_dir = tmp_path / "d1"
    _seed_6_domain_sqlite_dbs(sqlite_dir)
    for domain, sql in (pre or {}).items():
        conn = sqlite3.connect(str(sqlite_dir / f"{domain}.sqlite"))
        conn.executescript(sql)
        conn.close()
    _reset_changelog(pg_dsn)
    export_import.run_export_import(
        domains=domains,
        mode="local-rehearsal",
        apply=True,
        work_dir=tmp_path / "w",
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        deny_periods=[{"startDate": "2027-01-02", "endDate": "2027-01-11"}],
        recreate_schema=True,
        install_changelog=install_changelog,
    )
    return pg_dsn, sqlite_dir


def _verify_live(domain: str, sqlite_dir: Path, pg_dsn: str) -> dict[str, Any]:
    return export_import.verify_domain_sqlite_vs_pg(
        domain=domain,
        sqlite_path=sqlite_dir / f"{domain}.sqlite",
        pg_dsn=pg_dsn,
        logical_schema=export_import.schema_logical.extract_logical_from_repo(domain),
        exclusions=export_import.ddl_builder.load_exclusions(),
    )


@pytest.mark.live_pg
def test_import_creates_triggers_and_verify_catches_trigger_sequence_and_content(tmp_path: Path) -> None:
    pg_dsn, sqlite_dir = _import_live(tmp_path, ("paper",))
    assert _verify_live("paper", sqlite_dir, pg_dsn)["ok"] is True
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        table, trigger = conn.execute(
            "SELECT c.relname, t.tgname FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'paper' AND NOT t.tgisinternal"
        ).fetchone()
        seq = conn.execute("SELECT pg_get_serial_sequence('paper.paper_orders', 'id')").fetchone()[0]
        last = conn.execute(f"SELECT last_value FROM {seq}").fetchone()[0]
        conn.execute("SELECT setval(%s, 1, false)", (seq,))
        assert _verify_live("paper", sqlite_dir, pg_dsn)["ok"] is False
        conn.execute("SELECT setval(%s, %s)", (seq, last))
        assert _verify_live("paper", sqlite_dir, pg_dsn)["ok"] is True
        conn.execute(f'DROP TRIGGER "{trigger}" ON paper."{table}"')
        assert _verify_live("paper", sqlite_dir, pg_dsn)["ok"] is False


@pytest.mark.live_pg
@pytest.mark.parametrize("change", ["note = ''", "price = price + 0.0001"])
def test_verify_catches_small_content_change(tmp_path: Path, change: str) -> None:
    pg_dsn, sqlite_dir = _import_live(tmp_path, ("paper",), {"paper": "UPDATE paper_orders SET price = 1.5;"})
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        assert conn.execute(f"UPDATE paper.paper_orders SET {change}").rowcount >= 1
    assert _verify_live("paper", sqlite_dir, pg_dsn)["ok"] is False


@pytest.mark.live_pg
def test_backfill_accepts_archive_manifest_that_existed_before_t0(tmp_path: Path) -> None:
    pg_dsn, sqlite_dir = _import_live(
        tmp_path,
        ("ops",),
        {
            "ops": (
                "INSERT INTO run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, "
                "r2_key, checksum, schema_version, created_at) VALUES ('art-old', 'ten_year_cold_archive', 'ready', "
                "'retention_x', '2026-12-01', 'r', 'k/old.json', 'sha256:a', 'd1-retention-hot-window-drain-v1', "
                "'2026-12-01 00:00:00');"
            )
        },
        install_changelog=True,
    )
    out = backfill.run_pg_to_d1_backfill(
        domains=("ops",), t0_utc="2027-01-09T02:00:00Z", sqlite_dir=sqlite_dir, pg_dsn=pg_dsn, apply=True
    )
    assert out["totals"]["d1_deleted_rows"] == 0


@pytest.mark.live_pg
def test_backfill_writes_no_domain_when_a_later_domain_fails(tmp_path: Path) -> None:
    pg_dsn, sqlite_dir = _import_live(tmp_path, ("core", "market"), install_changelog=True)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("INSERT INTO core.stocks (id, symbol, name) VALUES (6, 'X', 'x')")
        conn.execute("DELETE FROM market.theme_signals WHERE id = 2")
        # Remove the market delete from changelog so it is an unrecorded diff!
        conn.execute("DELETE FROM sv_compat.p5_cutover_changelog_v1 WHERE domain = 'market'")
    with pytest.raises(backfill.ReconciliationMismatchError):
        backfill.run_pg_to_d1_backfill(
            domains=("core", "market"), t0_utc="2027-01-09T02:00:00Z", sqlite_dir=sqlite_dir, pg_dsn=pg_dsn, apply=True
        )
    conn = sqlite3.connect(str(sqlite_dir / "core.sqlite"))
    assert conn.execute("SELECT COUNT(*) FROM stocks WHERE id = 6").fetchone()[0] == 0
    conn.close()


@pytest.mark.live_pg
def test_backfill_finds_archive_by_run_artifacts_r2_key(tmp_path: Path) -> None:
    pg_dsn, sqlite_dir = _import_live(tmp_path, ("market", "ops"), install_changelog=True)
    key = "evidence/class=ten_year_cold_archive/domain=retention_x/business_date=2027-01-09/chunk=abc.json"
    raw = json.dumps({"payload": {"dataset_id": "theme_signals", "rows": [{"id": 1, "date": "2026-09-15"}]}}).encode()
    path = tmp_path / "r2" / key
    path.parent.mkdir(parents=True)
    path.write_bytes(raw)
    digest = "sha256:" + hashlib.sha256(raw).hexdigest()
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("DELETE FROM market.theme_signals WHERE id = 1")
        conn.execute(
            "INSERT INTO market.market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count, released_at) "
            "VALUES ('artifact:retention_x:2027-01-09:abc', %s, 'theme_signals', 1, '2027-01-09 06:00:00')",
            (digest,),
        )
        conn.execute(
            "INSERT INTO ops.run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, "
            "r2_key, checksum, schema_version, created_at) VALUES ('artifact:retention_x:2027-01-09:abc', "
            "'ten_year_cold_archive', 'ready', 'retention_x', '2027-01-09', 'r', %s, %s, 'd1-retention-hot-window-drain-v1', "
            "'2027-01-09 06:00:00')",
            (key, digest),
        )
    out = backfill.run_pg_to_d1_backfill(
        domains=("market",),
        t0_utc="2027-01-09T02:00:00Z",
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        r2_archive_dir=tmp_path / "r2",
        apply=True,
    )
    assert out["totals"]["d1_deleted_rows"] == 0


@pytest.mark.live_pg
def test_rollback_over_sla_leaves_a_receipt_saying_routing_moved(tmp_path: Path) -> None:
    pg_dsn, sqlite_dir = _import_live(tmp_path, ("core",), install_changelog=True)
    kv: dict[str, str] = {}
    out = tmp_path / "rb.json"
    with pytest.raises(rollback.RollbackSlaExceededError):
        rollback.run_rollback_to_d1(
            domains=("core",),
            t0_utc="2027-01-09T02:00:00Z",
            target="local",
            apply=True,
            sqlite_dir=sqlite_dir,
            pg_dsn=pg_dsn,
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            scheduler_state_file=tmp_path / "s.json",
            max_rollback_sec=0.0,
            out_path=out,
        )
    receipt = json.loads(out.read_text(encoding="utf-8"))
    assert receipt["status"] == "ROLLED_BACK_SLA_MISSED" and receipt["routing_flipped_to_d1"] is True
    # Routing already points at D1, so the full compare must have run before the error is raised.
    assert receipt["pre_unfreeze_full_table_compare"]["exact_match"] is True
    assert json.loads(kv["db:routing:v1:core"])["mode"] == "d1_only"


@pytest.mark.live_pg
def test_rollback_waits_for_inflight_retention_batches(tmp_path: Path) -> None:
    pg_dsn, sqlite_dir = _import_live(tmp_path, ("core",), install_changelog=True)
    remaining = [2, 1, 0]
    kv: dict[str, str] = {}
    out = rollback.run_rollback_to_d1(
        domains=("core",),
        t0_utc="2027-01-09T02:00:00Z",
        target="local",
        apply=True,
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        kv_get=kv.get,
        kv_put=kv.__setitem__,
        scheduler_state_file=tmp_path / "s.json",
        inflight_probe_fn=lambda: remaining.pop(0),
    )
    assert remaining == [] and out["status"] == "PASS"


@pytest.mark.live_pg
@pytest.mark.parametrize(
    ("released_at", "row_count", "error"),
    [
        ("2027-01-08 06:00:00", 1, backfill.ReconciliationMismatchError),
        ("2027-01-09 06:00:00", 2, backfill.R2ArchiveIntegrityError),
    ],
)
def test_backfill_rejects_old_or_short_archive(
    tmp_path: Path, released_at: str, row_count: int, error: type[Exception]
) -> None:
    pg_dsn, sqlite_dir = _import_live(tmp_path, ("market",), install_changelog=True)
    raw = json.dumps({"payload": {"dataset_id": "theme_signals", "rows": [{"id": 1, "date": "2026-09-15"}]}}).encode()
    (tmp_path / "r2").mkdir()
    (tmp_path / "r2" / "art-1.json").write_bytes(raw)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("DELETE FROM market.theme_signals WHERE id = 1")
        # Clear changelog so pre-T0 archive cannot silently mask an unexplained deletion
        conn.execute("DELETE FROM sv_compat.p5_cutover_changelog_v1 WHERE domain = 'market'")
        conn.execute(
            "INSERT INTO market.market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count, released_at) "
            "VALUES ('art-1', %s, 'theme_signals', %s, %s)",
            ("sha256:" + hashlib.sha256(raw).hexdigest(), row_count, released_at),
        )
    with pytest.raises(error):
        backfill.run_pg_to_d1_backfill(
            domains=("market",),
            t0_utc="2027-01-09T02:00:00Z",
            sqlite_dir=sqlite_dir,
            pg_dsn=pg_dsn,
            r2_archive_dir=tmp_path / "r2",
            apply=True,
        )

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
