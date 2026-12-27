#!/usr/bin/env python3
"""Card #958 (P5): Full End-to-End 6-Tool Local Rehearsal & Live PG16 Mutation RED Suite.

Runs ALL 6 P5 tools end-to-end across ALL 6 real StockVision cutover domains
(`core -> market -> research -> execution -> ops -> paper`) on isolated local SQLite + live
PostgreSQL 16 (`CLOUDSQL_TEST_PG_DSN`, `LC_COLLATE=C`):

  1. Tool 1 (`p5_freeze_writes.py`): pauses all 10 active retention jobs + write schedulers,
     drains in-flight batches, records T0 & baseline row counts across all 6 domains.
  2. Tool 2 (`p5_export_import.py`): re-captures `ops` & `paper` (plus all 6 domains) from
     current `main`, regenerates PG DDL via `build_pg_ddl.py`, verifies maintenance deny-period
     coverage (`1/9..1/11` & `2/6`), exports & imports all 6 domains in exact SPEC §8 #2 order,
     verifies catalog & data parity, and measures live working set.
  3. Tool 3 (`p5_verify_cutover.py`): runs live table parity (counts + canonical checksums) +
     all 8 SPEC §8 #7 / 母 SPEC no-go gates -> `GO`.
  4. Tool 4 (`p5_switch_routing.py`): sets `db:routing:strict=true` + readback, enforces
     SPEC §8 #3 (`learning` dual-write mirror outbox pinned to D1 + verified writable under PG
     disconnect), and atomically flips all 6 domains to `pg_only` + readback.
  5. Post-T0 PG Workload + `#798` §6 Retention Simulation:
       - Post-T0 INSERTs across all 6 domains + post-T0 UPDATE on existing row
       - 1 post-T0 PG retention DELETE of a pre-T0 `market.theme_signals` row with verified R2
         archive receipt + `released_before_date` floor marker + archive-class `ops.run_artifacts`
         + `ops.data_retention_runs` row
       - 1 R2-pointer-replaced JSON column (`ops.screener_funnel_items.evidence`) while D1 holds
         the original full JSON
       - 1 post-T0-inserted-then-PG-deleted `market.theme_signals` row archived to a second R2 file
  6. Tool 6 (`p5_rollback_to_d1.py`) + Tool 5 (`p5_pg_to_d1_backfill.py`):
       - Stops PG retention & drains, backfills post-T0 PG writes, enforces ALL 8 `#798` §6 rules,
         reconciles `D1-only == PG R2 archive keys` (`diff == 0`), restores the post-T0-deleted
         row from R2 into D1, flips routing back to `d1_only`, verifies `< 1800s` (30 min) SLA,
         and resumes only the 8 D1 retention jobs (keeping `r2-retention-sweep` &
         `orphan-reachability-gc` PAUSED)!
  7. Live Mutation REDs:
       - Unexplained PG missing key (not in R2 archive) -> backfill & rollback ABORT RED!
       - Corrupt R2 archive checksum -> ABORT RED!
       - Live PG cell drift -> `p5_verify_cutover.py` returns `NO_GO` RED!
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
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
import p5_switch_routing as switch_routing  # noqa: E402
import p5_verify_cutover as verify_cutover  # noqa: E402

try:
    import psycopg
except ImportError:  # pragma: no cover
    psycopg = None  # type: ignore[assignment]


def _require_live_pg_dsn() -> str:
    dsn = (os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
    if not dsn:
        pytest.fail("FAIL-CLOSED: CLOUDSQL_TEST_PG_DSN is required for live_pg tests")
    if psycopg is None:
        pytest.fail("FAIL-CLOSED: psycopg is required for live_pg tests")
    pg_loader.assert_safe_test_dsn(dsn)
    return dsn


def _seed_6_domain_sqlite_dbs(sqlite_dir: Path) -> dict[str, Any]:
    """Create all 6 cutover domain SQLite DBs from real worker/domain-schemas/*.sql and seed pre-T0 rows."""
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
                # Row 1: pre-T0 old row that PG retention will delete after T0 (must STAY in D1!)
                conn.execute(
                    "INSERT INTO theme_signals (id, date, concept, source, score, sentiment_avg, evidence_count, generated_at, created_at) "
                    "VALUES (1, '2026-09-15', 'AI_SERVER', 'news', 0.85, 0.5, 4, '2026-09-15T08:00:00Z', '2026-09-15 08:00:00')"
                )
                # Row 2: pre-T0 hot row that stays active and gets updated post-T0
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
                # Row 1: pre-T0 row whose `evidence` JSON will be replaced by an R2 pointer in PG!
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


@pytest.mark.live_pg
def test_p5_full_6_tool_cutover_and_30min_rollback_rehearsal_live(tmp_path: Path) -> None:
    """Full end-to-end 6-domain local rehearsal on live PG16 verifying all 6 tools & all #798 §6 rules."""
    pg_dsn = _require_live_pg_dsn()
    sqlite_dir = tmp_path / "d1_sqlite"
    work_dir = tmp_path / "p5_work"
    r2_dir = tmp_path / "r2_archives"
    kv_file = tmp_path / "kv_store.json"
    sched_state_file = tmp_path / "scheduler_state.json"

    seeded = _seed_6_domain_sqlite_dbs(sqlite_dir)
    full_evidence_json = seeded["full_evidence_json"]

    # Initialize KV store with all 6 domains on d1_only and learning on dual_write_read_d1 (SPEC §8 #3).
    kv_store = switch_routing.LocalFileKvStore(kv_file)
    for dom in common.CUTOVER_DOMAIN_ORDER:
        kv_store.put(f"db:routing:v1:{dom}", json.dumps({"mode": "d1_only", "routing_revision": 1}))
    kv_store.put("db:routing:v1:learning", json.dumps({"mode": "dual_write_read_d1", "routing_revision": 1}))
    kv_store.put("db:routing:strict", "false")

    # ── STEP 1: Tool 1 — Freeze writes & 10 active retention jobs ──────────────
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

    # ── STEP 2: Tool 2 — Recapture ops/paper + 6-domain ordered export/import/verify ──
    deny_periods = [
        {"startDate": "2027-01-02", "endDate": "2027-01-11", "time": "00:00:00"},
        {"startDate": "2027-02-05", "endDate": "2027-02-08", "time": "00:00:00"},
    ]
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
        out_path=tmp_path / "02_export_import_receipt.json",
    )
    assert import_receipt["status"] == "EXPORT_IMPORT_OK"
    assert import_receipt["domains_order"] == list(common.CUTOVER_DOMAIN_ORDER)
    assert import_receipt["schema_refresh"]["stale_ddl_reused"] is False
    assert import_receipt["maintenance_deny_period_check"]["ok"] is True
    assert len(import_receipt["domain_timings"]) == 6
    for dt_entry in import_receipt["domain_timings"]:
        assert dt_entry["verify_ok"] is True
        assert dt_entry["catalog_diff_count"] == 0
        assert dt_entry["data_mismatch_count"] == 0
    assert import_receipt["working_set"]["total_bytes"] > 0

    # ── STEP 3: Tool 3 — Pre-cutover Go/No-Go gate (live SQLite vs PG16 parity) ──
    verify_evidence = {
        "db_routing_scope_missing": 0,
        "registry_missing_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER},
        "w5_e2e_parity_3day": {
            "trading_days": ["2026-12-28", "2026-12-29", "2026-12-30"],
            "unexplained_diffs": 0,
            "unexplained_diffs_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER},
        },
        "rollback_drill_receipt": {
            "status": "PASS",
            "rollback_wall_clock_sec": 12.0,
            "reconciliation_diff_count": 0,
        },
        "prior_trading_day": {"trading_date": "2027-01-08", "failures": 0},
        "premarket_latency": {"projected_finish_tw": "08:36", "deadline_tw": "08:45", "deadline_met": True},
        "db_routing_strict_readback": {"readback_ok": True, "strict_value": "true"},
    }
    verify_receipt = verify_cutover.evaluate_cutover_gates(
        domains=common.CUTOVER_DOMAIN_ORDER,
        evidence=verify_evidence,
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        out_path=tmp_path / "03_verify_cutover_receipt.json",
    )
    assert verify_receipt["verdict"] == "GO"
    assert verify_receipt["gates"]["table_parity"]["diff_count"] == 0

    # ── STEP 4: Tool 4 — Atomic single-owner routing switch to pg_only + SPEC §8 #3 ──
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
    assert switch_receipt["learning_mirror_queue_guard"]["mirror_outbox_pinned_d1"] is True
    assert switch_receipt["learning_mirror_queue_guard"]["durability_probe"]["ok"] is True

    # ── STEP 5: Simulate post-T0 PG writes + #798 §6 retention events on PG16 ──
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

    # Pre-T0 row 1 in market.theme_signals that PG retention deletes after archiving to R2:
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
        r2_dir,
        artifact_id="art-pg-ret-theme-1",
        domain="market",
        table="theme_signals",
        rows=[pre_t0_deleted_row],
    )

    # Post-T0-inserted-then-PG-deleted row (id=99, Rule 5: absent from both D1 and PG, must be restored from R2!):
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
            # 5a. Post-T0 INSERTs across all 6 domains + 1 UPDATE on market.theme_signals id=2
            cur.execute(
                "INSERT INTO core.stocks (id, symbol, name, market, sector, added_at, updated_at) "
                "VALUES (2, '2454', 'MediaTek', 'TWSE', 'IC', '2027-01-09 05:00:00', '2027-01-09 05:00:00')"
            )
            cur.execute(
                "UPDATE market.theme_signals SET score = 0.95 WHERE id = 2"
            )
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
            # Non-archive ops.run_artifacts row (MUST be backfilled to D1!)
            cur.execute(
                "INSERT INTO ops.run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, r2_key, checksum, schema_version, created_at) "
                "VALUES ('art-exec-post-1', 'canonical_execution', 'ready', 'execution', '2027-01-09', 'run-e1', 'exec/post-1.json', 'sha256:exec1', 'exec-v1', '2027-01-09 05:15:00')"
            )

            # 5b. Post-T0 PG retention artifacts (MUST NOT be backfilled to D1 per #798 §6 Rule 3!)
            # Delete pre-T0 row id=1 in market.theme_signals + record PG release receipt + floor marker
            cur.execute("DELETE FROM market.theme_signals WHERE id = 1")
            cur.execute(
                "INSERT INTO market.market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count, released_at) "
                "VALUES (%s, %s, 'theme_signals', 1, %s)",
                ("art-pg-ret-theme-1", r2_sha_1, post_t0_ts),
            )
            # Also record receipt for post-T0-inserted-then-PG-deleted row id=99 (Rule 5)
            cur.execute(
                "INSERT INTO market.market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count, released_at) "
                "VALUES (%s, %s, 'theme_signals', 1, %s)",
                ("art-pg-ret-theme-postt0-99", r2_sha_2, post_t0_ts),
            )
            # Released-date floor marker in market_retention_releases_v1 (MUST NOT be backfilled!)
            cur.execute(
                "INSERT INTO market.market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count, released_at) "
                "VALUES ('released-floor:theme_signals:2026-10-01', %s, 'theme_signals:released_floor', 1, %s)",
                (r2_sha_1, post_t0_ts),
            )
            # Archive-class ops.run_artifacts row + ops.data_retention_runs row (MUST NOT be backfilled!)
            cur.execute(
                "INSERT INTO ops.run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, r2_key, checksum, schema_version, created_at) "
                "VALUES ('art-pg-ret-theme-1', 'ten_year_cold_archive', 'ready', 'retention_hot_window_v1_theme_signals', '2027-01-09', 'ret-1', 'retention/theme-1.json', %s, 'd1-retention-hot-window-drain-v1', '2027-01-09 06:00:00')",
                (r2_sha_1,),
            )
            cur.execute(
                "INSERT INTO ops.data_retention_runs (run_id, policy_id, business_date, status, deleted_rows, completed_at) "
                "VALUES ('pg-ret-run-1', 'hot_window_v1', '2027-01-09', 'success', 1, '2027-01-09 06:00:00')"
            )

            # 5c. Replace ops.screener_funnel_items.evidence in PG with an R2 pointer (D1 MUST keep original full JSON!)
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

    # ── STEP 6: Tool 6 + Tool 5 — Execute <= 30-Min Rollback PG -> D1 ────────
    rb_receipt = rollback.run_rollback_to_d1(
        domains=common.CUTOVER_DOMAIN_ORDER,
        t0_utc=t0_utc,
        target="local",
        apply=True,
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        kv_get=kv_store.get,
        kv_put=kv_store.put,
        scheduler_state_file=sched_state_file,
        r2_archive_dir=r2_dir,
        resume_d1_retention=True,
        out_path=tmp_path / "05_rollback_receipt.json",
    )

    assert rb_receipt["status"] == "PASS"
    assert rb_receipt["reconciliation_diff_count"] == 0
    assert rb_receipt["sla_met"] is True
    assert rb_receipt["rollback_wall_clock_sec"] < 1800.0
    assert rb_receipt["pg_retention_disabled"] is True
    assert rb_receipt["hold_paused_verified"] is True
    assert rb_receipt["backfill_totals"]["d1_deleted_rows"] == 0
    assert rb_receipt["backfill_totals"]["preserved_r2_json_columns"] == 1
    assert rb_receipt["backfill_totals"]["restored_from_r2_rows"] == 1
    assert rb_receipt["backfill_totals"]["r2_files_deleted"] == 0
    assert rb_receipt["backfill_totals"]["r2_idempotent_rearchive_ok"] is True
    assert len(rb_receipt["resumed_d1_retention_jobs"]) == 8

    # Verify all 6 domains flipped back to d1_only in KV store.
    for dom in common.CUTOVER_DOMAIN_ORDER:
        val = json.loads(kv_store.get(f"db:routing:v1:{dom}") or "{}")
        assert val["mode"] == "d1_only"

    # Verify scheduler state: 8 resumable D1 retention jobs ENABLED, 2 R2-delete jobs & 8 dormant PAUSED.
    st_post_rb = json.loads(sched_state_file.read_text(encoding="utf-8"))
    assert st_post_rb["pg_retention_enabled"] is False
    for j in common.RESUMABLE_RETENTION_JOBS_8:
        assert st_post_rb["jobs"][j] == "ENABLED"
    for j in common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS:
        assert st_post_rb["jobs"][j] == "PAUSED"
    for j in common.DORMANT_RETENTION_JOBS_8:
        assert st_post_rb["jobs"][j] == "PAUSED"

    # Verify D1 SQLite contents across all 6 domains!
    # 1. core: post-T0 stock '2454' backfilled
    c_core = sqlite3.connect(str(sqlite_dir / "core.sqlite"))
    assert c_core.execute("SELECT symbol FROM stocks ORDER BY id").fetchall() == [("2330",), ("2454",)]
    c_core.close()

    # 2. market: pre-T0 row 1 STILL INTACT (NOT deleted!), row 2 updated to 0.95, post-T0 row 3 backfilled,
    #            post-T0-written-then-deleted row 99 RESTORED from R2, AND 0 post-T0 retention receipts/floors!
    c_mkt = sqlite3.connect(str(sqlite_dir / "market.sqlite"))
    mkt_rows = c_mkt.execute("SELECT id, concept, score FROM theme_signals ORDER BY id").fetchall()
    assert mkt_rows == [
        (1, "AI_SERVER", 0.85),        # Pre-T0 deleted by PG retention -> STILL INTACT in D1!
        (2, "FOUNDRY", 0.95),          # Post-T0 PG UPDATE -> backfilled!
        (3, "EDGE_AI", 0.88),          # Post-T0 PG INSERT -> backfilled!
        (99, "OPTICS_BACKFILL", 0.91), # Post-T0 written then PG deleted -> RESTORED from R2!
    ]
    assert c_mkt.execute("SELECT COUNT(*) FROM market_retention_releases_v1").fetchone()[0] == 0
    c_mkt.close()

    # 3. research, execution, paper: post-T0 inserts backfilled
    c_res = sqlite3.connect(str(sqlite_dir / "research.sqlite"))
    assert c_res.execute("SELECT run_id FROM analysis_runs ORDER BY run_id").fetchall() == [
        ("run-post-1",),
        ("run-pre-1",),
    ]
    c_res.close()

    c_exe = sqlite3.connect(str(sqlite_dir / "execution.sqlite"))
    assert c_exe.execute("SELECT id, symbol FROM risk_audit_log ORDER BY id").fetchall() == [
        (1, "2330"),
        (2, "2454"),
    ]
    c_exe.close()

    c_pap = sqlite3.connect(str(sqlite_dir / "paper.sqlite"))
    assert c_pap.execute("SELECT id, symbol FROM paper_orders ORDER BY id").fetchall() == [
        (1, "2330"),
        (2, "2454"),
    ]
    c_pap.close()

    # 4. ops: R2-replaced JSON column STILL holds full original JSON in D1!
    #         Non-archive run_artifact backfilled; archive-class run_artifact & data_retention_runs NOT backfilled!
    c_ops = sqlite3.connect(str(sqlite_dir / "ops.sqlite"))
    ev_after = c_ops.execute("SELECT evidence FROM screener_funnel_items WHERE id = 1").fetchone()[0]
    assert ev_after == full_evidence_json
    assert common.is_r2_json_pointer(ev_after) is False
    art_ids = [r[0] for r in c_ops.execute("SELECT artifact_id FROM run_artifacts ORDER BY artifact_id").fetchall()]
    assert art_ids == ["art-exec-post-1"]
    assert c_ops.execute("SELECT COUNT(*) FROM data_retention_runs").fetchone()[0] == 0
    c_ops.close()

    # 5. PG-era R2 archive files STILL EXIST untouched on disk (#798 §6 Rule 6)!
    assert r2_path_1.is_file()
    assert r2_path_2.is_file()


@pytest.mark.live_pg
def test_p5_live_mutation_reds_unexplained_missing_key_and_corrupt_r2_and_verify_drift(tmp_path: Path) -> None:
    """Live PG16 Mutation REDs:
    1. Unexplained missing key in PG (not in R2 archive) -> backfill & rollback MUST abort RED!
    2. Corrupt R2 archive checksum -> backfill MUST abort RED!
    3. Live PG data drift -> p5_verify_cutover.py Gate 1 MUST return NO_GO RED!
    """
    pg_dsn = _require_live_pg_dsn()
    sqlite_dir = tmp_path / "d1_sqlite"
    work_dir = tmp_path / "p5_work"
    r2_dir = tmp_path / "r2_archives"
    kv_file = tmp_path / "kv_store.json"
    sched_state_file = tmp_path / "scheduler_state.json"

    _seed_6_domain_sqlite_dbs(sqlite_dir)
    kv_store = switch_routing.LocalFileKvStore(kv_file)
    kv_store.put("db:routing:v1:market", json.dumps({"mode": "pg_only", "routing_revision": 2}))

    deny_periods = [
        {"startDate": "2027-01-02", "endDate": "2027-01-11", "time": "00:00:00"},
        {"startDate": "2027-02-05", "endDate": "2027-02-08", "time": "00:00:00"},
    ]
    export_import.run_export_import(
        domains=("market",),
        mode="local-rehearsal",
        apply=True,
        work_dir=work_dir,
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        deny_periods=deny_periods,
        recreate_schema=True,
    )

    # Mutation RED #1: Delete row id=1 from PG market.theme_signals WITHOUT any R2 archive receipt!
    with psycopg.connect(pg_dsn) as p_conn:
        with p_conn.cursor() as cur:
            cur.execute("DELETE FROM market.theme_signals WHERE id = 1")
        p_conn.commit()

    # Live Gate 1 in p5_verify_cutover.py MUST catch the drift and return NO_GO!
    ev = {
        "db_routing_scope_missing": 0,
        "registry_missing_by_domain": {"market": 0},
        "w5_e2e_parity_3day": {"trading_days": ["2026-12-28", "2026-12-29", "2026-12-30"], "unexplained_diffs": 0},
        "rollback_drill_receipt": {"status": "PASS", "rollback_wall_clock_sec": 10.0, "reconciliation_diff_count": 0},
        "prior_trading_day": {"trading_date": "2027-01-08", "failures": 0},
        "premarket_latency": {"projected_finish_tw": "08:30", "deadline_tw": "08:45", "deadline_met": True},
        "db_routing_strict_readback": {"readback_ok": True, "strict_value": "true"},
    }
    ver_drift = verify_cutover.evaluate_cutover_gates(
        domains=("market",),
        evidence=ev,
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
    )
    assert ver_drift["verdict"] == "NO_GO"
    assert "table_parity" in ver_drift["failing_gates"]

    # Backfill & rollback MUST ABORT RED on unexplained missing key (potential data loss) and NOT flip KV!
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
    # KV MUST still be pg_only (routing flip was blocked by failed reconciliation!).
    assert json.loads(kv_store.get("db:routing:v1:market") or "{}")["mode"] == "pg_only"

    # Mutation RED #2: Add PG receipt pointing to a corrupted R2 archive file -> MUST abort RED!
    corrupt_path = r2_dir / "art-corrupt-1.json"
    r2_dir.mkdir(parents=True, exist_ok=True)
    corrupt_path.write_text('{"corrupt": true}', encoding="utf-8")
    with psycopg.connect(pg_dsn) as p_conn:
        with p_conn.cursor() as cur:
            cur.execute(
                "INSERT INTO market.market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count, released_at) "
                "VALUES ('art-corrupt-1', 'sha256:0000000000000000000000000000000000000000000000000000000000000000', 'theme_signals', 1, '2027-01-09T06:00:00Z')"
            )
        p_conn.commit()

    with pytest.raises(backfill.R2ArchiveIntegrityError):
        backfill.run_pg_to_d1_backfill(
            domains=("market",),
            t0_utc="2027-01-09T02:00:00Z",
            sqlite_dir=sqlite_dir,
            pg_dsn=pg_dsn,
            r2_archive_dir=r2_dir,
            apply=True,
        )
