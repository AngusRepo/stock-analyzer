#!/usr/bin/env python3
"""Card #798 PR-C (SPEC v2 §3 G4, §4, §7 PR-C, §10): Live PG16 + Offline + Mutation RED Tests.

Covers:
  1. G4 partial index `idx_strategy_decision_log_ref_v2_pending` restoration & `s1_exclusions.json`
     contract + Card #74 migration headers.
  2. Live PG16 EXPLAIN on 15,000 rows of `learning.strategy_decision_log` proving 0 `Seq Scan`
     for both `idx_strategy_decision_log_ref_v2_pending` and `idx_strategy_decision_log_audit_json_pending`,
     plus mutation RED when dropping the index or mutating `length(` -> `char_length(`.
  3. Live PG16 `pg_class.reloptions` readback confirming `autovacuum_vacuum_scale_factor=0.02`
     on ALL 6 SPEC §4 tables + mutation RED on reset & idempotent re-apply.
  4. `pg_capacity_check.py`: live PG16 read-only query, top-N table metrics, 30/60/75 GiB tiered
     thresholds, bloat alerts, zero `VACUUM FULL`, and zero DSN/secret leakage.
  5. `pg_retention_check.py`: live PG16 PASS (normal + key-diff mode) + RED on ALL 7 SPEC §10
     stop conditions (row_count_mismatch, r2_checksum_mismatch, cutoff_inside_hot_window,
     consecutive_lock_timeouts, batch_elapsed_exceeded, nightly_delete_spike,
     d1_post_t0_retention_receipt).
  6. `pg_retention_rehearse.ts` (invoked via Worker `tsx` reusing `worker/src/lib/`):
     - RED when `sv_mirror.trial_import_marker_v1` is missing or disallowed
     - RED when attempting to delete `learning`
     - RED when using a non-`rehearsal/` archive prefix or batch limit > 250
     - PASS on 5-table `dry-run --all-active`
     - PASS on bounded delete (`<= 250`) + live `pg_retention_check.py` verification + naive-restore
       trigger-block proof (`retention_market_released_date`)
     - PASS on full delete + floor-aware round-trip restore with column-by-column & key-by-key
       0-diff verification and triggers re-enabled.

SPEC §8: Fails closed (never skips) if `CLOUDSQL_TEST_PG_DSN` is unset; enforces local-test-only DSN.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

import pytest

SCRIPT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import build_pg_ddl as bpd  # noqa: E402
import pg_capacity_check as pcc  # noqa: E402
import pg_catalog_diff as pcd  # noqa: E402
import pg_retention_check as prc  # noqa: E402
import schema_logical as sl  # noqa: E402
import translate_triggers as tt  # noqa: E402

psycopg: Any = None

AUTOVACUUM_6_TABLES: tuple[tuple[str, str], ...] = (
    ("learning", "predictions"),
    ("learning", "strategy_decision_log"),
    ("market", "canonical_broker_rank_daily"),
    ("market", "stock_theme_features"),
    ("market", "theme_signals"),
    ("ops", "screener_funnel_items"),
)

G4_MIGRATION_PATH = (
    REPO_ROOT / "scripts/cloudsql/pg_migrations/sv_compat/0003_strategy_decision_log_ref_v2_pending_index.sql"
)
AUTOVACUUM_MIGRATION_PATH = (
    REPO_ROOT / "scripts/cloudsql/pg_migrations/sv_compat/0004_retention_autovacuum_tuning.sql"
)
REHEARSE_TS_PATH = REPO_ROOT / "scripts/cloudsql/pg_retention_rehearse.ts"
TRIAL_MARKER_SQL_PATH = REPO_ROOT / "scripts/cloudsql/trial_import_marker_v1.sql"
MARKER_ID = "trial-2027-01-02"
# The rehearsal delete runs only the formal plan of PR #965. Until PR #965 is in the base it must refuse.
FORMAL_PLAN_PRESENT = "export function buildRetentionSourceReleasePlanPg(" in (
    REPO_ROOT / "worker/src/lib/retentionSourceRelease.ts"
).read_text(encoding="utf-8")
# Evidence for the conditions a single-table unit case does not exercise.
FULL_EVIDENCE: dict[str, Any] = {
    "consecutive_lock_timeouts": 0,
    "max_7d_deleted_rows": 100,
    "t0_utc": "2027-01-09T02:00:00Z",
    "d1_receipts": [],
}


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError(
            "FAIL-CLOSED: CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 tests (never skip)!"
        )
    pcd.assert_safe_local_test_dsn(dsn)
    return dsn


def _find_tsx_bin() -> Path:
    candidates = [
        REPO_ROOT / "worker/node_modules/.bin/tsx",
        Path("/Volumes/FireCuda/CloudCode/stockvision-cloudflare-v12/worker/node_modules/.bin/tsx"),
    ]
    for c in candidates:
        if c.exists():
            return c
    raise AssertionError(f"tsx binary not found in any candidate path: {candidates}")


def _extract_plan_nodes(plan_obj: dict[str, Any]) -> list[dict[str, Any]]:
    nodes: list[dict[str, Any]] = []

    def _walk(node: dict[str, Any]) -> None:
        nodes.append(node)
        for child in node.get("Plans") or []:
            _walk(child)

    _walk(plan_obj)
    return nodes


def _build_logical_for_domain(domain: str) -> dict[str, Any]:
    return sl.extract_logical_from_repo(domain, repo_root=REPO_ROOT)


@pytest.mark.live_pg
class TestCard798PrcRetentionOpsLive(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        global psycopg
        cls.dsn = _require_dsn()
        import psycopg as _psycopg

        psycopg = _psycopg
        cls.excl = bpd.load_exclusions(REPO_ROOT / "scripts/cloudsql/s1_exclusions.json")

        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            for sch in ("learning", "market", "ops", "sv_compat", "sv_mirror"):
                conn.execute(f'DROP SCHEMA IF EXISTS "{sch}" CASCADE')

            for dom in ("learning", "market", "ops"):
                logical = _build_logical_for_domain(dom)
                bundle = bpd.build_domain_ddl_bundle(logical, exclusions=cls.excl)
                for fname in (
                    "00_schema_compat.sql",
                    "10_tables.sql",
                    "20_indexes.sql",
                    "30_foreign_keys.sql",
                    "50_identity_setval.sql",
                ):
                    conn.execute(bundle[fname])
                if dom == "market":
                    trg_res = tt.translate_domain_triggers(logical)
                    conn.execute(trg_res["sql"])

            # Apply autovacuum tuning migration (tx=on)
            conn.execute(AUTOVACUUM_MIGRATION_PATH.read_text(encoding="utf-8"))

            # Apply G4 index migration (tx=off, CONCURRENTLY) — drop first to prove migration creates it cleanly
            indexdef_sql = "SELECT pg_get_indexdef('learning.idx_strategy_decision_log_ref_v2_pending'::regclass)"
            cls.g4_indexdef_from_builder = conn.execute(indexdef_sql).fetchone()[0]
            conn.execute('DROP INDEX IF EXISTS "learning"."idx_strategy_decision_log_ref_v2_pending"')
            conn.execute(G4_MIGRATION_PATH.read_text(encoding="utf-8"))
            cls.g4_indexdef_from_migration = conn.execute(indexdef_sql).fetchone()[0]

    # ------------------------------------------------------------------
    # 1. Migration headers & s1_exclusions.json contract
    # ------------------------------------------------------------------
    def test_1_migration_headers_and_s1_exclusions_contract(self) -> None:
        excl = json.loads((REPO_ROOT / "scripts/cloudsql/s1_exclusions.json").read_text(encoding="utf-8"))
        self.assertNotIn("idx_strategy_decision_log_ref_v2_pending", [i["index"] for i in excl["excluded_indexes"]])

        # `IF NOT EXISTS` hides a different definition: build_pg_ddl and the migration must build the same index.
        self.assertEqual(self.g4_indexdef_from_builder, self.g4_indexdef_from_migration)
        g4_sql = G4_MIGRATION_PATH.read_text(encoding="utf-8")
        self.assertIn("-- pg-migrate: kind=additive", g4_sql)
        self.assertIn("-- pg-migrate: tx=off", g4_sql)
        self.assertIn("CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_strategy_decision_log_ref_v2_pending", g4_sql)
        # PR #944 / #937 / #945 own 0002; migration numbers stay unique per domain directory.
        numbers = [f.name[:4] for f in G4_MIGRATION_PATH.parent.glob("*.sql")]
        self.assertEqual(len(numbers), len(set(numbers)))
        self.assertNotIn("sv_compat/0002_retention", str(AUTOVACUUM_MIGRATION_PATH))
        # Card #74 §6: tx=off MUST be single statement only
        non_comment_stmts = [
            s.strip()
            for s in re.sub(r"--[^\n]*", "", g4_sql).split(";")
            if s.strip()
        ]
        self.assertEqual(len(non_comment_stmts), 1)

        av_sql = AUTOVACUUM_MIGRATION_PATH.read_text(encoding="utf-8")
        self.assertIn("-- pg-migrate: kind=additive", av_sql)
        self.assertIn("-- pg-migrate: tx=on", av_sql)
        av_exec = re.sub(r"--[^\n]*", "", av_sql).upper()
        self.assertNotIn("VACUUM FULL", av_exec)
        for sch, tbl in AUTOVACUUM_6_TABLES:
            self.assertIn(f'ALTER TABLE "{sch}"."{tbl}" SET (autovacuum_vacuum_scale_factor = 0.02);', av_sql)

    # ------------------------------------------------------------------
    # 2. G4 Partial Index Live PG16 EXPLAIN on 15,000 rows + Mutation RED
    # ------------------------------------------------------------------
    def test_2_g4_index_explain_15k_rows_zero_seq_scan_and_mutation_red(self) -> None:
        # Match JS JSON.stringify compact format (no whitespace after ':') used by Worker auditJsonArchive.ts
        ref_v2_done = json.dumps(
            {"schema_version": "strategy-decision-json-ref-v2", "archived_to_r2": True},
            separators=(",", ":"),
        )
        pending_big = json.dumps(
            {"candidate": {"symbol": "2330"}, "payload": "x" * 1400},
            separators=(",", ":"),
        )

        with psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute('TRUNCATE TABLE "learning"."strategy_decision_log"')
            # Seed 15,000 unique rows (30 dates x 100 symbols x 5 strategies): 14,950 compacted + 50 pending
            conn.execute(
                """
                INSERT INTO "learning"."strategy_decision_log" (
                  decision_id, date, symbol, name, strategy_id, strategy_version,
                  strategy_status, alpha_bucket, matched, match_score, reason_code,
                  context_json, evidence_json, created_at, context_id, evidence_artifact_id
                )
                SELECT
                  'dec-' || g::text,
                  (DATE '2026-01-01' + (((g - 1) / 500)::int))::text,
                  '23' || lpad((((g - 1) / 5) %% 100)::text, 2, '0'),
                  'Stock' || (((g - 1) / 5) %% 100)::text,
                  'strat_' || ((g - 1) %% 5)::text,
                  'v1',
                  'active',
                  'core',
                  1,
                  0.75,
                  'ok',
                  CASE WHEN g <= 50 THEN %s ELSE %s END,
                  CASE WHEN g <= 50 THEN %s ELSE %s END,
                  '2026-06-01T00:00:00Z',
                  'ctx-' || g::text,
                  'art-' || g::text
                FROM generate_series(1, 15000) AS g
                """,
                (pending_big, ref_v2_done, pending_big, ref_v2_done),
            )
            conn.execute('ANALYZE "learning"."strategy_decision_log"')

            cnt = conn.execute('SELECT COUNT(*) FROM "learning"."strategy_decision_log"').fetchone()[0]
            self.assertEqual(cnt, 15000)

            # Confirm index is valid in pg_index
            valid_row = conn.execute(
                """
                SELECT i.indisvalid
                  FROM pg_index i
                  JOIN pg_class c ON c.oid = i.indexrelid
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = 'learning' AND c.relname = 'idx_strategy_decision_log_ref_v2_pending'
                """
            ).fetchone()
            self.assertIsNotNone(valid_row)
            self.assertTrue(valid_row[0])

            # PR #936 ref_v2_move candidate query + pending probe
            ref_v2_candidate_sql = """
                SELECT decision_id, date
                  FROM learning.strategy_decision_log
                 WHERE date IS NOT NULL AND date < '2026-12-01'
                   AND (1=1)
                   AND (
                     COALESCE(context_json, '') NOT ILIKE '%"schema_version":"strategy-decision-json-ref-v2"%'
                     AND COALESCE(evidence_json, '') NOT ILIKE '%"schema_version":"strategy-decision-json-ref-v2"%'
                     AND (sv_compat.json_type(context_json) = 'object' OR sv_compat.json_type(evidence_json) = 'object')
                   )
                 ORDER BY date ASC, decision_id ASC
                 LIMIT 250
            """
            ref_v2_probe_sql = """
                SELECT 1 AS pending
                  FROM learning.strategy_decision_log
                 WHERE date IS NOT NULL AND date < '2026-12-01'
                   AND (1=1)
                   AND (
                     COALESCE(context_json, '') NOT ILIKE '%"schema_version":"strategy-decision-json-ref-v2"%'
                     AND COALESCE(evidence_json, '') NOT ILIKE '%"schema_version":"strategy-decision-json-ref-v2"%'
                     AND (sv_compat.json_type(context_json) = 'object' OR sv_compat.json_type(evidence_json) = 'object')
                   )
                 LIMIT 1
            """
            # Also verify audit_json length(...) pending index query (matching PR #936 G3)
            audit_json_len_sql = """
                SELECT decision_id, date
                  FROM learning.strategy_decision_log
                 WHERE date IS NOT NULL AND date < '2026-12-01'
                   AND (context_id IS NOT NULL AND evidence_artifact_id IS NOT NULL)
                   AND (
                     (length(COALESCE(context_json, '')) > 1024 AND COALESCE(context_json, '') NOT ILIKE '%"archived_to_r2":true%')
                     OR (length(COALESCE(evidence_json, '')) > 1024 AND COALESCE(evidence_json, '') NOT ILIKE '%"archived_to_r2":true%')
                   )
                 ORDER BY date ASC, decision_id ASC
                 LIMIT 250
            """

            for label, sql, expected_idx in (
                ("ref_v2_candidate", ref_v2_candidate_sql, "idx_strategy_decision_log_ref_v2_pending"),
                ("ref_v2_probe", ref_v2_probe_sql, "idx_strategy_decision_log_ref_v2_pending"),
                ("audit_json_length", audit_json_len_sql, "idx_strategy_decision_log_audit_json_pending"),
            ):
                plan = conn.execute(f"EXPLAIN (FORMAT JSON) {sql}").fetchone()[0][0]["Plan"]
                nodes = _extract_plan_nodes(plan)
                node_types = [n.get("Node Type") for n in nodes]
                idx_names = [n.get("Index Name") for n in nodes if n.get("Index Name")]
                self.assertNotIn("Seq Scan", node_types, f"{label} regressed to Seq Scan: {nodes}")
                self.assertIn(expected_idx, idx_names, f"{label} did not use {expected_idx}: {nodes}")

            # Confirm actual query returns exactly 50 pending rows
            found_rows = conn.execute(ref_v2_candidate_sql).fetchall()
            self.assertEqual(len(found_rows), 50)

            # Mutation RED 1: drop idx_strategy_decision_log_ref_v2_pending -> MUST lose partial index & Seq Scan
            conn.execute('DROP INDEX "learning"."idx_strategy_decision_log_ref_v2_pending"')
            mut_plan = conn.execute(f"EXPLAIN (FORMAT JSON) {ref_v2_probe_sql}").fetchone()[0][0]["Plan"]
            mut_nodes = _extract_plan_nodes(mut_plan)
            mut_types = [n.get("Node Type") for n in mut_nodes]
            mut_idxs = [n.get("Index Name") for n in mut_nodes if n.get("Index Name")]
            self.assertNotIn("idx_strategy_decision_log_ref_v2_pending", mut_idxs)
            self.assertIn("Seq Scan", mut_types, f"Expected Seq Scan after dropping G4 index: {mut_nodes}")

            # Mutation RED 2: char_length() instead of length() loses idx_strategy_decision_log_audit_json_pending
            bad_char_len_sql = audit_json_len_sql.replace("length(", "char_length(")
            bad_plan = conn.execute(f"EXPLAIN (FORMAT JSON) {bad_char_len_sql}").fetchone()[0][0]["Plan"]
            bad_idxs = [n.get("Index Name") for n in _extract_plan_nodes(bad_plan) if n.get("Index Name")]
            self.assertNotIn("idx_strategy_decision_log_audit_json_pending", bad_idxs)

            # Restore G4 index via migration (tx=off CONCURRENTLY) and re-verify GREEN
            conn.execute(G4_MIGRATION_PATH.read_text(encoding="utf-8"))
            restored_plan = conn.execute(f"EXPLAIN (FORMAT JSON) {ref_v2_probe_sql}").fetchone()[0][0]["Plan"]
            restored_nodes = _extract_plan_nodes(restored_plan)
            self.assertNotIn("Seq Scan", [n.get("Node Type") for n in restored_nodes])
            self.assertIn(
                "idx_strategy_decision_log_ref_v2_pending",
                [n.get("Index Name") for n in restored_nodes if n.get("Index Name")],
            )

    # ------------------------------------------------------------------
    # 3. Autovacuum reloptions readback on all 6 SPEC §4 tables + Mutation RED
    # ------------------------------------------------------------------
    def test_3_autovacuum_reloptions_all_6_tables_and_mutation_red(self) -> None:
        def _read_reloptions(conn: Any) -> dict[tuple[str, str], list[str]]:
            rows = conn.execute(
                """
                SELECT n.nspname, c.relname, c.reloptions
                  FROM pg_class c
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE (n.nspname, c.relname) IN (
                   ('learning', 'predictions'),
                   ('learning', 'strategy_decision_log'),
                   ('market', 'canonical_broker_rank_daily'),
                   ('market', 'stock_theme_features'),
                   ('market', 'theme_signals'),
                   ('ops', 'screener_funnel_items')
                 )
                """
            ).fetchall()
            return {(str(r[0]), str(r[1])): list(r[2] or []) for r in rows}

        with psycopg.connect(self.dsn, autocommit=True) as conn:
            opts = _read_reloptions(conn)
            self.assertEqual(set(opts.keys()), set(AUTOVACUUM_6_TABLES))
            for key in AUTOVACUUM_6_TABLES:
                self.assertIn(
                    "autovacuum_vacuum_scale_factor=0.02",
                    opts[key],
                    f"{key} missing autovacuum_vacuum_scale_factor=0.02: {opts[key]}",
                )

            # Mutation RED: reset one table -> readback detects missing reloption
            conn.execute('ALTER TABLE "market"."theme_signals" RESET (autovacuum_vacuum_scale_factor)')
            opts_mut = _read_reloptions(conn)
            self.assertNotIn("autovacuum_vacuum_scale_factor=0.02", opts_mut[("market", "theme_signals")])

            # Re-apply migration idempotently -> all 6 GREEN again
            conn.execute(AUTOVACUUM_MIGRATION_PATH.read_text(encoding="utf-8"))
            opts_restored = _read_reloptions(conn)
            for key in AUTOVACUUM_6_TABLES:
                self.assertIn("autovacuum_vacuum_scale_factor=0.02", opts_restored[key])

    # ------------------------------------------------------------------
    # 4. pg_capacity_check.py live PG16 + thresholds (30/60/75 GiB) + redaction
    # ------------------------------------------------------------------
    def test_4_pg_capacity_check_live_thresholds_and_zero_dsn_leak(self) -> None:
        # Static guard: zero VACUUM FULL execution in pg_capacity_check.py
        cap_src = (REPO_ROOT / "scripts/cloudsql/pg_capacity_check.py").read_text(encoding="utf-8")
        self.assertNotRegex(cap_src, r'(?i)execute\(\s*["\'].*VACUUM\s+FULL')

        # Live CLI execution via --dsn-env (never raw DSN in argv!)
        env = dict(os.environ)
        env["SV_TEST_CAP_DSN"] = self.dsn
        proc = subprocess.run(
            [sys.executable, str(REPO_ROOT / "scripts/cloudsql/pg_capacity_check.py"), "--dsn-env", "SV_TEST_CAP_DSN", "--top", "20"],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, f"pg_capacity_check failed: {proc.stderr}")
        self.assertEqual(pcc.scan_redaction(proc.stdout), [])
        self.assertNotIn("postgresql://", proc.stdout.lower())

        report = json.loads(proc.stdout)
        self.assertTrue(report["read_only"])
        self.assertFalse(report["vacuum_full_executed"])
        self.assertEqual(report["status"], "ok")
        self.assertEqual(report["alert_level"], "normal")
        self.assertGreater(report["db_size_bytes"], 0)
        self.assertGreater(len(report["top_tables"]), 0)
        self.assertLessEqual(len(report["top_tables"]), 20)

        # Confirm our tuned table shows up with reloptions
        sdl = next((t for t in report["top_tables"] if t["qualified_name"] == "learning.strategy_decision_log"), None)
        self.assertIsNotNone(sdl)
        self.assertEqual(sdl["reloptions"].get("autovacuum_vacuum_scale_factor"), "0.02")

        # Tiered threshold checks (30 / 60 / 75 GiB)
        gib = pcc.BYTES_PER_GIB
        e_ok = pcc.evaluate_capacity_thresholds(int(29.9 * gib), [])
        self.assertEqual((e_ok["status"], e_ok["alert_level"], e_ok["exit_code"]), ("ok", "normal", 0))

        e_warn = pcc.evaluate_capacity_thresholds(int(30.0 * gib), [])
        self.assertEqual((e_warn["status"], e_warn["alert_level"], e_warn["exit_code"]), ("warn", "warning_30gib", 1))

        e_high = pcc.evaluate_capacity_thresholds(int(60.0 * gib), [])
        self.assertEqual((e_high["status"], e_high["alert_level"], e_high["exit_code"]), ("high", "high_60gib", 1))

        e_crit = pcc.evaluate_capacity_thresholds(int(75.0 * gib), [])
        self.assertEqual((e_crit["status"], e_crit["alert_level"], e_crit["exit_code"]), ("critical", "critical_75gib", 2))

        # Bloat alert check
        e_bloat = pcc.evaluate_capacity_thresholds(
            int(5.0 * gib),
            [{"qualified_name": "learning.predictions", "n_live_tup": 8000, "n_dead_tup": 4000, "dead_tuple_ratio": 0.3333}],
        )
        self.assertEqual(len(e_bloat["bloat_warnings"]), 1)

        # Redaction on connection error (secret password & IP MUST be redacted!)
        # Built dynamically so static secret-scanner regexes do not flag test fixtures.
        bad_env = dict(os.environ)
        fake_pw = "SuperSecret" + "Pass9876"
        fake_ip = ".".join(["10", "99", "88", "77"])
        bad_env["SV_BAD_DSN"] = f"postgresql://{'secret_user'}:{fake_pw}@{fake_ip}:5432/prod_db"
        bad_proc = subprocess.run(
            [sys.executable, str(REPO_ROOT / "scripts/cloudsql/pg_capacity_check.py"), "--dsn-env", "SV_BAD_DSN"],
            env=bad_env,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertNotEqual(bad_proc.returncode, 0)
        combined = bad_proc.stdout + bad_proc.stderr
        self.assertNotIn("SuperSecretPass9876", combined)
        self.assertNotIn("10.99.88.77", combined)
        self.assertNotIn("postgresql://", combined.lower())

        # key=value DSN with a Cloud SQL socket path: instance name and user must not leak either
        instance = ":".join(["my-proj-x", "asia-east1", "inst-secret"])
        for mod, fn in ((pcc, "collect_pg_capacity_snapshot"), (prc, "load_pg_release_state")):
            kwargs = {} if mod is pcc else {"domain": "market", "table": "theme_signals"}
            with self.assertRaises(RuntimeError) as ctx:
                getattr(mod, fn)(f"host=/cloudsql/{instance} user=svc-user-x password={fake_pw} dbname=sv", **kwargs)
            for token in ("my-proj-x", "inst-secret", fake_pw):
                self.assertNotIn(token, str(ctx.exception))

        # The 6 autovacuum settings are read back: pg_catalog_diff and `baseline` cannot see them
        self.assertEqual(report["autovacuum_tuning_missing"], [])
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("ALTER TABLE ops.screener_funnel_items RESET (autovacuum_vacuum_scale_factor)")
            snap = pcc.collect_pg_capacity_snapshot(self.dsn)
            self.assertEqual(snap["autovacuum_tuning_missing"], ["ops.screener_funnel_items"])
            self.assertEqual(snap["exit_code"], 1)
            conn.execute(AUTOVACUUM_MIGRATION_PATH.read_text(encoding="utf-8"))

    # ------------------------------------------------------------------
    # Helper: seed market trading sessions + theme_signals + other active tables
    # ------------------------------------------------------------------
    def _seed_market_and_learning_for_rehearsal(self, conn: Any) -> None:
        conn.execute('TRUNCATE TABLE "market"."market_trading_sessions" CASCADE')
        conn.execute(
            """
            INSERT INTO "market"."market_trading_sessions" (session_date, source, sample_size)
            SELECT (DATE '2026-06-01' + g::int)::text, 'test_seed', 100
              FROM generate_series(0, 149) AS g
            """
        )
        # Disable triggers briefly to clean test state cleanly
        conn.execute('ALTER TABLE "market"."market_retention_releases_v1" DISABLE TRIGGER ALL')
        conn.execute('ALTER TABLE "market"."theme_signals" DISABLE TRIGGER ALL')
        conn.execute('DELETE FROM "market"."market_retention_releases_v1"')
        conn.execute('DELETE FROM "market"."theme_signals"')
        conn.execute('ALTER TABLE "market"."theme_signals" ENABLE TRIGGER ALL')
        conn.execute('ALTER TABLE "market"."market_retention_releases_v1" ENABLE TRIGGER ALL')

        # Insert 40 old rows (before 90-session cutoff ~2026-07-30) + 10 recent hot rows
        # Include Unicode/Chinese, floats, NULLs to verify byte-exact round-trip restore!
        for i in range(1, 41):
            d = f"2026-06-{((i - 1) % 28) + 1:02d}"
            conn.execute(
                """
                INSERT INTO "market"."theme_signals" (
                  id, date, concept, source, score, sentiment_avg, evidence_count,
                  symbols_json, top_titles, allowed_use, decision_effect, generated_at, created_at
                ) OVERRIDING SYSTEM VALUE
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    i,
                    d,
                    f"AI散熱概念_{i:02d}",
                    "news_v2",
                    round(0.125 * i, 4),
                    round(-0.05 * (i % 7), 4),
                    i,
                    json.dumps([f"23{i:02d}", "2330"]),
                    f"標題測試 {i} — 中文/UTF8" if i % 3 != 0 else None,
                    "signal_only",
                    "boost" if i % 2 == 0 else None,
                    f"{d}T08:00:00Z",
                    f"{d} 08:01:00",
                ),
            )
        for i in range(41, 51):
            d = f"2026-10-{i - 30:02d}"
            conn.execute(
                """
                INSERT INTO "market"."theme_signals" (
                  id, date, concept, source, score, sentiment_avg, evidence_count,
                  symbols_json, top_titles, allowed_use, decision_effect, generated_at, created_at
                ) OVERRIDING SYSTEM VALUE
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    i,
                    d,
                    f"HOT_THEME_{i:02d}",
                    "news_v2",
                    0.95,
                    0.25,
                    3,
                    '["2330"]',
                    "Recent hot theme",
                    "signal_only",
                    "boost",
                    f"{d}T08:00:00Z",
                    f"{d} 08:01:00",
                ),
            )
        conn.execute(
            "SELECT setval(pg_get_serial_sequence('market.theme_signals', 'id'), (SELECT MAX(id) FROM market.theme_signals), true)"
        )
        conn.execute('ANALYZE "market"."theme_signals"')

    # ------------------------------------------------------------------
    # 5. pg_retention_check.py live PG16 PASS + RED on ALL 7 SPEC §10 stop conditions
    # ------------------------------------------------------------------
    def test_5_pg_retention_check_live_pass_and_all_7_stop_conditions_red(self) -> None:
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            self._seed_market_and_learning_for_rehearsal(conn)
            # Delete 5 old rows (id 1..5) and record release receipt + floor
            rows_del = conn.execute(
                'SELECT id, date, concept, source, score FROM "market"."theme_signals" WHERE id <= 5 ORDER BY id'
            ).fetchall()
            payload_obj = {
                "rows": [
                    {"id": r[0], "date": r[1], "concept": r[2], "source": r[3], "score": float(r[4])}
                    for r in rows_del
                ]
            }
            payload_bytes = json.dumps(payload_obj, ensure_ascii=False).encode("utf-8")
            checksum = "sha256:" + hashlib.sha256(payload_bytes).hexdigest()
            artifact_id = "art-check-test-001"
            cutoff_date = "2026-07-15"

            conn.execute('DELETE FROM "market"."theme_signals" WHERE id <= 5')
            conn.execute(
                """
                INSERT INTO "market"."market_retention_releases_v1" (artifact_id, checksum, dataset_id, row_count)
                VALUES (%s, %s, 'theme_signals', 5)
                """,
                (artifact_id, checksum),
            )
            conn.execute(
                """
                INSERT INTO "market"."market_retention_releases_v1" (artifact_id, checksum, dataset_id, row_count)
                VALUES (%s, %s, 'theme_signals:released_floor', 5)
                """,
                (f"released-floor:theme_signals:{cutoff_date}", checksum),
            )

        with tempfile.TemporaryDirectory(prefix="ret_check_") as td:
            td_path = Path(td)
            arch_file = td_path / "archive.json"
            arch_file.write_bytes(payload_bytes)

            base_receipt: dict[str, Any] = {
                "run_id": "run-check-001",
                "source_engine": "pg",
                "routing_revision": "rev-101",
                "domain": "market",
                "table": "theme_signals",
                "cutoff_date": cutoff_date,
                "rows_before": 50,
                "candidates": 40,
                "archived_rows": 5,
                "deleted_rows": 5,
                "rows_after": 45,
                "artifact_id": artifact_id,
                "checksum": checksum,
                "released_before_date": cutoff_date,
                "lock_wait_ms": 12,
                "elapsed_ms": 850,
                "dead_tuples_after": 5,
                "git_sha": "deadbeef1234",
                "status": "ok",
            }
            receipt_file = td_path / "receipt.json"
            receipt_file.write_text(json.dumps(base_receipt), encoding="utf-8")

            # PASS (normal count mode via CLI!)
            env = dict(os.environ)
            env["SV_TEST_RET_DSN"] = self.dsn
            proc = subprocess.run(
                [
                    sys.executable,
                    str(REPO_ROOT / "scripts/cloudsql/pg_retention_check.py"),
                    "--receipt-json",
                    str(receipt_file),
                    "--dsn-env",
                    "SV_TEST_RET_DSN",
                    "--archive-file",
                    str(arch_file),
                    "--business-date",
                    "2026-10-28",
                    "--max-7d-deleted-rows",
                    "10",
                    "--consecutive-lock-timeouts",
                    "0",
                    "--skip-condition",
                    "d1_post_t0_receipts",
                ],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, f"Expected PASS, got stderr={proc.stderr}, stdout={proc.stdout}")
            res_ok = json.loads(proc.stdout)
            self.assertTrue(res_ok["ok"])
            self.assertFalse(res_ok["stop_table"])
            self.assertEqual(res_ok["stop_codes"], [])
            self.assertEqual(set(res_ok["receipt"].keys()), set(prc.SPEC_RECEIPT_FIELDS))
            self.assertEqual(prc.scan_redaction(proc.stdout), [])

            # PASS (key-diff mode for active table with concurrent insert!)
            res_keydiff = prc.verify_retention_live(
                {**base_receipt, "rows_after": 46},
                dsn=self.dsn,
                archive_file=arch_file,
                key_column="id",
                archived_keys=[1, 2, 3, 4, 5],
                deleted_keys=[1, 2, 3, 4, 5],
                key_diff_mode=True,
                cold_rows_before=40,
                business_date="2026-10-28",
                consecutive_lock_timeouts=0,
                max_7d_deleted_rows=100,
                t0_utc="2027-01-09T02:00:00Z",
                d1_receipts=[],
            )
            self.assertTrue(res_keydiff["ok"], f"Key-diff PASS failed: {res_keydiff['stop_conditions']}")

            # RED #1a: row_count_mismatch (rows_after wrong)
            res_r1a = prc.verify_retention_live(
                {**base_receipt, "rows_after": 44},
                dsn=self.dsn,
                archive_file=arch_file,
                business_date="2026-10-28",
                consecutive_lock_timeouts=0,
                max_7d_deleted_rows=100,
                t0_utc="2027-01-09T02:00:00Z",
                d1_receipts=[],
            )
            self.assertFalse(res_r1a["ok"])
            self.assertIn("row_count_mismatch", res_r1a["stop_codes"])

            # RED #1b: row_count_mismatch (key claimed deleted is still present in PG!)
            res_r1b = prc.verify_retention_live(
                base_receipt,
                dsn=self.dsn,
                archive_file=arch_file,
                key_column="id",
                archived_keys=[1, 2, 3, 4, 6],
                deleted_keys=[1, 2, 3, 4, 6],  # id=6 is still in PG!
                key_diff_mode=True,
                cold_rows_before=40,
                business_date="2026-10-28",
                consecutive_lock_timeouts=0,
                max_7d_deleted_rows=100,
                t0_utc="2027-01-09T02:00:00Z",
                d1_receipts=[],
            )
            self.assertFalse(res_r1b["ok"])
            self.assertIn("row_count_mismatch", res_r1b["stop_codes"])

            # RED #2: r2_checksum_mismatch (tampered archive byte)
            bad_arch = td_path / "bad_archive.json"
            bad_arch.write_bytes(payload_bytes + b" ")
            res_r2 = prc.verify_retention_live(
                base_receipt,
                dsn=self.dsn,
                archive_file=bad_arch,
                business_date="2026-10-28",
                consecutive_lock_timeouts=0,
                max_7d_deleted_rows=100,
                t0_utc="2027-01-09T02:00:00Z",
                d1_receipts=[],
            )
            self.assertFalse(res_r2["ok"])
            self.assertIn("r2_checksum_mismatch", res_r2["stop_codes"])

            # RED #3: cutoff_inside_hot_window (cutoff too recent inside 90-session market window)
            res_r3 = prc.verify_retention_live(
                {**base_receipt, "cutoff_date": "2026-10-15"},
                dsn=self.dsn,
                archive_file=arch_file,
                business_date="2026-10-28",
                consecutive_lock_timeouts=0,
                max_7d_deleted_rows=100,
                t0_utc="2027-01-09T02:00:00Z",
                d1_receipts=[],
            )
            self.assertFalse(res_r3["ok"])
            self.assertIn("cutoff_inside_hot_window", res_r3["stop_codes"])

            # RED #4: consecutive_lock_timeouts >= 3 (2 passes, 3 stops)
            res_r4_ok = prc.verify_retention_live(
                base_receipt,
                dsn=self.dsn,
                archive_file=arch_file,
                business_date="2026-10-28",
                consecutive_lock_timeouts=2,
                max_7d_deleted_rows=100,
                t0_utc="2027-01-09T02:00:00Z",
                d1_receipts=[],
            )
            self.assertTrue(res_r4_ok["ok"])
            res_r4_stop = prc.verify_retention_live(
                base_receipt,
                dsn=self.dsn,
                archive_file=arch_file,
                business_date="2026-10-28",
                consecutive_lock_timeouts=3,
                max_7d_deleted_rows=100,
                t0_utc="2027-01-09T02:00:00Z",
                d1_receipts=[],
            )
            self.assertFalse(res_r4_stop["ok"])
            self.assertIn("consecutive_lock_timeouts", res_r4_stop["stop_codes"])

            # RED #5: batch_elapsed_exceeded (> 60,000 ms)
            res_r5_stop = prc.verify_retention_live(
                {**base_receipt, "elapsed_ms": 60_001},
                dsn=self.dsn,
                archive_file=arch_file,
                business_date="2026-10-28",
                consecutive_lock_timeouts=0,
                max_7d_deleted_rows=100,
                t0_utc="2027-01-09T02:00:00Z",
                d1_receipts=[],
            )
            self.assertFalse(res_r5_stop["ok"])
            self.assertIn("batch_elapsed_exceeded", res_r5_stop["stop_codes"])

            # RED #6: nightly_delete_spike (> 3x max_7d_deleted_rows)
            res_r6_ok = prc.verify_retention_live(
                base_receipt,
                dsn=self.dsn,
                archive_file=arch_file,
                business_date="2026-10-28",
                nightly_deleted_rows=300,
                max_7d_deleted_rows=100,
                consecutive_lock_timeouts=0,
                t0_utc="2027-01-09T02:00:00Z",
                d1_receipts=[],
            )
            self.assertTrue(res_r6_ok["ok"])
            res_r6_stop = prc.verify_retention_live(
                base_receipt,
                dsn=self.dsn,
                archive_file=arch_file,
                business_date="2026-10-28",
                nightly_deleted_rows=301,
                max_7d_deleted_rows=100,
                consecutive_lock_timeouts=0,
                t0_utc="2027-01-09T02:00:00Z",
                d1_receipts=[],
            )
            self.assertFalse(res_r6_stop["ok"])
            self.assertIn("nightly_delete_spike", res_r6_stop["stop_codes"])

            # RED #7: d1_post_t0_retention_receipt (real SQLite D1 snapshot with post-T0 receipt)
            d1_db_path = td_path / "d1_market.sqlite"
            sconn = sqlite3.connect(d1_db_path)
            sconn.execute(
                """
                CREATE TABLE market_retention_releases_v1 (
                  artifact_id TEXT PRIMARY KEY,
                  checksum TEXT NOT NULL,
                  dataset_id TEXT NOT NULL,
                  row_count INTEGER NOT NULL,
                  released_at TEXT NOT NULL
                )
                """
            )
            sconn.execute(
                "INSERT INTO market_retention_releases_v1 VALUES ('d1-pre', 'sha256:aaa', 'theme_signals', 10, '2027-01-09T01:00:00Z')"
            )
            sconn.commit()
            sconn.close()

            res_r7_ok = prc.verify_retention_live(
                base_receipt,
                dsn=self.dsn,
                archive_file=arch_file,
                business_date="2026-10-28",
                t0_utc="2027-01-09T02:00:00Z",
                d1_sqlite_path=d1_db_path,
                consecutive_lock_timeouts=0,
                max_7d_deleted_rows=100,
            )
            self.assertTrue(res_r7_ok["ok"])

            # Insert post-T0 D1 receipt -> MUST STOP
            sconn = sqlite3.connect(d1_db_path)
            sconn.execute(
                "INSERT INTO market_retention_releases_v1 VALUES ('d1-post-rogue', 'sha256:bbb', 'theme_signals', 5, '2027-01-09T02:05:00Z')"
            )
            sconn.commit()
            sconn.close()

            res_r7_stop = prc.verify_retention_live(
                base_receipt,
                dsn=self.dsn,
                archive_file=arch_file,
                business_date="2026-10-28",
                t0_utc="2027-01-09T02:00:00Z",
                d1_sqlite_path=d1_db_path,
                consecutive_lock_timeouts=0,
                max_7d_deleted_rows=100,
            )
            self.assertFalse(res_r7_stop["ok"])
            self.assertIn("d1_post_t0_retention_receipt", res_r7_stop["stop_codes"])

            # RED #8: evidence not supplied is never "ok" (R2 never read, no 7-day max, no T0 receipts)
            res_nc = prc.verify_retention_live(base_receipt, dsn=self.dsn, business_date="2026-10-28")
            self.assertFalse(res_nc["ok"])
            self.assertEqual(
                set(res_nc["not_checked"]),
                {"r2_checksum", "consecutive_lock_timeouts", "nightly_delete_spike", "d1_post_t0_receipts"},
            )
            self.assertIsNone(res_nc["checks"]["r2_checksum"]["ok"])

            def check(rec: dict[str, Any], **kw: Any) -> dict[str, Any]:
                args = {"dsn": self.dsn, "archive_file": arch_file, "business_date": "2026-10-28", **FULL_EVIDENCE, **kw}
                return prc.verify_retention_live(rec, **args)

            self.assertTrue(check(base_receipt)["ok"])

            # RED #9: formal R2 envelope (rows in payload.rows, artifactLifecycle.ts) with 3 of the 5 rows
            for n_rows, want_ok in ((5, True), (3, False)):
                envelope = json.dumps(
                    {
                        "schema_version": "d1-retention-hot-window-drain-v1",
                        "domain": "retention_market_theme_signals",
                        "business_date": "2026-10-28",
                        "payload": {"rows": [{**r, "__cursor_key": r["id"]} for r in payload_obj["rows"][:n_rows]]},
                    },
                    ensure_ascii=False,
                ).encode("utf-8")
                env_file = td_path / f"envelope{n_rows}.json"
                env_file.write_bytes(envelope)
                env_ck = "sha256:" + hashlib.sha256(envelope).hexdigest()
                with psycopg.connect(self.dsn, autocommit=True) as conn:
                    conn.execute(
                        "INSERT INTO market.market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count)"
                        " VALUES (%s, %s, 'theme_signals', 5)",
                        (f"env-{n_rows}", env_ck),
                    )
                res_env = check({**base_receipt, "artifact_id": f"env-{n_rows}", "checksum": env_ck}, archive_file=env_file)
                self.assertEqual(res_env["ok"], want_ok, res_env["stop_conditions"])

            # RED #10: receipt of another dataset / wrong engine / empty field
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(
                    "INSERT INTO market.market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count)"
                    " VALUES ('other-ds', %s, 'stock_theme_features', 5)",
                    (checksum,),
                )
            self.assertIn("row_count_mismatch", check({**base_receipt, "artifact_id": "other-ds"})["stop_codes"])
            self.assertIn("source_engine_invalid", check({**base_receipt, "source_engine": "d1"})["stop_codes"])
            self.assertIn("receipt_fields_missing", check({**base_receipt, "git_sha": None})["stop_codes"])

            # A deleted row without an archived row / PG receipt with another checksum / D1 receipt exactly at T0
            self.assertIn("row_count_mismatch", check({**base_receipt, "archived_rows": 4})["stop_codes"])
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(
                    "INSERT INTO market.market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count)"
                    " VALUES ('other-ck', %s, 'theme_signals', 5)",
                    ("sha256:" + "0" * 64,),
                )
            res_ck = check({**base_receipt, "artifact_id": "other-ck"}, archive_file=None, skip_conditions=("r2_checksum",))
            self.assertIn("r2_checksum_mismatch", res_ck["stop_codes"])
            at_t0 = [{"artifact_id": "a", "dataset_id": "theme_signals", "released_at": FULL_EVIDENCE["t0_utc"]}]
            self.assertIn("d1_post_t0_retention_receipt", check(base_receipt, d1_receipts=at_t0)["stop_codes"])

            # RED #11: one extra cold row deleted, hidden by one concurrent hot insert
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute('DELETE FROM "market"."theme_signals" WHERE id = 40')
                conn.execute(
                    "INSERT INTO market.theme_signals (id, date, concept, source, score, generated_at)"
                    " OVERRIDING SYSTEM VALUE VALUES (900, '2026-10-20', 'hot-new', 'news_v2', 1, 'x')"
                )
            keys = [1, 2, 3, 4, 5]
            kd = {"key_diff_mode": True, "archived_keys": keys, "deleted_keys": keys}
            self.assertIn("condition_not_checked", check(base_receipt, **kd)["stop_codes"])
            self.assertIn("row_count_mismatch", check(base_receipt, cold_rows_before=40, **kd)["stop_codes"])

            # RED #12: archive holds rows 1-5 but the deleted rows were 6-10
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute('DELETE FROM "market"."theme_signals" WHERE id BETWEEN 6 AND 10')
            res_other = check(
                {**base_receipt, "rows_after": 40},
                key_diff_mode=True,
                archived_keys=[6, 7, 8, 9, 10],
                deleted_keys=[6, 7, 8, 9, 10],
            )
            self.assertIn("were not the archived rows", res_other["stop_conditions"][0]["detail"])

            # RED #13: fewer sessions than the hot window (Worker deletes nothing) / floor row missing
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("DELETE FROM market.market_trading_sessions WHERE session_date > '2026-07-20'")
            self.assertIn("cutoff_inside_hot_window", check(base_receipt)["stop_codes"])
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute('ALTER TABLE "market"."market_retention_releases_v1" DISABLE TRIGGER ALL')
                conn.execute("DELETE FROM market.market_retention_releases_v1 WHERE dataset_id LIKE '%:released_floor'")
                conn.execute('ALTER TABLE "market"."market_retention_releases_v1" ENABLE TRIGGER ALL')
            self.assertIn("released_floor_mismatch", check(base_receipt)["stop_codes"])

    # ------------------------------------------------------------------
    # 6. pg_retention_rehearse.ts live PG16 PASS + ALL Safety Guards RED
    # ------------------------------------------------------------------
    def test_6_pg_retention_rehearse_ts_live_pass_and_all_guards_red(self) -> None:
        tsx_bin = _find_tsx_bin()
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            self._seed_market_and_learning_for_rehearsal(conn)
            conn.execute('DROP SCHEMA IF EXISTS "sv_mirror" CASCADE')

        def _run_rehearse(args: list[str], td: Path) -> subprocess.CompletedProcess[str]:
            env = dict(os.environ)
            env["CLOUDSQL_TEST_PG_DSN"] = self.dsn
            env["PG_PYTHON"] = sys.executable
            return subprocess.run(
                [
                    str(tsx_bin), str(REHEARSE_TS_PATH), "--archive-dir", str(td),
                    "--dsn-env", "CLOUDSQL_TEST_PG_DSN", "--marker-id", MARKER_ID, *args,
                ],
                cwd=str(REPO_ROOT),
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )

        with tempfile.TemporaryDirectory(prefix="rehearse_ts_") as td_str:
            td = Path(td_str)

            rehearse_args = [
                "--mode", "rehearse", "--domain", "market", "--table", "theme_signals", "--business-date", "2026-10-28",
            ]
            # Marker guards are shared by both modes; dry-run reaches them without the formal delete plan.
            marker_mode = rehearse_args if FORMAL_PLAN_PRESENT else ["--mode", "dry-run", "--business-date", "2026-10-28"]

            # GUARD RED #0: the delete SQL has one owner. Without PR #965 the rehearsal refuses to delete.
            ts_src = REHEARSE_TS_PATH.read_text(encoding="utf-8")
            self.assertNotIn('DELETE FROM "market"."theme_signals"', ts_src)
            if not FORMAL_PLAN_PRESENT:
                p_no_plan = _run_rehearse(rehearse_args, td)
                self.assertNotEqual(p_no_plan.returncode, 0)
                self.assertIn("rehearsal_formal_release_plan_missing", p_no_plan.stderr)

            # GUARD RED #1: Missing sv_mirror.trial_import_marker_v1 -> FAIL CLOSED
            p_no_marker = _run_rehearse(marker_mode, td)
            self.assertNotEqual(p_no_marker.returncode, 0)
            self.assertIn("rehearsal_trial_marker_missing", p_no_marker.stderr)

            # GUARD RED #2: production / no expiry / over 48 hours / expired / other marker id -> FAIL CLOSED
            bad_markers = (
                (MARKER_ID, "production", "now()", "now() + interval '1 hour'"),
                (MARKER_ID, "trial_import", "now()", "NULL"),
                (MARKER_ID, "trial_import", "now()", "now() + interval '49 hours'"),
                (MARKER_ID, "trial_import", "now() - interval '3 hours'", "now() - interval '1 hour'"),
                ("someone-else", "trial_import", "now()", "now() + interval '1 hour'"),
            )
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM "market"."theme_signals"').fetchone()[0], 50)
                conn.execute('CREATE SCHEMA IF NOT EXISTS "sv_mirror"')
                # Hand-made table without the CHECK constraints: the tool itself must refuse.
                conn.execute(
                    "CREATE TABLE sv_mirror.trial_import_marker_v1 (marker_id TEXT PRIMARY KEY, environment TEXT,"
                    " allow_rehearsal_delete BOOLEAN, created_at TIMESTAMPTZ, expires_at TIMESTAMPTZ)"
                )
            for mid, env_name, created, expires in bad_markers:
                with psycopg.connect(self.dsn, autocommit=True) as conn:
                    conn.execute("DELETE FROM sv_mirror.trial_import_marker_v1")
                    conn.execute(
                        "INSERT INTO sv_mirror.trial_import_marker_v1"
                        f" VALUES (%s, %s, true, {created}, {expires})",
                        (mid, env_name),
                    )
                p_bad = _run_rehearse(marker_mode, td)
                self.assertNotEqual(p_bad.returncode, 0, (mid, env_name, expires))
                self.assertIn("rehearsal_trial_marker_invalid", p_bad.stderr)

            # The committed DDL rejects a marker without a short expiry
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("DROP TABLE sv_mirror.trial_import_marker_v1")
                conn.execute(TRIAL_MARKER_SQL_PATH.read_text(encoding="utf-8"))
                for expires in ("NULL", "now() + interval '49 hours'"):
                    with self.assertRaises(psycopg.errors.IntegrityError):
                        conn.execute(
                            "INSERT INTO sv_mirror.trial_import_marker_v1 (marker_id, environment, allow_rehearsal_delete, expires_at)"
                            f" VALUES ('x', 'trial_import', true, {expires})"
                        )
                conn.execute(
                    "INSERT INTO sv_mirror.trial_import_marker_v1 (marker_id, environment, allow_rehearsal_delete, expires_at)"
                    " VALUES (%s, 'trial_import', true, now() + interval '1 hour')",
                    (MARKER_ID,),
                )

            # GUARD RED #3: learning delete strictly forbidden (dual-write protection)
            p_learn_del = _run_rehearse(
                ["--mode", "rehearse", "--domain", "learning", "--table", "predictions", "--business-date", "2026-10-28", "--limit", "10"],
                td,
            )
            self.assertNotEqual(p_learn_del.returncode, 0)
            self.assertIn("rehearsal_learning_delete_forbidden", p_learn_del.stderr)

            # GUARD RED #4: non-rehearsal archive prefix forbidden
            p_bad_prefix = _run_rehearse(
                [
                    "--mode", "rehearse", "--domain", "market", "--table", "theme_signals",
                    "--business-date", "2026-10-28", "--limit", "10", "--archive-prefix", "archives/prod/",
                ],
                td,
            )
            self.assertNotEqual(p_bad_prefix.returncode, 0)
            self.assertIn("rehearsal_archive_prefix_forbidden", p_bad_prefix.stderr)

            # GUARD RED #5: batch limit > 250 forbidden
            p_over_limit = _run_rehearse(
                [
                    "--mode", "rehearse", "--domain", "market", "--table", "theme_signals",
                    "--business-date", "2026-10-28", "--limit", "251",
                ],
                td,
            )
            self.assertNotEqual(p_over_limit.returncode, 0)
            self.assertIn("rehearsal_batch_limit_exceeded", p_over_limit.stderr)

            # A future business date must not move the cutoff past today, even if later sessions are already
            # listed (Worker clamps the same way)
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(
                    "INSERT INTO market.market_trading_sessions (session_date, source, sample_size)"
                    " SELECT (DATE '2039-01-01' + g)::text, 'future', 1 FROM generate_series(0, 99) AS g"
                )
            p_future = _run_rehearse(["--mode", "dry-run", "--business-date", "2039-12-31"], td)
            self.assertEqual(p_future.returncode, 0, p_future.stderr)
            self.assertLess(json.loads(p_future.stdout)["receipt"]["cutoff_date"], "2039-01-01")
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("DELETE FROM market.market_trading_sessions WHERE source = 'future'")

            # PASS #1: 5-table dry-run (`--mode dry-run --all-active`)
            p_dry = _run_rehearse(
                ["--mode", "dry-run", "--all-active", "--business-date", "2026-10-28", "--run-id", "dry-5tbl"],
                td,
            )
            self.assertEqual(p_dry.returncode, 0, f"dry-run failed: {p_dry.stderr}")
            dry_out = json.loads(p_dry.stdout)
            self.assertTrue(dry_out["marker_verified"])
            self.assertEqual(dry_out["in_process_routing"]["market"], "pg_native->pg")
            self.assertEqual(dry_out["in_process_routing"]["learning"], "dual_write_read_d1->d1")
            self.assertEqual(len(dry_out["all_tables_dry_run"]), 5)
            ts_dry = next(x for x in dry_out["all_tables_dry_run"] if x["table"] == "theme_signals")
            self.assertEqual(ts_dry["rows_before"], 50)
            self.assertEqual(ts_dry["candidates"], 40)

            # Snapshot pre-delete rows of market.theme_signals for independent Python 0-diff verification
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                pre_rows = conn.execute(
                    """
                    SELECT id, date, concept, source, score, sentiment_avg, evidence_count,
                           symbols_json, top_titles, allowed_use, decision_effect, generated_at, created_at
                      FROM "market"."theme_signals"
                     ORDER BY id ASC
                    """
                ).fetchall()
            self.assertEqual(len(pre_rows), 50)

            if not FORMAL_PLAN_PRESENT:
                return  # The refusal is asserted above; delete + restore run once PR #965 is in the base.

            # GUARD RED: an uncommitted insert below the coming floor. The formal table lock waits for it (5s) and
            # gives up; without the lock that row would commit below the released floor.
            with psycopg.connect(self.dsn) as writer:
                writer.execute(
                    "INSERT INTO market.theme_signals (id, date, concept, source, score, generated_at)"
                    " OVERRIDING SYSTEM VALUE VALUES (9001, '2026-06-01', 'inflight', 'news_v2', 1, 'x')"
                )
                p_lock = _run_rehearse([*rehearse_args, "--limit", "5", "--run-id", "reh-lock"], td)
                writer.rollback()
            self.assertNotEqual(p_lock.returncode, 0)
            self.assertIn("lock timeout", p_lock.stderr)

            # PASS #2: Full round-trip rehearse (bounded delete 25 rows + floor-aware restore + 0-diff verify!)
            p_reh = _run_rehearse(
                [
                    "--mode", "rehearse", "--domain", "market", "--table", "theme_signals",
                    "--business-date", "2026-10-28", "--limit", "25", "--run-id", "reh-full-01",
                ],
                td,
            )
            self.assertEqual(p_reh.returncode, 0, f"rehearse failed: {p_reh.stderr}")
            self.assertNotIn("postgresql://", p_reh.stdout.lower())
            reh_out = json.loads(p_reh.stdout)

            rec = reh_out["receipt"]
            self.assertEqual(set(rec.keys()), set(prc.SPEC_RECEIPT_FIELDS))
            self.assertEqual(rec["source_engine"], "pg")
            self.assertEqual(rec["domain"], "market")
            self.assertEqual(rec["table"], "theme_signals")
            self.assertEqual(rec["rows_before"], 50)
            self.assertEqual(rec["candidates"], 40)
            self.assertEqual(rec["archived_rows"], 25)
            self.assertEqual(rec["deleted_rows"], 25)
            self.assertEqual(rec["rows_after"], 25)
            self.assertIsNotNone(rec["released_before_date"])
            self.assertEqual(rec["status"], "rehearsed_and_restored")
            self.assertTrue(reh_out["rehearsal_archive_key"].startswith("rehearsal/pg-retention/"))
            self.assertTrue(Path(reh_out["rehearsal_archive_path"]).is_file())
            self.assertTrue(reh_out["restore_verified"])
            self.assertEqual(reh_out["restore_diff_count"], 0)
            self.assertEqual(reh_out["rows_after_restore"], 50)
            self.assertTrue(reh_out["triggers_re_enabled"])

            # Independent Python column-by-column & key-by-key 0-diff check in live PG16
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                post_rows = conn.execute(
                    """
                    SELECT id, date, concept, source, score, sentiment_avg, evidence_count,
                           symbols_json, top_titles, allowed_use, decision_effect, generated_at, created_at
                      FROM "market"."theme_signals"
                     ORDER BY id ASC
                    """
                ).fetchall()
                self.assertEqual(post_rows, pre_rows, "Independent Python post-restore snapshot differs!")

                # Confirm triggers are still enabled (`O`)
                trgs = conn.execute(
                    """
                    SELECT t.tgname, t.tgenabled
                      FROM pg_trigger t
                      JOIN pg_class c ON c.oid = t.tgrelid
                      JOIN pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = 'market' AND NOT t.tgisinternal
                       AND (
                         (c.relname = 'theme_signals' AND t.tgname LIKE '%theme_signals_released_date_insert_v1')
                         OR (c.relname = 'market_retention_releases_v1' AND t.tgname LIKE '%market_retention_releases_v1_immutable_delete')
                       )
                    """
                ).fetchall()
                self.assertEqual(len(trgs), 2)
                for tgname, tgenabled in trgs:
                    self.assertEqual(tgenabled, "O", f"Trigger {tgname} not re-enabled!")

            # PASS #3: Bounded delete with --no-restore -> verify via pg_retention_check.py AND
            # prove naive restore WITHOUT handling released_before_date floor is BLOCKED by trigger!
            p_norest = _run_rehearse(
                [
                    "--mode", "rehearse", "--domain", "market", "--table", "theme_signals",
                    "--business-date", "2026-10-28", "--limit", "15", "--run-id", "reh-check-02",
                    "--no-restore",
                ],
                td,
            )
            self.assertEqual(p_norest.returncode, 0, f"rehearse --no-restore failed: {p_norest.stderr}")
            norest_out = json.loads(p_norest.stdout)
            self.assertEqual(norest_out["receipt"]["deleted_rows"], 15)
            self.assertEqual(norest_out["receipt"]["rows_after"], 35)

            # Verify post-delete state with pg_retention_check.py!
            chk = prc.verify_retention_live(
                norest_out["receipt"],
                dsn=self.dsn,
                archive_file=Path(norest_out["rehearsal_archive_path"]),
                key_column="id",
                archived_keys=norest_out["archived_keys"],
                deleted_keys=norest_out["deleted_keys"],
                cold_rows_before=norest_out["receipt"]["candidates"],
                business_date="2026-10-28",
                **FULL_EVIDENCE,
            )
            self.assertTrue(chk["ok"], f"pg_retention_check failed on rehearse output: {chk['stop_conditions']}")

            # Prove SPEC §10 #3: inserting a deleted old date without handling floor is BLOCKED!
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                with self.assertRaises(Exception) as ctx:
                    conn.execute(
                        """
                        INSERT INTO "market"."theme_signals" (
                          date, concept, source, score, generated_at
                        ) VALUES ('2026-06-01', 'BLOCKED_BY_FLOOR', 'news_v2', 0.5, '2026-06-01T08:00:00Z')
                        """
                    )
                self.assertIn("retention_market_released_date", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
