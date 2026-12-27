#!/usr/bin/env python3
"""Card #798 PR-A (G1): Live SQLite vs PostgreSQL 16 (`LC_COLLATE=C`) parity tests for
ALL 3 statements / 15 concrete dual-SQL pairs in `worker/src/lib/retentionSourceRelease.ts`,
plus ALL 4 SPEC v2 §7 2-connection concurrency & fault-injection scenarios AND ALL 3
mandatory mutation REDs (drop advisory/row lock, drop column-by-column compare, drop
`ELSE -1` count-check).

ZERO copy-pasted production SQL: every statement and transaction plan is pulled directly
from live `worker/src/lib/retentionSourceRelease.ts` via
`card_798_pra_retention_source_release_sql_catalog`.

Requires `CLOUDSQL_TEST_PG_DSN` pointing to an isolated local PG16 (`sv_test_*`) instance.
Fails closed if unset.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import threading
import time
import unittest
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import card_798_pra_retention_source_release_sql_catalog as cat  # noqa: E402
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    assert_safe_local_test_dsn,
    bootstrap_domain_schemas_for_parity,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

LOCKFILE_PATH = CLOUDSQL_DIR / "card_798_pra_retention_source_release_parity_sha_lock.json"

COVERED_CASE_KEYS: frozenset[str] = frozenset(
    {cat.INV_KEY_META_SHADOW_COLD_STATS}
    | {f"{cat.INV_KEY_SELECT_RECEIPT}:{dom}" for dom in cat.ALL_DOMAINS}
    | {f"{cat.INV_KEY_INSERT_RECEIPT}:{dom}" for dom in cat.ALL_DOMAINS}
)


def _require_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise RuntimeError(
            "CLOUDSQL_TEST_PG_DSN is required for Card #798 PR-A live PG16 tests (fail-closed)"
        )
    assert_safe_local_test_dsn(dsn)
    return dsn


def _connect_pg():
    import psycopg  # type: ignore[import-not-found]

    return psycopg.connect(_require_pg_dsn(), autocommit=False)


def _raw_exec(conn, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
    import psycopg  # type: ignore[import-not-found]

    with psycopg.RawCursor(conn) as cur:
        cur.execute(sql, params if params else None)
        if cur.description:
            return cur.fetchall()
        return []


def _raw_exec_dict(conn, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    import psycopg  # type: ignore[import-not-found]

    with psycopg.RawCursor(conn) as cur:
        cur.execute(sql, params if params else None)
        if not cur.description:
            return []
        cols = [d.name for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def _pg_build_d1_exact_delete_sql(source: dict[str, Any], rows: list[dict[str, Any]]) -> tuple[str, str]:
    """Call live D1 `buildExactRetentionDelete` in `worker/src/lib/retentionExactRows.ts` via Node."""
    import subprocess

    driver = r"""
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import module from 'node:module';

const ROOT = process.env.CARD798_REPO_ROOT;
const PAYLOAD = JSON.parse(process.env.CARD798_PAYLOAD_JSON);

module.registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier.startsWith('.') && context.parentURL) {
      const parentDir = path.dirname(fileURLToPath(context.parentURL));
      const base = path.resolve(parentDir, specifier);
      for (const cand of [base, base + '.ts', base + '.json', path.join(base, 'index.ts')]) {
        if (fs.existsSync(cand) && fs.statSync(cand).isFile()) {
          return { url: pathToFileURL(cand).href, shortCircuit: true };
        }
      }
    }
    return nextResolve(specifier, context);
  },
});

const mod = await import(pathToFileURL(path.resolve(ROOT, 'worker/src/lib/retentionExactRows.ts')).href);
process.stdout.write(JSON.stringify(mod.buildExactRetentionDelete(PAYLOAD.source, PAYLOAD.rows)));
"""
    env = dict(os.environ)
    env["CARD798_REPO_ROOT"] = str(REPO_ROOT.resolve())
    env["CARD798_PAYLOAD_JSON"] = json.dumps({"source": source, "rows": rows})
    proc = subprocess.run(
        ["node", "--experimental-transform-types", "--input-type=module", "-e", driver],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    res = json.loads(proc.stdout)
    return res["sql"], res["rowsJson"]


def _execute_pg_release_tx(
    conn,
    plan: dict[str, Any],
    *,
    cutoff_date: str,
    artifact_id: str,
    checksum: str,
    dataset_id: str,
    expected_count: int,
    floor_dataset_id: str | None = None,
    use_locks: bool = True,
    use_table_lock: bool = True,
    use_verify: bool = True,
    atomic_sql_override: str | None = None,
    before_commit_hook=None,
    after_cold_stats_hook=None,
    lock_timeout_override: str | None = None,
) -> dict[str, Any]:
    """Execute the fixed 7-step PG release transaction using live SQL from `retentionSourceRelease.ts`."""
    # Step 1: lock_timeout
    _raw_exec(conn, lock_timeout_override or plan["lockTimeoutSql"])

    # Step 2: (domain, table) advisory xact lock
    if use_locks:
        _raw_exec(conn, plan["advisoryLockSql"], tuple(plan["advisoryLockParams"]))

    # Step 2b: block every other writer of a released-date-floor table until commit
    if use_locks and use_table_lock and plan["tableLockSql"] is not None:
        _raw_exec(conn, plan["tableLockSql"])

    # Idempotency check (read receipt)
    saved = _raw_exec_dict(conn, plan["selectReceiptSql"], (artifact_id,))
    if saved:
        row = saved[0]
        if (
            row["checksum"] != checksum
            or row["dataset_id"] != dataset_id
            or int(row["row_count"]) != expected_count
        ):
            conn.rollback()
            raise ValueError("retention_source_release_identity_conflict")
        conn.commit()
        return {"status": "idempotent_replay", "row_count": int(row["row_count"])}

    # Step 3: ascending <key> FOR UPDATE row lock
    if use_locks:
        _raw_exec(conn, plan["rowLockSql"], (plan["rowsJson"],))

    # Step 4: column-by-column compare verification
    verify_counts: dict[str, Any] | None = None
    if use_verify:
        verify_counts = _raw_exec_dict(conn, plan["verifySql"], (plan["rowsJson"], cutoff_date))[0]

    # Step 5: cold aggregate stats rollup (if applicable)
    if plan["coldStatsSql"] is not None:
        _raw_exec(conn, plan["coldStatsSql"], (plan["coldStatsRowidsJson"],))

    if after_cold_stats_hook is not None:
        after_cold_stats_hook(conn)

    # Step 6: atomic DELETE + release receipt in ONE statement
    atomic_sql = atomic_sql_override or plan["atomicDeleteAndReceiptSql"]
    receipt_rows = _raw_exec_dict(
        conn,
        atomic_sql,
        (plan["rowsJson"], cutoff_date, artifact_id, checksum, dataset_id, expected_count),
    )

    # Step 7: raise released_before_date floor LAST in the same transaction
    if plan["raiseFloorSql"] is not None:
        assert floor_dataset_id is not None
        marker_dataset = f"{floor_dataset_id}:released_floor"
        marker_id = f"released-floor:{floor_dataset_id}:{cutoff_date}"
        if use_locks and plan["floorLockSql"] is not None:
            _raw_exec(conn, plan["floorLockSql"])
        if use_locks and plan["floorGuardShareSql"] is not None:
            _raw_exec(conn, plan["floorGuardShareSql"], (marker_dataset, marker_id))
        _raw_exec(
            conn,
            plan["raiseFloorSql"],
            (marker_id, checksum, marker_dataset, expected_count, marker_dataset, marker_id),
        )

    if before_commit_hook is not None:
        before_commit_hook(conn)

    conn.commit()
    return {
        "status": "committed",
        "row_count": int(receipt_rows[0]["row_count"]),
        "receipt": receipt_rows[0],
        "verify_counts": verify_counts,
    }


def _wait_for_advisory_lock_waiter(pg_conn, timeout_sec: float = 5.0) -> bool:
    """Deterministically poll `pg_locks` until another session is blocked waiting on an advisory lock."""
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        rows = _raw_exec(
            pg_conn,
            "SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted",
        )
        if rows and int(rows[0][0]) >= 1:
            return True
        time.sleep(0.02)
    return False


class TestCard798PrARetentionSourceReleaseLive(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dual = cat.load_all_retention_source_release_dual_sql(REPO_ROOT)
        cls.pg_conn = _connect_pg()
        cls.sqlite_by_domain: dict[str, sqlite3.Connection] = {}
        for dom in cat.ALL_DOMAINS:
            cls.sqlite_by_domain[dom] = bootstrap_domain_schemas_for_parity(
                dom, cls.pg_conn, repo_root=REPO_ROOT
            )
        cls.pg_conn.commit()

    @classmethod
    def tearDownClass(cls) -> None:
        for scon in cls.sqlite_by_domain.values():
            scon.close()
        cls.pg_conn.close()

    def _fresh_sqlite_domain(self, dom: str) -> sqlite3.Connection:
        old = self.sqlite_by_domain.get(dom)
        if old is not None:
            old.close()
        scon = sqlite3.connect(":memory:")
        scon.executescript((REPO_ROOT / "worker" / "domain-schemas" / f"{dom}.sql").read_text(encoding="utf-8"))
        self.sqlite_by_domain[dom] = scon
        return scon

    def _reset_learning_meta_shadow(self) -> None:
        self._fresh_sqlite_domain("learning")
        for tbl in ("meta_shadow_decisions", "meta_shadow_cold_stats_v1", "learning_retention_releases_v1"):
            _raw_exec(self.pg_conn, f"TRUNCATE learning.{tbl} RESTART IDENTITY CASCADE")
        self.pg_conn.commit()

    def _reset_market_theme_signals(self) -> None:
        self._fresh_sqlite_domain("market")
        for tbl in ("theme_signals", "market_retention_releases_v1"):
            _raw_exec(self.pg_conn, f"TRUNCATE market.{tbl} RESTART IDENTITY CASCADE")
        self.pg_conn.commit()

    def _seed_meta_shadow_pair(self, *, both: bool = True) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Seed 2 deterministic `meta_shadow_decisions` rows (with legacy_rowid 1, 2) and return (source, archived_rows)."""
        rows_data = [
            ("dec-001", "pol-alpha", "2024-01-02", "2330", "arm-1", "hold", "buy", 1.25, '{"k":1}', '{"e":1}', "2024-01-02 10:00:00"),
            ("dec-002", "pol-alpha", "2024-01-03", "2317", "arm-2", "hold", "sell", -0.5, '{"k":2}', '{"e":2}', "2024-01-03 11:30:00"),
        ]
        for idx, r in enumerate(rows_data, start=1):
            if both:
                self.sqlite_by_domain["learning"].execute(
                    """INSERT INTO meta_shadow_decisions
                       (rowid, decision_id, policy_id, business_date, symbol, arm_id, baseline_action,
                        shadow_action, counterfactual_reward, context_json, evidence_json, created_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (idx, *r),
                )
            _raw_exec(
                self.pg_conn,
                """INSERT INTO learning.meta_shadow_decisions
                   (legacy_rowid, decision_id, policy_id, business_date, symbol, arm_id, baseline_action,
                    shadow_action, counterfactual_reward, context_json, evidence_json, created_at)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)""",
                (idx, *r),
            )
        if both:
            self.sqlite_by_domain["learning"].commit()
        self.pg_conn.commit()

        archived = [
            {
                "__cursor_key": idx,
                "__archive_date": r[2],
                "decision_id": r[0],
                "policy_id": r[1],
                "business_date": r[2],
                "symbol": r[3],
                "arm_id": r[4],
                "baseline_action": r[5],
                "shadow_action": r[6],
                "counterfactual_reward": r[7],
                "context_json": r[8],
                "evidence_json": r[9],
                "created_at": r[10],
            }
            for idx, r in enumerate(rows_data, start=1)
        ]
        source = {
            "datasetId": "meta_shadow_decisions",
            "sourceDomain": "learning",
            "fromSql": "meta_shadow_decisions",
            "selectSql": "meta_shadow_decisions.*",
            "keyExpression": "meta_shadow_decisions.rowid",
            "dateExpression": "meta_shadow_decisions.business_date",
            "eligibilitySql": "1=1",
            "deleteTable": "meta_shadow_decisions",
            "deleteKeyColumn": "rowid",
        }
        return source, archived

    def _seed_market_theme_signals(self) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        rows_data = [
            (1, "2024-01-02", "ai-server", "news", 0.85, 0.25, 3, '["2330"]', "t1", "ok", "boost", "2024-01-02 08:00:00", "2024-01-02 08:01:00"),
            (2, "2024-01-03", "ev-battery", "news", 0.65, -0.1, 2, '["2317"]', "t2", "ok", "neutral", "2024-01-03 08:00:00", "2024-01-03 08:01:00"),
        ]
        for r in rows_data:
            self.sqlite_by_domain["market"].execute(
                """INSERT INTO theme_signals
                   (id, date, concept, source, score, sentiment_avg, evidence_count, symbols_json,
                    top_titles, allowed_use, decision_effect, generated_at, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                r,
            )
            _raw_exec(
                self.pg_conn,
                """INSERT INTO market.theme_signals
                   (id, date, concept, source, score, sentiment_avg, evidence_count, symbols_json,
                    top_titles, allowed_use, decision_effect, generated_at, created_at)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)""",
                r,
            )
        self.sqlite_by_domain["market"].commit()
        self.pg_conn.commit()
        archived = [
            {
                "__cursor_key": r[0],
                "__archive_date": r[1],
                "id": r[0],
                "date": r[1],
                "concept": r[2],
                "source": r[3],
                "score": r[4],
                "sentiment_avg": r[5],
                "evidence_count": r[6],
                "symbols_json": r[7],
                "top_titles": r[8],
                "allowed_use": r[9],
                "decision_effect": r[10],
                "generated_at": r[11],
                "created_at": r[12],
            }
            for r in rows_data
        ]
        source = {
            "datasetId": "theme_signals",
            "sourceDomain": "market",
            "fromSql": "theme_signals",
            "selectSql": "theme_signals.*",
            "keyExpression": "theme_signals.rowid",
            "dateExpression": "theme_signals.date",
            "eligibilitySql": "1=1",
            "deleteTable": "theme_signals",
            "deleteKeyColumn": "rowid",
            "releasedDateFloor": True,
        }
        return source, archived

    # ── 1. Dual-Engine SQLite vs PG16 Parity for ALL 3 statements / 15 pairs ──

    def test_01_meta_shadow_cold_stats_dual_engine_parity(self) -> None:
        """G1 Statement 1 (`learning:write:8cc713cc4e183ac9`): initial insert + incremental ON CONFLICT accumulation + NULLs."""
        self._reset_learning_meta_shadow()
        scon = self.sqlite_by_domain["learning"]
        spec = self.dual[cat.INV_KEY_META_SHADOW_COLD_STATS]

        # Seed 4 rows across 2 policies: pol-alpha (2 rows: float + NULL reward), pol-beta (1 row: NULL reward, 1 row: later date)
        seed_rows = [
            (1, "d1", "pol-alpha", "2024-01-01", "2330", "a1", "hold", "buy", 1.5, "{}", "{}", "2024-01-01 09:00:00"),
            (2, "d2", "pol-alpha", "2024-01-02", "2330", "a1", "hold", "buy", None, "{}", "{}", "2024-01-02 12:00:00"),
            (3, "d3", "pol-beta", "2024-01-01", "2317", "a2", "hold", "sell", None, "{}", "{}", "2024-01-01 08:00:00"),
            (4, "d4", "pol-alpha", "2024-01-03", "2330", "a1", "hold", "buy", -0.25, "{}", "{}", "2024-01-01 07:00:00"),
        ]
        for r in seed_rows:
            scon.execute(
                """INSERT INTO meta_shadow_decisions
                   (rowid, decision_id, policy_id, business_date, symbol, arm_id, baseline_action,
                    shadow_action, counterfactual_reward, context_json, evidence_json, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                r,
            )
            _raw_exec(
                self.pg_conn,
                """INSERT INTO learning.meta_shadow_decisions
                   (legacy_rowid, decision_id, policy_id, business_date, symbol, arm_id, baseline_action,
                    shadow_action, counterfactual_reward, context_json, evidence_json, created_at)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)""",
                r,
            )
        scon.commit()
        self.pg_conn.commit()

        runner = DualDbParityRunner(scon, self.pg_conn)
        verify_d1 = "SELECT policy_id, archived_samples, reward_count, reward_sum, latest_decision_at, updated_at FROM meta_shadow_cold_stats_v1 ORDER BY policy_id ASC"
        verify_pg = "SELECT policy_id, archived_samples, reward_count, reward_sum, latest_decision_at, updated_at FROM learning.meta_shadow_cold_stats_v1 ORDER BY policy_id ASC"

        # Pass 1: initial insert for rowids [1, 2, 3]
        rep1 = runner.run_case(
            ParityCase(
                case_id=f"{cat.INV_KEY_META_SHADOW_COLD_STATS}:pass1",
                domain="learning",
                direction="write",
                d1_sql=spec.d1_sql,
                pg_sql=spec.pg_sql,
                params=(json.dumps([1, 2, 3]),),
                verify_d1_sql=verify_d1,
                verify_pg_sql=verify_pg,
                clock_columns=("updated_at",),
                aggregate_float_columns=("reward_sum",),
            )
        )
        self.assertTrue(rep1.ok, rep1.to_dict())

        # Pass 2: ON CONFLICT DO UPDATE for rowid [4] (older created_at must NOT regress latest_decision_at; reward_sum adds -0.25)
        rep2 = runner.run_case(
            ParityCase(
                case_id=f"{cat.INV_KEY_META_SHADOW_COLD_STATS}:pass2",
                domain="learning",
                direction="write",
                d1_sql=spec.d1_sql,
                pg_sql=spec.pg_sql,
                params=(json.dumps([4]),),
                verify_d1_sql=verify_d1,
                verify_pg_sql=verify_pg,
                clock_columns=("updated_at",),
                aggregate_float_columns=("reward_sum",),
            )
        )
        self.assertTrue(rep2.ok, rep2.to_dict())

        # Verify exact aggregated values on PG
        stats = _raw_exec_dict(self.pg_conn, verify_pg)
        self.assertEqual(len(stats), 2)
        self.assertEqual(stats[0]["policy_id"], "pol-alpha")
        self.assertEqual(stats[0]["archived_samples"], 3)
        self.assertEqual(stats[0]["reward_count"], 2)
        self.assertAlmostEqual(stats[0]["reward_sum"], 1.25)
        self.assertEqual(stats[0]["latest_decision_at"], "2024-01-02 12:00:00")
        self.assertEqual(stats[1]["policy_id"], "pol-beta")
        self.assertEqual(stats[1]["archived_samples"], 1)
        self.assertEqual(stats[1]["reward_count"], 0)
        self.assertEqual(stats[1]["reward_sum"], 0.0)

    def test_02_select_source_release_receipt_all_7_domains_parity(self) -> None:
        """G1 Statement 2 (`multi_domain:read:e13ea336a0d9a300`): exact 5-column parity across ALL 7 domains (0 legacy_rowid leak)."""
        checksum = "sha256:" + "b" * 64
        for dom in cat.ALL_DOMAINS:
            scon = self._fresh_sqlite_domain(dom)
            tbl = f"{dom}_retention_releases_v1"
            _raw_exec(self.pg_conn, f"TRUNCATE {dom}.{tbl} RESTART IDENTITY CASCADE")
            aid = f"art-select-{dom}-1"
            scon.execute(
                f"INSERT INTO {tbl} (artifact_id, checksum, dataset_id, row_count) VALUES (?, ?, ?, ?)",
                (aid, checksum, f"ds_{dom}", 12),
            )
            _raw_exec(
                self.pg_conn,
                f"INSERT INTO {dom}.{tbl} (artifact_id, checksum, dataset_id, row_count) VALUES ($1, $2, $3, $4)",
                (aid, checksum, f"ds_{dom}", 12),
            )
            scon.commit()
            self.pg_conn.commit()

            case_key = f"{cat.INV_KEY_SELECT_RECEIPT}:{dom}"
            spec = self.dual[case_key]
            runner = DualDbParityRunner(scon, self.pg_conn)
            rep = runner.run_case(
                ParityCase(
                    case_id=case_key,
                    domain=dom,
                    direction="read",
                    d1_sql=spec.d1_sql,
                    pg_sql=spec.pg_sql,
                    params=(aid,),
                    clock_columns=("released_at",),
                    redact_values=(dom in {"paper", "execution"}),
                )
            )
            self.assertTrue(rep.ok, rep.to_dict())
            self.assertEqual(rep.columns, ("artifact_id", "checksum", "dataset_id", "row_count", "released_at"))

    def test_03_atomic_delete_and_receipt_all_7_domains_parity(self) -> None:
        """G1 Statement 3 (`multi_domain:write:7e3f6e3a8141ef7a`): D1 exact DELETE + receipt vs PG 7-step atomic DELETE + receipt across ALL 7 domains."""
        domain_fixtures: list[tuple[str, dict[str, Any], list[dict[str, Any]], dict[str, Any] | None, Any]] = []

        # Helper to seed each domain's representative table identically in SQLite & PG16
        def seed_domain(dom: str):
            scon = self._fresh_sqlite_domain(dom)
            rel_tbl = f"{dom}_retention_releases_v1"
            _raw_exec(self.pg_conn, f"TRUNCATE {dom}.{rel_tbl} RESTART IDENTITY CASCADE")

            if dom == "core":
                scon.execute("DELETE FROM daily_recommendations")
                _raw_exec(self.pg_conn, "TRUNCATE core.daily_recommendations RESTART IDENTITY CASCADE")
                row = (1, "2024-01-02", "2330", "TSMC", 1, 95.5, "strong")
                scon.execute(
                    "INSERT INTO daily_recommendations (id, date, symbol, name, rank, score, reason) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    row,
                )
                _raw_exec(
                    self.pg_conn,
                    "INSERT INTO core.daily_recommendations (id, date, symbol, name, rank, score, reason) VALUES ($1, $2, $3, $4, $5, $6, $7)",
                    row,
                )
                archived = [{"__cursor_key": 1, "__archive_date": "2024-01-02", "id": 1, "date": "2024-01-02", "symbol": "2330", "name": "TSMC", "rank": 1, "score": 95.5, "reason": "strong"}]
                src = {"datasetId": "daily_recommendations", "sourceDomain": "core", "fromSql": "daily_recommendations", "selectSql": "daily_recommendations.*", "keyExpression": "daily_recommendations.rowid", "dateExpression": "daily_recommendations.date", "eligibilitySql": "1=1", "deleteTable": "daily_recommendations", "deleteKeyColumn": "rowid"}
                opts = {"pgKeyColumn": "id"}
            elif dom == "execution":
                scon.execute("DELETE FROM broker_execution_events")
                _raw_exec(self.pg_conn, "TRUNCATE execution.broker_execution_events RESTART IDENTITY CASCADE")
                row = (1, "ev-1", "SUBMIT_ACK", "ok", "2024-01-02 09:00:00", '{"ok":true}', "broker", "2024-01-02 09:00:01")
                scon.execute(
                    "INSERT INTO broker_execution_events (rowid, event_id, event_type, event_status, event_time, payload_json, source, received_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    row,
                )
                _raw_exec(
                    self.pg_conn,
                    "INSERT INTO execution.broker_execution_events (legacy_rowid, event_id, event_type, event_status, event_time, payload_json, source, received_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                    row,
                )
                archived = [{"__cursor_key": 1, "__archive_date": "2024-01-02", "event_id": "ev-1", "event_type": "SUBMIT_ACK", "event_status": "ok", "event_time": "2024-01-02 09:00:00", "payload_json": '{"ok":true}', "source": "broker", "received_at": "2024-01-02 09:00:01"}]
                src = {"datasetId": "broker_execution_events", "sourceDomain": "execution", "fromSql": "broker_execution_events", "selectSql": "broker_execution_events.*", "keyExpression": "broker_execution_events.rowid", "dateExpression": "broker_execution_events.event_time", "eligibilitySql": "1=1", "deleteTable": "broker_execution_events", "deleteKeyColumn": "rowid"}
                opts = {"pgKeyColumn": "legacy_rowid"}
            elif dom == "learning":
                self._reset_learning_meta_shadow()
                src, archived = self._seed_meta_shadow_pair(both=True)
                opts = None
            elif dom == "market":
                self._reset_market_theme_signals()
                src, archived = self._seed_market_theme_signals()
                opts = None
            elif dom == "ops":
                scon.execute("DELETE FROM screener_funnel_items")
                scon.execute("DELETE FROM screener_funnel_runs")
                _raw_exec(self.pg_conn, "TRUNCATE ops.screener_funnel_items, ops.screener_funnel_runs RESTART IDENTITY CASCADE")
                scon.execute(
                    "INSERT INTO screener_funnel_runs (run_id, date, status, created_at) VALUES (?, ?, ?, ?)",
                    ("run-1", "2024-01-02", "success", "2024-01-02 08:00:00"),
                )
                _raw_exec(
                    self.pg_conn,
                    "INSERT INTO ops.screener_funnel_runs (run_id, date, status, created_at) VALUES ($1, $2, $3, $4)",
                    ("run-1", "2024-01-02", "success", "2024-01-02 08:00:00"),
                )
                row = (1, "run-1", "2024-01-02", "2330", "TSMC", "s1", "pass", "ok", "2024-01-02 08:00:01")
                scon.execute(
                    "INSERT INTO screener_funnel_items (id, run_id, date, symbol, name, stage, decision, reason_code, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    row,
                )
                _raw_exec(
                    self.pg_conn,
                    "INSERT INTO ops.screener_funnel_items (id, run_id, date, symbol, name, stage, decision, reason_code, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                    row,
                )
                archived = [{"__cursor_key": 1, "__archive_date": "2024-01-02", "id": 1, "run_id": "run-1", "date": "2024-01-02", "symbol": "2330", "name": "TSMC", "stage": "s1", "decision": "pass", "reason_code": "ok", "created_at": "2024-01-02 08:00:01"}]
                src = {"datasetId": "screener_funnel_items", "sourceDomain": "ops", "fromSql": "screener_funnel_items", "selectSql": "screener_funnel_items.*", "keyExpression": "screener_funnel_items.rowid", "dateExpression": "screener_funnel_items.date", "eligibilitySql": "1=1", "deleteTable": "screener_funnel_items", "deleteKeyColumn": "rowid"}
                opts = None
            elif dom == "paper":
                scon.execute("DELETE FROM exit_shadow_log")
                _raw_exec(self.pg_conn, "TRUNCATE paper.exit_shadow_log RESTART IDENTITY CASCADE")
                row = (1, "2024-01-02 09:00:00", "2024-01-02", "exit", "2330", "bull", "hold")
                scon.execute(
                    "INSERT INTO exit_shadow_log (id, ts, date, caller, symbol, regime, actual_action) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    row,
                )
                _raw_exec(
                    self.pg_conn,
                    "INSERT INTO paper.exit_shadow_log (id, ts, date, caller, symbol, regime, actual_action) VALUES ($1, $2, $3, $4, $5, $6, $7)",
                    row,
                )
                archived = [{"__cursor_key": 1, "__archive_date": "2024-01-02", "id": 1, "ts": "2024-01-02 09:00:00", "date": "2024-01-02", "caller": "exit", "symbol": "2330", "regime": "bull", "actual_action": "hold"}]
                src = {"datasetId": "exit_shadow_log", "sourceDomain": "paper", "fromSql": "exit_shadow_log", "selectSql": "exit_shadow_log.*", "keyExpression": "exit_shadow_log.rowid", "dateExpression": "exit_shadow_log.date", "eligibilitySql": "1=1", "deleteTable": "exit_shadow_log", "deleteKeyColumn": "rowid"}
                opts = None
            elif dom == "research":
                scon.execute("DELETE FROM backtest_results")
                _raw_exec(self.pg_conn, "TRUNCATE research.backtest_results RESTART IDENTITY CASCADE")
                row = (1, "2024-01-02", "mom", "2023", 10, 0.6, 1.5, "2024-01-02 10:00:00")
                scon.execute(
                    "INSERT INTO backtest_results (id, run_date, strategy, timerange, total_trades, win_rate, sharpe, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    row,
                )
                _raw_exec(
                    self.pg_conn,
                    "INSERT INTO research.backtest_results (id, run_date, strategy, timerange, total_trades, win_rate, sharpe, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                    row,
                )
                archived = [{"__cursor_key": 1, "__archive_date": "2024-01-02", "id": 1, "run_date": "2024-01-02", "strategy": "mom", "timerange": "2023", "total_trades": 10, "win_rate": 0.6, "sharpe": 1.5, "created_at": "2024-01-02 10:00:00"}]
                src = {"datasetId": "backtest_results", "sourceDomain": "research", "fromSql": "backtest_results", "selectSql": "backtest_results.*", "keyExpression": "backtest_results.rowid", "dateExpression": "backtest_results.run_date", "eligibilitySql": "1=1", "deleteTable": "backtest_results", "deleteKeyColumn": "rowid"}
                opts = None
            else:
                raise AssertionError(dom)

            self.sqlite_by_domain[dom].commit()
            self.pg_conn.commit()
            return src, archived, opts

        checksum = "sha256:" + "c" * 64
        cutoff = "2025-01-01"
        for dom in cat.ALL_DOMAINS:
            src, archived, opts = seed_domain(dom)
            scon = self.sqlite_by_domain[dom]
            rel_tbl = f"{dom}_retention_releases_v1"
            aid = f"art-atomic-{dom}-1"
            d1_receipt_sql = self.dual[f"{cat.INV_KEY_INSERT_RECEIPT}:{dom}"].d1_sql
            d1_exact_sql, d1_rows_json = _pg_build_d1_exact_delete_sql(src, archived)

            # Execute D1 atomic transaction on SQLite
            if dom == "learning":
                scon.execute(
                    self.dual[cat.INV_KEY_META_SHADOW_COLD_STATS].d1_sql,
                    (json.dumps([r["__cursor_key"] for r in archived]),),
                )
            deleted = scon.execute(d1_exact_sql, (d1_rows_json, cutoff)).fetchall()
            self.assertEqual(len(deleted), len(archived), dom)
            scon.execute(d1_receipt_sql, (aid, checksum, src["datasetId"], len(archived), len(archived)))
            if src.get("releasedDateFloor"):
                marker_ds = f"{src['datasetId']}:released_floor"
                marker_id = f"released-floor:{src['datasetId']}:{cutoff}"
                scon.execute(
                    f"INSERT INTO {rel_tbl}(artifact_id,checksum,dataset_id,row_count) SELECT ?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM {rel_tbl} WHERE dataset_id=? AND artifact_id>=?)",
                    (marker_id, checksum, marker_ds, len(archived), marker_ds, marker_id),
                )
            scon.commit()

            # Execute PG fixed 7-step transaction using live plan from retentionSourceRelease.ts
            plan = cat.build_live_plan_for_source(src, archived, opts, repo_root=REPO_ROOT)
            res = _execute_pg_release_tx(
                self.pg_conn,
                plan,
                cutoff_date=cutoff,
                artifact_id=aid,
                checksum=checksum,
                dataset_id=src["datasetId"],
                expected_count=len(archived),
                floor_dataset_id=src["datasetId"] if src.get("releasedDateFloor") else None,
            )
            self.assertEqual(res["status"], "committed", dom)
            self.assertEqual(res["row_count"], len(archived), dom)

            # Compare remaining rows (0 on both) and receipt table rows column-by-column
            d1_rem = scon.execute(f"SELECT COUNT(*) FROM {src['deleteTable']}").fetchone()[0]
            pg_rem = _raw_exec(self.pg_conn, f"SELECT COUNT(*) FROM {dom}.{src['deleteTable']}")[0][0]
            self.assertEqual((d1_rem, pg_rem), (0, 0), dom)

            runner = DualDbParityRunner(scon, self.pg_conn)
            rep = runner.run_case(
                ParityCase(
                    case_id=f"{cat.INV_KEY_INSERT_RECEIPT}:{dom}:verify_receipts",
                    domain=dom,
                    direction="read",
                    d1_sql=f"SELECT artifact_id, checksum, dataset_id, row_count, released_at FROM {rel_tbl} ORDER BY artifact_id ASC",
                    pg_sql=f"SELECT artifact_id, checksum, dataset_id, row_count, released_at FROM {dom}.{rel_tbl} ORDER BY artifact_id ASC",
                    clock_columns=("released_at",),
                    redact_values=(dom in {"paper", "execution"}),
                )
            )
            self.assertTrue(rep.ok, rep.to_dict())

    # ── 2. ALL 4 SPEC v2 §7 Live PG16 2-Connection Scenarios ──

    def _assert_scenario_1_modified_row_aborts(self, atomic_sql_override: str | None = None) -> None:
        """Reusable Scenario 1 verifier (also used by Mutation RED #2!)."""
        import psycopg  # type: ignore[import-not-found]

        self._reset_market_theme_signals()
        src, archived = self._seed_market_theme_signals()
        plan = cat.build_live_plan_for_source(src, archived, repo_root=REPO_ROOT)

        # Conn 2 modifies row 2 AFTER archive, BEFORE delete tx!
        with _connect_pg() as conn2:
            _raw_exec(conn2, "UPDATE market.theme_signals SET score = 0.99 WHERE id = 2")
            conn2.commit()

        # Conn 1 runs release tx -> Step 6 MUST reject with CheckViolation (23514) and roll back EVERYTHING
        caught_check_violation = False
        try:
            _execute_pg_release_tx(
                self.pg_conn,
                plan,
                cutoff_date="2025-01-01",
                artifact_id="art-s1-mod",
                checksum="sha256:" + "1" * 64,
                dataset_id="theme_signals",
                expected_count=len(archived),
                floor_dataset_id="theme_signals",
                use_verify=False,  # Force execution through Step 6 atomic DELETE + receipt CHECK!
                atomic_sql_override=atomic_sql_override,
            )
        except psycopg.errors.CheckViolation:
            caught_check_violation = True
            self.pg_conn.rollback()

        if not caught_check_violation:
            raise AssertionError("Scenario 1 failed: modified row was NOT rejected by atomic DELETE + CHECK!")

        rows = _raw_exec_dict(self.pg_conn, "SELECT id, score FROM market.theme_signals ORDER BY id ASC")
        if len(rows) != 2 or rows[1]["score"] != 0.99:
            raise AssertionError(f"Scenario 1 failed: expected 2 intact rows with score=0.99, got {rows}")
        receipts = _raw_exec(self.pg_conn, "SELECT COUNT(*) FROM market.market_retention_releases_v1")[0][0]
        if receipts != 0:
            raise AssertionError(f"Scenario 1 failed: expected 0 receipts & 0 floor rows, got {receipts}")

    def test_04_spec_scenario_1_row_modified_after_archive(self) -> None:
        """SPEC §7 Scenario 1: Row modified after archive -> 0 rows deleted, new content intact, 0 receipt, floor unchanged."""
        self._assert_scenario_1_modified_row_aborts()

        # Also verify Step 4 standalone verifySql reports matched_count=1 != expected_count=2
        self._reset_learning_meta_shadow()
        src, archived = self._seed_meta_shadow_pair(both=False)
        plan = cat.build_live_plan_for_source(src, archived, repo_root=REPO_ROOT)
        with _connect_pg() as conn2:
            _raw_exec(conn2, "UPDATE learning.meta_shadow_decisions SET counterfactual_reward = 9.99 WHERE legacy_rowid = 2")
            conn2.commit()
        v = _raw_exec_dict(self.pg_conn, plan["verifySql"], (plan["rowsJson"], "2025-01-01"))[0]
        self.assertEqual((v["expected_count"], v["matched_count"]), (2, 1))
        self.pg_conn.rollback()

    def _assert_scenario_2_missing_row_rolls_back(self, atomic_sql_override: str | None = None) -> None:
        """Reusable Scenario 2 verifier (also used by Mutation RED #3!)."""
        import psycopg  # type: ignore[import-not-found]

        self._reset_learning_meta_shadow()
        src, archived = self._seed_meta_shadow_pair(both=False)
        plan = cat.build_live_plan_for_source(src, archived, repo_root=REPO_ROOT)

        # Conn 2 deletes row 2 concurrently before Conn 1 runs!
        with _connect_pg() as conn2:
            _raw_exec(conn2, "DELETE FROM learning.meta_shadow_decisions WHERE legacy_rowid = 2")
            conn2.commit()

        # Conn 1 executes Step 1..3 + Step 5 (cold stats!) + Step 6 (atomic DELETE + receipt) -> CHECK must roll back EVERYTHING
        caught_check_violation = False
        try:
            _execute_pg_release_tx(
                self.pg_conn,
                plan,
                cutoff_date="2025-01-01",
                artifact_id="art-s2-missing",
                checksum="sha256:" + "2" * 64,
                dataset_id="meta_shadow_decisions",
                expected_count=2,
                use_verify=False,  # Let Step 5 run so we prove Step 6 rolls back Step 5 cold stats too!
                atomic_sql_override=atomic_sql_override,
            )
        except psycopg.errors.CheckViolation:
            caught_check_violation = True
            self.pg_conn.rollback()

        if not caught_check_violation:
            raise AssertionError("Scenario 2 failed: missing row did NOT trigger CHECK rollback!")

        # Remaining row 1 MUST still exist; 0 receipts; 0 cold stats (Step 5 rolled back!)
        rem = _raw_exec(self.pg_conn, "SELECT legacy_rowid FROM learning.meta_shadow_decisions ORDER BY legacy_rowid ASC")
        if rem != [(1,)]:
            raise AssertionError(f"Scenario 2 failed: expected remaining row [(1,)], got {rem}")
        receipts = _raw_exec(self.pg_conn, "SELECT COUNT(*) FROM learning.learning_retention_releases_v1")[0][0]
        cold_stats = _raw_exec(self.pg_conn, "SELECT COUNT(*) FROM learning.meta_shadow_cold_stats_v1")[0][0]
        if receipts != 0 or cold_stats != 0:
            raise AssertionError(f"Scenario 2 failed: expected 0 receipts & 0 cold stats, got receipts={receipts}, cold_stats={cold_stats}")

    def test_05_spec_scenario_2_missing_row_rolls_back_all(self) -> None:
        """SPEC §7 Scenario 2: 1 row missing -> ELSE -1 hits CHECK -> entire tx rolls back (remaining row intact, 0 receipt, cold stats rolled back, floor unchanged)."""
        self._assert_scenario_2_missing_row_rolls_back()

        # Also verify floor remains unchanged on market.theme_signals when 1 row is missing
        import psycopg  # type: ignore[import-not-found]

        self._reset_market_theme_signals()
        src, archived = self._seed_market_theme_signals()
        plan = cat.build_live_plan_for_source(src, archived, repo_root=REPO_ROOT)
        with _connect_pg() as conn2:
            _raw_exec(conn2, "DELETE FROM market.theme_signals WHERE id = 2")
            conn2.commit()
        with self.assertRaises(psycopg.errors.CheckViolation):
            _execute_pg_release_tx(
                self.pg_conn,
                plan,
                cutoff_date="2025-01-01",
                artifact_id="art-s2-market-missing",
                checksum="sha256:" + "2" * 64,
                dataset_id="theme_signals",
                expected_count=2,
                floor_dataset_id="theme_signals",
                use_verify=False,
            )
        self.pg_conn.rollback()
        self.assertEqual(_raw_exec(self.pg_conn, "SELECT id FROM market.theme_signals"), [(1,)])
        self.assertEqual(_raw_exec(self.pg_conn, "SELECT COUNT(*) FROM market.market_retention_releases_v1")[0][0], 0)

    def test_06_spec_scenario_3_two_concurrent_runners_both_orderings(self) -> None:
        """SPEC §7 Scenario 3: Two runners concurrently executing on the same (domain, table) batch -> strictly serialized, only ONE succeeds (BOTH orderings)."""
        import psycopg  # type: ignore[import-not-found]

        # Ordering A: Runner A holds advisory lock + executes, Runner B blocks in pg_locks; Runner A COMMITS -> Runner B sees 0/mismatched rows & creates 0 duplicate receipts!
        self._reset_learning_meta_shadow()
        src, archived = self._seed_meta_shadow_pair(both=False)
        plan = cat.build_live_plan_for_source(src, archived, repo_root=REPO_ROOT)

        runner_a_ready = threading.Event()
        release_runner_a = threading.Event()
        runner_a_out: dict[str, Any] = {}
        runner_b_out: dict[str, Any] = {}

        def runner_a():
            with _connect_pg() as c1:
                def hook(_conn):
                    runner_a_ready.set()
                    release_runner_a.wait(timeout=10.0)

                runner_a_out["res"] = _execute_pg_release_tx(
                    c1,
                    plan,
                    cutoff_date="2025-01-01",
                    artifact_id="art-s3-runner-a",
                    checksum="sha256:" + "a" * 64,
                    dataset_id="meta_shadow_decisions",
                    expected_count=2,
                    before_commit_hook=hook,
                )

        def runner_b():
            with _connect_pg() as c2:
                try:
                    runner_b_out["res"] = _execute_pg_release_tx(
                        c2,
                        plan,
                        cutoff_date="2025-01-01",
                        artifact_id="art-s3-runner-b",  # Distinct artifact_id for same batch!
                        checksum="sha256:" + "b" * 64,
                        dataset_id="meta_shadow_decisions",
                        expected_count=2,
                        use_verify=False,
                    )
                except psycopg.errors.CheckViolation as exc:
                    c2.rollback()
                    runner_b_out["error"] = type(exc).__name__

        ta = threading.Thread(target=runner_a)
        ta.start()
        self.assertTrue(runner_a_ready.wait(timeout=5.0))

        tb = threading.Thread(target=runner_b)
        tb.start()
        # Prove deterministically via pg_locks that Runner B is BLOCKED waiting on Runner A's advisory lock
        self.assertTrue(_wait_for_advisory_lock_waiter(self.pg_conn), "Runner B did not block on advisory lock!")

        release_runner_a.set()
        ta.join(timeout=10.0)
        tb.join(timeout=10.0)
        self.assertFalse(ta.is_alive())
        self.assertFalse(tb.is_alive())

        self.assertEqual(runner_a_out["res"]["status"], "committed")
        self.assertEqual(runner_b_out.get("error"), "CheckViolation")
        self.assertEqual(_raw_exec(self.pg_conn, "SELECT COUNT(*) FROM learning.meta_shadow_decisions")[0][0], 0)
        self.assertEqual(_raw_exec(self.pg_conn, "SELECT artifact_id FROM learning.learning_retention_releases_v1"), [("art-s3-runner-a",)])
        stats_a = _raw_exec_dict(self.pg_conn, "SELECT archived_samples, reward_count FROM learning.meta_shadow_cold_stats_v1")[0]
        self.assertEqual((stats_a["archived_samples"], stats_a["reward_count"]), (2, 2))

        # Ordering B: Runner A holds advisory lock, Runner B blocks in pg_locks, Runner A ROLLS BACK -> Runner B succeeds cleanly!
        self._reset_learning_meta_shadow()
        src, archived = self._seed_meta_shadow_pair(both=False)
        plan = cat.build_live_plan_for_source(src, archived, repo_root=REPO_ROOT)

        runner_a2_ready = threading.Event()
        release_runner_a2 = threading.Event()
        runner_b2_out: dict[str, Any] = {}

        def runner_a2():
            with _connect_pg() as c1:
                _raw_exec(c1, plan["lockTimeoutSql"])
                _raw_exec(c1, plan["advisoryLockSql"], tuple(plan["advisoryLockParams"]))
                _raw_exec(c1, plan["rowLockSql"], (plan["rowsJson"],))
                _raw_exec(c1, plan["coldStatsSql"], (plan["coldStatsRowidsJson"],))
                runner_a2_ready.set()
                release_runner_a2.wait(timeout=10.0)
                c1.rollback()

        def runner_b2():
            with _connect_pg() as c2:
                runner_b2_out["res"] = _execute_pg_release_tx(
                    c2,
                    plan,
                    cutoff_date="2025-01-01",
                    artifact_id="art-s3-runner-b2",
                    checksum="sha256:" + "d" * 64,
                    dataset_id="meta_shadow_decisions",
                    expected_count=2,
                )

        ta2 = threading.Thread(target=runner_a2)
        ta2.start()
        self.assertTrue(runner_a2_ready.wait(timeout=5.0))

        tb2 = threading.Thread(target=runner_b2)
        tb2.start()
        self.assertTrue(_wait_for_advisory_lock_waiter(self.pg_conn), "Runner B2 did not block on advisory lock!")

        release_runner_a2.set()
        ta2.join(timeout=10.0)
        tb2.join(timeout=10.0)
        self.assertFalse(ta2.is_alive())
        self.assertFalse(tb2.is_alive())

        self.assertEqual(runner_b2_out["res"]["status"], "committed")
        self.assertEqual(_raw_exec(self.pg_conn, "SELECT COUNT(*) FROM learning.meta_shadow_decisions")[0][0], 0)
        self.assertEqual(_raw_exec(self.pg_conn, "SELECT artifact_id FROM learning.learning_retention_releases_v1"), [("art-s3-runner-b2",)])
        stats_b = _raw_exec_dict(self.pg_conn, "SELECT archived_samples, reward_count FROM learning.meta_shadow_cold_stats_v1")[0]
        self.assertEqual((stats_b["archived_samples"], stats_b["reward_count"]), (2, 2))

    def test_07_spec_scenario_4_disconnect_retry_idempotency(self) -> None:
        """SPEC §7 Scenario 4: Disconnect/retry after commit -> 0 second receipt, 0 double-counted cold stats, 0 duplicate floor; mismatched identity rejected."""
        import psycopg  # type: ignore[import-not-found]

        self._reset_learning_meta_shadow()
        src, archived = self._seed_meta_shadow_pair(both=False)
        plan = cat.build_live_plan_for_source(src, archived, repo_root=REPO_ROOT)
        aid = "art-s4-disconnect"
        checksum = "sha256:" + "e" * 64

        # Conn 1 commits and immediately disconnects (simulating lost HTTP/network response after commit)
        conn1 = _connect_pg()
        res1 = _execute_pg_release_tx(
            conn1,
            plan,
            cutoff_date="2025-01-01",
            artifact_id=aid,
            checksum=checksum,
            dataset_id="meta_shadow_decisions",
            expected_count=2,
        )
        conn1.close()
        self.assertEqual(res1["status"], "committed")

        # Conn 2 retries the exact same artifact_id & batch
        with _connect_pg() as conn2:
            res2 = _execute_pg_release_tx(
                conn2,
                plan,
                cutoff_date="2025-01-01",
                artifact_id=aid,
                checksum=checksum,
                dataset_id="meta_shadow_decisions",
                expected_count=2,
            )
            self.assertEqual(res2["status"], "idempotent_replay")
            self.assertEqual(res2["row_count"], 2)

            # Mismatched checksum for same artifact_id MUST fail closed with identity_conflict
            with self.assertRaisesRegex(ValueError, "retention_source_release_identity_conflict"):
                _execute_pg_release_tx(
                    conn2,
                    plan,
                    cutoff_date="2025-01-01",
                    artifact_id=aid,
                    checksum="sha256:" + "f" * 64,
                    dataset_id="meta_shadow_decisions",
                    expected_count=2,
                )

            # Immutability trigger blocks any direct duplicate receipt write even if SELECT were bypassed
            with self.assertRaises(psycopg.errors.RaiseException):
                _raw_exec(
                    conn2,
                    "INSERT INTO learning.learning_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count) VALUES ($1, $2, $3, $4)",
                    (aid, checksum, "meta_shadow_decisions", 2),
                )
            conn2.rollback()

        self.assertEqual(_raw_exec(self.pg_conn, "SELECT COUNT(*) FROM learning.learning_retention_releases_v1")[0][0], 1)
        stats = _raw_exec_dict(self.pg_conn, "SELECT archived_samples, reward_count, reward_sum FROM learning.meta_shadow_cold_stats_v1")[0]
        self.assertEqual((stats["archived_samples"], stats["reward_count"]), (2, 2))
        self.assertAlmostEqual(stats["reward_sum"], 0.75)

    # ── 3. ALL 3 MANDATORY MUTATION REDs (Live PG16) ──

    def _assert_locks_block_concurrent_writer_and_runner(self, *, use_locks: bool) -> None:
        """Proves BOTH advisory lock (vs 2nd runner) AND row FOR UPDATE lock (vs non-retention writer) hold under PG16."""
        import psycopg  # type: ignore[import-not-found]

        self._reset_learning_meta_shadow()
        src, archived = self._seed_meta_shadow_pair(both=False)
        plan = cat.build_live_plan_for_source(src, archived, repo_root=REPO_ROOT)

        c1 = _connect_pg()
        c_writer = _connect_pg()
        c_runner2 = _connect_pg()
        try:
            # Conn 1 starts tx and reaches post-cold-stats / pre-delete point
            _raw_exec(c1, plan["lockTimeoutSql"])
            if use_locks:
                _raw_exec(c1, plan["advisoryLockSql"], tuple(plan["advisoryLockParams"]))
                _raw_exec(c1, plan["rowLockSql"], (plan["rowsJson"],))
            _raw_exec(c1, plan["coldStatsSql"], (plan["coldStatsRowidsJson"],))

            # 1) Non-retention writer attempts concurrent UPDATE on row 2 with short lock_timeout
            writer_blocked = False
            try:
                _raw_exec(c_writer, "SET LOCAL lock_timeout = '150ms'")
                _raw_exec(
                    c_writer,
                    "UPDATE learning.meta_shadow_decisions SET counterfactual_reward = 42.0 WHERE legacy_rowid = 2",
                )
                c_writer.commit()
            except psycopg.errors.LockNotAvailable:
                writer_blocked = True
                c_writer.rollback()

            # 2) Second retention runner attempts to enter the same (domain, table) critical section
            runner2_blocked = False
            try:
                _raw_exec(c_runner2, "SET LOCAL lock_timeout = '150ms'")
                if use_locks:
                    _raw_exec(c_runner2, plan["advisoryLockSql"], tuple(plan["advisoryLockParams"]))
                else:
                    # Without advisory/row lock, runner 2 proceeds straight into reading candidate rows!
                    _raw_exec(c_runner2, plan["verifySql"], (plan["rowsJson"], "2025-01-01"))
                c_runner2.rollback()
            except psycopg.errors.LockNotAvailable:
                runner2_blocked = True
                c_runner2.rollback()

            c1.rollback()

            if not writer_blocked:
                raise AssertionError("Concurrency guard failed: non-retention UPDATE was NOT blocked by FOR UPDATE!")
            if not runner2_blocked:
                raise AssertionError("Concurrency guard failed: second retention runner was NOT blocked by advisory lock!")
        finally:
            c1.close()
            c_writer.close()
            c_runner2.close()

    def test_08_mutation_red_1_drop_advisory_and_row_locks(self) -> None:
        """Mutation RED #1: With locks -> GREEN; drop advisory + row FOR UPDATE locks -> turns RED!"""
        self._assert_locks_block_concurrent_writer_and_runner(use_locks=True)
        with self.assertRaisesRegex(AssertionError, "NOT blocked"):
            self._assert_locks_block_concurrent_writer_and_runner(use_locks=False)

    def test_09_mutation_red_2_drop_column_by_column_compare(self) -> None:
        """Mutation RED #2: With column-by-column compare -> Scenario 1 GREEN; drop compare -> Scenario 1 turns RED!"""
        self._reset_market_theme_signals()
        src, archived = self._seed_market_theme_signals()
        plan = cat.build_live_plan_for_source(src, archived, repo_root=REPO_ROOT)

        # Control: real SQL passes Scenario 1
        self._assert_scenario_1_modified_row_aborts()

        # Mutant: drop all `COALESCE(to_jsonb(...)) IS NOT DISTINCT FROM COALESCE(expected.value -> '...', 'null'::jsonb)` checks
        mutated_sql = re.sub(
            r"COALESCE\(to_jsonb\([^)]+\),\s*'null'::jsonb\)\s+IS\s+NOT\s+DISTINCT\s+FROM\s+COALESCE\(expected\.value\s*->\s*'[^']+',\s*'null'::jsonb\)",
            "TRUE",
            plan["atomicDeleteAndReceiptSql"],
        )
        self.assertNotEqual(mutated_sql, plan["atomicDeleteAndReceiptSql"])
        with self.assertRaisesRegex(AssertionError, "Scenario 1 failed"):
            self._assert_scenario_1_modified_row_aborts(atomic_sql_override=mutated_sql)

    def test_10_mutation_red_3_drop_count_check_else_minus_one(self) -> None:
        """Mutation RED #3: With `ELSE -1` count-check -> Scenario 2 GREEN; drop `ELSE -1` -> Scenario 2 turns RED!"""
        self._reset_learning_meta_shadow()
        src, archived = self._seed_meta_shadow_pair(both=False)
        plan = cat.build_live_plan_for_source(src, archived, repo_root=REPO_ROOT)

        # Control: real SQL passes Scenario 2
        self._assert_scenario_2_missing_row_rolls_back()

        # Mutant: drop `ELSE -1` count-check so receipt INSERT writes $6::bigint regardless of `del` count
        target = "CASE WHEN (SELECT COUNT(*) FROM del) = $6::bigint THEN $6::bigint ELSE -1 END"
        self.assertIn(target, plan["atomicDeleteAndReceiptSql"])
        mutated_sql = plan["atomicDeleteAndReceiptSql"].replace(target, "$6::bigint")
        self.assertNotEqual(mutated_sql, plan["atomicDeleteAndReceiptSql"])
        with self.assertRaisesRegex(AssertionError, "Scenario 2 failed"):
            self._assert_scenario_2_missing_row_rolls_back(atomic_sql_override=mutated_sql)

    # ── 4. A writer that takes no retention lock must not re-create a released key ──

    def _assert_released_key_not_recreated(self, *, concept: str, runner_first: bool, use_table_lock: bool = True) -> None:
        import psycopg  # type: ignore[import-not-found]

        self._reset_market_theme_signals()
        src, archived = self._seed_market_theme_signals()
        plan = cat.build_live_plan_for_source(src, archived, repo_root=REPO_ROOT)
        old = archived[0]
        out: dict[str, Any] = {}
        started = threading.Event()

        def writer() -> None:
            # Same statement shape as v41DataRuntime.ts UPSERT_THEME_SIGNAL_PG_SQL (registered `single_row`, no lock).
            with _connect_pg() as c2:
                try:
                    started.set()
                    _raw_exec(
                        c2,
                        "INSERT INTO market.theme_signals (date, concept, source, score, generated_at) VALUES ($1, $2, $3, 9.9, 'late')"
                        " ON CONFLICT (date, concept, source) DO UPDATE SET score = EXCLUDED.score, generated_at = EXCLUDED.generated_at",
                        (old["date"], concept, old["source"]),
                    )
                    if not runner_first:
                        time.sleep(0.5)
                    c2.commit()
                    out["writer"] = "committed"
                except psycopg.Error as exc:
                    c2.rollback()
                    out["writer"] = str(exc)

        th = threading.Thread(target=writer)

        def start_writer(_conn=None) -> None:
            th.start()
            started.wait(5.0)
            time.sleep(0.3)

        if not runner_first:
            start_writer()
        try:
            _execute_pg_release_tx(
                self.pg_conn, plan, cutoff_date="2025-01-01", artifact_id="art-late-writer", checksum="sha256:" + "e" * 64,
                dataset_id="theme_signals", expected_count=2, floor_dataset_id="theme_signals",
                use_table_lock=use_table_lock, before_commit_hook=start_writer if runner_first else None,
            )
            out["runner"] = "committed"
        except psycopg.errors.CheckViolation:
            self.pg_conn.rollback()
            out["runner"] = "rolled_back"
        th.join(10.0)
        left = _raw_exec(self.pg_conn, "SELECT COUNT(*) FROM market.theme_signals WHERE date < '2025-01-01'")[0][0]
        self.pg_conn.rollback()
        if out["runner"] == "committed" and runner_first and left != 0:
            raise AssertionError(f"released key re-created: rows_below_floor={left} {out}")
        if not runner_first and concept == old["concept"] and out["runner"] != "rolled_back":
            raise AssertionError(f"modified row was released: {out}")

    def test_12_late_writer_cannot_recreate_released_key(self) -> None:
        self._reset_market_theme_signals()
        _, archived = self._seed_market_theme_signals()
        same = archived[0]["concept"]
        for concept in (same, "never-seen"):
            for runner_first in (True, False):
                self._assert_released_key_not_recreated(concept=concept, runner_first=runner_first)
        with self.assertRaisesRegex(AssertionError, "released key re-created"):
            self._assert_released_key_not_recreated(concept=same, runner_first=True, use_table_lock=False)

    def test_13_predictions_plan_requires_and_runs_cold_stats(self) -> None:
        _raw_exec(self.pg_conn, "TRUNCATE learning.predictions, learning.prediction_cold_stats_v1 RESTART IDENTITY")
        _raw_exec(self.pg_conn, "INSERT INTO learning.predictions (stock_id, model_name, prediction_date) VALUES (1, 'M', '2024-01-02'), (1, 'M', '2024-01-03')")
        self.pg_conn.commit()
        rows = _raw_exec_dict(self.pg_conn, "SELECT * FROM learning.predictions ORDER BY id")
        self.pg_conn.rollback()
        archived = [{**r, "__cursor_key": r["id"], "__archive_date": r["prediction_date"]} for r in rows]
        src = {
            "datasetId": "predictions", "sourceDomain": "learning", "fromSql": "predictions", "selectSql": "predictions.*",
            "keyExpression": "predictions.rowid", "dateExpression": "predictions.prediction_date", "eligibilitySql": "1=1",
            "deleteTable": "predictions", "deleteKeyColumn": "rowid",
        }
        with self.assertRaisesRegex(RuntimeError, "retention_source_release_cold_stats_required:predictions"):
            cat.build_live_plan_for_source(src, archived, repo_root=REPO_ROOT)
        # The caller passes PR #937 PREDICTION_COLD_STATS_UPSERT_PG_SQL; a minimal rollup proves the wiring here.
        rollup = (
            "INSERT INTO learning.prediction_cold_stats_v1 (stock_id, model_name, archived_rows)"
            " SELECT stock_id, model_name, COUNT(*) FROM learning.predictions"
            " WHERE id IN (SELECT value::bigint FROM jsonb_array_elements_text($1::text::jsonb) AS t(value)) GROUP BY stock_id, model_name"
        )
        plan = cat.build_live_plan_for_source(src, archived, {"pgColdStatsSql": rollup}, repo_root=REPO_ROOT)
        _execute_pg_release_tx(
            self.pg_conn, plan, cutoff_date="2025-01-01", artifact_id="art-pred", checksum="sha256:" + "f" * 64,
            dataset_id="predictions", expected_count=2,
        )
        self.assertEqual(_raw_exec(self.pg_conn, "SELECT COUNT(*) FROM learning.predictions")[0][0], 0)
        self.assertEqual(_raw_exec(self.pg_conn, "SELECT archived_rows FROM learning.prediction_cold_stats_v1"), [(2,)])

    # ── 5. S1 Behavioral Guards: Cutoff Boundary (`<`) & Eligibility Predicate (+ Mutation REDs) ──

    def _seed_theme_signals_cutoff_boundary(self, cutoff_date: str = "2025-01-01") -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Seed 1 row strictly `< cutoff_date` (id=1) and 1 row `== cutoff_date` (id=2)."""
        self._reset_market_theme_signals()
        rows_data = [
            (1, "2024-12-31", "ai-server", "news", 0.85, 0.25, 3, '["2330"]', "t1", "ok", "boost", "2024-12-31 08:00:00", "2024-12-31 08:01:00"),
            (2, cutoff_date, "ev-battery", "news", 0.65, -0.1, 2, '["2317"]', "t2", "ok", "neutral", f"{cutoff_date} 08:00:00", f"{cutoff_date} 08:01:00"),
        ]
        for r in rows_data:
            _raw_exec(
                self.pg_conn,
                """INSERT INTO market.theme_signals
                   (id, date, concept, source, score, sentiment_avg, evidence_count, symbols_json,
                    top_titles, allowed_use, decision_effect, generated_at, created_at)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)""",
                r,
            )
        self.pg_conn.commit()
        archived = [
            {
                "__cursor_key": r[0],
                "__archive_date": r[1],
                "id": r[0],
                "date": r[1],
                "concept": r[2],
                "source": r[3],
                "score": r[4],
                "sentiment_avg": r[5],
                "evidence_count": r[6],
                "symbols_json": r[7],
                "top_titles": r[8],
                "allowed_use": r[9],
                "decision_effect": r[10],
                "generated_at": r[11],
                "created_at": r[12],
            }
            for r in rows_data
        ]
        src = {
            "datasetId": "theme_signals",
            "sourceDomain": "market",
            "fromSql": "theme_signals",
            "selectSql": "theme_signals.*",
            "keyExpression": "theme_signals.rowid",
            "dateExpression": "theme_signals.date",
            "eligibilitySql": "1=1",
            "deleteTable": "theme_signals",
            "deleteKeyColumn": "rowid",
            "releasedDateFloor": True,
        }
        return src, archived

    def _assert_cutoff_boundary_rejects_equal_date(
        self, *, cutoff_date: str = "2025-01-01", atomic_sql_override: str | None = None
    ) -> None:
        import psycopg  # type: ignore[import-not-found]

        src, archived = self._seed_theme_signals_cutoff_boundary(cutoff_date)
        plan_both = cat.build_live_plan_for_source(src, archived, repo_root=REPO_ROOT)

        if atomic_sql_override is None:
            v = _raw_exec_dict(self.pg_conn, plan_both["verifySql"], (plan_both["rowsJson"], cutoff_date))[0]
            self.pg_conn.rollback()
            if (int(v["expected_count"]), int(v["matched_count"])) != (2, 1):
                raise AssertionError(f"Cutoff boundary verifySql mismatch: {v}")

        caught_check_violation = False
        try:
            _execute_pg_release_tx(
                self.pg_conn,
                plan_both,
                cutoff_date=cutoff_date,
                artifact_id="art-s1-cutoff-both",
                checksum="sha256:" + "3" * 64,
                dataset_id="theme_signals",
                expected_count=2,
                floor_dataset_id="theme_signals",
                use_verify=False,
                atomic_sql_override=atomic_sql_override,
            )
        except psycopg.errors.CheckViolation:
            caught_check_violation = True
            self.pg_conn.rollback()

        if not caught_check_violation:
            raise AssertionError("Cutoff boundary guard failed: equal-to-cutoff row was NOT rejected!")

        rem = _raw_exec(self.pg_conn, "SELECT id, date FROM market.theme_signals ORDER BY id ASC")
        if rem != [(1, "2024-12-31"), (2, cutoff_date)]:
            raise AssertionError(f"Cutoff boundary guard failed: expected both rows intact, got {rem}")
        receipts = _raw_exec(self.pg_conn, "SELECT COUNT(*) FROM market.market_retention_releases_v1")[0][0]
        if receipts != 0:
            raise AssertionError(f"Cutoff boundary guard failed: expected 0 receipts/floor, got {receipts}")

    def test_14_s1_cutoff_boundary_strict_lt_and_mutation_red(self) -> None:
        """S1 Behavioral Test 1 (Cutoff Boundary): date == cutoff_date is NOT deleted; `<` -> `<=` mutation turns RED."""
        cutoff = "2025-01-01"
        # 1) Attempting to include row with date == cutoff_date fails CHECK & rolls back cleanly
        self._assert_cutoff_boundary_rejects_equal_date(cutoff_date=cutoff)

        # 2) Releasing only the row strictly `< cutoff_date` succeeds and leaves date == cutoff_date intact
        src, archived = self._seed_theme_signals_cutoff_boundary(cutoff)
        plan_lt_only = cat.build_live_plan_for_source(src, [archived[0]], repo_root=REPO_ROOT)
        res = _execute_pg_release_tx(
            self.pg_conn,
            plan_lt_only,
            cutoff_date=cutoff,
            artifact_id="art-s1-cutoff-lt-only",
            checksum="sha256:" + "4" * 64,
            dataset_id="theme_signals",
            expected_count=1,
            floor_dataset_id="theme_signals",
        )
        self.assertEqual(res["status"], "committed")
        self.assertEqual(res["row_count"], 1)
        self.assertEqual(
            _raw_exec(self.pg_conn, "SELECT id, date FROM market.theme_signals ORDER BY id ASC"),
            [(2, cutoff)],
        )

        # 3) Mutation proof: changing `< $2` to `<= $2` wrongly deletes equal-to-cutoff row -> turns RED!
        plan_both = cat.build_live_plan_for_source(src, archived, repo_root=REPO_ROOT)
        self.assertIn(" < $2", plan_both["atomicDeleteAndReceiptSql"])
        mutated_sql = plan_both["atomicDeleteAndReceiptSql"].replace(" < $2", " <= $2")
        self.assertNotEqual(mutated_sql, plan_both["atomicDeleteAndReceiptSql"])
        with self.assertRaisesRegex(AssertionError, "Cutoff boundary guard failed"):
            self._assert_cutoff_boundary_rejects_equal_date(cutoff_date=cutoff, atomic_sql_override=mutated_sql)

    def _seed_predictions_eligibility(self) -> tuple[dict[str, Any], list[dict[str, Any]], str]:
        """Seed 1 verified (eligible) row and 1 unverified (ineligible) row, both `< cutoff_date`."""
        _raw_exec(
            self.pg_conn,
            "TRUNCATE learning.predictions, learning.prediction_cold_stats_v1, learning.learning_retention_releases_v1 RESTART IDENTITY CASCADE",
        )
        _raw_exec(
            self.pg_conn,
            "INSERT INTO learning.predictions (stock_id, model_name, prediction_date, verified_at) "
            "VALUES (1, 'M', '2024-01-02', '2024-02-01 00:00:00'), (1, 'M', '2024-01-03', NULL)",
        )
        self.pg_conn.commit()
        rows = _raw_exec_dict(self.pg_conn, "SELECT * FROM learning.predictions ORDER BY id ASC")
        self.pg_conn.rollback()
        archived = [{**r, "__cursor_key": r["id"], "__archive_date": r["prediction_date"]} for r in rows]
        src = {
            "datasetId": "predictions",
            "sourceDomain": "learning",
            "fromSql": "predictions",
            "selectSql": "predictions.*",
            "keyExpression": "predictions.rowid",
            "dateExpression": "predictions.prediction_date",
            "eligibilitySql": "predictions.verified_at IS NOT NULL",
            "deleteTable": "predictions",
            "deleteKeyColumn": "rowid",
        }
        rollup = (
            "INSERT INTO learning.prediction_cold_stats_v1 (stock_id, model_name, archived_rows)"
            " SELECT stock_id, model_name, COUNT(*) FROM learning.predictions"
            " WHERE id IN (SELECT value::bigint FROM jsonb_array_elements_text($1::text::jsonb) AS t(value)) GROUP BY stock_id, model_name"
        )
        return src, archived, rollup

    def _assert_eligibility_guard_rejects_ineligible_row(self, *, atomic_sql_override: str | None = None) -> None:
        import psycopg  # type: ignore[import-not-found]

        src, archived, rollup = self._seed_predictions_eligibility()
        plan_both = cat.build_live_plan_for_source(src, archived, {"pgColdStatsSql": rollup}, repo_root=REPO_ROOT)

        if atomic_sql_override is None:
            v = _raw_exec_dict(self.pg_conn, plan_both["verifySql"], (plan_both["rowsJson"], "2025-01-01"))[0]
            self.pg_conn.rollback()
            if (int(v["expected_count"]), int(v["matched_count"])) != (2, 1):
                raise AssertionError(f"Eligibility guard verifySql mismatch: {v}")

        caught_check_violation = False
        try:
            _execute_pg_release_tx(
                self.pg_conn,
                plan_both,
                cutoff_date="2025-01-01",
                artifact_id="art-s1-elig-both",
                checksum="sha256:" + "5" * 64,
                dataset_id="predictions",
                expected_count=2,
                use_verify=False,
                atomic_sql_override=atomic_sql_override,
            )
        except psycopg.errors.CheckViolation:
            caught_check_violation = True
            self.pg_conn.rollback()

        if not caught_check_violation:
            raise AssertionError("Eligibility guard failed: ineligible row was NOT rejected!")

        rem = _raw_exec(self.pg_conn, "SELECT id, verified_at FROM learning.predictions ORDER BY id ASC")
        if len(rem) != 2 or rem[1][1] is not None:
            raise AssertionError(f"Eligibility guard failed: expected both rows intact (row 2 unverified), got {rem}")
        receipts = _raw_exec(self.pg_conn, "SELECT COUNT(*) FROM learning.learning_retention_releases_v1")[0][0]
        cold_stats = _raw_exec(self.pg_conn, "SELECT COUNT(*) FROM learning.prediction_cold_stats_v1")[0][0]
        if receipts != 0 or cold_stats != 0:
            raise AssertionError(f"Eligibility guard failed: expected 0 receipts & 0 cold stats, got receipts={receipts}, cold_stats={cold_stats}")

    def test_15_s1_eligibility_guard_and_mutation_red(self) -> None:
        """S1 Behavioral Test 2 (Eligibility Guard): ineligible unverified prediction row is NOT deleted; dropping predicate turns RED."""
        # 1) Attempting to include unverified row fails CHECK & rolls back rows, receipts, and cold stats
        self._assert_eligibility_guard_rejects_ineligible_row()

        # 2) Releasing only the eligible verified row succeeds and leaves unverified row intact
        src, archived, rollup = self._seed_predictions_eligibility()
        plan_elig_only = cat.build_live_plan_for_source(src, [archived[0]], {"pgColdStatsSql": rollup}, repo_root=REPO_ROOT)
        res = _execute_pg_release_tx(
            self.pg_conn,
            plan_elig_only,
            cutoff_date="2025-01-01",
            artifact_id="art-s1-elig-only",
            checksum="sha256:" + "6" * 64,
            dataset_id="predictions",
            expected_count=1,
        )
        self.assertEqual(res["status"], "committed")
        self.assertEqual(res["row_count"], 1)
        self.assertEqual(
            _raw_exec(self.pg_conn, "SELECT id, verified_at FROM learning.predictions ORDER BY id ASC"),
            [(2, None)],
        )
        self.assertEqual(_raw_exec(self.pg_conn, "SELECT archived_rows FROM learning.prediction_cold_stats_v1"), [(1,)])

        # 3) Mutation proof: dropping the eligibility predicate wrongly deletes the unverified row -> turns RED!
        plan_both = cat.build_live_plan_for_source(src, archived, {"pgColdStatsSql": rollup}, repo_root=REPO_ROOT)
        elig_clause = 'AND (learning."predictions".verified_at IS NOT NULL)'
        self.assertIn(elig_clause, plan_both["atomicDeleteAndReceiptSql"])
        mutated_sql = plan_both["atomicDeleteAndReceiptSql"].replace(elig_clause, "AND (TRUE)")
        self.assertNotEqual(mutated_sql, plan_both["atomicDeleteAndReceiptSql"])
        with self.assertRaisesRegex(AssertionError, "Eligibility guard failed"):
            self._assert_eligibility_guard_rejects_ineligible_row(atomic_sql_override=mutated_sql)

    # ── 6. Live SHA-256 Lockfile Write / Verify ──

    def test_11_sha_lockfile_write_or_verify(self) -> None:
        entries = cat.build_sha_lock_entries(REPO_ROOT)
        if os.environ.get("WRITE_CARD798_SHA_LOCK") == "1":
            write_parity_sha_lockfile(LOCKFILE_PATH, entries)
        errs = verify_parity_sha_lockfile(LOCKFILE_PATH, entries)
        self.assertEqual(errs, [], f"SHA lockfile mismatch: {errs}")


if __name__ == "__main__":
    unittest.main()
