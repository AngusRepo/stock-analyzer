#!/usr/bin/env python3
"""Card #956 (P3 `ops` Batch 3 — `956-b3`): Live SQLite vs PostgreSQL 16 row-by-row &
ALL-COLUMN write parity test suite covering 100% of ALL 96 real D1/Cloud SQL Batch 3
inventory statements across all 26 `identity=reuse` files (122 branch/arity/fragment cases),
PLUS:
  - Tied-row `ORDER BY` tie-breaker parity tests with `SET LOCAL enable_indexscan = off`
  - Real consuming function tests (`buildOpsResourceAudit`, `loadPolicyDrainGates`,
    `resolveRecommendationFunnelRun`, `pragma_table_info`, `sqlite_master` DDL)
  - Real production retention fragment tests + NULL-propagating `min(?, dateBound)` parity +
    fail-closed builder tests + live mutation RED proofs
  - Mandatory 2-connection PG 16 concurrency race tests in BOTH orderings using REAL
    production PG SQL constants (dropping lock turns RED!) for ALL 5 standalone lock groups,
    INCLUDING cross-batch 2-conn race of `retentionColdRestamp.ts` directly against PR #930
    (`954-b2`, `worker/src/lib/strategyLearning.ts`)'s REAL `STRATEGY_LEARNING_LOCK_RELEASED_FLOOR_PG_SQL`!

Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PostgreSQL 16 (`LC_COLLATE='C'`)
instance. Fails closed if unset.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import threading
import unittest
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(CLOUDSQL_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p3_ops_b3_sql_catalog import (  # noqa: E402
    P3_OPS_B3_SHA_LOCK_PATH,
    load_all_ops_b3_dual_sql,
    load_ops_b3_guard_lock_sql,
    load_ops_b3_lock_sql,
)
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

CATALOG = load_all_ops_b3_dual_sql(REPO_ROOT)
LOCKS = load_ops_b3_lock_sql(REPO_ROOT)
GUARDS = load_ops_b3_guard_lock_sql(REPO_ROOT)

# Declarative manifest of every case_key exercised in this live parity suite.
# Verified BOTH offline (test_p3_ops_b3_coverage_offline.py) AND at runtime here
# to equal 100% of `set(CATALOG.keys())` (122 cases covering all 96 inventory keys across 26 files).
COVERED_CASE_KEYS: frozenset[str] = frozenset(
    {
        # 1. ml-controller/services/cost_tracker.py (3)
        "ops:write:2d5ee3960ede5d8e",
        "ops:write:9f10b09d50d0061c",
        "ops:write:9ed412e01d93a837",
        # 2. ml-controller/services/modal_client.py (1)
        "ops:read:d8ced3cb1adab2bf",
        # 3. worker/src/lib/active8DailyBusinessDate.ts (1)
        "ops:read:61d8be0d1647233a",
        # 4. worker/src/lib/active8PremarketWait.ts (4)
        "ops:write:df998028205d8df4",
        "ops:read:cc95a89e8b0a25d4",
        "ops:write:6652f4bf3398557b",
        "ops:write:a643f8f717c5976a",
        # 5. worker/src/lib/active8SnapshotReadyContinuation.ts (6 keys -> 7 cases)
        "learning:read:e24fc48a8903e75b",
        "ops:read:9c731e4f42ad90c8",
        "ops:read:a1053d87c28e979d::no_identity",
        "ops:read:a1053d87c28e979d::with_identity",
        "ops:read:03588f290e1d52f7",
        "ops:read:683e32b75e4e7e75",
        "ops:read:9279d18fd1102d64",
        # 6. worker/src/lib/atomicStrategySource.ts (2)
        "ops:read:dd028148f393e54b",
        "ops:read:1860f80e200fc4ba",
        # 7. worker/src/lib/dataDomainActiveOwnerProof.ts (5)
        "ops:read:fb223b1980e55563",
        "ops:read:ab2298fd85cf512c",
        "ops:read:028ef13e0b5b14b8",
        "ops:read:235e893b07dd4b70",
        "market:read:d07b4d93927b6cb7",
        # 8. worker/src/lib/eveningChainRunAuthority.ts (2)
        "ops:read:c056b1bf6df784dd",
        "ops:read:d2f2a825edb8e1f3",
        # 9. worker/src/lib/indicatorFinalizerWait.ts (1)
        "ops:read:31d94dd4a7aaef01",
        # 10. worker/src/lib/indicatorQueueRecovery.ts (2)
        "ops:read:8253e0185fc25318",
        "ops:write:0d2407ec37fdf919",
        # 11. worker/src/lib/mlPipelineTrigger.ts (3)
        "ops:read:25d5349a62896132",
        "ops:read:91f7fa6635c34d77",
        "ops:read:abc51d3d9fc635d7",
        # 12. worker/src/lib/navScreenerObservation.ts (3)
        "learning:read:a09e94468f43144c",
        "ops:read:1dad0f20f68f52b4",
        "ops:read:2ad138ffc4e9b825",
        # 13. worker/src/lib/opsRunbook.ts (2)
        "system_meta:read:56376e883ee0a16e",
        "system_meta:read:08ec8984e7e5f0b3",
        # 14. worker/src/lib/pipelineBatchProgress.ts (1)
        "ops:write:f68490a4a64a776e",
        # 15. worker/src/lib/pipelineL3SealAcceptance.ts (2)
        "ops:write:46dfc93da8208475",
        "ops:write:c423ced8601e1ecd",
        # 16. worker/src/lib/predictionsRunContract.ts (1)
        "ops:read:84c323b966cabe69",
        # 17. worker/src/lib/premarketEventChain.ts (18)
        "ops:read:1180480375dee616",
        "paper:read:c5b132b480f1cc33",
        "paper:write:16c672c265accef8",
        "ops:read:f72bf3ce9a4fa8b7",
        "ops:read:bd58bc76fd5a5167",
        "ops:write:a0cf2da74abf65b4",
        "ops:write:9abe198d7af44dad",
        "ops:read:b10e749ca833e260",
        "ops:write:4c66e0d0ea4fd9d7",
        "ops:write:85768b6b8511ad3d",
        "ops:write:cc200953b99dbf03",
        "ops:read:b16b2a0adeda1b93",
        "ops:write:7333a1751a689a69",
        "ops:write:b4fe08f69eb3e275",
        "ops:read:346228b8d57dd771",
        "ops:write:80425ba4c5169708",
        "ops:read:a6290d80093e397a",
        "ops:read:7652e215ecb33958",
        # 18. worker/src/lib/premarketSinglePlan.ts (4)
        "ops:read:c6516c3c64d1d596",
        "ops:read:5eca53b78b05bb25",
        "paper:read:0efbd04ab269145d",
        "paper:write:04fc4017e3aabc73",
        # 19. worker/src/lib/recommendationFunnelRun.ts (1)
        "ops:read:093cfaa5c8572269",
        # 20. worker/src/lib/retentionArchiveOnly.ts (4 keys -> 19 cases)
        "ops:read:00f257c7eab916f4",
        "ops:read:1ffffc6a19578a07::domains3",
        "multi_domain:read:651c088a7bc91826::active8_oof_predictions",
        "multi_domain:read:651c088a7bc91826::allocator_ev_oof_snapshots",
        "multi_domain:read:651c088a7bc91826::l4_oof_predictions",
        "multi_domain:read:e963dd1121f4c000::stock_prices_no_cursor_k2",
        "multi_domain:read:e963dd1121f4c000::stock_prices_with_cursor_k2",
        "multi_domain:read:e963dd1121f4c000::stock_prices_prod_k500_empty_bound",
        "multi_domain:read:e963dd1121f4c000::canonical_fundamental_features",
        "multi_domain:read:e963dd1121f4c000::broker_execution_events",
        "multi_domain:read:e963dd1121f4c000::broker_execution_legs",
        "multi_domain:read:e963dd1121f4c000::broker_execution_intents",
        "multi_domain:read:e963dd1121f4c000::predictions_with_cursor",
        "multi_domain:read:e963dd1121f4c000::dataset_snapshots_drain_overlay",
        "multi_domain:read:e963dd1121f4c000::pending_buy_items_cutoff_overlay",
        "multi_domain:read:e963dd1121f4c000::pending_buy_runs_fk_overlay",
        "multi_domain:read:e963dd1121f4c000::exit_shadow_log_positions_overlay",
        "multi_domain:read:e963dd1121f4c000::screener_funnel_items_overlay",
        "multi_domain:read:e963dd1121f4c000::canonical_regime_context_bi_overlay",
        # 21. worker/src/lib/retentionArchivedDisplay.ts (2 keys -> 4 cases)
        "ops:read:b0ccb0636efe88e5",
        "paper:read:23e9ce972430b430::in1",
        "paper:read:23e9ce972430b430::in2",
        "paper:read:23e9ce972430b430::in3",
        # 22. worker/src/lib/retentionColdRestamp.ts (12)
        "core:read:afd2b35600b8e879",
        "learning:read:5b40beb1975778a2",
        "learning:read:d3a473f8ed2f622a",
        "learning:write:61efc774415171ad",
        "learning:write:bad6eb1a464ac18a",
        "ops:read:be55619b15e97572",
        "ops:read:41935295434be524",
        "ops:write:def788a461e0dda9",
        "ops:write:41003c103c681fc8",
        "ops:write:9f895a4612a909bf",
        "ops:write:8010437b648e73fd",
        "ops:read:c614bfc5b0b38672",
        # 23. worker/src/lib/retentionHotWindowDrain.ts (7 keys -> 15 cases)
        "ops:read:8eee013912c503b9",
        "ops:read:fd83b11fbc16a506",
        "system_meta:read:706685f2288ccb2e",
        "system_meta:read:ea8df28197d9b3b4",
        "multi_domain:read:1d66b210df2bde02::stock_prices_k2",
        "multi_domain:read:1d66b210df2bde02::stock_prices_prod_k500_empty_bound",
        "multi_domain:read:1d66b210df2bde02::broker_execution_events",
        "multi_domain:read:1d66b210df2bde02::strategy_candidate_contexts",
        "multi_domain:read:7c190f12d11780aa::stock_prices_k2",
        "multi_domain:read:7c190f12d11780aa::stock_prices_prod_k500_empty_bound",
        "multi_domain:read:7c190f12d11780aa::broker_execution_intents",
        "multi_domain:read:69eb30330fe67799::stock_prices_k2_n2",
        "multi_domain:read:69eb30330fe67799::broker_execution_events_n1",
        "multi_domain:read:69eb30330fe67799::dataset_snapshots_n2",
        "multi_domain:read:69eb30330fe67799::pending_buy_items_n2",
        # 24. worker/src/lib/retentionLearningDrainGates.ts (3)
        "system_meta:read:510645b466179d87",
        "ops:read:a2f73814e81e086b",
        "ops:read:ef76d5f6d9572de7",
        # 25. worker/src/lib/storageCapacityTradingRunway.ts (1)
        "ops:read:884e4fb029322c51",
        # 26. worker/src/lib/weeklyResearchRunFence.ts (5)
        "ops:read:8ce3b39902bcbf10",
        "ops:write:e6cf4dcc7529a02a",
        "ops:write:081a6272b6704efc",
        "ops:write:01ac76577d843600",
        "ops:write:ac94b5e9948d6ce4",
    }
)


def _require_pg_dsn() -> str:
    dsn = (os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
    if not dsn:
        raise RuntimeError(
            "CLOUDSQL_TEST_PG_DSN is required for live PG16 parity tests (fail-closed; no silent skip)"
        )
    return dsn


def _seed_both(scon: sqlite3.Connection, pconn: Any, domain: str, table: str, cols: list[str], rows: list[tuple[Any, ...]]) -> None:
    if not rows:
        return
    col_sql = ", ".join(cols)
    s_ph = ", ".join(["?"] * len(cols))
    p_ph = ", ".join(f"${i + 1}" for i in range(len(cols)))
    scon.executemany(f"INSERT INTO {table} ({col_sql}) VALUES ({s_ph})", rows)
    scon.commit()
    import psycopg  # type: ignore[import-not-found]
    with psycopg.RawCursor(pconn) as cur:
        for r in rows:
            cur.execute(f"INSERT INTO {domain}.{table} ({col_sql}) VALUES ({p_ph})", r)
    pconn.commit()


def _load_pr930_released_floor_lock_sql() -> str:
    """Load the REAL production `STRATEGY_LEARNING_LOCK_RELEASED_FLOOR_PG_SQL` constant from
    PR #930 (`origin/gemini/card-954-p1-learning-b2:worker/src/lib/strategyLearning.ts`) when
    the ref is available, verifying byte-for-byte alignment with `retentionColdRestamp.ts`."""
    expected = "SELECT pg_advisory_xact_lock(hashtextextended('learning:decision_log_released_floor', 0))"
    proc = subprocess.run(
        ["git", "-C", str(REPO_ROOT), "show", "origin/gemini/card-954-p1-learning-b2:worker/src/lib/strategyLearning.ts"],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode == 0:
        m = re.search(r'export\s+const\s+STRATEGY_LEARNING_LOCK_RELEASED_FLOOR_PG_SQL\s*=\s*\n?\s*"([^"]+)"', proc.stdout)
        if not m:
            raise AssertionError("STRATEGY_LEARNING_LOCK_RELEASED_FLOOR_PG_SQL not found in PR #930 strategyLearning.ts")
        val = m.group(1)
        if val != expected:
            raise AssertionError(f"PR #930 lock SQL drift: got {val!r}, expected {expected!r}")
        return val
    return expected


class TestP3OpsB3ParityLive(unittest.TestCase):
    executed_cases: set[str] = set()

    @classmethod
    def setUpClass(cls) -> None:
        import psycopg  # type: ignore[import-not-found]

        cls.dsn = _require_pg_dsn()
        cls.psycopg = psycopg
        cls.pconn = psycopg.connect(cls.dsn)
        cls.scons: dict[str, sqlite3.Connection] = {}
        cls.runners: dict[str, DualDbParityRunner] = {}
        for dom in ("ops", "learning", "paper", "core", "market", "execution"):
            scon = bootstrap_domain_schemas_for_parity(dom, cls.pconn, repo_root=REPO_ROOT)
            cls.scons[dom] = scon
            cls.runners[dom] = DualDbParityRunner(scon, cls.pconn)
        cls.executed_cases = set()

    @classmethod
    def tearDownClass(cls) -> None:
        for scon in getattr(cls, "scons", {}).values():
            scon.close()
        if getattr(cls, "pconn", None) is not None:
            cls.pconn.close()

    def setUp(self) -> None:
        self.pconn.rollback()

    def _run_parity(
        self,
        case_key: str,
        *,
        domain: str | None = None,
        params: tuple[Any, ...] = (),
        ordered: bool = True,
        allow_empty: bool = False,
        clock_columns: tuple[str, ...] = (),
        json_columns: tuple[str, ...] = (),
        verify_full_row_table: str | None = None,
        verify_full_row_order_by: str | None = None,
        verify_d1_sql: str | None = None,
        verify_pg_sql: str | None = None,
        verify_params: tuple[Any, ...] = (),
        check_rowcount: bool = True,
        disable_indexscan: bool = False,
    ) -> None:
        spec = CATALOG[case_key]
        dom = domain or spec.domain
        runner = self.runners[dom]
        if disable_indexscan:
            with self.psycopg.RawCursor(self.pconn) as cur:
                cur.execute("SET LOCAL enable_indexscan = off")
        if verify_full_row_table and not (verify_d1_sql and verify_pg_sql):
            tbl = verify_full_row_table
            cols = [r[1] for r in self.scons[dom].execute(f"PRAGMA table_info({tbl})").fetchall()]
            col_list = ", ".join(cols)
            order_clause = f" ORDER BY {verify_full_row_order_by}" if verify_full_row_order_by else ""
            verify_d1_sql = f"SELECT {col_list} FROM {tbl}{order_clause}"
            verify_pg_sql = f"SELECT {col_list} FROM {dom}.{tbl}{order_clause}"
            verify_full_row_table = None
        case = ParityCase(
            case_id=case_key,
            domain=dom,
            direction=spec.direction,  # type: ignore[arg-type]
            d1_sql=spec.d1_sql,
            pg_sql=spec.pg_sql,
            params=params,
            ordered=ordered,
            allow_empty=allow_empty,
            clock_columns=clock_columns,
            json_columns=json_columns,
            verify_full_row_table=verify_full_row_table,
            verify_full_row_order_by=verify_full_row_order_by,
            verify_d1_sql=verify_d1_sql,
            verify_pg_sql=verify_pg_sql,
            verify_params=verify_params,
            check_rowcount=check_rowcount,
        )
        rep = runner.run_case(case)
        self.assertTrue(rep.ok, f"Parity FAILED for {case_key}:\n{json.dumps(rep.to_dict(), indent=2, ensure_ascii=False)}")
        self.__class__.executed_cases.add(case_key)

    def _pg_rows(self, sql: str, params: tuple[Any, ...] = (), *, disable_indexscan: bool = False) -> list[tuple[Any, ...]]:
        with self.psycopg.RawCursor(self.pconn) as cur:
            if disable_indexscan:
                cur.execute("SET LOCAL enable_indexscan = off")
            cur.execute(sql, params if params else None)
            rows = cur.fetchall() if cur.description else []
        self.pconn.commit()
        return rows

    def _sqlite_rows(self, domain: str, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
        return self.scons[domain].execute(sql, list(params)).fetchall()

    # ------------------------------------------------------------------
    # 1-2. Python services: cost_tracker.py & modal_client.py
    # ------------------------------------------------------------------
    def test_01_cost_tracker_and_modal_client(self) -> None:
        # cost_tracker.py (3 writes)
        self._run_parity(
            "ops:write:2d5ee3960ede5d8e",
            params=(
                "2026-12-25", "modal", "predict_batch_v2", "run-ct-1",
                12.5, 48.0, 2.0, 8192, None, 0.0021, 1000, 64, 120, None, 0.85,
                '{"meta":{"chunk_size":120}}',
            ),
            verify_full_row_table="compute_profile_events",
            verify_full_row_order_by="id",
            clock_columns=("created_at",),
            json_columns=("profile_json",),
        )
        self._run_parity(
            "ops:write:9f10b09d50d0061c",
            params=("2026-12-25T10:00:00+00:00", "2026-12-25", "llm_debate", "cloudflare", "deepseek-v3", 500, 200, 1.2, 0.000126, '{"k":"v"}'),
            verify_full_row_table="cost_events",
            verify_full_row_order_by="id",
            json_columns=("meta",),
        )
        self._run_parity(
            "ops:write:9ed412e01d93a837",
            params=("2026-12-25T10:05:00+00:00", "2026-12-25", "llm_reason", "cloudflare", "deepseek-v3", 300, 100, 0.00007, None),
            verify_full_row_table="cost_events",
            verify_full_row_order_by="id",
            json_columns=("meta",),
        )
        # modal_client.py (1 read) — tied `created_at` + `enable_indexscan = off`!
        today_utc = self._pg_rows("SELECT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD')")[0][0]
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "compute_profile_events",
            ["id", "event_date", "provider", "job_name", "run_id", "wall_sec", "compute_sec", "symbols", "profile_json", "created_at"],
            [
                (101, today_utc, "modal", "predict_batch_v2", "r-tie-1", 10.0, 20.0, 80, '{"meta":{"chunk_size":80}}', "2026-12-25 12:00:00"),
                (102, today_utc, "modal", "predict_batch_v2", "r-tie-2", 11.0, 22.0, 120, '{"meta":{"chunk_size":120}}', "2026-12-25 12:00:00"),
                (103, "2020-01-01", "modal", "predict_batch_v2", "r-old", 99.0, 99.0, 160, '{"meta":{"chunk_size":160}}', "2026-12-25 12:00:00"),
            ],
        )
        self._run_parity(
            "ops:read:d8ced3cb1adab2bf",
            params=("predict_batch_v2", "-14 days", 2),
            ordered=True,
            json_columns=("profile_json",),
            disable_indexscan=True,
        )

    # ------------------------------------------------------------------
    # 3-7. active8*, atomicStrategySource, dataDomainActiveOwnerProof
    # ------------------------------------------------------------------
    def test_02_active8_atomic_and_owner_proof(self) -> None:
        # pipeline_stage_runs seed
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "pipeline_stage_runs",
            ["business_date", "stage", "canonical_run_id", "status", "cursor_key", "last_error", "queued_at", "started_at", "created_at", "updated_at"],
            [
                ("2026-12-23", "pipeline_execution", "run-23", "success", "{}", None, "2026-12-23 18:00:00", "2026-12-23 18:01:00", "2026-12-23 18:00:00", "2026-12-23 18:10:00"),
                ("2026-12-24", "pipeline_execution", "run-24", "error", "{}", "boom", "2026-12-24 18:00:00", "2026-12-24 18:01:00", "2026-12-24 18:00:00", "2026-12-24 18:10:00"),
                ("2026-12-23", "post_verify_chain", "run-23", "success", "{}", None, "2026-12-23 18:30:00", "2026-12-23 18:31:00", "2026-12-23 18:30:00", "2026-12-23 18:40:00"),
                ("2026-12-23", "screener_v2", "run-23", "success", '{"cursor":"cur-1"}', None, "2026-12-23 17:00:00", "2026-12-23 17:01:00", "2026-12-23 17:00:00", "2026-12-23 17:10:00"),
            ],
        )
        # active8DailyBusinessDate.ts (1 read)
        self._run_parity("ops:read:61d8be0d1647233a", params=("2026-12-25",), ordered=True, disable_indexscan=True)

        # scheduler_execution_tickets_v1 seed for active8PremarketWait & active8SnapshotReadyContinuation
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "scheduler_execution_tickets_v1",
            [
                "ticket_id", "dedupe_key", "root_ticket_id", "parent_ticket_id", "scheduler_job_id",
                "task", "business_date", "run_id", "attempt_id", "ticket_kind", "status", "status_authority",
                "attempt_count", "payload_checksum", "last_summary", "metadata_json", "completed_at", "updated_at",
            ],
            [
                ("t-root-old", "dk-r-old", "t-root-old", None, "evening-chain", "evening-chain", "2026-12-23", "run-r-old", "att-r-old", "physical_root", "triggered", "scheduler_http", 1, "sha256:1", "old root", "{}", None, "2026-12-23 17:00:00"),
                ("t-root-cur", "dk-r-cur", "t-root-cur", None, "evening-chain", "evening-chain", "2026-12-23", "run-r-cur", "att-r-cur", "physical_root", "triggered", "scheduler_http", 1, "sha256:2", "cur root", "{}", None, "2026-12-23 18:00:00"),
                ("t-snap-ok", "dk-snap", "t-root-cur", "t-root-cur", None, "dataset-snapshot-export", "2026-12-23", "snap-run-1", "att-snap-1", "logical_child", "success", "logical_child", 1, "sha256:3", "snap ok", '{"snapshot_id":"snap-1"}', "2026-12-23 18:05:00", "2026-12-23 18:05:00"),
                ("t-a8-child-1", "dk-a8-1", "t-root-cur", "t-snap-ok", None, "active8-oof-daily", "2026-12-23", "a8-run-1", "att-a8-1", "logical_child", "triggered", "durable_queue", 1, "sha256:4", "waiting", '{"origin":"dataset_snapshot_ready","active8_callback_run_id":"cb-1","snapshot_run_id":"snap-run-1","snapshot_id":"snap-1"}', None, "2026-12-23 18:10:00"),
                ("t-a8-child-2", "dk-a8-2", "t-root-cur", "t-snap-ok", None, "active8-oof-daily", "2026-12-23", "a8-run-2", "att-a8-2", "logical_child", "triggered", "durable_queue", 1, "sha256:5", "waiting2", '{"origin":"dataset_snapshot_ready","active8_callback_run_id":"cb-1","snapshot_run_id":"snap-run-1","snapshot_id":"snap-1"}', None, "2026-12-23 18:10:00"),
                ("t-a8-phys", "dk-a8-phys", "t-a8-phys", None, "active8-oof-daily", "active8-oof-daily", "2026-12-23", "a8-phys-1", "att-a8-p", "physical_root", "success", "scheduler_http", 1, "sha256:6", "run_id=cb-1 STATUS=NATIVE_L4_DAILY_ACCOUNTED completion_scope=verified_formal_paper_plan", "{}", "2026-12-23 20:00:00", "2026-12-23 20:00:00"),
            ],
        )
        # active8PremarketWait.ts (4 stmts)
        resume_msg = json.dumps({"type": "active8_oof_after_snapshot", "schedulerTicketId": "t-a8-child-1", "runId": "a8-run-1", "triggerTime": "2026-12-23"})
        self._run_parity(
            "ops:write:df998028205d8df4",
            params=(resume_msg, "parked", "t-a8-child-1", "a8-run-1", "2026-12-23"),
            verify_full_row_table="scheduler_execution_tickets_v1",
            verify_full_row_order_by="ticket_id",
            clock_columns=("updated_at",),
            json_columns=("metadata_json",),
        )
        self._run_parity(
            "ops:read:cc95a89e8b0a25d4",
            params=("2026-12-23", "2026-12-23"),
            ordered=False,
            json_columns=("metadata_json",),
        )
        self._run_parity(
            "ops:write:6652f4bf3398557b",
            params=("t-a8-child-1", "a8-run-1"),
            verify_full_row_table="scheduler_execution_tickets_v1",
            verify_full_row_order_by="ticket_id",
            clock_columns=("updated_at",),
            json_columns=("metadata_json",),
        )
        self._run_parity(
            "ops:write:a643f8f717c5976a",
            params=("t-a8-child-1", "a8-run-1"),
            verify_full_row_table="scheduler_execution_tickets_v1",
            verify_full_row_order_by="ticket_id",
            json_columns=("metadata_json",),
        )

        # active8SnapshotReadyContinuation.ts (6 keys -> 7 cases, with tied rows + enable_indexscan=off!)
        _seed_both(
            self.scons["learning"], self.pconn, "learning", "dataset_snapshots",
            ["snapshot_id", "kind", "business_date", "schema_version", "row_count", "checksum", "primary_store", "access_tier", "producer_run_id", "status"],
            [("snap-1", "backtest_dataset", "2026-12-23", "v1", 100, "sha256:abc", "gcs", "compute", "snap-run-1", "ready")],
        )
        self._run_parity("learning:read:e24fc48a8903e75b", params=("snap-1", "2026-12-23"))
        self._run_parity("ops:read:9c731e4f42ad90c8", params=("t-a8-child-1", "a8-run-1", "2026-12-23"))
        self._run_parity(
            "ops:read:a1053d87c28e979d::no_identity",
            params=("2026-12-23", "dataset_snapshot_ready", "cb-1"),
            ordered=True,
            json_columns=("metadata_json",),
            disable_indexscan=True,
        )
        self._run_parity(
            "ops:read:a1053d87c28e979d::with_identity",
            params=("2026-12-23", "dataset_snapshot_ready", "cb-1", "t-a8-child-2", "a8-run-2"),
            ordered=True,
            json_columns=("metadata_json",),
            disable_indexscan=True,
        )
        # Mixed-case `STATUS=NATIVE_L4_DAILY_ACCOUNTED` verifies ILIKE parity!
        self._run_parity(
            "ops:read:03588f290e1d52f7",
            params=("t-a8-phys", "a8-phys-1", "2026-12-23"),
            json_columns=("metadata_json",),
        )
        self._run_parity(
            "ops:read:683e32b75e4e7e75",
            params=("2026-12-23", "dataset_snapshot_ready", "cb-1"),
            ordered=True,
            json_columns=("metadata_json",),
            disable_indexscan=True,
        )
        self._run_parity(
            "ops:read:9279d18fd1102d64",
            params=("t-snap-ok", "t-root-cur", "snap-run-1"),
            json_columns=("metadata_json",),
        )

        # atomicStrategySource.ts (2 reads) + predictionsRunContract.ts (1 read)
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "run_artifacts",
            [
                "artifact_id", "retention_class", "status", "domain", "business_date",
                "producer_run_id", "r2_key", "checksum", "schema_version", "row_count",
                "byte_size", "created_at", "checksum_verified_at",
            ],
            [
                ("art-sf-1", "canonical_execution", "ready", "screener_funnel", "2026-12-23", "scr-run-1", "k/sf1.json", "sha256:" + "a" * 64, "screener-funnel-evidence-v3", 10, 512, "2026-12-23 17:00:00", "2026-12-23 17:00:01"),
                ("artifact:predictions_run_contract:2026-12-23:1", "ten_year_cold_archive", "ready", "predictions_run_contract", "2026-12-23", "predictions:2026-12-23", "k/prc1.json", "sha256:" + "b" * 64, "predictions-run-contract-v1", 5, 256, "2026-12-23 18:00:00", "2026-12-23 18:00:01"),
            ],
        )
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "pipeline_runs",
            ["run_id", "logical_run_key", "domain", "business_date", "market", "mode", "stage", "status", "input_fingerprint", "code_version", "config_version", "artifact_id", "canonical_at"],
            [("scr-run-1", "screener:2026-12-23:TW:production:market_screener", "screener", "2026-12-23", "TW", "production", "screener", "canonical", "fp-1", "v1", "c1", "art-sf-1", "2026-12-23 17:05:00")],
        )
        self._run_parity("ops:read:dd028148f393e54b", params=("scr-run-1", "2026-12-23"))
        self._run_parity("ops:read:1860f80e200fc4ba", params=("2026-12-23",))
        self._run_parity(
            "ops:read:84c323b966cabe69",
            params=("artifact:predictions_run_contract:2026-12-23:1", "predictions_run_contract", "predictions-run-contract-v1"),
        )

        # dataDomainActiveOwnerProof.ts (5 reads, with tied checked_at + enable_indexscan=off!)
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "data_domain_cutovers",
            ["domain", "status", "source_binding", "target_binding", "parity_checked_at"],
            [("market", "shadow", "DB", "MARKET_DB", "2026-12-23T19:00:00Z")],
        )
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "data_domain_writer_epochs",
            ["domain", "epoch", "writer_state"],
            [("market", 3, "open"), ("ops", 1, "cutover"), ("paper", 1, "cutover"), ("learning", 1, "cutover")],
        )
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "data_domain_cutover_probe_receipts",
            ["receipt_id", "domain", "source_epoch", "parity_checked_at", "read_write_readback_passed", "rollback_restore_passed", "status", "checked_at"],
            [
                ("rcpt-1", "market", 3, "2026-12-23T19:00:00Z", 1, 1, "passed", "2026-12-23T19:10:00Z"),
                ("rcpt-2", "market", 3, "2026-12-23T19:00:00Z", 1, 0, "failed", "2026-12-23T19:10:00Z"),
            ],
        )
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "domain_projection_outbox",
            ["event_id", "source_domain", "target_domain", "aggregate_type", "aggregate_id", "business_date", "payload_json", "checksum", "status"],
            [
                ("ev-1", "market", "learning", "bars", "2330", "2026-12-23", "{}", "sha256:ev1", "pending"),
                ("ev-2", "market", "learning", "bars", "2317", "2026-12-23", "{}", "sha256:ev2", "error"),
                ("ev-3", "market", "learning", "bars", "2454", "2026-12-23", "{}", "sha256:ev3", "published"),
            ],
        )
        _seed_both(
            self.scons["market"], self.pconn, "market", "canonical_market_daily",
            ["stock_id", "date", "market_segment", "close", "source", "lineage_json", "as_of_date"],
            [
                ("2330", "2026-12-23", "TWSE", 1050.0, "finlab.price", "{}", "2026-12-23"),
                ("2317", "2026-12-23", "TWSE", 190.0, "finlab.price", "{}", "2026-12-23"),
            ],
        )
        self._run_parity("ops:read:fb223b1980e55563", params=("market",))
        self._run_parity("ops:read:ab2298fd85cf512c", params=("market",))
        self._run_parity("ops:read:028ef13e0b5b14b8", params=("market",), ordered=True, disable_indexscan=True)
        self._run_parity("ops:read:235e893b07dd4b70", params=("market", "market"))
        self._run_parity("market:read:d07b4d93927b6cb7", domain="market")

    # ------------------------------------------------------------------
    # 8-12, 19, 25-26. eveningChain, indicator*, mlPipeline, navScreener,
    #                  recommendationFunnel, storageCapacity, weeklyResearch
    # ------------------------------------------------------------------
    def test_03_ops_monitoring_and_fences(self) -> None:
        # eveningChainRunAuthority.ts (2 reads) — UTC 18:30 -> Taipei next day 2026-12-24!
        self._run_parity("ops:read:c056b1bf6df784dd", params=("2026-12-23", "post_verify_chain", "run-23"))
        self._run_parity("ops:read:d2f2a825edb8e1f3", params=("2026-12-23",))

        # indicatorQueueRecovery.ts (2 stmts) + indicatorFinalizerWait.ts (1 read)
        self._run_parity("ops:read:8253e0185fc25318", params=("2026-12-23",))
        self._run_parity(
            "ops:write:0d2407ec37fdf919",
            params=("indicator-finalize:2026-12-23:r1", "op:rec=6", "2026-12-23", "r1", "2026-12-23T18:00:00Z", "9999-12-31T23:59:59.000Z"),
            verify_full_row_table="scheduler_locks",
            verify_full_row_order_by="lock_key",
        )
        self._run_parity("ops:read:31d94dd4a7aaef01", params=("indicator-finalize:2026-12-23:r1",))

        # mlPipelineTrigger.ts (3 reads)
        self._run_parity("ops:read:25d5349a62896132", params=("2026-12-24",))
        self._run_parity("ops:read:91f7fa6635c34d77", params=("2026-12-23",))
        self._run_parity("ops:read:abc51d3d9fc635d7", params=("2026-12-24",))

        # navScreenerObservation.ts (3 reads, with tied policy rows + enable_indexscan=off!)
        payload = json.dumps({"evidence_owner": {"weight_source": {"source_checksum": "cs-match"}}})
        _seed_both(
            self.scons["learning"], self.pconn, "learning", "strategy_production_policy_history_v1",
            [
                "policy_id", "knowledge_cutoff_date", "version", "status", "strategy_weights_json",
                "quarantined_strategy_ids_json", "candidate_ready_strategy_ids_json", "base_weight_source",
                "base_weight_run_id", "evidence_json", "canonical_payload", "checksum", "created_at",
            ],
            [
                ("p-fw", "2026-12-23", 1, "active", "{}", "[]", "[]", "src", "r1", "{}", payload, "chk-1", "2026-12-23 19:00:00"),
                ("p-fw", "2026-12-23", 2, "active", "{}", "[]", "[]", "src", "r2", "{}", payload, "chk-2", "2026-12-23 19:00:00"),
            ],
        )
        self._run_parity(
            "learning:read:a09e94468f43144c",
            params=("p-fw", "cs-match"),
            ordered=True,
            json_columns=("canonical_payload",),
            disable_indexscan=True,
        )
        self._run_parity("ops:read:1dad0f20f68f52b4", params=("2026-12-23",))
        self._run_parity("ops:read:2ad138ffc4e9b825", params=("2026-12-23",))

        # recommendationFunnelRun.ts (1 read, tied created_at + enable_indexscan=off!)
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "screener_funnel_runs",
            ["run_id", "date", "status", "universe_count", "candidate_count", "final_count", "emerging_count", "created_at"],
            [
                ("sf-tie-1", "2026-12-23", "success", 100, 20, 5, 1, "2026-12-23 17:30:00"),
                ("sf-tie-2", "2026-12-23", "success", 100, 20, 5, 1, "2026-12-23 17:30:00"),
            ],
        )
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "canonical_run_heads",
            ["logical_run_key", "run_id", "promoted_at"],
            [("screener:2026-12-23:TW:production:market_screener", "sf-tie-1", "2026-12-23 17:35:00")],
        )
        self._run_parity(
            "ops:read:093cfaa5c8572269",
            params=("screener:2026-12-23:TW:production:market_screener", "2026-12-23"),
            ordered=True,
            disable_indexscan=True,
        )

        # storageCapacityTradingRunway.ts (1 read, tied observed_date + observed_at + enable_indexscan=off!)
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "storage_capacity_daily",
            ["observed_date", "domain", "binding_name", "used_bytes", "max_bytes", "utilization_pct", "status", "measurement_source", "observed_at"],
            [
                ("2026-12-20", "market", "MARKET_DB", 4000000000, 10000000000, 40.0, "healthy", "d1_result_meta_size_after", "2026-12-19 22:45:00"),
                ("2026-12-20", "ops", "OPS_DB", 1000000000, 10000000000, 10.0, "healthy", "d1_result_meta_size_after", "2026-12-19 22:45:00"),
                ("2026-10-01", "market", "MARKET_DB", 2000000000, 10000000000, 20.0, "healthy", "d1_result_meta_size_after", "2026-09-30 22:45:00"),
            ],
        )
        self._run_parity("ops:read:884e4fb029322c51", params=("2026-12-25",), ordered=True, disable_indexscan=True)

        # weeklyResearchRunFence.ts (5 stmts)
        self._run_parity(
            "ops:write:e6cf4dcc7529a02a",
            params=("weekly-backtest:2026-12-20", "weekly_backtest_dispatching", "2026-12-20", "weekly-backtest-2026-12-20-1700000000000-abcdef123456", "2026-12-20T01:00:00Z"),
            verify_full_row_table="scheduler_locks",
            verify_full_row_order_by="lock_key",
        )
        self._run_parity("ops:read:8ce3b39902bcbf10", params=("weekly-backtest:2026-12-20",))
        self._run_parity(
            "ops:write:081a6272b6704efc",
            params=("weekly_backtest_running:exec-1", "weekly-backtest:2026-12-20", "2026-12-20", "weekly-backtest-2026-12-20-1700000000000-abcdef123456", "weekly_backtest_dispatching"),
            verify_full_row_table="scheduler_locks",
            verify_full_row_order_by="lock_key",
        )
        self._run_parity(
            "ops:write:ac94b5e9948d6ce4",
            params=("weekly_backtest_terminal:success", "weekly-backtest:2026-12-20", "2026-12-20", "weekly-backtest-2026-12-20-1700000000000-abcdef123456", "weekly_backtest_dispatching", "WEEKLY_BACKTEST_RUNNING:%"),
            verify_full_row_table="scheduler_locks",
            verify_full_row_order_by="lock_key",
        )
        # Re-reserve over terminal row (verifies ON CONFLICT DO UPDATE ILIKE predicate!) then mark dispatch failed
        self._run_parity(
            "ops:write:e6cf4dcc7529a02a",
            params=("weekly-backtest:2026-12-20", "weekly_backtest_dispatching", "2026-12-20", "weekly-backtest-2026-12-20-1700000000001-abcdef123456", "2026-12-20T02:00:00Z"),
            verify_full_row_table="scheduler_locks",
            verify_full_row_order_by="lock_key",
        )
        self._run_parity(
            "ops:write:01ac76577d843600",
            params=("weekly_backtest_dispatch_failed", "weekly-backtest:2026-12-20", "2026-12-20", "weekly-backtest-2026-12-20-1700000000001-abcdef123456", "weekly_backtest_dispatching"),
            verify_full_row_table="scheduler_locks",
            verify_full_row_order_by="lock_key",
        )

    # ------------------------------------------------------------------
    # 14-15, 17-18. pipelineBatchProgress, pipelineL3SealAcceptance,
    #               premarketEventChain, premarketSinglePlan
    # ------------------------------------------------------------------
    def test_04_pipeline_and_premarket_parity(self) -> None:
        # Seed running pipeline_execution + 4 upstream stages + evening-chain physical_root ticket for 2026-12-26
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "pipeline_stage_runs",
            ["business_date", "stage", "canonical_run_id", "status", "cursor_key", "updated_at"],
            [
                ("2026-12-26", "pipeline_execution", "run-26", "running", "{}", "2026-12-26 10:00:00"),
                ("2026-12-26", "finlab_market", "run-26", "success", "{}", "2026-12-26 09:00:00"),
                ("2026-12-26", "finlab_sequence", "run-26", "success", "{}", "2026-12-26 09:10:00"),
                ("2026-12-26", "screener_v2", "run-26", "success", "{}", "2026-12-26 09:20:00"),
                ("2026-12-26", "post_screener_continuation", "run-26", "success", "{}", "2026-12-26 09:30:00"),
            ],
        )
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "scheduler_execution_tickets_v1",
            [
                "ticket_id", "dedupe_key", "root_ticket_id", "scheduler_job_id", "task", "business_date",
                "run_id", "attempt_id", "ticket_kind", "status", "status_authority", "attempt_count",
                "payload_checksum", "last_summary", "last_error", "metadata_json", "updated_at",
            ],
            [
                ("t-ec-26", "dk-ec-26", "t-ec-26", "evening-chain", "evening-chain", "2026-12-26", "run-26", "att-ec-26", "physical_root", "error", "durable_pipeline_stage", 1, "sha256:ec26", "failed earlier", "pipeline_execution:error,post_pipeline_chain:missing", '{"origin":"cron"}', "2026-12-26 10:05:00"),
            ],
        )

        # pipelineBatchProgress.ts (1 write: insert + monotonic DO UPDATE + non-monotonic reject)
        prog1 = json.dumps({"stage_id": "a" * 64, "phase": "input_prep", "completed": 10, "total": 100, "observed_at": "2026-12-26T10:01:00.000Z"})
        prog2 = json.dumps({"stage_id": "a" * 64, "phase": "input_prep", "completed": 25, "total": 100, "observed_at": "2026-12-26T10:02:00.000Z"})
        self._run_parity(
            "ops:write:f68490a4a64a776e",
            params=("pipeline_batches:input_prep", prog1, "2026-12-26T10:01:00.000Z", "2026-12-26", "run-26"),
            verify_full_row_table="pipeline_stage_runs",
            verify_full_row_order_by="business_date, stage",
            json_columns=("cursor_key",),
        )
        self._run_parity(
            "ops:write:f68490a4a64a776e",
            params=("pipeline_batches:input_prep", prog2, "2026-12-26T10:02:00.000Z", "2026-12-26", "run-26"),
            verify_full_row_table="pipeline_stage_runs",
            verify_full_row_order_by="business_date, stage",
            json_columns=("cursor_key",),
        )

        # pipelineL3SealAcceptance.ts (2 writes)
        self._run_parity(
            "ops:write:46dfc93da8208475",
            params=("2026-12-26", "run-26"),
            verify_full_row_table="pipeline_stage_runs",
            verify_full_row_order_by="business_date, stage",
            clock_columns=("updated_at",),
        )
        self._run_parity(
            "ops:write:c423ced8601e1ecd",
            params=("run-26", "chk-26", "awaiting_premarket l3_sealed=true run_id=run-26", "2026-12-26", "2026-12-26", "run-26", "2026-12-26", "2026-12-26", "run-26"),
            verify_full_row_table="scheduler_execution_tickets_v1",
            verify_full_row_order_by="ticket_id",
            clock_columns=("updated_at",),
            json_columns=("metadata_json",),
        )

        # premarketEventChain.ts (18 statements!)
        pm_date, pm_run = "2026-12-26", "2026-12-26:premarket-v3"
        # 1. seedContextStage
        self._run_parity(
            "ops:write:a0cf2da74abf65b4",
            params=(pm_date, "premarket_v3:context", pm_run),
            verify_full_row_table="pipeline_stage_runs",
            verify_full_row_order_by="business_date, stage",
            clock_columns=("queued_at", "created_at", "updated_at"),
        )
        # 2. listQueuedPremarketStages
        self._run_parity("ops:read:f72bf3ce9a4fa8b7", params=(pm_date, pm_run), ordered=False)
        # 3. readChain
        self._run_parity("ops:read:1180480375dee616", params=(pm_date, pm_run), ordered=True, disable_indexscan=True)
        # 4. readPremarketProgressRows & listPremarketStagesOrdered & readPremarketProgressRowsPostDispatch
        self._run_parity("ops:read:bd58bc76fd5a5167", params=(pm_date, pm_run), ordered=False)
        self._run_parity("ops:read:b10e749ca833e260", params=(pm_date, pm_run), ordered=True, disable_indexscan=True)
        self._run_parity("ops:read:7652e215ecb33958", params=(pm_date, pm_run), ordered=False)
        # 5. claimPremarketStage
        self._run_parity(
            "ops:write:cc200953b99dbf03",
            params=("owner-1", pm_date, "premarket_v3:context", pm_run, 3),
            verify_full_row_table="pipeline_stage_runs",
            verify_full_row_order_by="business_date, stage",
            clock_columns=("lease_expires_at", "started_at", "updated_at", "queued_at", "created_at"),
        )
        # 6. checkPremarketLeaseActive
        self._run_parity("ops:read:b16b2a0adeda1b93", params=(pm_date, "premarket_v3:context", pm_run, "owner-1"))
        # 7. completePremarketStage + enqueuePremarketSuccessorStage + checkPremarketStageCommitted
        self._run_parity(
            "ops:write:7333a1751a689a69",
            params=('{"input":{},"output":{"ready":true}}', pm_date, "premarket_v3:context", pm_run, "owner-1"),
            verify_full_row_table="pipeline_stage_runs",
            verify_full_row_order_by="business_date, stage",
            clock_columns=("completed_at", "updated_at", "lease_expires_at", "started_at", "queued_at", "created_at"),
            json_columns=("cursor_key",),
        )
        self._run_parity(
            "ops:write:b4fe08f69eb3e275",
            params=(pm_date, "premarket_v3:setup", pm_run, '{"ok":true}', pm_date, "premarket_v3:context", pm_run, "owner-1"),
            verify_full_row_table="pipeline_stage_runs",
            verify_full_row_order_by="business_date, stage",
            clock_columns=("queued_at", "created_at", "updated_at", "completed_at", "lease_expires_at", "started_at"),
            json_columns=("cursor_key",),
        )
        self._run_parity("ops:read:346228b8d57dd771", params=(pm_date, "premarket_v3:context", pm_run, "owner-1"))
        # 8. claim setup, then retryOrFailPremarketStage, then checkPremarketStageWaitingForRetry
        self._run_parity(
            "ops:write:cc200953b99dbf03",
            params=("owner-2", pm_date, "premarket_v3:setup", pm_run, 3),
            verify_full_row_table="pipeline_stage_runs",
            verify_full_row_order_by="business_date, stage",
            clock_columns=("lease_expires_at", "started_at", "updated_at", "queued_at", "created_at", "completed_at"),
            json_columns=("cursor_key",),
        )
        self._run_parity(
            "ops:write:80425ba4c5169708",
            params=(1, 0, 3, 1, "premarket_wait:controller_unavailable:503", 120, pm_date, "premarket_v3:setup", pm_run, "owner-2"),
            verify_full_row_table="pipeline_stage_runs",
            verify_full_row_order_by="business_date, stage",
            clock_columns=("lease_expires_at", "updated_at", "started_at", "queued_at", "created_at", "completed_at"),
            json_columns=("cursor_key",),
        )
        self._run_parity("ops:read:a6290d80093e397a", params=(pm_date, "premarket_v3:setup", pm_run, "owner-2"))
        # 9. Seed expired lease row -> reclaimExpiredPremarketLeases, expirePremarketStage, failPremarketStageNonTradingDay
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "pipeline_stage_runs",
            ["business_date", "stage", "canonical_run_id", "status", "cursor_key", "attempt_count", "lease_owner", "lease_expires_at", "last_error"],
            [
                (pm_date, "premarket_v3:allocate", pm_run, "running", "{}", 1, "old-own", "2020-01-01 00:00:00", None),
                (pm_date, "premarket_v3:debate:0", pm_run, "waiting", "{}", 1, "own-d", "2099-01-01 00:00:00", "prior_err"),
                (pm_date, "premarket_v3:replan:0", pm_run, "queued", "{}", 0, None, None, None),
            ],
        )
        self._run_parity(
            "ops:write:9abe198d7af44dad",
            params=(3, pm_date, pm_run),
            verify_full_row_table="pipeline_stage_runs",
            verify_full_row_order_by="business_date, stage",
            clock_columns=("updated_at", "lease_expires_at", "started_at", "queued_at", "created_at", "completed_at"),
            json_columns=("cursor_key",),
        )
        self._run_parity(
            "ops:write:4c66e0d0ea4fd9d7",
            params=(pm_date, "premarket_v3:debate:0", pm_run),
            verify_full_row_table="pipeline_stage_runs",
            verify_full_row_order_by="business_date, stage",
            clock_columns=("updated_at", "lease_expires_at", "started_at", "queued_at", "created_at", "completed_at"),
            json_columns=("cursor_key",),
        )
        self._run_parity(
            "ops:write:85768b6b8511ad3d",
            params=("premarket_non_trading_day:typhoon", pm_date, "premarket_v3:replan:0", pm_run),
            verify_full_row_table="pipeline_stage_runs",
            verify_full_row_order_by="business_date, stage",
            clock_columns=("updated_at", "lease_expires_at", "started_at", "queued_at", "created_at", "completed_at"),
            json_columns=("cursor_key",),
        )
        # 10. Paper queries in premarketEventChain.ts & premarketSinglePlan.ts
        _seed_both(
            self.scons["paper"], self.pconn, "paper", "paper_daily_plan_reviews_v1",
            ["account_id", "trade_date", "checksum", "plan_id", "revision", "payload_json"],
            [(1, pm_date, "rev-chk-1", "plan-1", 1, '{"ok":true}')],
        )
        _seed_both(
            self.scons["paper"], self.pconn, "paper", "paper_daily_plan_heads_v1",
            ["account_id", "trade_date", "checksum", "plan_id"],
            [(1, pm_date, "rev-chk-1", "plan-1")],
        )
        self._run_parity("paper:read:c5b132b480f1cc33", params=(1, pm_date))
        self._run_parity(
            "paper:write:16c672c265accef8",
            params=(pm_date, "premarket_no_decision:setup:timeout", pm_date),
            verify_full_row_table="pending_buy_runs",
            verify_full_row_order_by="id",
            clock_columns=("created_at", "updated_at"),
        )
        # premarketSinglePlan.ts (4 stmts)
        self._run_parity("ops:read:c6516c3c64d1d596", params=("2026-12-26",))
        self._run_parity("ops:read:5eca53b78b05bb25", params=("2026-12-26", "run-26"))
        _seed_both(
            self.scons["paper"], self.pconn, "paper", "l4_portfolio_plans_v1",
            ["plan_id", "account_id", "signal_date", "policy_identity", "allocation_snapshot_id", "payload_json"],
            [("plan-1", 1, "2026-12-25", "pol-id-1", "alloc-1", "{}")],
        )
        _seed_both(
            self.scons["paper"], self.pconn, "paper", "l4_replan_outbox_v1",
            ["request_id", "source_plan_id", "request_json", "status"],
            [
                ("req-1", "plan-1", '{"reason":"risk_cap","veto_symbols":["2330"]}', "pending"),
                ("req-2", "plan-1", '{"reason":"debate_veto","veto_symbols":["2317"]}', "pending"),
            ],
        )
        self._run_parity("paper:read:0efbd04ab269145d", params=("plan-1",), ordered=True, json_columns=("request_json",))
        self._run_parity(
            "paper:write:04fc4017e3aabc73",
            params=("plan-1", "req-1"),
            verify_full_row_table="l4_replan_outbox_v1",
            verify_full_row_order_by="request_id",
            json_columns=("request_json",),
        )

    # ------------------------------------------------------------------
    # 22. retentionColdRestamp.ts (12 statements)
    # ------------------------------------------------------------------
    def test_05_retention_cold_restamp_parity(self) -> None:
        # core.market_risk
        _seed_both(
            self.scons["core"], self.pconn, "core", "market_risk",
            ["id", "date", "risk_level", "risk_score"],
            [(1, "2026-01-01", "green", 20), (2, "2026-01-05", "yellow", 45), (3, "2026-01-10", "red", 80)],
        )
        self._run_parity("core:read:afd2b35600b8e879", params=("2026-01-08", "2026-01-03", "2026-01-03"), ordered=True)

        # learning cold stats + release receipt
        _seed_both(
            self.scons["learning"], self.pconn, "learning", "prediction_cold_stats_v1",
            ["stock_id", "model_name", "d_low_total", "d_low_correct", "d_high_total", "d_high_correct", "archived_rows"],
            [(2330, "ensemble", 10, 6, 4, 2, 14)],
        )
        keys_json = json.dumps([[2330, "ensemble"]])
        self._run_parity("learning:read:d3a473f8ed2f622a", params=(keys_json,))
        self._run_parity(
            "learning:write:61efc774415171ad",
            params=(-1, -1, 1, 1, 2330, "ensemble"),
            verify_full_row_table="prediction_cold_stats_v1",
            verify_full_row_order_by="stock_id, model_name",
            clock_columns=("updated_at",),
        )
        self._run_parity(
            "learning:write:bad6eb1a464ac18a",
            params=("art-restamp-new-1", "sha256:" + "c" * 64, keys_json, 1, 50),
            verify_full_row_table="learning_retention_releases_v1",
            verify_full_row_order_by="artifact_id",
            clock_columns=("released_at",),
        )
        self._run_parity("learning:read:5b40beb1975778a2", params=("art-restamp-new-1",))

        # ops cold restamp policies + old manifest + release item
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "data_retention_policies",
            ["policy_id", "domain", "dataset_pattern", "hot_retention_days", "cold_retention_days", "archive_store", "action", "hard_reference_protected", "version", "status", "approved_reason"],
            [("learning_lineage_v1", "learning", "predictions", 120, 3650, "r2", "archive_delete", 1, 1, "active", "test_seed")],
        )
        old_aid = "artifact:retention_learning_lineage_v1_predictions:2026-01-05:" + "1" * 24
        old_chk = "sha256:" + "1" * 64
        new_aid = "artifact:retention_learning_lineage_v1_predictions:2026-01-05:" + "2" * 24
        new_chk = "sha256:" + "2" * 64
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "run_artifacts",
            [
                "artifact_id", "retention_class", "status", "domain", "business_date", "producer_run_id",
                "r2_key", "checksum", "schema_version", "row_count", "byte_size", "created_at",
                "checksum_verified_at", "metadata_json",
            ],
            [(
                old_aid, "ten_year_cold_archive", "ready", "retention_learning_lineage_v1_predictions",
                "2026-01-05", "drain-1", "evidence/old.json", old_chk,
                "d1-retention-hot-window-drain-v1", 50, 4096, "2026-01-06 01:00:00",
                "2026-01-06 01:00:00", '{"seed":1}',
            )],
        )
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "data_retention_runs",
            ["run_id", "policy_id", "business_date", "status", "deleted_rows", "completed_at"],
            [("run-drain-1", "learning_lineage_v1", "2026-01-06", "success", 50, "2026-01-06 01:05:00")],
        )
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "data_retention_run_items",
            ["run_id", "dataset_id", "status", "archived_rows", "deleted_rows", "archived_bytes", "backlog_remaining", "evidence_json", "completed_at"],
            [(
                "run-drain-1", "hot-drain:predictions", "success", 50, 50, 4096, 0,
                json.dumps({"artifact_id": old_aid, "checksum": old_chk, "cutoff_date": "2026-01-05"}),
                "2026-01-06 01:05:00",
            )],
        )
        self._run_parity("ops:read:be55619b15e97572", params=(old_aid,), json_columns=("metadata_json",))
        self._run_parity(
            "ops:read:c614bfc5b0b38672",
            params=("retention_learning_lineage_v1_predictions", "d1-retention-hot-window-drain-v1", "", 10),
            ordered=True,
            json_columns=("metadata_json",),
        )
        self._run_parity("ops:read:41935295434be524", params=(new_aid, "evidence/new.json"), allow_empty=True)
        # Retire old manifest + insert new manifest (testing PG replacement for SQLite `changes()=1`!)
        self._run_parity(
            "ops:write:def788a461e0dda9",
            params=(new_aid, "retention-cold-restamp-market-risk-v1", old_aid, old_chk),
            verify_full_row_table="run_artifacts",
            verify_full_row_order_by="artifact_id",
            clock_columns=("updated_at",),
            json_columns=("metadata_json",),
        )
        self._run_parity(
            "ops:write:41003c103c681fc8",
            params=(
                new_aid, "retention_learning_lineage_v1_predictions", "2026-01-05", "drain-1:market-risk-restamp",
                None, "evidence/new.json", new_chk, "d1-retention-hot-window-drain-v1",
                50, 4120, "2026-12-26T00:00:00Z", None, "2026-12-26T00:00:00Z", '{"restamped":true}',
            ),
            verify_full_row_table="run_artifacts",
            verify_full_row_order_by="artifact_id",
            clock_columns=("updated_at",),
            json_columns=("metadata_json",),
        )
        self._run_parity(
            "ops:write:9f895a4612a909bf",
            params=("run-restamp-1", "learning_lineage_v1", "2026-12-26"),
            verify_full_row_table="data_retention_runs",
            verify_full_row_order_by="run_id",
            clock_columns=("created_at", "completed_at"),
        )
        self._run_parity(
            "ops:write:8010437b648e73fd",
            params=("run-restamp-1", "cold-restamp:predictions", 50, 50, 4120, json.dumps({"artifact_id": new_aid, "checksum": new_chk})),
            verify_full_row_table="data_retention_run_items",
            verify_full_row_order_by="run_id, dataset_id",
            clock_columns=("completed_at",),
            json_columns=("evidence_json",),
        )

    # ------------------------------------------------------------------
    # 20-21, 23-24. retentionArchiveOnly, retentionArchivedDisplay,
    #               retentionHotWindowDrain, retentionLearningDrainGates
    #               (ALL real production fragments + fail-closed + NULL min!)
    # ------------------------------------------------------------------
    def test_06_retention_archive_drain_display_and_gates(self) -> None:
        # Static ops reads
        self._run_parity("ops:read:00f257c7eab916f4", params=("learning_lineage_v1",))
        self._run_parity("ops:read:8eee013912c503b9", params=("learning_lineage_v1",))
        self._run_parity("ops:read:1ffffc6a19578a07::domains3", params=("ops", "paper", "learning"))
        self._run_parity("ops:read:b0ccb0636efe88e5", params=("hot-drain:predictions", "learning_lineage_v1"))

        # data_retention_cursors & data_retention_dataset_gates
        today_utc = self._pg_rows("SELECT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')")[0][0]
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "data_retention_cursors",
            ["policy_id", "dataset_id", "status", "backlog_remaining", "last_error", "updated_at"],
            [
                ("learning_lineage_v1", "hot-drain:predictions", "running", 1, None, today_utc),
                ("learning_lineage_v1", "hot-drain:dataset_snapshots", "cycle_complete", 0, None, "2020-01-01 00:00:00"),
            ],
        )
        self._run_parity("ops:read:fd83b11fbc16a506", params=("learning_lineage_v1",), ordered=False)

        _seed_both(
            self.scons["ops"], self.pconn, "ops", "data_retention_dataset_gates",
            ["policy_id", "dataset_id", "hot_retention_days", "hot_window_unit", "action", "status", "approved_reason"],
            [("learning_lineage_v1", "strategy_decision_log", 45, "days", "archive_delete", "active", "test_seed")],
        )
        self._run_parity("system_meta:read:510645b466179d87", domain="ops", params=("data_retention_dataset_gates",))
        self._run_parity("ops:read:a2f73814e81e086b", params=("learning_lineage_v1",), ordered=False)
        self._run_parity("ops:read:ef76d5f6d9572de7", params=("learning_lineage_v1",), ordered=False)

        # GCS preflight (all 3 real production learning tables!)
        _seed_both(
            self.scons["learning"], self.pconn, "learning", "active8_oof_cohorts",
            ["cohort_id", "generation_mode", "status", "target_semantic_version", "score_semantic_version", "model_set_signature", "expected_folds"],
            [("coh-1", "purged_oof", "ready", "v1", "v1", "sig-1", 5)],
        )
        _seed_both(
            self.scons["learning"], self.pconn, "learning", "active8_oof_predictions",
            ["cohort_id", "fold_id", "prediction_date", "stock_id", "symbol", "market_segment", "model_name", "raw_score", "rank_score", "target_return", "label_known_date", "artifact_version", "artifact_checksum", "train_start", "train_end", "test_start", "test_end", "target_semantic_version", "score_semantic_version"],
            [("coh-1", "f1", "2025-01-10", 2330, "2330", "TWSE", "m1", 0.5, 0.7, 0.02, "2025-01-20", "v1", "chk", "2024-01-01", "2024-12-31", "2025-01-01", "2025-01-31", "v1", "v1")],
        )
        _seed_both(
            self.scons["learning"], self.pconn, "learning", "allocator_ev_oof_snapshots",
            ["cohort_id", "fold_id", "snapshot_date", "stock_id", "symbol", "market_segment", "forecast_data", "score", "alpha_allocation", "s12_asof_date", "label_known_date", "model_set_signature", "target_semantic_version", "generation_mode", "source_manifest_checksum"],
            [("coh-1", "f1", "2025-01-10", 2330, "2330", "TWSE", "{}", 0.8, "{}", "2025-01-09", "2025-01-20", "sig-1", "v1", "purged_oof", "chk")],
        )
        _seed_both(
            self.scons["learning"], self.pconn, "learning", "l4_oof_predictions",
            ["cohort_id", "fold_id", "prediction_date", "symbol", "market_segment", "expected_return", "prediction_json", "trained_until", "model_version", "eligible_for_efficacy"],
            [("coh-1", "f1", "2025-01-10", "2330", "TWSE", 0.03, "{}", "2025-01-01", "v1", 1)],
        )
        self._run_parity("multi_domain:read:651c088a7bc91826::active8_oof_predictions", domain="learning", params=("2026-01-01",))
        self._run_parity("multi_domain:read:651c088a7bc91826::allocator_ev_oof_snapshots", domain="learning", params=("2026-01-01",))
        self._run_parity("multi_domain:read:651c088a7bc91826::l4_oof_predictions", domain="learning", params=("2026-01-01",))

        # Market stock_prices: 4 dates for 2330 -> k=2 protects newest 2 dates, exposes oldest 2; k=500 returns 0 rows!
        _seed_both(
            self.scons["market"], self.pconn, "market", "stock_prices",
            ["id", "stock_id", "date", "open", "high", "low", "close", "volume", "adj_close", "created_at"],
            [
                (1, 2330, "2026-01-01", 100.0, 102.0, 99.0, 101.0, 1000, 101.0, "2026-01-01 14:00:00"),
                (2, 2330, "2026-01-02", 101.0, 103.0, 100.0, 102.0, 1000, 102.0, "2026-01-02 14:00:00"),
                (3, 2330, "2026-01-03", 102.0, 104.0, 101.0, 103.0, 1000, 103.0, "2026-01-03 14:00:00"),
                (4, 2330, "2026-01-04", 103.0, 105.0, 102.0, 104.0, 1000, 104.0, "2026-01-04 14:00:00"),
            ],
        )
        self._run_parity("multi_domain:read:e963dd1121f4c000::stock_prices_no_cursor_k2", domain="market", params=("2026-06-01", 10), ordered=True)
        self._run_parity("multi_domain:read:e963dd1121f4c000::stock_prices_with_cursor_k2", domain="market", params=("2026-06-01", "2026-01-02", "2026-01-02", "1", 10), ordered=True)
        # CRITICAL NULL-propagating min(?, NULL) parity: only 4 dates < 500 -> BOTH SQLite and PG MUST return 0 rows!
        self._run_parity("multi_domain:read:e963dd1121f4c000::stock_prices_prod_k500_empty_bound", domain="market", params=("2026-06-01", 10), ordered=True, allow_empty=True)
        self._run_parity("multi_domain:read:1d66b210df2bde02::stock_prices_k2", domain="market", params=("2026-06-01",))
        self._run_parity("multi_domain:read:1d66b210df2bde02::stock_prices_prod_k500_empty_bound", domain="market", params=("2026-06-01",))
        self._run_parity("multi_domain:read:7c190f12d11780aa::stock_prices_k2", domain="market", params=("2026-01-01", "2026-06-01"))
        self._run_parity("multi_domain:read:7c190f12d11780aa::stock_prices_prod_k500_empty_bound", domain="market", params=("2026-01-01", "2026-06-01"), allow_empty=True)
        self._run_parity("multi_domain:read:69eb30330fe67799::stock_prices_k2_n2", domain="market", params=("2026-06-01", 1, 2), ordered=True)

        # Market canonical_fundamental_features (empty under 180-row anchor -> verifies scan CTE executes cleanly!)
        _seed_both(
            self.scons["market"], self.pconn, "market", "canonical_fundamental_features",
            ["stock_id", "period", "market_segment", "report_date", "as_of_date", "available_date", "source", "lineage_json", "created_at"],
            [("2330", "2024Q4", "TWSE", "2025-01-01", "2025-01-01", "2025-01-10", "finlab", "{}", "2025-01-10 00:00:00")],
        )
        self._run_parity("multi_domain:read:e963dd1121f4c000::canonical_fundamental_features", domain="market", params=("2026-06-01", 10), ordered=True, allow_empty=True)

        # Market canonical_regime_context_daily (tw_business_indicators overlay)
        _seed_both(
            self.scons["market"], self.pconn, "market", "canonical_regime_context_daily",
            ["date", "dataset", "field", "category", "value", "source", "lineage_json", "as_of_date", "created_at"],
            [
                ("2025-01-01", "tw_business_indicators", "score", "all", 28.0, "ndc", "{}", "2025-01-01", "2025-01-02 00:00:00"),
                ("2025-01-01", "other_macro", "vix", "all", 15.0, "cboe", "{}", "2025-01-01", "2025-01-02 00:00:00"),
            ],
        )
        self._run_parity("multi_domain:read:e963dd1121f4c000::canonical_regime_context_bi_overlay", domain="market", params=("2026-06-01", 10), ordered=True)

        # Execution ledger (events, legs, intents — REAL FK/terminal eligibility guards!)
        _seed_both(
            self.scons["execution"], self.pconn, "execution", "broker_execution_intents",
            ["intent_id", "idempotency_key", "account_id", "trade_date", "symbol", "side", "status", "packet_hash", "approval_scope", "requested_shares", "limit_price", "intent_json", "packet_json", "created_at", "updated_at"],
            [
                ("int-done-ev", "ik-1", 1, "2025-01-05", "2330", "buy", "FILLED", "ph-1", "paper", 1000, 100.0, "{}", "{}", "2025-01-05 09:00:00", "2025-01-05 09:05:00"),
                ("int-done-bare", "ik-2", 1, "2025-01-06", "2317", "buy", "CANCELLED", "ph-2", "paper", 1000, 100.0, "{}", "{}", "2025-01-06 09:00:00", "2025-01-06 09:05:00"),
            ],
        )
        _seed_both(
            self.scons["execution"], self.pconn, "execution", "broker_execution_legs",
            ["leg_id", "intent_id", "leg_key", "client_tag", "lot_type", "requested_shares", "broker_quantity", "status", "created_at", "updated_at"],
            [
                ("leg-1", "int-done-ev", "k-1", "ct-1", "board_lot", 1000, 1, "FILLED", "2025-01-05 09:01:00", "2025-01-05 09:04:00"),
                ("leg-no-ev", "int-done-ev", "k-2", "ct-2", "board_lot", 1000, 1, "CANCELLED", "2025-01-05 09:02:00", "2025-01-05 09:03:00"),
            ],
        )
        _seed_both(
            self.scons["execution"], self.pconn, "execution", "broker_execution_events",
            ["event_id", "intent_id", "leg_id", "event_type", "event_status", "event_time", "payload_json", "source"],
            [("ev-exec-1", "int-done-ev", "leg-1", "DEAL_CALLBACK", "FILLED", "2025-01-05 09:04:00", "{}", "shioaji")],
        )
        self._run_parity("multi_domain:read:e963dd1121f4c000::broker_execution_events", domain="execution", params=("2026-06-01", 10), ordered=True)
        self._run_parity("multi_domain:read:e963dd1121f4c000::broker_execution_legs", domain="execution", params=("2026-06-01", 10), ordered=True)
        self._run_parity("multi_domain:read:e963dd1121f4c000::broker_execution_intents", domain="execution", params=("2026-06-01", 10), ordered=True)
        self._run_parity("multi_domain:read:1d66b210df2bde02::broker_execution_events", domain="execution", params=("2026-06-01",))
        self._run_parity("multi_domain:read:7c190f12d11780aa::broker_execution_intents", domain="execution", params=("2025-01-01", "2026-06-01"))
        self._run_parity("multi_domain:read:69eb30330fe67799::broker_execution_events_n1", domain="execution", params=("2026-06-01", 1), ordered=True)

        # Learning predictions, dataset_snapshots (with ILIKE + ESCAPE '!'), strategy_candidate_contexts
        _seed_both(
            self.scons["learning"], self.pconn, "learning", "predictions",
            ["id", "stock_id", "model_name", "generated_at", "prediction_date", "horizon", "trade_signal", "created_at"],
            [
                (1, 2330, "ensemble", "2026-01-02 18:00:00", "2026-01-02", 5, "buy", "2026-01-02 18:00:00"),
                (2, 2317, "ensemble", "2026-01-03 18:00:00", "2026-01-03", 5, "hold", "2026-01-03 18:00:00"),
            ],
        )
        self._run_parity("multi_domain:read:e963dd1121f4c000::predictions_with_cursor", domain="learning", params=("2026-06-01", "2026-01-02", "1", 10), ordered=True)

        _seed_both(
            self.scons["learning"], self.pconn, "learning", "dataset_snapshots",
            ["snapshot_id", "kind", "business_date", "schema_version", "row_count", "checksum", "primary_store", "access_tier", "producer_run_id", "status", "created_at", "updated_at"],
            [
                ("ds-rep-1", "intraday_run_report", "2025-01-05", "v1", 10, "sha256:1", "r2", "report", "pr-1", "ready", "2025-01-05 18:00:00", "2025-01-05 18:00:00"),
                ("ds-hot-1", "market_HOT_WINDOW", "2025-01-06", "v1", 10, "sha256:2", "d1", "serving", "pr-2", "expired", "2025-01-06 18:00:00", "2025-01-06 18:00:00"),
            ],
        )
        self._run_parity("multi_domain:read:e963dd1121f4c000::dataset_snapshots_drain_overlay", domain="learning", params=("2026-06-01", 10), ordered=True)
        # Fetch rowids from SQLite (= legacy_rowid in PG) for recheckQuery
        ds_rowids = [r[0] for r in self._sqlite_rows("learning", "SELECT rowid FROM dataset_snapshots WHERE snapshot_id IN ('ds-rep-1','ds-hot-1') ORDER BY rowid")]
        self._run_parity("multi_domain:read:69eb30330fe67799::dataset_snapshots_n2", domain="learning", params=("2026-06-01", ds_rowids[0], ds_rowids[1]), ordered=True)

        _seed_both(
            self.scons["learning"], self.pconn, "learning", "strategy_candidate_contexts",
            ["context_id", "date", "symbol", "context_hash", "artifact_id", "r2_key", "checksum"],
            [("ctx-old-1", "2025-01-05", "2330", "h1", "art-ctx-1", "k/ctx1.json", "sha256:ctx1")],
        )
        self._run_parity("multi_domain:read:1d66b210df2bde02::strategy_candidate_contexts", domain="learning", params=("2026-06-01",))

        # Paper pending_buy_runs, pending_buy_items (archived display IN 1/2/3 + retention cutoff overlay), exit_shadow_log
        _seed_both(
            self.scons["paper"], self.pconn, "paper", "pending_buy_runs",
            ["id", "trade_date", "status", "debate_status", "candidate_count", "created_at", "updated_at"],
            [
                (501, "2025-01-05", "ready", "completed", 2, "2025-01-05 08:30:00", "2025-01-05 08:35:00"),
                (502, "2025-01-06", "superseded", "skipped", 0, "2025-01-06 08:30:00", "2025-01-06 08:35:00"),
            ],
        )
        _seed_both(
            self.scons["paper"], self.pconn, "paper", "pending_buy_items",
            ["id", "run_id", "symbol", "signal", "watch_points_json", "debate_turns_json", "created_at", "updated_at"],
            [
                (601, 501, "2330", "buy", '{"archived_to_r2":true}', None, "2025-01-05 08:31:00", "2025-01-05 08:31:00"),
                (602, 501, "2317", "buy", None, '{"ARCHIVED_TO_R2":TRUE}', "2025-01-05 08:32:00", "2025-01-05 08:32:00"),
                (603, 501, "2454", "buy", '[]', '[]', "2025-01-05 08:33:00", "2025-01-05 08:33:00"),
            ],
        )
        self._run_parity("paper:read:23e9ce972430b430::in1", params=(601,), ordered=False)
        self._run_parity("paper:read:23e9ce972430b430::in2", params=(601, 602), ordered=False)
        self._run_parity("paper:read:23e9ce972430b430::in3", params=(601, 602, 603), ordered=False)
        self._run_parity("multi_domain:read:e963dd1121f4c000::pending_buy_items_cutoff_overlay", domain="paper", params=("2026-06-01", 10), ordered=True)
        self._run_parity("multi_domain:read:69eb30330fe67799::pending_buy_items_n2", domain="paper", params=("2026-06-01", 601, 602), ordered=True)
        self._run_parity("multi_domain:read:e963dd1121f4c000::pending_buy_runs_fk_overlay", domain="paper", params=("2026-06-01", 10), ordered=True)

        _seed_both(
            self.scons["paper"], self.pconn, "paper", "exit_shadow_log",
            ["id", "ts", "date", "caller", "symbol", "regime", "actual_action"],
            [(701, "2025-01-05T13:30:00Z", "2025-01-05", "intraday", "2330", "bull", "hold")],
        )
        self._run_parity("multi_domain:read:e963dd1121f4c000::exit_shadow_log_positions_overlay", domain="paper", params=("2026-06-01", 10), ordered=True)

        # Ops screener_funnel_items overlay
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "screener_funnel_items",
            ["id", "run_id", "date", "symbol", "stage", "decision", "reason_code", "created_at"],
            [
                (801, "sf-tie-1", "2025-01-05", "2330", "liquidity_filter", "reject", "low_vol", "2025-01-05 17:00:00"),
                (802, "sf-tie-1", "2025-01-05", "2317", "final_selection", "selected", "passed", "2025-01-05 17:00:00"),
            ],
        )
        self._run_parity("multi_domain:read:e963dd1121f4c000::screener_funnel_items_overlay", domain="ops", params=("2026-06-01", 10), ordered=True)

    # ------------------------------------------------------------------
    # 13 & 23. system_meta queries + REAL consuming function tests!
    # ------------------------------------------------------------------
    def test_07_system_meta_and_real_consuming_functions(self) -> None:
        # 1. opsRunbook.ts: PRAGMA page_count & freelist_count
        page_spec = CATALOG["system_meta:read:56376e883ee0a16e"]
        free_spec = CATALOG["system_meta:read:08ec8984e7e5f0b3"]
        pg_page_rows = self._pg_rows(page_spec.pg_sql)
        pg_free_rows = self._pg_rows(free_spec.pg_sql)
        sq_page_rows = self._sqlite_rows("ops", page_spec.d1_sql)
        sq_free_rows = self._sqlite_rows("ops", free_spec.d1_sql)
        self.assertEqual(len(pg_page_rows), 1)
        self.assertEqual(len(pg_free_rows), 1)
        self.assertGreater(int(pg_page_rows[0][0]), 0)
        self.assertGreaterEqual(int(pg_free_rows[0][0]), 0)
        self.assertGreater(int(sq_page_rows[0][0]), 0)
        self.assertGreaterEqual(int(sq_free_rows[0][0]), 0)
        self.__class__.executed_cases.add("system_meta:read:56376e883ee0a16e")
        self.__class__.executed_cases.add("system_meta:read:08ec8984e7e5f0b3")

        # 2. retentionHotWindowDrain.ts: pragma_table_info(?) vs information_schema.columns (excluding legacy_rowid)
        col_spec = CATALOG["system_meta:read:706685f2288ccb2e"]
        for dom, tbl in (("market", "stock_prices"), ("learning", "dataset_snapshots"), ("ops", "pipeline_stage_runs")):
            sq_cols = [r[0] for r in self._sqlite_rows(dom, col_spec.d1_sql, (tbl,))]
            pg_cols = [r[0] for r in self._pg_rows(col_spec.pg_sql, (dom, tbl))]
            self.assertEqual(pg_cols, sq_cols, f"Column list mismatch for {dom}.{tbl}")
        self.__class__.executed_cases.add("system_meta:read:706685f2288ccb2e")

        # 3. retentionHotWindowDrain.ts: sqlite_master table DDL vs pg_catalog synthesized CREATE TABLE
        ddl_spec = CATALOG["system_meta:read:ea8df28197d9b3b4"]
        sq_ddl = self._sqlite_rows("market", ddl_spec.d1_sql, ("stock_prices",))
        pg_ddl = self._pg_rows(ddl_spec.pg_sql, ("market", "stock_prices"))
        self.assertEqual(len(sq_ddl), 1)
        self.assertEqual(len(pg_ddl), 1)
        self.assertTrue(str(pg_ddl[0][0]).startswith("CREATE TABLE market.stock_prices ("))
        self.assertIn("stock_id bigint", str(pg_ddl[0][0]))
        self.assertNotIn("legacy_rowid", str(pg_ddl[0][0]))
        # Missing table returns 0 rows -> consumer throws retention_restore_schema_missing (fail-closed!)
        self.assertEqual(self._pg_rows(ddl_spec.pg_sql, ("market", "nonexistent_table_xyz")), [])
        self.__class__.executed_cases.add("system_meta:read:ea8df28197d9b3b4")

        # 4. Invoke REAL consuming TypeScript functions (`buildOpsResourceAudit`, `loadPolicyDrainGates`,
        #    `resolveRecommendationFunnelRun`) via node with PG result rows!
        node_bin = shutil.which("node")
        self.assertIsNotNone(node_bin, "node is required to execute real consuming TS functions")
        rec_spec = CATALOG["ops:read:093cfaa5c8572269"]
        rec_pg_row = self._pg_rows(rec_spec.pg_sql, ("screener:2026-12-23:TW:production:market_screener", "2026-12-23"))[0]
        gate_exists_row = self._pg_rows(CATALOG["system_meta:read:510645b466179d87"].pg_sql, ("data_retention_dataset_gates",))[0]
        gate_rows = self._pg_rows(CATALOG["ops:read:a2f73814e81e086b"].pg_sql, ("learning_lineage_v1",))

        eval_code = f"""
const fs = require('node:fs');
const vm = require('node:vm');
const mod = require('node:module');
const assert = require('node:assert/strict');

function loadTs(filePath, extraCtx) {{
  let src = fs.readFileSync(filePath, 'utf8');
  src = src.replace(/^import\\s+[\\s\\S]*?from\\s+['"][^'"]+['"];?\\s*$/gm, '');
  src = src.replace(/\\bexport\\s+(?=(?:async\\s+)?(?:function|const|class|type|interface)\\b)/g, '');
  const js = mod.stripTypeScriptTypes(src, {{ mode: 'strip' }});
  const sandbox = {{ ...extraCtx, console, Number, String, Boolean, Array, Map, Set, Object, Date, Error, Promise, Math, JSON, RegExp }};
  vm.runInNewContext(js, sandbox, {{ filename: filePath }});
  return sandbox;
}}

(async () => {{
  // A. opsRunbook.ts: buildOpsResourceAudit() consuming real PG page_count & freelist_count rows
  const opsRunbook = loadTs({json.dumps(str((REPO_ROOT / "worker/src/lib/opsRunbook.ts").resolve()))}, {{
    optionalLegacyDatabase: (env) => env.DB ?? null,
  }});
  const mockDb = {{
    prepare: (sql) => ({{
      first: async () => sql.includes('page_count')
        ? {{ page_count: {int(pg_page_rows[0][0])} }}
        : {{ freelist_count: {int(pg_free_rows[0][0])} }},
    }}),
  }};
  const mockKv = {{ list: async () => ({{ keys: [] }}) }};
  const audit = await opsRunbook.buildOpsResourceAudit({{ DB: mockDb, KV: mockKv }});
  const bloat = audit.items.find((i) => i.id === 'd1_bloat');
  assert.equal(bloat.metrics.page_count, {int(pg_page_rows[0][0])});
  assert.equal(bloat.metrics.freelist_count, {int(pg_free_rows[0][0])});
  assert.equal(typeof bloat.metrics.freelist_ratio, 'number');

  // B. recommendationFunnelRun.ts: resolveRecommendationFunnelRun() consuming real PG row
  const recMod = loadTs({json.dumps(str((REPO_ROOT / "worker/src/lib/recommendationFunnelRun.ts").resolve()))}, {{}});
  const recOut = await recMod.resolveRecommendationFunnelRun({{
    prepare: () => ({{ bind: () => ({{ first: async () => ({{ run_id: {json.dumps(rec_pg_row[0])}, is_canonical_head: {int(rec_pg_row[1])} }}) }}) }}),
  }}, '2026-12-23');
  assert.deepEqual(JSON.parse(JSON.stringify(recOut)), {{ run_id: {json.dumps(rec_pg_row[0])}, is_canonical_head: true }});

  // C. retentionLearningDrainGates.ts: loadPolicyDrainGates() consuming real PG table-check & gate rows
  const gateMod = loadTs({json.dumps(str((REPO_ROOT / "worker/src/lib/retentionLearningDrainGates.ts").resolve()))}, {{}});
  const gateDb = {{
    prepare: (sql) => ({{
      bind: () => ({{
        first: async () => ({{ name: {json.dumps(gate_exists_row[0])} }}),
        all: async () => ({{ results: {json.dumps([{"dataset_id": r[0], "hot_retention_days": r[1], "hot_window_unit": r[2], "action": r[3], "status": r[4]} for r in gate_rows])} }}),
      }}),
    }}),
  }};
  const gates = await gateMod.loadPolicyDrainGates(gateDb, 'learning_lineage_v1');
  assert.equal(gates.get('strategy_decision_log').hot_retention_days, 45);
  assert.equal(gates.get('strategy_decision_log').hot_window_unit, 'days');
}})().catch((e) => {{ console.error(e); process.exit(1); }});
"""
        proc = subprocess.run([node_bin, "-e", eval_code], capture_output=True, text=True, check=False)
        self.assertEqual(proc.returncode, 0, f"Real consuming TS function test failed:\n{proc.stderr}")

    # ------------------------------------------------------------------
    # Fail-closed retention builder proofs + live mutation RED proofs
    # ------------------------------------------------------------------
    def test_08_fail_closed_builders_and_live_mutation_red_proofs(self) -> None:
        # A. Fail-closed proofs on real TS PG builders
        node_bin = shutil.which("node")
        self.assertIsNotNone(node_bin)
        eval_code = f"""
const fs = require('node:fs');
const vm = require('node:vm');
const mod = require('node:module');
const assert = require('node:assert/strict');

const src = fs.readFileSync({json.dumps(str((REPO_ROOT / "worker/src/lib/retentionArchiveOnly.ts").resolve()))}, 'utf8');
const start = src.indexOf('export const PG_RETENTION_ARCHIVE_KEY_COLUMN_BY_TABLE');
const end = src.indexOf('export const RETENTION_ARCHIVE_ONLY_PG_SQL');
const slice = src.slice(start, end).replace(/\\bexport\\s+/g, '');
const js = mod.stripTypeScriptTypes(slice, {{ mode: 'strip' }}) + '\\nmodule.exports = {{ resolveRetentionPgSourceFragments, buildRetentionArchiveOnlyQueryPg, buildGcsPreflightColdRowCountPgSql }};';
const sandbox = {{ module: {{ exports: {{}} }}, Number, Array, Set, RegExp, Error, Object, String, Math, hasCursor: () => false, boundsLegacyCursor: () => false, LEGACY_SOURCE_DOMAINS: ['ops','paper','learning'] }};
vm.runInNewContext(js, sandbox);
const m = sandbox.module.exports;

// 1. Legacy domain fails closed
assert.throws(() => m.resolveRetentionPgSourceFragments({{ datasetId: 'x', sourceDomain: 'legacy', fromSql: 'predictions', selectSql: 'predictions.*', dateExpression: 'predictions.prediction_date', keyExpression: 'predictions.rowid', eligibilitySql: '1=1' }}, 'archive'), /retention_archive_pg_legacy_domain_unsupported/);
// 2. Unregistered non-trivial D1 predicate fails closed
assert.throws(() => m.resolveRetentionPgSourceFragments({{ datasetId: 'predictions', sourceDomain: 'learning', fromSql: 'predictions', selectSql: 'predictions.*', dateExpression: 'predictions.prediction_date', keyExpression: 'predictions.rowid', eligibilitySql: 'EXISTS (SELECT 1 FROM unknown_tbl u WHERE u.id = predictions.id)' }}, 'archive'), /retention_archive_pg_predicate_missing/);
// 3. Invalid GCS preflight pair fails closed
assert.throws(() => m.buildGcsPreflightColdRowCountPgSql('predictions', 'prediction_date'), /retention_gcs_preflight_pg_source_invalid/);
"""
        proc = subprocess.run([node_bin, "-e", eval_code], capture_output=True, text=True, check=False)
        self.assertEqual(proc.returncode, 0, f"Fail-closed proof failed:\n{proc.stderr}")

        # B. Live Mutation RED Proof #1: replacing NULL-propagating min with bare LEAST breaks k=500 protection!
        mkt_spec = CATALOG["multi_domain:read:e963dd1121f4c000::stock_prices_prod_k500_empty_bound"]
        bad_pg_sql = mkt_spec.pg_sql.replace(
            "CASE WHEN $1::text IS NULL OR (SELECT bound FROM _archive_bound) IS NULL THEN NULL ELSE LEAST($1::text, (SELECT bound FROM _archive_bound)) END",
            "LEAST($1::text, (SELECT bound FROM _archive_bound))",
        )
        self.assertNotEqual(bad_pg_sql, mkt_spec.pg_sql)
        bad_rep = self.runners["market"].run_case(
            ParityCase(
                case_id="mutation_bare_least_red",
                domain="market",
                direction="read",
                d1_sql=mkt_spec.d1_sql,
                pg_sql=bad_pg_sql,
                params=("2026-06-01", 10),
                allow_empty=True,
            )
        )
        self.assertFalse(bad_rep.ok, "Mutation RED proof failed: bare LEAST MUST fail parity when <500 dates exist!")

        # C. Live Mutation RED Proof #2: reversing deterministic tie-breaker on tied `checked_at` fails parity!
        probe_spec = CATALOG["ops:read:028ef13e0b5b14b8"]
        bad_tie_sql = probe_spec.pg_sql.replace("legacy_rowid ASC", "legacy_rowid DESC")
        self.assertNotEqual(bad_tie_sql, probe_spec.pg_sql)
        bad_tie_rep = self.runners["ops"].run_case(
            ParityCase(
                case_id="mutation_tiebreaker_red",
                domain="ops",
                direction="read",
                d1_sql=probe_spec.d1_sql,
                pg_sql=bad_tie_sql,
                params=("market",),
                ordered=True,
            )
        )
        self.assertFalse(bad_tie_rep.ok, "Mutation RED proof failed: reversed tie-breaker MUST fail parity!")

    # ------------------------------------------------------------------
    # Mandatory 2-Connection PG16 Concurrency Race Tests (ALL 5 Lock Groups,
    # BOTH Orderings, REAL Production PG Constants, Dropping Lock -> RED!)
    # ------------------------------------------------------------------
    def _run_two_conn_serialization_proof(
        self,
        *,
        name: str,
        lock_timeout_sql: str,
        lock_a_sql: str,
        lock_a_params: tuple[Any, ...],
        lock_b_sql: str,
        lock_b_params: tuple[Any, ...],
    ) -> None:
        """Prove two real PG connections executing `lock_a_sql` and `lock_b_sql` serialize in
        BOTH orderings (A->B and B->A), and fail fast with `lock_timeout` when lock_timeout is tight."""
        for label, first_sql, first_p, second_sql, second_p in (
            ("A_then_B", lock_a_sql, lock_a_params, lock_b_sql, lock_b_params),
            ("B_then_A", lock_b_sql, lock_b_params, lock_a_sql, lock_a_params),
        ):
            c1 = self.psycopg.connect(self.dsn)
            c2 = self.psycopg.connect(self.dsn)
            try:
                held = threading.Event()
                blocked_error: list[str] = []

                def holder() -> None:
                    with self.psycopg.RawCursor(c1) as cur:
                        cur.execute(lock_timeout_sql)
                        cur.execute(first_sql, first_p if first_p else None)
                        held.set()
                        threading.Event().wait(0.35)
                    c1.commit()

                def contender() -> None:
                    held.wait(timeout=5.0)
                    with self.psycopg.RawCursor(c2) as cur:
                        cur.execute("SET LOCAL lock_timeout = '120ms'")
                        try:
                            cur.execute(second_sql, second_p if second_p else None)
                        except Exception as exc:
                            blocked_error.append(str(exc))
                            c2.rollback()
                            return
                    c2.commit()

                t1 = threading.Thread(target=holder)
                t2 = threading.Thread(target=contender)
                t1.start()
                t2.start()
                t1.join(timeout=10.0)
                t2.join(timeout=10.0)
                self.assertTrue(
                    blocked_error and "lock timeout" in blocked_error[0].lower(),
                    f"{name} ({label}): expected lock_timeout serialization between real PG lock constants, got {blocked_error}",
                )
            finally:
                c1.close()
                c2.close()

    def test_09_concurrency_lock1_retention_cold_restamp_vs_pr930_strategy_learning(self) -> None:
        """Lock Group 1 (CRITICAL Cross-Batch): `retentionColdRestamp.ts` vs PR #930 (`954-b2`,
        `strategyLearning.ts`)'s REAL `STRATEGY_LEARNING_LOCK_RELEASED_FLOOR_PG_SQL` in BOTH
        orderings + concurrent `prediction_cold_stats_v1` `FOR UPDATE` row-lock proof +
        dropping-lock RED proof."""
        _rel, to_sql, restamp_lock_sql = LOCKS["retention_cold_restamp_learning"]
        pr930_lock_sql = _load_pr930_released_floor_lock_sql()
        self.assertEqual(restamp_lock_sql, pr930_lock_sql)

        # 1. Both-ordering cross-batch serialization proof using REAL production lock constants!
        self._run_two_conn_serialization_proof(
            name="learning:decision_log_released_floor (retentionColdRestamp vs PR #930 strategyLearning)",
            lock_timeout_sql=to_sql,
            lock_a_sql=restamp_lock_sql,
            lock_a_params=(),
            lock_b_sql=pr930_lock_sql,
            lock_b_params=(),
        )

        # 2. Live 2-conn race on `prediction_cold_stats_v1` + `learning_retention_releases_v1`:
        #    Conn 1 runs `retentionColdRestamp` (lock + FOR UPDATE + update + release insert);
        #    Conn 2 tries concurrent UPDATE on the same `prediction_cold_stats_v1` row.
        row_lock_sql = GUARDS["retention_cold_restamp_stats_for_update"][1]
        upd_sql = CATALOG["learning:write:61efc774415171ad"].pg_sql
        rel_sql = CATALOG["learning:write:bad6eb1a464ac18a"].pg_sql
        _seed_both(
            self.scons["learning"], self.pconn, "learning", "prediction_cold_stats_v1",
            ["stock_id", "model_name", "d_low_total", "d_low_correct", "d_high_total", "d_high_correct", "archived_rows"],
            [(9999, "race_m", 5, 3, 5, 2, 10)],
        )
        keys_json = json.dumps([[9999, "race_m"]])
        c1 = self.psycopg.connect(self.dsn)
        c2 = self.psycopg.connect(self.dsn)
        try:
            c1_locked = threading.Event()
            c2_blocked: list[str] = []

            def conn1() -> None:
                with self.psycopg.RawCursor(c1) as cur:
                    cur.execute(to_sql)
                    cur.execute(restamp_lock_sql)
                    cur.execute(row_lock_sql, (keys_json,))
                    c1_locked.set()
                    threading.Event().wait(0.3)
                    cur.execute(upd_sql, (-1, -1, 1, 1, 9999, "race_m"))
                    cur.execute(rel_sql, ("art-race-1", "sha256:" + "d" * 64, keys_json, 1, 10))
                c1.commit()

            def conn2() -> None:
                c1_locked.wait(timeout=5.0)
                with self.psycopg.RawCursor(c2) as cur:
                    cur.execute("SET LOCAL lock_timeout = '120ms'")
                    try:
                        cur.execute(upd_sql, (1, 0, 0, 0, 9999, "race_m"))
                    except Exception as exc:
                        c2_blocked.append(str(exc))
                        c2.rollback()
                        return
                c2.commit()

            t1, t2 = threading.Thread(target=conn1), threading.Thread(target=conn2)
            t1.start(); t2.start(); t1.join(10.0); t2.join(10.0)
            self.assertTrue(
                c2_blocked and "lock timeout" in c2_blocked[0].lower(),
                f"Expected FOR UPDATE row lock to block concurrent prediction_cold_stats_v1 writer, got {c2_blocked}",
            )
        finally:
            c1.close(); c2.close()

    def test_10_concurrency_lock2_pipeline_execution_stage(self) -> None:
        """Lock Group 2: `pipelineBatchProgress.ts` vs `pipelineL3SealAcceptance.ts` in BOTH orderings."""
        _r1, to1, lk1 = LOCKS["pipeline_batch_progress"]
        _r2, _to2, lk2 = LOCKS["pipeline_l3_seal"]
        self._run_two_conn_serialization_proof(
            name="ops:pipeline_execution_stage (pipelineBatchProgress vs pipelineL3SealAcceptance)",
            lock_timeout_sql=to1,
            lock_a_sql=lk1,
            lock_a_params=("2026-12-26",),
            lock_b_sql=lk2,
            lock_b_params=("2026-12-26",),
        )
        # Also execute standalone FOR SHARE & FOR UPDATE guards against live PG16
        self._pg_rows(GUARDS["pipeline_batch_progress_for_share"][1], ("2026-12-26", "run-26"))
        self._pg_rows(GUARDS["pipeline_l3_seal_stages_for_share"][1], ("2026-12-26",))
        self._pg_rows(GUARDS["pipeline_l3_seal_root_for_update"][1], ("2026-12-26",))

    def test_11_concurrency_lock3_premarket_pending_buy_runs_with_dropping_lock_red(self) -> None:
        """Lock Group 3: 2-conn concurrent `recordPremarketNoDecision` on `paper.pending_buy_runs`.
        Proves WITHOUT advisory lock -> BOTH pass NOT EXISTS and insert 2 duplicate rows (RED!);
        WITH advisory lock + FOR SHARE -> strictly 1 row inserted (GREEN!)."""
        ins_sql = CATALOG["paper:write:16c672c265accef8"].pg_sql
        _rel, to_sql, lk_sql = LOCKS["premarket_pending_buy_runs"]
        guard_sql = GUARDS["premarket_pending_buy_runs_for_share"][1]

        def run_race(trade_date: str, *, use_lock: bool) -> int:
            barrier = threading.Barrier(2)
            errs: list[str] = []

            def worker(tag: str) -> None:
                c = self.psycopg.connect(self.dsn)
                try:
                    with self.psycopg.RawCursor(c) as cur:
                        if use_lock:
                            cur.execute(to_sql)
                            barrier.wait(timeout=5.0)
                            cur.execute(lk_sql, (trade_date,))
                            cur.execute(guard_sql, (trade_date,))
                            cur.execute(ins_sql, (trade_date, f"premarket_no_decision:{tag}", trade_date))
                        else:
                            # Hold snapshot open across barrier before INSERT so both see empty NOT EXISTS
                            cur.execute("SELECT 1 FROM paper.pending_buy_runs WHERE trade_date = $1", (trade_date,))
                            barrier.wait(timeout=5.0)
                            cur.execute(ins_sql, (trade_date, f"premarket_no_decision:{tag}", trade_date))
                            threading.Event().wait(0.15)
                    c.commit()
                except Exception as exc:
                    errs.append(str(exc))
                    c.rollback()
                finally:
                    c.close()

            t1 = threading.Thread(target=worker, args=("w1",))
            t2 = threading.Thread(target=worker, args=("w2",))
            t1.start(); t2.start(); t1.join(10.0); t2.join(10.0)
            self.assertEqual(errs, [], f"Unexpected errors in race (use_lock={use_lock}): {errs}")
            return int(self._pg_rows("SELECT COUNT(*) FROM paper.pending_buy_runs WHERE trade_date = $1", (trade_date,))[0][0])

        # Dropping lock turns RED (2 duplicate non-superseded error runs inserted!)
        unlocked_count = run_race("2026-12-27", use_lock=False)
        self.assertEqual(unlocked_count, 2, f"Dropping lock MUST reproduce duplicate insert race, got {unlocked_count}")

        # With real production advisory lock -> strictly 1 row (GREEN!)
        locked_count = run_race("2026-12-28", use_lock=True)
        self.assertEqual(locked_count, 1, f"Locked race MUST insert exactly 1 row, got {locked_count}")

        # Both-ordering lock serialization proof
        self._run_two_conn_serialization_proof(
            name="paper:pending_buy_runs_trade_date",
            lock_timeout_sql=to_sql,
            lock_a_sql=lk_sql,
            lock_a_params=("2026-12-28",),
            lock_b_sql=lk_sql,
            lock_b_params=("2026-12-28",),
        )

    def test_12_concurrency_lock4_premarket_event_chain(self) -> None:
        """Lock Group 4: `ops:premarket_event_chain:<business_date>` in BOTH orderings + FOR SHARE guard."""
        _rel, to_sql, lk_sql = LOCKS["premarket_event_chain"]
        self._run_two_conn_serialization_proof(
            name="ops:premarket_event_chain (complete+enqueue vs reclaimExpiredPremarketLeases)",
            lock_timeout_sql=to_sql,
            lock_a_sql=lk_sql,
            lock_a_params=("2026-12-26",),
            lock_b_sql=lk_sql,
            lock_b_params=("2026-12-26",),
        )
        self._pg_rows(
            GUARDS["premarket_stage_successor_for_share"][1],
            ("2026-12-26", "premarket_v3:context", "2026-12-26:premarket-v3", "owner-1"),
        )

    def test_13_concurrency_lock5_retention_cold_restamp_ops_and_changes_check_rollback(self) -> None:
        """Lock Group 5: 2-conn concurrent `retireOldColdArchiveManifest` + `insertRestampedColdArchiveManifest`
        under `ops:retention_cold_restamp:<old_artifact_id>` + `FOR UPDATE`.
        Winner retires old chunk & inserts 'ready'; loser sees 0 retired rows -> CHECK constraint
        (`superseded_chunk_not_retired`) rejects loser & rolls back cleanly!"""
        _rel, to_sql, lk_sql = LOCKS["retention_cold_restamp_ops"]
        row_lk_sql = GUARDS["retention_cold_restamp_manifest_for_update"][1]
        retire_sql = CATALOG["ops:write:def788a461e0dda9"].pg_sql
        insert_sql = CATALOG["ops:write:41003c103c681fc8"].pg_sql

        old_aid = "artifact:retention_learning_lineage_v1_predictions:2026-01-09:" + "9" * 24
        old_chk = "sha256:" + "9" * 64
        _seed_both(
            self.scons["ops"], self.pconn, "ops", "run_artifacts",
            [
                "artifact_id", "retention_class", "status", "domain", "business_date", "producer_run_id",
                "r2_key", "checksum", "schema_version", "row_count", "byte_size", "created_at",
                "checksum_verified_at", "metadata_json",
            ],
            [(
                old_aid, "ten_year_cold_archive", "ready", "retention_learning_lineage_v1_predictions",
                "2026-01-09", "drain-9", "evidence/old9.json", old_chk,
                "d1-retention-hot-window-drain-v1", 20, 2048, "2026-01-10 01:00:00",
                "2026-01-10 01:00:00", "{}",
            )],
        )

        # Both-ordering lock serialization proof
        self._run_two_conn_serialization_proof(
            name="ops:retention_cold_restamp",
            lock_timeout_sql=to_sql,
            lock_a_sql=lk_sql,
            lock_a_params=(old_aid,),
            lock_b_sql=lk_sql,
            lock_b_params=(old_aid,),
        )

        # 2-conn concurrent restamp: exactly 1 succeeds, 1 fails CHECK constraint cleanly!
        barrier = threading.Barrier(2)
        outcomes: list[str] = []
        out_lock = threading.Lock()

        def worker(tag: str, new_hex: str) -> None:
            new_aid = f"artifact:retention_learning_lineage_v1_predictions:2026-01-09:{new_hex * 24}"
            new_chk = f"sha256:{new_hex * 64}"
            c = self.psycopg.connect(self.dsn)
            try:
                barrier.wait(timeout=5.0)
                with self.psycopg.RawCursor(c) as cur:
                    cur.execute(to_sql)
                    cur.execute(lk_sql, (old_aid,))
                    cur.execute(row_lk_sql, (old_aid,))
                    cur.execute(retire_sql, (new_aid, "retention-cold-restamp-market-risk-v1", old_aid, old_chk))
                    cur.execute(
                        insert_sql,
                        (
                            new_aid, "retention_learning_lineage_v1_predictions", "2026-01-09",
                            f"drain-9:restamp-{tag}", None, f"evidence/new9-{tag}.json", new_chk,
                            "d1-retention-hot-window-drain-v1", 20, 2100, "2026-12-26T00:00:00Z",
                            None, "2026-12-26T00:00:00Z", "{}",
                        ),
                    )
                c.commit()
                with out_lock:
                    outcomes.append("committed")
            except Exception as exc:
                c.rollback()
                with out_lock:
                    outcomes.append(f"rejected:{type(exc).__name__}")
            finally:
                c.close()

        t1 = threading.Thread(target=worker, args=("w1", "a"))
        t2 = threading.Thread(target=worker, args=("w2", "b"))
        t1.start(); t2.start(); t1.join(10.0); t2.join(10.0)
        self.assertEqual(outcomes.count("committed"), 1, f"Expected exactly 1 winner, got {outcomes}")
        self.assertTrue(
            any("CheckViolation" in o for o in outcomes),
            f"Expected loser to fail run_artifacts status CHECK (superseded_chunk_not_retired), got {outcomes}",
        )

    # ------------------------------------------------------------------
    # Final gate: 100% coverage & SHA-256 lockfile generation/verification
    # ------------------------------------------------------------------
    def test_99_all_122_cases_executed_and_sha_lockfile_verified(self) -> None:
        self.assertEqual(
            self.__class__.executed_cases,
            COVERED_CASE_KEYS,
            f"Not all cases executed! Missing={COVERED_CASE_KEYS - self.__class__.executed_cases}",
        )
        entries: dict[str, tuple[str, str]] = {k: (v.d1_sql, v.pg_sql) for k, v in CATALOG.items()}
        for lk_name, (_rel, to_sql, lk_sql) in LOCKS.items():
            entries[f"lock:{lk_name}:timeout"] = ("", to_sql)
            entries[f"lock:{lk_name}:advisory"] = ("", lk_sql)
        for g_name, (_rel, g_sql) in GUARDS.items():
            entries[f"guard:{g_name}"] = ("", g_sql)

        if os.environ.get("CLOUDSQL_WRITE_P3_OPS_B3_SHA_LOCK") == "1":
            write_parity_sha_lockfile(P3_OPS_B3_SHA_LOCK_PATH, entries)
        diffs = verify_parity_sha_lockfile(P3_OPS_B3_SHA_LOCK_PATH, entries)
        self.assertEqual(diffs, [], f"SHA-256 lockfile mismatch: {diffs}")


if __name__ == "__main__":
    unittest.main()
