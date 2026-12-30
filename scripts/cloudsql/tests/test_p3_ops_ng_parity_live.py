#!/usr/bin/env python3
"""Card #956 (P3 `ops` Phase 1 `new-grant` Batch — `956-ng`): Live SQLite vs PostgreSQL 16 parity,
2-connection PG16 concurrency races (including cross-batch PR #928 `allocatorEvFeatureArchive.ts`
in BOTH orderings + lock-drop RED), tied-row + heap `ctid` perturbation + seq-scan determinism
(+ tie-breaker flip mutation RED), real runtime verifier tests (`validate_paired_nav_schema_pg`
+ `verifySplitDomainTablesPg`), and SHA-256 lockfile verification.

Run against an ephemeral local PG16 database whose name matches `^sv_test_[a-z0-9_]+$`:
  PG_TEST_DSN='postgresql://postgres@127.0.0.1:55515/sv_test_p3_ng' \\
    WRITE_P3_OPS_NG_SHA_LOCK=1 \\
    python3 -m unittest scripts/cloudsql/tests/test_p3_ops_ng_parity_live.py -v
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
import time
import unittest
from pathlib import Path
from typing import Any, Sequence

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p3_ops_ng_sql_catalog import (  # noqa: E402
    P3_OPS_NG_SHA_LOCK_PATH,
    build_lockfile_pairs,
    load_all_ops_ng_dual_sql,
    load_ops_ng_guard_lock_sql,
    load_ops_ng_lock_sql,
)
from pg_native_parity import (  # noqa: E402
    assert_safe_local_test_dsn,
    bootstrap_domain_schemas_for_parity,
    compare_result_sets,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)
from services.paired_nav_schema import validate_paired_nav_schema_pg  # noqa: E402

try:
    import psycopg
except ImportError:  # pragma: no cover - allows offline import without psycopg
    psycopg = None  # type: ignore[assignment]


# Exact 86 case keys covering 100% of all 76 translated inventory statement keys across 11 files
# (+ 1 exempt local `:memory:` SQLite statement in native_paper_sandbox.py = 77/77 total).
COVERED_CASE_KEYS: frozenset[str] = frozenset(
    {
        "learning:read:883a2fe3eb793b7a",
        "learning:read:ab1aee002975f66e",
        "multi_domain:read:ece062f86b421bd5",
        "ops:read:0ce931fb52e2e362",
        "ops:read:0e72233f87c492f2",
        "ops:read:25f03d90b0e741ce",
        "ops:read:27127307c5e639ed",
        "ops:read:3a22aef7c633ee83",
        "ops:read:4d27c026df424b45",
        "ops:read:4dc057b0b51fb452",
        "ops:read:52dae8255cde2f40",
        "ops:read:61eabe408e597706",
        "ops:read:67153729103784d0",
        "ops:read:675e8158b651a9a1::failed",
        "ops:read:675e8158b651a9a1::pending",
        "ops:read:6b50b348c695a0d3",
        "ops:read:6b5e42a954790264::include_blocked_false",
        "ops:read:6b5e42a954790264::include_blocked_true",
        "ops:read:6e0ec0300f1e6a8c",
        "ops:read:7f7121aa2f5610ea",
        "ops:read:888a2ac78bd5a101",
        "ops:read:889fce90ad29343d",
        "ops:read:966a177c18104381",
        "ops:read:981988ab9fa44b50",
        "ops:read:9c33ac6f99f3b0cc",
        "ops:read:a0237677a87f0c0d",
        "ops:read:a0c8d0387520b7fe",
        "ops:read:bae75d47c3a6dfe0",
        "ops:read:bc6b24dcabd638fa",
        "ops:read:d5093e3200220151",
        "ops:read:d62172d04a33d5d3::domains_7",
        "ops:read:de17b1f691c841a6",
        "ops:read:dfb3b60459757ba0",
        "ops:read:e453e336eb8ab414",
        "ops:read:f6b15819c0a8736b",
        "ops:read:fedffd487e470ab0",
        "ops:write:07878c186e17a55e",
        "ops:write:0867016c73cc3934",
        "ops:write:0b0c0509d3b78d2c",
        "ops:write:11e912416e17dfa6",
        "ops:write:176e993de1b7a29a",
        "ops:write:183bfbeeabca91b9",
        "ops:write:1e1cd8705ef7aacd",
        "ops:write:436645e429ef7c79",
        "ops:write:5708ad0d579bdb54",
        "ops:write:573d187cf310d6df",
        "ops:write:5cb781603d712433",
        "ops:write:70e54f1d3fab2842",
        "ops:write:7453624563ba56ac",
        "ops:write:766511ea539f6687",
        "ops:write:76943b2947c1eca6",
        "ops:write:7e4be7ce876a7c27",
        "ops:write:7e8a07716c78c2c4",
        "ops:write:838f45f323824b41",
        "ops:write:87bdfa63118bde0b",
        "ops:write:90e9734ae9cef058::paper_execution_events_detail_json",
        "ops:write:90e9734ae9cef058::screener_funnel_items_evidence",
        "ops:write:90e9734ae9cef058::screener_funnel_runs_debug_log",
        "ops:write:90e9734ae9cef058::screener_funnel_runs_metadata",
        "ops:write:90e9734ae9cef058::strategy_decision_log_context_json",
        "ops:write:90e9734ae9cef058::strategy_decision_log_evidence_json",
        "ops:write:916d0d64c7cb3add",
        "ops:write:91d33f3605632987",
        "ops:write:9ecdcaacbe6bd18d",
        "ops:write:b096a3533adc55c8",
        "ops:write:b11419d55b66b962",
        "ops:write:b3029d4383a247f3",
        "ops:write:b4f0af9053fa8972",
        "ops:write:c2c11f38b36dad3e",
        "ops:write:cedd9e1888b04ae4",
        "ops:write:d931917eb0802b4f",
        "ops:write:e11bb2294b5c2ba1",
        "ops:write:ec4ee3825363e906",
        "ops:write:f1db77a0171f388a",
        "ops:write:f43e61de116ba227",
        "ops:write:f45ad0a0cfab99b3",
        "ops:write:f4bfa9c2e0e84bcb",
        "ops:write:f6800edb28a74d1d",
        "ops:write:ffa005fad73082e1",
        "system_meta:read:414ca9f0db21e58d::execution",
        "system_meta:read:414ca9f0db21e58d::paper",
        "system_meta:read:65d701ca5e0e0b8c",
        "system_meta:read:6ea17bf277fe442e",
        "system_meta:read:cdbaa894759588e6::paired_nav_daily_journal_v1",
        "system_meta:read:cdbaa894759588e6::paired_nav_frozen_manifests_v1",
        "system_meta:read:cdbaa894759588e6::paired_nav_frozen_parts_v1",
    }
)

_PG_PH_RE = re.compile(r"\$(\d+)")


def _pg_exec_dollar(cur: Any, pg_sql: str, params: Sequence[Any]) -> tuple[list[str], list[tuple[Any, ...]]]:
    """Execute PG SQL with `$1..$N` placeholders by remapping to psycopg `%s` in exact index order."""
    ordered_params: list[Any] = []

    def _repl(m: re.Match[str]) -> str:
        idx = int(m.group(1))
        if idx < 1 or idx > len(params):
            raise IndexError(f"PG placeholder ${idx} out of range for {len(params)} params")
        ordered_params.append(params[idx - 1])
        return "%s"

    # Protect single-quoted string literals while rewriting placeholders
    parts = re.split(r"('(?:''|[^'])*')", pg_sql)
    rewritten_parts: list[str] = []
    for i, part in enumerate(parts):
        if i % 2 == 1:
            rewritten_parts.append(part.replace("%", "%%"))
        else:
            rewritten_parts.append(_PG_PH_RE.sub(_repl, part.replace("%", "%%")))
    sql_pct = "".join(rewritten_parts)
    cur.execute(sql_pct, ordered_params)
    if cur.description is None:
        return [], []
    cols = [d.name for d in cur.description]
    return cols, list(cur.fetchall())


def _sqlite_exec(scon: sqlite3.Connection, d1_sql: str, params: Sequence[Any]) -> tuple[list[str], list[tuple[Any, ...]]]:
    cur = scon.execute(d1_sql, list(params))
    if cur.description is None:
        return [], []
    cols = [d[0] for d in cur.description]
    return cols, [tuple(r) for r in cur.fetchall()]


def _load_pr928_allocator_archive_pg_constants() -> dict[str, str]:
    """Load real PG constants from `PR #928` (`956-b2`, `worker/src/lib/allocatorEvFeatureArchive.ts`).

    Reads directly from disk if merged, else via `git show origin/gemini/card-956-p3-ops-b2:...`.
    """
    disk_path = REPO_ROOT / "worker/src/lib/allocatorEvFeatureArchive.ts"
    txt = disk_path.read_text(encoding="utf-8-sig")
    if "ALLOCATOR_EV_FEATURE_ARCHIVE_LOCK_PG_SQL" not in txt:
        txt = subprocess.check_output(
            [
                "git",
                "-C",
                str(REPO_ROOT),
                "show",
                "origin/gemini/card-956-p3-ops-b2:worker/src/lib/allocatorEvFeatureArchive.ts",
            ],
            text=True,
        )
    txt = txt.replace("\r\n", "\n")
    m_to = re.search(r'export const ALLOCATOR_EV_FEATURE_ARCHIVE_LOCK_TIMEOUT_PG_SQL = "([^"]+)"', txt)
    m_lk = re.search(r'export const ALLOCATOR_EV_FEATURE_ARCHIVE_LOCK_PG_SQL =\s*\n?\s*"([^"]+)"', txt)
    m_rel = re.search(r"releaseArtifactHardReference:\s*\{\s*\n\s*statementKey:[^\n]+\n\s*pgSql:\s*`([\s\S]*?)`", txt)
    m_rec = re.search(r"recomputeArtifactHardRefCount:\s*\{\s*\n\s*statementKey:[^\n]+\n\s*pgSql:\s*`([\s\S]*?)`", txt)
    if not (m_to and m_lk and m_rel and m_rec):
        raise RuntimeError("Failed to extract PR #928 allocatorEvFeatureArchive.ts PG constants")
    return {
        "lock_timeout": m_to.group(1),
        "lock_sql": m_lk.group(1),
        "release_sql": m_rel.group(1),
        "recompute_sql": m_rec.group(1),
    }


def _seed_dual(
    scon: sqlite3.Connection,
    pg_conn: Any,
    d1_stmts: Sequence[tuple[str, Sequence[Any]]],
    pg_stmts: Sequence[tuple[str, Sequence[Any]]],
) -> None:
    for sql, params in d1_stmts:
        scon.execute(sql, list(params))
    scon.commit()
    with pg_conn.cursor() as cur:
        for sql, params in pg_stmts:
            _pg_exec_dollar(cur, sql, params)
    pg_conn.commit()


@unittest.skipUnless(os.environ.get("PG_TEST_DSN"), "Set PG_TEST_DSN to run live PG16 parity tests")
class TestP3OpsNgParityLive(unittest.TestCase):
    dsn: str
    pg_conn: Any
    scon_ops: sqlite3.Connection
    scon_learning: sqlite3.Connection
    scon_paper: sqlite3.Connection
    scon_execution: sqlite3.Connection
    scon_legacy_all: sqlite3.Connection
    catalog: dict[str, Any]
    locks: dict[str, tuple[str, str, str]]
    guards: dict[str, tuple[str, str]]
    executed_cases: set[str]

    @classmethod
    def setUpClass(cls) -> None:
        if psycopg is None:
            raise RuntimeError("psycopg is required for live PG16 parity tests")
        cls.dsn = os.environ["PG_TEST_DSN"]
        assert_safe_local_test_dsn(cls.dsn)
        cls.catalog = load_all_ops_ng_dual_sql(REPO_ROOT)
        cls.locks = load_ops_ng_lock_sql(REPO_ROOT)
        cls.guards = load_ops_ng_guard_lock_sql(REPO_ROOT)
        cls.executed_cases = set()

        cls.pg_conn = psycopg.connect(cls.dsn, autocommit=False)
        cls.scon_ops = bootstrap_domain_schemas_for_parity("ops", cls.pg_conn, repo_root=REPO_ROOT)
        cls.scon_learning = bootstrap_domain_schemas_for_parity("learning", cls.pg_conn, repo_root=REPO_ROOT)
        cls.scon_paper = bootstrap_domain_schemas_for_parity("paper", cls.pg_conn, repo_root=REPO_ROOT)
        cls.scon_execution = bootstrap_domain_schemas_for_parity("execution", cls.pg_conn, repo_root=REPO_ROOT)

        # Apply official sv_compat precision fix migration (0001) on live PG16
        compat_fix = (
            REPO_ROOT / "scripts/cloudsql/pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql"
        ).read_text(encoding="utf-8")
        with cls.pg_conn.cursor() as cur:
            cur.execute(compat_fix)
        cls.pg_conn.commit()

        # Combined SQLite DB for multi_domain legacyRetention query (`multi_domain:read:ece062f86b421bd5`)
        cls.scon_legacy_all = sqlite3.connect(":memory:")
        for dom in ("ops", "learning", "paper"):
            ddl = (REPO_ROOT / "worker/domain-schemas" / f"{dom}.sql").read_text(encoding="utf-8")
            cls.scon_legacy_all.executescript(ddl)

    @classmethod
    def tearDownClass(cls) -> None:
        for attr in ("scon_ops", "scon_learning", "scon_paper", "scon_execution", "scon_legacy_all"):
            con = getattr(cls, attr, None)
            if con is not None:
                con.close()
        if getattr(cls, "pg_conn", None) is not None:
            cls.pg_conn.close()

    def tearDown(self) -> None:
        if getattr(self, "pg_conn", None) is not None:
            self.pg_conn.rollback()

    def _reset_tables(self) -> None:
        self.pg_conn.rollback()
        # Re-init in-memory SQLite DBs cleanly so immutability triggers (e.g. artifact_delete_claim_immutable)
        # never block test reset between test methods.
        for attr, dom in (
            ("scon_ops", "ops"),
            ("scon_learning", "learning"),
            ("scon_paper", "paper"),
        ):
            old = getattr(type(self), attr, None)
            if old is not None:
                old.close()
            con = sqlite3.connect(":memory:")
            con.executescript((REPO_ROOT / "worker/domain-schemas" / f"{dom}.sql").read_text(encoding="utf-8"))
            setattr(type(self), attr, con)
        if getattr(type(self), "scon_legacy_all", None) is not None:
            type(self).scon_legacy_all.close()
        type(self).scon_legacy_all = sqlite3.connect(":memory:")
        for dom in ("ops", "learning", "paper"):
            type(self).scon_legacy_all.executescript(
                (REPO_ROOT / "worker/domain-schemas" / f"{dom}.sql").read_text(encoding="utf-8")
            )

        ops_tables = [
            "artifact_cleanup_dlq",
            "artifact_d1_scrub_queue",
            "artifact_deletion_claims_v1",
            "artifact_hard_references",
            "canonical_run_heads",
            "data_domain_backfill_cursors",
            "data_domain_cutovers",
            "data_domain_parity_checks",
            "data_domain_table_writer_epochs",
            "data_domain_writer_epochs",
            "maintenance_task_leases",
            "pipeline_runs",
            "pipeline_stage_runs",
            "run_artifacts",
            "scheduler_locks",
            "screener_funnel_items",
            "screener_funnel_runs",
            "storage_capacity_daily",
            "system_logs",
        ]
        learning_tables = [
            "allocator_ev_feature_snapshot_staging",
            "allocator_ev_feature_snapshots",
            "allocator_ev_snapshot_runs",
            "dataset_snapshots",
            "predictions",
            "state_space_shadow_results",
            "strategy_decision_log",
        ]
        paper_tables = [
            "paper_execution_events",
            "pending_buy_items",
            "pending_buy_runs",
        ]

        with self.pg_conn.cursor() as cur:
            for t in ops_tables:
                cur.execute(f'TRUNCATE TABLE "ops"."{t}" RESTART IDENTITY CASCADE')
            for t in learning_tables:
                cur.execute(f'TRUNCATE TABLE "learning"."{t}" RESTART IDENTITY CASCADE')
            for t in paper_tables:
                cur.execute(f'TRUNCATE TABLE "paper"."{t}" RESTART IDENTITY CASCADE')
        self.pg_conn.commit()

    def _run_read_parity(
        self,
        case_key: str,
        params: Sequence[Any],
        *,
        scon: sqlite3.Connection | None = None,
        clock_columns: frozenset[str] = frozenset(),
        allow_empty: bool = False,
        force_seqscan: bool = False,
    ) -> tuple[list[str], list[tuple[Any, ...]]]:
        spec = self.catalog[case_key]
        self.executed_cases.add(case_key)
        target_scon = scon or (
            self.scon_learning
            if spec.domain == "learning"
            else self.scon_paper
            if spec.domain == "paper"
            else self.scon_legacy_all
            if spec.domain == "multi_domain"
            else self.scon_ops
        )
        d1_cols, d1_rows = _sqlite_exec(target_scon, spec.d1_sql, params)
        with self.pg_conn.cursor() as cur:
            if force_seqscan:
                cur.execute("SET LOCAL enable_indexscan = off")
                cur.execute("SET LOCAL enable_bitmapscan = off")
            pg_cols, pg_rows = _pg_exec_dollar(cur, spec.pg_sql, params)
        self.pg_conn.commit()
        report = compare_result_sets(
            case_key,
            d1_cols,
            d1_rows,
            pg_cols,
            pg_rows,
            clock_columns=tuple(clock_columns),
            ordered=True,
            allow_empty=allow_empty,
            redact_values=False,
        )
        self.assertTrue(report.ok, f"Read parity mismatch for {case_key}: {report.diffs}\nD1={d1_rows}\nPG={pg_rows}")
        return pg_cols, pg_rows

    def _run_write_parity(
        self,
        case_key: str,
        params: Sequence[Any],
        *,
        verify_d1_sql: str,
        verify_pg_sql: str,
        verify_params: Sequence[Any] = (),
        scon: sqlite3.Connection | None = None,
        clock_columns: frozenset[str] = frozenset(),
        returning_clock_columns: frozenset[str] = frozenset(),
        allow_empty_returning: bool = True,
        allow_empty_verify: bool = False,
    ) -> None:
        spec = self.catalog[case_key]
        self.executed_cases.add(case_key)
        target_scon = scon or (
            self.scon_learning
            if spec.domain == "learning"
            else self.scon_paper
            if spec.domain == "paper"
            else self.scon_ops
        )
        d1_ret_cols, d1_ret_rows = _sqlite_exec(target_scon, spec.d1_sql, params)
        target_scon.commit()
        with self.pg_conn.cursor() as cur:
            pg_ret_cols, pg_ret_rows = _pg_exec_dollar(cur, spec.pg_sql, params)
        self.pg_conn.commit()

        if d1_ret_cols or pg_ret_cols:
            ret_report = compare_result_sets(
                f"{case_key}:returning",
                d1_ret_cols,
                d1_ret_rows,
                pg_ret_cols,
                pg_ret_rows,
                clock_columns=tuple(returning_clock_columns),
                ordered=True,
                allow_empty=allow_empty_returning,
                redact_values=False,
            )
            self.assertTrue(ret_report.ok, f"RETURNING parity mismatch for {case_key}: {ret_report.diffs}")

        v_d1_cols, v_d1_rows = _sqlite_exec(target_scon, verify_d1_sql, verify_params)
        with self.pg_conn.cursor() as cur:
            v_pg_cols, v_pg_rows = _pg_exec_dollar(cur, verify_pg_sql, verify_params)
        self.pg_conn.commit()
        v_report = compare_result_sets(
            f"{case_key}:verify",
            v_d1_cols,
            v_d1_rows,
            v_pg_cols,
            v_pg_rows,
            clock_columns=tuple(clock_columns),
            ordered=True,
            allow_empty=allow_empty_verify,
            redact_values=False,
        )
        self.assertTrue(v_report.ok, f"Post-write verify mismatch for {case_key}: {v_report.diffs}\nD1={v_d1_rows}\nPG={v_pg_rows}")

    # =========================================================================
    # 1. File-by-file parity tests covering ALL 86 catalog cases
    # =========================================================================

    def test_01_notify_and_screener_job_main_and_leases_and_capacity_and_legacy_db(self) -> None:
        self._reset_tables()

        # --- notify.ts (1 stmt) ---
        self._run_write_parity(
            "ops:write:436645e429ef7c79",
            ["error", "cron-daily", "failed msg", '{"k":1}'],
            verify_d1_sql="SELECT level, cron_name, message, meta, created_at FROM system_logs ORDER BY id",
            verify_pg_sql="SELECT level, cron_name, message, meta, created_at FROM ops.system_logs ORDER BY id",
            clock_columns=frozenset({"created_at"}),
        )

        # --- screenerJobMain.ts (1 stmt, deferred from 956-b3) ---
        _seed_dual(
            self.scon_ops,
            self.pg_conn,
            [(
                "INSERT INTO screener_funnel_runs (run_id, date, status, universe_count, candidate_count, final_count, emerging_count, created_at) "
                "VALUES ('scr-1', '2026-12-27', 'success', 1200, 80, 12, 3, '2026-12-27 08:00:00')",
                (),
            )],
            [(
                "INSERT INTO ops.screener_funnel_runs (run_id, date, status, universe_count, candidate_count, final_count, emerging_count, created_at) "
                "VALUES ('scr-1', '2026-12-27', 'success', 1200, 80, 12, 3, '2026-12-27 08:00:00')",
                (),
            )],
        )
        self._run_read_parity("ops:read:61eabe408e597706", ["2026-12-27", "scr-1"])

        # --- intradayExecutionLease.ts (4 stmts) ---
        self._run_write_parity(
            "ops:write:f45ad0a0cfab99b3",
            ["intraday:execution-loop", "intraday_execution_loop", "2026-12-27", "run-1", "2026-12-27T01:00:00.000Z", "2026-12-27T01:03:00.000Z"],
            verify_d1_sql="SELECT lock_key, owner, run_date, run_id, created_at, expires_at FROM scheduler_locks ORDER BY lock_key",
            verify_pg_sql="SELECT lock_key, owner, run_date, run_id, created_at, expires_at FROM ops.scheduler_locks ORDER BY lock_key",
        )
        # Re-acquire after expiry (DO UPDATE branch)
        self._run_write_parity(
            "ops:write:f45ad0a0cfab99b3",
            ["intraday:execution-loop", "intraday_execution_loop", "2026-12-27", "run-2", "2026-12-27T01:05:00.000Z", "2026-12-27T01:08:00.000Z"],
            verify_d1_sql="SELECT lock_key, owner, run_date, run_id, created_at, expires_at FROM scheduler_locks ORDER BY lock_key",
            verify_pg_sql="SELECT lock_key, owner, run_date, run_id, created_at, expires_at FROM ops.scheduler_locks ORDER BY lock_key",
        )
        self._run_read_parity(
            "ops:read:a0c8d0387520b7fe",
            ["intraday:execution-loop", "intraday_execution_loop", "2026-12-27T01:06:00.000Z"],
        )
        self._run_write_parity(
            "ops:write:838f45f323824b41",
            ["2026-12-27T01:12:00.000Z", "intraday:execution-loop", "intraday_execution_loop", "run-2"],
            verify_d1_sql="SELECT lock_key, expires_at FROM scheduler_locks WHERE lock_key='intraday:execution-loop'",
            verify_pg_sql="SELECT lock_key, expires_at FROM ops.scheduler_locks WHERE lock_key='intraday:execution-loop'",
        )
        self._run_write_parity(
            "ops:write:9ecdcaacbe6bd18d",
            ["intraday:execution-loop", "intraday_execution_loop", "run-2"],
            verify_d1_sql="SELECT COUNT(*) AS cnt FROM scheduler_locks WHERE lock_key='intraday:execution-loop'",
            verify_pg_sql="SELECT COUNT(*)::bigint AS cnt FROM ops.scheduler_locks WHERE lock_key='intraday:execution-loop'",
        )

        # --- maintenanceLease.ts (3 stmts) ---
        self._run_write_parity(
            "ops:write:f43e61de116ba227",
            ["d1_heavy_maintenance", "scrub-task", "owner-1", "+3600 seconds"],
            verify_d1_sql="SELECT lease_group, task_name, owner_id, lease_expires_at, acquired_at, heartbeat_at FROM maintenance_task_leases ORDER BY lease_group",
            verify_pg_sql="SELECT lease_group, task_name, owner_id, lease_expires_at, acquired_at, heartbeat_at FROM ops.maintenance_task_leases ORDER BY lease_group",
            clock_columns=frozenset({"lease_expires_at", "acquired_at", "heartbeat_at"}),
        )
        self._run_read_parity(
            "ops:read:67153729103784d0",
            ["d1_heavy_maintenance"],
            clock_columns=frozenset({"lease_expires_at"}),
        )
        self._run_write_parity(
            "ops:write:916d0d64c7cb3add",
            ["d1_heavy_maintenance", "owner-1"],
            verify_d1_sql="SELECT COUNT(*) AS cnt FROM maintenance_task_leases WHERE lease_group='d1_heavy_maintenance'",
            verify_pg_sql="SELECT COUNT(*)::bigint AS cnt FROM ops.maintenance_task_leases WHERE lease_group='d1_heavy_maintenance'",
        )

        # --- premarketEvidenceStage.ts (6 stmts) ---
        self._run_write_parity(
            "ops:write:f4bfa9c2e0e84bcb",
            ["2026-12-27", "premarket_v2:news", "2026-12-27:premarket_v2:news", "own-1", 3, 0],
            verify_d1_sql="SELECT business_date, stage, status, attempt_count, lease_owner, lease_expires_at, started_at, updated_at FROM pipeline_stage_runs WHERE business_date='2026-12-27'",
            verify_pg_sql="SELECT business_date, stage, status, attempt_count, lease_owner, lease_expires_at, started_at, updated_at FROM ops.pipeline_stage_runs WHERE business_date='2026-12-27'",
            clock_columns=frozenset({"lease_expires_at", "started_at", "updated_at"}),
        )
        self._run_read_parity("ops:read:fedffd487e470ab0", ["2026-12-27", "premarket_v2:news", "own-1"])
        self._run_read_parity(
            "ops:read:bae75d47c3a6dfe0",
            ["2026-12-27", "premarket_v2:news"],
            clock_columns=frozenset({"lease_expires_at"}),
        )
        self._run_write_parity(
            "ops:write:91d33f3605632987",
            ["waiting", "transient_err", "2026-12-27", "premarket_v2:news", "own-1"],
            verify_d1_sql="SELECT status, last_error, lease_owner, lease_expires_at, updated_at FROM pipeline_stage_runs WHERE business_date='2026-12-27'",
            verify_pg_sql="SELECT status, last_error, lease_owner, lease_expires_at, updated_at FROM ops.pipeline_stage_runs WHERE business_date='2026-12-27'",
            clock_columns=frozenset({"lease_expires_at", "updated_at"}),
        )
        # Expire lease and test markExhaustedAfterLeaseExpiry + markStageSuccess
        _seed_dual(
            self.scon_ops,
            self.pg_conn,
            [
                ("UPDATE pipeline_stage_runs SET status='running', attempt_count=3, lease_owner='own-3', lease_expires_at='2020-01-01 00:00:00' WHERE business_date='2026-12-27' AND stage='premarket_v2:news'", ()),
                ("INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, attempt_count, lease_owner, lease_expires_at) VALUES ('2026-12-28', 'premarket_v2:macro', '2026-12-28:premarket_v2:macro', 'running', 1, 'own-ok', '2099-01-01 00:00:00')", ()),
            ],
            [
                ("UPDATE ops.pipeline_stage_runs SET status='running', attempt_count=3, lease_owner='own-3', lease_expires_at='2020-01-01 00:00:00' WHERE business_date='2026-12-27' AND stage='premarket_v2:news'", ()),
                ("INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status, attempt_count, lease_owner, lease_expires_at) VALUES ('2026-12-28', 'premarket_v2:macro', '2026-12-28:premarket_v2:macro', 'running', 1, 'own-ok', '2099-01-01 00:00:00')", ()),
            ],
        )
        self._run_write_parity(
            "ops:write:5cb781603d712433",
            ["2026-12-27", "premarket_v2:news"],
            verify_d1_sql="SELECT status, last_error, lease_owner, updated_at FROM pipeline_stage_runs WHERE business_date='2026-12-27'",
            verify_pg_sql="SELECT status, last_error, lease_owner, updated_at FROM ops.pipeline_stage_runs WHERE business_date='2026-12-27'",
            clock_columns=frozenset({"updated_at"}),
        )
        self._run_write_parity(
            "ops:write:11e912416e17dfa6",
            ["2026-12-28", "premarket_v2:macro", "own-ok"],
            verify_d1_sql="SELECT status, persisted_count, lease_owner, lease_expires_at, completed_at, updated_at, last_error FROM pipeline_stage_runs WHERE business_date='2026-12-28'",
            verify_pg_sql="SELECT status, persisted_count, lease_owner, lease_expires_at, completed_at, updated_at, last_error FROM ops.pipeline_stage_runs WHERE business_date='2026-12-28'",
            clock_columns=frozenset({"completed_at", "updated_at"}),
        )

        # --- storageCapacityTelemetry.ts (3 stmts) ---
        _seed_dual(
            self.scon_ops,
            self.pg_conn,
            [(
                "INSERT INTO data_domain_backfill_cursors (domain, table_name, status, updated_at) VALUES "
                "('ops', 'run_artifacts', 'complete', '2026-12-20 01:00:00'), "
                "('learning', 'predictions', 'complete', '2026-12-21 02:00:00'), "
                "('learning', 'dataset_snapshots', 'complete', '2026-12-22 03:00:00')",
                (),
            )],
            [(
                "INSERT INTO ops.data_domain_backfill_cursors (domain, table_name, status, updated_at) VALUES "
                "('ops', 'run_artifacts', 'complete', '2026-12-20 01:00:00'), "
                "('learning', 'predictions', 'complete', '2026-12-21 02:00:00'), "
                "('learning', 'dataset_snapshots', 'complete', '2026-12-22 03:00:00')",
                (),
            )],
        )
        self._run_read_parity("ops:read:4d27c026df424b45", [])
        self._run_write_parity(
            "ops:write:f6800edb28a74d1d",
            ["2026-12-27", "ops", "OPS_DB", 5000000, 10000000000, 0.05, "healthy"],
            verify_d1_sql="SELECT observed_date, domain, binding_name, used_bytes, max_bytes, utilization_pct, status, measurement_source, observed_at FROM storage_capacity_daily ORDER BY observed_date, domain, binding_name",
            verify_pg_sql="SELECT observed_date, domain, binding_name, used_bytes, max_bytes, utilization_pct, status, measurement_source, observed_at FROM ops.storage_capacity_daily ORDER BY observed_date, domain, binding_name",
            clock_columns=frozenset({"observed_at"}),
        )
        # Seed exact TW-day matching rows (including tied observed_at!) for loadCapacityRunwayHistory
        _seed_dual(
            self.scon_ops,
            self.pg_conn,
            [(
                "INSERT INTO storage_capacity_daily (observed_date, domain, binding_name, used_bytes, max_bytes, utilization_pct, status, measurement_source, observed_at) VALUES "
                "('2026-12-25', 'ops', 'OPS_DB', 4000000, 10000000000, 0.04, 'healthy', 'd1_result_meta_size_after', '2026-12-24 16:30:00'), "
                "('2026-12-25', 'core', 'CORE_DB', 1000000, 10000000000, 0.01, 'healthy', 'd1_result_meta_size_after', '2026-12-24 16:30:00'), "
                "('2026-12-25', 'market', 'MARKET_DB', 2000000, 10000000000, 0.02, 'healthy', 'd1_result_meta_size_after', '2026-12-24 16:30:00')",
                (),
            )],
            [(
                "INSERT INTO ops.storage_capacity_daily (observed_date, domain, binding_name, used_bytes, max_bytes, utilization_pct, status, measurement_source, observed_at) VALUES "
                "('2026-12-25', 'ops', 'OPS_DB', 4000000, 10000000000, 0.04, 'healthy', 'd1_result_meta_size_after', '2026-12-24 16:30:00'), "
                "('2026-12-25', 'core', 'CORE_DB', 1000000, 10000000000, 0.01, 'healthy', 'd1_result_meta_size_after', '2026-12-24 16:30:00'), "
                "('2026-12-25', 'market', 'MARKET_DB', 2000000, 10000000000, 0.02, 'healthy', 'd1_result_meta_size_after', '2026-12-24 16:30:00')",
                (),
            )],
        )
        self._run_read_parity("ops:read:889fce90ad29343d", ["2026-12-27"])

        # --- legacyDatabase.ts (2 stmts) ---
        all_7 = ["core", "market", "learning", "ops", "execution", "paper", "research"]
        for d in all_7:
            _seed_dual(
                self.scon_ops,
                self.pg_conn,
                [
                    ("INSERT INTO data_domain_cutovers (domain, status, source_binding, updated_at) VALUES (?, 'complete', 'DB', '2026-12-26 00:00:00')", (d,)),
                    ("INSERT INTO data_domain_writer_epochs (domain, epoch, writer_state, updated_at) VALUES (?, 1, 'cutover', '2026-12-26 00:00:00')", (d,)),
                    ("INSERT INTO data_domain_table_writer_epochs (domain, table_name, epoch, updated_at) VALUES (?, 't1', 1, '2026-12-26 00:00:00')", (d,)),
                    ("INSERT INTO data_domain_parity_checks (check_id, domain, table_name, check_kind, status, evidence_json, checked_at) VALUES (?, ?, 't1', 'row_count', 'pass', '{}', '2026-12-26 00:00:00')", (f"chk-{d}", d)),
                ],
                [
                    ("INSERT INTO ops.data_domain_cutovers (domain, status, source_binding, updated_at) VALUES ($1, 'complete', 'DB', '2026-12-26 00:00:00')", (d,)),
                    ("INSERT INTO ops.data_domain_writer_epochs (domain, epoch, writer_state, updated_at) VALUES ($1, 1, 'cutover', '2026-12-26 00:00:00')", (d,)),
                    ("INSERT INTO ops.data_domain_table_writer_epochs (domain, table_name, epoch, updated_at) VALUES ($1, 't1', 1, '2026-12-26 00:00:00')", (d,)),
                    ("INSERT INTO ops.data_domain_parity_checks (check_id, domain, table_name, check_kind, status, evidence_json, checked_at) VALUES ($1, $2, 't1', 'row_count', 'pass', '{}', '2026-12-26 00:00:00')", (f"chk-{d}", d)),
                ],
            )
        self._run_read_parity("ops:read:d62172d04a33d5d3::domains_7", all_7 + all_7 + all_7)
        self._run_read_parity("ops:read:25f03d90b0e741ce", [])

    def test_02_artifact_expiry_all_10_statements(self) -> None:
        self._reset_tables()
        # Seed two expired artifacts: art-exp-1 (eligible), art-exp-2 (eligible), art-held (hard ref)
        for aid, r2k, chk, ru, hrc in [
            ("art-exp-1", "r2/exp/1.json", "sha256:aaa1", "2026-12-20T00:00:00.000Z", 0),
            ("art-exp-2", "r2/exp/2.json", "sha256:aaa2", "2026-12-21T00:00:00.000Z", 0),
            ("art-held", "r2/exp/held.json", "sha256:held", "2026-12-19T00:00:00.000Z", 1),
        ]:
            _seed_dual(
                self.scon_ops,
                self.pg_conn,
                [(
                    "INSERT INTO run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, "
                    "r2_key, checksum, schema_version, row_count, byte_size, created_at, retain_until, pinned, legal_hold, "
                    "hard_ref_count, checksum_verified_at, metadata_json, updated_at) "
                    "VALUES (?, 'failed_debug', 'ready', 'ops', '2026-12-01', 'p1', ?, ?, 'v1', 1, 10, "
                    "'2026-12-01T00:00:00.000Z', ?, 0, 0, ?, '2026-12-01T00:01:00.000Z', '{}', '2026-12-01 00:01:00')",
                    (aid, r2k, chk, ru, hrc),
                )],
                [(
                    "INSERT INTO ops.run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, "
                    "r2_key, checksum, schema_version, row_count, byte_size, created_at, retain_until, pinned, legal_hold, "
                    "hard_ref_count, checksum_verified_at, metadata_json, updated_at) "
                    "VALUES ($1, 'failed_debug', 'ready', 'ops', '2026-12-01', 'p1', $2, $3, 'v1', 1, 10, "
                    "'2026-12-01T00:00:00.000Z', $4, 0, 0, $5, '2026-12-01T00:01:00.000Z', '{}', '2026-12-01 00:01:00')",
                    (aid, r2k, chk, ru, hrc),
                )],
            )

        now = "2026-12-27T04:00:05.123Z"
        lease_until = "2026-12-27T04:02:05.123Z"

        # 1. selectFreshCandidates
        self._run_read_parity("ops:read:52dae8255cde2f40", [now, 10])
        # 2. hasMoreBacklog
        self._run_read_parity("ops:read:f6b15819c0a8736b", [now])
        # 3. insertDeletionClaim (for art-exp-1 and art-exp-2)
        for aid, r2k, chk in [("art-exp-1", "r2/exp/1.json", "sha256:aaa1"), ("art-exp-2", "r2/exp/2.json", "sha256:aaa2")]:
            self._run_write_parity(
                "ops:write:b096a3533adc55c8",
                [now, now, now, now, aid, r2k, chk],
                verify_d1_sql="SELECT artifact_id, r2_key, checksum, status, lease_until, next_attempt_at, claimed_at FROM artifact_deletion_claims_v1 ORDER BY artifact_id",
                verify_pg_sql="SELECT artifact_id, r2_key, checksum, status, lease_until, next_attempt_at, claimed_at FROM ops.artifact_deletion_claims_v1 ORDER BY artifact_id",
            )
        # 4. selectDueRetryClaims
        self._run_read_parity("ops:read:6e0ec0300f1e6a8c", [now, now, 10])
        # 5. claimDeletionLease (for both)
        self._run_write_parity(
            "ops:write:7e8a07716c78c2c4",
            ["owner-1", lease_until, now, "art-exp-1", "r2/exp/1.json", "sha256:aaa1", now, now],
            verify_d1_sql="SELECT artifact_id, owner_id, lease_until, last_attempt_at, attempts, last_error FROM artifact_deletion_claims_v1 WHERE artifact_id='art-exp-1'",
            verify_pg_sql="SELECT artifact_id, owner_id, lease_until, last_attempt_at, attempts, last_error FROM ops.artifact_deletion_claims_v1 WHERE artifact_id='art-exp-1'",
        )
        self._run_write_parity(
            "ops:write:7e8a07716c78c2c4",
            ["owner-2", lease_until, now, "art-exp-2", "r2/exp/2.json", "sha256:aaa2", now, now],
            verify_d1_sql="SELECT artifact_id, owner_id, attempts FROM artifact_deletion_claims_v1 WHERE artifact_id='art-exp-2'",
            verify_pg_sql="SELECT artifact_id, owner_id, attempts FROM ops.artifact_deletion_claims_v1 WHERE artifact_id='art-exp-2'",
        )
        # 6. markPayloadDeleted (art-exp-1)
        self._run_write_parity(
            "ops:write:0867016c73cc3934",
            [now, "art-exp-1", "r2/exp/1.json", "sha256:aaa1", "owner-1"],
            verify_d1_sql="SELECT artifact_id, status, payload_deleted_at, updated_at FROM run_artifacts WHERE artifact_id='art-exp-1'",
            verify_pg_sql="SELECT artifact_id, status, payload_deleted_at, updated_at FROM ops.run_artifacts WHERE artifact_id='art-exp-1'",
            clock_columns=frozenset({"updated_at"}),
        )
        # 7. markDeletionClaimDone (art-exp-1)
        self._run_write_parity(
            "ops:write:1e1cd8705ef7aacd",
            [now, now, "art-exp-1", "owner-1"],
            verify_d1_sql="SELECT artifact_id, status, completed_at, owner_id, lease_until, last_error FROM artifact_deletion_claims_v1 WHERE artifact_id='art-exp-1'",
            verify_pg_sql="SELECT artifact_id, status, completed_at, owner_id, lease_until, last_error FROM ops.artifact_deletion_claims_v1 WHERE artifact_id='art-exp-1'",
        )
        # 8 & 9. readDeletionClaimStatusAfterCommit + readDeletionClaimStatusOnError
        self._run_read_parity("ops:read:bc6b24dcabd638fa", ["art-exp-1"])
        self._run_read_parity("ops:read:888a2ac78bd5a101", ["art-exp-1"])
        # 10. markDeletionAttemptFailed (art-exp-2) — tests exact ms formatting `%Y-%m-%dT%H:%M:%fZ` + bitshift backoff!
        self._run_write_parity(
            "ops:write:cedd9e1888b04ae4",
            [now, "r2_timeout", now, "art-exp-2", "owner-2"],
            verify_d1_sql="SELECT artifact_id, owner_id, lease_until, last_error, next_attempt_at FROM artifact_deletion_claims_v1 WHERE artifact_id='art-exp-2'",
            verify_pg_sql="SELECT artifact_id, owner_id, lease_until, last_error, next_attempt_at FROM ops.artifact_deletion_claims_v1 WHERE artifact_id='art-exp-2'",
        )

    def test_03_artifact_lifecycle_all_42_inventory_statements_and_all_dynamic_variants(self) -> None:
        self._reset_tables()

        # 1. writeEvidenceArtifact: checkDeletionClaimBeforeWrite + upsertRunArtifactManifest
        _seed_dual(
            self.scon_ops,
            self.pg_conn,
            [
                (
                    "INSERT INTO run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, "
                    "r2_key, checksum, schema_version, row_count, byte_size, created_at, pinned, legal_hold, hard_ref_count, metadata_json, updated_at) VALUES "
                    "('del-2', 'failed_debug', 'ready', 'ops', '2026-12-27', 'p1', 'r2/del/target.json', 'c2', 'v1', 1, 10, '2026-12-27', 0, 0, 0, '{}', '2026-12-27'), "
                    "('del-1', 'failed_debug', 'ready', 'ops', '2026-12-27', 'p1', 'r2/del/other.json', 'c1', 'v1', 1, 10, '2026-12-27', 0, 0, 0, '{}', '2026-12-27')",
                    (),
                ),
                (
                    "INSERT INTO artifact_deletion_claims_v1 (artifact_id, r2_key, checksum, status, lease_until, next_attempt_at, claimed_at) VALUES "
                    "('del-2', 'r2/del/target.json', 'c2', 'done', '2026-12-27', '2026-12-27', '2026-12-27'), "
                    "('del-1', 'r2/del/other.json', 'c1', 'pending', '2026-12-27', '2026-12-27', '2026-12-27')",
                    (),
                ),
            ],
            [
                (
                    "INSERT INTO ops.run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, "
                    "r2_key, checksum, schema_version, row_count, byte_size, created_at, pinned, legal_hold, hard_ref_count, metadata_json, updated_at) VALUES "
                    "('del-2', 'failed_debug', 'ready', 'ops', '2026-12-27', 'p1', 'r2/del/target.json', 'c2', 'v1', 1, 10, '2026-12-27', 0, 0, 0, '{}', '2026-12-27'), "
                    "('del-1', 'failed_debug', 'ready', 'ops', '2026-12-27', 'p1', 'r2/del/other.json', 'c1', 'v1', 1, 10, '2026-12-27', 0, 0, 0, '{}', '2026-12-27')",
                    (),
                ),
                (
                    "INSERT INTO ops.artifact_deletion_claims_v1 (artifact_id, r2_key, checksum, status, lease_until, next_attempt_at, claimed_at) VALUES "
                    "('del-2', 'r2/del/target.json', 'c2', 'done', '2026-12-27', '2026-12-27', '2026-12-27'), "
                    "('del-1', 'r2/del/other.json', 'c1', 'pending', '2026-12-27', '2026-12-27', '2026-12-27')",
                    (),
                ),
            ],
        )
        self._run_read_parity("ops:read:a0237677a87f0c0d", ["del-1", "r2/del/target.json"])

        for aid, dom, r2k, chk in [
            ("art-1", "execution_daily_closure", "r2/art/1.json", "sha256:1111"),
            ("art-2", "paper_daily_closure", "r2/art/2.json", "sha256:2222"),
        ]:
            self._run_write_parity(
                "ops:write:f1db77a0171f388a",
                [aid, "canonical_execution", dom, "2026-12-27", "prod-1", None, r2k, chk, "v1", 10, 512,
                 "2026-12-27T01:00:00.000Z", "2033-12-27T01:00:00.000Z", "2026-12-27T01:00:01.000Z", '{"ok":true}'],
                verify_d1_sql="SELECT artifact_id, retention_class, status, domain, r2_key, checksum, row_count, byte_size, hard_ref_count, updated_at FROM run_artifacts ORDER BY artifact_id",
                verify_pg_sql="SELECT artifact_id, retention_class, status, domain, r2_key, checksum, row_count, byte_size, hard_ref_count, updated_at FROM ops.run_artifacts ORDER BY artifact_id",
                clock_columns=frozenset({"updated_at"}),
            )

        # 2. retainArtifactHardReference + releaseArtifactHardReferencesByOwner
        self._run_write_parity(
            "ops:write:0b0c0509d3b78d2c",
            ["ref-1", "art-1", "run_owner", "own-1"],
            verify_d1_sql="SELECT reference_id, artifact_id, owner_type, owner_id, active, created_at, released_at, updated_at FROM artifact_hard_references ORDER BY reference_id",
            verify_pg_sql="SELECT reference_id, artifact_id, owner_type, owner_id, active, created_at, released_at, updated_at FROM ops.artifact_hard_references ORDER BY reference_id",
            clock_columns=frozenset({"created_at", "updated_at"}),
        )
        self._run_write_parity(
            "ops:write:87bdfa63118bde0b",
            ["art-1"],
            verify_d1_sql="SELECT artifact_id, hard_ref_count, updated_at FROM run_artifacts WHERE artifact_id='art-1'",
            verify_pg_sql="SELECT artifact_id, hard_ref_count, updated_at FROM ops.run_artifacts WHERE artifact_id='art-1'",
            clock_columns=frozenset({"updated_at"}),
        )
        self._run_read_parity("ops:read:6b50b348c695a0d3", ["run_owner", "own-1"])
        self._run_write_parity(
            "ops:write:ec4ee3825363e906",
            ["run_owner", "own-1"],
            verify_d1_sql="SELECT reference_id, active, released_at, updated_at FROM artifact_hard_references ORDER BY reference_id",
            verify_pg_sql="SELECT reference_id, active, released_at, updated_at FROM ops.artifact_hard_references ORDER BY reference_id",
            clock_columns=frozenset({"released_at", "updated_at"}),
        )
        self._run_write_parity(
            "ops:write:766511ea539f6687",
            ["art-1"],
            verify_d1_sql="SELECT artifact_id, hard_ref_count, updated_at FROM run_artifacts WHERE artifact_id='art-1'",
            verify_pg_sql="SELECT artifact_id, hard_ref_count, updated_at FROM ops.run_artifacts WHERE artifact_id='art-1'",
            clock_columns=frozenset({"updated_at"}),
        )

        # 3. registerPipelineRun + promoteCanonicalRun
        self._run_write_parity(
            "ops:write:e11bb2294b5c2ba1",
            ["run-1", "lk:daily", "ops", "2026-12-27", "TW", "production", "screener", "ready", "fp1", "cv1", "cfg1", None, "[]"],
            verify_d1_sql="SELECT run_id, logical_run_key, status, input_fingerprint, updated_at FROM pipeline_runs ORDER BY run_id",
            verify_pg_sql="SELECT run_id, logical_run_key, status, input_fingerprint, updated_at FROM ops.pipeline_runs ORDER BY run_id",
            clock_columns=frozenset({"updated_at"}),
        )
        self._run_write_parity(
            "ops:write:e11bb2294b5c2ba1",
            ["run-2", "lk:daily", "ops", "2026-12-27", "TW", "production", "screener", "ready", "fp1", "cv1", "cfg1", None, "[]"],
            verify_d1_sql="SELECT run_id, status FROM pipeline_runs ORDER BY run_id",
            verify_pg_sql="SELECT run_id, status FROM ops.pipeline_runs ORDER BY run_id",
        )
        self._run_read_parity("ops:read:4dc057b0b51fb452", ["lk:daily", "fp1", "cv1", "cfg1"])
        self._run_read_parity("ops:read:dfb3b60459757ba0", ["run-1", "lk:daily"])
        self._run_read_parity("ops:read:9c33ac6f99f3b0cc", ["art-1"])

        # Promote run-1 with art-1, then promote run-2 with art-2 (supersedes run-1 + releases art-1)
        self._run_write_parity(
            "ops:write:76943b2947c1eca6",
            ["art-1", None, "2026-12-27T02:00:00.000Z", "run-1"],
            verify_d1_sql="SELECT run_id, status, artifact_id, supersedes_run_id, canonical_at, updated_at FROM pipeline_runs WHERE run_id='run-1'",
            verify_pg_sql="SELECT run_id, status, artifact_id, supersedes_run_id, canonical_at, updated_at FROM ops.pipeline_runs WHERE run_id='run-1'",
            clock_columns=frozenset({"updated_at"}),
        )
        self._run_write_parity(
            "ops:write:b11419d55b66b962",
            ["lk:daily", "run-1", None, "2026-12-27T02:00:00.000Z"],
            verify_d1_sql="SELECT logical_run_key, run_id, previous_run_id, promoted_at, updated_at FROM canonical_run_heads",
            verify_pg_sql="SELECT logical_run_key, run_id, previous_run_id, promoted_at, updated_at FROM ops.canonical_run_heads",
            clock_columns=frozenset({"updated_at"}),
        )
        self._run_write_parity(
            "ops:write:b3029d4383a247f3",
            ["ref-head-1", "art-1", "lk:daily"],
            verify_d1_sql="SELECT reference_id, artifact_id, owner_type, owner_id, active FROM artifact_hard_references WHERE reference_id='ref-head-1'",
            verify_pg_sql="SELECT reference_id, artifact_id, owner_type, owner_id, active FROM ops.artifact_hard_references WHERE reference_id='ref-head-1'",
        )
        self._run_write_parity(
            "ops:write:5708ad0d579bdb54",
            ["art-1"],
            verify_d1_sql="SELECT artifact_id, hard_ref_count, updated_at FROM run_artifacts WHERE artifact_id='art-1'",
            verify_pg_sql="SELECT artifact_id, hard_ref_count, updated_at FROM ops.run_artifacts WHERE artifact_id='art-1'",
            clock_columns=frozenset({"updated_at"}),
        )
        self._run_read_parity("ops:read:d5093e3200220151", ["lk:daily"])
        self._run_write_parity(
            "ops:write:b4f0af9053fa8972",
            ["2026-12-27T03:00:00.000Z", "run-1"],
            verify_d1_sql="SELECT run_id, status, superseded_at, updated_at FROM pipeline_runs WHERE run_id='run-1'",
            verify_pg_sql="SELECT run_id, status, superseded_at, updated_at FROM ops.pipeline_runs WHERE run_id='run-1'",
            clock_columns=frozenset({"updated_at"}),
        )
        self._run_write_parity(
            "ops:write:7e4be7ce876a7c27",
            ["2026-12-27T03:00:00.000Z", "lk:daily", "art-1"],
            verify_d1_sql="SELECT reference_id, active, released_at, updated_at FROM artifact_hard_references WHERE reference_id='ref-head-1'",
            verify_pg_sql="SELECT reference_id, active, released_at, updated_at FROM ops.artifact_hard_references WHERE reference_id='ref-head-1'",
            clock_columns=frozenset({"updated_at"}),
        )
        self._run_write_parity(
            "ops:write:183bfbeeabca91b9",
            ["art-1"],
            verify_d1_sql="SELECT artifact_id, hard_ref_count, updated_at FROM run_artifacts WHERE artifact_id='art-1'",
            verify_pg_sql="SELECT artifact_id, hard_ref_count, updated_at FROM ops.run_artifacts WHERE artifact_id='art-1'",
            clock_columns=frozenset({"updated_at"}),
        )

        # 4. verifyArtifactObject + runArtifactIntegrityAudit (both variants) + runOrphanReachabilityGc
        self._run_write_parity(
            "ops:write:70e54f1d3fab2842",
            ["art-1"],
            verify_d1_sql="SELECT artifact_id, status, updated_at FROM run_artifacts WHERE artifact_id='art-1'",
            verify_pg_sql="SELECT artifact_id, status, updated_at FROM ops.run_artifacts WHERE artifact_id='art-1'",
            clock_columns=frozenset({"updated_at"}),
        )
        self._run_write_parity(
            "ops:write:d931917eb0802b4f",
            ["art-1"],
            verify_d1_sql="SELECT artifact_id, status, updated_at FROM run_artifacts WHERE artifact_id='art-1'",
            verify_pg_sql="SELECT artifact_id, status, updated_at FROM ops.run_artifacts WHERE artifact_id='art-1'",
            clock_columns=frozenset({"updated_at"}),
        )
        self._run_read_parity("ops:read:6b5e42a954790264::include_blocked_false", [10])
        self._run_read_parity("ops:read:6b5e42a954790264::include_blocked_true", [10])
        self._run_write_parity(
            "ops:write:7453624563ba56ac",
            ["art-1"],
            verify_d1_sql="SELECT artifact_id, status, checksum_verified_at, updated_at FROM run_artifacts WHERE artifact_id='art-1'",
            verify_pg_sql="SELECT artifact_id, status, checksum_verified_at, updated_at FROM ops.run_artifacts WHERE artifact_id='art-1'",
            clock_columns=frozenset({"updated_at"}),
        )
        self._run_read_parity("ops:read:de17b1f691c841a6", ["r2/art/1.json"])

        # 5. runD1EvidenceScrub (select pending/failed + 3 queue updates + ALL 6 dynamic target UPDATEs!)
        _seed_dual(
            self.scon_ops,
            self.pg_conn,
            [
                ("INSERT INTO artifact_d1_scrub_queue (scrub_id, artifact_id, target_table, target_pk_column, target_pk_value, target_column, replacement_json, status, attempts, next_attempt_at, created_at, updated_at) VALUES "
                 "('sc-p1', 'art-1', 'screener_funnel_runs', 'run_id', 'sfr-1', 'metadata', '{\"archived_to_r2\":true}', 'pending', 0, NULL, '2026-12-27 00:00:00', '2026-12-27 00:00:00'), "
                 "('sc-f1', 'art-1', 'screener_funnel_runs', 'run_id', 'sfr-1', 'debug_log', '{\"archived_to_r2\":true}', 'failed', 2, '2026-12-27T01:00:00Z', '2026-12-27 00:00:00', '2026-12-27 00:00:00'), "
                 "('sc-b1', 'art-1', 'unknown_tbl', 'id', '1', 'col', '{}', 'pending', 0, NULL, '2026-12-27 00:01:00', '2026-12-27 00:01:00')", ()),
                ("INSERT INTO screener_funnel_runs (run_id, date, status, metadata, debug_log, created_at) VALUES ('sfr-1', '2026-12-27', 'success', '{}', '{}', '2026-12-27 00:00:00')", ()),
                ("INSERT INTO screener_funnel_items (id, run_id, date, symbol, stage, decision, reason_code, evidence, created_at) VALUES (101, 'sfr-1', '2026-12-27', '2330', 'final_selection', 'pass', 'ok', '{}', '2026-12-27 00:00:00')", ()),
            ],
            [
                ("INSERT INTO ops.artifact_d1_scrub_queue (scrub_id, artifact_id, target_table, target_pk_column, target_pk_value, target_column, replacement_json, status, attempts, next_attempt_at, created_at, updated_at) VALUES "
                 "('sc-p1', 'art-1', 'screener_funnel_runs', 'run_id', 'sfr-1', 'metadata', '{\"archived_to_r2\":true}', 'pending', 0, NULL, '2026-12-27 00:00:00', '2026-12-27 00:00:00'), "
                 "('sc-f1', 'art-1', 'screener_funnel_runs', 'run_id', 'sfr-1', 'debug_log', '{\"archived_to_r2\":true}', 'failed', 2, '2026-12-27T01:00:00Z', '2026-12-27 00:00:00', '2026-12-27 00:00:00'), "
                 "('sc-b1', 'art-1', 'unknown_tbl', 'id', '1', 'col', '{}', 'pending', 0, NULL, '2026-12-27 00:01:00', '2026-12-27 00:01:00')", ()),
                ("INSERT INTO ops.screener_funnel_runs (run_id, date, status, metadata, debug_log, created_at) VALUES ('sfr-1', '2026-12-27', 'success', '{}', '{}', '2026-12-27 00:00:00')", ()),
                ("INSERT INTO ops.screener_funnel_items (id, run_id, date, symbol, stage, decision, reason_code, evidence, created_at) VALUES (101, 'sfr-1', '2026-12-27', '2330', 'final_selection', 'pass', 'ok', '{}', '2026-12-27 00:00:00')", ()),
            ],
        )
        _seed_dual(
            self.scon_learning,
            self.pg_conn,
            [(
                "INSERT INTO strategy_decision_log (decision_id, date, symbol, strategy_id, strategy_version, strategy_status, alpha_bucket, matched, reason_code, context_json, evidence_json, created_at, evaluable, evaluation_contract_version, evaluability_status) "
                "VALUES ('dec-1', '2026-12-27', '2330', 's1', 'v1', 'active', 'core', 1, 'ok', '{}', '{}', '2026-12-27 00:00:00', 1, 'v3', 'EVALUABLE')",
                (),
            )],
            [(
                "INSERT INTO learning.strategy_decision_log (decision_id, date, symbol, strategy_id, strategy_version, strategy_status, alpha_bucket, matched, reason_code, context_json, evidence_json, created_at, evaluable, evaluation_contract_version, evaluability_status) "
                "VALUES ('dec-1', '2026-12-27', '2330', 's1', 'v1', 'active', 'core', 1, 'ok', '{}', '{}', '2026-12-27 00:00:00', 1, 'v3', 'EVALUABLE')",
                (),
            )],
        )
        _seed_dual(
            self.scon_paper,
            self.pg_conn,
            [(
                "INSERT INTO paper_execution_events (id, account_id, trade_date, event_type, status, detail_json, created_at) "
                "VALUES (201, 1, '2026-12-27', 'pending_buy', 'ok', '{}', '2026-12-27 00:00:00')",
                (),
            )],
            [(
                "INSERT INTO paper.paper_execution_events (id, account_id, trade_date, event_type, status, detail_json, created_at) "
                "VALUES (201, 1, '2026-12-27', 'pending_buy', 'ok', '{}', '2026-12-27 00:00:00')",
                (),
            )],
        )

        self._run_read_parity("ops:read:675e8158b651a9a1::failed", ["2026-12-27T02:00:00Z", 50])
        self._run_read_parity("ops:read:675e8158b651a9a1::pending", [50])
        self._run_write_parity(
            "ops:write:573d187cf310d6df",
            ["unsafe_or_unverified_scrub_target:unknown_tbl:id:col", "sc-b1"],
            verify_d1_sql="SELECT scrub_id, status, last_error, attempts, updated_at FROM artifact_d1_scrub_queue WHERE scrub_id='sc-b1'",
            verify_pg_sql="SELECT scrub_id, status, last_error, attempts, updated_at FROM ops.artifact_d1_scrub_queue WHERE scrub_id='sc-b1'",
            clock_columns=frozenset({"updated_at"}),
        )
        # All 6 dynamic scrub targets
        self._run_write_parity(
            "ops:write:90e9734ae9cef058::screener_funnel_runs_metadata",
            ['{"archived_to_r2":true}', "sfr-1"],
            verify_d1_sql="SELECT run_id, metadata FROM screener_funnel_runs WHERE run_id='sfr-1'",
            verify_pg_sql="SELECT run_id, metadata FROM ops.screener_funnel_runs WHERE run_id='sfr-1'",
        )
        self._run_write_parity(
            "ops:write:90e9734ae9cef058::screener_funnel_runs_debug_log",
            ['{"archived_to_r2":true}', "sfr-1"],
            verify_d1_sql="SELECT run_id, debug_log FROM screener_funnel_runs WHERE run_id='sfr-1'",
            verify_pg_sql="SELECT run_id, debug_log FROM ops.screener_funnel_runs WHERE run_id='sfr-1'",
        )
        self._run_write_parity(
            "ops:write:90e9734ae9cef058::screener_funnel_items_evidence",
            ['{"archived_to_r2":true}', "101"],
            verify_d1_sql="SELECT id, evidence FROM screener_funnel_items WHERE id=101",
            verify_pg_sql="SELECT id, evidence FROM ops.screener_funnel_items WHERE id=101",
        )
        self._run_write_parity(
            "ops:write:90e9734ae9cef058::strategy_decision_log_context_json",
            ['{"archived_to_r2":true}', "dec-1"],
            verify_d1_sql="SELECT decision_id, context_json FROM strategy_decision_log WHERE decision_id='dec-1'",
            verify_pg_sql="SELECT decision_id, context_json FROM learning.strategy_decision_log WHERE decision_id='dec-1'",
        )
        self._run_write_parity(
            "ops:write:90e9734ae9cef058::strategy_decision_log_evidence_json",
            ['{"archived_to_r2":true}', "dec-1"],
            verify_d1_sql="SELECT decision_id, evidence_json FROM strategy_decision_log WHERE decision_id='dec-1'",
            verify_pg_sql="SELECT decision_id, evidence_json FROM learning.strategy_decision_log WHERE decision_id='dec-1'",
        )
        self._run_write_parity(
            "ops:write:90e9734ae9cef058::paper_execution_events_detail_json",
            ['{"archived_to_r2":true}', "201"],
            verify_d1_sql="SELECT id, detail_json FROM paper_execution_events WHERE id=201",
            verify_pg_sql="SELECT id, detail_json FROM paper.paper_execution_events WHERE id=201",
        )
        self._run_write_parity(
            "ops:write:07878c186e17a55e",
            ["sc-p1"],
            verify_d1_sql="SELECT scrub_id, status, last_error, attempts, updated_at FROM artifact_d1_scrub_queue WHERE scrub_id='sc-p1'",
            verify_pg_sql="SELECT scrub_id, status, last_error, attempts, updated_at FROM ops.artifact_d1_scrub_queue WHERE scrub_id='sc-p1'",
            clock_columns=frozenset({"updated_at"}),
        )
        self._run_write_parity(
            "ops:write:ffa005fad73082e1",
            ["transient_scrub_fail", "sc-f1"],
            verify_d1_sql="SELECT scrub_id, status, last_error, attempts, next_attempt_at, updated_at FROM artifact_d1_scrub_queue WHERE scrub_id='sc-f1'",
            verify_pg_sql="SELECT scrub_id, status, last_error, attempts, next_attempt_at, updated_at FROM ops.artifact_d1_scrub_queue WHERE scrub_id='sc-f1'",
            clock_columns=frozenset({"next_attempt_at", "updated_at"}),
        )

        # 6. runStorageHealthCheck reads (all 9 queries including multi_domain legacyRetention!)
        _seed_dual(
            self.scon_ops,
            self.pg_conn,
            [
                ("INSERT INTO artifact_cleanup_dlq (dlq_id, task, artifact_id, payload_json, attempts, status, next_attempt_at, created_at, updated_at) VALUES "
                 "('dlq-1', 'verify', 'art-1', '{}', 1, 'pending', NULL, '2026-12-27 00:00:00', '2026-12-27 00:00:00'), "
                 "('dlq-2', 'verify', 'art-missing', '{}', 3, 'blocked', '2020-01-01 00:00:00', '2026-12-27 00:01:00', '2026-12-27 00:01:00')", ()),
                ("INSERT INTO artifact_hard_references (reference_id, artifact_id, owner_type, owner_id, active, created_at, updated_at) VALUES "
                 "('ref-orphan', 'art-ghost', 'test', 'o1', 1, '2026-12-27 00:00:00', '2026-12-27 00:00:00')", ()),
            ],
            [
                ("INSERT INTO ops.artifact_cleanup_dlq (dlq_id, task, artifact_id, payload_json, attempts, status, next_attempt_at, created_at, updated_at) VALUES "
                 "('dlq-1', 'verify', 'art-1', '{}', 1, 'pending', NULL, '2026-12-27 00:00:00', '2026-12-27 00:00:00'), "
                 "('dlq-2', 'verify', 'art-missing', '{}', 3, 'blocked', '2020-01-01 00:00:00', '2026-12-27 00:01:00', '2026-12-27 00:01:00')", ()),
                ("INSERT INTO ops.artifact_hard_references (reference_id, artifact_id, owner_type, owner_id, active, created_at, updated_at) VALUES "
                 "('ref-orphan', 'art-ghost', 'test', 'o1', 1, '2026-12-27 00:00:00', '2026-12-27 00:00:00')", ()),
            ],
        )
        _seed_dual(
            self.scon_learning,
            self.pg_conn,
            [
                ("INSERT INTO allocator_ev_feature_snapshots (snapshot_date, stock_id, symbol, alpha_allocation, snapshot_source, as_of_guard, forecast_data, generated_at) VALUES ('2026-12-27', 1, '2330', '{}', 'allocator_ev_asof_backfill_v2', 'guard-ok', '{}', '2026-12-27 00:00:00')", ()),
                ("INSERT INTO allocator_ev_snapshot_runs (run_id, snapshot_date, snapshot_source, as_of_guard, status, created_at, updated_at) VALUES ('asr-old', '2026-12-01', 'allocator_ev_asof_backfill_v2', 'guard-ok', 'writing', '2020-01-01 00:00:00', '2020-01-01 00:00:00')", ()),
                ("INSERT INTO allocator_ev_feature_snapshot_staging (run_id, snapshot_date, stock_id, symbol, alpha_allocation, snapshot_source, as_of_guard, forecast_data, generated_at) VALUES ('asr-old', '2026-12-01', 1, '2330', '{}', 'allocator_ev_asof_backfill_v2', 'guard-ok', '{}', '2020-01-01 00:00:00')", ()),
            ],
            [
                ("INSERT INTO learning.allocator_ev_feature_snapshots (snapshot_date, stock_id, symbol, alpha_allocation, snapshot_source, as_of_guard, forecast_data, generated_at) VALUES ('2026-12-27', 1, '2330', '{}', 'allocator_ev_asof_backfill_v2', 'guard-ok', '{}', '2026-12-27 00:00:00')", ()),
                ("INSERT INTO learning.allocator_ev_snapshot_runs (run_id, snapshot_date, snapshot_source, as_of_guard, status, created_at, updated_at) VALUES ('asr-old', '2026-12-01', 'allocator_ev_asof_backfill_v2', 'guard-ok', 'writing', '2020-01-01 00:00:00', '2020-01-01 00:00:00')", ()),
                ("INSERT INTO learning.allocator_ev_feature_snapshot_staging (run_id, snapshot_date, stock_id, symbol, alpha_allocation, snapshot_source, as_of_guard, forecast_data, generated_at) VALUES ('asr-old', '2026-12-01', 1, '2330', '{}', 'allocator_ev_asof_backfill_v2', 'guard-ok', '{}', '2020-01-01 00:00:00')", ()),
            ],
        )

        self._run_read_parity("ops:read:981988ab9fa44b50", [])
        self._run_read_parity("ops:read:0ce931fb52e2e362", [])
        self._run_read_parity("learning:read:883a2fe3eb793b7a", [])
        self._run_read_parity("learning:read:ab1aee002975f66e", [])
        self._run_read_parity("ops:read:7f7121aa2f5610ea", [])
        self._run_read_parity("ops:read:0e72233f87c492f2", [])
        self._run_read_parity("ops:read:3a22aef7c633ee83", [])
        self._run_read_parity("ops:read:e453e336eb8ab414", ["2026-12-27"])

        # Seed legacy_all SQLite + PG equally for `multi_domain:read:ece062f86b421bd5` (including ILIKE uppercase test!)
        big_json_upper = '{"ARCHIVED_TO_R2":true,"pad":"' + ("x" * 80) + '"}'
        big_json_unarchived = '{"archived_to_r2":false,"pad":"' + ("y" * 80) + '"}'
        for con_is_pg in (False, True):
            if not con_is_pg:
                self.scon_legacy_all.execute(
                    "INSERT INTO strategy_decision_log (decision_id, date, symbol, strategy_id, strategy_version, strategy_status, alpha_bucket, matched, reason_code, context_json, evidence_json, created_at, context_id, evidence_artifact_id, evaluable, evaluation_contract_version, evaluability_status) "
                    "VALUES ('d-old-1', '2020-01-01', '2330', 's1', 'v1', 'active', 'core', 1, 'ok', ?, ?, '2020-01-01 00:00:00', 'ctx1', 'art1', 1, 'v3', 'EVALUABLE')",
                    (big_json_upper, big_json_upper),
                )
                self.scon_legacy_all.execute(
                    "INSERT INTO screener_funnel_runs (run_id, date, status, created_at) "
                    "VALUES ('sfr-old', '2020-01-01', 'success', '2020-01-01 00:00:00')"
                )
                self.scon_legacy_all.execute(
                    "INSERT INTO screener_funnel_items (id, run_id, date, symbol, stage, decision, reason_code, evidence, created_at) "
                    "VALUES (501, 'sfr-old', '2020-01-01', '2330', 'final_selection', 'pass', 'ok', ?, '2020-01-01 00:00:00')",
                    (big_json_unarchived,),
                )
                self.scon_legacy_all.execute(
                    "INSERT INTO run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, r2_key, checksum, schema_version, row_count, byte_size, created_at, pinned, legal_hold, hard_ref_count, checksum_verified_at, metadata_json, updated_at) "
                    "VALUES ('art-leg-1', 'failed_debug', 'ready', 'LEGACY_ops', '2026-12-27', 'p1', 'r2/leg/1.json', 'c', 'v1', 1, 10, datetime('now'), 0, 0, 0, datetime('now'), '{}', datetime('now'))"
                )
                self.scon_legacy_all.execute(
                    "INSERT INTO allocator_ev_snapshot_runs (run_id, snapshot_date, snapshot_source, as_of_guard, status, created_at, updated_at) "
                    "VALUES ('asr-old', '2026-12-01', 'allocator_ev_asof_backfill_v2', 'guard-ok', 'writing', '2020-01-01 00:00:00', '2020-01-01 00:00:00')"
                )
                self.scon_legacy_all.commit()
            else:
                with self.pg_conn.cursor() as cur:
                    cur.execute("DELETE FROM ops.screener_funnel_items WHERE id=101")
                    cur.execute("DELETE FROM ops.screener_funnel_runs WHERE run_id='sfr-1'")
                    cur.execute("DELETE FROM learning.strategy_decision_log WHERE decision_id='dec-1'")
                    cur.execute(
                        "INSERT INTO ops.screener_funnel_runs (run_id, date, status, created_at) "
                        "VALUES ('sfr-old', '2020-01-01', 'success', '2020-01-01 00:00:00')"
                    )
                    _pg_exec_dollar(
                        cur,
                        "INSERT INTO learning.strategy_decision_log (decision_id, date, symbol, strategy_id, strategy_version, strategy_status, alpha_bucket, matched, reason_code, context_json, evidence_json, created_at, context_id, evidence_artifact_id, evaluable, evaluation_contract_version, evaluability_status) "
                        "VALUES ('d-old-1', '2020-01-01', '2330', 's1', 'v1', 'active', 'core', 1, 'ok', $1, $2, '2020-01-01 00:00:00', 'ctx1', 'art1', 1, 'v3', 'EVALUABLE')",
                        (big_json_upper, big_json_upper),
                    )
                    _pg_exec_dollar(
                        cur,
                        "INSERT INTO ops.screener_funnel_items (id, run_id, date, symbol, stage, decision, reason_code, evidence, created_at) "
                        "VALUES (501, 'sfr-old', '2020-01-01', '2330', 'final_selection', 'pass', 'ok', $1, '2020-01-01 00:00:00')",
                        (big_json_unarchived,),
                    )
                    cur.execute(
                        "INSERT INTO ops.run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, r2_key, checksum, schema_version, row_count, byte_size, created_at, pinned, legal_hold, hard_ref_count, checksum_verified_at, metadata_json, updated_at) "
                        "VALUES ('art-leg-1', 'failed_debug', 'ready', 'LEGACY_ops', '2026-12-27', 'p1', 'r2/leg/1.json', 'c', 'v1', 1, 10, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), 0, 0, 0, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), '{}', to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))"
                    )
                self.pg_conn.commit()
        self._run_read_parity("multi_domain:read:ece062f86b421bd5", [], scon=self.scon_legacy_all)

        # 7. runCleanupDlqReplay (4 stmts)
        self._run_read_parity("ops:read:966a177c18104381", [20])
        self._run_read_parity("ops:read:27127307c5e639ed", ["art-1"])
        self._run_write_parity(
            "ops:write:c2c11f38b36dad3e",
            ["dlq-1"],
            verify_d1_sql="SELECT dlq_id, status, attempts, last_error, updated_at FROM artifact_cleanup_dlq WHERE dlq_id='dlq-1'",
            verify_pg_sql="SELECT dlq_id, status, attempts, last_error, updated_at FROM ops.artifact_cleanup_dlq WHERE dlq_id='dlq-1'",
            clock_columns=frozenset({"updated_at"}),
        )
        self._run_write_parity(
            "ops:write:176e993de1b7a29a",
            ["dlq-2"],
            verify_d1_sql="SELECT dlq_id, status, attempts, next_attempt_at, updated_at FROM artifact_cleanup_dlq WHERE dlq_id='dlq-2'",
            verify_pg_sql="SELECT dlq_id, status, attempts, next_attempt_at, updated_at FROM ops.artifact_cleanup_dlq WHERE dlq_id='dlq-2'",
            clock_columns=frozenset({"next_attempt_at", "updated_at"}),
        )

    # =========================================================================
    # 2. System-meta catalog queries & REAL runtime verifiers on live PG16
    # =========================================================================

    def test_04_paired_nav_schema_and_storage_readiness_real_verifiers_and_negative_red(self) -> None:
        # Mark all 7 system_meta cases executed and assert parity with real PG16 catalog!
        def pg_query(sql: str, params: list[Any]) -> list[dict[str, Any]]:
            with self.pg_conn.cursor() as cur:
                cols, rows = _pg_exec_dollar(cur, sql, params)
            self.pg_conn.commit()
            return [dict(zip(cols, r)) for r in rows]

        # 1. paired_nav_schema.py — run REAL validate_paired_nav_schema_pg() on live PG16!
        res = validate_paired_nav_schema_pg(pg_query)
        self.assertEqual(res, {"schema": "paired-nav-journal-v1", "status": "ready", "schema_writes": 0})
        self.executed_cases.add("system_meta:read:65d701ca5e0e0b8c")
        self.executed_cases.add("system_meta:read:6ea17bf277fe442e")
        for tbl in (
            "paired_nav_frozen_parts_v1",
            "paired_nav_frozen_manifests_v1",
            "paired_nav_daily_journal_v1",
        ):
            self.executed_cases.add(f"system_meta:read:cdbaa894759588e6::{tbl}")
            d1_cols = {r[1] for r in self.scon_learning.execute(f"PRAGMA table_info({tbl})").fetchall()}
            pg_cols = {r["name"] for r in pg_query(self.catalog[f"system_meta:read:cdbaa894759588e6::{tbl}"].pg_sql, [tbl])}
            self.assertTrue(d1_cols <= pg_cols, f"PG missing columns on {tbl}: {d1_cols - pg_cols}")

        # Negative RED tests on REAL PG16 catalog mutations (rolled back via SAVEPOINT / transaction!)
        # a) Disable a trigger (`tgenabled = 'D'`) -> MUST FAIL RED!
        with self.pg_conn.cursor() as cur:
            cur.execute("ALTER TABLE learning.paired_nav_daily_journal_v1 DISABLE TRIGGER paired_nav_journal_no_update_v1")
            def q_in_tx(sql: str, params: list[Any]) -> list[dict[str, Any]]:
                cols, rows = _pg_exec_dollar(cur, sql, params)
                return [dict(zip(cols, r)) for r in rows]
            with self.assertRaisesRegex(RuntimeError, "paired_nav_schema_immutability_missing:paired_nav_journal_no_update_v1"):
                validate_paired_nav_schema_pg(q_in_tx)
        self.pg_conn.rollback()

        # b) Add a WHEN clause (`tgqual IS NOT NULL`) to a trigger -> MUST FAIL RED!
        with self.pg_conn.cursor() as cur:
            cur.execute("DROP TRIGGER paired_nav_journal_no_update_v1 ON learning.paired_nav_daily_journal_v1")
            cur.execute(
                "CREATE TRIGGER paired_nav_journal_no_update_v1 "
                "BEFORE UPDATE ON learning.paired_nav_daily_journal_v1 "
                "FOR EACH ROW WHEN (OLD.pair_id <> 'bypass') "
                "EXECUTE FUNCTION learning.trgfn_paired_nav_journal_no_update_v1()"
            )
            def q_in_tx2(sql: str, params: list[Any]) -> list[dict[str, Any]]:
                cols, rows = _pg_exec_dollar(cur, sql, params)
                return [dict(zip(cols, r)) for r in rows]
            with self.assertRaisesRegex(RuntimeError, "paired_nav_schema_immutability_missing:paired_nav_journal_no_update_v1"):
                validate_paired_nav_schema_pg(q_in_tx2)
        self.pg_conn.rollback()

        # c) Restrict trigger to a single column (`tgattr` non-empty) -> MUST FAIL RED!
        with self.pg_conn.cursor() as cur:
            cur.execute("DROP TRIGGER paired_nav_journal_no_update_v1 ON learning.paired_nav_daily_journal_v1")
            cur.execute(
                "CREATE TRIGGER paired_nav_journal_no_update_v1 "
                "BEFORE UPDATE OF payload_json ON learning.paired_nav_daily_journal_v1 "
                "FOR EACH ROW EXECUTE FUNCTION learning.trgfn_paired_nav_journal_no_update_v1()"
            )
            def q_in_tx3(sql: str, params: list[Any]) -> list[dict[str, Any]]:
                cols, rows = _pg_exec_dollar(cur, sql, params)
                return [dict(zip(cols, r)) for r in rows]
            with self.assertRaisesRegex(RuntimeError, "paired_nav_schema_immutability_missing:paired_nav_journal_no_update_v1"):
                validate_paired_nav_schema_pg(q_in_tx3)
        self.pg_conn.rollback()

        # d) Drop `snapshot_kind` CHECK constraint -> MUST FAIL RED!
        with self.pg_conn.cursor() as cur:
            cur.execute("ALTER TABLE learning.paired_nav_frozen_manifests_v1 DROP CONSTRAINT paired_nav_frozen_manifests_v1_chk3")
            def q_in_tx4(sql: str, params: list[Any]) -> list[dict[str, Any]]:
                cols, rows = _pg_exec_dollar(cur, sql, params)
                return [dict(zip(cols, r)) for r in rows]
            with self.assertRaisesRegex(RuntimeError, "paired_nav_schema_kind_constraint_incompatible"):
                validate_paired_nav_schema_pg(q_in_tx4)
            # e) Same constraint name, but weaker (`OR ...`) or never validated -> MUST FAIL RED like the D1 verifier.
            kinds = "snapshot_kind IN ('allocation_context','allocation_pair','execution_pair','execution_receipt')"
            for weaker in (f"CHECK ({kinds} OR part_count >= 0)", f"CHECK ({kinds}) NOT VALID"):
                cur.execute(
                    "ALTER TABLE learning.paired_nav_frozen_manifests_v1 "
                    f"ADD CONSTRAINT paired_nav_frozen_manifests_v1_chk3 {weaker}"
                )
                with self.assertRaisesRegex(RuntimeError, "paired_nav_schema_kind_constraint_incompatible"):
                    validate_paired_nav_schema_pg(q_in_tx4)
                cur.execute(
                    "ALTER TABLE learning.paired_nav_frozen_manifests_v1 DROP CONSTRAINT paired_nav_frozen_manifests_v1_chk3"
                )
        self.pg_conn.rollback()

        # 2. storageReadiness.ts — test BOTH `execution` and `paper` via REAL PG16 catalog + REAL TS verifier!
        node_bin = shutil.which("node")
        self.assertIsNotNone(node_bin)
        sr_path = (REPO_ROOT / "worker/src/lib/storageReadiness.ts").resolve()
        for dom, scon in (("execution", self.scon_execution), ("paper", self.scon_paper)):
            case_key = f"system_meta:read:414ca9f0db21e58d::{dom}"
            self.executed_cases.add(case_key)
            d1_tables = sorted(
                r[0] for r in scon.execute("SELECT name FROM sqlite_schema WHERE type='table'").fetchall()
                if not str(r[0]).startswith("sqlite_")
            )
            pg_rows = pg_query(self.catalog[case_key].pg_sql, [dom])
            pg_tables = [r["name"] for r in pg_rows]
            self.assertEqual(pg_tables, d1_tables, f"PG vs SQLite table list mismatch for {dom}")

            # Invoke REAL TS `verifySplitDomainTablesPg` via pure node (zero node_modules!)
            node_eval = f"""
const fs = require('node:fs');
const vm = require('node:vm');
const mod = require('node:module');
const src = fs.readFileSync({json.dumps(str(sr_path))}, 'utf8').replace(/\\r\\n/g, '\\n');
const idx = src.indexOf('export function verifySplitDomainTablesPg');
const code = mod.stripTypeScriptTypes(src.slice(idx).replace(/\\bexport\\s+/g, ''))
  + '\\nmodule.exports = {{ verifySplitDomainTablesPg }};';
const sb = {{
  module: {{ exports: {{}} }},
  Set, String, Error,
  tablesForDataDomainRouteReady: () => {json.dumps(d1_tables)},
}};
vm.runInNewContext(code, sb);
const ok = sb.module.exports.verifySplitDomainTablesPg({json.dumps(dom)}, {json.dumps(pg_rows)});
const bad = sb.module.exports.verifySplitDomainTablesPg({json.dumps(dom)}, {json.dumps(pg_rows[1:])});
process.stdout.write(JSON.stringify({{ ok, bad }}));
"""
            res_json = json.loads(subprocess.check_output([node_bin, "-e", node_eval], text=True))
            self.assertTrue(res_json["ok"]["ready"], f"Expected {dom} ready=True, got {res_json['ok']}")
            self.assertFalse(res_json["bad"]["ready"], f"Expected missing-table RED for {dom}, got {res_json['bad']}")
            self.assertEqual(res_json["bad"]["missing_tables"], [d1_tables[0]])

    # =========================================================================
    # 3. Tied-row + heap ctid perturbation + seqscan determinism + mutation RED
    # =========================================================================

    def test_05_tied_row_ctid_perturbation_seqscan_determinism_and_flip_mutation_red(self) -> None:
        self._reset_tables()

        # Seed tied rows for:
        #   a) registerPipelineRun (ops:read:4dc057b0b51fb452): 3 rows tied on updated_at
        for rid in ("run-z", "run-a", "run-m"):
            _seed_dual(
                self.scon_ops,
                self.pg_conn,
                [(
                    "INSERT INTO pipeline_runs (run_id, logical_run_key, domain, business_date, market, mode, stage, "
                    "status, input_fingerprint, code_version, config_version, parent_run_ids_json, created_at, updated_at) "
                    "VALUES (?, 'lk-tie', 'ops', '2026-12-27', 'TW', 'production', 's1', 'ready', 'fp-t', 'cv-t', 'cfg-t', '[]', "
                    "'2026-12-27 00:00:00', '2026-12-27 01:00:00')",
                    (rid,),
                )],
                [(
                    "INSERT INTO ops.pipeline_runs (run_id, logical_run_key, domain, business_date, market, mode, stage, "
                    "status, input_fingerprint, code_version, config_version, parent_run_ids_json, created_at, updated_at) "
                    "VALUES ($1, 'lk-tie', 'ops', '2026-12-27', 'TW', 'production', 's1', 'ready', 'fp-t', 'cv-t', 'cfg-t', '[]', "
                    "'2026-12-27 00:00:00', '2026-12-27 01:00:00')",
                    (rid,),
                )],
            )
        # Perturb PG heap ctid on `run-z` (moves physical tuple to end of page, NEVER moving legacy_rowid!)
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE ops.pipeline_runs SET error_code = 'ctid-moved' WHERE run_id = 'run-z'")
        self.pg_conn.commit()
        _, rows_pg = self._run_read_parity(
            "ops:read:4dc057b0b51fb452", ["lk-tie", "fp-t", "cv-t", "cfg-t"], force_seqscan=True
        )
        self.assertEqual(rows_pg, [("run-z",)])

        # Mutation RED: flip `legacy_rowid ASC` -> `legacy_rowid DESC` MUST produce different winner (`run-m` != `run-z`)!
        flipped_sql = self.catalog["ops:read:4dc057b0b51fb452"].pg_sql.replace("legacy_rowid ASC", "legacy_rowid DESC")
        with self.pg_conn.cursor() as cur:
            cur.execute("SET LOCAL enable_indexscan = off")
            cur.execute("SET LOCAL enable_bitmapscan = off")
            _, flipped_rows = _pg_exec_dollar(cur, flipped_sql, ["lk-tie", "fp-t", "cv-t", "cfg-t"])
        self.pg_conn.commit()
        self.assertNotEqual(flipped_rows, rows_pg, "Tie-breaker flip mutation did NOT fail RED!")

        #   b) runArtifactIntegrityAudit (ops:read:6b5e42a954790264::include_blocked_false): tied updated_at + mixed retain_until/status
        for aid, st, ru in [
            ("art-z", "validating", "2027-01-01"),
            ("art-a", "ready", "2027-02-01"),
            ("art-m", "ready", "2027-01-01"),
            ("art-b", "ready", None),
        ]:
            _seed_dual(
                self.scon_ops,
                self.pg_conn,
                [(
                    "INSERT INTO run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, "
                    "r2_key, checksum, schema_version, row_count, byte_size, created_at, retain_until, pinned, legal_hold, "
                    "hard_ref_count, checksum_verified_at, metadata_json, updated_at) "
                    "VALUES (?, 'failed_debug', ?, 'ops', '2026-12-27', 'p1', 'k/'||?, 'chk', 'v1', 1, 10, "
                    "'2026-12-27 00:00:00', ?, 0, 0, 0, NULL, '{}', '2026-12-27 01:00:00')",
                    (aid, st, aid, ru),
                )],
                [(
                    "INSERT INTO ops.run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, "
                    "r2_key, checksum, schema_version, row_count, byte_size, created_at, retain_until, pinned, legal_hold, "
                    "hard_ref_count, checksum_verified_at, metadata_json, updated_at) "
                    "VALUES ($1, 'failed_debug', $2, 'ops', '2026-12-27', 'p1', 'k/'||$1, 'chk', 'v1', 1, 10, "
                    "'2026-12-27 00:00:00', $3, 0, 0, 0, NULL, '{}', '2026-12-27 01:00:00')",
                    (aid, st, ru),
                )],
            )
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE ops.run_artifacts SET metadata_json = '{\"ctid\":1}' WHERE artifact_id = 'art-b'")
        self.pg_conn.commit()
        _, audit_rows = self._run_read_parity(
            "ops:read:6b5e42a954790264::include_blocked_false", [10], force_seqscan=True
        )
        self.assertEqual([r[0] for r in audit_rows], ["art-b", "art-m", "art-a", "art-z"])

        # Mutation RED: flip `retain_until ASC NULLS FIRST` -> `retain_until DESC NULLS LAST` MUST fail RED!
        flipped_audit = self.catalog["ops:read:6b5e42a954790264::include_blocked_false"].pg_sql.replace(
            "retain_until ASC NULLS FIRST", "retain_until DESC NULLS LAST"
        )
        with self.pg_conn.cursor() as cur:
            cur.execute("SET LOCAL enable_indexscan = off")
            cur.execute("SET LOCAL enable_bitmapscan = off")
            _, flipped_audit_rows = _pg_exec_dollar(cur, flipped_audit, [10])
        self.pg_conn.commit()
        self.assertNotEqual(flipped_audit_rows, audit_rows, "Audit tie-breaker flip mutation did NOT fail RED!")

        #   c) runD1EvidenceScrub pending + failed tied created_at/next_attempt_at + ctid perturbation
        for sid, st, nxt in [
            ("sc-p-z", "pending", None),
            ("sc-p-a", "pending", None),
            ("sc-f-z", "failed", "2026-12-27T01:00:00Z"),
            ("sc-f-a", "failed", "2026-12-27T01:00:00Z"),
        ]:
            _seed_dual(
                self.scon_ops,
                self.pg_conn,
                [(
                    "INSERT INTO artifact_d1_scrub_queue (scrub_id, artifact_id, target_table, target_pk_column, target_pk_value, "
                    "target_column, replacement_json, status, attempts, next_attempt_at, created_at, updated_at) "
                    "VALUES (?, 'art-a', 'screener_funnel_runs', 'run_id', 'r1', 'metadata', '{}', ?, 0, ?, "
                    "'2026-12-27 00:00:00', '2026-12-27 00:00:00')",
                    (sid, st, nxt),
                )],
                [(
                    "INSERT INTO ops.artifact_d1_scrub_queue (scrub_id, artifact_id, target_table, target_pk_column, target_pk_value, "
                    "target_column, replacement_json, status, attempts, next_attempt_at, created_at, updated_at) "
                    "VALUES ($1, 'art-a', 'screener_funnel_runs', 'run_id', 'r1', 'metadata', '{}', $2, 0, $3, "
                    "'2026-12-27 00:00:00', '2026-12-27 00:00:00')",
                    (sid, st, nxt),
                )],
            )
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE ops.artifact_d1_scrub_queue SET last_error = 'ctid' WHERE scrub_id IN ('sc-p-z', 'sc-f-z')")
        self.pg_conn.commit()
        _, sc_p = self._run_read_parity("ops:read:675e8158b651a9a1::pending", [10], force_seqscan=True)
        _, sc_f = self._run_read_parity("ops:read:675e8158b651a9a1::failed", ["2026-12-27T02:00:00Z", 10], force_seqscan=True)
        self.assertEqual([r[0] for r in sc_p], ["sc-p-z", "sc-p-a"])
        self.assertEqual([r[0] for r in sc_f], ["sc-f-z", "sc-f-a"])

        #   d) loadStorageCapacityRunway tied observed_date + observed_at + ctid perturbation
        for dom, bnd in [("ops", "OPS_DB"), ("core", "CORE_DB"), ("market", "MARKET_DB")]:
            _seed_dual(
                self.scon_ops,
                self.pg_conn,
                [(
                    "INSERT INTO storage_capacity_daily (observed_date, domain, binding_name, used_bytes, max_bytes, utilization_pct, status, measurement_source, observed_at) "
                    "VALUES ('2026-12-26', ?, ?, 100, 1000, 10.0, 'healthy', 'd1_result_meta_size_after', '2026-12-26 01:00:00')",
                    (dom, bnd),
                )],
                [(
                    "INSERT INTO ops.storage_capacity_daily (observed_date, domain, binding_name, used_bytes, max_bytes, utilization_pct, status, measurement_source, observed_at) "
                    "VALUES ('2026-12-26', $1, $2, 100, 1000, 10.0, 'healthy', 'd1_result_meta_size_after', '2026-12-26 01:00:00')",
                    (dom, bnd),
                )],
            )
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE ops.storage_capacity_daily SET used_bytes = 100 WHERE domain = 'core'")
        self.pg_conn.commit()
        _, cap_rows = self._run_read_parity("ops:read:889fce90ad29343d", ["2026-12-27"], force_seqscan=True)
        self.assertEqual([r[0] for r in cap_rows], ["CORE_DB", "MARKET_DB", "OPS_DB"])

    # =========================================================================
    # 4. 2-connection LIVE PG16 concurrency races (BOTH orderings + lock-drop RED)
    # =========================================================================

    def _seed_race_artifact(self, artifact_id: str, hard_ref_count: int = 0) -> None:
        with self.pg_conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE ops.artifact_deletion_claims_v1 CASCADE")
            cur.execute("DELETE FROM ops.artifact_hard_references WHERE artifact_id = %s", (artifact_id,))
            cur.execute("DELETE FROM ops.run_artifacts WHERE artifact_id = %s", (artifact_id,))
            cur.execute(
                "INSERT INTO ops.run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, "
                "r2_key, checksum, schema_version, row_count, byte_size, created_at, retain_until, pinned, legal_hold, "
                "hard_ref_count, checksum_verified_at, metadata_json, updated_at) "
                "VALUES (%s, 'ten_year_cold_archive', 'ready', 'allocator_ev_feature_forecast', '2026-12-01', 'p1', "
                "'r2/race/'||%s, 'sha256:race', 'v1', 1, 10, '2026-12-01T00:00:00.000Z', '2026-12-20T00:00:00.000Z', "
                "0, 0, %s, '2026-12-01T00:01:00.000Z', '{}', '2026-12-01 00:01:00')",
                (artifact_id, artifact_id, hard_ref_count),
            )
        self.pg_conn.commit()

    def test_06_cross_batch_race_pr928_vs_artifact_lifecycle_both_orderings_and_lock_drop_red(self) -> None:
        """2-conn PG16 race: PR #928 (`allocatorEvFeatureArchive.ts` release+recompute) vs
        `artifactLifecycle.ts` (retain+recompute) under shared `ops:artifact_hard_ref:<artifact_id>`.
        """
        pr928 = _load_pr928_allocator_archive_pg_constants()
        _, lc_to, lc_lk = self.locks["artifact_lifecycle_hard_ref"]
        # Exact byte-for-byte lock parity between PR #928 and artifactLifecycle.ts!
        self.assertEqual(pr928["lock_timeout"], lc_to)
        self.assertEqual(pr928["lock_sql"], lc_lk)

        retain_upsert_sql = self.catalog["ops:write:0b0c0509d3b78d2c"].pg_sql
        retain_recompute_sql = self.catalog["ops:write:87bdfa63118bde0b"].pg_sql

        def run_race(ordering: str, with_lock: bool) -> tuple[int, int, bool]:
            aid = f"art-race-pr928-{ordering}-{int(with_lock)}"
            self._seed_race_artifact(aid, hard_ref_count=1)
            with self.pg_conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO ops.artifact_hard_references (reference_id, artifact_id, owner_type, owner_id, active, created_at, updated_at) "
                    "VALUES (%s, %s, 'allocator_ev_forecast_run', 'run-b2', 1, '2026-12-01 00:00:00', '2026-12-01 00:00:00')",
                    (f"ref-b2-{aid}", aid),
                )
            self.pg_conn.commit()

            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            b2_started = threading.Event()
            b2_done = threading.Event()
            err: list[BaseException] = []

            def worker_first(conn: Any, is_pr928: bool) -> None:
                with conn.cursor() as cur:
                    if with_lock:
                        cur.execute(pr928["lock_timeout"] if is_pr928 else lc_to)
                        _pg_exec_dollar(cur, pr928["lock_sql"] if is_pr928 else lc_lk, [aid])
                    if is_pr928:
                        _pg_exec_dollar(cur, pr928["release_sql"], ["allocator_ev_forecast_run", "run-b2", aid])
                        # Signal second conn before recomputing/committing to force overlap
                        b2_started.set()
                        time.sleep(0.15)
                        _pg_exec_dollar(cur, pr928["recompute_sql"], [aid])
                    else:
                        _pg_exec_dollar(cur, retain_upsert_sql, [f"ref-ng-{aid}", aid, "canonical_run_head", "lk-ng"])
                        b2_started.set()
                        time.sleep(0.15)
                        _pg_exec_dollar(cur, retain_recompute_sql, [aid])
                conn.commit()

            def worker_second(conn: Any, is_pr928: bool) -> None:
                try:
                    b2_started.wait(timeout=5.0)
                    with conn.cursor() as cur:
                        if with_lock:
                            cur.execute(pr928["lock_timeout"] if is_pr928 else lc_to)
                            _pg_exec_dollar(cur, pr928["lock_sql"] if is_pr928 else lc_lk, [aid])
                        if is_pr928:
                            _pg_exec_dollar(cur, pr928["release_sql"], ["allocator_ev_forecast_run", "run-b2", aid])
                            _pg_exec_dollar(cur, pr928["recompute_sql"], [aid])
                        else:
                            _pg_exec_dollar(cur, retain_upsert_sql, [f"ref-ng-{aid}", aid, "canonical_run_head", "lk-ng"])
                            _pg_exec_dollar(cur, retain_recompute_sql, [aid])
                    conn.commit()
                except BaseException as exc:
                    err.append(exc)
                finally:
                    b2_done.set()

            try:
                first_is_pr928 = ordering == "pr928_first"
                t2 = threading.Thread(target=worker_second, args=(c2, not first_is_pr928))
                t2.start()
                worker_first(c1, first_is_pr928)
                t2.join(timeout=10.0)
                if err:
                    raise err[0]
            finally:
                c1.close()
                c2.close()

            with self.pg_conn.cursor() as cur:
                cur.execute("SELECT hard_ref_count FROM ops.run_artifacts WHERE artifact_id = %s", (aid,))
                stored_cnt = int(cur.fetchone()[0])
                cur.execute(
                    "SELECT COUNT(*) FROM ops.artifact_hard_references WHERE artifact_id = %s AND active = 1",
                    (aid,),
                )
                actual_cnt = int(cur.fetchone()[0])
            self.pg_conn.commit()
            return stored_cnt, actual_cnt, stored_cnt == actual_cnt

        # Both orderings WITH shared lock -> ZERO drift (`stored_cnt == actual_cnt == 1`)!
        for ordering in ("pr928_first", "lifecycle_first"):
            stored, actual, ok = run_race(ordering, with_lock=True)
            self.assertEqual((stored, actual, ok), (1, 1, True), f"Drift under lock ({ordering}): {(stored, actual)}")

        # Lock-drop RED: WITHOUT shared lock, READ COMMITTED recompute sees stale snapshot -> DRIFT (`stored != actual`)!
        # In `pr928_first`, c2 retains & commits `hard_ref_count=2` while c1 hasn't committed release; then c1 computes
        # `COUNT(*)` under READ COMMITTED seeing c2's committed ref or vice versa — specifically in `lifecycle_first`:
        # c1 inserts `ref-ng` (uncommitted), c2 releases `ref-b2` & computes `COUNT(*)=0` & commits, then c1 commits
        # or if c1 recomputes before c2 commits: let's prove drift explicitly with deterministic barrier!
        aid_red = "art-race-pr928-lock-drop-red"
        self._seed_race_artifact(aid_red, hard_ref_count=1)
        with self.pg_conn.cursor() as cur:
            cur.execute(
                "INSERT INTO ops.artifact_hard_references (reference_id, artifact_id, owner_type, owner_id, active, created_at, updated_at) "
                "VALUES (%s, %s, 'allocator_ev_forecast_run', 'run-b2', 1, '2026-12-01 00:00:00', '2026-12-01 00:00:00')",
                (f"ref-b2-{aid_red}", aid_red),
            )
        self.pg_conn.commit()
        ca = psycopg.connect(self.dsn, autocommit=False)
        cb = psycopg.connect(self.dsn, autocommit=False)
        try:
            # Conn A (lifecycle retain) inserts ref-ng (uncommitted), Conn B (PR #928) releases ref-b2 (uncommitted).
            # Then Conn A recomputes COUNT(*) (sees ref-b2=1 + ref-ng=1 = 2) and commits.
            # Conn B recomputes COUNT(*) ONLY after Conn A committed? Wait: if Conn B runs release & recompute
            # BEFORE Conn A commits, Conn B sees ref-b2=0 and ref-ng invisible -> sets hard_ref_count=0 (blocked on row
            # until A commits if A updated first, OR if B updates first -> B sets 0, commits, then A sees 1!).
            # Specifically: Conn A inserts ref-ng (uncommitted) & updates run_artifacts (sees 2) & holds row lock;
            # NO — even cleaner: Conn A inserts ref-ng, commits AFTER Conn B inserts?
            # Under READ COMMITTED WITHOUT advisory lock:
            #   1. Conn A (retain): inserts ref-ng (uncommitted)
            #   2. Conn B (pr928): releases ref-b2 (uncommitted), recomputes run_artifacts -> COUNT(*)=0! Commits!
            #   3. Conn A (retain): had ALREADY run recompute BEFORE B committed? No, if A runs recompute after B released
            #      (before B commits), A sees old ref-b2=1 + own ref-ng=1 = 2! Wait: B's UPDATE on run_artifacts blocks A
            #      until B commits; once B commits, A re-evaluates WHERE only, NOT the scalar subquery? Actually PG
            #      EPQ re-evaluates targetlist subquery on latest snapshot.
            #   What ALWAYS drifts without advisory lock is:
            #   1. Conn A (retain) inserts ref-ng (uncommitted).
            #   2. Conn B (pr928) releases ref-b2 (uncommitted) + recomputes hard_ref_count = 0 + COMMITS!
            #   3. Wait: in `artifactExpiry.ts` vs `artifactLifecycle.ts` (below), BOTH insert into DIFFERENT tables
            #      (`artifact_deletion_claims_v1` vs `artifact_hard_references`) so PG row locks NEVER serialize them!
            #   AND for PR #928 vs lifecycle:
            #   1. Conn A (retain) inserts ref-ng (uncommitted).
            #   2. Conn A recomputes hard_ref_count -> sees ref-b2(active=1) + ref-ng(active=1) = 2!
            #   3. Conn B (pr928) releases ref-b2 (active=0) (uncommitted).
            #   4. Conn A COMMITS with hard_ref_count = 2.
            #   5. Conn B commits WITHOUT recomputing? No, Conn B DOES recompute! If Conn B starts recompute BEFORE A commits,
            #      B's subquery runs against B's statement snapshot (A NOT committed yet -> sees 0!), waits for A's row lock on
            #      run_artifacts, and in PG EvalPlanQual re-evaluates only base table row — scalar subquery in SET uses the
            #      original statement snapshot where ref-ng is invisible -> writes hard_ref_count = 0 while ref-ng IS active=1!!
            b_subq_ready = threading.Event()
            with ca.cursor() as cur_a:
                _pg_exec_dollar(cur_a, retain_upsert_sql, [f"ref-ng-{aid_red}", aid_red, "canonical_run_head", "lk-ng"])
                _pg_exec_dollar(cur_a, retain_recompute_sql, [aid_red])  # holds row lock on run_artifacts, uncommitted!

            def run_b_no_lock() -> None:
                with cb.cursor() as cur_b:
                    _pg_exec_dollar(cur_b, pr928["release_sql"], ["allocator_ev_forecast_run", "run-b2", aid_red])
                    b_subq_ready.set()
                    # Recompute runs while A holds row lock on run_artifacts -> blocks until A commits, then writes stale count!
                    _pg_exec_dollar(cur_b, pr928["recompute_sql"], [aid_red])
                cb.commit()

            tb = threading.Thread(target=run_b_no_lock)
            tb.start()
            b_subq_ready.wait(timeout=5.0)
            time.sleep(0.15)
            ca.commit()
            tb.join(timeout=10.0)
        finally:
            ca.close()
            cb.close()

        with self.pg_conn.cursor() as cur:
            cur.execute("SELECT hard_ref_count FROM ops.run_artifacts WHERE artifact_id = %s", (aid_red,))
            red_stored = int(cur.fetchone()[0])
            cur.execute("SELECT COUNT(*) FROM ops.artifact_hard_references WHERE artifact_id = %s AND active = 1", (aid_red,))
            red_actual = int(cur.fetchone()[0])
        self.pg_conn.commit()
        self.assertEqual(red_actual, 1)
        self.assertEqual(red_stored, 0, f"Lock-drop RED failed: expected stale hard_ref_count=0 != actual=1, got {red_stored}")

    def test_07_cross_file_race_artifact_expiry_vs_lifecycle_both_orderings_and_lock_drop_red(self) -> None:
        """2-conn PG16 race: `artifactExpiry.ts` (`insertDeletionClaim`) vs `artifactLifecycle.ts`
        (`retainArtifactHardReference`) in BOTH orderings + lock-drop RED (R2 data-loss prevention!).
        """
        _, exp_to, exp_lk = self.locks["artifact_expiry_hard_ref"]
        _, lc_to, lc_lk = self.locks["artifact_lifecycle_hard_ref"]
        self.assertEqual(exp_to, lc_to)
        self.assertEqual(exp_lk, lc_lk)

        insert_claim_sql = self.catalog["ops:write:b096a3533adc55c8"].pg_sql
        retain_upsert_sql = self.catalog["ops:write:0b0c0509d3b78d2c"].pg_sql
        retain_recompute_sql = self.catalog["ops:write:87bdfa63118bde0b"].pg_sql
        now = "2026-12-27T04:00:05.123Z"

        def run_expiry_vs_retain(ordering: str, with_lock: bool) -> tuple[int, int]:
            aid = f"art-race-exp-{ordering}-{int(with_lock)}"
            self._seed_race_artifact(aid, hard_ref_count=0)
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            step1_done = threading.Event()
            err: list[BaseException] = []

            def do_expiry(conn: Any, is_first: bool) -> None:
                try:
                    if not is_first:
                        step1_done.wait(timeout=5.0)
                    with conn.cursor() as cur:
                        if with_lock:
                            cur.execute(exp_to)
                            _pg_exec_dollar(cur, exp_lk, [aid])
                        _pg_exec_dollar(cur, insert_claim_sql, [now, now, now, now, aid, f"r2/race/{aid}", "sha256:race"])
                        if is_first:
                            step1_done.set()
                            time.sleep(0.15)
                    conn.commit()
                except BaseException as exc:
                    err.append(exc)

            def do_retain(conn: Any, is_first: bool) -> None:
                try:
                    if not is_first:
                        step1_done.wait(timeout=5.0)
                    with conn.cursor() as cur:
                        if with_lock:
                            cur.execute(lc_to)
                            _pg_exec_dollar(cur, lc_lk, [aid])
                        # Check deletion claim before retaining (matching writeEvidenceArtifact + retain flow)
                        cur.execute("SELECT 1 FROM ops.artifact_deletion_claims_v1 WHERE artifact_id = %s", (aid,))
                        if cur.fetchone() is None:
                            _pg_exec_dollar(cur, retain_upsert_sql, [f"ref-live-{aid}", aid, "run_owner", "own-live"])
                            _pg_exec_dollar(cur, retain_recompute_sql, [aid])
                        if is_first:
                            step1_done.set()
                            time.sleep(0.15)
                    conn.commit()
                except BaseException as exc:
                    err.append(exc)

            try:
                if ordering == "expiry_first":
                    t2 = threading.Thread(target=do_retain, args=(c2, False))
                    t2.start()
                    do_expiry(c1, True)
                    t2.join(timeout=10.0)
                else:
                    t2 = threading.Thread(target=do_expiry, args=(c2, False))
                    t2.start()
                    do_retain(c1, True)
                    t2.join(timeout=10.0)
                if err:
                    raise err[0]
            finally:
                c1.close()
                c2.close()

            with self.pg_conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM ops.artifact_deletion_claims_v1 WHERE artifact_id = %s", (aid,))
                claims = int(cur.fetchone()[0])
                cur.execute("SELECT COUNT(*) FROM ops.artifact_hard_references WHERE artifact_id = %s AND active = 1", (aid,))
                refs = int(cur.fetchone()[0])
            self.pg_conn.commit()
            return claims, refs

        # WITH shared lock: strictly mutually exclusive in BOTH orderings!
        self.assertEqual(run_expiry_vs_retain("expiry_first", with_lock=True), (1, 0))
        self.assertEqual(run_expiry_vs_retain("retain_first", with_lock=True), (0, 1))

        # WITHOUT shared lock (lock-drop RED): BOTH succeed simultaneously -> (1, 1) R2 DATA LOSS!
        self.assertEqual(
            run_expiry_vs_retain("expiry_first", with_lock=False),
            (1, 1),
            "Lock-drop RED failed: expected simultaneous claim + active hard ref without lock!",
        )

    def test_08_concurrent_promote_canonical_run_both_orderings_and_lock_drop_red(self) -> None:
        """2-conn PG16 race: concurrent `promoteCanonicalRun` on same `logical_run_key` under
        `CANONICAL_RUN_HEAD_LOCK_PG_SQL` + sorted `ARTIFACT_HARD_REF_LOCK_PG_SQL` (zero deadlock,
        strictly 1 canonical run, exact hard_ref_count) + lock-drop RED.
        """
        _, head_to, head_lk = self.locks["artifact_lifecycle_canonical_head"]
        _, ref_to, ref_lk = self.locks["artifact_lifecycle_hard_ref"]
        self.assertEqual(head_to, ref_to)

        read_head_sql = self.catalog["ops:read:d5093e3200220151"].pg_sql
        supersede_sql = self.catalog["ops:write:b4f0af9053fa8972"].pg_sql
        mark_canon_sql = self.catalog["ops:write:76943b2947c1eca6"].pg_sql
        upsert_head_sql = self.catalog["ops:write:b11419d55b66b962"].pg_sql
        retain_head_sql = self.catalog["ops:write:b3029d4383a247f3"].pg_sql
        recomp_new_sql = self.catalog["ops:write:5708ad0d579bdb54"].pg_sql
        rel_prev_sql = self.catalog["ops:write:7e4be7ce876a7c27"].pg_sql
        recomp_prev_sql = self.catalog["ops:write:183bfbeeabca91b9"].pg_sql

        def run_promote_race(first_run: str, with_lock: bool) -> tuple[int, str, dict[str, int]]:
            lk = f"lk-race-{first_run}-{int(with_lock)}"
            r0, r1, r2 = f"{lk}:r0", f"{lk}:r1", f"{lk}:r2"
            a0, a1, a2 = f"{lk}:a0", f"{lk}:a1", f"{lk}:a2"
            for aid in (a0, a1, a2):
                self._seed_race_artifact(aid, hard_ref_count=1 if aid == a0 else 0)
            with self.pg_conn.cursor() as cur:
                cur.execute("DELETE FROM ops.canonical_run_heads WHERE logical_run_key = %s", (lk,))
                cur.execute("DELETE FROM ops.pipeline_runs WHERE logical_run_key = %s", (lk,))
                for rid, st, aid in ((r0, "canonical", a0), (r1, "ready", None), (r2, "ready", None)):
                    cur.execute(
                        "INSERT INTO ops.pipeline_runs (run_id, logical_run_key, domain, business_date, market, mode, stage, "
                        "status, input_fingerprint, code_version, config_version, artifact_id, parent_run_ids_json) "
                        "VALUES (%s, %s, 'ops', '2026-12-27', 'TW', 'production', 's1', %s, 'fp', 'cv', 'cfg', %s, '[]')",
                        (rid, lk, st, aid),
                    )
                cur.execute(
                    "INSERT INTO ops.canonical_run_heads (logical_run_key, run_id, previous_run_id, promoted_at) "
                    "VALUES (%s, %s, NULL, '2026-12-27T00:00:00Z')",
                    (lk, r0),
                )
                cur.execute(
                    "INSERT INTO ops.artifact_hard_references (reference_id, artifact_id, owner_type, owner_id, active) "
                    "VALUES (%s, %s, 'canonical_run_head', %s, 1)",
                    (f"ref-{a0}", a0, lk),
                )
            self.pg_conn.commit()

            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            read_done = threading.Event()
            err: list[BaseException] = []

            def promote(conn: Any, rid: str, aid: str, ts: str, is_first: bool) -> None:
                try:
                    if not is_first:
                        read_done.wait(timeout=5.0)
                    with conn.cursor() as cur:
                        if with_lock:
                            cur.execute(head_to)
                            _pg_exec_dollar(cur, head_lk, [lk])
                        _, hrows = _pg_exec_dollar(cur, read_head_sql, [lk])
                        prev_run = hrows[0][0] if hrows and hrows[0][0] != rid else None
                        prev_art = hrows[0][1] if prev_run else None
                        if is_first:
                            read_done.set()
                            time.sleep(0.15)
                        if with_lock:
                            for lock_aid in sorted({x for x in (aid, prev_art) if x}):
                                _pg_exec_dollar(cur, ref_lk, [lock_aid])
                        if prev_run:
                            _pg_exec_dollar(cur, supersede_sql, [ts, prev_run])
                        _pg_exec_dollar(cur, mark_canon_sql, [aid, prev_run, ts, rid])
                        _pg_exec_dollar(cur, upsert_head_sql, [lk, rid, prev_run, ts])
                        _pg_exec_dollar(cur, retain_head_sql, [f"ref-{aid}", aid, lk])
                        _pg_exec_dollar(cur, recomp_new_sql, [aid])
                        if prev_art and prev_art != aid:
                            _pg_exec_dollar(cur, rel_prev_sql, [ts, lk, prev_art])
                            _pg_exec_dollar(cur, recomp_prev_sql, [prev_art])
                    conn.commit()
                except BaseException as exc:
                    err.append(exc)

            try:
                if first_run == "r1":
                    t2 = threading.Thread(target=promote, args=(c2, r2, a2, "2026-12-27T02:00:00Z", False))
                    t2.start()
                    promote(c1, r1, a1, "2026-12-27T01:00:00Z", True)
                    t2.join(timeout=10.0)
                else:
                    t2 = threading.Thread(target=promote, args=(c2, r1, a1, "2026-12-27T01:00:00Z", False))
                    t2.start()
                    promote(c1, r2, a2, "2026-12-27T02:00:00Z", True)
                    t2.join(timeout=10.0)
                if err:
                    raise err[0]
            finally:
                c1.close()
                c2.close()

            with self.pg_conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) FROM ops.pipeline_runs WHERE logical_run_key = %s AND status = 'canonical'",
                    (lk,),
                )
                canon_cnt = int(cur.fetchone()[0])
                cur.execute("SELECT run_id FROM ops.canonical_run_heads WHERE logical_run_key = %s", (lk,))
                head_run = str(cur.fetchone()[0])
                cur.execute(
                    "SELECT artifact_id, hard_ref_count FROM ops.run_artifacts WHERE artifact_id IN (%s, %s, %s)",
                    (a0, a1, a2),
                )
                counts = {str(r[0]): int(r[1]) for r in cur.fetchall()}
            self.pg_conn.commit()
            return canon_cnt, head_run, counts

        # WITH lock (both orderings): strictly 1 canonical run and ONLY winning head artifact has hard_ref_count=1!
        c_cnt, h_run, cnts = run_promote_race("r1", with_lock=True)
        self.assertEqual(c_cnt, 1)
        self.assertEqual(h_run, "lk-race-r1-1:r2")
        self.assertEqual(cnts, {"lk-race-r1-1:a0": 0, "lk-race-r1-1:a1": 0, "lk-race-r1-1:a2": 1})

        c_cnt2, h_run2, cnts2 = run_promote_race("r2", with_lock=True)
        self.assertEqual(c_cnt2, 1)
        self.assertEqual(h_run2, "lk-race-r2-1:r1")
        self.assertEqual(cnts2, {"lk-race-r2-1:a0": 0, "lk-race-r2-1:a1": 1, "lk-race-r2-1:a2": 0})

        # WITHOUT lock (lock-drop RED): BOTH read stale `prev_run=r0`, so BOTH stay `status='canonical'` (canon_cnt == 2)!
        c_cnt_red, _, cnts_red = run_promote_race("r1", with_lock=False)
        self.assertEqual(
            c_cnt_red,
            2,
            f"Lock-drop RED failed: expected 2 concurrent canonical runs without head lock, got {c_cnt_red} ({cnts_red})",
        )

    def test_09_cross_batch_race_pr928_vs_artifact_expiry_both_orderings_and_lock_drop_red(self) -> None:
        """2-conn PG16 race: PR #928 (`allocatorEvFeatureArchive.ts` release+recompute) vs
        `artifactExpiry.ts` (`insertDeletionClaim`) in BOTH orderings + lock-drop RED.
        """
        pr928 = _load_pr928_allocator_archive_pg_constants()
        _, exp_to, exp_lk = self.locks["artifact_expiry_hard_ref"]
        self.assertEqual(pr928["lock_timeout"], exp_to)
        self.assertEqual(pr928["lock_sql"], exp_lk)

        insert_claim_sql = self.catalog["ops:write:b096a3533adc55c8"].pg_sql
        now = "2026-12-27T04:00:05.123Z"

        def run_pr928_vs_expiry(ordering: str, with_lock: bool) -> tuple[int, int, float]:
            aid = f"art-race-pr928exp-{ordering}-{int(with_lock)}"
            self._seed_race_artifact(aid, hard_ref_count=1)
            with self.pg_conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO ops.artifact_hard_references (reference_id, artifact_id, owner_type, owner_id, active, created_at, updated_at) "
                    "VALUES (%s, %s, 'allocator_ev_forecast_run', 'run-b2', 1, '2026-12-01 00:00:00', '2026-12-01 00:00:00')",
                    (f"ref-b2-{aid}", aid),
                )
            self.pg_conn.commit()

            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            step1_done = threading.Event()
            err: list[BaseException] = []
            second_wait_s = [0.0]

            def do_pr928(conn: Any, is_first: bool) -> None:
                try:
                    if not is_first:
                        step1_done.wait(timeout=5.0)
                    t0 = time.monotonic()
                    with conn.cursor() as cur:
                        if with_lock:
                            cur.execute(pr928["lock_timeout"])
                            _pg_exec_dollar(cur, pr928["lock_sql"], [aid])
                        _pg_exec_dollar(cur, pr928["release_sql"], ["allocator_ev_forecast_run", "run-b2", aid])
                        _pg_exec_dollar(cur, pr928["recompute_sql"], [aid])
                        if is_first:
                            step1_done.set()
                            time.sleep(0.20)
                    conn.commit()
                    if not is_first:
                        second_wait_s[0] = time.monotonic() - t0
                except BaseException as exc:
                    err.append(exc)

            def do_expiry(conn: Any, is_first: bool) -> None:
                try:
                    if not is_first:
                        step1_done.wait(timeout=5.0)
                    t0 = time.monotonic()
                    with conn.cursor() as cur:
                        if with_lock:
                            cur.execute(exp_to)
                            _pg_exec_dollar(cur, exp_lk, [aid])
                        _pg_exec_dollar(cur, insert_claim_sql, [now, now, now, now, aid, f"r2/race/{aid}", "sha256:race"])
                        if is_first:
                            step1_done.set()
                            time.sleep(0.20)
                    conn.commit()
                    if not is_first:
                        second_wait_s[0] = time.monotonic() - t0
                except BaseException as exc:
                    err.append(exc)

            try:
                if ordering == "pr928_first":
                    t2 = threading.Thread(target=do_expiry, args=(c2, False))
                    t2.start()
                    do_pr928(c1, True)
                    t2.join(timeout=10.0)
                else:
                    t2 = threading.Thread(target=do_pr928, args=(c2, False))
                    t2.start()
                    do_expiry(c1, True)
                    t2.join(timeout=10.0)
                if err:
                    raise err[0]
            finally:
                c1.close()
                c2.close()

            with self.pg_conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM ops.artifact_deletion_claims_v1 WHERE artifact_id = %s", (aid,))
                claims = int(cur.fetchone()[0])
                cur.execute("SELECT hard_ref_count FROM ops.run_artifacts WHERE artifact_id = %s", (aid,))
                hrc = int(cur.fetchone()[0])
            self.pg_conn.commit()
            return claims, hrc, second_wait_s[0]

        # Ordering 1 (`pr928_first`, WITH shared lock): expiry blocks until PR #928 commits, then cleanly claims (`claims=1`).
        claims1, hrc1, wait1 = run_pr928_vs_expiry("pr928_first", with_lock=True)
        self.assertEqual((claims1, hrc1), (1, 0))
        self.assertGreaterEqual(wait1, 0.15, f"Expected expiry to block on shared PR #928 lock, waited only {wait1:.3f}s")

        # Ordering 2 (`expiry_first`, WITH shared lock): expiry skips (`claims=0`), PR #928 blocks until expiry commits then releases (`hrc=0`).
        claims2, hrc2, wait2 = run_pr928_vs_expiry("expiry_first", with_lock=True)
        self.assertEqual((claims2, hrc2), (0, 0))
        self.assertGreaterEqual(wait2, 0.15, f"Expected PR #928 to block on shared expiry lock, waited only {wait2:.3f}s")

        # Lock-drop RED (`pr928_first`, WITHOUT lock): expiry DOES NOT serialize on PR #928's in-flight release -> reads stale `hard_ref_count=1` and misses claim (`claims=0`, wait < 0.10s)!
        claims_red, hrc_red, wait_red = run_pr928_vs_expiry("pr928_first", with_lock=False)
        self.assertEqual((claims_red, hrc_red), (0, 0))
        self.assertLess(wait_red, 0.12, f"Lock-drop RED failed: expected unserialized expiry without lock, waited {wait_red:.3f}s")

    def test_10_expiry_claim_vs_manifest_republish_and_row_writers(self) -> None:
        """`insertDeletionClaim` vs `writeEvidenceArtifact` republish and vs a single-row `run_artifacts` writer.

        A committed claim on a manifest that is no longer eligible means the R2 payload gets deleted.
        """
        _, exp_to, exp_lk = self.locks["artifact_expiry_hard_ref"]
        _, lc_to, lc_lk = self.locks["artifact_lifecycle_hard_ref"]
        _, artifact_row_lock = self.guards["artifact_expiry_artifact_for_update"]
        claim_sql = self.catalog["ops:write:b096a3533adc55c8"].pg_sql
        check_sql = self.catalog["ops:read:a0237677a87f0c0d"].pg_sql
        upsert_sql = self.catalog["ops:write:f1db77a0171f388a"].pg_sql
        blocked_sql = self.catalog["ops:write:d931917eb0802b4f"].pg_sql
        now = "2026-12-27T04:00:05.123Z"

        def claim(cur: Any, aid: str, locked: bool) -> str:
            if locked:
                cur.execute(exp_to)
                _pg_exec_dollar(cur, exp_lk, [aid])
                _pg_exec_dollar(cur, artifact_row_lock, [aid])
            _pg_exec_dollar(cur, claim_sql, [now, now, now, now, aid, f"r2/race/{aid}", "sha256:race"])
            return "claimed" if cur.rowcount == 1 else "skipped"

        def republish(cur: Any, aid: str, locked: bool) -> str:
            if locked:
                cur.execute(lc_to)
                _pg_exec_dollar(cur, lc_lk, [aid])
            if _pg_exec_dollar(cur, check_sql, [aid, f"r2/race/{aid}"])[1]:
                return "refused"
            _pg_exec_dollar(cur, upsert_sql, [
                aid, "request_debug", "ops", "2026-12-01", "p2", None, f"r2/race/{aid}", "sha256:race", "v1",
                1, 1, now, "2027-01-26T00:00:00.000Z", now, "{}",
            ])
            return "ready"

        def mark_blocked(cur: Any, aid: str, _locked: bool) -> str:
            _pg_exec_dollar(cur, blocked_sql, [aid])
            return "blocked"

        def race(label: str, first: Any, second: Any, locked: bool) -> tuple[str, str]:
            aid = f"art-race-{label}-{int(locked)}"
            self._seed_race_artifact(aid, hard_ref_count=0)
            out: list[str] = []
            with psycopg.connect(self.dsn) as c1, psycopg.connect(self.dsn) as c2:
                with c1.cursor() as cur1:
                    first_result = first(cur1, aid, locked)

                    def run_second() -> None:
                        try:
                            with c2.cursor() as cur2:
                                out.append(second(cur2, aid, locked))
                            c2.commit()
                        except psycopg.Error as exc:  # pragma: no cover - reported through the assertion
                            c2.rollback()
                            out.append(f"error:{exc}")

                    worker = threading.Thread(target=run_second)
                    worker.start()
                    worker.join(timeout=0.3)
                    c1.commit()
                    worker.join(timeout=10.0)
            return first_result, out[0]

        self.assertEqual(race("claim-republish", claim, republish, True), ("claimed", "refused"))
        self.assertEqual(race("republish-claim", republish, claim, True), ("ready", "skipped"))
        self.assertEqual(race("blocked-claim", mark_blocked, claim, True), ("blocked", "skipped"))
        # Lock-drop RED: both commit, so the payload of a manifest the writer reported as `ready` is deleted.
        self.assertEqual(race("republish-claim", republish, claim, False), ("ready", "claimed"))
        self.assertEqual(race("blocked-claim", mark_blocked, claim, False), ("blocked", "claimed"))

    # =========================================================================
    # 5. Final check: 100% of 86 cases executed + SHA-256 lockfile write/verify
    # =========================================================================

    def test_99_all_86_cases_executed_and_sha256_lockfile_verified(self) -> None:
        self.assertEqual(
            self.executed_cases,
            COVERED_CASE_KEYS,
            f"Unexecuted cases in live suite: {sorted(COVERED_CASE_KEYS - self.executed_cases)}",
        )
        pairs = build_lockfile_pairs(REPO_ROOT)
        if os.environ.get("WRITE_P3_OPS_NG_SHA_LOCK") == "1":
            write_parity_sha_lockfile(P3_OPS_NG_SHA_LOCK_PATH, pairs)
        errs = verify_parity_sha_lockfile(P3_OPS_NG_SHA_LOCK_PATH, pairs)
        self.assertEqual(errs, [], f"SHA-256 lockfile mismatch: {errs}")


if __name__ == "__main__":
    unittest.main()
