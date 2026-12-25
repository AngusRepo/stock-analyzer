#!/usr/bin/env python3
"""Card #956 (P3 `ops` Phase 1 Batch 1): Live SQLite vs PostgreSQL 16 row-by-row &
column-by-column parity test suite covering 100% of ALL 120 Batch 1 `ops` statements
(129 branch variants across 12 `identity=reuse` Worker files) PLUS mandatory 2-connection
concurrent lock / lease / ticket / receipt / CAS race tests on real PostgreSQL 16.

Every single `ParityCase` pulls BOTH `d1_sql` and `pg_sql` directly from the live
production `.ts` files via `p3_ops_batch1_sql_catalog.load_all_ops_batch1_dual_sql()` —
ZERO copy-pasted production SQL strings in this test file.

Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PostgreSQL 16 (`LC_COLLATE='C'`)
instance. Fails closed if unset.
"""
from __future__ import annotations

import json
import os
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

from p3_ops_batch1_sql_catalog import load_all_ops_batch1_dual_sql  # noqa: E402
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
)

CATALOG = load_all_ops_batch1_dual_sql(REPO_ROOT)

# Declarative manifest of every case_key exercised in this live parity suite.
# Verified BOTH offline (test_p3_ops_batch1_coverage_offline.py) AND at runtime here
# to equal 100% of `set(CATALOG.keys())` (129 cases covering 120 unique statement_keys).
COVERED_CASE_KEYS: frozenset[str] = frozenset(
    {
        # 1. retentionRunLedger.ts (5)
        "ops:write:a14b48512ceee39f",
        "ops:read:e2bcbc54502b8eaf",
        "ops:write:c87f659b85e3c462",
        "ops:write:db20dd2e9c73c24f",
        "ops:write:a2bc80e6c6f4dc3a",
        # 2. retentionReleaseReconciliation.ts (5)
        "ops:read:a60cc52aad5cedde",
        "ops:read:ce6b5bfa58d120c0",
        "ops:write:9b1c5dad7ccb993a",
        "ops:write:351bbe2df5628835",
        "ops:write:e63010bd60998672",
        # 3. maintenanceLeaseYield.ts (7)
        "ops:read:454a079357da16db",
        "ops:write:2df56066a607162e",
        "ops:write:cbbda2a2e6d486d2",
        "ops:read:7cd2e3aaae33f104",
        "ops:write:487123350a85d00e",
        "ops:write:dd19a88d05aa70e8",
        "ops:write:f4f667d0708d8ef2",
        # 4. finlabCompletionOutbox.ts (8)
        "ops:write:a08c7ea72566a903",
        "ops:write:bb4d3ed3acceff0d",
        "ops:read:41dd9aae4b605af0",
        "ops:write:765c535f8a1c128c",
        "ops:read:56eb6642cf352064",
        "ops:read:e84e8113dd11ffa2",
        "ops:write:d14eb6e8e51ef874",
        "ops:write:4d639b7088384520",
        # 5. maintenanceBacklogDrain.ts (5)
        "ops:read:8903592c69329830",
        "ops:read:1a77de5d318eff90",
        "ops:read:d17a483e5fd973d2",
        "ops:write:2dc0c71f9b532e2f",
        "ops:write:cac9c5c52b4e9a16",
        # 6. screenerRecoveryWatchdog.ts (9)
        "ops:read:5e9f8ef98b40c050",
        "ops:read:a7cd7e9cfea942d4",
        "ops:write:f70cde49d9f4fbcf",
        "ops:write:8fe4859452a53bae",
        "ops:write:10780ba633cf1dd1",
        "ops:read:ab03e2f5a9cc436b",
        "ops:write:6b826297be28c665",
        "ops:read:1e36d733a7e4cb04",
        "ops:read:528c07f5581f6e6f",
        # 7. postScreenerContinuation.ts (7 keys -> 8 cases)
        "ops:write:c9fb35b49b00ec75",
        "ops:read:ba4292d874d3cac1",
        "ops:read:129b06efc2fa8fa5",
        "ops:write:2593b246b7c302f2::provenance",
        "ops:write:2593b246b7c302f2::transient",
        "ops:write:2355e9ab260db5fa",
        "ops:read:6953f4d89c3b9106",
        "ops:read:a4ef95a604b98722",
        # 8. eveningChainRootClosure.ts (7)
        "ops:read:d6821c7defb6d56e",
        "ops:read:e62ba0b5160ce453",
        "ops:read:89fb2e28b8d9d77b",
        "ops:read:31e4d316452ebb84",
        "ops:read:6955d03326ad342d",
        "ops:read:eb837b8fd89c1ceb",
        "ops:read:dcc5e85dba8d673c",
        # 9. postVerifyTaskCheckpoint.ts (10)
        "ops:read:5e3681ac59c1b51e",
        "ops:read:b4f07bf77d0d1a50",
        "ops:write:0e4f91be05aaf07f",
        "ops:read:539a6e0cfe01aa29",
        "ops:write:3be4b5c5d4e49610",
        "ops:write:6377797878a5c0a0",
        "ops:write:782b68d32cc549e7",
        "ops:write:7740c90b4d9d3ac6",
        "ops:read:0aabb4e636df4218",
        "ops:read:22970b0b1f3c0dd3",
        # 10. opsChainStageState.ts (13)
        "ops:read:d7172fd95584d8ac",
        "ops:write:752393ace7ee9f5a",
        "ops:write:54e2b1abb8e71944",
        "ops:write:a436672e00e21672",
        "ops:write:efac4c8870debec9",
        "ops:write:b2ec0d03455882bd",
        "ops:write:6a420b7622941d2e",
        "ops:read:21310880b0d6eeb6",
        "ops:write:1860c43475f5840f",
        "ops:write:9f68565c73d9a694",
        "ops:write:c3ddf941cc1b0238",
        "ops:write:641c1f23ce4a6245",
        "ops:read:d5e4cfb5aebbbb3a",
        # 11. schedulerExecutionTickets.ts (21 keys -> 23 cases)
        "ops:write:94243f178521ff58",
        "ops:write:454ed3ca32a6ff13",
        "ops:write:729abcb2852c0469",
        "ops:write:46670ff297e706ec",
        "ops:read:f6fa7a0b1d618cc9",
        "ops:write:a91be1277ece2cb2",
        "ops:write:7f6b0622ae744fa8",
        "ops:write:9e5277ec46a32f57",
        "ops:write:e892f1b22bdb9c84",
        "ops:write:6f38fff75d235f6d",
        "ops:write:45238f8a36890f21",
        "ops:write:3c75db42995d4ff1::in2_no_guard",
        "ops:write:3c75db42995d4ff1::in2_with_guard",
        "ops:read:0f5045433b65a324",
        "ops:write:12b6390a1dc9d941",
        "ops:write:c8b7eb153eec1532",
        "ops:write:47704b7380fb7463",
        "ops:write:b3acaec7df6de78e",
        "ops:read:8aeb1678238913f3",
        "ops:read:b9be00552f28c72f::without_origin",
        "ops:read:b9be00552f28c72f::with_origin",
        "ops:read:883713bab3db9be4::in2",
        "ops:read:f91aa1b1cf846722::in2",
        # 12. pipelineStageLease.ts (23 keys -> 29 cases)
        "ops:read:86b0d1efaff3f722",
        "ops:write:a97ae6931ddc7389",
        "ops:write:776c7fbf91c7f10e",
        "ops:write:b0b9a4d49c226866",
        "ops:write:196c210b04274b8b",
        "ops:write:98bd213a07cf2d42",
        "ops:write:00a28c29e81ec6d3",
        "ops:write:0ca416e5c7c6e5c7",
        "ops:read:5f185ecd6f113b0d",
        "ops:write:d5d0de991b0119b7",
        "ops:write:45d7c13df156a31e::default",
        "ops:write:45d7c13df156a31e::post_verify",
        "ops:write:de00c4e7ac553c57::default",
        "ops:write:de00c4e7ac553c57::post_verify",
        "ops:write:d4ef9e8ef19c2424::unscoped",
        "ops:write:d4ef9e8ef19c2424::fenced",
        "ops:write:346190a979cf8043::default",
        "ops:write:346190a979cf8043::post_verify",
        "ops:read:ef4e6fc1f4b32a7e",
        "ops:write:b3f2dd3560f2d2ea::default",
        "ops:write:b3f2dd3560f2d2ea::post_verify",
        "ops:write:ce5d773bd5ae4aee::default",
        "ops:write:ce5d773bd5ae4aee::post_verify",
        "ops:read:282a6449e34ce5ce",
        "ops:write:5d2a8828e5640d9e",
        "ops:write:dc49979c0ef8461b",
        "ops:write:76364c2e3d7fac75",
        "ops:write:dac550016d180826",
        "ops:write:6f5f644db2fcf7ed",
    }
)


def _require_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise RuntimeError(
            "CLOUDSQL_TEST_PG_DSN is required for live PG16 parity & concurrency tests (fail-closed)"
        )
    return dsn


def _connect_pg():
    import psycopg  # type: ignore[import-not-found]

    return psycopg.connect(_require_pg_dsn(), autocommit=False)


def _align_away_from_second_boundary() -> None:
    """Wait until fractional second is in [0.15, 0.35] so SQLite & PG `now` agree on TRUNC & ROUND."""
    while True:
        frac = time.time() % 1.0
        if 0.15 <= frac <= 0.35:
            return
        time.sleep(0.02)


def _exec_both(
    scon: sqlite3.Connection,
    pg_conn: Any,
    sqlite_sql: str,
    pg_sql: str,
    params: tuple[Any, ...] = (),
) -> None:
    import psycopg  # type: ignore[import-not-found]

    scon.execute(sqlite_sql, list(params))
    scon.commit()
    with psycopg.RawCursor(pg_conn) as cur:
        cur.execute(pg_sql, params if params else None)
    pg_conn.commit()


def _run_catalog_case(
    tc: unittest.TestCase,
    runner: DualDbParityRunner,
    executed_keys: set[str],
    case_key: str,
    *,
    case_suffix: str = "",
    params: tuple[Any, ...] = (),
    verify_d1_sql: str | None = None,
    verify_pg_sql: str | None = None,
    verify_params: tuple[Any, ...] = (),
    ordered: bool = True,
    clock_columns: tuple[str, ...] = (),
    json_columns: tuple[str, ...] = (),
    check_rowcount: bool = True,
) -> None:
    spec = CATALOG[case_key]
    cid = f"{case_key}{case_suffix}"
    rep = runner.run_case(
        ParityCase(
            case_id=cid,
            domain="ops",
            direction=spec.direction,  # type: ignore[arg-type]
            d1_sql=spec.d1_sql,
            pg_sql=spec.pg_sql,
            params=params,
            verify_d1_sql=verify_d1_sql,
            verify_pg_sql=verify_pg_sql,
            verify_params=verify_params,
            ordered=ordered,
            clock_columns=clock_columns,
            json_columns=json_columns,
            check_rowcount=check_rowcount,
        )
    )
    tc.assertTrue(rep.ok, f"Parity FAILED for {cid} ({spec.file}::{spec.export_const}.{spec.entry_name}): {rep.to_dict()}")
    executed_keys.add(case_key)


class TestP3OpsBatch1ParityLive(unittest.TestCase):
    """Row-by-row & column-by-column SQLite vs PG16 parity for 100% of Batch 1 (120 keys / 129 cases)."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.pg_conn = _connect_pg()
        cls.scon = bootstrap_domain_schemas_for_parity("ops", cls.pg_conn, repo_root=REPO_ROOT)
        cls.runner = DualDbParityRunner(cls.scon, cls.pg_conn)
        cls.executed_keys: set[str] = set()

        # Seed shared FK parent policy for retention tables
        _exec_both(
            cls.scon,
            cls.pg_conn,
            "INSERT INTO data_retention_policies (policy_id, domain, dataset_pattern, hot_retention_days, "
            "cold_retention_days, archive_store, action, hard_reference_protected, version, status, approved_reason) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            "INSERT INTO ops.data_retention_policies (policy_id, domain, dataset_pattern, hot_retention_days, "
            "cold_retention_days, archive_store, action, hard_reference_protected, version, status, approved_reason) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            ("pol-ops-v1", "ops", "ops:*", 30, 3650, "r2", "archive_delete", 1, 1, "active", "batch1 parity test"),
        )

    @classmethod
    def tearDownClass(cls) -> None:
        try:
            cls.scon.close()
        finally:
            cls.pg_conn.close()

    def test_01_retention_run_ledger_parity(self) -> None:
        r = self.runner
        ex = self.executed_keys
        # beginRun (insert + conflict update)
        for suffix in ("_insert", "_upsert"):
            _run_catalog_case(
                self, r, ex, "ops:write:a14b48512ceee39f",
                case_suffix=suffix,
                params=("ret-run-1", "pol-ops-v1", "2026-12-25"),
                verify_d1_sql="SELECT run_id, policy_id, business_date, status, last_error, completed_at FROM data_retention_runs WHERE run_id=?",
                verify_pg_sql="SELECT run_id, policy_id, business_date, status, last_error, completed_at FROM ops.data_retention_runs WHERE run_id=$1",
                verify_params=("ret-run-1",),
            )
        # checkpointRunItem (insert + conflict update)
        for suffix, deleted in (("_insert", 10), ("_upsert", 25)):
            _run_catalog_case(
                self, r, ex, "ops:write:c87f659b85e3c462",
                case_suffix=suffix,
                params=("ret-run-1", "ds-alpha", "success", 100, 10, 0, deleted, 4096, "2026-12-24", "k-1", 1, '{"ok":true}', None),
                verify_d1_sql="SELECT run_id, dataset_id, status, scanned_rows, deleted_rows, backlog_remaining, evidence_json, completed_at FROM data_retention_run_items WHERE run_id=? AND dataset_id=?",
                verify_pg_sql="SELECT run_id, dataset_id, status, scanned_rows, deleted_rows, backlog_remaining, evidence_json, completed_at FROM ops.data_retention_run_items WHERE run_id=$1 AND dataset_id=$2",
                verify_params=("ret-run-1", "ds-alpha"),
                clock_columns=("completed_at",),
            )
        # checkpointCursor (insert running + upsert cycle_complete)
        _run_catalog_case(
            self, r, ex, "ops:write:db20dd2e9c73c24f",
            case_suffix="_running",
            params=("pol-ops-v1", "ds-alpha", "running", "2026-12-24", "k-1", 0, 100, 10, 0, 25, 1, "ret-run-1", None),
            verify_d1_sql="SELECT policy_id, dataset_id, status, cursor_date, cursor_key, cycle, scanned_rows, deleted_rows, backlog_remaining, updated_at FROM data_retention_cursors WHERE policy_id=? AND dataset_id=?",
            verify_pg_sql="SELECT policy_id, dataset_id, status, cursor_date, cursor_key, cycle, scanned_rows, deleted_rows, backlog_remaining, updated_at FROM ops.data_retention_cursors WHERE policy_id=$1 AND dataset_id=$2",
            verify_params=("pol-ops-v1", "ds-alpha"),
            clock_columns=("updated_at",),
        )
        _run_catalog_case(
            self, r, ex, "ops:write:db20dd2e9c73c24f",
            case_suffix="_cycle_complete",
            params=("pol-ops-v1", "ds-alpha", "cycle_complete", "2026-12-25", "k-2", 1, 50, 5, 0, 5, 0, "ret-run-1", None),
            verify_d1_sql="SELECT policy_id, dataset_id, status, cursor_date, cursor_key, cycle, scanned_rows, deleted_rows, backlog_remaining, updated_at FROM data_retention_cursors WHERE policy_id=? AND dataset_id=?",
            verify_pg_sql="SELECT policy_id, dataset_id, status, cursor_date, cursor_key, cycle, scanned_rows, deleted_rows, backlog_remaining, updated_at FROM ops.data_retention_cursors WHERE policy_id=$1 AND dataset_id=$2",
            verify_params=("pol-ops-v1", "ds-alpha"),
            clock_columns=("updated_at",),
        )
        # loadCursor
        _run_catalog_case(
            self, r, ex, "ops:read:e2bcbc54502b8eaf",
            params=("pol-ops-v1", "ds-alpha"),
        )
        # finishRun
        _run_catalog_case(
            self, r, ex, "ops:write:a2bc80e6c6f4dc3a",
            params=("success", 150, 15, 0, 30, 8192, None, "ret-run-1"),
            verify_d1_sql="SELECT run_id, status, scanned_rows, deleted_rows, archived_bytes, last_error, completed_at FROM data_retention_runs WHERE run_id=?",
            verify_pg_sql="SELECT run_id, status, scanned_rows, deleted_rows, archived_bytes, last_error, completed_at FROM ops.data_retention_runs WHERE run_id=$1",
            verify_params=("ret-run-1",),
            clock_columns=("completed_at",),
        )

    def test_02_retention_release_reconciliation_parity(self) -> None:
        r = self.runner
        ex = self.executed_keys
        # Seed run_artifact
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, "
            "r2_key, checksum, schema_version, row_count, byte_size, created_at, updated_at) "
            "VALUES (?, 'ten_year_cold_archive', 'ready', 'retention_pol-ops-v1_ds-a', '2026-12-24', 'prod-1', "
            "'r2/art-1.json', 'chk-111', 'd1-retention-hot-window-drain-v1', 42, 1024, '2026-12-24 01:00:00', '2026-12-24 01:00:00')",
            "INSERT INTO ops.run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, "
            "r2_key, checksum, schema_version, row_count, byte_size, created_at, updated_at) "
            "VALUES ($1, 'ten_year_cold_archive', 'ready', 'retention_pol-ops-v1_ds-a', '2026-12-24', 'prod-1', "
            "'r2/art-1.json', 'chk-111', 'd1-retention-hot-window-drain-v1', 42, 1024, '2026-12-24 01:00:00', '2026-12-24 01:00:00')",
            ("art-rec-1",),
        )
        # loadRunArtifact (must match all 21 columns — ZERO legacy_rowid leak!)
        _run_catalog_case(self, r, ex, "ops:read:ce6b5bfa58d120c0", params=("art-rec-1",))
        # insertReconciledRun (insert + ignore duplicate)
        for suffix in ("_insert", "_ignore"):
            _run_catalog_case(
                self, r, ex, "ops:write:9b1c5dad7ccb993a",
                case_suffix=suffix,
                params=("ret-rec-1", "pol-ops-v1", "2026-12-24"),
                verify_d1_sql="SELECT run_id, policy_id, business_date, status, completed_at FROM data_retention_runs WHERE run_id=?",
                verify_pg_sql="SELECT run_id, policy_id, business_date, status, completed_at FROM ops.data_retention_runs WHERE run_id=$1",
                verify_params=("ret-rec-1",),
                clock_columns=("completed_at",),
            )
        # insertReconciledRunItem (insert + ignore duplicate)
        ev_json = json.dumps({"artifact_id": "art-rec-1", "checksum": "chk-111"})
        for suffix in ("_insert", "_ignore"):
            _run_catalog_case(
                self, r, ex, "ops:write:351bbe2df5628835",
                case_suffix=suffix,
                params=("ret-rec-1", "hot-drain:ds-a", 42, 42, 1024, ev_json),
                verify_d1_sql="SELECT run_id, dataset_id, status, deleted_rows, evidence_json FROM data_retention_run_items WHERE run_id=? AND dataset_id=?",
                verify_pg_sql="SELECT run_id, dataset_id, status, deleted_rows, evidence_json FROM ops.data_retention_run_items WHERE run_id=$1 AND dataset_id=$2",
                verify_params=("ret-rec-1", "hot-drain:ds-a"),
            )
        # checkSavedRunItem (hit + miss)
        _run_catalog_case(self, r, ex, "ops:read:a60cc52aad5cedde", case_suffix="_hit", params=(42, "art-rec-1", "chk-111"))
        _run_catalog_case(self, r, ex, "ops:read:a60cc52aad5cedde", case_suffix="_miss", params=(42, "art-rec-1", "wrong"))
        # upsertReconcileCursor
        _run_catalog_case(
            self, r, ex, "ops:write:e63010bd60998672",
            params=("pol-ops-v1", "release-reconcile:ds-a", "2026-12-24 01:00:00", "art-rec-1", 0),
            verify_d1_sql="SELECT policy_id, dataset_id, status, cursor_date, cursor_key, backlog_remaining, updated_at FROM data_retention_cursors WHERE policy_id=? AND dataset_id=?",
            verify_pg_sql="SELECT policy_id, dataset_id, status, cursor_date, cursor_key, backlog_remaining, updated_at FROM ops.data_retention_cursors WHERE policy_id=$1 AND dataset_id=$2",
            verify_params=("pol-ops-v1", "release-reconcile:ds-a"),
            clock_columns=("updated_at",),
        )

    def test_03_maintenance_lease_yield_parity(self) -> None:
        r = self.runner
        ex = self.executed_keys
        # upsertYieldRequest + readYieldRequest + deleteYieldRequest
        _run_catalog_case(
            self, r, ex, "ops:write:cbbda2a2e6d486d2",
            params=("grp1:yield-request", "yield-request:taskA", "req-owner-1", "+120 seconds"),
            verify_d1_sql="SELECT lease_group, task_name, owner_id, lease_expires_at, acquired_at, heartbeat_at FROM maintenance_task_leases WHERE lease_group=?",
            verify_pg_sql="SELECT lease_group, task_name, owner_id, lease_expires_at, acquired_at, heartbeat_at FROM ops.maintenance_task_leases WHERE lease_group=$1",
            verify_params=("grp1:yield-request",),
            clock_columns=("lease_expires_at", "acquired_at", "heartbeat_at"),
        )
        _run_catalog_case(self, r, ex, "ops:read:454a079357da16db", params=("grp1:yield-request",))
        _run_catalog_case(
            self, r, ex, "ops:write:2df56066a607162e",
            params=("grp1:yield-request", "req-owner-1"),
            verify_d1_sql="SELECT COUNT(*) AS cnt FROM maintenance_task_leases WHERE lease_group=?",
            verify_pg_sql="SELECT COUNT(*) AS cnt FROM ops.maintenance_task_leases WHERE lease_group=$1",
            verify_params=("grp1:yield-request",),
        )
        # claimRunStepLease (fresh claim + blocked foreign claim + same-owner renew)
        _run_catalog_case(
            self, r, ex, "ops:write:487123350a85d00e",
            case_suffix="_fresh",
            params=("grp2", "audit-json-retention:queue", "owner-step1", "+600 seconds"),
        )
        _run_catalog_case(
            self, r, ex, "ops:write:487123350a85d00e",
            case_suffix="_blocked_foreign",
            params=("grp2", "audit-json-retention:queue", "owner-step2", "+600 seconds"),
        )
        # readRunStepHolder
        _run_catalog_case(
            self, r, ex, "ops:read:7cd2e3aaae33f104",
            params=("grp2",),
            clock_columns=("lease_expires_at",),
        )
        # Backdate acquired_at to test takeoverLeakedRunStepLease
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE maintenance_task_leases SET acquired_at='2020-01-01 00:00:00' WHERE lease_group=?",
            "UPDATE ops.maintenance_task_leases SET acquired_at='2020-01-01 00:00:00' WHERE lease_group=$1",
            ("grp2",),
        )
        _run_catalog_case(
            self, r, ex, "ops:write:dd19a88d05aa70e8",
            params=("audit-json-retention:queue", "owner-step2", "+600 seconds", "grp2", "owner-step1", "-120 seconds"),
        )
        # releaseRunStepLease
        _run_catalog_case(
            self, r, ex, "ops:write:f4f667d0708d8ef2",
            params=("grp2", "owner-step2"),
            verify_d1_sql="SELECT COUNT(*) AS cnt FROM maintenance_task_leases WHERE lease_group=?",
            verify_pg_sql="SELECT COUNT(*) AS cnt FROM ops.maintenance_task_leases WHERE lease_group=$1",
            verify_params=("grp2",),
        )

    def test_04_finlab_completion_outbox_parity(self) -> None:
        r = self.runner
        ex = self.executed_keys
        # insertStage (fresh + duplicate no-op + forced reset on error)
        _run_catalog_case(
            self, r, ex, "ops:write:a08c7ea72566a903",
            case_suffix="_fresh",
            params=("2026-12-25", "finlab_market", "2026-12-25:finlab-completion-v1", '{"runId":"r1","force":false}', 0, "r1"),
            verify_d1_sql="SELECT business_date, stage, canonical_run_id, status, cursor_key FROM pipeline_stage_runs WHERE business_date=? AND stage=?",
            verify_pg_sql="SELECT business_date, stage, canonical_run_id, status, cursor_key FROM ops.pipeline_stage_runs WHERE business_date=$1 AND stage=$2",
            verify_params=("2026-12-25", "finlab_market"),
        )
        # Set to error, test forced reset
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE pipeline_stage_runs SET status='error', attempt_count=1 WHERE business_date=? AND stage=?",
            "UPDATE ops.pipeline_stage_runs SET status='error', attempt_count=1 WHERE business_date=$1 AND stage=$2",
            ("2026-12-25", "finlab_market"),
        )
        _run_catalog_case(
            self, r, ex, "ops:write:a08c7ea72566a903",
            case_suffix="_force_reset",
            params=("2026-12-25", "finlab_market", "2026-12-25:finlab-completion-v1", '{"runId":"r2","force":true}', 1, "r2"),
            verify_d1_sql="SELECT status, attempt_count, cursor_key FROM pipeline_stage_runs WHERE business_date=? AND stage=?",
            verify_pg_sql="SELECT status, attempt_count, cursor_key FROM ops.pipeline_stage_runs WHERE business_date=$1 AND stage=$2",
            verify_params=("2026-12-25", "finlab_market"),
        )
        # Set waiting, test rearmMarketStage + readMarketStageStatus
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE pipeline_stage_runs SET status='waiting', attempt_count=2 WHERE business_date=? AND stage=?",
            "UPDATE ops.pipeline_stage_runs SET status='waiting', attempt_count=2 WHERE business_date=$1 AND stage=$2",
            ("2026-12-25", "finlab_market"),
        )
        _run_catalog_case(
            self, r, ex, "ops:write:bb4d3ed3acceff0d",
            params=('{"runId":"r3","force":false}', "2026-12-25"),
            verify_d1_sql="SELECT status, attempt_count, cursor_key FROM pipeline_stage_runs WHERE business_date=? AND stage='finlab_market'",
            verify_pg_sql="SELECT status, attempt_count, cursor_key FROM ops.pipeline_stage_runs WHERE business_date=$1 AND stage='finlab_market'",
            verify_params=("2026-12-25",),
        )
        _run_catalog_case(self, r, ex, "ops:read:41dd9aae4b605af0", params=("2026-12-25",))
        # Seed finlab_sequence as expired running + finlab_progress as error
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, cursor_key, attempt_count, lease_owner, lease_expires_at) "
            "VALUES ('2026-12-25', 'finlab_sequence', '2026-12-25:finlab-completion-v1', 'running', '{\"runId\":\"r3\"}', 1, 'old-owner', '2020-01-01 00:00:00')",
            "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status, cursor_key, attempt_count, lease_owner, lease_expires_at) "
            "VALUES ('2026-12-25', 'finlab_sequence', '2026-12-25:finlab-completion-v1', 'running', '{\"runId\":\"r3\"}', 1, 'old-owner', '2020-01-01 00:00:00')",
        )
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status) "
            "VALUES ('2026-12-25', 'finlab_progress', '2026-12-25:finlab-completion-v1', 'error')",
            "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status) "
            "VALUES ('2026-12-25', 'finlab_progress', '2026-12-25:finlab-completion-v1', 'error')",
        )
        # requeueRetryableStages + listQueuedStages + readStageState + closeSupersededProgress + decrementWaitingAttemptCount
        _run_catalog_case(
            self, r, ex, "ops:write:765c535f8a1c128c",
            params=("2026-12-25", "2026-12-25:finlab-completion-v1"),
            verify_d1_sql="SELECT stage, status, lease_owner FROM pipeline_stage_runs WHERE business_date=? AND stage IN ('finlab_market','finlab_sequence') ORDER BY stage",
            verify_pg_sql="SELECT stage, status, lease_owner FROM ops.pipeline_stage_runs WHERE business_date=$1 AND stage IN ('finlab_market','finlab_sequence') ORDER BY stage",
            verify_params=("2026-12-25",),
        )
        _run_catalog_case(
            self, r, ex, "ops:read:56eb6642cf352064",
            params=("2026-12-25", "2026-12-25:finlab-completion-v1"),
            ordered=False,
        )
        _run_catalog_case(self, r, ex, "ops:read:e84e8113dd11ffa2", params=("2026-12-25", "finlab_market"))
        _run_catalog_case(
            self, r, ex, "ops:write:d14eb6e8e51ef874",
            params=("2026-12-25",),
            verify_d1_sql="SELECT status, last_error FROM pipeline_stage_runs WHERE business_date=? AND stage='finlab_progress'",
            verify_pg_sql="SELECT status, last_error FROM ops.pipeline_stage_runs WHERE business_date=$1 AND stage='finlab_progress'",
            verify_params=("2026-12-25",),
        )
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE pipeline_stage_runs SET status='waiting', attempt_count=2, lease_owner=NULL WHERE business_date='2026-12-25' AND stage='finlab_sequence'",
            "UPDATE ops.pipeline_stage_runs SET status='waiting', attempt_count=2, lease_owner=NULL WHERE business_date='2026-12-25' AND stage='finlab_sequence'",
        )
        _run_catalog_case(
            self, r, ex, "ops:write:4d639b7088384520",
            params=("2026-12-25", "finlab_sequence", "2026-12-25:finlab-completion-v1"),
            verify_d1_sql="SELECT attempt_count FROM pipeline_stage_runs WHERE business_date='2026-12-25' AND stage='finlab_sequence'",
            verify_pg_sql="SELECT attempt_count FROM ops.pipeline_stage_runs WHERE business_date='2026-12-25' AND stage='finlab_sequence'",
        )

    def test_05_maintenance_backlog_drain_parity(self) -> None:
        r = self.runner
        ex = self.executed_keys
        # Seed audit-json-retention ticket
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, "
            "business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, metadata_json) "
            "VALUES ('t-drain-1', 'dk-drain-1', 't-drain-1', 'audit-json-retention', 'audit-json-retention', "
            "'2026-12-25', 'run-drain-1', 't-drain-1:attempt:1', 'physical_root', 'running', 'durable_queue', 1, 'chk-d1', '{}')",
            "INSERT INTO ops.scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, "
            "business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, metadata_json) "
            "VALUES ('t-drain-1', 'dk-drain-1', 't-drain-1', 'audit-json-retention', 'audit-json-retention', "
            "'2026-12-25', 'run-drain-1', 't-drain-1:attempt:1', 'physical_root', 'running', 'durable_queue', 1, 'chk-d1', '{}')",
        )
        _run_catalog_case(self, r, ex, "ops:read:8903592c69329830", params=("2026-12-25", "audit-json-retention", "run-drain-1"))
        _run_catalog_case(self, r, ex, "ops:read:1a77de5d318eff90", params=("t-drain-1", "run-drain-1", "audit-json-retention", "2026-12-25"))
        _run_catalog_case(self, r, ex, "ops:read:d17a483e5fd973d2", params=("t-drain-1", "run-drain-1"))
        receipt_json = json.dumps({
            "cycle": 0, "attempt": 1, "failures": 0, "dispatched": False,
            "result": {"summary": "ok", "backlogRemaining": True},
        })
        _run_catalog_case(
            self, r, ex, "ops:write:2dc0c71f9b532e2f",
            params=(receipt_json, "t-drain-1", "run-drain-1", "{}"),
            verify_d1_sql="SELECT metadata_json, status FROM scheduler_execution_tickets_v1 WHERE ticket_id=?",
            verify_pg_sql="SELECT metadata_json, status FROM ops.scheduler_execution_tickets_v1 WHERE ticket_id=$1",
            verify_params=("t-drain-1",),
            json_columns=("metadata_json",),
        )
        _run_catalog_case(
            self, r, ex, "ops:write:cac9c5c52b4e9a16",
            params=("t-drain-1", "run-drain-1", 0, 1, 0, ""),
            verify_d1_sql="SELECT metadata_json FROM scheduler_execution_tickets_v1 WHERE ticket_id=?",
            verify_pg_sql="SELECT metadata_json FROM ops.scheduler_execution_tickets_v1 WHERE ticket_id=$1",
            verify_params=("t-drain-1",),
            json_columns=("metadata_json",),
        )

    def test_06_screener_recovery_watchdog_parity(self) -> None:
        r = self.runner
        ex = self.executed_keys
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, attempt_count, lease_owner, lease_expires_at) "
            "VALUES ('2026-12-24', 'screener_v2', 'chain-20261224', 'running', 2, 'scr-owner-1', '2099-01-01 00:00:00')",
            "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status, attempt_count, lease_owner, lease_expires_at) "
            "VALUES ('2026-12-24', 'screener_v2', 'chain-20261224', 'running', 2, 'scr-owner-1', '2099-01-01 00:00:00')",
        )
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO screener_funnel_runs (run_id, date, status, universe_count, final_count, metadata) "
            "VALUES ('fun-20261224', '2026-12-24', 'success', 120, 15, '{\"chipFreshness\":{\"stale\":false}}')",
            "INSERT INTO ops.screener_funnel_runs (run_id, date, status, universe_count, final_count, metadata) "
            "VALUES ('fun-20261224', '2026-12-24', 'success', 120, 15, '{\"chipFreshness\":{\"stale\":false}}')",
        )
        _run_catalog_case(self, r, ex, "ops:read:5e9f8ef98b40c050", params=("2026-12-24", "screener_v2"))
        _run_catalog_case(self, r, ex, "ops:read:a7cd7e9cfea942d4", params=("2026-12-24",))
        _run_catalog_case(self, r, ex, "ops:write:f70cde49d9f4fbcf", params=("fun-20261224", "2026-12-24", "screener_v2", "chain-20261224", "scr-owner-1"))
        _run_catalog_case(self, r, ex, "ops:read:ab03e2f5a9cc436b", params=("2026-12-24", "fun-20261224"))
        _run_catalog_case(self, r, ex, "ops:read:1e36d733a7e4cb04", params=("2026-12-24", "fun-20261224"))
        _run_catalog_case(self, r, ex, "ops:read:528c07f5581f6e6f", params=("2026-12-24",))
        # settleTriggerCollision
        _run_catalog_case(
            self, r, ex, "ops:write:8fe4859452a53bae",
            params=("2026-12-24", "screener_v2", "chain-20261224", "scr-owner-1"),
            verify_d1_sql="SELECT status, attempt_count, last_error FROM pipeline_stage_runs WHERE business_date='2026-12-24' AND stage='screener_v2'",
            verify_pg_sql="SELECT status, attempt_count, last_error FROM ops.pipeline_stage_runs WHERE business_date='2026-12-24' AND stage='screener_v2'",
        )
        # Re-arm running to test settleTriggerError
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE pipeline_stage_runs SET status='running', lease_owner='scr-owner-2' WHERE business_date='2026-12-24' AND stage='screener_v2'",
            "UPDATE ops.pipeline_stage_runs SET status='running', lease_owner='scr-owner-2' WHERE business_date='2026-12-24' AND stage='screener_v2'",
        )
        _run_catalog_case(
            self, r, ex, "ops:write:10780ba633cf1dd1",
            params=("boom_err", "2026-12-24", "screener_v2", "chain-20261224", "scr-owner-2"),
            verify_d1_sql="SELECT status, last_error, lease_owner FROM pipeline_stage_runs WHERE business_date='2026-12-24' AND stage='screener_v2'",
            verify_pg_sql="SELECT status, last_error, lease_owner FROM ops.pipeline_stage_runs WHERE business_date='2026-12-24' AND stage='screener_v2'",
        )
        # recordCanonicalCallback (error -> success)
        _run_catalog_case(
            self, r, ex, "ops:write:6b826297be28c665",
            params=("success", None, "2026-12-24", "screener_v2", "chain-20261224", "fun-20261224", "success"),
        )

    def test_07_post_screener_continuation_parity(self) -> None:
        r = self.runner
        ex = self.executed_keys
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, queued_at, updated_at) "
            "VALUES ('2026-12-23', 'post_screener_continuation', 'run-23', 'queued', '2020-01-01 00:00:00', '2020-01-01 00:00:00')",
            "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status, queued_at, updated_at) "
            "VALUES ('2026-12-23', 'post_screener_continuation', 'run-23', 'queued', '2020-01-01 00:00:00', '2020-01-01 00:00:00')",
        )
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, last_error, updated_at) "
            "VALUES ('2026-12-23', 'pipeline_execution', 'run-23', 'error', 'pipeline_dispatch_lost_no_execution', '2026-12-23 12:00:00')",
            "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status, last_error, updated_at) "
            "VALUES ('2026-12-23', 'pipeline_execution', 'run-23', 'error', 'pipeline_dispatch_lost_no_execution', '2026-12-23 12:00:00')",
        )
        _run_catalog_case(self, r, ex, "ops:write:c9fb35b49b00ec75", params=("2026-12-23", "post_screener_continuation", "run-23", "-300 seconds"))
        _run_catalog_case(self, r, ex, "ops:read:ba4292d874d3cac1", params=("2026-12-23",))
        _run_catalog_case(self, r, ex, "ops:read:129b06efc2fa8fa5", params=("2026-12-23",))
        # Set continuation to success to test recoveryCasProvenance + recoveryCasTransient
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE pipeline_stage_runs SET status='success' WHERE business_date='2026-12-23' AND stage='post_screener_continuation'",
            "UPDATE ops.pipeline_stage_runs SET status='success' WHERE business_date='2026-12-23' AND stage='post_screener_continuation'",
        )
        _run_catalog_case(
            self, r, ex, "ops:write:2593b246b7c302f2::provenance",
            params=("rec-prov-1", "2026-12-23", "post_screener_continuation", "rec-prov-1", "rec-prov-1", "2026-12-23", "run-23", "pipeline_dispatch_lost_no_execution", "2026-12-23 12:00:00"),
        )
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE pipeline_stage_runs SET status='success' WHERE business_date='2026-12-23' AND stage='post_screener_continuation'",
            "UPDATE ops.pipeline_stage_runs SET status='success' WHERE business_date='2026-12-23' AND stage='post_screener_continuation'",
        )
        _run_catalog_case(
            self, r, ex, "ops:write:2593b246b7c302f2::transient",
            params=("rec-trans-1", "2026-12-23", "post_screener_continuation", "rec-trans-1", "rec-trans-1", "2026-12-23", "run-23", "pipeline_dispatch_lost_no_execution", "2026-12-23 12:00:00", "2026-12-23"),
        )
        _run_catalog_case(
            self, r, ex, "ops:write:2355e9ab260db5fa",
            params=("2026-12-23", "rec-trans-1", "run-23", "2026-12-23", "post_screener_continuation", "rec-trans-1"),
            verify_d1_sql="SELECT business_date, stage, canonical_run_id, status, cursor_key FROM pipeline_stage_runs WHERE business_date='2026-12-23' AND stage='pipeline_auto_redispatch'",
            verify_pg_sql="SELECT business_date, stage, canonical_run_id, status, cursor_key FROM ops.pipeline_stage_runs WHERE business_date='2026-12-23' AND stage='pipeline_auto_redispatch'",
        )
        _run_catalog_case(self, r, ex, "ops:read:6953f4d89c3b9106", params=("2026-12-23", "post_screener_continuation"))
        _run_catalog_case(self, r, ex, "ops:read:a4ef95a604b98722", params=("2026-12-23",))

    def test_08_evening_chain_root_closure_parity(self) -> None:
        r = self.runner
        ex = self.executed_keys
        # Seed evening-chain root, snapshot child, active8 child, stages, strategy_learning_runs, premarket_v3 stage
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, parent_ticket_id, scheduler_job_id, task, "
            "business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, metadata_json, updated_at, created_at, accepted_at, expires_at) "
            "VALUES ('ec-root-1', 'dk-ec-r1', 'ec-root-1', NULL, 'evening-chain', 'evening-chain', '2026-12-18', 'run-ec-1', 'ec-root-1:attempt:1', 'physical_root', 'running', 'scheduler_http', 1, 'chk-r1', '{}', '2026-12-18 10:00:00', '2026-12-18 10:00:00', '2026-12-18 10:00:00', '2028-01-01 00:00:00')",
            "INSERT INTO ops.scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, parent_ticket_id, scheduler_job_id, task, "
            "business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, metadata_json, updated_at, created_at, accepted_at, expires_at) "
            "VALUES ('ec-root-1', 'dk-ec-r1', 'ec-root-1', NULL, 'evening-chain', 'evening-chain', '2026-12-18', 'run-ec-1', 'ec-root-1:attempt:1', 'physical_root', 'running', 'scheduler_http', 1, 'chk-r1', '{}', '2026-12-18 10:00:00', '2026-12-18 10:00:00', '2026-12-18 10:00:00', '2028-01-01 00:00:00')",
        )
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, parent_ticket_id, scheduler_job_id, task, "
            "business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, metadata_json, updated_at, created_at, accepted_at, expires_at) "
            "VALUES ('ec-snap-1', 'dk-ec-s1', 'ec-root-1', 'ec-root-1', NULL, 'dataset-snapshot-export', '2026-12-18', 'snap-run-1', 'ec-snap-1:attempt:1', 'logical_child', 'success', 'logical_child', 1, 'chk-s1', '{}', '2026-12-18 10:05:00', '2026-12-18 10:05:00', '2026-12-18 10:05:00', '2028-01-01 00:00:00')",
            "INSERT INTO ops.scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, parent_ticket_id, scheduler_job_id, task, "
            "business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, metadata_json, updated_at, created_at, accepted_at, expires_at) "
            "VALUES ('ec-snap-1', 'dk-ec-s1', 'ec-root-1', 'ec-root-1', NULL, 'dataset-snapshot-export', '2026-12-18', 'snap-run-1', 'ec-snap-1:attempt:1', 'logical_child', 'success', 'logical_child', 1, 'chk-s1', '{}', '2026-12-18 10:05:00', '2026-12-18 10:05:00', '2026-12-18 10:05:00', '2028-01-01 00:00:00')",
        )
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, parent_ticket_id, scheduler_job_id, task, "
            "business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, metadata_json, updated_at, created_at, accepted_at, expires_at) "
            "VALUES ('ec-a8-1', 'dk-ec-a8', 'ec-root-1', 'ec-snap-1', NULL, 'active8-oof-daily', '2026-12-18', 'a8-run-1', 'ec-a8-1:attempt:1', 'logical_child', 'success', 'logical_child', 1, 'chk-a8', '{\"origin\":\"dataset_snapshot_ready\",\"snapshot_run_id\":\"snap-run-1\"}', '2026-12-18 10:10:00', '2026-12-18 10:10:00', '2026-12-18 10:10:00', '2028-01-01 00:00:00')",
            "INSERT INTO ops.scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, parent_ticket_id, scheduler_job_id, task, "
            "business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, metadata_json, updated_at, created_at, accepted_at, expires_at) "
            "VALUES ('ec-a8-1', 'dk-ec-a8', 'ec-root-1', 'ec-snap-1', NULL, 'active8-oof-daily', '2026-12-18', 'a8-run-1', 'ec-a8-1:attempt:1', 'logical_child', 'success', 'logical_child', 1, 'chk-a8', '{\"origin\":\"dataset_snapshot_ready\",\"snapshot_run_id\":\"snap-run-1\"}', '2026-12-18 10:10:00', '2026-12-18 10:10:00', '2026-12-18 10:10:00', '2028-01-01 00:00:00')",
        )
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, last_error) "
            "VALUES ('2026-12-18', 'pipeline_execution', 'run-ec-1', 'waiting', 'awaiting_premarket')",
            "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status, last_error) "
            "VALUES ('2026-12-18', 'pipeline_execution', 'run-ec-1', 'waiting', 'awaiting_premarket')",
        )
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, cursor_key) "
            "VALUES ('2026-12-19', 'premarket_v3:allocate', '2026-12-19:premarket-v3', 'success', 'resumed=run-ec-1')",
            "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status, cursor_key) "
            "VALUES ('2026-12-19', 'premarket_v3:allocate', '2026-12-19:premarket-v3', 'success', 'resumed=run-ec-1')",
        )
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO strategy_learning_runs (business_date, canonical_run_id, producer_run_id, status, expected_candidates, processed_candidates, expected_decision_rows, persisted_decision_rows, production_authority_intent, policy_closure_status, completed_at) "
            "VALUES ('2026-12-18', 'run-ec-1', 'fun-18', 'success', 10, 10, 100, 100, 1, 'materialized', '2026-12-18 11:00:00')",
            "INSERT INTO ops.strategy_learning_runs (business_date, canonical_run_id, producer_run_id, status, expected_candidates, processed_candidates, expected_decision_rows, persisted_decision_rows, production_authority_intent, policy_closure_status, completed_at) "
            "VALUES ('2026-12-18', 'run-ec-1', 'fun-18', 'success', 10, 10, 100, 100, 1, 'materialized', '2026-12-18 11:00:00')",
        )
        _run_catalog_case(self, r, ex, "ops:read:d6821c7defb6d56e", params=("2026-12-18",))
        _run_catalog_case(self, r, ex, "ops:read:e62ba0b5160ce453", params=("ec-root-1",))
        _run_catalog_case(self, r, ex, "ops:read:89fb2e28b8d9d77b", params=("2026-12-18",), ordered=False)
        _run_catalog_case(self, r, ex, "ops:read:31e4d316452ebb84", params=("2026-12-18", "run-ec-1"))
        _run_catalog_case(self, r, ex, "ops:read:6955d03326ad342d", params=("2026-11-25", "2026-12-21", "2026-12-19", 10))
        _run_catalog_case(self, r, ex, "ops:read:eb837b8fd89c1ceb", params=("2026-12-19", "2026-12-19:premarket-v3", "run-ec-1"))
        _run_catalog_case(self, r, ex, "ops:read:dcc5e85dba8d673c", params=("2026-11-25", "2026-12-24", 10))

    def test_09_post_verify_task_checkpoint_parity(self) -> None:
        r = self.runner
        ex = self.executed_keys
        # Seed evening-chain root + running post_verify_chain stage
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, "
            "business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, updated_at) "
            "VALUES ('pv-root-1', 'dk-pv-r1', 'pv-root-1', 'evening-chain', 'evening-chain', '2026-12-22', 'run-pv-1', 'pv-root-1:attempt:1', 'physical_root', 'running', 'scheduler_http', 1, 'chk-pv', '2026-12-22 10:00:00')",
            "INSERT INTO ops.scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, "
            "business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, updated_at) "
            "VALUES ('pv-root-1', 'dk-pv-r1', 'pv-root-1', 'evening-chain', 'evening-chain', '2026-12-22', 'run-pv-1', 'pv-root-1:attempt:1', 'physical_root', 'running', 'scheduler_http', 1, 'chk-pv', '2026-12-22 10:00:00')",
        )
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, lease_owner, lease_expires_at) "
            "VALUES ('2026-12-22', 'post_verify_chain', 'run-pv-1', 'running', 'pv-lease-1', '2099-01-01 00:00:00')",
            "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status, lease_owner, lease_expires_at) "
            "VALUES ('2026-12-22', 'post_verify_chain', 'run-pv-1', 'running', 'pv-lease-1', '2099-01-01 00:00:00')",
        )
        # assertAuthority (without receiptKey)
        _run_catalog_case(
            self, r, ex, "ops:read:5e3681ac59c1b51e",
            case_suffix="_no_receipt",
            params=("2026-12-22", "run-pv-1", "pv-lease-1", "pv-root-1", "2026-12-22", None, None, "post_verify_task_v1:running", None),
        )
        # claimReceipt
        rec1 = '{"task":"t1","leaseOwner":"pv-lease-1"}'
        _run_catalog_case(
            self, r, ex, "ops:write:782b68d32cc549e7",
            params=("post_verify_task_v1:k1", "post_verify_task_v1:running", "2026-12-22", rec1,
                    "2026-12-22", "run-pv-1", "pv-lease-1", "pv-root-1", "2026-12-22",
                    "post_verify_task_v1:running", "post_verify_task_v1:uncertain", "2026-12-22",
                    "post_verify_task_v1:error", 1),
        )
        # assertAuthority (with receiptKey)
        _run_catalog_case(
            self, r, ex, "ops:read:5e3681ac59c1b51e",
            case_suffix="_with_receipt",
            params=("2026-12-22", "run-pv-1", "pv-lease-1", "pv-root-1", "2026-12-22",
                    "post_verify_task_v1:k1", "post_verify_task_v1:k1", "post_verify_task_v1:running", rec1),
        )
        # listRunningReceipts
        _run_catalog_case(self, r, ex, "ops:read:b4f07bf77d0d1a50", params=("2026-12-22", "post_verify_task_v1:running"))
        # persistTerminalReceipt + readbackReceipt + loadReceiptWithAge
        rec1_done = '{"task":"t1","leaseOwner":"pv-lease-1","result":{"status":"success"}}'
        _run_catalog_case(
            self, r, ex, "ops:write:7740c90b4d9d3ac6",
            params=("post_verify_task_v1:success", rec1_done, "post_verify_task_v1:k1", "post_verify_task_v1:running", rec1),
        )
        _run_catalog_case(self, r, ex, "ops:read:0aabb4e636df4218", params=("post_verify_task_v1:k1",))
        # Set fixed updated_at and align clock away from second boundary so TRUNC matches identically
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE post_verify_task_receipts_v1 SET updated_at='2026-12-22 10:00:00' WHERE receipt_key='post_verify_task_v1:k1'",
            "UPDATE ops.post_verify_task_receipts_v1 SET updated_at='2026-12-22 10:00:00' WHERE receipt_key='post_verify_task_v1:k1'",
        )
        _align_away_from_second_boundary()
        _run_catalog_case(self, r, ex, "ops:read:539a6e0cfe01aa29", params=("post_verify_task_v1:k1",))
        # archiveInvalidatedReceipt + invalidateActiveReceipt
        auth_binds = ("2026-12-22", "run-pv-1", "pv-lease-1", "pv-root-1", "2026-12-22")
        _run_catalog_case(
            self, r, ex, "ops:write:3be4b5c5d4e49610",
            params=("post_verify_task_v1:k1:invalidated:c1", "post_verify_task_v1:error", "2026-12-22", rec1_done, *auth_binds),
        )
        _run_catalog_case(
            self, r, ex, "ops:write:6377797878a5c0a0",
            params=("post_verify_task_v1:error", "post_verify_task_v1:k1", "post_verify_task_v1:success", rec1_done, *auth_binds),
        )
        # Seed a stale running receipt owned by dead lease 'dead-lease-0' and reclaim it
        stale_rec = '{"task":"t2","leaseOwner":"dead-lease-0"}'
        closed_rec = '{"task":"t2","leaseOwner":"dead-lease-0","result":{"status":"error"}}'
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO post_verify_task_receipts_v1 (receipt_key, state, business_date, receipt_json) VALUES (?, ?, ?, ?)",
            "INSERT INTO ops.post_verify_task_receipts_v1 (receipt_key, state, business_date, receipt_json) VALUES ($1, $2, $3, $4)",
            ("post_verify_task_v1:k2", "post_verify_task_v1:running", "2026-12-22", stale_rec),
        )
        _run_catalog_case(
            self, r, ex, "ops:write:0e4f91be05aaf07f",
            params=("post_verify_task_v1:error", closed_rec, "post_verify_task_v1:k2", "post_verify_task_v1:running", stale_rec, *auth_binds, "2026-12-22", "dead-lease-0"),
        )
        # wakeCheckCurrentRoot
        _run_catalog_case(self, r, ex, "ops:read:22970b0b1f3c0dd3", params=("2026-12-22", "run-pv-1", "pv-root-1", "2026-12-22"))

    def test_10_ops_chain_stage_state_parity(self) -> None:
        r = self.runner
        ex = self.executed_keys
        # precreate 2 dates (old date for retention + current date)
        for d, exp in (("2026-10-01", "2026-10-02T00:30:00.000Z"), ("2026-12-24", "2026-12-25T00:30:00.000Z")):
            _run_catalog_case(
                self, r, ex, "ops:write:9f68565c73d9a694",
                case_suffix=f"_{d}",
                params=(d, "daily_readiness", "pipeline", 0, exp, "2026-12-24T08:00:00.000Z"),
            )
        # read
        _run_catalog_case(self, r, ex, "ops:read:d7172fd95584d8ac", params=("2026-12-24", "daily_readiness", "pipeline"))
        # upsert (pending -> running with numbered ?1..?18)
        _run_catalog_case(
            self, r, ex, "ops:write:752393ace7ee9f5a",
            params=(
                "2026-12-24", "daily_readiness", "pipeline", "running", 0, 1,
                "rt-1", "tk-1", "run-1", None, "status=waiting wait_until=2026-12-25T00:00:00.000Z", None,
                "2026-12-24T08:05:00.000Z", None, "2026-12-24T08:05:00.000Z",
                "pending", 0, "pipeline",
            ),
            verify_d1_sql="SELECT status, attempt, root_ticket_id, ticket_id, run_id, summary, started_at, updated_at FROM ops_chain_stage_state_v1 WHERE business_date='2026-12-24' AND chain_id='daily_readiness' AND stage_id='pipeline'",
            verify_pg_sql="SELECT status, attempt, root_ticket_id, ticket_id, run_id, summary, started_at, updated_at FROM ops.ops_chain_stage_state_v1 WHERE business_date='2026-12-24' AND chain_id='daily_readiness' AND stage_id='pipeline'",
        )
        # transition (old + current)
        for d in ("2026-10-01", "2026-12-24"):
            _run_catalog_case(
                self, r, ex, "ops:write:54e2b1abb8e71944",
                case_suffix=f"_{d}",
                params=(d, "daily_readiness", "pipeline", f"{d}T08:05:00.000Z", "running", "pending", 1, "tk-1", "run-1", "started"),
            )
        # heartbeat (while execution_name IS NULL)
        _run_catalog_case(
            self, r, ex, "ops:write:efac4c8870debec9",
            params=("2026-12-24", "daily_readiness", "pipeline", "2026-12-24T08:15:00.000Z", "2026-12-24T08:10:00.000Z"),
        )
        # waitChange
        _run_catalog_case(
            self, r, ex, "ops:write:b2ec0d03455882bd",
            params=("2026-12-24", "daily_readiness", "pipeline", "dispatched", "2026-12-24T08:16:00.000Z", "status=waiting wait_until=2026-12-25T00:00:00.000Z"),
        )
        # executionName
        _run_catalog_case(
            self, r, ex, "ops:write:6a420b7622941d2e",
            params=("2026-12-24", "daily_readiness", "pipeline", "exec-job-123", "2026-12-24T08:17:00.000Z"),
        )
        # refresh
        _run_catalog_case(
            self, r, ex, "ops:write:a436672e00e21672",
            params=("2026-12-24", "daily_readiness", "pipeline", "last=running ok", None, "run-1b", "tk-1b", "2026-12-24T08:30:00.000Z", "running", "2026-12-24T08:25:00.000Z"),
        )
        # tradeDateChain + reanchor
        _run_catalog_case(self, r, ex, "ops:read:21310880b0d6eeb6", params=("2026-12-13", "2026-12-25", "daily_readiness", "pipeline"))
        _run_catalog_case(self, r, ex, "ops:write:1860c43475f5840f", params=("2026-12-24", "daily_readiness", "pipeline", "2026-12-26T00:30:00.000Z"))
        # retainState + retainTransitions (deletes 2026-10-01)
        _run_catalog_case(self, r, ex, "ops:write:c3ddf941cc1b0238", params=("2026-11-01", "daily_readiness"))
        _run_catalog_case(self, r, ex, "ops:write:641c1f23ce4a6245", params=("2026-11-01", "daily_readiness"))
        # canonicalRun
        _run_catalog_case(self, r, ex, "ops:read:d5e4cfb5aebbbb3a", params=("2026-12-23",))

    def test_11_scheduler_execution_tickets_parity(self) -> None:
        r = self.runner
        ex = self.executed_keys
        # admitInsert (new + duplicate ignore)
        for suffix in ("_new", "_dup"):
            _run_catalog_case(
                self, r, ex, "ops:write:a91be1277ece2cb2",
                case_suffix=suffix,
                params=("tk-p1", "dk-p1", "tk-p1", "evening-chain", "evening-chain", "2026-12-25", "2026-12-25T10:00:00.000Z", "run-p1", "tk-p1:attempt:1", "physical_root", "sha256:p1", "{}"),
            )
        # readTicket (24 cols, ZERO legacy_rowid)
        _run_catalog_case(
            self, r, ex, "ops:read:f6fa7a0b1d618cc9",
            params=("tk-p1",),
            clock_columns=("accepted_at", "expires_at", "created_at", "updated_at"),
        )
        # admitRetryAbandonedAccepted + admitSettleAbandonedAccepted
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE scheduler_execution_tickets_v1 SET accepted_at='2020-01-01 00:00:00' WHERE ticket_id='tk-p1'",
            "UPDATE ops.scheduler_execution_tickets_v1 SET accepted_at='2020-01-01 00:00:00' WHERE ticket_id='tk-p1'",
        )
        _run_catalog_case(self, r, ex, "ops:write:7f6b0622ae744fa8", params=(2, "tk-p1:attempt:2", "tk-p1", "run-p1", "sha256:p1", 1, 3, "-300 seconds"))
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE scheduler_execution_tickets_v1 SET attempt_count=3, accepted_at='2020-01-01 00:00:00' WHERE ticket_id='tk-p1'",
            "UPDATE ops.scheduler_execution_tickets_v1 SET attempt_count=3, accepted_at='2020-01-01 00:00:00' WHERE ticket_id='tk-p1'",
        )
        _run_catalog_case(self, r, ex, "ops:write:9e5277ec46a32f57", params=("abandoned", "abandoned_before_execution", "tk-p1", "run-p1", 3, "-300 seconds"))
        # admitRetryTerminalErrorOrBlocked (reset attempt_count=1 first)
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE scheduler_execution_tickets_v1 SET attempt_count=1, status='error' WHERE ticket_id='tk-p1'",
            "UPDATE ops.scheduler_execution_tickets_v1 SET attempt_count=1, status='error' WHERE ticket_id='tk-p1'",
        )
        _run_catalog_case(self, r, ex, "ops:write:45238f8a36890f21", params=(2, "tk-p1:attempt:2", "tk-p1", "run-p1", "sha256:p1", 1))
        # failAccepted
        _run_catalog_case(self, r, ex, "ops:write:94243f178521ff58", params=("gate failed", "gate_err", "tk-p1", "run-p1"))
        # admitRetryAbandonedRunning + admitSettleAbandonedRunning + failStarted
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE scheduler_execution_tickets_v1 SET status='running', status_authority='scheduler_http', attempt_count=1, last_summary='sync execution started', started_at='2020-01-01 00:00:00' WHERE ticket_id='tk-p1'",
            "UPDATE ops.scheduler_execution_tickets_v1 SET status='running', status_authority='scheduler_http', attempt_count=1, last_summary='sync execution started', started_at='2020-01-01 00:00:00' WHERE ticket_id='tk-p1'",
        )
        _run_catalog_case(self, r, ex, "ops:write:e892f1b22bdb9c84", params=(2, "tk-p1:attempt:2", "tk-p1", "run-p1", "sha256:p1", "sync execution started", 1, 3, "-60 seconds"))
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE scheduler_execution_tickets_v1 SET status='running', status_authority='scheduler_http', attempt_count=3, last_summary='sync execution started', started_at='2020-01-01 00:00:00' WHERE ticket_id='tk-p1'",
            "UPDATE ops.scheduler_execution_tickets_v1 SET status='running', status_authority='scheduler_http', attempt_count=3, last_summary='sync execution started', started_at='2020-01-01 00:00:00' WHERE ticket_id='tk-p1'",
        )
        _run_catalog_case(self, r, ex, "ops:write:6f38fff75d235f6d", params=("abandoned run", "abandoned_while_running", "tk-p1", "run-p1", "sync execution started", 3, "-60 seconds"))
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE scheduler_execution_tickets_v1 SET status='running', status_authority='scheduler_http', last_summary='sync execution started', started_at='2020-01-01 00:00:00' WHERE ticket_id='tk-p1'",
            "UPDATE ops.scheduler_execution_tickets_v1 SET status='running', status_authority='scheduler_http', last_summary='sync execution started', started_at='2020-01-01 00:00:00' WHERE ticket_id='tk-p1'",
        )
        _run_catalog_case(self, r, ex, "ops:write:454ed3ca32a6ff13", params=("escaped", "err_esc", "tk-p1", "run-p1", "sync execution started"))
        # settleAbandonedRunning + settleAbandonedAccepted (on fresh tickets)
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, last_summary, started_at, accepted_at) "
            "VALUES ('tk-ab-run', 'dk-ab-run', 'tk-ab-run', 'evening-chain', 'task-ab', '2026-12-24', 'run-abr', 'tk-ab-run:attempt:1', 'physical_root', 'running', 'scheduler_http', 1, 'chk-abr', 'sync execution started', '2020-01-01 00:00:00', '2020-01-01 00:00:00')",
            "INSERT INTO ops.scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, last_summary, started_at, accepted_at) "
            "VALUES ('tk-ab-run', 'dk-ab-run', 'tk-ab-run', 'evening-chain', 'task-ab', '2026-12-24', 'run-abr', 'tk-ab-run:attempt:1', 'physical_root', 'running', 'scheduler_http', 1, 'chk-abr', 'sync execution started', '2020-01-01 00:00:00', '2020-01-01 00:00:00')",
        )
        _run_catalog_case(
            self, r, ex, "ops:write:729abcb2852c0469",
            params=("ab_run_sum", "abandoned_while_running", "2026-12-25", "-7 days", "2026-12-25", "task-ab", "sync execution started", "-1200 seconds"),
        )
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, accepted_at) "
            "VALUES ('tk-ab-acc', 'dk-ab-acc', 'tk-ab-acc', 'evening-chain', 'task-ab', '2026-12-24', 'run-aba', 'tk-ab-acc:attempt:1', 'physical_root', 'accepted', 'scheduler_http', 1, 'chk-aba', '2020-01-01 00:00:00')",
            "INSERT INTO ops.scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, accepted_at) "
            "VALUES ('tk-ab-acc', 'dk-ab-acc', 'tk-ab-acc', 'evening-chain', 'task-ab', '2026-12-24', 'run-aba', 'tk-ab-acc:attempt:1', 'physical_root', 'accepted', 'scheduler_http', 1, 'chk-aba', '2020-01-01 00:00:00')",
        )
        _run_catalog_case(self, r, ex, "ops:write:46670ff297e706ec", params=("ab_acc_sum", "abandoned_before_execution", "task-ab", "tk-other", "-300 seconds"))
        # updateTicket (in2_no_guard + in2_with_guard) + verifyPipelineCanonicalForTicket
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE scheduler_execution_tickets_v1 SET status='accepted', attempt_count=1 WHERE ticket_id='tk-p1'",
            "UPDATE ops.scheduler_execution_tickets_v1 SET status='accepted', attempt_count=1 WHERE ticket_id='tk-p1'",
        )
        _run_catalog_case(
            self, r, ex, "ops:write:3c75db42995d4ff1::in2_no_guard",
            params=("queued", "durable_queue", "enqueued", None, "queued", 0, 0, 0, "tk-p1", "run-p1", "accepted", "queued", 0, "abandoned_while_running", 0, "queued", "abandoned_while_running"),
        )
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status) VALUES ('2026-12-25', 'pipeline_execution', 'run-p1', 'running')",
            "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status) VALUES ('2026-12-25', 'pipeline_execution', 'run-p1', 'running')",
        )
        _run_catalog_case(
            self, r, ex, "ops:write:3c75db42995d4ff1::in2_with_guard",
            params=("success", "logical_child", "done", None, "success", 1, 0, 1, "tk-p1", "run-p1", "queued", "success", 1, "abandoned_while_running", 1, "success", "abandoned_while_running", "run-p1"),
        )
        _run_catalog_case(self, r, ex, "ops:read:0f5045433b65a324", params=("2026-12-25", "run-p1"))
        # admitChildInsert + markQueued + claimInitial + claimRetry
        _run_catalog_case(
            self, r, ex, "ops:write:12b6390a1dc9d941",
            params=("tk-c1", "dk-c1", "tk-p1", "tk-p1", "child-task", "2026-12-25", "run-c1", "tk-c1:attempt:1", "sha256:c1", '{"origin":"snap_ready"}'),
        )
        _run_catalog_case(self, r, ex, "ops:write:b3acaec7df6de78e", params=("queued ok", "tk-c1", "run-c1"))
        _run_catalog_case(self, r, ex, "ops:write:c8b7eb153eec1532", params=("tk-c1", "run-c1"))
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE scheduler_execution_tickets_v1 SET status='error', attempt_count=1 WHERE ticket_id='tk-c1'",
            "UPDATE ops.scheduler_execution_tickets_v1 SET status='error', attempt_count=1 WHERE ticket_id='tk-c1'",
        )
        _run_catalog_case(self, r, ex, "ops:write:47704b7380fb7463", params=(2, "tk-c1:attempt:2", "tk-c1", "run-c1", 1))
        # Read queries: loadLatestRoot, loadLatestChild (without/with origin), loadByBusinessDates, loadLatestRootsByBusinessDates
        clock_cols = ("accepted_at", "started_at", "completed_at", "expires_at", "created_at", "updated_at")
        _run_catalog_case(self, r, ex, "ops:read:8aeb1678238913f3", params=("evening-chain", "2026-12-25"), clock_columns=clock_cols)
        _run_catalog_case(self, r, ex, "ops:read:b9be00552f28c72f::without_origin", params=("child-task", "2026-12-25"), clock_columns=clock_cols)
        _run_catalog_case(self, r, ex, "ops:read:b9be00552f28c72f::with_origin", params=("child-task", "2026-12-25", "snap_ready"), clock_columns=clock_cols)
        _run_catalog_case(self, r, ex, "ops:read:883713bab3db9be4::in2", params=("2026-12-24", "2026-12-25"), clock_columns=clock_cols, json_columns=("metadata_json",))
        _run_catalog_case(self, r, ex, "ops:read:f91aa1b1cf846722::in2", params=("2026-12-24", "2026-12-25"), clock_columns=clock_cols, json_columns=("metadata_json",))

    def test_12_pipeline_stage_lease_parity(self) -> None:
        r = self.runner
        ex = self.executed_keys
        # reserveExecutionDispatch (insert) + commitExecutionDispatch + failExecutionDispatch + closeExecutionChildRows
        _run_catalog_case(
            self, r, ex, "ops:write:a97ae6931ddc7389",
            case_suffix="_fresh",
            params=("2026-12-26", "att-1", "att-1", "+7200 seconds", None, None),
            clock_columns=("lease_expires_at",),
        )
        # Seed child row
        _exec_both(
            self.scon, self.pg_conn,
            "INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status) VALUES ('2026-12-26', 'pipeline_progress', 'att-1', 'running')",
            "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status) VALUES ('2026-12-26', 'pipeline_progress', 'att-1', 'running')",
        )
        # readRunningLease (aligned away from second boundary)
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE pipeline_stage_runs SET lease_expires_at='2026-12-26 23:00:00' WHERE business_date='2026-12-26' AND stage='pipeline_execution'",
            "UPDATE ops.pipeline_stage_runs SET lease_expires_at='2026-12-26 23:00:00' WHERE business_date='2026-12-26' AND stage='pipeline_execution'",
        )
        _align_away_from_second_boundary()
        _run_catalog_case(self, r, ex, "ops:read:86b0d1efaff3f722", params=("2026-12-26", "pipeline_execution"))
        # failExecutionDispatch + closeExecutionChildRows
        _run_catalog_case(self, r, ex, "ops:write:196c210b04274b8b", params=("dispatch_err", "2026-12-26", "att-1", "att-1"))
        _run_catalog_case(self, r, ex, "ops:write:b0b9a4d49c226866", params=("error", "2026-12-26", "att-1", "2026-12-26", "att-1", "error"))
        # reserveExecutionDispatch (conflict takeover on error with expectedFailedRunId)
        _run_catalog_case(
            self, r, ex, "ops:write:a97ae6931ddc7389",
            case_suffix="_takeover",
            params=("2026-12-26", "att-2", "att-2", "+7200 seconds", "att-1", "att-1"),
            clock_columns=("lease_expires_at",),
        )
        # commitExecutionDispatch -> waiting
        _run_catalog_case(
            self, r, ex, "ops:write:776c7fbf91c7f10e",
            params=("run-26", "exec-26", "+7200 seconds", "2026-12-26", "att-2", "att-2"),
            clock_columns=("lease_expires_at",),
        )
        # Set last_error='awaiting_premarket' to test deferPremarketResumeFailure + expirePremarketWaiting
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE pipeline_stage_runs SET last_error='awaiting_premarket' WHERE business_date='2026-12-26' AND stage='pipeline_execution'",
            "UPDATE ops.pipeline_stage_runs SET last_error='awaiting_premarket' WHERE business_date='2026-12-26' AND stage='pipeline_execution'",
        )
        _run_catalog_case(self, r, ex, "ops:write:00a28c29e81ec6d3", params=("2026-12-26", "run-26"))
        _run_catalog_case(self, r, ex, "ops:write:98bd213a07cf2d42", params=("premarket_resume_window_expired", "2026-12-26", "run-26"))
        # acceptExecutionCallback (waiting -> success)
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE pipeline_stage_runs SET status='waiting' WHERE business_date='2026-12-26' AND stage='pipeline_execution'",
            "UPDATE ops.pipeline_stage_runs SET status='waiting' WHERE business_date='2026-12-26' AND stage='pipeline_execution'",
        )
        _run_catalog_case(self, r, ex, "ops:write:0ca416e5c7c6e5c7", params=("success", None, "2026-12-26", "run-26", "success"))
        # isCanonicalState (status=None + status='success')
        _run_catalog_case(self, r, ex, "ops:read:5f185ecd6f113b0d", case_suffix="_null", params=("2026-12-26", "pipeline_execution", "run-26", None, None))
        _run_catalog_case(self, r, ex, "ops:read:5f185ecd6f113b0d", case_suffix="_status", params=("2026-12-26", "pipeline_execution", "run-26", "success", "success"))
        # enqueueInsert (default + post_verify) + enqueueReadRow
        _run_catalog_case(self, r, ex, "ops:write:45d7c13df156a31e::default", params=("2026-12-26", "stage_a", "run-a1"))
        _run_catalog_case(self, r, ex, "ops:write:45d7c13df156a31e::post_verify", params=("2026-12-26", "post_verify_chain", "run-pv26", "2026-12-26", "run-pv26"))
        _run_catalog_case(self, r, ex, "ops:read:ef4e6fc1f4b32a7e", params=("2026-12-26", "stage_a"))
        # claimStage + heartbeatLease + setCursorFenced + requeueFenced + markStage + markStageFenced
        _run_catalog_case(
            self, r, ex, "ops:write:5d2a8828e5640d9e",
            params=("lease-a1", "+900 seconds", "2026-12-26", "stage_a", "run-a1", "run-a1"),
            clock_columns=("lease_expires_at",),
        )
        _run_catalog_case(self, r, ex, "ops:write:d5d0de991b0119b7", params=("+900 seconds", "2026-12-26", "stage_a", "run-a1", "lease-a1"))
        _run_catalog_case(self, r, ex, "ops:write:76364c2e3d7fac75", params=("cur-1", "2026-12-26", "stage_a", "run-a1", "lease-a1"))
        _run_catalog_case(self, r, ex, "ops:write:dc49979c0ef8461b", params=("2026-12-26", "stage_a", "run-a1", "lease-a1"))
        # Re-claim and markStageFenced -> error
        _run_catalog_case(
            self, r, ex, "ops:write:5d2a8828e5640d9e",
            case_suffix="_reclaim",
            params=("lease-a2", "+900 seconds", "2026-12-26", "stage_a", None, None),
            clock_columns=("lease_expires_at",),
        )
        _run_catalog_case(
            self, r, ex, "ops:write:6f5f644db2fcf7ed",
            params=("error", "err_fenced", "cur-2", "error", "2026-12-26", "stage_a", "run-a1", "cur-1", "cur-1", "lease-a2", "lease-a2", "running", "running", 0, "error"),
        )
        # enqueueAdopt (default + post_verify)
        _run_catalog_case(self, r, ex, "ops:write:de00c4e7ac553c57::default", params=("run-a2", "2026-12-26", "stage_a", "run-a2"))
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE pipeline_stage_runs SET status='error' WHERE business_date='2026-12-26' AND stage='post_verify_chain'",
            "UPDATE ops.pipeline_stage_runs SET status='error' WHERE business_date='2026-12-26' AND stage='post_verify_chain'",
        )
        _run_catalog_case(self, r, ex, "ops:write:de00c4e7ac553c57::post_verify", params=("run-pv26-b", "2026-12-26", "post_verify_chain", "run-pv26-b", "run-pv26-b"))
        # enqueueResume (unscoped + fenced)
        _run_catalog_case(self, r, ex, "ops:write:dac550016d180826", params=("waiting", None, "waiting", "2026-12-26", "stage_a"))
        _run_catalog_case(self, r, ex, "ops:write:d4ef9e8ef19c2424::unscoped", params=("2026-12-26", "stage_a"))
        _run_catalog_case(self, r, ex, "ops:write:dac550016d180826", case_suffix="_wait2", params=("waiting", None, "waiting", "2026-12-26", "stage_a"))
        _run_catalog_case(self, r, ex, "ops:write:d4ef9e8ef19c2424::fenced", params=("2026-12-26", "stage_a", "run-a2"))
        # enqueueSupersede (default + post_verify)
        _run_catalog_case(self, r, ex, "ops:write:dac550016d180826", case_suffix="_succ", params=("success", None, "success", "2026-12-26", "stage_a"))
        _run_catalog_case(self, r, ex, "ops:write:346190a979cf8043::default", params=("run-a3", "2026-12-26", "stage_a", "run-a3"))
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE pipeline_stage_runs SET status='success' WHERE business_date='2026-12-26' AND stage='post_verify_chain'",
            "UPDATE ops.pipeline_stage_runs SET status='success' WHERE business_date='2026-12-26' AND stage='post_verify_chain'",
        )
        _run_catalog_case(self, r, ex, "ops:write:346190a979cf8043::post_verify", params=("run-pv26-c", "2026-12-26", "post_verify_chain", "run-pv26-c", "run-pv26-c"))
        # enqueueAuthorizedInsert (default + post_verify) + enqueueAuthorizedTransition (default + post_verify) + enqueueAuthorizedReadRow
        auth_params = ("2026-12-26", "pipeline_execution", "run-26", "success", "success", None, None, None, None)
        _run_catalog_case(self, r, ex, "ops:write:b3f2dd3560f2d2ea::default", params=("2026-12-26", "auth_stage_1", "run-26", *auth_params))
        _run_catalog_case(self, r, ex, "ops:write:b3f2dd3560f2d2ea::post_verify", params=("2026-12-26", "auth_pv_stage", "run-26", *auth_params, "2026-12-26", "run-26"))
        _exec_both(
            self.scon, self.pg_conn,
            "UPDATE pipeline_stage_runs SET status='error' WHERE business_date='2026-12-26' AND stage IN ('auth_stage_1', 'auth_pv_stage')",
            "UPDATE ops.pipeline_stage_runs SET status='error' WHERE business_date='2026-12-26' AND stage IN ('auth_stage_1', 'auth_pv_stage')",
        )
        _run_catalog_case(self, r, ex, "ops:write:ce5d773bd5ae4aee::default", params=("run-26", "2026-12-26", "auth_stage_1", *auth_params, "run-26", "run-26"))
        _run_catalog_case(self, r, ex, "ops:write:ce5d773bd5ae4aee::post_verify", params=("run-26", "2026-12-26", "auth_pv_stage", *auth_params, "run-26", "run-26", "run-26"))
        _run_catalog_case(self, r, ex, "ops:read:282a6449e34ce5ce", params=("2026-12-26", "auth_stage_1"))

    def test_99_100_percent_batch1_cases_executed(self) -> None:
        self.assertEqual(self.executed_keys, set(CATALOG.keys()))
        self.assertEqual(self.executed_keys, COVERED_CASE_KEYS)
        unique_stmt_keys = {CATALOG[k].statement_key for k in self.executed_keys}
        self.assertEqual(len(unique_stmt_keys), 120)
        self.assertEqual(len(self.executed_keys), 129)


class TestP3OpsBatch1Pg16ConcurrencyLive(unittest.TestCase):
    """MANDATORY 2-connection real PostgreSQL 16.16 concurrency tests (Card #956):
    Two independent PG connections race behind a `threading.Barrier(2)` on every lock,
    lease, fencing, ticket-claim, receipt-claim, and CAS statement — proving strictly
    1 winner, 0 double-acquire, and safe stale-lease takeover."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _require_pg_dsn()
        cls.setup_conn = _connect_pg()
        cls.scon = bootstrap_domain_schemas_for_parity("ops", cls.setup_conn, repo_root=REPO_ROOT)

    @classmethod
    def tearDownClass(cls) -> None:
        try:
            cls.scon.close()
        finally:
            cls.setup_conn.close()

    def _race_two_connections(
        self,
        pg_sql: str,
        params_a: tuple[Any, ...],
        params_b: tuple[Any, ...],
    ) -> list[dict[str, Any]]:
        import psycopg  # type: ignore[import-not-found]

        barrier = threading.Barrier(2)
        results: list[dict[str, Any]] = [None, None]  # type: ignore[list-item]

        def worker(idx: int, params: tuple[Any, ...]) -> None:
            conn = psycopg.connect(self.dsn, autocommit=False)
            try:
                barrier.wait(timeout=10.0)
                with psycopg.RawCursor(conn) as cur:
                    cur.execute(pg_sql, params)
                    rows = cur.fetchall() if cur.description else []
                    rc = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else len(rows)
                conn.commit()
                results[idx] = {"ok": True, "rowcount": rc, "rows": rows}
            except Exception as exc:
                conn.rollback()
                results[idx] = {"ok": False, "error": f"{type(exc).__name__}: {exc}", "rowcount": 0, "rows": []}
            finally:
                conn.close()

        t1 = threading.Thread(target=worker, args=(0, params_a))
        t2 = threading.Thread(target=worker, args=(1, params_b))
        t1.start()
        t2.start()
        t1.join(timeout=15.0)
        t2.join(timeout=15.0)
        self.assertFalse(t1.is_alive())
        self.assertFalse(t2.is_alive())
        for res in results:
            self.assertTrue(res["ok"], f"Concurrent PG16 query raised unexpected error: {res}")
        return results

    def test_01_concurrent_claim_pipeline_stage_strictly_one_winner(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        with psycopg.RawCursor(self.setup_conn) as cur:
            cur.execute(
                "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status) "
                "VALUES ('2026-12-27', 'race_claim_stage', 'run-race-1', 'queued')"
            )
        self.setup_conn.commit()

        pg_sql = CATALOG["ops:write:5d2a8828e5640d9e"].pg_sql
        res = self._race_two_connections(
            pg_sql,
            ("worker-A", "+900 seconds", "2026-12-27", "race_claim_stage", "run-race-1", "run-race-1"),
            ("worker-B", "+900 seconds", "2026-12-27", "race_claim_stage", "run-race-1", "run-race-1"),
        )
        winners = [r for r in res if len(r["rows"]) == 1]
        losers = [r for r in res if len(r["rows"]) == 0]
        self.assertEqual(len(winners), 1, f"Expected strictly 1 winner, got {res}")
        self.assertEqual(len(losers), 1, f"Expected strictly 1 loser, got {res}")

        winner_owner = winners[0]["rows"][0][9]  # lease_owner column
        loser_owner = "worker-B" if winner_owner == "worker-A" else "worker-A"
        self.assertEqual(winners[0]["rows"][0][8], 1)  # attempt_count == 1 (no double increment!)

        # Loser (stale/non-owner) MUST be fenced out on heartbeat, setCursor, markStageFenced, requeueFenced
        for key, params in (
            ("ops:write:d5d0de991b0119b7", ("+900 seconds", "2026-12-27", "race_claim_stage", "run-race-1", loser_owner)),
            ("ops:write:76364c2e3d7fac75", ("bad-cur", "2026-12-27", "race_claim_stage", "run-race-1", loser_owner)),
            ("ops:write:dc49979c0ef8461b", ("2026-12-27", "race_claim_stage", "run-race-1", loser_owner)),
            ("ops:write:6f5f644db2fcf7ed", ("success", None, None, "success", "2026-12-27", "race_claim_stage", "run-race-1", None, None, loser_owner, loser_owner, "running", "running", 0, "success")),
        ):
            with psycopg.RawCursor(self.setup_conn) as cur:
                cur.execute(CATALOG[key].pg_sql, params)
                self.assertEqual(cur.fetchall(), [], f"Fenced op {key} MUST reject non-owner {loser_owner}")
            self.setup_conn.commit()

    def test_02_concurrent_expired_lease_takeover_strictly_one_winner_and_old_owner_fenced(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        with psycopg.RawCursor(self.setup_conn) as cur:
            cur.execute(
                "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status, attempt_count, lease_owner, lease_expires_at) "
                "VALUES ('2026-12-27', 'race_stale_stage', 'run-stale-1', 'running', 1, 'dead-owner', '2020-01-01 00:00:00')"
            )
        self.setup_conn.commit()

        pg_sql = CATALOG["ops:write:5d2a8828e5640d9e"].pg_sql
        res = self._race_two_connections(
            pg_sql,
            ("takeover-A", "+900 seconds", "2026-12-27", "race_stale_stage", "run-stale-1", "run-stale-1"),
            ("takeover-B", "+900 seconds", "2026-12-27", "race_stale_stage", "run-stale-1", "run-stale-1"),
        )
        winners = [r for r in res if len(r["rows"]) == 1]
        self.assertEqual(len(winners), 1, f"Expected strictly 1 stale takeover winner, got {res}")
        self.assertEqual(winners[0]["rows"][0][8], 2)  # attempt_count incremented exactly once (1 -> 2)

        # Dead owner heartbeat MUST fail
        with psycopg.RawCursor(self.setup_conn) as cur:
            cur.execute(
                CATALOG["ops:write:d5d0de991b0119b7"].pg_sql,
                ("+900 seconds", "2026-12-27", "race_stale_stage", "run-stale-1", "dead-owner"),
            )
            self.assertEqual(cur.fetchall(), [])
        self.setup_conn.commit()

    def test_03_concurrent_reserve_pipeline_execution_dispatch_strictly_one_winner(self) -> None:
        pg_sql = CATALOG["ops:write:a97ae6931ddc7389"].pg_sql
        # Fresh insert race
        res = self._race_two_connections(
            pg_sql,
            ("2026-12-28", "attempt-A", "attempt-A", "+7200 seconds", None, None),
            ("2026-12-28", "attempt-B", "attempt-B", "+7200 seconds", None, None),
        )
        winners = [r for r in res if len(r["rows"]) == 1]
        self.assertEqual(len(winners), 1, f"Fresh dispatch reservation must have strictly 1 winner, got {res}")

        # Mark as error, then race failed-run takeover
        import psycopg  # type: ignore[import-not-found]
        failed_id = winners[0]["rows"][0][2]
        with psycopg.RawCursor(self.setup_conn) as cur:
            cur.execute(
                "UPDATE ops.pipeline_stage_runs SET status='error', lease_owner=NULL, lease_expires_at=NULL "
                "WHERE business_date='2026-12-28' AND stage='pipeline_execution'"
            )
        self.setup_conn.commit()

        res2 = self._race_two_connections(
            pg_sql,
            ("2026-12-28", "attempt-C", "attempt-C", "+7200 seconds", failed_id, failed_id),
            ("2026-12-28", "attempt-D", "attempt-D", "+7200 seconds", failed_id, failed_id),
        )
        winners2 = [r for r in res2 if len(r["rows"]) == 1]
        self.assertEqual(len(winners2), 1, f"Failed-run takeover must have strictly 1 winner, got {res2}")

    def test_04_concurrent_maintenance_lease_claim_and_leaked_takeover(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        # Fresh lease race via ON CONFLICT DO UPDATE WHERE expired
        claim_sql = CATALOG["ops:write:487123350a85d00e"].pg_sql
        res = self._race_two_connections(
            claim_sql,
            ("race_maint_grp", "audit-json-retention:queue", "run1:step=1:A", "+600 seconds"),
            ("race_maint_grp", "audit-json-retention:queue", "run1:step=1:B", "+600 seconds"),
        )
        winners = [r for r in res if len(r["rows"]) == 1]
        self.assertEqual(len(winners), 1, f"Maintenance lease claim must have strictly 1 winner, got {res}")
        winner_owner = winners[0]["rows"][0][0]

        # Backdate acquired_at to simulate leaked lease, then race 2 connections on CAS takeover
        with psycopg.RawCursor(self.setup_conn) as cur:
            cur.execute(
                "UPDATE ops.maintenance_task_leases SET acquired_at='2020-01-01 00:00:00' WHERE lease_group='race_maint_grp'"
            )
        self.setup_conn.commit()

        takeover_sql = CATALOG["ops:write:dd19a88d05aa70e8"].pg_sql
        res2 = self._race_two_connections(
            takeover_sql,
            ("audit-json-retention:queue", "run1:step=2:C", "+600 seconds", "race_maint_grp", winner_owner, "-120 seconds"),
            ("audit-json-retention:queue", "run1:step=2:D", "+600 seconds", "race_maint_grp", winner_owner, "-120 seconds"),
        )
        winners2 = [r for r in res2 if len(r["rows"]) == 1]
        self.assertEqual(len(winners2), 1, f"Leaked lease CAS takeover must have strictly 1 winner, got {res2}")

    def test_05_concurrent_scheduler_ticket_admit_claim_and_retry(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        # 1. Admit race (same ticket_id / dedupe_key) -> strictly 1 rowcount=1
        admit_sql = CATALOG["ops:write:a91be1277ece2cb2"].pg_sql
        params = ("tk-race-1", "dk-race-1", "tk-race-1", "evening-chain", "evening-chain", "2026-12-27", "2026-12-27T10:00:00.000Z", "run-tkr1", "tk-race-1:attempt:1", "physical_root", "sha256:r1", "{}")
        res_admit = self._race_two_connections(admit_sql, params, params)
        self.assertEqual(sum(r["rowcount"] for r in res_admit), 1, f"Ticket admit race must insert once: {res_admit}")

        # 2. Claim race (accepted -> running) -> strictly 1 rowcount=1
        claim_sql = CATALOG["ops:write:c8b7eb153eec1532"].pg_sql
        res_claim = self._race_two_connections(claim_sql, ("tk-race-1", "run-tkr1"), ("tk-race-1", "run-tkr1"))
        self.assertEqual(sum(r["rowcount"] for r in res_claim), 1, f"Ticket claim race must win once: {res_claim}")

        # 3. Mark error, then race claimRetry (error attempt=1 -> running attempt=2) -> strictly 1 winner
        with psycopg.RawCursor(self.setup_conn) as cur:
            cur.execute("UPDATE ops.scheduler_execution_tickets_v1 SET status='error', attempt_count=1 WHERE ticket_id='tk-race-1'")
        self.setup_conn.commit()
        retry_sql = CATALOG["ops:write:47704b7380fb7463"].pg_sql
        res_retry = self._race_two_connections(
            retry_sql,
            (2, "tk-race-1:attempt:2", "tk-race-1", "run-tkr1", 1),
            (2, "tk-race-1:attempt:2", "tk-race-1", "run-tkr1", 1),
        )
        self.assertEqual(sum(r["rowcount"] for r in res_retry), 1, f"Ticket retry race must win once: {res_retry}")

    def test_06_concurrent_post_verify_receipt_claim_and_reclaim(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        with psycopg.RawCursor(self.setup_conn) as cur:
            cur.execute(
                "INSERT INTO ops.scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, "
                "business_date, run_id, attempt_id, ticket_kind, status, status_authority, attempt_count, payload_checksum, updated_at) "
                "VALUES ('pvr-root', 'dk-pvr', 'pvr-root', 'evening-chain', 'evening-chain', '2026-12-27', 'run-pvr', 'pvr-root:attempt:1', 'physical_root', 'running', 'scheduler_http', 1, 'chk-pvr', '2026-12-27 10:00:00')"
            )
            cur.execute(
                "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status, lease_owner, lease_expires_at) "
                "VALUES ('2026-12-27', 'post_verify_chain', 'run-pvr', 'running', 'pvr-lease', '2099-01-01 00:00:00')"
            )
        self.setup_conn.commit()

        claim_sql = CATALOG["ops:write:782b68d32cc549e7"].pg_sql
        res = self._race_two_connections(
            claim_sql,
            ("post_verify_task_v1:race-k", "post_verify_task_v1:running", "2026-12-27", '{"claim":"A"}',
             "2026-12-27", "run-pvr", "pvr-lease", "pvr-root", "2026-12-27",
             "post_verify_task_v1:running", "post_verify_task_v1:uncertain", "2026-12-27", "post_verify_task_v1:error", 1),
            ("post_verify_task_v1:race-k", "post_verify_task_v1:running", "2026-12-27", '{"claim":"B"}',
             "2026-12-27", "run-pvr", "pvr-lease", "pvr-root", "2026-12-27",
             "post_verify_task_v1:running", "post_verify_task_v1:uncertain", "2026-12-27", "post_verify_task_v1:error", 1),
        )
        winners = [r for r in res if len(r["rows"]) == 1]
        self.assertEqual(len(winners), 1, f"Post-verify receipt claim must have strictly 1 winner, got {res}")

        # Reclaim expired receipt race (2 connections racing on CAS receipt_json)
        stale_json = '{"claim":"stale","leaseOwner":"dead-pv-lease"}'
        with psycopg.RawCursor(self.setup_conn) as cur:
            cur.execute(
                "UPDATE ops.post_verify_task_receipts_v1 SET receipt_json=$1 WHERE receipt_key='post_verify_task_v1:race-k'",
                (stale_json,),
            )
        self.setup_conn.commit()

        reclaim_sql = CATALOG["ops:write:0e4f91be05aaf07f"].pg_sql
        res2 = self._race_two_connections(
            reclaim_sql,
            ("post_verify_task_v1:error", '{"closed":"A"}', "post_verify_task_v1:race-k", "post_verify_task_v1:running", stale_json,
             "2026-12-27", "run-pvr", "pvr-lease", "pvr-root", "2026-12-27", "2026-12-27", "dead-pv-lease"),
            ("post_verify_task_v1:error", '{"closed":"B"}', "post_verify_task_v1:race-k", "post_verify_task_v1:running", stale_json,
             "2026-12-27", "run-pvr", "pvr-lease", "pvr-root", "2026-12-27", "2026-12-27", "dead-pv-lease"),
        )
        winners2 = [r for r in res2 if len(r["rows"]) == 1]
        self.assertEqual(len(winners2), 1, f"Post-verify receipt reclaim must have strictly 1 winner, got {res2}")

    def test_07_concurrent_ops_chain_stage_cas_upsert_strictly_one_winner(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        with psycopg.RawCursor(self.setup_conn) as cur:
            cur.execute(
                "INSERT INTO ops.ops_chain_stage_state_v1 (business_date, chain_id, stage_id, status, optional, attempt, updated_at) "
                "VALUES ('2026-12-27', 'daily_readiness', 'pipeline', 'pending', 0, 0, '2026-12-27T08:00:00.000Z')"
            )
        self.setup_conn.commit()

        upsert_sql = CATALOG["ops:write:752393ace7ee9f5a"].pg_sql
        res = self._race_two_connections(
            upsert_sql,
            ("2026-12-27", "daily_readiness", "pipeline", "running", 0, 1, "rt-A", "tk-A", "run-A", None, "A", None,
             "2026-12-27T08:01:00.000Z", None, "2026-12-27T08:01:00.000Z", "pending", 0, "pipeline"),
            ("2026-12-27", "daily_readiness", "pipeline", "running", 0, 1, "rt-B", "tk-B", "run-B", None, "B", None,
             "2026-12-27T08:01:00.000Z", None, "2026-12-27T08:01:00.000Z", "pending", 0, "pipeline"),
        )
        winners = [r for r in res if len(r["rows"]) == 1]
        self.assertEqual(len(winners), 1, f"opsChainStageState CAS upsert must have strictly 1 winner, got {res}")


if __name__ == "__main__":
    unittest.main()
