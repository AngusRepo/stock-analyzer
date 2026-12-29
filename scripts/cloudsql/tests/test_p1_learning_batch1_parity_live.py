#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch 1): Live SQLite vs PostgreSQL 16
row-by-row & column-by-column parity test suite covering 100% of ALL 149
Batch 1 inventory statements + 7 secondary dynamic variants + guard-abort
negative tests + F2 full-row all-column write verification & 3-scenario
ON CONFLICT tests + F3 live validate_assessment_schema(engine='pg') trigger
drop checks + SPEC 2-connection PG16 concurrency race tests.

Every single `ParityCase` pulls its `d1_sql` and `pg_sql` directly from the live
production source via `p1_learning_batch1_sql_catalog` — ZERO copy-pasted SQL.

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
from typing import Any, Sequence

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p1_learning_batch1_sql_catalog import (  # noqa: E402
    build_batch1_sha_lock_entries,
    load_all_batch1_dual_sql,
    load_batch1_lock_sql,
    load_batch1_secondary_variants,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)
from services import paired_nav_sequential_state as pnss  # noqa: E402

CATALOG = load_all_batch1_dual_sql(REPO_ROOT)
VARIANTS = load_batch1_secondary_variants(REPO_ROOT)
LOCKS = load_batch1_lock_sql(REPO_ROOT)
LEARNING_SCHEMA = load_domain_schema("learning", REPO_ROOT / "worker/domain-schemas/learning.sql")
LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_batch1_parity_sha_lock.json"

# Declarative manifest of all 149 Batch 1 inventory statement_keys exercised live.
COVERED_STATEMENT_KEYS: frozenset[str] = frozenset(
    {
        # 1. worker/src/lib/strategyEvidenceProfilesRead.ts (10)
        "learning:read:d0584e8b7ac3b434",
        "learning:read:8618f5dee2d209d0",
        "learning:read:5fd07ab784c69cf2",
        "learning:read:ce605210795ca067",
        "learning:read:4fce8ca43ef9df2a",
        "learning:read:3bff2627f61188a8",
        "learning:read:ea0181c8e281319d",
        "learning:read:848508bb2d8e2c2a",
        "learning:read:e68540f69219d555",
        "learning:read:8b21f2c63bd815e9",
        # 2. worker/src/lib/strategyRouteNavAdoption.ts (12)
        "learning:read:842cc4dcafbdabbb",
        "learning:read:4786949f7934bf21",
        "learning:read:d7b8bc4801958edd",
        "learning:read:3fa1301b29e7daf8",
        "learning:read:05e61faa8c43aa05",
        "learning:read:581971ce5ebf2c3e",
        "learning:read:5722f0e3574d2087",
        "learning:read:f522372df1d678ef",
        "learning:read:ac81f2daaa8c5e43",
        "learning:read:b409dc64288d7c85",
        "learning:write:919ceaf938c42cb9",
        "learning:write:feeaeda7b6ac6c2a",
        # 3. worker/src/lib/opbNavRetirement.ts (14)
        "learning:read:01b804829b767856",
        "learning:read:bed5338bfbf57cbd",
        "learning:read:4e2c3286b1fce45d",
        "learning:read:556785d3a2a557fd",
        "learning:read:da52b95fb1522909",
        "learning:read:081280542468ad08",
        "learning:read:f399e229aca4db5a",
        "learning:read:40fa792bf2bb1385",
        "learning:read:5ec72f3e99205420",
        "learning:read:9a77aadcb4dfd279",
        "learning:write:33189a147677baf6",
        "learning:write:06d9f33a88db29ce",
        "learning:write:2a940e9780cd0681",
        "learning:write:9ae6af3b1875933c",
        # 4. worker/src/lib/opbNavPublication.ts (14 — incl. F1 #1 EV guard)
        "learning:read:9c1b0438432adff7",
        "learning:read:0c1fb580d1ce62fb",
        "learning:read:cd5020e4f2385a2f",
        "learning:read:b3c65002c4b9f4a4",
        "learning:read:ac0361a38bcb0350",
        "learning:read:e5f59cc560808edc",
        "learning:read:6becffc4bc2b18b5",
        "learning:write:bf0bf29f1775e13d",
        "learning:write:d4556e994e6deaea",
        "learning:write:cf66edf648382413",
        "learning:write:f879a6f9e6da6102",
        "learning:write:455d56206e40aae7",
        "learning:read:9b430c38545d2825",
        "learning:read:ca65675e261a3618",
        # 5. worker/src/lib/strategyRouteCalibration.ts (9)
        "learning:read:9f4d02d1ca8f5855",
        "learning:read:dcd201f7cf83040f",
        "learning:read:5efe28872dae66c6",
        "learning:write:4c6a0c44b70fa41e",
        "learning:read:3658933dd8a5a6fb",
        "learning:write:4f4e97caf03f714a",
        "learning:read:50a2496ed11d000e",
        "learning:read:d99906c4c271b0f8",
        "learning:read:78ede012270b684d",
        # 6. worker/src/lib/expectedReturnPointerSemanticGuard.ts (5)
        "learning:read:5a5efe782e04fe84",
        "learning:read:6ed0949032591381",
        "learning:read:deb43cdc3c2113b0",
        "learning:read:a3a5f77949028bcc",
        "learning:read:abfd71467f883666",
        # 7. worker/src/lib/strategyAtomicNavReceipt.ts (5)
        "learning:read:331fa71627c02375",
        "learning:read:aca7645d48d48b6d",
        "learning:read:cf374bdedc69b84d",
        "learning:read:505c8a585fe1f664",
        "learning:read:f4266b8b5ca3ab95",
        # 8. worker/src/lib/strategyAtomicNavAdoption.ts (11 — incl. F1 #3/#4/#5)
        "learning:read:771588db16be5ac5",
        "learning:read:88b4d9f169a0d5f9",
        "learning:read:971d97627a7a1e73",
        "learning:read:3a056d230dafa422",
        "learning:read:f27d995c2bdecf9e",
        "learning:read:baed01eaf7b6a6db",
        "learning:read:34f64b1a73c6733f",
        "learning:write:a282395bfd5e9b35",
        "learning:write:d4bc219441e1552b",
        "learning:read:2ecf74105cb02889",
        "learning:write:6e8f6a568b79a270",
        # 9. ml-controller/services/active8_nav_baseline.py (6)
        "learning:read:c4d8dbf7784ede1a",
        "learning:read:f66378b36cdf9f2a",
        "learning:read:bcf8fe60f7070973",
        "learning:read:ca2f9a71003a03e0",
        "learning:read:7db1c4c90035ac0e",
        "learning:read:019d6bfe0cf2929c",
        # 10. ml-controller/services/ev_nav_config_transition.py (5)
        "learning:read:a805d80f3cf949f3",
        "learning:read:b527e8d0ab92a95d",
        "learning:read:a9acfb9ca7842258",
        "learning:read:9e995ce29ac2e009",
        "learning:read:3215a09e172a3efa",
        # 11. ml-controller/services/model_artifact_registry.py (31)
        "learning:write:156c81c2d5ea1841",
        "learning:read:6c035e1ab8540918",
        "learning:read:b5e00bd52e13cd7f",
        "learning:read:01184e299e05f20a",
        "learning:read:159ee222d4a1d856",
        "learning:write:3cc802327a92bf80",
        "learning:write:bfde682e0d0d2e49",
        "learning:write:0585e539ca473427",
        "learning:write:e3eb4ffbd7eb15e2",
        "learning:write:ccb86a21b416f0d0",
        "learning:read:5c2ce46d23b46ac6",
        "learning:read:c9e0674d0c1da5bb",
        "learning:read:bb8773b8109bc512",
        "learning:read:fca6ef4ec722ed73",
        "learning:read:d0351a5712c1834c",
        "learning:write:03d71fd5173703d0",
        "learning:write:c8a68c7aa6fdf4c5",
        "learning:write:54090af3fdac9685",
        "learning:write:0b9ff0f56cc1baad",
        "learning:write:9c212ce2c0699e7f",
        "learning:write:5f467f0b80836f2c",
        "learning:write:7e4dfdda25cd6a55",
        "learning:write:8b730ded3149c9ab",
        "learning:read:4ab02a23c11bd174",
        "learning:read:0f692a491040ed10",
        "learning:read:24f0bad211332ba7",
        "learning:read:5d0a8cbd6829f661",
        "learning:read:c052cdcf806e84ca",
        "learning:read:dca8bdd0b00f7db4",
        "learning:write:0612d80e6e927126",
        "learning:write:26dbdee01bf7f992",
        # 14. ml-controller/services/r33_switch.py (6)
        "learning:read:445a9c8013323407",
        "learning:read:c304b44a97926648",
        "learning:read:fb4615e87d9ab5f6",
        "learning:read:3fa62a1a6d995454",
        "learning:read:f517af6ba2b9e143",
        "learning:write:18e8f942a038ecd0",
        # 12. ml-controller/services/paired_nav_sequential_state.py (14)
        "system_meta:read:5c4df9e429216c54",
        "system_meta:read:8efcdc0f6a727a35",
        "system_meta:read:dd4af0553a364992",
        "system_meta:read:9d37c1470cb57d04",
        "system_meta:read:5ff25474fa5146fc",
        "learning:read:6e58c111ea78b3c4",
        "learning:read:c715785b4ff5df4a",
        "learning:read:0c53f23baed1076a",
        "learning:write:01d496080c307a7e",
        "learning:read:f42fd0f0909afa9c",
        "learning:read:d3bea4a0776d8a98",
        "learning:read:f7a81fc9944932e7",
        "learning:write:1bc8b752a2ba747a",
        "learning:read:04a7d2524c7ceae9",
        # 13. ml-controller/services/paired_nav_population.py (7)
        "learning:read:de0c19b20c4ccae1",
        "learning:read:aa308a89b0cf0e42",
        "learning:read:fefb3e14f7784415",
        "learning:read:8ee21af79b223311",
        "system_meta:read:5a4a7fb50272e7d3",
        "learning:read:88c99f9bf5b7b99a",
        "learning:read:6d105ed5de5f097b",
    }
)


def _require_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise RuntimeError(
            "CLOUDSQL_TEST_PG_DSN is required for live PG16 parity tests "
            "(fail-closed; refusing silent skip)."
        )
    return dsn


def _h64(ch: str) -> str:
    return (ch * 64)[:64]


def _all_schema_cols(table: str) -> tuple[str, ...]:
    """SPEC #7 / CR r1 F2: return 100% of every real schema column (never hand-picked!)."""
    tbl = LEARNING_SCHEMA.tables[table]
    return tuple(c.name for c in tbl.columns)


def _table_pk_order_by(table: str) -> str:
    tbl = LEARNING_SCHEMA.tables[table]
    pks = sorted((c for c in tbl.columns if c.pk_order > 0), key=lambda c: c.pk_order)
    if pks:
        return ", ".join(c.name for c in pks)
    return tbl.columns[0].name


def _seed_both(
    scon: sqlite3.Connection,
    pg_conn: Any,
    table: str,
    columns: Sequence[str],
    rows: Sequence[Sequence[Any]],
) -> None:
    import psycopg  # type: ignore[import-not-found]

    cols_csv = ", ".join(columns)
    q_marks = ", ".join("?" for _ in columns)
    p_marks = ", ".join(f"${i}" for i in range(1, len(columns) + 1))
    d1_sql = f"INSERT INTO {table} ({cols_csv}) VALUES ({q_marks})"
    pg_sql = f"INSERT INTO learning.{table} ({cols_csv}) VALUES ({p_marks})"
    for row in rows:
        scon.execute(d1_sql, list(row))
        with psycopg.RawCursor(pg_conn) as cur:
            cur.execute(pg_sql, tuple(row))
    scon.commit()
    pg_conn.commit()


def _seed_learning_fixtures(scon: sqlite3.Connection, pg_conn: Any) -> dict[str, Any]:
    """Seed rich, realistic fixtures across all 26 Batch 1 learning tables."""
    _seed_both(
        scon, pg_conn, "canonical_selection_outcomes_v1",
        (
            "signal_date", "symbol", "producer_run_id", "horizon_days", "label_schema_version",
            "market_segment", "sector", "entry_date", "exit_date", "outcome_known_date",
            "gross_return", "transaction_cost_bps", "absolute_return_net", "benchmark_return_net",
            "benchmark_scope", "residual_return_net", "cross_section_rank", "adjustment_source",
            "reference_contract_version", "created_at",
        ),
        (
            ("2026-12-10", "2330", "run-1", 3, "v1", "TWSE", "semi", "2026-12-11", "2026-12-16", "2026-12-16", 0.03, 50.0, 0.025, 0.01, "sector", 0.015, 0.85, "finlab", "v1", "2026-12-17 00:00:00"),
            ("2026-12-10", "2317", "run-1", 5, "v1", None, None, "2026-12-11", "2026-12-18", "2026-12-18", 0.01, 50.0, 0.005, 0.002, "market", 0.003, 0.55, "finlab", "v1", "2026-12-19 00:00:00"),
            ("2026-12-11", "2454", "run-2", 5, "v1", "TWSE", "ic", "2026-12-14", "2026-12-21", "2026-12-21", 0.04, 50.0, 0.035, 0.01, "sector", 0.025, 0.90, "finlab", "v1", "2026-12-22 00:00:00"),
        ),
    )

    _seed_both(
        scon, pg_conn, "strategy_evidence_metric_snapshot_runs_v2",
        (
            "snapshot_run_id", "outcome_as_of_date", "definition_version", "source_mode",
            "publication_scope", "materialization_source", "status", "profile_count",
            "observation_count", "metric_row_count", "ready_row_count", "payload_checksum", "created_at",
        ),
        (
            ("v2-run-1", "2026-12-18", "def-v1", "authority_bridge", "prod", "nightly", "ready", 2, 100, 3, 2, _h64("1"), "2026-12-18 10:00:00"),
            ("v2-run-2", "2026-12-22", "def-v1", "authority_bridge", "prod", "nightly", "ready", 2, 120, 3, 3, _h64("2"), "2026-12-22 10:00:00"),
            ("v2-run-badts", "2026-12-22", "def-v1", "authority_bridge", "shadow", "nightly", "ready", 1, 10, 1, 1, _h64("3"), "not-a-timestamp"),
        ),
    )
    row_v2_a = json.dumps({
        "strategy_id": "strat_b", "strategy_version": "v1", "primary_horizon_days": 5,
        "metric_name": "sharpe", "metric_value": 1.25, "metric_status": "ready",
        "sample_count": 40, "mature_dates": 12, "outcome_as_of_date": "2026-12-22",
        "definition_version": "def-v1", "evidence_json": "{\"ok\":true}",
    })
    row_v2_b = json.dumps({
        "strategy_id": "strat_a", "strategy_version": "v1", "primary_horizon_days": 3,
        "metric_name": "ic", "metric_value": None, "metric_status": "insufficient_samples",
        "sample_count": 5, "mature_dates": 2, "outcome_as_of_date": "2026-12-22",
        "definition_version": "def-v1", "evidence_json": "{}",
    })
    row_v2_null_id = json.dumps({
        "strategy_id": None, "strategy_version": "v1", "primary_horizon_days": 10,
        "metric_name": "ret", "metric_value": 0.05, "metric_status": "ready",
        "sample_count": 20, "mature_dates": 8, "outcome_as_of_date": "2026-12-22",
        "definition_version": "def-v1", "evidence_json": "{}",
    })
    _seed_both(
        scon, pg_conn, "strategy_evidence_metric_snapshot_rows_v2",
        ("snapshot_run_id", "row_index", "row_json"),
        (
            ("v2-run-2", 0, row_v2_a),
            ("v2-run-2", 1, row_v2_b),
            ("v2-run-2", 2, row_v2_null_id),
            ("v2-run-1", 0, row_v2_a),
        ),
    )

    _seed_both(
        scon, pg_conn, "strategy_evidence_metric_snapshot_runs_v1",
        (
            "snapshot_run_id", "outcome_as_of_date", "definition_version", "source_mode",
            "materialization_source", "status", "profile_count", "observation_count",
            "metric_row_count", "ready_row_count", "payload_checksum", "created_at",
        ),
        (
            ("v1-run-1", "2026-12-20", "def-v1", "authority_bridge", "nightly", "ready", 2, 50, 2, 2, _h64("4"), "2026-12-20 09:00:00"),
            ("v1-run-2", "2026-12-22", "def-v1", "authority_bridge", "nightly", "ready", 2, 60, 2, 2, _h64("5"), "2026-12-22 09:00:00"),
            ("v1-run-nullts", "2026-12-21", "def-v1", "authority_bridge", "nightly", "ready", 1, 10, 1, 1, _h64("6"), "bad-clock"),
        ),
    )
    _seed_both(
        scon, pg_conn, "strategy_evidence_metrics_v1",
        (
            "strategy_id", "strategy_version", "strategy_status", "alpha_bucket",
            "primary_horizon_days", "metric_name", "metric_value", "metric_status",
            "sample_count", "mature_dates", "date_start", "date_end",
            "outcome_as_of_date", "definition_version", "evidence_json", "updated_at",
        ),
        (
            ("strat_b", "v1", "active", "mom", 5, "sharpe", 1.5, "ready", 50, 15, "2026-11-01", "2026-12-22", "2026-12-22", "def-v1", "{}", "2026-12-22 10:00:00"),
            ("strat_a", "v1", "candidate", "val", 3, "ic", None, "insufficient_samples", 4, 2, None, None, "2026-12-22", "def-v1", "{}", "2026-12-22 10:00:00"),
        ),
    )

    _seed_both(
        scon, pg_conn, "strategy_spec_registry",
        (
            "strategy_id", "version", "name", "status", "owner", "alpha_bucket",
            "family_id", "variant_id", "owner_type", "promotion_status",
            "supported_regimes_json", "thesis", "thresholds_json", "candidate_policy_json",
            "risk_notes_json", "source_refs_json", "created_by", "created_at", "updated_at",
        ),
        (
            ("strat_inc", "v1", "Incumbent", "active", "core", "mom", "fam1", "var1", "strategy", "production", "[]", "thesis", "{}", "{}", "[]", "[]", "test", "2026-12-01 00:00:00", "2026-12-01 00:00:00"),
            ("strat_cand", "v2", "Candidate", "candidate", "core", "mom", "fam1", "var2", "strategy", "candidate", "[]", "thesis", "{}", "{}", "[]", "[]", "test", "2026-12-02 00:00:00", "2026-12-02 00:00:00"),
            ("strat_ret", "v0", "Retired", "retired", "core", "mom", "fam1", "var0", "strategy", "retired", "[]", "thesis", "{}", "{}", "[]", "[]", "test", "2026-11-01 00:00:00", "2026-11-01 00:00:00"),
        ),
    )

    _seed_both(
        scon, pg_conn, "strategy_route_calibration_runs_v1",
        (
            "run_id", "artifact_version", "as_of_date", "status", "candidate_route_version",
            "route_floor", "sample_count", "date_count", "gate_json", "created_at",
        ),
        (
            ("route-run-leg", "strategy-route-calibration-v2", "2026-12-20", "promoted", "route-v4", 45.5, 100, 15, "{\"ok\":true}", "2026-12-20 00:00:00"),
            ("route-run-nav", "strategy-route-nav-adoption-v1", "2026-12-22", "promoted", "route-v4", None, 120, 20, "{\"nav\":true}", "2026-12-22 00:00:00"),
        ),
    )
    _seed_both(
        scon, pg_conn, "strategy_route_calibration_head_v1",
        ("singleton_id", "run_id", "artifact_version", "candidate_route_version", "route_floor", "promoted_at"),
        ((1, "route-run-leg", "strategy-route-calibration-v2", "route-v4", 45.5, "2026-12-20 01:00:00"),),
    )

    _seed_both(
        scon, pg_conn, "selection_reference_snapshots_v1",
        (
            "signal_date", "symbol", "producer_run_id", "hard_gate_passed", "hard_gate_reason",
            "feature_available", "strategy_labeled", "strategy_selected", "selection_stage",
            "strategy_registry_checksum", "feature_contract_version",
            "strategy_challenger_affinity_version", "strategy_challenger_route_version",
            "strategy_challenger_route_score", "strategy_router_version", "strategy_router_score",
            "created_at",
        ),
        (
            ("2026-12-15", "2317", "prod-run-1", 1, "passed", 1, 1, 1, "selected", _h64("a"), "fc-v4", "aff-v2", "route-v4", 72.5, "ple-v1", 60.0, "2026-12-15 00:00:00"),
            ("2026-12-15", "2330", "prod-run-1", 1, "passed", 1, 1, 1, "selected", _h64("a"), "fc-v4", "aff-v2", None, None, "ple-v1", 55.0, "2026-12-15 00:00:00"),
        ),
    )
    _seed_both(
        scon, pg_conn, "strategy_route_versioned_evidence_v1",
        (
            "route_version", "signal_date", "symbol", "producer_run_id", "route_score",
            "incumbent_route_version", "incumbent_route_score", "strategy_spec_version",
            "evidence_method", "source_reference_contract", "evidence_artifact_id",
            "source_sha", "row_checksum", "artifact_checksum", "production_effect", "created_at",
        ),
        (
            ("route-v4", "2026-12-15", "2330", "prod-run-1", 81.0, "ple-v1", 58.0, "v1", "production_forward", "v1", "ev-1", "sha1", _h64("b"), _h64("c"), 0, "2026-12-15 01:00:00"),
        ),
    )
    _seed_both(
        scon, pg_conn, "canonical_selection_labels_v4",
        (
            "signal_date", "symbol", "label_schema_version", "producer_run_id",
            "entry_date", "exit_date", "outcome_known_date",
            "entry_raw_open", "exit_raw_close", "entry_adjustment_factor", "exit_adjustment_factor",
            "gross_return", "transaction_cost_bps", "absolute_return_net", "benchmark_return_net",
            "benchmark_scope", "residual_return_net", "cross_section_rank",
            "adjustment_source", "reference_contract_version", "created_at",
        ),
        (
            ("2026-12-15", "2317", "canonical-strategy-selection-label-v4", "prod-run-1", "2026-12-16", "2026-12-20", "2026-12-20", 100.0, 105.0, 1.0, 1.0, 0.05, 50.0, 0.045, 0.01, "market", 0.035, 0.8, "finlab", "v1", "2026-12-21 00:00:00"),
            ("2026-12-15", "2330", "canonical-strategy-selection-label-v4", "prod-run-1", "2026-12-16", "2026-12-20", "2026-12-20", 200.0, 212.0, 1.0, 1.0, 0.06, 50.0, 0.055, 0.01, "market", 0.045, 0.9, "finlab", "v1", "2026-12-21 00:00:00"),
        ),
    )

    _seed_both(
        scon, pg_conn, "model_artifact_registry",
        (
            "artifact_id", "model_name", "version", "candidate_type", "state",
            "artifact_path", "metadata_path", "training_run_id", "checksum", "source_run_date",
            "is_monthly", "offline_gate_status", "offline_gate_decision", "offline_gate_failed_gates",
            "offline_evidence_json", "live_gate_status", "live_evidence_json",
            "promotion_decision", "approval_state", "created_at", "updated_at",
        ),
        (
            ("l4_alpha_ev:v1:" + _h64("1"), "l4_alpha_ev", "v1", "l4_alpha_ev_refresh", "production", "universal/l4/v1.json", "universal/l4/m1.json", "tr-l4-1", _h64("1"), "2026-12-10", 0, "passed", "PASS", "[]", "{}", "promoted", "{}", "promoted", "not_required", "2026-12-10 00:00:00", "2026-12-10 00:00:00"),
            ("l4_alpha_ev:v0:" + _h64("0"), "l4_alpha_ev", "v0", "l4_alpha_ev_refresh", "archived", "universal/l4/v0.json", "universal/l4/m0.json", "tr-l4-0", _h64("0"), "2026-12-01", 0, "passed", "PASS", "[]", "{}", "promoted", "{}", "archived", "not_required", "2026-12-01 00:00:00", "2026-12-01 00:00:00"),
            ("allocator_ev_fusion:v1:" + _h64("2"), "allocator_ev_fusion", "v1", "allocator_ev_fusion_refresh", "production", "universal/fus/v1.json", "universal/fus/m1.json", "tr-fus-1", _h64("2"), "2026-12-11", 0, "passed", "PASS", "[]", "{}", "promoted", "{}", "promoted", "not_required", "2026-12-11 00:00:00", "2026-12-11 00:00:00"),
            ("opb_arm_prior:v1", "opb_arm_prior", "v1", "opb_arm_prior_refresh", "production", "universal/opb/v1.json", "universal/opb/m1.json", "opb_arm_prior_refresh:2026-12-12:l4_alpha_ev", _h64("3"), "2026-12-12", 0, "passed", "PASS", "[]", "{\"schema_version\":\"opb-arm-prior-artifact-v3\"}", "promoted", "{}", "opb-nav-pointer-adoption-v1", "not_required", "2026-12-12 00:00:00", "2026-12-12 00:00:00"),
            ("opb_arm_prior:v2", "opb_arm_prior", "v2", "opb_arm_prior_refresh", "shadowing", "universal/opb/v2.json", "universal/opb/m2.json", "opb_arm_prior_refresh:2026-12-20:l4_alpha_ev", _h64("4"), "2026-12-20", 0, "passed", "PASS", "[]", "{\"schema_version\":\"opb-arm-prior-artifact-v3\"}", "not_started", "{}", "not_evaluated", "not_required", "2026-12-20 00:00:00", "2026-12-20 00:00:00"),
            ("LightGBM:v1:oof_full_fit_release", "LightGBM", "v1", "oof_full_fit_release", "production", "universal/lightgbm/v1.txt", "universal/lightgbm/m1.json", "tr-a8-1", _h64("5"), "2026-12-15", 1, "passed", "PASS", "[]", "{}", "promoted", "{}", "active8_bundle_promoted", "not_required", "2026-12-15 00:00:00", "2026-12-15 00:00:00"),
            ("LightGBM:v2:oof_full_fit_release", "LightGBM", "v2", "oof_full_fit_release", "shadowing", "universal/lightgbm/v2.txt", "universal/lightgbm/m2.json", "tr-a8-2", _h64("6"), "2026-12-22", 1, "passed", "PASS", "[]", "{}", "not_started", "{}", "not_evaluated", "not_required", "2026-12-22 00:00:00", "2026-12-22 00:00:00"),
            ("XGBoost:v2:oof_full_fit_release", "XGBoost", "v2", "oof_full_fit_release", "shadowing", "universal/xgboost/v2.joblib", "universal/xgboost/m2.json", "tr-a8-2", _h64("7"), "2026-12-22", 1, "passed", "PASS", "[]", "{}", "not_started", "{}", "not_evaluated", "not_required", "2026-12-22 00:01:00", "2026-12-22 00:01:00"),
        ),
    )

    l4_art_json = json.dumps({"artifact_contract_version": "ev-c1", "expected_return_owner": "l4_alpha_ev", "model_version": "v1"})
    l4_v0_json = json.dumps({"artifact_contract_version": "ev-c1", "expected_return_owner": "l4_alpha_ev", "model_version": "v0"})
    fus_art_json = json.dumps({"artifact_contract_version": "ev-c1", "expected_return_owner": "allocator_ev_fusion", "model_version": "v1"})
    _seed_both(
        scon, pg_conn, "expected_return_artifact_payloads",
        (
            "artifact_id", "model_name", "model_version", "serving_mode", "artifact_json",
            "payload_checksum", "source_artifact_path", "source_artifact_checksum", "source_cohort_id",
            "created_at", "updated_at",
        ),
        (
            ("l4_alpha_ev:v1:" + _h64("1"), "l4_alpha_ev", "v1", "alpha", l4_art_json, _h64("a"), "universal/l4/v1.json", _h64("1"), "cohort-1", "2026-12-10 00:00:00", "2026-12-10 00:00:00"),
            ("l4_alpha_ev:v0:" + _h64("0"), "l4_alpha_ev", "v0", "alpha", l4_v0_json, _h64("b"), "universal/l4/v0.json", _h64("0"), "cohort-0", "2026-12-01 00:00:00", "2026-12-01 00:00:00"),
            ("allocator_ev_fusion:v1:" + _h64("2"), "allocator_ev_fusion", "v1", "alpha", fus_art_json, _h64("c"), "universal/fus/v1.json", _h64("2"), "cohort-1", "2026-12-11 00:00:00", "2026-12-11 00:00:00"),
        ),
    )

    _seed_both(
        scon, pg_conn, "expected_return_owner_state_v2",
        ("owner", "owner_state", "champion_artifact_id", "reason_code", "contract_manifest_version", "updated_at"),
        (
            ("l4_alpha_ev", "learned_champion", "l4_alpha_ev:v1:" + _h64("1"), "promoted", "v2", "2026-12-10 00:00:00"),
            ("allocator_ev_fusion", "learned_champion", "allocator_ev_fusion:v1:" + _h64("2"), "promoted", "v2", "2026-12-11 00:00:00"),
        ),
    )

    _seed_both(
        scon, pg_conn, "expected_return_forward_guard_state",
        ("model_name", "artifact_id", "model_fingerprint", "model_version", "state", "last_prediction_date", "evidence_json", "updated_at"),
        (("allocator_ev_fusion", "allocator_ev_fusion:v1:" + _h64("2"), _h64("f"), "v1", "monitoring", "2026-12-20", "{}", "2026-12-11 00:00:00"),),
    )

    opb_ev = json.dumps({"schema_version": "opb-nav-pointer-adoption-v1", "owner": "opb_arm_prior"})
    l4_ev = json.dumps({
        "schema_version": "expected-return-pointer-promotion-v1",
        "owner": "l4_alpha_ev",
        "version": "v1",
        "model_version": "v1",
        "artifact_path": "universal/l4/v1.json",
        "artifact_checksum": _h64("1"),
        "payload_checksum": _h64("a"),
        "artifact_contract_version": "ev-c1",
    })
    l4_ev_bad = json.dumps({
        "schema_version": "expected-return-pointer-promotion-v1",
        "owner": "wrong_owner",
        "version": "v0",
    })
    _seed_both(
        scon, pg_conn, "model_champion_pointers",
        (
            "model_name", "champion_version", "champion_artifact_id", "rollback_version",
            "rollback_artifact_id", "promoted_at", "promotion_reason", "promotion_evidence_json", "updated_at",
        ),
        (
            ("l4_alpha_ev", "v1", "l4_alpha_ev:v1:" + _h64("1"), "v0", "l4_alpha_ev:v0:" + _h64("0"), "2026-12-10 00:00:00", "ev_promo", l4_ev, "2026-12-10 00:00:00"),
            ("allocator_ev_fusion", "v1", "allocator_ev_fusion:v1:" + _h64("2"), None, None, "2026-12-11 00:00:00", "ev_promo", "{}", "2026-12-11 00:00:00"),
            ("opb_arm_prior", "v1", "opb_arm_prior:v1", None, None, "2026-12-12 00:00:00", "opb-nav-pointer-adoption-v1", opb_ev, "2026-12-12 00:00:00"),
            ("LightGBM", "v1", "LightGBM:v1:oof_full_fit_release", None, None, "2026-12-15 00:00:00", "a8_promo", "{}", "2026-12-15 00:00:00"),
        ),
    )

    _seed_both(
        scon, pg_conn, "model_champion_history",
        (
            "event_id", "model_name", "version", "artifact_id", "effective_at", "retired_at",
            "source", "evidence_grade", "evidence_json", "created_at",
        ),
        (
            ("ev-l4-0", "l4_alpha_ev", "v0", "l4_alpha_ev:v0:" + _h64("0"), "2026-12-01 00:00:00", "2026-12-10 00:00:00", "model_champion_history", "exact", l4_ev_bad, "2026-12-01 00:00:00"),
            ("ev-l4-1", "l4_alpha_ev", "v1", "l4_alpha_ev:v1:" + _h64("1"), "2026-12-10 00:00:00", None, "model_champion_history", "exact", l4_ev, "2026-12-10 00:00:00"),
            ("opb-nav:chk1:dec1", "opb_arm_prior", "v1", "opb_arm_prior:v1", "2026-12-12 00:00:00", None, "model_champion_history", "exact", opb_ev, "2026-12-12 00:00:00"),
            ("opb-nav-retirement:chk1:pub1", "opb_arm_prior", "v1", "opb_arm_prior:v1", "2026-12-13 00:00:00", "2026-12-13 00:00:00", "model_champion_history", "exact", "{}", "2026-12-13 00:00:00"),
            ("ev-lgb-1", "LightGBM", "v1", "LightGBM:v1:oof_full_fit_release", "2026-12-15 00:00:00", None, "model_champion_history", "exact", "{}", "2026-12-15 00:00:00"),
        ),
    )

    _seed_both(
        scon, pg_conn, "active8_ensemble_artifacts_v1",
        (
            "artifact_id", "cohort_id", "training_run_id", "knowledge_cutoff_date",
            "schema_version", "payload_json", "payload_checksum", "base_artifact_set_checksum",
            "validation_decision", "validation_json", "archive_uri", "state", "production_effect",
            "created_at", "updated_at",
        ),
        (
            ("ens-1", "coh-1", "tr-a8-1", "2026-12-15", "active8-oof-ensemble-serving-artifact-v1", "{}", _h64("d"), _h64("e"), "PASS", "{}", "gs://b/ens1.json", "production", 1, "2026-12-15 00:00:00", "2026-12-15 00:00:00"),
            ("ens-2", "coh-2", "tr-a8-2", "2026-12-22", "active8-oof-ensemble-serving-artifact-v1", "{}", _h64("8"), _h64("9"), "PASS", "{}", "gs://b/ens2.json", "candidate", 0, "2026-12-22 00:00:00", "2026-12-22 00:00:00"),
        ),
    )
    _seed_both(
        scon, pg_conn, "active8_ensemble_pointer_v1",
        (
            "singleton_id", "artifact_id", "cohort_id", "payload_checksum",
            "base_artifact_set_checksum", "promoted_at", "promotion_reason", "promotion_evidence_json",
        ),
        ((1, "ens-1", "coh-1", _h64("d"), _h64("e"), "2026-12-15 01:00:00", "init", "{}"),),
    )
    _seed_both(
        scon, pg_conn, "active8_ensemble_validation_attempts_v1",
        (
            "attempt_id", "cohort_id", "training_run_id", "knowledge_cutoff_date",
            "schema_version", "source_manifest_checksum", "observation_artifact_set_checksum",
            "validation_decision", "validation_json", "receipt_json", "receipt_checksum",
            "production_effect", "created_at",
        ),
        (
            ("att-1", "coh-1", "tr-a8-1", "2026-12-14", "active8-oof-ensemble-validation-attempt-v1", _h64("1"), _h64("2"), "FAIL", "{}", "{}", _h64("a"), 0, "2026-12-14 00:00:00"),
            ("att-2", "coh-2", "tr-a8-2", "2026-12-21", "active8-oof-ensemble-validation-attempt-v1", _h64("3"), _h64("4"), "FAIL", "{}", "{}", _h64("b"), 0, "2026-12-21 00:00:00"),
        ),
    )

    _seed_both(
        scon, pg_conn, "strategy_production_policy_history_v1",
        (
            "policy_id", "knowledge_cutoff_date", "version", "status", "strategy_weights_json",
            "quarantined_strategy_ids_json", "candidate_ready_strategy_ids_json",
            "base_weight_source", "base_weight_run_id", "evidence_json", "canonical_payload",
            "checksum", "created_at",
        ),
        (
            ("firewall-v1", "2026-12-18", 1, "active", "{}", "[]", "[]", "nav", None, "{}", "{}", _h64("a"), "2026-12-18 00:00:00"),
            ("firewall-v1", "2026-12-20", 2, "active", "{}", "[]", "[]", "nav", "run-1", "{}", "{}", _h64("b"), "2026-12-20 00:00:00"),
        ),
    )
    atomic_rec_json = json.dumps({"before_registry_checksum": _h64("1"), "after_registry_checksum": _h64("2")})
    _seed_both(
        scon, pg_conn, "strategy_atomic_nav_adoptions_v1",
        (
            "artifact_checksum", "artifact_id", "decision_checksum", "policy_checksum",
            "knowledge_cutoff_date", "receipt_json", "receipt_checksum", "created_at",
        ),
        ((_h64("c"), "atomic_strategy:" + _h64("c"), _h64("d"), _h64("b"), "2026-12-20", atomic_rec_json, _h64("e"), "2026-12-20 00:00:00"),),
    )

    _seed_both(
        scon, pg_conn, "paired_nav_frozen_manifests_v1",
        (
            "snapshot_id", "signal_date", "source_run_id", "frozen_at",
            "payload_checksum", "part_count", "prospective", "snapshot_kind", "parent_snapshot_id",
        ),
        (
            ("snap-ctx-1", "2026-12-18", "sr-1", "2026-12-18T10:00:00.000Z", _h64("1"), 1, 1, "allocation_context", None),
            ("snap-ctx-2", "2026-12-20", "sr-2", "2026-12-20T10:00:00.000Z", _h64("2"), 1, 1, "allocation_context", None),
            ("snap-ctx-3", "2026-12-20", "sr-3", "2026-12-20T10:00:00.000Z", _h64("3"), 1, 1, "allocation_context", "snap-ctx-2"),
        ),
    )
    _seed_both(
        scon, pg_conn, "paired_nav_daily_journal_v1",
        ("pair_id", "session_date", "snapshot_id", "previous_checksum", "payload_json", "payload_checksum", "recorded_at"),
        (("pair-1", "2026-12-19", "snap-ctx-1", None, "{}", _h64("a"), "2026-12-19 06:00:00"),),
    )
    _seed_both(
        scon, pg_conn, "paired_nav_nominations_v1",
        (
            "pair_id", "hypothesis_checksum", "family_id", "family_ordinal",
            "signal_date", "allocation_snapshot_id", "payload_json", "payload_checksum",
        ),
        (("pair-1", _h64("1"), "fam-1", 1, "2026-12-18", "snap-ctx-1", "{}", _h64("a")),),
    )
    _seed_both(
        scon, pg_conn, "paired_nav_assessment_reservations_v1",
        ("pair_id", "session_date", "look_ordinal", "journal_checksum", "payload_json", "payload_checksum"),
        (("pair-1", "2026-12-19", 1, _h64("a"), "{}", _h64("b")),),
    )

    return {
        "opb_ev": opb_ev,
        "l4_ev": l4_ev,
    }


@pytest.mark.live_pg
class TestP1LearningBatch1ParityLive(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        import psycopg  # type: ignore[import-not-found]

        cls.dsn = _require_pg_dsn()
        cls.pg_conn = psycopg.connect(cls.dsn)
        cls.scon = bootstrap_domain_schemas_for_parity("learning", cls.pg_conn, repo_root=REPO_ROOT)
        cls.runner = DualDbParityRunner(cls.scon, cls.pg_conn)
        cls.fx = _seed_learning_fixtures(cls.scon, cls.pg_conn)
        cls.executed_keys: set[str] = set()
        cls.executed_variants: set[str] = set()

    @classmethod
    def tearDownClass(cls) -> None:
        try:
            cls.scon.close()
        finally:
            cls.pg_conn.close()

    def _run_key(
        self,
        stmt_key: str,
        params: Sequence[Any] = (),
        *,
        ordered: bool = True,
        allow_empty: bool = False,
        clock_columns: Sequence[str] = (),
        json_columns: Sequence[str] = (),
        verify_table: str | None = None,
        record_key: bool = True,
    ) -> None:
        """Execute read OR full-row all-column write parity case against both SQLite and PG16."""
        spec = CATALOG[stmt_key] if stmt_key in CATALOG else VARIANTS[stmt_key]
        if record_key:
            if stmt_key in CATALOG:
                self.executed_keys.add(stmt_key)
            elif stmt_key in VARIANTS:
                self.executed_variants.add(stmt_key)

        v_d1: str | None = None
        v_pg: str | None = None
        if verify_table:
            # SPEC #7 / CR r1 F2: ALWAYS verify 100% of every schema column across the entire table!
            all_cols_csv = ", ".join(_all_schema_cols(verify_table))
            order_by = _table_pk_order_by(verify_table)
            v_d1 = f"SELECT {all_cols_csv} FROM {verify_table} ORDER BY {order_by}"
            v_pg = f"SELECT {all_cols_csv} FROM learning.{verify_table} ORDER BY {order_by}"

        case = ParityCase(
            case_id=stmt_key,
            domain="learning",
            direction="read" if spec.direction == "read" else "write",
            d1_sql=spec.d1_sql,
            pg_sql=spec.pg_sql,
            params=tuple(params),
            verify_d1_sql=v_d1,
            verify_pg_sql=v_pg,
            ordered=ordered,
            allow_empty=allow_empty,
            clock_columns=tuple(clock_columns),
            json_columns=tuple(json_columns),
        )
        rep = self.runner.run_case(case)
        self.assertTrue(rep.ok, f"Parity failed for {stmt_key} ({spec.symbol}): {rep.to_dict()}")

    def _run_guard(
        self,
        stmt_key: str,
        *,
        pass_params: Sequence[Any] | None = None,
        fail_params: Sequence[Any] | None = None,
        pass_pg_params: Sequence[Any] | None = None,
        record_key: bool = True,
    ) -> None:
        """Verify batch-abort `SELECT CASE WHEN ... THEN 1 ELSE json('...') END` guards."""
        spec = CATALOG[stmt_key] if stmt_key in CATALOG else VARIANTS[stmt_key]
        if record_key:
            if stmt_key in CATALOG:
                self.executed_keys.add(stmt_key)
            elif stmt_key in VARIANTS:
                self.executed_variants.add(stmt_key)
        if pass_params is not None:
            _, s_rows, _ = self.runner._run_sqlite(spec.d1_sql, pass_params)
            _, p_rows, _ = self.runner._run_pg(spec.pg_sql, pass_pg_params if pass_pg_params is not None else pass_params)
            self.assertEqual(s_rows, [(1,)], f"SQLite guard pass failed for {stmt_key}")
            self.assertEqual(p_rows, [(1,)], f"PG16 guard pass failed for {stmt_key}")
        if fail_params is not None:
            with self.assertRaises(Exception, msg=f"SQLite guard failed to abort for {stmt_key}"):
                self.runner._run_sqlite(spec.d1_sql, fail_params)
            with self.assertRaises(Exception, msg=f"PG16 guard failed to abort for {stmt_key}"):
                self.runner._run_pg(spec.pg_sql, fail_params)
            self.pg_conn.rollback()

    def test_01_strategy_evidence_profiles_read(self) -> None:
        self._run_key("learning:read:d0584e8b7ac3b434", (5,))
        self._run_key("learning:read:8618f5dee2d209d0", (5,))
        self._run_key("learning:read:5fd07ab784c69cf2", ("def-v1", "def-v1"), ordered=False)
        self._run_key("learning:read:ce605210795ca067")
        self._run_key("learning:read:4fce8ca43ef9df2a", ("2026-12-22",))
        self._run_key("learning:read:3bff2627f61188a8", ("2026-12-22", "def-v1", "def-v1"), ordered=False)
        self._run_key("learning:read:ea0181c8e281319d", ("v2-run-2", "def-v1"))
        self._run_key("learning:read:848508bb2d8e2c2a", ("2026-12-20", "def-v1"))
        self._run_key("learning:read:e68540f69219d555", ("def-v1",))
        self._run_key("learning:read:8b21f2c63bd815e9", ("2026-12-22", "def-v1"))

    def test_02_strategy_route_calibration_full_row_and_3_conflict_cases(self) -> None:
        self._run_key(
            "learning:read:9f4d02d1ca8f5855",
            ("aff-v2", "route-v4", "route-v4", "2026-12-15", json.dumps({"2026-12-15": "prod-run-1"})),
        )
        self._run_key(
            "learning:read:dcd201f7cf83040f",
            ("route-v4", "2026-12-15", "prod-run-1", "route-v4", "2026-12-15", "prod-run-1", "route-v4", "2026-12-22", "", 5000),
        )
        self._run_key("learning:read:5efe28872dae66c6")
        self._run_key("learning:read:50a2496ed11d000e", ("route-run-leg",))
        self._run_key("learning:read:d99906c4c271b0f8", ("route-run-leg",))
        self._run_key("learning:read:78ede012270b684d")
        self._run_guard(
            "learning:read:3658933dd8a5a6fb",
            pass_params=("strategy-route-nav-adoption-v1",),
            fail_params=("strategy-route-calibration-v2",),
        )

        # F2 3-scenario ON CONFLICT for STRATEGY_ROUTE_UPSERT_RUN_PG_SQL (distinct float values per column!):
        # (a) Insert new row with status='pass'
        self._run_key(
            "learning:write:4c6a0c44b70fa41e",
            (
                "route-run-new", "strategy-route-calibration-v2", "2026-12-24", "pass", "route-v4",
                48.25, 180, 21, "2026-11-01", "2026-12-01", "2026-12-10", "2026-12-24",
                0.031, 0.011, 0.021, 0.0051, 0.014, 0.0039, 179, 178, 20, 0.0091, 0.0021,
                0.191, 0.241, 0.511, "{\"step\":\"insert\"}",
            ),
            verify_table="strategy_route_calibration_runs_v1",
            clock_columns=("created_at",),
        )
        # (b) Conflict on existing status='pass' -> updates ALL DO UPDATE cols (distinct values catch swaps & dropped log_loss!)
        self._run_key(
            "learning:write:4c6a0c44b70fa41e",
            (
                "route-run-new", "strategy-route-calibration-v2", "2026-12-24", "promoted", "route-v4",
                52.75, 205, 26, "2026-11-01", "2026-12-01", "2026-12-10", "2026-12-24",
                0.042, 0.017, 0.029, 0.0083, 0.019, 0.0061, 204, 203, 25, 0.0135, 0.0044,
                0.182, 0.258, 0.487, "{\"step\":\"conflict_update\"}",
            ),
            verify_table="strategy_route_calibration_runs_v1",
            clock_columns=("created_at",),
            record_key=False,
        )
        # (c) Conflict on now-status='promoted' -> blocked by WHERE status <> 'promoted' (rowcount=0, full row unchanged!)
        self._run_key(
            "learning:write:4c6a0c44b70fa41e",
            (
                "route-run-new", "strategy-route-calibration-v2", "2026-12-24", "fail", "route-v4",
                99.9, 999, 99, "2026-11-01", "2026-12-01", "2026-12-10", "2026-12-24",
                0.99, 0.98, 0.97, 0.96, 0.95, 0.94, 998, 997, 98, 0.93, 0.92,
                0.91, 0.90, 0.89, "{\"step\":\"must_not_overwrite\"}",
            ),
            verify_table="strategy_route_calibration_runs_v1",
            clock_columns=("created_at",),
            record_key=False,
        )

        # F2 3-scenario ON CONFLICT for STRATEGY_ROUTE_UPSERT_HEAD_FROM_RUN_PG_SQL:
        # (a) Insert new when head is empty
        self.scon.execute("DELETE FROM strategy_route_calibration_head_v1")
        self.scon.commit()
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM learning.strategy_route_calibration_head_v1")
        self.pg_conn.commit()
        self._run_key(
            "learning:write:4f4e97caf03f714a",
            ("route-run-leg",),
            verify_table="strategy_route_calibration_head_v1",
            clock_columns=("promoted_at",),
        )
        # (b) Conflict with DIFFERENT run_id -> updates head & promoted_at
        self._run_key(
            "learning:write:4f4e97caf03f714a",
            ("route-run-new",),
            verify_table="strategy_route_calibration_head_v1",
            clock_columns=("promoted_at",),
            record_key=False,
        )
        # (c) Conflict with IDENTICAL run_id/version/route_floor -> blocked by WHERE ... IS DISTINCT FROM!
        # Pin promoted_at to a fixed sentinel on both sides so if WHERE guard is removed, promoted_at mutates & FAILS RED!
        self.scon.execute("UPDATE strategy_route_calibration_head_v1 SET promoted_at = '2026-12-01 00:00:00' WHERE singleton_id = 1")
        self.scon.commit()
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE learning.strategy_route_calibration_head_v1 SET promoted_at = '2026-12-01 00:00:00' WHERE singleton_id = 1")
        self.pg_conn.commit()
        self._run_key(
            "learning:write:4f4e97caf03f714a",
            ("route-run-new",),
            verify_table="strategy_route_calibration_head_v1",
            # Intentionally NO clock_columns here: promoted_at MUST remain '2026-12-01 00:00:00' & rowcount MUST be 0!
            record_key=False,
        )

    def test_03_strategy_route_nav_adoption(self) -> None:
        self._run_key("learning:read:842cc4dcafbdabbb")
        self._run_key("learning:read:4786949f7934bf21")
        self._run_key("learning:read:d7b8bc4801958edd")
        self._run_key("learning:read:3fa1301b29e7daf8")
        self._run_key("learning:read:05e61faa8c43aa05")
        self._run_key("learning:read:581971ce5ebf2c3e")
        self._run_key("learning:read:5722f0e3574d2087")
        self._run_guard("learning:read:f522372df1d678ef", pass_params=(2,), fail_params=(99,))
        self._run_guard(
            "learning:read:ac81f2daaa8c5e43",
            pass_params=("strat_inc", "v1", "Incumbent"),
            fail_params=("strat_inc", "v1", "WrongName"),
        )
        self._run_key(
            "learning:write:919ceaf938c42cb9",
            ("route-nav-run-2", "strategy-route-nav-adoption-v1", "2026-12-25", "route-v4", 30, 30, "{\"nav\":2}"),
            verify_table="strategy_route_calibration_runs_v1",
            clock_columns=("created_at",),
        )
        # ON CONFLICT (singleton_id) DO UPDATE: test both conflict update & fresh insert
        self._run_key(
            "learning:write:feeaeda7b6ac6c2a",
            ("route-nav-run-2", "strategy-route-nav-adoption-v1", "route-v4", "2026-12-25T00:00:00.000Z"),
            verify_table="strategy_route_calibration_head_v1",
        )
        self.scon.execute("DELETE FROM strategy_route_calibration_head_v1")
        self.scon.commit()
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM learning.strategy_route_calibration_head_v1")
        self.pg_conn.commit()
        self._run_key(
            "learning:write:feeaeda7b6ac6c2a",
            ("route-nav-run-2", "strategy-route-nav-adoption-v1", "route-v4", "2026-12-25T00:00:00.000Z"),
            verify_table="strategy_route_calibration_head_v1",
            record_key=False,
        )
        self._run_guard(
            "learning:read:b409dc64288d7c85",
            pass_params=(
                "route-nav-run-2", "route-nav-run-2", "strategy-route-nav-adoption-v1",
                "route-v4", None, "2026-12-25T00:00:00.000Z", "{\"nav\":2}",
            ),
            fail_params=(
                "route-nav-run-2", "wrong-run", "strategy-route-nav-adoption-v1",
                "route-v4", None, "2026-12-25T00:00:00.000Z", "{\"nav\":2}",
            ),
        )

    def test_04_opb_nav_retirement_and_publication(self) -> None:
        # F4: LIVE_EV_STATE_SQL returns nested JSON array `[[[...]],[[...]]]` in real Cloudflare D1 / Miniflare!
        # (Python sqlite3 3.55 strips JSON subtype across bare scalar subquery, unlike Miniflare D1.)
        self.executed_keys.add("learning:read:01b804829b767856")
        _, p_live_rows, _ = self.runner._run_pg(CATALOG["learning:read:01b804829b767856"].pg_sql, ())
        pg_live_token = p_live_rows[0][0]
        parsed_live = json.loads(pg_live_token)
        self.assertIsInstance(parsed_live, list)
        self.assertEqual(len(parsed_live), 2)
        self.assertIsInstance(parsed_live[0], list, "F4: inner owner_state MUST be nested JSON array, not string")
        self.assertIsInstance(parsed_live[1], list, "F4: inner pointers MUST be nested JSON array, not string")
        # Compare against SQLite with explicit json(...) wrapping inner subqueries (exact Miniflare D1 semantics!)
        d1_live_sql = CATALOG["learning:read:01b804829b767856"].d1_sql
        d1_miniflare_equiv = d1_live_sql.replace(
            "(SELECT json_group_array(",
            "json((SELECT json_group_array(",
        ).replace("ORDER BY owner)),", "ORDER BY owner))),").replace(
            "ORDER BY p.model_name))\n) AS token", "ORDER BY p.model_name)))\n) AS token"
        )
        _, s_live_miniflare_rows, _ = self.runner._run_sqlite(d1_miniflare_equiv, ())
        self.assertEqual(pg_live_token, s_live_miniflare_rows[0][0])

        # F1 #2: opbNavPublication.ts:48, 176, 269 `db.prepare(EV_FENCE)` reusing OPB_NAV_SERVING_EV_FENCE_PG_SQL
        self._run_key("variant:opb_nav_publication.serving_ev_fence")
        _, s_fence_rows, _ = self.runner._run_sqlite(VARIANTS["variant:opb_nav_publication.serving_ev_fence"].d1_sql, ())
        _, p_fence_rows, _ = self.runner._run_pg(VARIANTS["variant:opb_nav_publication.serving_ev_fence"].pg_sql, ())
        self.assertEqual(s_fence_rows[0][0], p_fence_rows[0][0])

        # F1 #1: opbNavPublication.ts:203 batch guard `opb_nav_ev_context_changed`
        self._run_guard(
            "learning:read:9c1b0438432adff7",
            pass_params=(s_fence_rows[0][0],),
            pass_pg_params=(p_fence_rows[0][0],),
            fail_params=("stale-ev-fence-token",),
        )

        self._run_key("learning:read:bed5338bfbf57cbd", ("opb_arm_prior", "opb_arm_prior:v1"), ordered=False)
        self._run_key("learning:read:4e2c3286b1fce45d", ("opb_arm_prior", "opb_arm_prior:v1"))
        self._run_key("learning:read:556785d3a2a557fd", ("opb_arm_prior", "opb_arm_prior:v1", "opb-nav:chk1:dec1"))
        self._run_key("learning:read:da52b95fb1522909", ("opb_arm_prior:v1",))
        self._run_key("learning:read:081280542468ad08", ("opb-nav:chk1:dec1",))
        self._run_key("learning:read:f399e229aca4db5a", ("opb_arm_prior",))
        self._run_key("learning:read:40fa792bf2bb1385", ("opb-nav:chk1:dec1",))
        self._run_guard(
            "learning:read:5ec72f3e99205420",
            pass_params=("opb-nav:chk1:dec1", self.fx["opb_ev"], "2026-12-12 00:00:00", None),
            fail_params=("opb-nav:chk1:dec1", self.fx["opb_ev"], "2026-12-12 00:00:00", "2026-12-13 00:00:00"),
        )
        _, s_live_raw_rows, _ = self.runner._run_sqlite(d1_live_sql, ())
        self._run_guard(
            "learning:read:9a77aadcb4dfd279",
            pass_params=(
                "opb_arm_prior", "opb_arm_prior:v1", self.fx["opb_ev"], _h64("3"),
                s_fence_rows[0][0], s_live_raw_rows[0][0],
                "ens-1", "coh-1", _h64("d"), _h64("e"),
            ),
            pass_pg_params=(
                "opb_arm_prior", "opb_arm_prior:v1", self.fx["opb_ev"], _h64("3"),
                p_fence_rows[0][0], pg_live_token,
                "ens-1", "coh-1", _h64("d"), _h64("e"),
            ),
            fail_params=(
                "opb_arm_prior", "opb_arm_prior:v1", self.fx["opb_ev"], _h64("3"),
                "bad-fence", "bad-state",
                "ens-1", "coh-1", _h64("d"), _h64("e"),
            ),
        )

        # opbNavPublication reads + guard
        self._run_key("learning:read:0c1fb580d1ce62fb")
        self._run_key("learning:read:cd5020e4f2385a2f", ("opb_arm_prior:v2", _h64("4")))
        self._run_key("learning:read:b3c65002c4b9f4a4", ("opb_arm_prior",))
        self._run_key("learning:read:ac0361a38bcb0350", ("opb_arm_prior",))
        self._run_key("learning:read:e5f59cc560808edc", ("opb_arm_prior",))
        self._run_key("learning:read:9b430c38545d2825", ("opb_arm_prior",))
        self._run_key(
            "learning:read:ca65675e261a3618",
            ("2026-12-18T00:00:00.000Z", "2026-12-25T00:00:00.000Z", None, None, None, ""),
        )
        self._run_key(
            "learning:read:ca65675e261a3618",
            (
                "2026-12-18T00:00:00.000Z", "2026-12-25T00:00:00.000Z",
                "2026-12-20T10:00:00.000Z", "2026-12-20T10:00:00.000Z", "2026-12-20T10:00:00.000Z", "snap-ctx-3",
            ),
            record_key=False,
        )
        self._run_guard(
            "learning:read:6becffc4bc2b18b5",
            pass_params=(
                "opb_arm_prior:v2", _h64("4"), "shadowing", "v2", "opb_arm_prior",
                "opb_arm_prior_refresh", "2026-12-20", "opb_arm_prior_refresh:2026-12-20:l4_alpha_ev",
                "{\"schema_version\":\"opb-arm-prior-artifact-v3\"}", "{}",
            ),
            fail_params=(
                "opb_arm_prior:v2", _h64("4"), "production", "v2", "opb_arm_prior",
                "opb_arm_prior_refresh", "2026-12-20", "opb_arm_prior_refresh:2026-12-20:l4_alpha_ev",
                "{\"schema_version\":\"opb-arm-prior-artifact-v3\"}", "{}",
            ),
        )

        # opbNavPublication full-row writes (distinct promotion_reason vs promotion_evidence_json -> catches F2 #6!)
        self._run_key(
            "learning:write:bf0bf29f1775e13d",
            ("opb_arm_prior", "opb_arm_prior:v2"),
            verify_table="model_artifact_registry",
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:d4556e994e6deaea",
            ("opb-nav-pointer-adoption-v1", "opb_arm_prior:v2"),
            verify_table="model_artifact_registry",
            clock_columns=("updated_at",),
        )
        # (a) Conflict update on existing opb_arm_prior pointer (distinct promotion_reason & evidence JSON!)
        self._run_key(
            "learning:write:cf66edf648382413",
            (
                "opb_arm_prior", "v2", "opb_arm_prior:v2", "v1", "opb_arm_prior:v1",
                "opb-nav-pointer-adoption-v1", "{\"distinct_evidence\":\"opb_v2_update\"}",
            ),
            verify_table="model_champion_pointers",
            clock_columns=("promoted_at", "updated_at"),
        )
        # (b) Insert new model_name pointer (non-conflict insert branch)
        self._run_key(
            "learning:write:cf66edf648382413",
            (
                "opb_arm_prior_shadow_test", "v1", "opb_arm_prior:v1", None, None,
                "opb-nav-pointer-adoption-v1", "{\"distinct_evidence\":\"opb_insert_new\"}",
            ),
            verify_table="model_champion_pointers",
            clock_columns=("promoted_at", "updated_at"),
            record_key=False,
        )
        self.scon.execute("DELETE FROM model_champion_pointers WHERE model_name='opb_arm_prior_shadow_test'")
        self.scon.commit()
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM learning.model_champion_pointers WHERE model_name='opb_arm_prior_shadow_test'")
        self.pg_conn.commit()

        self._run_key(
            "learning:write:f879a6f9e6da6102",
            ("opb_arm_prior",),
            verify_table="model_champion_history",
            clock_columns=("retired_at",),
        )
        self._run_key(
            "learning:write:455d56206e40aae7",
            ("opb-nav:chk2:dec2", "opb_arm_prior", "v2", "opb_arm_prior:v2", "{\"ev\":\"pub_v2\"}"),
            verify_table="model_champion_history",
            clock_columns=("effective_at", "created_at"),
        )

        # opbNavRetirement full-row writes (retire v2)
        self._run_key(
            "learning:write:33189a147677baf6",
            ("2026-12-25T05:00:00.000Z", "opb_arm_prior"),
            verify_table="model_champion_history",
        )
        self._run_key(
            "learning:write:06d9f33a88db29ce",
            (
                "opb-nav-retirement:chk2:pub2", "opb_arm_prior", "v2", "opb_arm_prior:v2",
                "2026-12-25T05:00:00.000Z", "2026-12-25T05:00:00.000Z", "{\"retired\":true}",
            ),
            verify_table="model_champion_history",
            clock_columns=("created_at",),
        )
        self._run_key(
            "learning:write:2a940e9780cd0681",
            ("opb-nav-context-retirement-v1", "opb_arm_prior:v2"),
            verify_table="model_artifact_registry",
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:9ae6af3b1875933c",
            ("opb_arm_prior", "opb_arm_prior:v2"),
            verify_table="model_champion_pointers",
        )

    def test_05_expected_return_pointer_semantic_guard(self) -> None:
        self._run_key("learning:read:5a5efe782e04fe84", ("l4_alpha_ev", 2, 1, 1))
        self._run_key(
            "variant:expected_return.interval_next_page",
            ("l4_alpha_ev", "2026-12-01 00:00:00", "2026-12-01 00:00:00", "ev-l4-0", 2, 1, 1),
        )
        self._run_key("learning:read:6ed0949032591381", ("l4_alpha_ev", "allocator_ev_fusion"))
        self._run_key(
            "learning:read:deb43cdc3c2113b0",
            ("l4_alpha_ev:v1:" + _h64("1"), "allocator_ev_fusion:v1:" + _h64("2")),
        )
        self._run_key(
            "learning:read:a3a5f77949028bcc",
            ("l4_alpha_ev:v1:" + _h64("1"), "allocator_ev_fusion:v1:" + _h64("2")),
        )
        self._run_key(
            "learning:read:abfd71467f883666",
            ("l4_alpha_ev", "v1", "l4_alpha_ev:v1:" + _h64("1"), "l4_alpha_ev", "v0", "l4_alpha_ev:v0:" + _h64("0")),
        )

    def test_06_strategy_atomic_nav_receipt_and_adoption(self) -> None:
        _seed_both(
            self.scon, self.pg_conn, "strategy_replacement_authority_v1",
            ("singleton_id", "owner", "effective_at", "reason"),
            ((1, "original_paired_daily_nav", "2026-12-20 00:00:00", "paper_nav_governance_cutover"),),
        )
        self._run_key("learning:read:331fa71627c02375")
        self._run_key("learning:read:aca7645d48d48b6d")
        self._run_guard("learning:read:cf374bdedc69b84d", fail_params=())
        self._run_key("learning:read:505c8a585fe1f664", ("firewall-v1", _h64("b")))
        self._run_key("learning:read:f4266b8b5ca3ab95", (_h64("1"), ""))

        # strategyAtomicNavAdoption reads + ALL F1 #3/#4/#5 guards + full-row writes
        self._run_key("learning:read:3a056d230dafa422")
        self._run_key("learning:read:f27d995c2bdecf9e", ("firewall-v1", "2026-12-22"))
        self._run_key("learning:read:baed01eaf7b6a6db", (_h64("c"),))
        self._run_guard("learning:read:34f64b1a73c6733f", pass_params=(2,), fail_params=(5,))
        # F1 #3a: rowGuard on strategy_spec_registry (all TEXT)
        self._run_guard(
            "learning:read:771588db16be5ac5",
            pass_params=("strat_inc", "v1", "Incumbent"),
            fail_params=("strat_inc", "v1", "Tampered"),
        )
        # F1 #3b: rowGuard on strategy_production_policy_history_v1 (INTEGER/BIGINT version + NULL base_weight_run_id!)
        self._run_guard(
            "variant:strategy_atomic_nav.row_guard_policy_history",
            pass_params=("firewall-v1", "2026-12-18", 1, None, _h64("a")),
            fail_params=("firewall-v1", "2026-12-18", 99, None, _h64("a")),
        )
        self._run_guard(
            "variant:strategy_atomic_nav.row_guard_policy_history",
            pass_params=("firewall-v1", "2026-12-20", 2, "run-1", _h64("b")),
            fail_params=("firewall-v1", "2026-12-20", 2, None, _h64("b")),
            record_key=False,
        )
        # F1 #4 & #5: latest policy checksum guards (lines 111 & 127)
        self._run_guard(
            "learning:read:88b4d9f169a0d5f9",
            pass_params=("firewall-v1", "2026-12-22", _h64("b")),
            fail_params=("firewall-v1", "2026-12-22", _h64("a")),
        )
        self._run_guard(
            "learning:read:971d97627a7a1e73",
            pass_params=("firewall-v1", "2026-12-22", _h64("b")),
            fail_params=("firewall-v1", "2026-12-22", _h64("0")),
        )
        self._run_key(
            "learning:write:a282395bfd5e9b35",
            ("strat_cand", "v2"),
            verify_table="strategy_spec_registry",
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:d4bc219441e1552b",
            ("strat_inc", "v1"),
            verify_table="strategy_spec_registry",
            clock_columns=("updated_at",),
        )
        self._run_guard(
            "learning:read:2ecf74105cb02889",
            pass_params=("strat_cand", "v2", "strat_inc", "v1", 1),
            fail_params=("strat_cand", "v2", "strat_inc", "v1", 99),
        )
        self._run_key(
            "learning:write:6e8f6a568b79a270",
            (_h64("f"), "atomic_strategy:" + _h64("f"), _h64("1"), _h64("b"), "2026-12-25", "{\"ok\":1}", _h64("2")),
            verify_table="strategy_atomic_nav_adoptions_v1",
            clock_columns=("created_at",),
        )

    def test_07_active8_nav_baseline_and_ev_nav_config_transition(self) -> None:
        self._run_key(
            "learning:read:c4d8dbf7784ede1a",
            ("LightGBM:v1:oof_full_fit_release", "LightGBM:v2:oof_full_fit_release"),
            ordered=False,
        )
        self._run_key("learning:read:f66378b36cdf9f2a", ("l4_alpha_ev", "LightGBM"), ordered=False)
        self._run_key("learning:read:bcf8fe60f7070973", ("ens-1",))
        self._run_key("learning:read:ca2f9a71003a03e0")
        self._run_key("learning:read:7db1c4c90035ac0e", ("l4_alpha_ev", "LightGBM"), ordered=False)
        self._run_key("learning:read:019d6bfe0cf2929c")

        self._run_key("learning:read:a805d80f3cf949f3", ("l4_alpha_ev",))
        self._run_key("learning:read:b527e8d0ab92a95d", ("l4_alpha_ev:v1:" + _h64("1"),))
        self._run_key("learning:read:a9acfb9ca7842258", ("l4_alpha_ev:v1:" + _h64("1"),))
        self._run_key("learning:read:9e995ce29ac2e009", ("l4_alpha_ev",))
        self._run_key("learning:read:3215a09e172a3efa", ("l4_alpha_ev",))

    def test_08_model_artifact_registry_full_row_and_conflicts(self) -> None:
        # [01] mutable upsert: (a) insert new + (b) conflict update changing checksum/state/evidence (catches F2 #5!)
        rec_params_v1 = (
            "TabM:v1:oof_full_fit_release", "TabM", "v1", "oof_full_fit_release", "shadowing",
            "universal/tabm/v1.pt", "universal/tabm/m1.json", "tr-a8-2", "manifest/m1.json", "snap-1",
            "base-v0", "cmp-v0", "fc-v4", _h64("9"), "2026-12-22", 1, "passed", "PASS", "[\"g0\"]",
            "{\"ev\":\"v1\"}", "not_started", "{\"live\":\"v1\"}", "not_evaluated", "not_required", None,
        )
        self._run_key(
            "learning:write:156c81c2d5ea1841",
            rec_params_v1,
            verify_table="model_artifact_registry",
            clock_columns=("created_at", "updated_at"),
        )
        rec_params_v2 = (
            "TabM:v1:oof_full_fit_release", "TabM", "v1", "oof_full_fit_release", "shadowing",
            "universal/tabm/v1b.pt", "universal/tabm/m1b.json", "tr-a8-2b", "manifest/m1b.json", "snap-2",
            "base-v1", "cmp-v1", "fc-v5", _h64("e"), "2026-12-23", 1, "passed", "PASS", "[]",
            "{\"ev\":\"v2_updated\"}", "evaluating", "{\"live\":\"v2\"}", "pending", "pending", None,
        )
        self._run_key(
            "learning:write:156c81c2d5ea1841",
            rec_params_v2,
            verify_table="model_artifact_registry",
            clock_columns=("created_at", "updated_at"),
            record_key=False,
        )
        # Immutable upsert: (a) insert new + (b) duplicate conflict DO NOTHING
        imm_new_params = (
            "TabM:v2:immutable_test", "TabM", "v2", "oof_full_fit_release", "shadowing",
            "universal/tabm/v2.pt", "universal/tabm/m2.json", "tr-a8-2", None, None, None, None,
            "fc-v4", _h64("a"), "2026-12-22", 1, "passed", "PASS", "[]", "{}", "not_started", "{}",
            "not_evaluated", "not_required", "2026-12-23 12:00:00",
        )
        self._run_key(
            "variant:model_artifact_registry.upsert_immutable",
            imm_new_params,
            verify_table="model_artifact_registry",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_key(
            "variant:model_artifact_registry.upsert_immutable",
            rec_params_v1,  # existing artifact_id -> ON CONFLICT(artifact_id) DO NOTHING (rowcount=0!)
            verify_table="model_artifact_registry",
            clock_columns=("created_at", "updated_at"),
            record_key=False,
        )
        self._run_key("learning:read:6c035e1ab8540918", ("TabM:v1:oof_full_fit_release",))

        # [03]..[05] reads + secondary unfiltered variants
        self._run_key("learning:read:b5e00bd52e13cd7f", ("LightGBM", "shadowing", 10))
        self._run_key("variant:model_artifact_registry.list_artifact_registry_all", (20,))
        self._run_key("learning:read:01184e299e05f20a", ("LightGBM:v1:oof_full_fit_release", "LightGBM:v2:oof_full_fit_release"))
        self._run_key("learning:read:159ee222d4a1d856", ("LightGBM",))
        self._run_key("variant:model_artifact_registry.list_champion_pointers_all")

        # [06]..[10] run_promotion_controller full-row writes
        self._run_key(
            "learning:write:3cc802327a92bf80",
            ("approved", "v1", "approved", "approved", "{\"ok\":1}", "TabM:v1:oof_full_fit_release"),
            verify_table="model_artifact_registry",
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:bfde682e0d0d2e49",
            ("LightGBM", "LightGBM:v2:oof_full_fit_release"),
            verify_table="model_artifact_registry",
            clock_columns=("updated_at",),
        )
        # Pointer upsert: (a) insert new + (b) conflict update
        self._run_key(
            "learning:write:0585e539ca473427",
            ("TabM", "v1", "TabM:v1:oof_full_fit_release", None, None, "promo_reason_1", "{\"ev\":\"tabm1\"}"),
            verify_table="model_champion_pointers",
            clock_columns=("promoted_at", "updated_at"),
        )
        self._run_key(
            "learning:write:0585e539ca473427",
            ("TabM", "v2", "TabM:v2:immutable_test", "v1", "TabM:v1:oof_full_fit_release", "promo_reason_2", "{\"ev\":\"tabm2\"}"),
            verify_table="model_champion_pointers",
            clock_columns=("promoted_at", "updated_at"),
            record_key=False,
        )
        self._run_key(
            "learning:write:e3eb4ffbd7eb15e2",
            ("2026-12-24 00:00:00", "LightGBM"),
            verify_table="model_champion_history",
        )
        # F2 #7: MODEL_CHAMPION_HISTORY_INSERT_IGNORE_PG_SQL — (a) insert new + (b) duplicate (model_name, version, effective_at) DO NOTHING!
        self._run_key(
            "learning:write:ccb86a21b416f0d0",
            ("ev-tabm-1", "TabM", "v1", "TabM:v1:oof_full_fit_release", "2026-12-24 00:00:00", "{\"h\":1}"),
            verify_table="model_champion_history",
            clock_columns=("created_at",),
        )
        self._run_key(
            "learning:write:ccb86a21b416f0d0",
            ("ev-tabm-1-alt", "TabM", "v1", "TabM:v1:oof_full_fit_release", "2026-12-24 00:00:00", "{\"h\":\"dup_uniq\"}"),
            verify_table="model_champion_history",
            clock_columns=("created_at",),
            record_key=False,
        )

        # [11]..[15] ensemble reads
        self._run_key("learning:read:5c2ce46d23b46ac6", ("tr-a8-1",))
        self._run_key("learning:read:c9e0674d0c1da5bb")
        self._run_key("learning:read:bb8773b8109bc512")
        self._run_key("learning:read:fca6ef4ec722ed73")
        self._run_key("learning:read:d0351a5712c1834c", ("ens-2", _h64("8"), "tr-a8-2"))

        # [16]..[25] active8 bundle promotion full-row writes + readbacks
        bundle_ev = json.dumps({"schema_version": "bundle-v1", "run": "tr-a8-2"})
        promoted_at = "2026-12-25T06:00:00Z"
        self._run_key(
            "learning:write:54090af3fdac9685",
            ("LightGBM", "LightGBM:v2:oof_full_fit_release"),
            verify_table="model_artifact_registry",
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:0b9ff0f56cc1baad",
            ("LightGBM:v2:oof_full_fit_release", "tr-a8-2"),
            verify_table="model_artifact_registry",
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:0b9ff0f56cc1baad",
            ("XGBoost:v2:oof_full_fit_release", "tr-a8-2"),
            verify_table="model_artifact_registry",
            clock_columns=("updated_at",),
            record_key=False,
        )
        self._run_key(
            "learning:write:03d71fd5173703d0",
            ("LightGBM", "v2", "LightGBM:v2:oof_full_fit_release", "v1", "LightGBM:v1:oof_full_fit_release", "bundle_anchor", bundle_ev),
            verify_table="model_champion_pointers",
            clock_columns=("promoted_at", "updated_at"),
        )
        self._run_key(
            "variant:model_artifact_registry.bundle_pointer_ref",
            ("XGBoost", "v2", "XGBoost:v2:oof_full_fit_release", None, None, "bundle_ref", "LightGBM"),
            verify_table="model_champion_pointers",
            clock_columns=("promoted_at", "updated_at"),
        )
        # Conflict update on XGBoost bundle_pointer_ref
        self._run_key(
            "variant:model_artifact_registry.bundle_pointer_ref",
            ("XGBoost", "v2", "XGBoost:v2:oof_full_fit_release", "v1", "XGBoost:v1:prior", "bundle_ref_upd", "LightGBM"),
            verify_table="model_champion_pointers",
            clock_columns=("promoted_at", "updated_at"),
            record_key=False,
        )
        self._run_key(
            "learning:write:9c212ce2c0699e7f",
            (promoted_at, "LightGBM"),
            verify_table="model_champion_history",
        )
        self._run_key(
            "learning:write:c8a68c7aa6fdf4c5",
            ("ev-bundle-lgb", "LightGBM", "v2", "LightGBM:v2:oof_full_fit_release", promoted_at, "LightGBM"),
            verify_table="model_champion_history",
            clock_columns=("created_at",),
        )
        self._run_key(
            "learning:write:c8a68c7aa6fdf4c5",
            ("ev-bundle-xgb", "XGBoost", "v2", "XGBoost:v2:oof_full_fit_release", promoted_at, "LightGBM"),
            verify_table="model_champion_history",
            clock_columns=("created_at",),
            record_key=False,
        )
        self._run_key(
            "learning:write:7e4dfdda25cd6a55",
            ("ens-2",),
            verify_table="active8_ensemble_artifacts_v1",
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:8b730ded3149c9ab",
            ("ens-2", "tr-a8-2"),
            verify_table="active8_ensemble_artifacts_v1",
            clock_columns=("updated_at",),
        )
        # Ensemble pointer ref: (a) conflict update + (b) insert new when absent
        self._run_key(
            "learning:write:5f467f0b80836f2c",
            ("ens-2", "coh-2", _h64("8"), _h64("9"), "bundle_ens_upd", "LightGBM"),
            verify_table="active8_ensemble_pointer_v1",
            clock_columns=("promoted_at",),
        )
        self.scon.execute("DELETE FROM active8_ensemble_pointer_v1")
        self.scon.commit()
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM learning.active8_ensemble_pointer_v1")
        self.pg_conn.commit()
        self._run_key(
            "learning:write:5f467f0b80836f2c",
            ("ens-2", "coh-2", _h64("8"), _h64("9"), "bundle_ens_ins", "LightGBM"),
            verify_table="active8_ensemble_pointer_v1",
            clock_columns=("promoted_at",),
            record_key=False,
        )
        self._run_key("learning:read:4ab02a23c11bd174", (promoted_at, "LightGBM", "XGBoost"), ordered=False)
        self._run_key("learning:read:0f692a491040ed10")

        # [26]..[29] precheck_active8_ensemble_bundle_promotion reads
        self._run_key("learning:read:24f0bad211332ba7")
        self._run_key("learning:read:5d0a8cbd6829f661", ("ens-2",))
        self._run_key("learning:read:c052cdcf806e84ca", ("LightGBM", "XGBoost"), ordered=False)
        self._run_key(
            "learning:read:dca8bdd0b00f7db4",
            ("LightGBM:v2:oof_full_fit_release", "XGBoost:v2:oof_full_fit_release"),
            ordered=False,
        )
        # [30]..[31] reinstate=True: the state guard decides, so run a matching and a non-matching row
        for record, params in (
            (True, ("LightGBM:v2:oof_full_fit_release", "tr-a8-2")),
            (False, ("TabM:v2:immutable_test", "tr-a8-2")),
        ):
            self._run_key(
                "learning:write:0612d80e6e927126",
                params,
                verify_table="model_artifact_registry",
                clock_columns=("updated_at",),
                record_key=record,
            )
        for record, params in ((True, ("ens-1", "tr-a8-1")), (False, ("ens-2", "tr-a8-2"))):
            self._run_key(
                "learning:write:26dbdee01bf7f992",
                params,
                verify_table="active8_ensemble_artifacts_v1",
                clock_columns=("updated_at",),
                record_key=record,
            )
        # Leave one production ensemble, as before the reinstate cases.
        self._run_key(
            "learning:write:7e4dfdda25cd6a55",
            ("ens-2",),
            verify_table="active8_ensemble_artifacts_v1",
            clock_columns=("updated_at",),
            record_key=False,
        )

        # r33_switch.py
        self._run_key("learning:read:445a9c8013323407")
        self._run_key("learning:read:c304b44a97926648", ("ens-1",))
        self._run_key("learning:read:3fa62a1a6d995454")
        self._run_key("learning:read:f517af6ba2b9e143", ("tr-a8-2",))
        _seed_both(
            self.scon, self.pg_conn, "active8_ensemble_artifacts_v1",
            (
                "artifact_id", "cohort_id", "training_run_id", "knowledge_cutoff_date",
                "schema_version", "payload_json", "payload_checksum", "base_artifact_set_checksum",
                "validation_decision", "validation_json", "archive_uri", "state", "production_effect",
                "created_at", "updated_at",
            ),
            (("ens-unwind", "coh-3", "tr-a8-3", "2026-12-23", "active8-oof-ensemble-serving-artifact-v1", "{}", _h64("6"), _h64("7"), "PASS", "{}", "gs://b/ens3.json", "candidate", 0, "2026-12-23 00:00:00", "2026-12-23 00:00:00"),),
        )
        self._run_key("learning:read:fb4615e87d9ab5f6", ("ens-unwind",))
        # The candidate row goes; an archived row with the same call stays.
        for record, artifact_id in ((True, "ens-unwind"), (False, "ens-1")):
            self._run_key(
                "learning:write:18e8f942a038ecd0",
                (artifact_id,),
                verify_table="active8_ensemble_artifacts_v1",
                clock_columns=("updated_at",),
                record_key=record,
            )

    def test_09_paired_nav_sequential_state_f3_and_population(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        # 5 system_meta schema checks in paired_nav_sequential_state.py
        self._run_key(
            "system_meta:read:5c4df9e429216c54",
            ("paired_nav_nominations_v1", "paired_nav_assessment_reservations_v1"),
            ordered=False,
        )
        spec_cols = CATALOG["system_meta:read:8efcdc0f6a727a35"]
        self.executed_keys.add(spec_cols.statement_key)
        s_cols_d1, s_rows_d1, _ = self.runner._run_sqlite(spec_cols.d1_sql, ())
        _, p_rows_pg, _ = self.runner._run_pg(spec_cols.pg_sql, ("paired_nav_nominations_v1",))
        self.assertEqual([r[s_cols_d1.index("name")] for r in s_rows_d1], [r[0] for r in p_rows_pg])

        spec_idx_list = CATALOG["system_meta:read:dd4af0553a364992"]
        spec_idx_info = CATALOG["system_meta:read:9d37c1470cb57d04"]
        self.executed_keys.add(spec_idx_list.statement_key)
        self.executed_keys.add(spec_idx_info.statement_key)
        s_il_cols, s_il_rows, _ = self.runner._run_sqlite(spec_idx_list.d1_sql, ())
        _, p_il_rows, _ = self.runner._run_pg(spec_idx_list.pg_sql, ("paired_nav_nominations_v1",))
        s_unique_tuples = set()
        for r in s_il_rows:
            if r[s_il_cols.index("unique")]:
                idx_name = r[s_il_cols.index("name")]
                ii_cols, ii_rows, _ = self.runner._run_sqlite(f"PRAGMA index_info({idx_name})", ())
                s_unique_tuples.add(tuple(x[ii_cols.index("name")] for x in ii_rows))
        p_unique_tuples = set()
        for idx_name, is_uniq in p_il_rows:
            if is_uniq:
                _, pi_rows, _ = self.runner._run_pg(spec_idx_info.pg_sql, (idx_name,))
                p_unique_tuples.add(tuple(x[0] for x in pi_rows))
        self.assertEqual(s_unique_tuples, p_unique_tuples)

        # F3: structured trigger facts + directly calling `validate_assessment_schema(..., engine='pg')` on BOTH tables!
        spec_trigs = CATALOG["system_meta:read:5ff25474fa5146fc"]
        self.executed_keys.add(spec_trigs.statement_key)
        for tbl_name, expected_reason in (
            ("paired_nav_nominations_v1", "nav_nomination_immutable"),
            ("paired_nav_assessment_reservations_v1", "nav_assessment_immutable"),
        ):
            _, s_trigs, _ = self.runner._run_sqlite(spec_trigs.d1_sql, (tbl_name,))
            p_cols, p_trigs, _ = self.runner._run_pg(spec_trigs.pg_sql, (tbl_name,))
            self.assertEqual(p_cols, ["name", "table_name", "timing", "event", "raise_reason", "has_ignore_guard", "always_fires"])
            self.assertEqual({r[0] for r in s_trigs}, {r[0] for r in p_trigs})
            for row in p_trigs:
                self.assertEqual(row[1], tbl_name)
                self.assertEqual(row[2], "BEFORE")
                self.assertEqual(row[4], expected_reason)
                self.assertEqual(row[6], 1)

        def pg_dict_query(sql: str, params: list[Any]) -> list[dict[str, Any]]:
            with psycopg.RawCursor(self.pg_conn) as cur:
                cur.execute(sql, tuple(params) if params else None)
                cols = [d.name for d in cur.description] if cur.description else []
                return [dict(zip(cols, r)) for r in cur.fetchall()]

        # Positive F3 check: BOTH tables pass validate_assessment_schema(..., engine='pg')!
        pnss.validate_assessment_schema(pg_dict_query, engine="pg")

        # Negative F3 check: dropping ANY ONE of the 6 triggers MUST fail validate_assessment_schema RED!
        for tbl_name, trig_name, err_suffix in (
            ("paired_nav_nominations_v1", "nav_nomination_no_update_v1", "nav_nomination_update"),
            ("paired_nav_nominations_v1", "nav_nomination_no_delete_v1", "nav_nomination_delete"),
            ("paired_nav_nominations_v1", "nav_nomination_no_replace_v1", "nav_nomination_replace"),
            ("paired_nav_assessment_reservations_v1", "nav_assessment_no_update_v1", "nav_assessment_update"),
            ("paired_nav_assessment_reservations_v1", "nav_assessment_no_delete_v1", "nav_assessment_delete"),
            ("paired_nav_assessment_reservations_v1", "nav_assessment_no_replace_v1", "nav_assessment_replace"),
        ):
            with self.pg_conn.cursor() as cur:
                cur.execute("SAVEPOINT sp_f3_drop")
                cur.execute(f'DROP TRIGGER "{trig_name}" ON learning."{tbl_name}"')
            with self.assertRaises(RuntimeError) as ctx:
                pnss.validate_assessment_schema(pg_dict_query, engine="pg")
            self.assertIn(f"paired_nav_assessment_immutability_missing:{err_suffix}", str(ctx.exception))
            with self.pg_conn.cursor() as cur:
                cur.execute("ROLLBACK TO SAVEPOINT sp_f3_drop")
                cur.execute("SELECT pg_get_triggerdef(oid) FROM pg_trigger WHERE tgname = %s", (trig_name,))
                trig_ddl = cur.fetchone()[0]
            # A trigger that still exists but does not fire (or not per row) must be RED as well.
            tbl, drop = f'learning."{tbl_name}"', f'DROP TRIGGER "{trig_name}" ON learning."{tbl_name}"'
            for label, stmts in (
                ("disabled", (f"ALTER TABLE {tbl} DISABLE TRIGGER {trig_name}",)),
                ("replica_only", (f"ALTER TABLE {tbl} ENABLE REPLICA TRIGGER {trig_name}",)),
                ("per_statement", (drop, trig_ddl.replace("FOR EACH ROW", "FOR EACH STATEMENT"))),
                ("when_false", (drop, trig_ddl.replace(" EXECUTE", " WHEN (false) EXECUTE"))),
            ):
                with self.subTest(trigger=trig_name, mutation=label):
                    with self.pg_conn.cursor() as cur:
                        for stmt in stmts:
                            cur.execute(stmt)
                    with self.assertRaises(RuntimeError):
                        pnss.validate_assessment_schema(pg_dict_query, engine="pg")
                    with self.pg_conn.cursor() as cur:
                        cur.execute("ROLLBACK TO SAVEPOINT sp_f3_drop")
            with self.pg_conn.cursor() as cur:
                cur.execute("RELEASE SAVEPOINT sp_f3_drop")
        self.pg_conn.commit()

        # 9 learning statements in paired_nav_sequential_state.py (full-row + conflict cases!)
        self._run_key("learning:read:6e58c111ea78b3c4", ("pair-1", _h64("1")))
        self._run_key("learning:read:c715785b4ff5df4a", ("pair-1",))
        self._run_key("learning:read:0c53f23baed1076a", ("fam-1",))
        # (a) Insert new nomination
        self._run_key(
            "learning:write:01d496080c307a7e",
            ("pair-2", _h64("2"), "fam-1", 2, "2026-12-20", "snap-ctx-2", "{\"p\":2}", _h64("b"), "fam-1", 1, "pair-2", _h64("2")),
            verify_table="paired_nav_nominations_v1",
        )
        # (b) Guard blocked (stale expected family_ordinal=1 when max is now 2) -> rowcount=0
        self._run_key(
            "learning:write:01d496080c307a7e",
            ("pair-3", _h64("3"), "fam-1", 2, "2026-12-20", "snap-ctx-2", "{\"p\":3}", _h64("c"), "fam-1", 1, "pair-3", _h64("3")),
            verify_table="paired_nav_nominations_v1",
            record_key=False,
        )
        # (c) Duplicate identical row hitting trigger/DO NOTHING (pass non-matching NOT EXISTS keys so INSERT executes!)
        self._run_key(
            "learning:write:01d496080c307a7e",
            ("pair-2", _h64("2"), "fam-1", 2, "2026-12-20", "snap-ctx-2", "{\"p\":2}", _h64("b"), "fam-1", 2, "pair-none", _h64("0")),
            verify_table="paired_nav_nominations_v1",
            record_key=False,
        )
        # (d) Directly exercise PG `ON CONFLICT DO NOTHING` (M8 live proof): in a rolled-back savepoint
        # with the BEFORE INSERT trigger bypassed (simulating 2 concurrent PG txns both passing BEFORE INSERT),
        # `ON CONFLICT DO NOTHING` MUST absorb the unique index collision with rowcount=0 instead of UniqueViolation!
        with self.pg_conn.cursor() as cur:
            cur.execute("SAVEPOINT sp_m8_nom_conflict")
            cur.execute('ALTER TABLE learning.paired_nav_nominations_v1 DISABLE TRIGGER "nav_nomination_no_replace_v1"')
        try:
            with psycopg.RawCursor(self.pg_conn) as cur:
                cur.execute(
                    CATALOG["learning:write:01d496080c307a7e"].pg_sql,
                    ("pair-2", _h64("2"), "fam-1", 2, "2026-12-20", "snap-ctx-2", "{\"p\":2}", _h64("b"), "fam-1", 2, "pair-none", _h64("0")),
                )
                self.assertEqual(cur.rowcount, 0)
        finally:
            with self.pg_conn.cursor() as cur:
                cur.execute("ROLLBACK TO SAVEPOINT sp_m8_nom_conflict")
                cur.execute("RELEASE SAVEPOINT sp_m8_nom_conflict")
            self.pg_conn.commit()
        self._run_key("learning:read:f42fd0f0909afa9c", ("pair-2", _h64("2")))
        self._run_key("learning:read:d3bea4a0776d8a98", ("",))
        self._run_key("learning:read:f7a81fc9944932e7", ("", "", ""))
        # (a) Insert new reservation
        self._run_key(
            "learning:write:1bc8b752a2ba747a",
            ("pair-1", "2026-12-20", 2, _h64("b"), "{\"look\":2}", _h64("c"), "pair-1", _h64("b")),
            verify_table="paired_nav_assessment_reservations_v1",
        )
        # (b) Guard blocked (stale previous checksum) -> rowcount=0
        self._run_key(
            "learning:write:1bc8b752a2ba747a",
            ("pair-1", "2026-12-21", 3, _h64("d"), "{\"look\":3}", _h64("e"), "pair-1", _h64("b")),
            verify_table="paired_nav_assessment_reservations_v1",
            record_key=False,
        )
        # (c) Duplicate identical reservation hitting trigger/DO NOTHING -> rowcount=0
        self._run_key(
            "learning:write:1bc8b752a2ba747a",
            ("pair-1", "2026-12-20", 2, _h64("b"), "{\"look\":2}", _h64("c"), "pair-1", _h64("c")),
            verify_table="paired_nav_assessment_reservations_v1",
            record_key=False,
        )
        self._run_key("learning:read:04a7d2524c7ceae9", ("pair-1", "2026-12-20"))

        # 7 statements in paired_nav_population.py (6 learning + 1 system_meta)
        self._run_key("learning:read:de0c19b20c4ccae1", ("allocation_context", "2026-12-25", "", 50))
        self._run_key("learning:read:aa308a89b0cf0e42", ("allocation_context", "2026-12-25"))
        self._run_key("learning:read:fefb3e14f7784415", ("snap-ctx-1",))
        self._run_key("learning:read:8ee21af79b223311", ("snap-ctx-2",))
        self._run_key("system_meta:read:5a4a7fb50272e7d3")
        self._run_key("learning:read:88c99f9bf5b7b99a", ("allocation_context", "2026-12-25"))
        self._run_key("learning:read:6d105ed5de5f097b", ("2026-12-25",))

    def test_10_spec_concurrency_2conn_pg16_races_and_lock_removed_red(self) -> None:
        """SPEC 12/25 Concurrency Rule #6: live 2-connection PG16 race tests across
        opbNavPublication, strategyAtomicNavAdoption, paired_nav_sequential_state,
        and route head writers — testing BOTH orderings (A->B and B->A), DIFFERENT
        candidates/pairs, AND proving lock removal reproduces the concurrency bug (RED)."""
        import psycopg  # type: ignore[import-not-found]

        # ---- Race 1: opbNavPublication.ts (two DIFFERENT OPB candidates racing on same owner) ----
        lock_opb_sql = LOCKS["lock:opb_nav_publication.owner"][1]
        guard_cand_sql = CATALOG["learning:read:6becffc4bc2b18b5"].pg_sql
        archive_sql = CATALOG["learning:write:bf0bf29f1775e13d"].pg_sql
        promote_sql = CATALOG["learning:write:d4556e994e6deaea"].pg_sql
        upsert_ptr_sql = CATALOG["learning:write:cf66edf648382413"].pg_sql

        def _setup_opb_race_state() -> None:
            with self.pg_conn.cursor() as cur:
                cur.execute("DELETE FROM learning.model_champion_pointers WHERE model_name = 'opb_race_owner'")
                cur.execute("DELETE FROM learning.model_artifact_registry WHERE model_name = 'opb_race_owner'")
                for aid, ver, state, chk in (
                    ("opb_race:v1", "v1", "production", _h64("1")),
                    ("opb_race:v2a", "v2a", "shadowing", _h64("2")),
                    ("opb_race:v2b", "v2b", "shadowing", _h64("3")),
                ):
                    cur.execute(
                        "INSERT INTO learning.model_artifact_registry "
                        "(artifact_id,model_name,version,candidate_type,state,artifact_path,metadata_path,"
                        "training_run_id,checksum,source_run_date,is_monthly,offline_gate_status,"
                        "offline_gate_decision,offline_gate_failed_gates,offline_evidence_json,"
                        "live_gate_status,live_evidence_json,promotion_decision,approval_state) "
                        "VALUES (%s,'opb_race_owner',%s,'opb_arm_prior_refresh',%s,'p','m','tr',%s,"
                        "'2026-12-25',0,'passed','PASS','[]','{}','not_started','{}','not_evaluated','not_required')",
                        (aid, ver, state, chk),
                    )
                cur.execute(
                    "INSERT INTO learning.model_champion_pointers "
                    "(model_name,champion_version,champion_artifact_id,promotion_reason,promotion_evidence_json) "
                    "VALUES ('opb_race_owner','v1','opb_race:v1','init','{}')"
                )
            self.pg_conn.commit()

        def _run_opb_2conn(first_actor: str, *, use_lock: bool) -> dict[str, str]:
            _setup_opb_race_state()
            first_ready = threading.Event()
            second_started = threading.Event()
            second_guard_done = threading.Event()
            outcomes: dict[str, str] = {}

            def worker(actor: str, aid: str, ver: str, chk: str, is_first: bool) -> None:
                c = psycopg.connect(self.dsn, autocommit=False)
                try:
                    with psycopg.RawCursor(c) as cur:
                        cur.execute("SET LOCAL lock_timeout = '5s'")
                        if not is_first:
                            first_ready.wait(timeout=5.0)
                            second_started.set()
                        if use_lock:
                            cur.execute(lock_opb_sql, ("opb_race_owner",))
                        # Guard: pointer must still be opb_race:v1 AND candidate still shadowing
                        cur.execute(guard_cand_sql, (aid, chk, "shadowing", ver, "opb_race_owner", "opb_arm_prior_refresh", "2026-12-25", "tr", "{}", "{}"))
                        cur.execute(
                            "SELECT CASE WHEN EXISTS(SELECT 1 FROM learning.model_champion_pointers "
                            "WHERE model_name = $1 AND champion_artifact_id = 'opb_race:v1') THEN 1 "
                            "ELSE CAST(('opb_nav_pointer_raced' || substr(clock_timestamp()::TEXT,1,0)) AS INTEGER) END",
                            ("opb_race_owner",),
                        )
                        if is_first:
                            first_ready.set()
                            second_started.wait(timeout=5.0)
                            if not use_lock:
                                second_guard_done.wait(timeout=5.0)
                            else:
                                time.sleep(0.08)  # Hold lock while second blocks on lock
                        else:
                            if not use_lock:
                                second_guard_done.set()
                        cur.execute(archive_sql, ("opb_race_owner", aid))
                        cur.execute(promote_sql, ("opb-nav-pointer-adoption-v1", aid))
                        cur.execute(upsert_ptr_sql, ("opb_race_owner", ver, aid, "v1", "opb_race:v1", "opb-nav-pointer-adoption-v1", "{}"))
                    c.commit()
                    outcomes[actor] = "committed"
                except Exception as exc:
                    c.rollback()
                    outcomes[actor] = f"aborted:{type(exc).__name__}"
                finally:
                    c.close()

            t_a = threading.Thread(target=worker, args=("A", "opb_race:v2a", "v2a", _h64("2"), first_actor == "A"))
            t_b = threading.Thread(target=worker, args=("B", "opb_race:v2b", "v2b", _h64("3"), first_actor == "B"))
            t_a.start()
            t_b.start()
            t_a.join(timeout=10.0)
            t_b.join(timeout=10.0)
            return outcomes

        # With lock: BOTH orderings (A first, B first) -> exactly 1 commits, 1 aborts on guard!
        for first in ("A", "B"):
            other = "B" if first == "A" else "A"
            res = _run_opb_2conn(first, use_lock=True)
            self.assertEqual(res[first], "committed", f"opb race {first}->first failed: {res}")
            self.assertTrue(res[other].startswith("aborted:"), f"opb race loser must abort: {res}")
        # Mutation: WITHOUT lock -> BOTH pass guard and BOTH commit (silent overwrite race reproduced -> RED!)
        res_nolock = _run_opb_2conn("A", use_lock=False)
        self.assertEqual(res_nolock, {"A": "committed", "B": "committed"}, f"Expected race without lock: {res_nolock}")

        # ---- Race 2: strategyAtomicNavAdoption.ts (two DIFFERENT candidate swaps racing on same policy) ----
        lock_atom_sql = LOCKS["lock:strategy_atomic_nav_adoption.policy"][1]
        guard_latest_sql = CATALOG["learning:read:88b4d9f169a0d5f9"].pg_sql
        promote_strat_sql = CATALOG["learning:write:a282395bfd5e9b35"].pg_sql
        demote_strat_sql = CATALOG["learning:write:d4bc219441e1552b"].pg_sql

        def _setup_atomic_race_state() -> None:
            with self.pg_conn.cursor() as cur:
                cur.execute("DELETE FROM learning.strategy_production_policy_history_v1 WHERE policy_id = 'race-pol'")
                cur.execute("DELETE FROM learning.strategy_spec_registry WHERE strategy_id LIKE 'race_s%'")
                for sid, ver, st, ps in (
                    ("race_s_inc", "v1", "active", "production"),
                    ("race_s_candA", "v1", "candidate", "candidate"),
                    ("race_s_candB", "v1", "candidate", "candidate"),
                ):
                    cur.execute(
                        "INSERT INTO learning.strategy_spec_registry "
                        "(strategy_id,version,name,status,owner,alpha_bucket,family_id,variant_id,"
                        "owner_type,promotion_status,supported_regimes_json,thesis,thresholds_json,"
                        "candidate_policy_json,risk_notes_json,source_refs_json,created_by) "
                        "VALUES (%s,%s,'n',%s,'core','mom','f','v','strategy',%s,'[]','t','{}','{}','[]','[]','test')",
                        (sid, ver, st, ps),
                    )
                cur.execute(
                    "INSERT INTO learning.strategy_production_policy_history_v1 "
                    "(policy_id,knowledge_cutoff_date,version,status,strategy_weights_json,"
                    "quarantined_strategy_ids_json,candidate_ready_strategy_ids_json,"
                    "base_weight_source,evidence_json,canonical_payload,checksum,created_at) "
                    "VALUES ('race-pol','2026-12-20',1,'active','{}','[]','[]','nav','{}','{}',%s,'2026-12-20 00:00:00')",
                    (_h64("a"),),
                )
            self.pg_conn.commit()

        def _run_atomic_2conn(first_actor: str, *, use_lock: bool) -> dict[str, str]:
            _setup_atomic_race_state()
            lock_atom_timeout_sql = LOCKS["lock:strategy_atomic_nav_adoption.timeout"][1]
            first_ready = threading.Event()
            second_started = threading.Event()
            second_guard_done = threading.Event()
            outcomes: dict[str, str] = {}

            def worker(actor: str, cand_id: str, new_chk: str, new_ver: int, is_first: bool) -> None:
                c = psycopg.connect(self.dsn, autocommit=False)
                try:
                    with psycopg.RawCursor(c) as cur:
                        cur.execute(lock_atom_timeout_sql)
                        if not is_first:
                            first_ready.wait(timeout=5.0)
                            second_started.set()
                        if use_lock:
                            cur.execute(lock_atom_sql)
                        cur.execute(guard_latest_sql, ("race-pol", "2026-12-25", _h64("a")))
                        if is_first:
                            first_ready.set()
                            second_started.wait(timeout=5.0)
                            if not use_lock:
                                second_guard_done.wait(timeout=5.0)
                            else:
                                time.sleep(0.08)
                        else:
                            if not use_lock:
                                second_guard_done.set()
                        cur.execute(promote_strat_sql, (cand_id, "v1"))
                        cur.execute(demote_strat_sql, ("race_s_inc", "v1"))
                        cur.execute(
                            "INSERT INTO learning.strategy_production_policy_history_v1 "
                            "(policy_id,knowledge_cutoff_date,version,status,strategy_weights_json,"
                            "quarantined_strategy_ids_json,candidate_ready_strategy_ids_json,"
                            "base_weight_source,evidence_json,canonical_payload,checksum,created_at) "
                            "VALUES ('race-pol','2026-12-25',$1,'active','{}','[]','[]','nav','{}','{}',$2,'2026-12-25 00:00:00')",
                            (new_ver, new_chk),
                        )
                    c.commit()
                    outcomes[actor] = "committed"
                except Exception as exc:
                    c.rollback()
                    outcomes[actor] = f"aborted:{type(exc).__name__}"
                finally:
                    c.close()

            t_a = threading.Thread(target=worker, args=("A", "race_s_candA", _h64("b"), 2, first_actor == "A"))
            t_b = threading.Thread(target=worker, args=("B", "race_s_candB", _h64("c"), 3, first_actor == "B"))
            t_a.start()
            t_b.start()
            t_a.join(timeout=10.0)
            t_b.join(timeout=10.0)
            return outcomes

        for first in ("A", "B"):
            other = "B" if first == "A" else "A"
            res = _run_atomic_2conn(first, use_lock=True)
            self.assertEqual(res[first], "committed", f"atomic race {first}->first failed: {res}")
            self.assertTrue(res[other].startswith("aborted:"), f"atomic race loser must abort: {res}")
        # Without lock: BOTH pass latest-policy guard and BOTH commit -> 2 active strategies in registry!
        res_atom_nolock = _run_atomic_2conn("A", use_lock=False)
        self.assertEqual(res_atom_nolock, {"A": "committed", "B": "committed"}, f"Expected race without lock: {res_atom_nolock}")

        # ---- Race 3: paired_nav_sequential_state.py nominations (2 DIFFERENT pairs in same family!) ----
        lock_nom_timeout_sql = LOCKS["lock:paired_nav_sequential_state.timeout"][1]
        lock_nom_sql = LOCKS["lock:paired_nav_sequential_state.nominations"][1]
        ins_nom_sql = CATALOG["learning:write:01d496080c307a7e"].pg_sql

        def _run_nom_2conn(first_actor: str, *, use_lock: bool, family_tag: str) -> dict[str, Any]:
            first_ready = threading.Event()
            second_started = threading.Event()
            out: dict[str, Any] = {}

            def worker(actor: str, pair_id: str, hyp: str, is_first: bool) -> None:
                c = psycopg.connect(self.dsn, autocommit=False)
                try:
                    with psycopg.RawCursor(c) as cur:
                        cur.execute(lock_nom_timeout_sql)
                        if not is_first:
                            first_ready.wait(timeout=5.0)
                            second_started.set()
                        if use_lock:
                            cur.execute(lock_nom_sql)
                        if is_first:
                            first_ready.set()
                            second_started.wait(timeout=5.0)
                            time.sleep(0.08)
                        cur.execute(
                            ins_nom_sql,
                            (pair_id, hyp, family_tag, 1, "2026-12-25", "snap-ctx-2", "{}", _h64("9"), family_tag, 0, pair_id, hyp),
                        )
                        rc = cur.rowcount
                    c.commit()
                    out[actor] = ("ok", rc)
                except Exception as exc:
                    c.rollback()
                    out[actor] = ("err", type(exc).__name__)
                finally:
                    c.close()

            h_a = _h64("7")[:-1] + family_tag[-1]
            h_b = _h64("8")[:-1] + family_tag[-1]
            t_a = threading.Thread(target=worker, args=("A", f"pair-{family_tag}-a", h_a, first_actor == "A"))
            t_b = threading.Thread(target=worker, args=("B", f"pair-{family_tag}-b", h_b, first_actor == "B"))
            t_a.start()
            t_b.start()
            t_a.join(timeout=10.0)
            t_b.join(timeout=10.0)
            return out

        for first, tag in (("A", "fam-race-1"), ("B", "fam-race-2")):
            other = "B" if first == "A" else "A"
            res = _run_nom_2conn(first, use_lock=True, family_tag=tag)
            self.assertEqual(res[first], ("ok", 1), f"nomination winner failed: {res}")
            self.assertEqual(res[other], ("ok", 0), f"nomination loser must see MAX=1 and insert 0 cleanly: {res}")

        # ---- Race 4 (CR r2 F6): Cross-flow 換策略 (strategyAtomicNavAdoption) vs 換路由 (strategyRouteNavAdoption) ----
        # Strategy adoption checks route head (navRouteDependency) and writes strategy_spec_registry;
        # Route adoption checks strategy_spec_registry and writes strategy_route_calibration_head_v1.
        # Both MUST acquire the SAME shared `learning:nav_adoption` lock so 1st commits & 2nd aborts on guard!
        lock_route_timeout_sql = LOCKS["lock:strategy_route_nav_adoption.timeout"][1]
        lock_route_sql = LOCKS["lock:strategy_route_nav_adoption.head"][1]
        lock_atom_timeout_sql = LOCKS["lock:strategy_atomic_nav_adoption.timeout"][1]
        route_guard_head_sql = CATALOG["learning:read:b409dc64288d7c85"].pg_sql
        route_insert_run_sql = CATALOG["learning:write:919ceaf938c42cb9"].pg_sql
        route_upsert_head_sql = CATALOG["learning:write:feeaeda7b6ac6c2a"].pg_sql
        # Build exact PG row guard for strategy_spec_registry checking (strategy_id, version, status, promotion_status)
        route_reg_row_guard_sql = (
            "SELECT CASE WHEN EXISTS(SELECT 1 FROM learning.strategy_spec_registry "
            "WHERE strategy_id IS NOT DISTINCT FROM $1::TEXT AND version IS NOT DISTINCT FROM $2::TEXT "
            "AND status IS NOT DISTINCT FROM $3::TEXT AND promotion_status IS NOT DISTINCT FROM $4::TEXT) "
            "THEN 1 ELSE CAST(('strategy_route_nav_registry_changed' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER) END"
        )
        # PG translation of navRouteDependency.ts:7-12 head rowGuard (used by strategyAtomicNavAdoption.ts:106)
        nav_route_dep_guard_sql = (
            "SELECT CASE WHEN EXISTS(SELECT 1 FROM learning.strategy_route_calibration_head_v1 "
            "WHERE singleton_id = 1 AND run_id IS NOT DISTINCT FROM $1::TEXT "
            "AND artifact_version IS NOT DISTINCT FROM $2::TEXT) "
            "THEN 1 ELSE CAST(('nav_route_dependency_changed' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER) END"
        )

        def _setup_cross_flow_race_state() -> None:
            _setup_atomic_race_state()
            with self.pg_conn.cursor() as cur:
                cur.execute(
                    "UPDATE learning.strategy_route_calibration_head_v1 "
                    "SET run_id = 'route-nav-run-2', artifact_version = 'strategy-route-nav-adoption-v1', "
                    "candidate_route_version = 'route-v4', route_floor = NULL "
                    "WHERE singleton_id = 1"
                )
                cur.execute("DELETE FROM learning.strategy_route_calibration_runs_v1 WHERE run_id LIKE 'route-f6-%'")
                cur.execute(
                    "INSERT INTO learning.strategy_route_calibration_runs_v1 "
                    "(run_id,artifact_version,as_of_date,status,candidate_route_version,route_floor,sample_count,date_count,gate_json) "
                    "VALUES ('route-f6-init','strategy-route-nav-adoption-v1','2026-12-20','promoted','route-v4',NULL,20,20,'{\"init\":1}')"
                )
                cur.execute(
                    "INSERT INTO learning.strategy_route_calibration_head_v1 "
                    "(singleton_id,run_id,artifact_version,candidate_route_version,route_floor,promoted_at) "
                    "VALUES (1,'route-f6-init','strategy-route-nav-adoption-v1','route-v4',NULL,'2026-12-20T00:00:00.000Z') "
                    "ON CONFLICT (singleton_id) DO UPDATE SET "
                    "run_id=EXCLUDED.run_id,artifact_version=EXCLUDED.artifact_version,"
                    "candidate_route_version=EXCLUDED.candidate_route_version,route_floor=NULL,promoted_at=EXCLUDED.promoted_at"
                )
            self.pg_conn.commit()

        def _run_strategy_vs_route_2conn(
            first_actor: str,
            *,
            strat_lock_sql: str,
            route_lock_sql: str,
            use_locks: bool = True,
        ) -> dict[str, str]:
            _setup_cross_flow_race_state()
            first_ready = threading.Event()
            second_started = threading.Event()
            second_guard_done = threading.Event()
            same_lock = use_locks and (" ".join(strat_lock_sql.split()) == " ".join(route_lock_sql.split()))
            outcomes: dict[str, str] = {}

            def strategy_worker(is_first: bool) -> None:
                c = psycopg.connect(self.dsn, autocommit=False)
                try:
                    with psycopg.RawCursor(c) as cur:
                        cur.execute(lock_atom_timeout_sql)
                        if not is_first:
                            first_ready.wait(timeout=5.0)
                            second_started.set()
                        if use_locks:
                            cur.execute(strat_lock_sql)
                        # Guard 1: route head must still be route-f6-init (navRouteDependency)
                        cur.execute(nav_route_dep_guard_sql, ("route-f6-init", "strategy-route-nav-adoption-v1"))
                        # Guard 2: latest policy must still be v1
                        cur.execute(guard_latest_sql, ("race-pol", "2026-12-25", _h64("a")))
                        if is_first:
                            first_ready.set()
                            second_started.wait(timeout=5.0)
                            if not same_lock:
                                second_guard_done.wait(timeout=5.0)
                            else:
                                time.sleep(0.08)
                        else:
                            if not same_lock:
                                second_guard_done.set()
                        cur.execute(promote_strat_sql, ("race_s_candA", "v1"))
                        cur.execute(demote_strat_sql, ("race_s_inc", "v1"))
                        cur.execute(
                            "INSERT INTO learning.strategy_production_policy_history_v1 "
                            "(policy_id,knowledge_cutoff_date,version,status,strategy_weights_json,"
                            "quarantined_strategy_ids_json,candidate_ready_strategy_ids_json,"
                            "base_weight_source,evidence_json,canonical_payload,checksum,created_at) "
                            "VALUES ('race-pol','2026-12-25',2,'active','{}','[]','[]','nav','{}','{}',$1,'2026-12-25 00:00:00')",
                            (_h64("b"),),
                        )
                    c.commit()
                    outcomes["strategy"] = "committed"
                except Exception as exc:
                    c.rollback()
                    outcomes["strategy"] = f"aborted:{type(exc).__name__}"
                finally:
                    c.close()

            def route_worker(is_first: bool) -> None:
                c = psycopg.connect(self.dsn, autocommit=False)
                try:
                    with psycopg.RawCursor(c) as cur:
                        cur.execute(lock_route_timeout_sql)
                        if not is_first:
                            first_ready.wait(timeout=5.0)
                            second_started.set()
                        if use_locks:
                            cur.execute(route_lock_sql)
                        # Guard 1: strategy_spec_registry incumbent must still be active/production
                        cur.execute(route_reg_row_guard_sql, ("race_s_inc", "v1", "active", "production"))
                        # Guard 2: route head must still be route-f6-init
                        cur.execute(
                            route_guard_head_sql,
                            (
                                "route-f6-init", "route-f6-init", "strategy-route-nav-adoption-v1",
                                "route-v4", None, "2026-12-20T00:00:00.000Z", "{\"init\":1}",
                            ),
                        )
                        if is_first:
                            first_ready.set()
                            second_started.wait(timeout=5.0)
                            if not same_lock:
                                second_guard_done.wait(timeout=5.0)
                            else:
                                time.sleep(0.08)
                        else:
                            if not same_lock:
                                second_guard_done.set()
                        cur.execute(
                            route_insert_run_sql,
                            ("route-f6-next", "strategy-route-nav-adoption-v1", "2026-12-25", "route-v4", 25, 25, "{\"next\":1}"),
                        )
                        cur.execute(
                            route_upsert_head_sql,
                            ("route-f6-next", "strategy-route-nav-adoption-v1", "route-v4", "2026-12-25T00:00:00.000Z"),
                        )
                    c.commit()
                    outcomes["route"] = "committed"
                except Exception as exc:
                    c.rollback()
                    outcomes["route"] = f"aborted:{type(exc).__name__}"
                finally:
                    c.close()

            t_s = threading.Thread(target=strategy_worker, args=(first_actor == "strategy",))
            t_r = threading.Thread(target=route_worker, args=(first_actor == "route",))
            t_s.start()
            t_r.start()
            t_s.join(timeout=10.0)
            t_r.join(timeout=10.0)
            return outcomes

        # With production shared locks (`learning:nav_adoption`): BOTH orderings serialize cleanly (1 commits, 1 aborts)!
        for first, second in (("strategy", "route"), ("route", "strategy")):
            res = _run_strategy_vs_route_2conn(first, strat_lock_sql=lock_atom_sql, route_lock_sql=lock_route_sql)
            self.assertEqual(res[first], "committed", f"F6 {first}->{second} winner failed: {res}")
            self.assertTrue(res[second].startswith("aborted:"), f"F6 {first}->{second} loser MUST abort on guard: {res}")

        # Negative F6 check: with separate lock keys, BOTH commit concurrently (unverified strategy+route combo!)
        res_split_locks = _run_strategy_vs_route_2conn(
            "strategy",
            strat_lock_sql="SELECT pg_advisory_xact_lock(hashtextextended('learning:atomic_nav_adoption:race-pol', 0))",
            route_lock_sql="SELECT pg_advisory_xact_lock(hashtextextended('learning:route_calibration_head:1', 0))",
        )
        self.assertEqual(
            res_split_locks,
            {"strategy": "committed", "route": "committed"},
            f"Expected F6 split-lock race to let both commit: {res_split_locks}",
        )

        # ---- Race 5 (CR r2 F6): model_champion_pointers cross-writer (opbNavPublication vs model_artifact_registry hotfix) ----
        lock_opb_timeout_sql = LOCKS["lock:opb_nav_publication.timeout"][1]
        lock_mar_timeout_sql = LOCKS["lock:model_artifact_registry.timeout"][1]
        lock_mar_ptr_sql = LOCKS["lock:model_artifact_registry.model_promotion"][1]
        mar_archive_sql = CATALOG["learning:write:bfde682e0d0d2e49"].pg_sql
        mar_upsert_ptr_sql = CATALOG["learning:write:0585e539ca473427"].pg_sql

        def _run_opb_vs_hotfix_2conn(first_actor: str) -> dict[str, str]:
            _setup_opb_race_state()
            first_ready = threading.Event()
            second_started = threading.Event()
            outcomes: dict[str, str] = {}

            def opb_pub_worker(is_first: bool) -> None:
                c = psycopg.connect(self.dsn, autocommit=False)
                try:
                    with psycopg.RawCursor(c) as cur:
                        cur.execute(lock_opb_timeout_sql)
                        if not is_first:
                            first_ready.wait(timeout=5.0)
                            second_started.set()
                        cur.execute(lock_opb_sql, ("opb_race_owner",))
                        cur.execute(
                            "SELECT CASE WHEN EXISTS(SELECT 1 FROM learning.model_champion_pointers "
                            "WHERE model_name = $1 AND champion_artifact_id = 'opb_race:v1') THEN 1 "
                            "ELSE CAST(('opb_nav_pointer_raced' || substr(clock_timestamp()::TEXT,1,0)) AS INTEGER) END",
                            ("opb_race_owner",),
                        )
                        if is_first:
                            first_ready.set()
                            second_started.wait(timeout=5.0)
                            time.sleep(0.08)
                        cur.execute(archive_sql, ("opb_race_owner", "opb_race:v2a"))
                        cur.execute(promote_sql, ("opb-nav-pointer-adoption-v1", "opb_race:v2a"))
                        cur.execute(upsert_ptr_sql, ("opb_race_owner", "v2a", "opb_race:v2a", "v1", "opb_race:v1", "opb-nav-pointer-adoption-v1", "{}"))
                    c.commit()
                    outcomes["opb_pub"] = "committed"
                except Exception as exc:
                    c.rollback()
                    outcomes["opb_pub"] = f"aborted:{type(exc).__name__}"
                finally:
                    c.close()

            def manual_hotfix_worker(is_first: bool) -> None:
                c = psycopg.connect(self.dsn, autocommit=False)
                try:
                    with psycopg.RawCursor(c) as cur:
                        cur.execute(lock_mar_timeout_sql)
                        if not is_first:
                            first_ready.wait(timeout=5.0)
                            second_started.set()
                        cur.execute(lock_mar_ptr_sql, ("opb_race_owner",))
                        cur.execute(
                            "SELECT CASE WHEN EXISTS(SELECT 1 FROM learning.model_champion_pointers "
                            "WHERE model_name = $1 AND champion_artifact_id = 'opb_race:v1') THEN 1 "
                            "ELSE CAST(('manual_hotfix_pointer_raced' || substr(clock_timestamp()::TEXT,1,0)) AS INTEGER) END",
                            ("opb_race_owner",),
                        )
                        if is_first:
                            first_ready.set()
                            second_started.wait(timeout=5.0)
                            time.sleep(0.08)
                        cur.execute(mar_archive_sql, ("opb_race_owner", "opb_race:v2b"))
                        cur.execute(mar_upsert_ptr_sql, ("opb_race_owner", "v2b", "opb_race:v2b", "v1", "opb_race:v1", "manual_hotfix", "{}"))
                    c.commit()
                    outcomes["hotfix"] = "committed"
                except Exception as exc:
                    c.rollback()
                    outcomes["hotfix"] = f"aborted:{type(exc).__name__}"
                finally:
                    c.close()

            t_o = threading.Thread(target=opb_pub_worker, args=(first_actor == "opb_pub",))
            t_h = threading.Thread(target=manual_hotfix_worker, args=(first_actor == "hotfix",))
            t_o.start()
            t_h.start()
            t_o.join(timeout=10.0)
            t_h.join(timeout=10.0)
            return outcomes

        for first, second in (("opb_pub", "hotfix"), ("hotfix", "opb_pub")):
            res = _run_opb_vs_hotfix_2conn(first)
            self.assertEqual(res[first], "committed", f"F6 pointer race {first}->{second} winner failed: {res}")
            self.assertTrue(res[second].startswith("aborted:"), f"F6 pointer race {first}->{second} loser MUST abort: {res}")

        # Clean up mutable race fixtures from PG16 (nominations table is append-only/immutable)
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM learning.model_champion_pointers WHERE model_name = 'opb_race_owner'")
            cur.execute("DELETE FROM learning.model_artifact_registry WHERE model_name = 'opb_race_owner'")
            cur.execute(
                "UPDATE learning.strategy_route_calibration_head_v1 "
                "SET run_id = 'route-nav-run-2', artifact_version = 'strategy-route-nav-adoption-v1', "
                "candidate_route_version = 'route-v4', route_floor = NULL "
                "WHERE singleton_id = 1"
            )
            cur.execute("DELETE FROM learning.strategy_route_calibration_runs_v1 WHERE run_id LIKE 'route-f6-%'")
            cur.execute("DELETE FROM learning.strategy_production_policy_history_v1 WHERE policy_id = 'race-pol'")
            cur.execute("DELETE FROM learning.strategy_spec_registry WHERE strategy_id LIKE 'race_s%'")
        self.pg_conn.commit()

    def test_10b_registry_ties_match_d1_order_and_limit_set(self) -> None:
        """Rows written in the same second: same order and same LIMIT set as D1, also after an
        UPDATE moved the heap tuples and with index scans disabled."""
        from services import model_artifact_registry as mar

        self.pg_conn.rollback()
        cols = [c for c in _all_schema_cols("model_artifact_registry")]
        self.scon.execute("SAVEPOINT ties")
        with self.pg_conn.cursor() as cur:
            cur.execute("SELECT artifact_id FROM learning.model_artifact_registry LIMIT 1")
            template_id = cur.fetchone()[0]
            col_csv = ", ".join(c for c in cols if c not in ("artifact_id", "created_at", "updated_at"))
            for i in range(120):
                aid, ts = f"tie-{(i * 37) % 120:03d}", f"2027-01-01 00:00:0{i % 2}"
                for execute, table, mark in (
                    (self.scon.execute, "model_artifact_registry", "?"),
                    (cur.execute, "learning.model_artifact_registry", "%s"),
                ):
                    execute(
                        f"INSERT INTO {table} (artifact_id, created_at, updated_at, {col_csv}) "
                        f"SELECT {mark}, '2027-01-01 00:00:00', {mark}, {col_csv} FROM {table} WHERE artifact_id = {mark}",
                        (aid, ts, template_id),
                    )
            cur.execute(
                "UPDATE learning.model_artifact_registry SET is_monthly = is_monthly "
                "WHERE artifact_id LIKE 'tie-%' AND right(artifact_id, 1) IN ('0', '3', '7')"
            )
            for execute, table in (
                (self.scon.execute, "model_artifact_registry"),
                (cur.execute, "learning.model_artifact_registry"),
            ):
                execute(f"UPDATE {table} SET state = 'archived' WHERE artifact_id LIKE 'tie-%' AND substr(artifact_id, 6, 1) < '5'")
            cur.execute(
                "SELECT model_name, candidate_type FROM learning.model_artifact_registry WHERE artifact_id = %s",
                (template_id,),
            )
            model_name, candidate_type = cur.fetchone()
        ids = [f"tie-{i:03d}" for i in (90, 10, 50, 30, 70)]
        order = "ORDER BY updated_at DESC, created_at DESC"
        cases: list[tuple[str, str, tuple[Any, ...]]] = [
            (f"{order} LIMIT ?", mar.build_list_artifact_registry_pg_sql(), (50,)),
            (f"WHERE model_name = ? {order} LIMIT ?", mar.build_list_artifact_registry_pg_sql(has_model_name=True), (model_name, 50)),
            (f"WHERE state = ? {order} LIMIT ?", mar.build_list_artifact_registry_pg_sql(has_state=True), ("archived", 50)),
            (
                f"WHERE candidate_type = ? {order} LIMIT ?",
                mar.build_list_artifact_registry_pg_sql(has_candidate_type=True),
                (candidate_type, 50),
            ),
            (f"WHERE artifact_id IN (?, ?, ?, ?, ?) {order}", mar.build_list_artifacts_by_ids_pg_sql(5), tuple(ids)),
        ]
        for tail, pg_sql, params in cases:
            d1 = self.scon.execute(f"SELECT artifact_id FROM model_artifact_registry {tail}", params).fetchall()
            for index_scan in ("on", "off"):
                with self.subTest(d1=tail, enable_indexscan=index_scan):
                    with self.pg_conn.cursor() as cur:
                        cur.execute(f"SET LOCAL enable_indexscan = {index_scan}")
                        cur.execute(f"SET LOCAL enable_bitmapscan = {index_scan}")
                    _, pg_rows, _ = self.runner._run_pg(pg_sql, params)
                    self.assertEqual([r[0] for r in pg_rows], [r[0] for r in d1])
        self.pg_conn.rollback()
        self.scon.execute("ROLLBACK TO ties")
        self.scon.execute("RELEASE ties")

    def test_11_all_149_catalog_and_7_variants_executed_and_sha_lock_verified(self) -> None:
        self.assertEqual(sorted(set(CATALOG.keys()) - self.executed_keys), [])
        self.assertEqual(self.executed_keys, COVERED_STATEMENT_KEYS)
        self.assertEqual(len(self.executed_keys), 149)
        self.assertEqual(self.executed_variants, set(VARIANTS.keys()))
        self.assertEqual(len(self.executed_variants), 7)

        entries = build_batch1_sha_lock_entries(REPO_ROOT)
        if os.environ.get("CLOUDSQL_WRITE_SHA_LOCK") == "1":
            write_parity_sha_lockfile(LOCKFILE_PATH, entries)
        errs = verify_parity_sha_lockfile(LOCKFILE_PATH, entries)
        self.assertEqual(errs, [], f"SPEC #7 SHA lockfile drift: {errs}")


if __name__ == "__main__":
    unittest.main()
