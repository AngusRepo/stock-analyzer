#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch 1): Live SQLite vs PostgreSQL 16
row-by-row & column-by-column parity test suite covering 100% of ALL 133
Batch 1 statements across 13 pure-learning production files (8 Worker TS +
5 Controller Python), plus 5 secondary dynamic variants and guard-abort
negative tests.

Every single `ParityCase` pulls its `d1_sql` and `pg_sql` directly from the live
production source via `p1_learning_batch1_sql_catalog.load_all_batch1_dual_sql()`
— ZERO copy-pasted SQL in this test file.

Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PostgreSQL 16 (`LC_COLLATE='C'`)
instance. Fails closed if unset.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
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
    Batch1DualSql,
    load_all_batch1_dual_sql,
    load_batch1_secondary_variants,
)
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
)

CATALOG = load_all_batch1_dual_sql(REPO_ROOT)
VARIANTS = load_batch1_secondary_variants(REPO_ROOT)

# Declarative manifest of all 133 Batch 1 statement_keys exercised in this live suite.
# Verified BOTH offline (test_p1_learning_batch1_coverage_offline.py) AND live.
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
        # 4. worker/src/lib/opbNavPublication.ts (13)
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
        # 8. worker/src/lib/strategyAtomicNavAdoption.ts (8)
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
        # 11. ml-controller/services/model_artifact_registry.py (25)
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
    """Seed rich, realistic fixtures across all 26 Batch 1 learning tables (incl. NULLs,
    edge timestamps for NULLS LAST/FIRST verification, and multi-row ordering)."""
    # 1. canonical_selection_outcomes_v1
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

    # 2. strategy_evidence_metric_snapshot_runs_v2 + rows_v2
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

    # 3. strategy_evidence_metric_snapshot_runs_v1 + strategy_evidence_metrics_v1
    # Includes an unparseable created_at so datetime(created_at) IS NULL tests NULLS LAST!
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

    # 4. strategy_spec_registry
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

    # 5. strategy_route_calibration_runs_v1 + head_v1 (seeded with route_floor=NULL & non-NULL!)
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

    # 6. selection_reference_snapshots_v1 + strategy_route_versioned_evidence_v1 + canonical_selection_labels_v4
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

    # 7. model_artifact_registry + expected_return_artifact_payloads + expected_return_owner_state_v2
    #    + expected_return_forward_guard_state + model_champion_pointers + model_champion_history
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
            ("XGBoost:v2:oof_full_fit_release", "XGBoost", "v2", "oof_full_fit_release", "shadowing", "universal/xgboost/v2.joblib", "universal/xgboost/m2.json", "tr-a8-2", _h64("7"), "2026-12-22", 1, "passed", "PASS", "[]", "{}", "not_started", "{}", "not_evaluated", "not_required", "2026-12-22 00:00:00", "2026-12-22 00:00:00"),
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

    # 8. active8_ensemble_artifacts_v1 + pointer_v1 + validation_attempts_v1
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

    # 9. strategy_production_policy_history_v1 + strategy_atomic_nav_adoptions_v1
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

    # 10. paired_nav_frozen_manifests_v1 + daily_journal_v1 + nominations_v1 + assessment_reservations_v1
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
        clock_columns: Sequence[str] = (),
        json_columns: Sequence[str] = (),
        verify_table: str | None = None,
        verify_where: str | None = None,
        verify_cols: Sequence[str] = (),
        verify_params: Sequence[Any] = (),
        record_key: bool = True,
    ) -> None:
        spec = CATALOG[stmt_key] if stmt_key in CATALOG else VARIANTS[stmt_key]
        if record_key and stmt_key in CATALOG:
            self.executed_keys.add(stmt_key)

        v_d1: str | None = None
        v_pg: str | None = None
        if verify_table and verify_cols:
            cols_csv = ", ".join(verify_cols)
            where_d1 = f" WHERE {verify_where}" if verify_where else ""
            # Convert ? -> $1..$n in simple verify_where
            idx = 0
            where_pg = ""
            if verify_where:
                parts: list[str] = []
                for ch in verify_where:
                    if ch == "?":
                        idx += 1
                        parts.append(f"${idx}")
                    else:
                        parts.append(ch)
                where_pg = " WHERE " + "".join(parts)
            order_col = verify_cols[0]
            v_d1 = f"SELECT {cols_csv} FROM {verify_table}{where_d1} ORDER BY {order_col}"
            v_pg = f"SELECT {cols_csv} FROM learning.{verify_table}{where_pg} ORDER BY {order_col}"

        case = ParityCase(
            case_id=stmt_key,
            domain="learning",
            direction="read" if spec.direction == "read" else "write",
            d1_sql=spec.d1_sql,
            pg_sql=spec.pg_sql,
            params=tuple(params),
            verify_d1_sql=v_d1,
            verify_pg_sql=v_pg,
            verify_params=tuple(verify_params),
            ordered=ordered,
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
    ) -> None:
        """Verify batch-abort `SELECT CASE WHEN ... THEN 1 ELSE json('...') END` guards:
        pass branch returns [(1,)] on BOTH SQLite and PG16; fail branch raises on BOTH."""
        spec = CATALOG[stmt_key]
        self.executed_keys.add(stmt_key)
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
        # Includes NULL strategy_id + NULL metric_value -> exercises NULLS FIRST + typed JSON cast parity!
        self._run_key("learning:read:ea0181c8e281319d", ("v2-run-2", "def-v1"))
        # Includes malformed created_at -> exercises sqlite_datetime DESC NULLS LAST parity!
        self._run_key("learning:read:848508bb2d8e2c2a", ("2026-12-20", "def-v1"))
        self._run_key("learning:read:e68540f69219d555", ("def-v1",))
        self._run_key("learning:read:8b21f2c63bd815e9", ("2026-12-22", "def-v1"))

    def test_02_strategy_route_calibration(self) -> None:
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
        # Legacy upsert run + head (before seeding strategy_replacement_authority_v1)
        self._run_key(
            "learning:write:4c6a0c44b70fa41e",
            (
                "route-run-new", "strategy-route-calibration-v2", "2026-12-24", "promoted", "route-v4",
                50.0, 200, 25, "2026-11-01", "2026-12-01", "2026-12-10", "2026-12-24",
                0.03, 0.01, 0.02, 0.005, 0.015, 0.004, 200, 200, 25, 0.01, 0.002,
                0.20, 0.25, 0.55, "{\"pass\":true}",
            ),
            verify_table="strategy_route_calibration_runs_v1",
            verify_where="run_id=?",
            verify_cols=("run_id", "status", "route_floor", "sample_count", "gate_json"),
            verify_params=("route-run-new",),
        )
        self._run_key(
            "learning:write:4f4e97caf03f714a",
            ("route-run-new",),
            verify_table="strategy_route_calibration_head_v1",
            verify_where="singleton_id=1",
            verify_cols=("singleton_id", "run_id", "artifact_version", "candidate_route_version", "route_floor", "promoted_at"),
            clock_columns=("promoted_at",),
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
        # Insert NAV run + upsert NAV head (route_floor=NULL!), then test HEAD guard with route_floor IS NULL
        self._run_key(
            "learning:write:919ceaf938c42cb9",
            ("route-nav-run-2", "strategy-route-nav-adoption-v1", "2026-12-25", "route-v4", 30, 30, "{\"nav\":2}"),
            verify_table="strategy_route_calibration_runs_v1",
            verify_where="run_id=?",
            verify_cols=("run_id", "artifact_version", "status", "route_floor", "gate_json"),
            verify_params=("route-nav-run-2",),
        )
        self._run_key(
            "learning:write:feeaeda7b6ac6c2a",
            ("route-nav-run-2", "strategy-route-nav-adoption-v1", "route-v4", "2026-12-25T00:00:00.000Z"),
            verify_table="strategy_route_calibration_head_v1",
            verify_where="singleton_id=1",
            verify_cols=("singleton_id", "run_id", "artifact_version", "candidate_route_version", "route_floor", "promoted_at"),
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
        # Read-only checks first (before mutating OPB rows) — exact BYTE-FOR-BYTE string parity!
        self._run_key("learning:read:01b804829b767856")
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
        # Evaluate EV fence & live EV state tokens on each engine for context guard parity
        serving_src = json.loads((REPO_ROOT / "ml-controller/services/opb_nav_serving_source.json").read_text())
        _, s_fence_rows, _ = self.runner._run_sqlite(serving_src["ev_fence_sql"], ())
        _, s_live_rows, _ = self.runner._run_sqlite(CATALOG["learning:read:01b804829b767856"].d1_sql, ())
        from p1_learning_batch1_sql_catalog import _extract_ts_exports
        ret_consts, _, _ = _extract_ts_exports("worker/src/lib/opbNavRetirement.ts", REPO_ROOT)
        _, p_fence_rows, _ = self.runner._run_pg(ret_consts["OPB_NAV_RETIREMENT_SERVING_EV_FENCE_PG_SQL"], ())
        _, p_live_rows, _ = self.runner._run_pg(CATALOG["learning:read:01b804829b767856"].pg_sql, ())
        self.assertEqual(s_fence_rows[0][0], p_fence_rows[0][0])
        self.assertEqual(s_live_rows[0][0], p_live_rows[0][0])
        self._run_guard(
            "learning:read:9a77aadcb4dfd279",
            pass_params=(
                "opb_arm_prior", "opb_arm_prior:v1", self.fx["opb_ev"], _h64("3"),
                s_fence_rows[0][0], s_live_rows[0][0],
                "ens-1", "coh-1", _h64("d"), _h64("e"),
            ),
            pass_pg_params=(
                "opb_arm_prior", "opb_arm_prior:v1", self.fx["opb_ev"], _h64("3"),
                p_fence_rows[0][0], p_live_rows[0][0],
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
        # Also test non-null keyset cursor for julianday pagination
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

        # opbNavPublication writes (promote v2 over v1)
        self._run_key(
            "learning:write:bf0bf29f1775e13d",
            ("opb_arm_prior", "opb_arm_prior:v2"),
            verify_table="model_artifact_registry",
            verify_where="artifact_id=?",
            verify_cols=("artifact_id", "state", "promotion_decision", "updated_at"),
            verify_params=("opb_arm_prior:v1",),
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:d4556e994e6deaea",
            ("opb-nav-pointer-adoption-v1", "opb_arm_prior:v2"),
            verify_table="model_artifact_registry",
            verify_where="artifact_id=?",
            verify_cols=("artifact_id", "state", "live_gate_status", "promotion_decision", "approval_state", "updated_at"),
            verify_params=("opb_arm_prior:v2",),
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:cf66edf648382413",
            ("opb_arm_prior", "v2", "opb_arm_prior:v2", "v1", "opb_arm_prior:v1", "opb-nav-pointer-adoption-v1", "{}"),
            verify_table="model_champion_pointers",
            verify_where="model_name=?",
            verify_cols=("model_name", "champion_version", "champion_artifact_id", "rollback_version", "rollback_artifact_id", "promoted_at", "updated_at"),
            verify_params=("opb_arm_prior",),
            clock_columns=("promoted_at", "updated_at"),
        )
        self._run_key(
            "learning:write:f879a6f9e6da6102",
            ("opb_arm_prior",),
            verify_table="model_champion_history",
            verify_where="event_id=?",
            verify_cols=("event_id", "retired_at"),
            verify_params=("opb-nav:chk1:dec1",),
            clock_columns=("retired_at",),
        )
        self._run_key(
            "learning:write:455d56206e40aae7",
            ("opb-nav:chk2:dec2", "opb_arm_prior", "v2", "opb_arm_prior:v2", "{}"),
            verify_table="model_champion_history",
            verify_where="event_id=?",
            verify_cols=("event_id", "model_name", "version", "artifact_id", "effective_at", "source", "evidence_grade"),
            verify_params=("opb-nav:chk2:dec2",),
            clock_columns=("effective_at",),
        )

        # opbNavRetirement writes (retire v2)
        self._run_key(
            "learning:write:33189a147677baf6",
            ("2026-12-25T05:00:00.000Z", "opb_arm_prior"),
            verify_table="model_champion_history",
            verify_where="event_id=?",
            verify_cols=("event_id", "retired_at"),
            verify_params=("opb-nav:chk2:dec2",),
        )
        self._run_key(
            "learning:write:06d9f33a88db29ce",
            ("opb-nav-retirement:chk2:pub2", "opb_arm_prior", "v2", "opb_arm_prior:v2", "2026-12-25T05:00:00.000Z", "2026-12-25T05:00:00.000Z", "{}"),
            verify_table="model_champion_history",
            verify_where="event_id=?",
            verify_cols=("event_id", "model_name", "effective_at", "retired_at", "source", "evidence_grade"),
            verify_params=("opb-nav-retirement:chk2:pub2",),
        )
        self._run_key(
            "learning:write:2a940e9780cd0681",
            ("opb-nav-context-retirement-v1", "opb_arm_prior:v2"),
            verify_table="model_artifact_registry",
            verify_where="artifact_id=?",
            verify_cols=("artifact_id", "state", "live_gate_status", "promotion_decision", "updated_at"),
            verify_params=("opb_arm_prior:v2",),
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:9ae6af3b1875933c",
            ("opb_arm_prior", "opb_arm_prior:v2"),
            verify_table="model_champion_pointers",
            verify_where="model_name=?",
            verify_cols=("model_name",),
            verify_params=("opb_arm_prior",),
        )

    def test_05_expected_return_pointer_semantic_guard(self) -> None:
        # First page (no cursor) + next page (with cursor)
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
        # Seed strategy_replacement_authority_v1 now (after legacy route calibration tests finished)
        _seed_both(
            self.scon, self.pg_conn, "strategy_replacement_authority_v1",
            ("singleton_id", "owner", "effective_at", "reason"),
            ((1, "original_paired_daily_nav", "2026-12-20 00:00:00", "paper_nav_governance_cutover"),),
        )
        self._run_key("learning:read:331fa71627c02375")
        self._run_key("learning:read:aca7645d48d48b6d")
        # legacyAtomicPromotionGuard ALWAYS aborts on both branches (no pass branch)
        self._run_guard("learning:read:cf374bdedc69b84d", fail_params=())
        self._run_key("learning:read:505c8a585fe1f664", ("firewall-v1", _h64("b")))
        self._run_key("learning:read:f4266b8b5ca3ab95", (_h64("1"), ""))

        # strategyAtomicNavAdoption reads + guards + writes
        self._run_key("learning:read:3a056d230dafa422")
        self._run_key("learning:read:f27d995c2bdecf9e", ("firewall-v1", "2026-12-22"))
        self._run_key("learning:read:baed01eaf7b6a6db", (_h64("c"),))
        self._run_guard("learning:read:34f64b1a73c6733f", pass_params=(2,), fail_params=(5,))
        self._run_key(
            "learning:write:a282395bfd5e9b35",
            ("strat_cand", "v2"),
            verify_table="strategy_spec_registry",
            verify_where="strategy_id=? AND version=?",
            verify_cols=("strategy_id", "version", "status", "promotion_status", "updated_at"),
            verify_params=("strat_cand", "v2"),
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:d4bc219441e1552b",
            ("strat_inc", "v1"),
            verify_table="strategy_spec_registry",
            verify_where="strategy_id=? AND version=?",
            verify_cols=("strategy_id", "version", "status", "promotion_status", "updated_at"),
            verify_params=("strat_inc", "v1"),
            clock_columns=("updated_at",),
        )
        self._run_guard(
            "learning:read:2ecf74105cb02889",
            pass_params=("strat_cand", "v2", "strat_inc", "v1", 1),
            fail_params=("strat_cand", "v2", "strat_inc", "v1", 99),
        )
        self._run_key(
            "learning:write:6e8f6a568b79a270",
            (_h64("f"), "atomic_strategy:" + _h64("f"), _h64("1"), _h64("b"), "2026-12-25", "{}", _h64("2")),
            verify_table="strategy_atomic_nav_adoptions_v1",
            verify_where="artifact_checksum=?",
            verify_cols=("artifact_checksum", "artifact_id", "decision_checksum", "policy_checksum", "knowledge_cutoff_date", "receipt_json", "receipt_checksum"),
            verify_params=(_h64("f"),),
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

    def test_08_model_artifact_registry(self) -> None:
        # [01] mutable upsert + immutable variant + [02] immutable readback
        rec_params = (
            "TabM:v1:oof_full_fit_release", "TabM", "v1", "oof_full_fit_release", "shadowing",
            "universal/tabm/v1.pt", "universal/tabm/m1.json", "tr-a8-2", None, None, None, None,
            "fc-v4", _h64("9"), "2026-12-22", 1, "passed", "PASS", "[]", "{}", "not_started", "{}",
            "not_evaluated", "not_required", None,
        )
        self._run_key(
            "learning:write:156c81c2d5ea1841",
            rec_params,
            verify_table="model_artifact_registry",
            verify_where="artifact_id=?",
            verify_cols=("artifact_id", "model_name", "version", "state", "created_at", "updated_at"),
            verify_params=("TabM:v1:oof_full_fit_release",),
            clock_columns=("created_at", "updated_at"),
        )
        self._run_key(
            "variant:model_artifact_registry.upsert_immutable",
            rec_params,
            verify_table="model_artifact_registry",
            verify_where="artifact_id=?",
            verify_cols=("artifact_id", "state"),
            verify_params=("TabM:v1:oof_full_fit_release",),
        )
        self._run_key("learning:read:6c035e1ab8540918", ("TabM:v1:oof_full_fit_release",))

        # [03]..[05] reads + secondary unfiltered variants
        self._run_key("learning:read:b5e00bd52e13cd7f", ("LightGBM", "shadowing", 10))
        self._run_key("variant:model_artifact_registry.list_artifact_registry_all", (20,))
        self._run_key("learning:read:01184e299e05f20a", ("LightGBM:v1:oof_full_fit_release", "LightGBM:v2:oof_full_fit_release"))
        self._run_key("learning:read:159ee222d4a1d856", ("LightGBM",))
        self._run_key("variant:model_artifact_registry.list_champion_pointers_all")

        # [06]..[10] run_promotion_controller writes
        self._run_key(
            "learning:write:3cc802327a92bf80",
            ("approved", "v1", "approved", "approved", "{\"ok\":1}", "TabM:v1:oof_full_fit_release"),
            verify_table="model_artifact_registry",
            verify_where="artifact_id=?",
            verify_cols=("artifact_id", "state", "final_compared_to", "promotion_decision", "approval_state", "live_evidence_json", "updated_at"),
            verify_params=("TabM:v1:oof_full_fit_release",),
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:bfde682e0d0d2e49",
            ("LightGBM", "LightGBM:v2:oof_full_fit_release"),
            verify_table="model_artifact_registry",
            verify_where="artifact_id=?",
            verify_cols=("artifact_id", "state", "promotion_decision", "updated_at"),
            verify_params=("LightGBM:v1:oof_full_fit_release",),
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:0585e539ca473427",
            ("TabM", "v1", "TabM:v1:oof_full_fit_release", None, None, "promo", "{}"),
            verify_table="model_champion_pointers",
            verify_where="model_name=?",
            verify_cols=("model_name", "champion_version", "champion_artifact_id", "promoted_at", "updated_at"),
            verify_params=("TabM",),
            clock_columns=("promoted_at", "updated_at"),
        )
        self._run_key(
            "learning:write:e3eb4ffbd7eb15e2",
            ("2026-12-24 00:00:00", "LightGBM"),
            verify_table="model_champion_history",
            verify_where="event_id=?",
            verify_cols=("event_id", "retired_at"),
            verify_params=("ev-lgb-1",),
        )
        self._run_key(
            "learning:write:ccb86a21b416f0d0",
            ("ev-tabm-1", "TabM", "v1", "TabM:v1:oof_full_fit_release", "2026-12-24 00:00:00", "{}"),
            verify_table="model_champion_history",
            verify_where="event_id=?",
            verify_cols=("event_id", "model_name", "version", "artifact_id", "effective_at", "retired_at"),
            verify_params=("ev-tabm-1",),
        )

        # [11]..[15] ensemble reads
        self._run_key("learning:read:5c2ce46d23b46ac6", ("tr-a8-1",))
        self._run_key("learning:read:c9e0674d0c1da5bb")
        self._run_key("learning:read:bb8773b8109bc512")
        self._run_key("learning:read:fca6ef4ec722ed73")
        self._run_key("learning:read:d0351a5712c1834c", ("ens-2", _h64("8"), "tr-a8-2"))

        # [16]..[25] active8 bundle promotion writes + readbacks
        bundle_ev = json.dumps({"schema_version": "bundle-v1", "run": "tr-a8-2"})
        promoted_at = "2026-12-25T06:00:00Z"
        self._run_key(
            "learning:write:54090af3fdac9685",
            ("LightGBM", "LightGBM:v2:oof_full_fit_release"),
            verify_table="model_artifact_registry",
            verify_where="artifact_id=?",
            verify_cols=("artifact_id", "state"),
            verify_params=("LightGBM:v1:oof_full_fit_release",),
        )
        self._run_key(
            "learning:write:0b9ff0f56cc1baad",
            ("LightGBM:v2:oof_full_fit_release", "tr-a8-2"),
            verify_table="model_artifact_registry",
            verify_where="artifact_id=?",
            verify_cols=("artifact_id", "state", "promotion_decision", "updated_at"),
            verify_params=("LightGBM:v2:oof_full_fit_release",),
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:0b9ff0f56cc1baad",
            ("XGBoost:v2:oof_full_fit_release", "tr-a8-2"),
            record_key=False,
        )
        self._run_key(
            "learning:write:03d71fd5173703d0",
            ("LightGBM", "v2", "LightGBM:v2:oof_full_fit_release", "v1", "LightGBM:v1:oof_full_fit_release", "bundle", bundle_ev),
            verify_table="model_champion_pointers",
            verify_where="model_name=?",
            verify_cols=("model_name", "champion_version", "champion_artifact_id", "promotion_evidence_json", "promoted_at", "updated_at"),
            verify_params=("LightGBM",),
            clock_columns=("promoted_at", "updated_at"),
        )
        self._run_key(
            "variant:model_artifact_registry.bundle_pointer_ref",
            ("XGBoost", "v2", "XGBoost:v2:oof_full_fit_release", None, None, "bundle", "LightGBM"),
            verify_table="model_champion_pointers",
            verify_where="model_name=?",
            verify_cols=("model_name", "champion_version", "champion_artifact_id", "promotion_evidence_json", "promoted_at", "updated_at"),
            verify_params=("XGBoost",),
            clock_columns=("promoted_at", "updated_at"),
        )
        self._run_key(
            "learning:write:9c212ce2c0699e7f",
            (promoted_at, "LightGBM"),
            verify_table="model_champion_history",
            verify_where="model_name=?",
            verify_cols=("event_id", "retired_at"),
            verify_params=("LightGBM",),
        )
        self._run_key(
            "learning:write:c8a68c7aa6fdf4c5",
            ("ev-bundle-lgb", "LightGBM", "v2", "LightGBM:v2:oof_full_fit_release", promoted_at, "LightGBM"),
            verify_table="model_champion_history",
            verify_where="event_id=?",
            verify_cols=("event_id", "model_name", "version", "artifact_id", "effective_at", "evidence_json"),
            verify_params=("ev-bundle-lgb",),
        )
        self._run_key(
            "learning:write:c8a68c7aa6fdf4c5",
            ("ev-bundle-xgb", "XGBoost", "v2", "XGBoost:v2:oof_full_fit_release", promoted_at, "LightGBM"),
            record_key=False,
        )
        self._run_key(
            "learning:write:7e4dfdda25cd6a55",
            ("ens-2",),
            verify_table="active8_ensemble_artifacts_v1",
            verify_where="artifact_id=?",
            verify_cols=("artifact_id", "state", "production_effect", "updated_at"),
            verify_params=("ens-1",),
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:8b730ded3149c9ab",
            ("ens-2", "tr-a8-2"),
            verify_table="active8_ensemble_artifacts_v1",
            verify_where="artifact_id=?",
            verify_cols=("artifact_id", "state", "production_effect", "updated_at"),
            verify_params=("ens-2",),
            clock_columns=("updated_at",),
        )
        self._run_key(
            "learning:write:5f467f0b80836f2c",
            ("ens-2", "coh-2", _h64("8"), _h64("9"), "bundle", "LightGBM"),
            verify_table="active8_ensemble_pointer_v1",
            verify_where="singleton_id=1",
            verify_cols=("singleton_id", "artifact_id", "cohort_id", "payload_checksum", "promotion_evidence_json", "promoted_at"),
            clock_columns=("promoted_at",),
        )
        self._run_key("learning:read:4ab02a23c11bd174", (promoted_at, "LightGBM", "XGBoost"), ordered=False)
        self._run_key("learning:read:0f692a491040ed10")

    def test_09_paired_nav_sequential_state_and_population(self) -> None:
        # 5 system_meta schema checks in paired_nav_sequential_state.py
        # 1) table presence
        self._run_key(
            "system_meta:read:5c4df9e429216c54",
            ("paired_nav_nominations_v1", "paired_nav_assessment_reservations_v1"),
            ordered=False,
        )
        # 2) table columns (SQLite PRAGMA table_info returns 6 cols including `name`; PG returns `name`)
        spec_cols = CATALOG["system_meta:read:8efcdc0f6a727a35"]
        self.executed_keys.add(spec_cols.statement_key)
        s_cols_d1, s_rows_d1, _ = self.runner._run_sqlite(spec_cols.d1_sql, ())
        _, p_rows_pg, _ = self.runner._run_pg(spec_cols.pg_sql, ("paired_nav_nominations_v1",))
        name_idx = s_cols_d1.index("name")
        self.assertEqual([r[name_idx] for r in s_rows_d1], [r[0] for r in p_rows_pg])

        # 3) unique index list + 4) index columns parity (set of unique column tuples!)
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
        self.assertTrue({("pair_id",), ("hypothesis_checksum",), ("family_id", "family_ordinal")} <= p_unique_tuples)

        # 5) immutability triggers check (exact trigger names + BEFORE UPDATE/DELETE/INSERT + error code!)
        spec_trigs = CATALOG["system_meta:read:5ff25474fa5146fc"]
        self.executed_keys.add(spec_trigs.statement_key)
        _, s_trigs, _ = self.runner._run_sqlite(spec_trigs.d1_sql, ("paired_nav_nominations_v1",))
        _, p_trigs, _ = self.runner._run_pg(spec_trigs.pg_sql, ("paired_nav_nominations_v1",))
        self.assertEqual({r[0] for r in s_trigs}, {r[0] for r in p_trigs})
        for tname, tsql in p_trigs:
            self.assertIn("nav_nomination_immutable", tsql, f"Trigger {tname} missing immutable error in PG16")

        # 9 learning statements in paired_nav_sequential_state.py
        self._run_key("learning:read:6e58c111ea78b3c4", ("pair-1", _h64("1")))
        self._run_key("learning:read:c715785b4ff5df4a", ("pair-1",))
        self._run_key("learning:read:0c53f23baed1076a", ("fam-1",))
        self._run_key(
            "learning:write:01d496080c307a7e",
            ("pair-2", _h64("2"), "fam-1", 2, "2026-12-20", "snap-ctx-2", "{}", _h64("b"), "fam-1", 1, "pair-2", _h64("2")),
            verify_table="paired_nav_nominations_v1",
            verify_where="pair_id=?",
            verify_cols=("pair_id", "hypothesis_checksum", "family_id", "family_ordinal", "payload_checksum"),
            verify_params=("pair-2",),
        )
        self._run_key("learning:read:f42fd0f0909afa9c", ("pair-2", _h64("2")))
        self._run_key("learning:read:d3bea4a0776d8a98", ("",))
        self._run_key("learning:read:f7a81fc9944932e7", ("", "", ""))
        self._run_key(
            "learning:write:1bc8b752a2ba747a",
            ("pair-1", "2026-12-20", 2, _h64("b"), "{}", _h64("c"), "pair-1", _h64("b")),
            verify_table="paired_nav_assessment_reservations_v1",
            verify_where="pair_id=? AND session_date=?",
            verify_cols=("pair_id", "session_date", "look_ordinal", "journal_checksum", "payload_checksum"),
            verify_params=("pair-1", "2026-12-20"),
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

    def test_10_all_133_catalog_statement_keys_executed_live(self) -> None:
        self.assertEqual(sorted(set(CATALOG.keys()) - self.executed_keys), [])
        self.assertEqual(self.executed_keys, COVERED_STATEMENT_KEYS)
        self.assertEqual(len(self.executed_keys), 133)


if __name__ == "__main__":
    unittest.main()
