#!/usr/bin/env python3
"""Card #954 (P1 learning Batch `954-ng-2`): Live PG16 parity, tie-breaker `enable_indexscan=off`
verification, Card #954 Item 1 (`strategyLearning.ts` `loadDecisionGrid` 2-conn PG16 race),
Card #954 Item 2 (live `DeadlockDetected` reproduction & unified ascending `learning:*` lock-order
verification across ALL 7 champion / NAV promotion callers in both A->B and B->A orderings),
and SPEC Rule #7 SHA-256 lockfile test.

Usage:
  SV_TEST_PG_DSN="postgresql://postgres@127.0.0.1:55526/sv_test_954_ng2" \
    python -m unittest scripts/cloudsql/tests/test_p1_learning_ng2_parity_live.py -v
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import threading
import unittest
from pathlib import Path
from typing import Any, Callable, Sequence

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import p1_learning_ng2_sql_catalog as cat  # noqa: E402
from pg_native_parity import (  # noqa: E402
    assert_safe_local_test_dsn,
    bootstrap_domain_schemas_for_parity,
    compare_result_sets,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)


LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_ng2_parity_sha_lock.json"

CATALOG_PRIMARY = cat.load_all_ng2_dual_sql(REPO_ROOT)
CATALOG_SECONDARY = cat.load_ng2_secondary_variants(REPO_ROOT)
CATALOG_ALL = [*CATALOG_PRIMARY, *CATALOG_SECONDARY]
CATALOG_BY_KEY = {item.statement_key: item for item in CATALOG_ALL}
COVERED_STATEMENT_IDS: frozenset[str] = frozenset(CATALOG_BY_KEY.keys())

_DOLLAR_PARAM_RE = re.compile(r"\$(\d+)")
_SINGLE_QUOTED_RE = re.compile(r"'(?:''|[^'])*'")


def _dollar_to_pyformat(sql: str, params: Sequence[Any]) -> tuple[str, list[Any]]:
    """Convert PostgreSQL `$1..$N` placeholders outside single-quoted strings to psycopg `%s`."""
    bound: list[Any] = []
    out: list[str] = []
    pos = 0
    for m in _SINGLE_QUOTED_RE.finditer(sql):
        chunk = sql[pos : m.start()]
        def _repl(pm: re.Match[str]) -> str:
            idx = int(pm.group(1))
            bound.append(params[idx - 1])
            return "%s"
        out.append(_DOLLAR_PARAM_RE.sub(_repl, chunk))
        out.append(m.group(0))
        pos = m.end()
    tail = sql[pos:]
    def _repl_tail(pm: re.Match[str]) -> str:
        idx = int(pm.group(1))
        bound.append(params[idx - 1])
        return "%s"
    out.append(_DOLLAR_PARAM_RE.sub(_repl_tail, tail))
    return "".join(out), bound


def _pg_exec_dollar(cur: Any, sql: str, params: Sequence[Any] = ()) -> None:
    if params:
        q, b = _dollar_to_pyformat(sql, params)
        cur.execute(q, b)
    else:
        cur.execute(sql)


def _fetch_pg(conn: Any, sql: str, params: Sequence[Any] = ()) -> tuple[list[str], list[tuple[Any, ...]]]:
    with conn.cursor() as cur:
        _pg_exec_dollar(cur, sql, params)
        cols = [d.name for d in (cur.description or [])]
        rows = cur.fetchall() if cur.description else []
    return cols, rows


def _fetch_d1(sconn: sqlite3.Connection, sql: str, params: Sequence[Any] = ()) -> tuple[list[str], list[tuple[Any, ...]]]:
    cur = sconn.execute(sql, list(params))
    cols = [d[0] for d in (cur.description or [])]
    rows = cur.fetchall() if cur.description else []
    return cols, rows


def _dual_insert(
    sconn: sqlite3.Connection,
    pg_conn: Any,
    table: str,
    cols: Sequence[str],
    rows: Sequence[Sequence[Any]],
) -> None:
    if not rows:
        return
    col_sql = ", ".join(cols)
    d1_ph = ", ".join("?" for _ in cols)
    pg_ph = ", ".join("%s" for _ in cols)
    sconn.executemany(f"INSERT INTO {table} ({col_sql}) VALUES ({d1_ph})", rows)
    with pg_conn.cursor() as cur:
        cur.executemany(f"INSERT INTO learning.{table} ({col_sql}) VALUES ({pg_ph})", rows)


class TestP1LearningNg2ParityLive(unittest.TestCase):
    dsn: str = ""
    pg_conn: Any = None
    sconn: sqlite3.Connection = None  # type: ignore[assignment]
    _immutable_seeded: bool = False

    @classmethod
    def setUpClass(cls) -> None:
        dsn = os.environ.get("SV_TEST_PG_DSN", "").strip()
        if not dsn:
            raise unittest.SkipTest("SV_TEST_PG_DSN not set; live PG16 parity skipped")
        assert_safe_local_test_dsn(dsn)
        import psycopg  # type: ignore[import-not-found]

        cls.dsn = dsn
        cls.pg_conn = psycopg.connect(dsn)
        cls.sconn = bootstrap_domain_schemas_for_parity("learning", cls.pg_conn, repo_root=REPO_ROOT)

        # Apply sv_compat 0001 precision fix if present
        fix_path = CLOUDSQL_DIR / "pg_migrations" / "sv_compat" / "0001_fix_sqlite_datetime_and_date_precision.sql"
        if fix_path.exists():
            with cls.pg_conn.cursor() as cur:
                cur.execute(fix_path.read_text(encoding="utf-8"))
            cls.pg_conn.commit()

        # Verify data_domain_control_revisions triggers exist in live PG16
        with cls.pg_conn.cursor() as cur:
            cur.execute("""
                SELECT COUNT(*)
                  FROM pg_trigger t
                  JOIN pg_class c ON c.oid = t.tgrelid
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = 'learning' AND NOT t.tgisinternal
                   AND t.tgname LIKE 'trg_%revision%'
            """)
            trg_cnt = int(cur.fetchone()[0])
            if trg_cnt < 12:
                raise RuntimeError(f"Expected >=12 learning control revision triggers, found {trg_cnt}")

    @classmethod
    def tearDownClass(cls) -> None:
        if cls.sconn is not None:
            cls.sconn.close()
        if cls.pg_conn is not None:
            cls.pg_conn.close()

    def _clear_tables(self, tables: Sequence[str]) -> None:
        for t in tables:
            self.sconn.execute(f"DELETE FROM {t}")
        self.sconn.commit()
        with self.pg_conn.cursor() as cur:
            for t in tables:
                cur.execute(f"DELETE FROM learning.{t}")
        self.pg_conn.commit()

    def _assert_read_parity(
        self,
        key: str,
        params: Sequence[Any] = (),
        *,
        order_sensitive: bool = True,
        expected_min_rows: int = 0,
        ignore_unaliased_guard_col: bool = False,
    ) -> list[tuple[Any, ...]]:
        item = CATALOG_BY_KEY[key]
        d1_cols, d1_rows = _fetch_d1(self.sconn, item.d1_sql, params)
        pg_cols, pg_rows = _fetch_pg(self.pg_conn, item.pg_sql, params)
        self.pg_conn.commit()
        if ignore_unaliased_guard_col:
            self.assertEqual(len(d1_cols), 1)
            self.assertEqual(len(pg_cols), 1)
            d1_cols = ["guard_ok"]
            pg_cols = ["guard_ok"]
        else:
            self.assertEqual(d1_cols, pg_cols, f"Column mismatch for {key}")
        self.assertGreaterEqual(len(pg_rows), expected_min_rows, f"Expected >= {expected_min_rows} rows for {key}")
        report = compare_result_sets(
            key, d1_cols, d1_rows, pg_cols, pg_rows, ordered=order_sensitive, allow_empty=(expected_min_rows == 0)
        )
        self.assertTrue(report.ok, f"Parity diffs for {key} ({item.pg_symbol}): {report.diffs}")
        return pg_rows

    def _seed_base_learning_fixtures(self) -> None:
        self._clear_tables([
            "active8_ensemble_pointer_v1",
            "active8_ensemble_artifacts_v1",
            "model_champion_history",
            "model_champion_pointers",
            "expected_return_artifact_payloads",
            "expected_return_owner_state_v2",
            "expected_return_forward_guard_state",
            "model_artifact_registry",
            "persona_opinions",
            "selection_reference_snapshots_v1",
            "strategy_label_matrix_v4",
            "strategy_label_matrix_runs_v4",
        ])

        ensemble_payload = json.dumps({
            "payload_checksum": "a" * 64,
            "model_order": ["LightGBM", "ExtraTrees", "TabM", "GNN"],
            "selected_models": ["LightGBM", "ExtraTrees"],
        }, sort_keys=True)
        cand_payload_1 = json.dumps({
            "payload_checksum": "b" * 64,
            "model_order": ["LightGBM", "ExtraTrees", "TabM", "GNN"],
        }, sort_keys=True)
        cand_payload_2 = json.dumps({
            "payload_checksum": "c" * 64,
            "model_order": ["LightGBM", "ExtraTrees", "TabM", "GNN"],
        }, sort_keys=True)

        _dual_insert(
            self.sconn, self.pg_conn,
            "active8_ensemble_artifacts_v1",
            [
                "artifact_id", "cohort_id", "training_run_id", "knowledge_cutoff_date",
                "schema_version", "payload_json", "payload_checksum", "base_artifact_set_checksum",
                "validation_decision", "validation_json", "archive_uri", "state",
                "production_effect", "created_at", "updated_at",
            ],
            [
                (
                    "ens:prod-1", "cohort-2026-12", "run-prod-1", "2026-12-20",
                    "active8-oof-ensemble-serving-artifact-v1", ensemble_payload, "a" * 64, "1" * 64,
                    "PASS", "{}", "gs://b/ens-prod-1.json", "production", 1,
                    "2026-12-20T08:00:00Z", "2026-12-20T08:00:00Z",
                ),
                (
                    "ens:cand-2", "cohort-2026-12", "run-cand-2", "2026-12-24",
                    "active8-oof-ensemble-serving-artifact-v1", cand_payload_2, "c" * 64, "2" * 64,
                    "PASS", "{}", "gs://b/ens-cand-2.json", "candidate", 0,
                    "2026-12-24T09:00:00Z", "2026-12-24T09:00:00Z",
                ),
                (
                    "ens:cand-1", "cohort-2026-12", "run-cand-1", "2026-12-24",
                    "active8-oof-ensemble-serving-artifact-v1", cand_payload_1, "b" * 64, "2" * 64,
                    "PASS", "{}", "gs://b/ens-cand-1.json", "candidate", 0,
                    "2026-12-24T09:00:00Z", "2026-12-24T09:00:00Z",
                ),
            ],
        )

        _dual_insert(
            self.sconn, self.pg_conn,
            "active8_ensemble_pointer_v1",
            [
                "singleton_id", "artifact_id", "cohort_id", "payload_checksum",
                "base_artifact_set_checksum", "promoted_at", "promotion_reason",
                "promotion_evidence_json",
            ],
            [
                (
                    1, "ens:prod-1", "cohort-2026-12", "a" * 64,
                    "1" * 64, "2026-12-20 08:05:00", "active8_ensemble_atomic_bundle", "{}",
                ),
            ],
        )

        _dual_insert(
            self.sconn, self.pg_conn,
            "model_artifact_registry",
            [
                "artifact_id", "model_name", "version", "candidate_type", "state",
                "artifact_path", "metadata_path", "training_run_id", "checksum",
                "source_run_date", "is_monthly", "offline_gate_status",
                "offline_gate_decision", "offline_gate_failed_gates",
                "offline_evidence_json", "live_gate_status", "live_evidence_json",
                "promotion_decision", "approval_state", "created_at", "updated_at",
            ],
            [
                (
                    "LightGBM:v1", "LightGBM", "v1", "oof_full_fit_release", "production",
                    "gs://b/lgbm", "gs://b/lgbm.json", "run-prod-1", "d" * 64,
                    "2026-12-20", 1, "passed", "PASS", "[]", "{}", "promoted", "{}",
                    "active8_bundle_promoted", "not_required", "2026-12-20 08:00:00", "2026-12-20 08:00:00",
                ),
                (
                    "ExtraTrees:v1", "ExtraTrees", "v1", "oof_full_fit_release", "production",
                    "gs://b/et", "gs://b/et.json", "run-prod-1", "e" * 64,
                    "2026-12-20", 1, "passed", "PASS", "[]", "{}", "promoted", "{}",
                    "active8_bundle_promoted", "not_required", "2026-12-20 08:00:00", "2026-12-20 08:00:00",
                ),
                (
                    "l4_alpha_ev:v1", "l4_alpha_ev", "v1", "l4_alpha_ev_refresh", "production",
                    "gs://b/l4", "gs://b/l4.json", "active8_oof:cohort-2026-12", "f" * 64,
                    "2026-12-20", 0, "passed", "PASS", "[]", "{}", "promoted", "{}",
                    "expected_return_owner_promoted", "not_required", "2026-12-20 08:00:00", "2026-12-20 08:00:00",
                ),
                (
                    "allocator_ev_fusion:v1", "allocator_ev_fusion", "v1", "allocator_ev_fusion_refresh", "production",
                    "gs://b/fus", "gs://b/fus.json", "active8_oof:cohort-2026-12", "0" * 64,
                    "2026-12-20", 0, "passed", "PASS", "[]", "{}", "promoted", "{}",
                    "expected_return_owner_promoted", "not_required", "2026-12-20 08:00:00", "2026-12-20 08:00:00",
                ),
                (
                    "opb_arm_prior:v1", "opb_arm_prior", "v1", "opb_arm_prior_refresh", "production",
                    "gs://b/opb", "gs://b/opb.json", "opb_arm_prior_refresh:2026-12-20:l4_alpha_ev", "9" * 64,
                    "2026-12-20", 0, "passed", "PASS", "[]", '{"schema_version":"opb-arm-prior-artifact-v3"}',
                    "promoted", "{}", "opb-nav-pointer-adoption-v1", "not_required",
                    "2026-12-20 08:00:00", "2026-12-20 08:00:00",
                ),
            ],
        )

        _dual_insert(
            self.sconn, self.pg_conn,
            "expected_return_artifact_payloads",
            [
                "artifact_id", "model_name", "model_version", "serving_mode",
                "artifact_json", "payload_checksum", "source_artifact_path",
                "source_artifact_checksum", "source_cohort_id", "created_at", "updated_at",
            ],
            [
                (
                    "l4_alpha_ev:v1", "l4_alpha_ev", "v1", "alpha",
                    '{"model_version":"v1"}', "1" * 64, "gs://b/l4", "f" * 64,
                    "cohort-2026-12", "2026-12-20 08:00:00", "2026-12-20 08:00:00",
                ),
                (
                    "allocator_ev_fusion:v1", "allocator_ev_fusion", "v1", "alpha",
                    '{"model_version":"v1"}', "2" * 64, "gs://b/fus", "0" * 64,
                    "cohort-2026-12", "2026-12-20 08:00:00", "2026-12-20 08:00:00",
                ),
            ],
        )

        _dual_insert(
            self.sconn, self.pg_conn,
            "expected_return_owner_state_v2",
            [
                "owner", "owner_state", "champion_artifact_id", "reason_code",
                "contract_manifest_version", "updated_at",
            ],
            [
                ("l4_alpha_ev", "learned_champion", "l4_alpha_ev:v1", "learned_champion_pointer_active", "v1", "2026-12-20 08:00:00"),
                ("allocator_ev_fusion", "learned_champion", "allocator_ev_fusion:v1", "learned_champion_pointer_active", "v1", "2026-12-20 08:00:00"),
            ],
        )

        _dual_insert(
            self.sconn, self.pg_conn,
            "expected_return_forward_guard_state",
            [
                "model_name", "artifact_id", "model_fingerprint", "model_version",
                "state", "evaluable_date_count", "degraded_streak", "recovery_streak",
                "last_prediction_date", "evidence_json", "created_at", "updated_at",
            ],
            [
                (
                    "allocator_ev_fusion", "allocator_ev_fusion:v1", "6" * 64, "v1",
                    "monitoring", 20, 0, 0, "2026-12-20", "{}", "2026-12-20 08:00:00", "2026-12-20 08:00:00",
                ),
            ],
        )

        _dual_insert(
            self.sconn, self.pg_conn,
            "model_champion_pointers",
            [
                "model_name", "champion_version", "champion_artifact_id",
                "rollback_version", "rollback_artifact_id", "promoted_at",
                "promotion_reason", "promotion_evidence_json", "updated_at",
            ],
            [
                ("LightGBM", "v1", "LightGBM:v1", None, None, "2026-12-20 08:00:00", "active8_bundle", "{}", "2026-12-20 08:00:00"),
                ("ExtraTrees", "v1", "ExtraTrees:v1", None, None, "2026-12-20 08:00:00", "active8_bundle", "{}", "2026-12-20 08:00:00"),
                ("l4_alpha_ev", "v1", "l4_alpha_ev:v1", None, None, "2026-12-20 08:00:00", "ev_nav", "{}", "2026-12-20 08:00:00"),
                ("allocator_ev_fusion", "v1", "allocator_ev_fusion:v1", None, None, "2026-12-20 08:00:00", "ev_nav", "{}", "2026-12-20 08:00:00"),
                ("opb_arm_prior", "v1", "opb_arm_prior:v1", None, None, "2026-12-20 08:00:00", "opb-nav-pointer-adoption-v1", '{"ok":true}', "2026-12-20 08:00:00"),
            ],
        )

        _dual_insert(
            self.sconn, self.pg_conn,
            "model_champion_history",
            [
                "event_id", "model_name", "version", "artifact_id",
                "effective_at", "retired_at", "source", "evidence_grade",
                "evidence_json", "created_at",
            ],
            [
                ("opb-nav:evt-1", "opb_arm_prior", "v1", "opb_arm_prior:v1", "2026-12-20 08:00:00", None, "model_champion_history", "exact", '{"ok":true}', "2026-12-20 08:00:00"),
                ("l4-nav:evt-1", "l4_alpha_ev", "v1", "l4_alpha_ev:v1", "2026-12-20 08:00:00", None, "model_champion_history", "exact", "{}", "2026-12-20 08:00:00"),
                ("fus-nav:evt-1", "allocator_ev_fusion", "v1", "allocator_ev_fusion:v1", "2026-12-20 08:00:00", None, "model_champion_history", "exact", "{}", "2026-12-20 08:00:00"),
            ],
        )

        if not type(self)._immutable_seeded:
            _dual_insert(
                self.sconn, self.pg_conn,
                "paired_nav_review_records_v1",
                [
                    "record_id", "record_kind", "protocol_id", "family_id",
                    "review_id", "as_of_date", "payload_checksum", "part_count", "created_at",
                ],
                [
                    ("rec-1", "review", "proto-1", "fam-1", "rev-1", "2026-12-24", "7" * 64, 2, "2026-12-24T08:00:00Z"),
                ],
            )
            # Insert part_no=2 BEFORE part_no=1 intentionally for out-of-order heap ctid test under enable_indexscan=off
            _dual_insert(
                self.sconn, self.pg_conn,
                "paired_nav_review_parts_v1",
                ["record_id", "part_no", "payload_text"],
                [
                    ("rec-1", 2, '{"part":2}'),
                    ("rec-1", 1, '{"part":1}'),
                ],
            )

            _dual_insert(
                self.sconn, self.pg_conn,
                "paired_nav_frozen_manifests_v1",
                [
                    "snapshot_id", "signal_date", "source_run_id", "frozen_at",
                    "payload_checksum", "part_count", "prospective", "snapshot_kind", "parent_snapshot_id",
                ],
                [
                    ("snap-1", "2026-12-23", "run-1", "2026-12-23T08:00:00Z", "8" * 64, 1, 1, "allocation_context", None),
                    ("snap-2", "2026-12-24", "run-2", "2026-12-24T08:00:00Z", "9" * 64, 1, 1, "allocation_context", None),
                    ("snap-3", "2026-12-25", "run-3", "2026-12-25T08:00:00Z", "a" * 64, 1, 1, "allocation_context", None),
                ],
            )

            _dual_insert(
                self.sconn, self.pg_conn,
                "paired_nav_lifecycle_closures_v1",
                [
                    "pair_id", "root_pair_id", "successor_pair_id", "successor_snapshot_id",
                    "transition_signal_date", "final_session_date", "payload_json",
                    "payload_checksum", "recorded_at",
                ],
                [
                    ("pair-closed-1", "pair-root-1", "pair-succ-1", "snap-2", "2026-12-24", "2026-12-24", "{}", "5" * 64, "2026-12-24T09:00:00Z"),
                ],
            )
            type(self)._immutable_seeded = True

        _dual_insert(
            self.sconn, self.pg_conn,
            "strategy_label_matrix_runs_v4",
            [
                "producer_run_id", "signal_date", "status", "reference_candidate_count",
                "strategy_count", "expected_cell_count", "persisted_cell_count",
                "strategy_registry_checksum", "labeler_version", "reference_contract_version",
                "created_at", "updated_at",
            ],
            [
                (
                    "run-grid-1", "2026-12-24", "ready", 2, 1, 2, 2,
                    "reg-chk-1", "strategy-labeler-v5", "selection-reference-snapshot-v3",
                    "2026-12-24 08:00:00", "2026-12-24 08:00:00",
                ),
            ],
        )
        _dual_insert(
            self.sconn, self.pg_conn,
            "selection_reference_snapshots_v1",
            [
                "signal_date", "symbol", "producer_run_id", "hard_gate_passed",
                "hard_gate_reason", "feature_available", "strategy_labeled",
                "strategy_selected", "selection_stage", "strategy_registry_checksum",
                "feature_contract_version", "strategy_matrix_status",
                "strategy_challenger_affinity_version", "created_at",
            ],
            [
                ("2026-12-24", "2330", "run-grid-1", 1, "passed", 1, 1, 1, "final_selection", "reg-chk-1", "selection-reference-snapshot-v3", "ready", None, "2026-12-24 08:00:00"),
                ("2026-12-24", "2317", "run-grid-1", 1, "passed", 1, 1, 0, "scoring", "reg-chk-1", "selection-reference-snapshot-v3", "ready", None, "2026-12-24 08:00:00"),
            ],
        )
        _dual_insert(
            self.sconn, self.pg_conn,
            "strategy_label_matrix_v4",
            [
                "signal_date", "symbol", "producer_run_id", "strategy_id", "strategy_version",
                "strategy_status", "alpha_bucket", "family_id", "production_owner",
                "strategy_hit", "evaluable", "weak_label", "affinity", "affinity_version",
                "match_strength", "threshold_margin", "affinity_evidence_count",
                "position_weight", "overlap", "label_reason", "labeler_version",
                "strategy_registry_checksum", "reference_contract_version", "created_at",
            ],
            [
                (
                    "2026-12-24", "2330", "run-grid-1", "strat_a", "v1",
                    "active", "momentum", "fam_a", 0, 1, 1, 0, 50.0, "aff-v1",
                    0.8, 0.2, 1, 0.5, 0, "ok", "strategy-labeler-v5",
                    "reg-chk-1", "selection-reference-snapshot-v3", "2026-12-24 08:00:00",
                ),
                (
                    "2026-12-24", "2317", "run-grid-1", "strat_a", "v1",
                    "active", "momentum", "fam_a", 0, 0, 1, 0, 0.0, "aff-v1",
                    0.1, -0.1, 0, 0.0, 0, "miss", "strategy-labeler-v5",
                    "reg-chk-1", "selection-reference-snapshot-v3", "2026-12-24 08:00:00",
                ),
            ],
        )

        self.sconn.commit()
        self.pg_conn.commit()

    def test_01_all_26_dual_sql_live_parity_and_explain(self) -> None:
        """Execute ALL 26 dual SQL pairs on SQLite and live PG16 + EXPLAIN (GENERIC_PLAN)."""
        self._seed_base_learning_fixtures()

        # 0. EXPLAIN (GENERIC_PLAN) on all 26 PG SQL statements
        with self.pg_conn.cursor() as cur:
            for item in CATALOG_ALL:
                cur.execute(f"EXPLAIN (GENERIC_PLAN) {item.pg_sql}")
                plan = cur.fetchall()
                self.assertTrue(len(plan) > 0, f"Empty generic plan for {item.statement_key}")
        self.pg_conn.commit()

        # 1. alpha_model_roster.py (ml-controller + ml-service)
        self._assert_read_parity("learning:read:0c347b1e225ead4c", expected_min_rows=1)
        self._assert_read_parity("learning:read:6ebd7717cb96f330", expected_min_rows=1)

        # Pointer / artifact checksum mismatch must stay visible (published_model_order() relies on it)
        for value in ("e" * 64, "a" * 64):
            self.sconn.execute("UPDATE active8_ensemble_pointer_v1 SET payload_checksum=? WHERE singleton_id=1", [value])
            self.sconn.commit()
            with self.pg_conn.cursor() as cur:
                cur.execute("UPDATE learning.active8_ensemble_pointer_v1 SET payload_checksum=%s WHERE singleton_id=1", [value])
            self.pg_conn.commit()
            for key in ("learning:read:0c347b1e225ead4c", "learning:read:6ebd7717cb96f330"):
                self._assert_read_parity(key, expected_min_rows=1)

        # Verify real published_model_order() executes cleanly against live PG16
        sys.path.insert(0, str(REPO_ROOT / "ml-controller"))
        from services.alpha_model_roster import (  # type: ignore[import-not-found]
            ALPHA_MODEL_ROSTER_PUBLISHED_ORDER_PG_SQL,
            published_model_order,
        )

        def _pg_roster_query(_d1_sql: str, _params: list[Any]) -> list[dict[str, Any]]:
            cols, rows = _fetch_pg(self.pg_conn, ALPHA_MODEL_ROSTER_PUBLISHED_ORDER_PG_SQL, [])
            self.pg_conn.commit()
            return [dict(zip(cols, r)) for r in rows]

        self.assertEqual(published_model_order(_pg_roster_query), ("LightGBM", "ExtraTrees", "TabM", "GNN"))

        # 2. paired_nav_l3_dispatch.py (2 stmts)
        self._assert_read_parity(
            "learning:read:28951e6732557b0f",
            ["2026-12-24T10:00:00Z", "2026-12-24"],
            expected_min_rows=2,
        )
        self._assert_read_parity(
            "learning:read:14a161ee5c856cd4",
            ["LightGBM:v1", "ExtraTrees:v1"],
            expected_min_rows=2,
        )

        # 3. persona_service.py write parity (insert + conflict update + A10 legacy_rowid invariant)
        item_p = CATALOG_BY_KEY["learning:write:9572e23fd39c80ef"]
        params_p1 = ["2026-12-24", "2330", "BUY", 0.8, "trust_5d=+500 P85", 0, "NEUTRAL", 0.0, "normal"]
        params_p2 = ["2026-12-24", "2330", "SELL", 0.6, "trust_5d=-400 P15", 1, "BUY", 0.7, "panic"]
        self.sconn.execute(item_p.d1_sql, params_p1)
        self.sconn.commit()
        with self.pg_conn.cursor() as cur:
            _pg_exec_dollar(cur, item_p.pg_sql, params_p1)
            cur.execute("SELECT legacy_rowid FROM learning.persona_opinions WHERE date='2026-12-24' AND symbol='2330'")
            rid_before = cur.fetchone()[0]
        self.pg_conn.commit()
        # Conflict update
        self.sconn.execute(item_p.d1_sql, params_p2)
        self.sconn.commit()
        with self.pg_conn.cursor() as cur:
            _pg_exec_dollar(cur, item_p.pg_sql, params_p2)
            cur.execute("SELECT legacy_rowid FROM learning.persona_opinions WHERE date='2026-12-24' AND symbol='2330'")
            rid_after = cur.fetchone()[0]
        self.pg_conn.commit()
        self.assertEqual(rid_before, rid_after, "A10 violation: legacy_rowid moved on persona_opinions conflict update")
        p_cols_sql = "date, symbol, trust_signal, trust_strength, trust_reason, trust_is_window_dress, retail_signal, retail_strength, retail_reason"
        d1_c, d1_r = _fetch_d1(self.sconn, f"SELECT {p_cols_sql} FROM persona_opinions ORDER BY date, symbol")
        pg_c, pg_r = _fetch_pg(self.pg_conn, f"SELECT {p_cols_sql} FROM learning.persona_opinions ORDER BY date, symbol")
        self.pg_conn.commit()
        self.assertTrue(compare_result_sets("persona_opinions", d1_c, d1_r, pg_c, pg_r, ordered=True).ok)

        # 4. active8_nav_adoption.py (12 primary + 2 secondary closure variants)
        for ptr_key in (
            "learning:read:4fe1d385a3e505cb",
            "learning:read:66909686e3200dca",
            "learning:read:b8629ff587474ef3",
            "learning:read:dd813e5c31311620",
        ):
            self._assert_read_parity(ptr_key, expected_min_rows=1)
        for art_key in (
            "learning:read:a7a666d703167389",
            "learning:read:2f5abfe1a3dbbe35",
            "learning:read:55adcd332637cbae",
        ):
            self._assert_read_parity(art_key, ["ens:prod-1"], expected_min_rows=1)
        self._assert_read_parity("learning:read:95ad94add5959d7e", ["LightGBM:v1", "ExtraTrees:v1"], expected_min_rows=2)
        self._assert_read_parity("learning:read:344b6c94a3eaf59c", ["LightGBM", "ExtraTrees"], expected_min_rows=2)
        self._assert_read_parity("learning:read:96e310c411b8e8da", ["rec-1"], expected_min_rows=2)
        self._assert_read_parity("learning:read:bfd27d2cf59f9e1d", ["2026-12-24"], expected_min_rows=1)
        self._assert_read_parity("learning:read:bfd27d2cf59f9e1d:closures", [], expected_min_rows=1)

        # Population guards: PASS case + FAIL abort case on BOTH SQLite and PG16
        self._assert_read_parity("learning:read:f5281522faf3aa18", ["2026-12-24", 2], expected_min_rows=1, ignore_unaliased_guard_col=True)
        self._assert_read_parity("learning:read:f5281522faf3aa18:closures", [1], expected_min_rows=1, ignore_unaliased_guard_col=True)
        for gkey, bad_params in (
            ("learning:read:f5281522faf3aa18", ["2026-12-24", 999]),
            ("learning:read:f5281522faf3aa18:closures", [999]),
        ):
            gitem = CATALOG_BY_KEY[gkey]
            with self.assertRaises(sqlite3.OperationalError):
                self.sconn.execute(gitem.d1_sql, bad_params).fetchall()
            with self.assertRaises(Exception) as pg_ctx:
                _fetch_pg(self.pg_conn, gitem.pg_sql, bad_params)
            self.pg_conn.rollback()
            self.assertIn("active8_nav_population_changed", str(pg_ctx.exception))

        # 5. opb_nav_control.py (3 primary + 2 JSON secondary: ev_fence & control_snapshot)
        self._assert_read_parity("learning:read:36e17cf724644198", expected_min_rows=2)
        self._assert_read_parity("learning:read:6582332439654f72", expected_min_rows=1)
        self._assert_read_parity("learning:read:1ca84aaf680be4d3", ["ens:prod-1"], expected_min_rows=1)
        self._assert_read_parity("learning:read:opb_nav_control_ev_fence_json", expected_min_rows=1)
        self._assert_read_parity("learning:read:opb_nav_control_snapshot_json", expected_min_rows=1)

        # Also test opb_nav_control_snapshot_json when history is empty (must return '[]', not NULL!)
        self.sconn.execute("DELETE FROM model_champion_history WHERE model_name='opb_arm_prior'")
        self.sconn.commit()
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM learning.model_champion_history WHERE model_name='opb_arm_prior'")
        self.pg_conn.commit()
        snap_rows = self._assert_read_parity("learning:read:opb_nav_control_snapshot_json", expected_min_rows=1)
        self.assertEqual(snap_rows[0][12], "[]")

        # 6. strategyLearning.ts loadDecisionGrid writes (Card #954 Item 1 — full-row parity!)
        item_m = CATALOG_BY_KEY["learning:write:432a6492c9c358fb"]
        m_params = [1, 75.0, "strategy-threshold-margin-affinity-v2", "2026-12-24", "run-grid-1", "strat_a", "v1"]
        self.sconn.execute(item_m.d1_sql, m_params)
        self.sconn.commit()
        with self.pg_conn.cursor() as cur:
            _pg_exec_dollar(cur, item_m.pg_sql, m_params)
        self.pg_conn.commit()
        d1_c, d1_r = _fetch_d1(
            self.sconn,
            "SELECT signal_date, symbol, producer_run_id, strategy_id, strategy_version, production_owner, challenger_affinity, challenger_affinity_version "
            "FROM strategy_label_matrix_v4 ORDER BY signal_date, symbol, producer_run_id, strategy_id, strategy_version",
        )
        pg_c, pg_r = _fetch_pg(
            self.pg_conn,
            "SELECT signal_date, symbol, producer_run_id, strategy_id, strategy_version, production_owner, challenger_affinity, challenger_affinity_version "
            "FROM learning.strategy_label_matrix_v4 ORDER BY signal_date, symbol, producer_run_id, strategy_id, strategy_version",
        )
        self.pg_conn.commit()
        self.assertTrue(compare_result_sets("loadDecisionGrid_matrix", d1_c, d1_r, pg_c, pg_r, ordered=True).ok)

        item_r = CATALOG_BY_KEY["learning:write:a9df8884cc9f99c8"]
        r_params = ["strategy-threshold-margin-affinity-v2", "2026-12-24", "run-grid-1"]
        self.sconn.execute(item_r.d1_sql, r_params)
        self.sconn.commit()
        with self.pg_conn.cursor() as cur:
            _pg_exec_dollar(cur, item_r.pg_sql, r_params)
        self.pg_conn.commit()
        d1_c, d1_r = _fetch_d1(
            self.sconn,
            "SELECT signal_date, symbol, producer_run_id, strategy_challenger_affinity_version "
            "FROM selection_reference_snapshots_v1 ORDER BY signal_date, symbol, producer_run_id",
        )
        pg_c, pg_r = _fetch_pg(
            self.pg_conn,
            "SELECT signal_date, symbol, producer_run_id, strategy_challenger_affinity_version "
            "FROM learning.selection_reference_snapshots_v1 ORDER BY signal_date, symbol, producer_run_id",
        )
        self.pg_conn.commit()
        self.assertTrue(compare_result_sets("loadDecisionGrid_ref", d1_c, d1_r, pg_c, pg_r, ordered=True).ok)

    def test_02_tie_breakers_under_enable_indexscan_off_ctid_perturbation_and_flip_red(self) -> None:
        """Verify tie-breakers match D1 under `enable_indexscan=off`, heap `ctid` perturbation, and flip RED."""
        self._seed_base_learning_fixtures()

        # Perturb heap ctid on tied rows (same created_at='2026-12-24T09:00:00Z' in active8_ensemble_artifacts_v1)
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE learning.active8_ensemble_artifacts_v1 SET archive_uri = 'gs://b/p1.json' WHERE artifact_id = 'ens:cand-1'")
            cur.execute("UPDATE learning.active8_ensemble_artifacts_v1 SET archive_uri = 'gs://b/ens-cand-1.json' WHERE artifact_id = 'ens:cand-1'")
        self.pg_conn.commit()

        # 1. paired_nav_l3_dispatch candidate ensembles: ORDER BY created_at ASC, artifact_id ASC
        disp_item = CATALOG_BY_KEY["learning:read:28951e6732557b0f"]
        d1_cols, d1_rows = _fetch_d1(self.sconn, disp_item.d1_sql, ["2026-12-24T10:00:00Z", "2026-12-24"])
        with self.pg_conn.cursor() as cur:
            cur.execute("SET LOCAL enable_indexscan = off")
            cur.execute("SET LOCAL enable_bitmapscan = off")
            _pg_exec_dollar(cur, disp_item.pg_sql, ["2026-12-24T10:00:00Z", "2026-12-24"])
            pg_rows = cur.fetchall()
            pg_cols = [d.name for d in cur.description]
        self.pg_conn.commit()
        self.assertEqual([r[0] for r in pg_rows], ["ens:cand-1", "ens:cand-2"])
        self.assertTrue(compare_result_sets("tie_dispatch", d1_cols, d1_rows, pg_cols, pg_rows, ordered=True).ok)

        # Flip mutation MUST fail RED
        flipped_sql = disp_item.pg_sql.replace("artifact_id ASC", "artifact_id DESC")
        self.assertNotEqual(flipped_sql, disp_item.pg_sql)
        _, flipped_rows = _fetch_pg(self.pg_conn, flipped_sql, ["2026-12-24T10:00:00Z", "2026-12-24"])
        self.pg_conn.commit()
        self.assertNotEqual([r[0] for r in flipped_rows], [r[0] for r in d1_rows])

        # 2. active8_nav_adoption review parts: ORDER BY part_no ASC under seq scan + flip RED
        parts_item = CATALOG_BY_KEY["learning:read:96e310c411b8e8da"]
        d1_cols, d1_rows = _fetch_d1(self.sconn, parts_item.d1_sql, ["rec-1"])
        with self.pg_conn.cursor() as cur:
            cur.execute("SET LOCAL enable_indexscan = off")
            cur.execute("SET LOCAL enable_bitmapscan = off")
            _pg_exec_dollar(cur, parts_item.pg_sql, ["rec-1"])
            pg_rows = cur.fetchall()
            pg_cols = [d.name for d in cur.description]
        self.pg_conn.commit()
        self.assertEqual([r[1] for r in pg_rows], [1, 2])
        self.assertTrue(compare_result_sets("tie_review_parts", d1_cols, d1_rows, pg_cols, pg_rows, ordered=True).ok)
        _, flipped_parts = _fetch_pg(self.pg_conn, parts_item.pg_sql.replace("part_no ASC", "part_no DESC"), ["rec-1"])
        self.pg_conn.commit()
        self.assertNotEqual([r[1] for r in flipped_parts], [r[1] for r in d1_rows])

    def test_03_item1_load_decision_grid_two_conn_race(self) -> None:
        """Card #954 Item 1: projection (header -> matrix -> references) vs an evidence publisher that writes the
        SAME rows in the opposite order (references -> header, the order of `selectionReferenceEvidence.ts`).
        The two flows are identical with and without lock: without it PG16 raises `DeadlockDetected`, with it
        both commit one after the other, whichever starts first."""
        import psycopg  # type: ignore[import-not-found]

        locks = cat.load_ng2_lock_sql()["strategy_learning_v5_projection"]
        update_matrix_sql = CATALOG_BY_KEY["learning:write:432a6492c9c358fb"].pg_sql
        update_ref_sql = CATALOG_BY_KEY["learning:write:a9df8884cc9f99c8"].pg_sql
        header_sql = "UPDATE learning.strategy_label_matrix_runs_v4 SET summary_version = NULL WHERE producer_run_id = $1 AND signal_date = $2"
        run, day = "run-grid-1", "2026-12-24"

        flows: dict[str, dict[str, list[tuple[str, list[Any]]]]] = {
            "projection": {
                "lock": [
                    (locks["timeout"], []),
                    (locks["advisory"], [run]),
                    (locks["row_lock_header"], [run, day]),
                    (locks["row_lock_matrix_cells"], [day, run, "strat_a", "v1"]),
                    (locks["row_lock_references"], [day, run]),
                ],
                "writes": [
                    (header_sql, [run, day]),
                    (update_matrix_sql, [1, 70.0, "projection", day, run, "strat_a", "v1"]),
                    (update_ref_sql, ["projection", day, run]),
                ],
            },
            "publisher": {
                "lock": [(locks["timeout"], []), (locks["advisory"], [run])],
                "writes": [(update_ref_sql, ["publisher", day, run]), (header_sql, [run, day])],
            },
        }

        def _exec(conn: Any, steps: Sequence[tuple[str, list[Any]]]) -> None:
            with conn.cursor() as cur:
                for sql, params in steps:
                    _pg_exec_dollar(cur, sql, params)

        def _race(first: str, second: str, use_lock: bool) -> tuple[list[BaseException], bool]:
            self._seed_base_learning_fixtures()
            errors: list[BaseException] = []
            second_started = threading.Event()
            with psycopg.connect(self.dsn) as c1, psycopg.connect(self.dsn) as c2:
                if use_lock:
                    _exec(c1, flows[first]["lock"])
                _exec(c1, flows[first]["writes"][:1])

                def _run_second() -> None:
                    try:
                        if use_lock:
                            second_started.set()
                            _exec(c2, flows[second]["lock"])
                        _exec(c2, flows[second]["writes"][:1])
                        second_started.set()
                        _exec(c2, flows[second]["writes"][1:])
                        c2.commit()
                    except BaseException as exc:  # noqa: BLE001
                        errors.append(exc)
                        c2.rollback()

                t = threading.Thread(target=_run_second)
                t.start()
                self.assertTrue(second_started.wait(5.0))
                t.join(timeout=0.4)
                waited = t.is_alive()
                try:
                    _exec(c1, flows[first]["writes"][1:])
                    c1.commit()
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)
                    c1.rollback()
                t.join(timeout=10.0)
                self.assertFalse(t.is_alive())
            return errors, waited

        for first, second in (("projection", "publisher"), ("publisher", "projection")):
            errors, _ = _race(first, second, use_lock=False)
            self.assertTrue(
                any(isinstance(e, psycopg.errors.DeadlockDetected) for e in errors),
                f"{first}->{second} without lock must deadlock, got {errors}",
            )
            errors, waited = _race(first, second, use_lock=True)
            self.assertEqual(errors, [], f"{first}->{second} with lock")
            self.assertTrue(waited, f"{first}->{second}: second writer must wait")
            with self.pg_conn.cursor() as cur:
                cur.execute("SELECT DISTINCT strategy_challenger_affinity_version FROM learning.selection_reference_snapshots_v1 WHERE producer_run_id=%s", [run])
                self.assertEqual(cur.fetchall(), [(second,)])
                cur.execute("SELECT DISTINCT challenger_affinity_version FROM learning.strategy_label_matrix_v4 WHERE producer_run_id=%s", [run])
                self.assertEqual(cur.fetchall(), [("projection",)])
            self.pg_conn.commit()

    def _seed_champion_race_rows(self) -> None:
        self._seed_base_learning_fixtures()
        # Add candidate artifacts ready for promotion + strategy/route tables
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM learning.strategy_atomic_nav_adoptions_v1")
            cur.execute("DELETE FROM learning.strategy_spec_registry")
            cur.execute("DELETE FROM learning.strategy_route_calibration_head_v1")
            cur.execute("DELETE FROM learning.strategy_route_calibration_runs_v1")
            cur.execute("""
                INSERT INTO learning.model_artifact_registry (
                  artifact_id, model_name, version, candidate_type, state, checksum,
                  source_run_date, is_monthly, offline_gate_status, offline_gate_decision,
                  offline_gate_failed_gates, offline_evidence_json, live_gate_status,
                  live_evidence_json, promotion_decision, approval_state, created_at, updated_at
                ) VALUES
                  ('l4_alpha_ev:v2','l4_alpha_ev','v2','l4_alpha_ev_refresh','offline_passed','1111111111111111111111111111111111111111111111111111111111111111','2026-12-24',0,'passed','PASS','[]','{}','not_started','{}','not_evaluated','not_required','2026-12-24 08:00:00','2026-12-24 08:00:00'),
                  ('allocator_ev_fusion:v2','allocator_ev_fusion','v2','allocator_ev_fusion_refresh','offline_passed','2222222222222222222222222222222222222222222222222222222222222222','2026-12-24',0,'passed','PASS','[]','{}','not_started','{}','not_evaluated','not_required','2026-12-24 08:00:00','2026-12-24 08:00:00'),
                  ('opb_arm_prior:v2','opb_arm_prior','v2','opb_arm_prior_refresh','offline_passed','3333333333333333333333333333333333333333333333333333333333333333','2026-12-24',0,'passed','PASS','[]','{}','not_started','{}','not_evaluated','not_required','2026-12-24 08:00:00','2026-12-24 08:00:00'),
                  ('LightGBM:v2','LightGBM','v2','oof_full_fit_release','offline_passed','4444444444444444444444444444444444444444444444444444444444444444','2026-12-24',1,'passed','PASS','[]','{}','not_started','{}','not_evaluated','not_required','2026-12-24 08:00:00','2026-12-24 08:00:00')
            """)
            cur.execute("""
                INSERT INTO learning.strategy_spec_registry (
                  strategy_id, version, name, status, owner, alpha_bucket, family_id, variant_id,
                  owner_type, promotion_status, supported_regimes_json, thesis, thresholds_json,
                  risk_notes_json, source_refs_json, created_by, created_at, updated_at
                ) VALUES
                  ('s_inc','v1','Incumbent','active','strategy','mom','fam','v1','strategy','production','["all"]','t','{}','[]','[]','test','2026-12-20 08:00:00','2026-12-20 08:00:00'),
                  ('s_cand','v2','Candidate','candidate','strategy','mom','fam','v2','strategy','candidate','["all"]','t','{}','[]','[]','test','2026-12-24 08:00:00','2026-12-24 08:00:00')
            """)
            cur.execute("""
                INSERT INTO learning.strategy_route_calibration_runs_v1 (
                  run_id, artifact_version, as_of_date, status, candidate_route_version,
                  route_floor, sample_count, date_count, gate_json
                ) VALUES ('route-run-0','strategy-route-nav-adoption-v1','2026-12-20','promoted','v1',NULL,10,10,'{}')
            """)
            cur.execute("""
                INSERT INTO learning.strategy_route_calibration_head_v1 (
                  singleton_id, run_id, artifact_version, candidate_route_version, route_floor, promoted_at
                ) VALUES (1,'route-run-0','strategy-route-nav-adoption-v1','v1',NULL,'2026-12-20T08:00:00Z')
            """)
        self.pg_conn.commit()

    def test_04_item2_deadlock_reproduction_and_unified_lock_fix_matrix(self) -> None:
        """Card #954 Item 2:
        Part A: Empirically reproduce live PG16 `DeadlockDetected` (40P01) under PR #930's `FOR SHARE`-only
        lock protocol via real `learning.data_domain_control_revisions` triggers across control-table callers.
        Part B: Prove 0 deadlocks + strict serialization in BOTH A->B and B->A orderings across ALL 9 caller
        pairs using the real unified ascending `learning:*` lock plans from `pairedNavPromotionContext.ts`
        and `model_artifact_registry.py`."""
        import psycopg  # type: ignore[import-not-found]

        locks = cat.load_ng2_lock_sql()
        ssot = locks["paired_nav_promotion_ssot"]
        mar_locks = locks["model_artifact_registry"]
        a8_locks = locks["active8_nav_adoption"]

        def _exec_plan(conn: Any, plan: list[dict[str, Any]]) -> None:
            with conn.cursor() as cur:
                for step in plan:
                    _pg_exec_dollar(cur, step["sql"], step["params"])

        def _exec_py_plan(conn: Any, plan: list[tuple[str, str, list[str]]]) -> None:
            with conn.cursor() as cur:
                for _, sql, params in plan:
                    _pg_exec_dollar(cur, sql, params)

        # ── PART A: Reproduce REAL `DeadlockDetected` under old `FOR SHARE`-only protocol ──
        def _reproduce_deadlock(name: str, tx1_fn: Callable[[Any, threading.Barrier], None], tx2_fn: Callable[[Any, threading.Barrier], None]) -> None:
            self._seed_champion_race_rows()
            barrier = threading.Barrier(2, timeout=5.0)
            caught: list[BaseException] = []

            def _run(fn: Callable[[Any, threading.Barrier], None]) -> None:
                with psycopg.connect(self.dsn) as conn:
                    try:
                        with conn.cursor() as cur:
                            cur.execute("SET LOCAL lock_timeout = '5s'")
                        fn(conn, barrier)
                        conn.commit()
                    except BaseException as exc:  # noqa: BLE001
                        caught.append(exc)
                        conn.rollback()

            t1 = threading.Thread(target=_run, args=(tx1_fn,))
            t2 = threading.Thread(target=_run, args=(tx2_fn,))
            t1.start()
            t2.start()
            t1.join(timeout=10.0)
            t2.join(timeout=10.0)
            self.assertFalse(t1.is_alive() or t2.is_alive(), f"{name}: thread hung")
            deadlocks = [e for e in caught if isinstance(e, psycopg.errors.DeadlockDetected)]
            self.assertTrue(
                len(deadlocks) >= 1,
                f"{name}: expected DeadlockDetected under FOR SHARE-only protocol, got errors={caught}",
            )

        # Deadlock 1: Fusion (`FOR SHARE` on l4_alpha_ev) vs L4 (`UPDATE model_artifact_registry` -> `UPDATE model_champion_pointers`)
        def _dl1_fusion(conn: Any, b: threading.Barrier) -> None:
            with conn.cursor() as cur:
                cur.execute("SELECT singleton_id FROM learning.active8_ensemble_pointer_v1 WHERE singleton_id = 1 FOR SHARE")
                cur.execute("SELECT model_name FROM learning.model_champion_pointers WHERE model_name IN ('allocator_ev_fusion', 'l4_alpha_ev') ORDER BY model_name ASC FOR SHARE")
            b.wait()
            with conn.cursor() as cur:
                cur.execute("UPDATE learning.model_artifact_registry SET state='production' WHERE artifact_id='allocator_ev_fusion:v2'")

        def _dl1_l4(conn: Any, b: threading.Barrier) -> None:
            with conn.cursor() as cur:
                cur.execute("UPDATE learning.model_artifact_registry SET state='production' WHERE artifact_id='l4_alpha_ev:v2'")
            b.wait()
            with conn.cursor() as cur:
                cur.execute("UPDATE learning.model_champion_pointers SET champion_artifact_id='l4_alpha_ev:v2' WHERE model_name='l4_alpha_ev'")

        _reproduce_deadlock("Fusion_FOR_SHARE_vs_L4_promote", _dl1_fusion, _dl1_l4)

        # Deadlock 2: opbNavPublication (`FOR SHARE` on l4_alpha_ev) vs L4 promote
        def _dl2_opb(conn: Any, b: threading.Barrier) -> None:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_xact_lock(hashtextextended('learning:model_champion_pointer:opb_arm_prior', 0))")
                cur.execute("SELECT singleton_id FROM learning.active8_ensemble_pointer_v1 WHERE singleton_id = 1 FOR SHARE")
                cur.execute("SELECT model_name FROM learning.model_champion_pointers WHERE model_name IN ('l4_alpha_ev', 'opb_arm_prior') ORDER BY model_name ASC FOR SHARE")
            b.wait()
            with conn.cursor() as cur:
                cur.execute("UPDATE learning.model_artifact_registry SET state='production' WHERE artifact_id='opb_arm_prior:v2'")

        _reproduce_deadlock("opbNavPublication_FOR_SHARE_vs_L4_promote", _dl2_opb, _dl1_l4)

        # Deadlock 3: opbNavPublication (`FOR SHARE` on active8_ensemble_pointer_v1) vs active8_bundle_promotion
        def _dl3_bundle(conn: Any, b: threading.Barrier) -> None:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_xact_lock(hashtextextended('learning:active8_bundle_promotion', 0))")
                cur.execute("UPDATE learning.model_artifact_registry SET state='production' WHERE artifact_id='LightGBM:v2'")
            b.wait()
            with conn.cursor() as cur:
                cur.execute("UPDATE learning.active8_ensemble_pointer_v1 SET artifact_id='ens:cand-1' WHERE singleton_id=1")

        _reproduce_deadlock("opbNavPublication_FOR_SHARE_vs_active8_bundle", _dl2_opb, _dl3_bundle)

        # Deadlock 4: opbNavRetirement (writes history BEFORE registry) vs L4 promote (writes registry BEFORE history)
        def _dl4_opb_retire(conn: Any, b: threading.Barrier) -> None:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_xact_lock(hashtextextended('learning:model_champion_pointer:opb_arm_prior', 0))")
                cur.execute("UPDATE learning.model_champion_history SET retired_at='2026-12-24 09:00:00' WHERE model_name='opb_arm_prior' AND retired_at IS NULL")
            b.wait()
            with conn.cursor() as cur:
                cur.execute("UPDATE learning.model_artifact_registry SET state='shadowing' WHERE artifact_id='opb_arm_prior:v1'")

        def _dl4_l4_hist(conn: Any, b: threading.Barrier) -> None:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_xact_lock(hashtextextended('learning:model_champion_pointer:l4_alpha_ev', 0))")
                cur.execute("UPDATE learning.model_artifact_registry SET state='production' WHERE artifact_id='l4_alpha_ev:v2'")
            b.wait()
            with conn.cursor() as cur:
                cur.execute("UPDATE learning.model_champion_history SET retired_at='2026-12-24 09:00:00' WHERE model_name='l4_alpha_ev' AND retired_at IS NULL")

        _reproduce_deadlock("opbNavRetirement_vs_L4_reverse_revision_trigger", _dl4_opb_retire, _dl4_l4_hist)

        # ── PART B: Unified Ascending Lock Order across ALL 9 caller pairs (BOTH A->B and B->A) ──
        def _make_caller(kind: str) -> Callable[[Any], Callable[[], None]]:
            if kind == "expected_return_l4":
                def start(conn: Any) -> Callable[[], None]:
                    _exec_plan(conn, ssot["plans"]["expected_return_l4"])
                    def finish() -> None:
                        with conn.cursor() as cur:
                            cur.execute("UPDATE learning.model_artifact_registry SET state='archived' WHERE model_name='l4_alpha_ev' AND state='production' AND artifact_id<>'l4_alpha_ev:v2'")
                            cur.execute("UPDATE learning.model_artifact_registry SET state='production' WHERE artifact_id='l4_alpha_ev:v2'")
                            cur.execute("UPDATE learning.model_champion_pointers SET champion_version='v2', champion_artifact_id='l4_alpha_ev:v2' WHERE model_name='l4_alpha_ev'")
                            cur.execute("UPDATE learning.model_champion_history SET retired_at='2026-12-24 10:00:00' WHERE model_name='l4_alpha_ev' AND retired_at IS NULL")
                    return finish
                return start

            if kind == "expected_return_fusion":
                def start(conn: Any) -> Callable[[], None]:
                    _exec_plan(conn, ssot["plans"]["expected_return_fusion"])
                    def finish() -> None:
                        with conn.cursor() as cur:
                            cur.execute("UPDATE learning.model_artifact_registry SET state='archived' WHERE model_name='allocator_ev_fusion' AND state='production' AND artifact_id<>'allocator_ev_fusion:v2'")
                            cur.execute("UPDATE learning.model_artifact_registry SET state='production' WHERE artifact_id='allocator_ev_fusion:v2'")
                            cur.execute("UPDATE learning.model_champion_pointers SET champion_version='v2', champion_artifact_id='allocator_ev_fusion:v2' WHERE model_name='allocator_ev_fusion'")
                            cur.execute("UPDATE learning.model_champion_history SET retired_at='2026-12-24 10:00:00' WHERE model_name='allocator_ev_fusion' AND retired_at IS NULL")
                    return finish
                return start

            if kind == "opb_nav_publication":
                def start(conn: Any) -> Callable[[], None]:
                    _exec_plan(conn, ssot["plans"]["opb_nav_publication"])
                    def finish() -> None:
                        with conn.cursor() as cur:
                            cur.execute("UPDATE learning.model_artifact_registry SET state='archived' WHERE model_name='opb_arm_prior' AND state='production' AND artifact_id<>'opb_arm_prior:v2'")
                            cur.execute("UPDATE learning.model_artifact_registry SET state='production' WHERE artifact_id='opb_arm_prior:v2'")
                            cur.execute("UPDATE learning.model_champion_pointers SET champion_version='v2', champion_artifact_id='opb_arm_prior:v2' WHERE model_name='opb_arm_prior'")
                            cur.execute("UPDATE learning.model_champion_history SET retired_at='2026-12-24 10:00:00' WHERE model_name='opb_arm_prior' AND retired_at IS NULL")
                    return finish
                return start

            if kind == "opb_nav_retirement":
                def start(conn: Any) -> Callable[[], None]:
                    _exec_plan(conn, ssot["plans"]["opb_nav_retirement"])
                    def finish() -> None:
                        with conn.cursor() as cur:
                            cur.execute("UPDATE learning.model_champion_history SET retired_at='2026-12-24 10:05:00' WHERE model_name='opb_arm_prior' AND retired_at IS NULL")
                            cur.execute("UPDATE learning.model_artifact_registry SET state='shadowing' WHERE artifact_id='opb_arm_prior:v1'")
                            cur.execute("DELETE FROM learning.model_champion_pointers WHERE model_name='opb_arm_prior' AND champion_artifact_id='opb_arm_prior:v1'")
                    return finish
                return start

            if kind == "strategy_atomic_nav_adoption":
                def start(conn: Any) -> Callable[[], None]:
                    _exec_plan(conn, ssot["plans"]["strategy_atomic_nav_adoption"])
                    def finish() -> None:
                        with conn.cursor() as cur:
                            cur.execute("UPDATE learning.strategy_spec_registry SET status='active', promotion_status='production' WHERE strategy_id='s_cand' AND version='v2'")
                            cur.execute("UPDATE learning.strategy_spec_registry SET status='candidate', promotion_status='candidate' WHERE strategy_id='s_inc' AND version='v1'")
                    return finish
                return start

            if kind == "strategy_route_nav_adoption":
                def start(conn: Any) -> Callable[[], None]:
                    _exec_plan(conn, ssot["plans"]["strategy_route_nav_adoption"])
                    def finish() -> None:
                        with conn.cursor() as cur:
                            cur.execute("INSERT INTO learning.strategy_route_calibration_runs_v1 (run_id, artifact_version, as_of_date, status, candidate_route_version, route_floor, sample_count, date_count, gate_json) VALUES ('route-run-1','strategy-route-nav-adoption-v1','2026-12-24','promoted','v2',NULL,20,20,'{}') ON CONFLICT (run_id) DO NOTHING")
                            cur.execute("UPDATE learning.strategy_route_calibration_head_v1 SET run_id='route-run-1', candidate_route_version='v2' WHERE singleton_id=1")
                    return finish
                return start

            if kind == "active8_bundle_promotion":
                def start(conn: Any) -> Callable[[], None]:
                    _exec_py_plan(conn, mar_locks["plan_bundle"])
                    with conn.cursor() as cur:
                        _pg_exec_dollar(cur, mar_locks["row_lock_active8_pointer"])
                    def finish() -> None:
                        with conn.cursor() as cur:
                            cur.execute("UPDATE learning.model_artifact_registry SET state='production' WHERE artifact_id='LightGBM:v2'")
                            cur.execute("UPDATE learning.model_champion_pointers SET champion_version='v2', champion_artifact_id='LightGBM:v2' WHERE model_name='LightGBM'")
                            cur.execute("UPDATE learning.active8_ensemble_pointer_v1 SET artifact_id='ens:cand-1', payload_checksum='" + "b" * 64 + "' WHERE singleton_id=1")
                    return finish
                return start

            if kind == "model_single_promotion":
                def start(conn: Any) -> Callable[[], None]:
                    _exec_py_plan(conn, mar_locks["plan_single"])
                    def finish() -> None:
                        with conn.cursor() as cur:
                            cur.execute("UPDATE learning.model_artifact_registry SET state='production' WHERE artifact_id='LightGBM:v2'")
                            cur.execute("UPDATE learning.model_champion_pointers SET champion_version='v2', champion_artifact_id='LightGBM:v2' WHERE model_name='LightGBM'")
                    return finish
                return start

            raise ValueError(f"Unknown caller kind: {kind}")

        caller_pairs = [
            ("expected_return_fusion", "expected_return_l4"),
            ("opb_nav_publication", "expected_return_l4"),
            ("opb_nav_publication", "expected_return_fusion"),
            ("opb_nav_publication", "active8_bundle_promotion"),
            ("opb_nav_retirement", "expected_return_l4"),
            ("strategy_atomic_nav_adoption", "active8_bundle_promotion"),
            ("strategy_route_nav_adoption", "active8_bundle_promotion"),
            ("strategy_atomic_nav_adoption", "strategy_route_nav_adoption"),
            ("model_single_promotion", "active8_bundle_promotion"),
        ]

        for a_name, b_name in caller_pairs:
            for first_name, second_name in ((a_name, b_name), (b_name, a_name)):
                self._seed_champion_race_rows()
                first_fn = _make_caller(first_name)
                second_fn = _make_caller(second_name)
                errors: list[BaseException] = []

                with psycopg.connect(self.dsn) as c1, psycopg.connect(self.dsn) as c2:
                    finish1 = first_fn(c1)

                    def _run_second() -> None:
                        try:
                            finish2 = second_fn(c2)
                            finish2()
                            c2.commit()
                        except BaseException as exc:  # noqa: BLE001
                            errors.append(exc)
                            c2.rollback()

                    t = threading.Thread(target=_run_second)
                    t.start()
                    t.join(timeout=0.4)
                    waited = t.is_alive()
                    finish1()
                    c1.commit()
                    t.join(timeout=10.0)
                    self.assertFalse(t.is_alive(), f"Hung on unified pair {first_name} -> {second_name}")

                self.assertEqual(
                    errors, [],
                    f"Unified lock order FAILED for {first_name} -> {second_name}: {errors}",
                )
                self.assertTrue(
                    waited,
                    f"Second caller did NOT serialize cleanly for {first_name} -> {second_name}",
                )

        # Also test active8_nav_adoption population guard (FOR SHARE) + concurrent manifest insert
        self._seed_champion_race_rows()
        pop_guard_sql = CATALOG_BY_KEY["learning:read:f5281522faf3aa18"].pg_sql
        with psycopg.connect(self.dsn) as c1, psycopg.connect(self.dsn) as c2:
            # Conn 1 checks count (=2), then Conn 2 inserts a 3rd manifest before Conn 1 runs population guard
            with c2.cursor() as cur:
                cur.execute("""
                    INSERT INTO learning.paired_nav_frozen_manifests_v1
                      (snapshot_id, signal_date, source_run_id, frozen_at, payload_checksum, part_count, prospective, snapshot_kind)
                    VALUES ('snap-race', '2026-12-24', 'run-race', '2026-12-24T09:30:00Z', 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', 1, 1, 'allocation_context')
                """)
            c2.commit()
            with c1.cursor() as cur:
                _pg_exec_dollar(cur, a8_locks["timeout"])
                _pg_exec_dollar(cur, a8_locks["active8_bundle"])
                _pg_exec_dollar(cur, a8_locks["manifests_share"], ["2026-12-24"])
                with self.assertRaises(Exception) as exc_ctx:
                    _pg_exec_dollar(cur, pop_guard_sql, ["2026-12-24", 2])
                self.assertIn("active8_nav_population_changed", str(exc_ctx.exception))
            c1.rollback()

    def test_06_every_row_lock_constant_locks_exactly_the_declared_rows(self) -> None:
        """Execute every production `*_FOR_SHARE_*` / `*_ROW_LOCK_*` constant and ask a second connection
        (`SKIP LOCKED`) which rows are really held, and in which mode."""
        import psycopg  # type: ignore[import-not-found]

        self._seed_champion_race_rows()
        with self.pg_conn.cursor() as cur:
            cur.execute("""
                INSERT INTO learning.model_champion_history (event_id, model_name, version, artifact_id, effective_at, retired_at, source, evidence_grade, evidence_json)
                VALUES ('opb-nav:evt-0','opb_arm_prior','v0','opb_arm_prior:v0','2026-12-01 08:00:00','2026-12-20 08:00:00','model_champion_history','exact','{}')
            """)
            cur.execute("""
                INSERT INTO learning.model_artifact_registry (
                  artifact_id, model_name, version, candidate_type, state, checksum, source_run_date, is_monthly, offline_gate_status,
                  offline_gate_decision, offline_gate_failed_gates, offline_evidence_json, live_gate_status, live_evidence_json,
                  promotion_decision, approval_state, created_at, updated_at)
                SELECT 'opb_arm_prior:v0', model_name, 'v0', candidate_type, 'archived', checksum, source_run_date, is_monthly, offline_gate_status,
                       offline_gate_decision, offline_gate_failed_gates, offline_evidence_json, live_gate_status, live_evidence_json,
                       promotion_decision, approval_state, created_at, updated_at
                  FROM learning.model_artifact_registry WHERE artifact_id = 'opb_arm_prior:v1'
            """)
            cur.execute("UPDATE learning.strategy_spec_registry SET status = 'retired' WHERE strategy_id = 's_inc'")
        self.pg_conn.commit()

        locks = cat.load_ng2_lock_sql()
        ptr, champ = ("active8_ensemble_pointer_v1", "singleton_id"), ("model_champion_pointers", "model_name")
        reg, hist = ("model_artifact_registry", "artifact_id"), ("model_champion_history", "event_id")
        day, run = "2026-12-24", "run-grid-1"
        opb3 = {"allocator_ev_fusion", "l4_alpha_ev", "opb_arm_prior"}
        cases: list[tuple[str, str, tuple[str, str], list[Any], set[Any]]] = [
            ("active8_nav_adoption", "active8_share", ptr, [], {1}),
            ("active8_nav_adoption", "review_record_share", ("paired_nav_review_records_v1", "record_id"), ["rec-1"], {"rec-1"}),
            ("active8_nav_adoption", "manifests_share", ("paired_nav_frozen_manifests_v1", "snapshot_id"), ["2026-12-23"], {"snap-1"}),
            ("active8_nav_adoption", "closures_share", ("paired_nav_lifecycle_closures_v1", "pair_id"), [], {"pair-closed-1"}),
            ("model_artifact_registry", "row_lock_active8_pointer", ptr, [], {1}),
            ("model_artifact_registry", "row_lock_registry", reg, ["opb_arm_prior", "opb_arm_prior:v2"], {"opb_arm_prior:v1", "opb_arm_prior:v2"}),
            ("model_artifact_registry", "row_lock_history", hist, ["opb_arm_prior"], {"opb-nav:evt-1"}),
            ("expected_return_serving", "active8_share", ptr, [], {1}),
            ("expected_return_serving", "pointers_share", champ, ["allocator_ev_fusion"], {"allocator_ev_fusion", "l4_alpha_ev"}),
            ("opb_nav_publication", "active8_share", ptr, [], {1}),
            ("opb_nav_publication", "pointers_share", champ, [], opb3),
            ("opb_nav_publication", "row_lock_registry", reg, ["opb_arm_prior", "opb_arm_prior:v2"], {"opb_arm_prior:v1", "opb_arm_prior:v2"}),
            ("opb_nav_publication", "row_lock_history", hist, ["opb_arm_prior"], {"opb-nav:evt-1"}),
            ("opb_nav_retirement", "active8_share", ptr, [], {1}),
            ("opb_nav_retirement", "pointers_share", champ, [], opb3),
            ("opb_nav_retirement", "row_lock_registry", reg, ["opb_arm_prior:v1"], {"opb_arm_prior:v1"}),
            ("opb_nav_retirement", "row_lock_history", hist, ["opb_arm_prior"], {"opb-nav:evt-1"}),
            ("strategy_atomic_nav_adoption", "active8_share", ptr, [], {1}),
            ("strategy_atomic_nav_adoption", "pointers_share", champ, [], {"l4_alpha_ev"}),
            ("strategy_atomic_nav_adoption", "row_lock_registry", ("strategy_spec_registry", "strategy_id"), [], {"s_cand"}),
            ("strategy_route_nav_adoption", "active8_share", ptr, [], {1}),
            ("strategy_route_nav_adoption", "pointers_share", champ, [], {"l4_alpha_ev"}),
            ("strategy_route_nav_adoption", "row_lock_head", ("strategy_route_calibration_head_v1", "singleton_id"), [], {1}),
            ("strategy_learning_v5_projection", "row_lock_header", ("strategy_label_matrix_runs_v4", "producer_run_id"), [run, day], {run}),
            ("strategy_learning_v5_projection", "row_lock_matrix_cells", ("strategy_label_matrix_v4", "symbol"), [day, run, "strat_a", "v1"], {"2317", "2330"}),
            ("strategy_learning_v5_projection", "row_lock_references", ("selection_reference_snapshots_v1", "symbol"), [day, run], {"2317", "2330"}),
        ]
        declared = {
            (caller, name)
            for caller, values in locks.items()
            for name, value in values.items()
            if isinstance(value, str) and re.search(r"\bFOR (?:SHARE|UPDATE)\b", value)
            and caller != "paired_nav_promotion_ssot"
        }
        self.assertEqual({(c, n) for c, n, *_ in cases}, declared, "every row-lock constant needs a case here")

        with psycopg.connect(self.dsn) as c1, psycopg.connect(self.dsn) as c2:
            def _free(table: str, pk: str, mode: str) -> set[Any]:
                with c2.cursor() as cur:
                    cur.execute(f"SELECT {pk} FROM learning.{table} FOR {mode} SKIP LOCKED")
                    rows = {r[0] for r in cur.fetchall()}
                c2.rollback()
                return rows

            for caller, name, (table, pk), params, expected in cases:
                with self.subTest(caller=caller, name=name):
                    everything = _free(table, pk, "UPDATE")
                    with c1.cursor() as cur:
                        _pg_exec_dollar(cur, locks[caller][name], params)
                        returned = cur.rowcount
                    self.assertEqual(returned, len(expected))
                    self.assertEqual(everything - _free(table, pk, "UPDATE"), expected)
                    exclusive = name.startswith("row_lock_")
                    self.assertEqual(everything - _free(table, pk, "SHARE"), expected if exclusive else set())
                    c1.rollback()

    def test_05_spec_rule_7_parity_sha_lockfile(self) -> None:
        pairs = cat.build_ng2_sha_lock_entries(REPO_ROOT)
        if os.environ.get("SV_UPDATE_PARITY_SHA_LOCK") == "1":
            write_parity_sha_lockfile(LOCKFILE_PATH, pairs)
        errs = verify_parity_sha_lockfile(LOCKFILE_PATH, pairs)
        self.assertEqual(errs, [], f"SHA lockfile mismatch: {errs}")


if __name__ == "__main__":
    unittest.main()
