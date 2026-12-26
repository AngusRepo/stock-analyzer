"""Card #952 (SPEC 12/25): Fail-closed Live PostgreSQL 16.16 vs SQLite Row-for-Row Parity Suite.

Verifies EVERY SINGLE ONE of:
  - All 7 static formal-flow untranslatable learning statements (SPEC.md)
  - All 6 dynamic formal-flow untranslatable learning statements discovered in the 121+ audit
  on BOTH SQLite and real PostgreSQL 16.16 across:
  - insert, update, delete, 0-row no-op, rerun/idempotency, NULL values, Chinese UTF-8 JSON
  - UPDATE missing row in PG -> enqueues exact PK into `sv_mirror.reconcile_queue_v1` (`row_image_update_missing`)
  - Concurrent out-of-order writes on the same PK (SPEC #8) -> caught by `pg_mirror.parity`!

Requires `CLOUDSQL_TEST_PG_DSN` pointing to an ephemeral local PostgreSQL 16.16 database
with `LC_COLLATE='C'` (fail-closed: never silently skips).
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import unittest
from pathlib import Path
from typing import Any

import psycopg

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import build_pg_ddl as bpd  # noqa: E402
import schema_logical as sl  # noqa: E402
from pg_mirror import apply as pg_apply  # noqa: E402
from pg_mirror import hook as pg_hook  # noqa: E402
from pg_mirror import parity as pg_parity  # noqa: E402
from services.row_image_sql import RowImageSpec  # noqa: E402


def _norm_val(v: Any) -> Any:
    if isinstance(v, float):
        return round(v, 10)
    return v


class TestCard952SameTimeWriteLivePg16(unittest.TestCase):
    dsn: str
    sqlite_conn: sqlite3.Connection
    pg_conn: psycopg.Connection

    @classmethod
    def setUpClass(cls) -> None:
        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        if not dsn:
            raise AssertionError(
                "FAIL-CLOSED (Card #952): CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 parity tests!"
            )
        import pg_catalog_diff as pcd

        pcd.assert_safe_local_test_dsn(dsn)
        cls.dsn = dsn

        # Build canonical PG learning schema from learning.sql + sv_mirror schema
        learning_sql = (REPO_ROOT / "worker" / "domain-schemas" / "learning.sql").read_text(encoding="utf-8-sig")
        cls.sqlite_conn = sqlite3.connect(":memory:")
        cls.sqlite_conn.row_factory = sqlite3.Row
        cls.sqlite_conn.executescript(learning_sql)

        logical = sl.extract_logical_from_repo("learning", rev="HEAD", repo_root=REPO_ROOT)
        excl = bpd.load_exclusions()
        bundle = bpd.build_domain_ddl_bundle(logical, exclusions=excl)
        mirror_sql = (CLOUDSQL_DIR / "pg_mirror_schema.sql").read_text(encoding="utf-8")

        cls.pg_conn = psycopg.connect(dsn)
        cls.pg_conn.autocommit = True
        with cls.pg_conn.cursor() as cur:
            cur.execute('DROP SCHEMA IF EXISTS "learning" CASCADE')
            cur.execute("DROP SCHEMA IF EXISTS sv_compat CASCADE")
            cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")
            for fname in (
                "00_schema_compat.sql",
                "10_tables.sql",
                "20_indexes.sql",
                "30_foreign_keys.sql",
            ):
                cur.execute(bundle[fname])
            cur.execute(mirror_sql)
        cls.pg_conn.autocommit = False

    @classmethod
    def tearDownClass(cls) -> None:
        if getattr(cls, "pg_conn", None) is not None:
            cls.pg_conn.close()
        if getattr(cls, "sqlite_conn", None) is not None:
            cls.sqlite_conn.close()

    def _new_pg_conn(self) -> psycopg.Connection:
        return psycopg.connect(self.dsn)

    def _assert_table_exact_parity(self, table: str, order_by: str) -> list[dict[str, Any]]:
        scur = self.sqlite_conn.execute(f'SELECT * FROM "{table}" ORDER BY {order_by}')
        cols = [d[0] for d in scur.description]
        s_rows = [{c: _norm_val(r[c]) for c in cols} for r in scur.fetchall()]

        with self._new_pg_conn() as pconn, pconn.cursor() as pcur:
            cols_sql = ", ".join(f'"{c}"' for c in cols)
            pcur.execute(f'SELECT {cols_sql} FROM "learning"."{table}" ORDER BY {order_by}')
            p_rows = [{c: _norm_val(v) for c, v in zip(cols, row)} for row in pcur.fetchall()]

        self.assertEqual(
            p_rows,
            s_rows,
            f"PG16 != SQLite for table {table}!\nSQLite={s_rows}\nPG16={p_rows}",
        )
        return s_rows

    def _exec_returning_and_apply(
        self,
        flush_id: str,
        sql: str,
        params: list[Any],
        spec: RowImageSpec,
    ) -> tuple[list[dict[str, Any]], pg_apply.ApplyResult]:
        ret_sql = pg_hook.build_returning_sql(sql, spec)
        cur = self.sqlite_conn.execute(ret_sql, params)
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        self.sqlite_conn.commit()
        entry = {
            "seq": 1,
            "group": "g0",
            "type": "row_image",
            "op": spec.op,
            "table": spec.table,
            "pk": list(spec.pk),
            "columns": list(spec.columns),
            **({"conflict_keys": list(spec.conflict_keys)} if spec.conflict_keys else {}),
            "rows": rows,
            "d1_meta": {"changes": len(rows), "last_row_id": None},
        }
        res = pg_apply.apply_flush(
            {"flush_id": flush_id, "source": "test:card952", "entries": [entry]},
            conn_factory=self._new_pg_conn,
            write_outbox_on_failure=False,
        )
        self.assertEqual(res.status, "applied", f"apply_flush failed for {flush_id}: {res}")
        return rows, res

    def _seed_both(self, sql: str, params: list[Any], flush_id: str) -> None:
        cur = self.sqlite_conn.execute(sql, params)
        changes = int(cur.rowcount if cur.rowcount >= 0 else 0)
        last_id = cur.lastrowid
        self.sqlite_conn.commit()
        res = pg_apply.apply_flush(
            {
                "flush_id": flush_id,
                "source": "test:seed",
                "entries": [
                    {
                        "seq": 1,
                        "group": "seed",
                        "sql": sql,
                        "params": params,
                        "d1_meta": {"changes": changes, "last_row_id": last_id},
                    }
                ],
            },
            conn_factory=self._new_pg_conn,
            write_outbox_on_failure=False,
        )
        self.assertEqual(res.status, "applied", f"seed failed {flush_id}: {res}")
        self.assertEqual(res.unsupported_count, 0)

    def test_01_static1_config_pool_parameter_candidate_evidence_delete_pg16(self) -> None:
        """Static #1: ml-controller/routers/config_pool.py:375 (DELETE with json_extract)."""
        self._seed_both(
            "INSERT INTO parameter_candidate_evidence (candidate_id, evidence_type, decision, evidence_json, promotion_packet_id, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            ["cand-a", "candidate_specific_validation", "PASS", '{"validation_run_id":"vr-1","note":"中文保留"}', None, "2026-12-20 00:00:00"],
            "seed-s1-1",
        )
        self._seed_both(
            "INSERT INTO parameter_candidate_evidence (candidate_id, evidence_type, decision, evidence_json, promotion_packet_id, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            ["cand-a", "candidate_specific_validation", "FAIL", '{"validation_run_id":"vr-2"}', "pkt-2", "2026-12-20 00:00:01"],
            "seed-s1-2",
        )
        spec = RowImageSpec(op="delete", table="parameter_candidate_evidence", pk=("id",))
        sql = (
            "DELETE FROM parameter_candidate_evidence "
            "WHERE candidate_id = ? AND evidence_type = ? "
            "AND json_extract(evidence_json, '$.validation_run_id') = ?"
        )
        rows, res = self._exec_returning_and_apply("s1-del-1", sql, ["cand-a", "candidate_specific_validation", "vr-1"], spec)
        self.assertEqual(len(rows), 1)
        self.assertEqual(res.pg_changes, 1)
        # 0-row rerun (idempotent)
        rows0, res0 = self._exec_returning_and_apply("s1-del-noop", sql, ["cand-a", "candidate_specific_validation", "vr-1"], spec)
        self.assertEqual(len(rows0), 0)
        self.assertEqual(res0.pg_changes, 0)
        remaining = self._assert_table_exact_parity("parameter_candidate_evidence", "id")
        self.assertEqual(len(remaining), 1)
        self.assertEqual(remaining[0]["promotion_packet_id"], "pkt-2")

    def test_02_static2_s12_replay_cold_rewards_insert_pg16(self) -> None:
        """Static #2: worker/src/lib/retentionS12ReplayRelease.ts:53."""
        detail = json.dumps(
            {
                "schema_version": "s12-replay-trade-outcome-v3",
                "observation_kind": "executed",
                "replay_diagnostics": {
                    "outcome_known_date": "2026-12-25",
                    "replay_engine_signature": "引擎v3-繁中",
                },
            },
            ensure_ascii=False,
        )
        self.sqlite_conn.execute(
            "INSERT INTO s12_replay_trade_outcomes (id, symbol, signal_date, trade_date, setup_id, pnl_pct, sample_eligible, source, detail_json) "
            "VALUES (10, '2330', '2026-12-20', '2026-12-21', 'setup-1', 0.025, 1, 's12_multisession_structure_replay_v3', ?)",
            [detail],
        )
        self.sqlite_conn.execute(
            "INSERT INTO s12_replay_trade_outcomes (id, symbol, signal_date, trade_date, setup_id, pnl_pct, sample_eligible, source, detail_json) "
            "VALUES (11, '2317', '2026-12-20', '2026-12-21', 'setup-1', -0.01, 1, 's12_multisession_structure_replay_v3', ?)",
            [detail],
        )
        self.sqlite_conn.commit()
        sql = """INSERT INTO s12_replay_cold_rewards_v1
          (artifact_id,signal_date,outcome_known_date,engine_signature,samples,hits,reward_sum)
          SELECT ?,o.signal_date,date(json_extract(o.detail_json,'$.replay_diagnostics.outcome_known_date')),
            json_extract(o.detail_json,'$.replay_diagnostics.replay_engine_signature'),COUNT(*),
            SUM(CASE WHEN CAST(o.pnl_pct AS REAL)-(?/10000.0)>0 THEN 1 ELSE 0 END),
            SUM(CAST(o.pnl_pct AS REAL)-(?/10000.0))
          FROM s12_replay_trade_outcomes o JOIN json_each(?) j ON o.id=json_extract(j.value,'$.id')
          WHERE o.signal_date IS NOT NULL AND date(o.signal_date) IS NOT NULL
            AND o.sample_eligible=1 AND o.source='s12_multisession_structure_replay_v3' AND o.pnl_pct IS NOT NULL
            AND json_extract(o.detail_json,'$.schema_version')='s12-replay-trade-outcome-v3'
            AND json_extract(o.detail_json,'$.observation_kind')='executed'
            AND json_extract(o.detail_json,'$.replay_diagnostics.replay_engine_signature') IS NOT NULL
            AND date(json_extract(o.detail_json,'$.replay_diagnostics.outcome_known_date')) IS NOT NULL
          GROUP BY o.signal_date,date(json_extract(o.detail_json,'$.replay_diagnostics.outcome_known_date')),
            json_extract(o.detail_json,'$.replay_diagnostics.replay_engine_signature')"""
        spec = RowImageSpec(
            op="insert",
            table="s12_replay_cold_rewards_v1",
            pk=("artifact_id", "signal_date", "outcome_known_date", "engine_signature"),
            columns=("artifact_id", "signal_date", "outcome_known_date", "engine_signature", "samples", "hits", "reward_sum"),
        )
        self._seed_both(
            "INSERT INTO learning_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count) "
            "VALUES ('art-1', 'src-chk', 's12_replay_trade_outcomes', 2)",
            [],
            "seed-s2-rel",
        )
        self._seed_both(
            "INSERT INTO s12_replay_cold_batches_v1 (artifact_id, source_checksum, row_count, rows_checksum, projection_artifact_id, projection_key, projection_checksum, projection_bytes, cost_bps) "
            "VALUES ('art-1', 'src-chk', 2, 'rows-chk', 'proj-1', 'proj-key', 'proj-chk', 128, 18.0)",
            [],
            "seed-s2-batch",
        )
        rows, res = self._exec_returning_and_apply("s2-ins-1", sql, ["art-1", 18, 18, '[{"id":10},{"id":11}]'], spec)
        self.assertEqual(len(rows), 1)
        self.assertEqual(res.pg_changes, 1)
        # 0-row case (empty json_each)
        rows0, res0 = self._exec_returning_and_apply("s2-ins-noop", sql, ["art-empty", 18, 18, "[]"], spec)
        self.assertEqual(len(rows0), 0)
        self.assertEqual(res0.pg_changes, 0)
        # Duplicate flush_id idempotency
        dup = pg_apply.apply_flush(
            {"flush_id": "s2-ins-1", "source": "test:card952", "entries": [{"seq": 1, "type": "row_image", "op": "insert", "table": spec.table, "pk": list(spec.pk), "columns": list(spec.columns), "rows": rows}]},
            conn_factory=self._new_pg_conn,
            write_outbox_on_failure=False,
        )
        self.assertEqual(dup.status, "duplicate")
        synced = self._assert_table_exact_parity("s12_replay_cold_rewards_v1", "artifact_id, signal_date, outcome_known_date, engine_signature")
        self.assertEqual(synced[0]["samples"], 2)
        self.assertEqual(synced[0]["hits"], 1)

    def test_03_static3_meta_shadow_cold_stats_insert_upsert_pg16(self) -> None:
        """Static #3: worker/src/lib/retentionSourceRelease.ts:26."""
        self.sqlite_conn.execute(
            "INSERT INTO meta_shadow_decisions (decision_id, business_date, policy_id, counterfactual_reward, created_at) "
            "VALUES ('md-1', '2026-10-01', 'pol-中文', 0.125, '2026-10-01 09:00:00')"
        )
        self.sqlite_conn.execute(
            "INSERT INTO meta_shadow_decisions (decision_id, business_date, policy_id, counterfactual_reward, created_at) "
            "VALUES ('md-2', '2026-10-02', 'pol-中文', NULL, '2026-10-02 09:00:00')"
        )
        self.sqlite_conn.commit()
        rowids = [r[0] for r in self.sqlite_conn.execute("SELECT rowid FROM meta_shadow_decisions ORDER BY rowid").fetchall()]
        sql = """INSERT INTO meta_shadow_cold_stats_v1
            (policy_id, archived_samples, reward_count, reward_sum, latest_decision_at, updated_at)
          SELECT policy_id, COUNT(*), COUNT(counterfactual_reward), COALESCE(SUM(counterfactual_reward), 0), MAX(created_at), CURRENT_TIMESTAMP
            FROM meta_shadow_decisions WHERE rowid IN (SELECT value FROM json_each(?)) GROUP BY policy_id
          ON CONFLICT(policy_id) DO UPDATE SET
            archived_samples = meta_shadow_cold_stats_v1.archived_samples + excluded.archived_samples,
            reward_count = meta_shadow_cold_stats_v1.reward_count + excluded.reward_count,
            reward_sum = meta_shadow_cold_stats_v1.reward_sum + excluded.reward_sum,
            latest_decision_at = CASE
              WHEN meta_shadow_cold_stats_v1.latest_decision_at IS NULL THEN excluded.latest_decision_at
              WHEN excluded.latest_decision_at IS NULL THEN meta_shadow_cold_stats_v1.latest_decision_at
              WHEN excluded.latest_decision_at > meta_shadow_cold_stats_v1.latest_decision_at THEN excluded.latest_decision_at
              ELSE meta_shadow_cold_stats_v1.latest_decision_at
            END,
            updated_at = CURRENT_TIMESTAMP"""
        spec = RowImageSpec(
            op="insert",
            table="meta_shadow_cold_stats_v1",
            pk=("policy_id",),
            columns=("policy_id", "archived_samples", "reward_count", "reward_sum", "latest_decision_at", "updated_at"),
        )
        # First insert (1 row)
        self._exec_returning_and_apply("s3-ins-1", sql, [json.dumps([rowids[0]])], spec)
        self._assert_table_exact_parity("meta_shadow_cold_stats_v1", "policy_id")
        # Second upsert accumulates existing row + NULL reward!
        self._exec_returning_and_apply("s3-ins-2", sql, [json.dumps([rowids[1]])], spec)
        rows = self._assert_table_exact_parity("meta_shadow_cold_stats_v1", "policy_id")
        self.assertEqual(rows[0]["archived_samples"], 2)
        self.assertEqual(rows[0]["reward_count"], 1)

    def test_04_static4_strategy_policy_state_upsert_pg16(self) -> None:
        """Static #4: worker/src/lib/strategyLearning.ts:3771."""
        sql = """INSERT INTO strategy_policy_state (
            policy_id, version, status, strategy_weights_json, threshold_deltas_json, evidence_json, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(policy_id) DO UPDATE SET
            version=excluded.version, status=excluded.status,
            strategy_weights_json=excluded.strategy_weights_json,
            threshold_deltas_json=excluded.threshold_deltas_json,
            evidence_json=excluded.evidence_json, updated_at=excluded.updated_at
          WHERE COALESCE(json_extract(strategy_policy_state.evidence_json, '$.date'), '')
            <= json_extract(excluded.evidence_json, '$.date')"""
        spec = RowImageSpec(
            op="insert",
            table="strategy_policy_state",
            pk=("policy_id",),
            columns=("policy_id", "version", "status", "strategy_weights_json", "threshold_deltas_json", "evidence_json", "updated_at"),
        )
        # Insert
        self._exec_returning_and_apply("s4-1", sql, ["p1", "v1", "active", '{"s1":0.5}', '{}', '{"date":"2026-12-20","msg":"中文v1"}', "2026-12-20T00:00:00Z"], spec)
        # Stale date -> 0 rows!
        r_stale, res_stale = self._exec_returning_and_apply("s4-stale", sql, ["p1", "v0", "active", '{}', '{}', '{"date":"2026-12-19"}', "2026-12-19T00:00:00Z"], spec)
        self.assertEqual(len(r_stale), 0)
        self.assertEqual(res_stale.pg_changes, 0)
        # Newer date -> updates!
        self._exec_returning_and_apply("s4-2", sql, ["p1", "v2", "active", '{"s1":0.8}', '{"t":1}', '{"date":"2026-12-21","msg":"中文v2"}', "2026-12-21T00:00:00Z"], spec)
        rows = self._assert_table_exact_parity("strategy_policy_state", "policy_id")
        self.assertEqual(rows[0]["version"], "v2")

    def test_05_static5_and_dyn9_matrix_projection_and_run_summary_pg16(self) -> None:
        """Static #5: strategyLearning.ts:5230 + Dynamic #9: strategyLabelMatrixRunSummary.ts:52."""
        self._seed_both(
            "INSERT INTO strategy_label_matrix_runs_v4 (producer_run_id, signal_date, status, reference_candidate_count, strategy_count, expected_cell_count, persisted_cell_count, strategy_registry_checksum, labeler_version, reference_contract_version, created_at, updated_at) "
            "VALUES (?, ?, 'ready', 2, 1, 2, 2, 'chk', 'v4', 'rc-v4', '2026-12-20 00:00:00', '2026-12-20 00:00:00')",
            ["run-m1", "2026-12-20"],
            "seed-s5-run",
        )
        for sym, hit, strength in [("2330", 1, 0.87654), ("2317", 0, None)]:
            self._seed_both(
                "INSERT INTO strategy_label_matrix_v4 (signal_date, symbol, producer_run_id, strategy_id, strategy_version, strategy_status, alpha_bucket, family_id, production_owner, strategy_hit, evaluable, weak_label, affinity, match_strength, threshold_margin, affinity_evidence_count, position_weight, challenger_affinity, challenger_affinity_version, overlap, labeler_version, strategy_registry_checksum, reference_contract_version, created_at) "
                "VALUES ('2026-12-20', ?, 'run-m1', 's1', 'v1', 'active', 'momentum', 'fam-1', 0, ?, 1, 0.5, 0.5, COALESCE(?, 0.0), 0.1, 1, 0.1, 0, 'old', 0.0, 'v4', 'chk', 'rc-v4', '2026-12-20 00:00:00')",
                [sym, hit, strength],
                f"seed-s5-cell-{sym}",
            )

        # Static #5: UPDATE strategy_label_matrix_v4 with 2-arg MIN/MAX + ROUND
        sql5 = """UPDATE strategy_label_matrix_v4
             SET production_owner=?,
                 challenger_affinity=CASE
                   WHEN evaluable=1 AND strategy_hit=1
                   THEN ROUND(MIN(100.0, MAX(0.0, COALESCE(match_strength, 0) * ?)), 3)
                   ELSE 0
                 END,
                 challenger_affinity_version=?
           WHERE signal_date=? AND producer_run_id=? AND strategy_id=? AND strategy_version=?"""
        spec5 = RowImageSpec(
            op="update",
            table="strategy_label_matrix_v4",
            pk=("signal_date", "symbol", "producer_run_id", "strategy_id", "strategy_version"),
            columns=("production_owner", "challenger_affinity", "challenger_affinity_version"),
        )
        rows5, res5 = self._exec_returning_and_apply("s5-upd-1", sql5, [1, 150.0, "chal-v2", "2026-12-20", "run-m1", "s1", "v1"], spec5)
        self.assertEqual(len(rows5), 2)
        self.assertEqual(res5.pg_changes, 2)
        self._assert_table_exact_parity("strategy_label_matrix_v4", "signal_date, symbol, producer_run_id, strategy_id, strategy_version")

        # Dynamic #9: UPDATE strategy_label_matrix_runs_v4 tuple SET
        sql9 = """UPDATE strategy_label_matrix_runs_v4 AS mr
           SET (summary_matrix_rows, summary_contract_rows, summary_evaluable_rows,
                summary_matched_rows, summary_threshold_evidence_rows,
                summary_challenger_projection_rows, summary_projected_threshold_rows,
                summary_version) = (
             SELECT COUNT(*), COUNT(*),
                    COALESCE(SUM(CASE WHEN m.evaluable=1 THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN m.evaluable=1 AND m.strategy_hit=1 THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN m.evaluable=1 AND m.strategy_hit=1 AND m.affinity_evidence_count>0 THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN m.challenger_affinity_version=? THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN m.evaluable=1 AND m.strategy_hit=1 AND m.affinity_evidence_count>0 AND m.challenger_affinity_version=? THEN 1 ELSE 0 END), 0),
                    ?
               FROM strategy_label_matrix_v4 m
              WHERE m.signal_date=mr.signal_date AND m.producer_run_id=mr.producer_run_id
           )
         WHERE mr.producer_run_id=? AND mr.signal_date=? AND mr.status='ready'"""
        spec9 = RowImageSpec(
            op="update",
            table="strategy_label_matrix_runs_v4",
            pk=("producer_run_id",),
            columns=(
                "summary_matrix_rows", "summary_contract_rows", "summary_evaluable_rows",
                "summary_matched_rows", "summary_threshold_evidence_rows",
                "summary_challenger_projection_rows", "summary_projected_threshold_rows",
                "summary_version",
            ),
        )
        rows9, res9 = self._exec_returning_and_apply("d9-upd-1", sql9, ["chal-v2", "chal-v2", "sum-v1", "run-m1", "2026-12-20"], spec9)
        self.assertEqual(len(rows9), 1)
        self.assertEqual(res9.pg_changes, 1)
        synced9 = self._assert_table_exact_parity("strategy_label_matrix_runs_v4", "producer_run_id")
        self.assertEqual(synced9[0]["summary_matrix_rows"], 2)
        self.assertEqual(synced9[0]["summary_matched_rows"], 1)

    def test_06_static6_static7_dyn10_dyn12_strategy_decision_log_all_paths_pg16(self) -> None:
        """Static #6 (strategyLearning:5374), Static #7 (strategyNeutralRelabel:1670),
        Dynamic #10 (grid repair INSERT), Dynamic #12 (auditJsonArchive scrub UPDATE)."""
        # Dynamic #10: INSERT INTO strategy_decision_log ... SELECT ... MIN/MAX + json_object
        self._seed_both(
            "INSERT INTO selection_reference_snapshots_v1 (signal_date, symbol, producer_run_id, stock_id, name, market_segment, sector, hard_gate_passed, hard_gate_reason, feature_available, strategy_labeled, strategy_selected, ml_selected, l4_selected, ev_owner_available, final_signal, selection_stage, allocation_selected, strategy_labeler_version, strategy_registry_checksum, feature_contract_version, created_at) "
            "VALUES ('2026-12-20', '2330', 'run-m1', 1, '台積電', 'TWSE', '電子', 1, 'ok', 1, 1, 1, 1, 1, 1, 'BUY', 'final', 1, 'v4', 'chk', 'fc', '2026-12-20 00:00:00')",
            [],
            "seed-s6-ref",
        )
        # Dynamic #10 (CR r1 F2): REAL strategyDecisionGridRepairUpsertSql with
        # ON CONFLICT(date, symbol, strategy_id, strategy_version) DO UPDATE SET decision_id=excluded.decision_id
        # Seed a legacy row with a DIFFERENT decision_id first so PK-based upsert would have crashed with pg_23505!
        self._seed_both(
            "INSERT INTO strategy_decision_log "
            "(decision_id, date, symbol, name, strategy_id, strategy_version, strategy_status, alpha_bucket, "
            " evaluable, evaluability_status, unavailable_reason, evaluation_contract_version, matched, match_score, "
            " reason_code, context_json, evidence_json, created_at, context_id, evidence_artifact_id) "
            "VALUES ('legacy-old-dec-id', '2026-12-20', '2330', '台積電', 's1', 'v1', 'active', 'momentum', "
            " 0, 'UNKNOWN_LEGACY', 'legacy', 'v1', 0, 0.0, 'legacy', '{}', '{}', '2026-12-19 00:00:00', NULL, NULL)",
            [],
            "seed-d10-legacy-row",
        )
        all_dec_cols = (
            "decision_id", "date", "symbol", "name", "strategy_id", "strategy_version",
            "strategy_status", "alpha_bucket", "matched", "match_score", "reason_code",
            "context_json", "evidence_json", "created_at", "context_id", "evidence_artifact_id",
            "evaluable", "unavailable_reason", "evaluation_contract_version", "evaluability_status",
        )
        sql10 = """INSERT INTO strategy_decision_log (
            decision_id, date, symbol, name, strategy_id, strategy_version,
            strategy_status, alpha_bucket, evaluable, evaluability_status,
            unavailable_reason, evaluation_contract_version,
            matched, match_score, reason_code, context_json, evidence_json, created_at,
            context_id, evidence_artifact_id
          )
          SELECT
            'grid:' || m.producer_run_id || ':' || m.symbol, m.signal_date, m.symbol, r.name,
            m.strategy_id, m.strategy_version, m.strategy_status, m.alpha_bucket, m.evaluable,
            m.evaluability_status, NULL, 'strategy-evaluation-v2',
            CASE WHEN m.evaluable=1 AND m.strategy_hit=1 THEN 1 ELSE 0 END,
            CASE WHEN m.evaluable=1 AND m.strategy_hit=1 THEN MIN(1.0, MAX(0.0, COALESCE(m.match_strength, 0))) ELSE NULL END,
            'strategy_spec_matched', json_object('來源', '回補'), json_object('初始', 1), '2026-12-20 00:00:00', NULL, NULL
          FROM strategy_label_matrix_v4 m
          JOIN selection_reference_snapshots_v1 r ON r.signal_date=m.signal_date AND r.symbol=m.symbol AND r.producer_run_id=m.producer_run_id
          WHERE m.signal_date=? AND m.producer_run_id=?
          ON CONFLICT(date, symbol, strategy_id, strategy_version) DO UPDATE SET
            decision_id=excluded.decision_id,
            name=excluded.name,
            strategy_status=excluded.strategy_status,
            alpha_bucket=excluded.alpha_bucket,
            evaluable=excluded.evaluable,
            evaluability_status=excluded.evaluability_status,
            unavailable_reason=excluded.unavailable_reason,
            evaluation_contract_version=excluded.evaluation_contract_version,
            matched=excluded.matched,
            match_score=excluded.match_score,
            reason_code=excluded.reason_code,
            context_json=excluded.context_json,
            evidence_json=excluded.evidence_json,
            created_at=excluded.created_at,
            context_id=NULL,
            evidence_artifact_id=NULL"""
        spec10 = RowImageSpec(
            op="insert",
            table="strategy_decision_log",
            pk=("decision_id",),
            conflict_keys=("date", "symbol", "strategy_id", "strategy_version"),
            columns=all_dec_cols,
        )
        self._exec_returning_and_apply("d10-ins-1", sql10, ["2026-12-20", "run-m1"], spec10)
        d10_rows = self._assert_table_exact_parity("strategy_decision_log", "decision_id")
        self.assertEqual(len(d10_rows), 1)
        self.assertEqual(d10_rows[0]["decision_id"], "grid:run-m1:2330")
        self.assertEqual(d10_rows[0]["matched"], 1)

        # Negative F2 check: non-unique conflict_keys must be rejected fail-closed as schema mismatch!
        bad_ck_res = pg_apply.apply_flush(
            {
                "flush_id": "d10-bad-conflict-key",
                "source": "test:card952",
                "entries": [
                    {
                        "seq": 1,
                        "type": "row_image",
                        "op": "insert",
                        "table": "strategy_decision_log",
                        "pk": ["decision_id"],
                        "conflict_keys": ["symbol"],
                        "columns": list(all_dec_cols),
                        "rows": [],
                    }
                ],
            },
            conn_factory=self._new_pg_conn,
            write_outbox_on_failure=False,
        )
        self.assertEqual(bad_ck_res.unsupported_count, 1)

        # Static #6: UPDATE with json_patch
        dec_upd_cols = (
            "evaluable", "evaluability_status", "unavailable_reason",
            "evaluation_contract_version", "matched", "match_score", "reason_code", "evidence_json",
        )
        sql6 = """UPDATE strategy_decision_log
             SET evaluable=?, evaluability_status=?, unavailable_reason=?,
                 evaluation_contract_version='strategy-evaluation-v2',
                 matched=?, match_score=?, reason_code=?,
                 evidence_json=json_patch(CASE WHEN json_valid(evidence_json) THEN evidence_json ELSE '{}' END, ?)
           WHERE date=? AND symbol=? AND strategy_id=? AND strategy_version=?"""
        spec6 = RowImageSpec(op="update", table="strategy_decision_log", pk=("decision_id",), columns=dec_upd_cols)
        self._exec_returning_and_apply("s6-upd-1", sql6, [1, "EVALUABLE", None, 1, 0.91, "strategy_spec_matched", '{"pit":"重建完成"}', "2026-12-20", "2330", "s1", "v1"], spec6)
        self._assert_table_exact_parity("strategy_decision_log", "decision_id")

        # Static #7: UPDATE with nested json_patch + json_object + json_extract
        sql7 = """UPDATE strategy_decision_log
             SET evaluable = ?, evaluability_status = ?, unavailable_reason = ?,
                 evaluation_contract_version = 'strategy-evaluation-v2',
                 matched = ?, match_score = ?, reason_code = ?,
                 evidence_json = json_patch(
                   CASE WHEN json_valid(evidence_json) THEN evidence_json ELSE '{}' END,
                   json_object('neutral_relabel', json_object(
                     'from_labeler', COALESCE(CASE WHEN ? = 1 THEN NULLIF(json_extract(evidence_json, '$.neutral_relabel.from_labeler'), '') ELSE NULL END, ?),
                     'to_labeler', ?, 'run_id', ?
                   ))
                 )
           WHERE date = ? AND symbol = ? AND strategy_id = ? AND strategy_version = ?"""
        self._exec_returning_and_apply("s7-upd-1", sql7, [1, "EVALUABLE", None, 1, 0.95, "strategy_spec_matched", 0, "v3", "v4-中文", "rel-1", "2026-12-20", "2330", "s1", "v1"], spec6)
        self._assert_table_exact_parity("strategy_decision_log", "decision_id")

        # Dynamic #12: auditJsonArchive WITH MATERIALIZED UPDATE
        sql12 = """WITH backed_up AS MATERIALIZED (SELECT value FROM json_each(?))
          UPDATE strategy_decision_log
             SET context_json = (SELECT json_extract(b.value, '$.pointers.context_json') FROM backed_up b WHERE json_extract(b.value, '$.original.decision_id') = decision_id),
                 evidence_json = (SELECT json_extract(b.value, '$.pointers.evidence_json') FROM backed_up b WHERE json_extract(b.value, '$.original.decision_id') = decision_id)
           WHERE decision_id IN (SELECT json_extract(value, '$.original.decision_id') FROM backed_up)"""
        spec12 = RowImageSpec(op="update", table="strategy_decision_log", pk=("decision_id",), columns=("context_json", "evidence_json"))
        rows_json = json.dumps([{"original": {"decision_id": "grid:run-m1:2330"}, "pointers": {"context_json": '{"r2":"ptr-ctx"}', "evidence_json": '{"r2":"ptr-ev"}'}}])
        self._exec_returning_and_apply("d12-scrub-1", sql12, [rows_json], spec12)
        rows_final = self._assert_table_exact_parity("strategy_decision_log", "decision_id")
        self.assertEqual(rows_final[0]["context_json"], '{"r2":"ptr-ctx"}')

    def test_07_dyn8_dyn11_dyn13_remaining_dynamic_row_image_sites_pg16(self) -> None:
        """Dynamic #8 (prediction_cold_stats_v1), #11 (canonical_selection_outcomes_v1 DELETE), #13 (oof_hot_archive DELETE)."""
        # Dynamic #8: prediction_cold_stats_v1 INSERT ... SELECT ... rowid + SUM(REAL)
        self.sqlite_conn.execute(
            "INSERT INTO predictions (stock_id, model_name, generated_at, prediction_date, horizon, direction_correct, price_error_pct, actual_return_pct, trade_pnl_pct, trade_outcome) "
            "VALUES (2330, 'ensemble', '2026-10-01 00:00:00', '2026-10-01', 14, 1, 0.015, 0.04, 0.035, 'hit_target1')"
        )
        self.sqlite_conn.commit()
        pred_rowid = self.sqlite_conn.execute("SELECT rowid FROM predictions LIMIT 1").fetchone()[0]
        from pg_mirror.translate import default_learning_schema
        pcs_cols = tuple(c.name for c in default_learning_schema().tables["prediction_cold_stats_v1"].columns)
        sql8 = """INSERT INTO prediction_cold_stats_v1 (stock_id, model_name, d_total, d_correct, d_err_sum, d_err_n, archived_rows, updated_at)
          SELECT p.stock_id, p.model_name, SUM(CASE WHEN p.direction_correct IN (0,1) THEN 1 ELSE 0 END),
                 SUM(CASE WHEN p.direction_correct IN (0,1) THEN p.direction_correct ELSE 0 END),
                 SUM(CASE WHEN p.direction_correct IN (0,1) THEN p.price_error_pct END),
                 COUNT(CASE WHEN p.direction_correct IN (0,1) THEN p.price_error_pct END),
                 COUNT(*), '2026-12-20 00:00:00'
            FROM predictions p WHERE p.rowid IN (SELECT value FROM json_each(?)) GROUP BY p.stock_id, p.model_name
          ON CONFLICT(stock_id, model_name) DO UPDATE SET d_total=d_total+excluded.d_total, archived_rows=archived_rows+excluded.archived_rows"""
        spec8 = RowImageSpec(op="insert", table="prediction_cold_stats_v1", pk=("stock_id", "model_name"), columns=pcs_cols)
        self._exec_returning_and_apply("d8-pcs-1", sql8, [json.dumps([pred_rowid])], spec8)
        self._assert_table_exact_parity("prediction_cold_stats_v1", "stock_id, model_name")

        # Dynamic #11: canonical_selection_outcomes_v1 DELETE with substr(MAX(artifact_id), -10)
        self._seed_both(
            "INSERT INTO canonical_selection_outcomes_v1 (signal_date, symbol, producer_run_id, horizon_days, label_schema_version, market_segment, entry_date, exit_date, outcome_known_date, gross_return, transaction_cost_bps, absolute_return_net, benchmark_return_net, benchmark_scope, residual_return_net, cross_section_rank, adjustment_source, reference_contract_version, created_at) "
            "VALUES ('2026-12-20', '2330', 'run-1', 5, 'v1', 'TWSE', '2026-12-21', '2026-12-26', '2026-12-26', 0.05, 18, 0.0482, 0.01, 'market', 0.0382, 0.75, 'finlab', 'rc-v4', '2026-12-20 00:00:00')",
            [],
            "seed-d11-out",
        )
        sql11 = """DELETE FROM canonical_selection_outcomes_v1
          WHERE signal_date=? AND symbol=? AND producer_run_id=? AND horizon_days=? AND label_schema_version=?
            AND COALESCE((SELECT substr(MAX(artifact_id), -10) FROM learning_retention_releases_v1 WHERE dataset_id='price_horizon_labels_v2:released_floor'), '') <= signal_date"""
        spec11 = RowImageSpec(op="delete", table="canonical_selection_outcomes_v1", pk=("signal_date", "symbol", "producer_run_id", "horizon_days", "label_schema_version"))
        self._exec_returning_and_apply("d11-del-1", sql11, ["2026-12-20", "2330", "run-1", 5, "v1"], spec11)
        self.assertEqual(self._assert_table_exact_parity("canonical_selection_outcomes_v1", "signal_date, symbol"), [])

        # Dynamic #13: oof_hot_archive DELETE WHERE rowid IN (SELECT rowid ... LIMIT ?)
        self._seed_both(
            "INSERT INTO active8_oof_cohorts "
            "(cohort_id, generation_mode, status, target_semantic_version, score_semantic_version, model_set_signature, expected_folds) "
            "VALUES ('coh-1', 'purged_oof', 'ready', 'v4', 'v1', 'sig-1', 5)",
            [],
            "seed-d13-cohort",
        )
        self._seed_both(
            "INSERT INTO l4_oof_predictions "
            "(cohort_id, fold_id, prediction_date, symbol, market_segment, expected_return, "
            " prediction_json, trained_until, model_version, eligible_for_efficacy, generated_at) "
            "VALUES ('coh-1', 'f1', '2026-12-20', '2330', 'TWSE', 0.04, '{}', '2026-12-10', 'v1', 1, '2026-12-20 00:00:00')",
            [],
            "seed-d13-oof",
        )
        sql13 = "DELETE FROM l4_oof_predictions WHERE rowid IN (SELECT rowid FROM l4_oof_predictions WHERE cohort_id=? ORDER BY rowid LIMIT ?)"
        spec13 = RowImageSpec(op="delete", table="l4_oof_predictions", pk=("cohort_id", "fold_id", "prediction_date", "symbol", "market_segment"))
        self._exec_returning_and_apply("d13-del-1", sql13, ["coh-1", 10], spec13)
        self.assertEqual(self._assert_table_exact_parity("l4_oof_predictions", "cohort_id, fold_id, prediction_date, symbol, market_segment"), [])

    def test_08_update_missing_pk_enqueues_reconcile_and_concurrent_overwrite_caught_by_parity(self) -> None:
        """SPEC #3 (UPDATE missing row -> mark PK + alert) & SPEC #8 (concurrent out-of-order write caught by parity)."""
        # 1) UPDATE on a PK that does NOT exist in PG -> must enqueue exact PK into sv_mirror.reconcile_queue_v1!
        missing_entry = {
            "seq": 1,
            "group": "g0",
            "type": "row_image",
            "op": "update",
            "table": "strategy_decision_log",
            "pk": ["decision_id"],
            "columns": ["evaluable", "reason_code"],
            "rows": [{"decision_id": "missing-in-pg-999", "evaluable": 1, "reason_code": "relabel"}],
            "d1_meta": {"changes": 1, "last_row_id": None},
        }
        res_miss = pg_apply.apply_flush(
            {"flush_id": "s8-missing-pk", "source": "test:card952", "entries": [missing_entry]},
            conn_factory=self._new_pg_conn,
            write_outbox_on_failure=False,
        )
        self.assertEqual(res_miss.status, "applied")
        self.assertEqual(res_miss.mismatch_count, 1)
        self.assertEqual(res_miss.reconcile_enqueued, 1)
        with self._new_pg_conn() as pconn, pconn.cursor() as cur:
            cur.execute(
                "SELECT table_name, key_json, reason, state FROM sv_mirror.reconcile_queue_v1 "
                "WHERE reason = 'row_image_update_missing'"
            )
            qrows = cur.fetchall()
        self.assertEqual(len(qrows), 1)
        self.assertEqual(qrows[0][0], "strategy_decision_log")
        self.assertEqual(json.loads(qrows[0][1]), {"decision_id": "missing-in-pg-999"})
        self.assertEqual(qrows[0][3], "pending")

        # 2) SPEC #8: Two concurrent flows write the same row (A writes v1, B writes v2 -> D1 has v2),
        #    but A's mirror flush arrives at PG AFTER B's mirror flush (so PG ends up with stale v1).
        #    Verify existing parity check (`pg_parity.run_table_weekly`) detects the exact divergence!
        self.sqlite_conn.execute(
            "INSERT INTO strategy_policy_state (policy_id, version, status, strategy_weights_json, threshold_deltas_json, evidence_json, updated_at) "
            "VALUES ('race-pol', 'v2-new', 'active', '{\"w\":2}', '{}', '{\"date\":\"2026-12-25\"}', '2026-12-25T00:00:02Z')"
        )
        self.sqlite_conn.commit()
        cols = ["policy_id", "version", "status", "strategy_weights_json", "threshold_deltas_json", "evidence_json", "updated_at"]
        # Flush B arrives first (v2-new)
        pg_apply.apply_flush(
            {
                "flush_id": "race-flow-b",
                "source": "test:flow-b",
                "entries": [{
                    "seq": 1, "type": "row_image", "op": "insert", "table": "strategy_policy_state",
                    "pk": ["policy_id"], "columns": cols,
                    "rows": [{"policy_id": "race-pol", "version": "v2-new", "status": "active", "strategy_weights_json": '{"w":2}', "threshold_deltas_json": "{}", "evidence_json": '{"date":"2026-12-25"}', "updated_at": "2026-12-25T00:00:02Z"}],
                    "d1_meta": {"changes": 1},
                }],
            },
            conn_factory=self._new_pg_conn,
            write_outbox_on_failure=False,
        )
        # Stale Flush A arrives second (v1-stale overwrites v2-new in PG!)
        pg_apply.apply_flush(
            {
                "flush_id": "race-flow-a-late",
                "source": "test:flow-a",
                "entries": [{
                    "seq": 1, "type": "row_image", "op": "insert", "table": "strategy_policy_state",
                    "pk": ["policy_id"], "columns": cols,
                    "rows": [{"policy_id": "race-pol", "version": "v1-stale", "status": "active", "strategy_weights_json": '{"w":1}', "threshold_deltas_json": "{}", "evidence_json": '{"date":"2026-12-25"}', "updated_at": "2026-12-25T00:00:01Z"}],
                    "d1_meta": {"changes": 1},
                }],
            },
            conn_factory=self._new_pg_conn,
            write_outbox_on_failure=False,
        )

        # Now run existing pg_mirror.parity (`run_table_weekly`) on `strategy_policy_state` against SQLite (D1) vs PG16!
        from pg_mirror.d1_reader import GuardedD1Reader, SqliteLearningD1Reader

        d1_reader = GuardedD1Reader(SqliteLearningD1Reader(self.sqlite_conn))
        specs = {s.name: s for s in pg_parity.discover_table_specs_from_sqlite(self.sqlite_conn)}
        spec = specs["strategy_policy_state"]
        with self._new_pg_conn() as pconn:
            layer_res = pg_parity.run_table_weekly(
                spec,
                d1_reader=d1_reader,
                pg_conn=pconn,
                run_id="card952-race-check",
                run_date="2026-12-25",
                write_results=False,
            )
        self.assertEqual(
            layer_res.status,
            "diff",
            f"Parity MUST detect stale out-of-order overwrite on strategy_policy_state! got={layer_res}",
        )
        self.assertFalse(layer_res.metrics.get("checksum_match", True))

    def test_09_f3_21000_row_matrix_batch_unnest_under_5s_with_simulated_rtt(self) -> None:
        """CR r1 F3 + SPEC #7: 21,000-row strategy_label_matrix_v4 UPDATE via <=2 MiB row_image flushes
        MUST finish well under 5.0s per flush even with 0.86ms simulated Cloud Run <-> Cloud SQL RTT!"""
        import time
        import tracemalloc

        total_rows = 21_000
        # Seed 21,000 rows into PG strategy_label_matrix_v4 in bulk using UNNEST
        syms = [f"{1000 + (i % 1000):04d}" for i in range(total_rows)]
        strats = [f"s{i // 1000:02d}" for i in range(total_rows)]
        with self._new_pg_conn() as pconn, pconn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO "learning"."strategy_label_matrix_v4" (
                  signal_date, symbol, producer_run_id, strategy_id, strategy_version,
                  strategy_status, alpha_bucket, family_id, production_owner, strategy_hit,
                  evaluable, weak_label, affinity, match_strength, threshold_margin,
                  affinity_evidence_count, position_weight, challenger_affinity,
                  challenger_affinity_version, overlap, labeler_version,
                  strategy_registry_checksum, reference_contract_version, created_at
                )
                SELECT
                  '2026-12-24', sym, 'run-bench-21k', strat, 'v1',
                  'active', 'momentum', 'fam-1', 0, 1,
                  1, 0.5, 0.5, 0.85, 0.1,
                  1, 0.1, 0.0,
                  'old-bench', 0.0, 'v4',
                  'chk-bench', 'rc-v4', '2026-12-24 00:00:00'
                FROM unnest(%s::text[], %s::text[]) AS v(sym, strat)
                """,
                (syms, strats),
            )
            pconn.commit()

        spec = RowImageSpec(
            op="update",
            table="strategy_label_matrix_v4",
            pk=("signal_date", "symbol", "producer_run_id", "strategy_id", "strategy_version"),
            columns=("production_owner", "challenger_affinity", "challenger_affinity_version"),
        )
        update_rows = [
            {
                "signal_date": "2026-12-24",
                "symbol": syms[i],
                "producer_run_id": "run-bench-21k",
                "strategy_id": strats[i],
                "strategy_version": "v1",
                "production_owner": 1,
                "challenger_affinity": 85.0,
                "challenger_affinity_version": "chal-bench-v2",
            }
            for i in range(total_rows)
        ]

        tracemalloc.start()
        entries, oversized = pg_hook._split_row_image_entries(
            spec=spec,
            rows=update_rows,
            seq_start=1,
            group="g-bench",
            max_batch_bytes=pg_apply.ROW_IMAGE_MAX_BATCH_BYTES,
        )
        self.assertEqual(oversized, [])
        self.assertGreaterEqual(len(entries), 2)
        total_json_bytes = sum(len(json.dumps(e, separators=(",", ":")).encode("utf-8")) for e in entries)

        # 1) Measure direct local PG16 latency per <=2 MiB flush
        direct_times_ms: list[float] = []
        for idx, entry in enumerate(entries):
            t0 = time.perf_counter()
            res = pg_apply.apply_flush(
                {"flush_id": f"bench-21k-direct-{idx}", "source": "bench:f3", "entries": [entry]},
                conn_factory=self._new_pg_conn,
                write_outbox_on_failure=False,
            )
            direct_times_ms.append((time.perf_counter() - t0) * 1000.0)
            self.assertEqual(res.status, "applied")
            self.assertEqual(res.pg_changes, len(entry["rows"]))

        # 2) Measure with 0.86ms simulated Cloud Run <-> Cloud SQL RTT per cur.execute()!
        exec_count = 0

        class _DelayedCursor:
            def __init__(self, inner: Any) -> None:
                self._inner = inner

            def execute(self, *args: Any, **kwargs: Any) -> Any:
                nonlocal exec_count
                exec_count += 1
                time.sleep(0.00086)  # 0.86ms simulated Cloud SQL RTT
                return self._inner.execute(*args, **kwargs)

            def __getattr__(self, name: str) -> Any:
                return getattr(self._inner, name)

            def __enter__(self) -> "_DelayedCursor":
                return self

            def __exit__(self, *args: Any) -> Any:
                return self._inner.__exit__(*args)

        class _DelayedConn:
            def __init__(self, inner: Any) -> None:
                self._inner = inner

            def cursor(self, *args: Any, **kwargs: Any) -> _DelayedCursor:
                return _DelayedCursor(self._inner.cursor(*args, **kwargs))

            def __getattr__(self, name: str) -> Any:
                return getattr(self._inner, name)

            def __enter__(self) -> "_DelayedConn":
                return self

            def __exit__(self, *args: Any) -> Any:
                return self._inner.__exit__(*args)

        rtt_times_ms: list[float] = []
        for idx, entry in enumerate(entries):
            # Bump version so every row genuinely updates again
            entry2 = {**entry, "rows": [{**r, "challenger_affinity_version": "chal-bench-v3"} for r in entry["rows"]]}
            t0 = time.perf_counter()
            res = pg_apply.apply_flush(
                {"flush_id": f"bench-21k-rtt-{idx}", "source": "bench:f3", "entries": [entry2]},
                conn_factory=lambda: _DelayedConn(self._new_pg_conn()),
                write_outbox_on_failure=False,
            )
            rtt_times_ms.append((time.perf_counter() - t0) * 1000.0)
            self.assertEqual(res.status, "applied")
            self.assertEqual(res.pg_changes, len(entry["rows"]))

        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        with self._new_pg_conn() as pconn, pconn.cursor() as cur:
            cur.execute(
                'SELECT COUNT(*) FROM "learning"."strategy_label_matrix_v4" '
                "WHERE producer_run_id = 'run-bench-21k' AND challenger_affinity_version = 'chal-bench-v3'"
            )
            updated_cnt = cur.fetchone()[0]
        self.assertEqual(updated_cnt, total_rows)
        # Every <=2 MiB flush MUST complete well below 5,000 ms even with 0.86ms RTT!
        for idx, ms in enumerate(rtt_times_ms):
            self.assertLess(ms, 2500.0, f"Flush #{idx} took {ms:.1f}ms with 0.86ms RTT (limit < 2500ms, HTTP timeout 5000ms)")
        # Total SQL round-trips for 21,000 rows MUST be <= 60 (was 21,000+ before F3!)
        self.assertLessEqual(exec_count, 60, f"Too many SQL round-trips for 21k rows: {exec_count}")
        print(
            f"\n[F3 BENCHMARK 21,000 rows] chunks={[len(e['rows']) for e in entries]} "
            f"json_mb={total_json_bytes / (1024*1024):.2f} "
            f"direct_ms={[round(x, 1) for x in direct_times_ms]} "
            f"rtt_0.86ms_ms={[round(x, 1) for x in rtt_times_ms]} "
            f"sql_roundtrips={exec_count} peak_mem_mb={peak_bytes / (1024*1024):.2f}"
        )


if __name__ == "__main__":
    unittest.main()
