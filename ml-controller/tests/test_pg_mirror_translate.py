"""S1-1 (Card #785): Unit, security, golden-corpus, and live PG 16 dual-run tests for pg_mirror.translate.

Test groups:
  1. Offline / SQLite tests (run in GitHub CI controller shards with `-m "not live_pg"`):
     - Language-independent JSON golden corpus freshness & schema validation
     - Appendix A static DML translatability >= 90% with explicit overrides audit
     - A3 (OR IGNORE / OR REPLACE), A8 (types / affinity / NaN / Inf / bigint / bool),
       A9 (UTC clock / cross-day / post-holiday), A10 (rowid-alias PK injection)
     - Security §10-4: 100% `unsupported` on all injection vectors & unsupported SQL constructs
     - GLOB -> POSIX ERE escaping & ReDoS/F5 compliance
     - S-F sentinel test: sensitive parameter values never appear in reason/logs/stdout/stderr
  2. Live local PostgreSQL 16 dual-run parity tests (`@pytest.mark.live_pg`):
     - Reads `CLOUDSQL_TEST_PG_DSN` from environment; FAILS CLOSED (NEVER skips) if unset!
     - F4 safety guard: refuses any non-localhost DSN or database name without 'test'.
     - Applies learning DDL via S0-1/S0-2 (`schema_logical` + `build_pg_ddl`) and executes every
       executable golden corpus case on BOTH local SQLite and local PG 16 (`psycopg.RawCursor`
       with native `$1..$n` binds), asserting row-by-row, column-by-column semantic parity.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import logging
import math
import os
import re
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_SCRIPTS_DIR = REPO_ROOT / "scripts" / "cloudsql"
CORPUS_PATH = CLOUDSQL_SCRIPTS_DIR / "pg_mirror_golden_corpus.json"
LEARNING_SCHEMA_PATH = REPO_ROOT / "worker" / "domain-schemas" / "learning.sql"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_SCRIPTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import build_pg_mirror_corpus as corpus_builder  # noqa: E402
from pg_mirror import (  # noqa: E402
    ALLOWED_FUNCTIONS,
    default_learning_schema,
    glob_to_posix_regex,
    load_learning_schema,
    normalize_param,
    translate_dml,
    translate_flush_entries,
)

_UTC_SEC_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
_UTC_ISO_MS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")
_UTC_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _parse_utc_clock(val: str) -> dt.datetime:
    if _UTC_ISO_MS_RE.match(val):
        return dt.datetime.strptime(val, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=dt.timezone.utc)
    if _UTC_SEC_RE.match(val):
        return dt.datetime.strptime(val, "%Y-%m-%d %H:%M:%S").replace(tzinfo=dt.timezone.utc)
    if _UTC_DATE_RE.match(val):
        return dt.datetime.strptime(val, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc)
    raise AssertionError(f"Clock value does not match expected UTC TEXT format: {val!r}")


def _decode_for_sqlite(val: Any) -> Any:
    return normalize_param(val, None)


def _decode_for_pg_assert(val: Any) -> Any:
    return normalize_param(val, None)


def _assert_rows_parity(
    tc: unittest.TestCase,
    case_id: str,
    sqlite_rows: list[dict[str, Any]],
    pg_rows: list[dict[str, Any]],
    clock_columns: list[str],
) -> None:
    tc.assertEqual(
        len(sqlite_rows),
        len(pg_rows),
        f"[{case_id}] row count mismatch: sqlite={len(sqlite_rows)} pg={len(pg_rows)}",
    )
    clock_set = set(clock_columns)
    for idx, (srow, prow) in enumerate(zip(sqlite_rows, pg_rows)):
        tc.assertEqual(
            set(srow.keys()),
            set(prow.keys()),
            f"[{case_id}] row {idx} column set mismatch",
        )
        for col in srow.keys():
            sv = srow[col]
            pv = prow[col]
            if col in clock_set and sv is not None and pv is not None:
                st = _parse_utc_clock(str(sv))
                pt = _parse_utc_clock(str(pv))
                diff_s = abs((pt - st).total_seconds())
                tc.assertLessEqual(
                    diff_s,
                    2.0,
                    f"[{case_id}] clock column {col} drifted by {diff_s:.3f}s (>2.0s): sqlite={sv!r} pg={pv!r}",
                )
            elif isinstance(sv, float) and isinstance(pv, float):
                if math.isnan(sv) and math.isnan(pv):
                    continue
                if math.isinf(sv) or math.isinf(pv):
                    tc.assertEqual(sv, pv, f"[{case_id}] row {idx} col {col} inf mismatch")
                else:
                    tc.assertAlmostEqual(
                        sv, pv, places=9, msg=f"[{case_id}] row {idx} col {col} float mismatch"
                    )
            else:
                tc.assertEqual(
                    sv,
                    pv,
                    f"[{case_id}] row {idx} col {col} mismatch: sqlite={sv!r} ({type(sv).__name__}) vs pg={pv!r} ({type(pv).__name__})",
                )


class TestPgMirrorTranslateOffline(unittest.TestCase):
    """Offline unit, security, golden-corpus, and SQLite verification suite (runs in CI)."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.schema = default_learning_schema()
        cls.learning_sql = LEARNING_SCHEMA_PATH.read_text(encoding="utf-8")
        cls.corpus = json.loads(CORPUS_PATH.read_text(encoding="utf-8"))

    def test_corpus_file_matches_builder_cases_only_f4(self) -> None:
        fresh = corpus_builder.build_corpus_document(repo_root=REPO_ROOT, schema=self.schema)
        self.assertEqual(fresh["schema_version"], "stockvision-pg-mirror-corpus-v1")
        # CR r3 F4: committed golden corpus contains ONLY stable cases (zero repo-state stats/line numbers)
        self.assertEqual(
            set(self.corpus.keys()),
            {"schema_version", "target_schema", "case_count", "cases"},
            "pg_mirror_golden_corpus.json must not store mutable repo-state static_coverage fields (F4)",
        )
        self.assertNotIn("static_coverage", self.corpus)
        self.assertEqual(
            self.corpus,
            fresh,
            "pg_mirror_golden_corpus.json is stale; regenerate via scripts/cloudsql/build_pg_mirror_corpus.py",
        )

    def test_repo_s1_0_inventory_static_coverage_gate_f4_f5(self) -> None:
        # CR r3 F4 + F5: compute static coverage live from S1-0 learning_writer_inventory.json (strictly fail-closed)
        cov = corpus_builder.measure_static_coverage(REPO_ROOT, self.schema)
        self.assertEqual(cov["source"], "s1_0_inventory")
        self.assertGreaterEqual(
            cov["total_static_statements"],
            150,
            f"Expected >=150 S1-0 static DML statements, got {cov['total_static_statements']}",
        )
        self.assertGreaterEqual(
            cov["translatable_rate"],
            0.90,
            f"S1-0 static translatability {cov['translatable_rate']:.2%} < 90% target; overrides={cov['overrides']}",
        )
        self.assertEqual(cov["translatable_count"] + cov["unsupported_count"], cov["total_static_statements"])
        self.assertEqual(
            cov["inventory_extracted_count"] + cov["inventory_unextracted_dynamic_count"],
            cov["inventory_static_writer_count"],
            "Every S1-0 writes_learning_db==True static writer must be accounted for as extracted or unextracted dynamic",
        )
        for ov in cov["overrides"]:
            for key in ("file", "line", "verb", "table", "reason", "disposition"):
                self.assertIn(key, ov)
                self.assertTrue(ov[key], f"Override missing non-empty {key}: {ov}")

    def test_f3_f5_builder_s1_0_inventory_static_writers_and_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            # 1. F6(b): Self-contained temporary fixture repo root (never coupled to real business files).
            fixture_repo = Path(td) / "fixture_repo"
            ts_rel = "worker/src/lib/sampleWriter.ts"
            py_rel = "ml-controller/services/sample_writer.py"
            ts_file = fixture_repo / ts_rel
            py_file = fixture_repo / py_rel
            ts_file.parent.mkdir(parents=True, exist_ok=True)
            py_file.parent.mkdir(parents=True, exist_ok=True)

            ts_file.write_text(
                "\n".join(
                    [
                        "export async function writeSamples(db: any) {",
                        "  await db.prepare(`INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) VALUES (?, ?, ?, ?)`).bind('p1', 'learning', 'v', '2026-12-20').run()",
                        "  await db.prepare(`DELETE FROM data_domain_cutover_probe_canary WHERE probe_id = ?`).bind('p1').run()",
                        "  await db.prepare(`UPDATE strategy_decision_log SET evidence_json = json_patch(evidence_json, ?) WHERE date = ?`).bind('{}', '2026-12-20').run()",
                        "}",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            py_file.write_text(
                "\n".join(
                    [
                        "def write_py_samples(db, cols_sql):",
                        "    db.execute('DELETE FROM dataset_snapshots WHERE snapshot_id = ?', ('s1',))",
                        "    db.execute(f'INSERT INTO data_domain_cutover_probe_canary ({cols_sql}) VALUES (?)', ('p2',))",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            inv_path = fixture_repo / "scripts" / "cloudsql" / "learning_writer_inventory.json"
            inv_path.parent.mkdir(parents=True, exist_ok=True)
            inv_path.write_text(
                json.dumps(
                    {
                        "schema_version": "stockvision-cloudsql-s1-0-writer-inventory-v1",
                        "static_writers": [
                            {
                                "file": ts_rel,
                                "line": 2,
                                "verb": "INSERT INTO",
                                "table": "data_domain_cutover_probe_canary",
                                "writes_learning_db": True,
                            },
                            {
                                "file": ts_rel,
                                "line": 3,
                                "verb": "DELETE FROM",
                                "table": "data_domain_cutover_probe_canary",
                                "writes_learning_db": True,
                            },
                            {
                                "file": ts_rel,
                                "line": 4,
                                "verb": "UPDATE",
                                "table": "strategy_decision_log",
                                "writes_learning_db": True,
                            },
                            {
                                "file": py_rel,
                                "line": 2,
                                "verb": "DELETE FROM",
                                "table": "dataset_snapshots",
                                "writes_learning_db": True,
                            },
                            {
                                "file": py_rel,
                                "line": 3,
                                "verb": "INSERT INTO",
                                "table": "data_domain_cutover_probe_canary",
                                "writes_learning_db": True,
                            },
                            {
                                "file": "nonexistent/should_be_ignored_because_not_learning.py",
                                "line": 1,
                                "verb": "INSERT INTO",
                                "table": "predictions",
                                "writes_learning_db": False,
                            },
                        ],
                        "dynamic_writers": [
                            {"file": ts_rel, "writes_learning_db": True},
                            {"file": "ml-controller/scripts/other.py", "writes_learning_db": False},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            cov = corpus_builder.measure_static_coverage(fixture_repo, self.schema)
            self.assertEqual(cov["source"], "s1_0_inventory")
            self.assertEqual(cov["inventory_static_writer_count"], 5)
            self.assertEqual(cov["inventory_dynamic_writer_count"], 2)
            self.assertEqual(cov["inventory_learning_dynamic_writer_count"], 1)
            self.assertEqual(cov["total_static_statements"], 4)
            self.assertEqual(cov["translatable_count"], 3)
            self.assertEqual(cov["unsupported_count"], 1)
            self.assertEqual(cov["translatable_rate"], 0.75)
            self.assertEqual(cov["inventory_extracted_count"], 4)
            self.assertEqual(cov["inventory_unextracted_dynamic_count"], 1)
            self.assertEqual(len(cov["overrides"]), 1)
            self.assertEqual(cov["overrides"][0]["file"], ts_rel)
            self.assertEqual(cov["overrides"][0]["table"], "strategy_decision_log")
            self.assertEqual(cov["overrides"][0]["reason"], "function_not_whitelisted")
            self.assertEqual(cov["overrides"][0]["disposition"], "known_dirty_catchup_keyrange")
            self.assertEqual(len(cov["unextracted_dynamic_fragments"]), 1)
            self.assertEqual(cov["unextracted_dynamic_fragments"][0]["file"], py_rel)

            # 2. F3 fail-closed: legacy `rows`/`writers` schema without `static_writers` MUST raise ValueError
            bad_inv = Path(td) / "bad_inventory.json"
            bad_inv.write_text(
                json.dumps(
                    {
                        "rows": [
                            {"file": ts_rel, "line": 2, "table": "data_domain_cutover_probe_canary"},
                        ]
                    }
                ),
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                corpus_builder.measure_static_coverage(fixture_repo, self.schema, inventory_path=bad_inv)

            # 3. F3 fail-closed: explicit missing inventory path MUST raise FileNotFoundError
            with self.assertRaises(FileNotFoundError):
                corpus_builder.measure_static_coverage(
                    fixture_repo, self.schema, inventory_path=Path(td) / "does_not_exist.json"
                )

            # 4. F5 fail-closed (ALWAYS runs even after #746 merges): default repo root missing
            #    `scripts/cloudsql/learning_writer_inventory.json` MUST raise FileNotFoundError (zero fallback!)
            empty_repo = Path(td) / "repo_without_inventory"
            (empty_repo / "scripts" / "cloudsql").mkdir(parents=True)
            with self.assertRaises(FileNotFoundError):
                corpus_builder.collect_static_dml_statements(empty_repo, self.schema)
            with self.assertRaises(FileNotFoundError):
                corpus_builder.measure_static_coverage(empty_repo, self.schema)

    def test_all_golden_corpus_cases_translate_and_match_sqlite_expected_rows(self) -> None:
        categories_seen: set[str] = set()
        for case in self.corpus["cases"]:
            cid = case["id"]
            categories_seen.add(case["category"])
            res = translate_dml(
                case["input_sql"],
                case["input_params"],
                d1_meta=case.get("d1_meta"),
                schema=self.schema,
            )
            self.assertEqual(res.status, case["expected_status"], f"[{cid}] status mismatch: reason={res.reason}")
            self.assertEqual(res.reason, case["expected_reason"], f"[{cid}] reason mismatch")
            self.assertEqual(res.injected_identity, case["expected_injected_identity"], f"[{cid}] injected_identity mismatch")

            if res.status == "ok":
                self.assertEqual(len(res.statements), len(case["expected_pg_statements"]), f"[{cid}] stmt count mismatch")
                for stmt, exp in zip(res.statements, case["expected_pg_statements"]):
                    self.assertEqual(stmt.sql, exp["sql"], f"[{cid}] PG SQL mismatch")
                    # Every emitted statement must explicitly target learning.<table> and use $1..$n
                    self.assertIn(f"learning.{case['expected_table']}", stmt.sql, f"[{cid}] missing learning schema qualification")
                    self.assertNotIn("?", stmt.sql, f"[{cid}] raw SQLite '?' leaked into PG SQL")
                    self.assertEqual(
                        [corpus_builder._encode_json_param(p) for p in stmt.params],
                        exp["params"],
                        f"[{cid}] bound params mismatch",
                    )

                # Verify SQLite execution produces expected_rows
                if case.get("verify_table"):
                    con = sqlite3.connect(":memory:")
                    con.row_factory = sqlite3.Row
                    try:
                        con.executescript(self.learning_sql)
                        for st in case["setup_sqlite_sql"]:
                            con.execute(st["sql"], [_decode_for_sqlite(p) for p in st.get("params", [])])
                        d1_meta = case.get("d1_meta")
                        if d1_meta and isinstance(d1_meta.get("last_row_id"), int) and d1_meta["last_row_id"] > 1:
                            con.execute(
                                "INSERT OR REPLACE INTO sqlite_sequence (name, seq) VALUES (?, ?)",
                                (case["verify_table"], d1_meta["last_row_id"] - 1),
                            )
                        con.execute(case["input_sql"], [_decode_for_sqlite(p) for p in case["input_params"]])
                        order_by = f" ORDER BY {', '.join(case['verify_order_by'])}" if case["verify_order_by"] else ""
                        actual_rows = [
                            dict(r) for r in con.execute(f"SELECT * FROM {case['verify_table']}{order_by}").fetchall()
                        ]
                        clock_set = set(case.get("clock_columns", []))
                        self.assertEqual(len(actual_rows), len(case["expected_rows"]), f"[{cid}] SQLite row count")
                        for ar, er in zip(actual_rows, case["expected_rows"]):
                            for k, ev in er.items():
                                if k in clock_set and ev == "<UTC_CLOCK>":
                                    _parse_utc_clock(str(ar[k]))
                                else:
                                    self.assertEqual(
                                        corpus_builder._encode_json_param(ar[k]),
                                        ev,
                                        f"[{cid}] SQLite col {k} mismatch",
                                    )
                    finally:
                        con.close()

        for req_cat in (
            "a3_or_ignore",
            "a3_or_replace",
            "a8_types",
            "a9_clock_tz",
            "a10_identity",
            "glob_like",
            "retention_exact_delete",
            "retention_batch_companion",
            "injection_reject",
            "unsupported_syntax",
        ):
            self.assertIn(req_cat, categories_seen, f"Missing required corpus category: {req_cat}")

    def test_f1_retention_exact_delete_16_tables_and_unsupported_table_attribution(self) -> None:
        expected_16 = {
            "canonical_selection_labels_v4",
            "canonical_selection_outcomes_v1",
            "dataset_snapshots",
            "meta_shadow_decisions",
            "persona_opinions",
            "pit_factor_shadow_daily_v1",
            "predictions",
            "price_horizon_label_rejections_v1",
            "price_horizon_labels_v1",
            "price_horizon_labels_v2",
            "s12_replay_trade_outcomes",
            "s12_structure_snapshots",
            "selection_reference_snapshots_v1",
            "strategy_candidate_contexts",
            "strategy_decision_log",
            "strategy_label_matrix_v4",
        }
        ret_cases = [c for c in self.corpus["cases"] if c["category"] == "retention_exact_delete"]
        covered_tables = {c["verify_table"] for c in ret_cases if c["id"].startswith("retention_exact_delete_") and c["id"] != "retention_exact_delete_count_mismatch_zero_rows"}
        self.assertEqual(covered_tables, expected_16)

        # Every retention exact delete PG SQL must retain the count guard and never emit bare rowid
        for c in ret_cases:
            self.assertEqual(c["expected_status"], "ok")
            pg_sql = c["expected_pg_statements"][0]["sql"]
            self.assertIn("(SELECT COUNT(*) FROM matched) = (SELECT COUNT(*) FROM expected)", pg_sql)
            self.assertNotIn("rowid", pg_sql.lower())

        # Arbitrary WITH CTEs and malformed retention CTEs MUST remain unsupported (never loosely allowed)
        for bad_with in (
            "WITH c AS (SELECT 1) DELETE FROM predictions",
            "WITH expected AS (SELECT 1) DELETE FROM predictions WHERE id = 1",
            "WITH expected AS MATERIALIZED (SELECT value FROM json_each(?)), "
            "matched AS MATERIALIZED (SELECT \"predictions\".rowid AS row_key FROM \"predictions\" JOIN expected "
            "ON \"predictions\".rowid=json_extract(expected.value, '$.__cursor_key') "
            "WHERE \"predictions\".\"id\" IS json_extract(expected.value, '$.id') AND predictions.prediction_date < ? AND (1=1)) "
            "DELETE FROM \"predictions\" WHERE rowid IN (SELECT row_key FROM matched)",
        ):
            r = translate_dml(bad_with, ["[]", "2026-06-01"] if "?" in bad_with else [], schema=self.schema)
            self.assertEqual(r.status, "unsupported", f"Arbitrary/unguarded WITH CTE slipped through: {bad_with}")
            self.assertEqual(r.table, "predictions")
            self.assertIn("predictions", r.tables)

        # CR F1 #6: Every unsupported result targeting an unqualified learning table MUST populate table & tables
        for case in self.corpus["cases"]:
            if case["expected_status"] != "unsupported":
                continue
            res = translate_dml(
                case["input_sql"],
                case["input_params"],
                d1_meta=case.get("d1_meta"),
                schema=self.schema,
            )
            self.assertEqual(res.table, case["expected_table"], f"[{case['id']}] table mismatch")
            self.assertEqual(list(res.tables), case["expected_tables"], f"[{case['id']}] tables mismatch")
            if case["expected_table"] is not None:
                self.assertIn(case["expected_table"], res.tables, f"[{case['id']}] table missing from tables")

        # Spot-check specific critical unsupported cases carry exact table attribution for S1-3/S1-4 reconcile
        r_patch = translate_dml(
            "UPDATE strategy_decision_log SET evidence_json = json_patch(evidence_json, ?) WHERE date = ?",
            ["{}", "2026-12-20"],
            schema=self.schema,
        )
        self.assertEqual(r_patch.status, "unsupported")
        self.assertEqual(r_patch.table, "strategy_decision_log")
        self.assertEqual(r_patch.tables, ("strategy_decision_log",))

        r_meta = translate_dml(
            "INSERT INTO meta_shadow_cold_stats_v1 (policy_id, archived_samples, reward_count, reward_sum, latest_decision_at, updated_at) "
            "SELECT policy_id, COUNT(*), COUNT(counterfactual_reward), COALESCE(SUM(counterfactual_reward), 0), MAX(created_at), CURRENT_TIMESTAMP "
            "FROM meta_shadow_decisions WHERE rowid IN (SELECT value FROM json_each(?)) GROUP BY policy_id",
            ["[1]"],
            schema=self.schema,
        )
        self.assertEqual(r_meta.status, "unsupported")
        self.assertEqual(r_meta.table, "meta_shadow_cold_stats_v1")
        # Suggestion 2: write-target table ONLY in `tables`; read-only source stays in `read_tables`
        self.assertEqual(r_meta.tables, ("meta_shadow_cold_stats_v1",))
        self.assertEqual(r_meta.read_tables, ("meta_shadow_decisions",))

        r_chg = translate_dml(
            "INSERT INTO learning_retention_releases_v1(artifact_id, checksum, dataset_id, row_count) "
            "VALUES (?, ?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)",
            ["a1", "c1", "predictions", 2, 2],
            d1_meta=None,
            schema=self.schema,
        )
        self.assertEqual(r_chg.status, "unsupported")
        self.assertEqual(r_chg.reason, "missing_d1_prev_changes")
        self.assertEqual(r_chg.table, "learning_retention_releases_v1")
        self.assertEqual(r_chg.tables, ("learning_retention_releases_v1",))

    def test_f1_on_conflict_do_update_qualifies_unqualified_target_columns(self) -> None:
        # CR r2 F1 minimal repros: bare column names in DO UPDATE SET rhs & WHERE must become learning.<t>.<col>
        repros = [
            (
                "INSERT INTO persona_opinions (date, symbol, trust_signal, trust_strength) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(date, symbol) DO UPDATE SET trust_strength = trust_strength + excluded.trust_strength",
                ["2026-05-01", "2330", "bull", 0.2],
                "learning.persona_opinions.trust_strength",
            ),
            (
                "INSERT INTO persona_opinions (date, symbol, trust_signal, trust_strength) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(date, symbol) DO UPDATE SET trust_strength = COALESCE(trust_strength, excluded.trust_strength)",
                ["2026-05-01", "2330", "bull", 0.2],
                "COALESCE(learning.persona_opinions.trust_strength, EXCLUDED.trust_strength)",
            ),
            (
                "INSERT INTO persona_opinions (date, symbol, trust_signal, trust_strength) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(date, symbol) DO UPDATE SET trust_signal = excluded.trust_signal WHERE trust_strength IS NULL",
                ["2026-05-01", "2330", "bull", 0.2],
                "WHERE learning.persona_opinions.trust_strength IS NULL",
            ),
        ]
        for sql, params, expected_frag in repros:
            res = translate_dml(sql, params, schema=self.schema)
            self.assertEqual(res.status, "ok", f"F1 repro failed: {res.reason}")
            self.assertIn(expected_frag, res.statements[0].sql)

    def test_f2_translate_flush_entries_group_prev_changes_propagation_and_reset(self) -> None:
        captured = corpus_builder._load_captured_retention_ts_sql(REPO_ROOT)
        receipt_sql = captured["receipt_insert_sql"]
        pred_cold_sql = captured["prediction_cold_stats_sql"]
        meta_cold_sql = captured["meta_shadow_cold_stats_sql"]
        pred_del_case = next(c for c in self.corpus["cases"] if c["id"] == "retention_exact_delete_predictions")
        meta_del_case = next(c for c in self.corpus["cases"] if c["id"] == "retention_exact_delete_meta_shadow_decisions")

        # 1. Real 3-statement predictions drain batch in one group:
        #    F10: entry 0 (prediction_cold_stats_sql with SUM(REAL)) fails closed with table='prediction_cold_stats_v1';
        #    entries 1 & 2 stay ok, and receipt inherits prev_changes=1 from DELETE!
        entries_pred = [
            {"seq": 1, "group": "batch-pred-1", "sql": pred_cold_sql, "params": ["[10]"], "d1_meta": {"changes": 1, "last_row_id": 0}},
            {"seq": 2, "group": "batch-pred-1", "sql": pred_del_case["input_sql"], "params": pred_del_case["input_params"], "d1_meta": {"changes": 1, "last_row_id": 0}},
            {"seq": 3, "group": "batch-pred-1", "sql": receipt_sql, "params": ["art-1", "chk-1", "predictions", 1, 1], "d1_meta": {"changes": 1, "last_row_id": 1}},
        ]
        out_pred = translate_flush_entries(entries_pred, schema=self.schema)
        self.assertEqual([r.status for r in out_pred], ["unsupported", "ok", "ok"])
        self.assertEqual(out_pred[0].reason, "sum_non_bigint_unsupported")
        self.assertEqual(out_pred[0].table, "prediction_cold_stats_v1")
        self.assertEqual(out_pred[0].tables, ("prediction_cold_stats_v1",))
        # Receipt bound prev_changes=1 from entry 2
        self.assertEqual(out_pred[2].statements[0].params[3], 1)

        # 2. Cross-group boundary & ungrouped (group=None) MUST clear prev_changes -> receipt fails closed!
        entries_reset = [
            {"seq": 1, "group": "g1", "sql": pred_del_case["input_sql"], "params": pred_del_case["input_params"], "d1_meta": {"changes": 2, "last_row_id": 0}},
            {"seq": 2, "group": "g2", "sql": receipt_sql, "params": ["art-2", "chk-2", "predictions", 2, 2], "d1_meta": {"changes": 1}},
            {"seq": 3, "group": None, "sql": pred_del_case["input_sql"], "params": pred_del_case["input_params"], "d1_meta": {"changes": 2, "last_row_id": 0}},
            {"seq": 4, "group": None, "sql": receipt_sql, "params": ["art-3", "chk-3", "predictions", 2, 2], "d1_meta": {"changes": 1}},
        ]
        out_reset = translate_flush_entries(entries_reset, schema=self.schema)
        self.assertEqual(out_reset[0].status, "ok")
        self.assertEqual(out_reset[1].status, "unsupported")
        self.assertEqual(out_reset[1].reason, "missing_d1_prev_changes")
        self.assertEqual(out_reset[2].status, "ok")
        self.assertEqual(out_reset[3].status, "unsupported")
        self.assertEqual(out_reset[3].reason, "missing_d1_prev_changes")

        # 3. meta_shadow batch: Entry 0 unsupported (write-target only!), Entry 1 ok, Entry 2 receipt ok inheriting changes=1
        entries_meta = [
            {"seq": 1, "group": "batch-meta-1", "sql": meta_cold_sql, "params": ["[1]"], "d1_meta": {"changes": 1}},
            {"seq": 2, "group": "batch-meta-1", "sql": meta_del_case["input_sql"], "params": meta_del_case["input_params"], "d1_meta": {"changes": 1}},
            {"seq": 3, "group": "batch-meta-1", "sql": receipt_sql, "params": ["art-m", "chk-m", "meta_shadow_decisions", 1, 1], "d1_meta": {"changes": 1}},
        ]
        out_meta = translate_flush_entries(entries_meta, schema=self.schema)
        self.assertEqual(out_meta[0].status, "unsupported")
        self.assertEqual(out_meta[0].tables, ("meta_shadow_cold_stats_v1",))
        self.assertEqual(out_meta[0].read_tables, ("meta_shadow_decisions",))
        self.assertEqual(out_meta[1].status, "ok")
        self.assertEqual(out_meta[2].status, "ok")

        # 4. CR r3 Suggestion 2: out-of-order or duplicate `seq` MUST raise ValueError (strictly ascending required)
        with self.assertRaises(ValueError):
            translate_flush_entries(
                [
                    {"seq": 2, "group": "g1", "sql": pred_del_case["input_sql"], "params": pred_del_case["input_params"], "d1_meta": {"changes": 1}},
                    {"seq": 1, "group": "g1", "sql": receipt_sql, "params": ["a", "c", "predictions", 1, 1], "d1_meta": {"changes": 1}},
                ],
                schema=self.schema,
            )
        with self.assertRaises(ValueError):
            translate_flush_entries(
                [
                    {"seq": 1, "group": "g1", "sql": pred_del_case["input_sql"], "params": pred_del_case["input_params"], "d1_meta": {"changes": 1}},
                    {"seq": 1, "group": "g1", "sql": receipt_sql, "params": ["a", "c", "predictions", 1, 1], "d1_meta": {"changes": 1}},
                ],
                schema=self.schema,
            )

    def test_suggestion_3_changes_restricted_to_receipt_guard(self) -> None:
        # Even when d1_meta provides prev_changes, arbitrary DML using changes() MUST fail closed!
        r = translate_dml(
            "UPDATE predictions SET actual_price = changes() WHERE id = ?",
            [1],
            d1_meta={"prev_changes": 5},
            schema=self.schema,
        )
        self.assertEqual(r.status, "unsupported")
        self.assertEqual(r.reason, "changes_outside_receipt_guard")
        self.assertEqual(r.table, "predictions")
        self.assertEqual(r.tables, ("predictions",))

    def test_security_injection_vectors_100_percent_unsupported_never_raise(self) -> None:
        inj_cases = [c for c in self.corpus["cases"] if c["category"] == "injection_reject"]
        self.assertGreaterEqual(len(inj_cases), 20)
        for case in inj_cases:
            res = translate_dml(case["input_sql"], case["input_params"], schema=self.schema)
            self.assertEqual(res.status, "unsupported", f"Injection vector slipped through: {case['id']}")
            self.assertEqual(res.statements, (), f"Unsupported result emitted statements: {case['id']}")

        # Additional hostile fuzz inputs must NEVER raise unhandled exceptions
        hostile_inputs = [
            ("", []),
            (None, []),  # type: ignore[arg-type]
            ("INSERT INTO predictions VALUES (1); SELECT pg_sleep(10)", []),
            ("DELETE FROM predictions WHERE id = 1 -- trailing", []),
            ("DELETE FROM predictions WHERE id = 1 /* block */", []),
            ("DELETE FROM predictions WHERE id = 1 /* unterminated", []),
            ("DELETE FROM predictions WHERE symbol = 'unterminated", []),
            ('DELETE FROM "" WHERE id = 1', []),
            ("DELETE FROM [] WHERE id = 1", []),
            ("DELETE FROM predictions WHERE id = ?abc", [1]),
            ("UPDATE predictions SET model_name = current_setting('is_superuser') WHERE id = ?", [1]),
            ("UPDATE predictions SET model_name = pg_read_file('/etc/passwd') WHERE id = ?", [1]),
            ("UPDATE predictions SET model_name = query_to_xml('select 1', true, true, '') WHERE id = ?", [1]),
            ("INSERT INTO pg_catalog.pg_authid (rolname) VALUES (?)", ["x"]),
            ("DELETE FROM information_schema.columns WHERE table_name = ?", ["x"]),
            ("DELETE FROM sqlite_master WHERE name = ?", ["x"]),
            ("DELETE FROM d1_migrations WHERE id = ?", [1]),
        ]
        for bad_sql, bad_params in hostile_inputs:
            res = translate_dml(bad_sql, bad_params, schema=self.schema)  # type: ignore[arg-type]
            self.assertEqual(res.status, "unsupported", f"Hostile SQL not rejected: {bad_sql!r}")
            self.assertEqual(res.statements, ())

    def test_glob_to_posix_regex_escaping_f5_and_redos_hygiene(self) -> None:
        # Regex metacharacters must be escaped as literals
        self.assertEqual(glob_to_posix_regex("foo.(bar)+{1}|^$\\"), r"^foo\.\(bar\)\+\{1\}\|\^\$\\$")
        self.assertEqual(glob_to_posix_regex("(a+)+$"), r"^\(a\+\)\+\$$")
        # Consecutive '*' collapsed to prevent ReDoS
        self.assertEqual(glob_to_posix_regex("a*****b?c"), r"^a.*b.c$")
        # F5: [^...] is negation; [!...] treats '!' as a literal character
        self.assertEqual(glob_to_posix_regex("[^0-9]"), "^[^0-9]$")
        self.assertEqual(glob_to_posix_regex("[!a]"), "^[!a]$")
        # Unclosed '[' treated as literal
        self.assertEqual(glob_to_posix_regex("abc[def"), r"^abc\[def$")
        # Backslash inside [...] escaped for PG ARE
        self.assertEqual(glob_to_posix_regex(r"[a\b]"), r"^[a\\b]$")

        # Parameterized GLOB never interpolates raw parameter into SQL text
        res = translate_dml(
            "DELETE FROM data_domain_cutover_probe_canary WHERE payload GLOB ?",
            ["foo.(bar)+$"],
            schema=self.schema,
        )
        self.assertEqual(res.status, "ok")
        self.assertEqual(len(res.statements), 1)
        self.assertNotIn("foo", res.statements[0].sql)
        self.assertIn("~ $1::text", res.statements[0].sql)
        self.assertEqual(res.statements[0].params, (r"^foo\.\(bar\)\+\$$",))

    def test_s_f_sentinel_parameter_never_leaks_to_reason_or_logs(self) -> None:
        sentinel = "__SENTINEL_9f3__"
        buf_out = io.StringIO()
        buf_err = io.StringIO()
        log_buf = io.StringIO()
        handler = logging.StreamHandler(log_buf)
        root_logger = logging.getLogger()
        root_logger.addHandler(handler)
        try:
            with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
                # Trigger multiple failure paths carrying the sentinel value
                r1 = translate_dml(
                    f"UPDATE predictions SET model_name = pg_sleep(1) WHERE symbol = '{sentinel}'",
                    [],
                    schema=self.schema,
                )
                r2 = translate_dml(
                    "DELETE FROM predictions WHERE id = ?; DROP TABLE predictions",
                    [sentinel],
                    schema=self.schema,
                )
                r3 = translate_dml(
                    f'DELETE FROM "{sentinel}" WHERE id = ?',
                    [sentinel],
                    schema=self.schema,
                )
                r4 = translate_dml(
                    "DELETE FROM data_domain_cutover_probe_canary WHERE payload = ?",
                    [f"{sentinel}\x00"],
                    schema=self.schema,
                )
        finally:
            root_logger.removeHandler(handler)

        for r in (r1, r2, r3, r4):
            self.assertEqual(r.status, "unsupported")
            self.assertNotIn(sentinel, str(r.reason or ""))
            self.assertNotIn(sentinel, str(r.table or ""))
        self.assertNotIn(sentinel, buf_out.getvalue())
        self.assertNotIn(sentinel, buf_err.getvalue())
        self.assertNotIn(sentinel, log_buf.getvalue())

    def test_type_overrides_loading_preserves_catalog(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ov = Path(td) / "type_overrides.json"
            ov.write_text(
                json.dumps(
                    {
                        "schema": "stockvision-cloudsql-type-overrides-v1",
                        "overrides": [
                            {
                                "domain": "learning",
                                "table": "strategy_label_matrix_runs_v4",
                                "column": "reference_contract_version",
                                "anomaly_kind": "null_in_not_null",
                                "sa_approved": False,
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            base_cat = load_learning_schema(LEARNING_SCHEMA_PATH)
            cat = load_learning_schema(LEARNING_SCHEMA_PATH, type_overrides_path=ov)
            self.assertGreater(len(cat.tables), 0)
            self.assertEqual(set(cat.tables), set(base_cat.tables))
            self.assertEqual(len(cat.type_overrides), 1)

    def test_allowed_functions_excludes_dangerous_pg_functions(self) -> None:
        for dangerous in (
            "pg_sleep",
            "dblink",
            "dblink_exec",
            "set_config",
            "current_setting",
            "lo_import",
            "lo_export",
            "pg_read_file",
            "pg_ls_dir",
            "pg_terminate_backend",
            "json_patch",
            "json_object",
            "round",
        ):
            self.assertNotIn(dangerous, ALLOWED_FUNCTIONS)

    def test_f7_f8_f9_semantic_parity_and_fail_closed_guards(self) -> None:
        # F7 (SPEC §14-4): ROUND (1-arg and 2-arg) must return unsupported with table populated
        for rsql, rparams in (
            ("UPDATE strategy_label_matrix_v4 SET challenger_affinity = ROUND(MIN(100.0, MAX(0.0, COALESCE(match_strength, 0) * ?)), 3) WHERE signal_date = ?", [75.0, "2026-12-20"]),
            ("UPDATE model_accuracy SET accuracy = ROUND(accuracy) WHERE id = ?", [1]),
        ):
            r = translate_dml(rsql, rparams, schema=self.schema)
            self.assertEqual(r.status, "unsupported")
            self.assertEqual(r.reason, "function_not_whitelisted")
            self.assertIsNotNone(r.table)
            self.assertEqual(r.tables, (r.table,))

        # F8: Non-integral float bound to BIGINT INSERT/UPDATE/WHERE fails closed; integral float (2.0) allowed
        for bad_val in (1.5, 2.5, 0.4, "1.5"):
            r_ins = translate_dml(
                "INSERT INTO persona_opinions (date, symbol, trust_signal, trust_is_window_dress, created_at) VALUES (?, ?, ?, ?, ?)",
                ["2026-12-20", "2330", "bull", bad_val, "2026-12-20 00:00:00"],
                schema=self.schema,
            )
            self.assertEqual(r_ins.status, "unsupported", f"Non-integral {bad_val!r} slipped into BIGINT INSERT")
            self.assertEqual(r_ins.reason, "non_integral_for_bigint")
            self.assertEqual(r_ins.table, "persona_opinions")

            r_cmp = translate_dml(
                "DELETE FROM persona_opinions WHERE trust_is_window_dress > ?",
                [bad_val],
                schema=self.schema,
            )
            self.assertEqual(r_cmp.status, "unsupported", f"Non-integral {bad_val!r} slipped into BIGINT WHERE")
            self.assertEqual(r_cmp.reason, "non_integral_for_bigint")
            self.assertEqual(r_cmp.table, "persona_opinions")

        r_int_ok = translate_dml(
            "INSERT INTO persona_opinions (date, symbol, trust_signal, trust_is_window_dress, created_at) VALUES (?, ?, ?, ?, ?)",
            ["2026-12-20", "2330", "bull", 2.0, "2026-12-20 00:00:00"],
            schema=self.schema,
        )
        self.assertEqual(r_int_ok.status, "ok")
        self.assertEqual(r_int_ok.statements[0].params[3], 2)

        # F8 arithmetic: BIGINT col * float_param binds DOUBLE PRECISION (never forced to BIGINT)
        r_mul = translate_dml(
            "UPDATE persona_opinions SET trust_strength = trust_is_window_dress * ? WHERE date = ? AND symbol = ?",
            [0.25, "2026-12-20", "2330"],
            schema=self.schema,
        )
        self.assertEqual(r_mul.status, "ok")
        self.assertIn("$1::double precision", r_mul.statements[0].sql)
        self.assertEqual(r_mul.statements[0].params[0], 0.25)

        # F9: All 5 semantic divergence guards
        r_asc = translate_dml(
            "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) "
            "SELECT 'a', 'learning', trust_signal, created_at FROM persona_opinions ORDER BY trust_strength ASC LIMIT 1",
            [],
            schema=self.schema,
        )
        self.assertEqual(r_asc.status, "ok")
        self.assertIn("ORDER BY trust_strength ASC NULLS FIRST", r_asc.statements[0].sql)

        r_desc = translate_dml(
            "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) "
            "SELECT 'b', 'learning', trust_signal, created_at FROM persona_opinions ORDER BY trust_strength DESC LIMIT 1",
            [],
            schema=self.schema,
        )
        self.assertEqual(r_desc.status, "ok")
        self.assertIn("ORDER BY trust_strength DESC NULLS LAST", r_desc.statements[0].sql)

        for mod in ("+1 month", "-1 month", "+2 months", "+1 year", "-1 years"):
            rm = translate_dml(
                f"INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) VALUES (?, ?, date('2026-01-31', '{mod}'), ?)",
                ["p", "learning", "2026-12-20"],
                schema=self.schema,
            )
            self.assertEqual(rm.status, "unsupported", f"Modifier {mod} must be unsupported")
            self.assertEqual(rm.reason, "unsupported_datetime_modifier")

        r_cat = translate_dml(
            "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) VALUES (?, ?, 1 + 2 || '5', ?)",
            ["p", "learning", "2026-12-20"],
            schema=self.schema,
        )
        self.assertEqual(r_cat.status, "unsupported")
        self.assertEqual(r_cat.reason, "text_in_numeric_arithmetic")

        for sci in (1e16, -1e16, 1e-5):
            rs = translate_dml(
                "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) VALUES (?, ?, ?, ?)",
                ["p", "learning", sci, "2026-12-20"],
                schema=self.schema,
            )
            self.assertEqual(rs.status, "unsupported", f"Non-str float {sci} for TEXT must be unsupported")
            self.assertEqual(rs.reason, "non_string_param_for_text")

        r_bool = translate_dml(
            "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) VALUES (?, ?, (1=1), ?)",
            ["p", "learning", "2026-12-20"],
            schema=self.schema,
        )
        self.assertEqual(r_bool.status, "ok")
        self.assertIn("'1'::text", r_bool.statements[0].sql)
        self.assertIn("'0'::text", r_bool.statements[0].sql)

    def test_f10_f11_f12_f13_semantic_fail_closed_guards(self) -> None:
        """CR r6 F10–F13 (SPEC §14-4): every SQLite vs PG16 semantic divergence fails closed."""
        # F10: SUM(REAL) / SUM(CASE ... REAL) / SUM(?) must be unsupported; SUM(CASE ... 1 ELSE 0) stays ok
        for bad_sum_sql, bad_params in (
            (
                "INSERT INTO prediction_cold_stats_v1 (stock_id, model_name, d_err_sum, archived_rows) "
                "SELECT stock_id, model_name, SUM(price_error_pct), COUNT(*) FROM predictions GROUP BY stock_id, model_name",
                [],
            ),
            (
                "INSERT INTO prediction_cold_stats_v1 (stock_id, model_name, d_err_sum, archived_rows) "
                "SELECT stock_id, model_name, SUM(CASE WHEN direction_correct IN (0,1) THEN price_error_pct END), COUNT(*) "
                "FROM predictions GROUP BY stock_id, model_name",
                [],
            ),
            (
                "INSERT INTO prediction_cold_stats_v1 (stock_id, model_name, d_total, archived_rows) "
                "SELECT stock_id, model_name, SUM(?), COUNT(*) FROM predictions GROUP BY stock_id, model_name",
                [1],
            ),
        ):
            r = translate_dml(bad_sum_sql, bad_params, schema=self.schema)
            self.assertEqual(r.status, "unsupported", bad_sum_sql)
            self.assertEqual(r.reason, "sum_non_bigint_unsupported")
            self.assertEqual(r.table, "prediction_cold_stats_v1")
            self.assertEqual(r.tables, ("prediction_cold_stats_v1",))

        r_sum_int_ok = translate_dml(
            "INSERT INTO prediction_cold_stats_v1 (stock_id, model_name, d_total, archived_rows) "
            "SELECT stock_id, model_name, SUM(CASE WHEN direction_correct IN (0,1) THEN 1 ELSE 0 END), COUNT(*) "
            "FROM predictions GROUP BY stock_id, model_name",
            [],
            schema=self.schema,
        )
        self.assertEqual(r_sum_int_ok.status, "ok")

        # F11: TEXT targets reject numeric/bool params; `/` and `%` reject bare/untyped params
        for bad_text_sql, bad_text_params in (
            ("INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) VALUES (?, ?, ?, ?)", ["p", "learning", 5, "2026-12-20"]),
            ("INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) VALUES (?, ?, ?, ?)", ["p", "learning", 5.0, "2026-12-20"]),
            ("INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) VALUES (?, ?, ?, ?)", ["p", "learning", True, "2026-12-20"]),
            ("DELETE FROM data_domain_cutover_probe_canary WHERE payload = ?", [5]),
            ("DELETE FROM data_domain_cutover_probe_canary WHERE payload IN (?, ?)", ["ok", 5]),
        ):
            r = translate_dml(bad_text_sql, bad_text_params, schema=self.schema)
            self.assertEqual(r.status, "unsupported", f"F11 TEXT param leaked: {bad_text_sql}")
            self.assertEqual(r.reason, "non_string_param_for_text")
            self.assertEqual(r.table, "data_domain_cutover_probe_canary")

        for div_sql, div_params in (
            ("UPDATE model_accuracy SET correct_count = total_count / ? WHERE id = ?", [2, 1]),
            ("UPDATE model_accuracy SET correct_count = ? / 2 WHERE id = ?", [5, 1]),
            ("UPDATE model_accuracy SET correct_count = (?) / 2 WHERE id = ?", [5, 1]),
            ("UPDATE model_accuracy SET correct_count = total_count % ? WHERE id = ?", [2, 1]),
        ):
            r = translate_dml(div_sql, div_params, schema=self.schema)
            self.assertEqual(r.status, "unsupported", f"F11 div/mod param leaked: {div_sql}")
            self.assertEqual(r.reason, "param_in_div_mod_unsupported")
            self.assertEqual(r.table, "model_accuracy")

        # F12: Strict `_cast_expr_sql` allowlist (no silent DOUBLE->BIGINT, DOUBLE->TEXT, BIGINT->TEXT, TEXT->BIGINT)
        for coerce_sql in (
            "UPDATE model_accuracy SET correct_count = accuracy WHERE id = ?",
            "UPDATE model_accuracy SET correct_count = 1.5 WHERE id = ?",
            "UPDATE model_accuracy SET model_name = accuracy WHERE id = ?",
            "UPDATE model_accuracy SET model_name = total_count WHERE id = ?",
            "UPDATE model_accuracy SET total_count = model_name WHERE id = ?",
            "UPDATE model_accuracy SET correct_count = (SELECT accuracy FROM model_accuracy WHERE id = 1) WHERE id = ?",
        ):
            r = translate_dml(coerce_sql, [1], schema=self.schema)
            self.assertEqual(r.status, "unsupported", f"F12 unallowed coercion leaked: {coerce_sql}")
            self.assertEqual(r.reason, "unsupported_type_coercion")
            self.assertEqual(r.table, "model_accuracy")

        # F13: All remaining semantic divergence rejections
        f13_cases = [
            ("INSERT INTO prediction_cold_stats_v1 (stock_id, model_name, d_total, archived_rows) SELECT stock_id, model_name, SUM(direction_correct) / COUNT(*), COUNT(*) FROM predictions GROUP BY stock_id, model_name", [], "sum_in_division_unsupported"),
            ("INSERT INTO prediction_cold_stats_v1 (stock_id, model_name, d_total, archived_rows) SELECT stock_id, model_name, SUM(direction_correct) / 2, COUNT(*) FROM predictions GROUP BY stock_id, model_name", [], "sum_in_division_unsupported"),
            ("UPDATE data_domain_cutover_probe_canary SET payload = json_object('a', 1) WHERE probe_id = ?", ["p"], "function_not_whitelisted"),
            ("UPDATE data_domain_cutover_probe_canary SET payload = json_extract('{\"a\":true}', '$.a') WHERE probe_id = ?", ["p"], "json_extract_bool_or_composite_unsupported"),
            ("UPDATE data_domain_cutover_probe_canary SET payload = json_extract('{\"a\":[1,2]}', '$.a') WHERE probe_id = ?", ["p"], "json_extract_bool_or_composite_unsupported"),
            ("INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) SELECT 'p', 'learning', json_extract(value, '$.b'), '2026-12-20' FROM json_each(?)", ['[{"b":true}]'], "json_extract_bool_or_composite_unsupported"),
            ("INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) SELECT 'p', 'learning', json_extract(value, '$.a'), '2026-12-20' FROM json_each(?)", ['[{"a":[1,2]}]'], "json_extract_bool_or_composite_unsupported"),
            ("INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) SELECT 'p', 'learning', value, '2026-12-20' FROM json_each(?)", ["[true, false]"], "json_each_boolean_unsupported"),
            ("UPDATE model_accuracy SET total_count = 1 | 2 + 3 WHERE id = ?", [1], "bitwise_additive_mix_unsupported"),
            ("UPDATE model_accuracy SET total_count = 1 + 2 & 3 WHERE id = ?", [1], "bitwise_additive_mix_unsupported"),
            ("UPDATE model_accuracy SET accuracy = accuracy + 0.1 WHERE id = ?", [1], "float_literal_arithmetic_unsupported"),
            ("UPDATE model_accuracy SET accuracy = total_count * 0.25 WHERE id = ?", [1], "float_literal_arithmetic_unsupported"),
            ("UPDATE persona_opinions SET trust_is_window_dress = CAST(trust_reason AS INTEGER) WHERE date = ? AND symbol = ?", ["2026-12-20", "2330"], "text_to_numeric_cast_unsupported"),
            ("UPDATE persona_opinions SET trust_is_window_dress = CAST('0x10' AS INTEGER) WHERE date = ? AND symbol = ?", ["2026-12-20", "2330"], "text_to_numeric_cast_unsupported"),
            ("UPDATE persona_opinions SET trust_strength = CAST('inf' AS REAL) WHERE date = ? AND symbol = ?", ["2026-12-20", "2330"], "text_to_numeric_cast_unsupported"),
            ("UPDATE persona_opinions SET trust_is_window_dress = CAST('1_0' AS INTEGER) WHERE date = ? AND symbol = ?", ["2026-12-20", "2330"], "text_to_numeric_cast_unsupported"),
            ("UPDATE persona_opinions SET trust_is_window_dress = ? WHERE date = ? AND symbol = ?", ["0x10", "2026-12-20", "2330"], "non_integral_for_bigint"),
            ("UPDATE persona_opinions SET trust_strength = ? WHERE date = ? AND symbol = ?", ["inf", "2026-12-20", "2330"], "invalid_float_param"),
            ("UPDATE persona_opinions SET trust_is_window_dress = ? WHERE date = ? AND symbol = ?", ["1_0", "2026-12-20", "2330"], "non_integral_for_bigint"),
            ("UPDATE model_accuracy SET total_count = MAX(total_count, '0') WHERE id = ?", [1], "mixed_type_minmax_unsupported"),
            ("UPDATE model_accuracy SET total_count = MAX(total_count, ?) WHERE id = ?", ["0", 1], "mixed_type_minmax_unsupported"),
            ("UPDATE data_domain_cutover_probe_canary SET payload = date(?) WHERE probe_id = ?", ["2026-02-30", "p"], "unsupported_datetime_value"),
            ("UPDATE data_domain_cutover_probe_canary SET payload = date(2461030.5) WHERE probe_id = ?", ["p"], "unsupported_datetime_value"),
            ("UPDATE data_domain_cutover_probe_canary SET payload = date(?) WHERE probe_id = ?", ["2461030.5", "p"], "unsupported_datetime_value"),
            ("UPDATE data_domain_cutover_probe_canary SET payload = datetime(?) WHERE probe_id = ?", ["24:00:00", "p"], "unsupported_datetime_value"),
            ("UPDATE data_domain_cutover_probe_canary SET payload = datetime(?) WHERE probe_id = ?", ["2026-12-20 24:00:00", "p"], "unsupported_datetime_value"),
            ("UPDATE data_domain_cutover_probe_canary SET payload = date(?) WHERE probe_id = ?", ["10:00", "p"], "unsupported_datetime_value"),
            ("UPDATE data_domain_cutover_probe_canary SET payload = datetime(?) WHERE probe_id = ?", ["10:00", "p"], "unsupported_datetime_value"),
        ]
        for sql, params, expected_reason in f13_cases:
            r = translate_dml(sql, params, schema=self.schema)
            self.assertEqual(r.status, "unsupported", f"F13 case leaked: {sql}")
            self.assertEqual(r.reason, expected_reason, f"F13 reason mismatch for {sql}: got {r.reason}")
            self.assertIsNotNone(r.table, f"F13 unsupported missing table for {sql}")

    def test_card904_s1_wrapped_sum_div_wrapped_param_div_and_int_param_to_text_unsupported(self) -> None:
        """Card #904 Item 5 (PR #749 r7 S1):
        1) Integer SUM wrapped in ABS / MAX / COALESCE / scalar subquery then divided -> unsupported.
        2) Untyped param wrapped in ABS(?) / (SELECT ?) / COALESCE(?,1) / MAX(?,1) / CASE then divided -> unsupported.
        3) `(int + ?)` converted to TEXT via CAST(... AS TEXT) or `||` -> unsupported (D1 '6.0' vs PG '6').
        Positive control: plain BIGINT column CAST/concat without untyped param stays ok.
        """
        sum_div_cases = [
            "INSERT INTO predictions (id, model_name, horizon) SELECT 99, 'm', ABS(SUM(horizon)) / 2 FROM predictions",
            "INSERT INTO predictions (id, model_name, predicted_price) SELECT 99, 'm', ABS(SUM(horizon)) / 2 FROM predictions",
            "INSERT INTO predictions (id, model_name, horizon) SELECT 99, 'm', MAX(SUM(horizon), 1) / 2 FROM predictions",
            "INSERT INTO predictions (id, model_name, horizon) SELECT 99, 'm', COALESCE(SUM(horizon), 0) / 2 FROM predictions",
            "UPDATE predictions SET horizon = (SELECT SUM(horizon) FROM predictions) / 2 WHERE id = ?",
            "UPDATE predictions SET horizon = COALESCE((SELECT SUM(horizon) FROM predictions), 0) / 2 WHERE id = ?",
        ]
        for sql in sum_div_cases:
            params = [1] if "?" in sql else []
            r = translate_dml(sql, params, schema=self.schema)
            self.assertEqual(r.status, "unsupported", f"Card #904 wrapped SUM/div leaked: {sql}")
            self.assertEqual(r.reason, "sum_in_division_unsupported", f"Wrong reason for {sql}: {r.reason}")

        param_div_cases = [
            ("UPDATE predictions SET predicted_price = ABS(?) / 2 WHERE id = ?", [5, 1]),
            ("UPDATE predictions SET horizon = (SELECT ?) / 2 WHERE id = ?", [5, 1]),
            ("UPDATE predictions SET predicted_price = (SELECT ?) / 2 WHERE id = ?", [5, 1]),
            ("UPDATE predictions SET horizon = COALESCE(?, 1) / 2 WHERE id = ?", [5, 1]),
            ("UPDATE predictions SET horizon = MAX(?, 1) / 2 WHERE id = ?", [5, 1]),
            ("UPDATE predictions SET horizon = (CASE WHEN 1=1 THEN ? ELSE 1 END) / 2 WHERE id = ?", [5, 1]),
        ]
        for sql, params in param_div_cases:
            r = translate_dml(sql, params, schema=self.schema)
            self.assertEqual(r.status, "unsupported", f"Card #904 wrapped param/div leaked: {sql}")
            self.assertEqual(r.reason, "param_in_div_mod_unsupported", f"Wrong reason for {sql}: {r.reason}")

        int_param_to_text_cases = [
            ("UPDATE predictions SET model_name = CAST(horizon + ? AS TEXT) WHERE id = ?", [1, 1]),
            ("UPDATE predictions SET model_name = (horizon + ?) || '' WHERE id = ?", [1, 1]),
            ("UPDATE predictions SET model_name = 'p_' || (horizon + ?) WHERE id = ?", [1, 1]),
            ("UPDATE predictions SET model_name = CAST(ABS(horizon + ?) AS TEXT) WHERE id = ?", [1, 1]),
            ("UPDATE predictions SET model_name = CAST(COALESCE(horizon + ?, 0) AS TEXT) WHERE id = ?", [1, 1]),
        ]
        for sql, params in int_param_to_text_cases:
            r = translate_dml(sql, params, schema=self.schema)
            self.assertEqual(r.status, "unsupported", f"Card #904 (int+?)->TEXT leaked: {sql}")
            self.assertEqual(
                r.reason,
                "untyped_param_arithmetic_to_text_unsupported",
                f"Wrong reason for {sql}: {r.reason}",
            )

        # Positive controls: plain BIGINT column (no untyped param) to TEXT stays ok
        ok_cast = translate_dml(
            "UPDATE predictions SET model_name = CAST(horizon AS TEXT) WHERE id = ?",
            [1],
            schema=self.schema,
        )
        self.assertEqual(ok_cast.status, "ok")
        ok_concat = translate_dml(
            "UPDATE predictions SET model_name = horizon || '_d' WHERE id = ?",
            [1],
            schema=self.schema,
        )
        self.assertEqual(ok_concat.status, "ok")


@pytest.mark.live_pg
class TestPgMirrorTranslateLivePg(unittest.TestCase):
    """Live local PostgreSQL 16 vs SQLite dual-run semantic parity tests (SPEC §8 S1-1).

    FAIL-CLOSED: Reads CLOUDSQL_TEST_PG_DSN from environment; NEVER skips if unset!
    F4 safety guard: refuses any DSN whose host is not localhost/127.0.0.1/::1/unix socket
    or whose database name does not contain 'test'.
    """

    @classmethod
    def setUpClass(cls) -> None:
        import pg_catalog_diff as pcd
        import build_pg_ddl as bpd
        import schema_logical as sl

        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        if not dsn:
            raise AssertionError(
                "FAIL-CLOSED (SPEC §8 / Card #785): CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 dual-run tests (never skip)!"
            )
        pcd.assert_safe_local_test_dsn(dsn)
        cls.dsn = dsn

        import psycopg

        cls.psycopg = psycopg
        cls.schema = default_learning_schema()
        cls.learning_sql = LEARNING_SCHEMA_PATH.read_text(encoding="utf-8")
        cls.corpus = json.loads(CORPUS_PATH.read_text(encoding="utf-8"))

        # Build PG 16 DDL directly from repo worker/domain-schemas/learning.sql so all learning tables match 1:1
        logical = sl.extract_logical_from_repo("learning", rev="HEAD", repo_root=REPO_ROOT)
        excl = bpd.load_exclusions()
        bundle = bpd.build_domain_ddl_bundle(logical, exclusions=excl)

        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            conn.execute('DROP SCHEMA IF EXISTS "learning" CASCADE')
            conn.execute("DROP SCHEMA IF EXISTS sv_compat CASCADE")
            for fname in (
                "00_schema_compat.sql",
                "10_tables.sql",
                "20_indexes.sql",
                "30_foreign_keys.sql",
            ):
                conn.execute(bundle[fname])

    def _run_dual_case(self, case: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        cid = case["id"]
        table = case["verify_table"]
        order_clause = f" ORDER BY {', '.join(case['verify_order_by'])}" if case["verify_order_by"] else ""

        # 1. Execute on fresh in-memory SQLite
        scon = sqlite3.connect(":memory:")
        scon.row_factory = sqlite3.Row
        try:
            scon.executescript(self.learning_sql)
            for st in case["setup_sqlite_sql"]:
                scon.execute(st["sql"], [_decode_for_sqlite(p) for p in st.get("params", [])])
            d1_meta = case.get("d1_meta")
            if d1_meta and isinstance(d1_meta.get("last_row_id"), int) and d1_meta["last_row_id"] > 1:
                scon.execute(
                    "INSERT OR REPLACE INTO sqlite_sequence (name, seq) VALUES (?, ?)",
                    (table, d1_meta["last_row_id"] - 1),
                )
            scon.execute(case["input_sql"], [_decode_for_sqlite(p) for p in case["input_params"]])
            sqlite_rows = [dict(r) for r in scon.execute(f"SELECT * FROM {table}{order_clause}").fetchall()]
        finally:
            scon.close()

        # 2. Translate & execute on local PG 16 inside a single transaction using psycopg.RawCursor ($1..$n)
        tables_to_clear: list[str] = [table]
        for st in case["setup_sqlite_sql"]:
            sprobe = translate_dml(st["sql"], st.get("params", []), schema=self.schema)
            if sprobe.table and sprobe.table not in tables_to_clear:
                tables_to_clear.append(sprobe.table)

        with self.psycopg.connect(self.dsn) as pconn:
            with pconn.cursor(row_factory=self.psycopg.rows.dict_row) as cur:
                for tclear in tables_to_clear:
                    cur.execute(f"TRUNCATE TABLE learning.{tclear} RESTART IDENTITY CASCADE")
            with self.psycopg.RawCursor(pconn) as rcur:
                for st in case["setup_sqlite_sql"]:
                    sres = translate_dml(st["sql"], st.get("params", []), schema=self.schema)
                    self.assertEqual(sres.status, "ok", f"[{cid}] setup translate failed: {sres.reason}")
                    for stmt in sres.statements:
                        rcur.execute(stmt.sql, stmt.params)

                res = translate_dml(
                    case["input_sql"],
                    case["input_params"],
                    d1_meta=case.get("d1_meta"),
                    schema=self.schema,
                )
                self.assertEqual(res.status, "ok", f"[{cid}] translate failed: {res.reason}")
                for stmt in res.statements:
                    rcur.execute(stmt.sql, stmt.params)

            with pconn.cursor(row_factory=self.psycopg.rows.dict_row) as cur:
                # Filter out legacy_rowid (PG-only Stage 0 column for historical migration)
                cur.execute(f"SELECT * FROM learning.{table}{order_clause}")
                pg_rows = [
                    {k: v for k, v in dict(r).items() if k != "legacy_rowid"}
                    for r in cur.fetchall()
                ]
            pconn.rollback()

        return sqlite_rows, pg_rows

    def test_1_all_executable_golden_corpus_cases_parity_sqlite_vs_pg16(self) -> None:
        executable = [c for c in self.corpus["cases"] if c["expected_status"] == "ok" and c.get("verify_table")]
        self.assertGreaterEqual(len(executable), 20)
        for case in executable:
            sqlite_rows, pg_rows = self._run_dual_case(case)
            _assert_rows_parity(self, case["id"], sqlite_rows, pg_rows, case.get("clock_columns", []))

    def test_2_a3_multi_unique_or_replace_deletes_both_colliding_rows_and_resets_defaults(self) -> None:
        case = next(c for c in self.corpus["cases"] if c["id"] == "a3_or_replace_multi_unique_two_distinct_rows")
        sqlite_rows, pg_rows = self._run_dual_case(case)
        _assert_rows_parity(self, case["id"], sqlite_rows, pg_rows, [])
        ids = [r["evaluation_id"] for r in pg_rows]
        self.assertEqual(ids, ["ev-1", "ev-keep"])
        ev1 = next(r for r in pg_rows if r["evaluation_id"] == "ev-1")
        # Omitted column prediction_corr must be reset to NULL default (not kept from old ev-1=0.25 or ev-2=0.15)
        self.assertIsNone(ev1["prediction_corr"])
        self.assertEqual(ev1["candidate_artifact_id"], "art-B")

    def test_3_a10_single_row_inject_does_not_touch_pg_identity_sequence(self) -> None:
        case = next(c for c in self.corpus["cases"] if c["id"] == "a10_single_row_rowid_alias_inject")
        with self.psycopg.connect(self.dsn) as pconn:
            with pconn.cursor() as cur:
                cur.execute("TRUNCATE TABLE learning.config_lifecycle_events RESTART IDENTITY CASCADE")
                cur.execute("SELECT pg_get_serial_sequence('learning.config_lifecycle_events', 'id')")
                seq_name = cur.fetchone()[0]
                self.assertIsNotNone(seq_name)
                res = translate_dml(
                    case["input_sql"],
                    case["input_params"],
                    d1_meta=case["d1_meta"],
                    schema=self.schema,
                )
                self.assertEqual(res.status, "ok")
                self.assertTrue(res.injected_identity)
            with self.psycopg.RawCursor(pconn) as rcur:
                for stmt in res.statements:
                    rcur.execute(stmt.sql, stmt.params)
            with pconn.cursor() as cur:
                cur.execute("SELECT id FROM learning.config_lifecycle_events")
                self.assertEqual(cur.fetchall(), [(777,)])
                # Sequence must NOT have been called/advanced during Stage 1 mirror
                cur.execute(f"SELECT is_called FROM {seq_name}")
                self.assertFalse(cur.fetchone()[0], "Stage 1 mirror must NOT advance PG identity sequence (A10)")
            pconn.rollback()

    def test_4_glob_regex_metachars_match_literals_only_in_pg16(self) -> None:
        case = next(c for c in self.corpus["cases"] if c["id"] == "delete_glob_regex_special_chars_escaped")
        sqlite_rows, pg_rows = self._run_dual_case(case)
        _assert_rows_parity(self, case["id"], sqlite_rows, pg_rows, [])
        remaining_ids = [r["probe_id"] for r in pg_rows]
        # Only literal matches rx1 ('foo.(bar)+{1}|^$') and rx3 ('(a+)+$') deleted; regex-like rx2 & rx4 kept!
        self.assertEqual(remaining_ids, ["rx2", "rx4"])

    def test_5_a9_cross_day_tw_utc_and_post_holiday_exact_parity(self) -> None:
        case = next(c for c in self.corpus["cases"] if c["id"] == "a9_cross_day_tw_utc_and_post_holiday_exact")
        sqlite_rows, pg_rows = self._run_dual_case(case)
        _assert_rows_parity(self, case["id"], sqlite_rows, pg_rows, [])
        by_id = {r["probe_id"]: r for r in pg_rows}
        # 2026-12-20T23:59:59+08:00 == 2026-12-20 15:59:59 UTC (+1s -> 16:00:00)
        self.assertEqual(by_id["tw-2359"]["payload"], "2026-12-20")
        self.assertEqual(by_id["tw-2359"]["updated_at"], "2026-12-20 16:00:00")
        # 2026-12-21T00:01:00+08:00 == 2026-12-20 16:01:00 UTC (+1s -> 16:01:01)
        self.assertEqual(by_id["tw-0001"]["payload"], "2026-12-20")
        self.assertEqual(by_id["tw-0001"]["updated_at"], "2026-12-20 16:01:01")
        # UTC year boundary
        self.assertEqual(by_id["utc-nye"]["payload"], "2026-12-31")
        self.assertEqual(by_id["utc-nye"]["updated_at"], "2027-01-01 00:00:01")
        # Post-holiday first trading day (2027-01-04 08:30 TW == 00:30 UTC)
        self.assertEqual(by_id["post-hol"]["payload"], "2027-01-04")
        self.assertEqual(by_id["post-hol"]["updated_at"], "2027-01-04 00:30:00")

    def test_6_f1_all_16_retention_tables_exact_delete_and_count_mismatch_zero_rows_pg16(self) -> None:
        ret_cases = [c for c in self.corpus["cases"] if c["category"] == "retention_exact_delete"]
        single_table_cases = [c for c in ret_cases if c["id"] != "retention_exact_delete_count_mismatch_zero_rows"]
        self.assertEqual(len(single_table_cases), 16)
        for case in single_table_cases:
            sqlite_rows, pg_rows = self._run_dual_case(case)
            _assert_rows_parity(self, case["id"], sqlite_rows, pg_rows, case.get("clock_columns", []))
            # Exactly 1 old eligible row deleted, 1 newer/ineligible row preserved on BOTH SQLite and PG16
            self.assertEqual(len(pg_rows), 1, f"[{case['id']}] expected 1 surviving row, got {len(pg_rows)}")

        # Count-mismatch 0-row guard: BOTH SQLite and PG16 must delete 0 rows (both rows survive)
        cm_case = next(c for c in ret_cases if c["id"] == "retention_exact_delete_count_mismatch_zero_rows")
        sqlite_rows, pg_rows = self._run_dual_case(cm_case)
        _assert_rows_parity(self, cm_case["id"], sqlite_rows, pg_rows, [])
        self.assertEqual(len(pg_rows), 2, "Count-mismatch guard failed: PG16 must delete 0 rows when count mismatches")
        self.assertEqual([r["decision_id"] for r in pg_rows], ["dec-m1", "dec-m2"])

    def test_7_suggestions_max_min_null_json_trunc_like_backslash_pg16(self) -> None:
        # Suggestion 1: scalar MAX/MIN NULL propagation
        c1 = next(c for c in self.corpus["cases"] if c["id"] == "a8_scalar_max_min_null_propagation")
        s1, p1 = self._run_dual_case(c1)
        _assert_rows_parity(self, c1["id"], s1, p1, [])
        self.assertIsNone(p1[0]["avg_price_error"])
        self.assertIsNone(p1[0]["accuracy_in_low_risk"])
        self.assertAlmostEqual(p1[0]["accuracy_in_high_risk"], 0.75)

        # Suggestion 2: CAST(json_extract(...) AS INTEGER) truncates float 12.9 -> 12 without 22P02
        c2 = next(c for c in self.corpus["cases"] if c["id"] == "a8_json_extract_float_cast_to_bigint_trunc")
        s2, p2 = self._run_dual_case(c2)
        _assert_rows_parity(self, c2["id"], s2, p2, [])
        self.assertEqual(p2[0]["total_count"], 12)
        self.assertEqual(p2[0]["correct_count"], 7)

        # Suggestion 3: LIKE without ESCAPE emits ILIKE ... ESCAPE '' (literal backslash matches)
        c3 = next(c for c in self.corpus["cases"] if c["id"] == "glob_like_backslash_literal_parity")
        s3, p3 = self._run_dual_case(c3)
        _assert_rows_parity(self, c3["id"], s3, p3, [])
        by_id = {r["probe_id"]: r["payload"] for r in p3}
        self.assertEqual(by_id["bs1"], "matched_bs")
        self.assertEqual(by_id["bs2"], "dirSub_Item")

    def test_8_f1_pg16_prepare_gate_all_corpus_and_static_ok_statements(self) -> None:
        """F1 PG PREPARE gate: EVERY `ok` statement from both the golden corpus (including
        verbatim TS retention & 41-column cold stats SQL) AND the full static writer scan
        MUST successfully `PREPARE` in PostgreSQL 16 (catches 42702 ambiguous columns, type
        mismatches, invalid syntax, etc.)."""
        corpus_ok_stmts: list[tuple[str, str]] = []
        for case in self.corpus["cases"]:
            if case["expected_status"] != "ok":
                continue
            live_res = translate_dml(
                case["input_sql"],
                case["input_params"],
                d1_meta=case.get("d1_meta"),
                schema=self.schema,
            )
            self.assertEqual(live_res.status, "ok", f"[PREPARE gate] {case['id']} failed translate: {live_res.reason}")
            for idx, st in enumerate(live_res.statements):
                corpus_ok_stmts.append((f"corpus:{case['id']}[{idx}]", st.sql))

        _, static_items, _, _ = corpus_builder.collect_static_dml_statements(REPO_ROOT, self.schema)
        static_ok_stmts: list[tuple[str, str]] = []
        for item in static_items:
            no_str = re.sub(r"'(?:''|[^'])*'", "''", item["sql"])
            nparams = len(re.findall(r"\?\d*", no_str))
            res = translate_dml(
                item["sql"],
                [None] * nparams,
                d1_meta={"last_row_id": 1, "changes": 1},
                schema=self.schema,
            )
            if res.status == "ok":
                for idx, st in enumerate(res.statements):
                    static_ok_stmts.append((f"static:{item['file']}:{item['line']}[{idx}]", st.sql))

        self.assertGreaterEqual(len(corpus_ok_stmts), 45)
        self.assertGreaterEqual(len(static_ok_stmts), 190)

        failures: list[str] = []
        with self.psycopg.connect(self.dsn, autocommit=True) as pconn:
            with pconn.cursor() as cur:
                for i, (label, pg_sql) in enumerate(corpus_ok_stmts + static_ok_stmts):
                    pname = f"sv_prep_{i}"
                    try:
                        cur.execute(f"PREPARE {pname} AS {pg_sql}")
                        cur.execute(f"DEALLOCATE {pname}")
                    except Exception as exc:
                        failures.append(f"{label}: {type(exc).__name__} ({getattr(exc, 'sqlstate', None)}): {exc}")
        self.assertEqual(
            failures,
            [],
            f"PG16 PREPARE gate failed on {len(failures)} statement(s):\n" + "\n".join(failures[:10]),
        )

    def test_9_f2_translate_flush_entries_predictions_drain_batch_pg16(self) -> None:
        """F2 + F1 live PG16 dual-run: execute a real 3-statement predictions drain batch
        (41-column cold stats -> exact retention DELETE -> receipt INSERT with changes())
        through `translate_flush_entries` and assert exact parity across all 3 tables."""
        captured = corpus_builder._load_captured_retention_ts_sql(REPO_ROOT)
        pred_del_case = next(c for c in self.corpus["cases"] if c["id"] == "retention_exact_delete_predictions")
        rows_json = pred_del_case["input_params"][0]
        cutoff = pred_del_case["input_params"][1]
        deleted_row_id = json.loads(rows_json)[0]["__cursor_key"]

        batch_entries = [
            {
                "seq": 1,
                "group": "drain-pred-batch-1",
                "sql": captured["prediction_cold_stats_sql"],
                "params": [json.dumps([deleted_row_id])],
                "d1_meta": {"changes": 1, "last_row_id": 0},
            },
            {
                "seq": 2,
                "group": "drain-pred-batch-1",
                "sql": pred_del_case["input_sql"],
                "params": [rows_json, cutoff],
                "d1_meta": {"changes": 1, "last_row_id": 0},
            },
            {
                "seq": 3,
                "group": "drain-pred-batch-1",
                "sql": captured["receipt_insert_sql"],
                "params": ["art-pred-drain-1", "sha256:" + "b" * 64, "predictions", 1, 1],
                "d1_meta": {"changes": 1, "last_row_id": 1},
            },
        ]

        # 1. SQLite execution
        scon = sqlite3.connect(":memory:")
        scon.row_factory = sqlite3.Row
        try:
            scon.executescript(self.learning_sql)
            for st in pred_del_case["setup_sqlite_sql"]:
                scon.execute(st["sql"], [_decode_for_sqlite(p) for p in st.get("params", [])])
            for e in batch_entries:
                scon.execute(e["sql"], [_decode_for_sqlite(p) for p in e["params"]])
            sq_pred = [dict(r) for r in scon.execute("SELECT * FROM predictions ORDER BY id").fetchall()]
            sq_cold = [dict(r) for r in scon.execute("SELECT * FROM prediction_cold_stats_v1 ORDER BY stock_id, model_name").fetchall()]
            sq_rec = [dict(r) for r in scon.execute("SELECT * FROM learning_retention_releases_v1 ORDER BY artifact_id").fetchall()]
        finally:
            scon.close()

        # 2. PG16 execution via translate_flush_entries
        # F10: prediction_cold_stats_sql uses SUM(REAL) -> returns unsupported with table='prediction_cold_stats_v1'
        # so S1-3/S1-4 queues it for keyrange catch-up, while the exact DELETE and receipt INSERT stay ok!
        translated = translate_flush_entries(batch_entries, schema=self.schema)
        self.assertEqual([r.status for r in translated], ["unsupported", "ok", "ok"])
        self.assertEqual(translated[0].reason, "sum_non_bigint_unsupported")
        self.assertEqual(translated[0].table, "prediction_cold_stats_v1")
        self.assertEqual(translated[0].tables, ("prediction_cold_stats_v1",))

        with self.psycopg.connect(self.dsn) as pconn:
            with pconn.cursor() as cur:
                for tbl in ("predictions", "prediction_cold_stats_v1", "learning_retention_releases_v1"):
                    cur.execute(f"TRUNCATE TABLE learning.{tbl} RESTART IDENTITY CASCADE")
            with self.psycopg.RawCursor(pconn) as rcur:
                for st in pred_del_case["setup_sqlite_sql"]:
                    sres = translate_dml(st["sql"], st.get("params", []), schema=self.schema)
                    self.assertEqual(sres.status, "ok")
                    for stmt in sres.statements:
                        rcur.execute(stmt.sql, stmt.params)
                for tres in translated[1:]:
                    for stmt in tres.statements:
                        rcur.execute(stmt.sql, stmt.params)
            with pconn.cursor(row_factory=self.psycopg.rows.dict_row) as cur:
                cur.execute("SELECT * FROM learning.predictions ORDER BY id")
                pg_pred = [{k: v for k, v in dict(r).items() if k != "legacy_rowid"} for r in cur.fetchall()]
                cur.execute("SELECT * FROM learning.learning_retention_releases_v1 ORDER BY artifact_id")
                pg_rec = [{k: v for k, v in dict(r).items() if k != "legacy_rowid"} for r in cur.fetchall()]
            pconn.rollback()

        _assert_rows_parity(self, "f2_drain_predictions", sq_pred, pg_pred, [])
        _assert_rows_parity(self, "f2_drain_receipt", sq_rec, pg_rec, ["released_at"])
        self.assertEqual(len(pg_pred), 1)
        self.assertEqual(len(sq_cold), 1)
        self.assertEqual(pg_rec[0]["row_count"], 1)

    def test_10_f8_f9_f10_dual_run_parity_pg16(self) -> None:
        """F8 + F9 + F10 live PG16 dual-run assertions: BIGINT * 0.25 -> 2.5,
        ORDER BY nullable ASC NULLS FIRST / DESC NULLS LAST, boolean -> TEXT '1'/'0'/NULL,
        and SUM(CASE ... 1 ELSE 0) integer summation parity."""
        c_mul = next(c for c in self.corpus["cases"] if c["id"] == "f8_mul_bigint_by_float_param_parity")
        s_mul, p_mul = self._run_dual_case(c_mul)
        _assert_rows_parity(self, c_mul["id"], s_mul, p_mul, [])
        self.assertAlmostEqual(p_mul[0]["trust_strength"], 2.5)

        c_sum = next(c for c in self.corpus["cases"] if c["id"] == "f10_sum_bigint_case_parity")
        s_sum, p_sum = self._run_dual_case(c_sum)
        _assert_rows_parity(self, c_sum["id"], s_sum, p_sum, ["updated_at"])
        self.assertEqual(p_sum[0]["d_total"], 2)
        self.assertEqual(p_sum[0]["d_correct"], 1)

        c_asc = next(c for c in self.corpus["cases"] if c["id"] == "f9_order_by_nullable_asc_limit_1")
        s_asc, p_asc = self._run_dual_case(c_asc)
        _assert_rows_parity(self, c_asc["id"], s_asc, p_asc, [])
        self.assertEqual(p_asc[0]["payload"], "b_null")

        c_desc = next(c for c in self.corpus["cases"] if c["id"] == "f9_order_by_nullable_desc_limit_1")
        s_desc, p_desc = self._run_dual_case(c_desc)
        _assert_rows_parity(self, c_desc["id"], s_desc, p_desc, [])
        self.assertEqual(p_desc[0]["payload"], "a_nonnull")

        c_bool = next(c for c in self.corpus["cases"] if c["id"] == "f9_boolean_expr_to_text_parity")
        s_bool, p_bool = self._run_dual_case(c_bool)
        _assert_rows_parity(self, c_bool["id"], s_bool, p_bool, [])
        by_sym = {r["symbol"]: r["trust_reason"] for r in p_bool}
        self.assertEqual(by_sym, {"b-true": "1", "b-false": "0", "b-null": None})
