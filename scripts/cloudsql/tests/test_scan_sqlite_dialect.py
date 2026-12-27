#!/usr/bin/env python3
"""Offline unit & contract tests for scripts/cloudsql/scan_sqlite_dialect.py (Card #683 / S0-4 r4).

N2' CI-stability contract:
  - `TestScanSqliteDialectRealRepo` asserts ONLY structural, schema, type, and fail-closed
    invariants on the real repo checkout — ZERO hardcoded prod table/dialect count floors and
    ZERO assertions requiring specific prod files to retain SQLite dialects (so Stage 1
    deletions and unrelated `main` schema changes can never false-fail GitHub CI).
  - Exact count, dialect-category, dynamic `key_mode`, `last_row_id`, `SELECT *`, `S1-B3`
    native-identity batching, and ratchet mutation contracts are exhaustively asserted in
    isolated synthetic fixture repos (`TestSyntheticFullDialectAndBatchingContracts`,
    `TestLexerFStringsAndFailClosed`, `TestBaselineRatchetFailClosedAndMutations`).
"""
from __future__ import annotations

import contextlib
import io
import json
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import scan_sqlite_dialect as scanner  # noqa: E402

VALID_KEY_MODES: frozenset[str] = frozenset(
    {
        "SINGLE_ALIAS",
        "SINGLE_LEGACY_ROWID",
        "SINGLE_WITHOUT_ROWID",
        "UNIFORM_ALIAS",
        "UNIFORM_LEGACY_ROWID",
        "MIXED_KEY",
    }
)


class TestScanSqliteDialectRealRepo(unittest.TestCase):
    """Pure structural & fail-closed invariants against the live repo checkout (zero prod-count floors)."""

    plan: dict
    counts: dict
    classifier: scanner.ImpactClassifier

    @classmethod
    def setUpClass(cls) -> None:
        cls.classifier = scanner.ImpactClassifier(REPO_ROOT)
        cls.plan, cls.counts = scanner.run_audit(REPO_ROOT)

    def test_schema_catalog_structural_invariants_across_7_domains(self) -> None:
        sc = self.plan["schema_catalog_summary"]
        self.assertGreater(sc["unique_tables"], 0)
        self.assertEqual(
            sc["rowid_alias_tables"] + sc["legacy_rowid_tables"] + sc["without_rowid_tables"],
            sc["unique_tables"],
        )

        catalog = scanner.load_table_catalog(REPO_ROOT)
        self.assertEqual(len(catalog), sc["unique_tables"])
        seen_domains: set[str] = set()
        for tname, info in catalog.items():
            self.assertEqual(info["table"], tname)
            self.assertIsInstance(info["domains"], list)
            self.assertTrue(info["domains"])
            seen_domains.update(info["domains"])
            self.assertIsInstance(info["has_rowid_alias"], bool)
            self.assertIsInstance(info["without_rowid"], bool)
            self.assertIsInstance(info["needs_legacy_rowid"], bool)
            self.assertEqual(info["needs_legacy_rowid"], (not info["without_rowid"]) and (not info["has_rowid_alias"]))
        self.assertTrue(set(scanner.DOMAINS).issubset(seen_domains))

    def test_fail_closed_zero_unclassified_unresolved_unparsed_and_rowid_schema(self) -> None:
        rs = self.plan["rowid_summary"]
        self.assertEqual(rs["unclassified_lines"], 0)
        self.assertEqual(rs["unresolved_dynamic_lines"], 0)
        self.assertEqual(self.plan["unparsed_file_count"], 0)
        self.assertEqual(self.counts["unparsed_file_count"], 0)
        self.assertEqual(rs["total_lines"], len(self.plan["rowid_hits"]))
        self.assertEqual(sum(rs["by_category"].values()), rs["total_lines"])

        sql_hits = [h for h in self.plan["rowid_hits"] if h["requires_pg_rewrite"]]
        self.assertEqual(rs["sql_rewrite_lines"], len(sql_hits))
        self.assertEqual(sum(rs["by_key_mode"].values()), rs["sql_rewrite_lines"])

        for hit in self.plan["rowid_hits"]:
            self.assertIn(hit["category"], scanner.VALID_ROWID_CATEGORIES)
            self.assertNotEqual(hit["category"], "unclassified")
            self.assertIsInstance(hit["line"], int)
            self.assertGreater(hit["line"], 0)
            self.assertTrue(hit["pg_rewrite_sql"], f"Empty pg_rewrite_sql on {hit['file']}:{hit['line']}")
            self.assertFalse(hit["file"].startswith("scripts/cloudsql/"))
            self.assertFalse(scanner.is_test_path(hit["file"]), f"Test path leaked: {hit['file']}")
            self.assertIsInstance(hit["native_identity_hit"], bool)
            self.assertTrue(hit["cd_units"])
            if hit["requires_pg_rewrite"]:
                self.assertIn(hit["key_mode"], VALID_KEY_MODES, f"Invalid key_mode on {hit['file']}:{hit['line']}")
                self.assertTrue(hit["target_tables"], f"Empty target_tables on {hit['file']}:{hit['line']}")
                for entry in hit["target_tables"]:
                    self.assertTrue(entry["table"])
                    self.assertIn("domain", entry)
                    self.assertIn("rowid_alias", entry)
                    self.assertIsInstance(entry["has_rowid_alias"], bool)
                    self.assertIsInstance(entry["without_rowid"], bool)

    def test_last_row_id_select_star_and_a3_ratchet_schema_consistency(self) -> None:
        # last_row_id structural consistency
        lri_hits = self.plan["last_row_id_hits"]
        ls = self.plan["last_row_id_summary"]
        self.assertEqual(ls["total_lines"], len(lri_hits))
        self.assertEqual(ls["sql_rewrite_lines"], sum(1 for h in lri_hits if h["requires_pg_rewrite"]))
        for h in lri_hits:
            self.assertTrue(h["file"])
            self.assertGreater(h["line"], 0)
            self.assertTrue(h["pg_rewrite_plan"])
            self.assertIsInstance(h["native_identity_hit"], bool)
            self.assertTrue(h["cd_units"])

        # Ratchet metrics schema & non-negative int invariant across all 19 RATCHET_KEYS
        rm = self.counts["ratchet_metrics"]
        self.assertEqual(set(rm.keys()), set(scanner.RATCHET_KEYS))
        for key in scanner.RATCHET_KEYS:
            self.assertIs(type(rm[key]), int, f"Non-int ratchet metric {key}={rm[key]!r}")
            self.assertGreaterEqual(rm[key], 0)

        a3 = self.plan["a3_dialect_refresh"]
        for key in scanner.ALL_A3_KEYS:
            self.assertEqual(a3["dedup_counts"][key], rm[key])
            self.assertGreaterEqual(a3["dedup_file_counts"][key], 0)
            self.assertIn(key, a3["pg_rewrite_guidance"])
            self.assertTrue(a3["pg_rewrite_guidance"][key])

        # LIKE summary consistency & per-site needs_ilike contract
        lsum = a3["like_summary"]
        self.assertEqual(lsum["total"], a3["dedup_counts"]["like_op"])
        self.assertEqual(lsum["needs_ilike_count"] + lsum["keep_like_count"], lsum["total"])
        like_locs = a3["locations"]["like_op"]
        self.assertEqual(len(like_locs), lsum["total"])
        for loc in like_locs:
            self.assertIsInstance(loc["needs_ilike"], bool)
            self.assertTrue(loc["ilike_reason"])
            self.assertIn(loc["target_db"], {"d1_and_pg", "local_sqlite"})

        # Phase 1 comparison rows all carry non-empty explanations
        self.assertEqual(len(a3["phase1_comparison"]), len(scanner.PHASE1_899E4B5E_BASELINE))
        for row in a3["phase1_comparison"]:
            self.assertTrue(row["delta_explanation"])

        # SELECT * adapter recommendation contract
        ss = self.plan["select_star_legacy_rowid"]
        self.assertEqual(ss["recommendation"]["decision"], "STRIP_UNPROJECTED_LEGACY_ROWID_IN_STAGE1_ADAPTER")
        self.assertIn("original unaliased column name", ss["recommendation"]["exact_rule"])
        self.assertEqual(ss["explicit_select_star_count"], len(ss["explicit_hits"]))
        self.assertEqual(ss["dynamic_select_star_count"], len(ss["dynamic_hits"]))

        # Dynamic line-bounds self-consistency on any reported TS locations (never requires a specific file!)
        for loc in a3["locations"]["instr_func"][:10]:
            p = REPO_ROOT / loc["file"]
            self.assertTrue(p.is_file())
            file_lines = p.read_text(encoding="utf-8", errors="replace").splitlines()
            self.assertTrue(1 <= loc["line"] <= len(file_lines))
            self.assertRegex(file_lines[loc["line"] - 1], re.compile(r"\binstr\s*\(", re.IGNORECASE))

    def test_stage1_pr_batching_internal_consistency_and_zero_own_impact(self) -> None:
        batches = self.plan["stage1_pr_batching"]
        batch_list = batches["batches"]
        by_id = {b["batch_id"]: b for b in batch_list}

        self.assertEqual(
            batches["total_new_grants_required"],
            sum(1 for b in batch_list if b["new_grant"]),
        )
        s1_b3 = by_id["S1-B3-consolidated-native-identity"]
        self.assertEqual(batches["native_identity_mandatory_file_count"], len(s1_b3["files"]))
        self.assertEqual(s1_b3["new_grant"], len(s1_b3["files"]) > 0)

        # No local_sqlite file may appear in any active Stage 1 batch; S1-B3 holds ONLY native_identity files
        for b in batch_list:
            self.assertEqual(b["file_count"], len(b["files"]))
            for item in b["files"]:
                self.assertNotEqual(item["target_db"], "local_sqlite", f"local_sqlite leaked into {b['batch_id']}: {item['file']}")
                if b["batch_id"] == "S1-B3-consolidated-native-identity":
                    self.assertTrue(item["native_identity_hit"], f"Non-NI file in S1-B3: {item['file']}")
                else:
                    self.assertFalse(item["native_identity_hit"], f"NI file leaked into {b['batch_id']}: {item['file']}")

        for item in batches["local_sqlite_native_identity_excluded"]["files"]:
            self.assertEqual(item["target_db"], "local_sqlite")
            self.assertTrue(item["native_identity_hit"])

        self.assertIn("S1-B3", batches["select_star_native_identity_conditional"]["rule"])

        # S0-4 deliverables themselves MUST hit 0 CD units & 0 native identity
        for own_file in (
            "scripts/cloudsql/scan_sqlite_dialect.py",
            "scripts/cloudsql/tests/test_scan_sqlite_dialect.py",
        ):
            self.assertFalse(self.classifier.is_native_identity(own_file))
            self.assertEqual(self.classifier.cd_units_for(own_file), ["none"])


class TestSyntheticFullDialectAndBatchingContracts(unittest.TestCase):
    """Exhaustive exact-count & classification contracts on an isolated synthetic fixture repo (immune to `main` drift)."""

    def setUp(self) -> None:
        self.tmp_dir = Path(tempfile.mkdtemp(prefix="test_s0_4_full_fixture_"))
        self.addCleanup(shutil.rmtree, self.tmp_dir, ignore_errors=True)

        # 7 domain schema files covering rowid-alias, legacy_rowid, and WITHOUT ROWID
        schemas_dir = self.tmp_dir / "worker" / "domain-schemas"
        schemas_dir.mkdir(parents=True)
        (schemas_dir / "learning.sql").write_text(
            """
            CREATE TABLE predictions (id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT);
            CREATE TABLE active8_oof_predictions (cohort_id TEXT, prediction_date TEXT, val REAL, PRIMARY KEY (cohort_id, prediction_date));
            CREATE TABLE allocator_ev_oof_snapshots (cohort_id TEXT, snapshot_date TEXT, val REAL, PRIMARY KEY (cohort_id, snapshot_date));
            CREATE TABLE l4_oof_predictions (cohort_id TEXT, prediction_date TEXT, val REAL, PRIMARY KEY (cohort_id, prediction_date));
            CREATE TABLE allocator_ev_feature_snapshot_staging (run_id TEXT, stock_id TEXT, PRIMARY KEY (run_id, stock_id));
            CREATE TABLE s12_replay_cold_rewards_v1 (k TEXT PRIMARY KEY, val REAL) WITHOUT ROWID;
            """,
            encoding="utf-8",
        )
        (schemas_dir / "market.sql").write_text(
            """
            CREATE TABLE stock_prices (id INTEGER PRIMARY KEY AUTOINCREMENT, stock_id TEXT, date TEXT, close REAL);
            CREATE TABLE chip_data (id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT, date TEXT);
            CREATE TABLE technical_indicators (id INTEGER PRIMARY KEY AUTOINCREMENT, stock_id TEXT, date TEXT);
            CREATE TABLE margin_data (id INTEGER PRIMARY KEY AUTOINCREMENT, stock_id TEXT, date TEXT);
            CREATE TABLE canonical_market_daily (symbol TEXT, date TEXT, close REAL, PRIMARY KEY (symbol, date));
            """,
            encoding="utf-8",
        )
        (schemas_dir / "paper.sql").write_text(
            """
            CREATE TABLE paper_orders (id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT, price REAL);
            CREATE TABLE l4_portfolio_plans_v1 (plan_id TEXT PRIMARY KEY, payload_json TEXT);
            """,
            encoding="utf-8",
        )
        (schemas_dir / "ops.sql").write_text(
            """
            CREATE TABLE finlab_backfill_runs (run_id TEXT PRIMARY KEY, status TEXT);
            CREATE TABLE scheduler_execution_tickets_v1 (ticket_id TEXT PRIMARY KEY, last_summary TEXT);
            """,
            encoding="utf-8",
        )
        (schemas_dir / "core.sql").write_text(
            "CREATE TABLE chat_sessions (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT);\n",
            encoding="utf-8",
        )
        (schemas_dir / "execution.sql").write_text(
            "CREATE TABLE broker_execution_events (event_id TEXT PRIMARY KEY, filled_shares INTEGER);\n",
            encoding="utf-8",
        )
        (schemas_dir / "research.sql").write_text(
            "CREATE TABLE backtest_results (id INTEGER PRIMARY KEY AUTOINCREMENT, run_date TEXT);\n",
            encoding="utf-8",
        )

        # Create synthetic production source files exercising EVERY dialect category & dynamic key_mode
        (self.tmp_dir / "worker" / "src" / "lib" / "riskChecks").mkdir(parents=True)
        (self.tmp_dir / "worker" / "src" / "monitoring").mkdir(parents=True)
        (self.tmp_dir / "worker" / "src" / "routes").mkdir(parents=True)
        (self.tmp_dir / "ml-controller" / "services").mkdir(parents=True)
        (self.tmp_dir / "ml-service" / "app").mkdir(parents=True)

        # 1. Dynamic UNIFORM_LEGACY_ROWID (`oof_storage_archive.py`)
        (self.tmp_dir / "ml-controller" / "services" / "oof_storage_archive.py").write_text(
            """
TABLES = {
    'active8_oof_predictions': 'prediction_date',
    'allocator_ev_oof_snapshots': 'snapshot_date',
    'l4_oof_predictions': 'prediction_date',
}
def step(query, table, day):
    return query(f'SELECT rowid AS _archive_rowid, * FROM {table} WHERE cohort_id=? AND {day}<? AND rowid>? ORDER BY rowid LIMIT ?')
""",
            encoding="utf-8",
        )

        # 2. Dynamic UNIFORM_ALIAS (`retentionArchiveOnly.ts` + `retentionMarketScan.ts`) & MIXED_KEY (`retentionExactRows.ts`)
        (self.tmp_dir / "worker" / "src" / "lib" / "retentionArchiveOnly.ts").write_text(
            """
function tableSource(d: string, table: string, col: string) {
  return { fromSql: table, keyExpression: `${table}.rowid`, deleteTable: table, deleteKeyColumn: 'rowid' }
}
function marketSource(table: string, key: string) { return tableSource('market', table, 'date') }
export const POLICY_CONFIGS = {
  m: [marketSource('stock_prices', 'stock_id'), marketSource('chip_data', 'symbol'), marketSource('technical_indicators', 'stock_id'), marketSource('margin_data', 'stock_id')],
  l: [tableSource('learning', 'predictions', 'prediction_date'), tableSource('learning', 'active8_oof_predictions', 'prediction_date')],
}
""",
            encoding="utf-8",
        )
        (self.tmp_dir / "worker" / "src" / "lib" / "retentionMarketScan.ts").write_text(
            """
export function recentMarketRowsArchiveScan(table: string, key: string): string {
  return `${table}.${key} IS NOT NULL AND ${table}.rowid NOT IN (SELECT protected.rowid FROM ${table} protected)`
}
""",
            encoding="utf-8",
        )
        (self.tmp_dir / "worker" / "src" / "lib" / "retentionExactRows.ts").write_text(
            """
export async function deleteRows(db: any, source: any, table: string) {
  if (!source.deleteTable || source.deleteKeyColumn !== 'rowid') return 0
  return db.prepare(`DELETE FROM ${table} WHERE rowid IN (SELECT row_key FROM matched) RETURNING rowid AS deleted_key`).all()
}
""",
            encoding="utf-8",
        )

        # 3. Dynamic MIXED_KEY in monitoring (`dataReadiness.ts` + `dataSources.ts` with B2 finlab_backfill_runs)
        (self.tmp_dir / "worker" / "src" / "monitoring" / "dataReadiness.ts").write_text(
            """
export async function unlessInserted(db: any, memo: any, table: string) {
  return db.prepare(`SELECT MAX(rowid) AS mark FROM ${table}`).first()
}
async function latestDateStats(db: any, memo: any, table: 'stock_prices' | 'chip_data' | 'technical_indicators') {
  return unlessInserted(db, memo, table)
}
export async function canonicalCheck(db: any, memo: any) {
  return unlessInserted(db, memo, 'canonical_market_daily')
}
""",
            encoding="utf-8",
        )
        (self.tmp_dir / "worker" / "src" / "monitoring" / "dataSources.ts").write_text(
            """
export async function gapFill(db: any) {
  return db.prepare(`SELECT run_id FROM finlab_backfill_runs WHERE rowid = (SELECT MAX(rowid) FROM finlab_backfill_runs)`).first()
}
""",
            encoding="utf-8",
        )

        # 4. Single-table rowid + B4 last_insert_rowid + meta.last_row_id + legacyHotDataRetirement single table
        (self.tmp_dir / "worker" / "src" / "lib" / "legacyHotDataRetirement.ts").write_text(
            """
export async function drain(db: any) {
  return deleteLegacyCutoverRows(
    db,
    'allocator_ev_feature_snapshot_staging',
    'rowid',
    [1, 2],
  )
}
""",
            encoding="utf-8",
        )
        (self.tmp_dir / "worker" / "src" / "lib" / "paperSellTransaction.ts").write_text(
            """
export const SQL = `INSERT INTO paper_settlements (order_id) VALUES (last_insert_rowid())`
""",
            encoding="utf-8",
        )
        (self.tmp_dir / "worker" / "src" / "routes" / "other.ts").write_text(
            """
export async function createChat(db: any) {
  const res = await db.prepare('INSERT INTO chat_sessions (title) VALUES (?)').bind('hi').run()
  return res.meta?.last_row_id
}
""",
            encoding="utf-8",
        )

        # 5. All 16 A3 categories across D1 & local_sqlite files
        (self.tmp_dir / "worker" / "src" / "lib" / "riskChecks" / "p7Streak.ts").write_text(
            """
export const Q1 = `
  SELECT GROUP_CONCAT(DISTINCT symbol),
         SUM(close > 0),
         CAST(json_extract(payload_json, '$.x') AS REAL),
         CAST(close AS REAL)
    FROM stock_prices INDEXED BY idx_sp
   WHERE instr(symbol, 'TW') > 0
     AND date(date) >= time('now', '+8 hours')
     AND unixepoch('now') > 0
`
export const Q2 = `SELECT payload_json -> '$.model_order', payload_json ->> '$.v' FROM l4_portfolio_plans_v1`
export const Q3 = `UPDATE l4_portfolio_plans_v1 SET payload_json = json_set(payload_json, '$.k', json_array(1, 2)), x = json_insert(payload_json, '$.b', json_remove(payload_json, '$.c')), y = json('{"a":1}')`
""",
            encoding="utf-8",
        )
        (self.tmp_dir / "worker" / "src" / "lib" / "dialectsMisc.ts").write_text(
            """
export const A = `INSERT OR REPLACE INTO finlab_backfill_runs (run_id, status) VALUES (?, ?)`
export const B = `INSERT OR IGNORE INTO stock_prices (stock_id, date, close) VALUES (?, ?, ?)`
export const C = `SELECT IFNULL(status, ''), typeof(status) FROM finlab_backfill_runs WHERE run_id GLOB 'r-*'`
export const D = `SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'abc%' AND name NOT LIKE '%.%' AND LOWER(name) LIKE 'foo%' AND name LIKE ?`
export const E = `UPDATE broker_execution_events SET filled_shares = MAX(filled_shares, ?), extra = MIN(10, MAX(0, filled_shares))`
export const F = `INSERT INTO finlab_backfill_runs (run_id, status) VALUES ('r', CASE WHEN changes()=1 THEN 'ok' ELSE 'err' END)`
export const G = `SELECT * FROM l4_portfolio_plans_v1`
export const H = `SELECT COUNT(*) FROM l4_portfolio_plans_v1`
export const I = `SELECT id FROM stock_prices WHERE rowid = ?`
""",
            encoding="utf-8",
        )
        # Non-SQL formula label in ml-service MUST NOT be counted as scalar_max_min; Python f-strings tested too
        (self.tmp_dir / "ml-service" / "app" / "feature_selection.py").write_text(
            """
def label(a, b):
    source = "max(dynamic_embargo,label_horizon_days)"
    msg = f"epoch={min(a, b)} done"
    pred = f'category LIKE {q("%" + a + "%")}'
    return source, msg, pred
""",
            encoding="utf-8",
        )
        # Local-SQLite native-identity file (`native_paper_sandbox.py` is in LOCAL_SQLITE_FILES)
        (self.tmp_dir / "ml-controller" / "services" / "native_paper_sandbox.py").write_text(
            """
import sqlite3
class PrivatePaperStore:
    def run(self):
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("SELECT changes()")
        return self.db.execute("SELECT 1").lastrowid
""",
            encoding="utf-8",
        )
        # D1-path Python file using PRAGMA (`paired_nav_schema.py`)
        (self.tmp_dir / "ml-controller" / "services" / "paired_nav_schema.py").write_text(
            """
def verify(query):
    return query("SELECT name, sql FROM sqlite_master WHERE type='table'")
""",
            encoding="utf-8",
        )

    def test_exact_a3_f5_rowid_keymodes_last_row_id_select_star_and_s1_b3_batching(self) -> None:
        plan, counts = scanner.run_audit(self.tmp_dir)
        rm = counts["ratchet_metrics"]
        a3 = plan["a3_dialect_refresh"]

        # Zero fail-closed anomalies
        self.assertEqual(plan["rowid_summary"]["unclassified_lines"], 0)
        self.assertEqual(plan["rowid_summary"]["unresolved_dynamic_lines"], 0)
        self.assertEqual(plan["unparsed_file_count"], 0)

        # Exact counts across ALL 16 A3/F5 categories in synthetic fixture
        self.assertEqual(rm["indexed_by"], 1)
        self.assertEqual(rm["insert_or_replace"], 1)
        self.assertEqual(rm["insert_or_ignore"], 1)
        self.assertEqual(rm["group_concat"], 1)
        self.assertEqual(rm["ifnull"], 1)
        self.assertEqual(rm["typeof"], 1)
        self.assertEqual(rm["sum_bool_heuristic"], 1)
        self.assertEqual(rm["sqlite_master_pragma"], 3)  # dialectsMisc + native_paper_sandbox + paired_nav_schema
        self.assertEqual(rm["glob"], 1)
        # json_extract(1) + ->(1) + ->>(1) + json_set(1) + json_array(1) + json_insert(1) + json_remove(1) + json(1) = 8
        self.assertEqual(rm["json_funcs"], 8)
        self.assertEqual(a3["json_funcs_breakdown"]["json_arrow_ops_count"], 2)
        ext = a3["json_funcs_breakdown"]["extended_json_fn_counts"]
        self.assertEqual(ext["json_set"], 1)
        self.assertEqual(ext["json_insert"], 1)
        self.assertEqual(ext["json_remove"], 1)
        self.assertEqual(ext["json_array"], 1)
        self.assertEqual(ext["json"], 1)
        # date(1) + time(1) + unixepoch(1) = 3
        self.assertEqual(rm["date_funcs"], 3)
        # MAX(filled_shares, ?) + MIN(10, MAX(0, filled_shares)) + MAX(0, filled_shares) = 3 (excludes feature_selection non-SQL + f-string {min(a,b)})
        self.assertEqual(rm["scalar_max_min"], 3)
        self.assertEqual(rm["instr_func"], 1)
        self.assertEqual(rm["changes_func"], 2)  # dialectsMisc (d1_and_pg) + native_paper_sandbox (local_sqlite)
        changes_by_file = {h["file"]: h for h in a3["locations"]["changes_func"]}
        self.assertEqual(changes_by_file["worker/src/lib/dialectsMisc.ts"]["target_db"], "d1_and_pg")
        self.assertEqual(changes_by_file["ml-controller/services/native_paper_sandbox.py"]["target_db"], "local_sqlite")
        # CAST(json_extract(...) AS REAL) + CAST(close AS REAL) = 2
        self.assertEqual(rm["cast_as_real"], 2)
        # dialectsMisc (4: 'abc%' True, '%.%' False, LOWER 'foo%' False, '?' True) + feature_selection trailing f-string (1: True) = 5
        self.assertEqual(rm["like_op"], 5)
        self.assertEqual(a3["like_summary"], {"total": 5, "needs_ilike_count": 3, "keep_like_count": 2})

        # Verify ALL dynamic key_modes (F4) cleanly resolved
        by_file_rowid = {}
        for h in plan["rowid_hits"]:
            by_file_rowid.setdefault(h["file"], []).append(h)

        self.assertEqual(by_file_rowid["ml-controller/services/oof_storage_archive.py"][0]["key_mode"], "UNIFORM_LEGACY_ROWID")
        self.assertEqual(len(by_file_rowid["ml-controller/services/oof_storage_archive.py"][0]["target_tables"]), 3)
        self.assertEqual(by_file_rowid["worker/src/lib/retentionMarketScan.ts"][0]["key_mode"], "UNIFORM_ALIAS")
        self.assertEqual(len(by_file_rowid["worker/src/lib/retentionMarketScan.ts"][0]["target_tables"]), 4)
        exact_hits = by_file_rowid["worker/src/lib/retentionExactRows.ts"]
        self.assertEqual(len(exact_hits), 2)
        # Line 3 is a host-language string-equality guard (`deleteKeyColumn !== 'rowid'`), not SQL.
        self.assertEqual(exact_hits[0]["category"], "comment_or_var_name")
        self.assertFalse(exact_hits[0]["requires_pg_rewrite"])
        # Line 4 is the actual SQL DELETE ... WHERE rowid IN ... RETURNING rowid statement.
        self.assertEqual(exact_hits[1]["category"], "where_rowid_lookup")
        self.assertTrue(exact_hits[1]["requires_pg_rewrite"])
        self.assertEqual(exact_hits[1]["key_mode"], "MIXED_KEY")
        self.assertIn("keyColumn", exact_hits[1]["pg_rewrite_sql"])
        self.assertEqual(by_file_rowid["worker/src/monitoring/dataReadiness.ts"][0]["key_mode"], "MIXED_KEY")
        self.assertEqual(by_file_rowid["worker/src/lib/legacyHotDataRetirement.ts"][0]["key_mode"], "SINGLE_LEGACY_ROWID")
        self.assertEqual(by_file_rowid["worker/src/lib/legacyHotDataRetirement.ts"][0]["target_table"], "allocator_ev_feature_snapshot_staging")
        self.assertEqual(by_file_rowid["worker/src/lib/dialectsMisc.ts"][0]["key_mode"], "SINGLE_ALIAS")
        self.assertIn("B2", by_file_rowid["worker/src/monitoring/dataSources.ts"][0]["pg_rewrite_sql"])

        # last_row_id sites (exact 3 in fixture: paperSellTransaction, other.ts, native_paper_sandbox.py)
        self.assertEqual(plan["last_row_id_summary"]["total_lines"], 3)
        self.assertEqual(plan["last_row_id_summary"]["sql_rewrite_lines"], 2)
        lri_by_file = {h["file"]: h for h in plan["last_row_id_hits"]}
        self.assertIn("B4", lri_by_file["worker/src/lib/paperSellTransaction.ts"]["pg_rewrite_plan"])
        self.assertEqual(lri_by_file["worker/src/routes/other.ts"]["category"], "meta_last_row_id")
        self.assertEqual(lri_by_file["ml-controller/services/native_paper_sandbox.py"]["category"], "local_sqlite")

        # SELECT * excludes COUNT(*) and catches explicit + dynamic legacy_rowid queries
        ss = plan["select_star_legacy_rowid"]
        self.assertEqual(ss["explicit_select_star_count"], 1)
        self.assertEqual(ss["dynamic_select_star_count"], 1)

        # F3: Test build_stage1_pr_batches with stubbed native_identity_set (kills M3_drop_a3_from_s1_b3!)
        clf = scanner.ImpactClassifier(self.tmp_dir)
        clf.native_identity_set = {
            "worker/src/lib/riskChecks/p7Streak.ts",
            "ml-controller/services/paired_nav_schema.py",
            "ml-controller/services/native_paper_sandbox.py",
            "worker/src/lib/paperSellTransaction.ts",
        }
        catalog = scanner.load_table_catalog(self.tmp_dir)
        prod_files = scanner.discover_prod_files(self.tmp_dir)
        dyn_sets = scanner.resolve_dynamic_table_sets(self.tmp_dir, catalog)
        a3_internal = scanner.scan_a3_dialects(self.tmp_dir, prod_files, catalog)
        rowid_hits = scanner.scan_rowid_hits(self.tmp_dir, prod_files, catalog, clf, dyn_sets)
        lri_hits = scanner.scan_last_row_id_hits(self.tmp_dir, prod_files, catalog, clf)
        ss_rep = scanner.scan_select_star_legacy(self.tmp_dir, prod_files, catalog, clf)
        batches = scanner.build_stage1_pr_batches(rowid_hits, lri_hits, a3_internal, ss_rep, clf)

        self.assertEqual(batches["total_new_grants_required"], 1)
        s1_b3 = next(b for b in batches["batches"] if b["batch_id"] == "S1-B3-consolidated-native-identity")
        s1_b3_files = {f["file"] for f in s1_b3["files"]}
        # p7Streak.ts (A3-only!) and paired_nav_schema.py (D1 sqlite_master A3-only!) MUST land in S1-B3
        self.assertEqual(
            s1_b3_files,
            {
                "worker/src/lib/riskChecks/p7Streak.ts",
                "ml-controller/services/paired_nav_schema.py",
                "worker/src/lib/paperSellTransaction.ts",
            },
        )
        # native_paper_sandbox.py is local_sqlite -> excluded from S1-B3
        local_ni_files = {f["file"] for f in batches["local_sqlite_native_identity_excluded"]["files"]}
        self.assertEqual(local_ni_files, {"ml-controller/services/native_paper_sandbox.py"})


class TestLexerFStringsAndFailClosed(unittest.TestCase):
    """Focused unit tests for N1 (Py3.11/3.12 f-string parity), S1 (JS regex/line lexer), S3 (LIKE)."""

    def test_n1_python_fstring_extraction_parity_all_positions(self) -> None:
        cases = [
            ('x = f"a LIKE {p}"', [(1, "a LIKE {expr}")]),
            ('x = f"{min(a, b)} x"', [(1, "{expr} x")]),
            ('x = f"{x} LIKE {y}"', [(1, "{expr} LIKE {expr}")]),
            ('x = f"SELECT {{1}} LIKE {p}"', [(1, "SELECT {1} LIKE {expr}")]),
            ('x = f"{val:.2f} LIKE {p}"', [(1, "{expr} LIKE {expr}")]),
            ('x = f"a { {1: 2} } b"', [(1, "a {expr} b")]),
        ]
        for src, expected in cases:
            got = scanner.extract_string_literals(src, is_py=True)
            self.assertEqual(got, expected, f"Mismatch on {src!r}: got {got!r}")

        nested_src = """x = f'category LIKE {q("%" + p + "%")}'"""
        nested_got = scanner.extract_string_literals(nested_src, is_py=True)
        nested_texts = [t for _, t in nested_got]
        self.assertIn("category LIKE {expr}", nested_texts)
        self.assertEqual(nested_texts.count("%"), 2)

        # Direct test of Py3.11 helper guarantees identical output even when running on Py3.12!
        py311_cases = [
            ("a LIKE {p}", "f", "a LIKE {expr}"),
            ("{min(a, b)} x", "f", "{expr} x"),
            ("{x} LIKE {y}", "f", "{expr} LIKE {expr}"),
            ("SELECT {{1}} LIKE {p}", "f", "SELECT {1} LIKE {expr}"),
            ("{val:.2f} LIKE {p}", "f", "{expr} LIKE {expr}"),
            ("a { {1: 2} } b", "f", "a {expr} b"),
        ]
        for body, prefix, expected_outer in py311_cases:
            out: list[tuple[int, str]] = []
            scanner._extract_py311_fstring(body, prefix, 1, out)
            self.assertEqual(out[-1], (1, expected_outer), f"Py3.11 helper mismatch on {body!r}: {out!r}")

        out_nested: list[tuple[int, str]] = []
        scanner._extract_py311_fstring('category LIKE {q("%" + p + "%")}', "f", 1, out_nested)
        texts_311 = [t for _, t in out_nested]
        self.assertIn("category LIKE {expr}", texts_311)
        self.assertEqual(texts_311.count("%"), 2)

    def test_s1_js_lexer_regex_with_quotes_and_backticks_zero_line_drift(self) -> None:
        ts_src = "\n".join(
            [
                "const r1 = sql.replace(/'/g, \"''\")",
                'const r2 = sql.replace(/"/g, "")',
                "const r3 = sql.replace(/`/g, '')",
                "const r4 = /\\bfrom\\s+[`\"\\[]?([a-z_]+)/gi.test(sql)",
                "const ratio = a / b / c",
                "const q = `SELECT * FROM t",
                "  WHERE instr(col, 'x') > 0`",
            ]
        )
        lits = scanner.extract_string_literals(ts_src, is_py=False)
        q_hits = [(ln, txt) for ln, txt in lits if "SELECT * FROM t" in txt]
        self.assertEqual(len(q_hits), 1, f"Expected 1 SQL template literal, got {lits!r}")
        start_ln, sql_txt = q_hits[0]
        self.assertEqual(start_ln, 6)
        instr_line = start_ln + sql_txt.count("\n", 0, sql_txt.index("instr("))
        self.assertEqual(instr_line, 7)

    def test_s3_like_classification_kills_ascii_ilike_mutation(self) -> None:
        needs_ascii, _ = scanner._classify_like_site("WHERE name LIKE 'abc%'", 11, "'abc%'")
        self.assertTrue(needs_ascii)

        needs_punct, _ = scanner._classify_like_site("WHERE code NOT LIKE '%.%'", 15, "'%.%'")
        self.assertFalse(needs_punct)

        needs_lower, _ = scanner._classify_like_site("WHERE LOWER(name) LIKE 'abc%'", 18, "'abc%'")
        self.assertFalse(needs_lower)

        needs_param, _ = scanner._classify_like_site("WHERE name LIKE ?", 11, "?")
        self.assertTrue(needs_param)


class TestBaselineRatchetFailClosedAndMutations(unittest.TestCase):
    """Isolated fixture tests proving F1 fail-closed baseline, F2/F5/N1/S2/B1/B7/B8 guarantees."""

    def setUp(self) -> None:
        self.tmp_dir = Path(tempfile.mkdtemp(prefix="test_s0_4_r4_"))
        self.addCleanup(shutil.rmtree, self.tmp_dir, ignore_errors=True)

        (self.tmp_dir / "worker" / "domain-schemas").mkdir(parents=True)
        (self.tmp_dir / "worker" / "src" / "lib").mkdir(parents=True)
        (self.tmp_dir / "ml-controller" / "services").mkdir(parents=True)

        (self.tmp_dir / "worker" / "domain-schemas" / "paper.sql").write_text(
            """
            CREATE TABLE sample_alias (id INTEGER PRIMARY KEY AUTOINCREMENT, val TEXT);
            CREATE TABLE sample_legacy (k TEXT PRIMARY KEY, val TEXT);
            CREATE TABLE sample_wo (k TEXT PRIMARY KEY, val TEXT) WITHOUT ROWID;
            """,
            encoding="utf-8",
        )
        (self.tmp_dir / "worker" / "src" / "lib" / "sample.ts").write_text(
            """
            // Comment mentioning rowid, INDEXED BY, json_set, GLOB, LIKE should not count
            export async function load(db: any) {
              const a = await db.prepare('SELECT COUNT(*) FROM sample_legacy').first()
              const b = await db.prepare('SELECT * FROM sample_legacy WHERE k=?').bind('x').all()
              const c = await db.prepare('SELECT id FROM sample_alias ORDER BY rowid DESC LIMIT 1').first()
              return { a, b, c }
            }
            """,
            encoding="utf-8",
        )
        (self.tmp_dir / "worker" / "src" / "lib" / "sample.test.ts").write_text(
            "const q = 'SELECT * FROM sample_legacy ORDER BY rowid DESC LIMIT 1'\n",
            encoding="utf-8",
        )

    def _run_main(self, argv: list[str]) -> tuple[int, str, str]:
        buf_out, buf_err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
            rc = scanner.main(argv)
        return rc, buf_out.getvalue(), buf_err.getvalue()

    def test_f1_baseline_validation_is_fail_closed_and_cross_python_compatible(self) -> None:
        out_dir = self.tmp_dir / "out"
        rc, _, err = self._run_main(["--repo-root", str(self.tmp_dir), "--out-dir", str(out_dir)])
        self.assertEqual(rc, 0, err)
        valid_baseline = json.loads((out_dir / "dialect_counts.json").read_text(encoding="utf-8"))

        plan = json.loads((out_dir / "rowid_rewrite_plan.json").read_text(encoding="utf-8"))
        self.assertEqual(plan["stage1_pr_batching"]["total_new_grants_required"], 0)
        self.assertEqual(plan["rowid_summary"]["total_lines"], 2)
        self.assertEqual(plan["rowid_summary"]["sql_rewrite_lines"], 1)
        self.assertEqual(plan["unparsed_file_count"], 0)

        # N1: baseline generated on a different Python minor version MUST STILL PASS when metrics match
        cross_py_path = self.tmp_dir / "cross_py_baseline.json"
        other_py = "3.11.18" if sys.version_info >= (3, 12) else "3.12.16"
        cross_py_path.write_text(json.dumps({**valid_baseline, "python_version": other_py}), encoding="utf-8")
        rc_cross, out_cross, err_cross = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(cross_py_path), "--no-write"]
        )
        self.assertEqual(rc_cross, 0, err_cross)
        self.assertIn("RATCHET_OK", out_cross)

        bad_cases: list[tuple[str, str]] = [
            ("empty_object", "{}"),
            ("invalid_json", "{not-valid-json"),
            ("empty_metrics", json.dumps({**valid_baseline, "ratchet_metrics": {}})),
            (
                "missing_single_key",
                json.dumps(
                    {
                        **valid_baseline,
                        "ratchet_metrics": {k: v for k, v in valid_baseline["ratchet_metrics"].items() if k != "glob"},
                    }
                ),
            ),
            (
                "non_int_string_value",
                json.dumps(
                    {
                        **valid_baseline,
                        "ratchet_metrics": {**valid_baseline["ratchet_metrics"], "rowid_sql": "1"},
                    }
                ),
            ),
            (
                "bool_value_rejected",
                json.dumps(
                    {
                        **valid_baseline,
                        "ratchet_metrics": {**valid_baseline["ratchet_metrics"], "rowid_sql": True},
                    }
                ),
            ),
            (
                "wrong_schema_version",
                json.dumps({**valid_baseline, "schema_version": "cloudsql-s0-4-dialect-counts-v1"}),
            ),
            (
                "mismatched_scan_roots",
                json.dumps({**valid_baseline, "scan_roots": ["worker/src/monitoring"]}),
            ),
        ]

        for label, payload in bad_cases:
            bpath = self.tmp_dir / f"bad_{label}.json"
            bpath.write_text(payload, encoding="utf-8")
            rc_bad, _, err_bad = self._run_main(
                ["--repo-root", str(self.tmp_dir), "--baseline", str(bpath), "--no-write"]
            )
            self.assertEqual(rc_bad, 2, f"Expected exit 2 for {label}, got {rc_bad} (stderr={err_bad!r})")
            self.assertIn("RATCHET_ERROR", err_bad, f"Missing RATCHET_ERROR on {label}")

        rc_roots, _, err_roots = self._run_main(
            [
                "--repo-root",
                str(self.tmp_dir),
                "--baseline",
                str(out_dir / "dialect_counts.json"),
                "--scan-roots",
                "worker/src/monitoring",
                "--no-write",
            ]
        )
        self.assertEqual(rc_roots, 2, err_roots)
        self.assertIn("scan_roots mismatch", err_roots)

    def test_f2_f5_n1_ratchet_catches_fragments_and_new_categories(self) -> None:
        out_dir = self.tmp_dir / "out"
        rc_init, _, err_init = self._run_main(["--repo-root", str(self.tmp_dir), "--out-dir", str(out_dir)])
        self.assertEqual(rc_init, 0, err_init)
        baseline_path = out_dir / "dialect_counts.json"

        rc_eq, out_eq, _ = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_eq, 0)
        self.assertIn("RATCHET_OK", out_eq)

        sample_ts = self.tmp_dir / "worker" / "src" / "lib" / "sample.ts"
        orig_text = sample_ts.read_text(encoding="utf-8")

        mutations: list[tuple[str, str]] = [
            ("rowid_sql", "\nexport const m = 'SELECT val FROM sample_legacy ORDER BY rowid DESC LIMIT 1'\n"),
            ("indexed_by", "\nexport const m = 'INDEXED BY idx_sample'\n"),
            ("json_funcs", "\nexport const m = \"SET payload = json_set(payload, '$.k', ?)\"\n"),
            ("json_funcs", "\nexport const m = \"SELECT payload -> '$.model_order' FROM sample_legacy\"\n"),
            ("glob", "\nexport const m = \"AND code GLOB 'TW*'\"\n"),
            ("ifnull", "\nexport const m = \"AND IFNULL(val, '') = ''\"\n"),
            ("group_concat", "\nexport const m = \"GROUP_CONCAT(DISTINCT val)\"\n"),
            ("date_funcs", "\nexport const m = \"WHEN time('now', '+8 hours') < '15:00:00'\"\n"),
            ("scalar_max_min", "\nexport const m = \"SET attempts = MAX(attempts, ?)\"\n"),
            ("instr_func", "\nexport const m = \"AND instr(val, 'foo') > 0\"\n"),
            ("changes_func", "\nexport const m = \"CASE WHEN changes() = 1 THEN 1 ELSE 0 END\"\n"),
            ("cast_as_real", "\nexport const m = \"CAST(json_extract(val, '$.x') AS REAL)\"\n"),
            ("like_op", "\nexport const m = \"AND val LIKE '%Alpha%'\"\n"),
        ]
        for expected_metric, snippet in mutations:
            sample_ts.write_text(orig_text + snippet, encoding="utf-8")
            rc_m, _, err_m = self._run_main(
                ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
            )
            self.assertEqual(rc_m, 1, f"Expected rc=1 for mutation {expected_metric}, snippet={snippet!r}")
            self.assertIn("RATCHET_FAIL", err_m)
            self.assertIn(expected_metric, err_m, f"Expected metric {expected_metric} in stderr: {err_m}")

        # N1 Python f-string tests: trailing interpolation LIKE caught; Python {min(a, b)} NOT counted as SQL!
        sample_ts.write_text(orig_text, encoding="utf-8")
        py_svc = self.tmp_dir / "ml-controller" / "services" / "helper.py"
        py_svc.write_text('def log(a, b):\n    return f"epoch={min(a, b)} done"\n', encoding="utf-8")
        rc_py_ok, _, err_py_ok = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_py_ok, 0, f"Python f-string {{min(a, b)}} falsely tripped ratchet: {err_py_ok}")

        py_svc.write_text('def pred(p):\n    return f"category LIKE {p}"\n', encoding="utf-8")
        rc_py_like, _, err_py_like = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_py_like, 1)
        self.assertIn("like_op", err_py_like)
        py_svc.unlink()

        # Restore & verify reduction still passes
        sample_ts.write_text(orig_text.replace("ORDER BY rowid DESC LIMIT 1", "ORDER BY id DESC LIMIT 1"), encoding="utf-8")
        rc_red, out_red, _ = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_red, 0)
        self.assertIn("RATCHET_OK", out_red)

    def test_s2_tokenize_error_recorded_and_fails_closed(self) -> None:
        out_dir = self.tmp_dir / "out_s2"
        rc_init, _, err_init = self._run_main(["--repo-root", str(self.tmp_dir), "--out-dir", str(out_dir)])
        self.assertEqual(rc_init, 0, err_init)
        baseline_path = out_dir / "dialect_counts.json"

        broken_py = self.tmp_dir / "ml-controller" / "services" / "broken.py"
        broken_py.write_text('sql = """SELECT * FROM sample_legacy\n', encoding="utf-8")

        plan, _ = scanner.run_audit(self.tmp_dir)
        self.assertEqual(plan["unparsed_file_count"], 1)
        self.assertEqual(plan["unparsed_files"][0]["file"], "ml-controller/services/broken.py")

        rc_audit, _, err_audit = self._run_main(["--repo-root", str(self.tmp_dir), "--no-write"])
        self.assertEqual(rc_audit, 1)
        self.assertIn("unparsed_files=1", err_audit)

        rc_ratchet, _, err_ratchet = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_ratchet, 2)
        self.assertIn("unparsed_files=1", err_ratchet)

    def test_b7_untracked_prod_file_caught_in_git_repo_and_b8_fail_closed_classifier(self) -> None:
        subprocess.run(["git", "-C", str(self.tmp_dir), "init", "-q"], check=True)
        subprocess.run(["git", "-C", str(self.tmp_dir), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(self.tmp_dir), "config", "user.name", "Test"], check=True)
        subprocess.run(["git", "-C", str(self.tmp_dir), "add", "worker"], check=True)
        subprocess.run(["git", "-C", str(self.tmp_dir), "commit", "-q", "-m", "init"], check=True)

        out_dir = self.tmp_dir / "out_git"
        rc_init, _, err_init = self._run_main(["--repo-root", str(self.tmp_dir), "--out-dir", str(out_dir)])
        self.assertEqual(rc_init, 0, err_init)
        baseline_path = out_dir / "dialect_counts.json"

        new_file = self.tmp_dir / "worker" / "src" / "lib" / "brandNew.ts"
        new_file.write_text(
            "export const q = 'SELECT val FROM sample_legacy ORDER BY rowid DESC LIMIT 1'\n",
            encoding="utf-8",
        )
        rc_untracked, _, err_untracked = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_untracked, 1, f"Untracked prod file was missed! stderr={err_untracked}")
        self.assertIn("rowid_sql", err_untracked)

        with self.assertRaises(RuntimeError):
            scanner.ImpactClassifier(self.tmp_dir, allow_fallback=False)

    def test_b1_no_blind_file_whitelist_and_unclassified_fails_audit(self) -> None:
        cold_path = self.tmp_dir / "worker" / "src" / "lib" / "retentionLearningColdReader.ts"
        cold_path.write_text(
            "export const q = 'SELECT val FROM sample_legacy ORDER BY rowid DESC LIMIT 1'\n",
            encoding="utf-8",
        )
        plan, _ = scanner.run_audit(self.tmp_dir)
        cold_hits = [h for h in plan["rowid_hits"] if h["file"].endswith("retentionLearningColdReader.ts")]
        self.assertEqual(len(cold_hits), 1)
        self.assertEqual(cold_hits[0]["category"], "order_by_rowid_desc_latest")
        self.assertTrue(cold_hits[0]["requires_pg_rewrite"])

        cold_path.write_text(
            "export const weird = 'EXOTIC_OP(rowid)'\n",
            encoding="utf-8",
        )
        rc_unclass, _, err_unclass = self._run_main(["--repo-root", str(self.tmp_dir), "--no-write"])
        self.assertEqual(rc_unclass, 1)
        self.assertIn("AUDIT_INCOMPLETE", err_unclass)

    def test_rowid_string_equality_comparison_is_non_sql_but_where_rowid_in_same_file_is_red(self) -> None:
        rel_path = self.tmp_dir / "worker" / "src" / "lib" / "retentionSourceRelease.ts"
        # String-equality comparisons against 'rowid' are host-language checks, not SQL queries.
        rel_path.write_text(
            "\n".join(
                [
                    "export function validateRelease(source: { deleteTable?: string; deleteKeyColumn?: string }) {",
                    "  if (!source.deleteTable || source.deleteKeyColumn !== 'rowid') {",
                    "    throw new Error('retention_exact_delete_contract_invalid')",
                    "  }",
                    "  return source.deleteKeyColumn === 'rowid' && 'rowid' === source.deleteKeyColumn",
                    "}",
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        plan, counts = scanner.run_audit(self.tmp_dir)
        self.assertEqual(plan["rowid_summary"]["unclassified_lines"], 0)
        self.assertEqual(plan["rowid_summary"]["unresolved_dynamic_lines"], 0)
        self.assertEqual(counts["ratchet_metrics"]["rowid_sql"], 1)  # only sample.ts, not retentionSourceRelease.ts
        hits = [h for h in plan["rowid_hits"] if h["file"] == "worker/src/lib/retentionSourceRelease.ts"]
        self.assertEqual(len(hits), 2)
        for h in hits:
            self.assertEqual(h["category"], "comment_or_var_name")
            self.assertFalse(h["requires_pg_rewrite"])
        out_dir = self.tmp_dir / "out_rowid_cmp"
        rc_clean, _, err_clean = self._run_main(["--repo-root", str(self.tmp_dir), "--out-dir", str(out_dir)])
        self.assertEqual(rc_clean, 0, err_clean)
        baseline_path = out_dir / "dialect_counts.json"

        # Reverse test 1: actual `WHERE rowid = ?` in the SAME file MUST still be flagged as SQL & trip ratchet!
        rel_path.write_text(
            "\n".join(
                [
                    "export function validateAndDelete(db: any, source: { deleteTable?: string; deleteKeyColumn?: string }) {",
                    "  if (!source.deleteTable || source.deleteKeyColumn !== 'rowid') {",
                    "    throw new Error('retention_exact_delete_contract_invalid')",
                    "  }",
                    "  return db.prepare('DELETE FROM sample_legacy WHERE rowid = ?').bind(1).run()",
                    "}",
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        plan_sql, _ = scanner.run_audit(self.tmp_dir)
        sql_hits = [
            h
            for h in plan_sql["rowid_hits"]
            if h["file"] == "worker/src/lib/retentionSourceRelease.ts" and h["requires_pg_rewrite"]
        ]
        self.assertEqual(len(sql_hits), 1)
        self.assertEqual(sql_hits[0]["category"], "where_rowid_lookup")
        self.assertEqual(sql_hits[0]["target_table"], "sample_legacy")
        rc_ratchet, _, err_ratchet = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_ratchet, 1, f"Expected ratchet fail for WHERE rowid = ?; stderr={err_ratchet}")
        self.assertIn("RATCHET_FAIL", err_ratchet)
        self.assertIn("rowid_sql", err_ratchet)

        # Reverse test 2: same-line combination of string comparison + real `WHERE rowid = ?` MUST still be red!
        rel_path.write_text(
            "export const bad = (db: any, s: any) => s.deleteKeyColumn === 'rowid' ? db.prepare('DELETE FROM sample_legacy WHERE rowid = ?') : null\n",
            encoding="utf-8",
        )
        plan_mixed, _ = scanner.run_audit(self.tmp_dir)
        mixed_hits = [h for h in plan_mixed["rowid_hits"] if h["file"] == "worker/src/lib/retentionSourceRelease.ts"]
        self.assertEqual(len(mixed_hits), 1)
        self.assertEqual(mixed_hits[0]["category"], "where_rowid_lookup")
        self.assertTrue(mixed_hits[0]["requires_pg_rewrite"])

        # Reverse test 3: unresolved dynamic `WHERE rowid = ?` in the SAME file MUST fail audit (`unresolved_dynamic_lines=1`)!
        rel_path.write_text(
            "export const dyn = (db: any, tbl: string) => db.prepare(`DELETE FROM ${tbl} WHERE rowid = ?`)\n",
            encoding="utf-8",
        )
        plan_dyn, _ = scanner.run_audit(self.tmp_dir)
        self.assertEqual(plan_dyn["rowid_summary"]["unresolved_dynamic_lines"], 1)
        rc_dyn, _, err_dyn = self._run_main(["--repo-root", str(self.tmp_dir), "--no-write"])
        self.assertEqual(rc_dyn, 1)
        self.assertIn("AUDIT_INCOMPLETE", err_dyn)

    def test_e1_public_repo_hygiene_no_secrets_or_dsns(self) -> None:
        forbidden = (
            re.compile(r"postgres(?:ql)?://\S+:\S+@", re.IGNORECASE),
            re.compile(r"\b\d{12}\b"),
            re.compile(r"\.workers\.dev\b", re.IGNORECASE),
            re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.IGNORECASE),
            re.compile(r"gs://[a-z0-9._-]+", re.IGNORECASE),
        )
        for path in (
            CLOUDSQL_DIR / "scan_sqlite_dialect.py",
            CLOUDSQL_DIR / "tests" / "test_scan_sqlite_dialect.py",
        ):
            text = path.read_text(encoding="utf-8")
            for rx in forbidden:
                self.assertIsNone(rx.search(text), f"Hygiene violation {rx.pattern} in {path.name}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
