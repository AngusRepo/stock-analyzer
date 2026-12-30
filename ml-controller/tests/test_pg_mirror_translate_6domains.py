"""X-3 (Card #946): Unit, cross-domain isolation, injection, golden-corpus, and live PG16 tests
for the 6 extended Cloud SQL domains (`market`, `ops`, `core`, `paper`, `research`, `execution`).

Guarantees verified:
  1. ZERO regression on `learning` domain: byte-for-byte equivalence against every case in
     `scripts/cloudsql/pg_mirror_golden_corpus.json`.
  2. Strict per-domain whitelists & `s1_exclusions.json` enforcement (`core.stock_analysis_reports`
     excluded; `ops.pg_mirror_outbox*` stays blocked by `pg_` prefix guard).
  3. Cross-domain isolation (`domain_schema_mismatch`, cross-domain tables, cross-schema prefixes).
  4. Injection test suite = 100% `unsupported` (never raises, zero sentinel leakage).
  5. Live local PostgreSQL 16 (`@pytest.mark.live_pg`, fail-closed on missing `CLOUDSQL_TEST_PG_DSN`):
     - Applies PG16 DDL for all 6 domains (`00 -> 10 -> 20 -> 30`).
     - Dual-runs EVERY executable golden corpus case across all 6 domains on SQLite + PG16
       (`psycopg.RawCursor` with `$1..$n`) and asserts row-by-row, column-by-column parity.
     - Executes PG16 `PREPARE` gate on EVERY `ok` golden corpus statement AND EVERY `ok` static
       DML statement from X-2's 6 domain writer inventories (500+ statements).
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
from unittest import mock

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_SCRIPTS_DIR = REPO_ROOT / "scripts" / "cloudsql"
LEARNING_CORPUS_PATH = CLOUDSQL_SCRIPTS_DIR / "pg_mirror_golden_corpus.json"
CORPUS_6DOMAIN_PATH = CLOUDSQL_SCRIPTS_DIR / "pg_mirror_6domain_golden_corpus.json"
REPORT_6DOMAIN_PATH = CLOUDSQL_SCRIPTS_DIR / "x3_6domain_translation_report.md"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_SCRIPTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import build_pg_mirror_6domain_corpus as builder_6d  # noqa: E402
import build_pg_mirror_corpus as learning_builder  # noqa: E402
from pg_mirror import translate as translate_mod  # noqa: E402
from pg_mirror import (  # noqa: E402
    ALLOWED_FUNCTIONS,
    EXTENDED_DOMAINS,
    SUPPORTED_DOMAINS,
    default_domain_schema,
    default_learning_schema,
    load_domain_schema,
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
        tc.assertEqual(set(srow.keys()), set(prow.keys()), f"[{case_id}] row {idx} column set mismatch")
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
                    tc.assertAlmostEqual(sv, pv, places=9, msg=f"[{case_id}] row {idx} col {col} float mismatch")
            else:
                tc.assertEqual(
                    sv,
                    pv,
                    f"[{case_id}] row {idx} col {col} mismatch: sqlite={sv!r} vs pg={pv!r}",
                )


class TestPgMirrorTranslate6DomainsOffline(unittest.TestCase):
    """Offline unit, zero-regression, 6-domain whitelist, coverage, and security tests (runs in CI)."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.schemas = {d: default_domain_schema(d) for d in EXTENDED_DOMAINS}
        cls.ddls = {
            d: (REPO_ROOT / "worker" / "domain-schemas" / f"{d}.sql").read_text(encoding="utf-8")
            for d in EXTENDED_DOMAINS
        }
        cls.corpus_6d = json.loads(CORPUS_6DOMAIN_PATH.read_text(encoding="utf-8"))
        cls.learning_corpus = json.loads(LEARNING_CORPUS_PATH.read_text(encoding="utf-8"))

    def test_learning_golden_corpus_byte_identical_zero_regression(self) -> None:
        """Card #946 hard constraint: EVERY existing `learning` golden corpus statement MUST produce
        the exact same translated PG SQL, params, status, reason, and table attribution."""
        learning_schema = default_learning_schema()
        self.assertGreaterEqual(len(self.learning_corpus["cases"]), 45)
        for case in self.learning_corpus["cases"]:
            cid = case["id"]
            for explicit_schema in (None, learning_schema):
                res = translate_dml(
                    case["input_sql"],
                    case["input_params"],
                    d1_meta=case.get("d1_meta"),
                    schema=explicit_schema,
                    target_schema="learning",
                )
                self.assertEqual(res.status, case["expected_status"], f"[learning:{cid}] status drifted")
                self.assertEqual(res.reason, case["expected_reason"], f"[learning:{cid}] reason drifted")
                self.assertEqual(res.table, case["expected_table"], f"[learning:{cid}] table drifted")
                self.assertEqual(list(res.tables), case["expected_tables"], f"[learning:{cid}] tables drifted")
                self.assertEqual(
                    list(res.read_tables),
                    case["expected_read_tables"],
                    f"[learning:{cid}] read_tables drifted",
                )
                self.assertEqual(
                    res.injected_identity,
                    case["expected_injected_identity"],
                    f"[learning:{cid}] injected_identity drifted",
                )
                got_stmts = [
                    {"sql": s.sql, "params": [learning_builder._encode_json_param(p) for p in s.params]}
                    for s in res.statements
                ]
                self.assertEqual(
                    got_stmts,
                    case["expected_pg_statements"],
                    f"[learning:{cid}] translated PG SQL/params drifted!",
                )

    def test_6domain_corpus_file_matches_builder_stable_cases_only(self) -> None:
        fresh = builder_6d.build_6domain_corpus_document(repo_root=REPO_ROOT, schemas=self.schemas)
        self.assertEqual(fresh["schema_version"], "stockvision-pg-mirror-6domain-corpus-v1")
        self.assertEqual(
            set(self.corpus_6d.keys()),
            {"schema_version", "domains", "case_count", "cases"},
            "pg_mirror_6domain_golden_corpus.json must not store mutable repo-state coverage fields",
        )
        self.assertEqual(self.corpus_6d["domains"], list(EXTENDED_DOMAINS))
        self.assertEqual(
            self.corpus_6d,
            fresh,
            "pg_mirror_6domain_golden_corpus.json is stale; regenerate via scripts/cloudsql/build_pg_mirror_6domain_corpus.py",
        )

    def test_6domain_whitelists_exclusions_and_cross_domain_isolation(self) -> None:
        self.assertEqual(SUPPORTED_DOMAINS, ("learning", "market", "ops", "core", "paper", "research", "execution"))
        excl_data = json.loads((REPO_ROOT / "scripts" / "cloudsql" / "s1_exclusions.json").read_text(encoding="utf-8"))
        excl_by_domain: dict[str, set[str]] = {}
        for entry in excl_data.get("excluded_tables", []):
            if isinstance(entry, dict) and entry.get("domain") and entry.get("table"):
                excl_by_domain.setdefault(str(entry["domain"]), set()).add(str(entry["table"]).lower())
        for dom in EXTENDED_DOMAINS:
            inv_path = REPO_ROOT / "scripts" / "cloudsql" / f"{dom}_writer_inventory.json"
            inv = json.loads(inv_path.read_text(encoding="utf-8"))
            inv_tables = {str(t).lower() for t in (inv.get("written_domain_tables") or [])} | {
                str(t).lower() for t in (inv.get("unwritten_domain_tables") or [])
            }
            exp_cnt = len(inv_tables - excl_by_domain.get(dom, set()))
            cat = self.schemas[dom]
            self.assertEqual(cat.domain, dom)
            self.assertEqual(len(cat.tables), exp_cnt, f"Unexpected table count for {dom}")

        # s1_exclusions.json: core.stock_analysis_reports MUST NOT be whitelisted
        self.assertNotIn("stock_analysis_reports", self.schemas["core"].tables)
        r_excl = translate_dml(
            "DELETE FROM stock_analysis_reports WHERE id = ?",
            [1],
            target_schema="core",
        )
        self.assertEqual(r_excl.status, "unsupported")
        self.assertEqual(r_excl.reason, "table_not_whitelisted")
        self.assertEqual(r_excl.statements, ())

        # Cross-domain schema mismatch guard (schema.domain != target_schema)
        r_mismatch = translate_dml(
            "DELETE FROM stock_prices WHERE id = ?",
            [1],
            schema=self.schemas["market"],
            target_schema="paper",
        )
        self.assertEqual(r_mismatch.status, "unsupported")
        self.assertEqual(r_mismatch.reason, "domain_schema_mismatch")
        self.assertEqual(r_mismatch.statements, ())

        # translate_flush_entries also enforces domain_schema_mismatch & invalid_target_schema
        f_mismatch = translate_flush_entries(
            [{"seq": 1, "group": "g", "sql": "DELETE FROM stock_prices WHERE id = ?", "params": [1]}],
            schema=self.schemas["market"],
            target_schema="core",
        )
        self.assertEqual(len(f_mismatch), 1)
        self.assertEqual(f_mismatch[0].status, "unsupported")
        self.assertEqual(f_mismatch[0].reason, "domain_schema_mismatch")

        for bad_target in ("unknown", "public", "pg_catalog", "market; DROP TABLE x", ""):
            r_bad = translate_dml("DELETE FROM stocks WHERE id = ?", [1], target_schema=bad_target)
            self.assertEqual(r_bad.status, "unsupported", f"Bad target_schema accepted: {bad_target!r}")
            self.assertEqual(r_bad.reason, "invalid_target_schema")
            f_bad = translate_flush_entries(
                [{"seq": 1, "group": "g", "sql": "DELETE FROM stocks WHERE id = ?", "params": [1]}],
                target_schema=bad_target,
            )
            self.assertEqual(f_bad[0].status, "unsupported")
            self.assertEqual(f_bad[0].reason, "invalid_target_schema")

        with self.assertRaises(ValueError):
            load_domain_schema("not_a_domain")

    def test_f1_missing_or_malformed_s1_exclusions_fails_closed_for_non_learning_only(self) -> None:
        """CR r1 F1: missing or malformed s1_exclusions.json MUST raise for all 6 non-learning domains
        (never silently allow excluded tables like core.stock_analysis_reports), while learning keeps
        its Stage 1 optional behavior so existing controller images stay unaffected."""
        with tempfile.TemporaryDirectory() as td:
            missing_path = Path(td) / "does_not_exist_s1_exclusions.json"

            # 1. Missing file: ALL 6 extended domains fail closed with FileNotFoundError
            for dom in EXTENDED_DOMAINS:
                with self.assertRaises(FileNotFoundError, msg=f"[{dom}] missing s1_exclusions.json must raise"):
                    load_domain_schema(dom, exclusions_path=missing_path)

            # 2. Auto-discovery returns None (simulates controller image without s1_exclusions.json):
            #    translate_dml(..., target_schema="core") MUST raise FileNotFoundError, NEVER return ok!
            default_domain_schema.cache_clear()
            try:
                with mock.patch.object(translate_mod, "_find_exclusions_json", return_value=None):
                    with self.assertRaises(FileNotFoundError):
                        load_domain_schema("core")
                    with self.assertRaises(FileNotFoundError):
                        translate_dml(
                            "DELETE FROM stock_analysis_reports WHERE id = ?",
                            [1],
                            target_schema="core",
                        )
                    # Learning MUST continue working unchanged even when s1_exclusions.json is absent!
                    learning_cat = load_domain_schema("learning")
                    self.assertIn("predictions", learning_cat.tables)
                    r_learn = translate_dml(
                        "DELETE FROM predictions WHERE id = ?",
                        [1],
                        target_schema="learning",
                    )
                    self.assertEqual(r_learn.status, "ok")
            finally:
                default_domain_schema.cache_clear()

            # 3. Malformed s1_exclusions.json (`excluded_tables` not a list, missing key, non-object entries, invalid JSON)
            malformed_payloads = [
                '{"excluded_tables": {}}',
                '{"excluded_tables": "stock_analysis_reports"}',
                '{"schema_version": "v1"}',
                '{"excluded_tables": ["not-an-object"]}',
                '["root-not-an-object"]',
                "{invalid-json",
            ]
            for idx, payload in enumerate(malformed_payloads):
                bad_file = Path(td) / f"bad_excl_{idx}.json"
                bad_file.write_text(payload, encoding="utf-8")
                for dom in ("core", "market", "ops"):
                    with self.assertRaises(ValueError, msg=f"[{dom}] malformed exclusions payload #{idx} must raise"):
                        load_domain_schema(dom, exclusions_path=bad_file)
                # Learning remains unaffected (Stage 1 backward-compatibility)
                self.assertIn("predictions", load_domain_schema("learning", exclusions_path=bad_file).tables)

    def test_suggestion_1_receipt_changes_case_guard_rejected_on_non_receipt_tables(self) -> None:
        """CR r1 Suggestion 1: exact retention receipt shape `CASE WHEN changes()=? THEN ? ELSE -1 END`
        MUST return `unsupported` (`changes_outside_receipt_guard`) on ANY non-receipt table."""
        non_receipt_cases = [
            (
                "market",
                "INSERT INTO stock_prices (stock_id, date, volume) VALUES (?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)",
                [2330, "2026-12-20", 1, 1],
            ),
            (
                "ops",
                "INSERT INTO scheduler_locks (lock_key, owner, run_date) VALUES (?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)",
                ["k1", "o1", 1, 1],
            ),
            (
                "core",
                "INSERT INTO stocks (symbol, name, pinned) VALUES (?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)",
                ["2330", "TSMC", 1, 1],
            ),
            (
                "paper",
                "INSERT INTO paper_accounts (id, name, cash) VALUES (?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)",
                [1, "a", 1, 1],
            ),
            (
                "research",
                "INSERT INTO backtest_results (run_date, strategy, total_trades) VALUES (?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)",
                ["2026-12-20", "s1", 1, 1],
            ),
            (
                "execution",
                "INSERT INTO broker_execution_intents "
                "(intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash, approval_scope, requested_shares, limit_price, intent_json, packet_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END, ?, ?, ?)",
                ["i1", "ik1", 1, "2026-12-20", "2330", "buy", "RESERVED", "h", "s", 1, 1, 100.0, "{}", "{}"],
            ),
        ]
        for dom, sql, params in non_receipt_cases:
            res = translate_dml(
                sql,
                params,
                d1_meta={"prev_changes": 1, "last_row_id": 1},
                target_schema=dom,
            )
            self.assertEqual(res.status, "unsupported", f"[{dom}] changes() receipt guard leaked onto non-receipt table!")
            self.assertEqual(res.reason, "changes_outside_receipt_guard", f"[{dom}] unexpected reason: {res.reason}")
            self.assertEqual(res.statements, ())

    def test_all_6domain_golden_corpus_cases_translate_and_match_sqlite(self) -> None:
        domains_seen: set[str] = set()
        for case in self.corpus_6d["cases"]:
            cid = case["id"]
            dom = case["domain"]
            domains_seen.add(dom)
            for use_explicit in (False, True):
                res = translate_dml(
                    case["input_sql"],
                    case["input_params"],
                    d1_meta=case.get("d1_meta"),
                    schema=self.schemas[dom] if use_explicit else None,
                    target_schema=dom,
                )
                self.assertEqual(res.status, case["expected_status"], f"[{cid}] status mismatch: reason={res.reason}")
                self.assertEqual(res.reason, case["expected_reason"], f"[{cid}] reason mismatch")
                self.assertEqual(
                    res.injected_identity,
                    case["expected_injected_identity"],
                    f"[{cid}] injected_identity mismatch",
                )
                if res.status == "ok":
                    self.assertEqual(len(res.statements), len(case["expected_pg_statements"]), f"[{cid}] stmt count")
                    for stmt, exp in zip(res.statements, case["expected_pg_statements"]):
                        self.assertEqual(stmt.sql, exp["sql"], f"[{cid}] PG SQL mismatch")
                        self.assertIn(f"{dom}.{case['expected_table']}", stmt.sql, f"[{cid}] missing {dom}. prefix")
                        self.assertNotIn("?", stmt.sql, f"[{cid}] raw '?' leaked into PG SQL")
                        self.assertEqual(
                            [learning_builder._encode_json_param(p) for p in stmt.params],
                            exp["params"],
                            f"[{cid}] bound params mismatch",
                        )
                else:
                    self.assertEqual(res.statements, (), f"[{cid}] unsupported emitted statements")

            # Verify SQLite execution produces expected_rows
            if case["expected_status"] == "ok" and case.get("verify_table"):
                con = sqlite3.connect(":memory:")
                con.row_factory = sqlite3.Row
                try:
                    con.executescript(self.ddls[dom])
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
                                    learning_builder._encode_json_param(ar[k]),
                                    ev,
                                    f"[{cid}] SQLite col {k} mismatch",
                                )
                finally:
                    con.close()

        self.assertEqual(domains_seen, set(EXTENDED_DOMAINS))

    def test_6domain_x2_inventory_static_coverage_and_conclusions(self) -> None:
        """CR r2 F1 + 12/25 Wei/SA update: validate live conclusions & counts across all 6 domains
        without byte-diffing the human-reference report file (preventing unrelated PR line-shift breaks)."""
        cov = builder_6d.measure_all_6domain_static_coverage(REPO_ROOT)
        valid_override_dispositions = {
            "manual_pg_rewrite",
            "exclude_self_referential_outbox",
            "one_off_tool",
            "retire_dead_sql",
        }
        valid_unextracted_dispositions = {
            "not_measured",
            "non_sql_regex_filter",
            "exclude_self_referential_outbox",
        }

        # Every sentence MUST have an explicit conclusion (0 unclassified, 0 catchup_only, 0 row_image)
        for dom in EXTENDED_DOMAINS:
            c = cov[dom]
            self.assertEqual(c["source"], "x2_inventory")
            self.assertEqual(c["translatable_count"] + c["unsupported_count"], c["total_static_statements"])
            self.assertEqual(
                c["inventory_extracted_count"] + c["inventory_unextracted_dynamic_count"],
                c["inventory_static_writer_count"],
                f"[{dom}] X-2 static_writers accounting mismatch",
            )
            for ov in c["overrides"]:
                self.assertNotIn(ov["disposition"], ("catchup_only", "row_image"), f"[{dom}] stale disposition: {ov}")
                self.assertIn(ov["disposition"], valid_override_dispositions, f"[{dom}] invalid disposition: {ov}")
                for key in ("file", "function", "verb", "table", "reason", "rationale"):
                    self.assertTrue(ov.get(key), f"[{dom}] override missing {key}: {ov}")
            for un in c["unextracted_dynamic_fragments"]:
                self.assertNotIn(un["disposition"], ("catchup_only", "row_image"), f"[{dom}] stale unextracted disposition: {un}")
                self.assertIn(un["disposition"], valid_unextracted_dispositions, f"[{dom}] invalid unextracted disposition: {un}")
                for key in ("file", "function", "verb", "table", "reason"):
                    self.assertTrue(un.get(key), f"[{dom}] unextracted missing {key}: {un}")

        # Report file exists and generator renders cleanly with zero hardcoded `:line` rows and zero stale labels
        self.assertTrue(REPORT_6DOMAIN_PATH.is_file(), "Missing x3_6domain_translation_report.md")
        fresh_report = builder_6d.render_6domain_translation_report(cov, self.corpus_6d)
        self.assertIn("manual_pg_rewrite", fresh_report)
        self.assertIn("not_measured", fresh_report)
        self.assertNotIn("| File:Line |", fresh_report)
        self.assertIn("| File | Function |", fresh_report)

        # Fail-closed checks for missing or mismatched inventory
        with tempfile.TemporaryDirectory() as td:
            empty_repo = Path(td) / "empty"
            (empty_repo / "scripts" / "cloudsql").mkdir(parents=True)
            with self.assertRaises(FileNotFoundError):
                builder_6d.measure_domain_static_coverage(empty_repo, "market", self.schemas["market"])

            bad_inv = Path(td) / "bad_inv.json"
            bad_inv.write_text(json.dumps({"domain": "ops", "static_writers": [], "dynamic_writers": []}), encoding="utf-8")
            with self.assertRaises(ValueError):
                builder_6d.measure_domain_static_coverage(
                    REPO_ROOT, "market", self.schemas["market"], inventory_path=bad_inv
                )

    def test_f1_line_shift_1_10_and_50_lines_does_not_affect_counts_or_conclusions(self) -> None:
        """CR r2 F1 regression test: inserting 1, 10, or 50 comment lines at the top of real
        source files (`localMaintenance.ts`, `screenerSeedQuality.ts`, `finlab_canonical_materializer.py`)
        WITHOUT updating X-2 inventory line numbers MUST NOT change any count, classification, or test result.
        Conversely, genuinely removing a real SQL statement MUST change the counts."""
        test_targets = [
            ("core", "worker/src/lib/localMaintenance.ts", "// line shift test\n"),
            ("core", "worker/src/lib/screenerSeedQuality.ts", "// line shift test\n"),
            ("ops", "worker/src/lib/localMaintenance.ts", "// line shift test\n"),
            ("market", "ml-controller/services/finlab_canonical_materializer.py", "# line shift test\n"),
        ]
        for dom, rel_file, comment_line in test_targets:
            full_inv = json.loads((CLOUDSQL_SCRIPTS_DIR / f"{dom}_writer_inventory.json").read_text(encoding="utf-8"))
            sub_sw = [
                r for r in full_inv["static_writers"]
                if r.get("writes_domain_db") is True and r.get("file") == rel_file
            ]
            self.assertGreater(len(sub_sw), 0, f"Expected static_writers in {dom} for {rel_file}")
            orig_src = (REPO_ROOT / rel_file).read_text(encoding="utf-8-sig")

            def _snapshot(cov_dict: dict[str, Any]) -> dict[str, Any]:
                return {
                    "total_static_statements": cov_dict["total_static_statements"],
                    "translatable_count": cov_dict["translatable_count"],
                    "unsupported_count": cov_dict["unsupported_count"],
                    "inventory_extracted_count": cov_dict["inventory_extracted_count"],
                    "inventory_unextracted_dynamic_count": cov_dict["inventory_unextracted_dynamic_count"],
                    "overrides": [
                        (o["file"], o["table"], o["verb"], o["reason"], o["disposition"])
                        for o in cov_dict["overrides"]
                    ],
                    "unextracted": [
                        (u["file"], u["table"], u["verb"], u["reason"], u["disposition"])
                        for u in cov_dict["unextracted_dynamic_fragments"]
                    ],
                }

            with tempfile.TemporaryDirectory() as td:
                tmp_repo = Path(td)
                inv_file = tmp_repo / "scripts" / "cloudsql" / f"{dom}_writer_inventory.json"
                inv_file.parent.mkdir(parents=True, exist_ok=True)
                inv_file.write_text(
                    json.dumps(
                        {
                            "schema_version": full_inv["schema_version"],
                            "domain": dom,
                            "static_writers": sub_sw,
                            "dynamic_writers": [],
                        }
                    ),
                    encoding="utf-8",
                )
                src_dst = tmp_repo / rel_file
                src_dst.parent.mkdir(parents=True, exist_ok=True)

                src_dst.write_text(orig_src, encoding="utf-8")
                base_snap = _snapshot(
                    builder_6d.measure_domain_static_coverage(tmp_repo, dom, self.schemas[dom])
                )

                for shift in (1, 10, 50):
                    src_dst.write_text((comment_line * shift) + orig_src, encoding="utf-8")
                    shifted_snap = _snapshot(
                        builder_6d.measure_domain_static_coverage(tmp_repo, dom, self.schemas[dom])
                    )
                    self.assertEqual(
                        shifted_snap,
                        base_snap,
                        f"[{dom}:{rel_file}] +{shift} comment lines caused drift!\nbase={base_snap}\ngot={shifted_snap}",
                    )

                # Negative check: genuinely removing all SQL writes in the file MUST change extracted/unextracted counts
                src_dst.write_text(comment_line + "export const empty = true\n" if rel_file.endswith(".ts") else "# empty\n", encoding="utf-8")
                mutated_snap = _snapshot(
                    builder_6d.measure_domain_static_coverage(tmp_repo, dom, self.schemas[dom])
                )
                self.assertNotEqual(mutated_snap, base_snap, f"[{dom}:{rel_file}] removing real SQL must change counts")
                self.assertEqual(mutated_snap["total_static_statements"], 0)
                self.assertEqual(mutated_snap["inventory_unextracted_dynamic_count"], len(sub_sw))

    def test_6domain_injection_and_cross_domain_suite_100_percent_unsupported(self) -> None:
        inj_cases = [c for c in self.corpus_6d["cases"] if c["category"] == "injection_reject"]
        self.assertGreaterEqual(len(inj_cases), 25)
        for case in inj_cases:
            res = translate_dml(
                case["input_sql"],
                case["input_params"],
                target_schema=case["domain"],
            )
            self.assertEqual(res.status, "unsupported", f"Injection vector slipped through: {case['id']}")
            self.assertEqual(res.statements, (), f"Unsupported result emitted statements: {case['id']}")

        # Exhaustive hostile fuzz + cross-domain matrix across all 6 domains
        sentinel = "__X3_SENTINEL_946__"
        hostile_matrix: list[tuple[str, Any, list[Any]]] = [
            ("market", "", []),
            ("market", None, []),
            ("market", "DELETE FROM stock_prices WHERE id = 1; DROP TABLE market.stock_prices", []),
            ("market", "DELETE FROM stock_prices WHERE id = 1 -- trailing", []),
            ("market", "DELETE FROM stock_prices /* block */ WHERE id = 1", []),
            ("market", "DELETE FROM stock_prices WHERE symbol = 'unterminated", []),
            ("market", f"DELETE FROM stock_prices WHERE date = '{sentinel}\x00'", []),
            ("market", "DELETE FROM paper.paper_orders WHERE id = ?", [1]),
            ("market", "DELETE FROM paper_orders WHERE id = ?", [1]),
            ("ops", "UPDATE pg_mirror_outbox_v1 SET state = ? WHERE flush_id = ?", ["applied", "f1"]),
            ("ops", "DELETE FROM pg_mirror_outbox_parts_v1 WHERE flush_id = ?", ["f1"]),
            ("ops", "UPDATE scheduler_locks SET expires_at = datetime('now', ?) WHERE lock_key = ?", ["+1 month", "k1"]),
            ("ops", "UPDATE scheduler_locks SET expires_at = datetime('now', ?) WHERE lock_key = ?", ["-1 year", "k1"]),
            ("ops", "UPDATE scheduler_locks SET expires_at = datetime('now', ?) WHERE lock_key = ?", ["+1 second; DROP TABLE x", "k1"]),
            ("ops", "UPDATE scheduler_locks SET expires_at = datetime('now', ?) WHERE lock_key = ?", [60, "k1"]),
            ("ops", "UPDATE scheduler_locks SET expires_at = datetime('now', ?) WHERE lock_key = ?", [True, "k1"]),
            ("ops", "UPDATE scheduler_locks SET owner = current_setting('is_superuser') WHERE lock_key = ?", ["k1"]),
            ("core", "DELETE FROM stock_analysis_reports WHERE id = ?", [1]),
            ("core", "INSERT INTO stock_analysis_reports (id) VALUES (?)", [1]),
            ("core", "ATTACH DATABASE '/tmp/x.db' AS x", []),
            ("core", "VACUUM", []),
            ("paper", "DELETE FROM paper_orders WHERE id = :id", []),
            ("paper", "DELETE FROM paper_orders WHERE id = $1", []),
            ("paper", "UPDATE paper_accounts SET name = pg_read_file('/etc/passwd') WHERE id = ?", [1]),
            ("paper", "UPDATE paper_accounts SET name = json_patch(name, '{}') WHERE id = ?", [1]),
            ("paper", "UPDATE paper_accounts SET cash = ROUND(cash, 2) WHERE id = ?", [1]),
            ("research", "WITH c AS (SELECT 1) DELETE FROM backtest_results WHERE id = ?", [1]),
            ("research", 'DELETE FROM "pg_catalog"."pg_class" WHERE oid = ?', [1]),
            ("execution", "DELETE FROM information_schema.tables WHERE table_name = ?", ["x"]),
            ("execution", "DELETE FROM sqlite_master WHERE name = ?", ["x"]),
            ("execution", "DELETE FROM d1_migrations WHERE id = ?", [1]),
            ("execution", "UPDATE broker_execution_intents SET status = pg_terminate_backend(1) WHERE intent_id = ?", ["i1"]),
            ("execution", f"UPDATE broker_execution_intents SET blocked_reason = pg_sleep(1) WHERE intent_id = '{sentinel}'", []),
        ]

        log_buf = io.StringIO()
        handler = logging.StreamHandler(log_buf)
        root_logger = logging.getLogger()
        root_logger.addHandler(handler)
        buf_out, buf_err = io.StringIO(), io.StringIO()
        try:
            with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
                for dom, bad_sql, bad_params in hostile_matrix:
                    res = translate_dml(bad_sql, bad_params, target_schema=dom)  # type: ignore[arg-type]
                    self.assertEqual(res.status, "unsupported", f"[{dom}] Hostile SQL slipped through: {bad_sql!r}")
                    self.assertEqual(res.statements, (), f"[{dom}] Hostile SQL emitted statements: {bad_sql!r}")
                    self.assertNotIn(sentinel, str(res.reason or ""))
                    self.assertNotIn(sentinel, str(res.table or ""))
        finally:
            root_logger.removeHandler(handler)
        self.assertNotIn(sentinel, buf_out.getvalue())
        self.assertNotIn(sentinel, buf_err.getvalue())
        self.assertNotIn(sentinel, log_buf.getvalue())

        # Dangerous functions still excluded from ALLOWED_FUNCTIONS
        for dangerous in ("pg_sleep", "dblink", "set_config", "lo_import", "json_patch", "json_object", "json_set", "round"):
            self.assertNotIn(dangerous, ALLOWED_FUNCTIONS)

    def test_6domain_flush_entries_retention_receipt_propagation_and_isolation(self) -> None:
        """Per-domain `<domain>_retention_releases_v1` receipt inherits `prev_changes` within same group,
        resets across group boundary, and rejects other domains' receipt tables."""
        sample_del = {
            "market": ("DELETE FROM finlab_taxonomy_tags WHERE symbol = ?", ["2330"]),
            "ops": ("DELETE FROM scheduler_locks WHERE lock_key = ?", ["k1"]),
            "core": ("DELETE FROM stocks WHERE id = ?", [1]),
            "paper": ("DELETE FROM paper_accounts WHERE id = ?", [1]),
            "research": ("DELETE FROM backtest_results WHERE id = ?", [1]),
            "execution": ("DELETE FROM broker_execution_intents WHERE intent_id = ?", ["i1"]),
        }
        for dom in EXTENDED_DOMAINS:
            del_sql, del_params = sample_del[dom]
            receipt_sql = (
                f"INSERT INTO {dom}_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count) "
                "VALUES (?, ?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)"
            )
            entries = [
                {"seq": 1, "group": f"g-{dom}", "sql": del_sql, "params": del_params, "d1_meta": {"changes": 3}},
                {
                    "seq": 2,
                    "group": f"g-{dom}",
                    "sql": receipt_sql,
                    "params": [f"art-{dom}", "chk", "ds", 3, 3],
                    "d1_meta": {"changes": 1},
                },
                # Different group -> prev_changes cleared -> must fail closed!
                {
                    "seq": 3,
                    "group": f"g2-{dom}",
                    "sql": receipt_sql,
                    "params": [f"art2-{dom}", "chk", "ds", 3, 3],
                    "d1_meta": {"changes": 1},
                },
            ]
            out = translate_flush_entries(entries, target_schema=dom)
            self.assertEqual([r.status for r in out], ["ok", "ok", "unsupported"], f"[{dom}] flush batch failed")
            self.assertEqual(out[1].statements[0].params[3], 3)
            self.assertEqual(out[2].reason, "missing_d1_prev_changes")

            # Cross-domain learning receipt table MUST fail closed under non-learning domain
            r_cross = translate_dml(
                "INSERT INTO learning_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count) "
                "VALUES (?, ?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)",
                ["a", "c", "d", 1, 1],
                d1_meta={"prev_changes": 1},
                target_schema=dom,
            )
            self.assertEqual(r_cross.status, "unsupported")
            self.assertEqual(r_cross.reason, "table_not_whitelisted")


@pytest.mark.live_pg
class TestPgMirrorTranslate6DomainsLivePg(unittest.TestCase):
    """Live local PostgreSQL 16 dual-run parity & PREPARE gate for all 6 extended domains.

    FAIL-CLOSED: Reads CLOUDSQL_TEST_PG_DSN from environment; NEVER skips if unset!
    F4 safety guard: refuses any non-localhost DSN or database name without 'test'.
    """

    @classmethod
    def setUpClass(cls) -> None:
        import build_pg_ddl as bpd
        import pg_catalog_diff as pcd
        import schema_logical as sl

        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        if not dsn:
            raise AssertionError(
                "FAIL-CLOSED (Card #946): CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 6-domain tests (never skip)!"
            )
        pcd.assert_safe_local_test_dsn(dsn)
        cls.dsn = dsn

        import psycopg

        cls.psycopg = psycopg
        cls.schemas = {d: default_domain_schema(d) for d in EXTENDED_DOMAINS}
        cls.ddls = {
            d: (REPO_ROOT / "worker" / "domain-schemas" / f"{d}.sql").read_text(encoding="utf-8")
            for d in EXTENDED_DOMAINS
        }
        cls.corpus_6d = json.loads(CORPUS_6DOMAIN_PATH.read_text(encoding="utf-8"))

        excl = bpd.load_exclusions()
        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            conn.execute("SET TIME ZONE 'UTC'")
            conn.execute("DROP SCHEMA IF EXISTS sv_compat CASCADE")
            for idx, dom in enumerate(EXTENDED_DOMAINS):
                conn.execute(f'DROP SCHEMA IF EXISTS "{dom}" CASCADE')
                logical = sl.extract_logical_from_repo(dom, rev="HEAD", repo_root=REPO_ROOT)
                bundle = bpd.build_domain_ddl_bundle(logical, exclusions=excl)
                if idx == 0:
                    conn.execute(bundle["00_schema_compat.sql"])
                else:
                    # Only create the domain schema without re-dropping sv_compat
                    conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{dom}";')
                for fname in ("10_tables.sql", "20_indexes.sql", "30_foreign_keys.sql"):
                    conn.execute(bundle[fname])

    def _run_dual_case(self, case: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        cid = case["id"]
        dom = case["domain"]
        table = case["verify_table"]
        order_clause = f" ORDER BY {', '.join(case['verify_order_by'])}" if case["verify_order_by"] else ""

        # 1. Execute on fresh in-memory SQLite
        scon = sqlite3.connect(":memory:")
        scon.row_factory = sqlite3.Row
        try:
            scon.executescript(self.ddls[dom])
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

        # 2. Translate & execute on live local PG16 inside a rollback transaction (UTC timezone)
        tables_to_clear: list[str] = [table]
        for st in case["setup_sqlite_sql"]:
            sprobe = translate_dml(st["sql"], st.get("params", []), schema=self.schemas[dom], target_schema=dom)
            if sprobe.table and sprobe.table not in tables_to_clear:
                tables_to_clear.append(sprobe.table)

        with self.psycopg.connect(self.dsn) as pconn:
            with pconn.cursor(row_factory=self.psycopg.rows.dict_row) as cur:
                cur.execute("SET TIME ZONE 'UTC'")
                for tclear in tables_to_clear:
                    cur.execute(f"TRUNCATE TABLE {dom}.{tclear} RESTART IDENTITY CASCADE")
            with self.psycopg.RawCursor(pconn) as rcur:
                for st in case["setup_sqlite_sql"]:
                    sres = translate_dml(st["sql"], st.get("params", []), schema=self.schemas[dom], target_schema=dom)
                    self.assertEqual(sres.status, "ok", f"[{cid}] setup translate failed: {sres.reason}")
                    for stmt in sres.statements:
                        rcur.execute(stmt.sql, stmt.params)

                res = translate_dml(
                    case["input_sql"],
                    case["input_params"],
                    d1_meta=case.get("d1_meta"),
                    schema=self.schemas[dom],
                    target_schema=dom,
                )
                self.assertEqual(res.status, "ok", f"[{cid}] translate failed: {res.reason}")
                for stmt in res.statements:
                    rcur.execute(stmt.sql, stmt.params)

            with pconn.cursor(row_factory=self.psycopg.rows.dict_row) as cur:
                cur.execute(f"SELECT * FROM {dom}.{table}{order_clause}")
                pg_rows = [
                    {k: v for k, v in dict(r).items() if k != "legacy_rowid"}
                    for r in cur.fetchall()
                ]
            pconn.rollback()

        return sqlite_rows, pg_rows

    def test_1_all_6domain_executable_golden_cases_parity_sqlite_vs_pg16(self) -> None:
        executable = [c for c in self.corpus_6d["cases"] if c["expected_status"] == "ok" and c.get("verify_table")]
        self.assertGreaterEqual(len(executable), 20)
        covered_domains = set()
        for case in executable:
            covered_domains.add(case["domain"])
            sqlite_rows, pg_rows = self._run_dual_case(case)
            _assert_rows_parity(self, case["id"], sqlite_rows, pg_rows, case.get("clock_columns", []))
        self.assertEqual(covered_domains, set(EXTENDED_DOMAINS))

    def test_2_a10_identity_injection_preserves_pg_sequence_across_domains(self) -> None:
        identity_cases = [
            ("market", "market_stock_prices_a10_identity_upsert", "stock_prices", 4201),
            ("ops", "ops_system_logs_a10_identity_insert", "system_logs", 9101),
            ("core", "core_stocks_a10_identity_and_upsert", "stocks", 301),
            ("paper", "paper_orders_a10_identity_insert", "paper_orders", 555),
        ]
        for dom, cid, tbl, expected_id in identity_cases:
            case = next(c for c in self.corpus_6d["cases"] if c["id"] == cid)
            with self.psycopg.connect(self.dsn) as pconn:
                with pconn.cursor() as cur:
                    cur.execute("SET TIME ZONE 'UTC'")
                    cur.execute(f"TRUNCATE TABLE {dom}.{tbl} RESTART IDENTITY CASCADE")
                    for st in case["setup_sqlite_sql"]:
                        sprobe = translate_dml(st["sql"], st.get("params", []), target_schema=dom)
                        if sprobe.table and sprobe.table != tbl:
                            cur.execute(f"TRUNCATE TABLE {dom}.{sprobe.table} RESTART IDENTITY CASCADE")
                    cur.execute(f"SELECT pg_get_serial_sequence('{dom}.{tbl}', 'id')")
                    seq_name = cur.fetchone()[0]
                    self.assertIsNotNone(seq_name, f"[{dom}.{tbl}] missing PG identity sequence")
                with self.psycopg.RawCursor(pconn) as rcur:
                    for st in case["setup_sqlite_sql"]:
                        sres = translate_dml(st["sql"], st.get("params", []), target_schema=dom)
                        self.assertEqual(sres.status, "ok")
                        for stmt in sres.statements:
                            rcur.execute(stmt.sql, stmt.params)
                    res = translate_dml(
                        case["input_sql"],
                        case["input_params"],
                        d1_meta=case["d1_meta"],
                        target_schema=dom,
                    )
                    self.assertEqual(res.status, "ok")
                    self.assertTrue(res.injected_identity)
                    for stmt in res.statements:
                        rcur.execute(stmt.sql, stmt.params)
                with pconn.cursor() as cur:
                    cur.execute(f"SELECT id FROM {dom}.{tbl}")
                    self.assertEqual(cur.fetchall(), [(expected_id,)])
                    cur.execute(f"SELECT is_called FROM {seq_name}")
                    self.assertFalse(
                        cur.fetchone()[0],
                        f"[{dom}.{tbl}] Stage 1 mirror must NOT advance PG identity sequence (A10)",
                    )
                pconn.rollback()

    def test_3_pg16_prepare_gate_all_6domain_corpus_and_static_ok_statements(self) -> None:
        """PG16 PREPARE gate: EVERY `ok` statement from both the 6-domain golden corpus AND
        all 6 domains' X-2 static inventories (500+ statements) MUST successfully `PREPARE` in PG16."""
        to_prepare: list[tuple[str, str]] = []

        for case in self.corpus_6d["cases"]:
            if case["expected_status"] != "ok":
                continue
            live_res = translate_dml(
                case["input_sql"],
                case["input_params"],
                d1_meta=case.get("d1_meta"),
                target_schema=case["domain"],
            )
            self.assertEqual(live_res.status, "ok", f"[PREPARE gate] {case['id']} failed: {live_res.reason}")
            for idx, st in enumerate(live_res.statements):
                to_prepare.append((f"corpus:{case['domain']}:{case['id']}[{idx}]", st.sql))

        static_ok_count = 0
        for dom in EXTENDED_DOMAINS:
            _, static_items, _, _ = builder_6d.collect_domain_static_dml_statements(
                REPO_ROOT, dom, self.schemas[dom]
            )
            for item in static_items:
                no_str = re.sub(r"'(?:''|[^'])*'", "''", item["sql"])
                nparams = len(re.findall(r"\?\d*", no_str))
                res = translate_dml(
                    item["sql"],
                    [None] * nparams,
                    d1_meta={"last_row_id": 1, "changes": 1},
                    schema=self.schemas[dom],
                    target_schema=dom,
                )
                if res.status == "ok":
                    static_ok_count += 1
                    for idx, st in enumerate(res.statements):
                        to_prepare.append((f"static:{dom}:{item['file']}:{item['line']}[{idx}]", st.sql))

        self.assertGreaterEqual(static_ok_count, 500, f"Expected >=500 translated 6-domain static statements, got {static_ok_count}")

        failures: list[str] = []
        with self.psycopg.connect(self.dsn, autocommit=True) as pconn:
            with pconn.cursor() as cur:
                cur.execute("SET TIME ZONE 'UTC'")
                for i, (label, pg_sql) in enumerate(to_prepare):
                    pname = f"sv_x3_prep_{i}"
                    try:
                        cur.execute(f"PREPARE {pname} AS {pg_sql}")
                        cur.execute(f"DEALLOCATE {pname}")
                    except Exception as exc:
                        failures.append(f"{label}: {type(exc).__name__} ({getattr(exc, 'sqlstate', None)}): {exc}")

        self.assertEqual(
            failures,
            [],
            f"PG16 6-domain PREPARE gate failed on {len(failures)} statement(s):\n" + "\n".join(failures[:15]),
        )

    def test_4_pg16_execute_all_6domain_static_ok_statements_suggestion_2(self) -> None:
        """CR r1 Suggestion 2: ACTUALLY EXECUTE every translated `ok` static statement from all 6 domains'
        X-2 inventories on live local PG16 inside rolled-back savepoints using `psycopg.RawCursor` (`$1..$n`).

        Verifies 0 SQL syntax/type/column/ambiguity/conflict-target/operator execution errors (`42xxx`,
        `22xxx`, `0Axxx`, `54xxx`) across all 528+ translated static statements; only data-only integrity
        violations (`23xxx` CHECK/FK/NOT NULL/UNIQUE from generic synthetic NULL binds) are tolerated."""
        executed_stmts = 0
        executed_clean_zero_err = 0
        unexpected_errors: list[str] = []

        with self.psycopg.connect(self.dsn) as pconn:
            with pconn.cursor() as cur:
                cur.execute("SET TIME ZONE 'UTC'")
            with self.psycopg.RawCursor(pconn) as rcur:
                for dom in EXTENDED_DOMAINS:
                    _, static_items, _, _ = builder_6d.collect_domain_static_dml_statements(
                        REPO_ROOT, dom, self.schemas[dom]
                    )
                    for item in static_items:
                        no_str = re.sub(r"'(?:''|[^'])*'", "''", item["sql"])
                        nparams = len(re.findall(r"\?\d*", no_str))
                        res = translate_dml(
                            item["sql"],
                            [None] * nparams,
                            d1_meta={"last_row_id": 1, "changes": 1},
                            schema=self.schemas[dom],
                            target_schema=dom,
                        )
                        if res.status != "ok":
                            continue
                        for idx, stmt in enumerate(res.statements):
                            executed_stmts += 1
                            sp = f"sv_x3_exec_{executed_stmts}"
                            rcur.execute(f"SAVEPOINT {sp}")
                            try:
                                rcur.execute(stmt.sql, stmt.params)
                                executed_clean_zero_err += 1
                            except Exception as exc:
                                sqlstate = getattr(exc, "sqlstate", None) or ""
                                # Only data-integrity violations (23xxx: NOT NULL / FK / CHECK / UNIQUE)
                                # from synthetic [None]*nparams are expected; any syntax/type/planner error fails!
                                if not sqlstate.startswith("23"):
                                    unexpected_errors.append(
                                        f"{dom}:{item['file']}:{item['line']}[{idx}] ({sqlstate}): {exc}"
                                    )
                            finally:
                                rcur.execute(f"ROLLBACK TO SAVEPOINT {sp}")
                                rcur.execute(f"RELEASE SAVEPOINT {sp}")
            pconn.rollback()

        self.assertGreaterEqual(executed_stmts, 520, f"Expected >=520 executed static PG16 statements, got {executed_stmts}")
        self.assertGreaterEqual(executed_clean_zero_err, 250, f"Expected >=250 zero-error executions, got {executed_clean_zero_err}")
        self.assertEqual(
            unexpected_errors,
            [],
            f"PG16 live execution gate hit {len(unexpected_errors)} non-23xxx error(s):\n"
            + "\n".join(unexpected_errors[:15]),
        )
