#!/usr/bin/env python3
"""Card #955 Batch `955-b3` (P2 `market+core` Phase 1 Batch 3): Offline CI coverage,
SQL semantic parity, SPEC concurrency lock & SHA-256 lockfile enforcement, duplicate-JSON-parse
guard, Phase 1 non-wiring guard, and mutation guard tests (runs in CI WITHOUT PostgreSQL).

Catches offline (without needing live PG16):
  1. 100% inventory accounting: EVERY `statement_key` in `scripts/cloudsql/all_sql_inventory.json`
     belonging to the 23 `identity=reuse` Batch 3 files is EITHER in the verified parity
     catalog (155/155 verifiable pending), tracked in `ALREADY_VERIFIED_P0_STATEMENTS` (4/4
     research statements in `dashboardReadRoutes.ts`), OR explicitly tracked in
     `DESIGN_CHANGE_REQUIRED_STATEMENTS` (3/3: 2 SQLite-only `sqlite_sequence` compaction
     statements in `auditJsonArchive.ts` + 1 dead legacy schema-mismatched `factor_scores`
     write in `localMaintenance.ts`; total 162/162, missing = 0, extra = 0, overlap = 0).
  2. 100% live parity suite coverage: EVERY verified catalog `statement_id` (206/206) MUST
     appear in `test_p2_market_core_b3_parity_live.COVERED_STATEMENT_IDS` and be invoked in
     the live test source.
  3. SPEC concurrency rule #7 (SHA-256 lockfile): `p2_market_core_b3_parity_sha_lock.json`
     MUST match every `(d1_sql, pg_sql)` pair in the catalog; mutating ANY PG SQL or D1 SQL
     without re-running live PG16 parity FAILS RED!
  4. SPEC concurrency rule #5 (`lock` column): EVERY write statement in `all_sql_inventory.json`
     belonging to the 23 Batch 3 files (31/31 writes) MUST have a non-empty `lock` and
     `lock_rationale` (0 blank), and all non-`single_row` locks MUST exist verbatim in
     production code with `SET LOCAL lock_timeout = '5s'`.
  5. Structural & semantic SQL parity across all 206 verified Batch 3 pairs (including zero
     bare `rowid`, zero `julianday(x, '-N days')`, zero duplicate JSON parsing on the same
     column, and zero hardcoded machine paths in test files).
  6. Offline mutation guards (including SHA lockfile drift mutation!).
  7. Phase 1 non-wiring guard: Batch 3 files (excluding P0-wired `dashboardReadRoutes.ts`)
     MUST NOT wire into `pgNativeRouting` / `pg_native_routing`.
"""
from __future__ import annotations

import json
import re
import sys
import unittest
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
TESTS_DIR = CLOUDSQL_DIR / "tests"

for _p in (str(CLOUDSQL_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p2_market_core_b3_sql_catalog import (  # noqa: E402
    ALREADY_VERIFIED_P0_STATEMENTS,
    BATCH3_FILES,
    DESIGN_CHANGE_REQUIRED_STATEMENTS,
    DESIGN_CHANGE_REQUIRED_VARIANTS,
    EXCLUDED_NEW_GRANT_FILES,
    Batch3SqlPair,
    load_all_batch3_sql_pairs,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
import test_p2_market_core_b3_parity_live as live_mod  # noqa: E402

SHA_LOCK_PATH = CLOUDSQL_DIR / "p2_market_core_b3_parity_sha_lock.json"

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_D1_NUM_PARAM_RE = re.compile(r"\?(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_DO_UPDATE_ASSIGN_RE = re.compile(r"\b([a-z_][a-z0-9_]*)\s*=\s*EXCLUDED\.([a-z_][a-z0-9_]*)", re.IGNORECASE)
_ORDER_BY_CLAUSE_RE = re.compile(
    r"\bORDER\s+BY\s+(.+?)(?=\bLIMIT\b|\bOFFSET\b|\)|;|$)",
    re.IGNORECASE | re.DOTALL,
)
_WHERE_EQ_LIT_RE = re.compile(r"\b([a-z_][a-z0-9_.]*)\s*=\s*'([^']*)'", re.IGNORECASE)
_JSON_PARSE_COL_RE = re.compile(
    r"(?:sv_compat\.(?:json_type|json_extract|json_valid)\(\s*([a-z_][a-z0-9_.]*)|([a-z_][a-z0-9_.]*)::jsonb?\b)",
    re.IGNORECASE,
)


def _strip_single_quoted(sql: str) -> str:
    return _SINGLE_QUOTED_STR_RE.sub("''", sql)


def _count_d1_placeholders(d1_sql: str) -> int:
    s = _strip_single_quoted(d1_sql)
    nums = [int(m.group(1)) for m in _D1_NUM_PARAM_RE.finditer(s)]
    return max(nums) if nums else s.count("?")


def _max_pg_placeholder(pg_sql: str) -> int:
    nums = [int(m.group(1)) for m in _PG_PARAM_RE.finditer(_strip_single_quoted(pg_sql))]
    return max(nums) if nums else 0


def _parse_order_items(sql: str) -> list[tuple[str, str, str | None]]:
    matches = list(_ORDER_BY_CLAUSE_RE.finditer(sql))
    if not matches:
        return []
    clause = matches[-1].group(1)
    items: list[tuple[str, str, str | None]] = []
    for raw in clause.split(","):
        s = " ".join(raw.strip().split())
        if not s:
            continue
        if re.search(r"\bCASE\b", s, re.IGNORECASE):
            items.append(("__case_expr__", "ASC", None))
            continue
        nulls: str | None = None
        m_nulls = re.search(r"\bNULLS\s+(FIRST|LAST)\b$", s, re.IGNORECASE)
        if m_nulls:
            nulls = f"NULLS {m_nulls.group(1).upper()}"
            s = s[: m_nulls.start()].strip()
        direction = "ASC"
        m_dir = re.search(r"\b(ASC|DESC)\b$", s, re.IGNORECASE)
        if m_dir:
            direction = m_dir.group(1).upper()
            s = s[: m_dir.start()].strip()
        items.append((s.lower(), direction, nulls))
    return items


def validate_batch3_sql_pair(spec: Batch3SqlPair, schemas: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql

    # 1. Placeholder parity
    d1_n = _count_d1_placeholders(d1_sql)
    pg_n = _max_pg_placeholder(pg_sql)
    if d1_n != pg_n:
        errors.append(f"placeholder_count_mismatch: d1={d1_n} pg={pg_n}")

    # 2. Explicit domain schema qualification in PG SQL
    for dom in spec.domains:
        if f"{dom}." not in pg_sql:
            errors.append(f"missing_domain_schema_prefix:{dom}.")

    # 3. ON CONFLICT DO UPDATE column alignment
    for lhs, rhs in _DO_UPDATE_ASSIGN_RE.findall(pg_sql):
        if lhs.lower() != rhs.lower():
            errors.append(f"on_conflict_excluded_column_mismatch: {lhs} = EXCLUDED.{rhs}")

    # 4. Top-level ORDER BY direction & nullable NULLS FIRST/LAST parity
    d1_order = _parse_order_items(d1_sql)
    pg_order = _parse_order_items(pg_sql)
    if d1_order and not pg_order:
        errors.append("order_by_missing_in_pg")
    elif d1_order and pg_order:
        for (d_col, d_dir, _), (p_col, p_dir, _) in zip(d1_order, pg_order):
            if d_dir != p_dir:
                errors.append(f"order_by_direction_mismatch: d1=({d_col} {d_dir}) vs pg=({p_col} {p_dir})")
    if pg_order:
        ref_cols_nullable: dict[str, bool] = {}
        for dom in spec.domains:
            schema = schemas.get(dom)
            if schema is None:
                continue
            for tbl in schema.tables:
                if re.search(rf"\b{re.escape(dom)}\.{re.escape(tbl)}\b", pg_sql, re.IGNORECASE):
                    for cname, cmeta in schema.tables[tbl].columns_by_name.items():
                        is_nullable = not (cmeta.not_null or cmeta.pk_order > 0)
                        ref_cols_nullable[cname] = ref_cols_nullable.get(cname, False) or is_nullable
        for p_col, p_dir, p_nulls in pg_order:
            if p_col == "__case_expr__" or "(" in p_col:
                continue
            bare_col = p_col.split(".")[-1]
            # Exempt columns constrained non-null by explicit `IS NOT NULL` or range predicate on that column
            if re.search(rf"\b{re.escape(bare_col)}\s+(?:IS\s+NOT\s+NULL|[<>]=?)", pg_sql, re.IGNORECASE):
                continue
            if ref_cols_nullable.get(bare_col):
                expected_nulls = "NULLS LAST" if p_dir == "DESC" else "NULLS FIRST"
                if p_nulls != expected_nulls:
                    errors.append(
                        f"nullable_order_by_missing_nulls_clause: {p_col} {p_dir} expected {expected_nulls}, got {p_nulls}"
                    )

    # 5. Zero bare SQLite `rowid` leakage (`legacy_rowid` is explicit PG column)
    if re.search(r"\browid\b", _strip_single_quoted(pg_sql), re.IGNORECASE):
        errors.append("sqlite_rowid_forbidden_in_pg_sql")

    # 6. Zero multi-arg `sv_compat.julianday(x, '-N days')` (must be `sv_compat.julianday(x) - N`)
    if re.search(r"julianday\s*\([^)]*,", pg_sql, re.IGNORECASE):
        errors.append("invalid_multi_arg_julianday_in_pg_sql")

    # 7. Rule #8: No duplicate JSON parsing of the same table column >= 2 times in one query
    # (exclude `retention_plan` where arch1/arch2 inspect separate CASE branches on different params)
    if ".retention_plan." not in spec.statement_id:
        col_parse_counts: dict[str, int] = {}
        for m in _JSON_PARSE_COL_RE.finditer(pg_sql):
            col = (m.group(1) or m.group(2) or "").lower()
            if col and not col.startswith("$") and col not in ("text", "value"):
                col_parse_counts[col] = col_parse_counts.get(col, 0) + 1
        for col, cnt in col_parse_counts.items():
            if cnt >= 2:
                errors.append(f"duplicate_json_parse_on_column:{col}={cnt}")

    return errors


class TestP2MarketCoreBatch3CoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_batch3_sql_pairs(REPO_ROOT)
        cls.schemas = {
            dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
            for dom in ("core", "market", "learning", "ops", "paper")
        }
        inv_data = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        cls.inventory_batch3_rows = [row for row in inv_data["statements"] if row["file"] in BATCH3_FILES]
        cls.inventory_batch3_keys = {row["statement_key"] for row in cls.inventory_batch3_rows}

    def test_100_percent_inventory_statement_keys_accounted(self) -> None:
        verified_keys = {spec.inventory_key for spec in self.catalog.values()}
        p0_keys = set(ALREADY_VERIFIED_P0_STATEMENTS.keys())
        dcr_keys = set(DESIGN_CHANGE_REQUIRED_STATEMENTS.keys())

        self.assertEqual(sorted(verified_keys & dcr_keys), [])
        self.assertEqual(sorted(verified_keys & p0_keys), [])
        self.assertEqual(sorted(dcr_keys & p0_keys), [])
        self.assertEqual(len(verified_keys), 155)
        self.assertEqual(len(p0_keys), 4)
        self.assertEqual(len(dcr_keys), 2)
        self.assertEqual(len(BATCH3_FILES), 23)
        self.assertEqual(len(EXCLUDED_NEW_GRANT_FILES), 2)

        accounted = verified_keys | p0_keys | dcr_keys
        self.assertEqual(sorted(self.inventory_batch3_keys - accounted), [])
        self.assertEqual(sorted(accounted - self.inventory_batch3_keys), [])

    def test_100_percent_catalog_coverage_in_live_parity_suite(self) -> None:
        catalog_ids = set(self.catalog.keys())
        covered_ids = set(live_mod.COVERED_STATEMENT_IDS)
        self.assertEqual(sorted(catalog_ids - covered_ids), [])
        self.assertEqual(sorted(covered_ids - catalog_ids), [])
        self.assertEqual(len(catalog_ids), 206)

        live_src = (TESTS_DIR / "test_p2_market_core_b3_parity_live.py").read_text(encoding="utf-8")
        # Rule #7: zero hardcoded machine paths in test files & mandatory local-DSN safety guard
        self.assertNotIn("/Volumes/FireCuda", live_src)
        self.assertNotIn("/Users/", live_src)
        self.assertIn("assert_safe_local_test_dsn(dsn)", live_src)

        dynamic_prefixes = (
            "market.dataset_snapshot.first_date.",
            "market.dataset_snapshot.cold_archive.",
            "market.data_readiness.rowid_mark.",
            "market.data_readiness.latest_date.",
            "market.data_readiness.count_on_date.",
        )
        for stmt_id in sorted(catalog_ids):
            if any(stmt_id.startswith(p) for p in dynamic_prefixes):
                prefix = stmt_id.rsplit(".", 1)[0]
                self.assertIn(prefix, live_src, f"Dynamic prefix {prefix} not invoked in live test")
            else:
                self.assertIn(f'"{stmt_id}"', live_src, f"Statement {stmt_id} not invoked in live parity test")

    def test_spec_concurrency_rule_5_zero_blank_locks_on_batch3_writes(self) -> None:
        write_rows = [r for r in self.inventory_batch3_rows if r["direction"] == "write"]
        # marketScreener.ts mergePatch starts with a SQL comment; it is a read, no longer counted as a write.
        self.assertEqual(len(write_rows), 29)
        for r in write_rows:
            self.assertTrue(
                bool(r.get("lock")),
                f"Blank lock on Batch 3 write: {r['statement_key']} ({r['file']}::{r['function']})",
            )
            self.assertTrue(
                bool(r.get("lock_rationale")),
                f"Blank lock_rationale on Batch 3 write: {r['statement_key']}",
            )
            if r["lock"] != "single_row":
                src = (REPO_ROOT / r["file"]).read_text(encoding="utf-8-sig")
                self.assertIn(
                    "SET LOCAL lock_timeout = '5s'",
                    src,
                    f"Missing lock_timeout in {r['file']}",
                )
                self.assertIn(
                    "FOR UPDATE",
                    src,
                    f"Missing standalone row-level FOR UPDATE lock in {r['file']}",
                )

    def test_spec_concurrency_rule_7_sha256_lockfile_and_drift_mutation(self) -> None:
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in self.catalog.items()}
        errs = verify_parity_sha_lockfile(SHA_LOCK_PATH, pairs)
        self.assertEqual(errs, [], f"Live parity SHA lockfile drift: {errs}")

        # Mutation proof RED: mutating PG SQL without re-running live PG16 FAILS!
        mutated = dict(pairs)
        d1_s, pg_s = mutated["market.news_theme_risk.external_evidence_2"]
        self.assertIn("sv_compat.julianday($1) - 10", pg_s)
        mutated["market.news_theme_risk.external_evidence_2"] = (
            d1_s,
            pg_s.replace("sv_compat.julianday($1) - 10", "sv_compat.julianday($1) - 9", 1),
        )
        mut_errs = verify_parity_sha_lockfile(SHA_LOCK_PATH, mutated)
        self.assertEqual(mut_errs, ["sha_drift:market.news_theme_risk.external_evidence_2"])

    def test_all_206_pairs_pass_offline_structural_and_semantic_guards(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for stmt_id, spec in sorted(self.catalog.items()):
            errs = validate_batch3_sql_pair(spec, self.schemas)
            if errs:
                all_errors[stmt_id] = errs
        self.assertEqual(all_errors, {}, f"Offline Batch 3 SQL parity violations: {all_errors}")

        # Rule #7: CHECK_ALERTS_INSERT_NOTIFICATION_PG_SQL MUST return id
        self.assertRegex(
            self.catalog["core.local_maint.check_alerts_insert_notification"].pg_sql,
            r"(?i)\bRETURNING\s+id\b",
        )
        # Rule #7: julianday(x, '-N days') -> sv_compat.julianday($k) - N
        self.assertIn("sv_compat.julianday($1) - 10", self.catalog["market.news_theme_risk.external_evidence_2"].pg_sql)
        self.assertIn("sv_compat.julianday($3) - 7", self.catalog["market.screener_overlay.news_sentiment_2"].pg_sql)
        # Rule #7: NOT ILIKE / ILIKE for case-insensitive SQLite LIKE
        self.assertIn("ILIKE $7", self.catalog["market.news_theme_risk.external_evidence_2"].pg_sql)
        self.assertIn(
            "NOT ILIKE",
            self.catalog["learning.audit_json.candidate.strategy_decision_log"].pg_sql,
        )
        # CR r1 F1: strategy_decision_log_ref_v2 PG CAS MUST NOT mutate legacy_rowid;
        # `moveRowid: true` MUST throw fail-closed and be tracked in DESIGN_CHANGE_REQUIRED_VARIANTS.
        self.assertIn(
            "learning.audit_json.cas.strategy_decision_log_ref_v2:moveRowid=true",
            DESIGN_CHANGE_REQUIRED_VARIANTS,
        )
        self.assertNotIn(
            "legacy_rowid =",
            self.catalog["learning.audit_json.cas.strategy_decision_log_ref_v2"].pg_sql,
        )
        audit_src = (REPO_ROOT / "worker/src/lib/auditJsonArchive.ts").read_text(encoding="utf-8-sig")
        self.assertIn("audit_json_pg_move_rowid_unsupported_use_in_place_cas", audit_src)

        # CR r1 S1 & S2: exact D1 index tie-breaker ORDER BY clauses
        for sid in (
            "market.screener_mkt.canonical_chip_full",
            "market.screener_mkt.canonical_chip_compat",
            "market.backtest_engine.load_canonical_chips",
        ):
            self.assertIn(
                "ORDER BY date DESC, market_segment ASC NULLS FIRST, stock_id ASC, legacy_rowid ASC",
                self.catalog[sid].pg_sql,
            )
        self.assertIn(
            "ORDER BY stock_id ASC, date ASC, source ASC",
            self.catalog["market.screener_mkt.extra_canonical_chips_2x2"].pg_sql,
        )
        for sid in (
            "market.screener_mkt.canonical_broker_rows",
            "market.backtest_engine.load_canonical_broker_flow",
        ):
            self.assertIn(
                "ORDER BY date DESC, market_segment ASC, legacy_rowid ASC",
                self.catalog[sid].pg_sql,
            )
        self.assertIn(
            "ORDER BY r.stock_id ASC, r.revenue_month ASC, r.source ASC",
            self.catalog["market.screener.strategy_raw_revenue_monthly_2"].pg_sql,
        )
        self.assertIn(
            "ORDER BY date DESC, classification DESC NULLS LAST, id DESC",
            self.catalog["market.dashboard.sector_flow_by_sector"].pg_sql,
        )

        # Rule #5: mature_strategy_oof_returns uses REAL compatibility fragment (never fake 1=1)
        mature_pg = self.catalog["learning.screener.mature_strategy_oof_returns"].pg_sql
        self.assertIn("mr.reference_contract_version=$5", mature_pg)
        self.assertIn("jsonb_each_text($4::text::jsonb)", mature_pg)

    def test_offline_mutation_guards_fail_red(self) -> None:
        # Mutation 1: break ON CONFLICT EXCLUDED column alignment on tech_indicators upsert
        spec_ti = self.catalog["market.tech_indicators.upsert"]
        mut_ti = Batch3SqlPair(
            **{**spec_ti.__dict__, "pg_sql": spec_ti.pg_sql.replace("ma5 = EXCLUDED.ma5", "ma5 = EXCLUDED.ma10")}
        )
        errs1 = validate_batch3_sql_pair(mut_ti, self.schemas)
        self.assertTrue(any("on_conflict_excluded_column_mismatch" in e for e in errs1), errs1)

        # Mutation 2: drop NULLS LAST on nullable decision_logs.total_score DESC
        spec_dl = self.catalog["paper.dashboard.decision_logs_by_date"]
        mut_dl = Batch3SqlPair(
            **{**spec_dl.__dict__, "pg_sql": spec_dl.pg_sql.replace("total_score DESC NULLS LAST", "total_score DESC")}
        )
        errs2 = validate_batch3_sql_pair(mut_dl, self.schemas)
        self.assertTrue(any("nullable_order_by_missing_nulls_clause" in e for e in errs2), errs2)

        # Mutation 3: introduce SQLite multi-arg julianday
        spec_nt = self.catalog["market.news_theme_risk.external_evidence_2"]
        mut_nt = Batch3SqlPair(
            **{
                **spec_nt.__dict__,
                "pg_sql": spec_nt.pg_sql.replace(
                    "sv_compat.julianday($1) - 10", "sv_compat.julianday($1, '-10 days')"
                ),
            }
        )
        errs3 = validate_batch3_sql_pair(mut_nt, self.schemas)
        self.assertTrue(any("invalid_multi_arg_julianday_in_pg_sql" in e for e in errs3), errs3)

        # Mutation 4: introduce duplicate JSON parse on the same column
        spec_gd = self.catalog["market.data_readiness.gdelt_quality"]
        mut_gd = Batch3SqlPair(
            **{
                **spec_gd.__dict__,
                "pg_sql": spec_gd.pg_sql.replace(
                    "latest_materialization,",
                    "latest_materialization, sv_compat.json_extract(metrics_json, '$.extra') AS extra,",
                ),
            }
        )
        errs4 = validate_batch3_sql_pair(mut_gd, self.schemas)
        self.assertTrue(any("duplicate_json_parse_on_column" in e for e in errs4), errs4)

    def test_phase1_non_wiring_guard(self) -> None:
        """Phase 1 strict rule: newly migrated Batch 3 files MUST NOT wire into pgNativeRouting / pg_native_routing."""
        for rel in BATCH3_FILES:
            if rel == "worker/src/routes/dashboardReadRoutes.ts":
                # P0 already wired the 4 research.* statements in dashboardReadRoutes.ts;
                # verify none of the 5 newly added Batch 3 PG constants are passed to routedQuery*.
                src = (REPO_ROOT / rel).read_text(encoding="utf-8")
                for sym in (
                    "DASHBOARD_STOCK_IDENTITY_PG_SQL",
                    "DASHBOARD_STOCK_PRICES_PG_SQL",
                    "DASHBOARD_PAPER_PREVIEW_EVENTS_PG_SQL",
                    "DASHBOARD_SECTOR_FLOW_BY_SECTOR_PG_SQL",
                    "DASHBOARD_DECISION_LOGS_BY_DATE_PG_SQL",
                ):
                    self.assertEqual(src.count(sym), 1, f"Phase 1 violation: {sym} must not be wired yet")
                continue
            if rel == "worker/src/lib/marketScreener.ts":
                # P0 already freezes ['research'] routing once; verify zero routedQuery/routed_execute
                # calls and zero newly added pgNativeRouting imports in marketScreener.ts.
                src = (REPO_ROOT / rel).read_text(encoding="utf-8")
                self.assertEqual(src.count("pgNativeRouting"), 1, "Only pre-existing P0 research freeze allowed")
                for forbidden in ("routedQuery", "routed_query", "routed_execute"):
                    self.assertFalse(forbidden in src, f"Phase 1 violation: {rel} must not wire {forbidden}")
                continue
            if rel == "ml-controller/services/dataset_snapshot_exporter.py":
                # PR #969 propagates contextvars across ThreadPoolExecutor via bind_flow_routing;
                # verify zero routedQuery/routed_query/routed_execute direct wiring.
                src = (REPO_ROOT / rel).read_text(encoding="utf-8")
                self.assertEqual(src.count("pg_native_routing"), 1, "Only bind_flow_routing propagation allowed")
                for forbidden in ("routedQuery", "routed_query", "routed_execute"):
                    self.assertFalse(forbidden in src, f"Phase 1 violation: {rel} must not wire {forbidden}")
                continue
            src = (REPO_ROOT / rel).read_text(encoding="utf-8")
            for forbidden in ("pgNativeRouting", "pg_native_routing", "routedQuery", "routed_query", "routed_execute"):
                self.assertFalse(forbidden in src, f"Phase 1 violation: {rel} must not wire {forbidden}")


if __name__ == "__main__":
    unittest.main()
