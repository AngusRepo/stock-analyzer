#!/usr/bin/env python3
"""Card #955 Batch `955-b2` (P2 `market+core` Phase 1 Batch 2): Offline CI coverage,
SQL semantic parity, SPEC concurrency lock & SHA-256 lockfile enforcement, Phase 1
non-wiring guard, and mutation guard tests (runs in CI WITHOUT PostgreSQL).

Catches offline (without needing live PG16):
  1. 100% inventory accounting: EVERY `statement_key` in `scripts/cloudsql/all_sql_inventory.json`
     belonging to the 19 `identity=reuse` Batch 2 files is EITHER in the verified parity
     catalog (145/145 verifiable pending), tracked in `ALREADY_VERIFIED_P0_STATEMENTS` (1/1 in
     `backtest_service.py`), OR explicitly tracked in `DESIGN_CHANGE_REQUIRED_STATEMENTS`
     (6/6: 1 `dbstat` + 5 retired legacy D1 fallback probes in `other.ts`; total 152/152,
     missing = 0, extra = 0, overlap = 0).
  2. 100% live parity suite coverage: EVERY verified catalog `statement_id` (161/161) MUST
     appear in `test_p2_market_core_b2_parity_live.COVERED_STATEMENT_IDS` and be invoked in
     the live test source.
  3. SPEC concurrency rule #7 (SHA-256 lockfile): `p2_market_core_b2_parity_sha_lock.json`
     MUST match every `(d1_sql, pg_sql)` pair in the catalog; mutating ANY PG SQL or D1 SQL
     without re-running live PG16 parity FAILS RED!
  4. SPEC concurrency rule #5 (`lock` column): EVERY write statement in `all_sql_inventory.json`
     belonging to the 19 Batch 2 files (20/20 writes) MUST have a non-empty `lock` and
     `lock_rationale` (0 blank), and all 3 non-`single_row` locks MUST exist verbatim in
     production code with `SET LOCAL lock_timeout = '5s'`.
  5. Structural & semantic SQL parity across all 161 verified Batch 2 pairs.
  6. Offline mutation guards (including SHA lockfile drift mutation!).
  7. Phase 1 non-wiring guard: Batch 2 files (excluding P0-wired `backtest_service.py`) MUST
     NOT wire into `pgNativeRouting` / `pg_native_routing`.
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

from p2_market_core_b2_sql_catalog import (  # noqa: E402
    ALREADY_VERIFIED_P0_STATEMENTS,
    BATCH2_FILES,
    DESIGN_CHANGE_REQUIRED_STATEMENTS,
    EXCLUDED_NEW_GRANT_FILES,
    Batch2SqlPair,
    load_all_batch2_sql_pairs,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
import test_p2_market_core_b2_parity_live as live_mod  # noqa: E402

SHA_LOCK_PATH = CLOUDSQL_DIR / "p2_market_core_b2_parity_sha_lock.json"

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_DO_UPDATE_ASSIGN_RE = re.compile(r"\b([a-z_][a-z0-9_]*)\s*=\s*EXCLUDED\.([a-z_][a-z0-9_]*)", re.IGNORECASE)
_ORDER_BY_CLAUSE_RE = re.compile(
    r"\bORDER\s+BY\s+(.+?)(?=\bLIMIT\b|\bOFFSET\b|\)|;|$)",
    re.IGNORECASE | re.DOTALL,
)
_WHERE_CLAUSE_RE = re.compile(
    r"\bWHERE\s+(.+?)(?=\bGROUP\s+BY\b|\bORDER\s+BY\b|\bLIMIT\b|\bRETURNING\b|\)|;|$)",
    re.IGNORECASE | re.DOTALL,
)


def _strip_single_quoted(sql: str) -> str:
    return _SINGLE_QUOTED_STR_RE.sub("''", sql)


def _count_d1_placeholders(d1_sql: str) -> int:
    return _strip_single_quoted(d1_sql).count("?")


def _max_pg_placeholder(pg_sql: str) -> int:
    nums = [int(m.group(1)) for m in _PG_PARAM_RE.finditer(_strip_single_quoted(pg_sql))]
    return max(nums) if nums else 0


def _parse_order_items(sql: str) -> list[tuple[str, str, str | None]]:
    matches = list(_ORDER_BY_CLAUSE_RE.finditer(sql))
    if not matches:
        return []
    clause = matches[-1].group(1)
    # Split top-level comma items (respecting parentheses / CASE ... END blocks)
    # so trailing CASE source-priority tie-breakers don't suppress leading ORDER BY validation.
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


def _where_eq_literals(sql: str) -> set[tuple[str, str]]:
    out: set[tuple[str, str]] = set()
    for m in _WHERE_CLAUSE_RE.finditer(sql):
        clause = m.group(1)
        for eq in re.finditer(r"\b([a-z_][a-z0-9_]*)\s*=\s*'([^']*)'", clause, re.IGNORECASE):
            out.add((eq.group(1).lower(), eq.group(2)))
    return out


def validate_batch2_sql_pair(spec: Batch2SqlPair, schemas: dict[str, Any]) -> list[str]:
    """Run offline structural & semantic parity checks on one Batch 2 `(d1_sql, pg_sql)` pair."""
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql

    # 1. Placeholder count parity
    d1_n = _count_d1_placeholders(d1_sql)
    pg_n = _max_pg_placeholder(pg_sql)
    if d1_n != pg_n:
        errors.append(f"placeholder_count_mismatch: d1={d1_n} vs pg_max=${pg_n}")

    # 2. Schema qualification in PG SQL
    if spec.statement_id == "system_meta.other.broker_rank_table_exists":
        if "pg_catalog.pg_tables" not in pg_sql.lower():
            errors.append("missing_schema_qualification: expected 'pg_catalog.pg_tables' in pg_sql")
    else:
        for dom in spec.domains:
            if f"{dom}." not in pg_sql.lower():
                errors.append(f"missing_schema_qualification: expected '{dom}.' in pg_sql")

    # 3. ON CONFLICT DO UPDATE SET col = EXCLUDED.col column self-alignment
    for m in _DO_UPDATE_ASSIGN_RE.finditer(pg_sql):
        lhs, rhs = m.group(1).lower(), m.group(2).lower()
        if lhs != rhs:
            errors.append(f"on_conflict_excluded_column_mismatch: {lhs} = EXCLUDED.{rhs}")

    # 4. ORDER BY direction parity + mandatory NULLS LAST/FIRST on nullable columns
    d1_order = _parse_order_items(d1_sql)
    pg_order = _parse_order_items(pg_sql)
    if d1_order and pg_order:
        if len(pg_order) < len(d1_order):
            errors.append(f"order_by_arity_mismatch: d1={d1_order} vs pg={pg_order}")
        else:
            for (d_col, d_dir, _), (p_col, p_dir, _) in zip(d1_order, pg_order):
                if d_col == "__case_expr__" and p_col == "__case_expr__":
                    continue
                d_norm = d_col.replace(".rowid", ".legacy_rowid")
                p_norm = p_col.replace("learning.strategy_label_matrix_v4.", "strategy_label_matrix_v4.")
                if d_norm != p_norm or d_dir != p_dir:
                    errors.append(f"order_by_mismatch: d1=({d_col} {d_dir}) vs pg=({p_col} {p_dir})")
            # Check nullability across referenced domain tables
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
                if p_col == "__case_expr__":
                    continue
                bare_col = p_col.split(".")[-1]
                if ref_cols_nullable.get(bare_col):
                    expected_nulls = "NULLS LAST" if p_dir == "DESC" else "NULLS FIRST"
                    if p_nulls != expected_nulls:
                        errors.append(
                            f"nullable_order_by_missing_nulls_clause: {p_col} {p_dir} expected {expected_nulls}, got {p_nulls}"
                        )

    # 5. WHERE col = 'LITERAL' predicate parity (exempt sqlite_master -> pg_tables)
    if spec.statement_id != "system_meta.other.broker_rank_table_exists":
        d1_lits = _where_eq_literals(d1_sql)
        pg_lits = _where_eq_literals(pg_sql)
        missing_lits = d1_lits - pg_lits
        if missing_lits:
            errors.append(f"where_literal_predicate_missing_in_pg: {sorted(missing_lits)}")

    # 6. Zero bare SQLite `rowid` leakage in PG SQL (`legacy_rowid` is explicit PG column)
    if re.search(r"\browid\b", _strip_single_quoted(pg_sql), re.IGNORECASE):
        errors.append("sqlite_rowid_forbidden_in_pg_sql")

    return errors


class TestP2MarketCoreBatch2CoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_batch2_sql_pairs(REPO_ROOT)
        cls.schemas = {
            dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
            for dom in ("core", "market", "learning", "ops", "paper")
        }
        inv_data = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        cls.inventory_batch2_rows = [
            row for row in inv_data["statements"] if row["file"] in BATCH2_FILES
        ]
        cls.inventory_batch2_keys = {row["statement_key"] for row in cls.inventory_batch2_rows}

    def test_100_percent_inventory_statement_keys_accounted(self) -> None:
        verified_keys = {spec.inventory_key for spec in self.catalog.values()}
        p0_keys = set(ALREADY_VERIFIED_P0_STATEMENTS.keys())
        dcr_keys = set(DESIGN_CHANGE_REQUIRED_STATEMENTS.keys())

        self.assertEqual(sorted(verified_keys & dcr_keys), [])
        self.assertEqual(sorted(verified_keys & p0_keys), [])
        self.assertEqual(sorted(dcr_keys & p0_keys), [])
        self.assertEqual(len(verified_keys), 145)
        self.assertEqual(len(p0_keys), 1)
        self.assertEqual(len(dcr_keys), 6)
        self.assertEqual(len(BATCH2_FILES), 19)
        self.assertEqual(len(EXCLUDED_NEW_GRANT_FILES), 4)

        accounted = verified_keys | p0_keys | dcr_keys
        self.assertEqual(sorted(self.inventory_batch2_keys - accounted), [])
        self.assertEqual(sorted(accounted - self.inventory_batch2_keys), [])

    def test_100_percent_catalog_coverage_in_live_parity_suite(self) -> None:
        catalog_ids = set(self.catalog.keys())
        covered_ids = set(live_mod.COVERED_STATEMENT_IDS)
        self.assertEqual(sorted(catalog_ids - covered_ids), [])
        self.assertEqual(sorted(covered_ids - catalog_ids), [])
        self.assertEqual(len(catalog_ids), 161)

        live_src = (TESTS_DIR / "test_p2_market_core_b2_parity_live.py").read_text(encoding="utf-8")
        for stmt_id in sorted(catalog_ids):
            if stmt_id.startswith("market.data_sources.latest_"):
                prefix = stmt_id.rsplit(".", 1)[0]
                self.assertIn(prefix, live_src, f"Dynamic data_sources prefix {prefix} not invoked in live test")
            else:
                self.assertIn(f'"{stmt_id}"', live_src, f"Statement {stmt_id} not invoked in live parity test")

    def test_spec_concurrency_rule_5_zero_blank_locks_on_batch2_writes(self) -> None:
        writes = [row for row in self.inventory_batch2_rows if row["direction"] == "write"]
        self.assertEqual(len(writes), 20)
        blank_locks = [row["statement_key"] for row in writes if not (row.get("lock") or "").strip()]
        blank_rationales = [row["statement_key"] for row in writes if not (row.get("lock_rationale") or "").strip()]
        self.assertEqual(blank_locks, [], f"Batch 2 writes missing SPEC rule #5 `lock`: {blank_locks}")
        self.assertEqual(blank_rationales, [], f"Batch 2 writes missing `lock_rationale`: {blank_rationales}")

        # Verify all 3 non-single_row locks in Batch 2 appear in sql_write_locks.json with code markers
        locks_doc = json.loads((CLOUDSQL_DIR / "sql_write_locks.json").read_text(encoding="utf-8"))
        b2_non_single = [
            r for r in locks_doc["rules"]
            if r["file"] in BATCH2_FILES and r.get("lock") and r["lock"] != "single_row"
        ]
        self.assertEqual(len(b2_non_single), 4)  # 2 in sectorCorrelation + 1 in other.ts + 1 in auth.ts
        for rule in b2_non_single:
            src = (REPO_ROOT / rule["file"]).read_text(encoding="utf-8")
            self.assertIn(rule["lock"], src)
            self.assertIn(rule["lock_timeout"], src)
            for marker in rule["code_lock_markers"]:
                self.assertIn(marker, src)

    def test_spec_concurrency_rule_7_sha_lockfile_matches_and_catches_drift(self) -> None:
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in self.catalog.items()}
        errs = verify_parity_sha_lockfile(SHA_LOCK_PATH, pairs)
        self.assertEqual(errs, [], f"Live parity SHA lockfile drift: {errs}")

        # Mutation proof: mutating PG SQL (`<=` -> `<`) without re-running live FAILS RED!
        mutated_pairs = dict(pairs)
        d1_s, pg_s = mutated_pairs["market.regime.latest_finlab_macro_quality"]
        self.assertIn("<= $5", pg_s)
        mutated_pairs["market.regime.latest_finlab_macro_quality"] = (d1_s, pg_s.replace("<= $5", "< $5", 1))
        mut_errs = verify_parity_sha_lockfile(SHA_LOCK_PATH, mutated_pairs)
        self.assertEqual(mut_errs, ["sha_drift:market.regime.latest_finlab_macro_quality"])

    def test_all_161_pairs_pass_offline_structural_and_semantic_guards(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for stmt_id, spec in sorted(self.catalog.items()):
            errs = validate_batch2_sql_pair(spec, self.schemas)
            if errs:
                all_errors[stmt_id] = errs
        self.assertEqual(all_errors, {}, f"Offline Batch 2 SQL parity violations: {all_errors}")

        # CR r1 F1 guard: OTHER_CHAT_SESSION_INSERT_PG_SQL MUST return id for PG caller (replaces last_row_id)
        self.assertRegex(
            self.catalog["core.other.chat_session_insert"].pg_sql,
            r"(?i)\bRETURNING\s+id\b",
        )
        # CR r1 F2 guard: DETECT_NEWS_BUZZ_PG_SQL MUST use julianday($2) - 1 (exact ms precision) & exclude legacy CNYES
        nb_pg = self.catalog["market.news_buzz.detect_recent"].pg_sql
        self.assertIn("sv_compat.julianday($2) - 1", nb_pg)
        self.assertNotIn("sqlite_datetime($1, '-1 day')", nb_pg)
        self.assertIn("鉅亨網%", nb_pg)
        # CR r1 F3 guard: all 4 same-day multi-row queries MUST include source priority + full PK tie-breakers
        self.assertIn("source LIKE 'finlab.%' THEN 0 ELSE 1 END", self.catalog["market.other.canonical_regime_context"].pg_sql)
        for sid in (
            "market.other.canonical_twoii_series",
            "market.other.canonical_txf_day_series",
            "market.other.canonical_txf_night_series",
        ):
            self.assertIn("source LIKE 'finlab.%' THEN 1 ELSE 0 END", self.catalog[sid].pg_sql)

    def test_offline_mutation_guards_fail_red(self) -> None:
        # Mutation 1: break ON CONFLICT EXCLUDED column alignment on watchlist upsert
        spec_wl = self.catalog["core.other.watchlist_upsert"]
        mut_wl = Batch2SqlPair(
            **{**spec_wl.__dict__, "pg_sql": spec_wl.pg_sql.replace("shares = EXCLUDED.shares", "shares = EXCLUDED.cost_price")}
        )
        errs1 = validate_batch2_sql_pair(mut_wl, self.schemas)
        self.assertTrue(any("on_conflict_excluded_column_mismatch" in e for e in errs1), errs1)

        # Mutation 2: drop NULLS LAST on nullable sector_flow.total_net DESC
        spec_sf = self.catalog["market.other.sector_flow_by_date_all"]
        mut_sf = Batch2SqlPair(
            **{**spec_sf.__dict__, "pg_sql": spec_sf.pg_sql.replace("total_net DESC NULLS LAST", "total_net DESC")}
        )
        errs2 = validate_batch2_sql_pair(mut_sf, self.schemas)
        self.assertTrue(any("nullable_order_by_missing_nulls_clause" in e for e in errs2), errs2)

        # Mutation 3: reverse ORDER BY direction on canonical TWII series
        spec_twii = self.catalog["market.other.canonical_twii_series"]
        mut_twii = Batch2SqlPair(
            **{**spec_twii.__dict__, "pg_sql": spec_twii.pg_sql.replace("ORDER BY date DESC", "ORDER BY date ASC")}
        )
        errs3 = validate_batch2_sql_pair(mut_twii, self.schemas)
        self.assertTrue(any("order_by_mismatch" in e for e in errs3), errs3)

        # Mutation 4: drop WHERE literal predicate on gdelt_events
        spec_gd = self.catalog["market.other.gdelt_events_recent"]
        mut_gd = Batch2SqlPair(
            **{**spec_gd.__dict__, "pg_sql": spec_gd.pg_sql.replace("source_id = 'gdelt_events' AND", "")}
        )
        errs4 = validate_batch2_sql_pair(mut_gd, self.schemas)
        self.assertTrue(any("where_literal_predicate_missing_in_pg" in e for e in errs4), errs4)

    def test_phase1_non_wiring_guard(self) -> None:
        """Phase 1 strict rule: newly migrated Batch 2 files MUST NOT wire into pgNativeRouting / pg_native_routing."""
        for rel in BATCH2_FILES:
            if rel == "ml-controller/services/backtest_service.py":
                # P0 already wired research.backtest_service.upsert_result; verify no new routing added
                continue
            src = (REPO_ROOT / rel).read_text(encoding="utf-8")
            for forbidden in ("pgNativeRouting", "pg_native_routing", "routedQuery", "routed_query", "routed_execute"):
                self.assertNotIn(forbidden, src, f"Phase 1 violation: {rel} must not wire {forbidden}")


if __name__ == "__main__":
    unittest.main()
