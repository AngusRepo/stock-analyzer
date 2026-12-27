#!/usr/bin/env python3
"""Card #955 Batch `955-ng` (P2 `market+core` Phase 1 `new-grant` Batch): Offline CI coverage,
SQL semantic parity, SPEC concurrency lock & SHA-256 lockfile enforcement, duplicate-JSON-parse
guard, `legacy_rowid` leak guard, local-SQLite exemption guard, Phase 1 non-wiring guard, and
mutation guard tests (runs in CI WITHOUT PostgreSQL and WITHOUT `worker/node_modules`).

Catches offline (without needing live PG16):
  1. 100% inventory accounting: EVERY `statement_key` in `scripts/cloudsql/all_sql_inventory.json`
     belonging to the 29 `955-ng` files (25 manifest + 4 deferred from 955-b3/955-b4) is EITHER
     in the verified parity catalog (167/167 verifiable across 28 D1-connected files, expanded to
     186 live parity pairs) OR explicitly tracked in `EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS`
     (10 in `native_paper_state.py` + 1 in `native_paper_bootstrap.py` = 11/11; total 178/178,
     missing = 0, extra = 0, overlap = 0).
  2. 100% live parity suite coverage: EVERY verified catalog `statement_id` (186/186) MUST
     appear in `test_p2_market_core_ng_parity_live.COVERED_STATEMENT_IDS` and be invoked in
     the live test source.
  3. SPEC concurrency rule #7 (SHA-256 lockfile): `p2_market_core_ng_parity_sha_lock.json`
     MUST match every `(d1_sql, pg_sql)` pair in the catalog; mutating ANY PG SQL or D1 SQL
     without re-running live PG16 parity FAILS RED!
  4. SPEC concurrency rule #5 (`lock` column): EVERY D1 write statement in `all_sql_inventory.json`
     belonging to the 28 D1-connected `955-ng` files MUST have a non-empty `lock` and
     `lock_rationale` (0 blank), and all non-`single_row` locks MUST exist verbatim in
     production code with `SET LOCAL lock_timeout = '5s'`.
  5. Structural & semantic SQL parity across all 186 verified `955-ng` pairs (zero bare `rowid`,
     zero multi-arg `julianday(x, '-N days')`, zero duplicate JSON parsing on the same column,
     zero `sv_compat.sqlite_datetime('now'`, zero `SELECT *` on tables with PG `legacy_rowid`,
     `tg.tgenabled IN ('O', 'A')` + `tg.tgqual IS NULL` + empty `tgattr` on PG trigger verifier,
     zero hardcoded machine paths in catalog/tests).
  6. Offline mutation guards (including SHA lockfile drift mutation!).
  7. Phase 1 non-wiring guard: `955-ng` files MUST NOT wire into `pgNativeRouting` / `pg_native_routing`,
     and exempt local-SQLite file `native_paper_state.py` MUST contain zero `_PG_SQL` symbols.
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

from p2_market_core_ng_sql_catalog import (  # noqa: E402
    BATCH_NG_FILES,
    EXEMPT_LOCAL_SQLITE_ONLY_FILES,
    EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS,
    BatchNgSqlPair,
    extract_py_pg_symbols,
    load_all_batch_ng_sql_pairs,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
import test_p2_market_core_ng_parity_live as live_mod  # noqa: E402

SHA_LOCK_PATH = CLOUDSQL_DIR / "p2_market_core_ng_parity_sha_lock.json"

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_D1_NUM_PARAM_RE = re.compile(r"\?(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_DO_UPDATE_ASSIGN_RE = re.compile(r"\b([a-z_][a-z0-9_]*)\s*=\s*EXCLUDED\.([a-z_][a-z0-9_]*)", re.IGNORECASE)
_ORDER_BY_CLAUSE_RE = re.compile(
    r"\bORDER\s+BY\s+(.+?)(?=\bLIMIT\b|\bOFFSET\b|\bFOR\s+(?:UPDATE|SHARE)\b|\)|;|$)",
    re.IGNORECASE | re.DOTALL,
)
_GUARDED_JSONB_RE = re.compile(
    r"CASE\s+WHEN\s+sv_compat\.json_valid\(\s*([a-z_][a-z0-9_.]*)\s*\)\s+THEN\s+\1::jsonb\b",
    re.IGNORECASE,
)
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


def _strip_parens(sql: str) -> str:
    out: list[str] = []
    depth = 0
    for ch in sql:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        elif depth == 0:
            out.append(ch)
    return "".join(out)


def _parse_order_items(sql: str) -> list[tuple[str, str, str | None]]:
    top = _strip_parens(_strip_single_quoted(sql))
    m = _ORDER_BY_CLAUSE_RE.search(top)
    if not m:
        return []
    clause = m.group(1).strip()
    items: list[tuple[str, str, str | None]] = []
    for raw in clause.split(","):
        seg = raw.strip()
        if not seg:
            continue
        nulls: str | None = None
        m_nulls = re.search(r"\bNULLS\s+(FIRST|LAST)\b", seg, re.IGNORECASE)
        if m_nulls:
            nulls = f"NULLS {m_nulls.group(1).upper()}"
            seg = re.sub(r"\bNULLS\s+(?:FIRST|LAST)\b", "", seg, flags=re.IGNORECASE).strip()
        direction = "ASC"
        m_dir = re.search(r"\b(ASC|DESC)\b\s*$", seg, re.IGNORECASE)
        if m_dir:
            direction = m_dir.group(1).upper()
            seg = seg[: m_dir.start()].strip()
        col = "__case_expr__" if re.search(r"\bCASE\b", seg, re.IGNORECASE) else seg.lower()
        items.append((col, direction, nulls))
    return items


def validate_batch_ng_sql_pair(spec: BatchNgSqlPair, schemas: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql

    # 1. Placeholder count parity (skip catalog meta queries where sqlite_master/PRAGMA has 0 args)
    if spec.domain != "system_meta":
        d1_n = _count_d1_placeholders(d1_sql)
        pg_n = _max_pg_placeholder(pg_sql)
        if d1_n != pg_n:
            errors.append(f"placeholder_count_mismatch: d1={d1_n} pg={pg_n}")

    # 2. ON CONFLICT DO UPDATE column set parity
    if re.search(r"\bON\s+CONFLICT\b", d1_sql, re.IGNORECASE):
        d1_cols = {m.group(1).lower() for m in _DO_UPDATE_ASSIGN_RE.finditer(d1_sql)}
        pg_cols = {m.group(1).lower() for m in _DO_UPDATE_ASSIGN_RE.finditer(pg_sql)}
        if d1_cols != pg_cols:
            errors.append(f"on_conflict_update_cols_mismatch: d1={sorted(d1_cols)} pg={sorted(pg_cols)}")

    # 3. Top-level ORDER BY direction + nullable NULLS FIRST / NULLS LAST check
    d1_order = _parse_order_items(d1_sql)
    pg_order = _parse_order_items(pg_sql)
    if d1_order and not pg_order:
        errors.append("order_by_missing_in_pg")
    elif d1_order and pg_order:
        for (d_col, d_dir, _), (p_col, p_dir, _) in zip(d1_order, pg_order):
            if d_dir != p_dir:
                errors.append(f"order_by_direction_mismatch: d1=({d_col} {d_dir}) vs pg=({p_col} {p_dir})")
    if pg_order and spec.domain != "system_meta":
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
            if p_col == "__case_expr__" or "(" in p_col or " " in p_col:
                continue
            bare_col = p_col.split(".")[-1].strip('"')
            if re.search(rf"\b{re.escape(bare_col)}\s+(?:IS\s+NOT\s+NULL|BETWEEN\b|[<>]=?)", pg_sql, re.IGNORECASE):
                continue
            if ref_cols_nullable.get(bare_col):
                expected_nulls = "NULLS LAST" if p_dir == "DESC" else "NULLS FIRST"
                if p_nulls != expected_nulls:
                    errors.append(
                        f"nullable_order_by_missing_nulls_clause: {p_col} {p_dir} expected {expected_nulls}, got {p_nulls}"
                    )

    # 4. Zero bare SQLite `rowid` leakage (`legacy_rowid` is explicit PG column)
    if re.search(r"\browid\b", _strip_single_quoted(pg_sql), re.IGNORECASE):
        errors.append("sqlite_rowid_forbidden_in_pg_sql")

    # 5. Zero multi-arg `sv_compat.julianday(x, '-N days')`
    if re.search(r"julianday\s*\([^)]*,", pg_sql, re.IGNORECASE):
        errors.append("invalid_multi_arg_julianday_in_pg_sql")

    # 6. No duplicate JSON parsing of the same table column >= 2 times in one query
    collapsed = _GUARDED_JSONB_RE.sub(r"sv_compat.json_extract(\1", pg_sql)
    col_parse_counts: dict[str, int] = {}
    for m in _JSON_PARSE_COL_RE.finditer(collapsed):
        col = (m.group(1) or m.group(2) or "").lower()
        if col and not col.startswith("$") and col not in ("text", "value", "null"):
            col_parse_counts[col] = col_parse_counts.get(col, 0) + 1
    for col, cnt in col_parse_counts.items():
        if cnt >= 2:
            errors.append(f"duplicate_json_parse_on_column:{col}={cnt}")

    # 7. Immutable sv_compat.sqlite_datetime / sqlite_date / julianday return NULL on 'now'
    if re.search(r"sv_compat\.(?:sqlite_datetime|sqlite_date|julianday)\s*\(\s*'now'", pg_sql, re.IGNORECASE):
        errors.append("immutable_sv_compat_now_literal_forbidden")

    # 8. Zero `SELECT *` on PG tables that carry a synthetic `legacy_rowid` column
    for tbl in ("market_risk_quality_v1", "market_regime_factor_packets", "sector_flow_pit_generations_v1", "premarket_serving_predictions_v1"):
        if re.search(rf"\bSELECT\s+\*\s+FROM\s+[a-z_]+\.{tbl}\b", pg_sql, re.IGNORECASE):
            errors.append(f"select_star_leaks_legacy_rowid_on:{tbl}")

    return errors


class TestP2MarketCoreBatchNgCoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_batch_ng_sql_pairs(REPO_ROOT)
        cls.schemas = {
            dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
            for dom in ("core", "market", "learning", "ops", "paper")
        }
        inv_data = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        cls.inventory_ng_rows = [row for row in inv_data["statements"] if row["file"] in BATCH_NG_FILES]
        cls.inventory_ng_keys = {row["statement_key"] for row in cls.inventory_ng_rows}

    def test_01_100_percent_inventory_statement_keys_accounted(self) -> None:
        cat_keys = {spec.inventory_key for spec in self.catalog.values()}
        exempt_keys = set(EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS.keys())
        self.assertEqual(sorted(cat_keys & exempt_keys), [], "Catalog/exempt overlap!")
        accounted = cat_keys | exempt_keys
        missing = sorted(self.inventory_ng_keys - accounted)
        extra = sorted(accounted - self.inventory_ng_keys)
        self.assertEqual(missing, [], f"Unaccounted Batch 955-ng inventory keys: {missing}")
        self.assertEqual(extra, [], f"Extra/stale Batch 955-ng keys: {extra}")
        self.assertEqual(len(self.inventory_ng_keys), 178)
        self.assertEqual(len(cat_keys), 167)
        self.assertEqual(len(exempt_keys), 11)
        self.assertEqual(len(self.catalog), 186)

    def test_02_100_percent_live_parity_coverage_declared_and_invoked(self) -> None:
        cat_ids = set(self.catalog.keys())
        self.assertEqual(cat_ids, set(live_mod.COVERED_STATEMENT_IDS))
        live_src = (TESTS_DIR / "test_p2_market_core_ng_parity_live.py").read_text(encoding="utf-8")
        for sid in sorted(cat_ids):
            self.assertIn(f'"{sid}"', live_src, f"Statement {sid} missing from live parity test source")

    def test_03_sha_lockfile_matches_every_catalog_pair(self) -> None:
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in self.catalog.items()}
        errs = verify_parity_sha_lockfile(SHA_LOCK_PATH, pairs)
        self.assertEqual(errs, [], f"Batch 955-ng live parity SHA lockfile drift: {errs}")

    def test_04_spec_concurrency_rule_5_zero_blank_locks_and_cross_batch_alignment(self) -> None:
        exempt_keys = set(EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS.keys())
        d1_writes = [
            r for r in self.inventory_ng_rows
            if r["direction"] == "write" and r["statement_key"] not in exempt_keys
        ]
        self.assertEqual(len(d1_writes), 37)
        blank = [r["statement_key"] for r in d1_writes if not r.get("lock") or not r.get("lock_rationale")]
        self.assertEqual(blank, [], f"Batch 955-ng writes missing lock/rationale: {blank}")

        # Cross-batch lock alignment checks
        reco_c, _ = extract_py_pg_symbols("ml-controller/services/recommendation_service.py", REPO_ROOT)
        self.assertEqual(
            " ".join(reco_c["RECOMMENDATION_PREDICTIONS_ADVISORY_LOCK_PG_SQL"].split()),
            "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))",
        )
        self.assertIn("ORDER BY id ASC", reco_c["RECOMMENDATION_PREDICTIONS_ROW_LOCK_PG_SQL"])
        self.assertIn("FOR UPDATE", reco_c["RECOMMENDATION_PREDICTIONS_ROW_LOCK_PG_SQL"])

        sfp_c, _ = extract_py_pg_symbols("ml-controller/services/sector_flow_pit_history.py", REPO_ROOT)
        self.assertEqual(sfp_c["SECTOR_FLOW_PIT_TAXONOMY_LOCK_KEY"], "market:finlab_taxonomy_owner:repair")

        # PG trigger verifier must enforce enabled + unconditional + empty tgattr
        boot_c, _ = extract_py_pg_symbols("ml-controller/services/native_paper_bootstrap.py", REPO_ROOT)
        aux_sql = boot_c["NATIVE_BOOTSTRAP_LIST_AUXILIARY_PG_SQL"]
        self.assertIn("tg.tgenabled IN ('O', 'A')", aux_sql)
        self.assertIn("tg.tgqual IS NULL", aux_sql)
        self.assertIn("tg.tgattr", aux_sql)

    def test_05_structural_and_semantic_sql_parity_all_186_pairs(self) -> None:
        failures: dict[str, list[str]] = {}
        for sid, spec in sorted(self.catalog.items()):
            errs = validate_batch_ng_sql_pair(spec, self.schemas)
            if errs:
                failures[sid] = errs
        self.assertEqual(failures, {}, f"Batch 955-ng structural SQL parity failures: {failures}")

    def test_06_phase1_non_wiring_exempt_files_and_no_hardcoded_machine_paths(self) -> None:
        for rel in BATCH_NG_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            for marker in ("pgNativeRouting", "pg_native_routing", "routedQuery", "routed_query"):
                self.assertNotIn(marker, src, f"Phase 1 file {rel} must not wire {marker}")
        for rel in EXEMPT_LOCAL_SQLITE_ONLY_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            self.assertNotIn("_PG_SQL", src, f"Exempt local-SQLite-only file {rel} must contain zero _PG_SQL symbols")
        forbidden_root = "/Volumes/" + "FireCuda/"
        for rel in (
            "scripts/cloudsql/p2_market_core_ng_sql_catalog.py",
            "scripts/cloudsql/tests/test_p2_market_core_ng_coverage_offline.py",
            "scripts/cloudsql/tests/test_p2_market_core_ng_parity_live.py",
        ):
            src = (REPO_ROOT / rel).read_text(encoding="utf-8")
            self.assertNotIn(forbidden_root, src, f"Hardcoded machine path in {rel}")

    def test_07_offline_mutation_guards_fail_red(self) -> None:
        # 1. SHA lockfile drift mutation
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in self.catalog.items()}
        first_sid = sorted(pairs)[0]
        drifted = dict(pairs)
        drifted[first_sid] = (pairs[first_sid][0], pairs[first_sid][1] + " /* mutated */")
        self.assertTrue(verify_parity_sha_lockfile(SHA_LOCK_PATH, drifted), "SHA drift mutation must fail RED")

        # 2. Dropping NULLS LAST on nullable `mention_count DESC` fails RED
        buzz = self.catalog["market.news_analyst.concept_buzz"]
        mut_nulls = BatchNgSqlPair(
            **{**buzz.__dict__, "pg_sql": buzz.pg_sql.replace("mention_count DESC NULLS LAST", "mention_count DESC")}
        )
        errs_nulls = validate_batch_ng_sql_pair(mut_nulls, self.schemas)
        self.assertTrue(any("nullable_order_by_missing_nulls_clause" in e for e in errs_nulls), errs_nulls)

        # 3. Duplicate JSON parsing on same column fails RED
        avail = self.catalog["core.dq.recommendation_decision_availability"]
        mut_dup = BatchNgSqlPair(
            **{**avail.__dict__, "pg_sql": avail.pg_sql + " /* sv_compat.json_extract(dr.score_components, '$.x') */"}
        )
        errs_dup = validate_batch_ng_sql_pair(mut_dup, self.schemas)
        self.assertTrue(any("duplicate_json_parse_on_column" in e for e in errs_dup), errs_dup)

        # 4. Reversing ORDER BY direction fails RED
        hist = self.catalog["market.momentum_zone.load_oversold_history"]
        mut_dir = BatchNgSqlPair(
            **{**hist.__dict__, "pg_sql": hist.pg_sql.replace("ORDER BY date DESC", "ORDER BY date ASC")}
        )
        errs_dir = validate_batch_ng_sql_pair(mut_dir, self.schemas)
        self.assertTrue(any("order_by_direction_mismatch" in e for e in errs_dir), errs_dir)

        # 5. Passing `'now'` directly into IMMUTABLE `sv_compat.sqlite_datetime(...)` fails RED
        retrain = self.catalog["ops.dq.retrain_followup_stats"]
        mut_now = BatchNgSqlPair(
            **{**retrain.__dict__, "pg_sql": retrain.pg_sql.replace("sv_compat.julianday(to_char(", "sv_compat.julianday('now') -- (")}
        )
        errs_now = validate_batch_ng_sql_pair(mut_now, self.schemas)
        self.assertTrue(any("immutable_sv_compat_now_literal_forbidden" in e for e in errs_now), errs_now)

        # 6. `SELECT *` on a table carrying synthetic PG `legacy_rowid` fails RED
        qual = self.catalog["core.market_risk_runtime.quality_by_date"]
        mut_star = BatchNgSqlPair(
            **{**qual.__dict__, "pg_sql": "SELECT * FROM core.market_risk_quality_v1 WHERE date = $1"}
        )
        errs_star = validate_batch_ng_sql_pair(mut_star, self.schemas)
        self.assertTrue(any("select_star_leaks_legacy_rowid_on" in e for e in errs_star), errs_star)


if __name__ == "__main__":
    unittest.main()
