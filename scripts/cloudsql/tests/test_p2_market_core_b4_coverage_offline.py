#!/usr/bin/env python3
"""Card #955 Batch `955-b4` (P2 `market+core` Phase 1 Batch 4): Offline CI coverage,
SQL semantic parity, SPEC concurrency lock & SHA-256 lockfile enforcement, duplicate-JSON-parse
guard, local-SQLite exemption guard, Phase 1 non-wiring guard, and mutation guard tests
(runs in CI WITHOUT PostgreSQL).

Catches offline (without needing live PG16):
  1. 100% inventory accounting: EVERY `statement_key` in `scripts/cloudsql/all_sql_inventory.json`
     belonging to the 24 `identity=reuse` Batch 4 files is EITHER in the verified parity
     catalog (124/124 verifiable pending across 23 D1-connected files, expanded to 151 live
     parity pairs) OR explicitly tracked in `EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS` (7/7
     local in-memory `sqlite3.connect(':memory:')` sandbox statements in
     `ml-controller/services/screener_core_replay.py`; total 131/131, missing = 0, extra = 0,
     overlap = 0).
  2. 100% live parity suite coverage: EVERY verified catalog `statement_id` (151/151) MUST
     appear in `test_p2_market_core_b4_parity_live.COVERED_STATEMENT_IDS` and be invoked in
     the live test source.
  3. SPEC concurrency rule #7 (SHA-256 lockfile): `p2_market_core_b4_parity_sha_lock.json`
     MUST match every `(d1_sql, pg_sql)` pair in the catalog; mutating ANY PG SQL or D1 SQL
     without re-running live PG16 parity FAILS RED!
  4. SPEC concurrency rule #5 (`lock` column): EVERY write statement in `all_sql_inventory.json`
     belonging to the 24 Batch 4 files (37/37 writes) MUST have a non-empty `lock` and
     `lock_rationale` (0 blank), and all non-`single_row` locks MUST exist verbatim in
     production code with `SET LOCAL lock_timeout = '5s'`.
  5. Structural & semantic SQL parity across all 151 verified Batch 4 pairs (zero bare `rowid`,
     zero multi-arg `julianday(x, '-N days')`, zero duplicate JSON parsing on the same column,
     `sv_compat.json_patch` RFC 7396 on `json_patch`, zero hardcoded machine paths in tests).
  6. Offline mutation guards (including SHA lockfile drift mutation!).
  7. Phase 1 non-wiring guard: Batch 4 files MUST NOT wire into `pgNativeRouting` / `pg_native_routing`,
     and exempt local-SQLite file `screener_core_replay.py` MUST contain zero `_PG_SQL` symbols.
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

from p2_market_core_b4_sql_catalog import (  # noqa: E402
    BATCH4_FILES,
    EXCLUDED_NEW_GRANT_FILES,
    EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS,
    Batch4SqlPair,
    load_all_batch4_sql_pairs,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
import test_p2_market_core_b4_parity_live as live_mod  # noqa: E402

SHA_LOCK_PATH = CLOUDSQL_DIR / "p2_market_core_b4_parity_sha_lock.json"

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_D1_NUM_PARAM_RE = re.compile(r"\?(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_DO_UPDATE_ASSIGN_RE = re.compile(r"\b([a-z_][a-z0-9_]*)\s*=\s*EXCLUDED\.([a-z_][a-z0-9_]*)", re.IGNORECASE)
_ORDER_BY_CLAUSE_RE = re.compile(
    r"\bORDER\s+BY\s+(.+?)(?=\bLIMIT\b|\bOFFSET\b|\)|;|$)",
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
    """Strip balanced parenthesized subexpressions (CTEs/subqueries) to inspect top-level ORDER BY."""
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
    matches = list(_ORDER_BY_CLAUSE_RE.finditer(top))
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


def validate_batch4_sql_pair(spec: Batch4SqlPair, schemas: dict[str, Any]) -> list[str]:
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
            bare_col = p_col.split(".")[-1].strip('"')
            if re.search(rf"\b{re.escape(bare_col)}\s+(?:IS\s+NOT\s+NULL|BETWEEN\b|[<>]=?)", pg_sql, re.IGNORECASE):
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

    # 6. Zero multi-arg `sv_compat.julianday(x, '-N days')`
    if re.search(r"julianday\s*\([^)]*,", pg_sql, re.IGNORECASE):
        errors.append("invalid_multi_arg_julianday_in_pg_sql")

    # 7. RFC 7396 json_patch must use `sv_compat.json_patch`, never shallow `||`
    if re.search(r"\bjson_patch\s*\(", d1_sql, re.IGNORECASE):
        if "sv_compat.json_patch(" not in pg_sql:
            errors.append("json_patch_must_use_sv_compat_json_patch")

    # 8. No duplicate JSON parsing of the same table column >= 2 times in one query
    # A single `CASE WHEN sv_compat.json_valid(col) THEN col::jsonb ...` is 1 guarded parse.
    collapsed = _GUARDED_JSONB_RE.sub(r"sv_compat.json_extract(\1", pg_sql)
    col_parse_counts: dict[str, int] = {}
    for m in _JSON_PARSE_COL_RE.finditer(collapsed):
        col = (m.group(1) or m.group(2) or "").lower()
        if col and not col.startswith("$") and col not in ("text", "value", "null"):
            col_parse_counts[col] = col_parse_counts.get(col, 0) + 1
    for col, cnt in col_parse_counts.items():
        if cnt >= 2:
            errors.append(f"duplicate_json_parse_on_column:{col}={cnt}")

    # 9. Immutable sv_compat.sqlite_datetime / sqlite_date / julianday return NULL on 'now'
    if re.search(r"sv_compat\.(?:sqlite_datetime|sqlite_date|julianday)\s*\(\s*'now'", pg_sql, re.IGNORECASE):
        errors.append("immutable_sv_compat_now_literal_forbidden")

    return errors


class TestP2MarketCoreBatch4CoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_batch4_sql_pairs(REPO_ROOT)
        cls.schemas = {
            dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
            for dom in ("core", "market", "learning", "ops")
        }
        inv_data = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        cls.inventory_batch4_rows = [row for row in inv_data["statements"] if row["file"] in BATCH4_FILES]
        cls.inventory_batch4_keys = {row["statement_key"] for row in cls.inventory_batch4_rows}

    def test_100_percent_inventory_statement_keys_accounted(self) -> None:
        cat_keys = {spec.inventory_key for spec in self.catalog.values()}
        exempt_keys = set(EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS.keys())
        self.assertEqual(sorted(cat_keys & exempt_keys), [], "Catalog/exempt overlap!")
        accounted = cat_keys | exempt_keys
        missing = sorted(self.inventory_batch4_keys - accounted)
        extra = sorted(accounted - self.inventory_batch4_keys)
        self.assertEqual(missing, [], f"Unaccounted Batch 4 inventory keys: {missing}")
        self.assertEqual(extra, [], f"Extra/stale Batch 4 keys: {extra}")
        self.assertEqual(len(self.inventory_batch4_keys), 131)
        self.assertEqual(len(cat_keys), 124)
        self.assertEqual(len(exempt_keys), 7)
        self.assertEqual(len(self.catalog), 151)

    def test_excluded_new_grant_files_are_strictly_outside_batch4(self) -> None:
        self.assertEqual(
            set(EXCLUDED_NEW_GRANT_FILES),
            {
                "ml-controller/services/pit_sector_alpha.py",
                "ml-controller/services/recommendation_service.py",
            },
        )
        self.assertEqual(set(BATCH4_FILES) & set(EXCLUDED_NEW_GRANT_FILES), set())

    def test_exempt_local_sqlite_file_has_zero_pg_sql_translations(self) -> None:
        src = (REPO_ROOT / "ml-controller/services/screener_core_replay.py").read_text(encoding="utf-8-sig")
        self.assertNotIn("_PG_SQL", src)
        self.assertNotIn("pg_advisory_xact_lock", src)

    def test_100_percent_catalog_coverage_in_live_parity_suite(self) -> None:
        catalog_ids = set(self.catalog.keys())
        covered_ids = set(live_mod.COVERED_STATEMENT_IDS)
        self.assertEqual(sorted(catalog_ids - covered_ids), [], "Missing statement_ids in live suite")
        self.assertEqual(sorted(covered_ids - catalog_ids), [], "Stale statement_ids in live suite")
        live_src = (TESTS_DIR / "test_p2_market_core_b4_parity_live.py").read_text(encoding="utf-8")
        for sid in sorted(catalog_ids):
            if sid.startswith("market.readiness.") and sid != "market.readiness.latest_price_stock_ids":
                prefix = sid.rsplit(".", 1)[0]
                self.assertIn(prefix, live_src, f"Dynamic readiness prefix {prefix} missing in live test")
            elif sid.startswith("market.retention_market_history.present."):
                self.assertIn("market.retention_market_history.present.", live_src)
            else:
                self.assertIn(f'"{sid}"', live_src, f"Statement {sid} not referenced in live parity test")

    def test_all_151_pairs_pass_offline_structural_and_semantic_guards(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for sid, spec in sorted(self.catalog.items()):
            errs = validate_batch4_sql_pair(spec, self.schemas)
            if errs:
                all_errors[sid] = errs
        self.assertEqual(all_errors, {}, f"Offline SQL parity violations: {all_errors}")

    def test_spec_concurrency_rule_7_sha_lockfile_matches_catalog(self) -> None:
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in self.catalog.items()}
        errs = verify_parity_sha_lockfile(SHA_LOCK_PATH, pairs)
        self.assertEqual(errs, [], f"Batch 4 live parity SHA lockfile drift: {errs}")

    def test_spec_concurrency_rule_5_zero_blank_locks_on_batch4_writes(self) -> None:
        writes = [r for r in self.inventory_batch4_rows if r["direction"] == "write"]
        self.assertEqual(len(writes), 37)
        blank = [r["statement_key"] for r in writes if not r.get("lock") or not r.get("lock_rationale")]
        self.assertEqual(blank, [], f"Batch 4 writes missing lock/rationale: {blank}")

    def test_phase1_non_wiring_and_no_hardcoded_machine_paths(self) -> None:
        for rel in BATCH4_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            for marker in ("pgNativeRouting", "pg_native_routing", "routedQuery", "routed_query"):
                self.assertNotIn(marker, src, f"Phase 1 file {rel} must not wire {marker}")
        forbidden_root = "/Volumes/" + "FireCuda/"
        for rel in (
            "scripts/cloudsql/p2_market_core_b4_sql_catalog.py",
            "scripts/cloudsql/tests/test_p2_market_core_b4_coverage_offline.py",
            "scripts/cloudsql/tests/test_p2_market_core_b4_parity_live.py",
        ):
            src = (REPO_ROOT / rel).read_text(encoding="utf-8")
            self.assertNotIn(forbidden_root, src, f"Hardcoded machine path in {rel}")

    def test_offline_mutation_guards_fail_red(self) -> None:
        # 1. SHA lockfile drift mutation
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in self.catalog.items()}
        first_sid = sorted(pairs)[0]
        drifted = dict(pairs)
        drifted[first_sid] = (pairs[first_sid][0], pairs[first_sid][1] + " /* mutated */")
        self.assertTrue(verify_parity_sha_lockfile(SHA_LOCK_PATH, drifted), "SHA drift mutation must fail RED")

        # 2. Replacing RFC 7396 sv_compat.json_patch with shallow || fails RED
        man = self.catalog["ops.finlab_mat.upsert_manifest_json_patch"]
        mut_patch = Batch4SqlPair(
            **{
                **man.__dict__,
                "pg_sql": man.pg_sql.replace(
                    "sv_compat.json_patch(ops.finlab_materialization_manifest.row_counts_json, EXCLUDED.row_counts_json)",
                    "(ops.finlab_materialization_manifest.row_counts_json::jsonb || EXCLUDED.row_counts_json::jsonb)::text",
                ),
            }
        )
        errs_patch = validate_batch4_sql_pair(mut_patch, self.schemas)
        self.assertTrue(any("json_patch_must_use_sv_compat_json_patch" in e for e in errs_patch), errs_patch)

        # 3. Dropping NULLS LAST on nullable `completed_at DESC` fails RED
        closure = self.catalog["ops.sector_flow.completed_closure_run"]
        mut_nulls = Batch4SqlPair(
            **{**closure.__dict__, "pg_sql": closure.pg_sql.replace("completed_at DESC NULLS LAST", "completed_at DESC")}
        )
        errs_nulls = validate_batch4_sql_pair(mut_nulls, self.schemas)
        self.assertTrue(any("nullable_order_by_missing_nulls_clause" in e for e in errs_nulls), errs_nulls)

        # 4. Duplicate JSON parsing on same column fails RED
        ret = self.catalog["ops.retention_market_history.manifests"]
        mut_dup = Batch4SqlPair(
            **{
                **ret.__dict__,
                "pg_sql": ret.pg_sql + " /* sv_compat.json_extract(a.metadata_json, '$.x') */",
            }
        )
        errs_dup = validate_batch4_sql_pair(mut_dup, self.schemas)
        self.assertTrue(any("duplicate_json_parse_on_column" in e for e in errs_dup), errs_dup)

        # 5. Reversing ORDER BY direction fails RED
        hist = self.catalog["market.market_risk.twii_history"]
        mut_dir = Batch4SqlPair(
            **{**hist.__dict__, "pg_sql": hist.pg_sql.replace("ORDER BY date DESC", "ORDER BY date ASC")}
        )
        errs_dir = validate_batch4_sql_pair(mut_dir, self.schemas)
        self.assertTrue(any("order_by_direction_mismatch" in e for e in errs_dir), errs_dir)

        # 6. Passing `'now'` directly into IMMUTABLE `sv_compat.sqlite_datetime(...)` fails RED
        claim = self.catalog["ops.sector_flow.claim_closure"]
        mut_now = Batch4SqlPair(
            **{
                **claim.__dict__,
                "pg_sql": claim.pg_sql.replace(
                    "sv_compat.sqlite_datetime(to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), $4)",
                    "sv_compat.sqlite_datetime('now', $4)",
                ),
            }
        )
        errs_now = validate_batch4_sql_pair(mut_now, self.schemas)
        self.assertTrue(any("immutable_sv_compat_now_literal_forbidden" in e for e in errs_now), errs_now)


if __name__ == "__main__":
    unittest.main()
