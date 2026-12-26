#!/usr/bin/env python3
"""Cloud SQL PostgreSQL 16 SQL lint rules (Card #979 / SPEC 12/26 shared rules).

Rules:
  - PG001 (repeated_json_column_parse):
      Flags ANY SQL statement (D1 or PG-native) that parses the same JSON text
      column >= 2 times in one statement (e.g., `json_extract(forecast_data, ...)`
      or `(forecast_data::jsonb)->>...` or `col -> '$.foo'` appearing >= 2 times).
  - PG002 (pg_sqlite_syntax_leak):
      Flags PG-native SQL statements that accidentally retain SQLite-only syntax
      (`INDEXED BY`, `INSERT OR REPLACE`, `INSERT OR IGNORE`, `group_concat(`,
      `json_extract(`, `json_valid(`, `sqlite_master`, unqualified `julianday(`).
  - PG003 (pg_lock_missing_timeout):
      Flags production files declaring PG advisory/row locks without `SET LOCAL lock_timeout`.
  - PG004 (json_patch_shallow_concat):
      D1 uses `json_patch(...)` while PG uses shallow `||` instead of recursive RFC 7396 merge.
  - PG005 (last_row_id_missing_returning):
      Caller relies on `last_row_id`/`lastrowid` while PG INSERT omits `RETURNING`.
  - PG006 (order_by_missing_unique_tiebreaker):
      PG SQL with `LIMIT` / `ROW_NUMBER()` / `DISTINCT ON` whose `ORDER BY` lacks a unique/PK tie-breaker.
  - PG007 (max_min_greatest_least_null_divergence):
      D1 2-arg scalar `MAX(a,b)` / `MIN(a,b)` translated to PG `GREATEST`/`LEAST` (NULL semantics differ).
  - PG008 (julianday_truncated_to_whole_second):
      D1 `julianday(x, ...)` translated via whole-second text truncation instead of `sv_compat.julianday(x)`.
  - PG009 (asymmetric_write_lock):
      `sql_write_locks.json` asymmetry: a table has an advisory lock on one writer while another writer
      to the same table is marked `single_row`.
  - PG010 (local_sqlite_pg_leak_or_untracked_ddl):
      PG SQL targeting local-SQLite-only tables (e.g. `_native_private_kv`), or runtime `pragma_*` /
      `CREATE`/`ALTER` DDL statements absent from `all_sql_inventory.json`.

Per-statement exemptions are loaded from `tools/cloudsql/pg_rules_exempt.json` (whole-file
exemptions are strictly rejected fail-closed).

Usage:
  python3 tools/cloudsql/pg_rules_lint.py [--dialect all|pg|d1] [--rule PG001] [--catalog ng|p0]
    [--check-locks] [--exempt-file tools/cloudsql/pg_rules_exempt.json] [--json]
    [--fail-on-hits] [--fail-on-pg-errors] [--path ...]
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Iterable

REPO_ROOT = Path(__file__).resolve().parents[2]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import inventory_all_sql as inv  # noqa: E402


# ---- SQL stripping & JSON parse detection (PG001) ----

_LINE_COMMENT_RE = re.compile(r"--[^\n]*")
_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
_SINGLE_QUOTED_RE = re.compile(r"'(?:''|[^'])*'")

# SQL keywords that can appear as the first token inside `json_extract(CASE WHEN ...)` etc.
_NON_COLUMN_KEYWORDS = frozenset(
    {
        "case",
        "cast",
        "coalesce",
        "nullif",
        "ifnull",
        "select",
        "when",
        "then",
        "else",
        "end",
        "null",
        "true",
        "false",
        "json",
        "jsonb",
        "json_object",
        "json_array",
        "json_patch",
        "json_set",
        "json_insert",
        "json_replace",
        "json_remove",
        "json_extract",
        "jsonb_build_object",
        "jsonb_build_array",
        "to_json",
        "to_jsonb",
        "trim",
        "replace",
        "substr",
        "substring",
        "lower",
        "upper",
    }
)

# SQLite JSON functions that parse a TEXT column from scratch on each call.
_SQLITE_JSON_FN_RE = re.compile(
    r"\b(?:json_extract|json_type|json_array_length|json_each|json_tree)\s*\(\s*"
    r"(?:(?:COALESCE|IFNULL|NULLIF)\s*\(\s*)?"
    r"([a-zA-Z_][a-zA-Z0-9_.]*)",
    re.IGNORECASE,
)

# SQLite JSON arrow operators (`col -> '$.foo'` / `col ->> '$.foo'`) parse TEXT on each call.
_SQLITE_ARROW_RE = re.compile(
    r"\b([a-zA-Z_][a-zA-Z0-9_.]*)\s*->>?\s*'\$\.",
    re.IGNORECASE,
)

# PostgreSQL TEXT -> json/jsonb casts (`col::jsonb`, `(col)::json`, `CAST(col AS jsonb)`).
# Does NOT flag operations on an already-parsed jsonb CTE variable (e.g. `v #>> '{a,b}'`).
_PG_JSON_CAST_RE = re.compile(
    r"(?:\(\s*([a-zA-Z_][a-zA-Z0-9_.]*)\s*\)|(?<![:\w])([a-zA-Z_][a-zA-Z0-9_.]*))\s*::\s*jsonb?\b"
    r"|\bCAST\s*\(\s*([a-zA-Z_][a-zA-Z0-9_.]*)\s+AS\s+jsonb?\s*\)",
    re.IGNORECASE,
)

# Same-file TS `const NAME = \`...\`` fragment expansion (e.g., `${R33_FAMILY}` in p7Streak.ts)
_TS_CONST_TEMPLATE_RE = re.compile(
    r"\b(?:export\s+)?const\s+([A-Z][A-Z0-9_]{2,})\s*=\s*`([^`]*)`",
    re.DOTALL,
)
_TS_INTERP_IDENT_RE = re.compile(r"\$\{([A-Z][A-Z0-9_]{2,})\}")

# ---- PG002: SQLite-only syntax leaking into PG-native SQL ----

_PG_SQLITE_LEAK_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("INDEXED BY", re.compile(r"\bINDEXED\s+BY\b", re.IGNORECASE)),
    ("INSERT OR REPLACE", re.compile(r"\bINSERT\s+OR\s+REPLACE\b", re.IGNORECASE)),
    ("INSERT OR IGNORE", re.compile(r"\bINSERT\s+OR\s+IGNORE\b", re.IGNORECASE)),
    ("group_concat()", re.compile(r"\bgroup_concat\s*\(", re.IGNORECASE)),
    ("json_extract()", re.compile(r"\bjson_extract\s*\(", re.IGNORECASE)),
    ("json_valid()", re.compile(r"\bjson_valid\s*\(", re.IGNORECASE)),
    ("sqlite_master", re.compile(r"\bsqlite_master\b", re.IGNORECASE)),
    ("unqualified julianday()", re.compile(r"(?<!sv_compat\.)\bjulianday\s*\(", re.IGNORECASE)),
)

# ---- PG003: PG locks without lock_timeout ----

_PG_LOCK_RE = re.compile(r"\bpg_advisory_xact_lock\s*\(|\bFOR\s+(?:UPDATE|SHARE)\b", re.IGNORECASE)
_PG_LOCK_TIMEOUT_RE = re.compile(r"\bSET\s+LOCAL\s+lock_timeout\b", re.IGNORECASE)

# ---- PG004..PG010 (SPEC 12/26 shared rules) ----

ALL_RULE_IDS: tuple[str, ...] = (
    "PG001",
    "PG002",
    "PG003",
    "PG004",
    "PG005",
    "PG006",
    "PG007",
    "PG008",
    "PG009",
    "PG010",
)

DEFAULT_EXEMPT_PATH = Path(__file__).resolve().parent / "pg_rules_exempt.json"

_D1_JSON_PATCH_RE = re.compile(r"\bjson_patch\s*\(", re.IGNORECASE)
_PG_JSONB_CONCAT_RE = re.compile(r"\|\|", re.IGNORECASE)
_PG_RECURSIVE_JSON_PATCH_RE = re.compile(r"\bsv_compat\.json_patch\s*\(|\bWITH\s+RECURSIVE\b", re.IGNORECASE)
_PG_RETURNING_RE = re.compile(r"\bRETURNING\b", re.IGNORECASE)
_D1_SCALAR_MAX_MIN_RE = re.compile(r"\b(?:MAX|MIN)\s*\([^(),]+,[^()]+\)", re.IGNORECASE)
_PG_GREATEST_LEAST_RE = re.compile(r"\b(?:GREATEST|LEAST)\s*\(", re.IGNORECASE)
_D1_JULIANDAY_MOD_RE = re.compile(r"\bjulianday\s*\([^(),]+,[^()]+\)", re.IGNORECASE)
_PG_WHOLE_SEC_TRUNC_RE = re.compile(
    r"\bsv_compat\.sqlite_datetime\s*\(|\bto_char\s*\([^)]*HH24:MI:SS|\bleft\s*\([^,]+,\s*19\s*\)",
    re.IGNORECASE,
)
_PG_JULIANDAY_RE = re.compile(r"\bsv_compat\.julianday\s*\(", re.IGNORECASE)
_PG_NEEDS_DETERMINISTIC_ORDER_RE = re.compile(r"\bLIMIT\b|\bROW_NUMBER\s*\(\s*\)|\bDISTINCT\s+ON\b", re.IGNORECASE)
_ORDER_BY_CLAUSE_RE = re.compile(
    r"\bORDER\s+BY\s+([^)]+?)(?=\bLIMIT\b|\bOFFSET\b|\bFOR\s+(?:UPDATE|SHARE)\b|\bFETCH\b|\)|$)",
    re.IGNORECASE,
)
_DEFAULT_UNIQUE_TIEBREAK_COLS = frozenset(
    {
        "id",
        "legacy_rowid",
        "snapshot_id",
        "pair_id",
        "session_date",
        "part_no",
        "artifact_id",
        "stock_id",
        "date",
        "prediction_date",
        "signal_date",
        "business_date",
        "leg_id",
        "receipt_id",
        "run_id",
        "source_run_id",
        "tgname",
        "name",
        "tablename",
        "key",
    }
)
_LOCAL_ONLY_SQLITE_TABLES = frozenset({"_native_private_kv"})
_RUNTIME_DDL_OR_PRAGMA_RE = re.compile(
    r"\bPRAGMA\s+[a-zA-Z_][a-zA-Z0-9_]*|\bpragma_[a-zA-Z_][a-zA-Z0-9_]*|\b(?:CREATE|ALTER)\s+(?:TABLE|INDEX|TRIGGER|VIEW)\b",
    re.IGNORECASE,
)


def load_exemptions(path: Path | None = None) -> dict[tuple[str, str], str]:
    """Load per-statement exemptions `(rule, statement_key) -> reason`; reject whole-file exemptions fail-closed."""
    target = path or DEFAULT_EXEMPT_PATH
    if not target.exists():
        return {}
    doc = json.loads(target.read_text(encoding="utf-8"))
    if doc.get("schema_version") != "stockvision-pg-rules-exempt-v1":
        raise ValueError(f"Unexpected exemption schema_version: {doc.get('schema_version')!r}")
    out: dict[tuple[str, str], str] = {}
    for idx, entry in enumerate(doc.get("exemptions") or []):
        rule = str(entry.get("rule") or "").strip()
        sk = str(entry.get("statement_key") or "").strip()
        reason = str(entry.get("reason") or "").strip()
        if rule not in ALL_RULE_IDS:
            raise ValueError(f"Exemption #{idx} invalid rule {rule!r}")
        if not sk or sk == "*" or ":" not in sk:
            raise ValueError(
                f"Exemption #{idx} must specify an exact per-statement `statement_key` (whole-file exemptions forbidden): {entry!r}"
            )
        if not reason:
            raise ValueError(f"Exemption #{idx} missing non-empty `reason`: {entry!r}")
        out[(rule, sk)] = reason
    return out


def _extract_order_by_cols(sql: str) -> list[str]:
    cols: list[str] = []
    for m in _ORDER_BY_CLAUSE_RE.finditer(sql):
        clause = m.group(1)
        for part in clause.split(","):
            tok = re.sub(r"\b(?:ASC|DESC|NULLS|FIRST|LAST)\b", "", part, flags=re.IGNORECASE).strip()
            tok = tok.split(".")[-1].strip().strip('"').strip("`").lower()
            if tok:
                cols.append(tok)
    return cols


def lint_dual_sql_pair(
    *,
    statement_key: str,
    d1_sql: str,
    pg_sql: str,
    rel_path: str,
    function: str,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
    caller_uses_last_row_id: bool = False,
    table_unique_cols: set[str] | None = None,
    rules: set[str] | None = None,
    exemptions: dict[tuple[str, str], str] | None = None,
) -> list[LintFinding]:
    """Lint a `(d1_sql, pg_sql)` migration pair against PG001/PG002/PG004/PG005/PG006/PG007/PG008/PG010."""
    ex = exemptions or {}
    raw: list[LintFinding] = []
    raw.extend(
        lint_sql_statement(
            sql=pg_sql,
            rel_path=rel_path,
            function=function,
            tables_by_domain=tables_by_domain,
            domains_by_table=domains_by_table,
            rules=rules,
        )
    )
    norm_pg = inv._normalize_sql_whitespace(pg_sql)
    domain, _, tables, _ = inv._extract_tables_and_domains(rel_path, norm_pg, tables_by_domain, domains_by_table)
    preview = norm_pg[:140] + ("..." if len(norm_pg) > 140 else "")
    d1_clean = _SINGLE_QUOTED_RE.sub("''", _strip_sql_comments(d1_sql))
    pg_clean = _SINGLE_QUOTED_RE.sub("''", _strip_sql_comments(pg_sql))

    def _add(rule: str, msg: str, col: str | None = None) -> None:
        if rules is not None and rule not in rules:
            return
        if (rule, statement_key) in ex:
            return
        raw.append(
            LintFinding(
                rule=rule,
                severity="error",
                file=rel_path,
                function=function,
                dialect="pg",
                domain=domain,
                tables=tuple(tables),
                column=col,
                parse_count=None,
                message=f"[{statement_key}] {msg}",
                sql_preview=preview,
            )
        )

    # PG004: D1 json_patch translated to shallow `||`
    if _D1_JSON_PATCH_RE.search(d1_clean) and _PG_JSONB_CONCAT_RE.search(pg_clean) and not _PG_RECURSIVE_JSON_PATCH_RE.search(pg_clean):
        _add("PG004", "D1 `json_patch()` translated to shallow PG `||`; must use recursive RFC 7396 merge.")

    # PG005: caller uses last_row_id without RETURNING
    if caller_uses_last_row_id and re.match(r"^\s*INSERT\b", pg_clean, re.IGNORECASE) and not _PG_RETURNING_RE.search(pg_clean):
        _add("PG005", "Caller relies on `last_row_id` but PG INSERT lacks `RETURNING`.")

    # PG006: LIMIT / ROW_NUMBER / DISTINCT ON without deterministic unique tie-breaker
    if _PG_NEEDS_DETERMINISTIC_ORDER_RE.search(pg_clean):
        order_cols = _extract_order_by_cols(pg_clean)
        unique_set = {c.lower() for c in (table_unique_cols or _DEFAULT_UNIQUE_TIEBREAK_COLS)}
        if not order_cols or not any(c in unique_set for c in order_cols):
            _add("PG006", f"PG query with LIMIT/ROW_NUMBER/DISTINCT ON lacks unique/PK ORDER BY tie-breaker (got {order_cols}).")

    # PG007: D1 2-arg MAX/MIN translated to PG GREATEST/LEAST (NULL semantics diverge)
    if _D1_SCALAR_MAX_MIN_RE.search(d1_clean) and _PG_GREATEST_LEAST_RE.search(pg_clean):
        _add("PG007", "D1 scalar 2-arg MAX/MIN translated to PG GREATEST/LEAST (diverges when either arg is NULL; use CASE WHEN ... IS NULL).")

    # PG008: D1 julianday(x, modifier) truncated to whole-second text in PG
    if _D1_JULIANDAY_MOD_RE.search(d1_clean) and _PG_WHOLE_SEC_TRUNC_RE.search(pg_clean) and not _PG_JULIANDAY_RE.search(pg_clean):
        _add("PG008", "D1 `julianday(x, modifier)` translated via whole-second text truncation; use `sv_compat.julianday(x) +/- N`.")

    # PG010: local-only SQLite table referenced in PG SQL
    for ltbl in _LOCAL_ONLY_SQLITE_TABLES:
        if re.search(rf"\b{re.escape(ltbl)}\b", pg_clean, re.IGNORECASE):
            _add("PG010", f"Local-SQLite-only table `{ltbl}` must never be translated to PG SQL.")

    return [f for f in raw if (f.rule, statement_key) not in ex]


def lint_write_locks_symmetry(repo_root: Path) -> list[LintFinding]:
    """PG009: verify sql_write_locks.json has no asymmetric lock/single_row conflicts on the same table."""
    locks_path = repo_root / "scripts" / "cloudsql" / "sql_write_locks.json"
    if not locks_path.exists():
        return []
    doc = json.loads(locks_path.read_text(encoding="utf-8"))
    by_table: dict[str, list[dict[str, Any]]] = {}
    table_re = re.compile(r"\b(?:INTO|FROM|UPDATE)\s+([a-zA-Z_][a-zA-Z0-9_]*)", re.IGNORECASE)
    for rule in doc.get("rules") or []:
        m = table_re.search(str(rule.get("sql_contains") or ""))
        if not m:
            continue
        tbl = m.group(1).lower()
        by_table.setdefault(tbl, []).append(rule)
    findings: list[LintFinding] = []
    for tbl, entries in sorted(by_table.items()):
        has_advisory = any(str(e.get("lock") or "").strip() not in ("", "single_row") for e in entries)
        single_entries = [e for e in entries if str(e.get("lock") or "").strip() == "single_row"]
        if has_advisory and single_entries:
            for e in single_entries:
                findings.append(
                    LintFinding(
                        rule="PG009",
                        severity="error",
                        file=str(e.get("file") or ""),
                        function="<sql_write_locks.json>",
                        dialect="pg",
                        domain="unknown",
                        tables=(tbl,),
                        column=None,
                        parse_count=None,
                        message=(
                            f"Asymmetric write lock on `{tbl}`: another writer holds an advisory lock "
                            f"while `{e.get('file')}` is marked `single_row`."
                        ),
                        sql_preview=str(e.get("sql_contains") or "")[:140],
                    )
                )
    return findings


@dataclass(frozen=True)
class LintFinding:
    rule: str
    severity: str
    file: str
    function: str
    dialect: str  # "pg" or "d1"
    domain: str
    tables: tuple[str, ...]
    column: str | None
    parse_count: int | None
    message: str
    sql_preview: str

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["tables"] = list(self.tables)
        return d


def _strip_sql_comments(sql: str) -> str:
    return _LINE_COMMENT_RE.sub(" ", _BLOCK_COMMENT_RE.sub(" ", sql))


def _normalize_col(raw: str) -> str | None:
    col = raw.split(".")[-1].strip().lower()
    if not col or col in _NON_COLUMN_KEYWORDS or col.isdigit():
        return None
    return col


def count_json_column_parses(sql: str) -> dict[str, int]:
    """Return `{column_name: parse_count}` for all JSON text-column parses in `sql`."""
    cleaned = _strip_sql_comments(sql)
    counts: dict[str, int] = {}

    # 1. SQLite `col -> '$.path'` / `col ->> '$.path'` (must run BEFORE stripping quotes)
    for m in _SQLITE_ARROW_RE.finditer(cleaned):
        col = _normalize_col(m.group(1))
        if col:
            counts[col] = counts.get(col, 0) + 1

    # Strip single-quoted strings for function & cast matching so string literals never false-match
    no_strings = _SINGLE_QUOTED_RE.sub("''", cleaned)

    # 2. SQLite JSON functions (`json_extract(col, ...)`, `json_each(col)`, etc.)
    for m in _SQLITE_JSON_FN_RE.finditer(no_strings):
        col = _normalize_col(m.group(1))
        if col:
            counts[col] = counts.get(col, 0) + 1

    # 3. PG casts (`col::jsonb`, `col::json`, `CAST(col AS jsonb)`)
    for m in _PG_JSON_CAST_RE.finditer(no_strings):
        raw = m.group(1) or m.group(2) or m.group(3)
        if not raw:
            continue
        # Ignore PG parameter casts like `$1::jsonb` (already excluded by `[a-zA-Z_]`) or `text::jsonb` in `$1::text::jsonb`
        if raw.lower() == "text":
            continue
        col = _normalize_col(raw)
        if col:
            counts[col] = counts.get(col, 0) + 1

    return counts


def _expand_ts_const_fragments(txt: str, raw_sql: str) -> str:
    r"""Resolve simple same-file `const FOO = \`...\`` interpolations inside TS SQL literals."""
    if "${" not in raw_sql:
        return raw_sql
    consts = {m.group(1): m.group(2) for m in _TS_CONST_TEMPLATE_RE.finditer(txt)}
    if not consts:
        return raw_sql

    def _sub(match: re.Match[str]) -> str:
        name = match.group(1)
        return consts.get(name, match.group(0))

    expanded = raw_sql
    for _ in range(3):
        nxt = _TS_INTERP_IDENT_RE.sub(_sub, expanded)
        if nxt == expanded:
            break
        expanded = nxt
    return expanded


def lint_sql_statement(
    *,
    sql: str,
    rel_path: str,
    function: str,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
    rules: set[str] | None = None,
) -> list[LintFinding]:
    """Lint a single SQL statement and return all triggered findings."""
    findings: list[LintFinding] = []
    norm = inv._normalize_sql_whitespace(sql)
    if len(norm) < 12:
        return findings

    is_pg = inv._is_pg_native_sql(sql)
    dialect = "pg" if is_pg else "d1"
    domain, _, tables, _ = inv._extract_tables_and_domains(rel_path, norm, tables_by_domain, domains_by_table)
    preview = norm[:140] + ("..." if len(norm) > 140 else "")

    if rules is None or "PG001" in rules:
        counts = count_json_column_parses(sql)
        for col, cnt in sorted(counts.items()):
            if cnt >= 2:
                findings.append(
                    LintFinding(
                        rule="PG001",
                        severity="error" if is_pg else "warning",
                        file=rel_path,
                        function=function,
                        dialect=dialect,
                        domain=domain,
                        tables=tuple(tables),
                        column=col,
                        parse_count=cnt,
                        message=(
                            f"JSON column `{col}` is parsed {cnt} times in one {dialect.upper()} SQL statement "
                            "(Card #979: pre-filter + parse once in a MATERIALIZED CTE)."
                        ),
                        sql_preview=preview,
                    )
                )

    if is_pg and (rules is None or "PG002" in rules):
        no_strings = _SINGLE_QUOTED_RE.sub("''", _strip_sql_comments(sql))
        for label, pat in _PG_SQLITE_LEAK_PATTERNS:
            if pat.search(no_strings):
                findings.append(
                    LintFinding(
                        rule="PG002",
                        severity="error",
                        file=rel_path,
                        function=function,
                        dialect="pg",
                        domain=domain,
                        tables=tuple(tables),
                        column=None,
                        parse_count=None,
                        message=f"SQLite-only construct `{label}` found in PG-native SQL statement.",
                        sql_preview=preview,
                    )
                )

    return findings


def lint_file(
    path: Path,
    repo_root: Path,
    *,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
    dialect_filter: str = "all",
    rules: set[str] | None = None,
) -> list[LintFinding]:
    rel = path.relative_to(repo_root).as_posix()
    txt = path.read_text(encoding="utf-8-sig")
    extracted = (
        inv._extract_python_sql_literals(txt, rel)
        if path.suffix == ".py"
        else inv._extract_ts_sql_literals(txt, rel)
    )

    findings: list[LintFinding] = []
    has_pg_lock = False
    has_lock_timeout = bool(_PG_LOCK_TIMEOUT_RE.search(txt))
    seen_stmt_fingerprints: set[tuple[str, str, str]] = set()

    for fn_name, raw_sql in extracted:
        expanded = _expand_ts_const_fragments(txt, raw_sql) if path.suffix != ".py" else raw_sql
        is_pg = inv._is_pg_native_sql(expanded)
        if is_pg and _PG_LOCK_RE.search(expanded):
            has_pg_lock = True
        if dialect_filter == "pg" and not is_pg:
            continue
        if dialect_filter == "d1" and is_pg:
            continue
        norm = inv._normalize_sql_whitespace(expanded)
        fp = (fn_name, "pg" if is_pg else "d1", norm)
        if fp in seen_stmt_fingerprints:
            continue
        seen_stmt_fingerprints.add(fp)
        findings.extend(
            lint_sql_statement(
                sql=expanded,
                rel_path=rel,
                function=fn_name,
                tables_by_domain=tables_by_domain,
                domains_by_table=domains_by_table,
                rules=rules,
            )
        )

    if not has_pg_lock:
        # Also detect standalone `SELECT pg_advisory_xact_lock(...)` (no FROM clause, so skipped by _looks_like_sql)
        has_pg_lock = bool(re.search(r"""['"`]\s*SELECT\s+pg_advisory_xact_lock\s*\(""", txt, re.IGNORECASE))

    if (
        has_pg_lock
        and not has_lock_timeout
        and dialect_filter in ("all", "pg")
        and (rules is None or "PG003" in rules)
    ):
        findings.append(
            LintFinding(
                rule="PG003",
                severity="error",
                file=rel,
                function="<module>",
                dialect="pg",
                domain="unknown",
                tables=(),
                column=None,
                parse_count=None,
                message="File declares PG advisory/row lock without a `SET LOCAL lock_timeout` guard.",
                sql_preview="",
            )
        )

    return findings


def iter_target_files(repo_root: Path, explicit_paths: Iterable[str] | None = None) -> list[Path]:
    if explicit_paths:
        out: list[Path] = []
        for p_str in explicit_paths:
            p = Path(p_str)
            if not p.is_absolute():
                p = repo_root / p
            if p.is_file():
                out.append(p)
            elif p.is_dir():
                for child in sorted(p.rglob("*")):
                    if child.is_file() and child.suffix in (".ts", ".tsx", ".js", ".mjs", ".py"):
                        rel = child.relative_to(repo_root).as_posix()
                        if not inv.EXCLUDED_PATH_RE.search(rel):
                            out.append(child)
        return out

    files: list[Path] = []
    for sr in inv.SCAN_ROOTS:
        root_dir = repo_root / sr
        if not root_dir.exists():
            continue
        for fpath in sorted(root_dir.rglob("*")):
            if not fpath.is_file() or fpath.suffix not in (".ts", ".tsx", ".js", ".mjs", ".py"):
                continue
            rel = fpath.relative_to(repo_root).as_posix()
            if inv.EXCLUDED_PATH_RE.search(rel):
                continue
            files.append(fpath)
    return files


def scan_repo(
    repo_root: Path,
    *,
    explicit_paths: Iterable[str] | None = None,
    dialect_filter: str = "all",
    rules: set[str] | None = None,
) -> dict[str, Any]:
    tbd, dbt = inv.load_all_domain_tables(repo_root)
    files = iter_target_files(repo_root, explicit_paths)
    findings: list[LintFinding] = []
    for fpath in files:
        findings.extend(
            lint_file(
                fpath,
                repo_root,
                tables_by_domain=tbd,
                domains_by_table=dbt,
                dialect_filter=dialect_filter,
                rules=rules,
            )
        )
    by_rule: dict[str, int] = {}
    for f in findings:
        by_rule[f.rule] = by_rule.get(f.rule, 0) + 1
    forecast_data_hits = [
        f.to_dict()
        for f in findings
        if f.rule == "PG001" and f.column == "forecast_data" and "predictions" in f.tables
    ]
    return {
        "schema_version": "stockvision-pg-rules-lint-v1",
        "files_scanned": len(files),
        "total_findings": len(findings),
        "by_rule": by_rule,
        "predictions_forecast_data_hits": forecast_data_hits,
        "findings": [f.to_dict() for f in findings],
    }


def _render_markdown(report: dict[str, Any]) -> str:
    lines = [
        f"PG Rules Lint Summary: files_scanned={report['files_scanned']} "
        f"total_findings={report['total_findings']} by_rule={report['by_rule']}",
        "",
    ]
    fc = report["predictions_forecast_data_hits"]
    lines.append(f"### Highlighted: `predictions.forecast_data` repeated JSON parse hits ({len(fc)})")
    if fc:
        lines.append("| File | Function | Dialect | Parse Count |")
        lines.append("|---|---|---|---:|")
        for item in fc:
            lines.append(f"| `{item['file']}` | `{item['function']}` | `{item['dialect']}` | {item['parse_count']} |")
    else:
        lines.append("(none)")
    lines.append("")
    lines.append(f"### All findings ({report['total_findings']})")
    if report["findings"]:
        lines.append("| Rule | Dialect | Domain | Tables | Column | Count | File | Function |")
        lines.append("|---|---|---|---|---|---:|---|---|")
        for item in report["findings"]:
            tbls = ", ".join(item["tables"]) or "-"
            col = item["column"] or "-"
            cnt = str(item["parse_count"]) if item["parse_count"] is not None else "-"
            lines.append(
                f"| `{item['rule']}` | `{item['dialect']}` | `{item['domain']}` | "
                f"`{tbls}` | `{col}` | {cnt} | `{item['file']}` | `{item['function']}` |"
            )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Lint SQL statements for Cloud SQL PostgreSQL 16 anti-patterns.")
    parser.add_argument("--dialect", choices=("all", "pg", "d1"), default="all", help="Filter SQL dialect to check.")
    parser.add_argument("--rule", action="append", choices=ALL_RULE_IDS, help="Filter specific rules.")
    parser.add_argument("--path", action="append", help="Restrict scan to specific file(s) or directory(ies).")
    parser.add_argument("--exempt-file", type=Path, default=DEFAULT_EXEMPT_PATH, help="Per-statement exemptions JSON.")
    parser.add_argument("--check-locks", action="store_true", help="Run PG009 sql_write_locks.json symmetry check.")
    parser.add_argument("--catalog", choices=("ng", "p0"), action="append", help="Run pair rules (PG001..PG008/PG010) against a dual-SQL catalog.")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")
    parser.add_argument("--fail-on-hits", action="store_true", help="Exit 1 if any findings match.")
    parser.add_argument("--fail-on-pg-errors", action="store_true", help="Exit 1 if any PG-dialect error findings match.")
    args = parser.parse_args(argv)

    exemptions = load_exemptions(args.exempt_file)
    rules = set(args.rule) if args.rule else None
    report = scan_repo(REPO_ROOT, explicit_paths=args.path, dialect_filter=args.dialect, rules=rules)
    extra: list[LintFinding] = []
    if args.check_locks and (rules is None or "PG009" in rules):
        extra.extend(lint_write_locks_symmetry(REPO_ROOT))
    if args.catalog:
        tbd, dbt = inv.load_all_domain_tables(REPO_ROOT)
        for cat_name in args.catalog:
            if cat_name == "ng":
                import p1_learning_ng_sql_catalog as ng_cat
                cat_map = ng_cat.load_all_ng_dual_sql(REPO_ROOT)
            else:
                import p0_pilot_sql_catalog as p0_cat
                cat_map = p0_cat.load_all_pilot_dual_sql(REPO_ROOT)
            for sk, spec in sorted(cat_map.items()):
                extra.extend(
                    lint_dual_sql_pair(
                        statement_key=sk,
                        d1_sql=spec.d1_sql,
                        pg_sql=spec.pg_sql,
                        rel_path=spec.file,
                        function=spec.function,
                        tables_by_domain=tbd,
                        domains_by_table=dbt,
                        rules=rules,
                        exemptions=exemptions,
                    )
                )
    if extra:
        for f in extra:
            report["findings"].append(f.to_dict())
            report["by_rule"][f.rule] = report["by_rule"].get(f.rule, 0) + 1
        report["total_findings"] = len(report["findings"])
    if args.as_json:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        print(_render_markdown(report))

    if args.fail_on_hits and report["total_findings"] > 0:
        return 1
    if args.fail_on_pg_errors and any(f["dialect"] == "pg" and f["severity"] == "error" for f in report["findings"]):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
