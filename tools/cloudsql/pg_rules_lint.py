#!/usr/bin/env python3
"""Cloud SQL PostgreSQL 16 SQL lint rules (Card #979 / cloudsql-migration).

Rules:
  - PG001 (repeated_json_column_parse):
      Flags ANY SQL statement (D1 or PG-native) that parses the same JSON text
      column >= 2 times in one statement (e.g., `json_extract(forecast_data, ...)`
      or `(forecast_data::jsonb)->>...` or `col -> '$.foo'` appearing >= 2 times).
      Root cause of Card #979: 23 KB `predictions.forecast_data` parsed 8x per row
      across 28,609 rows caused 20.7s Cloud SQL latency. Fix: pre-filter + parse
      once inside a `MATERIALIZED` CTE (`((col::json)->'sub')::jsonb AS v`).
  - PG002 (pg_sqlite_syntax_leak):
      Flags PG-native SQL statements (`*_PG_SQL` / schema-qualified `<domain>.<table>`
      / `$1` params) that accidentally retain SQLite-only syntax (`INDEXED BY`,
      `INSERT OR REPLACE`, `INSERT OR IGNORE`, `group_concat(`, `json_extract(`,
      `json_valid(`, `sqlite_master`, unqualified `julianday(`).
  - PG003 (pg_lock_missing_timeout):
      Flags production files that declare PG advisory/row locks
      (`pg_advisory_xact_lock` / `FOR UPDATE` / `FOR SHARE`) without a matching
      `SET LOCAL lock_timeout` guard in the same file.

Usage:
  python3 tools/cloudsql/pg_rules_lint.py [--dialect all|pg|d1] [--rule PG001] [--json] [--fail-on-hits] [--path ...]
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
    parser.add_argument("--rule", action="append", choices=("PG001", "PG002", "PG003"), help="Filter specific rules.")
    parser.add_argument("--path", action="append", help="Restrict scan to specific file(s) or directory(ies).")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")
    parser.add_argument("--fail-on-hits", action="store_true", help="Exit 1 if any findings match.")
    parser.add_argument("--fail-on-pg-errors", action="store_true", help="Exit 1 if any PG-dialect error findings match.")
    args = parser.parse_args(argv)

    rules = set(args.rule) if args.rule else None
    report = scan_repo(REPO_ROOT, explicit_paths=args.path, dialect_filter=args.dialect, rules=rules)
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
