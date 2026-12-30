#!/usr/bin/env python3
"""Cloud SQL PostgreSQL 16 SQL lint rules (Card #979 / Card #984 / SPEC 12/26 shared rules).

Rules:
  - PG001 (repeated_json_column_parse):
      Flags ANY SQL statement (D1 or PG-native) that parses the same JSON text
      column >= 2 times in one statement (`json_extract`, `col -> '$.foo'`,
      `col::jsonb`, `CAST(col AS jsonb)`).
  - PG002 (pg_sqlite_syntax_leak):
      Flags PG-native SQL statements retaining SQLite-only syntax (`INDEXED BY`,
      `INSERT OR REPLACE`, `INSERT OR IGNORE`, `sqlite_master`, unqualified
      `group_concat(`, `json_extract(`, `json_valid(`, `julianday(`).
      Explicitly allows `sv_compat.*` helpers (`sv_compat.json_valid`,
      `sv_compat.json_extract`, `sv_compat.group_concat`, `sv_compat.julianday`).
  - PG003 (pg_lock_missing_timeout):
      Flags production files declaring PG advisory/row locks without `SET LOCAL lock_timeout`.
  - PG004 (json_patch_shallow_concat):
      D1 uses `json_patch(...)` while PG uses shallow `||` instead of recursive RFC 7396 merge.
  - PG005 (last_row_id_missing_returning):
      Auto-inspects enclosing TS/Python caller for `last_row_id` / `lastrowid` and
      flags PG INSERTs missing `RETURNING`.
  - PG006 (order_by_missing_unique_tiebreaker):
      Reads actual PKs & UNIQUE indexes from `worker/domain-schemas/*.sql`, parses
      each `ORDER BY` clause independently (including `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)`
      with `PARTITION BY` subtraction, `DISTINCT ON`, `LIMIT`, and non-`LIMIT` ordered queries),
      and flags any `ORDER BY` lacking a deterministic unique tie-breaker.
  - PG007 (max_min_greatest_least_null_divergence):
      Uses a parenthesis-balanced call parser to detect D1 multi-arg scalar `MAX(a, b, ...)`
      / `MIN(a, b, ...)` (including nested calls like `MAX(0, COALESCE(a, b))`) translated
      to PG `GREATEST`/`LEAST` (NULL semantics diverge).
  - PG008 (julianday_truncated_to_whole_second):
      Flags PG `sv_compat.julianday(...)` receiving whole-second truncated timestamps
      (e.g. `sv_compat.sqlite_datetime(...)`, `to_char(...HH24:MI:SS)`, `left(..., 19)`)
      or D1 `julianday(...)` translated via whole-second truncation.
  - PG009 (asymmetric_write_lock):
      Cross-checks `all_sql_inventory.json` and `sql_write_locks.json` per real domain table:
      flags both asymmetric advisory-lock vs `single_row`/unlocked writers AND mismatched
      advisory lock names on the same table. Supports per-statement exemptions.
  - PG010 (local_sqlite_pg_leak_or_untracked_ddl):
      Flags PG SQL targeting local-SQLite-only tables (`_native_private_kv`, `sqlite_temp_master`),
      runtime `PRAGMA`/`pragma_*`/`CREATE`/`ALTER` in PG SQL, and untracked runtime DDL/PRAGMA
      in production code absent from `all_sql_inventory.json`.
  - PG011 (d1_sql_drift_from_main):
      Detects when a dual-SQL catalog pair's D1 SQL has drifted from `--main-ref` (default `origin/main`).

Per-statement exemptions are loaded from `tools/cloudsql/pg_rules_exempt.json`:
  - Wildcards (`*`, `?`, `[`, `]`) and whole-file exemptions are rejected fail-closed.
  - Unused/stale exemptions in active scope are flagged as errors (`EXEMPT_UNUSED`).

Usage:
  python3 tools/cloudsql/pg_rules_lint.py [--dialect all|pg|d1] [--rule PG001]
    [--catalog all|p0|ng|<name>] [--check-locks] [--check-main-drift]
    [--main-ref origin/main] [--ci-base-ref <sha>] [--exempt-file ...]
    [--json] [--fail-on-hits] [--fail-on-pg-errors] [--path ...]
"""
from __future__ import annotations

import argparse
import ast
from collections import Counter
import hashlib
import importlib.util
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Iterable

REPO_ROOT = Path(__file__).resolve().parents[2]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import inventory_all_sql as inv  # noqa: E402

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
    "PG011",
)

DEFAULT_EXEMPT_PATH = Path(__file__).resolve().parent / "pg_rules_exempt.json"
EXEMPT_SCHEMA_VERSION = "stockvision-pg-rules-exempt-v1"
EXEMPT_MIN_REASON_LEN = 20

# ---- SQL comment / literal masking helpers ----

_LINE_COMMENT_RE = re.compile(r"--[^\n]*")
_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
_SINGLE_QUOTED_RE = re.compile(r"'(?:''|[^'])*'")
_DOUBLE_QUOTED_IDENT_RE = re.compile(r'"(?:""|[^"])*"')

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
        "text",
        "varchar",
        "int",
        "integer",
        "bigint",
        "numeric",
        "double",
        "real",
        "float",
        "float8",
        "boolean",
        "bool",
        "date",
        "timestamp",
        "timestamptz",
        "and",
        "or",
        "not",
        "is",
        "in",
        "as",
        "asc",
        "desc",
        "nulls",
        "first",
        "last",
    }
)

# ---- PG001 patterns ----

_SQLITE_JSON_FN_RE = re.compile(
    r"\b(?:json_extract|json_type|json_array_length|json_each|json_tree)\s*\(\s*"
    r"(?:(?:COALESCE|IFNULL|NULLIF)\s*\(\s*)?"
    r"([a-zA-Z_][a-zA-Z0-9_.]*)",
    re.IGNORECASE,
)

_SQLITE_ARROW_RE = re.compile(
    r"\b([a-zA-Z_][a-zA-Z0-9_.]*)\s*->>?\s*'\$\.",
    re.IGNORECASE,
)

_PG_JSON_CAST_RE = re.compile(
    r"(?:\(\s*([a-zA-Z_][a-zA-Z0-9_.]*)\s*\)|(?<![:\w])([a-zA-Z_][a-zA-Z0-9_.]*))\s*::\s*jsonb?\b"
    r"|\bCAST\s*\(\s*([a-zA-Z_][a-zA-Z0-9_.]*)\s+AS\s+jsonb?\s*\)",
    re.IGNORECASE,
)

_TS_CONST_TEMPLATE_RE = re.compile(
    r"\b(?:export\s+)?const\s+([A-Z][A-Z0-9_]{2,})\s*=\s*`([^`]*)`",
    re.DOTALL,
)
_TS_INTERP_IDENT_RE = re.compile(r"\$\{([A-Z][A-Z0-9_]{2,})\}")

# ---- PG002 patterns (strictly exclude `sv_compat.*`!) ----

_PG_SQLITE_LEAK_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("INDEXED BY", re.compile(r"\bINDEXED\s+BY\b", re.IGNORECASE)),
    ("INSERT OR REPLACE", re.compile(r"\bINSERT\s+OR\s+REPLACE\b", re.IGNORECASE)),
    ("INSERT OR IGNORE", re.compile(r"\bINSERT\s+OR\s+IGNORE\b", re.IGNORECASE)),
    ("unqualified group_concat()", re.compile(r"(?<!sv_compat\.)\bgroup_concat\s*\(", re.IGNORECASE)),
    ("unqualified json_extract()", re.compile(r"(?<!sv_compat\.)\bjson_extract\s*\(", re.IGNORECASE)),
    ("unqualified json_valid()", re.compile(r"(?<!sv_compat\.)\bjson_valid\s*\(", re.IGNORECASE)),
    ("sqlite_master", re.compile(r"\bsqlite_master\b", re.IGNORECASE)),
    ("unqualified julianday()", re.compile(r"(?<!sv_compat\.)\bjulianday\s*\(", re.IGNORECASE)),
)

# ---- PG003 patterns ----

_PG_LOCK_RE = re.compile(r"\bpg_advisory_xact_lock\s*\(|\bFOR\s+(?:UPDATE|SHARE)\b", re.IGNORECASE)
_PG_LOCK_TIMEOUT_RE = re.compile(r"\bSET\s+LOCAL\s+lock_timeout\b", re.IGNORECASE)

# ---- PG004..PG010 patterns ----

_D1_JSON_PATCH_RE = re.compile(r"\bjson_patch\s*\(", re.IGNORECASE)
_PG_JSONB_CONCAT_RE = re.compile(r"\|\|", re.IGNORECASE)
_PG_RECURSIVE_JSON_PATCH_RE = re.compile(
    r"\bsv_compat\.json_patch\s*\(|\bWITH\s+RECURSIVE\b", re.IGNORECASE
)
_PG_RETURNING_RE = re.compile(r"\bRETURNING\b", re.IGNORECASE)
_PG_GREATEST_LEAST_RE = re.compile(r"\b(?:GREATEST|LEAST)\s*\(", re.IGNORECASE)
_PG_WHOLE_SEC_TRUNC_RE = re.compile(
    r"\bsv_compat\.sqlite_datetime\s*\("
    r"|\bto_char\s*\([^)]*HH24:MI:SS"
    r"|\bleft\s*\([^,]+,\s*19\s*\)"
    r"|\bsubstr(?:ing)?\s*\([^,]+,\s*1\s*,\s*19\s*\)"
    r"|\bdate_trunc\s*\(\s*'second'",
    re.IGNORECASE,
)

_LOCAL_ONLY_SQLITE_TABLES = frozenset({"_native_private_kv", "sqlite_temp_master"})
_RUNTIME_DDL_OR_PRAGMA_RE = re.compile(
    r"\bPRAGMA\s+[a-zA-Z_][a-zA-Z0-9_]*"
    r"|\bpragma_[a-zA-Z_][a-zA-Z0-9_]*"
    r"|\b(?:CREATE|ALTER)\s+(?:TEMP\s+|TEMPORARY\s+|UNIQUE\s+)?(?:TABLE|INDEX|TRIGGER|VIEW)\b",
    re.IGNORECASE,
)

# PG system catalog unique keys (so PG metadata queries like pg_trigger checks never false-positive)
_PG_SYSTEM_CATALOG_UNIQUE_KEYS: dict[str, list[tuple[str, ...]]] = {
    "pg_trigger": [("tgname",), ("oid",)],
    "pg_class": [("oid",), ("relname",)],
    "pg_index": [("indexrelid",)],
    "pg_namespace": [("oid",), ("nspname",)],
    "pg_proc": [("oid",)],
    "pg_tables": [("schemaname", "tablename")],
    "pg_indexes": [("schemaname", "indexname")],
    "pg_attribute": [("attrelid", "attnum"), ("attrelid", "attname")],
    "tables": [("table_schema", "table_name")],
    "columns": [("table_schema", "table_name", "column_name"), ("table_schema", "table_name", "ordinal_position")],
}

_SUPPORTED_DOMAINS = tuple(getattr(inv, "SUPPORTED_DOMAINS", ("core", "execution", "learning", "market", "ops", "paper", "research")))
_PG_NATIVE_DOMAIN_RE = re.compile(
    rf"\b(?:FROM|JOIN|INTO|UPDATE)\s+(?:{'|'.join(_SUPPORTED_DOMAINS)})\.(?:[a-z_][a-z0-9_]*|\$?\{{[^}}]+\}})",
    re.IGNORECASE,
)
_PG_NATIVE_EXTRA_RE = re.compile(
    r"\$\d+|\b(?:pg_catalog|information_schema|sv_compat)\.|"
    r"\bpg_advisory_xact_lock\s*\(|\bFOR\s+(?:UPDATE|SHARE)\b",
    re.IGNORECASE,
)


def is_pg_native_sql(sql: str) -> bool:
    """Superset of inventory_all_sql._is_pg_native_sql that also handles pg_catalog, sv_compat, FOR UPDATE/SHARE."""
    if inv._is_pg_native_sql(sql):
        return True
    if _PG_NATIVE_DOMAIN_RE.search(sql):
        return True
    if _PG_NATIVE_EXTRA_RE.search(sql):
        return True
    return False


# ---- Data classes ----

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
    statement_key: str | None = None

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["tables"] = list(self.tables)
        return d

    def stable_id(self) -> str:
        key_part = self.statement_key or f"{self.function}:{self.column or '-'}"
        return f"pg-rules-lint:{self.rule}:{self.file}:{key_part}"


@dataclass(frozen=True)
class CatalogDualSql:
    catalog: str
    statement_key: str
    case_key: str
    file: str
    function: str
    symbol: str
    domain: str
    direction: str
    d1_sql: str
    pg_sql: str
    is_fragment: bool = False
    is_system_meta: bool = False
    is_guard_abort: bool = False


# ---- Strict Per-Statement Exemption Registry ----

_WILDCARD_CHARS_RE = re.compile(r"[*?\[\]]")
_VALID_STMT_KEY_RE = re.compile(
    r"^(?:[a-z0-9_]+:[a-z0-9_]+:[a-zA-Z0-9_.:-]+|[a-z0-9_]+\.[a-z0-9_]+\.[a-zA-Z0-9_.-]+)$"
)


@dataclass(frozen=True)
class ExemptionEntry:
    index: int
    rule: str
    reason: str
    statement_key: str | None = None
    file: str | None = None
    sql_contains: str | None = None

    def key_repr(self) -> str:
        if self.statement_key:
            return f"{self.rule}@{self.statement_key}"
        return f"{self.rule}@{self.file}::{self.sql_contains}"


class ExemptionRegistry:
    """Strict fail-closed per-statement exemption registry with unused & broad-match tracking."""

    def __init__(self, entries: list[ExemptionEntry]) -> None:
        self.entries = list(entries)
        self.used_indices: set[int] = set()
        self.matched_stmts_by_index: dict[int, set[str]] = {}
        self._by_stmt_key: dict[tuple[str, str], ExemptionEntry] = {}
        self._by_file_rule: dict[tuple[str, str], list[ExemptionEntry]] = {}
        for e in self.entries:
            if e.statement_key:
                self._by_stmt_key[(e.rule, e.statement_key)] = e
            elif e.file and e.sql_contains:
                self._by_file_rule.setdefault((e.rule, e.file), []).append(e)

    def match(
        self,
        *,
        rule: str,
        statement_key: str | None = None,
        file: str | None = None,
        sql_text: str | None = None,
        extra_match_texts: Iterable[str] = (),
    ) -> ExemptionEntry | None:
        stmt_id = f"{file or ''}|{statement_key or inv._normalize_sql_whitespace(sql_text or '')}"
        if statement_key:
            hit = self._by_stmt_key.get((rule, statement_key))
            if hit is not None:
                self.used_indices.add(hit.index)
                self.matched_stmts_by_index.setdefault(hit.index, set()).add(stmt_id)
                return hit
        if file:
            candidates = self._by_file_rule.get((rule, file), ())
            if candidates:
                # Match ONLY against actual SQL text (NEVER function names or statement_key strings!)
                haystacks: list[str] = []
                if sql_text:
                    haystacks.append(sql_text)
                    haystacks.append(inv._normalize_sql_whitespace(sql_text))
                for t in extra_match_texts:
                    if t:
                        haystacks.append(t)
                        haystacks.append(inv._normalize_sql_whitespace(t))
                for entry in candidates:
                    needle = entry.sql_contains or ""
                    norm_needle = inv._normalize_sql_whitespace(needle)
                    if any((needle in h) or (norm_needle and norm_needle in h) for h in haystacks):
                        self.used_indices.add(entry.index)
                        self.matched_stmts_by_index.setdefault(entry.index, set()).add(stmt_id)
                        return entry
        return None

    def unused_entries(
        self,
        *,
        active_rules: set[str] | None = None,
        active_files: set[str] | None = None,
    ) -> list[ExemptionEntry]:
        out: list[ExemptionEntry] = []
        for e in self.entries:
            if e.index in self.used_indices:
                continue
            if active_rules is not None and e.rule not in active_rules:
                continue
            if active_files is not None and e.file is not None and e.file not in active_files:
                continue
            out.append(e)
        return out

    def broad_entries(self) -> list[tuple[ExemptionEntry, int]]:
        """Return any `(file, sql_contains)` entry that matched >= 2 distinct statements at runtime."""
        out: list[tuple[ExemptionEntry, int]] = []
        for e in self.entries:
            if e.statement_key is not None:
                continue
            matched = self.matched_stmts_by_index.get(e.index, set())
            if len(matched) >= 2:
                out.append((e, len(matched)))
        return out

    def __len__(self) -> int:
        return len(self.entries)


def _extract_file_sql_statements(repo_root: Path, rel_file: str) -> list[str]:
    """Extract all SQL statements (expanded, BOM-stripped) from `repo_root / rel_file` for exact-1 exemption validation."""
    fpath = repo_root / rel_file
    txt = fpath.read_text(encoding="utf-8-sig").lstrip("\ufeff")
    if fpath.suffix == ".sql":
        return [s.strip() for s in txt.split(";") if len(inv._normalize_sql_whitespace(s)) >= 12]
    extracted = (
        inv._extract_python_sql_literals(txt, rel_file)
        if fpath.suffix == ".py"
        else inv._extract_ts_sql_literals(txt, rel_file)
    )
    stmts: list[str] = []
    seen_norms: set[str] = set()
    for _fn_name, raw_sql in extracted:
        expanded = _expand_ts_const_fragments(txt, raw_sql) if fpath.suffix != ".py" else raw_sql
        norm = inv._normalize_sql_whitespace(expanded)
        if len(norm) < 12:
            continue
        stmts.append(expanded)
        seen_norms.add(norm)

    # Also collect standalone PG advisory lock / runtime DDL/PRAGMA string literals skipped by inv._looks_like_sql
    raw_lits: list[str] = []
    if fpath.suffix == ".py":
        try:
            tree = ast.parse(txt)
            for node in ast.walk(tree):
                if isinstance(node, ast.Constant) and isinstance(node.value, str) and len(node.value) >= 12:
                    raw_lits.append(node.value)
        except SyntaxError:
            pass
    else:
        for _s, _e, content in _extract_ts_string_spans(txt):
            if len(content) >= 12:
                raw_lits.append(content)
    for lit in raw_lits:
        norm_lit = inv._normalize_sql_whitespace(lit)
        if norm_lit in seen_norms:
            continue
        if re.search(r"\bSELECT\s+pg_advisory_xact_lock\s*\(", lit, re.IGNORECASE) or re.match(
            r"^(?:CREATE\s+(?:TEMP\s+|TEMPORARY\s+|UNIQUE\s+)?(?:TABLE|INDEX|TRIGGER|VIEW)\b"
            r"|ALTER\s+(?:TABLE|INDEX|TRIGGER|VIEW)\b"
            r"|PRAGMA\s+[a-zA-Z_][a-zA-Z0-9_]*"
            r"|SELECT\b[\s\S]*\bpragma_[a-zA-Z_][a-zA-Z0-9_]*)",
            norm_lit,
            re.IGNORECASE,
        ):
            stmts.append(lit)
            seen_norms.add(norm_lit)
    return stmts


def _resolve_file_inventory_sql_map(
    repo_root: Path,
    rel_file: str,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
) -> dict[str, str]:
    """Map exact `inventory_all_sql.py` `statement_key` -> real SQL text for `repo_root / rel_file`."""
    fpath = repo_root / rel_file
    if not fpath.is_file():
        return {}
    txt = fpath.read_text(encoding="utf-8-sig").lstrip("\ufeff")
    extracted = (
        inv._extract_python_sql_literals(txt, rel_file)
        if fpath.suffix == ".py"
        else inv._extract_ts_sql_literals(txt, rel_file)
    )
    occ_counter: Counter[tuple[str, str, str, str]] = Counter()
    sk_to_sql: dict[str, str] = {}
    for fn_name, raw_sql in extracted:
        if inv._is_pg_native_sql(raw_sql):
            continue
        norm_sql = inv._normalize_sql_whitespace(raw_sql)
        if len(norm_sql) < 12:
            continue
        direction, verb = inv._determine_direction_and_verb(norm_sql)
        domain, _doms, _tables, _dyn = inv._extract_tables_and_domains(
            rel_file, norm_sql, tables_by_domain, domains_by_table
        )
        if domain == "non_domain_allowlisted":
            continue
        sig_base = (rel_file, fn_name, direction, norm_sql)
        occ_idx = occ_counter[sig_base]
        occ_counter[sig_base] += 1
        digest = hashlib.sha256(
            f"{rel_file}|{fn_name}|{direction}|{verb}|{norm_sql}|{occ_idx}".encode("utf-8")
        ).hexdigest()[:16]
        stmt_key = f"{domain}:{direction}:{digest}"
        if stmt_key not in sk_to_sql:
            expanded = _expand_ts_const_fragments(txt, raw_sql) if fpath.suffix != ".py" else raw_sql
            sk_to_sql[stmt_key] = expanded
    return sk_to_sql


def load_exemptions(path: Path | None = None, *, repo_root: Path | None = None) -> ExemptionRegistry:
    """Load per-statement exemptions fail-closed.

    Rejects:
      - Wildcards (`*`, `?`, `[`, `]`) and whole-file exemptions
      - Short/empty `reason` (< 20 chars)
      - Duplicate keys
      - Non-existent `file` (when `repo_root` is provided)
      - `(file, sql_contains)` that matches 0 or >= 2 SQL statements in `file`
        (prevents broad substrings like `"SELECT"` / `"ORDER BY"` and function-name matches!)
    """
    target = path or DEFAULT_EXEMPT_PATH
    if not target.exists():
        return ExemptionRegistry([])
    doc = json.loads(target.read_text(encoding="utf-8-sig"))
    if doc.get("schema_version") != EXEMPT_SCHEMA_VERSION:
        raise ValueError(f"Unexpected exemption schema_version: {doc.get('schema_version')!r}")
    entries: list[ExemptionEntry] = []
    seen_keys: set[tuple[str, str, str]] = set()
    file_stmts_cache: dict[str, list[str]] = {}
    for idx, raw in enumerate(doc.get("exemptions") or []):
        if not isinstance(raw, dict):
            raise ValueError(f"Exemption #{idx} must be an object: {raw!r}")
        rule = str(raw.get("rule") or "").strip()
        sk = str(raw.get("statement_key") or "").strip() or None
        file_path = str(raw.get("file") or "").strip() or None
        sql_contains = str(raw.get("sql_contains") or "").strip() or None
        reason = str(raw.get("reason") or "").strip()

        if rule not in ALL_RULE_IDS:
            raise ValueError(f"Exemption #{idx} invalid rule {rule!r} (allowed: {ALL_RULE_IDS})")
        if len(reason) < EXEMPT_MIN_REASON_LEN:
            raise ValueError(
                f"Exemption #{idx} `reason` must be >= {EXEMPT_MIN_REASON_LEN} characters "
                f"(got {len(reason)}): {reason!r}"
            )

        if sk is not None:
            if _WILDCARD_CHARS_RE.search(sk) or not _VALID_STMT_KEY_RE.match(sk):
                raise ValueError(
                    f"Exemption #{idx} invalid `statement_key` (wildcards/whole-file forbidden; "
                    f"must be exact `<domain>:<dir>:<id>`): {sk!r}"
                )
            dedup_key = (rule, "sk", sk)
        elif file_path is not None:
            if _WILDCARD_CHARS_RE.search(file_path) or file_path.endswith("/"):
                raise ValueError(
                    f"Exemption #{idx} invalid `file` (wildcards/directories forbidden): {file_path!r}"
                )
            if not sql_contains or len(sql_contains) < 6 or "*" in sql_contains:
                raise ValueError(
                    f"Exemption #{idx} whole-file exemption forbidden: must provide concrete "
                    f"`sql_contains` (>= 6 chars, no wildcards) alongside `file`: {raw!r}"
                )
            if repo_root is not None:
                abs_file = repo_root / file_path
                if not abs_file.is_file():
                    raise ValueError(
                        f"Exemption #{idx} references non-existent file `{file_path}` under {repo_root}"
                    )
                if file_path not in file_stmts_cache:
                    file_stmts_cache[file_path] = _extract_file_sql_statements(repo_root, file_path)
                norm_needle = inv._normalize_sql_whitespace(sql_contains)
                match_count = sum(
                    1
                    for s in file_stmts_cache[file_path]
                    if (sql_contains in s) or (norm_needle and norm_needle in inv._normalize_sql_whitespace(s))
                )
                if match_count != 1:
                    raise ValueError(
                        f"Exemption #{idx} `(file={file_path!r}, sql_contains={sql_contains!r})` matched "
                        f"{match_count} SQL statement(s); MUST match EXACTLY 1 SQL statement "
                        "(function names and broad substrings like SELECT/ORDER BY are forbidden)."
                    )
            dedup_key = (rule, file_path, sql_contains)
        else:
            raise ValueError(
                f"Exemption #{idx} must specify either exact `statement_key` or (`file` + `sql_contains`): {raw!r}"
            )

        if dedup_key in seen_keys:
            raise ValueError(f"Exemption #{idx} duplicate exemption key: {dedup_key!r}")
        seen_keys.add(dedup_key)

        entries.append(
            ExemptionEntry(
                index=idx,
                rule=rule,
                reason=reason,
                statement_key=sk,
                file=file_path,
                sql_contains=sql_contains,
            )
        )
    return ExemptionRegistry(entries)


# ---- Parenthesis-balanced SQL lexer/parser helpers ----

def _strip_sql_comments(sql: str) -> str:
    return _LINE_COMMENT_RE.sub(" ", _BLOCK_COMMENT_RE.sub(" ", sql))


def _mask_sql_for_parse(sql: str) -> str:
    """Replace SQL comments and single-quoted string contents with spaces, preserving exact length & quotes."""
    chars = list(sql)
    n = len(chars)
    i = 0
    while i < n:
        ch = chars[i]
        # Line comment -- ...
        if ch == "-" and i + 1 < n and chars[i + 1] == "-":
            while i < n and chars[i] != "\n":
                chars[i] = " "
                i += 1
            continue
        # Block comment /* ... */
        if ch == "/" and i + 1 < n and chars[i + 1] == "*":
            chars[i] = " "
            chars[i + 1] = " "
            i += 2
            while i < n:
                if chars[i] == "*" and i + 1 < n and chars[i + 1] == "/":
                    chars[i] = " "
                    chars[i + 1] = " "
                    i += 2
                    break
                if chars[i] != "\n":
                    chars[i] = " "
                i += 1
            continue
        # Single-quoted string literal '...' (keep outer quotes, blank interior)
        if ch == "'":
            i += 1
            while i < n:
                if chars[i] == "'":
                    if i + 1 < n and chars[i + 1] == "'":
                        chars[i] = " "
                        chars[i + 1] = " "
                        i += 2
                        continue
                    i += 1
                    break
                if chars[i] != "\n":
                    chars[i] = " "
                i += 1
            continue
        i += 1
    return "".join(chars)


def _find_matching_paren(masked: str, open_idx: int) -> int:
    """Return index of matching ')' for masked[open_idx] == '(', or -1."""
    if open_idx < 0 or open_idx >= len(masked) or masked[open_idx] != "(":
        return -1
    depth = 0
    for i in range(open_idx, len(masked)):
        c = masked[i]
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                return i
    return -1


def _split_top_level_csv(raw_text: str, masked_text: str | None = None) -> list[str]:
    """Split SQL expression list by top-level commas (paren depth 0, CASE..END depth 0)."""
    m = masked_text if masked_text is not None else _mask_sql_for_parse(raw_text)
    parts: list[str] = []
    depth = 0
    case_depth = 0
    start = 0
    i = 0
    n = len(m)
    while i < n:
        ch = m[i]
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0 and (ch.isalpha() or ch == "_"):
            j = i
            while j < n and (m[j].isalnum() or m[j] == "_"):
                j += 1
            word = m[i:j].upper()
            if word == "CASE":
                case_depth += 1
            elif word == "END" and case_depth > 0:
                case_depth -= 1
            i = j
            continue
        if ch == "," and depth == 0 and case_depth == 0:
            part = raw_text[start:i].strip()
            if part:
                parts.append(part)
            start = i + 1
        i += 1
    tail = raw_text[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def _iter_function_calls(
    sql: str,
    fn_pattern: re.Pattern[str],
) -> list[tuple[str, int, int, int, list[str]]]:
    """Find balanced function calls matching `fn_pattern` (which must end just before or at `(`).

    Returns list of `(fn_name, match_start, open_paren, close_paren, top_level_args)`.
    """
    masked = _mask_sql_for_parse(sql)
    results: list[tuple[str, int, int, int, list[str]]] = []
    for m in fn_pattern.finditer(masked):
        open_idx = masked.find("(", m.start())
        if open_idx < 0 or open_idx > m.end() + 2:
            continue
        close_idx = _find_matching_paren(masked, open_idx)
        if close_idx < 0:
            continue
        inner_raw = sql[open_idx + 1 : close_idx]
        inner_masked = masked[open_idx + 1 : close_idx]
        args = _split_top_level_csv(inner_raw, inner_masked)
        results.append((m.group(1), m.start(), open_idx, close_idx, args))
    return results


# ---- Schema unique-key loader (worker/domain-schemas/*.sql) ----

_SCHEMA_CACHE: dict[Path, dict[str, list[tuple[str, ...]]]] = {}
_NOT_NULL_CACHE: dict[Path, dict[str, set[str]]] = {}


def load_schema_not_null_cols(repo_root: Path) -> dict[str, set[str]]:
    """Load `{table_name_lower: {not_null_col_lower, ...}}` from `worker/domain-schemas/*.sql`."""
    resolved = repo_root.resolve()
    if resolved not in _NOT_NULL_CACHE:
        load_schema_unique_keys(resolved)
    return _NOT_NULL_CACHE.get(resolved, {})


def load_schema_unique_keys(repo_root: Path) -> dict[str, list[tuple[str, ...]]]:
    """Load real PKs, UNIQUE constraints, non-partial UNIQUE indexes, legacy_rowid, and NOT NULL cols from worker/domain-schemas/*.sql."""
    resolved = repo_root.resolve()
    cached = _SCHEMA_CACHE.get(resolved)
    if cached is not None:
        return cached
    out: dict[str, list[tuple[str, ...]]] = dict(_PG_SYSTEM_CATALOG_UNIQUE_KEYS)
    nn_out: dict[str, set[str]] = {}
    schemas_dir = resolved / "worker" / "domain-schemas"
    if not schemas_dir.is_dir():
        _SCHEMA_CACHE[resolved] = out
        _NOT_NULL_CACHE[resolved] = nn_out
        return out
    for sql_path in sorted(schemas_dir.glob("*.sql")):
        sql_text = sql_path.read_text(encoding="utf-8-sig")
        conn = sqlite3.connect(":memory:")
        try:
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.executescript(sql_text)
            rows = conn.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
            idx_sql_map = {
                r[0]: (r[1] or "")
                for r in conn.execute("SELECT name, sql FROM sqlite_master WHERE type='index'").fetchall()
            }
            for tname, tsql in rows:
                tkey = tname.lower()
                keys: list[tuple[str, ...]] = []
                cols_info = conn.execute(f'PRAGMA table_info("{tname}")').fetchall()
                nn_cols: set[str] = set()
                for r in cols_info:
                    # r = (cid, name, type, notnull, dflt_value, pk)
                    if r[3] or r[5] > 0:
                        nn_cols.add(r[1].lower())
                nn_out[tkey] = nn_cols
                pk_pairs = sorted(
                    [(r[5], r[1].lower(), (r[2] or "").upper()) for r in cols_info if r[5] > 0],
                    key=lambda x: x[0],
                )
                pk_cols = tuple(c for _, c, _ in pk_pairs)
                if pk_cols:
                    keys.append(pk_cols)
                without_rowid = bool(re.search(r"\bWITHOUT\s+ROWID\b", tsql or "", re.I))
                has_int_pk_alias = len(pk_pairs) == 1 and pk_pairs[0][2] == "INTEGER"
                if not without_rowid and not has_int_pk_alias:
                    keys.append(("legacy_rowid",))
                    nn_cols.add("legacy_rowid")
                for idx_row in conn.execute(f'PRAGMA index_list("{tname}")').fetchall():
                    idx_name, is_unique, _origin, is_partial = idx_row[1], idx_row[2], idx_row[3], idx_row[4]
                    if not is_unique or is_partial:
                        continue
                    isql = idx_sql_map.get(idx_name, "")
                    if re.search(r"\)\s*WHERE\b", isql, re.I):
                        continue
                    icols = conn.execute(f'PRAGMA index_info("{idx_name}")').fetchall()
                    if icols and all(r[2] is not None and r[1] >= 0 for r in icols):
                        ucols = tuple(r[2].lower() for r in sorted(icols, key=lambda x: x[0]))
                        if ucols not in keys:
                            keys.append(ucols)
                out[tkey] = keys
        finally:
            conn.close()
    _SCHEMA_CACHE[resolved] = out
    _NOT_NULL_CACHE[resolved] = nn_out
    return out


# ---- PG001 JSON column parse counter ----

def _normalize_col(raw: str) -> str | None:
    col = raw.split(".")[-1].strip().strip('"').strip("`").lower()
    if not col or col in _NON_COLUMN_KEYWORDS or col.isdigit():
        return None
    return col


def count_json_column_parses(sql: str) -> dict[str, int]:
    """Return `{column_name: parse_count}` for all JSON text-column parses in `sql`."""
    cleaned = _strip_sql_comments(sql)
    counts: dict[str, int] = {}

    for m in _SQLITE_ARROW_RE.finditer(cleaned):
        col = _normalize_col(m.group(1))
        if col:
            counts[col] = counts.get(col, 0) + 1

    no_strings = _SINGLE_QUOTED_RE.sub("''", cleaned)

    for m in _SQLITE_JSON_FN_RE.finditer(no_strings):
        col = _normalize_col(m.group(1))
        if col:
            counts[col] = counts.get(col, 0) + 1

    for m in _PG_JSON_CAST_RE.finditer(no_strings):
        raw = m.group(1) or m.group(2) or m.group(3)
        if not raw:
            continue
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
        return consts.get(match.group(1), match.group(0))

    expanded = raw_sql
    for _ in range(3):
        nxt = _TS_INTERP_IDENT_RE.sub(_sub, expanded)
        if nxt == expanded:
            break
        expanded = nxt
    return expanded


# ---- PG005 Automatic caller `last_row_id` / `lastrowid` inspection ----

_LAST_ROW_ID_RE = re.compile(r"\blast_row_id\b|\blastrowid\b")
_INSERT_TABLE_RE = re.compile(
    r"\bINSERT\s+(?:OR\s+(?:IGNORE|REPLACE|ABORT|FAIL|ROLLBACK)\s+)?INTO\s+"
    r"(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?([a-zA-Z_][a-zA-Z0-9_]*)",
    re.IGNORECASE,
)


def _strip_ts_comments_and_strings_preserve_len(txt: str) -> str:
    """Blank out TS comments so brace scanning doesn't get fooled by `{` or `}` in comments/strings."""
    chars = list(txt)
    n = len(chars)
    i = 0
    while i < n:
        c = chars[i]
        if c == "/" and i + 1 < n and chars[i + 1] == "/":
            while i < n and chars[i] != "\n":
                chars[i] = " "
                i += 1
            continue
        if c == "/" and i + 1 < n and chars[i + 1] == "*":
            chars[i] = " "
            chars[i + 1] = " "
            i += 2
            while i < n:
                if chars[i] == "*" and i + 1 < n and chars[i + 1] == "/":
                    chars[i] = " "
                    chars[i + 1] = " "
                    i += 2
                    break
                if chars[i] != "\n":
                    chars[i] = " "
                i += 1
            continue
        if c in ("'", '"', "`"):
            q = c
            i += 1
            while i < n:
                if chars[i] == "\\" and i + 1 < n:
                    chars[i] = " "
                    chars[i + 1] = " "
                    i += 2
                    continue
                if chars[i] == q:
                    i += 1
                    break
                if chars[i] != "\n":
                    chars[i] = " "
                i += 1
            continue
        i += 1
    return "".join(chars)


def _find_ts_enclosing_function_span(txt: str, masked: str, pos: int) -> tuple[int, int] | None:
    """Find the (start, end) of the innermost enclosing TS function/handler `{ ... }` around `pos`."""
    # Walk backward tracking brace balance to find enclosing `{` blocks
    candidates: list[tuple[int, int]] = []
    depth = 0
    i = pos - 1
    while i >= 0:
        c = masked[i]
        if c == "}":
            depth += 1
        elif c == "{":
            if depth == 0:
                # Find matching closing `}` forward from i
                fdepth = 0
                end = -1
                for j in range(i, len(masked)):
                    if masked[j] == "{":
                        fdepth += 1
                    elif masked[j] == "}":
                        fdepth -= 1
                        if fdepth == 0:
                            end = j + 1
                            break
                if end > pos:
                    # Check whether this `{` opens a function / arrow / method body (vs `if`/`try`/`for`)
                    prefix = masked[max(0, i - 160) : i].rstrip()
                    if (
                        prefix.endswith("=>")
                        or re.search(r"\bfunction\b[^{};]*\)\s*(?::[^{};]+)?$", prefix)
                        or re.search(r"\)\s*(?::[^{};]+)?$", prefix)
                        and not re.search(r"\b(?:if|for|while|switch|catch)\s*\([^)]*\)\s*$", prefix)
                    ):
                        return (i, end)
                    candidates.append((i, end))
            else:
                depth -= 1
        i -= 1
    return candidates[0] if candidates else None


def _extract_ts_string_spans(txt: str) -> list[tuple[int, int, str]]:
    """Extract (start, end, unescaped_content) for TS single/double/template string literals."""
    spans: list[tuple[int, int, str]] = []
    n = len(txt)
    i = 0
    while i < n:
        c = txt[i]
        if c == "/" and i + 1 < n and txt[i + 1] == "/":
            nl = txt.find("\n", i)
            i = n if nl < 0 else nl + 1
            continue
        if c == "/" and i + 1 < n and txt[i + 1] == "*":
            end = txt.find("*/", i + 2)
            i = n if end < 0 else end + 2
            continue
        if c in ("'", '"', "`"):
            q = c
            start = i
            j = i + 1
            buf: list[str] = []
            while j < n:
                ch = txt[j]
                if ch == "\\" and j + 1 < n:
                    nxt = txt[j + 1]
                    buf.append("\n" if nxt == "n" else nxt)
                    j += 2
                    continue
                if ch == q:
                    spans.append((start, j + 1, "".join(buf)))
                    j += 1
                    break
                buf.append(ch)
                j += 1
            i = j
            continue
        i += 1
    return spans


def _normalize_sql_for_match(sql: str) -> str:
    s = _strip_sql_comments(sql)
    s = re.sub(r"\s+", " ", s).strip().lower()
    s = re.sub(r"\s*([(),=])\s*", r"\1", s)
    return s


def detect_caller_uses_last_row_id(
    repo_root: Path,
    rel_path: str,
    d1_sql: str,
    function_hint: str = "",
) -> bool:
    """Inspect enclosing TS/Python function in `repo_root/rel_path` for `last_row_id`/`lastrowid` usage."""
    if not re.match(r"^\s*(?:WITH\b[\s\S]*?)?\bINSERT\b", _strip_sql_comments(d1_sql).strip(), re.IGNORECASE):
        return False
    fpath = repo_root / rel_path
    if not fpath.is_file():
        return False
    txt = fpath.read_text(encoding="utf-8-sig").lstrip("\ufeff")
    if not _LAST_ROW_ID_RE.search(txt):
        return False

    norm_d1 = _normalize_sql_for_match(d1_sql)
    tbl_m = _INSERT_TABLE_RE.search(d1_sql)
    target_tbl = tbl_m.group(1).lower() if tbl_m else ""

    if fpath.suffix == ".py":
        try:
            tree = ast.parse(txt)
        except SyntaxError:
            return False
        lines = txt.splitlines()
        matched_funcs: list[ast.AST] = []
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                seg = "\n".join(lines[node.lineno - 1 : getattr(node, "end_lineno", node.lineno)])
                norm_seg = _normalize_sql_for_match(seg)
                if norm_d1[:48] in norm_seg or (
                    target_tbl
                    and f"into {target_tbl}" in norm_seg
                    and (not function_hint or node.name == function_hint)
                ):
                    matched_funcs.append(node)
        for fn in matched_funcs:
            seg = "\n".join(lines[fn.lineno - 1 : getattr(fn, "end_lineno", fn.lineno)])
            # Check AST attribute `.lastrowid` or identifier `last_row_id`
            for sub in ast.walk(fn):
                if isinstance(sub, ast.Attribute) and sub.attr in ("lastrowid", "last_row_id"):
                    return True
                if isinstance(sub, ast.Constant) and isinstance(sub.value, str) and sub.value in ("lastrowid", "last_row_id"):
                    return True
            if _LAST_ROW_ID_RE.search(seg):
                return True
        return False

    # TypeScript / JS inspection
    masked = _strip_ts_comments_and_strings_preserve_len(txt)
    spans = _extract_ts_string_spans(txt)
    matched_positions: list[int] = []
    for start, end, content in spans:
        if is_pg_native_sql(content):
            continue
        norm_c = _normalize_sql_for_match(_expand_ts_const_fragments(txt, content))
        if not norm_c:
            continue
        if norm_c == norm_d1 or (len(norm_d1) >= 24 and norm_d1 in norm_c) or (len(norm_c) >= 24 and norm_c in norm_d1):
            matched_positions.append(start)
        elif target_tbl and f"into {target_tbl}" in norm_c and norm_d1[:28] in norm_c:
            matched_positions.append(start)

    for pos in matched_positions:
        span = _find_ts_enclosing_function_span(txt, masked, pos)
        if span is None:
            # Might be a module-level const SQL string; check if assigned to a const NAME and find callers of NAME
            prefix = txt[max(0, pos - 120) : pos]
            cm = re.search(r"\bconst\s+([A-Za-z_][A-Za-z0-9_]*)\s*(?::[^=]+)?=\s*$", prefix)
            if cm:
                cname = cm.group(1)
                for um in re.finditer(rf"\b{re.escape(cname)}\b", masked):
                    if um.start() <= pos:
                        continue
                    uspan = _find_ts_enclosing_function_span(txt, masked, um.start())
                    if uspan is not None:
                        after = masked[um.start() : uspan[1]]
                        if _LAST_ROW_ID_RE.search(after):
                            return True
            continue
        fn_start, fn_end = span
        # Inspect from the INSERT position to the end of the enclosing function/handler,
        # stopping if another `.prepare(` occurs only when a separate variable captures it.
        after_masked = masked[pos:fn_end]
        if not _LAST_ROW_ID_RE.search(after_masked):
            continue
        # Check if the INSERT is assigned to a variable (`const res = await ...prepare(...)`)
        stmt_line_start = txt.rfind("\n", fn_start, pos)
        stmt_prefix = txt[max(fn_start, stmt_line_start - 120) : pos]
        var_m = re.search(r"\b(?:const|let|var)\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(?:await\s+)?[^;]*\.prepare\s*\($", stmt_prefix, re.DOTALL)
        if var_m:
            vname = var_m.group(1)
            if re.search(rf"\b{re.escape(vname)}\b(?:\?\.|\.)(?:meta(?:\?\.|\.))?(?:last_row_id|lastrowid)\b", after_masked):
                return True
            # Also handle destructured or direct helper returning result
            next_prep = after_masked.find(".prepare(")
            window = after_masked[:next_prep] if next_prep > 0 else after_masked
            if _LAST_ROW_ID_RE.search(window):
                return True
        else:
            next_prep = after_masked.find(".prepare(")
            window = after_masked[:next_prep] if next_prep > 0 else after_masked
            if _LAST_ROW_ID_RE.search(window):
                return True

    return False


# ---- PG006 Parenthesis-balanced Schema-Backed ORDER BY Analyzer ----

_SQL_TOP_CLAUSE_KEYWORDS = frozenset(
    {"SELECT", "FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT"}
)
_WINDOW_ORDER_SENSITIVE_FNS = frozenset(
    {"ROW_NUMBER", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE", "LAG", "LEAD"}
)
_AGG_FN_RE = re.compile(r"\b(?:COUNT|SUM|AVG|MIN|MAX|BOOL_AND|BOOL_OR|STRING_AGG|ARRAY_AGG|JSONB?_AGG)\s*\(", re.IGNORECASE)


def _iter_top_level_keywords(masked: str) -> list[tuple[str, int, int]]:
    """Yield (UPPER_KEYWORD, start, end) at paren depth 0 in `masked`."""
    out: list[tuple[str, int, int]] = []
    depth = 0
    i = 0
    n = len(masked)
    while i < n:
        ch = masked[i]
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0 and (ch.isalpha() or ch == "_"):
            j = i
            while j < n and (masked[j].isalnum() or masked[j] == "_"):
                j += 1
            out.append((masked[i:j].upper(), i, j))
            i = j
            continue
        i += 1
    return out


_EXPR_SKIP_KEYWORDS = frozenset(
    {
        "asc",
        "desc",
        "nulls",
        "first",
        "last",
        "case",
        "when",
        "then",
        "else",
        "end",
        "and",
        "or",
        "not",
        "is",
        "in",
        "null",
        "true",
        "false",
        "as",
        "cast",
        "collate",
        "using",
        "between",
        "like",
        "ilike",
        "similar",
        "to",
        "escape",
        "from",
        "for",
        "at",
        "time",
        "zone",
        "interval",
        "distinct",
        "all",
        "any",
        "some",
        "exists",
        "over",
        "partition",
        "by",
        "order",
        "rows",
        "range",
        "groups",
        "unbounded",
        "preceding",
        "following",
        "current",
        "row",
        "text",
        "int",
        "integer",
        "bigint",
        "numeric",
        "double",
        "precision",
        "real",
        "float",
        "float8",
        "boolean",
        "bool",
        "varchar",
        "timestamptz",
        "json",
        "jsonb",
    }
)


def _extract_col_refs_from_expr(expr: str) -> set[str]:
    """Extract candidate column references (both `col` and `alias.col`) from an ORDER BY / PARTITION BY expression."""
    masked = _mask_sql_for_parse(expr)
    # Remove trailing ASC/DESC/NULLS FIRST/LAST
    cleaned = re.sub(r"\b(?:ASC|DESC|NULLS\s+FIRST|NULLS\s+LAST)\b", " ", masked, flags=re.IGNORECASE)
    # Remove type casts `::type` (single or `double precision`)
    cleaned = re.sub(r"::\s*(?:double\s+precision|[a-zA-Z_][a-zA-Z0-9_]*)", " ", cleaned, flags=re.IGNORECASE)
    # Remove function names (identifiers immediately followed by `(`)
    cleaned = re.sub(r"\b(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?[a-zA-Z_][a-zA-Z0-9_]*\s*\(", "(", cleaned)
    cols: set[str] = set()
    for m in re.finditer(r'(?:"([^"]+)"|([a-zA-Z_][a-zA-Z0-9_]*(?:\.[a-zA-Z_][a-zA-Z0-9_]*)?))', cleaned):
        raw = m.group(1) or m.group(2)
        if not raw:
            continue
        low = raw.lower()
        base = low.split(".")[-1]
        if base in _EXPR_SKIP_KEYWORDS or base.isdigit():
            continue
        cols.add(base)
        if "." in low:
            cols.add(low)
    return cols


def _parse_order_by_expr_list(clause_raw: str) -> tuple[list[str], set[str]]:
    """Return (display_items, set_of_referenced_column_names) for an ORDER BY clause."""
    items = _split_top_level_csv(clause_raw)
    cols: set[str] = set()
    display: list[str] = []
    for item in items:
        display.append(re.sub(r"\s+", " ", item).strip())
        cols.update(_extract_col_refs_from_expr(item))
    return display, cols


def _extract_where_equality_cols(where_raw: str) -> tuple[set[str], dict[str, set[str]]]:
    """Extract columns fixed to a single value by top-level AND-ed `col = <const/$N>` predicates.

    Returns `(all_eq_cols, alias_to_eq_cols)`.
    Ignores OR-disjunctions, `IN (...)`, `<>`, `<`, `>`, etc.
    """
    if not where_raw.strip():
        return set(), {}
    masked = _mask_sql_for_parse(where_raw)
    # Split by top-level AND; if any top-level OR exists, skip the whole OR clause conservatively
    kws = _iter_top_level_keywords(masked)
    if any(k == "OR" for k, _, _ in kws):
        return set(), {}
    # Split on top-level AND
    and_bounds = [0]
    for k, s, e in kws:
        if k == "AND":
            and_bounds.append(s)
            and_bounds.append(e)
    and_bounds.append(len(where_raw))

    eq_cols: set[str] = set()
    by_alias: dict[str, set[str]] = {}
    eq_re = re.compile(
        r"^\s*(?:([a-zA-Z_][a-zA-Z0-9_]*)\.)?([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*"
        r"(?:(?:\$\d+|\?|'[^']*'|\"[^\"]*\"|-?\d+(?:\.\d+)?|TRUE|FALSE)(?:\s*::\s*(?:double\s+precision|[a-zA-Z_][a-zA-Z0-9_]*))*|\(\s*SELECT\b[\s\S]*\))\s*$",
        re.IGNORECASE,
    )
    eq_rev_re = re.compile(
        r"^\s*(?:\$\d+|\?|'[^']*'|\"[^\"]*\"|-?\d+(?:\.\d+)?|TRUE|FALSE)(?:\s*::\s*(?:double\s+precision|[a-zA-Z_][a-zA-Z0-9_]*))*\s*=\s*"
        r"(?:([a-zA-Z_][a-zA-Z0-9_]*)\.)?([a-zA-Z_][a-zA-Z0-9_]*)\s*$",
        re.IGNORECASE,
    )
    in1_re = re.compile(
        r"^\s*(?:([a-zA-Z_][a-zA-Z0-9_]*)\.)?([a-zA-Z_][a-zA-Z0-9_]*)\s+IN\s*\(\s*"
        r"(?:\$\d+|\?|'[^']*'|-?\d+(?:\.\d+)?)(?:\s*::\s*[a-zA-Z_][a-zA-Z0-9_]*)?\s*\)\s*$",
        re.IGNORECASE,
    )

    for idx in range(0, len(and_bounds), 2):
        pred = where_raw[and_bounds[idx] : and_bounds[idx + 1]].strip()
        # Strip outer parens if balanced
        while pred.startswith("(") and pred.endswith(")") and _find_matching_paren(_mask_sql_for_parse(pred), 0) == len(pred) - 1:
            pred = pred[1:-1].strip()
        m = eq_re.match(pred) or eq_rev_re.match(pred) or in1_re.match(pred)
        if not m:
            continue
        alias = (m.group(1) or "").lower()
        col = m.group(2).lower()
        if col in _EXPR_SKIP_KEYWORDS:
            continue
        eq_cols.add(col)
        if alias:
            eq_cols.add(f"{alias}.{col}")
            by_alias.setdefault(alias, set()).add(col)
    return eq_cols, by_alias


def _extract_select_aliases(select_list_raw: str) -> tuple[dict[str, str], list[str], bool]:
    """Parse SELECT projection list.

    Returns `(alias_to_source_col, projected_names, is_pure_constant_or_agg)`.
    """
    raw = select_list_raw.strip()
    raw = re.sub(r"^SELECT\s+", "", raw, flags=re.IGNORECASE)
    # Strip DISTINCT ON (...) or DISTINCT / ALL
    m_do = re.match(r"^DISTINCT\s+ON\s*\(", raw, re.IGNORECASE)
    if m_do:
        open_i = raw.find("(")
        close_i = _find_matching_paren(_mask_sql_for_parse(raw), open_i)
        if close_i > 0:
            raw = raw[close_i + 1 :].strip()
    else:
        raw = re.sub(r"^(?:DISTINCT|ALL)\s+", "", raw, flags=re.IGNORECASE)

    items = _split_top_level_csv(raw)
    alias_to_src: dict[str, str] = {}
    projected: list[str] = []
    all_const = bool(items)
    for item in items:
        s = item.strip()
        if s == "*" or s.endswith(".*"):
            all_const = False
            continue
        # Check pure constant (e.g. `SELECT 1`, `SELECT 1::bigint AS "1"`, `SELECT TRUE`, `SELECT 'ok'`)
        if not re.fullmatch(
            r"(?:1|0|TRUE|FALSE|'[^']*'|\d+)(?:\s*::\s*(?:double\s+precision|[a-zA-Z_][a-zA-Z0-9_]*))*"
            r'(?:\s+AS\s+(?:"[^"]+"|[a-zA-Z_][a-zA-Z0-9_]*))?',
            s,
            re.IGNORECASE,
        ):
            all_const = False
        m_as = re.search(r'\bAS\s+(?:"([^"]+)"|([a-zA-Z_][a-zA-Z0-9_]*))\s*$', s, re.IGNORECASE)
        if m_as:
            alias = (m_as.group(1) or m_as.group(2)).lower()
            expr = s[: m_as.start()].strip()
            projected.append(alias)
            # Direct column ref `t.col` or `"col"`
            m_col = re.fullmatch(r'(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?(?:"([^"]+)"|([a-zA-Z_][a-zA-Z0-9_]*))', expr)
            if m_col:
                alias_to_src[alias] = (m_col.group(1) or m_col.group(2)).lower()
            else:
                # Single-column expression like `substr(date, 1, 10) AS trading_date`
                refs = [r for r in _extract_col_refs_from_expr(expr) if "." not in r]
                if len(refs) == 1:
                    alias_to_src[alias] = refs[0]
        else:
            m_col = re.fullmatch(r'(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?(?:"([^"]+)"|([a-zA-Z_][a-zA-Z0-9_]*))', s)
            if m_col:
                projected.append((m_col.group(1) or m_col.group(2)).lower())
            else:
                m_imp = re.search(r"\)\s+([a-zA-Z_][a-zA-Z0-9_]*)\s*$", s)
                if m_imp and m_imp.group(1).lower() not in _EXPR_SKIP_KEYWORDS:
                    projected.append(m_imp.group(1).lower())
    return alias_to_src, projected, all_const


def _extract_from_tables(
    from_raw: str,
    schema_unique_keys: dict[str, list[tuple[str, ...]]],
    cte_unique_keys: dict[str, list[tuple[str, ...]]],
    cte_rn_partitions: dict[str, dict[str, tuple[str, ...]]],
    where_part: str = "",
) -> tuple[list[tuple[str, str | None, list[tuple[str, ...]]]], list[tuple[str, str, set[str]]], set[tuple[str, str]]]:
    """Extract tables/CTEs/derived-subqueries referenced in a FROM/JOIN clause.

    Returns:
      - tables: list of `(table_name, alias_or_none, unique_keys)`
      - join_eqs: list of `(table_name, alias_or_table, equated_columns_in_ON)`
      - anti_joins: set of `(table_name, alias_or_table)` that are LEFT JOIN ... WHERE alias.col IS NULL
    """
    masked = _mask_sql_for_parse(from_raw)
    tables: list[tuple[str, str | None, list[tuple[str, ...]]]] = []
    join_eqs: list[tuple[str, str, set[str]]] = []
    anti_joins: set[tuple[str, str]] = set()

    reserved_after_tbl = frozenset(
        {"ON", "USING", "WHERE", "GROUP", "ORDER", "LIMIT", "OFFSET", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "JOIN", "UNION", "INTERSECT", "EXCEPT", "HAVING", "WINDOW", "SET", "VALUES", "AS", "FOR", "FETCH"}
    )

    # Build top-level masked string where parenthesized subqueries are collapsed to `(...)`
    # while keeping exact positions via spaces
    depth = 0
    top_chars = list(masked)
    paren_spans: dict[int, int] = {}
    for idx, ch in enumerate(masked):
        if ch == "(":
            if depth == 0:
                ci = _find_matching_paren(masked, idx)
                if ci > idx:
                    paren_spans[idx] = ci
            depth += 1
            if depth > 1:
                top_chars[idx] = " "
        elif ch == ")":
            depth = max(0, depth - 1)
            if depth > 0:
                top_chars[idx] = " "
        elif depth > 0:
            top_chars[idx] = " "
    top_only = "".join(top_chars)

    # Match both `FROM/JOIN [schema.]"table" [AS alias]` AND `FROM/JOIN ( ... ) [AS alias]`
    pattern = re.compile(
        r"\b(?P<kw>(?:LEFT\s+(?:OUTER\s+)?)?JOIN|FROM)\s+"
        r"(?:"
        r"\(\s*\)\s*(?:AS\s+)?(?P<sub_alias>[a-zA-Z_][a-zA-Z0-9_]*)"
        r"|"
        r'(?:(?:[a-zA-Z_][a-zA-Z0-9_]*)\.)?(?:"(?P<qtbl>[^"]+)"|(?P<tbl>[a-zA-Z_][a-zA-Z0-9_]*))'
        r"(?:\s+(?:AS\s+)?(?P<alias>[a-zA-Z_][a-zA-Z0-9_]*))?"
        r")",
        re.IGNORECASE,
    )

    matches = list(pattern.finditer(top_only))
    for i, m in enumerate(matches):
        kw_up = m.group("kw").upper()
        is_left_join = "LEFT" in kw_up
        is_join = "JOIN" in kw_up
        if m.group("sub_alias"):
            tname = m.group("sub_alias").lower()
            alias = tname
        else:
            tname = (m.group("qtbl") or m.group("tbl") or "").lower()
            alias_raw = m.group("alias")
            alias = None
            if alias_raw and alias_raw.upper() not in reserved_after_tbl:
                alias = alias_raw.lower()

        if tname in cte_unique_keys:
            ukeys = list(cte_unique_keys[tname])
        elif tname in schema_unique_keys:
            ukeys = list(schema_unique_keys[tname])
        else:
            ukeys = []
        tables.append((tname, alias, ukeys))

        eff_alias = alias or tname
        if is_left_join and where_part:
            if re.search(rf"\b{re.escape(eff_alias)}\.[a-zA-Z_][a-zA-Z0-9_]*\s+IS\s+NULL\b", where_part, re.IGNORECASE):
                anti_joins.add((tname, eff_alias))

        if is_join:
            seg_end = matches[i + 1].start() if i + 1 < len(matches) else len(from_raw)
            on_seg = from_raw[m.end() : seg_end]
            on_m = re.search(r"\bON\b([\s\S]*)$", on_seg, re.IGNORECASE)
            if on_m:
                on_body = on_m.group(1)
                eq_set: set[str] = set()
                # Match `alias.col = ...`, `schema."table"."col" = ...`, or reverse
                for em in re.finditer(
                    rf'(?:\b{re.escape(eff_alias)}|"{re.escape(tname)}"|\b{re.escape(tname)})\.(?:"([^"]+)"|([a-zA-Z_][a-zA-Z0-9_]*))\s*='
                    rf'|=\s*(?:\b{re.escape(eff_alias)}|"{re.escape(tname)}"|\b{re.escape(tname)})\.(?:"([^"]+)"|([a-zA-Z_][a-zA-Z0-9_]*))',
                    on_body,
                    re.IGNORECASE,
                ):
                    c = (em.group(1) or em.group(2) or em.group(3) or em.group(4) or "").lower()
                    if c:
                        eq_set.add(c)
                join_eqs.append((tname, eff_alias, eq_set))
            else:
                using_m = re.search(r"\bUSING\s*\(([^)]+)\)", on_seg, re.IGNORECASE)
                if using_m:
                    ucols = {c.strip().lower() for c in using_m.group(1).split(",") if c.strip()}
                    join_eqs.append((tname, eff_alias, ucols))

    return tables, join_eqs, anti_joins


def _combine_relation_unique_keys(
    tables: list[tuple[str, str | None, list[tuple[str, ...]]]],
    join_eqs: list[tuple[str, str, set[str]]],
    where_eq_cols: set[str],
    where_eq_by_alias: dict[str, set[str]],
    anti_joins: set[tuple[str, str]] | None = None,
) -> list[tuple[str, ...]]:
    """Compute candidate unique keys for a FROM / JOIN relation."""
    if not tables:
        return []
    if len(tables) == 1:
        return list(tables[0][2])

    aj = anti_joins or set()
    join_map: dict[tuple[str, str], set[str]] = {}
    for tname, eff_alias, cols in join_eqs:
        join_map[(tname, eff_alias)] = cols

    # If the FIRST table is guaranteed <= 1 row (e.g. a LIMIT 1 CTE with unique key `()`),
    # then any join column equated to it is fixed to a constant!
    acc = list(tables[0][2])
    first_is_single_row = () in acc
    for tname, alias, ukeys in tables[1:]:
        eff_alias = alias or tname
        if (tname, eff_alias) in aj:
            # Anti-join (`LEFT JOIN ... WHERE alias.col IS NULL`) produces <= 1 row per LHS row!
            continue
        fixed = set(join_map.get((tname, eff_alias), set()))
        fixed.update(where_eq_by_alias.get(eff_alias, set()))
        if first_is_single_row and fixed:
            # RHS joined to a 1-row LHS: fixed columns are reduced to constants on RHS!
            reduced_ukeys = [tuple(c for c in k if c not in fixed) for k in ukeys]
            acc = reduced_ukeys or acc
            first_is_single_row = () in acc
            continue
        if ukeys and any(all(c in fixed for c in k) for k in ukeys):
            # Many-to-one join: preserves existing unique keys!
            continue
        if not ukeys:
            continue
        if not acc:
            acc = list(ukeys)
        else:
            new_acc: list[tuple[str, ...]] = []
            for k1 in acc:
                for k2 in ukeys:
                    merged = tuple(dict.fromkeys((*k1, *k2)))
                    if merged not in new_acc:
                        new_acc.append(merged)
                    if len(new_acc) >= 32:
                        break
            acc = new_acc
    return acc


def _is_key_covered(unique_keys: list[tuple[str, ...]], available_cols: set[str]) -> bool:
    """Return True iff at least one unique key `K` has every column in `available_cols`."""
    if not unique_keys:
        return False
    for k in unique_keys:
        if all(c in available_cols for c in k):
            return True
    return False


def _split_top_level_ctes(sql: str) -> tuple[list[tuple[str, str]], str]:
    """If SQL starts with `WITH [RECURSIVE] ...`, extract `[(cte_name, cte_body_sql), ...]` and main query."""
    s = sql.strip()
    masked = _mask_sql_for_parse(s)
    m_with = re.match(r"^WITH(?:\s+RECURSIVE)?\s+", masked, re.IGNORECASE)
    if not m_with:
        return [], s
    pos = m_with.end()
    ctes: list[tuple[str, str]] = []
    n = len(masked)
    while pos < n:
        # Skip whitespace
        while pos < n and masked[pos].isspace():
            pos += 1
        m_name = re.match(r"([a-zA-Z_][a-zA-Z0-9_]*)", masked[pos:])
        if not m_name:
            break
        cte_name = m_name.group(1).lower()
        pos += m_name.end()
        # Optional column list `(c1, c2)`
        while pos < n and masked[pos].isspace():
            pos += 1
        if pos < n and masked[pos] == "(":
            c_end = _find_matching_paren(masked, pos)
            if c_end < 0:
                break
            pos = c_end + 1
        # `AS [NOT] [MATERIALIZED] (`
        m_as = re.match(r"\s*AS\s+(?:(?:NOT\s+)?MATERIALIZED\s+)?\(", masked[pos:], re.IGNORECASE)
        if not m_as:
            break
        open_idx = pos + m_as.end() - 1
        close_idx = _find_matching_paren(masked, open_idx)
        if close_idx < 0:
            break
        body = s[open_idx + 1 : close_idx].strip()
        ctes.append((cte_name, body))
        pos = close_idx + 1
        while pos < n and masked[pos].isspace():
            pos += 1
        if pos < n and masked[pos] == ",":
            pos += 1
            continue
        break
    main_sql = s[pos:].strip()
    return ctes, main_sql


def _split_top_level_set_ops(sql: str) -> list[str]:
    """Split a SELECT statement on top-level UNION [ALL] / INTERSECT / EXCEPT."""
    masked = _mask_sql_for_parse(sql)
    kws = _iter_top_level_keywords(masked)
    splits: list[tuple[int, int]] = []
    i = 0
    while i < len(kws):
        kw, s, e = kws[i]
        if kw in ("UNION", "INTERSECT", "EXCEPT"):
            end_pos = e
            if i + 1 < len(kws) and kws[i + 1][0] in ("ALL", "DISTINCT"):
                end_pos = kws[i + 1][2]
                i += 1
            splits.append((s, end_pos))
        i += 1
    if not splits:
        return [sql]
    parts: list[str] = []
    prev = 0
    for s, e in splits:
        part = sql[prev:s].strip()
        if part:
            parts.append(part)
        prev = e
    tail = sql[prev:].strip()
    if tail:
        parts.append(tail)
    return parts


def _analyze_select_block_pg006(
    select_sql: str,
    *,
    schema_unique_keys: dict[str, list[tuple[str, ...]]],
    cte_unique_keys: dict[str, list[tuple[str, ...]]],
    cte_rn_partitions: dict[str, dict[str, tuple[str, ...]]],
    violations: list[str],
    context_label: str = "query",
) -> tuple[list[tuple[str, ...]], dict[str, tuple[str, ...]]]:
    """Analyze one SELECT block (and its subqueries) for PG006.

    Returns `(output_unique_keys, row_number_alias_to_partition_cols)`.
    """
    sql = select_sql.strip().rstrip(";").strip()
    # Unwrap outer parentheses if wrapped `(SELECT ...)`
    while sql.startswith("(") and sql.endswith(")") and _find_matching_paren(_mask_sql_for_parse(sql), 0) == len(sql) - 1:
        sql = sql[1:-1].strip()

    # Handle nested WITH inside subquery
    nested_ctes, body_sql = _split_top_level_ctes(sql)
    local_cte_uk = dict(cte_unique_keys)
    local_cte_rn = dict(cte_rn_partitions)
    for cname, cbody in nested_ctes:
        c_uk, c_rn = _analyze_select_block_pg006(
            cbody,
            schema_unique_keys=schema_unique_keys,
            cte_unique_keys=local_cte_uk,
            cte_rn_partitions=local_cte_rn,
            violations=violations,
            context_label=f"CTE `{cname}`",
        )
        local_cte_uk[cname] = c_uk
        if c_rn:
            local_cte_rn[cname] = c_rn

    # Handle UNION / INTERSECT / EXCEPT
    branches = _split_top_level_set_ops(body_sql)
    if len(branches) > 1:
        # In SQL, a trailing `ORDER BY ... [LIMIT ...]` on the final unparenthesized branch
        # applies to the ENTIRE UNION result! Peel it off and evaluate against combined branch keys.
        last_br = branches[-1]
        last_masked = _mask_sql_for_parse(last_br)
        last_kws = _iter_top_level_keywords(last_masked)
        union_order_part = ""
        union_limit_part = ""
        ob_start = -1
        for ki, (kw, s, e) in enumerate(last_kws):
            if kw == "ORDER" and ki + 1 < len(last_kws) and last_kws[ki + 1][0] == "BY":
                ob_start = s
                ob_body_start = last_kws[ki + 1][2]
                # Find LIMIT if after ORDER BY
                lim_start = len(last_br)
                for kj in range(ki + 2, len(last_kws)):
                    if last_kws[kj][0] in ("LIMIT", "FETCH", "OFFSET", "FOR"):
                        lim_start = last_kws[kj][1]
                        if last_kws[kj][0] in ("LIMIT", "FETCH"):
                            union_limit_part = last_br[last_kws[kj][2] :].strip()
                        break
                union_order_part = last_br[ob_body_start:lim_start].strip()
                break
        if ob_start > 0:
            branches[-1] = last_br[:ob_start].strip()

        branch_ukeys_list: list[list[tuple[str, ...]]] = []
        for idx, br in enumerate(branches):
            buk, _ = _analyze_select_block_pg006(
                br,
                schema_unique_keys=schema_unique_keys,
                cte_unique_keys=local_cte_uk,
                cte_rn_partitions=local_cte_rn,
                violations=violations,
                context_label=f"{context_label} branch #{idx + 1}",
            )
            branch_ukeys_list.append(buk)

        # If trailing UNION ORDER BY exists, check that every branch's output unique keys are covered
        # (for UNION ALL with a constant branch discriminator like `'table' AS kind`, ordering by
        # `(kind, name)` covers `name` on each branch!)
        if union_order_part:
            o_disp, o_cols = _parse_order_by_expr_list(union_order_part)
            non_empty = [b for b in branch_ukeys_list if b]
            if non_empty and not all(_is_key_covered(b, o_cols) for b in non_empty):
                violations.append(
                    f"{context_label} UNION ORDER BY {o_disp} lacks unique tie-breaker across branches"
                )
        return (branch_ukeys_list[0] if branch_ukeys_list else []), {}

    body = branches[0].strip()
    masked = _mask_sql_for_parse(body)
    if not re.match(r"^SELECT\b", masked, re.IGNORECASE):
        return [], {}

    # Locate top-level clauses: SELECT, FROM, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT/FETCH
    kws = _iter_top_level_keywords(masked)
    clause_pos: dict[str, tuple[int, int]] = {}
    i = 0
    while i < len(kws):
        kw, s, e = kws[i]
        if kw == "FROM" and "FROM" not in clause_pos:
            clause_pos["FROM"] = (s, e)
        elif kw == "WHERE" and "WHERE" not in clause_pos:
            clause_pos["WHERE"] = (s, e)
        elif kw == "GROUP" and i + 1 < len(kws) and kws[i + 1][0] == "BY" and "GROUP BY" not in clause_pos:
            clause_pos["GROUP BY"] = (s, kws[i + 1][2])
            i += 1
        elif kw == "HAVING" and "HAVING" not in clause_pos:
            clause_pos["HAVING"] = (s, e)
        elif kw == "ORDER" and i + 1 < len(kws) and kws[i + 1][0] == "BY" and "ORDER BY" not in clause_pos:
            clause_pos["ORDER BY"] = (s, kws[i + 1][2])
            i += 1
        elif kw in ("LIMIT", "FETCH") and "LIMIT" not in clause_pos:
            clause_pos["LIMIT"] = (s, e)
        elif kw == "OFFSET" and "OFFSET" not in clause_pos:
            clause_pos["OFFSET"] = (s, e)
        elif kw == "FOR" and i + 1 < len(kws) and kws[i + 1][0] in ("UPDATE", "SHARE", "NO", "KEY") and "FOR" not in clause_pos:
            clause_pos["FOR"] = (s, e)
        i += 1

    ordered_clauses = sorted(clause_pos.items(), key=lambda kv: kv[1][0])

    def _clause_slice(name: str) -> str:
        for idx, (cname, (s, e)) in enumerate(ordered_clauses):
            if cname == name:
                nxt_start = ordered_clauses[idx + 1][1][0] if idx + 1 < len(ordered_clauses) else len(body)
                return body[e:nxt_start].strip()
        return ""

    select_end = ordered_clauses[0][1][0] if ordered_clauses else len(body)
    select_part = body[:select_end].strip()
    from_part = _clause_slice("FROM")
    where_part = _clause_slice("WHERE")
    group_by_part = _clause_slice("GROUP BY")
    order_by_part = _clause_slice("ORDER BY")
    limit_part = _clause_slice("LIMIT")

    # Recurse into any FROM/JOIN subqueries `(SELECT ...)` (and record derived table aliases!)
    from_masked = _mask_sql_for_parse(from_part)
    sub_idx = 0
    while sub_idx < len(from_masked):
        if from_masked[sub_idx] == "(":
            close_i = _find_matching_paren(from_masked, sub_idx)
            if close_i > sub_idx:
                inner = from_part[sub_idx + 1 : close_i].strip()
                if re.match(r"^(?:SELECT|WITH)\b", _mask_sql_for_parse(inner), re.IGNORECASE):
                    sub_uk, sub_rn = _analyze_select_block_pg006(
                        inner,
                        schema_unique_keys=schema_unique_keys,
                        cte_unique_keys=local_cte_uk,
                        cte_rn_partitions=local_cte_rn,
                        violations=violations,
                        context_label=f"{context_label} subquery",
                    )
                    # Check if derived table has an alias right after `)`
                    am = re.match(r"\s*(?:AS\s+)?([a-zA-Z_][a-zA-Z0-9_]*)", from_masked[close_i + 1 :], re.IGNORECASE)
                    if am and am.group(1).upper() not in _SQL_TOP_CLAUSE_KEYWORDS:
                        da = am.group(1).lower()
                        local_cte_uk[da] = sub_uk
                        if sub_rn:
                            local_cte_rn[da] = sub_rn
                sub_idx = close_i + 1
                continue
        sub_idx += 1

    # Also recurse into scalar/IN/EXISTS subqueries in WHERE & SELECT
    for region_name, region_raw in (("WHERE", where_part), ("SELECT", select_part)):
        rmasked = _mask_sql_for_parse(region_raw)
        si = 0
        while si < len(rmasked):
            if rmasked[si] == "(":
                ci = _find_matching_paren(rmasked, si)
                if ci > si:
                    inner = region_raw[si + 1 : ci].strip()
                    if re.match(r"^(?:SELECT|WITH)\b", _mask_sql_for_parse(inner), re.IGNORECASE):
                        _analyze_select_block_pg006(
                            inner,
                            schema_unique_keys=schema_unique_keys,
                            cte_unique_keys=local_cte_uk,
                            cte_rn_partitions=local_cte_rn,
                            violations=violations,
                            context_label=f"{context_label} {region_name} subquery",
                        )
                    si = ci + 1
                    continue
            si += 1

    # Extract WHERE equality columns
    where_eq_cols, where_eq_by_alias = _extract_where_equality_cols(where_part)

    # Functional dependency from `EXISTS (SELECT 1 FROM canonical_run_heads h WHERE h.logical_run_key = ... AND h.run_id = r.producer_run_id)`:
    # `canonical_run_heads.logical_run_key` is a PK, so when `signal_date`/`date` is fixed (or in ORDER BY/JOIN),
    # `producer_run_id` is functionally determined (unique per logical_run_key)!
    if where_part and re.search(r"\bcanonical_run_heads\b", where_part, re.IGNORECASE):
        m_crh = re.search(
            r"\b[a-zA-Z_][a-zA-Z0-9_]*\.run_id\s*=\s*(?:([a-zA-Z_][a-zA-Z0-9_]*)\.)?([a-zA-Z_][a-zA-Z0-9_]*)"
            r"|(?:([a-zA-Z_][a-zA-Z0-9_]*)\.)?([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*[a-zA-Z_][a-zA-Z0-9_]*\.run_id\b",
            where_part,
            re.IGNORECASE,
        )
        if m_crh:
            calias = (m_crh.group(1) or m_crh.group(3) or "").lower()
            ccol = (m_crh.group(2) or m_crh.group(4) or "").lower()
            if ccol and ccol != "run_id":
                where_eq_cols.add(ccol)
                if calias:
                    where_eq_cols.add(f"{calias}.{ccol}")
                    where_eq_by_alias.setdefault(calias, set()).add(ccol)
            elif ccol == "run_id" and calias:
                where_eq_cols.add("run_id")
                where_eq_cols.add(f"{calias}.run_id")
                where_eq_by_alias.setdefault(calias, set()).add("run_id")

    # Extract FROM / JOIN tables (include full `FROM ` prefix so regex catches the first table)
    tables, join_eqs, anti_joins = (
        _extract_from_tables("FROM " + from_part, schema_unique_keys, local_cte_uk, local_cte_rn, where_part=where_part)
        if from_part
        else ([], [], set())
    )

    # Propagate 1:1 single-column unique-key bijections across joined lookup tables
    # (e.g. `JOIN core.stocks s ON s.id = sp.stock_id`: since `stocks` has unique keys `('id',)`
    # and `('symbol',)`, `symbol` is 1:1 equivalent to `stock_id`!)
    col_equivalences: dict[str, set[str]] = {}
    for tname, alias, ukeys in tables:
        single_ucols = [k[0] for k in ukeys if len(k) == 1 and k[0] != "legacy_rowid"]
        if len(single_ucols) >= 2:
            eff_alias = alias or tname
            # Find which column of this table is equated to another table's column in FROM/JOIN ON
            on_eq_m = re.finditer(
                rf"\b{re.escape(eff_alias)}\.([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?([a-zA-Z_][a-zA-Z0-9_]*)"
                rf"|(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*{re.escape(eff_alias)}\.([a-zA-Z_][a-zA-Z0-9_]*)",
                from_part,
                re.IGNORECASE,
            )
            for om in on_eq_m:
                tcol = (om.group(1) or om.group(4) or "").lower()
                ocol = (om.group(2) or om.group(3) or "").lower()
                if tcol in single_ucols and ocol and ocol != tcol:
                    for alt_u in single_ucols:
                        if alt_u != tcol:
                            col_equivalences.setdefault(alt_u, set()).add(ocol)
                            col_equivalences.setdefault(ocol, set()).add(alt_u)

    def _expand_equiv(cols: set[str]) -> set[str]:
        if not col_equivalences:
            return cols
        out_c = set(cols)
        for c in list(cols):
            base = c.split(".")[-1]
            if base in col_equivalences:
                out_c.update(col_equivalences[base])
        return out_c

    # If a FROM CTE had `ROW_NUMBER() OVER (PARTITION BY p1, p2 ...) AS rn` and WHERE filters `rn = 1`,
    # add `(p1, p2)` as a unique key of that CTE in this query!
    augmented_tables: list[tuple[str, str | None, list[tuple[str, ...]]]] = []
    for tname, alias, ukeys in tables:
        uk = list(ukeys)
        rn_map = local_cte_rn.get(tname)
        if rn_map:
            for rn_alias, pcols in rn_map.items():
                if re.search(rf"\b(?:{re.escape(alias or tname)}\.)?{re.escape(rn_alias)}\s*=\s*1\b", where_part, re.IGNORECASE):
                    if pcols not in uk:
                        uk.append(pcols)
        augmented_tables.append((tname, alias, uk))

    # Also check derived tables from FROM subqueries (whose alias was registered in local_cte_uk)
    if not augmented_tables and from_part:
        # Check if FROM starts with `(SELECT ...) alias`
        m_sub_alias = re.match(r"^\s*\(", from_masked)
        if m_sub_alias:
            ci = _find_matching_paren(from_masked, m_sub_alias.end() - 1)
            if ci > 0:
                am = re.match(r"\s*(?:AS\s+)?([a-zA-Z_][a-zA-Z0-9_]*)", from_masked[ci + 1 :], re.IGNORECASE)
                if am:
                    da = am.group(1).lower()
                    if da in local_cte_uk:
                        uk = list(local_cte_uk[da])
                        rn_map = local_cte_rn.get(da)
                        if rn_map:
                            for rn_alias, pcols in rn_map.items():
                                if re.search(rf"\b{re.escape(rn_alias)}\s*=\s*1\b", where_part, re.IGNORECASE):
                                    if pcols not in uk:
                                        uk.append(pcols)
                        augmented_tables.append((da, da, uk))

    # Any FROM/JOIN table/CTE guaranteed <= 1 row (`() in uk`, e.g. a `LIMIT 1` CTE or scalar aggregate)
    # fixes all of its projected/referenced columns (`alias.col`) to constants across the entire result set!
    all_query_text = " ".join(p for p in (select_part, from_part, where_part, group_by_part, order_by_part) if p)
    for tname, alias, uk in augmented_tables:
        if () not in uk:
            continue
        eff_alias = alias or tname
        for cm in re.finditer(
            rf'\b{re.escape(eff_alias)}\.(?:"([^"]+)"|([a-zA-Z_][a-zA-Z0-9_]*))',
            all_query_text,
            re.IGNORECASE,
        ):
            col = (cm.group(1) or cm.group(2) or "").lower()
            if col and col not in _EXPR_SKIP_KEYWORDS:
                where_eq_cols.add(col)
                where_eq_cols.add(f"{eff_alias}.{col}")
                where_eq_by_alias.setdefault(eff_alias, set()).add(col)

    input_ukeys = _combine_relation_unique_keys(
        augmented_tables, join_eqs, where_eq_cols, where_eq_by_alias, anti_joins=anti_joins
    )

    # Check if we have real schema knowledge for the source tables
    has_known_source = bool(input_ukeys)

    # Parse SELECT list aliases & check for DISTINCT / DISTINCT ON / aggregates
    alias_to_src, projected_cols, is_pure_const = _extract_select_aliases(select_part)
    sel_masked = _mask_sql_for_parse(select_part)
    has_distinct_on = bool(re.match(r"^SELECT\s+DISTINCT\s+ON\s*\(", sel_masked, re.IGNORECASE))
    has_distinct = (not has_distinct_on) and bool(re.match(r"^SELECT\s+DISTINCT\b", sel_masked, re.IGNORECASE))
    # Strip OVER(...) window bodies before checking for plain aggregate functions
    sel_no_over = re.sub(r"\bOVER\s*\(", "OVER(", sel_masked, flags=re.IGNORECASE)
    has_plain_agg = False
    for m_agg in _AGG_FN_RE.finditer(sel_no_over):
        o_idx = sel_no_over.find("(", m_agg.start())
        c_idx = _find_matching_paren(sel_no_over, o_idx)
        if c_idx > 0:
            after = sel_no_over[c_idx + 1 :].lstrip()
            if not after.upper().startswith("OVER("):
                has_plain_agg = True
                break
    is_single_row_agg = has_plain_agg and not group_by_part

    # ---- Check A: Window functions `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)` ----
    # Note: RANK() / DENSE_RANK() assign identical ranks to ties and are deterministic!
    rn_partitions_out: dict[str, tuple[str, ...]] = {}
    win_pat = re.compile(
        r"\b(ROW_NUMBER|FIRST_VALUE|LAST_VALUE|NTH_VALUE|LAG|LEAD)\s*\(",
        re.IGNORECASE,
    )
    for fn_name, m_start, o_idx, c_idx, _args in _iter_function_calls(select_part, win_pat):
        fn_up = fn_name.upper()
        rest_masked = sel_masked[c_idx + 1 :]
        m_over = re.match(r"\s*OVER\s*\(", rest_masked, re.IGNORECASE)
        if not m_over:
            continue
        over_open = c_idx + 1 + m_over.end() - 1
        over_close = _find_matching_paren(sel_masked, over_open)
        if over_close < 0:
            continue
        over_raw = select_part[over_open + 1 : over_close]
        over_masked = sel_masked[over_open + 1 : over_close]

        # Extract PARTITION BY and ORDER BY inside OVER(...)
        over_kws = _iter_top_level_keywords(over_masked)
        p_span: tuple[int, int] | None = None
        o_span: tuple[int, int] | None = None
        oi = 0
        while oi < len(over_kws):
            k, s, e = over_kws[oi]
            if k == "PARTITION" and oi + 1 < len(over_kws) and over_kws[oi + 1][0] == "BY":
                p_span = (s, over_kws[oi + 1][2])
                oi += 1
            elif k == "ORDER" and oi + 1 < len(over_kws) and over_kws[oi + 1][0] == "BY":
                o_span = (s, over_kws[oi + 1][2])
                oi += 1
            oi += 1

        part_cols: set[str] = set()
        part_col_tuple: tuple[str, ...] = ()
        if p_span is not None:
            p_end = o_span[0] if (o_span and o_span[0] > p_span[1]) else len(over_raw)
            p_raw = over_raw[p_span[1] : p_end].strip()
            p_items = _split_top_level_csv(p_raw)
            p_list: list[str] = []
            for pi in p_items:
                refs = _extract_col_refs_from_expr(pi)
                part_cols.update(refs)
                base_refs = [r for r in refs if "." not in r]
                if len(base_refs) == 1:
                    p_list.append(base_refs[0])
            part_col_tuple = tuple(dict.fromkeys(p_list))

        # Check window alias (`... OVER (...) AS rn`)
        after_over = select_part[over_close + 1 :]
        am = re.match(r"\s*(?:AS\s+)?([a-zA-Z_][a-zA-Z0-9_]*)", after_over, re.IGNORECASE)
        if fn_up == "ROW_NUMBER" and am and am.group(1).lower() not in _NON_COLUMN_KEYWORDS:
            rn_partitions_out[am.group(1).lower()] = part_col_tuple

        # Evaluate window ORDER BY with PARTITION BY subtraction!
        # Effective available columns for uniqueness inside each partition =
        #   where_eq_cols ∪ partition_cols ∪ order_by_cols
        # (equivalently: remaining key columns = K \ (where_eq_cols ∪ partition_cols) MUST be ⊆ order_by_cols!)
        if has_known_source:
            if o_span is None:
                if fn_up == "ROW_NUMBER" and not _is_key_covered(input_ukeys, where_eq_cols | part_cols):
                    violations.append(
                        f"{context_label} {fn_up}() OVER (...) has no ORDER BY and partition {sorted(part_cols)} is not unique"
                    )
            else:
                o_end = len(over_raw)
                # Stop before window frame ROWS/RANGE/GROUPS
                for k, s, _e in over_kws:
                    if s > o_span[1] and k in ("ROWS", "RANGE", "GROUPS"):
                        o_end = s
                        break
                o_raw = over_raw[o_span[1] : o_end].strip()
                o_disp, o_cols = _parse_order_by_expr_list(o_raw)
                # Map SELECT aliases if referenced
                expanded_o = set(o_cols)
                for c in list(o_cols):
                    if c in alias_to_src:
                        expanded_o.add(alias_to_src[c])
                # Subtract PARTITION BY cols and WHERE equality cols from each unique key K:
                # K_remaining = K - (part_cols | where_eq_cols); require K_remaining ⊆ expanded_o
                eff_fixed = _expand_equiv(part_cols | where_eq_cols)
                eff_order = _expand_equiv(expanded_o)
                covered = False
                for k in input_ukeys:
                    remaining = [c for c in k if c not in eff_fixed]
                    if all(c in eff_order for c in remaining):
                        covered = True
                        break
                if not covered:
                    violations.append(
                        f"{context_label} {fn_up}() OVER (PARTITION BY {sorted(part_cols)} ORDER BY {o_disp}) "
                        f"lacks unique tie-breaker (table unique keys: {input_ukeys})"
                    )

    # ---- Check A2: Ordered-argument aggregates (`array_agg(... ORDER BY ...)`, `string_agg(... ORDER BY ...)`) ----
    if has_known_source:
        group_by_cols_for_agg: set[str] = set()
        if group_by_part:
            for gi in _split_top_level_csv(group_by_part):
                group_by_cols_for_agg.update(_extract_col_refs_from_expr(gi))
        ord_agg_pat = re.compile(r"\b(ARRAY_AGG|STRING_AGG|JSON_AGG|JSONB_AGG)\s*\(", re.IGNORECASE)
        for fn_name, _ms, o_idx, c_idx, _args in _iter_function_calls(select_part, ord_agg_pat):
            inner_raw = select_part[o_idx + 1 : c_idx]
            inner_masked = sel_masked[o_idx + 1 : c_idx]
            akws = _iter_top_level_keywords(inner_masked)
            ao_span: tuple[int, int] | None = None
            ai = 0
            while ai < len(akws):
                k, s, e = akws[ai]
                if k == "ORDER" and ai + 1 < len(akws) and akws[ai + 1][0] == "BY":
                    ao_span = (s, akws[ai + 1][2])
                    break
                ai += 1
            if ao_span is None:
                continue
            val_raw = inner_raw[: ao_span[0]].strip()
            ao_raw = inner_raw[ao_span[1] :].strip()
            ao_disp, ao_cols = _parse_order_by_expr_list(ao_raw)
            m_dist = re.match(r"^DISTINCT\s+([\s\S]+)$", val_raw, re.IGNORECASE)
            if m_dist:
                dist_args = _split_top_level_csv(m_dist.group(1))
                if dist_args:
                    dist_cols = {c for c in _extract_col_refs_from_expr(dist_args[0]) if "." not in c}
                    if dist_cols and dist_cols.issubset(ao_cols):
                        continue
            eff_fixed = _expand_equiv(where_eq_cols | group_by_cols_for_agg)
            eff_order = _expand_equiv(ao_cols)
            covered = False
            for k in input_ukeys:
                remaining = [c for c in k if c not in eff_fixed]
                if all(c in eff_order for c in remaining):
                    covered = True
                    break
            if not covered:
                violations.append(
                    f"{context_label} {fn_name.upper()}(... ORDER BY {ao_disp}) "
                    f"lacks unique tie-breaker (table unique keys: {input_ukeys})"
                )

    # ---- Compute output unique keys for this SELECT block ----
    output_ukeys: list[tuple[str, ...]] = []
    src_to_alias = {src: al for al, src in alias_to_src.items()}
    if is_single_row_agg:
        output_ukeys = [()]  # at most 1 row
    elif group_by_part:
        g_items = _split_top_level_csv(group_by_part)
        g_cols: list[str] = []
        for gi in g_items:
            # sorted(): set order changes with PYTHONHASHSEED, so base and head could disagree on the same SQL
            refs = sorted(r for r in _extract_col_refs_from_expr(gi) if "." not in r)
            if refs:
                g_cols.append(refs[0])
        if g_cols:
            g_tuple = tuple(dict.fromkeys(g_cols))
            g_set = set(g_tuple)
            output_ukeys = [g_tuple]
            # Functional dependency: any input unique key `K ⊆ group_by_cols` remains a unique key!
            for k in input_ukeys:
                if k and all(c in g_set or c in where_eq_cols for c in k):
                    if k not in output_ukeys:
                        output_ukeys.append(k)
            # Multi-table JOIN + GROUP BY functional dependency:
            # When EVERY GROUP BY expression is a qualified column belonging to a subset of joined tables
            # (excluding 1-to-many aggregated tables whose columns are NOT in GROUP BY), any unique key of
            # those GROUP BY tables covered by `g_set | where_eq_cols` functionally determines ALL GROUP BY cols!
            gb_aliases: set[str] = set()
            all_gb_qualified = bool(g_items)
            for gi in g_items:
                qrefs = [r for r in _extract_col_refs_from_expr(gi) if "." in r]
                if len(qrefs) == 1:
                    gb_aliases.add(qrefs[0].split(".", 1)[0])
                else:
                    all_gb_qualified = False
                    break
            if all_gb_qualified and gb_aliases and len(augmented_tables) >= 2:
                gb_tables = [t for t in augmented_tables if (t[1] or t[0]) in gb_aliases]
                if gb_tables and len(gb_tables) < len(augmented_tables):
                    gb_ukeys = _combine_relation_unique_keys(
                        gb_tables, join_eqs, where_eq_cols, where_eq_by_alias, anti_joins=anti_joins
                    )
                    for k in gb_ukeys:
                        if k and all(c in g_set or c in where_eq_cols for c in k):
                            if k not in output_ukeys:
                                output_ukeys.append(k)
            aliased_g = tuple(src_to_alias.get(c, c) for c in g_tuple)
            if aliased_g not in output_ukeys:
                output_ukeys.append(aliased_g)
            for k in list(output_ukeys):
                ak = tuple(src_to_alias.get(c, c) for c in k)
                if ak not in output_ukeys:
                    output_ukeys.append(ak)
    elif has_distinct and projected_cols:
        # SELECT DISTINCT preserves all input unique keys AND makes projected_cols a unique key!
        output_ukeys = list(input_ukeys)
        proj_tuple = tuple(dict.fromkeys(projected_cols))
        if proj_tuple not in output_ukeys:
            output_ukeys.append(proj_tuple)
        for k in list(output_ukeys):
            ak = tuple(src_to_alias.get(c, c) for c in k)
            if ak not in output_ukeys:
                output_ukeys.append(ak)
    elif has_distinct_on:
        do_open = sel_masked.find("(")
        do_close = _find_matching_paren(sel_masked, do_open)
        if do_close > do_open:
            do_items = _split_top_level_csv(select_part[do_open + 1 : do_close])
            do_cols = tuple(
                dict.fromkeys(
                    r for di in do_items for r in sorted(_extract_col_refs_from_expr(di)) if "." not in r
                )
            )
            if do_cols:
                output_ukeys = [do_cols]
    else:
        output_ukeys = list(input_ukeys)
        if alias_to_src:
            for k in list(output_ukeys):
                ak = tuple(src_to_alias.get(c, c) for c in k)
                if ak not in output_ukeys:
                    output_ukeys.append(ak)

    # Check if this SELECT block guarantees <= 1 row via `LIMIT 1` (for CTE consumers!)
    is_limit_one = bool(re.match(r"^1\b", limit_part.strip()))

    # ---- Check B: Query-level ORDER BY / DISTINCT ON / LIMIT ----
    if has_distinct_on and has_known_source:
        if not order_by_part:
            violations.append(f"{context_label} DISTINCT ON lacks ORDER BY with unique tie-breaker")
        else:
            o_disp, o_cols = _parse_order_by_expr_list(order_by_part)
            expanded_o = set(o_cols)
            for c in list(o_cols):
                if c in alias_to_src:
                    expanded_o.add(alias_to_src[c])
            if not _is_key_covered(input_ukeys, where_eq_cols | expanded_o):
                violations.append(
                    f"{context_label} DISTINCT ON ORDER BY {o_disp} lacks unique tie-breaker (unique keys: {input_ukeys})"
                )
    elif order_by_part:
        o_disp, o_cols = _parse_order_by_expr_list(order_by_part)
        # Map positional ORDER BY 1, 2 to projected_cols
        expanded_o = set(o_cols)
        for item in o_disp:
            pm = re.match(r"^(\d+)(?:\s+(?:ASC|DESC|NULLS\s+FIRST|NULLS\s+LAST))*\s*$", item, re.IGNORECASE)
            if pm:
                idx1 = int(pm.group(1)) - 1
                if 0 <= idx1 < len(projected_cols):
                    expanded_o.add(projected_cols[idx1])
        for c in list(expanded_o):
            if c in alias_to_src:
                expanded_o.add(alias_to_src[c])

        if output_ukeys:
            if not _is_key_covered(output_ukeys, _expand_equiv(where_eq_cols | expanded_o)):
                violations.append(
                    f"{context_label} ORDER BY {o_disp} lacks unique tie-breaker (unique keys: {output_ukeys})"
                )
    elif limit_part:
        # LIMIT without any ORDER BY
        if not is_single_row_agg and not is_pure_const and output_ukeys:
            if not _is_key_covered(output_ukeys, where_eq_cols):
                violations.append(
                    f"{context_label} LIMIT without ORDER BY on non-unique WHERE (unique keys: {output_ukeys})"
                )

    if is_limit_one:
        returned_ukeys = [()]
    else:
        # Reduce exported CTE unique keys by any constant WHERE equality columns fixed inside this SELECT
        eff_where = _expand_equiv(where_eq_cols)
        returned_ukeys = []
        for k in output_ukeys:
            rk = tuple(c for c in k if c not in eff_where)
            if rk not in returned_ukeys:
                returned_ukeys.append(rk)
    return returned_ukeys, rn_partitions_out


def check_pg006_order_by(
    pg_sql: str,
    schema_unique_keys: dict[str, list[tuple[str, ...]]],
    table_unique_cols_override: set[str] | None = None,
) -> list[str]:
    """Run schema-backed per-clause PG006 analysis on `pg_sql`; return list of violation messages."""
    uk_map = dict(schema_unique_keys)
    if table_unique_cols_override:
        # Override used only in targeted synthetic unit tests
        override_keys = [(c.lower(),) for c in sorted(table_unique_cols_override)]
        for k in list(uk_map.keys()):
            uk_map[k] = override_keys
    violations: list[str] = []
    _analyze_select_block_pg006(
        pg_sql,
        schema_unique_keys=uk_map,
        cte_unique_keys={},
        cte_rn_partitions={},
        violations=violations,
        context_label="query",
    )
    return violations


# ---- PG007 Parenthesis-balanced 2+-arg MAX/MIN detector with NULL-safety analysis ----

_D1_MAX_MIN_CALL_RE = re.compile(r"\b(MAX|MIN)\s*\(", re.IGNORECASE)
_PG_GREATEST_LEAST_CALL_RE = re.compile(r"\b(GREATEST|LEAST)\s*\(", re.IGNORECASE)
_COALESCE_CALL_RE = re.compile(r"^\s*COALESCE\s*\(", re.IGNORECASE)


def has_d1_multi_arg_max_min(d1_sql: str) -> bool:
    """Return True iff D1 SQL contains a scalar MAX(...) or MIN(...) call with >= 2 arguments."""
    for _fn, _s, _o, _c, args in _iter_function_calls(d1_sql, _D1_MAX_MIN_CALL_RE):
        if len(args) >= 2:
            return True
    return False


def _is_expr_provably_non_null(expr: str, not_null_cols: set[str]) -> bool:
    """Conservatively return True ONLY when `expr` cannot evaluate to NULL at runtime."""
    s = _strip_sql_comments(expr).strip()
    # Unwrap outer balanced parens and trailing PG casts `::type`
    while True:
        s_cast = re.sub(r"\s*::\s*(?:double\s+precision|[a-zA-Z_][a-zA-Z0-9_]*)\s*$", "", s, flags=re.IGNORECASE).strip()
        if s_cast != s:
            s = s_cast
            continue
        if s.startswith("(") and s.endswith(")") and _find_matching_paren(_mask_sql_for_parse(s), 0) == len(s) - 1:
            s = s[1:-1].strip()
            continue
        break
    if not s:
        return False
    # 1. Numeric / string / boolean literal
    if re.fullmatch(r"-?\d+(?:\.\d+)?|'[^']*'|TRUE|FALSE", s, re.IGNORECASE):
        return True
    # 2. COALESCE(..., non_null_fallback)
    if _COALESCE_CALL_RE.match(s):
        open_i = s.find("(")
        close_i = _find_matching_paren(_mask_sql_for_parse(s), open_i)
        if close_i == len(s) - 1:
            cargs = _split_top_level_csv(s[open_i + 1 : close_i])
            if any(_is_expr_provably_non_null(a, not_null_cols) for a in cargs):
                return True
    # 3. Nested GREATEST(...) / LEAST(...) where all args are provably non-NULL
    m_gl = re.match(r"^(?:GREATEST|LEAST)\s*\(", s, re.IGNORECASE)
    if m_gl:
        open_i = s.find("(")
        close_i = _find_matching_paren(_mask_sql_for_parse(s), open_i)
        if close_i == len(s) - 1:
            gargs = _split_top_level_csv(s[open_i + 1 : close_i])
            if gargs and all(_is_expr_provably_non_null(a, not_null_cols) for a in gargs):
                return True
    # 4. COUNT(...) is always non-NULL
    if re.match(r"^COUNT\s*\(", s, re.IGNORECASE):
        return True
    # 5. CASE WHEN ... THEN <non-null> ELSE <non-null> END
    if re.match(r"^CASE\b", s, re.IGNORECASE) and re.search(r"\bEND\s*$", s, re.IGNORECASE):
        if re.search(r"\bELSE\b", s, re.IGNORECASE) and not re.search(r"\b(?:THEN|ELSE)\s+NULL\b", s, re.IGNORECASE):
            # Conservative: ensure no bind param `$N` appears unguarded as a THEN/ELSE output
            if not re.search(r"\b(?:THEN|ELSE)\s+\$\d+\b", s, re.IGNORECASE):
                return True
    # 6. Column reference marked NOT NULL in schema (including `EXCLUDED.col` or `table.col`)
    m_col = re.fullmatch(r'(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?(?:"([^"]+)"|([a-zA-Z_][a-zA-Z0-9_]*))', s)
    if m_col:
        cname = (m_col.group(1) or m_col.group(2)).lower()
        if cname in not_null_cols:
            return True
    # 7. Simple arithmetic `col - 1` / `col + 1` where BOTH sides are provably non-NULL
    m_arith = re.fullmatch(r"(.+?)\s*([+-])\s*(-?\d+(?:\.\d+)?)", s)
    if m_arith and _is_expr_provably_non_null(m_arith.group(1), not_null_cols):
        return True
    return False


def _is_greatest_least_null_guarded(pg_sql: str, match_start: int) -> bool:
    """Return True if GREATEST/LEAST at `match_start` is immediately inside `CASE WHEN ... IS NULL ... THEN NULL ELSE ...`."""
    prefix = _strip_sql_comments(pg_sql[max(0, match_start - 320) : match_start])
    return bool(
        re.search(
            r"\bCASE\s+WHEN\b[\s\S]*?\bIS\s+NULL\b[\s\S]*?\bTHEN\s+NULL\s+ELSE\s*$",
            prefix,
            re.IGNORECASE,
        )
    )


def has_unsafe_pg_greatest_least(
    pg_sql: str,
    *,
    tables: Iterable[str] = (),
    not_null_by_table: dict[str, set[str]] | None = None,
) -> bool:
    """Return True iff PG SQL has at least one GREATEST/LEAST call whose NULL semantics can diverge from SQLite MAX/MIN."""
    nn_cols: set[str] = set()
    if not_null_by_table:
        for t in tables:
            nn_cols.update(not_null_by_table.get(t.lower(), set()))
    calls = _iter_function_calls(pg_sql, _PG_GREATEST_LEAST_CALL_RE)
    if not calls:
        return False
    for _fn, m_start, _o, _c, args in calls:
        if _is_greatest_least_null_guarded(pg_sql, m_start):
            continue
        if args and all(_is_expr_provably_non_null(a, nn_cols) for a in args):
            continue
        return True
    return False


# ---- PG008 Parenthesis-balanced julianday whole-second truncation detector ----

_D1_JULIANDAY_CALL_RE = re.compile(r"\b(julianday)\s*\(", re.IGNORECASE)
_PG_JULIANDAY_CALL_RE = re.compile(r"\b(sv_compat\.julianday|julianday)\s*\(", re.IGNORECASE)
_PG_DATE_WRAP_RE = re.compile(
    r"\bleft\s*\(\s*sv_compat\.sqlite_datetime\s*\([^)]*\)\s*,\s*10\s*\)"
    r"|\bsv_compat\.sqlite_date\s*\(\s*sv_compat\.sqlite_datetime\s*\([^)]*\)\s*\)",
    re.IGNORECASE,
)


def check_pg008_julianday_truncation(d1_sql: str | None, pg_sql: str) -> str | None:
    """Detect whole-second truncation inside `sv_compat.julianday(...)` or replacing D1 `julianday(...)`."""
    # 1. Standalone PG check: `sv_compat.julianday(<expr>)` where <expr> truncates to whole seconds
    #    (catches PR #929 r1 `sv_compat.julianday(sv_compat.sqlite_datetime($1, '-1 day'))`!)
    pg_jd_calls = _iter_function_calls(pg_sql, _PG_JULIANDAY_CALL_RE)
    for fn_name, _s, _o, _c, args in pg_jd_calls:
        for arg in args:
            if _PG_WHOLE_SEC_TRUNC_RE.search(_strip_sql_comments(arg)):
                return (
                    f"PG `{fn_name}(...)` argument truncates timestamp to whole seconds (`{arg.strip()[:80]}`); "
                    "use `sv_compat.julianday($n) +/- offset` directly."
                )

    # 2. Paired D1/PG check: D1 uses `julianday(x, modifier)` while PG uses whole-second truncation
    #    (NOT counting `left(sv_compat.sqlite_datetime(...), 10)` or `sv_compat.sqlite_date(...)` which
    #    translate SQLite `date(x, mod)` to YYYY-MM-DD!)
    if d1_sql:
        d1_jd_calls = _iter_function_calls(d1_sql, _D1_JULIANDAY_CALL_RE)
        has_d1_jd_mod = any(len(args) >= 2 for _, _, _, _, args in d1_jd_calls)
        if has_d1_jd_mod:
            pg_no_date_wraps = _PG_DATE_WRAP_RE.sub("", _strip_sql_comments(pg_sql))
            if _PG_WHOLE_SEC_TRUNC_RE.search(pg_no_date_wraps):
                return (
                    "D1 `julianday(x, modifier)` translated via whole-second text truncation in PG; "
                    "use `sv_compat.julianday(x) +/- N` to preserve sub-second precision."
                )
    return None


# ---- PG009 Inventory + sql_write_locks.json symmetry & lock-name consistency ----

_ADVISORY_LOCK_NAME_RE = re.compile(
    r"pg_advisory_xact_lock\s*\(\s*(?:hashtextextended|hashtext)\s*\(\s*'([^']+)'",
    re.IGNORECASE,
)
_LOCK_TABLE_RE = re.compile(
    r"\b(?:INTO|FROM|UPDATE)\s+(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?([a-zA-Z_][a-zA-Z0-9_]*)",
    re.IGNORECASE,
)


def _extract_advisory_lock_family(lock_expr: str) -> str | None:
    """Return normalized advisory lock family string if `lock_expr` is an advisory lock, else None."""
    s = str(lock_expr or "").strip()
    if not s or "pg_advisory_xact_lock" not in s.lower():
        return None
    m = _ADVISORY_LOCK_NAME_RE.search(s)
    if m:
        return m.group(1)
    return re.sub(r"\s+", " ", s)


def lint_write_locks_symmetry(
    repo_root: Path,
    *,
    exemptions: ExemptionRegistry | None = None,
    target_tables: set[str] | None = None,
    target_files: set[str] | None = None,
    rules: set[str] | None = None,
) -> list[LintFinding]:
    """PG009: inspect BOTH `all_sql_inventory.json` and `sql_write_locks.json` per real domain table.

    Flags:
      1. A table has writers holding DIFFERENT advisory lock names.
      2. A table has an advisory-locked writer while another writer on the same table is
         `single_row` or unlocked (`""` / None).
    Supports per-statement exemptions via `statement_key` OR `(file, sql_contains)`.
    """
    if rules is not None and "PG009" not in rules:
        return []
    ex = exemptions or ExemptionRegistry([])
    _tbd, dbt = inv.load_all_domain_tables(repo_root)
    known_tables = {t.lower() for t in dbt.keys()}

    # Entry record per write statement per table
    # Each entry: dict(table, file, function, statement_key, lock_raw, lock_family, sql_contains, source)
    by_table: dict[str, list[dict[str, Any]]] = {}

    locks_path = repo_root / "scripts" / "cloudsql" / "sql_write_locks.json"
    lock_rules: list[dict[str, Any]] = []
    if locks_path.is_file():
        lock_rules = json.loads(locks_path.read_text(encoding="utf-8-sig")).get("rules") or []

    # Map (file, lock) -> list of sql_contains from sql_write_locks.json (for exemption matching & preview)
    lock_rule_snippets_by_file_lock: dict[tuple[str, str], list[str]] = {}
    for lr in lock_rules:
        lf = str(lr.get("file") or "")
        ll = str(lr.get("lock") or "").strip()
        sc = str(lr.get("sql_contains") or "")
        lock_rule_snippets_by_file_lock.setdefault((lf, ll), []).append(sc)

    # 1. Load all write statements from `all_sql_inventory.json`
    inv_path = repo_root / "scripts" / "cloudsql" / "all_sql_inventory.json"
    inv_seen_file_table_lock: set[tuple[str, str, str]] = set()
    file_sql_maps_cache: dict[str, dict[str, str]] = {}
    if inv_path.is_file():
        inv_doc = json.loads(inv_path.read_text(encoding="utf-8-sig"))
        for st in inv_doc.get("statements") or []:
            if st.get("direction") != "write":
                continue
            # Local-SQLite-only statements (e.g. retention_archive.py) never run on Cloud SQL PG
            if str(st.get("pg_native_status") or "") == "local_sqlite_exempt":
                continue
            rel_file = str(st.get("file") or "")
            fn = str(st.get("function") or "")
            sk = str(st.get("statement_key") or "")
            lock_raw = str(st.get("lock") or "").strip()
            fam = _extract_advisory_lock_family(lock_raw)
            st_tables = [str(t).lower() for t in (st.get("tables") or []) if str(t).lower() in known_tables]
            # Generic dynamic multi-table retention/archive sweepers (e.g. retentionExactRows 48 tables,
            # auditJsonArchive 4 tables) use row-level `FOR UPDATE`/CAS against normal table writers and
            # an advisory lock solely to serialize concurrent sweep jobs; do not impose their job mutex
            # onto normal writers of all swept tables.
            if fam is not None and bool(st.get("dynamic")) and len(st_tables) >= 4:
                continue
            snippets = lock_rule_snippets_by_file_lock.get((rel_file, lock_raw), [])
            # Resolve actual SQL text for this inventory statement from source file (so `(file, sql_contains)`
            # exemptions match ONLY real SQL text, never function names!)
            if rel_file and rel_file not in file_sql_maps_cache:
                file_sql_maps_cache[rel_file] = _resolve_file_inventory_sql_map(repo_root, rel_file, _tbd, dbt)
            real_sql = file_sql_maps_cache.get(rel_file, {}).get(sk, "")
            # Narrow to directly WRITTEN target table(s) when a matching sql_write_locks snippet
            # explicitly names `INSERT INTO <t>` / `UPDATE <t>` / `DELETE FROM <t>` (so a read-only
            # `SELECT ... FROM predictions` inside a `prediction_cold_stats_v1` insert does not
            # impose its lock onto unrelated `predictions` writers!).
            target_tbls = st_tables
            if snippets and len(st_tables) >= 2:
                written_from_snip: list[str] = []
                w_re = re.compile(
                    r"\b(?:INSERT\s+(?:OR\s+\w+\s+)?INTO|REPLACE\s+INTO|UPDATE|DELETE\s+FROM)\s+"
                    r"(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?([a-zA-Z_][a-zA-Z0-9_]*)",
                    re.IGNORECASE,
                )
                for sn in snippets:
                    for wm in w_re.finditer(sn):
                        wt = wm.group(1).lower()
                        if wt in st_tables and wt not in written_from_snip:
                            written_from_snip.append(wt)
                if written_from_snip:
                    target_tbls = written_from_snip
            for tbl in target_tbls:
                inv_seen_file_table_lock.add((rel_file, tbl, lock_raw))
                sql_for_match = real_sql or (snippets[0] if snippets else "")
                extra_sql_snips = [s for s in snippets if s and not real_sql]
                by_table.setdefault(tbl, []).append(
                    {
                        "table": tbl,
                        "file": rel_file,
                        "function": fn,
                        "statement_key": sk,
                        "lock_raw": lock_raw,
                        "lock_family": fam,
                        "sql_contains": sql_for_match,
                        "extra_snippets": extra_sql_snips,
                        "source": "inventory",
                    }
                )

    # 2. Augment with any `sql_write_locks.json` rules not already represented in inventory
    for lr in lock_rules:
        rel_file = str(lr.get("file") or "")
        sc = str(lr.get("sql_contains") or "")
        lock_raw = str(lr.get("lock") or "").strip()
        fam = _extract_advisory_lock_family(lock_raw)
        found_tbls: list[str] = []
        for m in _LOCK_TABLE_RE.finditer(sc):
            cand = m.group(1).lower()
            if cand in known_tables and cand not in found_tbls:
                found_tbls.append(cand)
        for tbl in found_tbls:
            if (rel_file, tbl, lock_raw) in inv_seen_file_table_lock:
                continue
            by_table.setdefault(tbl, []).append(
                {
                    "table": tbl,
                    "file": rel_file,
                    "function": "<sql_write_locks.json>",
                    "statement_key": None,
                    "lock_raw": lock_raw,
                    "lock_family": fam,
                    "sql_contains": sc,
                    "extra_snippets": [sc],
                    "source": "sql_write_locks",
                }
            )

    findings: list[LintFinding] = []
    for tbl, entries in sorted(by_table.items()):
        if target_tables is not None and tbl not in target_tables:
            continue
        if target_files is not None and not any(e["file"] in target_files for e in entries):
            continue

        advisory_entries = [e for e in entries if e["lock_family"] is not None]
        if not advisory_entries:
            continue

        # Distinct advisory lock families on this table
        fam_counts: dict[str, int] = {}
        for e in advisory_entries:
            fam_counts[e["lock_family"]] = fam_counts.get(e["lock_family"], 0) + 1
        distinct_fams = sorted(fam_counts.keys())
        dom_list = dbt.get(tbl, ["unknown"])
        dom = dom_list[0] if len(dom_list) == 1 else "multi_domain"

        # Case 1: Multiple DIFFERENT advisory lock names on the same table!
        if len(distinct_fams) >= 2:
            # Flag every advisory writer (unless exempted per-statement)
            for e in advisory_entries:
                if target_files is not None and e["file"] not in target_files:
                    continue
                if ex.match(
                    rule="PG009",
                    statement_key=e["statement_key"],
                    file=e["file"],
                    sql_text=e["sql_contains"],
                    extra_match_texts=e["extra_snippets"],
                ):
                    continue
                other_fams = [f for f in distinct_fams if f != e["lock_family"]]
                findings.append(
                    LintFinding(
                        rule="PG009",
                        severity="error",
                        file=e["file"],
                        function=e["function"],
                        dialect="pg",
                        domain=dom,
                        tables=(tbl,),
                        column=None,
                        parse_count=None,
                        message=(
                            f"Mismatched advisory lock names on `{tbl}`: `{e['file']}::{e['function']}` "
                            f"uses `{e['lock_family']}` while other writer(s) use {other_fams}."
                        ),
                        sql_preview=(e["sql_contains"] or f"{e['file']}::{e['function']}")[:140],
                        statement_key=e["statement_key"],
                    )
                )

        # Case 2: Table has advisory lock(s), AND another writer is `single_row` or unlocked (`""`)
        unprotected = [e for e in entries if e["lock_family"] is None and not _is_row_lock_expr(e["lock_raw"])]
        for e in unprotected:
            if target_files is not None and e["file"] not in target_files:
                continue
            if ex.match(
                rule="PG009",
                statement_key=e["statement_key"],
                file=e["file"],
                sql_text=e["sql_contains"],
                extra_match_texts=e["extra_snippets"],
            ):
                continue
            lock_desc = e["lock_raw"] or "<unlocked>"
            findings.append(
                LintFinding(
                    rule="PG009",
                    severity="error",
                    file=e["file"],
                    function=e["function"],
                    dialect="pg",
                    domain=dom,
                    tables=(tbl,),
                    column=None,
                    parse_count=None,
                    message=(
                        f"Asymmetric write lock on `{tbl}`: writer(s) hold advisory lock {distinct_fams} "
                        f"while `{e['file']}::{e['function']}` is `{lock_desc}`."
                    ),
                    sql_preview=(e["sql_contains"] or f"{e['file']}::{e['function']}")[:140],
                    statement_key=e["statement_key"],
                )
            )

    return findings


def _is_row_lock_expr(lock_raw: str) -> bool:
    return bool(re.search(r"\bFOR\s+(?:UPDATE|SHARE)\b", lock_raw or "", re.IGNORECASE))


# ---- PG010 Inventory-backed runtime DDL / PRAGMA helper ----

def _load_inventory_tracked_ddl(repo_root: Path) -> tuple[set[tuple[str, str, str]], set[str]]:
    """Return `(set_of_(file, function, verb), set_of_statement_keys)` from `all_sql_inventory.json`."""
    inv_path = repo_root / "scripts" / "cloudsql" / "all_sql_inventory.json"
    if not inv_path.is_file():
        return set(), set()
    doc = json.loads(inv_path.read_text(encoding="utf-8-sig"))
    triples: set[tuple[str, str, str]] = set()
    keys: set[str] = set()
    for st in doc.get("statements") or []:
        triples.add((str(st.get("file") or ""), str(st.get("function") or ""), str(st.get("verb") or "").upper()))
        sk = str(st.get("statement_key") or "")
        if sk:
            keys.add(sk)
    return triples, keys


# ---- PG011 Main D1 SQL Drift Check ----

def _canonicalize_d1_for_drift(sql: str) -> str:
    """Normalize D1 SQL so dynamic placeholder expansions (`?, ?, ?` vs `${placeholders}`) compare reliably."""
    s = _strip_sql_comments(sql)
    # Normalize JS `${...}` or Python `{...}` template interpolations to a single token
    s = re.sub(r"\$\{[^}]+\}", "{EXPR}", s)
    s = re.sub(r"\{[a-zA-Z0-9_.]+\}", "{EXPR}", s)
    # Normalize `IN (?, ?, ...)` to `IN ({EXPR})` so arity=2/3 matches `${placeholders}`
    s = re.sub(r"\bIN\s*\(\s*\?(?:\s*,\s*\?)+\s*\)", "IN ({EXPR})", s, flags=re.IGNORECASE)
    s = re.sub(r"\bIN\s*\(\s*\{EXPR\}\s*\)", "IN ({EXPR})", s, flags=re.IGNORECASE)
    s = re.sub(r"\s+", " ", s).strip().lower()
    s = re.sub(r"\s*([(),=])\s*", r"\1", s)
    return s


def _git_show_file(repo_root: Path, ref: str, rel_path: str) -> str | None:
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "show", f"{ref}:{rel_path}"],
            capture_output=True,
            check=False,
        )
        if proc.returncode != 0:
            return None
        return proc.stdout.decode("utf-8-sig", errors="replace").lstrip("\ufeff")
    except OSError:
        return None


def _extract_d1_canonical_set(txt: str, rel_path: str) -> tuple[set[str], str]:
    txt = txt.lstrip("\ufeff")
    extracted = (
        inv._extract_python_sql_literals(txt, rel_path)
        if rel_path.endswith(".py")
        else inv._extract_ts_sql_literals(txt, rel_path)
    )
    canon_set: set[str] = set()
    for _fn, raw_sql in extracted:
        expanded = _expand_ts_const_fragments(txt, raw_sql) if not rel_path.endswith(".py") else raw_sql
        if is_pg_native_sql(expanded):
            continue
        c = _canonicalize_d1_for_drift(expanded)
        if len(c) >= 12:
            canon_set.add(c)
    return canon_set, _canonicalize_d1_for_drift(txt)


def _git_merge_base(repo_root: Path, ref_a: str, ref_b: str = "HEAD") -> str | None:
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "merge-base", ref_a, ref_b],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            return None
        return proc.stdout.strip() or None
    except OSError:
        return None


def _template_pattern_matches(template_canon: str, concrete_canon: str) -> bool:
    """Linear-time O(N) matcher for a canonicalized template containing `{expr}` vs concrete SQL.

    Zero regex backtracking; prevents `in({expr})` from falsely matching `in(select ... json_each(...))`.
    """
    if "{expr}" not in template_canon:
        return template_canon == concrete_canon
    # Guard: if concrete has `json_each` and template does NOT (or vice versa), it's real semantic drift!
    if ("json_each" in concrete_canon) != ("json_each" in template_canon):
        return False
    # Linear-time anchor scan: split on `{expr}` and match every literal segment in order
    segs = template_canon.split("{expr}")
    pos = 0
    for idx, seg in enumerate(segs):
        if not seg:
            continue
        if idx == 0:
            if not concrete_canon.startswith(seg):
                return False
            pos = len(seg)
            continue
        found = concrete_canon.find(seg, pos)
        if found < 0:
            return False
        # Check what `{expr}` matched between previous segment and this segment
        matched_hole = concrete_canon[pos:found]
        prev_seg = segs[idx - 1]
        if prev_seg.endswith("in(") and seg.startswith(")"):
            # `in({expr})` MUST ONLY match placeholder list (`?`, `?,?`, or `{expr}`), NEVER a subquery!
            if not re.fullmatch(r"\?(?:,\?)*|\{expr\}", matched_hole):
                return False
        pos = found + len(seg)
    if segs[-1] and not concrete_canon.endswith(segs[-1]):
        return False
    return True


def _d1_matches_file_literals(canon_d1: str, file_canon_set: set[str], full_file_canon: str) -> bool:
    if not canon_d1:
        return True
    if canon_d1 in file_canon_set:
        return True
    if "{expr}" in canon_d1:
        for cand in file_canon_set:
            if _template_pattern_matches(canon_d1, cand):
                return True
    for cand in file_canon_set:
        if "{expr}" in cand and _template_pattern_matches(cand, canon_d1):
            return True
    if len(canon_d1) >= 16 and canon_d1 in full_file_canon:
        return True
    return False


def lint_d1_main_drift(
    repo_root: Path,
    catalog_specs: Iterable[CatalogDualSql],
    *,
    main_ref: str = "origin/main",
    exemptions: ExemptionRegistry | None = None,
    rules: set[str] | None = None,
) -> list[LintFinding]:
    """PG011: detect dual-SQL catalog pairs whose paired D1 SQL drifted from `main_ref`.

    Uses `merge-base(main_ref, HEAD)` to distinguish genuine `main` drift (where `main_ref`
    modified or removed a D1 query after the branch forked, e.g. PR #929 F2 / PR #930 F3)
    from brand-new queries legitimately introduced on the branch itself (zero false positives).
    Also flags when a catalog hardcodes stale D1 SQL that no longer exists in `main_ref` after
    `main_ref` changed that file.
    """
    if rules is not None and "PG011" not in rules:
        return []
    ex = exemptions or ExemptionRegistry([])
    tbd, dbt = inv.load_all_domain_tables(repo_root)
    mb_sha = _git_merge_base(repo_root, main_ref, "HEAD")
    main_sha_proc = subprocess.run(
        ["git", "-C", str(repo_root), "rev-parse", "--verify", main_ref],
        capture_output=True,
        text=True,
        check=False,
    )
    main_sha = main_sha_proc.stdout.strip() if main_sha_proc.returncode == 0 else None

    # Fast pre-filter: if `main_ref` exists, ask git which files actually differ between `main_ref` and
    # working tree (and between `merge-base` and `main_ref`). Files completely unchanged between `main_ref`
    # and working tree cannot have D1 drift!
    diff_vs_main: set[str] | None = None
    if main_sha:
        dp = subprocess.run(
            ["git", "-C", str(repo_root), "diff", "--name-only", main_ref],
            capture_output=True,
            text=True,
            check=False,
        )
        if dp.returncode == 0:
            diff_vs_main = {line.strip() for line in dp.stdout.splitlines() if line.strip()}

    base_cache: dict[str, tuple[set[str], str] | None] = {}
    head_cache: dict[str, tuple[set[str], str] | None] = {}
    mb_cache: dict[str, tuple[set[str], str] | None] = {}
    findings: list[LintFinding] = []

    for spec in catalog_specs:
        if spec.is_fragment or spec.is_guard_abort:
            continue
        if not spec.d1_sql or not spec.file:
            continue
        if diff_vs_main is not None and spec.file not in diff_vs_main:
            continue
        if spec.file not in base_cache:
            base_txt = _git_show_file(repo_root, main_ref, spec.file)
            base_cache[spec.file] = _extract_d1_canonical_set(base_txt, spec.file) if base_txt is not None else None
        if spec.file not in head_cache:
            head_path = repo_root / spec.file
            head_txt = head_path.read_text(encoding="utf-8-sig") if head_path.is_file() else None
            head_cache[spec.file] = _extract_d1_canonical_set(head_txt, spec.file) if head_txt is not None else None
        if mb_sha and spec.file not in mb_cache:
            mb_txt = _git_show_file(repo_root, mb_sha, spec.file)
            mb_cache[spec.file] = _extract_d1_canonical_set(mb_txt, spec.file) if mb_txt is not None else None

        base_cached = base_cache[spec.file]
        head_cached = head_cache[spec.file]
        if base_cached is None or head_cached is None:
            continue
        base_set, base_full = base_cached
        head_set, head_full = head_cached

        canon_d1 = _canonicalize_d1_for_drift(spec.d1_sql)
        if _d1_matches_file_literals(canon_d1, base_set, base_full):
            continue

        # Check whether `main_ref` itself moved ahead of `merge-base(main_ref, HEAD)` on this file.
        # Only a change made on `main_ref` after the fork is drift. A D1 SQL that this branch itself
        # changes (together with its PG pair) is a normal edit and must pass.
        mb_cached = mb_cache.get(spec.file) if mb_sha else None
        if mb_sha and main_sha and mb_sha == main_sha:
            continue
        elif mb_cached is not None:
            mb_set, _mb_full = mb_cached
            # D1 literals that `main_ref` removed or modified since `merge-base`!
            if not (mb_set - base_set):
                continue

        drifted_from_main = head_set - base_set
        if not drifted_from_main and head_set == base_set:
            continue

        unchanged_set = head_set & base_set
        if _d1_matches_file_literals(canon_d1, unchanged_set, ""):
            continue
        if not _d1_matches_file_literals(canon_d1, drifted_from_main, ""):
            spec_norm = inv._normalize_sql_whitespace(spec.d1_sql)
            _, _, spec_tbls, _ = inv._extract_tables_and_domains(spec.file, spec_norm, tbd, dbt)
            changed_d1_union = drifted_from_main | (base_set - head_set)
            changed_tbls: set[str] = set()
            for cs in changed_d1_union:
                _, _, ctbls, _ = inv._extract_tables_and_domains(spec.file, cs, tbd, dbt)
                changed_tbls.update(ctbls)
            if spec_tbls and changed_tbls and not (set(spec_tbls) & changed_tbls):
                continue

        if ex.match(
            rule="PG011",
            statement_key=spec.statement_key,
            file=spec.file,
            sql_text=spec.d1_sql,
            extra_match_texts=[spec.pg_sql],
        ):
            continue
        norm_d1 = inv._normalize_sql_whitespace(spec.d1_sql)
        domain, _, tables, _ = inv._extract_tables_and_domains(spec.file, norm_d1, tbd, dbt)
        findings.append(
            LintFinding(
                rule="PG011",
                severity="error",
                file=spec.file,
                function=spec.function or spec.symbol,
                dialect="pg",
                domain=domain if domain != "unclassified" else spec.domain,
                tables=tuple(tables),
                column=None,
                parse_count=None,
                message=(
                    f"[{spec.statement_key}] Paired D1 SQL in catalog `{spec.catalog}` drifted from "
                    f"`{main_ref}:{spec.file}` (D1 query was changed or removed on {main_ref}; rebase & update PG SQL)."
                ),
                sql_preview=norm_d1[:140] + ("..." if len(norm_d1) > 140 else ""),
                statement_key=spec.statement_key,
            )
        )
    return findings


# ---- Core per-statement & per-pair linting ----

def lint_sql_statement(
    *,
    sql: str,
    rel_path: str,
    function: str,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
    rules: set[str] | None = None,
    exemptions: ExemptionRegistry | None = None,
    statement_key: str | None = None,
    schema_unique_keys: dict[str, list[tuple[str, ...]]] | None = None,
    tracked_ddl_triples: set[tuple[str, str, str]] | None = None,
    check_pg_standalone_rules: bool = False,
) -> list[LintFinding]:
    """Lint a single SQL statement against PG001, PG002, PG010 (and optionally PG006/PG008 on PG SQL)."""
    findings: list[LintFinding] = []
    ex = exemptions or ExemptionRegistry([])
    norm = inv._normalize_sql_whitespace(sql)
    if len(norm) < 12:
        return findings

    is_pg = is_pg_native_sql(sql)
    dialect = "pg" if is_pg else "d1"
    domain, _, tables, _ = inv._extract_tables_and_domains(rel_path, norm, tables_by_domain, domains_by_table)
    preview = norm[:140] + ("..." if len(norm) > 140 else "")
    no_strings = _SINGLE_QUOTED_RE.sub("''", _strip_sql_comments(sql))

    def _exempt(rule: str) -> bool:
        return (
            ex.match(
                rule=rule,
                statement_key=statement_key,
                file=rel_path,
                sql_text=sql,
                extra_match_texts=[norm],
            )
            is not None
        )

    # PG001: repeated JSON text-column parse
    if rules is None or "PG001" in rules:
        counts = count_json_column_parses(sql)
        for col, cnt in sorted(counts.items()):
            if cnt >= 2 and not _exempt("PG001"):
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
                        statement_key=statement_key,
                    )
                )

    # PG002: SQLite-only syntax leaking into PG-native SQL (sv_compat.* explicitly excluded)
    if is_pg and (rules is None or "PG002" in rules):
        for label, pat in _PG_SQLITE_LEAK_PATTERNS:
            if pat.search(no_strings) and not _exempt("PG002"):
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
                        statement_key=statement_key,
                    )
                )

    # PG008 standalone on PG SQL: `sv_compat.julianday(sv_compat.sqlite_datetime(...))`
    if is_pg and check_pg_standalone_rules and (rules is None or "PG008" in rules):
        pg8_msg = check_pg008_julianday_truncation(None, sql)
        if pg8_msg and not _exempt("PG008"):
            findings.append(
                LintFinding(
                    rule="PG008",
                    severity="error",
                    file=rel_path,
                    function=function,
                    dialect="pg",
                    domain=domain,
                    tables=tuple(tables),
                    column=None,
                    parse_count=None,
                    message=pg8_msg,
                    sql_preview=preview,
                    statement_key=statement_key,
                )
            )

    # PG006 standalone on PG SQL (when scanning PG statements directly)
    if is_pg and check_pg_standalone_rules and schema_unique_keys is not None and (rules is None or "PG006" in rules):
        for msg in check_pg006_order_by(sql, schema_unique_keys):
            if not _exempt("PG006"):
                findings.append(
                    LintFinding(
                        rule="PG006",
                        severity="error",
                        file=rel_path,
                        function=function,
                        dialect="pg",
                        domain=domain,
                        tables=tuple(tables),
                        column=None,
                        parse_count=None,
                        message=msg,
                        sql_preview=preview,
                        statement_key=statement_key,
                    )
                )

    # PG010: local-only SQLite table leak in PG SQL OR runtime DDL/PRAGMA
    if rules is None or "PG010" in rules:
        if is_pg:
            for ltbl in sorted(_LOCAL_ONLY_SQLITE_TABLES):
                if re.search(rf"\b{re.escape(ltbl)}\b", no_strings, re.IGNORECASE) and not _exempt("PG010"):
                    findings.append(
                        LintFinding(
                            rule="PG010",
                            severity="error",
                            file=rel_path,
                            function=function,
                            dialect="pg",
                            domain=domain,
                            tables=tuple(tables),
                            column=None,
                            parse_count=None,
                            message=f"Local-SQLite-only table `{ltbl}` must never be translated to PG SQL.",
                            sql_preview=preview,
                            statement_key=statement_key,
                        )
                    )
            ddl_m = _RUNTIME_DDL_OR_PRAGMA_RE.search(no_strings)
            if ddl_m and not _exempt("PG010"):
                findings.append(
                    LintFinding(
                        rule="PG010",
                        severity="error",
                        file=rel_path,
                        function=function,
                        dialect="pg",
                        domain=domain,
                        tables=tuple(tables),
                        column=None,
                        parse_count=None,
                        message=f"Runtime DDL/PRAGMA `{ddl_m.group(0).strip()}` is forbidden in PG-native runtime SQL.",
                        sql_preview=preview,
                        statement_key=statement_key,
                    )
                )
        elif tracked_ddl_triples is not None:
            ddl_m = _RUNTIME_DDL_OR_PRAGMA_RE.search(no_strings)
            if ddl_m:
                verb_m = re.match(r"^\s*([A-Za-z]+)", norm)
                verb = verb_m.group(1).upper() if verb_m else ""
                is_tracked = (
                    (rel_path, function, verb) in tracked_ddl_triples
                    or any(f == rel_path and v == verb for f, _fn, v in tracked_ddl_triples)
                )
                if not is_tracked and not _exempt("PG010"):
                    findings.append(
                        LintFinding(
                            rule="PG010",
                            severity="warning",
                            file=rel_path,
                            function=function,
                            dialect="d1",
                            domain=domain,
                            tables=tuple(tables),
                            column=None,
                            parse_count=None,
                            message=(
                                f"Untracked runtime DDL/PRAGMA `{ddl_m.group(0).strip()}` in `{rel_path}::{function}` "
                                "absent from `all_sql_inventory.json`."
                            ),
                            sql_preview=preview,
                            statement_key=statement_key,
                        )
                    )

    return findings


def lint_dual_sql_pair(
    *,
    statement_key: str,
    d1_sql: str,
    pg_sql: str,
    rel_path: str,
    function: str,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
    repo_root: Path | None = None,
    schema_unique_keys: dict[str, list[tuple[str, ...]]] | None = None,
    caller_uses_last_row_id: bool | None = None,
    table_unique_cols: set[str] | None = None,
    rules: set[str] | None = None,
    exemptions: ExemptionRegistry | None = None,
    is_fragment: bool = False,
) -> list[LintFinding]:
    """Lint a `(d1_sql, pg_sql)` migration pair against PG001/PG002/PG004/PG005/PG006/PG007/PG008/PG010."""
    ex = exemptions or ExemptionRegistry([])
    root = repo_root or REPO_ROOT
    uk_map = schema_unique_keys if schema_unique_keys is not None else load_schema_unique_keys(root)

    raw: list[LintFinding] = []
    raw.extend(
        lint_sql_statement(
            sql=pg_sql,
            rel_path=rel_path,
            function=function,
            tables_by_domain=tables_by_domain,
            domains_by_table=domains_by_table,
            rules=rules,
            exemptions=ex,
            statement_key=statement_key,
            schema_unique_keys=uk_map,
            check_pg_standalone_rules=False,  # PG006/PG008 handled below with full pair context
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
        if ex.match(
            rule=rule,
            statement_key=statement_key,
            file=rel_path,
            sql_text=pg_sql,
            extra_match_texts=[norm_pg, d1_sql],
        ):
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
                statement_key=statement_key,
            )
        )

    # PG004: D1 json_patch translated to shallow `||`
    if _D1_JSON_PATCH_RE.search(d1_clean) and _PG_JSONB_CONCAT_RE.search(pg_clean) and not _PG_RECURSIVE_JSON_PATCH_RE.search(pg_clean):
        _add("PG004", "D1 `json_patch()` translated to shallow PG `||`; must use recursive RFC 7396 merge.")

    # PG005: caller uses last_row_id/lastrowid without RETURNING (auto-inspected from source file!)
    if (rules is None or "PG005" in rules) and re.match(r"^\s*(?:WITH\b[\s\S]*?)?\bINSERT\b", pg_clean.strip(), re.IGNORECASE):
        uses_lrid = (
            caller_uses_last_row_id
            if caller_uses_last_row_id is not None
            else detect_caller_uses_last_row_id(root, rel_path, d1_sql, function_hint=function)
        )
        if uses_lrid and not _PG_RETURNING_RE.search(pg_clean):
            _add("PG005", "Caller relies on `last_row_id`/`lastrowid` but PG INSERT lacks `RETURNING`.")

    # PG006: schema-backed per-clause ORDER BY uniqueness check (skip pure SQL predicate fragments)
    if not is_fragment and (rules is None or "PG006" in rules):
        for msg in check_pg006_order_by(pg_sql, uk_map, table_unique_cols_override=table_unique_cols):
            _add("PG006", msg)

    # PG007: parenthesis-balanced D1 2+-arg scalar MAX/MIN translated to unsafe PG GREATEST/LEAST
    if (
        (rules is None or "PG007" in rules)
        and has_d1_multi_arg_max_min(d1_sql)
        and has_unsafe_pg_greatest_least(
            pg_sql,
            tables=tables,
            not_null_by_table=load_schema_not_null_cols(root),
        )
    ):
        _add(
            "PG007",
            "D1 scalar multi-arg MAX/MIN translated to PG GREATEST/LEAST "
            "(diverges when either arg is NULL; use CASE WHEN ... IS NULL).",
        )

    # PG008: parenthesis-balanced julianday whole-second truncation check
    if rules is None or "PG008" in rules:
        pg8_msg = check_pg008_julianday_truncation(d1_sql, pg_sql)
        if pg8_msg:
            _add("PG008", pg8_msg)

    return raw


# ---- Catalog Auto-Discovery (NO hardcoded ng/p0!) ----

def discover_catalog_modules(repo_root: Path) -> dict[str, Path]:
    """Auto-discover all `scripts/cloudsql/*_sql_catalog.py` modules in `repo_root`."""
    cs_dir = repo_root / "scripts" / "cloudsql"
    if not cs_dir.is_dir():
        return {}
    out: dict[str, Path] = {}
    for p in sorted(cs_dir.glob("*_sql_catalog.py")):
        out[p.stem] = p
    return out


def _resolve_catalog_selection(repo_root: Path, requested: Iterable[str]) -> list[tuple[str, Path]]:
    """Resolve CLI `--catalog` names (`all`, short aliases like `p0`/`ng`, or stem/substring)."""
    discovered = discover_catalog_modules(repo_root)
    alias_map = {
        "p0": "p0_pilot_sql_catalog",
        "ng": "p1_learning_ng_sql_catalog",
    }
    selected: list[tuple[str, Path]] = []
    seen: set[str] = set()
    for raw in requested:
        key = raw.strip().lower()
        if key == "all":
            for stem, path in discovered.items():
                if stem not in seen:
                    seen.add(stem)
                    selected.append((stem, path))
            continue
        target_stem = alias_map.get(key, key)
        if target_stem in discovered:
            if target_stem not in seen:
                seen.add(target_stem)
                selected.append((target_stem, discovered[target_stem]))
            continue
        # Substring / prefix match against discovered stems
        matches = [(s, p) for s, p in discovered.items() if key in s.lower()]
        if not matches:
            raise ValueError(
                f"Unknown catalog {raw!r}. Available catalogs in {repo_root / 'scripts/cloudsql'}: "
                f"{sorted(discovered.keys())}"
            )
        for s, p in matches:
            if s not in seen:
                seen.add(s)
                selected.append((s, p))
    return selected


def _normalize_catalog_entry(catalog_name: str, map_key: str, spec: Any) -> CatalogDualSql | None:
    d1_sql = getattr(spec, "d1_sql", None)
    pg_sql = getattr(spec, "pg_sql", None)
    rel_file = getattr(spec, "file", None)
    if not isinstance(pg_sql, str) or not pg_sql.strip():
        return None
    if not isinstance(d1_sql, str):
        d1_sql = ""
    if not isinstance(rel_file, str):
        rel_file = ""

    stmt_key = (
        getattr(spec, "inventory_key", None)
        or getattr(spec, "statement_key", None)
        or getattr(spec, "statement_id", None)
        or map_key
    )
    case_key = getattr(spec, "case_key", None) or map_key
    fn = (
        getattr(spec, "function", None)
        or getattr(spec, "entry_name", None)
        or getattr(spec, "symbol", None)
        or getattr(spec, "pg_symbol", None)
        or getattr(spec, "export_const", None)
        or ""
    )
    sym = (
        getattr(spec, "pg_symbol", None)
        or getattr(spec, "symbol", None)
        or getattr(spec, "export_const", None)
        or ""
    )
    return CatalogDualSql(
        catalog=catalog_name,
        statement_key=str(stmt_key),
        case_key=str(case_key),
        file=rel_file,
        function=str(fn),
        symbol=str(sym),
        domain=str(getattr(spec, "domain", "unknown")),
        direction=str(getattr(spec, "direction", "read")),
        d1_sql=d1_sql,
        pg_sql=pg_sql,
        is_fragment=bool(getattr(spec, "is_fragment", False)),
        is_system_meta=bool(getattr(spec, "is_system_meta", False)),
        is_guard_abort=bool(getattr(spec, "is_guard_abort", False)),
    )


def load_catalog_specs(repo_root: Path, catalog_path: Path) -> list[CatalogDualSql]:
    """Dynamically load a `*_sql_catalog.py` module from `repo_root` and normalize all its DualSql entries."""
    cs_dir = str(repo_root / "scripts" / "cloudsql")
    added_path = False
    prev_inv = sys.modules.get("inventory_all_sql")
    if cs_dir not in sys.path:
        sys.path.insert(0, cs_dir)
        added_path = True
    # When scanning an external --repo-root, bind `inventory_all_sql` to that repo's copy if present
    ext_inv_path = repo_root / "scripts" / "cloudsql" / "inventory_all_sql.py"
    swapped_inv = False
    try:
        if repo_root.resolve() != REPO_ROOT.resolve() and ext_inv_path.is_file():
            inv_spec = importlib.util.spec_from_file_location("inventory_all_sql", str(ext_inv_path))
            if inv_spec is not None and inv_spec.loader is not None:
                inv_mod = importlib.util.module_from_spec(inv_spec)
                sys.modules["inventory_all_sql"] = inv_mod
                inv_spec.loader.exec_module(inv_mod)
                swapped_inv = True
        mod_name = f"_pg_lint_cat_{catalog_path.stem}_{abs(hash(str(catalog_path.resolve())))}"
        spec_obj = importlib.util.spec_from_file_location(mod_name, str(catalog_path))
        if spec_obj is None or spec_obj.loader is None:
            raise RuntimeError(f"Unable to load catalog module {catalog_path}")
        mod = importlib.util.module_from_spec(spec_obj)
        sys.modules[mod_name] = mod
        spec_obj.loader.exec_module(mod)

        # Find primary loader(s): `load_all_*_dual_sql`, `load_all_*_sql_pairs`, `load_*_dual_sql`
        # plus optional `load_*_secondary_variants`
        loader_names: list[str] = []
        for attr in sorted(dir(mod)):
            if not callable(getattr(mod, attr)):
                continue
            if re.fullmatch(r"load_(?:all_)?[a-z0-9_]+_(?:dual_sql|sql_pairs)", attr):
                loader_names.append(attr)
        for attr in sorted(dir(mod)):
            if callable(getattr(mod, attr)) and re.fullmatch(r"load_[a-z0-9_]+_secondary_variants", attr):
                loader_names.append(attr)

        if not loader_names:
            raise RuntimeError(f"No dual-SQL loader function found in {catalog_path}")

        out: list[CatalogDualSql] = []
        seen_cases: set[str] = set()
        for lname in loader_names:
            fn = getattr(mod, lname)
            result = fn(repo_root)
            if not isinstance(result, dict):
                continue
            for k, v in sorted(result.items()):
                norm_entry = _normalize_catalog_entry(catalog_path.stem, str(k), v)
                if norm_entry is None:
                    continue
                dedup = f"{norm_entry.case_key}|{norm_entry.file}|{norm_entry.pg_sql}"
                if dedup in seen_cases:
                    continue
                seen_cases.add(dedup)
                out.append(norm_entry)
        return out
    finally:
        if swapped_inv and prev_inv is not None:
            sys.modules["inventory_all_sql"] = prev_inv
        if added_path and cs_dir in sys.path:
            sys.path.remove(cs_dir)


# ---- File & Repo Scanning ----

def lint_file(
    path: Path,
    repo_root: Path,
    *,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
    dialect_filter: str = "all",
    rules: set[str] | None = None,
    exemptions: ExemptionRegistry | None = None,
    schema_unique_keys: dict[str, list[tuple[str, ...]]] | None = None,
    tracked_ddl_triples: set[tuple[str, str, str]] | None = None,
    check_pg_standalone_rules: bool = False,
) -> list[LintFinding]:
    ex = exemptions or ExemptionRegistry([])
    rel = path.relative_to(repo_root).as_posix()
    txt = path.read_text(encoding="utf-8-sig").lstrip("\ufeff")
    extracted = (
        inv._extract_python_sql_literals(txt, rel)
        if path.suffix == ".py"
        else inv._extract_ts_sql_literals(txt, rel)
    )

    findings: list[LintFinding] = []
    pg_lock_stmts: list[tuple[str, str]] = []
    has_lock_timeout = bool(_PG_LOCK_TIMEOUT_RE.search(txt))
    # Also check if file calls a shared locked-transaction helper that enforces `SET LOCAL lock_timeout`
    uses_shared_lock_helper = bool(re.search(r"\broutedLockedExecute\b|\bwith_pg_advisory_lock\b", txt))
    # Track already-seen normalized SQL solely so the raw-literal fallback loop below does not double-report DDL.
    # Distinct SQL occurrences in `extracted` are intentionally preserved so multiset CI diff catches a 2nd bad SQL!
    seen_stmt_fingerprints: set[tuple[str, str, str]] = set()

    for fn_name, raw_sql in extracted:
        expanded = _expand_ts_const_fragments(txt, raw_sql) if path.suffix != ".py" else raw_sql
        is_pg = is_pg_native_sql(expanded)
        if is_pg and _PG_LOCK_RE.search(expanded):
            pg_lock_stmts.append((fn_name, expanded))
        if dialect_filter == "pg" and not is_pg:
            continue
        if dialect_filter == "d1" and is_pg:
            continue
        norm = inv._normalize_sql_whitespace(expanded)
        fp = (fn_name, "pg" if is_pg else "d1", norm)
        seen_stmt_fingerprints.add(fp)
        findings.extend(
            lint_sql_statement(
                sql=expanded,
                rel_path=rel,
                function=fn_name,
                tables_by_domain=tables_by_domain,
                domains_by_table=domains_by_table,
                rules=rules,
                exemptions=ex,
                schema_unique_keys=schema_unique_keys,
                tracked_ddl_triples=tracked_ddl_triples,
                check_pg_standalone_rules=check_pg_standalone_rules,
            )
        )

    # Also extract raw string literals to catch standalone `SELECT pg_advisory_xact_lock(...)` (PG003)
    # and runtime DDL / PRAGMA literals (`CREATE TABLE`, `ALTER TABLE`, `PRAGMA ...`) skipped by
    # `inv._looks_like_sql` (PG010).
    raw_string_literals: list[str] = []
    if path.suffix == ".py":
        try:
            tree = ast.parse(txt)
            for node in ast.walk(tree):
                if isinstance(node, ast.Constant) and isinstance(node.value, str) and len(node.value) >= 12:
                    raw_string_literals.append(node.value)
        except SyntaxError:
            pass
    else:
        for _s, _e, content in _extract_ts_string_spans(txt):
            if len(content) >= 12:
                raw_string_literals.append(content)

    for lit in raw_string_literals:
        if not pg_lock_stmts and re.search(r"\bSELECT\s+pg_advisory_xact_lock\s*\(", lit, re.IGNORECASE):
            pg_lock_stmts.append(("<module>", lit.strip()))
        # Check PG010 runtime DDL/PRAGMA on standalone literals skipped by inv._looks_like_sql
        if (rules is None or "PG010" in rules) and _RUNTIME_DDL_OR_PRAGMA_RE.search(lit):
            norm_lit = inv._normalize_sql_whitespace(lit)
            # Only consider actual SQL statements (not prose/docstrings mentioning CREATE TABLE)
            if not re.match(
                r"^(?:CREATE\s+(?:TEMP\s+|TEMPORARY\s+|UNIQUE\s+)?(?:TABLE|INDEX|TRIGGER|VIEW)\b"
                r"|ALTER\s+(?:TABLE|INDEX|TRIGGER|VIEW)\b"
                r"|PRAGMA\s+[a-zA-Z_][a-zA-Z0-9_]*"
                r"|SELECT\b[\s\S]*\bpragma_[a-zA-Z_][a-zA-Z0-9_]*)",
                norm_lit,
                re.IGNORECASE,
            ):
                continue
            lit_is_pg = is_pg_native_sql(lit)
            if dialect_filter == "pg" and not lit_is_pg:
                continue
            if dialect_filter == "d1" and lit_is_pg:
                continue
            fp_lit = ("<literal>", "pg" if lit_is_pg else "d1", norm_lit)
            if fp_lit in seen_stmt_fingerprints or any(fp[2] == norm_lit for fp in seen_stmt_fingerprints):
                continue
            seen_stmt_fingerprints.add(fp_lit)
            findings.extend(
                lint_sql_statement(
                    sql=lit,
                    rel_path=rel,
                    function="<literal>",
                    tables_by_domain=tables_by_domain,
                    domains_by_table=domains_by_table,
                    rules={"PG010"},
                    exemptions=ex,
                    schema_unique_keys=schema_unique_keys,
                    tracked_ddl_triples=tracked_ddl_triples,
                    check_pg_standalone_rules=False,
                )
            )

    if (
        pg_lock_stmts
        and not has_lock_timeout
        and not uses_shared_lock_helper
        and dialect_filter in ("all", "pg")
        and (rules is None or "PG003" in rules)
    ):
        # Emit per-statement (and allow per-statement exemption via file + sql_contains!)
        emitted_pg003 = False
        for fn_name, lock_sql in pg_lock_stmts:
            if ex.match(rule="PG003", file=rel, sql_text=lock_sql):
                continue
            if not emitted_pg003:
                norm_lk = inv._normalize_sql_whitespace(lock_sql)
                findings.append(
                    LintFinding(
                        rule="PG003",
                        severity="error",
                        file=rel,
                        function=fn_name,
                        dialect="pg",
                        domain="unknown",
                        tables=(),
                        column=None,
                        parse_count=None,
                        message="File declares PG advisory/row lock without a `SET LOCAL lock_timeout` guard.",
                        sql_preview=norm_lk[:140],
                    )
                )
                emitted_pg003 = True

    return findings


_LINT_EXCLUDED_PATH_RE = re.compile(r"^tools/cloudsql/")


def iter_target_files(repo_root: Path, explicit_paths: Iterable[str] | None = None) -> list[Path]:
    if explicit_paths:
        out: list[Path] = []
        for p_str in explicit_paths:
            p = Path(p_str)
            if not p.is_absolute():
                p = repo_root / p
            if p.is_file():
                if p.suffix in (".ts", ".tsx", ".js", ".mjs", ".py"):
                    rel = p.relative_to(repo_root).as_posix()
                    if not inv.EXCLUDED_PATH_RE.search(rel) and not _LINT_EXCLUDED_PATH_RE.search(rel):
                        out.append(p)
            elif p.is_dir():
                for child in sorted(p.rglob("*")):
                    if child.is_file() and child.suffix in (".ts", ".tsx", ".js", ".mjs", ".py"):
                        rel = child.relative_to(repo_root).as_posix()
                        if not inv.EXCLUDED_PATH_RE.search(rel) and not _LINT_EXCLUDED_PATH_RE.search(rel):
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
            if inv.EXCLUDED_PATH_RE.search(rel) or _LINT_EXCLUDED_PATH_RE.search(rel):
                continue
            files.append(fpath)
    return files


def scan_repo(
    repo_root: Path,
    *,
    explicit_paths: Iterable[str] | None = None,
    dialect_filter: str = "all",
    rules: set[str] | None = None,
    exemptions: ExemptionRegistry | None = None,
    check_pg_standalone_rules: bool = False,
) -> dict[str, Any]:
    ex = exemptions or ExemptionRegistry([])
    tbd, dbt = inv.load_all_domain_tables(repo_root)
    uk_map = load_schema_unique_keys(repo_root)
    tracked_ddl_triples, _ = _load_inventory_tracked_ddl(repo_root)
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
                exemptions=ex,
                schema_unique_keys=uk_map,
                tracked_ddl_triples=tracked_ddl_triples,
                check_pg_standalone_rules=check_pg_standalone_rules,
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
        "schema_version": "stockvision-pg-rules-lint-v2",
        "files_scanned": len(files),
        "total_findings": len(findings),
        "by_rule": by_rule,
        "predictions_forecast_data_hits": forecast_data_hits,
        "findings": [f.to_dict() for f in findings],
    }


# ---- CI Diff-Only Gate Mode (Two-Tree Full-Scan Multiset Diff) ----

def _is_sql_relevant_path(rel_path: str) -> bool:
    """Return True if `rel_path` can affect SQL lint rules, catalogs, schemas, locks, or exemptions."""
    p = rel_path.replace("\\", "/").lstrip("./")
    if not p:
        return False
    if p.endswith(".sql"):
        return True
    if p.startswith(("tools/cloudsql/", "scripts/cloudsql/", "worker/domain-schemas/", "worker/migrations/")):
        return True
    if (
        any(p.startswith(sr.rstrip("/") + "/") for sr in inv.SCAN_ROOTS)
        and Path(p).suffix in (".ts", ".tsx", ".js", ".mjs", ".py")
        and not inv.EXCLUDED_PATH_RE.search(p)
    ):
        return True
    return False


def _git_changed_files(repo_root: Path, base_ref: str, *, include_deleted: bool = False) -> list[str]:
    filt = "ACDMR" if include_deleted else "ACMR"
    proc = subprocess.run(
        ["git", "-C", str(repo_root), "diff", "--name-only", f"--diff-filter={filt}", base_ref],
        capture_output=True,
        text=True,
        check=True,
    )
    changed = {line.strip() for line in proc.stdout.splitlines() if line.strip()}
    # Also include untracked working-tree files (for local dev / uncommitted tests)
    untracked = subprocess.run(
        ["git", "-C", str(repo_root), "ls-files", "--others", "--exclude-standard"],
        capture_output=True,
        text=True,
        check=False,
    )
    if untracked.returncode == 0:
        for line in untracked.stdout.splitlines():
            if line.strip():
                changed.add(line.strip())
    return sorted(changed)


def _finding_multiset_key(f: dict[str, Any]) -> tuple[str, str, str, str, str]:
    """Multiset key per Claude CR F1: (rule, file, statement_key, message, sql_prefix)."""
    return (
        str(f.get("rule") or ""),
        str(f.get("file") or ""),
        str(f.get("statement_key") or ""),
        str(f.get("message") or ""),
        str(f.get("sql_preview") or "")[:80],
    )


def _finding_rename_key(f: dict[str, Any]) -> tuple[Any, ...]:
    """Same SQL after its function was renamed or its file moved (statement_key, file and message change)."""
    return (f.get("rule"), tuple(f.get("tables") or ()), f.get("column"), f.get("sql_preview"))


def _finding_dict_stable_id(f: dict[str, Any]) -> str:
    key_part = f.get("statement_key") or f"{f.get('function')}:{f.get('column') or '-'}"
    return f"pg-rules-lint:{f.get('rule')}:{f.get('file')}:{key_part}"


def run_ci_diff_gate(
    repo_root: Path,
    *,
    base_ref: str,
    exempt_path: Path,
    main_ref: str | None = None,
) -> dict[str, Any]:
    """Two-tree full-scan multiset diff vs `base_ref`: block ONLY strictly added blocking findings.

    - Skips the two-tree scan if 0 SQL-relevant files changed vs `base_ref` (SA addendum).
    - Checks out `base_ref` into a temporary detached `git worktree` (always cleaned up in `finally`),
      symlinks `worker/node_modules` into the base worktree when present, and runs THIS script in
      two parallel subprocesses doing the exact same full scan (`--dialect all --catalog all --check-locks`
      + optional `--check-main-drift`) on base and head.
    - Fails closed if either subprocess exits non-zero or emits invalid JSON.
    - Enforces `--check-unused-exemptions` and `EXEMPT_BROAD` on head.
    """
    changed = _git_changed_files(repo_root, base_ref, include_deleted=True)
    sql_changed = [rel for rel in changed if _is_sql_relevant_path(rel)]
    prod_changed = [
        rel
        for rel in changed
        if any(rel.startswith(sr.rstrip("/") + "/") for sr in inv.SCAN_ROOTS)
        and Path(rel).suffix in (".ts", ".tsx", ".js", ".mjs", ".py")
        and not inv.EXCLUDED_PATH_RE.search(rel)
    ]

    if not sql_changed:
        return {
            "schema_version": "stockvision-pg-rules-ci-diff-v2",
            "base_ref": base_ref,
            "changed_files": len(changed),
            "sql_changed_files": 0,
            "prod_changed_files": len(prod_changed),
            "skipped_non_sql": True,
            "bootstrap": False,
            "base_findings_count": 0,
            "head_findings_count": 0,
            "new_blocking_count": 0,
            "pre_existing_watchlist_count": 0,
            "new_blocking": [],
            "new_blocking_ids": [],
            "pre_existing_watchlist": [],
        }

    script_path = str(Path(__file__).resolve())
    tmp_dir = Path(tempfile.mkdtemp(prefix="pg_lint_base_wt_"))
    base_wt = tmp_dir / "wt"
    worker_nm_link = base_wt / "worker" / "node_modules"
    wt_created = False
    try:
        wt_add = subprocess.run(
            ["git", "-C", str(repo_root), "worktree", "add", "--detach", str(base_wt), base_ref],
            capture_output=True,
            text=True,
            check=False,
        )
        if wt_add.returncode != 0:
            raise RuntimeError(
                f"Failed to create temporary git worktree at {base_ref!r}: {wt_add.stderr.strip()}"
            )
        wt_created = True
        # First introduction: a base without this tool never enforced these rules (release train carrying the
        # tool together with the Cloud SQL PRs). List those findings, do not block; exemption errors still block.
        bootstrap = not (base_wt / "tools" / "cloudsql" / "pg_rules_lint.py").is_file()

        # Symlink worker/node_modules into base worktree so tsx-backed catalogs work identically on base
        head_worker_nm = repo_root / "worker" / "node_modules"
        if head_worker_nm.exists() and (base_wt / "worker").is_dir() and not worker_nm_link.exists():
            os.symlink(str(head_worker_nm.resolve()), str(worker_nm_link))

        base_exempt_candidate = base_wt / "tools" / "cloudsql" / "pg_rules_exempt.json"
        if base_exempt_candidate.is_file():
            base_exempt_path = base_exempt_candidate
        else:
            base_exempt_path = tmp_dir / "empty_exempt.json"
            base_exempt_path.write_text(
                json.dumps({"schema_version": EXEMPT_SCHEMA_VERSION, "exemptions": []}),
                encoding="utf-8",
            )

        base_cmd = [
            sys.executable,
            script_path,
            "--repo-root",
            str(base_wt),
            "--dialect",
            "all",
            "--catalog",
            "all",
            "--check-locks",
            "--allow-unused-exemptions",
            "--exempt-file",
            str(base_exempt_path),
            "--json",
        ]
        head_cmd = [
            sys.executable,
            script_path,
            "--repo-root",
            str(repo_root),
            "--dialect",
            "all",
            "--catalog",
            "all",
            "--check-locks",
            "--check-unused-exemptions",
            "--exempt-file",
            str(exempt_path),
            "--json",
        ]
        if main_ref:
            base_cmd.extend(["--check-main-drift", "--main-ref", main_ref])
            head_cmd.extend(["--check-main-drift", "--main-ref", main_ref])

        # Run base and head full scans in parallel subprocesses (same hash seed: findings must not depend on set order)
        scan_env = {**os.environ, "PYTHONHASHSEED": "0"}
        base_proc = subprocess.Popen(base_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=scan_env)
        head_proc = subprocess.Popen(head_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=scan_env)
        base_out, base_err = base_proc.communicate()
        head_out, head_err = head_proc.communicate()

        if base_proc.returncode != 0:
            raise RuntimeError(
                f"Base full-scan subprocess failed (rc={base_proc.returncode}) on {base_ref}: {base_err.strip() or base_out[:400]}"
            )
        if head_proc.returncode != 0:
            raise RuntimeError(
                f"Head full-scan subprocess failed (rc={head_proc.returncode}): {head_err.strip() or head_out[:400]}"
            )

        try:
            base_report = json.loads(base_out)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"Base full-scan emitted invalid JSON: {exc}; stderr={base_err[:300]}") from exc
        try:
            head_report = json.loads(head_out)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"Head full-scan emitted invalid JSON: {exc}; stderr={head_err[:300]}") from exc

        base_findings = list(base_report.get("findings") or [])
        head_findings = list(head_report.get("findings") or [])

        # Multiset diff: subtract exact base multiplicities from head findings!
        remaining_base = Counter(_finding_multiset_key(f) for f in base_findings)
        new_blocking: list[dict[str, Any]] = []
        pre_existing: list[dict[str, Any]] = []
        for f in head_findings:
            k = _finding_multiset_key(f)
            if remaining_base[k] > 0:
                remaining_base[k] -= 1
                pre_existing.append(f)
                continue
            is_exempt_error = f.get("rule") in ("EXEMPT_UNUSED", "EXEMPT_BROAD")
            is_blocking = is_exempt_error or (
                not bootstrap and (f.get("severity") == "error" or f.get("rule") == "PG010")
            )
            if is_blocking:
                new_blocking.append(f)
            else:
                pre_existing.append(f)

        # Rename / move: the base finding disappeared and the same SQL has it now under another name -> not new.
        gone: Counter[tuple[Any, ...]] = Counter()
        for b in base_findings:
            k = _finding_multiset_key(b)
            if remaining_base[k] > 0:
                remaining_base[k] -= 1
                gone[_finding_rename_key(b)] += 1
        still_new: list[dict[str, Any]] = []
        for f in new_blocking:
            rk = _finding_rename_key(f)
            if gone[rk] > 0:
                gone[rk] -= 1
                pre_existing.append(f)
            else:
                still_new.append(f)
        new_blocking = still_new

        return {
            "schema_version": "stockvision-pg-rules-ci-diff-v2",
            "base_ref": base_ref,
            "changed_files": len(changed),
            "sql_changed_files": len(sql_changed),
            "prod_changed_files": len(prod_changed),
            "skipped_non_sql": False,
            "bootstrap": bootstrap,
            "base_findings_count": len(base_findings),
            "head_findings_count": len(head_findings),
            "new_blocking_count": len(new_blocking),
            "pre_existing_watchlist_count": len(pre_existing),
            "new_blocking": new_blocking,
            "new_blocking_ids": sorted({_finding_dict_stable_id(f) for f in new_blocking}),
            "pre_existing_watchlist": pre_existing,
        }
    finally:
        if worker_nm_link.is_symlink():
            try:
                worker_nm_link.unlink()
            except OSError:
                pass
        if wt_created:
            subprocess.run(
                ["git", "-C", str(repo_root), "worktree", "remove", "--force", str(base_wt)],
                capture_output=True,
                check=False,
            )
            subprocess.run(
                ["git", "-C", str(repo_root), "worktree", "prune"],
                capture_output=True,
                check=False,
            )
        shutil.rmtree(tmp_dir, ignore_errors=True)


def _render_markdown(report: dict[str, Any]) -> str:
    lines = [
        f"PG Rules Lint Summary: files_scanned={report['files_scanned']} "
        f"total_findings={report['total_findings']} by_rule={report['by_rule']}",
        "",
    ]
    fc = report.get("predictions_forecast_data_hits") or []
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
        lines.append("| Rule | Dialect | Domain | Tables | Column | Count | File | Function | Message |")
        lines.append("|---|---|---|---|---|---:|---|---|---|")
        for item in report["findings"]:
            tbls = ", ".join(item["tables"]) or "-"
            col = item["column"] or "-"
            cnt = str(item["parse_count"]) if item["parse_count"] is not None else "-"
            msg = str(item["message"]).replace("|", "\\|")
            lines.append(
                f"| `{item['rule']}` | `{item['dialect']}` | `{item['domain']}` | "
                f"`{tbls}` | `{col}` | {cnt} | `{item['file']}` | `{item['function']}` | {msg} |"
            )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Lint SQL statements for Cloud SQL PostgreSQL 16 anti-patterns.")
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT, help="Repository root to scan.")
    parser.add_argument("--dialect", choices=("all", "pg", "d1"), default="all", help="Filter SQL dialect to check.")
    parser.add_argument("--rule", action="append", choices=ALL_RULE_IDS, help="Filter specific rules.")
    parser.add_argument("--disable-rule", action="append", choices=ALL_RULE_IDS, help="Disable specific rules (used for rule-disable mutation testing).")
    parser.add_argument("--path", action="append", help="Restrict scan to specific file(s) or directory(ies).")
    parser.add_argument("--exempt-file", type=Path, default=None, help="Per-statement exemptions JSON.")
    parser.add_argument("--check-locks", action="store_true", help="Run PG009 inventory + sql_write_locks.json symmetry check.")
    parser.add_argument(
        "--catalog",
        action="append",
        help="Run pair rules against dual-SQL catalog(s): `all`, `p0`, `ng`, or any `*_sql_catalog` stem/substring.",
    )
    parser.add_argument("--check-main-drift", action="store_true", help="Run PG011 D1 SQL drift check vs --main-ref.")
    parser.add_argument("--main-ref", default="origin/main", help="Git ref for PG011 D1 drift comparison.")
    parser.add_argument("--ci-base-ref", default=None, help="CI diff-only mode: block only NEW violations vs this git ref; list existing.")
    parser.add_argument("--has-sql-changes", action="store_true", help="With --ci-base-ref: exit 0 if the diff touches >= 1 SQL-relevant file, 3 if none (any other code = error).")
    parser.add_argument("--validate-exemptions-only", action="store_true", help="Validate exemption registry fail-closed and exit.")
    parser.add_argument("--check-unused-exemptions", action="store_true", help="Fail if any exemption in active scope is unused/stale.")
    parser.add_argument("--allow-unused-exemptions", action="store_true", help="Do not fail on unused exemptions.")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")
    parser.add_argument("--fail-on-hits", action="store_true", help="Exit 1 if any findings match.")
    parser.add_argument("--fail-on-pg-errors", action="store_true", help="Exit 1 if any PG-dialect error findings match.")
    args = parser.parse_args(argv)

    repo_root = args.repo_root.resolve()

    if args.has_sql_changes:
        if not args.ci_base_ref:
            print("ERROR: --has-sql-changes requires --ci-base-ref", file=sys.stderr)
            return 2
        changed = _git_changed_files(repo_root, args.ci_base_ref, include_deleted=True)
        sql_changed = [rel for rel in changed if _is_sql_relevant_path(rel)]
        return 0 if sql_changed else 3

    exempt_path = args.exempt_file if args.exempt_file is not None else (repo_root / "tools" / "cloudsql" / "pg_rules_exempt.json")
    try:
        exemptions = load_exemptions(exempt_path, repo_root=repo_root)
    except ValueError as exc:
        print(f"ERROR: invalid exemption registry ({exempt_path}): {exc}", file=sys.stderr)
        return 2

    if args.validate_exemptions_only:
        return 0

    # CI diff-only gate mode (stdout = stable failure IDs only, summary on stderr!)
    if args.ci_base_ref:
        try:
            ci_report = run_ci_diff_gate(
                repo_root,
                base_ref=args.ci_base_ref,
                exempt_path=exempt_path,
                main_ref=args.main_ref if args.check_main_drift else None,
            )
        except Exception as exc:
            print(f"ERROR: pg_rules_lint CI diff gate failed: {exc}", file=sys.stderr)
            print("pg-rules-lint:INFRA:ci-diff-gate-failed")
            return 1
        if args.as_json:
            print(json.dumps(ci_report, indent=2, ensure_ascii=False))
        else:
            print(
                f"pg_rules_lint CI diff: base={args.ci_base_ref} changed={ci_report['changed_files']} "
                f"sql_changed={ci_report['sql_changed_files']} skipped_non_sql={ci_report['skipped_non_sql']} "
                f"bootstrap={ci_report['bootstrap']} "
                f"base_findings={ci_report['base_findings_count']} head_findings={ci_report['head_findings_count']} "
                f"new_blocking={ci_report['new_blocking_count']} pre_existing_watchlist={ci_report['pre_existing_watchlist_count']}",
                file=sys.stderr,
            )
            if ci_report["pre_existing_watchlist"]:
                print("Pre-existing / D1 watchlist findings (non-blocking):", file=sys.stderr)
                for item in ci_report["pre_existing_watchlist"][:30]:
                    print(
                        f"  [watchlist] {item['rule']} {item['file']}::{item['function']} - {item['message']}",
                        file=sys.stderr,
                    )
            for fid in ci_report["new_blocking_ids"]:
                print(fid)
            for item in ci_report["new_blocking"]:
                print(
                    f"  [NEW BLOCKING] {item['rule']} {item['file']}::{item['function']} - {item['message']}",
                    file=sys.stderr,
                )
        return 1 if ci_report["new_blocking_count"] > 0 else 0

    rules = set(args.rule) if args.rule else None
    if args.disable_rule:
        base_set = rules if rules is not None else set(ALL_RULE_IDS)
        rules = base_set - set(args.disable_rule)
    file_scan_rules = {"PG001", "PG002", "PG003", "PG010"}
    if rules is None or bool(rules & file_scan_rules):
        report = scan_repo(
            repo_root,
            explicit_paths=args.path,
            dialect_filter=args.dialect,
            rules=rules,
            exemptions=exemptions,
        )
    else:
        report = {
            "schema_version": "stockvision-pg-rules-lint-v2",
            "files_scanned": 0,
            "total_findings": 0,
            "by_rule": {},
            "predictions_forecast_data_hits": [],
            "findings": [],
        }
    extra: list[LintFinding] = []
    if args.check_locks and (rules is None or "PG009" in rules):
        target_files_set = {Path(p).as_posix() for p in args.path} if args.path else None
        extra.extend(
            lint_write_locks_symmetry(
                repo_root,
                exemptions=exemptions,
                target_files=target_files_set,
                rules=rules,
            )
        )
    loaded_specs: list[CatalogDualSql] = []
    if args.catalog:
        tbd, dbt = inv.load_all_domain_tables(repo_root)
        uk_map = load_schema_unique_keys(repo_root)
        selected_cats = _resolve_catalog_selection(repo_root, args.catalog)
        for _stem, cat_path in selected_cats:
            loaded_specs.extend(load_catalog_specs(repo_root, cat_path))
        for spec in loaded_specs:
            extra.extend(
                lint_dual_sql_pair(
                    statement_key=spec.statement_key,
                    d1_sql=spec.d1_sql,
                    pg_sql=spec.pg_sql,
                    rel_path=spec.file,
                    function=spec.function,
                    tables_by_domain=tbd,
                    domains_by_table=dbt,
                    repo_root=repo_root,
                    schema_unique_keys=uk_map,
                    rules=rules,
                    exemptions=exemptions,
                    is_fragment=spec.is_fragment,
                )
            )
    if args.check_main_drift and loaded_specs and (rules is None or "PG011" in rules):
        extra.extend(
            lint_d1_main_drift(
                repo_root,
                loaded_specs,
                main_ref=args.main_ref,
                exemptions=exemptions,
                rules=rules,
            )
        )

    # Check unused/stale exemptions!
    # Enabled when explicitly requested, OR on full scan (`--catalog all` + `--check-locks` with no `--path`).
    should_check_unused = args.check_unused_exemptions or (
        not args.allow_unused_exemptions
        and not args.path
        and args.catalog is not None
        and "all" in [c.lower() for c in args.catalog]
        and args.check_locks
    )
    if should_check_unused and len(exemptions) > 0:
        active_files = {Path(p).as_posix() for p in args.path} if args.path else None
        for ue in exemptions.unused_entries(active_rules=rules, active_files=active_files):
            extra.append(
                LintFinding(
                    rule="EXEMPT_UNUSED",
                    severity="error",
                    file=ue.file or str(exempt_path.name),
                    function="<pg_rules_exempt.json>",
                    dialect="pg",
                    domain="unknown",
                    tables=(),
                    column=None,
                    parse_count=None,
                    message=f"Unused/stale exemption `{ue.key_repr()}` was never triggered (reason: {ue.reason}).",
                    sql_preview=ue.sql_contains or ue.statement_key or "",
                    statement_key=ue.statement_key,
                )
            )

    # Check broad `(file, sql_contains)` exemptions that matched >= 2 distinct statements at runtime
    for be, cnt in exemptions.broad_entries():
        extra.append(
            LintFinding(
                rule="EXEMPT_BROAD",
                severity="error",
                file=be.file or str(exempt_path.name),
                function="<pg_rules_exempt.json>",
                dialect="pg",
                domain="unknown",
                tables=(),
                column=None,
                parse_count=cnt,
                message=(
                    f"Broad exemption `{be.key_repr()}` matched {cnt} distinct statements "
                    "(must match EXACTLY 1 statement)."
                ),
                sql_preview=be.sql_contains or "",
                statement_key=be.statement_key,
            )
        )

    if extra:
        # Deduplicate catalog/extra findings ONLY against `scan_repo` findings (preferring the richer
        # catalog entry with `statement_key`), while preserving multiplicity within `scan_repo` and within `extra`.
        scan_repo_idx_by_sig: dict[tuple[str, str, str, str | None, str], int] = {}
        for idx, item in enumerate(report["findings"]):
            sig = (item["rule"], item["file"], item["dialect"], item.get("column"), item["sql_preview"])
            scan_repo_idx_by_sig.setdefault(sig, idx)
        for f in extra:
            fd = f.to_dict()
            sig = (fd["rule"], fd["file"], fd["dialect"], fd.get("column"), fd["sql_preview"])
            if sig in scan_repo_idx_by_sig:
                # Upgrade existing scan_repo finding if catalog finding carries statement_key
                prev = report["findings"][scan_repo_idx_by_sig[sig]]
                if fd.get("statement_key") and not prev.get("statement_key"):
                    report["findings"][scan_repo_idx_by_sig[sig]] = fd
                continue
            report["findings"].append(fd)
        by_rule_recalc: dict[str, int] = {}
        for item in report["findings"]:
            by_rule_recalc[item["rule"]] = by_rule_recalc.get(item["rule"], 0) + 1
        report["by_rule"] = by_rule_recalc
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
