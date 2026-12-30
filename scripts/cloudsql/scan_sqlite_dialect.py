#!/usr/bin/env python3
"""Card #683 (S0-4 r2): SQLite Dialect Audit — A10 rowid / last_row_id + A3 Complete Refresh.

Read-only static audit tool under `scripts/cloudsql/` (0 prod code edits, 0 cloud/D1 calls):
  1. Replays `worker/domain-schemas/{learning,market,paper,ops,core,execution,research}.sql`
     in-memory via `sqlite3` to resolve exact `rowid_alias`, `without_rowid`, and
     `needs_legacy_rowid` metadata for every table across all 7 domains.
  2. Uses the repo's authoritative CD & native-identity classifiers (`tools/deploy_units.py`,
     `tools/release/release.py`, `tools/release/release_admission.py`) fail-closed when present
     in a real repo checkout (with deterministic path fallback only for isolated synthetic
     test fixtures without release tooling).
  3. Scans non-test production source files under `worker/src`, `ml-controller`, `ml-service`,
     `tools`, `scripts` (strictly excluding test files and `scripts/cloudsql/`, including
     untracked non-ignored local files for pre-commit ratchet safety):
     - Classifies 100% of `\\browid\\b` hits (0 unclassified, 0 unresolved dynamic targets)
       with concrete `target_tables: [{table, domain, rowid_alias, has_rowid_alias, without_rowid}]`,
       `key_mode` (`SINGLE_*`, `UNIFORM_*`, `MIXED_KEY`, `UNRESOLVED`), concrete `pg_rewrite_sql`,
       `native_identity_hit`, and `cd_units`.
     - Inventories and classifies 100% of `last_row_id` / `last_insert_rowid` / `lastrowid`
       sites (including explicit Stage 1 SA blocker B4 on `paperSellTransaction.ts:21` atomic batch).
     - Inventories `SELECT *` / `SELECT alias.*` queries hitting tables that gain
       `legacy_rowid` and states the exact Stage 1 adapter stripping rule (strip `legacy_rowid`
       unless explicitly projected under its original name `legacy_rowid`, B5).
     - Refreshes ALL A3 SQLite dialect categories via string-literal scanning across lines
       (Python AST+tokenize incl. 3.12 f-strings; JS/TS comment-aware lexer incl. nested
       template `${...}` expressions):
         * Core A3: `indexed_by`, `insert_or_replace`, `insert_or_ignore`, `group_concat`,
           `ifnull`, `typeof`, `sum_bool_heuristic`, `sqlite_master_pragma`, `glob`,
           `json_funcs` (all `json[_*]()` + `->`/`->> '$.*'`), `date_funcs`
           (`datetime`/`date`/`time`/`strftime`/`julianday`/`unixepoch`).
         * SA F5 additions: `scalar_max_min` (2+-arg `MAX/MIN` -> `GREATEST/LEAST`),
           `instr_func` (`instr()` -> `strpos()`), `changes_func` (`changes()` -> `ROW_COUNT`),
           `cast_as_real` (`CAST(... AS REAL)` -> `DOUBLE PRECISION`),
           `like_op` (`LIKE` with per-site `needs_ilike` + rationale).
     - Builds a Stage 1 PR batching plan covering BOTH `rowid`/`last_row_id` AND mandatory
       D1-path A3 rewrites, dynamically computing `total_new_grants_required` and exact
       `native_identity_inputs` closure (F3) with explicit D1 vs `local_sqlite` attribution.
  4. Supports `--baseline <dialect_counts.json>` fail-closed ratchet mode:
     - Exits 2 on missing file, invalid JSON, mismatched `schema_version`, mismatched
       `scan_roots`, missing any `RATCHET_KEYS` entry, or non-int/negative metric value (F1).
     - Exits 1 if any tracked SQLite dialect count increases above baseline.

Default outputs (FireCuda scratch, never committed):
  - `/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/rowid_rewrite_plan.json`
  - `/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/rowid_rewrite_plan.md`
  - `/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/dialect_counts.json`
"""
from __future__ import annotations

import argparse
import ast
import datetime as dt
import io
import json
import re
import sqlite3
import subprocess
import sys
import tokenize
import warnings
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

PLAN_SCHEMA_VERSION = "cloudsql-s0-4-rowid-rewrite-plan-v2"
COUNTS_SCHEMA_VERSION = "cloudsql-s0-4-dialect-counts-v2"

DOMAINS: tuple[str, ...] = (
    "learning",
    "market",
    "paper",
    "ops",
    "core",
    "execution",
    "research",
)

DEFAULT_SCAN_ROOTS: tuple[str, ...] = (
    "worker/src",
    "ml-controller",
    "ml-service",
    "tools",
    "scripts",
)

DEFAULT_OUT_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1")

CODE_EXTENSIONS: frozenset[str] = frozenset({".ts", ".tsx", ".py", ".js", ".mjs", ".cjs"})

VALID_ROWID_CATEGORIES: frozenset[str] = frozenset(
    {
        "comment_or_var_name",
        "local_sqlite",
        "d1_only_tool",
        "keyset_cursor",
        "order_by_rowid_desc_latest",
        "tie_break",
        "where_rowid_lookup",
        "unclassified",
    }
)

# Verified local-SQLite-only modules (operate strictly on local sqlite3 / PrivatePaperStore;
# never execute against D1 or Cloud SQL PostgreSQL).
LOCAL_SQLITE_FILES: frozenset[str] = frozenset(
    {
        "ml-controller/services/retention_archive.py",
        "ml-controller/services/retention_history_keys.py",
        "ml-controller/services/native_paper_bootstrap.py",
        "ml-controller/services/native_paper_sandbox.py",
        "ml-controller/services/native_paper_state.py",
    }
)

# D1-only tools / compaction paths retired or replaced by Cloud SQL partitions (A10 / B5).
D1_ONLY_TOOL_FILES: frozenset[str] = frozenset(
    {
        "tools/d1/mk4_large_trader_prune.py",
        "tools/repair_finlab_taxonomy_owner.py",
        "worker/src/lib/auditJsonArchive.ts",
    }
)

# Historical SPEC-listed Stage 1 native identity files (retained for explicit traceability
# alongside the full dynamically computed Stage 1 native identity closure in F3).
KNOWN_STAGE1_NATIVE_IDENTITY_FILES: tuple[str, ...] = (
    "worker/src/lib/dataDomainRegistry.ts",
    "worker/src/lib/l4AccountReward.ts",
    "worker/src/lib/paperSellTransaction.ts",
    "worker/src/lib/dataQualityMonitor.ts",
    "worker/src/lib/stockIdentityMarketBridge.ts",
    "ml-controller/services/native_paper_sandbox.py",
)

# Historical Phase 1 §2 / §2b counts on origin/main 899e4b5e (2026-12-10) for delta comparison.
PHASE1_899E4B5E_BASELINE: dict[str, dict[str, Any]] = {
    "indexed_by": {
        "phase1_total": 33,
        "phase1_method": "Exact git grep across 7 domains (learning 16 + market 10 + paper 4 + ops 3)",
    },
    "insert_or_replace": {
        "phase1_total": 23,
        "phase1_method": "Per-domain SQL literal sum across 7 domains (learning 6 + 6 domains 17)",
    },
    "insert_or_ignore": {
        "phase1_total": 43,
        "phase1_method": "Per-domain SQL literal sum across 7 domains (learning 18 + 6 domains 25)",
    },
    "group_concat_ifnull_typeof": {
        "phase1_total": 7,
        "phase1_method": "Combined GROUP_CONCAT / IFNULL / typeof SQL literal sum (learning 4 + 6 domains 3)",
    },
    "sqlite_master_pragma": {
        "phase1_total": 8,
        "phase1_method": "Per-domain SQL literal sum (learning 7 + research 1; excluded local-SQLite & unattributed helpers)",
    },
    "glob": {
        "phase1_total": 4,
        "phase1_method": "6-domain SQL literal sum (market 1 + ops 3; learning not tabulated separately in §2.2)",
    },
    "json_funcs": {
        "phase1_total": 1068,
        "phase1_method": "Per-domain SQL literal sum across 7 domains (multi-domain files counted per domain)",
    },
    "date_funcs": {
        "phase1_total": 877,
        "phase1_method": "Per-domain SQL literal sum across 7 domains (multi-domain files counted per domain)",
    },
    "sum_bool_heuristic": {
        "phase1_total": None,
        "phase1_method": "Qualitative in §2.2 ('散見查詢，含 p7Streak.ts:53'); no numeric total in phase1",
    },
    "scalar_max_min": {
        "phase1_total": None,
        "phase1_method": "Not inventoried in phase1 §2b (added by S0-4 r2 F5 SA supplement)",
    },
    "instr_func": {
        "phase1_total": None,
        "phase1_method": "Not inventoried in phase1 §2b (added by S0-4 r2 F5 SA supplement)",
    },
    "changes_func": {
        "phase1_total": None,
        "phase1_method": "Not inventoried in phase1 §2b (added by S0-4 r2 F5 SA supplement)",
    },
    "cast_as_real": {
        "phase1_total": None,
        "phase1_method": "Not inventoried in phase1 §2b (added by S0-4 r2 F5 SA supplement)",
    },
    "like_op": {
        "phase1_total": None,
        "phase1_method": "Not inventoried in phase1 §2b (added by S0-4 r2 F5 SA supplement)",
    },
}

# Concrete PG rewrite guidance per A3 category.
A3_PG_REWRITE_GUIDANCE: dict[str, str] = {
    "indexed_by": "Remove `INDEXED BY <idx>` (PG does not support query-level index hints; rely on planner + EXPLAIN).",
    "insert_or_replace": "Rewrite `INSERT OR REPLACE` / `REPLACE INTO` to `INSERT INTO ... ON CONFLICT (<pk/unique>) DO UPDATE SET ...` (note: check `legacy_rowid` semantics on `finlab_backfill_runs`!).",
    "insert_or_ignore": "Rewrite `INSERT OR IGNORE` to `INSERT INTO ... ON CONFLICT DO NOTHING`.",
    "group_concat": "Rewrite `GROUP_CONCAT([DISTINCT] expr [, sep])` to `string_agg([DISTINCT] (expr)::text, sep)`.",
    "ifnull": "Rewrite `IFNULL(a, b)` to standard SQL `COALESCE(a, b)`.",
    "typeof": "Rewrite `typeof(x)` to `pg_typeof(x)` or explicit type/CASE predicate.",
    "sum_bool_heuristic": "Rewrite `SUM(<boolean_expr>)` to `SUM(CASE WHEN <boolean_expr> THEN 1 ELSE 0 END)` or `COUNT(*) FILTER (WHERE <boolean_expr>)`.",
    "sqlite_master_pragma": "On D1/PG paths, replace `sqlite_master`/`PRAGMA table_info`/`pragma_table_info` with `information_schema` or `pg_catalog` (`local_sqlite` files require 0 PG edits).",
    "glob": "Rewrite `GLOB 'pat'` / `NOT GLOB 'pat'` to anchored case-sensitive POSIX regex `~` / `!~` (translating `*`->`.*`, `?`->`.`).",
    "json_funcs": "Rewrite `json_*()` (`json_extract`/`json_set`/`json_insert`/`json_remove`/`json_array`/`json()`/etc.) and `->`/`->> '$.path'` to PG `jsonb` functions/operators (`(col::jsonb) #>> '{path}'`, `jsonb_set`, `jsonb_array_elements`, etc.) or `sv_compat` helpers.",
    "date_funcs": "Rewrite SQLite `datetime()`/`date()`/`time()`/`strftime()`/`julianday()`/`unixepoch()` to PG `now() AT TIME ZONE 'UTC'`, `to_char(...)`, `EXTRACT(EPOCH FROM ...)`, or `sv_compat.sv_julianday(...)`.",
    "scalar_max_min": "Rewrite multi-argument scalar `MAX(a, b, ...)` / `MIN(a, b, ...)` to PG `GREATEST(a, b, ...)` / `LEAST(a, b, ...)` (verify NULL semantics: PG GREATEST/LEAST ignore NULL unless all args are NULL; wrap with CASE if NULL propagation is required).",
    "instr_func": "Rewrite `instr(str, sub)` to PG `strpos(str, sub)` (1-based index, 0 when not found — identical semantics).",
    "changes_func": "On D1/PG paths, replace SQLite `changes()` with PG `GET DIAGNOSTICS v = ROW_COUNT` / writable CTE `WITH d AS (DELETE ... RETURNING 1)` count (`local_sqlite` files require 0 PG edits).",
    "cast_as_real": "Rewrite `CAST(expr AS REAL)` to `CAST(expr AS DOUBLE PRECISION)` (`float8`) — PG `real` is 32-bit `float4` and loses precision vs SQLite 64-bit IEEE-754 `REAL`.",
    "like_op": "Rewrite `LIKE` to `ILIKE` whenever pattern contains ASCII letters or is a dynamic parameter (SPEC §3.7; SQLite `LIKE` is ASCII case-insensitive while PG `LIKE` is case-sensitive). Keep `LIKE` only when pattern has no ASCII letters or LHS is already `LOWER(...)` with lowercase pattern.",
}

ROWID_WORD_RE = re.compile(r"\browid\b", re.IGNORECASE)
LAST_ROW_ID_RE = re.compile(r"\b(?:last_row_id|last_insert_rowid|lastrowid)\b", re.IGNORECASE)
SQL_KW_RE = re.compile(r"\b(?:SELECT|INSERT|UPDATE|DELETE|REPLACE|WITH)\b", re.IGNORECASE)
SQL_CLAUSE_RE = re.compile(r"\b(?:FROM|INTO|UPDATE|TABLE)\b", re.IGNORECASE)

# Categories scanned via regex over extracted string literals (excluding comments & Python docstrings).
A3_REGEX_PATTERNS: dict[str, re.Pattern[str]] = {
    "indexed_by": re.compile(r"\bINDEXED\s+BY\b", re.IGNORECASE),
    "insert_or_replace": re.compile(r"\b(?:INSERT\s+OR\s+REPLACE|REPLACE\s+INTO)\b", re.IGNORECASE),
    "insert_or_ignore": re.compile(r"\bINSERT\s+OR\s+IGNORE\b", re.IGNORECASE),
    "group_concat": re.compile(r"\bGROUP_CONCAT\s*\(", re.IGNORECASE),
    "ifnull": re.compile(r"\bIFNULL\s*\(", re.IGNORECASE),
    "typeof": re.compile(r"(?<![.\w])typeof\s*\(", re.IGNORECASE),
    "sum_bool_heuristic": re.compile(
        r"\bSUM\s*\(\s*(?:(?!CASE\b)[^()]*?(?:!=|<>|>=|<=|=|>|<|\bIS\s+(?:NOT\s+)?NULL\b|\bIN\s*\(|\bLIKE\b|\bAND\b|\bOR\b))[^)]*\)",
        re.IGNORECASE | re.DOTALL,
    ),
    "sqlite_master_pragma": re.compile(
        r"\b(?:sqlite_(?:master|schema)|PRAGMA\s+[a-z_]+|pragma_table_info\s*\()",
        re.IGNORECASE,
    ),
    "glob": re.compile(r"\b(?:NOT\s+)?GLOB\s+(?:['\"?]|\$\{|\{)", re.IGNORECASE),
    "json_funcs": re.compile(
        r"(?<!format=)(?<![.\w])\bjson(?:_[a-zA-Z0-9_]+)?\(|->>?\s*'\$[^']*'",
        re.IGNORECASE,
    ),
    # Require `(` directly after function name (no English prose space like "date (in UTC)")
    "date_funcs": re.compile(
        r"(?<![.\w])(?:datetime|date|time|strftime|julianday|unixepoch)\(",
        re.IGNORECASE,
    ),
    "instr_func": re.compile(r"(?<![.\w])instr\s*\(", re.IGNORECASE),
    "changes_func": re.compile(r"(?<![.\w])changes\s*\(\s*\)", re.IGNORECASE),
}

# Specialized balanced-paren / structured A3 categories
SCALAR_MAX_MIN_CALL_RE = re.compile(r"(?<![.\w])(MAX|MIN)\s*\(", re.IGNORECASE)
CAST_CALL_RE = re.compile(r"(?<![.\w])(CAST)\s*\(", re.IGNORECASE)
LIKE_OP_RE = re.compile(
    r"\b(NOT\s+)?LIKE\s+('(?:''|[^'])*'|\"[^\"]*\"|\?|\$\{[^}]+\}|\{[^}]+\}|[a-zA-Z_][a-zA-Z0-9_.]*\([^)]*\))",
    re.IGNORECASE,
)
JSON_ARROW_OP_RE = re.compile(r"->>?\s*'\$[^']*'", re.IGNORECASE)
JSON_EXTENDED_FN_RE = re.compile(r"\b(json(?:_(?:set|insert|remove|replace|patch|array|group_object|tree))?)\(", re.IGNORECASE)
SQL_CONTEXT_HINT_RE = re.compile(
    r"\b(?:SELECT|INSERT|UPDATE|DELETE|WHERE|SET|VALUES|ON\s+CONFLICT|COALESCE|CASE|WHEN|THEN|ELSE|FROM|EXCLUDED\.|JULIANDAY|JSON_)\b|[=?<>]|<<|\|\|",
    re.IGNORECASE,
)

ALL_A3_KEYS: tuple[str, ...] = (
    "indexed_by",
    "insert_or_replace",
    "insert_or_ignore",
    "group_concat",
    "ifnull",
    "typeof",
    "sum_bool_heuristic",
    "sqlite_master_pragma",
    "glob",
    "json_funcs",
    "date_funcs",
    "scalar_max_min",
    "instr_func",
    "changes_func",
    "cast_as_real",
    "like_op",
)

# Categories whose D1/PG hits require explicit Stage 1 SQL code rewrites (cannot run on PG as-is).
STAGE1_MANDATORY_A3_REWRITE_KEYS: frozenset[str] = frozenset(
    {
        "indexed_by",
        "insert_or_replace",
        "group_concat",
        "ifnull",
        "typeof",
        "sum_bool_heuristic",
        "sqlite_master_pragma",
        "glob",
        "scalar_max_min",
        "instr_func",
        "changes_func",
        "cast_as_real",
    }
)

# High-volume categories that may be handled either via PG sv_compat/adapter or per-query rewrites;
# still tracked per file in batching metadata (plus json_arrow_ops & like_needs_ilike are mandatory!).
STAGE1_ADAPTER_OR_CODE_A3_KEYS: frozenset[str] = frozenset(
    {
        "insert_or_ignore",
        "json_funcs",
        "date_funcs",
        "like_op",
    }
)

RATCHET_KEYS: tuple[str, ...] = (
    "rowid_sql",
    "rowid_all_lines",
    "last_row_id_sql",
    *ALL_A3_KEYS,
)


class BaselineValidationError(ValueError):
    """Raised when `--baseline` JSON fails fail-closed schema/completeness validation (exit 2)."""


def is_test_path(rel_path: str) -> bool:
    """Return True if repo-relative POSIX path is a test or test-support file."""
    low = rel_path.replace("\\", "/").lower()
    if "/tests/" in low or "/__tests__/" in low or low.startswith("tests/") or "/test/" in low:
        return True
    name = low.rsplit("/", 1)[-1]
    return (
        name.endswith(".test.ts")
        or name.endswith(".test.tsx")
        or name.endswith(".testsupport.ts")
        or name.endswith(".spec.ts")
        or name.endswith(".spec.tsx")
        or name.endswith(".test.mjs")
        or name.endswith(".test.js")
        or name.endswith("_test.py")
        or name.startswith("test_")
    )


def discover_prod_files(
    repo_root: Path,
    scan_roots: tuple[str, ...] = DEFAULT_SCAN_ROOTS,
) -> list[str]:
    """Deterministically list non-test production files (tracked + non-ignored untracked, excluding scripts/cloudsql/)."""
    roots_norm = tuple(r.strip("/").replace("\\", "/") for r in scan_roots)
    candidates: list[str] = []

    if (repo_root / ".git").exists():
        try:
            # Include both tracked files AND non-ignored untracked files so local pre-commit
            # ratchet runs catch newly created prod files before `git add` (B7).
            cmd = [
                "git",
                "-C",
                str(repo_root),
                "ls-files",
                "--cached",
                "--others",
                "--exclude-standard",
                "--",
                *roots_norm,
            ]
            listed = subprocess.check_output(
                cmd,
                text=True,
                stderr=subprocess.DEVNULL,
                timeout=30,
            ).splitlines()
            candidates = listed
        except Exception:
            candidates = []

    if not candidates:
        for r in roots_norm:
            base = repo_root / r
            if not base.is_dir():
                continue
            for p in base.rglob("*"):
                if not p.is_file():
                    continue
                rel = p.relative_to(repo_root).as_posix()
                if "/node_modules/" in f"/{rel}" or "/__pycache__/" in f"/{rel}":
                    continue
                candidates.append(rel)

    prod: list[str] = []
    for rel in sorted(set(candidates)):
        norm = rel.replace("\\", "/")
        if not any(norm == r or norm.startswith(r + "/") for r in roots_norm):
            continue
        if norm.startswith(("scripts/cloudsql/", "tools/cloudsql/", "worker/src/generated/")) or norm in ("scripts/cloudsql", "tools/cloudsql"):
            continue
        if is_test_path(norm):
            continue
        suffix = Path(norm).suffix.lower()
        if suffix not in CODE_EXTENSIONS:
            continue
        if not (repo_root / norm).is_file():
            continue
        prod.append(norm)
    return prod


def load_table_catalog(repo_root: Path) -> dict[str, dict[str, Any]]:
    """Replay worker/domain-schemas/*.sql into in-memory SQLite to classify every table."""
    catalog: dict[str, dict[str, Any]] = {}
    schemas_dir = repo_root / "worker" / "domain-schemas"
    if not schemas_dir.is_dir():
        return catalog

    for domain in DOMAINS:
        sql_path = schemas_dir / f"{domain}.sql"
        if not sql_path.is_file():
            continue
        conn = sqlite3.connect(":memory:")
        try:
            conn.executescript(sql_path.read_text(encoding="utf-8"))
            rows = conn.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
            for name, tbl_sql in rows:
                sql_text = tbl_sql or ""
                without_rowid = bool(re.search(r"\bWITHOUT\s+ROWID\b", sql_text, re.IGNORECASE))
                cols_info = conn.execute(f'PRAGMA table_info("{name}")').fetchall()
                col_names = [str(c[1]) for c in cols_info]
                pk_cols = [c for c in cols_info if c[5] > 0]
                rowid_alias: str | None = None
                if (
                    not without_rowid
                    and len(pk_cols) == 1
                    and str(pk_cols[0][2] or "").strip().upper() == "INTEGER"
                ):
                    pk_name = str(pk_cols[0][1])
                    if not re.search(
                        rf"\b{re.escape(pk_name)}\b\s+INTEGER\s+PRIMARY\s+KEY\s+DESC\b",
                        sql_text,
                        re.IGNORECASE,
                    ):
                        rowid_alias = pk_name
                needs_legacy_rowid = (not without_rowid) and (rowid_alias is None)

                existing = catalog.get(name)
                if existing is None:
                    catalog[name] = {
                        "table": name,
                        "domains": [domain],
                        "domain": domain,
                        "without_rowid": without_rowid,
                        "rowid_alias": rowid_alias,
                        "has_rowid_alias": rowid_alias is not None,
                        "needs_legacy_rowid": needs_legacy_rowid,
                        "columns": col_names,
                    }
                else:
                    if domain not in existing["domains"]:
                        existing["domains"].append(domain)
                    existing["domain"] = "multi_domain" if len(existing["domains"]) > 1 else existing["domains"][0]
        finally:
            conn.close()
    return catalog


class ImpactClassifier:
    """Authoritative native-identity and CD-unit classifier backed by repo release tooling.

    Fail-closed (B8): when running against a repo checkout that contains
    `tools/release/release_admission.py` and `.git`, any error loading the release
    tooling raises `RuntimeError` instead of silently falling back to an empty
    `native_identity_set`. Fallback rules are only used for synthetic fixture directories
    that lack release tooling.
    """

    def __init__(self, repo_root: Path, *, allow_fallback: bool | None = None) -> None:
        self.repo_root = repo_root.resolve()
        self.native_identity_set: set[str] = set()
        self.source: str = "fallback_rules"
        self._deploy_units_mod: Any = None
        self._release_mod: Any = None
        self._build_stage_mod: Any = None
        self._unit_inputs: dict[str, set[str]] = {}
        self._dockerfile_copies: list[tuple[list[str], str]] = []
        self._modal_inputs: set[str] = set()
        self._monitoring_isolated: bool = True
        self._cd_cache: dict[str, list[str]] = {}
        self._load(allow_fallback=allow_fallback)

    def _load(self, *, allow_fallback: bool | None = None) -> None:
        tools_dir = self.repo_root / "tools"
        release_dir = tools_dir / "release"
        has_release_tooling = (release_dir / "release_admission.py").is_file() and (self.repo_root / ".git").exists()
        if not has_release_tooling:
            if allow_fallback is False:
                raise RuntimeError(
                    f"ImpactClassifier requires tools/release/release_admission.py & .git under {self.repo_root}"
                )
            return

        added: list[str] = []
        for entry in (str(tools_dir), str(release_dir)):
            if entry not in sys.path:
                sys.path.insert(0, entry)
                added.append(entry)
        try:
            import deploy_units as du  # type: ignore
            import release as rel_mod  # type: ignore
            import release_admission as ra  # type: ignore
            import release_build as rb  # type: ignore

            blobs = ra.GitBlobs(self.repo_root)
            try:
                self.native_identity_set = set(ra.native_identity_inputs(blobs, "HEAD", bundle=True))
            finally:
                blobs.close()
            if not self.native_identity_set:
                raise RuntimeError("release_admission.native_identity_inputs returned empty set")
            self._deploy_units_mod = du
            self._release_mod = rel_mod
            self._build_stage_mod = rb
            for unit, (unit_dir, script) in du.UNITS.items():
                self._unit_inputs[unit] = (
                    set(du.UNIT_SHARED[unit]) | {script} | set(du.outside_inputs(unit_dir, self.repo_root))
                )
            dockerfile_path = self.repo_root / "Dockerfile"
            if dockerfile_path.is_file():
                self._dockerfile_copies = list(rb.dockerfile_copies(dockerfile_path.read_text(encoding="utf-8")))
            self._modal_inputs = set(rel_mod.modal_inputs(self.repo_root))
            self._monitoring_isolated = bool(rel_mod.monitoring_isolated(self.repo_root))
            self.source = "tools/release/release_admission.py+deploy_units.py+release.py"
        except Exception as exc:
            if allow_fallback is True:
                self.source = "fallback_rules"
            else:
                raise RuntimeError(
                    f"Fail-closed ImpactClassifier error loading release tooling in {self.repo_root}: {exc}"
                ) from exc
        finally:
            for entry in added:
                if entry in sys.path:
                    sys.path.remove(entry)

    def is_native_identity(self, rel_path: str) -> bool:
        return rel_path in self.native_identity_set

    def _controller_changed_single(self, path: str) -> bool:
        du = self._deploy_units_mod
        rel_mod = self._release_mod
        rb = self._build_stage_mod
        if du.TEST.search(path) or path.endswith(".md"):
            return False
        if self._monitoring_isolated and (
            path in rel_mod.MONITORING_ONLY_CONFIG or path.startswith(du.MONITORING_DIR + "/")
        ):
            return False
        if path in ("Dockerfile", ".dockerignore") or path.startswith("ml-service/"):
            return True
        if any(path == item or path.startswith(item + "/") for item in self._modal_inputs):
            return True
        return any(rb.copy_matches(pattern, path) for sources, _ in self._dockerfile_copies for pattern in sources)

    def cd_units_for(self, rel_path: str) -> list[str]:
        if rel_path in self._cd_cache:
            return list(self._cd_cache[rel_path])
        units: list[str] = []
        if self._deploy_units_mod is not None and self._release_mod is not None:
            du = self._deploy_units_mod
            for unit_name in ("worker", "monitoring", "pages"):
                if rel_path in self._unit_inputs.get(unit_name, set()) or du.in_unit(unit_name, rel_path):
                    units.append(unit_name)
            if self._controller_changed_single(rel_path):
                units.append("controller_modal")
        else:
            if rel_path.startswith("worker/src/monitoring/"):
                units.append("monitoring")
            elif rel_path.startswith("worker/src/"):
                units.extend(["worker", "controller_modal"])
            elif rel_path.startswith(("ml-controller/", "ml-service/", "tools/")):
                units.append("controller_modal")
            elif rel_path.startswith("frontend/"):
                units.append("pages")
        if not units:
            units = ["none"]
        self._cd_cache[rel_path] = units
        return list(units)


def get_git_head(repo_root: Path) -> str:
    if not (repo_root / ".git").exists():
        return "fixture-no-git"
    try:
        return subprocess.check_output(
            ["git", "-C", str(repo_root), "rev-parse", "--short=8", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=15,
        ).strip()
    except Exception:
        return "unknown"


_JS_REGEX_PREV_KEYWORDS: frozenset[str] = frozenset(
    {
        "return",
        "case",
        "throw",
        "in",
        "of",
        "instanceof",
        "typeof",
        "void",
        "delete",
        "new",
        "yield",
        "await",
        "else",
        "do",
    }
)


def _extract_py311_fstring(
    body: str,
    prefix: str,
    start_line: int,
    out: list[tuple[int, str]],
) -> None:
    """Parse a Python <3.12 f-string token identically to Python 3.12+ FSTRING_* tokens (N1).

    Replaces each outer `{...}` interpolation with `{expr}` (preserving newline count),
    unescapes `{{`/`}}` to `{`/`}` (matching Py3.12 `FSTRING_MIDDLE`), and recursively extracts
    any string literals nested inside interpolation expressions.
    """
    is_raw = "r" in prefix.lower()
    buf: list[str] = []
    i = 0
    n = len(body)
    cur_line = start_line

    while i < n:
        ch = body[i]
        if ch == "\\" and i + 1 < n:
            nxt = body[i + 1]
            if not is_raw and nxt == "N" and i + 2 < n and body[i + 2] == "{":
                end_n = body.find("}", i + 3)
                if end_n != -1:
                    seg = body[i : end_n + 1]
                    cur_line += seg.count("\n")
                    buf.append(seg)
                    i = end_n + 1
                    continue
            if nxt in ("\\", "'", '"', "\n"):
                if nxt == "\n":
                    cur_line += 1
                buf.append(ch)
                buf.append(nxt)
                i += 2
                continue
            buf.append(ch)
            i += 1
            continue

        if ch == "{":
            if i + 1 < n and body[i + 1] == "{":
                buf.append("{")
                i += 2
                continue
            # Start of interpolation expression `{...}`
            interp_start_line = cur_line
            i += 1
            expr_start = i
            depth = 1
            paren_depth = 0
            bracket_depth = 0
            in_fmt_spec = False
            expr_end = -1

            while i < n and depth > 0:
                ec = body[i]
                if ec == "\n":
                    cur_line += 1
                    i += 1
                    continue
                if in_fmt_spec:
                    if ec == "{":
                        depth += 1
                    elif ec == "}":
                        depth -= 1
                        if depth == 0:
                            break
                    i += 1
                    continue
                if ec == "#":
                    j = body.find("\n", i + 1)
                    if j == -1:
                        i = n
                        break
                    i = j
                    continue
                if ec in ('"', "'"):
                    if body[i : i + 3] in ('"""', "'''"):
                        q3 = body[i : i + 3]
                        i += 3
                        while i < n:
                            if body[i] == "\\" and i + 1 < n:
                                if body[i + 1] == "\n":
                                    cur_line += 1
                                i += 2
                                continue
                            if body[i : i + 3] == q3:
                                i += 3
                                break
                            if body[i] == "\n":
                                cur_line += 1
                            i += 1
                    else:
                        q1 = ec
                        i += 1
                        while i < n:
                            if body[i] == "\\" and i + 1 < n:
                                if body[i + 1] == "\n":
                                    cur_line += 1
                                i += 2
                                continue
                            if body[i] == q1:
                                i += 1
                                break
                            if body[i] == "\n":
                                cur_line += 1
                                break
                            i += 1
                    continue
                if ec == "(":
                    paren_depth += 1
                elif ec == ")":
                    paren_depth = max(0, paren_depth - 1)
                elif ec == "[":
                    bracket_depth += 1
                elif ec == "]":
                    bracket_depth = max(0, bracket_depth - 1)
                elif ec == "{":
                    depth += 1
                elif ec == "}":
                    depth -= 1
                    if depth == 0:
                        break
                elif ec == ":" and depth == 1 and paren_depth == 0 and bracket_depth == 0:
                    # Distinguish format spec `:` from walrus `:=` and `lambda ...:`
                    if i + 1 < n and body[i + 1] == "=":
                        i += 2
                        continue
                    prefix_expr = body[expr_start:i]
                    if not re.search(r"\blambda\b", prefix_expr):
                        expr_end = i
                        in_fmt_spec = True
                i += 1

            raw_interp = body[expr_start:i]
            expr_code = body[expr_start : (expr_end if expr_end != -1 else i)]
            # Strip trailing conversion (!r/!s/!a) or debug `=` for inner string tokenization
            expr_clean = re.sub(r"(?:![rsa])?\s*$", "", expr_code.rstrip())
            if expr_clean.endswith("=") and not expr_clean.endswith(("==", "!=", "<=", ">=")):
                expr_clean = expr_clean[:-1]
            if expr_clean and any(q in expr_clean for q in ("'", '"')):
                for sub_ln, sub_txt in extract_string_literals(expr_clean, is_py=True):
                    out.append((interp_start_line + sub_ln - 1, sub_txt))

            nl_count = raw_interp.count("\n")
            buf.append("{expr}" + ("\n" * nl_count))
            if i < n and body[i] == "}":
                i += 1
            continue

        if ch == "}":
            if i + 1 < n and body[i + 1] == "}":
                buf.append("}")
                i += 2
                continue
            buf.append("}")
            i += 1
            continue

        if ch == "\n":
            cur_line += 1
        buf.append(ch)
        i += 1

    out.append((start_line, "".join(buf)))


def extract_string_literals(
    content: str,
    is_py: bool,
    *,
    errors_out: list[str] | None = None,
) -> list[tuple[int, str]]:
    """Extract `(1-based start_line, text)` for all non-comment, non-docstring string literals.

    - Python (N1 + S2): skips module/class/function docstrings via AST and produces identical
      output on Python 3.11 (`STRING` f-strings) and Python 3.12+ (`FSTRING_*` tokens),
      replacing every outer interpolation (leading, middle, trailing) with `{expr}` while
      recursively extracting string literals inside `{...}`. Records `tokenize.TokenError` /
      `IndentationError` into `errors_out` when provided (fail-closed S2).
    - JS/TS (S1): skips `//` and `/* ... */` comments AND JS regex literals `/.../[flags]`
      (so quotes/backticks inside regexes like `/'/g` or `` /`/g `` never corrupt line counts),
      extracts `'...'`, `"..."`, and `` `...` `` template literals, replacing `${...}`
      interpolations with `${expr}` (preserving newlines) while recursively extracting inner
      string literals inside `${...}`.
    """
    out: list[tuple[int, str]] = []
    if is_py:
        doc_spans: set[tuple[int, int]] = set()
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", SyntaxWarning)
                warnings.simplefilter("ignore", DeprecationWarning)
                tree = ast.parse(content)
            for node in ast.walk(tree):
                if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                    if (
                        node.body
                        and isinstance(node.body[0], ast.Expr)
                        and isinstance(node.body[0].value, ast.Constant)
                        and isinstance(node.body[0].value.value, str)
                    ):
                        doc_spans.add((node.body[0].lineno, node.body[0].col_offset))
        except SyntaxError:
            pass

        f_start = getattr(tokenize, "FSTRING_START", None)
        f_mid = getattr(tokenize, "FSTRING_MIDDLE", None)
        f_end = getattr(tokenize, "FSTRING_END", None)
        try:
            # Each stack frame: [start_line, parts_list, brace_depth, interp_start_line]
            f_stack: list[list[Any]] = []
            for tok in tokenize.generate_tokens(io.StringIO(content).readline):
                if tok.type == tokenize.STRING:
                    if (tok.start[0], tok.start[1]) in doc_spans:
                        continue
                    raw = tok.string
                    m = re.match(r"^([rRuUbBfF]*)(\"\"\"|'''|\"|')(.*)\2$", raw, re.DOTALL)
                    if m:
                        prefix, _quote, body = m.group(1), m.group(2), m.group(3)
                        if "f" in prefix.lower():
                            _extract_py311_fstring(body, prefix, tok.start[0], out)
                        else:
                            out.append((tok.start[0], body))
                    else:
                        out.append((tok.start[0], raw))
                elif f_start is not None and tok.type == f_start:
                    f_stack.append([tok.start[0], [], 0, 0])
                elif f_mid is not None and tok.type == f_mid and f_stack:
                    if f_stack[-1][2] == 0:
                        f_stack[-1][1].append(tok.string)
                elif f_stack and tok.type == tokenize.OP and tok.string == "{":
                    if f_stack[-1][2] == 0:
                        f_stack[-1][3] = tok.start[0]
                    f_stack[-1][2] += 1
                elif f_stack and tok.type == tokenize.OP and tok.string == "}" and f_stack[-1][2] > 0:
                    f_stack[-1][2] -= 1
                    if f_stack[-1][2] == 0:
                        nl_cnt = max(0, tok.end[0] - f_stack[-1][3])
                        f_stack[-1][1].append("{expr}" + ("\n" * nl_cnt))
                elif f_end is not None and tok.type == f_end and f_stack:
                    start_ln, parts, _, _ = f_stack.pop()
                    out.append((start_ln, "".join(parts)))
        except (tokenize.TokenError, IndentationError) as exc:
            if errors_out is not None:
                errors_out.append(f"{type(exc).__name__}: {exc}")
        return out

    i = 0
    n = len(content)
    line = 1
    last_tok = "op"  # "op" | "regex_kw" | "value"
    while i < n:
        ch = content[i]
        if ch == "\n":
            line += 1
            i += 1
        elif ch in (" ", "\t", "\r", "\f", "\v"):
            i += 1
        elif ch == "/" and i + 1 < n and content[i + 1] == "/":
            j = content.find("\n", i + 2)
            if j == -1:
                break
            i = j
        elif ch == "/" and i + 1 < n and content[i + 1] == "*":
            j = content.find("*/", i + 2)
            if j == -1:
                break
            line += content.count("\n", i, j + 2)
            i = j + 2
        elif ch == "/" and last_tok in ("op", "regex_kw"):
            # Attempt to scan JS/TS regex literal `/.../[flags]` on a single line (S1)
            j = i + 1
            in_class = False
            closed = False
            while j < n:
                rc = content[j]
                if rc == "\\" and j + 1 < n and content[j + 1] != "\n":
                    j += 2
                    continue
                if rc == "\n":
                    break
                if rc == "[" and not in_class:
                    in_class = True
                elif rc == "]" and in_class:
                    in_class = False
                elif rc == "/" and not in_class:
                    closed = True
                    j += 1
                    while j < n and content[j].isalpha():
                        j += 1
                    break
                j += 1
            if closed:
                i = j
                last_tok = "value"
            else:
                i += 1
                last_tok = "op"
        elif ch in ('"', "'", "`"):
            q = ch
            start_line = line
            i += 1
            buf: list[str] = []
            while i < n:
                c = content[i]
                if c == "\\" and i + 1 < n:
                    nxt = content[i + 1]
                    if nxt == "\n":
                        line += 1
                    buf.append(c)
                    buf.append(nxt)
                    i += 2
                    continue
                if q == "`" and c == "$" and i + 1 < n and content[i + 1] == "{":
                    i += 2
                    depth = 1
                    expr_start = i
                    expr_start_line = line
                    while i < n and depth > 0:
                        ec = content[i]
                        if ec == "\n":
                            line += 1
                        elif ec == "{":
                            depth += 1
                        elif ec == "}":
                            depth -= 1
                            if depth == 0:
                                expr_txt = content[expr_start:i]
                                for sub_ln, sub_txt in extract_string_literals(expr_txt, is_py=False):
                                    out.append((expr_start_line + sub_ln - 1, sub_txt))
                                nl_cnt = expr_txt.count("\n")
                                buf.append("${expr}" + ("\n" * nl_cnt))
                                i += 1
                                break
                        elif ec in ('"', "'", "`"):
                            sq = ec
                            i += 1
                            while i < n:
                                sc = content[i]
                                if sc == "\\" and i + 1 < n:
                                    if content[i + 1] == "\n":
                                        line += 1
                                    i += 2
                                    continue
                                if sc == "\n":
                                    if sq != "`":
                                        # Do NOT increment line here; outer loop consumes `\n` once (S1)
                                        break
                                    line += 1
                                if sc == sq:
                                    break
                                i += 1
                        i += 1
                    continue
                if c == q:
                    i += 1
                    break
                if c == "\n":
                    if q != "`":
                        # Do NOT increment line here; outer loop consumes `\n` once (S1)
                        break
                    line += 1
                buf.append(c)
                i += 1
            out.append((start_line, "".join(buf)))
            last_tok = "value"
        elif ch.isalpha() or ch in ("_", "$"):
            j = i + 1
            while j < n and (content[j].isalnum() or content[j] in ("_", "$")):
                j += 1
            ident = content[i:j]
            last_tok = "regex_kw" if ident in _JS_REGEX_PREV_KEYWORDS else "value"
            i = j
        elif ch.isdigit():
            j = i + 1
            while j < n and (content[j].isalnum() or content[j] in (".", "_")):
                j += 1
            last_tok = "value"
            i = j
        elif ch in (")", "]"):
            last_tok = "value"
            i += 1
        else:
            last_tok = "op"
            i += 1
    return out


def extract_sql_literals(content: str, is_py: bool) -> list[tuple[int, str]]:
    """Extract `(1-based start_line, literal_text)` tuples that contain SQL statements."""
    return [
        (lineno, lit)
        for lineno, lit in extract_string_literals(content, is_py=is_py)
        if len(lit) >= 12 and SQL_KW_RE.search(lit) and SQL_CLAUSE_RE.search(lit)
    ]


def _find_balanced_calls(text: str, name_re: re.Pattern[str]) -> list[tuple[int, int, str, str]]:
    """Return `(start, end, func_name, inner_args)` for balanced-paren function calls."""
    results: list[tuple[int, int, str, str]] = []
    for m in name_re.finditer(text):
        open_idx = m.end() - 1
        depth = 0
        in_sq = False
        j = open_idx
        while j < len(text):
            ch = text[j]
            if in_sq:
                if ch == "'":
                    if j + 1 < len(text) and text[j + 1] == "'":
                        j += 2
                        continue
                    in_sq = False
            else:
                if ch == "'":
                    in_sq = True
                elif ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
                    if depth == 0:
                        results.append((m.start(), j + 1, m.group(1), text[open_idx + 1 : j]))
                        break
            j += 1
    return results


def _has_top_level_comma(args: str) -> bool:
    """Return True if `args` contains a comma at parenthesis depth 0 outside single quotes."""
    depth = 0
    in_sq = False
    i = 0
    while i < len(args):
        ch = args[i]
        if in_sq:
            if ch == "'":
                if i + 1 < len(args) and args[i + 1] == "'":
                    i += 2
                    continue
                in_sq = False
        else:
            if ch == "'":
                in_sq = True
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            elif ch == "," and depth == 0:
                return True
        i += 1
    return False


def _compute_comment_flags(lines: list[str], is_py: bool) -> list[bool]:
    """Mark lines that are purely comments or Python module/class/function docstrings."""
    n = len(lines)
    if is_py:
        src = "\n".join(lines) + ("\n" if lines else "")
        doc_lines: set[int] = set()
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", SyntaxWarning)
                warnings.simplefilter("ignore", DeprecationWarning)
                tree = ast.parse(src)
            for node in ast.walk(tree):
                if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                    if (
                        node.body
                        and isinstance(node.body[0], ast.Expr)
                        and isinstance(node.body[0].value, ast.Constant)
                        and isinstance(node.body[0].value.value, str)
                    ):
                        expr = node.body[0]
                        start_ln = getattr(expr, "lineno", 0)
                        end_ln = getattr(expr, "end_lineno", start_ln)
                        for ln in range(start_ln, end_ln + 1):
                            doc_lines.add(ln)
        except SyntaxError:
            pass

        comment_only_lines: set[int] = set()
        code_lines: set[int] = set()
        try:
            for tok in tokenize.generate_tokens(io.StringIO(src).readline):
                if tok.type == tokenize.COMMENT:
                    comment_only_lines.add(tok.start[0])
                elif tok.type not in (
                    tokenize.NL,
                    tokenize.NEWLINE,
                    tokenize.INDENT,
                    tokenize.DEDENT,
                    tokenize.ENDMARKER,
                    tokenize.ENCODING,
                ):
                    for ln in range(tok.start[0], tok.end[0] + 1):
                        code_lines.add(ln)
        except tokenize.TokenError:
            for idx, raw in enumerate(lines, 1):
                if raw.strip().startswith("#"):
                    comment_only_lines.add(idx)

        flags: list[bool] = []
        for ln in range(1, n + 1):
            if ln in doc_lines:
                flags.append(True)
            elif ln in comment_only_lines and ln not in code_lines:
                flags.append(True)
            else:
                flags.append(False)
        return flags

    flags = []
    in_ts_block = False
    for raw in lines:
        s = raw.strip()
        if in_ts_block:
            flags.append(True)
            if "*/" in s:
                in_ts_block = False
            continue
        if s.startswith("//"):
            flags.append(True)
            continue
        if s.startswith("/*"):
            flags.append(True)
            if "*/" not in s:
                in_ts_block = True
            continue
        if s.startswith("*"):
            flags.append(True)
            continue
        flags.append(False)
    return flags


_ROWID_STRING_EQ_CMP_RE = re.compile(
    r"(?:===?|!==?)\s*['\"]rowid['\"]|['\"]rowid['\"]\s*(?:===?|!==?)",
    re.IGNORECASE,
)


def _compute_sql_string_rowid_lines(text: str, is_py: bool) -> set[int]:
    """Return 1-based line numbers where `\\browid\\b` appears inside a string literal."""
    hit_lines: set[int] = set()
    for start_ln, lit in extract_string_literals(text, is_py=is_py):
        if not ROWID_WORD_RE.search(lit):
            continue
        for offset, subline in enumerate(lit.splitlines() or [""]):
            if ROWID_WORD_RE.search(subline):
                hit_lines.add(start_ln + offset)
    return hit_lines


def _compute_embedded_rowid_string_lines(text: str, is_py: bool) -> set[int]:
    """Return 1-based line numbers where `\\browid\\b` appears inside a non-standalone string literal.

    Excludes standalone `'rowid'` / `"rowid"` string literals (used by host-language equality
    guards like `source.deleteKeyColumn !== 'rowid'`) while keeping any multi-token SQL string
    or multi-line template containing `rowid` (e.g. `WHERE rowid = ?` or `WHERE col != 'rowid'`).
    """
    embedded: set[int] = set()
    for start_ln, lit in extract_string_literals(text, is_py=is_py):
        if not ROWID_WORD_RE.search(lit):
            continue
        if lit.strip().lower() == "rowid":
            continue
        for offset, subline in enumerate(lit.splitlines() or [""]):
            if ROWID_WORD_RE.search(subline):
                embedded.add(start_ln + offset)
    return embedded


def _is_non_sql_rowid_var_or_dict(
    line: str,
    rel_path: str,
    is_py: bool,
    line_no: int,
    rowid_in_string_lines: set[int],
    embedded_rowid_string_lines: set[int] | None = None,
) -> bool:
    """Line-level check (B1): detect JS/TS/Python identifiers, comments, or non-SQL serialization keys.

    Never blindly whitelists an entire file: if real SQL `rowid` is added to any file,
    it is detected via `rowid_in_string_lines` and SQL patterns.
    """
    s = line.strip()
    # Exact camelCase `rowId` without lowercase `rowid`
    if re.search(r"\browId\b", s) and not re.search(r"\browid\b", s):
        return True
    # Inline comment where `rowid` only appears after `#` or `//`
    if is_py and "#" in s:
        code_part, _, comment_part = s.partition("#")
        if not ROWID_WORD_RE.search(code_part) and ROWID_WORD_RE.search(comment_part):
            return True
    if not is_py and "//" in s:
        code_part, _, comment_part = s.partition("//")
        if not ROWID_WORD_RE.search(code_part) and ROWID_WORD_RE.search(comment_part):
            return True
    # JSON serialization tuple tag `JSON.stringify(['rowid', ...])` or `json.dumps(['rowid', ...])`
    if re.search(r"(?:JSON\.stringify|json\.dumps)\s*\(\s*\[\s*['\"]rowid['\"]", s):
        return True
    # If `rowid` does NOT appear inside any string literal on this line, it is purely a
    # JS/TS/Python variable, type property, function parameter, or byte-size constant.
    if line_no not in rowid_in_string_lines:
        return True
    # Host-language string-equality comparison against standalone `'rowid'` / `"rowid"`
    # (e.g. `source.deleteKeyColumn !== 'rowid'`), strictly when this line contains NO
    # embedded `rowid` inside a larger SQL string literal and no other quoted `'rowid'`.
    if embedded_rowid_string_lines is None or line_no not in embedded_rowid_string_lines:
        code_for_cmp = re.sub(r"#.*$", "", s) if is_py else re.sub(r"(?<!:)//.*$", "", s)
        stripped_cmp, n_cmp = _ROWID_STRING_EQ_CMP_RE.subn(" ", code_for_cmp)
        if n_cmp > 0 and not re.search(r"['\"]rowid['\"]", stripped_cmp, re.IGNORECASE):
            if embedded_rowid_string_lines is not None or not re.search(
                r"\b(?:WHERE|SELECT|ORDER\s+BY|RETURNING|FROM|JOIN|ON)\b",
                stripped_cmp,
                re.IGNORECASE,
            ):
                return True
    # Pure Python/TS dict/field/error formatting without SQL markers in mk4_large_trader_prune.py
    if rel_path == "tools/d1/mk4_large_trader_prune.py":
        sql_line_markers = (
            "SELECT ",
            "FROM ",
            "WHERE ",
            "AND rowid",
            "ORDER BY rowid",
            "BETWEEN ",
        )
        if not any(tok in s for tok in sql_line_markers):
            return True
    return False


def resolve_dynamic_table_sets(
    repo_root: Path,
    catalog: dict[str, dict[str, Any]],
) -> dict[str, list[str]]:
    """Statically parse concrete target table lists from repo registries for all dynamic rowid helpers (F4)."""
    resolved: dict[str, list[str]] = {}

    def _read(rel: str) -> str:
        p = repo_root / rel
        return p.read_text(encoding="utf-8", errors="replace") if p.is_file() else ""

    def _only_catalog(names: list[str] | set[str]) -> list[str]:
        return sorted({n for n in names if n in catalog})

    # 1. OOF archive tables: oof_hot_archive.py (`ARCHIVE_TABLES`), oof_storage_archive.py (`TABLES`), walk_forward.py
    oof_hot_txt = _read("ml-controller/services/oof_hot_archive.py")
    oof_hot_m = re.search(r"ARCHIVE_TABLES\s*=\s*\{([^}]+)\}", oof_hot_txt, re.DOTALL)
    oof_hot_tables = _only_catalog(re.findall(r"['\"]([a-zA-Z_][a-zA-Z0-9_]*)['\"]\s*:", oof_hot_m.group(1))) if oof_hot_m else []

    oof_store_txt = _read("ml-controller/services/oof_storage_archive.py")
    oof_store_m = re.search(r"TABLES\s*=\s*\{([^}]+)\}", oof_store_txt, re.DOTALL)
    oof_store_tables = _only_catalog(re.findall(r"['\"]([a-zA-Z_][a-zA-Z0-9_]*)['\"]\s*:", oof_store_m.group(1))) if oof_store_m else []

    resolved["ml-controller/services/oof_hot_archive.py"] = oof_hot_tables
    resolved["ml-controller/services/oof_storage_archive.py"] = oof_store_tables
    resolved["ml-controller/routers/walk_forward.py"] = oof_store_tables

    # 2. retentionArchiveOnly.ts: tableSource / archiveOnlyTableSource / archiveOnlyAliasedTableSource / marketSource
    rao_txt = _read("worker/src/lib/retentionArchiveOnly.ts")
    market_src_tables = _only_catalog(re.findall(r"\bmarketSource\(\s*'([a-zA-Z_][a-zA-Z0-9_]*)'", rao_txt))
    rao_tables: set[str] = set(market_src_tables)
    for m in re.finditer(r"\b(?:tableSource|archiveOnlyTableSource)\(\s*'[^']+'\s*,\s*'([a-zA-Z_][a-zA-Z0-9_]*)'", rao_txt):
        rao_tables.add(m.group(1))
    for m in re.finditer(
        r"\barchiveOnlyAliasedTableSource\(\s*'[^']+'\s*,\s*'[^']+'\s*,\s*'([a-zA-Z_][a-zA-Z0-9_]*)'",
        rao_txt,
    ):
        rao_tables.add(m.group(1))
    rao_table_list = _only_catalog(rao_tables)
    resolved["worker/src/lib/retentionMarketScan.ts"] = market_src_tables
    resolved["worker/src/lib/retentionArchiveOnly.ts"] = rao_table_list

    # 3. retentionLearningDrainGates.ts: POLICY_DRAIN_SPECS (`table ?? dataset`)
    rldg_txt = _read("worker/src/lib/retentionLearningDrainGates.ts")
    drain_tables: set[str] = set()
    # Extract each spec block `{ dataset: '...', ... }`
    for m in re.finditer(r"dataset:\s*'([a-zA-Z_][a-zA-Z0-9_]*)'([^}]*)", rldg_txt):
        ds_name = m.group(1)
        tail = m.group(2)
        tm = re.search(r"\btable:\s*'([a-zA-Z_][a-zA-Z0-9_]*)'", tail)
        drain_tables.add(tm.group(1) if tm else ds_name)
    drain_table_list = _only_catalog(drain_tables)
    resolved["worker/src/lib/retentionLearningDrainGates.ts"] = drain_table_list

    # 4. retentionExactRows.ts: executes on any RetentionArchiveSource with deleteKeyColumn === 'rowid'
    #    (union of retentionArchiveOnly.ts tableSource/marketSource/archiveOnly* + drain gate overlays)
    resolved["worker/src/lib/retentionExactRows.ts"] = _only_catalog(set(rao_table_list) | set(drain_table_list))

    # 5. auditJsonArchive.ts: AUDIT_JSON_TARGETS (`table: '...'`)
    aja_txt = _read("worker/src/lib/auditJsonArchive.ts")
    aja_tables = _only_catalog(re.findall(r"\btable:\s*'([a-zA-Z_][a-zA-Z0-9_]*)'", aja_txt))
    resolved["worker/src/lib/auditJsonArchive.ts"] = aja_tables

    # 6. worker/src/monitoring/dataReadiness.ts (`unlessInserted`): inspect ALL call sites across worker/src/monitoring/
    dr_txt = _read("worker/src/monitoring/dataReadiness.ts")
    ds_txt = _read("worker/src/monitoring/dataSources.ts")
    mon_tables: set[str] = set()
    # latestDateStats union type: table: 'stock_prices' | 'chip_data' | 'technical_indicators'
    m_lds = re.search(r"function\s+latestDateStats\s*\([^)]*table:\s*([^)]+)\)", dr_txt)
    if m_lds:
        mon_tables.update(re.findall(r"'([a-zA-Z_][a-zA-Z0-9_]*)'", m_lds.group(1)))
    # Direct literal calls to unlessInserted(..., '<table>', ...)
    for src_txt in (dr_txt, ds_txt):
        for m in re.finditer(r"\bunlessInserted\([^,]+,\s*[^,]+,\s*'([a-zA-Z_][a-zA-Z0-9_]*)'", src_txt):
            mon_tables.add(m.group(1))
    # latestCount(env, '<table>', ...) and CANONICAL_TABLES in dataSources.ts
    for m in re.finditer(r"\blatestCount\(\s*env\s*,\s*'([a-zA-Z_][a-zA-Z0-9_]*)'", ds_txt):
        mon_tables.add(m.group(1))
    m_canon = re.search(r"CANONICAL_TABLES\s*=\s*\[(.*?)\]", ds_txt, re.DOTALL)
    if m_canon:
        mon_tables.update(re.findall(r"\btable:\s*'([a-zA-Z_][a-zA-Z0-9_]*)'", m_canon.group(1)))
    resolved["worker/src/monitoring/dataReadiness.ts"] = _only_catalog(mon_tables)

    return resolved


def _infer_target_table(
    lines: list[str],
    line_idx: int,
    rel_path: str,
    catalog: dict[str, dict[str, Any]],
) -> str | None:
    """Infer SQL target table (or `<dynamic:...>` helper key) from context around `line_idx`."""
    window_start = max(0, line_idx - 75)
    window_end = min(len(lines), line_idx + 15)
    cur_line = lines[line_idx]

    dynamic_helpers: dict[str, str] = {
        "ml-controller/services/oof_hot_archive.py": "<dynamic:oof_table>",
        "ml-controller/services/oof_storage_archive.py": "<dynamic:oof_table>",
        "ml-controller/routers/walk_forward.py": "<dynamic:oof_table>",
        "worker/src/lib/retentionExactRows.ts": "<dynamic:retention_source.deleteTable>",
        "worker/src/lib/retentionMarketScan.ts": "<dynamic:market_retention_table>",
        "worker/src/lib/retentionLearningDrainGates.ts": "<dynamic:drain_gate_table>",
        "worker/src/lib/auditJsonArchive.ts": "<dynamic:audit_json_target.table>",
        "worker/src/monitoring/dataReadiness.ts": "<dynamic:monitoring_table>",
    }

    near_text = "\n".join(lines[window_start:window_end])
    cte_names: set[str] = set()
    for cm in re.finditer(
        r"(?:\bWITH(?:\s+RECURSIVE)?|,)\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*(?:\([^)]*\))?\s+AS\s+(?:(?:NOT\s+)?MATERIALIZED\s+)?\(",
        near_text,
        re.IGNORECASE,
    ):
        cte_names.add(cm.group(1).lower())

    def _is_real_table(name: str) -> bool:
        return name in catalog and name.lower() not in cte_names

    # Direct argument literal on preceding line (e.g. legacyHotDataRetirement.ts:289-290
    # `deleteLegacyCutoverRows(db, 'allocator_ev_feature_snapshot_staging', 'rowid', ...)`).
    if re.fullmatch(r"['\"]rowid['\"],?", cur_line.strip()):
        for back in range(1, 4):
            if line_idx - back >= 0:
                m_arg = re.search(r"['\"]([a-zA-Z_][a-zA-Z0-9_]*)['\"]", lines[line_idx - back])
                if m_arg and _is_real_table(m_arg.group(1)):
                    return m_arg.group(1)

    for m in re.finditer(
        r"\b(?:FROM|JOIN|INTO|UPDATE|DELETE\s+FROM)\s+[`\"']?([a-zA-Z_][a-zA-Z0-9_]*)",
        cur_line,
        re.IGNORECASE,
    ):
        cand = m.group(1)
        if _is_real_table(cand):
            return cand
    for m in re.finditer(r"\b([a-zA-Z_][a-zA-Z0-9_]*)\.rowid\b", cur_line, re.IGNORECASE):
        cand = m.group(1)
        if _is_real_table(cand):
            return cand

    full_head = "\n".join(lines[:120])
    const_tbl = re.search(r"""^\s*TABLE\s*=\s*['"]([a-zA-Z_][a-zA-Z0-9_]*)['"]""", full_head, re.MULTILINE)
    if const_tbl and const_tbl.group(1) in catalog and (
        "{TABLE}" in cur_line or rel_path == "tools/d1/mk4_large_trader_prune.py"
    ):
        return const_tbl.group(1)

    alias_m = re.search(r"\b([a-zA-Z_][a-zA-Z0-9_]*)\.rowid\b", cur_line, re.IGNORECASE)
    if alias_m:
        alias = alias_m.group(1)
        if _is_real_table(alias):
            return alias
        alias_candidates: list[tuple[int, str]] = []
        for idx in range(window_start, window_end):
            ln_txt = lines[idx]
            for tm in re.finditer(
                rf"\b(?:FROM|JOIN|UPDATE)\s+[`\"']?([a-zA-Z_][a-zA-Z0-9_]*)[`\"']?\s+(?:AS\s+)?{re.escape(alias)}\b",
                ln_txt,
                re.IGNORECASE,
            ):
                if _is_real_table(tm.group(1)):
                    alias_candidates.append((abs(idx - line_idx), tm.group(1)))
            for tm in re.finditer(
                rf"['\"]([a-zA-Z_][a-zA-Z0-9_]*)\s+{re.escape(alias)}\b",
                ln_txt,
                re.IGNORECASE,
            ):
                if _is_real_table(tm.group(1)):
                    alias_candidates.append((abs(idx - line_idx), tm.group(1)))
        if alias_candidates:
            alias_candidates.sort(key=lambda x: x[0])
            return alias_candidates[0][1]

    if rel_path == "worker/src/lib/retentionArchiveOnly.ts":
        for offset in range(0, 18):
            idx = line_idx - offset
            if idx < 0:
                break
            m_from = re.search(r"""fromSql:\s*['"]([a-zA-Z_][a-zA-Z0-9_]*)""", lines[idx])
            if m_from and m_from.group(1) in catalog:
                return m_from.group(1)
        return "<dynamic:retention_archive_source>"

    if rel_path == "worker/src/lib/retentionPredictionColdStats.ts":
        return "predictions"

    if rel_path in dynamic_helpers:
        tight = "\n".join(lines[max(0, line_idx - 3) : min(len(lines), line_idx + 4)])
        for m in re.finditer(r"\b(?:FROM|JOIN|UPDATE|DELETE\s+FROM)\s+([a-zA-Z_][a-zA-Z0-9_]*)", tight, re.IGNORECASE):
            if _is_real_table(m.group(1)):
                return m.group(1)
        return dynamic_helpers[rel_path]

    best: tuple[int, str] | None = None
    for idx in range(window_start, window_end):
        for m in re.finditer(
            r"\b(?:FROM|JOIN|INTO|UPDATE|DELETE\s+FROM)\s+[`\"']?([a-zA-Z_][a-zA-Z0-9_]*)",
            lines[idx],
            re.IGNORECASE,
        ):
            cand = m.group(1)
            if _is_real_table(cand):
                dist = abs(idx - line_idx)
                if best is None or dist < best[0]:
                    best = (dist, cand)
    if best is not None:
        return best[1]

    if re.search(r"\$\{[^}]*table[^}]*\}|\{[^}]*table[^}]*\}", near_text, re.IGNORECASE):
        return "<dynamic:table>"
    return None


def _build_target_tables_and_key_mode(
    rel_path: str,
    target_table: str | None,
    category: str,
    catalog: dict[str, dict[str, Any]],
    dynamic_sets: dict[str, list[str]],
) -> tuple[list[dict[str, Any]], str | None, bool | None, str | None, bool | None]:
    """Resolve `target_tables`, `key_mode`, and summary alias fields for a rowid hit (F4)."""
    if category in {"comment_or_var_name", "local_sqlite"}:
        return [], None, None, None, None

    def _entry(tname: str) -> dict[str, Any]:
        meta = catalog[tname]
        return {
            "table": tname,
            "domain": meta["domain"],
            "rowid_alias": meta["rowid_alias"],
            "has_rowid_alias": meta["has_rowid_alias"],
            "without_rowid": meta["without_rowid"],
        }

    # Single concrete catalog table
    if target_table and target_table in catalog:
        e = _entry(target_table)
        if e["has_rowid_alias"]:
            km = "SINGLE_ALIAS"
        elif e["without_rowid"]:
            km = "SINGLE_WITHOUT_ROWID"
        else:
            km = "SINGLE_LEGACY_ROWID"
        return [e], km, e["has_rowid_alias"], e["rowid_alias"], e["without_rowid"]

    # Dynamic helper resolved statically from repo registries
    tlist = dynamic_sets.get(rel_path) or []
    entries = [_entry(t) for t in tlist if t in catalog]
    if not entries:
        return [], "UNRESOLVED", None, None, None

    alias_cols = {e["rowid_alias"] for e in entries if e["has_rowid_alias"]}
    has_alias = any(e["has_rowid_alias"] for e in entries)
    has_legacy = any((not e["has_rowid_alias"]) and (not e["without_rowid"]) for e in entries)
    has_wo = any(e["without_rowid"] for e in entries)

    if has_alias and not has_legacy and not has_wo:
        only_col = next(iter(alias_cols)) if len(alias_cols) == 1 else "id"
        return entries, "UNIFORM_ALIAS", True, only_col, False
    if has_legacy and not has_alias and not has_wo:
        return entries, "UNIFORM_LEGACY_ROWID", False, None, False
    return entries, "MIXED_KEY", None, None, has_wo


def _infer_domain(
    rel_path: str,
    target_table: str | None,
    target_tables: list[dict[str, Any]],
    category: str,
    catalog: dict[str, dict[str, Any]],
) -> str:
    if category == "local_sqlite":
        return "local_sqlite"
    if category == "comment_or_var_name":
        return "none"
    if target_table and target_table in catalog:
        return str(catalog[target_table]["domain"])
    if target_tables:
        doms = sorted({e["domain"] for e in target_tables})
        return doms[0] if len(doms) == 1 else "multi_domain"
    low = rel_path.lower()
    if "oof_" in low or "walk_forward" in low or "learning" in low or "prediction" in low or "strategy" in low:
        return "learning"
    if "market" in low or "mk4_" in low or "finlab" in low or "stockidentity" in low:
        return "market"
    if "paper" in low or "l4account" in low or "recommendationconfidence" in low:
        return "paper"
    if "ops_" in low or "localmaintenance" in low or "auditjson" in low:
        return "ops"
    return "multi_domain"


def _classify_rowid_line(
    rel_path: str,
    lines: list[str],
    line_idx: int,
    is_py: bool,
    is_comment: bool,
    rowid_in_string_lines: set[int],
    embedded_rowid_string_lines: set[int] | None = None,
) -> str:
    """Classify a single `\\browid\\b` hit; falls back to `unclassified` (never silent keyset, B1)."""
    raw = lines[line_idx]
    s = raw.strip()
    line_no = line_idx + 1

    if is_comment:
        return "comment_or_var_name"

    if rel_path in LOCAL_SQLITE_FILES:
        return "local_sqlite"

    if _is_non_sql_rowid_var_or_dict(
        raw,
        rel_path,
        is_py,
        line_no,
        rowid_in_string_lines,
        embedded_rowid_string_lines=embedded_rowid_string_lines,
    ):
        return "comment_or_var_name"

    if rel_path in D1_ONLY_TOOL_FILES:
        return "d1_only_tool"

    ctx_prev = lines[line_idx - 1].strip() if line_idx > 0 else ""
    ctx_next = lines[line_idx + 1].strip() if line_idx + 1 < len(lines) else ""
    tight = f"{ctx_prev} {s} {ctx_next}"

    # 1. ORDER BY rowid DESC LIMIT 1 / MAX(rowid) latest-row or tail-window semantics
    if re.search(r"\bORDER\s+BY\s+(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?rowid\s+DESC\s+LIMIT\s+1\b", s, re.IGNORECASE):
        return "order_by_rowid_desc_latest"
    if re.search(r"\bMAX\s*\(\s*rowid\s*\)", s, re.IGNORECASE):
        return "order_by_rowid_desc_latest"

    # 2. Tie-break in ROW_NUMBER() OVER (... ORDER BY ..., rowid), secondary ORDER BY ..., rowid,
    #    or standalone ORDER BY rowid without keyset cursor (`rowid > ?`) / `LIMIT`
    if re.search(r"\bOVER\s*\([^)]*ORDER\s+BY\b[^)]*\browid\b", s, re.IGNORECASE):
        return "tie_break"
    if re.search(r"\bORDER\s+BY\b[^;]*,\s*(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?rowid\b", s, re.IGNORECASE):
        if not re.search(r"\browid\s*[><]=?\s*\?", tight, re.IGNORECASE):
            return "tie_break"
    if re.search(r"\bORDER\s+BY\s+(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?rowid\b(?!\s+DESC\s+LIMIT\s+1)", s, re.IGNORECASE):
        if not re.search(r"\browid\s*[><]=?\s*\?|\bLIMIT\b|\bIN\s*\(", tight, re.IGNORECASE):
            return "tie_break"

    # 3. WHERE rowid = / IN / NOT IN lookup / batched delete / join-on-rowid / RETURNING rowid
    if re.search(
        r"\b(?:WHERE|AND)\s+(?:(?:[a-zA-Z_][a-zA-Z0-9_]*|\$\{[^}]+\})\.)?rowid\s+(?:NOT\s+)?IN\b",
        s,
        re.IGNORECASE,
    ):
        return "where_rowid_lookup"
    if re.search(
        r"\b(?:WHERE|AND)\s+(?:(?:[a-zA-Z_][a-zA-Z0-9_]*|\$\{[^}]+\})\.)?rowid\s*=",
        s,
        re.IGNORECASE,
    ):
        return "where_rowid_lookup"
    if re.search(r"\bON\s+(?:[a-zA-Z_][a-zA-Z0-9_]*|\$\{[^}]+\})\.rowid\s*=", s, re.IGNORECASE):
        return "where_rowid_lookup"
    if re.search(r"\bRETURNING\s+(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?rowid\b", s, re.IGNORECASE):
        return "where_rowid_lookup"
    if re.search(r"\bSELECT\s+(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?rowid\b", s, re.IGNORECASE) and re.search(
        r"\browid\s+(?:NOT\s+)?IN\b|\browid\s*=", tight, re.IGNORECASE
    ):
        if not re.search(r"\browid\s*>\s*\?|\bAS\s+__cursor_key\b|\bAS\s+row_key\b", s, re.IGNORECASE):
            return "where_rowid_lookup"
    if re.search(r"SELECT\s+protected\.rowid\b", s, re.IGNORECASE):
        return "where_rowid_lookup"
    # Explicit delete key column parameter (e.g. legacyHotDataRetirement.ts:290)
    wide_prev = " ".join(lines[max(0, line_idx - 4) : min(len(lines), line_idx + 2)])
    if re.fullmatch(r"['\"]rowid['\"],?", s) and re.search(r"delete[A-Za-z0-9_]*Rows|deleteByKeys", wide_prev):
        return "where_rowid_lookup"

    # 4. Keyset cursor pagination / retention cursor configuration / ORDER BY rowid paging
    if re.search(r"\browid\s*[><]=?\s*\?", s, re.IGNORECASE):
        return "keyset_cursor"
    if re.search(
        r"\b(?:SELECT\s+(?:[a-zA-Z_][a-zA-Z0-9_]*|\$\{[^}]+\})?\.?rowid\b|ORDER\s+BY\s+(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?rowid\b|deleteKeyColumn:\s*['\"]rowid['\"]|keyExpression:\s*['\"`][^'\"`]*rowid|b\.row_key\s*=\s*p\.rowid)",
        s,
        re.IGNORECASE,
    ):
        return "keyset_cursor"

    return "unclassified"


def _build_pg_rewrite_sql(
    category: str,
    rel_path: str,
    line_text: str,
    target_table: str | None,
    target_tables: list[dict[str, Any]],
    key_mode: str | None,
) -> str:
    """Produce a concrete, actionable PostgreSQL rewrite plan or NO_IMPACT rationale."""
    if category == "comment_or_var_name":
        return "NO_IMPACT: comment, TypeScript/Python identifier (`rowId`/`rowid`), or serialization tag; no SQLite `rowid` SQL reference."
    if category == "local_sqlite":
        return (
            "NO_IMPACT: operates exclusively on a local `sqlite3` / `PrivatePaperStore` file "
            "(never targets D1 or Cloud SQL PostgreSQL)."
        )
    if category == "unclassified":
        return "UNCLASSIFIED: manual inspection required before Stage 1."
    if category == "d1_only_tool":
        if rel_path == "worker/src/lib/auditJsonArchive.ts":
            alias_tbls = [e["table"] for e in target_tables if e["has_rowid_alias"]]
            legacy_tbls = [e["table"] for e in target_tables if not e["has_rowid_alias"]]
            return (
                f"RETIRE_IN_PG (A10/B5): `ref_v2_move` rewrites `rowid` to reclaim SQLite B-tree pages "
                f"(MIXED_KEY targets: alias `id`={alias_tbls}, `legacy_rowid`={legacy_tbls}); "
                "PostgreSQL uses monthly partitioning + VACUUM/GCS archival instead of rowid tail-moving."
            )
        if rel_path == "tools/d1/mk4_large_trader_prune.py":
            return (
                "RETIRE_OR_REWRITE_D1_TOOL: D1-only prune utility (`canonical_regime_context_daily` has no rowid alias); "
                "retire post-cutover or replace `rowid` with `legacy_rowid` (and drop `INDEXED BY`)."
            )
        if target_tables and target_tables[0]["has_rowid_alias"]:
            return f"RETIRE_OR_REWRITE_D1_TOOL: one-off repair script; replace `rowid` with `{target_tables[0]['rowid_alias']}`."
        return "RETIRE_OR_REWRITE_D1_TOOL: one-off repair script; replace `rowid` with `legacy_rowid` (or composite PK) if re-run on PG."

    if key_mode == "UNRESOLVED":
        return "UNRESOLVED_DYNAMIC_TABLE: cannot statically resolve target table list; must resolve before Stage 1."

    if key_mode == "MIXED_KEY":
        alias_tbls = [e["table"] for e in target_tables if e["has_rowid_alias"]]
        legacy_tbls = [e["table"] for e in target_tables if not e["has_rowid_alias"]]
        return (
            f"MIXED_KEY -> source config MUST carry per-table `keyColumn` "
            f"(`id` for {len(alias_tbls)} alias tables: {', '.join(alias_tbls[:6])}"
            f"{'...' if len(alias_tbls) > 6 else ''}; "
            f"`legacy_rowid` for {len(legacy_tbls)} non-alias tables: {', '.join(legacy_tbls[:6])}"
            f"{'...' if len(legacy_tbls) > 6 else ''}); replace hardcoded `rowid` with `${{source.keyColumn}}`."
        )

    if key_mode == "UNIFORM_ALIAS":
        pg_col = str(target_tables[0]["rowid_alias"] or "id")
        tbl_names = ", ".join(e["table"] for e in target_tables)
        col_note = f"UNIFORM_ALIAS `{pg_col}` across [{tbl_names}] (all PG IDENTITY PKs)"
    elif key_mode == "UNIFORM_LEGACY_ROWID":
        pg_col = "legacy_rowid"
        tbl_names = ", ".join(e["table"] for e in target_tables)
        col_note = f"UNIFORM_LEGACY_ROWID `legacy_rowid` across [{tbl_names}] (all S0-2 sequence-backed BIGINT UNIQUE)"
    elif key_mode == "SINGLE_ALIAS":
        pg_col = str(target_tables[0]["rowid_alias"])
        col_note = f"`{target_table}.{pg_col}` (rowid alias -> PG IDENTITY PK)"
    elif key_mode == "SINGLE_WITHOUT_ROWID":
        pg_col = "PRIMARY_KEY"
        col_note = f"`{target_table}` composite PK (WITHOUT ROWID table)"
    else:
        pg_col = "legacy_rowid"
        col_note = f"`{target_table}.legacy_rowid` (S0-2 sequence-backed BIGINT UNIQUE)"

    if category == "order_by_rowid_desc_latest":
        extra_b2 = ""
        if target_table == "finlab_backfill_runs":
            extra_b2 = (
                " [STAGE1_SA_BLOCKER B2: `tools/finlab_v4_remote_backfill.py:3438` writes via `INSERT OR REPLACE`; "
                "PG `ON CONFLICT DO UPDATE` does NOT advance `legacy_rowid` unlike SQLite REPLACE — either set "
                "`legacy_rowid = nextval(...)` in DO UPDATE or order by explicit timestamp/sequence column.]"
            )
        if re.search(r"\bMAX\s*\(\s*rowid\s*\)", line_text, re.IGNORECASE):
            return f"Replace `MAX(rowid)` / `rowid > (SELECT MAX(rowid) ...) - ?` with `MAX({pg_col})` / `{pg_col} > (SELECT MAX({pg_col}) ...) - $N` using {col_note}.{extra_b2}"
        return f"Replace `ORDER BY rowid DESC LIMIT 1` with `ORDER BY {pg_col} DESC LIMIT 1` using {col_note}.{extra_b2}"

    if category == "tie_break":
        return f"Replace `rowid` tie-breaker with `{pg_col}` using {col_note} (preserves deterministic insertion-order tie-breaking)."

    if category == "where_rowid_lookup":
        if "json_each(" in line_text:
            return f"Replace `rowid IN (SELECT value FROM json_each(?))` with `{pg_col} = ANY($N::bigint[])` using {col_note}."
        return f"Replace `rowid` predicate with `{pg_col}` using {col_note} (keep indexed semi-join / `= ANY(...)` on PG)."

    return f"Replace keyset cursor column `rowid` with `{pg_col}` using {col_note} (`WHERE {pg_col} > $N ORDER BY {pg_col} LIMIT $M`)."


def scan_rowid_hits(
    repo_root: Path,
    prod_files: list[str],
    catalog: dict[str, dict[str, Any]],
    classifier: ImpactClassifier,
    dynamic_sets: dict[str, list[str]],
) -> list[dict[str, Any]]:
    """Scan and 100% classify every `\\browid\\b` line across prod_files (F4 + B1)."""
    hits: list[dict[str, Any]] = []
    for rel in prod_files:
        text = (repo_root / rel).read_text(encoding="utf-8", errors="replace")
        if not ROWID_WORD_RE.search(text):
            continue
        is_py = rel.endswith(".py")
        lines = text.splitlines()
        comment_flags = _compute_comment_flags(lines, is_py=is_py)
        rowid_in_string_lines = _compute_sql_string_rowid_lines(text, is_py=is_py)
        embedded_rowid_string_lines = _compute_embedded_rowid_string_lines(text, is_py=is_py)
        ni_hit = classifier.is_native_identity(rel)
        cd_units = classifier.cd_units_for(rel)

        for idx, raw in enumerate(lines):
            if not ROWID_WORD_RE.search(raw):
                continue
            category = _classify_rowid_line(
                rel,
                lines,
                idx,
                is_py=is_py,
                is_comment=comment_flags[idx],
                rowid_in_string_lines=rowid_in_string_lines,
                embedded_rowid_string_lines=embedded_rowid_string_lines,
            )
            assert category in VALID_ROWID_CATEGORIES, f"Invalid category {category}"
            target_table = (
                None
                if category in {"comment_or_var_name", "local_sqlite"}
                else _infer_target_table(lines, idx, rel, catalog)
            )
            target_tables, key_mode, has_alias, alias_col, without_rowid = _build_target_tables_and_key_mode(
                rel,
                target_table,
                category,
                catalog,
                dynamic_sets,
            )
            domain = _infer_domain(rel, target_table, target_tables, category, catalog)
            pg_rewrite = _build_pg_rewrite_sql(category, rel, raw.strip(), target_table, target_tables, key_mode)

            hits.append(
                {
                    "file": rel,
                    "line": idx + 1,
                    "code": raw.strip(),
                    "category": category,
                    "requires_pg_rewrite": category not in {"comment_or_var_name", "local_sqlite"},
                    "target_table": target_table,
                    "target_tables": target_tables,
                    "key_mode": key_mode,
                    "has_rowid_alias": has_alias,
                    "rowid_alias_column": alias_col,
                    "without_rowid": without_rowid,
                    "domain": domain,
                    "pg_rewrite_sql": pg_rewrite,
                    "native_identity_hit": ni_hit,
                    "cd_units": cd_units,
                }
            )
    return hits


def scan_last_row_id_hits(
    repo_root: Path,
    prod_files: list[str],
    catalog: dict[str, dict[str, Any]],
    classifier: ImpactClassifier,
) -> list[dict[str, Any]]:
    """Inventory and classify all `last_row_id` / `last_insert_rowid` / `lastrowid` sites."""
    hits: list[dict[str, Any]] = []
    for rel in prod_files:
        text = (repo_root / rel).read_text(encoding="utf-8", errors="replace")
        if not LAST_ROW_ID_RE.search(text):
            continue
        is_py = rel.endswith(".py")
        lines = text.splitlines()
        comment_flags = _compute_comment_flags(lines, is_py=is_py)
        ni_hit = classifier.is_native_identity(rel)
        cd_units = classifier.cd_units_for(rel)

        for idx, raw in enumerate(lines):
            m = LAST_ROW_ID_RE.search(raw)
            if not m:
                continue
            token = m.group(0)
            s = raw.strip()
            target_table: str | None = None
            category: str
            rewrite_plan: str

            if comment_flags[idx]:
                category = "comment_or_var_name"
                rewrite_plan = (
                    "NO_IMPACT: docstring/comment describing D1 REST response metadata; "
                    "document in Stage 1 PG adapter that `last_row_id` requires explicit `RETURNING`."
                )
            elif rel == "ml-controller/services/native_paper_sandbox.py":
                category = "local_sqlite"
                rewrite_plan = (
                    "LOCAL_SQLITE_SANDBOX (verify alongside B4): local `sqlite3` D1 simulator (`self.db`). "
                    "Never runs against Cloud SQL, but Stage 1 SA decision on `paperSellTransaction.ts:21` "
                    "(explicit `order_key` vs natural-key subquery) must preserve parity with `native_paper_sandbox.py`."
                )
            elif rel in LOCAL_SQLITE_FILES:
                category = "local_sqlite"
                rewrite_plan = (
                    "NO_IMPACT: verified local `sqlite3.Connection` "
                    "(offline archive/sandbox only; never runs against Cloud SQL)."
                )
            elif rel == "worker/src/lib/paperSellTransaction.ts":
                category = "sql_last_insert_rowid"
                target_table = "paper_orders"
                rewrite_plan = (
                    "STAGE1_SA_DECISION_REQUIRED (B4): Executed inside an atomic D1 batch "
                    "(`executeContinuousPaperBatch`), where statement 2 CANNOT bind a `RETURNING id` result "
                    "from statement 1 while D1 remains authoritative during dual-write. "
                    "Replace `last_insert_rowid()` with an explicit pre-generated `order_key` (or natural-key "
                    "subquery into `paper_orders`) that runs identically in both D1 `batch()` and PG transactions."
                )
            elif rel == "worker/src/routes/other.ts":
                category = "meta_last_row_id"
                target_table = _infer_target_table(lines, idx, rel, catalog) or "chat_sessions"
                rewrite_plan = (
                    "REWRITE_RETURNING_ID: Change `INSERT INTO chat_sessions (user_id, stock_id, title) VALUES (?,?,?)` "
                    "to `INSERT INTO chat_sessions (user_id, stock_id, title) VALUES ($1,$2,$3) RETURNING id` "
                    "and read `row.id` via `.first<{ id: number }>()` (eliminates `result.meta?.last_row_id`)."
                )
            else:
                target_table = _infer_target_table(lines, idx, rel, catalog)
                category = "sql_last_insert_rowid" if "insert" in token.lower() else "meta_last_row_id"
                rewrite_plan = (
                    "REWRITE_RETURNING_ID: Use `INSERT INTO <table> (...) VALUES (...) RETURNING id` "
                    "instead of SQLite `last_insert_rowid()` / D1 `meta.last_row_id`."
                )

            table_meta = catalog.get(target_table) if target_table else None
            domain = _infer_domain(rel, target_table, [], category, catalog)
            hits.append(
                {
                    "file": rel,
                    "line": idx + 1,
                    "token": token,
                    "code": s,
                    "category": category,
                    "requires_pg_rewrite": category not in {"comment_or_var_name", "local_sqlite"},
                    "target_table": target_table,
                    "has_rowid_alias": table_meta["has_rowid_alias"] if table_meta else None,
                    "rowid_alias_column": table_meta["rowid_alias"] if table_meta else None,
                    "domain": domain,
                    "pg_rewrite_plan": rewrite_plan,
                    "native_identity_hit": ni_hit,
                    "cd_units": cd_units,
                }
            )
    return hits


def scan_select_star_legacy(
    repo_root: Path,
    prod_files: list[str],
    catalog: dict[str, dict[str, Any]],
    classifier: ImpactClassifier,
) -> dict[str, Any]:
    """Inventory `SELECT *` / `SELECT alias.*` queries hitting tables that gain `legacy_rowid`."""
    legacy_tables = {name for name, info in catalog.items() if info["needs_legacy_rowid"]}
    explicit_hits: list[dict[str, Any]] = []
    dynamic_hits: list[dict[str, Any]] = []

    for rel in prod_files:
        txt = (repo_root / rel).read_text(encoding="utf-8", errors="replace")
        ni_hit = classifier.is_native_identity(rel)
        cd_units = classifier.cd_units_for(rel)
        for lineno, sql in extract_sql_literals(txt, is_py=rel.endswith(".py")):
            cleaned = re.sub(r"\bCOUNT\s*\(\s*\*\s*\)", "", sql, flags=re.IGNORECASE)
            sel_m = re.search(
                r"\bSELECT\b[^;]{0,200}?(?:^|[\s,(])(?:(?:[a-zA-Z_][a-zA-Z0-9_]*|\$\{[^}]+\}|\{[^}]+\})\.)?\*(?:[\s,;)]|$)",
                cleaned,
                re.IGNORECASE | re.DOTALL,
            )
            if not sel_m:
                continue
            hit_line = lineno + sql.count("\n", 0, sel_m.start())
            tables_in_sql = re.findall(
                r"\b(?:FROM|JOIN)\s+[`\"']?([a-zA-Z_][a-zA-Z0-9_]*|\$\{[^}]+\}|\{[^}]+\})",
                sql,
                re.IGNORECASE,
            )
            hit_legacy = sorted({t for t in tables_in_sql if t in legacy_tables})
            hit_dynamic = sorted({t for t in tables_in_sql if t.startswith(("${", "{"))})
            snippet = " ".join(sql.strip().split())[:160]
            if hit_legacy:
                domains = sorted({catalog[t]["domain"] for t in hit_legacy})
                explicit_hits.append(
                    {
                        "file": rel,
                        "line": hit_line,
                        "tables": hit_legacy,
                        "domains": domains,
                        "native_identity_hit": ni_hit,
                        "cd_units": cd_units,
                        "snippet": snippet,
                    }
                )
            elif hit_dynamic:
                dynamic_hits.append(
                    {
                        "file": rel,
                        "line": hit_line,
                        "dynamic_targets": hit_dynamic,
                        "native_identity_hit": ni_hit,
                        "cd_units": cd_units,
                        "snippet": snippet,
                    }
                )

    explicit_files = sorted({h["file"] for h in explicit_hits})
    dynamic_files = sorted({h["file"] for h in dynamic_hits})
    all_files = sorted(set(explicit_files) | set(dynamic_files))
    ni_files = sorted({h["file"] for h in (explicit_hits + dynamic_hits) if h["native_identity_hit"]})
    by_domain: Counter[str] = Counter()
    by_table: Counter[str] = Counter()
    for h in explicit_hits:
        for d in h["domains"]:
            by_domain[d] += 1
        for t in h["tables"]:
            by_table[t] += 1

    return {
        "legacy_rowid_table_count": len(legacy_tables),
        "explicit_select_star_count": len(explicit_hits),
        "explicit_select_star_files": len(explicit_files),
        "dynamic_select_star_count": len(dynamic_hits),
        "dynamic_select_star_files": len(dynamic_files),
        "total_affected_files": len(all_files),
        "native_identity_affected_files_count": len(ni_files),
        "native_identity_affected_files": ni_files,
        "by_domain": dict(by_domain.most_common()),
        "top_tables": [{"table": t, "count": c} for t, c in by_table.most_common(20)],
        "recommendation": {
            "decision": "STRIP_UNPROJECTED_LEGACY_ROWID_IN_STAGE1_ADAPTER",
            "exact_rule": (
                "Strip `legacy_rowid` from returned row dicts UNLESS the SELECT projection list "
                "explicitly projects `legacy_rowid` under its original unaliased column name `legacy_rowid`."
            ),
            "rationale": (
                f"Rewriting {len(explicit_hits)} explicit + {len(dynamic_hits)} dynamic `SELECT *` sites "
                f"across {len(all_files)} files (including {len(ni_files)} native_identity_inputs files) "
                "creates unnecessary Stage 1 blast radius and risks breaking row-key equality/archive "
                "checksums (`Object.keys(row)` / `dict(row)`). In SQLite/D1, `SELECT *` NEVER returns the "
                "hidden `rowid` column. Note edge case (B5): queries like "
                "`SELECT legacy_rowid AS _archive_rowid, *` (e.g. `oof_hot_archive.py:142`, "
                "`oof_storage_archive.py:93,119`, `legacyHotDataRetirement.ts:267`) alias `legacy_rowid` "
                "while also expanding `*` — stripping `legacy_rowid` whenever it is NOT projected under its "
                "original name preserves exact D1 archive row shape & checksums. "
                f"IMPORTANT: If Stage 1 does NOT adopt adapter stripping, all {len(ni_files)} native_identity_inputs "
                "files above MUST be merged into `S1-B3-consolidated-native-identity`."
            ),
        },
        "explicit_hits": explicit_hits,
        "dynamic_hits": dynamic_hits,
    }


def _classify_like_site(lit: str, match_start: int, rhs: str) -> tuple[bool, str]:
    """Classify whether a SQL `LIKE` site needs `ILIKE` on PostgreSQL (F5)."""
    lhs_window = lit[max(0, match_start - 40) : match_start]
    if rhs.startswith(("'", '"')):
        inner = rhs[1:-1]
        if not re.search(r"[A-Za-z]", inner):
            return (
                False,
                "pattern literal contains no ASCII alphabetic chars; PG LIKE matches SQLite LIKE identically",
            )
        if re.search(r"\bLOWER\s*\([^)]*\)\s*$", lhs_window, re.IGNORECASE) and inner == inner.lower():
            return (
                False,
                "LHS already normalized via LOWER() and pattern literal is lowercase; PG LIKE is safe",
            )
        if re.search(r"\bUPPER\s*\([^)]*\)\s*$", lhs_window, re.IGNORECASE) and inner == inner.upper():
            return (
                False,
                "LHS already normalized via UPPER() and pattern literal is uppercase; PG LIKE is safe",
            )
        return (
            True,
            "pattern literal contains ASCII letters; SQLite LIKE is ASCII case-insensitive while PG LIKE is case-sensitive — rewrite to ILIKE (SPEC §3.7)",
        )
    return (
        True,
        "dynamic bound/interpolated LIKE pattern may contain ASCII letters — rewrite to ILIKE (SPEC §3.7) to preserve SQLite ASCII case-insensitivity",
    )


def scan_a3_dialects(
    repo_root: Path,
    prod_files: list[str],
    catalog: dict[str, dict[str, Any]],
    *,
    unparsed_files_out: list[dict[str, str]] | None = None,
) -> dict[str, Any]:
    """Scan ALL A3 SQLite dialect categories across extracted string literals (F2 + F5 + S2)."""
    dedup_counts: Counter[str] = Counter()
    dedup_files: dict[str, set[str]] = {k: set() for k in ALL_A3_KEYS}
    per_file_hits: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    per_file_extra_flags: dict[str, set[str]] = defaultdict(set)
    all_locations: dict[str, list[dict[str, Any]]] = {k: [] for k in ALL_A3_KEYS}

    json_arrow_locations: list[dict[str, Any]] = []
    json_extended_fn_counts: Counter[str] = Counter()
    like_needs_ilike_count = 0
    like_keep_like_count = 0

    # Pre-compile per-domain table matchers for per-domain attribution
    domain_tables: dict[str, set[str]] = defaultdict(set)
    for tname, info in catalog.items():
        for d in info["domains"]:
            domain_tables[d].add(tname)
    domain_tbl_re: dict[str, re.Pattern[str]] = {}
    for d in DOMAINS:
        tlist = sorted(domain_tables.get(d, set()), key=len, reverse=True)
        if tlist:
            union = "|".join(re.escape(t) for t in tlist)
            domain_tbl_re[d] = re.compile(rf"\b(?:FROM|JOIN|INTO|UPDATE|TABLE)\s+[`\"']?(?:{union})\b", re.IGNORECASE)

    per_domain_counts: dict[str, dict[str, int]] = {d: {k: 0 for k in ALL_A3_KEYS} for d in DOMAINS}
    unattributed_counts: Counter[str] = Counter()

    for rel in prod_files:
        txt = (repo_root / rel).read_text(encoding="utf-8", errors="replace")
        is_py = rel.endswith(".py")
        target_db = "local_sqlite" if rel in LOCAL_SQLITE_FILES else "d1_and_pg"
        tok_errors: list[str] = []
        lits = extract_string_literals(txt, is_py=is_py, errors_out=tok_errors)
        if tok_errors and unparsed_files_out is not None:
            unparsed_files_out.append({"file": rel, "error": tok_errors[0]})

        # File-level fallback domains for fragmented SQL literals (e.g. `"AND json_extract(...) = ?"`)
        file_domains: list[str] = []
        for d, drx in domain_tbl_re.items():
            if drx.search(txt):
                file_domains.append(d)

        for start_ln, lit in lits:
            if len(lit) < 4:
                continue
            lit_domains = [d for d, rx in domain_tbl_re.items() if rx.search(lit)]
            eff_domains = lit_domains if lit_domains else (file_domains if len(file_domains) == 1 else [])

            def _record(
                key: str,
                hit_line: int,
                match_str: str,
                extra: dict[str, Any] | None = None,
            ) -> None:
                dedup_counts[key] += 1
                dedup_files[key].add(rel)
                per_file_hits[rel][key] += 1
                if eff_domains:
                    for dom in eff_domains:
                        per_domain_counts[dom][key] += 1
                else:
                    unattributed_counts[key] += 1
                rec: dict[str, Any] = {
                    "file": rel,
                    "line": hit_line,
                    "match": " ".join(match_str.split())[:120],
                    "target_db": target_db,
                    "domains": eff_domains or ["unattributed"],
                    "pg_rewrite": A3_PG_REWRITE_GUIDANCE[key],
                }
                if extra:
                    rec.update(extra)
                all_locations[key].append(rec)

            # 1. Regex-based A3 categories over string literals
            for key, rx in A3_REGEX_PATTERNS.items():
                for m in rx.finditer(lit):
                    hit_line = start_ln + lit.count("\n", 0, m.start())
                    matched = m.group(0)
                    _record(key, hit_line, matched)
                    if key == "json_funcs":
                        if JSON_ARROW_OP_RE.match(matched):
                            per_file_extra_flags[rel].add("json_arrow_ops")
                            json_arrow_locations.append(
                                {
                                    "file": rel,
                                    "line": hit_line,
                                    "match": " ".join(lit[max(0, m.start() - 20) : m.end() + 25].split())[:120],
                                    "target_db": target_db,
                                    "pg_rewrite": "Rewrite `col -> '$.key'` / `->> '$.key'` to `(col::jsonb) -> 'key'` / `->> 'key'` (PG rejects SQLite JSONPath `'$.*'` on TEXT).",
                                }
                            )
                        else:
                            em = JSON_EXTENDED_FN_RE.match(matched)
                            if em:
                                json_extended_fn_counts[em.group(1).lower()] += 1

            # 2. Balanced-paren scalar MAX(a, b) / MIN(a, b) (F5)
            if SQL_CONTEXT_HINT_RE.search(lit):
                for st, en, fn_name, inner_args in _find_balanced_calls(lit, SCALAR_MAX_MIN_CALL_RE):
                    if _has_top_level_comma(inner_args):
                        hit_line = start_ln + lit.count("\n", 0, st)
                        pg_fn = "GREATEST" if fn_name.upper() == "MAX" else "LEAST"
                        _record(
                            "scalar_max_min",
                            hit_line,
                            lit[st:en],
                            extra={"pg_equivalent": f"{pg_fn}(...)"},
                        )

            # 3. Balanced-paren CAST(... AS REAL) (F5)
            for st, en, _fn, inner_args in _find_balanced_calls(lit, CAST_CALL_RE):
                if re.search(r"\bAS\s+REAL\s*$", inner_args, re.IGNORECASE):
                    hit_line = start_ln + lit.count("\n", 0, st)
                    _record(
                        "cast_as_real",
                        hit_line,
                        lit[st:en],
                        extra={"pg_equivalent": "CAST(... AS DOUBLE PRECISION)"},
                    )

            # 4. SQL LIKE with per-site needs_ilike classification (F5)
            for m in LIKE_OP_RE.finditer(lit):
                hit_line = start_ln + lit.count("\n", 0, m.start())
                rhs = m.group(2)
                needs_ilike, ilike_reason = _classify_like_site(lit, m.start(), rhs)
                if needs_ilike:
                    like_needs_ilike_count += 1
                    per_file_extra_flags[rel].add("like_needs_ilike")
                else:
                    like_keep_like_count += 1
                _record(
                    "like_op",
                    hit_line,
                    lit[max(0, m.start() - 25) : m.end()],
                    extra={
                        "pattern": rhs,
                        "needs_ilike": needs_ilike,
                        "ilike_reason": ilike_reason,
                        "pg_rewrite": (
                            "Rewrite `LIKE` -> `ILIKE` (SPEC §3.7; SQLite ASCII case-insensitive)."
                            if needs_ilike
                            else "Keep `LIKE` (no ASCII case-sensitivity difference)."
                        ),
                    },
                )

    # Dynamic Phase 1 §2b comparison (B9: generated from live counts, no stale hardcoded numbers)
    combined_g_i_t = dedup_counts["group_concat"] + dedup_counts["ifnull"] + dedup_counts["typeof"]
    local_pragma_cnt = sum(1 for h in all_locations["sqlite_master_pragma"] if h["target_db"] == "local_sqlite")
    d1_pragma_cnt = dedup_counts["sqlite_master_pragma"] - local_pragma_cnt
    comparisons: list[tuple[str, int, str]] = [
        (
            "indexed_by",
            dedup_counts["indexed_by"],
            f"String-literal scan across {len(dedup_files['indexed_by'])} prod files (incl. template fragments).",
        ),
        (
            "insert_or_replace",
            dedup_counts["insert_or_replace"],
            f"String-literal scan across {len(dedup_files['insert_or_replace'])} prod files (includes `INSERT OR REPLACE` & `REPLACE INTO`).",
        ),
        (
            "insert_or_ignore",
            dedup_counts["insert_or_ignore"],
            f"String-literal scan across {len(dedup_files['insert_or_ignore'])} prod files (all scan roots, deduplicated).",
        ),
        (
            "group_concat_ifnull_typeof",
            combined_g_i_t,
            f"String-literal breakdown: GROUP_CONCAT={dedup_counts['group_concat']}, IFNULL={dedup_counts['ifnull']}, typeof={dedup_counts['typeof']}.",
        ),
        (
            "sqlite_master_pragma",
            dedup_counts["sqlite_master_pragma"],
            f"String-literal scan catches fragmented `PRAGMA` calls: {d1_pragma_cnt} D1/PG-path + {local_pragma_cnt} local_sqlite across {len(dedup_files['sqlite_master_pragma'])} files.",
        ),
        (
            "glob",
            dedup_counts["glob"],
            f"String-literal scan across all 7 domains ({len(dedup_files['glob'])} files, incl. fragmented WHERE clauses).",
        ),
        (
            "json_funcs",
            dedup_counts["json_funcs"],
            f"Full `json[_*]()` + `->`/`->> '$.*'` ({len(json_arrow_locations)} arrow ops, {sum(json_extended_fn_counts.values())} extended `json/set/insert/remove/array/...` calls) across {len(dedup_files['json_funcs'])} files.",
        ),
        (
            "date_funcs",
            dedup_counts["date_funcs"],
            f"Full `datetime/date/time/strftime/julianday/unixepoch` string-literal scan across {len(dedup_files['date_funcs'])} files (deduplicated vs phase1 multi-domain sum).",
        ),
        (
            "sum_bool_heuristic",
            dedup_counts["sum_bool_heuristic"],
            f"Heuristic `SUM(<comparison>)` excluding `CASE WHEN` across {len(dedup_files['sum_bool_heuristic'])} files.",
        ),
        (
            "scalar_max_min",
            dedup_counts["scalar_max_min"],
            f"SA F5: 2+-arg scalar `MAX/MIN` -> PG `GREATEST/LEAST` across {len(dedup_files['scalar_max_min'])} files.",
        ),
        (
            "instr_func",
            dedup_counts["instr_func"],
            f"SA F5: `instr(a, b)` -> PG `strpos(a, b)` across {len(dedup_files['instr_func'])} files.",
        ),
        (
            "changes_func",
            dedup_counts["changes_func"],
            f"SA F5: `changes()` -> PG `ROW_COUNT` across {len(dedup_files['changes_func'])} files (distinguishing D1 vs local_sqlite).",
        ),
        (
            "cast_as_real",
            dedup_counts["cast_as_real"],
            f"SA F5: `CAST(... AS REAL)` -> PG `DOUBLE PRECISION` (`float8`) across {len(dedup_files['cast_as_real'])} files.",
        ),
        (
            "like_op",
            dedup_counts["like_op"],
            f"SA F5: `LIKE` across {len(dedup_files['like_op'])} files (`needs_ilike={like_needs_ilike_count}`, `keep_like={like_keep_like_count}`).",
        ),
    ]
    phase1_compare: list[dict[str, Any]] = []
    for metric_key, cur_val, reason in comparisons:
        p1 = PHASE1_899E4B5E_BASELINE[metric_key]
        p1_val = p1["phase1_total"]
        phase1_compare.append(
            {
                "metric": metric_key,
                "phase1_899e4b5e": p1_val,
                "current_dedup": int(cur_val),
                "delta": (int(cur_val) - p1_val) if p1_val is not None else None,
                "phase1_method": p1["phase1_method"],
                "delta_explanation": reason,
            }
        )

    # Full locations for every bounded / F5 category (cap only huge json_funcs/date_funcs samples while keeping full F5 + critical lists!)
    full_location_keys = {
        "indexed_by",
        "insert_or_replace",
        "group_concat",
        "ifnull",
        "typeof",
        "sum_bool_heuristic",
        "sqlite_master_pragma",
        "glob",
        "scalar_max_min",
        "instr_func",
        "changes_func",
        "cast_as_real",
        "like_op",
    }
    locations_out: dict[str, list[dict[str, Any]]] = {
        k: (all_locations[k] if k in full_location_keys else all_locations[k][:30]) for k in ALL_A3_KEYS
    }

    return {
        "dedup_counts": {k: int(dedup_counts[k]) for k in ALL_A3_KEYS},
        "dedup_file_counts": {k: len(dedup_files[k]) for k in ALL_A3_KEYS},
        "per_domain_counts": per_domain_counts,
        "unattributed_sql_counts": dict(unattributed_counts),
        "pg_rewrite_guidance": dict(A3_PG_REWRITE_GUIDANCE),
        "json_funcs_breakdown": {
            "total": int(dedup_counts["json_funcs"]),
            "json_arrow_ops_count": len(json_arrow_locations),
            "json_arrow_ops_locations": json_arrow_locations,
            "extended_json_fn_counts": dict(sorted(json_extended_fn_counts.items())),
        },
        "like_summary": {
            "total": int(dedup_counts["like_op"]),
            "needs_ilike_count": like_needs_ilike_count,
            "keep_like_count": like_keep_like_count,
        },
        "order_by_nulls_note": (
            "SQLite `ORDER BY col ASC` places NULLs FIRST (`DESC` places NULLs LAST), whereas PostgreSQL "
            "`ORDER BY col ASC` places NULLs LAST (`DESC` places NULLs FIRST). Stage 1 queries ordering "
            "nullable columns must specify explicit `NULLS FIRST` / `NULLS LAST` when NULL ordering affects semantics."
        ),
        "indexed_by_locations": all_locations["indexed_by"],
        "locations": locations_out,
        "phase1_comparison": phase1_compare,
        "_per_file_a3_counts": {f: dict(v) for f, v in per_file_hits.items()},
        "_per_file_extra_flags": {f: sorted(v) for f, v in per_file_extra_flags.items()},
    }


def build_stage1_pr_batches(
    rowid_hits: list[dict[str, Any]],
    last_row_id_hits: list[dict[str, Any]],
    a3_report: dict[str, Any],
    select_star_report: dict[str, Any],
    classifier: ImpactClassifier,
) -> dict[str, Any]:
    """Group Stage 1 rewrites (rowid + last_row_id + D1-path A3) by native_identity & CD unit (F3)."""
    by_file: dict[str, dict[str, Any]] = {}

    def _ensure(f: str) -> dict[str, Any]:
        return by_file.setdefault(
            f,
            {
                "file": f,
                "target_db": "local_sqlite" if f in LOCAL_SQLITE_FILES else "d1_and_pg",
                "rowid_total": 0,
                "rowid_sql": 0,
                "last_row_id_sql": 0,
                "mandatory_a3_counts": {},
                "adapter_a3_counts": {},
                "categories": set(),
                "domains": set(),
                "native_identity_hit": classifier.is_native_identity(f),
                "cd_units": classifier.cd_units_for(f),
            },
        )

    for h in rowid_hits:
        rec = _ensure(h["file"])
        rec["rowid_total"] += 1
        if h["requires_pg_rewrite"]:
            rec["rowid_sql"] += 1
        rec["categories"].add(h["category"])
        if h["domain"] not in {"none", "local_sqlite"}:
            rec["domains"].add(h["domain"])

    for h in last_row_id_hits:
        rec = _ensure(h["file"])
        if h["requires_pg_rewrite"]:
            rec["last_row_id_sql"] += 1
        rec["categories"].add(h["category"])
        if h["domain"] not in {"none", "local_sqlite"}:
            rec["domains"].add(h["domain"])

    # Incorporate ALL A3 hits (F3: INDEXED BY, OR REPLACE, GROUP_CONCAT, SUM(bool), PRAGMA/sqlite_master,
    # scalar_max_min, instr, changes, cast_as_real, glob, ifnull, typeof, json_arrow_ops, like_needs_ilike)
    per_file_a3: dict[str, dict[str, int]] = a3_report.get("_per_file_a3_counts") or {}
    per_file_flags: dict[str, list[str]] = a3_report.get("_per_file_extra_flags") or {}
    for f, kcounts in per_file_a3.items():
        rec = _ensure(f)
        flags = set(per_file_flags.get(f) or [])
        for k, cnt in kcounts.items():
            if cnt <= 0:
                continue
            if k in STAGE1_MANDATORY_A3_REWRITE_KEYS:
                rec["mandatory_a3_counts"][k] = cnt
                rec["categories"].add(f"a3:{k}")
            else:
                rec["adapter_a3_counts"][k] = cnt
                rec["categories"].add(f"a3_adapter_or_code:{k}")
        if "json_arrow_ops" in flags:
            rec["mandatory_a3_counts"]["json_arrow_ops"] = sum(
                1 for x in a3_report["json_funcs_breakdown"]["json_arrow_ops_locations"] if x["file"] == f
            )
            rec["categories"].add("a3:json_arrow_ops")
        if "like_needs_ilike" in flags:
            rec["mandatory_a3_counts"]["like_needs_ilike"] = sum(
                1 for x in a3_report["locations"]["like_op"] if x["file"] == f and x.get("needs_ilike")
            )
            rec["categories"].add("a3:like_needs_ilike")

    # Always include dataDomainRegistry.ts as the Stage 1 PostgresD1Adapter routing boundary
    # when running against the real repo (if it is in native_identity_set or exists on disk).
    if classifier.is_native_identity("worker/src/lib/dataDomainRegistry.ts"):
        ddr = _ensure("worker/src/lib/dataDomainRegistry.ts")
        ddr["categories"].add("stage1_router_boundary")

    batch_monitoring: list[dict[str, Any]] = []
    batch_controller_only: list[dict[str, Any]] = []
    batch_worker_non_ni: list[dict[str, Any]] = []
    batch_native_identity: list[dict[str, Any]] = []
    adapter_only_ni_files: list[dict[str, Any]] = []
    local_sqlite_ni_files: list[dict[str, Any]] = []
    no_pr_needed: list[dict[str, Any]] = []

    for f in sorted(by_file):
        rec = by_file[f]
        mandatory_a3_total = sum(rec["mandatory_a3_counts"].values())
        adapter_a3_total = sum(rec["adapter_a3_counts"].values())
        is_router = "stage1_router_boundary" in rec["categories"]
        is_local = rec["target_db"] == "local_sqlite"
        needs_mandatory_stage1_edit = (not is_local) and (
            is_router or (rec["rowid_sql"] + rec["last_row_id_sql"] + mandatory_a3_total) > 0
        )

        summary = {
            "file": f,
            "target_db": rec["target_db"],
            "rowid_sql_hits": rec["rowid_sql"],
            "last_row_id_sql_hits": rec["last_row_id_sql"],
            "mandatory_a3_hits": dict(sorted(rec["mandatory_a3_counts"].items())),
            "adapter_or_code_a3_hits": dict(sorted(rec["adapter_a3_counts"].items())),
            "categories": sorted(rec["categories"]),
            "domains": sorted(rec["domains"]),
            "native_identity_hit": rec["native_identity_hit"],
            "cd_units": rec["cd_units"],
        }

        if is_local:
            no_pr_needed.append(summary)
            if rec["native_identity_hit"]:
                local_sqlite_ni_files.append(summary)
        elif needs_mandatory_stage1_edit:
            if rec["native_identity_hit"]:
                batch_native_identity.append(summary)
            elif rec["cd_units"] == ["monitoring"]:
                batch_monitoring.append(summary)
            elif "worker" not in rec["cd_units"]:
                batch_controller_only.append(summary)
            else:
                batch_worker_non_ni.append(summary)
        else:
            if rec["native_identity_hit"] and adapter_a3_total > 0:
                adapter_only_ni_files.append(summary)
            if (rec["rowid_total"] > 0 or rec["last_row_id_sql"] > 0) and adapter_a3_total == 0:
                no_pr_needed.append(summary)

    # Dynamic calculation of total_new_grants_required (NEVER hardcoded!)
    batches_list = [
        {
            "batch_id": "S1-B0-monitoring",
            "new_grant": False,
            "cd_units": ["monitoring"],
            "description": "Monitoring Worker only (`worker/src/monitoring/*`): 0 main Worker CD, 0 controller CD, 0 native identity.",
            "file_count": len(batch_monitoring),
            "files": batch_monitoring,
        },
        {
            "batch_id": "S1-B1-controller-and-tools-non-identity",
            "new_grant": False,
            "cd_units": ["controller_modal"],
            "description": "ml-controller & tools non-identity SQL rewrites / D1-tool retirements (`reuse` admission, 0 new-grant).",
            "file_count": len(batch_controller_only),
            "files": batch_controller_only,
        },
        {
            "batch_id": "S1-B2-worker-non-identity",
            "new_grant": False,
            "cd_units": ["worker", "controller_modal"],
            "description": "Worker non-identity SQL rewrites (rowid + last_row_id + mandatory A3): `reuse` admission, 0 new-grant.",
            "file_count": len(batch_worker_non_ni),
            "files": batch_worker_non_ni,
        },
        {
            "batch_id": "S1-B3-consolidated-native-identity",
            "new_grant": len(batch_native_identity) > 0,
            "cd_units": ["worker", "controller_modal"],
            "description": (
                f"SINGLE consolidated `new-grant` + re-pin train combining `dataDomainRegistry.ts` "
                f"with ALL {len(batch_native_identity)} D1-path native_identity_inputs files requiring "
                "rowid, last_row_id, or mandatory A3 rewrites (INDEXED BY, OR REPLACE, GROUP_CONCAT, "
                "SUM(bool), D1 sqlite_master/PRAGMA, scalar MAX/MIN, instr, CAST AS REAL, json ->, ILIKE)."
            ),
            "file_count": len(batch_native_identity),
            "files": batch_native_identity,
        },
    ]
    total_new_grants = sum(1 for b in batches_list if b["new_grant"])

    # Explicitly verify historical SPEC-known 6 native identity files
    known_6_verification = []
    for f in KNOWN_STAGE1_NATIVE_IDENTITY_FILES:
        rec = by_file.get(f)
        known_6_verification.append(
            {
                "file": f,
                "target_db": "local_sqlite" if f in LOCAL_SQLITE_FILES else "d1_and_pg",
                "in_native_identity_inputs": classifier.is_native_identity(f),
                "cd_units": classifier.cd_units_for(f),
                "rowid_sql_hits": rec["rowid_sql"] if rec else 0,
                "last_row_id_sql_hits": rec["last_row_id_sql"] if rec else 0,
                "mandatory_a3_hits": dict(sorted(rec["mandatory_a3_counts"].items())) if rec else {},
                "stage1_reason": (
                    "Hosts PostgresD1Adapter (Stage 1 central D1/PG routing boundary)"
                    if f == "worker/src/lib/dataDomainRegistry.ts"
                    else (
                        "Local SQLite D1 simulator (`self.db`, target_db=local_sqlite); check parity with B4 decision on `paperSellTransaction.ts:21`"
                        if f == "ml-controller/services/native_paper_sandbox.py"
                        else "Direct SQL `rowid`, `last_insert_rowid()`, or mandatory A3 rewrite in Stage 1"
                    )
                ),
            }
        )

    ss_ni_files = select_star_report.get("native_identity_affected_files") or []
    s1_b3_file_set = {x["file"] for x in batch_native_identity}
    ss_ni_additional = sorted(set(ss_ni_files) - s1_b3_file_set)

    return {
        "policy": "D3: max 1 `new-grant` per release train; isolate non-identity PRs before a single consolidated native-identity train.",
        "total_new_grants_required": total_new_grants,
        "native_identity_mandatory_file_count": len(batch_native_identity),
        "native_identity_spec_correction_note": (
            f"SPEC previously stated 6 native identity files (counting only rowid/last_row_id + router); "
            f"incorporating mandatory D1-path A3 rewrites yields {len(batch_native_identity)} D1-path "
            f"native_identity_inputs files in `S1-B3-consolidated-native-identity` (plus "
            f"{len(local_sqlite_ni_files)} local_sqlite-only native identity files requiring 0 Cloud SQL edits, "
            f"and {len(adapter_only_ni_files)} native identity files touching only adapter-layer A3 "
            "(`insert_or_ignore`/`json_*`/`date_*`))."
        ),
        "known_6_native_identity_verification": known_6_verification,
        "local_sqlite_native_identity_excluded": {
            "description": "Native identity Python files verified to run ONLY against local `sqlite3` / `PrivatePaperStore` (target_db=local_sqlite; 0 Cloud SQL rewrites).",
            "file_count": len(local_sqlite_ni_files),
            "files": local_sqlite_ni_files,
        },
        "select_star_native_identity_conditional": {
            "total_select_star_native_identity_files": len(ss_ni_files),
            "additional_if_no_adapter_stripping": len(ss_ni_additional),
            "files": ss_ni_files,
            "additional_files_not_already_in_s1_b3": ss_ni_additional,
            "rule": (
                f"If Stage 1 adopts adapter stripping of unprojected `legacy_rowid` (recommended), these "
                f"{len(ss_ni_files)} files add 0 `SELECT *` edits. If adapter stripping is NOT adopted, "
                f"all {len(ss_ni_additional)} additional native_identity_inputs files MUST be merged into `S1-B3`."
            ),
        },
        "adapter_layer_a3_native_identity_files": {
            "description": "Native identity files with ONLY `insert_or_ignore`, non-arrow `json_*`, or `date_*` (0 rowid/last_row_id/mandatory A3). Merge into `S1-B3` only if rewritten in code rather than `sv_compat`/adapter.",
            "file_count": len(adapter_only_ni_files),
            "files": adapter_only_ni_files,
        },
        "batches": batches_list,
        "no_pr_needed_zero_impact": {
            "description": "Files whose matches are strictly `comment_or_var_name` or `local_sqlite` (0 Cloud SQL impact).",
            "file_count": len(no_pr_needed),
            "files": no_pr_needed,
        },
    }


def run_audit(
    repo_root: Path,
    scan_roots: tuple[str, ...] = DEFAULT_SCAN_ROOTS,
    *,
    allow_classifier_fallback: bool | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Run full S0-4 audit and return `(rewrite_plan_dict, dialect_counts_dict)`."""
    repo_root = repo_root.resolve()
    rev = get_git_head(repo_root)
    generated_at = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")

    catalog = load_table_catalog(repo_root)
    classifier = ImpactClassifier(repo_root, allow_fallback=allow_classifier_fallback)
    prod_files = discover_prod_files(repo_root, scan_roots=scan_roots)
    dynamic_sets = resolve_dynamic_table_sets(repo_root, catalog)

    unparsed_files: list[dict[str, str]] = []
    rowid_hits = scan_rowid_hits(repo_root, prod_files, catalog, classifier, dynamic_sets)
    last_row_id_hits = scan_last_row_id_hits(repo_root, prod_files, catalog, classifier)
    select_star_report = scan_select_star_legacy(repo_root, prod_files, catalog, classifier)
    a3_report_internal = scan_a3_dialects(repo_root, prod_files, catalog, unparsed_files_out=unparsed_files)
    pr_batches = build_stage1_pr_batches(
        rowid_hits,
        last_row_id_hits,
        a3_report_internal,
        select_star_report,
        classifier,
    )

    # Strip private helper dicts before persisting JSON output
    a3_report = {k: v for k, v in a3_report_internal.items() if not k.startswith("_")}

    cat_counts = Counter(h["category"] for h in rowid_hits)
    rowid_files = sorted({h["file"] for h in rowid_hits})
    rowid_sql_hits = [h for h in rowid_hits if h["requires_pg_rewrite"]]
    last_row_sql_hits = [h for h in last_row_id_hits if h["requires_pg_rewrite"]]
    unclassified_lines = int(cat_counts.get("unclassified", 0))
    unresolved_dynamic_lines = sum(1 for h in rowid_sql_hits if h.get("key_mode") == "UNRESOLVED")
    key_mode_counts = Counter(h["key_mode"] for h in rowid_sql_hits if h.get("key_mode"))

    ratchet_metrics: dict[str, int] = {
        "rowid_sql": len(rowid_sql_hits),
        "rowid_all_lines": len(rowid_hits),
        "last_row_id_sql": len(last_row_sql_hits),
        **a3_report["dedup_counts"],
    }

    local_only_rowid_files = sorted({h["file"] for h in rowid_hits if h["category"] == "local_sqlite"})
    delta_lines = len(rowid_hits) - 175
    delta_files = len(rowid_files) - 36
    spec_delta_note = (
        f"Case-insensitive `\\browid\\b` on `{rev}` matches {len(rowid_hits)} lines / {len(rowid_files)} files "
        f"(delta vs SPEC 175/36: {delta_lines:+d} lines / {delta_files:+d} files; "
        f"local_sqlite files: {', '.join(local_only_rowid_files) or 'none'})."
    )

    stage1_sa_blockers = [
        {
            "id": "B2",
            "title": "`finlab_backfill_runs` INSERT OR REPLACE + MAX(rowid) semantic drift on PG",
            "locations": [
                "tools/finlab_v4_remote_backfill.py:3438",
                "worker/src/monitoring/dataSources.ts:164",
            ],
            "impact": (
                "SQLite `INSERT OR REPLACE` deletes and re-inserts the row with a NEW `rowid`, so "
                "`WHERE rowid = (SELECT MAX(rowid) FROM finlab_backfill_runs)` reads the latest upsert. "
                "PG `ON CONFLICT DO UPDATE` preserves the existing `legacy_rowid` value, changing 'latest row' semantics."
            ),
            "stage1_sa_options": [
                "Reset `legacy_rowid = nextval(...)` inside `ON CONFLICT DO UPDATE`, OR",
                "Switch `dataSources.ts:164` to order by an explicit monotonic timestamp/run_id column.",
            ],
        },
        {
            "id": "B4",
            "title": "`paperSellTransaction.ts:21` `last_insert_rowid()` inside atomic D1 batch",
            "locations": [
                "worker/src/lib/paperSellTransaction.ts:21",
                "ml-controller/services/native_paper_sandbox.py:147",
            ],
            "impact": (
                "`paperSellTransaction.ts:21` runs inside `executeContinuousPaperBatch` (an atomic D1 `db.batch([...])`), "
                "which CANNOT pass a `RETURNING id` output from statement 1 into statement 2 while D1 remains authoritative during Stage 1 dual-write."
            ),
            "stage1_sa_options": [
                "Pre-generate an explicit `order_key` bound into both `paper_orders` and `paper_settlements`, OR",
                "Use a natural-key subquery into `paper_orders` inside statement 2 (works identically in D1 batch, PG transaction, and `native_paper_sandbox.py`).",
            ],
        },
    ]

    pg_concurrency_and_cold_archive_notes = [
        {
            "id": "B3",
            "topic": "PG sequence order != commit visibility order for cross-run `rowid > ?` watermarks",
            "affected_paths": [
                "worker/src/lib/strategyEvidenceMetrics.ts:684,715",
                "ml-controller/services/oof_hot_archive.py:143",
                "ml-controller/services/oof_storage_archive.py:90",
            ],
            "note": (
                "Under concurrent PG writers, transaction B may acquire a higher `legacy_rowid` sequence value "
                "and commit before transaction A; a `legacy_rowid > watermark` scan could skip A. "
                "Stage 1 should evaluate watermark lag / advisory lock / commit-ordered key where concurrent writers exist."
            ),
        },
        {
            "id": "COLD_ARCHIVE_CURSOR_KEY",
            "topic": "Cold archive readers depend on `__cursor_key == D1 rowid`",
            "affected_paths": [
                "worker/src/lib/retentionLearningColdReader.ts",
                "ml-controller/services/retention_learning_history.py",
                "ml-controller/services/retention_archive.py:88",
            ],
            "note": (
                "Archived cold records store D1 `rowid` as `__cursor_key`. S0-5 `load_pg_domain.py` MUST "
                "preserve original `__d1_rowid -> legacy_rowid` values verbatim during migration so hot+cold "
                "deduplication keys remain consistent."
            ),
        },
    ]

    py_version = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"

    rewrite_plan: dict[str, Any] = {
        "schema_version": PLAN_SCHEMA_VERSION,
        "generated_at_utc": generated_at,
        "python_version": py_version,
        "git_rev": rev,
        "scan_roots": list(scan_roots),
        "prod_files_scanned": len(prod_files),
        "unparsed_file_count": len(unparsed_files),
        "unparsed_files": unparsed_files,
        "impact_classifier_source": classifier.source,
        "native_identity_total_inputs": len(classifier.native_identity_set),
        "schema_catalog_summary": {
            "unique_tables": len(catalog),
            "rowid_alias_tables": sum(1 for v in catalog.values() if v["has_rowid_alias"]),
            "legacy_rowid_tables": sum(1 for v in catalog.values() if v["needs_legacy_rowid"]),
            "without_rowid_tables": sum(1 for v in catalog.values() if v["without_rowid"]),
        },
        "rowid_summary": {
            "total_lines": len(rowid_hits),
            "total_files": len(rowid_files),
            "sql_rewrite_lines": len(rowid_sql_hits),
            "sql_rewrite_files": len({h["file"] for h in rowid_sql_hits}),
            "unclassified_lines": unclassified_lines,
            "unresolved_dynamic_lines": unresolved_dynamic_lines,
            "by_category": {cat: int(cat_counts.get(cat, 0)) for cat in sorted(VALID_ROWID_CATEGORIES)},
            "by_key_mode": dict(sorted(key_mode_counts.items())),
            "spec_175_36_delta_note": spec_delta_note,
            "top_files": [
                {"file": f, "lines": c}
                for f, c in Counter(h["file"] for h in rowid_hits).most_common(12)
            ],
        },
        "rowid_hits": rowid_hits,
        "last_row_id_summary": {
            "total_lines": len(last_row_id_hits),
            "sql_rewrite_lines": len(last_row_sql_hits),
            "by_category": dict(Counter(h["category"] for h in last_row_id_hits)),
        },
        "last_row_id_hits": last_row_id_hits,
        "select_star_legacy_rowid": select_star_report,
        "a3_dialect_refresh": a3_report,
        "stage1_pr_batching": pr_batches,
        "stage1_sa_blockers": stage1_sa_blockers,
        "pg_concurrency_and_cold_archive_notes": pg_concurrency_and_cold_archive_notes,
    }

    dialect_counts: dict[str, Any] = {
        "schema_version": COUNTS_SCHEMA_VERSION,
        "generated_at_utc": generated_at,
        "python_version": py_version,
        "git_rev": rev,
        "scan_roots": list(scan_roots),
        "prod_files_scanned": len(prod_files),
        "unparsed_file_count": len(unparsed_files),
        "unparsed_files": unparsed_files,
        "ratchet_metrics": ratchet_metrics,
        "rowid_by_category": rewrite_plan["rowid_summary"]["by_category"],
        "rowid_by_key_mode": rewrite_plan["rowid_summary"]["by_key_mode"],
        "last_row_id_by_category": rewrite_plan["last_row_id_summary"]["by_category"],
        "select_star_legacy_rowid_counts": {
            "explicit_sites": select_star_report["explicit_select_star_count"],
            "explicit_files": select_star_report["explicit_select_star_files"],
            "dynamic_sites": select_star_report["dynamic_select_star_count"],
            "dynamic_files": select_star_report["dynamic_select_star_files"],
        },
        "a3_dedup_file_counts": a3_report["dedup_file_counts"],
        "a3_per_domain_counts": a3_report["per_domain_counts"],
        "a3_like_summary": a3_report["like_summary"],
        "a3_json_arrow_ops_count": a3_report["json_funcs_breakdown"]["json_arrow_ops_count"],
        "phase1_comparison": a3_report["phase1_comparison"],
        "rowid_sql_locations": [f"{h['file']}:{h['line']}" for h in rowid_sql_hits],
        "indexed_by_locations": [f"{h['file']}:{h['line']}" for h in a3_report["indexed_by_locations"]],
    }

    return rewrite_plan, dialect_counts


def render_markdown_report(plan: dict[str, Any], counts: dict[str, Any]) -> str:
    """Render concise, human-reviewable Markdown summary of `rowid_rewrite_plan.json`."""
    rs = plan["rowid_summary"]
    ls = plan["last_row_id_summary"]
    ss = plan["select_star_legacy_rowid"]
    sc = plan["schema_catalog_summary"]
    a3 = plan["a3_dialect_refresh"]
    batches = plan["stage1_pr_batching"]

    lines: list[str] = [
        f"# Card #683 (S0-4 r2): SQLite Dialect Audit & Stage 1 Rewrite Plan (`{plan['git_rev']}`)",
        "",
        f"- Generated UTC: `{plan['generated_at_utc']}`",
        f"- Schema version: `{plan['schema_version']}`",
        f"- Prod files scanned: `{plan['prod_files_scanned']}` (roots: `{', '.join(plan['scan_roots'])}`; excludes tests & `scripts/cloudsql/`)",
        f"- Schema catalog: `{sc['unique_tables']}` unique tables (`{sc['rowid_alias_tables']}` rowid-alias PK, `{sc['legacy_rowid_tables']}` `legacy_rowid`, `{sc['without_rowid_tables']}` `WITHOUT ROWID`)",
        f"- Impact classifier: `{plan['impact_classifier_source']}` (`{plan['native_identity_total_inputs']}` native_identity_inputs)",
        "",
        "## 1. `rowid` Classification Summary (100% Classified, 0 Unresolved Dynamic Targets)",
        "",
        f"- Total `\\browid\\b` lines: **`{rs['total_lines']}` across `{rs['total_files']}` files** (`{rs['sql_rewrite_lines']}` SQL rewrite lines across `{rs['sql_rewrite_files']}` files; `{rs['unclassified_lines']}` unclassified; `{rs['unresolved_dynamic_lines']}` unresolved dynamic).",
        f"- Key modes: `{rs['by_key_mode']}`",
        f"- SPEC `175 / 36` delta: {rs['spec_175_36_delta_note']}",
        "",
        "| Category | Lines | Requires PG Rewrite |",
        "|---|---:|---|",
    ]
    for cat, cnt in rs["by_category"].items():
        if cat == "unclassified" and cnt == 0:
            continue
        req = "No" if cat in {"comment_or_var_name", "local_sqlite"} else "Yes / Retire D1 tool"
        lines.append(f"| `{cat}` | {cnt} | {req} |")

    lines.extend(
        [
            "",
            "## 2. `last_row_id` / `last_insert_rowid` / `lastrowid` Sites",
            "",
            f"Total: **`{ls['total_lines']}`** (`{ls['sql_rewrite_lines']}` requiring Stage 1 PG rewrite).",
            "",
            "| File:Line | Token | Category | Domain | NI Hit | Rewrite Plan |",
            "|---|---|---|---|---|---|",
        ]
    )
    for h in plan["last_row_id_hits"]:
        lines.append(
            f"| `{h['file']}:{h['line']}` | `{h['token']}` | `{h['category']}` | `{h['domain']}` | `{h['native_identity_hit']}` | {h['pg_rewrite_plan']} |"
        )

    lines.extend(
        [
            "",
            "## 3. `SELECT *` on Tables Gaining `legacy_rowid`",
            "",
            f"- Explicit `SELECT *` hitting `legacy_rowid` tables: **`{ss['explicit_select_star_count']}` sites across `{ss['explicit_select_star_files']}` files**",
            f"- Dynamic `SELECT *` (`${{table}}`/`{{table}}`): **`{ss['dynamic_select_star_count']}` sites across `{ss['dynamic_select_star_files']}` files**",
            f"- Combined affected files: **`{ss['total_affected_files']}`** (of which **`{ss['native_identity_affected_files_count']}`** are `native_identity_inputs`)",
            f"- **Recommendation (`{ss['recommendation']['decision']}`)**: {ss['recommendation']['exact_rule']}",
            f"- Rationale: {ss['recommendation']['rationale']}",
            "",
            f"## 4. A3 Dialect Count Refresh vs Phase 1 §2b (`899e4b5e` -> `{plan['git_rev']}`)",
            "",
            f"- `LIKE` breakdown: `{a3['like_summary']['total']}` total (`needs_ilike={a3['like_summary']['needs_ilike_count']}`, `keep_like={a3['like_summary']['keep_like_count']}`)",
            f"- `json_funcs` breakdown: `{a3['json_funcs_breakdown']['total']}` total (`->`/`->> '$.*'`: `{a3['json_funcs_breakdown']['json_arrow_ops_count']}`, extended `json/set/insert/remove/array/...`: `{a3['json_funcs_breakdown']['extended_json_fn_counts']}`)",
            f"- `ORDER BY` NULLs note: {a3['order_by_nulls_note']}",
            "",
            "| Metric | Phase 1 (`899e4b5e`) | Current Dedup | Delta | Explanation |",
            "|---|---:|---:|---:|---|",
        ]
    )
    for row in counts["phase1_comparison"]:
        p1 = "N/A" if row["phase1_899e4b5e"] is None else str(row["phase1_899e4b5e"])
        delta = "N/A" if row["delta"] is None else f"{row['delta']:+d}"
        lines.append(
            f"| `{row['metric']}` | {p1} | {row['current_dedup']} | {delta} | {row['delta_explanation']} |"
        )

    lines.extend(
        [
            "",
            "## 5. Stage 1 PR Batching Plan (D3: Minimize `new-grant`, Includes A3 Rewrites)",
            "",
            f"- Policy: {batches['policy']}",
            f"- Total `new-grant` trains required: **`{batches['total_new_grants_required']}`**",
            f"- SPEC correction: {batches['native_identity_spec_correction_note']}",
            f"- `SELECT *` conditional note: {batches['select_star_native_identity_conditional']['rule']}",
            "",
            "| Batch | `new-grant` | CD Units | Files | Summary |",
            "|---|---|---|---:|---|",
        ]
    )
    for b in batches["batches"]:
        lines.append(
            f"| `{b['batch_id']}` | `{b['new_grant']}` | `{', '.join(b['cd_units'])}` | {b['file_count']} | {b['description']} |"
        )
    lines.append(
        f"| `no-pr-needed` | `False` | `none` | {batches['no_pr_needed_zero_impact']['file_count']} | {batches['no_pr_needed_zero_impact']['description']} |"
    )

    lines.extend(
        [
            "",
            "### `S1-B3-consolidated-native-identity` File Breakdown",
            "",
            "| File | `rowid` | `last_row_id` | Mandatory A3 | Adapter-Layer A3 |",
            "|---|---:|---:|---|---|",
        ]
    )
    s1_b3 = next(b for b in batches["batches"] if b["batch_id"] == "S1-B3-consolidated-native-identity")
    for item in s1_b3["files"]:
        m_a3 = ", ".join(f"{k}={v}" for k, v in item["mandatory_a3_hits"].items()) or "-"
        a_a3 = ", ".join(f"{k}={v}" for k, v in item["adapter_or_code_a3_hits"].items()) or "-"
        lines.append(
            f"| `{item['file']}` | {item['rowid_sql_hits']} | {item['last_row_id_sql_hits']} | `{m_a3}` | `{a_a3}` |"
        )

    lines.extend(
        [
            "",
            "## 6. Stage 1 SA Blockers & Concurrency / Cold-Archive Notes",
            "",
        ]
    )
    for blk in plan["stage1_sa_blockers"]:
        lines.append(f"- **{blk['id']} — {blk['title']}** (`{', '.join(blk['locations'])}`): {blk['impact']}")
    for note in plan["pg_concurrency_and_cold_archive_notes"]:
        lines.append(f"- **{note['id']} — {note['topic']}**: {note['note']}")

    lines.extend(
        [
            "",
            "## 7. All SQL `rowid` Rewrite Items (Non-Comment, Non-Local-SQLite)",
            "",
            "| File:Line | Category | Key Mode | Tables (count) | Domain | NI | PG Rewrite |",
            "|---|---|---|---|---|---|---|",
        ]
    )
    for h in plan["rowid_hits"]:
        if not h["requires_pg_rewrite"]:
            continue
        t_names = [e["table"] for e in h["target_tables"]]
        tbl_disp = t_names[0] if len(t_names) == 1 else f"{t_names[0]}, ... ({len(t_names)} tables)" if t_names else "UNRESOLVED"
        lines.append(
            f"| `{h['file']}:{h['line']}` | `{h['category']}` | `{h['key_mode']}` | `{tbl_disp}` | `{h['domain']}` | `{h['native_identity_hit']}` | {h['pg_rewrite_sql']} |"
        )
    lines.append("")
    return "\n".join(lines)


def validate_baseline(current_counts: dict[str, Any], baseline_counts: Any) -> None:
    """Fail-closed validation of baseline JSON before ratchet comparison (F1)."""
    if not isinstance(baseline_counts, dict):
        raise BaselineValidationError("baseline root must be a JSON object")

    expected_ver = current_counts.get("schema_version")
    actual_ver = baseline_counts.get("schema_version")
    if actual_ver != expected_ver:
        raise BaselineValidationError(
            f"schema_version mismatch: baseline={actual_ver!r} != current={expected_ver!r}"
        )

    expected_roots = current_counts.get("scan_roots")
    actual_roots = baseline_counts.get("scan_roots")
    if not isinstance(actual_roots, list) or actual_roots != expected_roots:
        raise BaselineValidationError(
            f"scan_roots mismatch: baseline={actual_roots!r} != current={expected_roots!r}"
        )

    base_m = baseline_counts.get("ratchet_metrics")
    if not isinstance(base_m, dict):
        raise BaselineValidationError("missing or non-object `ratchet_metrics` in baseline")

    missing = [k for k in RATCHET_KEYS if k not in base_m]
    if missing:
        raise BaselineValidationError(f"missing required ratchet_metrics keys: {', '.join(missing)}")

    bad_types = [
        f"{k}={base_m[k]!r}"
        for k in RATCHET_KEYS
        if type(base_m[k]) is not int or base_m[k] < 0
    ]
    if bad_types:
        raise BaselineValidationError(f"non-integer or negative ratchet_metrics values: {', '.join(bad_types)}")


def compare_against_baseline(current_counts: dict[str, Any], baseline_counts: dict[str, Any]) -> list[dict[str, Any]]:
    """Validate baseline fail-closed (F1) and return all ratchet violations where current > baseline."""
    validate_baseline(current_counts, baseline_counts)
    cur_m = current_counts["ratchet_metrics"]
    base_m = baseline_counts["ratchet_metrics"]
    violations: list[dict[str, Any]] = []
    for key in RATCHET_KEYS:
        c_val = int(cur_m[key])
        b_val = int(base_m[key])
        if c_val > b_val:
            violations.append(
                {
                    "metric": key,
                    "baseline": b_val,
                    "current": c_val,
                    "delta": c_val - b_val,
                }
            )
    return violations


def write_outputs(out_dir: Path, plan: dict[str, Any], counts: dict[str, Any]) -> dict[str, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    plan_json = out_dir / "rowid_rewrite_plan.json"
    plan_md = out_dir / "rowid_rewrite_plan.md"
    counts_json = out_dir / "dialect_counts.json"

    plan_json.write_text(json.dumps(plan, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    counts_json.write_text(json.dumps(counts, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    plan_md.write_text(render_markdown_report(plan, counts), encoding="utf-8")
    return {
        "rowid_rewrite_plan.json": plan_json,
        "rowid_rewrite_plan.md": plan_md,
        "dialect_counts.json": counts_json,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Card #683 (S0-4 r2): SQLite dialect audit (A10 rowid/last_row_id + complete A3 refresh + fail-closed ratchet)."
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path(__file__).resolve().parents[2],
        help="Repository root directory (default: auto-detected from script location).",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=DEFAULT_OUT_DIR,
        help="Output directory for scratch JSON/MD reports (default: FireCuda cloudsql-s1 scratch).",
    )
    parser.add_argument(
        "--baseline",
        type=Path,
        default=None,
        help="Ratchet mode: compare current dialect counts against baseline JSON; exit 1 on increase, exit 2 on invalid baseline.",
    )
    parser.add_argument(
        "--no-write",
        action="store_true",
        help="Do not write output files (useful with --baseline).",
    )
    parser.add_argument(
        "--scan-roots",
        nargs="+",
        default=list(DEFAULT_SCAN_ROOTS),
        help="Repo-relative roots to scan (default: worker/src ml-controller ml-service tools scripts).",
    )
    args = parser.parse_args(argv)

    plan, counts = run_audit(args.repo_root, scan_roots=tuple(args.scan_roots))

    if not args.no_write and args.baseline is None:
        written = write_outputs(args.out_dir, plan, counts)
        rs = plan["rowid_summary"]
        print(
            f"AUDIT_OK: rev={plan['git_rev']} files={plan['prod_files_scanned']} "
            f"rowid={rs['total_lines']} (sql={rs['sql_rewrite_lines']}, unclassified={rs['unclassified_lines']}, unresolved_dynamic={rs['unresolved_dynamic_lines']}) "
            f"last_row_id={plan['last_row_id_summary']['total_lines']} "
            f"select_star_legacy={plan['select_star_legacy_rowid']['explicit_select_star_count']}+{plan['select_star_legacy_rowid']['dynamic_select_star_count']} "
            f"s1_b3_ni={plan['stage1_pr_batching']['native_identity_mandatory_file_count']} "
            f"out={args.out_dir}"
        )
        for name, path in written.items():
            print(f"  wrote {name}: {path.stat().st_size} bytes")

    if args.baseline is not None:
        if plan["unparsed_file_count"] > 0:
            bad = ", ".join(f"{u['file']} ({u['error']})" for u in plan["unparsed_files"][:5])
            print(f"RATCHET_ERROR: unparsed_files={plan['unparsed_file_count']}: {bad}", file=sys.stderr)
            return 2
        if not args.baseline.is_file():
            print(f"RATCHET_ERROR: baseline file not found: {args.baseline}", file=sys.stderr)
            return 2
        try:
            baseline_counts = json.loads(args.baseline.read_text(encoding="utf-8"))
            violations = compare_against_baseline(counts, baseline_counts)
        except (json.JSONDecodeError, OSError, BaselineValidationError) as exc:
            print(f"RATCHET_ERROR: invalid baseline ({args.baseline}): {exc}", file=sys.stderr)
            return 2

        if violations:
            print("RATCHET_FAIL: SQLite dialect count increased above baseline:", file=sys.stderr)
            for v in violations:
                print(
                    f"  - {v['metric']}: baseline={v['baseline']} -> current={v['current']} (+{v['delta']})",
                    file=sys.stderr,
                )
            base_locs = set(baseline_counts.get("rowid_sql_locations") or [])
            cur_locs = set(counts.get("rowid_sql_locations") or [])
            new_locs = sorted(cur_locs - base_locs)
            if new_locs:
                print(f"  new rowid SQL sites: {', '.join(new_locs[:10])}", file=sys.stderr)
            return 1
        print(
            f"RATCHET_OK: all {len(RATCHET_KEYS)} tracked SQLite dialect metrics <= baseline "
            f"(rowid_sql={counts['ratchet_metrics']['rowid_sql']}, indexed_by={counts['ratchet_metrics']['indexed_by']})"
        )
        return 0

    if (
        plan["rowid_summary"]["unclassified_lines"] > 0
        or plan["rowid_summary"]["unresolved_dynamic_lines"] > 0
        or plan["unparsed_file_count"] > 0
    ):
        print(
            f"AUDIT_INCOMPLETE: unclassified={plan['rowid_summary']['unclassified_lines']} "
            f"unresolved_dynamic={plan['rowid_summary']['unresolved_dynamic_lines']} "
            f"unparsed_files={plan['unparsed_file_count']}",
            file=sys.stderr,
        )
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
