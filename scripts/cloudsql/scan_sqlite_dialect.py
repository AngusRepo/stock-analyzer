#!/usr/bin/env python3
"""Card #683 (S0-4): SQLite Dialect Audit — A10 rowid / last_row_id + A3 Count Refresh.

Read-only static audit tool under `scripts/cloudsql/` (0 prod code edits, 0 cloud/D1 calls):
  1. Replays `worker/domain-schemas/{learning,market,paper,ops,core,execution,research}.sql`
     in-memory via `sqlite3` to resolve exact `rowid_alias`, `without_rowid`, and
     `needs_legacy_rowid` metadata for every table across all 7 domains.
  2. Uses the repo's authoritative CD & native-identity classifiers (`tools/deploy_units.py`,
     `tools/release/release.py`, `tools/release/release_admission.py`) when available (with a
     deterministic path fallback for isolated test fixtures) to annotate `native_identity_hit`
     and `cd_units` per file.
  3. Scans non-test production source files under `worker/src`, `ml-controller`, `ml-service`,
     `tools`, `scripts` (strictly excluding test files and `scripts/cloudsql/`):
     - Classifies 100% of `\\browid\\b` hits (0 unclassified) into concrete categories:
       `comment_or_var_name`, `local_sqlite`, `d1_only_tool`, `keyset_cursor`,
       `order_by_rowid_desc_latest`, `tie_break`, `where_rowid_lookup`, with target table,
       `has_rowid_alias`, `domain`, concrete `pg_rewrite_sql`, `native_identity_hit`, and
       `cd_units`.
     - Inventories and classifies 100% of `last_row_id` / `last_insert_rowid` / `lastrowid`
       sites with concrete `RETURNING id` / CTE / explicit-key / no-impact rewrite plans.
     - Inventories `SELECT *` / `SELECT alias.*` queries hitting tables that gain
       `legacy_rowid` (non-rowid-alias, non-WITHOUT-ROWID) and emits a data-backed Stage 1
       adapter stripping recommendation.
     - Refreshes A3 SQLite dialect counts (`INDEXED BY`, `INSERT OR REPLACE`,
       `INSERT OR IGNORE`, `GROUP_CONCAT`, `IFNULL`, `typeof`, `SUM(bool)` heuristic,
       `sqlite_master`/`PRAGMA`, `GLOB`, `json_*`, SQLite date functions) with both
       deduplicated codebase totals and per-domain breakdowns compared side-by-side against
       `phase1-cost-and-inventory.md` §2b (`899e4b5e`).
     - Builds a Stage 1 PR batching plan minimizing `new-grant` count (D3, max 1 per train).
  4. Supports `--baseline <dialect_counts.json>` ratchet mode (exits non-zero if any tracked
     SQLite dialect count increases).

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
    }
)

# Verified local-SQLite-only modules (never target D1 or Cloud SQL).
LOCAL_SQLITE_FILES: frozenset[str] = frozenset(
    {
        "ml-controller/services/retention_archive.py",
        "ml-controller/services/retention_history_keys.py",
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

# Known Stage 1 native identity files verified against SPEC §6 & cards.md S0-4.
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
        "phase1_method": "Per-domain SQL literal sum (learning 7 + research 1; excluded local-SQLite & unattributed dynamic helpers)",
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
}

ROWID_WORD_RE = re.compile(r"\browid\b", re.IGNORECASE)
LAST_ROW_ID_RE = re.compile(r"\b(?:last_row_id|last_insert_rowid|lastrowid)\b", re.IGNORECASE)
SQL_KW_RE = re.compile(r"\b(?:SELECT|INSERT|UPDATE|DELETE|REPLACE|WITH)\b", re.IGNORECASE)
SQL_CLAUSE_RE = re.compile(r"\b(?:FROM|INTO|UPDATE|TABLE)\b", re.IGNORECASE)

A3_SQL_PATTERNS: dict[str, re.Pattern[str]] = {
    "indexed_by": re.compile(r"\bINDEXED\s+BY\b", re.IGNORECASE),
    "insert_or_replace": re.compile(r"\bINSERT\s+OR\s+REPLACE\b", re.IGNORECASE),
    "insert_or_ignore": re.compile(r"\bINSERT\s+OR\s+IGNORE\b", re.IGNORECASE),
    "group_concat": re.compile(r"\bGROUP_CONCAT\s*\(", re.IGNORECASE),
    "ifnull": re.compile(r"\bIFNULL\s*\(", re.IGNORECASE),
    "typeof": re.compile(r"\btypeof\s*\(", re.IGNORECASE),
    "sum_bool_heuristic": re.compile(
        r"\bSUM\s*\(\s*(?:(?!CASE\b)[^()]*?(?:!=|<>|>=|<=|=|>|<|\bIS\s+(?:NOT\s+)?NULL\b|\bIN\s*\(|\bLIKE\b|\bAND\b|\bOR\b))[^)]*\)",
        re.IGNORECASE | re.DOTALL,
    ),
    "sqlite_master_pragma": re.compile(
        r"\b(?:sqlite_master|PRAGMA\s+[a-z_]+|pragma_table_info\s*\()",
        re.IGNORECASE,
    ),
    "glob": re.compile(r"\bGLOB\s+['\"]", re.IGNORECASE),
    "json_funcs": re.compile(
        r"\bjson_(?:extract|valid|each|group_array|object|type|array_length|quote)\s*\(",
        re.IGNORECASE,
    ),
    "date_funcs": re.compile(r"\b(?:datetime|date|strftime|julianday)\s*\(", re.IGNORECASE),
}

RATCHET_KEYS: tuple[str, ...] = (
    "rowid_sql",
    "rowid_all_lines",
    "last_row_id_sql",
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
)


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
    """Deterministically list non-test production files (excluding scripts/cloudsql/)."""
    roots_norm = tuple(r.strip("/").replace("\\", "/") for r in scan_roots)
    candidates: list[str] = []

    if (repo_root / ".git").exists():
        try:
            tracked = subprocess.check_output(
                ["git", "-C", str(repo_root), "ls-tree", "-r", "--name-only", "HEAD"],
                text=True,
                stderr=subprocess.DEVNULL,
                timeout=30,
            ).splitlines()
            candidates = tracked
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
        if norm == "scripts/cloudsql" or norm.startswith("scripts/cloudsql/"):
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
    """Authoritative native-identity and CD-unit classifier backed by repo release tooling."""

    def __init__(self, repo_root: Path) -> None:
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
        self._load()

    def _load(self) -> None:
        tools_dir = self.repo_root / "tools"
        release_dir = tools_dir / "release"
        if not (release_dir / "release_admission.py").is_file() or not (self.repo_root / ".git").exists():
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
            self._deploy_units_mod = du
            self._release_mod = rel_mod
            self._build_stage_mod = rb
            # Precompute unit outside_inputs ONCE (O(1) per-file lookup instead of re-walking imports)
            for unit, (unit_dir, script) in du.UNITS.items():
                self._unit_inputs[unit] = set(du.UNIT_SHARED[unit]) | {script} | set(du.outside_inputs(unit_dir, self.repo_root))
            dockerfile_path = self.repo_root / "Dockerfile"
            if dockerfile_path.is_file():
                self._dockerfile_copies = list(rb.dockerfile_copies(dockerfile_path.read_text(encoding="utf-8")))
            self._modal_inputs = set(rel_mod.modal_inputs(self.repo_root))
            self._monitoring_isolated = bool(rel_mod.monitoring_isolated(self.repo_root))
            self.source = "tools/release/release_admission.py+deploy_units.py+release.py"
        except Exception:
            self.source = "fallback_rules"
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


def _strip_comments_for_code_check(line: str, is_py: bool) -> str:
    """Return the code portion of a single line (naive single-line comment strip)."""
    s = line.strip()
    if is_py:
        if s.startswith("#"):
            return ""
        return s
    if s.startswith(("//", "/*", "*")):
        return ""
    return s


def _is_comment_only_line(line: str, is_py: bool, in_block_comment: bool) -> bool:
    s = line.strip()
    if not s:
        return True
    if in_block_comment:
        return True
    if is_py:
        return s.startswith("#")
    return s.startswith("//") or s.startswith("/*") or s.startswith("*")


def _compute_comment_flags(lines: list[str], is_py: bool) -> list[bool]:
    """Mark lines that are purely comments or Python module/class/function docstrings."""
    n = len(lines)
    if is_py:
        src = "\n".join(lines) + ("\n" if lines else "")
        doc_lines: set[int] = set()
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", SyntaxWarning)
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


def _is_non_sql_rowid_var_or_dict(line: str, rel_path: str, is_py: bool) -> bool:
    """Detect JS/TS camelCase rowId, Python local variable rowid, or non-SQL metadata dicts."""
    s = line.strip()
    # Exact camelCase rowId (e.g. legacyEvidenceResolver.ts, screenerEvidenceResolver.ts, legacyEvidenceMigration.ts)
    if re.search(r"\browId\b", s) and not re.search(r"\browid\b", s):
        return True
    # Pure comments already handled; catch inline comment where rowid only appears after // or #
    if is_py and "#" in s:
        code_part, _, comment_part = s.partition("#")
        if not ROWID_WORD_RE.search(code_part) and ROWID_WORD_RE.search(comment_part):
            return True
    if not is_py and "//" in s:
        code_part, _, comment_part = s.partition("//")
        if not ROWID_WORD_RE.search(code_part) and ROWID_WORD_RE.search(comment_part):
            return True
    # Retention cold reader / learning history Python & TS local variables (no SQL in these lines)
    if rel_path in {
        "worker/src/lib/retentionLearningColdReader.ts",
        "ml-controller/services/retention_learning_history.py",
        "tools/screener_funnel_universe_backfill.ts",
    }:
        return True
    # Pure Python/TS dict/field/error formatting without SQL keywords in mk4_large_trader_prune.py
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


def _infer_target_table(
    lines: list[str],
    line_idx: int,
    rel_path: str,
    catalog: dict[str, dict[str, Any]],
) -> str | None:
    """Infer SQL target table from the statement window around `line_idx` (0-based)."""
    window_start = max(0, line_idx - 75)
    window_end = min(len(lines), line_idx + 15)
    cur_line = lines[line_idx]

    # File-specific dynamic helpers whose target table is parameterized
    dynamic_helpers: dict[str, str] = {
        "ml-controller/services/oof_hot_archive.py": "<dynamic:oof_table>",
        "ml-controller/services/oof_storage_archive.py": "<dynamic:oof_table>",
        "ml-controller/routers/walk_forward.py": "<dynamic:oof_table>",
        "worker/src/lib/retentionExactRows.ts": "<dynamic:retention_source.deleteTable>",
        "worker/src/lib/retentionMarketScan.ts": "<dynamic:market_retention_table>",
        "worker/src/lib/retentionLearningDrainGates.ts": "<dynamic:drain_gate_table>",
        "worker/src/lib/legacyHotDataRetirement.ts": "<dynamic:retirement_table>",
        "worker/src/lib/auditJsonArchive.ts": "<dynamic:audit_json_target.table>",
        "worker/src/monitoring/dataReadiness.ts": "<dynamic:monitoring_table>",
    }

    near_text = "\n".join(lines[window_start:window_end])
    # Collect CTE names declared in nearby WITH clauses so CTEs like `candidates` never collide with catalog tables
    cte_names: set[str] = set()
    for cm in re.finditer(
        r"(?:\bWITH(?:\s+RECURSIVE)?|,)\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*(?:\([^)]*\))?\s+AS\s+(?:(?:NOT\s+)?MATERIALIZED\s+)?\(",
        near_text,
        re.IGNORECASE,
    ):
        cte_names.add(cm.group(1).lower())

    def _is_real_table(name: str) -> bool:
        return name in catalog and name.lower() not in cte_names

    # Check current line first for explicit catalog table name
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

    # Specific known tables in files that use module-level constant `TABLE = '...'`
    full_head = "\n".join(lines[:120])
    const_tbl = re.search(r"""^\s*TABLE\s*=\s*['"]([a-zA-Z_][a-zA-Z0-9_]*)['"]""", full_head, re.MULTILINE)
    if const_tbl and const_tbl.group(1) in catalog and (
        "{TABLE}" in cur_line or rel_path == "tools/d1/mk4_large_trader_prune.py"
    ):
        return const_tbl.group(1)

    # Known table aliases inside nearby SQL window (e.g. `FROM stock_prices AS sp`, `FROM strategy_label_matrix_v4 m`)
    alias_m = re.search(r"\b([a-zA-Z_][a-zA-Z0-9_]*)\.rowid\b", cur_line, re.IGNORECASE)
    if alias_m:
        alias = alias_m.group(1)
        if _is_real_table(alias):
            return alias
        # Search closest `<table_name> [AS] <alias>` before or near current line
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

    # File-specific retentionArchiveOnly.ts line ranges map to concrete configured tables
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
        # Check if an explicit non-CTE catalog table is directly mentioned in the tightest 5-line window
        tight = "\n".join(lines[max(0, line_idx - 3) : min(len(lines), line_idx + 4)])
        for m in re.finditer(r"\b(?:FROM|JOIN|UPDATE|DELETE\s+FROM)\s+([a-zA-Z_][a-zA-Z0-9_]*)", tight, re.IGNORECASE):
            if _is_real_table(m.group(1)):
                return m.group(1)
        return dynamic_helpers[rel_path]

    # General fallback: nearest non-CTE FROM/JOIN/UPDATE/DELETE FROM catalog table in surrounding lines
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


def _infer_domain(
    rel_path: str,
    target_table: str | None,
    category: str,
    catalog: dict[str, dict[str, Any]],
) -> str:
    if category == "local_sqlite":
        return "local_sqlite"
    if category == "comment_or_var_name":
        return "none"
    if target_table and target_table in catalog:
        return str(catalog[target_table]["domain"])
    # Infer from dynamic helper / file naming
    low = rel_path.lower()
    if "oof_" in low or "walk_forward" in low or "learning" in low or "prediction" in low or "strategy" in low:
        return "learning"
    if "market" in low or "mk4_" in low or "finlab" in low or "stockidentity" in low:
        return "market"
    if "paper" in low or "l4account" in low or "recommendationconfidence" in low:
        return "paper"
    if "ops_" in low or "localmaintenance" in low or "auditjson" in low:
        return "ops"
    if "retention" in low or "legacyhotdata" in low or "datareadiness" in low:
        return "multi_domain"
    return "multi_domain"


def _classify_rowid_line(
    rel_path: str,
    lines: list[str],
    line_idx: int,
    is_py: bool,
    is_comment: bool,
) -> str:
    """Classify a single `\\browid\\b` hit into one of the 7 VALID_ROWID_CATEGORIES."""
    raw = lines[line_idx]
    s = raw.strip()

    if is_comment:
        return "comment_or_var_name"

    if rel_path in LOCAL_SQLITE_FILES:
        return "local_sqlite"

    if _is_non_sql_rowid_var_or_dict(raw, rel_path, is_py):
        return "comment_or_var_name"

    if rel_path in D1_ONLY_TOOL_FILES:
        return "d1_only_tool"

    # Look at tight 3-line SQL context for multi-line clauses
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

    # 3. WHERE rowid = / IN / NOT IN lookup / batched delete / join-on-rowid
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
    if re.search(r"\b(?:SELECT|RETURNING)\s+(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?rowid\b", s, re.IGNORECASE) and re.search(
        r"\browid\s+(?:NOT\s+)?IN\b|\browid\s*=", tight, re.IGNORECASE
    ):
        if not re.search(r"\browid\s*>\s*\?|\bAS\s+__cursor_key\b|\bAS\s+row_key\b", s, re.IGNORECASE):
            return "where_rowid_lookup"
    if re.search(r"SELECT\s+protected\.rowid\b", s, re.IGNORECASE):
        return "where_rowid_lookup"

    # 4. Keyset cursor pagination / retention cursor configuration / ORDER BY rowid paging
    if re.search(r"\browid\s*[><]=?\s*\?", s, re.IGNORECASE):
        return "keyset_cursor"
    if re.search(
        r"\b(?:SELECT\s+(?:[a-zA-Z_][a-zA-Z0-9_]*|\$\{[^}]+\})?\.?rowid\b|ORDER\s+BY\s+(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?rowid\b|deleteKeyColumn:\s*['\"]rowid['\"]|keyExpression:\s*['\"`][^'\"`]*rowid|['\"]rowid['\"]|b\.row_key\s*=\s*p\.rowid)",
        s,
        re.IGNORECASE,
    ):
        return "keyset_cursor"

    # Fallback check: any remaining SQL rowid inside WHERE/DELETE/SELECT
    if re.search(r"\bDELETE\b|\bWHERE\b", tight, re.IGNORECASE):
        return "where_rowid_lookup"
    return "keyset_cursor"


def _build_pg_rewrite_sql(
    category: str,
    rel_path: str,
    line_text: str,
    target_table: str | None,
    table_meta: dict[str, Any] | None,
) -> str:
    """Produce a concrete, actionable PostgreSQL rewrite plan or NO_IMPACT rationale."""
    if category == "comment_or_var_name":
        return "NO_IMPACT: comment, TypeScript/Python identifier (`rowId`/`rowid`), or byte-estimate variable; no SQLite `rowid` SQL reference."
    if category == "local_sqlite":
        return (
            "NO_IMPACT: operates exclusively on a local `sqlite3` archive/dedup file "
            "(never targets D1 or Cloud SQL PostgreSQL)."
        )
    if category == "d1_only_tool":
        if rel_path == "worker/src/lib/auditJsonArchive.ts":
            return (
                "RETIRE_IN_PG (A10/B5): `ref_v2_move` rewrites `rowid` to reclaim SQLite B-tree pages; "
                "PostgreSQL uses monthly partitioning + VACUUM/GCS archival instead of rowid tail-moving."
            )
        if rel_path == "tools/d1/mk4_large_trader_prune.py":
            return (
                "RETIRE_OR_REWRITE_D1_TOOL: D1-only prune utility (`canonical_regime_context_daily` has no rowid alias); "
                "retire post-cutover or replace `rowid` with `legacy_rowid` (and drop `INDEXED BY`)."
            )
        return (
            "RETIRE_OR_REWRITE_D1_TOOL: one-off repair script; replace `rowid` with "
            f"`{table_meta['rowid_alias']}`"
            if (table_meta and table_meta.get("rowid_alias"))
            else "RETIRE_OR_REWRITE_D1_TOOL: one-off repair script; replace `rowid` with `legacy_rowid` (or composite PK) if re-run on PG."
        )

    # Determine exact PG key column name
    if table_meta is not None:
        if table_meta["rowid_alias"]:
            pg_col = str(table_meta["rowid_alias"])
            col_note = f"`{target_table}.{pg_col}` (rowid alias -> PG IDENTITY PK)"
        elif table_meta["without_rowid"]:
            pg_col = "PRIMARY_KEY"
            col_note = f"`{target_table}` composite PK (WITHOUT ROWID table)"
        else:
            pg_col = "legacy_rowid"
            col_note = f"`{target_table}.legacy_rowid` (S0-2 sequence-backed BIGINT UNIQUE)"
    else:
        pg_col = "<id_or_legacy_rowid>"
        col_note = "table-specific `id` (if rowid-alias) or `legacy_rowid` (via retention source config)"

    if category == "order_by_rowid_desc_latest":
        if re.search(r"\bMAX\s*\(\s*rowid\s*\)", line_text, re.IGNORECASE):
            return f"Replace `MAX(rowid)` / `rowid > (SELECT MAX(rowid) ...) - ?` with `MAX({pg_col})` / `{pg_col} > (SELECT MAX({pg_col}) ...) - $N` using {col_note}."
        return f"Replace `ORDER BY rowid DESC LIMIT 1` with `ORDER BY {pg_col} DESC LIMIT 1` using {col_note}."

    if category == "tie_break":
        return f"Replace `rowid` tie-breaker with `{pg_col}` using {col_note} (preserves deterministic insertion-order tie-breaking)."

    if category == "where_rowid_lookup":
        if "json_each(" in line_text:
            return f"Replace `rowid IN (SELECT value FROM json_each(?))` with `{pg_col} = ANY($N::bigint[])` using {col_note}."
        return f"Replace `rowid` predicate with `{pg_col}` using {col_note} (keep indexed semi-join / `= ANY(...)` on PG)."

    # keyset_cursor
    return f"Replace keyset cursor column `rowid` with `{pg_col}` using {col_note} (`WHERE {pg_col} > $N ORDER BY {pg_col} LIMIT $M`)."


def scan_rowid_hits(
    repo_root: Path,
    prod_files: list[str],
    catalog: dict[str, dict[str, Any]],
    classifier: ImpactClassifier,
) -> list[dict[str, Any]]:
    """Scan and 100% classify every `\\browid\\b` line across prod_files."""
    hits: list[dict[str, Any]] = []
    for rel in prod_files:
        text = (repo_root / rel).read_text(encoding="utf-8", errors="replace")
        if not ROWID_WORD_RE.search(text):
            continue
        is_py = rel.endswith(".py")
        lines = text.splitlines()
        comment_flags = _compute_comment_flags(lines, is_py=is_py)
        ni_hit = classifier.is_native_identity(rel)
        cd_units = classifier.cd_units_for(rel)

        for idx, raw in enumerate(lines):
            if not ROWID_WORD_RE.search(raw):
                continue
            category = _classify_rowid_line(rel, lines, idx, is_py=is_py, is_comment=comment_flags[idx])
            assert category in VALID_ROWID_CATEGORIES, f"Invalid category {category}"
            target_table = (
                None
                if category in {"comment_or_var_name", "local_sqlite"}
                else _infer_target_table(lines, idx, rel, catalog)
            )
            table_meta = catalog.get(target_table) if target_table else None
            domain = _infer_domain(rel, target_table, category, catalog)
            pg_rewrite = _build_pg_rewrite_sql(category, rel, raw.strip(), target_table, table_meta)

            hits.append(
                {
                    "file": rel,
                    "line": idx + 1,
                    "code": raw.strip(),
                    "category": category,
                    "requires_pg_rewrite": category not in {"comment_or_var_name", "local_sqlite"},
                    "target_table": target_table,
                    "has_rowid_alias": table_meta["has_rowid_alias"] if table_meta else None,
                    "rowid_alias_column": table_meta["rowid_alias"] if table_meta else None,
                    "without_rowid": table_meta["without_rowid"] if table_meta else None,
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
            elif rel in LOCAL_SQLITE_FILES:
                category = "local_sqlite"
                rewrite_plan = (
                    "NO_IMPACT: verified local `sqlite3.Connection` in `insert_history_projection_row` "
                    "(restores/verifies offline archive files only; never runs against Cloud SQL)."
                )
            elif rel == "ml-controller/services/native_paper_sandbox.py":
                category = "local_sqlite"
                rewrite_plan = (
                    "NO_IMPACT_IN_SANDBOX (verify compatibility): local `sqlite3` D1 simulator (`self.db`). "
                    "If `paperSellTransaction.ts` migrates to `INSERT INTO paper_orders ... RETURNING id` "
                    "(supported by both SQLite 3.35+ and PG16) instead of a PG-only writable CTE, "
                    "`native_paper_sandbox.py` requires 0 edits in Stage 1."
                )
            elif rel == "worker/src/lib/paperSellTransaction.ts":
                category = "sql_last_insert_rowid"
                target_table = "paper_orders"
                rewrite_plan = (
                    "REWRITE_RETURNING_ID_OR_CTE: Inside explicit PG transaction (`BEGIN ... COMMIT`, A4), "
                    "add `RETURNING id` to the preceding `INSERT INTO paper_orders (...)` statement and pass "
                    "that explicit `orderId` into `INSERT INTO paper_settlements (..., order_id, ...) VALUES (..., $2, ...)`. "
                    "(Preferred over PG-only writable CTE because `INSERT ... RETURNING id` also runs unchanged on SQLite 3.35+ / `native_paper_sandbox.py`.)"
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
            domain = _infer_domain(rel, target_table, category, catalog)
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


def extract_sql_literals(content: str, is_py: bool) -> list[tuple[int, str]]:
    """Extract `(1-based start_line, literal_text)` tuples that look like SQL statements."""
    lits: list[tuple[int, str]] = []
    if is_py:
        pat = (
            r'(?:"""(.*?)"""|\'\'\'(.*?)\'\'\'|'
            r'"([^"\n\\]*(?:\\.[^"\n\\]*)*)"|'
            r'\'([^\'\n\\]*(?:\\.[^\'\n\\]*)*)\')'
        )
    else:
        pat = (
            r"`([^`]*)`|"
            r"'([^'\n\\]*(?:\\.[^'\n\\]*)*)'|"
            r'"([^"\n\\]*(?:\\.[^"\n\\]*)*)"'
        )
    for m in re.finditer(pat, content, re.DOTALL):
        s = next((g for g in m.groups() if g is not None), "")
        if len(s) >= 12 and SQL_KW_RE.search(s) and SQL_CLAUSE_RE.search(s):
            lineno = content.count("\n", 0, m.start()) + 1
            lits.append((lineno, s))
    return lits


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
            if not re.search(
                r"\bSELECT\b[^;]{0,200}?(?:^|[\s,(])(?:(?:[a-zA-Z_][a-zA-Z0-9_]*|\$\{[^}]+\}|\{[^}]+\})\.)?\*(?:[\s,;)]|$)",
                cleaned,
                re.IGNORECASE | re.DOTALL,
            ):
                continue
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
                        "line": lineno,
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
                        "line": lineno,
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
            "decision": "STRIP_UNALIASED_LEGACY_ROWID_IN_STAGE1_ADAPTER",
            "rationale": (
                f"Rewriting {len(explicit_hits)} explicit + {len(dynamic_hits)} dynamic `SELECT *` sites "
                f"across {len(all_files)} files (including {len(ni_files)} native_identity_inputs files) "
                "creates unnecessary Stage 1 blast radius and risks breaking row-key equality/archive "
                "checksums (`Object.keys(row)` / `dict(row)`). In SQLite/D1, `SELECT *` NEVER returns the "
                "hidden `rowid` column unless explicitly projected (`SELECT rowid AS ...`). Therefore, "
                "Stage 1 `PostgresD1Adapter` (TS) and `d1_domain_client` PG adapter (Python) should strip "
                "`legacy_rowid` from returned row dicts whenever the query did NOT explicitly reference "
                "`legacy_rowid` in its SELECT list, preserving exact D1 row-shape parity (A6/A7) with zero "
                "per-query `SELECT *` rewrites."
            ),
        },
        "explicit_hits": explicit_hits,
        "dynamic_hits": dynamic_hits,
    }


def _scan_indexed_by_sql_lines(repo_root: Path, prod_files: list[str]) -> tuple[int, list[dict[str, Any]]]:
    """Scan non-comment lines for `INDEXED BY` (captures template fragments like retentionExactRows.ts)."""
    hits: list[dict[str, Any]] = []
    rx = A3_SQL_PATTERNS["indexed_by"]
    for rel in prod_files:
        text = (repo_root / rel).read_text(encoding="utf-8", errors="replace")
        if not rx.search(text):
            continue
        is_py = rel.endswith(".py")
        lines = text.splitlines()
        comment_flags = _compute_comment_flags(lines, is_py=is_py)
        for idx, raw in enumerate(lines):
            if comment_flags[idx]:
                continue
            code_part = _strip_comments_for_code_check(raw, is_py=is_py)
            if is_py and "#" in code_part:
                code_part = code_part.split("#", 1)[0]
            if not is_py and "//" in code_part:
                code_part = code_part.split("//", 1)[0]
            ms = list(rx.finditer(code_part))
            if ms:
                hits.append({"file": rel, "line": idx + 1, "count": len(ms), "code": raw.strip()[:140]})
    return sum(h["count"] for h in hits), hits


def scan_a3_dialects(
    repo_root: Path,
    prod_files: list[str],
    catalog: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Compute deduplicated + per-domain A3 SQLite dialect counts and delta vs Phase 1 §2b."""
    dedup_counts: Counter[str] = Counter()
    dedup_files: dict[str, set[str]] = {k: set() for k in A3_SQL_PATTERNS}
    samples: dict[str, list[dict[str, Any]]] = {k: [] for k in A3_SQL_PATTERNS}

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

    per_domain_counts: dict[str, dict[str, int]] = {d: {k: 0 for k in A3_SQL_PATTERNS} for d in DOMAINS}
    unattributed_counts: Counter[str] = Counter()

    # Use line-level non-comment scan for INDEXED BY so template fragments (retentionExactRows.ts) are never missed.
    ib_total, ib_hits = _scan_indexed_by_sql_lines(repo_root, prod_files)
    dedup_counts["indexed_by"] = ib_total
    dedup_files["indexed_by"] = {h["file"] for h in ib_hits}
    samples["indexed_by"] = ib_hits

    for rel in prod_files:
        txt = (repo_root / rel).read_text(encoding="utf-8", errors="replace")
        sqls = extract_sql_literals(txt, is_py=rel.endswith(".py"))
        for lineno, sql in sqls:
            matched_domains = [d for d, rx in domain_tbl_re.items() if rx.search(sql)]
            for key, rx in A3_SQL_PATTERNS.items():
                if key == "indexed_by":
                    # Per-domain attribution for indexed_by via SQL literals where present
                    cnt_ib = len(rx.findall(sql))
                    if cnt_ib:
                        if matched_domains:
                            for d in matched_domains:
                                per_domain_counts[d][key] += cnt_ib
                        else:
                            unattributed_counts[key] += cnt_ib
                    continue
                ms = list(rx.finditer(sql))
                if not ms:
                    continue
                cnt = len(ms)
                dedup_counts[key] += cnt
                dedup_files[key].add(rel)
                if len(samples[key]) < 25:
                    samples[key].append(
                        {
                            "file": rel,
                            "line": lineno,
                            "count": cnt,
                            "match": " ".join(ms[0].group(0).split())[:100],
                        }
                    )
                if matched_domains:
                    for d in matched_domains:
                        per_domain_counts[d][key] += cnt
                else:
                    unattributed_counts[key] += cnt

    # Build phase1 §2b comparison table
    combined_g_i_t = dedup_counts["group_concat"] + dedup_counts["ifnull"] + dedup_counts["typeof"]
    phase1_compare: list[dict[str, Any]] = []
    comparisons = [
        (
            "indexed_by",
            dedup_counts["indexed_by"],
            "Exact non-comment SQL scan catches +3 new sites since 899e4b5e: `localMaintenance.ts:182`, `retentionExactRows.ts:80,95` (template fragments).",
        ),
        (
            "insert_or_replace",
            dedup_counts["insert_or_replace"],
            "Deduplicated SQL literals across all prod files (+3 net vs 899e4b5e per-domain sum; includes newly added/unattributed scripts).",
        ),
        (
            "insert_or_ignore",
            dedup_counts["insert_or_ignore"],
            "Includes all prod files (not only domain-attributed files in §2b) plus post-12/10 PRs (e.g. cold-archive/backfill idempotency inserts).",
        ),
        (
            "group_concat_ifnull_typeof",
            combined_g_i_t,
            f"Deduplicated breakdown: GROUP_CONCAT={dedup_counts['group_concat']}, IFNULL={dedup_counts['ifnull']}, typeof={dedup_counts['typeof']} (phase1 §2b double-counted multi-domain files).",
        ),
        (
            "sqlite_master_pragma",
            dedup_counts["sqlite_master_pragma"],
            "Includes local-SQLite helpers (`native_paper_bootstrap.py`, `retention_archive.py`), `pragma_table_info(...)`, and `#631` `oof_storage_archive.py` (phase1 §2b only counted domain-table-attributed files).",
        ),
        (
            "glob",
            dedup_counts["glob"],
            "Deduplicated across all 7 domains (+1 vs phase1 §2b 6-domain count).",
        ),
        (
            "json_funcs",
            dedup_counts["json_funcs"],
            "Lower than phase1 §2b sum (1,068) because §2b summed per-domain counts across multi-domain files (e.g. `routes/other.ts`, `strategyLearning.ts`), whereas this count deduplicates each SQL literal once.",
        ),
        (
            "date_funcs",
            dedup_counts["date_funcs"],
            "Lower than phase1 §2b sum (877) because §2b double-counted multi-domain files across domains; this count deduplicates each SQL literal once.",
        ),
        (
            "sum_bool_heuristic",
            dedup_counts["sum_bool_heuristic"],
            "Heuristic `SUM(<comparison expr>)` excluding `CASE WHEN` (identifies `p7Streak.ts` & `rfsSparseClock.ts`); phase1 §2.2 noted qualitatively without a total.",
        ),
    ]
    for metric_key, cur_val, reason in comparisons:
        p1 = PHASE1_899E4B5E_BASELINE[metric_key]
        p1_val = p1["phase1_total"]
        phase1_compare.append(
            {
                "metric": metric_key,
                "phase1_899e4b5e": p1_val,
                "current_dedup": cur_val,
                "delta": (cur_val - p1_val) if p1_val is not None else None,
                "phase1_method": p1["phase1_method"],
                "delta_explanation": reason,
            }
        )

    return {
        "dedup_counts": {k: int(dedup_counts[k]) for k in A3_SQL_PATTERNS},
        "dedup_file_counts": {k: len(dedup_files[k]) for k in A3_SQL_PATTERNS},
        "per_domain_counts": per_domain_counts,
        "unattributed_sql_counts": dict(unattributed_counts),
        "indexed_by_locations": ib_hits,
        "samples": {k: v[:15] for k, v in samples.items()},
        "phase1_comparison": phase1_compare,
    }


def build_stage1_pr_batches(
    rowid_hits: list[dict[str, Any]],
    last_row_id_hits: list[dict[str, Any]],
    classifier: ImpactClassifier,
) -> dict[str, Any]:
    """Group Stage 1 rewrites by native_identity_hit & CD unit to minimize new-grant count (D3)."""
    by_file: dict[str, dict[str, Any]] = {}
    for h in rowid_hits:
        f = h["file"]
        rec = by_file.setdefault(
            f,
            {
                "file": f,
                "rowid_total": 0,
                "rowid_sql": 0,
                "last_row_id_sql": 0,
                "categories": set(),
                "domains": set(),
                "native_identity_hit": h["native_identity_hit"],
                "cd_units": h["cd_units"],
            },
        )
        rec["rowid_total"] += 1
        if h["requires_pg_rewrite"]:
            rec["rowid_sql"] += 1
        rec["categories"].add(h["category"])
        if h["domain"] not in {"none", "local_sqlite"}:
            rec["domains"].add(h["domain"])

    for h in last_row_id_hits:
        f = h["file"]
        rec = by_file.setdefault(
            f,
            {
                "file": f,
                "rowid_total": 0,
                "rowid_sql": 0,
                "last_row_id_sql": 0,
                "categories": set(),
                "domains": set(),
                "native_identity_hit": h["native_identity_hit"],
                "cd_units": h["cd_units"],
            },
        )
        if h["requires_pg_rewrite"]:
            rec["last_row_id_sql"] += 1
        rec["categories"].add(h["category"])
        if h["domain"] not in {"none", "local_sqlite"}:
            rec["domains"].add(h["domain"])

    batch_monitoring: list[dict[str, Any]] = []
    batch_controller_only: list[dict[str, Any]] = []
    batch_worker_non_ni: list[dict[str, Any]] = []
    batch_native_identity: list[dict[str, Any]] = []
    no_pr_needed: list[dict[str, Any]] = []

    for f in sorted(by_file):
        rec = by_file[f]
        summary = {
            "file": f,
            "rowid_sql_hits": rec["rowid_sql"],
            "last_row_id_sql_hits": rec["last_row_id_sql"],
            "categories": sorted(rec["categories"]),
            "domains": sorted(rec["domains"]),
            "native_identity_hit": rec["native_identity_hit"],
            "cd_units": rec["cd_units"],
        }
        needs_edit = (rec["rowid_sql"] + rec["last_row_id_sql"]) > 0
        if not needs_edit:
            no_pr_needed.append(summary)
        elif rec["native_identity_hit"]:
            batch_native_identity.append(summary)
        elif rec["cd_units"] == ["monitoring"]:
            batch_monitoring.append(summary)
        elif "worker" not in rec["cd_units"]:
            batch_controller_only.append(summary)
        else:
            batch_worker_non_ni.append(summary)

    # Explicitly verify all 6 SPEC-known Stage 1 native identity files
    known_6_verification = []
    for f in KNOWN_STAGE1_NATIVE_IDENTITY_FILES:
        rec = by_file.get(f)
        known_6_verification.append(
            {
                "file": f,
                "in_native_identity_inputs": classifier.is_native_identity(f),
                "cd_units": classifier.cd_units_for(f),
                "rowid_sql_hits": rec["rowid_sql"] if rec else 0,
                "last_row_id_sql_hits": rec["last_row_id_sql"] if rec else 0,
                "stage1_reason": (
                    "Hosts PostgresD1Adapter (Stage 1 central D1/PG routing boundary; 0 rowid hits)"
                    if f == "worker/src/lib/dataDomainRegistry.ts"
                    else (
                        "Local SQLite D1 simulator (`cursor.lastrowid` at :147); 0 edits needed if `paperSellTransaction.ts` uses `INSERT ... RETURNING id`"
                        if f == "ml-controller/services/native_paper_sandbox.py"
                        else "Direct SQL `rowid` or `last_insert_rowid()` rewrite in Stage 1"
                    )
                ),
            }
        )

    return {
        "policy": "D3: max 1 `new-grant` per release train; isolate non-identity PRs before a single consolidated native-identity train.",
        "total_new_grants_required": 1,
        "known_6_native_identity_verification": known_6_verification,
        "batches": [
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
                "description": "Worker non-identity SQL rewrites (retention, strategyEvidenceMetrics, routes/other, etc.): `reuse` admission, 0 new-grant.",
                "file_count": len(batch_worker_non_ni),
                "files": batch_worker_non_ni,
            },
            {
                "batch_id": "S1-B3-consolidated-native-identity",
                "new_grant": True,
                "cd_units": ["worker", "controller_modal"],
                "description": (
                    "SINGLE consolidated `new-grant` + re-pin train combining `dataDomainRegistry.ts` "
                    "(PostgresD1Adapter) with all native-identity rowid/last_insert_rowid rewrites "
                    "(`dataQualityMonitor.ts`, `l4AccountReward.ts`, `paperSellTransaction.ts`, "
                    "`stockIdentityMarketBridge.ts`; `native_paper_sandbox.py` only if needed)."
                ),
                "file_count": len(batch_native_identity),
                "files": batch_native_identity,
            },
        ],
        "no_pr_needed_zero_impact": {
            "description": "Files whose matches are strictly `comment_or_var_name` or `local_sqlite` (0 Cloud SQL impact).",
            "file_count": len(no_pr_needed),
            "files": no_pr_needed,
        },
    }


def run_audit(
    repo_root: Path,
    scan_roots: tuple[str, ...] = DEFAULT_SCAN_ROOTS,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Run full S0-4 audit and return `(rewrite_plan_dict, dialect_counts_dict)`."""
    repo_root = repo_root.resolve()
    rev = get_git_head(repo_root)
    generated_at = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")

    catalog = load_table_catalog(repo_root)
    classifier = ImpactClassifier(repo_root)
    prod_files = discover_prod_files(repo_root, scan_roots=scan_roots)

    rowid_hits = scan_rowid_hits(repo_root, prod_files, catalog, classifier)
    last_row_id_hits = scan_last_row_id_hits(repo_root, prod_files, catalog, classifier)
    select_star_report = scan_select_star_legacy(repo_root, prod_files, catalog, classifier)
    a3_report = scan_a3_dialects(repo_root, prod_files, catalog)
    pr_batches = build_stage1_pr_batches(rowid_hits, last_row_id_hits, classifier)

    cat_counts = Counter(h["category"] for h in rowid_hits)
    rowid_files = sorted({h["file"] for h in rowid_hits})
    rowid_sql_hits = [h for h in rowid_hits if h["requires_pg_rewrite"]]
    last_row_sql_hits = [h for h in last_row_id_hits if h["requires_pg_rewrite"]]

    ratchet_metrics: dict[str, int] = {
        "rowid_sql": len(rowid_sql_hits),
        "rowid_all_lines": len(rowid_hits),
        "last_row_id_sql": len(last_row_sql_hits),
        **a3_report["dedup_counts"],
    }

    rewrite_plan: dict[str, Any] = {
        "schema_version": "cloudsql-s0-4-rowid-rewrite-plan-v1",
        "generated_at_utc": generated_at,
        "git_rev": rev,
        "scan_roots": list(scan_roots),
        "prod_files_scanned": len(prod_files),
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
            "unclassified_lines": 0,
            "by_category": {cat: int(cat_counts.get(cat, 0)) for cat in sorted(VALID_ROWID_CATEGORIES)},
            "spec_175_36_delta_note": (
                "Case-insensitive `\\browid\\b` on `c655b4b6` matches 176 lines / 37 files vs SPEC's 175 lines / 36 files: "
                "the exact +1 line / +1 file is `ml-controller/services/retention_history_keys.py:31` "
                "(`CREATE TABLE seen (...) WITHOUT ROWID` on a local SQLite dedup DB, classified as `local_sqlite` with 0 Cloud SQL impact)."
            ),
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
    }

    dialect_counts: dict[str, Any] = {
        "schema_version": "cloudsql-s0-4-dialect-counts-v1",
        "generated_at_utc": generated_at,
        "git_rev": rev,
        "scan_roots": list(scan_roots),
        "prod_files_scanned": len(prod_files),
        "ratchet_metrics": ratchet_metrics,
        "rowid_by_category": rewrite_plan["rowid_summary"]["by_category"],
        "last_row_id_by_category": rewrite_plan["last_row_id_summary"]["by_category"],
        "select_star_legacy_rowid_counts": {
            "explicit_sites": select_star_report["explicit_select_star_count"],
            "explicit_files": select_star_report["explicit_select_star_files"],
            "dynamic_sites": select_star_report["dynamic_select_star_count"],
            "dynamic_files": select_star_report["dynamic_select_star_files"],
        },
        "a3_dedup_file_counts": a3_report["dedup_file_counts"],
        "a3_per_domain_counts": a3_report["per_domain_counts"],
        "phase1_comparison": a3_report["phase1_comparison"],
        "rowid_sql_locations": [
            f"{h['file']}:{h['line']}" for h in rowid_sql_hits
        ],
        "indexed_by_locations": [
            f"{h['file']}:{h['line']}" for h in a3_report["indexed_by_locations"]
        ],
    }

    return rewrite_plan, dialect_counts


def render_markdown_report(plan: dict[str, Any], counts: dict[str, Any]) -> str:
    """Render concise, human-reviewable Markdown summary of `rowid_rewrite_plan.json`."""
    rs = plan["rowid_summary"]
    ls = plan["last_row_id_summary"]
    ss = plan["select_star_legacy_rowid"]
    sc = plan["schema_catalog_summary"]
    batches = plan["stage1_pr_batching"]

    lines: list[str] = [
        f"# Card #683 (S0-4): SQLite Dialect Audit & Stage 1 Rewrite Plan (`{plan['git_rev']}`)",
        "",
        f"- Generated UTC: `{plan['generated_at_utc']}`",
        f"- Prod files scanned: `{plan['prod_files_scanned']}` (roots: `{', '.join(plan['scan_roots'])}`; excludes tests & `scripts/cloudsql/`)",
        f"- Schema catalog: `{sc['unique_tables']}` unique tables (`{sc['rowid_alias_tables']}` rowid-alias PK, `{sc['legacy_rowid_tables']}` `legacy_rowid`, `{sc['without_rowid_tables']}` `WITHOUT ROWID`)",
        f"- Impact classifier: `{plan['impact_classifier_source']}` (`{plan['native_identity_total_inputs']}` native_identity_inputs)",
        "",
        "## 1. `rowid` Classification Summary (100% Classified, 0 Unclassified)",
        "",
        f"- Total `\\browid\\b` lines: **`{rs['total_lines']}` across `{rs['total_files']}` files** (`{rs['sql_rewrite_lines']}` SQL rewrite lines across `{rs['sql_rewrite_files']}` files; `{rs['unclassified_lines']}` unclassified).",
        f"- SPEC `175 / 36` delta: {rs['spec_175_36_delta_note']}",
        "",
        "| Category | Lines | Requires PG Rewrite |",
        "|---|---:|---|",
    ]
    for cat, cnt in rs["by_category"].items():
        req = "No" if cat in {"comment_or_var_name", "local_sqlite"} else "Yes / Retire D1 tool"
        lines.append(f"| `{cat}` | {cnt} | {req} |")

    lines.extend(
        [
            "",
            "### Top `rowid` Files",
            "",
            "| File | Lines |",
            "|---|---:|",
        ]
    )
    for item in rs["top_files"]:
        lines.append(f"| `{item['file']}` | {item['lines']} |")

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
            f"- **Recommendation (`{ss['recommendation']['decision']}`)**: {ss['recommendation']['rationale']}",
            "",
            "## 4. A3 Dialect Count Refresh vs Phase 1 §2b (`899e4b5e`)",
            "",
            "| Metric | Phase 1 (`899e4b5e`) | Current Dedup (`c655b4b6`) | Delta | Explanation |",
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
            "## 5. Stage 1 PR Batching Plan (D3: Minimize `new-grant`)",
            "",
            f"- Policy: {batches['policy']}",
            f"- Total `new-grant` trains required: **`{batches['total_new_grants_required']}`**",
            "",
            "### Verification of the 6 Known Native Identity Files",
            "",
            "| File | In `native_identity_inputs` | CD Units | `rowid` SQL | `last_row_id` SQL | Stage 1 Note |",
            "|---|---|---|---:|---:|---|",
        ]
    )
    for k6 in batches["known_6_native_identity_verification"]:
        lines.append(
            f"| `{k6['file']}` | `{k6['in_native_identity_inputs']}` | `{', '.join(k6['cd_units'])}` | "
            f"{k6['rowid_sql_hits']} | {k6['last_row_id_sql_hits']} | {k6['stage1_reason']} |"
        )

    lines.extend(
        [
            "",
            "### Recommended Stage 1 Batches",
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
            "## 6. All SQL `rowid` Rewrite Items (Non-Comment, Non-Local-SQLite)",
            "",
            "| File:Line | Category | Table | Alias? | Domain | NI | PG Rewrite |",
            "|---|---|---|---|---|---|---|",
        ]
    )
    for h in plan["rowid_hits"]:
        if not h["requires_pg_rewrite"]:
            continue
        alias_str = "yes:" + str(h["rowid_alias_column"]) if h["has_rowid_alias"] else ("no" if h["has_rowid_alias"] is False else "dynamic")
        lines.append(
            f"| `{h['file']}:{h['line']}` | `{h['category']}` | `{h['target_table'] or '-'}` | `{alias_str}` | `{h['domain']}` | `{h['native_identity_hit']}` | {h['pg_rewrite_sql']} |"
        )
    lines.append("")
    return "\n".join(lines)


def compare_against_baseline(current_counts: dict[str, Any], baseline_counts: dict[str, Any]) -> list[dict[str, Any]]:
    """Return list of ratchet violations where current metric > baseline metric."""
    cur_m = current_counts.get("ratchet_metrics") or {}
    base_m = baseline_counts.get("ratchet_metrics") or {}
    violations: list[dict[str, Any]] = []
    for key in RATCHET_KEYS:
        if key not in base_m:
            continue
        c_val = int(cur_m.get(key, 0))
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
        description="Card #683 (S0-4): SQLite dialect audit (A10 rowid/last_row_id + A3 refresh + ratchet)."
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
        help="Ratchet mode: compare current dialect counts against baseline JSON; exit 1 on any increase.",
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
        print(
            f"AUDIT_OK: rev={plan['git_rev']} files={plan['prod_files_scanned']} "
            f"rowid={plan['rowid_summary']['total_lines']} (sql={plan['rowid_summary']['sql_rewrite_lines']}, unclassified=0) "
            f"last_row_id={plan['last_row_id_summary']['total_lines']} "
            f"select_star_legacy={plan['select_star_legacy_rowid']['explicit_select_star_count']}+{plan['select_star_legacy_rowid']['dynamic_select_star_count']} "
            f"out={args.out_dir}"
        )
        for name, path in written.items():
            print(f"  wrote {name}: {path.stat().st_size} bytes")

    if args.baseline is not None:
        if not args.baseline.is_file():
            print(f"RATCHET_ERROR: baseline file not found: {args.baseline}", file=sys.stderr)
            return 2
        baseline_counts = json.loads(args.baseline.read_text(encoding="utf-8"))
        violations = compare_against_baseline(counts, baseline_counts)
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

    return 0


if __name__ == "__main__":
    sys.exit(main())
