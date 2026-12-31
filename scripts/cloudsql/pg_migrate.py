#!/usr/bin/env python3
"""Card #74 (P1): Cloud SQL PostgreSQL 16 Migration Engine, Static Classifier & 7-Domain Pairing CLI.

Source SPEC: `output/pg-migrations-cd-74-20261227/SPEC.md` (§3, §4, §5, §6, §7, §8, §9, §10, §11).

Subcommands:
  - `check-ci`          : Offline CI gate — validates directory/filename conventions, required 2 headers,
                          topological `after=` dependencies (no cycles), static additive/destructive
                          classification, unqualified bulk UPDATE/DELETE ban, `tx=off` single-statement
                          CONCURRENTLY rules, mixed additive+destructive PR ban, and 7-domain D1<->PG
                          pairing (`exempt.json` + `scripts/d1/retired_domains.json`).
  - `plan`              : Read-only plan against live `sv_mirror.applied_sql_v1`; fails closed on
                          applied/baseline SHA drift, ledger files missing from repo, or prior
                          unfinished (`running`/`failed`) migrations.
  - `apply`             : Applies pending `additive` migrations under a session advisory lock within
                          the TW execution window (weekday 15:05-21:30, weekend anytime). Reports
                          pending `destructive` migrations as `destructive_pending` without applying
                          or blocking deploy.
  - `apply-destructive` : Applies strictly ONE `destructive` migration after verifying domain D1
                          retirement (`retired_domains.json`), 24h backup & PITR preconditions, and
                          explicit confirmation flags.
  - `baseline`          : Records all migrations at `--commit <sha>` as `status='baseline'` in
                          `sv_mirror.applied_sql_v1`; refuses unless `pg_catalog_diff` reports 0 diffs.

Reuse & Security Invariants (SPEC §10):
  - Reuses `apply_formal_sql.py` for SHA-256, `sv_mirror.applied_sql_v1` ledger operations, and
    invalid-index queries (ZERO duplication, ZERO second version table).
  - Reuses `formal_pg_conn.py` for connection resolution and strict secret/DSN/username redaction.
  - Zero DSNs, passwords, role usernames, SA emails, project IDs, or raw SQL bodies in stdout,
    stderr, JSON receipts, or Markdown summaries.
"""
from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass, field
import datetime as dt
import hashlib
import heapq
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from typing import Any, Callable, Iterable, Sequence
from zoneinfo import ZoneInfo

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_REPO_ROOT = SCRIPT_DIR.parents[1]
D1_SCRIPTS_DIR = DEFAULT_REPO_ROOT / "scripts" / "d1"
for _p in (str(SCRIPT_DIR), str(D1_SCRIPTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import apply_formal_sql as afs  # noqa: E402
import formal_pg_conn as fpc  # noqa: E402
import migrations as d1_migrations  # noqa: E402

EXIT_OK = afs.EXIT_OK
EXIT_ERROR = afs.EXIT_ERROR
EXIT_REFUSED = afs.EXIT_REFUSED

# SPEC §3 #1 & #4: canonical domain apply order
MIGRATION_DOMAINS: tuple[str, ...] = (
    "sv_compat",
    "core",
    "market",
    "research",
    "execution",
    "ops",
    "paper",
    "learning",
)
D1_PAIRED_DOMAINS: tuple[str, ...] = (
    "core",
    "market",
    "research",
    "execution",
    "ops",
    "paper",
    "learning",
)
DOMAIN_ORDER_INDEX: dict[str, int] = {d: i for i, d in enumerate(MIGRATION_DOMAINS)}
# Manual psql-only PG directory (multi-step CONCURRENTLY scripts run via `psql -v ON_ERROR_STOP=1 -f`,
# e.g. Card #979 `pg_only/0001_learning_p7_r33_partial_index.sql`). Still validated for filename,
# required `-- pg-migrate:` headers (`kind=`, `tx=`, `runner=manual_psql`), and mixed-PR rules.
MANUAL_PG_ONLY_DIR = "pg_only"
# CR r5 #2: `pg_only/0001_learning_p7_r33_partial_index.sql` uses dynamic `EXECUTE` inside its
# invalid-index cleanup guard, which the strict static classifier tags as `destructive`.
# Pin ONLY its exact filename + full SHA-256 as an additive exception — any 1-byte edit invalidates it!
PG_ONLY_ADDITIVE_CLASSIFIER_SHA256_EXCEPTIONS: dict[str, str] = {
    "pg_only/0001_learning_p7_r33_partial_index.sql": (
        "eb40955d85667937f436693eeec5e7876ed4618456f80e36f59bcda8dc398768"
    ),
}
_PG_ONLY_CREATE_INDEX_RE = re.compile(
    r"\bCREATE\s+(?:UNIQUE\s+)?INDEX\s+(?:CONCURRENTLY\s+)?(?:IF\s+NOT\s+EXISTS\s+)?"
    r'(?:"?(?P<index>[A-Za-z_][A-Za-z0-9_]*)"?)\s+ON\s+(?:ONLY\s+)?'
    r'(?:"?(?P<schema>[A-Za-z_][A-Za-z0-9_]*)"?\.)?(?:"?(?P<table>[A-Za-z_][A-Za-z0-9_]*)"?)',
    re.IGNORECASE,
)

VALID_KINDS: frozenset[str] = frozenset({"additive", "destructive"})
VALID_TX_MODES: frozenset[str] = frozenset({"on", "off"})
VALID_RUNNERS: frozenset[str] = frozenset({"pg_migrate", "manual_psql"})

MIGRATION_FILENAME_RE = re.compile(r"^(\d{4})_([a-z0-9_]+)\.sql$")
HEADER_DIRECTIVE_RE = re.compile(r"^--\s*pg-migrate\s*:\s*(.+?)\s*$", re.IGNORECASE)
_HEADER_LOOKALIKE_RE = re.compile(r"^--\s*pg-migrate", re.IGNORECASE)
EXEMPT_SCHEMA_VERSION = "stockvision-pg-migrations-exempt-v1"
EXPORT_RECEIPT_SCHEMA_VERSION = "stockvision-pg-drop-export-receipt-v1"
_SHA_HEX_RE = re.compile(r"^[0-9a-fA-F]{7,40}$")
_SHA40_RE = re.compile(r"^[0-9a-f]{40}$")
_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
_GCS_URI_RE = re.compile(r"^gs://[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]/.+$")
_ARCHIVE_URI_RE = re.compile(r"^(?:(?:gs://|s3://|r2://)[A-Za-z0-9._-]+/.+|file:///.+)$")
_SAFE_INSTANCE_RE = re.compile(r"^[a-z][a-z0-9-]{1,96}$")

# SA 12/28 #2 & #3: live services whose deployed commit SQL manifests & source trees MUST NOT reference any dropped table.
LIVE_SQL_SERVICES: tuple[str, ...] = ("worker", "monitoring", "controller", "gateway")
_SERVICE_SQL_RUNTIMES: dict[str, frozenset[str]] = {
    "worker": frozenset({"worker"}),
    "monitoring": frozenset({"monitoring_worker"}),
    "controller": frozenset({"controller", "controller_script", "node_runner", "ml_service"}),
    "gateway": frozenset({"controller"}),
}
_SERVICE_REGISTRY_PREFIXES: dict[str, tuple[str, ...]] = {
    "worker": ("worker/src/",),
    "monitoring": ("worker/src/monitoring/",),
    "controller": ("ml-controller/", "ml-service/", "worker/src/node-runner/"),
}

# SPEC §6: session advisory lock key & timeout defaults
PG_MIGRATE_ADVISORY_LOCK_KEY = afs.PG_MIGRATE_ADVISORY_LOCK_KEY  # shared with apply_formal_sql.py
DEFAULT_ADVISORY_WAIT_SEC = 600.0
DEFAULT_ADVISORY_POLL_SEC = 0.5

DEFAULT_TX_ON_LOCK_TIMEOUT_MS = 3000
DEFAULT_TX_ON_STATEMENT_TIMEOUT_MS = 600_000
DEFAULT_TX_ON_IDLE_TX_TIMEOUT_MS = 60_000
DEFAULT_LOCK_MAX_ATTEMPTS = 5
DEFAULT_LOCK_RETRY_BACKOFF_SEC = 20.0

DEFAULT_TX_OFF_STATEMENT_TIMEOUT_MS = 3_600_000
DEFAULT_TX_OFF_LOCK_TIMEOUT_MS = 300_000

TAIPEI_TZ = ZoneInfo("Asia/Taipei")
WEEKDAY_WINDOW_START = dt.time(15, 5)
WEEKDAY_WINDOW_END = dt.time(21, 30)

RUNTIME_ROLES: tuple[str, ...] = ("sv_trade", "sv_worker_bg", "sv_controller", "sv_readonly")

# SQLite-only dialect guard (aligned with scan_learning_writers.py Q4 ratchet)
_SQLITE_FORBIDDEN_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("sqlite_autoincrement", re.compile(r"\bAUTOINCREMENT\b", re.IGNORECASE)),
    ("sqlite_without_rowid", re.compile(r"\bWITHOUT\s+ROWID\b", re.IGNORECASE)),
    ("sqlite_pragma", re.compile(r"\bPRAGMA\b", re.IGNORECASE)),
    ("sqlite_insert_or", re.compile(r"\bINSERT\s+OR\s+(?:IGNORE|REPLACE|ABORT|FAIL|ROLLBACK)\b", re.IGNORECASE)),
    ("sqlite_datetime_now", re.compile(r"\bdatetime\s*\(\s*'now'", re.IGNORECASE)),
)


class PgMigrateError(RuntimeError):
    """Fail-closed error carrying a stable machine-readable error_code and optional receipt."""

    def __init__(
        self,
        error_code: str,
        message: str,
        *,
        exit_code: int = EXIT_ERROR,
        receipt: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.exit_code = exit_code
        self.receipt = receipt


@dataclass(frozen=True)
class MigrationHeader:
    kind: str
    tx: str
    after: tuple[str, ...] = ()
    baseline_run: bool = False  # `baseline=run`: still executed after a baseline
    runner: str = "pg_migrate"  # "pg_migrate" | "manual_psql" (allowed ONLY under `pg_only/`)


@dataclass(frozen=True)
class ClassificationResult:
    kind: str  # "additive" | "destructive"
    reasons: tuple[str, ...] = ()
    errors: tuple[str, ...] = ()  # Hard CI errors (e.g. unqualified bulk UPDATE/DELETE, tx=off violations)
    statement_count: int = 0
    tx_off_target: tuple[str, str, str] | None = None  # (op_type, schema, index_name) when tx=off valid


@dataclass(frozen=True)
class MigrationFile:
    domain: str
    basename: str
    number: int
    ledger_key: str  # "pg_migrations/<domain>/<basename>"
    short_key: str  # "<domain>/<basename>"
    abs_path: Path
    sha256: str
    header: MigrationHeader
    classification: ClassificationResult


# ---------------------------------------------------------------------------
# Window Guard (SPEC §5)
# ---------------------------------------------------------------------------
def check_migrate_window(now_utc: dt.datetime | None = None) -> tuple[bool, dict[str, Any]]:
    """Return (allowed, info). Weekdays 15:05-21:30 Asia/Taipei; weekends anytime."""
    now = dt.datetime.now(dt.timezone.utc) if now_utc is None else now_utc
    if now.tzinfo is None:
        now = now.replace(tzinfo=dt.timezone.utc)
    local = now.astimezone(TAIPEI_TZ)
    weekday = local.weekday()  # 0=Mon .. 6=Sun
    is_weekend = weekday >= 5
    local_t = local.time().replace(tzinfo=None)
    if is_weekend:
        allowed = True
        reason = "weekend_always_allowed"
    else:
        allowed = WEEKDAY_WINDOW_START <= local_t <= WEEKDAY_WINDOW_END
        reason = "within_weekday_window" if allowed else "outside_pg_migrate_window"
    return allowed, {
        "allowed": allowed,
        "reason": reason,
        "taipei_time": local.isoformat(timespec="seconds"),
        "weekday": weekday,
        "is_weekend": is_weekend,
    }


def _require_window(
    now_utc: dt.datetime | None,
    allow_outside_window: bool,
    *,
    destructive: bool = False,
) -> dict[str, Any]:
    ok, info = check_migrate_window(now_utc)
    if not ok and not allow_outside_window:
        if destructive:
            hint = (
                "時段內請手動重跑：GitHub Actions -> pg-migrate -> Run workflow "
                "(mode=apply-destructive, branch=main，並帶入 target_file 與 approval_receipt)，"
                "或經 Wei 核准後改勾選 allow_outside_window=true。"
            )
        else:
            hint = (
                "時段內請手動重跑："
                "GitHub Actions -> pg-migrate -> Run workflow (mode=apply, branch=main)，"
                "或在 Actions 失敗頁點 Re-run failed jobs（CLI: gh workflow run pg-migrate.yml --ref main -f mode=apply）。"
            )
        raise PgMigrateError(
            "outside_pg_migrate_window",
            f"outside_pg_migrate_window: current Taipei time {info['taipei_time']} is outside weekday 15:05-21:30 "
            f"Asia/Taipei window (weekends anytime). {hint}",
            exit_code=EXIT_REFUSED,
        )
    return info


def _require_real_target_guards(
    pg_spec: fpc.PgConnSpec,
    *,
    repo_root: Path,
    git_sha: str | None,
    overrides: dict[str, Path | None],
) -> None:
    """On a non-test target: HEAD must be --git-sha with a clean tree, and hidden test overrides are refused."""
    if pg_spec.mode == "dsn":
        return
    used = sorted(k for k, v in overrides.items() if v is not None)
    if repo_root.resolve() != DEFAULT_REPO_ROOT.resolve():
        used.append("repo_root")
    if used:
        raise PgMigrateError(
            "test_override_forbidden",
            f"REFUSED: test-only override(s) {used} are forbidden on a real target",
            exit_code=EXIT_REFUSED,
        )
    rel = ["scripts/cloudsql/pg_migrations", "scripts/d1/retired_domains.json"]
    afs.verify_git_invariants(
        repo_root=repo_root,
        files=[{"filename": r, "repo_relpath": r} for r in rel],
        expected_sha=git_sha,
        require_expected_sha=True,
        enforce_clean=True,
    )


# ---------------------------------------------------------------------------
# Header Parsing (SPEC §3 #3-4)
# ---------------------------------------------------------------------------
def parse_migration_header(sql_text: str, *, context_name: str = "<sql>") -> tuple[MigrationHeader | None, list[str]]:
    """Parse required `-- pg-migrate: kind=...` and `-- pg-migrate: tx=...` and optional `after=` lines."""
    errors: list[str] = []
    kind: str | None = None
    tx: str | None = None
    after_list: list[str] = []
    baseline_run = False
    runner = "pg_migrate"
    runner_seen = False
    in_header = True

    for lineno, raw_line in enumerate(sql_text.splitlines(), 1):
        stripped = raw_line.strip()
        if not stripped:
            continue
        if not stripped.startswith("--"):
            in_header = False
            continue
        if not _HEADER_LOOKALIKE_RE.match(stripped):
            continue
        # A directive that would be ignored (typo, or placed after SQL) must be red: a lost `baseline=run` means
        # the baseline silently records a file that never ran.
        if not in_header:
            errors.append(f"{context_name}:L{lineno}: pg-migrate directive after SQL is ignored; move it to the top")
            continue
        m = HEADER_DIRECTIVE_RE.match(stripped)
        if not m:
            errors.append(f"{context_name}:L{lineno}: malformed pg-migrate directive (expected `-- pg-migrate: key=value`)")
            continue
        body = m.group(1).strip()
        if "=" not in body:
            errors.append(f"{context_name}:L{lineno}: invalid pg-migrate directive (expected key=value)")
            continue
        key, val = body.split("=", 1)
        key = key.strip().lower()
        val = val.strip()
        if key == "kind":
            if kind is not None:
                errors.append(f"{context_name}:L{lineno}: duplicate pg-migrate kind directive")
            elif val not in VALID_KINDS:
                errors.append(f"{context_name}:L{lineno}: invalid kind={val!r} (expected additive|destructive)")
            else:
                kind = val
        elif key == "tx":
            if tx is not None:
                errors.append(f"{context_name}:L{lineno}: duplicate pg-migrate tx directive")
            elif val not in VALID_TX_MODES:
                errors.append(f"{context_name}:L{lineno}: invalid tx={val!r} (expected on|off)")
            else:
                tx = val
        elif key == "after":
            for raw_dep in val.split(","):
                dep = raw_dep.strip().replace("\\", "/")
                if dep.startswith("pg_migrations/"):
                    dep = dep[len("pg_migrations/") :]
                if not dep or dep.count("/") != 1:
                    errors.append(
                        f"{context_name}:L{lineno}: invalid after={raw_dep!r} (expected <domain>/<filename>.sql)"
                    )
                    continue
                dep_dom, dep_base = dep.split("/", 1)
                if dep_dom not in DOMAIN_ORDER_INDEX or not MIGRATION_FILENAME_RE.match(dep_base):
                    errors.append(f"{context_name}:L{lineno}: invalid after target {dep!r}")
                    continue
                if dep not in after_list:
                    after_list.append(dep)
        elif key == "baseline":
            if val != "run":
                errors.append(f"{context_name}:L{lineno}: invalid baseline={val!r} (only `run` is allowed)")
            else:
                baseline_run = True
        elif key == "runner":
            if runner_seen:
                errors.append(f"{context_name}:L{lineno}: duplicate pg-migrate runner directive")
            elif val not in VALID_RUNNERS:
                errors.append(f"{context_name}:L{lineno}: invalid runner={val!r} (expected pg_migrate|manual_psql)")
            else:
                runner = val
                runner_seen = True
        else:
            errors.append(f"{context_name}:L{lineno}: unknown pg-migrate directive key {key!r}")

    if kind is None:
        errors.append(f"{context_name}: missing required header `-- pg-migrate: kind=additive|destructive`")
    if tx is None:
        errors.append(f"{context_name}: missing required header `-- pg-migrate: tx=on|off`")
    if errors or kind is None or tx is None:
        return None, errors
    return MigrationHeader(kind=kind, tx=tx, after=tuple(after_list), baseline_run=baseline_run, runner=runner), []


# ---------------------------------------------------------------------------
# PostgreSQL SQL Lexer & Static Classifier (SPEC §6 & §7)
# ---------------------------------------------------------------------------
@dataclass
class _LexedStatement:
    cleaned: str  # Comments stripped, string literals -> '__STR__', dollar-quoted -> '$__DOLLAR__$'
    raw_no_comments: str  # Comments stripped, literals preserved (for identifier extraction)
    dollar_bodies: list[str] = field(default_factory=list)


# PG allows any high-bit letter in a dollar tag, and `$` inside an identifier never opens a dollar quote.
_DOLLAR_TAG_RE = re.compile(r"\$(?:[A-Za-z_\x80-\U0010ffff][A-Za-z0-9_\x80-\U0010ffff]*)?\$")


_ESCAPE_STRING_CONTINUED_RE = re.compile(r"(?:\s|--[^\n]*(?:\n|$))*'")


def _is_ident_char(ch: str) -> bool:
    return ch.isalnum() or ch in "_$" or ord(ch) >= 0x80


def _mask_quoted_idents(cleaned: str) -> str:
    """Replace every "..." identifier with an inert token so its text cannot look like SQL syntax."""
    return re.sub(r'"(?:""|[^"])*"', "_q_", cleaned)


def _lex_pg_statements(sql: str) -> list[_LexedStatement] | None:
    """Split PostgreSQL SQL into top-level statements, stripping comments and tracking dollar quotes.

    Returns None on unterminated strings, dollar-quotes, or nested block comments (fail-closed).
    """
    stmts: list[_LexedStatement] = []
    clean_buf: list[str] = []
    raw_buf: list[str] = []
    dollar_bodies: list[str] = []

    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""

        # Line comment -- ...
        if ch == "-" and nxt == "-":
            i += 2
            while i < n and sql[i] != "\n":
                i += 1
            clean_buf.append(" ")
            raw_buf.append(" ")
            continue

        # Nested block comment /* ... */
        if ch == "/" and nxt == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if sql[i] == "/" and i + 1 < n and sql[i + 1] == "*":
                    depth += 1
                    i += 2
                elif sql[i] == "*" and i + 1 < n and sql[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            if depth != 0:
                return None
            clean_buf.append(" ")
            raw_buf.append(" ")
            continue

        # E'...' escape string literal
        if ch in ("E", "e") and nxt == "'" and (i == 0 or not _is_ident_char(sql[i - 1])):
            start = i
            i += 2
            closed = False
            while i < n:
                if sql[i] == "\\" and i + 1 < n:
                    i += 2
                    continue
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                i += 1
            if not closed or _ESCAPE_STRING_CONTINUED_RE.match(sql, i):
                return None  # PG keeps E'' escape rules in a '...' continued on the next line; fail closed
            clean_buf.append("'__STR__'")
            raw_buf.append(sql[start:i])
            continue

        # Standard single-quoted string literal '...'
        if ch == "'":
            start = i
            i += 1
            closed = False
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                i += 1
            if not closed:
                return None
            clean_buf.append("'__STR__'")
            raw_buf.append(sql[start:i])
            continue

        # Double-quoted identifier "..."
        if ch == '"':
            start = i
            i += 1
            closed = False
            while i < n:
                if sql[i] == '"':
                    if i + 1 < n and sql[i + 1] == '"':
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                i += 1
            if not closed:
                return None
            ident_raw = sql[start:i]
            clean_buf.append(ident_raw)
            raw_buf.append(ident_raw)
            continue

        # Dollar-quoted string $tag$...$tag$
        if ch == "$" and (i == 0 or not _is_ident_char(sql[i - 1])):
            dm = _DOLLAR_TAG_RE.match(sql, i)
            if dm:
                tag = dm.group(0)
                body_start = dm.end()
                end_pos = sql.find(tag, body_start)
                if end_pos == -1:
                    return None
                body = sql[body_start:end_pos]
                dollar_bodies.append(body)
                clean_buf.append("$__DOLLAR__$")
                raw_buf.append(sql[i : end_pos + len(tag)])
                i = end_pos + len(tag)
                continue

        # Statement terminator ;
        if ch == ";":
            c_txt = "".join(clean_buf).strip()
            r_txt = "".join(raw_buf).strip()
            if c_txt:
                stmts.append(_LexedStatement(cleaned=c_txt, raw_no_comments=r_txt, dollar_bodies=list(dollar_bodies)))
            clean_buf = []
            raw_buf = []
            dollar_bodies = []
            i += 1
            continue

        clean_buf.append(ch)
        raw_buf.append(ch)
        i += 1

    c_tail = "".join(clean_buf).strip()
    r_tail = "".join(raw_buf).strip()
    if c_tail:
        stmts.append(_LexedStatement(cleaned=c_tail, raw_no_comments=r_tail, dollar_bodies=list(dollar_bodies)))
    return stmts


def _norm_ident(raw: str) -> str:
    s = raw.strip()
    if len(s) >= 2 and s[0] == '"' and s[-1] == '"':
        return s[1:-1].replace('""', '"')
    return s.lower()


def _norm_qualified_name(raw: str) -> str:
    parts = [p.strip() for p in raw.split(".") if p.strip()]
    return ".".join(_norm_ident(p) for p in parts)


def _has_top_level_keyword(cleaned_sql: str, keyword: str) -> bool:
    """Return True iff `keyword` appears at parenthesis depth 0 in `cleaned_sql`."""
    pat = re.compile(rf"\b{re.escape(keyword)}\b", re.IGNORECASE)
    cleaned_sql = _mask_quoted_idents(cleaned_sql)
    depth = 0
    i = 0
    n = len(cleaned_sql)
    while i < n:
        ch = cleaned_sql[i]
        if ch == "(":
            depth += 1
            i += 1
        elif ch == ")":
            depth = max(0, depth - 1)
            i += 1
        elif depth == 0:
            m = pat.match(cleaned_sql, i)
            if m and (i == 0 or not (cleaned_sql[i - 1].isalnum() or cleaned_sql[i - 1] == "_")):
                return True
            i += 1
        else:
            i += 1
    return False


def _split_top_level_commas(text: str) -> list[str]:
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    in_ident = False
    for ch in text:
        if ch == '"':
            in_ident = not in_ident
            buf.append(ch)
        elif in_ident:
            buf.append(ch)
        elif ch in "([":
            depth += 1
            buf.append(ch)
        elif ch in ")]":
            depth = max(0, depth - 1)
            buf.append(ch)
        elif ch == "," and depth == 0:
            parts.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


_IDENT_PAT = r'(?:"(?:""|[^"])+"|[A-Za-z_\x80-\U0010ffff][A-Za-z0-9_$\x80-\U0010ffff]*)'
_QUAL_IDENT_PAT = rf"{_IDENT_PAT}(?:\s*\.\s*{_IDENT_PAT})?"
# `\b` never matches after a closing double quote, so quoted names need an explicit end-of-identifier check.
_IDENT_END = r"(?![A-Za-z0-9_$\x80-\U0010ffff])"

_DROP_TRIGGER_RE = re.compile(
    rf"^\s*DROP\s+TRIGGER\s+(?:IF\s+EXISTS\s+)?(?P<trg>{_IDENT_PAT})\s+ON\s+(?P<tbl>{_QUAL_IDENT_PAT}){_IDENT_END}",
    re.IGNORECASE,
)
_CREATE_TRIGGER_RE = re.compile(
    rf"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:CONSTRAINT\s+)?TRIGGER\s+(?P<trg>{_IDENT_PAT}){_IDENT_END}.*?\bON\s+(?P<tbl>{_QUAL_IDENT_PAT}){_IDENT_END}",
    re.IGNORECASE | re.DOTALL,
)
_CREATE_INDEX_CONC_RE = re.compile(
    rf"^\s*CREATE\s+(?:UNIQUE\s+)?INDEX\s+CONCURRENTLY\s+(?:IF\s+NOT\s+EXISTS\s+)?(?P<idx>{_IDENT_PAT})\s+ON\s+(?:ONLY\s+)?(?P<tbl>{_QUAL_IDENT_PAT}){_IDENT_END}",
    re.IGNORECASE,
)
_DROP_INDEX_CONC_RE = re.compile(
    rf"^\s*DROP\s+INDEX\s+CONCURRENTLY\s+(?:IF\s+EXISTS\s+)?(?P<idx>{_QUAL_IDENT_PAT})(?:\s+(?:CASCADE|RESTRICT))?\s*$",
    re.IGNORECASE,
)
_REINDEX_CONC_RE = re.compile(
    r"^\s*REINDEX\s*(?:"
    r"\([^)]*\bCONCURRENTLY\b[^)]*\)\s*(?:INDEX|TABLE|SCHEMA|DATABASE|SYSTEM)\b"
    r"|(?:\([^)]*\)\s*)?(?:INDEX|TABLE|SCHEMA|DATABASE|SYSTEM)\s+CONCURRENTLY\b"
    r")",
    re.IGNORECASE,
)
_ANY_CONCURRENT_RE = re.compile(
    r"^\s*(?:CREATE\s+(?:UNIQUE\s+)?INDEX|DROP\s+INDEX)\s+CONCURRENTLY\b",
    re.IGNORECASE,
)
# No exception for `EXECUTE FUNCTION`: `function` is also a legal PL/pgSQL variable name.
_DYNAMIC_EXECUTE_RE = re.compile(r"\bEXECUTE\b", re.IGNORECASE)
_LEDGER_WRITE_RE = re.compile(
    r"\b(?:INTO|UPDATE|FROM|ONLY)\s+\"?sv_mirror\"?\s*\.\s*\"?applied_sql_v1\b", re.IGNORECASE
)
_PLAIN_CREATE_SCHEMA_RE = re.compile(
    rf"^\s*CREATE\s+SCHEMA\s+(?:IF\s+NOT\s+EXISTS\s+)?{_IDENT_PAT}(?:\s+AUTHORIZATION\s+{_IDENT_PAT})?\s*$", re.IGNORECASE
)


def _extract_tx_off_target(cleaned_stmt: str) -> tuple[str, str, str] | None:
    """Parse allowed `tx=off` single CONCURRENTLY statement into (op_type, schema, object_name).

    SA Decision #3 (2026-12-27): REINDEX ... CONCURRENTLY is disabled in pg_migrate (M1-c runs manually).
    """
    m_ci = _CREATE_INDEX_CONC_RE.match(cleaned_stmt)
    if m_ci:
        tbl_parts = [p.strip() for p in m_ci.group("tbl").split(".")]
        if len(tbl_parts) != 2:
            return None
        return ("create_index_concurrently", _norm_ident(tbl_parts[0]), _norm_ident(m_ci.group("idx")))

    m_di = _DROP_INDEX_CONC_RE.match(cleaned_stmt)
    if m_di:
        idx_parts = [p.strip() for p in m_di.group("idx").split(".")]
        if len(idx_parts) != 2:
            return None
        return ("drop_index_concurrently", _norm_ident(idx_parts[0]), _norm_ident(idx_parts[1]))

    return None


# `autovacuum_enabled = 0` is also numeric to PG but switches vacuum off, so it is not tuning.
_AUTOVACUUM_PARAM_PAT = r"autovacuum_(?!enabled\b)[a-z_]+\s*=\s*-?\d+(?:\.\d+)?"
_AUTOVACUUM_TUNING_RE = re.compile(
    rf"^SET\s*\(\s*{_AUTOVACUUM_PARAM_PAT}(?:\s*,\s*{_AUTOVACUUM_PARAM_PAT})*\s*\)$", re.IGNORECASE
)


def _classify_alter_table(cleaned: str) -> tuple[str, list[str]]:
    """Classify an ALTER TABLE statement inspecting every comma-separated sub-action."""
    m = re.match(
        rf"^\s*ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?{_QUAL_IDENT_PAT}\s+(?P<rest>.+)$",
        cleaned,
        re.IGNORECASE | re.DOTALL,
    )
    if not m:
        return "destructive", ["unparseable_alter_table"]
    rest = m.group("rest").strip()
    if re.match(r"^RENAME\b", rest, re.IGNORECASE):
        return "destructive", ["alter_table_rename"]

    reasons: list[str] = []
    actions = _split_top_level_commas(rest)
    if not actions:
        return "destructive", ["empty_alter_table"]

    for act in actions:
        a = act.strip()
        if re.match(r"^RENAME\b", a, re.IGNORECASE):
            reasons.append("alter_table_rename")
            continue
        if re.match(r"^DROP\s+CONSTRAINT\b", a, re.IGNORECASE):
            reasons.append("alter_table_drop_constraint")
            continue
        if re.match(r"^DROP\s+(?:COLUMN\b|IF\s+EXISTS\b|" + _IDENT_PAT + _IDENT_END + r")", a, re.IGNORECASE):
            reasons.append("alter_table_drop_column")
            continue
        m_ac = re.match(
            rf"^ALTER\s+(?:COLUMN\s+)?{_IDENT_PAT}\s+(?P<op>.+)$",
            a,
            re.IGNORECASE | re.DOTALL,
        )
        if m_ac:
            op = m_ac.group("op").strip()
            if re.match(r"^(?:SET\s+DATA\s+)?TYPE\b", op, re.IGNORECASE):
                reasons.append("alter_column_type")
            elif re.match(r"^SET\s+NOT\s+NULL\b", op, re.IGNORECASE):
                reasons.append("alter_column_set_not_null")
            elif re.match(r"^(?:SET\s+DEFAULT|DROP\s+DEFAULT|DROP\s+NOT\s+NULL|SET\s+STATISTICS|SET\s+STORAGE)\b", op, re.IGNORECASE):
                pass  # Additive-safe column default/relaxation
            else:
                reasons.append("alter_column_unrecognized")
            continue
        if re.match(
            r"^ADD\s+(?:COLUMN\b|CONSTRAINT\b|CHECK\b|UNIQUE\b|FOREIGN\s+KEY\b|PRIMARY\s+KEY\b|" + _IDENT_PAT + _IDENT_END + r")",
            a,
            re.IGNORECASE,
        ):
            # A volatile DEFAULT / CHECK runs once per existing row, so the function executes right now.
            reasons.extend(f"alter_table_custom_function_call:{fn}" for fn in _find_custom_function_calls(a))
            masked = _mask_quoted_idents(a)
            is_constraint = re.match(r"^ADD\s+(?:CONSTRAINT|CHECK|UNIQUE|FOREIGN|PRIMARY|EXCLUDE)\b", masked, re.IGNORECASE)
            if is_constraint:
                # PRIMARY KEY implies SET NOT NULL on an existing column (SPEC §7)
                if re.search(r"\bPRIMARY\s+KEY\b", masked, re.IGNORECASE):
                    reasons.append("add_primary_key_sets_not_null")
            elif re.search(r"\bNOT\s+NULL\b|\bPRIMARY\s+KEY\b", masked, re.IGNORECASE) and not re.search(
                r"\bDEFAULT\b|\bGENERATED\b", masked, re.IGNORECASE
            ):
                # The still-running old program does not send this column, so its INSERTs would start failing.
                reasons.append("add_column_not_null_without_default")
            continue
        if _AUTOVACUUM_TUNING_RE.match(a):
            continue  # Only numeric autovacuum_* thresholds; every other storage parameter stays destructive
        if re.match(r"^VALIDATE\s+CONSTRAINT\b", a, re.IGNORECASE):
            continue
        if re.match(r"^(?:ENABLE|DISABLE)\s+ROW\s+LEVEL\s+SECURITY\b", a, re.IGNORECASE):
            reasons.append("alter_table_rls_change")
            continue
        reasons.append("alter_table_unrecognized_action")

    if reasons:
        return "destructive", reasons
    return "additive", []


def _extract_added_table_columns(cleaned_stmt: str) -> tuple[str, set[str]] | None:
    """Return `(norm_table, {norm_col, ...})` for columns unconditionally added by `ALTER TABLE ... ADD [COLUMN]`.

    Excludes `ADD COLUMN IF NOT EXISTS` because PostgreSQL silently skips it when the column already exists,
    so static analysis cannot guarantee a subsequent `UPDATE` will not overwrite existing column data (SPEC §7.1 #1).
    """
    m = re.match(
        rf"^\s*ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?(?P<tbl>{_QUAL_IDENT_PAT})\s+(?P<rest>.+)$",
        cleaned_stmt,
        re.IGNORECASE | re.DOTALL,
    )
    if not m:
        return None
    tbl = _norm_qualified_name(m.group("tbl"))
    cols: set[str] = set()
    for act in _split_top_level_commas(m.group("rest").strip()):
        a = act.strip()
        masked = _mask_quoted_idents(a)
        if re.match(r"^ADD\s+(?:CONSTRAINT|CHECK|UNIQUE|FOREIGN|PRIMARY|EXCLUDE|GENERATED)\b", masked, re.IGNORECASE):
            continue
        if re.match(r"^ADD\s+(?:COLUMN\s+)?IF\s+NOT\s+EXISTS\b", masked, re.IGNORECASE):
            continue
        m_col = re.match(rf"^ADD\s+(?:COLUMN\s+)?(?P<col>{_IDENT_PAT}){_IDENT_END}", a, re.IGNORECASE)
        if m_col:
            cols.add(_norm_ident(m_col.group("col")))
    return (tbl, cols) if cols else None


_UPDATE_SET_END_RE = re.compile(r"(?:FROM|WHERE|RETURNING)\b", re.IGNORECASE)


def _extract_update_set_clause(rest: str) -> str:
    """Return the portion of an `UPDATE` statement after `SET` up to top-level `FROM` / `WHERE` / `RETURNING`."""
    depth = 0
    i = 0
    n = len(rest)
    while i < n:
        ch = rest[i]
        if ch == '"':
            i += 1
            while i < n:
                if rest[i] == '"':
                    if i + 1 < n and rest[i + 1] == '"':
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "'":
            i += 1
            while i < n:
                if rest[i] == "'":
                    if i + 1 < n and rest[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch in "([":
            depth += 1
            i += 1
            continue
        if ch in ")]":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0 and (i == 0 or not _is_ident_char(rest[i - 1])):
            if _UPDATE_SET_END_RE.match(rest, i):
                return rest[:i].strip()
        i += 1
    return rest.strip()


def _find_top_level_equals(item: str) -> int | None:
    """Return index of the first `=` at bracket/paren depth 0 outside quotes, or None."""
    depth = 0
    i = 0
    n = len(item)
    while i < n:
        ch = item[i]
        if ch == '"':
            i += 1
            while i < n:
                if item[i] == '"':
                    if i + 1 < n and item[i + 1] == '"':
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "'":
            i += 1
            while i < n:
                if item[i] == "'":
                    if i + 1 < n and item[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch in "([":
            depth += 1
        elif ch in ")]":
            depth = max(0, depth - 1)
        elif ch == "=" and depth == 0:
            return i
        i += 1
    return None


def _classify_update_statement(
    cleaned: str,
    masked: str,
    added_columns: dict[str, set[str]] | None,
) -> tuple[list[str], list[str]]:
    """SPEC §7.1 #1: `UPDATE` modifying any existing column is `destructive`; only columns added in the same file stay `additive`."""
    reasons: list[str] = []
    errors: list[str] = []
    if not _has_top_level_keyword(cleaned, "WHERE") or _ALWAYS_TRUE_WHERE_RE.search(masked):
        errors.append("unqualified_bulk_update")
    reasons.extend(f"update_custom_function_call:{fn}" for fn in _find_custom_function_calls(cleaned))

    m = re.match(
        rf"^\s*UPDATE\s+(?:ONLY\s+)?(?P<tbl>{_QUAL_IDENT_PAT})(?:\s*\*)?"
        rf"(?:\s+(?:AS\s+{_IDENT_PAT}|(?!SET\b){_IDENT_PAT}))?\s+SET\s+(?P<rest>.+)$",
        cleaned,
        re.IGNORECASE | re.DOTALL,
    )
    if not m:
        reasons.append("update_unparseable")
        return reasons, errors

    tbl_norm = _norm_qualified_name(m.group("tbl"))
    allowed_cols = (added_columns or {}).get(tbl_norm, set())
    set_slice = _extract_update_set_clause(m.group("rest"))
    assignments = _split_top_level_commas(set_slice) if set_slice else []
    if not assignments:
        reasons.append("update_unparseable")
        return reasons, errors

    for item in assignments:
        eq_idx = _find_top_level_equals(item)
        if eq_idx is None:
            reasons.append("update_unparseable")
            continue
        lhs = item[:eq_idx].strip()
        if lhs.startswith("(") and lhs.endswith(")"):
            col_tokens = _split_top_level_commas(lhs[1:-1].strip())
        else:
            col_tokens = [lhs] if lhs else []
        if not col_tokens:
            reasons.append("update_unparseable_lhs")
            continue
        for ct in col_tokens:
            if not re.fullmatch(_IDENT_PAT, ct):
                reasons.append("update_unparseable_lhs")
                continue
            col_norm = _norm_ident(ct)
            if col_norm not in allowed_cols:
                reasons.append(f"update_existing_column:{tbl_norm}.{col_norm}")
    return reasons, errors


_DO_UNSAFE_CONTROL_EXPR_RE = re.compile(
    r"\b(?:DELETE|UPDATE|INSERT|MERGE|DROP|ALTER|TRUNCATE|CREATE|GRANT|REVOKE|COPY|SET|RESET|"
    r"PERFORM|CALL|EXECUTE|LOCK|VACUUM|REINDEX|CLUSTER|DISCARD|PREPARE|DEALLOCATE|LISTEN|"
    r"NOTIFY|CHECKPOINT|LOAD|COMMIT|ROLLBACK)\b",
    re.IGNORECASE,
)


def _find_top_level_plpgsql_kw(text: str, keyword: str, start: int = 0) -> tuple[int, int] | None:
    """Find `(start, end)` of the first `keyword` (`THEN` or `LOOP`) at paren depth 0 and `CASE`/`END` depth 0."""
    target = keyword.lower()
    depth = 0
    case_depth = 0
    i = start
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == '"':
            i += 1
            while i < n:
                if text[i] == '"':
                    if i + 1 < n and text[i + 1] == '"':
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "'":
            i += 1
            while i < n:
                if text[i] == "'":
                    if i + 1 < n and text[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch in "([":
            depth += 1
            i += 1
            continue
        if ch in ")]":
            depth = max(0, depth - 1)
            i += 1
            continue
        if ch.isalpha() or ch == "_":
            tok_start = i
            i += 1
            while i < n and _is_ident_char(text[i]):
                i += 1
            word = text[tok_start:i].lower()
            if depth == 0:
                if word == "case":
                    case_depth += 1
                elif word == "end" and case_depth > 0:
                    case_depth -= 1
                elif word == target and case_depth == 0:
                    return (tok_start, i)
            continue
        i += 1
    return None


def _peel_do_control_wrappers(chunk: str) -> tuple[str, list[str]]:
    """Strip leading PL/pgSQL control-flow prefixes (`BEGIN`, `IF ... THEN`, `ELSE`, `FOR ... LOOP`, etc.).

    Returns `(inner_statement, reasons)`. Any unparseable control header or unsafe DML/DDL inside a control
    condition/loop header fails closed as destructive.
    """
    cur = chunk.strip()
    reasons: list[str] = []
    while cur:
        m_lbl = re.match(rf"^<<\s*{_IDENT_PAT}\s*>>\s*", cur)
        if m_lbl:
            cur = cur[m_lbl.end() :].lstrip()
            continue
        m_begin = re.match(r"^BEGIN\b\s*", cur, re.IGNORECASE)
        if m_begin:
            cur = cur[m_begin.end() :].lstrip()
            continue
        m_else = re.match(r"^ELSE\b\s*", cur, re.IGNORECASE)
        if m_else:
            cur = cur[m_else.end() :].lstrip()
            continue
        m_loop = re.match(r"^LOOP\b\s*", cur, re.IGNORECASE)
        if m_loop:
            cur = cur[m_loop.end() :].lstrip()
            continue
        m_if = re.match(r"^(?:IF|ELSIF|ELSEIF)\b", cur, re.IGNORECASE)
        if m_if:
            pos = _find_top_level_plpgsql_kw(cur, "THEN", start=m_if.end())
            if pos is None:
                reasons.append("do_block_unparseable_control")
                return "", reasons
            cond = _mask_quoted_idents(cur[m_if.end() : pos[0]])
            if _DO_UNSAFE_CONTROL_EXPR_RE.search(cond):
                reasons.append("do_block_unsafe_control_expr")
            cur = cur[pos[1] :].lstrip()
            continue
        m_when = re.match(r"^(?:EXCEPTION\s+)?WHEN\b", cur, re.IGNORECASE)
        if m_when:
            pos = _find_top_level_plpgsql_kw(cur, "THEN", start=m_when.end())
            if pos is None:
                reasons.append("do_block_unparseable_control")
                return "", reasons
            cond = _mask_quoted_idents(cur[m_when.end() : pos[0]])
            if _DO_UNSAFE_CONTROL_EXPR_RE.search(cond):
                reasons.append("do_block_unsafe_control_expr")
            cur = cur[pos[1] :].lstrip()
            continue
        m_iter = re.match(r"^(?:WHILE|FOR|FOREACH)\b", cur, re.IGNORECASE)
        if m_iter:
            pos = _find_top_level_plpgsql_kw(cur, "LOOP", start=m_iter.end())
            if pos is None:
                reasons.append("do_block_unparseable_control")
                return "", reasons
            hdr = _mask_quoted_idents(cur[m_iter.end() : pos[0]])
            if _DO_UNSAFE_CONTROL_EXPR_RE.search(hdr):
                reasons.append("do_block_unsafe_control_expr")
            cur = cur[pos[1] :].lstrip()
            continue
        break
    return cur, reasons


def _classify_do_inner_statement(
    inner: str,
    added_columns: dict[str, set[str]] | None,
) -> tuple[list[str], list[str]]:
    """SPEC §7.1 #3 default-deny classifier for a single inner statement inside a `DO` block.

    Only parsed, explicitly allowlisted additive statements return empty reasons; everything else is `destructive`.
    """
    reasons: list[str] = []
    errors: list[str] = []
    if not inner:
        return reasons, errors
    masked = _mask_quoted_idents(inner)

    # 1. Harmless PL/pgSQL block terminators & no-ops (must precede tx-control check: END is a block terminator in PL/pgSQL)
    if re.fullmatch(rf"END(?:\s+(?:IF|LOOP|CASE))?(?:\s+{_IDENT_PAT})?", inner, re.IGNORECASE):
        return reasons, errors
    if re.fullmatch(r"(?:NULL|RETURN)", inner, re.IGNORECASE):
        return reasons, errors
    m_exit = re.match(rf"^(?:EXIT|CONTINUE)(?:\s+{_IDENT_PAT})?(?:\s+WHEN\b(?P<cond>.+))?$", inner, re.IGNORECASE | re.DOTALL)
    if m_exit:
        if m_exit.group("cond") and _DO_UNSAFE_CONTROL_EXPR_RE.search(_mask_quoted_idents(m_exit.group("cond"))):
            reasons.append("do_block_unsafe_control_expr")
        return reasons, errors

    if _TX_CONTROL_RE.match(inner):
        errors.append("transaction_control_forbidden")
        reasons.append("do_block_transaction_control")
        return reasons, errors

    # 2. Diagnostics & pg_sleep
    if re.match(r"^RAISE\s+(?:DEBUG|LOG|INFO|NOTICE|WARNING|EXCEPTION)\b", inner, re.IGNORECASE):
        return reasons, errors
    if re.fullmatch(r"PERFORM\s+pg_sleep\s*\(\s*\d+(?:\.\d+)?\s*\)", inner, re.IGNORECASE):
        return reasons, errors

    # 3. PL/pgSQL variable assignment & read-only SELECT ... INTO
    if not re.match(r"^(?:SET|RESET)\b", inner, re.IGNORECASE):
        m_assign = re.match(rf"^{_IDENT_PAT}\s*(?::=|=)\s*(?P<rhs>.+)$", inner, re.IGNORECASE | re.DOTALL)
        if m_assign:
            if _DO_UNSAFE_CONTROL_EXPR_RE.search(_mask_quoted_idents(m_assign.group("rhs"))):
                reasons.append("do_block_unsafe_assignment_expr")
            return reasons, errors
    if re.match(r"^SELECT\b", inner, re.IGNORECASE):
        if _DO_UNSAFE_CONTROL_EXPR_RE.search(masked):
            reasons.append("do_block_unsafe_select")
        return reasons, errors

    # 4. Shared additive SQL allowlist
    if re.match(r"^ALTER\s+TABLE\b", inner, re.IGNORECASE):
        reasons.extend(_classify_alter_table(inner)[1])
        return reasons, errors
    if re.match(r"^CREATE\s+SCHEMA\b", inner, re.IGNORECASE):
        if not _PLAIN_CREATE_SCHEMA_RE.match(inner):
            reasons.append("create_schema_with_elements")
        return reasons, errors
    if re.match(
        r"^CREATE\s+(?:"
        r"(?:(?:GLOBAL|LOCAL)\s+)?(?:(?:TEMP|TEMPORARY|UNLOGGED)\s+)?TABLE"
        r"|(?:UNIQUE\s+)?INDEX"
        r"|(?:OR\s+REPLACE\s+)?(?:MATERIALIZED\s+)?VIEW"
        r"|SEQUENCE|TYPE|DOMAIN"
        r")\b",
        inner,
        re.IGNORECASE,
    ):
        if re.search(r"\bCONCURRENTLY\b", masked, re.IGNORECASE):
            reasons.append("do_block_concurrently")
        reasons.extend(_classify_insert_or_ctas_dml(inner, masked))
        return reasons, errors
    if re.match(r"^INSERT\s+INTO\b", inner, re.IGNORECASE):
        reasons.extend(_classify_insert_or_ctas_dml(inner, masked))
        return reasons, errors
    if re.match(r"^UPDATE\b", inner, re.IGNORECASE):
        u_reasons, u_errors = _classify_update_statement(inner, masked, added_columns)
        reasons.extend(u_reasons)
        errors.extend(u_errors)
        return reasons, errors
    if re.match(r"^(?:COMMENT\s+ON|ANALYZE)\b", inner, re.IGNORECASE):
        return reasons, errors

    # 5. Known destructive DML with explicit CI error diagnostic
    if re.match(r"^DELETE\b", inner, re.IGNORECASE):
        reasons.append("do_block_delete")
        if not _has_top_level_keyword(inner, "WHERE"):
            errors.append("unqualified_bulk_delete")
        return reasons, errors

    # 6. Default-deny: anything else inside a DO block is destructive (SPEC §7.1 #3)
    lead_tok = re.match(r"^([A-Za-z_]+)", inner)
    lead = lead_tok.group(1).lower() if lead_tok else "unknown"
    reasons.append(f"do_block_unrecognized_statement:{lead}")
    return reasons, errors


def _scan_plpgsql_body(
    body: str,
    *,
    is_do_block: bool,
    added_columns: dict[str, set[str]] | None = None,
) -> tuple[list[str], list[str]]:
    """Scan a PL/pgSQL body for dynamic EXECUTE and (in DO blocks) enforce default-deny allowlist (SPEC §7.1 #3)."""
    reasons: list[str] = []
    errors: list[str] = []
    subs = _lex_pg_statements(body)
    if subs is None:
        return ["unparseable_plpgsql_body"], errors
    stmts = [_mask_quoted_idents(st.cleaned) for st in subs]
    text = re.sub(r"\s+", " ", " ; ".join(stmts))

    if _DYNAMIC_EXECUTE_RE.search(text):
        reasons.append("dynamic_execute")
    if not is_do_block:
        return reasons, errors

    if not subs:
        return ["empty_do_block"], errors

    in_declare = False
    for st, s in zip(subs, stmts):
        if _NESTED_DML_RE.search(s):
            reasons.append("nested_data_modifying_cte")
        if _LEDGER_WRITE_RE.search(st.cleaned):
            errors.append("ledger_write_forbidden")
        if st.dollar_bodies:
            reasons.append("do_block_nested_dollar_quote")
        # Any non-allowlisted function call anywhere (DECLARE, IF, assignment, RAISE, SELECT, DML) runs immediately.
        reasons.extend(
            f"do_block_custom_function_call:{fn}"
            for fn in _find_custom_function_calls(st.cleaned)
            if fn not in _PLPGSQL_WORDS_BEFORE_PAREN
        )

        chunk = st.cleaned.strip()
        if not chunk:
            continue
        if re.match(r"^DECLARE\b", chunk, re.IGNORECASE):
            after_decl = re.sub(r"^DECLARE\b\s*", "", chunk, count=1, flags=re.IGNORECASE).lstrip()
            if re.match(r"^BEGIN\b", after_decl, re.IGNORECASE):
                in_declare = False
                chunk = after_decl
            else:
                in_declare = True
                if after_decl and not re.match(rf"^{_IDENT_PAT}\b", after_decl):
                    reasons.append("do_block_unparseable_declare")
                continue
        elif in_declare:
            if re.match(r"^BEGIN\b", chunk, re.IGNORECASE):
                in_declare = False
            else:
                if not re.match(rf"^{_IDENT_PAT}\b", chunk):
                    reasons.append("do_block_unparseable_declare")
                continue

        inner, wrap_reasons = _peel_do_control_wrappers(chunk)
        reasons.extend(wrap_reasons)
        in_reasons, in_errors = _classify_do_inner_statement(inner, added_columns)
        reasons.extend(in_reasons)
        errors.extend(in_errors)

    if in_declare:
        reasons.append("do_block_missing_begin")
    return reasons, errors


# SA Decision #4 (2026-12-27): SQL keywords/types that may precede `(` in INSERT / CTAS, plus safe PG built-ins.
_SQL_NON_FUNC_KEYWORDS_BEFORE_PAREN: frozenset[str] = frozenset(
    {
        "all", "and", "any", "array", "as", "between", "by", "case", "check", "collate",
        "conflict", "constraint", "cube", "default", "distinct", "else", "except", "exclude",
        "exists", "fetch", "filter", "foreign", "from", "generated", "group", "grouping",
        "having", "ilike", "in", "inout", "intersect", "into", "is", "join", "lateral",
        "like", "limit", "not", "offset", "on", "only", "or", "order", "out", "over",
        "partition", "primary", "references", "returning", "rollup", "row", "select", "set",
        "sets", "similar", "some", "table", "then", "union", "unique", "using", "values",
        "variadic", "when", "where", "window", "with", "within", "key", "materialized",
    }
)

# Words (and pg_sleep) that may precede `(` in a DO body without being a call that can change data.
_PLPGSQL_WORDS_BEFORE_PAREN: frozenset[str] = frozenset(
    {"if", "elsif", "elseif", "while", "return", "assert", "notice", "warning", "exception", "pg_sleep"}
)
# An identifier right after one of these names a relation, column alias or type, never a function call.
_NAME_NOT_CALL_AFTER: frozenset[str] = frozenset({"as", "exists", "into", "references", "table"})
# Only these can open the body of a CTE: `name (cols) AS [NOT] [MATERIALIZED] ( <query>`.
_CTE_QUERY_STARTS: frozenset[str] = frozenset({"delete", "insert", "merge", "select", "table", "update", "values", "with"})
_UPSERT_RE = re.compile(r"\bON\s+CONFLICT\b.*?\bDO\s+UPDATE\b", re.IGNORECASE | re.DOTALL)

_PG_TYPE_NAMES_BEFORE_PAREN: frozenset[str] = frozenset(
    {
        "bit", "bpchar", "char", "character", "decimal", "float", "interval", "numeric",
        "time", "timestamp", "timestamptz", "timetz", "varbit", "varchar", "varying",
    }
)

# Explicit allowlist of safe, pure/read-only PostgreSQL built-in functions allowed inside INSERT / CTAS.
# Excludes admin/session/file/DDL/sequence-mutating built-ins (e.g. pg_terminate_backend, setval, lo_unlink).
_SAFE_PG_BUILTIN_FUNCTIONS: frozenset[str] = frozenset(
    {
        # Conditional & SQL special expressions
        "coalesce", "nullif", "greatest", "least", "cast", "extract", "overlay", "position",
        "substring", "trim", "btrim", "ltrim", "rtrim", "normalize",
        # String / text / regex / encoding / hashing
        "lower", "upper", "initcap", "length", "char_length", "character_length", "octet_length",
        "bit_length", "concat", "concat_ws", "left", "right", "lpad", "rpad", "repeat", "replace",
        "reverse", "split_part", "strpos", "substr", "translate", "ascii", "chr", "format",
        "quote_ident", "quote_literal", "quote_nullable", "starts_with", "to_ascii", "to_hex",
        "md5", "sha224", "sha256", "sha384", "sha512", "encode", "decode", "convert",
        "convert_from", "convert_to", "regexp_match", "regexp_matches", "regexp_replace",
        "regexp_split_to_array", "regexp_split_to_table", "regexp_count", "regexp_instr",
        "regexp_like", "regexp_substr", "string_to_array", "string_to_table", "parse_ident",
        # Math / numeric
        "abs", "cbrt", "ceil", "ceiling", "degrees", "div", "exp", "factorial", "floor",
        "gcd", "lcm", "ln", "log", "log10", "min_scale", "mod", "pi", "power", "radians",
        "round", "scale", "sign", "sqrt", "trim_scale", "trunc", "width_bucket", "random",
        "acos", "acosd", "asin", "asind", "atan", "atand", "atan2", "atan2d", "cos", "cosd",
        "cot", "cotd", "sin", "sind", "tan", "tand", "sinh", "cosh", "tanh", "asinh", "acosh",
        "atanh", "isfinite", "isnan",
        # Date / time / formatting
        "now", "clock_timestamp", "statement_timestamp", "transaction_timestamp", "timeofday",
        "age", "date_part", "date_trunc", "date_bin", "date_add", "date_subtract",
        "make_date", "make_time", "make_timestamp", "make_timestamptz", "make_interval",
        "to_timestamp", "to_date", "to_char", "to_number", "justify_days", "justify_hours",
        "justify_interval", "timezone", "current_date", "current_time", "current_timestamp",
        "localtime", "localtimestamp",
        # JSON / JSONB
        "to_json", "to_jsonb", "array_to_json", "row_to_json", "json_build_array",
        "jsonb_build_array", "json_build_object", "jsonb_build_object", "json_object",
        "jsonb_object", "json_array_length", "jsonb_array_length", "json_each", "jsonb_each",
        "json_each_text", "jsonb_each_text", "json_extract_path", "jsonb_extract_path",
        "json_extract_path_text", "jsonb_extract_path_text", "json_object_keys",
        "jsonb_object_keys", "json_populate_record", "jsonb_populate_record",
        "json_populate_recordset", "jsonb_populate_recordset", "json_to_record",
        "jsonb_to_record", "json_to_recordset", "jsonb_to_recordset", "json_array_elements",
        "jsonb_array_elements", "json_array_elements_text", "jsonb_array_elements_text",
        "json_typeof", "jsonb_typeof", "json_strip_nulls", "jsonb_strip_nulls", "jsonb_set",
        "jsonb_set_lax", "jsonb_insert", "jsonb_pretty", "jsonb_path_exists", "jsonb_path_match",
        "jsonb_path_query", "jsonb_path_query_array", "jsonb_path_query_first",
        # Array / set-returning
        "array_agg", "array_append", "array_cat", "array_dims", "array_fill", "array_length",
        "array_lower", "array_ndims", "array_position", "array_positions", "array_prepend",
        "array_remove", "array_replace", "array_sample", "array_shuffle", "array_to_string",
        "array_upper", "cardinality", "trim_array", "unnest", "generate_series",
        "generate_subscripts",
        # Aggregates & window functions
        "count", "sum", "avg", "min", "max", "bool_and", "bool_or", "every", "bit_and",
        "bit_or", "bit_xor", "string_agg", "json_agg", "jsonb_agg", "json_object_agg",
        "jsonb_object_agg", "stddev", "stddev_pop", "stddev_samp", "variance", "var_pop",
        "var_samp", "percentile_cont", "percentile_disc", "mode", "corr", "covar_pop",
        "covar_samp", "regr_avgx", "regr_avgy", "regr_count", "regr_intercept", "regr_r2",
        "regr_slope", "regr_sxx", "regr_sxy", "regr_syy", "row_number", "rank", "dense_rank",
        "percent_rank", "cume_dist", "ntile", "lag", "lead", "first_value", "last_value",
        "nth_value",
        # UUID / type casts / text search / misc pure built-ins
        "gen_random_uuid", "uuid_generate_v4", "pg_typeof", "num_nulls", "num_nonnulls",
        "text", "int2", "int4", "int8", "float4", "float8", "bool", "date", "uuid", "bytea",
        "json", "jsonb", "to_tsvector", "to_tsquery", "plainto_tsquery", "phraseto_tsquery",
        "websearch_to_tsquery", "ts_rank", "ts_rank_cd", "ts_headline", "setweight", "strip",
        "version", "current_database", "current_schema", "current_schemas", "current_user",
        "session_user", "to_regclass", "to_regtype",
    }
)


def _find_matching_paren(text: str, open_idx: int) -> int | None:
    """Return index of the matching `)` for `text[open_idx] == '('`, respecting quotes."""
    depth = 0
    i = open_idx
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == '"':
            i += 1
            while i < n:
                if text[i] == '"':
                    if i + 1 < n and text[i + 1] == '"':
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "'":
            i += 1
            while i < n:
                if text[i] == "'":
                    if i + 1 < n and text[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return None


def _extract_insert_expression_body(cleaned_stmt: str) -> str | None:
    """Return the query/VALUES/ON CONFLICT/RETURNING portion of an INSERT INTO statement."""
    m = re.match(
        rf"^\s*INSERT\s+INTO\s+{_QUAL_IDENT_PAT}(?:\s+AS\s+{_IDENT_PAT})?\s*",
        cleaned_stmt,
        re.IGNORECASE,
    )
    if not m:
        return re.sub(r"^\s*INSERT\s+INTO\b", "", cleaned_stmt, count=1, flags=re.IGNORECASE)  # fail closed: scan it all
    rest = cleaned_stmt[m.end() :]
    if rest.startswith("("):
        close_idx = _find_matching_paren(rest, 0)
        if close_idx is None:
            return rest
        inner = rest[1:close_idx].lstrip()
        # Distinguish target column list `(a, b)` from parenthesized query `(SELECT ...)`
        if not re.match(r"^[\s(]*(?:SELECT|WITH|VALUES|TABLE)\b", inner, re.IGNORECASE):
            rest = rest[close_idx + 1 :]
    return rest


def _extract_ctas_query_body(cleaned_stmt: str) -> str | None:
    """If `cleaned_stmt` is CREATE TABLE / MATERIALIZED VIEW ... AS <query>, return `<query>`; else None."""
    if not re.match(
        r"^\s*CREATE\s+(?:(?:(?:GLOBAL|LOCAL)\s+)?(?:(?:TEMP|TEMPORARY|UNLOGGED)\s+)?TABLE|MATERIALIZED\s+VIEW)\b",
        cleaned_stmt,
        re.IGNORECASE,
    ):
        return None
    depth = 0
    i = 0
    n = len(cleaned_stmt)
    while i < n:
        ch = cleaned_stmt[i]
        if ch == '"':
            i += 1
            while i < n:
                if cleaned_stmt[i] == '"':
                    if i + 1 < n and cleaned_stmt[i + 1] == '"':
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "'":
            i += 1
            while i < n:
                if cleaned_stmt[i] == "'":
                    if i + 1 < n and cleaned_stmt[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0 and (ch == "A" or ch == "a"):
            if (
                i + 1 < n
                and cleaned_stmt[i + 1] in ("S", "s")
                and (i == 0 or not _is_ident_char(cleaned_stmt[i - 1]))
                and (i + 2 == n or not _is_ident_char(cleaned_stmt[i + 2]))
            ):
                return cleaned_stmt[i + 2 :]
        i += 1
    return None


@dataclass(frozen=True)
class _SqlCallTok:
    kind: str  # "IDENT", "DOT", "LPAREN", "RPAREN", "COMMA", "OTHER"
    raw: str
    is_quoted: bool = False
    norm: str = ""


def _tokenize_sql_for_calls(sql_fragment: str) -> list[_SqlCallTok]:
    toks: list[_SqlCallTok] = []
    i = 0
    n = len(sql_fragment)
    while i < n:
        ch = sql_fragment[i]
        if ch.isspace():
            i += 1
            continue
        if ch == '"':
            start = i
            i += 1
            while i < n:
                if sql_fragment[i] == '"':
                    if i + 1 < n and sql_fragment[i + 1] == '"':
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            raw = sql_fragment[start:i]
            toks.append(_SqlCallTok("IDENT", raw, True, _norm_ident(raw)))
            continue
        if ch == "'":
            start = i
            i += 1
            while i < n:
                if sql_fragment[i] == "'":
                    if i + 1 < n and sql_fragment[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            toks.append(_SqlCallTok("OTHER", sql_fragment[start:i]))
            continue
        if ch == "$" and sql_fragment.startswith("$__DOLLAR__$", i):
            toks.append(_SqlCallTok("OTHER", "$__DOLLAR__$"))
            i += len("$__DOLLAR__$")
            continue
        if ch.isalpha() or ch == "_" or ord(ch) >= 0x80:
            start = i
            i += 1
            while i < n and _is_ident_char(sql_fragment[i]):
                i += 1
            raw = sql_fragment[start:i]
            toks.append(_SqlCallTok("IDENT", raw, False, raw.lower()))
            continue
        if ch == ".":
            toks.append(_SqlCallTok("DOT", "."))
            i += 1
            continue
        if ch == "(":
            toks.append(_SqlCallTok("LPAREN", "("))
            i += 1
            continue
        if ch == ")":
            toks.append(_SqlCallTok("RPAREN", ")"))
            i += 1
            continue
        if ch == ",":
            toks.append(_SqlCallTok("COMMA", ","))
            i += 1
            continue
        toks.append(_SqlCallTok("OTHER", ch))
        i += 1
    return toks


def _is_cte_column_list(toks: list[_SqlCallTok], open_idx: int) -> bool:
    """True iff `toks[open_idx]` opens `(a, b) AS [NOT] [MATERIALIZED] (<query>`; `f(x) AS alias` is a call."""
    j = open_idx + 1
    n = len(toks)
    while j < n and toks[j].kind in ("IDENT", "COMMA"):
        j += 1
    if j >= n or toks[j].kind != "RPAREN":
        return False
    words = [t.norm if t.kind == "IDENT" and not t.is_quoted else t.raw for t in toks[j + 1 : j + 6]]
    if not words or words.pop(0) != "as":
        return False
    while words and words[0] in ("not", "materialized"):
        words.pop(0)
    return len(words) >= 2 and words[0] == "(" and words[1] in _CTE_QUERY_STARTS | {"("}


def _find_custom_function_calls(sql_fragment: str) -> list[str]:
    """Return names of any non-builtin (custom or unsafe) function calls in `sql_fragment`."""
    toks = _tokenize_sql_for_calls(sql_fragment)
    custom: list[str] = []
    i = 0
    n = len(toks)
    while i < n:
        if toks[i].kind != "IDENT":
            i += 1
            continue
        start_idx = i
        chain = [toks[i]]
        while i + 2 < n and toks[i + 1].kind == "DOT" and toks[i + 2].kind == "IDENT":
            i += 2
            chain.append(toks[i])
        if i + 1 < n and toks[i + 1].kind == "LPAREN":
            before = toks[start_idx - 1] if start_idx > 0 else None
            if (
                before is not None
                and before.kind == "IDENT"
                and not before.is_quoted
                and before.norm in _NAME_NOT_CALL_AFTER
            ):
                pass
            elif len(chain) >= 2:
                if not (
                    len(chain) == 2
                    and chain[0].norm == "pg_catalog"
                    and chain[1].norm in _SAFE_PG_BUILTIN_FUNCTIONS
                ):
                    custom.append(".".join(t.norm for t in chain))
            else:
                tok = chain[0]
                prev_t = toks[start_idx - 1] if start_idx > 0 else None
                is_cte_cols = False
                if prev_t is not None and (
                    prev_t.kind == "COMMA"
                    or (prev_t.kind == "IDENT" and not prev_t.is_quoted and prev_t.norm in ("with", "recursive"))
                ):
                    is_cte_cols = _is_cte_column_list(toks, i + 1)
                if is_cte_cols:
                    pass
                elif not tok.is_quoted and (
                    tok.norm in _SQL_NON_FUNC_KEYWORDS_BEFORE_PAREN or tok.norm in _PG_TYPE_NAMES_BEFORE_PAREN
                ):
                    pass
                elif tok.norm in _SAFE_PG_BUILTIN_FUNCTIONS:
                    pass
                else:
                    custom.append(tok.norm)
        i += 1
    return list(dict.fromkeys(custom))


def _classify_insert_or_ctas_dml(cleaned_stmt: str, masked_stmt: str) -> list[str]:
    """SA Decision #4: classify INSERT ON CONFLICT DO UPDATE, INSERT custom_fn(), and CTAS custom_fn() as destructive."""
    reasons: list[str] = []
    if _UPSERT_RE.search(masked_stmt):
        reasons.append("insert_on_conflict_do_update")
    if re.match(r"^\s*INSERT\s+INTO\b", cleaned_stmt, re.IGNORECASE):
        body = _extract_insert_expression_body(cleaned_stmt)
        if body is not None:
            for fn in _find_custom_function_calls(body):
                reasons.append(f"insert_custom_function_call:{fn}")
    else:
        ctas_body = _extract_ctas_query_body(cleaned_stmt)
        if ctas_body is not None:
            for fn in _find_custom_function_calls(ctas_body):
                reasons.append(f"ctas_custom_function_call:{fn}")
    return reasons


_ALWAYS_TRUE_WHERE_RE = re.compile(r"\bWHERE\s*\(?\s*(?:NOT\s+FALSE|TRUE|(\d+)\s*=\s*\1)\s*\)?\s*(?:RETURNING\b.*)?$", re.IGNORECASE | re.DOTALL)
_TX_CONTROL_RE = re.compile(r"^\s*(?:BEGIN|START\s+TRANSACTION|COMMIT|END|ROLLBACK|ABORT|SAVEPOINT|RELEASE|PREPARE\s+TRANSACTION)\b", re.IGNORECASE)
# A data-modifying CTE may sit under INSERT / UPDATE / CREATE TABLE AS; the outer verb must not hide it.
_NESTED_DML_RE = re.compile(r"[()]\s*(?:DELETE\s+FROM|UPDATE|MERGE\s+INTO)\b", re.IGNORECASE)
_ALTER_INDEX_TABLESPACE_RE = re.compile(
    rf"^\s*ALTER\s+INDEX\s+(?:IF\s+EXISTS\s+)?{_QUAL_IDENT_PAT}\s+SET\s+TABLESPACE\s+{_IDENT_PAT}\s*$",
    re.IGNORECASE,
)
_ALTER_FUNCTION_SEARCH_PATH_RE = re.compile(
    rf"^\s*ALTER\s+FUNCTION\s+{_QUAL_IDENT_PAT}\s*\([^)]*\)\s+SET\s+search_path\s*(?:=|TO)\s*[^;]+$",
    re.IGNORECASE,
)
_ALTER_SEQUENCE_ADDITIVE_RE = re.compile(
    rf"^\s*ALTER\s+SEQUENCE\s+(?:IF\s+EXISTS\s+)?{_QUAL_IDENT_PAT}\s+"
    rf"(?:OWNED\s+BY\s+(?!NONE\b){_IDENT_PAT}(?:\s*\.\s*{_IDENT_PAT}){{1,2}}|CACHE\s+\d+)\s*$",
    re.IGNORECASE,
)
_ALTER_TYPE_ADD_VALUE_RE = re.compile(
    rf"^\s*ALTER\s+TYPE\s+{_QUAL_IDENT_PAT}\s+ADD\s+VALUE\s+(?:IF\s+NOT\s+EXISTS\s+)?'__STR__'"
    r"(?:\s+(?:BEFORE|AFTER)\s+'__STR__')?\s*$",
    re.IGNORECASE,
)


def _grant_errors(masked: str) -> list[str]:
    """SPEC §4: migrations may only hand out plain object privileges, never roles / PUBLIC / DDL-grade rights."""
    m = re.match(r"^\s*GRANT\s+(?P<privs>.+?)\s+ON\s+.+?\s+TO\s+(?P<to>.+)$", masked, re.IGNORECASE | re.DOTALL)
    if not m:
        return ["grant_role_membership_forbidden"]
    errs: list[str] = []
    if re.search(r"\b(?:ALL|TRUNCATE|CREATE|TRIGGER|REFERENCES|TEMP|TEMPORARY)\b", m.group("privs"), re.IGNORECASE):
        errs.append("grant_privilege_forbidden")
    if re.search(r"\bPUBLIC\b", m.group("to"), re.IGNORECASE):
        errs.append("grant_to_public_forbidden")
    if re.search(r"\bWITH\s+GRANT\s+OPTION\b", m.group("to"), re.IGNORECASE):
        errs.append("grant_option_forbidden")
    return errs


def classify_migration_sql(sql_text: str, *, tx_mode: str = "on") -> ClassificationResult:
    """Statically classify a PG migration file as `additive` or `destructive` (SPEC §6 & §7).

    Fail-closed: unparseable SQL, unrecognized statements, and dynamic `EXECUTE` are ALWAYS `destructive`.
    """
    stmts = _lex_pg_statements(sql_text)
    if stmts is None:
        return ClassificationResult(
            kind="destructive",
            reasons=("unparseable_sql",),
            errors=("unparseable_sql",),
            statement_count=0,
        )
    if not stmts:
        return ClassificationResult(
            kind="destructive",
            reasons=("empty_migration_sql",),
            errors=("empty_migration_sql",),
            statement_count=0,
        )

    reasons: list[str] = []
    errors: list[str] = []
    # Track DROP TRIGGER / CREATE TRIGGER pairing in file order (SPEC §7 exception)
    dropped_triggers: dict[tuple[str, str], bool] = {}  # (table, trigger) -> recreated_after_drop
    # Track unconditionally added columns per table in file order (SPEC §7.1 #1 UPDATE exception)
    added_columns: dict[str, set[str]] = {}

    # Check SQLite-only dialect errors on comment-stripped text
    all_raw_no_comments = "\n".join(st.raw_no_comments for st in stmts)
    for err_code, pat in _SQLITE_FORBIDDEN_PATTERNS:
        if pat.search(all_raw_no_comments):
            errors.append(err_code)

    tx_off_target: tuple[str, str, str] | None = None
    if tx_mode == "off":
        if len(stmts) != 1:
            errors.append(f"tx_off_must_be_single_statement:found={len(stmts)}")
        else:
            if _REINDEX_CONC_RE.match(stmts[0].cleaned):
                errors.append("reindex_concurrently_disabled")
            else:
                tx_off_target = _extract_tx_off_target(stmts[0].cleaned)
                if tx_off_target is None:
                    errors.append("tx_off_disallowed_statement")

    for st in stmts:
        c = st.cleaned.strip()
        masked = _mask_quoted_idents(c)
        if tx_mode == "on" and _ANY_CONCURRENT_RE.match(c):
            errors.append("concurrent_op_requires_tx_off")
        # The runner owns the transaction: COMMIT/ROLLBACK in a file breaks "all or nothing" and the ledger row.
        if _TX_CONTROL_RE.match(c):
            errors.append("transaction_control_forbidden")
        if _NESTED_DML_RE.search(masked):
            reasons.append("nested_data_modifying_cte")
        if _LEDGER_WRITE_RE.search(c):
            errors.append("ledger_write_forbidden")  # only the runner may say what has been applied

        # 1. DROP TRIGGER (check same-file recreate exception)
        m_dt = _DROP_TRIGGER_RE.match(c)
        if m_dt:
            key = (_norm_qualified_name(m_dt.group("tbl")), _norm_ident(m_dt.group("trg")))
            dropped_triggers[key] = False
            continue

        # 2. CREATE TRIGGER (marks prior DROP TRIGGER as recreated)
        m_ct = _CREATE_TRIGGER_RE.match(c)
        if m_ct:
            key = (_norm_qualified_name(m_ct.group("tbl")), _norm_ident(m_ct.group("trg")))
            if key in dropped_triggers:
                dropped_triggers[key] = True
            continue

        # 3. DROP INDEX CONCURRENTLY (SPEC §7 explicit additive exception)
        if _DROP_INDEX_CONC_RE.match(c):
            continue

        # 4. REINDEX ... CONCURRENTLY -> disabled per SA Decision #3 (M1-c runs manually if ever needed)
        if _REINDEX_CONC_RE.match(c):
            errors.append("reindex_concurrently_disabled")
            reasons.append("reindex_concurrently_disabled")
            continue

        # 5. Any other DROP ... -> destructive
        if re.match(r"^\s*DROP\b", c, re.IGNORECASE):
            m_what = re.match(r"^\s*DROP\s+(?:MATERIALIZED\s+)?([A-Z_]+)", c, re.IGNORECASE)
            obj = m_what.group(1).lower() if m_what else "object"
            reasons.append(f"drop_{obj}")
            continue

        # 6. TRUNCATE -> destructive
        if re.match(r"^\s*TRUNCATE\b", c, re.IGNORECASE):
            reasons.append("truncate")
            continue

        # 7. REVOKE -> destructive
        if re.match(r"^\s*REVOKE\b", c, re.IGNORECASE):
            reasons.append("revoke")
            continue

        # 8. Top-level EXECUTE -> destructive
        if re.match(r"^\s*EXECUTE\b", c, re.IGNORECASE):
            reasons.append("dynamic_execute")
            continue

        # 9. DELETE -> destructive AND check unqualified bulk DELETE (SPEC §6 & §7)
        if re.match(r"^\s*DELETE\b", c, re.IGNORECASE):
            reasons.append("delete")
            if not _has_top_level_keyword(c, "WHERE"):
                errors.append("unqualified_bulk_delete")
            continue

        # 10. UPDATE -> destructive if modifying any existing column; additive ONLY when updating column(s)
        # unconditionally added in the same file, with a real WHERE clause and no custom functions (SPEC §7.1 #1).
        if re.match(r"^\s*UPDATE\b", c, re.IGNORECASE):
            u_reasons, u_errors = _classify_update_statement(c, masked, added_columns)
            reasons.extend(u_reasons)
            errors.extend(u_errors)
            continue

        # 11. ALTER TABLE -> inspect sub-actions & record unconditionally added columns for same-file UPDATEs
        if re.match(r"^\s*ALTER\s+TABLE\b", c, re.IGNORECASE):
            _, alt_reasons = _classify_alter_table(c)
            reasons.extend(alt_reasons)
            added = _extract_added_table_columns(c)
            if added is not None:
                tbl_key, cols = added
                added_columns.setdefault(tbl_key, set()).update(cols)
            continue

        # 12. Any other ALTER ... -> explicit allowlist only; everything else is destructive (SPEC §7.1 #3)
        if re.match(r"^\s*ALTER\b", c, re.IGNORECASE):
            if re.search(r"\bRENAME\b", c, re.IGNORECASE):
                reasons.append("alter_rename")
            elif _ALTER_INDEX_TABLESPACE_RE.match(c):
                pass
            elif _ALTER_FUNCTION_SEARCH_PATH_RE.match(c) and not re.search(r"\b(?:RESET|OWNER|SECURITY)\b", masked, re.IGNORECASE):
                pass
            elif _ALTER_SEQUENCE_ADDITIVE_RE.match(c):
                pass
            elif _ALTER_TYPE_ADD_VALUE_RE.match(c):
                pass
            else:
                reasons.append("unrecognized_alter")
            continue

        # 13. DO $$ ... $$ block -> default-deny allowlist (SPEC §7.1 #3)
        if re.match(r"^\s*DO\b", c, re.IGNORECASE):
            if not st.dollar_bodies:
                # DO 'string literal' — dynamic string, fail-closed as destructive
                reasons.append("do_block_non_dollar_body")
            else:
                for body in st.dollar_bodies:
                    b_reasons, b_errors = _scan_plpgsql_body(body, is_do_block=True, added_columns=added_columns)
                    reasons.extend(b_reasons)
                    errors.extend(b_errors)
            continue

        # 14. CREATE FUNCTION / PROCEDURE -> scan dollar-quoted body for dynamic EXECUTE
        if re.match(r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:FUNCTION|PROCEDURE)\b", c, re.IGNORECASE):
            if re.search(r"\bRETURNS\s+TRIGGER\b", c, re.IGNORECASE):
                if not re.search(r"\bSET\s+search_path\s*=", c, re.IGNORECASE):
                    errors.append("trigger_function_missing_search_path")
            if re.search(r"\bSECURITY\s+DEFINER\b", masked, re.IGNORECASE) and not re.search(
                r"\bSET\s+search_path\b", masked, re.IGNORECASE
            ):
                errors.append("security_definer_missing_search_path")
            if not st.dollar_bodies:
                reasons.append("function_non_dollar_body")  # string body is not scanned
            for body in st.dollar_bodies:
                b_reasons, b_errors = _scan_plpgsql_body(body, is_do_block=False)
                reasons.extend(b_reasons)
                errors.extend(b_errors)
            continue

        if re.match(r"^\s*GRANT\b", c, re.IGNORECASE):
            errors.extend(_grant_errors(masked))
            continue

        # 15. Explicit additive DDL/DML allowlist (with SA Decision #4 checks on INSERT & CTAS)
        if re.match(
            r"^\s*(?:"
            r"CREATE\s+(?:SCHEMA|(?:UNLOGGED\s+)?TABLE|(?:UNIQUE\s+)?INDEX|(?:OR\s+REPLACE\s+)?(?:MATERIALIZED\s+)?VIEW|SEQUENCE|TYPE|DOMAIN|EXTENSION|POLICY)"
            r"|COMMENT\s+ON"
            r"|ANALYZE"
            r"|INSERT\s+INTO"
            r")\b",
            c,
            re.IGNORECASE,
        ):
            reasons.extend(_classify_insert_or_ctas_dml(c, masked))
            if re.match(r"^\s*CREATE\s+SCHEMA\b", c, re.IGNORECASE) and not _PLAIN_CREATE_SCHEMA_RE.match(c):
                reasons.append("create_schema_with_elements")  # may embed GRANT / CREATE TRIGGER
            continue

        # 16. Fail-closed: any unrecognized statement -> destructive (SPEC §7)
        lead_tok = re.match(r"^\s*([A-Za-z_]+)", c)
        lead = lead_tok.group(1).lower() if lead_tok else "unknown"
        reasons.append(f"unrecognized_statement:{lead}")

    # Any DROP TRIGGER without a subsequent CREATE TRIGGER in the same file -> destructive!
    for (tbl, trg), recreated in sorted(dropped_triggers.items()):
        if not recreated:
            reasons.append(f"drop_trigger_without_recreate:{tbl}.{trg}")

    # Deduplicate preserving order
    uniq_reasons = tuple(dict.fromkeys(reasons))
    uniq_errors = tuple(dict.fromkeys(errors))
    inferred_kind = "destructive" if uniq_reasons else "additive"
    return ClassificationResult(
        kind=inferred_kind,
        reasons=uniq_reasons,
        errors=uniq_errors,
        statement_count=len(stmts),
        tx_off_target=tx_off_target,
    )


# ---------------------------------------------------------------------------
# Migration Discovery & Deterministic Topological Ordering (SPEC §3)
# ---------------------------------------------------------------------------
def discover_pg_only_migrations(
    repo_root: Path,
    *,
    migrations_dir: Path | None = None,
) -> tuple[list[MigrationFile], list[str]]:
    """Discover and statically validate manual-psql-only files under `pg_only/` (CR r5 #2 & #3).

    Runs the full `classify_migration_sql` classifier on every `pg_only/` file so a destructive
    statement cannot masquerade as `kind=additive`, with ONLY exact filename + full SHA-256
    pinned exceptions (any 1-byte edit invalidates the exception).
    """
    base_dir = (repo_root / "scripts" / "cloudsql" / "pg_migrations") if migrations_dir is None else migrations_dir
    pg_only_dir = base_dir / MANUAL_PG_ONLY_DIR
    manual_files: list[MigrationFile] = []
    errors: list[str] = []
    if not pg_only_dir.is_dir():
        return manual_files, errors
    for child in sorted(pg_only_dir.iterdir()):
        if child.is_dir():
            errors.append(f"unexpected_subdir_in_domain:{MANUAL_PG_ONLY_DIR}/{child.name}")
            continue
        if child.name == "README.md":
            continue
        if not child.name.endswith(".sql"):
            errors.append(f"unexpected_non_sql_file:{MANUAL_PG_ONLY_DIR}/{child.name}")
            continue
        m = MIGRATION_FILENAME_RE.match(child.name)
        if not m:
            errors.append(f"invalid_migration_filename:{MANUAL_PG_ONLY_DIR}/{child.name}")
            continue
        num = int(m.group(1))
        short_key = f"{MANUAL_PG_ONLY_DIR}/{child.name}"
        ledger_key = f"pg_migrations/{short_key}"
        sql_text = child.read_text(encoding="utf-8")
        file_sha = afs.sha256_file(child)
        header, h_errs = parse_migration_header(sql_text, context_name=short_key)
        if h_errs or header is None:
            errors.extend(h_errs)
            continue
        if header.runner != "manual_psql":
            errors.append(f"{short_key}:pg_only_requires_runner_manual_psql")
            continue
        for err_code, pat in _SQLITE_FORBIDDEN_PATTERNS:
            if pat.search(sql_text):
                errors.append(f"{short_key}:{err_code}")
        # `psql -f` runs backslash commands (gexec, i, !) that the classifier cannot see into.
        if any("\\" in st.cleaned for st in _lex_pg_statements(sql_text) or ()):
            errors.append(f"{short_key}:psql_meta_command_forbidden")
        cls_res = classify_migration_sql(sql_text, tx_mode=header.tx)
        sha_pinned_exception = (
            header.kind == "additive"
            and PG_ONLY_ADDITIVE_CLASSIFIER_SHA256_EXCEPTIONS.get(short_key) == file_sha
        )
        if not sha_pinned_exception:
            for cerr in cls_res.errors:
                if cerr == "tx_off_multi_statement_forbidden":
                    continue
                errors.append(f"{short_key}:{cerr}")
            if header.kind != cls_res.kind:
                errors.append(
                    f"{short_key}:header_kind_mismatch:header={header.kind}:classified={cls_res.kind}:reasons={list(cls_res.reasons)}"
                )
        manual_files.append(
            MigrationFile(
                domain=MANUAL_PG_ONLY_DIR,
                basename=child.name,
                number=num,
                ledger_key=ledger_key,
                short_key=short_key,
                abs_path=child.resolve(),
                sha256=file_sha,
                header=header,
                classification=cls_res,
            )
        )
    return manual_files, errors


def discover_migrations(
    repo_root: Path,
    *,
    migrations_dir: Path | None = None,
) -> tuple[list[MigrationFile], list[str]]:
    """Discover, parse, classify, and topologically sort all PG migrations under `pg_migrations/`."""
    base_dir = (repo_root / "scripts" / "cloudsql" / "pg_migrations") if migrations_dir is None else migrations_dir
    errors: list[str] = []
    if not base_dir.is_dir():
        return [], [f"missing_pg_migrations_dir:{base_dir}"]

    # Validate no unexpected subdirectories or loose .sql files directly under pg_migrations/
    for child in sorted(base_dir.iterdir()):
        if child.is_file():
            if child.name in ("README.md", "exempt.json"):
                continue
            errors.append(f"unexpected_file_in_pg_migrations_root:{child.name}")
        elif child.is_dir():
            if child.name not in DOMAIN_ORDER_INDEX and child.name != MANUAL_PG_ONLY_DIR:
                errors.append(f"unknown_pg_migrations_domain_dir:{child.name}")

    discovered: dict[str, MigrationFile] = {}
    for dom in MIGRATION_DOMAINS:
        dom_dir = base_dir / dom
        if not dom_dir.is_dir():
            continue
        for child in sorted(dom_dir.iterdir()):
            if child.is_dir():
                errors.append(f"unexpected_subdir_in_domain:{dom}/{child.name}")
                continue
            if child.name == "README.md":
                continue
            if not child.name.endswith(".sql"):
                errors.append(f"unexpected_non_sql_file:{dom}/{child.name}")
                continue
            m = MIGRATION_FILENAME_RE.match(child.name)
            if not m:
                errors.append(f"invalid_migration_filename:{dom}/{child.name}")
                continue
            num = int(m.group(1))
            short_key = f"{dom}/{child.name}"
            ledger_key = f"pg_migrations/{short_key}"
            sql_text = child.read_text(encoding="utf-8")
            header, h_errs = parse_migration_header(sql_text, context_name=short_key)
            if h_errs or header is None:
                errors.extend(h_errs)
                continue
            if header.runner != "pg_migrate":
                errors.append(f"{short_key}:runner_manual_psql_only_allowed_in_pg_only")
                continue
            cls_res = classify_migration_sql(sql_text, tx_mode=header.tx)
            for cerr in cls_res.errors:
                errors.append(f"{short_key}:{cerr}")
            if header.kind != cls_res.kind:
                errors.append(
                    f"{short_key}:header_kind_mismatch:header={header.kind}:classified={cls_res.kind}:reasons={list(cls_res.reasons)}"
                )
            discovered[short_key] = MigrationFile(
                domain=dom,
                basename=child.name,
                number=num,
                ledger_key=ledger_key,
                short_key=short_key,
                abs_path=child.resolve(),
                sha256=afs.sha256_file(child),
                header=header,
                classification=cls_res,
            )

    # Validate manual-psql-only files under `pg_only/` (CR r5 #2: full classifier + sha256-pinned exception;
    # not added to auto-apply `discovered` DAG because they are multi-statement `psql -f` scripts).
    _, pg_only_errors = discover_pg_only_migrations(repo_root, migrations_dir=migrations_dir)
    errors.extend(pg_only_errors)

    by_number: dict[tuple[str, int], list[str]] = {}
    for mf in discovered.values():
        by_number.setdefault((mf.domain, mf.number), []).append(mf.basename)
    for (dom, num), names in sorted(by_number.items()):
        if len(names) > 1:
            errors.append(f"duplicate_migration_number:{dom}/{num:04d}:{','.join(sorted(names))}")

    # Topological sort honoring canonical domain/number priority AND `after=` dependencies
    in_degree: dict[str, int] = {k: 0 for k in discovered}
    dependents: dict[str, list[str]] = {k: [] for k in discovered}
    for key, mf in discovered.items():
        for dep in mf.header.after:
            if dep == key:
                errors.append(f"{key}:self_dependency_after:{dep}")
                continue
            if dep not in discovered:
                errors.append(f"{key}:missing_after_dependency:{dep}")
                continue
            in_degree[key] += 1
            dependents[dep].append(key)

    def _prio(k: str) -> tuple[int, int, str]:
        mf = discovered[k]
        return (DOMAIN_ORDER_INDEX[mf.domain], mf.number, mf.basename)

    heap: list[tuple[tuple[int, int, str], str]] = []
    for k, deg in in_degree.items():
        if deg == 0:
            heapq.heappush(heap, (_prio(k), k))

    ordered: list[MigrationFile] = []
    while heap:
        _, cur_key = heapq.heappop(heap)
        ordered.append(discovered[cur_key])
        for nxt in dependents[cur_key]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                heapq.heappush(heap, (_prio(nxt), nxt))

    if len(ordered) != len(discovered):
        cycled = sorted(k for k, deg in in_degree.items() if deg > 0)
        errors.append(f"dependency_cycle:{','.join(cycled)}")

    return ordered, errors


# ---------------------------------------------------------------------------
# 7-Domain D1 <-> PG Pairing Check & exempt.json Validation (SPEC §3 & §9)
# ---------------------------------------------------------------------------
def load_exempt_entries(exempt_path: Path) -> tuple[dict[str, str], list[str]]:
    errors: list[str] = []
    if not exempt_path.is_file():
        return {}, [f"missing_exempt_json:{exempt_path}"]
    try:
        doc = json.loads(exempt_path.read_text(encoding="utf-8"))
    except Exception as exc:
        return {}, [f"invalid_exempt_json:{exc}"]
    if not isinstance(doc, dict):
        return {}, ["exempt_json_must_be_object"]
    if doc.get("schema_version") != EXEMPT_SCHEMA_VERSION:
        errors.append(f"exempt_json_bad_schema_version:{doc.get('schema_version')!r}")
    entries_raw = doc.get("entries")
    if not isinstance(entries_raw, dict):
        return {}, errors + ["exempt_json_entries_must_be_object"]

    clean: dict[str, str] = {}
    for k, reason in entries_raw.items():
        if not isinstance(k, str) or k.count("/") != 1:
            errors.append(f"exempt_invalid_key:{k!r}")
            continue
        dom, fname = k.split("/", 1)
        if dom not in D1_PAIRED_DOMAINS:
            errors.append(f"exempt_unknown_domain:{k}")
            continue
        if not isinstance(reason, str) or not reason.strip():
            errors.append(f"exempt_blank_reason:{k}")
            continue
        clean[k] = reason.strip()
    return clean, errors


def check_d1_pg_pairing(
    repo_root: Path,
    *,
    exempt_path: Path | None = None,
    retired_path: Path | None = None,
    migrations_dir: Path | None = None,
) -> dict[str, Any]:
    """Validate 7-domain D1 <-> PG migration pairing against `exempt.json` and `retired_domains.json`."""
    ex_path = (repo_root / "scripts" / "cloudsql" / "pg_migrations" / "exempt.json") if exempt_path is None else exempt_path
    ret_path = (repo_root / "scripts" / "d1" / "retired_domains.json") if retired_path is None else retired_path
    pg_root = (repo_root / "scripts" / "cloudsql" / "pg_migrations") if migrations_dir is None else migrations_dir

    errors: list[str] = []
    exempt_map, ex_errors = load_exempt_entries(ex_path)
    errors.extend(ex_errors)

    try:
        retired_domains = d1_migrations.load_retired_domains(ret_path)
    except Exception as exc:
        errors.append(str(exc))
        retired_domains = set()

    per_domain: dict[str, dict[str, Any]] = {}
    seen_d1_keys: set[str] = set()
    seen_pg_keys: set[str] = set()

    for dom in D1_PAIRED_DOMAINS:
        d1_dir = repo_root / "worker" / "domain-migrations" / dom
        pg_dir = pg_root / dom
        d1_files = sorted(p.name for p in d1_dir.glob("*.sql")) if d1_dir.is_dir() else []
        pg_files = sorted(p.name for p in pg_dir.glob("*.sql")) if pg_dir.is_dir() else []
        d1_set = set(d1_files)
        pg_set = set(pg_files)
        for name in d1_files:
            seen_d1_keys.add(f"{dom}/{name}")
        for name in pg_files:
            seen_pg_keys.add(f"{dom}/{name}")

        is_retired = dom in retired_domains
        missing_pg: list[str] = []
        orphan_pg: list[str] = []

        if not is_retired:
            for name in d1_files:
                key = f"{dom}/{name}"
                if name not in pg_set and key not in exempt_map:
                    missing_pg.append(key)
                    errors.append(f"d1_pg_pairing_missing_pg:{key}")
            for name in pg_files:
                key = f"{dom}/{name}"
                if name not in d1_set:
                    orphan_pg.append(key)
                    errors.append(f"d1_pg_pairing_orphan_pg:{key}")

        per_domain[dom] = {
            "retired": is_retired,
            "d1_count": len(d1_files),
            "pg_count": len(pg_files),
            "missing_pg": missing_pg,
            "orphan_pg": orphan_pg,
        }

    # Verify exempt entries refer to real D1 files (for non-retired domains) and don't contradict existing PG files
    for key in sorted(exempt_map):
        dom = key.split("/", 1)[0]
        if key in seen_pg_keys:
            errors.append(f"exempt_conflicts_with_existing_pg_migration:{key}")
        if dom not in retired_domains and key not in seen_d1_keys:
            errors.append(f"exempt_entry_missing_d1_file:{key}")

    return {
        "ok": len(errors) == 0,
        "retired_domains": sorted(retired_domains),
        "exempt_count": len(exempt_map),
        "domains": per_domain,
        "errors": errors,
    }


def _strip_pg_migrate_headers(sql_text: str) -> str:
    """Return SQL text with leading `-- pg-migrate:` header lines removed (preserving all SQL & other comments)."""
    out: list[str] = []
    in_header = True
    for raw_line in sql_text.splitlines(keepends=True):
        stripped = raw_line.strip()
        if in_header and stripped and not stripped.startswith("--"):
            in_header = False
        if in_header and HEADER_DIRECTIVE_RE.match(stripped):
            continue
        out.append(raw_line)
    return "".join(out)


def _body_sha256_without_headers(sql_text: str) -> str:
    return hashlib.sha256(_strip_pg_migrate_headers(sql_text).encode("utf-8")).hexdigest()


def _is_header_only_annotation_change(repo_root: Path, base_ref: str, repo_rel: str, head_path: Path) -> bool:
    """True iff `repo_rel` already existed on `base_ref` AND its SQL body (excluding `-- pg-migrate:` headers)
    has the exact same SHA-256 on `base_ref` and in the working tree."""
    if not head_path.is_file():
        return False
    proc = subprocess.run(
        ["git", "-C", str(repo_root), "show", f"{base_ref}:{repo_rel}"],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if proc.returncode != 0:
        return False
    base_body_sha = _body_sha256_without_headers(proc.stdout)
    head_body_sha = _body_sha256_without_headers(head_path.read_text(encoding="utf-8"))
    return base_body_sha == head_body_sha


def check_pr_no_mixed_kinds(
    ordered_migrations: Sequence[MigrationFile],
    changed_paths: Sequence[str],
    *,
    repo_root: Path | None = None,
    base_ref: str | None = None,
    migrations_dir: Path | None = None,
) -> list[str]:
    """SPEC §7: A single PR MUST NOT mix additive and destructive PG migration files.

    Header-only annotation updates on files that already exist on `base_ref` with identical
    header-stripped SQL body SHA-256 are NOT counted as mixed SQL changes; any real SQL edit
    or newly added migration file is strictly checked.
    """
    by_repo_rel: dict[str, tuple[str, str, Path]] = {
        f"scripts/cloudsql/{mf.ledger_key}": (mf.classification.kind, mf.short_key, mf.abs_path)
        for mf in ordered_migrations
    }
    by_ledger_key = {mf.ledger_key: (mf.classification.kind, mf.short_key, mf.abs_path) for mf in ordered_migrations}
    by_short_key = {mf.short_key: (mf.classification.kind, mf.short_key, mf.abs_path) for mf in ordered_migrations}

    # Also include validated `pg_only/` files so a destructive `pg_only/` file cannot mix with additive PRs
    base_dir = (
        (repo_root / "scripts" / "cloudsql" / "pg_migrations")
        if (migrations_dir is None and repo_root is not None)
        else migrations_dir
    )
    if base_dir is not None and (base_dir / MANUAL_PG_ONLY_DIR).is_dir():
        for child in sorted((base_dir / MANUAL_PG_ONLY_DIR).glob("*.sql")):
            short_key = f"{MANUAL_PG_ONLY_DIR}/{child.name}"
            hdr, h_errs = parse_migration_header(child.read_text(encoding="utf-8"), context_name=short_key)
            if hdr is not None and not h_errs:
                entry = (hdr.kind, short_key, child.resolve())
                by_repo_rel[f"scripts/cloudsql/pg_migrations/{short_key}"] = entry
                by_ledger_key[f"pg_migrations/{short_key}"] = entry
                by_short_key[short_key] = entry

    kinds_seen: dict[str, list[str]] = {"additive": [], "destructive": []}
    for raw in changed_paths:
        norm = raw.strip().replace("\\", "/")
        found = by_repo_rel.get(norm) or by_ledger_key.get(norm) or by_short_key.get(norm)
        if found is None:
            continue
        kind, short_key, abs_path = found
        if repo_root is not None and base_ref:
            repo_rel = f"scripts/cloudsql/pg_migrations/{short_key}"
            if _is_header_only_annotation_change(repo_root, base_ref, repo_rel, abs_path):
                continue
        kinds_seen[kind].append(short_key)

    if kinds_seen["additive"] and kinds_seen["destructive"]:
        return [
            "mixed_additive_and_destructive_pr:"
            f"additive={sorted(kinds_seen['additive'])}:destructive={sorted(kinds_seen['destructive'])}"
        ]
    return []


def cmd_check_ci(
    *,
    repo_root: Path,
    changed_files: Sequence[str] | None = None,
    base_ref: str | None = None,
    exempt_path: Path | None = None,
    retired_path: Path | None = None,
    migrations_dir: Path | None = None,
) -> dict[str, Any]:
    """Run all offline CI static checks (headers, classifier, DAG, mixed-PR, 7-domain pairing)."""
    ordered, mig_errors = discover_migrations(repo_root, migrations_dir=migrations_dir)
    pairing = check_d1_pg_pairing(
        repo_root,
        exempt_path=exempt_path,
        retired_path=retired_path,
        migrations_dir=migrations_dir,
    )

    pr_files: list[str] = list(changed_files or [])
    if not pr_files and base_ref:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "diff", "--name-only", f"{base_ref}...HEAD"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if proc.returncode != 0:
            # An unknown base ref must not silently skip the mixed-kind rule.
            mig_errors = [*mig_errors, f"base_ref_diff_failed:{base_ref}"]
        pr_files = [ln.strip() for ln in proc.stdout.splitlines() if ln.strip()]

    mix_errors = (
        check_pr_no_mixed_kinds(
            ordered,
            pr_files,
            repo_root=repo_root,
            base_ref=base_ref,
            migrations_dir=migrations_dir,
        )
        if pr_files
        else []
    )
    all_errors = [*mig_errors, *pairing["errors"], *mix_errors]
    return {
        "command": "check-ci",
        "status": "CHECK_CI_OK" if not all_errors else "CHECK_CI_FAIL",
        "migrations_checked": len(ordered),
        "apply_order": [
            {
                "filename": mf.ledger_key,
                "domain": mf.domain,
                "kind": mf.header.kind,
                "tx": mf.header.tx,
                "after": list(mf.header.after),
                "sha256": mf.sha256,
            }
            for mf in ordered
        ],
        "pairing": pairing,
        "mixed_pr_errors": mix_errors,
        "errors": all_errors,
    }


# ---------------------------------------------------------------------------
# Connection & Session Advisory Lock Helpers (SPEC §6 & §8)
# ---------------------------------------------------------------------------
def _open_conn_fail_closed(
    pg_spec: fpc.PgConnSpec,
    *,
    autocommit: bool,
    slot_wait_sec: float = DEFAULT_ADVISORY_WAIT_SEC,
    slot_poll_sec: float = 5.0,
) -> Any:
    """Open a connection. The CD login has CONNECTION LIMIT 2, but one merge can start 3 runs (push + 2 deploy
    callers), so "too many connections" is a runner to wait for, like the advisory lock; other errors stop."""
    deadline = time.monotonic() + max(0.0, slot_wait_sec)
    while True:
        try:
            return pg_spec.open_connection(autocommit=autocommit)
        except Exception as exc:
            full = getattr(exc, "sqlstate", None) == "53300" or "too many connections for role" in str(exc)
            if full and time.monotonic() < deadline:
                time.sleep(slot_poll_sec)
                continue
            safe = fpc.format_safe_pg_error(exc, dsn=pg_spec.dsn, secrets=pg_spec.secrets)
            raise PgMigrateError(
                "pg_unreachable",
                f"pg_unreachable: unable to connect to PostgreSQL ({safe})",
                exit_code=EXIT_ERROR,
            ) from None


def _acquire_advisory_lock(
    conn: Any,
    *,
    lock_key: int = PG_MIGRATE_ADVISORY_LOCK_KEY,
    wait_sec: float = DEFAULT_ADVISORY_WAIT_SEC,
    poll_sec: float = DEFAULT_ADVISORY_POLL_SEC,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> None:
    """Acquire session-level advisory lock, waiting up to `wait_sec` before failing `pg_migrate_busy`."""
    deadline = time.monotonic() + max(0.0, float(wait_sec))
    while True:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (lock_key,))
            row = cur.fetchone()
            if row and bool(row[0]):
                return
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            raise PgMigrateError(
                "pg_migrate_busy",
                f"pg_migrate_busy: another pg_migrate runner holds advisory lock after {wait_sec:.1f}s wait",
                exit_code=EXIT_ERROR,
            )
        sleep_fn(min(max(0.05, float(poll_sec)), remaining))


def _release_advisory_lock(conn: Any, *, lock_key: int = PG_MIGRATE_ADVISORY_LOCK_KEY) -> None:
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
    except Exception:
        pass


def _apply_session_role(conn: Any, set_role: str | None) -> None:
    if not set_role:
        return
    q_role = afs.q_ident(set_role)
    with conn.cursor() as cur:
        cur.execute(f"SET ROLE {q_role}")


def _query_index_status(cur: Any, schema: str, index_name: str) -> dict[str, Any]:
    cur.execute(
        """
        SELECT i.indisvalid, i.indisready
          FROM pg_index i
          JOIN pg_class c ON c.oid = i.indexrelid
          JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = %s AND c.relname = %s
        """,
        (schema, index_name),
    )
    row = cur.fetchone()
    if row is None:
        return {"exists": False, "indisvalid": False, "indisready": False}
    return {"exists": True, "indisvalid": bool(row[0]), "indisready": bool(row[1])}


def _maybe_drop_invalid_index_for_retry(
    cur: Any,
    schema: str,
    index_name: str,
) -> str:
    """SPEC §6 safety invariant: ONLY drop a same-name index when `indisvalid = false`.

    NEVER drops a valid index (`indisvalid = true`)!
    Returns one of: 'absent', 'dropped_invalid', 'valid_exists_refused'.
    """
    info = _query_index_status(cur, schema, index_name)
    if not info["exists"]:
        return "absent"
    if info["indisvalid"]:
        return "valid_exists_refused"
    q_schema = afs.q_ident(schema)
    q_idx = afs.q_ident(index_name)
    cur.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {q_schema}.{q_idx}")
    after = _query_index_status(cur, schema, index_name)
    if after["exists"]:
        raise PgMigrateError(
            "invalid_index_drop_failed",
            f"Failed to drop invalid index {schema}.{index_name} prior to retry",
            exit_code=EXIT_ERROR,
        )
    return "dropped_invalid"


def verify_owner_and_runtime_privileges(
    cur: Any,
    *,
    expected_owner: str = "sv_owner",
    schemas: Sequence[str] = MIGRATION_DOMAINS + (afs.LEDGER_SCHEMA,),
) -> tuple[dict[str, Any], list[str]]:
    """SPEC §4 post-apply readback: verify table ownership and runtime roles lack CREATE/TRUNCATE."""
    failures: list[str] = []
    checked_schemas: list[str] = []
    non_owner_tables: list[str] = []
    runtime_violations: list[str] = []

    for sch in schemas:
        cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (sch,))
        if cur.fetchone() is None:
            continue
        checked_schemas.append(sch)
        cur.execute(
            """
            SELECT c.relname, pg_get_userbyid(c.relowner)
              FROM pg_class c
              JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = %s AND c.relkind IN ('r', 'p')
             ORDER BY c.relname
            """,
            (sch,),
        )
        for tbl_name, owner in cur.fetchall():
            if str(owner) != expected_owner:
                non_owner_tables.append(f"{sch}.{tbl_name}:owner={owner}")
                failures.append(f"table_owner_mismatch:{sch}.{tbl_name}:owner={owner}:expected={expected_owner}")

        for rrole in RUNTIME_ROLES:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (rrole,))
            if cur.fetchone() is None:
                continue
            cur.execute("SELECT has_schema_privilege(%s, %s, 'CREATE')", (rrole, sch))
            if bool((cur.fetchone() or [False])[0]):
                runtime_violations.append(f"{rrole}:CREATE:{sch}")
                failures.append(f"runtime_role_schema_create:{rrole}:{sch}")
            cur.execute(
                """
                SELECT c.relname
                  FROM pg_class c
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = %s
                   AND c.relkind IN ('r', 'p')
                   AND has_table_privilege(%s, c.oid, 'TRUNCATE')
                 ORDER BY c.relname
                """,
                (sch, rrole),
            )
            for (bad_tbl,) in cur.fetchall():
                runtime_violations.append(f"{rrole}:TRUNCATE:{sch}.{bad_tbl}")
                failures.append(f"runtime_role_table_truncate:{rrole}:{sch}.{bad_tbl}")

    return (
        {
            "expected_owner": expected_owner,
            "checked_schemas": checked_schemas,
            "non_owner_tables": non_owner_tables,
            "runtime_violations": runtime_violations,
        },
        failures,
    )


# ---------------------------------------------------------------------------
# Plan Evaluation (Shared by `plan` & `apply`)
# ---------------------------------------------------------------------------
def _evaluate_plan(
    ordered: Sequence[MigrationFile],
    ledger: dict[str, dict[str, Any]],
    *,
    manual_files: Sequence[MigrationFile] = (),
) -> tuple[list[dict[str, Any]], list[str]]:
    """Evaluate every migration file against `sv_mirror.applied_sql_v1` rows."""
    disk_keys = {mf.ledger_key for mf in ordered} | {mf.ledger_key for mf in manual_files}
    blockers: list[str] = []

    # Check for pg_migrations/* rows in ledger that no longer exist on disk in main
    for fname in sorted(ledger):
        if fname.startswith("pg_migrations/") and fname not in disk_keys:
            blockers.append(f"ledger_file_missing_from_repo:{fname}")

    entries: list[dict[str, Any]] = []
    for mf in ordered:
        must_run_after_baseline = mf.domain not in D1_PAIRED_DOMAINS or mf.header.baseline_run
        prev = ledger.get(mf.ledger_key)
        if prev is None:
            entries.append(
                {
                    "filename": mf.ledger_key,
                    "domain": mf.domain,
                    "kind": mf.header.kind,
                    "tx": mf.header.tx,
                    "sha256": mf.sha256,
                    "ledger_status": None,
                    "must_run_after_baseline": must_run_after_baseline,
                    "plan_action": "pending_destructive" if mf.header.kind == "destructive" else "pending_apply",
                }
            )
            continue

        prev_status = str(prev.get("status") or "applied")
        prev_sha = str(prev.get("sha256") or "")
        sha_same = afs.ledger_sha_matches(mf.ledger_key, prev_sha, mf.sha256)

        if prev_status in ("applied", "baseline"):
            if not sha_same:
                blockers.append(f"sha_mismatch_applied:{mf.ledger_key}")
                action = "blocked_sha_mismatch"
            else:
                action = "up_to_date"
        elif prev_status == "failed":
            if sha_same:
                action = "blocked_failed_same_sha"
            else:
                # SA Decision #1 (2026-12-27): failed file with changed sha -> failed_retry (non-blocking)!
                action = "failed_retry"
        elif prev_status == "running":
            action = "blocked_prior_running"
        else:
            blockers.append(f"unknown_ledger_status:{mf.ledger_key}:{prev_status}")
            action = "blocked_unknown_status"

        entries.append(
            {
                "filename": mf.ledger_key,
                "domain": mf.domain,
                "kind": mf.header.kind,
                "tx": mf.header.tx,
                "sha256": mf.sha256,
                "recorded_sha256": prev_sha,
                "sha_changed": not sha_same,
                "ledger_status": prev_status,
                "error_code": prev.get("error_code"),
                "must_run_after_baseline": must_run_after_baseline,
                "plan_action": action,
            }
        )
    return entries, blockers


def _evaluate_manual_pg_only(
    manual_files: Sequence[MigrationFile],
    ledger: dict[str, dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[str]]:
    """Evaluate manual `pg_only/` migrations against `sv_mirror.applied_sql_v1` (CR r5 #3)."""
    entries: list[dict[str, Any]] = []
    blockers: list[str] = []
    for mf in manual_files:
        prev = ledger.get(mf.ledger_key)
        if prev is None:
            entries.append(
                {
                    "filename": mf.ledger_key,
                    "short_key": mf.short_key,
                    "domain": mf.domain,
                    "kind": mf.header.kind,
                    "runner": mf.header.runner,
                    "sha256": mf.sha256,
                    "ledger_status": None,
                    "completed": False,
                    "plan_action": "manual_pending",
                }
            )
            continue
        prev_status = str(prev.get("status") or "applied")
        prev_sha = str(prev.get("sha256") or "")
        sha_same = afs.ledger_sha_matches(mf.ledger_key, prev_sha, mf.sha256)
        if prev_status in ("applied", "baseline"):
            if not sha_same:
                blockers.append(f"sha_mismatch_applied:{mf.ledger_key}")
                action = "blocked_sha_mismatch"
                completed = False
            else:
                action = "manual_applied"
                completed = True
        elif prev_status in ("failed", "running"):
            action = f"manual_{prev_status}"
            completed = False
        else:
            blockers.append(f"unknown_ledger_status:{mf.ledger_key}:{prev_status}")
            action = "blocked_unknown_status"
            completed = False
        entries.append(
            {
                "filename": mf.ledger_key,
                "short_key": mf.short_key,
                "domain": mf.domain,
                "kind": mf.header.kind,
                "runner": mf.header.runner,
                "sha256": mf.sha256,
                "recorded_sha256": prev_sha,
                "sha_changed": not sha_same,
                "ledger_status": prev_status,
                "completed": completed,
                "plan_action": action,
            }
        )
    return entries, blockers


# ---------------------------------------------------------------------------
# Subcommand: `plan` (Read-Only, SPEC §5 #4 & SA Decision #1)
# ---------------------------------------------------------------------------
def cmd_plan(
    pg_spec: fpc.PgConnSpec,
    *,
    repo_root: Path,
    migrations_dir: Path | None = None,
    set_role: str | None = None,
) -> dict[str, Any]:
    ordered, static_errors = discover_migrations(repo_root, migrations_dir=migrations_dir)
    if static_errors:
        raise PgMigrateError(
            "static_check_failed",
            f"Static migration validation failed: {'; '.join(static_errors)}",
            exit_code=EXIT_REFUSED,
        )
    manual_files, _ = discover_pg_only_migrations(repo_root, migrations_dir=migrations_dir)

    conn = _open_conn_fail_closed(pg_spec, autocommit=False)
    try:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            _apply_session_role(conn, set_role)
            ledger = afs.fetch_ledger(cur)
        conn.rollback()
    finally:
        try:
            conn.close()
        except Exception:
            pass

    entries, blockers = _evaluate_plan(ordered, ledger, manual_files=manual_files)
    manual_entries, manual_blockers = _evaluate_manual_pg_only(manual_files, ledger)
    blockers.extend(manual_blockers)
    for e in entries:
        if e["plan_action"] in ("blocked_failed_same_sha", "blocked_prior_running"):
            blockers.append(f"prior_unfinished_migration:{e['filename']}:status={e['ledger_status']}")

    failed_retry = [e["filename"] for e in entries if e["plan_action"] == "failed_retry"]
    pending_additive = [
        e["filename"]
        for e in entries
        if e["plan_action"] in ("pending_apply", "failed_retry") and e["kind"] == "additive"
    ]
    pending_destructive = [
        e["filename"]
        for e in entries
        if e["plan_action"] in ("pending_destructive", "failed_retry") and e["kind"] == "destructive"
    ]
    must_run = [
        e["filename"]
        for e in entries
        if e["plan_action"] != "up_to_date" and e.get("must_run_after_baseline")
    ]
    manual_pending = [e["filename"] for e in manual_entries if not e["completed"]]

    return {
        "command": "plan",
        "status": "PLAN_OK" if not blockers else "PLAN_BLOCKED",
        "ledger_table": f"{afs.LEDGER_SCHEMA}.{afs.LEDGER_TABLE}",
        "total_files": len(entries),
        "pending_additive": pending_additive,
        "pending_destructive": pending_destructive,
        "failed_retry": failed_retry,
        "must_run": must_run,
        "manual_pg_only": manual_entries,
        "manual_pg_only_pending": manual_pending,
        "blockers": blockers,
        "files": entries,
    }


# ---------------------------------------------------------------------------
# Subcommand: `apply` (Additive Migrations, SPEC §5 & §6)
# ---------------------------------------------------------------------------
def _execute_tx_on_file(
    conn: Any,
    mf: MigrationFile,
    *,
    pg_spec: fpc.PgConnSpec,
    git_sha: str | None,
    run_id: str | None,
    lock_timeout_ms: int,
    statement_timeout_ms: int,
    idle_tx_timeout_ms: int,
    max_lock_attempts: int,
    lock_retry_backoff_sec: float,
    export_receipt_json: str | None = None,
    expected_row_counts: dict[str, int] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Execute one `tx=on` migration in a single transaction with lock_timeout retry.

    `expected_row_counts` (DROP TABLE): lock each table and count again in the same transaction, so rows
    written after the export receipt was checked are never dropped."""
    sql_text = mf.abs_path.read_text(encoding="utf-8")
    t0 = time.monotonic()
    started_iso = afs.utc_now_iso()
    attempts = 0
    conn.autocommit = False

    while attempts < max(1, max_lock_attempts):
        attempts += 1
        try:
            with conn.cursor() as cur:
                cur.execute(f"SET LOCAL lock_timeout = '{int(lock_timeout_ms)}ms'")
                cur.execute(f"SET LOCAL statement_timeout = '{int(statement_timeout_ms)}ms'")
                cur.execute(f"SET LOCAL idle_in_transaction_session_timeout = '{int(idle_tx_timeout_ms)}ms'")
                for qt, expected in sorted((expected_row_counts or {}).items()):
                    sch, tbl = qt.split(".", 1)
                    cur.execute(f"LOCK TABLE {afs.q_ident(sch)}.{afs.q_ident(tbl)} IN ACCESS EXCLUSIVE MODE")
                    now_rows = _query_table_stats(cur, [qt])[0]["row_count"]
                    if now_rows != expected:
                        raise PgMigrateError(
                            "destructive_row_count_changed",
                            f"REFUSED: {qt} has {now_rows} rows now, {expected} when the export was checked; export again",
                            exit_code=EXIT_REFUSED,
                        )
                if expected_row_counts:
                    verify_db_functions_and_triggers_not_using_dropped_tables(
                        cur,
                        dropped_tables=sorted(expected_row_counts.keys()),
                    )
                cur.execute(sql_text)
                finished_iso = afs.utc_now_iso()
                afs.upsert_ledger_row(
                    cur,
                    filename=mf.ledger_key,
                    sha256=mf.sha256,
                    applied_at=finished_iso,
                    status="applied",
                    kind=mf.header.kind,
                    git_sha=git_sha,
                    run_id=run_id,
                    started_at=started_iso,
                    finished_at=finished_iso,
                    error_code=None,
                    export_receipt_json=export_receipt_json,
                )
            conn.commit()
            return {
                "filename": mf.ledger_key,
                "kind": mf.header.kind,
                "tx": mf.header.tx,
                "sha256": mf.sha256,
                "status": "applied",
                "attempts": attempts,
                "elapsed_sec": round(time.monotonic() - t0, 3),
                **({"export_receipt_recorded": True} if export_receipt_json else {}),
            }
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            if isinstance(exc, PgMigrateError):
                raise
            sqlstate = getattr(exc, "sqlstate", None)
            if sqlstate == "55P03":
                if attempts < max_lock_attempts:
                    sleep_fn(max(0.0, float(lock_retry_backoff_sec)))
                    continue
                raise PgMigrateError(
                    "lock_timeout_55P03",
                    f"lock_timeout_55P03: {mf.ledger_key} failed after {attempts} attempts (0 partial changes left)",
                    exit_code=EXIT_ERROR,
                ) from None

            # Non-lock SQL error: rollback already restored DDL cleanly; record `failed` in ledger for audit & SHA-change fix!
            err_code = f"pg_{sqlstate}" if sqlstate else type(exc).__name__
            safe_err = fpc.format_safe_pg_error(exc, dsn=pg_spec.dsn, secrets=pg_spec.secrets)
            try:
                finished_iso = afs.utc_now_iso()
                with conn.cursor() as cur:
                    afs.upsert_ledger_row(
                        cur,
                        filename=mf.ledger_key,
                        sha256=mf.sha256,
                        applied_at=finished_iso,
                        status="failed",
                        kind=mf.header.kind,
                        git_sha=git_sha,
                        run_id=run_id,
                        started_at=started_iso,
                        finished_at=finished_iso,
                        error_code=err_code,
                    )
                conn.commit()
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise PgMigrateError(
                err_code,
                f"Migration failed on {mf.ledger_key} ({safe_err})",
                exit_code=EXIT_ERROR,
            ) from None

    raise AssertionError("unreachable")


def _execute_tx_off_file(
    conn: Any,
    mf: MigrationFile,
    *,
    pg_spec: fpc.PgConnSpec,
    prior_status: str | None,
    prior_sha: str | None = None,
    git_sha: str | None,
    run_id: str | None,
    statement_timeout_ms: int,
    lock_timeout_ms: int,
) -> dict[str, Any]:
    """Execute one `tx=off` single-statement CONCURRENTLY migration with invalid-index recovery."""
    if mf.classification.tx_off_target is None:
        raise PgMigrateError(
            "tx_off_disallowed_statement",
            f"REFUSED: {mf.ledger_key} has invalid tx=off statement",
            exit_code=EXIT_REFUSED,
        )
    op_type, target_schema, target_obj = mf.classification.tx_off_target
    if op_type not in ("create_index_concurrently", "drop_index_concurrently"):
        raise PgMigrateError(
            "reindex_concurrently_disabled" if "reindex" in op_type else "tx_off_disallowed_statement",
            f"REFUSED: tx=off operation {op_type!r} is disabled (run manually via M1-c if needed)",
            exit_code=EXIT_REFUSED,
        )
    sql_text = mf.abs_path.read_text(encoding="utf-8")
    t0 = time.monotonic()
    started_iso = afs.utc_now_iso()
    conn.autocommit = True

    try:
        with conn.cursor() as cur:
            cur.execute(f"SET statement_timeout = '{int(statement_timeout_ms)}ms'")
            cur.execute(f"SET lock_timeout = '{int(lock_timeout_ms)}ms'")

            # Pre-execution index check for CREATE INDEX CONCURRENTLY (SPEC §6)
            if op_type == "drop_index_concurrently" and prior_status == "running" and prior_sha == mf.sha256:
                if not _query_index_status(cur, target_schema, target_obj)["exists"]:
                    # Runner died AFTER the drop finished, BEFORE marking applied: a rerun would fail with 42704.
                    finished_iso = afs.utc_now_iso()
                    afs.upsert_ledger_row(
                        cur,
                        filename=mf.ledger_key,
                        sha256=mf.sha256,
                        applied_at=finished_iso,
                        status="applied",
                        kind=mf.header.kind,
                        git_sha=git_sha,
                        run_id=run_id,
                        started_at=started_iso,
                        finished_at=finished_iso,
                        error_code=None,
                    )
                    return {
                        "filename": mf.ledger_key,
                        "kind": mf.header.kind,
                        "tx": mf.header.tx,
                        "sha256": mf.sha256,
                        "status": "applied",
                        "recovered_dropped_index": True,
                        "elapsed_sec": round(time.monotonic() - t0, 3),
                    }
            if op_type == "create_index_concurrently":
                if prior_status not in ("running", "failed"):
                    # Without a prior attempt of ours, an invalid index may be someone else's build in progress.
                    seen = _query_index_status(cur, target_schema, target_obj)
                    if seen["exists"] and not seen["indisvalid"]:
                        raise PgMigrateError(
                            "foreign_invalid_index_exists",
                            f"REFUSED: invalid index {target_schema}.{target_obj} exists but no prior run of {mf.ledger_key} is recorded",
                            exit_code=EXIT_REFUSED,
                        )
                drop_outcome = _maybe_drop_invalid_index_for_retry(cur, target_schema, target_obj)
                if drop_outcome == "valid_exists_refused":
                    if prior_status == "running" and prior_sha == mf.sha256:
                        # Runner died AFTER PG finished building a valid index, BEFORE marking applied!
                        finished_iso = afs.utc_now_iso()
                        afs.upsert_ledger_row(
                            cur,
                            filename=mf.ledger_key,
                            sha256=mf.sha256,
                            applied_at=finished_iso,
                            status="applied",
                            kind=mf.header.kind,
                            git_sha=git_sha,
                            run_id=run_id,
                            started_at=started_iso,
                            finished_at=finished_iso,
                            error_code=None,
                        )
                        return {
                            "filename": mf.ledger_key,
                            "kind": mf.header.kind,
                            "tx": mf.header.tx,
                            "sha256": mf.sha256,
                            "status": "applied",
                            "recovered_valid_index": True,
                            "elapsed_sec": round(time.monotonic() - t0, 3),
                        }
                    # NEVER drop an existing valid index!
                    raise PgMigrateError(
                        "valid_index_already_exists_refused_drop",
                        f"REFUSED: valid index {target_schema}.{target_obj} already exists (indisvalid=true); will NEVER drop a valid index",
                        exit_code=EXIT_REFUSED,
                    )

            # 1. Record status='running' & commit immediately (autocommit=True)
            afs.upsert_ledger_row(
                cur,
                filename=mf.ledger_key,
                sha256=mf.sha256,
                applied_at=started_iso,
                status="running",
                kind=mf.header.kind,
                git_sha=git_sha,
                run_id=run_id,
                started_at=started_iso,
                finished_at=None,
                error_code=None,
            )

            # 2. Run CONCURRENTLY statement outside any transaction block
            try:
                cur.execute(sql_text)
            except Exception as exc:
                sqlstate = getattr(exc, "sqlstate", None)
                err_code = f"pg_{sqlstate}" if sqlstate else type(exc).__name__
                safe_err = fpc.format_safe_pg_error(exc, dsn=pg_spec.dsn, secrets=pg_spec.secrets)
                finished_iso = afs.utc_now_iso()
                afs.upsert_ledger_row(
                    cur,
                    filename=mf.ledger_key,
                    sha256=mf.sha256,
                    applied_at=finished_iso,
                    status="failed",
                    kind=mf.header.kind,
                    git_sha=git_sha,
                    run_id=run_id,
                    started_at=started_iso,
                    finished_at=finished_iso,
                    error_code=err_code,
                )
                raise PgMigrateError(
                    err_code,
                    f"tx=off migration failed on {mf.ledger_key} ({safe_err})",
                    exit_code=EXIT_ERROR,
                ) from None

            # 3. Verify pg_index.indisvalid before marking applied
            if op_type == "create_index_concurrently":
                idx_info = _query_index_status(cur, target_schema, target_obj)
                if not idx_info["exists"] or not idx_info["indisvalid"]:
                    finished_iso = afs.utc_now_iso()
                    afs.upsert_ledger_row(
                        cur,
                        filename=mf.ledger_key,
                        sha256=mf.sha256,
                        applied_at=finished_iso,
                        status="failed",
                        kind=mf.header.kind,
                        git_sha=git_sha,
                        run_id=run_id,
                        started_at=started_iso,
                        finished_at=finished_iso,
                        error_code="index_invalid_after_concurrent_op",
                    )
                    raise PgMigrateError(
                        "index_invalid_after_concurrent_op",
                        f"Index {target_schema}.{target_obj} is missing or invalid after {op_type}",
                        exit_code=EXIT_ERROR,
                    )
            elif op_type == "drop_index_concurrently":
                idx_info = _query_index_status(cur, target_schema, target_obj)
                if idx_info["exists"]:
                    finished_iso = afs.utc_now_iso()
                    afs.upsert_ledger_row(
                        cur,
                        filename=mf.ledger_key,
                        sha256=mf.sha256,
                        applied_at=finished_iso,
                        status="failed",
                        kind=mf.header.kind,
                        git_sha=git_sha,
                        run_id=run_id,
                        started_at=started_iso,
                        finished_at=finished_iso,
                        error_code="index_still_exists_after_drop",
                    )
                    raise PgMigrateError(
                        "index_still_exists_after_drop",
                        f"Index {target_schema}.{target_obj} still exists after DROP INDEX CONCURRENTLY",
                        exit_code=EXIT_ERROR,
                    )

            # 4. Mark applied
            finished_iso = afs.utc_now_iso()
            afs.upsert_ledger_row(
                cur,
                filename=mf.ledger_key,
                sha256=mf.sha256,
                applied_at=finished_iso,
                status="applied",
                kind=mf.header.kind,
                git_sha=git_sha,
                run_id=run_id,
                started_at=started_iso,
                finished_at=finished_iso,
                error_code=None,
            )
            return {
                "filename": mf.ledger_key,
                "kind": mf.header.kind,
                "tx": mf.header.tx,
                "sha256": mf.sha256,
                "status": "applied",
                "elapsed_sec": round(time.monotonic() - t0, 3),
            }
    finally:
        try:
            with conn.cursor() as cur:
                cur.execute("RESET statement_timeout")
                cur.execute("RESET lock_timeout")
        except Exception:
            pass


def _require_no_running_sha_changed(entries: Sequence[dict[str, Any]]) -> None:
    """SPEC §7.1 #2: if any migration is `running` with a changed file SHA, `apply` must refuse directly."""
    bad = [e["filename"] for e in entries if e.get("plan_action") == "blocked_prior_running" and e.get("sha_changed")]
    if bad:
        raise PgMigrateError(
            "prior_running_sha_changed",
            f"REFUSED: migration(s) {bad} are still marked status='running' with a changed SHA-256; inspect DB before editing or rerunning",
            exit_code=EXIT_REFUSED,
        )


def cmd_apply(
    pg_spec: fpc.PgConnSpec,
    *,
    repo_root: Path,
    migrations_dir: Path | None = None,
    git_sha: str | None = None,
    run_id: str | None = None,
    set_role: str | None = None,
    verify_owner: str | None = None,
    allow_outside_window: bool = False,
    now_utc: dt.datetime | None = None,
    advisory_wait_sec: float = DEFAULT_ADVISORY_WAIT_SEC,
    advisory_poll_sec: float = DEFAULT_ADVISORY_POLL_SEC,
    lock_timeout_ms: int = DEFAULT_TX_ON_LOCK_TIMEOUT_MS,
    statement_timeout_ms: int = DEFAULT_TX_ON_STATEMENT_TIMEOUT_MS,
    idle_tx_timeout_ms: int = DEFAULT_TX_ON_IDLE_TX_TIMEOUT_MS,
    max_lock_attempts: int = DEFAULT_LOCK_MAX_ATTEMPTS,
    lock_retry_backoff_sec: float = DEFAULT_LOCK_RETRY_BACKOFF_SEC,
    tx_off_statement_timeout_ms: int = DEFAULT_TX_OFF_STATEMENT_TIMEOUT_MS,
    tx_off_lock_timeout_ms: int = DEFAULT_TX_OFF_LOCK_TIMEOUT_MS,
    recover_failed: bool = False,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Apply pending additive migrations safely under session advisory lock & window guard."""
    win_info = _require_window(now_utc, allow_outside_window)
    _require_real_target_guards(
        pg_spec, repo_root=repo_root, git_sha=git_sha, overrides={"migrations_dir": migrations_dir}
    )

    ordered, static_errors = discover_migrations(repo_root, migrations_dir=migrations_dir)
    if static_errors:
        raise PgMigrateError(
            "static_check_failed",
            f"Static migration validation failed: {'; '.join(static_errors)}",
            exit_code=EXIT_REFUSED,
        )
    manual_files, _ = discover_pg_only_migrations(repo_root, migrations_dir=migrations_dir)

    conn = _open_conn_fail_closed(pg_spec, autocommit=True)
    lock_acquired = False
    applied_results: list[dict[str, Any]] = []
    skipped_files: list[str] = []
    destructive_pending: list[str] = []

    try:
        _apply_session_role(conn, set_role)
        _acquire_advisory_lock(
            conn,
            wait_sec=advisory_wait_sec,
            poll_sec=advisory_poll_sec,
            sleep_fn=sleep_fn,
        )
        lock_acquired = True

        with conn.cursor() as cur:
            afs.ensure_ledger_table(cur)
            ledger = afs.fetch_ledger(cur)

        entries, hard_blockers = _evaluate_plan(ordered, ledger, manual_files=manual_files)
        _, manual_hard_blockers = _evaluate_manual_pg_only(manual_files, ledger)
        hard_blockers.extend(manual_hard_blockers)
        if hard_blockers:
            raise PgMigrateError(
                "plan_blocked",
                f"REFUSED: plan blocked by integrity violation(s): {'; '.join(hard_blockers)}",
                exit_code=EXIT_REFUSED,
            )
        _require_no_running_sha_changed(entries)

        by_key = {mf.ledger_key: mf for mf in ordered}
        unapplied_destructive_short: set[str] = set()

        for e in entries:
            mf = by_key[e["filename"]]
            action = e["plan_action"]
            prior_status = e["ledger_status"]

            if action == "up_to_date":
                skipped_files.append(mf.ledger_key)
                continue

            if mf.header.kind == "destructive":
                destructive_pending.append(mf.ledger_key)
                unapplied_destructive_short.add(mf.short_key)
                continue

            # Additive file cannot run if it explicitly depends on an unapplied destructive file
            blocked_deps = [d for d in mf.header.after if d in unapplied_destructive_short]
            if blocked_deps:
                raise PgMigrateError(
                    "additive_depends_on_unapplied_destructive",
                    f"REFUSED: additive {mf.ledger_key} depends on unapplied destructive migration(s): {blocked_deps}",
                    exit_code=EXIT_REFUSED,
                )

            # Check prior running/failed rules
            if action == "blocked_failed_same_sha":
                # tx=off failed allows automatic invalid-index recovery; tx=on with unchanged sha requires --recover or a new sha!
                if mf.header.tx != "off" and not recover_failed:
                    raise PgMigrateError(
                        "prior_failed_same_sha",
                        f"REFUSED: {mf.ledger_key} previously failed with the same SHA-256; push a fix PR (new SHA) or pass --recover",
                        exit_code=EXIT_REFUSED,
                    )
            elif action == "blocked_prior_running":
                # tx=off left running recovers via indisvalid inspection; tx=on left running is abnormal and requires --recover
                if mf.header.tx != "off" and not recover_failed:
                    raise PgMigrateError(
                        "prior_running_tx_on",
                        f"REFUSED: {mf.ledger_key} is still marked status='running' in ledger",
                        exit_code=EXIT_REFUSED,
                    )

            if prior_status in ("failed", "running") and e.get("sha_changed"):
                # The edited file may no longer name the index its earlier attempt left invalid. Recording `applied`
                # here would hide it: the next plan has nothing pending.
                tgt = mf.classification.tx_off_target
                own = f"{tgt[1]}.{tgt[2]}" if tgt and tgt[0] == "create_index_concurrently" else None
                conn.autocommit = True
                with conn.cursor() as cur:
                    leftover = [ix for ix in afs.query_invalid_indexes(cur) if ix != own]
                if leftover:
                    raise PgMigrateError(
                        "leftover_invalid_index",
                        f"REFUSED: {mf.ledger_key} is a retry but invalid index(es) {leftover} remain; drop them first",
                        exit_code=EXIT_REFUSED,
                    )

            # The lock wait (10 min) and earlier files can push us past 21:30, so check again before each file.
            _require_window(now_utc, allow_outside_window)
            if mf.header.tx == "on":
                res = _execute_tx_on_file(
                    conn,
                    mf,
                    pg_spec=pg_spec,
                    git_sha=git_sha,
                    run_id=run_id,
                    lock_timeout_ms=lock_timeout_ms,
                    statement_timeout_ms=statement_timeout_ms,
                    idle_tx_timeout_ms=idle_tx_timeout_ms,
                    max_lock_attempts=max_lock_attempts,
                    lock_retry_backoff_sec=lock_retry_backoff_sec,
                    sleep_fn=sleep_fn,
                )
            else:
                res = _execute_tx_off_file(
                    conn,
                    mf,
                    pg_spec=pg_spec,
                    prior_status=prior_status,
                    prior_sha=e.get("recorded_sha256"),
                    git_sha=git_sha,
                    run_id=run_id,
                    statement_timeout_ms=tx_off_statement_timeout_ms,
                    lock_timeout_ms=tx_off_lock_timeout_ms,
                )
            applied_results.append(res)

        # Post-apply readback: 0 invalid indexes + optional owner/privilege verification (SPEC §4 & §5 #8)
        conn.autocommit = True
        with conn.cursor() as cur:
            invalid_indexes = afs.query_invalid_indexes(cur)
            if invalid_indexes:
                raise PgMigrateError(
                    "invalid_indexes_nonzero",
                    f"Post-apply readback detected invalid index(es): {invalid_indexes}",
                    exit_code=EXIT_ERROR,
                )
            owner_check: dict[str, Any] | None = None
            target_owner = verify_owner or (set_role if set_role == "sv_owner" else None)
            if target_owner:
                owner_check, priv_failures = verify_owner_and_runtime_privileges(cur, expected_owner=target_owner)
                if priv_failures:
                    raise PgMigrateError(
                        "owner_privilege_check_failed",
                        f"Post-apply ownership/privilege check failed: {'; '.join(priv_failures)}",
                        exit_code=EXIT_ERROR,
                    )
            ledger_after = afs.fetch_ledger(cur)
            manual_entries_after, _ = _evaluate_manual_pg_only(manual_files, ledger_after)
            manual_pending_after = [e["filename"] for e in manual_entries_after if not e["completed"]]
            must_run_remaining = [
                mf.ledger_key
                for mf in ordered
                if (mf.domain not in D1_PAIRED_DOMAINS or mf.header.baseline_run)
                and ledger_after.get(mf.ledger_key, {}).get("status") not in ("applied", "baseline")
            ]

        overall_status = "destructive_pending" if destructive_pending else "APPLY_OK"
        return {
            "command": "apply",
            "status": overall_status,
            "window": win_info,
            "applied_count": len(applied_results),
            "skipped_count": len(skipped_files),
            "destructive_pending_count": len(destructive_pending),
            "applied": applied_results,
            "skipped": skipped_files,
            "destructive_pending": destructive_pending,
            "must_run": must_run_remaining,
            "manual_pg_only": manual_entries_after,
            "manual_pg_only_pending": manual_pending_after,
            "invalid_indexes_count": 0,
            "owner_check": owner_check,
        }
    finally:
        if lock_acquired:
            try:
                conn.autocommit = True
            except Exception:
                pass
            _release_advisory_lock(conn)
        try:
            conn.close()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# SPEC 補充 Prerequisites: Live Cloud SQL Backup/PITR Probe & DROP TABLE Export Receipt
# ---------------------------------------------------------------------------
_DROP_TABLE_STMT_RE = re.compile(
    r"^\s*DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?P<targets>.+?)(?:\s+(?:CASCADE|RESTRICT))?\s*$",
    re.IGNORECASE | re.DOTALL,
)
_DESTRUCTIVE_TARGET_RE = re.compile(
    rf"^\s*(?:DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?|ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?|TRUNCATE\s+(?:TABLE\s+)?(?:ONLY\s+)?|DELETE\s+FROM\s+(?:ONLY\s+)?)(?P<tbl>{_QUAL_IDENT_PAT}){_IDENT_END}",
    re.IGNORECASE,
)


def _parse_iso_utc(raw: str, *, error_code: str, label: str) -> dt.datetime:
    try:
        ts = dt.datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=dt.timezone.utc)
        return ts.astimezone(dt.timezone.utc)
    except ValueError:
        raise PgMigrateError(
            error_code,
            f"REFUSED: {label} must be a valid ISO-8601 UTC timestamp",
            exit_code=EXIT_REFUSED,
        ) from None


def verify_cloudsql_backup_and_pitr(
    *,
    cloudsql_instance: str | None = None,
    now_utc: dt.datetime | None = None,
    gcloud_runner: Callable[[list[str], str], str] | None = None,
    probe_cmd: Sequence[str] | None = None,
    max_backup_age_sec: int = 86400,
) -> dict[str, Any]:
    """Query live GCP Cloud SQL backup & PITR status (SPEC §7 & 補充; strictly fail-closed).

    Uses `gcloud sql instances describe` + `gcloud sql backups list` via `fpc.run_gcloud_capture`,
    or an injectable `gcloud_runner` / test-only `probe_cmd` returning JSON with
    `{"instance": {...}, "backups": [...]}`.
    """
    now = dt.datetime.now(dt.timezone.utc) if now_utc is None else now_utc
    if now.tzinfo is None:
        now = now.replace(tzinfo=dt.timezone.utc)

    instance_doc: Any = None
    backups_doc: Any = None
    probe_source = "gcloud_live"

    if probe_cmd is not None:
        probe_source = "custom_probe_cmd"
        try:
            proc = subprocess.run(
                list(probe_cmd),
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise PgMigrateError(
                "destructive_backup_probe_failed",
                f"REFUSED: backup/PITR probe command failed to execute ({type(exc).__name__})",
                exit_code=EXIT_REFUSED,
            ) from None
        if proc.returncode != 0:
            raise PgMigrateError(
                "destructive_backup_probe_failed",
                f"REFUSED: backup/PITR probe command exited rc={proc.returncode}",
                exit_code=EXIT_REFUSED,
            )
        try:
            payload = json.loads(proc.stdout or "")
        except json.JSONDecodeError:
            raise PgMigrateError(
                "destructive_backup_probe_failed",
                "REFUSED: backup/PITR probe command returned invalid JSON",
                exit_code=EXIT_REFUSED,
            ) from None
        if not isinstance(payload, dict):
            raise PgMigrateError(
                "destructive_backup_probe_failed",
                "REFUSED: backup/PITR probe JSON must be an object with 'instance' and 'backups'",
                exit_code=EXIT_REFUSED,
            )
        instance_doc = payload.get("instance")
        backups_doc = payload.get("backups")
    else:
        inst = (cloudsql_instance or "").strip()
        if not inst or not _SAFE_INSTANCE_RE.fullmatch(inst):
            raise PgMigrateError(
                "destructive_backup_probe_failed",
                "REFUSED: valid --cloudsql-instance name is required for live backup & PITR verification",
                exit_code=EXIT_REFUSED,
            )
        runner = gcloud_runner or fpc.run_gcloud_capture
        try:
            raw_inst = runner(["sql", "instances", "describe", inst, "--format=json"], "sql instances describe")
            raw_baks = runner(
                ["sql", "backups", "list", f"--instance={inst}", "--limit=20", "--format=json"],
                "sql backups list",
            )
        except Exception as exc:
            raise PgMigrateError(
                "destructive_backup_probe_failed",
                f"REFUSED: Cloud SQL backup/PITR probe failed ({type(exc).__name__})",
                exit_code=EXIT_REFUSED,
            ) from None
        try:
            instance_doc = json.loads(raw_inst)
            backups_doc = json.loads(raw_baks)
        except json.JSONDecodeError:
            raise PgMigrateError(
                "destructive_backup_probe_failed",
                "REFUSED: Cloud SQL backup/PITR probe returned invalid JSON",
                exit_code=EXIT_REFUSED,
            ) from None

    if not isinstance(instance_doc, dict) or not isinstance(backups_doc, list):
        raise PgMigrateError(
            "destructive_backup_probe_failed",
            "REFUSED: Cloud SQL backup/PITR probe payload missing instance object or backups list",
            exit_code=EXIT_REFUSED,
        )

    state = str(instance_doc.get("state") or "").upper()
    if state != "RUNNABLE":
        raise PgMigrateError(
            "destructive_instance_not_runnable",
            f"REFUSED: Cloud SQL instance state is {state or 'UNKNOWN'!r} (expected 'RUNNABLE')",
            exit_code=EXIT_REFUSED,
        )

    settings = instance_doc.get("settings")
    backup_cfg = settings.get("backupConfiguration") if isinstance(settings, dict) else None
    if not isinstance(backup_cfg, dict) or backup_cfg.get("enabled") is not True:
        raise PgMigrateError(
            "destructive_backup_disabled",
            "REFUSED: Cloud SQL automated backups are NOT enabled on target instance",
            exit_code=EXIT_REFUSED,
        )
    if backup_cfg.get("pointInTimeRecoveryEnabled") is not True:
        raise PgMigrateError(
            "destructive_pitr_disabled",
            "REFUSED: Cloud SQL point-in-time recovery (PITR) is NOT enabled on target instance",
            exit_code=EXIT_REFUSED,
        )

    latest_ts: dt.datetime | None = None
    latest_id: str | None = None
    for row in backups_doc:
        if not isinstance(row, dict):
            continue
        if str(row.get("status") or "").upper() != "SUCCESSFUL":
            continue
        raw_end = row.get("endTime")
        if not isinstance(raw_end, str) or not raw_end.strip():
            continue
        try:
            ts = _parse_iso_utc(raw_end, error_code="destructive_invalid_backup_timestamp", label="backup endTime")
        except PgMigrateError:
            continue
        if latest_ts is None or ts > latest_ts:
            latest_ts = ts
            latest_id = str(row.get("id") or "")

    if latest_ts is None:
        raise PgMigrateError(
            "destructive_no_successful_backup",
            "REFUSED: no SUCCESSFUL Cloud SQL backup run found with valid endTime",
            exit_code=EXIT_REFUSED,
        )

    age_sec = (now - latest_ts).total_seconds()
    if age_sec < -300 or age_sec > max_backup_age_sec:
        raise PgMigrateError(
            "destructive_backup_too_old",
            f"REFUSED: latest successful Cloud SQL backup is {int(age_sec)}s old (must be within {max_backup_age_sec}s)",
            exit_code=EXIT_REFUSED,
        )

    return {
        "verified": True,
        "source": probe_source,
        "instance_state": state,
        "backup_enabled": True,
        "pitr_enabled": True,
        "latest_backup_at": latest_ts.isoformat(timespec="seconds").replace("+00:00", "Z"),
        "latest_backup_id": latest_id,
        "backup_age_sec": round(age_sec, 1),
    }


def extract_dropped_tables(sql_text: str) -> list[str]:
    """Extract normalized `schema.table` names for EVERY `DROP TABLE` statement (top-level and inside DO blocks)."""
    stmts = _lex_pg_statements(sql_text)
    if stmts is None:
        raise PgMigrateError(
            "unparseable_drop_table_target",
            "REFUSED: unable to lex SQL while checking DROP TABLE targets",
            exit_code=EXIT_REFUSED,
        )

    dropped: list[str] = []

    def _refuse_hidden_drop(what: str) -> None:
        raise PgMigrateError(
            "unlisted_drop_table_target",
            f"REFUSED: {what} can drop objects this check cannot list; write one DROP statement per object instead",
            exit_code=EXIT_REFUSED,
        )

    def _scan_stmt_list(stmt_list: Sequence[_LexedStatement]) -> None:
        for st in stmt_list:
            c = st.cleaned.strip()
            if re.match(r"^DROP\s+OWNED\b", c, re.IGNORECASE):
                _refuse_hidden_drop("DROP OWNED")
            if re.match(r"^DROP\s+(?:SCHEMA|EXTENSION)\b.*\bCASCADE\s*$", c, re.IGNORECASE | re.DOTALL):
                _refuse_hidden_drop("DROP SCHEMA/EXTENSION ... CASCADE")
            if re.match(r"^DROP\s+FOREIGN\s+TABLE\b", c, re.IGNORECASE):
                _refuse_hidden_drop("DROP FOREIGN TABLE")
            if re.match(r"^\s*DROP\s+TABLE\b", c, re.IGNORECASE):
                if re.search(r"\bCASCADE\s*$", c, re.IGNORECASE):
                    _refuse_hidden_drop("DROP TABLE ... CASCADE")
                m = _DROP_TABLE_STMT_RE.match(c)
                if not m:
                    raise PgMigrateError(
                        "unparseable_drop_table_target",
                        "REFUSED: unable to parse DROP TABLE target list",
                        exit_code=EXIT_REFUSED,
                    )
                for raw_part in _split_top_level_commas(m.group("targets")):
                    part = raw_part.strip()
                    if not re.fullmatch(_QUAL_IDENT_PAT, part):
                        raise PgMigrateError(
                            "unparseable_drop_table_target",
                            f"REFUSED: unrecognized DROP TABLE target token {part!r}",
                            exit_code=EXIT_REFUSED,
                        )
                    norm = _norm_qualified_name(part)
                    if norm not in dropped:
                        dropped.append(norm)
            elif re.match(r"^\s*DO\b", c, re.IGNORECASE) and st.dollar_bodies:
                for body in st.dollar_bodies:
                    inner_stmts = _lex_pg_statements(body)
                    if inner_stmts is None:
                        raise PgMigrateError(
                            "unparseable_drop_table_target",
                            "REFUSED: unable to lex DO block while checking DROP TABLE targets",
                            exit_code=EXIT_REFUSED,
                        )
                    for ist in inner_stmts:
                        if re.search(r"\bEXECUTE\b(?!\s+(?:FUNCTION|PROCEDURE|ON)\b)", ist.cleaned, re.IGNORECASE):
                            _refuse_hidden_drop("dynamic EXECUTE in a DO block")
                        inner, _ = _peel_do_control_wrappers(ist.cleaned)
                        if inner and re.match(r"^\s*DROP\b", inner, re.IGNORECASE):
                            _scan_stmt_list([_LexedStatement(cleaned=inner, raw_no_comments=inner)])

    _scan_stmt_list(stmts)
    return dropped


def _extract_affected_tables(sql_text: str) -> list[str]:
    """Best-effort list of qualified tables touched by a destructive migration (for approval summary)."""
    tables = list(extract_dropped_tables(sql_text))
    stmts = _lex_pg_statements(sql_text) or []
    for st in stmts:
        m = _DESTRUCTIVE_TARGET_RE.match(st.cleaned.strip())
        if m:
            norm = _norm_qualified_name(m.group("tbl"))
            if norm not in tables:
                tables.append(norm)
    return tables


def _load_repo_tool_module(repo_root: Path, rel_path: str, module_name: str) -> Any:
    """Lazily import a repo deploy tool (`tools/...`) without mutating `tools/` (SPEC §10)."""
    candidate = repo_root / rel_path
    if not candidate.is_file():
        candidate = DEFAULT_REPO_ROOT / rel_path
    if not candidate.is_file():
        raise FileNotFoundError(f"tool module not found: {rel_path}")
    tools_dir = str(candidate.parent)
    if tools_dir not in sys.path:
        sys.path.insert(0, tools_dir)
    spec = importlib.util.spec_from_file_location(module_name, str(candidate))
    if spec is None or spec.loader is None:
        raise ImportError(f"unable to load tool module: {rel_path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _fetch_monitoring_live_sha(deploy_units_mod: Any) -> str:
    """SA 12/28 #1: resolve monitoring Worker SHA from deploy-cloudflare.yml runs on main,
    and REFUSE if the latest deploy run (or any intervening cloudflare job) did not succeed."""
    repo = (os.environ.get("GITHUB_REPOSITORY") or "").strip()
    if not repo:
        raise PgMigrateError(
            "destructive_live_version_unknown",
            "REFUSED: GITHUB_REPOSITORY is unset; cannot verify latest deploy-cloudflare run for monitoring",
            exit_code=EXIT_REFUSED,
        )
    workflow = getattr(deploy_units_mod, "WORKFLOW", "deploy-cloudflare.yml")
    sync_job = getattr(deploy_units_mod, "MONITORING_SYNC_JOB", "cloudflare")
    sync_step = getattr(deploy_units_mod, "MONITORING_SYNC_STEP", "Verify monitoring Worker")
    scan_runs = int(getattr(deploy_units_mod, "SYNC_SCAN_RUNS", 50))

    runs_resp = deploy_units_mod.gh(
        f"repos/{repo}/actions/workflows/{workflow}/runs?branch=main&per_page={scan_runs}"
    )
    runs = sorted(
        (runs_resp.get("workflow_runs") or []) if isinstance(runs_resp, dict) else [],
        key=lambda r: (int(r.get("run_number") or 0), int(r.get("id") or 0)),
        reverse=True,
    )
    if not runs:
        raise PgMigrateError(
            "destructive_live_version_unknown",
            f"REFUSED: no {workflow} runs found on main; run a normal deploy to success before dropping tables",
            exit_code=EXIT_REFUSED,
        )

    latest = runs[0]
    latest_status = str(latest.get("status") or "").strip().lower()
    latest_concl = str(latest.get("conclusion") or "").strip().lower()
    if latest_status != "completed" or latest_concl != "success":
        raise PgMigrateError(
            "destructive_live_version_unknown",
            f"REFUSED: latest {workflow} run #{latest.get('run_number')} on main has "
            f"status={latest_status!r} conclusion={latest_concl!r}; run a normal deploy to success before dropping tables",
            exit_code=EXIT_REFUSED,
        )

    for run in runs:
        r_status = str(run.get("status") or "").strip().lower()
        r_concl = str(run.get("conclusion") or "").strip().lower()
        jobs_resp = deploy_units_mod.gh(
            f"repos/{repo}/actions/runs/{run['id']}/jobs?filter=latest&per_page=100"
        )
        jobs = (jobs_resp.get("jobs") or []) if isinstance(jobs_resp, dict) else []
        cf_job = next((j for j in jobs if j.get("name") == sync_job), None)
        if cf_job is None:
            continue
        cf_concl = str(cf_job.get("conclusion") or "").strip().lower()
        if cf_concl == "skipped":
            continue
        cf_status = str(cf_job.get("status") or "").strip().lower()
        if cf_status != "completed" or cf_concl != "success" or r_status != "completed" or r_concl != "success":
            raise PgMigrateError(
                "destructive_live_version_unknown",
                f"REFUSED: recent {workflow} run #{run.get('run_number')} {sync_job} job ended "
                f"status={cf_status!r} conclusion={cf_concl!r} (run conclusion={r_concl!r}); "
                "run a normal deploy to success before dropping tables",
                exit_code=EXIT_REFUSED,
            )
        steps = cf_job.get("steps") or []
        if any(s.get("name") == sync_step and s.get("conclusion") == "success" for s in steps):
            return str(run.get("head_sha") or "").strip().lower()

    raise PgMigrateError(
        "destructive_live_version_unknown",
        f"REFUSED: no recent {workflow} run confirmed {sync_step!r}=success on main; "
        "run a normal deploy to success before dropping tables",
        exit_code=EXIT_REFUSED,
    )


def fetch_live_service_versions(
    services: Sequence[str],
    *,
    repo_root: Path,
) -> dict[str, str]:
    """Read live deployed 40-char commit SHAs for required services (strictly fail-closed)."""
    resolved: dict[str, str] = {}
    deploy_units_mod: Any = None
    release_mod: Any = None
    gateway_mod: Any = None

    for svc in services:
        try:
            if svc == "worker":
                if deploy_units_mod is None:
                    deploy_units_mod = _load_repo_tool_module(repo_root, "tools/deploy_units.py", "_sv_deploy_units")
                sha = str(deploy_units_mod.live_sha("worker") or "").strip().lower()
            elif svc == "monitoring":
                if deploy_units_mod is None:
                    deploy_units_mod = _load_repo_tool_module(repo_root, "tools/deploy_units.py", "_sv_deploy_units")
                sha = _fetch_monitoring_live_sha(deploy_units_mod)
            elif svc == "controller":
                if release_mod is None:
                    release_mod = _load_repo_tool_module(repo_root, "tools/release/release.py", "_sv_release")
                sha = str(release_mod.live_controller_sha() or "").strip().lower()
            elif svc == "gateway":
                if gateway_mod is None:
                    gateway_mod = _load_repo_tool_module(repo_root, "tools/deploy_gateway.py", "_sv_deploy_gateway")
                sha = str(gateway_mod.confirmed_sha() or "").strip().lower()
            else:
                raise ValueError(f"unsupported live service {svc!r}")
        except PgMigrateError:
            raise
        except (Exception, SystemExit) as exc:
            raise PgMigrateError(
                "destructive_live_version_unknown",
                f"REFUSED: failed to read live version for service {svc!r} ({type(exc).__name__})",
                exit_code=EXIT_REFUSED,
            ) from None

        if not _SHA40_RE.fullmatch(sha):
            raise PgMigrateError(
                "destructive_live_version_unknown",
                f"REFUSED: live service {svc!r} did not report a valid 40-char git SHA",
                exit_code=EXIT_REFUSED,
            )
        resolved[svc] = sha
    return resolved


def _git_show_text(repo_root: Path, rev: str, rel_path: str) -> str | None:
    proc = subprocess.run(
        ["git", "-C", str(repo_root), "show", f"{rev}:{rel_path}"],
        capture_output=True,
        timeout=30,
        check=False,
    )
    if proc.returncode != 0:
        return None
    return proc.stdout.decode("utf-8", errors="replace")


def _extract_gateway_files_at_commit(repo_root: Path, commit_sha: str) -> set[str]:
    raw = _git_show_text(repo_root, commit_sha, "Dockerfile.execution-gateway")
    if not raw:
        return {
            "ml-controller/execution_gateway_app.py",
            "ml-controller/services/broker_execution_repository.py",
        }
    files: set[str] = set()
    for line in raw.splitlines():
        s = line.strip()
        if not s or s.startswith("#") or not s.upper().startswith("COPY "):
            continue
        tokens = [t for t in s.split()[1:] if not t.startswith("--")]
        if len(tokens) >= 2:
            for src in tokens[:-1]:
                files.add(src.strip().lstrip("./"))
    return files or {
        "ml-controller/execution_gateway_app.py",
        "ml-controller/services/broker_execution_repository.py",
    }


def _file_belongs_to_service(file_path: str, service: str, gateway_files: set[str] | None = None) -> bool:
    norm = file_path.strip().replace("\\", "/").lstrip("./")
    if service == "gateway":
        return bool(gateway_files and norm in gateway_files)
    if service == "monitoring":
        return norm.startswith("worker/src/monitoring/")
    if service == "worker":
        return (
            norm.startswith("worker/src/")
            and not norm.startswith("worker/src/monitoring/")
            and not norm.startswith("worker/src/node-runner/")
        )
    if service == "controller":
        return norm.startswith(_SERVICE_REGISTRY_PREFIXES["controller"])
    return False


def check_commit_sql_manifest_for_tables(
    repo_root: Path,
    commit_sha: str,
    *,
    service: str,
    dropped_tables: Sequence[str],
) -> dict[str, Any]:
    """Inspect a live commit's SQL manifest for any reference to `dropped_tables` by `service` (fail-closed)."""
    rc_commit, full_sha, _ = afs._run_git(repo_root, ["rev-parse", "--verify", "--quiet", f"{commit_sha}^{{commit}}"])
    if rc_commit != 0 or not _SHA40_RE.fullmatch(full_sha.strip().lower()):
        raise PgMigrateError(
            "destructive_live_version_unknown",
            f"REFUSED: live service {service!r} commit {commit_sha[:12]!r} is not present in git history",
            exit_code=EXIT_REFUSED,
        )
    full_sha = full_sha.strip().lower()

    targets: list[tuple[str, str]] = []
    for qt in dropped_tables:
        if "." in qt:
            sch, tbl = qt.split(".", 1)
            targets.append((sch.strip().lower(), tbl.strip().lower()))
        else:
            targets.append(("", qt.strip().lower()))

    allowed_runtimes = _SERVICE_SQL_RUNTIMES.get(service, frozenset())
    gateway_files = _extract_gateway_files_at_commit(repo_root, full_sha) if service == "gateway" else None
    hits: list[dict[str, Any]] = []

    raw_all_inv = _git_show_text(repo_root, full_sha, "scripts/cloudsql/all_sql_inventory.json")
    if raw_all_inv is not None:
        try:
            inv_doc = json.loads(raw_all_inv)
        except json.JSONDecodeError:
            raise PgMigrateError(
                "destructive_sql_manifest_missing",
                f"REFUSED: scripts/cloudsql/all_sql_inventory.json at {service}@{full_sha[:12]} is invalid JSON",
                exit_code=EXIT_REFUSED,
            ) from None
        stmts = inv_doc.get("statements") if isinstance(inv_doc, dict) else None
        if not isinstance(stmts, list) or not stmts:
            raise PgMigrateError(
                "destructive_sql_manifest_missing",
                f"REFUSED: scripts/cloudsql/all_sql_inventory.json at {service}@{full_sha[:12]} has no statements",
                exit_code=EXIT_REFUSED,
            )
        # A row this check cannot read may be the one that uses the table: refuse, never skip.
        known_runtimes = frozenset().union(*_SERVICE_SQL_RUNTIMES.values()) | {"tools_scripts"}
        malformed = [
            i
            for i, st in enumerate(stmts)
            if not isinstance(st, dict)
            or st.get("runtime") not in known_runtimes
            or not isinstance(st.get("tables"), list)
            or not all(isinstance(t, str) for t in st["tables"])
        ]
        if malformed or not any(st["runtime"] in allowed_runtimes for st in stmts):
            why = f"unreadable statement row(s) {malformed[:5]}" if malformed else "no statement of this service"
            raise PgMigrateError(
                "destructive_sql_manifest_missing",
                f"REFUSED: scripts/cloudsql/all_sql_inventory.json at {service}@{full_sha[:12]} has {why}",
                exit_code=EXIT_REFUSED,
            )
        for st in stmts:
            rt = st["runtime"]
            if rt not in allowed_runtimes:
                continue
            fpath = str(st.get("file") or "").strip().replace("\\", "/")
            if service == "gateway" and (not gateway_files or fpath not in gateway_files):
                continue
            st_tables = {str(t).strip().lower() for t in (st.get("tables") or []) if str(t).strip()}
            st_domain = str(st.get("domain") or "").strip().lower()
            st_domains = {str(d).strip().lower() for d in (st.get("domains") or []) if str(d).strip()}
            for sch, tbl in targets:
                fq = f"{sch}.{tbl}" if sch else tbl
                domain_match = (
                    not sch
                    or st_domain == sch
                    or sch in st_domains
                    or st_domain in ("", "multi_domain", "system_meta")
                    or fq in st_tables
                )
                if domain_match and (tbl in st_tables or fq in st_tables):
                    hits.append(
                        {
                            "service": service,
                            "commit_sha": full_sha[:12],
                            "table": fq,
                            "runtime": rt,
                            "file": fpath,
                            "manifest": "all_sql_inventory.json",
                        }
                    )

        # Defense-in-depth: also inspect generated pg_sql_registry.json if present at that commit.
        raw_reg = _git_show_text(repo_root, full_sha, "ml-controller/services/generated/pg_sql_registry.json")
        if raw_reg is not None:
            try:
                reg_doc = json.loads(raw_reg)
            except json.JSONDecodeError:
                raise PgMigrateError(
                    "destructive_sql_manifest_missing",
                    f"REFUSED: pg_sql_registry.json at {service}@{full_sha[:12]} is invalid JSON",
                    exit_code=EXIT_REFUSED,
                ) from None
            if isinstance(reg_doc, dict):
                reg_entries = [
                    *(reg_doc.get("static") or []),
                    *(reg_doc.get("templates") or []),
                    *(reg_doc.get("optional_where_templates") or []),
                ]
                for entry in reg_entries:
                    if not isinstance(entry, dict):
                        continue
                    src_files = [str(f) for f in (entry.get("source_files") or []) if isinstance(f, str)]
                    if src_files and not any(_file_belongs_to_service(f, service, gateway_files) for f in src_files):
                        continue
                    ed = str(entry.get("domain") or "").strip().lower()
                    sql_blob = " ".join(
                        str(entry.get(k) or "") for k in ("pg_sql", "d1_sql", "pg_template", "d1_template")
                    ).lower()
                    for sch, tbl in targets:
                        fq = f"{sch}.{tbl}" if sch else tbl
                        if sch and ed and ed != sch and fq not in sql_blob:
                            continue
                        if re.search(rf"(?<![a-z0-9_]){re.escape(tbl)}(?![a-z0-9_])", sql_blob):
                            hits.append(
                                {
                                    "service": service,
                                    "commit_sha": full_sha[:12],
                                    "table": fq,
                                    "runtime": service,
                                    "file": src_files[0] if src_files else "pg_sql_registry.json",
                                    "manifest": "pg_sql_registry.json",
                                }
                            )
        return {"commit_sha": full_sha, "manifest_source": "all_sql_inventory.json", "hits": hits}

    # Fallback when `all_sql_inventory.json` does not exist yet at `commit_sha`:
    # inspect committed `owner_matrix_<domain>.csv` (+ `<domain>_writer_inventory.json`).
    schemas_checked: list[str] = []
    for sch in sorted({s for s, _ in targets if s}):
        csv_rel = f"scripts/cloudsql/owner_matrix_{sch}.csv"
        raw_csv = _git_show_text(repo_root, full_sha, csv_rel)
        if raw_csv is None:
            raise PgMigrateError(
                "destructive_sql_manifest_missing",
                f"REFUSED: neither all_sql_inventory.json nor {csv_rel} exists at {service}@{full_sha[:12]}",
                exit_code=EXIT_REFUSED,
            )
        schemas_checked.append(csv_rel)
        reader = csv.DictReader(io.StringIO(raw_csv))
        if not {"table", "writer_runtimes", "reader_runtimes"} <= set(reader.fieldnames or []):
            raise PgMigrateError(
                "destructive_sql_manifest_missing",
                f"REFUSED: {csv_rel} at {service}@{full_sha[:12]} has invalid header",
                exit_code=EXIT_REFUSED,
            )
        sch_targets = {tbl for s, tbl in targets if s == sch}
        rows = list(reader)
        unlisted = sorted(sch_targets - {str(row.get("table") or "").strip().lower() for row in rows})
        if unlisted:
            raise PgMigrateError(
                "destructive_sql_manifest_missing",
                f"REFUSED: {csv_rel} at {service}@{full_sha[:12]} does not list {unlisted}; usage is unknown",
                exit_code=EXIT_REFUSED,
            )
        for row in rows:
            row_tbl = str(row.get("table") or "").strip().lower()
            if row_tbl not in sch_targets:
                continue
            w_rts = {x.strip() for x in re.split(r"[;,]", str(row.get("writer_runtimes") or "")) if x.strip()}
            r_rts = {x.strip() for x in re.split(r"[;,]", str(row.get("reader_runtimes") or "")) if x.strip()}
            w_files = [x.strip() for x in re.split(r"[;,]", str(row.get("writer_files") or "")) if x.strip()]
            if service == "gateway":
                matched = bool(
                    (gateway_files and any(f in gateway_files for f in w_files))
                    or (sch == "execution" and bool((w_rts | r_rts) & allowed_runtimes))
                )
            else:
                matched = bool((w_rts | r_rts) & allowed_runtimes)
            if matched:
                hits.append(
                    {
                        "service": service,
                        "commit_sha": full_sha[:12],
                        "table": f"{sch}.{row_tbl}",
                        "runtime": ",".join(sorted((w_rts | r_rts) & allowed_runtimes)) or service,
                        "file": w_files[0] if w_files else csv_rel,
                        "manifest": csv_rel,
                    }
                )

    if not schemas_checked:
        raise PgMigrateError(
            "destructive_sql_manifest_missing",
            f"REFUSED: no SQL manifest available at {service}@{full_sha[:12]} to verify dropped table(s)",
            exit_code=EXIT_REFUSED,
        )
    return {"commit_sha": full_sha, "manifest_source": "owner_matrix_csv", "hits": hits}


_SCRIPTS_TOOLS_SEARCH_PATHSPECS: tuple[str, ...] = (
    "scripts",
    "tools",
    "freqtrade/scripts",
    ":(exclude)scripts/cloudsql/pg_migrations",
    ":(exclude)scripts/cloudsql/all_sql_inventory.json",
    ":(exclude)scripts/cloudsql/owner_matrix_*.csv",
    ":(exclude)scripts/cloudsql/*_writer_inventory.json",
)


def _table_name_regex(name: str) -> re.Pattern[str]:
    """Whole-word match. `"...FROM\\nold_table"` in source text is a use too: the `n` belongs to the escape."""
    return re.compile(rf"(?:(?<![A-Za-z0-9_])|(?<=\\[abfnrtv0])){re.escape(name)}(?![A-Za-z0-9_])", re.IGNORECASE)


def parse_acknowledged_source_refs(raw: Any) -> list[dict[str, Any]]:
    """Validate optional `acknowledged_source_refs` list from a pre-drop export receipt (SA 12/28 #1 & #2).

    Each entry MUST specify `{file, line, commit, reason}` so an acknowledgement only covers the exact line text
    reviewed at `commit`.
    """
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise PgMigrateError(
            "destructive_export_receipt_invalid_source_ref_ack",
            "REFUSED: export receipt 'acknowledged_source_refs' must be a list of {file, line, commit, reason} objects",
            exit_code=EXIT_REFUSED,
        )
    parsed: list[dict[str, Any]] = []
    seen: set[tuple[str, int, str]] = set()
    for idx, item in enumerate(raw):
        if not isinstance(item, dict):
            raise PgMigrateError(
                "destructive_export_receipt_invalid_source_ref_ack",
                f"REFUSED: acknowledged_source_refs[{idx}] must be an object with file, line, commit, reason",
                exit_code=EXIT_REFUSED,
            )
        f_raw = item.get("file")
        if not isinstance(f_raw, str) or not f_raw.strip():
            raise PgMigrateError(
                "destructive_export_receipt_invalid_source_ref_ack",
                f"REFUSED: acknowledged_source_refs[{idx}] missing non-empty 'file'",
                exit_code=EXIT_REFUSED,
            )
        norm_file = f_raw.strip().replace("\\", "/").lstrip("./")
        line = item.get("line")
        if isinstance(line, bool) or not isinstance(line, int) or line < 1:
            raise PgMigrateError(
                "destructive_export_receipt_invalid_source_ref_ack",
                f"REFUSED: acknowledged_source_refs[{idx}] for {norm_file!r} must have positive integer 'line'",
                exit_code=EXIT_REFUSED,
            )
        reason = item.get("reason")
        if not isinstance(reason, str) or not reason.strip():
            raise PgMigrateError(
                "destructive_export_receipt_invalid_source_ref_ack",
                f"REFUSED: acknowledged_source_refs[{idx}] for {norm_file}:{line} missing non-empty 'reason'",
                exit_code=EXIT_REFUSED,
            )
        commit = item.get("commit")
        if not isinstance(commit, str) or not _SHA_HEX_RE.fullmatch(commit.strip()):
            raise PgMigrateError(
                "destructive_export_receipt_invalid_source_ref_ack",
                f"REFUSED: acknowledged_source_refs[{idx}] for {norm_file}:{line} missing or invalid 'commit' (must be a 7-40 char git SHA)",
                exit_code=EXIT_REFUSED,
            )
        commit = commit.strip().lower()
        key = (norm_file, line, commit)
        if key in seen:
            raise PgMigrateError(
                "destructive_export_receipt_invalid_source_ref_ack",
                f"REFUSED: duplicate acknowledged_source_refs entry for {norm_file}:{line}@{commit}",
                exit_code=EXIT_REFUSED,
            )
        seen.add(key)
        parsed.append({"file": norm_file, "line": line, "commit": commit, "reason": reason.strip()})
    return parsed


def _load_acknowledged_source_refs_from_receipt_path(receipt_path: Path | None) -> list[dict[str, Any]]:
    if receipt_path is None:
        return []
    if not receipt_path.is_file():
        raise PgMigrateError(
            "destructive_export_receipt_missing_file",
            f"REFUSED: export receipt file not found: {receipt_path}",
            exit_code=EXIT_REFUSED,
        )
    try:
        doc = json.loads(receipt_path.read_text(encoding="utf-8"))
    except Exception:
        raise PgMigrateError(
            "destructive_export_receipt_invalid_json",
            "REFUSED: export receipt is not valid JSON",
            exit_code=EXIT_REFUSED,
        ) from None
    if not isinstance(doc, dict):
        raise PgMigrateError(
            "destructive_export_receipt_invalid_schema",
            "REFUSED: export receipt root must be a JSON object",
            exit_code=EXIT_REFUSED,
        )
    return parse_acknowledged_source_refs(doc.get("acknowledged_source_refs"))


def search_live_source_refs_for_tables(
    repo_root: Path,
    *,
    verified_shas: dict[str, str],
    dropped_tables: Sequence[str],
    acknowledged_source_refs: Sequence[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """SA 12/28 #1-#4: full-text search for dropped table names across live service commits
    (Worker, monitoring, controller, gateway, scripts/, tools/, freqtrade/scripts/). Any unacknowledged hit blocks."""
    if not dropped_tables:
        return {"verified": True, "hit_count": 0, "acknowledged_count": 0, "hits": []}

    parsed_acks = parse_acknowledged_source_refs(list(acknowledged_source_refs) if acknowledged_source_refs is not None else None)

    targets: list[tuple[str, str, re.Pattern[str]]] = []
    for qt in dropped_tables:
        if "." in qt:
            sch, tbl = qt.split(".", 1)
            fq = f"{sch.strip().lower()}.{tbl.strip().lower()}"
            bare = tbl.strip().lower()
        else:
            fq = qt.strip().lower()
            bare = fq
        if not bare:
            continue
        targets.append((fq, bare, _table_name_regex(bare)))

    if not targets:
        return {"verified": True, "hit_count": 0, "acknowledged_count": 0, "hits": []}

    # Search the plain names and decide word boundaries in Python: a regex search in git skips lines that are not
    # valid UTF-8, and `-I` skips files marked binary. Both would read as "not used".
    name_args = [arg for bare in sorted({bare for _, bare, _ in targets}) for arg in ("-e", bare)]

    # Build explicit (scope_label, commit_sha, pathspecs) jobs for every live service + scripts/ & tools/.
    scan_jobs: list[tuple[str, str, list[str]]] = []
    if "worker" in verified_shas:
        scan_jobs.append(
            (
                "worker",
                verified_shas["worker"],
                ["worker/src", ":(exclude)worker/src/monitoring", ":(exclude)worker/src/node-runner"],
            )
        )
    if "monitoring" in verified_shas:
        # The monitoring Worker and the controller image bundle worker/src/lib at THEIR commit, not the Worker's.
        scan_jobs.append(
            ("monitoring", verified_shas["monitoring"], ["worker/src", ":(exclude)worker/src/node-runner"])
        )
    if "controller" in verified_shas:
        scan_jobs.append(
            (
                "controller",
                verified_shas["controller"],
                ["ml-controller", "ml-service", "worker/src", ":(exclude)worker/src/monitoring"],
            )
        )
    if "gateway" in verified_shas:
        gw_files = sorted(_extract_gateway_files_at_commit(repo_root, verified_shas["gateway"]))
        if gw_files:
            scan_jobs.append(("gateway", verified_shas["gateway"], gw_files))

    scripts_commits: list[str] = []
    for sha in verified_shas.values():
        if sha not in scripts_commits:
            scripts_commits.append(sha)
    rc_head, head_sha, _ = afs._run_git(repo_root, ["rev-parse", "--verify", "--quiet", "HEAD^{commit}"])
    if rc_head == 0:
        head_clean = head_sha.strip().lower()
        if _SHA40_RE.fullmatch(head_clean) and head_clean not in scripts_commits:
            scripts_commits.append(head_clean)
    for sha in scripts_commits:
        scan_jobs.append(("scripts_tools", sha, list(_SCRIPTS_TOOLS_SEARCH_PATHSPECS)))

    all_hits: list[dict[str, Any]] = []
    seen_hits: set[tuple[str, str, str, int, str]] = set()
    for scope, sha, pathspecs in scan_jobs:
        cmd = ["git", "-C", str(repo_root), "grep", "--no-color", "-n", "-z", "--text", "-i", "-F", *name_args, sha, "--", *pathspecs]
        proc = subprocess.run(cmd, capture_output=True, timeout=60, check=False)
        if proc.returncode == 1:
            continue
        if proc.returncode != 0:
            raise PgMigrateError(
                "destructive_source_search_failed",
                f"REFUSED: git grep failed for {scope}@{sha[:12]} (rc={proc.returncode})",
                exit_code=EXIT_REFUSED,
            )
        rev_prefix = f"{sha}:"
        # Split on "\n" only: splitlines() also breaks on form feed, U+2028 and others, and loses the rest of the line.
        for raw_line in proc.stdout.decode("utf-8", errors="replace").removesuffix("\n").split("\n"):
            parts = raw_line.split("\0", 2)
            if len(parts) != 3 or not parts[0].startswith(rev_prefix) or not parts[1].isdigit():
                raise PgMigrateError(
                    "destructive_source_search_failed",
                    f"REFUSED: unreadable git grep output for {scope}@{sha[:12]}",
                    exit_code=EXIT_REFUSED,
                )
            rel_path = parts[0][len(rev_prefix) :].replace("\\", "/").lstrip("./")
            lineno = int(parts[1])
            text_snippet = parts[2]
            for fq, _bare, rx in targets:
                if rx.search(text_snippet):
                    dedup_key = (scope, sha[:12], rel_path, lineno, fq)
                    if dedup_key in seen_hits:
                        continue
                    seen_hits.add(dedup_key)
                    all_hits.append(
                        {
                            "service": scope,
                            "commit_sha": sha[:12],
                            "table": fq,
                            "file": rel_path,
                            "line": lineno,
                            "text": text_snippet.strip(),
                        }
                    )

    # An acknowledgement covers the exact line text at its required `commit`, never whatever sits on that line elsewhere.
    acked_texts: dict[tuple[str, int], set[str]] = {}
    for a in parsed_acks:
        loc = (a["file"], a["line"])
        src = _git_show_text(repo_root, a["commit"], a["file"])
        if src is not None:
            src_lines = src.split("\n")
            if a["line"] <= len(src_lines):
                acked_texts.setdefault(loc, set()).add(src_lines[a["line"] - 1].strip())
    for h in all_hits:
        h["acknowledged"] = h.pop("text") in acked_texts.get((h["file"], h["line"]), set())

    unacked = [h for h in all_hits if not h["acknowledged"]]
    if unacked:
        where: dict[str, set[str]] = {}
        for h in unacked:
            where.setdefault(f"{h['file']}:{h['line']} ({h['table']})", set()).add(f"{h['service']}@{h['commit_sha']}")
        # Every reference, one per line: a shortened list could never be fully acknowledged.
        summary_refs = [f"{ref} [{', '.join(sorted(at))}]" for ref, at in sorted(where.items())]
        raise PgMigrateError(
            "destructive_table_source_ref_found",
            f"REFUSED: live source full-text search found {len(summary_refs)} unacknowledged reference(s) to dropped "
            "table(s) — remove usage or record {file, line, commit, reason} in export receipt "
            "acknowledged_source_refs:\n" + "\n".join(summary_refs),
            exit_code=EXIT_REFUSED,
        )

    acked = [h for h in all_hits if h["acknowledged"]]
    return {
        "verified": True,
        "hit_count": len({(h["file"], h["line"], h["table"]) for h in all_hits}),
        "acknowledged_count": len({(h["file"], h["line"], h["table"]) for h in acked}),
        "acknowledged_refs": parsed_acks,
    }


def verify_db_functions_and_triggers_not_using_dropped_tables(
    cur: Any,
    *,
    dropped_tables: Sequence[str],
) -> dict[str, Any]:
    """SA 12/28 #3: inspect live PostgreSQL functions (`pg_get_functiondef`) and triggers (`pg_get_triggerdef`)
    and REFUSE if any definition still references a dropped table."""
    if not dropped_tables:
        return {"verified": True, "functions_scanned": 0, "triggers_scanned": 0, "hits": 0}

    targets: list[tuple[str, str, re.Pattern[str]]] = []
    dropped_pairs: set[tuple[str, str]] = set()
    for qt in dropped_tables:
        if "." in qt:
            sch, tbl = qt.split(".", 1)
            sch_l, tbl_l = sch.strip().lower(), tbl.strip().lower()
            dropped_pairs.add((sch_l, tbl_l))
            fq = f"{sch_l}.{tbl_l}"
        else:
            tbl_l = qt.strip().lower()
            fq = tbl_l
        if not tbl_l:
            continue
        targets.append((fq, tbl_l, _table_name_regex(tbl_l)))

    if not targets:
        return {"verified": True, "functions_scanned": 0, "triggers_scanned": 0, "hits": 0}

    # DROP TABLE on a parent silently drops its partitions, whose names nothing above has searched.
    cur.execute(
        """
        SELECT pn.nspname, p.relname, cn.nspname, c.relname
          FROM pg_inherits i
          JOIN pg_class p ON p.oid = i.inhparent AND p.relkind = 'p'
          JOIN pg_namespace pn ON pn.oid = p.relnamespace
          JOIN pg_class c ON c.oid = i.inhrelid
          JOIN pg_namespace cn ON cn.oid = c.relnamespace
         ORDER BY 1, 2, 3, 4
        """
    )
    unlisted = [
        f"{cs}.{ct}"
        for ps, pt, cs, ct in cur.fetchall()
        if (ps.lower(), pt.lower()) in dropped_pairs and (cs.lower(), ct.lower()) not in dropped_pairs
    ]
    if unlisted:
        raise PgMigrateError(
            "unlisted_drop_table_target",
            f"REFUSED: DROP TABLE also drops partition(s) this file does not name: {', '.join(unlisted)}; list them too",
            exit_code=EXIT_REFUSED,
        )

    cur.execute(
        """
        SELECT t.tgfoid, tn.nspname, c.relname, t.tgname, pg_get_triggerdef(t.oid)
          FROM pg_trigger t
          JOIN pg_class c ON c.oid = t.tgrelid
          JOIN pg_namespace tn ON tn.oid = c.relnamespace
         WHERE NOT t.tgisinternal
           AND tn.nspname NOT IN ('pg_catalog', 'information_schema')
           AND tn.nspname !~ '^pg_'
         ORDER BY tn.nspname, c.relname, t.tgname
        """
    )
    trg_rows = cur.fetchall()

    triggers_by_fn_oid: dict[int, list[str]] = {}
    hits: list[dict[str, Any]] = []
    for tgfoid, tbl_sch, tbl_name, tgname, trgdef in trg_rows:
        trg_label = f"{tbl_sch}.{tbl_name}:{tgname}"
        triggers_by_fn_oid.setdefault(int(tgfoid), []).append(trg_label)
        # Skip triggers attached directly to the dropped table itself (pg_get_triggerdef always names ON <tbl>);
        # their trigger function bodies are still scanned below via pg_get_functiondef.
        if (str(tbl_sch).lower(), str(tbl_name).lower()) in dropped_pairs:
            continue
        for lineno, line in enumerate(str(trgdef or "").splitlines(), start=1):
            for fq, _bare, rx in targets:
                if rx.search(line):
                    hits.append(
                        {
                            "object_type": "trigger",
                            "object": trg_label,
                            "triggers": [],
                            "table": fq,
                            "line": lineno,
                        }
                    )

    cur.execute(
        """
        SELECT p.oid, n.nspname, p.proname, pg_get_function_identity_arguments(p.oid), pg_get_functiondef(p.oid)
          FROM pg_proc p
          JOIN pg_namespace n ON n.oid = p.pronamespace
          JOIN pg_language l ON l.oid = p.prolang
         WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
           AND n.nspname !~ '^pg_'
           AND p.prokind IN ('f', 'p')
           AND l.lanname NOT IN ('internal', 'c')
         ORDER BY n.nspname, p.proname, pg_get_function_identity_arguments(p.oid)
        """
    )
    fn_rows = cur.fetchall()

    for p_oid, nspname, proname, fn_args, funcdef in fn_rows:
        sig = f"{nspname}.{proname}({fn_args or ''})"
        attached = triggers_by_fn_oid.get(int(p_oid), [])
        for lineno, line in enumerate(str(funcdef or "").splitlines(), start=1):
            for fq, _bare, rx in targets:
                if rx.search(line):
                    hits.append(
                        {
                            "object_type": "function",
                            "object": sig,
                            "triggers": attached,
                            "table": fq,
                            "line": lineno,
                        }
                    )

    if hits:
        summary: list[str] = []
        seen_msg: set[str] = set()
        for h in hits:
            trg_note = f" [triggers: {', '.join(h['triggers'])}]" if h["triggers"] else ""
            item = f"{h['object_type']} {h['object']}{trg_note} line {h['line']} -> {h['table']}"
            if item not in seen_msg:
                seen_msg.add(item)
                summary.append(item)
        raise PgMigrateError(
            "destructive_db_function_refs_dropped_table",
            f"REFUSED: database function/trigger definition still references dropped table(s) — "
            "drop or rewrite them in an earlier migration (not in the file that drops the table):\n" + "\n".join(summary),
            exit_code=EXIT_REFUSED,
        )

    return {
        "verified": True,
        "functions_scanned": len(fn_rows),
        "triggers_scanned": len(trg_rows),
        "hits": 0,
    }


def verify_live_services_not_using_dropped_tables(
    repo_root: Path,
    *,
    dropped_tables: Sequence[str],
    is_real_target: bool = False,
    live_service_versions: dict[str, str] | None = None,
    service_version_fetcher: Callable[[Sequence[str]], dict[str, str]] | None = None,
    acknowledged_source_refs: Sequence[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """SA 12/28 #1-#4: read live versions of worker, monitoring, controller, and gateway (for every domain),
    check BOTH their SQL manifests AND full-text source search (Worker, monitoring, controller, gateway,
    scripts/, tools/, freqtrade/scripts/); neither check can replace the other."""
    if not dropped_tables:
        return {}
    if is_real_target and live_service_versions is not None:
        raise PgMigrateError(
            "test_override_forbidden",
            "REFUSED: --live-service-versions-json is forbidden on a real target",
            exit_code=EXIT_REFUSED,
        )

    required_services = list(LIVE_SQL_SERVICES)

    if live_service_versions is not None:
        raw_versions = dict(live_service_versions)
    elif service_version_fetcher is not None:
        try:
            raw_versions = dict(service_version_fetcher(required_services))
        except PgMigrateError:
            raise
        except Exception as exc:
            raise PgMigrateError(
                "destructive_live_version_unknown",
                f"REFUSED: failed to fetch live service versions ({type(exc).__name__})",
                exit_code=EXIT_REFUSED,
            ) from None
    else:
        raw_versions = fetch_live_service_versions(required_services, repo_root=repo_root)

    verified_shas: dict[str, str] = {}
    manifest_sources: dict[str, str] = {}
    all_hits: list[dict[str, Any]] = []

    for svc in required_services:
        sha = str(raw_versions.get(svc) or "").strip().lower()
        if not _SHA40_RE.fullmatch(sha):
            raise PgMigrateError(
                "destructive_live_version_unknown",
                f"REFUSED: missing or invalid live commit SHA for service {svc!r}",
                exit_code=EXIT_REFUSED,
            )
        chk = check_commit_sql_manifest_for_tables(
            repo_root,
            sha,
            service=svc,
            dropped_tables=dropped_tables,
        )
        verified_shas[svc] = chk["commit_sha"]
        manifest_sources[svc] = chk["manifest_source"]
        all_hits.extend(chk["hits"])

    if all_hits:
        summary_refs = sorted({f"{h['service']}@{h['commit_sha']} -> {h['table']} ({h['file']})" for h in all_hits})
        raise PgMigrateError(
            "destructive_table_still_in_use_live",
            f"REFUSED: live service SQL manifest still references dropped table(s): {'; '.join(summary_refs[:8])}",
            exit_code=EXIT_REFUSED,
        )

    source_search = search_live_source_refs_for_tables(
        repo_root,
        verified_shas=verified_shas,
        dropped_tables=dropped_tables,
        acknowledged_source_refs=acknowledged_source_refs,
    )

    return {
        "verified": True,
        "services": verified_shas,
        "manifest_sources": manifest_sources,
        "source_search": source_search,
    }


def verify_export_archive_object(
    *,
    table: str,
    archive_path: str,
    expected_size_bytes: int,
    expected_sha256: str,
    is_real_target: bool = False,
    gcloud_runner: Callable[[list[str], str], str] | None = None,
    archive_verifier: Callable[[str, str], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """SA 12/28 #3: read-only verification that the export archive exists and matches size_bytes + sha256.

    Never echoes `archive_path` (which contains bucket/path details) in errors or logs.
    """
    if archive_verifier is not None:
        try:
            info = archive_verifier(table, archive_path)
        except PgMigrateError:
            raise
        except Exception as exc:
            raise PgMigrateError(
                "destructive_export_archive_probe_failed",
                f"REFUSED: failed to inspect export archive for {table!r} ({type(exc).__name__})",
                exit_code=EXIT_REFUSED,
            ) from None
        if not isinstance(info, dict) or not info.get("exists"):
            raise PgMigrateError(
                "destructive_export_archive_missing",
                f"REFUSED: export archive for {table!r} does not exist",
                exit_code=EXIT_REFUSED,
            )
        actual_size = info.get("size_bytes")
        if isinstance(actual_size, bool) or not isinstance(actual_size, int) or actual_size != expected_size_bytes:
            raise PgMigrateError(
                "destructive_export_archive_size_mismatch",
                f"REFUSED: export archive size for {table!r} is {actual_size}, expected {expected_size_bytes}",
                exit_code=EXIT_REFUSED,
            )
        actual_sha = str(info.get("sha256") or "").strip().lower()
        if actual_sha != expected_sha256.lower():
            raise PgMigrateError(
                "destructive_export_archive_sha256_mismatch",
                f"REFUSED: export archive sha256 mismatch for {table!r}",
                exit_code=EXIT_REFUSED,
            )
        return {"verified": True, "size_bytes": actual_size, "sha256": actual_sha}

    if archive_path.startswith("file://"):
        if is_real_target:
            raise PgMigrateError(
                "destructive_export_receipt_invalid_archive_path",
                f"REFUSED: export receipt for {table!r} must use gs://<bucket>/<object> on real targets",
                exit_code=EXIT_REFUSED,
            )
        local_path = Path(archive_path[len("file://") :])
        if not local_path.is_file():
            raise PgMigrateError(
                "destructive_export_archive_missing",
                f"REFUSED: export archive for {table!r} does not exist",
                exit_code=EXIT_REFUSED,
            )
        actual_size = local_path.stat().st_size
        if actual_size != expected_size_bytes:
            raise PgMigrateError(
                "destructive_export_archive_size_mismatch",
                f"REFUSED: export archive size for {table!r} is {actual_size}, expected {expected_size_bytes}",
                exit_code=EXIT_REFUSED,
            )
        h = hashlib.sha256()
        streamed = 0
        with local_path.open("rb") as fh:
            while True:
                chunk = fh.read(1024 * 1024)
                if not chunk:
                    break
                streamed += len(chunk)
                h.update(chunk)
        if streamed != expected_size_bytes:
            raise PgMigrateError(
                "destructive_export_archive_size_mismatch",
                f"REFUSED: export archive streamed size for {table!r} is {streamed}, expected {expected_size_bytes}",
                exit_code=EXIT_REFUSED,
            )
        actual_sha = h.hexdigest().lower()
        if actual_sha != expected_sha256.lower():
            raise PgMigrateError(
                "destructive_export_archive_sha256_mismatch",
                f"REFUSED: export archive sha256 mismatch for {table!r}",
                exit_code=EXIT_REFUSED,
            )
        return {"verified": True, "size_bytes": streamed, "sha256": actual_sha}

    if archive_path.startswith("gs://"):
        runner = gcloud_runner or fpc.run_gcloud_capture
        try:
            raw_meta = runner(
                ["storage", "objects", "describe", archive_path, "--format=json"],
                "storage objects describe",
            )
        except Exception as exc:
            err_txt = str(exc).lower()
            if "not found" in err_txt or "matched no objects" in err_txt or "404" in err_txt:
                raise PgMigrateError(
                    "destructive_export_archive_missing",
                    f"REFUSED: export archive for {table!r} does not exist in GCS",
                    exit_code=EXIT_REFUSED,
                ) from None
            raise PgMigrateError(
                "destructive_export_archive_probe_failed",
                f"REFUSED: GCS metadata probe failed for {table!r} ({type(exc).__name__})",
                exit_code=EXIT_REFUSED,
            ) from None
        try:
            meta = json.loads(raw_meta)
        except json.JSONDecodeError:
            raise PgMigrateError(
                "destructive_export_archive_probe_failed",
                f"REFUSED: GCS metadata probe returned invalid JSON for {table!r}",
                exit_code=EXIT_REFUSED,
            ) from None
        if not isinstance(meta, dict) or meta.get("size") is None:
            raise PgMigrateError(
                "destructive_export_archive_missing",
                f"REFUSED: GCS metadata for {table!r} is missing object size",
                exit_code=EXIT_REFUSED,
            )
        try:
            meta_size = int(meta["size"])
        except (TypeError, ValueError):
            raise PgMigrateError(
                "destructive_export_archive_probe_failed",
                f"REFUSED: GCS metadata size for {table!r} is not an integer",
                exit_code=EXIT_REFUSED,
            ) from None
        if meta_size != expected_size_bytes:
            raise PgMigrateError(
                "destructive_export_archive_size_mismatch",
                f"REFUSED: export archive size for {table!r} is {meta_size}, expected {expected_size_bytes}",
                exit_code=EXIT_REFUSED,
            )

        # Stream object read-only into SHA-256 hasher (never written to disk, never echoes URI).
        try:
            proc = subprocess.Popen(
                ["gcloud", "storage", "cat", archive_path, "--verbosity=error"],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=os.environ.copy(),
            )
        except OSError as exc:
            raise PgMigrateError(
                "destructive_export_archive_read_failed",
                f"REFUSED: unable to stream export archive for {table!r} ({type(exc).__name__})",
                exit_code=EXIT_REFUSED,
            ) from None
        assert proc.stdout is not None and proc.stderr is not None
        h = hashlib.sha256()
        streamed = 0
        try:
            while True:
                chunk = proc.stdout.read(1024 * 1024)
                if not chunk:
                    break
                streamed += len(chunk)
                h.update(chunk)
            proc.stdout.close()
            _ = proc.stderr.read()
            proc.stderr.close()
            rc = proc.wait(timeout=300)
        except Exception as exc:
            proc.kill()
            raise PgMigrateError(
                "destructive_export_archive_read_failed",
                f"REFUSED: error streaming export archive for {table!r} ({type(exc).__name__})",
                exit_code=EXIT_REFUSED,
            ) from None
        if rc != 0:
            raise PgMigrateError(
                "destructive_export_archive_read_failed",
                f"REFUSED: gcloud storage cat failed for {table!r} (rc={rc})",
                exit_code=EXIT_REFUSED,
            )
        if streamed != expected_size_bytes:
            raise PgMigrateError(
                "destructive_export_archive_size_mismatch",
                f"REFUSED: export archive streamed size for {table!r} is {streamed}, expected {expected_size_bytes}",
                exit_code=EXIT_REFUSED,
            )
        actual_sha = h.hexdigest().lower()
        if actual_sha != expected_sha256.lower():
            raise PgMigrateError(
                "destructive_export_archive_sha256_mismatch",
                f"REFUSED: export archive sha256 mismatch for {table!r}",
                exit_code=EXIT_REFUSED,
            )
        return {"verified": True, "size_bytes": streamed, "sha256": actual_sha}

    raise PgMigrateError(
        "destructive_export_archive_probe_failed",
        f"REFUSED: unsupported export archive URI scheme for {table!r}",
        exit_code=EXIT_REFUSED,
    )


def verify_drop_table_export_receipt(
    mf: MigrationFile,
    *,
    dropped_tables: Sequence[str],
    receipt_path: Path | None,
    now_utc: dt.datetime | None = None,
    is_real_target: bool = False,
    live_row_counts: dict[str, int] | None = None,
    max_receipt_age_sec: int = 86400,
    verify_archive: bool = True,
    gcloud_runner: Callable[[list[str], str], str] | None = None,
    archive_verifier: Callable[[str, str], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Validate pre-drop export receipt covering EVERY dropped table (SPEC §7, 補充 & SA 12/28 #3; fail-closed)."""
    if not dropped_tables:
        return {}
    if receipt_path is None:
        raise PgMigrateError(
            "destructive_drop_table_export_receipt_required",
            f"REFUSED: {mf.ledger_key} drops table(s) {list(dropped_tables)}; --export-receipt <json> is required",
            exit_code=EXIT_REFUSED,
        )
    if not receipt_path.is_file():
        raise PgMigrateError(
            "destructive_export_receipt_missing_file",
            f"REFUSED: export receipt file not found: {receipt_path}",
            exit_code=EXIT_REFUSED,
        )
    try:
        doc = json.loads(receipt_path.read_text(encoding="utf-8"))
    except Exception:
        raise PgMigrateError(
            "destructive_export_receipt_invalid_json",
            "REFUSED: export receipt is not valid JSON",
            exit_code=EXIT_REFUSED,
        ) from None
    if not isinstance(doc, dict):
        raise PgMigrateError(
            "destructive_export_receipt_invalid_schema",
            "REFUSED: export receipt root must be a JSON object",
            exit_code=EXIT_REFUSED,
        )
    if doc.get("schema_version") != EXPORT_RECEIPT_SCHEMA_VERSION:
        raise PgMigrateError(
            "destructive_export_receipt_bad_schema_version",
            f"REFUSED: export receipt schema_version must be {EXPORT_RECEIPT_SCHEMA_VERSION!r}",
            exit_code=EXIT_REFUSED,
        )

    rec_file = str(doc.get("migration_file") or "").strip().replace("\\", "/")
    if rec_file not in (mf.ledger_key, mf.short_key, f"scripts/cloudsql/{mf.ledger_key}"):
        raise PgMigrateError(
            "destructive_export_receipt_file_mismatch",
            f"REFUSED: export receipt migration_file={rec_file!r} does not match {mf.ledger_key!r}",
            exit_code=EXIT_REFUSED,
        )
    rec_sha = str(doc.get("migration_sha256") or "").strip().lower()
    if rec_sha != mf.sha256.lower():
        raise PgMigrateError(
            "destructive_export_receipt_sha_mismatch",
            "REFUSED: export receipt migration_sha256 does not match current migration file SHA-256",
            exit_code=EXIT_REFUSED,
        )

    raw_exported_at = doc.get("exported_at")
    if not isinstance(raw_exported_at, str) or not raw_exported_at.strip():
        raise PgMigrateError(
            "destructive_export_receipt_missing_timestamp",
            "REFUSED: export receipt missing exported_at UTC ISO-8601 timestamp",
            exit_code=EXIT_REFUSED,
        )
    exp_ts = _parse_iso_utc(raw_exported_at, error_code="destructive_export_receipt_bad_timestamp", label="exported_at")
    now = dt.datetime.now(dt.timezone.utc) if now_utc is None else now_utc
    if now.tzinfo is None:
        now = now.replace(tzinfo=dt.timezone.utc)
    age_sec = (now - exp_ts).total_seconds()
    if age_sec < -300 or age_sec > max_receipt_age_sec:
        raise PgMigrateError(
            "destructive_export_receipt_too_old",
            f"REFUSED: export receipt exported_at is {int(age_sec)}s old (must be within {max_receipt_age_sec}s)",
            exit_code=EXIT_REFUSED,
        )

    raw_tables = doc.get("tables")
    if not isinstance(raw_tables, list) or not raw_tables:
        raise PgMigrateError(
            "destructive_export_receipt_missing_tables",
            "REFUSED: export receipt must contain a non-empty 'tables' list",
            exit_code=EXIT_REFUSED,
        )

    parsed_by_table: dict[str, dict[str, Any]] = {}
    for entry in raw_tables:
        if not isinstance(entry, dict):
            raise PgMigrateError(
                "destructive_export_receipt_invalid_entry",
                "REFUSED: each entry in export receipt 'tables' must be an object",
                exit_code=EXIT_REFUSED,
            )
        t_raw = entry.get("table")
        if not isinstance(t_raw, str) or not t_raw.strip():
            raise PgMigrateError(
                "destructive_export_receipt_invalid_entry",
                "REFUSED: export receipt table entry missing 'table' name",
                exit_code=EXIT_REFUSED,
            )
        t_norm = _norm_qualified_name(t_raw)
        if t_norm in parsed_by_table:
            raise PgMigrateError(
                "destructive_export_receipt_duplicate_table",
                f"REFUSED: duplicate table {t_norm!r} in export receipt",
                exit_code=EXIT_REFUSED,
            )
        row_count = entry.get("row_count")
        if isinstance(row_count, bool) or not isinstance(row_count, int) or row_count < 0:
            raise PgMigrateError(
                "destructive_export_receipt_invalid_row_count",
                f"REFUSED: export receipt for {t_norm!r} must have non-negative integer row_count",
                exit_code=EXIT_REFUSED,
            )
        size_bytes = entry.get("size_bytes")
        if isinstance(size_bytes, bool) or not isinstance(size_bytes, int) or size_bytes < 0:
            raise PgMigrateError(
                "destructive_export_receipt_invalid_size_bytes",
                f"REFUSED: export receipt for {t_norm!r} must have non-negative integer size_bytes",
                exit_code=EXIT_REFUSED,
            )
        exp_sha = str(entry.get("sha256") or "").strip().lower()
        if not _SHA256_HEX_RE.fullmatch(exp_sha):
            raise PgMigrateError(
                "destructive_export_receipt_invalid_sha256",
                f"REFUSED: export receipt for {t_norm!r} must have valid 64-char hex sha256",
                exit_code=EXIT_REFUSED,
            )
        archive_path = str(entry.get("archive_path") or "").strip()
        uri_re = _GCS_URI_RE if is_real_target else _ARCHIVE_URI_RE
        if not uri_re.fullmatch(archive_path):
            raise PgMigrateError(
                "destructive_export_receipt_invalid_archive_path",
                f"REFUSED: export receipt for {t_norm!r} has invalid archive_path (expected a valid GCS URI)",
                exit_code=EXIT_REFUSED,
            )
        parsed_by_table[t_norm] = {
            "table": t_norm,
            "row_count": row_count,
            "size_bytes": size_bytes,
            "sha256": exp_sha,
            "archive_path": archive_path,
        }

    missing = [t for t in dropped_tables if t not in parsed_by_table]
    if missing:
        raise PgMigrateError(
            "destructive_export_receipt_missing_table",
            f"REFUSED: export receipt missing dropped table(s): {missing}",
            exit_code=EXIT_REFUSED,
        )

    if live_row_counts is not None:
        for t in dropped_tables:
            actual = live_row_counts.get(t)
            expected = parsed_by_table[t]["row_count"]
            if actual is not None and actual != expected:
                raise PgMigrateError(
                    "destructive_export_receipt_row_count_mismatch",
                    f"REFUSED: live row count for {t} is {actual}, but export receipt claims {expected}",
                    exit_code=EXIT_REFUSED,
                )

    if verify_archive:
        for t in dropped_tables:
            ent = parsed_by_table[t]
            verify_export_archive_object(
                table=t,
                archive_path=ent["archive_path"],
                expected_size_bytes=ent["size_bytes"],
                expected_sha256=ent["sha256"],
                is_real_target=is_real_target,
                gcloud_runner=gcloud_runner,
                archive_verifier=archive_verifier,
            )
            ent["archive_verified"] = True

    ack_source_refs = parse_acknowledged_source_refs(doc.get("acknowledged_source_refs"))

    return {
        "schema_version": EXPORT_RECEIPT_SCHEMA_VERSION,
        "migration_file": mf.ledger_key,
        "migration_sha256": mf.sha256,
        "exported_at": exp_ts.isoformat(timespec="seconds").replace("+00:00", "Z"),
        "tables": [parsed_by_table[t] for t in dropped_tables],
        **({"acknowledged_source_refs": ack_source_refs} if ack_source_refs else {}),
    }


def _query_table_stats(cur: Any, qualified_tables: Sequence[str]) -> list[dict[str, Any]]:
    """Read-only inspection of live table existence, exact row count, and total relation size."""
    stats: list[dict[str, Any]] = []
    for qt in qualified_tables:
        if "." not in qt:
            stats.append({"table": qt, "exists": False, "row_count": None, "total_bytes": None})
            continue
        sch, tbl = qt.split(".", 1)
        cur.execute(
            """
            SELECT c.oid, pg_total_relation_size(c.oid)
              FROM pg_class c
              JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = %s AND c.relname = %s AND c.relkind IN ('r', 'p')
            """,
            (sch, tbl),
        )
        row = cur.fetchone()
        if row is None:
            stats.append({"table": qt, "exists": False, "row_count": 0, "total_bytes": 0})
            continue
        total_bytes = int(row[1]) if row[1] is not None else 0
        q_sch = afs.q_ident(sch)
        q_tbl = afs.q_ident(tbl)
        cur.execute(f"SELECT COUNT(*) FROM {q_sch}.{q_tbl}")
        cnt_row = cur.fetchone()
        cnt = int(cnt_row[0]) if cnt_row and cnt_row[0] is not None else 0
        stats.append({"table": qt, "exists": True, "row_count": cnt, "total_bytes": total_bytes})
    return stats


# ---------------------------------------------------------------------------
# Subcommand: `inspect-destructive` (Read-Only Pre-Approval Preflight, SPEC §7)
# ---------------------------------------------------------------------------
def cmd_inspect_destructive(
    pg_spec: fpc.PgConnSpec,
    *,
    repo_root: Path,
    target_file: str,
    cloudsql_instance: str | None = None,
    backup_probe_cmd: Sequence[str] | None = None,
    gcloud_runner: Callable[[list[str], str], str] | None = None,
    export_receipt_path: Path | None = None,
    archive_verifier: Callable[[str, str], dict[str, Any]] | None = None,
    live_service_versions: dict[str, str] | None = None,
    service_version_fetcher: Callable[[Sequence[str]], dict[str, str]] | None = None,
    migrations_dir: Path | None = None,
    retired_path: Path | None = None,
    now_utc: dt.datetime | None = None,
    set_role: str | None = None,
) -> dict[str, Any]:
    """Read-only inspection for `pg-destructive` approval screen (filename, targets, row counts, size, live usage, backup)."""
    is_real_target = pg_spec.mode != "dsn"
    if is_real_target and backup_probe_cmd is not None:
        raise PgMigrateError(
            "test_override_forbidden",
            "REFUSED: --backup-probe-cmd is forbidden on a real target",
            exit_code=EXIT_REFUSED,
        )
    if is_real_target and live_service_versions is not None:
        raise PgMigrateError(
            "test_override_forbidden",
            "REFUSED: --live-service-versions-json is forbidden on a real target",
            exit_code=EXIT_REFUSED,
        )
    ordered, static_errors = discover_migrations(repo_root, migrations_dir=migrations_dir)
    if static_errors:
        raise PgMigrateError(
            "static_check_failed",
            f"Static migration validation failed: {'; '.join(static_errors)}",
            exit_code=EXIT_REFUSED,
        )
    norm_target = target_file.strip().replace("\\", "/")
    if norm_target.startswith("scripts/cloudsql/"):
        norm_target = norm_target[len("scripts/cloudsql/") :]
    if not norm_target.startswith("pg_migrations/"):
        norm_target = f"pg_migrations/{norm_target}"

    mf = next((m for m in ordered if m.ledger_key == norm_target), None)
    if mf is None:
        raise PgMigrateError(
            "destructive_file_not_found",
            f"REFUSED: migration file {norm_target!r} not found",
            exit_code=EXIT_REFUSED,
        )
    if mf.header.kind != "destructive":
        raise PgMigrateError(
            "not_a_destructive_migration",
            f"REFUSED: {mf.ledger_key} is kind={mf.header.kind!r}, not destructive",
            exit_code=EXIT_REFUSED,
        )

    sql_text = mf.abs_path.read_text(encoding="utf-8")
    dropped_tables = extract_dropped_tables(sql_text)
    affected_tables = _extract_affected_tables(sql_text)

    ret_path = (repo_root / "scripts" / "d1" / "retired_domains.json") if retired_path is None else retired_path
    retired = d1_migrations.load_retired_domains(ret_path)
    touched = {mf.domain} if mf.domain in D1_PAIRED_DOMAINS else set(D1_PAIRED_DOMAINS)
    lowered = sql_text.lower()
    touched |= {d for d in D1_PAIRED_DOMAINS if re.search(rf'(?<![a-z0-9_])"?{d}"?\s*\.', lowered)}
    still_live = sorted(touched - set(retired))

    # SA 12/28 #2: check live deployed service versions, SQL manifests & full-text source search BEFORE approval.
    live_usage_info: dict[str, Any] | None = None
    if dropped_tables:
        ack_refs = _load_acknowledged_source_refs_from_receipt_path(export_receipt_path)
        live_usage_info = verify_live_services_not_using_dropped_tables(
            repo_root,
            dropped_tables=dropped_tables,
            is_real_target=is_real_target,
            live_service_versions=live_service_versions,
            service_version_fetcher=service_version_fetcher,
            acknowledged_source_refs=ack_refs,
        )

    backup_info: dict[str, Any] | None = None
    if cloudsql_instance or backup_probe_cmd is not None or gcloud_runner is not None:
        backup_info = verify_cloudsql_backup_and_pitr(
            cloudsql_instance=cloudsql_instance,
            now_utc=now_utc,
            gcloud_runner=gcloud_runner,
            probe_cmd=backup_probe_cmd,
        )

    db_fn_info: dict[str, Any] | None = None
    conn = _open_conn_fail_closed(pg_spec, autocommit=False)
    try:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            _apply_session_role(conn, set_role)
            table_stats = _query_table_stats(cur, affected_tables)
            if dropped_tables:
                db_fn_info = verify_db_functions_and_triggers_not_using_dropped_tables(
                    cur,
                    dropped_tables=dropped_tables,
                )
        conn.rollback()
    finally:
        try:
            conn.close()
        except Exception:
            pass

    validated_receipt: dict[str, Any] = {}
    if dropped_tables and export_receipt_path is not None:
        live_counts = {s["table"]: s["row_count"] for s in table_stats if s["exists"] and s["row_count"] is not None}
        validated_receipt = verify_drop_table_export_receipt(
            mf,
            dropped_tables=dropped_tables,
            receipt_path=export_receipt_path,
            now_utc=now_utc,
            is_real_target=is_real_target,
            live_row_counts=live_counts,
            verify_archive=True,
            gcloud_runner=gcloud_runner,
            archive_verifier=archive_verifier,
        )

    return {
        "command": "inspect-destructive",
        "status": "INSPECT_DESTRUCTIVE_OK" if not still_live else "BLOCKED_COEXISTENCE",
        "filename": mf.ledger_key,
        "sha256": mf.sha256,
        "domain": mf.domain,
        "coexistence_blocking_domains": still_live,
        "dropped_tables": dropped_tables,
        "requires_export_receipt": bool(dropped_tables),
        "tables": table_stats,
        "live_services": live_usage_info,
        "db_functions_triggers": db_fn_info,
        "backup_pitr": backup_info,
        **(
            {
                "export_receipt": {
                    **validated_receipt,
                    "tables": [{k: v for k, v in t.items() if k != "archive_path"} for t in validated_receipt["tables"]],
                }
            }
            if validated_receipt
            else {}
        ),
    }


# ---------------------------------------------------------------------------
# Subcommand: `apply-destructive` (Single Destructive File, SPEC §7)
# ---------------------------------------------------------------------------
def cmd_apply_destructive(
    pg_spec: fpc.PgConnSpec,
    *,
    repo_root: Path,
    target_file: str,
    execute: bool,
    confirm_destructive: bool,
    backup_verified_at: str | None = None,
    pitr_enabled: bool = False,
    cloudsql_instance: str | None = None,
    backup_probe_cmd: Sequence[str] | None = None,
    gcloud_runner: Callable[[list[str], str], str] | None = None,
    export_receipt_path: Path | None = None,
    archive_verifier: Callable[[str, str], dict[str, Any]] | None = None,
    live_service_versions: dict[str, str] | None = None,
    service_version_fetcher: Callable[[Sequence[str]], dict[str, str]] | None = None,
    migrations_dir: Path | None = None,
    retired_path: Path | None = None,
    git_sha: str | None = None,
    run_id: str | None = None,
    set_role: str | None = None,
    allow_outside_window: bool = False,
    now_utc: dt.datetime | None = None,
    advisory_wait_sec: float = DEFAULT_ADVISORY_WAIT_SEC,
    advisory_poll_sec: float = DEFAULT_ADVISORY_POLL_SEC,
    lock_timeout_ms: int = DEFAULT_TX_ON_LOCK_TIMEOUT_MS,
    statement_timeout_ms: int = DEFAULT_TX_ON_STATEMENT_TIMEOUT_MS,
    idle_tx_timeout_ms: int = DEFAULT_TX_ON_IDLE_TX_TIMEOUT_MS,
    max_lock_attempts: int = DEFAULT_LOCK_MAX_ATTEMPTS,
    lock_retry_backoff_sec: float = DEFAULT_LOCK_RETRY_BACKOFF_SEC,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Execute strictly ONE destructive migration after coexistence + live service + backup/PITR + export archive checks."""
    if not execute or not confirm_destructive:
        raise PgMigrateError(
            "destructive_confirmation_required",
            "REFUSED: apply-destructive requires both --execute and --confirm-destructive",
            exit_code=EXIT_REFUSED,
        )

    _require_window(now_utc, allow_outside_window, destructive=True)
    _require_real_target_guards(
        pg_spec,
        repo_root=repo_root,
        git_sha=git_sha,
        overrides={
            "migrations_dir": migrations_dir,
            "retired_path": retired_path,
            "backup_probe_cmd": Path("override") if backup_probe_cmd is not None else None,
            "live_service_versions": Path("override") if live_service_versions is not None else None,
        },
    )

    is_real_target = pg_spec.mode != "dsn"
    now = dt.datetime.now(dt.timezone.utc) if now_utc is None else now_utc
    if now.tzinfo is None:
        now = now.replace(tzinfo=dt.timezone.utc)

    # SPEC §7 & 補充: Real Cloud SQL backup & PITR verification!
    # Real targets MUST run live gcloud probe against allowlisted instance (never caller-asserted flags).
    if is_real_target:
        target_instance = (cloudsql_instance or "").strip() or fpc.FORMAL_INSTANCE_ALLOWLIST
        if target_instance != fpc.FORMAL_INSTANCE_ALLOWLIST:
            raise PgMigrateError(
                "destructive_backup_probe_failed",
                f"REFUSED: --cloudsql-instance on real target must be {fpc.FORMAL_INSTANCE_ALLOWLIST!r}",
                exit_code=EXIT_REFUSED,
            )
        backup_info = verify_cloudsql_backup_and_pitr(
            cloudsql_instance=target_instance,
            now_utc=now,
            gcloud_runner=gcloud_runner,
        )
    elif cloudsql_instance or backup_probe_cmd is not None or gcloud_runner is not None:
        backup_info = verify_cloudsql_backup_and_pitr(
            cloudsql_instance=cloudsql_instance,
            now_utc=now,
            gcloud_runner=gcloud_runner,
            probe_cmd=backup_probe_cmd,
        )
    else:
        # Local test-DSN legacy fallback (still fails closed if missing/stale)
        if not pitr_enabled or not (backup_verified_at or "").strip():
            raise PgMigrateError(
                "destructive_missing_backup_precondition",
                "REFUSED: apply-destructive requires live --cloudsql-instance / backup probe (or test-only --pitr-enabled + --backup-verified-at <24h)",
                exit_code=EXIT_REFUSED,
            )
        b_ts = _parse_iso_utc(
            backup_verified_at,
            error_code="destructive_invalid_backup_timestamp",
            label="--backup-verified-at",
        )
        age_sec = (now - b_ts).total_seconds()
        if age_sec < -300 or age_sec > 86400:
            raise PgMigrateError(
                "destructive_backup_too_old",
                "REFUSED: verified backup must be within the last 24 hours",
                exit_code=EXIT_REFUSED,
            )
        backup_info = {
            "verified": True,
            "source": "test_dsn_flag",
            "backup_enabled": True,
            "pitr_enabled": True,
            "latest_backup_at": b_ts.isoformat(timespec="seconds").replace("+00:00", "Z"),
            "backup_age_sec": round(age_sec, 1),
        }

    ordered, static_errors = discover_migrations(repo_root, migrations_dir=migrations_dir)
    if static_errors:
        raise PgMigrateError(
            "static_check_failed",
            f"Static migration validation failed: {'; '.join(static_errors)}",
            exit_code=EXIT_REFUSED,
        )

    norm_target = target_file.strip().replace("\\", "/")
    if norm_target.startswith("scripts/cloudsql/"):
        norm_target = norm_target[len("scripts/cloudsql/") :]
    if not norm_target.startswith("pg_migrations/"):
        norm_target = f"pg_migrations/{norm_target}"

    mf = next((m for m in ordered if m.ledger_key == norm_target), None)
    if mf is None:
        raise PgMigrateError(
            "destructive_file_not_found",
            f"REFUSED: migration file {norm_target!r} not found",
            exit_code=EXIT_REFUSED,
        )
    if mf.header.kind != "destructive":
        raise PgMigrateError(
            "not_a_destructive_migration",
            f"REFUSED: {mf.ledger_key} is kind={mf.header.kind!r}, use `apply` instead",
            exit_code=EXIT_REFUSED,
        )

    sql_text = mf.abs_path.read_text(encoding="utf-8")
    dropped_tables = extract_dropped_tables(sql_text)

    # SPEC §7: During coexistence (domain not in retired_domains.json), NO destructive PG migrations!
    # The file may name tables of other domains, and sv_compat serves all 7, so check every domain it can touch.
    ret_path = (repo_root / "scripts" / "d1" / "retired_domains.json") if retired_path is None else retired_path
    retired = d1_migrations.load_retired_domains(ret_path)
    touched = {mf.domain} if mf.domain in D1_PAIRED_DOMAINS else set(D1_PAIRED_DOMAINS)
    lowered = sql_text.lower()
    touched |= {d for d in D1_PAIRED_DOMAINS if re.search(rf'(?<![a-z0-9_])"?{d}"?\s*\.', lowered)}
    still_live = sorted(touched - set(retired))
    if still_live:
        raise PgMigrateError(
            "destructive_blocked_during_coexistence",
            f"REFUSED: domain(s) {still_live} NOT in scripts/d1/retired_domains.json (destructive blocked during coexistence)",
            exit_code=EXIT_REFUSED,
        )

    conn = _open_conn_fail_closed(pg_spec, autocommit=True)
    lock_acquired = False
    try:
        _apply_session_role(conn, set_role)
        _acquire_advisory_lock(conn, wait_sec=advisory_wait_sec, poll_sec=advisory_poll_sec, sleep_fn=sleep_fn)
        lock_acquired = True
        with conn.cursor() as cur:
            afs.ensure_ledger_table(cur)
            ledger = afs.fetch_ledger(cur)
        manual_files, _ = discover_pg_only_migrations(repo_root, migrations_dir=migrations_dir)
        entries, hard_blockers = _evaluate_plan(ordered, ledger, manual_files=manual_files)
        _, manual_hard_blockers = _evaluate_manual_pg_only(manual_files, ledger)
        hard_blockers.extend(manual_hard_blockers)
        if hard_blockers:
            raise PgMigrateError(
                "plan_blocked",
                f"REFUSED: plan blocked by integrity violation(s): {'; '.join(hard_blockers)}",
                exit_code=EXIT_REFUSED,
            )
        _require_no_running_sha_changed(entries)
        unmet = [
            d
            for d in mf.header.after
            if ledger.get(f"pg_migrations/{d}", {}).get("status") not in ("applied", "baseline")
        ]
        if unmet:
            raise PgMigrateError(
                "destructive_dependency_not_applied",
                f"REFUSED: {mf.ledger_key} depends on migration(s) not applied yet: {unmet}",
                exit_code=EXIT_REFUSED,
            )
        _require_window(now_utc, allow_outside_window, destructive=True)
        prev = ledger.get(mf.ledger_key)
        if prev is not None and prev.get("status") == "running":
            raise PgMigrateError(
                "prior_running_tx_on",
                f"REFUSED: {mf.ledger_key} is still marked status='running' in ledger",
                exit_code=EXIT_REFUSED,
            )
        if prev is not None and prev.get("status") in ("applied", "baseline"):
            if not afs.ledger_sha_matches(mf.ledger_key, str(prev.get("sha256")), mf.sha256):
                raise PgMigrateError("sha_mismatch_applied", f"REFUSED: {mf.ledger_key} SHA changed after apply", exit_code=EXIT_REFUSED)
            return {
                "command": "apply-destructive",
                "status": "ALREADY_APPLIED",
                "filename": mf.ledger_key,
            }

        # SA 12/28 #2: live 3-service version + SQL manifest + full-text source search before dropping tables.
        live_usage_info: dict[str, Any] = {}
        db_fn_info: dict[str, Any] = {}
        if dropped_tables:
            ack_refs = _load_acknowledged_source_refs_from_receipt_path(export_receipt_path)
            live_usage_info = verify_live_services_not_using_dropped_tables(
                repo_root,
                dropped_tables=dropped_tables,
                is_real_target=is_real_target,
                live_service_versions=live_service_versions,
                service_version_fetcher=service_version_fetcher,
                acknowledged_source_refs=ack_refs,
            )

        # SPEC §7, 補充 & SA 12/28 #3: DROP TABLE requires live DB function/trigger scan AND valid pre-drop
        # export receipt matching live row counts + read-only archive existence, size_bytes, and sha256 (under advisory lock!).
        validated_receipt: dict[str, Any] = {}
        live_counts: dict[str, int] = {}
        export_receipt_json_str: str | None = None
        if dropped_tables:
            # First validate schema/SHA/table coverage before live COUNT(*) scan
            verify_drop_table_export_receipt(
                mf,
                dropped_tables=dropped_tables,
                receipt_path=export_receipt_path,
                now_utc=now,
                is_real_target=is_real_target,
                verify_archive=False,
            )
            with conn.cursor() as cur:
                db_fn_info = verify_db_functions_and_triggers_not_using_dropped_tables(
                    cur,
                    dropped_tables=dropped_tables,
                )
                live_stats = _query_table_stats(cur, dropped_tables)
            uncounted = [s["table"] for s in live_stats if not s["exists"]]
            if uncounted:
                raise PgMigrateError(
                    "destructive_drop_target_not_found",
                    f"REFUSED: cannot count {uncounted} (name it schema.table; it must exist before this file runs)",
                    exit_code=EXIT_REFUSED,
                )
            live_counts = {s["table"]: s["row_count"] for s in live_stats if s["row_count"] is not None}
            validated_receipt = verify_drop_table_export_receipt(
                mf,
                dropped_tables=dropped_tables,
                receipt_path=export_receipt_path,
                now_utc=now,
                is_real_target=is_real_target,
                live_row_counts=live_counts,
                verify_archive=True,
                gcloud_runner=gcloud_runner,
                archive_verifier=archive_verifier,
            )
            export_receipt_json_str = json.dumps(validated_receipt, sort_keys=True, ensure_ascii=False)

        res = _execute_tx_on_file(
            conn,
            mf,
            pg_spec=pg_spec,
            git_sha=git_sha,
            run_id=run_id,
            lock_timeout_ms=lock_timeout_ms,
            statement_timeout_ms=statement_timeout_ms,
            idle_tx_timeout_ms=idle_tx_timeout_ms,
            max_lock_attempts=max_lock_attempts,
            lock_retry_backoff_sec=lock_retry_backoff_sec,
            export_receipt_json=export_receipt_json_str,
            expected_row_counts=live_counts,
            sleep_fn=sleep_fn,
        )
        return {
            "command": "apply-destructive",
            "status": "APPLY_DESTRUCTIVE_OK",
            "backup_pitr": backup_info,
            **({"live_services": live_usage_info} if live_usage_info else {}),
            **({"db_functions_triggers": db_fn_info} if db_fn_info else {}),
            # Printed to a public log: the ledger row keeps the archive locations, this output does not.
            **(
                {
                    "export_receipt": {
                        **validated_receipt,
                        "tables": [{k: v for k, v in t.items() if k != "archive_path"} for t in validated_receipt["tables"]],
                    }
                }
                if validated_receipt
                else {}
            ),
            "result": res,
        }
    finally:
        if lock_acquired:
            try:
                conn.autocommit = True
            except Exception:
                pass
            _release_advisory_lock(conn)
        try:
            conn.close()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Subcommand: `baseline` (SPEC §3 #7)
# ---------------------------------------------------------------------------
def _require_all_domains_checked(checked: dict[str, int], domains: Sequence[str]) -> None:
    missing = sorted(set(domains) - set(checked))
    if missing:
        raise PgMigrateError(
            "baseline_catalog_diff_incomplete",
            f"REFUSED: no pg_catalog_diff result for domain(s) {missing}; every domain must report 0",
            exit_code=EXIT_REFUSED,
        )


def _select_files_at_commit(
    ordered: Sequence[MigrationFile], *, repo_root: Path, commit_sha: str
) -> tuple[str, list[MigrationFile], list[str]]:
    """Return (full sha, files that exist byte-identically at `commit_sha`, keys absent from it)."""
    rc, full, _ = afs._run_git(repo_root, ["rev-parse", "--verify", "--quiet", f"{commit_sha}^{{commit}}"])
    if rc != 0:
        raise PgMigrateError(
            "baseline_commit_not_found", f"REFUSED: commit {commit_sha!r} not found in repo", exit_code=EXIT_REFUSED
        )
    present: list[MigrationFile] = []
    absent: list[str] = []
    for mf in ordered:
        rc, blob, _ = afs._run_git(repo_root, ["rev-parse", "--verify", "--quiet", f"{full}:scripts/cloudsql/{mf.ledger_key}"])
        if rc != 0:
            absent.append(mf.ledger_key)
            continue
        rc, disk_blob, _ = afs._run_git(repo_root, ["hash-object", "--no-filters", "--", str(mf.abs_path)])
        if rc != 0 or disk_blob != blob:
            raise PgMigrateError(
                "baseline_file_differs_from_commit",
                f"REFUSED: {mf.ledger_key} on disk differs from commit {full[:12]}",
                exit_code=EXIT_REFUSED,
            )
        present.append(mf)
    return full, present, absent


def _verify_catalog_diff_zero(
    conn: Any,
    *,
    catalog_diff_reports: Sequence[Path] | None = None,
    logical_dir: Path | None = None,
    exclusions_path: Path | None = None,
    domains: Sequence[str] = D1_PAIRED_DOMAINS,
) -> dict[str, Any]:
    """Verify `pg_catalog_diff` == 0 across target domains (from JSON reports OR live catalog diff)."""
    checked: dict[str, int] = {}

    if catalog_diff_reports:
        for rp in catalog_diff_reports:
            if not rp.is_file():
                raise PgMigrateError(
                    "baseline_missing_catalog_diff_report",
                    f"REFUSED: catalog diff report not found: {rp}",
                    exit_code=EXIT_REFUSED,
                )
            doc = json.loads(rp.read_text(encoding="utf-8"))
            dom = doc.get("domain")
            diff_count = doc.get("diff_count")
            if dom not in domains or not isinstance(diff_count, int) or isinstance(diff_count, bool):
                raise PgMigrateError(
                    "baseline_invalid_catalog_diff_report",
                    f"REFUSED: catalog diff report {rp} missing a known domain or integer diff_count",
                    exit_code=EXIT_REFUSED,
                )
            checked[dom] = diff_count
            if diff_count != 0:
                raise PgMigrateError(
                    "baseline_refused_catalog_diff_nonzero",
                    f"REFUSED: pg_catalog_diff for domain {dom!r} reported diff_count={diff_count} (must be 0)",
                    exit_code=EXIT_REFUSED,
                )
        _require_all_domains_checked(checked, domains)
        return {"mode": "reports", "domains_checked": checked}

    if logical_dir is not None:
        import build_pg_ddl as bpd
        import pg_catalog_diff as pcd

        excl = bpd.load_exclusions(exclusions_path)
        found_any = False
        for dom in domains:
            lpath = logical_dir / f"{dom}.logical.json"
            if not lpath.is_file():
                lpath = logical_dir / f"{dom}.json"
            if not lpath.is_file():
                continue
            found_any = True
            logical = json.loads(lpath.read_text(encoding="utf-8"))
            pg_cat = pcd.inspect_pg_domain_catalog(conn, dom)
            report = pcd.diff_pg_catalog_against_logical(pg_cat, logical, exclusions=excl)
            dc = int(report["diff_count"])
            checked[dom] = dc
            if dc != 0:
                raise PgMigrateError(
                    "baseline_refused_catalog_diff_nonzero",
                    f"REFUSED: live pg_catalog_diff for domain {dom!r} reported diff_count={dc} (must be 0)",
                    exit_code=EXIT_REFUSED,
                )
        if not found_any:
            raise PgMigrateError(
                "baseline_no_logical_schemas_found",
                f"REFUSED: no domain logical schema JSON files found under {logical_dir}",
                exit_code=EXIT_REFUSED,
            )
        _require_all_domains_checked(checked, domains)
        return {"mode": "live_catalog_diff", "domains_checked": checked}

    raise PgMigrateError(
        "baseline_requires_catalog_diff_verification",
        "REFUSED: baseline requires --catalog-diff-report <json> or --logical-dir <dir> proving pg_catalog_diff == 0",
        exit_code=EXIT_REFUSED,
    )


def cmd_baseline(
    pg_spec: fpc.PgConnSpec,
    *,
    repo_root: Path,
    commit_sha: str,
    migrations_dir: Path | None = None,
    catalog_diff_reports: Sequence[Path] | None = None,
    logical_dir: Path | None = None,
    exclusions_path: Path | None = None,
    run_id: str | None = None,
    set_role: str | None = None,
    advisory_wait_sec: float = DEFAULT_ADVISORY_WAIT_SEC,
) -> dict[str, Any]:
    """Mark all migrations at `--commit <sha>` as `status='baseline'` iff pg_catalog_diff == 0."""
    sha_clean = (commit_sha or "").strip().lower()
    if not _SHA_HEX_RE.fullmatch(sha_clean):
        raise PgMigrateError(
            "baseline_invalid_commit_sha",
            f"REFUSED: --commit must be a 7-40 hex git SHA, got {commit_sha!r}",
            exit_code=EXIT_REFUSED,
        )

    ordered, static_errors = discover_migrations(repo_root, migrations_dir=migrations_dir)
    if static_errors:
        raise PgMigrateError(
            "static_check_failed",
            f"Static migration validation failed: {'; '.join(static_errors)}",
            exit_code=EXIT_REFUSED,
        )

    sha_clean, to_baseline, not_in_commit = _select_files_at_commit(
        ordered, repo_root=repo_root, commit_sha=sha_clean
    )

    conn = _open_conn_fail_closed(pg_spec, autocommit=True)
    lock_acquired = False
    try:
        _apply_session_role(conn, set_role)
        _acquire_advisory_lock(conn, wait_sec=advisory_wait_sec)
        lock_acquired = True

        diff_info = _verify_catalog_diff_zero(
            conn,
            catalog_diff_reports=catalog_diff_reports,
            logical_dir=logical_dir,
            exclusions_path=exclusions_path,
        )

        now_iso = afs.utc_now_iso()
        recorded: list[str] = []
        must_run: list[str] = []
        conn.autocommit = False
        try:
            with conn.cursor() as cur:
                afs.ensure_ledger_table(cur)
                existing = afs.fetch_ledger(cur)
                for mf in to_baseline:
                    prev = existing.get(mf.ledger_key)
                    if prev is not None and prev.get("status") in ("applied", "baseline"):
                        if not afs.ledger_sha_matches(mf.ledger_key, str(prev.get("sha256")), mf.sha256):
                            raise PgMigrateError(
                                "sha_mismatch_applied",
                                f"REFUSED: {mf.ledger_key} already recorded with different SHA-256",
                                exit_code=EXIT_REFUSED,
                            )
                        continue
                    if mf.domain not in D1_PAIRED_DOMAINS or mf.header.baseline_run:
                        # pg_catalog_diff compares the 7 domains with D1, so it cannot prove a PG-only file
                        # (sv_compat, or `baseline=run`) is already in the database. Leave it pending for `apply`.
                        must_run.append(mf.ledger_key)
                        continue
                    afs.upsert_ledger_row(
                        cur,
                        filename=mf.ledger_key,
                        sha256=mf.sha256,
                        applied_at=now_iso,
                        status="baseline",
                        kind=mf.header.kind,
                        git_sha=sha_clean,
                        run_id=run_id,
                        started_at=now_iso,
                        finished_at=now_iso,
                        error_code=None,
                    )
                    recorded.append(mf.ledger_key)
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise

        return {
            "command": "baseline",
            "status": "BASELINE_OK",
            "commit": sha_clean,
            "catalog_diff": diff_info,
            "recorded_count": len(recorded),
            "recorded": recorded,
            "not_in_commit": not_in_commit,
            "must_run": must_run,
        }
    finally:
        if lock_acquired:
            try:
                conn.autocommit = True
            except Exception:
                pass
            _release_advisory_lock(conn)
        try:
            conn.close()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Safe Markdown Summary (SPEC §5 #8: filename, status, seconds ONLY)
# ---------------------------------------------------------------------------
def render_safe_summary(result: dict[str, Any]) -> str:
    """Render concise Markdown summary with ONLY filename, kind, status, and elapsed seconds."""
    cmd = str(result.get("command") or "pg_migrate")
    status = str(result.get("status") or "UNKNOWN")
    lines = [f"### pg_migrate `{cmd}` — `{status}`", ""]
    rows = result.get("applied") or result.get("files") or []
    if rows:
        lines.append("| File | Kind | Status | Seconds |")
        lines.append("|---|---|---|---|")
        for r in rows:
            fname = str(r.get("filename", ""))
            kind = str(r.get("kind", ""))
            st = str(r.get("status") or r.get("plan_action") or "")
            sec = r.get("elapsed_sec")
            sec_s = f"{sec:.3f}" if isinstance(sec, (int, float)) else "-"
            lines.append(f"| `{fname}` | `{kind}` | `{st}` | {sec_s} |")
    if result.get("result") and isinstance(result["result"], dict):
        r = result["result"]
        lines.append("| File | Kind | Status | Seconds |")
        lines.append("|---|---|---|---|")
        sec = r.get("elapsed_sec")
        sec_s = f"{sec:.3f}" if isinstance(sec, (int, float)) else "-"
        lines.append(f"| `{r.get('filename', '')}` | `{r.get('kind', '')}` | `{r.get('status', '')}` | {sec_s} |")
    if result.get("tables"):
        lines.append("")
        lines.append(f"Target file: `{result.get('filename', '')}`")
        lines.append("")
        lines.append("| Table | Exists | Row Count | Total Bytes |")
        lines.append("|---|---|---|---|")
        for t in result["tables"]:
            lines.append(
                f"| `{t.get('table', '')}` | `{t.get('exists')}` | {t.get('row_count')} | {t.get('total_bytes')} |"
            )
    if result.get("live_services") and isinstance(result["live_services"], dict):
        ls = result["live_services"]
        svcs = ls.get("services") or {}
        if isinstance(svcs, dict) and svcs:
            parts = ", ".join(f"`{k}={str(v)[:12]}`" for k, v in sorted(svcs.items()))
            lines.append("")
            lines.append(f"Live services verified (0 manifest refs): {parts}")
        ss = ls.get("source_search")
        if isinstance(ss, dict) and ss.get("verified"):
            lines.append(
                f"Source full-text search verified: 0 unacknowledged hits "
                f"({int(ss.get('acknowledged_count') or 0)} acknowledged in receipt)"
            )
            for a in ss.get("acknowledged_refs") or []:
                c = f"@{a['commit'][:12]}" if a.get("commit") else ""
                lines.append(f"- `{a['file']}:{a['line']}{c}` {a['reason']}")
    if result.get("db_functions_triggers") and isinstance(result["db_functions_triggers"], dict):
        dbf = result["db_functions_triggers"]
        if dbf.get("verified"):
            lines.append("")
            lines.append(
                f"DB functions/triggers verified: {int(dbf.get('functions_scanned') or 0)} functions, "
                f"{int(dbf.get('triggers_scanned') or 0)} triggers scanned (0 table refs)"
            )
    if result.get("backup_pitr") and isinstance(result["backup_pitr"], dict):
        bp = result["backup_pitr"]
        lines.append("")
        lines.append(
            f"Backup/PITR verified: `pitr_enabled={bp.get('pitr_enabled')}`, "
            f"`latest_backup_at={bp.get('latest_backup_at')}`"
        )
    if result.get("export_receipt") and isinstance(result["export_receipt"], dict):
        er = result["export_receipt"]
        etables = er.get("tables") or []
        if isinstance(etables, list) and etables:
            lines.append("")
            lines.append(f"Export archive verified: {len(etables)} table(s) (existence + size_bytes + sha256 matched)")
    if result.get("destructive_pending"):
        lines.append("")
        lines.append(f"Pending destructive migrations (not applied): {len(result['destructive_pending'])}")
        for df in result["destructive_pending"]:
            lines.append(f"- `{df}`")
    if result.get("failed_retry"):
        lines.append("")
        lines.append(f"Failed migrations with updated SHA (eligible for retry): {len(result['failed_retry'])}")
        for fr in result["failed_retry"]:
            lines.append(f"- `{fr}`")
    if result.get("must_run"):
        lines.append("")
        lines.append(f"Not covered by the baseline, still to be run with `apply`: {len(result['must_run'])}")
        for f in result["must_run"]:
            lines.append(f"- `{f}`")
    if result.get("manual_pg_only"):
        lines.append("")
        lines.append("#### Manual `pg_only/` migrations (run via `psql -f`, not auto-applied)")
        lines.append("")
        lines.append("| File | Kind | Status | Completed |")
        lines.append("|---|---|---|---|")
        for m in result["manual_pg_only"]:
            completed_str = "yes" if m.get("completed") else "no (manual run required)"
            lines.append(
                f"| `{m.get('filename', '')}` | `{m.get('kind', '')}` | `{m.get('plan_action', '')}` | {completed_str} |"
            )
    return "\n".join(lines) + "\n"


def _extract_pg_only_index_targets(sql_text: str) -> list[tuple[str, str]]:
    """Extract `(schema, index_name)` targets from `CREATE [UNIQUE] INDEX ... ON schema.table` statements."""
    cleaned = re.sub(r"/\*[\s\S]*?\*/", " ", sql_text)
    cleaned = re.sub(r"--[^\n]*", "", cleaned)
    targets: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for match in _PG_ONLY_CREATE_INDEX_RE.finditer(cleaned):
        idx = match.group("index").strip().lower()
        schema = (match.group("schema") or "public").strip().lower()
        pair = (schema, idx)
        if pair not in seen:
            seen.add(pair)
            targets.append(pair)
    return targets


def cmd_register_manual_pg_only(
    pg_spec: fpc.PgConnSpec,
    *,
    repo_root: Path,
    target_file: str,
    migrations_dir: Path | None = None,
    verify_indexes: Sequence[str] | None = None,
    git_sha: str | None = None,
    run_id: str | None = None,
    set_role: str | None = None,
) -> dict[str, Any]:
    """CR r5 #3: Register a manually applied `pg_only/` file in `sv_mirror.applied_sql_v1`
    ONLY after verifying every target index exists AND has `pg_index.indisvalid = true`."""
    manual_files, static_errors = discover_pg_only_migrations(repo_root, migrations_dir=migrations_dir)
    if static_errors:
        raise PgMigrateError(
            "static_check_failed",
            f"Static pg_only validation failed: {'; '.join(static_errors)}",
            exit_code=EXIT_REFUSED,
        )
    norm_target = target_file.replace("\\", "/").strip()
    mf: MigrationFile | None = None
    for cand in manual_files:
        if norm_target in (cand.ledger_key, cand.short_key, cand.basename, str(cand.abs_path)):
            mf = cand
            break
    if mf is None:
        raise PgMigrateError(
            "manual_pg_only_file_not_found",
            f"REFUSED: {target_file!r} is not a valid migration under pg_only/",
            exit_code=EXIT_REFUSED,
        )

    # --verify-index only adds checks: the file's own indexes are always verified.
    index_targets = _extract_pg_only_index_targets(mf.abs_path.read_text(encoding="utf-8"))
    if verify_indexes:
        for spec in verify_indexes:
            if "." not in spec:
                raise PgMigrateError(
                    "invalid_verify_index_spec",
                    f"REFUSED: --verify-index must be schema.index_name, got {spec!r}",
                    exit_code=EXIT_REFUSED,
                )
            sch, idx = spec.split(".", 1)
            index_targets.append((sch.strip().lower(), idx.strip().lower()))

    if not index_targets:
        raise PgMigrateError(
            "manual_pg_only_no_verifiable_index",
            f"REFUSED: {mf.ledger_key} has no CREATE INDEX target to verify; pass --verify-index schema.index_name",
            exit_code=EXIT_REFUSED,
        )

    conn = _open_conn_fail_closed(pg_spec, autocommit=False)
    try:
        _apply_session_role(conn, set_role)
        verified_indexes: list[dict[str, Any]] = []
        with conn.cursor() as cur:
            for schema_name, idx_name in index_targets:
                cur.execute(
                    """
                    SELECT i.indisvalid
                      FROM pg_catalog.pg_index i
                      JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
                      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = %s
                       AND c.relname = %s
                    """,
                    (schema_name, idx_name),
                )
                row = cur.fetchone()
                if row is None:
                    conn.rollback()
                    raise PgMigrateError(
                        "manual_index_missing",
                        f"REFUSED: target index {schema_name}.{idx_name} does not exist in PG; run psql -f first",
                        exit_code=EXIT_REFUSED,
                    )
                is_valid = bool(row[0])
                if not is_valid:
                    conn.rollback()
                    raise PgMigrateError(
                        "manual_index_invalid",
                        f"REFUSED: target index {schema_name}.{idx_name} has indisvalid=false; rebuild before registering",
                        exit_code=EXIT_REFUSED,
                    )
                verified_indexes.append({"schema": schema_name, "index": idx_name, "indisvalid": True})

            afs.ensure_ledger_table(cur)
            ledger = afs.fetch_ledger(cur)
            prev = ledger.get(mf.ledger_key)
            if prev is not None and prev.get("status") in ("applied", "baseline"):
                if not afs.ledger_sha_matches(mf.ledger_key, str(prev.get("sha256") or ""), mf.sha256):
                    conn.rollback()
                    raise PgMigrateError(
                        "sha_mismatch_applied",
                        f"REFUSED: {mf.ledger_key} already recorded with different SHA-256",
                        exit_code=EXIT_REFUSED,
                    )
                conn.rollback()
                return {
                    "command": "register-manual",
                    "status": "REGISTER_MANUAL_ALREADY_APPLIED",
                    "filename": mf.ledger_key,
                    "sha256": mf.sha256,
                    "verified_indexes": verified_indexes,
                }

            now_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            afs.upsert_ledger_row(
                cur,
                filename=mf.ledger_key,
                sha256=mf.sha256,
                applied_at=now_iso,
                status="applied",
                kind=mf.header.kind,
                git_sha=git_sha,
                run_id=run_id,
                started_at=now_iso,
                finished_at=now_iso,
                error_code=None,
            )
        conn.commit()
    except PgMigrateError:
        raise
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        try:
            conn.close()
        except Exception:
            pass

    return {
        "command": "register-manual",
        "status": "REGISTER_MANUAL_OK",
        "filename": mf.ledger_key,
        "sha256": mf.sha256,
        "verified_indexes": verified_indexes,
    }


# ---------------------------------------------------------------------------
# CLI Wiring
# ---------------------------------------------------------------------------
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Card #74: Cloud SQL PG16 migration engine, static classifier & 7-domain pairing CLI."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def _add_common(p: argparse.ArgumentParser) -> None:
        fpc.add_formal_target_args(p)
        p.add_argument("--cd-iam-user", default=None, help="CD IAM database user (connects via 127.0.0.1 proxy).")
        p.add_argument("--cd-db", default=fpc.FORMAL_DB_ALLOWLIST, help="CD IAM database name.")
        p.add_argument("--cd-proxy-port", type=int, default=5432, help="Local cloud-sql-proxy TCP port for CD IAM.")
        p.add_argument("--set-role", default=None, help="Optional PostgreSQL role to SET ROLE (e.g. sv_owner).")
        p.add_argument("--repo-root", type=Path, default=DEFAULT_REPO_ROOT, help=argparse.SUPPRESS)
        p.add_argument("--migrations-dir", type=Path, default=None, help=argparse.SUPPRESS)
        p.add_argument("--out", type=Path, default=None, help="Optional JSON receipt output path.")
        p.add_argument("--summary-out", type=Path, default=None, help="Optional Markdown job summary path.")

    p_ci = sub.add_parser("check-ci", help="Run offline static classifier, header, DAG & 7-domain pairing checks.")
    p_ci.add_argument("--repo-root", type=Path, default=DEFAULT_REPO_ROOT, help=argparse.SUPPRESS)
    p_ci.add_argument("--migrations-dir", type=Path, default=None, help=argparse.SUPPRESS)
    p_ci.add_argument("--exempt-path", type=Path, default=None, help=argparse.SUPPRESS)
    p_ci.add_argument("--retired-path", type=Path, default=None, help=argparse.SUPPRESS)
    p_ci.add_argument("--base-ref", default=None, help="Git base ref to detect changed PR files for mixed-kind ban.")
    p_ci.add_argument("--changed-file", action="append", default=None, help="Explicit changed file path (repeatable).")
    p_ci.add_argument("--out", type=Path, default=None, help="Optional JSON receipt output path.")

    p_plan = sub.add_parser("plan", help="Read-only migration plan against live sv_mirror.applied_sql_v1.")
    _add_common(p_plan)

    p_apply = sub.add_parser("apply", help="Apply pending additive PG migrations under advisory lock.")
    _add_common(p_apply)
    p_apply.add_argument("--git-sha", default=None, help="Git commit SHA recorded in ledger.")
    p_apply.add_argument("--run-id", default=None, help="CI/CD run identifier recorded in ledger.")
    p_apply.add_argument("--verify-owner", default=None, help="Verify schema tables owned by role (e.g. sv_owner).")
    p_apply.add_argument("--allow-outside-window", action="store_true", help="Manual emergency override (Wei go required).")
    p_apply.add_argument("--recover", action="store_true", help="Allow retry of a prior failed/running tx=on file.")
    p_apply.add_argument("--advisory-wait-sec", type=float, default=DEFAULT_ADVISORY_WAIT_SEC)
    p_apply.add_argument("--advisory-poll-sec", type=float, default=DEFAULT_ADVISORY_POLL_SEC)
    p_apply.add_argument("--lock-timeout-ms", type=int, default=DEFAULT_TX_ON_LOCK_TIMEOUT_MS)
    p_apply.add_argument("--statement-timeout-ms", type=int, default=DEFAULT_TX_ON_STATEMENT_TIMEOUT_MS)
    p_apply.add_argument("--idle-tx-timeout-ms", type=int, default=DEFAULT_TX_ON_IDLE_TX_TIMEOUT_MS)
    p_apply.add_argument("--max-lock-attempts", type=int, default=DEFAULT_LOCK_MAX_ATTEMPTS)
    p_apply.add_argument("--lock-retry-backoff-sec", type=float, default=DEFAULT_LOCK_RETRY_BACKOFF_SEC)
    p_apply.add_argument("--tx-off-statement-timeout-ms", type=int, default=DEFAULT_TX_OFF_STATEMENT_TIMEOUT_MS)
    p_apply.add_argument("--tx-off-lock-timeout-ms", type=int, default=DEFAULT_TX_OFF_LOCK_TIMEOUT_MS)

    p_insp = sub.add_parser(
        "inspect-destructive",
        help="Read-only pre-approval summary for a destructive migration (targets, row counts, size, live usage, latest backup).",
    )
    _add_common(p_insp)
    p_insp.add_argument("--file", required=True, help="Single destructive migration file path.")
    p_insp.add_argument("--cloudsql-instance", default=None, help="Cloud SQL instance name for live backup & PITR probe.")
    p_insp.add_argument("--backup-probe-cmd", nargs="+", default=None, help=argparse.SUPPRESS)
    p_insp.add_argument("--export-receipt", type=Path, default=None, help="Optional pre-drop JSON export receipt to verify before approval.")
    p_insp.add_argument("--live-service-versions-json", type=Path, default=None, help=argparse.SUPPRESS)
    p_insp.add_argument("--retired-path", type=Path, default=None, help=argparse.SUPPRESS)

    p_dest = sub.add_parser("apply-destructive", help="Apply a single destructive migration with manual approval guards.")
    _add_common(p_dest)
    p_dest.add_argument("--file", required=True, help="Single destructive migration file path.")
    p_dest.add_argument("--execute", action="store_true", required=False)
    p_dest.add_argument("--confirm-destructive", action="store_true", required=False)
    p_dest.add_argument("--cloudsql-instance", default=None, help="Cloud SQL instance name for live backup & PITR probe.")
    p_dest.add_argument("--backup-probe-cmd", nargs="+", default=None, help=argparse.SUPPRESS)
    p_dest.add_argument("--export-receipt", type=Path, default=None, help="Pre-drop JSON export receipt (required for DROP TABLE).")
    p_dest.add_argument("--live-service-versions-json", type=Path, default=None, help=argparse.SUPPRESS)
    p_dest.add_argument("--backup-verified-at", default=None, help="Test-DSN-only ISO-8601 UTC timestamp of latest backup (<24h).")
    p_dest.add_argument("--pitr-enabled", action="store_true", help="Test-DSN-only assertion that PITR is enabled.")
    p_dest.add_argument("--retired-path", type=Path, default=None, help=argparse.SUPPRESS)
    p_dest.add_argument("--git-sha", default=None)
    p_dest.add_argument("--run-id", default=None)
    p_dest.add_argument("--allow-outside-window", action="store_true")
    p_dest.add_argument("--advisory-wait-sec", type=float, default=DEFAULT_ADVISORY_WAIT_SEC)

    p_base = sub.add_parser("baseline", help="Mark migrations at --commit as status='baseline' (requires 0 catalog diffs).")
    _add_common(p_base)
    p_base.add_argument("--commit", required=True, help="Git commit SHA captured in baseline import.")
    p_base.add_argument("--catalog-diff-report", type=Path, action="append", default=None)
    p_base.add_argument("--logical-dir", type=Path, default=None)
    p_base.add_argument("--exclusions", type=Path, default=None)
    p_base.add_argument("--run-id", default=None)
    p_base.add_argument("--advisory-wait-sec", type=float, default=DEFAULT_ADVISORY_WAIT_SEC)

    p_reg = sub.add_parser(
        "register-manual",
        help="Verify target index(es) exist with indisvalid=true, then record a manual pg_only/ file as applied.",
    )
    _add_common(p_reg)
    p_reg.add_argument("--file", required=True, help="Manual pg_only/ migration file path or short key.")
    p_reg.add_argument(
        "--verify-index",
        action="append",
        default=None,
        help="Optional explicit schema.index_name to verify indisvalid=true (repeatable).",
    )
    p_reg.add_argument("--git-sha", default=None, help="Git commit SHA recorded in ledger.")
    p_reg.add_argument("--run-id", default=None, help="Run identifier recorded in ledger.")

    return parser


def _resolve_target_and_secrets(args: argparse.Namespace) -> tuple[fpc.PgConnSpec, str, list[str]]:
    secrets: list[str] = []
    cd_user = getattr(args, "cd_iam_user", None)
    if cd_user:
        if fpc.has_any_formal_flag(args):
            raise PgMigrateError(
                "invalid_connection_args",
                "REFUSED: cannot combine --cd-iam-user with --formal-target flags",
                exit_code=EXIT_REFUSED,
            )
        pg_spec = fpc.build_cd_iam_conn_spec(
            user=cd_user,
            dbname=args.cd_db,
            proxy_port=args.cd_proxy_port,
        )
        secrets.extend(pg_spec.secrets)
        return pg_spec, "", secrets

    pg_spec = fpc.resolve_cli_pg_target(args, require_connection=True, require_local_test_dsn=True)
    assert pg_spec is not None
    dsn = pg_spec.dsn
    secrets.extend(pg_spec.secrets)
    if dsn:
        secrets.extend(fpc.extract_dsn_secrets_with_user(dsn))
    if pg_spec.connect_kwargs:
        for k in ("user", "password", "host"):
            v = pg_spec.connect_kwargs.get(k)
            if isinstance(v, str) and v:
                secrets.append(v)
    return pg_spec, dsn, secrets


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    dsn_for_redact = ""
    secrets: list[str] = []
    # Pre-seed secrets from env DSN / CLI args even if resolution fails early (zero-leak invariant!)
    for env_k in ("PG_DSN", "CLOUDSQL_TEST_PG_DSN"):
        ev = (os.environ.get(env_k) or "").strip()
        if ev:
            dsn_for_redact = dsn_for_redact or ev
            secrets.extend(fpc.extract_dsn_secrets_with_user(ev))
    if getattr(args, "cd_iam_user", None):
        secrets.append(str(args.cd_iam_user))

    try:
        if args.command == "check-ci":
            result = cmd_check_ci(
                repo_root=args.repo_root,
                changed_files=args.changed_file,
                base_ref=args.base_ref,
                exempt_path=args.exempt_path,
                retired_path=args.retired_path,
                migrations_dir=args.migrations_dir,
            )
        else:
            pg_spec, dsn_for_redact, extra_sec = _resolve_target_and_secrets(args)
            secrets.extend(extra_sec)
            if args.command == "plan":
                result = cmd_plan(
                    pg_spec,
                    repo_root=args.repo_root,
                    migrations_dir=args.migrations_dir,
                    set_role=args.set_role,
                )
            elif args.command == "apply":
                result = cmd_apply(
                    pg_spec,
                    repo_root=args.repo_root,
                    migrations_dir=args.migrations_dir,
                    git_sha=args.git_sha,
                    run_id=args.run_id,
                    set_role=args.set_role,
                    verify_owner=args.verify_owner,
                    allow_outside_window=args.allow_outside_window,
                    advisory_wait_sec=args.advisory_wait_sec,
                    advisory_poll_sec=args.advisory_poll_sec,
                    lock_timeout_ms=args.lock_timeout_ms,
                    statement_timeout_ms=args.statement_timeout_ms,
                    idle_tx_timeout_ms=args.idle_tx_timeout_ms,
                    max_lock_attempts=args.max_lock_attempts,
                    lock_retry_backoff_sec=args.lock_retry_backoff_sec,
                    tx_off_statement_timeout_ms=args.tx_off_statement_timeout_ms,
                    tx_off_lock_timeout_ms=args.tx_off_lock_timeout_ms,
                    recover_failed=args.recover,
                )
            elif args.command == "inspect-destructive":
                live_versions = (
                    json.loads(args.live_service_versions_json.read_text(encoding="utf-8"))
                    if args.live_service_versions_json is not None
                    else None
                )
                result = cmd_inspect_destructive(
                    pg_spec,
                    repo_root=args.repo_root,
                    target_file=args.file,
                    cloudsql_instance=args.cloudsql_instance,
                    backup_probe_cmd=args.backup_probe_cmd,
                    export_receipt_path=args.export_receipt,
                    live_service_versions=live_versions,
                    migrations_dir=args.migrations_dir,
                    retired_path=args.retired_path,
                    set_role=args.set_role,
                )
            elif args.command == "apply-destructive":
                live_versions = (
                    json.loads(args.live_service_versions_json.read_text(encoding="utf-8"))
                    if args.live_service_versions_json is not None
                    else None
                )
                result = cmd_apply_destructive(
                    pg_spec,
                    repo_root=args.repo_root,
                    target_file=args.file,
                    execute=args.execute,
                    confirm_destructive=args.confirm_destructive,
                    backup_verified_at=args.backup_verified_at,
                    pitr_enabled=args.pitr_enabled,
                    cloudsql_instance=args.cloudsql_instance,
                    backup_probe_cmd=args.backup_probe_cmd,
                    export_receipt_path=args.export_receipt,
                    live_service_versions=live_versions,
                    migrations_dir=args.migrations_dir,
                    retired_path=args.retired_path,
                    git_sha=args.git_sha,
                    run_id=args.run_id,
                    set_role=args.set_role,
                    allow_outside_window=args.allow_outside_window,
                    advisory_wait_sec=args.advisory_wait_sec,
                )
            elif args.command == "baseline":
                result = cmd_baseline(
                    pg_spec,
                    repo_root=args.repo_root,
                    commit_sha=args.commit,
                    migrations_dir=args.migrations_dir,
                    catalog_diff_reports=args.catalog_diff_report,
                    logical_dir=args.logical_dir,
                    exclusions_path=args.exclusions,
                    run_id=args.run_id,
                    set_role=args.set_role,
                    advisory_wait_sec=args.advisory_wait_sec,
                )
            elif args.command == "register-manual":
                result = cmd_register_manual_pg_only(
                    pg_spec,
                    repo_root=args.repo_root,
                    target_file=args.file,
                    migrations_dir=args.migrations_dir,
                    verify_indexes=args.verify_index,
                    git_sha=args.git_sha,
                    run_id=args.run_id,
                    set_role=args.set_role,
                )
            else:  # pragma: no cover
                raise PgMigrateError("unknown_command", f"Unknown command {args.command!r}", exit_code=EXIT_REFUSED)
    except PgMigrateError as exc:
        msg = fpc.sanitize_error_text(str(exc), dsn=dsn_for_redact, secrets=secrets)
        if exc.receipt is not None:
            redacted_fail = fpc.redact_json_obj(exc.receipt, dsn=dsn_for_redact, secrets=secrets)
            if getattr(args, "out", None) is not None:
                afs.atomic_write_json(args.out, redacted_fail)
            print(json.dumps(redacted_fail, indent=2, ensure_ascii=False))
        sys.stderr.write(f"PG_MIGRATE_FAILED [{exc.error_code}]: {msg}\n")
        return exc.exit_code
    except RuntimeError as exc:
        msg = fpc.sanitize_error_text(str(exc), dsn=dsn_for_redact, secrets=secrets)
        sys.stderr.write(f"PG_MIGRATE_FAILED: {msg}\n")
        return EXIT_REFUSED
    except Exception as exc:
        msg = fpc.format_safe_pg_error(exc, dsn=dsn_for_redact, secrets=secrets)
        sys.stderr.write(f"PG_MIGRATE_FAILED: {msg}\n")
        return EXIT_ERROR

    redacted = fpc.redact_json_obj(result, dsn=dsn_for_redact, secrets=secrets)
    if getattr(args, "out", None) is not None:
        afs.atomic_write_json(args.out, redacted)
    if getattr(args, "summary_out", None) is not None:
        summary_text = fpc.sanitize_error_text(render_safe_summary(redacted), dsn=dsn_for_redact, secrets=secrets)
        args.summary_out.parent.mkdir(parents=True, exist_ok=True)
        args.summary_out.write_text(summary_text, encoding="utf-8")
    print(json.dumps(redacted, indent=2, ensure_ascii=False))

    if args.command == "check-ci" and redacted.get("status") != "CHECK_CI_OK":
        return EXIT_ERROR
    if args.command == "plan" and redacted.get("status") != "PLAN_OK":
        return EXIT_ERROR
    if args.command == "inspect-destructive" and redacted.get("status") != "INSPECT_DESTRUCTIVE_OK":
        return EXIT_REFUSED
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
