#!/usr/bin/env python3
"""Card #958 (P5): Shared constants, canonical checksums, redaction, and guardrails
for Weekend Cutover, PG->D1 Backfill, and 30-Minute Rollback Drill tools.

SPEC references:
  - output/cloudsql-wiring-20261227/SPEC.md §8
  - output/cloudsql-pg-native-cutover-20261225/SPEC.md (#6, #7, 不切的條件, 規則)
  - output/pg-retention-798-20261227/SPEC.md §2, §6, §9
"""
from __future__ import annotations

import datetime as dt
import decimal
import hashlib
import json
import math
import os
import re
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]

if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

# Exact SPEC §8 #2 cutover import order for the 6 non-learning domains.
CUTOVER_DOMAIN_ORDER: tuple[str, ...] = (
    "core",
    "market",
    "research",
    "execution",
    "ops",
    "paper",
)
# SA Decision #2: Fixed 6-domain rollback write-back order (financial/trading domains first).
ROLLBACK_DOMAIN_ORDER: tuple[str, ...] = (
    "execution",
    "paper",
    "core",
    "research",
    "market",
    "ops",
)
ALL_7_DOMAINS: tuple[str, ...] = CUTOVER_DOMAIN_ORDER + ("learning",)

# SA Decision #7: 1/2 trial import MUST target separate DB `sv_trial_20270102`, NEVER prod DB `stockvision`!
PROD_FORMAL_DB_NAME = "stockvision"
TRIAL_FORMAL_DB_NAME = "sv_trial_20270102"

# SA Decision #1: Changelog migration & table metadata.
CHANGELOG_MIGRATION_PATH: Path = (
    SCRIPT_DIR / "pg_migrations" / "sv_compat" / "0005_p5_cutover_changelog_triggers.sql"
)
RETENTION_AUTOVACUUM_MIGRATION_PATH: Path = (
    SCRIPT_DIR / "pg_migrations" / "sv_compat" / "0004_retention_autovacuum_tuning.sql"
)
R4_REQUIRED_TABLES_PATH: Path = REPO_ROOT / "docs" / "live" / "r4_required_tables.json"
CHANGELOG_TABLE_FQN = "sv_compat.p5_cutover_changelog_v1"
CHANGELOG_TRIGGER_PREFIX = "p5_chg_trg_"

# CR r3 D1: Worker background execution tickets running window (minutes).
WORKER_RUNNING_TICKETS_WINDOW_MINUTES = 20

# CR r3 SA #5: Changelog trigger overhead budgets (per-statement ms & largest daily batch sec).
TRIGGER_OVERHEAD_MAX_PER_STMT_MS = 0.2
TRIGGER_OVERHEAD_MAX_DAILY_BATCH_SEC = 5.0

# SA Decision #9 / SPEC §8.6 v3: Default fallback deadline (dynamic per-run deadline is computed via `compute_spec86_deadlines`).
SCHEDULER_RESTORE_DEADLINE_TW = "2027-01-10T20:00:00+08:00"

# SPEC §8.6 v3 (12/31 04:57): Trading-day freeze/switch/rollback windows & deadlines (Asia/Taipei, UTC+8).
TAIPEI_TZ = dt.timezone(dt.timedelta(hours=8))
SPEC86_TRADING_DAY_START_HM: tuple[int, int] = (13, 45)
SPEC86_TRADING_DAY_END_HM: tuple[int, int] = (18, 0)
SPEC86_POST_MARKET_ABORT_HM: tuple[int, int] = (19, 30)
SPEC86_POST_MARKET_UNFREEZE_HM: tuple[int, int] = (20, 0)
SPEC86_OVERNIGHT_ABORT_HM: tuple[int, int] = (5, 30)
SPEC86_OVERNIGHT_UNFREEZE_HM: tuple[int, int] = (6, 0)
SPEC86_EMERGENCY_SELL_RESTORE_HM: tuple[int, int] = (8, 0)
SPEC86_JAN09_DATE = dt.date(2027, 1, 9)
SPEC86_JAN09_MIN_START_HM: tuple[int, int] = (7, 0)
SPEC86_ROLLBACK_LAST_DATE = dt.date(2027, 1, 11)
EMERGENCY_SELL_PRIORITY_SCHEDULERS: tuple[str, ...] = (
    "intraday-check",
    "intraday-check-close-window",
    "eod-exit",
)


class Spec86WindowViolationError(RuntimeError):
    """Raised fail-closed when an operation violates SPEC §8.6 v3 trading-day / deadline rules."""

# M1-c Card #991: Wide-table default page sizes for auto-page-shrink D1 export.
WIDE_TABLE_DEFAULT_PAGE_SIZES: dict[str, int] = {
    "l4_portfolio_plans_v1": 8,
    "daily_recommendations": 200,
}
DEFAULT_WIDE_EXPORT_PAGE_SIZE = 500
DEFAULT_GENERAL_EXPORT_PAGE_SIZE = 5000
D1_RESPONSE_LIMIT_BYTES = 50 * 1024 * 1024  # 50 MB D1 payload limit

# SA Decision #2: D1 REST API batch statement cap.
D1_MAX_BATCH_STATEMENTS = 100

# SA Decision #11 / CR #15: KV cache propagation & readback retry defaults (prod).
# SPEC 8.3 #1: KV takes up to 60s to spread and each instance caches 30s more; wait 120s both ways.
PROD_KV_CACHE_TTL_WAIT_SEC = 120.0
PROD_KV_READBACK_RETRY_TIMEOUT_SEC = 75.0
PROD_KV_READBACK_RETRY_INTERVAL_SEC = 2.0

# SPEC §8 #1: ops & paper MUST be re-captured from current main and rebuilt via build_pg_ddl.py
# so stale DDL never overwrites Card #962 fixes.
MANDATORY_RECAPTURE_DOMAINS: tuple[str, ...] = ("ops", "paper")

# #798 SPEC §2 & §9: 10 active retention jobs to pause before export and on rollback.
ACTIVE_RETENTION_JOBS_10: tuple[str, ...] = (
    "retention-hot-window-drain-predictions",
    "retention-hot-window-drain-decision-log",
    "retention-hot-window-drain-market-broker-rank",
    "retention-hot-window-drain-market-theme",
    "audit-json-retention",
    "retention-archive-only",
    "retention-hot-window-drain",
    "learning-retention-readiness",
    "r2-retention-sweep",
    "orphan-reachability-gc",
)

# #798 SPEC §6 #8: MUST remain paused from pre-cutover until "no rollback" is confirmed.
HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS: tuple[str, ...] = (
    "r2-retention-sweep",
    "orphan-reachability-gc",
)

# SA 12/28: these delete by D1 rules. Once a domain runs on PG they stay paused even if they were on before.
DO_NOT_RESTORE_AFTER_CUTOVER_JOBS: frozenset[str] = frozenset(
    {
        "weekly-cleanup",
        "audit-json-retention",
        "retention-hot-window-drain-market-broker-rank",
        "retention-hot-window-drain-market-theme",
    }
)

# #798 SPEC §6 #7 & §9: The 8 active retention jobs eligible to resume after reconciliation passes.
RESUMABLE_RETENTION_JOBS_8: tuple[str, ...] = tuple(
    job for job in ACTIVE_RETENTION_JOBS_10 if job not in HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS
)

# #798 SPEC §2: 8 currently-paused retention jobs (MUST NOT be resumed automatically on cutover/rollback).
DORMANT_RETENTION_JOBS_8: tuple[str, ...] = (
    "retention-hot-window-drain-price-horizon-v2",
    "retention-hot-window-drain-pit-shadow",
    "retention-hot-window-drain-learning-hot",
    "retention-hot-window-drain-ops-funnel",
    "retention-hot-window-drain-paper",
    "retention-hot-window-drain-market-short",
    "audit-json-retention-paper-pending",
    "audit-json-retention-core",
)

# Read-only monitoring / non-writer scheduler jobs that do not mutate domain tables during freeze.
READONLY_MONITOR_JOBS: frozenset[str] = frozenset(
    {
        "pg-mirror-parity-daily",
        "pg-mirror-parity-weekly",
        "kv-config-drift-check",
        "health-check",
    }
)

# SA Decision #6: Learning dual-write mirror queue tables stay hardcoded on D1 until
# learning stops dual-writing. Never use an unread KV key; exclude from rollback diff!
LEARNING_MIRROR_OUTBOX_TABLES: tuple[str, ...] = (
    "pg_mirror_outbox_v1",
    "pg_mirror_outbox_parts_v1",
)
HARDCODED_D1_ONLY_OPS_TABLES: frozenset[str] = frozenset(LEARNING_MIRROR_OUTBOX_TABLES)
ROUTING_STRICT_KEY = "db:routing:strict"
ROUTING_KEY_PREFIX = "db:routing:v1:"
KV_ROUTING_RUNTIME_REGISTRY_PATH: Path = SCRIPT_DIR / "kv_routing_runtime_registry.json"
REGISTERED_ROUTING_KV_KEYS: tuple[str, ...] = tuple(
    f"{ROUTING_KEY_PREFIX}{d}" for d in ALL_7_DOMAINS
) + (ROUTING_STRICT_KEY,)
WRITE_FREEZE_KV_KEY = "db:maintenance:write_freeze"

# SPEC §8.5 (12/28): Cloudflare Queues paused/resumed during freeze/unfreeze + paired DLQs.
CLOUDFLARE_QUEUES_TO_PAUSE: tuple[str, ...] = (
    "stockvision-update-queue",
    "stockvision-news-queue",
)
CLOUDFLARE_QUEUE_DLQ_MAP: dict[str, str] = {
    "stockvision-update-queue": "stockvision-update-queue-dlq",
    "stockvision-news-queue": "stockvision-news-queue-dlq",
}

# SA #4 (12/28): Official TWSE market closures covering 2026-12-24..2027-01-08 (aligned with r4_gate_policy_v2.json).
TW_OFFICIAL_CLOSURES_DEFAULT: frozenset[str] = frozenset(
    {
        "2026-12-25",
        "2027-01-01",
    }
)

# #798 SPEC §6 Rule 3: Post-T0 retention artifacts excluded from PG->D1 backfill.
RETENTION_RELEASE_TABLES: frozenset[str] = frozenset(
    f"{d}_retention_releases_v1" for d in ALL_7_DOMAINS
)
COLD_AGGREGATE_TABLES: frozenset[str] = frozenset(
    {
        "prediction_cold_stats_v1",
        "meta_shadow_cold_stats_v1",
        "s12_replay_cold_batches_v1",
        "s12_replay_cold_identities_v1",
        "s12_replay_cold_rewards_v1",
    }
)
OPS_RETENTION_LEDGER_TABLES: frozenset[str] = frozenset(
    {
        "data_retention_runs",
        "data_retention_run_items",
        "data_retention_cursors",
    }
)
EXCLUDED_BACKFILL_TABLES: frozenset[str] = (
    RETENTION_RELEASE_TABLES
    | COLD_AGGREGATE_TABLES
    | OPS_RETENTION_LEDGER_TABLES
    | HARDCODED_D1_ONLY_OPS_TABLES
)

ARCHIVE_RUN_ARTIFACT_RETENTION_CLASSES: frozenset[str] = frozenset(
    {"ten_year_cold_archive"}
)
ARCHIVE_RUN_ARTIFACT_SCHEMAS: frozenset[str] = frozenset(
    {
        "d1-retention-hot-window-drain-v1",
        "d1-audit-json-archive-v1",
        "d1-retention-archive-only-v1",
        "s12-replay-cold-projection-v1",
    }
)
R2_JSON_POINTER_SCHEMAS: frozenset[str] = frozenset(
    {
        "d1-audit-json-pointer-v1",
        "strategy-context-pointer-v1",
        "strategy-evidence-pointer-v1",
        "legacy-screener-evidence-pointer-v1",
        "strategy-decision-json-ref-v2",
    }
)

# Financial/accounting tables: receipts/logs report ONLY counts, table names, and column names.
FINANCIAL_TABLE_PREFIXES: tuple[str, ...] = (
    "broker_execution_",
    "risk_audit_log",
    "paper_",
    "realized_pnl",
    "portfolio_",
    "account_",
)

# Maintenance deny-period target dates (#798 §9: 1/9 -> extend to 1/11; SPEC §8 #6: Feb 1st weekend 2/6).
REQUIRED_DENY_DATES_DEFAULT: tuple[str, ...] = (
    "2027-01-09",
    "2027-01-10",
    "2027-01-11",
    "2027-02-06",
)

# The import gate only needs the cutover weekend. 2/6 is a later move of the same deny window
# (SPEC §8 #6), so requiring it here would refuse the import when P0.2 is followed exactly.
CUTOVER_DENY_DATES: tuple[str, ...] = REQUIRED_DENY_DATES_DEFAULT[:3]

ROLLBACK_SLA_MAX_SECONDS: float = 1800.0  # 30 minutes (SPEC §8 #5 & 母 SPEC #7)

# Redaction & secret-leak detection patterns (aligned with E1, Card #972, p12_secret_scan.ps1).
REDACTION_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("pg_uri", re.compile(r"postgres(?:ql)?://[^\s'\"<>]+", re.IGNORECASE)),
    (
        "conninfo_password",
        re.compile(r"(?i)\bpassword\s*=\s*(?:'(?:\\'|[^'])*'|\"(?:\\\"|[^\"])*\"|\S+)"),
    ),
    ("pgpassword_env", re.compile(r"(?i)\bPGPASSWORD\s*=\s*\S+")),
    # PG puts row values in DETAIL/CONTEXT.
    ("pg_error_detail", re.compile(r"(?im)^\s*(?:DETAIL|CONTEXT):.*$")),
    # The server echoes the statement ("LINE 1: ..." + caret) and the rejected value back in the message itself.
    ("pg_error_statement", re.compile(r"(?m)^\s*LINE \d+:.*(?:\n\s*\^\s*$)?")),
    (
        "pg_error_value",
        re.compile(r"(?i)(?:invalid input (?:syntax|value) for [^:\n]+|value out of range|out of range for type [^:\n]+): \"[^\n]*\"|\bvalue \"[^\n]*\" is out of range"),
    ),
    ("bucket_uri", re.compile(r"(?i)\b(?:gs|r2|s3)://[^\s'\"<>]+")),
    ("gcp_project_name", re.compile(r"(?i)\bproject\s*[=:\[ ]\s*\[?[a-z][a-z0-9]*-[a-z0-9-]+")),
    ("gcp_project_number", re.compile(r"\b\d{12}\b")),
    ("uuid", re.compile(r"(?i)\b[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\b")),
    ("anthropic_key", re.compile(r"sk-ant-api[0-9A-Za-z_\-]+")),
    ("github_pat", re.compile(r"github_pat_[0-9A-Za-z_]+")),
    ("cf_user_token", re.compile(r"cfut_[0-9A-Za-z]+")),
    ("google_api_key", re.compile(r"AIza[0-9A-Za-z_\-]{20,}")),
    ("modal_token", re.compile(r"\bas-[0-9A-Za-z]{20,}\b")),
    ("bearer_token", re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{8,}")),
    ("sa_email", re.compile(r"[A-Za-z0-9._+-]+@[A-Za-z0-9._-]+\.(?:iam|developer)\.gserviceaccount\.com\b", re.IGNORECASE)),
    ("email", re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}\b")),
    ("gcp_project_path", re.compile(r"\bprojects/[A-Za-z0-9._-]+\b")),
    ("cloudsql_conn_name", re.compile(r"\b[a-z][a-z0-9-]{4,29}:[a-z]+-[a-z0-9-]+:[A-Za-z0-9._-]+\b")),
    ("cf_account_path", re.compile(r"/accounts/[0-9a-f]{20,}", re.IGNORECASE)),
    ("workers_dev_url", re.compile(r"(?i)[A-Za-z0-9._-]+\.workers\.dev")),
    ("ipv4_address", re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}(?:/\d{1,2})?\b")),
    ("pg_mirror_sig", re.compile(r"(?i)X-PG-Mirror-Sig\s*[:=]\s*['\"]?v1=[0-9a-fA-F]{16,}")),
    ("scram_verifier", re.compile(r"SCRAM-SHA-256\$")),
    ("hex32_token", re.compile(r"\b[0-9a-fA-F]{32}\b")),
)

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class RedactionViolationError(RuntimeError):
    """Raised fail-closed when a receipt or log payload contains unredacted secrets/PII."""


class ProdStepNotImplementedError(RuntimeError):
    """Raised fail-closed when a prod step would report success without doing the work."""


class GoFlagRequiredError(RuntimeError):
    """Raised fail-closed when a prod mutation is attempted without explicit --go."""


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_utc_iso(raw: str) -> dt.datetime:
    s = str(raw or "").strip()
    if not s:
        raise ValueError("Empty UTC timestamp")
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    parsed = dt.datetime.fromisoformat(s)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def qident(name: str) -> str:
    if not _IDENT_RE.fullmatch(name):
        raise ValueError(f"Unsafe SQL identifier: {name!r}")
    return f'"{name}"'


def git_head_sha(repo_root: Path | None = None) -> str:
    root = repo_root or REPO_ROOT
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            cwd=str(root),
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=10,
        ).strip()
        return out or "unknown"
    except Exception:
        return "unknown"


def is_financial_table(table_name: str) -> bool:
    low = (table_name or "").strip().lower()
    return any(low.startswith(p) for p in FINANCIAL_TABLE_PREFIXES)


def require_explicit_go(target: str, apply: bool, go: bool, action: str) -> None:
    """Enforce Wei-go confirmation for any non-local prod mutation."""
    if target == "prod" and apply and not go:
        raise GoFlagRequiredError(
            f"REFUSED: {action} with --target prod --apply requires explicit --go (Wei approval)."
        )


def sanitize_text(text: str, extra_secrets: Iterable[str] = ()) -> str:
    out = str(text or "")
    for label, pat in REDACTION_PATTERNS:
        out = pat.sub(f"<redacted-{label}>", out)
    for sec in extra_secrets:
        if sec and len(sec) >= 4:
            out = out.replace(sec, "<redacted-secret>")
    return out


def scan_for_leaks(
    text: str,
    *,
    extra_forbidden: Iterable[str] = (),
    allow_sha256_hex: bool = True,
) -> list[str]:
    """Scan serialized text/receipt for secret/DSN/account/project/IPv4 leakage.

    Note: 64-hex SHA-256 digests are legitimate in receipts (checksums, git SHAs);
    `hex32_token` only matches standalone 32-char hex tokens (not substrings of 40/64-char SHAs
    because of word boundaries `\\b`).
    """
    _ = allow_sha256_hex
    hits: list[str] = []
    for label, pat in REDACTION_PATTERNS:
        if pat.search(text):
            hits.append(label)
    for tok in extra_forbidden:
        if tok and tok in text:
            hits.append("forbidden_canary")
    return sorted(set(hits))


def assert_receipt_clean(
    payload: Mapping[str, Any] | str,
    *,
    extra_forbidden: Iterable[str] = (),
) -> None:
    raw = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False, sort_keys=True)
    hits = scan_for_leaks(raw, extra_forbidden=extra_forbidden)
    if hits:
        raise RedactionViolationError(f"REFUSED: receipt failed redaction scan: {hits}")


def atomic_write_json(
    path: Path,
    payload: Mapping[str, Any],
    *,
    extra_forbidden: Iterable[str] = (),
) -> Path:
    assert_receipt_clean(payload, extra_forbidden=extra_forbidden)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + f".tmp.{os.getpid()}")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)
    return path


def is_r2_json_pointer(value: Any) -> bool:
    """Detect #798 §6 / auditJsonArchive R2-pointer-replaced JSON values."""
    if not isinstance(value, str):
        return False
    s = value.strip()
    if not (s.startswith("{") and s.endswith("}")):
        return False
    try:
        parsed = json.loads(s)
    except Exception:
        return False
    if not isinstance(parsed, dict):
        return False
    if parsed.get("archived_to_r2") is True:
        return True
    schema_v = str(parsed.get("schema_version") or "")
    return schema_v in R2_JSON_POINTER_SCHEMAS


def is_archive_class_run_artifact(row: Mapping[str, Any]) -> bool:
    """Detect archive-class ops.run_artifacts rows excluded by #798 SPEC §6 Rule 3."""
    ret_cls = str(row.get("retention_class") or "").strip().lower()
    if ret_cls in ARCHIVE_RUN_ARTIFACT_RETENTION_CLASSES:
        return True
    schema_v = str(row.get("schema_version") or "").strip()
    if schema_v in ARCHIVE_RUN_ARTIFACT_SCHEMAS:
        return True
    dom = str(row.get("domain") or "").strip().lower()
    if dom.startswith("retention_") or dom.startswith("audit_json_"):
        return True
    return False


def is_excluded_backfill_table(table_name: str) -> bool:
    low = (table_name or "").strip().lower()
    if low in EXCLUDED_BACKFILL_TABLES:
        return True
    if low.endswith("_retention_releases_v1"):
        return True
    return False


def is_released_floor_row(row: Mapping[str, Any]) -> bool:
    dataset_id = str(row.get("dataset_id") or "")
    artifact_id = str(row.get("artifact_id") or "")
    return dataset_id.endswith(":released_floor") or artifact_id.startswith("released-floor:")


def _canonical_cell(val: Any) -> Any:
    """Convert SQLite / PG cell values into a strict type-tagged JSON representation."""
    if val is None:
        return ["null", None]
    if isinstance(val, bool):
        return ["int", 1 if val else 0]
    if isinstance(val, int):
        return ["int", val]
    if isinstance(val, decimal.Decimal):
        if val.is_nan():
            return ["float", "NaN"]
        if val == int(val):
            return ["int", int(val)]
        return ["float", repr(float(val))]
    if isinstance(val, float):
        if math.isnan(val):
            return ["float", "NaN"]
        if math.isinf(val):
            return ["float", "+Inf" if val > 0 else "-Inf"]
        if val.is_integer() and abs(val) < (1 << 53):
            return ["num", float(val)]
        return ["float", repr(val)]
    if isinstance(val, (bytes, bytearray, memoryview)):
        return ["blob", bytes(val).hex()]
    if isinstance(val, (dt.datetime, dt.date)):
        return ["text", val.isoformat()]
    return ["text", str(val)]


def canonical_row_json(columns: Sequence[str], values: Sequence[Any]) -> str:
    tagged = [_canonical_cell(v) for v in values]
    return json.dumps(
        {"c": list(columns), "v": tagged},
        separators=(",", ":"),
        ensure_ascii=False,
    )


def compute_canonical_table_digest(
    columns: Sequence[str],
    rows: Iterable[Sequence[Any]],
) -> tuple[int, str]:
    """Deterministic order-independent SHA-256 digest & row count over canonicalized rows."""
    encoded_rows = [canonical_row_json(columns, r) for r in rows]
    encoded_rows.sort()
    h = hashlib.sha256()
    h.update(json.dumps(list(columns), separators=(",", ":")).encode("utf-8"))
    h.update(b"\n")
    for line in encoded_rows:
        h.update(line.encode("utf-8"))
        h.update(b"\n")
    return len(encoded_rows), f"sha256:{h.hexdigest()}"


def get_sqlite_table_columns(conn: sqlite3.Connection, table: str) -> list[str]:
    cur = conn.execute(f"PRAGMA table_info({qident(table)})")
    return [str(r[1]) for r in cur.fetchall()]


def get_sqlite_pk_columns(conn: sqlite3.Connection, table: str) -> list[str]:
    cur = conn.execute(f"PRAGMA table_info({qident(table)})")
    pks = [(int(r[5]), str(r[1])) for r in cur.fetchall() if int(r[5]) > 0]
    pks.sort(key=lambda x: x[0])
    return [c for _, c in pks]


def get_sqlite_user_tables(conn: sqlite3.Connection, excluded: Iterable[str] = ()) -> list[str]:
    excl = {t.lower() for t in excluded} | {"sqlite_sequence", "_cf_kv", "d1_migrations"}
    cur = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    )
    return [str(r[0]) for r in cur.fetchall() if str(r[0]).lower() not in excl]


def compute_sqlite_table_checksum(
    conn: sqlite3.Connection,
    table: str,
    columns: Sequence[str] | None = None,
) -> tuple[int, str]:
    cols = list(columns) if columns is not None else get_sqlite_table_columns(conn, table)
    col_sql = ", ".join(qident(c) for c in cols)
    rows = conn.execute(f"SELECT {col_sql} FROM {qident(table)}").fetchall()
    return compute_canonical_table_digest(cols, rows)


def compute_pg_table_checksum(
    cur: Any,
    schema: str,
    table: str,
    columns: Sequence[str],
) -> tuple[int, str]:
    col_sql = ", ".join(qident(c) for c in columns)
    cur.execute(f"SELECT {col_sql} FROM {qident(schema)}.{qident(table)}")
    rows = cur.fetchall()
    return compute_canonical_table_digest(columns, rows)


def parse_deny_period_dates(period: Mapping[str, Any]) -> tuple[dt.date, dt.date]:
    """Parse Cloud SQL denyMaintenancePeriods entry (YYYY-MM-DD or MM-DD)."""
    start_raw = str(period.get("startDate") or period.get("start_date") or "").strip()
    end_raw = str(period.get("endDate") or period.get("end_date") or "").strip()
    if not start_raw or not end_raw:
        raise ValueError(f"Unparseable denyMaintenancePeriod: {period!r}")
    return dt.date.fromisoformat(start_raw), dt.date.fromisoformat(end_raw)


def check_deny_period_coverage(
    deny_periods: Sequence[Mapping[str, Any]],
    required_dates: Sequence[str] = REQUIRED_DENY_DATES_DEFAULT,
) -> dict[str, Any]:
    """Verify Cloud SQL maintenance deny periods cover required cutover & monthly-retrain dates.

    #798 §9: 2027-01-09 12:00 TW is a Cloud SQL maintenance window; deny period MUST cover
             2027-01-09..2027-01-11 (previous 1/2-1/4 window is insufficient!).
    SPEC §8 #6: Also verify coverage for Feb 2027 first weekend (2027-02-06).
    """
    parsed_ranges: list[tuple[dt.date, dt.date]] = []
    parse_errors: list[str] = []
    for p in deny_periods or ():
        try:
            s, e = parse_deny_period_dates(p)
            if e < s:
                parse_errors.append(f"end_before_start:{s.isoformat()}..{e.isoformat()}")
            else:
                parsed_ranges.append((s, e))
        except Exception as exc:
            parse_errors.append(f"invalid_entry:{type(exc).__name__}")

    covered: list[str] = []
    uncovered: list[str] = []
    for d_str in required_dates:
        target = dt.date.fromisoformat(d_str)
        if any(s <= target <= e for s, e in parsed_ranges):
            covered.append(d_str)
        else:
            uncovered.append(d_str)

    ok = len(uncovered) == 0 and len(parse_errors) == 0
    return {
        "ok": ok,
        "required_dates": list(required_dates),
        "covered_dates": covered,
        "uncovered_dates": uncovered,
        "parse_errors": parse_errors,
        "period_count": len(parsed_ranges),
        "remediation_commands": (
            [
                "gcloud sql instances patch stockvision-pg-formal "
                "--deny-maintenance-period-start-date=2027-01-02 "
                "--deny-maintenance-period-end-date=2027-01-11 "
                "--deny-maintenance-period-time=00:00:00",
                "# After 1/11 cutover settles, advance deny window before 2027-02-06:",
                "gcloud sql instances patch stockvision-pg-formal "
                "--deny-maintenance-period-start-date=2027-02-05 "
                "--deny-maintenance-period-end-date=2027-02-08 "
                "--deny-maintenance-period-time=00:00:00",
            ]
            if not ok
            else []
        ),
    }


def load_kv_routing_runtime_registry(path: Path | None = None) -> dict[str, Any]:
    """Load & validate SA Decision #8 runtime-owned KV routing registry (all 7 domains + strict)."""
    reg_path = path or KV_ROUTING_RUNTIME_REGISTRY_PATH
    data = json.loads(reg_path.read_text(encoding="utf-8"))
    if data.get("schema_version") != "stockvision-kv-routing-runtime-registry-v1":
        raise ValueError(f"Invalid kv_routing_runtime_registry schema_version: {data.get('schema_version')!r}")
    keys = data.get("keys")
    if not isinstance(keys, dict):
        raise ValueError("kv_routing_runtime_registry missing keys map")
    missing = [k for k in REGISTERED_ROUTING_KV_KEYS if k not in keys]
    if missing:
        raise ValueError(f"kv_routing_runtime_registry missing required runtime keys: {missing}")
    for k in REGISTERED_ROUTING_KV_KEYS:
        entry = keys[k]
        if entry.get("ownership") != "runtime_owned" or entry.get("drift_policy") != "alert_only_no_auto_writeback":
            raise ValueError(f"kv_routing_runtime_registry invalid policy for {k}: {entry!r}")
    return data


def resolve_d1_database_names_from_wrangler(wrangler_toml: Path | None = None) -> dict[str, str]:
    """Resolve real Cloudflare D1 database_name per StockVision domain from worker/wrangler.toml."""
    import tomllib

    toml_path = wrangler_toml or (REPO_ROOT / "worker" / "wrangler.toml")
    cfg = tomllib.loads(toml_path.read_text(encoding="utf-8"))
    binding_to_domain = {
        "CORE_DB": "core",
        "MARKET_DB": "market",
        "RESEARCH_DB": "research",
        "EXECUTION_DB": "execution",
        "OPS_DB": "ops",
        "PAPER_DB": "paper",
        "LEARNING_DB": "learning",
    }
    resolved: dict[str, str] = {}
    for entry in cfg.get("d1_databases") or []:
        binding = str(entry.get("binding") or "").strip().upper()
        db_name = str(entry.get("database_name") or "").strip()
        if binding in binding_to_domain and db_name:
            resolved[binding_to_domain[binding]] = db_name
    for d in ALL_7_DOMAINS:
        if d not in resolved:
            resolved[d] = f"stockvision-{d}-db"
    return resolved


def load_scheduler_jobs(scheduler_json_path: Path | None = None) -> list[dict[str, Any]]:
    path = scheduler_json_path or (REPO_ROOT / "infra" / "gcp-scheduler-jobs.json")
    data = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(data, dict):
        jobs = data.get("jobs", [])
    elif isinstance(data, list):
        jobs = data
    else:
        jobs = []
    return [j for j in jobs if isinstance(j, dict)]


def trading_days_in_window(
    start_date: str,
    end_date: str,
    *,
    official_closures: Iterable[str] | None = None,
    read_holiday: Callable[[str], str | None] | None = None,
) -> list[str]:
    """Compute every Taiwan trading day in `[start_date, end_date]` inclusive (SA #4).

    Rule aligned with `ml-controller/services/tw_trading_calendar.py` and `r4_gate_policy_v2.json`:
      - Weekends (Sat/Sun) are closed.
      - `official_closures` (defaults to `TW_OFFICIAL_CLOSURES_DEFAULT`, e.g. 2026-12-25 & 2027-01-01) are closed.
      - When `read_holiday` is provided, every remaining weekday checks `holiday:YYYY-MM-DD`; a truthy string
        marks an ad-hoc closure, and any error or non-str/non-None return raises fail-closed!
    """
    start = dt.date.fromisoformat(str(start_date).strip())
    end = dt.date.fromisoformat(str(end_date).strip())
    if end < start:
        raise ValueError(f"Invalid trading window: end {end_date!r} < start {start_date!r}")
    closures = (
        {str(d).strip() for d in official_closures}
        if official_closures is not None
        else set(TW_OFFICIAL_CLOSURES_DEFAULT)
    )
    out: list[str] = []
    cur = start
    while cur <= end:
        if cur.weekday() < 5:
            iso = cur.isoformat()
            if iso not in closures:
                if read_holiday is not None:
                    val = read_holiday(f"holiday:{iso}")
                    if val is not None and not isinstance(val, str):
                        raise ValueError(f"tw_trading_calendar_holiday_value_invalid:{iso}")
                    if bool(val and val.strip()):
                        cur += dt.timedelta(days=1)
                        continue
                out.append(iso)
        cur += dt.timedelta(days=1)
    return out


def is_tw_trading_day(
    day: dt.date,
    *,
    official_closures: Iterable[str] | None = None,
    read_holiday: Callable[[str], str | None] | None = None,
) -> bool:
    """SPEC §8.6 v3 #1/#2: Weekend-first Taiwan trading day check.

    - Saturday/Sunday are ALWAYS non-trading days without querying any holiday table/KV.
    - Mon-Fri: official closures (`TW_OFFICIAL_CLOSURES_DEFAULT`) are non-trading days;
      if `read_holiday` is given and returns a truthy non-empty string for `holiday:YYYY-MM-DD`,
      it is a non-trading day. Any read error or invalid value fails safe to `True` (trading day).
    """
    if day.weekday() >= 5:
        return False
    closures = (
        {str(d).strip() for d in official_closures}
        if official_closures is not None
        else set(TW_OFFICIAL_CLOSURES_DEFAULT)
    )
    iso = day.isoformat()
    if iso in closures:
        return False
    if read_holiday is not None:
        try:
            val = read_holiday(f"holiday:{iso}")
        except Exception:
            return True
        if val is not None and not isinstance(val, str):
            return True
        if bool(val and val.strip()):
            return False
    return True


def compute_spec86_deadlines(
    started_at_utc: dt.datetime,
    *,
    official_closures: Iterable[str] | None = None,
    read_holiday: Callable[[str], str | None] | None = None,
) -> dict[str, Any]:
    """SPEC §8.6 v3 #2: Compute dynamic abort & unfreeze deadlines (TW) from operation start time.

    - Started on a trading day (post-market 13:45-18:00 or emergency): abort 19:30 TW, unfreeze 20:00 TW.
    - Started on a non-trading day:
      - If next day is a trading day (e.g. Sun 1/10 -> Mon 1/11) and started >= 19:30 TW (overnight):
        abort next day 05:30 TW, unfreeze next day 06:00 TW.
      - If started on Sat 1/9 (next day is Sun 1/10 non-trading): default cutover window ends Sun 20:00 TW
        (abort Sun 19:30 TW), or if started on a non-trading day before 19:30 TW whose next day is a trading
        day (e.g. Sun 1/10 daytime): abort 19:30 TW, unfreeze 20:00 TW (overnight leg 05:30/06:00 applies once >= 19:30).
    """
    if started_at_utc.tzinfo is None:
        started_at_utc = started_at_utc.replace(tzinfo=dt.timezone.utc)
    now_tw = started_at_utc.astimezone(TAIPEI_TZ)
    day = now_tw.date()
    hm = (now_tw.hour, now_tw.minute)
    is_trading = is_tw_trading_day(day, official_closures=official_closures, read_holiday=read_holiday)
    if is_trading:
        if hm < SPEC86_OVERNIGHT_UNFREEZE_HM:
            # Overnight run that crossed midnight into a trading day (e.g. 1/10 -> 1/11 00:00..06:00)
            abort_dt = dt.datetime(day.year, day.month, day.day, *SPEC86_OVERNIGHT_ABORT_HM, tzinfo=TAIPEI_TZ)
            unfreeze_dt = dt.datetime(day.year, day.month, day.day, *SPEC86_OVERNIGHT_UNFREEZE_HM, tzinfo=TAIPEI_TZ)
            kind = "overnight"
        else:
            abort_dt = dt.datetime(day.year, day.month, day.day, *SPEC86_POST_MARKET_ABORT_HM, tzinfo=TAIPEI_TZ)
            unfreeze_dt = dt.datetime(day.year, day.month, day.day, *SPEC86_POST_MARKET_UNFREEZE_HM, tzinfo=TAIPEI_TZ)
            kind = "post_market"
    else:
        next_day = day + dt.timedelta(days=1)
        next_is_trading = is_tw_trading_day(next_day, official_closures=official_closures, read_holiday=read_holiday)
        if not next_is_trading:
            # E.g. Saturday 1/9: weekend cutover runs until Sunday 20:00 TW decision window.
            abort_dt = dt.datetime(next_day.year, next_day.month, next_day.day, *SPEC86_POST_MARKET_ABORT_HM, tzinfo=TAIPEI_TZ)
            unfreeze_dt = dt.datetime(next_day.year, next_day.month, next_day.day, *SPEC86_POST_MARKET_UNFREEZE_HM, tzinfo=TAIPEI_TZ)
            kind = "weekend_cutover"
        elif hm >= SPEC86_POST_MARKET_ABORT_HM:
            # E.g. Sunday 1/10 >= 19:30 TW overnight rollback into Monday 1/11.
            abort_dt = dt.datetime(next_day.year, next_day.month, next_day.day, *SPEC86_OVERNIGHT_ABORT_HM, tzinfo=TAIPEI_TZ)
            unfreeze_dt = dt.datetime(next_day.year, next_day.month, next_day.day, *SPEC86_OVERNIGHT_UNFREEZE_HM, tzinfo=TAIPEI_TZ)
            kind = "overnight"
        else:
            abort_dt = dt.datetime(day.year, day.month, day.day, *SPEC86_POST_MARKET_ABORT_HM, tzinfo=TAIPEI_TZ)
            unfreeze_dt = dt.datetime(day.year, day.month, day.day, *SPEC86_POST_MARKET_UNFREEZE_HM, tzinfo=TAIPEI_TZ)
            kind = "weekend_daytime"
    return {
        "window_kind": kind,
        "trading_day": is_trading,
        "started_at_tw": now_tw.isoformat(),
        "abort_deadline_tw": abort_dt.isoformat(),
        "unfreeze_deadline_tw": unfreeze_dt.isoformat(),
        "abort_deadline_utc": abort_dt.astimezone(dt.timezone.utc),
        "unfreeze_deadline_utc": unfreeze_dt.astimezone(dt.timezone.utc),
    }


def utc_now_dt() -> dt.datetime:
    """Return current UTC datetime (single clock entrypoint for SPEC §8.6 v3 window checks)."""
    return dt.datetime.now(dt.timezone.utc)


def assert_operation_start_window_allowed(
    *,
    action: str,
    now_utc: dt.datetime | None = None,
    official_closures: Iterable[str] | None = None,
    read_holiday: Callable[[str], str | None] | None = None,
    emergency_override: bool = False,
    wei_approval_ref: str | None = None,
    friday_chain_verified: bool | None = None,
) -> dict[str, Any]:
    """SPEC §8.6 v3 #1/#2/#5/#7/#8: Unified start-window guard for freeze, switch, and rollback.

    NEVER called by unfreeze/restore (which are allowed at any time).
    """
    cur_utc = now_utc or utc_now_dt()
    if cur_utc.tzinfo is None:
        cur_utc = cur_utc.replace(tzinfo=dt.timezone.utc)
    now_tw = cur_utc.astimezone(TAIPEI_TZ)
    day = now_tw.date()
    hm = (now_tw.hour, now_tw.minute)
    norm_action = str(action or "").strip().lower()

    if norm_action == "rollback" and day > SPEC86_ROLLBACK_LAST_DATE:
        raise Spec86WindowViolationError(
            f"REFUSED (SPEC §8.6 v3 #8): rollback permanently closed after {SPEC86_ROLLBACK_LAST_DATE.isoformat()} "
            f"(now_tw={now_tw.isoformat()})"
        )

    is_trading = is_tw_trading_day(day, official_closures=official_closures, read_holiday=read_holiday)
    clean_approval = str(wei_approval_ref or "").strip() or None

    if is_trading:
        in_window = SPEC86_TRADING_DAY_START_HM <= hm <= SPEC86_TRADING_DAY_END_HM
        if not in_window:
            if emergency_override:
                if not clean_approval:
                    raise Spec86WindowViolationError(
                        f"REFUSED (SPEC §8.6 v3 #5): emergency_override for {norm_action} outside 13:45-18:00 TW "
                        f"requires explicit wei_approval_ref (now_tw={now_tw.isoformat()})"
                    )
            else:
                raise Spec86WindowViolationError(
                    f"REFUSED (SPEC §8.6 v3 #1): {norm_action} cannot start on trading day {day.isoformat()} "
                    f"at {now_tw.strftime('%H:%M')} TW (allowed window: 13:45-18:00 TW)"
                )
    else:
        if day == SPEC86_JAN09_DATE and hm < SPEC86_JAN09_MIN_START_HM:
            raise Spec86WindowViolationError(
                f"REFUSED (SPEC §8.6 v3 #1): 2027-01-09 {norm_action} cannot start before 07:00 TW "
                f"(now_tw={now_tw.isoformat()})"
            )
        if day == SPEC86_JAN09_DATE and friday_chain_verified is False:
            raise Spec86WindowViolationError(
                "REFUSED (SPEC §8.6 v3 #1): 2027-01-09 start requires Friday main chain completion verified"
            )

    deadlines = compute_spec86_deadlines(
        cur_utc, official_closures=official_closures, read_holiday=read_holiday
    )
    return {
        "ok": True,
        "action": norm_action,
        "now_tw": now_tw.isoformat(),
        "trading_day": is_trading,
        "emergency_override": bool(emergency_override),
        "wei_approval_ref": clean_approval if emergency_override else None,
        "window_kind": deadlines["window_kind"],
        "abort_deadline_tw": deadlines["abort_deadline_tw"],
        "unfreeze_deadline_tw": deadlines["unfreeze_deadline_tw"],
    }


def _parse_cron_field(expr: str, min_val: int, max_val: int, *, dow_mode: bool = False) -> set[int]:
    out: set[int] = set()
    for part in str(expr).strip().split(","):
        part = part.strip()
        if not part:
            continue
        step = 1
        if "/" in part:
            base, step_s = part.split("/", 1)
            step = max(1, int(step_s))
        else:
            base = part
        if base == "*":
            lo, hi = min_val, max_val
        elif "-" in base:
            lo_s, hi_s = base.split("-", 1)
            lo, hi = int(lo_s), int(hi_s)
        else:
            lo = hi = int(base)
        for v in range(lo, hi + 1, step):
            if dow_mode and v == 7:
                out.add(0)
            elif min_val <= v <= max_val:
                out.add(v)
    return out


def compute_missed_scheduled_jobs(
    freeze_started_utc: str | dt.datetime,
    unfreeze_completed_utc: str | dt.datetime,
    scheduler_jobs: Sequence[Mapping[str, Any]],
    *,
    exclude_do_not_restore: bool = True,
    original_job_states: Mapping[str, str] | None = None,
) -> list[dict[str, Any]]:
    """SPEC §8.6 v3 #9: List jobs that should have fired during `[freeze_started_utc, unfreeze_completed_utc]`.

    Includes weekend & premarket jobs; excludes §8.3 do-not-restore / hold / dormant jobs (e.g. `weekly-cleanup`)
    and jobs that were already PAUSED before freeze.
    """
    start_dt = (
        parse_utc_iso(freeze_started_utc)
        if isinstance(freeze_started_utc, str)
        else freeze_started_utc
    )
    end_dt = (
        parse_utc_iso(unfreeze_completed_utc)
        if isinstance(unfreeze_completed_utc, str)
        else unfreeze_completed_utc
    )
    if start_dt.tzinfo is None:
        start_dt = start_dt.replace(tzinfo=dt.timezone.utc)
    if end_dt.tzinfo is None:
        end_dt = end_dt.replace(tzinfo=dt.timezone.utc)
    if end_dt <= start_dt:
        return []

    # Cap minute scan at 72h to keep deterministic O(minutes) runtime even for synthetic tests.
    max_end = min(end_dt, start_dt + dt.timedelta(hours=72))
    excluded_ids: set[str] = set()
    if exclude_do_not_restore:
        excluded_ids.update(DO_NOT_RESTORE_AFTER_CUTOVER_JOBS)
        excluded_ids.update(HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS)
        excluded_ids.update(DORMANT_RETENTION_JOBS_8)

    missed: list[dict[str, Any]] = []
    # Align first tick to the start minute (inclusive) up to end minute (inclusive).
    first_tick_utc = start_dt.replace(second=0, microsecond=0)
    if first_tick_utc < start_dt:
        first_tick_utc += dt.timedelta(minutes=1)
    total_minutes = int((max_end - first_tick_utc).total_seconds() // 60) + 1
    if total_minutes <= 0:
        return []

    for job in scheduler_jobs:
        jid = str(job.get("id") or "").strip()
        if not jid or jid in excluded_ids:
            continue
        if original_job_states is not None:
            st = str(original_job_states.get(jid) or "").upper()
            if st and st != "ENABLED":
                continue
        elif str(job.get("state") or "ENABLED").upper() == "PAUSED":
            continue
        sched = str(job.get("schedule") or "").strip()
        parts = sched.split()
        if len(parts) != 5:
            continue
        tz_name = str(job.get("timeZone") or "Asia/Taipei").strip()
        tz = dt.timezone.utc if tz_name.upper() in ("UTC", "ETC/UTC") else TAIPEI_TZ
        try:
            mins = _parse_cron_field(parts[0], 0, 59)
            hours = _parse_cron_field(parts[1], 0, 23)
            doms = _parse_cron_field(parts[2], 1, 31)
            months = _parse_cron_field(parts[3], 1, 12)
            dows = _parse_cron_field(parts[4], 0, 7, dow_mode=True)
        except ValueError:
            continue
        dom_star = parts[2].strip() == "*"
        dow_star = parts[4].strip() == "*"

        first_hit_tw: str | None = None
        last_hit_tw: str | None = None
        hit_count = 0
        for offset in range(total_minutes):
            t_local = (first_tick_utc + dt.timedelta(minutes=offset)).astimezone(tz)
            if t_local.minute not in mins or t_local.hour not in hours or t_local.month not in months:
                continue
            # Cron dow: Sun=0, Mon=1..Sat=6; Python weekday(): Mon=0..Sun=6
            cron_dow = (t_local.weekday() + 1) % 7
            dom_match = t_local.day in doms
            dow_match = cron_dow in dows
            if not dom_star and not dow_star:
                day_ok = dom_match or dow_match
            else:
                day_ok = dom_match and dow_match
            if day_ok:
                hit_count += 1
                ts_tw = t_local.astimezone(TAIPEI_TZ).isoformat()
                if first_hit_tw is None:
                    first_hit_tw = ts_tw
                last_hit_tw = ts_tw
        if hit_count > 0:
            missed.append(
                {
                    "job_id": jid,
                    "schedule": sched,
                    "timezone": tz_name,
                    "missed_count": hit_count,
                    "first_missed_tw": first_hit_tw,
                    "last_missed_tw": last_hit_tw,
                }
            )
    missed.sort(key=lambda x: (str(x.get("first_missed_tw") or ""), str(x["job_id"])))
    return missed


def load_r4_required_tables(path: Path | None = None) -> dict[str, tuple[str, ...]]:
    """SA #2 (12/28): Load the single shared required-tables list for R4 receipts (owned by PR #1000 / Card #1021)."""
    src = path or R4_REQUIRED_TABLES_PATH
    if not src.is_file():
        raise FileNotFoundError(f"R4 required tables manifest missing: {src}")
    raw = json.loads(src.read_text(encoding="utf-8"))
    domains_raw = raw.get("domains") if isinstance(raw, Mapping) else None
    if not isinstance(domains_raw, Mapping) or not domains_raw:
        raise ValueError(f"Invalid R4 required tables manifest: {src}")
    out: dict[str, tuple[str, ...]] = {}
    for dom, tables in domains_raw.items():
        if not isinstance(tables, list) or not tables:
            raise ValueError(f"Invalid table list for domain {dom!r} in {src}")
        clean = tuple(str(t).strip() for t in tables if str(t).strip())
        if len(clean) != len(tables):
            raise ValueError(f"Empty table name for domain {dom!r} in {src}")
        out[str(dom).strip().lower()] = clean
    return out


def classify_freeze_targets(scheduler_jobs: Sequence[Mapping[str, Any]]) -> dict[str, list[str]]:
    """Return active retention jobs (10), dormant retention jobs (8), and write schedulers."""
    all_job_ids = [
        str(j.get("name") or j.get("id") or j.get("job_id") or "").strip()
        for j in scheduler_jobs
    ]
    all_job_ids = [jid for jid in all_job_ids if jid]
    active_ret_set = set(ACTIVE_RETENTION_JOBS_10)
    dormant_ret_set = set(DORMANT_RETENTION_JOBS_8)

    write_schedulers = sorted(
        jid
        for jid in all_job_ids
        if jid not in active_ret_set
        and jid not in dormant_ret_set
        and jid not in READONLY_MONITOR_JOBS
    )
    return {
        "active_retention_jobs_10": list(ACTIVE_RETENTION_JOBS_10),
        "dormant_retention_jobs_8": list(DORMANT_RETENTION_JOBS_8),
        "write_schedulers": write_schedulers,
        "readonly_monitor_jobs": sorted(jid for jid in all_job_ids if jid in READONLY_MONITOR_JOBS),
    }
