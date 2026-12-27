#!/usr/bin/env python3
"""Card #798 PR-C (SPEC v2 §7 PR-C & §10): Read-only PostgreSQL 16 retention verifier.

Verifies pre/post deletion invariants, R2 archive checksums, PG release receipts,
released-date floors, and enforces ALL 7 SPEC §10 stop conditions:
  1. row_count_mismatch:
       archived_rows == deleted_rows == receipt.row_count AND
       (rows_before - rows_after == deleted_rows OR exact key-set diff for active tables)
  2. r2_checksum_mismatch:
       computed SHA-256 of archive payload matches receipt.checksum AND PG release receipt checksum
  3. cutoff_inside_hot_window:
       cutoff_date must not encroach into the table's hot retention window
  4. consecutive_lock_timeouts:
       >= 3 consecutive lock timeouts on the same table
  5. batch_elapsed_exceeded:
       single batch elapsed_ms > 60_000 ms (60 seconds)
  6. nightly_delete_spike:
       nightly deleted rows > 3x max daily deleted rows over the trailing 7 days
  7. d1_post_t0_retention_receipt:
       any D1 retention release receipt recorded at or after cutover time T0

Safety & Hygiene:
  - Strictly read-only PG session (`SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY`).
  - Connection string read ONLY from env (`--dsn-env`) or stdin (`--conn-stdin`), NEVER CLI argv.
  - Redacts all secrets, DSNs, IPv4s, SA emails, project paths, and 32-hex tokens.
  - Outputs structured JSON containing all 19 SPEC §10 receipt fields plus `checks` & `stop_conditions`.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import sqlite3
import sys
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "stockvision-cloudsql-pg-retention-check-v1"

# SPEC §10 mandatory 19 receipt fields
SPEC_RECEIPT_FIELDS: tuple[str, ...] = (
    "run_id",
    "source_engine",
    "routing_revision",
    "domain",
    "table",
    "cutoff_date",
    "rows_before",
    "candidates",
    "archived_rows",
    "deleted_rows",
    "rows_after",
    "artifact_id",
    "checksum",
    "released_before_date",
    "lock_wait_ms",
    "elapsed_ms",
    "dead_tuples_after",
    "git_sha",
    "status",
)

ALLOWED_DOMAINS: frozenset[str] = frozenset(
    {"market", "learning", "execution", "ops", "research", "paper", "core"}
)
IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# Active nightly deletion tables + hot retention floors (SPEC §2, §10, retentionHotWindowDrain.ts,
# retentionLearningDrainGates.ts)
HOT_RETENTION_WINDOWS: dict[tuple[str, str], dict[str, Any]] = {
    ("learning", "predictions"): {"min_window": 127, "unit": "days"},
    ("learning", "strategy_decision_log"): {"min_window": 45, "unit": "days"},
    ("market", "canonical_broker_rank_daily"): {"min_window": 90, "unit": "sessions"},
    ("market", "stock_theme_features"): {"min_window": 90, "unit": "sessions"},
    ("market", "theme_signals"): {"min_window": 90, "unit": "sessions"},
    ("ops", "screener_funnel_items"): {"min_window": 90, "unit": "sessions"},
}

# PG row key and date column per table; the row key equals `__cursor_key` in formal R2 archives (PR #965 key map).
TABLE_KEY_AND_DATE: dict[tuple[str, str], tuple[str, str]] = {
    ("learning", "predictions"): ("id", "prediction_date"),
    ("learning", "strategy_decision_log"): ("legacy_rowid", "date"),
    ("market", "canonical_broker_rank_daily"): ("legacy_rowid", "date"),
    ("market", "stock_theme_features"): ("id", "date"),
    ("market", "theme_signals"): ("id", "date"),
    ("ops", "screener_funnel_items"): ("id", "date"),
}
# Tables whose release transaction raises the released-date floor (all active ones except predictions).
FLOOR_TABLES: frozenset[tuple[str, str]] = frozenset(
    {
        ("learning", "strategy_decision_log"),
        ("market", "canonical_broker_rank_daily"),
        ("market", "stock_theme_features"),
        ("market", "theme_signals"),
    }
)
# Conditions that need evidence from the caller. Missing evidence is never reported as "ok".
SKIPPABLE_CONDITIONS: tuple[str, ...] = (
    "r2_checksum",
    "cutoff_window",
    "consecutive_lock_timeouts",
    "nightly_delete_spike",
    "d1_post_t0_receipts",
    "over_delete",
)

MAX_CONSECUTIVE_LOCK_TIMEOUTS = 3
MAX_BATCH_ELAPSED_MS = 60_000
NIGHTLY_SPIKE_MULTIPLIER = 3.0

REDACTION_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("dsn", re.compile(r"(?i)postgres(?:ql)?://[^\s'\"<>]+")),
    ("ipv4", re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}(?:/\d{1,2})?\b")),
    ("projects_path", re.compile(r"projects/[A-Za-z0-9._-]+")),
    ("sa_email", re.compile(r"[A-Za-z0-9._-]+@[A-Za-z0-9._-]+\.iam\.gserviceaccount\.com", re.I)),
    ("workers_dev_url", re.compile(r"(?i)[A-Za-z0-9._-]+\.workers\.dev")),
    ("cloudsql_instance", re.compile(r"\b[a-z][a-z0-9-]{4,}:[a-z]+-[a-z]+\d:[A-Za-z0-9-]+")),
    ("db_user", re.compile(r"\buser(?:name)? \"[^\"]+\"")),
    ("hex32_token", re.compile(r"(?i)\b(?:bearer|token|secret|password|key)[=:\s]+[0-9a-f]{32}\b")),
)


class RedactionViolationError(RuntimeError):
    """Raised fail-closed if sensitive tokens appear in serialized output."""


def sanitize_text(text: str, extra_secrets: tuple[str, ...] = ()) -> str:
    out = text or ""
    for _label, pat in REDACTION_PATTERNS:
        out = pat.sub("<redacted>", out)
    for secret in extra_secrets:
        if secret:
            out = out.replace(secret, "<redacted>")
    return out


def scan_redaction(text: str, extra_forbidden: tuple[str, ...] = ()) -> list[str]:
    hits: list[str] = []
    for label, pat in REDACTION_PATTERNS:
        if pat.search(text):
            hits.append(label)
    for tok in extra_forbidden:
        if tok and tok in text:
            hits.append("env_secret")
    return hits


def _extract_dsn_secrets(dsn: str) -> tuple[str, ...]:
    secrets: list[str] = []
    if dsn:
        secrets.append(dsn)
    m = re.match(r"(?i)^postgres(?:ql)?://([^:/@\s]+)(?::([^@\s]+))?@([^:/\s]+)", dsn or "")
    if m:
        if m.group(2):
            secrets.append(m.group(2))
        if m.group(3) and m.group(3) not in ("localhost", "127.0.0.1"):
            secrets.append(m.group(3))
    m_pw = re.search(r"(?i)\bpassword\s*=\s*'?([^\s']+)'?", dsn or "")
    if m_pw:
        secrets.append(m_pw.group(1))
    for m_host in re.finditer(r"(?i)\bhost(?:addr)?\s*=\s*'?([^\s'&]+)'?", dsn or ""):
        if m_host.group(1) not in ("localhost", "127.0.0.1"):
            secrets.append(m_host.group(1))
    return tuple(dict.fromkeys(s for s in secrets if len(s) >= 4))


def resolve_dsn(*, dsn_env: str | None = None, conn_stdin: bool = False) -> str | None:
    if conn_stdin:
        raw = sys.stdin.read().strip()
        if not raw:
            raise ValueError("pg_retention_check_dsn_stdin_empty")
        if raw.startswith("{"):
            parsed = json.loads(raw)
            dsn = str(parsed.get("dsn") or parsed.get("PG_RO_DSN") or "").strip()
        else:
            dsn = raw.splitlines()[0].strip()
        if not dsn:
            raise ValueError("pg_retention_check_dsn_stdin_missing_dsn")
        return dsn

    candidates = [dsn_env] if dsn_env else ["PG_RO_DSN", "CLOUDSQL_DSN", "CLOUDSQL_TEST_PG_DSN"]
    for var in candidates:
        if not var:
            continue
        val = os.environ.get(var, "").strip()
        if val:
            return val
    return None


def normalize_sha256(value: str | None) -> str | None:
    if value is None:
        return None
    s = str(value).strip().lower()
    if not s:
        return None
    if s.startswith("sha256:"):
        s = s[7:]
    return s


def compute_file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def parse_archive_file_rows(path: Path) -> list[dict[str, Any]] | None:
    """Rows of a formal R2 archive (`payload.rows`, artifactLifecycle.ts), a rehearsal archive, or JSONL."""
    raw = path.read_text(encoding="utf-8")
    stripped = raw.strip()
    if not stripped:
        return []
    try:
        parsed = json.loads(stripped)
        if isinstance(parsed, list):
            return [r for r in parsed if isinstance(r, dict)]
        if isinstance(parsed, dict) and isinstance(parsed.get("payload"), dict):
            parsed = parsed["payload"]
        if isinstance(parsed, dict) and isinstance(parsed.get("rows"), list):
            return [r for r in parsed["rows"] if isinstance(r, dict)]
        return None
    except json.JSONDecodeError:
        rows: list[dict[str, Any]] = []
        for line in stripped.splitlines():
            line = line.strip()
            if not line:
                continue
            item = json.loads(line)
            if isinstance(item, dict):
                rows.append(item)
        return rows


def _parse_iso_timestamp(value: str | None) -> dt.datetime | None:
    if not value:
        return None
    s = str(value).strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    if " " in s and "T" not in s:
        s = s.replace(" ", "T", 1)
    parsed = dt.datetime.fromisoformat(s)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def _validate_ident(name: str, kind: str) -> str:
    if not IDENT_RE.match(name or ""):
        raise ValueError(f"invalid_{kind}_identifier:{name!r}")
    return name


def load_pg_release_state(
    dsn: str,
    *,
    domain: str,
    table: str,
    dataset_id: str | None = None,
    artifact_id: str | None = None,
    key_column: str | None = None,
    deleted_keys: list[Any] | None = None,
    business_date: str | None = None,
    session_window: int | None = None,
    cutoff_date: str | None = None,
    statement_timeout_ms: int = 30_000,
) -> dict[str, Any]:
    """Read-only PG16 snapshot of release receipt, floor marker, row count, dead tuples, and session cutoff."""
    import psycopg

    if domain not in ALLOWED_DOMAINS:
        raise ValueError(f"invalid_domain:{domain}")
    _validate_ident(table, "table")
    release_table = f"{domain}_retention_releases_v1"
    ds_id = dataset_id or table
    extra_secrets = _extract_dsn_secrets(dsn)

    try:
        with psycopg.connect(dsn, autocommit=False) as conn:
            conn.execute("SET TRANSACTION READ ONLY")
            conn.execute(f"SET LOCAL statement_timeout = '{int(statement_timeout_ms)}ms'")
            ro_row = conn.execute("SHOW transaction_read_only").fetchone()
            if not ro_row or str(ro_row[0]).lower() != "on":
                raise RuntimeError("pg_retention_check_readonly_guard_failed")

            row_count = int(
                conn.execute(f'SELECT COUNT(*)::bigint FROM "{domain}"."{table}"').fetchone()[0]
            )

            cold_row_count: int | None = None
            date_column = TABLE_KEY_AND_DATE.get((domain, table), (None, None))[1]
            if date_column and cutoff_date and ISO_DATE_RE.match(cutoff_date):
                cold_row_count = int(
                    conn.execute(
                        f'SELECT COUNT(*)::bigint FROM "{domain}"."{table}" WHERE "{date_column}" < %s',
                        (cutoff_date,),
                    ).fetchone()[0]
                )

            dead_row = conn.execute(
                """
                SELECT COALESCE(n_live_tup, 0)::bigint, COALESCE(n_dead_tup, 0)::bigint
                  FROM pg_stat_user_tables
                 WHERE schemaname = %s AND relname = %s
                """,
                (domain, table),
            ).fetchone()
            live_tup = int(dead_row[0]) if dead_row else 0
            dead_tup = int(dead_row[1]) if dead_row else 0

            db_receipt: dict[str, Any] | None = None
            if artifact_id:
                rec = conn.execute(
                    f"""
                    SELECT artifact_id, checksum, dataset_id, row_count, released_at
                      FROM "{domain}"."{release_table}"
                     WHERE artifact_id = %s
                    """,
                    (artifact_id,),
                ).fetchone()
                if rec:
                    db_receipt = {
                        "artifact_id": str(rec[0]),
                        "checksum": str(rec[1]),
                        "dataset_id": str(rec[2]),
                        "row_count": int(rec[3]),
                        "released_at": str(rec[4]) if rec[4] is not None else None,
                    }

            floor_dataset = f"{ds_id}:released_floor"
            floor_prefix = f"released-floor:{ds_id}:"
            floor_row = conn.execute(
                f"""
                SELECT MAX(artifact_id)
                  FROM "{domain}"."{release_table}"
                 WHERE dataset_id = %s
                """,
                (floor_dataset,),
            ).fetchone()
            floor_marker = str(floor_row[0]) if floor_row and floor_row[0] else None
            floor_date = (
                floor_marker[len(floor_prefix) :]
                if floor_marker and floor_marker.startswith(floor_prefix)
                else None
            )

            still_present_keys: list[Any] = []
            if key_column and deleted_keys:
                _validate_ident(key_column, "key_column")
                # Check if any supposedly deleted key is still present in the PG table.
                if all(isinstance(k, int) and not isinstance(k, bool) for k in deleted_keys):
                    found = conn.execute(
                        f'SELECT "{key_column}" FROM "{domain}"."{table}" WHERE "{key_column}" = ANY(%s::bigint[])',
                        (list(deleted_keys),),
                    ).fetchall()
                else:
                    found = conn.execute(
                        f'SELECT "{key_column}"::text FROM "{domain}"."{table}" WHERE "{key_column}"::text = ANY(%s::text[])',
                        ([str(k) for k in deleted_keys],),
                    ).fetchall()
                still_present_keys = [r[0] for r in found]

            session_cutoff_date: str | None = None
            if business_date and session_window and session_window >= 1:
                has_sessions = conn.execute(
                    """
                    SELECT 1 FROM information_schema.tables
                     WHERE table_schema = 'market' AND table_name = 'market_trading_sessions'
                    """
                ).fetchone()
                if has_sessions:
                    srow = conn.execute(
                        """
                        SELECT session_date
                          FROM market.market_trading_sessions
                         WHERE session_date <= %s
                         ORDER BY session_date DESC
                         LIMIT 1 OFFSET %s
                        """,
                        (business_date, session_window - 1),
                    ).fetchone()
                    if srow and srow[0]:
                        session_cutoff_date = str(srow[0]).strip()

            conn.rollback()
    except Exception as exc:
        raise RuntimeError(
            f"pg_retention_check_query_failed: {sanitize_text(str(exc), extra_secrets)}"
        ) from None

    return {
        "live_row_count": row_count,
        "cold_row_count": cold_row_count,
        "live_tuples": live_tup,
        "dead_tuples": dead_tup,
        "db_receipt": db_receipt,
        "released_floor_date": floor_date,
        "still_present_deleted_keys": still_present_keys,
        "session_cutoff_date": session_cutoff_date,
    }


def load_d1_receipts_from_sqlite(sqlite_path: Path, domain: str) -> list[dict[str, Any]]:
    """Read D1 release receipts from a local SQLite snapshot for post-T0 guard checks."""
    if domain not in ALLOWED_DOMAINS:
        raise ValueError(f"invalid_domain:{domain}")
    table = f"{domain}_retention_releases_v1"
    uri = f"file:{sqlite_path}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    try:
        cur = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name=?", (table,)
        )
        if cur.fetchone() is None:
            return []
        rows = conn.execute(
            f"SELECT artifact_id, checksum, dataset_id, row_count, released_at FROM {table}"
        ).fetchall()
        return [
            {
                "artifact_id": str(r[0]),
                "checksum": str(r[1]),
                "dataset_id": str(r[2]),
                "row_count": int(r[3]),
                "released_at": str(r[4]) if r[4] is not None else None,
                "source_engine": "d1",
            }
            for r in rows
        ]
    finally:
        conn.close()


def evaluate_retention_receipt(
    receipt: dict[str, Any],
    *,
    db_receipt: dict[str, Any] | None = None,
    live_row_count: int | None = None,
    released_floor_date: str | None = None,
    still_present_deleted_keys: list[Any] | None = None,
    archived_keys: list[Any] | None = None,
    deleted_keys: list[Any] | None = None,
    key_diff_mode: bool = False,
    r2_computed_checksum: str | None = None,
    archive_payload_row_count: int | None = None,
    business_date: str | None = None,
    max_allowed_cutoff_date: str | None = None,
    session_cutoff_date: str | None = None,
    consecutive_lock_timeouts: int | None = None,
    nightly_deleted_rows: int | None = None,
    max_7d_deleted_rows: int | None = None,
    t0_utc: str | None = None,
    d1_receipts: list[dict[str, Any]] | None = None,
    expected_dataset_id: str | None = None,
    archive_file_keys: list[Any] | None = None,
    archive_rows_unreadable: bool = False,
    cold_rows_before: int | None = None,
    cold_row_count: int | None = None,
    skip_conditions: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Verify SPEC §10 count/key/checksum/receipt invariants and all 7 stop conditions."""
    stop_conditions: list[dict[str, Any]] = []
    checks: dict[str, Any] = {}

    def add_stop(code: str, detail: str, **extra: Any) -> None:
        entry: dict[str, Any] = {"code": code, "detail": detail}
        entry.update(extra)
        stop_conditions.append(entry)

    # 0. Receipt schema completeness (all 19 SPEC §10 fields)
    unknown_skips = sorted(set(skip_conditions) - set(SKIPPABLE_CONDITIONS))
    if unknown_skips:
        raise ValueError(f"unknown_skip_condition:{','.join(unknown_skips)}")
    not_checked: list[str] = []
    nullable = {"released_before_date"}
    if not int(receipt.get("deleted_rows") or 0):
        nullable |= {"artifact_id", "checksum"}
    missing_fields = [
        f for f in SPEC_RECEIPT_FIELDS if f not in receipt or (receipt[f] in (None, "") and f not in nullable)
    ]
    checks["receipt_fields_present"] = len(missing_fields) == 0
    if missing_fields:
        add_stop("receipt_fields_missing", f"Missing required SPEC §10 fields: {missing_fields}")

    if receipt.get("source_engine") != "pg":
        add_stop("source_engine_invalid", f"source_engine must be 'pg', got {receipt.get('source_engine')!r}")

    domain = str(receipt.get("domain") or "")
    table = str(receipt.get("table") or "")
    rows_before = int(receipt.get("rows_before") or 0)
    archived_rows = int(receipt.get("archived_rows") or 0)
    deleted_rows = int(receipt.get("deleted_rows") or 0)
    rows_after = int(receipt.get("rows_after") or 0)
    cutoff_date = str(receipt.get("cutoff_date") or "")
    elapsed_ms = float(receipt.get("elapsed_ms") or 0.0)
    receipt_checksum = normalize_sha256(receipt.get("checksum"))

    # 1. Stop condition #1: Row count / key-set verification
    count_ok = True
    count_errors: list[str] = []
    if archived_rows != deleted_rows:
        count_ok = False
        count_errors.append(f"archived_rows({archived_rows}) != deleted_rows({deleted_rows})")
    if archive_payload_row_count is not None and archive_payload_row_count != archived_rows:
        count_ok = False
        count_errors.append(
            f"archive_payload_row_count({archive_payload_row_count}) != archived_rows({archived_rows})"
        )
    if deleted_rows > 0:
        if db_receipt is None:
            count_ok = False
            count_errors.append("pg_release_receipt_missing_for_nonzero_delete")
        else:
            db_rc = int(db_receipt.get("row_count") or 0)
            if db_rc != deleted_rows:
                count_ok = False
                count_errors.append(f"db_receipt.row_count({db_rc}) != deleted_rows({deleted_rows})")
            if str(db_receipt.get("artifact_id") or "") != str(receipt.get("artifact_id") or ""):
                count_ok = False
                count_errors.append("db_receipt.artifact_id mismatch")
            want_ds = expected_dataset_id or table
            if str(db_receipt.get("dataset_id") or "") != want_ds:
                count_ok = False
                count_errors.append(f"db_receipt.dataset_id({db_receipt.get('dataset_id')}) != {want_ds}")
        if archive_rows_unreadable:
            count_ok = False
            count_errors.append("archive_file_has_no_readable_rows")
        if archive_file_keys is not None:
            file_keys = set(archive_file_keys)
            if None in file_keys or len(file_keys) != deleted_rows:
                count_ok = False
                count_errors.append(f"archive_file_keys({len(file_keys)}) != deleted_rows({deleted_rows})")
            if deleted_keys is not None and file_keys != set(deleted_keys):
                count_ok = False
                count_errors.append("archive_file_keys != deleted_keys: deleted rows were not the archived rows")
        if cold_rows_before is not None and cold_row_count is not None:
            if cold_rows_before - cold_row_count != deleted_rows:
                count_ok = False
                count_errors.append(
                    f"cold rows {cold_rows_before} -> {cold_row_count} != deleted_rows({deleted_rows})"
                )
        elif key_diff_mode:
            # Concurrent inserts can hide extra deletes in the total; cold dates accept no new rows.
            not_checked.append("over_delete")
    if live_row_count is not None and not key_diff_mode and live_row_count != rows_after:
        count_ok = False
        count_errors.append(f"live_row_count({live_row_count}) != rows_after({rows_after})")

    if key_diff_mode:
        if archived_keys is None or deleted_keys is None:
            count_ok = False
            count_errors.append("key_diff_mode requires archived_keys and deleted_keys")
        else:
            set_arch = set(archived_keys)
            set_del = set(deleted_keys)
            if set_arch != set_del or len(set_del) != deleted_rows:
                count_ok = False
                count_errors.append(
                    f"key_set_mismatch: archived={len(set_arch)}, deleted={len(set_del)}, expected={deleted_rows}"
                )
            if still_present_deleted_keys:
                count_ok = False
                count_errors.append(
                    f"deleted_keys_still_present_in_pg:{len(still_present_deleted_keys)}"
                )
            if rows_after < rows_before - deleted_rows:
                count_ok = False
                count_errors.append(
                    f"unexpected_extra_deletions: rows_before({rows_before}) - deleted({deleted_rows}) > rows_after({rows_after})"
                )
    else:
        if rows_before - rows_after != deleted_rows:
            count_ok = False
            count_errors.append(
                f"rows_before({rows_before}) - rows_after({rows_after}) != deleted_rows({deleted_rows})"
            )
        if still_present_deleted_keys:
            count_ok = False
            count_errors.append(
                f"deleted_keys_still_present_in_pg:{len(still_present_deleted_keys)}"
            )

    checks["row_count_and_keys"] = {"ok": count_ok, "key_diff_mode": key_diff_mode, "errors": count_errors}
    if not count_ok:
        add_stop("row_count_mismatch", "; ".join(count_errors))

    # 2. Stop condition #2: R2 archive checksum match
    checksum_ok = True
    checksum_errors: list[str] = []
    norm_r2 = normalize_sha256(r2_computed_checksum)
    norm_db = normalize_sha256(db_receipt.get("checksum") if db_receipt else None)

    if deleted_rows > 0 and not receipt_checksum:
        checksum_ok = False
        checksum_errors.append("receipt.checksum missing for nonzero delete")
    if norm_r2 is not None and receipt_checksum and norm_r2 != receipt_checksum:
        checksum_ok = False
        checksum_errors.append(f"r2_checksum({norm_r2[:12]}...) != receipt.checksum({receipt_checksum[:12]}...)")
    if norm_db is not None and receipt_checksum and norm_db != receipt_checksum:
        checksum_ok = False
        checksum_errors.append(f"db_receipt.checksum({norm_db[:12]}...) != receipt.checksum({receipt_checksum[:12]}...)")
    if norm_r2 is not None and norm_db is not None and norm_r2 != norm_db:
        checksum_ok = False
        checksum_errors.append("r2_checksum != db_receipt.checksum")

    if deleted_rows > 0 and norm_r2 is None:
        not_checked.append("r2_checksum")
    checks["r2_checksum"] = {"ok": checksum_ok, "errors": checksum_errors}
    if not checksum_ok:
        add_stop("r2_checksum_mismatch", "; ".join(checksum_errors))

    # Floor consistency check (advisory/strict when released_before_date is present)
    expected_floor = receipt.get("released_before_date")
    if deleted_rows > 0 and (domain, table) in FLOOR_TABLES and str(released_floor_date or "") < cutoff_date:
        add_stop(
            "released_floor_mismatch",
            f"PG released_floor_date({released_floor_date}) < cutoff_date({cutoff_date}) after a delete",
        )
    if expected_floor and released_floor_date is not None:
        floor_ok = str(released_floor_date) >= str(expected_floor)
        checks["released_floor"] = {
            "ok": floor_ok,
            "expected": str(expected_floor),
            "actual": str(released_floor_date),
        }
        if not floor_ok:
            add_stop(
                "released_floor_mismatch",
                f"PG released_floor_date({released_floor_date}) < receipt.released_before_date({expected_floor})",
            )

    # 3. Stop condition #3: cutoff_date inside hot retention window
    cutoff_ok = True
    cutoff_bound = max_allowed_cutoff_date
    if not cutoff_bound:
        win = HOT_RETENTION_WINDOWS.get((domain, table))
        if win:
            if win["unit"] == "sessions":
                # No fallback to calendar days: 90 calendar days is a later (looser) cutoff than 90 sessions.
                cutoff_bound = session_cutoff_date
            elif business_date and ISO_DATE_RE.match(business_date):
                bdate = dt.date.fromisoformat(business_date)
                cutoff_bound = (bdate - dt.timedelta(days=int(win["min_window"]))).isoformat()
    if not ISO_DATE_RE.match(cutoff_date):
        cutoff_ok = False
        add_stop("cutoff_inside_hot_window", f"Invalid ISO cutoff_date: {cutoff_date!r}")
    elif cutoff_bound and cutoff_date > cutoff_bound:
        cutoff_ok = False
        add_stop(
            "cutoff_inside_hot_window",
            f"cutoff_date({cutoff_date}) > max_allowed_cutoff_date({cutoff_bound})",
            cutoff_date=cutoff_date,
            max_allowed_cutoff_date=cutoff_bound,
        )
    elif business_date and ISO_DATE_RE.match(business_date) and cutoff_date >= business_date:
        cutoff_ok = False
        add_stop(
            "cutoff_inside_hot_window",
            f"cutoff_date({cutoff_date}) >= business_date({business_date})",
            cutoff_date=cutoff_date,
            business_date=business_date,
        )
    if deleted_rows > 0 and not cutoff_bound:
        if business_date and (domain, table) in HOT_RETENTION_WINDOWS:
            cutoff_ok = False
            add_stop("cutoff_inside_hot_window", "session cutoff unavailable: fewer sessions than the hot window")
        else:
            not_checked.append("cutoff_window")
    checks["cutoff_window"] = {
        "ok": cutoff_ok,
        "cutoff_date": cutoff_date,
        "max_allowed_cutoff_date": cutoff_bound,
    }

    # 4. Stop condition #4: >= 3 consecutive lock timeouts on same table
    if consecutive_lock_timeouts is None:
        if deleted_rows > 0:
            not_checked.append("consecutive_lock_timeouts")
        consecutive_lock_timeouts = 0
    lock_ok = int(consecutive_lock_timeouts) < MAX_CONSECUTIVE_LOCK_TIMEOUTS
    checks["consecutive_lock_timeouts"] = {
        "ok": lock_ok,
        "count": int(consecutive_lock_timeouts),
        "limit": MAX_CONSECUTIVE_LOCK_TIMEOUTS,
    }
    if not lock_ok:
        add_stop(
            "consecutive_lock_timeouts",
            f"consecutive_lock_timeouts({consecutive_lock_timeouts}) >= {MAX_CONSECUTIVE_LOCK_TIMEOUTS}",
        )

    # 5. Stop condition #5: single batch > 60 seconds
    elapsed_ok = elapsed_ms <= MAX_BATCH_ELAPSED_MS
    checks["batch_elapsed_ms"] = {
        "ok": elapsed_ok,
        "elapsed_ms": elapsed_ms,
        "limit_ms": MAX_BATCH_ELAPSED_MS,
    }
    if not elapsed_ok:
        add_stop(
            "batch_elapsed_exceeded",
            f"elapsed_ms({elapsed_ms}) > {MAX_BATCH_ELAPSED_MS}",
        )

    # 6. Stop condition #6: nightly delete > 3x trailing 7-day max
    eff_nightly = deleted_rows if nightly_deleted_rows is None else int(nightly_deleted_rows)
    spike_ok = True
    if deleted_rows > 0 and max_7d_deleted_rows is None:
        not_checked.append("nightly_delete_spike")
    if max_7d_deleted_rows is not None and int(max_7d_deleted_rows) > 0:
        threshold = NIGHTLY_SPIKE_MULTIPLIER * int(max_7d_deleted_rows)
        if eff_nightly > threshold:
            spike_ok = False
            add_stop(
                "nightly_delete_spike",
                f"nightly_deleted_rows({eff_nightly}) > 3 * max_7d_deleted_rows({max_7d_deleted_rows})",
                nightly_deleted_rows=eff_nightly,
                max_7d_deleted_rows=int(max_7d_deleted_rows),
            )
    checks["nightly_delete_spike"] = {
        "ok": spike_ok,
        "nightly_deleted_rows": eff_nightly,
        "max_7d_deleted_rows": max_7d_deleted_rows,
    }

    # 7. Stop condition #7: D1 post-T0 retention receipt detected
    post_t0_hits: list[dict[str, Any]] = []
    if deleted_rows > 0 and (not t0_utc or d1_receipts is None):
        not_checked.append("d1_post_t0_receipts")
    if t0_utc and d1_receipts:
        t0_dt = _parse_iso_timestamp(t0_utc)
        assert t0_dt is not None
        for item in d1_receipts:
            eng = str(item.get("source_engine") or "d1").lower()
            if eng == "pg":
                continue
            rel_dt = _parse_iso_timestamp(item.get("released_at"))
            if rel_dt is not None and rel_dt >= t0_dt:
                post_t0_hits.append(
                    {
                        "artifact_id": item.get("artifact_id"),
                        "dataset_id": item.get("dataset_id"),
                        "released_at": item.get("released_at"),
                    }
                )
    d1_post_t0_ok = len(post_t0_hits) == 0
    checks["d1_post_t0_receipts"] = {
        "ok": d1_post_t0_ok,
        "t0_utc": t0_utc,
        "post_t0_count": len(post_t0_hits),
    }
    if not d1_post_t0_ok:
        add_stop(
            "d1_post_t0_retention_receipt",
            f"Detected {len(post_t0_hits)} D1 retention receipt(s) at or after T0 ({t0_utc})",
            hits=post_t0_hits[:10],
        )

    unchecked = [c for c in not_checked if c not in skip_conditions]
    if unchecked:
        add_stop("condition_not_checked", f"No evidence supplied for: {', '.join(unchecked)}")
    for name in not_checked:
        checks.setdefault(name, {})
        checks[name]["ok"] = None
    ok = len(stop_conditions) == 0
    normalized_receipt = {field: receipt.get(field) for field in SPEC_RECEIPT_FIELDS}
    normalized_receipt["status"] = "ok" if ok else "stop"

    return {
        "schema_version": SCHEMA_VERSION,
        "checked_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "ok": ok,
        "stop_table": not ok,
        "not_checked": not_checked,
        "skipped_conditions": sorted(skip_conditions),
        "stop_codes": [s["code"] for s in stop_conditions],
        "stop_conditions": stop_conditions,
        "checks": checks,
        "receipt": normalized_receipt,
    }


def verify_retention_live(
    receipt: dict[str, Any],
    *,
    dsn: str | None = None,
    archive_file: Path | None = None,
    r2_checksum: str | None = None,
    dataset_id: str | None = None,
    key_column: str | None = None,
    archived_keys: list[Any] | None = None,
    deleted_keys: list[Any] | None = None,
    key_diff_mode: bool = False,
    business_date: str | None = None,
    max_allowed_cutoff_date: str | None = None,
    consecutive_lock_timeouts: int | None = None,
    nightly_deleted_rows: int | None = None,
    max_7d_deleted_rows: int | None = None,
    t0_utc: str | None = None,
    d1_receipts: list[dict[str, Any]] | None = None,
    d1_sqlite_path: Path | None = None,
    cold_rows_before: int | None = None,
    skip_conditions: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Run full read-only PG + archive + D1 post-T0 verification and redact output fail-closed."""
    extra_secrets = _extract_dsn_secrets(dsn or "")

    domain = str(receipt.get("domain") or "")
    table = str(receipt.get("table") or "")
    key_column = key_column or TABLE_KEY_AND_DATE.get((domain, table), (None, None))[0]
    archive_file_keys: list[Any] | None = None
    archive_rows_unreadable = False

    computed_r2 = r2_checksum
    archive_row_count: int | None = None
    if archive_file is not None:
        if not archive_file.is_file():
            computed_r2 = "missing_archive_file"
        else:
            computed_r2 = compute_file_sha256(archive_file)
            parsed_rows = parse_archive_file_rows(archive_file)
            if parsed_rows is not None:
                archive_row_count = len(parsed_rows)
                archive_file_keys = [r.get("__cursor_key", r.get(key_column or "")) for r in parsed_rows]
            else:
                archive_rows_unreadable = True

    win = HOT_RETENTION_WINDOWS.get((domain, table))
    session_window = int(win["min_window"]) if win and win.get("unit") == "sessions" else None

    pg_state: dict[str, Any] = {}
    if dsn:
        pg_state = load_pg_release_state(
            dsn,
            domain=domain,
            table=table,
            dataset_id=dataset_id or table,
            artifact_id=str(receipt.get("artifact_id") or "") or None,
            key_column=key_column,
            deleted_keys=list(dict.fromkeys([*(deleted_keys or []), *(k for k in archive_file_keys or [] if k is not None)])),
            business_date=business_date,
            session_window=session_window,
            cutoff_date=str(receipt.get("cutoff_date") or ""),
        )

    eff_d1_receipts = None if d1_receipts is None else list(d1_receipts)
    if d1_sqlite_path is not None and domain:
        eff_d1_receipts = list(eff_d1_receipts or [])
        eff_d1_receipts.extend(load_d1_receipts_from_sqlite(d1_sqlite_path, domain))

    result = evaluate_retention_receipt(
        receipt,
        db_receipt=pg_state.get("db_receipt"),
        live_row_count=pg_state.get("live_row_count"),
        released_floor_date=pg_state.get("released_floor_date"),
        still_present_deleted_keys=pg_state.get("still_present_deleted_keys"),
        archived_keys=archived_keys,
        deleted_keys=deleted_keys,
        key_diff_mode=key_diff_mode,
        r2_computed_checksum=computed_r2,
        archive_payload_row_count=archive_row_count,
        business_date=business_date,
        max_allowed_cutoff_date=max_allowed_cutoff_date,
        session_cutoff_date=pg_state.get("session_cutoff_date"),
        consecutive_lock_timeouts=consecutive_lock_timeouts,
        nightly_deleted_rows=nightly_deleted_rows,
        max_7d_deleted_rows=max_7d_deleted_rows,
        t0_utc=t0_utc,
        d1_receipts=eff_d1_receipts,
        expected_dataset_id=dataset_id or table,
        archive_file_keys=archive_file_keys,
        archive_rows_unreadable=archive_rows_unreadable,
        cold_rows_before=cold_rows_before,
        cold_row_count=pg_state.get("cold_row_count"),
        skip_conditions=skip_conditions,
    )

    rendered = json.dumps(result, ensure_ascii=False, indent=2)
    leaks = scan_redaction(rendered, extra_forbidden=extra_secrets)
    if leaks:
        raise RedactionViolationError(
            f"pg_retention_check_redaction_failed:{','.join(sorted(set(leaks)))}"
        )
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Read-only PG16 retention verifier & SPEC §10 stop-condition checker (Card #798 PR-C)."
    )
    parser.add_argument("--receipt-json", required=True, help="Path to SPEC §10 receipt JSON file.")
    parser.add_argument("--dsn-env", default=None, help="Env var name holding PG DSN (never raw DSN in argv).")
    parser.add_argument("--conn-stdin", action="store_true", help="Read PG DSN from stdin.")
    parser.add_argument("--no-pg", action="store_true", help="Offline check without connecting to PG.")
    parser.add_argument("--archive-file", default=None, help="Local copy of R2 archive payload to hash & verify.")
    parser.add_argument("--r2-checksum", default=None, help="Pre-read R2 object SHA-256 checksum.")
    parser.add_argument("--dataset-id", default=None, help="Dataset ID if different from table name.")
    parser.add_argument("--key-column", default=None, help="Primary/key column name for key-diff verification.")
    parser.add_argument("--keys-json", default=None, help="JSON file with {\"archived_keys\": [...], \"deleted_keys\": [...]}.")
    parser.add_argument("--key-diff-mode", action="store_true", help="Use key-set diff for active tables with concurrent writes.")
    parser.add_argument("--business-date", default=None, help="Business date (YYYY-MM-DD) for hot-window cutoff validation.")
    parser.add_argument("--max-allowed-cutoff-date", default=None, help="Explicit upper bound for cutoff_date (YYYY-MM-DD).")
    parser.add_argument("--consecutive-lock-timeouts", type=int, default=None, help="Consecutive lock timeouts on this table.")
    parser.add_argument("--nightly-deleted-rows", type=int, default=None, help="Cumulative nightly deleted rows.")
    parser.add_argument("--max-7d-deleted-rows", type=int, default=None, help="Max daily deleted rows in last 7 days.")
    parser.add_argument("--t0-utc", default=None, help="Cutover timestamp T0 (ISO-8601 UTC) for D1 post-T0 guard.")
    parser.add_argument("--d1-receipts-json", default=None, help="JSON list of D1 release receipts.")
    parser.add_argument("--d1-sqlite-path", default=None, help="Read-only D1 SQLite snapshot path.")
    parser.add_argument("--cold-rows-before", type=int, default=None, help="Rows older than cutoff_date before the delete (required with --key-diff-mode).")
    parser.add_argument("--skip-condition", action="append", default=[], choices=SKIPPABLE_CONDITIONS, help="Accept a condition without evidence; recorded in the report (repeatable).")
    parser.add_argument("--out-json", default=None, help="Optional path to write redacted JSON verification report.")
    args = parser.parse_args(argv)

    try:
        raw_receipt = json.loads(Path(args.receipt_json).read_text(encoding="utf-8"))
        receipt = raw_receipt.get("receipt", raw_receipt) if isinstance(raw_receipt, dict) else {}
        dsn = None if args.no_pg else resolve_dsn(dsn_env=args.dsn_env, conn_stdin=args.conn_stdin)
        if dsn is None and not args.no_pg:
            raise ValueError("pg_retention_check_dsn_missing")

        archived_keys = None
        deleted_keys = None
        if args.keys_json:
            kdata = json.loads(Path(args.keys_json).read_text(encoding="utf-8"))
            archived_keys = kdata.get("archived_keys")
            deleted_keys = kdata.get("deleted_keys")

        d1_receipts = None
        if args.d1_receipts_json:
            d1_receipts = json.loads(Path(args.d1_receipts_json).read_text(encoding="utf-8"))

        result = verify_retention_live(
            receipt,
            dsn=dsn,
            archive_file=Path(args.archive_file) if args.archive_file else None,
            r2_checksum=args.r2_checksum,
            dataset_id=args.dataset_id,
            key_column=args.key_column,
            archived_keys=archived_keys,
            deleted_keys=deleted_keys,
            key_diff_mode=args.key_diff_mode,
            business_date=args.business_date,
            max_allowed_cutoff_date=args.max_allowed_cutoff_date,
            consecutive_lock_timeouts=args.consecutive_lock_timeouts,
            nightly_deleted_rows=args.nightly_deleted_rows,
            max_7d_deleted_rows=args.max_7d_deleted_rows,
            t0_utc=args.t0_utc,
            d1_receipts=d1_receipts,
            d1_sqlite_path=Path(args.d1_sqlite_path) if args.d1_sqlite_path else None,
            cold_rows_before=args.cold_rows_before,
            skip_conditions=tuple(args.skip_condition),
        )
    except Exception as exc:
        err = {
            "schema_version": SCHEMA_VERSION,
            "ok": False,
            "stop_table": True,
            "error": sanitize_text(str(exc)),
        }
        sys.stderr.write(json.dumps(err, ensure_ascii=False) + "\n")
        return 3

    rendered = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    if args.out_json:
        Path(args.out_json).write_text(rendered, encoding="utf-8")
    sys.stdout.write(rendered)
    return 0 if result["ok"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
