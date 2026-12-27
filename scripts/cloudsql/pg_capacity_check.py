#!/usr/bin/env python3
"""Card #798 PR-C (SPEC v2 §4 & §7 PR-C): Read-only PostgreSQL 16 capacity & bloat monitor.

Queries PostgreSQL strictly read-only (`SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY`):
  - Total database size (`pg_database_size(current_database())`)
  - Top N (default 20) largest user tables with total / table / index sizes
  - Live/dead tuple counts, dead-tuple ratio, `last_vacuum`, `last_autovacuum`, and `reloptions`
  - Per-schema size summary
  - Tiered size alert thresholds per SPEC §7 PR-C: 30 GiB (warn) / 60 GiB (high) / 75 GiB (critical)

Safety & Hygiene:
  - Strictly read-only: NEVER executes VACUUM FULL or any DDL/DML.
  - Connection string is read ONLY from env (`--dsn-env`, default PG_RO_DSN / CLOUDSQL_DSN /
    CLOUDSQL_TEST_PG_DSN) or stdin (`--conn-stdin`), NEVER CLI argv.
  - Redacts all DSNs, IPv4s, GCP project paths, SA emails, workers.dev URLs, and 32-hex tokens
    from JSON outputs and error messages.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "stockvision-cloudsql-pg-capacity-v1"

# SPEC §7 PR-C tiered database size thresholds (GiB)
THRESH_WARN_GIB = 30.0
THRESH_HIGH_GIB = 60.0
THRESH_CRITICAL_GIB = 75.0

DEFAULT_TOP_N = 20
DEFAULT_DEAD_RATIO_WARN = 0.20
DEFAULT_DEAD_MIN_TUPLES = 10_000
BYTES_PER_GIB = 1024 ** 3

# SPEC §4: must match pg_migrations/sv_compat/0004_retention_autovacuum_tuning.sql
AUTOVACUUM_TUNED_TABLES: tuple[str, ...] = (
    "learning.predictions",
    "learning.strategy_decision_log",
    "market.canonical_broker_rank_daily",
    "market.stock_theme_features",
    "market.theme_signals",
    "ops.screener_funnel_items",
)
AUTOVACUUM_SCALE_FACTOR = 0.02

REDACTION_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("dsn", re.compile(r"(?i)postgres(?:ql)?://[^\s'\"<>]+")),
    ("ipv4", re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}(?:/\d{1,2})?\b")),
    ("projects_path", re.compile(r"projects/[A-Za-z0-9._-]+")),
    ("sa_email", re.compile(r"[A-Za-z0-9._-]+@[A-Za-z0-9._-]+\.iam\.gserviceaccount\.com", re.I)),
    ("workers_dev_url", re.compile(r"(?i)[A-Za-z0-9._-]+\.workers\.dev")),
    ("cloudsql_instance", re.compile(r"\b[a-z][a-z0-9-]{4,}:[a-z]+-[a-z]+\d:[A-Za-z0-9-]+")),
    ("db_user", re.compile(r"\buser(?:name)? \"[^\"]+\"")),
    ("hex32", re.compile(r"(?i)\b[0-9a-f]{32}\b")),
)


class RedactionViolationError(RuntimeError):
    """Raised fail-closed if sensitive tokens appear in serialized output."""


def sanitize_text(text: str, extra_secrets: tuple[str, ...] = ()) -> str:
    """Mask DSNs, IPv4s, project paths, SA emails, and explicit secrets."""
    out = text or ""
    for _label, pat in REDACTION_PATTERNS:
        out = pat.sub("<redacted>", out)
    for secret in extra_secrets:
        if secret:
            out = out.replace(secret, "<redacted>")
    return out


def scan_redaction(text: str, extra_forbidden: tuple[str, ...] = ()) -> list[str]:
    """Return list of redaction pattern labels found in `text` (empty = clean)."""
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


def resolve_dsn(*, dsn_env: str | None = None, conn_stdin: bool = False) -> str:
    """Resolve PG connection string from stdin or environment variables (never CLI argv)."""
    if conn_stdin:
        raw = sys.stdin.read().strip()
        if not raw:
            raise ValueError("pg_capacity_dsn_stdin_empty")
        if raw.startswith("{"):
            parsed = json.loads(raw)
            dsn = str(parsed.get("dsn") or parsed.get("PG_RO_DSN") or "").strip()
        else:
            dsn = raw.splitlines()[0].strip()
        if not dsn:
            raise ValueError("pg_capacity_dsn_stdin_missing_dsn")
        return dsn

    candidates = [dsn_env] if dsn_env else ["PG_RO_DSN", "CLOUDSQL_DSN", "CLOUDSQL_TEST_PG_DSN"]
    for var in candidates:
        if not var:
            continue
        val = os.environ.get(var, "").strip()
        if val:
            return val
    raise ValueError(f"pg_capacity_dsn_missing:checked={','.join(c for c in candidates if c)}")


def _parse_reloptions(raw: list[str] | None) -> dict[str, str]:
    parsed: dict[str, str] = {}
    for entry in raw or []:
        if "=" in entry:
            k, v = entry.split("=", 1)
            parsed[k.strip()] = v.strip()
    return parsed


def evaluate_capacity_thresholds(
    db_size_bytes: int,
    top_tables: list[dict[str, Any]],
    *,
    warn_gib: float = THRESH_WARN_GIB,
    high_gib: float = THRESH_HIGH_GIB,
    critical_gib: float = THRESH_CRITICAL_GIB,
    dead_ratio_warn: float = DEFAULT_DEAD_RATIO_WARN,
    dead_min_tuples: int = DEFAULT_DEAD_MIN_TUPLES,
) -> dict[str, Any]:
    """Evaluate SPEC §7 PR-C tiered size thresholds (30 / 60 / 75 GiB) and dead-tuple bloat alerts."""
    if db_size_bytes < 0:
        raise ValueError("db_size_bytes must be >= 0")
    if not (0 < warn_gib < high_gib < critical_gib):
        raise ValueError("Thresholds must satisfy 0 < warn_gib < high_gib < critical_gib")

    db_size_gib = round(db_size_bytes / BYTES_PER_GIB, 4)
    if db_size_gib >= critical_gib:
        status = "critical"
        alert_level = "critical_75gib"
        exit_code = 2
    elif db_size_gib >= high_gib:
        status = "high"
        alert_level = "high_60gib"
        exit_code = 1
    elif db_size_gib >= warn_gib:
        status = "warn"
        alert_level = "warning_30gib"
        exit_code = 1
    else:
        status = "ok"
        alert_level = "normal"
        exit_code = 0

    bloat_warnings: list[dict[str, Any]] = []
    for tbl in top_tables:
        live = int(tbl.get("n_live_tup") or 0)
        dead = int(tbl.get("n_dead_tup") or 0)
        total_tup = live + dead
        ratio = float(tbl.get("dead_tuple_ratio") or 0.0)
        if total_tup >= dead_min_tuples and ratio >= dead_ratio_warn:
            bloat_warnings.append(
                {
                    "table": tbl.get("qualified_name"),
                    "n_live_tup": live,
                    "n_dead_tup": dead,
                    "dead_tuple_ratio": ratio,
                    "last_autovacuum": tbl.get("last_autovacuum"),
                    "recommendation": (
                        "Verify autovacuum worker activity and reloptions; "
                        "NEVER run VACUUM FULL (SPEC §4)."
                    ),
                }
            )

    return {
        "db_size_bytes": db_size_bytes,
        "db_size_gib": db_size_gib,
        "status": status,
        "alert_level": alert_level,
        "exit_code": exit_code,
        "thresholds_gib": {
            "warn": warn_gib,
            "high": high_gib,
            "critical": critical_gib,
        },
        "bloat_warnings": bloat_warnings,
    }


def collect_pg_capacity_snapshot(
    dsn: str,
    *,
    top_n: int = DEFAULT_TOP_N,
    warn_gib: float = THRESH_WARN_GIB,
    high_gib: float = THRESH_HIGH_GIB,
    critical_gib: float = THRESH_CRITICAL_GIB,
    statement_timeout_ms: int = 30_000,
) -> dict[str, Any]:
    """Connect read-only to PostgreSQL 16 and collect DB size, top N tables, and bloat metrics."""
    import psycopg  # local import so pure functions work without psycopg

    if top_n < 1 or top_n > 200:
        raise ValueError("top_n must be between 1 and 200")

    extra_secrets = _extract_dsn_secrets(dsn)
    try:
        with psycopg.connect(dsn, autocommit=False) as conn:
            conn.execute("SET TRANSACTION READ ONLY")
            conn.execute(f"SET LOCAL statement_timeout = '{int(statement_timeout_ms)}ms'")
            # Verify read-only session explicitly
            ro_row = conn.execute("SHOW transaction_read_only").fetchone()
            if not ro_row or str(ro_row[0]).lower() != "on":
                raise RuntimeError("pg_capacity_readonly_guard_failed")

            db_row = conn.execute(
                "SELECT pg_database_size(current_database())::bigint, current_database()"
            ).fetchone()
            assert db_row is not None
            db_size_bytes = int(db_row[0])
            db_name = str(db_row[1])

            schema_rows = conn.execute(
                """
                SELECT n.nspname AS schema_name,
                       COUNT(*)::bigint AS table_count,
                       COALESCE(SUM(pg_total_relation_size(c.oid)), 0)::bigint AS total_bytes,
                       COALESCE(SUM(pg_table_size(c.oid)), 0)::bigint AS table_bytes,
                       COALESCE(SUM(pg_indexes_size(c.oid)), 0)::bigint AS index_bytes
                  FROM pg_class c
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE c.relkind IN ('r', 'p')
                   AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
                 GROUP BY n.nspname
                 ORDER BY total_bytes DESC, n.nspname ASC
                """
            ).fetchall()

            schemas = [
                {
                    "schema": str(r[0]),
                    "table_count": int(r[1]),
                    "total_bytes": int(r[2]),
                    "total_gib": round(int(r[2]) / BYTES_PER_GIB, 6),
                    "table_bytes": int(r[3]),
                    "index_bytes": int(r[4]),
                }
                for r in schema_rows
            ]

            table_rows = conn.execute(
                """
                SELECT n.nspname AS schema_name,
                       c.relname AS table_name,
                       pg_total_relation_size(c.oid)::bigint AS total_bytes,
                       pg_table_size(c.oid)::bigint AS table_bytes,
                       pg_relation_size(c.oid)::bigint AS heap_bytes,
                       pg_indexes_size(c.oid)::bigint AS index_bytes,
                       COALESCE(s.n_live_tup, 0)::bigint AS n_live_tup,
                       COALESCE(s.n_dead_tup, 0)::bigint AS n_dead_tup,
                       s.last_vacuum,
                       s.last_autovacuum,
                       COALESCE(s.vacuum_count, 0)::bigint AS vacuum_count,
                       COALESCE(s.autovacuum_count, 0)::bigint AS autovacuum_count,
                       c.reloptions
                  FROM pg_class c
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                  LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
                 WHERE c.relkind IN ('r', 'p')
                   AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
                 ORDER BY pg_total_relation_size(c.oid) DESC, n.nspname ASC, c.relname ASC
                 LIMIT %s
                """,
                (top_n,),
            ).fetchall()

            top_tables: list[dict[str, Any]] = []
            for r in table_rows:
                schema_name = str(r[0])
                table_name = str(r[1])
                live = int(r[6])
                dead = int(r[7])
                denom = live + dead
                ratio = round(dead / denom, 6) if denom > 0 else 0.0
                relopts_raw = list(r[12]) if r[12] else []
                top_tables.append(
                    {
                        "schema": schema_name,
                        "table": table_name,
                        "qualified_name": f"{schema_name}.{table_name}",
                        "total_bytes": int(r[2]),
                        "total_mib": round(int(r[2]) / (1024 ** 2), 4),
                        "table_bytes": int(r[3]),
                        "heap_bytes": int(r[4]),
                        "index_bytes": int(r[5]),
                        "n_live_tup": live,
                        "n_dead_tup": dead,
                        "dead_tuple_ratio": ratio,
                        "last_vacuum": r[8].isoformat() if r[8] is not None else None,
                        "last_autovacuum": r[9].isoformat() if r[9] is not None else None,
                        "vacuum_count": int(r[10]),
                        "autovacuum_count": int(r[11]),
                        "reloptions": _parse_reloptions(relopts_raw),
                    }
                )
            tuning_missing = [
                str(r[0])
                for r in conn.execute(
                    """
                    SELECT n.nspname || '.' || c.relname
                      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname || '.' || c.relname = ANY(%s::text[]) AND c.relkind IN ('r', 'p')
                       AND NOT (%s = ANY(COALESCE(c.reloptions, '{}')))
                     ORDER BY 1
                    """,
                    (list(AUTOVACUUM_TUNED_TABLES), f"autovacuum_vacuum_scale_factor={AUTOVACUUM_SCALE_FACTOR}"),
                ).fetchall()
            ]
            conn.rollback()
    except Exception as exc:
        raise RuntimeError(
            f"pg_capacity_query_failed: {sanitize_text(str(exc), extra_secrets)}"
        ) from None

    evaluation = evaluate_capacity_thresholds(
        db_size_bytes,
        top_tables,
        warn_gib=warn_gib,
        high_gib=high_gib,
        critical_gib=critical_gib,
    )

    report = {
        "schema_version": SCHEMA_VERSION,
        "checked_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "database": db_name,
        "read_only": True,
        "vacuum_full_executed": False,
        "db_size_bytes": evaluation["db_size_bytes"],
        "db_size_gib": evaluation["db_size_gib"],
        "status": evaluation["status"],
        "alert_level": evaluation["alert_level"],
        "exit_code": max(evaluation["exit_code"], 1 if tuning_missing else 0),
        "thresholds_gib": evaluation["thresholds_gib"],
        "bloat_warnings": evaluation["bloat_warnings"],
        "autovacuum_tuning_missing": tuning_missing,
        "schemas": schemas,
        "top_tables": top_tables,
    }

    rendered = json.dumps(report, ensure_ascii=False, indent=2)
    leaks = scan_redaction(rendered, extra_forbidden=extra_secrets)
    if leaks:
        raise RedactionViolationError(f"pg_capacity_redaction_failed:{','.join(sorted(set(leaks)))}")
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Read-only PostgreSQL 16 capacity & bloat monitor (Card #798 PR-C)."
    )
    parser.add_argument(
        "--dsn-env",
        default=None,
        help="Environment variable holding PG DSN (default: PG_RO_DSN / CLOUDSQL_DSN / CLOUDSQL_TEST_PG_DSN).",
    )
    parser.add_argument(
        "--conn-stdin",
        action="store_true",
        help="Read PG DSN (raw line or JSON {\"dsn\": ...}) from stdin.",
    )
    parser.add_argument("--top", type=int, default=DEFAULT_TOP_N, help="Number of largest tables to report (default: 20).")
    parser.add_argument("--warn-gib", type=float, default=THRESH_WARN_GIB, help="Warn threshold in GiB (default: 30).")
    parser.add_argument("--high-gib", type=float, default=THRESH_HIGH_GIB, help="High threshold in GiB (default: 60).")
    parser.add_argument("--critical-gib", type=float, default=THRESH_CRITICAL_GIB, help="Critical threshold in GiB (default: 75).")
    parser.add_argument("--out-json", default=None, help="Optional path to write redacted JSON report.")
    args = parser.parse_args(argv)

    try:
        dsn = resolve_dsn(dsn_env=args.dsn_env, conn_stdin=args.conn_stdin)
        report = collect_pg_capacity_snapshot(
            dsn,
            top_n=args.top,
            warn_gib=args.warn_gib,
            high_gib=args.high_gib,
            critical_gib=args.critical_gib,
        )
    except Exception as exc:
        err = {
            "schema_version": SCHEMA_VERSION,
            "status": "error",
            "error": sanitize_text(str(exc)),
        }
        sys.stderr.write(json.dumps(err, ensure_ascii=False) + "\n")
        return 3

    rendered = json.dumps(report, ensure_ascii=False, indent=2) + "\n"
    if args.out_json:
        Path(args.out_json).write_text(rendered, encoding="utf-8")
    sys.stdout.write(rendered)
    return int(report["exit_code"])


if __name__ == "__main__":
    raise SystemExit(main())
