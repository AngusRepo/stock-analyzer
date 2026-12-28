#!/usr/bin/env python3
"""Card #684 (S0-5 r2): Generic 7-Domain PostgreSQL 16 Loader + F8 Retention DELETE Replay.

Adapted from `eval-581-phase2/load_pg_from_jsonl.py`
(reference SHA-256: 31812a568e8cd230056d0a3f1f26fd532ebbfe9034fa1d5f40317542c2f233ca; untouched)
and generalized across all 7 StockVision domains (`learning`, `market`, `ops`, `core`, `paper`,
`research`, `execution`).

r2/r3 Hardening (PR #661 F1, F5, F6, F7, F8 + r3 SA Option 1):
  - F1: Strict export-completeness validation against `export_state.json` / `watermarks.json`
        (every non-excluded v2 table present, `done==True`, required `jsonl_bytes` & `jsonl_sha256`,
        exact `rows` parity, strict per-row JSONL keyset equality against logical columns, `source`
        must be `prod*` unless `--allow-repo-schema`, every `autoincrement==True` table must have
        `sqlite_sequence` entry, partial loads return `PARTIAL_LOAD_OK` — NEVER `LOAD_READBACK_OK`!,
        stale `--out` removed before start, and missing `legacy_rowid` / missing PG sequence fail closed).
        Note on `--tables` partial-load mode: full-domain `30_foreign_keys.sql` validates all domain FKs
        and fails closed if parent tables are omitted from `--tables`; for subset loading either include
        parent tables, supply a subset DDL dir without cross-subset FKs, or use `--no-ddl`.
  - F5: Single-transaction DDL + COPY + indexes + FKs + triggers (`00->10->COPY->20->30->40`);
        ZERO `TRUNCATE ... CASCADE`; refuses existing schema unless `--recreate-schema`; refuses
        `--no-ddl` COPY when target tables have user triggers or incoming FKs; strict localhost-only
        `assert_safe_test_dsn` (no override escape hatch, refuses `hostaddr`/`service`/multi-host remote).
  - F6: `psycopg.Error` sanitizer outputs ONLY `sqlstate`, `constraint_name`, `table_name`,
        `column_name`, `jsonl_line`, and `pk` — NEVER prints `DETAIL` / `CONTEXT` / raw row cell text!
  - F7: Exporter sentinels `__SV_POS_INF__`/`__SV_NEG_INF__` and `__SV_BIGINT__:*` fail closed
        unless an explicit `sa_approved=True` override permits them; `BYTEA` accepts ONLY `bytes`,
        `list[int]`, or `__SV_HEX__:<even-hex>` (never silently UTF-8 encoding arbitrary strings).
  - F8 (r3 SA Decision Option 1): `replay_retention_deletes(...)` audits post-export
        `ops.data_retention_runs` / `data_retention_run_items` with strict UTC datetime parsing and
        Worker `dataset_id` parsing (`hot-drain:<table>`, `archive-only:<table>`, `<domain>:<table>`,
        known aliases, bare `<table>`). Any post-export `deleted_rows > 0` in the target domain does
        NOT attempt PG DELETE replay; it writes a structured `REQUIRES_FULL_REEXPORT` report and fails
        closed (exit non-zero). Any unparseable timestamp, incomplete run, or unresolvable `dataset_id`
        with `deleted_rows > 0` also fails closed.

Formal-target mode (Card #932 / 12/23 補五, `--formal-target --formal-instance stockvision-pg-formal --formal-db stockvision --formal-proxy-port <PORT>`):
  - Instance / DB are hard-coded allowlist constants (no env override); any mismatch -> REFUSED.
  - Connects ONLY through a local `cloud-sql-proxy` listener at `127.0.0.1:<--formal-proxy-port>`
    (mTLS + IAM `cloudsql.instances.connect` is handled by the proxy; public-IP lookup and direct
    TLS connection are removed per W-2). Missing or out-of-range `--formal-proxy-port` (1..65535)
    -> REFUSED.
  - Never reads `PG_DSN` / `CLOUDSQL_TEST_PG_DSN`; their presence (or libpq target env such as
    `PGHOSTADDR` / `PGSERVICE` / `PGSSLMODE`) -> REFUSED.
  - Admin password via `gcloud secrets versions access` kept in memory only (never argv / file /
    stdout) and redacted from every error. `connect_timeout=15`.
  - `--recreate-schema`, `--allow-repo-schema`, and `--tables` / `--max-rows-per-table` -> REFUSED;
    any existing non-empty table in the target schema -> REFUSED (only empty / absent tables may be
    loaded); TRUNCATE is never issued.
"""
from __future__ import annotations

import argparse
from collections import Counter
import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
from typing import Any, Iterable
import urllib.parse

SOURCE_REFERENCE_SHA256 = "31812a568e8cd230056d0a3f1f26fd532ebbfe9034fa1d5f40317542c2f233ca"
REQUIRED_LOGICAL_SCHEMA_VERSION = "stockvision-cloudsql-logical-v2"

INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1

POS_INF_SENTINEL = "__SV_POS_INF__"
NEG_INF_SENTINEL = "__SV_NEG_INF__"
BIGINT_PREFIX = "__SV_BIGINT__:"
HEX_BLOB_PREFIX = "__SV_HEX__:"
HEX_RE = re.compile(r"^[0-9A-Fa-f]*$")

DEFAULT_EXCLUSIONS: dict[str, Any] = {
    "excluded_tables": [{"domain": "core", "table": "stock_analysis_reports"}],
    "allowed_system_tables": ["_cf_KV", "d1_migrations", "sqlite_sequence"],
    "allowed_system_table_prefixes": ["sqlite_autoindex_"],
}


class LoadValidationError(RuntimeError):
    """Fail-closed error during COPY pre-validation, completeness check, or post-load readback."""


class RetentionReplayError(RuntimeError):
    """Fail-closed error during F8 post-export retention delete audit."""


class RetentionReexportRequiredError(RetentionReplayError):
    """SA Decision Option 1: Post-export retention deleted rows in target domain; full table re-export required."""

    def __init__(self, message: str, *, report: dict[str, Any]) -> None:
        super().__init__(message)
        self.report = report


_ALLOWED_LOCAL_HOSTS = frozenset({"", "localhost", "127.0.0.1", "::1"})

# Formal-target allowlist (local cloud-sql-proxy only; NO public IP / NO env override here).
FORMAL_INSTANCE_ALLOWLIST = "stockvision-pg-formal"
FORMAL_DB_ALLOWLIST = "stockvision"
# Card #958 SA #7: the 1/2 trial import loads into its own DB through p5_export_import.py --trial only.
FORMAL_TRIAL_DB = "sv_trial_20270102"
FORMAL_ADMIN_USER = "postgres"
FORMAL_ADMIN_PASS_SECRET = "stockvision-pg-formal-admin-pass"
FORMAL_PROXY_HOST = "127.0.0.1"
FORMAL_PROXY_PORT_MIN = 1
FORMAL_PROXY_PORT_MAX = 65535
FORMAL_CONNECT_TIMEOUT_SEC = 15
FORMAL_GCLOUD_TIMEOUT_SEC = 120
_FORMAL_ALLOWED_CONNECT_KEYS = frozenset({"host", "port", "user", "password", "dbname", "connect_timeout"})
# Env vars that could redirect / mix the formal connection with a test DSN or another target.
FORMAL_FORBIDDEN_ENV = (
    "PG_DSN",
    "CLOUDSQL_TEST_PG_DSN",
    "PG_ADMIN_DSN",
    "PGHOST",
    "PGHOSTADDR",
    "PGPORT",
    "PGDATABASE",
    "PGUSER",
    "PGPASSWORD",
    "PGSERVICE",
    "PGSERVICEFILE",
    "PGOPTIONS",
    "PGSSLMODE",
)
KNOWN_STOCKVISION_DOMAINS = frozenset({"learning", "market", "ops", "core", "paper", "research", "execution"})
# Worker aliased datasetIds from worker/src/lib/retentionArchiveOnly.ts (legacy_hot_r2_v1)
WORKER_RETENTION_DATASET_ALIASES: dict[str, str] = {
    "obsolete_screener_items": "screener_funnel_items",
    "superseded_pending_items": "pending_buy_items",
    "superseded_pending_events": "paper_execution_events",
    "null_date_predictions": "predictions",
}
_STRICT_TS_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?$"
)


def _q(ident: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", ident):
        raise ValueError(f"Unsafe SQL identifier: {ident!r}")
    return f'"{ident}"'


def assert_safe_test_dsn(dsn: str) -> tuple[str, str]:
    """F5 / S5 (aligned with #659 S0-2): Strict localhost-only guard (NO override escape hatch).

    Refuses remote hosts, multi-host remote targets, `hostaddr`, `service=` (can resolve remotely
    via pg_service.conf), and any database whose name does not contain 'test'.
    """
    raw = (dsn or "").strip()
    if not raw:
        raise RuntimeError("REFUSED: Empty PG DSN")

    hosts: list[str] = []
    dbname = ""
    _uri_prefixes = ("post" + "gres://", "post" + "gresql://")
    if raw.startswith(_uri_prefixes) or "://" in raw:
        u = urllib.parse.urlparse(raw)
        hostport_part = u.netloc.rsplit("@", 1)[-1]
        if hostport_part:
            for entry in hostport_part.split(","):
                e = entry.strip()
                if e.startswith("["):
                    end_b = e.find("]")
                    hosts.append(e[1:end_b] if end_b > 0 else e)
                else:
                    hosts.append(e.split(":", 1)[0])
        qs = urllib.parse.parse_qs(u.query or "")
        if "service" in qs:
            raise RuntimeError("REFUSED: Destructive test op blocked for PG DSN using 'service=' parameter")
        for qk in ("host", "hostaddr"):
            for val in qs.get(qk, ()):
                for part in val.split(","):
                    hosts.append(part.strip())
        dbname = (u.path or "").lstrip("/").strip()
        if not dbname and "dbname" in qs and qs["dbname"]:
            dbname = qs["dbname"][0].strip()
    else:
        kv: dict[str, str] = {}
        try:
            tokens = shlex.split(raw)
        except ValueError as exc:
            raise RuntimeError(f"REFUSED: Unparseable PG conninfo: {exc}") from None
        for tok in tokens:
            if "=" in tok:
                k, v = tok.split("=", 1)
                kv[k.strip().lower()] = v.strip()
        if "service" in kv:
            raise RuntimeError("REFUSED: Destructive test op blocked for PG conninfo using 'service=' parameter")
        for hk in ("host", "hostaddr"):
            if hk in kv:
                for part in kv[hk].split(","):
                    hosts.append(part.strip())
        dbname = kv.get("dbname", "")

    if not hosts:
        hosts = [""]

    unsafe_hosts = [
        h for h in hosts if h.strip().lower() not in _ALLOWED_LOCAL_HOSTS and not h.strip().startswith("/")
    ]
    if unsafe_hosts:
        raise RuntimeError(
            f"REFUSED: Destructive test op blocked on non-local PG host(s) {unsafe_hosts!r} "
            "(only localhost/127.0.0.1/::1/unix-socket permitted; no override)"
        )
    if "test" not in dbname.lower():
        raise RuntimeError(
            f"REFUSED: Destructive test op blocked for database {dbname!r} "
            "(database name MUST contain 'test'; no override)"
        )
    return hosts[0], dbname


def sanitize_error_text(text: str, dsn: str = "", secrets: Iterable[str] = ()) -> str:
    out = text or ""
    # Formal mode: replace literal host / password (and URL-encoded variants) BEFORE regex passes.
    secret_variants: set[str] = set()
    for sec in secrets or ():
        if sec:
            secret_variants.update({sec, urllib.parse.quote(sec, safe=""), urllib.parse.quote_plus(sec)})
    for sec in sorted(secret_variants, key=len, reverse=True):
        out = out.replace(sec, "<redacted>")
    out = re.sub(r"postgres(?:ql)?://[^\s'\"]+", "<redacted-dsn>", out, flags=re.IGNORECASE)
    out = re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}(?:/\d{1,2})?\b", "<redacted-ip>", out)
    if dsn:
        out = out.replace(dsn, "<redacted-dsn>")
        try:
            u = urllib.parse.urlparse(dsn)
            if u.password:
                out = out.replace(u.password, "<redacted>")
            if u.hostname:
                out = out.replace(u.hostname, "<redacted-host>")
        except Exception:
            pass
    return out


def format_safe_pg_error(
    exc: Exception,
    *,
    table_name: str | None = None,
    jsonl_line: int | None = None,
    pk_repr: Any = None,
    dsn: str = "",
    secrets: Iterable[str] = (),
) -> str:
    """F6: Format psycopg.Error using ONLY structural metadata (ZERO DETAIL / CONTEXT / raw row text!)."""
    sqlstate = getattr(exc, "sqlstate", None)
    diag = getattr(exc, "diag", None)
    if sqlstate or diag is not None:
        constraint = getattr(diag, "constraint_name", None) if diag is not None else None
        diag_table = getattr(diag, "table_name", None) if diag is not None else None
        diag_col = getattr(diag, "column_name", None) if diag is not None else None
        parts = [f"pg_error_class={type(exc).__name__}"]
        if sqlstate:
            parts.append(f"sqlstate={sqlstate}")
        if diag_table or table_name:
            parts.append(f"table={diag_table or table_name}")
        if diag_col:
            parts.append(f"column={diag_col}")
        if constraint:
            parts.append(f"constraint={constraint}")
        if jsonl_line is not None:
            parts.append(f"jsonl_line={jsonl_line}")
        if pk_repr is not None:
            parts.append(f"pk={pk_repr}")
        structured = " ".join(parts)
        return sanitize_error_text(structured, "", secrets) if secrets else structured
    # Non-psycopg exception (e.g. LoadValidationError): strip any accidental DETAIL/CONTEXT lines
    raw = str(exc)
    cleaned_lines = [
        ln
        for ln in raw.splitlines()
        if not re.match(r"^\s*(?:DETAIL|CONTEXT)\s*:", ln, flags=re.IGNORECASE)
    ]
    return sanitize_error_text(" | ".join(cleaned_lines), dsn, secrets)


def validate_formal_proxy_port(proxy_port: Any) -> int:
    """Formal mode requires an explicit integer TCP port in 1..65535 for local cloud-sql-proxy."""
    if proxy_port is None or isinstance(proxy_port, bool) or not isinstance(proxy_port, int):
        raise RuntimeError(
            f"REFUSED: --formal-proxy-port is required and must be an integer between "
            f"{FORMAL_PROXY_PORT_MIN} and {FORMAL_PROXY_PORT_MAX}"
        )
    if not (FORMAL_PROXY_PORT_MIN <= proxy_port <= FORMAL_PROXY_PORT_MAX):
        raise RuntimeError(
            f"REFUSED: --formal-proxy-port={proxy_port} out of range "
            f"({FORMAL_PROXY_PORT_MIN}..{FORMAL_PROXY_PORT_MAX})"
        )
    return proxy_port


def assert_formal_target_args(
    instance: str | None,
    db: str | None,
    proxy_port: int | None = None,
) -> int:
    """Formal mode: instance & DB must exactly equal the hard-coded allowlist constants and proxy_port must be valid."""
    if instance != FORMAL_INSTANCE_ALLOWLIST:
        raise RuntimeError(f"REFUSED: --formal-instance must be exactly {FORMAL_INSTANCE_ALLOWLIST!r}")
    if db != FORMAL_DB_ALLOWLIST:
        raise RuntimeError(f"REFUSED: --formal-db must be exactly {FORMAL_DB_ALLOWLIST!r}")
    return validate_formal_proxy_port(proxy_port)


def assert_formal_env_clean(env: dict[str, str] | None = None) -> None:
    """Formal mode never mixes with test DSN / libpq target env vars (presence alone -> REFUSED)."""
    e = os.environ if env is None else env
    present = [k for k in FORMAL_FORBIDDEN_ENV if k in e]
    if present:
        raise RuntimeError(
            f"REFUSED: formal target forbids env vars {present} (unset them; formal mode never reads a DSN)"
        )


def _run_gcloud_capture(args: list[str], label: str) -> str:
    """Run gcloud inheriting env (incl. CLOUDSDK_PYTHON). stderr is NEVER echoed (may carry project id)."""
    try:
        proc = subprocess.run(
            ["gcloud", *args, "--verbosity=error"],
            capture_output=True,
            text=True,
            env=os.environ.copy(),
            timeout=FORMAL_GCLOUD_TIMEOUT_SEC,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError(f"gcloud {label} failed to run ({type(exc).__name__})") from None
    if proc.returncode != 0:
        raise RuntimeError(f"gcloud {label} failed rc={proc.returncode} (stderr suppressed)")
    return proc.stdout or ""


def resolve_formal_connection(instance: str, db: str, proxy_port: int | None) -> dict[str, Any]:
    """Formal mode via local cloud-sql-proxy on 127.0.0.1:<proxy_port>; password via Secret Manager only."""
    valid_port = assert_formal_target_args(instance, db, proxy_port)
    password = _run_gcloud_capture(
        ["secrets", "versions", "access", "latest", f"--secret={FORMAL_ADMIN_PASS_SECRET}"],
        "secrets versions access",
    ).rstrip("\r\n")
    if not password:
        raise RuntimeError(f"Failed to fetch admin password from Secret Manager {FORMAL_ADMIN_PASS_SECRET!r}")
    return {
        "host": FORMAL_PROXY_HOST,
        "port": valid_port,
        "user": FORMAL_ADMIN_USER,
        "password": password,
        "dbname": FORMAL_DB_ALLOWLIST,
        "connect_timeout": FORMAL_CONNECT_TIMEOUT_SEC,
    }


def _assert_formal_schema_tables_empty(cur: Any, target_schema: str) -> None:
    """Formal mode: REFUSED if ANY existing table in target schema already holds a row."""
    cur.execute(
        """
        SELECT c.relname
          FROM pg_class c
          JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = %s AND c.relkind IN ('r', 'p')
         ORDER BY c.relname
        """,
        (target_schema,),
    )
    existing = [str(r[0]) for r in cur.fetchall()]
    non_empty: list[str] = []
    for tname in existing:
        cur.execute(f"SELECT EXISTS (SELECT 1 FROM {_q(target_schema)}.{_q(tname)})")
        row = cur.fetchone()
        if row is None or bool(row[0]):
            non_empty.append(tname)
    if non_empty:
        raise LoadValidationError(
            f"REFUSED: formal target schema {target_schema!r} has non-empty table(s) {non_empty[:10]} "
            "(formal mode loads only into empty or absent tables; no override)"
        )


def sqlite_type_to_pg(decl_type: str) -> str:
    up = (decl_type or "").strip().upper()
    if "INT" in up:
        return "BIGINT"
    if any(k in up for k in ("REAL", "FLOA", "DOUB", "NUM", "DEC")):
        return "DOUBLE PRECISION"
    if "BLOB" in up:
        return "BYTEA"
    return "TEXT"


def validate_logical_schema_v2(logical_schema: dict[str, Any]) -> None:
    """F1 / Cross-PR #656: Require v2 logical schema (no silent fallback defaults)."""
    if not isinstance(logical_schema, dict):
        raise LoadValidationError("Logical schema must be a JSON object")
    ver = logical_schema.get("schema_version")
    if ver != REQUIRED_LOGICAL_SCHEMA_VERSION:
        raise LoadValidationError(
            f"Unsupported logical schema_version={ver!r}; expected {REQUIRED_LOGICAL_SCHEMA_VERSION!r}"
        )
    for k in ("domain", "source", "tables", "sqlite_sequence"):
        if k not in logical_schema:
            raise LoadValidationError(f"Logical schema missing required v2 field {k!r}")
    if not isinstance(logical_schema["tables"], list):
        raise LoadValidationError("Logical schema 'tables' must be a list")
    for t in logical_schema["tables"]:
        for req_k in ("name", "without_rowid", "rowid_alias", "autoincrement", "columns"):
            if req_k not in t:
                raise LoadValidationError(f"Table {t.get('name')!r} missing required v2 field {req_k!r}")


def _is_excluded_table(domain: str, table_name: str, exclusions: dict[str, Any]) -> bool:
    if table_name in set(exclusions.get("allowed_system_tables") or []):
        return True
    for pref in exclusions.get("allowed_system_table_prefixes") or []:
        if table_name.startswith(pref):
            return True
    for item in exclusions.get("excluded_tables") or []:
        if item.get("domain") == domain and item.get("table") == table_name:
            return True
    return False


def build_sqlite_sequence_map(
    logical_schema: dict[str, Any],
    export_state: dict[str, Any] | None = None,
) -> dict[str, int]:
    """Combine logical schema sqlite_sequence and export-time live_sqlite_sequence using max per table."""
    seq_map: dict[str, int] = {}
    raw = logical_schema.get("sqlite_sequence")
    if isinstance(raw, dict):
        for k, v in raw.items():
            if v is not None:
                seq_map[str(k)] = int(v)
    elif isinstance(raw, list):
        for item in raw:
            if isinstance(item, dict) and item.get("name") is not None and item.get("seq") is not None:
                seq_map[str(item["name"])] = int(item["seq"])
    if isinstance(export_state, dict):
        live_seq = export_state.get("live_sqlite_sequence")
        if isinstance(live_seq, dict):
            for k, v in live_seq.items():
                if v is not None:
                    seq_map[str(k)] = max(seq_map.get(str(k), 0), int(v))
    return seq_map


def sequence_floor_zero_eligible(
    table_name: str,
    logical_schema: dict[str, Any],
    export_manifest: dict[str, Any] | None,
) -> bool:
    """An AUTOINCREMENT table never inserted into has NO sqlite_sequence row; floor may be 0 ONLY if ALL hold:

    1. export manifest `live_sqlite_sequence` was captured (key present AND non-empty dict);
    2. the table's export `rows` == 0;
    3. neither logical `sqlite_sequence` nor live `live_sqlite_sequence` has ANY entry for the table.
    Anything else -> False (caller keeps failing closed).
    """
    if not isinstance(export_manifest, dict):
        return False
    live_seq = export_manifest.get("live_sqlite_sequence")
    if not isinstance(live_seq, dict) or not live_seq:
        return False
    tmeta = (export_manifest.get("tables") or {}).get(table_name)
    if not isinstance(tmeta, dict):
        return False
    rows = tmeta.get("rows")
    if isinstance(rows, bool) or not isinstance(rows, int) or rows != 0:
        return False
    if table_name in live_seq:
        return False
    raw = logical_schema.get("sqlite_sequence")
    if isinstance(raw, dict) and table_name in raw:
        return False
    if isinstance(raw, list) and any(isinstance(it, dict) and it.get("name") == table_name for it in raw):
        return False
    return True


def compute_sequence_setval_target(max_col_val: int | None, sqlite_seq: int | None) -> tuple[int, bool]:
    """Compute (setval_value, is_called) implementing GREATEST(MAX(col), sqlite_sequence.seq)."""
    m_val = int(max_col_val) if max_col_val is not None else 0
    s_val = int(sqlite_seq) if sqlite_seq is not None else 0
    best = max(m_val, s_val)
    if best <= 0:
        return 1, False
    return best, True


def table_needs_legacy_rowid(table_meta: dict[str, Any]) -> bool:
    return (not bool(table_meta["without_rowid"])) and (not bool(table_meta.get("rowid_alias")))


def _approved_override_actions(
    type_overrides: dict[str, Any] | None,
    domain: str,
) -> dict[tuple[str, str], set[str]]:
    out: dict[tuple[str, str], set[str]] = {}
    for ov in (type_overrides or {}).get("overrides") or []:
        if not ov.get("sa_approved"):
            continue
        if str(ov.get("domain") or "") != domain:
            continue
        tbl = str(ov.get("table") or "")
        col = str(ov.get("column") or "")
        act = str(ov.get("proposed_action") or "")
        if tbl and col and act:
            out.setdefault((tbl, col), set()).add(act)
    return out


def coerce_cell_for_pg(
    val: Any,
    pg_type: str,
    *,
    not_null: bool,
    table_name: str,
    col_name: str,
    rejects: Counter[tuple[str, str, str]],
    approved_actions: set[str] | None = None,
) -> tuple[Any, bool]:
    """Strict A8 + F7 pre-COPY cell coercion/validation."""
    actions = approved_actions or set()
    if val is None:
        if not_null:
            rejects[(table_name, col_name, "null_not_null_col")] += 1
            return None, False
        return None, True

    if pg_type == "TEXT":
        if isinstance(val, str):
            if "\x00" in val:
                rejects[(table_name, col_name, "text_nul_byte")] += 1
                return None, False
            return val, True
        s = str(val)
        if "\x00" in s:
            rejects[(table_name, col_name, "text_nul_byte")] += 1
            return None, False
        return s, True

    if pg_type == "BIGINT":
        if isinstance(val, bool):
            rejects[(table_name, col_name, "bigint_bool")] += 1
            return None, False
        if isinstance(val, str):
            if val.startswith(BIGINT_PREFIX):
                raw_digits = val[len(BIGINT_PREFIX) :]
                try:
                    iv = int(raw_digits)
                except ValueError:
                    rejects[(table_name, col_name, "bigint_invalid_sentinel")] += 1
                    return None, False
                if iv < INT64_MIN or iv > INT64_MAX:
                    rejects[(table_name, col_name, "bigint_out_of_range")] += 1
                    return None, False
                if "sa_review_decode_bigint_text_sentinel" not in actions and "decode_bigint_text_sentinel" not in actions:
                    rejects[(table_name, col_name, "bigint_beyond_js_safe_requires_sa_override")] += 1
                    return None, False
                return iv, True
            rejects[(table_name, col_name, "bigint_non_int")] += 1
            return None, False
        if isinstance(val, int):
            if val < INT64_MIN or val > INT64_MAX:
                rejects[(table_name, col_name, "bigint_out_of_range")] += 1
                return None, False
            return val, True
        rejects[(table_name, col_name, "bigint_non_int")] += 1
        return None, False

    if pg_type == "DOUBLE PRECISION":
        if isinstance(val, bool):
            rejects[(table_name, col_name, "double_bool")] += 1
            return None, False
        if isinstance(val, str):
            if val in (POS_INF_SENTINEL, NEG_INF_SENTINEL):
                if "coerce_nan_inf_to_null_on_load" in actions and not not_null:
                    return None, True
                rejects[(table_name, col_name, "double_non_finite_sentinel")] += 1
                return None, False
            rejects[(table_name, col_name, "double_non_numeric")] += 1
            return None, False
        if not isinstance(val, (int, float)):
            rejects[(table_name, col_name, "double_non_numeric")] += 1
            return None, False
        fv = float(val)
        if not math.isfinite(fv):
            if "coerce_nan_inf_to_null_on_load" in actions and not not_null:
                return None, True
            rejects[(table_name, col_name, "double_non_finite")] += 1
            return None, False
        return fv, True

    if pg_type == "BYTEA":
        if isinstance(val, bytes):
            return val, True
        if isinstance(val, list) and all(isinstance(b, int) and 0 <= b <= 255 for b in val):
            return bytes(val), True
        if isinstance(val, str) and val.startswith(HEX_BLOB_PREFIX):
            hbody = val[len(HEX_BLOB_PREFIX) :]
            if len(hbody) % 2 == 0 and HEX_RE.fullmatch(hbody):
                return bytes.fromhex(hbody), True
        # F7: NEVER silently UTF-8 encode arbitrary strings (e.g. wrangler "[0, 255, 16]") as BYTEA!
        rejects[(table_name, col_name, "bytea_invalid_encoding")] += 1
        return None, False

    rejects[(table_name, col_name, f"unsupported_type_{pg_type}")] += 1
    return None, False


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _load_export_manifest(data_dir: Path) -> dict[str, Any] | None:
    for fname in ("watermarks.json", "export_state.json"):
        p = data_dir / fname
        if p.is_file():
            return json.loads(p.read_text(encoding="utf-8"))
    return None


def validate_export_completeness(
    *,
    logical_schema: dict[str, Any],
    data_dir: Path,
    table_names: list[str],
    export_manifest: dict[str, Any] | None,
    is_partial: bool,
) -> dict[str, dict[str, Any]]:
    """F1: Verify export manifest has done=true, exact file byte size, exact SHA-256, and exact rows for every table."""
    if export_manifest is None:
        if is_partial:
            return {}
        raise LoadValidationError(
            f"Missing export_state.json / watermarks.json in {data_dir} (cannot verify full export completeness)"
        )

    m_tables = export_manifest.get("tables")
    if not isinstance(m_tables, dict):
        raise LoadValidationError("Export manifest missing 'tables' object")

    domain = str(logical_schema["domain"])
    m_dom = export_manifest.get("domain")
    if m_dom and str(m_dom) != domain:
        raise LoadValidationError(f"Export manifest domain={m_dom!r} != logical schema domain={domain!r}")

    m_schema = str(export_manifest.get("schema") or "")
    is_v2_manifest = m_schema in (
        "stockvision-cloudsql-export-watermarks-v2",
        "stockvision-cloudsql-export-state-v2",
    )
    require_sha256 = (not is_partial) or is_v2_manifest

    problems: list[str] = []
    verified: dict[str, dict[str, Any]] = {}
    for tname in table_names:
        entry = m_tables.get(tname)
        if not isinstance(entry, dict):
            problems.append(f"{tname}: missing from export manifest")
            continue
        if not entry.get("done"):
            problems.append(f"{tname}: export incomplete (done={entry.get('done')!r})")
            continue
        jp = data_dir / f"{tname}.jsonl"
        if not jp.is_file():
            problems.append(f"{tname}: missing JSONL file")
            continue
        actual_bytes = jp.stat().st_size
        # S3 (r3): jsonl_bytes is always required; jsonl_sha256 is required for all v2 manifests & all full loads!
        exp_bytes = entry.get("jsonl_bytes")
        if exp_bytes is None:
            problems.append(f"{tname}: missing required jsonl_bytes in export manifest")
            continue
        if int(exp_bytes) != actual_bytes:
            problems.append(f"{tname}: jsonl_bytes mismatch (manifest={exp_bytes}, disk={actual_bytes})")
            continue
        exp_sha = entry.get("jsonl_sha256")
        if require_sha256:
            if not isinstance(exp_sha, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", exp_sha):
                problems.append(f"{tname}: missing or invalid required jsonl_sha256 in export manifest")
                continue
        if exp_sha:
            actual_sha = _sha256_file(jp)
            if actual_sha.lower() != str(exp_sha).lower():
                problems.append(f"{tname}: jsonl_sha256 mismatch (corrupted or modified JSONL)")
                continue
        verified[tname] = entry

    if problems:
        raise LoadValidationError("Export completeness check failed: " + "; ".join(problems))
    return verified


def apply_foreign_keys_not_valid_then_validate(cur: Any, fk_sql_text: str) -> list[str]:
    """Execute 30_foreign_keys.sql using NOT VALID followed by explicit VALIDATE CONSTRAINT."""
    cleaned_lines = [ln for ln in fk_sql_text.splitlines() if not ln.lstrip().startswith("--")]
    stmts = [s.strip() for s in "\n".join(cleaned_lines).split(";") if s.strip()]
    validated: list[str] = []

    fk_add_re = re.compile(
        r"^(ALTER\s+TABLE\s+(?:ONLY\s+)?(\S+)\s+ADD\s+CONSTRAINT\s+(\S+)\s+FOREIGN\s+KEY\b.*?)(?:\s+NOT\s+VALID)?$",
        re.IGNORECASE | re.DOTALL,
    )
    fk_val_re = re.compile(
        r"^ALTER\s+TABLE\s+(?:ONLY\s+)?(\S+)\s+VALIDATE\s+CONSTRAINT\s+(\S+)$",
        re.IGNORECASE | re.DOTALL,
    )
    validate_pairs: list[tuple[str, str]] = []
    seen_pairs: set[tuple[str, str]] = set()
    for stmt in stmts:
        m = fk_add_re.match(stmt)
        if m:
            body, tbl_ref, cname = m.group(1), m.group(2), m.group(3)
            cur.execute(f"{body} NOT VALID;")
            pair = (tbl_ref, cname)
            if pair not in seen_pairs:
                seen_pairs.add(pair)
                validate_pairs.append(pair)
            continue
        mv = fk_val_re.match(stmt)
        if mv:
            pair = (mv.group(1), mv.group(2))
            if pair not in seen_pairs:
                seen_pairs.add(pair)
                validate_pairs.append(pair)
            continue
        cur.execute(stmt + ";")

    for tbl_ref, cname in validate_pairs:
        cur.execute(f"ALTER TABLE {tbl_ref} VALIDATE CONSTRAINT {cname};")
        validated.append(f"{tbl_ref}:{cname}")
    return validated


def _execute_sql_file_if_present(cur: Any, path: Path) -> bool:
    if not path.is_file():
        return False
    sql_text = path.read_text(encoding="utf-8").strip()
    if not sql_text:
        return False
    cur.execute(sql_text)
    return True


def _get_pg_table_columns(cur: Any, schema: str, table_name: str) -> tuple[dict[str, str], dict[str, bool]]:
    cur.execute(
        """
        SELECT column_name, data_type, is_nullable
          FROM information_schema.columns
         WHERE table_schema = %s AND table_name = %s
         ORDER BY ordinal_position
        """,
        (schema, table_name),
    )
    types: dict[str, str] = {}
    not_nulls: dict[str, bool] = {}
    for cname, dtype, is_nullable in cur.fetchall():
        dt_up = str(dtype).upper()
        if "BIGINT" in dt_up or "INTEGER" in dt_up or "SMALLINT" in dt_up:
            types[str(cname)] = "BIGINT"
        elif "DOUBLE" in dt_up or "REAL" in dt_up or "NUMERIC" in dt_up:
            types[str(cname)] = "DOUBLE PRECISION"
        elif "BYTEA" in dt_up:
            types[str(cname)] = "BYTEA"
        else:
            types[str(cname)] = "TEXT"
        not_nulls[str(cname)] = str(is_nullable).upper() == "NO"
    return types, not_nulls


def _get_sequence_for_column(cur: Any, schema: str, table_name: str, col_name: str) -> str | None:
    cur.execute("SELECT pg_get_serial_sequence(%s, %s)", (f'"{schema}"."{table_name}"', col_name))
    row = cur.fetchone()
    if row and row[0]:
        return str(row[0])
    cur.execute(
        """
        SELECT column_default
          FROM information_schema.columns
         WHERE table_schema = %s AND table_name = %s AND column_name = %s
        """,
        (schema, table_name, col_name),
    )
    drow = cur.fetchone()
    if drow and drow[0]:
        m = re.search(r"nextval\('([^']+)'::regclass\)", str(drow[0]))
        if m:
            return m.group(1)
    return None


def _pk_columns_of(table_meta: dict[str, Any]) -> list[str]:
    pks = [c for c in (table_meta.get("columns") or []) if c.get("pk_pos")]
    return [str(c["name"]) for c in sorted(pks, key=lambda x: int(x["pk_pos"]))]


def load_domain_to_pg(
    *,
    dsn: str,
    logical_schema: dict[str, Any],
    ddl_dir: Path,
    data_dir: Path,
    schema_name: str | None = None,
    selected_tables: list[str] | None = None,
    apply_ddl: bool = True,
    max_rows_per_table: int | None = None,
    truncate_before_copy: bool = True,
    type_overrides: dict[str, Any] | None = None,
    exclusions: dict[str, Any] | None = None,
    allow_repo_schema: bool = False,
    recreate_schema: bool = False,
    target_mode: str = "test",
    connect_kwargs: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Execute full single-transaction 00->10->COPY->20->30(NOT VALID+VALIDATE)->40->50 + readback."""
    if target_mode not in ("test", "formal"):
        raise LoadValidationError(f"REFUSED: unknown target_mode={target_mode!r}")
    is_formal = target_mode == "formal"
    secret_values: tuple[str, ...] = ()
    if is_formal:
        if recreate_schema:
            raise LoadValidationError("REFUSED: --recreate-schema is forbidden in formal target mode")
        if allow_repo_schema:
            raise LoadValidationError("REFUSED: --allow-repo-schema is forbidden in formal target mode")
        if dsn:
            raise LoadValidationError("REFUSED: formal target mode never accepts a DSN")
        # CR M2: a committed partial load would leave the formal DB non-empty and unrecoverable without DROP.
        if selected_tables or max_rows_per_table is not None:
            raise LoadValidationError("REFUSED: --tables/--max-rows-per-table are forbidden in formal target mode")
        if not isinstance(connect_kwargs, dict) or connect_kwargs.get("dbname") not in (
            FORMAL_DB_ALLOWLIST,
            FORMAL_TRIAL_DB,
        ):
            raise LoadValidationError("REFUSED: formal target mode requires allowlisted connect kwargs")
        disallowed_keys = sorted(set(connect_kwargs) - _FORMAL_ALLOWED_CONNECT_KEYS)
        if disallowed_keys:
            raise LoadValidationError(
                f"REFUSED: formal target mode forbids connect_kwargs keys {disallowed_keys} "
                "(local cloud-sql-proxy only)"
            )
        if connect_kwargs.get("host") != FORMAL_PROXY_HOST:
            raise LoadValidationError(
                f"REFUSED: formal target mode host must be {FORMAL_PROXY_HOST!r} (local cloud-sql-proxy only)"
            )
        try:
            validate_formal_proxy_port(connect_kwargs.get("port"))
            assert_formal_env_clean()
        except RuntimeError as exc:
            raise LoadValidationError(str(exc)) from None
        secret_values = (str(connect_kwargs.get("password") or ""),)
        truncate_before_copy = False  # formal: only empty/absent tables, never TRUNCATE
    elif connect_kwargs is not None:
        raise LoadValidationError("REFUSED: connect_kwargs are only accepted in formal target mode")
    else:
        # CR M1: test mode must only ever touch a local *test* database (guard existed but was never called).
        assert_safe_test_dsn(dsn)

    # #739 r3 MF1：safety guard 不依賴 driver；driver 在 guard 全部通過後才載入
    import psycopg  # type: ignore

    validate_logical_schema_v2(logical_schema)
    domain = str(logical_schema["domain"])
    source = str(logical_schema.get("source") or "")
    target_schema = schema_name or domain
    excl = exclusions if exclusions is not None else DEFAULT_EXCLUSIONS

    # F1: Require prod capture schema unless explicit --allow-repo-schema is passed (testing only)
    if not source.lower().startswith("prod") and not allow_repo_schema:
        raise LoadValidationError(
            f"Refusing to load with non-prod logical schema source={source!r} (pass --allow-repo-schema for tests only)"
        )

    all_tables = {
        str(t["name"]): t
        for t in logical_schema["tables"]
        if not _is_excluded_table(domain, str(t["name"]), excl)
    }

    is_partial = bool(selected_tables) or (max_rows_per_table is not None)
    if selected_tables:
        table_names = [t for t in selected_tables if t in all_tables]
        missing = set(selected_tables) - set(table_names)
        if missing:
            raise ValueError(f"Requested tables not in non-excluded logical schema: {sorted(missing)}")
    else:
        # F1: Full-domain mode requires EVERY non-excluded table in logical schema!
        table_names = sorted(all_tables.keys())

    export_manifest = _load_export_manifest(data_dir)
    verified_manifest = validate_export_completeness(
        logical_schema=logical_schema,
        data_dir=data_dir,
        table_names=table_names,
        export_manifest=export_manifest,
        is_partial=is_partial,
    )

    seq_map = build_sqlite_sequence_map(logical_schema, export_manifest)

    # F1: Verify every AUTOINCREMENT table has a sqlite_sequence entry (unless --allow-repo-schema).
    # Exception: never-inserted empty tables proven by `sequence_floor_zero_eligible` get floor 0.
    sequence_floor_zero_empty_tables: list[str] = []
    if not allow_repo_schema:
        missing_seq_tables: list[str] = []
        for tname in table_names:
            if not bool(all_tables[tname]["autoincrement"]) or tname in seq_map:
                continue
            if sequence_floor_zero_eligible(tname, logical_schema, export_manifest):
                sequence_floor_zero_empty_tables.append(tname)
            else:
                missing_seq_tables.append(tname)
        if missing_seq_tables:
            raise LoadValidationError(
                f"AUTOINCREMENT tables missing sqlite_sequence floor (A10/G5): {missing_seq_tables}"
            )

    approved_map = _approved_override_actions(type_overrides, domain)
    stages_applied: list[str] = []
    fk_validated: list[str] = []
    table_reports: dict[str, dict[str, Any]] = {}
    sequence_checks: list[dict[str, Any]] = []
    rejects: Counter[tuple[str, str, str]] = Counter()

    cur_table: str | None = None
    cur_line_no: int | None = None
    cur_pk: Any = None

    try:
        conn_cm = psycopg.connect(**connect_kwargs) if is_formal else psycopg.connect(dsn)  # type: ignore[arg-type]
        with conn_cm as conn:
            # F5: Check existing schema / no-ddl safety BEFORE mutating anything!
            with conn.cursor() as cur:
                if is_formal:
                    cur.execute("SELECT current_database()")
                    cur_db_row = cur.fetchone()
                    if cur_db_row is None or str(cur_db_row[0]) != connect_kwargs["dbname"]:
                        raise LoadValidationError(
                            f"REFUSED: connected database is not the allowlisted {connect_kwargs['dbname']!r}"
                        )
                cur.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", (target_schema,))
                schema_exists = cur.fetchone() is not None
                if is_formal and schema_exists:
                    _assert_formal_schema_tables_empty(cur, target_schema)
                if apply_ddl:
                    if schema_exists and not is_formal:
                        if not recreate_schema:
                            raise LoadValidationError(
                                f"Target schema {target_schema!r} already exists; pass --recreate-schema to drop & reload safely"
                            )
                        cur.execute(f"DROP SCHEMA IF EXISTS {_q(target_schema)} CASCADE")
                    if _execute_sql_file_if_present(cur, ddl_dir / "00_schema_compat.sql"):
                        stages_applied.append("00_schema_compat.sql")
                    if _execute_sql_file_if_present(cur, ddl_dir / "10_tables.sql"):
                        stages_applied.append("10_tables.sql")
                    # Apply explicitly SA-approved drop_not_null overrides
                    for (ov_tbl, ov_col), acts in approved_map.items():
                        if ov_tbl not in table_names:
                            continue
                        if acts & {"drop_not_null", "sa_review_drop_not_null_or_backfill_drift"}:
                            cur.execute(
                                f"ALTER TABLE {_q(target_schema)}.{_q(ov_tbl)} "
                                f"ALTER COLUMN {_q(ov_col)} DROP NOT NULL"
                            )
                else:
                    # F5: Refuse --no-ddl COPY when target tables already have user triggers or incoming FKs!
                    cur.execute(
                        """
                        SELECT c.relname, tg.tgname
                          FROM pg_trigger tg
                          JOIN pg_class c ON c.oid = tg.tgrelid
                          JOIN pg_namespace n ON n.oid = c.relnamespace
                         WHERE n.nspname = %s AND c.relname = ANY(%s) AND NOT tg.tgisinternal
                        """,
                        (target_schema, table_names),
                    )
                    existing_trgs = cur.fetchall()
                    if existing_trgs:
                        raise LoadValidationError(
                            f"Refusing --no-ddl COPY on schema {target_schema!r} with active user triggers: "
                            f"{[f'{r[0]}.{r[1]}' for r in existing_trgs[:5]]}"
                        )
                    cur.execute(
                        """
                        SELECT con.conname, c_child.relname, c_parent.relname
                          FROM pg_constraint con
                          JOIN pg_class c_child ON c_child.oid = con.conrelid
                          JOIN pg_class c_parent ON c_parent.oid = con.confrelid
                          JOIN pg_namespace n_parent ON n_parent.oid = c_parent.relnamespace
                         WHERE con.contype = 'f'
                           AND n_parent.nspname = %s
                           AND c_parent.relname = ANY(%s)
                        """,
                        (target_schema, table_names),
                    )
                    incoming_fks = cur.fetchall()
                    if incoming_fks:
                        raise LoadValidationError(
                            f"Refusing --no-ddl COPY on tables with incoming FK dependents: "
                            f"{[f'{r[1]}->{r[2]} ({r[0]})' for r in incoming_fks[:5]]}"
                        )

                # Stage COPY: stream each table inside the SAME transaction (F5: atomic rollback on any failure!)
                for tname in table_names:
                    cur_table = tname
                    cur_line_no = 0
                    cur_pk = None
                    tmeta = all_tables[tname]
                    pk_cols = _pk_columns_of(tmeta)
                    jsonl_path = data_dir / f"{tname}.jsonl"
                    if not jsonl_path.is_file():
                        raise LoadValidationError(f"Missing JSONL file: {jsonl_path.name}")

                    pg_cols, pg_not_null = _get_pg_table_columns(cur, target_schema, tname)
                    if not pg_cols:
                        raise LoadValidationError(f"Target PG table {target_schema}.{tname} not found after 10_tables.sql")

                    # F1/G5: Fail closed if non-alias non-WITHOUT-ROWID table lacks legacy_rowid in PG!
                    needs_legacy = table_needs_legacy_rowid(tmeta)
                    if needs_legacy and "legacy_rowid" not in pg_cols:
                        raise LoadValidationError(
                            f"Table {target_schema}.{tname} requires legacy_rowid (non-alias rowid table) but PG column is missing"
                        )

                    logical_col_names = [str(c["name"]) for c in (tmeta.get("columns") or [])]
                    missing_pg_cols = [c for c in logical_col_names if c not in pg_cols]
                    if missing_pg_cols:
                        raise LoadValidationError(
                            f"Table {target_schema}.{tname} missing PG columns vs logical schema: {missing_pg_cols}"
                        )
                    expected_jsonl_keys = set(logical_col_names)

                    copy_cols = list(logical_col_names)
                    if needs_legacy and "legacy_rowid" not in copy_cols:
                        copy_cols.append("legacy_rowid")

                    numeric_sums_expected: dict[str, float] = {
                        c: 0.0 for c in copy_cols if pg_cols[c] in ("BIGINT", "DOUBLE PRECISION")
                    }
                    numeric_counts_expected: dict[str, int] = {c: 0 for c in numeric_sums_expected}
                    row_count = 0

                    # F5: NEVER use TRUNCATE ... CASCADE! Plain TRUNCATE only (fails safely if FKs exist).
                    if truncate_before_copy and not apply_ddl:
                        cur.execute(f"TRUNCATE TABLE {_q(target_schema)}.{_q(tname)} RESTART IDENTITY")

                    cols_sql = ", ".join(_q(c) for c in copy_cols)
                    copy_sql = f"COPY {_q(target_schema)}.{_q(tname)} ({cols_sql}) FROM STDIN"
                    with cur.copy(copy_sql) as cp:
                        with jsonl_path.open("r", encoding="utf-8") as fh:
                            for line_idx, line in enumerate(fh, 1):
                                if max_rows_per_table is not None and row_count >= max_rows_per_table:
                                    break
                                if not line.strip():
                                    continue
                                cur_line_no = line_idx
                                obj = json.loads(line)
                                if not isinstance(obj, dict):
                                    raise LoadValidationError(f"Non-object JSONL line in {tname} line={line_idx}")

                                # F1: Strict row key-set parity (no silent drop of extra prod cols or silent NULL of missing cols!)
                                row_keys = set(obj.keys()) - {"__d1_rowid"}
                                if row_keys != expected_jsonl_keys:
                                    extra = sorted(row_keys - expected_jsonl_keys)
                                    missing_k = sorted(expected_jsonl_keys - row_keys)
                                    raise LoadValidationError(
                                        f"JSONL schema drift on {tname} line={line_idx}: extra_keys={extra} missing_keys={missing_k}"
                                    )

                                if pk_cols:
                                    cur_pk = obj.get(pk_cols[0]) if len(pk_cols) == 1 else {k: obj.get(k) for k in pk_cols}
                                elif "__d1_rowid" in obj:
                                    cur_pk = obj["__d1_rowid"]

                                out_row: list[Any] = []
                                row_ok = True
                                for col in copy_cols:
                                    if col == "legacy_rowid":
                                        raw_val = obj.get("__d1_rowid", obj.get("legacy_rowid"))
                                        nn = True
                                    else:
                                        raw_val = obj.get(col)
                                        nn = bool(pg_not_null.get(col, False))
                                    conv, ok = coerce_cell_for_pg(
                                        raw_val,
                                        pg_cols[col],
                                        not_null=nn,
                                        table_name=tname,
                                        col_name=col,
                                        rejects=rejects,
                                        approved_actions=approved_map.get((tname, col)),
                                    )
                                    if not ok:
                                        row_ok = False
                                        break
                                    out_row.append(conv)
                                    if conv is not None and col in numeric_sums_expected:
                                        numeric_sums_expected[col] += float(conv)
                                        numeric_counts_expected[col] += 1
                                if not row_ok:
                                    continue
                                cp.write_row(tuple(out_row))
                                row_count += 1

                    if rejects:
                        raise LoadValidationError(f"COPY pre-validation rejects: {dict(rejects)}")

                    # F1: Verify loaded JSONL line count matches exporter's manifest row count!
                    if not is_partial and tname in verified_manifest:
                        m_rows = int(verified_manifest[tname]["rows"])
                        if row_count != m_rows:
                            raise LoadValidationError(
                                f"Export manifest row count mismatch on {tname}: manifest={m_rows} jsonl={row_count}"
                            )

                    table_reports[tname] = {
                        "expected_rows": row_count,
                        "manifest_rows": int(verified_manifest[tname]["rows"]) if tname in verified_manifest else None,
                        "legacy_rowid_mapped": needs_legacy,
                        "numeric_sums_expected": numeric_sums_expected,
                        "numeric_counts_expected": numeric_counts_expected,
                    }

                cur_table = None
                cur_line_no = None
                cur_pk = None
                stages_applied.append("COPY")

                # Stage 20: indexes
                if apply_ddl and _execute_sql_file_if_present(cur, ddl_dir / "20_indexes.sql"):
                    stages_applied.append("20_indexes.sql")

                # Stage 30: foreign keys (NOT VALID -> VALIDATE CONSTRAINT)
                if apply_ddl and (ddl_dir / "30_foreign_keys.sql").is_file():
                    fk_text = (ddl_dir / "30_foreign_keys.sql").read_text(encoding="utf-8").strip()
                    if fk_text:
                        fk_validated = apply_foreign_keys_not_valid_then_validate(cur, fk_text)
                        stages_applied.append("30_foreign_keys.sql")

                # Stage 40: triggers
                if apply_ddl and _execute_sql_file_if_present(cur, ddl_dir / "40_triggers.sql"):
                    stages_applied.append("40_triggers.sql")

                # Stage 50: identity & legacy_rowid sequence setval using GREATEST(MAX(col), sqlite_sequence.seq)
                seq_targets: list[tuple[str, str, str, int]] = []
                if apply_ddl and (ddl_dir / "50_identity_setval.sql").is_file():
                    _execute_sql_file_if_present(cur, ddl_dir / "50_identity_setval.sql")
                for tname in table_names:
                    tmeta = all_tables[tname]
                    pg_cols, _ = _get_pg_table_columns(cur, target_schema, tname)
                    cand_cols: list[str] = []
                    if tmeta.get("rowid_alias") and str(tmeta["rowid_alias"]) in pg_cols:
                        cand_cols.append(str(tmeta["rowid_alias"]))
                    if table_needs_legacy_rowid(tmeta):
                        cand_cols.append("legacy_rowid")
                    for col in cand_cols:
                        seq_name = _get_sequence_for_column(cur, target_schema, tname, col)
                        # F1/G5: Fail closed if an alias or legacy_rowid column has NO sequence in PG!
                        if not seq_name:
                            raise LoadValidationError(
                                f"Missing PostgreSQL sequence for {target_schema}.{tname}.{col} (G5 fail-closed)"
                            )
                        cur.execute(f"SELECT MAX({_q(col)}) FROM {_q(target_schema)}.{_q(tname)}")
                        max_val = cur.fetchone()[0]
                        sqlite_seq = seq_map.get(tname, 0)
                        set_val, is_called = compute_sequence_setval_target(max_val, sqlite_seq)
                        cur.execute("SELECT setval(%s, %s, %s)", (seq_name, set_val, is_called))
                        floor_val = max(int(max_val) if max_val is not None else 0, sqlite_seq)
                        seq_targets.append((tname, col, seq_name, floor_val))
                stages_applied.append("50_identity_setval")

                # Post-load readback 1 & 2: exact row count + numeric SUM parity + ANALYZE
                for tname in table_names:
                    rep = table_reports[tname]
                    cur.execute(f"ANALYZE {_q(target_schema)}.{_q(tname)}")
                    cur.execute(f"SELECT COUNT(*) FROM {_q(target_schema)}.{_q(tname)}")
                    actual_rows = int(cur.fetchone()[0])
                    rep["actual_rows"] = actual_rows
                    if actual_rows != rep["expected_rows"]:
                        raise LoadValidationError(
                            f"Row count mismatch on {target_schema}.{tname}: expected={rep['expected_rows']} actual={actual_rows}"
                        )
                    if rep["manifest_rows"] is not None and not is_partial and actual_rows != rep["manifest_rows"]:
                        raise LoadValidationError(
                            f"Manifest vs PG row count mismatch on {target_schema}.{tname}: manifest={rep['manifest_rows']} actual={actual_rows}"
                        )

                    sum_checks: dict[str, dict[str, Any]] = {}
                    for col, exp_sum in rep["numeric_sums_expected"].items():
                        if rep["numeric_counts_expected"][col] == 0:
                            continue
                        cur.execute(f"SELECT COALESCE(SUM({_q(col)}::double precision), 0) FROM {_q(target_schema)}.{_q(tname)}")
                        act_sum = float(cur.fetchone()[0])
                        tol = max(1e-6, abs(exp_sum) * 1e-9)
                        diff = abs(act_sum - exp_sum)
                        if diff > tol:
                            raise LoadValidationError(
                                f"Numeric SUM mismatch on {target_schema}.{tname}.{col}: expected={exp_sum} actual={act_sum} diff={diff}"
                            )
                        sum_checks[col] = {"expected": round(exp_sum, 6), "actual": round(act_sum, 6), "diff": round(diff, 9)}
                    rep["numeric_sum_checks"] = sum_checks
                    rep.pop("numeric_sums_expected", None)
                    rep.pop("numeric_counts_expected", None)

            # Single atomic commit for ALL DDL + COPY + indexes + FKs + triggers + setval + parity!
            conn.commit()

            # Post-load readback 3: rollback-transaction nextval() on EVERY sequence > max(MAX(col), sqlite_sequence.seq)
            with conn.cursor() as cur:
                for tname, col, seq_name, floor_val in seq_targets:
                    cur.execute("SELECT nextval(%s)", (seq_name,))
                    nv = int(cur.fetchone()[0])
                    if nv <= floor_val:
                        conn.rollback()
                        raise LoadValidationError(
                            f"Sequence {seq_name} ({target_schema}.{tname}.{col}) nextval()={nv} <= floor={floor_val}"
                        )
                    sequence_checks.append(
                        {
                            "table": tname,
                            "column": col,
                            "sequence": seq_name,
                            "floor": floor_val,
                            "nextval": nv,
                            "passed": True,
                        }
                    )
            conn.rollback()
    except LoadValidationError:
        raise
    except Exception as exc:
        # F6: Never leak raw PG row DETAIL/CONTEXT text!
        safe_msg = format_safe_pg_error(
            exc, table_name=cur_table, jsonl_line=cur_line_no, pk_repr=cur_pk, dsn=dsn, secrets=secret_values
        )
        raise LoadValidationError(safe_msg) from None

    status = "PARTIAL_LOAD_OK" if is_partial else "LOAD_READBACK_OK"
    return {
        "schema": "stockvision-cloudsql-load-report-v2",
        "target_mode": target_mode,
        "domain": domain,
        "target_schema": target_schema,
        "partial_load": is_partial,
        "stages_applied": stages_applied,
        "fk_validated_count": len(fk_validated),
        "tables": table_reports,
        "sequence_checks": sequence_checks,
        "sequence_floor_zero_empty_tables": sequence_floor_zero_empty_tables,
        "readback_status": status,
    }


def _load_jsonl_records(path: Path, label: str) -> list[dict[str, Any]]:
    if not path.is_file():
        raise RetentionReplayError(f"Missing {label} file: {path.name}")
    out: list[dict[str, Any]] = []
    try:
        for idx, ln in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if not ln.strip():
                continue
            obj = json.loads(ln)
            if not isinstance(obj, dict):
                raise RetentionReplayError(f"Invalid non-object JSON in {label} line {idx}")
            out.append(obj)
    except RetentionReplayError:
        raise
    except Exception as exc:
        raise RetentionReplayError(f"Failed to read {label}: {type(exc).__name__}") from None
    return out


def parse_utc_timestamp(raw: Any, *, field_name: str = "timestamp") -> dt.datetime:
    """Parse D1 CURRENT_TIMESTAMP ('YYYY-MM-DD HH:MM:SS') or ISO-8601 timestamp into aware UTC datetime."""
    if not isinstance(raw, str) or not raw.strip():
        raise RetentionReplayError(f"Missing or non-string UTC timestamp in {field_name!r}")
    s = raw.strip()
    if not _STRICT_TS_RE.match(s):
        raise RetentionReplayError(f"Unparseable UTC timestamp in {field_name!r}: {s!r}")
    iso = s[:-1] + "+00:00" if s.endswith("Z") else s
    try:
        parsed = dt.datetime.fromisoformat(iso)
    except ValueError as exc:
        raise RetentionReplayError(f"Invalid UTC timestamp in {field_name!r}: {s!r} ({exc})") from None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def resolve_retention_dataset(
    dataset_id: Any,
    evidence: dict[str, Any],
    catchup_class_data: dict[str, Any],
) -> tuple[str, str]:
    """Resolve Worker retention run_item dataset_id + evidence into (domain, table_name); fail closed if unknown."""
    domains_map = catchup_class_data.get("domains")
    if not isinstance(domains_map, dict) or not domains_map:
        raise RetentionReplayError("catchup_class.json missing 'domains' map")

    table_to_domains: dict[str, list[str]] = {}
    for dom_name, dom_obj in domains_map.items():
        if not isinstance(dom_obj, dict):
            continue
        for tbl_name in (dom_obj.get("tables") or {}).keys():
            table_to_domains.setdefault(str(tbl_name), []).append(str(dom_name))

    raw_ds = str(dataset_id or "").strip()
    explicit_dom: str | None = None
    candidate_table: str = ""

    # Strip known Worker operation prefixes ('hot-drain:<table>', 'archive-only:<table>')
    rem = raw_ds
    for op_prefix in ("hot-drain:", "archive-only:"):
        if rem.lower().startswith(op_prefix):
            rem = rem[len(op_prefix):].strip()
            break

    if ":" in rem:
        pfx, rest = rem.split(":", 1)
        pfx_l = pfx.strip().lower()
        rest_s = rest.strip()
        if pfx_l in KNOWN_STOCKVISION_DOMAINS:
            explicit_dom = pfx_l
            candidate_table = rest_s
        else:
            # Unknown namespace prefix in dataset_id -> fail closed unless evidence explicitly names a valid table
            candidate_table = ""
    else:
        candidate_table = rem

    if not candidate_table and isinstance(evidence, dict):
        ev_tbl = str(evidence.get("table") or "").strip()
        if ev_tbl:
            candidate_table = ev_tbl

    if candidate_table in WORKER_RETENTION_DATASET_ALIASES:
        candidate_table = WORKER_RETENTION_DATASET_ALIASES[candidate_table]

    if explicit_dom is None and isinstance(evidence, dict):
        ev_dom = str(evidence.get("domain") or evidence.get("source_domain") or "").strip().lower()
        if ev_dom in KNOWN_STOCKVISION_DOMAINS:
            explicit_dom = ev_dom

    if not candidate_table:
        raise RetentionReplayError(
            f"Unresolvable retention dataset_id={raw_ds!r}: cannot parse target table name"
        )

    if explicit_dom is not None:
        dom_tables = (domains_map.get(explicit_dom) or {}).get("tables") or {}
        if candidate_table not in dom_tables:
            raise RetentionReplayError(
                f"Unresolvable retention dataset_id={raw_ds!r}: table {candidate_table!r} not in domain {explicit_dom!r}"
            )
        return explicit_dom, candidate_table

    owners = table_to_domains.get(candidate_table) or []
    if len(owners) == 1:
        return owners[0], candidate_table
    if len(owners) > 1:
        raise RetentionReplayError(
            f"Ambiguous retention dataset_id={raw_ds!r}: table {candidate_table!r} exists in multiple domains {sorted(owners)}"
        )
    raise RetentionReplayError(
        f"Unresolvable retention dataset_id={raw_ds!r}: table {candidate_table!r} not found in catchup_class.json"
    )


def replay_retention_deletes(
    *,
    dsn: str | None = None,
    domain: str,
    schema_name: str,
    catchup_class_data: dict[str, Any],
    retention_runs: list[dict[str, Any]],
    retention_run_items: list[dict[str, Any]],
    export_completed_at_utc: str,
) -> dict[str, Any]:
    """F8 / r3 (SA Decision Option 1): Audit post-export ops.data_retention_runs and require full table re-export.

    Worker retention (`retentionHotWindowDrain.ts` / `retentionArchiveOnly.ts`) writes `hot-drain:<datasetId>`
    with `cutoff_date` only (not key-range evidence), so PG-side DELETE replay from evidence is NOT attempted.

    Fail-closed invariants:
      - `export_completed_at_utc`, run `created_at`, and non-empty `completed_at` are strictly parsed into
        timezone-aware UTC `datetime` objects (NO string comparisons!); any unparseable timestamp -> FAIL.
      - Any post-export retention run (`created_ts > watermark` or `completed_ts > watermark`) whose
        `status` is not in `('success', 'skipped')` or missing `completed_at` -> FAIL.
      - Any post-export `run_item` with `deleted_rows > 0` whose `dataset_id` cannot be unambiguously
        resolved to `(domain, table)` in `catchup_class.json` -> FAIL (NEVER silently skip!).
      - Any post-export `deleted_rows > 0` belonging to target `domain` -> raises
        `RetentionReexportRequiredError` (with `.report` containing `status="REQUIRES_FULL_REEXPORT"` and
        `requires_full_reexport_tables`), NEVER returns `RETENTION_REPLAY_OK`!
      - ONLY when 0 unresolved deletes AND 0 deleted rows in target `domain` are verified does this return
        `status="RETENTION_REPLAY_OK"`.
    """
    _ = dsn  # Retained in signature for CLI/API compatibility; SA Option 1 performs pure fail-closed audit (no PG DELETE).
    watermark_ts = parse_utc_timestamp(export_completed_at_utc, field_name="export_completed_at_utc")

    dom_entry = (catchup_class_data.get("domains") or {}).get(domain)
    if not isinstance(dom_entry, dict):
        raise RetentionReplayError(f"Domain {domain!r} not found in catchup_class.json")
    dom_tables_meta = dom_entry.get("tables") or {}

    if not isinstance(retention_runs, list) or not isinstance(retention_run_items, list):
        raise RetentionReplayError("retention_runs and retention_run_items must be lists")

    # Identify all post-export retention runs using strict UTC datetime comparison!
    post_export_run_ids: set[str] = set()
    for idx, run in enumerate(retention_runs):
        if not isinstance(run, dict):
            raise RetentionReplayError(f"data_retention_runs[{idx}] must be an object")
        rid = str(run.get("run_id") or "").strip()
        if not rid:
            raise RetentionReplayError(f"Incomplete data_retention_runs[{idx}] record (missing run_id)")
        created_ts = parse_utc_timestamp(run.get("created_at"), field_name=f"run[{rid}].created_at")
        completed_raw = run.get("completed_at")
        completed_ts = (
            parse_utc_timestamp(completed_raw, field_name=f"run[{rid}].completed_at")
            if completed_raw is not None and str(completed_raw).strip() != ""
            else None
        )
        status = str(run.get("status") or "").strip().lower()
        is_post = (created_ts > watermark_ts) or (completed_ts is not None and completed_ts > watermark_ts)
        if not is_post:
            continue
        if status not in ("success", "skipped") or completed_ts is None:
            raise RetentionReplayError(
                f"Post-export retention run {rid!r} is incomplete or failed (status={status!r}, completed_at={completed_raw!r})"
            )
        post_export_run_ids.add(rid)

    reexport_by_table: dict[str, dict[str, Any]] = {}
    other_domain_deletes: list[dict[str, Any]] = []
    for idx, item in enumerate(retention_run_items):
        if not isinstance(item, dict):
            raise RetentionReplayError(f"data_retention_run_items[{idx}] must be an object")
        rid = str(item.get("run_id") or "").strip()
        if rid not in post_export_run_ids:
            continue
        item_status = str(item.get("status") or "").strip().lower()
        if item_status not in ("success", "skipped"):
            raise RetentionReplayError(
                f"Post-export retention run_item {rid}/{item.get('dataset_id')} status={item_status!r}"
            )
        del_rows = int(item.get("deleted_rows") or 0)
        if del_rows <= 0:
            continue

        ev_raw = item.get("evidence_json")
        if ev_raw is None or ev_raw == "":
            ev: dict[str, Any] = {}
        elif isinstance(ev_raw, dict):
            ev = ev_raw
        elif isinstance(ev_raw, str):
            try:
                parsed_ev = json.loads(ev_raw)
            except Exception:
                raise RetentionReplayError(
                    f"Unparseable evidence_json on retention item {rid}/{item.get('dataset_id')}"
                ) from None
            if not isinstance(parsed_ev, dict):
                raise RetentionReplayError(
                    f"Non-object evidence_json on retention item {rid}/{item.get('dataset_id')}"
                )
            ev = parsed_ev
        else:
            raise RetentionReplayError(
                f"Invalid evidence_json type on retention item {rid}/{item.get('dataset_id')}"
            )

        raw_ds = str(item.get("dataset_id") or "").strip()
        item_dom, tname = resolve_retention_dataset(raw_ds, ev, catchup_class_data)

        cutoff_date = ev.get("cutoff_date") or ev.get("cutoff_value") or item.get("cursor_date")
        if item_dom != domain:
            other_domain_deletes.append(
                {
                    "run_id": rid,
                    "domain": item_dom,
                    "table": tname,
                    "dataset_id": raw_ds,
                    "deleted_rows": del_rows,
                }
            )
            continue

        tinfo = dom_tables_meta.get(tname) or {}
        entry = reexport_by_table.setdefault(
            tname,
            {
                "table": tname,
                "catchup_class": str(tinfo.get("catchup_class") or "unknown"),
                "deleted_rows_total": 0,
                "run_ids": [],
                "dataset_ids": [],
                "cutoff_dates": [],
            },
        )
        entry["deleted_rows_total"] += del_rows
        if rid not in entry["run_ids"]:
            entry["run_ids"].append(rid)
        if raw_ds and raw_ds not in entry["dataset_ids"]:
            entry["dataset_ids"].append(raw_ds)
        if cutoff_date is not None and str(cutoff_date) not in entry["cutoff_dates"]:
            entry["cutoff_dates"].append(str(cutoff_date))

    if reexport_by_table:
        reexport_list = [reexport_by_table[k] for k in sorted(reexport_by_table)]
        total_deleted = sum(e["deleted_rows_total"] for e in reexport_list)
        report = {
            "schema": "stockvision-cloudsql-retention-audit-v2",
            "policy": "sa_option_1_full_reexport_no_pg_delete_replay",
            "domain": domain,
            "target_schema": schema_name,
            "export_completed_at_utc": watermark_ts.isoformat(),
            "post_export_runs_checked": len(post_export_run_ids),
            "requires_full_reexport_tables": reexport_list,
            "total_deleted_rows_in_domain": total_deleted,
            "other_domain_deletes": other_domain_deletes,
            "replayed_items": [],
            "status": "REQUIRES_FULL_REEXPORT",
        }
        summary = ", ".join(
            f"{e['table']}(deleted_rows={e['deleted_rows_total']}, class={e['catchup_class']})"
            for e in reexport_list
        )
        raise RetentionReexportRequiredError(
            f"REQUIRES_FULL_REEXPORT: domain={domain} had {total_deleted} post-export retention delete(s) "
            f"across {len(reexport_list)} table(s): {summary}",
            report=report,
        )

    return {
        "schema": "stockvision-cloudsql-retention-audit-v2",
        "policy": "sa_option_1_full_reexport_no_pg_delete_replay",
        "domain": domain,
        "target_schema": schema_name,
        "export_completed_at_utc": watermark_ts.isoformat(),
        "post_export_runs_checked": len(post_export_run_ids),
        "requires_full_reexport_tables": [],
        "total_deleted_rows_in_domain": 0,
        "other_domain_deletes": other_domain_deletes,
        "replayed_items": [],
        "status": "RETENTION_REPLAY_OK",
    }


def _atomic_write_report(out_path: Path, report: dict[str, Any]) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_suffix(out_path.suffix + f".partial.{os.getpid()}")
    tmp.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, out_path)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Card #684 (S0-5 r3) generic 7-domain PG loader & F8 retention delete audit.")
    parser.add_argument("--logical-schema", type=Path, required=True)
    parser.add_argument("--ddl-dir", type=Path, default=None)
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--schema-name", default=None)
    parser.add_argument(
        "--tables",
        default=None,
        help=(
            "Optional comma-separated table subset (marks report PARTIAL_LOAD_OK). "
            "Note: full-domain 30_foreign_keys.sql validates all domain FKs; skip 30_foreign_keys.sql "
            "(via subset DDL dir or --no-ddl) if parent tables are omitted from --tables."
        ),
    )
    parser.add_argument("--max-rows-per-table", type=int, default=None)
    parser.add_argument("--no-ddl", action="store_true", help="Skip DDL files (refused if target tables have triggers/incoming FKs).")
    parser.add_argument("--recreate-schema", action="store_true", help="Drop & recreate existing target schema inside transaction.")
    parser.add_argument("--allow-repo-schema", action="store_true", help="Allow repo-mode logical JSON (testing only).")
    parser.add_argument("--type-overrides", type=Path, default=None, help="Optional SA-approved type_overrides.json.")
    parser.add_argument("--exclusions", type=Path, default=None)
    # F8 / r3 SA Option 1 post-export retention delete audit options
    parser.add_argument("--replay-retention-deletes", action="store_true")
    parser.add_argument("--catchup-class", type=Path, default=None)
    parser.add_argument("--retention-runs-jsonl", type=Path, default=None)
    parser.add_argument("--retention-run-items-jsonl", type=Path, default=None)
    parser.add_argument("--export-completed-at-utc", default=None)
    parser.add_argument("--out", type=Path, default=None)
    # Formal-target mode (Cloud SQL formal instance via local cloud-sql-proxy; never a DSN or public IP)
    parser.add_argument(
        "--formal-target",
        action="store_true",
        help="Load into the allowlisted Cloud SQL formal instance via local cloud-sql-proxy.",
    )
    parser.add_argument("--formal-instance", default=None, help=f"Must be exactly {FORMAL_INSTANCE_ALLOWLIST!r}.")
    parser.add_argument("--formal-db", default=None, help=f"Must be exactly {FORMAL_DB_ALLOWLIST!r}.")
    parser.add_argument(
        "--formal-proxy-port",
        type=int,
        default=None,
        help="Required local cloud-sql-proxy TCP port on 127.0.0.1 (1..65535) when --formal-target is set.",
    )
    args = parser.parse_args(argv)

    # F1: Always remove any stale --out report BEFORE starting so a failed rerun never leaves a stale OK file!
    if args.out is not None and args.out.exists():
        args.out.unlink()

    target_mode = "formal" if args.formal_target else "test"
    if args.formal_target:
        try:
            assert_formal_target_args(args.formal_instance, args.formal_db, args.formal_proxy_port)
            assert_formal_env_clean()
            if args.recreate_schema:
                raise RuntimeError("REFUSED: --recreate-schema is forbidden in formal target mode")
            if args.allow_repo_schema:
                raise RuntimeError("REFUSED: --allow-repo-schema is forbidden in formal target mode")
            if args.tables or args.max_rows_per_table is not None:
                raise RuntimeError("REFUSED: --tables/--max-rows-per-table are forbidden in formal target mode")
        except RuntimeError as exc:
            sys.stderr.write(f"{exc}\n")
            return 2
    elif args.formal_instance is not None or args.formal_db is not None or args.formal_proxy_port is not None:
        sys.stderr.write("REFUSED: --formal-instance/--formal-db/--formal-proxy-port require --formal-target\n")
        return 2

    logical_schema = json.loads(args.logical_schema.read_text(encoding="utf-8"))
    domain = str(logical_schema.get("domain") or "")
    target_schema = args.schema_name or domain

    if args.replay_retention_deletes:
        # Formal mode: the audit is offline (no PG access) and never reads a DSN.
        dsn = "" if args.formal_target else (os.environ.get("PG_DSN") or os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
        try:
            if not (args.catchup_class and args.retention_runs_jsonl and args.retention_run_items_jsonl and args.export_completed_at_utc):
                raise RetentionReplayError(
                    "--replay-retention-deletes requires --catchup-class, --retention-runs-jsonl, "
                    "--retention-run-items-jsonl, and --export-completed-at-utc"
                )
            cu = json.loads(args.catchup_class.read_text(encoding="utf-8"))
            runs = _load_jsonl_records(args.retention_runs_jsonl, "retention_runs")
            items = _load_jsonl_records(args.retention_run_items_jsonl, "retention_run_items")
            rep = replay_retention_deletes(
                dsn=dsn or None,
                domain=domain,
                schema_name=target_schema,
                catchup_class_data=cu,
                retention_runs=runs,
                retention_run_items=items,
                export_completed_at_utc=args.export_completed_at_utc,
            )
        except RetentionReexportRequiredError as exc:
            exc.report["target_mode"] = target_mode
            if args.out is not None:
                _atomic_write_report(args.out, exc.report)
            sys.stderr.write(f"{exc}\n")
            return 2
        except Exception as exc:
            sys.stderr.write(f"RETENTION_REPLAY_STOP: {format_safe_pg_error(exc, dsn=dsn)}\n")
            return 2
        rep["target_mode"] = target_mode
        if args.out is not None:
            _atomic_write_report(args.out, rep)
        print(f"RETENTION_REPLAY_OK: domain={domain} checked_runs={rep['post_export_runs_checked']} deleted_rows=0")
        return 0

    if args.ddl_dir is None or args.data_dir is None:
        sys.stderr.write("ERROR: --ddl-dir and --data-dir are required for load mode.\n")
        return 2

    dsn = ""
    connect_kwargs: dict[str, Any] | None = None
    secret_values: tuple[str, ...] = ()
    if args.formal_target:
        try:
            connect_kwargs = resolve_formal_connection(args.formal_instance, args.formal_db, args.formal_proxy_port)
        except Exception as exc:
            sys.stderr.write(f"LOAD_READBACK_STOP: {sanitize_error_text(str(exc))}\n")
            return 2
        secret_values = (str(connect_kwargs["password"]),)
        print(
            f"[cred-hygiene] formal target resolved via local proxy "
            f"(instance={FORMAL_INSTANCE_ALLOWLIST} db={FORMAL_DB_ALLOWLIST} "
            f"host={FORMAL_PROXY_HOST} port={connect_kwargs['port']} password_len={len(secret_values[0])})"
        )
    else:
        dsn = (os.environ.get("PG_DSN") or os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
        if not dsn:
            sys.stderr.write("ERROR: PG_DSN or CLOUDSQL_TEST_PG_DSN env var required (never pass DSN in argv).\n")
            return 2
        try:
            assert_safe_test_dsn(dsn)
        except RuntimeError as exc:
            sys.stderr.write(f"{sanitize_error_text(str(exc), dsn)}\n")
            return 2
        print(f"[cred-hygiene] PG DSN loaded (dsn_len={len(dsn)})")

    selected = [s.strip() for s in args.tables.split(",") if s.strip()] if args.tables else None
    overrides = json.loads(args.type_overrides.read_text(encoding="utf-8")) if args.type_overrides else None
    excl = json.loads(args.exclusions.read_text(encoding="utf-8")) if (args.exclusions and args.exclusions.is_file()) else None

    try:
        report = load_domain_to_pg(
            dsn=dsn,
            logical_schema=logical_schema,
            ddl_dir=args.ddl_dir,
            data_dir=args.data_dir,
            schema_name=args.schema_name,
            selected_tables=selected,
            apply_ddl=not args.no_ddl,
            max_rows_per_table=args.max_rows_per_table,
            type_overrides=overrides,
            exclusions=excl,
            allow_repo_schema=args.allow_repo_schema,
            recreate_schema=args.recreate_schema,
            target_mode=target_mode,
            connect_kwargs=connect_kwargs,
        )
    except Exception as exc:
        sys.stderr.write(f"LOAD_READBACK_STOP: {format_safe_pg_error(exc, dsn=dsn, secrets=secret_values)}\n")
        return 2
    finally:
        connect_kwargs = None

    if args.out is not None:
        _atomic_write_report(args.out, report)

    print(
        f"{report['readback_status']}: domain={report['domain']} tables={len(report['tables'])} "
        f"sequences_verified={len(report['sequence_checks'])} fks_validated={report['fk_validated_count']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
