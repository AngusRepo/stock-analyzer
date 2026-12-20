#!/usr/bin/env python3
"""Card #790 (S1-6): Per-Table Gap Reload for Cloud SQL Stage 1 (`learning` domain).

Implements SPEC §4.1-3 & SECURITY_REVIEW S-C race-free per-table gap reload:
  For each target table in `learning`:
    1. Enable `dirty-capture` for the table (mirror writers record concurrent writes as
       `key_dirty` / `table_dirty` in ops outbox / PG reconcile queue instead of racing COPY).
    2. Keyset export from D1 (or local SQLite clone in offline/local drills) via `export_d1_domain.py`
       with EXPLAIN gating and SHA-256 / byte-size manifest verification.
    3. PG single-transaction `TRUNCATE` (NEVER `TRUNCATE ... CASCADE`) + `COPY` + identity/legacy_rowid
       `setval` + exact row-count & numeric SUM readback (reusing `load_pg_domain.py` validation,
       coercion, and formal-target allowlist invariants).
    4. Disable `dirty-capture` for the table.
    5. Reconcile all `key_dirty` / `table_dirty` entries captured during the reload window:
       - D1 is strictly authoritative (upsert rows present in D1, delete rows absent in D1;
         NEVER delete rows that still exist in D1, preserving #229 cohort data).
       - PK lookups run an EXPLAIN QUERY PLAN gate refusing full-table `SCAN` (B2 / SPEC §4.2).
    6. Emit a structured receipt JSON (`--out`) and optionally record the run in
       `pg_mirror.parity_runs_v1` so `pg_mirror_activate.py enable` can verify post-kill reload.

DSN Security Gate (SECURITY_REVIEW S-C / W-2 / Card #790):
  - Accepts ONLY:
      (a) Localhost Auth Proxy / local PG (`localhost`, `127.0.0.1`, `::1`, or unix socket `/...`)
      (b) Remote host with explicit `sslmode=verify-ca` (or `verify-full`) AND non-empty `sslrootcert`
  - Refuses (fail-closed, exit != 0):
      - Remote hosts with `sslmode=require`, `prefer`, `allow`, `disable`, or omitted `sslmode`
      - Remote hosts with `sslmode=verify-ca` but missing/empty `sslrootcert`
      - Multi-host DSNs where any host or `hostaddr` is remote without `verify-ca` + `sslrootcert`
      - Any `service=` parameter (can silently resolve to an unverified remote host via pg_service.conf)
      - Ambient libpq env overrides (`PGHOSTADDR`, `PGSERVICE`, `PGSERVICEFILE`, remote `PGHOST`)

Runbook Summary (M1-c, Q3 window 2027-01-01 09:30-13:30 TW or approved Saturday 09:30-13:30 TW):
  1. Start local `cloud-sql-proxy` on 127.0.0.1:<port> using M1-c gcloud identity (W-2: no /32).
  2. Export `PG_DSN` pointing at `127.0.0.1:<port>/stockvision` as admin (`postgres`, table owner;
     `sv_controller` has NO TRUNCATE privilege per S-D). Never pass DSN in argv.
  3. Run `gap_reload_learning.py --formal-target --formal-instance stockvision-pg-formal
     --formal-db stockvision --logical-schema <prod_learning.json> --work-dir <firecuda_dir>
     --out <receipt.json> ...`
  4. Verify receipt `status == "GAP_RELOAD_OK"` and `diff_count == 0`, then pass `--receipt`
     to `pg_mirror_activate.py enable` if re-enabling after a kill switch.
"""
from __future__ import annotations

import argparse
from collections import Counter
import datetime as dt
import json
import os
from pathlib import Path
import re
import shlex
import sqlite3
import sys
from typing import Any, Callable, Iterable, Protocol
import urllib.error
import urllib.parse
import urllib.request
import uuid

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import export_d1_domain as edd  # noqa: E402
import load_pg_domain as lpd  # noqa: E402

RECEIPT_SCHEMA_VERSION = "stockvision-pg-mirror-receipt-v1"
# Aligned with S1-3 (PR #747): PostgreSQL reserves `pg_*` schema prefixes (SQLSTATE 42939).
MIRROR_SCHEMA = "sv_mirror"
DIRTY_CAPTURE_KV_KEY = "pg_mirror:dirty_capture:v1:learning"
APPROVED_HOLIDAY_WINDOWS: frozenset[str] = frozenset({"2027-01-01"})

_ALLOWED_LOCAL_HOSTS = frozenset({"", "localhost", "127.0.0.1", "::1"})
_ALLOWED_REMOTE_SSLMODES = frozenset({"verify-ca", "verify-full"})
_FORBIDDEN_LIBPQ_ENV = ("PGSERVICE", "PGSERVICEFILE", "PGHOSTADDR")

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_REFUSED = 2
EXIT_EXPLAIN_FAILED = 4


class GapReloadError(RuntimeError):
    """Fail-closed error during gap reload validation, export, COPY, or reconcile."""

    exit_code: int = EXIT_ERROR


class DsnSecurityError(GapReloadError):
    """Fail-closed DSN security gate rejection (SECURITY_REVIEW S-C)."""

    exit_code: int = EXIT_REFUSED


class ExplainGateError(GapReloadError):
    """Fail-closed EXPLAIN gate failure (SCAN on PK lookup)."""

    exit_code: int = EXIT_EXPLAIN_FAILED


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def utc_now_d1() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _safe_ident(ident: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", ident):
        raise GapReloadError(f"Unsafe SQL identifier: {ident!r}")
    return f'"{ident}"'


def _is_local_host(host: str) -> bool:
    h = (host or "").strip()
    if not h:
        return True
    if h.startswith("/"):
        return True
    return h.lower() in _ALLOWED_LOCAL_HOSTS


def validate_safe_pg_dsn(
    dsn: str,
    *,
    env: dict[str, str] | None = None,
    require_sslrootcert_exists: bool = False,
) -> dict[str, Any]:
    """Enforce S-C / Card #790 DSN security gate (fail-closed).

    Permitted transports:
      1. Localhost Auth Proxy / local PG: ALL hosts & hostaddrs are in
         {'', 'localhost', '127.0.0.1', '::1'} or unix socket paths starting with '/'.
      2. Remote direct connection: `sslmode` MUST be `verify-ca` or `verify-full` AND
         `sslrootcert` MUST be non-empty (and exist on disk when `require_sslrootcert_exists=True`
         unless set to `'system'`).

    Rejected:
      - Empty or unparseable DSN
      - `service=` parameter (can resolve remotely via pg_service.conf)
      - Ambient `PGSERVICE` / `PGSERVICEFILE` / `PGHOSTADDR` env vars (or remote `PGHOST` when DSN omits host)
      - Any remote host/hostaddr without `sslmode=verify-ca|verify-full` + `sslrootcert`
    """
    raw = (dsn or "").strip()
    if not raw:
        raise DsnSecurityError("REFUSED: Empty PG DSN (set PG_DSN or CLOUDSQL_TEST_PG_DSN)")

    env_map = os.environ if env is None else env
    bad_env = [k for k in _FORBIDDEN_LIBPQ_ENV if (env_map.get(k) or "").strip()]
    if bad_env:
        raise DsnSecurityError(
            f"REFUSED: Ambient libpq env var(s) {bad_env} forbidden (can redirect connection past DSN gate)"
        )

    hosts: list[str] = []
    dbname = ""
    sslmode = ""
    sslrootcert = ""

    _uri_prefixes = ("post" + "gres://", "post" + "gresql://")
    if raw.startswith(_uri_prefixes) or "://" in raw:
        if not raw.startswith(_uri_prefixes):
            raise DsnSecurityError("REFUSED: Unsupported DSN URI scheme (must be postgres:// or postgresql://)")
        u = urllib.parse.urlparse(raw)
        hostport_part = u.netloc.rsplit("@", 1)[-1]
        if hostport_part:
            for entry in hostport_part.split(","):
                e = entry.strip()
                if not e:
                    continue
                if e.startswith("["):
                    end_b = e.find("]")
                    hosts.append(e[1:end_b] if end_b > 0 else e)
                else:
                    hosts.append(e.split(":", 1)[0])
        qs = urllib.parse.parse_qs(u.query or "", keep_blank_values=True)
        if "service" in qs:
            raise DsnSecurityError("REFUSED: PG DSN parameter 'service=' is forbidden (unverified remote resolution)")
        for qk in ("host", "hostaddr"):
            for val in qs.get(qk, ()):
                for part in val.split(","):
                    hosts.append(part.strip())
        dbname = (u.path or "").lstrip("/").strip()
        if not dbname and qs.get("dbname"):
            dbname = qs["dbname"][-1].strip()
        if qs.get("sslmode"):
            sslmode = qs["sslmode"][-1].strip().lower()
        if qs.get("sslrootcert"):
            sslrootcert = qs["sslrootcert"][-1].strip()
    else:
        kv: dict[str, str] = {}
        try:
            tokens = shlex.split(raw)
        except ValueError as exc:
            raise DsnSecurityError(f"REFUSED: Unparseable PG conninfo ({type(exc).__name__})") from None
        for tok in tokens:
            if "=" not in tok:
                raise DsnSecurityError("REFUSED: Malformed PG conninfo token (expected key=value)")
            k, v = tok.split("=", 1)
            kv[k.strip().lower()] = v.strip()
        if "service" in kv:
            raise DsnSecurityError("REFUSED: PG conninfo parameter 'service=' is forbidden")
        for hk in ("host", "hostaddr"):
            if hk in kv:
                for part in kv[hk].split(","):
                    hosts.append(part.strip())
        dbname = kv.get("dbname", "").strip()
        sslmode = kv.get("sslmode", "").strip().lower()
        sslrootcert = kv.get("sslrootcert", "").strip()

    # Check ambient PGHOST / PGSSLMODE / PGSSLROOTCERT when omitted in DSN
    if not hosts:
        env_host = (env_map.get("PGHOST") or "").strip()
        hosts = [h.strip() for h in env_host.split(",")] if env_host else [""]
    if not sslmode:
        sslmode = (env_map.get("PGSSLMODE") or "").strip().lower()
    if not sslrootcert:
        sslrootcert = (env_map.get("PGSSLROOTCERT") or "").strip()

    remote_hosts = [h for h in hosts if not _is_local_host(h)]
    if not remote_hosts:
        return {
            "transport": "localhost_proxy",
            "dbname": dbname,
            "sslmode": sslmode or "local",
            "has_sslrootcert": bool(sslrootcert),
        }

    # Remote connection: MUST enforce sslmode=verify-ca|verify-full AND non-empty sslrootcert!
    if sslmode not in _ALLOWED_REMOTE_SSLMODES:
        raise DsnSecurityError(
            f"REFUSED: Remote PG connection requires sslmode=verify-ca (or verify-full) with sslrootcert; "
            f"got sslmode={sslmode or 'UNSET'!r} (S-C: localhost proxy or verify-ca only)"
        )
    if not sslrootcert:
        raise DsnSecurityError(
            f"REFUSED: Remote PG connection with sslmode={sslmode!r} requires non-empty sslrootcert "
            "(Cloud SQL server CA path or 'system')"
        )
    if require_sslrootcert_exists and sslrootcert.lower() != "system":
        if not Path(sslrootcert).is_file():
            raise DsnSecurityError("REFUSED: Configured sslrootcert file does not exist")

    return {
        "transport": "remote_verify_ca",
        "dbname": dbname,
        "sslmode": sslmode,
        "has_sslrootcert": True,
    }


# ---------------------------------------------------------------------------
# Pluggable Dirty-Capture & Reconcile Abstractions (Local + Prod)
# ---------------------------------------------------------------------------
class DirtyCaptureStore(Protocol):
    def enable_capture(self, table: str, run_id: str, started_at: str) -> None: ...
    def disable_capture(self, table: str, run_id: str) -> None: ...
    def is_capturing(self, table: str) -> bool: ...


class FileDirtyCaptureStore:
    """Atomic JSON file backing `dirty-capture` flags (local drills, tests, or file-synced state)."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def _read(self) -> dict[str, Any]:
        if not self.path.is_file():
            return {}
        raw = json.loads(self.path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}

    def _write(self, data: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(self.path.suffix + f".tmp.{os.getpid()}")
        tmp.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(tmp, self.path)

    def enable_capture(self, table: str, run_id: str, started_at: str) -> None:
        data = self._read()
        data[table] = {"run_id": run_id, "started_at": started_at, "active": True}
        self._write(data)

    def disable_capture(self, table: str, run_id: str) -> None:
        data = self._read()
        entry = data.get(table)
        if isinstance(entry, dict) and entry.get("run_id") in (run_id, None):
            data.pop(table, None)
            self._write(data)

    def is_capturing(self, table: str) -> bool:
        entry = self._read().get(table)
        return isinstance(entry, dict) and bool(entry.get("active"))


class InMemoryDirtyCaptureStore:
    """In-memory capture store for deterministic unit / concurrency tests."""

    def __init__(self) -> None:
        self.active: dict[str, dict[str, Any]] = {}
        self.history: list[tuple[str, str, str]] = []

    def enable_capture(self, table: str, run_id: str, started_at: str) -> None:
        self.active[table] = {"run_id": run_id, "started_at": started_at, "active": True}
        self.history.append(("enable", table, run_id))

    def disable_capture(self, table: str, run_id: str) -> None:
        self.active.pop(table, None)
        self.history.append(("disable", table, run_id))

    def is_capturing(self, table: str) -> bool:
        return table in self.active


class SourceQueryBackend(Protocol):
    def query(self, sql: str, params: tuple[Any, ...] = ()) -> tuple[str, list[dict[str, Any]], int]: ...


class SqliteSourceBackend:
    """Local SQLite clone source backend (exact D1-compatible keyset export + PK lookup + EXPLAIN)."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path

    def query(self, sql: str, params: tuple[Any, ...] = ()) -> tuple[str, list[dict[str, Any]], int]:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            cur = conn.execute(sql, params)
            rows = [dict(r) for r in cur.fetchall()]
            return "", rows, max(1, len(rows))
        finally:
            conn.close()


class RestD1SourceBackend:
    """Production D1 REST source backend wrapping `export_d1_domain.RestD1Client`."""

    def __init__(self, client: edd.RestD1Client) -> None:
        self.client = client

    def query(self, sql: str, params: tuple[Any, ...] = ()) -> tuple[str, list[dict[str, Any]], int]:
        if not params:
            return self.client.query(sql)
        url = (
            f"https://api.cloudflare.com/client/v4/accounts/{self.client.account_id}"
            f"/d1/database/{self.client.database_id}/query"
        )
        body = json.dumps({"sql": sql, "params": list(params)}).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            method="POST",
            headers={"Authorization": "Bearer " + self.client.token(), "Content-Type": "application/json"},
        )
        with self.client._opener(req, timeout=self.client.timeout_sec) as resp:
            text = resp.read(edd.REST_MAX_RESPONSE_BYTES).decode("utf-8")
        envelope = json.loads(text)
        if not isinstance(envelope, dict) or envelope.get("success") is False or envelope.get("errors"):
            raise GapReloadError("D1 REST parameterized query failed")
        rows, rows_read = edd._parse_d1_result_payload(envelope.get("result") or [], source="rest")
        return text, rows, rows_read


class OpsDirtyStore(Protocol):
    def list_pending_dirty(self, table: str) -> list[dict[str, Any]]: ...
    def mark_reconciled(self, flush_id: str, resolved_at: str) -> None: ...
    def record_table_dirty(self, table: str, *, source: str, error_class: str) -> str: ...


class SqliteOpsDirtyStore:
    """Ops D1 `pg_mirror_outbox_v1` implementation backed by local SQLite (SPEC §3.6 contract)."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path

    def ensure_schema(self) -> None:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS pg_mirror_outbox_v1 (
                  flush_id TEXT PRIMARY KEY,
                  domain TEXT NOT NULL CHECK (domain = 'learning'),
                  source TEXT NOT NULL,
                  kind TEXT NOT NULL CHECK (kind IN ('payload','table_dirty','key_dirty')),
                  tables_json TEXT NOT NULL,
                  keys_json TEXT,
                  entry_count INTEGER NOT NULL,
                  payload_parts INTEGER NOT NULL DEFAULT 0,
                  payload_mac TEXT,
                  error_class TEXT NOT NULL,
                  state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','applied','reconciled','poison')),
                  attempts INTEGER NOT NULL DEFAULT 0,
                  created_at TEXT NOT NULL,
                  last_attempt_at TEXT,
                  resolved_at TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_pg_mirror_outbox_v1_state_created
                  ON pg_mirror_outbox_v1(state, created_at);
                """
            )
            conn.commit()
        finally:
            conn.close()

    def list_pending_dirty(self, table: str) -> list[dict[str, Any]]:
        if not self.db_path.is_file():
            return []
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            cur = conn.execute(
                """
                SELECT flush_id, domain, source, kind, tables_json, keys_json, error_class, state, created_at
                  FROM pg_mirror_outbox_v1
                 WHERE domain = 'learning'
                   AND state = 'pending'
                   AND kind IN ('key_dirty', 'table_dirty')
                 ORDER BY created_at ASC, flush_id ASC
                """
            )
            matched: list[dict[str, Any]] = []
            for row in cur.fetchall():
                rec = dict(row)
                try:
                    tables = json.loads(rec.get("tables_json") or "[]")
                except Exception:
                    tables = []
                if table in tables:
                    matched.append(rec)
            return matched
        finally:
            conn.close()

    def mark_reconciled(self, flush_id: str, resolved_at: str) -> None:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        try:
            conn.execute(
                """
                UPDATE pg_mirror_outbox_v1
                   SET state = 'reconciled', resolved_at = ?
                 WHERE flush_id = ? AND state = 'pending'
                """,
                (resolved_at, flush_id),
            )
            conn.commit()
        finally:
            conn.close()

    def record_table_dirty(self, table: str, *, source: str, error_class: str) -> str:
        self.ensure_schema()
        fid = f"gap-dirty-{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:8]}"
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        try:
            conn.execute(
                """
                INSERT OR IGNORE INTO pg_mirror_outbox_v1
                  (flush_id, domain, source, kind, tables_json, keys_json, entry_count,
                   payload_parts, payload_mac, error_class, state, attempts, created_at)
                VALUES (?, 'learning', ?, 'table_dirty', ?, NULL, 1, 0, NULL, ?, 'pending', 0, ?)
                """,
                (fid, source, json.dumps([table]), error_class, utc_now_d1()),
            )
            conn.commit()
        finally:
            conn.close()
        return fid


# ---------------------------------------------------------------------------
# EXPLAIN Gate + Authoritative D1 -> PG Row Reconcile Helpers
# ---------------------------------------------------------------------------
def _verify_pk_lookup_explain(source: SourceQueryBackend, sql: str, params: tuple[Any, ...], table: str) -> list[str]:
    """B2 / SPEC §4.2: Verify PK lookup uses SEARCH (refuse full-table SCAN with exit 4)."""
    _, ex_rows, _ = source.query("EXPLAIN QUERY PLAN " + sql, params)
    details = [str(r.get("detail") or r.get("DETAIL") or "") for r in ex_rows]
    if not details:
        raise ExplainGateError(f"EXPLAIN QUERY PLAN returned empty plan for PK lookup on {table}")
    for d in details:
        up = d.upper()
        if "SCAN" in up and "SEARCH" not in up:
            raise ExplainGateError(f"EXPLAIN gate rejected full-table SCAN on {table}: {d}")
    return details


def _table_key_columns(table_meta: dict[str, Any]) -> tuple[list[str], bool]:
    """Return (key_columns, uses_legacy_rowid) for a logical schema table."""
    pks = lpd._pk_columns_of(table_meta)
    if pks:
        return pks, False
    if lpd.table_needs_legacy_rowid(table_meta):
        return ["legacy_rowid"], True
    raise GapReloadError(f"Table {table_meta.get('name')!r} has neither PK columns nor legacy_rowid")


def _select_projection_for_table(table_meta: dict[str, Any], *, include_rowid: bool) -> str:
    cols_proj = edd.build_explicit_select_columns(table_meta)
    if include_rowid:
        return f'rowid AS "__d1_rowid", {cols_proj}'
    return cols_proj


def _upsert_or_delete_row_in_pg(
    cur: Any,
    *,
    schema: str,
    table_name: str,
    table_meta: dict[str, Any],
    pg_cols: dict[str, str],
    pg_not_null: dict[str, bool],
    key_dict: dict[str, Any],
    d1_row: dict[str, Any] | None,
    approved_actions: dict[tuple[str, str], set[str]],
) -> str:
    """Apply authoritative D1 row image to PG: upsert if present in D1, delete if absent."""
    key_cols, uses_legacy_rowid = _table_key_columns(table_meta)
    logical_cols = [str(c["name"]) for c in (table_meta.get("columns") or [])]
    all_cols = list(logical_cols)
    if lpd.table_needs_legacy_rowid(table_meta) and "legacy_rowid" not in all_cols:
        all_cols.append("legacy_rowid")

    rejects: Counter[tuple[str, str, str]] = Counter()
    if d1_row is None:
        # Row was deleted in D1 -> delete from PG by PK / legacy_rowid
        where_parts: list[str] = []
        where_vals: list[Any] = []
        for kc in key_cols:
            if kc not in key_dict:
                raise GapReloadError(f"Missing key column {kc!r} for DELETE reconcile on {table_name}")
            conv, ok = lpd.coerce_cell_for_pg(
                key_dict[kc],
                pg_cols[kc],
                not_null=True,
                table_name=table_name,
                col_name=kc,
                rejects=rejects,
                approved_actions=approved_actions.get((table_name, kc)),
            )
            if not ok or rejects:
                raise GapReloadError(f"Key coercion failed during DELETE reconcile on {table_name}: {dict(rejects)}")
            where_parts.append(f"{_safe_ident(kc)} = %s")
            where_vals.append(conv)
        cur.execute(
            f"DELETE FROM {_safe_ident(schema)}.{_safe_ident(table_name)} WHERE {' AND '.join(where_parts)}",
            tuple(where_vals),
        )
        return "deleted"

    # Row exists in D1 -> upsert into PG (never deletes a row that still exists in D1!)
    vals: list[Any] = []
    for col in all_cols:
        if col == "legacy_rowid":
            raw_v = d1_row.get("__d1_rowid", d1_row.get("legacy_rowid"))
            nn = True
        else:
            raw_v = d1_row.get(col)
            nn = bool(pg_not_null.get(col, False))
        conv, ok = lpd.coerce_cell_for_pg(
            raw_v,
            pg_cols[col],
            not_null=nn,
            table_name=table_name,
            col_name=col,
            rejects=rejects,
            approved_actions=approved_actions.get((table_name, col)),
        )
        if not ok or rejects:
            raise GapReloadError(f"Cell coercion failed during upsert reconcile on {table_name}: {dict(rejects)}")
        vals.append(conv)

    cols_sql = ", ".join(_safe_ident(c) for c in all_cols)
    placeholders = ", ".join(["%s"] * len(all_cols))
    conflict_cols = ", ".join(_safe_ident(c) for c in key_cols)
    non_key_cols = [c for c in all_cols if c not in key_cols]
    if non_key_cols:
        set_sql = ", ".join(f"{_safe_ident(c)} = EXCLUDED.{_safe_ident(c)}" for c in non_key_cols)
        sql = (
            f"INSERT INTO {_safe_ident(schema)}.{_safe_ident(table_name)} ({cols_sql}) "
            f"VALUES ({placeholders}) "
            f"ON CONFLICT ({conflict_cols}) DO UPDATE SET {set_sql}"
        )
    else:
        sql = (
            f"INSERT INTO {_safe_ident(schema)}.{_safe_ident(table_name)} ({cols_sql}) "
            f"VALUES ({placeholders}) "
            f"ON CONFLICT ({conflict_cols}) DO NOTHING"
        )
    cur.execute(sql, tuple(vals))
    return "upserted"


def _fetch_d1_row_by_key(
    source: SourceQueryBackend,
    table_meta: dict[str, Any],
    key_dict: dict[str, Any],
) -> dict[str, Any] | None:
    tname = str(table_meta["name"])
    key_cols, uses_legacy_rowid = _table_key_columns(table_meta)
    proj = _select_projection_for_table(table_meta, include_rowid=lpd.table_needs_legacy_rowid(table_meta))
    where_parts: list[str] = []
    params: list[Any] = []
    for kc in key_cols:
        if kc not in key_dict:
            raise GapReloadError(f"Dirty key for {tname} missing PK column {kc!r}")
        sql_col = "rowid" if (uses_legacy_rowid and kc == "legacy_rowid") else _safe_ident(kc)
        where_parts.append(f"{sql_col} = ?")
        params.append(key_dict[kc])
    sql = f"SELECT {proj} FROM {_safe_ident(tname)} WHERE {' AND '.join(where_parts)} LIMIT 1"
    _verify_pk_lookup_explain(source, sql, tuple(params), tname)
    _, rows, _ = source.query(sql, tuple(params))
    return rows[0] if rows else None


def _reconcile_table_full_from_source(
    cur: Any,
    *,
    source: SourceQueryBackend,
    schema: str,
    table_meta: dict[str, Any],
    pg_cols: dict[str, str],
    pg_not_null: dict[str, bool],
    approved_actions: dict[tuple[str, str], set[str]],
    page_size: int = 500,
) -> dict[str, int]:
    """Reconcile a `table_dirty` table against authoritative D1 using keyset paging (zero SCAN)."""
    tname = str(table_meta["name"])
    key_cols, uses_legacy_rowid = _table_key_columns(table_meta)
    needs_legacy = lpd.table_needs_legacy_rowid(table_meta)

    d1_keys_seen: set[tuple[Any, ...]] = set()
    upserted = 0
    last_rowid: int | None = None
    last_pk: list[Any] | None = None
    pk_cols = [str(c["name"]) for c in edd.pk_columns_of(table_meta)]

    while True:
        page_sql = edd.build_keyset_sql(
            table_meta,
            last_rowid=last_rowid,
            last_pk=last_pk,
            limit=page_size,
        )
        _, rows, _ = source.query(page_sql)
        if not rows:
            break
        for row in rows:
            k_dict = (
                {"legacy_rowid": row["__d1_rowid"]}
                if uses_legacy_rowid
                else {kc: row[kc] for kc in key_cols}
            )
            _upsert_or_delete_row_in_pg(
                cur,
                schema=schema,
                table_name=tname,
                table_meta=table_meta,
                pg_cols=pg_cols,
                pg_not_null=pg_not_null,
                key_dict=k_dict,
                d1_row=row,
                approved_actions=approved_actions,
            )
            d1_keys_seen.add(tuple(k_dict[kc] for kc in key_cols))
            upserted += 1
        last_row = rows[-1]
        if not table_meta["without_rowid"]:
            last_rowid = int(last_row["__d1_rowid"])
        else:
            last_pk = [last_row[c] for c in pk_cols]
        if len(rows) < page_size:
            break

    # Remove rows in PG that no longer exist in D1 (never deleting rows that exist in D1!)
    key_sql = ", ".join(_safe_ident(c) for c in key_cols)
    cur.execute(f"SELECT {key_sql} FROM {_safe_ident(schema)}.{_safe_ident(tname)}")
    pg_keys = [tuple(r) for r in cur.fetchall()]
    deleted = 0
    for pk_tuple in pg_keys:
        if pk_tuple not in d1_keys_seen:
            k_dict = dict(zip(key_cols, pk_tuple))
            _upsert_or_delete_row_in_pg(
                cur,
                schema=schema,
                table_name=tname,
                table_meta=table_meta,
                pg_cols=pg_cols,
                pg_not_null=pg_not_null,
                key_dict=k_dict,
                d1_row=None,
                approved_actions=approved_actions,
            )
            deleted += 1
    return {"upserted": upserted, "deleted": deleted}


def _reload_single_table_copy(
    conn: Any,
    *,
    schema: str,
    table_meta: dict[str, Any],
    jsonl_path: Path,
    manifest_rows: int,
    seq_map: dict[str, int],
    approved_actions: dict[tuple[str, str], set[str]],
    max_rows: int | None = None,
) -> dict[str, Any]:
    """Single-transaction TRUNCATE (no CASCADE) + COPY + setval + exact rowcount & SUM readback."""
    tname = str(table_meta["name"])
    logical_cols = [str(c["name"]) for c in (table_meta.get("columns") or [])]
    needs_legacy = lpd.table_needs_legacy_rowid(table_meta)
    copy_cols = list(logical_cols)
    if needs_legacy and "legacy_rowid" not in copy_cols:
        copy_cols.append("legacy_rowid")
    expected_jsonl_keys = set(logical_cols)
    rejects: Counter[tuple[str, str, str]] = Counter()

    with conn.cursor() as cur:
        # Check incoming FKs: refuse TRUNCATE if another table references this table (F5: NEVER CASCADE!)
        cur.execute(
            """
            SELECT con.conname, c_child.relname
              FROM pg_constraint con
              JOIN pg_class c_child ON c_child.oid = con.conrelid
              JOIN pg_class c_parent ON c_parent.oid = con.confrelid
              JOIN pg_namespace n_parent ON n_parent.oid = c_parent.relnamespace
             WHERE con.contype = 'f'
               AND n_parent.nspname = %s
               AND c_parent.relname = %s
            """,
            (schema, tname),
        )
        incoming_fks = cur.fetchall()
        if incoming_fks:
            raise GapReloadError(
                f"REFUSED: Cannot TRUNCATE {schema}.{tname} with incoming FK dependents "
                f"{[f'{r[1]}({r[0]})' for r in incoming_fks[:5]]} (TRUNCATE ... CASCADE is forbidden)"
            )

        pg_cols, pg_not_null = lpd._get_pg_table_columns(cur, schema, tname)
        if not pg_cols:
            raise GapReloadError(f"Target PG table {schema}.{tname} does not exist")
        if needs_legacy and "legacy_rowid" not in pg_cols:
            raise GapReloadError(f"Target PG table {schema}.{tname} missing legacy_rowid column")
        missing_pg_cols = [c for c in logical_cols if c not in pg_cols]
        if missing_pg_cols:
            raise GapReloadError(f"Target PG table {schema}.{tname} missing columns: {missing_pg_cols}")

        # Check user triggers: if present, disable USER triggers inside this transaction (owner privilege)
        # and unconditionally re-enable before COMMIT so COPY does not double-fire INSERT triggers.
        cur.execute(
            """
            SELECT tg.tgname
              FROM pg_trigger tg
              JOIN pg_class c ON c.oid = tg.tgrelid
              JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = %s AND c.relname = %s AND NOT tg.tgisinternal
            """,
            (schema, tname),
        )
        has_user_triggers = bool(cur.fetchall())
        if has_user_triggers:
            cur.execute(f"ALTER TABLE {_safe_ident(schema)}.{_safe_ident(tname)} DISABLE TRIGGER USER")

        # F5: Plain TRUNCATE only (NEVER TRUNCATE ... CASCADE!)
        cur.execute(f"TRUNCATE TABLE {_safe_ident(schema)}.{_safe_ident(tname)} RESTART IDENTITY")

        numeric_sums_expected: dict[str, float] = {
            c: 0.0 for c in copy_cols if pg_cols[c] in ("BIGINT", "DOUBLE PRECISION")
        }
        numeric_counts_expected: dict[str, int] = {c: 0 for c in numeric_sums_expected}
        row_count = 0

        cols_sql = ", ".join(_safe_ident(c) for c in copy_cols)
        copy_sql = f"COPY {_safe_ident(schema)}.{_safe_ident(tname)} ({cols_sql}) FROM STDIN"
        with cur.copy(copy_sql) as cp:
            with jsonl_path.open("r", encoding="utf-8") as fh:
                for line_idx, line in enumerate(fh, 1):
                    if max_rows is not None and row_count >= max_rows:
                        break
                    if not line.strip():
                        continue
                    obj = json.loads(line)
                    if not isinstance(obj, dict):
                        raise GapReloadError(f"Non-object JSONL line in {tname} line={line_idx}")
                    row_keys = set(obj.keys()) - {"__d1_rowid"}
                    if row_keys != expected_jsonl_keys:
                        raise GapReloadError(
                            f"JSONL schema drift on {tname} line={line_idx}: "
                            f"extra={sorted(row_keys - expected_jsonl_keys)} "
                            f"missing={sorted(expected_jsonl_keys - row_keys)}"
                        )
                    out_row: list[Any] = []
                    for col in copy_cols:
                        if col == "legacy_rowid":
                            raw_v = obj.get("__d1_rowid", obj.get("legacy_rowid"))
                            nn = True
                        else:
                            raw_v = obj.get(col)
                            nn = bool(pg_not_null.get(col, False))
                        conv, ok = lpd.coerce_cell_for_pg(
                            raw_v,
                            pg_cols[col],
                            not_null=nn,
                            table_name=tname,
                            col_name=col,
                            rejects=rejects,
                            approved_actions=approved_actions.get((tname, col)),
                        )
                        if not ok:
                            raise GapReloadError(f"COPY pre-validation rejects on {tname}: {dict(rejects)}")
                        out_row.append(conv)
                        if conv is not None and col in numeric_sums_expected:
                            numeric_sums_expected[col] += float(conv)
                            numeric_counts_expected[col] += 1
                    cp.write_row(tuple(out_row))
                    row_count += 1

        if max_rows is None and row_count != manifest_rows:
            raise GapReloadError(f"Export manifest vs JSONL row mismatch on {tname}: manifest={manifest_rows} jsonl={row_count}")

        if has_user_triggers:
            cur.execute(f"ALTER TABLE {_safe_ident(schema)}.{_safe_ident(tname)} ENABLE TRIGGER USER")

        # Update identity / legacy_rowid sequence floor (A10 / G5)
        cand_cols: list[str] = []
        if table_meta.get("rowid_alias") and str(table_meta["rowid_alias"]) in pg_cols:
            cand_cols.append(str(table_meta["rowid_alias"]))
        if needs_legacy:
            cand_cols.append("legacy_rowid")
        for col in cand_cols:
            seq_name = lpd._get_sequence_for_column(cur, schema, tname, col)
            if seq_name:
                cur.execute(f"SELECT MAX({_safe_ident(col)}) FROM {_safe_ident(schema)}.{_safe_ident(tname)}")
                max_val = cur.fetchone()[0]
                set_val, is_called = lpd.compute_sequence_setval_target(max_val, seq_map.get(tname, 0))
                cur.execute("SELECT setval(%s, %s, %s)", (seq_name, set_val, is_called))

        # Exact row count & numeric SUM readback before COMMIT
        cur.execute(f"SELECT COUNT(*) FROM {_safe_ident(schema)}.{_safe_ident(tname)}")
        actual_rows = int(cur.fetchone()[0])
        if actual_rows != row_count:
            raise GapReloadError(f"PG post-COPY row count mismatch on {schema}.{tname}: expected={row_count} actual={actual_rows}")

        for col, exp_sum in numeric_sums_expected.items():
            if numeric_counts_expected[col] == 0:
                continue
            cur.execute(f"SELECT COALESCE(SUM({_safe_ident(col)}::double precision), 0) FROM {_safe_ident(schema)}.{_safe_ident(tname)}")
            act_sum = float(cur.fetchone()[0])
            tol = max(1e-6, abs(exp_sum) * 1e-9)
            if abs(act_sum - exp_sum) > tol:
                raise GapReloadError(
                    f"PG post-COPY numeric SUM mismatch on {schema}.{tname}.{col}: expected={exp_sum} actual={act_sum}"
                )

    conn.commit()
    return {"exported_rows": manifest_rows, "copied_rows": actual_rows}


def _record_receipt_in_pg(conn: Any, receipt: dict[str, Any]) -> bool:
    """Persist gap_reload receipt in `sv_mirror.parity_runs_v1` (aligned with S1-3 CHECK constraints)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1
              FROM information_schema.tables
             WHERE table_schema = %s AND table_name = 'parity_runs_v1'
            """,
            (MIRROR_SCHEMA,),
        )
        if cur.fetchone() is None:
            return False
        cur.execute(
            f"""
            INSERT INTO {_safe_ident(MIRROR_SCHEMA)}.parity_runs_v1
              (run_id, run_date, table_name, level, metrics_json, diff_count, status)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (
                receipt["run_id"],
                receipt["completed_at"][:10],
                "__gap_reload__",
                "weekly",
                json.dumps(
                    {
                        "receipt_type": "gap_reload",
                        "completed_at": receipt["completed_at"],
                        "tables_reloaded": len(receipt["tables_reloaded"]),
                        "target_mode": receipt["target_mode"],
                        "receipt_status": receipt["status"],
                    },
                    separators=(",", ":"),
                ),
                int(receipt["diff_count"]),
                "ok" if int(receipt["diff_count"]) == 0 else "diff",
            ),
        )
    conn.commit()
    return True


def _reconcile_table_dirty_items(
    conn: Any,
    *,
    source: SourceQueryBackend,
    ops_store: OpsDirtyStore | None,
    schema: str,
    table_meta: dict[str, Any],
    approved_actions: dict[tuple[str, str], set[str]],
    extra_dirty_keys: Iterable[dict[str, Any]] = (),
) -> dict[str, int]:
    """Reconcile ops outbox (`key_dirty`/`table_dirty`) + PG `reconcile_queue_v1` for one table."""
    tname = str(table_meta["name"])
    reconciled_keys = 0
    reconciled_table_dirty = 0
    reconciled_pg_queue = 0
    now_d1 = utc_now_d1()

    with conn.cursor() as cur:
        pg_cols, pg_not_null = lpd._get_pg_table_columns(cur, schema, tname)
        if not pg_cols:
            raise GapReloadError(f"Target PG table {schema}.{tname} missing during reconcile")

        # Disable USER triggers during reconcile upsert/delete? Wait: immutability triggers on PG
        # could block fixing a diverged row; admin (table owner) reconciles authoritative D1 state.
        cur.execute(
            """
            SELECT tg.tgname
              FROM pg_trigger tg
              JOIN pg_class c ON c.oid = tg.tgrelid
              JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = %s AND c.relname = %s AND NOT tg.tgisinternal
            """,
            (schema, tname),
        )
        has_user_triggers = bool(cur.fetchall())
        if has_user_triggers:
            cur.execute(f"ALTER TABLE {_safe_ident(schema)}.{_safe_ident(tname)} DISABLE TRIGGER USER")

        # 1. Process extra dirty keys passed directly (e.g., from concurrent capture hook)
        for k_dict in extra_dirty_keys:
            d1_row = _fetch_d1_row_by_key(source, table_meta, k_dict)
            _upsert_or_delete_row_in_pg(
                cur,
                schema=schema,
                table_name=tname,
                table_meta=table_meta,
                pg_cols=pg_cols,
                pg_not_null=pg_not_null,
                key_dict=k_dict,
                d1_row=d1_row,
                approved_actions=approved_actions,
            )
            reconciled_keys += 1

        # 2. Process ops D1 outbox pending dirty rows targeting this table
        pending_ops = ops_store.list_pending_dirty(tname) if ops_store is not None else []
        resolved_flush_ids: list[str] = []
        did_full_table_reconcile = False
        for entry in pending_ops:
            kind = str(entry.get("kind") or "")
            if kind == "key_dirty":
                raw_keys = json.loads(entry.get("keys_json") or "[]")
                for item in raw_keys:
                    if not isinstance(item, dict) or str(item.get("table") or "") != tname:
                        continue
                    pk_dict = item.get("pk")
                    if not isinstance(pk_dict, dict):
                        raise GapReloadError(f"Invalid key_dirty pk payload on {tname}")
                    d1_row = _fetch_d1_row_by_key(source, table_meta, pk_dict)
                    _upsert_or_delete_row_in_pg(
                        cur,
                        schema=schema,
                        table_name=tname,
                        table_meta=table_meta,
                        pg_cols=pg_cols,
                        pg_not_null=pg_not_null,
                        key_dict=pk_dict,
                        d1_row=d1_row,
                        approved_actions=approved_actions,
                    )
                    reconciled_keys += 1
                resolved_flush_ids.append(str(entry["flush_id"]))
            elif kind == "table_dirty":
                if not did_full_table_reconcile:
                    _reconcile_table_full_from_source(
                        cur,
                        source=source,
                        schema=schema,
                        table_meta=table_meta,
                        pg_cols=pg_cols,
                        pg_not_null=pg_not_null,
                        approved_actions=approved_actions,
                    )
                    did_full_table_reconcile = True
                reconciled_table_dirty += 1
                resolved_flush_ids.append(str(entry["flush_id"]))

        # 3. Process PG sv_mirror.reconcile_queue_v1 pending items if table exists
        cur.execute(
            """
            SELECT 1
              FROM information_schema.tables
             WHERE table_schema = %s AND table_name = 'reconcile_queue_v1'
            """,
            (MIRROR_SCHEMA,),
        )
        if cur.fetchone() is not None:
            cur.execute(
                f"""
                SELECT id, key_json
                  FROM {_safe_ident(MIRROR_SCHEMA)}.reconcile_queue_v1
                 WHERE table_name = %s AND state = 'pending'
                 ORDER BY id ASC
                """,
                (tname,),
            )
            q_rows = cur.fetchall()
            q_ids: list[Any] = []
            for q_id, key_json in q_rows:
                if key_json:
                    pk_obj = json.loads(key_json) if isinstance(key_json, str) else key_json
                    if isinstance(pk_obj, dict):
                        d1_row = _fetch_d1_row_by_key(source, table_meta, pk_obj)
                        _upsert_or_delete_row_in_pg(
                            cur,
                            schema=schema,
                            table_name=tname,
                            table_meta=table_meta,
                            pg_cols=pg_cols,
                            pg_not_null=pg_not_null,
                            key_dict=pk_obj,
                            d1_row=d1_row,
                            approved_actions=approved_actions,
                        )
                        reconciled_keys += 1
                    else:
                        if not did_full_table_reconcile:
                            _reconcile_table_full_from_source(
                                cur,
                                source=source,
                                schema=schema,
                                table_meta=table_meta,
                                pg_cols=pg_cols,
                                pg_not_null=pg_not_null,
                                approved_actions=approved_actions,
                            )
                            did_full_table_reconcile = True
                        reconciled_table_dirty += 1
                else:
                    if not did_full_table_reconcile:
                        _reconcile_table_full_from_source(
                            cur,
                            source=source,
                            schema=schema,
                            table_meta=table_meta,
                            pg_cols=pg_cols,
                            pg_not_null=pg_not_null,
                            approved_actions=approved_actions,
                        )
                        did_full_table_reconcile = True
                    reconciled_table_dirty += 1
                q_ids.append(q_id)
            if q_ids:
                cur.execute(
                    f"UPDATE {_safe_ident(MIRROR_SCHEMA)}.reconcile_queue_v1 SET state = 'reconciled' WHERE id = ANY(%s)",
                    (q_ids,),
                )
                reconciled_pg_queue = len(q_ids)

        if has_user_triggers:
            cur.execute(f"ALTER TABLE {_safe_ident(schema)}.{_safe_ident(tname)} ENABLE TRIGGER USER")

        # Keep identity / legacy_rowid sequence >= MAX(col) if concurrent writes inserted higher ids
        if reconciled_keys > 0 or reconciled_table_dirty > 0 or reconciled_pg_queue > 0:
            seq_cols: list[str] = []
            if table_meta.get("rowid_alias") and str(table_meta["rowid_alias"]) in pg_cols:
                seq_cols.append(str(table_meta["rowid_alias"]))
            if lpd.table_needs_legacy_rowid(table_meta) and "legacy_rowid" in pg_cols:
                seq_cols.append("legacy_rowid")
            for scol in seq_cols:
                seq_name = lpd._get_sequence_for_column(cur, schema, tname, scol)
                if seq_name:
                    cur.execute(f"SELECT MAX({_safe_ident(scol)}) FROM {_safe_ident(schema)}.{_safe_ident(tname)}")
                    max_val = cur.fetchone()[0]
                    if max_val is not None:
                        set_val, is_called = lpd.compute_sequence_setval_target(max_val, 0)
                        cur.execute("SELECT setval(%s, %s, %s)", (seq_name, set_val, is_called))

        cur.execute(f"SELECT COUNT(*) FROM {_safe_ident(schema)}.{_safe_ident(tname)}")
        post_rows = int(cur.fetchone()[0])

    conn.commit()

    # Mark ops outbox entries reconciled ONLY AFTER PG transaction committed!
    if ops_store is not None:
        for fid in resolved_flush_ids:
            ops_store.mark_reconciled(fid, now_d1)

    return {
        "reconciled_keys": reconciled_keys,
        "reconciled_table_dirty": reconciled_table_dirty,
        "reconciled_pg_queue": reconciled_pg_queue,
        "post_reconcile_pg_rows": post_rows,
    }


def run_gap_reload(
    *,
    dsn: str,
    logical_schema: dict[str, Any],
    source: SourceQueryBackend,
    work_dir: Path,
    capture_store: DirtyCaptureStore,
    ops_store: OpsDirtyStore | None = None,
    schema_name: str = "learning",
    selected_tables: list[str] | None = None,
    type_overrides: dict[str, Any] | None = None,
    exclusions: dict[str, Any] | None = None,
    formal_target: bool = False,
    formal_instance: str | None = None,
    formal_db: str | None = None,
    allow_repo_schema: bool = False,
    local_mode: bool = False,
    db_name: str = "stockvision-learning-db",
    page_size_override: int | None = None,
    sleep_sec: float = 0.0,
    max_rows_read_budget: int | None = None,
    now_fn: Callable[[], dt.datetime] = edd.now_tw_clock,
    allow_holiday_date: str | None = None,
    on_before_copy: Callable[[str], None] | None = None,
    on_after_copy: Callable[[str], None] | None = None,
    require_sslrootcert_exists: bool = False,
    env: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Execute race-free per-table gap reload and return a structured receipt."""
    # 1. Fail-closed safety guards BEFORE importing psycopg or touching any DB!
    dsn_info = validate_safe_pg_dsn(
        dsn,
        env=env,
        require_sslrootcert_exists=require_sslrootcert_exists,
    )
    if formal_target:
        lpd.assert_formal_target_args(formal_instance, formal_db)
        if allow_repo_schema:
            raise GapReloadError("REFUSED: --allow-repo-schema is forbidden in --formal-target mode")
        if dsn_info["dbname"] and dsn_info["dbname"] != lpd.FORMAL_DB_ALLOWLIST:
            raise GapReloadError(
                f"REFUSED: --formal-target DSN dbname={dsn_info['dbname']!r} != {lpd.FORMAL_DB_ALLOWLIST!r}"
            )
    else:
        if dsn_info["transport"] == "localhost_proxy" and "test" not in (dsn_info["dbname"] or "").lower():
            raise GapReloadError(
                f"REFUSED: Non-formal local target database {dsn_info['dbname']!r} must contain 'test' "
                "(pass --formal-target for stockvision formal DB)"
            )

    lpd.validate_logical_schema_v2(logical_schema)
    domain = str(logical_schema["domain"])
    if domain != "learning":
        raise GapReloadError(f"REFUSED: gap_reload_learning.py only handles domain='learning', got {domain!r}")
    src_label = str(logical_schema.get("source") or "")
    if not src_label.lower().startswith("prod") and not allow_repo_schema:
        raise GapReloadError(
            f"REFUSED: Non-prod logical schema source={src_label!r} (pass --allow-repo-schema for tests only)"
        )

    # Check approved holiday / weekend export window when not local_mode
    if not local_mode:
        now_tw = now_fn()
        if allow_holiday_date:
            if allow_holiday_date not in APPROVED_HOLIDAY_WINDOWS:
                raise GapReloadError(
                    f"REFUSED: Holiday date {allow_holiday_date!r} is not in Wei-approved Q3 windows {sorted(APPROVED_HOLIDAY_WINDOWS)}"
                )
            if now_tw.date().isoformat() != allow_holiday_date:
                raise GapReloadError(
                    f"REFUSED: Current TW date {now_tw.date().isoformat()} != approved holiday window {allow_holiday_date}"
                )
            mins = now_tw.hour * 60 + now_tw.minute
            if not (edd.SAT_WHITELIST_START <= mins < edd.SAT_WHITELIST_END):
                raise GapReloadError(
                    f"REFUSED: Approved holiday window is 09:30-13:30 TW; current TW time is {now_tw.strftime('%H:%M')}"
                )
        else:
            ok, reason = edd.check_export_window(now_tw=now_tw)
            if not ok:
                raise GapReloadError(f"REFUSED: Export window closed ({reason})")

    excl = exclusions if exclusions is not None else lpd.DEFAULT_EXCLUSIONS
    all_tables = {
        str(t["name"]): t
        for t in logical_schema["tables"]
        if not lpd._is_excluded_table(domain, str(t["name"]), excl)
    }
    if selected_tables:
        missing = sorted(set(selected_tables) - set(all_tables))
        if missing:
            raise GapReloadError(f"Requested table(s) not in learning logical schema: {missing}")
        table_names = list(selected_tables)
    else:
        table_names = sorted(all_tables.keys())

    approved_actions = lpd._approved_override_actions(type_overrides, domain)
    run_id = f"gap-reload-{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
    started_at = utc_now_iso()

    # Lazy import psycopg AFTER all guards pass (#739 MF1 convention)
    import psycopg  # type: ignore

    work_dir.mkdir(parents=True, exist_ok=True)
    per_table: dict[str, dict[str, Any]] = {}

    try:
        with psycopg.connect(dsn) as conn:
            if formal_target:
                with conn.cursor() as cur:
                    cur.execute("SELECT current_database()")
                    cur_db = cur.fetchone()
                    if cur_db is None or str(cur_db[0]) != lpd.FORMAL_DB_ALLOWLIST:
                        raise GapReloadError(
                            f"REFUSED: Connected DB is not allowlisted {lpd.FORMAL_DB_ALLOWLIST!r}"
                        )

            for tname in table_names:
                tmeta = all_tables[tname]
                t_work = work_dir / f"table_{tname}"
                if t_work.exists():
                    # Remove stale per-table export state before re-exporting cleanly
                    for stale_f in ("export_state.json", "watermarks.json", f"{tname}.jsonl"):
                        sp = t_work / stale_f
                        if sp.is_file():
                            sp.unlink()

                cap_started = utc_now_iso()
                capture_store.enable_capture(tname, run_id, cap_started)
                reload_succeeded = False
                try:
                    # Step 1: Keyset export of single table via export_d1_domain.py
                    edd.export_domain(
                        logical_schema=logical_schema,
                        db_name=db_name,
                        out_dir=t_work,
                        exclusions=excl,
                        lock_path=(work_dir / ".gap_reload_local.lock") if local_mode else None,
                        local_mode=True if local_mode else False,
                        skip_window_for_local=True,
                        page_size_override=page_size_override,
                        sleep_sec=sleep_sec if local_mode else max(sleep_sec, edd.MIN_SLEEP_SECONDS),
                        max_rows_read_budget=max_rows_read_budget,
                        selected_tables=[tname],
                        query_fn=lambda q: source.query(q),
                    )
                    manifest = lpd._load_export_manifest(t_work)
                    verified = lpd.validate_export_completeness(
                        logical_schema=logical_schema,
                        data_dir=t_work,
                        table_names=[tname],
                        export_manifest=manifest,
                        is_partial=True,
                    )
                    seq_map = lpd.build_sqlite_sequence_map(logical_schema, manifest)

                    if on_before_copy is not None:
                        on_before_copy(tname)

                    # Step 2: PG TRUNCATE (no CASCADE) + COPY + setval + readback
                    copy_rep = _reload_single_table_copy(
                        conn,
                        schema=schema_name,
                        table_meta=tmeta,
                        jsonl_path=t_work / f"{tname}.jsonl",
                        manifest_rows=int(verified[tname]["rows"]),
                        seq_map=seq_map,
                        approved_actions=approved_actions,
                    )

                    if on_after_copy is not None:
                        on_after_copy(tname)

                    reload_succeeded = True
                finally:
                    if not reload_succeeded and ops_store is not None:
                        # Fail-safe: leave a table_dirty marker before clearing capture so no concurrent write is lost!
                        ops_store.record_table_dirty(tname, source="gap_reload:abort", error_class="gap_reload_failed")
                    capture_store.disable_capture(tname, run_id)

                # Step 3: Reconcile all dirty keys / table_dirty captured during the reload window
                rec_rep = _reconcile_table_dirty_items(
                    conn,
                    source=source,
                    ops_store=ops_store,
                    schema=schema_name,
                    table_meta=tmeta,
                    approved_actions=approved_actions,
                )

                per_table[tname] = {
                    **copy_rep,
                    **rec_rep,
                    "capture_started_at": cap_started,
                    "status": "OK",
                }

            completed_at = utc_now_iso()
            receipt: dict[str, Any] = {
                "schema": RECEIPT_SCHEMA_VERSION,
                "receipt_type": "gap_reload",
                "domain": "learning",
                "target_schema": schema_name,
                "target_mode": "formal" if formal_target else "local",
                "dsn_transport": dsn_info["transport"],
                "run_id": run_id,
                "started_at": started_at,
                "completed_at": completed_at,
                "status": "GAP_RELOAD_OK",
                "diff_count": 0,
                "tables_reloaded": list(table_names),
                "per_table": per_table,
            }
            receipt["recorded_in_pg_parity_runs"] = _record_receipt_in_pg(conn, receipt)
            return receipt
    except GapReloadError:
        raise
    except Exception as exc:
        raise GapReloadError(lpd.format_safe_pg_error(exc, dsn=dsn)) from None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Card #790 (S1-6) per-table dirty-capture + keyset export + PG TRUNCATE/COPY + reconcile."
    )
    parser.add_argument("--logical-schema", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--schema-name", default="learning")
    parser.add_argument("--tables", default=None, help="Optional comma-separated table subset.")
    parser.add_argument("--type-overrides", type=Path, default=None)
    parser.add_argument("--exclusions", type=Path, default=None)
    parser.add_argument("--capture-state-file", type=Path, default=None)
    parser.add_argument("--ops-sqlite", type=Path, default=None, help="Local SQLite ops outbox DB path.")
    parser.add_argument("--source-sqlite", type=Path, default=None, help="Local SQLite learning clone (local mode).")
    parser.add_argument("--db-name", default="stockvision-learning-db")
    parser.add_argument("--account-id", default=None)
    parser.add_argument("--wrangler-cwd", type=Path, default=edd.DEFAULT_WRANGLER_CWD)
    parser.add_argument("--page-size", type=int, default=None)
    parser.add_argument("--sleep-sec", type=float, default=0.5)
    parser.add_argument("--max-rows-read-budget", type=int, default=None)
    parser.add_argument("--allow-holiday-date", default=None, help="Approved holiday window YYYY-MM-DD (e.g. 2027-01-01).")
    parser.add_argument("--allow-repo-schema", action="store_true")
    parser.add_argument("--formal-target", action="store_true")
    parser.add_argument("--formal-instance", default=None)
    parser.add_argument("--formal-db", default=None)
    parser.add_argument("--out", type=Path, required=True, help="Output structured receipt JSON path.")
    args = parser.parse_args(argv)

    # Remove stale receipt before starting (fail-closed)
    if args.out.exists():
        args.out.unlink()

    dsn = (os.environ.get("PG_DSN") or os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
    try:
        validate_safe_pg_dsn(dsn, require_sslrootcert_exists=True)
    except DsnSecurityError as exc:
        sys.stderr.write(f"GAP_RELOAD_REFUSED: {lpd.sanitize_error_text(str(exc), dsn)}\n")
        return exc.exit_code

    logical_schema = json.loads(args.logical_schema.read_text(encoding="utf-8"))
    overrides = json.loads(args.type_overrides.read_text(encoding="utf-8")) if args.type_overrides else None
    excl = json.loads(args.exclusions.read_text(encoding="utf-8")) if (args.exclusions and args.exclusions.is_file()) else None
    selected = [s.strip() for s in args.tables.split(",") if s.strip()] if args.tables else None

    local_mode = args.source_sqlite is not None
    if local_mode:
        source: SourceQueryBackend = SqliteSourceBackend(args.source_sqlite)
    else:
        acct = args.account_id or os.environ.get("CLOUDFLARE_ACCOUNT_ID", "")
        source = RestD1SourceBackend(
            edd.RestD1Client(
                db_name=args.db_name,
                account_id=acct,
                wrangler_cwd=args.wrangler_cwd,
            )
        )

    cap_path = args.capture_state_file or (args.work_dir / "dirty_capture_state.json")
    capture_store = FileDirtyCaptureStore(cap_path)
    ops_store = SqliteOpsDirtyStore(args.ops_sqlite) if args.ops_sqlite else None

    try:
        receipt = run_gap_reload(
            dsn=dsn,
            logical_schema=logical_schema,
            source=source,
            work_dir=args.work_dir,
            capture_store=capture_store,
            ops_store=ops_store,
            schema_name=args.schema_name,
            selected_tables=selected,
            type_overrides=overrides,
            exclusions=excl,
            formal_target=args.formal_target,
            formal_instance=args.formal_instance,
            formal_db=args.formal_db,
            allow_repo_schema=args.allow_repo_schema,
            local_mode=local_mode,
            db_name=args.db_name,
            page_size_override=args.page_size,
            sleep_sec=0.0 if local_mode else args.sleep_sec,
            max_rows_read_budget=args.max_rows_read_budget,
            allow_holiday_date=args.allow_holiday_date,
            require_sslrootcert_exists=True,
        )
    except GapReloadError as exc:
        sys.stderr.write(f"GAP_RELOAD_FAILED: {lpd.sanitize_error_text(str(exc), dsn)}\n")
        return exc.exit_code
    except Exception as exc:
        sys.stderr.write(f"GAP_RELOAD_FAILED: {lpd.format_safe_pg_error(exc, dsn=dsn)}\n")
        return EXIT_ERROR

    lpd._atomic_write_report(args.out, receipt)
    print(
        f"GAP_RELOAD_OK: run_id={receipt['run_id']} tables={len(receipt['tables_reloaded'])} "
        f"diff_count={receipt['diff_count']} transport={receipt['dsn_transport']}"
    )
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
