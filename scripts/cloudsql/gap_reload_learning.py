#!/usr/bin/env python3
"""Card #790 (S1-6 r2): Per-Table / FK-Group Gap Reload for Cloud SQL Stage 1 (`learning`).

Implements SPEC §4.1-3, SECURITY_REVIEW S-C / S-F, and CR r1 F1 / F2 / F3 / F5 fixes:
  1. FK Connected-Component Planning (F3, ZERO `TRUNCATE ... CASCADE`):
     - Queries PG `pg_constraint` (`contype = 'f'`) to group FK-connected tables
       (parent + all children) into weakly connected components sorted topologically
       parent-before-child.
     - Standalone tables reload individually; FK groups reload atomically in a single
       PG transaction via explicit `TRUNCATE TABLE t1, t2, ... RESTART IDENTITY`
       (never `CASCADE`) followed by parent-before-child `COPY`.
     - If `--tables` omits required FK dependents/parents, fails closed listing the
       missing tables (unless `--include-fk-dependents` is passed to auto-expand).
  2. Real PG Trigger-Based Dirty Capture + Ops D1 Outbox Reader (F1, F2):
     - Before keyset export begins for a group, installs PG `AFTER INSERT OR UPDATE
       OR DELETE FOR EACH ROW` capture triggers (`sv_gc_<hash>`) on every table in
       the group (`SET search_path = <schema>, sv_mirror, pg_temp`, `SECURITY INVOKER`).
     - Any concurrent mirror write (including live S1-3 `apply_flush` running as
       `sv_controller`) automatically records the affected PK (both OLD and NEW on
       PK updates) into `sv_mirror.reconcile_queue_v1` inside its own transaction.
     - Capture triggers are dropped atomically INSIDE the `ACCESS EXCLUSIVE` lock
       transaction immediately before `TRUNCATE` + `COPY` + `COMMIT`, eliminating
       any race window between capture and COPY.
     - Concurrent writes blocked by `lock_timeout` or spilled into ops D1
       `pg_mirror_outbox_v1` (`payload`, `key_dirty`, `table_dirty`) are read via
       `CloudflareRestOpsDirtyStore` (live) or `SqliteOpsDirtyStore` (local).
     - Active `inflight` markers (age < `--inflight-timeout-sec`, default 3600 s) are
       NEVER marked reconciled (F2).
     - Pre-capture outbox entries (`created_at < capture_started_at`) are superseded
       by the fresh export + COPY and marked `reconciled` without redundant D1 scans (F2, F5).
  3. B6-Protected Reconcile & Real Post-Reload L0 Verification (F1, F5):
     - PK lookups run an EXPLAIN QUERY PLAN gate refusing full-table `SCAN` (exit 4).
     - Any post-capture full-table reconcile enforces EXPLAIN persistence, `sleep_sec`
       pacing, `max_rows_read_budget` 2x circuit breaker, and 0-retry stop on D1 7429.
     - Upserts run parent-before-child and deletes run child-before-parent to preserve FKs.
     - Computes REAL post-reload L0 `diff_count` (exact reconciled-key cell comparison,
       EXPLAIN-gated D1 vs PG PK/rowid MIN/MAX parity, and count verification). Never
       hardcodes `diff_count = 0`; exits non-zero with `GAP_RELOAD_DIFF` on any mismatch.
  4. Full Coverage Receipt for `pg_mirror_activate.py enable` (F4a):
     - Emits sorted `tables_reloaded` and `tables_sha256` into both `--out` JSON and
       PG `sv_mirror.parity_runs_v1.metrics_json`.

DSN Security Gate (SECURITY_REVIEW S-C / W-2 / Card #790):
  - Accepts ONLY:
      (a) Localhost Auth Proxy / local PG (`localhost`, `127.0.0.1`, `::1`, or unix socket `/...`)
      (b) Remote host with explicit `sslmode=verify-ca` (or `verify-full`) AND non-empty `sslrootcert`
  - Refuses (fail-closed, exit 2):
      - Remote hosts with `sslmode=require`, `prefer`, `allow`, `disable`, or omitted `sslmode`
      - Remote hosts with `sslmode=verify-ca` but missing/empty `sslrootcert`
      - Multi-host DSNs or `hostaddr` pointing remotely without `verify-ca` + `sslrootcert`
      - Any `service=` parameter or ambient `PGHOSTADDR`/`PGSERVICE`/`PGSERVICEFILE` env vars

Runbook Summary (M1-c, Q3 window 2027-01-01 09:30-13:30 TW or Saturday 09:30-13:30 TW):
  1. Start local `cloud-sql-proxy` on 127.0.0.1:<port> using M1-c gcloud identity (W-2: no /32).
  2. Export `PG_DSN` (localhost proxy, admin owner role; `sv_controller` has NO TRUNCATE)
     and `CF_ACCOUNT_ID`, `CF_D1_OPS_DB_ID`, `CF_API_TOKEN` (never pass secrets in argv).
  3. Run `gap_reload_learning.py --formal-target --formal-instance stockvision-pg-formal
     --formal-db stockvision --logical-schema <prod_learning.json>
     --work-dir /Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/gap_reload_<date>
     --max-rows-read-budget <budget> --allow-holiday-date 2027-01-01
     --out /Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/gap_reload_receipt.json`
  4. Confirm `GAP_RELOAD_OK` with `diff_count=0`, then pass `--receipt` + `--logical-schema`
     to `pg_mirror_activate.py enable`.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict, deque
import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shlex
import sqlite3
import sys
import time
from typing import Any, Callable, Iterable, Protocol
import urllib.error
import urllib.parse
import urllib.request
import uuid

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import export_d1_domain as edd  # noqa: E402
import load_pg_domain as lpd  # noqa: E402

RECEIPT_SCHEMA_VERSION = "stockvision-pg-mirror-receipt-v1"
# Aligned with S1-3 (PR #747): PostgreSQL reserves `pg_*` schema prefixes (SQLSTATE 42939).
MIRROR_SCHEMA = "sv_mirror"
APPROVED_HOLIDAY_WINDOWS: frozenset[str] = frozenset({"2027-01-01"})
DEFAULT_INFLIGHT_TIMEOUT_SEC = 3600
SMALL_TABLE_L0_COUNT_THRESHOLD = 20_000

_ALLOWED_LOCAL_HOSTS = frozenset({"", "localhost", "127.0.0.1", "::1"})
_ALLOWED_REMOTE_SSLMODES = frozenset({"verify-ca", "verify-full"})
_FORBIDDEN_LIBPQ_ENV = ("PGSERVICE", "PGSERVICEFILE", "PGHOSTADDR")

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_REFUSED = 2
EXIT_EXPLAIN_FAILED = 4
EXIT_ROWS_READ_BUDGET = 6


class GapReloadError(RuntimeError):
    """Fail-closed error during gap reload validation, export, COPY, reconcile, or L0 verify."""

    exit_code: int = EXIT_ERROR


class DsnSecurityError(GapReloadError):
    """Fail-closed DSN security gate rejection (SECURITY_REVIEW S-C)."""

    exit_code: int = EXIT_REFUSED


class D1OverloadError(GapReloadError):
    """Fail-closed immediate stop on D1 7429 / 5xx overload (0 retries)."""

    exit_code: int = EXIT_REFUSED


class ExplainGateError(GapReloadError):
    """Fail-closed EXPLAIN gate failure (SCAN on PK lookup or keyset)."""

    exit_code: int = EXIT_EXPLAIN_FAILED


class RowsReadBudgetError(GapReloadError):
    """Fail-closed B6 rows_read budget circuit breaker."""

    exit_code: int = EXIT_ROWS_READ_BUDGET


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def utc_now_iso(now_fn: Callable[[], dt.datetime] = utc_now) -> str:
    return now_fn().astimezone(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def utc_now_d1(now_fn: Callable[[], dt.datetime] = utc_now) -> str:
    return now_fn().astimezone(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def compute_tables_sha256(tables: Iterable[str]) -> str:
    canonical = json.dumps(sorted(set(str(t) for t in tables)), separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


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
    """Enforce S-C / Card #790 DSN security gate (fail-closed)."""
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
# F1: Real PG Trigger-Based Dirty Capture (Zero Local JSON File!)
# ---------------------------------------------------------------------------
def _capture_names_for_table(schema: str, table: str) -> tuple[str, str]:
    """Return deterministic <= 32-char PG trigger and function names (safe under 63-byte NAMEDATALEN)."""
    digest = hashlib.sha256(f"{schema}.{table}".encode("utf-8")).hexdigest()[:16]
    return f"sv_gc_trg_{digest}", f"sv_gc_fn_{digest}"


def _table_key_columns(table_meta: dict[str, Any]) -> tuple[list[str], bool]:
    """Return (key_columns, uses_legacy_rowid) for a logical schema table."""
    pks = lpd._pk_columns_of(table_meta)
    if pks:
        return pks, False
    if lpd.table_needs_legacy_rowid(table_meta):
        return ["legacy_rowid"], True
    raise GapReloadError(f"Table {table_meta.get('name')!r} has neither PK columns nor legacy_rowid")


class PgTriggerDirtyCapture:
    """Real PG-native dirty-capture store (F1).

    Installs an `AFTER INSERT OR UPDATE OR DELETE FOR EACH ROW` trigger on each target
    table in `learning` that writes affected PKs directly into `sv_mirror.reconcile_queue_v1`.
    Any concurrent mirror write (including live S1-3 `apply_flush` running as `sv_controller`)
    automatically triggers capture inside its own transaction — zero separate capture daemon,
    zero local JSON file, and zero race window when dropped inside the `ACCESS EXCLUSIVE`
    TRUNCATE+COPY transaction.
    """

    def __init__(self, conn: Any, *, schema: str, table_metas: dict[str, dict[str, Any]]) -> None:
        self.conn = conn
        self.schema = schema
        self.table_metas = table_metas

    def _assert_reconcile_queue_exists(self, cur: Any) -> None:
        cur.execute(
            """
            SELECT 1
              FROM information_schema.tables
             WHERE table_schema = %s AND table_name = 'reconcile_queue_v1'
            """,
            (MIRROR_SCHEMA,),
        )
        if cur.fetchone() is None:
            raise GapReloadError(
                f"REFUSED: {MIRROR_SCHEMA}.reconcile_queue_v1 does not exist; apply S1-3 pg_mirror_schema.sql first"
            )

    def enable_capture(self, tables: Iterable[str]) -> None:
        m_schema = _safe_ident(MIRROR_SCHEMA)
        q_schema = _safe_ident(self.schema)
        with self.conn.cursor() as cur:
            self._assert_reconcile_queue_exists(cur)
            for tname in tables:
                tmeta = self.table_metas[tname]
                key_cols, _ = _table_key_columns(tmeta)
                trg_name, fn_name = _capture_names_for_table(self.schema, tname)
                q_tbl = _safe_ident(tname)
                q_trg = _safe_ident(trg_name)
                q_fn = _safe_ident(fn_name)
                t_lit = tname.replace("'", "''")

                new_pairs = ", ".join(f"'{kc}', NEW.{_safe_ident(kc)}" for kc in key_cols)
                old_pairs = ", ".join(f"'{kc}', OLD.{_safe_ident(kc)}" for kc in key_cols)

                fn_sql = f"""
                CREATE OR REPLACE FUNCTION {q_schema}.{q_fn}()
                RETURNS TRIGGER
                LANGUAGE plpgsql
                SET search_path = {q_schema}, {m_schema}, pg_temp
                AS $$
                DECLARE
                  v_ts TEXT := to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS');
                  v_new_key TEXT;
                  v_old_key TEXT;
                BEGIN
                  IF TG_OP = 'INSERT' THEN
                    v_new_key := jsonb_build_object({new_pairs})::text;
                    INSERT INTO {m_schema}.reconcile_queue_v1
                      (table_name, key_json, reason, enqueued_at, state)
                    VALUES ('{t_lit}', v_new_key, 'dirty_capture', v_ts, 'pending');
                    RETURN NEW;
                  ELSIF TG_OP = 'DELETE' THEN
                    v_old_key := jsonb_build_object({old_pairs})::text;
                    INSERT INTO {m_schema}.reconcile_queue_v1
                      (table_name, key_json, reason, enqueued_at, state)
                    VALUES ('{t_lit}', v_old_key, 'dirty_capture', v_ts, 'pending');
                    RETURN OLD;
                  ELSE
                    v_new_key := jsonb_build_object({new_pairs})::text;
                    v_old_key := jsonb_build_object({old_pairs})::text;
                    INSERT INTO {m_schema}.reconcile_queue_v1
                      (table_name, key_json, reason, enqueued_at, state)
                    VALUES ('{t_lit}', v_new_key, 'dirty_capture', v_ts, 'pending');
                    IF v_old_key IS DISTINCT FROM v_new_key THEN
                      INSERT INTO {m_schema}.reconcile_queue_v1
                        (table_name, key_json, reason, enqueued_at, state)
                      VALUES ('{t_lit}', v_old_key, 'dirty_capture', v_ts, 'pending');
                    END IF;
                    RETURN NEW;
                  END IF;
                END;
                $$;
                """
                cur.execute(fn_sql)
                cur.execute(f"DROP TRIGGER IF EXISTS {q_trg} ON {q_schema}.{q_tbl}")
                cur.execute(
                    f"CREATE TRIGGER {q_trg} "
                    f"AFTER INSERT OR UPDATE OR DELETE ON {q_schema}.{q_tbl} "
                    f"FOR EACH ROW EXECUTE FUNCTION {q_schema}.{q_fn}()"
                )
        self.conn.commit()

    def drop_capture_in_tx(self, cur: Any, tables: Iterable[str]) -> None:
        """Drop capture triggers & functions inside an already-open transaction (holds ACCESS EXCLUSIVE)."""
        q_schema = _safe_ident(self.schema)
        for tname in tables:
            trg_name, fn_name = _capture_names_for_table(self.schema, tname)
            cur.execute(f"DROP TRIGGER IF EXISTS {_safe_ident(trg_name)} ON {q_schema}.{_safe_ident(tname)}")
            cur.execute(f"DROP FUNCTION IF EXISTS {q_schema}.{_safe_ident(fn_name)}()")

    def disable_capture(self, tables: Iterable[str]) -> None:
        """Idempotently drop capture triggers & functions and commit (error cleanup path)."""
        with self.conn.cursor() as cur:
            self.drop_capture_in_tx(cur, tables)
        self.conn.commit()

    def is_capturing(self, table: str) -> bool:
        trg_name, _ = _capture_names_for_table(self.schema, table)
        with self.conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                  FROM pg_trigger tg
                  JOIN pg_class c ON c.oid = tg.tgrelid
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = %s AND c.relname = %s AND tg.tgname = %s AND NOT tg.tgisinternal
                """,
                (self.schema, table, trg_name),
            )
            return cur.fetchone() is not None


# ---------------------------------------------------------------------------
# Source Query Backends & F2 Ops D1 Outbox Backends (SQLite + Cloudflare REST)
# ---------------------------------------------------------------------------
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
        secrets = tuple(x for x in (self.client._token, self.client._env_token, self.client.account_id, self.client.database_id) if x)
        try:
            with self.client._opener(req, timeout=self.client.timeout_sec) as resp:
                text = resp.read(edd.REST_MAX_RESPONSE_BYTES).decode("utf-8")
        except urllib.error.HTTPError as exc:
            detail = edd.sanitize_log_text(exc.read(4096).decode("utf-8", "replace"), secrets)
            if exc.code >= 500 or exc.code == 429 or edd.is_overload_error(detail):
                raise D1OverloadError(f"D1 REST HTTP {exc.code} overload/5xx (0 retries)") from None
            raise GapReloadError(f"D1 REST HTTP {exc.code}") from None
        except Exception as exc:
            raise D1OverloadError(f"D1 REST transport error ({type(exc).__name__}, 0 retries)") from None
        envelope = json.loads(text)
        if not isinstance(envelope, dict) or envelope.get("success") is False or envelope.get("errors"):
            err_clean = edd.sanitize_log_text(str(envelope.get("errors") or ""), secrets)
            if edd.is_overload_error(err_clean):
                raise D1OverloadError("D1 REST overload error (0 retries)")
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
                CREATE TABLE IF NOT EXISTS pg_mirror_outbox_parts_v1 (
                  flush_id TEXT NOT NULL,
                  part_no INTEGER NOT NULL,
                  payload_text TEXT NOT NULL,
                  PRIMARY KEY (flush_id, part_no)
                );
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
                   AND kind IN ('payload', 'key_dirty', 'table_dirty')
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


class CloudflareRestOpsDirtyStore:
    """F2: Production Cloudflare ops D1 REST `OpsDirtyStore` (parameterized, 0 retries, 7429 immediate stop)."""

    def __init__(
        self,
        *,
        account_id: str,
        database_id: str,
        api_token: str,
        opener: Callable[..., Any] | None = None,
        timeout_sec: int = 30,
    ) -> None:
        if not (account_id and database_id and api_token):
            raise GapReloadError(
                "REFUSED: CF_ACCOUNT_ID, CF_D1_OPS_DB_ID, and CF_API_TOKEN are required for production ops D1 outbox"
            )
        self._account_id = account_id
        self._database_id = database_id
        self._api_token = api_token
        self._opener = opener or urllib.request.urlopen
        self._timeout = timeout_sec

    def _query(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        url = (
            f"https://api.cloudflare.com/client/v4/accounts/{self._account_id}"
            f"/d1/database/{self._database_id}/query"
        )
        payload: dict[str, Any] = {"sql": sql}
        if params is not None:
            payload["params"] = params
        req = urllib.request.Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            method="POST",
            headers={
                "Authorization": "Bearer " + self._api_token,
                "Content-Type": "application/json",
            },
        )
        secrets = (self._api_token, self._account_id, self._database_id)
        try:
            with self._opener(req, timeout=self._timeout) as resp:
                raw = resp.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            try:
                detail = edd.sanitize_log_text(exc.read(4096).decode("utf-8", "replace"), secrets)
            except Exception:
                detail = ""
            if exc.code >= 500 or exc.code == 429 or edd.is_overload_error(detail):
                raise D1OverloadError(f"Ops D1 REST HTTP {exc.code} overload/5xx (0 retries)") from None
            raise GapReloadError(f"Ops D1 REST HTTP {exc.code}") from None
        except Exception as exc:
            raise D1OverloadError(f"Ops D1 REST transport error ({type(exc).__name__}, 0 retries)") from None

        try:
            data = json.loads(raw)
        except Exception:
            raise D1OverloadError("Ops D1 REST returned invalid JSON (0 retries)") from None
        if not isinstance(data, dict):
            raise GapReloadError("Ops D1 REST returned non-object envelope")
        if data.get("success") is False or data.get("errors"):
            err_clean = edd.sanitize_log_text(str(data.get("errors") or ""), secrets)
            if edd.is_overload_error(err_clean):
                raise D1OverloadError("Ops D1 REST overload/7429 error (0 retries)")
            raise GapReloadError("Ops D1 REST query failed")
        result_list = data.get("result") or []
        if not result_list or not isinstance(result_list[0], dict):
            return []
        if result_list[0].get("success") is False:
            raise GapReloadError("Ops D1 REST statement success=false")
        return list(result_list[0].get("results") or [])

    def list_pending_dirty(self, table: str) -> list[dict[str, Any]]:
        rows = self._query(
            """
            SELECT flush_id, domain, source, kind, tables_json, keys_json, error_class, state, created_at
              FROM pg_mirror_outbox_v1
             WHERE domain = 'learning'
               AND state = 'pending'
               AND kind IN ('payload', 'key_dirty', 'table_dirty')
             ORDER BY created_at ASC, flush_id ASC
            """
        )
        matched: list[dict[str, Any]] = []
        for rec in rows:
            try:
                tables = json.loads(rec.get("tables_json") or "[]")
            except Exception:
                tables = []
            if table in tables:
                matched.append(rec)
        return matched

    def mark_reconciled(self, flush_id: str, resolved_at: str) -> None:
        self._query(
            """
            UPDATE pg_mirror_outbox_v1
               SET state = 'reconciled', resolved_at = ?
             WHERE flush_id = ? AND state = 'pending'
            """,
            [resolved_at, flush_id],
        )

    def record_table_dirty(self, table: str, *, source: str, error_class: str) -> str:
        fid = f"gap-dirty-{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:8]}"
        self._query(
            """
            INSERT OR IGNORE INTO pg_mirror_outbox_v1
              (flush_id, domain, source, kind, tables_json, keys_json, entry_count,
               payload_parts, payload_mac, error_class, state, attempts, created_at)
            VALUES (?, 'learning', ?, 'table_dirty', ?, NULL, 1, 0, NULL, ?, 'pending', 0, ?)
            """,
            [fid, source, json.dumps([table]), error_class, utc_now_d1()],
        )
        return fid


# ---------------------------------------------------------------------------
# F3: FK Connected-Component Grouping & Parent-Before-Child Topological Sort
# ---------------------------------------------------------------------------
def _query_schema_fk_edges(cur: Any, schema: str) -> list[tuple[str, str]]:
    """Return sorted distinct non-self (child, parent) FK edges within `schema`."""
    cur.execute(
        """
        SELECT DISTINCT c_child.relname AS child_tbl, c_parent.relname AS parent_tbl
          FROM pg_constraint con
          JOIN pg_class c_child ON c_child.oid = con.conrelid
          JOIN pg_namespace n_child ON n_child.oid = c_child.relnamespace
          JOIN pg_class c_parent ON c_parent.oid = con.confrelid
          JOIN pg_namespace n_parent ON n_parent.oid = c_parent.relnamespace
         WHERE con.contype = 'f'
           AND n_child.nspname = %s
           AND n_parent.nspname = %s
           AND c_child.relname <> c_parent.relname
         ORDER BY child_tbl, parent_tbl
        """,
        (schema, schema),
    )
    return [(str(r[0]), str(r[1])) for r in cur.fetchall()]


def plan_fk_reload_groups(
    *,
    requested_tables: list[str],
    all_schema_tables: set[str],
    fk_edges: list[tuple[str, str]],
    include_fk_dependents: bool = False,
) -> list[list[str]]:
    """F3: Partition target tables into FK connected components sorted parent-before-child.

    - Standalone tables form single-table groups.
    - Tables linked by FKs form a single group truncated together (explicit table list,
      NEVER `CASCADE`) and COPY'd in parent-before-child topological order.
    - If `requested_tables` omits any FK child (or parent) of a requested table:
      - `include_fk_dependents=True`: expands to the full connected component.
      - `include_fk_dependents=False`: fails closed listing the missing tables.
    """
    undirected: dict[str, set[str]] = defaultdict(set)
    parents_of: dict[str, set[str]] = defaultdict(set)
    children_of: dict[str, set[str]] = defaultdict(set)

    for child, parent in fk_edges:
        if child == parent:
            continue
        undirected[child].add(parent)
        undirected[parent].add(child)
        parents_of[child].add(parent)
        children_of[parent].add(child)

    req_set = set(requested_tables)
    visited: set[str] = set()
    components: list[set[str]] = []

    for tbl in sorted(req_set):
        if tbl in visited:
            continue
        comp: set[str] = set()
        q: deque[str] = deque([tbl])
        while q:
            cur_t = q.popleft()
            if cur_t in comp:
                continue
            comp.add(cur_t)
            for nb in sorted(undirected.get(cur_t, ())):
                if nb not in comp:
                    q.append(nb)
        missing_in_req = sorted(comp - req_set)
        if missing_in_req:
            if not include_fk_dependents:
                raise GapReloadError(
                    f"REFUSED: --tables subset omits FK-connected table(s) {missing_in_req} "
                    f"for group {sorted(comp & req_set)} (TRUNCATE ... CASCADE is forbidden; "
                    f"include those tables or pass --include-fk-dependents)"
                )
            not_in_logical = sorted(set(missing_in_req) - all_schema_tables)
            if not_in_logical:
                raise GapReloadError(
                    f"REFUSED: FK-connected table(s) {not_in_logical} missing from logical schema"
                )
        visited.update(comp)
        components.append(comp)

    groups: list[list[str]] = []
    for comp in sorted(components, key=lambda c: sorted(c)[0]):
        # Kahn's topological sort: parent BEFORE child
        in_deg: dict[str, int] = {t: 0 for t in comp}
        adj: dict[str, list[str]] = {t: [] for t in comp}
        for t in comp:
            for par in sorted(parents_of.get(t, set()) & comp):
                adj[par].append(t)
                in_deg[t] += 1
        ready = sorted(t for t, d in in_deg.items() if d == 0)
        ordered: list[str] = []
        while ready:
            node = ready.pop(0)
            ordered.append(node)
            for ch in sorted(adj[node]):
                in_deg[ch] -= 1
                if in_deg[ch] == 0:
                    ready.append(ch)
                    ready.sort()
        if len(ordered) != len(comp):
            cycle_nodes = sorted(comp - set(ordered))
            raise GapReloadError(f"REFUSED: Cyclic FK dependency detected among tables {cycle_nodes}")
        groups.append(ordered)
    return groups


# ---------------------------------------------------------------------------
# EXPLAIN Gate + Authoritative D1 -> PG Row Reconcile + B6 Guard + L0 Verify
# ---------------------------------------------------------------------------
def _verify_pk_lookup_explain(source: SourceQueryBackend, sql: str, params: tuple[Any, ...], table: str) -> list[str]:
    """B2 / SPEC §4.2: Verify PK lookup uses SEARCH (refuse full-table SCAN with exit 4)."""
    _, ex_rows, _ = source.query("EXPLAIN QUERY PLAN " + sql, params)
    details = [str(r.get("detail") or r.get("DETAIL") or "") for r in ex_rows]
    if not details:
        raise ExplainGateError(f"EXPLAIN QUERY PLAN returned empty plan for PK lookup on {table}")
    for d in details:
        up = d.upper().strip()
        if up == "SCAN CONSTANT ROW":
            continue
        if "SCAN" in up and "SEARCH" not in up:
            raise ExplainGateError(f"EXPLAIN gate rejected full-table SCAN on {table}: {d}")
    return details


def _select_projection_for_table(table_meta: dict[str, Any], *, include_rowid: bool) -> str:
    cols_proj = edd.build_explicit_select_columns(table_meta)
    if include_rowid:
        return f'rowid AS "__d1_rowid", {cols_proj}'
    return cols_proj


def _coerce_d1_row_for_pg(
    *,
    table_name: str,
    table_meta: dict[str, Any],
    pg_cols: dict[str, str],
    pg_not_null: dict[str, bool],
    d1_row: dict[str, Any],
    approved_actions: dict[tuple[str, str], set[str]],
) -> tuple[list[str], list[Any]]:
    logical_cols = [str(c["name"]) for c in (table_meta.get("columns") or [])]
    all_cols = list(logical_cols)
    if lpd.table_needs_legacy_rowid(table_meta) and "legacy_rowid" not in all_cols:
        all_cols.append("legacy_rowid")
    rejects: Counter[tuple[str, str, str]] = Counter()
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
            raise GapReloadError(f"Cell coercion failed during reconcile on {table_name}: {dict(rejects)}")
        vals.append(conv)
    return all_cols, vals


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
    key_cols, _ = _table_key_columns(table_meta)
    rejects: Counter[tuple[str, str, str]] = Counter()

    if d1_row is None:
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

    all_cols, vals = _coerce_d1_row_for_pg(
        table_name=table_name,
        table_meta=table_meta,
        pg_cols=pg_cols,
        pg_not_null=pg_not_null,
        d1_row=d1_row,
        approved_actions=approved_actions,
    )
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
    explain_dir: Path | None = None,
    page_size: int | None = None,
    sleep_sec: float = 0.0,
    max_rows_read_budget: int | None = None,
    local_mode: bool = False,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, int]:
    """F5: B6-protected full-table reconcile against authoritative D1 (EXPLAIN + pacing + rows_read cap)."""
    tname = str(table_meta["name"])
    eff_page_size = page_size if page_size is not None else edd.default_page_size_for_table(table_meta)
    edd.validate_page_size(table_meta, eff_page_size)
    eff_sleep = sleep_sec if local_mode else max(sleep_sec, edd.MIN_SLEEP_SECONDS)

    # Mandatory EXPLAIN verification (keyset + first page) before paging (B2 / F5)
    ex_sql = edd.build_explain_sql(table_meta, eff_page_size)
    _, ex_rows, ex_rr = source.query(ex_sql)
    try:
        ex_details = edd.verify_explain_plan(table_meta, ex_rows)
    except edd.ExplainGateError as exc:
        raise ExplainGateError(str(exc)) from None
    fp_sql = edd.build_first_page_explain_sql(table_meta, eff_page_size)
    _, fp_rows, fp_rr = source.query(fp_sql)
    try:
        fp_details = edd.verify_explain_plan(table_meta, fp_rows, allow_bounded_first_page_scan=True)
    except edd.ExplainGateError as exc:
        raise ExplainGateError(str(exc)) from None
    if explain_dir is not None:
        explain_dir.mkdir(parents=True, exist_ok=True)
        edd._atomic_write_json(
            explain_dir / f"{tname}.reconcile.explain.json",
            {"table": tname, "keyset_explain": ex_details, "first_page_explain": fp_details},
        )

    rows_read_total = ex_rr + fp_rr
    key_cols, uses_legacy_rowid = _table_key_columns(table_meta)
    pk_cols = [str(c["name"]) for c in edd.pk_columns_of(table_meta)]

    d1_keys_seen: set[tuple[Any, ...]] = set()
    upserted = 0
    pages = 0
    last_rowid: int | None = None
    last_pk: list[Any] | None = None

    while True:
        if pages > 0 and eff_sleep > 0:
            sleep_fn(eff_sleep)
        page_sql = edd.build_keyset_sql(
            table_meta,
            last_rowid=last_rowid,
            last_pk=last_pk,
            limit=eff_page_size,
        )
        _, rows, page_rr = source.query(page_sql)
        pages += 1
        rows_read_total += page_rr
        if max_rows_read_budget is not None and rows_read_total > (2 * max_rows_read_budget):
            raise RowsReadBudgetError(
                f"B6 circuit breaker: reconcile rows_read={rows_read_total} exceeded 2x budget ({2 * max_rows_read_budget}) on {tname}"
            )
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
        if len(rows) < eff_page_size:
            break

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
    return {"upserted": upserted, "deleted": deleted, "rows_read": rows_read_total, "pages": pages}


# ---------------------------------------------------------------------------
# F3: Single-Transaction FK-Group TRUNCATE (no CASCADE) + Parent->Child COPY
# ---------------------------------------------------------------------------
def _reload_fk_group_copy(
    conn: Any,
    *,
    schema: str,
    group_tables: list[str],
    all_tables: dict[str, dict[str, Any]],
    table_work_dirs: dict[str, Path],
    manifest_rows_by_table: dict[str, int],
    seq_map: dict[str, int],
    approved_actions: dict[tuple[str, str], set[str]],
    capture: PgTriggerDirtyCapture | None,
) -> dict[str, dict[str, Any]]:
    """Atomically LOCK -> drop capture triggers -> TRUNCATE (explicit list, NO CASCADE) -> COPY parent->child -> readback."""
    q_schema = _safe_ident(schema)
    group_set = set(group_tables)
    copy_reports: dict[str, dict[str, Any]] = {}

    with conn.cursor() as cur:
        # Verify NO external table outside `group_tables` has an incoming FK to any table in `group_tables`!
        cur.execute(
            """
            SELECT con.conname, c_child.relname, c_parent.relname
              FROM pg_constraint con
              JOIN pg_class c_child ON c_child.oid = con.conrelid
              JOIN pg_namespace n_child ON n_child.oid = c_child.relnamespace
              JOIN pg_class c_parent ON c_parent.oid = con.confrelid
              JOIN pg_namespace n_parent ON n_parent.oid = c_parent.relnamespace
             WHERE con.contype = 'f'
               AND n_parent.nspname = %s
               AND c_parent.relname = ANY(%s)
               AND NOT (n_child.nspname = %s AND c_child.relname = ANY(%s))
            """,
            (schema, group_tables, schema, group_tables),
        )
        ext_fks = cur.fetchall()
        if ext_fks:
            raise GapReloadError(
                f"REFUSED: External incoming FK dependents outside group {group_tables}: "
                f"{[f'{r[1]}->{r[2]}({r[0]})' for r in ext_fks[:5]]} (TRUNCATE ... CASCADE is forbidden)"
            )

        # 1. Acquire ACCESS EXCLUSIVE locks in deterministic sorted order (deadlock-free + serializes against apply_flush!)
        lock_list = ", ".join(f"{q_schema}.{_safe_ident(t)}" for t in sorted(group_tables))
        cur.execute(f"LOCK TABLE {lock_list} IN ACCESS EXCLUSIVE MODE")

        # 2. Drop capture triggers INSIDE the exclusive lock (eliminates capture->COPY race window!)
        if capture is not None:
            capture.drop_capture_in_tx(cur, group_tables)

        # 3. Validate columns & disable remaining USER triggers on tables that have them
        tables_with_triggers: list[str] = []
        pg_meta_by_table: dict[str, tuple[dict[str, str], dict[str, bool]]] = {}
        for tname in group_tables:
            tmeta = all_tables[tname]
            logical_cols = [str(c["name"]) for c in (tmeta.get("columns") or [])]
            needs_legacy = lpd.table_needs_legacy_rowid(tmeta)
            pg_cols, pg_not_null = lpd._get_pg_table_columns(cur, schema, tname)
            if not pg_cols:
                raise GapReloadError(f"Target PG table {schema}.{tname} does not exist")
            if needs_legacy and "legacy_rowid" not in pg_cols:
                raise GapReloadError(f"Target PG table {schema}.{tname} missing legacy_rowid column")
            missing_pg_cols = [c for c in logical_cols if c not in pg_cols]
            if missing_pg_cols:
                raise GapReloadError(f"Target PG table {schema}.{tname} missing columns: {missing_pg_cols}")
            pg_meta_by_table[tname] = (pg_cols, pg_not_null)

            cur.execute(
                """
                SELECT 1
                  FROM pg_trigger tg
                  JOIN pg_class c ON c.oid = tg.tgrelid
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = %s AND c.relname = %s AND NOT tg.tgisinternal
                 LIMIT 1
                """,
                (schema, tname),
            )
            if cur.fetchone() is not None:
                tables_with_triggers.append(tname)
                cur.execute(f"ALTER TABLE {q_schema}.{_safe_ident(tname)} DISABLE TRIGGER USER")

        # 4. F3/F5: Explicit multi-table TRUNCATE (ZERO CASCADE!)
        trunc_list = ", ".join(f"{q_schema}.{_safe_ident(t)}" for t in group_tables)
        cur.execute(f"TRUNCATE TABLE {trunc_list} RESTART IDENTITY")

        # 5. COPY in strict parent-before-child topological order
        for tname in group_tables:
            tmeta = all_tables[tname]
            pg_cols, pg_not_null = pg_meta_by_table[tname]
            logical_cols = [str(c["name"]) for c in (tmeta.get("columns") or [])]
            needs_legacy = lpd.table_needs_legacy_rowid(tmeta)
            copy_cols = list(logical_cols)
            if needs_legacy and "legacy_rowid" not in copy_cols:
                copy_cols.append("legacy_rowid")
            expected_jsonl_keys = set(logical_cols)
            rejects: Counter[tuple[str, str, str]] = Counter()
            jsonl_path = table_work_dirs[tname] / f"{tname}.jsonl"
            manifest_rows = manifest_rows_by_table[tname]

            numeric_sums_expected: dict[str, float] = {
                c: 0.0 for c in copy_cols if pg_cols[c] in ("BIGINT", "DOUBLE PRECISION")
            }
            numeric_counts_expected: dict[str, int] = {c: 0 for c in numeric_sums_expected}
            row_count = 0

            cols_sql = ", ".join(_safe_ident(c) for c in copy_cols)
            copy_sql = f"COPY {q_schema}.{_safe_ident(tname)} ({cols_sql}) FROM STDIN"
            with cur.copy(copy_sql) as cp:
                with jsonl_path.open("r", encoding="utf-8") as fh:
                    for line_idx, line in enumerate(fh, 1):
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

            if row_count != manifest_rows:
                raise GapReloadError(
                    f"Export manifest vs JSONL row mismatch on {tname}: manifest={manifest_rows} jsonl={row_count}"
                )

            # Sequence floor setval (A10 / G5)
            cand_cols: list[str] = []
            if tmeta.get("rowid_alias") and str(tmeta["rowid_alias"]) in pg_cols:
                cand_cols.append(str(tmeta["rowid_alias"]))
            if needs_legacy:
                cand_cols.append("legacy_rowid")
            for col in cand_cols:
                seq_name = lpd._get_sequence_for_column(cur, schema, tname, col)
                if seq_name:
                    cur.execute(f"SELECT MAX({_safe_ident(col)}) FROM {q_schema}.{_safe_ident(tname)}")
                    max_val = cur.fetchone()[0]
                    set_val, is_called = lpd.compute_sequence_setval_target(max_val, seq_map.get(tname, 0))
                    cur.execute("SELECT setval(%s, %s, %s)", (seq_name, set_val, is_called))

            cur.execute(f"SELECT COUNT(*) FROM {q_schema}.{_safe_ident(tname)}")
            actual_rows = int(cur.fetchone()[0])
            if actual_rows != row_count:
                raise GapReloadError(f"PG post-COPY row count mismatch on {schema}.{tname}: expected={row_count} actual={actual_rows}")

            for col, exp_sum in numeric_sums_expected.items():
                if numeric_counts_expected[col] == 0:
                    continue
                cur.execute(f"SELECT COALESCE(SUM({_safe_ident(col)}::double precision), 0) FROM {q_schema}.{_safe_ident(tname)}")
                act_sum = float(cur.fetchone()[0])
                tol = max(1e-6, abs(exp_sum) * 1e-9)
                if abs(act_sum - exp_sum) > tol:
                    raise GapReloadError(
                        f"PG post-COPY numeric SUM mismatch on {schema}.{tname}.{col}: expected={exp_sum} actual={act_sum}"
                    )

            copy_reports[tname] = {"exported_rows": manifest_rows, "copied_rows": actual_rows}

        # 6. Re-enable USER triggers before COMMIT
        for tname in tables_with_triggers:
            cur.execute(f"ALTER TABLE {q_schema}.{_safe_ident(tname)} ENABLE TRIGGER USER")

    conn.commit()
    return copy_reports


# ---------------------------------------------------------------------------
# F1 + F2 + F5: Reconcile Dirty Items & Real L0 Verification
# ---------------------------------------------------------------------------
def _parse_ts_safe(raw: Any) -> dt.datetime | None:
    if raw is None or not str(raw).strip():
        return None
    try:
        return lpd.parse_utc_timestamp(str(raw).strip(), field_name="created_at")
    except Exception:
        return None


def _is_active_inflight(
    entry: dict[str, Any],
    *,
    now_utc: dt.datetime,
    inflight_timeout_sec: int,
) -> bool:
    """F2: Active `inflight` markers within job timeout MUST be skipped (never marked reconciled!)."""
    if str(entry.get("error_class") or "").strip().lower() != "inflight":
        return False
    created_ts = _parse_ts_safe(entry.get("created_at"))
    if created_ts is None:
        # Fail safe: unparseable created_at on inflight -> treat as active, never prematurely clear!
        return True
    age_sec = (now_utc - created_ts).total_seconds()
    return age_sec < float(inflight_timeout_sec)


def _cells_equal(a: Any, b: Any) -> bool:
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    if isinstance(a, (bytes, memoryview)) or isinstance(b, (bytes, memoryview)):
        return bytes(a) == bytes(b)
    if isinstance(a, float) or isinstance(b, float):
        try:
            fa, fb = float(a), float(b)
            if math.isnan(fa) and math.isnan(fb):
                return True
            return abs(fa - fb) <= max(1e-9, abs(fa) * 1e-9)
        except Exception:
            return False
    return a == b


def _verify_table_post_reload_l0(
    conn: Any,
    *,
    source: SourceQueryBackend,
    schema: str,
    table_meta: dict[str, Any],
    reconciled_keys: list[dict[str, Any]],
    approved_actions: dict[tuple[str, str], set[str]],
    copied_rows: int,
    local_mode: bool,
) -> dict[str, Any]:
    """F1: Real post-reload L0 verification (NEVER hardcode diff_count=0!).

    Checks:
      1. Every reconciled key: exact cell-by-cell comparison between authoritative D1 and PG.
      2. EXPLAIN-gated D1 vs PG key MIN/MAX parity (for single-column PK / rowid tables; 2x SEARCH, 0 SCAN).
      3. Exact D1 vs PG COUNT(*) parity (in local mode or small tables <= 20,000 rows).
    """
    tname = str(table_meta["name"])
    q_schema = _safe_ident(schema)
    q_tbl = _safe_ident(tname)
    key_cols, uses_legacy_rowid = _table_key_columns(table_meta)
    diffs: list[str] = []

    with conn.cursor() as cur:
        pg_cols, pg_not_null = lpd._get_pg_table_columns(cur, schema, tname)
        cur.execute(f"SELECT COUNT(*) FROM {q_schema}.{q_tbl}")
        pg_count = int(cur.fetchone()[0])

        # 1. Re-verify every reconciled key cell-by-cell against authoritative D1
        checked_keys = 0
        seen_k: set[str] = set()
        for k_dict in reconciled_keys:
            k_sig = json.dumps(k_dict, sort_keys=True, default=str)
            if k_sig in seen_k:
                continue
            seen_k.add(k_sig)
            checked_keys += 1
            d1_row = _fetch_d1_row_by_key(source, table_meta, k_dict)
            all_cols = [str(c["name"]) for c in (table_meta.get("columns") or [])]
            if lpd.table_needs_legacy_rowid(table_meta) and "legacy_rowid" not in all_cols:
                all_cols.append("legacy_rowid")
            sel_sql = ", ".join(_safe_ident(c) for c in all_cols)
            where_parts = [f"{_safe_ident(kc)} = %s" for kc in key_cols]
            rejects: Counter[tuple[str, str, str]] = Counter()
            k_vals: list[Any] = []
            for kc in key_cols:
                cv, _ = lpd.coerce_cell_for_pg(
                    k_dict[kc], pg_cols[kc], not_null=True, table_name=tname, col_name=kc, rejects=rejects
                )
                k_vals.append(cv)
            cur.execute(
                f"SELECT {sel_sql} FROM {q_schema}.{q_tbl} WHERE {' AND '.join(where_parts)} LIMIT 1",
                tuple(k_vals),
            )
            pg_row = cur.fetchone()
            if d1_row is None:
                if pg_row is not None:
                    diffs.append(f"key_still_in_pg:{k_sig}")
            else:
                if pg_row is None:
                    diffs.append(f"key_missing_in_pg:{k_sig}")
                else:
                    _, exp_vals = _coerce_d1_row_for_pg(
                        table_name=tname,
                        table_meta=table_meta,
                        pg_cols=pg_cols,
                        pg_not_null=pg_not_null,
                        d1_row=d1_row,
                        approved_actions=approved_actions,
                    )
                    for col_name, ev, av in zip(all_cols, exp_vals, pg_row):
                        if not _cells_equal(ev, av):
                            diffs.append(f"cell_mismatch:{col_name}:{k_sig}")

        # 2. EXPLAIN-gated MIN/MAX key parity (2x SEARCH, 0 SCAN)
        minmax_checked = False
        if lpd.table_needs_legacy_rowid(table_meta):
            d1_k_expr = "rowid"
            pg_k_expr = _safe_ident("legacy_rowid")
        else:
            d1_k_expr = _safe_ident(key_cols[0])
            pg_k_expr = _safe_ident(key_cols[0])
        mm_sql = (
            f"SELECT (SELECT MIN({d1_k_expr}) FROM {q_tbl}) AS min_k, "
            f"(SELECT MAX({d1_k_expr}) FROM {q_tbl}) AS max_k"
        )
        _verify_pk_lookup_explain(source, mm_sql, (), tname)
        _, d1_mm_rows, _ = source.query(mm_sql)
        d1_min = d1_mm_rows[0].get("min_k") if d1_mm_rows else None
        d1_max = d1_mm_rows[0].get("max_k") if d1_mm_rows else None
        cur.execute(f"SELECT MIN({pg_k_expr}), MAX({pg_k_expr}) FROM {q_schema}.{q_tbl}")
        pg_min, pg_max = cur.fetchone()
        if not _cells_equal(d1_min, pg_min) or not _cells_equal(d1_max, pg_max):
            diffs.append(f"minmax_mismatch:d1=({d1_min},{d1_max})!=pg=({pg_min},{pg_max})")
        minmax_checked = True

        # 3. Exact COUNT(*) parity for local mode or small tables (<= 20,000 rows per SPEC §4.3)
        d1_count: int | None = None
        if local_mode or max(copied_rows, pg_count) <= SMALL_TABLE_L0_COUNT_THRESHOLD:
            _, cnt_rows, _ = source.query(f"SELECT COUNT(*) AS cnt FROM {q_tbl}")
            d1_count = int(cnt_rows[0].get("cnt", 0)) if cnt_rows else 0
            if d1_count != pg_count:
                diffs.append(f"count_mismatch:d1={d1_count}!=pg={pg_count}")

    return {
        "diff_count": len(diffs),
        "diffs": diffs[:20],
        "pg_rows": pg_count,
        "d1_rows_checked": d1_count,
        "reconciled_keys_verified": checked_keys,
        "minmax_checked": minmax_checked,
    }


def _reconcile_fk_group_dirty_items(
    conn: Any,
    *,
    source: SourceQueryBackend,
    ops_store: OpsDirtyStore | None,
    schema: str,
    group_tables: list[str],
    all_tables: dict[str, dict[str, Any]],
    approved_actions: dict[tuple[str, str], set[str]],
    capture_started_dt: dt.datetime,
    explain_dir: Path,
    sleep_sec: float,
    max_rows_read_budget: int | None,
    local_mode: bool,
    inflight_timeout_sec: int,
    catchup_runner: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    now_fn: Callable[[], dt.datetime] = utc_now,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, dict[str, Any]]:
    """Reconcile PG `sv_mirror.reconcile_queue_v1` + ops outbox for an FK group cleanly.

    - Skips active `inflight` markers within timeout (F2).
    - Marks pre-capture (`created_at < capture_started_at`) outbox entries reconciled without re-reading D1 (F2/F5).
    - Applies upserts in parent-before-child order and deletes in child-before-parent order (F3).
    """
    now_utc = now_fn().astimezone(dt.timezone.utc)
    now_d1 = utc_now_d1(now_fn)
    m_schema = _safe_ident(MIRROR_SCHEMA)
    q_schema = _safe_ident(schema)

    per_table_stats: dict[str, dict[str, Any]] = {
        t: {
            "reconciled_keys": 0,
            "reconciled_table_dirty": 0,
            "reconciled_payload_outbox": 0,
            "superseded_pre_capture_outbox": 0,
            "skipped_active_inflight": 0,
            "reconciled_pg_queue": 0,
            "verified_keys": [],
        }
        for t in group_tables
    }

    resolved_flush_ids: list[str] = []
    pending_key_ops: dict[str, list[dict[str, Any]]] = {t: [] for t in group_tables}
    needs_full_reconcile: set[str] = set()
    pg_queue_ids_by_table: dict[str, list[Any]] = {t: [] for t in group_tables}

    # 1. Inspect ops outbox entries for each table in group
    if ops_store is not None:
        seen_fid: set[str] = set()
        for tname in group_tables:
            for entry in ops_store.list_pending_dirty(tname):
                fid = str(entry["flush_id"])
                if _is_active_inflight(entry, now_utc=now_utc, inflight_timeout_sec=inflight_timeout_sec):
                    per_table_stats[tname]["skipped_active_inflight"] += 1
                    continue

                created_ts = _parse_ts_safe(entry.get("created_at"))
                if created_ts is not None and created_ts < capture_started_dt:
                    # F2 / F5: Already superseded by fresh keyset export + COPY!
                    per_table_stats[tname]["superseded_pre_capture_outbox"] += 1
                    if fid not in seen_fid:
                        seen_fid.add(fid)
                        resolved_flush_ids.append(fid)
                    continue

                kind = str(entry.get("kind") or "")
                if kind == "key_dirty":
                    raw_keys = json.loads(entry.get("keys_json") or "[]")
                    for item in raw_keys:
                        if isinstance(item, dict) and str(item.get("table") or "") == tname:
                            pk_dict = item.get("pk")
                            if not isinstance(pk_dict, dict):
                                raise GapReloadError(f"Invalid key_dirty pk payload on {tname}")
                            pending_key_ops[tname].append(pk_dict)
                elif kind == "payload":
                    # Parent SA ruling #1: use shared #748 catchup runner if supplied; otherwise reconcile table from D1.
                    if catchup_runner is not None:
                        catchup_runner({"table": tname, "flush_id": fid, "entry": entry})
                    else:
                        needs_full_reconcile.add(tname)
                    per_table_stats[tname]["reconciled_payload_outbox"] += 1
                elif kind == "table_dirty":
                    needs_full_reconcile.add(tname)
                    per_table_stats[tname]["reconciled_table_dirty"] += 1

                if fid not in seen_fid:
                    seen_fid.add(fid)
                    resolved_flush_ids.append(fid)

    # 2. Inspect PG sv_mirror.reconcile_queue_v1 pending entries (incl. PgTriggerDirtyCapture rows!)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1
              FROM information_schema.tables
             WHERE table_schema = %s AND table_name = 'reconcile_queue_v1'
            """,
            (MIRROR_SCHEMA,),
        )
        has_pg_queue = cur.fetchone() is not None
        if has_pg_queue:
            for tname in group_tables:
                cur.execute(
                    f"""
                    SELECT id, key_json
                      FROM {m_schema}.reconcile_queue_v1
                     WHERE table_name = %s AND state = 'pending'
                     ORDER BY id ASC
                    """,
                    (tname,),
                )
                for q_id, key_json in cur.fetchall():
                    pg_queue_ids_by_table[tname].append(q_id)
                    if key_json:
                        pk_obj = json.loads(key_json) if isinstance(key_json, str) else key_json
                        if isinstance(pk_obj, dict):
                            pending_key_ops[tname].append(pk_obj)
                        else:
                            needs_full_reconcile.add(tname)
                    else:
                        needs_full_reconcile.add(tname)

        # 3. Fetch authoritative D1 row images for all pending keys first (split into upserts vs deletes)
        upserts_by_table: dict[str, list[tuple[dict[str, Any], dict[str, Any]]]] = {t: [] for t in group_tables}
        deletes_by_table: dict[str, list[dict[str, Any]]] = {t: [] for t in group_tables}
        for tname in group_tables:
            tmeta = all_tables[tname]
            seen_keys: set[str] = set()
            for pk_dict in pending_key_ops[tname]:
                k_sig = json.dumps(pk_dict, sort_keys=True, default=str)
                if k_sig in seen_keys:
                    continue
                seen_keys.add(k_sig)
                d1_row = _fetch_d1_row_by_key(source, tmeta, pk_dict)
                per_table_stats[tname]["verified_keys"].append(pk_dict)
                if d1_row is None:
                    deletes_by_table[tname].append(pk_dict)
                else:
                    upserts_by_table[tname].append((pk_dict, d1_row))

        # Disable USER triggers across the group during authoritative admin reconcile
        disabled_triggers: list[str] = []
        pg_meta_by_table: dict[str, tuple[dict[str, str], dict[str, bool]]] = {}
        for tname in group_tables:
            pg_cols, pg_not_null = lpd._get_pg_table_columns(cur, schema, tname)
            if not pg_cols:
                raise GapReloadError(f"Target PG table {schema}.{tname} missing during reconcile")
            pg_meta_by_table[tname] = (pg_cols, pg_not_null)
            cur.execute(
                """
                SELECT 1
                  FROM pg_trigger tg
                  JOIN pg_class c ON c.oid = tg.tgrelid
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = %s AND c.relname = %s AND NOT tg.tgisinternal
                 LIMIT 1
                """,
                (schema, tname),
            )
            if cur.fetchone() is not None:
                disabled_triggers.append(tname)
                cur.execute(f"ALTER TABLE {q_schema}.{_safe_ident(tname)} DISABLE TRIGGER USER")

        # 4a. Upserts in parent-before-child topological order (FK safe!)
        for tname in group_tables:
            tmeta = all_tables[tname]
            pg_cols, pg_not_null = pg_meta_by_table[tname]
            for pk_dict, d1_row in upserts_by_table[tname]:
                _upsert_or_delete_row_in_pg(
                    cur,
                    schema=schema,
                    table_name=tname,
                    table_meta=tmeta,
                    pg_cols=pg_cols,
                    pg_not_null=pg_not_null,
                    key_dict=pk_dict,
                    d1_row=d1_row,
                    approved_actions=approved_actions,
                )
                per_table_stats[tname]["reconciled_keys"] += 1

        # 4b. Deletes in child-before-parent reverse topological order (FK safe!)
        for tname in reversed(group_tables):
            tmeta = all_tables[tname]
            pg_cols, pg_not_null = pg_meta_by_table[tname]
            for pk_dict in deletes_by_table[tname]:
                _upsert_or_delete_row_in_pg(
                    cur,
                    schema=schema,
                    table_name=tname,
                    table_meta=tmeta,
                    pg_cols=pg_cols,
                    pg_not_null=pg_not_null,
                    key_dict=pk_dict,
                    d1_row=None,
                    approved_actions=approved_actions,
                )
                per_table_stats[tname]["reconciled_keys"] += 1

        # 4c. Post-capture full table_dirty reconcile (B6 protected!) in parent-before-child order
        for tname in group_tables:
            if tname not in needs_full_reconcile:
                continue
            tmeta = all_tables[tname]
            pg_cols, pg_not_null = pg_meta_by_table[tname]
            _reconcile_table_full_from_source(
                cur,
                source=source,
                schema=schema,
                table_meta=tmeta,
                pg_cols=pg_cols,
                pg_not_null=pg_not_null,
                approved_actions=approved_actions,
                explain_dir=explain_dir,
                sleep_sec=sleep_sec,
                max_rows_read_budget=max_rows_read_budget,
                local_mode=local_mode,
                sleep_fn=sleep_fn,
            )

        # 4d. Mark PG reconcile_queue_v1 rows reconciled
        if has_pg_queue:
            for tname in group_tables:
                q_ids = pg_queue_ids_by_table[tname]
                if q_ids:
                    cur.execute(
                        f"UPDATE {m_schema}.reconcile_queue_v1 SET state = 'reconciled' WHERE id = ANY(%s)",
                        (q_ids,),
                    )
                    per_table_stats[tname]["reconciled_pg_queue"] = len(q_ids)

        # 4e. Re-enable USER triggers & keep identity / legacy_rowid sequence >= MAX(col)
        for tname in disabled_triggers:
            cur.execute(f"ALTER TABLE {q_schema}.{_safe_ident(tname)} ENABLE TRIGGER USER")

        for tname in group_tables:
            st = per_table_stats[tname]
            if st["reconciled_keys"] > 0 or st["reconciled_table_dirty"] > 0 or st["reconciled_pg_queue"] > 0 or tname in needs_full_reconcile:
                tmeta = all_tables[tname]
                pg_cols, _ = pg_meta_by_table[tname]
                seq_cols: list[str] = []
                if tmeta.get("rowid_alias") and str(tmeta["rowid_alias"]) in pg_cols:
                    seq_cols.append(str(tmeta["rowid_alias"]))
                if lpd.table_needs_legacy_rowid(tmeta) and "legacy_rowid" in pg_cols:
                    seq_cols.append("legacy_rowid")
                for scol in seq_cols:
                    seq_name = lpd._get_sequence_for_column(cur, schema, tname, scol)
                    if seq_name:
                        cur.execute(f"SELECT MAX({_safe_ident(scol)}) FROM {q_schema}.{_safe_ident(tname)}")
                        max_val = cur.fetchone()[0]
                        if max_val is not None:
                            set_val, is_called = lpd.compute_sequence_setval_target(max_val, 0)
                            cur.execute("SELECT setval(%s, %s, %s)", (seq_name, set_val, is_called))

            cur.execute(f"SELECT COUNT(*) FROM {q_schema}.{_safe_ident(tname)}")
            st["post_reconcile_pg_rows"] = int(cur.fetchone()[0])

    conn.commit()

    # Mark ops outbox entries reconciled ONLY AFTER PG transaction committed!
    if ops_store is not None:
        for fid in resolved_flush_ids:
            ops_store.mark_reconciled(fid, now_d1)

    return per_table_stats


def _record_receipt_in_pg(conn: Any, receipt: dict[str, Any]) -> bool:
    """Persist gap_reload receipt (with full tables_reloaded + tables_sha256) in `sv_mirror.parity_runs_v1`."""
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
                        "tables_reloaded": receipt["tables_reloaded"],
                        "tables_sha256": receipt["tables_sha256"],
                        "tables_count": len(receipt["tables_reloaded"]),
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


def run_gap_reload(
    *,
    dsn: str,
    logical_schema: dict[str, Any],
    source: SourceQueryBackend,
    work_dir: Path,
    ops_store: OpsDirtyStore | None = None,
    schema_name: str = "learning",
    selected_tables: list[str] | None = None,
    include_fk_dependents: bool = False,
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
    inflight_timeout_sec: int = DEFAULT_INFLIGHT_TIMEOUT_SEC,
    now_fn: Callable[[], dt.datetime] = edd.now_tw_clock,
    utc_now_fn: Callable[[], dt.datetime] = utc_now,
    sleep_fn: Callable[[float], None] = time.sleep,
    allow_holiday_date: str | None = None,
    catchup_runner: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    on_before_copy: Callable[[str], None] | None = None,
    on_after_copy: Callable[[str], None] | None = None,
    require_sslrootcert_exists: bool = False,
    env: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Execute race-free FK-grouped gap reload with real PG dirty-capture & L0 diff verification."""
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

    if not local_mode:
        # F2: Production mode MUST have a real ops D1 outbox store!
        if ops_store is None:
            raise GapReloadError(
                "REFUSED: Production gap reload requires ops D1 outbox store "
                "(set CF_ACCOUNT_ID + CF_D1_OPS_DB_ID + CF_API_TOKEN)"
            )
        # E3: Production work_dir MUST be on FireCuda (never /tmp or repo root)!
        edd.validate_output_dir(work_dir, local_mode=False)

    lpd.validate_logical_schema_v2(logical_schema)
    domain = str(logical_schema["domain"])
    if domain != "learning":
        raise GapReloadError(f"REFUSED: gap_reload_learning.py only handles domain='learning', got {domain!r}")
    src_label = str(logical_schema.get("source") or "")
    if not src_label.lower().startswith("prod") and not allow_repo_schema:
        raise GapReloadError(
            f"REFUSED: Non-prod logical schema source={src_label!r} (pass --allow-repo-schema for tests only)"
        )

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
        requested_names = list(selected_tables)
    else:
        requested_names = sorted(all_tables.keys())

    approved_actions = lpd._approved_override_actions(type_overrides, domain)
    run_id = f"gap-reload-{utc_now_fn().strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
    started_at = utc_now_iso(utc_now_fn)

    # Lazy import psycopg AFTER all guards pass (#739 MF1 convention)
    import psycopg  # type: ignore

    work_dir.mkdir(parents=True, exist_ok=True)
    explain_dir = work_dir / "explain"
    per_table: dict[str, dict[str, Any]] = {}
    reloaded_order: list[str] = []

    try:
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                if formal_target:
                    cur.execute("SELECT current_database()")
                    cur_db = cur.fetchone()
                    if cur_db is None or str(cur_db[0]) != lpd.FORMAL_DB_ALLOWLIST:
                        raise GapReloadError(
                            f"REFUSED: Connected DB is not allowlisted {lpd.FORMAL_DB_ALLOWLIST!r}"
                        )
                fk_edges = _query_schema_fk_edges(cur, schema_name)

            # F3: Plan FK connected components (parent-before-child topological sort!)
            fk_groups = plan_fk_reload_groups(
                requested_tables=requested_names,
                all_schema_tables=set(all_tables.keys()),
                fk_edges=fk_edges,
                include_fk_dependents=include_fk_dependents,
            )

            capture = PgTriggerDirtyCapture(conn, schema=schema_name, table_metas=all_tables)

            for group_tables in fk_groups:
                cap_started_dt = utc_now_fn().astimezone(dt.timezone.utc)
                cap_started_iso = utc_now_iso(lambda: cap_started_dt)
                capture.enable_capture(group_tables)
                reload_succeeded = False
                table_work_dirs: dict[str, Path] = {}
                manifest_rows_by_table: dict[str, int] = {}
                merged_seq_map: dict[str, int] = {}

                try:
                    # Step 1: Keyset export every table in the FK group
                    for tname in group_tables:
                        t_work = work_dir / f"table_{tname}"
                        if t_work.exists():
                            for stale_f in ("export_state.json", "watermarks.json", f"{tname}.jsonl"):
                                sp = t_work / stale_f
                                if sp.is_file():
                                    sp.unlink()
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
                        table_work_dirs[tname] = t_work
                        manifest_rows_by_table[tname] = int(verified[tname]["rows"])
                        for sk, sv in lpd.build_sqlite_sequence_map(logical_schema, manifest).items():
                            merged_seq_map[sk] = max(merged_seq_map.get(sk, 0), sv)

                        if on_before_copy is not None:
                            on_before_copy(tname)

                    # Step 2: Single-tx LOCK + drop capture triggers + TRUNCATE (no CASCADE) + parent->child COPY + readback
                    copy_reports = _reload_fk_group_copy(
                        conn,
                        schema=schema_name,
                        group_tables=group_tables,
                        all_tables=all_tables,
                        table_work_dirs=table_work_dirs,
                        manifest_rows_by_table=manifest_rows_by_table,
                        seq_map=merged_seq_map,
                        approved_actions=approved_actions,
                        capture=capture,
                    )

                    for tname in group_tables:
                        if on_after_copy is not None:
                            on_after_copy(tname)

                    reload_succeeded = True
                finally:
                    if not reload_succeeded:
                        try:
                            conn.rollback()
                        except Exception:
                            pass
                        try:
                            capture.disable_capture(group_tables)
                        except Exception:
                            pass
                        if ops_store is not None:
                            for tname in group_tables:
                                ops_store.record_table_dirty(
                                    tname,
                                    source="gap_reload:abort",
                                    error_class="gap_reload_failed",
                                )

                # Step 3: Reconcile PG reconcile_queue_v1 (from capture triggers!) + ops outbox
                rec_reports = _reconcile_fk_group_dirty_items(
                    conn,
                    source=source,
                    ops_store=ops_store,
                    schema=schema_name,
                    group_tables=group_tables,
                    all_tables=all_tables,
                    approved_actions=approved_actions,
                    capture_started_dt=cap_started_dt,
                    explain_dir=explain_dir,
                    sleep_sec=sleep_sec,
                    max_rows_read_budget=max_rows_read_budget,
                    local_mode=local_mode,
                    inflight_timeout_sec=inflight_timeout_sec,
                    catchup_runner=catchup_runner,
                    now_fn=utc_now_fn,
                    sleep_fn=sleep_fn,
                )

                # Step 4: F1 Real post-reload L0 verification (compute real diff_count!)
                for tname in group_tables:
                    tmeta = all_tables[tname]
                    rec_st = rec_reports[tname]
                    verified_keys = rec_st.pop("verified_keys", [])
                    l0 = _verify_table_post_reload_l0(
                        conn,
                        source=source,
                        schema=schema_name,
                        table_meta=tmeta,
                        reconciled_keys=verified_keys,
                        approved_actions=approved_actions,
                        copied_rows=copy_reports[tname]["copied_rows"],
                        local_mode=local_mode,
                    )
                    per_table[tname] = {
                        **copy_reports[tname],
                        **rec_st,
                        "capture_started_at": cap_started_iso,
                        "fk_group": list(group_tables),
                        "l0_verify": l0,
                        "diff_count": l0["diff_count"],
                        "status": "OK" if l0["diff_count"] == 0 else "DIFF",
                    }
                    reloaded_order.append(tname)

            completed_at = utc_now_iso(utc_now_fn)
            sorted_reloaded = sorted(set(reloaded_order))
            total_diff = sum(int(per_table[t]["diff_count"]) for t in sorted_reloaded)
            overall_status = "GAP_RELOAD_OK" if total_diff == 0 else "GAP_RELOAD_DIFF"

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
                "status": overall_status,
                "diff_count": total_diff,
                "tables_reloaded": sorted_reloaded,
                "tables_sha256": compute_tables_sha256(sorted_reloaded),
                "fk_groups_count": len(fk_groups),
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
        description="Card #790 (S1-6 r2) FK-grouped PG dirty-capture + keyset export + TRUNCATE/COPY + reconcile + L0 verify."
    )
    parser.add_argument("--logical-schema", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--schema-name", default="learning")
    parser.add_argument("--tables", default=None, help="Optional comma-separated table subset.")
    parser.add_argument(
        "--include-fk-dependents",
        action="store_true",
        help="Auto-expand --tables to full FK connected components.",
    )
    parser.add_argument("--type-overrides", type=Path, default=None)
    parser.add_argument("--exclusions", type=Path, default=None)
    parser.add_argument("--ops-sqlite", type=Path, default=None, help="Local SQLite ops outbox DB path (local mode).")
    parser.add_argument("--source-sqlite", type=Path, default=None, help="Local SQLite learning clone (local mode).")
    parser.add_argument("--db-name", default="stockvision-learning-db")
    parser.add_argument("--account-id", default=None)
    parser.add_argument("--wrangler-cwd", type=Path, default=edd.DEFAULT_WRANGLER_CWD)
    parser.add_argument("--page-size", type=int, default=None)
    parser.add_argument("--sleep-sec", type=float, default=0.5)
    parser.add_argument("--max-rows-read-budget", type=int, default=None)
    parser.add_argument("--inflight-timeout-sec", type=int, default=DEFAULT_INFLIGHT_TIMEOUT_SEC)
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
    try:
        if local_mode:
            source: SourceQueryBackend = SqliteSourceBackend(args.source_sqlite)
            ops_store: OpsDirtyStore | None = SqliteOpsDirtyStore(args.ops_sqlite) if args.ops_sqlite else None
        else:
            acct = args.account_id or os.environ.get("CLOUDFLARE_ACCOUNT_ID") or os.environ.get("CF_ACCOUNT_ID", "")
            source = RestD1SourceBackend(
                edd.RestD1Client(
                    db_name=args.db_name,
                    account_id=acct,
                    wrangler_cwd=args.wrangler_cwd,
                )
            )
            if args.ops_sqlite is not None:
                ops_store = SqliteOpsDirtyStore(args.ops_sqlite)
            else:
                ops_store = CloudflareRestOpsDirtyStore(
                    account_id=os.environ.get("CF_ACCOUNT_ID", acct).strip(),
                    database_id=os.environ.get("CF_D1_OPS_DB_ID", "").strip(),
                    api_token=(os.environ.get("CF_API_TOKEN") or os.environ.get("CLOUDFLARE_API_TOKEN") or "").strip(),
                )

        receipt = run_gap_reload(
            dsn=dsn,
            logical_schema=logical_schema,
            source=source,
            work_dir=args.work_dir,
            ops_store=ops_store,
            schema_name=args.schema_name,
            selected_tables=selected,
            include_fk_dependents=args.include_fk_dependents,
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
            inflight_timeout_sec=args.inflight_timeout_sec,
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
    if receipt["diff_count"] != 0 or receipt["status"] != "GAP_RELOAD_OK":
        sys.stderr.write(
            f"GAP_RELOAD_DIFF: run_id={receipt['run_id']} tables={len(receipt['tables_reloaded'])} "
            f"diff_count={receipt['diff_count']} (receipt written to {args.out})\n"
        )
        return EXIT_ERROR

    print(
        f"GAP_RELOAD_OK: run_id={receipt['run_id']} tables={len(receipt['tables_reloaded'])} "
        f"fk_groups={receipt['fk_groups_count']} diff_count={receipt['diff_count']} transport={receipt['dsn_transport']}"
    )
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
