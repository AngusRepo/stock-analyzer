#!/usr/bin/env python3
"""Card #790 (S1-6 r5): Per-Table / FK-Group Gap Reload for Cloud SQL Stage 1 (`learning`).

Implements SPEC §4.1-3, §11-7..§11-9, §13-5, §14-1..§14-3, SECURITY_REVIEW S-C / S-F, and CR r1–r4 fixes:
  1. FK Connected-Component Planning (F3, ZERO `TRUNCATE ... CASCADE`):
     - Queries PG `pg_constraint` (`contype = 'f'`) to group FK-connected tables
       (parent + all children) into weakly connected components sorted topologically
       parent-before-child.
     - Standalone tables reload individually; FK groups reload atomically in a single
       PG transaction via explicit `TRUNCATE TABLE t1, t2, ... RESTART IDENTITY`
       (never `CASCADE`) followed by parent-before-child `COPY`.
     - If `--tables` omits required FK dependents/parents, fails closed listing the
       missing tables (unless `--include-fk-dependents` is passed to auto-expand).
  2. Real PG Trigger-Based Dirty Capture + Cleanup & Lingering Gate (F1, N2 / SPEC §11-7):
     - Before starting any reload, scans `pg_trigger` (`sv_gc_trg_%`) and `pg_proc`
       (`sv_gc_fn_%`) in the target schema and fails closed if any lingering capture
       object exists from an aborted run, instructing the operator to run
       `--cleanup-capture`.
     - `--cleanup-capture` safely drops ONLY `sv_gc_trg_%` triggers and `sv_gc_fn_%`
       functions in the target schema and verifies 0 remaining.
     - Before keyset export begins for a group, installs PG `AFTER INSERT OR UPDATE
       OR DELETE FOR EACH ROW` capture triggers (`sv_gc_trg_<hash>`) recording affected
       PKs into `sv_mirror.reconcile_queue_v1`; drops them atomically INSIDE the
       `ACCESS EXCLUSIVE` lock transaction right before `TRUNCATE` + `COPY` + `COMMIT`.
  3. Single-Owner `#748` Ops Outbox & Per-`(flush_id, table)` Cross-Group Tracking (N1, N4, F2 / SPEC §11-8..§11-9):
     - Delegates ALL `pg_mirror_outbox_v1` reads/writes/state transitions to S1-4
       `ml-controller/pg_mirror/outbox.py` (`OpsD1OutboxStore`), using zero-retry
       `CloudflareRestOpsD1Executor` in production or `SqliteOpsD1Executor` in local
       mode. Non-local mode strictly rejects `--ops-sqlite` (F2).
     - Tracks every outbox entry per `(flush_id, table)`: marks `reconciled` ONLY when
       EVERY table in `tables_json` was either exported strictly AFTER `created_at`
       or reconciled for that entry. Partially completed cross-group entries remain
       `pending` with completed groups/tables recorded (N1 / §11-9).
     - After the final FK group completes, runs a cross-group tail pass:
       * `key_dirty`: reconciles remaining uncovered keys from D1 in FK-safe order.
       * `payload` / `table_dirty`: delegates to S1-4 `#748` `pg_mirror.catchup.run`
         (`catchup_runner`) — NEVER falls back to full-table D1 re-read (N4 / §11-8).
     - Active `inflight` markers (age < `--inflight-timeout-sec`, default 3600 s) are
       NEVER marked reconciled.
  4. B6 Budget Guard & Real Post-Reload L0 Verification (F1, F5):
     - `--max-rows-read-budget` defaults to a safe non-`None` positive cap
       (`DEFAULT_MAX_ROWS_READ_BUDGET`) so the B6 circuit breaker is always armed in
       production CLI runs (F5).
     - Computes REAL post-reload L0 `diff_count` (reconciled-key cell comparison,
       EXPLAIN-gated D1 vs PG PK/rowid MIN/MAX parity, and count verification) including
       re-verification of any tables touched during the cross-group tail pass.
  5. Full Coverage Receipt for `pg_mirror_activate.py enable` (F4a, §11-6, §11-8):
     - Emits sorted `tables_reloaded`, `tables_sha256`, `catchup_reconciled_rows`, and
       `outbox_tracking` into both `--out` JSON and PG `sv_mirror.parity_runs_v1.metrics_json`.

DSN Security Gate (SECURITY_REVIEW S-C / W-2 / Card #790):
  - Accepts ONLY:
      (a) Localhost Auth Proxy / local PG (`localhost`, `127.0.0.1`, `::1`, or unix socket `/...`)
      (b) Remote host with explicit `sslmode=verify-ca` (or `verify-full`) AND non-empty `sslrootcert`
  - Refuses (fail-closed, exit 2):
      - Remote hosts with `sslmode=require`, `prefer`, `allow`, `disable`, or omitted `sslmode`
      - Remote hosts with `sslmode=verify-ca` but missing/empty `sslrootcert`
      - Multi-host DSNs or `hostaddr` pointing remotely without `verify-ca` + `sslrootcert`
      - Any `service=` parameter or ambient `PGHOSTADDR`/`PGSERVICE`/`PGSERVICEFILE` env vars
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
from typing import Any, Callable, Iterable, Mapping, Protocol, Sequence
import urllib.error
import urllib.parse
import urllib.request
import uuid

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import export_d1_domain as edd  # noqa: E402
import formal_pg_conn as fpc  # noqa: E402
import load_pg_domain as lpd  # noqa: E402

RECEIPT_SCHEMA_VERSION = "stockvision-pg-mirror-receipt-v1"
QUIESCE_RECEIPT_SCHEMA = "stockvision-pg-mirror-quiesce-v1"
QUIESCE_PROPAGATION_SEC = 65  # SPEC §14-1: KV propagation <= 60s + 5s margin
WORKER_MAX_WALL_SEC = 15 * 60  # SPEC §14-1: Worker cron/queue 15-min wall-clock ceiling
QUIESCE_TOTAL_WAIT_SEC = QUIESCE_PROPAGATION_SEC + WORKER_MAX_WALL_SEC
# Aligned with S1-3 (PR #747): PostgreSQL reserves `pg_*` schema prefixes (SQLSTATE 42939).
MIRROR_SCHEMA = "sv_mirror"
APPROVED_HOLIDAY_WINDOWS: frozenset[str] = frozenset({"2027-01-01"})
DEFAULT_INFLIGHT_TIMEOUT_SEC = 3600
DEFAULT_MAX_ROWS_READ_BUDGET = 5_000_000
GAP_RELOAD_ADVISORY_LOCK_KEY = 5810014  # SPEC §13-5: shared with #748 catchup.py CATCHUP_ADVISORY_LOCK_KEY
CAPTURE_TRIGGER_PREFIX = "sv_gc_trg_"
CAPTURE_FUNCTION_PREFIX = "sv_gc_fn_"
MAX_CATCHUP_TAIL_PASSES = 4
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


def compute_quiesce_receipt_sha256(receipt: Mapping[str, Any]) -> str:
    """Single-owner canonical SHA-256 over quiesce-check receipt body (excluding `receipt_sha256`)."""
    body = {k: v for k, v in receipt.items() if k != "receipt_sha256"}
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def validate_quiesce_receipt(
    receipt_path: Path,
    *,
    expected_enable_at_dt: dt.datetime | None = None,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, Any]:
    """K2 (SPEC §14-1): Strictly validate a `pg_mirror_activate.py quiesce-check` receipt JSON."""
    if not receipt_path.is_file():
        err = GapReloadError(f"REFUSED: Quiesce receipt file not found: {receipt_path} (K2 / SPEC §14-1)")
        err.exit_code = EXIT_REFUSED
        raise err
    try:
        data = json.loads(receipt_path.read_text(encoding="utf-8"))
    except Exception as exc:
        err = GapReloadError(f"REFUSED: Unparseable quiesce receipt JSON ({type(exc).__name__}; K2 / SPEC §14-1)")
        err.exit_code = EXIT_REFUSED
        raise err from None

    if not isinstance(data, dict):
        err = GapReloadError("REFUSED: Quiesce receipt must be a JSON object (K2 / SPEC §14-1)")
        err.exit_code = EXIT_REFUSED
        raise err
    if data.get("schema") != QUIESCE_RECEIPT_SCHEMA or data.get("receipt_type") != "quiesce_check":
        err = GapReloadError(
            f"REFUSED: Invalid quiesce receipt schema/type ({data.get('schema')!r}/{data.get('receipt_type')!r}; K2 / SPEC §14-1)"
        )
        err.exit_code = EXIT_REFUSED
        raise err
    if str(data.get("domain") or "").strip().lower() != "learning":
        err = GapReloadError(f"REFUSED: Quiesce receipt domain={data.get('domain')!r} != 'learning'")
        err.exit_code = EXIT_REFUSED
        raise err
    if str(data.get("status") or "").strip().upper() != "QUIESCE_OK":
        err = GapReloadError(f"REFUSED: Quiesce receipt status={data.get('status')!r} != 'QUIESCE_OK' (K2 / SPEC §14-1)")
        err.exit_code = EXIT_REFUSED
        raise err

    claimed_sha = str(data.get("receipt_sha256") or "").strip().lower()
    expected_sha = compute_quiesce_receipt_sha256(data).lower()
    if not claimed_sha or claimed_sha != expected_sha:
        err = GapReloadError("REFUSED: Quiesce receipt sha256 mismatch or missing (K2 / SPEC §14-1)")
        err.exit_code = EXIT_REFUSED
        raise err

    enable_dt = _parse_ts_safe(data.get("enable_at"))
    cutoff_dt = _parse_ts_safe(data.get("cutoff_at"))
    checked_dt = _parse_ts_safe(data.get("checked_at"))
    if enable_dt is None or cutoff_dt is None or checked_dt is None:
        err = GapReloadError(
            "REFUSED: Quiesce receipt missing valid enable_at / cutoff_at / checked_at UTC timestamp (K2 / SPEC §14-1)"
        )
        err.exit_code = EXIT_REFUSED
        raise err

    if expected_enable_at_dt is not None:
        exp_utc = expected_enable_at_dt.astimezone(dt.timezone.utc)
        if abs((enable_dt - exp_utc).total_seconds()) > 0.5:
            err = GapReloadError(
                f"REFUSED: Quiesce receipt enable_at ({enable_dt.isoformat()}) != PG active reload_pending "
                f"enable_at ({exp_utc.isoformat()}) — receipt is stale/mismatched (K2 / SPEC §14-1)"
            )
            err.exit_code = EXIT_REFUSED
            raise err

    expected_cutoff = enable_dt + dt.timedelta(seconds=QUIESCE_PROPAGATION_SEC)
    if abs((cutoff_dt - expected_cutoff).total_seconds()) > 0.5:
        err = GapReloadError(
            f"REFUSED: Quiesce receipt cutoff_at ({cutoff_dt.isoformat()}) != enable_at + {QUIESCE_PROPAGATION_SEC}s "
            f"({expected_cutoff.isoformat()}) (K2 / SPEC §14-1)"
        )
        err.exit_code = EXIT_REFUSED
        raise err

    min_checked_dt = enable_dt + dt.timedelta(seconds=QUIESCE_TOTAL_WAIT_SEC)
    if checked_dt < min_checked_dt:
        err = GapReloadError(
            f"REFUSED: Quiesce receipt checked_at ({checked_dt.isoformat()}) < enable_at + 65s + 15m "
            f"({min_checked_dt.isoformat()}) (K2 / SPEC §14-1)"
        )
        err.exit_code = EXIT_REFUSED
        raise err

    now_utc = now_fn().astimezone(dt.timezone.utc)
    if checked_dt > now_utc + dt.timedelta(seconds=300):
        err = GapReloadError(
            f"REFUSED: Quiesce receipt checked_at ({checked_dt.isoformat()}) is in the future beyond clock skew (K2 / SPEC §14-1)"
        )
        err.exit_code = EXIT_REFUSED
        raise err

    per_job = data.get("per_job_active_before_cutoff")
    if not isinstance(per_job, dict) or not per_job:
        err = GapReloadError("REFUSED: Quiesce receipt missing non-empty per_job_active_before_cutoff map (K2 / SPEC §14-1)")
        err.exit_code = EXIT_REFUSED
        raise err
    bad_jobs: dict[str, Any] = {}
    for jname, cnt in per_job.items():
        if not isinstance(jname, str) or not jname.strip() or isinstance(cnt, bool) or not isinstance(cnt, int) or cnt != 0:
            bad_jobs[str(jname)] = cnt
    total_active = data.get("total_active_before_cutoff")
    if bad_jobs or isinstance(total_active, bool) or not isinstance(total_active, int) or total_active != 0:
        err = GapReloadError(
            f"REFUSED: Quiesce receipt reports non-zero/invalid active pre-cutoff executions: "
            f"total={total_active!r} bad_jobs={bad_jobs} (K2 / SPEC §14-1)"
        )
        err.exit_code = EXIT_REFUSED
        raise err

    return {
        "enable_at": enable_dt.isoformat().replace("+00:00", "Z"),
        "enable_at_dt": enable_dt,
        "cutoff_at": cutoff_dt.isoformat().replace("+00:00", "Z"),
        "checked_at": checked_dt.isoformat().replace("+00:00", "Z"),
        "jobs_checked_count": len(per_job),
        "total_active_before_cutoff": 0,
        "receipt_sha256": expected_sha,
    }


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


def formal_proxy_port_from_dsn(dsn: str) -> int | None:
    """Port of an already validated single-host localhost DSN; None when absent or malformed."""
    raw = dsn.strip()
    if "://" in raw:
        try:
            return urllib.parse.urlparse(raw).port
        except ValueError:
            return None
    ports = [t.split("=", 1)[1].strip() for t in shlex.split(raw) if t.split("=", 1)[0].strip().lower() == "port"]
    return int(ports[-1]) if ports and ports[-1].isdigit() else None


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

    def assert_capture_present_in_tx(self, cur: Any, tables: Iterable[str]) -> None:
        """K4 (SPEC §14-3): Verify every table's capture trigger still exists before TRUNCATE+COPY."""
        missing: list[str] = []
        for tname in tables:
            trg_name, _ = _capture_names_for_table(self.schema, tname)
            cur.execute(
                """
                SELECT 1
                  FROM pg_trigger tg
                  JOIN pg_class c ON c.oid = tg.tgrelid
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = %s
                   AND c.relname = %s
                   AND tg.tgname = %s
                   AND NOT tg.tgisinternal
                """,
                (self.schema, tname, trg_name),
            )
            if cur.fetchone() is None:
                missing.append(f"{tname}.{trg_name}")
        if missing:
            err = GapReloadError(
                f"REFUSED: Capture trigger(s) disappeared before TRUNCATE+COPY: {missing}. "
                "Aborting fail-closed without overwriting PG data (K4 / SPEC §14-3)."
            )
            err.exit_code = EXIT_REFUSED
            raise err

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
# N2 (SPEC §11-7): Lingering Capture Trigger Detection & Safe Cleanup
# ---------------------------------------------------------------------------
def find_lingering_capture_objects(
    conn_or_cur: Any,
    *,
    schema: str = "learning",
) -> dict[str, list[dict[str, str]]]:
    """Scan PG catalogs for lingering `sv_gc_trg_%` triggers or `sv_gc_fn_%` functions."""
    own_cur = hasattr(conn_or_cur, "cursor")
    cur = conn_or_cur.cursor() if own_cur else conn_or_cur
    try:
        cur.execute(
            """
            SELECT c.relname AS table_name, tg.tgname AS trigger_name
              FROM pg_trigger tg
              JOIN pg_class c ON c.oid = tg.tgrelid
              JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = %s
               AND tg.tgname LIKE %s
               AND NOT tg.tgisinternal
             ORDER BY c.relname, tg.tgname
            """,
            (schema, f"{CAPTURE_TRIGGER_PREFIX}%"),
        )
        triggers = [{"table": str(r[0]), "trigger": str(r[1])} for r in cur.fetchall()]
        cur.execute(
            """
            SELECT p.proname AS function_name
              FROM pg_proc p
              JOIN pg_namespace n ON n.oid = p.pronamespace
             WHERE n.nspname = %s
               AND p.proname LIKE %s
             ORDER BY p.proname
            """,
            (schema, f"{CAPTURE_FUNCTION_PREFIX}%"),
        )
        functions = [{"function": str(r[0])} for r in cur.fetchall()]
        return {"triggers": triggers, "functions": functions}
    finally:
        if own_cur:
            cur.close()


def assert_no_lingering_capture_triggers(
    conn_or_cur: Any,
    *,
    schema: str = "learning",
) -> None:
    """Fail closed (exit 2) if any lingering `sv_gc_trg_%` trigger or `sv_gc_fn_%` function exists (N2 / K4)."""
    found = find_lingering_capture_objects(conn_or_cur, schema=schema)
    trgs = found["triggers"]
    fns = found["functions"]
    if trgs or fns:
        sample = [f"{t['table']}.{t['trigger']}" for t in trgs[:5]] or [f["function"] for f in fns[:5]]
        err = GapReloadError(
            f"REFUSED: Found {len(trgs)} lingering capture trigger(s) and {len(fns)} capture function(s) "
            f"in schema {schema!r} (sample={sample}). First confirm NO gap_reload_learning.py process is "
            "currently running, then run "
            f"`python3 scripts/cloudsql/gap_reload_learning.py --cleanup-capture --schema-name {schema}` "
            "before continuing (N2 / K4 / SPEC §11-7 / §14-3)."
        )
        err.exit_code = EXIT_REFUSED
        raise err


def cleanup_capture_triggers(
    dsn: str = "",
    *,
    connect_kwargs: dict[str, Any] | None = None,
    schema_name: str = "learning",
    require_sslrootcert_exists: bool = False,
    env: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Safely drop ONLY `sv_gc_trg_%` triggers and `sv_gc_fn_%` functions in `schema_name` (N2 / K4 / §14-3).

    K4 (SPEC §14-3): Acquires PG advisory lock `5810014` (`GAP_RELOAD_ADVISORY_LOCK_KEY`) first so
    running `--cleanup-capture` while a `gap_reload_learning.py` run is active exits 2 without
    dropping live capture triggers.
    """
    formal_ck: dict[str, Any] | None = None
    if connect_kwargs is not None:
        if (dsn or "").strip():
            err = DsnSecurityError("REFUSED: cannot combine formal connect_kwargs with a PG DSN")
            raise err
        try:
            fpc.assert_formal_env_clean(env)
            formal_ck = fpc.validate_formal_connect_kwargs(connect_kwargs)
        except RuntimeError as exc:
            raise DsnSecurityError(str(exc)) from None
    else:
        validate_safe_pg_dsn(dsn, env=env, require_sslrootcert_exists=require_sslrootcert_exists)
    q_schema = _safe_ident(schema_name)

    import psycopg  # type: ignore

    def _open_conn(*, autocommit: bool = False) -> Any:
        if formal_ck is not None:
            return psycopg.connect(**formal_ck, autocommit=autocommit)
        return psycopg.connect(dsn, autocommit=autocommit)

    lock_conn = None
    lock_held = False
    try:
        lock_conn = _open_conn(autocommit=True)
        with lock_conn.cursor() as lcur:
            lcur.execute("SELECT pg_try_advisory_lock(%s)", (GAP_RELOAD_ADVISORY_LOCK_KEY,))
            lrow = lcur.fetchone()
            lock_held = bool(lrow[0]) if lrow else False
        if not lock_held:
            err = GapReloadError(
                f"REFUSED: Could not acquire PG advisory lock {GAP_RELOAD_ADVISORY_LOCK_KEY} — "
                "a gap_reload or #748 catch-up is currently running. First confirm NO gap_reload is running "
                "before executing --cleanup-capture (K4 / SPEC §14-3)."
            )
            err.exit_code = EXIT_REFUSED
            raise err

        with _open_conn() as conn:
            found = find_lingering_capture_objects(conn, schema=schema_name)
            dropped_triggers: list[dict[str, str]] = []
            dropped_functions: list[str] = []
            with conn.cursor() as cur:
                for item in found["triggers"]:
                    tname = item["table"]
                    trg_name = item["trigger"]
                    if not trg_name.startswith(CAPTURE_TRIGGER_PREFIX):
                        raise GapReloadError(f"REFUSED: Refusing to drop non-capture trigger {trg_name!r}")
                    cur.execute(
                        f"DROP TRIGGER IF EXISTS {_safe_ident(trg_name)} ON {q_schema}.{_safe_ident(tname)}"
                    )
                    dropped_triggers.append({"table": tname, "trigger": trg_name})
                for item in found["functions"]:
                    fn_name = item["function"]
                    if not fn_name.startswith(CAPTURE_FUNCTION_PREFIX):
                        raise GapReloadError(f"REFUSED: Refusing to drop non-capture function {fn_name!r}")
                    cur.execute(f"DROP FUNCTION IF EXISTS {q_schema}.{_safe_ident(fn_name)}()")
                    dropped_functions.append(fn_name)
            conn.commit()

            after = find_lingering_capture_objects(conn, schema=schema_name)
            if after["triggers"] or after["functions"]:
                raise GapReloadError(
                    f"CLEANUP_CAPTURE_READBACK_FAIL: {len(after['triggers'])} trigger(s) and "
                    f"{len(after['functions'])} function(s) still remain after cleanup"
                )

            return {
                "status": "CLEANUP_CAPTURE_OK",
                "schema": schema_name,
                "dropped_triggers": dropped_triggers,
                "dropped_functions": dropped_functions,
                "remaining_triggers": 0,
                "remaining_functions": 0,
            }
    finally:
        if lock_conn is not None:
            if lock_held:
                try:
                    with lock_conn.cursor() as lcur:
                        lcur.execute("SELECT pg_advisory_unlock(%s)", (GAP_RELOAD_ADVISORY_LOCK_KEY,))
                except Exception:
                    pass
            try:
                lock_conn.close()
            except Exception:
                pass


# ---------------------------------------------------------------------------
# Source Query Backends & N4 Single-Owner #748 Ops Outbox / Catch-up Loaders
# ---------------------------------------------------------------------------
def _ensure_ml_controller_on_path() -> None:
    ml_ctrl = str(REPO_ROOT / "ml-controller")
    if ml_ctrl not in sys.path:
        sys.path.insert(0, ml_ctrl)


def _load_pg_mirror_outbox() -> Any:
    """N4: Lazy import S1-4 `#748` `ml-controller/pg_mirror/outbox.py` (single owner of pg_mirror_outbox_v1)."""
    _ensure_ml_controller_on_path()
    try:
        from pg_mirror import outbox as pg_outbox  # type: ignore
    except ImportError as exc:
        err = GapReloadError(
            "REFUSED: S1-4 `ml-controller/pg_mirror/outbox.py` (OpsD1OutboxStore, PR #748) is required "
            f"(single outbox owner; import failed: {exc})"
        )
        err.exit_code = EXIT_REFUSED
        raise err from None
    return pg_outbox


def _load_pg_mirror_catchup() -> Any:
    """N4 / SPEC §11-8: Lazy import S1-4 `#748` `ml-controller/pg_mirror/catchup.py`."""
    _ensure_ml_controller_on_path()
    try:
        from pg_mirror import catchup as pg_catchup  # type: ignore
    except ImportError as exc:
        err = GapReloadError(
            "REFUSED: S1-4 `ml-controller/pg_mirror/catchup.py` (PR #748) is required for catch-up "
            f"(SPEC §11-8 forbids full-table re-read fallback; import failed: {exc})"
        )
        err.exit_code = EXIT_REFUSED
        raise err from None
    return pg_catchup


def _load_pg_mirror_mac() -> Any:
    """Lazy import S1-3 `ml-controller/pg_mirror/mac.py` (single HMAC owner)."""
    _ensure_ml_controller_on_path()
    try:
        from pg_mirror import mac as pg_mac  # type: ignore
    except ImportError as exc:
        err = GapReloadError(
            f"REFUSED: S1-3 `ml-controller/pg_mirror/mac.py` is required (import failed: {exc})"
        )
        err.exit_code = EXIT_REFUSED
        raise err from None
    return pg_mac


def _load_pg_mirror_d1_reader() -> Any:
    """Lazy import S1-4 `#748` `ml-controller/pg_mirror/d1_reader.py`."""
    _ensure_ml_controller_on_path()
    try:
        from pg_mirror import d1_reader as pg_d1_reader  # type: ignore
    except ImportError as exc:
        err = GapReloadError(
            f"REFUSED: S1-4 `ml-controller/pg_mirror/d1_reader.py` is required (import failed: {exc})"
        )
        err.exit_code = EXIT_REFUSED
        raise err from None
    return pg_d1_reader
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


class OutboxStoreProtocol(Protocol):
    """Protocol matching `#748` `ml-controller/pg_mirror/outbox.py` `OutboxStore`."""

    def put(self, entry: Any, parts: Sequence[str] = ()) -> bool: ...
    def get(self, flush_id: str) -> Any | None: ...
    def list_pending(self, limit: int = 100, *, kind: str | None = None) -> list[Any]: ...
    def count_pending(self) -> int: ...
    def mark(
        self,
        flush_id: str,
        *,
        state: str | None = None,
        error_class: str | None = None,
        attempts: int | None = None,
        last_attempt_at: str | None = None,
        resolved_at: str | None = None,
        delete_parts: bool = False,
    ) -> bool: ...


_OVERLOAD_D1_ERROR_CODES = frozenset({7429})  # SPEC §14-11: 7500 is general SQL error, not overload


class CloudflareRestOpsD1Executor:
    """Zero-retry Cloudflare ops D1 executor implementing `#748` `D1ExecutorProtocol`.

    Contains ZERO outbox SQL or state-transition logic (single owner is `#748`
    `OpsD1OutboxStore`). Checks ONLY HTTP status and D1 error codes (SPEC §12-10),
    stopping immediately with `D1OverloadError` on 429/5xx or D1 code 7429/7500.
    """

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
            err = GapReloadError(
                "REFUSED: CF_ACCOUNT_ID, CF_D1_OPS_DB_ID, and CF_API_TOKEN are required for production ops D1 outbox"
            )
            err.exit_code = EXIT_REFUSED
            raise err
        self._account_id = account_id
        self._database_id = database_id
        self._api_token = api_token
        self._opener = opener or urllib.request.urlopen
        self._timeout = timeout_sec

    def _run_statement(self, sql: str, params: list[Any] | None = None) -> dict[str, Any]:
        url = (
            f"https://api.cloudflare.com/client/v4/accounts/{self._account_id}"
            f"/d1/database/{self._database_id}/query"
        )
        payload: dict[str, Any] = {"sql": sql}
        if params is not None:
            payload["params"] = list(params)
        req = urllib.request.Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            method="POST",
            headers={
                "Authorization": "Bearer " + self._api_token,
                "Content-Type": "application/json",
            },
        )
        try:
            with self._opener(req, timeout=self._timeout) as resp:
                raw = resp.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            if exc.code >= 500 or exc.code == 429:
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
        errors = data.get("errors") or []
        if data.get("success") is False or errors:
            for e in errors if isinstance(errors, list) else []:
                code = e.get("code") if isinstance(e, dict) else None
                try:
                    if code is not None and int(code) in _OVERLOAD_D1_ERROR_CODES:
                        raise D1OverloadError(f"Ops D1 REST overload code={int(code)} (0 retries)")
                except (TypeError, ValueError):
                    pass
            raise GapReloadError("Ops D1 REST query failed")
        result_list = data.get("result") or []
        if not result_list or not isinstance(result_list[0], dict):
            return {"success": True, "meta": {"changes": 0}, "results": []}
        stmt = result_list[0]
        if stmt.get("success") is False:
            raise GapReloadError("Ops D1 REST statement success=false")
        return {
            "success": True,
            "meta": dict(stmt.get("meta") or {}),
            "results": list(stmt.get("results") or []),
        }

    def query(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        return list(self._run_statement(sql, params).get("results") or [])

    def execute(self, sql: str, params: list[Any] | None = None) -> dict[str, Any]:
        return self._run_statement(sql, params)


def build_ops_outbox_store(
    *,
    ops_sqlite: Path | None = None,
    local_mode: bool = False,
    account_id: str = "",
    database_id: str = "",
    api_token: str = "",
    opener: Callable[..., Any] | None = None,
) -> OutboxStoreProtocol:
    """N4 + F2: Construct single-owner `#748` `OpsD1OutboxStore` (refuses `--ops-sqlite` in non-local mode)."""
    if not local_mode and ops_sqlite is not None:
        err = GapReloadError(
            "REFUSED: --ops-sqlite is forbidden in production (non-local) mode; "
            "use live ops D1 via CF_ACCOUNT_ID + CF_D1_OPS_DB_ID + CF_API_TOKEN (F2)"
        )
        err.exit_code = EXIT_REFUSED
        raise err

    pg_outbox = _load_pg_mirror_outbox()
    if ops_sqlite is not None:
        conn = sqlite3.connect(str(ops_sqlite), timeout=30.0)
        return pg_outbox.OpsD1OutboxStore(executor=pg_outbox.SqliteOpsD1Executor(conn))

    executor = CloudflareRestOpsD1Executor(
        account_id=account_id,
        database_id=database_id,
        api_token=api_token,
        opener=opener,
    )
    return pg_outbox.OpsD1OutboxStore(executor=executor)


def build_production_catchup_runner(
    *,
    dsn: str = "",
    connect_kwargs: dict[str, Any] | None = None,
    ops_store: OutboxStoreProtocol,
    source_sqlite: Path | None = None,
    schema_name: str = "learning",
    hmac_keys: Sequence[bytes | str] | None = None,
    table_catalog: Mapping[str, Any] | None = None,
    require_overrides: bool = True,
    skip_advisory_lock: bool = False,
    now_utc_fn: Callable[[], dt.datetime] | None = None,
) -> Callable[[dict[str, Any]], dict[str, Any]]:
    """N4 / SPEC §11-8 / §13-5: Build production `catchup_runner` delegating to `#748` `pg_mirror.catchup.run`.

    When invoked from inside `gap_reload_learning.py` (which already holds PG advisory lock
    `5810014` on its dedicated lock connection per SPEC §13-5), set `skip_advisory_lock=True`
    so the tail pass executes under the already-held lock without self-skipping.
    """
    formal_ck: dict[str, Any] | None = None
    if connect_kwargs is not None:
        if (dsn or "").strip():
            raise DsnSecurityError("REFUSED: cannot combine formal connect_kwargs with a PG DSN")
        try:
            formal_ck = fpc.validate_formal_connect_kwargs(connect_kwargs)
        except RuntimeError as exc:
            raise DsnSecurityError(str(exc)) from None
    else:
        validate_safe_pg_dsn(dsn)
    pg_catchup = _load_pg_mirror_catchup()
    pg_mac = _load_pg_mirror_mac()
    pg_d1_reader = _load_pg_mirror_d1_reader()

    resolved_keys = tuple(hmac_keys) if hmac_keys is not None else tuple(pg_mac.load_hmac_keys())

    def _runner(payload: dict[str, Any]) -> dict[str, Any]:
        import psycopg  # type: ignore

        body = dict(payload or {})
        body.setdefault("max_batch", 100)
        sqlite_conn = None
        if source_sqlite is not None:
            sqlite_conn = sqlite3.connect(str(source_sqlite), timeout=30.0)
            learning_reader = pg_d1_reader.SqliteLearningD1Reader(sqlite_conn)
        else:
            learning_reader = pg_d1_reader.RemoteLearningD1Reader()

        def _connect_pg() -> Any:
            if formal_ck is not None:
                return psycopg.connect(**formal_ck)
            return psycopg.connect(dsn)

        pg_conn = _connect_pg()
        try:
            extra_deps: dict[str, Any] = {
                "outbox_store": ops_store,
                "pg_conn": pg_conn,
                "apply_conn_factory": _connect_pg,
                "hmac_keys": resolved_keys,
                "learning_reader": learning_reader,
                "learning_schema": schema_name,
                "mirror_schema": MIRROR_SCHEMA,
                "require_overrides": require_overrides,
            }
            if skip_advisory_lock:
                extra_deps["advisory_lock_key"] = None
            if table_catalog is not None:
                extra_deps["table_catalog"] = table_catalog
            if now_utc_fn is not None:
                extra_deps["now_utc"] = now_utc_fn()
            return pg_catchup.run(body, **extra_deps)
        finally:
            try:
                pg_conn.close()
            except Exception:
                pass
            if sqlite_conn is not None:
                try:
                    sqlite_conn.close()
                except Exception:
                    pass

    return _runner


def _normalize_outbox_entry(entry: Any) -> dict[str, Any]:
    """Normalize `#748` `OutboxEntry` dataclass (or test dict) into a uniform view."""
    if isinstance(entry, Mapping):
        raw_tables = entry.get("tables")
        if raw_tables is None and entry.get("tables_json") is not None:
            try:
                raw_tables = json.loads(entry["tables_json"] or "[]")
            except Exception:
                raw_tables = []
        raw_keys = entry.get("keys")
        if raw_keys is None and entry.get("keys_json") is not None:
            try:
                raw_keys = json.loads(entry["keys_json"] or "[]")
            except Exception:
                raw_keys = None
        return {
            "flush_id": str(entry.get("flush_id") or ""),
            "domain": str(entry.get("domain") or "learning"),
            "source": str(entry.get("source") or ""),
            "kind": str(entry.get("kind") or ""),
            "tables": [str(t) for t in (raw_tables or []) if str(t).strip()],
            "keys": list(raw_keys) if isinstance(raw_keys, list) else None,
            "error_class": str(entry.get("error_class") or ""),
            "state": str(entry.get("state") or "pending"),
            "created_at": str(entry.get("created_at") or ""),
            "malformed_reason": entry.get("malformed_reason"),
        }
    return {
        "flush_id": str(getattr(entry, "flush_id", "") or ""),
        "domain": str(getattr(entry, "domain", "learning") or "learning"),
        "source": str(getattr(entry, "source", "") or ""),
        "kind": str(getattr(entry, "kind", "") or ""),
        "tables": [str(t) for t in (getattr(entry, "tables", None) or []) if str(t).strip()],
        "keys": list(getattr(entry, "keys")) if isinstance(getattr(entry, "keys", None), list) else None,
        "error_class": str(getattr(entry, "error_class", "") or ""),
        "state": str(getattr(entry, "state", "pending") or "pending"),
        "created_at": str(getattr(entry, "created_at", "") or ""),
        "malformed_reason": getattr(entry, "malformed_reason", None),
    }


def list_ops_needs_weekend_reload(
    ops_store: OutboxStoreProtocol | None,
    *,
    limit: int = 500,
) -> list[dict[str, Any]]:
    """K3 / S1 (SPEC §14-2 / §15-3): List learning ops outbox entries escalated to `needs_weekend_reload`.

    PG `sv_mirror.reconcile_queue_v1` is the single source of truth for `needs_weekend_reload`
    (SPEC §15-3). For backwards compatibility and outbox cleanup on reload, this helper queries
    `#748` `OutboxStore.list_weekend_reload(limit=limit)` directly (ZERO private `_exec` access
    or hand-rolled outbox SQL) and delegates mutations strictly to `ops_store.mark(...)`.
    """
    if ops_store is None:
        return []
    seen: dict[str, dict[str, Any]] = {}

    if hasattr(ops_store, "list_weekend_reload"):
        for raw in ops_store.list_weekend_reload(limit=limit):  # type: ignore[attr-defined]
            e = _normalize_outbox_entry(raw)
            if e["domain"] == "learning" and e["flush_id"]:
                seen[e["flush_id"]] = e
    elif hasattr(ops_store, "_headers") and isinstance(getattr(ops_store, "_headers"), dict):
        for raw in getattr(ops_store, "_headers").values():
            e = _normalize_outbox_entry(raw)
            if (
                e["domain"] == "learning"
                and e["state"] in ("dirty_recorded", "pending")
                and e["error_class"] == "needs_weekend_reload"
                and e["flush_id"]
            ):
                seen[e["flush_id"]] = e

    for raw in ops_store.list_pending(limit=limit):
        e = _normalize_outbox_entry(raw)
        if (
            e["domain"] == "learning"
            and e["error_class"] == "needs_weekend_reload"
            and e["flush_id"]
            and e["flush_id"] not in seen
        ):
            seen[e["flush_id"]] = e

    return sorted(seen.values(), key=lambda x: (x["created_at"], x["flush_id"]))


def _enqueue_abort_table_dirty(
    ops_store: OutboxStoreProtocol,
    tables: Sequence[str],
    *,
    source: str,
    error_class: str,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> str:
    """Record an abort `table_dirty` marker via `#748` `OutboxStore.put(...)`."""
    cleaned = sorted({str(t).strip() for t in tables if str(t).strip()})
    now_dt = now_fn().astimezone(dt.timezone.utc)
    fid = f"gap-dirty-{now_dt.strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:8]}"
    created_at = utc_now_d1(lambda: now_dt)
    try:
        pg_outbox = _load_pg_mirror_outbox()
        entry = pg_outbox.OutboxEntry(
            flush_id=fid,
            domain="learning",
            source=source,
            kind="table_dirty",
            tables=cleaned,
            keys=None,
            entry_count=max(1, len(cleaned)),
            payload_parts=0,
            payload_mac=None,
            error_class=error_class,
            state="pending",
            attempts=0,
            created_at=created_at,
        )
    except GapReloadError:
        # Standalone unit-test mode without #748 package: pass simple attribute object matching OutboxEntry
        from types import SimpleNamespace

        entry = SimpleNamespace(
            flush_id=fid,
            domain="learning",
            source=source,
            kind="table_dirty",
            tables=cleaned,
            keys=None,
            entry_count=max(1, len(cleaned)),
            payload_parts=0,
            payload_mac=None,
            error_class=error_class,
            state="pending",
            attempts=0,
            created_at=created_at,
            last_attempt_at=None,
            resolved_at=None,
            malformed_reason=None,
        )
    ops_store.put(entry)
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


# NOTE (SPEC §11-8 / N4): Full-table D1 re-read reconcile has been removed.
# Post-capture `payload` and `table_dirty` outbox entries MUST delegate to
# S1-4 `#748` `pg_mirror.catchup.run` (`catchup_runner`).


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

        # 2. K4 (SPEC §14-3): Verify EVERY table's capture trigger is STILL present inside the exclusive lock
        #    BEFORE dropping triggers or running TRUNCATE+COPY! If any disappeared, abort fail-closed.
        if capture is not None:
            capture.assert_capture_present_in_tx(cur, group_tables)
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


class OutboxTableTracker:
    """N1 (SPEC §11-9): Per-`(flush_id, table)` outbox completion tracker across FK groups.

    Guarantees an outbox entry is NEVER marked `reconciled` until EVERY table listed
    in its `tables_json` has either:
      (a) been reloaded in this run with `export_started_at[t] > entry.created_at`, OR
      (b) been explicitly reconciled for this `flush_id`.
    Partially satisfied cross-group entries remain `pending` with completed groups/tables recorded.
    """

    def __init__(self) -> None:
        self.table_export_started_at: dict[str, dt.datetime] = {}
        self.entry_tables: dict[str, set[str]] = {}
        self.completed_tables: dict[str, set[str]] = defaultdict(set)
        self.completed_groups: dict[str, set[int]] = defaultdict(set)
        self.marked_reconciled: set[str] = set()

    def register_entry(self, entry: dict[str, Any]) -> None:
        fid = entry["flush_id"]
        tbls = set(entry["tables"])
        if fid not in self.entry_tables:
            self.entry_tables[fid] = tbls
        else:
            self.entry_tables[fid].update(tbls)

    def mark_table_done(self, flush_id: str, table: str, *, group_idx: int | None = None) -> None:
        self.completed_tables[flush_id].add(table)
        if group_idx is not None:
            self.completed_groups[flush_id].add(group_idx)

    def refresh_superseded(self, entry: dict[str, Any]) -> set[str]:
        """Mark any table whose export started strictly AFTER `entry.created_at` as satisfied."""
        fid = entry["flush_id"]
        self.register_entry(entry)
        created_ts = _parse_ts_safe(entry.get("created_at"))
        newly_done: set[str] = set()
        if created_ts is None:
            return newly_done
        for t in self.entry_tables[fid]:
            exp_ts = self.table_export_started_at.get(t)
            if exp_ts is not None and exp_ts > created_ts and t not in self.completed_tables[fid]:
                self.completed_tables[fid].add(t)
                newly_done.add(t)
        return newly_done

    def is_fully_covered(self, flush_id: str) -> bool:
        req = self.entry_tables.get(flush_id)
        if not req:
            return False
        return req.issubset(self.completed_tables.get(flush_id, set()))

    def uncovered_tables(self, flush_id: str) -> set[str]:
        req = self.entry_tables.get(flush_id, set())
        return req - self.completed_tables.get(flush_id, set())

    def to_summary(self) -> dict[str, Any]:
        partial: dict[str, dict[str, Any]] = {}
        for fid, req in sorted(self.entry_tables.items()):
            if fid in self.marked_reconciled:
                continue
            done = sorted(self.completed_tables.get(fid, set()))
            rem = sorted(req - self.completed_tables.get(fid, set()))
            partial[fid] = {
                "completed_tables": done,
                "remaining_tables": rem,
                "completed_groups": sorted(self.completed_groups.get(fid, set())),
            }
        return {
            "tracked_entries": len(self.entry_tables),
            "marked_reconciled_count": len(self.marked_reconciled),
            "partial_pending": partial,
        }


def _apply_key_ops_in_pg(
    conn: Any,
    *,
    source: SourceQueryBackend,
    schema: str,
    ordered_tables: list[str],
    all_tables: dict[str, dict[str, Any]],
    approved_actions: dict[tuple[str, str], set[str]],
    pending_key_ops: dict[str, list[dict[str, Any]]],
    pg_queue_ids_by_table: dict[str, list[Any]] | None = None,
) -> dict[str, dict[str, Any]]:
    """Fetch authoritative D1 rows for pending keys and apply upserts (parent->child) / deletes (child->parent)."""
    m_schema = _safe_ident(MIRROR_SCHEMA)
    q_schema = _safe_ident(schema)
    stats: dict[str, dict[str, Any]] = {
        t: {"reconciled_keys": 0, "reconciled_pg_queue": 0, "verified_keys": []}
        for t in ordered_tables
    }

    upserts_by_table: dict[str, list[tuple[dict[str, Any], dict[str, Any]]]] = {t: [] for t in ordered_tables}
    deletes_by_table: dict[str, list[dict[str, Any]]] = {t: [] for t in ordered_tables}
    for tname in ordered_tables:
        tmeta = all_tables[tname]
        seen_keys: set[str] = set()
        for pk_dict in pending_key_ops.get(tname, ()):
            k_sig = json.dumps(pk_dict, sort_keys=True, default=str)
            if k_sig in seen_keys:
                continue
            seen_keys.add(k_sig)
            d1_row = _fetch_d1_row_by_key(source, tmeta, pk_dict)
            stats[tname]["verified_keys"].append(pk_dict)
            if d1_row is None:
                deletes_by_table[tname].append(pk_dict)
            else:
                upserts_by_table[tname].append((pk_dict, d1_row))

    has_any_pg_write = any(upserts_by_table[t] or deletes_by_table[t] for t in ordered_tables)
    has_any_queue = bool(pg_queue_ids_by_table and any(pg_queue_ids_by_table.get(t) for t in ordered_tables))

    with conn.cursor() as cur:
        disabled_triggers: list[str] = []
        pg_meta_by_table: dict[str, tuple[dict[str, str], dict[str, bool]]] = {}
        if has_any_pg_write:
            for tname in ordered_tables:
                if not (upserts_by_table[tname] or deletes_by_table[tname]):
                    continue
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

            # Upserts parent-before-child (FK safe)
            for tname in ordered_tables:
                if not upserts_by_table[tname]:
                    continue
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
                    stats[tname]["reconciled_keys"] += 1

            # Deletes child-before-parent (FK safe)
            for tname in reversed(ordered_tables):
                if not deletes_by_table[tname]:
                    continue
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
                    stats[tname]["reconciled_keys"] += 1

        if has_any_queue and pg_queue_ids_by_table is not None:
            for tname in ordered_tables:
                q_ids = pg_queue_ids_by_table.get(tname) or []
                if q_ids:
                    cur.execute(
                        f"UPDATE {m_schema}.reconcile_queue_v1 SET state = 'reconciled' WHERE id = ANY(%s)",
                        (q_ids,),
                    )
                    stats[tname]["reconciled_pg_queue"] = len(q_ids)

        for tname in disabled_triggers:
            cur.execute(f"ALTER TABLE {q_schema}.{_safe_ident(tname)} ENABLE TRIGGER USER")

        for tname in ordered_tables:
            if stats[tname]["reconciled_keys"] > 0 and tname in pg_meta_by_table:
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
            stats[tname]["post_reconcile_pg_rows"] = int(cur.fetchone()[0])

    conn.commit()
    return stats


def _reconcile_fk_group_dirty_items(
    conn: Any,
    *,
    source: SourceQueryBackend,
    ops_store: OutboxStoreProtocol | None,
    tracker: OutboxTableTracker,
    group_idx: int,
    schema: str,
    group_tables: list[str],
    all_tables: dict[str, dict[str, Any]],
    approved_actions: dict[tuple[str, str], set[str]],
    inflight_timeout_sec: int,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, dict[str, Any]]:
    """Reconcile PG `sv_mirror.reconcile_queue_v1` + per-`(flush_id, table)` ops outbox for one FK group.

    N1 / SPEC §11-9:
      - Reads ops outbox ONCE per group via `#748` `ops_store.list_pending(limit=500)`.
      - Tracks completion per `(flush_id, table)`: marks `reconciled` ONLY when EVERY table
        in `tables_json` is satisfied; partially satisfied cross-group entries remain `pending`.
      - Leaves post-capture `payload` and `table_dirty` entries `pending` for the cross-group
        tail pass (`#748` `pg_mirror.catchup.run`), NEVER doing full-table D1 re-read (N4 / §11-8).
    """
    now_utc = now_fn().astimezone(dt.timezone.utc)
    now_d1 = utc_now_d1(now_fn)
    m_schema = _safe_ident(MIRROR_SCHEMA)
    group_set = set(group_tables)

    per_table_stats: dict[str, dict[str, Any]] = {
        t: {
            "reconciled_keys": 0,
            "deferred_to_catchup_outbox": 0,
            "superseded_pre_capture_outbox": 0,
            "skipped_active_inflight": 0,
            "reconciled_pg_queue": 0,
            "verified_keys": [],
        }
        for t in group_tables
    }

    pending_key_ops: dict[str, list[dict[str, Any]]] = {t: [] for t in group_tables}
    pg_queue_ids_by_table: dict[str, list[Any]] = {t: [] for t in group_tables}
    reconciled_key_pairs: list[tuple[str, str]] = []
    candidate_entries_by_fid: dict[str, dict[str, Any]] = {}

    # 1. Inspect ops outbox entries ONCE for this group (using #748 OutboxStore.list_pending)
    if ops_store is not None:
        raw_pending = ops_store.list_pending(limit=500)
        for raw_entry in raw_pending:
            entry = _normalize_outbox_entry(raw_entry)
            if entry["domain"] != "learning" or entry.get("malformed_reason") is not None:
                continue
            entry_tables = set(entry["tables"])
            overlap = sorted(entry_tables & group_set)
            if not overlap:
                continue
            fid = entry["flush_id"]
            if _is_active_inflight(entry, now_utc=now_utc, inflight_timeout_sec=inflight_timeout_sec):
                for tname in overlap:
                    per_table_stats[tname]["skipped_active_inflight"] += 1
                continue

            tracker.register_entry(entry)
            newly_superseded = tracker.refresh_superseded(entry)
            candidate_entries_by_fid[fid] = entry

            kind = entry["kind"]
            for tname in overlap:
                if tname in newly_superseded or tname in tracker.completed_tables.get(fid, set()):
                    if tname in newly_superseded:
                        per_table_stats[tname]["superseded_pre_capture_outbox"] += 1
                    tracker.completed_groups[fid].add(group_idx)
                    continue

                if kind == "key_dirty":
                    raw_keys = entry.get("keys") or []
                    for item in raw_keys:
                        if isinstance(item, dict) and str(item.get("table") or "") == tname:
                            pk_dict = item.get("pk")
                            if not isinstance(pk_dict, dict):
                                raise GapReloadError(f"Invalid key_dirty pk payload on {tname}")
                            pending_key_ops[tname].append(pk_dict)
                    reconciled_key_pairs.append((fid, tname))
                elif kind in ("payload", "table_dirty"):
                    # N4 / SPEC §11-8: Do NOT substitute full-table re-read; leave pending for #748 catch-up tail pass!
                    per_table_stats[tname]["deferred_to_catchup_outbox"] += 1

    # 2. Inspect PG sv_mirror.reconcile_queue_v1 pending entries for this group (from PgTriggerDirtyCapture)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1
              FROM information_schema.tables
             WHERE table_schema = %s AND table_name = 'reconcile_queue_v1'
            """,
            (MIRROR_SCHEMA,),
        )
        if cur.fetchone() is not None:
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
                    if key_json:
                        pk_obj = json.loads(key_json) if isinstance(key_json, str) else key_json
                        if isinstance(pk_obj, dict):
                            pg_queue_ids_by_table[tname].append(q_id)
                            pending_key_ops[tname].append(pk_obj)
                        # Non-dict / NULL key_json stays pending in PG queue for #748 catch-up tail pass

    # 3. Apply key ops & PG queue reconciliation in FK-safe order and COMMIT PG!
    pg_stats = _apply_key_ops_in_pg(
        conn,
        source=source,
        schema=schema,
        ordered_tables=group_tables,
        all_tables=all_tables,
        approved_actions=approved_actions,
        pending_key_ops=pending_key_ops,
        pg_queue_ids_by_table=pg_queue_ids_by_table,
    )
    for tname in group_tables:
        per_table_stats[tname]["reconciled_keys"] = pg_stats[tname]["reconciled_keys"]
        per_table_stats[tname]["reconciled_pg_queue"] = pg_stats[tname]["reconciled_pg_queue"]
        per_table_stats[tname]["verified_keys"] = pg_stats[tname]["verified_keys"]
        per_table_stats[tname]["post_reconcile_pg_rows"] = pg_stats[tname]["post_reconcile_pg_rows"]

    # 4. ONLY AFTER PG COMMIT: record completed (flush_id, table) and mark reconciled ONLY if 100% of tables_json done!
    for fid, tname in reconciled_key_pairs:
        tracker.mark_table_done(fid, tname, group_idx=group_idx)

    if ops_store is not None:
        for fid in candidate_entries_by_fid:
            if fid not in tracker.marked_reconciled and tracker.is_fully_covered(fid):
                ops_store.mark(fid, state="reconciled", resolved_at=now_d1, delete_parts=True)
                tracker.marked_reconciled.add(fid)

    return per_table_stats


def _run_cross_group_tail_pass(
    conn: Any,
    *,
    run_id: str,
    source: SourceQueryBackend,
    ops_store: OutboxStoreProtocol | None,
    tracker: OutboxTableTracker,
    schema: str,
    reloaded_order: list[str],
    all_tables: dict[str, dict[str, Any]],
    approved_actions: dict[tuple[str, str], set[str]],
    per_table: dict[str, dict[str, Any]],
    inflight_timeout_sec: int,
    local_mode: bool,
    catchup_runner: Callable[[dict[str, Any]], dict[str, Any]] | None,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, Any]:
    """N1 + N4 (SPEC §11-8 / §11-9): Cross-group tail pass after the last FK group finishes.

    - Re-evaluates per-table export timestamps for any pending multi-group outbox entries.
    - Reconciles remaining uncovered `key_dirty` tables (within `reloaded_order`) in global FK order.
    - Delegates any remaining uncovered `payload` / `table_dirty` outbox entries (or NULL-key
      PG `reconcile_queue_v1` rows) to `#748` `catchup_runner` (`pg_mirror.catchup.run`).
    - Re-runs L0 verification on every table modified during the tail pass so `diff_count`
      always reflects final PG state.
    """
    now_utc = now_fn().astimezone(dt.timezone.utc)
    now_d1 = utc_now_d1(now_fn)
    reloaded_set = set(reloaded_order)
    m_schema = _safe_ident(MIRROR_SCHEMA)

    touched_tables: set[str] = set()
    tail_key_ops: dict[str, list[dict[str, Any]]] = defaultdict(list)
    tail_key_pairs: list[tuple[str, str]] = []
    tail_key_fids: set[str] = set()
    needs_catchup_fids: list[str] = []
    needs_catchup_tables: set[str] = set()

    if ops_store is not None:
        raw_pending = ops_store.list_pending(limit=500)
        for raw_entry in raw_pending:
            entry = _normalize_outbox_entry(raw_entry)
            if entry["domain"] != "learning" or entry.get("malformed_reason") is not None:
                continue
            if _is_active_inflight(entry, now_utc=now_utc, inflight_timeout_sec=inflight_timeout_sec):
                continue
            fid = entry["flush_id"]
            tracker.register_entry(entry)
            tracker.refresh_superseded(entry)
            if tracker.is_fully_covered(fid):
                if fid not in tracker.marked_reconciled:
                    ops_store.mark(fid, state="reconciled", resolved_at=now_d1, delete_parts=True)
                    tracker.marked_reconciled.add(fid)
                continue

            uncovered = tracker.uncovered_tables(fid)
            uncovered_reloaded = sorted(uncovered & reloaded_set)
            if not uncovered_reloaded:
                # Entry only touches tables outside this partial run -> leave pending!
                continue

            kind = entry["kind"]
            if kind == "key_dirty":
                raw_keys = entry.get("keys") or []
                for tname in uncovered_reloaded:
                    for item in raw_keys:
                        if isinstance(item, dict) and str(item.get("table") or "") == tname:
                            pk_dict = item.get("pk")
                            if not isinstance(pk_dict, dict):
                                raise GapReloadError(f"Invalid key_dirty pk payload on {tname} in tail pass")
                            tail_key_ops[tname].append(pk_dict)
                    tail_key_pairs.append((fid, tname))
                    touched_tables.add(tname)
                tail_key_fids.add(fid)
            elif kind in ("payload", "table_dirty"):
                needs_catchup_fids.append(fid)
                needs_catchup_tables.update(uncovered_reloaded)

    # Check if any PG reconcile_queue_v1 rows remain pending for reloaded tables
    pg_queue_pending = 0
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
        if has_pg_queue and reloaded_order:
            cur.execute(
                f"""
                SELECT COUNT(*)
                  FROM {m_schema}.reconcile_queue_v1
                 WHERE state = 'pending' AND table_name = ANY(%s)
                """,
                (reloaded_order,),
            )
            pg_queue_pending = int(cur.fetchone()[0])

    # 1. Apply cross-group `key_dirty` reconciliations in FK-safe order (reloaded_order preserves parent->child within each FK group)
    tail_key_reconciled_rows = 0
    tail_verified_keys_by_table: dict[str, list[dict[str, Any]]] = defaultdict(list)
    if tail_key_pairs:
        ordered_key_tables = [t for t in reloaded_order if t in touched_tables]
        pg_stats = _apply_key_ops_in_pg(
            conn,
            source=source,
            schema=schema,
            ordered_tables=ordered_key_tables,
            all_tables=all_tables,
            approved_actions=approved_actions,
            pending_key_ops=tail_key_ops,
        )
        for tname in ordered_key_tables:
            tail_key_reconciled_rows += int(pg_stats[tname]["reconciled_keys"])
            tail_verified_keys_by_table[tname].extend(pg_stats[tname]["verified_keys"])
            per_table[tname]["reconciled_keys"] = (
                int(per_table[tname].get("reconciled_keys", 0)) + int(pg_stats[tname]["reconciled_keys"])
            )
            per_table[tname]["post_reconcile_pg_rows"] = pg_stats[tname]["post_reconcile_pg_rows"]

        for fid, tname in tail_key_pairs:
            tracker.mark_table_done(fid, tname)
        if ops_store is not None:
            for fid in sorted(tail_key_fids):
                if fid not in tracker.marked_reconciled and tracker.is_fully_covered(fid):
                    ops_store.mark(fid, state="reconciled", resolved_at=now_d1, delete_parts=True)
                    tracker.marked_reconciled.add(fid)

    # 2. Delegate pending `payload` / `table_dirty` / PG reconcile_queue_v1 rows to #748 catchup_runner (SPEC §11-8 / N4!)
    catchup_runs: list[dict[str, Any]] = []
    catchup_reconciled_rows = 0
    if needs_catchup_fids or pg_queue_pending > 0:
        if catchup_runner is None:
            err = GapReloadError(
                "REFUSED: Pending payload/table_dirty outbox or PG reconcile_queue_v1 entries require "
                "`catchup_runner` (#748 pg_mirror.catchup.run); full-table re-read fallback is forbidden (N4 / SPEC §11-8)"
            )
            err.exit_code = EXIT_REFUSED
            raise err

        for pass_no in range(1, MAX_CATCHUP_TAIL_PASSES + 1):
            res = catchup_runner(
                {
                    "trigger_id": f"gap-reload:{run_id}:tail-{pass_no}",
                    "max_batch": 200,
                }
            )
            if not isinstance(res, Mapping):
                raise GapReloadError(f"CATCHUP_RUNNER_FAILED: unexpected non-dict response on pass {pass_no}")
            catchup_runs.append(dict(res))
            if str(res.get("status") or "").lower() != "ok":
                raise GapReloadError(
                    f"CATCHUP_RUNNER_FAILED: #748 catch-up returned status={res.get('status')!r} "
                    f"error_class={res.get('error_class')!r}"
                )
            wk_tables = list(res.get("weekend_reload_required_tables") or [])
            if wk_tables:
                raise GapReloadError(
                    f"CATCHUP_WEEKEND_RELOAD_REQUIRED: #748 catch-up flagged tables {wk_tables}"
                )
            pass_rows = (
                int(res.get("replayed") or 0)
                + int(res.get("reconciled") or 0)
                + int(res.get("reconcile_queue_processed") or 0)
                + int(res.get("table_dirty_processed") or 0)
            )
            catchup_reconciled_rows += pass_rows

            # Check whether any non-inflight reloaded-table entries still remain pending
            rem_fids: list[str] = []
            if ops_store is not None:
                for raw_e in ops_store.list_pending(limit=500):
                    e = _normalize_outbox_entry(raw_e)
                    if e["domain"] != "learning" or e.get("malformed_reason") is not None:
                        continue
                    if _is_active_inflight(e, now_utc=now_utc, inflight_timeout_sec=inflight_timeout_sec):
                        continue
                    if set(e["tables"]) & reloaded_set:
                        rem_fids.append(e["flush_id"])
            rem_pg_q = 0
            if has_pg_queue and reloaded_order:
                with conn.cursor() as cur:
                    cur.execute(
                        f"SELECT COUNT(*) FROM {m_schema}.reconcile_queue_v1 WHERE state = 'pending' AND table_name = ANY(%s)",
                        (reloaded_order,),
                    )
                    rem_pg_q = int(cur.fetchone()[0])

            if not rem_fids and rem_pg_q == 0:
                break
            if res.get("trading_hours_deferred"):
                raise GapReloadError(
                    "CATCHUP_DEFERRED_TRADING_HOURS: #748 catch-up deferred D1 reads during TW trading hours "
                    f"with {len(rem_fids)} outbox and {rem_pg_q} reconcile_queue_v1 item(s) still pending"
                )
            if pass_rows == 0:
                raise GapReloadError(
                    f"CATCHUP_NO_PROGRESS: #748 catch-up made 0 progress with {len(rem_fids)} outbox "
                    f"and {rem_pg_q} reconcile_queue_v1 item(s) still pending"
                )
        else:
            # Exhausted MAX_CATCHUP_TAIL_PASSES without draining all pending items -> fail closed!
            raise GapReloadError(
                f"CATCHUP_UNCONVERGED: pending outbox/reconcile_queue items did not drain within "
                f"{MAX_CATCHUP_TAIL_PASSES} passes"
            )

        # Track catchup-resolved flush IDs and mark tables for final L0 re-verification
        for fid in needs_catchup_fids:
            if ops_store is not None:
                cur_entry = ops_store.get(fid)
                if cur_entry is not None and _normalize_outbox_entry(cur_entry)["state"] != "pending":
                    tracker.marked_reconciled.add(fid)
        touched_tables.update(needs_catchup_tables)

    # 3. Re-verify L0 on every table touched during the tail pass so diff_count reflects final PG state!
    for tname in sorted(touched_tables):
        tmeta = all_tables[tname]
        l0 = _verify_table_post_reload_l0(
            conn,
            source=source,
            schema=schema,
            table_meta=tmeta,
            reconciled_keys=tail_verified_keys_by_table.get(tname, []),
            approved_actions=approved_actions,
            copied_rows=int(per_table[tname].get("copied_rows", 0)),
            local_mode=local_mode,
        )
        per_table[tname]["l0_verify"] = l0
        per_table[tname]["diff_count"] = l0["diff_count"]
        per_table[tname]["status"] = "OK" if l0["diff_count"] == 0 else "DIFF"
        per_table[tname]["post_reconcile_pg_rows"] = l0["pg_rows"]

    return {
        "tail_key_reconciled_rows": tail_key_reconciled_rows,
        "catchup_reconciled_rows": catchup_reconciled_rows,
        "catchup_runs": catchup_runs,
        "tables_reverified": sorted(touched_tables),
    }


def _pg_query_active_reload_pending_in_conn(conn: Any) -> dict[str, Any] | None:
    """K2 (SPEC §14-1): Read active `__reload_pending__` marker from PG `sv_mirror.parity_runs_v1`."""
    m_schema = _safe_ident(MIRROR_SCHEMA)
    latest_pending: dict[str, Any] | None = None
    latest_pending_ts: dt.datetime | None = None
    latest_cleared_ts: dt.datetime | None = None
    latest_kill_ts: dt.datetime | None = None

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
            return None
        cur.execute(
            f"""
            SELECT run_id, metrics_json
              FROM {m_schema}.parity_runs_v1
             WHERE table_name IN ('__reload_pending__', '__kill_switch__')
             ORDER BY run_date DESC, run_id DESC
            """
        )
        for run_id, metrics_raw in cur.fetchall():
            metrics = json.loads(metrics_raw) if isinstance(metrics_raw, str) else (metrics_raw or {})
            if not isinstance(metrics, dict):
                continue
            ev = str(metrics.get("event") or "").strip().lower()
            if ev == "reload_pending":
                raw_enable = metrics.get("enable_at")
                ts = _parse_ts_safe(raw_enable)
                if ts is None:
                    err = GapReloadError(
                        f"REFUSED: Active reload_pending row {run_id!r} in PG is missing valid enable_at (K2 / SPEC §14-1)"
                    )
                    err.exit_code = EXIT_REFUSED
                    raise err
                if latest_pending_ts is None or ts > latest_pending_ts:
                    latest_pending_ts = ts
                    latest_pending = {
                        "run_id": str(run_id),
                        "enable_at": ts.isoformat().replace("+00:00", "Z"),
                        "enable_at_dt": ts,
                        "last_kill_at": metrics.get("last_kill_at"),
                        "release_ref": metrics.get("release_ref"),
                    }
            elif ev == "reload_pending_cleared" and metrics.get("cleared_at"):
                ts = _parse_ts_safe(metrics["cleared_at"])
                if ts is not None and (latest_cleared_ts is None or ts > latest_cleared_ts):
                    latest_cleared_ts = ts
            elif ev == "kill_switch" and metrics.get("killed_at"):
                ts = _parse_ts_safe(metrics["killed_at"])
                if ts is not None and (latest_kill_ts is None or ts > latest_kill_ts):
                    latest_kill_ts = ts

    if latest_pending is None or latest_pending_ts is None:
        return None
    if latest_cleared_ts is not None and latest_cleared_ts >= latest_pending_ts:
        return None
    if latest_kill_ts is not None and latest_kill_ts >= latest_pending_ts:
        return None
    return latest_pending


def _assert_advisory_lock_still_held(lock_conn: Any) -> None:
    """CR r4 Suggestion #4: Verify dedicated lock connection is still alive and holds advisory lock 5810014."""
    with lock_conn.cursor() as lcur:
        lcur.execute(
            """
            SELECT 1
              FROM pg_locks
             WHERE locktype = 'advisory'
               AND granted
               AND pid = pg_backend_pid()
               AND ((classid::bigint << 32) | (objid::bigint & 4294967295)) = %s
             LIMIT 1
            """,
            (GAP_RELOAD_ADVISORY_LOCK_KEY,),
        )
        if lcur.fetchone() is None:
            err = GapReloadError(
                f"REFUSED: PG advisory lock {GAP_RELOAD_ADVISORY_LOCK_KEY} was lost mid-reload; aborting fail-closed (SPEC §13-5)"
            )
            err.exit_code = EXIT_REFUSED
            raise err


def _clear_needs_weekend_reload_after_reload(
    conn: Any,
    *,
    ops_store: OutboxStoreProtocol | None,
    tracker: OutboxTableTracker,
    per_table: Mapping[str, Mapping[str, Any]],
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, int]:
    """K3 (SPEC §14-2): Mark pre-export `needs_weekend_reload` rows as `reconciled` for cleanly reloaded tables."""
    m_schema = _safe_ident(MIRROR_SCHEMA)
    now_d1 = utc_now_d1(now_fn)
    clean_tables = {
        t
        for t, info in per_table.items()
        if int(info.get("diff_count", 1)) == 0 and t in tracker.table_export_started_at
    }
    cleared_pg = 0
    cleared_outbox = 0

    if clean_tables:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                  FROM information_schema.tables
                 WHERE table_schema = %s AND table_name = 'reconcile_queue_v1'
                """,
                (MIRROR_SCHEMA,),
            )
            if cur.fetchone() is not None:
                ids_to_clear: list[Any] = []
                for tname in sorted(clean_tables):
                    exp_ts = tracker.table_export_started_at[tname]
                    cur.execute(
                        f"""
                        SELECT id, enqueued_at
                          FROM {m_schema}.reconcile_queue_v1
                         WHERE table_name = %s AND state = 'needs_weekend_reload'
                        """,
                        (tname,),
                    )
                    for q_id, enq_raw in cur.fetchall():
                        enq_ts = _parse_ts_safe(enq_raw)
                        if enq_ts is not None and enq_ts < exp_ts:
                            ids_to_clear.append(q_id)
                if ids_to_clear:
                    cur.execute(
                        f"UPDATE {m_schema}.reconcile_queue_v1 SET state = 'reconciled' WHERE id = ANY(%s)",
                        (ids_to_clear,),
                    )
                    cleared_pg = len(ids_to_clear)
        conn.commit()

    if ops_store is not None and clean_tables:
        for entry in list_ops_needs_weekend_reload(ops_store):
            fid = entry["flush_id"]
            req_tables = set(entry["tables"])
            created_ts = _parse_ts_safe(entry.get("created_at"))
            if not req_tables or created_ts is None:
                continue
            if all(
                t in clean_tables and tracker.table_export_started_at[t] > created_ts
                for t in req_tables
            ):
                ops_store.mark(fid, state="reconciled", resolved_at=now_d1, delete_parts=True)
                tracker.marked_reconciled.add(fid)
                cleared_outbox += 1

    return {
        "cleared_needs_weekend_pg_queue": cleared_pg,
        "cleared_needs_weekend_outbox": cleared_outbox,
    }


def _record_receipt_in_pg(conn: Any, receipt: dict[str, Any]) -> bool:
    """Persist gap_reload receipt (with full tables_reloaded, tables_sha256, catchup_reconciled_rows) in `sv_mirror.parity_runs_v1`."""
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
                        "started_at": receipt["started_at"],
                        "completed_at": receipt["completed_at"],
                        "tables_reloaded": receipt["tables_reloaded"],
                        "tables_sha256": receipt["tables_sha256"],
                        "tables_count": len(receipt["tables_reloaded"]),
                        "target_mode": receipt["target_mode"],
                        "receipt_status": receipt["status"],
                        "catchup_reconciled_rows": int(receipt.get("catchup_reconciled_rows") or 0),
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
    dsn: str = "",
    connect_kwargs: dict[str, Any] | None = None,
    logical_schema: dict[str, Any],
    source: SourceQueryBackend,
    work_dir: Path,
    ops_store: OutboxStoreProtocol | None = None,
    schema_name: str = "learning",
    selected_tables: list[str] | None = None,
    include_fk_dependents: bool = False,
    type_overrides: dict[str, Any] | None = None,
    exclusions: dict[str, Any] | None = None,
    formal_target: bool = False,
    formal_instance: str | None = None,
    formal_db: str | None = None,
    formal_proxy_port: int | None = None,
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
    post_kill: bool = False,
    quiesce_receipt_path: Path | None = None,
    catchup_runner: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    on_before_copy: Callable[[str], None] | None = None,
    on_after_copy: Callable[[str], None] | None = None,
    on_after_group: Callable[[list[str]], None] | None = None,
    require_sslrootcert_exists: bool = False,
    env: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Execute race-free FK-grouped gap reload with real PG dirty-capture, N1 cross-group tracking & L0 verify."""
    # 1. Fail-closed safety guards BEFORE importing psycopg or touching any DB!
    formal_ck: dict[str, Any] | None = None
    secret_values: tuple[str, ...] = ()
    if connect_kwargs is not None:
        if not formal_target:
            raise DsnSecurityError("REFUSED: connect_kwargs are only accepted in --formal-target mode")
        if (dsn or "").strip():
            raise DsnSecurityError("REFUSED: --formal-target cannot be combined with a PG DSN")
        try:
            fpc.assert_formal_env_clean(env)
            formal_ck = fpc.validate_formal_connect_kwargs(connect_kwargs)
            port_to_check = formal_proxy_port if formal_proxy_port is not None else formal_ck["port"]
            lpd.assert_formal_target_args(formal_instance, formal_db, port_to_check)
            if formal_proxy_port is not None and formal_proxy_port != formal_ck["port"]:
                raise RuntimeError("REFUSED: formal_proxy_port mismatches connect_kwargs port")
        except RuntimeError as exc:
            raise DsnSecurityError(str(exc)) from None
        if allow_repo_schema:
            raise GapReloadError("REFUSED: --allow-repo-schema is forbidden in --formal-target mode")
        secret_values = (str(formal_ck["password"]),)
        dsn_info: dict[str, Any] = {
            "transport": "localhost_proxy",
            "dbname": formal_ck["dbname"],
            "sslmode": "local",
            "has_sslrootcert": False,
        }
    else:
        if formal_target and formal_proxy_port is not None and (dsn or "").strip():
            raise DsnSecurityError("REFUSED: --formal-target/--formal-proxy-port cannot be combined with a PG DSN")
        dsn_info = validate_safe_pg_dsn(
            dsn,
            env=env,
            require_sslrootcert_exists=require_sslrootcert_exists,
        )
        if formal_target:
            # Card #932: the formal instance is reachable only through a local cloud-sql-proxy listener.
            if dsn_info["transport"] != "localhost_proxy":
                raise GapReloadError("REFUSED: --formal-target requires a local cloud-sql-proxy DSN (127.0.0.1:<port>)")
            lpd.assert_formal_target_args(formal_instance, formal_db, formal_proxy_port_from_dsn(dsn))
            if allow_repo_schema:
                raise GapReloadError("REFUSED: --allow-repo-schema is forbidden in --formal-target mode")
            if dsn_info["dbname"] and dsn_info["dbname"] != lpd.FORMAL_DB_ALLOWLIST:
                raise GapReloadError(
                    f"REFUSED: --formal-target DSN dbname={dsn_info['dbname']!r} != {lpd.FORMAL_DB_ALLOWLIST!r}"
                )
        else:
            if "test" not in (dsn_info["dbname"] or "").lower():
                raise GapReloadError(
                    f"REFUSED: Non-formal target database {dsn_info['dbname']!r} (transport={dsn_info['transport']}) "
                    "must contain 'test' (pass --formal-target for stockvision formal DB)"
                )

    # F5: Enforce positive non-None rows_read budget in production mode!
    if max_rows_read_budget is not None and max_rows_read_budget <= 0:
        err = GapReloadError(f"REFUSED: --max-rows-read-budget must be > 0, got {max_rows_read_budget}")
        err.exit_code = EXIT_REFUSED
        raise err
    effective_budget = max_rows_read_budget
    if not local_mode:
        if effective_budget is None:
            effective_budget = DEFAULT_MAX_ROWS_READ_BUDGET
        # F2 / N4: Production mode MUST have a real #748 OpsD1OutboxStore!
        if ops_store is None:
            raise GapReloadError(
                "REFUSED: Production gap reload requires #748 ops D1 outbox store "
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
    per_table: dict[str, dict[str, Any]] = {}
    reloaded_order: list[str] = []
    tracker = OutboxTableTracker()

    # SPEC §13-5: Hold dedicated PG session advisory lock 5810014 for the entire gap reload so
    # concurrent #748 pg-mirror-catchup jobs back off (`skipped_reload_in_progress`) and never race.
    lock_conn = None
    lock_held = False
    try:
        lock_conn = psycopg.connect(**formal_ck, autocommit=True) if formal_ck is not None else psycopg.connect(dsn, autocommit=True)
        with lock_conn.cursor() as lcur:
            lcur.execute("SELECT pg_try_advisory_lock(%s)", (GAP_RELOAD_ADVISORY_LOCK_KEY,))
            lrow = lcur.fetchone()
            lock_held = bool(lrow[0]) if lrow else False
        if not lock_held:
            err = GapReloadError(
                f"REFUSED: Could not acquire PG advisory lock {GAP_RELOAD_ADVISORY_LOCK_KEY} — "
                "another gap_reload or #748 pg-mirror-catchup invocation is currently in progress (SPEC §13-5)"
            )
            err.exit_code = EXIT_REFUSED
            raise err

        conn_cm = psycopg.connect(**formal_ck) if formal_ck is not None else psycopg.connect(dsn)
        with conn_cm as conn:
            with conn.cursor() as cur:
                if formal_target:
                    cur.execute("SELECT current_database()")
                    cur_db = cur.fetchone()
                    if cur_db is None or str(cur_db[0]) != lpd.FORMAL_DB_ALLOWLIST:
                        raise GapReloadError(
                            f"REFUSED: Connected DB is not allowlisted {lpd.FORMAL_DB_ALLOWLIST!r}"
                        )
                # N2 (SPEC §11-7): Refuse to start if any lingering sv_gc_trg_% / sv_gc_fn_% remains from a prior crash!
                assert_no_lingering_capture_triggers(cur, schema=schema_name)
                fk_edges = _query_schema_fk_edges(cur, schema_name)

            # K2 (SPEC §14-1): When PG has active post-kill `reload_pending` (or `--post-kill` flag is set),
            # require a valid, non-stale `--quiesce-receipt` from `pg_mirror_activate.py quiesce-check`!
            active_pending = _pg_query_active_reload_pending_in_conn(conn)
            quiesce_verified: dict[str, Any] | None = None
            if post_kill and active_pending is None:
                err = GapReloadError(
                    "REFUSED: --post-kill requires an active reload_pending marker in PG "
                    "(run `pg_mirror_activate.py enable --post-kill` first; K2 / SPEC §14-1)"
                )
                err.exit_code = EXIT_REFUSED
                raise err
            if active_pending is not None:
                if quiesce_receipt_path is None:
                    err = GapReloadError(
                        "REFUSED: Active post-kill reload_pending detected in PG — --quiesce-receipt from "
                        "`pg_mirror_activate.py quiesce-check` is mandatory before gap reload (K2 / SPEC §14-1)"
                    )
                    err.exit_code = EXIT_REFUSED
                    raise err
                quiesce_verified = validate_quiesce_receipt(
                    quiesce_receipt_path,
                    expected_enable_at_dt=active_pending["enable_at_dt"],
                    now_fn=utc_now_fn,
                )
                min_start_dt = active_pending["enable_at_dt"] + dt.timedelta(seconds=QUIESCE_PROPAGATION_SEC)
                if utc_now_fn().astimezone(dt.timezone.utc) < min_start_dt:
                    err = GapReloadError(
                        f"REFUSED: gap_reload started_at ({started_at}) < post-kill enable_at + "
                        f"{QUIESCE_PROPAGATION_SEC}s ({min_start_dt.isoformat()}) (K2 / SPEC §14-1)"
                    )
                    err.exit_code = EXIT_REFUSED
                    raise err
            elif quiesce_receipt_path is not None:
                quiesce_verified = validate_quiesce_receipt(
                    quiesce_receipt_path,
                    expected_enable_at_dt=None,
                    now_fn=utc_now_fn,
                )

            # F3: Plan FK connected components (parent-before-child topological sort!)
            fk_groups = plan_fk_reload_groups(
                requested_tables=requested_names,
                all_schema_tables=set(all_tables.keys()),
                fk_edges=fk_edges,
                include_fk_dependents=include_fk_dependents,
            )

            capture = PgTriggerDirtyCapture(conn, schema=schema_name, table_metas=all_tables)

            for group_idx, group_tables in enumerate(fk_groups):
                # CR r4 Suggestion #4: Confirm advisory lock 5810014 is still held before each FK group!
                _assert_advisory_lock_still_held(lock_conn)
                cap_started_dt = utc_now_fn().astimezone(dt.timezone.utc)
                cap_started_iso = utc_now_iso(lambda: cap_started_dt)
                capture.enable_capture(group_tables)
                group_succeeded = False
                table_work_dirs: dict[str, Path] = {}
                manifest_rows_by_table: dict[str, int] = {}
                merged_seq_map: dict[str, int] = {}

                try:
                    # Step 1: Keyset export every table in the FK group (record exact per-table export_started_at for N1!)
                    for tname in group_tables:
                        tracker.table_export_started_at[tname] = utc_now_fn().astimezone(dt.timezone.utc)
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
                            max_rows_read_budget=effective_budget,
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

                    # Step 3: Reconcile PG reconcile_queue_v1 + per-(flush_id, table) ops outbox (wrapped in abort cleanup!)
                    rec_reports = _reconcile_fk_group_dirty_items(
                        conn,
                        source=source,
                        ops_store=ops_store,
                        tracker=tracker,
                        group_idx=group_idx,
                        schema=schema_name,
                        group_tables=group_tables,
                        all_tables=all_tables,
                        approved_actions=approved_actions,
                        inflight_timeout_sec=inflight_timeout_sec,
                        now_fn=utc_now_fn,
                    )
                    group_succeeded = True
                finally:
                    if not group_succeeded:
                        try:
                            conn.rollback()
                        except Exception:
                            pass
                        try:
                            capture.disable_capture(group_tables)
                        except Exception:
                            pass
                        if ops_store is not None:
                            _enqueue_abort_table_dirty(
                                ops_store,
                                group_tables,
                                source="gap_reload:abort",
                                error_class="gap_reload_failed",
                                now_fn=utc_now_fn,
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
                        "export_started_at": utc_now_iso(lambda t=tname: tracker.table_export_started_at[t]),
                        "fk_group": list(group_tables),
                        "l0_verify": l0,
                        "diff_count": l0["diff_count"],
                        "status": "OK" if l0["diff_count"] == 0 else "DIFF",
                    }
                    reloaded_order.append(tname)

                if on_after_group is not None:
                    on_after_group(list(group_tables))

            # Step 5 (N1 + N4 / SPEC §11-8..§11-9): Cross-group tail pass after last FK group!
            tail_report = _run_cross_group_tail_pass(
                conn,
                run_id=run_id,
                source=source,
                ops_store=ops_store,
                tracker=tracker,
                schema=schema_name,
                reloaded_order=reloaded_order,
                all_tables=all_tables,
                approved_actions=approved_actions,
                per_table=per_table,
                inflight_timeout_sec=inflight_timeout_sec,
                local_mode=local_mode,
                catchup_runner=catchup_runner,
                now_fn=utc_now_fn,
            )

            # Step 6 (K3 / SPEC §14-2): Mark pre-export `needs_weekend_reload` rows as `reconciled`
            # for every table that reloaded cleanly with diff_count == 0!
            weekend_cleared = _clear_needs_weekend_reload_after_reload(
                conn,
                ops_store=ops_store,
                tracker=tracker,
                per_table=per_table,
                now_fn=utc_now_fn,
            )

            # Final sanity check: 0 lingering capture triggers after full run
            assert_no_lingering_capture_triggers(conn, schema=schema_name)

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
                "max_rows_read_budget": effective_budget,
                "catchup_reconciled_rows": int(tail_report["catchup_reconciled_rows"]),
                "cleared_needs_weekend_pg_queue": int(weekend_cleared["cleared_needs_weekend_pg_queue"]),
                "cleared_needs_weekend_outbox": int(weekend_cleared["cleared_needs_weekend_outbox"]),
                "quiesce_receipt_sha256": quiesce_verified["receipt_sha256"] if quiesce_verified else None,
                "tail_pass": tail_report,
                "outbox_tracking": tracker.to_summary(),
                "per_table": per_table,
            }
            receipt["recorded_in_pg_parity_runs"] = _record_receipt_in_pg(conn, receipt)
            return receipt
    except GapReloadError:
        raise
    except Exception as exc:
        raise GapReloadError(lpd.format_safe_pg_error(exc, dsn=dsn, secrets=secret_values)) from None
    finally:
        if lock_conn is not None:
            if lock_held:
                try:
                    with lock_conn.cursor() as lcur:
                        lcur.execute("SELECT pg_advisory_unlock(%s)", (GAP_RELOAD_ADVISORY_LOCK_KEY,))
                except Exception:
                    pass
            try:
                lock_conn.close()
            except Exception:
                pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Card #790 (S1-6 r3) FK-grouped PG dirty-capture + keyset export + TRUNCATE/COPY + #748 catch-up + L0 verify."
    )
    parser.add_argument(
        "--cleanup-capture",
        action="store_true",
        help="N2 (§11-7): Safely drop ONLY lingering `sv_gc_trg_%%` triggers & `sv_gc_fn_%%` functions and exit.",
    )
    parser.add_argument("--logical-schema", type=Path, default=None)
    parser.add_argument("--work-dir", type=Path, default=None)
    parser.add_argument("--schema-name", default="learning")
    parser.add_argument("--tables", default=None, help="Optional comma-separated table subset.")
    parser.add_argument(
        "--include-fk-dependents",
        action="store_true",
        help="Auto-expand --tables to full FK connected components.",
    )
    parser.add_argument("--type-overrides", type=Path, default=None)
    parser.add_argument("--exclusions", type=Path, default=None)
    parser.add_argument("--ops-sqlite", type=Path, default=None, help="Local SQLite ops outbox DB path (local mode ONLY; refused in prod).")
    parser.add_argument("--source-sqlite", type=Path, default=None, help="Local SQLite learning clone (local mode).")
    parser.add_argument("--db-name", default="stockvision-learning-db")
    parser.add_argument("--account-id", default=None)
    parser.add_argument("--wrangler-cwd", type=Path, default=edd.DEFAULT_WRANGLER_CWD)
    parser.add_argument("--page-size", type=int, default=None)
    parser.add_argument("--sleep-sec", type=float, default=0.5)
    parser.add_argument(
        "--max-rows-read-budget",
        type=int,
        default=DEFAULT_MAX_ROWS_READ_BUDGET,
        help=f"B6 rows_read circuit breaker budget (default: {DEFAULT_MAX_ROWS_READ_BUDGET}; must be > 0, never None).",
    )
    parser.add_argument("--inflight-timeout-sec", type=int, default=DEFAULT_INFLIGHT_TIMEOUT_SEC)
    parser.add_argument("--allow-holiday-date", default=None, help="Approved holiday window YYYY-MM-DD (e.g. 2027-01-01).")
    parser.add_argument(
        "--post-kill",
        action="store_true",
        help="K2 (SPEC §14-1): Post-kill recovery mode (requires active PG reload_pending and --quiesce-receipt).",
    )
    parser.add_argument(
        "--quiesce-receipt",
        type=Path,
        default=None,
        help="K2 (SPEC §14-1): Path to `pg_mirror_activate.py quiesce-check` receipt JSON (mandatory in post-kill mode).",
    )
    parser.add_argument("--allow-repo-schema", action="store_true")
    fpc.add_formal_target_args(parser)
    parser.add_argument("--out", type=Path, default=None, help="Output structured receipt JSON path.")
    args = parser.parse_args(argv)

    # Remove stale receipt before starting (fail-closed) whenever --out is provided
    if not args.cleanup_capture and args.out is not None and args.out.exists():
        args.out.unlink()

    dsn = ""
    formal_connect_kwargs: dict[str, Any] | None = None
    secret_values: tuple[str, ...] = ()
    if fpc.has_any_formal_flag(args):
        try:
            pg_spec = fpc.resolve_cli_pg_target(args, require_connection=True)
            assert pg_spec is not None and pg_spec.connect_kwargs is not None
            formal_connect_kwargs = pg_spec.connect_kwargs
            secret_values = pg_spec.secrets
        except RuntimeError as exc:
            sys.stderr.write(f"GAP_RELOAD_REFUSED: {fpc.sanitize_error_text(str(exc), secrets=secret_values)}\n")
            return EXIT_REFUSED
    else:
        dsn = (os.environ.get("PG_DSN") or os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
        try:
            validate_safe_pg_dsn(dsn, require_sslrootcert_exists=True)
        except DsnSecurityError as exc:
            sys.stderr.write(f"GAP_RELOAD_REFUSED: {lpd.sanitize_error_text(str(exc), dsn)}\n")
            return exc.exit_code

    # N2 (§11-7): Emergency cleanup subcommand (does not require --logical-schema / --work-dir / --out)
    if args.cleanup_capture:
        try:
            res = cleanup_capture_triggers(
                dsn=dsn,
                connect_kwargs=formal_connect_kwargs,
                schema_name=args.schema_name,
                require_sslrootcert_exists=True,
            )
        except GapReloadError as exc:
            sys.stderr.write(
                f"CLEANUP_CAPTURE_FAILED: {lpd.sanitize_error_text(str(exc), dsn, secret_values)}\n"
            )
            return exc.exit_code
        except Exception as exc:
            sys.stderr.write(
                f"CLEANUP_CAPTURE_FAILED: {lpd.format_safe_pg_error(exc, dsn=dsn, secrets=secret_values)}\n"
            )
            return EXIT_ERROR
        print(json.dumps(fpc.redact_json_obj(res, dsn=dsn, secrets=secret_values), indent=2, ensure_ascii=False))
        return EXIT_OK

    # Normal gap reload mode requires --logical-schema, --work-dir, --out
    missing_req = [
        flag
        for flag, val in (
            ("--logical-schema", args.logical_schema),
            ("--work-dir", args.work_dir),
            ("--out", args.out),
        )
        if val is None
    ]
    if missing_req:
        sys.stderr.write(f"GAP_RELOAD_REFUSED: Missing required argument(s): {', '.join(missing_req)}\n")
        return EXIT_REFUSED

    # F5: Reject non-positive budget fail-closed
    if args.max_rows_read_budget is None or args.max_rows_read_budget <= 0:
        sys.stderr.write(
            f"GAP_RELOAD_REFUSED: --max-rows-read-budget must be a positive integer (got {args.max_rows_read_budget!r})\n"
        )
        return EXIT_REFUSED

    local_mode = args.source_sqlite is not None
    # F2: Reject --ops-sqlite in non-local (production) mode fail-closed (exit 2)
    if not local_mode and args.ops_sqlite is not None:
        sys.stderr.write(
            "GAP_RELOAD_REFUSED: --ops-sqlite is forbidden in production (non-local) mode; "
            "use live ops D1 via CF_ACCOUNT_ID + CF_D1_OPS_DB_ID + CF_API_TOKEN (F2)\n"
        )
        return EXIT_REFUSED

    assert args.out is not None
    assert args.logical_schema is not None
    assert args.work_dir is not None
    logical_schema = json.loads(args.logical_schema.read_text(encoding="utf-8"))
    overrides = json.loads(args.type_overrides.read_text(encoding="utf-8")) if args.type_overrides else None
    excl = json.loads(args.exclusions.read_text(encoding="utf-8")) if (args.exclusions and args.exclusions.is_file()) else None
    selected = [s.strip() for s in args.tables.split(",") if s.strip()] if args.tables else None

    try:
        catchup_runner: Callable[[dict[str, Any]], dict[str, Any]] | None = None
        if local_mode:
            assert args.source_sqlite is not None
            source: SourceQueryBackend = SqliteSourceBackend(args.source_sqlite)
            ops_store: OutboxStoreProtocol | None = (
                build_ops_outbox_store(ops_sqlite=args.ops_sqlite, local_mode=True)
                if args.ops_sqlite is not None
                else None
            )
            if ops_store is not None:
                try:
                    catchup_runner = build_production_catchup_runner(
                        dsn=dsn,
                        connect_kwargs=formal_connect_kwargs,
                        ops_store=ops_store,
                        source_sqlite=args.source_sqlite,
                        schema_name=args.schema_name,
                        skip_advisory_lock=True,
                    )
                except GapReloadError:
                    # Local drill without #748 installed yet: tail pass still fails closed if payload/table_dirty appears
                    catchup_runner = None
        else:
            acct = args.account_id or os.environ.get("CLOUDFLARE_ACCOUNT_ID") or os.environ.get("CF_ACCOUNT_ID", "")
            source = RestD1SourceBackend(
                edd.RestD1Client(
                    db_name=args.db_name,
                    account_id=acct,
                    wrangler_cwd=args.wrangler_cwd,
                )
            )
            ops_store = build_ops_outbox_store(
                ops_sqlite=None,
                local_mode=False,
                account_id=os.environ.get("CF_ACCOUNT_ID", acct).strip(),
                database_id=os.environ.get("CF_D1_OPS_DB_ID", "").strip(),
                api_token=(os.environ.get("CF_API_TOKEN") or os.environ.get("CLOUDFLARE_API_TOKEN") or "").strip(),
            )
            # N4 / SPEC §11-8 / §13-5: Production CLI ALWAYS wires #748 pg_mirror.catchup.run (under our held lock 5810014)!
            catchup_runner = build_production_catchup_runner(
                dsn=dsn,
                connect_kwargs=formal_connect_kwargs,
                ops_store=ops_store,
                source_sqlite=None,
                schema_name=args.schema_name,
                skip_advisory_lock=True,
            )

        receipt = run_gap_reload(
            dsn=dsn,
            connect_kwargs=formal_connect_kwargs,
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
            formal_proxy_port=args.formal_proxy_port,
            allow_repo_schema=args.allow_repo_schema,
            local_mode=local_mode,
            db_name=args.db_name,
            page_size_override=args.page_size,
            sleep_sec=0.0 if local_mode else args.sleep_sec,
            max_rows_read_budget=args.max_rows_read_budget,
            inflight_timeout_sec=args.inflight_timeout_sec,
            allow_holiday_date=args.allow_holiday_date,
            post_kill=args.post_kill,
            quiesce_receipt_path=args.quiesce_receipt,
            catchup_runner=catchup_runner,
            require_sslrootcert_exists=True,
        )
    except GapReloadError as exc:
        sys.stderr.write(f"GAP_RELOAD_FAILED: {lpd.sanitize_error_text(str(exc), dsn, secret_values)}\n")
        return exc.exit_code
    except Exception as exc:
        sys.stderr.write(f"GAP_RELOAD_FAILED: {lpd.format_safe_pg_error(exc, dsn=dsn, secrets=secret_values)}\n")
        return EXIT_ERROR
    finally:
        formal_connect_kwargs = None

    receipt = fpc.redact_json_obj(receipt, dsn=dsn, secrets=secret_values)
    lpd._atomic_write_report(args.out, receipt)
    if receipt["diff_count"] != 0 or receipt["status"] != "GAP_RELOAD_OK":
        sys.stderr.write(
            f"GAP_RELOAD_DIFF: run_id={receipt['run_id']} tables={len(receipt['tables_reloaded'])} "
            f"diff_count={receipt['diff_count']} (receipt written to {args.out})\n"
        )
        return EXIT_ERROR

    print(
        f"GAP_RELOAD_OK: run_id={receipt['run_id']} tables={len(receipt['tables_reloaded'])} "
        f"fk_groups={receipt['fk_groups_count']} diff_count={receipt['diff_count']} "
        f"catchup_rows={receipt['catchup_reconciled_rows']} transport={receipt['dsn_transport']}"
    )
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
