#!/usr/bin/env python3
"""Card #790 (S1-6): Activation, Kill Switch, Drain, Readback, Canary, and Mark-Dirty CLI
for Cloud SQL Stage 1 (`learning` domain dual-write mirror).

==============================================================================
OPERATIONAL RUNBOOK & E-7 GOVERNANCE (SPEC §3.7, §3.10, §4.1, SECURITY_REVIEW S-G)
==============================================================================

1. Routing KV Contract (SPEC §3.7, D2):
   - Key: `db:routing:v1:learning`
   - Value JSON:
       {"mode": "d1_only" | "dual_write_read_d1",
        "updated_at": "<ISO-8601 UTC>",
        "release_ref": "<git sha>"}
   - Missing, unreadable, or invalid values (including Stage 2+ modes such as
     `dual_write_read_pg` / `pg_only`) MUST be treated as effective `d1_only`
     with a warning (fail-safe; D1 remains authoritative throughout Stage 1).

2. Pre-Activation E-7 Preparation (12/29, M1-c):
   - Upload the target routing JSON to the private GCS config store and open a
     `config/kv/manifest.json` digest PR; read back the digest before 12/30.

3. Initial Activation Sequence (12/30, M1-c after Wei go in 19:00-21:30 TW quiet window):
   a) Enable dual-write with the 12/20 import + G1-G11 verification receipt:
        pg_mirror_activate.py enable --release-ref <sha> \\
          --receipt <import_g1_g11_receipt.json> --initial-activation --execute
   b) Verify KV readback:
        pg_mirror_activate.py readback --expect-mode dual_write_read_d1
   c) Drain >= 65 s (KV propagation <= 60 s + negative cache drain >= 65 s):
        pg_mirror_activate.py drain --seconds 65 --expect-mode dual_write_read_d1
   d) Run canary flush and verify `pg_mirror.applied_flush_v1` == 1 row for the
      canary flush_id and `pg_mirror_outbox_v1` == 0 rows for the canary:
        pg_mirror_activate.py canary --apply-url <controller_apply_url> --execute

4. Kill Switch & Rollback Sequence (D5, SPEC §3.7, SECURITY_REVIEW S-G):
   a) Flip KV to `d1_only` immediately (0 deployments required, D1 unaffected):
        pg_mirror_activate.py kill --release-ref <sha> --reason "<reason>" --execute
   b) Drain >= 65 s and verify readback == `d1_only` + 0 mirror writes after kill:
        pg_mirror_activate.py drain --seconds 65 --expect-mode d1_only
   c) **MANDATORY E-7 RULES (SECURITY_REVIEW S-G)**:
      - **Rule E-7.1 (Same-Day GCS + Manifest PR)**: On the SAME day as `kill`,
        upload the new `d1_only` routing JSON to the private GCS config store and
        open a `config/kv/manifest.json` digest PR so nightly `kv-config-drift`
        alerts are expected and clean.
      - **Rule E-7.2 (No Restore to `dual_write_read_d1` on Drift)**: When
        handling ANY `kv-config-drift` alert for `db:routing:v1:learning`, NEVER
        write `dual_write_read_d1` back to KV (even if the prior GCS snapshot held
        `dual_write_read_d1`). This is an explicit exception to the generic E-7
        drift restore rule: only write `d1_only` or leave untouched and alert.
        Writing `dual_write_read_d1` without gap reload would silently diverge PG.
      - **Rule E-7.3 (Mandatory Post-Kill Re-Enable Receipt Gate)**: Re-enabling
        MUST go through `pg_mirror_activate.py enable`, which strictly verifies a
        `gap_reload` or `reconcile` receipt with `completed_at > last_kill_at` and
        `diff_count == 0` (fail-closed exit != 0 otherwise; no override flag).
   d) Priority: use kill switch first; code rollback only if necessary. PITR is
      reserved strictly for PG-side corruption and executed only by M1-c human
      account (never runtime SAs, per SECURITY_REVIEW S-H).

5. Manual T1 Writes / Backfill Migrations (SPEC §3.10):
   - After any manual `tools/` or `wrangler` write to learning D1, immediately mark
     affected table(s) dirty so catch-up reconciles them:
       pg_mirror_activate.py mark-dirty --table <t1[,t2...]> [--window <start..end>] --execute

6. Credential & Logging Hygiene (E1, SECURITY_REVIEW S-F):
   - Never pass PG DSN, passwords, CF API tokens, or `PG_MIRROR_HMAC_KEY` in argv.
   - Never log raw DSNs, tokens, HMAC keys/signatures, SQL payloads, or apply
     response bodies.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import time
from typing import Any, Callable, Protocol
import urllib.error
import urllib.parse
import urllib.request
import uuid

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import gap_reload_learning as grl  # noqa: E402
import load_pg_domain as lpd  # noqa: E402

ROUTING_KV_KEY = "db:routing:v1:learning"
# Aligned with S1-3 (PR #747): PostgreSQL reserves `pg_*` schema prefixes (SQLSTATE 42939).
MIRROR_SCHEMA = grl.MIRROR_SCHEMA
MODE_D1_ONLY = "d1_only"
MODE_DUAL_WRITE = "dual_write_read_d1"
ALLOWED_ROUTING_MODES: frozenset[str] = frozenset({MODE_D1_ONLY, MODE_DUAL_WRITE})

DEFAULT_DRAIN_SECONDS = 65
MIN_PROD_DRAIN_SECONDS = 65
MAX_FUTURE_CLOCK_SKEW_SEC = 300

VALID_POST_KILL_RECEIPT_TYPES: frozenset[str] = frozenset({"gap_reload", "reconcile"})
VALID_INITIAL_RECEIPT_TYPES: frozenset[str] = frozenset({"gap_reload", "reconcile", "initial_load_g1_g11"})
VALID_RECEIPT_STATUSES: frozenset[str] = frozenset({"OK", "PASS", "PASSED", "RECONCILED", "GAP_RELOAD_OK"})

_SHA_RE = re.compile(r"^[0-9a-fA-F]{7,40}$")
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_REFUSED = 2


class ActivateError(RuntimeError):
    """Fail-closed operational error."""

    exit_code: int = EXIT_ERROR


class ReceiptGateError(ActivateError):
    """Fail-closed post-kill receipt gate violation (SPEC §3.7 / S-G)."""

    exit_code: int = EXIT_REFUSED


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def utc_now_iso(now_fn: Callable[[], dt.datetime] = utc_now) -> str:
    return now_fn().astimezone(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def utc_now_d1(now_fn: Callable[[], dt.datetime] = utc_now) -> str:
    return now_fn().astimezone(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def parse_utc_ts(raw: Any, *, field_name: str = "timestamp") -> dt.datetime:
    """Strictly parse ISO-8601 / D1 UTC timestamp into timezone-aware UTC datetime."""
    try:
        return lpd.parse_utc_timestamp(raw, field_name=field_name)
    except Exception as exc:
        raise ReceiptGateError(f"Invalid UTC timestamp for {field_name}: {exc}") from None


def validate_release_ref(release_ref: str) -> str:
    ref = (release_ref or "").strip()
    if not _SHA_RE.fullmatch(ref):
        raise ActivateError(f"REFUSED: --release-ref must be a 7-40 hex git SHA, got {ref!r}")
    return ref.lower()


def parse_routing_value(raw: Any) -> dict[str, Any]:
    """Parse KV `db:routing:v1:learning` with SPEC §3.7 fail-safe semantics.

    Missing, unparseable, or unknown modes (including Stage 2+ modes) MUST evaluate to
    effective_mode='d1_only' with a warning.
    """
    if raw is None:
        return {
            "effective_mode": MODE_D1_ONLY,
            "raw_mode": None,
            "updated_at": None,
            "release_ref": None,
            "valid": False,
            "warning": "routing_key_missing_defaulted_to_d1_only",
        }
    obj = raw
    if isinstance(raw, str):
        try:
            obj = json.loads(raw)
        except Exception:
            return {
                "effective_mode": MODE_D1_ONLY,
                "raw_mode": None,
                "updated_at": None,
                "release_ref": None,
                "valid": False,
                "warning": "routing_key_invalid_json_defaulted_to_d1_only",
            }
    if not isinstance(obj, dict):
        return {
            "effective_mode": MODE_D1_ONLY,
            "raw_mode": None,
            "updated_at": None,
            "release_ref": None,
            "valid": False,
            "warning": "routing_key_non_object_defaulted_to_d1_only",
        }
    raw_mode = obj.get("mode")
    if not isinstance(raw_mode, str) or raw_mode not in ALLOWED_ROUTING_MODES:
        return {
            "effective_mode": MODE_D1_ONLY,
            "raw_mode": raw_mode,
            "updated_at": obj.get("updated_at"),
            "release_ref": obj.get("release_ref"),
            "valid": False,
            "warning": f"routing_key_unsupported_mode_{raw_mode!r}_defaulted_to_d1_only",
        }
    return {
        "effective_mode": raw_mode,
        "raw_mode": raw_mode,
        "updated_at": obj.get("updated_at"),
        "release_ref": obj.get("release_ref"),
        "valid": True,
        "warning": None,
    }


def sign_pg_mirror_request(key: str, ts: int, flush_id: str, body_bytes: bytes) -> str:
    """Compute SPEC §3.4 `X-PG-Mirror-Sig: v1=<hex>` header value."""
    if not key:
        raise ActivateError("REFUSED: PG_MIRROR_HMAC_KEY is empty or unset")
    body_sha = hashlib.sha256(body_bytes).hexdigest()
    canonical = f"v1\n{ts}\n{flush_id}\n{body_sha}".encode("utf-8")
    digest = hmac.new(key.encode("utf-8"), canonical, hashlib.sha256).hexdigest()
    return f"v1={digest}"


# ---------------------------------------------------------------------------
# Pluggable KV, State Ledger, and Ops Outbox Backends
# ---------------------------------------------------------------------------
class KVStore(Protocol):
    def get_json(self, key: str) -> Any: ...
    def put_json(self, key: str, value: dict[str, Any]) -> None: ...


class FileKVStore:
    """Local JSON file KV store for offline drills & deterministic tests."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def _load(self) -> dict[str, Any]:
        if not self.path.is_file():
            return {}
        data = json.loads(self.path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}

    def get_json(self, key: str) -> Any:
        return self._load().get(key)

    def put_json(self, key: str, value: dict[str, Any]) -> None:
        data = self._load()
        data[key] = value
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(self.path.suffix + f".tmp.{os.getpid()}")
        tmp.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(tmp, self.path)


class CloudflareRestKVStore:
    """Cloudflare Workers KV REST API client (M1-c live execution; 0 secret leaks)."""

    def __init__(
        self,
        *,
        account_id: str,
        namespace_id: str,
        api_token: str,
        opener: Callable[..., Any] | None = None,
        timeout_sec: int = 30,
    ) -> None:
        if not (account_id and namespace_id and api_token):
            raise ActivateError("REFUSED: CF_ACCOUNT_ID, CF_KV_NAMESPACE_ID, and CF_API_TOKEN are required for live KV")
        self._account_id = account_id
        self._namespace_id = namespace_id
        self._api_token = api_token
        self._opener = opener or urllib.request.urlopen
        self._timeout = timeout_sec

    def _url(self, key: str) -> str:
        return (
            f"https://api.cloudflare.com/client/v4/accounts/{self._account_id}"
            f"/storage/kv/namespaces/{self._namespace_id}/values/{urllib.parse.quote(key, safe='')}"
        )

    def get_json(self, key: str) -> Any:
        req = urllib.request.Request(
            self._url(key),
            method="GET",
            headers={"Authorization": "Bearer " + self._api_token},
        )
        try:
            with self._opener(req, timeout=self._timeout) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw) if raw.strip() else None
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            raise ActivateError(f"Cloudflare KV GET failed HTTP {exc.code}") from None
        except Exception as exc:
            raise ActivateError(f"Cloudflare KV GET failed ({type(exc).__name__})") from None

    def put_json(self, key: str, value: dict[str, Any]) -> None:
        body = json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            self._url(key),
            data=body,
            method="PUT",
            headers={
                "Authorization": "Bearer " + self._api_token,
                "Content-Type": "application/json",
            },
        )
        try:
            with self._opener(req, timeout=self._timeout) as resp:
                status = getattr(resp, "status", 200)
                if status < 200 or status >= 300:
                    raise ActivateError(f"Cloudflare KV PUT returned HTTP {status}")
        except urllib.error.HTTPError as exc:
            raise ActivateError(f"Cloudflare KV PUT failed HTTP {exc.code}") from None
        except ActivateError:
            raise
        except Exception as exc:
            raise ActivateError(f"Cloudflare KV PUT failed ({type(exc).__name__})") from None


class FileStateLedger:
    """Append-only local JSON ledger recording `kill` / `enable` / `canary` / `mark-dirty` events."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def read_events(self) -> list[dict[str, Any]]:
        if not self.path.is_file():
            return []
        data = json.loads(self.path.read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("events"), list):
            return list(data["events"])
        return []

    def append_event(self, event: dict[str, Any]) -> None:
        events = self.read_events()
        events.append(event)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(self.path.suffix + f".tmp.{os.getpid()}")
        tmp.write_text(json.dumps({"schema": "stockvision-pg-mirror-ledger-v1", "events": events}, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, self.path)

    def last_kill_at(self) -> dt.datetime | None:
        latest: dt.datetime | None = None
        for ev in self.read_events():
            if ev.get("action") == "kill" and ev.get("timestamp"):
                ts = parse_utc_ts(ev["timestamp"], field_name="ledger.kill.timestamp")
                if latest is None or ts > latest:
                    latest = ts
        return latest


class OpsOutboxAdapter(Protocol):
    def insert_table_dirty(
        self,
        *,
        flush_id: str,
        tables: list[str],
        source: str,
        error_class: str,
        created_at: str,
    ) -> None: ...
    def get_row(self, flush_id: str) -> dict[str, Any] | None: ...
    def count_pending(self) -> int: ...


class SqliteOpsOutboxAdapter:
    """Local SQLite ops D1 `pg_mirror_outbox_v1` adapter (SPEC §3.6 contract)."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path

    def ensure_schema(self) -> None:
        grl.SqliteOpsDirtyStore(self.db_path).ensure_schema()

    def insert_table_dirty(
        self,
        *,
        flush_id: str,
        tables: list[str],
        source: str,
        error_class: str,
        created_at: str,
    ) -> None:
        self.ensure_schema()
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        try:
            conn.execute(
                """
                INSERT OR IGNORE INTO pg_mirror_outbox_v1
                  (flush_id, domain, source, kind, tables_json, keys_json, entry_count,
                   payload_parts, payload_mac, error_class, state, attempts, created_at)
                VALUES (?, 'learning', ?, 'table_dirty', ?, NULL, ?, 0, NULL, ?, 'pending', 0, ?)
                """,
                (flush_id, source, json.dumps(tables), len(tables), error_class, created_at),
            )
            conn.commit()
        finally:
            conn.close()

    def get_row(self, flush_id: str) -> dict[str, Any] | None:
        if not self.db_path.is_file():
            return None
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            cur = conn.execute("SELECT * FROM pg_mirror_outbox_v1 WHERE flush_id = ?", (flush_id,))
            row = cur.fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    def count_pending(self) -> int:
        if not self.db_path.is_file():
            return 0
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        try:
            cur = conn.execute("SELECT COUNT(*) FROM pg_mirror_outbox_v1 WHERE domain = 'learning' AND state = 'pending'")
            return int(cur.fetchone()[0])
        finally:
            conn.close()


class CloudflareRestOpsOutboxAdapter:
    """Live Cloudflare ops D1 REST adapter (parameterized queries only; 0 secret leaks)."""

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
            raise ActivateError("REFUSED: CF_ACCOUNT_ID, CF_D1_OPS_DB_ID, and CF_API_TOKEN are required for live ops D1")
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
            headers={"Authorization": "Bearer " + self._api_token, "Content-Type": "application/json"},
        )
        try:
            with self._opener(req, timeout=self._timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raise ActivateError(f"Ops D1 REST query failed HTTP {exc.code}") from None
        except Exception as exc:
            raise ActivateError(f"Ops D1 REST query failed ({type(exc).__name__})") from None
        if not isinstance(data, dict) or data.get("success") is False or data.get("errors"):
            raise ActivateError("Ops D1 REST query returned error")
        results = (data.get("result") or [{}])[0].get("results") or []
        return list(results)

    def insert_table_dirty(
        self,
        *,
        flush_id: str,
        tables: list[str],
        source: str,
        error_class: str,
        created_at: str,
    ) -> None:
        self._query(
            """
            INSERT OR IGNORE INTO pg_mirror_outbox_v1
              (flush_id, domain, source, kind, tables_json, keys_json, entry_count,
               payload_parts, payload_mac, error_class, state, attempts, created_at)
            VALUES (?, 'learning', ?, 'table_dirty', ?, NULL, ?, 0, NULL, ?, 'pending', 0, ?)
            """,
            [flush_id, source, json.dumps(tables), len(tables), error_class, created_at],
        )

    def get_row(self, flush_id: str) -> dict[str, Any] | None:
        rows = self._query("SELECT * FROM pg_mirror_outbox_v1 WHERE flush_id = ? LIMIT 1", [flush_id])
        return rows[0] if rows else None

    def count_pending(self) -> int:
        rows = self._query("SELECT COUNT(*) AS cnt FROM pg_mirror_outbox_v1 WHERE domain = 'learning' AND state = 'pending'")
        return int(rows[0].get("cnt", 0)) if rows else 0


# ---------------------------------------------------------------------------
# PG Helper Queries (DSN gated via grl.validate_safe_pg_dsn; lazy psycopg import)
# ---------------------------------------------------------------------------
def _pg_query_receipt_and_kill_history(pg_dsn: str) -> tuple[dt.datetime | None, dict[str, Any] | None]:
    """Query PG `sv_mirror.parity_runs_v1` for latest kill event and latest valid reload/reconcile receipt."""
    grl.validate_safe_pg_dsn(pg_dsn)
    import psycopg  # type: ignore

    latest_kill: dt.datetime | None = None
    latest_receipt: dict[str, Any] | None = None
    latest_receipt_ts: dt.datetime | None = None
    m_schema = grl._safe_ident(MIRROR_SCHEMA)

    with psycopg.connect(pg_dsn) as conn:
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
                return None, None

            cur.execute(
                f"""
                SELECT run_id, run_date, table_name, level, metrics_json, diff_count, status
                  FROM {m_schema}.parity_runs_v1
                 ORDER BY run_date DESC, run_id DESC
                """
            )
            for run_id, run_date, table_name, level, metrics_raw, diff_count, status in cur.fetchall():
                metrics = json.loads(metrics_raw) if isinstance(metrics_raw, str) else (metrics_raw or {})
                if not isinstance(metrics, dict):
                    continue
                tname = str(table_name or "").strip()
                ev_type = str(metrics.get("event") or "").strip().lower()
                rtype = str(metrics.get("receipt_type") or "").strip().lower()
                st = str(status or "").strip().upper()
                ts_raw = metrics.get("completed_at") or metrics.get("killed_at")
                if not ts_raw:
                    continue
                ts = parse_utc_ts(ts_raw, field_name=f"parity_runs_v1[{run_id}]")
                if tname == "__kill_switch__" or ev_type == "kill_switch":
                    if latest_kill is None or ts > latest_kill:
                        latest_kill = ts
                elif (
                    rtype in VALID_POST_KILL_RECEIPT_TYPES
                    and st in VALID_RECEIPT_STATUSES
                    and int(diff_count or 0) == 0
                ):
                    if latest_receipt_ts is None or ts > latest_receipt_ts:
                        latest_receipt_ts = ts
                        latest_receipt = {
                            "receipt_type": rtype,
                            "domain": "learning",
                            "run_id": str(run_id),
                            "completed_at": ts.isoformat().replace("+00:00", "Z"),
                            "diff_count": 0,
                            "status": st,
                            "source": f"{MIRROR_SCHEMA}.parity_runs_v1",
                        }
    return latest_kill, latest_receipt


def _pg_record_kill_event(pg_dsn: str, *, killed_at: str, release_ref: str, reason: str) -> bool:
    grl.validate_safe_pg_dsn(pg_dsn)
    import psycopg  # type: ignore

    m_schema = grl._safe_ident(MIRROR_SCHEMA)
    with psycopg.connect(pg_dsn) as conn:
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
            run_id = f"kill-{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
            cur.execute(
                f"""
                INSERT INTO {m_schema}.parity_runs_v1
                  (run_id, run_date, table_name, level, metrics_json, diff_count, status)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    run_id,
                    killed_at[:10],
                    "__kill_switch__",
                    "L0",
                    json.dumps(
                        {
                            "event": "kill_switch",
                            "killed_at": killed_at,
                            "release_ref": release_ref,
                            "reason": reason[:120],
                        }
                    ),
                    0,
                    "skipped",
                ),
            )
        conn.commit()
    return True


def _pg_readback_applied_flush(pg_dsn: str, *, flush_id: str | None = None) -> dict[str, Any]:
    grl.validate_safe_pg_dsn(pg_dsn)
    import psycopg  # type: ignore

    m_schema = grl._safe_ident(MIRROR_SCHEMA)
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            if flush_id is not None:
                cur.execute(
                    f"SELECT COUNT(*) FROM {m_schema}.applied_flush_v1 WHERE flush_id = %s",
                    (flush_id,),
                )
                exact_count = int(cur.fetchone()[0])
            else:
                exact_count = None
            cur.execute(f"SELECT COUNT(*) FROM {m_schema}.applied_flush_v1")
            total_count = int(cur.fetchone()[0])
            return {"flush_id": flush_id, "exact_count": exact_count, "total_applied_flushes": total_count}


def _pg_insert_local_canary(pg_dsn: str, *, flush_id: str, applied_at: str) -> None:
    grl.validate_safe_pg_dsn(pg_dsn)
    import psycopg  # type: ignore

    m_schema = grl._safe_ident(MIRROR_SCHEMA)
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {m_schema}.applied_flush_v1
                  (flush_id, source, entry_count, d1_changes, pg_changes, mismatch_count, applied_at)
                VALUES (%s, 'canary', 0, 0, 0, 0, %s)
                ON CONFLICT (flush_id) DO NOTHING
                """,
                (flush_id, applied_at),
            )
        conn.commit()


# ---------------------------------------------------------------------------
# Hard Receipt Verification Gate (SPEC §3.7 / SECURITY_REVIEW S-G)
# ---------------------------------------------------------------------------
def _validate_receipt_payload(
    receipt: dict[str, Any],
    *,
    has_prior_kill: bool,
    last_kill_at: dt.datetime | None,
    allow_initial_activation: bool,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, Any]:
    """Validate receipt structure, status, diff_count==0, and strict completed_at > last_kill_at."""
    if not isinstance(receipt, dict):
        raise ReceiptGateError("REFUSED: Receipt must be a JSON object")

    domain = str(receipt.get("domain") or "").strip().lower()
    if domain != "learning":
        raise ReceiptGateError(f"REFUSED: Receipt domain={domain!r} != 'learning'")

    rtype = str(receipt.get("receipt_type") or "").strip().lower()
    if has_prior_kill or last_kill_at is not None:
        if rtype not in VALID_POST_KILL_RECEIPT_TYPES:
            raise ReceiptGateError(
                f"REFUSED: Post-kill enable requires receipt_type in {sorted(VALID_POST_KILL_RECEIPT_TYPES)}, "
                f"got {rtype!r} (initial_load_g1_g11 is not valid after a kill switch)"
            )
    else:
        allowed_types = VALID_INITIAL_RECEIPT_TYPES if allow_initial_activation else VALID_POST_KILL_RECEIPT_TYPES
        if rtype not in allowed_types:
            raise ReceiptGateError(
                f"REFUSED: Receipt type {rtype!r} not in allowed {sorted(allowed_types)} "
                "(pass --initial-activation only for first-ever enable with initial_load_g1_g11 receipt)"
            )

    status = str(receipt.get("status") or "").strip().upper()
    if status not in VALID_RECEIPT_STATUSES:
        raise ReceiptGateError(f"REFUSED: Receipt status={status!r} is not passing ({sorted(VALID_RECEIPT_STATUSES)})")

    diff_count = receipt.get("diff_count", 0)
    if isinstance(diff_count, bool) or not isinstance(diff_count, int) or diff_count != 0:
        raise ReceiptGateError(f"REFUSED: Receipt diff_count={diff_count!r} must be exactly 0")

    completed_ts = parse_utc_ts(receipt.get("completed_at"), field_name="receipt.completed_at")
    now_dt = now_fn().astimezone(dt.timezone.utc)
    if completed_ts > (now_dt + dt.timedelta(seconds=MAX_FUTURE_CLOCK_SKEW_SEC)):
        raise ReceiptGateError(
            f"REFUSED: Receipt completed_at={completed_ts.isoformat()} is in the future beyond clock skew tolerance"
        )

    # HARD GATE (SPEC §3.7 / SECURITY_REVIEW S-G): MUST be strictly AFTER last_kill_at!
    if last_kill_at is not None and completed_ts <= last_kill_at:
        raise ReceiptGateError(
            f"REFUSED: Stale receipt — receipt completed_at ({completed_ts.isoformat()}) "
            f"<= last_kill_at ({last_kill_at.isoformat()}). Run gap_reload_learning.py or reconcile AFTER kill first."
        )

    return {
        "receipt_type": rtype,
        "status": status,
        "diff_count": 0,
        "completed_at": completed_ts.isoformat().replace("+00:00", "Z"),
        "last_kill_at": last_kill_at.isoformat().replace("+00:00", "Z") if last_kill_at else None,
    }


def resolve_last_kill_timestamp(
    *,
    kv_raw: Any,
    ledger: FileStateLedger | None,
    pg_last_kill: dt.datetime | None,
    explicit_last_kill_at: str | None,
    allow_initial_activation: bool,
) -> tuple[bool, dt.datetime | None]:
    """Compute (has_explicit_kill_event, effective_last_kill_at) fail-closed."""
    explicit_kills: list[dt.datetime] = []
    if ledger is not None:
        lk = ledger.last_kill_at()
        if lk is not None:
            explicit_kills.append(lk)
    if pg_last_kill is not None:
        explicit_kills.append(pg_last_kill)
    if explicit_last_kill_at:
        explicit_kills.append(parse_utc_ts(explicit_last_kill_at, field_name="last_kill_at"))

    has_explicit_kill = bool(explicit_kills)
    candidates = list(explicit_kills)

    # Also treat current KV d1_only updated_at as a kill floor unless this is an explicit first-ever bootstrap
    # with ZERO recorded kill events in ledger/PG/CLI!
    parsed_kv = parse_routing_value(kv_raw)
    if parsed_kv["valid"] and parsed_kv["raw_mode"] == MODE_D1_ONLY and parsed_kv.get("updated_at"):
        if has_explicit_kill or not allow_initial_activation:
            candidates.append(parse_utc_ts(parsed_kv["updated_at"], field_name="kv.d1_only.updated_at"))

    effective_last_kill = max(candidates) if candidates else None
    return has_explicit_kill, effective_last_kill


# ---------------------------------------------------------------------------
# Subcommand Implementations
# ---------------------------------------------------------------------------
def cmd_enable(
    *,
    kv: KVStore,
    release_ref: str,
    receipt_path: Path | None = None,
    ledger: FileStateLedger | None = None,
    pg_dsn: str | None = None,
    explicit_last_kill_at: str | None = None,
    allow_initial_activation: bool = False,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, Any]:
    """Flip `db:routing:v1:learning` to `dual_write_read_d1` ONLY after passing the receipt gate."""
    sha = validate_release_ref(release_ref)
    kv_raw = kv.get_json(ROUTING_KV_KEY)

    pg_kill: dt.datetime | None = None
    pg_receipt: dict[str, Any] | None = None
    if pg_dsn:
        pg_kill, pg_receipt = _pg_query_receipt_and_kill_history(pg_dsn)

    has_explicit_kill, last_kill_at = resolve_last_kill_timestamp(
        kv_raw=kv_raw,
        ledger=ledger,
        pg_last_kill=pg_kill,
        explicit_last_kill_at=explicit_last_kill_at,
        allow_initial_activation=allow_initial_activation,
    )

    if allow_initial_activation and has_explicit_kill:
        raise ReceiptGateError(
            "REFUSED: --initial-activation cannot be used after a kill event has been recorded; "
            "provide a post-kill gap_reload or reconcile receipt."
        )

    receipt_obj: dict[str, Any] | None = None
    if receipt_path is not None:
        if not receipt_path.is_file():
            raise ReceiptGateError(f"REFUSED: Receipt file not found: {receipt_path}")
        try:
            receipt_obj = json.loads(receipt_path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise ReceiptGateError(f"REFUSED: Failed to parse receipt JSON ({type(exc).__name__})") from None
    elif pg_receipt is not None:
        receipt_obj = pg_receipt
    else:
        raise ReceiptGateError(
            "REFUSED: Cannot enable dual_write_read_d1 without a verified gap_reload or reconcile receipt "
            "(supply --receipt <path> or PG pg_mirror.parity_runs_v1 record)"
        )

    verified = _validate_receipt_payload(
        receipt_obj,
        has_prior_kill=has_explicit_kill,
        last_kill_at=last_kill_at,
        allow_initial_activation=allow_initial_activation,
        now_fn=now_fn,
    )

    now_iso = utc_now_iso(now_fn)
    new_val = {
        "mode": MODE_DUAL_WRITE,
        "updated_at": now_iso,
        "release_ref": sha,
    }
    kv.put_json(ROUTING_KV_KEY, new_val)

    # Mandatory immediate readback
    rb = parse_routing_value(kv.get_json(ROUTING_KV_KEY))
    if not rb["valid"] or rb["effective_mode"] != MODE_DUAL_WRITE:
        raise ActivateError(f"ENABLE_READBACK_FAIL: expected {MODE_DUAL_WRITE!r}, got {rb!r}")

    if ledger is not None:
        ledger.append_event(
            {
                "action": "enable",
                "timestamp": now_iso,
                "release_ref": sha,
                "receipt_verified": verified,
            }
        )

    return {
        "action": "enable",
        "status": "ENABLE_OK",
        "kv_key": ROUTING_KV_KEY,
        "value": new_val,
        "receipt_verified": verified,
    }


def cmd_kill(
    *,
    kv: KVStore,
    release_ref: str,
    reason: str = "operator_kill_switch",
    ledger: FileStateLedger | None = None,
    pg_dsn: str | None = None,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, Any]:
    """Flip `db:routing:v1:learning` to `d1_only`, record kill timestamp, and verify readback."""
    sha = validate_release_ref(release_ref)
    now_iso = utc_now_iso(now_fn)
    new_val = {
        "mode": MODE_D1_ONLY,
        "updated_at": now_iso,
        "release_ref": sha,
    }
    kv.put_json(ROUTING_KV_KEY, new_val)

    rb = parse_routing_value(kv.get_json(ROUTING_KV_KEY))
    if not rb["valid"] or rb["effective_mode"] != MODE_D1_ONLY:
        raise ActivateError(f"KILL_READBACK_FAIL: expected {MODE_D1_ONLY!r}, got {rb!r}")

    if ledger is not None:
        ledger.append_event(
            {
                "action": "kill",
                "timestamp": now_iso,
                "release_ref": sha,
                "reason": reason,
            }
        )

    recorded_pg = False
    if pg_dsn:
        recorded_pg = _pg_record_kill_event(pg_dsn, killed_at=now_iso, release_ref=sha, reason=reason)

    return {
        "action": "kill",
        "status": "KILL_OK",
        "kv_key": ROUTING_KV_KEY,
        "value": new_val,
        "recorded_in_pg": recorded_pg,
        "e7_action_required": (
            "E-7 S-G: Upload d1_only value to private GCS and open config/kv/manifest.json digest PR TODAY. "
            "NEVER restore dual_write_read_d1 on drift; re-enable ONLY via pg_mirror_activate.py enable "
            "after a post-kill gap_reload or reconcile receipt."
        ),
    }


def cmd_drain(
    *,
    kv: KVStore,
    seconds: float = DEFAULT_DRAIN_SECONDS,
    expect_mode: str | None = None,
    is_live_kv: bool = False,
    pg_dsn: str | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Wait >= 65 s for KV propagation + negative cache drain, then verify KV readback."""
    if seconds < 0:
        raise ActivateError(f"REFUSED: --seconds must be >= 0, got {seconds}")
    if is_live_kv and seconds < MIN_PROD_DRAIN_SECONDS:
        raise ActivateError(
            f"REFUSED: Live KV drain requires >= {MIN_PROD_DRAIN_SECONDS}s (KV propagation <=60s + negative cache drain), "
            f"got {seconds}s"
        )
    if expect_mode is not None and expect_mode not in ALLOWED_ROUTING_MODES:
        raise ActivateError(f"REFUSED: Invalid --expect-mode={expect_mode!r}")

    before_flushes = _pg_readback_applied_flush(pg_dsn)["total_applied_flushes"] if pg_dsn else None
    if seconds > 0:
        sleep_fn(seconds)

    rb = parse_routing_value(kv.get_json(ROUTING_KV_KEY))
    if expect_mode is not None and rb["effective_mode"] != expect_mode:
        raise ActivateError(
            f"DRAIN_READBACK_FAIL: expected effective_mode={expect_mode!r}, got {rb['effective_mode']!r}"
        )

    after_flushes = _pg_readback_applied_flush(pg_dsn)["total_applied_flushes"] if pg_dsn else None
    mirror_delta = (after_flushes - before_flushes) if (before_flushes is not None and after_flushes is not None) else None

    return {
        "action": "drain",
        "status": "DRAIN_OK",
        "drained_seconds": seconds,
        "readback": rb,
        "mirror_flushes_during_drain": mirror_delta,
    }


def cmd_readback(
    *,
    kv: KVStore,
    expect_mode: str | None = None,
    pg_dsn: str | None = None,
    ops_outbox: OpsOutboxAdapter | None = None,
) -> dict[str, Any]:
    """Read back KV routing state (fail-safe to d1_only on missing/invalid) + optional PG/outbox stats."""
    if expect_mode is not None and expect_mode not in ALLOWED_ROUTING_MODES:
        raise ActivateError(f"REFUSED: Invalid --expect-mode={expect_mode!r}")

    rb = parse_routing_value(kv.get_json(ROUTING_KV_KEY))
    if expect_mode is not None and rb["effective_mode"] != expect_mode:
        raise ActivateError(
            f"READBACK_MISMATCH: expected effective_mode={expect_mode!r}, got {rb['effective_mode']!r}"
        )

    pg_stats = _pg_readback_applied_flush(pg_dsn) if pg_dsn else None
    outbox_pending = ops_outbox.count_pending() if ops_outbox is not None else None
    return {
        "action": "readback",
        "status": "READBACK_OK",
        "kv_key": ROUTING_KV_KEY,
        "routing": rb,
        "pg_applied_flush": pg_stats,
        "ops_outbox_pending": outbox_pending,
    }


def cmd_canary(
    *,
    kv: KVStore,
    pg_dsn: str,
    ops_outbox: OpsOutboxAdapter | None = None,
    apply_url: str | None = None,
    hmac_key: str | None = None,
    local_canary_apply: bool = False,
    require_zero_total_pending: bool = False,
    opener: Callable[..., Any] | None = None,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, Any]:
    """Send a signed canary flush and read back applied_flush_v1==1 and outbox==0."""
    grl.validate_safe_pg_dsn(pg_dsn)

    rb = parse_routing_value(kv.get_json(ROUTING_KV_KEY))
    if rb["effective_mode"] != MODE_DUAL_WRITE:
        raise ActivateError(
            f"REFUSED: canary requires effective_mode={MODE_DUAL_WRITE!r}, got {rb['effective_mode']!r}"
        )

    now_dt = now_fn().astimezone(dt.timezone.utc)
    now_iso = now_dt.isoformat(timespec="seconds").replace("+00:00", "Z")
    flush_id = f"canary-{now_dt.strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:8]}"

    if local_canary_apply:
        _pg_insert_local_canary(pg_dsn, flush_id=flush_id, applied_at=now_iso)
        apply_status = "applied"
    else:
        if not apply_url:
            raise ActivateError("REFUSED: canary requires --apply-url (or --local-canary-apply for local PG drill)")
        key_val = (hmac_key if hmac_key is not None else os.environ.get("PG_MIRROR_HMAC_KEY", "")).strip()
        if not key_val:
            raise ActivateError("REFUSED: PG_MIRROR_HMAC_KEY env var is required to sign canary flush")
        body_obj = {
            "flush_id": flush_id,
            "source": "canary",
            "domain": "learning",
            "entries": [],
        }
        body_bytes = json.dumps(body_obj, separators=(",", ":")).encode("utf-8")
        ts_sec = int(now_dt.timestamp())
        sig = sign_pg_mirror_request(key_val, ts_sec, flush_id, body_bytes)
        req = urllib.request.Request(
            apply_url,
            data=body_bytes,
            method="POST",
            headers={
                "Content-Type": "application/json",
                "X-PG-Mirror-Sig": sig,
                "X-PG-Mirror-Ts": str(ts_sec),
                "X-PG-Mirror-Flush-Id": flush_id,
            },
        )
        open_fn = opener or urllib.request.urlopen
        try:
            with open_fn(req, timeout=30) as resp:
                http_status = getattr(resp, "status", 200)
                resp_raw = resp.read().decode("utf-8", errors="replace")
                if http_status < 200 or http_status >= 300:
                    raise ActivateError(f"Canary apply HTTP {http_status}")
                # Do NOT log raw response body (SPEC §3.3 / S-A)
                parsed_resp = json.loads(resp_raw) if resp_raw.strip() else {}
                apply_status = str(parsed_resp.get("status") or "unknown")
                if apply_status not in ("applied", "duplicate"):
                    raise ActivateError(f"Canary apply returned non-applied status={apply_status!r}")
        except urllib.error.HTTPError as exc:
            raise ActivateError(f"Canary apply HTTP error {exc.code}") from None
        except ActivateError:
            raise
        except Exception as exc:
            raise ActivateError(f"Canary apply failed ({type(exc).__name__})") from None

    # Readback 1: PG pg_mirror.applied_flush_v1 MUST have exact 1 row for this canary flush_id!
    pg_rb = _pg_readback_applied_flush(pg_dsn, flush_id=flush_id)
    if pg_rb["exact_count"] != 1:
        raise ActivateError(
            f"CANARY_READBACK_FAIL: expected 1 row in pg_mirror.applied_flush_v1 for {flush_id}, "
            f"got {pg_rb['exact_count']}"
        )

    # Readback 2: Ops D1 pg_mirror_outbox_v1 MUST have 0 rows for this canary flush_id!
    canary_outbox_rows = 0
    total_pending = None
    if ops_outbox is not None:
        canary_outbox_rows = 1 if ops_outbox.get_row(flush_id) is not None else 0
        total_pending = ops_outbox.count_pending()
        if canary_outbox_rows != 0:
            raise ActivateError(
                f"CANARY_READBACK_FAIL: canary flush {flush_id} unexpectedly appeared in ops pg_mirror_outbox_v1"
            )
        if require_zero_total_pending and total_pending != 0:
            raise ActivateError(
                f"CANARY_READBACK_FAIL: ops pg_mirror_outbox_v1 pending={total_pending} != 0"
            )

    return {
        "action": "canary",
        "status": "CANARY_OK",
        "flush_id": flush_id,
        "apply_status": apply_status,
        "applied_flush_count": pg_rb["exact_count"],
        "canary_outbox_rows": canary_outbox_rows,
        "ops_outbox_pending": total_pending,
    }


def cmd_mark_dirty(
    *,
    ops_outbox: OpsOutboxAdapter,
    tables: list[str],
    window: str | None = None,
    source: str = "manual:mark-dirty",
    logical_schema: dict[str, Any] | None = None,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, Any]:
    """Insert a `table_dirty` marker into ops D1 `pg_mirror_outbox_v1` and verify readback (SPEC §3.10)."""
    cleaned = [t.strip() for t in tables if t.strip()]
    if not cleaned:
        raise ActivateError("REFUSED: mark-dirty requires at least one --table name")
    for t in cleaned:
        if not _IDENT_RE.fullmatch(t):
            raise ActivateError(f"REFUSED: Invalid table identifier {t!r}")

    if logical_schema is not None:
        lpd.validate_logical_schema_v2(logical_schema)
        known = {str(t["name"]) for t in logical_schema["tables"]}
        unknown = sorted(set(cleaned) - known)
        if unknown:
            raise ActivateError(f"REFUSED: Unknown learning table(s) not in logical schema: {unknown}")

    if window is not None and not re.fullmatch(r"[0-9A-Za-z:_.,T+-]{1,80}", window.strip()):
        raise ActivateError(f"REFUSED: Invalid --window format {window!r}")

    now_dt = now_fn().astimezone(dt.timezone.utc)
    flush_id = f"mark-dirty-{now_dt.strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:8]}"
    created_at = utc_now_d1(now_fn)
    ops_outbox.insert_table_dirty(
        flush_id=flush_id,
        tables=cleaned,
        source=source,
        error_class="manual_mark_dirty",
        created_at=created_at,
    )

    row = ops_outbox.get_row(flush_id)
    if row is None or row.get("state") != "pending" or row.get("kind") != "table_dirty":
        raise ActivateError(f"MARK_DIRTY_READBACK_FAIL: outbox row missing or invalid for {flush_id}")

    return {
        "action": "mark-dirty",
        "status": "MARK_DIRTY_OK",
        "flush_id": flush_id,
        "tables": cleaned,
        "window": window,
        "created_at": created_at,
        "outbox_state": row["state"],
    }


# ---------------------------------------------------------------------------
# CLI Wiring
# ---------------------------------------------------------------------------
def _build_kv(args: argparse.Namespace) -> tuple[KVStore, bool]:
    if getattr(args, "kv_file", None) is not None:
        return FileKVStore(args.kv_file), False
    return (
        CloudflareRestKVStore(
            account_id=os.environ.get("CF_ACCOUNT_ID", "").strip(),
            namespace_id=os.environ.get("CF_KV_NAMESPACE_ID", "").strip(),
            api_token=os.environ.get("CF_API_TOKEN", "").strip(),
        ),
        True,
    )


def _build_ops_outbox(args: argparse.Namespace, *, required: bool = False) -> OpsOutboxAdapter | None:
    if getattr(args, "ops_sqlite", None) is not None:
        return SqliteOpsOutboxAdapter(args.ops_sqlite)
    acct = os.environ.get("CF_ACCOUNT_ID", "").strip()
    db_id = os.environ.get("CF_D1_OPS_DB_ID", "").strip()
    tok = os.environ.get("CF_API_TOKEN", "").strip()
    if acct and db_id and tok:
        return CloudflareRestOpsOutboxAdapter(account_id=acct, database_id=db_id, api_token=tok)
    if required:
        raise ActivateError("REFUSED: Supply --ops-sqlite (local) or CF_ACCOUNT_ID + CF_D1_OPS_DB_ID + CF_API_TOKEN (live)")
    return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Card #790 (S1-6) Cloud SQL Stage 1 learning mirror activation / kill / drain / readback / canary / mark-dirty CLI."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def _add_common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--kv-file", type=Path, default=None, help="Local JSON KV store file (local drill/test mode).")
        p.add_argument("--state-file", type=Path, default=None, help="Local JSON ledger file tracking kill/enable events.")
        p.add_argument("--ops-sqlite", type=Path, default=None, help="Local SQLite ops outbox DB path.")

    p_en = sub.add_parser("enable", help="Flip db:routing:v1:learning to dual_write_read_d1 (REQUIRES post-kill receipt).")
    _add_common(p_en)
    p_en.add_argument("--release-ref", required=True, help="7-40 hex git SHA.")
    p_en.add_argument("--receipt", type=Path, default=None, help="Path to gap_reload / reconcile / initial_load receipt JSON.")
    p_en.add_argument("--last-kill-at", default=None, help="Optional explicit last kill UTC timestamp.")
    p_en.add_argument("--initial-activation", action="store_true", help="Permit initial_load_g1_g11 ONLY before any kill.")
    p_en.add_argument("--use-pg-receipt", action="store_true", help="Read PG pg_mirror.parity_runs_v1 for kill/receipt history.")
    p_en.add_argument("--execute", action="store_true", help="Required for live Cloudflare KV mutation.")

    p_kill = sub.add_parser("kill", help="Kill switch: flip db:routing:v1:learning to d1_only.")
    _add_common(p_kill)
    p_kill.add_argument("--release-ref", required=True, help="7-40 hex git SHA.")
    p_kill.add_argument("--reason", default="operator_kill_switch")
    p_kill.add_argument("--record-pg", action="store_true", help="Also record kill_switch event in PG pg_mirror.parity_runs_v1.")
    p_kill.add_argument("--execute", action="store_true", help="Required for live Cloudflare KV mutation.")

    p_drain = sub.add_parser("drain", help="Wait >= 65s for KV propagation + negative cache drain, then readback.")
    _add_common(p_drain)
    p_drain.add_argument("--seconds", type=float, default=DEFAULT_DRAIN_SECONDS)
    p_drain.add_argument("--expect-mode", default=None, choices=sorted(ALLOWED_ROUTING_MODES))
    p_drain.add_argument("--check-pg", action="store_true", help="Also check PG applied_flush_v1 delta during drain.")

    p_rb = sub.add_parser("readback", help="Read back db:routing:v1:learning + optional PG/outbox stats.")
    _add_common(p_rb)
    p_rb.add_argument("--expect-mode", default=None, choices=sorted(ALLOWED_ROUTING_MODES))
    p_rb.add_argument("--check-pg", action="store_true")

    p_can = sub.add_parser("canary", help="Send signed canary flush and verify applied_flush_v1==1 & outbox==0.")
    _add_common(p_can)
    p_can.add_argument("--apply-url", default=None, help="Controller /internal/pg-mirror/learning/apply URL.")
    p_can.add_argument("--local-canary-apply", action="store_true", help="Local PG drill mode (inserts canary directly).")
    p_can.add_argument("--require-zero-pending", action="store_true")
    p_can.add_argument("--execute", action="store_true", help="Required for live HTTP canary.")

    p_md = sub.add_parser("mark-dirty", help="Record manual table_dirty in ops pg_mirror_outbox_v1 (SPEC §3.10).")
    _add_common(p_md)
    p_md.add_argument("--table", required=True, action="append", help="Table name (repeatable or comma-separated).")
    p_md.add_argument("--window", default=None, help="Optional affected date/key window note.")
    p_md.add_argument("--source", default="manual:mark-dirty")
    p_md.add_argument("--logical-schema", type=Path, default=None, help="Optional learning logical schema to validate table names.")
    p_md.add_argument("--execute", action="store_true", help="Required for live ops D1 mutation.")

    args = parser.parse_args(argv)
    pg_dsn = (os.environ.get("PG_DSN") or os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()

    try:
        if args.command == "enable":
            kv, is_live = _build_kv(args)
            if is_live and not args.execute:
                raise ActivateError("REFUSED: Live KV enable requires --execute")
            ledger = FileStateLedger(args.state_file) if args.state_file else None
            use_dsn = pg_dsn if (args.use_pg_receipt and pg_dsn) else None
            res = cmd_enable(
                kv=kv,
                release_ref=args.release_ref,
                receipt_path=args.receipt,
                ledger=ledger,
                pg_dsn=use_dsn,
                explicit_last_kill_at=args.last_kill_at,
                allow_initial_activation=args.initial_activation,
            )
        elif args.command == "kill":
            kv, is_live = _build_kv(args)
            if is_live and not args.execute:
                raise ActivateError("REFUSED: Live KV kill requires --execute")
            ledger = FileStateLedger(args.state_file) if args.state_file else None
            use_dsn = pg_dsn if (args.record_pg and pg_dsn) else None
            res = cmd_kill(
                kv=kv,
                release_ref=args.release_ref,
                reason=args.reason,
                ledger=ledger,
                pg_dsn=use_dsn,
            )
        elif args.command == "drain":
            kv, is_live = _build_kv(args)
            use_dsn = pg_dsn if (args.check_pg and pg_dsn) else None
            res = cmd_drain(
                kv=kv,
                seconds=args.seconds,
                expect_mode=args.expect_mode,
                is_live_kv=is_live,
                pg_dsn=use_dsn,
            )
        elif args.command == "readback":
            kv, _ = _build_kv(args)
            ops = _build_ops_outbox(args, required=False)
            use_dsn = pg_dsn if (args.check_pg and pg_dsn) else None
            res = cmd_readback(
                kv=kv,
                expect_mode=args.expect_mode,
                pg_dsn=use_dsn,
                ops_outbox=ops,
            )
        elif args.command == "canary":
            kv, is_live = _build_kv(args)
            if (is_live or not args.local_canary_apply) and not args.execute:
                raise ActivateError("REFUSED: Live canary requires --execute")
            if not pg_dsn:
                raise ActivateError("REFUSED: PG_DSN or CLOUDSQL_TEST_PG_DSN is required for canary readback")
            ops = _build_ops_outbox(args, required=False)
            res = cmd_canary(
                kv=kv,
                pg_dsn=pg_dsn,
                ops_outbox=ops,
                apply_url=args.apply_url,
                local_canary_apply=args.local_canary_apply,
                require_zero_total_pending=args.require_zero_pending,
            )
        elif args.command == "mark-dirty":
            is_live_ops = args.ops_sqlite is None
            if is_live_ops and not args.execute:
                raise ActivateError("REFUSED: Live ops D1 mark-dirty requires --execute")
            ops = _build_ops_outbox(args, required=True)
            assert ops is not None
            tables: list[str] = []
            for raw_t in args.table:
                tables.extend(part.strip() for part in raw_t.split(",") if part.strip())
            lschema = json.loads(args.logical_schema.read_text(encoding="utf-8")) if args.logical_schema else None
            res = cmd_mark_dirty(
                ops_outbox=ops,
                tables=tables,
                window=args.window,
                source=args.source,
                logical_schema=lschema,
            )
        else:  # pragma: no cover
            raise ActivateError(f"Unknown command {args.command!r}")
    except (ActivateError, grl.GapReloadError) as exc:
        sys.stderr.write(f"ACTIVATE_FAILED: {lpd.sanitize_error_text(str(exc), pg_dsn)}\n")
        return exc.exit_code
    except Exception as exc:
        sys.stderr.write(f"ACTIVATE_FAILED: {lpd.format_safe_pg_error(exc, dsn=pg_dsn)}\n")
        return EXIT_ERROR

    print(json.dumps(res, indent=2, ensure_ascii=False))
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
