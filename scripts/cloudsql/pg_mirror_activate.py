#!/usr/bin/env python3
"""Card #790 (S1-6 r8): Activation, Kill Switch, Quiesce Check, Drain, Readback, Canary, and Mark-Dirty CLI
for Cloud SQL Stage 1 (`learning` domain dual-write mirror).

==============================================================================
OPERATIONAL RUNBOOK & E-7 GOVERNANCE (SPEC §3.7, §3.10, §4.1, §11-6..§11-8, §13-3, §14-1..§14-6, §15-3..§15-4, 12/23 Appendix #9, 12/23 補三, S-G)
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
   a) Enable dual-write with the 12/20 import + G1-G11 verification receipt and
      prod logical schema (verifies 100% learning table coverage, 0 PG applied
      flushes, 0 prior PG `__kill_switch__` events, 0 lingering capture triggers,
      and 0 pending ops outbox items):
        pg_mirror_activate.py enable --release-ref <sha> \\
          --logical-schema <prod_learning.json> \\
          --receipt <import_g1_g11_receipt.json> --initial-activation --execute
   b) Verify KV readback:
        pg_mirror_activate.py readback --expect-mode dual_write_read_d1
   c) Drain >= 65 s (KV propagation <= 60 s + negative cache drain >= 65 s):
        pg_mirror_activate.py drain --seconds 65 --expect-mode dual_write_read_d1
   d) Run canary flush (signed via S1-3 `ml-controller/pg_mirror/mac.py`) and
      verify `sv_mirror.applied_flush_v1` == 1 row for the canary flush_id and
      `pg_mirror_outbox_v1` == 0 rows for the canary:
        pg_mirror_activate.py canary --apply-url <controller_apply_url> --execute
   e) Run read-only `quiesce-check` (SPEC §14-1) at `>= flip_at + 65s + 15min` to
      confirm no pre-flip `d1_only` Cloud Run job is still writing to learning D1;
      if any old job was running, wait for it to finish and run `mark-dirty` on
      its written tables so `#748` catch-up reconciles them:
        pg_mirror_activate.py quiesce-check --enable-at <flip_at_iso> --out <quiesce.json>

4. Kill Switch & Rollback Sequence (D5, SPEC §3.7, §13-3 K1, SECURITY_REVIEW S-G):
   a) Flip KV to `d1_only` immediately AND record `__kill_switch__` in PG
      `sv_mirror.parity_runs_v1` (0 deployments required, D1 unaffected):
        pg_mirror_activate.py kill --release-ref <sha> --reason "<reason>" --execute
      IMPORTANT (CR r6 S1): Always stop dual-write via `pg_mirror_activate.py kill` —
      NEVER delete `db:routing:v1:learning` or hand-edit it to an unrecognized value.
      Even if the key is deleted or corrupted after prior activation, `enable` treats
      any effective routing != `dual_write_read_d1` as killed and enforces `--post-kill`.
   b) Drain >= 65 s and observe post-drain window verifying 0 non-canary mirror writes:
        pg_mirror_activate.py drain --seconds 65 --observe-seconds 15 \\
          --expect-mode d1_only --check-pg
   c) **MANDATORY E-7 RULES (SECURITY_REVIEW S-G & SPEC §13-3 K1)**:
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
      - **Rule E-7.3 (Mandatory K1/K2 Post-Kill Recovery Sequence, SPEC §13-3 / §14-1 / §14-6, Wei 12/22 AQ)**:
        Re-enabling after `kill` opens dual-write FIRST so ZERO D1 writes are
        dropped between COPY and enable (Stage 1 never reads PG, so temporary PG
        divergence during reload does not affect trading; daily parity does not
        count toward acceptance until `reload_pending` is cleared):
          1) Step 1 — Turn on dual-write + mark `reload_pending` (`enable_at`) in PG:
               pg_mirror_activate.py enable --post-kill --release-ref <sha> \\
                 --logical-schema <prod_learning.json> --execute
          2) Step 2 — Wait `>= enable_at + 65s + 15min` (65s KV propagation +
             15-min Worker cron/queue wall-clock ceiling; controller service reloads
             routing every 60s), then run read-only `quiesce-check` to prove ZERO
             Cloud Run jobs from S1-0 inventory started before `enable_at + 65s` are
             still running:
               pg_mirror_activate.py quiesce-check --out <quiesce_receipt.json>
          3) Step 3 — Run `gap_reload_learning.py --post-kill --quiesce-receipt <quiesce_receipt.json>`
             under PG capture triggers (holds PG advisory lock `5810014` per SPEC §13-5;
             re-verifies capture triggers before TRUNCATE+COPY per K4 / §14-3; clears
             pre-export `needs_weekend_reload` rows per K3 / §14-2).
          4) Step 4 — Verify receipt & clear `reload_pending` (in Stage 1, "reconcile
             receipt" in CLAUDE.md refers to the PG-verified `gap_reload` receipt, §13-7):
               pg_mirror_activate.py enable --complete-post-kill --release-ref <sha> \\
                 --logical-schema <prod_learning.json> --receipt <receipt.json> --execute
             Strictly verifies:
               * `started_at >= enable_at + 65s` and `completed_at > enable_at + 65s`
                 (missing `started_at` or `enable_at` is REFUSED fail-closed, K2 / §14-1)
               * `diff_count == 0`, 100% learning table coverage, PG `parity_runs_v1` cross-check
               * 0 lingering `sv_gc_trg_%` capture triggers (§11-7)
               * 0 pending OR `needs_weekend_reload` rows in `reconcile_queue_v1` and ops outbox (§11-8 / K3 §14-2)
        Running `gap_reload` while still in `d1_only` and calling `enable` directly
        without `--post-kill` is REFUSED fail-closed (K1).
        `--initial-activation` is strictly forbidden once any flush or kill exists in PG.
   d) Priority: use kill switch first; code rollback only if necessary. PITR is
      reserved strictly for PG-side corruption and executed only by M1-c human
      account (never runtime SAs, per SECURITY_REVIEW S-H).

5. Manual T1 Writes / Backfill Migrations (SPEC §3.10, F6):
   - After any manual `tools/` or `wrangler` write to learning D1, immediately mark
     affected table(s) dirty so catch-up reconciles them:
       pg_mirror_activate.py mark-dirty --table <t1[,t2...]> --execute
   - `--window` is NOT supported in Stage 1 S1-6 (ops outbox schema has no window
     column) and is rejected fail-closed; use `gap_reload_learning.py --tables ...`
     for historical backfill outside catch-up's keyrange window.

6. Credential & Logging Hygiene (E1, SECURITY_REVIEW S-F):
   - Never pass PG DSN, passwords, CF API tokens, or `PG_MIRROR_HMAC_KEY` in argv.
   - Never log raw DSNs, tokens, HMAC keys/signatures, SQL payloads, or apply
     response bodies.

7. Parity Same-Day `diff` Terminal State — Manual Unblock Procedure
   (SPEC 12/23 Appendix #9 & 12/23 補三 #3; prerequisite for 12/30 dual-write flip):
   - Invariant: Once any table records `status='diff'` for a `run_date` (`daily`:
     `level IN ('L0','L1','L2')`; `weekly`: `level = 'weekly'`), that day is terminal
     `diff` (`acceptance=false`) even after catch-up/reconciliation and rerun. There is
     intentionally NO automated CLI unblock command; `daily` resets naturally on the
     next trading day, while `weekly` resets naturally on the next weekly run.
   - If M1-c must manually unblock a `run_date` (ONLY after root-cause investigation and
     verified reconciliation proving PG == D1), M1-c MUST clear BOTH PG and Worker KV
     together and leave an audit record (board card / incident log with `run_date`,
     `mode`, affected tables, root cause, reconciliation proof, archived KV state, and
     UTC timestamp):
     a) Inspect first, then delete ONLY that date+mode's `status='diff'` data-table rows
        in PG `sv_mirror.parity_runs_v1` (via Auth Proxy as admin; NEVER delete control
        marker rows where `left(table_name, 2) = '__'`; use `left(table_name, 2) <> '__'`
        rather than SQL `LIKE` because `_` is a single-character wildcard):
          -- Daily (`mode=daily`):
          SELECT run_id, run_date, table_name, level, diff_count, status
            FROM sv_mirror.parity_runs_v1
           WHERE run_date = '<YYYY-MM-DD>' AND status = 'diff'
             AND level IN ('L0', 'L1', 'L2') AND left(table_name, 2) <> '__';
          DELETE FROM sv_mirror.parity_runs_v1
           WHERE run_date = '<YYYY-MM-DD>' AND status = 'diff'
             AND level IN ('L0', 'L1', 'L2') AND left(table_name, 2) <> '__';
          -- Weekly (`mode=weekly`):
          SELECT run_id, run_date, table_name, level, diff_count, status
            FROM sv_mirror.parity_runs_v1
           WHERE run_date = '<YYYY-MM-DD>' AND status = 'diff'
             AND level = 'weekly' AND left(table_name, 2) <> '__';
          DELETE FROM sv_mirror.parity_runs_v1
           WHERE run_date = '<YYYY-MM-DD>' AND status = 'diff'
             AND level = 'weekly' AND left(table_name, 2) <> '__';
     b) BEFORE deleting KV state, read and archive the JSON contents of
        `pg_mirror:parity:state:<mode>:<YYYY-MM-DD>` into the audit record (deleting
        this key also removes the day's accumulated `unexpected_vacuous_tables` list;
        if that list is non-empty, M1-c MUST complete the §8 root-cause review and
        sign-off before counting any rerun as passed). Then delete BOTH corresponding
        Worker KV keys for that `<mode>` (`daily` or `weekly`) so Worker does not no-op
        on terminal `diff` and monitoring does not read stale `diff`:
          - Per-day segmented state key: `pg_mirror:parity:state:<mode>:<YYYY-MM-DD>`
            (i.e. `pg_mirror:parity:state:daily:<YYYY-MM-DD>` or
            `pg_mirror:parity:state:weekly:<YYYY-MM-DD>`)
          - Latest summary key: `pg_mirror:parity:v1:<mode>`
            (i.e. `pg_mirror:parity:v1:daily` or `pg_mirror:parity:v1:weekly`)
     c) Read back PG (`SELECT COUNT(*) ... WHERE status = 'diff' AND left(table_name, 2) <> '__'` == 0)
        and both KV keys (HTTP 404 / absent), then trigger a fresh parity rerun and
        verify `acceptance=true` (plus §8 sign-off if archived KV state had unexpected
        empty tables) before recording the unblock completion in the audit log.

8. Parity Acceptance Judgment Rule — Worker-to-Controller 260s Timeout + Unexpected
   Empty Tables (SPEC 12/23 補三 #1–#2; prerequisite for 12/30 flip & 1/6 exit gate):
   - Scope difference from Appendix #6: Appendix #6's 503/timeout preservation covers
     D1 timeouts inside controller. When the Worker waits on controller and hits the
     Worker fetch timeout (`260 s` = `time_budget_sec 240s + 20s`, logged as
     `failed: /internal/pg-mirror/learning/parity mode=<daily|weekly> ... error_class=timeout`),
     the timed-out segment's response body never reaches Worker, so any in-flight
     unexpected-empty table list from that segment is lost before the retry re-compares
     D1 vs PG (same-day `diff` rows are still preserved in PG per Appendix #7).
   - Mandatory M1-c judgment rule (applied to daily/weekly acceptance & 1/6 Stage 1 exit):
     If a day's logs show:
       (1) Worker-waiting-for-controller timeout (`error_class=timeout` on
           `/internal/pg-mirror/learning/parity`, 260 s), AND
       (2) BEFORE the rerun, unexpected empty table(s) occurred — checked via BOTH:
           - Controller log: `[pg_mirror.parity] run_complete` with `unexpected_vacuous=` > 0
             (NOTE: if `[pg_mirror.parity] run_complete` is missing because controller
             aborted mid-run, logs and PG rows may be incomplete and M1-c MUST NOT
             assume there were zero unexpected empty tables; inspect and sign off).
           - PG `sv_mirror.parity_runs_v1` (distinguishes unexpected
             `vacuous_reason = 'window_empty_both_sides'` from expected empty reasons
             such as `'table_empty'` or `'no_new_rows_since:...'`):
               SELECT DISTINCT table_name
                 FROM sv_mirror.parity_runs_v1
                WHERE run_date = '<YYYY-MM-DD>' AND status = 'skipped'
                  AND metrics_json::jsonb->>'parity_status' = 'vacuous'
                  AND metrics_json::jsonb->>'vacuous_reason' = 'window_empty_both_sides';
     then that day does NOT automatically count as passed (`acceptance=true` alone is
     insufficient). M1-c MUST inspect the controller/Worker logs, verify why those
     table(s) were unexpectedly empty before the rerun (confirming no silent data loss),
     and record explicit M1-c sign-off in the board/exit record before counting the day
     toward Stage 1 exit acceptance.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from pathlib import Path
import re
import subprocess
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

import formal_pg_conn as fpc  # noqa: E402
import gap_reload_learning as grl  # noqa: E402
import load_pg_domain as lpd  # noqa: E402

PgTarget = str | fpc.PgConnSpec


def _open_pg_conn(pg_target: PgTarget) -> Any:
    """Open PG connection from either a formal PgConnSpec (local cloud-sql-proxy) or a validated DSN."""
    if isinstance(pg_target, fpc.PgConnSpec):
        return pg_target.open_connection()
    grl.validate_safe_pg_dsn(pg_target)
    import psycopg  # type: ignore

    return psycopg.connect(pg_target)


def _validate_pg_target(pg_target: PgTarget) -> None:
    if isinstance(pg_target, fpc.PgConnSpec):
        if pg_target.is_formal:
            fpc.validate_formal_connect_kwargs(pg_target.connect_kwargs)
        else:
            grl.validate_safe_pg_dsn(pg_target.dsn)
    else:
        grl.validate_safe_pg_dsn(pg_target)

ROUTING_KV_KEY = "db:routing:v1:learning"
# Aligned with S1-3 (PR #747): PostgreSQL reserves `pg_*` schema prefixes (SQLSTATE 42939).
MIRROR_SCHEMA = grl.MIRROR_SCHEMA
MODE_D1_ONLY = "d1_only"
MODE_DUAL_WRITE = "dual_write_read_d1"
ALLOWED_ROUTING_MODES: frozenset[str] = frozenset({MODE_D1_ONLY, MODE_DUAL_WRITE})

DEFAULT_DRAIN_SECONDS = 65
MIN_PROD_DRAIN_SECONDS = 65
MAX_FUTURE_CLOCK_SKEW_SEC = 300
QUIESCE_RECEIPT_SCHEMA = grl.QUIESCE_RECEIPT_SCHEMA
QUIESCE_PROPAGATION_SEC = grl.QUIESCE_PROPAGATION_SEC
WORKER_MAX_WALL_SEC = grl.WORKER_MAX_WALL_SEC
QUIESCE_TOTAL_WAIT_SEC = grl.QUIESCE_TOTAL_WAIT_SEC
DEFAULT_CLOUD_RUN_REGION = "asia-east1"
DEFAULT_LEARNING_WRITER_INVENTORY = REPO_ROOT / "scripts" / "cloudsql" / "learning_writer_inventory.json"
DEFAULT_RUNTIME_IDENTITIES_PATH = REPO_ROOT / "infra" / "gcp-runtime-identities.json"
_JOB_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]*$")

VALID_POST_KILL_RECEIPT_TYPES: frozenset[str] = frozenset({"gap_reload"})
VALID_INITIAL_RECEIPT_TYPES: frozenset[str] = frozenset({"gap_reload", "initial_load_g1_g11"})
VALID_RECEIPT_STATUSES: frozenset[str] = frozenset({"OK", "PASS", "PASSED", "GAP_RELOAD_OK"})

_SHA_RE = re.compile(r"^[0-9a-fA-F]{7,40}$")
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_REFUSED = 2


class ActivateError(RuntimeError):
    """Fail-closed operational error."""

    exit_code: int = EXIT_ERROR


class ReceiptGateError(ActivateError):
    """Fail-closed post-kill / coverage receipt gate violation (SPEC §3.7 / S-G / F4)."""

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
    """Parse KV `db:routing:v1:learning` with SPEC §3.7 fail-safe semantics."""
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


def _load_pg_mirror_mac() -> Any:
    """F8: Import canonical HMAC signer from S1-3 `ml-controller/pg_mirror/mac.py` (single owner)."""
    ml_ctrl = str(REPO_ROOT / "ml-controller")
    if ml_ctrl not in sys.path:
        sys.path.insert(0, ml_ctrl)
    try:
        from pg_mirror import mac as pg_mac  # type: ignore
    except ImportError as exc:
        raise ActivateError(
            "REFUSED: S1-3 `ml-controller/pg_mirror/mac.py` is required for signed HTTP canary "
            f"(single HMAC owner; import failed: {exc})"
        ) from None
    return pg_mac


def expected_learning_tables_from_schema(
    logical_schema: dict[str, Any],
    *,
    exclusions: dict[str, Any] | None = None,
) -> set[str]:
    """Return the exact set of non-excluded `learning` table names from a v2 logical schema."""
    lpd.validate_logical_schema_v2(logical_schema)
    domain = str(logical_schema["domain"])
    if domain != "learning":
        raise ReceiptGateError(f"REFUSED: Logical schema domain={domain!r} != 'learning'")
    excl = exclusions if exclusions is not None else lpd.DEFAULT_EXCLUSIONS
    tables = {
        str(t["name"])
        for t in logical_schema["tables"]
        if not lpd._is_excluded_table(domain, str(t["name"]), excl)
    }
    if not tables:
        raise ReceiptGateError("REFUSED: Logical schema has 0 non-excluded learning tables")
    return tables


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


# N4: Single-owner ops outbox via `#748` `ml-controller/pg_mirror/outbox.py` (`OpsD1OutboxStore`).
# Hand-rolled SQLite / Cloudflare REST SQL against `pg_mirror_outbox_v1` has been removed.
OpsOutboxStore = grl.OutboxStoreProtocol


def _ops_get_normalized(ops_outbox: OpsOutboxStore, flush_id: str) -> dict[str, Any] | None:
    row = ops_outbox.get(flush_id)
    if row is None:
        return None
    return grl._normalize_outbox_entry(row)


def _ops_insert_table_dirty(
    ops_outbox: OpsOutboxStore,
    *,
    flush_id: str,
    tables: list[str],
    source: str,
    error_class: str,
    created_at: str,
) -> None:
    try:
        pg_outbox = grl._load_pg_mirror_outbox()
        entry = pg_outbox.OutboxEntry(
            flush_id=flush_id,
            domain="learning",
            source=source,
            kind="table_dirty",
            tables=list(tables),
            keys=None,
            entry_count=max(1, len(tables)),
            payload_parts=0,
            payload_mac=None,
            error_class=error_class,
            state="pending",
            attempts=0,
            created_at=created_at,
        )
    except grl.GapReloadError:
        from types import SimpleNamespace

        entry = SimpleNamespace(
            flush_id=flush_id,
            domain="learning",
            source=source,
            kind="table_dirty",
            tables=list(tables),
            keys=None,
            entry_count=max(1, len(tables)),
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
    ops_outbox.put(entry)


def _pg_check_no_lingering_capture_triggers(pg_dsn: PgTarget, *, schema: str = "learning") -> dict[str, int]:
    """N2 (SPEC §11-7): Verify 0 lingering `sv_gc_trg_%` triggers / `sv_gc_fn_%` functions in PG."""
    with _open_pg_conn(pg_dsn) as conn:
        grl.assert_no_lingering_capture_triggers(conn, schema=schema)
    return {"lingering_capture_triggers": 0, "lingering_capture_functions": 0}


def _pg_count_pending_reconcile_queue(pg_dsn: PgTarget) -> int:
    """Count pending rows in PG `sv_mirror.reconcile_queue_v1` (SPEC §11-8 pre-enable catch-up gate)."""
    m_schema = grl._safe_ident(MIRROR_SCHEMA)
    with _open_pg_conn(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                  FROM information_schema.tables
                 WHERE table_schema = %s AND table_name = 'reconcile_queue_v1'
                """,
                (MIRROR_SCHEMA,),
            )
            if cur.fetchone() is None:
                return 0
            cur.execute(f"SELECT COUNT(*) FROM {m_schema}.reconcile_queue_v1 WHERE state = 'pending'")
            return int(cur.fetchone()[0])


def _pg_count_needs_weekend_reconcile_queue(pg_dsn: PgTarget) -> int:
    """K3 (SPEC §14-2): Count `needs_weekend_reload` rows in PG `sv_mirror.reconcile_queue_v1`."""
    m_schema = grl._safe_ident(MIRROR_SCHEMA)
    with _open_pg_conn(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                  FROM information_schema.tables
                 WHERE table_schema = %s AND table_name = 'reconcile_queue_v1'
                """,
                (MIRROR_SCHEMA,),
            )
            if cur.fetchone() is None:
                return 0
            cur.execute(
                f"SELECT COUNT(*) FROM {m_schema}.reconcile_queue_v1 WHERE state = 'needs_weekend_reload'"
            )
            return int(cur.fetchone()[0])


# ---------------------------------------------------------------------------
# PG Helper Queries (formal PgConnSpec or DSN gated via grl.validate_safe_pg_dsn)
# ---------------------------------------------------------------------------
def _pg_query_prior_activation_signals(pg_dsn: PgTarget) -> dict[str, Any]:
    """F1 (SPEC §15-4): Detect whether PG has prior non-canary flushes or prior enable history.

    Used to detect implicit kills (KV == `d1_only` with no `__kill_switch__` row in PG — e.g. PG
    was down during `kill` or KV was manually flipped to `d1_only`) so direct `enable` is blocked
    and `--post-kill` is allowed and backfills `__kill_switch__`.
    """
    non_canary_applied = 0
    has_prior_enable_in_pg = False
    m_schema = grl._safe_ident(MIRROR_SCHEMA)

    with _open_pg_conn(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                  FROM information_schema.tables
                 WHERE table_schema = %s AND table_name = 'applied_flush_v1'
                """,
                (MIRROR_SCHEMA,),
            )
            if cur.fetchone() is not None:
                cur.execute(f"SELECT COUNT(*) FROM {m_schema}.applied_flush_v1 WHERE source <> 'canary'")
                non_canary_applied = int(cur.fetchone()[0])

            cur.execute(
                """
                SELECT 1
                  FROM information_schema.tables
                 WHERE table_schema = %s AND table_name = 'parity_runs_v1'
                """,
                (MIRROR_SCHEMA,),
            )
            if cur.fetchone() is not None:
                cur.execute(
                    f"""
                    SELECT 1
                      FROM {m_schema}.parity_runs_v1
                     WHERE table_name IN ('__enable__', '__reload_pending__')
                     LIMIT 1
                    """
                )
                has_prior_enable_in_pg = cur.fetchone() is not None

    return {
        "non_canary_applied_count": non_canary_applied,
        "has_prior_enable_in_pg": has_prior_enable_in_pg,
    }


def _pg_record_enable_event(
    pg_dsn: PgTarget,
    *,
    enabled_at: str,
    release_ref: str,
    initial_activation: bool,
) -> bool:
    """F1 (SPEC §15-4): Record `__enable__` event in PG `sv_mirror.parity_runs_v1` so future implicit kills are always detected."""
    m_schema = grl._safe_ident(MIRROR_SCHEMA)
    with _open_pg_conn(pg_dsn) as conn:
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
            run_id = f"enable-{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
            cur.execute(
                f"""
                INSERT INTO {m_schema}.parity_runs_v1
                  (run_id, run_date, table_name, level, metrics_json, diff_count, status)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    run_id,
                    enabled_at[:10],
                    "__enable__",
                    "L0",
                    json.dumps(
                        {
                            "event": "enable",
                            "enabled_at": enabled_at,
                            "release_ref": release_ref,
                            "initial_activation": bool(initial_activation),
                        },
                        separators=(",", ":"),
                    ),
                    0,
                    "ok",
                ),
            )
        conn.commit()
    return True


def _pg_query_receipt_and_kill_history(
    pg_dsn: PgTarget,
) -> tuple[dt.datetime | None, dict[str, Any] | None, dict[str, dict[str, Any]], int, int]:
    """Query PG `sv_mirror` for kill history, receipts by run_id, applied_flush_v1 count, and kill row count.

    Filters `parity_runs_v1` to `table_name IN ('__gap_reload__', '__reconcile__', '__kill_switch__')`
    so daily parity rows are never scanned (CR r1 suggestion #2).
    """
    latest_kill: dt.datetime | None = None
    latest_receipt: dict[str, Any] | None = None
    latest_receipt_ts: dt.datetime | None = None
    receipts_by_run_id: dict[str, dict[str, Any]] = {}
    applied_flush_count = 0
    kill_row_count = 0
    m_schema = grl._safe_ident(MIRROR_SCHEMA)

    with _open_pg_conn(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                  FROM information_schema.tables
                 WHERE table_schema = %s AND table_name = 'applied_flush_v1'
                """,
                (MIRROR_SCHEMA,),
            )
            if cur.fetchone() is not None:
                cur.execute(f"SELECT COUNT(*) FROM {m_schema}.applied_flush_v1")
                applied_flush_count = int(cur.fetchone()[0])

            cur.execute(
                """
                SELECT 1
                  FROM information_schema.tables
                 WHERE table_schema = %s AND table_name = 'parity_runs_v1'
                """,
                (MIRROR_SCHEMA,),
            )
            if cur.fetchone() is None:
                return None, None, {}, applied_flush_count, 0

            cur.execute(
                f"""
                SELECT run_id, run_date, table_name, level, metrics_json, diff_count, status
                  FROM {m_schema}.parity_runs_v1
                 WHERE table_name IN ('__gap_reload__', '__kill_switch__')
                 ORDER BY run_date DESC, run_id DESC
                """
            )
            for run_id, _run_date, table_name, _level, metrics_raw, diff_count, status in cur.fetchall():
                metrics = json.loads(metrics_raw) if isinstance(metrics_raw, str) else (metrics_raw or {})
                if not isinstance(metrics, dict):
                    continue
                tname = str(table_name or "").strip()
                ev_type = str(metrics.get("event") or "").strip().lower()
                rtype = str(metrics.get("receipt_type") or "").strip().lower()
                if not rtype and tname == "__gap_reload__":
                    rtype = "gap_reload"
                st = str(status or "").strip().upper()
                ts_raw = metrics.get("completed_at") or metrics.get("killed_at")
                if not ts_raw:
                    continue
                ts = parse_utc_ts(ts_raw, field_name=f"parity_runs_v1[{run_id}]")
                if tname == "__kill_switch__" or ev_type == "kill_switch":
                    kill_row_count += 1
                    if latest_kill is None or ts > latest_kill:
                        latest_kill = ts
                elif (
                    tname == "__gap_reload__"
                    and rtype in VALID_POST_KILL_RECEIPT_TYPES
                    and st in VALID_RECEIPT_STATUSES
                    and int(diff_count or 0) == 0
                ):
                    raw_tbls = metrics.get("tables_reloaded")
                    tbl_list = [str(t) for t in raw_tbls] if isinstance(raw_tbls, list) else []
                    rec_obj = {
                        "receipt_type": rtype,
                        "domain": "learning",
                        "run_id": str(run_id),
                        "started_at": metrics.get("started_at"),
                        "completed_at": ts.isoformat().replace("+00:00", "Z"),
                        "diff_count": 0,
                        "status": st,
                        "tables_reloaded": tbl_list,
                        "tables_sha256": metrics.get("tables_sha256"),
                        "catchup_reconciled_rows": int(metrics.get("catchup_reconciled_rows") or 0),
                        "source": f"{MIRROR_SCHEMA}.parity_runs_v1",
                    }
                    receipts_by_run_id[str(run_id)] = rec_obj
                    if latest_receipt_ts is None or ts > latest_receipt_ts:
                        latest_receipt_ts = ts
                        latest_receipt = rec_obj
    return latest_kill, latest_receipt, receipts_by_run_id, applied_flush_count, kill_row_count


def _pg_query_active_reload_pending(pg_dsn: PgTarget) -> dict[str, Any] | None:
    """K1 (SPEC §13-3): Return active `reload_pending` marker from PG `sv_mirror.parity_runs_v1`, or None."""
    m_schema = grl._safe_ident(MIRROR_SCHEMA)
    latest_pending: dict[str, Any] | None = None
    latest_pending_ts: dt.datetime | None = None
    latest_cleared_ts: dt.datetime | None = None
    latest_kill_ts: dt.datetime | None = None

    with _open_pg_conn(pg_dsn) as conn:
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
                SELECT run_id, metrics_json, status
                  FROM {m_schema}.parity_runs_v1
                 WHERE table_name IN ('__reload_pending__', '__kill_switch__')
                 ORDER BY run_date DESC, run_id DESC
                """
            )
            for run_id, metrics_raw, _status in cur.fetchall():
                metrics = json.loads(metrics_raw) if isinstance(metrics_raw, str) else (metrics_raw or {})
                if not isinstance(metrics, dict):
                    continue
                ev = str(metrics.get("event") or "").strip().lower()
                if ev == "reload_pending":
                    if not metrics.get("enable_at"):
                        raise ReceiptGateError(
                            f"REFUSED: PG reload_pending row {run_id!r} is missing required enable_at (K2 / SPEC §14-1)"
                        )
                    ts = parse_utc_ts(metrics["enable_at"], field_name=f"reload_pending[{run_id}].enable_at")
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
                    ts = parse_utc_ts(metrics["cleared_at"], field_name=f"reload_pending_cleared[{run_id}].cleared_at")
                    if latest_cleared_ts is None or ts > latest_cleared_ts:
                        latest_cleared_ts = ts
                elif ev == "kill_switch" and metrics.get("killed_at"):
                    ts = parse_utc_ts(metrics["killed_at"], field_name=f"kill_switch[{run_id}].killed_at")
                    if latest_kill_ts is None or ts > latest_kill_ts:
                        latest_kill_ts = ts

    if latest_pending is None or latest_pending_ts is None:
        return None
    if latest_cleared_ts is not None and latest_cleared_ts >= latest_pending_ts:
        return None
    if latest_kill_ts is not None and latest_kill_ts >= latest_pending_ts:
        return None
    return latest_pending


def _pg_record_reload_pending(
    pg_dsn: PgTarget,
    *,
    enable_at: str,
    last_kill_at: str | None,
    release_ref: str,
) -> str:
    """K1 (SPEC §13-3): Persist `reload_pending` marker in PG `sv_mirror.parity_runs_v1`."""
    m_schema = grl._safe_ident(MIRROR_SCHEMA)
    with _open_pg_conn(pg_dsn) as conn:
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
                raise ReceiptGateError(
                    f"REFUSED: {MIRROR_SCHEMA}.parity_runs_v1 missing; cannot record reload_pending (K1 / SPEC §13-3)"
                )
            run_id = f"post-kill-pending-{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
            cur.execute(
                f"""
                INSERT INTO {m_schema}.parity_runs_v1
                  (run_id, run_date, table_name, level, metrics_json, diff_count, status)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    run_id,
                    enable_at[:10],
                    "__reload_pending__",
                    "L0",
                    json.dumps(
                        {
                            "event": "reload_pending",
                            "state": "pending",
                            "enable_at": enable_at,
                            "last_kill_at": last_kill_at,
                            "release_ref": release_ref,
                        },
                        separators=(",", ":"),
                    ),
                    0,
                    "skipped",
                ),
            )
        conn.commit()
    return run_id


def _pg_clear_reload_pending(
    pg_dsn: PgTarget,
    *,
    cleared_at: str,
    enable_at: str,
    receipt_run_id: str,
    release_ref: str,
) -> str:
    """K1 (SPEC §13-3): Clear active `reload_pending` marker in PG `sv_mirror.parity_runs_v1` after verified gap_reload."""
    m_schema = grl._safe_ident(MIRROR_SCHEMA)
    with _open_pg_conn(pg_dsn) as conn:
        with conn.cursor() as cur:
            run_id = f"post-kill-cleared-{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
            cur.execute(
                f"""
                INSERT INTO {m_schema}.parity_runs_v1
                  (run_id, run_date, table_name, level, metrics_json, diff_count, status)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    run_id,
                    cleared_at[:10],
                    "__reload_pending__",
                    "L0",
                    json.dumps(
                        {
                            "event": "reload_pending_cleared",
                            "state": "cleared",
                            "cleared_at": cleared_at,
                            "enable_at": enable_at,
                            "receipt_run_id": receipt_run_id,
                            "release_ref": release_ref,
                        },
                        separators=(",", ":"),
                    ),
                    0,
                    "ok",
                ),
            )
        conn.commit()
    return run_id


def _pg_record_kill_event(pg_dsn: PgTarget, *, killed_at: str, release_ref: str, reason: str) -> bool:
    """F4b: Persist `__kill_switch__` event in PG `sv_mirror.parity_runs_v1` (fail-closed if table absent)."""
    m_schema = grl._safe_ident(MIRROR_SCHEMA)
    with _open_pg_conn(pg_dsn) as conn:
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
                raise ActivateError(
                    f"KILL_PG_RECORD_FAIL: {MIRROR_SCHEMA}.parity_runs_v1 missing (KV flipped to d1_only, "
                    "but PG __kill_switch__ could not be recorded)"
                )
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


def _pg_readback_applied_flush(
    pg_dsn: PgTarget,
    *,
    flush_id: str | None = None,
    exclude_canary: bool = False,
) -> dict[str, Any]:
    m_schema = grl._safe_ident(MIRROR_SCHEMA)
    with _open_pg_conn(pg_dsn) as conn:
        with conn.cursor() as cur:
            if flush_id is not None:
                cur.execute(
                    f"SELECT COUNT(*) FROM {m_schema}.applied_flush_v1 WHERE flush_id = %s",
                    (flush_id,),
                )
                exact_count = int(cur.fetchone()[0])
            else:
                exact_count = None
            if exclude_canary:
                cur.execute(f"SELECT COUNT(*) FROM {m_schema}.applied_flush_v1 WHERE source <> 'canary'")
            else:
                cur.execute(f"SELECT COUNT(*) FROM {m_schema}.applied_flush_v1")
            total_count = int(cur.fetchone()[0])
            return {"flush_id": flush_id, "exact_count": exact_count, "total_applied_flushes": total_count}


def _pg_insert_local_canary(pg_dsn: PgTarget, *, flush_id: str, applied_at: str) -> None:
    m_schema = grl._safe_ident(MIRROR_SCHEMA)
    with _open_pg_conn(pg_dsn) as conn:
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
# F4: Hard Receipt Verification Gate (SPEC §3.7 / SECURITY_REVIEW S-G / F4a + F4b)
# ---------------------------------------------------------------------------
def _validate_receipt_payload(
    receipt: dict[str, Any],
    *,
    expected_tables: set[str],
    has_prior_kill: bool,
    last_kill_at: dt.datetime | None,
    allow_initial_activation: bool,
    pg_receipts_by_run_id: dict[str, dict[str, Any]] | None = None,
    from_file_with_pg: bool = False,
    min_enable_at: dt.datetime | None = None,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, Any]:
    """Validate receipt structure, full-table coverage (F4a), PG run_id match, diff_count==0, and timestamp > last_kill_at / enable_at (K1)."""
    if not isinstance(receipt, dict):
        raise ReceiptGateError("REFUSED: Receipt must be a JSON object")
    if not expected_tables:
        raise ReceiptGateError("REFUSED: expected_tables must be non-empty for coverage verification (F4a)")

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

    diff_count = receipt.get("diff_count")
    if diff_count is None or isinstance(diff_count, bool) or not isinstance(diff_count, int) or diff_count != 0:
        raise ReceiptGateError(f"REFUSED: Receipt diff_count={diff_count!r} must be explicitly 0")

    # F4a: Verify full coverage of all non-excluded learning tables!
    raw_tables = (
        receipt.get("tables_reloaded")
        if receipt.get("tables_reloaded") is not None
        else receipt.get("tables_loaded")
    )
    if not isinstance(raw_tables, list) or not raw_tables:
        raise ReceiptGateError(
            "REFUSED: Receipt missing non-empty tables_reloaded/tables_loaded list (F4a)"
        )
    covered_tables = {str(t) for t in raw_tables if isinstance(t, str) and t.strip()}
    missing_tables = sorted(expected_tables - covered_tables)
    if missing_tables:
        raise ReceiptGateError(
            f"REFUSED: Incomplete receipt coverage (F4a) — missing {len(missing_tables)} of "
            f"{len(expected_tables)} learning table(s): {missing_tables[:10]}"
        )
    computed_sha = grl.compute_tables_sha256(covered_tables)
    claimed_sha = receipt.get("tables_sha256")
    if claimed_sha is not None and str(claimed_sha).lower() != computed_sha.lower():
        raise ReceiptGateError("REFUSED: Receipt tables_sha256 does not match tables_reloaded list")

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
            f"<= last_kill_at ({last_kill_at.isoformat()}). Run gap_reload_learning.py AFTER kill first."
        )

    # HARD K1/K2 GATE (SPEC §13-3 / §14-1): Post-kill gap reload MUST have non-empty `started_at`
    # AND start at/after `enable_at + 65s` (KV propagation + controller 60s routing cache margin)
    # and complete strictly AFTER `enable_at + 65s`. Missing `started_at` is REFUSED fail-closed!
    if min_enable_at is not None:
        min_started_at = min_enable_at + dt.timedelta(seconds=QUIESCE_PROPAGATION_SEC)
        if not receipt.get("started_at"):
            raise ReceiptGateError(
                "REFUSED: Receipt is missing required started_at for post-kill enable_at + 65s verification "
                "(K2 / SPEC §14-1)."
            )
        started_ts = parse_utc_ts(receipt["started_at"], field_name="receipt.started_at")
        if started_ts < min_started_at:
            raise ReceiptGateError(
                f"REFUSED: Receipt started_at ({started_ts.isoformat()}) < post-kill enable_at + "
                f"{QUIESCE_PROPAGATION_SEC}s ({min_started_at.isoformat()}). Wait >= 65s + 15m and run "
                "quiesce-check before gap_reload (K2 / SPEC §14-1)."
            )
        if completed_ts <= min_started_at or completed_ts < started_ts:
            raise ReceiptGateError(
                f"REFUSED: Receipt completed_at ({completed_ts.isoformat()}) must be > post-kill "
                f"enable_at + {QUIESCE_PROPAGATION_SEC}s ({min_started_at.isoformat()}) and >= started_at (K2 / SPEC §14-1)."
            )

    # N3 / F4a (SPEC §11-6): Every gap_reload receipt MUST be cross-checked against PG parity_runs_v1!
    run_id = str(receipt.get("run_id") or "").strip()
    pg_cross_checked = False
    if rtype in VALID_POST_KILL_RECEIPT_TYPES:
        if not run_id:
            raise ReceiptGateError("REFUSED: Receipt missing run_id for PG parity_runs_v1 cross-check (N3 / §11-6)")
        if pg_receipts_by_run_id is None or run_id not in pg_receipts_by_run_id:
            raise ReceiptGateError(
                f"REFUSED: Receipt run_id={run_id!r} not found as diff_count=0/ok __gap_reload__ in PG "
                f"{MIRROR_SCHEMA}.parity_runs_v1 (N3 / §11-6)"
            )
        pg_rec = pg_receipts_by_run_id[run_id]
        pg_sha = pg_rec.get("tables_sha256")
        if pg_sha and str(pg_sha).lower() != computed_sha.lower():
            raise ReceiptGateError(
                f"REFUSED: Receipt run_id={run_id!r} tables_sha256 mismatches PG {MIRROR_SCHEMA}.parity_runs_v1"
            )
        pg_tables = {str(t) for t in (pg_rec.get("tables_reloaded") or []) if str(t).strip()}
        if pg_tables and not expected_tables.issubset(pg_tables):
            raise ReceiptGateError(
                f"REFUSED: PG parity_runs_v1 run_id={run_id!r} does not cover all expected learning tables (F4a)"
            )
        pg_ts = parse_utc_ts(pg_rec.get("completed_at"), field_name=f"pg_parity_runs[{run_id}].completed_at")
        if last_kill_at is not None and pg_ts <= last_kill_at:
            raise ReceiptGateError(
                f"REFUSED: PG parity_runs_v1 completed_at ({pg_ts.isoformat()}) <= last_kill_at ({last_kill_at.isoformat()})"
            )
        if min_enable_at is not None:
            min_started_at = min_enable_at + dt.timedelta(seconds=QUIESCE_PROPAGATION_SEC)
            if not pg_rec.get("started_at"):
                raise ReceiptGateError(
                    f"REFUSED: PG parity_runs_v1 run_id={run_id!r} is missing required started_at (K2 / SPEC §14-1)"
                )
            pg_started = parse_utc_ts(pg_rec["started_at"], field_name=f"pg_parity_runs[{run_id}].started_at")
            if pg_started < min_started_at:
                raise ReceiptGateError(
                    f"REFUSED: PG parity_runs_v1 started_at ({pg_started.isoformat()}) < post-kill "
                    f"enable_at + {QUIESCE_PROPAGATION_SEC}s ({min_started_at.isoformat()}) (K2 / SPEC §14-1)"
                )
            if pg_ts <= min_started_at or pg_ts < pg_started:
                raise ReceiptGateError(
                    f"REFUSED: PG parity_runs_v1 completed_at ({pg_ts.isoformat()}) <= post-kill "
                    f"enable_at + {QUIESCE_PROPAGATION_SEC}s ({min_started_at.isoformat()}) (K2 / SPEC §14-1)"
                )
        pg_cross_checked = True

    return {
        "receipt_type": rtype,
        "run_id": run_id or None,
        "status": status,
        "diff_count": 0,
        "tables_covered": len(covered_tables),
        "tables_expected": len(expected_tables),
        "tables_sha256": computed_sha,
        "pg_cross_checked": pg_cross_checked,
        "catchup_reconciled_rows": int(receipt.get("catchup_reconciled_rows") or 0),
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
    expected_tables: Iterable[str] | None = None,
    logical_schema: dict[str, Any] | None = None,
    exclusions: dict[str, Any] | None = None,
    receipt_path: Path | None = None,
    ledger: FileStateLedger | None = None,
    pg_dsn: str | None = None,
    ops_outbox: OpsOutboxStore | None = None,
    catchup_runner: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    schema_name: str = "learning",
    explicit_last_kill_at: str | None = None,
    allow_initial_activation: bool = False,
    post_kill: bool = False,
    complete_post_kill: bool = False,
    is_live_kv: bool = False,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, Any]:
    """Flip `db:routing:v1:learning` to `dual_write_read_d1` ONLY after passing N2/N3/F4/K1/§11-8 gates.

    K1 (SPEC §13-3) two-step post-kill recovery:
      1) `post_kill=True` (`--post-kill`): verifies prior kill + 0 lingering capture triggers,
         writes `reload_pending` (with `enable_at`) to PG `sv_mirror.parity_runs_v1`, and flips KV
         to `dual_write_read_d1` so all subsequent D1 writes mirror and trigger capture during reload.
      2) `complete_post_kill=True` (`--complete-post-kill`, or `enable` while `reload_pending` is active):
         verifies `gap_reload` receipt (`started_at >= enable_at`, `completed_at > enable_at`,
         `diff_count == 0`, 100% table coverage, PG cross-check, 0 pending dirty/outbox) and clears
         `reload_pending` in PG.
      Attempting to bypass `--post-kill` after a kill (running `gap_reload` while still in `d1_only`
      and calling `enable` directly) fails closed (K1).
    """
    sha = validate_release_ref(release_ref)

    if sum(1 for flag in (allow_initial_activation, post_kill, complete_post_kill) if flag) > 1:
        raise ReceiptGateError(
            "REFUSED: --initial-activation, --post-kill, and --complete-post-kill are mutually exclusive"
        )

    if expected_tables is not None:
        req_tables = {str(t).strip() for t in expected_tables if str(t).strip()}
    elif logical_schema is not None:
        req_tables = expected_learning_tables_from_schema(logical_schema, exclusions=exclusions)
    else:
        raise ReceiptGateError(
            "REFUSED: enable requires --logical-schema (or expected_tables) to verify full learning table coverage (F4a)"
        )
    if not req_tables:
        raise ReceiptGateError("REFUSED: expected learning table set cannot be empty (F4a)")

    # N3 (SPEC §11-6): enable ALWAYS requires PG_DSN (hand-crafted local receipts can NEVER unlock enable!)
    if not pg_dsn:
        raise ReceiptGateError(
            "REFUSED: enable requires PG_DSN / CLOUDSQL_TEST_PG_DSN to cross-check PG "
            f"{MIRROR_SCHEMA}.parity_runs_v1, kill history, and lingering capture triggers (N3 / SPEC §11-6)"
        )

    # N2 (SPEC §11-7): Refuse enable if ANY lingering capture trigger remains on learning tables!
    try:
        _pg_check_no_lingering_capture_triggers(pg_dsn, schema=schema_name)
    except grl.GapReloadError as exc:
        raise ReceiptGateError(str(exc)) from None

    kv_raw = kv.get_json(ROUTING_KV_KEY)
    parsed_kv = parse_routing_value(kv_raw)
    pg_kill, pg_receipt, pg_receipts_map, pg_applied_count, pg_kill_count = _pg_query_receipt_and_kill_history(pg_dsn)
    prior_signals = _pg_query_prior_activation_signals(pg_dsn)
    active_pending = _pg_query_active_reload_pending(pg_dsn)

    has_explicit_kill, last_kill_at = resolve_last_kill_timestamp(
        kv_raw=kv_raw,
        ledger=ledger,
        pg_last_kill=pg_kill,
        explicit_last_kill_at=explicit_last_kill_at,
        allow_initial_activation=allow_initial_activation,
    )

    # F1 (SPEC §15-4) + CR r6 S1: Implicit kill detection — whenever KV's effective routing mode is
    # NOT `dual_write_read_d1` (valid `d1_only`, deleted/missing key, invalid JSON, or unrecognized
    # mode such as `mode: "off"`) AND mirror was previously activated (non-canary rows in
    # `applied_flush_v1` OR prior enable recorded in PG/ledger) even when PG has 0 `__kill_switch__`
    # rows (e.g. PG was down during `kill`, KV was manually edited, or KV key was deleted), treat as
    # killed: refuse direct `enable` and `--initial-activation`, and require `--post-kill`
    # (backfilling `__kill_switch__` in PG).
    has_prior_enable_in_ledger = bool(
        ledger is not None
        and any(ev.get("action") in ("enable", "enable_post_kill") for ev in ledger.read_events())
    )
    kv_effective_off = parsed_kv["effective_mode"] != MODE_DUAL_WRITE
    was_previously_active = (
        int(prior_signals.get("non_canary_applied_count") or 0) > 0
        or bool(prior_signals.get("has_prior_enable_in_pg"))
        or has_prior_enable_in_ledger
    )
    implicit_kill_detected = kv_effective_off and was_previously_active and not (has_explicit_kill or pg_kill_count > 0)
    has_effective_kill = has_explicit_kill or pg_kill_count > 0 or implicit_kill_detected

    # K1 Step 1 (`enable --post-kill`, SPEC §13-3 / §15-4 / CR r6 S1): flip routing to dual_write_read_d1 + write reload_pending!
    if post_kill:
        if not has_effective_kill:
            raise ReceiptGateError(
                "REFUSED: --post-kill requires a recorded prior kill event (or implicit kill: KV effective_mode != "
                "dual_write_read_d1 with prior non-canary flushes or enable history); use --initial-activation for "
                "first-ever enable."
            )
        now_dt = now_fn().astimezone(dt.timezone.utc)
        now_iso = utc_now_iso(lambda: now_dt)

        implicit_kill_backfilled = False
        backfilled_killed_at: str | None = None
        if implicit_kill_detected:
            # F1 (SPEC §15-4) + CR r6 S1: Backfill `__kill_switch__` into PG using KV's `updated_at`
            # when valid (strictly < enable_at so `_pg_query_active_reload_pending` never mistakes
            # the backfilled kill for a newer kill). When KV key was deleted or contains unrecognized/
            # invalid JSON, fall back safely to `now_dt - 1s` so `--post-kill` recovery is never blocked.
            kv_upd_raw = parsed_kv.get("updated_at")
            killed_dt: dt.datetime
            if kv_upd_raw:
                try:
                    kv_upd_dt = parse_utc_ts(kv_upd_raw, field_name="kv.d1_only.updated_at")
                except ReceiptGateError:
                    if parsed_kv["valid"]:
                        raise
                    killed_dt = now_dt - dt.timedelta(seconds=1)
                else:
                    if kv_upd_dt > now_dt + dt.timedelta(seconds=MAX_FUTURE_CLOCK_SKEW_SEC):
                        if parsed_kv["valid"]:
                            raise ReceiptGateError(
                                f"REFUSED: KV d1_only updated_at ({kv_upd_dt.isoformat()}) is in the future beyond clock skew"
                            )
                        killed_dt = now_dt - dt.timedelta(seconds=1)
                    else:
                        killed_dt = kv_upd_dt if kv_upd_dt < now_dt else (now_dt - dt.timedelta(seconds=1))
            else:
                killed_dt = now_dt - dt.timedelta(seconds=1)
            backfilled_killed_at = killed_dt.isoformat(timespec="seconds").replace("+00:00", "Z")
            backfill_reason = (
                "implicit_kill_backfill_from_kv_d1_only"
                if (parsed_kv["valid"] and parsed_kv["raw_mode"] == MODE_D1_ONLY)
                else "implicit_kill_backfill_from_kv_non_dual_write"
            )
            _pg_record_kill_event(
                pg_dsn,
                killed_at=backfilled_killed_at,
                release_ref=sha,
                reason=backfill_reason,
            )
            implicit_kill_backfilled = True
            if last_kill_at is None or killed_dt > last_kill_at:
                last_kill_at = killed_dt

        last_kill_iso = last_kill_at.isoformat().replace("+00:00", "Z") if last_kill_at else None
        # Write reload_pending to PG FIRST so parity/enable never see dual_write_read_d1 without reload_pending!
        pending_run_id = _pg_record_reload_pending(
            pg_dsn,
            enable_at=now_iso,
            last_kill_at=last_kill_iso,
            release_ref=sha,
        )
        new_val = {
            "mode": MODE_DUAL_WRITE,
            "updated_at": now_iso,
            "release_ref": sha,
        }
        kv.put_json(ROUTING_KV_KEY, new_val)
        rb = parse_routing_value(kv.get_json(ROUTING_KV_KEY))
        if not rb["valid"] or rb["effective_mode"] != MODE_DUAL_WRITE:
            raise ActivateError(f"ENABLE_POST_KILL_READBACK_FAIL: expected {MODE_DUAL_WRITE!r}, got {rb!r}")

        if ledger is not None:
            ledger.append_event(
                {
                    "action": "enable_post_kill",
                    "timestamp": now_iso,
                    "release_ref": sha,
                    "pending_run_id": pending_run_id,
                    "reload_pending": True,
                    "implicit_kill_backfilled": implicit_kill_backfilled,
                    "backfilled_killed_at": backfilled_killed_at,
                }
            )
        return {
            "action": "enable",
            "status": "ENABLE_POST_KILL_PENDING",
            "kv_key": ROUTING_KV_KEY,
            "value": new_val,
            "reload_pending": True,
            "enable_at": now_iso,
            "pending_run_id": pending_run_id,
            "last_kill_at": last_kill_iso,
            "implicit_kill_backfilled": implicit_kill_backfilled,
            "backfilled_killed_at": backfilled_killed_at,
            "next_step": (
                "Wait >= 65s + 15min and run `pg_mirror_activate.py quiesce-check --out <quiesce.json>`, "
                "run `gap_reload_learning.py --post-kill --quiesce-receipt <quiesce.json>` under capture "
                "(holds advisory lock 5810014), then run `pg_mirror_activate.py enable --complete-post-kill "
                "--logical-schema ... --receipt ...` to verify receipt (started_at >= enable_at + 65s) and clear reload_pending."
            ),
        }

    # CR r3 Suggestion #3: Live enable MUST ALWAYS check ops D1 outbox (never silently treat missing ops env as 0)!
    if is_live_kv and ops_outbox is None:
        raise ReceiptGateError(
            "REFUSED: Live enable requires ops D1 outbox store to verify 0 pending outbox entries "
            "(set CF_ACCOUNT_ID + CF_D1_OPS_DB_ID + CF_API_TOKEN)"
        )

    # F4b / F1 (§15-4): --initial-activation MUST prove via PG that mirror was NEVER enabled and NEVER killed!
    if allow_initial_activation:
        if has_effective_kill:
            raise ReceiptGateError(
                "REFUSED: --initial-activation cannot be used after a kill event (or implicit KV=d1_only kill) "
                "(F4b / F1 §15-4); use `enable --post-kill` -> quiesce-check -> gap_reload -> `enable --complete-post-kill`."
            )
        if pg_applied_count != 0 or was_previously_active:
            raise ReceiptGateError(
                f"REFUSED: --initial-activation blocked because {MIRROR_SCHEMA}.applied_flush_v1 already has "
                f"{pg_applied_count} row(s) or prior activation history exists (mirror was previously activated; F4b / F1)"
            )

    if complete_post_kill and active_pending is None:
        raise ReceiptGateError(
            "REFUSED: --complete-post-kill requires an active `reload_pending` marker written by "
            "`pg_mirror_activate.py enable --post-kill` (K1 / SPEC §13-3)"
        )

    # K1 / F1 HARD GATE (SPEC §13-3 / §15-4): After ANY kill (explicit OR implicit KV=d1_only with prior activation),
    # operator MUST have run `enable --post-kill` first (turning on dual_write_read_d1 + marking reload_pending)
    # BEFORE running gap_reload! Running gap_reload while still in d1_only drops writes -> REFUSED!
    min_enable_at: dt.datetime | None = None
    if not allow_initial_activation and has_effective_kill:
        if active_pending is None:
            raise ReceiptGateError(
                "REFUSED: Post-kill recovery (including implicit kill where KV=d1_only after prior activation) "
                "MUST follow SPEC §13-3 / §14-1 / §15-4: first run `pg_mirror_activate.py enable --post-kill` "
                "to enable dual_write_read_d1 and write `reload_pending`, wait >= 65s+15m for `quiesce-check`, "
                "run `gap_reload_learning.py --post-kill --quiesce-receipt ...` under capture, then run "
                "`pg_mirror_activate.py enable --complete-post-kill` (running gap_reload while in d1_only drops writes)."
            )
        if parsed_kv["effective_mode"] != MODE_DUAL_WRITE:
            raise ReceiptGateError(
                f"REFUSED: Cannot complete post-kill recovery while KV effective_mode={parsed_kv['effective_mode']!r} != "
                f"{MODE_DUAL_WRITE!r} (K1 / SPEC §13-3)"
            )
        min_enable_at = active_pending["enable_at_dt"]
    elif active_pending is not None:
        min_enable_at = active_pending["enable_at_dt"]

    receipt_obj: dict[str, Any] | None = None
    from_file = False
    if receipt_path is not None:
        if not receipt_path.is_file():
            raise ReceiptGateError(f"REFUSED: Receipt file not found: {receipt_path}")
        try:
            receipt_obj = json.loads(receipt_path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise ReceiptGateError(f"REFUSED: Failed to parse receipt JSON ({type(exc).__name__})") from None
        from_file = True
    elif pg_receipt is not None:
        receipt_obj = pg_receipt
    else:
        raise ReceiptGateError(
            "REFUSED: Cannot enable dual_write_read_d1 without a verified gap_reload receipt "
            f"(supply --receipt <path> matching PG {MIRROR_SCHEMA}.parity_runs_v1 or rely on PG record)"
        )

    verified = _validate_receipt_payload(
        receipt_obj,
        expected_tables=req_tables,
        has_prior_kill=has_effective_kill,
        last_kill_at=last_kill_at,
        allow_initial_activation=allow_initial_activation,
        pg_receipts_by_run_id=pg_receipts_map,
        from_file_with_pg=from_file,
        min_enable_at=min_enable_at,
        now_fn=now_fn,
    )

    # SPEC §11-8 + K3 (§14-2): Drain any reload->enable dirty rows via #748 catch-up, and block on `needs_weekend_reload`!
    pre_enable_catchup_rows = 0
    pending_pg_q = _pg_count_pending_reconcile_queue(pg_dsn)
    pending_outbox = ops_outbox.count_pending() if ops_outbox is not None else 0
    if (pending_pg_q > 0 or pending_outbox > 0) and catchup_runner is not None:
        for pass_no in range(1, grl.MAX_CATCHUP_TAIL_PASSES + 1):
            c_res = catchup_runner({"trigger_id": f"pre-enable:{sha[:8]}:{pass_no}", "max_batch": 200})
            if not isinstance(c_res, dict) or str(c_res.get("status") or "").lower() != "ok":
                raise ReceiptGateError(
                    f"REFUSED: Pre-enable #748 catch-up failed on pass {pass_no}: {c_res!r} (SPEC §11-8)"
                )
            pass_rows = (
                int(c_res.get("replayed") or 0)
                + int(c_res.get("reconciled") or 0)
                + int(c_res.get("reconcile_queue_processed") or 0)
                + int(c_res.get("table_dirty_processed") or 0)
            )
            pre_enable_catchup_rows += pass_rows
            pending_pg_q = _pg_count_pending_reconcile_queue(pg_dsn)
            pending_outbox = ops_outbox.count_pending() if ops_outbox is not None else 0
            if pending_pg_q == 0 and pending_outbox == 0:
                break
            if pass_rows == 0:
                break
    # K3 (SPEC §14-2): Any unresolved `needs_weekend_reload` row in PG reconcile_queue_v1 blocks enable!
    needs_weekend_pg_q = _pg_count_needs_weekend_reconcile_queue(pg_dsn)
    if needs_weekend_pg_q > 0:
        raise ReceiptGateError(
            f"REFUSED: {needs_weekend_pg_q} row(s) in {MIRROR_SCHEMA}.reconcile_queue_v1 have "
            "state='needs_weekend_reload'; run gap_reload_learning.py on the affected table(s) before enable (K3 / SPEC §14-2)"
        )
    if pending_pg_q > 0:
        raise ReceiptGateError(
            f"REFUSED: {pending_pg_q} pending row(s) remain in {MIRROR_SCHEMA}.reconcile_queue_v1; "
            "drain via #748 catch-up (--run-catchup) before enable (SPEC §11-8)"
        )
    # K3 (SPEC §14-2): Any unresolved `needs_weekend_reload` entry in ops outbox (incl. `dirty_recorded`) blocks enable!
    if ops_outbox is not None:
        needs_weekend_outbox = grl.list_ops_needs_weekend_reload(ops_outbox)
        if needs_weekend_outbox:
            raise ReceiptGateError(
                f"REFUSED: {len(needs_weekend_outbox)} ops outbox item(s) have error_class='needs_weekend_reload'; "
                "run gap_reload_learning.py on the affected table(s) before enable (K3 / SPEC §14-2)"
            )
    if ops_outbox is not None and pending_outbox > 0:
        # Only fail if non-inflight pending entries remain
        now_utc = now_fn().astimezone(dt.timezone.utc)
        non_inflight = [
            e
            for raw in ops_outbox.list_pending(limit=200)
            for e in (grl._normalize_outbox_entry(raw),)
            if e["domain"] == "learning"
            and not grl._is_active_inflight(e, now_utc=now_utc, inflight_timeout_sec=grl.DEFAULT_INFLIGHT_TIMEOUT_SEC)
        ]
        if non_inflight:
            raise ReceiptGateError(
                f"REFUSED: {len(non_inflight)} pending ops outbox item(s) remain; "
                "drain via #748 catch-up (--run-catchup) before enable (SPEC §11-8)"
            )

    verified["pre_enable_catchup_rows"] = pre_enable_catchup_rows

    now_iso = utc_now_iso(now_fn)
    cleared_run_id: str | None = None
    if active_pending is not None:
        cleared_run_id = _pg_clear_reload_pending(
            pg_dsn,
            cleared_at=now_iso,
            enable_at=active_pending["enable_at"],
            receipt_run_id=str(verified.get("run_id") or ""),
            release_ref=sha,
        )
        # Fail-closed readback verifying reload_pending is truly cleared!
        if _pg_query_active_reload_pending(pg_dsn) is not None:
            raise ActivateError("POST_KILL_CLEAR_READBACK_FAIL: reload_pending is still active in PG after clear")

    new_val = {
        "mode": MODE_DUAL_WRITE,
        "updated_at": now_iso,
        "release_ref": sha,
    }
    kv.put_json(ROUTING_KV_KEY, new_val)

    rb = parse_routing_value(kv.get_json(ROUTING_KV_KEY))
    if not rb["valid"] or rb["effective_mode"] != MODE_DUAL_WRITE:
        raise ActivateError(f"ENABLE_READBACK_FAIL: expected {MODE_DUAL_WRITE!r}, got {rb!r}")

    # F1 (SPEC §15-4): Record `__enable__` event in PG so future manual KV=d1_only flips are detected even with 0 flushes.
    _pg_record_enable_event(
        pg_dsn,
        enabled_at=now_iso,
        release_ref=sha,
        initial_activation=allow_initial_activation,
    )

    if ledger is not None:
        ledger.append_event(
            {
                "action": "enable",
                "timestamp": now_iso,
                "release_ref": sha,
                "receipt_verified": verified,
                "reload_pending_cleared_run_id": cleared_run_id,
            }
        )

    return {
        "action": "enable",
        "status": "ENABLE_OK",
        "kv_key": ROUTING_KV_KEY,
        "value": new_val,
        "receipt_verified": verified,
        "pre_enable_catchup_rows": pre_enable_catchup_rows,
        "reload_pending": False,
        "post_kill_recovery_completed": active_pending is not None,
        "reload_pending_cleared_run_id": cleared_run_id,
    }


# ---------------------------------------------------------------------------
# K2 (SPEC §14-1): Read-Only Quiesce Check for Pre-Cutoff `d1_only` Jobs
# ---------------------------------------------------------------------------
def resolve_learning_cloud_run_jobs(
    inventory_path: Path,
    *,
    identities_path: Path | None = None,
) -> list[str]:
    """Parse S1-0 `learning_writer_inventory.json` and map all learning-writing Cloud Run jobs (fail-closed)."""
    if not inventory_path.is_file():
        raise ReceiptGateError(
            f"REFUSED: S1-0 learning writer inventory file not found: {inventory_path} (K2 / SPEC §14-1)"
        )
    try:
        inv = json.loads(inventory_path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise ReceiptGateError(
            f"REFUSED: Failed to parse S1-0 inventory JSON ({type(exc).__name__}; K2 / SPEC §14-1)"
        ) from None
    if not isinstance(inv, dict) or not isinstance(inv.get("process_table_lists"), dict):
        raise ReceiptGateError("REFUSED: S1-0 inventory missing dict 'process_table_lists' (K2 / SPEC §14-1)")

    known_jobs: set[str] | None = None
    resolved_id_path = identities_path if identities_path is not None else (
        DEFAULT_RUNTIME_IDENTITIES_PATH if DEFAULT_RUNTIME_IDENTITIES_PATH.is_file() else None
    )
    if resolved_id_path is not None:
        if not resolved_id_path.is_file():
            raise ReceiptGateError(
                f"REFUSED: Runtime identities file not found: {resolved_id_path} (K2 / SPEC §14-1)"
            )
        try:
            id_data = json.loads(resolved_id_path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise ReceiptGateError(
                f"REFUSED: Failed to parse runtime identities JSON ({type(exc).__name__}; K2 / SPEC §14-1)"
            ) from None
        raw_jobs = id_data.get("jobs") if isinstance(id_data, dict) else None
        if not isinstance(raw_jobs, dict) or not raw_jobs:
            raise ReceiptGateError("REFUSED: Runtime identities JSON missing non-empty 'jobs' map (K2 / SPEC §14-1)")
        known_jobs = {str(k).strip() for k in raw_jobs.keys() if str(k).strip()}

    ptl = inv["process_table_lists"]
    claimed_node_children: set[str] = set()
    for proc_key, info in ptl.items():
        if isinstance(info, dict) and bool(info.get("runtime_learning_writes_possible")):
            child = info.get("node_child_process")
            if isinstance(child, str) and child.strip():
                claimed_node_children.add(child.strip())

    jobs: list[str] = []
    unmapped: list[str] = []
    for proc_key, info in sorted(ptl.items()):
        if not isinstance(info, dict):
            unmapped.append(f"{proc_key}(non-dict)")
            continue
        if not bool(info.get("runtime_learning_writes_possible")):
            continue
        ctx = str(info.get("context") or "").strip().upper()
        if proc_key == "worker" and ctx == "W1":
            continue
        if proc_key == "controller:service" and ctx == "C1":
            continue
        if proc_key.startswith("node:") and ctx == "W3":
            if proc_key in claimed_node_children:
                continue
            unmapped.append(f"{proc_key}(orphan_node_writer)")
            continue
        if proc_key.startswith("controller:") and ctx == "C2":
            job_name = proc_key.split(":", 1)[1].strip()
            if not job_name or not _JOB_NAME_RE.fullmatch(job_name):
                unmapped.append(f"{proc_key}(invalid_job_name)")
                continue
            if known_jobs is not None and job_name not in known_jobs:
                unmapped.append(f"{proc_key}(unknown_cloud_run_job:{job_name})")
                continue
            jobs.append(job_name)
            continue
        unmapped.append(f"{proc_key}(context={ctx})")

    if unmapped:
        raise ReceiptGateError(
            f"REFUSED: S1-0 inventory contains unmapped learning-writing process(es): {unmapped} (K2 / SPEC §14-1)"
        )
    if not jobs:
        raise ReceiptGateError("REFUSED: S1-0 inventory yielded 0 learning-writing Cloud Run jobs (K2 / SPEC §14-1)")
    return sorted(set(jobs))


def _default_list_cloud_run_executions(job_name: str, region: str) -> list[dict[str, Any]]:
    """Read-only `gcloud run jobs executions list` (NEVER prints or logs GCP project ID)."""
    if not _JOB_NAME_RE.fullmatch(job_name):
        raise ReceiptGateError(f"REFUSED: Invalid Cloud Run job name {job_name!r}")
    if not _JOB_NAME_RE.fullmatch(region):
        raise ReceiptGateError(f"REFUSED: Invalid Cloud Run region {region!r}")
    cmd = [
        "gcloud",
        "run",
        "jobs",
        "executions",
        "list",
        f"--job={job_name}",
        f"--region={region}",
        "--format=json",
    ]
    project = (os.environ.get("CLOUDSQL_GCP_PROJECT") or os.environ.get("GCP_PROJECT_ID") or "").strip()
    if project:
        cmd.append(f"--project={project}")
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=60, check=False)
    except Exception as exc:
        raise ReceiptGateError(
            f"REFUSED: Cloud Run executions list failed for job {job_name!r} ({type(exc).__name__}; K2 fail-closed)"
        ) from None
    if proc.returncode != 0:
        raise ReceiptGateError(
            f"REFUSED: Cloud Run executions list exited rc={proc.returncode} for job {job_name!r} (K2 fail-closed)"
        )
    try:
        parsed = json.loads(proc.stdout or "[]")
    except Exception as exc:
        raise ReceiptGateError(
            f"REFUSED: Cloud Run executions list returned invalid JSON for job {job_name!r} ({type(exc).__name__})"
        ) from None
    if not isinstance(parsed, list):
        raise ReceiptGateError(
            f"REFUSED: Cloud Run executions list returned non-list JSON for job {job_name!r}"
        )
    return parsed


def _count_active_executions_before_cutoff(
    executions: list[Any],
    *,
    job_name: str,
    cutoff_dt: dt.datetime,
) -> int:
    """Count executions created strictly BEFORE `cutoff_dt` that have NOT completed (fail-closed)."""
    active_count = 0
    for idx, item in enumerate(executions):
        if not isinstance(item, dict):
            raise ReceiptGateError(
                f"REFUSED: Malformed execution entry #{idx} for job {job_name!r} (expected dict; K2 fail-closed)"
            )
        meta = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
        status = item.get("status") if isinstance(item.get("status"), dict) else {}

        create_raw = item.get("createTime") or meta.get("creationTimestamp")
        if not create_raw:
            raise ReceiptGateError(
                f"REFUSED: Execution entry #{idx} for job {job_name!r} missing createTime (K2 fail-closed)"
            )
        create_dt = parse_utc_ts(create_raw, field_name=f"execution[{job_name}#{idx}].createTime")
        if create_dt >= cutoff_dt:
            continue

        comp_raw = item.get("completionTime") or status.get("completionTime")
        running_raw = item.get("runningCount")
        if running_raw is None:
            running_raw = status.get("runningCount")
        running_cnt = 0
        if running_raw is not None:
            try:
                running_cnt = int(running_raw)
            except (TypeError, ValueError):
                running_cnt = 1

        is_completed = False
        if comp_raw:
            parse_utc_ts(comp_raw, field_name=f"execution[{job_name}#{idx}].completionTime")
            is_completed = running_cnt <= 0
        if not is_completed:
            active_count += 1
    return active_count


def cmd_quiesce_check(
    *,
    inventory_path: Path = DEFAULT_LEARNING_WRITER_INVENTORY,
    identities_path: Path | None = None,
    enable_at: str | None = None,
    pg_dsn: str | None = None,
    region: str = DEFAULT_CLOUD_RUN_REGION,
    out_path: Path | None = None,
    list_executions_fn: Callable[[str, str], list[dict[str, Any]]] | None = None,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, Any]:
    """K2 (SPEC §14-1): Read-only check verifying ZERO pre-cutoff Cloud Run jobs remain active and >= 65s+15m elapsed.

    Prints ONLY job names, counts, timestamps, and receipt sha256 — NEVER GCP project IDs or secrets.
    """
    if out_path is not None and out_path.exists():
        out_path.unlink()

    pg_pending = _pg_query_active_reload_pending(pg_dsn) if pg_dsn else None
    if enable_at is not None:
        enable_dt = parse_utc_ts(enable_at, field_name="enable_at")
        if pg_pending is not None and abs((enable_dt - pg_pending["enable_at_dt"]).total_seconds()) > 0.5:
            raise ReceiptGateError(
                f"REFUSED: --enable-at ({enable_dt.isoformat()}) != active PG reload_pending "
                f"enable_at ({pg_pending['enable_at']}) (K2 / SPEC §14-1)"
            )
    elif pg_pending is not None:
        enable_dt = pg_pending["enable_at_dt"]
    else:
        raise ReceiptGateError(
            "REFUSED: quiesce-check requires PG_DSN with an active reload_pending marker "
            "(from `enable --post-kill`) or explicit --enable-at (for 12/30 initial activation; K2 / SPEC §14-1)"
        )

    cutoff_dt = enable_dt + dt.timedelta(seconds=QUIESCE_PROPAGATION_SEC)
    worker_after_dt = enable_dt + dt.timedelta(seconds=QUIESCE_TOTAL_WAIT_SEC)
    checked_dt = now_fn().astimezone(dt.timezone.utc)

    if checked_dt < worker_after_dt:
        remaining = int((worker_after_dt - checked_dt).total_seconds())
        raise ReceiptGateError(
            f"REFUSED: Quiesce check time ({checked_dt.isoformat()}) < enable_at + 65s + 15min "
            f"({worker_after_dt.isoformat()}; wait {remaining}s more for Worker 15-min ceiling; K2 / SPEC §14-1)"
        )

    jobs = resolve_learning_cloud_run_jobs(inventory_path, identities_path=identities_path)
    lister = list_executions_fn or _default_list_cloud_run_executions

    per_job_counts: dict[str, int] = {}
    for jname in jobs:
        try:
            execs = lister(jname, region)
        except ReceiptGateError:
            raise
        except Exception as exc:
            raise ReceiptGateError(
                f"REFUSED: Failed to list Cloud Run executions for job {jname!r} ({type(exc).__name__}; K2 fail-closed)"
            ) from None
        if not isinstance(execs, list):
            raise ReceiptGateError(
                f"REFUSED: Execution lister returned non-list for job {jname!r} (K2 fail-closed)"
            )
        per_job_counts[jname] = _count_active_executions_before_cutoff(
            execs,
            job_name=jname,
            cutoff_dt=cutoff_dt,
        )

    total_active = sum(per_job_counts.values())
    receipt: dict[str, Any] = {
        "schema": QUIESCE_RECEIPT_SCHEMA,
        "receipt_type": "quiesce_check",
        "domain": "learning",
        "enable_at": enable_dt.isoformat().replace("+00:00", "Z"),
        "cutoff_at": cutoff_dt.isoformat().replace("+00:00", "Z"),
        "worker_quiesce_after": worker_after_dt.isoformat().replace("+00:00", "Z"),
        "checked_at": checked_dt.isoformat().replace("+00:00", "Z"),
        "region": region,
        "jobs_checked_count": len(jobs),
        "per_job_active_before_cutoff": per_job_counts,
        "total_active_before_cutoff": total_active,
        "status": "QUIESCE_OK" if total_active == 0 else "QUIESCE_ACTIVE_JOBS",
    }
    receipt["receipt_sha256"] = grl.compute_quiesce_receipt_sha256(receipt)

    if total_active > 0:
        active_map = {k: v for k, v in per_job_counts.items() if v > 0}
        raise ReceiptGateError(
            f"REFUSED: {total_active} pre-cutoff Cloud Run job execution(s) started before "
            f"{receipt['cutoff_at']} are still active: {active_map}. Wait for them to finish before gap reload "
            "(for 12/30 initial activation, wait and mark-dirty their written tables; K2 / SPEC §14-1)."
        )

    if out_path is not None:
        lpd._atomic_write_report(out_path, receipt)
    return receipt


def cmd_kill(
    *,
    kv: KVStore,
    release_ref: str,
    reason: str = "operator_kill_switch",
    ledger: FileStateLedger | None = None,
    pg_dsn: PgTarget | None = None,
    pg_target_resolver: Callable[[], PgTarget | None] | None = None,
    require_pg_record: bool = True,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, Any]:
    """Flip `db:routing:v1:learning` to `d1_only` FIRST, then resolve PG & record `__kill_switch__` (CR r1 F2 / F4b)."""
    sha = validate_release_ref(release_ref)
    now_iso = utc_now_iso(now_fn)
    new_val = {
        "mode": MODE_D1_ONLY,
        "updated_at": now_iso,
        "release_ref": sha,
    }
    # Step 1 (CR r1 F2): Flip KV to d1_only and read back FIRST so emergency stop takes effect EVEN IF
    # formal login/gcloud/PG_DSN conflict/proxy fails afterwards!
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

    # Step 2 (CR r1 F2 + F4b): Resolve PG target & record __kill_switch__ in sv_mirror.parity_runs_v1.
    # If anything fails here, KV is ALREADY d1_only; emit explicit "KV 已關、PG 未記錄" and exit non-zero!
    resolved_pg: PgTarget | None = pg_dsn
    if resolved_pg is None and pg_target_resolver is not None:
        try:
            resolved_pg = pg_target_resolver()
        except Exception as exc:
            safe_reason = fpc.sanitize_error_text(str(exc))
            raise ActivateError(
                f"KILL_PG_RECORD_FAIL: KV 已關、PG 未記錄 "
                f"(KV {ROUTING_KV_KEY}=d1_only readback OK; formal/PG login failed: {safe_reason})"
            ) from None

    recorded_pg = False
    if resolved_pg:
        try:
            recorded_pg = _pg_record_kill_event(resolved_pg, killed_at=now_iso, release_ref=sha, reason=reason)
        except ActivateError as exc:
            msg = str(exc)
            if "KV 已關、PG 未記錄" not in msg:
                msg = f"KILL_PG_RECORD_FAIL: KV 已關、PG 未記錄 ({msg})"
            raise ActivateError(msg) from None
        except Exception as exc:
            dsn_s = resolved_pg if isinstance(resolved_pg, str) else resolved_pg.dsn
            secs = resolved_pg.secrets if isinstance(resolved_pg, fpc.PgConnSpec) else ()
            safe_err = fpc.format_safe_pg_error(exc, dsn=dsn_s, secrets=secs)
            raise ActivateError(
                f"KILL_PG_RECORD_FAIL: KV 已關、PG 未記錄 "
                f"(KV {ROUTING_KV_KEY}=d1_only readback OK; PG error: {safe_err})"
            ) from None
    elif require_pg_record:
        raise ActivateError(
            f"KILL_PG_RECORD_FAIL: KV 已關、PG 未記錄 — KV {ROUTING_KV_KEY} flipped to d1_only, "
            f"but PG_DSN / CLOUDSQL_TEST_PG_DSN / --formal-target is unset so "
            f"{MIRROR_SCHEMA}.parity_runs_v1 __kill_switch__ was NOT recorded (F4b)"
        )

    return {
        "action": "kill",
        "status": "KILL_OK",
        "kv_key": ROUTING_KV_KEY,
        "value": new_val,
        "recorded_in_pg": recorded_pg,
        "e7_action_required": (
            "E-7 S-G: Upload d1_only value to private GCS and open config/kv/manifest.json digest PR TODAY. "
            "NEVER restore dual_write_read_d1 on drift; re-enable ONLY via pg_mirror_activate.py enable "
            "with --logical-schema after a post-kill full-coverage gap_reload or reconcile receipt."
        ),
    }


def cmd_drain(
    *,
    kv: KVStore,
    seconds: float = DEFAULT_DRAIN_SECONDS,
    observe_seconds: float = 0.0,
    expect_mode: str | None = None,
    is_live_kv: bool = False,
    pg_dsn: str | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Wait >= 65 s for KV propagation + negative cache drain, then optionally observe post-drain PG writes."""
    if seconds < 0 or observe_seconds < 0:
        raise ActivateError(f"REFUSED: --seconds and --observe-seconds must be >= 0")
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

    # CR r1 suggestion #3: Post-drain observation window fails closed if non-canary mirror writes still arrive on d1_only!
    post_drain_delta: int | None = None
    if observe_seconds > 0:
        if pg_dsn:
            obs_start = _pg_readback_applied_flush(pg_dsn, exclude_canary=True)["total_applied_flushes"]
            sleep_fn(observe_seconds)
            obs_end = _pg_readback_applied_flush(pg_dsn, exclude_canary=True)["total_applied_flushes"]
            post_drain_delta = obs_end - obs_start
            if expect_mode == MODE_D1_ONLY and post_drain_delta > 0:
                raise ActivateError(
                    f"DRAIN_OBSERVE_FAIL: {post_drain_delta} non-canary mirror flush(es) arrived during "
                    f"{observe_seconds}s post-drain observation window while mode=d1_only"
                )
        else:
            sleep_fn(observe_seconds)

    return {
        "action": "drain",
        "status": "DRAIN_OK",
        "drained_seconds": seconds,
        "observed_seconds": observe_seconds,
        "readback": rb,
        "mirror_flushes_during_drain": mirror_delta,
        "post_drain_non_canary_flushes": post_drain_delta,
    }


def cmd_readback(
    *,
    kv: KVStore,
    expect_mode: str | None = None,
    pg_dsn: str | None = None,
    ops_outbox: OpsOutboxStore | None = None,
    schema_name: str = "learning",
) -> dict[str, Any]:
    """Read back KV routing state (fail-safe to d1_only on missing/invalid) + PG capture trigger & flush checks (N2 / §11-7)."""
    if expect_mode is not None and expect_mode not in ALLOWED_ROUTING_MODES:
        raise ActivateError(f"REFUSED: Invalid --expect-mode={expect_mode!r}")

    rb = parse_routing_value(kv.get_json(ROUTING_KV_KEY))
    if expect_mode is not None and rb["effective_mode"] != expect_mode:
        raise ActivateError(
            f"READBACK_MISMATCH: expected effective_mode={expect_mode!r}, got {rb['effective_mode']!r}"
        )

    capture_check = None
    pg_stats = None
    reload_pending = None
    if pg_dsn:
        # N2 (SPEC §11-7): Fail closed if ANY lingering sv_gc_trg_% trigger or sv_gc_fn_% function exists!
        capture_check = _pg_check_no_lingering_capture_triggers(pg_dsn, schema=schema_name)
        pg_stats = _pg_readback_applied_flush(pg_dsn)
        raw_pending = _pg_query_active_reload_pending(pg_dsn)
        if raw_pending is not None:
            reload_pending = {
                "run_id": raw_pending["run_id"],
                "enable_at": raw_pending["enable_at"],
                "last_kill_at": raw_pending.get("last_kill_at"),
                "release_ref": raw_pending.get("release_ref"),
            }
    outbox_pending = ops_outbox.count_pending() if ops_outbox is not None else None
    return {
        "action": "readback",
        "status": "READBACK_OK",
        "kv_key": ROUTING_KV_KEY,
        "routing": rb,
        "pg_applied_flush": pg_stats,
        "pg_capture_check": capture_check,
        "reload_pending": reload_pending,
        "ops_outbox_pending": outbox_pending,
    }


def cmd_canary(
    *,
    kv: KVStore,
    pg_dsn: PgTarget,
    ops_outbox: OpsOutboxStore | None = None,
    apply_url: str | None = None,
    hmac_key: str | None = None,
    local_canary_apply: bool = False,
    require_zero_total_pending: bool = False,
    signer: Callable[..., str] | None = None,
    opener: Callable[..., Any] | None = None,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, Any]:
    """Send a signed canary flush (via S1-3 `pg_mirror.mac.sign_request`, F8) and verify applied_flush_v1==1 & outbox==0."""
    _validate_pg_target(pg_dsn)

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

        # F8: Delegate HMAC signing to S1-3 `pg_mirror.mac` (single owner; zero duplicate HMAC logic!)
        if signer is not None:
            sig = signer(key_val, ts=ts_sec, flush_id=flush_id, body=body_bytes)
            sig_hdr, ts_hdr, fid_hdr = "X-PG-Mirror-Sig", "X-PG-Mirror-Ts", "X-PG-Mirror-Flush-Id"
        else:
            pg_mac = _load_pg_mirror_mac()
            sig = pg_mac.sign_request(key_val, ts=ts_sec, flush_id=flush_id, body=body_bytes)
            sig_hdr = pg_mac.SIG_HEADER
            ts_hdr = pg_mac.TS_HEADER
            fid_hdr = pg_mac.FLUSH_ID_HEADER

        req = urllib.request.Request(
            apply_url,
            data=body_bytes,
            method="POST",
            headers={
                "Content-Type": "application/json",
                sig_hdr: sig,
                ts_hdr: str(ts_sec),
                fid_hdr: flush_id,
            },
        )
        open_fn = opener or urllib.request.urlopen
        try:
            with open_fn(req, timeout=30) as resp:
                http_status = getattr(resp, "status", 200)
                resp_raw = resp.read().decode("utf-8", errors="replace")
                if http_status < 200 or http_status >= 300:
                    raise ActivateError(f"Canary apply HTTP {http_status}")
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

    pg_rb = _pg_readback_applied_flush(pg_dsn, flush_id=flush_id)
    if pg_rb["exact_count"] != 1:
        raise ActivateError(
            f"CANARY_READBACK_FAIL: expected 1 row in {MIRROR_SCHEMA}.applied_flush_v1 for {flush_id}, "
            f"got {pg_rb['exact_count']}"
        )

    canary_outbox_rows = 0
    total_pending = None
    if ops_outbox is not None:
        canary_outbox_rows = 1 if _ops_get_normalized(ops_outbox, flush_id) is not None else 0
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
    ops_outbox: OpsOutboxStore,
    tables: list[str],
    window: str | None = None,
    source: str = "manual:mark-dirty",
    logical_schema: dict[str, Any] | None = None,
    now_fn: Callable[[], dt.datetime] = utc_now,
) -> dict[str, Any]:
    """Insert a `table_dirty` marker into ops D1 `pg_mirror_outbox_v1` via `#748` `OpsD1OutboxStore` (SPEC §3.10).

    F6 (SA ruling #2): `--window` is NOT supported in Stage 1 S1-6 (ops outbox schema has no window column)
    and MUST fail closed (exit 2) rather than silently discarding the window!
    """
    if window is not None:
        err = ActivateError(
            "REFUSED: --window is not supported in Stage 1 S1-6 (pg_mirror_outbox_v1 has no window column; "
            "refusing to silently discard --window). Use gap_reload_learning.py --tables for historical backfill."
        )
        err.exit_code = EXIT_REFUSED
        raise err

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

    now_dt = now_fn().astimezone(dt.timezone.utc)
    flush_id = f"mark-dirty-{now_dt.strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:8]}"
    created_at = utc_now_d1(now_fn)
    _ops_insert_table_dirty(
        ops_outbox,
        flush_id=flush_id,
        tables=cleaned,
        source=source,
        error_class="manual_mark_dirty",
        created_at=created_at,
    )

    row = _ops_get_normalized(ops_outbox, flush_id)
    if row is None or row.get("state") != "pending" or row.get("kind") != "table_dirty":
        raise ActivateError(f"MARK_DIRTY_READBACK_FAIL: outbox row missing or invalid for {flush_id}")

    return {
        "action": "mark-dirty",
        "status": "MARK_DIRTY_OK",
        "flush_id": flush_id,
        "tables": cleaned,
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


def _build_ops_outbox(
    args: argparse.Namespace,
    *,
    required: bool = False,
    local_mode: bool = True,
) -> OpsOutboxStore | None:
    ops_sqlite = getattr(args, "ops_sqlite", None)
    if ops_sqlite is not None:
        return grl.build_ops_outbox_store(ops_sqlite=ops_sqlite, local_mode=local_mode)
    acct = os.environ.get("CF_ACCOUNT_ID", "").strip()
    db_id = os.environ.get("CF_D1_OPS_DB_ID", "").strip()
    tok = (os.environ.get("CF_API_TOKEN") or os.environ.get("CLOUDFLARE_API_TOKEN") or "").strip()
    if acct and db_id and tok:
        return grl.build_ops_outbox_store(
            ops_sqlite=None,
            local_mode=False,
            account_id=acct,
            database_id=db_id,
            api_token=tok,
        )
    if required:
        raise ActivateError("REFUSED: Supply --ops-sqlite (local) or CF_ACCOUNT_ID + CF_D1_OPS_DB_ID + CF_API_TOKEN (live)")
    return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Card #790 (S1-6 r3) Cloud SQL Stage 1 learning mirror activation / kill / drain / readback / canary / mark-dirty CLI."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def _add_common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--kv-file", type=Path, default=None, help="Local JSON KV store file (local drill/test mode).")
        p.add_argument("--state-file", type=Path, default=None, help="Local JSON ledger file tracking kill/enable events.")
        p.add_argument("--ops-sqlite", type=Path, default=None, help="Local SQLite ops outbox DB path (local mode ONLY).")
        fpc.add_formal_target_args(p)

    p_en = sub.add_parser("enable", help="Flip db:routing:v1:learning to dual_write_read_d1 (REQUIRES PG_DSN + full-coverage gap_reload receipt).")
    _add_common(p_en)
    p_en.add_argument("--release-ref", required=True, help="7-40 hex git SHA.")
    p_en.add_argument("--logical-schema", type=Path, required=True, help="Learning v2 logical schema JSON (F4a full-table coverage check).")
    p_en.add_argument("--exclusions", type=Path, default=None)
    p_en.add_argument("--receipt", type=Path, default=None, help="Path to gap_reload / initial_load receipt JSON (cross-checked in PG).")
    p_en.add_argument("--last-kill-at", default=None, help="Optional explicit last kill UTC timestamp.")
    p_en.add_argument("--initial-activation", action="store_true", help="Permit initial_load_g1_g11 ONLY when PG has 0 flushes and 0 kills.")
    p_en.add_argument(
        "--post-kill",
        action="store_true",
        help="K1 (SPEC §13-3) Step 1: flip KV to dual_write_read_d1 and mark reload_pending in PG before running gap_reload under capture.",
    )
    p_en.add_argument(
        "--complete-post-kill",
        action="store_true",
        help="K1 (SPEC §13-3) Step 3: verify post-enable gap_reload receipt (completed_at > enable_at) and clear reload_pending in PG.",
    )
    p_en.add_argument("--use-pg-receipt", action="store_true", help="Read PG sv_mirror.parity_runs_v1 for kill/receipt history.")
    p_en.add_argument("--run-catchup", action="store_true", help="SPEC §11-8: Run #748 catch-up to drain reload->enable dirty rows before completing enable.")
    p_en.add_argument("--execute", action="store_true", help="Required for live Cloudflare KV mutation.")

    p_kill = sub.add_parser("kill", help="Kill switch: flip db:routing:v1:learning to d1_only and record __kill_switch__ in PG.")
    _add_common(p_kill)
    p_kill.add_argument("--release-ref", required=True, help="7-40 hex git SHA.")
    p_kill.add_argument("--reason", default="operator_kill_switch")
    p_kill.add_argument("--allow-no-pg-for-local-test", action="store_true", help="Local offline test only (when PG is absent).")
    p_kill.add_argument("--execute", action="store_true", help="Required for live Cloudflare KV mutation.")

    p_drain = sub.add_parser("drain", help="Wait >= 65s for KV propagation + negative cache drain, then readback & observe.")
    _add_common(p_drain)
    p_drain.add_argument("--seconds", type=float, default=DEFAULT_DRAIN_SECONDS)
    p_drain.add_argument("--observe-seconds", type=float, default=0.0, help="Post-drain observation window (fails if non-canary writes arrive on d1_only).")
    p_drain.add_argument("--expect-mode", default=None, choices=sorted(ALLOWED_ROUTING_MODES))
    p_drain.add_argument("--check-pg", action="store_true", help="Also check PG applied_flush_v1 delta during/after drain.")

    p_rb = sub.add_parser("readback", help="Read back db:routing:v1:learning + PG capture trigger check (N2) & outbox stats.")
    _add_common(p_rb)
    p_rb.add_argument("--expect-mode", default=None, choices=sorted(ALLOWED_ROUTING_MODES))
    p_rb.add_argument("--check-pg", action="store_true")

    p_can = sub.add_parser("canary", help="Send S1-3 HMAC-signed canary flush and verify applied_flush_v1==1 & outbox==0.")
    _add_common(p_can)
    p_can.add_argument("--apply-url", default=None, help="Controller /internal/pg-mirror/learning/apply URL.")
    p_can.add_argument("--local-canary-apply", action="store_true", help="Local PG drill mode (inserts canary directly).")
    p_can.add_argument("--require-zero-pending", action="store_true")
    p_can.add_argument("--execute", action="store_true", help="Required for live HTTP canary.")

    p_md = sub.add_parser("mark-dirty", help="Record manual table_dirty in ops pg_mirror_outbox_v1 (SPEC §3.10).")
    _add_common(p_md)
    p_md.add_argument("--table", required=True, action="append", help="Table name (repeatable or comma-separated).")
    p_md.add_argument("--window", default=None, help="Unsupported in Stage 1 S1-6 (rejected fail-closed per F6).")
    p_md.add_argument("--source", default="manual:mark-dirty")
    p_md.add_argument("--logical-schema", type=Path, default=None, help="Optional learning logical schema to validate table names.")
    p_md.add_argument("--execute", action="store_true", help="Required for live ops D1 mutation.")

    p_qc = sub.add_parser(
        "quiesce-check",
        help="K2 (SPEC §14-1): Read-only check verifying >= enable_at+65s+15m and 0 active pre-cutoff learning Cloud Run jobs.",
    )
    p_qc.add_argument("--enable-at", default=None, help="Explicit UTC ISO timestamp (defaults to PG active reload_pending enable_at).")
    p_qc.add_argument("--inventory", type=Path, default=DEFAULT_LEARNING_WRITER_INVENTORY, help="Path to S1-0 learning_writer_inventory.json.")
    p_qc.add_argument("--identities", type=Path, default=None, help="Optional path to gcp-runtime-identities.json for job name verification.")
    p_qc.add_argument("--region", default=DEFAULT_CLOUD_RUN_REGION, help="Cloud Run region (default: asia-east1).")
    p_qc.add_argument("--out", type=Path, default=None, help="Optional output path to write signed quiesce-check receipt JSON.")
    fpc.add_formal_target_args(p_qc)

    args = parser.parse_args(argv)
    pg_dsn_str = ""
    pg_target: PgTarget | None = None
    secret_list: list[str] = []

    def _resolve_pg_target_now() -> PgTarget | None:
        nonlocal pg_dsn_str
        if fpc.has_any_formal_flag(args):
            pg_spec = fpc.resolve_cli_pg_target(args, require_connection=True)
            assert pg_spec is not None
            secret_list.extend(pg_spec.secrets)
            return pg_spec
        pg_dsn_str = (os.environ.get("PG_DSN") or os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
        if pg_dsn_str:
            secret_list.append(pg_dsn_str)
        return pg_dsn_str or None

    # CR r1 F2: `kill` MUST defer PG/formal resolution until AFTER KV is flipped to d1_only and read back!
    if args.command != "kill":
        try:
            pg_target = _resolve_pg_target_now()
        except RuntimeError as exc:
            sys.stderr.write(f"ACTIVATE_FAILED: {fpc.sanitize_error_text(str(exc), dsn=pg_dsn_str, secrets=secret_list)}\n")
            return EXIT_REFUSED

    try:
        if args.command == "enable":
            kv, is_live = _build_kv(args)
            if is_live and not args.execute:
                raise ActivateError("REFUSED: Live KV enable requires --execute")
            ledger = FileStateLedger(args.state_file) if args.state_file else None
            lschema = json.loads(args.logical_schema.read_text(encoding="utf-8"))
            excl = json.loads(args.exclusions.read_text(encoding="utf-8")) if (args.exclusions and args.exclusions.is_file()) else None
            use_target = pg_target
            # CR r3 Suggestion #3: Live enable (non---post-kill) MUST ALWAYS inspect ops outbox (never silently default to 0)!
            require_ops = bool(args.run_catchup) or (is_live and not args.post_kill)
            ops = _build_ops_outbox(args, required=require_ops, local_mode=not is_live)
            catchup_runner = None
            if args.run_catchup:
                if use_target is None or ops is None:
                    raise ReceiptGateError("REFUSED: --run-catchup requires PG connection and ops outbox store")
                if isinstance(use_target, fpc.PgConnSpec):
                    catchup_runner = grl.build_production_catchup_runner(
                        dsn="",
                        connect_kwargs=use_target.connect_kwargs,
                        ops_store=ops,
                    )
                else:
                    catchup_runner = grl.build_production_catchup_runner(dsn=use_target, ops_store=ops)
            res = cmd_enable(
                kv=kv,
                release_ref=args.release_ref,
                logical_schema=lschema,
                exclusions=excl,
                receipt_path=args.receipt,
                ledger=ledger,
                pg_dsn=use_target,  # type: ignore[arg-type]
                ops_outbox=ops,
                catchup_runner=catchup_runner,
                explicit_last_kill_at=args.last_kill_at,
                allow_initial_activation=args.initial_activation,
                post_kill=args.post_kill,
                complete_post_kill=args.complete_post_kill,
                is_live_kv=is_live,
            )
        elif args.command == "kill":
            kv, is_live = _build_kv(args)
            if is_live and not args.execute:
                raise ActivateError("REFUSED: Live KV kill requires --execute")
            if is_live and args.allow_no_pg_for_local_test:
                raise ActivateError("REFUSED: --allow-no-pg-for-local-test is forbidden in live KV mode")
            ledger = FileStateLedger(args.state_file) if args.state_file else None
            res = cmd_kill(
                kv=kv,
                release_ref=args.release_ref,
                reason=args.reason,
                ledger=ledger,
                pg_dsn=None,
                pg_target_resolver=_resolve_pg_target_now,
                require_pg_record=(is_live or not args.allow_no_pg_for_local_test),
            )
        elif args.command == "drain":
            kv, is_live = _build_kv(args)
            use_target = pg_target if (args.check_pg and pg_target is not None) else None
            res = cmd_drain(
                kv=kv,
                seconds=args.seconds,
                observe_seconds=args.observe_seconds,
                expect_mode=args.expect_mode,
                is_live_kv=is_live,
                pg_dsn=use_target,  # type: ignore[arg-type]
            )
        elif args.command == "readback":
            kv, is_live = _build_kv(args)
            ops = _build_ops_outbox(args, required=False, local_mode=not is_live)
            if args.check_pg and pg_target is None:
                raise ActivateError("REFUSED: --check-pg requires PG_DSN / CLOUDSQL_TEST_PG_DSN or --formal-target")
            # N2 (§11-7): Whenever PG connection is configured, always verify 0 lingering capture triggers!
            res = cmd_readback(
                kv=kv,
                expect_mode=args.expect_mode,
                pg_dsn=pg_target,  # type: ignore[arg-type]
                ops_outbox=ops,
            )
        elif args.command == "canary":
            kv, is_live = _build_kv(args)
            if (is_live or not args.local_canary_apply) and not args.execute:
                raise ActivateError("REFUSED: Live canary requires --execute")
            if pg_target is None:
                raise ActivateError("REFUSED: PG_DSN / CLOUDSQL_TEST_PG_DSN or --formal-target is required for canary readback")
            ops = _build_ops_outbox(args, required=False, local_mode=not is_live)
            res = cmd_canary(
                kv=kv,
                pg_dsn=pg_target,
                ops_outbox=ops,
                apply_url=args.apply_url,
                local_canary_apply=args.local_canary_apply,
                require_zero_total_pending=args.require_zero_pending,
            )
        elif args.command == "mark-dirty":
            if args.window is not None:
                err = ActivateError(
                    "REFUSED: --window is not supported in Stage 1 S1-6 (pg_mirror_outbox_v1 has no window column; "
                    "refusing to silently discard --window). Use gap_reload_learning.py --tables for historical backfill."
                )
                err.exit_code = EXIT_REFUSED
                raise err
            is_live_ops = args.ops_sqlite is None
            if is_live_ops and not args.execute:
                raise ActivateError("REFUSED: Live ops D1 mark-dirty requires --execute")
            ops = _build_ops_outbox(args, required=True, local_mode=not is_live_ops)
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
        elif args.command == "quiesce-check":
            res = cmd_quiesce_check(
                inventory_path=args.inventory,
                identities_path=args.identities,
                enable_at=args.enable_at,
                pg_dsn=pg_target,  # type: ignore[arg-type]
                region=args.region,
                out_path=args.out,
            )
        else:  # pragma: no cover
            raise ActivateError(f"Unknown command {args.command!r}")
    except (ActivateError, grl.GapReloadError) as exc:
        sys.stderr.write(f"ACTIVATE_FAILED: {fpc.sanitize_error_text(str(exc), pg_dsn_str, secret_list)}\n")
        return exc.exit_code
    except Exception as exc:
        sys.stderr.write(f"ACTIVATE_FAILED: {fpc.format_safe_pg_error(exc, dsn=pg_dsn_str, secrets=secret_list)}\n")
        return EXIT_ERROR
    finally:
        pg_target = None

    print(json.dumps(fpc.redact_json_obj(res, dsn=pg_dsn_str, secrets=secret_list), indent=2, ensure_ascii=False))
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
