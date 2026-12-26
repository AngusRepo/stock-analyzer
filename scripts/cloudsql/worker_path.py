#!/usr/bin/env python3
"""Card #978 (r2): Formal Cloud SQL Worker Path Setup, Recovery, and Cert Rotation CLI.

Source SPEC: `output/cloudsql-worker-path-20261226/SPEC.md`
CR Alignment: Addresses PR #933 r1 findings F1-F9 and suggestions S1-S5.
(F10 edits `apply_formal_sql.py` and stacks on `main` after PR #932 merges.)

Subcommands (shared formal login via `formal_pg_conn.py`; M1-c executes):
  - `plan`         : Strictly 100% read-only (0 Cloud SQL, 0 Cloudflare, 0 KV, 0 Discord writes).
                     Prints current Cloud SQL settings, exact 3 target fields, Cloudflare IPv4
                     summary, worker role + `max_connections` budget formula, and receipt expiry
                     status (if `--receipt` is provided).
  - `check-expiry` : Read-only on Cloud SQL. Evaluates receipt cert expiry against the 30-day
                     threshold and dispatches to existing Discord operator webhook and/or
                     existing monitoring KV key (`cloudsql:worker_path:cert_expiry:v1`, 0 new
                     D1 tables). Intended for M1-c scheduled cron monitoring (S2, S3).
  - `prepare`      : Requires `--formal-target` + `--execute`. Order (F9): read-only checks +
                     verify worker password secret exists -> apply worker role LOGIN + local
                     SCRAM-SHA-256 password (F3) + minimal DML grants -> issue Cloud SQL client
                     cert (0600 temp key shredded & deleted in `finally`) -> upload server CA +
                     client mTLS cert via Cloudflare REST API JSON body. Incremental `IN_PROGRESS`
                     receipts after each step. NEVER changes Cloud SQL network settings.
  - `open`         : Requires `--formal-target` + `--execute` + `--go "<Wei approval>"` (F6).
                     Full preflight BEFORE any write (RUNNABLE, 0 pending ops, currently closed,
                     valid non-expired `prepare` receipt, wrangler + probe deps ready, both
                     Cloudflare certs readable, both M1-c & controller IAM connectors return 1,
                     valid CF IPv4 list). Then single atomic `--async` patch + `operations wait`
                     (>=15m, F5), full `settings` diff (F8 `requireSsl` narrow allowance), exact
                     `authorizedNetworks` readback, and 5-way verification where all 3 direct
                     probes run FROM Cloudflare via temp Hyperdrive + temp probe Worker (F1, F2,
                     F4) and both connector probes run from M1-c (F7 controller SA IAM + SET ROLE
                     `sv_controller`). Cleans up all temp Hyperdrives & Workers (0 residue).
                     Auto-runs resilient `close` on ANY failure, timeout, drift, or INT/TERM/HUP.
  - `connect`      : Requires `--formal-target` + `--execute` + `--go "<Wei approval>"` (F6).
                     Creates formal Hyperdrive via Cloudflare REST API JSON body with
                     `caching.disabled=true`, `sslmode=verify-ca`, mTLS certs, and explicit
                     `origin_connection_limit <= role_conn_limit` (S1), reads back config, verifies
                     via bundled temp probe Worker (60s propagation retry, F4), deletes temp Worker
                     (0 residue). On failure: deletes formal Hyperdrive AND auto-runs `close` (F9).
  - `close`        : Requires `--formal-target` + `--execute`. Recovery: waits for pending Cloud SQL
                     operations (F5), sends close patch even if initial describe fails (F9), retries
                     on op-in-progress, waits for 0 pending ops before readback (retried), verifies
                     Cloudflare-origin direct-with-cert rejected (F1) & connectors OK. Documents
                     whether worker role remains LOGIN and supports `--disable-worker-login` (S5).
                     On failure -> distinct `EXIT_CLOSE_FAILED` (4) + safe recovery cmd (0 IPs,
                     0 GCP project IDs) noting to wait for pending operations first.
  - `rotate`       : Requires `--formal-target` + `--execute`. Zero-downtime rotation: issues new
                     cert, uploads & swaps onto Hyperdrive, verifies from Cloudflare via temp probe
                     Worker (0 residue), THEN revokes old Cloud SQL cert, persists updated receipt
                     before best-effort expiry alert, and deletes old CF cert with bounded retry +
                     resumable `pending_cf_cert_deletions` on Cloudflare error `1476` (non-fatal).
                     Intercepts INT/TERM/HUP to roll Hyperdrive back to old cert and record new IDs.
"""
from __future__ import annotations

import argparse
import base64
import contextlib
from dataclasses import dataclass, field
import datetime as dt
import hashlib
import hmac
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets as py_secrets
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence
import urllib.error
import urllib.parse
import urllib.request

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_REPO_ROOT = SCRIPT_DIR.parents[1]
DEFAULT_PROBE_DIR = SCRIPT_DIR / "worker_path_probe"
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import formal_pg_conn as fpc  # noqa: E402

# ---------------------------------------------------------------------------
# Exit Codes (distinct codes for clean error vs refusal vs rollback vs close failure)
# ---------------------------------------------------------------------------
EXIT_OK = 0
EXIT_ERROR = 1
EXIT_REFUSED = 2
EXIT_OPEN_ROLLED_BACK = 3
EXIT_CLOSE_FAILED = 4
EXIT_INTERRUPTED_ROLLED_BACK = 130

# ---------------------------------------------------------------------------
# Formal Cloud SQL & Cloudflare Constants
# ---------------------------------------------------------------------------
FORMAL_INSTANCE = fpc.FORMAL_INSTANCE_ALLOWLIST
FORMAL_DB = fpc.FORMAL_DB_ALLOWLIST
FORMAL_PG_PORT = 5432

TARGET_SSL_MODE = "TRUSTED_CLIENT_CERTIFICATE_REQUIRED"
OPEN_CONNECTOR_ENFORCEMENT = "NOT_REQUIRED"
CLOSED_CONNECTOR_ENFORCEMENT = "REQUIRED"

CF_IPV4_TEXT_URL = "https://www.cloudflare.com/ips-v4"
CF_IPS_API_URL = "https://api.cloudflare.com/client/v4/ips"
ALLOWED_CF_IP_URLS: frozenset[str] = frozenset({CF_IPV4_TEXT_URL, CF_IPS_API_URL})
DEFAULT_CF_API_BASE = "https://api.cloudflare.com/client/v4"
CF_CERT_IN_USE_ERROR_CODE = 1476

DEFAULT_HYPERDRIVE_NAME = "stockvision-pg-formal-worker"
TEMP_HYPERDRIVE_PREFIX = "stockvision-worker-path-probe-hd-"
PROBE_WORKER_PREFIX = "stockvision-worker-path-probe-"
CERT_COMMON_NAME_PREFIX = "sv-worker-"
CONTROLLER_SA_PREFIX = "stockvision-ml-controller"
SQLSERVICE_LOGIN_SCOPE = "https://www.googleapis.com/auth/sqlservice.login"

# F5: Minimum 15-minute Cloud SQL operation wait timeout.
DEFAULT_OPERATION_WAIT_TIMEOUT_SEC = 900
DEFAULT_CLOSE_PATCH_RETRIES = 3
DEFAULT_READBACK_RETRIES = 3

# F4: Probe Worker URL propagation retry budget (60s).
DEFAULT_PROBE_RETRY_TIMEOUT_SEC = 60.0
DEFAULT_PROBE_RETRY_INTERVAL_SEC = 2.0

# Rule 6 + F5: Safe copy-paste recovery command (ZERO IP addresses, ZERO GCP project IDs).
SAFE_WAIT_OPS_NOTE = (
    f"Wait for pending Cloud SQL operations first: "
    f"gcloud sql operations list --instance={FORMAL_INSTANCE} --filter='status!=DONE'"
)
SAFE_RECOVERY_COMMAND = (
    f"gcloud sql instances patch {FORMAL_INSTANCE} "
    f"--clear-authorized-networks "
    f"--connector-enforcement={CLOSED_CONNECTOR_ENFORCEMENT} "
    f"--ssl-mode={TARGET_SSL_MODE} "
    f"--quiet"
)

# Rule 4: Dedicated worker roles aligned with scripts/cloudsql/roles.sql.
ALLOWED_WORKER_ROLES: dict[str, dict[str, Any]] = {
    "sv_trade": {
        "conn_limit": 25,
        "statement_timeout": "5s",
        "lock_timeout": "2s",
        "default_transaction_read_only": "off",
        "pass_secret": "stockvision-pg-formal-sv-trade-pass",
    },
    "sv_worker_bg": {
        "conn_limit": 15,
        "statement_timeout": "60s",
        "lock_timeout": "5s",
        "default_transaction_read_only": "off",
        "pass_secret": "stockvision-pg-formal-sv-worker-bg-pass",
    },
}

FORBIDDEN_WORKER_ROLES: frozenset[str] = frozenset(
    {
        "sv_controller",
        "sv_readonly",
        "postgres",
        "cloudsqlsuperuser",
        "cloudsqladmin",
        "cloudsqlagent",
        "cloudsqlimportexport",
        "cloudsqlreplica",
        "sv_admin",
        "pg_read_all_data",
        "pg_write_all_data",
        "pg_execute_server_program",
        "pg_read_server_files",
        "pg_write_server_files",
        "pg_signal_backend",
    }
)

ALLOWED_DOMAIN_SCHEMAS: tuple[str, ...] = (
    "learning",
    "market",
    "core",
    "ops",
    "paper",
    "research",
    "execution",
)
DEFAULT_WORKER_GRANT_SCHEMAS: tuple[str, ...] = ("learning",)

# Rule 4: Explicit max_connections budget defaults aligned with roles.sql & design §1.1.
DEFAULT_HYPERDRIVE_POOL = 40  # sv_trade (25) + sv_worker_bg (15)
DEFAULT_CONTROLLER_CONNS = 20  # sv_controller (20)
DEFAULT_M1C_RESERVE = 20  # sv_readonly (5) + M1-c proxy + admin/replication headroom (15)
DEFAULT_MAX_CONNECTIONS = 200  # Cloud SQL PG 16 Enterprise 2C/8G default

# Rule 8 + S3: 30-day pre-expiry alerting reusing existing Discord webhook & KV monitoring.
DEFAULT_EXPIRY_WARN_DAYS = 30
CERT_EXPIRY_KV_KEY = "cloudsql:worker_path:cert_expiry:v1"
CERT_EXPIRY_ALERT_CONSUMER = (
    "M1-c scheduled daily/weekly cron runs `worker_path.py check-expiry --receipt <path>` -> "
    "Discord operator webhook + existing monitoring KV key `cloudsql:worker_path:cert_expiry:v1` "
    "(0 new D1 tables)"
)

# Rule 3: ONLY these 3 settings paths may mutate during open/close
# (plus monotonic settingsVersion, and F8 narrow requireSsl (None|False)->True when sslMode=TRUSTED_CLIENT_CERTIFICATE_REQUIRED).
ALLOWED_MUTATED_SETTINGS_PATHS: frozenset[str] = frozenset(
    {
        "ipConfiguration.sslMode",
        "ipConfiguration.authorizedNetworks",
        "ipConfiguration.connectorEnforcement",
    }
)

# Rule 2: Forbidden IPv4 ranges (RFC 6598 CGNAT etc.).
_CGNAT_NET = ipaddress.IPv4Network("100.64.0.0/10")

# Redaction regexes (layered on top of formal_pg_conn.sanitize_error_text).
_PEM_PRIVATE_KEY_RE = re.compile(
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
    re.MULTILINE,
)
_SCRAM_PREFIX = "SCRAM-SHA-256" + "$"
_SCRAM_VERIFIER_RE = re.compile(r"SCRAM-SHA-256" + r"\$\d+:[A-Za-z0-9+/=]+\$[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+")
_BEARER_TOKEN_RE = re.compile(r"(?i)(Bearer\s+)[A-Za-z0-9._~+/=-]{8,}")
_DISCORD_WEBHOOK_RE = re.compile(
    r"https?://(?:canary\.|ptb\.)?discord(?:app)?\.com/api(?:/v\d+)?/webhooks/\d+/[A-Za-z0-9._-]+",
    re.IGNORECASE,
)
_CF_ACCOUNT_PATH_RE = re.compile(r"/accounts/[0-9a-fA-F]{16,64}\b")
_SAFE_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
_SAFE_COMMON_NAME_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]{2,62}$")
_SAFE_WORKER_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{2,62}$")

# F8: Strict client-certificate-required regex ONLY (rejects server cert verify / generic ssl / pg_hba errors!).
_CERT_REJECTION_RE = re.compile(
    r"(?:connection\s+requires\s+a\s+valid\s+client\s+certificate|"
    r"tlsv13?\s+alert\s+certificate\s+required|"
    r"ssl\s+alert\s+number\s+116|"
    r"alert\s+certificate\s+required)",
    re.IGNORECASE,
)
_AUTH_REJECTION_RE = re.compile(
    r"(?:password\s+authentication\s+failed|\b28P01\b)",
    re.IGNORECASE,
)
_DIRECT_CLOSED_RE = re.compile(
    r"(?:connection\s+refused|timeout|timed\s+out|network\s+is\s+unreachable|"
    r"connector\s+enforcement|not\s+authorized|authorized\s+network|econnrefused|"
    r"could\s+not\s+connect|connection\s+reset|server\s+closed\s+the\s+connection|"
    r"origin.*unreachable|failed\s+to\s+connect)",
    re.IGNORECASE,
)
_OP_IN_PROGRESS_RE = re.compile(
    r"(?:operation.*in\s+progress|another\s+operation|INVALID_STATE|already\s+in\s+progress|conflict)",
    re.IGNORECASE,
)
_TRANSIENT_WORKER_HTTP_CODES: frozenset[int] = frozenset({404, 502, 503, 504, 520, 521, 522, 523, 524, 525, 526, 530})

# Signals intercepted for safe rollback during `open` and `rotate` (F9: includes SIGHUP!).
_INTERCEPTED_SIGNALS: tuple[int, ...] = tuple(
    sig for sig in (signal.SIGINT, signal.SIGTERM, getattr(signal, "SIGHUP", None)) if sig is not None
)


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------
class WorkerPathError(RuntimeError):
    """Fail-closed operational or validation error with explicit exit code and sanitized metadata."""

    def __init__(
        self,
        message: str,
        *,
        exit_code: int = EXIT_ERROR,
        error_class: str | None = None,
        sqlstate: str | None = None,
        receipt: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.exit_code = exit_code
        self.error_class = error_class
        self.sqlstate = sqlstate
        self.receipt = receipt


class OperationInterruptedError(WorkerPathError):
    """Raised by SIGINT/SIGTERM/SIGHUP handler so open/rotate triggers automatic recovery."""

    def __init__(self, signum: int) -> None:
        super().__init__(
            f"Operation interrupted by signal {signum}",
            exit_code=EXIT_INTERRUPTED_ROLLED_BACK,
            error_class=f"signal_{signum}",
        )
        self.signum = signum


class UnexpectedSettingsDriftError(WorkerPathError):
    """Raised when Rule 3 full settings snapshot diff detects a 4th setting mutation."""

    def __init__(self, diffs: Sequence[dict[str, Any]]) -> None:
        paths = [str(d.get("path", "<unknown>")) for d in diffs]
        super().__init__(
            f"SETTINGS_DRIFT_DETECTED: unexpected settings mutated outside allowed 3 fields: {paths}",
            exit_code=EXIT_OPEN_ROLLED_BACK,
            error_class="settings_drift",
        )
        self.diffs = list(diffs)


class CloudflareApiError(WorkerPathError):
    """Structured Cloudflare REST API error preserving numeric error codes (e.g. 1476) and safe reason."""

    def __init__(
        self,
        message: str,
        *,
        http_status: int,
        error_codes: Sequence[int] = (),
        raw_error_messages: Sequence[str] = (),
    ) -> None:
        super().__init__(message, exit_code=EXIT_ERROR, error_class=f"cf_http_{http_status}")
        self.http_status = http_status
        self.error_codes = tuple(int(c) for c in error_codes)
        self.raw_error_messages = tuple(str(m) for m in raw_error_messages)

    def has_code(self, code: int) -> bool:
        return code in self.error_codes


# ---------------------------------------------------------------------------
# Secret Vault, Redaction & 0600 Temp File Helpers (Rule 5)
# ---------------------------------------------------------------------------
class SecretVault:
    """In-memory registry of sensitive values that MUST be scrubbed from all outputs."""

    def __init__(self, initial: Iterable[str] = ()) -> None:
        self._secrets: list[str] = []
        for s in initial:
            self.add(s)

    def add(self, value: str | None) -> None:
        if not value:
            return
        raw = str(value)
        if raw and raw not in self._secrets:
            self._secrets.append(raw)
        if "\n" in raw:
            for line in raw.splitlines():
                ln = line.strip()
                if len(ln) >= 12 and not ln.startswith("-----"):
                    if ln not in self._secrets:
                        self._secrets.append(ln)

    def values(self) -> tuple[str, ...]:
        return tuple(self._secrets)

    def __repr__(self) -> str:
        return f"SecretVault(count={len(self._secrets)})"

    def __str__(self) -> str:
        return self.__repr__()


def sanitize_output_text(text: str, secrets: Iterable[str] = ()) -> str:
    """Scrub passwords, SCRAM verifiers, private keys, tokens, webhooks, IPs, SA emails, and project IDs."""
    out = _PEM_PRIVATE_KEY_RE.sub("<redacted-private-key>", text or "")
    out = _SCRAM_VERIFIER_RE.sub("<redacted-scram>", out)
    out = _DISCORD_WEBHOOK_RE.sub("<redacted-webhook>", out)
    out = _BEARER_TOKEN_RE.sub(r"\1<redacted-token>", out)
    out = _CF_ACCOUNT_PATH_RE.sub("/accounts/<redacted-account>", out)
    out = fpc.sanitize_error_text(out, secrets=secrets)
    return out


def redact_receipt(obj: Any, secrets: Iterable[str] = ()) -> Any:
    """Recursively sanitize every string value and key in a receipt JSON object."""
    if isinstance(obj, str):
        return sanitize_output_text(obj, secrets=secrets)
    if isinstance(obj, dict):
        return {
            (sanitize_output_text(k, secrets=secrets) if isinstance(k, str) else k): redact_receipt(
                v, secrets=secrets
            )
            for k, v in obj.items()
        }
    if isinstance(obj, (list, tuple)):
        return [redact_receipt(item, secrets=secrets) for item in obj]
    return obj


def _format_diag_error(exc: Exception, vault: SecretVault) -> str:
    """S4: Preserve sanitized SQLSTATE and error class without leaking credentials/hosts."""
    sqlstate = getattr(exc, "sqlstate", None)
    err_cls = getattr(exc, "error_class", None) or type(exc).__name__
    parts = [f"error_class={err_cls}"]
    if sqlstate:
        parts.append(f"sqlstate={sqlstate}")
    return sanitize_output_text(" ".join(parts), vault.values())


def _utc_now_iso(now: dt.datetime | None = None) -> str:
    cur = now if now is not None else dt.datetime.now(dt.timezone.utc)
    if cur.tzinfo is None:
        cur = cur.replace(tzinfo=dt.timezone.utc)
    return cur.astimezone(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def shred_and_unlink(path: Path) -> None:
    """Zero-overwrite a sensitive temp file before unlinking it."""
    try:
        if path.exists() and path.is_file() and not path.is_symlink():
            size = path.stat().st_size
            if size > 0:
                with path.open("r+b") as fh:
                    fh.write(b"\x00" * size)
                    fh.flush()
                    os.fsync(fh.fileno())
    except OSError:
        pass
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


def write_0600_temp_file(dir_path: Path, filename: str, content: str) -> Path:
    """Atomically create a 0600 temp file (never world-readable at any point) and verify mode."""
    target = dir_path / filename
    target.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(target), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.chmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
            fh.flush()
    except Exception:
        shred_and_unlink(target)
        raise
    mode = stat.S_IMODE(target.stat().st_mode)
    if mode != 0o600:
        shred_and_unlink(target)
        raise WorkerPathError(
            f"REFUSED: temp secret file mode {oct(mode)} != 0o600",
            exit_code=EXIT_REFUSED,
        )
    return target


@contextlib.contextmanager
def secure_temp_dir(prefix: str = "sv-worker-path-") -> Iterator[Path]:
    """Create a 0700 temp directory; unlink symlinks first, shred real files, and remove tree in finally."""
    raw_dir = tempfile.mkdtemp(prefix=prefix)
    os.chmod(raw_dir, 0o700)
    dir_path = Path(raw_dir)
    try:
        yield dir_path
    finally:
        # Remove top-level symlinks (such as node_modules) before walking so we NEVER touch symlink targets.
        for child in list(dir_path.iterdir()):
            if child.is_symlink():
                try:
                    child.unlink(missing_ok=True)
                except OSError:
                    pass
        for root, _dirs, files in os.walk(dir_path, topdown=False, followlinks=False):
            for fname in files:
                p = Path(root) / fname
                if p.is_symlink():
                    try:
                        p.unlink(missing_ok=True)
                    except OSError:
                        pass
                else:
                    shred_and_unlink(p)
        shutil.rmtree(dir_path, ignore_errors=True)


def atomic_write_receipt(path: Path, payload: Mapping[str, Any], vault: SecretVault) -> dict[str, Any]:
    """Sanitize and atomically write a JSON receipt (mode 0600)."""
    clean = redact_receipt(dict(payload), secrets=vault.values())
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + f".tmp.{os.getpid()}")
    raw_text = json.dumps(clean, indent=2, ensure_ascii=False, sort_keys=False) + "\n"
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(raw_text)
        fh.flush()
    os.replace(tmp, path)
    return clean


def _save_receipt_if_path(path: Path | None, payload: Mapping[str, Any], vault: SecretVault) -> dict[str, Any]:
    if path is not None:
        return atomic_write_receipt(path, payload, vault)
    return redact_receipt(dict(payload), secrets=vault.values())


def load_receipt(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise WorkerPathError(f"REFUSED: receipt file not found: {path.name}", exit_code=EXIT_REFUSED)
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise WorkerPathError(
            f"REFUSED: receipt file is not valid JSON ({type(exc).__name__})",
            exit_code=EXIT_REFUSED,
        ) from None
    if not isinstance(data, dict):
        raise WorkerPathError("REFUSED: receipt root must be a JSON object", exit_code=EXIT_REFUSED)
    return data


# ---------------------------------------------------------------------------
# F3: Local SCRAM-SHA-256 Verifier Computation (Never Sends Plaintext Password)
# ---------------------------------------------------------------------------
def compute_scram_sha256_verifier(
    password: str,
    username: str,
    *,
    pgconn: Any = None,
    iterations: int = 4096,
) -> str:
    """Compute a PostgreSQL 16 SCRAM-SHA-256 verifier locally (F3).

    Uses real psycopg 3 `conn.pgconn.encrypt_password(..., b"scram-sha-256")` when available;
    falls back to RFC 7677 pure-Python PBKDF2-HMAC-SHA256 for offline test doubles.
    """
    if not password:
        raise WorkerPathError("REFUSED: empty password cannot be hashed", exit_code=EXIT_REFUSED)
    if pgconn is not None and callable(getattr(pgconn, "encrypt_password", None)):
        raw = pgconn.encrypt_password(
            password.encode("utf-8"),
            username.encode("utf-8"),
            b"scram-sha-256",
        )
        verifier = raw.decode("ascii") if isinstance(raw, (bytes, bytearray)) else str(raw)
        if not verifier.startswith(_SCRAM_PREFIX):
            raise WorkerPathError("Failed to compute SCRAM-SHA-256 verifier via libpq", exit_code=EXIT_ERROR)
        return verifier

    salt = py_secrets.token_bytes(16)
    salted_pw = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations, dklen=32)
    client_key = hmac.new(salted_pw, b"Client Key", hashlib.sha256).digest()
    stored_key = hashlib.sha256(client_key).digest()
    server_key = hmac.new(salted_pw, b"Server Key", hashlib.sha256).digest()
    return (
        f"{_SCRAM_PREFIX}{iterations}:{base64.b64encode(salt).decode('ascii')}"
        f"${base64.b64encode(stored_key).decode('ascii')}:{base64.b64encode(server_key).decode('ascii')}"
    )


def build_alter_role_login_sql(worker_role: str, conn_limit: int, scram_verifier: str) -> Any:
    """Build standard `ALTER ROLE ... WITH LOGIN ... PASSWORD <scram>` (F3: zero DO/format bug)."""
    if not _SAFE_IDENT_RE.fullmatch(worker_role):
        raise WorkerPathError(f"REFUSED: unsafe worker role identifier {worker_role!r}", exit_code=EXIT_REFUSED)
    if not scram_verifier.startswith(_SCRAM_PREFIX) or "'" in scram_verifier or ";" in scram_verifier:
        raise WorkerPathError("REFUSED: invalid SCRAM-SHA-256 verifier format", exit_code=EXIT_REFUSED)
    try:
        from psycopg import sql as pg_sql  # type: ignore

        return pg_sql.SQL(
            "ALTER ROLE {} WITH LOGIN NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT {} PASSWORD {}"
        ).format(pg_sql.Identifier(worker_role), pg_sql.Literal(int(conn_limit)), pg_sql.Literal(scram_verifier))
    except ImportError:
        return (
            f'ALTER ROLE "{worker_role}" WITH LOGIN NOCREATEDB NOCREATEROLE NOINHERIT '
            f"CONNECTION LIMIT {int(conn_limit)} PASSWORD '{scram_verifier}'"
        )


# ---------------------------------------------------------------------------
# F4: Explicit Wrangler Binary & Probe Bundle Validation
# ---------------------------------------------------------------------------
def resolve_wrangler_bin(
    *,
    explicit_bin: str | None = None,
    repo_root: Path = DEFAULT_REPO_ROOT,
) -> Path:
    """Resolve and validate executable `wrangler` binary BEFORE mutating anything (F4)."""
    candidates: list[Path] = []
    if explicit_bin:
        candidates.append(Path(explicit_bin))
    else:
        candidates.append(repo_root / "worker" / "node_modules" / ".bin" / "wrangler")
        which_hit = shutil.which("wrangler")
        if which_hit:
            candidates.append(Path(which_hit))
    for cand in candidates:
        if cand.is_file() and os.access(str(cand), os.X_OK):
            return cand
    raise WorkerPathError(
        "REFUSED: executable wrangler binary not found (pass --wrangler-bin or install under worker/node_modules/.bin/wrangler)",
        exit_code=EXIT_REFUSED,
        error_class="wrangler_missing",
    )


def validate_probe_bundle_ready(
    probe_dir: Path = DEFAULT_PROBE_DIR,
    *,
    require_node_modules: bool = True,
) -> Path:
    """Validate `scripts/cloudsql/worker_path_probe/` locked bundle assets before starting (F4)."""
    required_files = (
        probe_dir / "package.json",
        probe_dir / "package-lock.json",
        probe_dir / "wrangler.template.toml",
        probe_dir / "src" / "index.mjs",
    )
    missing = [str(p.name) for p in required_files if not p.is_file()]
    if missing:
        raise WorkerPathError(
            f"REFUSED: probe Worker directory missing required file(s): {missing}",
            exit_code=EXIT_REFUSED,
            error_class="probe_bundle_missing",
        )
    if require_node_modules and not (probe_dir / "node_modules" / "pg" / "package.json").is_file():
        raise WorkerPathError(
            "REFUSED: probe Worker node_modules/pg missing; run `npm ci --prefix scripts/cloudsql/worker_path_probe` before running open/connect/rotate",
            exit_code=EXIT_REFUSED,
            error_class="probe_deps_missing",
        )
    return probe_dir


# ---------------------------------------------------------------------------
# Rule 2: Official Cloudflare IPv4 CIDR Validation & Exact Readback
# ---------------------------------------------------------------------------
def parse_and_validate_cf_ipv4_cidrs(
    raw_entries: Sequence[str],
    *,
    forbidden_ips: Iterable[str] = (),
) -> tuple[str, ...]:
    """Validate official Cloudflare published IPv4 CIDR list strictly (Rule 2)."""
    if not isinstance(raw_entries, Sequence) or isinstance(raw_entries, (str, bytes)):
        raise WorkerPathError("REFUSED: Cloudflare IPv4 list must be a sequence", exit_code=EXIT_REFUSED)
    cleaned_raw = [str(item).strip() for item in raw_entries if str(item).strip()]
    if not cleaned_raw:
        raise WorkerPathError("REFUSED: Cloudflare IPv4 list is empty", exit_code=EXIT_REFUSED)

    forbidden_addrs: list[ipaddress.IPv4Address] = []
    for fip in forbidden_ips:
        fraw = (fip or "").strip()
        if not fraw:
            continue
        try:
            forbidden_addrs.append(ipaddress.IPv4Address(fraw.split("/", 1)[0]))
        except ValueError:
            pass

    validated: list[str] = []
    seen: set[str] = set()
    for raw in cleaned_raw:
        if "/" not in raw:
            raise WorkerPathError(
                "REFUSED: Cloudflare IPv4 list contains bare IP without CIDR prefix",
                exit_code=EXIT_REFUSED,
            )
        try:
            net = ipaddress.IPv4Network(raw, strict=True)
        except ValueError:
            raise WorkerPathError(
                "REFUSED: Cloudflare IPv4 list contains malformed or non-IPv4 CIDR entry",
                exit_code=EXIT_REFUSED,
            ) from None
        if str(net) == "0.0.0.0/0" or net.prefixlen < 8:
            raise WorkerPathError(
                f"REFUSED: overly broad CIDR prefix /{net.prefixlen} (0.0.0.0/0 strictly forbidden)",
                exit_code=EXIT_REFUSED,
            )
        if net.prefixlen > 28:
            raise WorkerPathError(
                f"REFUSED: single-host or non-CF narrow CIDR /{net.prefixlen} forbidden (no /32 local IPs)",
                exit_code=EXIT_REFUSED,
            )
        if (
            not net.is_global
            or net.is_private
            or net.is_loopback
            or net.is_link_local
            or net.is_multicast
            or net.is_reserved
            or net.is_unspecified
            or net.overlaps(_CGNAT_NET)
        ):
            raise WorkerPathError(
                "REFUSED: non-public/private/reserved CIDR forbidden in Cloudflare IPv4 list",
                exit_code=EXIT_REFUSED,
            )
        for faddr in forbidden_addrs:
            if faddr in net:
                raise WorkerPathError(
                    "REFUSED: CIDR list overlaps a forbidden local/instance IP",
                    exit_code=EXIT_REFUSED,
                )
        canonical = str(net)
        if canonical in seen:
            raise WorkerPathError(
                "REFUSED: duplicate CIDR entry in Cloudflare IPv4 list",
                exit_code=EXIT_REFUSED,
            )
        seen.add(canonical)
        validated.append(canonical)
    return tuple(validated)


def cidrs_digest(cidrs: Sequence[str]) -> str:
    payload = "\n".join(sorted(cidrs)).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def fetch_cloudflare_ipv4_cidrs(
    *,
    url: str = CF_IPV4_TEXT_URL,
    timeout_sec: float = 15.0,
    http_get: Callable[[str, float], tuple[int, str]] | None = None,
    forbidden_ips: Iterable[str] = (),
) -> tuple[str, ...]:
    """Fetch and strictly validate Cloudflare published IPv4 CIDRs from official URL only."""
    if url not in ALLOWED_CF_IP_URLS:
        raise WorkerPathError(
            f"REFUSED: unauthorized Cloudflare IP list URL (allowed: {sorted(ALLOWED_CF_IP_URLS)})",
            exit_code=EXIT_REFUSED,
        )
    if http_get is None:
        def _default_get(u: str, t: float) -> tuple[int, str]:
            req = urllib.request.Request(u, method="GET", headers={"User-Agent": "stockvision-worker-path/2"})
            with urllib.request.urlopen(req, timeout=t) as resp:
                status = int(getattr(resp, "status", 200))
                body = resp.read().decode("utf-8", errors="strict")
                return status, body
        getter = _default_get
    else:
        getter = http_get

    try:
        status, body = getter(url, timeout_sec)
    except Exception as exc:
        raise WorkerPathError(
            f"REFUSED: failed to fetch Cloudflare IPv4 list ({type(exc).__name__})",
            exit_code=EXIT_REFUSED,
            error_class=type(exc).__name__,
        ) from None

    if status != 200:
        raise WorkerPathError(
            f"REFUSED: Cloudflare IPv4 list endpoint returned HTTP {status}",
            exit_code=EXIT_REFUSED,
        )
    if not (body or "").strip():
        raise WorkerPathError("REFUSED: Cloudflare IPv4 list response is empty", exit_code=EXIT_REFUSED)

    if url == CF_IPS_API_URL:
        try:
            parsed = json.loads(body)
        except Exception:
            raise WorkerPathError("REFUSED: Cloudflare IPs API returned invalid JSON", exit_code=EXIT_REFUSED) from None
        if not isinstance(parsed, dict) or not parsed.get("success"):
            raise WorkerPathError("REFUSED: Cloudflare IPs API returned success=false", exit_code=EXIT_REFUSED)
        result = parsed.get("result")
        if not isinstance(result, dict) or not isinstance(result.get("ipv4_cidrs"), list):
            raise WorkerPathError("REFUSED: Cloudflare IPs API missing result.ipv4_cidrs", exit_code=EXIT_REFUSED)
        raw_list = result["ipv4_cidrs"]
    else:
        raw_list = [ln.strip() for ln in body.splitlines() if ln.strip()]

    return parse_and_validate_cf_ipv4_cidrs(raw_list, forbidden_ips=forbidden_ips)


def extract_authorized_network_cidrs(settings: Mapping[str, Any]) -> list[str]:
    ip_cfg = settings.get("ipConfiguration")
    if not isinstance(ip_cfg, Mapping):
        raise WorkerPathError("READBACK_FAIL: settings.ipConfiguration missing", exit_code=EXIT_ERROR)
    raw_nets = ip_cfg.get("authorizedNetworks")
    if raw_nets is None:
        return []
    if not isinstance(raw_nets, list):
        raise WorkerPathError(
            f"READBACK_FAIL: unexpected authorizedNetworks type {type(raw_nets).__name__}",
            exit_code=EXIT_ERROR,
        )
    out: list[str] = []
    for entry in raw_nets:
        if not isinstance(entry, Mapping) or not isinstance(entry.get("value"), str):
            raise WorkerPathError(
                "READBACK_FAIL: malformed entry in settings.ipConfiguration.authorizedNetworks",
                exit_code=EXIT_ERROR,
            )
        val = entry["value"].strip()
        try:
            net = ipaddress.IPv4Network(val, strict=True)
        except ValueError:
            raise WorkerPathError(
                "READBACK_FAIL: non-canonical or invalid CIDR in authorizedNetworks readback",
                exit_code=EXIT_ERROR,
            ) from None
        out.append(str(net))
    return out


def verify_authorized_networks_readback(
    settings: Mapping[str, Any],
    expected_cidrs: Sequence[str],
) -> None:
    """Rule 2: Exact item-by-item set & count equality on authorizedNetworks readback."""
    actual = extract_authorized_network_cidrs(settings)
    expected = [str(ipaddress.IPv4Network(c, strict=True)) for c in expected_cidrs]
    if len(actual) != len(expected) or set(actual) != set(expected):
        missing_count = len(set(expected) - set(actual))
        extra_count = len(set(actual) - set(expected))
        raise WorkerPathError(
            f"READBACK_FAIL: authorizedNetworks mismatch "
            f"(expected_count={len(expected)}, actual_count={len(actual)}, "
            f"missing={missing_count}, extra={extra_count})",
            exit_code=EXIT_ERROR,
            error_class="authorized_networks_mismatch",
        )


# ---------------------------------------------------------------------------
# Rule 3 + F8: Full `settings` Snapshot Diff (with Narrow `requireSsl` Allowance)
# ---------------------------------------------------------------------------
def _canonicalize_settings_value(path: str, value: Any) -> Any:
    if path == "databaseFlags" and isinstance(value, list):
        if all(isinstance(x, Mapping) for x in value):
            return sorted(
                (dict(x) for x in value),
                key=lambda item: (str(item.get("name", "")), str(item.get("value", ""))),
            )
    return value


def _is_valid_settings_version_bump(before: Any, after: Any) -> bool:
    try:
        b_int = int(str(before))
        a_int = int(str(after))
        return a_int >= b_int >= 0
    except (TypeError, ValueError):
        return False


def _is_allowed_require_ssl_transition(
    before_val: Any,
    after_val: Any,
    after_settings: Mapping[str, Any],
) -> bool:
    """F8: Allow `ipConfiguration.requireSsl` change ONLY from (None|False) -> True
    when `after_settings.ipConfiguration.sslMode == TRUSTED_CLIENT_CERTIFICATE_REQUIRED`."""
    after_ssl = ((after_settings.get("ipConfiguration") or {}).get("sslMode")) if isinstance(after_settings, Mapping) else None
    return (before_val in (None, False)) and (after_val is True) and (after_ssl == TARGET_SSL_MODE)


def diff_instance_settings(
    before_settings: Mapping[str, Any],
    after_settings: Mapping[str, Any],
    *,
    allowed_paths: frozenset[str] = ALLOWED_MUTATED_SETTINGS_PATHS,
) -> list[dict[str, Any]]:
    """Recursively diff full Cloud SQL `settings` snapshots and return ANY disallowed drift."""
    diffs: list[dict[str, Any]] = []

    def _walk(prefix: str, b_val: Any, a_val: Any) -> None:
        if prefix in allowed_paths:
            return
        if prefix == "settingsVersion" and _is_valid_settings_version_bump(b_val, a_val):
            return
        if prefix == "ipConfiguration.requireSsl" and _is_allowed_require_ssl_transition(b_val, a_val, after_settings):
            return
        b_norm = _canonicalize_settings_value(prefix, b_val)
        a_norm = _canonicalize_settings_value(prefix, a_val)
        if isinstance(b_norm, Mapping) and isinstance(a_norm, Mapping):
            all_keys = sorted(set(b_norm.keys()) | set(a_norm.keys()))
            for k in all_keys:
                child_path = f"{prefix}.{k}" if prefix else str(k)
                if child_path in allowed_paths:
                    continue
                if k not in b_norm:
                    if child_path == "ipConfiguration.requireSsl" and _is_allowed_require_ssl_transition(
                        None, a_norm[k], after_settings
                    ):
                        continue
                    diffs.append({"path": child_path, "kind": "added"})
                elif k not in a_norm:
                    diffs.append({"path": child_path, "kind": "removed"})
                else:
                    _walk(child_path, b_norm[k], a_norm[k])
            return
        if b_norm != a_norm:
            diffs.append({"path": prefix or "<root>", "kind": "modified"})

    _walk("", before_settings, after_settings)
    return diffs


def assert_only_allowed_settings_changed(
    before_settings: Mapping[str, Any],
    after_settings: Mapping[str, Any],
) -> None:
    """Fail closed if ANY Cloud SQL setting outside the 3 allowed fields (+ F8 requireSsl) changed."""
    diffs = diff_instance_settings(before_settings, after_settings)
    if diffs:
        raise UnexpectedSettingsDriftError(diffs)


# ---------------------------------------------------------------------------
# Rule 1: Atomic 3-Field Patch & Split-Patch Ordering Guard
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class PatchStep:
    """Represents one `gcloud sql instances patch` call for `open`."""

    ssl_mode: str | None = None
    authorized_networks: tuple[str, ...] | None = None
    connector_enforcement: str | None = None


def build_open_patch_plan(cf_cidrs: Sequence[str]) -> tuple[PatchStep, ...]:
    validated = parse_and_validate_cf_ipv4_cidrs(cf_cidrs)
    return (
        PatchStep(
            ssl_mode=TARGET_SSL_MODE,
            authorized_networks=validated,
            connector_enforcement=OPEN_CONNECTOR_ENFORCEMENT,
        ),
    )


def build_split_open_patch_plan(cf_cidrs: Sequence[str]) -> tuple[PatchStep, ...]:
    validated = parse_and_validate_cf_ipv4_cidrs(cf_cidrs)
    return (
        PatchStep(
            ssl_mode=TARGET_SSL_MODE,
            authorized_networks=None,
            connector_enforcement=None,
        ),
        PatchStep(
            ssl_mode=TARGET_SSL_MODE,
            authorized_networks=validated,
            connector_enforcement=OPEN_CONNECTOR_ENFORCEMENT,
        ),
    )


def validate_patch_sequence(steps: Sequence[PatchStep]) -> None:
    """Enforce Rule 1 strictly for both atomic (1-step) and split (2-step) patch sequences."""
    if not steps or len(steps) > 2:
        raise WorkerPathError(
            f"REFUSED: open patch plan must have 1 (atomic) or 2 (ordered split) steps, got {len(steps)}",
            exit_code=EXIT_REFUSED,
        )
    if len(steps) == 1:
        step = steps[0]
        if step.ssl_mode != TARGET_SSL_MODE:
            raise WorkerPathError(
                f"REFUSED: atomic open patch MUST set sslMode={TARGET_SSL_MODE}",
                exit_code=EXIT_REFUSED,
            )
        if not step.authorized_networks:
            raise WorkerPathError(
                "REFUSED: atomic open patch MUST include validated Cloudflare authorizedNetworks",
                exit_code=EXIT_REFUSED,
            )
        parse_and_validate_cf_ipv4_cidrs(step.authorized_networks)
        if step.connector_enforcement != OPEN_CONNECTOR_ENFORCEMENT:
            raise WorkerPathError(
                f"REFUSED: atomic open patch MUST set connectorEnforcement={OPEN_CONNECTOR_ENFORCEMENT}",
                exit_code=EXIT_REFUSED,
            )
        return

    first, second = steps[0], steps[1]
    if first.ssl_mode != TARGET_SSL_MODE:
        raise WorkerPathError(
            "REFUSED: split open patch step 1 MUST set sslMode=TRUSTED_CLIENT_CERTIFICATE_REQUIRED FIRST",
            exit_code=EXIT_REFUSED,
        )
    if first.authorized_networks is not None:
        raise WorkerPathError(
            "REFUSED: split open patch step 1 MUST NOT open authorizedNetworks before sslMode is verified",
            exit_code=EXIT_REFUSED,
        )
    if first.connector_enforcement == OPEN_CONNECTOR_ENFORCEMENT:
        raise WorkerPathError(
            "REFUSED: split open patch step 1 MUST NOT set connectorEnforcement=NOT_REQUIRED before sslMode is verified",
            exit_code=EXIT_REFUSED,
        )
    if second.ssl_mode is not None and second.ssl_mode != TARGET_SSL_MODE:
        raise WorkerPathError(
            "REFUSED: split open patch step 2 MUST NOT downgrade sslMode",
            exit_code=EXIT_REFUSED,
        )
    if not second.authorized_networks:
        raise WorkerPathError(
            "REFUSED: split open patch step 2 MUST set validated Cloudflare authorizedNetworks LAST",
            exit_code=EXIT_REFUSED,
        )
    parse_and_validate_cf_ipv4_cidrs(second.authorized_networks)
    if second.connector_enforcement != OPEN_CONNECTOR_ENFORCEMENT:
        raise WorkerPathError(
            f"REFUSED: split open patch step 2 MUST set connectorEnforcement={OPEN_CONNECTOR_ENFORCEMENT}",
            exit_code=EXIT_REFUSED,
        )


def patch_step_to_gcloud_args(instance: str, step: PatchStep, *, async_mode: bool = True) -> list[str]:
    args = ["sql", "instances", "patch", instance]
    if step.ssl_mode is not None:
        args.append(f"--ssl-mode={step.ssl_mode}")
    if step.authorized_networks is not None:
        args.append(f"--authorized-networks={','.join(step.authorized_networks)}")
    if step.connector_enforcement is not None:
        args.append(f"--connector-enforcement={step.connector_enforcement}")
    if async_mode:
        args.extend(["--async", "--format=json"])
    else:
        args.append("--no-user-output-enabled")
    args.append("--quiet")
    return args


# ---------------------------------------------------------------------------
# Rule 4: Worker Role, Minimal Grants & max_connections Budget
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class ConnectionBudget:
    worker_role: str
    role_conn_limit: int
    hyperdrive_pool: int
    controller_conns: int
    m1c_reserve: int
    max_connections: int

    @property
    def total_required(self) -> int:
        return self.hyperdrive_pool + self.controller_conns + self.m1c_reserve

    @property
    def headroom(self) -> int:
        return self.max_connections - self.total_required

    @property
    def formula(self) -> str:
        return (
            f"hyperdrive_pool({self.hyperdrive_pool}) + "
            f"controller_conns({self.controller_conns}) + "
            f"m1c_reserve({self.m1c_reserve}) = {self.total_required} "
            f"< max_connections({self.max_connections}) "
            f"(headroom={self.headroom}, role={self.worker_role}, "
            f"role_limit={self.role_conn_limit})"
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "worker_role": self.worker_role,
            "role_conn_limit": self.role_conn_limit,
            "hyperdrive_pool": self.hyperdrive_pool,
            "controller_conns": self.controller_conns,
            "m1c_reserve": self.m1c_reserve,
            "total_required": self.total_required,
            "max_connections": self.max_connections,
            "headroom": self.headroom,
            "formula": self.formula,
        }


def validate_worker_role(role: str) -> dict[str, Any]:
    r = (role or "").strip()
    if not r:
        raise WorkerPathError("REFUSED: worker role is required", exit_code=EXIT_REFUSED)
    rl = r.lower()
    if (
        rl in FORBIDDEN_WORKER_ROLES
        or rl.startswith("pg_")
        or rl.startswith("cloudsql")
        or "@" in r
    ):
        raise WorkerPathError(
            f"REFUSED: role {r!r} is forbidden for Worker path "
            f"(must be a dedicated worker role in {sorted(ALLOWED_WORKER_ROLES)}; "
            "admin roles and sv_controller are strictly forbidden)",
            exit_code=EXIT_REFUSED,
        )
    if r not in ALLOWED_WORKER_ROLES:
        raise WorkerPathError(
            f"REFUSED: role {r!r} is not in dedicated worker role allowlist {sorted(ALLOWED_WORKER_ROLES)}",
            exit_code=EXIT_REFUSED,
        )
    return dict(ALLOWED_WORKER_ROLES[r])


def validate_grant_schemas(schemas: Sequence[str]) -> tuple[str, ...]:
    if not schemas:
        raise WorkerPathError("REFUSED: at least one domain schema is required", exit_code=EXIT_REFUSED)
    cleaned: list[str] = []
    for s in schemas:
        name = (s or "").strip()
        if name not in ALLOWED_DOMAIN_SCHEMAS or not _SAFE_IDENT_RE.fullmatch(name):
            raise WorkerPathError(
                f"REFUSED: schema {name!r} not in allowlisted domain schemas {ALLOWED_DOMAIN_SCHEMAS}",
                exit_code=EXIT_REFUSED,
            )
        if name not in cleaned:
            cleaned.append(name)
    return tuple(cleaned)


def validate_connection_budget(
    *,
    worker_role: str,
    hyperdrive_pool: int = DEFAULT_HYPERDRIVE_POOL,
    controller_conns: int = DEFAULT_CONTROLLER_CONNS,
    m1c_reserve: int = DEFAULT_M1C_RESERVE,
    max_connections: int = DEFAULT_MAX_CONNECTIONS,
    role_conn_limit: int | None = None,
) -> ConnectionBudget:
    role_spec = validate_worker_role(worker_role)
    eff_role_limit = int(role_spec["conn_limit"] if role_conn_limit is None else role_conn_limit)
    for label, val in (
        ("role_conn_limit", eff_role_limit),
        ("hyperdrive_pool", hyperdrive_pool),
        ("controller_conns", controller_conns),
        ("m1c_reserve", m1c_reserve),
        ("max_connections", max_connections),
    ):
        if isinstance(val, bool) or not isinstance(val, int) or val <= 0:
            raise WorkerPathError(
                f"REFUSED: connection budget parameter {label} must be a positive integer, got {val!r}",
                exit_code=EXIT_REFUSED,
            )
    if eff_role_limit > hyperdrive_pool:
        raise WorkerPathError(
            f"REFUSED: role {worker_role!r} CONNECTION LIMIT ({eff_role_limit}) exceeds "
            f"hyperdrive_pool budget ({hyperdrive_pool})",
            exit_code=EXIT_REFUSED,
        )
    total = hyperdrive_pool + controller_conns + m1c_reserve
    if total >= max_connections:
        raise WorkerPathError(
            f"REFUSED: connection budget over max_connections: "
            f"hyperdrive_pool({hyperdrive_pool}) + controller_conns({controller_conns}) + "
            f"m1c_reserve({m1c_reserve}) = {total} >= max_connections({max_connections})",
            exit_code=EXIT_REFUSED,
        )
    return ConnectionBudget(
        worker_role=worker_role,
        role_conn_limit=eff_role_limit,
        hyperdrive_pool=hyperdrive_pool,
        controller_conns=controller_conns,
        m1c_reserve=m1c_reserve,
        max_connections=max_connections,
    )


def validate_origin_connection_limit(worker_role: str, origin_connection_limit: int | None) -> int:
    """S1: Enforce Hyperdrive `origin_connection_limit` <= worker role CONNECTION LIMIT."""
    role_spec = validate_worker_role(worker_role)
    role_limit = int(role_spec["conn_limit"])
    eff = role_limit if origin_connection_limit is None else origin_connection_limit
    if isinstance(eff, bool) or not isinstance(eff, int) or eff < 1:
        raise WorkerPathError(
            f"REFUSED: origin_connection_limit must be a positive integer, got {eff!r}",
            exit_code=EXIT_REFUSED,
        )
    if eff > role_limit:
        raise WorkerPathError(
            f"REFUSED: Hyperdrive origin_connection_limit ({eff}) exceeds role {worker_role!r} CONNECTION LIMIT ({role_limit})",
            exit_code=EXIT_REFUSED,
        )
    return eff


def _q_ident(ident: str) -> str:
    if not _SAFE_IDENT_RE.fullmatch(ident):
        raise WorkerPathError(f"REFUSED: unsafe SQL identifier {ident!r}", exit_code=EXIT_REFUSED)
    return f'"{ident}"'


def apply_worker_role_login_and_grants(
    conn: Any,
    *,
    worker_role: str,
    worker_password: str,
    grant_schemas: Sequence[str] = DEFAULT_WORKER_GRANT_SCHEMAS,
    hyperdrive_pool: int = DEFAULT_HYPERDRIVE_POOL,
    controller_conns: int = DEFAULT_CONTROLLER_CONNS,
    m1c_reserve: int = DEFAULT_M1C_RESERVE,
    vault: SecretVault,
) -> dict[str, Any]:
    """Enable LOGIN on dedicated worker role with local SCRAM-SHA-256 verifier & minimal DML grants (Rule 4 + F3)."""
    role_spec = validate_worker_role(worker_role)
    schemas = validate_grant_schemas(grant_schemas)
    if not worker_password or len(worker_password) < 16:
        raise WorkerPathError(
            "REFUSED: worker role password must be at least 16 characters",
            exit_code=EXIT_REFUSED,
        )
    vault.add(worker_password)

    # F3: Compute SCRAM-SHA-256 verifier locally BEFORE touching PG (zero plaintext password in SQL/logs!).
    scram_verifier = compute_scram_sha256_verifier(
        worker_password,
        worker_role,
        pgconn=getattr(conn, "pgconn", None),
    )
    vault.add(scram_verifier)

    with conn.cursor() as cur:
        cur.execute("SELECT current_database(), current_user, current_setting('max_connections')::int")
        row = cur.fetchone()
        if not row:
            raise WorkerPathError("Failed to read database metadata and max_connections", exit_code=EXIT_ERROR)
        cur_db, cur_owner, pg_max_conns = str(row[0]), str(row[1]), int(row[2])

        budget = validate_connection_budget(
            worker_role=worker_role,
            hyperdrive_pool=hyperdrive_pool,
            controller_conns=controller_conns,
            m1c_reserve=m1c_reserve,
            max_connections=pg_max_conns,
            role_conn_limit=int(role_spec["conn_limit"]),
        )

        # Verify role exists and is non-privileged before altering.
        cur.execute(
            "SELECT rolname, rolsuper, rolcreatedb, rolcreaterole, rolinherit "
            "FROM pg_roles WHERE rolname = %s",
            (worker_role,),
        )
        rrow = cur.fetchone()
        if not rrow:
            raise WorkerPathError(
                f"REFUSED: worker role {worker_role!r} does not exist (apply scripts/cloudsql/roles.sql first)",
                exit_code=EXIT_REFUSED,
            )
        if any(bool(x) for x in rrow[1:5]):
            raise WorkerPathError(
                f"REFUSED: worker role {worker_role!r} has forbidden privilege flags "
                "(must be NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT)",
                exit_code=EXIT_REFUSED,
            )

        # Verify role is NOT a member of any forbidden/admin role or sv_controller.
        cur.execute(
            "SELECT r.rolname FROM pg_auth_members m "
            "JOIN pg_roles r ON r.oid = m.roleid "
            "JOIN pg_roles u ON u.oid = m.member "
            "WHERE u.rolname = %s",
            (worker_role,),
        )
        memberships = {str(m[0]) for m in (cur.fetchall() or [])}
        bad_memberships = sorted(
            m for m in memberships if m.lower() in FORBIDDEN_WORKER_ROLES or m.lower().startswith(("pg_", "cloudsql"))
        )
        if bad_memberships:
            raise WorkerPathError(
                f"REFUSED: worker role {worker_role!r} has forbidden role memberships {bad_memberships}",
                exit_code=EXIT_REFUSED,
            )

        # Verify role owns 0 schemas and 0 tables/views (grants_stage1.sql S-D invariant).
        cur.execute(
            "SELECT count(*) FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner WHERE r.rolname = %s",
            (worker_role,),
        )
        owned_schemas = int((cur.fetchone() or (0,))[0])
        cur.execute(
            "SELECT count(*) FROM pg_class c JOIN pg_roles r ON r.oid = c.relowner "
            "WHERE r.rolname = %s AND c.relkind IN ('r', 'p', 'v', 'm')",
            (worker_role,),
        )
        owned_tables = int((cur.fetchone() or (0,))[0])
        if owned_schemas > 0 or owned_tables > 0:
            raise WorkerPathError(
                f"REFUSED: worker role {worker_role!r} owns objects "
                f"(schemas={owned_schemas}, tables={owned_tables}); must own 0",
                exit_code=EXIT_REFUSED,
            )

        q_role = _q_ident(worker_role)
        q_db = _q_ident(cur_db)
        q_owner = _q_ident(cur_owner)

        # F3: Standard ALTER ROLE with locally computed SCRAM-SHA-256 verifier (works on real psycopg 3 + PG16!).
        alter_stmt = build_alter_role_login_sql(worker_role, int(role_spec["conn_limit"]), scram_verifier)
        cur.execute(alter_stmt)

        cur.execute(f"REVOKE ALL ON DATABASE {q_db} FROM PUBLIC")
        cur.execute(f"REVOKE ALL ON DATABASE {q_db} FROM {q_role}")
        cur.execute(f"GRANT CONNECT ON DATABASE {q_db} TO {q_role}")
        cur.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")

        for sc in schemas:
            q_sc = _q_ident(sc)
            cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (sc,))
            if cur.fetchone() is None:
                raise WorkerPathError(
                    f"REFUSED: target grant schema {sc!r} does not exist in database",
                    exit_code=EXIT_REFUSED,
                )
            cur.execute(f"REVOKE ALL ON SCHEMA {q_sc} FROM PUBLIC")
            cur.execute(f"REVOKE ALL ON SCHEMA {q_sc} FROM {q_role}")
            cur.execute(f"GRANT USAGE ON SCHEMA {q_sc} TO {q_role}")
            cur.execute(f"REVOKE ALL ON ALL TABLES IN SCHEMA {q_sc} FROM {q_role}")
            cur.execute(f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {q_sc} TO {q_role}")
            cur.execute(f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA {q_sc} FROM {q_role}")
            cur.execute(f"GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA {q_sc} TO {q_role}")
            cur.execute(
                f"ALTER DEFAULT PRIVILEGES FOR ROLE {q_owner} IN SCHEMA {q_sc} "
                f"REVOKE ALL ON TABLES FROM {q_role}"
            )
            cur.execute(
                f"ALTER DEFAULT PRIVILEGES FOR ROLE {q_owner} IN SCHEMA {q_sc} "
                f"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO {q_role}"
            )
            cur.execute(
                f"ALTER DEFAULT PRIVILEGES FOR ROLE {q_owner} IN SCHEMA {q_sc} "
                f"GRANT USAGE, SELECT ON SEQUENCES TO {q_role}"
            )

        cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = 'sv_compat'")
        if cur.fetchone() is not None:
            cur.execute(f"REVOKE ALL ON SCHEMA sv_compat FROM {q_role}")
            cur.execute(f"GRANT USAGE ON SCHEMA sv_compat TO {q_role}")
            cur.execute(f"GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA sv_compat TO {q_role}")

        for other_sc in ALLOWED_DOMAIN_SCHEMAS:
            if other_sc in schemas:
                continue
            cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (other_sc,))
            if cur.fetchone() is not None:
                q_other = _q_ident(other_sc)
                cur.execute(f"REVOKE ALL ON ALL TABLES IN SCHEMA {q_other} FROM {q_role}")
                cur.execute(f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA {q_other} FROM {q_role}")
                cur.execute(f"REVOKE ALL ON SCHEMA {q_other} FROM {q_role}")

        cur.execute(
            "SELECT rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolconnlimit "
            "FROM pg_roles WHERE rolname = %s",
            (worker_role,),
        )
        rb = cur.fetchone()
        if not rb or not bool(rb[0]) or bool(rb[1]) or bool(rb[2]) or bool(rb[3]) or int(rb[4]) != int(role_spec["conn_limit"]):
            raise WorkerPathError(
                f"READBACK_FAIL: worker role {worker_role!r} readback mismatch after ALTER ROLE",
                exit_code=EXIT_ERROR,
            )

    conn.commit()
    return {
        "worker_role": worker_role,
        "rolcanlogin": True,
        "password_method": "local_scram_sha_256",
        "role_conn_limit": int(role_spec["conn_limit"]),
        "grant_schemas": list(schemas),
        "budget": budget.to_dict(),
    }


def disable_worker_role_login(conn: Any, *, worker_role: str) -> dict[str, Any]:
    """S5: Optional `ALTER ROLE <worker_role> NOLOGIN` during `close --disable-worker-login`."""
    validate_worker_role(worker_role)
    q_role = _q_ident(worker_role)
    with conn.cursor() as cur:
        cur.execute(f"ALTER ROLE {q_role} NOLOGIN")
        cur.execute("SELECT rolcanlogin FROM pg_roles WHERE rolname = %s", (worker_role,))
        rb = cur.fetchone()
        if not rb or bool(rb[0]):
            raise WorkerPathError(
                f"CLOSE_VERIFY_FAIL: worker role {worker_role!r} still has rolcanlogin=True",
                exit_code=EXIT_CLOSE_FAILED,
            )
    conn.commit()
    return {"worker_role": worker_role, "rolcanlogin": False}


# ---------------------------------------------------------------------------
# Rule 8 + S2/S3: Cert Expiry Evaluation & 30-Day Pre-Expiry Alerting (0 New D1 Tables)
# ---------------------------------------------------------------------------
def parse_iso_utc(raw: str) -> dt.datetime:
    text = (raw or "").strip()
    if not text:
        raise WorkerPathError("REFUSED: empty certificate expiry timestamp", exit_code=EXIT_REFUSED)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = dt.datetime.fromisoformat(text)
    except ValueError:
        raise WorkerPathError(
            "REFUSED: unparseable certificate expiry timestamp (expected ISO-8601)",
            exit_code=EXIT_REFUSED,
        ) from None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def evaluate_cert_expiry(
    cert_expires_at: str,
    *,
    now: dt.datetime | None = None,
    warn_days: int = DEFAULT_EXPIRY_WARN_DAYS,
) -> dict[str, Any]:
    if isinstance(warn_days, bool) or not isinstance(warn_days, int) or warn_days < 1:
        raise WorkerPathError("REFUSED: warn_days must be a positive integer", exit_code=EXIT_REFUSED)
    exp_dt = parse_iso_utc(cert_expires_at)
    cur_dt = now if now is not None else dt.datetime.now(dt.timezone.utc)
    if cur_dt.tzinfo is None:
        cur_dt = cur_dt.replace(tzinfo=dt.timezone.utc)
    cur_dt = cur_dt.astimezone(dt.timezone.utc)

    delta_sec = (exp_dt - cur_dt).total_seconds()
    days_remaining = round(delta_sec / 86400.0, 2)
    if delta_sec <= 0:
        status = "expired"
        alert_required = True
    elif delta_sec <= warn_days * 86400:
        status = "warning"
        alert_required = True
    else:
        status = "ok"
        alert_required = False

    return {
        "cert_expires_at": _utc_now_iso(exp_dt),
        "checked_at": _utc_now_iso(cur_dt),
        "days_remaining": days_remaining,
        "warn_days": warn_days,
        "status": status,
        "alert_required": alert_required,
        "alert_consumer": CERT_EXPIRY_ALERT_CONSUMER,
    }


def dispatch_cert_expiry_alert(
    expiry_eval: Mapping[str, Any],
    *,
    instance: str = FORMAL_INSTANCE,
    cert_common_name: str = "",
    discord_webhook_url: str | None = None,
    kv_client: CloudflareApiClient | None = None,
    kv_namespace_id: str | None = None,
    http_post: Callable[[str, dict[str, str], bytes, float], tuple[int, str]] | None = None,
    vault: SecretVault | None = None,
    best_effort: bool = False,
) -> dict[str, Any]:
    """Dispatch 30-day cert pre-expiry alert via existing Discord webhook & optional KV (0 D1 tables)."""
    v = vault if vault is not None else SecretVault()
    result: dict[str, Any] = {
        "alert_required": bool(expiry_eval.get("alert_required")),
        "status": str(expiry_eval.get("status", "unknown")),
        "days_remaining": expiry_eval.get("days_remaining"),
        "cert_expires_at": expiry_eval.get("cert_expires_at"),
        "discord_sent": False,
        "kv_updated": False,
        "new_d1_tables_created": 0,
        "alert_consumer": CERT_EXPIRY_ALERT_CONSUMER,
        "warnings": [],
    }

    if kv_client is not None and kv_namespace_id:
        kv_payload = redact_receipt(
            {
                "schema_version": 1,
                "instance": instance,
                "cert_common_name": cert_common_name,
                "cert_expires_at": expiry_eval.get("cert_expires_at"),
                "checked_at": expiry_eval.get("checked_at"),
                "days_remaining": expiry_eval.get("days_remaining"),
                "warn_days": expiry_eval.get("warn_days"),
                "status": expiry_eval.get("status"),
                "alert_required": bool(expiry_eval.get("alert_required")),
            },
            secrets=v.values(),
        )
        try:
            kv_client.put_kv_value(kv_namespace_id, CERT_EXPIRY_KV_KEY, json.dumps(kv_payload, sort_keys=True))
            result["kv_updated"] = True
            result["kv_key"] = CERT_EXPIRY_KV_KEY
        except Exception as exc:
            if not best_effort:
                raise
            result["warnings"].append(f"kv_update_failed:{_format_diag_error(exc, v)}")

    if not result["alert_required"]:
        return result

    msg = sanitize_output_text(
        f"[cloudsql-worker-path] Client cert expiry alert ({result['status']}): "
        f"instance={instance} cert={cert_common_name or 'active'} "
        f"expires_at={result['cert_expires_at']} days_remaining={result['days_remaining']} "
        f"(threshold={expiry_eval.get('warn_days', DEFAULT_EXPIRY_WARN_DAYS)}d). "
        f"Run scripts/cloudsql/worker_path.py rotate.",
        secrets=v.values(),
    )
    result["alert_message"] = msg

    if discord_webhook_url:
        hook = discord_webhook_url.strip()
        v.add(hook)
        if not hook.startswith("https://"):
            if best_effort:
                result["warnings"].append("discord_webhook_insecure_scheme")
                return result
            raise WorkerPathError(
                "REFUSED: Discord operator webhook URL must use https://",
                exit_code=EXIT_REFUSED,
            )
        body = json.dumps({"content": msg[:1900]}).encode("utf-8")
        headers = {"Content-Type": "application/json", "User-Agent": "stockvision-worker-path/2"}
        if http_post is None:
            def _default_post(u: str, hdrs: dict[str, str], b: bytes, t: float) -> tuple[int, str]:
                req = urllib.request.Request(u, data=b, method="POST", headers=hdrs)
                with urllib.request.urlopen(req, timeout=t) as resp:
                    return int(getattr(resp, "status", 200)), resp.read().decode("utf-8", errors="replace")
            poster = _default_post
        else:
            poster = http_post
        try:
            code, _ = poster(hook, headers, body, 10.0)
            if code < 200 or code >= 300:
                raise WorkerPathError(
                    f"Discord operator alert delivery failed (HTTP {code})",
                    exit_code=EXIT_ERROR,
                    error_class=f"discord_http_{code}",
                )
            result["discord_sent"] = True
        except Exception as exc:
            if not best_effort:
                if isinstance(exc, WorkerPathError):
                    raise
                raise WorkerPathError(
                    f"Discord operator alert delivery failed ({type(exc).__name__})",
                    exit_code=EXIT_ERROR,
                    error_class=type(exc).__name__,
                ) from None
            result["warnings"].append(f"discord_alert_failed:{_format_diag_error(exc, v)}")
    return result


# ---------------------------------------------------------------------------
# Cloudflare REST API Client (Rule 5, Rule 7, F1, F6, S1)
# ---------------------------------------------------------------------------
class CloudflareApiClient:
    """Minimal Cloudflare v4 REST API client using HTTPS headers + JSON request body only."""

    def __init__(
        self,
        *,
        account_id: str,
        api_token: str,
        api_base: str = DEFAULT_CF_API_BASE,
        timeout_sec: float = 30.0,
        http_request: Callable[[str, str, dict[str, str], bytes | None, float], tuple[int, str]] | None = None,
        vault: SecretVault | None = None,
    ) -> None:
        if not account_id or not account_id.strip():
            raise WorkerPathError("REFUSED: Cloudflare account ID is required", exit_code=EXIT_REFUSED)
        if not api_token or not api_token.strip():
            raise WorkerPathError("REFUSED: Cloudflare API token is required", exit_code=EXIT_REFUSED)
        if not api_base.startswith("https://"):
            raise WorkerPathError("REFUSED: Cloudflare API base URL must use https://", exit_code=EXIT_REFUSED)
        self._account_id = account_id.strip()
        self._api_token = api_token.strip()
        self._api_base = api_base.rstrip("/")
        self._timeout_sec = timeout_sec
        self._http_request = http_request
        self._vault = vault if vault is not None else SecretVault()
        self._vault.add(self._account_id)
        self._vault.add(self._api_token)

    def __repr__(self) -> str:
        return "CloudflareApiClient(configured=True)"

    def _call(
        self,
        method: str,
        path: str,
        *,
        json_body: Mapping[str, Any] | None = None,
        raw_body: bytes | None = None,
        content_type: str = "application/json",
    ) -> dict[str, Any]:
        url = f"{self._api_base}{path}"
        headers = {
            "Authorization": f"Bearer {self._api_token}",
            "User-Agent": "stockvision-worker-path/2",
        }
        payload_bytes: bytes | None = raw_body
        if json_body is not None:
            payload_bytes = json.dumps(json_body).encode("utf-8")
            headers["Content-Type"] = content_type
        elif raw_body is not None:
            headers["Content-Type"] = content_type

        if self._http_request is None:
            def _default_req(
                m: str, u: str, hdrs: dict[str, str], data: bytes | None, t: float
            ) -> tuple[int, str]:
                req = urllib.request.Request(u, data=data, method=m, headers=hdrs)
                try:
                    with urllib.request.urlopen(req, timeout=t) as resp:
                        return int(getattr(resp, "status", 200)), resp.read().decode("utf-8", errors="replace")
                except urllib.error.HTTPError as err:
                    err_body = err.read().decode("utf-8", errors="replace") if err.fp else ""
                    return int(err.code), err_body
            requester = _default_req
        else:
            requester = self._http_request

        try:
            status, resp_text = requester(method, url, headers, payload_bytes, self._timeout_sec)
        except Exception as exc:
            raise CloudflareApiError(
                sanitize_output_text(f"Cloudflare API {method} transport failed ({type(exc).__name__})", self._vault.values()),
                http_status=0,
            ) from None

        data: dict[str, Any] = {}
        if resp_text and resp_text.strip():
            try:
                parsed = json.loads(resp_text)
                if isinstance(parsed, dict):
                    data = parsed
            except Exception:
                data = {}

        raw_errors = data.get("errors") if isinstance(data.get("errors"), list) else []
        error_codes = [
            int(e["code"])
            for e in raw_errors
            if isinstance(e, Mapping) and isinstance(e.get("code"), int)
        ]
        raw_msgs = [
            sanitize_output_text(str(e.get("message") or ""), self._vault.values())
            for e in raw_errors
            if isinstance(e, Mapping) and e.get("message")
        ]
        success = data.get("success")
        if status < 200 or status >= 300 or success is False:
            raise CloudflareApiError(
                sanitize_output_text(
                    f"Cloudflare API {method} failed http={status} codes={error_codes}",
                    self._vault.values(),
                ),
                http_status=status,
                error_codes=error_codes,
                raw_error_messages=raw_msgs,
            )
        return data

    def upload_mtls_certificate(
        self,
        *,
        name: str,
        certificate_pem: str,
        private_key_pem: str | None = None,
        ca: bool = False,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "name": name,
            "certificates": certificate_pem,
            "ca": bool(ca),
        }
        if private_key_pem is not None:
            self._vault.add(private_key_pem)
            body["private_key"] = private_key_pem
        resp = self._call("POST", f"/accounts/{self._account_id}/mtls_certificates", json_body=body)
        result = resp.get("result")
        if not isinstance(result, dict) or not result.get("id"):
            raise CloudflareApiError("Cloudflare mTLS upload missing result.id", http_status=200)
        return result

    def get_mtls_certificate(self, cert_id: str) -> dict[str, Any]:
        """F6 preflight: Verify an uploaded Cloudflare mTLS / CA cert exists and is readable."""
        resp = self._call("GET", f"/accounts/{self._account_id}/mtls_certificates/{cert_id}")
        result = resp.get("result")
        if not isinstance(result, dict) or not result.get("id"):
            raise CloudflareApiError("Cloudflare mTLS get missing result.id", http_status=200)
        return result

    def delete_mtls_certificate(self, cert_id: str) -> dict[str, Any]:
        return self._call("DELETE", f"/accounts/{self._account_id}/mtls_certificates/{cert_id}")

    def create_hyperdrive_config(
        self,
        *,
        name: str,
        host: str,
        port: int,
        database: str,
        user: str,
        password: str,
        ca_certificate_id: str,
        mtls_certificate_id: str | None = None,
        sslmode: str = "verify-ca",
        caching_disabled: bool = True,
        origin_connection_limit: int | None = None,
    ) -> dict[str, Any]:
        """Create Hyperdrive config via REST API JSON body (Rule 5 + S1 origin_connection_limit)."""
        self._vault.add(password)
        self._vault.add(host)
        mtls_block: dict[str, Any] = {
            "ca_certificate_id": ca_certificate_id,
            "sslmode": sslmode,
        }
        if mtls_certificate_id:
            mtls_block["mtls_certificate_id"] = mtls_certificate_id
        body: dict[str, Any] = {
            "name": name,
            "origin": {
                "scheme": "postgres",
                "host": host,
                "port": int(port),
                "database": database,
                "user": user,
                "password": password,
            },
            "caching": {"disabled": bool(caching_disabled)},
            "mtls": mtls_block,
        }
        if origin_connection_limit is not None:
            body["origin_connection_limit"] = int(origin_connection_limit)
        resp = self._call("POST", f"/accounts/{self._account_id}/hyperdrive/configs", json_body=body)
        result = resp.get("result")
        if not isinstance(result, dict) or not result.get("id"):
            raise CloudflareApiError("Cloudflare Hyperdrive create missing result.id", http_status=200)
        return result

    def get_hyperdrive_config(self, config_id: str) -> dict[str, Any]:
        resp = self._call("GET", f"/accounts/{self._account_id}/hyperdrive/configs/{config_id}")
        result = resp.get("result")
        if not isinstance(result, dict):
            raise CloudflareApiError("Cloudflare Hyperdrive get missing result object", http_status=200)
        return result

    def list_hyperdrive_configs(self) -> list[dict[str, Any]]:
        resp = self._call("GET", f"/accounts/{self._account_id}/hyperdrive/configs")
        items = resp.get("result")
        if not isinstance(items, list):
            return []
        return [dict(item) for item in items if isinstance(item, Mapping)]

    def patch_hyperdrive_mtls(
        self,
        config_id: str,
        *,
        ca_certificate_id: str,
        mtls_certificate_id: str,
        sslmode: str = "verify-ca",
        caching_disabled: bool = True,
        origin_connection_limit: int | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "caching": {"disabled": bool(caching_disabled)},
            "mtls": {
                "ca_certificate_id": ca_certificate_id,
                "mtls_certificate_id": mtls_certificate_id,
                "sslmode": sslmode,
            },
        }
        if origin_connection_limit is not None:
            body["origin_connection_limit"] = int(origin_connection_limit)
        resp = self._call(
            "PATCH",
            f"/accounts/{self._account_id}/hyperdrive/configs/{config_id}",
            json_body=body,
        )
        result = resp.get("result")
        if not isinstance(result, dict):
            raise CloudflareApiError("Cloudflare Hyperdrive patch missing result object", http_status=200)
        return result

    def delete_hyperdrive_config(self, config_id: str) -> dict[str, Any]:
        return self._call("DELETE", f"/accounts/{self._account_id}/hyperdrive/configs/{config_id}")

    def list_workers_scripts(self) -> list[str]:
        resp = self._call("GET", f"/accounts/{self._account_id}/workers/scripts")
        items = resp.get("result")
        if not isinstance(items, list):
            return []
        names: list[str] = []
        for entry in items:
            if isinstance(entry, Mapping) and isinstance(entry.get("id"), str):
                names.append(entry["id"])
            elif isinstance(entry, str):
                names.append(entry)
        return names

    def delete_worker_script(self, script_name: str) -> dict[str, Any]:
        return self._call("DELETE", f"/accounts/{self._account_id}/workers/scripts/{script_name}")

    def put_kv_value(self, namespace_id: str, key: str, value: str) -> dict[str, Any]:
        q_key = urllib.parse.quote(key, safe="")
        return self._call(
            "PUT",
            f"/accounts/{self._account_id}/storage/kv/namespaces/{namespace_id}/values/{q_key}",
            raw_body=value.encode("utf-8"),
            content_type="text/plain; charset=utf-8",
        )


# ---------------------------------------------------------------------------
# Rule 7: Cloudflare Error 1476 Bounded Retry & Resumable Cleanup
# ---------------------------------------------------------------------------
def delete_cf_cert_with_1476_retry(
    cf_client: CloudflareApiClient,
    cert_id: str,
    *,
    max_retries: int = 3,
    backoff_sec: float = 2.0,
    sleep_fn: Callable[[float], None] = time.sleep,
    now_fn: Callable[[], dt.datetime] | None = None,
) -> dict[str, Any]:
    attempts = 0
    total_tries = max(1, int(max_retries) + 1)
    now_iso = _utc_now_iso(now_fn() if now_fn else None)
    for idx in range(total_tries):
        attempts += 1
        try:
            cf_client.delete_mtls_certificate(cert_id)
            return {
                "cert_id": cert_id,
                "deleted": True,
                "pending": False,
                "attempts": attempts,
                "completed_at": _utc_now_iso(now_fn() if now_fn else None),
            }
        except CloudflareApiError as exc:
            if exc.http_status == 404:
                return {
                    "cert_id": cert_id,
                    "deleted": True,
                    "already_absent": True,
                    "pending": False,
                    "attempts": attempts,
                    "completed_at": _utc_now_iso(now_fn() if now_fn else None),
                }
            if exc.has_code(CF_CERT_IN_USE_ERROR_CODE):
                if idx + 1 < total_tries:
                    delay = min(backoff_sec * (2 ** idx), 60.0)
                    if delay > 0:
                        sleep_fn(delay)
                    continue
                return {
                    "cert_id": cert_id,
                    "deleted": False,
                    "pending": True,
                    "reason": "cf_error_1476",
                    "error_code": CF_CERT_IN_USE_ERROR_CODE,
                    "attempts": attempts,
                    "last_attempt_at": _utc_now_iso(now_fn() if now_fn else None),
                    "first_seen_at": now_iso,
                }
            raise
    return {
        "cert_id": cert_id,
        "deleted": False,
        "pending": True,
        "reason": "cf_error_1476",
        "error_code": CF_CERT_IN_USE_ERROR_CODE,
        "attempts": attempts,
        "last_attempt_at": _utc_now_iso(now_fn() if now_fn else None),
        "first_seen_at": now_iso,
    }


# ---------------------------------------------------------------------------
# Runtime Environment / Subprocess Adapters (100% Injectable for Offline Tests)
# ---------------------------------------------------------------------------
@dataclass
class WorkerPathRuntime:
    """Dependency-injection container so tests run 100% offline with zero cloud calls."""

    gcloud_runner: Callable[[list[str], str, float], str] | None = None
    wrangler_runner: Callable[[list[str], str | None, Path | None, float], tuple[int, str, str]] | None = None
    http_get: Callable[[str, float], tuple[int, str]] | None = None
    http_post: Callable[[str, dict[str, str], bytes, float], tuple[int, str]] | None = None
    cf_http_request: Callable[[str, str, dict[str, str], bytes | None, float], tuple[int, str]] | None = None
    controller_connector_probe: Callable[[], Any] | None = None
    m1c_connector_probe: Callable[[], Any] | None = None
    probe_worker_http_check: Callable[[str, str, float], tuple[int, str]] | None = None
    formal_resolver: Callable[[str, str, int | None], dict[str, Any]] | None = None
    pg_connect_fn: Callable[..., Any] | None = None
    controller_pg_connect_fn: Callable[..., Any] | None = None
    wrangler_bin: Path | None = None
    probe_dir: Path = DEFAULT_PROBE_DIR
    require_probe_node_modules: bool = True
    sleep_fn: Callable[[float], None] = time.sleep
    now_fn: Callable[[], dt.datetime] = field(default_factory=lambda: (lambda: dt.datetime.now(dt.timezone.utc)))
    gcloud_timeout_sec: float = float(fpc.FORMAL_GCLOUD_TIMEOUT_SEC)
    operation_wait_timeout_sec: int = DEFAULT_OPERATION_WAIT_TIMEOUT_SEC
    wrangler_timeout_sec: float = 120.0
    probe_retry_timeout_sec: float = DEFAULT_PROBE_RETRY_TIMEOUT_SEC
    probe_retry_interval_sec: float = DEFAULT_PROBE_RETRY_INTERVAL_SEC
    install_signal_handlers: bool = True

    def run_gcloud(
        self,
        args: list[str],
        label: str,
        *,
        vault: SecretVault,
        timeout_sec: float | None = None,
    ) -> str:
        eff_timeout = float(timeout_sec if timeout_sec is not None else self.gcloud_timeout_sec)
        if self.gcloud_runner is not None:
            try:
                return self.gcloud_runner(list(args), label, eff_timeout)
            except WorkerPathError:
                raise
            except Exception as exc:
                raise WorkerPathError(
                    sanitize_output_text(f"gcloud {label} failed ({type(exc).__name__})", vault.values()),
                    exit_code=EXIT_ERROR,
                    error_class=type(exc).__name__,
                ) from None
        try:
            env = os.environ.copy()
            env["CLOUDSDK_CORE_DISABLE_FILE_LOGGING"] = "true"
            proc = subprocess.run(
                ["gcloud", *args, "--verbosity=error"],
                capture_output=True,
                text=True,
                env=env,
                timeout=eff_timeout,
                check=False,
            )
        except subprocess.TimeoutExpired:
            raise WorkerPathError(
                f"gcloud {label} timed out",
                exit_code=EXIT_ERROR,
                error_class="gcloud_timeout",
            ) from None
        except OSError as exc:
            raise WorkerPathError(
                f"gcloud {label} failed to launch ({type(exc).__name__})",
                exit_code=EXIT_ERROR,
                error_class=type(exc).__name__,
            ) from None
        if proc.returncode != 0:
            safe_err = sanitize_output_text((proc.stderr or "").strip(), vault.values())
            err_cls = "operation_in_progress" if _OP_IN_PROGRESS_RE.search(safe_err) else f"gcloud_rc_{proc.returncode}"
            raise WorkerPathError(
                f"gcloud {label} failed rc={proc.returncode} (error_class={err_cls})",
                exit_code=EXIT_ERROR,
                error_class=err_cls,
            )
        return proc.stdout or ""

    def run_wrangler(
        self,
        args: list[str],
        *,
        stdin_text: str | None = None,
        cwd: Path | None = None,
        vault: SecretVault,
    ) -> tuple[int, str, str]:
        if self.wrangler_runner is not None:
            return self.wrangler_runner(list(args), stdin_text, cwd, self.wrangler_timeout_sec)
        wbin = self.wrangler_bin or resolve_wrangler_bin()
        try:
            proc = subprocess.run(
                [str(wbin), *args],
                input=stdin_text,
                capture_output=True,
                text=True,
                cwd=str(cwd) if cwd else None,
                timeout=self.wrangler_timeout_sec,
                check=False,
            )
        except subprocess.TimeoutExpired:
            raise WorkerPathError("wrangler command timed out", exit_code=EXIT_ERROR, error_class="wrangler_timeout") from None
        except OSError as exc:
            raise WorkerPathError(
                f"wrangler failed to launch ({type(exc).__name__})",
                exit_code=EXIT_ERROR,
                error_class=type(exc).__name__,
            ) from None
        return (
            proc.returncode,
            sanitize_output_text(proc.stdout or "", vault.values()),
            sanitize_output_text(proc.stderr or "", vault.values()),
        )


# ---------------------------------------------------------------------------
# Cloud SQL Instance Describe, Operations Wait (F5) & Secret Helpers
# ---------------------------------------------------------------------------
def describe_instance(
    rt: WorkerPathRuntime,
    instance: str,
    vault: SecretVault,
    *,
    retries: int = 1,
) -> dict[str, Any]:
    """Read full Cloud SQL instance metadata JSON (optional retries for F9 close readback)."""
    last_exc: Exception | None = None
    attempts = max(1, int(retries))
    for idx in range(attempts):
        try:
            raw = rt.run_gcloud(
                ["sql", "instances", "describe", instance, "--format=json"],
                "sql instances describe",
                vault=vault,
            )
            doc = json.loads(raw)
            if not isinstance(doc, dict) or not isinstance(doc.get("settings"), dict):
                raise WorkerPathError("Cloud SQL instances describe missing `settings` object", exit_code=EXIT_ERROR)
            if isinstance(doc.get("project"), str):
                vault.add(doc["project"])
            if isinstance(doc.get("connectionName"), str):
                vault.add(doc["connectionName"])
            for ip_entry in doc.get("ipAddresses") or []:
                if isinstance(ip_entry, Mapping) and isinstance(ip_entry.get("ipAddress"), str):
                    vault.add(ip_entry["ipAddress"])
            return doc
        except Exception as exc:
            last_exc = exc
            if idx + 1 < attempts:
                rt.sleep_fn(min(2.0 * (idx + 1), 10.0))
                continue
    if isinstance(last_exc, WorkerPathError):
        raise last_exc
    raise WorkerPathError(
        f"Failed to read Cloud SQL instance metadata ({_format_diag_error(last_exc or RuntimeError('unknown'), vault)})",
        exit_code=EXIT_ERROR,
    ) from None


def list_pending_sql_operations(rt: WorkerPathRuntime, instance: str, vault: SecretVault) -> list[dict[str, Any]]:
    """F5: List any PENDING / RUNNING Cloud SQL operations on the formal instance."""
    raw = rt.run_gcloud(
        ["sql", "operations", "list", f"--instance={instance}", "--filter=status!=DONE", "--format=json"],
        "sql operations list",
        vault=vault,
    )
    if not raw.strip():
        return []
    try:
        parsed = json.loads(raw)
    except Exception:
        raise WorkerPathError("Failed to parse Cloud SQL operations list JSON", exit_code=EXIT_ERROR) from None
    if not isinstance(parsed, list):
        return []
    return [
        dict(op)
        for op in parsed
        if isinstance(op, Mapping) and str(op.get("status") or "").upper() in ("PENDING", "RUNNING")
    ]


def wait_for_sql_operation(
    rt: WorkerPathRuntime,
    op_name: str,
    vault: SecretVault,
    *,
    timeout_sec: int | None = None,
) -> None:
    """F5: Wait for a Cloud SQL operation via `gcloud sql operations wait` (default >= 900s)."""
    eff_timeout = max(60, int(timeout_sec if timeout_sec is not None else rt.operation_wait_timeout_sec))
    raw = rt.run_gcloud(
        ["sql", "operations", "wait", op_name, f"--timeout={eff_timeout}", "--format=json"],
        "sql operations wait",
        vault=vault,
        timeout_sec=float(eff_timeout + 30),
    )
    if raw.strip():
        try:
            doc = json.loads(raw)
            if isinstance(doc, Mapping) and doc.get("error"):
                raise WorkerPathError(
                    "Cloud SQL operation finished with error",
                    exit_code=EXIT_ERROR,
                    error_class="sql_operation_error",
                )
        except WorkerPathError:
            raise
        except Exception:
            pass


def wait_for_no_pending_operations(
    rt: WorkerPathRuntime,
    instance: str,
    vault: SecretVault,
    *,
    max_rounds: int = 6,
    poll_sec: float = 3.0,
) -> int:
    """F5: Wait until 0 PENDING/RUNNING Cloud SQL operations remain before patching or final readback."""
    waited_ops = 0
    for round_idx in range(max(1, max_rounds)):
        pending = list_pending_sql_operations(rt, instance, vault)
        if not pending:
            return waited_ops
        for op in pending:
            op_name = str(op.get("name") or "").strip()
            if op_name:
                wait_for_sql_operation(rt, op_name, vault)
                waited_ops += 1
        if round_idx + 1 < max_rounds:
            rt.sleep_fn(poll_sec)
    still = list_pending_sql_operations(rt, instance, vault)
    if still:
        raise WorkerPathError(
            f"Timed out waiting for {len(still)} pending Cloud SQL operation(s) to reach DONE",
            exit_code=EXIT_ERROR,
            error_class="pending_operations_timeout",
        )
    return waited_ops


def run_sql_patch_async_and_wait(
    rt: WorkerPathRuntime,
    *,
    instance: str,
    patch_args: list[str],
    label: str,
    vault: SecretVault,
) -> str | None:
    """F5: Submit `gcloud sql instances patch --async --format=json` then wait via `operations wait` (>=15m)."""
    raw = rt.run_gcloud(patch_args, label, vault=vault)
    op_name: str | None = None
    if raw.strip():
        try:
            doc = json.loads(raw)
            if isinstance(doc, Mapping):
                op_name = str(doc.get("name") or "").strip() or None
                status = str(doc.get("status") or "").upper()
                if doc.get("error"):
                    raise WorkerPathError(
                        f"Cloud SQL patch {label} returned operation error",
                        exit_code=EXIT_ERROR,
                        error_class="sql_patch_error",
                    )
                if status == "DONE":
                    return op_name
        except WorkerPathError:
            raise
        except Exception:
            op_name = None
    if op_name:
        wait_for_sql_operation(rt, op_name, vault)
    else:
        wait_for_no_pending_operations(rt, instance, vault)
    return op_name


def extract_public_ip(instance_doc: Mapping[str, Any], vault: SecretVault) -> str:
    for entry in instance_doc.get("ipAddresses") or []:
        if isinstance(entry, Mapping) and str(entry.get("type") or "").upper() == "PRIMARY":
            addr = str(entry.get("ipAddress") or "").strip()
            if addr:
                vault.add(addr)
                return addr
    raise WorkerPathError("Cloud SQL instance has no PRIMARY public IP address", exit_code=EXIT_ERROR)


def extract_server_ca(instance_doc: Mapping[str, Any]) -> tuple[str, str]:
    ca = instance_doc.get("serverCaCert")
    if not isinstance(ca, Mapping) or not isinstance(ca.get("cert"), str) or not ca["cert"].strip():
        raise WorkerPathError("Cloud SQL instance describe missing serverCaCert.cert", exit_code=EXIT_ERROR)
    exp = str(ca.get("expirationTime") or "").strip()
    return ca["cert"], exp


def assert_allowlisted_instance(instance: str | None) -> str:
    inst = (instance or FORMAL_INSTANCE).strip()
    if inst != FORMAL_INSTANCE:
        raise WorkerPathError(
            f"REFUSED: instance must be exactly {FORMAL_INSTANCE!r}, got {inst!r}",
            exit_code=EXIT_REFUSED,
        )
    return inst


def assert_wei_go_text(go_text: str | None, command: str) -> str:
    """F6: `open` and `connect` require explicit `--go "<Wei's exact approval>"`."""
    cleaned = (go_text or "").strip()
    if len(cleaned) < 4:
        raise WorkerPathError(
            f"REFUSED: `{command}` requires --go \"<Wei's exact approval text>\" (0 cloud calls made)",
            exit_code=EXIT_REFUSED,
            error_class="missing_wei_go",
        )
    return cleaned


def read_secret_from_gcp(rt: WorkerPathRuntime, secret_name: str, vault: SecretVault) -> str:
    val = rt.run_gcloud(
        ["secrets", "versions", "access", "latest", f"--secret={secret_name}"],
        "secrets versions access",
        vault=vault,
    ).rstrip("\r\n")
    if not val:
        raise WorkerPathError(f"REFUSED: empty secret value from {secret_name!r}", exit_code=EXIT_ERROR)
    vault.add(val)
    return val


def issue_client_cert(
    rt: WorkerPathRuntime,
    *,
    instance: str,
    common_name: str,
    vault: SecretVault,
) -> dict[str, str]:
    """Issue Cloud SQL client cert with private key written to 0600 temp file and deleted in finally (Rule 5)."""
    if not _SAFE_COMMON_NAME_RE.fullmatch(common_name):
        raise WorkerPathError(f"REFUSED: invalid cert common name {common_name!r}", exit_code=EXIT_REFUSED)
    with secure_temp_dir("sv-cert-key-") as td:
        key_path = td / "client-key.pem"
        rt.run_gcloud(
            [
                "sql",
                "ssl",
                "client-certs",
                "create",
                common_name,
                str(key_path),
                f"--instance={instance}",
            ],
            "sql ssl client-certs create",
            vault=vault,
        )
        if not key_path.is_file():
            raise WorkerPathError("Client cert creation did not produce private key file", exit_code=EXIT_ERROR)
        os.chmod(key_path, 0o600)
        private_key_pem = key_path.read_text(encoding="utf-8")
        if "PRIVATE KEY" not in private_key_pem:
            raise WorkerPathError("Generated client key file missing PRIVATE KEY block", exit_code=EXIT_ERROR)
        vault.add(private_key_pem)

    cert_raw = rt.run_gcloud(
        [
            "sql",
            "ssl",
            "client-certs",
            "describe",
            common_name,
            f"--instance={instance}",
            "--format=json",
        ],
        "sql ssl client-certs describe",
        vault=vault,
    )
    try:
        cert_doc = json.loads(cert_raw)
    except Exception:
        raise WorkerPathError("Failed to parse client cert describe JSON", exit_code=EXIT_ERROR) from None
    cert_pem = str(cert_doc.get("cert") or "").strip()
    expires_at = str(cert_doc.get("expirationTime") or "").strip()
    sha1_fp = str(cert_doc.get("sha1Fingerprint") or "").strip()
    if not cert_pem or not expires_at:
        raise WorkerPathError("Client cert describe missing cert or expirationTime", exit_code=EXIT_ERROR)
    parse_iso_utc(expires_at)
    return {
        "common_name": common_name,
        "cert_pem": cert_pem,
        "private_key_pem": private_key_pem,
        "expiration_time": expires_at,
        "sha1_fingerprint": sha1_fp,
    }


# ---------------------------------------------------------------------------
# F7: Real Controller SA IAM Connector Check & M1-c Connector Check
# ---------------------------------------------------------------------------
def _run_m1c_connector_query(pg_spec: fpc.PgConnSpec, rt: WorkerPathRuntime, vault: SecretVault) -> int:
    if rt.m1c_connector_probe is not None:
        return int(rt.m1c_connector_probe())
    try:
        conn_cm = rt.pg_connect_fn(pg_spec) if rt.pg_connect_fn is not None else pg_spec.open_connection(autocommit=True)
        with conn_cm as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                row = cur.fetchone()
                return int(row[0]) if row else 0
    except Exception as exc:
        raise WorkerPathError(
            f"M1-c connector query failed ({_format_diag_error(exc, vault)})",
            exit_code=EXIT_ERROR,
            error_class=getattr(exc, "error_class", None) or type(exc).__name__,
            sqlstate=getattr(exc, "sqlstate", None),
        ) from None


def run_controller_iam_connector_query(
    rt: WorkerPathRuntime,
    *,
    proxy_port: int,
    vault: SecretVault,
    sa_prefix: str = CONTROLLER_SA_PREFIX,
) -> int:
    """F7: Real controller connector check using controller SA IAM login + `SET ROLE sv_controller`.

    Matches `ml-controller/pg_mirror/connect.py` IAM auth:
      1. Resolve project via `gcloud config get-value project` (redacted).
      2. Request short-lived OAuth token via
         `gcloud auth print-access-token --impersonate-service-account=<sa> --scopes=...sqlservice.login`.
      3. Connect through local `cloud-sql-proxy` on 127.0.0.1:<proxy_port> as `<prefix>@<project>.iam`,
         run `SET ROLE sv_controller`, and verify `SELECT current_user, 1` returns `('sv_controller', 1)`.

    NEVER falls back to `postgres`! If M1-c lacks `roles/iam.serviceAccountTokenCreator` to
    impersonate the controller SA, fails explicitly with `CONTROLLER_IAM_IMPERSONATION_UNAVAILABLE`.
    """
    if rt.controller_connector_probe is not None:
        return int(rt.controller_connector_probe())

    valid_port = fpc.validate_formal_proxy_port(proxy_port)
    project = rt.run_gcloud(["config", "get-value", "project"], "config get-value project", vault=vault).strip()
    if not project or project == "(unset)":
        raise WorkerPathError(
            "CONTROLLER_IAM_UNCONFIGURED: unable to resolve GCP project for controller SA IAM probe",
            exit_code=EXIT_REFUSED,
            error_class="controller_iam_project_missing",
        )
    vault.add(project)
    sa_email = f"{sa_prefix}@{project}.iam.gserviceaccount.com"
    iam_db_user = f"{sa_prefix}@{project}.iam"
    vault.add(sa_email)
    vault.add(iam_db_user)

    try:
        token = rt.run_gcloud(
            [
                "auth",
                "print-access-token",
                f"--impersonate-service-account={sa_email}",
                f"--scopes={SQLSERVICE_LOGIN_SCOPE}",
            ],
            "auth print-access-token (controller SA impersonation)",
            vault=vault,
        ).strip()
    except WorkerPathError as exc:
        raise WorkerPathError(
            "CONTROLLER_IAM_IMPERSONATION_UNAVAILABLE: M1-c requires roles/iam.serviceAccountTokenCreator "
            f"on {sa_prefix} SA to run real controller connector check (never falls back to postgres; "
            f"{_format_diag_error(exc, vault)})",
            exit_code=EXIT_REFUSED,
            error_class="controller_iam_impersonation_unavailable",
        ) from None
    if not token:
        raise WorkerPathError(
            "CONTROLLER_IAM_IMPERSONATION_UNAVAILABLE: empty OAuth token for controller SA",
            exit_code=EXIT_REFUSED,
            error_class="controller_iam_token_empty",
        )
    vault.add(token)

    connect_kwargs = {
        "host": fpc.FORMAL_PROXY_HOST,
        "port": valid_port,
        "dbname": FORMAL_DB,
        "user": iam_db_user,
        "password": token,
        "connect_timeout": fpc.FORMAL_CONNECT_TIMEOUT_SEC,
        "autocommit": True,
    }
    try:
        if rt.controller_pg_connect_fn is not None:
            conn_cm = rt.controller_pg_connect_fn(**connect_kwargs)
        else:
            import psycopg  # type: ignore

            conn_cm = psycopg.connect(**connect_kwargs)
        with conn_cm as conn:
            with conn.cursor() as cur:
                cur.execute("SET ROLE sv_controller")
                cur.execute("SELECT current_user, 1")
                row = cur.fetchone()
                if not row or str(row[0]) != "sv_controller" or int(row[1]) != 1:
                    raise WorkerPathError(
                        "CONTROLLER_VERIFY_FAIL: controller IAM probe did not confirm SET ROLE sv_controller",
                        exit_code=EXIT_ERROR,
                        error_class="controller_role_mismatch",
                    )
                return 1
    except WorkerPathError:
        raise
    except Exception as exc:
        raise WorkerPathError(
            f"CONTROLLER_VERIFY_FAIL: controller IAM connector query failed ({_format_diag_error(exc, vault)})",
            exit_code=EXIT_ERROR,
            error_class=type(exc).__name__,
            sqlstate=getattr(exc, "sqlstate", None),
        ) from None


# ---------------------------------------------------------------------------
# F1 + F4: Bundled Temporary Probe Worker (60s Retry, 0 Residue)
# ---------------------------------------------------------------------------
def _query_probe_worker_with_retry(
    rt: WorkerPathRuntime,
    *,
    target_url: str,
    probe_token: str,
    vault: SecretVault,
) -> tuple[int, dict[str, Any]]:
    """F4: Poll a newly deployed workers.dev probe URL up to 60s on DNS/edge propagation errors."""
    deadline = time.monotonic() + max(0.0, float(rt.probe_retry_timeout_sec))
    attempt = 0
    last_status = 0
    last_err = "probe_unreachable"

    while True:
        attempt += 1
        try:
            if rt.probe_worker_http_check is not None:
                status, body = rt.probe_worker_http_check(target_url, probe_token, 20.0)
            else:
                req = urllib.request.Request(
                    target_url,
                    method="GET",
                    headers={"Authorization": f"Bearer {probe_token}", "User-Agent": "stockvision-worker-path/2"},
                )
                try:
                    with urllib.request.urlopen(req, timeout=20.0) as resp:
                        status = int(getattr(resp, "status", 200))
                        body = resp.read().decode("utf-8", errors="replace")
                except urllib.error.HTTPError as err:
                    status = int(err.code)
                    body = err.read().decode("utf-8", errors="replace") if err.fp else ""
        except Exception as exc:
            last_err = type(exc).__name__
            if time.monotonic() >= deadline:
                raise WorkerPathError(
                    f"Temporary probe Worker unreachable after {attempt} attempt(s) (error_class={last_err})",
                    exit_code=EXIT_ERROR,
                    error_class=last_err,
                ) from None
            rt.sleep_fn(rt.probe_retry_interval_sec)
            continue

        last_status = status
        parsed: dict[str, Any] = {}
        if body and body.strip():
            try:
                obj = json.loads(body)
                if isinstance(obj, dict):
                    parsed = obj
            except Exception:
                parsed = {}

        # If the Worker itself executed and returned structured JSON (200 or 502 with error_class),
        # return immediately (even on 502 PG errors, because that IS the real origin probe outcome!).
        if status == 200 or ("error_class" in parsed and "ok" in parsed):
            return status, parsed

        if status in _TRANSIENT_WORKER_HTTP_CODES and time.monotonic() < deadline:
            last_err = f"http_{status}"
            rt.sleep_fn(rt.probe_retry_interval_sec)
            continue

        return status, parsed


def run_temp_probe_worker(
    rt: WorkerPathRuntime,
    cf_client: CloudflareApiClient,
    *,
    hyperdrive_id: str,
    probe_worker_name: str | None = None,
    probe_url: str | None = None,
    expect_success: bool = True,
    vault: SecretVault,
) -> dict[str, Any]:
    """Deploy bundled temp probe Worker (F4 locked pg@8.23.1), query with 60s retry, delete & verify 0 residue."""
    worker_name = probe_worker_name or f"{PROBE_WORKER_PREFIX}{py_secrets.token_hex(4)}"
    if not _SAFE_WORKER_NAME_RE.fullmatch(worker_name) or not worker_name.startswith(PROBE_WORKER_PREFIX):
        raise WorkerPathError(
            f"REFUSED: probe worker name must start with {PROBE_WORKER_PREFIX!r}",
            exit_code=EXIT_REFUSED,
        )

    probe_dir = validate_probe_bundle_ready(rt.probe_dir, require_node_modules=rt.require_probe_node_modules)
    if rt.wrangler_runner is None:
        resolve_wrangler_bin(explicit_bin=str(rt.wrangler_bin) if rt.wrangler_bin else None)

    probe_token = py_secrets.token_urlsafe(32)
    vault.add(probe_token)

    deploy_attempted = False
    http_status = 0
    probe_payload: dict[str, Any] = {}
    query_error: Exception | None = None
    delete_error: Exception | None = None

    with secure_temp_dir("sv-probe-worker-") as td:
        tmpl = (probe_dir / "wrangler.template.toml").read_text(encoding="utf-8")
        wrangler_toml = tmpl.replace("__WORKER_NAME__", worker_name).replace("__HYPERDRIVE_ID__", hyperdrive_id)
        write_0600_temp_file(td, "wrangler.toml", wrangler_toml)
        write_0600_temp_file(td, "package.json", (probe_dir / "package.json").read_text(encoding="utf-8"))
        write_0600_temp_file(td, "src/index.mjs", (probe_dir / "src" / "index.mjs").read_text(encoding="utf-8"))
        nm_src = probe_dir / "node_modules"
        if nm_src.is_dir():
            os.symlink(str(nm_src), str(td / "node_modules"))

        try:
            deploy_attempted = True
            rc, out, _err = rt.run_wrangler(["deploy", "--config", str(td / "wrangler.toml")], cwd=td, vault=vault)
            if rc != 0:
                raise WorkerPathError(
                    f"Temporary probe Worker deploy failed rc={rc}",
                    exit_code=EXIT_ERROR,
                    error_class="wrangler_deploy_failed",
                )

            # Rule 5: PROBE_AUTH_TOKEN strictly via stdin (NEVER argv!).
            rc_sec, _, _ = rt.run_wrangler(
                ["secret", "put", "PROBE_AUTH_TOKEN", "--name", worker_name],
                stdin_text=probe_token + "\n",
                cwd=td,
                vault=vault,
            )
            if rc_sec != 0:
                raise WorkerPathError(
                    f"Temporary probe Worker secret put failed rc={rc_sec}",
                    exit_code=EXIT_ERROR,
                    error_class="wrangler_secret_put_failed",
                )

            target_url = probe_url
            if not target_url:
                m = re.search(r"(https://[A-Za-z0-9._-]+\.workers\.dev)", out)
                if m:
                    target_url = m.group(1)
            if not target_url or not target_url.startswith("https://"):
                raise WorkerPathError(
                    "Temporary probe Worker deploy output did not yield an https:// probe URL",
                    exit_code=EXIT_ERROR,
                    error_class="probe_url_missing",
                )
            vault.add(target_url)

            http_status, probe_payload = _query_probe_worker_with_retry(
                rt,
                target_url=target_url,
                probe_token=probe_token,
                vault=vault,
            )
            if expect_success:
                if http_status != 200 or probe_payload.get("ok") is not True or int(probe_payload.get("result", 0)) != 1:
                    e_cls = probe_payload.get("error_class") or f"http_{http_status}"
                    e_sql = probe_payload.get("sqlstate")
                    raise WorkerPathError(
                        f"Temporary probe Worker query failed (http={http_status} error_class={e_cls}"
                        + (f" sqlstate={e_sql}" if e_sql else "")
                        + ")",
                        exit_code=EXIT_ERROR,
                        error_class=str(e_cls),
                        sqlstate=str(e_sql) if e_sql else None,
                    )
        except Exception as exc:
            query_error = exc
        finally:
            if deploy_attempted:
                for _ in range(2):
                    try:
                        cf_client.delete_worker_script(worker_name)
                        delete_error = None
                        break
                    except CloudflareApiError as exc:
                        if exc.http_status == 404:
                            delete_error = None
                            break
                        delete_error = exc
                    except Exception as exc:
                        delete_error = exc

    remaining = [w for w in cf_client.list_workers_scripts() if w == worker_name or w.startswith(PROBE_WORKER_PREFIX)]
    if delete_error is not None:
        raise WorkerPathError(
            f"Temporary probe Worker deletion failed (residue_count={len(remaining)} {_format_diag_error(delete_error, vault)})",
            exit_code=EXIT_ERROR,
            error_class="probe_worker_delete_failed",
        ) from None
    if remaining:
        raise WorkerPathError(
            f"READBACK_FAIL: temporary probe Worker residue detected (residue_count={len(remaining)})",
            exit_code=EXIT_ERROR,
            error_class="probe_worker_residue",
        )
    if query_error is not None:
        if isinstance(query_error, WorkerPathError):
            raise query_error
        raise WorkerPathError(
            f"Temporary probe Worker query failed ({_format_diag_error(query_error, vault)})",
            exit_code=EXIT_ERROR,
        ) from None

    return {
        "probe_worker_name": worker_name,
        "http_status": http_status,
        "probe_query_ok": bool(probe_payload.get("ok") is True and int(probe_payload.get("result", 0)) == 1),
        "probe_payload": redact_receipt(probe_payload, secrets=vault.values()),
        "probe_worker_deleted": True,
        "probe_worker_residue_count": 0,
    }


def _run_cf_ephemeral_hyperdrive_probe(
    rt: WorkerPathRuntime,
    cf_client: CloudflareApiClient,
    *,
    label: str,
    public_ip: str,
    worker_role: str,
    password: str,
    cf_ca_cert_id: str,
    cf_client_cert_id: str | None,
    expect_success: bool,
    vault: SecretVault,
) -> dict[str, Any]:
    """F1/F2: Run a single Cloudflare-origin probe via temp Hyperdrive + temp Worker, cleaning up both (0 residue)."""
    vault.add(password)
    hd_name = f"{TEMP_HYPERDRIVE_PREFIX}{label}-{py_secrets.token_hex(4)}"
    hd_id: str | None = None
    probe_out: dict[str, Any] | None = None
    create_error: CloudflareApiError | None = None

    try:
        try:
            created = cf_client.create_hyperdrive_config(
                name=hd_name,
                host=public_ip,
                port=FORMAL_PG_PORT,
                database=FORMAL_DB,
                user=worker_role,
                password=password,
                ca_certificate_id=cf_ca_cert_id,
                mtls_certificate_id=cf_client_cert_id,
                sslmode="verify-ca",
                caching_disabled=True,
                origin_connection_limit=5,
            )
            hd_id = str(created["id"])
        except CloudflareApiError as exc:
            if expect_success:
                raise
            create_error = exc

        if hd_id is not None:
            probe_out = run_temp_probe_worker(
                rt,
                cf_client,
                hyperdrive_id=hd_id,
                expect_success=expect_success,
                vault=vault,
            )
    finally:
        if hd_id is not None:
            try:
                cf_client.delete_hyperdrive_config(hd_id)
            except CloudflareApiError as exc:
                if exc.http_status != 404:
                    raise

    # Readback: verify 0 temp Hyperdrive residue!
    leftover_hds = [
        h for h in cf_client.list_hyperdrive_configs()
        if str(h.get("name") or "").startswith(TEMP_HYPERDRIVE_PREFIX)
        or (hd_id is not None and str(h.get("id") or "") == hd_id)
    ]
    if leftover_hds:
        raise WorkerPathError(
            f"READBACK_FAIL: temporary Hyperdrive residue detected (residue_count={len(leftover_hds)})",
            exit_code=EXIT_ERROR,
            error_class="temp_hyperdrive_residue",
        )

    if create_error is not None:
        return {
            "stage": "hyperdrive_create",
            "ok": False,
            "http_status": create_error.http_status,
            "error_codes": list(create_error.error_codes),
            "reason": " | ".join(create_error.raw_error_messages) or str(create_error),
            "temp_hyperdrive_residue_count": 0,
        }
    assert probe_out is not None
    payload = probe_out.get("probe_payload") or {}
    return {
        "stage": "probe_worker",
        "ok": bool(probe_out.get("probe_query_ok")),
        "http_status": int(probe_out.get("http_status") or 0),
        "error_class": payload.get("error_class"),
        "sqlstate": payload.get("sqlstate"),
        "reason": str(payload.get("reason") or payload.get("error_class") or ""),
        "temp_hyperdrive_residue_count": 0,
        "probe_worker_residue_count": int(probe_out.get("probe_worker_residue_count", 0)),
    }


def verify_open_connectivity(
    rt: WorkerPathRuntime,
    cf_client: CloudflareApiClient,
    *,
    public_ip: str,
    worker_role: str,
    worker_password: str,
    cf_ca_cert_id: str,
    cf_client_cert_id: str,
    pg_spec: fpc.PgConnSpec,
    controller_proxy_port: int,
    vault: SecretVault,
) -> dict[str, Any]:
    """F1/F2/F7/F8: 5-way post-`open` verification (3 Cloudflare-origin probes + 2 Mac connector checks)."""
    wrong_pw = "wrong-" + py_secrets.token_hex(12)
    vault.add(wrong_pw)
    checks: dict[str, Any] = {}

    # 1. Cloudflare-origin WITH valid client cert + valid password -> MUST SUCCEED (SELECT 1)
    p1 = _run_cf_ephemeral_hyperdrive_probe(
        rt,
        cf_client,
        label="ok",
        public_ip=public_ip,
        worker_role=worker_role,
        password=worker_password,
        cf_ca_cert_id=cf_ca_cert_id,
        cf_client_cert_id=cf_client_cert_id,
        expect_success=True,
        vault=vault,
    )
    if not p1["ok"]:
        raise WorkerPathError(
            f"VERIFY_FAIL: Cloudflare with-cert probe failed (error_class={p1.get('error_class')} sqlstate={p1.get('sqlstate')})",
            exit_code=EXIT_ERROR,
            error_class=str(p1.get("error_class") or "cf_probe_ok_failed"),
        )
    checks["cf_with_cert_ok"] = True

    # 2. Cloudflare-origin WITHOUT client cert -> MUST BE REJECTED strictly by F8 client-cert regex!
    p2 = _run_cf_ephemeral_hyperdrive_probe(
        rt,
        cf_client,
        label="nocert",
        public_ip=public_ip,
        worker_role=worker_role,
        password=worker_password,
        cf_ca_cert_id=cf_ca_cert_id,
        cf_client_cert_id=None,
        expect_success=False,
        vault=vault,
    )
    if p2["ok"]:
        raise WorkerPathError(
            "VERIFY_FAIL: Cloudflare probe WITHOUT client cert unexpectedly SUCCEEDED",
            exit_code=EXIT_ERROR,
            error_class="no_cert_unexpectedly_succeeded",
        )
    if not _CERT_REJECTION_RE.search(str(p2.get("reason") or "")):
        raise WorkerPathError(
            "VERIFY_FAIL: Cloudflare no-cert probe failed, but NOT due to client certificate requirement "
            f"(error_class={p2.get('error_class')} reason={sanitize_output_text(str(p2.get('reason') or ''), vault.values())})",
            exit_code=EXIT_ERROR,
            error_class="no_cert_wrong_rejection_reason",
        )
    checks["cf_no_cert_rejected_due_to_cert"] = True

    # 3. Cloudflare-origin WITH valid client cert + WRONG password -> MUST BE REJECTED with 28P01!
    p3 = _run_cf_ephemeral_hyperdrive_probe(
        rt,
        cf_client,
        label="badpw",
        public_ip=public_ip,
        worker_role=worker_role,
        password=wrong_pw,
        cf_ca_cert_id=cf_ca_cert_id,
        cf_client_cert_id=cf_client_cert_id,
        expect_success=False,
        vault=vault,
    )
    if p3["ok"]:
        raise WorkerPathError(
            "VERIFY_FAIL: Cloudflare probe with WRONG password unexpectedly SUCCEEDED",
            exit_code=EXIT_ERROR,
            error_class="wrong_pw_unexpectedly_succeeded",
        )
    p3_diag = f"{p3.get('sqlstate') or ''} {p3.get('reason') or ''}"
    if not _AUTH_REJECTION_RE.search(p3_diag):
        raise WorkerPathError(
            "VERIFY_FAIL: Cloudflare valid-cert + wrong-password failed, but NOT with 28P01/password auth failure "
            f"(error_class={p3.get('error_class')} sqlstate={p3.get('sqlstate')})",
            exit_code=EXIT_ERROR,
            error_class="wrong_pw_non_auth_error",
        )
    checks["cf_wrong_password_rejected_28P01"] = True

    # 4. Controller connector query (F7: real controller SA IAM + SET ROLE sv_controller) -> MUST SUCCEED
    ctrl_res = run_controller_iam_connector_query(rt, proxy_port=controller_proxy_port, vault=vault)
    if int(ctrl_res) != 1:
        raise WorkerPathError("VERIFY_FAIL: controller connector query did not return 1", exit_code=EXIT_ERROR)
    checks["controller_connector_ok"] = True

    # 5. M1-c connector query (via formal_pg_conn.py local cloud-sql-proxy) -> MUST SUCCEED
    m1c_res = _run_m1c_connector_query(pg_spec, rt, vault)
    if int(m1c_res) != 1:
        raise WorkerPathError("VERIFY_FAIL: M1-c connector query did not return 1", exit_code=EXIT_ERROR)
    checks["m1c_connector_ok"] = True
    checks["temp_hyperdrive_residue_count"] = 0
    checks["temp_probe_worker_residue_count"] = 0
    return checks


def verify_close_connectivity(
    rt: WorkerPathRuntime,
    *,
    cf_client: CloudflareApiClient | None,
    public_ip: str | None,
    worker_role: str | None,
    worker_password: str | None,
    cf_ca_cert_id: str | None,
    cf_client_cert_id: str | None,
    pg_spec: fpc.PgConnSpec | None,
    controller_proxy_port: int | None,
    vault: SecretVault,
) -> dict[str, Any]:
    """F1: Post-`close` verification — Cloudflare-origin direct-with-cert REJECTED & connectors OK."""
    checks: dict[str, Any] = {}

    if cf_client and public_ip and worker_role and worker_password and cf_ca_cert_id and cf_client_cert_id:
        res = _run_cf_ephemeral_hyperdrive_probe(
            rt,
            cf_client,
            label="closed",
            public_ip=public_ip,
            worker_role=worker_role,
            password=worker_password,
            cf_ca_cert_id=cf_ca_cert_id,
            cf_client_cert_id=cf_client_cert_id,
            expect_success=False,
            vault=vault,
        )
        if res["ok"]:
            raise WorkerPathError(
                "CLOSE_VERIFY_FAIL: Cloudflare-origin direct connection WITH client cert still SUCCEEDED after close",
                exit_code=EXIT_CLOSE_FAILED,
                error_class="cf_direct_still_open",
            )
        checks["cf_direct_with_cert_rejected"] = True
        checks["cf_direct_rejection_class"] = res.get("error_class") or res.get("stage")
        checks["temp_hyperdrive_residue_count"] = 0

    if pg_spec is not None or rt.m1c_connector_probe is not None:
        m1c_res = (
            int(rt.m1c_connector_probe())
            if rt.m1c_connector_probe is not None
            else _run_m1c_connector_query(pg_spec, rt, vault)  # type: ignore[arg-type]
        )
        if m1c_res != 1:
            raise WorkerPathError(
                "CLOSE_VERIFY_FAIL: M1-c connector query did not return 1",
                exit_code=EXIT_CLOSE_FAILED,
            )
        checks["m1c_connector_ok"] = True

    if rt.controller_connector_probe is not None or controller_proxy_port is not None:
        ctrl_res = run_controller_iam_connector_query(
            rt,
            proxy_port=int(controller_proxy_port or 1),
            vault=vault,
        )
        if int(ctrl_res) != 1:
            raise WorkerPathError(
                "CLOSE_VERIFY_FAIL: controller connector query did not return 1",
                exit_code=EXIT_CLOSE_FAILED,
            )
        checks["controller_connector_ok"] = True

    return checks


def verify_hyperdrive_readback(
    config: Mapping[str, Any],
    *,
    expected_db: str,
    expected_user: str,
    expected_ca_cert_id: str,
    expected_client_cert_id: str,
    max_origin_connection_limit: int,
) -> None:
    """Fail-closed Hyperdrive readback: caching.disabled=true, verify-ca, mTLS cert IDs, db/user, S1 conn limit."""
    caching = config.get("caching")
    if not isinstance(caching, Mapping) or caching.get("disabled") is not True:
        raise WorkerPathError(
            "READBACK_FAIL: Hyperdrive caching.disabled is NOT true (C7 / GUARDRAIL-NEW-2 violation)",
            exit_code=EXIT_ERROR,
            error_class="hyperdrive_caching_enabled",
        )
    mtls = config.get("mtls")
    if not isinstance(mtls, Mapping):
        raise WorkerPathError("READBACK_FAIL: Hyperdrive mtls block missing", exit_code=EXIT_ERROR)
    if mtls.get("sslmode") != "verify-ca":
        raise WorkerPathError(
            f"READBACK_FAIL: Hyperdrive mtls.sslmode={mtls.get('sslmode')!r} != 'verify-ca'",
            exit_code=EXIT_ERROR,
        )
    if mtls.get("ca_certificate_id") != expected_ca_cert_id:
        raise WorkerPathError("READBACK_FAIL: Hyperdrive mtls.ca_certificate_id mismatch", exit_code=EXIT_ERROR)
    if mtls.get("mtls_certificate_id") != expected_client_cert_id:
        raise WorkerPathError("READBACK_FAIL: Hyperdrive mtls.mtls_certificate_id mismatch", exit_code=EXIT_ERROR)
    origin = config.get("origin")
    if not isinstance(origin, Mapping):
        raise WorkerPathError("READBACK_FAIL: Hyperdrive origin block missing", exit_code=EXIT_ERROR)
    if origin.get("database") != expected_db:
        raise WorkerPathError("READBACK_FAIL: Hyperdrive origin.database mismatch", exit_code=EXIT_ERROR)
    if origin.get("user") != expected_user:
        raise WorkerPathError("READBACK_FAIL: Hyperdrive origin.user mismatch", exit_code=EXIT_ERROR)
    # S1: Enforce origin_connection_limit <= worker role CONNECTION LIMIT on readback!
    raw_lim = config.get("origin_connection_limit")
    if isinstance(raw_lim, bool) or not isinstance(raw_lim, int) or raw_lim < 1 or raw_lim > max_origin_connection_limit:
        raise WorkerPathError(
            f"READBACK_FAIL: Hyperdrive origin_connection_limit={raw_lim!r} missing or exceeds role limit {max_origin_connection_limit}",
            exit_code=EXIT_ERROR,
            error_class="hyperdrive_conn_limit_invalid",
        )


# ---------------------------------------------------------------------------
# Subcommand Implementations
# ---------------------------------------------------------------------------
def cmd_plan(
    rt: WorkerPathRuntime,
    *,
    instance: str = FORMAL_INSTANCE,
    worker_role: str = "sv_trade",
    grant_schemas: Sequence[str] = DEFAULT_WORKER_GRANT_SCHEMAS,
    hyperdrive_pool: int = DEFAULT_HYPERDRIVE_POOL,
    controller_conns: int = DEFAULT_CONTROLLER_CONNS,
    m1c_reserve: int = DEFAULT_M1C_RESERVE,
    max_connections: int = DEFAULT_MAX_CONNECTIONS,
    cf_ips_url: str = CF_IPV4_TEXT_URL,
    receipt_path: Path | None = None,
    warn_days: int = DEFAULT_EXPIRY_WARN_DAYS,
    vault: SecretVault | None = None,
) -> dict[str, Any]:
    """S2: Strictly 100% read-only `plan` (0 Cloud SQL, 0 Cloudflare, 0 KV, 0 Discord writes)."""
    v = vault if vault is not None else SecretVault()
    inst = assert_allowlisted_instance(instance)
    role_spec = validate_worker_role(worker_role)
    schemas = validate_grant_schemas(grant_schemas)
    budget = validate_connection_budget(
        worker_role=worker_role,
        hyperdrive_pool=hyperdrive_pool,
        controller_conns=controller_conns,
        m1c_reserve=m1c_reserve,
        max_connections=max_connections,
        role_conn_limit=int(role_spec["conn_limit"]),
    )

    desc = describe_instance(rt, inst, v)
    settings = desc["settings"]
    ip_cfg = settings.get("ipConfiguration") or {}
    current_cidrs = extract_authorized_network_cidrs(settings)
    pub_ip = None
    try:
        pub_ip = extract_public_ip(desc, v)
    except WorkerPathError:
        pub_ip = None

    target_cf_cidrs = fetch_cloudflare_ipv4_cidrs(
        url=cf_ips_url,
        http_get=rt.http_get,
        forbidden_ips=[pub_ip] if pub_ip else (),
    )

    expiry_report: dict[str, Any] | None = None
    if receipt_path is not None and receipt_path.is_file():
        rcpt = load_receipt(receipt_path)
        exp_ts = rcpt.get("cert_expires_at")
        if isinstance(exp_ts, str) and exp_ts.strip():
            expiry_report = evaluate_cert_expiry(exp_ts, now=rt.now_fn(), warn_days=warn_days)

    plan_doc: dict[str, Any] = {
        "command": "plan",
        "status": "PLAN_OK",
        "read_only": True,
        "writes_performed": 0,
        "timestamp": _utc_now_iso(rt.now_fn()),
        "instance": inst,
        "database": FORMAL_DB,
        "current_settings": {
            "state": desc.get("state"),
            "tier": settings.get("tier"),
            "edition": settings.get("edition"),
            "deletionProtectionEnabled": settings.get("deletionProtectionEnabled"),
            "ipv4Enabled": ip_cfg.get("ipv4Enabled"),
            "requireSsl": ip_cfg.get("requireSsl"),
            "sslMode": ip_cfg.get("sslMode"),
            "connectorEnforcement": ip_cfg.get("connectorEnforcement"),
            "authorizedNetworks_count": len(current_cidrs),
            "authorizedNetworks_sha256": cidrs_digest(current_cidrs),
        },
        "planned_changes": {
            "atomic_single_patch": True,
            "fields": {
                "settings.ipConfiguration.sslMode": {
                    "from": ip_cfg.get("sslMode"),
                    "to": TARGET_SSL_MODE,
                },
                "settings.ipConfiguration.authorizedNetworks": {
                    "from_count": len(current_cidrs),
                    "to_count": len(target_cf_cidrs),
                    "to_sha256": cidrs_digest(target_cf_cidrs),
                    "source_url": cf_ips_url,
                },
                "settings.ipConfiguration.connectorEnforcement": {
                    "from": ip_cfg.get("connectorEnforcement"),
                    "to": OPEN_CONNECTOR_ENFORCEMENT,
                },
            },
        },
        "worker_role_plan": {
            "worker_role": worker_role,
            "grant_schemas": list(schemas),
            "origin_connection_limit": int(role_spec["conn_limit"]),
            "connection_budget": budget.to_dict(),
        },
        "cert_expiry": expiry_report,
    }
    return redact_receipt(plan_doc, secrets=v.values())


def cmd_check_expiry(
    rt: WorkerPathRuntime,
    *,
    receipt_path: Path,
    instance: str = FORMAL_INSTANCE,
    warn_days: int = DEFAULT_EXPIRY_WARN_DAYS,
    discord_webhook_url: str | None = None,
    cf_client: CloudflareApiClient | None = None,
    kv_namespace_id: str | None = None,
    vault: SecretVault | None = None,
) -> dict[str, Any]:
    """S2/S3: Dedicated cert expiry check & existing-channel alert dispatcher (0 Cloud SQL writes, 0 new D1 tables)."""
    v = vault if vault is not None else SecretVault()
    inst = assert_allowlisted_instance(instance)
    rcpt = load_receipt(receipt_path)
    exp_ts = str(rcpt.get("cert_expires_at") or "").strip()
    if not exp_ts:
        raise WorkerPathError("REFUSED: receipt missing cert_expires_at", exit_code=EXIT_REFUSED)
    ev = evaluate_cert_expiry(exp_ts, now=rt.now_fn(), warn_days=warn_days)
    dispatched = dispatch_cert_expiry_alert(
        ev,
        instance=inst,
        cert_common_name=str(rcpt.get("cert_common_name") or ""),
        discord_webhook_url=discord_webhook_url,
        kv_client=cf_client,
        kv_namespace_id=kv_namespace_id,
        http_post=rt.http_post,
        vault=v,
        best_effort=False,
    )
    return redact_receipt(
        {
            "command": "check-expiry",
            "status": "EXPIRY_ALERT_SENT" if dispatched["alert_required"] else "EXPIRY_OK",
            "timestamp": _utc_now_iso(rt.now_fn()),
            "instance": inst,
            "cert_common_name": rcpt.get("cert_common_name"),
            "evaluation": ev,
            "dispatch": dispatched,
        },
        secrets=v.values(),
    )


def cmd_prepare(
    rt: WorkerPathRuntime,
    *,
    cf_client: CloudflareApiClient,
    pg_spec: fpc.PgConnSpec,
    instance: str = FORMAL_INSTANCE,
    worker_role: str = "sv_trade",
    worker_password: str | None = None,
    grant_schemas: Sequence[str] = DEFAULT_WORKER_GRANT_SCHEMAS,
    cert_common_name: str | None = None,
    hyperdrive_pool: int = DEFAULT_HYPERDRIVE_POOL,
    controller_conns: int = DEFAULT_CONTROLLER_CONNS,
    m1c_reserve: int = DEFAULT_M1C_RESERVE,
    receipt_path: Path | None = None,
    warn_days: int = DEFAULT_EXPIRY_WARN_DAYS,
    discord_webhook_url: str | None = None,
    kv_namespace_id: str | None = None,
    vault: SecretVault | None = None,
) -> dict[str, Any]:
    """`prepare` (F3 + F9 safe order): read-only & secret checks -> PG role LOGIN/grants ->
    issue client cert -> upload CA & client cert to Cloudflare (incremental IN_PROGRESS receipts!).

    INVARIANT: NEVER changes Cloud SQL network settings (`instances patch` is NEVER called).
    """
    v = vault if vault is not None else SecretVault()
    inst = assert_allowlisted_instance(instance)
    role_spec = validate_worker_role(worker_role)
    schemas = validate_grant_schemas(grant_schemas)

    # Step 1 (F9): Read-only checks + verify worker password secret BEFORE creating any certs!
    desc = describe_instance(rt, inst, v)
    server_ca_pem, server_ca_exp = extract_server_ca(desc)

    pw = worker_password
    if pw is None:
        pw = read_secret_from_gcp(rt, str(role_spec["pass_secret"]), v)
    v.add(pw)

    cn = cert_common_name or f"{CERT_COMMON_NAME_PREFIX}{rt.now_fn().strftime('%Y%m%d%H%M%S')}"
    if not _SAFE_COMMON_NAME_RE.fullmatch(cn):
        raise WorkerPathError(f"REFUSED: invalid cert common name {cn!r}", exit_code=EXIT_REFUSED)

    state_receipt: dict[str, Any] = {
        "command": "prepare",
        "status": "IN_PROGRESS",
        "timestamp": _utc_now_iso(rt.now_fn()),
        "instance": inst,
        "database": FORMAL_DB,
        "network_settings_modified": False,
        "worker_role": worker_role,
        "cert_common_name": cn,
        "pending_cf_cert_deletions": [],
    }
    _save_receipt_if_path(receipt_path, state_receipt, v)

    # Step 2 (F3 + F9): Enable LOGIN + local SCRAM-SHA-256 password + minimal DML grants on PG FIRST.
    conn_cm = rt.pg_connect_fn(pg_spec) if rt.pg_connect_fn is not None else pg_spec.open_connection(autocommit=False)
    with conn_cm as conn:
        role_result = apply_worker_role_login_and_grants(
            conn,
            worker_role=worker_role,
            worker_password=pw,
            grant_schemas=schemas,
            hyperdrive_pool=hyperdrive_pool,
            controller_conns=controller_conns,
            m1c_reserve=m1c_reserve,
            vault=v,
        )
    state_receipt["role_setup"] = role_result
    _save_receipt_if_path(receipt_path, state_receipt, v)

    # Step 3 (F9): Issue Cloud SQL client cert LAST (only after PG role & secret succeeded!),
    # saving receipt immediately after each cloud resource creation so zero IDs are lost!
    cert_info = issue_client_cert(rt, instance=inst, common_name=cn, vault=v)
    expiry_eval = evaluate_cert_expiry(cert_info["expiration_time"], now=rt.now_fn(), warn_days=warn_days)
    state_receipt.update(
        {
            "cert_sha1_fingerprint": cert_info["sha1_fingerprint"],
            "cert_expires_at": expiry_eval["cert_expires_at"],
            "server_ca_expires_at": server_ca_exp,
        }
    )
    _save_receipt_if_path(receipt_path, state_receipt, v)

    cf_ca = cf_client.upload_mtls_certificate(
        name=f"{inst}-server-ca-{cn}",
        certificate_pem=server_ca_pem,
        private_key_pem=None,
        ca=True,
    )
    state_receipt["cf_ca_cert_id"] = str(cf_ca["id"])
    _save_receipt_if_path(receipt_path, state_receipt, v)

    cf_client_cert = cf_client.upload_mtls_certificate(
        name=f"{inst}-client-{cn}",
        certificate_pem=cert_info["cert_pem"],
        private_key_pem=cert_info["private_key_pem"],
        ca=False,
    )
    state_receipt["cf_client_cert_id"] = str(cf_client_cert["id"])
    state_receipt["status"] = "PREPARE_OK"
    state_receipt["timestamp"] = _utc_now_iso(rt.now_fn())
    final_receipt = _save_receipt_if_path(receipt_path, state_receipt, v)

    # Step 4 (F9): Best-effort expiry alert LAST; alert failure logs warning without failing prepare!
    alert_result = dispatch_cert_expiry_alert(
        expiry_eval,
        instance=inst,
        cert_common_name=cn,
        discord_webhook_url=discord_webhook_url,
        kv_client=cf_client,
        kv_namespace_id=kv_namespace_id,
        http_post=rt.http_post,
        vault=v,
        best_effort=True,
    )
    final_receipt["expiry_alert"] = alert_result
    return _save_receipt_if_path(receipt_path, final_receipt, v)


def cmd_close(
    rt: WorkerPathRuntime,
    *,
    instance: str = FORMAL_INSTANCE,
    cf_client: CloudflareApiClient | None = None,
    worker_role: str | None = None,
    worker_password: str | None = None,
    cf_ca_cert_id: str | None = None,
    cf_client_cert_id: str | None = None,
    pg_spec: fpc.PgConnSpec | None = None,
    controller_proxy_port: int | None = None,
    disable_worker_login: bool = False,
    receipt_path: Path | None = None,
    vault: SecretVault | None = None,
    print_recovery_on_failure: bool = True,
    close_retries: int = DEFAULT_CLOSE_PATCH_RETRIES,
) -> dict[str, Any]:
    """`close` (F1 + F5 + F9 + S5): Resilient recovery — waits for pending operations, sends close
    patch even if initial describe fails, retries on op-in-progress, waits for 0 pending ops before
    readback, verifies CF-origin direct-with-cert rejected & connectors OK."""
    v = vault if vault is not None else SecretVault()
    if worker_password:
        v.add(worker_password)
    inst = assert_allowlisted_instance(instance)

    try:
        # F9: Initial describe is best-effort — NEVER abort sending close patch just because describe failed!
        before_settings: dict[str, Any] | None = None
        pub_ip: str | None = None
        try:
            before_desc = describe_instance(rt, inst, v, retries=2)
            before_settings = before_desc["settings"]
            try:
                pub_ip = extract_public_ip(before_desc, v)
            except WorkerPathError:
                pub_ip = None
        except Exception:
            before_settings = None

        # F5: Wait for any in-progress Cloud SQL operation BEFORE sending close patch, and retry if busy!
        patch_args = [
            "sql",
            "instances",
            "patch",
            inst,
            "--clear-authorized-networks",
            f"--connector-enforcement={CLOSED_CONNECTOR_ENFORCEMENT}",
            f"--ssl-mode={TARGET_SSL_MODE}",
            "--async",
            "--format=json",
            "--quiet",
        ]
        last_patch_exc: Exception | None = None
        for attempt in range(max(1, int(close_retries))):
            try:
                wait_for_no_pending_operations(rt, inst, v)
                run_sql_patch_async_and_wait(
                    rt,
                    instance=inst,
                    patch_args=patch_args,
                    label=f"sql instances patch (close attempt {attempt + 1})",
                    vault=v,
                )
                last_patch_exc = None
                break
            except Exception as exc:
                last_patch_exc = exc
                if attempt + 1 < max(1, int(close_retries)):
                    rt.sleep_fn(min(3.0 * (attempt + 1), 15.0))
                    continue
        if last_patch_exc is not None:
            raise last_patch_exc

        # F5: Final readback ONLY after 0 pending operations remain (retried per F9)!
        wait_for_no_pending_operations(rt, inst, v)
        after_desc = describe_instance(rt, inst, v, retries=DEFAULT_READBACK_RETRIES)
        after_settings = after_desc["settings"]
        after_ip_cfg = after_settings.get("ipConfiguration") or {}
        if pub_ip is None:
            try:
                pub_ip = extract_public_ip(after_desc, v)
            except WorkerPathError:
                pub_ip = None

        verify_authorized_networks_readback(after_settings, ())
        if after_ip_cfg.get("connectorEnforcement") != CLOSED_CONNECTOR_ENFORCEMENT:
            raise WorkerPathError(
                f"CLOSE_READBACK_FAIL: connectorEnforcement={after_ip_cfg.get('connectorEnforcement')!r} != {CLOSED_CONNECTOR_ENFORCEMENT!r}",
                exit_code=EXIT_CLOSE_FAILED,
            )
        if after_ip_cfg.get("sslMode") != TARGET_SSL_MODE:
            raise WorkerPathError(
                f"CLOSE_READBACK_FAIL: sslMode={after_ip_cfg.get('sslMode')!r} != {TARGET_SSL_MODE!r}",
                exit_code=EXIT_CLOSE_FAILED,
            )

        if before_settings is not None:
            assert_only_allowed_settings_changed(before_settings, after_settings)

        # S5: Optional `--disable-worker-login` sets worker role back to NOLOGIN.
        role_login_disabled = False
        if disable_worker_login:
            if not worker_role or pg_spec is None:
                raise WorkerPathError(
                    "CLOSE_VERIFY_FAIL: --disable-worker-login requires --worker-role and PG connection",
                    exit_code=EXIT_CLOSE_FAILED,
                )
            conn_cm = rt.pg_connect_fn(pg_spec) if rt.pg_connect_fn is not None else pg_spec.open_connection(autocommit=False)
            with conn_cm as conn:
                disable_worker_role_login(conn, worker_role=worker_role)
            role_login_disabled = True

        verify_checks = verify_close_connectivity(
            rt,
            cf_client=cf_client,
            public_ip=pub_ip,
            worker_role=worker_role,
            worker_password=worker_password,
            cf_ca_cert_id=cf_ca_cert_id,
            cf_client_cert_id=cf_client_cert_id,
            pg_spec=pg_spec,
            controller_proxy_port=controller_proxy_port,
            vault=v,
        )

        receipt: dict[str, Any] = {
            "command": "close",
            "status": "CLOSE_OK",
            "timestamp": _utc_now_iso(rt.now_fn()),
            "instance": inst,
            "readback": {
                "sslMode": after_ip_cfg.get("sslMode"),
                "connectorEnforcement": after_ip_cfg.get("connectorEnforcement"),
                "authorizedNetworks_count": 0,
                "pending_operations_count": 0,
                "settings_drift_count": 0 if before_settings is not None else None,
            },
            "worker_role_login_disabled": role_login_disabled,
            "worker_role_login_note": (
                f"Role {worker_role} set back to NOLOGIN."
                if role_login_disabled
                else "Worker role LOGIN remains enabled (pass --disable-worker-login to revoke LOGIN)."
            ),
            "verification": verify_checks,
        }
        return _save_receipt_if_path(receipt_path, receipt, v)
    except Exception as exc:
        safe_reason = sanitize_output_text(str(exc), v.values())
        fail_receipt = {
            "command": "close",
            "status": "CLOSE_FAILED",
            "timestamp": _utc_now_iso(rt.now_fn()),
            "instance": inst,
            "failure_reason": safe_reason,
            "wait_ops_note": SAFE_WAIT_OPS_NOTE,
            "recovery_command": SAFE_RECOVERY_COMMAND,
        }
        try:
            _save_receipt_if_path(receipt_path, fail_receipt, v)
        except Exception:
            pass
        if print_recovery_on_failure:
            sys.stderr.write(f"CLOSE_FAILED: {safe_reason}\n")
            sys.stderr.write(f"RECOVERY_NOTE: {SAFE_WAIT_OPS_NOTE}\n")
            sys.stderr.write(f"RECOVERY_COMMAND: {SAFE_RECOVERY_COMMAND}\n")
        raise WorkerPathError(
            f"CLOSE_FAILED: {safe_reason} | {SAFE_WAIT_OPS_NOTE} | RECOVERY_COMMAND: {SAFE_RECOVERY_COMMAND}",
            exit_code=EXIT_CLOSE_FAILED,
            receipt=fail_receipt,
        ) from None


def execute_open_patches(
    rt: WorkerPathRuntime,
    *,
    instance: str,
    patch_steps: Sequence[PatchStep],
    vault: SecretVault,
) -> int:
    """Validate and execute open patch steps via `--async` + `operations wait` (>=15m, F5)."""
    validate_patch_sequence(patch_steps)
    executed = 0
    for idx, step in enumerate(patch_steps):
        args = patch_step_to_gcloud_args(instance, step, async_mode=True)
        run_sql_patch_async_and_wait(
            rt,
            instance=instance,
            patch_args=args,
            label=f"sql instances patch (open step {idx + 1}/{len(patch_steps)})",
            vault=vault,
        )
        executed += 1
        if len(patch_steps) == 2 and idx == 0:
            wait_for_no_pending_operations(rt, instance, vault)
            mid_desc = describe_instance(rt, instance, vault)
            mid_ssl = ((mid_desc.get("settings") or {}).get("ipConfiguration") or {}).get("sslMode")
            if mid_ssl != TARGET_SSL_MODE:
                raise WorkerPathError(
                    f"READBACK_FAIL: split step 1 did not lock sslMode={TARGET_SSL_MODE} (got {mid_ssl!r}); "
                    "refusing to execute step 2",
                    exit_code=EXIT_OPEN_ROLLED_BACK,
                )
    return executed


def cmd_open(
    rt: WorkerPathRuntime,
    *,
    cf_client: CloudflareApiClient,
    pg_spec: fpc.PgConnSpec,
    prepare_receipt_path: Path,
    wei_go: str,
    worker_role: str = "sv_trade",
    worker_password: str,
    controller_proxy_port: int,
    instance: str = FORMAL_INSTANCE,
    cf_ips_url: str = CF_IPV4_TEXT_URL,
    patch_steps_override: Sequence[PatchStep] | None = None,
    receipt_path: Path | None = None,
    vault: SecretVault | None = None,
) -> dict[str, Any]:
    """`open` (F1, F2, F4, F5, F6, F7, F8, F9): Full preflight BEFORE any write -> atomic async patch
    -> full settings diff -> Cloudflare-origin 3-probe + 2 connector checks -> auto-close on any failure."""
    v = vault if vault is not None else SecretVault()
    v.add(worker_password)
    inst = assert_allowlisted_instance(instance)
    validate_worker_role(worker_role)
    go_recorded = assert_wei_go_text(wei_go, "open")

    # ------------------------------------------------------------------
    # F6 FULL PREFLIGHT (0 Cloud SQL writes if ANY check fails!)
    # ------------------------------------------------------------------
    # 1. Prepare receipt valid, matching instance & worker_role, cert not expired.
    prep = load_receipt(prepare_receipt_path)
    if prep.get("status") != "PREPARE_OK":
        raise WorkerPathError(
            f"REFUSED: prepare receipt status is {prep.get('status')!r}, expected 'PREPARE_OK'",
            exit_code=EXIT_REFUSED,
        )
    if prep.get("instance") != inst or prep.get("worker_role") != worker_role:
        raise WorkerPathError(
            "REFUSED: prepare receipt instance or worker_role does not match target",
            exit_code=EXIT_REFUSED,
        )
    cf_ca_cert_id = str(prep.get("cf_ca_cert_id") or "").strip()
    cf_client_cert_id = str(prep.get("cf_client_cert_id") or "").strip()
    cert_expires_at = str(prep.get("cert_expires_at") or "").strip()
    if not cf_ca_cert_id or not cf_client_cert_id or not cert_expires_at:
        raise WorkerPathError(
            "REFUSED: prepare receipt missing cf_ca_cert_id, cf_client_cert_id, or cert_expires_at",
            exit_code=EXIT_REFUSED,
        )
    exp_eval = evaluate_cert_expiry(cert_expires_at, now=rt.now_fn())
    if exp_eval["status"] == "expired":
        raise WorkerPathError("REFUSED: prepared client certificate is already expired", exit_code=EXIT_REFUSED)

    # 2. Probe Worker bundle & wrangler binary ready (F4).
    validate_probe_bundle_ready(rt.probe_dir, require_node_modules=rt.require_probe_node_modules)
    if rt.wrangler_runner is None:
        resolve_wrangler_bin(explicit_bin=str(rt.wrangler_bin) if rt.wrangler_bin else None)

    # 3. Instance RUNNABLE, 0 pending ops, currently CLOSED (REQUIRED + 0 authorizedNetworks).
    before_desc = describe_instance(rt, inst, v)
    if str(before_desc.get("state") or "").upper() != "RUNNABLE":
        raise WorkerPathError(
            f"REFUSED: Cloud SQL instance state is {before_desc.get('state')!r}, expected RUNNABLE",
            exit_code=EXIT_REFUSED,
        )
    pending_ops = list_pending_sql_operations(rt, inst, v)
    if pending_ops:
        raise WorkerPathError(
            f"REFUSED: {len(pending_ops)} Cloud SQL operation(s) already in progress; wait before running open",
            exit_code=EXIT_REFUSED,
        )
    before_settings = before_desc["settings"]
    before_ip_cfg = before_settings.get("ipConfiguration") or {}
    before_nets = extract_authorized_network_cidrs(before_settings)
    if before_ip_cfg.get("connectorEnforcement") != CLOSED_CONNECTOR_ENFORCEMENT or len(before_nets) != 0:
        raise WorkerPathError(
            f"REFUSED: instance is not in clean closed baseline "
            f"(connectorEnforcement={before_ip_cfg.get('connectorEnforcement')!r}, authorizedNetworks_count={len(before_nets)})",
            exit_code=EXIT_REFUSED,
        )
    pub_ip = extract_public_ip(before_desc, v)

    # 4. Both uploaded Cloudflare certs readable.
    cf_client.get_mtls_certificate(cf_ca_cert_id)
    cf_client.get_mtls_certificate(cf_client_cert_id)

    # 5. Both connectors (M1-c AND controller SA IAM) return 1 BEFORE patching!
    if _run_m1c_connector_query(pg_spec, rt, v) != 1:
        raise WorkerPathError("REFUSED: preflight M1-c connector check failed", exit_code=EXIT_REFUSED)
    if run_controller_iam_connector_query(rt, proxy_port=controller_proxy_port, vault=v) != 1:
        raise WorkerPathError("REFUSED: preflight controller IAM connector check failed", exit_code=EXIT_REFUSED)

    # 6. Official Cloudflare IPv4 list fetched & validated; patch sequence validated.
    cf_cidrs = fetch_cloudflare_ipv4_cidrs(
        url=cf_ips_url,
        http_get=rt.http_get,
        forbidden_ips=(pub_ip,),
    )
    patch_steps = tuple(patch_steps_override) if patch_steps_override is not None else build_open_patch_plan(cf_cidrs)
    validate_patch_sequence(patch_steps)

    # ------------------------------------------------------------------
    # Signal Guard (F9: INT, TERM, HUP) & Mutating Execution
    # ------------------------------------------------------------------
    prev_handlers: dict[int, Any] = {}
    handlers_installed = False

    def _on_signal(signum: int, _frame: Any) -> None:
        raise OperationInterruptedError(signum)

    if rt.install_signal_handlers:
        try:
            for sig in _INTERCEPTED_SIGNALS:
                prev_handlers[sig] = signal.getsignal(sig)
                signal.signal(sig, _on_signal)
            handlers_installed = True
        except ValueError:
            handlers_installed = False

    out_rcpt_path = receipt_path or prepare_receipt_path
    patch_started = False
    try:
        in_prog = {
            **prep,
            "command": "open",
            "status": "IN_PROGRESS",
            "timestamp": _utc_now_iso(rt.now_fn()),
            "wei_go": go_recorded,
        }
        _save_receipt_if_path(out_rcpt_path, in_prog, v)

        patch_started = True
        patch_calls = execute_open_patches(rt, instance=inst, patch_steps=patch_steps, vault=v)

        # F5: Wait until 0 pending operations exist before readback!
        wait_for_no_pending_operations(rt, inst, v)
        after_desc = describe_instance(rt, inst, v, retries=DEFAULT_READBACK_RETRIES)
        after_settings = after_desc["settings"]
        after_ip_cfg = after_settings.get("ipConfiguration") or {}

        if after_ip_cfg.get("sslMode") != TARGET_SSL_MODE:
            raise WorkerPathError(
                f"READBACK_FAIL: sslMode={after_ip_cfg.get('sslMode')!r} != {TARGET_SSL_MODE!r}",
                exit_code=EXIT_OPEN_ROLLED_BACK,
            )
        if after_ip_cfg.get("connectorEnforcement") != OPEN_CONNECTOR_ENFORCEMENT:
            raise WorkerPathError(
                f"READBACK_FAIL: connectorEnforcement={after_ip_cfg.get('connectorEnforcement')!r} != {OPEN_CONNECTOR_ENFORCEMENT!r}",
                exit_code=EXIT_OPEN_ROLLED_BACK,
            )
        verify_authorized_networks_readback(after_settings, cf_cidrs)
        assert_only_allowed_settings_changed(before_settings, after_settings)

        # F1/F2/F7/F8: 5-way connectivity verification (3 Cloudflare probes + 2 Mac connectors).
        verify_checks = verify_open_connectivity(
            rt,
            cf_client,
            public_ip=pub_ip,
            worker_role=worker_role,
            worker_password=worker_password,
            cf_ca_cert_id=cf_ca_cert_id,
            cf_client_cert_id=cf_client_cert_id,
            pg_spec=pg_spec,
            controller_proxy_port=controller_proxy_port,
            vault=v,
        )

        receipt: dict[str, Any] = {
            **prep,
            "command": "open",
            "status": "OPEN_OK",
            "timestamp": _utc_now_iso(rt.now_fn()),
            "instance": inst,
            "database": FORMAL_DB,
            "worker_role": worker_role,
            "wei_go": go_recorded,
            "patch_calls": patch_calls,
            "atomic_single_patch": patch_calls == 1,
            "readback": {
                "sslMode": after_ip_cfg.get("sslMode"),
                "connectorEnforcement": after_ip_cfg.get("connectorEnforcement"),
                "authorizedNetworks_count": len(cf_cidrs),
                "authorizedNetworks_sha256": cidrs_digest(cf_cidrs),
                "pending_operations_count": 0,
                "settings_drift_count": 0,
            },
            "verification": verify_checks,
        }
        return _save_receipt_if_path(out_rcpt_path, receipt, v)

    except Exception as open_exc:
        if not patch_started:
            raise
        is_interrupted = isinstance(open_exc, OperationInterruptedError)
        safe_open_reason = sanitize_output_text(str(open_exc), v.values())

        if handlers_installed:
            for sig in _INTERCEPTED_SIGNALS:
                signal.signal(sig, signal.SIG_IGN)

        try:
            close_receipt = cmd_close(
                rt,
                instance=inst,
                cf_client=cf_client,
                worker_role=worker_role,
                worker_password=worker_password,
                cf_ca_cert_id=cf_ca_cert_id,
                cf_client_cert_id=cf_client_cert_id,
                pg_spec=pg_spec,
                controller_proxy_port=controller_proxy_port,
                receipt_path=None,
                vault=v,
                print_recovery_on_failure=True,
            )
        except WorkerPathError as close_exc:
            # F9: Persist receipt even when automatic close FAILS!
            fail_doc = {
                **prep,
                "command": "open",
                "status": "OPEN_CLOSE_FAILED",
                "timestamp": _utc_now_iso(rt.now_fn()),
                "instance": inst,
                "wei_go": go_recorded,
                "failure_reason": safe_open_reason,
                "close_failure_reason": sanitize_output_text(str(close_exc), v.values()),
                "wait_ops_note": SAFE_WAIT_OPS_NOTE,
                "recovery_command": SAFE_RECOVERY_COMMAND,
            }
            _save_receipt_if_path(out_rcpt_path, fail_doc, v)
            raise

        rollback_receipt: dict[str, Any] = {
            **prep,
            "command": "open",
            "status": "OPEN_INTERRUPTED_ROLLED_BACK" if is_interrupted else "OPEN_FAILED_ROLLED_BACK",
            "timestamp": _utc_now_iso(rt.now_fn()),
            "instance": inst,
            "wei_go": go_recorded,
            "failure_reason": safe_open_reason,
            "auto_close": close_receipt,
        }
        rollback_receipt = _save_receipt_if_path(out_rcpt_path, rollback_receipt, v)

        raise WorkerPathError(
            f"OPEN_ROLLED_BACK: {safe_open_reason}",
            exit_code=EXIT_INTERRUPTED_ROLLED_BACK if is_interrupted else EXIT_OPEN_ROLLED_BACK,
            receipt=rollback_receipt,
        ) from None
    finally:
        if handlers_installed:
            for sig, prev in prev_handlers.items():
                if prev is not None:
                    signal.signal(sig, prev)


def cmd_connect(
    rt: WorkerPathRuntime,
    *,
    cf_client: CloudflareApiClient,
    wei_go: str,
    instance: str = FORMAL_INSTANCE,
    worker_role: str = "sv_trade",
    worker_password: str,
    cf_ca_cert_id: str,
    cf_client_cert_id: str,
    hyperdrive_name: str = DEFAULT_HYPERDRIVE_NAME,
    origin_connection_limit: int | None = None,
    probe_worker_name: str | None = None,
    probe_url: str | None = None,
    pg_spec: fpc.PgConnSpec | None = None,
    controller_proxy_port: int | None = None,
    receipt_path: Path | None = None,
    vault: SecretVault | None = None,
) -> dict[str, Any]:
    """`connect` (F4, F6, F9, S1): Create formal Hyperdrive via CF REST API JSON body with
    `origin_connection_limit`, readback, verify via bundled temp probe Worker (0 residue).
    On verification failure: delete formal Hyperdrive AND automatically run `close` (F9)!"""
    v = vault if vault is not None else SecretVault()
    v.add(worker_password)
    inst = assert_allowlisted_instance(instance)
    role_spec = validate_worker_role(worker_role)
    go_recorded = assert_wei_go_text(wei_go, "connect")
    eff_conn_limit = validate_origin_connection_limit(worker_role, origin_connection_limit)
    if not cf_ca_cert_id or not cf_client_cert_id:
        raise WorkerPathError(
            "REFUSED: cf_ca_cert_id and cf_client_cert_id are required (run prepare first)",
            exit_code=EXIT_REFUSED,
        )
    validate_probe_bundle_ready(rt.probe_dir, require_node_modules=rt.require_probe_node_modules)
    if rt.wrangler_runner is None:
        resolve_wrangler_bin(explicit_bin=str(rt.wrangler_bin) if rt.wrangler_bin else None)

    existing_rcpt: dict[str, Any] = {}
    if receipt_path is not None and receipt_path.is_file():
        existing_rcpt = load_receipt(receipt_path)

    desc = describe_instance(rt, inst, v)
    pub_ip = extract_public_ip(desc, v)

    created = cf_client.create_hyperdrive_config(
        name=hyperdrive_name,
        host=pub_ip,
        port=FORMAL_PG_PORT,
        database=FORMAL_DB,
        user=worker_role,
        password=worker_password,
        ca_certificate_id=cf_ca_cert_id,
        mtls_certificate_id=cf_client_cert_id,
        sslmode="verify-ca",
        caching_disabled=True,
        origin_connection_limit=eff_conn_limit,
    )
    hd_id = str(created["id"])

    # F9: Record IN_PROGRESS + created hyperdrive_id immediately so ID is never lost!
    in_prog = {
        **existing_rcpt,
        "command": "connect",
        "status": "IN_PROGRESS",
        "timestamp": _utc_now_iso(rt.now_fn()),
        "instance": inst,
        "database": FORMAL_DB,
        "worker_role": worker_role,
        "wei_go": go_recorded,
        "hyperdrive_id": hd_id,
        "hyperdrive_name": hyperdrive_name,
        "origin_connection_limit": eff_conn_limit,
    }
    _save_receipt_if_path(receipt_path, in_prog, v)

    try:
        readback = cf_client.get_hyperdrive_config(hd_id)
        verify_hyperdrive_readback(
            readback,
            expected_db=FORMAL_DB,
            expected_user=worker_role,
            expected_ca_cert_id=cf_ca_cert_id,
            expected_client_cert_id=cf_client_cert_id,
            max_origin_connection_limit=int(role_spec["conn_limit"]),
        )
        probe_result = run_temp_probe_worker(
            rt,
            cf_client,
            hyperdrive_id=hd_id,
            probe_worker_name=probe_worker_name,
            probe_url=probe_url,
            expect_success=True,
            vault=v,
        )
    except Exception as conn_exc:
        # F9 + Rule 6: Delete created Hyperdrive AND automatically run `close`!
        hd_deleted = False
        try:
            cf_client.delete_hyperdrive_config(hd_id)
            hd_deleted = True
        except Exception:
            hd_deleted = False

        safe_reason = sanitize_output_text(str(conn_exc), v.values())
        close_receipt = cmd_close(
            rt,
            instance=inst,
            cf_client=cf_client,
            worker_role=worker_role,
            worker_password=worker_password,
            cf_ca_cert_id=cf_ca_cert_id,
            cf_client_cert_id=cf_client_cert_id,
            pg_spec=pg_spec,
            controller_proxy_port=controller_proxy_port,
            receipt_path=None,
            vault=v,
            print_recovery_on_failure=True,
        )
        fail_doc = {
            **existing_rcpt,
            "command": "connect",
            "status": "CONNECT_FAILED_ROLLED_BACK",
            "timestamp": _utc_now_iso(rt.now_fn()),
            "instance": inst,
            "wei_go": go_recorded,
            "failed_hyperdrive_id": hd_id,
            "failed_hyperdrive_deleted": hd_deleted,
            "failure_reason": safe_reason,
            "auto_close": close_receipt,
        }
        _save_receipt_if_path(receipt_path, fail_doc, v)
        raise WorkerPathError(
            f"CONNECT_ROLLED_BACK: {safe_reason}",
            exit_code=EXIT_OPEN_ROLLED_BACK,
            receipt=fail_doc,
        ) from None

    receipt: dict[str, Any] = {
        **existing_rcpt,
        "command": "connect",
        "status": "CONNECT_OK",
        "timestamp": _utc_now_iso(rt.now_fn()),
        "instance": inst,
        "database": FORMAL_DB,
        "worker_role": worker_role,
        "wei_go": go_recorded,
        "hyperdrive_id": hd_id,
        "hyperdrive_name": hyperdrive_name,
        "origin_connection_limit": eff_conn_limit,
        "caching_disabled": True,
        "sslmode": "verify-ca",
        "cf_ca_cert_id": cf_ca_cert_id,
        "cf_client_cert_id": cf_client_cert_id,
        "probe_worker": probe_result,
    }
    return _save_receipt_if_path(receipt_path, receipt, v)


def cmd_rotate(
    rt: WorkerPathRuntime,
    *,
    cf_client: CloudflareApiClient,
    receipt_path: Path,
    instance: str = FORMAL_INSTANCE,
    worker_role: str | None = None,
    new_cert_common_name: str | None = None,
    probe_worker_name: str | None = None,
    probe_url: str | None = None,
    delete_retries: int = 3,
    delete_backoff_sec: float = 2.0,
    resume_cleanup_only: bool = False,
    warn_days: int = DEFAULT_EXPIRY_WARN_DAYS,
    discord_webhook_url: str | None = None,
    kv_namespace_id: str | None = None,
    vault: SecretVault | None = None,
) -> dict[str, Any]:
    """`rotate` (F1, F4, F9, Rule 7): Zero-downtime rotation verified from Cloudflare via temp probe
    Worker (0 Mac direct PG calls!), INT/TERM/HUP rollback, incremental receipts, 1476 retry & resume."""
    v = vault if vault is not None else SecretVault()
    inst = assert_allowlisted_instance(instance)
    prev_rcpt = load_receipt(receipt_path)

    # First, drain any previously pending Cloudflare cert deletions (Rule 7 resume).
    existing_pending = list(prev_rcpt.get("pending_cf_cert_deletions") or [])
    still_pending: list[dict[str, Any]] = []
    drained_ids: list[str] = []
    for item in existing_pending:
        cid = str(item.get("cert_id") if isinstance(item, Mapping) else item).strip()
        if not cid:
            continue
        res = delete_cf_cert_with_1476_retry(
            cf_client,
            cid,
            max_retries=delete_retries,
            backoff_sec=delete_backoff_sec,
            sleep_fn=rt.sleep_fn,
            now_fn=rt.now_fn,
        )
        if res.get("deleted"):
            drained_ids.append(cid)
        else:
            still_pending.append(res)

    if resume_cleanup_only:
        updated = {
            **prev_rcpt,
            "command": "rotate",
            "status": "CLEANUP_OK" if not still_pending else "CLEANUP_STILL_PENDING_1476",
            "timestamp": _utc_now_iso(rt.now_fn()),
            "drained_cf_cert_ids": drained_ids,
            "pending_cf_cert_deletions": still_pending,
        }
        return atomic_write_receipt(receipt_path, updated, v)

    role = worker_role or str(prev_rcpt.get("worker_role") or "")
    role_spec = validate_worker_role(role)
    old_cn = str(prev_rcpt.get("cert_common_name") or "").strip()
    old_cf_cert_id = str(prev_rcpt.get("cf_client_cert_id") or "").strip()
    ca_cert_id = str(prev_rcpt.get("cf_ca_cert_id") or "").strip()
    hd_id = str(prev_rcpt.get("hyperdrive_id") or "").strip()
    if not old_cn or not old_cf_cert_id or not ca_cert_id or not hd_id:
        raise WorkerPathError(
            "REFUSED: receipt missing required fields (cert_common_name, cf_client_cert_id, cf_ca_cert_id, hyperdrive_id)",
            exit_code=EXIT_REFUSED,
        )
    validate_probe_bundle_ready(rt.probe_dir, require_node_modules=rt.require_probe_node_modules)
    if rt.wrangler_runner is None:
        resolve_wrangler_bin(explicit_bin=str(rt.wrangler_bin) if rt.wrangler_bin else None)

    desc = describe_instance(rt, inst, v)
    _, server_ca_exp = extract_server_ca(desc)

    new_cn = new_cert_common_name or f"{CERT_COMMON_NAME_PREFIX}{rt.now_fn().strftime('%Y%m%d%H%M%S')}"
    if new_cn == old_cn:
        raise WorkerPathError("REFUSED: new cert common name must differ from old cert common name", exit_code=EXIT_REFUSED)

    # F9: Intercept INT, TERM, HUP during rotate so Hyperdrive rolls back to old cert and records new IDs!
    prev_handlers: dict[int, Any] = {}
    handlers_installed = False

    def _on_signal(signum: int, _frame: Any) -> None:
        raise OperationInterruptedError(signum)

    if rt.install_signal_handlers:
        try:
            for sig in _INTERCEPTED_SIGNALS:
                prev_handlers[sig] = signal.getsignal(sig)
                signal.signal(sig, _on_signal)
            handlers_installed = True
        except ValueError:
            handlers_installed = False

    new_cert_issued = False
    new_cf_cert_id: str | None = None
    swapped = False
    eff_conn_limit = int(prev_rcpt.get("origin_connection_limit") or role_spec["conn_limit"])

    try:
        # Step 1: Issue NEW Cloud SQL client cert (old cert remains valid concurrently!).
        new_cert = issue_client_cert(rt, instance=inst, common_name=new_cn, vault=v)
        new_cert_issued = True
        atomic_write_receipt(
            receipt_path,
            {
                **prev_rcpt,
                "command": "rotate",
                "status": "IN_PROGRESS",
                "timestamp": _utc_now_iso(rt.now_fn()),
                "rotate_in_progress": {"new_cert_common_name": new_cn},
            },
            v,
        )

        # Step 2: Upload NEW cert + key to Cloudflare via JSON body.
        uploaded = cf_client.upload_mtls_certificate(
            name=f"{inst}-client-{new_cn}",
            certificate_pem=new_cert["cert_pem"],
            private_key_pem=new_cert["private_key_pem"],
            ca=False,
        )
        new_cf_cert_id = str(uploaded["id"])
        atomic_write_receipt(
            receipt_path,
            {
                **prev_rcpt,
                "command": "rotate",
                "status": "IN_PROGRESS",
                "timestamp": _utc_now_iso(rt.now_fn()),
                "rotate_in_progress": {"new_cert_common_name": new_cn, "new_cf_cert_id": new_cf_cert_id},
            },
            v,
        )

        # Step 3: Swap Hyperdrive onto NEW cert + readback + Cloudflare-origin probe Worker verification!
        cf_client.patch_hyperdrive_mtls(
            hd_id,
            ca_certificate_id=ca_cert_id,
            mtls_certificate_id=new_cf_cert_id,
            sslmode="verify-ca",
            caching_disabled=True,
            origin_connection_limit=eff_conn_limit,
        )
        swapped = True
        hd_rb = cf_client.get_hyperdrive_config(hd_id)
        verify_hyperdrive_readback(
            hd_rb,
            expected_db=FORMAL_DB,
            expected_user=role,
            expected_ca_cert_id=ca_cert_id,
            expected_client_cert_id=new_cf_cert_id,
            max_origin_connection_limit=int(role_spec["conn_limit"]),
        )

        # F1: Verify from Cloudflare through swapped Hyperdrive (NO Mac direct PG probe!).
        probe_result = run_temp_probe_worker(
            rt,
            cf_client,
            hyperdrive_id=hd_id,
            probe_worker_name=probe_worker_name,
            probe_url=probe_url,
            expect_success=True,
            vault=v,
        )
    except Exception as rot_exc:
        is_interrupted = isinstance(rot_exc, OperationInterruptedError)
        if handlers_installed:
            for sig in _INTERCEPTED_SIGNALS:
                signal.signal(sig, signal.SIG_IGN)

        # Roll back Hyperdrive to old cert so zero downtime is preserved!
        if swapped:
            try:
                cf_client.patch_hyperdrive_mtls(
                    hd_id,
                    ca_certificate_id=ca_cert_id,
                    mtls_certificate_id=old_cf_cert_id,
                    sslmode="verify-ca",
                    caching_disabled=True,
                    origin_connection_limit=eff_conn_limit,
                )
            except Exception:
                pass
        if new_cert_issued:
            try:
                rt.run_gcloud(
                    ["sql", "ssl", "client-certs", "delete", new_cn, f"--instance={inst}", "--quiet"],
                    "sql ssl client-certs delete (rollback new)",
                    vault=v,
                )
            except Exception:
                pass
        new_cf_del: dict[str, Any] | None = None
        if new_cf_cert_id:
            try:
                new_cf_del = delete_cf_cert_with_1476_retry(
                    cf_client,
                    new_cf_cert_id,
                    max_retries=1,
                    backoff_sec=0.0,
                    sleep_fn=rt.sleep_fn,
                    now_fn=rt.now_fn,
                )
                if new_cf_del.get("pending"):
                    still_pending.append(new_cf_del)
            except Exception:
                still_pending.append({"cert_id": new_cf_cert_id, "deleted": False, "pending": True, "reason": "rollback_cleanup_failed"})

        # F9: Keep old cert as active in receipt AND record rolled-back new cert IDs!
        rollback_doc = {
            **prev_rcpt,
            "command": "rotate",
            "status": "ROTATE_INTERRUPTED_ROLLED_BACK" if is_interrupted else "ROTATE_FAILED_ROLLED_BACK",
            "timestamp": _utc_now_iso(rt.now_fn()),
            "failure_reason": sanitize_output_text(str(rot_exc), v.values()),
            "rolled_back_new_cert": {
                "new_cert_common_name": new_cn if new_cert_issued else None,
                "new_cf_cert_id": new_cf_cert_id,
                "cf_cert_delete": new_cf_del,
            },
            "pending_cf_cert_deletions": still_pending,
        }
        atomic_write_receipt(receipt_path, rollback_doc, v)

        if handlers_installed:
            for sig, prev in prev_handlers.items():
                if prev is not None:
                    signal.signal(sig, prev)
        raise

    # Step 4: Verification passed -> mask signals during final revoke + receipt commit so state stays atomic.
    if handlers_installed:
        for sig in _INTERCEPTED_SIGNALS:
            signal.signal(sig, signal.SIG_IGN)
    try:
        rt.run_gcloud(
            ["sql", "ssl", "client-certs", "delete", old_cn, f"--instance={inst}", "--quiet"],
            "sql ssl client-certs delete (old)",
            vault=v,
        )

        expiry_eval = evaluate_cert_expiry(new_cert["expiration_time"], now=rt.now_fn(), warn_days=warn_days)

        # F9: Persist newly active cert receipt BEFORE attempting old CF cert delete or expiry alert!
        base_receipt: dict[str, Any] = {
            **prev_rcpt,
            "command": "rotate",
            "status": "ROTATE_OK_PENDING_CF_CERT_CLEANUP",
            "rotation_succeeded": True,
            "timestamp": _utc_now_iso(rt.now_fn()),
            "instance": inst,
            "database": FORMAL_DB,
            "worker_role": role,
            "cert_common_name": new_cn,
            "cert_sha1_fingerprint": new_cert["sha1_fingerprint"],
            "cert_expires_at": expiry_eval["cert_expires_at"],
            "server_ca_expires_at": server_ca_exp,
            "cf_ca_cert_id": ca_cert_id,
            "cf_client_cert_id": new_cf_cert_id,
            "hyperdrive_id": hd_id,
            "origin_connection_limit": eff_conn_limit,
            "rotated_from": {
                "cert_common_name": old_cn,
                "cf_client_cert_id": old_cf_cert_id,
                "cloudsql_revoked": True,
                "cf_cert_delete": {"cert_id": old_cf_cert_id, "deleted": False, "pending": True},
            },
            "drained_cf_cert_ids": drained_ids,
            "pending_cf_cert_deletions": [*still_pending, {"cert_id": old_cf_cert_id, "deleted": False, "pending": True}],
            "probe_worker": probe_result,
        }
        base_receipt.pop("rotate_in_progress", None)
        atomic_write_receipt(receipt_path, base_receipt, v)

        old_cf_delete = delete_cf_cert_with_1476_retry(
            cf_client,
            old_cf_cert_id,
            max_retries=delete_retries,
            backoff_sec=delete_backoff_sec,
            sleep_fn=rt.sleep_fn,
            now_fn=rt.now_fn,
        )
        if old_cf_delete.get("pending"):
            still_pending.append(old_cf_delete)

        receipt: dict[str, Any] = {
            **base_receipt,
            "status": "ROTATE_OK_PENDING_CF_CERT_CLEANUP" if still_pending else "ROTATE_OK",
            "rotated_from": {
                "cert_common_name": old_cn,
                "cf_client_cert_id": old_cf_cert_id,
                "cloudsql_revoked": True,
                "cf_cert_delete": old_cf_delete,
            },
            "pending_cf_cert_deletions": still_pending,
        }
        # Persist updated receipt BEFORE best-effort alert (F9: alert failure NEVER loses receipt or fails rotate!).
        receipt = atomic_write_receipt(receipt_path, receipt, v)

        alert_result = dispatch_cert_expiry_alert(
            expiry_eval,
            instance=inst,
            cert_common_name=new_cn,
            discord_webhook_url=discord_webhook_url,
            kv_client=cf_client,
            kv_namespace_id=kv_namespace_id,
            http_post=rt.http_post,
            vault=v,
            best_effort=True,
        )
        receipt["expiry_alert"] = alert_result
        return atomic_write_receipt(receipt_path, receipt, v)
    finally:
        if handlers_installed:
            for sig, prev in prev_handlers.items():
                if prev is not None:
                    signal.signal(sig, prev)


# ---------------------------------------------------------------------------
# CLI Argument Parser & Entrypoint (F6 Gates on ALL 5 Mutating Subcommands)
# ---------------------------------------------------------------------------
def _build_cf_client_from_env(
    rt: WorkerPathRuntime,
    vault: SecretVault,
    env: Mapping[str, str],
) -> CloudflareApiClient:
    account_id = (env.get("CLOUDFLARE_ACCOUNT_ID") or "").strip()
    api_token = (env.get("CLOUDFLARE_API_TOKEN") or "").strip()
    if not account_id or not api_token:
        raise WorkerPathError(
            "REFUSED: CLOUDFLARE_ACCOUNT_ID and CLOUDFLARE_API_TOKEN env vars are required (never pass tokens in argv)",
            exit_code=EXIT_REFUSED,
        )
    return CloudflareApiClient(
        account_id=account_id,
        api_token=api_token,
        http_request=rt.cf_http_request,
        vault=vault,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="worker-path",
        description="Formal Cloud SQL Worker path setup, recovery, and cert rotation CLI (Card #978 r2).",
    )
    sub = parser.add_subparsers(dest="subcommand", required=True)

    def _add_common(p: argparse.ArgumentParser, *, default_role: str | None = "sv_trade", mutating: bool = False) -> None:
        fpc.add_formal_target_args(p)
        p.add_argument("--worker-role", default=default_role, help="Dedicated Worker PG role (sv_trade or sv_worker_bg).")
        p.add_argument("--receipt", default=None, help="Path to sanitized JSON receipt file.")
        p.add_argument("--warn-days", type=int, default=DEFAULT_EXPIRY_WARN_DAYS, help="Cert expiry warning threshold (days).")
        p.add_argument("--wrangler-bin", default=None, help="Explicit path to wrangler executable (default: worker/node_modules/.bin/wrangler).")
        if mutating:
            p.add_argument("--execute", action="store_true", help="Required explicit execution confirmation gate (F6).")

    # 1. plan (strictly 100% read-only; 0 KV/Discord writes!)
    p_plan = sub.add_parser("plan", help="Strictly read-only plan of current Cloud SQL settings, 3 target fields, and budget.")
    _add_common(p_plan, default_role="sv_trade", mutating=False)
    p_plan.add_argument("--cf-ips-url", default=CF_IPV4_TEXT_URL, help="Official Cloudflare IPv4 URL.")
    p_plan.add_argument("--grant-schemas", default="learning", help="Comma-separated allowlisted domain schemas.")
    p_plan.add_argument("--hyperdrive-pool", type=int, default=DEFAULT_HYPERDRIVE_POOL)
    p_plan.add_argument("--controller-conns", type=int, default=DEFAULT_CONTROLLER_CONNS)
    p_plan.add_argument("--m1c-reserve", type=int, default=DEFAULT_M1C_RESERVE)
    p_plan.add_argument("--max-connections", type=int, default=DEFAULT_MAX_CONNECTIONS)

    # 2. check-expiry (S2/S3: dedicated expiry check & existing alert dispatcher)
    p_exp = sub.add_parser("check-expiry", help="Evaluate receipt cert expiry and dispatch existing Discord/KV alert (0 D1 tables).")
    _add_common(p_exp, default_role=None, mutating=False)
    p_exp.add_argument("--kv-namespace-id", default=None, help="Optional existing monitoring KV namespace ID.")

    # 3. prepare
    p_prep = sub.add_parser("prepare", help="Enable worker role LOGIN (SCRAM-SHA-256), issue client cert, upload to Cloudflare (no network change).")
    _add_common(p_prep, default_role="sv_trade", mutating=True)
    p_prep.add_argument("--cert-common-name", default=None)
    p_prep.add_argument("--grant-schemas", default="learning")
    p_prep.add_argument("--hyperdrive-pool", type=int, default=DEFAULT_HYPERDRIVE_POOL)
    p_prep.add_argument("--controller-conns", type=int, default=DEFAULT_CONTROLLER_CONNS)
    p_prep.add_argument("--m1c-reserve", type=int, default=DEFAULT_M1C_RESERVE)
    p_prep.add_argument("--kv-namespace-id", default=None)

    # 4. open (F1/F2: NO --client-cert-file or --client-key-file! F6: requires --formal-target --execute --go)
    p_open = sub.add_parser("open", help="Preflight + atomic async 3-field patch + Cloudflare 3-probe + 2 connector checks + auto-close.")
    _add_common(p_open, default_role="sv_trade", mutating=True)
    p_open.add_argument("--go", dest="wei_go", default=None, help="Required verbatim Wei approval text (F6).")
    p_open.add_argument("--cf-ips-url", default=CF_IPV4_TEXT_URL)
    p_open.add_argument("--controller-proxy-port", type=int, default=None, help="Local cloud-sql-proxy port for controller SA IAM check (defaults to --formal-proxy-port).")

    # 5. connect (F6: requires --formal-target --execute --go; S1: --origin-connection-limit)
    p_conn = sub.add_parser("connect", help="Create formal Hyperdrive via CF REST API JSON body + readback + temp probe Worker.")
    _add_common(p_conn, default_role=None, mutating=True)
    p_conn.add_argument("--go", dest="wei_go", default=None, help="Required verbatim Wei approval text (F6).")
    p_conn.add_argument("--hyperdrive-name", default=DEFAULT_HYPERDRIVE_NAME)
    p_conn.add_argument("--origin-connection-limit", type=int, default=None)
    p_conn.add_argument("--cf-ca-cert-id", default=None)
    p_conn.add_argument("--cf-client-cert-id", default=None)
    p_conn.add_argument("--probe-url", default=None)
    p_conn.add_argument("--controller-proxy-port", type=int, default=None)

    # 6. close (F1/F2: NO --client-cert-file or --client-key-file! F6: requires --formal-target --execute; S5: --disable-worker-login)
    p_close = sub.add_parser("close", help="Recovery: wait pending ops, clear authorizedNetworks, connectorEnforcement=REQUIRED, keep sslMode.")
    _add_common(p_close, default_role=None, mutating=True)
    p_close.add_argument("--disable-worker-login", action="store_true", help="Also set worker role back to NOLOGIN (S5).")
    p_close.add_argument("--controller-proxy-port", type=int, default=None)

    # 7. rotate (F6: requires --formal-target --execute)
    p_rot = sub.add_parser("rotate", help="Zero-downtime client cert rotation + 1476 retry & resumable cleanup.")
    _add_common(p_rot, default_role=None, mutating=True)
    p_rot.add_argument("--new-cert-common-name", default=None)
    p_rot.add_argument("--probe-url", default=None)
    p_rot.add_argument("--delete-retries", type=int, default=3)
    p_rot.add_argument("--delete-backoff-sec", type=float, default=2.0)
    p_rot.add_argument("--resume-cleanup-only", action="store_true")
    p_rot.add_argument("--kv-namespace-id", default=None)

    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    runtime: WorkerPathRuntime | None = None,
    env: Mapping[str, str] | None = None,
) -> int:
    rt = runtime if runtime is not None else WorkerPathRuntime()
    env_map = os.environ if env is None else env
    vault = SecretVault()
    parser = build_parser()

    try:
        args = parser.parse_args(list(argv) if argv is not None else None)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else EXIT_REFUSED

    discord_webhook = (env_map.get("DISCORD_WEBHOOK_URL") or "").strip() or None
    if discord_webhook:
        vault.add(discord_webhook)
    if getattr(args, "wrangler_bin", None):
        rt.wrangler_bin = Path(args.wrangler_bin)

    cmd = args.subcommand
    mutating_cmds = {"prepare", "open", "connect", "close", "rotate"}

    try:
        # F6: Enforce explicit confirmation gates BEFORE ANY cloud call!
        if cmd in mutating_cmds:
            if not getattr(args, "execute", False):
                raise WorkerPathError(
                    f"REFUSED: `{cmd}` is a mutating formal operation and requires --execute (0 cloud calls made)",
                    exit_code=EXIT_REFUSED,
                    error_class="missing_execute_flag",
                )
            if not getattr(args, "formal_target", False):
                raise WorkerPathError(
                    f"REFUSED: `{cmd}` requires --formal-target --formal-instance {FORMAL_INSTANCE} "
                    f"--formal-db {FORMAL_DB} --formal-proxy-port <port> (0 cloud calls made)",
                    exit_code=EXIT_REFUSED,
                    error_class="missing_formal_target",
                )
        if cmd in ("open", "connect"):
            assert_wei_go_text(getattr(args, "wei_go", None), cmd)

        # Enforce strict formal vs PG_DSN mutual exclusion whenever formal flags are present or required.
        needs_pg = cmd in mutating_cmds
        pg_spec: fpc.PgConnSpec | None = None
        if fpc.has_any_formal_flag(args) or needs_pg:
            pg_spec = fpc.resolve_cli_pg_target(
                args,
                env=env_map,
                require_connection=needs_pg,
                formal_resolver=rt.formal_resolver,
            )
            if pg_spec is not None:
                for sec in pg_spec.secrets:
                    vault.add(sec)

        inst = assert_allowlisted_instance(getattr(args, "formal_instance", None))
        rcpt_path = Path(args.receipt) if args.receipt else None

        if cmd == "plan":
            schemas = [s.strip() for s in args.grant_schemas.split(",") if s.strip()]
            out = cmd_plan(
                rt,
                instance=inst,
                worker_role=args.worker_role,
                grant_schemas=schemas,
                hyperdrive_pool=args.hyperdrive_pool,
                controller_conns=args.controller_conns,
                m1c_reserve=args.m1c_reserve,
                max_connections=args.max_connections,
                cf_ips_url=args.cf_ips_url,
                receipt_path=rcpt_path,
                warn_days=args.warn_days,
                vault=vault,
            )
            sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False) + "\n")
            return EXIT_OK

        if cmd == "check-expiry":
            if rcpt_path is None:
                raise WorkerPathError("REFUSED: --receipt is required for check-expiry", exit_code=EXIT_REFUSED)
            cf_cli = None
            if args.kv_namespace_id:
                cf_cli = _build_cf_client_from_env(rt, vault, env_map)
            out = cmd_check_expiry(
                rt,
                receipt_path=rcpt_path,
                instance=inst,
                warn_days=args.warn_days,
                discord_webhook_url=discord_webhook,
                cf_client=cf_cli,
                kv_namespace_id=args.kv_namespace_id,
                vault=vault,
            )
            sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False) + "\n")
            return EXIT_OK

        if cmd == "prepare":
            assert pg_spec is not None
            cf_cli = _build_cf_client_from_env(rt, vault, env_map)
            schemas = [s.strip() for s in args.grant_schemas.split(",") if s.strip()]
            out = cmd_prepare(
                rt,
                cf_client=cf_cli,
                pg_spec=pg_spec,
                instance=inst,
                worker_role=args.worker_role,
                grant_schemas=schemas,
                cert_common_name=args.cert_common_name,
                hyperdrive_pool=args.hyperdrive_pool,
                controller_conns=args.controller_conns,
                m1c_reserve=args.m1c_reserve,
                receipt_path=rcpt_path,
                warn_days=args.warn_days,
                discord_webhook_url=discord_webhook,
                kv_namespace_id=args.kv_namespace_id,
                vault=vault,
            )
            sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False) + "\n")
            return EXIT_OK

        if cmd == "open":
            assert pg_spec is not None
            if rcpt_path is None:
                raise WorkerPathError("REFUSED: --receipt (from prepare) is required for open", exit_code=EXIT_REFUSED)
            cf_cli = _build_cf_client_from_env(rt, vault, env_map)
            role_spec = validate_worker_role(args.worker_role)
            worker_pw = read_secret_from_gcp(rt, str(role_spec["pass_secret"]), vault)
            ctrl_port = int(args.controller_proxy_port or args.formal_proxy_port)
            out = cmd_open(
                rt,
                cf_client=cf_cli,
                pg_spec=pg_spec,
                prepare_receipt_path=rcpt_path,
                wei_go=str(args.wei_go),
                worker_role=args.worker_role,
                worker_password=worker_pw,
                controller_proxy_port=ctrl_port,
                instance=inst,
                cf_ips_url=args.cf_ips_url,
                receipt_path=rcpt_path,
                vault=vault,
            )
            sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False) + "\n")
            return EXIT_OK

        if cmd == "connect":
            cf_cli = _build_cf_client_from_env(rt, vault, env_map)
            prev = load_receipt(rcpt_path) if (rcpt_path is not None and rcpt_path.is_file()) else {}
            eff_role = args.worker_role or str(prev.get("worker_role") or "sv_trade")
            role_spec = validate_worker_role(eff_role)
            worker_pw = read_secret_from_gcp(rt, str(role_spec["pass_secret"]), vault)
            ca_id = args.cf_ca_cert_id or prev.get("cf_ca_cert_id")
            cl_id = args.cf_client_cert_id or prev.get("cf_client_cert_id")
            ctrl_port = int(args.controller_proxy_port or args.formal_proxy_port)
            out = cmd_connect(
                rt,
                cf_client=cf_cli,
                wei_go=str(args.wei_go),
                instance=inst,
                worker_role=eff_role,
                worker_password=worker_pw,
                cf_ca_cert_id=str(ca_id or ""),
                cf_client_cert_id=str(cl_id or ""),
                hyperdrive_name=args.hyperdrive_name,
                origin_connection_limit=args.origin_connection_limit,
                probe_url=args.probe_url,
                pg_spec=pg_spec,
                controller_proxy_port=ctrl_port,
                receipt_path=rcpt_path,
                vault=vault,
            )
            sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False) + "\n")
            return EXIT_OK

        if cmd == "close":
            prev = load_receipt(rcpt_path) if (rcpt_path is not None and rcpt_path.is_file()) else {}
            eff_role = args.worker_role or str(prev.get("worker_role") or "sv_trade")
            cf_cli = None
            ca_id = prev.get("cf_ca_cert_id")
            cl_id = prev.get("cf_client_cert_id")
            worker_pw = None
            if ca_id and cl_id and env_map.get("CLOUDFLARE_ACCOUNT_ID") and env_map.get("CLOUDFLARE_API_TOKEN"):
                cf_cli = _build_cf_client_from_env(rt, vault, env_map)
                role_spec = validate_worker_role(eff_role)
                worker_pw = read_secret_from_gcp(rt, str(role_spec["pass_secret"]), vault)
            ctrl_port = int(args.controller_proxy_port or args.formal_proxy_port)
            out = cmd_close(
                rt,
                instance=inst,
                cf_client=cf_cli,
                worker_role=eff_role,
                worker_password=worker_pw,
                cf_ca_cert_id=str(ca_id) if ca_id else None,
                cf_client_cert_id=str(cl_id) if cl_id else None,
                pg_spec=pg_spec,
                controller_proxy_port=ctrl_port,
                disable_worker_login=bool(args.disable_worker_login),
                receipt_path=rcpt_path,
                vault=vault,
            )
            sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False) + "\n")
            return EXIT_OK

        if cmd == "rotate":
            if rcpt_path is None:
                raise WorkerPathError("REFUSED: --receipt is required for rotate", exit_code=EXIT_REFUSED)
            cf_cli = _build_cf_client_from_env(rt, vault, env_map)
            out = cmd_rotate(
                rt,
                cf_client=cf_cli,
                receipt_path=rcpt_path,
                instance=inst,
                worker_role=args.worker_role if args.worker_role else None,
                new_cert_common_name=args.new_cert_common_name,
                probe_url=args.probe_url,
                delete_retries=args.delete_retries,
                delete_backoff_sec=args.delete_backoff_sec,
                resume_cleanup_only=bool(args.resume_cleanup_only),
                warn_days=args.warn_days,
                discord_webhook_url=discord_webhook,
                kv_namespace_id=args.kv_namespace_id,
                vault=vault,
            )
            sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False) + "\n")
            return EXIT_OK

        raise WorkerPathError(f"REFUSED: unknown subcommand {cmd!r}", exit_code=EXIT_REFUSED)

    except WorkerPathError as exc:
        sys.stderr.write(sanitize_output_text(str(exc), vault.values()) + "\n")
        return exc.exit_code
    except RuntimeError as exc:
        msg = sanitize_output_text(str(exc), vault.values())
        sys.stderr.write(msg + "\n")
        return EXIT_REFUSED if "REFUSED:" in msg else EXIT_ERROR
    except Exception as exc:
        sys.stderr.write(sanitize_output_text(f"ERROR: {type(exc).__name__}: {exc}", vault.values()) + "\n")
        return EXIT_ERROR


if __name__ == "__main__":
    raise SystemExit(main())
