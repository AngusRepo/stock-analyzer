#!/usr/bin/env python3
"""Card #978 (r3): Formal Cloud SQL Worker Path Setup, Recovery, and Cert Rotation CLI.

Source SPEC: `output/cloudsql-worker-path-20261226/SPEC.md`
CR Alignment: Addresses PR #933 r1 (F1-F10, S1-S5) and r2 (R1-R7, S1-S3).

Subcommands (shared formal login via `formal_pg_conn.py`; M1-c executes):
  - `plan`         : Strictly 100% read-only (0 Cloud SQL, 0 Cloudflare, 0 KV, 0 Discord writes).
  - `check-expiry` : Read-only on Cloud SQL. Evaluates receipt cert expiry against the 30-day
                     threshold and dispatches to existing Discord operator webhook and/or
                     existing monitoring KV key (`cloudsql:worker_path:cert_expiry:v1`, 0 new
                     D1 tables).
  - `prepare`      : Requires `--formal-target` + `--execute` + `--go "<Wei approval>"` (issuing certs
                     may trigger Cloud SQL auto-restart). Fail-closed W4 guard (Card #990): refuses
                     with `EXIT_REFUSED` (2) before ANY PG/cert/receipt mutation if W4 is active
                     (`sv_mirror.applied_sql_v1` contains `roles_w4.sql`/`grants_w4.sql` OR `pg_roles`
                     contains `sv_gateway`/`sv_m1c_ops` OR W4 check errors), and embeds a SQL-level
                     `DO $$` W4 guard before `ALTER ROLE`/`REVOKE`/`GRANT`. Refuses overwriting an
                     existing receipt with active certs unless `--replace-existing-certs` is passed (R6).
                     Order: read-only & secret checks -> W4 guard + PG role LOGIN + local SCRAM-SHA-256
                     (F3) + minimal DML grants -> issue client cert -> upload CA + client cert
                     -> best-effort Hyperdrive mTLS bind enable (S1). Zero network patches.
  - `open`         : Requires `--formal-target` + `--execute` + `--go "<Wei approval>"`.
                     Accepts `PREPARE_OK`, `ROLLED_BACK`, and `CLOSE_OK*` receipts (R6) if certs
                     are unexpired & still on Cloudflare. Preflight checks RUNNABLE, 0 pending
                     ops, currently closed, 0 residual temp probe Workers/Hyperdrives (S2),
                     wrangler + probe deps ready, CF certs readable, both connectors OK, valid
                     CF IPv4 list. Atomic async patch -> full settings diff -> Cloudflare 3-probe
                     (handles creation-time 2013 & cert rejection per R4; retries 401 per R5) +
                     2 connector checks -> auto-close on any failure or INT/TERM/HUP (R2).
  - `connect`      : Requires `--formal-target` + `--execute` + `--go "<Wei approval>"`.
                     Creates formal Hyperdrive via CF REST API JSON body with `caching.disabled=true`,
                     `sslmode=verify-ca`, mTLS certs, and safe default `origin_connection_limit`
                     (20 for `sv_trade`, 12 for `sv_worker_bg`, headroom below role limit, S3).
                     Intercepts INT/TERM/HUP (R2); on failure deletes Hyperdrive + auto-closes.
  - `close`        : Requires `--formal-target` + `--execute`. ALWAYS sends close patch + readback
                     FIRST BEFORE reading receipt, secrets, or opening PG connections (R1)! Even
                     if pending-ops listing fails, still sends close patch with retry. Preserves
                     all existing receipt fields (R6). Post-close verification strictly accepts
                     ONLY DB-unreachable errors (401/CF API errors -> `EXIT_CLOSE_UNVERIFIED` 5,
                     R5). Supports `--disable-worker-login` (S5).
  - `rotate`       : Requires `--formal-target` + `--execute`. Zero-downtime rotation: records new
                     cert name BEFORE create, marks `swapped_possible` BEFORE Hyperdrive PATCH,
                     verifies from Cloudflare, THEN revokes old cert and disables mTLS binding
                     (S1) before deleting old CF cert (1476 bounded retry + resume). On rollback,
                     reads back Hyperdrive to CONFIRM old cert BEFORE revoking new cert; if
                     rollback unconfirmed, keeps BOTH certs and exits `EXIT_ROTATE_ROLLBACK_FAILED`
                     (6) with safe operator next steps (R3).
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
# Exit Codes (strictly distinct per failure / recovery class)
# ---------------------------------------------------------------------------
EXIT_OK = 0
EXIT_ERROR = 1
EXIT_REFUSED = 2
EXIT_OPEN_ROLLED_BACK = 3
EXIT_CLOSE_FAILED = 4
EXIT_CLOSE_UNVERIFIED = 5
EXIT_ROTATE_ROLLBACK_FAILED = 6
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
CF_INVALID_DB_CREDENTIALS_CODE = 2013

DEFAULT_HYPERDRIVE_NAME = "stockvision-pg-formal-worker"
TEMP_HYPERDRIVE_PREFIX = "stockvision-worker-path-probe-hd-"
PROBE_WORKER_PREFIX = "stockvision-worker-path-probe-"
CERT_COMMON_NAME_PREFIX = "sv-worker-"
CONTROLLER_SA_PREFIX = "stockvision-ml-controller"
SQLSERVICE_LOGIN_SCOPE = "https://www.googleapis.com/auth/sqlservice.login"

DEFAULT_OPERATION_WAIT_TIMEOUT_SEC = 900
DEFAULT_CLOSE_PATCH_RETRIES = 3
DEFAULT_READBACK_RETRIES = 3
DEFAULT_PROBE_RETRY_TIMEOUT_SEC = 60.0
DEFAULT_PROBE_RETRY_INTERVAL_SEC = 2.0
# Keep the old client cert valid this long after the swap is verified, so Hyperdrive locations that
# still use the previous config can keep opening new connections.
DEFAULT_ROTATE_SETTLE_SEC = 120.0
# Cloudflare's published IPv4 ranges are /13 at the widest and ~1.5M addresses in total.
MIN_CF_CIDR_PREFIXLEN = 12
MAX_CF_CIDR_TOTAL_ADDRESSES = 2**22

RESTART_RISK_NOTE = (
    "RESTART_RISK: Google documents that changing sslMode needs no restart, but client certificate changes "
    "(`prepare` / `rotate`) may restart the instance automatically and drop every connection. "
    "Run only after market close or on a holiday, with no pipeline job running."
)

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
SAFE_ROTATE_ROLLBACK_NEXT_STEPS = (
    "BOTH old and new client certs were preserved so live traffic is NOT severed. "
    "Inspect Hyperdrive active mTLS cert ID via Cloudflare API, manually PATCH Hyperdrive back to the old cert ID "
    "(or complete verification on the new cert ID), and only revoke the unused cert after readback confirms."
)

# Rule 4 + S3: Dedicated worker roles aligned with scripts/cloudsql/roles.sql.
# S3: Default Hyperdrive origin_connection_limit is 20 (below 25) / 12 (below 15) for soft-limit headroom.
ALLOWED_WORKER_ROLES: dict[str, dict[str, Any]] = {
    "sv_trade": {
        "conn_limit": 25,
        "default_hyperdrive_origin_limit": 20,
        "statement_timeout": "5s",
        "lock_timeout": "2s",
        "default_transaction_read_only": "off",
        "pass_secret": "stockvision-pg-formal-sv-trade-pass",
    },
    "sv_worker_bg": {
        "conn_limit": 15,
        "default_hyperdrive_origin_limit": 12,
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

# Card #990 (W4 fail-closed guard): Exact W4 detection markers aligned with
# PR #976 (`apply_formal_sql.py` / `grants_stage1.sql` / `roles_w4.sql` / `grants_w4.sql`).
W4_LEDGER_SCHEMA = "sv_mirror"
W4_LEDGER_TABLE = "applied_sql_v1"
W4_LEDGER_FILENAMES: tuple[str, ...] = ("roles_w4.sql", "grants_w4.sql")
W4_EXCLUSIVE_ROLES: tuple[str, ...] = ("sv_gateway", "sv_m1c_ops")

DEFAULT_HYPERDRIVE_POOL = 40  # sv_trade (25) + sv_worker_bg (15)
DEFAULT_CONTROLLER_CONNS = 20  # sv_controller (20)
DEFAULT_M1C_RESERVE = 20  # sv_readonly (5) + M1-c proxy + admin/replication headroom (15)
DEFAULT_MAX_CONNECTIONS = 200  # Cloud SQL PG 16 Enterprise 2C/8G default

DEFAULT_EXPIRY_WARN_DAYS = 30
CERT_EXPIRY_KV_KEY = "cloudsql:worker_path:cert_expiry:v1"
CERT_EXPIRY_ALERT_CONSUMER = (
    "M1-c scheduled daily/weekly cron runs `worker_path.py check-expiry --receipt <path>` -> "
    "Discord operator webhook + existing monitoring KV key `cloudsql:worker_path:cert_expiry:v1` "
    "(0 new D1 tables)"
)

# R6: Receipt statuses eligible for reuse by `open` (provided certs are unexpired & present on Cloudflare).
OPEN_REUSABLE_RECEIPT_STATUSES: frozenset[str] = frozenset(
    {
        "PREPARE_OK",
        "OPEN_FAILED_ROLLED_BACK",
        "OPEN_INTERRUPTED_ROLLED_BACK",
        "CONNECT_FAILED_ROLLED_BACK",
        "CLOSE_OK",
        "CLOSE_OK_VERIFICATION_INCOMPLETE",
    }
)

ALLOWED_MUTATED_SETTINGS_PATHS: frozenset[str] = frozenset(
    {
        "ipConfiguration.sslMode",
        "ipConfiguration.authorizedNetworks",
        "connectorEnforcement",
    }
)

_CGNAT_NET = ipaddress.IPv4Network("100.64.0.0/10")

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

# F8: Strict client-certificate-required regex ONLY.
_CERT_REJECTION_RE = re.compile(
    r"(?:connection\s+requires\s+a\s+valid\s+client\s+certificate|"
    r"tlsv13?\s+alert\s+certificate\s+required|"
    r"ssl\s+alert\s+number\s+116|"
    r"alert\s+certificate\s+required)",
    re.IGNORECASE,
)
# R4: Cloudflare Hyperdrive creation-time rejection when Cloud SQL closes connection for missing client cert.
_CF_HYPERDRIVE_CERT_CREATE_REJECT_RE = re.compile(
    r"(?:server\s+return(?:ed)?\s+error\s+and\s+closed\s+connection|"
    r"connection\s+requires\s+a\s+valid\s+client\s+certificate|"
    r"tlsv13?\s+alert\s+certificate\s+required|"
    r"ssl\s+alert\s+number\s+116)",
    re.IGNORECASE,
)
_AUTH_REJECTION_RE = re.compile(
    r"(?:password\s+authentication\s+failed|\b28P01\b|invalid\s+database\s+credentials)",
    re.IGNORECASE,
)
# R5: Strict DB-unreachable patterns accepted for `close` verification (NEVER 401/CF API errors!).
_DIRECT_CLOSED_RE = re.compile(
    r"(?:connection\s+refused|timeout|timed\s+out|network\s+is\s+unreachable|"
    r"connector\s+enforcement|not\s+authorized|authorized\s+network|econnrefused|"
    r"could\s+not\s+connect|connection\s+reset|server\s+closed\s+the\s+connection|"
    r"origin.*unreachable|failed\s+to\s+connect|host\s+not\s+reachable)",
    re.IGNORECASE,
)
_OP_IN_PROGRESS_RE = re.compile(
    r"(?:operation.*in\s+progress|another\s+operation|INVALID_STATE|already\s+in\s+progress|conflict)",
    re.IGNORECASE,
)
# R5: Include 401 for newly deployed probe Worker secret propagation retry!
_TRANSIENT_WORKER_HTTP_CODES: frozenset[int] = frozenset({401, 404, 502, 503, 504, 520, 521, 522, 523, 524, 525, 526, 530})

_INTERCEPTED_SIGNALS: tuple[int, ...] = tuple(
    sig for sig in (signal.SIGINT, signal.SIGTERM, getattr(signal, "SIGHUP", None)) if sig is not None
)


# ---------------------------------------------------------------------------
# Exceptions (R2: OperationInterruptedError inherits BaseException!)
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


class OperationInterruptedError(BaseException):
    """R2: Inherits BaseException (NOT Exception!) so retry loops can NEVER swallow INT/TERM/HUP."""

    def __init__(self, signum: int) -> None:
        super().__init__(f"Operation interrupted by signal {signum}")
        self.signum = signum
        self.exit_code = EXIT_INTERRUPTED_ROLLED_BACK
        self.error_class = f"signal_{signum}"


class UnexpectedSettingsDriftError(WorkerPathError):
    def __init__(self, diffs: Sequence[dict[str, Any]]) -> None:
        paths = [str(d.get("path", "<unknown>")) for d in diffs]
        super().__init__(
            f"SETTINGS_DRIFT_DETECTED: unexpected settings mutated outside allowed 3 fields: {paths}",
            exit_code=EXIT_OPEN_ROLLED_BACK,
            error_class="settings_drift",
        )
        self.diffs = list(diffs)


class CloudflareApiError(WorkerPathError):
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
    out = _PEM_PRIVATE_KEY_RE.sub("<redacted-private-key>", text or "")
    out = _SCRAM_VERIFIER_RE.sub("<redacted-scram>", out)
    out = _DISCORD_WEBHOOK_RE.sub("<redacted-webhook>", out)
    out = _BEARER_TOKEN_RE.sub(r"\1<redacted-token>", out)
    out = _CF_ACCOUNT_PATH_RE.sub("/accounts/<redacted-account>", out)
    out = fpc.sanitize_error_text(out, secrets=secrets)
    return out


def redact_receipt(obj: Any, secrets: Iterable[str] = ()) -> Any:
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


def _format_diag_error(exc: BaseException, vault: SecretVault) -> str:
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
        raise WorkerPathError(f"REFUSED: temp secret file mode {oct(mode)} != 0o600", exit_code=EXIT_REFUSED)
    return target


@contextlib.contextmanager
def secure_temp_dir(prefix: str = "sv-worker-path-") -> Iterator[Path]:
    raw_dir = tempfile.mkdtemp(prefix=prefix)
    os.chmod(raw_dir, 0o700)
    dir_path = Path(raw_dir)
    try:
        yield dir_path
    finally:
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


def _try_load_receipt(path: Path | None) -> tuple[dict[str, Any], str | None]:
    """Best-effort receipt loader for `close` (R1/R6: corrupt receipt never blocks close!)."""
    if path is None:
        return {}, "receipt_not_specified"
    if not path.is_file():
        return {}, "receipt_not_found"
    try:
        return load_receipt(path), None
    except Exception as exc:
        return {}, f"receipt_unreadable:{type(exc).__name__}"


# ---------------------------------------------------------------------------
# Signal Handler Context Helper (R2)
# ---------------------------------------------------------------------------
def _install_signal_handlers(enabled: bool) -> tuple[bool, dict[int, Any]]:
    if not enabled:
        return False, {}
    prev: dict[int, Any] = {}

    def _on_signal(signum: int, _frame: Any) -> None:
        raise OperationInterruptedError(signum)

    try:
        for sig in _INTERCEPTED_SIGNALS:
            prev[sig] = signal.getsignal(sig)
            signal.signal(sig, _on_signal)
        return True, prev
    except ValueError:
        return False, {}


def _mask_signals(installed: bool) -> None:
    if installed:
        for sig in _INTERCEPTED_SIGNALS:
            signal.signal(sig, signal.SIG_IGN)


def _restore_signal_handlers(installed: bool, prev: Mapping[int, Any]) -> None:
    if installed:
        for sig, handler in prev.items():
            if handler is not None:
                signal.signal(sig, handler)


# ---------------------------------------------------------------------------
# F3: Local SCRAM-SHA-256 Verifier Computation
# ---------------------------------------------------------------------------
def compute_scram_sha256_verifier(
    password: str,
    username: str,
    *,
    pgconn: Any = None,
    iterations: int = 4096,
) -> str:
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
            raise WorkerPathError("REFUSED: Cloudflare IPv4 list contains bare IP without CIDR prefix", exit_code=EXIT_REFUSED)
        try:
            net = ipaddress.IPv4Network(raw, strict=True)
        except ValueError:
            raise WorkerPathError("REFUSED: Cloudflare IPv4 list contains malformed or non-IPv4 CIDR entry", exit_code=EXIT_REFUSED) from None
        if str(net) == "0.0.0.0/0" or net.prefixlen < MIN_CF_CIDR_PREFIXLEN:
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
                raise WorkerPathError("REFUSED: CIDR list overlaps a forbidden local/instance IP", exit_code=EXIT_REFUSED)
        canonical = str(net)
        if canonical in seen:
            raise WorkerPathError("REFUSED: duplicate CIDR entry in Cloudflare IPv4 list", exit_code=EXIT_REFUSED)
        seen.add(canonical)
        validated.append(canonical)
    if sum(ipaddress.IPv4Network(c).num_addresses for c in validated) > MAX_CF_CIDR_TOTAL_ADDRESSES:
        raise WorkerPathError(
            "REFUSED: Cloudflare IPv4 list covers far more addresses than Cloudflare publishes", exit_code=EXIT_REFUSED
        )
    return tuple(validated)


def cidrs_digest(cidrs: Sequence[str]) -> str:
    return hashlib.sha256("\n".join(sorted(cidrs)).encode("utf-8")).hexdigest()


def fetch_cloudflare_ipv4_cidrs(
    *,
    url: str = CF_IPV4_TEXT_URL,
    timeout_sec: float = 15.0,
    http_get: Callable[[str, float], tuple[int, str]] | None = None,
    forbidden_ips: Iterable[str] = (),
) -> tuple[str, ...]:
    if url not in ALLOWED_CF_IP_URLS:
        raise WorkerPathError(
            f"REFUSED: unauthorized Cloudflare IP list URL (allowed: {sorted(ALLOWED_CF_IP_URLS)})",
            exit_code=EXIT_REFUSED,
        )
    if http_get is None:
        def _default_get(u: str, t: float) -> tuple[int, str]:
            req = urllib.request.Request(u, method="GET", headers={"User-Agent": "stockvision-worker-path/3"})
            with urllib.request.urlopen(req, timeout=t) as resp:
                return int(getattr(resp, "status", 200)), resp.read().decode("utf-8", errors="strict")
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
        raise WorkerPathError(f"REFUSED: Cloudflare IPv4 list endpoint returned HTTP {status}", exit_code=EXIT_REFUSED)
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


def extract_connector_enforcement(settings: Mapping[str, Any]) -> str | None:
    """Read Cloud SQL `settings.connectorEnforcement` (sibling of `ipConfiguration`).

    Strictly reads ONLY `settings.connectorEnforcement` — never falls back to
    `settings.ipConfiguration.connectorEnforcement`, which does not exist in
    Cloud SQL Admin API v1 `DatabaseInstance.settings`.
    """
    val = settings.get("connectorEnforcement")
    if isinstance(val, str):
        cleaned = val.strip()
        return cleaned or None
    return None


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
            raise WorkerPathError("READBACK_FAIL: malformed entry in settings.ipConfiguration.authorizedNetworks", exit_code=EXIT_ERROR)
        try:
            net = ipaddress.IPv4Network(entry["value"].strip(), strict=True)
        except ValueError:
            raise WorkerPathError("READBACK_FAIL: non-canonical or invalid CIDR in authorizedNetworks readback", exit_code=EXIT_ERROR) from None
        out.append(str(net))
    return out


def verify_authorized_networks_readback(settings: Mapping[str, Any], expected_cidrs: Sequence[str]) -> None:
    actual = extract_authorized_network_cidrs(settings)
    expected = [str(ipaddress.IPv4Network(c, strict=True)) for c in expected_cidrs]
    if len(actual) != len(expected) or set(actual) != set(expected):
        raise WorkerPathError(
            f"READBACK_FAIL: authorizedNetworks mismatch "
            f"(expected_count={len(expected)}, actual_count={len(actual)}, "
            f"missing={len(set(expected) - set(actual))}, extra={len(set(actual) - set(expected))})",
            exit_code=EXIT_ERROR,
            error_class="authorized_networks_mismatch",
        )


# ---------------------------------------------------------------------------
# Rule 3 + F8: Full `settings` Snapshot Diff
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
        return int(str(after)) >= int(str(before)) >= 0
    except (TypeError, ValueError):
        return False


def _is_allowed_require_ssl_transition(
    before_val: Any,
    after_val: Any,
    after_settings: Mapping[str, Any],
) -> bool:
    after_ssl = ((after_settings.get("ipConfiguration") or {}).get("sslMode")) if isinstance(after_settings, Mapping) else None
    return (before_val in (None, False)) and (after_val is True) and (after_ssl == TARGET_SSL_MODE)


def diff_instance_settings(
    before_settings: Mapping[str, Any],
    after_settings: Mapping[str, Any],
    *,
    allowed_paths: frozenset[str] = ALLOWED_MUTATED_SETTINGS_PATHS,
) -> list[dict[str, Any]]:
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
            for k in sorted(set(b_norm.keys()) | set(a_norm.keys())):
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


def assert_only_allowed_settings_changed(before_settings: Mapping[str, Any], after_settings: Mapping[str, Any]) -> None:
    diffs = diff_instance_settings(before_settings, after_settings)
    if diffs:
        raise UnexpectedSettingsDriftError(diffs)


# ---------------------------------------------------------------------------
# Rule 1: Atomic 3-Field Patch & Split-Patch Ordering Guard
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class PatchStep:
    ssl_mode: str | None = None
    authorized_networks: tuple[str, ...] | None = None
    connector_enforcement: str | None = None


def build_open_patch_plan(cf_cidrs: Sequence[str]) -> tuple[PatchStep, ...]:
    validated = parse_and_validate_cf_ipv4_cidrs(cf_cidrs)
    return (PatchStep(ssl_mode=TARGET_SSL_MODE, authorized_networks=validated, connector_enforcement=OPEN_CONNECTOR_ENFORCEMENT),)


def build_split_open_patch_plan(cf_cidrs: Sequence[str]) -> tuple[PatchStep, ...]:
    validated = parse_and_validate_cf_ipv4_cidrs(cf_cidrs)
    return (
        PatchStep(ssl_mode=TARGET_SSL_MODE, authorized_networks=None, connector_enforcement=None),
        PatchStep(ssl_mode=TARGET_SSL_MODE, authorized_networks=validated, connector_enforcement=OPEN_CONNECTOR_ENFORCEMENT),
    )


def validate_patch_sequence(steps: Sequence[PatchStep]) -> None:
    if not steps or len(steps) > 2:
        raise WorkerPathError(f"REFUSED: open patch plan must have 1 or 2 steps, got {len(steps)}", exit_code=EXIT_REFUSED)
    if len(steps) == 1:
        step = steps[0]
        if step.ssl_mode != TARGET_SSL_MODE:
            raise WorkerPathError(f"REFUSED: atomic open patch MUST set sslMode={TARGET_SSL_MODE}", exit_code=EXIT_REFUSED)
        if not step.authorized_networks:
            raise WorkerPathError("REFUSED: atomic open patch MUST include validated Cloudflare authorizedNetworks", exit_code=EXIT_REFUSED)
        parse_and_validate_cf_ipv4_cidrs(step.authorized_networks)
        if step.connector_enforcement != OPEN_CONNECTOR_ENFORCEMENT:
            raise WorkerPathError(f"REFUSED: atomic open patch MUST set connectorEnforcement={OPEN_CONNECTOR_ENFORCEMENT}", exit_code=EXIT_REFUSED)
        return

    first, second = steps[0], steps[1]
    if first.ssl_mode != TARGET_SSL_MODE:
        raise WorkerPathError("REFUSED: split open patch step 1 MUST set sslMode=TRUSTED_CLIENT_CERTIFICATE_REQUIRED FIRST", exit_code=EXIT_REFUSED)
    if first.authorized_networks is not None:
        raise WorkerPathError("REFUSED: split open patch step 1 MUST NOT open authorizedNetworks before sslMode is verified", exit_code=EXIT_REFUSED)
    if first.connector_enforcement == OPEN_CONNECTOR_ENFORCEMENT:
        raise WorkerPathError("REFUSED: split open patch step 1 MUST NOT set connectorEnforcement=NOT_REQUIRED before sslMode is verified", exit_code=EXIT_REFUSED)
    if second.ssl_mode is not None and second.ssl_mode != TARGET_SSL_MODE:
        raise WorkerPathError("REFUSED: split open patch step 2 MUST NOT downgrade sslMode", exit_code=EXIT_REFUSED)
    if not second.authorized_networks:
        raise WorkerPathError("REFUSED: split open patch step 2 MUST set validated Cloudflare authorizedNetworks LAST", exit_code=EXIT_REFUSED)
    parse_and_validate_cf_ipv4_cidrs(second.authorized_networks)
    if second.connector_enforcement != OPEN_CONNECTOR_ENFORCEMENT:
        raise WorkerPathError(f"REFUSED: split open patch step 2 MUST set connectorEnforcement={OPEN_CONNECTOR_ENFORCEMENT}", exit_code=EXIT_REFUSED)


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
# Rule 4 + S3: Worker Role, Minimal Grants & max_connections Budget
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
    if rl in FORBIDDEN_WORKER_ROLES or rl.startswith("pg_") or rl.startswith("cloudsql") or "@" in r:
        raise WorkerPathError(
            f"REFUSED: role {r!r} is forbidden for Worker path "
            f"(must be in {sorted(ALLOWED_WORKER_ROLES)}; admin roles and sv_controller are strictly forbidden)",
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
            raise WorkerPathError(f"REFUSED: connection budget parameter {label} must be a positive integer", exit_code=EXIT_REFUSED)
    if eff_role_limit > hyperdrive_pool:
        raise WorkerPathError(
            f"REFUSED: role {worker_role!r} CONNECTION LIMIT ({eff_role_limit}) exceeds hyperdrive_pool ({hyperdrive_pool})",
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
    """S1 + S3: Default Hyperdrive origin_connection_limit = 20 for sv_trade (below 25) / 12 for sv_worker_bg."""
    role_spec = validate_worker_role(worker_role)
    role_limit = int(role_spec["conn_limit"])
    default_lim = int(role_spec["default_hyperdrive_origin_limit"])
    eff = default_lim if origin_connection_limit is None else origin_connection_limit
    if isinstance(eff, bool) or not isinstance(eff, int) or eff < 1:
        raise WorkerPathError(f"REFUSED: origin_connection_limit must be a positive integer, got {eff!r}", exit_code=EXIT_REFUSED)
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


def build_w4_guard_sql() -> str:
    """Return a fail-closed PostgreSQL `DO $$ ... END $$;` W4 guard block (Card #990).

    Mirrors PR #976 (`grants_stage1.sql` / `apply_formal_sql.py`): aborts with
    `RAISE EXCEPTION` if `sv_mirror.applied_sql_v1` records `roles_w4.sql` or
    `grants_w4.sql`, OR if `pg_roles` contains W4-exclusive roles (`sv_gateway`
    or `sv_m1c_ops`). Safe to run before Stage 1 `prepare` SQL or manually piped SQL.
    """
    return (
        "DO $$\n"
        "DECLARE\n"
        "  v_ledger_hits text;\n"
        "  v_w4_roles text;\n"
        "BEGIN\n"
        "  IF to_regclass('sv_mirror.applied_sql_v1') IS NOT NULL THEN\n"
        "    SELECT string_agg(filename, ', ' ORDER BY filename)\n"
        "      INTO v_ledger_hits\n"
        "      FROM sv_mirror.applied_sql_v1\n"
        "     WHERE filename IN ('roles_w4.sql', 'grants_w4.sql');\n"
        "    IF v_ledger_hits IS NOT NULL THEN\n"
        "      RAISE EXCEPTION 'REFUSED (W4 guard): % already recorded in sv_mirror.applied_sql_v1; "
        "worker_path.py prepare is forbidden after W4', v_ledger_hits;\n"
        "    END IF;\n"
        "  END IF;\n"
        "  SELECT string_agg(rolname, ', ' ORDER BY rolname)\n"
        "    INTO v_w4_roles\n"
        "    FROM pg_roles\n"
        "   WHERE rolname IN ('sv_gateway', 'sv_m1c_ops');\n"
        "  IF v_w4_roles IS NOT NULL THEN\n"
        "    RAISE EXCEPTION 'REFUSED (W4 guard): W4 role(s) (%) present in pg_roles; "
        "worker_path.py prepare is forbidden after W4', v_w4_roles;\n"
        "  END IF;\n"
        "END\n"
        "$$;"
    )


def detect_w4_active(cur: Any) -> dict[str, Any]:
    """Fail-closed W4 detection aligned with PR #976 (`apply_formal_sql.py` / `grants_stage1.sql`).

    Checks BOTH independent W4 markers:
      1. `sv_mirror.applied_sql_v1` (when present) contains `roles_w4.sql` or `grants_w4.sql`.
      2. `pg_roles` contains W4-exclusive roles (`sv_gateway`, `sv_m1c_ops`).

    Fail-closed: ANY SQL/cursor error or malformed result raises `WorkerPathError`
    (`exit_code=EXIT_REFUSED`, `error_class='w4_guard_check_failed'`) so `prepare`
    can never fall through to `ALTER ROLE` / `REVOKE` / `GRANT` on an uncertain database.
    """
    try:
        cur.execute(
            "SELECT EXISTS ("
            "  SELECT 1 FROM information_schema.tables "
            "  WHERE table_schema = %s AND table_name = %s"
            ")",
            (W4_LEDGER_SCHEMA, W4_LEDGER_TABLE),
        )
        tbl_row = cur.fetchone()
        if tbl_row is None or len(tbl_row) < 1:
            raise WorkerPathError(
                "REFUSED (W4 guard): malformed response checking sv_mirror.applied_sql_v1 existence; failing closed",
                exit_code=EXIT_REFUSED,
                error_class="w4_guard_check_failed",
            )
        ledger_markers: list[str] = []
        if bool(tbl_row[0]):
            cur.execute(
                f"SELECT filename FROM {_q_ident(W4_LEDGER_SCHEMA)}.{_q_ident(W4_LEDGER_TABLE)} "
                "WHERE filename IN (%s, %s) ORDER BY filename",
                W4_LEDGER_FILENAMES,
            )
            lrows = cur.fetchall()
            if lrows is None:
                raise WorkerPathError(
                    "REFUSED (W4 guard): malformed response reading sv_mirror.applied_sql_v1; failing closed",
                    exit_code=EXIT_REFUSED,
                    error_class="w4_guard_check_failed",
                )
            ledger_markers = [str(r[0]) for r in lrows]

        cur.execute(
            "SELECT rolname FROM pg_roles WHERE rolname IN (%s, %s) ORDER BY rolname",
            W4_EXCLUSIVE_ROLES,
        )
        rrows = cur.fetchall()
        if rrows is None:
            raise WorkerPathError(
                "REFUSED (W4 guard): malformed response reading W4 roles from pg_roles; failing closed",
                exit_code=EXIT_REFUSED,
                error_class="w4_guard_check_failed",
            )
        w4_roles = [str(r[0]) for r in rrows]
    except WorkerPathError:
        raise
    except Exception as exc:
        sqlstate = getattr(exc, "sqlstate", None)
        diag = f"error_class={type(exc).__name__}" + (f" sqlstate={sqlstate}" if sqlstate else "")
        raise WorkerPathError(
            f"REFUSED (W4 guard): failed to verify W4 state ({diag}); "
            "failing closed to protect W4 grants and connection limits",
            exit_code=EXIT_REFUSED,
            error_class="w4_guard_check_failed",
            sqlstate=sqlstate,
        ) from None

    return {
        "w4_active": bool(ledger_markers or w4_roles),
        "ledger_markers": ledger_markers,
        "w4_roles": w4_roles,
    }


def assert_w4_not_active(cur: Any) -> dict[str, Any]:
    """Fail-closed guard refusing Stage 1 `worker_path.py prepare` whenever W4 is active."""
    detection = detect_w4_active(cur)
    if detection["w4_active"]:
        reasons: list[str] = []
        if detection["ledger_markers"]:
            reasons.append(f"sv_mirror.applied_sql_v1 contains {detection['ledger_markers']}")
        if detection["w4_roles"]:
            reasons.append(f"pg_roles contains W4 roles {detection['w4_roles']}")
        detail = "; ".join(reasons)
        raise WorkerPathError(
            f"REFUSED (W4 guard): W4 least-privilege roles/grants are active ({detail}); "
            "`worker_path.py prepare` must NEVER run after W4 because it would overwrite `sv_trade` "
            "CONNECTION LIMIT to 25, revoke `paper`/`market`/`ops`/`core`/`research`/`execution` grants, "
            "and grant whole-schema `learning` writes. If W4 grants need reapplying, use "
            "`apply_formal_sql.py apply --stage w4 --reapply grants_w4.sql --execute` followed by "
            "`apply_formal_sql.py readback --stage w4`.",
            exit_code=EXIT_REFUSED,
            error_class="w4_active_prepare_refused",
        )
    return detection


def build_prepare_role_sql_statements(
    *,
    worker_role: str,
    conn_limit: int,
    scram_verifier: str,
    cur_db: str,
    cur_owner: str,
    grant_schemas: Sequence[str],
    has_sv_compat: bool = True,
    existing_other_schemas: Sequence[str] = (),
) -> list[Any]:
    """Build ordered SQL statements for Stage 1 `prepare`, prefixed with the SQL-level W4 guard."""
    q_role = _q_ident(worker_role)
    q_db = _q_ident(cur_db)
    q_owner = _q_ident(cur_owner)
    stmts: list[Any] = [
        build_w4_guard_sql(),
        build_alter_role_login_sql(worker_role, int(conn_limit), scram_verifier),
        f"REVOKE ALL ON DATABASE {q_db} FROM PUBLIC",
        f"REVOKE ALL ON DATABASE {q_db} FROM {q_role}",
        f"GRANT CONNECT ON DATABASE {q_db} TO {q_role}",
        "REVOKE CREATE ON SCHEMA public FROM PUBLIC",
    ]
    for sc in grant_schemas:
        q_sc = _q_ident(sc)
        stmts.extend(
            [
                f"REVOKE ALL ON SCHEMA {q_sc} FROM PUBLIC",
                f"REVOKE ALL ON SCHEMA {q_sc} FROM {q_role}",
                f"GRANT USAGE ON SCHEMA {q_sc} TO {q_role}",
                f"REVOKE ALL ON ALL TABLES IN SCHEMA {q_sc} FROM {q_role}",
                f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {q_sc} TO {q_role}",
                f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA {q_sc} FROM {q_role}",
                f"GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA {q_sc} TO {q_role}",
                f"ALTER DEFAULT PRIVILEGES FOR ROLE {q_owner} IN SCHEMA {q_sc} REVOKE ALL ON TABLES FROM {q_role}",
                f"ALTER DEFAULT PRIVILEGES FOR ROLE {q_owner} IN SCHEMA {q_sc} GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO {q_role}",
                f"ALTER DEFAULT PRIVILEGES FOR ROLE {q_owner} IN SCHEMA {q_sc} GRANT USAGE, SELECT ON SEQUENCES TO {q_role}",
            ]
        )
    if has_sv_compat:
        stmts.extend(
            [
                f"REVOKE ALL ON SCHEMA sv_compat FROM {q_role}",
                f"GRANT USAGE ON SCHEMA sv_compat TO {q_role}",
                f"GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA sv_compat TO {q_role}",
            ]
        )
    for other_sc in existing_other_schemas:
        if other_sc in grant_schemas:
            continue
        q_other = _q_ident(other_sc)
        stmts.extend(
            [
                f"REVOKE ALL ON ALL TABLES IN SCHEMA {q_other} FROM {q_role}",
                f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA {q_other} FROM {q_role}",
                f"REVOKE ALL ON SCHEMA {q_other} FROM {q_role}",
            ]
        )
    return stmts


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
    role_spec = validate_worker_role(worker_role)
    schemas = validate_grant_schemas(grant_schemas)
    if not worker_password or len(worker_password) < 16:
        raise WorkerPathError("REFUSED: worker role password must be at least 16 characters", exit_code=EXIT_REFUSED)
    vault.add(worker_password)

    scram_verifier = compute_scram_sha256_verifier(worker_password, worker_role, pgconn=getattr(conn, "pgconn", None))
    vault.add(scram_verifier)

    with conn.cursor() as cur:
        # Card #990: Fail-closed W4 check MUST run before ANY role/grant/connection-limit mutation.
        assert_w4_not_active(cur)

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

        cur.execute(
            "SELECT rolname, rolsuper, rolcreatedb, rolcreaterole, rolinherit FROM pg_roles WHERE rolname = %s",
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
                f"REFUSED: worker role {worker_role!r} has forbidden privilege flags",
                exit_code=EXIT_REFUSED,
            )

        cur.execute(
            "SELECT r.rolname FROM pg_auth_members m "
            "JOIN pg_roles r ON r.oid = m.roleid "
            "JOIN pg_roles u ON u.oid = m.member WHERE u.rolname = %s",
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

        cur.execute("SELECT count(*) FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner WHERE r.rolname = %s", (worker_role,))
        owned_schemas = int((cur.fetchone() or (0,))[0])
        cur.execute(
            "SELECT count(*) FROM pg_class c JOIN pg_roles r ON r.oid = c.relowner "
            "WHERE r.rolname = %s AND c.relkind IN ('r', 'p', 'v', 'm')",
            (worker_role,),
        )
        owned_tables = int((cur.fetchone() or (0,))[0])
        if owned_schemas > 0 or owned_tables > 0:
            raise WorkerPathError(
                f"REFUSED: worker role {worker_role!r} owns objects (schemas={owned_schemas}, tables={owned_tables}); must own 0",
                exit_code=EXIT_REFUSED,
            )

        for sc in schemas:
            cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (sc,))
            if cur.fetchone() is None:
                raise WorkerPathError(f"REFUSED: target grant schema {sc!r} does not exist in database", exit_code=EXIT_REFUSED)

        cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = 'sv_compat'")
        has_sv_compat = cur.fetchone() is not None

        existing_other_schemas: list[str] = []
        for other_sc in ALLOWED_DOMAIN_SCHEMAS:
            if other_sc in schemas:
                continue
            cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (other_sc,))
            if cur.fetchone() is not None:
                existing_other_schemas.append(other_sc)

        stmts = build_prepare_role_sql_statements(
            worker_role=worker_role,
            conn_limit=int(role_spec["conn_limit"]),
            scram_verifier=scram_verifier,
            cur_db=cur_db,
            cur_owner=cur_owner,
            grant_schemas=schemas,
            has_sv_compat=has_sv_compat,
            existing_other_schemas=existing_other_schemas,
        )
        for idx, stmt in enumerate(stmts):
            try:
                cur.execute(stmt)
            except Exception as exc:
                if idx == 0 and "REFUSED (W4 guard)" in str(exc):
                    raise WorkerPathError(
                        sanitize_output_text(str(exc), vault.values()),
                        exit_code=EXIT_REFUSED,
                        error_class="w4_active_prepare_refused",
                        sqlstate=getattr(exc, "sqlstate", None),
                    ) from None
                raise

        cur.execute(
            "SELECT rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolconnlimit FROM pg_roles WHERE rolname = %s",
            (worker_role,),
        )
        rb = cur.fetchone()
        if not rb or not bool(rb[0]) or bool(rb[1]) or bool(rb[2]) or bool(rb[3]) or int(rb[4]) != int(role_spec["conn_limit"]):
            raise WorkerPathError(f"READBACK_FAIL: worker role {worker_role!r} readback mismatch after ALTER ROLE", exit_code=EXIT_ERROR)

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
# Rule 8: Cert Expiry Evaluation & Alerting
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
        raise WorkerPathError("REFUSED: unparseable certificate expiry timestamp (expected ISO-8601)", exit_code=EXIT_REFUSED) from None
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
        status, alert_required = "expired", True
    elif delta_sec <= warn_days * 86400:
        status, alert_required = "warning", True
    else:
        status, alert_required = "ok", False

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
            raise WorkerPathError("REFUSED: Discord operator webhook URL must use https://", exit_code=EXIT_REFUSED)
        body = json.dumps({"content": msg[:1900]}).encode("utf-8")
        headers = {"Content-Type": "application/json", "User-Agent": "stockvision-worker-path/3"}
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
                raise WorkerPathError(f"Discord operator alert delivery failed (HTTP {code})", exit_code=EXIT_ERROR, error_class=f"discord_http_{code}")
            result["discord_sent"] = True
        except Exception as exc:
            if not best_effort:
                if isinstance(exc, WorkerPathError):
                    raise
                raise WorkerPathError(f"Discord operator alert delivery failed ({type(exc).__name__})", exit_code=EXIT_ERROR, error_class=type(exc).__name__) from None
            result["warnings"].append(f"discord_alert_failed:{_format_diag_error(exc, v)}")
    return result


# ---------------------------------------------------------------------------
# Cloudflare REST API Client (Rule 5, Rule 7, R4, S1, S3)
# ---------------------------------------------------------------------------
class CloudflareApiClient:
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
            "User-Agent": "stockvision-worker-path/3",
        }
        payload_bytes: bytes | None = raw_body
        if json_body is not None:
            payload_bytes = json.dumps(json_body).encode("utf-8")
            headers["Content-Type"] = content_type
        elif raw_body is not None:
            headers["Content-Type"] = content_type

        if self._http_request is None:
            def _default_req(m: str, u: str, hdrs: dict[str, str], data: bytes | None, t: float) -> tuple[int, str]:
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
            # Note: OperationInterruptedError is BaseException, so it propagates straight out (R2)!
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
        error_codes = [int(e["code"]) for e in raw_errors if isinstance(e, Mapping) and isinstance(e.get("code"), int)]
        raw_msgs = [
            sanitize_output_text(str(e.get("message") or ""), self._vault.values())
            for e in raw_errors
            if isinstance(e, Mapping) and e.get("message")
        ]
        if status < 200 or status >= 300 or data.get("success") is False:
            raise CloudflareApiError(
                sanitize_output_text(f"Cloudflare API {method} failed http={status} codes={error_codes}", self._vault.values()),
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
        body: dict[str, Any] = {"name": name, "certificates": certificate_pem, "ca": bool(ca)}
        if private_key_pem is not None:
            self._vault.add(private_key_pem)
            body["private_key"] = private_key_pem
        resp = self._call("POST", f"/accounts/{self._account_id}/mtls_certificates", json_body=body)
        result = resp.get("result")
        if not isinstance(result, dict) or not result.get("id"):
            raise CloudflareApiError("Cloudflare mTLS upload missing result.id", http_status=200)
        return result

    def set_hyperdrive_mtls_binding(self, cert_id: str, *, enabled: bool) -> dict[str, Any]:
        """S1: Enable/disable Hyperdrive mTLS binding (`POST .../hyperdrive/mtls/bind`) before use / before delete."""
        body = {"mtls_certificate_id": cert_id, "enabled": bool(enabled)}
        try:
            resp = self._call("POST", f"/accounts/{self._account_id}/hyperdrive/mtls/bind", json_body=body)
            return {"cert_id": cert_id, "enabled": bool(enabled), "ok": True, "result": resp.get("result")}
        except CloudflareApiError as exc:
            if exc.http_status in (404, 405):
                return {"cert_id": cert_id, "enabled": bool(enabled), "ok": False, "status": exc.http_status}
            raise

    def get_mtls_certificate(self, cert_id: str) -> dict[str, Any]:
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
        self._vault.add(password)
        self._vault.add(host)
        mtls_block: dict[str, Any] = {"ca_certificate_id": ca_certificate_id, "sslmode": sslmode}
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
        resp = self._call("PATCH", f"/accounts/{self._account_id}/hyperdrive/configs/{config_id}", json_body=body)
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
# Rule 7 + S1: Disable Hyperdrive mTLS Binding & Delete Cert with 1476 Retry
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
    """S1 + Rule 7: Disable Hyperdrive mTLS binding (`enabled: false`) FIRST, then delete with 1476 retry."""
    unbind_attempted = False
    unbind_ok = False
    try:
        ub = cf_client.set_hyperdrive_mtls_binding(cert_id, enabled=False)
        unbind_attempted = True
        unbind_ok = bool(ub.get("ok"))
    except Exception:
        unbind_attempted = True
        unbind_ok = False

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
                "unbind_attempted": unbind_attempted,
                "unbind_ok": unbind_ok,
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
                    "unbind_attempted": unbind_attempted,
                    "unbind_ok": unbind_ok,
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
                    "unbind_attempted": unbind_attempted,
                    "unbind_ok": unbind_ok,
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
        "unbind_attempted": unbind_attempted,
        "unbind_ok": unbind_ok,
        "reason": "cf_error_1476",
        "error_code": CF_CERT_IN_USE_ERROR_CODE,
        "attempts": attempts,
        "last_attempt_at": _utc_now_iso(now_fn() if now_fn else None),
        "first_seen_at": now_iso,
    }


# ---------------------------------------------------------------------------
# Runtime Environment / Subprocess Adapters
# ---------------------------------------------------------------------------
@dataclass
class WorkerPathRuntime:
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
                # OperationInterruptedError is BaseException -> never caught here (R2)!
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
            raise WorkerPathError(f"gcloud {label} timed out", exit_code=EXIT_ERROR, error_class="gcloud_timeout") from None
        except OSError as exc:
            raise WorkerPathError(f"gcloud {label} failed to launch ({type(exc).__name__})", exit_code=EXIT_ERROR, error_class=type(exc).__name__) from None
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
            raise WorkerPathError(f"wrangler failed to launch ({type(exc).__name__})", exit_code=EXIT_ERROR, error_class=type(exc).__name__) from None
        return (
            proc.returncode,
            sanitize_output_text(proc.stdout or "", vault.values()),
            sanitize_output_text(proc.stderr or "", vault.values()),
        )


# ---------------------------------------------------------------------------
# Cloud SQL Instance Describe, Operations Wait (F5) & Secret Helpers
# ---------------------------------------------------------------------------
def describe_instance(rt: WorkerPathRuntime, instance: str, vault: SecretVault, *, retries: int = 1) -> dict[str, Any]:
    last_exc: Exception | None = None
    attempts = max(1, int(retries))
    for idx in range(attempts):
        try:
            raw = rt.run_gcloud(["sql", "instances", "describe", instance, "--format=json"], "sql instances describe", vault=vault)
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
            # OperationInterruptedError is BaseException -> propagates straight out (R2)!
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
                raise WorkerPathError("Cloud SQL operation finished with error", exit_code=EXIT_ERROR, error_class="sql_operation_error")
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
    raw = rt.run_gcloud(patch_args, label, vault=vault)
    op_name: str | None = None
    if raw.strip():
        try:
            doc = json.loads(raw)
            if isinstance(doc, Mapping):
                op_name = str(doc.get("name") or "").strip() or None
                status = str(doc.get("status") or "").upper()
                if doc.get("error"):
                    raise WorkerPathError(f"Cloud SQL patch {label} returned operation error", exit_code=EXIT_ERROR, error_class="sql_patch_error")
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
    return ca["cert"], str(ca.get("expirationTime") or "").strip()


def assert_allowlisted_instance(instance: str | None) -> str:
    inst = (instance or FORMAL_INSTANCE).strip()
    if inst != FORMAL_INSTANCE:
        raise WorkerPathError(f"REFUSED: instance must be exactly {FORMAL_INSTANCE!r}, got {inst!r}", exit_code=EXIT_REFUSED)
    return inst


def assert_wei_go_text(go_text: str | None, command: str) -> str:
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


def issue_client_cert(rt: WorkerPathRuntime, *, instance: str, common_name: str, vault: SecretVault) -> dict[str, str]:
    if not _SAFE_COMMON_NAME_RE.fullmatch(common_name):
        raise WorkerPathError(f"REFUSED: invalid cert common name {common_name!r}", exit_code=EXIT_REFUSED)
    with secure_temp_dir("sv-cert-key-") as td:
        key_path = td / "client-key.pem"
        rt.run_gcloud(
            ["sql", "ssl", "client-certs", "create", common_name, str(key_path), f"--instance={instance}"],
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
        ["sql", "ssl", "client-certs", "describe", common_name, f"--instance={instance}", "--format=json"],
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


def revoke_cloudsql_client_cert(rt: WorkerPathRuntime, *, instance: str, common_name: str, vault: SecretVault) -> bool:
    """Revoke a client cert. A failed/timed-out delete counts as done only if the cert list no longer has it."""
    try:
        rt.run_gcloud(
            ["sql", "ssl", "client-certs", "delete", common_name, f"--instance={instance}", "--quiet"],
            "sql ssl client-certs delete",
            vault=vault,
        )
        return True
    except Exception:
        pass
    try:
        listed = json.loads(
            rt.run_gcloud(
                ["sql", "ssl", "client-certs", "list", f"--instance={instance}", "--format=json"],
                "sql ssl client-certs list",
                vault=vault,
            )
        )
        return isinstance(listed, list) and all(
            isinstance(c, Mapping) and c.get("commonName") and c.get("commonName") != common_name for c in listed
        )
    except Exception:
        return False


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
                ml_ctl_dir = str(DEFAULT_REPO_ROOT / "ml-controller")
                if ml_ctl_dir not in sys.path:
                    sys.path.insert(0, ml_ctl_dir)
                from pg_mirror import connect as pg_mirror_connect  # type: ignore[import-not-found]

                pg_mirror_connect.apply_role_session_settings(cur, "sv_controller")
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
# F1 + F4 + R2 + R5: Bundled Temporary Probe Worker (401 Retry, 0 Residue)
# ---------------------------------------------------------------------------
def _query_probe_worker_with_retry(
    rt: WorkerPathRuntime,
    *,
    target_url: str,
    probe_token: str,
    vault: SecretVault,
) -> tuple[int, dict[str, Any]]:
    """F4 + R5: Poll newly deployed workers.dev probe URL up to 60s on propagation transients INCLUDING 401!"""
    deadline = time.monotonic() + max(0.0, float(rt.probe_retry_timeout_sec))
    attempt = 0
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
                    headers={"Authorization": f"Bearer {probe_token}", "User-Agent": "stockvision-worker-path/3"},
                )
                try:
                    with urllib.request.urlopen(req, timeout=20.0) as resp:
                        status = int(getattr(resp, "status", 200))
                        body = resp.read().decode("utf-8", errors="replace")
                except urllib.error.HTTPError as err:
                    status = int(err.code)
                    body = err.read().decode("utf-8", errors="replace") if err.fp else ""
        except Exception as exc:
            # OperationInterruptedError is BaseException -> never swallowed here (R2)!
            last_err = type(exc).__name__
            if time.monotonic() >= deadline:
                raise WorkerPathError(
                    f"Temporary probe Worker unreachable after {attempt} attempt(s) (error_class={last_err})",
                    exit_code=EXIT_ERROR,
                    error_class=last_err,
                ) from None
            rt.sleep_fn(rt.probe_retry_interval_sec)
            continue

        parsed: dict[str, Any] = {}
        if body and body.strip():
            try:
                obj = json.loads(body)
                if isinstance(obj, dict):
                    parsed = obj
            except Exception:
                parsed = {}

        # R5: 401 `unauthorized` right after `wrangler secret put` is a propagation transient -> RETRY until deadline!
        if status == 401:
            if time.monotonic() < deadline:
                rt.sleep_fn(rt.probe_retry_interval_sec)
                continue
            return status, parsed

        # 200 OK or genuine PG origin probe response (e.g. 502 with error_class != unauthorized) -> return immediately!
        if status == 200 or ("error_class" in parsed and "ok" in parsed and parsed.get("error_class") != "unauthorized"):
            return status, parsed

        if status in _TRANSIENT_WORKER_HTTP_CODES and time.monotonic() < deadline:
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
    worker_name = probe_worker_name or f"{PROBE_WORKER_PREFIX}{py_secrets.token_hex(4)}"
    if not _SAFE_WORKER_NAME_RE.fullmatch(worker_name) or not worker_name.startswith(PROBE_WORKER_PREFIX):
        raise WorkerPathError(f"REFUSED: probe worker name must start with {PROBE_WORKER_PREFIX!r}", exit_code=EXIT_REFUSED)

    probe_dir = validate_probe_bundle_ready(rt.probe_dir, require_node_modules=rt.require_probe_node_modules)
    if rt.wrangler_runner is None:
        resolve_wrangler_bin(explicit_bin=str(rt.wrangler_bin) if rt.wrangler_bin else None)

    probe_token = py_secrets.token_urlsafe(32)
    vault.add(probe_token)

    deploy_attempted = False
    http_status = 0
    probe_payload: dict[str, Any] = {}
    query_error: BaseException | None = None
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
                raise WorkerPathError(f"Temporary probe Worker deploy failed rc={rc}", exit_code=EXIT_ERROR, error_class="wrangler_deploy_failed")

            rc_sec, _, _ = rt.run_wrangler(
                ["secret", "put", "PROBE_AUTH_TOKEN", "--name", worker_name],
                stdin_text=probe_token + "\n",
                cwd=td,
                vault=vault,
            )
            if rc_sec != 0:
                raise WorkerPathError(f"Temporary probe Worker secret put failed rc={rc_sec}", exit_code=EXIT_ERROR, error_class="wrangler_secret_put_failed")

            target_url = probe_url
            if not target_url:
                m = re.search(r"(https://[A-Za-z0-9._-]+\.workers\.dev)", out)
                if m:
                    target_url = m.group(1)
            if not target_url or not target_url.startswith("https://"):
                raise WorkerPathError("Temporary probe Worker deploy output did not yield an https:// probe URL", exit_code=EXIT_ERROR, error_class="probe_url_missing")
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
        except BaseException as exc:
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

    if isinstance(query_error, OperationInterruptedError):
        raise query_error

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
        raise WorkerPathError(f"Temporary probe Worker query failed ({_format_diag_error(query_error, vault)})", exit_code=EXIT_ERROR) from None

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
            "error_class": f"cf_create_http_{create_error.http_status}",
            "reason": " | ".join(create_error.raw_error_messages) or str(create_error),
            "temp_hyperdrive_residue_count": 0,
        }
    assert probe_out is not None
    payload = probe_out.get("probe_payload") or {}
    return {
        "stage": "probe_worker",
        "ok": bool(probe_out.get("probe_query_ok")),
        "http_status": int(probe_out.get("http_status") or 0),
        "error_codes": [],
        "error_class": payload.get("error_class") or (f"http_{probe_out.get('http_status')}" if not probe_out.get("probe_query_ok") else None),
        "sqlstate": payload.get("sqlstate"),
        "reason": str(payload.get("reason") or payload.get("error_class") or ""),
        "temp_hyperdrive_residue_count": 0,
        "probe_worker_residue_count": int(probe_out.get("probe_worker_residue_count", 0)),
    }


def _is_valid_no_cert_rejection(p2: Mapping[str, Any], *, with_cert_already_succeeded: bool) -> bool:
    """F8 + R4: Strict client-cert rejection check for both probe_worker and Hyperdrive create stages."""
    if p2.get("ok"):
        return False
    stage = str(p2.get("stage") or "")
    reason = str(p2.get("reason") or "")
    codes = set(int(c) for c in (p2.get("error_codes") or []))
    http_status = int(p2.get("http_status") or 0)

    if stage == "probe_worker":
        return bool(_CERT_REJECTION_RE.search(reason))

    if stage == "hyperdrive_create":
        # R4: Only accept Hyperdrive creation-time rejection when the same run's with-cert check
        # already succeeded (proving only difference = client cert), AND it is NOT an unrelated
        # error like 2013 invalid credentials, 403 auth, 5xx, bad name, or unreachable!
        if not with_cert_already_succeeded:
            return False
        if CF_INVALID_DB_CREDENTIALS_CODE in codes or http_status in (401, 403, 404, 500, 503):
            return False
        return bool(_CF_HYPERDRIVE_CERT_CREATE_REJECT_RE.search(reason))
    return False


def _is_valid_wrong_password_rejection(p3: Mapping[str, Any]) -> bool:
    """R4: Accept Cloudflare Hyperdrive error code 2013 on create OR 28P01 / password auth failure on probe."""
    if p3.get("ok"):
        return False
    stage = str(p3.get("stage") or "")
    reason = str(p3.get("reason") or "")
    sqlstate = str(p3.get("sqlstate") or "")
    codes = set(int(c) for c in (p3.get("error_codes") or []))

    if stage == "hyperdrive_create":
        if CF_INVALID_DB_CREDENTIALS_CODE in codes:
            return True
        return bool(_AUTH_REJECTION_RE.search(reason))
    if stage == "probe_worker":
        return bool(_AUTH_REJECTION_RE.search(f"{sqlstate} {reason}"))
    return False


def _is_valid_db_unreachable_for_close(res: Mapping[str, Any]) -> bool:
    """R5: Strict close check — ONLY accept DB-unreachable errors; 401/CF API errors/bad config -> incomplete!"""
    if res.get("ok"):
        return False
    http_status = int(res.get("http_status") or 0)
    err_cls = str(res.get("error_class") or "").lower()
    reason = str(res.get("reason") or "")
    stage = str(res.get("stage") or "")

    # Explicitly reject auth/CF API errors as NOT proof of DB closed!
    if http_status in (401, 403, 404) or err_cls in ("unauthorized", "hyperdrive_missing", "cf_create_http_401", "cf_create_http_403", "cf_create_http_500"):
        return False
    if stage == "probe_worker":
        if err_cls in ("connection_refused", "timeout"):
            return True
        return bool(_DIRECT_CLOSED_RE.search(reason))
    if stage == "hyperdrive_create":
        if http_status >= 500 or http_status == 0:
            return False
        return bool(_DIRECT_CLOSED_RE.search(reason))
    return False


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
    wrong_pw = "wrong-" + py_secrets.token_hex(12)
    vault.add(wrong_pw)
    checks: dict[str, Any] = {}

    # 1. Cloudflare-origin WITH valid client cert + valid password -> MUST SUCCEED FIRST (prerequisite for R4!)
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

    # 2. Cloudflare-origin WITHOUT client cert -> MUST BE REJECTED strictly (F8 + R4)!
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
    if not _is_valid_no_cert_rejection(p2, with_cert_already_succeeded=True):
        raise WorkerPathError(
            "VERIFY_FAIL: Cloudflare no-cert probe did not produce valid client-certificate rejection "
            f"(stage={p2.get('stage')} error_class={p2.get('error_class')} codes={p2.get('error_codes')} "
            f"reason={sanitize_output_text(str(p2.get('reason') or ''), vault.values())})",
            exit_code=EXIT_ERROR,
            error_class="no_cert_wrong_rejection_reason",
        )
    checks["cf_no_cert_rejected_due_to_cert"] = True
    checks["cf_no_cert_rejection_stage"] = p2.get("stage")

    # 3. Cloudflare-origin WITH valid client cert + WRONG password -> MUST BE REJECTED (R4: 2013 or 28P01)!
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
    if not _is_valid_wrong_password_rejection(p3):
        raise WorkerPathError(
            "VERIFY_FAIL: Cloudflare valid-cert + wrong-password did not produce 2013/28P01 auth failure "
            f"(stage={p3.get('stage')} error_class={p3.get('error_class')} codes={p3.get('error_codes')} sqlstate={p3.get('sqlstate')})",
            exit_code=EXIT_ERROR,
            error_class="wrong_pw_non_auth_error",
        )
    checks["cf_wrong_password_rejected_28P01"] = True
    checks["cf_wrong_password_rejection_stage"] = p3.get("stage")

    # 4. Controller IAM connector query
    ctrl_res = run_controller_iam_connector_query(rt, proxy_port=controller_proxy_port, vault=vault)
    if int(ctrl_res) != 1:
        raise WorkerPathError("VERIFY_FAIL: controller connector query did not return 1", exit_code=EXIT_ERROR)
    checks["controller_connector_ok"] = True

    # 5. M1-c connector query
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
) -> tuple[dict[str, Any], list[str]]:
    """R1 + R5: Returns `(checks, incomplete_reasons)`.

    - If direct-with-cert SUCCEEDS -> raises `WorkerPathError(..., exit_code=EXIT_CLOSE_FAILED)`.
    - If CF probe gets 401/CF API error/missing creds, or connectors unavailable -> records in
      `incomplete_reasons` so caller exits `EXIT_CLOSE_UNVERIFIED` (5) instead of falsely claiming verified!
    """
    checks: dict[str, Any] = {}
    incomplete_reasons: list[str] = []

    if cf_client and public_ip and worker_role and worker_password and cf_ca_cert_id and cf_client_cert_id:
        try:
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
            if _is_valid_db_unreachable_for_close(res):
                checks["cf_direct_with_cert_rejected"] = True
                checks["cf_direct_rejection_class"] = res.get("error_class") or res.get("stage")
                checks["temp_hyperdrive_residue_count"] = 0
            else:
                checks["cf_direct_with_cert_rejected"] = False
                incomplete_reasons.append(
                    f"cf_probe_inconclusive:{res.get('error_class') or res.get('http_status') or 'unknown'}"
                )
        except WorkerPathError as exc:
            if exc.exit_code == EXIT_CLOSE_FAILED:
                raise
            incomplete_reasons.append(f"cf_probe_error:{_format_diag_error(exc, vault)}")
        except Exception as exc:
            incomplete_reasons.append(f"cf_probe_error:{_format_diag_error(exc, vault)}")
    else:
        incomplete_reasons.append("cf_probe_skipped_missing_receipt_or_credentials")

    if pg_spec is not None or rt.m1c_connector_probe is not None:
        try:
            m1c_res = (
                int(rt.m1c_connector_probe())
                if rt.m1c_connector_probe is not None
                else _run_m1c_connector_query(pg_spec, rt, vault)  # type: ignore[arg-type]
            )
            if m1c_res != 1:
                incomplete_reasons.append("m1c_connector_returned_non_1")
            else:
                checks["m1c_connector_ok"] = True
        except Exception as exc:
            incomplete_reasons.append(f"m1c_connector_error:{_format_diag_error(exc, vault)}")
    else:
        incomplete_reasons.append("m1c_connector_skipped_unavailable")

    if rt.controller_connector_probe is not None or controller_proxy_port is not None:
        try:
            ctrl_res = run_controller_iam_connector_query(rt, proxy_port=int(controller_proxy_port or 1), vault=vault)
            if int(ctrl_res) != 1:
                incomplete_reasons.append("controller_connector_returned_non_1")
            else:
                checks["controller_connector_ok"] = True
        except Exception as exc:
            incomplete_reasons.append(f"controller_connector_error:{_format_diag_error(exc, vault)}")

    return checks, incomplete_reasons


def verify_hyperdrive_readback(
    config: Mapping[str, Any],
    *,
    expected_db: str,
    expected_user: str,
    expected_ca_cert_id: str,
    expected_client_cert_id: str,
    max_origin_connection_limit: int,
) -> None:
    caching = config.get("caching")
    if not isinstance(caching, Mapping) or caching.get("disabled") is not True:
        raise WorkerPathError("READBACK_FAIL: Hyperdrive caching.disabled is NOT true", exit_code=EXIT_ERROR, error_class="hyperdrive_caching_enabled")
    mtls = config.get("mtls")
    if not isinstance(mtls, Mapping):
        raise WorkerPathError("READBACK_FAIL: Hyperdrive mtls block missing", exit_code=EXIT_ERROR)
    if mtls.get("sslmode") != "verify-ca":
        raise WorkerPathError(f"READBACK_FAIL: Hyperdrive mtls.sslmode={mtls.get('sslmode')!r} != 'verify-ca'", exit_code=EXIT_ERROR)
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

    target_cf_cidrs = fetch_cloudflare_ipv4_cidrs(url=cf_ips_url, http_get=rt.http_get, forbidden_ips=[pub_ip] if pub_ip else ())

    expiry_report: dict[str, Any] | None = None
    if receipt_path is not None and receipt_path.is_file():
        rcpt = load_receipt(receipt_path)
        exp_ts = rcpt.get("cert_expires_at")
        if isinstance(exp_ts, str) and exp_ts.strip():
            expiry_report = evaluate_cert_expiry(exp_ts, now=rt.now_fn(), warn_days=warn_days)

    return redact_receipt(
        {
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
                "connectorEnforcement": extract_connector_enforcement(settings),
                "authorizedNetworks_count": len(current_cidrs),
                "authorizedNetworks_sha256": cidrs_digest(current_cidrs),
            },
            "planned_changes": {
                "atomic_single_patch": True,
                "fields": {
                    "settings.ipConfiguration.sslMode": {"from": ip_cfg.get("sslMode"), "to": TARGET_SSL_MODE},
                    "settings.ipConfiguration.authorizedNetworks": {
                        "from_count": len(current_cidrs),
                        "to_count": len(target_cf_cidrs),
                        "to_sha256": cidrs_digest(target_cf_cidrs),
                        "source_url": cf_ips_url,
                    },
                    "settings.connectorEnforcement": {
                        "from": extract_connector_enforcement(settings),
                        "to": OPEN_CONNECTOR_ENFORCEMENT,
                    },
                },
            },
            "worker_role_plan": {
                "worker_role": worker_role,
                "grant_schemas": list(schemas),
                "origin_connection_limit": int(role_spec["default_hyperdrive_origin_limit"]),
                "connection_budget": budget.to_dict(),
            },
            "cert_expiry": expiry_report,
            "restart_risk": RESTART_RISK_NOTE,
        },
        secrets=v.values(),
    )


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
    wei_go: str,
    instance: str = FORMAL_INSTANCE,
    worker_role: str = "sv_trade",
    worker_password: str | None = None,
    grant_schemas: Sequence[str] = DEFAULT_WORKER_GRANT_SCHEMAS,
    cert_common_name: str | None = None,
    hyperdrive_pool: int = DEFAULT_HYPERDRIVE_POOL,
    controller_conns: int = DEFAULT_CONTROLLER_CONNS,
    m1c_reserve: int = DEFAULT_M1C_RESERVE,
    receipt_path: Path | None = None,
    replace_existing_certs: bool = False,
    warn_days: int = DEFAULT_EXPIRY_WARN_DAYS,
    discord_webhook_url: str | None = None,
    kv_namespace_id: str | None = None,
    vault: SecretVault | None = None,
) -> dict[str, Any]:
    v = vault if vault is not None else SecretVault()
    go_recorded = assert_wei_go_text(wei_go, "prepare")
    inst = assert_allowlisted_instance(instance)
    role_spec = validate_worker_role(worker_role)
    schemas = validate_grant_schemas(grant_schemas)

    # R6: Protect existing receipt with active certs from silent overwrite!
    carried_pending: list[dict[str, Any]] = []
    carried_revocations: list[str] = []
    if receipt_path is not None and receipt_path.is_file():
        existing = load_receipt(receipt_path)
        has_existing_certs = bool(
            existing.get("cf_client_cert_id") or existing.get("cf_ca_cert_id") or existing.get("cert_common_name")
        )
        if has_existing_certs and not replace_existing_certs:
            raise WorkerPathError(
                "REFUSED: receipt already contains existing certificate IDs; reuse this receipt for "
                "`open`/`connect`/`rotate`, or pass --replace-existing-certs to move old IDs into pending_cf_cert_deletions",
                exit_code=EXIT_REFUSED,
                error_class="receipt_has_existing_certs",
            )
        if has_existing_certs and existing.get("hyperdrive_id") and not str(existing.get("status") or "").startswith("CLOSE_OK"):
            raise WorkerPathError(
                "REFUSED: this receipt belongs to a connected Hyperdrive; use `rotate` (or `close` first), "
                "never --replace-existing-certs, or live connections would lose their cert",
                exit_code=EXIT_REFUSED,
                error_class="receipt_has_live_hyperdrive",
            )
        carried_pending = list(existing.get("pending_cf_cert_deletions") or [])
        carried_revocations = list(existing.get("pending_cloudsql_cert_revocations") or [])
        if existing.get("cert_common_name"):
            carried_revocations.append(str(existing["cert_common_name"]))
        for key in ("cf_client_cert_id", "cf_ca_cert_id"):
            old_id = str(existing.get(key) or "").strip()
            if old_id:
                carried_pending.append({"cert_id": old_id, "deleted": False, "pending": True, "reason": "replaced_by_prepare"})

    desc = describe_instance(rt, inst, v)
    server_ca_pem, server_ca_exp = extract_server_ca(desc)

    pw = worker_password if worker_password is not None else read_secret_from_gcp(rt, str(role_spec["pass_secret"]), v)
    v.add(pw)

    cn = cert_common_name or f"{CERT_COMMON_NAME_PREFIX}{rt.now_fn().strftime('%Y%m%d%H%M%S')}"
    if not _SAFE_COMMON_NAME_RE.fullmatch(cn):
        raise WorkerPathError(f"REFUSED: invalid cert common name {cn!r}", exit_code=EXIT_REFUSED)

    state_receipt: dict[str, Any] = {
        "command": "prepare",
        "status": "IN_PROGRESS",
        "timestamp": _utc_now_iso(rt.now_fn()),
        "wei_go": go_recorded,
        "instance": inst,
        "database": FORMAL_DB,
        "network_settings_modified": False,
        "worker_role": worker_role,
        "cert_common_name": cn,
        "pending_cf_cert_deletions": carried_pending,
        "pending_cloudsql_cert_revocations": carried_revocations,
    }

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

    # S1: Best-effort enable Hyperdrive mTLS binding after cert upload.
    bind_results: dict[str, Any] = {}
    for label, cid in (("ca", state_receipt["cf_ca_cert_id"]), ("client", state_receipt["cf_client_cert_id"])):
        try:
            bind_results[label] = cf_client.set_hyperdrive_mtls_binding(cid, enabled=True)
        except Exception as exc:
            bind_results[label] = {"cert_id": cid, "enabled": True, "ok": False, "warning": _format_diag_error(exc, v)}
    state_receipt["mtls_bind"] = bind_results

    state_receipt["status"] = "PREPARE_OK"
    state_receipt["timestamp"] = _utc_now_iso(rt.now_fn())
    final_receipt = _save_receipt_if_path(receipt_path, state_receipt, v)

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
    cf_client_factory: Callable[[], CloudflareApiClient | None] | None = None,
    worker_role: str | None = None,
    worker_password: str | None = None,
    worker_password_factory: Callable[[str], str | None] | None = None,
    cf_ca_cert_id: str | None = None,
    cf_client_cert_id: str | None = None,
    pg_spec: fpc.PgConnSpec | None = None,
    pg_spec_factory: Callable[[], fpc.PgConnSpec | None] | None = None,
    controller_proxy_port: int | None = None,
    disable_worker_login: bool = False,
    receipt_path: Path | None = None,
    vault: SecretVault | None = None,
    print_recovery_on_failure: bool = True,
    close_retries: int = DEFAULT_CLOSE_PATCH_RETRIES,
    strict_verify: bool = True,
) -> dict[str, Any]:
    """`close` (R1 + R5 + R6 + F5 + S5):

    Phase A (ALWAYS FIRST!): Sends close patch + readback BEFORE reading receipt, passwords, or
    opening PG connections! Even if listing pending ops fails, STILL sends the patch and retries!
    Phase B (AFTER Cloud SQL is confirmed CLOSED): Loads receipt (preserving ALL existing fields
    per R6), resolves optional secrets/PG/CF client, runs strict verification (R5). If Phase B
    cannot complete -> saves receipt with `CLOSE_OK_VERIFICATION_INCOMPLETE` and exits distinct
    `EXIT_CLOSE_UNVERIFIED` (5) (when `strict_verify=True`), printing recovery command!
    """
    v = vault if vault is not None else SecretVault()
    if worker_password:
        v.add(worker_password)
    inst = assert_allowlisted_instance(instance)

    # ------------------------------------------------------------------
    # PHASE A: ALWAYS SEND RECOVERY PATCH & READBACK FIRST (R1)!
    # ------------------------------------------------------------------
    phase_a_warnings: list[str] = []
    try:
        before_settings: dict[str, Any] | None = None
        pub_ip: str | None = None
        try:
            before_desc = describe_instance(rt, inst, v, retries=2)
            before_settings = before_desc["settings"]
            try:
                pub_ip = extract_public_ip(before_desc, v)
            except WorkerPathError:
                pub_ip = None
        except Exception as exc:
            before_settings = None
            phase_a_warnings.append(f"initial_describe_failed:{_format_diag_error(exc, v)}")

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
            # R1: Listing ops failure MUST NOT skip sending the close patch!
            try:
                wait_for_no_pending_operations(rt, inst, v)
            except Exception as exc:
                phase_a_warnings.append(f"ops_list_before_patch_failed:{_format_diag_error(exc, v)}")
            try:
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

        try:
            wait_for_no_pending_operations(rt, inst, v)
        except Exception as exc:
            phase_a_warnings.append(f"ops_list_after_patch_failed:{_format_diag_error(exc, v)}")

        after_desc = describe_instance(rt, inst, v, retries=DEFAULT_READBACK_RETRIES)
        after_settings = after_desc["settings"]
        after_ip_cfg = after_settings.get("ipConfiguration") or {}
        if pub_ip is None:
            try:
                pub_ip = extract_public_ip(after_desc, v)
            except WorkerPathError:
                pub_ip = None

        verify_authorized_networks_readback(after_settings, ())
        after_conn_enf = extract_connector_enforcement(after_settings)
        if after_conn_enf != CLOSED_CONNECTOR_ENFORCEMENT:
            raise WorkerPathError(
                f"CLOSE_READBACK_FAIL: connectorEnforcement={after_conn_enf!r} != {CLOSED_CONNECTOR_ENFORCEMENT!r}",
                exit_code=EXIT_CLOSE_FAILED,
            )
        if after_ip_cfg.get("sslMode") != TARGET_SSL_MODE:
            raise WorkerPathError(
                f"CLOSE_READBACK_FAIL: sslMode={after_ip_cfg.get('sslMode')!r} != {TARGET_SSL_MODE!r}",
                exit_code=EXIT_CLOSE_FAILED,
            )
        if before_settings is not None:
            assert_only_allowed_settings_changed(before_settings, after_settings)
    except (Exception, OperationInterruptedError) as exc:
        safe_reason = sanitize_output_text(str(exc), v.values())
        existing_rcpt, _ = _try_load_receipt(receipt_path)
        fail_receipt = {
            **existing_rcpt,
            "command": "close",
            "status": "CLOSE_FAILED",
            "closed_readback_ok": False,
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

    # ------------------------------------------------------------------
    # PHASE B: POST-CLOSE RECEIPT PRESERVATION & STRICT VERIFICATION (R1/R5/R6)
    # ------------------------------------------------------------------
    incomplete_reasons: list[str] = []
    existing_rcpt, rcpt_err = _try_load_receipt(receipt_path)
    if rcpt_err and (receipt_path is not None):
        incomplete_reasons.append(rcpt_err)

    eff_role = worker_role or str(existing_rcpt.get("worker_role") or "sv_trade")
    eff_ca_id = cf_ca_cert_id or (str(existing_rcpt.get("cf_ca_cert_id")) if existing_rcpt.get("cf_ca_cert_id") else None)
    eff_cl_id = cf_client_cert_id or (str(existing_rcpt.get("cf_client_cert_id")) if existing_rcpt.get("cf_client_cert_id") else None)

    eff_pg_spec = pg_spec
    if eff_pg_spec is None and pg_spec_factory is not None:
        try:
            eff_pg_spec = pg_spec_factory()
            if eff_pg_spec is not None:
                for sec in eff_pg_spec.secrets:
                    v.add(sec)
        except Exception as exc:
            incomplete_reasons.append(f"admin_pg_unavailable:{_format_diag_error(exc, v)}")

    eff_cf_client = cf_client
    if eff_cf_client is None and cf_client_factory is not None:
        try:
            eff_cf_client = cf_client_factory()
        except Exception as exc:
            incomplete_reasons.append(f"cf_client_unavailable:{_format_diag_error(exc, v)}")

    eff_worker_pw = worker_password
    if eff_worker_pw is None and worker_password_factory is not None and eff_ca_id and eff_cl_id:
        try:
            eff_worker_pw = worker_password_factory(eff_role)
            if eff_worker_pw:
                v.add(eff_worker_pw)
        except Exception as exc:
            incomplete_reasons.append(f"worker_password_unavailable:{_format_diag_error(exc, v)}")

    role_login_disabled = False
    if disable_worker_login:
        if eff_pg_spec is None:
            incomplete_reasons.append("disable_worker_login_skipped_pg_unavailable")
        else:
            try:
                conn_cm = rt.pg_connect_fn(eff_pg_spec) if rt.pg_connect_fn is not None else eff_pg_spec.open_connection(autocommit=False)
                with conn_cm as conn:
                    disable_worker_role_login(conn, worker_role=eff_role)
                role_login_disabled = True
            except Exception as exc:
                incomplete_reasons.append(f"disable_worker_login_failed:{_format_diag_error(exc, v)}")

    try:
        verify_checks, verify_incomplete = verify_close_connectivity(
            rt,
            cf_client=eff_cf_client,
            public_ip=pub_ip,
            worker_role=eff_role,
            worker_password=eff_worker_pw,
            cf_ca_cert_id=eff_ca_id,
            cf_client_cert_id=eff_cl_id,
            pg_spec=eff_pg_spec,
            controller_proxy_port=controller_proxy_port,
            vault=v,
        )
        incomplete_reasons.extend(verify_incomplete)
    except WorkerPathError as exc:
        # Direct connection STILL SUCCEEDED -> hard EXIT_CLOSE_FAILED (4)!
        safe_reason = sanitize_output_text(str(exc), v.values())
        if print_recovery_on_failure:
            sys.stderr.write(f"CLOSE_FAILED: {safe_reason}\n")
            sys.stderr.write(f"RECOVERY_NOTE: {SAFE_WAIT_OPS_NOTE}\n")
            sys.stderr.write(f"RECOVERY_COMMAND: {SAFE_RECOVERY_COMMAND}\n")
        raise

    # R6: Preserve ALL existing receipt fields (cf_ca_cert_id, cf_client_cert_id, hyperdrive_id, expiry, etc.)!
    verification_complete = len(incomplete_reasons) == 0
    receipt: dict[str, Any] = {
        **existing_rcpt,
        "command": "close",
        "status": "CLOSE_OK" if verification_complete else "CLOSE_OK_VERIFICATION_INCOMPLETE",
        "closed_readback_ok": True,
        "verification_complete": verification_complete,
        "verification_incomplete_reasons": incomplete_reasons,
        "warnings": phase_a_warnings,
        "timestamp": _utc_now_iso(rt.now_fn()),
        "instance": inst,
        "readback": {
            "sslMode": after_ip_cfg.get("sslMode"),
            "connectorEnforcement": extract_connector_enforcement(after_settings),
            "authorizedNetworks_count": 0,
            "settings_drift_count": 0 if before_settings is not None else None,
        },
        "worker_role_login_disabled": role_login_disabled,
        "worker_role_login_note": (
            f"Role {eff_role} set back to NOLOGIN."
            if role_login_disabled
            else "Worker role LOGIN remains enabled (pass --disable-worker-login to revoke LOGIN)."
        ),
        "verification": verify_checks,
    }
    # Write receipt only if existing receipt wasn't corrupt (or write alongside preserved data).
    saved = _save_receipt_if_path(receipt_path if not rcpt_err else None, receipt, v)

    if not verification_complete and strict_verify:
        msg = (
            f"CLOSED_VERIFICATION_INCOMPLETE: Cloud SQL IS closed (authorizedNetworks=[], "
            f"connectorEnforcement=REQUIRED, sslMode={TARGET_SSL_MODE}), but post-close verification "
            f"could not complete: {incomplete_reasons}"
        )
        if print_recovery_on_failure:
            sys.stderr.write(msg + "\n")
            sys.stderr.write(f"RECOVERY_NOTE: {SAFE_WAIT_OPS_NOTE}\n")
            sys.stderr.write(f"RECOVERY_COMMAND: {SAFE_RECOVERY_COMMAND}\n")
        raise WorkerPathError(msg, exit_code=EXIT_CLOSE_UNVERIFIED, error_class="close_unverified", receipt=saved)

    return saved


def execute_open_patches(rt: WorkerPathRuntime, *, instance: str, patch_steps: Sequence[PatchStep], vault: SecretVault) -> int:
    validate_patch_sequence(patch_steps)
    executed = 0
    for idx, step in enumerate(patch_steps):
        args = patch_step_to_gcloud_args(instance, step, async_mode=True)
        run_sql_patch_async_and_wait(rt, instance=instance, patch_args=args, label=f"sql instances patch (open step {idx + 1}/{len(patch_steps)})", vault=vault)
        executed += 1
        if len(patch_steps) == 2 and idx == 0:
            wait_for_no_pending_operations(rt, instance, vault)
            mid_desc = describe_instance(rt, instance, vault)
            mid_ssl = ((mid_desc.get("settings") or {}).get("ipConfiguration") or {}).get("sslMode")
            if mid_ssl != TARGET_SSL_MODE:
                raise WorkerPathError(
                    f"READBACK_FAIL: split step 1 did not lock sslMode={TARGET_SSL_MODE} (got {mid_ssl!r}); refusing step 2",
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
    v = vault if vault is not None else SecretVault()
    v.add(worker_password)
    inst = assert_allowlisted_instance(instance)
    validate_worker_role(worker_role)
    go_recorded = assert_wei_go_text(wei_go, "open")

    # ------------------------------------------------------------------
    # F6 + R6 + S2 FULL PREFLIGHT (0 Cloud SQL writes if ANY check fails!)
    # ------------------------------------------------------------------
    prep = load_receipt(prepare_receipt_path)
    if prep.get("status") not in OPEN_REUSABLE_RECEIPT_STATUSES:
        raise WorkerPathError(
            f"REFUSED: receipt status {prep.get('status')!r} is not reusable for open "
            f"(allowed: {sorted(OPEN_REUSABLE_RECEIPT_STATUSES)})",
            exit_code=EXIT_REFUSED,
        )
    if prep.get("instance") != inst or prep.get("worker_role") != worker_role:
        raise WorkerPathError("REFUSED: receipt instance or worker_role does not match target", exit_code=EXIT_REFUSED)
    if prep.get("worker_role_login_disabled") is True:
        raise WorkerPathError(
            "REFUSED: Worker role LOGIN was disabled by `close --disable-worker-login`; "
            "run `prepare --replace-existing-certs` first",
            exit_code=EXIT_REFUSED,
            error_class="worker_login_disabled",
        )
    cf_ca_cert_id = str(prep.get("cf_ca_cert_id") or "").strip()
    cf_client_cert_id = str(prep.get("cf_client_cert_id") or "").strip()
    cert_expires_at = str(prep.get("cert_expires_at") or "").strip()
    if not cf_ca_cert_id or not cf_client_cert_id or not cert_expires_at:
        raise WorkerPathError("REFUSED: receipt missing cf_ca_cert_id, cf_client_cert_id, or cert_expires_at", exit_code=EXIT_REFUSED)
    exp_eval = evaluate_cert_expiry(cert_expires_at, now=rt.now_fn())
    if exp_eval["status"] == "expired":
        raise WorkerPathError("REFUSED: prepared client certificate is already expired", exit_code=EXIT_REFUSED)

    validate_probe_bundle_ready(rt.probe_dir, require_node_modules=rt.require_probe_node_modules)
    if rt.wrangler_runner is None:
        resolve_wrangler_bin(explicit_bin=str(rt.wrangler_bin) if rt.wrangler_bin else None)

    # S2: Pre-check for leftover temp probe Workers or temp Hyperdrives BEFORE opening DB!
    residual_workers = [w for w in cf_client.list_workers_scripts() if w.startswith(PROBE_WORKER_PREFIX)]
    if residual_workers:
        raise WorkerPathError(
            f"REFUSED: {len(residual_workers)} leftover temporary probe Worker(s) found on Cloudflare before open; clean them first",
            exit_code=EXIT_REFUSED,
            error_class="residual_probe_workers",
        )
    residual_hds = [h for h in cf_client.list_hyperdrive_configs() if str(h.get("name") or "").startswith(TEMP_HYPERDRIVE_PREFIX)]
    if residual_hds:
        raise WorkerPathError(
            f"REFUSED: {len(residual_hds)} leftover temporary Hyperdrive config(s) found on Cloudflare before open; clean them first",
            exit_code=EXIT_REFUSED,
            error_class="residual_temp_hyperdrives",
        )

    before_desc = describe_instance(rt, inst, v)
    if str(before_desc.get("state") or "").upper() != "RUNNABLE":
        raise WorkerPathError(f"REFUSED: Cloud SQL instance state is {before_desc.get('state')!r}, expected RUNNABLE", exit_code=EXIT_REFUSED)
    pending_ops = list_pending_sql_operations(rt, inst, v)
    if pending_ops:
        raise WorkerPathError(f"REFUSED: {len(pending_ops)} Cloud SQL operation(s) already in progress; wait before running open", exit_code=EXIT_REFUSED)
    before_settings = before_desc["settings"]
    before_nets = extract_authorized_network_cidrs(before_settings)
    before_conn_enf = extract_connector_enforcement(before_settings)
    if before_conn_enf != CLOSED_CONNECTOR_ENFORCEMENT or len(before_nets) != 0:
        raise WorkerPathError(
            f"REFUSED: instance is not in clean closed baseline "
            f"(connectorEnforcement={before_conn_enf!r}, authorizedNetworks_count={len(before_nets)})",
            exit_code=EXIT_REFUSED,
        )
    pub_ip = extract_public_ip(before_desc, v)

    cf_client.get_mtls_certificate(cf_ca_cert_id)
    cf_client.get_mtls_certificate(cf_client_cert_id)

    if _run_m1c_connector_query(pg_spec, rt, v) != 1:
        raise WorkerPathError("REFUSED: preflight M1-c connector check failed", exit_code=EXIT_REFUSED)
    if run_controller_iam_connector_query(rt, proxy_port=controller_proxy_port, vault=v) != 1:
        raise WorkerPathError("REFUSED: preflight controller IAM connector check failed", exit_code=EXIT_REFUSED)

    cf_cidrs = fetch_cloudflare_ipv4_cidrs(url=cf_ips_url, http_get=rt.http_get, forbidden_ips=(pub_ip,))
    patch_steps = tuple(patch_steps_override) if patch_steps_override is not None else build_open_patch_plan(cf_cidrs)
    validate_patch_sequence(patch_steps)

    handlers_installed, prev_handlers = _install_signal_handlers(rt.install_signal_handlers)
    out_rcpt_path = receipt_path or prepare_receipt_path
    patch_started = False
    try:
        _save_receipt_if_path(
            out_rcpt_path,
            {**prep, "command": "open", "status": "IN_PROGRESS", "timestamp": _utc_now_iso(rt.now_fn()), "wei_go": go_recorded},
            v,
        )

        patch_started = True
        patch_calls = execute_open_patches(rt, instance=inst, patch_steps=patch_steps, vault=v)

        wait_for_no_pending_operations(rt, inst, v)
        after_desc = describe_instance(rt, inst, v, retries=DEFAULT_READBACK_RETRIES)
        after_settings = after_desc["settings"]
        after_ip_cfg = after_settings.get("ipConfiguration") or {}

        if after_ip_cfg.get("sslMode") != TARGET_SSL_MODE:
            raise WorkerPathError(f"READBACK_FAIL: sslMode={after_ip_cfg.get('sslMode')!r} != {TARGET_SSL_MODE!r}", exit_code=EXIT_OPEN_ROLLED_BACK)
        after_conn_enf = extract_connector_enforcement(after_settings)
        if after_conn_enf != OPEN_CONNECTOR_ENFORCEMENT:
            raise WorkerPathError(f"READBACK_FAIL: connectorEnforcement={after_conn_enf!r} != {OPEN_CONNECTOR_ENFORCEMENT!r}", exit_code=EXIT_OPEN_ROLLED_BACK)
        verify_authorized_networks_readback(after_settings, cf_cidrs)
        assert_only_allowed_settings_changed(before_settings, after_settings)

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
                "connectorEnforcement": extract_connector_enforcement(after_settings),
                "authorizedNetworks_count": len(cf_cidrs),
                "authorizedNetworks_sha256": cidrs_digest(cf_cidrs),
                "pending_operations_count": 0,
                "settings_drift_count": 0,
            },
            "verification": verify_checks,
        }
        return _save_receipt_if_path(out_rcpt_path, receipt, v)

    except BaseException as open_exc:
        if not patch_started:
            raise
        is_interrupted = isinstance(open_exc, OperationInterruptedError)
        safe_open_reason = sanitize_output_text(str(open_exc), v.values())
        _mask_signals(handlers_installed)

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
                strict_verify=False,  # Don't falsely escalate to CLOSE_FAILED if Cloud SQL closed cleanly!
            )
        except WorkerPathError as close_exc:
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
        _restore_signal_handlers(handlers_installed, prev_handlers)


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
    """`connect` (R2 signal guard + F9 auto-close + S3 default limit 20)."""
    v = vault if vault is not None else SecretVault()
    v.add(worker_password)
    inst = assert_allowlisted_instance(instance)
    role_spec = validate_worker_role(worker_role)
    go_recorded = assert_wei_go_text(wei_go, "connect")
    eff_conn_limit = validate_origin_connection_limit(worker_role, origin_connection_limit)
    if not cf_ca_cert_id or not cf_client_cert_id:
        raise WorkerPathError("REFUSED: cf_ca_cert_id and cf_client_cert_id are required (run prepare first)", exit_code=EXIT_REFUSED)
    validate_probe_bundle_ready(rt.probe_dir, require_node_modules=rt.require_probe_node_modules)
    if rt.wrangler_runner is None:
        resolve_wrangler_bin(explicit_bin=str(rt.wrangler_bin) if rt.wrangler_bin else None)

    existing_rcpt: dict[str, Any] = {}
    if receipt_path is not None and receipt_path.is_file():
        existing_rcpt = load_receipt(receipt_path)

    desc = describe_instance(rt, inst, v)
    pub_ip = extract_public_ip(desc, v)

    # Refuse BEFORE the auto-close block: a second `connect` must never close a database that is serving
    # live traffic, and must never orphan the Hyperdrive that `rotate` tracks through this receipt.
    known_hd_id = str(existing_rcpt.get("hyperdrive_id") or "")
    if any(
        str(h.get("name") or "") == hyperdrive_name or (known_hd_id and str(h.get("id") or "") == known_hd_id)
        for h in cf_client.list_hyperdrive_configs()
    ):
        raise WorkerPathError(
            "REFUSED: the formal Hyperdrive already exists (0 changes made, database settings untouched); "
            "use `rotate` to change its cert, or delete it on purpose first",
            exit_code=EXIT_REFUSED,
            error_class="hyperdrive_already_exists",
        )
    if any(w.startswith(PROBE_WORKER_PREFIX) for w in cf_client.list_workers_scripts()):
        raise WorkerPathError(
            "REFUSED: leftover temporary probe Worker found (0 changes made); delete it, then rerun connect",
            exit_code=EXIT_REFUSED,
            error_class="residual_probe_workers",
        )

    # R2: Install INT/TERM/HUP signal handlers for `connect` too!
    handlers_installed, prev_handlers = _install_signal_handlers(rt.install_signal_handlers)
    hd_id: str | None = None
    try:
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

        _save_receipt_if_path(
            receipt_path,
            {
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
            },
            v,
        )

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
    except BaseException as conn_exc:
        is_interrupted = isinstance(conn_exc, OperationInterruptedError)
        _mask_signals(handlers_installed)
        hd_deleted = False
        if hd_id is None:
            # Create may have been applied even though we never saw the reply; the name was free before.
            try:
                hd_id = next(
                    (str(h["id"]) for h in cf_client.list_hyperdrive_configs() if h.get("name") == hyperdrive_name and h.get("id")),
                    None,
                )
            except Exception:
                hd_id = None
        if hd_id is not None:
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
            strict_verify=False,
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
            exit_code=EXIT_INTERRUPTED_ROLLED_BACK if is_interrupted else EXIT_OPEN_ROLLED_BACK,
            receipt=fail_doc,
        ) from None
    finally:
        _restore_signal_handlers(handlers_installed, prev_handlers)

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
    """`rotate` (R2 + R3 + S1 + Rule 7): Records new_cn BEFORE create, marks `swapped_possible`
    BEFORE Hyperdrive PATCH, reads back Hyperdrive to CONFIRM old cert BEFORE revoking new cert;
    if rollback fails -> keeps BOTH certs, writes `ROTATE_ROLLBACK_FAILED`, exits distinct code 6."""
    v = vault if vault is not None else SecretVault()
    inst = assert_allowlisted_instance(instance)
    prev_rcpt = load_receipt(receipt_path)

    hd_id = str(prev_rcpt.get("hyperdrive_id") or "").strip()
    live_cf_cert_id = ""
    if hd_id:
        try:
            live_cf_cert_id = str((cf_client.get_hyperdrive_config(hd_id).get("mtls") or {}).get("mtls_certificate_id") or "")
        except CloudflareApiError as exc:
            if not (resume_cleanup_only and exc.http_status == 404):
                raise
            hd_id = ""  # Hyperdrive already deleted: no live traffic, cleanup may continue.
    if hd_id and live_cf_cert_id != str(prev_rcpt.get("cf_client_cert_id") or "").strip():
        # An earlier rotate stopped after the swap. Rolling back to the receipt's cert could point live
        # traffic at a revoked cert, so take over the cert that is really in use, or refuse.
        cand = {**(prev_rcpt.get("preserved_new_cert") or {}), **(prev_rcpt.get("rotate_in_progress") or {})}
        if not live_cf_cert_id or cand.get("new_cf_cert_id") != live_cf_cert_id or not cand.get("new_cert_common_name"):
            raise WorkerPathError(
                "REFUSED: Hyperdrive uses a client cert that this receipt does not know (0 changes made); "
                "point Hyperdrive back to the receipt's cert or fix the receipt first",
                exit_code=EXIT_REFUSED,
                error_class="hyperdrive_cert_unknown",
            )
        prev_rcpt = {
            **prev_rcpt,
            "cert_common_name": cand["new_cert_common_name"],
            "cf_client_cert_id": live_cf_cert_id,
            "pending_cf_cert_deletions": [
                *(prev_rcpt.get("pending_cf_cert_deletions") or []),
                {"cert_id": prev_rcpt.get("cf_client_cert_id"), "deleted": False, "pending": True, "reason": "superseded"},
            ],
            "pending_cloudsql_cert_revocations": [
                *(prev_rcpt.get("pending_cloudsql_cert_revocations") or []),
                prev_rcpt.get("cert_common_name"),
            ],
        }
        prev_rcpt.pop("rotate_in_progress", None)
        prev_rcpt.pop("preserved_new_cert", None)
        prev_rcpt = atomic_write_receipt(receipt_path, prev_rcpt, v)

    active_cn = str(prev_rcpt.get("cert_common_name") or "").strip()
    still_unrevoked = [
        cn
        for cn in dict.fromkeys(str(c) for c in (prev_rcpt.get("pending_cloudsql_cert_revocations") or []) if c)
        if cn != active_cn and not revoke_cloudsql_client_cert(rt, instance=inst, common_name=cn, vault=v)
    ]

    existing_pending = list(prev_rcpt.get("pending_cf_cert_deletions") or [])
    still_pending: list[dict[str, Any]] = []
    drained_ids: list[str] = []
    for item in existing_pending:
        cid = str(item.get("cert_id") if isinstance(item, Mapping) else item).strip()
        if not cid or cid == live_cf_cert_id:
            continue
        res = delete_cf_cert_with_1476_retry(
            cf_client, cid, max_retries=delete_retries, backoff_sec=delete_backoff_sec, sleep_fn=rt.sleep_fn, now_fn=rt.now_fn
        )
        if res.get("deleted"):
            drained_ids.append(cid)
        else:
            still_pending.append(res)
    prev_rcpt = {**prev_rcpt, "pending_cloudsql_cert_revocations": still_unrevoked}

    if resume_cleanup_only:
        updated = {
            **prev_rcpt,
            "command": "rotate",
            "status": "CLEANUP_OK" if not (still_pending or still_unrevoked) else "CLEANUP_STILL_PENDING_1476" if still_pending else "CLEANUP_STILL_PENDING_REVOKE",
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
    if not _SAFE_COMMON_NAME_RE.fullmatch(new_cn):
        raise WorkerPathError(f"REFUSED: invalid new cert common name {new_cn!r}", exit_code=EXIT_REFUSED)

    handlers_installed, prev_handlers = _install_signal_handlers(rt.install_signal_handlers)
    new_cert_attempted = False
    new_cf_cert_id: str | None = None
    swapped_possible = False
    eff_conn_limit = int(prev_rcpt.get("origin_connection_limit") or role_spec["default_hyperdrive_origin_limit"])

    try:
        # R3: Record new cert common name BEFORE sending client-certs create!
        atomic_write_receipt(
            receipt_path,
            {
                **prev_rcpt,
                "command": "rotate",
                "status": "IN_PROGRESS",
                "timestamp": _utc_now_iso(rt.now_fn()),
                "rotate_in_progress": {"new_cert_common_name": new_cn, "cert_issue_attempted": True},
            },
            v,
        )
        new_cert_attempted = True
        new_cert = issue_client_cert(rt, instance=inst, common_name=new_cn, vault=v)

        uploaded = cf_client.upload_mtls_certificate(
            name=f"{inst}-client-{new_cn}",
            certificate_pem=new_cert["cert_pem"],
            private_key_pem=new_cert["private_key_pem"],
            ca=False,
        )
        new_cf_cert_id = str(uploaded["id"])
        try:
            cf_client.set_hyperdrive_mtls_binding(new_cf_cert_id, enabled=True)
        except Exception:
            pass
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

        # R3: Mark `swapped_possible = True` BEFORE calling Hyperdrive PATCH (handles client timeout after server applied)!
        swapped_possible = True
        cf_client.patch_hyperdrive_mtls(
            hd_id,
            ca_certificate_id=ca_cert_id,
            mtls_certificate_id=new_cf_cert_id,
            sslmode="verify-ca",
            caching_disabled=True,
            origin_connection_limit=eff_conn_limit,
        )
        hd_rb = cf_client.get_hyperdrive_config(hd_id)
        verify_hyperdrive_readback(
            hd_rb,
            expected_db=FORMAL_DB,
            expected_user=role,
            expected_ca_cert_id=ca_cert_id,
            expected_client_cert_id=new_cf_cert_id,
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
        rt.sleep_fn(DEFAULT_ROTATE_SETTLE_SEC)
    except BaseException as rot_exc:
        is_interrupted = isinstance(rot_exc, OperationInterruptedError)
        _mask_signals(handlers_installed)
        safe_reason = sanitize_output_text(str(rot_exc), v.values())

        # R3: If Hyperdrive swap was attempted, MUST roll back AND readback-confirm old cert BEFORE revoking new cert!
        rollback_confirmed_old = not swapped_possible
        rollback_error_msg: str | None = None
        if swapped_possible:
            try:
                cf_client.patch_hyperdrive_mtls(
                    hd_id,
                    ca_certificate_id=ca_cert_id,
                    mtls_certificate_id=old_cf_cert_id,
                    sslmode="verify-ca",
                    caching_disabled=True,
                    origin_connection_limit=eff_conn_limit,
                )
                rb_after = cf_client.get_hyperdrive_config(hd_id)
                active_mtls_id = ((rb_after.get("mtls") or {}).get("mtls_certificate_id")) if isinstance(rb_after, Mapping) else None
                if active_mtls_id == old_cf_cert_id:
                    rollback_confirmed_old = True
                else:
                    rollback_error_msg = f"hyperdrive_readback_still_points_to:{active_mtls_id!r}"
            except Exception as rb_exc:
                rollback_error_msg = _format_diag_error(rb_exc, v)

        if not rollback_confirmed_old:
            # R3: NEVER revoke new cert when Hyperdrive rollback is unconfirmed! Keep BOTH old & new certs!
            fail_doc = {
                **prev_rcpt,
                "command": "rotate",
                "status": "ROTATE_ROLLBACK_FAILED",
                "timestamp": _utc_now_iso(rt.now_fn()),
                "failure_reason": safe_reason,
                "rollback_failure_reason": rollback_error_msg,
                "both_certs_preserved": True,
                "preserved_new_cert": {
                    "new_cert_common_name": new_cn if new_cert_attempted else None,
                    "new_cf_cert_id": new_cf_cert_id,
                },
                "next_steps": SAFE_ROTATE_ROLLBACK_NEXT_STEPS,
                "pending_cf_cert_deletions": still_pending,
            }
            fail_doc.pop("rotate_in_progress", None)
            atomic_write_receipt(receipt_path, fail_doc, v)
            sys.stderr.write(f"ROTATE_ROLLBACK_FAILED: {rollback_error_msg}\n")
            sys.stderr.write(f"NEXT_STEPS: {SAFE_ROTATE_ROLLBACK_NEXT_STEPS}\n")
            _restore_signal_handlers(handlers_installed, prev_handlers)
            raise WorkerPathError(
                f"ROTATE_ROLLBACK_FAILED: {rollback_error_msg} | {SAFE_ROTATE_ROLLBACK_NEXT_STEPS}",
                exit_code=EXIT_ROTATE_ROLLBACK_FAILED,
                error_class="rotate_rollback_failed",
                receipt=fail_doc,
            ) from None

        # Rollback CONFIRMED Hyperdrive points to old cert -> now safe to revoke new cert!
        if new_cert_attempted and not revoke_cloudsql_client_cert(rt, instance=inst, common_name=new_cn, vault=v):
            still_unrevoked.append(new_cn)
        new_cf_del: dict[str, Any] | None = None
        if new_cf_cert_id:
            try:
                new_cf_del = delete_cf_cert_with_1476_retry(
                    cf_client, new_cf_cert_id, max_retries=1, backoff_sec=0.0, sleep_fn=rt.sleep_fn, now_fn=rt.now_fn
                )
                if new_cf_del.get("pending"):
                    still_pending.append(new_cf_del)
            except Exception:
                still_pending.append({"cert_id": new_cf_cert_id, "deleted": False, "pending": True, "reason": "rollback_cleanup_failed"})

        rollback_doc = {
            **prev_rcpt,
            "command": "rotate",
            "status": "ROTATE_INTERRUPTED_ROLLED_BACK" if is_interrupted else "ROTATE_FAILED_ROLLED_BACK",
            "timestamp": _utc_now_iso(rt.now_fn()),
            "failure_reason": safe_reason,
            "rollback_confirmed_old_cert": True,
            "rolled_back_new_cert": {
                "new_cert_common_name": new_cn if new_cert_attempted else None,
                "new_cf_cert_id": new_cf_cert_id,
                "cf_cert_delete": new_cf_del,
            },
            "pending_cf_cert_deletions": still_pending,
            "pending_cloudsql_cert_revocations": still_unrevoked,
        }
        rollback_doc.pop("rotate_in_progress", None)
        atomic_write_receipt(receipt_path, rollback_doc, v)
        _restore_signal_handlers(handlers_installed, prev_handlers)
        raise

    _mask_signals(handlers_installed)
    try:
        expiry_eval = evaluate_cert_expiry(new_cert["expiration_time"], now=rt.now_fn(), warn_days=warn_days)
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
                "cloudsql_revoked": False,
                "cf_cert_delete": {"cert_id": old_cf_cert_id, "deleted": False, "pending": True},
            },
            "drained_cf_cert_ids": drained_ids,
            "pending_cf_cert_deletions": [*still_pending, {"cert_id": old_cf_cert_id, "deleted": False, "pending": True}],
            "pending_cloudsql_cert_revocations": [*still_unrevoked, old_cn],
            "probe_worker": probe_result,
        }
        base_receipt.pop("rotate_in_progress", None)
        base_receipt.pop("preserved_new_cert", None)
        # The receipt must name the new cert BEFORE the old one is revoked: if revocation times out or the
        # process dies, the next rotate must never roll live traffic back to a revoked cert.
        atomic_write_receipt(receipt_path, base_receipt, v)

        old_revoked = revoke_cloudsql_client_cert(rt, instance=inst, common_name=old_cn, vault=v)
        if not old_revoked:
            still_unrevoked.append(old_cn)
            sys.stderr.write("ROTATE_WARNING: old client cert is NOT revoked yet; rerun `rotate --resume-cleanup-only`\n")

        try:
            old_cf_delete = delete_cf_cert_with_1476_retry(
                cf_client, old_cf_cert_id, max_retries=delete_retries, backoff_sec=delete_backoff_sec, sleep_fn=rt.sleep_fn, now_fn=rt.now_fn
            )
        except CloudflareApiError as exc:
            old_cf_delete = {"cert_id": old_cf_cert_id, "deleted": False, "pending": True, "reason": _format_diag_error(exc, v)}
        if old_cf_delete.get("pending"):
            still_pending.append(old_cf_delete)

        receipt: dict[str, Any] = {
            **base_receipt,
            "status": (
                "ROTATE_OK_PENDING_OLD_CERT_REVOKE"
                if still_unrevoked
                else "ROTATE_OK_PENDING_CF_CERT_CLEANUP" if still_pending else "ROTATE_OK"
            ),
            "rotated_from": {
                "cert_common_name": old_cn,
                "cf_client_cert_id": old_cf_cert_id,
                "cloudsql_revoked": old_revoked,
                "cf_cert_delete": old_cf_delete,
            },
            "pending_cf_cert_deletions": still_pending,
            "pending_cloudsql_cert_revocations": still_unrevoked,
        }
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
        _restore_signal_handlers(handlers_installed, prev_handlers)


# ---------------------------------------------------------------------------
# CLI Argument Parser & Entrypoint (R1: close runs BEFORE PG/receipt/secrets!)
# ---------------------------------------------------------------------------
def _build_cf_client_from_env(rt: WorkerPathRuntime, vault: SecretVault, env: Mapping[str, str]) -> CloudflareApiClient:
    account_id = (env.get("CLOUDFLARE_ACCOUNT_ID") or "").strip()
    api_token = (env.get("CLOUDFLARE_API_TOKEN") or "").strip()
    if not account_id or not api_token:
        raise WorkerPathError(
            "REFUSED: CLOUDFLARE_ACCOUNT_ID and CLOUDFLARE_API_TOKEN env vars are required (never pass tokens in argv)",
            exit_code=EXIT_REFUSED,
        )
    return CloudflareApiClient(account_id=account_id, api_token=api_token, http_request=rt.cf_http_request, vault=vault)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="worker-path",
        description="Formal Cloud SQL Worker path setup, recovery, and cert rotation CLI (Card #978 r3).",
    )
    sub = parser.add_subparsers(dest="subcommand", required=True)

    def _add_common(p: argparse.ArgumentParser, *, default_role: str | None = "sv_trade", mutating: bool = False) -> None:
        fpc.add_formal_target_args(p)
        p.add_argument("--worker-role", default=default_role, help="Dedicated Worker PG role (sv_trade or sv_worker_bg).")
        p.add_argument("--receipt", default=None, help="Path to sanitized JSON receipt file.")
        p.add_argument("--warn-days", type=int, default=DEFAULT_EXPIRY_WARN_DAYS, help="Cert expiry warning threshold (days).")
        p.add_argument("--wrangler-bin", default=None, help="Explicit path to wrangler executable.")
        if mutating:
            p.add_argument("--execute", action="store_true", help="Required explicit execution confirmation gate.")

    p_plan = sub.add_parser("plan", help="Strictly read-only plan of current Cloud SQL settings, 3 target fields, and budget.")
    _add_common(p_plan, default_role="sv_trade", mutating=False)
    p_plan.add_argument("--cf-ips-url", default=CF_IPV4_TEXT_URL)
    p_plan.add_argument("--grant-schemas", default="learning")
    p_plan.add_argument("--hyperdrive-pool", type=int, default=DEFAULT_HYPERDRIVE_POOL)
    p_plan.add_argument("--controller-conns", type=int, default=DEFAULT_CONTROLLER_CONNS)
    p_plan.add_argument("--m1c-reserve", type=int, default=DEFAULT_M1C_RESERVE)
    p_plan.add_argument("--max-connections", type=int, default=DEFAULT_MAX_CONNECTIONS)

    p_exp = sub.add_parser("check-expiry", help="Evaluate receipt cert expiry and dispatch existing Discord/KV alert (0 D1 tables).")
    _add_common(p_exp, default_role=None, mutating=False)
    p_exp.add_argument("--kv-namespace-id", default=None)

    p_prep = sub.add_parser("prepare", help="Enable worker role LOGIN (SCRAM-SHA-256), issue client cert, upload to Cloudflare (no network change).")
    _add_common(p_prep, default_role="sv_trade", mutating=True)
    p_prep.add_argument("--go", dest="wei_go", default=None, help="Required verbatim Wei approval text.")
    p_prep.add_argument("--cert-common-name", default=None)
    p_prep.add_argument("--grant-schemas", default="learning")
    p_prep.add_argument("--hyperdrive-pool", type=int, default=DEFAULT_HYPERDRIVE_POOL)
    p_prep.add_argument("--controller-conns", type=int, default=DEFAULT_CONTROLLER_CONNS)
    p_prep.add_argument("--m1c-reserve", type=int, default=DEFAULT_M1C_RESERVE)
    p_prep.add_argument("--replace-existing-certs", action="store_true", help="Explicitly replace certs in an existing receipt (moves old IDs to pending_cf_cert_deletions).")
    p_prep.add_argument("--kv-namespace-id", default=None)

    p_open = sub.add_parser("open", help="Preflight + atomic async 3-field patch + Cloudflare 3-probe + 2 connector checks + auto-close.")
    _add_common(p_open, default_role="sv_trade", mutating=True)
    p_open.add_argument("--go", dest="wei_go", default=None, help="Required verbatim Wei approval text.")
    p_open.add_argument("--cf-ips-url", default=CF_IPV4_TEXT_URL)
    p_open.add_argument("--controller-proxy-port", type=int, default=None)

    p_conn = sub.add_parser("connect", help="Create formal Hyperdrive via CF REST API JSON body + readback + temp probe Worker.")
    _add_common(p_conn, default_role=None, mutating=True)
    p_conn.add_argument("--go", dest="wei_go", default=None, help="Required verbatim Wei approval text.")
    p_conn.add_argument("--hyperdrive-name", default=DEFAULT_HYPERDRIVE_NAME)
    p_conn.add_argument("--origin-connection-limit", type=int, default=None)
    p_conn.add_argument("--cf-ca-cert-id", default=None)
    p_conn.add_argument("--cf-client-cert-id", default=None)
    p_conn.add_argument("--probe-url", default=None)
    p_conn.add_argument("--controller-proxy-port", type=int, default=None)

    p_close = sub.add_parser("close", help="Recovery: ALWAYS send close patch + readback first, then verify.")
    _add_common(p_close, default_role=None, mutating=True)
    p_close.add_argument("--disable-worker-login", action="store_true")
    p_close.add_argument("--controller-proxy-port", type=int, default=None)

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
    # Covers the whole command: temp key files are shredded on TERM/HUP and `close` prints the recovery line.
    handlers_installed, prev_handlers = _install_signal_handlers(rt.install_signal_handlers and cmd in mutating_cmds)

    try:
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
        if cmd in ("prepare", "open", "connect"):
            assert_wei_go_text(getattr(args, "wei_go", None), cmd)
        if cmd in ("prepare", "open", "rotate"):
            sys.stderr.write(RESTART_RISK_NOTE + "\n")

        inst = assert_allowlisted_instance(getattr(args, "formal_instance", None))
        rcpt_path = Path(args.receipt) if args.receipt else None

        # R1: `close` validates ONLY formal args/env cleanliness, then runs `cmd_close` IMMEDIATELY
        # BEFORE resolving admin PG password, reading receipt, or reading worker password!
        if cmd == "close":
            fpc.assert_formal_target_args(args.formal_instance, args.formal_db, args.formal_proxy_port)
            fpc.assert_formal_env_clean(env_map)
            ctrl_port = int(args.controller_proxy_port or args.formal_proxy_port)
            out = cmd_close(
                rt,
                instance=inst,
                worker_role=args.worker_role,
                cf_client_factory=lambda: (
                    _build_cf_client_from_env(rt, vault, env_map)
                    if (env_map.get("CLOUDFLARE_ACCOUNT_ID") and env_map.get("CLOUDFLARE_API_TOKEN"))
                    else None
                ),
                worker_password_factory=lambda r: read_secret_from_gcp(rt, str(validate_worker_role(r)["pass_secret"]), vault),
                pg_spec_factory=lambda: fpc.resolve_cli_pg_target(
                    args, env=env_map, require_connection=True, formal_resolver=rt.formal_resolver
                ),
                controller_proxy_port=ctrl_port,
                disable_worker_login=bool(args.disable_worker_login),
                receipt_path=rcpt_path,
                vault=vault,
                strict_verify=True,
            )
            sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False) + "\n")
            return EXIT_OK

        # Other commands resolve PG target strictly (formal vs PG_DSN mutual exclusion).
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
            cf_cli = _build_cf_client_from_env(rt, vault, env_map) if args.kv_namespace_id else None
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
                wei_go=str(args.wei_go),
                instance=inst,
                worker_role=args.worker_role,
                grant_schemas=schemas,
                cert_common_name=args.cert_common_name,
                hyperdrive_pool=args.hyperdrive_pool,
                controller_conns=args.controller_conns,
                m1c_reserve=args.m1c_reserve,
                receipt_path=rcpt_path,
                replace_existing_certs=bool(args.replace_existing_certs),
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

    except OperationInterruptedError as exc:
        sys.stderr.write(sanitize_output_text(str(exc), vault.values()) + "\n")
        return exc.exit_code
    except WorkerPathError as exc:
        sys.stderr.write(sanitize_output_text(str(exc), vault.values()) + "\n")
        return exc.exit_code
    except RuntimeError as exc:
        msg = sanitize_output_text(str(exc), vault.values())
        sys.stderr.write(msg + "\n")
        if cmd == "close":
            sys.stderr.write(f"NOT_CLOSED: nothing was sent. RECOVERY_COMMAND: {SAFE_RECOVERY_COMMAND}\n")
        return EXIT_REFUSED if "REFUSED:" in msg else EXIT_ERROR
    except Exception as exc:
        sys.stderr.write(sanitize_output_text(f"ERROR: {type(exc).__name__}: {exc}", vault.values()) + "\n")
        return EXIT_ERROR
    finally:
        _restore_signal_handlers(handlers_installed, prev_handlers)


if __name__ == "__main__":
    raise SystemExit(main())
