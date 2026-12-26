#!/usr/bin/env python3
"""Card #978: Formal Cloud SQL Worker Path Setup, Recovery, and Cert Rotation CLI.

Source SPEC: `output/cloudsql-worker-path-20261226/SPEC.md`

Subcommands (shared formal login via `formal_pg_conn.py`; M1-c executes):
  - `plan`    : Read-only. Prints current Cloud SQL settings, exact 3 target fields,
                Cloudflare IPv4 CIDR summary, worker role / max_connections budget
                formula, and cert expiry status (if receipt exists). Zero writes.
  - `prepare` : Issues Cloud SQL client cert (0600 temp key, deleted in finally),
                uploads client cert + server CA to Cloudflare via REST API JSON body,
                enables LOGIN + minimal grants for dedicated worker PG role
                (`sv_trade` or `sv_worker_bg`). NEVER changes Cloud SQL network settings.
  - `open`    : Single atomic patch updating ALL 3 settings simultaneously
                (`sslMode=TRUSTED_CLIENT_CERTIFICATE_REQUIRED`,
                 `authorizedNetworks` = official Cloudflare published IPv4 list,
                 `connectorEnforcement=NOT_REQUIRED`), followed by full `settings`
                snapshot diff, exact authorizedNetworks readback, and 5-way connectivity
                verification. Auto-runs `close` + post-close readback on ANY failure,
                timeout, readback mismatch, 4th-setting mutation, or SIGINT/SIGTERM.
  - `connect` : Creates formal Hyperdrive (`caching.disabled=true`, `verify-ca`, mTLS)
                via Cloudflare REST API JSON body (NEVER CLI argv for credentials!),
                reads back config, verifies via temporary probe Worker, deletes probe
                Worker and verifies 0 residue. Never modifies `worker/wrangler.toml`.
  - `close`   : Recovery — clears `authorizedNetworks=[]`, sets
                `connectorEnforcement=REQUIRED`, keeps
                `sslMode=TRUSTED_CLIENT_CERTIFICATE_REQUIRED`, runs full `settings`
                diff, verifies direct-with-cert rejected & connector still works.
                On failure, exits with distinct `EXIT_CLOSE_FAILED` (4) and prints a
                safe one-line copy-paste recovery command (0 IPs, 0 GCP project IDs).
  - `rotate`  : Zero-downtime client cert rotation — issues new cert, uploads & swaps
                onto Hyperdrive, verifies, THEN revokes old Cloud SQL cert and deletes
                old Cloudflare cert with bounded retry + resumable pending-cleanup on
                Cloudflare error code `1476` (non-fatal to rotation).

Security & Governance Invariants (SPEC Rules 1-8):
  - Rule 1: All 3 settings in ONE atomic patch; split-patch validator strictly requires
            `sslMode=TRUSTED_CLIENT_CERTIFICATE_REQUIRED` FIRST (verified by readback)
            and `authorizedNetworks` LAST.
  - Rule 2: Official Cloudflare IPv4 CIDRs only (`ips-v4` / `/client/v4/ips`); rejects
            `0.0.0.0/0`, `/32`, private/loopback/non-global IPs, empty/malformed lists;
            exact set & count equality on readback.
  - Rule 3: Full `settings` snapshot diff before vs after `open`/`close`; ANY change
            outside the 3 allowed fields (plus monotonic `settingsVersion`) fails closed
            and triggers recovery.
  - Rule 4: Dedicated worker role only (`sv_trade` / `sv_worker_bg`; forbids admin roles
            and `sv_controller`), minimal DML grants matching `roles.sql` /
            `grants_stage1.sql`, explicit `max_connections` budget validation & formula
            (`hyperdrive_pool + controller_conns + m1c_reserve < max_connections`).
  - Rule 5: Passwords, private keys, and API tokens exist ONLY in memory or `0600` temp
            files (zero-overwritten and unlinked in `finally`); NEVER in argv, stdout,
            stderr, or receipts.
  - Rule 6: Verification failure, readback mismatch, 4th-setting drift, timeout, or
            SIGINT/SIGTERM automatically triggers `close` + post-close readback.
            If `close` fails -> `EXIT_CLOSE_FAILED` (4) + safe one-line recovery cmd.
  - Rule 7: Cloudflare error `1476` ("cert still in use") handled with bounded retry +
            resumable `pending_cf_cert_deletions` state in receipt; never fails rotation.
  - Rule 8: Cert expiry timestamp written to receipt + 30-day pre-expiry alerting using
            existing Discord operator webhook and/or existing KV monitoring namespace
            (ZERO new D1 tables).
"""
from __future__ import annotations

import argparse
import contextlib
from dataclasses import dataclass, field
import datetime as dt
import hashlib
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
PROBE_WORKER_PREFIX = "stockvision-worker-path-probe-"
CERT_COMMON_NAME_PREFIX = "sv-worker-"

# Rule 6: Safe one-line copy-paste recovery command (ZERO IP addresses, ZERO GCP project IDs).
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

# Rule 8: 30-day pre-expiry alerting reusing existing Discord webhook / KV monitoring.
DEFAULT_EXPIRY_WARN_DAYS = 30
CERT_EXPIRY_KV_KEY = "cloudsql:worker_path:cert_expiry:v1"

# Rule 3: ONLY these 3 settings paths may mutate during open/close (plus monotonic settingsVersion).
ALLOWED_MUTATED_SETTINGS_PATHS: frozenset[str] = frozenset(
    {
        "ipConfiguration.sslMode",
        "ipConfiguration.authorizedNetworks",
        "ipConfiguration.connectorEnforcement",
    }
)

# Rule 2: Forbidden IPv4 ranges (RFC 6598 CGNAT etc. in addition to ipaddress private/loopback/etc.).
_CGNAT_NET = ipaddress.IPv4Network("100.64.0.0/10")

# Redaction regexes (layered on top of formal_pg_conn.sanitize_error_text).
_PEM_PRIVATE_KEY_RE = re.compile(
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
    re.MULTILINE,
)
_BEARER_TOKEN_RE = re.compile(r"(?i)(Bearer\s+)[A-Za-z0-9._~+/=-]{8,}")
_DISCORD_WEBHOOK_RE = re.compile(
    r"https?://(?:canary\.|ptb\.)?discord(?:app)?\.com/api(?:/v\d+)?/webhooks/\d+/[A-Za-z0-9._-]+",
    re.IGNORECASE,
)
_CF_ACCOUNT_PATH_RE = re.compile(r"/accounts/[0-9a-fA-F]{16,64}\b")
_SAFE_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
_SAFE_COMMON_NAME_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]{2,62}$")
_SAFE_WORKER_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{2,62}$")

# Error pattern proving a direct no-cert connection was rejected specifically because of client cert.
_CERT_REJECTION_RE = re.compile(
    r"(?:valid\s+client\s+certificate|certificate\s+required|client\s+certificate|"
    r"tlsv13?\s+alert\s+certificate\s+required|bad\s+certificate|ssl\s+connection\s+is\s+required|"
    r"no\s+pg_hba\.conf\s+entry.*ssl|handshake\s+failure.*cert|ssl\s+error|certificate\s+verify\s+failed)",
    re.IGNORECASE,
)
_AUTH_REJECTION_RE = re.compile(
    r"(?:password\s+authentication\s+failed|28P01|invalid\s+password|authentication\s+failed)",
    re.IGNORECASE,
)
_DIRECT_CLOSED_RE = re.compile(
    r"(?:connection\s+refused|timeout|timed\s+out|network\s+is\s+unreachable|"
    r"connector\s+enforcement|not\s+authorized|authorized\s+network|ECONNREFUSED|"
    r"could\s+not\s+connect|connection\s+reset|server\s+closed\s+the\s+connection)",
    re.IGNORECASE,
)


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------
class WorkerPathError(RuntimeError):
    """Fail-closed operational or validation error with explicit exit code."""

    def __init__(
        self,
        message: str,
        *,
        exit_code: int = EXIT_ERROR,
        receipt: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.exit_code = exit_code
        self.receipt = receipt


class OperationInterruptedError(WorkerPathError):
    """Raised by SIGINT/SIGTERM handler so open triggers automatic close."""

    def __init__(self, signum: int) -> None:
        super().__init__(
            f"Operation interrupted by signal {signum}",
            exit_code=EXIT_INTERRUPTED_ROLLED_BACK,
        )
        self.signum = signum


class UnexpectedSettingsDriftError(WorkerPathError):
    """Raised when Rule 3 full settings snapshot diff detects a 4th setting mutation."""

    def __init__(self, diffs: Sequence[dict[str, Any]]) -> None:
        paths = [str(d.get("path", "<unknown>")) for d in diffs]
        super().__init__(
            f"SETTINGS_DRIFT_DETECTED: unexpected settings mutated outside allowed 3 fields: {paths}",
            exit_code=EXIT_OPEN_ROLLED_BACK,
        )
        self.diffs = list(diffs)


class CloudflareApiError(WorkerPathError):
    """Structured Cloudflare REST API error preserving numeric error codes (e.g. 1476)."""

    def __init__(
        self,
        message: str,
        *,
        http_status: int,
        error_codes: Sequence[int] = (),
    ) -> None:
        super().__init__(message, exit_code=EXIT_ERROR)
        self.http_status = http_status
        self.error_codes = tuple(int(c) for c in error_codes)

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
        # For multi-line PEM private keys, also register individual non-header base64 body lines
        # so even a partial key snippet is scrubbed.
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
    """Scrub passwords, private keys, bearer tokens, webhooks, IPs, SA emails, and project IDs."""
    out = _PEM_PRIVATE_KEY_RE.sub("<redacted-private-key>", text or "")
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
    """Create a 0700 temp directory; shred all files inside and remove tree in finally."""
    raw_dir = tempfile.mkdtemp(prefix=prefix)
    os.chmod(raw_dir, 0o700)
    dir_path = Path(raw_dir)
    try:
        yield dir_path
    finally:
        for root, _dirs, files in os.walk(dir_path, topdown=False):
            for fname in files:
                shred_and_unlink(Path(root) / fname)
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
# Rule 2: Official Cloudflare IPv4 CIDR Validation & Exact Readback
# ---------------------------------------------------------------------------
def parse_and_validate_cf_ipv4_cidrs(
    raw_entries: Sequence[str],
    *,
    forbidden_ips: Iterable[str] = (),
) -> tuple[str, ...]:
    """Validate official Cloudflare published IPv4 CIDR list strictly (Rule 2).

    Rejects:
      - empty list
      - bare IP addresses without /prefix
      - malformed CIDR or IPv6 addresses
      - 0.0.0.0/0 or overly broad ranges (prefixlen < 8)
      - single-host /32 or overly narrow ranges (prefixlen > 28) — blocks Mac /32 IPs
      - private, loopback, link-local, multicast, reserved, unspecified, or CGNAT (100.64.0.0/10)
      - duplicate entries
      - any CIDR covering a caller-supplied forbidden IP (e.g. local host or DB public IP)
    """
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
    """Deterministic SHA-256 digest of sorted canonical CIDRs for sanitized logs/receipts."""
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
            req = urllib.request.Request(u, method="GET", headers={"User-Agent": "stockvision-worker-path/1"})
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
    """Extract raw authorizedNetworks values from Cloud SQL instance `settings`."""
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
        )


# ---------------------------------------------------------------------------
# Rule 3: Full `settings` Snapshot Diff (Before vs After open/close)
# ---------------------------------------------------------------------------
def _canonicalize_settings_value(path: str, value: Any) -> Any:
    """Canonicalize benign ordering in databaseFlags while preserving exact content."""
    if path == "databaseFlags" and isinstance(value, list):
        if all(isinstance(x, Mapping) for x in value):
            return sorted(
                (dict(x) for x in value),
                key=lambda item: (str(item.get("name", "")), str(item.get("value", ""))),
            )
    return value


def _is_valid_settings_version_bump(before: Any, after: Any) -> bool:
    """Cloud SQL increments settings.settingsVersion monotonically on every patch."""
    try:
        b_int = int(str(before))
        a_int = int(str(after))
        return a_int >= b_int >= 0
    except (TypeError, ValueError):
        return False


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
        b_norm = _canonicalize_settings_value(prefix, b_val)
        a_norm = _canonicalize_settings_value(prefix, a_val)
        if isinstance(b_norm, Mapping) and isinstance(a_norm, Mapping):
            all_keys = sorted(set(b_norm.keys()) | set(a_norm.keys()))
            for k in all_keys:
                child_path = f"{prefix}.{k}" if prefix else str(k)
                if child_path in allowed_paths:
                    continue
                if k not in b_norm:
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
    """Fail closed if ANY Cloud SQL setting outside the 3 allowed fields changed (Rule 3)."""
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
    """Build the canonical SINGLE atomic patch updating all 3 fields simultaneously (Rule 1)."""
    validated = parse_and_validate_cf_ipv4_cidrs(cf_cidrs)
    return (
        PatchStep(
            ssl_mode=TARGET_SSL_MODE,
            authorized_networks=validated,
            connector_enforcement=OPEN_CONNECTOR_ENFORCEMENT,
        ),
    )


def build_split_open_patch_plan(cf_cidrs: Sequence[str]) -> tuple[PatchStep, ...]:
    """Build the ONLY valid 2-step split order: sslMode FIRST, authorizedNetworks LAST (Rule 1)."""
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
    """Enforce Rule 1 strictly for both atomic (1-step) and split (2-step) patch sequences.

    Invariant: NEVER allow a window where authorizedNetworks are opened or
    connectorEnforcement is relaxed before sslMode=TRUSTED_CLIENT_CERTIFICATE_REQUIRED.
    """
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

    # 2-step split patch: Step 0 MUST enforce sslMode ONLY (no networks, no NOT_REQUIRED).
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


def patch_step_to_gcloud_args(instance: str, step: PatchStep) -> list[str]:
    """Convert a validated PatchStep into `gcloud sql instances patch` arguments."""
    args = ["sql", "instances", "patch", instance]
    if step.ssl_mode is not None:
        args.append(f"--ssl-mode={step.ssl_mode}")
    if step.authorized_networks is not None:
        args.append(f"--authorized-networks={','.join(step.authorized_networks)}")
    if step.connector_enforcement is not None:
        args.append(f"--connector-enforcement={step.connector_enforcement}")
    args.extend(["--quiet", "--no-user-output-enabled"])
    return args


# ---------------------------------------------------------------------------
# Rule 4: Worker Role, Minimal Grants & max_connections Budget
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class ConnectionBudget:
    """Explicit connection pool budget validated against PG `max_connections` (Rule 4)."""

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
    """Enforce Rule 4: dedicated worker role only; forbid admin roles and `sv_controller`."""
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
    """Validate requested minimal-grant schemas against known domain schemas."""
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
    """Validate Rule 4 `max_connections` budget fail-closed (`total < max_connections`)."""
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
    """Enable LOGIN on dedicated worker role and apply minimal DML grants (Rule 4)."""
    role_spec = validate_worker_role(worker_role)
    schemas = validate_grant_schemas(grant_schemas)
    if not worker_password or len(worker_password) < 16:
        raise WorkerPathError(
            "REFUSED: worker role password must be at least 16 characters",
            exit_code=EXIT_REFUSED,
        )
    vault.add(worker_password)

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

        # Set password and enable LOGIN strictly via format(%L) so password stays parameterized in protocol.
        cur.execute(
            f"DO $$ BEGIN EXECUTE format('ALTER ROLE %I WITH LOGIN NOCREATEDB NOCREATEROLE NOINHERIT "
            f"CONNECTION LIMIT %s PASSWORD %L', %s, %s, %s); END $$;",
            (worker_role, int(role_spec["conn_limit"]), worker_password),
        )
        cur.execute(f"REVOKE ALL ON DATABASE {q_db} FROM PUBLIC")
        cur.execute(f"REVOKE ALL ON DATABASE {q_db} FROM {q_role}")
        cur.execute(f"GRANT CONNECT ON DATABASE {q_db} TO {q_role}")
        cur.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")

        # Apply minimal DML grants ONLY on allowlisted schemas (matches grants_stage1.sql).
        for sc in schemas:
            q_sc = _q_ident(sc)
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

        # sv_compat USAGE + EXECUTE if present (needed by CHECK/DEFAULT expressions).
        cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = 'sv_compat'")
        if cur.fetchone() is not None:
            cur.execute(f"REVOKE ALL ON SCHEMA sv_compat FROM {q_role}")
            cur.execute(f"GRANT USAGE ON SCHEMA sv_compat TO {q_role}")
            cur.execute(f"GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA sv_compat TO {q_role}")

        # Revoke any accidental privileges on non-allowlisted domain schemas.
        for other_sc in ALLOWED_DOMAIN_SCHEMAS:
            if other_sc in schemas:
                continue
            cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (other_sc,))
            if cur.fetchone() is not None:
                q_other = _q_ident(other_sc)
                cur.execute(f"REVOKE ALL ON ALL TABLES IN SCHEMA {q_other} FROM {q_role}")
                cur.execute(f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA {q_other} FROM {q_role}")
                cur.execute(f"REVOKE ALL ON SCHEMA {q_other} FROM {q_role}")

        # Readback verification on worker role state.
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
        "role_conn_limit": int(role_spec["conn_limit"]),
        "grant_schemas": list(schemas),
        "budget": budget.to_dict(),
    }


# ---------------------------------------------------------------------------
# Rule 8: Cert Expiry Evaluation & 30-Day Pre-Expiry Alerting (0 New D1 Tables)
# ---------------------------------------------------------------------------
def parse_iso_utc(raw: str) -> dt.datetime:
    """Parse an ISO-8601 UTC timestamp strictly."""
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
    """Evaluate client cert expiration against the 30-day pre-expiry threshold (Rule 8)."""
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
    }

    # Optional monitoring KV sync (reuses existing monitoring KV namespace pattern, 0 new D1 tables).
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
        kv_client.put_kv_value(kv_namespace_id, CERT_EXPIRY_KV_KEY, json.dumps(kv_payload, sort_keys=True))
        result["kv_updated"] = True
        result["kv_key"] = CERT_EXPIRY_KV_KEY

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
            raise WorkerPathError(
                "REFUSED: Discord operator webhook URL must use https://",
                exit_code=EXIT_REFUSED,
            )
        body = json.dumps({"content": msg[:1900]}).encode("utf-8")
        headers = {"Content-Type": "application/json", "User-Agent": "stockvision-worker-path/1"}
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
        except Exception as exc:
            raise WorkerPathError(
                f"Discord operator alert delivery failed ({type(exc).__name__})",
                exit_code=EXIT_ERROR,
            ) from None
        if code < 200 or code >= 300:
            raise WorkerPathError(
                f"Discord operator alert delivery failed (HTTP {code})",
                exit_code=EXIT_ERROR,
            )
        result["discord_sent"] = True
    return result


# ---------------------------------------------------------------------------
# Cloudflare REST API Client (Rule 5: JSON Body Credentials, Rule 7: 1476)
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
            "User-Agent": "stockvision-worker-path/1",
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
        success = data.get("success")
        if status < 200 or status >= 300 or success is False:
            raise CloudflareApiError(
                sanitize_output_text(
                    f"Cloudflare API {method} failed http={status} codes={error_codes}",
                    self._vault.values(),
                ),
                http_status=status,
                error_codes=error_codes,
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
        """Upload CA or client mTLS cert via JSON request body (Rule 5)."""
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
        mtls_certificate_id: str,
        sslmode: str = "verify-ca",
        caching_disabled: bool = True,
    ) -> dict[str, Any]:
        """Create Hyperdrive config via REST API JSON body (Rule 5: zero argv password)."""
        self._vault.add(password)
        self._vault.add(host)
        body = {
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
            "mtls": {
                "ca_certificate_id": ca_certificate_id,
                "mtls_certificate_id": mtls_certificate_id,
                "sslmode": sslmode,
            },
        }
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

    def patch_hyperdrive_mtls(
        self,
        config_id: str,
        *,
        ca_certificate_id: str,
        mtls_certificate_id: str,
        sslmode: str = "verify-ca",
        caching_disabled: bool = True,
    ) -> dict[str, Any]:
        body = {
            "caching": {"disabled": bool(caching_disabled)},
            "mtls": {
                "ca_certificate_id": ca_certificate_id,
                "mtls_certificate_id": mtls_certificate_id,
                "sslmode": sslmode,
            },
        }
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
    """Delete a Cloudflare mTLS cert, handling error code 1476 with bounded retry + resumable state.

    CRITICAL (Rule 7): Remaining in `1476` after bounded retries returns `pending=True`
    and MUST NOT raise or mark rotation as failed.
    """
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
    direct_pg_probe: Callable[..., Any] | None = None
    controller_connector_probe: Callable[[], Any] | None = None
    m1c_connector_probe: Callable[[], Any] | None = None
    probe_worker_http_check: Callable[[str, str, float], tuple[int, str]] | None = None
    formal_resolver: Callable[[str, str, int | None], dict[str, Any]] | None = None
    pg_connect_fn: Callable[..., Any] | None = None
    sleep_fn: Callable[[float], None] = time.sleep
    now_fn: Callable[[], dt.datetime] = field(default_factory=lambda: (lambda: dt.datetime.now(dt.timezone.utc)))
    gcloud_timeout_sec: float = float(fpc.FORMAL_GCLOUD_TIMEOUT_SEC)
    wrangler_timeout_sec: float = 120.0
    install_signal_handlers: bool = True

    def run_gcloud(self, args: list[str], label: str, *, vault: SecretVault) -> str:
        if self.gcloud_runner is not None:
            try:
                return self.gcloud_runner(list(args), label, self.gcloud_timeout_sec)
            except WorkerPathError:
                raise
            except Exception as exc:
                raise WorkerPathError(
                    sanitize_output_text(f"gcloud {label} failed ({type(exc).__name__})", vault.values()),
                    exit_code=EXIT_ERROR,
                ) from None
        try:
            env = os.environ.copy()
            env["CLOUDSDK_CORE_DISABLE_FILE_LOGGING"] = "true"
            proc = subprocess.run(
                ["gcloud", *args, "--verbosity=error"],
                capture_output=True,
                text=True,
                env=env,
                timeout=self.gcloud_timeout_sec,
                check=False,
            )
        except subprocess.TimeoutExpired:
            raise WorkerPathError(f"gcloud {label} timed out", exit_code=EXIT_ERROR) from None
        except OSError as exc:
            raise WorkerPathError(f"gcloud {label} failed to launch ({type(exc).__name__})", exit_code=EXIT_ERROR) from None
        if proc.returncode != 0:
            raise WorkerPathError(
                f"gcloud {label} failed rc={proc.returncode} (stderr suppressed)",
                exit_code=EXIT_ERROR,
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
        try:
            proc = subprocess.run(
                ["wrangler", *args],
                input=stdin_text,
                capture_output=True,
                text=True,
                cwd=str(cwd) if cwd else None,
                timeout=self.wrangler_timeout_sec,
                check=False,
            )
        except subprocess.TimeoutExpired:
            raise WorkerPathError("wrangler command timed out", exit_code=EXIT_ERROR) from None
        except OSError as exc:
            raise WorkerPathError(f"wrangler failed to launch ({type(exc).__name__})", exit_code=EXIT_ERROR) from None
        return (
            proc.returncode,
            sanitize_output_text(proc.stdout or "", vault.values()),
            sanitize_output_text(proc.stderr or "", vault.values()),
        )


# ---------------------------------------------------------------------------
# Cloud SQL Instance Describe & Public IP Extraction
# ---------------------------------------------------------------------------
def describe_instance(rt: WorkerPathRuntime, instance: str, vault: SecretVault) -> dict[str, Any]:
    """Read full Cloud SQL instance metadata JSON and register sensitive fields in SecretVault."""
    raw = rt.run_gcloud(["sql", "instances", "describe", instance, "--format=json"], "sql instances describe", vault=vault)
    try:
        doc = json.loads(raw)
    except Exception:
        raise WorkerPathError("Failed to parse Cloud SQL instances describe JSON", exit_code=EXIT_ERROR) from None
    if not isinstance(doc, dict) or not isinstance(doc.get("settings"), dict):
        raise WorkerPathError("Cloud SQL instances describe missing `settings` object", exit_code=EXIT_ERROR)
    # Register project ID and instance IP addresses into SecretVault so they never leak to logs/receipts.
    if isinstance(doc.get("project"), str):
        vault.add(doc["project"])
    if isinstance(doc.get("connectionName"), str):
        vault.add(doc["connectionName"])
    for ip_entry in doc.get("ipAddresses") or []:
        if isinstance(ip_entry, Mapping) and isinstance(ip_entry.get("ipAddress"), str):
            vault.add(ip_entry["ipAddress"])
    return doc


def extract_public_ip(instance_doc: Mapping[str, Any], vault: SecretVault) -> str:
    """Extract Cloud SQL PRIMARY public IP strictly into memory (and register in SecretVault)."""
    for entry in instance_doc.get("ipAddresses") or []:
        if isinstance(entry, Mapping) and str(entry.get("type") or "").upper() == "PRIMARY":
            addr = str(entry.get("ipAddress") or "").strip()
            if addr:
                vault.add(addr)
                return addr
    raise WorkerPathError("Cloud SQL instance has no PRIMARY public IP address", exit_code=EXIT_ERROR)


def extract_server_ca(instance_doc: Mapping[str, Any]) -> tuple[str, str]:
    """Extract server CA PEM and expirationTime from Cloud SQL describe JSON."""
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
        # Pre-create 0600 key path or enforce 0600 immediately after gcloud writes it.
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
    # Key file & temp dir are shredded and deleted here!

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
# Direct & Connector Verification Probes (SPEC 驗收)
# ---------------------------------------------------------------------------
def _default_direct_pg_probe(
    *,
    host: str,
    port: int,
    dbname: str,
    user: str,
    password: str,
    server_ca_pem: str,
    client_cert_pem: str | None = None,
    client_key_pem: str | None = None,
    timeout_sec: int = 10,
) -> int:
    """Open a direct PostgreSQL TLS connection using 0600 temp PEM files (deleted in finally)."""
    import psycopg  # type: ignore

    with secure_temp_dir("sv-pg-probe-") as td:
        ca_file = write_0600_temp_file(td, "server-ca.pem", server_ca_pem)
        kwargs: dict[str, Any] = {
            "host": host,
            "port": int(port),
            "dbname": dbname,
            "user": user,
            "password": password,
            "sslmode": "verify-ca",
            "sslrootcert": str(ca_file),
            "connect_timeout": int(timeout_sec),
        }
        if client_cert_pem is not None and client_key_pem is not None:
            cert_file = write_0600_temp_file(td, "client-cert.pem", client_cert_pem)
            key_file = write_0600_temp_file(td, "client-key.pem", client_key_pem)
            kwargs["sslcert"] = str(cert_file)
            kwargs["sslkey"] = str(key_file)
        with psycopg.connect(**kwargs, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                row = cur.fetchone()
                return int(row[0]) if row else 0


def _run_m1c_connector_query(pg_spec: fpc.PgConnSpec, rt: WorkerPathRuntime) -> int:
    if rt.m1c_connector_probe is not None:
        return int(rt.m1c_connector_probe())
    if rt.pg_connect_fn is not None:
        with rt.pg_connect_fn(pg_spec) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                row = cur.fetchone()
                return int(row[0]) if row else 0
    with pg_spec.open_connection(autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            row = cur.fetchone()
            return int(row[0]) if row else 0


def verify_open_connectivity(
    rt: WorkerPathRuntime,
    *,
    public_ip: str,
    worker_role: str,
    worker_password: str,
    server_ca_pem: str,
    client_cert_pem: str,
    client_key_pem: str,
    pg_spec: fpc.PgConnSpec,
    vault: SecretVault,
) -> dict[str, Any]:
    """Run all 5 mandatory post-`open` verification checks (SPEC 驗收)."""
    probe = rt.direct_pg_probe or _default_direct_pg_probe
    wrong_pw = "wrong-" + py_secrets.token_hex(12)
    vault.add(wrong_pw)
    checks: dict[str, Any] = {}

    # 1. With valid client cert + valid password -> MUST SUCCEED
    try:
        res_ok = probe(
            host=public_ip,
            port=FORMAL_PG_PORT,
            dbname=FORMAL_DB,
            user=worker_role,
            password=worker_password,
            server_ca_pem=server_ca_pem,
            client_cert_pem=client_cert_pem,
            client_key_pem=client_key_pem,
        )
        if int(res_ok) != 1:
            raise WorkerPathError("VERIFY_FAIL: direct with-cert query did not return 1", exit_code=EXIT_ERROR)
        checks["direct_with_cert_ok"] = True
    except WorkerPathError:
        raise
    except Exception as exc:
        raise WorkerPathError(
            sanitize_output_text(f"VERIFY_FAIL: direct with-cert query failed ({type(exc).__name__})", vault.values()),
            exit_code=EXIT_ERROR,
        ) from None

    # 2. Without client cert -> MUST BE REJECTED specifically due to certificate
    try:
        probe(
            host=public_ip,
            port=FORMAL_PG_PORT,
            dbname=FORMAL_DB,
            user=worker_role,
            password=worker_password,
            server_ca_pem=server_ca_pem,
            client_cert_pem=None,
            client_key_pem=None,
        )
    except Exception as exc:
        err_msg = str(exc)
        if not _CERT_REJECTION_RE.search(err_msg):
            raise WorkerPathError(
                "VERIFY_FAIL: no-cert direct connection failed, but NOT due to client certificate rejection",
                exit_code=EXIT_ERROR,
            ) from None
        checks["direct_no_cert_rejected_due_to_cert"] = True
    else:
        raise WorkerPathError(
            "VERIFY_FAIL: direct connection WITHOUT client cert unexpectedly SUCCEEDED",
            exit_code=EXIT_ERROR,
        )

    # 3. Valid client cert + WRONG password -> MUST BE REJECTED (auth failure)
    try:
        probe(
            host=public_ip,
            port=FORMAL_PG_PORT,
            dbname=FORMAL_DB,
            user=worker_role,
            password=wrong_pw,
            server_ca_pem=server_ca_pem,
            client_cert_pem=client_cert_pem,
            client_key_pem=client_key_pem,
        )
    except Exception as exc:
        err_msg = str(exc)
        if not _AUTH_REJECTION_RE.search(err_msg):
            raise WorkerPathError(
                "VERIFY_FAIL: valid-cert + wrong-password failed, but NOT with authentication failure",
                exit_code=EXIT_ERROR,
            ) from None
        checks["direct_wrong_password_rejected"] = True
    else:
        raise WorkerPathError(
            "VERIFY_FAIL: direct connection with WRONG password unexpectedly SUCCEEDED",
            exit_code=EXIT_ERROR,
        )

    # 4. Controller connector query -> MUST SUCCEED
    if rt.controller_connector_probe is None:
        raise WorkerPathError(
            "VERIFY_FAIL: controller connector probe is required for open verification",
            exit_code=EXIT_ERROR,
        )
    try:
        ctrl_res = int(rt.controller_connector_probe())
        if ctrl_res != 1:
            raise WorkerPathError("VERIFY_FAIL: controller connector query did not return 1", exit_code=EXIT_ERROR)
        checks["controller_connector_ok"] = True
    except WorkerPathError:
        raise
    except Exception as exc:
        raise WorkerPathError(
            sanitize_output_text(f"VERIFY_FAIL: controller connector query failed ({type(exc).__name__})", vault.values()),
            exit_code=EXIT_ERROR,
        ) from None

    # 5. M1-c connector query (via formal_pg_conn.py local cloud-sql-proxy) -> MUST SUCCEED
    try:
        m1c_res = _run_m1c_connector_query(pg_spec, rt)
        if int(m1c_res) != 1:
            raise WorkerPathError("VERIFY_FAIL: M1-c connector query did not return 1", exit_code=EXIT_ERROR)
        checks["m1c_connector_ok"] = True
    except WorkerPathError:
        raise
    except Exception as exc:
        raise WorkerPathError(
            sanitize_output_text(f"VERIFY_FAIL: M1-c connector query failed ({type(exc).__name__})", vault.values()),
            exit_code=EXIT_ERROR,
        ) from None

    return checks


def verify_close_connectivity(
    rt: WorkerPathRuntime,
    *,
    public_ip: str | None,
    worker_role: str | None,
    worker_password: str | None,
    server_ca_pem: str | None,
    client_cert_pem: str | None,
    client_key_pem: str | None,
    pg_spec: fpc.PgConnSpec | None,
    vault: SecretVault,
) -> dict[str, Any]:
    """Run mandatory post-`close` verification: direct-with-cert rejected & connector OK (SPEC 驗收)."""
    checks: dict[str, Any] = {}

    if public_ip and worker_role and worker_password and server_ca_pem and client_cert_pem and client_key_pem:
        probe = rt.direct_pg_probe or _default_direct_pg_probe
        try:
            probe(
                host=public_ip,
                port=FORMAL_PG_PORT,
                dbname=FORMAL_DB,
                user=worker_role,
                password=worker_password,
                server_ca_pem=server_ca_pem,
                client_cert_pem=client_cert_pem,
                client_key_pem=client_key_pem,
            )
        except Exception as exc:
            if not _DIRECT_CLOSED_RE.search(str(exc)):
                # Still rejected, record rejection class cleanly.
                checks["direct_with_cert_rejected_class"] = type(exc).__name__
            checks["direct_with_cert_rejected"] = True
        else:
            raise WorkerPathError(
                "CLOSE_VERIFY_FAIL: direct connection WITH client cert still SUCCEEDED after close",
                exit_code=EXIT_CLOSE_FAILED,
            )

    if pg_spec is not None or rt.m1c_connector_probe is not None:
        try:
            m1c_res = (
                int(rt.m1c_connector_probe())
                if rt.m1c_connector_probe is not None
                else _run_m1c_connector_query(pg_spec, rt)  # type: ignore[arg-type]
            )
            if m1c_res != 1:
                raise WorkerPathError("CLOSE_VERIFY_FAIL: M1-c connector query did not return 1", exit_code=EXIT_CLOSE_FAILED)
            checks["m1c_connector_ok"] = True
        except WorkerPathError:
            raise
        except Exception as exc:
            raise WorkerPathError(
                sanitize_output_text(f"CLOSE_VERIFY_FAIL: M1-c connector query failed ({type(exc).__name__})", vault.values()),
                exit_code=EXIT_CLOSE_FAILED,
            ) from None

    if rt.controller_connector_probe is not None:
        try:
            if int(rt.controller_connector_probe()) != 1:
                raise WorkerPathError(
                    "CLOSE_VERIFY_FAIL: controller connector query did not return 1",
                    exit_code=EXIT_CLOSE_FAILED,
                )
            checks["controller_connector_ok"] = True
        except WorkerPathError:
            raise
        except Exception as exc:
            raise WorkerPathError(
                sanitize_output_text(f"CLOSE_VERIFY_FAIL: controller connector failed ({type(exc).__name__})", vault.values()),
                exit_code=EXIT_CLOSE_FAILED,
            ) from None

    return checks


# ---------------------------------------------------------------------------
# Temporary Probe Worker Helper (for `connect` & `rotate`, NEVER touches repo wrangler.toml)
# ---------------------------------------------------------------------------
_PROBE_WORKER_JS = """export default {
  async fetch(request, env) {
    const auth = request.headers.get("authorization") || "";
    if (!env.PROBE_AUTH_TOKEN || auth !== `Bearer ${env.PROBE_AUTH_TOKEN}`) {
      return new Response(JSON.stringify({ ok: false, error: "unauthorized" }), { status: 401 });
    }
    const { Client } = await import("pg");
    const client = new Client({ connectionString: env.HYPERDRIVE.connectionString });
    await client.connect();
    try {
      const res = await client.query("SELECT 1 AS ok");
      return new Response(JSON.stringify({ ok: true, result: Number(res.rows[0].ok) }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    } finally {
      await client.end();
    }
  },
};
"""


def run_temp_probe_worker(
    rt: WorkerPathRuntime,
    cf_client: CloudflareApiClient,
    *,
    hyperdrive_id: str,
    probe_worker_name: str | None = None,
    probe_url: str | None = None,
    vault: SecretVault,
) -> dict[str, Any]:
    """Deploy a temporary probe Worker in a 0700 temp dir, run SELECT 1, delete it, verify 0 residue."""
    worker_name = probe_worker_name or f"{PROBE_WORKER_PREFIX}{py_secrets.token_hex(4)}"
    if not _SAFE_WORKER_NAME_RE.fullmatch(worker_name) or not worker_name.startswith(PROBE_WORKER_PREFIX):
        raise WorkerPathError(
            f"REFUSED: probe worker name must start with {PROBE_WORKER_PREFIX!r}",
            exit_code=EXIT_REFUSED,
        )

    probe_token = py_secrets.token_urlsafe(32)
    vault.add(probe_token)

    deployed = False
    query_ok = False
    query_error: Exception | None = None
    delete_error: Exception | None = None

    with secure_temp_dir("sv-probe-worker-") as td:
        wrangler_toml = (
            f'name = "{worker_name}"\n'
            f'main = "index.mjs"\n'
            f'compatibility_date = "2026-12-01"\n'
            f'compatibility_flags = ["nodejs_compat"]\n\n'
            f"[[hyperdrive]]\n"
            f'binding = "HYPERDRIVE"\n'
            f'id = "{hyperdrive_id}"\n'
        )
        write_0600_temp_file(td, "wrangler.toml", wrangler_toml)
        write_0600_temp_file(td, "index.mjs", _PROBE_WORKER_JS)

        try:
            rc, out, _err = rt.run_wrangler(["deploy", "--config", str(td / "wrangler.toml")], cwd=td, vault=vault)
            if rc != 0:
                raise WorkerPathError(f"Temporary probe Worker deploy failed rc={rc}", exit_code=EXIT_ERROR)
            deployed = True

            # Pass PROBE_AUTH_TOKEN strictly via stdin (NEVER argv — Rule 5!).
            rc_sec, _, _ = rt.run_wrangler(
                ["secret", "put", "PROBE_AUTH_TOKEN", "--name", worker_name],
                stdin_text=probe_token + "\n",
                cwd=td,
                vault=vault,
            )
            if rc_sec != 0:
                raise WorkerPathError(f"Temporary probe Worker secret put failed rc={rc_sec}", exit_code=EXIT_ERROR)

            target_url = probe_url
            if not target_url:
                m = re.search(r"(https://[A-Za-z0-9._-]+\.workers\.dev)", out)
                if m:
                    target_url = m.group(1)
            if not target_url or not target_url.startswith("https://"):
                raise WorkerPathError(
                    "Temporary probe Worker deploy output did not yield an https:// probe URL",
                    exit_code=EXIT_ERROR,
                )
            vault.add(target_url)

            if rt.probe_worker_http_check is not None:
                status, body = rt.probe_worker_http_check(target_url, probe_token, 20.0)
            else:
                req = urllib.request.Request(
                    target_url,
                    method="GET",
                    headers={"Authorization": f"Bearer {probe_token}", "User-Agent": "stockvision-worker-path/1"},
                )
                with urllib.request.urlopen(req, timeout=20.0) as resp:
                    status = int(getattr(resp, "status", 200))
                    body = resp.read().decode("utf-8", errors="replace")

            if status != 200:
                raise WorkerPathError(f"Temporary probe Worker returned HTTP {status}", exit_code=EXIT_ERROR)
            parsed = json.loads(body or "{}")
            if not isinstance(parsed, dict) or parsed.get("ok") is not True or int(parsed.get("result", 0)) != 1:
                raise WorkerPathError("Temporary probe Worker query did not return ok=true result=1", exit_code=EXIT_ERROR)
            query_ok = True
        except Exception as exc:
            query_error = exc
        finally:
            if deployed:
                try:
                    cf_client.delete_worker_script(worker_name)
                except CloudflareApiError as exc:
                    if exc.http_status != 404:
                        delete_error = exc
                except Exception as exc:
                    delete_error = exc

    # Readback 0 residue regardless of query_error.
    remaining = [w for w in cf_client.list_workers_scripts() if w == worker_name or w.startswith(PROBE_WORKER_PREFIX)]
    if delete_error is not None:
        raise WorkerPathError(
            f"Temporary probe Worker deletion failed (residue_count={len(remaining)})",
            exit_code=EXIT_ERROR,
        ) from None
    if remaining:
        raise WorkerPathError(
            f"READBACK_FAIL: temporary probe Worker residue detected (residue_count={len(remaining)})",
            exit_code=EXIT_ERROR,
        )
    if query_error is not None:
        if isinstance(query_error, WorkerPathError):
            raise query_error
        raise WorkerPathError(
            sanitize_output_text(f"Temporary probe Worker query failed ({type(query_error).__name__})", vault.values()),
            exit_code=EXIT_ERROR,
        ) from None

    return {
        "probe_worker_name": worker_name,
        "probe_query_ok": query_ok,
        "probe_worker_deleted": True,
        "probe_worker_residue_count": 0,
    }


def verify_hyperdrive_readback(
    config: Mapping[str, Any],
    *,
    expected_db: str,
    expected_user: str,
    expected_ca_cert_id: str,
    expected_client_cert_id: str,
) -> None:
    """Fail-closed Hyperdrive readback: caching.disabled=true, verify-ca, mTLS cert IDs, db/user."""
    caching = config.get("caching")
    if not isinstance(caching, Mapping) or caching.get("disabled") is not True:
        raise WorkerPathError(
            "READBACK_FAIL: Hyperdrive caching.disabled is NOT true (C7 / GUARDRAIL-NEW-2 violation)",
            exit_code=EXIT_ERROR,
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


# ---------------------------------------------------------------------------
# Subcommand Implementations (plan / prepare / open / connect / close / rotate)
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
    discord_webhook_url: str | None = None,
    cf_client: CloudflareApiClient | None = None,
    kv_namespace_id: str | None = None,
    vault: SecretVault | None = None,
) -> dict[str, Any]:
    """Read-only `plan`: prints current Cloud SQL settings, exact 3 changes, budget, and expiry."""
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
            ev = evaluate_cert_expiry(exp_ts, now=rt.now_fn(), warn_days=warn_days)
            expiry_report = dispatch_cert_expiry_alert(
                ev,
                instance=inst,
                cert_common_name=str(rcpt.get("cert_common_name") or ""),
                discord_webhook_url=discord_webhook_url,
                kv_client=cf_client,
                kv_namespace_id=kv_namespace_id,
                http_post=rt.http_post,
                vault=v,
            )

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
            "connection_budget": budget.to_dict(),
        },
        "cert_expiry": expiry_report,
    }
    return redact_receipt(plan_doc, secrets=v.values())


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
    """`prepare`: Issue client cert, upload cert + CA to Cloudflare, enable worker role LOGIN.

    INVARIANT: NEVER modifies Cloud SQL network settings (`instances patch` is NEVER called).
    """
    v = vault if vault is not None else SecretVault()
    inst = assert_allowlisted_instance(instance)
    role_spec = validate_worker_role(worker_role)
    schemas = validate_grant_schemas(grant_schemas)

    desc = describe_instance(rt, inst, v)
    server_ca_pem, server_ca_exp = extract_server_ca(desc)

    cn = cert_common_name or f"{CERT_COMMON_NAME_PREFIX}{rt.now_fn().strftime('%Y%m%d%H%M%S')}"
    cert_info = issue_client_cert(rt, instance=inst, common_name=cn, vault=v)

    cf_ca = cf_client.upload_mtls_certificate(
        name=f"{inst}-server-ca-{cn}",
        certificate_pem=server_ca_pem,
        private_key_pem=None,
        ca=True,
    )
    cf_client_cert = cf_client.upload_mtls_certificate(
        name=f"{inst}-client-{cn}",
        certificate_pem=cert_info["cert_pem"],
        private_key_pem=cert_info["private_key_pem"],
        ca=False,
    )

    # Load worker role password strictly in memory from Secret Manager (unless injected).
    pw = worker_password
    if pw is None:
        pw = read_secret_from_gcp(rt, str(role_spec["pass_secret"]), v)
    v.add(pw)

    if rt.pg_connect_fn is not None:
        conn_cm = rt.pg_connect_fn(pg_spec)
    else:
        conn_cm = pg_spec.open_connection(autocommit=False)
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

    expiry_eval = evaluate_cert_expiry(cert_info["expiration_time"], now=rt.now_fn(), warn_days=warn_days)
    alert_result = dispatch_cert_expiry_alert(
        expiry_eval,
        instance=inst,
        cert_common_name=cn,
        discord_webhook_url=discord_webhook_url,
        kv_client=cf_client,
        kv_namespace_id=kv_namespace_id,
        http_post=rt.http_post,
        vault=v,
    )

    receipt: dict[str, Any] = {
        "command": "prepare",
        "status": "PREPARE_OK",
        "timestamp": _utc_now_iso(rt.now_fn()),
        "instance": inst,
        "database": FORMAL_DB,
        "network_settings_modified": False,
        "worker_role": worker_role,
        "role_setup": role_result,
        "cert_common_name": cn,
        "cert_sha1_fingerprint": cert_info["sha1_fingerprint"],
        "cert_expires_at": expiry_eval["cert_expires_at"],
        "server_ca_expires_at": server_ca_exp,
        "cf_ca_cert_id": str(cf_ca["id"]),
        "cf_client_cert_id": str(cf_client_cert["id"]),
        "expiry_alert": alert_result,
        "pending_cf_cert_deletions": [],
    }
    if receipt_path is not None:
        return atomic_write_receipt(receipt_path, receipt, v)
    return redact_receipt(receipt, secrets=v.values())


def cmd_close(
    rt: WorkerPathRuntime,
    *,
    instance: str = FORMAL_INSTANCE,
    worker_role: str | None = None,
    worker_password: str | None = None,
    client_cert_pem: str | None = None,
    client_key_pem: str | None = None,
    pg_spec: fpc.PgConnSpec | None = None,
    receipt_path: Path | None = None,
    vault: SecretVault | None = None,
    print_recovery_on_failure: bool = True,
) -> dict[str, Any]:
    """`close`: Recovery — clear authorizedNetworks=[], connectorEnforcement=REQUIRED, keep sslMode.

    On ANY failure: exits with distinct `EXIT_CLOSE_FAILED` (4) and prints safe one-line
    recovery command containing ZERO IP addresses and ZERO GCP project IDs (Rule 6).
    """
    v = vault if vault is not None else SecretVault()
    if worker_password:
        v.add(worker_password)
    if client_key_pem:
        v.add(client_key_pem)
    inst = assert_allowlisted_instance(instance)

    try:
        before_desc = describe_instance(rt, inst, v)
        before_settings = before_desc["settings"]
        pub_ip: str | None = None
        server_ca_pem: str | None = None
        try:
            pub_ip = extract_public_ip(before_desc, v)
        except WorkerPathError:
            pub_ip = None
        try:
            server_ca_pem, _ = extract_server_ca(before_desc)
        except WorkerPathError:
            server_ca_pem = None

        rt.run_gcloud(
            [
                "sql",
                "instances",
                "patch",
                inst,
                "--clear-authorized-networks",
                f"--connector-enforcement={CLOSED_CONNECTOR_ENFORCEMENT}",
                f"--ssl-mode={TARGET_SSL_MODE}",
                "--quiet",
                "--no-user-output-enabled",
            ],
            "sql instances patch (close)",
            vault=v,
        )

        after_desc = describe_instance(rt, inst, v)
        after_settings = after_desc["settings"]
        after_ip_cfg = after_settings.get("ipConfiguration") or {}

        # Verify exact target closed state.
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

        # Rule 3: Full settings snapshot diff on close too!
        assert_only_allowed_settings_changed(before_settings, after_settings)

        verify_checks = verify_close_connectivity(
            rt,
            public_ip=pub_ip,
            worker_role=worker_role,
            worker_password=worker_password,
            server_ca_pem=server_ca_pem,
            client_cert_pem=client_cert_pem,
            client_key_pem=client_key_pem,
            pg_spec=pg_spec,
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
                "settings_drift_count": 0,
            },
            "verification": verify_checks,
        }
        if receipt_path is not None:
            return atomic_write_receipt(receipt_path, receipt, v)
        return redact_receipt(receipt, secrets=v.values())
    except Exception as exc:
        safe_reason = sanitize_output_text(str(exc), v.values())
        if print_recovery_on_failure:
            sys.stderr.write(f"CLOSE_FAILED: {safe_reason}\n")
            sys.stderr.write(f"RECOVERY_COMMAND: {SAFE_RECOVERY_COMMAND}\n")
        raise WorkerPathError(
            f"CLOSE_FAILED: {safe_reason} | RECOVERY_COMMAND: {SAFE_RECOVERY_COMMAND}",
            exit_code=EXIT_CLOSE_FAILED,
        ) from None


def execute_open_patches(
    rt: WorkerPathRuntime,
    *,
    instance: str,
    patch_steps: Sequence[PatchStep],
    vault: SecretVault,
) -> int:
    """Validate and execute open patch steps (1 atomic step by default; guarded if 2-step split)."""
    validate_patch_sequence(patch_steps)
    executed = 0
    for idx, step in enumerate(patch_steps):
        args = patch_step_to_gcloud_args(instance, step)
        rt.run_gcloud(args, f"sql instances patch (open step {idx + 1}/{len(patch_steps)})", vault=vault)
        executed += 1
        # If split into 2 steps, verify sslMode is active BEFORE step 2 opens authorizedNetworks!
        if len(patch_steps) == 2 and idx == 0:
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
    pg_spec: fpc.PgConnSpec,
    worker_role: str = "sv_trade",
    worker_password: str,
    client_cert_pem: str,
    client_key_pem: str,
    instance: str = FORMAL_INSTANCE,
    cf_ips_url: str = CF_IPV4_TEXT_URL,
    patch_steps_override: Sequence[PatchStep] | None = None,
    receipt_path: Path | None = None,
    vault: SecretVault | None = None,
) -> dict[str, Any]:
    """`open`: Atomic 3-field patch + full settings diff + readback + 5-way verification + auto-close."""
    v = vault if vault is not None else SecretVault()
    v.add(worker_password)
    v.add(client_key_pem)
    inst = assert_allowlisted_instance(instance)
    validate_worker_role(worker_role)

    # Pre-flight (read-only): describe instance & fetch/validate official CF IPv4 list.
    before_desc = describe_instance(rt, inst, v)
    before_settings = before_desc["settings"]
    pub_ip = extract_public_ip(before_desc, v)
    server_ca_pem, _ = extract_server_ca(before_desc)

    cf_cidrs = fetch_cloudflare_ipv4_cidrs(
        url=cf_ips_url,
        http_get=rt.http_get,
        forbidden_ips=(pub_ip,),
    )
    patch_steps = tuple(patch_steps_override) if patch_steps_override is not None else build_open_patch_plan(cf_cidrs)
    # Validate patch sequence BEFORE touching Cloud SQL!
    validate_patch_sequence(patch_steps)

    # Install SIGINT/SIGTERM handlers to trigger automatic close on interruption (Rule 6).
    prev_int = None
    prev_term = None
    handlers_installed = False

    def _on_signal(signum: int, _frame: Any) -> None:
        raise OperationInterruptedError(signum)

    if rt.install_signal_handlers:
        try:
            prev_int = signal.getsignal(signal.SIGINT)
            prev_term = signal.getsignal(signal.SIGTERM)
            signal.signal(signal.SIGINT, _on_signal)
            signal.signal(signal.SIGTERM, _on_signal)
            handlers_installed = True
        except ValueError:
            handlers_installed = False

    patch_started = False
    try:
        patch_started = True
        patch_calls = execute_open_patches(rt, instance=inst, patch_steps=patch_steps, vault=v)

        # Readback full instance settings.
        after_desc = describe_instance(rt, inst, v)
        after_settings = after_desc["settings"]
        after_ip_cfg = after_settings.get("ipConfiguration") or {}

        # Verify all 3 target fields.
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

        # Rule 3: Full settings snapshot diff (catch ANY 4th setting mutation!).
        assert_only_allowed_settings_changed(before_settings, after_settings)

        # SPEC 驗收: 5-way connectivity verification.
        verify_checks = verify_open_connectivity(
            rt,
            public_ip=pub_ip,
            worker_role=worker_role,
            worker_password=worker_password,
            server_ca_pem=server_ca_pem,
            client_cert_pem=client_cert_pem,
            client_key_pem=client_key_pem,
            pg_spec=pg_spec,
            vault=v,
        )

        receipt: dict[str, Any] = {
            "command": "open",
            "status": "OPEN_OK",
            "timestamp": _utc_now_iso(rt.now_fn()),
            "instance": inst,
            "database": FORMAL_DB,
            "worker_role": worker_role,
            "patch_calls": patch_calls,
            "atomic_single_patch": patch_calls == 1,
            "readback": {
                "sslMode": after_ip_cfg.get("sslMode"),
                "connectorEnforcement": after_ip_cfg.get("connectorEnforcement"),
                "authorizedNetworks_count": len(cf_cidrs),
                "authorizedNetworks_sha256": cidrs_digest(cf_cidrs),
                "settings_drift_count": 0,
            },
            "verification": verify_checks,
        }
        if receipt_path is not None:
            return atomic_write_receipt(receipt_path, receipt, v)
        return redact_receipt(receipt, secrets=v.values())

    except Exception as open_exc:
        if not patch_started:
            raise
        is_interrupted = isinstance(open_exc, OperationInterruptedError)
        safe_open_reason = sanitize_output_text(str(open_exc), v.values())

        # Temporarily ignore repeated signals while running automatic close + readback (Rule 6 / #678 S4).
        if handlers_installed:
            signal.signal(signal.SIGINT, signal.SIG_IGN)
            signal.signal(signal.SIGTERM, signal.SIG_IGN)

        # Automatic close + post-close readback.
        close_receipt = cmd_close(
            rt,
            instance=inst,
            worker_role=worker_role,
            worker_password=worker_password,
            client_cert_pem=client_cert_pem,
            client_key_pem=client_key_pem,
            pg_spec=pg_spec,
            receipt_path=None,
            vault=v,
            print_recovery_on_failure=True,
        )

        rollback_receipt: dict[str, Any] = {
            "command": "open",
            "status": "OPEN_INTERRUPTED_ROLLED_BACK" if is_interrupted else "OPEN_FAILED_ROLLED_BACK",
            "timestamp": _utc_now_iso(rt.now_fn()),
            "instance": inst,
            "failure_reason": safe_open_reason,
            "auto_close": close_receipt,
        }
        if receipt_path is not None:
            rollback_receipt = atomic_write_receipt(receipt_path, rollback_receipt, v)
        else:
            rollback_receipt = redact_receipt(rollback_receipt, secrets=v.values())

        raise WorkerPathError(
            f"OPEN_ROLLED_BACK: {safe_open_reason}",
            exit_code=EXIT_INTERRUPTED_ROLLED_BACK if is_interrupted else EXIT_OPEN_ROLLED_BACK,
            receipt=rollback_receipt,
        ) from None
    finally:
        if handlers_installed:
            if prev_int is not None:
                signal.signal(signal.SIGINT, prev_int)
            if prev_term is not None:
                signal.signal(signal.SIGTERM, prev_term)


def cmd_connect(
    rt: WorkerPathRuntime,
    *,
    cf_client: CloudflareApiClient,
    instance: str = FORMAL_INSTANCE,
    worker_role: str = "sv_trade",
    worker_password: str,
    cf_ca_cert_id: str,
    cf_client_cert_id: str,
    hyperdrive_name: str = DEFAULT_HYPERDRIVE_NAME,
    probe_worker_name: str | None = None,
    probe_url: str | None = None,
    receipt_path: Path | None = None,
    vault: SecretVault | None = None,
) -> dict[str, Any]:
    """`connect`: Create formal Hyperdrive via CF REST API JSON body + readback + temp probe Worker."""
    v = vault if vault is not None else SecretVault()
    v.add(worker_password)
    inst = assert_allowlisted_instance(instance)
    validate_worker_role(worker_role)
    if not cf_ca_cert_id or not cf_client_cert_id:
        raise WorkerPathError(
            "REFUSED: cf_ca_cert_id and cf_client_cert_id are required (run prepare first)",
            exit_code=EXIT_REFUSED,
        )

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
    )
    hd_id = str(created["id"])

    # Mandatory readback before running probe Worker (C7 / GUARDRAIL-NEW-2).
    try:
        readback = cf_client.get_hyperdrive_config(hd_id)
        verify_hyperdrive_readback(
            readback,
            expected_db=FORMAL_DB,
            expected_user=worker_role,
            expected_ca_cert_id=cf_ca_cert_id,
            expected_client_cert_id=cf_client_cert_id,
        )
    except Exception:
        # Clean up misconfigured Hyperdrive config immediately.
        try:
            cf_client.delete_hyperdrive_config(hd_id)
        except Exception:
            pass
        raise

    probe_result = run_temp_probe_worker(
        rt,
        cf_client,
        hyperdrive_id=hd_id,
        probe_worker_name=probe_worker_name,
        probe_url=probe_url,
        vault=v,
    )

    existing_rcpt: dict[str, Any] = {}
    if receipt_path is not None and receipt_path.is_file():
        existing_rcpt = load_receipt(receipt_path)

    receipt: dict[str, Any] = {
        **existing_rcpt,
        "command": "connect",
        "status": "CONNECT_OK",
        "timestamp": _utc_now_iso(rt.now_fn()),
        "instance": inst,
        "database": FORMAL_DB,
        "worker_role": worker_role,
        "hyperdrive_id": hd_id,
        "hyperdrive_name": hyperdrive_name,
        "caching_disabled": True,
        "sslmode": "verify-ca",
        "cf_ca_cert_id": cf_ca_cert_id,
        "cf_client_cert_id": cf_client_cert_id,
        "probe_worker": probe_result,
    }
    if receipt_path is not None:
        return atomic_write_receipt(receipt_path, receipt, v)
    return redact_receipt(receipt, secrets=v.values())


def cmd_rotate(
    rt: WorkerPathRuntime,
    *,
    cf_client: CloudflareApiClient,
    receipt_path: Path,
    instance: str = FORMAL_INSTANCE,
    worker_role: str | None = None,
    worker_password: str | None = None,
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
    """`rotate`: Zero-downtime client cert rotation + Rule 7 1476 retry & resumable cleanup."""
    v = vault if vault is not None else SecretVault()
    if worker_password:
        v.add(worker_password)
    inst = assert_allowlisted_instance(instance)
    prev_rcpt = load_receipt(receipt_path)

    # First, attempt to drain any previously pending Cloudflare cert deletions (Rule 7 resume).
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

    pw = worker_password
    if pw is None:
        pw = read_secret_from_gcp(rt, str(role_spec["pass_secret"]), v)
    v.add(pw)

    desc = describe_instance(rt, inst, v)
    pub_ip = extract_public_ip(desc, v)
    server_ca_pem, server_ca_exp = extract_server_ca(desc)

    # Step 1: Issue NEW Cloud SQL client cert (old cert remains valid concurrently!).
    new_cn = new_cert_common_name or f"{CERT_COMMON_NAME_PREFIX}{rt.now_fn().strftime('%Y%m%d%H%M%S')}"
    if new_cn == old_cn:
        raise WorkerPathError("REFUSED: new cert common name must differ from old cert common name", exit_code=EXIT_REFUSED)
    new_cert = issue_client_cert(rt, instance=inst, common_name=new_cn, vault=v)

    # Step 2: Upload NEW cert + key to Cloudflare via JSON body.
    uploaded = cf_client.upload_mtls_certificate(
        name=f"{inst}-client-{new_cn}",
        certificate_pem=new_cert["cert_pem"],
        private_key_pem=new_cert["private_key_pem"],
        ca=False,
    )
    new_cf_cert_id = str(uploaded["id"])

    # Step 3: Swap Hyperdrive onto NEW cert + readback + verify BEFORE revoking old cert!
    swapped = False
    try:
        cf_client.patch_hyperdrive_mtls(
            hd_id,
            ca_certificate_id=ca_cert_id,
            mtls_certificate_id=new_cf_cert_id,
            sslmode="verify-ca",
            caching_disabled=True,
        )
        swapped = True
        hd_rb = cf_client.get_hyperdrive_config(hd_id)
        verify_hyperdrive_readback(
            hd_rb,
            expected_db=FORMAL_DB,
            expected_user=role,
            expected_ca_cert_id=ca_cert_id,
            expected_client_cert_id=new_cf_cert_id,
        )

        # Verify direct query with NEW cert AND temporary probe Worker query through Hyperdrive.
        probe = rt.direct_pg_probe or _default_direct_pg_probe
        direct_res = probe(
            host=pub_ip,
            port=FORMAL_PG_PORT,
            dbname=FORMAL_DB,
            user=role,
            password=pw,
            server_ca_pem=server_ca_pem,
            client_cert_pem=new_cert["cert_pem"],
            client_key_pem=new_cert["private_key_pem"],
        )
        if int(direct_res) != 1:
            raise WorkerPathError("ROTATE_VERIFY_FAIL: direct query with new cert failed", exit_code=EXIT_ERROR)

        probe_result = run_temp_probe_worker(
            rt,
            cf_client,
            hyperdrive_id=hd_id,
            probe_worker_name=probe_worker_name,
            probe_url=probe_url,
            vault=v,
        )
    except Exception:
        # Roll back Hyperdrive to old cert so old cert stays active (zero downtime!).
        if swapped:
            try:
                cf_client.patch_hyperdrive_mtls(
                    hd_id,
                    ca_certificate_id=ca_cert_id,
                    mtls_certificate_id=old_cf_cert_id,
                    sslmode="verify-ca",
                    caching_disabled=True,
                )
            except Exception:
                pass
        try:
            rt.run_gcloud(
                ["sql", "ssl", "client-certs", "delete", new_cn, f"--instance={inst}", "--quiet"],
                "sql ssl client-certs delete (rollback new)",
                vault=v,
            )
        except Exception:
            pass
        try:
            delete_cf_cert_with_1476_retry(
                cf_client,
                new_cf_cert_id,
                max_retries=1,
                backoff_sec=0.0,
                sleep_fn=rt.sleep_fn,
                now_fn=rt.now_fn,
            )
        except Exception:
            pass
        raise

    # Step 4: Verification passed -> NOW revoke old Cloud SQL client cert & delete old CF cert.
    rt.run_gcloud(
        ["sql", "ssl", "client-certs", "delete", old_cn, f"--instance={inst}", "--quiet"],
        "sql ssl client-certs delete (old)",
        vault=v,
    )

    expiry_eval = evaluate_cert_expiry(new_cert["expiration_time"], now=rt.now_fn(), warn_days=warn_days)
    alert_result = dispatch_cert_expiry_alert(
        expiry_eval,
        instance=inst,
        cert_common_name=new_cn,
        discord_webhook_url=discord_webhook_url,
        kv_client=cf_client,
        kv_namespace_id=kv_namespace_id,
        http_post=rt.http_post,
        vault=v,
    )

    # Persist the newly active cert to receipt immediately before attempting old CF cert deletion
    # so even an unexpected non-1476 transport error never loses track of the live cert.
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
        "rotated_from": {
            "cert_common_name": old_cn,
            "cf_client_cert_id": old_cf_cert_id,
            "cloudsql_revoked": True,
            "cf_cert_delete": {"cert_id": old_cf_cert_id, "deleted": False, "pending": True},
        },
        "drained_cf_cert_ids": drained_ids,
        "pending_cf_cert_deletions": [*still_pending, {"cert_id": old_cf_cert_id, "deleted": False, "pending": True}],
        "probe_worker": probe_result,
        "expiry_alert": alert_result,
    }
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
    return atomic_write_receipt(receipt_path, receipt, v)


# ---------------------------------------------------------------------------
# CLI Argument Parser & Entrypoint
# ---------------------------------------------------------------------------
def _build_cf_client_from_env(
    args: argparse.Namespace,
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


def _read_pem_file_if_set(path_str: str | None, label: str, vault: SecretVault, *, is_secret: bool = False) -> str:
    if not path_str:
        raise WorkerPathError(f"REFUSED: {label} file path is required", exit_code=EXIT_REFUSED)
    p = Path(path_str)
    if not p.is_file() or p.is_symlink():
        raise WorkerPathError(f"REFUSED: {label} file not found or is symlink", exit_code=EXIT_REFUSED)
    if is_secret:
        mode = stat.S_IMODE(p.stat().st_mode)
        if (mode & 0o077) != 0:
            raise WorkerPathError(
                f"REFUSED: {label} private key file has insecure permissions {oct(mode)} (must be 0600)",
                exit_code=EXIT_REFUSED,
            )
    text = p.read_text(encoding="utf-8")
    if is_secret:
        vault.add(text)
    return text


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="worker-path",
        description="Formal Cloud SQL Worker path setup, recovery, and cert rotation CLI (Card #978).",
    )
    sub = parser.add_subparsers(dest="subcommand", required=True)

    def _add_common(p: argparse.ArgumentParser, *, default_role: str | None = "sv_trade") -> None:
        fpc.add_formal_target_args(p)
        p.add_argument("--worker-role", default=default_role, help="Dedicated Worker PG role (sv_trade or sv_worker_bg).")
        p.add_argument("--receipt", default=None, help="Path to sanitized JSON receipt file.")
        p.add_argument("--warn-days", type=int, default=DEFAULT_EXPIRY_WARN_DAYS, help="Cert expiry warning threshold (days).")
        p.add_argument("--kv-namespace-id", default=None, help="Optional existing monitoring KV namespace ID (0 new D1 tables).")

    # plan
    p_plan = sub.add_parser("plan", help="Read-only plan of current Cloud SQL settings, target fields, and budget.")
    _add_common(p_plan, default_role="sv_trade")
    p_plan.add_argument("--cf-ips-url", default=CF_IPV4_TEXT_URL, help="Official Cloudflare IPv4 URL.")
    p_plan.add_argument("--grant-schemas", default="learning", help="Comma-separated allowlisted domain schemas.")
    p_plan.add_argument("--hyperdrive-pool", type=int, default=DEFAULT_HYPERDRIVE_POOL)
    p_plan.add_argument("--controller-conns", type=int, default=DEFAULT_CONTROLLER_CONNS)
    p_plan.add_argument("--m1c-reserve", type=int, default=DEFAULT_M1C_RESERVE)
    p_plan.add_argument("--max-connections", type=int, default=DEFAULT_MAX_CONNECTIONS)

    # prepare
    p_prep = sub.add_parser("prepare", help="Issue client cert, upload to Cloudflare, enable worker role LOGIN (no network change).")
    _add_common(p_prep, default_role="sv_trade")
    p_prep.add_argument("--cert-common-name", default=None, help="Client certificate common name.")
    p_prep.add_argument("--grant-schemas", default="learning", help="Comma-separated allowlisted domain schemas.")
    p_prep.add_argument("--hyperdrive-pool", type=int, default=DEFAULT_HYPERDRIVE_POOL)
    p_prep.add_argument("--controller-conns", type=int, default=DEFAULT_CONTROLLER_CONNS)
    p_prep.add_argument("--m1c-reserve", type=int, default=DEFAULT_M1C_RESERVE)

    # open
    p_open = sub.add_parser("open", help="Atomic 3-field patch + readback + full settings diff + 5-way verification + auto-close.")
    _add_common(p_open, default_role="sv_trade")
    p_open.add_argument("--cf-ips-url", default=CF_IPV4_TEXT_URL, help="Official Cloudflare IPv4 URL.")
    p_open.add_argument("--client-cert-file", default=None, help="Path to client cert PEM for direct verification.")
    p_open.add_argument("--client-key-file", default=None, help="Path to 0600 client key PEM for direct verification.")
    p_open.add_argument("--controller-proxy-port", type=int, default=None, help="Optional local controller cloud-sql-proxy port on 127.0.0.1.")

    # connect
    p_conn = sub.add_parser("connect", help="Create formal Hyperdrive via CF REST API JSON body + readback + temp probe Worker.")
    _add_common(p_conn, default_role=None)
    p_conn.add_argument("--hyperdrive-name", default=DEFAULT_HYPERDRIVE_NAME)
    p_conn.add_argument("--cf-ca-cert-id", default=None)
    p_conn.add_argument("--cf-client-cert-id", default=None)
    p_conn.add_argument("--probe-url", default=None)

    # close
    p_close = sub.add_parser("close", help="Recovery: clear authorizedNetworks, set connectorEnforcement=REQUIRED, keep sslMode.")
    _add_common(p_close, default_role=None)
    p_close.add_argument("--client-cert-file", default=None)
    p_close.add_argument("--client-key-file", default=None)

    # rotate
    p_rot = sub.add_parser("rotate", help="Zero-downtime client cert rotation + 1476 retry & resumable cleanup.")
    _add_common(p_rot, default_role=None)
    p_rot.add_argument("--new-cert-common-name", default=None)
    p_rot.add_argument("--probe-url", default=None)
    p_rot.add_argument("--delete-retries", type=int, default=3)
    p_rot.add_argument("--delete-backoff-sec", type=float, default=2.0)
    p_rot.add_argument("--resume-cleanup-only", action="store_true")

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

    try:
        # Enforce strict formal vs PG_DSN mutual exclusion whenever any formal flag is present.
        cmd = args.subcommand
        needs_pg = cmd in ("prepare", "open")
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
            cf_cli = None
            if args.kv_namespace_id and env_map.get("CLOUDFLARE_ACCOUNT_ID") and env_map.get("CLOUDFLARE_API_TOKEN"):
                cf_cli = _build_cf_client_from_env(args, rt, vault, env_map)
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
                discord_webhook_url=discord_webhook,
                cf_client=cf_cli,
                kv_namespace_id=args.kv_namespace_id,
                vault=vault,
            )
            sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False) + "\n")
            return EXIT_OK

        if cmd == "prepare":
            assert pg_spec is not None
            cf_cli = _build_cf_client_from_env(args, rt, vault, env_map)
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
            role_spec = validate_worker_role(args.worker_role)
            worker_pw = read_secret_from_gcp(rt, str(role_spec["pass_secret"]), vault)
            cert_pem = _read_pem_file_if_set(args.client_cert_file, "--client-cert-file", vault)
            key_pem = _read_pem_file_if_set(args.client_key_file, "--client-key-file", vault, is_secret=True)
            if args.controller_proxy_port is not None and rt.controller_connector_probe is None:
                ctrl_port = fpc.validate_formal_proxy_port(args.controller_proxy_port)
                def _ctrl_probe() -> int:
                    import psycopg  # type: ignore
                    with psycopg.connect(
                        host=fpc.FORMAL_PROXY_HOST,
                        port=ctrl_port,
                        dbname=FORMAL_DB,
                        user="sv_controller",
                        connect_timeout=fpc.FORMAL_CONNECT_TIMEOUT_SEC,
                        autocommit=True,
                    ) as c:
                        with c.cursor() as cur:
                            cur.execute("SELECT 1")
                            row = cur.fetchone()
                            return int(row[0]) if row else 0
                rt.controller_connector_probe = _ctrl_probe
            out = cmd_open(
                rt,
                pg_spec=pg_spec,
                worker_role=args.worker_role,
                worker_password=worker_pw,
                client_cert_pem=cert_pem,
                client_key_pem=key_pem,
                instance=inst,
                cf_ips_url=args.cf_ips_url,
                receipt_path=rcpt_path,
                vault=vault,
            )
            sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False) + "\n")
            return EXIT_OK

        if cmd == "connect":
            cf_cli = _build_cf_client_from_env(args, rt, vault, env_map)
            prev = load_receipt(rcpt_path) if (rcpt_path is not None and rcpt_path.is_file()) else {}
            eff_role = args.worker_role or str(prev.get("worker_role") or "sv_trade")
            role_spec = validate_worker_role(eff_role)
            worker_pw = read_secret_from_gcp(rt, str(role_spec["pass_secret"]), vault)
            ca_id = args.cf_ca_cert_id or prev.get("cf_ca_cert_id")
            cl_id = args.cf_client_cert_id or prev.get("cf_client_cert_id")
            out = cmd_connect(
                rt,
                cf_client=cf_cli,
                instance=inst,
                worker_role=eff_role,
                worker_password=worker_pw,
                cf_ca_cert_id=str(ca_id or ""),
                cf_client_cert_id=str(cl_id or ""),
                hyperdrive_name=args.hyperdrive_name,
                probe_url=args.probe_url,
                receipt_path=rcpt_path,
                vault=vault,
            )
            sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False) + "\n")
            return EXIT_OK

        if cmd == "close":
            cert_pem = _read_pem_file_if_set(args.client_cert_file, "--client-cert-file", vault) if args.client_cert_file else None
            key_pem = _read_pem_file_if_set(args.client_key_file, "--client-key-file", vault, is_secret=True) if args.client_key_file else None
            eff_role = args.worker_role or "sv_trade"
            worker_pw = None
            if cert_pem and key_pem:
                role_spec = validate_worker_role(eff_role)
                worker_pw = read_secret_from_gcp(rt, str(role_spec["pass_secret"]), vault)
            out = cmd_close(
                rt,
                instance=inst,
                worker_role=eff_role if cert_pem else None,
                worker_password=worker_pw,
                client_cert_pem=cert_pem,
                client_key_pem=key_pem,
                pg_spec=pg_spec,
                receipt_path=rcpt_path,
                vault=vault,
            )
            sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False) + "\n")
            return EXIT_OK

        if cmd == "rotate":
            if rcpt_path is None:
                raise WorkerPathError("REFUSED: --receipt is required for rotate", exit_code=EXIT_REFUSED)
            cf_cli = _build_cf_client_from_env(args, rt, vault, env_map)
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
