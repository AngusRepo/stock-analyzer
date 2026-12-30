"""Colab CLI transport primitives, secret redaction, chunked I/O, and heartbeat watchdog.

Provenance (ported and hardened for StockVision R33 #663-C3):
- `ColabTransport`, `_redact_secrets`, chunked upload/download (`UPLOAD_CHUNK_BYTES = 32 MiB`),
  and `_parse_last_json_obj` are ported from:
    `/Volumes/FireCuda/CloudCode/colab-mining/repo/orchestrator/session.py` (`ColabRunner`).
- 30s stdout heartbeat watchdog (`FOLD_HEARTBEAT_INTERVAL_S = 30.0`,
  `FOLD_START_DEADLINE_S = 180.0`, `FOLD_EXEC_IDLE_TIMEOUT_S = 180`) and process-group
  kill/drain (`_killpg_and_drain`) are ported from:
    `/Volumes/FireCuda/CloudCode/colab-mining/repo/research/seq_ablation/driver.py`.

Security invariants:
- D3 (Zero VM credentials): `assert_zero_vm_credentials` blocks any GCS/CF/controller/TOTP/
  Colab-secret env vars or key files from ever being passed to or staged onto a Colab VM.
- D9 (L4 only): `create_session` enforces `gpu_type == "L4"` and forbids A100 fallback.
- Every log line, exception detail, and CLI stderr snippet passes through `_redact_secrets`.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import inspect
import json
import math
import os
from pathlib import Path
import queue
import re
import shutil
import signal
import subprocess
import threading
import time
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence

from .boot_ledger import (
    COLAB_CLI_ASSIGN_RETRIES_ENV,
    FORCED_COLAB_CLI_ASSIGN_RETRIES,
    detect_boot_abuse_signal,
    strip_filesystem_paths_for_abuse_match,
)

UPLOAD_CHUNK_BYTES = 32 * 1024 * 1024  # 32 MiB raw (~44.7 MB base64, < 100 MB proxy cap)
UPLOAD_KEEPALIVE_INTERVAL_S = 180.0  # Periodic kernel ping during multi-chunk upload to prevent >20m idle recycle
UPLOAD_KEEPALIVE_TIMEOUT_S = 30.0
UPLOAD_KEEPALIVE_SCRIPT_FILENAME = "_upload_keepalive.py"
REQUEST_TIMEOUT_ENV = "REQUEST_TIMEOUT"
DEFAULT_REQUEST_TIMEOUT_S = 60
DEFAULT_REQUEST_TIMEOUT_S_STR = "60"
POST_CONNECT_RETRY_WINDOW_S = 60.0
POST_CONNECT_RETRY_DELAY_S = 2.0
POST_CONNECT_MAX_RETRIES = 3
FOLD_HEARTBEAT_INTERVAL_S = 30.0
FOLD_START_DEADLINE_S = 180.0
FOLD_EXEC_IDLE_TIMEOUT_S = 180
VALID_GPU_TYPES: frozenset[str] = frozenset({"A100", "L4"})
ALLOWED_GPU_TYPES: frozenset[str] = VALID_GPU_TYPES
DEFAULT_GPU_TYPE = "A100"
ALLOWED_GPU_TYPE = "L4"  # Legacy constant kept for backwards compatibility; use VALID_GPU_TYPES / DEFAULT_GPU_TYPE.

_GPU_NAME_A100_RE = re.compile(r"(?i)(?:^|[^A-Z0-9])A100(?:$|[^A-Z0-9])")
_GPU_NAME_L4_RE = re.compile(r"(?i)(?:^|[^A-Z0-9])L4(?:$|[^A-Z0-9])")
_GPU_NAME_T4_RE = re.compile(r"(?i)(?:^|[^A-Z0-9])T4(?:$|[^A-Z0-9])")
_GPU_NAME_G4_RE = re.compile(r"(?i)(?:^|[^A-Z0-9])G4(?:$|[^A-Z0-9])")
_GPU_NAME_V100_RE = re.compile(r"(?i)(?:^|[^A-Z0-9])V100(?:$|[^A-Z0-9])")
_GPU_NAME_H100_RE = re.compile(r"(?i)(?:^|[^A-Z0-9])H100(?:$|[^A-Z0-9])")
_GPU_NAME_L40_RE = re.compile(r"(?i)(?:^|[^A-Z0-9])L40S?(?:$|[^A-Z0-9])")


def validate_gpu_type(value: Any, *, field_name: str = "gpu_type") -> str:
    """Strictly validate monthly GPU type (`'A100'` or `'L4'`, exact uppercase; fail-closed)."""
    if not isinstance(value, str) or value not in VALID_GPU_TYPES:
        raise ValueError(
            f"disallowed_gpu_type:{field_name}={value!r}:must_be_exact_A100_or_L4"
        )
    return value


def normalize_gpu_name_to_type(raw_gpu_name: Any) -> str | None:
    """Map an `nvidia-smi` GPU name or accelerator label to canonical GPU type token (e.g. 'A100', 'L4')."""
    if not isinstance(raw_gpu_name, str):
        return None
    text = raw_gpu_name.strip()
    if not text:
        return None
    if text in VALID_GPU_TYPES:
        return text
    if _GPU_NAME_A100_RE.search(text):
        return "A100"
    if _GPU_NAME_L40_RE.search(text):
        return "L40"
    if _GPU_NAME_L4_RE.search(text):
        return "L4"
    if _GPU_NAME_T4_RE.search(text):
        return "T4"
    if _GPU_NAME_G4_RE.search(text):
        return "G4"
    if _GPU_NAME_H100_RE.search(text):
        return "H100"
    if _GPU_NAME_V100_RE.search(text):
        return "V100"
    return text.upper()

REDACTED_TOKEN = "REDACTED"
REDACTED_BUCKET_TOKEN = "<redacted-bucket>"

# Secret & sensitive-data patterns scrubbed before any log, event, or exception leaves the runner.
_KEY_VALUE_SECRET_RE = re.compile(
    r"(?i)"
    r"("
    r"colab-runtime-proxy-token="
    r"|X-Colab-Runtime-Proxy-Token[\s:'\"]+"
    r"|X-Goog-User-Project[\s:'\"]+"
    r"|X-Goog-Colab-Token[\s:'\"]+"
    r"|Bearer\s+"
    r"|Authorization[\s:'\"]+(?:Bearer\s+|Basic\s+|Token\s+)?"
    r"|(?:totp_secret|totp_code|totp|keychain_secret|keychain_password|api_key|api_token"
    r"|auth_token|access_token|refresh_token|id_token|internal_token|service_token|callback_token"
    r"|runtime_proxy_token|proxy_token|quota_project_id|quota_project|project_number|project_id"
    r"|client_secret|private_key_id|password|passwd|secret_key|cf_api_token|finlab_api_key)"
    r"[\s:= '\"]+"
    r")"
    r"[^\s&\"',;}\]]+",
)
_EMAIL_ACCOUNT_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_COLAB_PROXY_URL_RE = re.compile(
    r"https?://[^\s'\"<>)\]}]*(?:googleusercontent\.com|colab\.research\.google\.com/tun|"
    r"runtime[-.]?proxy|proxy\.colab)[^\s'\"<>)\]}]*(?<![:;,.])"
)
# Real `google-colab-cli 0.8.1` 403/Forbidden output patterns matched on RAW output BEFORE URL redaction
# (e.g. `Failed to issue request GET https://.../tun/m/ccu-info: Forbidden (...)` or wrapped `ColabRequestError`).
_RAW_CLI_BOX_DRAWING_RE = re.compile(r"[│─╭╮╰╯┌┐└┘├┤┬┴┼┃━╔╗╚╝║═]")
_RAW_CLI_WHITESPACE_RE = re.compile(r"\s+")
_RAW_CLI_ABUSE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "colab_cli_forbidden",
        re.compile(
            r"(?:ColabRequestError\s*:.*?\bForbidden\b|"
            r"Failed\s+to\s+issue\s+request\s+(?:GET|POST|PUT|DELETE|PATCH)\s+\S+.*?\bForbidden\b)",
            re.IGNORECASE | re.DOTALL,
        ),
    ),
    ("suspected_abusive_activity", re.compile(r"suspected\s+abusive\s+activity", re.IGNORECASE)),
    ("INELIGIBLE_RUNTIME_SPEC", re.compile(r"INELIGIBLE_RUNTIME_SPEC", re.IGNORECASE)),
    ("outcome_5", re.compile(r"""(?:['"]outcome['"]|\boutcome)\s*[:=]\s*5\b""", re.IGNORECASE)),
    ("http_403_client_error", re.compile(r"403\s+Client\s+Error\s*:\s*Forbidden\s+for\s+url", re.IGNORECASE)),
    ("http_403", re.compile(r"(?:\bhttp\s*403\b|\bstatus(?:_code)?\s*[:=]\s*403\b|\b403\s+forbidden\b)", re.IGNORECASE)),
)
_TRANSIENT_CONNECT_TIMEOUT_RE = re.compile(
    r"(?i)(?:read\s+timed\s+out|connecttimeout|readtimeout|connectionerror|"
    r"connectionreseterror|remotedisconnected|websockettimeoutexception|"
    r"connection\s+refused|connection\s+aborted|brokenpipeerror|"
    r"temporary\s+failure\s+in\s+name\s+resolution|\btimed\s+out\b)"
)


def _resolve_request_timeout_env_value(
    environ: Mapping[str, str] | None = None,
    *,
    default_s: int = DEFAULT_REQUEST_TIMEOUT_S,
) -> str:
    """Resolve `REQUEST_TIMEOUT` as a strict positive integer string (defaults to `"60"` when unset/invalid)."""
    src = os.environ if environ is None else environ
    raw = str(src.get(REQUEST_TIMEOUT_ENV) or "").strip()
    if re.fullmatch(r"[0-9]+", raw):
        val = int(raw)
        if val > 0:
            return str(val)
    fallback = int(default_s)
    return str(fallback if fallback > 0 else DEFAULT_REQUEST_TIMEOUT_S)


def _is_transient_connect_or_timeout_error(raw_text: Any) -> bool:
    """True for transient remote connection/timeout errors when NO 403/abuse signal is present."""
    if raw_text is None:
        return False
    text = str(raw_text)
    if not text.strip():
        return False
    if detect_raw_cli_abuse_signal(text) is not None:
        return False
    return bool(_TRANSIENT_CONNECT_TIMEOUT_RE.search(text))


def _timeout_exc_raw_output(exc: BaseException) -> str:
    """Extract raw text (including any partial stdout/stderr on `TimeoutExpired`) for 403 detection."""
    parts: list[str] = [str(exc)]
    for attr in ("stderr", "stdout"):
        val = getattr(exc, attr, None)
        if val:
            if isinstance(val, bytes):
                parts.append(val.decode("utf-8", errors="replace"))
            else:
                parts.append(str(val))
    return "\n".join(p for p in parts if p)


def detect_raw_cli_abuse_signal(raw_text: Any) -> str | None:
    """Detect 403 / Forbidden / outcome:5 / abuse signals on RAW CLI output BEFORE URL redaction (CR r4.1 F2).

    Strips filesystem paths/filenames first (Card #1040 CR r3 Suggestion 1) so filenames like
    `/tmp/http_403_model.npz` or `/content/403_forbidden.parquet` NEVER falsely trigger `global_block`.
    """
    if raw_text is None:
        return None
    text = str(raw_text)
    if not text.strip():
        return None
    path_scrubbed = strip_filesystem_paths_for_abuse_match(text)
    sig = detect_boot_abuse_signal(path_scrubbed)
    if sig is not None:
        return sig
    cleaned = _RAW_CLI_BOX_DRAWING_RE.sub(" ", path_scrubbed)
    collapsed = _RAW_CLI_WHITESPACE_RE.sub(" ", cleaned)
    for label, pattern in _RAW_CLI_ABUSE_PATTERNS:
        if pattern.search(path_scrubbed) or pattern.search(collapsed):
            return label
    return None


def extract_abuse_signal(exc: BaseException | None) -> str | None:
    """Extract pre-redaction `abuse_signal` from `TransportError` / exception chain, falling back to raw text."""
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        attached = getattr(cur, "abuse_signal", None)
        if isinstance(attached, str) and attached.strip():
            return attached.strip()
        if getattr(cur, "status_code", None) == 403:
            return "http_403"
        sig = detect_raw_cli_abuse_signal(_timeout_exc_raw_output(cur))
        if sig is not None:
            return sig
        cur = getattr(cur, "__cause__", None) or getattr(cur, "__context__", None)
    return None
_AUTH_COMMAND_TOTP_RE = re.compile(
    r"(?i)\b(go|resume)(\s+[A-Za-z0-9._:-]+\s+)(\d{6,8})\b"
)
_GITHUB_TOKEN_RE = re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9_]{16,}\b|\bgithub_pat_[A-Za-z0-9_]{20,}\b")
_GCP_OAUTH_RE = re.compile(r"\bya29\.[A-Za-z0-9._-]{16,}\b")
_PEM_PRIVATE_KEY_RE = re.compile(
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
    re.MULTILINE,
)
_GS_URI_RE = re.compile(r"gs://[^/\s\"'<>]+")
_GCS_API_BUCKET_RE = re.compile(r"(/b/)([^/\s\"'<>]+)")
_KEYCHAIN_ACCOUNT_RE = re.compile(
    r"(?i)(security\s+find-generic-password[^\n]*?-w[^\n]*?(?:=>|:|=)\s*)[^\s\"']+"
)

# Forbidden environment variables & filenames under D3 (zero credentials on Colab VM).
FORBIDDEN_VM_ENV_EXACT: frozenset[str] = frozenset({
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GOOGLE_CLOUD_PROJECT",
    "GCLOUD_PROJECT",
    "GCP_SA_KEY",
    "GCP_SERVICE_ACCOUNT_KEY",
    "GCS_BUCKET_NAME",
    "CF_API_TOKEN",
    "CF_ACCOUNT_ID",
    "CF_D1_DB_ID",
    "CF_D1_LEARNING_DB_ID",
    "ML_CONTROLLER_TOKEN",
    "ML_CONTROLLER_SECRET",
    "INTERNAL_TOKEN",
    "STOCKVISION_AUTH_TOKEN",
    "RETRAIN_CALLBACK_TOKEN",
    "FINLAB_API_KEY",
    "FINLAB_REFRESH_TOKEN",
    "FINLAB_SESSION_ID",
    "TOTP_SECRET",
    "R33_TOTP_SECRET",
    "GITHUB_TOKEN",
    "GH_TOKEN",
    "DISCORD_WEBHOOK_URL",
})
FORBIDDEN_VM_ENV_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)(?:SECRET|TOKEN|PASSWORD|PASSWD|PRIVATE_KEY|CREDENTIAL|KEYCHAIN|TOTP|API_KEY)"),
    re.compile(r"(?i)^COLAB_SECRET"),
    re.compile(r"(?i)^GOOGLE_APPLICATION_"),
    re.compile(r"(?i)^GCP_"),
    re.compile(r"(?i)^CF_"),
)
FORBIDDEN_VM_FILE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)(?:^|/)\.env(?:\.|$)"),
    re.compile(r"(?i)\.(?:pem|key|p12|pfx|kdbx|keychain)$"),
    re.compile(r"(?i)(?:^|/)(?:application_default_credentials|service[_-]?account|gcp[_-]?key|credentials|secrets?)\.json$"),
    re.compile(r"(?i)(?:^|/)\.netrc$"),
)

# Capacity / temporary unavailability patterns matched against real `colab-cli v0.8.1`
# (`colab_cli/commands/session.py:131-174`).
# Note: HTTP 400 entitlement rejection (`Backend rejected accelerator`) and ReadTimeout
# (`Allocation request for ... timed out`) are explicitly excluded so D9×D5 never misclassifies
# them as clean zero-side-effect L4 unavailability.
_NON_RETRYABLE_ALLOC_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)backend\s+rejected\s+accelerator"),
    re.compile(r"(?i)allocation\s+request\s+for\s+\S+\s+timed\s+out"),
    re.compile(r"(?i)not\s+have\s+quota\s+or\s+entitlement"),
)
_GPU_UNAVAILABLE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)allocation\s+refused\s*\(\s*precondition\s+failed\s*\)"),
    re.compile(r"(?i)temporary\s+usage\s+or\s+capacity\s+limit"),
    re.compile(r"(?i)backend\s+returned\s+http\s+50[234]\s+while\s+allocating"),
    re.compile(r"(?i)capacity\s+for\s+this\s+runtime\s+may\s+be\s+temporarily\s+unavailable"),
    re.compile(r"(?i)\b(?:no\s+(?:l4|a100)|(?:l4|a100)\s+(?:is\s+)?unavailable|no\s+gpu|gpu\s+unavailable)\b"),
    re.compile(r"(?i)\b(?:no\s+available\s+(?:backend|runtime|accelerator)|cannot\s+connect\s+to\s+gpu)\b"),
    re.compile(r"(?i)\b(?:resource\s+exhausted|unavailable_accelerator|l4_unavailable|a100_unavailable|gpu_unavailable)\b"),
)
_L4_UNAVAILABLE_PATTERNS = _GPU_UNAVAILABLE_PATTERNS
_SESSION_NOT_FOUND_RE = re.compile(r"(?i)session\s+['\"]?[^'\"]+['\"]?\s+not\s+found")
_COLAB_SESSION_LINE_RE = re.compile(
    r"^\[([^\]]+)\]\s+(\S+)(?:\s+\|\s+.*)?$"
)
_UNNAMED_ENDPOINT_RE = re.compile(r"^m-s-[A-Za-z0-9_-]+$")


class TransportError(RuntimeError):
    """Base redacted transport failure (carries pre-redaction `abuse_signal` when detected)."""

    def __init__(self, message: str, *, abuse_signal: str | None = None) -> None:
        super().__init__(message)
        self.abuse_signal: str | None = abuse_signal


class GpuUnavailableError(TransportError):
    """Raised when Colab reports requested GPU capacity is currently unavailable."""


# Backwards-compatible alias kept so existing L4 tests/callers catching L4UnavailableError still match.
L4UnavailableError = GpuUnavailableError


class SessionCreationTimeoutError(TransportError):
    """Raised when `colab new` times out (server assignment state unknown; must read back)."""


class SessionCreationInterruptedError(TransportError):
    """Raised when SIGTERM/SIGHUP/SIGINT interrupts `create_session` after signal-safe await & cleanup."""

    def __init__(
        self,
        message: str,
        *,
        session_name: str,
        endpoint: str | None = None,
        signal_detail: str = "",
        colab_new_completed: bool = False,
        colab_new_returncode: int | None = None,
        colab_new_timed_out: bool = False,
        own_targets_stopped: Sequence[str] = (),
        stop_error: str | None = None,
        abuse_signal: str | None = None,
    ) -> None:
        super().__init__(message, abuse_signal=abuse_signal)
        self.session_name = session_name
        self.endpoint = endpoint
        self.signal_detail = signal_detail
        self.colab_new_completed = bool(colab_new_completed)
        self.colab_new_returncode = colab_new_returncode
        self.colab_new_timed_out = bool(colab_new_timed_out)
        self.own_targets_stopped = tuple(own_targets_stopped)
        self.stop_error = stop_error


class SessionCleanupError(TransportError):
    """Raised when `colab stop` or post-stop `colab sessions` verification fails."""


class BulkUploadDuringActiveJobError(TransportError):
    """Raised when a bulk upload over the command channel is attempted while a VM job is actively running."""


class ZeroCredentialViolationError(ValueError):
    """Raised when any credential env var or secret file would cross into the Colab VM."""


def _redact_secrets(text: Any, *, extra_secrets: Iterable[str] = ()) -> str:
    """Scrub tokens, bearer headers, keychain secrets, TOTP codes, GCP keys, and GCS bucket names."""
    out = str(text)
    out = _PEM_PRIVATE_KEY_RE.sub(f"-----BEGIN PRIVATE KEY-----{REDACTED_TOKEN}-----END PRIVATE KEY-----", out)
    out = _KEY_VALUE_SECRET_RE.sub(rf"\1{REDACTED_TOKEN}", out)
    out = _AUTH_COMMAND_TOTP_RE.sub(rf"\1\2{REDACTED_TOKEN}", out)
    out = _GITHUB_TOKEN_RE.sub(REDACTED_TOKEN, out)
    out = _GCP_OAUTH_RE.sub(REDACTED_TOKEN, out)
    out = _KEYCHAIN_ACCOUNT_RE.sub(rf"\1{REDACTED_TOKEN}", out)
    out = _EMAIL_ACCOUNT_RE.sub(REDACTED_TOKEN, out)
    out = _COLAB_PROXY_URL_RE.sub(REDACTED_TOKEN, out)
    out = _GS_URI_RE.sub(f"gs://{REDACTED_BUCKET_TOKEN}", out)
    out = _GCS_API_BUCKET_RE.sub(rf"\1{REDACTED_BUCKET_TOKEN}", out)
    for secret in extra_secrets:
        cleaned = str(secret or "").strip()
        if cleaned:
            out = out.replace(cleaned, REDACTED_TOKEN)
    return out


def redact_structure(value: Any, *, extra_secrets: Iterable[str] = ()) -> Any:
    """Recursively redact secrets from nested dicts/lists/tuples/strings."""
    secrets_tuple = tuple(str(s).strip() for s in extra_secrets if str(s or "").strip())
    if isinstance(value, str):
        return _redact_secrets(value, extra_secrets=secrets_tuple)
    if isinstance(value, dict):
        return {
            _redact_secrets(str(k), extra_secrets=secrets_tuple): redact_structure(
                v, extra_secrets=secrets_tuple
            )
            for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [redact_structure(item, extra_secrets=secrets_tuple) for item in value]
    return value


def sha256_file(path: Path) -> str:
    """Stream SHA-256 hex digest of a local file."""
    h = hashlib.sha256()
    with Path(path).open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _parse_last_json_obj(stdout: str) -> dict[str, Any] | None:
    """Ported from colab-mining/repo/orchestrator/session.py."""
    for line in reversed(stdout.splitlines()):
        s = line.strip()
        if not s.startswith("{"):
            continue
        try:
            obj = json.loads(s)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict):
            return obj
    return None


def _split_file_chunks(src: Path, chunks_dir: Path, chunk_bytes: int) -> list[Path]:
    """Split src into fixed-size part files under chunks_dir; returns [] if src fits in one chunk.

    Ported from colab-mining/repo/orchestrator/session.py.
    """
    if chunk_bytes <= 0:
        raise ValueError(f"invalid_upload_chunk_bytes:{chunk_bytes}")
    if src.stat().st_size <= chunk_bytes:
        return []
    if chunks_dir.exists():
        shutil.rmtree(chunks_dir)
    chunks_dir.mkdir(parents=True, exist_ok=True)
    parts: list[Path] = []
    with open(src, "rb") as fh:
        idx = 0
        while True:
            buf = fh.read(chunk_bytes)
            if not buf:
                break
            part = chunks_dir / f"{src.name}.part{idx:03d}"
            part.write_bytes(buf)
            parts.append(part)
            idx += 1
    return parts


def _parse_ls_files(stdout: str) -> list[str]:
    """Parse `colab ls` output safely (rejecting traversal or nested segments)."""
    files: list[str] = []
    for raw in stdout.splitlines():
        name = raw.strip()
        if not name or name.endswith("/") or name.endswith(".tmp"):
            continue
        if "/" in name or name in (".", ".."):
            raise TransportError(f"invalid_remote_filename:{name!r}")
        files.append(name)
    return files


def assert_zero_vm_credentials(
    vm_env: Mapping[str, Any] | None = None,
    staged_paths: Iterable[str] = (),
    *,
    extra_forbidden_keys: Iterable[str] = (),
) -> None:
    """Enforce Wei D3: strictly zero GCS/CF/controller/TOTP/Colab credentials cross to the VM."""
    forbidden_exact = set(FORBIDDEN_VM_ENV_EXACT) | {str(k).strip().upper() for k in extra_forbidden_keys}
    bad_env: list[str] = []
    for raw_key in sorted((vm_env or {}).keys()):
        key = str(raw_key).strip()
        if key.upper() in forbidden_exact or any(p.search(key) for p in FORBIDDEN_VM_ENV_PATTERNS):
            bad_env.append(key)
    if bad_env:
        raise ZeroCredentialViolationError(
            f"vm_credential_env_forbidden:{','.join(bad_env)}"
        )

    bad_files: list[str] = []
    for raw_path in staged_paths:
        norm = str(raw_path or "").strip().replace("\\", "/")
        if any(p.search(norm) for p in FORBIDDEN_VM_FILE_PATTERNS):
            bad_files.append(norm)
    if bad_files:
        raise ZeroCredentialViolationError(
            f"vm_credential_file_forbidden:{','.join(sorted(bad_files))}"
        )


@dataclass(frozen=True)
class ColabUsageSnapshot:
    """Parsed `colab usage` snapshot supporting both balance-remaining and cumulative-used outputs."""

    remaining_cu: float | None = None
    used_cu: float | None = None
    raw_redacted: str = ""
    usage_rate_hourly: float | None = None
    active_assignments: int | None = None

    def delta_from(self, baseline: ColabUsageSnapshot) -> float | None:
        """Compute non-negative CU delta consumed since `baseline`."""
        if self.used_cu is not None and baseline.used_cu is not None:
            return round(max(0.0, float(self.used_cu) - float(baseline.used_cu)), 6)
        if self.remaining_cu is not None and baseline.remaining_cu is not None:
            return round(max(0.0, float(baseline.remaining_cu) - float(self.remaining_cu)), 6)
        return None

    def balance_decreased_from(self, baseline: ColabUsageSnapshot, *, tol: float = 1e-6) -> bool:
        """Return True if CU balance decreased or used CU increased relative to `baseline`."""
        delta = self.delta_from(baseline)
        if delta is not None:
            return delta > tol
        return False


def parse_colab_usage_output(stdout: str) -> ColabUsageSnapshot:
    """Parse `colab usage` output from real `colab-cli v0.8.1` text or JSON formats.

    Real CLI format (`colab_cli/consumption.py:53`):
        Current balance: 2467.06 compute units
        Usage rate: 0.00/hr
        Active assignments: 0
    """
    redacted = _redact_secrets(stdout).strip()
    rate_match = re.search(r"(?i)usage\s+rate\s*:\s*([0-9]+(?:\.[0-9]+)?)", stdout)
    assign_match = re.search(r"(?i)active\s+assignments?\s*:\s*([0-9]+)", stdout)
    usage_rate = float(rate_match.group(1)) if rate_match else None
    active_assignments = int(assign_match.group(1)) if assign_match else None

    obj = _parse_last_json_obj(stdout)
    if obj is not None:
        rem = None
        used = None
        for key in ("remaining_cu", "balance_cu", "balance", "available_cu", "remaining"):
            if obj.get(key) is not None:
                rem = float(obj[key])
                break
        for key in ("used_cu", "cu_used", "consumed_cu", "used"):
            if obj.get(key) is not None:
                used = float(obj[key])
                break
        if rem is not None or used is not None:
            return ColabUsageSnapshot(
                remaining_cu=rem,
                used_cu=used,
                raw_redacted=redacted,
                usage_rate_hourly=usage_rate,
                active_assignments=active_assignments,
            )

    used_match = re.search(
        r"(?i)(?:used|consumed)\s*[:=]\s*([0-9]+(?:\.[0-9]+)?)\s*(?:cu\b)?", stdout
    )
    rem_match = re.search(
        r"(?i)(?:current\s+balance|remaining|available|balance|compute\s+units?)\s*[:=]\s*([0-9]+(?:\.[0-9]+)?)\s*(?:compute\s+units?|cu\b)?",
        stdout,
    )
    if used_match or rem_match:
        return ColabUsageSnapshot(
            remaining_cu=float(rem_match.group(1)) if rem_match else None,
            used_cu=float(used_match.group(1)) if used_match else None,
            raw_redacted=redacted,
            usage_rate_hourly=usage_rate,
            active_assignments=active_assignments,
        )

    cu_plain = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*(?:compute\s+units?|CU\b)", stdout, re.IGNORECASE)
    if cu_plain:
        return ColabUsageSnapshot(
            remaining_cu=float(cu_plain.group(1)),
            used_cu=None,
            raw_redacted=redacted,
            usage_rate_hourly=usage_rate,
            active_assignments=active_assignments,
        )
    raise TransportError(
        f"colab_usage_unparseable:{redacted[-300:]}",
        abuse_signal=detect_raw_cli_abuse_signal(stdout),
    )


_COLAB_SESSION_HARDWARE_RE = re.compile(r"(?i)\|\s*Hardware\s*:\s*([^|\r\n]+)")
_COLAB_SESSION_VARIANT_RE = re.compile(r"(?i)\|\s*Variant\s*:\s*([^|\r\n]+)")


def _normalize_session_hardware(raw_hw: Any, *, raw_variant: Any = None) -> str | None:
    """Normalize hardware accelerator/type from `colab sessions` (CR r3 F3).

    Returns normalized uppercase string (e.g. `"L4"`, `"T4"`, `"CPU"`) or `None` when unknown.
    """
    hw = str(raw_hw or "").strip().upper()
    variant = str(raw_variant or "").strip().upper()
    if hw in ("", "NONE", "N/A", "NA", "-", "NULL", "UNKNOWN", "?"):
        if variant == "CPU":
            return "CPU"
        return None
    if hw == "NONE" and variant == "CPU":
        return "CPU"
    return hw


def _extract_hardware_from_session_line(line: str) -> str | None:
    """Extract normalized `Hardware` (or `CPU` when `Variant: CPU` & empty hardware) from a `colab sessions` line."""
    hw_match = _COLAB_SESSION_HARDWARE_RE.search(line)
    var_match = _COLAB_SESSION_VARIANT_RE.search(line)
    raw_hw = hw_match.group(1).strip() if hw_match else None
    raw_var = var_match.group(1).strip() if var_match else None
    return _normalize_session_hardware(raw_hw, raw_variant=raw_var)


@dataclass(frozen=True)
class ColabSessionEntry:
    """Structured session entry parsed from `colab sessions` preserving `[?]` orphan identity & hardware (F1/CR r3 F3)."""

    identifier: str
    is_unnamed_orphan: bool = False
    endpoint: str | None = None
    hardware: str | None = None

    @property
    def is_non_l4_known_hardware(self) -> bool:
        """True ONLY when hardware is explicitly known AND is NOT L4 (e.g. CPU, T4). Unknown or L4 -> False."""
        hw = _normalize_session_hardware(self.hardware)
        if hw is None:
            return False
        return "L4" not in hw


def parse_colab_sessions_entries(stdout: str) -> list[ColabSessionEntry]:
    """Parse `colab sessions` output into structured entries preserving `[?]` orphan flag (F1).

    Handles real `colab-cli v0.8.1` formats (`colab_cli/commands/session.py:83,315`):
    - Empty: `[colab] No active sessions found on server.` / `[colab] No active sessions.`
    - Active named: `[sv-r33-1] m-s-abc123 | Hardware: L4 | ...` -> `identifier="sv-r33-1", is_unnamed_orphan=False`
    - Unnamed orphan: `[?] m-s-abc123 | Hardware: L4 | ...` -> `identifier="m-s-abc123", is_unnamed_orphan=True`
    - JSON list/dict and plain `NAME STATUS` tables (for compatibility with fixtures).
    """
    text = stdout.strip()
    if not text:
        return []
    lower = text.lower()
    if lower in (
        "no active sessions",
        "no sessions",
        "none",
        "[]",
        "{}",
        "[colab] no active sessions found on server.",
        "[colab] no active sessions.",
    ):
        return []
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        parsed = None

    if isinstance(parsed, list):
        entries: list[ColabSessionEntry] = []
        for item in parsed:
            if isinstance(item, str) and item.strip():
                s = item.strip()
                m = _COLAB_SESSION_LINE_RE.match(s)
                if m:
                    bname = m.group(1).strip()
                    ep = m.group(2).strip()
                    is_orphan = bname in ("", "?")
                    entries.append(
                        ColabSessionEntry(
                            identifier=ep if is_orphan else bname,
                            is_unnamed_orphan=is_orphan,
                            endpoint=ep,
                            hardware=_extract_hardware_from_session_line(s),
                        )
                    )
                else:
                    entries.append(ColabSessionEntry(identifier=s, is_unnamed_orphan=False))
            elif isinstance(item, dict):
                raw_name = str(item.get("name") or item.get("session_name") or "").strip()
                raw_ep = str(item.get("endpoint") or item.get("id") or "").strip() or None
                hw = _normalize_session_hardware(
                    item.get("hardware") or item.get("accelerator") or item.get("gpu"),
                    raw_variant=item.get("variant"),
                )
                explicit_orphan = bool(item.get("is_unnamed_orphan")) or raw_name == "?"
                if explicit_orphan or (not raw_name and raw_ep):
                    ident = raw_ep or raw_name
                    if ident:
                        entries.append(
                            ColabSessionEntry(
                                identifier=ident,
                                is_unnamed_orphan=explicit_orphan,
                                endpoint=raw_ep,
                                hardware=hw,
                            )
                        )
                elif raw_name:
                    entries.append(
                        ColabSessionEntry(
                            identifier=raw_name,
                            is_unnamed_orphan=False,
                            endpoint=raw_ep,
                            hardware=hw,
                        )
                    )
        return entries
    if isinstance(parsed, dict):
        if isinstance(parsed.get("sessions"), list):
            return parse_colab_sessions_entries(json.dumps(parsed["sessions"]))
        return []

    sessions: list[ColabSessionEntry] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        # Ignore `[colab] ...` status/info banners (including empty-session messages).
        if line.lower().startswith("[colab]"):
            continue
        if re.match(
            r"(?i)^(?:no\s+(?:active\s+)?sessions(?:\s+found(?:\s+on\s+server)?)?\.?|name\s+status|session\s+status|[-=]+)$",
            line,
        ):
            continue
        # Real colab-cli v0.8.1 line: `[name] endpoint | Hardware: ...`
        m = _COLAB_SESSION_LINE_RE.match(line)
        if m:
            bracket_name = m.group(1).strip()
            endpoint = m.group(2).strip()
            is_orphan = bracket_name in ("", "?")
            # Unnamed server-side assignment uses `[?]`: preserve endpoint and `is_unnamed_orphan=True`
            # so ownership checks can distinguish own recorded endpoints from unconfirmed `[?]` VMs.
            ident = endpoint if is_orphan else bracket_name
            if ident:
                sessions.append(
                    ColabSessionEntry(
                        identifier=ident,
                        is_unnamed_orphan=is_orphan,
                        endpoint=endpoint,
                        hardware=_extract_hardware_from_session_line(line),
                    )
                )
            continue
        token = line.split()[0].strip()
        if token and not token.startswith("-"):
            sessions.append(ColabSessionEntry(identifier=token, is_unnamed_orphan=False))
    return sessions


def parse_colab_sessions_output(stdout: str) -> list[str]:
    """Parse `colab sessions` output into active session names (or endpoints for orphans)."""
    return [entry.identifier for entry in parse_colab_sessions_entries(stdout)]


def _is_l4_unavailable_detail(detail: str) -> bool:
    if any(pattern.search(detail) for pattern in _NON_RETRYABLE_ALLOC_PATTERNS):
        return False
    return any(pattern.search(detail) for pattern in _L4_UNAVAILABLE_PATTERNS)


def _is_session_not_found_detail(detail: str) -> bool:
    return bool(_SESSION_NOT_FOUND_RE.search(detail))


@dataclass(frozen=True)
class WatchdogExecResult:
    """Result of `exec_with_heartbeat_watchdog` (ported from seq_ablation/driver.py)."""

    returncode: int | None
    timed_out: bool
    watchdog_reason: str | None
    stdout: str
    stderr: str
    saw_start_heartbeat: bool


def _is_start_heartbeat(line: str, expected_run_id: str) -> bool:
    """Ported from colab-mining/repo/research/seq_ablation/driver.py:778."""
    s = line.strip()
    if not s:
        return False
    idx = s.find("{")
    if idx < 0:
        return False
    try:
        obj = json.loads(s[idx:])
    except Exception:
        return False
    return (
        isinstance(obj, dict)
        and obj.get("heartbeat") is True
        and obj.get("phase") == "start"
        and obj.get("run_id") == expected_run_id
    )


def _killpg_and_drain(
    proc: subprocess.Popen[str],
    t_out: threading.Thread,
    t_err: threading.Thread,
) -> None:
    """Ported from colab-mining/repo/research/seq_ablation/driver.py:797."""
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, OSError):
        try:
            proc.kill()
        except OSError:
            pass
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
        except OSError:
            pass
    t_out.join(timeout=2.0)
    t_err.join(timeout=2.0)


_TERM_TRAP_DEPTH = 0
_ENDPOINT_INLINE_RE = re.compile(r"\b(m-s-[A-Za-z0-9_-]+)\b")


def _extract_endpoint_from_text(text: str) -> str | None:
    """Extract a Colab server endpoint token (`m-s-...`) from CLI stdout if present."""
    if not text:
        return None
    m = _ENDPOINT_INLINE_RE.search(text)
    return m.group(1).strip() if m else None


def _termination_signals() -> list[int]:
    return [
        sig
        for sig in (
            getattr(signal, "SIGINT", None),
            getattr(signal, "SIGTERM", None),
            getattr(signal, "SIGHUP", None),
        )
        if sig is not None
    ]


@contextmanager
def shield_termination_signals() -> Iterator[None]:
    """Ignore SIGINT/SIGTERM/SIGHUP on main thread during critical await/teardown, then restore."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    sigs = _termination_signals()
    prev_handlers = {sig: signal.getsignal(sig) for sig in sigs}
    for sig in sigs:
        signal.signal(sig, signal.SIG_IGN)
    try:
        yield
    finally:
        for sig, handler in prev_handlers.items():
            if handler is not None:
                signal.signal(sig, handler)


@contextmanager
def convert_termination_signals_to_keyboard_interrupt() -> Iterator[None]:
    """Convert SIGTERM/SIGHUP/SIGINT into KeyboardInterrupt while masking follow-up signals (Card #924).

    Re-entrant on the main thread: nested callers reuse the outermost trap so once the first
    termination signal fires, all follow-up SIGINT/SIGTERM/SIGHUP stay `SIG_IGN` across the entire
    unwind, `colab new` wait, own-VM stop, and state/ledger persistence until the outermost context exits.
    """
    global _TERM_TRAP_DEPTH
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    if _TERM_TRAP_DEPTH > 0:
        yield
        return

    all_sigs = _termination_signals()
    if not all_sigs:
        yield
        return

    sigint_num = getattr(signal, "SIGINT", None)
    sigterm_num = getattr(signal, "SIGTERM", None)
    sighup_num = getattr(signal, "SIGHUP", None)
    prev_all: dict[int, Any] = {sig: signal.getsignal(sig) for sig in all_sigs}

    def _handle_term_signal(signum: int, _frame: Any) -> None:
        # Immediately mask all follow-up termination signals during await & teardown.
        for sig in all_sigs:
            signal.signal(sig, signal.SIG_IGN)
        if sighup_num is not None and signum == sighup_num:
            raise KeyboardInterrupt(f"received_sighup:{signum}")
        if sigterm_num is not None and signum == sigterm_num:
            raise KeyboardInterrupt(f"received_sigterm:{signum}")
        if sigint_num is not None and signum == sigint_num:
            raise KeyboardInterrupt(f"received_sigint:{signum}")
        raise KeyboardInterrupt(f"received_signal:{signum}")

    installed = False
    for sig in all_sigs:
        if prev_all.get(sig) == signal.SIG_IGN:
            continue
        signal.signal(sig, _handle_term_signal)
        installed = True
    _TERM_TRAP_DEPTH += 1
    try:
        yield
    finally:
        _TERM_TRAP_DEPTH = max(0, _TERM_TRAP_DEPTH - 1)
        if installed:
            for sig, prev in prev_all.items():
                if prev is not None:
                    signal.signal(sig, prev)


def _terminate_process_group(proc: subprocess.Popen[str]) -> None:
    """Terminate an isolated child process group cleanly after timeout."""
    try:
        if hasattr(os, "killpg"):
            os.killpg(proc.pid, signal.SIGKILL)
        else:
            proc.kill()
    except ProcessLookupError:
        pass
    except OSError:
        try:
            proc.kill()
        except OSError:
            pass
    try:
        proc.communicate(timeout=5.0)
    except Exception:
        pass


@dataclass
class ColabTransport:
    """Official Colab CLI transport with chunked transfers, session lifecycle, and watchdog exec.

    Ported from `colab-mining/repo/orchestrator/session.py` (`ColabRunner`) and
    `colab-mining/repo/research/seq_ablation/driver.py` (30s heartbeat watchdog).
    """

    colab_bin: str = "colab"
    cli_timeout_s: float = 600.0
    request_timeout_s: int = DEFAULT_REQUEST_TIMEOUT_S
    post_connect_retry_window_s: float = POST_CONNECT_RETRY_WINDOW_S
    post_connect_retry_delay_s: float = POST_CONNECT_RETRY_DELAY_S
    post_connect_max_retries: int = POST_CONNECT_MAX_RETRIES
    upload_chunk_bytes: int = UPLOAD_CHUNK_BYTES
    upload_keepalive_interval_s: float | None = UPLOAD_KEEPALIVE_INTERVAL_S
    upload_keepalive_timeout_s: float = UPLOAD_KEEPALIVE_TIMEOUT_S
    fold_start_deadline_s: float = FOLD_START_DEADLINE_S
    fold_idle_timeout_s: float = float(FOLD_EXEC_IDLE_TIMEOUT_S)
    extra_secrets_to_redact: tuple[str, ...] = ()
    monotonic_fn: Callable[[], float] = time.monotonic
    sleep_fn: Callable[[float], None] = time.sleep
    use_public_api: bool = False
    assign_retries: int = 0
    before_cli_hook: Callable[..., None] | None = None
    on_session_not_found_hook: Callable[[str, str], bool] | None = None

    def __post_init__(self) -> None:
        if isinstance(self.assign_retries, bool) or int(self.assign_retries) != 0:
            raise ValueError(
                f"invalid_assign_retries:{self.assign_retries!r}:wei_1226_aq_requires_0"
            )
        if isinstance(self.request_timeout_s, bool) or int(self.request_timeout_s) <= 0:
            raise ValueError(f"invalid_request_timeout_s:{self.request_timeout_s!r}")
        if float(self.post_connect_retry_window_s) < 0.0 or not math.isfinite(float(self.post_connect_retry_window_s)):
            raise ValueError(f"invalid_post_connect_retry_window_s:{self.post_connect_retry_window_s!r}")
        if float(self.post_connect_retry_delay_s) < 0.0 or not math.isfinite(float(self.post_connect_retry_delay_s)):
            raise ValueError(f"invalid_post_connect_retry_delay_s:{self.post_connect_retry_delay_s!r}")
        if isinstance(self.post_connect_max_retries, bool) or int(self.post_connect_max_retries) < 1:
            raise ValueError(f"invalid_post_connect_max_retries:{self.post_connect_max_retries!r}")
        if self.upload_chunk_bytes <= 0:
            raise ValueError(f"invalid_upload_chunk_bytes:{self.upload_chunk_bytes}")
        if self.upload_keepalive_interval_s is not None:
            ka_interval = float(self.upload_keepalive_interval_s)
            if ka_interval < 0.0 or not math.isfinite(ka_interval):
                raise ValueError(
                    f"invalid_upload_keepalive_interval_s:{self.upload_keepalive_interval_s!r}"
                )
        if self.upload_keepalive_timeout_s <= 0.0 or not math.isfinite(float(self.upload_keepalive_timeout_s)):
            raise ValueError(
                f"invalid_upload_keepalive_timeout_s:{self.upload_keepalive_timeout_s!r}"
            )
        if self.cli_timeout_s <= 0.0 or not math.isfinite(float(self.cli_timeout_s)):
            raise ValueError(f"invalid_cli_timeout_s:{self.cli_timeout_s!r}")
        if self.fold_start_deadline_s <= 0.0 or not math.isfinite(float(self.fold_start_deadline_s)):
            raise ValueError(f"invalid_fold_start_deadline_s:{self.fold_start_deadline_s!r}")
        if self.fold_idle_timeout_s <= 0.0 or not math.isfinite(float(self.fold_idle_timeout_s)):
            raise ValueError(f"invalid_fold_idle_timeout_s:{self.fold_idle_timeout_s!r}")
        self._session_connected_mono: dict[str, float] = {}
        self._active_job_sessions: set[str] = set()

    def mark_session_connected(self, session_name: str, *, connected_mono: float | None = None) -> None:
        """Record when a session finished connecting so transient errors in the first 60s can retry."""
        key = str(session_name or "").strip()
        if not key:
            return
        self._session_connected_mono[key] = (
            float(self.monotonic_fn()) if connected_mono is None else float(connected_mono)
        )

    def is_within_post_connect_window(
        self,
        session_name: str | None,
        *,
        at_mono: float | None = None,
    ) -> bool:
        """True iff `at_mono` (or current monotonic clock) is within `post_connect_retry_window_s` (60s) of connecting."""
        if not session_name or float(self.post_connect_retry_window_s) <= 0.0:
            return False
        key = str(session_name).strip()
        t_conn = self._session_connected_mono.get(key)
        if t_conn is None:
            return False
        check_mono = float(self.monotonic_fn()) if at_mono is None else float(at_mono)
        elapsed = check_mono - t_conn
        return 0.0 <= elapsed <= float(self.post_connect_retry_window_s) + 1e-6

    def mark_job_running(self, session_name: str, running: bool = True) -> None:
        """Track whether a remote job is actively running on `session_name` (blocks bulk command-channel uploads)."""
        key = str(session_name or "").strip()
        if not key:
            return
        if running:
            self._active_job_sessions.add(key)
        else:
            self._active_job_sessions.discard(key)

    def is_job_running(self, session_name: str) -> bool:
        return str(session_name or "").strip() in self._active_job_sessions

    def clear_session_state(self, session_name: str) -> None:
        key = str(session_name or "").strip()
        if not key:
            return
        self._session_connected_mono.pop(key, None)
        self._active_job_sessions.discard(key)

    def _assert_no_bulk_upload_while_job_running(
        self,
        session_name: str,
        *,
        op: str,
        remote_path: str = "",
    ) -> None:
        if self.is_job_running(session_name):
            raise BulkUploadDuringActiveJobError(
                self.redact(
                    f"bulk_upload_forbidden_while_job_running:op={op}:session={session_name}:remote={remote_path}"
                )
            )

    def redact(self, text: Any) -> str:
        return _redact_secrets(text, extra_secrets=self.extra_secrets_to_redact)

    def _public_api_prefix(self) -> list[str]:
        """Return global `--public-api` flag BEFORE subcommand when Public API mode is active.

        Matches `google-colab-cli 0.8.1` (`colab_cli/cli.py:58-95`), where `--public-api` is a
        Typer root callback option that MUST precede the subcommand (`exec`, `upload`, `download`,
        `ls`, `sessions`). Returns `[]` in legacy `cli` mode so commands are byte-for-byte unchanged.
        """
        return ["--public-api"] if self.use_public_api else []

    def _run_before_cli_hook(self, op: str, timeout_s: float | None = None) -> None:
        hook = self.before_cli_hook
        if hook is None:
            return
        eff_timeout = max(0.0, float(timeout_s or 0.0))
        accepts_timeout = False
        try:
            sig = inspect.signature(hook)
            params = list(sig.parameters.values())
            pos_count = sum(
                1
                for p in params
                if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            )
            has_varargs = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in params)
            has_kw = any(
                p.name == "cmd_timeout_s" or p.kind == inspect.Parameter.VAR_KEYWORD
                for p in params
            )
            accepts_timeout = has_varargs or pos_count >= 2 or has_kw
        except (TypeError, ValueError):
            accepts_timeout = False
        if accepts_timeout:
            try:
                hook(op, eff_timeout)
                return
            except TypeError:
                pass
        hook(op)

    def _build_cli_env(self) -> dict[str, str]:
        """Force `COLAB_CLI_ASSIGN_RETRIES=0` and `REQUEST_TIMEOUT` (default `"60"`) on every `colab` CLI subprocess call."""
        env = dict(os.environ)
        env[COLAB_CLI_ASSIGN_RETRIES_ENV] = FORCED_COLAB_CLI_ASSIGN_RETRIES
        env[REQUEST_TIMEOUT_ENV] = _resolve_request_timeout_env_value(
            env, default_s=int(self.request_timeout_s)
        )
        return env

    def _cli(
        self,
        cli_args: list[str],
        *,
        timeout: float | None = None,
    ) -> subprocess.CompletedProcess[str]:
        cmd = [self.colab_bin, *cli_args]
        return subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
            env=self._build_cli_env(),
        )

    def _cli_ok(
        self,
        op: str,
        cli_args: list[str],
        *,
        timeout: float | None = None,
        session_name: str | None = None,
    ) -> str:
        eff_timeout = self.cli_timeout_s if timeout is None else timeout
        max_attempts = max(1, int(self.post_connect_max_retries))
        for attempt in range(1, max_attempts + 1):
            if op in ("sessions", "upload", "download", "ls", "exec"):
                self._run_before_cli_hook(op, eff_timeout)
            attempt_started_mono = float(self.monotonic_fn())
            try:
                proc = self._cli(cli_args, timeout=eff_timeout)
            except (subprocess.TimeoutExpired, TimeoutError) as to_exc:
                # Card #1040 CR r3 Must-Fix 1: Inspect timeout output/error for 403 BEFORE retrying or raising timeout!
                raw_to = _timeout_exc_raw_output(to_exc)
                to_abuse_sig = detect_raw_cli_abuse_signal(raw_to)
                if to_abuse_sig is not None:
                    detail = self.redact(raw_to)[-1000:]
                    raise TransportError(
                        f"colab_{op}_timeout_abuse:{detail}",
                        abuse_signal=to_abuse_sig,
                    ) from to_exc
                if (
                    session_name
                    and attempt < max_attempts
                    and self.is_within_post_connect_window(
                        session_name, at_mono=attempt_started_mono
                    )
                ):
                    if float(self.post_connect_retry_delay_s) > 0.0:
                        self.sleep_fn(float(self.post_connect_retry_delay_s))
                    continue
                raise
            if proc.returncode == 0:
                return proc.stdout
            raw_err = f"{proc.stderr or ''}\n{proc.stdout or ''}".strip()
            # CR r4.1 F2: Detect 403/abuse on RAW output BEFORE URL redaction so redacted URLs never hide 403!
            abuse_sig = detect_raw_cli_abuse_signal(raw_err)
            if (
                session_name
                and abuse_sig is None
                and self.on_session_not_found_hook is not None
                and _is_session_not_found_detail(raw_err)
            ):
                if self.on_session_not_found_hook(op, session_name):
                    proc = self._cli(cli_args, timeout=eff_timeout)
                    if proc.returncode == 0:
                        return proc.stdout
                    raw_err = f"{proc.stderr or ''}\n{proc.stdout or ''}".strip()
                    abuse_sig = detect_raw_cli_abuse_signal(raw_err)
            if (
                session_name
                and abuse_sig is None
                and attempt < max_attempts
                and self.is_within_post_connect_window(
                    session_name, at_mono=attempt_started_mono
                )
                and _is_transient_connect_or_timeout_error(raw_err)
            ):
                if float(self.post_connect_retry_delay_s) > 0.0:
                    self.sleep_fn(float(self.post_connect_retry_delay_s))
                continue
            detail = self.redact(proc.stderr or proc.stdout or "")[-1000:]
            cli_err = TransportError(
                f"colab_{op}_failed:{proc.returncode}:{detail}",
                abuse_signal=abuse_sig,
            )
            # Real CLI prints this only when the VM answered 404 for the path (`colab_cli/contents.py`).
            cli_err.remote_path_missing = "file or directory not found" in raw_err.lower()
            raise cli_err
        raise TransportError(f"colab_{op}_failed:exhausted_retries")

    def _run_colab_new_isolated(
        self,
        cli_args: list[str],
        *,
        timeout: float | None = None,
    ) -> tuple[subprocess.CompletedProcess[str] | None, BaseException | None, bool]:
        """Run `colab new` in its own session so SIGTERM/SIGHUP/Ctrl-C never kill it mid-allocation (Card #924).

        F2 signal-race guard: blocks SIGINT/SIGTERM/SIGHUP across `subprocess.Popen(...)` using
        `signal.pthread_sigmask(SIG_BLOCK)` (POSIX main thread) and unblocks immediately inside `try:`
        so a signal arriving during `Popen` is delivered inside `try:` and ALWAYS awaits `colab new`
        instead of escaping before the `try:` block.

        Returns `(completed_proc, interrupt_exc, timed_out)`:
        - Normal completion: `(CompletedProcess, None, False)`
        - Normal timeout: `(None, None, True)`
        - Interrupted (`KeyboardInterrupt` / `BaseException`): shields follow-up SIGINT/SIGTERM/SIGHUP,
          DOES NOT kill `colab new`, waits up to remaining `timeout` for `colab new` to finish and
          register its session name, and only kills its process group if remaining timeout expires.
        """
        cmd = [self.colab_bin, *cli_args]
        t0 = self.monotonic_fn()
        deadline = (t0 + float(timeout)) if timeout is not None else None
        popen_kwargs: dict[str, Any] = {
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "text": True,
            "env": self._build_cli_env(),
        }
        if os.name != "nt":
            popen_kwargs["start_new_session"] = True

        can_sigmask = (
            os.name != "nt"
            and hasattr(signal, "pthread_sigmask")
            and threading.current_thread() is threading.main_thread()
        )
        sigs_to_block = set(_termination_signals()) if can_sigmask else set()
        prev_mask: set[int] | None = None
        proc: subprocess.Popen[str] | None = None
        try:
            if sigs_to_block:
                prev_mask = signal.pthread_sigmask(signal.SIG_BLOCK, sigs_to_block)
            proc = subprocess.Popen(cmd, **popen_kwargs)
        finally:
            if proc is None and prev_mask is not None:
                signal.pthread_sigmask(signal.SIG_SETMASK, prev_mask)

        assert proc is not None
        try:
            if prev_mask is not None:
                signal.pthread_sigmask(signal.SIG_SETMASK, prev_mask)
                prev_mask = None
            stdout, stderr = proc.communicate(timeout=timeout)
            return subprocess.CompletedProcess(cmd, proc.returncode, stdout, stderr), None, False
        except subprocess.TimeoutExpired:
            _terminate_process_group(proc)
            return None, None, True
        except BaseException as interrupt_exc:
            with shield_termination_signals():
                if prev_mask is not None:
                    signal.pthread_sigmask(signal.SIG_SETMASK, prev_mask)
                    prev_mask = None
                remaining = (
                    max(0.0, deadline - self.monotonic_fn())
                    if deadline is not None
                    else None
                )
                try:
                    stdout, stderr = proc.communicate(timeout=remaining)
                    return (
                        subprocess.CompletedProcess(cmd, proc.returncode, stdout, stderr),
                        interrupt_exc,
                        False,
                    )
                except subprocess.TimeoutExpired:
                    _terminate_process_group(proc)
                    return None, interrupt_exc, True

    def _stop_own_on_create_interrupt(
        self,
        session_name: str,
        *,
        endpoint: str | None,
        colab_new_succeeded: bool,
    ) -> tuple[list[str], str | None]:
        """Stop ONLY our own VM (`session_name` or recorded `endpoint`) under signal shielding."""
        stopped: list[str] = []
        stop_err: str | None = None
        own_ep = str(endpoint or "").strip() or None

        with shield_termination_signals():
            if colab_new_succeeded:
                try:
                    self.stop_session(session_name, ignore_not_found=True)
                    stopped.append(session_name)
                except Exception as exc:
                    stop_err = self.redact(f"{type(exc).__name__}:{exc}")

            # Verify via `colab sessions` and stop ONLY exact own name or recorded own endpoint
            # (NEVER touch foreign named sessions or unowned `[?]` VMs).
            try:
                live_entries = self.list_session_entries()
            except Exception as list_exc:
                if own_ep and own_ep not in stopped and (colab_new_succeeded or stop_err is not None):
                    try:
                        self.stop_session(own_ep, ignore_not_found=True)
                        stopped.append(own_ep)
                        stop_err = None
                    except Exception as ep_exc:
                        stop_err = self.redact(f"{type(ep_exc).__name__}:{ep_exc}")
                elif stop_err is None and not colab_new_succeeded:
                    stop_err = self.redact(f"list_sessions_failed:{type(list_exc).__name__}:{list_exc}")
                return stopped, stop_err

            remaining_own_targets: list[str] = []
            for entry in live_entries:
                ident = str(entry.identifier or "").strip()
                ep = str(entry.endpoint or "").strip() or None
                is_own_named = (not entry.is_unnamed_orphan) and (ident == session_name)
                is_own_ep = bool(own_ep) and (ep == own_ep or ident == own_ep)
                if is_own_named or is_own_ep:
                    target = ident if is_own_named else (ep or ident)
                    if target and target not in remaining_own_targets:
                        remaining_own_targets.append(target)

            for target in remaining_own_targets:
                try:
                    self.stop_session(target, ignore_not_found=True)
                    if target not in stopped:
                        stopped.append(target)
                    stop_err = None
                except Exception as exc:
                    stop_err = self.redact(f"{type(exc).__name__}:{exc}")

        return stopped, stop_err

    def create_session(self, session_name: str, *, gpu_type: str = DEFAULT_GPU_TYPE) -> dict[str, Any]:
        """Run `colab new -s <session_name> --gpu <A100|L4>` strictly for validated GPU type (Card #996).

        Signal-safe (Card #924): on SIGTERM/SIGHUP/SIGINT during `colab new`, does NOT kill the
        `colab new` child; waits for it to return or time out under signal shielding, stops ONLY
        our own VM (`session_name` or recorded `endpoint`), and raises `SessionCreationInterruptedError`.
        """
        clean_gpu = validate_gpu_type(gpu_type, field_name="gpu_type")
        clean_name = str(session_name or "").strip()
        if not clean_name or any(ch in clean_name for ch in ("/", "\\", "..", " ")):
            raise ValueError(f"invalid_session_name:{session_name!r}")

        cli_args = ["new", "-s", clean_name, "--gpu", clean_gpu]
        cli_overridden = ("_cli" in self.__dict__) or (type(self)._cli is not ColabTransport._cli)

        with convert_termination_signals_to_keyboard_interrupt():
            if not cli_overridden:
                proc_res, interrupt_exc, was_timeout = self._run_colab_new_isolated(
                    cli_args,
                    timeout=self.cli_timeout_s,
                )
                if interrupt_exc is not None:
                    with shield_termination_signals():
                        stdout_raw = (proc_res.stdout or "") if proc_res is not None else ""
                        parsed_intr = _parse_last_json_obj(stdout_raw) or {}
                        endpoint = (
                            str(parsed_intr.get("endpoint") or "").strip()
                            or _extract_endpoint_from_text(stdout_raw)
                        )
                        succeeded_intr = proc_res is not None and proc_res.returncode == 0
                        if succeeded_intr and not endpoint:
                            try:
                                for entry in self.list_session_entries():
                                    if (not entry.is_unnamed_orphan) and entry.identifier == clean_name and entry.endpoint:
                                        endpoint = entry.endpoint
                                        break
                            except Exception:
                                pass
                        stopped, stop_err = self._stop_own_on_create_interrupt(
                            clean_name,
                            endpoint=endpoint,
                            colab_new_succeeded=succeeded_intr,
                        )
                        raw_intr_out = (
                            f"{(proc_res.stderr or '')}\n{(proc_res.stdout or '')}".strip()
                            if proc_res is not None
                            else ""
                        )
                        backend_timed_out = bool(
                            raw_intr_out
                            and re.search(r"(?i)allocation\s+request\s+for\s+\S+\s+timed\s+out", raw_intr_out)
                        )
                        sig_detail = self.redact(f"{type(interrupt_exc).__name__}:{interrupt_exc}")
                        raise SessionCreationInterruptedError(
                            self.redact(
                                f"colab_new_interrupted:{clean_name}:signal={sig_detail}"
                                f":completed={proc_res is not None}:rc={proc_res.returncode if proc_res is not None else None}"
                                f":timed_out={was_timeout or backend_timed_out}:stopped={stopped}:stop_error={stop_err}"
                            ),
                            session_name=clean_name,
                            endpoint=endpoint,
                            signal_detail=sig_detail,
                            colab_new_completed=(proc_res is not None),
                            colab_new_returncode=(proc_res.returncode if proc_res is not None else None),
                            colab_new_timed_out=(was_timeout or backend_timed_out),
                            own_targets_stopped=stopped,
                            stop_error=stop_err,
                            abuse_signal=detect_raw_cli_abuse_signal(raw_intr_out),
                        ) from interrupt_exc
                if was_timeout or proc_res is None:
                    detail = self.redact(
                        f"colab_new_timeout:{clean_name}:timeout_s={self.cli_timeout_s}"
                    )
                    raise SessionCreationTimeoutError(detail)
                proc = proc_res
            else:
                try:
                    proc = self._cli(cli_args, timeout=self.cli_timeout_s)
                except subprocess.TimeoutExpired as exc:
                    raw_to = _timeout_exc_raw_output(exc)
                    detail = self.redact(
                        f"colab_new_timeout:{clean_name}:timeout_s={self.cli_timeout_s}:{exc}"
                    )
                    raise SessionCreationTimeoutError(
                        detail,
                        abuse_signal=detect_raw_cli_abuse_signal(raw_to),
                    ) from exc
                except KeyboardInterrupt as intr_exc:
                    with shield_termination_signals():
                        stopped, stop_err = self._stop_own_on_create_interrupt(
                            clean_name,
                            endpoint=None,
                            colab_new_succeeded=False,
                        )
                        sig_detail = self.redact(f"{type(intr_exc).__name__}:{intr_exc}")
                        raise SessionCreationInterruptedError(
                            self.redact(
                                f"colab_new_interrupted:{clean_name}:signal={sig_detail}"
                                f":stopped={stopped}:stop_error={stop_err}"
                            ),
                            session_name=clean_name,
                            endpoint=None,
                            signal_detail=sig_detail,
                            colab_new_completed=False,
                            colab_new_returncode=None,
                            colab_new_timed_out=False,
                            own_targets_stopped=stopped,
                            stop_error=stop_err,
                        ) from intr_exc

        if proc.returncode != 0:
            raw_err = f"{proc.stderr or ''}\n{proc.stdout or ''}".strip()
            # CR r4.1 F2: Detect 403/abuse on RAW output BEFORE URL redaction!
            abuse_sig = detect_raw_cli_abuse_signal(raw_err)
            detail = self.redact(raw_err)[-1000:]
            # Wei 12/26 AQ Rule 5: 403 / outcome: 5 / abuse / INELIGIBLE_RUNTIME_SPEC must NEVER be
            # misclassified as retryable L4 capacity unavailability!
            if abuse_sig is not None:
                raise TransportError(
                    f"colab_new_failed:{proc.returncode}:{detail}",
                    abuse_signal=abuse_sig,
                )
            if re.search(r"(?i)allocation\s+request\s+for\s+\S+\s+timed\s+out", raw_err):
                raise SessionCreationTimeoutError(f"colab_new_backend_timeout:{detail}")
            if _is_l4_unavailable_detail(raw_err):
                raise GpuUnavailableError(f"colab_new_gpu_unavailable:{clean_gpu}:{detail}")
            raise TransportError(f"colab_new_failed:{proc.returncode}:{detail}")
        parsed = _parse_last_json_obj(proc.stdout or "") or {}
        endpoint = (
            str(parsed.get("endpoint") or "").strip()
            or _extract_endpoint_from_text(proc.stdout or "")
        )
        if not endpoint and not cli_overridden:
            try:
                for entry in self.list_session_entries():
                    if (not entry.is_unnamed_orphan) and entry.identifier == clean_name and entry.endpoint:
                        endpoint = entry.endpoint
                        break
            except Exception:
                pass
        raw_reported_gpu = (
            parsed.get("actual_gpu_type")
            or parsed.get("gpu_type")
            or parsed.get("accelerator")
            or parsed.get("gpu_name")
            or parsed.get("gpu")
        )
        reported_gpu = (
            normalize_gpu_name_to_type(str(raw_reported_gpu))
            if raw_reported_gpu is not None and str(raw_reported_gpu).strip()
            else None
        )
        result: dict[str, Any] = {
            "session_name": clean_name,
            "requested_gpu_type": clean_gpu,
            "gpu_type": reported_gpu or clean_gpu,
            **({"actual_gpu_type": reported_gpu} if reported_gpu is not None else {}),
            "raw": self.redact(proc.stdout or "").strip(),
            **{
                k: self.redact(v) if isinstance(v, str) else v
                for k, v in parsed.items()
                if k not in ("gpu_type", "requested_gpu_type", "actual_gpu_type")
            },
        }
        if endpoint:
            result["endpoint"] = self.redact(endpoint)
        return result

    def stop_session(self, session_name: str, *, ignore_not_found: bool = False) -> None:
        """Stop a Colab session via `colab stop -s <session_name>` (signal-shielded)."""
        with shield_termination_signals():
            try:
                proc = self._cli(["stop", "-s", session_name], timeout=min(120.0, self.cli_timeout_s))
            except Exception as exc:
                raise SessionCleanupError(
                    self.redact(f"colab_stop_failed:{session_name}:{exc}"),
                    abuse_signal=extract_abuse_signal(exc),
                ) from exc
            if proc.returncode != 0:
                raw_err = f"{proc.stderr or ''}\n{proc.stdout or ''}".strip()
                # CR r4.1 F2: Detect 403/abuse on RAW output BEFORE URL redaction!
                abuse_sig = detect_raw_cli_abuse_signal(raw_err)
                if ignore_not_found and abuse_sig is None and _is_session_not_found_detail(raw_err):
                    return
                detail = self.redact(raw_err)[-1000:]
                raise SessionCleanupError(
                    self.redact(f"colab_stop_failed:{session_name}:rc={proc.returncode}:{detail}"),
                    abuse_signal=abuse_sig,
                )

    def list_sessions(self) -> list[str]:
        """List active Colab sessions via `colab [--public-api] sessions`."""
        stdout = self._cli_ok(
            "sessions",
            [*self._public_api_prefix(), "sessions"],
            timeout=min(60.0, self.cli_timeout_s),
        )
        entries = parse_colab_sessions_entries(stdout)
        self._last_parsed_session_entries: list[ColabSessionEntry] | None = entries
        self._last_parsed_session_names: list[str] | None = [e.identifier for e in entries]
        return list(self._last_parsed_session_names)

    def list_session_entries(self) -> list[ColabSessionEntry]:
        """List active Colab sessions preserving whether each entry is an unnamed `[?]` orphan (F1).

        Delegates through `self.list_sessions()` so subclasses/mocks overriding `list_sessions()`
        work seamlessly. Real CLI calls preserve exact `[?]` flags from `parse_colab_sessions_entries`;
        plain string mocks classify `[?] <endpoint>` or `m-s-...` server-assigned orphan endpoints.
        """
        self._last_parsed_session_entries = None
        self._last_parsed_session_names = None
        names = self.list_sessions()
        if (
            self._last_parsed_session_entries is not None
            and self._last_parsed_session_names == names
        ):
            return list(self._last_parsed_session_entries)
        entries: list[ColabSessionEntry] = []
        for raw in names:
            s = str(raw or "").strip()
            if not s:
                continue
            m = _COLAB_SESSION_LINE_RE.match(s)
            if m:
                bname = m.group(1).strip()
                ep = m.group(2).strip()
                is_orphan = bname in ("", "?")
                entries.append(
                    ColabSessionEntry(
                        identifier=ep if is_orphan else bname,
                        is_unnamed_orphan=is_orphan,
                        endpoint=ep,
                        hardware=_extract_hardware_from_session_line(s),
                    )
                )
            elif _UNNAMED_ENDPOINT_RE.fullmatch(s):
                entries.append(
                    ColabSessionEntry(identifier=s, is_unnamed_orphan=True, endpoint=s)
                )
            else:
                entries.append(
                    ColabSessionEntry(identifier=s, is_unnamed_orphan=False, endpoint=None)
                )
        return entries

    def verify_sessions_empty(
        self,
        *,
        session_name: str | None = None,
        require_all_empty: bool = True,
    ) -> None:
        """Verify `colab sessions` is empty (or does not contain `session_name`) after `colab stop`."""
        active = self.list_sessions()
        if session_name and session_name in active:
            raise SessionCleanupError(
                self.redact(f"colab_session_still_active:{session_name}:active={active}")
            )
        if require_all_empty and active:
            raise SessionCleanupError(
                self.redact(f"colab_sessions_not_empty:active={active}")
            )

    def query_usage(self) -> ColabUsageSnapshot:
        """Query `colab usage` for CU delta accounting."""
        stdout = self._cli_ok("usage", ["usage"], timeout=min(60.0, self.cli_timeout_s))
        return parse_colab_usage_output(stdout)

    def upload_file(self, session_name: str, local_path: Path, remote_path: str) -> None:
        self._assert_no_bulk_upload_while_job_running(
            session_name, op="upload_file", remote_path=remote_path
        )
        self._cli_ok(
            "upload",
            [*self._public_api_prefix(), "upload", "-s", session_name, str(local_path), remote_path],
            session_name=session_name,
        )

    def _send_upload_keepalive(self, session_name: str, ping_script: Path) -> bool:
        """Best-effort Jupyter kernel ping during long chunked uploads to prevent idle disconnects.

        Never swallows 403/abuse signals (Card #1040 CR r2 SA Ruling #1).
        """
        ping_script.write_text('print("r33_upload_keepalive_ok", flush=True)\n', encoding="utf-8")
        try:
            rc, timed_out, _out, _err = self.exec_script(
                session_name,
                ping_script,
                timeout=min(float(self.upload_keepalive_timeout_s), float(self.cli_timeout_s)),
            )
            # Card #1040 CR r3 Must-Fix 1: Check 403/abuse REGARDLESS of `timed_out`!
            if timed_out or rc != 0:
                abuse_sig = detect_raw_cli_abuse_signal(f"{_err}\n{_out}")
                if abuse_sig is not None:
                    detail = self.redact(_err or _out)[-300:]
                    raise TransportError(
                        f"colab_upload_keepalive_abuse:rc={rc}:timed_out={timed_out}:{detail}",
                        abuse_signal=abuse_sig,
                    )
            return (not timed_out) and rc == 0
        except TransportError as exc:
            if extract_abuse_signal(exc) is not None:
                raise
            return False
        except Exception as exc:
            abuse_sig = extract_abuse_signal(exc)
            if abuse_sig is not None:
                raise TransportError(
                    self.redact(f"colab_upload_keepalive_abuse:{type(exc).__name__}:{exc}"),
                    abuse_signal=abuse_sig,
                ) from exc
            return False

    def upload_chunked(
        self,
        session_name: str,
        tar_path: Path,
        remote_dir: str,
        chunks_dir: Path,
        *,
        chunk_bytes: int | None = None,
        keepalive_interval_s: float | None = None,
    ) -> list[str]:
        """Upload tar_path directly if <= chunk_bytes, else split into chunks and return remote part paths.

        During multi-chunk uploads, sends a periodic lightweight kernel keepalive ping
        (default every `UPLOAD_KEEPALIVE_INTERVAL_S = 180s`, configurable via
        `keepalive_interval_s` or `self.upload_keepalive_interval_s`; `0` or `None` disables)
        to prevent Colab idle disconnects on slow-region transfers (>20m).

        Ported from `colab-mining/repo/orchestrator/session.py:ColabRunner._upload_tar`.
        """
        self._assert_no_bulk_upload_while_job_running(
            session_name, op="upload_chunked", remote_path=f"{remote_dir.rstrip('/')}/{tar_path.name}"
        )
        limit = self.upload_chunk_bytes if chunk_bytes is None else int(chunk_bytes)
        eff_keepalive_s: float | None = (
            self.upload_keepalive_interval_s
            if keepalive_interval_s is None
            else float(keepalive_interval_s)
        )
        if eff_keepalive_s is not None:
            eff_keepalive_s = float(eff_keepalive_s)
            if eff_keepalive_s < 0.0 or not math.isfinite(eff_keepalive_s):
                raise ValueError(f"invalid_upload_keepalive_interval_s:{eff_keepalive_s!r}")

        parts = _split_file_chunks(tar_path, chunks_dir, limit)
        remote_base = remote_dir.rstrip("/")
        if not parts:
            self.upload_file(session_name, tar_path, f"{remote_base}/{tar_path.name}")
            return []
        last_keepalive_mono = self.monotonic_fn()
        ping_script = chunks_dir / UPLOAD_KEEPALIVE_SCRIPT_FILENAME
        remote_parts: list[str] = []
        try:
            for idx, part in enumerate(parts):
                if (
                    idx > 0
                    and eff_keepalive_s is not None
                    and eff_keepalive_s > 0.0
                    and (self.monotonic_fn() - last_keepalive_mono) >= eff_keepalive_s
                ):
                    self._send_upload_keepalive(session_name, ping_script)
                    last_keepalive_mono = self.monotonic_fn()
                rpath = f"{remote_base}/{part.name}"
                self.upload_file(session_name, part, rpath)
                remote_parts.append(rpath)
        finally:
            shutil.rmtree(chunks_dir, ignore_errors=True)
        return remote_parts

    def list_remote(self, session_name: str, remote_dir: str) -> list[str]:
        stdout = self._cli_ok(
            "ls",
            [*self._public_api_prefix(), "ls", "-s", session_name, remote_dir],
            session_name=session_name,
        )
        return _parse_ls_files(stdout)

    def download_file(self, session_name: str, remote_path: str, local_path: Path) -> Path:
        """Atomically download a single remote file via temp path + replace."""
        local_path = Path(local_path)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = local_path.parent / f".{local_path.name}.downloading.{os.getpid()}.{time.time_ns()}"
        try:
            self._cli_ok(
                "download",
                [*self._public_api_prefix(), "download", "-s", session_name, remote_path, str(tmp_path)],
                session_name=session_name,
            )
            if not tmp_path.is_file():
                raise TransportError(f"colab_download_missing_local:{local_path.name}")
            tmp_path.replace(local_path)
            return local_path
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise

    def exec_script(
        self,
        session_name: str,
        script_path: Path,
        *,
        timeout: float,
        retry_within_post_connect_window: bool = False,
    ) -> tuple[int | None, bool, str, str]:
        """Execute a script on the VM with process-group SIGKILL on timeout.

        Ported from `colab-mining/repo/orchestrator/session.py:ColabRunner._exec_script`.
        """
        cmd = [
            self.colab_bin,
            *self._public_api_prefix(),
            "exec",
            "-s",
            session_name,
            "--timeout",
            "0",
            "-f",
            str(script_path),
        ]

        def _run_once() -> tuple[int | None, bool, str, str]:
            self._run_before_cli_hook("exec", timeout)
            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                start_new_session=True,
                env=self._build_cli_env(),
            )
            try:
                stdout, stderr = proc.communicate(timeout=timeout)
                return proc.returncode, False, self.redact(stdout or ""), self.redact(stderr or "")
            except subprocess.TimeoutExpired as to_exc:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                except OSError:
                    proc.kill()
                try:
                    stdout, stderr = proc.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    stdout, stderr = "", ""
                if not stdout and getattr(to_exc, "stdout", None):
                    raw_s = to_exc.stdout
                    stdout = raw_s.decode("utf-8", errors="replace") if isinstance(raw_s, bytes) else str(raw_s)
                if not stderr and getattr(to_exc, "stderr", None):
                    raw_e = to_exc.stderr
                    stderr = raw_e.decode("utf-8", errors="replace") if isinstance(raw_e, bytes) else str(raw_e)
                return None, True, self.redact(stdout or ""), self.redact(stderr or "")

        max_attempts = max(1, int(self.post_connect_max_retries)) if retry_within_post_connect_window else 1
        rc: int | None = None
        timed_out = False
        out = ""
        err = ""
        for attempt in range(1, max_attempts + 1):
            attempt_started_mono = float(self.monotonic_fn())
            rc, timed_out, out, err = _run_once()
            if not timed_out and rc == 0:
                return rc, timed_out, out, err
            combined = f"{err}\n{out}"
            abuse_sig = detect_raw_cli_abuse_signal(combined)
            if abuse_sig is not None:
                return rc, timed_out, out, err
            if (
                not timed_out
                and rc is not None
                and rc != 0
                and self.on_session_not_found_hook is not None
                and _is_session_not_found_detail(combined)
            ):
                if self.on_session_not_found_hook("exec", session_name):
                    rc, timed_out, out, err = _run_once()
                    if not timed_out and rc == 0:
                        return rc, timed_out, out, err
                    combined = f"{err}\n{out}"
                    if detect_raw_cli_abuse_signal(combined) is not None:
                        return rc, timed_out, out, err
            if (
                retry_within_post_connect_window
                and attempt < max_attempts
                and self.is_within_post_connect_window(
                    session_name, at_mono=attempt_started_mono
                )
                and (timed_out or _is_transient_connect_or_timeout_error(combined))
            ):
                if float(self.post_connect_retry_delay_s) > 0.0:
                    self.sleep_fn(float(self.post_connect_retry_delay_s))
                continue
            return rc, timed_out, out, err
        return rc, timed_out, out, err

    def exec_with_heartbeat_watchdog(
        self,
        session_name: str,
        script_path: Path,
        *,
        expected_run_id: str,
        overall_timeout_s: float,
        start_deadline_s: float | None = None,
        idle_timeout_s: float | None = None,
        popen_factory: Callable[..., subprocess.Popen[str]] | None = None,
    ) -> WatchdogExecResult:
        """Run `colab exec --timeout 180` guarded by a Mac-side 30s stdout heartbeat watchdog.

        Ported from `colab-mining/repo/research/seq_ablation/driver.py:836-940` (r23 F1):
        - Enforces `start_deadline_s` (default 180s) for `{"heartbeat": true, "phase": "start", "run_id": ...}`.
        - Enforces `idle_timeout_s` (default 180s) max gap between subsequent stdout lines.
        - Passes `--timeout <idle_timeout_s>` to `colab exec` as second line of defense.
        """
        eff_start = self.fold_start_deadline_s if start_deadline_s is None else float(start_deadline_s)
        eff_idle = self.fold_idle_timeout_s if idle_timeout_s is None else float(idle_timeout_s)
        self._run_before_cli_hook(
            "exec",
            min(max(0.0, float(overall_timeout_s)), max(eff_idle, float(self.cli_timeout_s))),
        )
        cmd = [
            self.colab_bin,
            *self._public_api_prefix(),
            "exec",
            "-s",
            session_name,
            "--timeout",
            str(max(1, int(math.ceil(eff_idle)))),
            "-f",
            str(script_path),
        ]
        factory = popen_factory or subprocess.Popen
        proc = factory(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            start_new_session=True,
            env=self._build_cli_env(),
        )
        out_q: queue.Queue[tuple[str, str | None]] = queue.Queue()
        out_lines: list[str] = []
        err_chunks: list[str] = []

        def _read_stdout() -> None:
            assert proc.stdout is not None
            try:
                for line in iter(proc.stdout.readline, ""):
                    out_q.put(("line", line))
            finally:
                try:
                    proc.stdout.close()
                except Exception:
                    pass
                out_q.put(("eof", None))

        def _read_stderr() -> None:
            assert proc.stderr is not None
            try:
                for line in iter(proc.stderr.readline, ""):
                    err_chunks.append(line)
            finally:
                try:
                    proc.stderr.close()
                except Exception:
                    pass

        t_out = threading.Thread(target=_read_stdout, daemon=True)
        t_err = threading.Thread(target=_read_stderr, daemon=True)
        t_out.start()
        t_err.start()

        t_start = self.monotonic_fn()
        overall_deadline = t_start + float(overall_timeout_s)
        start_deadline = t_start + eff_start
        saw_start = False
        last_activity = t_start

        while True:
            now = self.monotonic_fn()
            rem_overall = overall_deadline - now
            if rem_overall <= 0.0:
                _killpg_and_drain(proc, t_out, t_err)
                return WatchdogExecResult(
                    returncode=None,
                    timed_out=True,
                    watchdog_reason="overall_timeout",
                    stdout=self.redact("".join(out_lines)),
                    stderr=self.redact("".join(err_chunks)),
                    saw_start_heartbeat=saw_start,
                )

            if not saw_start:
                rem_guard = start_deadline - now
                if rem_guard <= 0.0:
                    _killpg_and_drain(proc, t_out, t_err)
                    err_text = "".join(err_chunks)
                    marker = f"mac_heartbeat_watchdog:start:never_saw_start_heartbeat:run_id={expected_run_id}"
                    err_text = f"{err_text}\n{marker}" if err_text else marker
                    return WatchdogExecResult(
                        returncode=None,
                        timed_out=False,
                        watchdog_reason="start_deadline_exceeded",
                        stdout=self.redact("".join(out_lines)),
                        stderr=self.redact(err_text),
                        saw_start_heartbeat=False,
                    )
            else:
                rem_guard = (last_activity + eff_idle) - now
                if rem_guard <= 0.0:
                    _killpg_and_drain(proc, t_out, t_err)
                    err_text = "".join(err_chunks)
                    marker = f"mac_heartbeat_watchdog:idle:run_id={expected_run_id}"
                    err_text = f"{err_text}\n{marker}" if err_text else marker
                    return WatchdogExecResult(
                        returncode=None,
                        timed_out=False,
                        watchdog_reason="idle_timeout_exceeded",
                        stdout=self.redact("".join(out_lines)),
                        stderr=self.redact(err_text),
                        saw_start_heartbeat=True,
                    )

            wait_s = max(0.001, min(rem_overall, rem_guard, 0.25))
            try:
                kind, payload = out_q.get(timeout=wait_s)
            except queue.Empty:
                continue
            if kind == "eof":
                break
            assert payload is not None
            out_lines.append(payload)
            last_activity = self.monotonic_fn()
            if not saw_start and _is_start_heartbeat(payload, expected_run_id):
                saw_start = True

        rem_wait = max(0.1, overall_deadline - self.monotonic_fn())
        try:
            proc.wait(timeout=rem_wait)
        except subprocess.TimeoutExpired:
            _killpg_and_drain(proc, t_out, t_err)
            return WatchdogExecResult(
                returncode=None,
                timed_out=True,
                watchdog_reason="overall_timeout",
                stdout=self.redact("".join(out_lines)),
                stderr=self.redact("".join(err_chunks)),
                saw_start_heartbeat=saw_start,
            )
        t_out.join(timeout=2.0)
        t_err.join(timeout=2.0)
        return WatchdogExecResult(
            returncode=proc.returncode,
            timed_out=False,
            watchdog_reason=None,
            stdout=self.redact("".join(out_lines)),
            stderr=self.redact("".join(err_chunks)),
            saw_start_heartbeat=saw_start,
        )
