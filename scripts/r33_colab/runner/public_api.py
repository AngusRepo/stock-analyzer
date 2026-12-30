"""Official Google Colab Public API boot, in-memory OAuth, redaction, and `sessions.json` bridge.

Sync / Drift Notice (Card #1040 SA Ruling #4 — NOT byte-for-byte identical to `colab-mining`):
- StockVision copy: `stockvision-cloudflare-v12/scripts/r33_colab/runner/public_api.py`
  (pre-r2 baseline SHA-256 at `da51b6b0`: `2365abc64cd5e62a372e984d33fd23fa28330c71f583252a22570af7ab85f628`;
   diverges from `colab-mining` including single-session CU cap 360 vs 15, HTMLParser stripping,
   and non-leaking duplicate page-token error; verify live hash with `shasum -a 256`).
- `colab-mining` copy: `colab-mining/repo/research/colab_public_api/shared/public_api.py`
  (SHA-256: `4fc908669faa00a528cab5492c9106e032dade431154597ae600a368d23ee4d5`).
- WARNING: 整份複製過去會把十年線單台上限從 15 改成 360，同步前須先拆開常數。
  Do NOT bulk-copy `boot_ledger.py` / `public_api.py` between repos until per-repo constants
  are split out cleanly.

Guarantees (Card #942 r2.1 F1-F5 + PR #915 r4.1):
- Optional lazy imports for `requests` and `filelock` (`_require_requests`, `_sessions_store_lock`)
  so bare Python without third-party packages can still import cleanly.
- F2 Keychain single-read lifecycle:
  - Reads OAuth credentials AT MOST ONCE via `google-colab-cli`'s own Python over stdout pipe
    (`timeout=30.0s`). ZERO fallback to `/usr/bin/security` and ZERO fallback to legacy `token.json`.
  - Separate, explicit errors for keychain denied vs not logged in vs timeout; 0 retries, 0 POST.
  - Holds full credential (including `refresh_token`) in memory only; refreshes expired access
    tokens in memory without re-reading keychain; `get_secrets_best_effort()` reads the same
    in-memory session without triggering extra keychain reads.
  - Exports credentials strictly in memory for piping to detached watchdog via `stdin=PIPE`.
- F4 Ambiguous boot late-appearing VM protection:
  - `reconcile_ambiguous_runtime_until_absent_or_deleted`: polls every 15s; 404 alone is NEVER
    sufficient — requires 10 continuous minutes (`600s`) of BOTH `GET` 404 AND `list_runtimes`
    absent before returning `reason="confirmed_absent"`. If VM appears at any point, immediately
    deletes it with dual verification (`reason="stopped"`).
- F5 Strict assigned machine-type verification:
  - `parse_runtime_dict` NEVER fabricates default `L4`/`VARIANT_GPU`/`SHAPE_STANDARD` when fields
    are missing.
  - Both direct `POST` success AND `GET`-recovered paths verify exact `(variant, accelerator,
    shape)` equality; any mismatch or missing field immediately tears down the VM and raises
    `PublicApiSpecMismatchError`.
- ZERO automatic `POST` retries (`max_retries=0` by design).
- Strict secret redaction: NEVER prints or persists OAuth/proxy tokens, GCP project IDs or
  numbers, account emails, or runtime/colab proxy URLs (including `*.colab.dev`).
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import fcntl
import html
from html.parser import HTMLParser
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import threading
import time
from typing import Any, Callable, Collection, Iterable, Iterator, Mapping, Sequence
import uuid

try:
    import filelock as _filelock
except ModuleNotFoundError:  # pragma: no cover - bare Python without filelock (F1)
    _filelock = None  # type: ignore[assignment]

try:
    import requests as _requests
except ModuleNotFoundError:  # pragma: no cover - bare Python without requests (F1)
    _requests = None  # type: ignore[assignment]

from .boot_ledger import (
    classify_public_api_429,
    contains_no_runtimes_token,
    detect_boot_abuse_signal,
    detect_extra_non_no_runtimes_reason,
    detect_public_api_block_signal,
)
try:
    from .ledger import (
        DEFAULT_PUBLIC_API_SESSION_CU_CAP,
        HARD_PUBLIC_API_SESSION_CU_CAP,
    )
except ImportError:
    # Standalone verbatim copy in sibling repos (e.g. colab-mining) without runner/ledger.py
    DEFAULT_PUBLIC_API_SESSION_CU_CAP = 15.0
    HARD_PUBLIC_API_SESSION_CU_CAP = 360.0

# ---------------------------------------------------------------------------
# Lazy dependency helpers (F1 / PR #915 r4.1 parity)
# ---------------------------------------------------------------------------


def _require_requests() -> Any:
    if _requests is None:
        raise PublicApiError(
            "missing_optional_dependency_requests:install_requests_for_public_api_mode"
        )
    return _requests


def _requests_network_exceptions() -> tuple[type[BaseException], ...]:
    if _requests is None:
        return ()
    return (_requests.Timeout, _requests.ConnectionError, _requests.RequestException)


@contextmanager
def _sessions_store_lock(store_path: Path, *, write: bool) -> Iterator[None]:
    """Acquire `filelock.ReadWriteLock` when available, else stdlib `fcntl.flock` on `<store>.lock`."""
    lock_file = f"{store_path}.lock"
    if _filelock is not None:
        rw_lock = _filelock.ReadWriteLock(lock_file, is_singleton=False)
        ctx = rw_lock.write_lock() if write else rw_lock.read_lock()
        with ctx:
            yield
        return
    fd = os.open(lock_file, os.O_CREAT | os.O_RDWR, _OWNER_ONLY_MODE)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX if write else fcntl.LOCK_SH)
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

DEFAULT_PUBLIC_API_BASE = "https://colaboratory.googleapis.com"
PUBLIC_API_VARIANT_L4 = "VARIANT_GPU"
PUBLIC_API_ACCELERATOR_L4 = "L4"
PUBLIC_API_VARIANT_TPU = "VARIANT_TPU"
PUBLIC_API_ACCELERATOR_V6E1 = "V6E1"
PUBLIC_API_SHAPE_STANDARD = "SHAPE_STANDARD"

DEFAULT_L4_ONLY_PUBLIC_API_SPECS: frozenset[tuple[str, str, str]] = frozenset({
    (PUBLIC_API_VARIANT_L4, PUBLIC_API_ACCELERATOR_L4, PUBLIC_API_SHAPE_STANDARD),
})

ALLOWED_TEN_YEAR_PUBLIC_API_SPECS: frozenset[tuple[str, str, str]] = frozenset({
    ("VARIANT_GPU", "L4", "SHAPE_STANDARD"),
    ("VARIANT_GPU", "G4", "SHAPE_STANDARD"),
    ("VARIANT_GPU", "A100", "SHAPE_STANDARD"),
    ("VARIANT_TPU", "V6E1", "SHAPE_STANDARD"),
})

# SPEC defaults & hard caps (session CU caps single-sourced from `.ledger` per Card #1040)
DEFAULT_PUBLIC_API_MAX_RUNTIME_S = 3 * 3600  # 10,800 s (3 hours default for monthly runner)
HARD_PUBLIC_API_MAX_RUNTIME_S = 3 * 3600
MAX_TEN_YEAR_SINGLE_VM_RUNTIME_S = 20 * 3600  # 72,000 s (20 hours hard max per SPEC.md:531)
DEFAULT_PUBLIC_API_TOKEN_REFRESH_MARGIN_S = 10 * 60
DEFAULT_PUBLIC_API_WARMUP_MAX_ATTEMPTS = 3
DEFAULT_PUBLIC_API_WARMUP_TIMEOUT_S = 90.0
DEFAULT_PUBLIC_API_WARMUP_RETRY_DELAY_S = 20.0

DEFAULT_RECONCILE_GET_ATTEMPTS = 1
DEFAULT_RECONCILE_GET_INTERVAL_S = 2.0
DEFAULT_AMBIGUOUS_ABSENCE_WINDOW_S = 600.0  # F4: 10 continuous minutes of GET 404 + list absent
DEFAULT_AMBIGUOUS_POLL_INTERVAL_S = 15.0    # F4: poll every 15 seconds
DEFAULT_DELETE_VERIFY_MAX_ATTEMPTS = 5
DEFAULT_DELETE_VERIFY_BACKOFF_S: tuple[float, ...] = (1.0, 2.0, 4.0, 8.0, 16.0)

QUOTA_PROJECT_ENV_VARS: tuple[str, ...] = (
    "COLAB_PUBLIC_API_QUOTA_PROJECT",
    "GOOGLE_CLOUD_QUOTA_PROJECT",
    "GOOGLE_CLOUD_PROJECT",
    "GCLOUD_PROJECT",
)
DEFAULT_GCLOUD_BIN_CANDIDATES: tuple[str, ...] = (
    "/opt/homebrew/bin/gcloud",
    "/usr/local/bin/gcloud",
)
DEFAULT_CLOUDSDK_PYTHON = "/opt/homebrew/bin/python3.12"

# F2: Read keyring strictly via google-colab-cli's own Python (NO `/usr/bin/security`, NO legacy token.json!).
KEYRING_SERVICE_NAME = "google-colab-cli"
KEYRING_USERNAME = "oauth_token"
DEFAULT_COLAB_CLI_PYTHON = (
    Path.home() / ".local" / "share" / "uv" / "tools" / "google-colab-cli" / "bin" / "python"
)
DEFAULT_KEYRING_TIMEOUT_S = 30.0
DEFAULT_ACCESS_TOKEN_REFRESH_SKEW_S = 60.0
DEFAULT_OAUTH_TOKEN_URI = "https://oauth2.googleapis.com/token"

DEFAULT_COLAB_SESSIONS_PATH = Path.home() / ".config" / "colab-cli" / "sessions.json"
_OWNER_ONLY_MODE = 0o600
_XSSI_PREFIX = ")]}'\n"
_RUNTIME_ID_RE = re.compile(r"^[a-z][a-z0-9-]{0,62}$")

DEFAULT_LRO_POLL_INTERVAL_S = 2.0
DEFAULT_LRO_TIMEOUT_S = 120.0

TokenProvider = Callable[[], str]

_KEYCHAIN_READ_HELPER_SCRIPT = (
    "import json, sys\n"
    "service, user = sys.argv[1], sys.argv[2]\n"
    "try:\n"
    "    import keyring\n"
    "    raw = keyring.get_password(service, user)\n"
    "except Exception as exc:\n"
    "    msg = f'{type(exc).__name__}:{exc}'\n"
    "    low = msg.lower()\n"
    "    denied = any(k in low for k in (\n"
    "        'denied', 'cancel', 'errsecauthfailed', 'userinteractionnotallowed',\n"
    "        '-128', '-25293', '-25308', 'refused', 'permission', 'not allowed',\n"
    "    ))\n"
    "    print(json.dumps({'status': 'denied' if denied else 'error', 'error': msg}))\n"
    "    sys.exit(2 if denied else 3)\n"
    "if not raw or not str(raw).strip():\n"
    "    print(json.dumps({'status': 'not_found'}))\n"
    "    sys.exit(4)\n"
    "print(json.dumps({'status': 'ok', 'token_json': str(raw).strip()}))\n"
)

_DENIED_KEYWORDS: tuple[str, ...] = (
    "denied",
    "cancel",
    "errsecauthfailed",
    "userinteractionnotallowed",
    "-128",
    "-25293",
    "-25308",
    "refused",
    "permission",
    "not allowed",
    "被拒絕",
)


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class PublicApiError(RuntimeError):
    """Base error for official Colab Public API integration."""


class PublicApiAuthError(PublicApiError):
    """Raised fail-closed when OAuth credentials or GCP quota project ID are unavailable."""


class PublicApiKeychainDeniedError(PublicApiAuthError):
    """F2: Raised when OS keychain access is denied/canceled by user (0 retries, 0 POST)."""


class PublicApiNotLoggedInError(PublicApiAuthError):
    """F2: Raised when no google-colab-cli login credential exists in keychain (0 retries, 0 POST)."""


class PublicApiSpecMismatchError(PublicApiError):
    """F5: Raised when Google returns a runtime whose variant/accelerator/shape differs or is missing."""


class PublicApiRuntimeGoneError(PublicApiError):
    """Raised ONLY when `GET /v1beta/runtimes/{id}` explicitly returns HTTP 404."""


class PublicApiHttpError(PublicApiError):
    """Raised on non-2xx or LRO error response from the Colab Public API."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        grpc_code: int | None = None,
        error_code: str | None = None,
        error_reason: str | None = None,
        error_reasons: tuple[str, ...] | list[str] = (),
        response_excerpt: str = "",
        operation_name: str | None = None,
        post_rejected: bool = False,
        abuse_signal: str | None = None,
        is_no_runtimes: bool = False,
        http_method: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.grpc_code = grpc_code
        self.error_code = error_code
        self.error_reason = error_reason
        self.error_reasons = list(error_reasons)
        self.response_excerpt = response_excerpt
        self.operation_name = operation_name
        self.post_rejected = bool(post_rejected)
        self.abuse_signal = abuse_signal
        self.is_no_runtimes = bool(is_no_runtimes)
        self.http_method = (str(http_method).strip().upper() or None) if http_method else None


class PublicApiRateLimitStopError(PublicApiHttpError):
    """Card #1049 Case 3: HTTP 429 without NO_RUNTIMES and without block wording -> stop run, 0 retries, notify Claude."""

    is_rate_limit_stop: bool = True


# ---------------------------------------------------------------------------
# Strict Secret Redaction (token, GCP project ID/number, account, proxy URL)
# ---------------------------------------------------------------------------

_PUBLIC_API_REDACT_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(r"(?i)(\b(?:bearer|basic)\s+)[^\s\"',;}\]]+"),
        r"\1<REDACTED>",
    ),
    (
        re.compile(r"ya29\.[A-Za-z0-9._-]{8,}"),
        "<REDACTED_TOKEN>",
    ),
    (
        re.compile(
            r"(?i)(\b(?:authorization|x-goog-user-project|x-colab-runtime-proxy-token|"
            r"x-goog-colab-token)\s*[:=]\s*['\"]?)[^'\"\r\n,;}\]]+"
        ),
        r"\1<REDACTED>",
    ),
    (
        re.compile(
            r"(?i)(['\"]?(?:access_token|refresh_token|client_secret|id_token|"
            r"runtime_proxy_token|proxy_token|token)['\"]?\s*[:=]\s*['\"]?)[^'\"\r\n,;}\]]+"
        ),
        r"\1<REDACTED>",
    ),
    (
        re.compile(r"(?i)(\bprojects?[ =/:]+)[A-Za-z0-9][A-Za-z0-9_-]{4,}"),
        r"\1<REDACTED>",
    ),
    (
        re.compile(
            r"(?i)(['\"]?(?:project_?number|project_?id|quota_project(?:_id)?|project)['\"]?\s*[:=]\s*['\"]?)"
            r"[^\s'\",;}\]]+"
        ),
        r"\1<REDACTED>",
    ),
    (
        re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"),
        "<REDACTED_ACCOUNT>",
    ),
    (
        re.compile(
            r"https?://[^\s'\"<>)\]}]*(?:googleusercontent\.com|colab\.research\.google\.com/tun|"
            r"colab\.dev|runtime[-.]?proxy|proxy\.colab|proxy\.)[^\s'\"<>)\]}]*"
        ),
        "<REDACTED_COLAB_URL>",
    ),
    (
        re.compile(r"https?://[^\s'\"<>)\]}]*[?&](?:token|key|auth)=[^\s'\"<>)\]}]*"),
        "<REDACTED_COLAB_URL>",
    ),
)

_SENSITIVE_DICT_KEYS: frozenset[str] = frozenset({
    "authorization",
    "x-goog-user-project",
    "x-colab-runtime-proxy-token",
    "x-goog-colab-token",
    "access_token",
    "refresh_token",
    "id_token",
    "client_secret",
    "proxy_token",
    "runtime_proxy_token",
    "token",
    "quota_project",
    "quota_project_id",
    "project_id",
    "project_number",
    "gcp_project",
    "account",
    "email",
    "user_email",
    "proxy_url",
    "connection_url",
    "runtime_url",
})


def redact_public_api_secrets(value: Any, *, extra_secrets: Iterable[str] = ()) -> Any:
    """Recursively scrub tokens, GCP project IDs/numbers, account emails, and runtime proxy URLs."""
    secrets_clean = [str(s).strip() for s in extra_secrets if s and str(s).strip()]
    secrets_clean.sort(key=len, reverse=True)

    def _scrub_str(text: str) -> str:
        out = text
        for secret in secrets_clean:
            out = out.replace(secret, "<REDACTED>")
        for pat, repl in _PUBLIC_API_REDACT_PATTERNS:
            out = pat.sub(repl, out)
        return out

    if isinstance(value, str):
        return _scrub_str(value)
    if isinstance(value, Mapping):
        sanitized: dict[str, Any] = {}
        for k, v in value.items():
            k_str = _scrub_str(str(k))
            if k_str.lower() in _SENSITIVE_DICT_KEYS:
                sanitized[k_str] = "<REDACTED>"
            else:
                sanitized[k_str] = redact_public_api_secrets(v, extra_secrets=secrets_clean)
        return sanitized
    if isinstance(value, list):
        return [redact_public_api_secrets(item, extra_secrets=secrets_clean) for item in value]
    if isinstance(value, tuple):
        return tuple(redact_public_api_secrets(item, extra_secrets=secrets_clean) for item in value)
    return value


def _redact_and_excerpt(
    text: str,
    *,
    max_chars: int = 300,
    from_tail: bool = False,
    extra_secrets: Iterable[str] = (),
) -> str:
    scrubbed = str(redact_public_api_secrets(str(text or "").strip(), extra_secrets=extra_secrets))
    if max_chars <= 0 or len(scrubbed) <= max_chars:
        return scrubbed
    return scrubbed[-max_chars:] if from_tail else scrubbed[:max_chars]


def validate_runtime_id(runtime_id: str) -> str:
    cleaned = str(runtime_id or "").strip()
    if not _RUNTIME_ID_RE.match(cleaned):
        raise ValueError(
            f"invalid_runtime_id:{cleaned!r}:must_match_1_to_63_lowercase_alnum_dash_starting_with_letter"
        )
    return cleaned


def generate_runtime_id(prefix: str = "sv-r33") -> str:
    """Generate a unique per-attempt runtimeId matching Colab Public API discovery rules."""
    base = re.sub(r"[^a-z0-9-]+", "-", str(prefix or "sv-r33").lower()).strip("-")
    if not base or not base[0].isalpha():
        base = "sv-r33"
    suffix = uuid.uuid4().hex[:12]
    candidate = f"{base[:48]}-{suffix}"
    return validate_runtime_id(candidate)


# ---------------------------------------------------------------------------
# In-Memory OAuth Credential Session & Quota Project Loaders (F2)
# ---------------------------------------------------------------------------


def _resolve_gcloud_project_in_memory(
    *,
    env: Mapping[str, str] | None = None,
    gcloud_candidates: Sequence[str] = DEFAULT_GCLOUD_BIN_CANDIDATES,
    cloudsdk_python: str = DEFAULT_CLOUDSDK_PYTHON,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> str | None:
    """Resolve GCP project ID strictly in memory via absolute-path `gcloud config get-value project`."""
    gcloud_bin: str | None = None
    for cand in gcloud_candidates:
        if cand and os.path.isfile(cand) and os.access(cand, os.X_OK):
            gcloud_bin = cand
            break
    if gcloud_bin is None:
        gcloud_bin = shutil.which("gcloud")
    if not gcloud_bin:
        return None

    child_env = dict(os.environ if env is None else env)
    if (
        not child_env.get("CLOUDSDK_PYTHON")
        and cloudsdk_python
        and os.path.isfile(cloudsdk_python)
    ):
        child_env["CLOUDSDK_PYTHON"] = cloudsdk_python

    runner_fn = run_cmd or subprocess.run
    try:
        proc = runner_fn(
            [gcloud_bin, "config", "get-value", "project"],
            capture_output=True,
            text=True,
            timeout=15.0,
            check=False,
            env=child_env,
        )
    except Exception:
        return None
    if proc.returncode != 0:
        return None
    val = str(proc.stdout or "").strip().splitlines()
    if not val:
        return None
    project = val[-1].strip()
    if not project or project.lower() in ("(unset)", "none", "null"):
        return None
    return project


def load_quota_project_id(
    env: Mapping[str, str] | None = None,
    *,
    allow_gcloud_fallback: bool = True,
    gcloud_candidates: Sequence[str] = DEFAULT_GCLOUD_BIN_CANDIDATES,
    cloudsdk_python: str = DEFAULT_CLOUDSDK_PYTHON,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> str:
    """Read GCP quota project ID from env vars, falling back to in-memory `gcloud` config."""
    source = os.environ if env is None else env
    for key in QUOTA_PROJECT_ENV_VARS:
        val = str(source.get(key) or "").strip()
        if val:
            return val
    if allow_gcloud_fallback:
        proj = _resolve_gcloud_project_in_memory(
            env=source,
            gcloud_candidates=gcloud_candidates,
            cloudsdk_python=cloudsdk_python,
            run_cmd=run_cmd,
        )
        if proj:
            return proj
    raise PublicApiAuthError(
        "missing_quota_project_env:set COLAB_PUBLIC_API_QUOTA_PROJECT or GOOGLE_CLOUD_PROJECT"
    )


def _is_denied_error_text(text: str) -> bool:
    low = str(text or "").lower()
    return any(tok in low for tok in _DENIED_KEYWORDS)


def _read_raw_colab_cli_token_json_via_cli_python(
    *,
    colab_cli_python: Path | str | None = None,
    timeout_s: float = DEFAULT_KEYRING_TIMEOUT_S,
    keyring_getter: Callable[[str, str], str | None] | None = None,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> str:
    """F2: Read OAuth credential JSON ONCE via `google-colab-cli`'s own Python over stdout pipe.

    - NO `/usr/bin/security` fallback!
    - NO `~/.config/colab-cli/token.json` fallback!
    - ZERO retries on denied, not logged in, timeout (30s), or error!
    - Distinct errors for denied (`PublicApiKeychainDeniedError`) vs not logged in
      (`PublicApiNotLoggedInError`) vs timeout (`PublicApiAuthError`).
    """
    if keyring_getter is not None:
        try:
            raw = keyring_getter(KEYRING_SERVICE_NAME, KEYRING_USERNAME)
        except PublicApiAuthError:
            raise
        except Exception as exc:
            err_txt = f"{type(exc).__name__}:{exc}"
            if _is_denied_error_text(err_txt):
                raise PublicApiKeychainDeniedError(
                    "colab_cli_keychain_access_denied:鑰匙圈存取被拒絕，已停止（0 次重試、0 次 POST）"
                ) from None
            raise PublicApiAuthError(
                f"colab_cli_keychain_read_error:{type(exc).__name__}"
            ) from None
        if not raw or not str(raw).strip():
            raise PublicApiNotLoggedInError(
                "colab_cli_oauth_not_logged_in:沒有登入 google-colab-cli（鑰匙圈無憑證），請先執行 colab login"
            )
        return str(raw).strip()

    cli_py = Path(colab_cli_python) if colab_cli_python is not None else DEFAULT_COLAB_CLI_PYTHON
    if run_cmd is None and (not cli_py.is_file() or not os.access(cli_py, os.X_OK)):
        raise PublicApiAuthError(
            f"colab_cli_python_missing:找不到 google-colab-cli Python（{cli_py}），無法讀取鑰匙圈"
        )

    runner_fn = run_cmd or subprocess.run
    try:
        proc = runner_fn(
            [str(cli_py), "-c", _KEYCHAIN_READ_HELPER_SCRIPT, KEYRING_SERVICE_NAME, KEYRING_USERNAME],
            capture_output=True,
            text=True,
            timeout=float(timeout_s),
            check=False,
        )
    except subprocess.TimeoutExpired:
        raise PublicApiAuthError(
            f"colab_cli_keychain_timeout:鑰匙圈 {float(timeout_s):.0f} 秒沒有回應，已停止（0 次重試、0 次 POST）"
        ) from None
    except FileNotFoundError:
        raise PublicApiAuthError(
            f"colab_cli_python_missing:找不到 google-colab-cli Python（{cli_py}），無法讀取鑰匙圈"
        ) from None
    except Exception as exc:
        err_txt = f"{type(exc).__name__}:{exc}"
        if _is_denied_error_text(err_txt):
            raise PublicApiKeychainDeniedError(
                "colab_cli_keychain_access_denied:鑰匙圈存取被拒絕，已停止（0 次重試、0 次 POST）"
            ) from None
        raise PublicApiAuthError(
            f"colab_cli_keychain_subprocess_failed:{type(exc).__name__}"
        ) from None

    stdout_str = (proc.stdout or "").strip()
    stderr_str = (proc.stderr or "").strip()
    parsed: dict[str, Any] | None = None
    if stdout_str:
        for line in reversed(stdout_str.splitlines()):
            s = line.strip()
            if s.startswith("{") and s.endswith("}"):
                try:
                    cand = json.loads(s)
                    if isinstance(cand, dict):
                        parsed = cand
                        break
                except json.JSONDecodeError:
                    pass

    if parsed is not None:
        status = str(parsed.get("status") or "").strip().lower()
        if status == "ok":
            tok_json = str(parsed.get("token_json") or "").strip()
            if tok_json:
                return tok_json
            raise PublicApiNotLoggedInError(
                "colab_cli_oauth_not_logged_in:沒有登入 google-colab-cli（鑰匙圈無憑證），請先執行 colab login"
            )
        if status == "not_found":
            raise PublicApiNotLoggedInError(
                "colab_cli_oauth_not_logged_in:沒有登入 google-colab-cli（鑰匙圈無憑證），請先執行 colab login"
            )
        if status == "denied":
            raise PublicApiKeychainDeniedError(
                "colab_cli_keychain_access_denied:鑰匙圈存取被拒絕，已停止（0 次重試、0 次 POST）"
            )
        err_detail = str(parsed.get("error") or "")
        if _is_denied_error_text(err_detail):
            raise PublicApiKeychainDeniedError(
                "colab_cli_keychain_access_denied:鑰匙圈存取被拒絕，已停止（0 次重試、0 次 POST）"
            )
        raise PublicApiAuthError(
            f"colab_cli_keychain_read_error:{redact_public_api_secrets(err_detail)[:200]}"
        )

    combined = f"{stdout_str}\n{stderr_str}".strip()
    if proc.returncode == 2 or _is_denied_error_text(combined):
        raise PublicApiKeychainDeniedError(
            "colab_cli_keychain_access_denied:鑰匙圈存取被拒絕，已停止（0 次重試、0 次 POST）"
        )
    if proc.returncode == 4:
        raise PublicApiNotLoggedInError(
            "colab_cli_oauth_not_logged_in:沒有登入 google-colab-cli（鑰匙圈無憑證），請先執行 colab login"
        )
    raise PublicApiAuthError(
        f"colab_cli_keychain_read_failed:rc={proc.returncode}:{redact_public_api_secrets(combined)[:200]}"
    )


def _parse_oauth_expiry_utc(raw_expiry: Any) -> datetime | None:
    if not raw_expiry:
        return None
    text = str(raw_expiry).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _refresh_oauth_info_in_memory(
    info: dict[str, Any],
    *,
    refresh_transport: Any | None = None,
    refresh_http_fn: Callable[[str, Mapping[str, str]], Mapping[str, Any]] | None = None,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
) -> str:
    """Refresh an expired OAuth access token purely in memory using `refresh_token` (0 keychain reads)."""
    refresh_token = str(info.get("refresh_token") or "").strip()
    if not refresh_token:
        raise PublicApiAuthError("colab_cli_oauth_token_expired_without_refresh_token")

    # Path A: Custom injectable refresh HTTP helper (ideal for deterministic tests & bare Python)
    if refresh_http_fn is not None:
        token_uri = str(info.get("token_uri") or DEFAULT_OAUTH_TOKEN_URI).strip()
        payload = {
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
            "client_id": str(info.get("client_id") or "").strip(),
            "client_secret": str(info.get("client_secret") or "").strip(),
        }
        resp_data = refresh_http_fn(token_uri, payload)
        new_tok = str(resp_data.get("access_token") or resp_data.get("token") or "").strip()
        if not new_tok:
            raise PublicApiAuthError("colab_cli_oauth_refresh_empty_token")
        expires_in = float(resp_data.get("expires_in") or 3600.0)
        new_exp = (now_fn().astimezone(timezone.utc) + timedelta(seconds=expires_in)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        info["token"] = new_tok
        info["expiry"] = new_exp
        return new_tok

    # Path B: google-auth Credentials if installed
    try:
        from google.auth.transport.requests import Request as GoogleAuthRequest
        from google.oauth2.credentials import Credentials

        creds = Credentials.from_authorized_user_info(info)
        req = refresh_transport if refresh_transport is not None else GoogleAuthRequest()
        creds.refresh(req)
        new_tok = str(creds.token or "").strip()
        if not new_tok:
            raise PublicApiAuthError("colab_cli_oauth_refresh_empty_token")
        info["token"] = new_tok
        if creds.expiry is not None:
            exp_dt = creds.expiry
            if exp_dt.tzinfo is None:
                exp_dt = exp_dt.replace(tzinfo=timezone.utc)
            info["expiry"] = exp_dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        else:
            info["expiry"] = (now_fn().astimezone(timezone.utc) + timedelta(hours=1)).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )
        return new_tok
    except ModuleNotFoundError:
        pass
    except PublicApiAuthError:
        raise
    except Exception as exc:
        raise PublicApiAuthError(f"colab_cli_oauth_refresh_failed:{type(exc).__name__}") from None

    # Path C: Direct HTTPS token-endpoint POST via requests (no google-auth required)
    reqs = _require_requests()
    token_uri = str(info.get("token_uri") or DEFAULT_OAUTH_TOKEN_URI).strip()
    form_data = {
        "grant_type": "refresh_token",
        "refresh_token": refresh_token,
        "client_id": str(info.get("client_id") or "").strip(),
        "client_secret": str(info.get("client_secret") or "").strip(),
    }
    try:
        resp = reqs.post(token_uri, data=form_data, timeout=30.0)
    except Exception as exc:
        raise PublicApiAuthError(f"colab_cli_oauth_refresh_http_failed:{type(exc).__name__}") from None
    if not resp.ok:
        raise PublicApiAuthError(f"colab_cli_oauth_refresh_http_{resp.status_code}")
    try:
        resp_data = resp.json()
    except Exception as exc:
        raise PublicApiAuthError(f"colab_cli_oauth_refresh_invalid_json:{type(exc).__name__}") from None
    new_tok = str(resp_data.get("access_token") or "").strip()
    if not new_tok:
        raise PublicApiAuthError("colab_cli_oauth_refresh_empty_token")
    expires_in = float(resp_data.get("expires_in") or 3600.0)
    info["token"] = new_tok
    info["expiry"] = (now_fn().astimezone(timezone.utc) + timedelta(seconds=expires_in)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    return new_tok


class InMemoryOAuthCredentialSession:
    """F2: Single-read in-memory OAuth credential holder (keychain read AT MOST ONCE per lifecycle).

    - Reads keychain AT MOST ONCE (even on failure/denial, caches the error and NEVER retries!).
    - Holds full authorized-user JSON (including `refresh_token`) purely in memory.
    - Refreshes expired access tokens in memory without re-reading keychain.
    - `from_credential_json(...)` creates a zero-keychain-read session (for detached watchdog stdin pipe).
    """

    def __init__(
        self,
        *,
        initial_info: Mapping[str, Any] | None = None,
        forbid_keychain_read: bool = False,
        colab_cli_python: Path | str | None = None,
        timeout_s: float = DEFAULT_KEYRING_TIMEOUT_S,
        keyring_getter: Callable[[str, str], str | None] | None = None,
        run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
        refresh_transport: Any | None = None,
        refresh_http_fn: Callable[[str, Mapping[str, str]], Mapping[str, Any]] | None = None,
        now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    ) -> None:
        self._lock = threading.Lock()
        self._info: dict[str, Any] | None = dict(initial_info) if initial_info is not None else None
        self._load_error: PublicApiAuthError | None = None
        self._loaded: bool = initial_info is not None
        self._forbid_keychain_read = bool(forbid_keychain_read)
        self._colab_cli_python = colab_cli_python
        self._timeout_s = float(timeout_s)
        self._keyring_getter = keyring_getter
        self._run_cmd = run_cmd
        self._refresh_transport = refresh_transport
        self._refresh_http_fn = refresh_http_fn
        self._now_fn = now_fn
        self.keychain_read_count: int = 0

    @classmethod
    def from_credential_json(
        cls,
        raw_json: str | Mapping[str, Any],
        *,
        refresh_transport: Any | None = None,
        refresh_http_fn: Callable[[str, Mapping[str, str]], Mapping[str, Any]] | None = None,
        now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    ) -> "InMemoryOAuthCredentialSession":
        """Build a zero-keychain-read session from an already-loaded JSON payload (e.g. watchdog stdin)."""
        if isinstance(raw_json, Mapping):
            info = dict(raw_json)
        else:
            try:
                parsed = json.loads(str(raw_json or ""))
            except json.JSONDecodeError as exc:
                raise PublicApiAuthError(f"colab_cli_oauth_token_invalid_json:{exc.msg}") from None
            if not isinstance(parsed, dict):
                raise PublicApiAuthError("colab_cli_oauth_token_invalid_format")
            info = dict(parsed)
        return cls(
            initial_info=info,
            forbid_keychain_read=True,
            refresh_transport=refresh_transport,
            refresh_http_fn=refresh_http_fn,
            now_fn=now_fn,
        )

    def _ensure_loaded_locked(self) -> dict[str, Any]:
        if self._loaded:
            if self._load_error is not None:
                raise self._load_error
            assert self._info is not None
            return self._info

        self._loaded = True
        if self._forbid_keychain_read:
            self._load_error = PublicApiAuthError(
                "watchdog_missing_stdin_credentials:watchdog_forbids_keychain_read"
            )
            raise self._load_error

        self.keychain_read_count += 1
        try:
            raw_json = _read_raw_colab_cli_token_json_via_cli_python(
                colab_cli_python=self._colab_cli_python,
                timeout_s=self._timeout_s,
                keyring_getter=self._keyring_getter,
                run_cmd=self._run_cmd,
            )
            try:
                info = json.loads(raw_json)
            except json.JSONDecodeError as exc:
                raise PublicApiAuthError(f"colab_cli_oauth_token_invalid_json:{exc.msg}") from None
            if not isinstance(info, dict):
                raise PublicApiAuthError("colab_cli_oauth_token_invalid_format")
            self._info = dict(info)
            return self._info
        except PublicApiAuthError as auth_exc:
            self._load_error = auth_exc
            raise

    def ensure_loaded(self) -> None:
        with self._lock:
            self._ensure_loaded_locked()

    def get_access_token(self, *, force_refresh: bool = False) -> str:
        with self._lock:
            info = self._ensure_loaded_locked()
            cur_tok = str(info.get("token") or info.get("access_token") or "").strip()
            exp_dt = _parse_oauth_expiry_utc(info.get("expiry"))
            now_dt = self._now_fn().astimezone(timezone.utc)
            is_expired = (
                force_refresh
                or not cur_tok
                or (
                    exp_dt is not None
                    and (exp_dt - now_dt).total_seconds() <= DEFAULT_ACCESS_TOKEN_REFRESH_SKEW_S
                )
            )
            if is_expired:
                if info.get("refresh_token"):
                    return _refresh_oauth_info_in_memory(
                        info,
                        refresh_transport=self._refresh_transport,
                        refresh_http_fn=self._refresh_http_fn,
                        now_fn=self._now_fn,
                    )
                if not cur_tok:
                    raise PublicApiAuthError("colab_cli_oauth_token_expired_without_refresh_token")
                if exp_dt is not None and exp_dt <= now_dt:
                    raise PublicApiAuthError("colab_cli_oauth_token_expired_without_refresh_token")
            if not cur_tok:
                raise PublicApiAuthError("colab_cli_oauth_token_empty")
            return cur_tok

    def export_credential_dict(self) -> dict[str, Any]:
        with self._lock:
            return dict(self._ensure_loaded_locked())

    def export_credential_json(self) -> str:
        return json.dumps(self.export_credential_dict(), sort_keys=True)

    def get_known_secrets(self) -> tuple[str, ...]:
        """Return already-in-memory secrets ONLY (NEVER triggers a keychain read or HTTP refresh!)."""
        with self._lock:
            if not self._info:
                return ()
            out: list[str] = []
            for key in ("token", "access_token", "refresh_token", "client_secret"):
                val = str(self._info.get(key) or "").strip()
                if val and val not in out:
                    out.append(val)
            return tuple(out)


def load_colab_cli_oauth_token(
    *,
    colab_cli_python: Path | str | None = None,
    timeout_s: float = DEFAULT_KEYRING_TIMEOUT_S,
    keyring_getter: Callable[[str, str], str | None] | None = None,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    refresh_transport: Any | None = None,
    refresh_http_fn: Callable[[str, Mapping[str, str]], Mapping[str, Any]] | None = None,
) -> str:
    """Load & (if expired) refresh google-colab-cli's OAuth access token strictly in memory (1 read max)."""
    sess = InMemoryOAuthCredentialSession(
        colab_cli_python=colab_cli_python,
        timeout_s=timeout_s,
        keyring_getter=keyring_getter,
        run_cmd=run_cmd,
        refresh_transport=refresh_transport,
        refresh_http_fn=refresh_http_fn,
    )
    return sess.get_access_token()


# ---------------------------------------------------------------------------
# Public API Data Model & Client
# ---------------------------------------------------------------------------


def parse_expire_time_utc(raw: str | None) -> datetime | None:
    text = str(raw or "").strip()
    if not text:
        return None
    iso = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        dt = datetime.fromisoformat(iso)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


@dataclass(frozen=True)
class PublicApiRuntime:
    """In-memory representation of a runtime returned by `POST/GET /v1beta/runtimes`."""

    name: str
    endpoint: str
    proxy_url: str
    proxy_token: str
    expire_time: str | None
    variant: str
    accelerator: str
    shape: str

    def __repr__(self) -> str:
        return (
            f"PublicApiRuntime(name={self.name!r}, endpoint={self.endpoint!r}, "
            f"variant={self.variant!r}, accelerator={self.accelerator!r}, "
            f"shape={self.shape!r}, proxy_url='<REDACTED>', proxy_token='<REDACTED>')"
        )

    def expire_datetime_utc(self) -> datetime | None:
        return parse_expire_time_utc(self.expire_time)

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "endpoint": self.endpoint,
            "expire_time": self.expire_time,
            "variant": self.variant,
            "accelerator": self.accelerator,
            "shape": self.shape,
        }


def _strip_xssi(text: str) -> str:
    return text[len(_XSSI_PREFIX) :] if text.startswith(_XSSI_PREFIX) else text


def _extract_error_details_reasons(
    err_obj: Mapping[str, Any],
    *,
    extra_secrets: Iterable[str] = (),
) -> list[str]:
    details = err_obj.get("details")
    if not isinstance(details, list):
        return []
    reasons: list[str] = []
    for item in details:
        if isinstance(item, Mapping):
            reason = str(item.get("reason") or "").strip()
            if reason:
                reasons.append(str(redact_public_api_secrets(reason, extra_secrets=extra_secrets)))
    return reasons


_HTML_WS_RE = re.compile(r"\s+")
_MAX_LIST_RUNTIMES_PAGES = 50


class _VisibleHtmlTextExtractor(HTMLParser):
    """Stdlib HTMLParser stripping `<script>`, `<style>`, comments, and tags safely (CodeQL py/bad-tag-filter)."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._skip_depth = 0
        self._chunks: list[str] = []
        self.has_unclosed_skip_or_comment: bool = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() in ("script", "style"):
            self._skip_depth += 1
        elif self._skip_depth == 0:
            self._chunks.append(" ")

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() in ("script", "style"):
            if self._skip_depth > 0:
                self._skip_depth -= 1
            self._chunks.append(" ")
        elif self._skip_depth == 0:
            self._chunks.append(" ")

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0 and data:
            self._chunks.append(data)

    def finish(self) -> str:
        # Inspect buffered rawdata BEFORE close() so unclosed `<!--` comments and
        # unclosed `<script>`/`<style>` tags are detected reliably across Python versions.
        pending = str(getattr(self, "rawdata", "") or "")
        if self._skip_depth > 0 or "<!--" in pending:
            self.has_unclosed_skip_or_comment = True
        self.close()
        if self._skip_depth > 0:
            self.has_unclosed_skip_or_comment = True
        return _HTML_WS_RE.sub(" ", "".join(self._chunks)).strip()

    def get_text(self) -> str:
        return _HTML_WS_RE.sub(" ", "".join(self._chunks)).strip()


def _extract_visible_text_from_non_json_body(raw_body: str) -> str:
    """Card #1049 r3 Must-Fix 4 + Card #1040 CR r1/r2: Strip `<style>`, `<script>`, HTML comments & tags via `HTMLParser`.

    Falls back to unescaped raw text (without regex tag filters, keeping CodeQL clean) when an
    unclosed `<script>`, `<style>`, or `<!--` comment is detected at EOF so abuse keywords like
    `suspended` after an unclosed tag are NEVER silently dropped.
    """
    text = str(raw_body or "")
    if "<" not in text:
        return text
    parser = _VisibleHtmlTextExtractor()
    try:
        parser.feed(text)
        visible = parser.finish()
    except Exception:
        return _HTML_WS_RE.sub(" ", html.unescape(text)).strip()
    if parser.has_unclosed_skip_or_comment:
        return _HTML_WS_RE.sub(" ", html.unescape(text)).strip()
    return visible


def _collect_full_untruncated_error_text(
    raw_body: str,
    err_obj: Mapping[str, Any] | None = None,
    *,
    parsed_body: Any | None = None,
) -> str:
    """Card #1049 r2/r3: Gather FULL untruncated Google error text (decoding JSON `\\uXXXX` escapes incl. `details[].metadata`)."""
    parts: list[str] = []
    if raw_body:
        parts.append(str(raw_body))
    if parsed_body is not None:
        try:
            parts.append(json.dumps(parsed_body, ensure_ascii=False))
        except Exception:
            pass
    if isinstance(err_obj, Mapping):
        try:
            parts.append(json.dumps(dict(err_obj), ensure_ascii=False))
        except Exception:
            pass
        for key in ("status", "message", "reason"):
            val = err_obj.get(key)
            if val:
                parts.append(str(val))
        details = err_obj.get("details")
        if isinstance(details, list):
            for item in details:
                if isinstance(item, Mapping):
                    for dk in ("reason", "message", "detail", "description", "domain"):
                        dv = item.get(dk)
                        if dv:
                            parts.append(str(dv))
                elif item:
                    parts.append(str(item))
    elif parsed_body is None and raw_body:
        stripped = str(raw_body).strip()
        if stripped.startswith(("{", "[")):
            try:
                decoded = json.loads(stripped)
                parts.append(json.dumps(decoded, ensure_ascii=False))
            except Exception:
                pass
    return "\n".join(parts)


def parse_runtime_dict(data: Mapping[str, Any]) -> PublicApiRuntime:
    """Parse a `Runtime` JSON object WITHOUT fabricating default L4/variant/shape when fields are missing (F5)."""
    name = str(data.get("name") or "").strip()
    conn = data.get("connectionInfo") or data.get("connection_info") or {}
    if not isinstance(conn, Mapping):
        conn = {}
    spec = data.get("runtimeSpec") or data.get("runtime_spec") or {}
    if not isinstance(spec, Mapping):
        spec = {}
    if isinstance(spec.get("key"), Mapping):
        spec = spec["key"]

    endpoint = str(conn.get("endpoint") or name.removeprefix("runtimes/") or "").strip()
    proxy_url = str(conn.get("url") or "").strip()
    proxy_token = str(conn.get("token") or "").strip()
    expire_time = str(conn.get("expireTime") or conn.get("expire_time") or "").strip() or None
    # F5: NEVER silently default missing variant/accelerator/shape to L4/STANDARD!
    variant = str(spec.get("variant") or "").strip()
    accelerator = str(spec.get("accelerator") or "").strip()
    shape = str(spec.get("shape") or "").strip()

    if not endpoint:
        raise PublicApiError("public_api_runtime_missing_endpoint")
    if not name:
        name = f"runtimes/{endpoint}"
    return PublicApiRuntime(
        name=name,
        endpoint=endpoint,
        proxy_url=proxy_url,
        proxy_token=proxy_token,
        expire_time=expire_time,
        variant=variant,
        accelerator=accelerator,
        shape=shape,
    )


def verify_runtime_matches_spec(
    runtime: PublicApiRuntime,
    *,
    expected_variant: str,
    expected_accelerator: str,
    expected_shape: str,
) -> None:
    """F5: Require exact non-empty match on `(variant, accelerator, shape)` or raise `PublicApiSpecMismatchError`."""
    req_v = str(expected_variant or "").strip().upper()
    req_a = str(expected_accelerator or "").strip().upper()
    req_s = str(expected_shape or "").strip().upper()
    got_v = str(getattr(runtime, "variant", "") or "").strip().upper()
    got_a = str(getattr(runtime, "accelerator", "") or "").strip().upper()
    got_s = str(getattr(runtime, "shape", "") or "").strip().upper()
    missing = [
        name
        for name, val in (("variant", got_v), ("accelerator", got_a), ("shape", got_s))
        if not val
    ]
    if missing:
        raise PublicApiSpecMismatchError(
            f"public_api_assigned_spec_missing_fields:missing={missing}:"
            f"requested={(req_v, req_a, req_s)}:got={(got_v, got_a, got_s)}:"
            f"runtime_id={getattr(runtime, 'endpoint', '')}"
        )
    if (got_v, got_a, got_s) != (req_v, req_a, req_s):
        raise PublicApiSpecMismatchError(
            f"public_api_assigned_spec_mismatch:"
            f"requested={(req_v, req_a, req_s)}:got={(got_v, got_a, got_s)}:"
            f"runtime_id={getattr(runtime, 'endpoint', '')}"
        )


class ColabPublicApiClient:
    """HTTP client for `colaboratory.googleapis.com/v1beta` with single-read in-memory OAuth (F2)."""

    def __init__(
        self,
        *,
        api_base: str = DEFAULT_PUBLIC_API_BASE,
        token_provider: TokenProvider | None = None,
        credential_session: InMemoryOAuthCredentialSession | None = None,
        oauth_credentials_json: str | Mapping[str, Any] | None = None,
        quota_project_provider: Callable[[], str] | None = None,
        quota_project: str | None = None,
        colab_cli_python: Path | str | None = None,
        keyring_timeout_s: float = DEFAULT_KEYRING_TIMEOUT_S,
        keyring_getter: Callable[[str, str], str | None] | None = None,
        keyring_run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
        refresh_transport: Any | None = None,
        refresh_http_fn: Callable[[str, Mapping[str, str]], Mapping[str, Any]] | None = None,
        now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
        request_timeout_s: float = 45.0,
        session: Any | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
        on_abuse_block: Callable[[str, str], None] | None = None,
    ) -> None:
        self.api_base = api_base.rstrip("/")
        self._custom_token_provider: TokenProvider | None = token_provider
        self._cached_custom_token: str | None = None

        if credential_session is not None:
            self._credential_session: InMemoryOAuthCredentialSession | None = credential_session
        elif oauth_credentials_json is not None:
            self._credential_session = InMemoryOAuthCredentialSession.from_credential_json(
                oauth_credentials_json,
                refresh_transport=refresh_transport,
                refresh_http_fn=refresh_http_fn,
                now_fn=now_fn,
            )
        elif token_provider is None:
            self._credential_session = InMemoryOAuthCredentialSession(
                colab_cli_python=colab_cli_python,
                timeout_s=keyring_timeout_s,
                keyring_getter=keyring_getter,
                run_cmd=keyring_run_cmd,
                refresh_transport=refresh_transport,
                refresh_http_fn=refresh_http_fn,
                now_fn=now_fn,
            )
        else:
            self._credential_session = None

        self._quota_project_provider = quota_project_provider or load_quota_project_id
        self._cached_quota_project: str | None = (
            str(quota_project).strip() if quota_project and str(quota_project).strip() else None
        )
        self.request_timeout_s = float(request_timeout_s)
        self._session = session
        self._sleep_fn = sleep_fn
        self._monotonic_fn = monotonic_fn
        self._on_abuse_block = on_abuse_block

    @property
    def keychain_read_count(self) -> int:
        if self._credential_session is not None:
            return int(self._credential_session.keychain_read_count)
        return 0

    def _get_http_session(self) -> Any:
        if self._session is None:
            reqs = _require_requests()
            self._session = reqs.Session()
        return self._session

    def _get_quota_project(self) -> str:
        if self._cached_quota_project:
            return self._cached_quota_project
        val = str(self._quota_project_provider() or "").strip()
        if not val:
            raise PublicApiAuthError("quota_project_empty")
        self._cached_quota_project = val
        return val

    def _get_access_token(self, *, force_refresh: bool = False) -> str:
        if self._credential_session is not None:
            return self._credential_session.get_access_token(force_refresh=force_refresh)
        assert self._custom_token_provider is not None
        val = str(self._custom_token_provider() or "").strip()
        if not val:
            raise PublicApiAuthError("oauth_token_empty")
        self._cached_custom_token = val
        return val

    def ensure_credentials_loaded(self) -> None:
        """Load the 1-time credential & quota project into memory (so watchdog inherits the exact same copy)."""
        if self._credential_session is not None:
            self._credential_session.ensure_loaded()
        elif self._custom_token_provider is not None and not self._cached_custom_token:
            self._get_access_token()
        if not self._cached_quota_project:
            self._get_quota_project()

    def export_watchdog_stdin_payload(self) -> str:
        """Export in-memory credentials + quota project as a single JSON line for watchdog `stdin=PIPE` (F2)."""
        self.ensure_credentials_loaded()
        cred_dict: dict[str, Any]
        if self._credential_session is not None:
            cred_dict = self._credential_session.export_credential_dict()
        else:
            cred_dict = {"token": self._cached_custom_token or self._get_access_token()}
        payload = {
            "oauth_credentials": cred_dict,
            "quota_project": self._cached_quota_project,
        }
        return json.dumps(payload, sort_keys=True)

    def get_secrets_best_effort(self) -> tuple[str, ...]:
        """F2: Return in-memory secrets ONLY without triggering extra keychain reads!"""
        found: list[str] = []
        if self._credential_session is not None:
            for s in self._credential_session.get_known_secrets():
                if s and s not in found:
                    found.append(s)
        elif self._cached_custom_token:
            found.append(self._cached_custom_token)
        elif self._custom_token_provider is not None:
            try:
                val = str(self._custom_token_provider() or "").strip()
                if val:
                    self._cached_custom_token = val
                    found.append(val)
            except Exception:
                pass
        if self._cached_quota_project:
            if self._cached_quota_project not in found:
                found.append(self._cached_quota_project)
        else:
            try:
                qp = str(self._quota_project_provider() or "").strip()
                if qp:
                    self._cached_quota_project = qp
                    if qp not in found:
                        found.append(qp)
            except Exception:
                pass
        return tuple(found)

    def _build_headers_and_secrets(
        self, *, include_json_content_type: bool = False, force_refresh: bool = False
    ) -> tuple[dict[str, str], tuple[str, ...]]:
        token = self._get_access_token(force_refresh=force_refresh)
        quota_project = self._get_quota_project()
        headers = {
            "Authorization": f"Bearer {token}",
            "x-goog-user-project": quota_project,
            "Accept": "application/json",
        }
        if include_json_content_type:
            headers["Content-Type"] = "application/json"
        known = list(self.get_secrets_best_effort())
        for s in (token, quota_project):
            if s and s not in known:
                known.append(s)
        return headers, tuple(known)

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str] | None = None,
        json_body: Mapping[str, Any] | None = None,
        timeout_s: float | None = None,
        allow_404: bool = False,
    ) -> dict[str, Any]:
        reqs = _require_requests()
        http_session = self._get_http_session()
        headers, secrets = self._build_headers_and_secrets(
            include_json_content_type=(json_body is not None)
        )
        url = f"{self.api_base}/{path.lstrip('/')}"
        eff_timeout = self.request_timeout_s if timeout_s is None else float(timeout_s)
        try:
            resp = http_session.request(
                method,
                url,
                headers=headers,
                params=params,
                json=json_body,
                timeout=eff_timeout,
            )
        except reqs.Timeout as exc:
            raise reqs.Timeout(
                redact_public_api_secrets(
                    f"public_api_timeout:{method} {path}:{exc}", extra_secrets=secrets
                )
            ) from None
        except reqs.ConnectionError as exc:
            raise reqs.ConnectionError(
                redact_public_api_secrets(
                    f"public_api_connection_error:{method} {path}:{type(exc).__name__}:{exc}",
                    extra_secrets=secrets,
                )
            ) from None
        except reqs.RequestException as exc:
            raise reqs.RequestException(
                redact_public_api_secrets(
                    f"public_api_transport_error:{method} {path}:{type(exc).__name__}:{exc}",
                    extra_secrets=secrets,
                )
            ) from None

        # F2: If access token was rejected with 401 and we have an in-memory refresh_token
        # on a non-POST request (never auto-retry POST!), refresh strictly in memory and retry once.
        if (
            resp.status_code == 401
            and method.upper() != "POST"
            and self._credential_session is not None
        ):
            try:
                headers, secrets = self._build_headers_and_secrets(
                    include_json_content_type=(json_body is not None),
                    force_refresh=True,
                )
                resp = http_session.request(
                    method,
                    url,
                    headers=headers,
                    params=params,
                    json=json_body,
                    timeout=eff_timeout,
                )
            except PublicApiAuthError:
                pass
            except reqs.RequestException as exc:
                raise reqs.RequestException(
                    redact_public_api_secrets(
                        f"public_api_transport_error:{method} {path}:{type(exc).__name__}:{exc}",
                        extra_secrets=secrets,
                    )
                ) from None

        if allow_404 and resp.status_code == 404:
            return {}

        if not resp.ok:
            raw_body = _strip_xssi(resp.text or "")
            err_code = None
            err_msg = ""
            err_reasons: list[str] = []
            parsed_err: Any | None = None
            parsed_err_obj: Mapping[str, Any] | None = None
            err_grpc_code: int | None = None
            is_json_body = False
            try:
                parsed_err = json.loads(raw_body)
                is_json_body = True
                if isinstance(parsed_err, dict):
                    err_obj = parsed_err.get("error")
                    if isinstance(err_obj, dict):
                        parsed_err_obj = err_obj
                        if isinstance(err_obj.get("code"), int) and int(err_obj["code"]) in (7, 16):
                            err_grpc_code = int(err_obj["code"])
                        err_code = (
                            str(err_obj.get("status") or err_obj.get("code") or "").strip() or None
                        )
                        err_msg = str(err_obj.get("message") or "").strip()
                        err_reasons = _extract_error_details_reasons(err_obj, extra_secrets=secrets)
            except Exception:
                pass
            # Card #1049 r3 Must-Fix 4 & 6:
            # - When body is NOT JSON (e.g. Google 502/503 HTML error page with `display:inline-block`),
            #   strip `<style>`, `<script>`, and HTML tags so ONLY visible plain text is inspected!
            # - When body IS JSON, pass `parsed_body` so `details[].metadata` `\uXXXX` escapes decode cleanly!
            visible_body = raw_body if is_json_body else _extract_visible_text_from_non_json_body(raw_body)
            full_raw_err = _collect_full_untruncated_error_text(
                visible_body,
                parsed_err_obj,
                parsed_body=(parsed_err if is_json_body else None),
            )
            raw_block_sig = detect_public_api_block_signal(
                full_raw_err,
                status_code=int(resp.status_code),
                grpc_code=err_grpc_code,
                http_method=method.upper(),
                error_reasons=err_reasons,
            )
            raw_has_no_runtimes = (
                raw_block_sig is None
                and detect_extra_non_no_runtimes_reason(err_reasons) is None
                and contains_no_runtimes_token(full_raw_err, reasons=err_reasons)
            )
            excerpt_source = err_msg or visible_body
            if (
                raw_block_sig is not None
                and isinstance(parsed_err_obj, Mapping)
                and parsed_err_obj.get("details")
                and detect_public_api_block_signal(
                    err_msg,
                    status_code=int(resp.status_code),
                    grpc_code=err_grpc_code,
                    http_method=method.upper(),
                )
                is None
            ):
                try:
                    details_txt = json.dumps(parsed_err_obj.get("details"), ensure_ascii=False)
                    excerpt_source = f"{err_msg} | {details_txt}" if err_msg else details_txt
                except Exception:
                    pass
            excerpt = _redact_and_excerpt(
                excerpt_source,
                max_chars=300,
                from_tail=False,
                extra_secrets=secrets,
            )
            reason_tag = f":reason={err_reasons[0]}" if err_reasons else ""
            http_exc = PublicApiHttpError(
                redact_public_api_secrets(
                    f"public_api_http_{resp.status_code}:{method} {path}:code={err_code}{reason_tag}:{excerpt}",
                    extra_secrets=secrets,
                ),
                status_code=int(resp.status_code),
                grpc_code=err_grpc_code,
                error_code=err_code,
                error_reason=err_reasons[0] if err_reasons else None,
                error_reasons=err_reasons,
                response_excerpt=excerpt,
                abuse_signal=raw_block_sig,
                is_no_runtimes=raw_has_no_runtimes,
                http_method=method.upper(),
            )
            sig = raw_block_sig or detect_boot_abuse_signal(http_exc)
            if sig is not None:
                http_exc.abuse_signal = sig
                http_exc.is_no_runtimes = False
                if self._on_abuse_block is not None:
                    self._on_abuse_block(sig, str(http_exc))
                raise http_exc
            if int(resp.status_code) == 429:
                cls_429 = classify_public_api_429(http_exc)
                if cls_429 == "rate_limit_stop":
                    stop_exc = PublicApiRateLimitStopError(
                        redact_public_api_secrets(
                            f"STOP:public_api_http_429_rate_limit_no_retry:{method} {path}:"
                            f"code={err_code}:{excerpt}:notify_claude_no_retry",
                            extra_secrets=secrets,
                        ),
                        status_code=429,
                        grpc_code=err_grpc_code,
                        error_code=err_code,
                        error_reason=err_reasons[0] if err_reasons else None,
                        error_reasons=err_reasons,
                        response_excerpt=excerpt,
                        http_method=method.upper(),
                    )
                    print(
                        f"[ColabAPI] STOP HTTP 429 without NO_RUNTIMES (notify Claude; 0 retries, no global_block): {stop_exc}",
                        file=sys.stderr,
                        flush=True,
                    )
                    raise stop_exc
                if cls_429 == "no_runtimes":
                    http_exc.is_no_runtimes = True
            raise http_exc

        body = _strip_xssi(resp.text or "").strip()
        if not body:
            return {}
        try:
            parsed = json.loads(body)
        except json.JSONDecodeError as exc:
            raise PublicApiError(
                redact_public_api_secrets(
                    f"public_api_invalid_json:{method} {path}:{exc.msg}",
                    extra_secrets=secrets,
                )
            ) from None
        if not isinstance(parsed, dict):
            raise PublicApiError(f"public_api_unexpected_json_type:{method} {path}")
        return parsed

    def get_runtime(
        self, runtime_name_or_id: str, *, allow_404: bool = False
    ) -> PublicApiRuntime | None:
        """`GET /v1beta/runtimes/{id}`.

        - When `allow_404=True`: returns `None` ONLY on explicit HTTP 404.
        - When `allow_404=False`: raises `PublicApiRuntimeGoneError` ONLY on explicit HTTP 404.
        - All other errors (HTTP 403/500/503, timeout, disconnect) raise.
        """
        target = str(runtime_name_or_id or "").strip()
        if not target:
            raise ValueError("get_runtime_target_empty")
        path = (
            f"/v1beta/{target.lstrip('/')}"
            if target.startswith("runtimes/")
            else f"/v1beta/runtimes/{target}"
        )
        try:
            raw = self._request_json("GET", path, allow_404=allow_404)
        except PublicApiHttpError as exc:
            if exc.status_code == 404:
                if allow_404:
                    return None
                raise PublicApiRuntimeGoneError(f"public_api_runtime_404:{target}") from None
            raise
        if not raw:
            return None
        return parse_runtime_dict(raw)

    def list_runtimes(self) -> list[dict[str, Any]]:
        """`GET /v1beta/runtimes` -> complete sanitized runtime list following `nextPageToken` (fail-closed on incomplete pagination)."""
        out: list[dict[str, Any]] = []
        page_token: str | None = None
        seen_tokens: set[str] = set()
        pages = 0
        while True:
            pages += 1
            if pages > _MAX_LIST_RUNTIMES_PAGES:
                raise PublicApiError(
                    f"public_api_list_runtimes_pagination_limit_exceeded:max_pages={_MAX_LIST_RUNTIMES_PAGES}"
                )
            req_params = {"pageToken": page_token} if page_token else None
            raw = self._request_json("GET", "/v1beta/runtimes", params=req_params)
            runtimes = raw.get("runtimes")
            if runtimes is not None and not isinstance(runtimes, list):
                raise PublicApiError("public_api_list_runtimes_invalid_runtimes_type")
            for item in (runtimes or ()):
                if not isinstance(item, Mapping):
                    continue
                rt = parse_runtime_dict(item)
                out.append(rt.to_public_dict())
            next_tok = str(raw.get("nextPageToken") or raw.get("next_page_token") or "").strip()
            if not next_tok:
                break
            if next_tok in seen_tokens:
                raise PublicApiError("public_api_list_runtimes_duplicate_page_token")
            seen_tokens.add(next_tok)
            page_token = next_tok
        return out

    def verify_project_header_zero_cu(self) -> list[dict[str, Any]]:
        """SPEC.md:566: 0-CU pre-boot `GET /v1beta/runtimes` verifying `x-goog-user-project` header."""
        return self.list_runtimes()

    def get_operation(
        self, operation_name: str, *, allow_404: bool = False
    ) -> dict[str, Any]:
        op_name = str(operation_name or "").strip()
        if not op_name:
            raise ValueError("get_operation_name_empty")
        return self._request_json(
            "GET", f"/v1beta/{op_name.lstrip('/')}", allow_404=allow_404
        )

    def delete_runtime(self, runtime_name_or_endpoint: str) -> None:
        """`DELETE /v1beta/runtimes/{id}` (idempotent: HTTP 404 treated as already deleted)."""
        target = str(runtime_name_or_endpoint or "").strip()
        if not target:
            raise ValueError("delete_runtime_target_empty")
        path = (
            f"/v1beta/{target.lstrip('/')}"
            if target.startswith("runtimes/")
            else f"/v1beta/runtimes/{target}"
        )
        self._request_json("DELETE", path, allow_404=True)

    def delete_runtime_verified(
        self,
        runtime_name_or_endpoint: str,
        *,
        max_attempts: int = DEFAULT_DELETE_VERIFY_MAX_ATTEMPTS,
        backoff_s: Sequence[float] = DEFAULT_DELETE_VERIFY_BACKOFF_S,
        check_list: bool = True,
    ) -> dict[str, Any]:
        """Retry `DELETE /v1beta/runtimes/{id}` until BOTH `GET` confirms 404 AND `list_runtimes` is absent."""
        target = str(runtime_name_or_endpoint or "").strip()
        if not target:
            raise ValueError("delete_runtime_target_empty")
        rt_id = target.removeprefix("runtimes/").strip()
        attempts = max(1, int(max_attempts))
        last_error: str | None = None
        abuse_signal: str | None = None
        secrets = self.get_secrets_best_effort()

        for idx in range(attempts):
            try:
                self.delete_runtime(rt_id)
            except Exception as exc:
                sig = detect_boot_abuse_signal(exc)
                if sig and not abuse_signal:
                    abuse_signal = sig
                last_error = str(
                    redact_public_api_secrets(
                        f"delete_error:{type(exc).__name__}:{exc}", extra_secrets=secrets
                    )
                )
            else:
                get_404 = False
                try:
                    still = self.get_runtime(rt_id, allow_404=False)
                    if still is not None:
                        last_error = f"runtime_still_exists_after_delete:{rt_id}"
                    else:
                        get_404 = True
                except PublicApiRuntimeGoneError:
                    get_404 = True
                except Exception as exc:
                    sig = detect_boot_abuse_signal(exc)
                    if sig and not abuse_signal:
                        abuse_signal = sig
                    last_error = str(
                        redact_public_api_secrets(
                            f"get_verify_error:{type(exc).__name__}:{exc}", extra_secrets=secrets
                        )
                    )

                if get_404:
                    if not check_list:
                        return {
                            "verified": True,
                            "runtime_id": rt_id,
                            "attempts": idx + 1,
                            "abuse_signal": abuse_signal,
                            "last_error": None,
                        }
                    try:
                        live = self.list_runtimes()
                        still_listed = any(
                            str(item.get("endpoint") or "").strip() == rt_id
                            or str(item.get("name") or "").strip() == f"runtimes/{rt_id}"
                            for item in live
                        )
                        if not still_listed:
                            return {
                                "verified": True,
                                "runtime_id": rt_id,
                                "attempts": idx + 1,
                                "abuse_signal": abuse_signal,
                                "last_error": None,
                            }
                        last_error = f"runtime_still_in_list_after_delete:{rt_id}"
                    except Exception as exc:
                        sig = detect_boot_abuse_signal(exc)
                        if sig and not abuse_signal:
                            abuse_signal = sig
                        last_error = str(
                            redact_public_api_secrets(
                                f"list_verify_error:{type(exc).__name__}:{exc}",
                                extra_secrets=secrets,
                            )
                        )

            if idx + 1 < attempts:
                delay = float(backoff_s[min(idx, len(backoff_s) - 1)]) if backoff_s else 0.0
                if delay > 0.0:
                    self._sleep_fn(delay)

        return {
            "verified": False,
            "runtime_id": rt_id,
            "attempts": attempts,
            "abuse_signal": abuse_signal,
            "last_error": last_error,
        }

    def reconcile_ambiguous_runtime_until_absent_or_deleted(
        self,
        runtime_id: str,
        *,
        absence_window_s: float = DEFAULT_AMBIGUOUS_ABSENCE_WINDOW_S,
        poll_interval_s: float = DEFAULT_AMBIGUOUS_POLL_INTERVAL_S,
        max_total_polls: int | None = None,
        max_consecutive_errors: int | None = None,
        sleep_fn: Callable[[float], None] | None = None,
        monotonic_fn: Callable[[], float] | None = None,
        should_stop_fn: Callable[[], bool] | None = None,
        on_abuse_fn: Callable[[str, str], None] | None = None,
    ) -> dict[str, Any]:
        """F4: Protect ambiguous boot against late-appearing VMs (used by BOTH parent AND watchdog).

        - Polls every `poll_interval_s` (default 15s).
        - Single 404 is NEVER enough: requires `absence_window_s` (default 600s = 10 continuous
          minutes) of BOTH `GET` 404 AND `list_runtimes` absent before returning `confirmed_absent`.
        - If runtime appears at any point (e.g. +30s or +5m after 503), immediately executes
          `delete_runtime_verified(..., check_list=True)` and returns `reason="stopped"`!
        - Any non-404 error (503, timeout, 403) resets the continuous-absence timer!
        """
        rt_id = str(runtime_id or "").strip().removeprefix("runtimes/").strip()
        if not rt_id:
            raise ValueError("reconcile_runtime_id_empty")
        eff_sleep = sleep_fn or self._sleep_fn
        eff_mono = monotonic_fn or self._monotonic_fn
        eff_window = max(0.0, float(absence_window_s))
        eff_interval = max(0.0, float(poll_interval_s))
        secrets = self.get_secrets_best_effort()

        consecutive_absent_start: float | None = None
        consecutive_absent_slept_s: float = 0.0
        consecutive_errors = 0
        polls = 0
        abuse_signal: str | None = None
        last_error: str | None = None

        while True:
            if should_stop_fn is not None and should_stop_fn():
                return {
                    "verified": False,
                    "aborted_external": True,
                    "runtime_id": rt_id,
                    "reason": None,
                    "found_then_deleted": False,
                    "polls": polls,
                    "abuse_signal": abuse_signal,
                    "last_error": last_error,
                }

            polls += 1
            found_vm = False
            poll_had_error = False

            try:
                rt = self.get_runtime(rt_id, allow_404=False)
                if rt is not None:
                    found_vm = True
            except PublicApiRuntimeGoneError:
                # GET returned explicit 404; MUST also check `list_runtimes()`!
                try:
                    live = self.list_runtimes()
                    still_listed = any(
                        str(item.get("endpoint") or "").strip() == rt_id
                        or str(item.get("name") or "").strip() == f"runtimes/{rt_id}"
                        for item in live
                    )
                    if still_listed:
                        found_vm = True
                except Exception as exc:
                    poll_had_error = True
                    sig = detect_boot_abuse_signal(exc)
                    err_s = str(
                        redact_public_api_secrets(
                            f"ambiguous_list_error:{type(exc).__name__}:{exc}",
                            extra_secrets=secrets,
                        )
                    )
                    last_error = err_s
                    if sig:
                        if not abuse_signal:
                            abuse_signal = sig
                        if on_abuse_fn is not None:
                            on_abuse_fn(sig, err_s)
            except Exception as exc:
                poll_had_error = True
                sig = detect_boot_abuse_signal(exc)
                err_s = str(
                    redact_public_api_secrets(
                        f"ambiguous_get_error:{type(exc).__name__}:{exc}",
                        extra_secrets=secrets,
                    )
                )
                last_error = err_s
                if sig:
                    if not abuse_signal:
                        abuse_signal = sig
                    if on_abuse_fn is not None:
                        on_abuse_fn(sig, err_s)

            if found_vm:
                consecutive_absent_start = None
                consecutive_absent_slept_s = 0.0
                consecutive_errors = 0
                del_res = self.delete_runtime_verified(
                    rt_id,
                    max_attempts=DEFAULT_DELETE_VERIFY_MAX_ATTEMPTS,
                    backoff_s=(0.0,) if eff_interval <= 0 else DEFAULT_DELETE_VERIFY_BACKOFF_S,
                    check_list=True,
                )
                if del_res.get("abuse_signal"):
                    sig_d = str(del_res["abuse_signal"])
                    if not abuse_signal:
                        abuse_signal = sig_d
                    if on_abuse_fn is not None:
                        on_abuse_fn(sig_d, str(del_res.get("last_error") or sig_d))
                if del_res.get("verified"):
                    return {
                        "verified": True,
                        "runtime_id": rt_id,
                        "reason": "stopped",
                        "found_then_deleted": True,
                        "polls": polls,
                        "abuse_signal": abuse_signal,
                        "last_error": None,
                    }
                last_error = str(del_res.get("last_error") or "delete_unverified_after_late_appear")
                consecutive_errors += 1
            elif poll_had_error:
                # Non-404 error breaks continuous absence confirmation! Attempt defensive DELETE
                # (never marking verified without GET 404 + list absent!).
                consecutive_absent_start = None
                consecutive_absent_slept_s = 0.0
                consecutive_errors += 1
                try:
                    self.delete_runtime(rt_id)
                except Exception as del_exc:
                    sig_e = detect_boot_abuse_signal(del_exc)
                    if sig_e:
                        if not abuse_signal:
                            abuse_signal = sig_e
                        if on_abuse_fn is not None:
                            on_abuse_fn(sig_e, str(del_exc))
            else:
                consecutive_errors = 0
                now_m = float(eff_mono())
                if consecutive_absent_start is None:
                    consecutive_absent_start = now_m
                    consecutive_absent_slept_s = 0.0
                absent_elapsed = max(max(0.0, now_m - consecutive_absent_start), consecutive_absent_slept_s)
                if absent_elapsed >= eff_window - 1e-6:
                    return {
                        "verified": True,
                        "runtime_id": rt_id,
                        "reason": "confirmed_absent",
                        "found_then_deleted": False,
                        "absent_elapsed_s": round(absent_elapsed, 3),
                        "polls": polls,
                        "abuse_signal": abuse_signal,
                        "last_error": None,
                    }

            if max_consecutive_errors is not None and consecutive_errors >= max(1, int(max_consecutive_errors)):
                return {
                    "verified": False,
                    "runtime_id": rt_id,
                    "reason": None,
                    "found_then_deleted": False,
                    "polls": polls,
                    "abuse_signal": abuse_signal,
                    "last_error": last_error or "ambiguous_reconcile_consecutive_errors",
                }

            if max_total_polls is not None and polls >= max(1, int(max_total_polls)):
                return {
                    "verified": False,
                    "runtime_id": rt_id,
                    "reason": None,
                    "found_then_deleted": False,
                    "polls": polls,
                    "abuse_signal": abuse_signal,
                    "last_error": last_error or "ambiguous_absence_unconfirmed",
                }

            if eff_interval > 0.0:
                eff_sleep(eff_interval)
                if consecutive_absent_start is not None:
                    consecutive_absent_slept_s += eff_interval

    def _verify_or_reject_assigned_runtime(
        self,
        rt: PublicApiRuntime,
        *,
        expected_variant: str,
        expected_accelerator: str,
        expected_shape: str,
        reconcile_get_interval_s: float = DEFAULT_RECONCILE_GET_INTERVAL_S,
    ) -> PublicApiRuntime:
        """F5: Verify assigned runtime matches requested spec; if mismatch/missing, delete & raise."""
        try:
            verify_runtime_matches_spec(
                rt,
                expected_variant=expected_variant,
                expected_accelerator=expected_accelerator,
                expected_shape=expected_shape,
            )
            return rt
        except PublicApiSpecMismatchError as mismatch_exc:
            del_verified = False
            try:
                del_res = self.delete_runtime_verified(
                    rt.endpoint,
                    max_attempts=DEFAULT_DELETE_VERIFY_MAX_ATTEMPTS,
                    backoff_s=(0.0,) if reconcile_get_interval_s <= 0 else DEFAULT_DELETE_VERIFY_BACKOFF_S,
                    check_list=True,
                )
                del_verified = bool(del_res.get("verified"))
            except Exception:
                del_verified = False
            err = PublicApiSpecMismatchError(
                f"{mismatch_exc}:deleted_verified={del_verified}"
            )
            setattr(err, "deleted_verified", del_verified)
            setattr(err, "runtime_id", rt.endpoint)
            raise err from None

    def _reconcile_same_runtime_after_ambiguous_post(
        self,
        runtime_id: str,
        *,
        reconcile_get_delay_s: float = 0.0,
        reconcile_get_attempts: int = DEFAULT_RECONCILE_GET_ATTEMPTS,
        reconcile_get_interval_s: float = DEFAULT_RECONCILE_GET_INTERVAL_S,
        teardown_on_unresolved: bool = False,
    ) -> tuple[PublicApiRuntime | None, str | None]:
        """Poll `GET /v1beta/runtimes/{runtime_id}` on ambiguous POST to attach if already created."""
        attempts = max(1, int(reconcile_get_attempts))
        abuse_signal: str | None = None

        if reconcile_get_delay_s > 0:
            self._sleep_fn(float(reconcile_get_delay_s))

        for idx in range(attempts):
            try:
                existing = self.get_runtime(runtime_id, allow_404=True)
                if existing is not None:
                    return existing, abuse_signal
            except PublicApiHttpError as exc:
                # Post-POST GET errors (401/403/429/5xx) MUST keep `post_rejected=False` and
                # propagate to caller when `teardown_on_unresolved=False` (PR #915 CR r2 F1).
                exc.post_rejected = False
                if not teardown_on_unresolved:
                    raise
                sig = detect_boot_abuse_signal(exc)
                if sig and not abuse_signal:
                    abuse_signal = sig
                break
            except Exception as exc:
                sig = detect_boot_abuse_signal(exc)
                if sig and not abuse_signal:
                    abuse_signal = sig
                break
            if idx + 1 < attempts and reconcile_get_interval_s > 0:
                self._sleep_fn(float(reconcile_get_interval_s))

        if teardown_on_unresolved:
            try:
                del_res = self.delete_runtime_verified(
                    runtime_id,
                    max_attempts=3,
                    backoff_s=(0.0, 0.0, 0.0) if reconcile_get_interval_s <= 0 else (1.0, 2.0, 4.0),
                    check_list=False,
                )
                if del_res.get("abuse_signal") and not abuse_signal:
                    abuse_signal = str(del_res["abuse_signal"])
            except Exception as exc:
                sig = detect_boot_abuse_signal(exc)
                if sig and not abuse_signal:
                    abuse_signal = sig

        return None, abuse_signal

    def create_runtime(
        self,
        *,
        request_id: str,
        runtime_id: str,
        accelerator: str = PUBLIC_API_ACCELERATOR_L4,
        variant: str = PUBLIC_API_VARIANT_L4,
        shape: str = PUBLIC_API_SHAPE_STANDARD,
        allowed_specs: Collection[tuple[str, str, str]] | None = None,
        allow_non_l4_spec: bool = False,
        lro_poll_interval_s: float = DEFAULT_LRO_POLL_INTERVAL_S,
        lro_timeout_s: float = DEFAULT_LRO_TIMEOUT_S,
        reconcile_get_delay_s: float = 0.0,
        reconcile_get_attempts: int = DEFAULT_RECONCILE_GET_ATTEMPTS,
        reconcile_get_interval_s: float = DEFAULT_RECONCILE_GET_INTERVAL_S,
        teardown_on_ambiguous_fail: bool = False,
    ) -> tuple[PublicApiRuntime, bool]:
        """`POST /v1beta/runtimes?runtimeId=<id>&requestId=<uuid>` with ZERO automatic POST retries.

        Returns `(runtime, recovered_via_get)`:
        - Validates requested `(variant, accelerator, shape)` strictly against `allowed_specs`
          (defaults to fixed L4 standard unless `allowed_specs` or `allow_non_l4_spec=True`).
        - Sends `POST` AT MOST ONCE (`max_retries=0`).
        - F5: Verifies assigned `(variant, accelerator, shape)` matches requested spec on BOTH
          direct success AND `GET`-recovered paths; mismatches/missing fields immediately delete
          the VM and raise `PublicApiSpecMismatchError`.
        """
        norm_variant = str(variant).strip().upper()
        norm_accel = str(accelerator).strip().upper()
        norm_shape = str(shape).strip().upper()
        if allowed_specs is not None:
            eff_allowed = frozenset(
                (str(v).strip().upper(), str(a).strip().upper(), str(s).strip().upper())
                for v, a, s in allowed_specs
            )
            if (norm_variant, norm_accel, norm_shape) not in eff_allowed:
                raise ValueError(
                    f"disallowed_public_api_spec:variant={variant!r}:accelerator={accelerator!r}:"
                    f"shape={shape!r}:allowed={sorted(eff_allowed)}"
                )
        elif not allow_non_l4_spec:
            if (norm_variant, norm_accel, norm_shape) not in DEFAULT_L4_ONLY_PUBLIC_API_SPECS:
                raise ValueError(
                    f"disallowed_public_api_spec:variant={variant!r}:accelerator={accelerator!r}:"
                    f"shape={shape!r}:allowed={sorted(DEFAULT_L4_ONLY_PUBLIC_API_SPECS)}"
                )

        fixed_req_id = str(request_id or "").strip()
        if not fixed_req_id:
            raise ValueError("request_id_must_be_non_empty")
        fixed_rt_id = validate_runtime_id(runtime_id)

        params = {
            "requestId": fixed_req_id,
            "runtimeId": fixed_rt_id,
        }
        payload = {
            "runtimeSpec": {
                "variant": norm_variant,
                "accelerator": norm_accel,
                "shape": norm_shape,
            }
        }

        def _verify_rt(rt_obj: PublicApiRuntime) -> PublicApiRuntime:
            return self._verify_or_reject_assigned_runtime(
                rt_obj,
                expected_variant=norm_variant,
                expected_accelerator=norm_accel,
                expected_shape=norm_shape,
                reconcile_get_interval_s=reconcile_get_interval_s,
            )

        data: dict[str, Any] | None = None
        net_excs = _requests_network_exceptions()
        try:
            data = self._request_json(
                "POST",
                "/v1beta/runtimes",
                params=params,
                json_body=payload,
            )
        except net_excs:
            existing, _sig = self._reconcile_same_runtime_after_ambiguous_post(
                fixed_rt_id,
                reconcile_get_delay_s=reconcile_get_delay_s,
                reconcile_get_attempts=reconcile_get_attempts,
                reconcile_get_interval_s=reconcile_get_interval_s,
                teardown_on_unresolved=teardown_on_ambiguous_fail,
            )
            if existing is not None:
                return _verify_rt(existing), True
            raise
        except PublicApiHttpError as exc:
            is_already_exists = (
                exc.status_code == 409
                or exc.grpc_code == 6
                or str(exc.error_code or "").upper() == "ALREADY_EXISTS"
            )
            is_request_timeout = exc.status_code == 408
            is_ambiguous_server = exc.status_code is not None and exc.status_code >= 500
            if is_already_exists or is_request_timeout or is_ambiguous_server:
                existing, _sig = self._reconcile_same_runtime_after_ambiguous_post(
                    fixed_rt_id,
                    reconcile_get_delay_s=reconcile_get_delay_s,
                    reconcile_get_attempts=reconcile_get_attempts,
                    reconcile_get_interval_s=reconcile_get_interval_s,
                    teardown_on_unresolved=teardown_on_ambiguous_fail,
                )
                if existing is not None:
                    return _verify_rt(existing), True
                raise
            # ONLY direct HTTP 4xx from POST itself (excluding 408 and 409) sets `post_rejected = True`.
            if (
                exc.status_code is not None
                and (400 <= exc.status_code < 500)
                and exc.status_code not in (408, 409)
            ):
                exc.post_rejected = True
            raise

        assert data is not None

        # Handle Google AIP LRO Operation response if returned instead of direct Runtime.
        if "connectionInfo" not in data and "connection_info" not in data and (
            "done" in data or str(data.get("name") or "").startswith("operations/")
        ):
            op = data
            op_name = str(op.get("name") or "").strip()
            start_mono = self._monotonic_fn()
            slept_total = 0.0
            while not bool(op.get("done")):
                op_name = str(op.get("name") or op_name or "").strip()
                if not op_name:
                    raise PublicApiError("public_api_lro_missing_name")
                elapsed = max(self._monotonic_fn() - start_mono, slept_total)
                if elapsed >= float(lro_timeout_s) - 1e-6:
                    existing, _sig = self._reconcile_same_runtime_after_ambiguous_post(
                        fixed_rt_id,
                        reconcile_get_delay_s=reconcile_get_delay_s,
                        reconcile_get_attempts=reconcile_get_attempts,
                        reconcile_get_interval_s=reconcile_get_interval_s,
                        teardown_on_unresolved=teardown_on_ambiguous_fail,
                    )
                    if existing is not None:
                        return _verify_rt(existing), True
                    raise PublicApiHttpError(
                        f"public_api_lro_timeout:operation={op_name}",
                        status_code=504,
                        error_code="DEADLINE_EXCEEDED",
                        operation_name=op_name,
                    )
                if lro_poll_interval_s > 0:
                    step_sleep = min(
                        float(lro_poll_interval_s),
                        max(0.0, float(lro_timeout_s) - elapsed),
                    )
                    if step_sleep > 1e-6:
                        self._sleep_fn(step_sleep)
                        slept_total += step_sleep
                try:
                    op = self.get_operation(op_name)
                except net_excs:
                    existing, _sig = self._reconcile_same_runtime_after_ambiguous_post(
                        fixed_rt_id,
                        reconcile_get_delay_s=reconcile_get_delay_s,
                        reconcile_get_attempts=reconcile_get_attempts,
                        reconcile_get_interval_s=reconcile_get_interval_s,
                        teardown_on_unresolved=teardown_on_ambiguous_fail,
                    )
                    if existing is not None:
                        return _verify_rt(existing), True
                    raise

            if op.get("error"):
                secrets = self.get_secrets_best_effort()
                err = op["error"] if isinstance(op["error"], Mapping) else {}
                grpc_code = int(err["code"]) if isinstance(err.get("code"), int) else None
                err_status = str(err.get("status") or "").strip() or None
                reasons = _extract_error_details_reasons(err, extra_secrets=secrets)
                if (
                    grpc_code == 6
                    or (err_status or "").upper() == "ALREADY_EXISTS"
                    or any(r.upper() == "ALREADY_EXISTS" for r in reasons)
                ):
                    existing, _sig = self._reconcile_same_runtime_after_ambiguous_post(
                        fixed_rt_id,
                        reconcile_get_delay_s=reconcile_get_delay_s,
                        reconcile_get_attempts=reconcile_get_attempts,
                        reconcile_get_interval_s=reconcile_get_interval_s,
                        teardown_on_unresolved=teardown_on_ambiguous_fail,
                    )
                    if existing is not None:
                        return _verify_rt(existing), True
                # Card #1049 r2: Inspect FULL UNTRUNCATED LRO error object (including details[].message,
                # grpc_code=7 PERMISSION_DENIED, and text past char 300) BEFORE truncation or redaction!
                full_lro_raw = _collect_full_untruncated_error_text(
                    json.dumps(dict(err), ensure_ascii=False), err
                )
                lro_block_sig = detect_public_api_block_signal(
                    full_lro_raw,
                    status_code=None,
                    grpc_code=grpc_code,
                    error_reasons=reasons,
                )
                lro_has_no_runtimes = (
                    lro_block_sig is None
                    and detect_extra_non_no_runtimes_reason(reasons) is None
                    and contains_no_runtimes_token(full_lro_raw, reasons=reasons)
                )
                lro_msg = str(err.get("message") or "")
                lro_excerpt_src = lro_msg
                if (
                    lro_block_sig is not None
                    and err.get("details")
                    and detect_public_api_block_signal(lro_msg) is None
                ):
                    try:
                        lro_det = json.dumps(err.get("details"), ensure_ascii=False)
                        lro_excerpt_src = f"{lro_msg} | {lro_det}" if lro_msg else lro_det
                    except Exception:
                        pass
                excerpt = _redact_and_excerpt(
                    lro_excerpt_src,
                    max_chars=300,
                    from_tail=False,
                    extra_secrets=secrets,
                )
                reason_str = reasons[0] if reasons else None
                lro_exc = PublicApiHttpError(
                    redact_public_api_secrets(
                        f"public_api_lro_error:grpc_code={grpc_code}:status={err_status}:"
                        f"reason={reason_str}:msg={excerpt}",
                        extra_secrets=secrets,
                    ),
                    status_code=None,
                    grpc_code=grpc_code,
                    error_code=err_status or (str(grpc_code) if grpc_code is not None else None),
                    error_reason=reason_str,
                    error_reasons=reasons,
                    response_excerpt=excerpt,
                    operation_name=op_name or None,
                    abuse_signal=lro_block_sig,
                    is_no_runtimes=lro_has_no_runtimes,
                )
                sig = lro_block_sig or detect_boot_abuse_signal(lro_exc)
                if sig is not None:
                    lro_exc.abuse_signal = sig
                    lro_exc.is_no_runtimes = False
                    if self._on_abuse_block is not None:
                        self._on_abuse_block(sig, str(lro_exc))
                raise lro_exc

            resp_obj = op.get("response")
            if not isinstance(resp_obj, Mapping):
                existing, _sig = self._reconcile_same_runtime_after_ambiguous_post(
                    fixed_rt_id,
                    reconcile_get_delay_s=reconcile_get_delay_s,
                    reconcile_get_attempts=reconcile_get_attempts,
                    reconcile_get_interval_s=reconcile_get_interval_s,
                    teardown_on_unresolved=teardown_on_ambiguous_fail,
                )
                if existing is not None:
                    return _verify_rt(existing), True
                raise PublicApiError("public_api_lro_missing_response")
            data = dict(resp_obj)

        parsed_rt = parse_runtime_dict(data)
        return _verify_rt(parsed_rt), False


# ---------------------------------------------------------------------------
# Bridge to `google-colab-cli 0.8.1` `sessions.json`
# ---------------------------------------------------------------------------


def _map_public_variant_to_cli(variant: str) -> str:
    up = str(variant or "").strip().upper()
    if up in ("VARIANT_GPU", "GPU"):
        return "GPU"
    if up in ("VARIANT_TPU", "TPU"):
        return "TPU"
    return "DEFAULT"


def _map_public_shape_to_cli(shape: str) -> str:
    up = str(shape or "").strip().upper()
    if up in ("SHAPE_HIGHMEM", "HIGH_RAM", "HIGHMEM"):
        return "HIGH_RAM"
    return "STANDARD"


def register_api_runtime_in_cli_store(
    runtime: PublicApiRuntime,
    *,
    session_name: str,
    sessions_store_path: Path = DEFAULT_COLAB_SESSIONS_PATH,
    preserve_kernel_state: bool = True,
) -> Path:
    """Register or refresh a Public-API runtime in `google-colab-cli 0.8.1`'s `sessions.json` (0600)."""
    store_path = Path(sessions_store_path)
    store_path.parent.mkdir(parents=True, exist_ok=True)
    token_expires_at = runtime.expire_time or (
        datetime.now(timezone.utc) + timedelta(hours=1)
    ).isoformat()

    with _sessions_store_lock(store_path, write=True):
        existing: dict[str, Any] = {}
        if store_path.exists():
            raw = store_path.read_text(encoding="utf-8")
            if raw.strip():
                try:
                    parsed = json.loads(raw)
                except json.JSONDecodeError as exc:
                    raise PublicApiError(
                        f"colab_sessions_store_corrupt_json:{store_path}:{exc.msg}"
                    ) from None
                if not isinstance(parsed, dict):
                    raise PublicApiError(
                        f"colab_sessions_store_corrupt_non_dict:{store_path}"
                    )
                existing = parsed

        prev = existing.get(session_name) if isinstance(existing.get(session_name), Mapping) else None
        same_endpoint = bool(
            preserve_kernel_state
            and prev is not None
            and str(prev.get("endpoint") or "").strip() == runtime.endpoint
        )
        entry = {
            "name": session_name,
            "token": runtime.proxy_token,
            "url": runtime.proxy_url,
            "endpoint": runtime.endpoint,
            "token_expires_at": token_expires_at,
            "variant": _map_public_variant_to_cli(runtime.variant),
            "accelerator": runtime.accelerator,
            "machine_shape": _map_public_shape_to_cli(runtime.shape),
            "kernel_id": prev.get("kernel_id") if same_endpoint and prev else None,
            "session_id": prev.get("session_id") if same_endpoint and prev else None,
            "last_execution": prev.get("last_execution") if same_endpoint and prev else None,
            "running": prev.get("running") if same_endpoint and prev else None,
        }
        existing[session_name] = entry
        fd = os.open(str(store_path), os.O_CREAT | os.O_WRONLY | os.O_TRUNC, _OWNER_ONLY_MODE)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(json.dumps(existing, indent=2))
                fh.flush()
                os.fsync(fh.fileno())
        finally:
            try:
                os.chmod(store_path, _OWNER_ONLY_MODE)
            except OSError:
                pass
    return store_path


def is_session_registered_in_cli_store(
    session_name: str,
    *,
    expected_endpoint: str | None = None,
    sessions_store_path: Path = DEFAULT_COLAB_SESSIONS_PATH,
) -> bool:
    """Return True iff `session_name` is present in `sessions.json` (and matches `expected_endpoint`)."""
    store_path = Path(sessions_store_path)
    if not store_path.exists():
        return False
    with _sessions_store_lock(store_path, write=False):
        try:
            raw = store_path.read_text(encoding="utf-8")
            if not raw.strip():
                return False
            parsed = json.loads(raw)
        except Exception:
            return False
    if not isinstance(parsed, Mapping):
        return False
    cur = parsed.get(session_name)
    if not isinstance(cur, Mapping):
        return False
    if expected_endpoint and str(cur.get("endpoint") or "").strip() != str(expected_endpoint).strip():
        return False
    return bool(str(cur.get("token") or "").strip() and str(cur.get("url") or "").strip())


def unregister_cli_store_session(
    session_name: str,
    *,
    expected_endpoint: str | None = None,
    sessions_store_path: Path = DEFAULT_COLAB_SESSIONS_PATH,
) -> bool:
    """Remove ONLY our own session entry from `sessions.json` (never mutates unrelated keys)."""
    store_path = Path(sessions_store_path)
    if not store_path.exists():
        return False
    with _sessions_store_lock(store_path, write=True):
        raw = store_path.read_text(encoding="utf-8")
        if not raw.strip():
            return False
        try:
            existing = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise PublicApiError(
                f"colab_sessions_store_corrupt_json:{store_path}:{exc.msg}"
            ) from None
        if not isinstance(existing, dict):
            raise PublicApiError(
                f"colab_sessions_store_corrupt_non_dict:{store_path}"
            )
        if session_name not in existing:
            return False
        cur = existing.get(session_name)
        if (
            expected_endpoint
            and isinstance(cur, Mapping)
            and cur.get("endpoint")
            and str(cur.get("endpoint")) != expected_endpoint
        ):
            return False
        del existing[session_name]
        fd = os.open(str(store_path), os.O_CREAT | os.O_WRONLY | os.O_TRUNC, _OWNER_ONLY_MODE)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(json.dumps(existing, indent=2))
                fh.flush()
                os.fsync(fh.fileno())
        finally:
            try:
                os.chmod(store_path, _OWNER_ONLY_MODE)
            except OSError:
                pass
        return True
