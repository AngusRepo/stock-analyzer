"""Official Google Colab Public API boot, token refresh, redaction, and `sessions.json` bridge (Card #702).

Ported from approved Card #942 probe (`colab-mining/repo/research/colab_public_api/probe_942.py`,
commit `eb25350`) and hardened for StockVision R33 runner (`SPEC.md` §3.1-§3.10):
- Fixed L4 standard spec (`VARIANT_GPU`, `L4`, `SHAPE_STANDARD`).
- Runner-generated `runtimeId` persisted BEFORE `POST /v1beta/runtimes`.
- Ambiguous boot response (timeout, disconnect, 5xx, LRO timeout, 409) checks
  `GET /v1beta/runtimes/{runtimeId}` FIRST and attaches to the same VM instead of opening a second.
- Local registration in `google-colab-cli 0.8.1`'s `sessions.json` (`0o600`, `filelock.ReadWriteLock`),
  preserving unrelated entries and preserving `kernel_id`/`session_id` across proactive token refreshes.
- Strict secret redaction (SPEC §3.10): NEVER prints or persists OAuth/proxy tokens, GCP project IDs
  or numbers, account emails, or runtime proxy connection URLs. GCP project ID is read strictly from
  environment variables (`COLAB_PUBLIC_API_QUOTA_PROJECT`, fallback `GOOGLE_CLOUD_QUOTA_PROJECT`).
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence
import uuid

try:
    import filelock as _filelock
except ModuleNotFoundError:  # pragma: no cover - bare Homebrew Python without filelock (CR r1 F5)
    _filelock = None  # type: ignore[assignment]

try:
    import requests as _requests
except ModuleNotFoundError:  # pragma: no cover - bare Homebrew Python without requests (CR r1 F5)
    _requests = None  # type: ignore[assignment]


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
PUBLIC_API_SHAPE_STANDARD = "SHAPE_STANDARD"

# SPEC §3.1, §3.5, §3.6, §3.8, §3.9 defaults & hard caps
DEFAULT_PUBLIC_API_MAX_RUNTIME_S = 3 * 3600  # 10,800 s (3 hours hard max)
HARD_PUBLIC_API_MAX_RUNTIME_S = 3 * 3600
DEFAULT_PUBLIC_API_SESSION_CU_CAP = 15.0  # 15 CU single-run hard cap
HARD_PUBLIC_API_SESSION_CU_CAP = 15.0
DEFAULT_PUBLIC_API_TOKEN_REFRESH_MARGIN_S = 10 * 60  # refresh 10 min before expiry
DEFAULT_PUBLIC_API_WARMUP_MAX_ATTEMPTS = 3
DEFAULT_PUBLIC_API_WARMUP_TIMEOUT_S = 90.0
DEFAULT_PUBLIC_API_WARMUP_RETRY_DELAY_S = 20.0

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

# Aligned with `colab_cli/auth.py:60-66` and `colab_cli/state.py:62,147`.
KEYRING_SERVICE_NAME = "google-colab-cli"
KEYRING_USERNAME = "oauth_token"
LEGACY_TOKEN_PATH = Path.home() / ".config" / "colab-cli" / "token.json"
DEFAULT_COLAB_SESSIONS_PATH = Path.home() / ".config" / "colab-cli" / "sessions.json"
_OWNER_ONLY_MODE = 0o600
_XSSI_PREFIX = ")]}'\n"
_RUNTIME_ID_RE = re.compile(r"^[a-z][a-z0-9-]{0,62}$")

DEFAULT_LRO_POLL_INTERVAL_S = 2.0
DEFAULT_LRO_TIMEOUT_S = 120.0

TokenProvider = Callable[[], str]


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class PublicApiError(RuntimeError):
    """Base error for official Colab Public API integration."""


class PublicApiAuthError(PublicApiError):
    """Raised fail-closed when OAuth token or GCP quota project ID env var is unavailable."""


class PublicApiRuntimeGoneError(PublicApiError):
    """Raised ONLY when `GET /v1beta/runtimes/{id}` explicitly returns HTTP 404 (SPEC §3.4)."""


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


# ---------------------------------------------------------------------------
# Strict Secret Redaction (SPEC §3.10: token, GCP project, account, proxy URL)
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
    # Colab runtime proxy URLs (`*.colab.dev`, `*.googleusercontent.com`, etc.) — MUST run BEFORE
    # generic `token=` redaction so neither proxy host nor query token ever leaks (SPEC §3.10 / test_f1b)!
    (
        re.compile(r"https?://[^\s'\"<>)\]}]*\.colab\.dev[^\s'\"<>)\]}]*", re.IGNORECASE),
        "<REDACTED_COLAB_URL>",
    ),
    (
        re.compile(
            r"https?://[^\s'\"<>)\]}]*(?:googleusercontent\.com|colab\.research\.google\.com/tun|"
            r"runtime[-.]?proxy|proxy\.colab)[^\s'\"<>)\]}]*",
            re.IGNORECASE,
        ),
        "<REDACTED_PROXY_URL>",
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
    # Account / email addresses (SPEC §3.10: never print or persist accounts)
    (
        re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"),
        "<REDACTED_ACCOUNT>",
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
    """Recursively scrub tokens, GCP projects, account emails, and runtime proxy URLs (SPEC §3.10)."""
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
# In-Memory OAuth Token & Quota Project Loaders (SPEC §3.1 & §3.10)
# ---------------------------------------------------------------------------


def _resolve_gcloud_project_in_memory(
    *,
    env: Mapping[str, str] | None = None,
    gcloud_candidates: Sequence[str] = DEFAULT_GCLOUD_BIN_CANDIDATES,
    cloudsdk_python: str = DEFAULT_CLOUDSDK_PYTHON,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> str | None:
    """Resolve GCP project ID strictly in memory via absolute-path `gcloud config get-value project` (F3).

    Used as runtime fallback when neither `COLAB_PUBLIC_API_QUOTA_PROJECT` nor
    `GOOGLE_CLOUD_PROJECT` is set (e.g. inside macOS LaunchAgent where `~/.zshrc` is not sourced).
    NEVER writes the project ID to disk, plist, or logs.
    """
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
    """Read GCP quota project ID from env vars, falling back to in-memory `gcloud` config (F3)."""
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


def _read_raw_colab_cli_token_json(
    *,
    legacy_token_path: Path = LEGACY_TOKEN_PATH,
    keyring_getter: Callable[[str, str], str | None] | None = None,
) -> str | None:
    """Read google-colab-cli OAuth token JSON into memory ONLY (keyring -> macOS security -> legacy)."""
    if keyring_getter is not None:
        raw = keyring_getter(KEYRING_SERVICE_NAME, KEYRING_USERNAME)
        if raw:
            return str(raw)
    else:
        try:
            import keyring  # type: ignore[import-not-found]

            raw = keyring.get_password(KEYRING_SERVICE_NAME, KEYRING_USERNAME)
            if raw:
                return str(raw)
        except Exception:
            pass

        if sys.platform == "darwin":
            try:
                proc = subprocess.run(
                    [
                        "security",
                        "find-generic-password",
                        "-s",
                        KEYRING_SERVICE_NAME,
                        "-a",
                        KEYRING_USERNAME,
                        "-w",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=15.0,
                    check=False,
                )
                if proc.returncode == 0 and (proc.stdout or "").strip():
                    return proc.stdout.strip()
            except Exception:
                pass

    if legacy_token_path.is_file():
        try:
            content = legacy_token_path.read_text(encoding="utf-8").strip()
            if content:
                return content
        except Exception:
            pass
    return None


def load_colab_cli_oauth_token(
    *,
    legacy_token_path: Path = LEGACY_TOKEN_PATH,
    keyring_getter: Callable[[str, str], str | None] | None = None,
    refresh_transport: Any | None = None,
) -> str:
    """Load & (if expired) refresh google-colab-cli's OAuth access token strictly in memory.

    NEVER prints, logs, or writes the token to disk/keyring.
    """
    raw_json = _read_raw_colab_cli_token_json(
        legacy_token_path=legacy_token_path,
        keyring_getter=keyring_getter,
    )
    if not raw_json:
        raise PublicApiAuthError(
            "colab_cli_oauth_token_not_found:login via google-colab-cli first"
        )
    try:
        info = json.loads(raw_json)
    except json.JSONDecodeError as exc:
        raise PublicApiAuthError(f"colab_cli_oauth_token_invalid_json:{exc.msg}") from None
    if not isinstance(info, dict):
        raise PublicApiAuthError("colab_cli_oauth_token_invalid_format")

    try:
        from google.auth.transport.requests import Request as GoogleAuthRequest
        from google.oauth2.credentials import Credentials

        creds = Credentials.from_authorized_user_info(info)
        if not creds.valid:
            if creds.expired and creds.refresh_token:
                req = refresh_transport if refresh_transport is not None else GoogleAuthRequest()
                creds.refresh(req)
            elif not creds.token:
                raise PublicApiAuthError("colab_cli_oauth_token_expired_without_refresh_token")
        token = str(creds.token or "").strip()
    except PublicApiAuthError:
        raise
    except Exception as exc:
        raise PublicApiAuthError(
            f"colab_cli_oauth_token_load_failed:{type(exc).__name__}"
        ) from None

    if not token:
        raise PublicApiAuthError("colab_cli_oauth_token_empty")
    return token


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
    """In-memory representation of a runtime returned by `POST/GET /v1beta/runtimes`.

    `proxy_token` and `proxy_url` are held strictly in memory for registering into
    `google-colab-cli`'s `sessions.json` and are excluded from `__repr__` and `to_public_dict()`.
    """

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


def parse_runtime_dict(data: Mapping[str, Any]) -> PublicApiRuntime:
    """Parse a `Runtime` JSON object matching `colab_cli/client.py:161-179`."""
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
    variant = str(spec.get("variant") or PUBLIC_API_VARIANT_L4).strip()
    accelerator = str(spec.get("accelerator") or PUBLIC_API_ACCELERATOR_L4).strip()
    shape = str(spec.get("shape") or PUBLIC_API_SHAPE_STANDARD).strip()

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


class ColabPublicApiClient:
    """HTTP client for `colaboratory.googleapis.com/v1beta` with strict secret redaction."""

    def __init__(
        self,
        *,
        api_base: str = DEFAULT_PUBLIC_API_BASE,
        token_provider: TokenProvider | None = None,
        quota_project_provider: Callable[[], str] | None = None,
        request_timeout_s: float = 45.0,
        session: Any | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self.api_base = api_base.rstrip("/")
        self._token_provider = token_provider or load_colab_cli_oauth_token
        self._quota_project_provider = quota_project_provider or load_quota_project_id
        self.request_timeout_s = float(request_timeout_s)
        self._session = session if session is not None else _require_requests().Session()
        self._sleep_fn = sleep_fn
        self._monotonic_fn = monotonic_fn

    def get_secrets_best_effort(self) -> tuple[str, ...]:
        found: list[str] = []
        for fn in (self._token_provider, self._quota_project_provider):
            try:
                val = str(fn() or "").strip()
                if val:
                    found.append(val)
            except Exception:
                pass
        return tuple(found)

    def _build_headers_and_secrets(
        self, *, include_json_content_type: bool = False
    ) -> tuple[dict[str, str], tuple[str, ...]]:
        token = str(self._token_provider() or "").strip()
        if not token:
            raise PublicApiAuthError("oauth_token_empty")
        quota_project = str(self._quota_project_provider() or "").strip()
        if not quota_project:
            raise PublicApiAuthError("quota_project_empty")
        headers = {
            "Authorization": f"Bearer {token}",
            "x-goog-user-project": quota_project,
            "Accept": "application/json",
        }
        if include_json_content_type:
            headers["Content-Type"] = "application/json"
        return headers, (token, quota_project)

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
        headers, secrets = self._build_headers_and_secrets(
            include_json_content_type=(json_body is not None)
        )
        url = f"{self.api_base}/{path.lstrip('/')}"
        eff_timeout = self.request_timeout_s if timeout_s is None else float(timeout_s)
        try:
            resp = self._session.request(
                method,
                url,
                headers=headers,
                params=params,
                json=json_body,
                timeout=eff_timeout,
            )
        except Exception as exc:
            if _requests is not None and isinstance(exc, _requests.Timeout):
                raise _requests.Timeout(
                    redact_public_api_secrets(
                        f"public_api_timeout:{method} {path}:{exc}", extra_secrets=secrets
                    )
                ) from None
            if _requests is not None and isinstance(exc, _requests.ConnectionError):
                raise _requests.ConnectionError(
                    redact_public_api_secrets(
                        f"public_api_connection_error:{method} {path}:{type(exc).__name__}:{exc}",
                        extra_secrets=secrets,
                    )
                ) from None
            if _requests is not None and isinstance(exc, _requests.RequestException):
                raise _requests.RequestException(
                    redact_public_api_secrets(
                        f"public_api_transport_error:{method} {path}:{type(exc).__name__}:{exc}",
                        extra_secrets=secrets,
                    )
                ) from None
            raise

        if allow_404 and resp.status_code == 404:
            return {}

        if not resp.ok:
            raw_body = _strip_xssi(resp.text or "")
            err_code = None
            err_msg = ""
            err_reasons: list[str] = []
            try:
                parsed_err = json.loads(raw_body)
                if isinstance(parsed_err, dict):
                    err_obj = parsed_err.get("error")
                    if isinstance(err_obj, dict):
                        err_code = (
                            str(err_obj.get("status") or err_obj.get("code") or "").strip() or None
                        )
                        err_msg = str(err_obj.get("message") or "").strip()
                        err_reasons = _extract_error_details_reasons(err_obj, extra_secrets=secrets)
            except Exception:
                pass
            excerpt = _redact_and_excerpt(
                err_msg or raw_body,
                max_chars=300,
                from_tail=False,
                extra_secrets=secrets,
            )
            raise PublicApiHttpError(
                redact_public_api_secrets(
                    f"public_api_http_{resp.status_code}:{method} {path}:code={err_code}:{excerpt}",
                    extra_secrets=secrets,
                ),
                status_code=int(resp.status_code),
                error_code=err_code,
                error_reason=err_reasons[0] if err_reasons else None,
                error_reasons=err_reasons,
                response_excerpt=excerpt,
            )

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
        - All other errors (HTTP 500/503, timeout, disconnect) raise `PublicApiHttpError` or
          `requests.RequestException` so callers NEVER mistake transient errors for VM disappearance!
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
        """`GET /v1beta/runtimes` -> sanitized runtime list (proxy tokens & URLs stripped)."""
        raw = self._request_json("GET", "/v1beta/runtimes")
        runtimes = raw.get("runtimes") or []
        if not isinstance(runtimes, list):
            return []
        out: list[dict[str, Any]] = []
        for item in runtimes:
            if not isinstance(item, Mapping):
                continue
            rt = parse_runtime_dict(item)
            out.append(rt.to_public_dict())
        return out

    def get_operation(
        self, operation_name: str, *, allow_404: bool = False
    ) -> dict[str, Any]:
        op_name = str(operation_name or "").strip()
        if not op_name:
            raise ValueError("get_operation_name_empty")
        return self._request_json(
            "GET", f"/v1beta/{op_name.lstrip('/')}", allow_404=allow_404
        )

    def create_runtime(
        self,
        *,
        request_id: str,
        runtime_id: str,
        accelerator: str = PUBLIC_API_ACCELERATOR_L4,
        variant: str = PUBLIC_API_VARIANT_L4,
        shape: str = PUBLIC_API_SHAPE_STANDARD,
        lro_poll_interval_s: float = DEFAULT_LRO_POLL_INTERVAL_S,
        lro_timeout_s: float = DEFAULT_LRO_TIMEOUT_S,
        reconcile_get_delay_s: float = 0.0,
        allow_non_l4_spec: bool = False,
    ) -> tuple[PublicApiRuntime, bool]:
        """`POST /v1beta/runtimes?runtimeId=<id>&requestId=<uuid>`.

        Returns `(runtime, recovered_via_get)`:
        - By default (`allow_non_l4_spec=False`), enforces fixed L4 standard spec
          (`VARIANT_GPU`, `L4`, `SHAPE_STANDARD`) for R33 monthly training.
        - Shared callers (Card #942 / #943 / #860) may pass `allow_non_l4_spec=True` for
          explicitly approved specs (e.g. A100, G4, TPU/CPU).
        - On ambiguous response (timeout, connection error, 5xx, 408, 409 ALREADY_EXISTS, or LRO
          timeout/error), checks `GET /v1beta/runtimes/{runtime_id}` FIRST! If present, attaches
          to that EXACT same runtime (`recovered_via_get=True`, total VMs = 1).
        - NEVER generates a new `runtime_id` or opens a second VM.
        """
        clean_variant = str(variant).strip()
        clean_accel = str(accelerator).strip().upper()
        clean_shape = str(shape).strip()
        if not allow_non_l4_spec and (
            clean_variant != PUBLIC_API_VARIANT_L4
            or clean_accel != PUBLIC_API_ACCELERATOR_L4
            or clean_shape != PUBLIC_API_SHAPE_STANDARD
        ):
            raise ValueError(
                f"disallowed_public_api_spec:variant={variant!r}:accelerator={accelerator!r}:shape={shape!r}"
                ":fixed_L4_standard_required"
            )
        fixed_req_id = str(request_id or "").strip()
        if not fixed_req_id:
            raise ValueError("request_id_must_be_non_empty")
        fixed_rt_id = validate_runtime_id(runtime_id)

        params = {
            "requestId": fixed_req_id,
            "runtimeId": fixed_rt_id,
        }
        runtime_spec: dict[str, str] = {
            "variant": clean_variant,
            "shape": clean_shape,
        }
        if clean_accel:
            runtime_spec["accelerator"] = clean_accel
        payload = {"runtimeSpec": runtime_spec}

        def _try_get_same_runtime() -> PublicApiRuntime | None:
            if reconcile_get_delay_s > 0:
                self._sleep_fn(float(reconcile_get_delay_s))
            return self.get_runtime(fixed_rt_id, allow_404=True)

        data: dict[str, Any] | None = None
        try:
            data = self._request_json(
                "POST",
                "/v1beta/runtimes",
                params=params,
                json_body=payload,
            )
        except _requests_network_exceptions():
            # SPEC §3.1: Ambiguous boot response -> ALWAYS check GET with the exact same runtimeId FIRST!
            existing = _try_get_same_runtime()
            if existing is not None:
                return existing, True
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
                existing = _try_get_same_runtime()
                if existing is not None:
                    return existing, True
                raise
            # CR r2 F1: ONLY direct HTTP 4xx from POST itself (excluding 408 and 409)
            # may set `post_rejected = True`. NEVER set on `get_operation` or `_try_get_same_runtime`.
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
                if elapsed >= float(lro_timeout_s):
                    existing = _try_get_same_runtime()
                    if existing is not None:
                        return existing, True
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
                    if step_sleep > 0:
                        self._sleep_fn(step_sleep)
                        slept_total += step_sleep
                try:
                    op = self.get_operation(op_name)
                except _requests_network_exceptions():
                    existing = _try_get_same_runtime()
                    if existing is not None:
                        return existing, True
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
                    existing = _try_get_same_runtime()
                    if existing is not None:
                        return existing, True
                excerpt = _redact_and_excerpt(
                    str(err.get("message") or ""),
                    max_chars=300,
                    from_tail=False,
                    extra_secrets=secrets,
                )
                reason_str = reasons[0] if reasons else None
                raise PublicApiHttpError(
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
                )

            resp_obj = op.get("response")
            if not isinstance(resp_obj, Mapping):
                existing = _try_get_same_runtime()
                if existing is not None:
                    return existing, True
                raise PublicApiError("public_api_lro_missing_response")
            data = dict(resp_obj)

        return parse_runtime_dict(data), False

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


# ---------------------------------------------------------------------------
# Bridge to `google-colab-cli 0.8.1` `sessions.json` (SPEC §3.2, §3.4, §3.5)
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
    """Register or refresh a Public-API runtime in `google-colab-cli 0.8.1`'s `sessions.json` (0600).

    Matches `colab_cli/state.py:25-38, 79-118, 144-186`:
    - Acquires `filelock.ReadWriteLock(f"{path}.lock", is_singleton=False)`.
    - Preserves all unrelated session entries untouched.
    - When refreshing an existing entry with the same `endpoint` and `preserve_kernel_state=True`,
      preserves `kernel_id`, `session_id`, `last_execution`, `running`.
    - Enforces owner-only `0o600` file permissions.
    """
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
