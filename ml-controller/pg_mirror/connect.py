"""PostgreSQL connection factory for Cloud SQL Stage 1 pg_mirror.

Single owner: Card #787 (S1-3).

Contracts (SPEC §3.4, §3.8, §3.9; SECURITY_REVIEW S-B, S-C, S-F):
  - PG_CONNECT_MODE: `unix_socket` (Stage 1 default) | `private_ip` (Stage 2).
  - PG_AUTH_MODE: `iam` (W-1 primary: fresh OAuth token per connection from GCP
    metadata server with sqlservice.login scope + optional SET ROLE sv_controller)
    | `password_file` (W-1 fallback: mounted Secret Manager volume file, never env).
  - Any non-unix-socket direct connection (`private_ip`) strictly enforces
    `sslmode=verify-ca` (or `verify-full`) with an existing `PG_SSLROOTCERT` file;
    `require` / `prefer` / `allow` / `disable` are rejected fail-closed.
  - Connection parameters are assembled from env components (no hardcoded project
    IDs, SA emails, or DSNs) and NEVER logged or exposed in exception strings.
"""
from __future__ import annotations

import contextlib
import ctypes
import json
import os
import re
import socket
import threading
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping

VALID_CONNECT_MODES = frozenset({"unix_socket", "private_ip"})
VALID_AUTH_MODES = frozenset({"iam", "password_file"})
ALLOWED_DIRECT_SSLMODES = frozenset({"verify-ca", "verify-full"})

METADATA_TOKEN_URL = (
    "http://metadata.google.internal/computeMetadata/v1/instance/"
    "service-accounts/default/token?scopes=https://www.googleapis.com/auth/sqlservice.login"
)
_ROLE_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
_IAM_USER_RE = re.compile(r"^[A-Za-z0-9._@+-]{1,128}$")
_PG_DURATION_RE = re.compile(r"^\s*(\d+)\s*(ms|s|min|h|d)?\s*$", re.IGNORECASE)
_PG_DURATION_UNIT_MS: dict[str, int] = {
    "ms": 1,
    "s": 1_000,
    "min": 60_000,
    "h": 3_600_000,
    "d": 86_400_000,
}

# Single-source role session settings applied immediately after `SET ROLE` (PR #1024 / Card #1053 + Card #1057).
# PostgreSQL only applies `ALTER ROLE ... SET ...` for the login role at session startup,
# NOT when switching roles via `SET ROLE`.
# SA #6 (Card #1057 CR r1): split `sv_controller` search_path by purpose instead of overwriting
# one role setting for both paths:
#   - `purpose="mirror"` (default, Stage 1 dual-write / catchup): `learning, sv_mirror`
#   - `purpose="runtime"` (formal data read/write via `pg_d1_adapter`): W4 `sv_compat, pg_catalog`
ROLE_SESSION_SETTINGS: dict[str, dict[str, str]] = {
    "sv_controller": {
        "statement_timeout": "120s",
        "lock_timeout": "10s",
        "search_path": "learning, sv_mirror",
    },
    "sv_gateway": {
        "statement_timeout": "5s",
        "lock_timeout": "2s",
        "idle_in_transaction_session_timeout": "15s",
        "search_path": "execution, sv_compat, pg_catalog",
    },
}

ROLE_SESSION_SETTINGS_BY_PURPOSE: dict[tuple[str, str], dict[str, str]] = {
    ("sv_controller", "mirror"): ROLE_SESSION_SETTINGS["sv_controller"],
    ("sv_controller", "runtime"): {
        "statement_timeout": "120s",
        "lock_timeout": "10s",
        "search_path": "sv_compat, pg_catalog",
    },
    ("sv_gateway", "runtime"): ROLE_SESSION_SETTINGS["sv_gateway"],
    ("sv_gateway", "mirror"): ROLE_SESSION_SETTINGS["sv_gateway"],
}
VALID_SESSION_PURPOSES = frozenset({"mirror", "runtime"})


def resolve_role_session_settings(role: str, *, purpose: str = "mirror") -> dict[str, str] | None:
    """Resolve expected post-SET-ROLE session settings for `(role, purpose)`."""
    norm_purpose = (purpose or "mirror").strip().lower()
    if norm_purpose not in VALID_SESSION_PURPOSES:
        raise PgMirrorConnectError("invalid_session_purpose")
    return ROLE_SESSION_SETTINGS_BY_PURPOSE.get((role, norm_purpose)) or ROLE_SESSION_SETTINGS.get(role)


def _parse_pg_duration_ms(raw: Any) -> int | None:
    """Parse PostgreSQL canonicalized duration strings (e.g. '120s', '2min', '10000ms', '0')."""
    if not isinstance(raw, str):
        return None
    m = _PG_DURATION_RE.fullmatch(raw)
    if not m:
        return None
    qty = int(m.group(1))
    unit = (m.group(2) or "ms").lower()
    return qty * _PG_DURATION_UNIT_MS[unit]


def _normalize_search_path(raw: Any) -> tuple[str, ...] | None:
    if not isinstance(raw, str):
        return None
    parts = []
    for item in raw.split(","):
        cleaned = item.strip()
        if len(cleaned) >= 2 and cleaned[0] == '"' and cleaned[-1] == '"':
            cleaned = cleaned[1:-1]
        if cleaned:
            parts.append(cleaned)
    return tuple(parts) if parts else None


def apply_role_session_settings(
    cur: Any,
    role: str,
    *,
    purpose: str = "mirror",
    settings_override: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Apply and verify session-level settings for `role` in ONE round-trip after `SET ROLE`.

    Uses `SELECT set_config(..., false), ...` so applying and reading back costs at most
    one round-trip per new connection. Raises `PgMirrorConnectError("session_settings_not_applied")`
    if any readback value does not match the expected setting.
    """
    expected = (
        settings_override
        if settings_override is not None
        else resolve_role_session_settings(role, purpose=purpose)
    )
    if not expected:
        return {}

    exp_st = expected["statement_timeout"]
    exp_lt = expected["lock_timeout"]
    exp_sp = expected["search_path"]
    exp_idle = expected.get("idle_in_transaction_session_timeout")

    if exp_idle is not None:
        cur.execute(
            "SELECT set_config('statement_timeout', %s, false), "
            "set_config('lock_timeout', %s, false), "
            "set_config('search_path', %s, false), "
            "set_config('idle_in_transaction_session_timeout', %s, false)",
            (exp_st, exp_lt, exp_sp, exp_idle),
        )
        row = cur.fetchone()
        if not row or len(row) != 4:
            raise PgMirrorConnectError("session_settings_not_applied")
        act_st, act_lt, act_sp, act_idle = row[0], row[1], row[2], row[3]
    else:
        cur.execute(
            "SELECT set_config('statement_timeout', %s, false), "
            "set_config('lock_timeout', %s, false), "
            "set_config('search_path', %s, false)",
            (exp_st, exp_lt, exp_sp),
        )
        row = cur.fetchone()
        if not row or len(row) != 3:
            raise PgMirrorConnectError("session_settings_not_applied")
        act_st, act_lt, act_sp, act_idle = row[0], row[1], row[2], None

    exp_st_ms = _parse_pg_duration_ms(exp_st)
    act_st_ms = _parse_pg_duration_ms(act_st)
    exp_lt_ms = _parse_pg_duration_ms(exp_lt)
    act_lt_ms = _parse_pg_duration_ms(act_lt)
    exp_sp_norm = _normalize_search_path(exp_sp)
    act_sp_norm = _normalize_search_path(act_sp)

    if (
        exp_st_ms is None
        or act_st_ms is None
        or exp_st_ms <= 0
        or act_st_ms != exp_st_ms
        or exp_lt_ms is None
        or act_lt_ms is None
        or exp_lt_ms <= 0
        or act_lt_ms != exp_lt_ms
        or exp_sp_norm is None
        or act_sp_norm != exp_sp_norm
    ):
        raise PgMirrorConnectError("session_settings_not_applied")

    applied: dict[str, str] = {
        "statement_timeout": str(act_st),
        "lock_timeout": str(act_lt),
        "search_path": str(act_sp),
    }
    if exp_idle is not None:
        exp_idle_ms = _parse_pg_duration_ms(exp_idle)
        act_idle_ms = _parse_pg_duration_ms(act_idle)
        if exp_idle_ms is None or act_idle_ms is None or exp_idle_ms <= 0 or act_idle_ms != exp_idle_ms:
            raise PgMirrorConnectError("session_settings_not_applied")
        applied["idle_in_transaction_session_timeout"] = str(act_idle)

    return applied


class PgMirrorConnectError(RuntimeError):
    """Sanitized connection failure carrying only a safe error_class."""

    def __init__(self, error_class: str) -> None:
        super().__init__(error_class)
        self.error_class = error_class


def resolve_iam_db_user(env: Mapping[str, str] | None = None) -> str:
    """Resolve the Cloud SQL IAM database user from environment variables.

    Resolution order:
      1. PG_IAM_DB_USER (explicit, e.g. `<sa-prefix>@<project>.iam`)
      2. PG_IAM_SA_EMAIL (strips trailing `.gserviceaccount.com`)
      3. PG_IAM_USER_PREFIX + GCP_PROJECT_ID -> `<prefix>@<project>.iam`
         (avoids `@` inside deploy_ml_controller.sh `gcloud_runtime_env_vars`!)
    """
    source = os.environ if env is None else env
    explicit = (source.get("PG_IAM_DB_USER") or "").strip()
    if explicit:
        user = explicit
    else:
        sa_email = (source.get("PG_IAM_SA_EMAIL") or "").strip()
        if sa_email:
            suffix = ".gserviceaccount.com"
            user = sa_email[: -len(suffix)] if sa_email.endswith(suffix) else sa_email
        else:
            prefix = (source.get("PG_IAM_USER_PREFIX") or "").strip()
            if not prefix:
                if (source.get("CLOUD_RUN_JOB") or "").strip():
                    prefix = (source.get("PG_JOB_IAM_USER_PREFIX") or "").strip()
                else:
                    prefix = (source.get("PG_SERVICE_IAM_USER_PREFIX") or "").strip()
            project = (source.get("GCP_PROJECT_ID") or "").strip()
            if not prefix or not project:
                raise PgMirrorConnectError("iam_user_unconfigured")
            user = f"{prefix}@{project}.iam"

    if not _IAM_USER_RE.fullmatch(user):
        raise PgMirrorConnectError("iam_user_invalid")
    return user


def fetch_iam_db_token(*, timeout: float = 5.0) -> str:
    """Fetch a fresh short-lived OAuth access token from the GCP metadata server."""
    req = urllib.request.Request(
        METADATA_TOKEN_URL,
        headers={"Metadata-Flavor": "Google"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if getattr(resp, "status", 200) != 200:
                raise PgMirrorConnectError("iam_token_http_error")
            raw = resp.read()
    except PgMirrorConnectError:
        raise
    except TimeoutError:
        raise PgMirrorConnectError("timeout") from None
    except (urllib.error.URLError, OSError):
        raise PgMirrorConnectError("connect") from None

    try:
        data = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        raise PgMirrorConnectError("iam_token_invalid") from None

    token = data.get("access_token") if isinstance(data, dict) else None
    if not isinstance(token, str) or not token.strip():
        raise PgMirrorConnectError("iam_token_invalid")
    return token.strip()


def read_password_file(path: str | Path) -> str:
    """Read fallback DB password from a mounted file volume (never from env)."""
    raw_path = str(path or "").strip()
    if not raw_path:
        raise PgMirrorConnectError("password_file_unconfigured")
    target = Path(raw_path)
    try:
        if not target.is_file():
            raise PgMirrorConnectError("password_file_missing")
        content = target.read_text(encoding="utf-8").rstrip("\r\n")
    except PgMirrorConnectError:
        raise
    except OSError:
        raise PgMirrorConnectError("password_file_unreadable") from None
    if not content:
        raise PgMirrorConnectError("password_file_empty")
    return content


def _resolve_unix_socket_dir(source: Mapping[str, str]) -> str:
    explicit = (source.get("PG_UNIX_SOCKET_DIR") or "").strip()
    if explicit:
        return explicit
    conn_name = (source.get("CLOUD_SQL_CONNECTION_NAME") or "").strip()
    if not conn_name:
        project = (source.get("GCP_PROJECT_ID") or "").strip()
        region = (source.get("GCP_REGION") or "").strip()
        instance = (source.get("CLOUDSQL_INSTANCE_NAME") or "").strip()
        if project and region and instance:
            conn_name = f"{project}:{region}:{instance}"
    if not conn_name:
        raise PgMirrorConnectError("unix_socket_unconfigured")
    return f"/cloudsql/{conn_name}"


def _parse_port(raw: str | None) -> int:
    val = (raw or "5432").strip() or "5432"
    try:
        port = int(val)
    except ValueError:
        raise PgMirrorConnectError("invalid_pg_port") from None
    if port < 1 or port > 65535:
        raise PgMirrorConnectError("invalid_pg_port")
    return port


def _parse_connect_timeout(raw: str | None) -> int:
    val = (raw or "5").strip() or "5"
    try:
        timeout = int(val)
    except ValueError:
        raise PgMirrorConnectError("invalid_connect_timeout") from None
    if timeout < 1 or timeout > 60:
        raise PgMirrorConnectError("invalid_connect_timeout")
    return timeout


def build_connect_kwargs(
    env: Mapping[str, str] | None = None,
    *,
    token_provider: Callable[[], str] | None = None,
) -> tuple[dict[str, Any], str | None]:
    """Assemble sanitized psycopg.connect keyword arguments and optional SET ROLE.

    Returns `(kwargs, set_role_name)`.
    """
    source = os.environ if env is None else env

    connect_mode = (source.get("PG_CONNECT_MODE") or "unix_socket").strip().lower()
    if connect_mode not in VALID_CONNECT_MODES:
        raise PgMirrorConnectError("invalid_connect_mode")

    auth_mode = (source.get("PG_AUTH_MODE") or "iam").strip().lower()
    if auth_mode not in VALID_AUTH_MODES:
        raise PgMirrorConnectError("invalid_auth_mode")

    dbname = (source.get("PG_DBNAME") or "stockvision").strip() or "stockvision"
    port = _parse_port(source.get("PG_PORT"))
    connect_timeout = _parse_connect_timeout(source.get("PG_CONNECT_TIMEOUT"))

    kwargs: dict[str, Any] = {
        "dbname": dbname,
        "port": port,
        "connect_timeout": connect_timeout,
        "application_name": (source.get("PG_APPLICATION_NAME") or "sv_pg_mirror").strip() or "sv_pg_mirror",
    }

    if connect_mode == "unix_socket":
        kwargs["host"] = _resolve_unix_socket_dir(source)
    else:
        host = (source.get("PG_HOST") or "").strip()
        if not host:
            raise PgMirrorConnectError("pg_host_unconfigured")
        sslmode = (source.get("PG_SSLMODE") or "verify-ca").strip().lower()
        if sslmode not in ALLOWED_DIRECT_SSLMODES:
            raise PgMirrorConnectError("insecure_sslmode_rejected")
        sslrootcert = (source.get("PG_SSLROOTCERT") or "").strip()
        if not sslrootcert or not Path(sslrootcert).is_file():
            raise PgMirrorConnectError("sslrootcert_missing")
        kwargs["host"] = host
        kwargs["sslmode"] = sslmode
        kwargs["sslrootcert"] = sslrootcert

    if auth_mode == "iam":
        kwargs["user"] = resolve_iam_db_user(source)
        provider = token_provider or fetch_iam_db_token
        token = provider()
        if not isinstance(token, str) or not token.strip():
            raise PgMirrorConnectError("iam_token_invalid")
        kwargs["password"] = token.strip()
        default_role = "sv_controller"
    else:
        # Fallback mode strictly reads password from a mounted file volume, NEVER an env var.
        if (source.get("PG_PASSWORD") or "").strip() and not (source.get("PG_PASSWORD_FILE") or "").strip():
            raise PgMirrorConnectError("env_password_forbidden")
        kwargs["user"] = (source.get("PG_USER") or "sv_controller").strip() or "sv_controller"
        kwargs["password"] = read_password_file(source.get("PG_PASSWORD_FILE") or "")
        default_role = ""

    raw_set_role = source.get("PG_SET_ROLE")
    set_role = default_role if raw_set_role is None else raw_set_role.strip()
    if set_role:
        if not _ROLE_IDENT_RE.fullmatch(set_role):
            raise PgMirrorConnectError("invalid_set_role")
    else:
        set_role = None

    return kwargs, set_role


def _abort_stalled_connect_socket(conn: Any, timed_out: threading.Event) -> None:
    """Client-side watchdog for post-auth session setup (`SELECT current_user` / `SET ROLE` / `commit`).

    `connect_timeout` only bounds TCP + authentication handshake; if Cloud SQL / proxy blackholes
    packets during post-auth role setup, POSIX `shutdown(fd, SHUT_RDWR)` unblocks libpq immediately
    without closing the fd out from under libpq. Kept self-contained in `pg_mirror/connect.py` so
    `services/` never imports `pg_mirror`.
    """
    timed_out.set()
    fileno_fn = getattr(conn, "fileno", None)
    if callable(fileno_fn):
        try:
            fd = fileno_fn()
            if isinstance(fd, int) and fd >= 0:
                try:
                    libc = ctypes.CDLL(None)
                    libc.shutdown(ctypes.c_int(fd), ctypes.c_int(socket.SHUT_RDWR))
                    return
                except Exception:
                    pass
        except Exception:
            pass
    cancel_fn = getattr(conn, "cancel", None)
    if callable(cancel_fn):
        try:
            cancel_fn()
        except Exception:
            pass
    close_fn = getattr(conn, "close", None)
    if callable(close_fn):
        try:
            close_fn()
        except Exception:
            pass


@contextlib.contextmanager
def _connect_setup_deadline(conn: Any, connect_timeout_s: float) -> Iterator[threading.Event]:
    """Enforce a client-side socket deadline at `connect_timeout + 1.0s` for post-auth setup."""
    timed_out = threading.Event()
    deadline_s = max(0.05, float(connect_timeout_s) + 1.0)
    timer = threading.Timer(deadline_s, _abort_stalled_connect_socket, args=(conn, timed_out))
    timer.daemon = True
    timer.start()
    try:
        yield timed_out
    finally:
        timer.cancel()
        if timed_out.is_set():
            try:
                conn.close()
            except Exception:
                pass


def connect(
    *,
    env: Mapping[str, str] | None = None,
    token_provider: Callable[[], str] | None = None,
    psycopg_connect: Callable[..., Any] | None = None,
    purpose: str | None = None,
) -> Any:
    """Open a new psycopg 3 connection with fresh IAM token (or file password) and SET ROLE.

    Never leaks credentials, DSNs, hostnames, or raw driver errors.
    `purpose`: `"mirror"` (default, Stage 1 catchup `learning, sv_mirror`) or `"runtime"`
    (formal `pg_d1_adapter` reads/writes `sv_compat, pg_catalog` for `sv_controller`).
    """
    source = os.environ if env is None else env
    resolved_purpose = (purpose if purpose is not None else (source.get("PG_SESSION_PURPOSE") or "mirror")).strip().lower() or "mirror"
    if resolved_purpose not in VALID_SESSION_PURPOSES:
        raise PgMirrorConnectError("invalid_session_purpose")
    kwargs, set_role = build_connect_kwargs(env, token_provider=token_provider)
    connect_timeout_s = float(kwargs.get("connect_timeout", 5))

    if psycopg_connect is None:
        try:
            import psycopg  # type: ignore[import-not-found]
        except ImportError:
            raise PgMirrorConnectError("psycopg_not_installed") from None
        connector = psycopg.connect
    else:
        connector = psycopg_connect

    conn: Any = None
    setup_timed_out: threading.Event | None = None
    try:
        conn = connector(**kwargs, autocommit=False)
        if set_role:
            with _connect_setup_deadline(conn, connect_timeout_s) as timed_out:
                setup_timed_out = timed_out
                with conn.cursor() as cur:
                    cur.execute("SELECT current_user")
                    row = cur.fetchone()
                    current = row[0] if row else None
                    if current != set_role:
                        cur.execute(f'SET ROLE "{set_role}"')
                        apply_role_session_settings(cur, set_role, purpose=resolved_purpose)
                conn.commit()
            if timed_out.is_set():
                raise PgMirrorConnectError("timeout")
        return conn
    except PgMirrorConnectError:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        raise
    except TimeoutError:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        raise PgMirrorConnectError("timeout") from None
    except Exception as exc:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        if setup_timed_out is not None and setup_timed_out.is_set():
            raise PgMirrorConnectError("timeout") from None
        sqlstate = getattr(exc, "sqlstate", None)
        if isinstance(sqlstate, str) and len(sqlstate) == 5:
            raise PgMirrorConnectError(f"pg_{sqlstate}") from None
        raise PgMirrorConnectError("connect") from None


connect._sv_supports_purpose = True  # type: ignore[attr-defined]
