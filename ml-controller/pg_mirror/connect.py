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

import json
import os
import re
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Mapping

VALID_CONNECT_MODES = frozenset({"unix_socket", "private_ip"})
VALID_AUTH_MODES = frozenset({"iam", "password_file"})
ALLOWED_DIRECT_SSLMODES = frozenset({"verify-ca", "verify-full"})

METADATA_TOKEN_URL = (
    "http://metadata.google.internal/computeMetadata/v1/instance/"
    "service-accounts/default/token?scopes=https://www.googleapis.com/auth/sqlservice.login"
)
_ROLE_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
_IAM_USER_RE = re.compile(r"^[A-Za-z0-9._@+-]{1,128}$")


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


def connect(
    *,
    env: Mapping[str, str] | None = None,
    token_provider: Callable[[], str] | None = None,
    psycopg_connect: Callable[..., Any] | None = None,
) -> Any:
    """Open a new psycopg 3 connection with fresh IAM token (or file password) and SET ROLE.

    Never leaks credentials, DSNs, hostnames, or raw driver errors.
    """
    kwargs, set_role = build_connect_kwargs(env, token_provider=token_provider)

    if psycopg_connect is None:
        try:
            import psycopg  # type: ignore[import-not-found]
        except ImportError:
            raise PgMirrorConnectError("psycopg_not_installed") from None
        connector = psycopg.connect
    else:
        connector = psycopg_connect

    conn: Any = None
    try:
        conn = connector(**kwargs, autocommit=False)
        if set_role:
            with conn.cursor() as cur:
                cur.execute("SELECT current_user")
                row = cur.fetchone()
                current = row[0] if row else None
                if current != set_role:
                    cur.execute(f'SET ROLE "{set_role}"')
            conn.commit()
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
        sqlstate = getattr(exc, "sqlstate", None)
        if isinstance(sqlstate, str) and len(sqlstate) == 5:
            raise PgMirrorConnectError(f"pg_{sqlstate}") from None
        raise PgMirrorConnectError("connect") from None
