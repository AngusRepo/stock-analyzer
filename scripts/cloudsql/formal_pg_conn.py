#!/usr/bin/env python3
"""Card #972: Shared formal Cloud SQL PostgreSQL connection & secret-redaction module.

Single owner for formal Cloud SQL admin login across:
  - `scripts/cloudsql/load_pg_domain.py`
  - `scripts/cloudsql/pg_mirror_activate.py`
  - `scripts/cloudsql/gap_reload_learning.py`
  - `scripts/cloudsql/apply_formal_sql.py`
  - `scripts/cloudsql/e2e_formal_mirror.py`

Security invariants (SPEC §1 / Card #932 / W-2 / E1):
  - Formal mode connects ONLY through a local `cloud-sql-proxy` listener at
    `127.0.0.1:<--formal-proxy-port>` (port 1..65535); instance & DB are hard-coded
    allowlist constants (`stockvision-pg-formal`, `stockvision`).
  - Admin password is read via `gcloud secrets versions access` strictly into process
    memory (never argv, never written to disk, never printed to stdout/stderr/receipts).
  - Formal flags (`--formal-target --formal-instance --formal-db --formal-proxy-port`)
    and `PG_DSN` / `CLOUDSQL_TEST_PG_DSN` / libpq target env vars are STRICTLY mutually
    exclusive (presence of both -> fail-closed REFUSED, exit 2).
  - Local testing without formal flags continues using `PG_DSN` / `CLOUDSQL_TEST_PG_DSN`.
  - Secret redaction scrubs literal secrets (plus URL-encoded variants), PG URIs,
    conninfo passwords, IPv4/CIDR addresses, GCP project IDs/paths, Cloud SQL
    connection names, and IAM service account emails/logins from stdout, stderr,
    receipts, and exception messages.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import os
import re
import shlex
import subprocess
from typing import Any, Callable, Iterable, Literal, Mapping
import urllib.parse

# Formal-target allowlist (local cloud-sql-proxy only; NO public IP / NO env override here).
FORMAL_INSTANCE_ALLOWLIST = "stockvision-pg-formal"
FORMAL_DB_ALLOWLIST = "stockvision"
FORMAL_ADMIN_USER = "postgres"
FORMAL_ADMIN_PASS_SECRET = "stockvision-pg-formal-admin-pass"
FORMAL_PROXY_HOST = "127.0.0.1"
FORMAL_PROXY_PORT_MIN = 1
FORMAL_PROXY_PORT_MAX = 65535
FORMAL_CONNECT_TIMEOUT_SEC = 15
FORMAL_GCLOUD_TIMEOUT_SEC = 120

FORMAL_ALLOWED_CONNECT_KEYS: frozenset[str] = frozenset(
    {"host", "port", "user", "password", "dbname", "connect_timeout"}
)

# Env vars that could redirect / mix the formal connection with a test DSN or another target.
FORMAL_FORBIDDEN_ENV: tuple[str, ...] = (
    "PG_DSN",
    "CLOUDSQL_TEST_PG_DSN",
    "PG_ADMIN_DSN",
    "PGHOST",
    "PGHOSTADDR",
    "PGPORT",
    "PGDATABASE",
    "PGUSER",
    "PGPASSWORD",
    "PGSERVICE",
    "PGSERVICEFILE",
    "PGOPTIONS",
    "PGSSLMODE",
)

_ALLOWED_LOCAL_HOSTS: frozenset[str] = frozenset({"", "localhost", "127.0.0.1", "::1"})

_PG_URI_RE = re.compile(r"postgres(?:ql)?://[^\s'\"<>]+", re.IGNORECASE)
_CONNINFO_PASSWORD_RE = re.compile(r"(?i)(\bpassword\s*=\s*)(?:'(?:\\'|[^'])*'|\"(?:\\\"|[^\"])*\"|\S+)")
_SA_EMAIL_RE = re.compile(
    r"[A-Za-z0-9._+-]+@[A-Za-z0-9._-]+\.(?:iam\.gserviceaccount\.com|developer\.gserviceaccount\.com|iam)\b",
    re.IGNORECASE,
)
_GCP_PROJECT_PATH_RE = re.compile(r"\bprojects/[A-Za-z0-9._-]+\b")
_CLOUDSQL_CONN_NAME_RE = re.compile(r"\b[a-z][a-z0-9-]{4,29}:[a-z]+-[a-z0-9-]+:[A-Za-z0-9._-]+\b")
_IPV4_RE = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}(?:/\d{1,2})?\b")


def _extract_dsn_secrets(dsn: str, *, include_user: bool = False) -> list[str]:
    """Extract literal password/host/(optional user) fragments from a URI or libpq conninfo DSN."""
    raw = (dsn or "").strip()
    if not raw:
        return []
    found: list[str] = [raw]
    if "://" in raw:
        try:
            u = urllib.parse.urlparse(raw)
            if u.password:
                found.append(u.password)
                found.append(urllib.parse.unquote(u.password))
            if include_user and u.username:
                found.append(u.username)
                found.append(urllib.parse.unquote(u.username))
            if u.hostname:
                found.append(u.hostname)
        except Exception:
            pass
    else:
        try:
            for tok in shlex.split(raw):
                if "=" in tok:
                    k, v = tok.split("=", 1)
                    kl = k.strip().lower()
                    vl = v.strip()
                    keys = ("password", "host", "hostaddr", "user") if include_user else ("password", "host", "hostaddr")
                    if kl in keys and vl:
                        found.append(vl)
        except ValueError:
            pass
    return found


def extract_dsn_secrets_with_user(dsn: str) -> list[str]:
    """Extract DSN, password, host, AND username for strict log/summary redaction (Card #74)."""
    return _extract_dsn_secrets(dsn, include_user=True)


def sanitize_error_text(
    text: str,
    dsn: str = "",
    secrets: Iterable[str] = (),
) -> str:
    """Scrub secrets, DSNs, passwords, hosts/IPs, SA emails/logins, and GCP project refs."""
    out = text or ""
    secret_variants: set[str] = set()
    all_raw_secrets: list[str] = list(secrets or ())
    if dsn:
        all_raw_secrets.extend(_extract_dsn_secrets(dsn))
    for sec in all_raw_secrets:
        if not sec:
            continue
        # Do not over-redact tiny 1-2 char tokens that could mangle structured error codes.
        if len(sec) < 3 and sec != dsn:
            continue
        secret_variants.update(
            {
                sec,
                urllib.parse.quote(sec, safe=""),
                urllib.parse.quote_plus(sec),
            }
        )
    # Replace longest literals first so full DSNs and encoded secrets are masked cleanly.
    for sec in sorted(secret_variants, key=len, reverse=True):
        out = out.replace(sec, "<redacted>")
    out = _PG_URI_RE.sub("<redacted-dsn>", out)
    out = _CONNINFO_PASSWORD_RE.sub(r"\1<redacted>", out)
    out = _SA_EMAIL_RE.sub("<redacted-sa>", out)
    out = _GCP_PROJECT_PATH_RE.sub("projects/<redacted>", out)
    out = _CLOUDSQL_CONN_NAME_RE.sub("<redacted-conn>", out)
    out = _IPV4_RE.sub("<redacted-ip>", out)
    if dsn:
        out = out.replace(dsn, "<redacted-dsn>")
    return out


def redact_json_obj(
    obj: Any,
    *,
    dsn: str = "",
    secrets: Iterable[str] = (),
) -> Any:
    """Recursively sanitize every string value (and dict key) in a JSON-serializable structure."""
    if isinstance(obj, str):
        return sanitize_error_text(obj, dsn=dsn, secrets=secrets)
    if isinstance(obj, dict):
        return {
            (sanitize_error_text(k, dsn=dsn, secrets=secrets) if isinstance(k, str) else k): redact_json_obj(
                v, dsn=dsn, secrets=secrets
            )
            for k, v in obj.items()
        }
    if isinstance(obj, list):
        return [redact_json_obj(item, dsn=dsn, secrets=secrets) for item in obj]
    if isinstance(obj, tuple):
        return [redact_json_obj(item, dsn=dsn, secrets=secrets) for item in obj]
    return obj


def format_safe_pg_error(
    exc: Exception,
    *,
    table_name: str | None = None,
    jsonl_line: int | None = None,
    pk_repr: Any = None,
    dsn: str = "",
    secrets: Iterable[str] = (),
) -> str:
    """Format psycopg.Error using ONLY structural metadata (ZERO DETAIL / CONTEXT / raw row text!)."""
    sqlstate = getattr(exc, "sqlstate", None)
    diag = getattr(exc, "diag", None)
    if sqlstate or diag is not None:
        constraint = getattr(diag, "constraint_name", None) if diag is not None else None
        diag_table = getattr(diag, "table_name", None) if diag is not None else None
        diag_col = getattr(diag, "column_name", None) if diag is not None else None
        parts = [f"pg_error_class={type(exc).__name__}"]
        if sqlstate:
            parts.append(f"sqlstate={sqlstate}")
        if diag_table or table_name:
            parts.append(f"table={diag_table or table_name}")
        if diag_col:
            parts.append(f"column={diag_col}")
        if constraint:
            parts.append(f"constraint={constraint}")
        if jsonl_line is not None:
            parts.append(f"jsonl_line={jsonl_line}")
        if pk_repr is not None:
            parts.append(f"pk={pk_repr}")
        structured = " ".join(parts)
        return sanitize_error_text(structured, "", secrets) if secrets else structured
    raw = str(exc)
    cleaned_lines = [
        ln
        for ln in raw.splitlines()
        if not re.match(r"^\s*(?:DETAIL|CONTEXT)\s*:", ln, flags=re.IGNORECASE)
    ]
    return sanitize_error_text(" | ".join(cleaned_lines), dsn, secrets)


def validate_formal_proxy_port(proxy_port: Any) -> int:
    """Formal mode requires an explicit integer TCP port in 1..65535 for local cloud-sql-proxy."""
    if proxy_port is None or isinstance(proxy_port, bool) or not isinstance(proxy_port, int):
        raise RuntimeError(
            f"REFUSED: --formal-proxy-port is required and must be an integer between "
            f"{FORMAL_PROXY_PORT_MIN} and {FORMAL_PROXY_PORT_MAX}"
        )
    if not (FORMAL_PROXY_PORT_MIN <= proxy_port <= FORMAL_PROXY_PORT_MAX):
        raise RuntimeError(
            f"REFUSED: --formal-proxy-port={proxy_port} out of range "
            f"({FORMAL_PROXY_PORT_MIN}..{FORMAL_PROXY_PORT_MAX})"
        )
    return proxy_port


def assert_formal_target_args(
    instance: str | None,
    db: str | None,
    proxy_port: int | None = None,
) -> int:
    """Formal mode: instance & DB must exactly equal allowlist constants and proxy_port must be valid."""
    if instance != FORMAL_INSTANCE_ALLOWLIST:
        raise RuntimeError(f"REFUSED: --formal-instance must be exactly {FORMAL_INSTANCE_ALLOWLIST!r}")
    if db != FORMAL_DB_ALLOWLIST:
        raise RuntimeError(f"REFUSED: --formal-db must be exactly {FORMAL_DB_ALLOWLIST!r}")
    return validate_formal_proxy_port(proxy_port)


def assert_formal_env_clean(env: Mapping[str, str] | None = None) -> None:
    """Formal mode never mixes with test DSN / libpq target env vars (presence alone -> REFUSED)."""
    e = os.environ if env is None else env
    present = [k for k in FORMAL_FORBIDDEN_ENV if k in e]
    if present:
        raise RuntimeError(
            f"REFUSED: formal target forbids env vars {present} (unset them; formal mode never reads a DSN)"
        )


def validate_formal_connect_kwargs(connect_kwargs: Mapping[str, Any] | None) -> dict[str, Any]:
    """Validate formal connect_kwargs strictly (127.0.0.1 local proxy + allowlisted DB + allowed keys only)."""
    if not isinstance(connect_kwargs, Mapping):
        raise RuntimeError(
            f"REFUSED: formal target mode requires allowlisted connect_kwargs for {FORMAL_DB_ALLOWLIST!r}"
        )
    if connect_kwargs.get("dbname") != FORMAL_DB_ALLOWLIST:
        raise RuntimeError(
            f"REFUSED: formal target mode requires allowlisted connect_kwargs for {FORMAL_DB_ALLOWLIST!r}"
        )
    extra_keys = sorted(set(connect_kwargs) - FORMAL_ALLOWED_CONNECT_KEYS)
    if extra_keys:
        raise RuntimeError(f"REFUSED: formal connect_kwargs contains forbidden key(s) {extra_keys}")
    if connect_kwargs.get("host") != FORMAL_PROXY_HOST:
        raise RuntimeError(
            f"REFUSED: formal mode connects ONLY via local cloud-sql-proxy on {FORMAL_PROXY_HOST!r}"
        )
    valid_port = validate_formal_proxy_port(connect_kwargs.get("port"))
    pw = connect_kwargs.get("password")
    if not isinstance(pw, str) or not pw:
        raise RuntimeError("REFUSED: formal connect_kwargs missing non-empty password")
    out = dict(connect_kwargs)
    out["port"] = valid_port
    out.setdefault("user", FORMAL_ADMIN_USER)
    out.setdefault("connect_timeout", FORMAL_CONNECT_TIMEOUT_SEC)
    return out


def run_gcloud_capture(args: list[str], label: str) -> str:
    """Run gcloud inheriting env (incl. CLOUDSDK_PYTHON). stderr is NEVER echoed (may carry project id)."""
    try:
        proc = subprocess.run(
            ["gcloud", *args, "--verbosity=error"],
            capture_output=True,
            text=True,
            env=os.environ.copy(),
            timeout=FORMAL_GCLOUD_TIMEOUT_SEC,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError(f"gcloud {label} failed to run ({type(exc).__name__})") from None
    if proc.returncode != 0:
        raise RuntimeError(f"gcloud {label} failed rc={proc.returncode} (stderr suppressed)")
    return proc.stdout or ""


def resolve_formal_connection(instance: str, db: str, proxy_port: int | None) -> dict[str, Any]:
    """Formal mode via local cloud-sql-proxy on 127.0.0.1:<proxy_port>; password via Secret Manager only."""
    valid_port = assert_formal_target_args(instance, db, proxy_port)
    password = run_gcloud_capture(
        ["secrets", "versions", "access", "latest", f"--secret={FORMAL_ADMIN_PASS_SECRET}"],
        "secrets versions access",
    ).rstrip("\r\n")
    if not password:
        raise RuntimeError(f"Failed to fetch admin password from Secret Manager {FORMAL_ADMIN_PASS_SECRET!r}")
    return {
        "host": FORMAL_PROXY_HOST,
        "port": valid_port,
        "user": FORMAL_ADMIN_USER,
        "password": password,
        "dbname": FORMAL_DB_ALLOWLIST,
        "connect_timeout": FORMAL_CONNECT_TIMEOUT_SEC,
    }


def add_formal_target_args(parser: argparse.ArgumentParser) -> None:
    """Register the canonical formal-target CLI flags identically across Cloud SQL admin tools."""
    parser.add_argument(
        "--formal-target",
        action="store_true",
        help="Connect to the allowlisted Cloud SQL formal instance via local cloud-sql-proxy (forbids PG_DSN).",
    )
    parser.add_argument(
        "--formal-instance",
        default=None,
        help=f"Formal Cloud SQL instance name (must be exactly {FORMAL_INSTANCE_ALLOWLIST!r}).",
    )
    parser.add_argument(
        "--formal-db",
        default=None,
        help=f"Formal database name (must be exactly {FORMAL_DB_ALLOWLIST!r}).",
    )
    parser.add_argument(
        "--formal-proxy-port",
        type=int,
        default=None,
        help="Required local cloud-sql-proxy TCP port on 127.0.0.1 (1..65535) when --formal-target is set.",
    )


def has_any_formal_flag(args: argparse.Namespace) -> bool:
    return bool(
        getattr(args, "formal_target", False)
        or getattr(args, "formal_instance", None) is not None
        or getattr(args, "formal_db", None) is not None
        or getattr(args, "formal_proxy_port", None) is not None
    )


def assert_safe_local_test_dsn(dsn: str) -> tuple[str, str]:
    """Localhost-only test DSN guard (dbname must contain 'test'; no remote hosts / service=)."""
    raw = (dsn or "").strip()
    if not raw:
        raise RuntimeError("REFUSED: Empty PG DSN")

    hosts: list[str] = []
    dbname = ""
    _uri_prefixes = ("post" + "gres://", "post" + "gresql://")
    if raw.startswith(_uri_prefixes) or "://" in raw:
        u = urllib.parse.urlparse(raw)
        hostport_part = u.netloc.rsplit("@", 1)[-1]
        if hostport_part:
            for entry in hostport_part.split(","):
                e = entry.strip()
                if e.startswith("["):
                    end_b = e.find("]")
                    hosts.append(e[1:end_b] if end_b > 0 else e)
                else:
                    hosts.append(e.split(":", 1)[0])
        qs = urllib.parse.parse_qs(u.query or "")
        if "service" in qs:
            raise RuntimeError("REFUSED: Destructive test op blocked for PG DSN using 'service=' parameter")
        for qk in ("host", "hostaddr"):
            for val in qs.get(qk, ()):
                for part in val.split(","):
                    hosts.append(part.strip())
        dbname = (u.path or "").lstrip("/").strip()
        if not dbname and "dbname" in qs and qs["dbname"]:
            dbname = qs["dbname"][0].strip()
    else:
        kv: dict[str, str] = {}
        try:
            tokens = shlex.split(raw)
        except ValueError as exc:
            raise RuntimeError(f"REFUSED: Unparseable PG conninfo: {exc}") from None
        for tok in tokens:
            if "=" in tok:
                k, v = tok.split("=", 1)
                kv[k.strip().lower()] = v.strip()
        if "service" in kv:
            raise RuntimeError("REFUSED: Destructive test op blocked for PG conninfo using 'service=' parameter")
        for hk in ("host", "hostaddr"):
            if hk in kv:
                for part in kv[hk].split(","):
                    hosts.append(part.strip())
        dbname = kv.get("dbname", "")

    if not hosts:
        hosts = [""]

    unsafe_hosts = [
        h for h in hosts if h.strip().lower() not in _ALLOWED_LOCAL_HOSTS and not h.strip().startswith("/")
    ]
    if unsafe_hosts:
        raise RuntimeError(
            f"REFUSED: Local test op blocked on non-local PG host(s) {unsafe_hosts!r} "
            "(only localhost/127.0.0.1/::1/unix-socket permitted; no override)"
        )
    if "test" not in dbname.lower():
        raise RuntimeError(
            f"REFUSED: Local test op blocked for database {dbname!r} "
            "(database name MUST contain 'test'; no override)"
        )
    return hosts[0], dbname


@dataclass(frozen=True)
class PgConnSpec:
    """In-memory connection target (either formal local-proxy kwargs or local test DSN).

    Custom __repr__ guarantees credentials are NEVER exposed in tracebacks or debug logs.
    """

    mode: Literal["formal", "dsn", "cd_iam"]
    dsn: str = ""
    connect_kwargs: dict[str, Any] | None = None
    secrets: tuple[str, ...] = ()

    def __repr__(self) -> str:
        return f"PgConnSpec(mode={self.mode!r})"

    def __str__(self) -> str:
        return self.__repr__()

    @property
    def is_formal(self) -> bool:
        return self.mode == "formal"

    def open_connection(self, *, autocommit: bool = False) -> Any:
        """Open a psycopg 3 connection and verify allowlisted DB name in formal mode."""
        if self.mode == "cd_iam":
            ck = dict(self.connect_kwargs or {})
            if ck.get("host") != FORMAL_PROXY_HOST:
                raise RuntimeError(
                    f"REFUSED: cd_iam mode connects ONLY via local cloud-sql-proxy on {FORMAL_PROXY_HOST!r}"
                )
            validate_formal_proxy_port(ck.get("port"))
            if not ck.get("user") or ck.get("dbname") != FORMAL_DB_ALLOWLIST:
                raise RuntimeError(f"REFUSED: cd_iam mode requires user and dbname={FORMAL_DB_ALLOWLIST!r}")
            # libpq reads PGHOSTADDR/PGSERVICE/PGOPTIONS even when host= is given; refuse them here too.
            assert_formal_env_clean()

        import psycopg  # type: ignore

        if self.mode == "formal":
            ck = validate_formal_connect_kwargs(self.connect_kwargs)
            conn = psycopg.connect(**ck, autocommit=autocommit)
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT current_database()")
                    row = cur.fetchone()
                    if row is None or str(row[0]) != FORMAL_DB_ALLOWLIST:
                        raise RuntimeError(
                            f"REFUSED: connected database is not the allowlisted {FORMAL_DB_ALLOWLIST!r}"
                        )
                if not autocommit:
                    conn.rollback()
            except Exception:
                try:
                    conn.close()
                except Exception:
                    pass
                raise
            return conn

        if self.mode == "cd_iam":
            return psycopg.connect(**dict(self.connect_kwargs or {}), autocommit=autocommit)

        if not self.dsn:
            raise RuntimeError("REFUSED: Empty PG DSN")
        return psycopg.connect(self.dsn, autocommit=autocommit)

    def to_connect_factory(self, *, autocommit: bool = False) -> Callable[[], Any]:
        return lambda: self.open_connection(autocommit=autocommit)


def build_cd_iam_conn_spec(
    *,
    user: str,
    dbname: str = FORMAL_DB_ALLOWLIST,
    proxy_port: int = 5432,
    connect_timeout: int = FORMAL_CONNECT_TIMEOUT_SEC,
) -> PgConnSpec:
    """Build a passwordless IAM PgConnSpec connecting strictly via 127.0.0.1:<proxy_port> (Card #74)."""
    valid_port = validate_formal_proxy_port(proxy_port)
    clean_user = (user or "").strip()
    clean_db = (dbname or "").strip()
    if not clean_user:
        raise RuntimeError("REFUSED: CD IAM user is required")
    if clean_db != FORMAL_DB_ALLOWLIST:
        raise RuntimeError(f"REFUSED: CD IAM dbname must be exactly {FORMAL_DB_ALLOWLIST!r}")
    secrets: list[str] = [clean_user]
    if "@" in clean_user:
        domain_part = clean_user.split("@", 1)[1]
        if domain_part.endswith(".iam"):
            proj = domain_part[:-4]
            if proj:
                secrets.append(proj)
    return PgConnSpec(
        mode="cd_iam",
        dsn="",
        connect_kwargs={
            "host": FORMAL_PROXY_HOST,
            "port": valid_port,
            "user": clean_user,
            "dbname": clean_db,
            "connect_timeout": connect_timeout,
        },
        secrets=tuple(secrets),
    )


def resolve_cli_pg_target(
    args: argparse.Namespace,
    *,
    env: Mapping[str, str] | None = None,
    require_connection: bool = True,
    explicit_dsn: str | None = None,
    require_local_test_dsn: bool = False,
    formal_resolver: Callable[[str, str, int | None], dict[str, Any]] | None = None,
) -> PgConnSpec | None:
    """Resolve CLI flags + env into a PgConnSpec with strict formal vs PG_DSN mutual exclusion."""
    env_map = os.environ if env is None else env
    formal_target = bool(getattr(args, "formal_target", False))
    formal_instance = getattr(args, "formal_instance", None)
    formal_db = getattr(args, "formal_db", None)
    formal_proxy_port = getattr(args, "formal_proxy_port", None)

    if formal_target:
        if explicit_dsn and explicit_dsn.strip():
            raise RuntimeError("REFUSED: cannot combine --formal-target with an explicit PG DSN")
        assert_formal_target_args(formal_instance, formal_db, formal_proxy_port)
        assert_formal_env_clean(env_map)
        resolver = formal_resolver or resolve_formal_connection
        ck = validate_formal_connect_kwargs(resolver(formal_instance, formal_db, formal_proxy_port))
        return PgConnSpec(
            mode="formal",
            dsn="",
            connect_kwargs=ck,
            secrets=(str(ck["password"]),),
        )

    if formal_instance is not None or formal_db is not None or formal_proxy_port is not None:
        raise RuntimeError(
            "REFUSED: --formal-instance/--formal-db/--formal-proxy-port require --formal-target"
        )

    dsn = (
        explicit_dsn
        if explicit_dsn is not None
        else (env_map.get("PG_DSN") or env_map.get("CLOUDSQL_TEST_PG_DSN") or "")
    ).strip()
    if not dsn:
        if require_connection:
            raise RuntimeError(
                "REFUSED: PG_DSN or CLOUDSQL_TEST_PG_DSN env var required (or pass --formal-target flags)"
            )
        return None
    if require_local_test_dsn:
        assert_safe_local_test_dsn(dsn)
    return PgConnSpec(mode="dsn", dsn=dsn, connect_kwargs=None, secrets=tuple(_extract_dsn_secrets(dsn)))
