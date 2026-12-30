#!/usr/bin/env python3
"""Card #972: Formal Cloud SQL Stage 1 SQL Application, Login Grant, & Readback CLI.

Source SPEC: `output/cloudsql-admin-tool-20261226/SPEC.md` §2.

Subcommands:
  - `plan`           : List exact allowlisted SQL files in hardcoded apply order + SHA-256 (0 DB calls).
  - `check`          : Execute entire batch in ONE transaction and ROLLBACK; report per-file outcome.
  - `apply`          : Execute entire batch in ONE transaction and COMMIT; requires `--execute` and `--expected-sha`.
  - `reindex`        : Rebuild hardcoded allowlisted index (`learning.idx_s12_replay_reward_evidence_v1`)
                       with `REINDEX INDEX CONCURRENTLY` outside any tx; lists residual invalid indexes on failure.
  - `enable-pgaudit` : Run `CREATE EXTENSION IF NOT EXISTS pgaudit` and verify `pgaudit.log` includes `role` & `ddl`.
  - `grant-logins`   : Resolve controller & pipeline Cloud SQL IAM DB logins at runtime (never hardcoded or printed),
                       verify both exist as LOGIN roles, and `GRANT sv_controller` to both.
  - `readback`       : Strictly read-only JSON receipt checking all 5 mandatory security/integrity invariants;
                       exits non-zero if ANY invariant fails.

Security & Hygiene Invariants:
  - Uses shared `formal_pg_conn.py` (`--formal-target --formal-instance --formal-db --formal-proxy-port`).
  - Strict mutual exclusion between formal flags and `PG_DSN` / `CLOUDSQL_TEST_PG_DSN` / libpq env vars.
  - Zero project IDs, SA emails, hostnames, passwords, or DSNs in stdout, stderr, receipts, or exceptions.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Any, Iterable, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_REPO_ROOT = SCRIPT_DIR.parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import formal_pg_conn as fpc  # noqa: E402

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_REFUSED = 2

LEDGER_SCHEMA = "sv_mirror"
LEDGER_TABLE = "applied_sql_v1"
# Session/transaction advisory lock shared with pg_migrate.py, so the two runners never write at the same time.
PG_MIGRATE_ADVISORY_LOCK_KEY = 740020261227

ALLOWLIST_EXACT_FILES: frozenset[str] = frozenset(
    {
        "roles.sql",
        "roles_cd_74.sql",
        "pg_mirror_schema.sql",
        "grants_stage1.sql",
        "alter_triggers_search_path_stage1.sql",
    }
)
ALLOWLIST_MIGRATIONS_PREFIX = "pg_migrations/"
REPEATABLE_FILES: frozenset[str] = frozenset({"roles.sql", "roles_cd_74.sql", "grants_stage1.sql"})

# Card #74 added two `-- pg-migrate:` header lines to three files that production had already applied on
# 2026-12-26. Pin the exact (recorded, current) SHA pair so the ledger keeps matching; any other edit still drifts.
HEADER_ONLY_SHA_ALIASES: dict[str, tuple[str, str]] = {
    "pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql": (
        "4d3448088f3a826aadb27d56dcfba12d040f4075c2a2fedf5e8b1e48dddea8eb",
        "73544d73e1f3390c90e6c7cdd12f5a4bf582a32793faceed64e6f31db5d01e10",
    ),
    "pg_migrations/learning/0086_l4_opb_arm_replay_v2_signal_date_index.sql": (
        "962ef8288f56115c62cee33286896165ee6166524fe727b9f81902e09044c6fa",
        "146f8f0ebb2a6dc8fbc0c0ccd374cafa6bd54a2d57b925796fc7f4303fa48b90",
    ),
    "pg_migrations/learning/0088_l4_opb_arm_replay_runs_context_identity.sql": (
        "d5c4577b1f305e8936547073b6e2028241335d5eaa6a36bd01cd069de409e9e5",
        "dea7de2de718b36a94ec1f6ca325bfcaa33fc5b09e27d86110fce499f5c1e68c",
    ),
}

LEDGER_VALID_STATUSES: tuple[str, ...] = ("running", "applied", "failed", "baseline")
LEDGER_SELECT_ONLY_ROLES: tuple[str, ...] = (
    "sv_trade",
    "sv_worker_bg",
    "sv_controller",
    "sv_readonly",
    "sv_cd_check",
)

# SPEC §2 line 28: hardcoded canonical apply order
DEFAULT_APPLY_ORDER: tuple[str, ...] = (
    "pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql",
    "pg_migrations/learning/0086_l4_opb_arm_replay_v2_signal_date_index.sql",
    "pg_migrations/learning/0088_l4_opb_arm_replay_runs_context_identity.sql",
    "pg_mirror_schema.sql",
    "alter_triggers_search_path_stage1.sql",
    "grants_stage1.sql",
)

# SPEC §2: hardcoded REINDEX allowlist
REINDEX_INDEX_ALLOWLIST: tuple[str, ...] = (
    "learning.idx_s12_replay_reward_evidence_v1",
)

# Expected role specs matching scripts/cloudsql/roles.sql + grants_stage1.sql
EXPECTED_ROLES: dict[str, dict[str, Any]] = {
    "sv_trade": {"rolconnlimit": 25, "rolcanlogin": False},
    "sv_worker_bg": {"rolconnlimit": 15, "rolcanlogin": False},
    "sv_controller": {"rolconnlimit": 20, "rolcanlogin": False},
    "sv_readonly": {"rolconnlimit": 5, "rolcanlogin": False},
}

# Card #978 (R7 / F10): Dedicated Worker roles permitted to be enabled for LOGIN via worker_path.py.
WORKER_LOGIN_ROLE_ALLOWLIST: frozenset[str] = frozenset({"sv_trade", "sv_worker_bg"})

OTHER_DOMAIN_SCHEMAS: tuple[str, ...] = (
    "core",
    "market",
    "ops",
    "paper",
    "research",
    "execution",
)

SA_PREFIXES: dict[str, str] = {
    "controller": "stockvision-ml-controller",
    "pipeline": "stockvision-pipeline",
}

ADMIN_ROLE_NAMES: frozenset[str] = frozenset(
    {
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

_SHA_HEX_RE = re.compile(r"^[0-9a-fA-F]{7,40}$")
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SAFE_ROLE_LOGIN_RE = re.compile(r"^[A-Za-z0-9._@+-]{1,128}$")

# SPEC §2 readback: 3 sample evaluations each for sqlite_datetime and sqlite_date (incl. Taiwan midnight!)
SV_COMPAT_DATETIME_SAMPLES: tuple[tuple[str, str | None, str, str], ...] = (
    ("tw_midnight_plus_8h", "+8 hours", "2026-12-24 16:00:00", "2026-12-25 00:00:00"),
    ("exact_second_no_drift", None, "2026-12-22 10:00:00", "2026-12-22 10:00:00"),
    ("subsecond_clamp_999ms", None, "2026-12-10 00:00:59.9996", "2026-12-10 00:00:59"),
)

SV_COMPAT_DATE_SAMPLES: tuple[tuple[str, str, str | None, str], ...] = (
    ("tw_midnight_date", "2026-12-24 16:00:00", "+8 hours", "2026-12-25"),
    ("tw_offset_utc_date", "2026-12-10T00:00:00+08:00", None, "2026-12-09"),
    ("midnight_exact_date", "2026-12-25 00:00:00", None, "2026-12-25"),
)


class ApplySqlError(RuntimeError):
    """Fail-closed error for apply_formal_sql operations."""

    def __init__(
        self,
        message: str,
        *,
        exit_code: int = EXIT_REFUSED,
        receipt: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.exit_code = exit_code
        self.receipt = receipt


def _utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _q_ident(ident: str) -> str:
    if not _SAFE_IDENT_RE.fullmatch(ident):
        raise ApplySqlError(f"REFUSED: unsafe SQL identifier {ident!r}")
    return f'"{ident}"'


def _q_role_login(role: str) -> str:
    if not _SAFE_ROLE_LOGIN_RE.fullmatch(role) or '"' in role or "'" in role or ";" in role:
        raise ApplySqlError("REFUSED: invalid database login role format")
    return f'"{role}"'


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def ledger_sha_matches(filename: str, recorded_sha: str, current_sha: str) -> bool:
    """True iff the ledger SHA is the current file SHA, or the pinned pre-header SHA of that same file."""
    return recorded_sha == current_sha or HEADER_ONLY_SHA_ALIASES.get(filename) == (recorded_sha, current_sha)


def _atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + f".tmp.{os.getpid()}")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


# ---------------------------------------------------------------------------
# Allowlist, Canonical Order & Git Verification
# ---------------------------------------------------------------------------
def is_allowlisted_relpath(rel_path: str) -> bool:
    """Return True iff rel_path (relative to scripts/cloudsql/) is strictly in the SPEC §2 allowlist."""
    norm = rel_path.replace("\\", "/").strip()
    if not norm or norm.startswith("/") or ".." in Path(norm).parts:
        return False
    if not norm.endswith(".sql"):
        return False
    if norm in ALLOWLIST_EXACT_FILES:
        return True
    if norm.startswith(ALLOWLIST_MIGRATIONS_PREFIX) and len(norm) > len(ALLOWLIST_MIGRATIONS_PREFIX):
        return True
    return False


def _canonical_sort_key(rel_path: str) -> tuple[int, int, str]:
    full_order = ("roles.sql",) + DEFAULT_APPLY_ORDER
    if rel_path in full_order:
        return (0, full_order.index(rel_path), rel_path)
    if rel_path.startswith("pg_migrations/sv_compat/"):
        return (1, 0, rel_path)
    if rel_path.startswith("pg_migrations/learning/"):
        return (1, 1, rel_path)
    return (2, 0, rel_path)


def resolve_target_files(
    *,
    repo_root: Path,
    include_roles: bool = False,
    explicit_files: Sequence[str] | None = None,
) -> list[dict[str, Any]]:
    """Resolve target SQL files in strict hardcoded order, validating allowlist & filesystem bounds."""
    cloudsql_dir = (repo_root / "scripts" / "cloudsql").resolve()
    if explicit_files:
        raw_list = [f.strip().replace("\\", "/") for f in explicit_files if f.strip()]
        if not raw_list:
            raise ApplySqlError("REFUSED: --files resolved to an empty list")
        # Deduplicate while preserving canonical order
        unique_rels = sorted(set(raw_list), key=_canonical_sort_key)
    else:
        unique_rels = list(("roles.sql",) + DEFAULT_APPLY_ORDER if include_roles else DEFAULT_APPLY_ORDER)

    resolved: list[dict[str, Any]] = []
    for rel in unique_rels:
        if not is_allowlisted_relpath(rel):
            raise ApplySqlError(
                f"REFUSED: file {rel!r} is NOT in the SPEC §2 allowlist "
                "(roles.sql, pg_mirror_schema.sql, grants_stage1.sql, alter_triggers_search_path_stage1.sql, pg_migrations/**)"
            )
        abs_path = (cloudsql_dir / rel).resolve()
        try:
            abs_path.relative_to(cloudsql_dir)
        except ValueError:
            raise ApplySqlError(f"REFUSED: file {rel!r} escapes scripts/cloudsql/ directory") from None
        if not abs_path.is_file():
            raise ApplySqlError(f"REFUSED: allowlisted SQL file missing on disk: scripts/cloudsql/{rel}")
        resolved.append(
            {
                "filename": rel,
                "repo_relpath": f"scripts/cloudsql/{rel}",
                "abs_path": abs_path,
                "sha256": _sha256_file(abs_path),
                "repeatable": rel in REPEATABLE_FILES,
            }
        )
    return resolved


def _run_git(repo_root: Path, args: list[str]) -> tuple[int, str, str]:
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), *args],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ApplySqlError(f"REFUSED: git invocation failed ({type(exc).__name__})") from None
    return proc.returncode, (proc.stdout or "").strip(), (proc.stderr or "").strip()


def verify_git_invariants(
    *,
    repo_root: Path,
    files: Sequence[dict[str, Any]],
    expected_sha: str | None = None,
    require_expected_sha: bool = False,
    enforce_clean: bool = True,
) -> dict[str, Any]:
    """Verify git HEAD matches --expected-sha, every target file is tracked, and 0 uncommitted changes."""
    rc, head_sha, _ = _run_git(repo_root, ["rev-parse", "HEAD"])
    if rc != 0 or not re.fullmatch(r"[0-9a-fA-F]{40}", head_sha):
        raise ApplySqlError("REFUSED: unable to resolve git HEAD in repository")
    head_sha = head_sha.lower()

    if require_expected_sha and not (expected_sha or "").strip():
        raise ApplySqlError("REFUSED: --expected-sha <main sha> is required for apply")

    sha_matched: bool | None = None
    if expected_sha is not None and expected_sha.strip():
        exp = expected_sha.strip().lower()
        if not _SHA_HEX_RE.fullmatch(exp):
            raise ApplySqlError(f"REFUSED: --expected-sha must be a 7-40 hex git SHA, got {expected_sha!r}")
        if len(exp) == 40:
            matched = head_sha == exp
        else:
            rc_rev, full_rev, _ = _run_git(repo_root, ["rev-parse", "--verify", f"{exp}^{{commit}}"])
            matched = (rc_rev == 0) and (full_rev.lower() == head_sha) and head_sha.startswith(exp)
        if not matched:
            raise ApplySqlError(
                f"REFUSED: git HEAD ({head_sha[:12]}) does not match --expected-sha ({exp[:12]})"
            )
        sha_matched = True

    untracked: list[str] = []
    dirty: list[str] = []
    for item in files:
        rpath = item["repo_relpath"]
        rc_ls, _, _ = _run_git(repo_root, ["ls-files", "--error-unmatch", "--", rpath])
        if rc_ls != 0:
            untracked.append(item["filename"])
            continue
        rc_st, st_out, _ = _run_git(repo_root, ["status", "--porcelain", "--", rpath])
        if rc_st != 0 or st_out:
            dirty.append(item["filename"])

    if enforce_clean:
        if untracked:
            raise ApplySqlError(f"REFUSED: target SQL file(s) not tracked in git: {untracked}")
        if dirty:
            raise ApplySqlError(f"REFUSED: target SQL file(s) have uncommitted git modifications: {dirty}")

    return {
        "git_head": head_sha,
        "expected_sha_matched": sha_matched,
        "all_tracked": len(untracked) == 0,
        "all_clean": len(dirty) == 0,
        "untracked_files": untracked,
        "dirty_files": dirty,
    }


# ---------------------------------------------------------------------------
# Ledger Helpers (sv_mirror.applied_sql_v1, SELECT-only for runtime & sv_cd_check)
# ---------------------------------------------------------------------------
def _fetch_existing_ledger(cur: Any) -> dict[str, dict[str, Any]]:
    cur.execute(
        """
        SELECT column_name
          FROM information_schema.columns
         WHERE table_schema = %s AND table_name = %s
         ORDER BY ordinal_position
        """,
        (LEDGER_SCHEMA, LEDGER_TABLE),
    )
    existing_cols = [str(r[0]) for r in cur.fetchall()]
    if not existing_cols:
        # information_schema hides tables the role cannot read; an unreadable ledger is NOT an empty ledger.
        cur.execute(
            "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = %s AND c.relname = %s",
            (LEDGER_SCHEMA, LEDGER_TABLE),
        )
        if cur.fetchone() is not None:
            raise ApplySqlError(
                f"REFUSED: {LEDGER_SCHEMA}.{LEDGER_TABLE} exists but this role cannot read it",
                exit_code=EXIT_REFUSED,
            )
        return {}
    col_set = set(existing_cols)
    q_schema = _q_ident(LEDGER_SCHEMA)
    q_table = _q_ident(LEDGER_TABLE)
    extra_cols = ("status", "kind", "git_sha", "run_id", "started_at", "finished_at", "error_code")
    select_exprs = ["filename", "sha256", "applied_at"] + [
        (c if c in col_set else ("'applied'::text" if c == "status" else "NULL::text"))
        for c in extra_cols
    ]
    cur.execute(f"SELECT {', '.join(select_exprs)} FROM {q_schema}.{q_table}")
    out: dict[str, dict[str, Any]] = {}
    for row in cur.fetchall():
        fname = str(row[0])
        out[fname] = {
            "sha256": str(row[1]),
            "applied_at": str(row[2]),
            "status": str(row[3]) if row[3] is not None else "applied",
            "kind": str(row[4]) if row[4] is not None else None,
            "git_sha": str(row[5]) if row[5] is not None else None,
            "run_id": str(row[6]) if row[6] is not None else None,
            "started_at": str(row[7]) if row[7] is not None else None,
            "finished_at": str(row[8]) if row[8] is not None else None,
            "error_code": str(row[9]) if row[9] is not None else None,
        }
    return out


def _ensure_ledger_and_select_only_grant(cur: Any) -> None:
    """Create or extend sv_mirror.applied_sql_v1 in-place and enforce SELECT-only grants for runtime roles."""
    q_schema = _q_ident(LEDGER_SCHEMA)
    q_table = _q_ident(LEDGER_TABLE)
    # Check pg_namespace before CREATE SCHEMA so least-privilege `sv_owner` (no DB-level CREATE)
    # never fails with InsufficientPrivilege when sv_mirror already exists.
    cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (LEDGER_SCHEMA,))
    if cur.fetchone() is None:
        cur.execute(f"CREATE SCHEMA {q_schema}")
    cur.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {q_schema}.{q_table} (
          filename TEXT PRIMARY KEY,
          sha256 TEXT NOT NULL,
          applied_at TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'applied' CHECK (status IN ('running', 'applied', 'failed', 'baseline')),
          kind TEXT,
          git_sha TEXT,
          run_id TEXT,
          started_at TEXT,
          finished_at TEXT,
          error_code TEXT
        )
        """
    )
    # In-place idempotent extension for pre-Card-#74 3-column installations (SPEC §3 #5-6)
    cur.execute(
        """
        SELECT column_name, is_nullable, column_default
          FROM information_schema.columns
         WHERE table_schema = %s AND table_name = %s
        """,
        (LEDGER_SCHEMA, LEDGER_TABLE),
    )
    existing_cols = {str(r[0]): (str(r[1]).upper() == "YES", r[2]) for r in cur.fetchall()}
    if "status" not in existing_cols:
        cur.execute(f"ALTER TABLE {q_schema}.{q_table} ADD COLUMN status TEXT")
        cur.execute(f"UPDATE {q_schema}.{q_table} SET status = 'applied' WHERE status IS NULL")
        cur.execute(f"ALTER TABLE {q_schema}.{q_table} ALTER COLUMN status SET DEFAULT 'applied'")
        cur.execute(f"ALTER TABLE {q_schema}.{q_table} ALTER COLUMN status SET NOT NULL")
    else:
        st_nullable, st_default = existing_cols["status"]
        if st_nullable or st_default is None:
            cur.execute(f"UPDATE {q_schema}.{q_table} SET status = 'applied' WHERE status IS NULL")
            cur.execute(f"ALTER TABLE {q_schema}.{q_table} ALTER COLUMN status SET DEFAULT 'applied'")
            cur.execute(f"ALTER TABLE {q_schema}.{q_table} ALTER COLUMN status SET NOT NULL")
    for col in ("kind", "git_sha", "run_id", "started_at", "finished_at", "error_code"):
        if col not in existing_cols:
            cur.execute(f"ALTER TABLE {q_schema}.{q_table} ADD COLUMN {col} TEXT")
    cur.execute(
        """
        SELECT 1
          FROM pg_constraint con
          JOIN pg_class c ON c.oid = con.conrelid
          JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = %s
           AND c.relname = %s
           AND con.contype = 'c'
           AND pg_get_constraintdef(con.oid) LIKE '%%status%%running%%applied%%failed%%baseline%%'
        """,
        (LEDGER_SCHEMA, LEDGER_TABLE),
    )
    if cur.fetchone() is None:
        cur.execute(
            f"""
            ALTER TABLE {q_schema}.{q_table}
              ADD CONSTRAINT applied_sql_v1_status_check
              CHECK (status IN ('running', 'applied', 'failed', 'baseline'))
            """
        )

    cur.execute(f"REVOKE ALL ON TABLE {q_schema}.{q_table} FROM PUBLIC")
    for role in LEDGER_SELECT_ONLY_ROLES:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,))
        if cur.fetchone() is not None:
            q_role = _q_ident(role)
            cur.execute(f"REVOKE ALL ON TABLE {q_schema}.{q_table} FROM {q_role}")
            cur.execute(f"GRANT SELECT ON TABLE {q_schema}.{q_table} TO {q_role}")


def _upsert_ledger_row(
    cur: Any,
    *,
    filename: str,
    sha256: str,
    applied_at: str,
    status: str = "applied",
    kind: str | None = None,
    git_sha: str | None = None,
    run_id: str | None = None,
    started_at: str | None = None,
    finished_at: str | None = None,
    error_code: str | None = None,
) -> None:
    if status not in LEDGER_VALID_STATUSES:
        raise ApplySqlError(f"REFUSED: invalid ledger status {status!r}")
    q_schema = _q_ident(LEDGER_SCHEMA)
    q_table = _q_ident(LEDGER_TABLE)
    cur.execute(
        f"""
        INSERT INTO {q_schema}.{q_table}
          (filename, sha256, applied_at, status, kind, git_sha, run_id, started_at, finished_at, error_code)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (filename) DO UPDATE
          SET sha256 = EXCLUDED.sha256,
              applied_at = EXCLUDED.applied_at,
              status = EXCLUDED.status,
              kind = EXCLUDED.kind,
              git_sha = EXCLUDED.git_sha,
              run_id = EXCLUDED.run_id,
              started_at = EXCLUDED.started_at,
              finished_at = EXCLUDED.finished_at,
              error_code = EXCLUDED.error_code
        """,
        (filename, sha256, applied_at, status, kind, git_sha, run_id, started_at, finished_at, error_code),
    )


def _query_invalid_indexes(cur: Any) -> list[str]:
    cur.execute(
        """
        SELECT n.nspname, c.relname
          FROM pg_index i
          JOIN pg_class c ON c.oid = i.indexrelid
          JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE NOT i.indisvalid
         ORDER BY n.nspname, c.relname
        """
    )
    return [f"{r[0]}.{r[1]}" for r in cur.fetchall()]


# Public reusable aliases for scripts/cloudsql/pg_migrate.py (SPEC §10: zero duplication)
sha256_file = _sha256_file
fetch_ledger = _fetch_existing_ledger
ensure_ledger_table = _ensure_ledger_and_select_only_grant
upsert_ledger_row = _upsert_ledger_row
query_invalid_indexes = _query_invalid_indexes
utc_now_iso = _utc_now_iso
q_ident = _q_ident
atomic_write_json = _atomic_write_json


# ---------------------------------------------------------------------------
# Runtime Service Account DB Login Resolution (NEVER hardcoded, NEVER printed)
# ---------------------------------------------------------------------------
def resolve_sa_db_logins(
    conn: Any,
    *,
    is_formal: bool,
    controller_login_override: str | None = None,
    pipeline_login_override: str | None = None,
) -> tuple[dict[str, str], tuple[str, ...]]:
    """Resolve controller & pipeline DB login names at runtime.

    Returns `(logins_map, secrets_to_redact)`.
    - Formal mode: derives `<sa-prefix>@<active-gcloud-project>.iam` strictly from runtime `gcloud`
      (overrides are REFUSED).
    - Local test mode: uses explicit overrides if provided, else discovers unique `<sa-prefix>@%.iam`
      roles from `pg_roles` (fails closed on 0 or >1 match).
    """
    if is_formal:
        if controller_login_override is not None or pipeline_login_override is not None:
            raise ApplySqlError(
                "REFUSED: --controller-login/--pipeline-login overrides are forbidden in --formal-target mode"
            )
        project = fpc.run_gcloud_capture(["config", "get-value", "project"], "config get-value project").strip()
        if not project or project == "(unset)":
            raise ApplySqlError(
                "REFUSED: unable to resolve active GCP project from gcloud config at runtime"
            )
        logins = {label: f"{prefix}@{project}.iam" for label, prefix in SA_PREFIXES.items()}
        secrets: list[str] = [project]
        for login in logins.values():
            secrets.append(login)
            secrets.append(f"{login}.gserviceaccount.com")
        return logins, tuple(secrets)

    logins = {}
    overrides = {
        "controller": controller_login_override,
        "pipeline": pipeline_login_override,
    }
    with conn.cursor() as cur:
        for label, prefix in SA_PREFIXES.items():
            ov = (overrides[label] or "").strip()
            if ov:
                _q_role_login(ov)
                logins[label] = ov
                continue
            cur.execute(
                "SELECT rolname FROM pg_roles WHERE rolname LIKE %s ORDER BY rolname",
                (f"{prefix}@%.iam",),
            )
            matches = [str(r[0]) for r in cur.fetchall()]
            if len(matches) != 1:
                raise ApplySqlError(
                    f"REFUSED: expected exactly 1 database login role for {label!r}, found {len(matches)}"
                )
            logins[label] = matches[0]

    secrets = []
    for login in logins.values():
        secrets.append(login)
        if "@" in login:
            domain_part = login.split("@", 1)[1]
            if domain_part.endswith(".iam"):
                proj_part = domain_part[:-4]
                if proj_part:
                    secrets.append(proj_part)
        secrets.append(f"{login}.gserviceaccount.com")
    return logins, tuple(secrets)


# ---------------------------------------------------------------------------
# Subcommand Implementations
# ---------------------------------------------------------------------------
def cmd_plan(
    *,
    repo_root: Path,
    include_roles: bool = False,
    explicit_files: Sequence[str] | None = None,
    expected_sha: str | None = None,
) -> dict[str, Any]:
    files = resolve_target_files(
        repo_root=repo_root,
        include_roles=include_roles,
        explicit_files=explicit_files,
    )
    git_info = verify_git_invariants(
        repo_root=repo_root,
        files=files,
        expected_sha=expected_sha,
        require_expected_sha=False,
        enforce_clean=False,
    )
    return {
        "command": "plan",
        "status": "PLAN_OK",
        "git": git_info,
        "files": [
            {
                "order": idx,
                "filename": item["filename"],
                "sha256": item["sha256"],
                "repeatable": item["repeatable"],
            }
            for idx, item in enumerate(files, 1)
        ],
        "post_sql_step": "grant-logins",
    }


# ---------------------------------------------------------------------------
# CR r1 F3: Shared Structural Verification (runs inside check/apply tx AND readback)
# ---------------------------------------------------------------------------
_EXPECTED_TABLE_STRUCTURES: dict[tuple[str, str], dict[str, Any]] = {
    (LEDGER_SCHEMA, "applied_flush_v1"): {
        "columns": {
            "flush_id": ("text", False),
            "source": ("text", False),
            "entry_count": ("integer", False),
            "d1_changes": ("integer", False),
            "pg_changes": ("integer", False),
            "mismatch_count": ("integer", False),
            "applied_at": ("text", False),
        },
        "pk": ("flush_id",),
        "check_tokens": (
            ("entry_count", ">= 0"),
            ("d1_changes", ">= 0"),
            ("pg_changes", ">= 0"),
            ("mismatch_count", ">= 0"),
        ),
    },
    (LEDGER_SCHEMA, "reconcile_queue_v1"): {
        "columns": {
            "id": ("bigint", False),
            "table_name": ("text", False),
            "key_json": ("text", True),
            "reason": ("text", False),
            "enqueued_at": ("text", False),
            "state": ("text", False),
        },
        "pk": ("id",),
        "check_tokens": (
            ("state", "pending", "reconciled", "ignored", "needs_weekend_reload"),
        ),
    },
    (LEDGER_SCHEMA, "parity_runs_v1"): {
        "columns": {
            "run_id": ("text", False),
            "run_date": ("text", False),
            "table_name": ("text", False),
            "level": ("text", False),
            "metrics_json": ("text", False),
            "diff_count": ("integer", False),
            "status": ("text", False),
        },
        "pk": ("run_id", "table_name", "level"),
        "check_tokens": (
            ("level", "L0", "L1", "L2", "weekly"),
            ("diff_count", ">= 0"),
            ("status", "ok", "diff", "error", "skipped"),
        ),
    },
    (LEDGER_SCHEMA, LEDGER_TABLE): {
        "columns": {
            "filename": ("text", False),
            "sha256": ("text", False),
            "applied_at": ("text", False),
            "status": ("text", False),
            "kind": ("text", True),
            "git_sha": ("text", True),
            "run_id": ("text", True),
            "started_at": ("text", True),
            "finished_at": ("text", True),
            "error_code": ("text", True),
        },
        "pk": ("filename",),
        "check_tokens": (
            ("status", "running", "applied", "failed", "baseline"),
        ),
    },
}

_EXPECTED_INDEX_STRUCTURES: dict[tuple[str, str], dict[str, Any]] = {
    ("learning", "idx_l4_opb_arm_replay_v2_signal_date"): {
        "table": "l4_opb_arm_replay_v2",
        "columns": ["signal_date", "context_identity"],
        "group": "0086",
    },
    ("learning", "idx_l4_opb_arm_replay_runs_v1_context_finished"): {
        "table": "l4_opb_arm_replay_runs_v1",
        "columns": ["business_date", "context_identity", "finished_at"],
        "group": "0088",
    },
    (LEDGER_SCHEMA, "idx_sv_mirror_applied_flush_v1_applied_at"): {
        "table": "applied_flush_v1",
        "columns": ["applied_at"],
        "group": "mirror",
    },
    (LEDGER_SCHEMA, "idx_sv_mirror_reconcile_queue_v1_state_enqueued"): {
        "table": "reconcile_queue_v1",
        "columns": ["state", "enqueued_at"],
        "group": "mirror",
    },
    (LEDGER_SCHEMA, "idx_sv_mirror_parity_runs_v1_date"): {
        "table": "parity_runs_v1",
        "columns": ["run_date", "table_name"],
        "group": "mirror",
    },
}

SV_COMPAT_0001_FILENAME = "pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql"
LEARNING_0086_FILENAME = "pg_migrations/learning/0086_l4_opb_arm_replay_v2_signal_date_index.sql"
LEARNING_0088_FILENAME = "pg_migrations/learning/0088_l4_opb_arm_replay_runs_context_identity.sql"
E2E_TEMP_SCHEMA_NAME = "sv_mirror_e2e"


def verify_stage1_schema_structure(
    cur: Any,
    *,
    check_mirror: bool = True,
    check_0086: bool = True,
    check_0088: bool = True,
) -> tuple[dict[str, Any], list[str]]:
    """Verify exact columns, types, NOT NULL, PK, CHECKs, defaults, and ordered valid indexes (CR r1 F3)."""
    failures: list[str] = []
    report: dict[str, Any] = {"tables": {}, "columns": {}, "indexes": {}}

    if check_mirror:
        for (sch, tbl), spec in _EXPECTED_TABLE_STRUCTURES.items():
            cur.execute(
                """
                SELECT column_name, data_type, is_nullable, column_default
                  FROM information_schema.columns
                 WHERE table_schema = %s AND table_name = %s
                 ORDER BY ordinal_position
                """,
                (sch, tbl),
            )
            actual_cols = {
                str(cname): (str(dtype).lower(), str(isnull).upper() == "YES", cdef)
                for cname, dtype, isnull, cdef in cur.fetchall()
            }
            tkey = f"{sch}.{tbl}"
            if not actual_cols:
                failures.append(f"structure_table_missing:{tkey}")
                report["tables"][tkey] = {"exists": False}
                continue

            missing_cols = sorted(set(spec["columns"]) - set(actual_cols))
            extra_cols = sorted(set(actual_cols) - set(spec["columns"]))
            col_mismatches: list[str] = []
            for cname, (exp_type, exp_nullable) in spec["columns"].items():
                if cname not in actual_cols:
                    continue
                act_type, act_nullable, _ = actual_cols[cname]
                if act_type != exp_type:
                    col_mismatches.append(f"{cname}:type={act_type}!={exp_type}")
                if act_nullable != exp_nullable:
                    col_mismatches.append(f"{cname}:nullable={act_nullable}!={exp_nullable}")
            if missing_cols:
                failures.append(f"structure_columns_missing:{tkey}:{','.join(missing_cols)}")
            if extra_cols:
                failures.append(f"structure_columns_extra:{tkey}:{','.join(extra_cols)}")
            for cm in col_mismatches:
                failures.append(f"structure_column_mismatch:{tkey}:{cm}")

            # Ordered primary key check
            cur.execute(
                """
                SELECT ARRAY(
                         SELECT a.attname
                           FROM unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
                           JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum
                          ORDER BY k.ord
                       )
                  FROM pg_constraint con
                  JOIN pg_class c ON c.oid = con.conrelid
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = %s AND c.relname = %s AND con.contype = 'p'
                """,
                (sch, tbl),
            )
            pk_row = cur.fetchone()
            actual_pk = tuple(str(x) for x in pk_row[0]) if (pk_row and pk_row[0]) else ()
            if actual_pk != spec["pk"]:
                failures.append(f"structure_pk_mismatch:{tkey}:actual={list(actual_pk)}:expected={list(spec['pk'])}")

            # CHECK constraint definitions
            cur.execute(
                """
                SELECT pg_get_constraintdef(con.oid)
                  FROM pg_constraint con
                  JOIN pg_class c ON c.oid = con.conrelid
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = %s AND c.relname = %s AND con.contype = 'c'
                 ORDER BY con.conname
                """,
                (sch, tbl),
            )
            check_defs = [str(r[0]) for r in cur.fetchall()]
            missing_checks: list[str] = []
            for req_tokens in spec["check_tokens"]:
                if not any(all(tok in cdef for tok in req_tokens) for cdef in check_defs):
                    missing_checks.append("+".join(req_tokens))
                    failures.append(f"structure_check_missing:{tkey}:{'+'.join(req_tokens)}")

            report["tables"][tkey] = {
                "exists": True,
                "pk": list(actual_pk),
                "missing_columns": missing_cols,
                "extra_columns": extra_cols,
                "column_mismatches": col_mismatches,
                "missing_checks": missing_checks,
            }

    # 0088 column check: learning.l4_opb_arm_replay_runs_v1.context_identity (TEXT NOT NULL DEFAULT '')
    if check_0088:
        cur.execute(
            """
            SELECT data_type, is_nullable, column_default
              FROM information_schema.columns
             WHERE table_schema = 'learning'
               AND table_name = 'l4_opb_arm_replay_runs_v1'
               AND column_name = 'context_identity'
            """
        )
        crow = cur.fetchone()
        ckey = "learning.l4_opb_arm_replay_runs_v1.context_identity"
        if crow is None:
            failures.append(f"structure_column_missing:{ckey}")
            report["columns"][ckey] = {"exists": False}
        else:
            c_dtype = str(crow[0]).lower()
            c_nullable = str(crow[1]).upper() == "YES"
            c_default = "" if crow[2] is None else str(crow[2]).strip()
            default_ok = c_default in ("''::text", "''")
            if c_dtype != "text":
                failures.append(f"structure_column_mismatch:{ckey}:type={c_dtype}!=text")
            if c_nullable:
                failures.append(f"structure_column_mismatch:{ckey}:nullable=true!=false")
            if not default_ok:
                failures.append(f"structure_column_mismatch:{ckey}:default={c_default!r}!='''::text'")
            report["columns"][ckey] = {
                "exists": True,
                "data_type": c_dtype,
                "is_nullable": c_nullable,
                "column_default": c_default,
                "default_ok": default_ok,
            }

    # Ordered index & indisvalid checks for 0086, 0088, and sv_mirror
    enabled_groups: set[str] = set()
    if check_mirror:
        enabled_groups.add("mirror")
    if check_0086:
        enabled_groups.add("0086")
    if check_0088:
        enabled_groups.add("0088")

    for (sch, idx_name), ispec in _EXPECTED_INDEX_STRUCTURES.items():
        if ispec["group"] not in enabled_groups:
            continue
        ikey = f"{sch}.{idx_name}"
        cur.execute(
            """
            SELECT t.relname,
                   i.indisvalid,
                   ARRAY(
                     SELECT a.attname
                       FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
                       LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                      ORDER BY k.ord
                   )
              FROM pg_index i
              JOIN pg_class c ON c.oid = i.indexrelid
              JOIN pg_class t ON t.oid = i.indrelid
              JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = %s AND c.relname = %s
            """,
            (sch, idx_name),
        )
        irow = cur.fetchone()
        if irow is None:
            failures.append(f"structure_index_missing:{ikey}")
            report["indexes"][ikey] = {"exists": False}
            continue
        act_tbl = str(irow[0])
        act_valid = bool(irow[1])
        act_cols = [str(x) for x in (irow[2] or [])]
        if act_tbl != ispec["table"]:
            failures.append(f"structure_index_table_mismatch:{ikey}:{act_tbl}!={ispec['table']}")
        if not act_valid:
            failures.append(f"structure_index_invalid:{ikey}")
        if act_cols != ispec["columns"]:
            failures.append(f"structure_index_columns_mismatch:{ikey}:actual={act_cols}:expected={ispec['columns']}")
        report["indexes"][ikey] = {
            "exists": True,
            "table": act_tbl,
            "indisvalid": act_valid,
            "columns": act_cols,
        }

    return report, failures


def _validate_reapply_files(reapply_files: Sequence[str] | None) -> frozenset[str]:
    """CR r1 S1: Validate --reapply entries strictly belong to REPEATABLE_FILES (grants_stage1.sql, roles.sql)."""
    if not reapply_files:
        return frozenset()
    out: set[str] = set()
    for raw in reapply_files:
        for part in str(raw).split(","):
            norm = part.strip().replace("\\", "/")
            if not norm:
                continue
            if norm not in REPEATABLE_FILES:
                raise ApplySqlError(
                    f"REFUSED: --reapply only permits repeatable files {sorted(REPEATABLE_FILES)}, got {norm!r}",
                    exit_code=EXIT_REFUSED,
                )
            out.add(norm)
    return frozenset(out)


def _execute_batch(
    pg_spec: fpc.PgConnSpec,
    *,
    repo_root: Path,
    files: Sequence[dict[str, Any]],
    commit: bool,
    git_info: dict[str, Any],
    reapply_files: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    """Execute the entire SQL batch inside ONE transaction; commit iff commit=True, else ALWAYS ROLLBACK."""
    cmd_name = "apply" if commit else "check"
    per_file: list[dict[str, Any]] = []
    now_iso = _utc_now_iso()
    file_names = {item["filename"] for item in files}
    structure_report: dict[str, Any] = {}

    def _build_receipt(*, ok: bool, error_msg: str | None = None) -> dict[str, Any]:
        applied_0001 = any(
            r.get("filename") == SV_COMPAT_0001_FILENAME
            and r.get("action") in ("applied", "reapplied", "would_apply", "would_reapply")
            for r in per_file
        )
        rec: dict[str, Any] = {
            "command": cmd_name,
            "status": ("APPLY_OK" if commit else "CHECK_OK") if ok else ("APPLY_FAIL" if commit else "CHECK_FAIL"),
            "committed": commit and ok,
            "rolled_back": (not commit) or (not ok),
            "target_mode": pg_spec.mode,
            "git": git_info,
            "ledger_table": f"{LEDGER_SCHEMA}.{LEDGER_TABLE}",
            "results": per_file,
            "structure_check": structure_report,
            "next_required": ["reindex"] if (ok and applied_0001) else [],
        }
        if error_msg is not None:
            rec["error"] = error_msg
        return rec

    conn = pg_spec.open_connection(autocommit=False)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_xact_lock(%s)", (PG_MIGRATE_ADVISORY_LOCK_KEY,))
            if not (cur.fetchone() or [False])[0]:
                err_msg = "REFUSED: pg_migrate_busy: another migration runner holds the advisory lock"
                raise ApplySqlError(
                    err_msg, exit_code=EXIT_REFUSED, receipt=_build_receipt(ok=False, error_msg=err_msg)
                )
            existing = _fetch_existing_ledger(cur)
            to_record: list[tuple[str, str]] = []

            for item in files:
                fname = item["filename"]
                sha = item["sha256"]
                repeatable = bool(item["repeatable"])
                prev = existing.get(fname)
                forced_reapply = fname in reapply_files

                if prev is not None:
                    if prev.get("status") in ("running", "failed"):
                        err_msg = f"REFUSED: {fname!r} is recorded as {prev['status']} by pg_migrate.py; finish it there first"
                        raise ApplySqlError(
                            err_msg,
                            exit_code=EXIT_REFUSED,
                            receipt=_build_receipt(ok=False, error_msg=err_msg),
                        )
                    sha_same = ledger_sha_matches(fname, prev["sha256"], sha)
                    if sha_same and not forced_reapply:
                        per_file.append(
                            {
                                "filename": fname,
                                "sha256": sha,
                                "status": "ok",
                                "action": "skipped" if commit else "would_skip",
                                "reason": "already_applied_same_sha",
                            }
                        )
                        continue
                    if not sha_same and not repeatable:
                        per_file.append(
                            {
                                "filename": fname,
                                "sha256": sha,
                                "recorded_sha256": prev["sha256"],
                                "status": "rejected",
                                "action": "rejected_sha_mismatch",
                                "reason": "non_repeatable_file_sha_changed",
                            }
                        )
                        err_msg = (
                            f"REFUSED: {fname!r} was already applied with a different SHA-256 "
                            "(non-repeatable SQL file modification rejected)"
                        )
                        raise ApplySqlError(
                            err_msg,
                            exit_code=EXIT_REFUSED,
                            receipt=_build_receipt(ok=False, error_msg=err_msg),
                        )
                    action_label = "reapplied" if commit else "would_reapply"
                else:
                    action_label = "applied" if commit else "would_apply"

                # Card #978 (R7 / F10): Refuse applying/reapplying roles.sql if any Worker role
                # already has rolcanlogin=true, because roles.sql resets all 4 roles to NOLOGIN
                # and would immediately sever live Worker Hyperdrive connections.
                if fname == "roles.sql":
                    cur.execute(
                        """
                        SELECT rolname
                          FROM pg_roles
                         WHERE rolname = ANY(%s)
                           AND rolcanlogin = true
                         ORDER BY rolname
                        """,
                        (sorted(WORKER_LOGIN_ROLE_ALLOWLIST),),
                    )
                    active_worker_logins = [str(r[0]) for r in (cur.fetchall() or [])]
                    if active_worker_logins:
                        err_msg = (
                            f"REFUSED: cannot apply/reapply 'roles.sql' while Worker role(s) "
                            f"{active_worker_logins} have rolcanlogin=true (roles.sql enforces NOLOGIN "
                            "on all 4 roles and would sever active Worker connections; revoke Worker "
                            "login intentionally via worker_path.py close --disable-worker-login first)"
                        )
                        per_file.append(
                            {
                                "filename": fname,
                                "sha256": sha,
                                "status": "rejected",
                                "action": "rejected_active_worker_login",
                                "active_worker_login_roles": active_worker_logins,
                                "reason": "worker_role_login_active",
                            }
                        )
                        raise ApplySqlError(
                            err_msg,
                            exit_code=EXIT_REFUSED,
                            receipt=_build_receipt(ok=False, error_msg=err_msg),
                        )

                sql_text = item["abs_path"].read_text(encoding="utf-8")
                try:
                    cur.execute(sql_text)
                except Exception as exc:
                    safe_err = fpc.format_safe_pg_error(exc, dsn=pg_spec.dsn, secrets=pg_spec.secrets)
                    per_file.append(
                        {
                            "filename": fname,
                            "sha256": sha,
                            "status": "error",
                            "action": "failed",
                            "error": safe_err,
                        }
                    )
                    err_msg = f"SQL execution failed on {fname!r}: {safe_err}"
                    raise ApplySqlError(
                        err_msg,
                        exit_code=EXIT_ERROR,
                        receipt=_build_receipt(ok=False, error_msg=err_msg),
                    ) from None

                to_record.append((fname, sha))
                entry_out: dict[str, Any] = {
                    "filename": fname,
                    "sha256": sha,
                    "status": "ok",
                    "action": action_label,
                }
                if forced_reapply and prev is not None and prev["sha256"] == sha:
                    entry_out["reason"] = "forced_reapply"
                per_file.append(entry_out)

            _ensure_ledger_and_select_only_grant(cur)
            for fname, sha in to_record:
                _upsert_ledger_row(cur, filename=fname, sha256=sha, applied_at=now_iso)

            # CR r1 F3: Structural verification INSIDE the same tx before COMMIT/ROLLBACK!
            check_mirror = "pg_mirror_schema.sql" in file_names
            check_0086 = LEARNING_0086_FILENAME in file_names
            check_0088 = LEARNING_0088_FILENAME in file_names
            if check_mirror or check_0086 or check_0088:
                structure_report, struct_failures = verify_stage1_schema_structure(
                    cur,
                    check_mirror=check_mirror,
                    check_0086=check_0086,
                    check_0088=check_0088,
                )
                if struct_failures:
                    err_msg = f"STRUCTURE_CHECK_FAILED: {'; '.join(struct_failures)}"
                    raise ApplySqlError(
                        err_msg,
                        exit_code=EXIT_ERROR,
                        receipt=_build_receipt(ok=False, error_msg=err_msg),
                    )

        if commit:
            conn.commit()
        else:
            conn.rollback()
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        if not commit:
            try:
                conn.rollback()
            except Exception:
                pass
        try:
            conn.close()
        except Exception:
            pass

    return _build_receipt(ok=True)


def cmd_check(
    pg_spec: fpc.PgConnSpec,
    *,
    repo_root: Path,
    include_roles: bool = False,
    explicit_files: Sequence[str] | None = None,
    expected_sha: str | None = None,
    reapply_files: Sequence[str] | None = None,
) -> dict[str, Any]:
    reapply_set = _validate_reapply_files(reapply_files)
    if "roles.sql" in reapply_set and explicit_files is None:
        include_roles = True
    files = resolve_target_files(
        repo_root=repo_root,
        include_roles=include_roles,
        explicit_files=explicit_files,
    )
    git_info = verify_git_invariants(
        repo_root=repo_root,
        files=files,
        expected_sha=expected_sha,
        require_expected_sha=False,
        enforce_clean=True,
    )
    return _execute_batch(
        pg_spec,
        repo_root=repo_root,
        files=files,
        commit=False,
        git_info=git_info,
        reapply_files=reapply_set,
    )


def cmd_apply(
    pg_spec: fpc.PgConnSpec,
    *,
    repo_root: Path,
    execute: bool,
    expected_sha: str | None,
    include_roles: bool = False,
    explicit_files: Sequence[str] | None = None,
    reapply_files: Sequence[str] | None = None,
) -> dict[str, Any]:
    if not execute:
        raise ApplySqlError("REFUSED: apply requires --execute", exit_code=EXIT_REFUSED)
    if not (expected_sha or "").strip():
        raise ApplySqlError("REFUSED: apply requires --expected-sha <main sha>", exit_code=EXIT_REFUSED)
    reapply_set = _validate_reapply_files(reapply_files)
    if "roles.sql" in reapply_set and explicit_files is None:
        include_roles = True
    files = resolve_target_files(
        repo_root=repo_root,
        include_roles=include_roles,
        explicit_files=explicit_files,
    )
    git_info = verify_git_invariants(
        repo_root=repo_root,
        files=files,
        expected_sha=expected_sha,
        require_expected_sha=True,
        enforce_clean=True,
    )
    return _execute_batch(
        pg_spec,
        repo_root=repo_root,
        files=files,
        commit=True,
        git_info=git_info,
        reapply_files=reapply_set,
    )


def cmd_reindex(
    pg_spec: fpc.PgConnSpec,
    *,
    index_name: str,
    execute: bool,
    dry_run: bool = False,
) -> dict[str, Any]:
    if index_name not in REINDEX_INDEX_ALLOWLIST:
        raise ApplySqlError(
            f"REFUSED: index {index_name!r} is not in hardcoded allowlist {list(REINDEX_INDEX_ALLOWLIST)}",
            exit_code=EXIT_REFUSED,
        )
    schema_name, idx_only = index_name.split(".", 1)
    q_schema = _q_ident(schema_name)
    q_idx = _q_ident(idx_only)

    if dry_run:
        return {
            "command": "reindex",
            "status": "DRY_RUN",
            "index": index_name,
            "sql": f"REINDEX INDEX CONCURRENTLY {q_schema}.{q_idx}",
        }
    if not execute:
        raise ApplySqlError("REFUSED: reindex requires --execute (or pass --dry-run)", exit_code=EXIT_REFUSED)

    conn = pg_spec.open_connection(autocommit=True)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT i.indisvalid
                  FROM pg_index i
                  JOIN pg_class c ON c.oid = i.indexrelid
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = %s AND c.relname = %s
                """,
                (schema_name, idx_only),
            )
            if cur.fetchone() is None:
                invalid = _query_invalid_indexes(cur)
                raise ApplySqlError(
                    f"REINDEX_FAILED: allowlisted index {index_name!r} not found; invalid_indexes={invalid}",
                    exit_code=EXIT_ERROR,
                )
            try:
                cur.execute(f"REINDEX INDEX CONCURRENTLY {q_schema}.{q_idx}")
            except Exception as exc:
                safe_err = fpc.format_safe_pg_error(exc, dsn=pg_spec.dsn, secrets=pg_spec.secrets)
                invalid = _query_invalid_indexes(cur)
                raise ApplySqlError(
                    f"REINDEX_FAILED: {safe_err}; residual_invalid_indexes={invalid}",
                    exit_code=EXIT_ERROR,
                ) from None

            invalid = _query_invalid_indexes(cur)
            if invalid:
                raise ApplySqlError(
                    f"REINDEX_FAILED: residual invalid index(es) detected after reindex: {invalid}",
                    exit_code=EXIT_ERROR,
                )
        return {
            "command": "reindex",
            "status": "REINDEX_OK",
            "index": index_name,
            "invalid_indexes_count": 0,
            "invalid_indexes": [],
        }
    finally:
        try:
            conn.close()
        except Exception:
            pass


def cmd_enable_pgaudit(
    pg_spec: fpc.PgConnSpec,
    *,
    execute: bool,
    dry_run: bool = False,
) -> dict[str, Any]:
    if dry_run:
        return {
            "command": "enable-pgaudit",
            "status": "DRY_RUN",
            "sql": "CREATE EXTENSION IF NOT EXISTS pgaudit",
            "required_pgaudit_log_classes": ["ddl", "role"],
        }
    if not execute:
        raise ApplySqlError(
            "REFUSED: enable-pgaudit requires --execute (or pass --dry-run)",
            exit_code=EXIT_REFUSED,
        )

    conn = pg_spec.open_connection(autocommit=True)
    try:
        with conn.cursor() as cur:
            try:
                cur.execute("CREATE EXTENSION IF NOT EXISTS pgaudit")
            except Exception as exc:
                safe_err = fpc.format_safe_pg_error(exc, dsn=pg_spec.dsn, secrets=pg_spec.secrets)
                raise ApplySqlError(f"ENABLE_PGAUDIT_FAILED: {safe_err}", exit_code=EXIT_ERROR) from None

            cur.execute("SELECT current_setting('pgaudit.log', true)")
            row = cur.fetchone()
            raw_setting = str(row[0] or "").strip() if row and row[0] is not None else ""
            tokens = {t.strip().lower() for t in raw_setting.split(",") if t.strip()}
            required = {"role", "ddl"}
            missing = sorted(required - tokens)
            if missing:
                raise ApplySqlError(
                    f"PGAUDIT_READBACK_FAIL: pgaudit.log={raw_setting!r} missing required class(es) {missing}",
                    exit_code=EXIT_ERROR,
                )
        return {
            "command": "enable-pgaudit",
            "status": "PGAUDIT_OK",
            "extension": "pgaudit",
            "pgaudit_log": raw_setting,
            "verified_classes": sorted(tokens & required),
        }
    finally:
        try:
            conn.close()
        except Exception:
            pass


def cmd_grant_logins(
    pg_spec: fpc.PgConnSpec,
    *,
    execute: bool,
    dry_run: bool = False,
    controller_login_override: str | None = None,
    pipeline_login_override: str | None = None,
) -> tuple[dict[str, Any], tuple[str, ...]]:
    if not execute and not dry_run:
        raise ApplySqlError(
            "REFUSED: grant-logins requires --execute (or pass --dry-run)",
            exit_code=EXIT_REFUSED,
        )

    extra_secrets: tuple[str, ...] = ()
    conn = pg_spec.open_connection(autocommit=False)
    try:
        logins, extra_secrets = resolve_sa_db_logins(
            conn,
            is_formal=pg_spec.is_formal,
            controller_login_override=controller_login_override,
            pipeline_login_override=pipeline_login_override,
        )
        all_secrets = pg_spec.secrets + extra_secrets
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'sv_controller'")
            if cur.fetchone() is None:
                raise ApplySqlError("REFUSED: role sv_controller does not exist (apply roles.sql first)")

            for label in ("controller", "pipeline"):
                role_name = logins[label]
                cur.execute("SELECT rolcanlogin FROM pg_roles WHERE rolname = %s", (role_name,))
                rrow = cur.fetchone()
                if rrow is None:
                    raise ApplySqlError(
                        f"REFUSED: database login for {label!r} does not exist "
                        "(create via gcloud sql users create --type=cloud_iam_service_account first)"
                    )
                if not bool(rrow[0]):
                    raise ApplySqlError(f"REFUSED: database role for {label!r} has rolcanlogin=false")

            if dry_run:
                conn.rollback()
                return (
                    {
                        "command": "grant-logins",
                        "status": "DRY_RUN",
                        "logins": {"controller": "exists", "pipeline": "exists"},
                    },
                    extra_secrets,
                )

            for label in ("controller", "pipeline"):
                role_ident = _q_role_login(logins[label])
                try:
                    cur.execute(f"GRANT sv_controller TO {role_ident}")
                except Exception as exc:
                    safe_err = fpc.format_safe_pg_error(exc, dsn=pg_spec.dsn, secrets=all_secrets)
                    raise ApplySqlError(f"GRANT_LOGINS_FAILED ({label}): {safe_err}", exit_code=EXIT_ERROR) from None

            # Fail-closed readback inside the same transaction before committing
            for label in ("controller", "pipeline"):
                cur.execute("SELECT pg_has_role(%s, 'sv_controller', 'MEMBER')", (logins[label],))
                ok_row = cur.fetchone()
                if not ok_row or not bool(ok_row[0]):
                    raise ApplySqlError(
                        f"GRANT_LOGINS_READBACK_FAIL: {label!r} is not a member of sv_controller",
                        exit_code=EXIT_ERROR,
                    )
        conn.commit()
        return (
            {
                "command": "grant-logins",
                "status": "GRANT_LOGINS_OK",
                "logins": {"controller": "ok", "pipeline": "ok"},
            },
            extra_secrets,
        )
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _is_privileged_role(
    rolname: str,
    rolsuper: bool,
    rolcreatedb: bool,
    rolcreaterole: bool,
    rolbypassrls: bool,
) -> bool:
    low = rolname.lower()
    if rolsuper or rolcreatedb or rolcreaterole or rolbypassrls:
        return True
    if low in ADMIN_ROLE_NAMES:
        return True
    if "admin" in low or "superuser" in low:
        return True
    return False


def _validate_worker_login_role(worker_login_role: str | None) -> str | None:
    """Card #978 (R7 / F10): Validate optional --worker-login-role for readback strictly."""
    if worker_login_role is None:
        return None
    cleaned = worker_login_role.strip()
    if not cleaned:
        return None
    if cleaned not in WORKER_LOGIN_ROLE_ALLOWLIST:
        raise ApplySqlError(
            f"REFUSED: --worker-login-role must be one of {sorted(WORKER_LOGIN_ROLE_ALLOWLIST)}, "
            f"got {cleaned!r}",
            exit_code=EXIT_REFUSED,
        )
    return cleaned


def cmd_readback(
    pg_spec: fpc.PgConnSpec,
    *,
    controller_login_override: str | None = None,
    pipeline_login_override: str | None = None,
    worker_login_role: str | None = None,
) -> tuple[dict[str, Any], tuple[str, ...]]:
    """Strictly read-only verification of all 5 SPEC §2 security & integrity invariants."""
    allowed_worker_login = _validate_worker_login_role(worker_login_role)
    extra_secrets: tuple[str, ...] = ()
    failures: list[str] = []

    conn = pg_spec.open_connection(autocommit=False)
    try:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")

        logins, extra_secrets = resolve_sa_db_logins(
            conn,
            is_formal=pg_spec.is_formal,
            controller_login_override=controller_login_override,
            pipeline_login_override=pipeline_login_override,
        )

        with conn.cursor() as cur:
            # ---------------------------------------------------------------
            # Check 1: 4 roles attributes & connection limits
            # ---------------------------------------------------------------
            cur.execute(
                """
                SELECT rolname, rolsuper, rolcreatedb, rolcreaterole,
                       rolbypassrls, rolcanlogin, rolconnlimit, rolconfig
                  FROM pg_roles
                 WHERE rolname = ANY(%s)
                 ORDER BY rolname
                """,
                (sorted(EXPECTED_ROLES.keys()),),
            )
            roles_out: dict[str, dict[str, Any]] = {}
            for rname, rsuper, rcdb, rcr, rbyp, rlogin, rlim, rcfg in cur.fetchall():
                roles_out[str(rname)] = {
                    "rolsuper": bool(rsuper),
                    "rolcreatedb": bool(rcdb),
                    "rolcreaterole": bool(rcr),
                    "rolbypassrls": bool(rbyp),
                    "rolcanlogin": bool(rlogin),
                    "rolconnlimit": int(rlim),
                    "rolconfig": sorted(str(x) for x in (rcfg or [])),
                }
            for rname, exp in sorted(EXPECTED_ROLES.items()):
                info = roles_out.get(rname)
                if info is None:
                    failures.append(f"role_missing:{rname}")
                    continue
                for bool_attr in ("rolsuper", "rolcreatedb", "rolcreaterole", "rolbypassrls"):
                    if info[bool_attr]:
                        failures.append(f"role_attr_violation:{rname}:{bool_attr}=true")
                expected_can_login = True if (allowed_worker_login is not None and rname == allowed_worker_login) else bool(exp["rolcanlogin"])
                if info["rolcanlogin"] != expected_can_login:
                    failures.append(f"role_attr_violation:{rname}:rolcanlogin={info['rolcanlogin']}")
                if info["rolconnlimit"] != exp["rolconnlimit"]:
                    failures.append(
                        f"role_connlimit_mismatch:{rname}:{info['rolconnlimit']}!={exp['rolconnlimit']}"
                    )

            # ---------------------------------------------------------------
            # Check 2: sv_controller privilege matrix, ownership, TRUNCATE, REVOKE invariants
            # ---------------------------------------------------------------
            cur.execute(
                """
                SELECT count(*)
                  FROM pg_class c
                  JOIN pg_roles r ON r.oid = c.relowner
                 WHERE r.rolname = 'sv_controller'
                   AND c.relkind IN ('r', 'p', 'v', 'm')
                """
            )
            owned_tables_count = int(cur.fetchone()[0])
            if owned_tables_count != 0:
                failures.append(f"sv_controller_owns_tables:{owned_tables_count}")

            cur.execute(
                """
                SELECT count(*)
                  FROM pg_namespace n
                  JOIN pg_roles r ON r.oid = n.nspowner
                 WHERE r.rolname = 'sv_controller'
                """
            )
            owned_schemas_count = int(cur.fetchone()[0])
            if owned_schemas_count != 0:
                failures.append(f"sv_controller_owns_schemas:{owned_schemas_count}")

            # PUBLIC & schema-level REVOKE invariants (grants_stage1.sql S-D)
            cur.execute("SELECT current_database()")
            cur_db = str(cur.fetchone()[0])
            cur.execute(
                """
                SELECT has_database_privilege('public', %s, 'CONNECT') AS public_db_connect,
                       has_schema_privilege('public', 'public', 'CREATE') AS public_public_create,
                       has_schema_privilege('public', 'learning', 'USAGE') AS public_learning_usage,
                       has_schema_privilege('public', 'learning', 'CREATE') AS public_learning_create,
                       has_schema_privilege('public', 'sv_mirror', 'USAGE') AS public_mirror_usage,
                       has_schema_privilege('public', 'sv_mirror', 'CREATE') AS public_mirror_create,
                       has_schema_privilege('sv_controller', 'learning', 'USAGE') AS ctrl_learning_usage,
                       has_schema_privilege('sv_controller', 'learning', 'CREATE') AS ctrl_learning_create,
                       has_schema_privilege('sv_controller', 'sv_mirror', 'USAGE') AS ctrl_mirror_usage,
                       has_schema_privilege('sv_controller', 'sv_mirror', 'CREATE') AS ctrl_mirror_create,
                       has_schema_privilege('sv_controller', 'public', 'CREATE') AS ctrl_public_create,
                       has_database_privilege('sv_controller', %s, 'CONNECT') AS ctrl_db_connect
                """,
                (cur_db, cur_db),
            )
            priv_row = cur.fetchone()
            revoke_checks = {
                "public_db_connect": bool(priv_row[0]),
                "public_public_create": bool(priv_row[1]),
                "public_learning_usage": bool(priv_row[2]),
                "public_learning_create": bool(priv_row[3]),
                "public_mirror_usage": bool(priv_row[4]),
                "public_mirror_create": bool(priv_row[5]),
                "ctrl_learning_usage": bool(priv_row[6]),
                "ctrl_learning_create": bool(priv_row[7]),
                "ctrl_mirror_usage": bool(priv_row[8]),
                "ctrl_mirror_create": bool(priv_row[9]),
                "ctrl_public_create": bool(priv_row[10]),
                "ctrl_db_connect": bool(priv_row[11]),
            }
            for k in (
                "public_db_connect",
                "public_public_create",
                "public_learning_usage",
                "public_learning_create",
                "public_mirror_usage",
                "public_mirror_create",
                "ctrl_learning_create",
                "ctrl_mirror_create",
                "ctrl_public_create",
            ):
                if revoke_checks[k]:
                    failures.append(f"revoke_invariant_failed:{k}=true")
            for k in ("ctrl_learning_usage", "ctrl_mirror_usage", "ctrl_db_connect"):
                if not revoke_checks[k]:
                    failures.append(f"schema_usage_missing:{k}=false")

            # Per-table privileges on learning and sv_mirror
            table_privs: dict[str, dict[str, dict[str, bool]]] = {"learning": {}, "sv_mirror": {}}
            any_can_truncate = False
            for sch in ("learning", "sv_mirror"):
                cur.execute(
                    """
                    SELECT c.relname,
                           has_table_privilege('sv_controller', c.oid, 'SELECT'),
                           has_table_privilege('sv_controller', c.oid, 'INSERT'),
                           has_table_privilege('sv_controller', c.oid, 'UPDATE'),
                           has_table_privilege('sv_controller', c.oid, 'DELETE'),
                           has_table_privilege('sv_controller', c.oid, 'TRUNCATE'),
                           has_table_privilege('sv_controller', c.oid, 'TRIGGER'),
                           has_table_privilege('sv_controller', c.oid, 'REFERENCES')
                      FROM pg_class c
                      JOIN pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = %s
                       AND c.relkind IN ('r', 'p')
                     ORDER BY c.relname
                    """,
                    (sch,),
                )
                rows = cur.fetchall()
                if not rows:
                    failures.append(f"schema_has_no_tables:{sch}")
                for tname, p_sel, p_ins, p_upd, p_del, p_trc, p_trg, p_ref in rows:
                    tkey = str(tname)
                    entry = {
                        "SELECT": bool(p_sel),
                        "INSERT": bool(p_ins),
                        "UPDATE": bool(p_upd),
                        "DELETE": bool(p_del),
                        "TRUNCATE": bool(p_trc),
                        "TRIGGER": bool(p_trg),
                        "REFERENCES": bool(p_ref),
                    }
                    table_privs[sch][tkey] = entry
                    if entry["TRUNCATE"]:
                        any_can_truncate = True
                        failures.append(f"sv_controller_can_truncate:{sch}.{tkey}")
                    if entry["TRIGGER"]:
                        failures.append(f"sv_controller_has_trigger_priv:{sch}.{tkey}")
                    if entry["REFERENCES"]:
                        failures.append(f"sv_controller_has_references_priv:{sch}.{tkey}")

                    if sch == LEDGER_SCHEMA and tkey == LEDGER_TABLE:
                        if not entry["SELECT"]:
                            failures.append(f"ledger_missing_select:{sch}.{tkey}")
                        for wpriv in ("INSERT", "UPDATE", "DELETE"):
                            if entry[wpriv]:
                                failures.append(f"ledger_must_be_select_only:{sch}.{tkey}:{wpriv}")
                    else:
                        for dml_priv in ("SELECT", "INSERT", "UPDATE", "DELETE"):
                            if not entry[dml_priv]:
                                failures.append(f"missing_dml_priv:{sch}.{tkey}:{dml_priv}")
            if LEDGER_TABLE not in table_privs["sv_mirror"]:
                failures.append(f"ledger_table_missing:{LEDGER_SCHEMA}.{LEDGER_TABLE}")

            # Other 6 domain schemas: MUST have 0 privileges for sv_controller
            other_schemas_out: dict[str, dict[str, Any]] = {}
            for dom in OTHER_DOMAIN_SCHEMAS:
                cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (dom,))
                exists = cur.fetchone() is not None
                if not exists:
                    other_schemas_out[dom] = {"exists": False, "schema_privs": 0, "table_privs": 0}
                    continue
                cur.execute(
                    """
                    SELECT has_schema_privilege('sv_controller', %s, 'USAGE'),
                           has_schema_privilege('sv_controller', %s, 'CREATE')
                    """,
                    (dom, dom),
                )
                s_use, s_crt = cur.fetchone()
                schema_priv_count = int(bool(s_use)) + int(bool(s_crt))
                cur.execute(
                    """
                    SELECT c.relname,
                           has_table_privilege('sv_controller', c.oid, 'SELECT'),
                           has_table_privilege('sv_controller', c.oid, 'INSERT'),
                           has_table_privilege('sv_controller', c.oid, 'UPDATE'),
                           has_table_privilege('sv_controller', c.oid, 'DELETE'),
                           has_table_privilege('sv_controller', c.oid, 'TRUNCATE'),
                           has_table_privilege('sv_controller', c.oid, 'TRIGGER'),
                           has_table_privilege('sv_controller', c.oid, 'REFERENCES')
                      FROM pg_class c
                      JOIN pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = %s AND c.relkind IN ('r', 'p')
                     ORDER BY c.relname
                    """,
                    (dom,),
                )
                tbl_priv_hits = 0
                for row in cur.fetchall():
                    hits = sum(1 for v in row[1:] if bool(v))
                    if hits > 0:
                        tbl_priv_hits += hits
                        failures.append(f"other_schema_table_priv_nonzero:{dom}.{row[0]}:{hits}")
                if schema_priv_count > 0:
                    failures.append(f"other_schema_priv_nonzero:{dom}:{schema_priv_count}")
                other_schemas_out[dom] = {
                    "exists": True,
                    "schema_privs": schema_priv_count,
                    "table_privs": tbl_priv_hits,
                }

            # ---------------------------------------------------------------
            # Check 3: Both service accounts (exists, member of sv_controller, NOT member of any admin role)
            # Output ONLY redacted status {"controller": "ok", "pipeline": "ok"} — NEVER print account names!
            # ---------------------------------------------------------------
            sa_status: dict[str, str] = {}
            for label in ("controller", "pipeline"):
                login = logins[label]
                cur.execute(
                    """
                    SELECT oid, rolsuper, rolcreatedb, rolcreaterole, rolbypassrls, rolcanlogin
                      FROM pg_roles
                     WHERE rolname = %s
                    """,
                    (login,),
                )
                rrow = cur.fetchone()
                if rrow is None:
                    sa_status[label] = "missing"
                    failures.append(f"service_account_missing:{label}")
                    continue
                role_oid, rsuper, rcdb, rcr, rbyp, rlogin = rrow
                label_ok = True
                if not bool(rlogin):
                    label_ok = False
                    failures.append(f"service_account_nologin:{label}")
                if bool(rsuper) or bool(rcdb) or bool(rcr) or bool(rbyp):
                    label_ok = False
                    failures.append(f"service_account_privileged_attr:{label}")

                cur.execute("SELECT pg_has_role(%s, 'sv_controller', 'MEMBER')", (login,))
                is_ctrl_member = bool((cur.fetchone() or [False])[0])
                if not is_ctrl_member:
                    label_ok = False
                    failures.append(f"service_account_not_sv_controller_member:{label}")

                # Transitive role membership walk via pg_auth_members
                cur.execute(
                    """
                    WITH RECURSIVE role_tree AS (
                      SELECT m.roleid
                        FROM pg_auth_members m
                       WHERE m.member = %s
                      UNION
                      SELECT m.roleid
                        FROM pg_auth_members m
                        JOIN role_tree rt ON m.member = rt.roleid
                    )
                    SELECT r.rolname, r.rolsuper, r.rolcreatedb, r.rolcreaterole, r.rolbypassrls
                      FROM role_tree rt
                      JOIN pg_roles r ON r.oid = rt.roleid
                     ORDER BY r.rolname
                    """,
                    (role_oid,),
                )
                for gr_name, gr_sup, gr_cdb, gr_cr, gr_byp in cur.fetchall():
                    if _is_privileged_role(str(gr_name), bool(gr_sup), bool(gr_cdb), bool(gr_cr), bool(gr_byp)):
                        label_ok = False
                        failures.append(f"service_account_admin_membership:{label}")
                        break

                # CR r1 S2: SA logins must NOT be members of sv_trade
                cur.execute("SELECT pg_has_role(%s, 'sv_trade', 'MEMBER')", (login,))
                if bool((cur.fetchone() or [False])[0]):
                    label_ok = False
                    failures.append(f"service_account_sv_trade_membership:{label}")

                # CR r1 S2: Direct grants on SA logins to non-learning / non-sv_mirror schemas MUST be 0
                for dom in OTHER_DOMAIN_SCHEMAS:
                    cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (dom,))
                    if cur.fetchone() is None:
                        continue
                    cur.execute(
                        """
                        SELECT has_schema_privilege(%s, %s, 'USAGE'),
                               has_schema_privilege(%s, %s, 'CREATE')
                        """,
                        (login, dom, login, dom),
                    )
                    sa_use, sa_crt = cur.fetchone()
                    if bool(sa_use) or bool(sa_crt):
                        label_ok = False
                        failures.append(f"service_account_other_schema_priv:{label}:{dom}")
                    cur.execute(
                        """
                        SELECT c.relname
                          FROM pg_class c
                          JOIN pg_namespace n ON n.oid = c.relnamespace
                         WHERE n.nspname = %s AND c.relkind IN ('r', 'p')
                           AND (
                             has_table_privilege(%s, c.oid, 'SELECT')
                             OR has_table_privilege(%s, c.oid, 'INSERT')
                             OR has_table_privilege(%s, c.oid, 'UPDATE')
                             OR has_table_privilege(%s, c.oid, 'DELETE')
                             OR has_table_privilege(%s, c.oid, 'TRUNCATE')
                           )
                         ORDER BY c.relname
                        """,
                        (dom, login, login, login, login, login),
                    )
                    for (bad_tbl,) in cur.fetchall():
                        label_ok = False
                        failures.append(f"service_account_other_table_priv:{label}:{dom}.{bad_tbl}")

                sa_status[label] = "ok" if label_ok else "fail"

            # CR r1 S2: Verify sv_controller search_path & ALTER DEFAULT PRIVILEGES on learning/sv_mirror
            ctrl_cfg = (roles_out.get("sv_controller") or {}).get("rolconfig") or []
            ctrl_search_path_ok = any(
                c.replace(" ", "") == "search_path=learning,sv_mirror" for c in ctrl_cfg
            )
            if not ctrl_search_path_ok:
                failures.append("sv_controller_search_path_mismatch")

            default_privs_out: dict[str, dict[str, Any]] = {}
            for sch in ("learning", "sv_mirror"):
                cur.execute(
                    """
                    SELECT d.defaclacl::text[]
                      FROM pg_default_acl d
                      JOIN pg_namespace n ON n.oid = d.defaclnamespace
                     WHERE n.nspname = %s AND d.defaclobjtype = 'r'
                    """,
                    (sch,),
                )
                acl_entries = [str(item) for row in cur.fetchall() for item in (row[0] or [])]
                has_ctrl_dml = False
                has_bad_ctrl = False
                has_public_acl = False
                for acl in acl_entries:
                    if acl.startswith("="):
                        has_public_acl = True
                    elif acl.startswith("sv_controller="):
                        priv_chars = acl.split("=", 1)[1].split("/", 1)[0]
                        if set(priv_chars) == {"a", "r", "w", "d"}:
                            has_ctrl_dml = True
                        else:
                            has_bad_ctrl = True
                if not has_ctrl_dml or has_bad_ctrl or has_public_acl:
                    failures.append(
                        f"default_privileges_violation:{sch}:ctrl_dml={has_ctrl_dml}:bad_ctrl={has_bad_ctrl}:public={has_public_acl}"
                    )
                default_privs_out[sch] = {
                    "sv_controller_dml_only": has_ctrl_dml and not has_bad_ctrl,
                    "public_absent": not has_public_acl,
                }

            # CR r1 F3: Structural verification of sv_mirror tables, 0088 column/default, 0086/0088 ordered valid indexes
            structure_out, struct_failures = verify_stage1_schema_structure(
                cur,
                check_mirror=True,
                check_0086=True,
                check_0088=True,
            )
            failures.extend(struct_failures)

            # CR r1 F5: Verify temporary E2E schema sv_mirror_e2e does NOT exist
            cur.execute(
                "SELECT 1 FROM information_schema.schemata WHERE schema_name = %s",
                (E2E_TEMP_SCHEMA_NAME,),
            )
            residual_e2e_exists = cur.fetchone() is not None
            if residual_e2e_exists:
                failures.append(f"residual_e2e_schema_present:{E2E_TEMP_SCHEMA_NAME}")

            # PR #922 r2 Suggestion #1 / Card #972 r3: Verify postgres / current admin does NOT hold
            # residual `set_option = true` on `sv_controller` (catches SIGTERM/SIGKILL or failed e2e revoke!).
            cur.execute(
                """
                SELECT mem.rolname AS member,
                       g.rolname AS grantor,
                       m.admin_option,
                       m.inherit_option,
                       m.set_option
                  FROM pg_auth_members m
                  JOIN pg_roles r ON r.oid = m.roleid
                  JOIN pg_roles mem ON mem.oid = m.member
                  JOIN pg_roles g ON g.oid = m.grantor
                 WHERE r.rolname = 'sv_controller'
                   AND mem.rolname IN (current_user, 'postgres')
                   AND m.set_option = true
                 ORDER BY mem.rolname, g.rolname
                """
            )
            residual_admin_set_grants = [
                {
                    "member": str(mem),
                    "grantor": str(grantor),
                    "admin_option": bool(a_opt),
                    "inherit_option": bool(i_opt),
                    "set_option": bool(s_opt),
                }
                for mem, grantor, a_opt, i_opt, s_opt in cur.fetchall()
            ]
            for ginfo in residual_admin_set_grants:
                failures.append(
                    f"admin_residual_set_role_on_sv_controller:{ginfo['member']}:grantor={ginfo['grantor']}"
                )

            # ---------------------------------------------------------------
            # Check 4: sv_compat.sqlite_datetime & sv_compat.sqlite_date (3 samples each + 0 julianday)
            # ---------------------------------------------------------------
            cur.execute(
                """
                SELECT p.proname, position('julianday' in pg_get_functiondef(p.oid))
                  FROM pg_proc p
                  JOIN pg_namespace n ON n.oid = p.pronamespace
                 WHERE n.nspname = 'sv_compat'
                   AND p.proname IN ('sqlite_date', 'sqlite_datetime')
                 ORDER BY p.proname
                """
            )
            fn_defs = {str(r[0]): int(r[1]) for r in cur.fetchall()}
            for fn_name in ("sqlite_date", "sqlite_datetime"):
                if fn_name not in fn_defs:
                    failures.append(f"sv_compat_missing_function:{fn_name}")
                elif fn_defs[fn_name] != 0:
                    failures.append(f"sv_compat_julianday_drift_present:{fn_name}")

            dt_samples_out: list[dict[str, Any]] = []
            for name, modifier, raw_ts, expected in SV_COMPAT_DATETIME_SAMPLES:
                if modifier is None:
                    cur.execute("SELECT sv_compat.sqlite_datetime(%s)", (raw_ts,))
                else:
                    cur.execute("SELECT sv_compat.sqlite_datetime(%s, %s)", (raw_ts, modifier))
                actual = cur.fetchone()[0]
                ok = actual == expected
                if not ok:
                    failures.append(f"sv_compat_datetime_mismatch:{name}:expected={expected!r}:actual={actual!r}")
                dt_samples_out.append(
                    {
                        "case": name,
                        "input": raw_ts,
                        "modifier": modifier,
                        "expected": expected,
                        "actual": actual,
                        "ok": ok,
                    }
                )

            date_samples_out: list[dict[str, Any]] = []
            for name, raw_ts, modifier, expected in SV_COMPAT_DATE_SAMPLES:
                if modifier is None:
                    cur.execute("SELECT sv_compat.sqlite_date(%s)", (raw_ts,))
                else:
                    cur.execute(
                        "SELECT sv_compat.sqlite_date(sv_compat.sqlite_datetime(%s, %s))",
                        (raw_ts, modifier),
                    )
                actual = cur.fetchone()[0]
                ok = actual == expected
                if not ok:
                    failures.append(f"sv_compat_date_mismatch:{name}:expected={expected!r}:actual={actual!r}")
                date_samples_out.append(
                    {
                        "case": name,
                        "input": raw_ts,
                        "modifier": modifier,
                        "expected": expected,
                        "actual": actual,
                        "ok": ok,
                    }
                )

            # ---------------------------------------------------------------
            # Check 5: Invalid indexes count == 0
            # ---------------------------------------------------------------
            invalid_indexes = _query_invalid_indexes(cur)
            if invalid_indexes:
                failures.append(f"invalid_indexes_nonzero:{len(invalid_indexes)}")

        conn.rollback()
    finally:
        try:
            conn.close()
        except Exception:
            pass

    receipt = {
        "command": "readback",
        "status": "READBACK_OK" if not failures else "READBACK_FAIL",
        "target_mode": pg_spec.mode,
        "checked_at": _utc_now_iso(),
        "worker_login_role": allowed_worker_login,
        "checks": {
            "roles": roles_out,
            "sv_controller": {
                "owned_tables_count": owned_tables_count,
                "owned_schemas_count": owned_schemas_count,
                "can_truncate_any_table": any_can_truncate,
                "search_path_ok": ctrl_search_path_ok,
                "default_privileges": default_privs_out,
                "revoke_invariants": revoke_checks,
                "table_privileges": table_privs,
                "other_domain_schemas": other_schemas_out,
            },
            "service_accounts": sa_status,
            "schema_structure": structure_out,
            "residual_e2e_schema_exists": residual_e2e_exists,
            "admin_temp_set_role_grants": {
                "count": len(residual_admin_set_grants),
                "grants": residual_admin_set_grants,
            },
            "sv_compat": {
                "julianday_positions": fn_defs,
                "sqlite_datetime_samples": dt_samples_out,
                "sqlite_date_samples": date_samples_out,
            },
            "invalid_indexes": {
                "count": len(invalid_indexes),
                "indexes": invalid_indexes,
            },
        },
        "failures": failures,
    }
    return receipt, extra_secrets


# ---------------------------------------------------------------------------
# CLI Wiring
# ---------------------------------------------------------------------------
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Card #972: Formal Cloud SQL Stage 1 SQL apply, login grant, reindex, pgaudit & readback CLI."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def _add_common(p: argparse.ArgumentParser) -> None:
        fpc.add_formal_target_args(p)
        p.add_argument("--repo-root", type=Path, default=DEFAULT_REPO_ROOT, help=argparse.SUPPRESS)
        p.add_argument("--out", type=Path, default=None, help="Optional output path for JSON receipt.")

    def _add_batch_opts(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--include-roles",
            action="store_true",
            help="Prepend allowlisted roles.sql before the Stage 1 SQL batch.",
        )
        p.add_argument(
            "--files",
            default=None,
            help="Optional comma-separated allowlisted SQL relative paths under scripts/cloudsql/.",
        )
        p.add_argument("--expected-sha", default=None, help="Expected git HEAD SHA (required for apply).")

    p_plan = sub.add_parser("plan", help="List allowlisted SQL files in hardcoded order + SHA-256 (0 DB calls).")
    _add_common(p_plan)
    _add_batch_opts(p_plan)

    p_check = sub.add_parser("check", help="Execute batch in ONE transaction and ROLLBACK.")
    _add_common(p_check)
    _add_batch_opts(p_check)
    p_check.add_argument(
        "--reapply",
        action="append",
        default=None,
        help=f"Force re-apply of repeatable allowlisted file(s) only ({sorted(REPEATABLE_FILES)}).",
    )

    p_apply = sub.add_parser("apply", help="Execute batch in ONE transaction and COMMIT (requires --execute & --expected-sha).")
    _add_common(p_apply)
    _add_batch_opts(p_apply)
    p_apply.add_argument("--execute", action="store_true", help="Required to commit SQL changes.")
    p_apply.add_argument(
        "--reapply",
        action="append",
        default=None,
        help=f"Force re-apply of repeatable allowlisted file(s) only ({sorted(REPEATABLE_FILES)}).",
    )

    p_reindex = sub.add_parser("reindex", help="Run REINDEX INDEX CONCURRENTLY on allowlisted index outside tx.")
    _add_common(p_reindex)
    p_reindex.add_argument(
        "--index",
        default=REINDEX_INDEX_ALLOWLIST[0],
        help=f"Index to reindex (allowlist: {list(REINDEX_INDEX_ALLOWLIST)}).",
    )
    p_reindex.add_argument("--execute", action="store_true", help="Required to execute REINDEX.")
    p_reindex.add_argument("--dry-run", action="store_true", help="Show allowlisted REINDEX SQL without connecting.")

    p_audit = sub.add_parser("enable-pgaudit", help="Enable pgaudit extension and verify pgaudit.log includes role & ddl.")
    _add_common(p_audit)
    p_audit.add_argument("--execute", action="store_true", help="Required to run CREATE EXTENSION.")
    p_audit.add_argument("--dry-run", action="store_true", help="Show pgaudit check plan without connecting.")

    p_grant = sub.add_parser("grant-logins", help="GRANT sv_controller to controller & pipeline DB logins (names never printed).")
    _add_common(p_grant)
    p_grant.add_argument("--execute", action="store_true", help="Required to execute GRANT.")
    p_grant.add_argument("--dry-run", action="store_true", help="Verify logins exist without mutating.")
    p_grant.add_argument("--controller-login", default=None, help="Local test mode only override (refused in formal mode).")
    p_grant.add_argument("--pipeline-login", default=None, help="Local test mode only override (refused in formal mode).")

    p_rb = sub.add_parser("readback", help="Read-only JSON receipt checking all 5 mandatory invariants.")
    _add_common(p_rb)
    p_rb.add_argument("--controller-login", default=None, help="Local test mode only override (refused in formal mode).")
    p_rb.add_argument("--pipeline-login", default=None, help="Local test mode only override (refused in formal mode).")
    p_rb.add_argument(
        "--worker-login-role",
        default=None,
        help=f"Optional single Worker role permitted to have rolcanlogin=true ({sorted(WORKER_LOGIN_ROLE_ALLOWLIST)}).",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if getattr(args, "out", None) is not None and args.out.exists():
        args.out.unlink()

    dsn_for_redact = ""
    secrets: list[str] = []
    if getattr(args, "controller_login", None):
        secrets.append(str(args.controller_login))
    if getattr(args, "pipeline_login", None):
        secrets.append(str(args.pipeline_login))

    pg_spec: fpc.PgConnSpec | None = None
    try:
        needs_db = args.command != "plan" and not (
            args.command in ("reindex", "enable-pgaudit") and getattr(args, "dry_run", False)
        )
        # Even for plan / dry-run, fail closed if formal flags are mixed with PG_DSN or invalid!
        if fpc.has_any_formal_flag(args):
            if needs_db:
                pg_spec = fpc.resolve_cli_pg_target(args, require_connection=True, require_local_test_dsn=True)
            else:
                if not args.formal_target:
                    raise ApplySqlError("REFUSED: --formal-instance/--formal-db/--formal-proxy-port require --formal-target")
                fpc.assert_formal_target_args(args.formal_instance, args.formal_db, args.formal_proxy_port)
                fpc.assert_formal_env_clean()
        elif needs_db:
            pg_spec = fpc.resolve_cli_pg_target(args, require_connection=True, require_local_test_dsn=True)

        if pg_spec is not None:
            dsn_for_redact = pg_spec.dsn
            secrets.extend(pg_spec.secrets)

        explicit_files = (
            [s.strip() for s in args.files.split(",") if s.strip()]
            if getattr(args, "files", None)
            else None
        )

        if args.command == "plan":
            result = cmd_plan(
                repo_root=args.repo_root,
                include_roles=args.include_roles,
                explicit_files=explicit_files,
                expected_sha=args.expected_sha,
            )
        elif args.command == "check":
            assert pg_spec is not None
            result = cmd_check(
                pg_spec,
                repo_root=args.repo_root,
                include_roles=args.include_roles,
                explicit_files=explicit_files,
                expected_sha=args.expected_sha,
                reapply_files=args.reapply,
            )
        elif args.command == "apply":
            assert pg_spec is not None
            result = cmd_apply(
                pg_spec,
                repo_root=args.repo_root,
                execute=args.execute,
                expected_sha=args.expected_sha,
                include_roles=args.include_roles,
                explicit_files=explicit_files,
                reapply_files=args.reapply,
            )
        elif args.command == "reindex":
            assert pg_spec is not None or args.dry_run
            result = cmd_reindex(
                pg_spec if pg_spec is not None else fpc.PgConnSpec(mode="dsn"),
                index_name=args.index,
                execute=args.execute,
                dry_run=args.dry_run,
            )
        elif args.command == "enable-pgaudit":
            assert pg_spec is not None or args.dry_run
            result = cmd_enable_pgaudit(
                pg_spec if pg_spec is not None else fpc.PgConnSpec(mode="dsn"),
                execute=args.execute,
                dry_run=args.dry_run,
            )
        elif args.command == "grant-logins":
            assert pg_spec is not None
            result, extra_sec = cmd_grant_logins(
                pg_spec,
                execute=args.execute,
                dry_run=args.dry_run,
                controller_login_override=args.controller_login,
                pipeline_login_override=args.pipeline_login,
            )
            secrets.extend(extra_sec)
        elif args.command == "readback":
            assert pg_spec is not None
            result, extra_sec = cmd_readback(
                pg_spec,
                controller_login_override=args.controller_login,
                pipeline_login_override=args.pipeline_login,
                worker_login_role=args.worker_login_role,
            )
            secrets.extend(extra_sec)
        else:  # pragma: no cover
            raise ApplySqlError(f"Unknown command {args.command!r}")

    except ApplySqlError as exc:
        msg = fpc.sanitize_error_text(str(exc), dsn=dsn_for_redact, secrets=secrets)
        # CR r1 S3: On check/apply failure, preserve earlier succeeded files & write --out JSON receipt!
        if exc.receipt is not None:
            redacted_fail = fpc.redact_json_obj(exc.receipt, dsn=dsn_for_redact, secrets=secrets)
            if getattr(args, "out", None) is not None:
                _atomic_write_json(args.out, redacted_fail)
            print(json.dumps(redacted_fail, indent=2, ensure_ascii=False))
        sys.stderr.write(f"APPLY_FORMAL_SQL_FAILED: {msg}\n")
        return exc.exit_code
    except RuntimeError as exc:
        msg = fpc.sanitize_error_text(str(exc), dsn=dsn_for_redact, secrets=secrets)
        sys.stderr.write(f"APPLY_FORMAL_SQL_FAILED: {msg}\n")
        return EXIT_REFUSED
    except Exception as exc:
        msg = fpc.format_safe_pg_error(exc, dsn=dsn_for_redact, secrets=secrets)
        sys.stderr.write(f"APPLY_FORMAL_SQL_FAILED: {msg}\n")
        return EXIT_ERROR
    finally:
        pg_spec = None

    redacted = fpc.redact_json_obj(result, dsn=dsn_for_redact, secrets=secrets)
    if getattr(args, "out", None) is not None:
        _atomic_write_json(args.out, redacted)
    print(json.dumps(redacted, indent=2, ensure_ascii=False))

    if args.command == "readback" and redacted.get("status") != "READBACK_OK":
        return EXIT_ERROR
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
