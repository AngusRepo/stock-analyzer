#!/usr/bin/env python3
"""Card #958 (SA #3 & CR r5 C.1): Strictly Read-Only Formal Cloud SQL Health Check (`prior_day_receipt.json`).

Checks ALL 9 mandatory formal DB health gates (fail-closed -> any unreadable or failed check produces `NO_GO`):
  1. `pg_server_settings`: PG16+, `server_encoding == UTF8`, `TimeZone` in (`UTC`, `Etc/UTC`), non-empty collation
  2. `role_logins`: `sv_trade`, `sv_controller`, `sv_readonly`, `sv_gateway` each have a login (the role itself or a
     member) that connects; `sv_worker_bg` has none (SPEC §5.1 #1)
  3. `migration_manifest_sha`: deterministic SHA-256 of repo `pg_migrations/**/*.sql` matches applied migrations
     in `sv_mirror.applied_sql_v1` with 0 dirty rows and 0 missing files
  4. `catalog_and_indexes`: all indexes across target domains have `indisvalid = true` & `indisready = true`,
     AND tables/columns/constraints/indexes match the logical schema manifest (`pg_catalog_diff`) with 0 diffs
  5. `sv_compat_functions_and_triggers`: `sv_compat` functions present (`p5_cutover_changelog_capture` etc.) and
     all domain triggers & changelog triggers enabled (`tgenabled != 'D'`, 0 untracked tables)
  6. `permission_matrix`: table privileges equal `w4_role_grants_matrix.json` (Card #990) exactly, read-only logins
     default to read-only, no SUPERUSER/ownership, `PUBLIC` has no schema CREATE
  7. `cloudsql_backup_and_pitr`: Cloud SQL `backupConfiguration.enabled == true` AND
     `pointInTimeRecoveryEnabled == true` (via read-only `gcloud sql instances describe`)
  8. `connection_headroom`: active connections strictly `< 50%` of `max_connections`
  9. `autovacuum_enabled`: `SHOW autovacuum` == `'on'`

Produces `prior_day_receipt.json` (`stockvision-p5-prior-day-health-v1`) + paired `prior_day_raw.json` + SHA-256.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import sys
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import p5_common as common  # noqa: E402
import p5_infra_prereqs_probe as infra_probe  # noqa: E402
import pg_catalog_diff as catalog_diff  # noqa: E402

try:
    import psycopg
except ImportError:  # pragma: no cover - offline CI without psycopg
    psycopg = None  # type: ignore[assignment]

SCHEMA_VERSION = "stockvision-p5-prior-day-health-v1"
# SPEC §5.1 #1: sv_worker_bg exists but must not be able to log in. The others are group roles; the login is
# either the group itself or a member of it (login_roles_w4_template.sql).
LOGIN_GROUPS: tuple[str, ...] = ("sv_trade", "sv_controller", "sv_readonly", "sv_gateway")
DORMANT_ROLES: tuple[str, ...] = ("sv_worker_bg",)
APP_ROLES: tuple[str, ...] = LOGIN_GROUPS + DORMANT_ROLES
# Logins that can act as group role `g`. The Cloud SQL admin created the roles, so it is a member of all of them.
LOGIN_ACTS_AS_ROLE_SQL = (
    "l.rolcanlogin AND NOT l.rolsuper AND NOT l.rolcreaterole "
    "AND (pg_has_role(l.oid, g.oid, 'SET') OR pg_has_role(l.oid, g.oid, 'USAGE'))"
)
MIGRATIONS_DIR: Path = SCRIPT_DIR / "pg_migrations"
GRANTS_MATRIX_PATH: Path = SCRIPT_DIR / "w4_role_grants_matrix.json"
# Migration files that have no ledger row when prior-day check runs (runbook Phase 3), and why.
# SA #3 (12/28): Prior-day check allows these absent; pre-unfreeze check MUST require BOTH 0004 and 0005 applied!
MIGRATIONS_WITHOUT_LEDGER_ROW: dict[str, str] = {
    "sv_compat/0005_p5_cutover_changelog_triggers.sql": "installed by p5_export_import; check 5 proves the triggers",
    "sv_compat/0004_retention_autovacuum_tuning.sql": "applied in runbook Phase 5",
}
PRE_UNFREEZE_REQUIRED_MIGRATIONS: tuple[str, ...] = (
    "sv_compat/0004_retention_autovacuum_tuning.sql",
    "sv_compat/0005_p5_cutover_changelog_triggers.sql",
)

# Card #958 CR r7 A2: Exact 6 tables tuned by sv_compat/0004_retention_autovacuum_tuning.sql.
RETENTION_AUTOVACUUM_0004_TABLES: tuple[tuple[str, str], ...] = (
    ("learning", "predictions"),
    ("learning", "strategy_decision_log"),
    ("market", "canonical_broker_rank_daily"),
    ("market", "stock_theme_features"),
    ("market", "theme_signals"),
    ("ops", "screener_funnel_items"),
)
RETENTION_AUTOVACUUM_0004_SCALE_FACTOR = 0.02

# Card #958 CR r7 A2: Non-trivial body markers that MUST exist in the installed 0005 PG functions
# (prevents empty stub functions with matching names from passing).
CHANGELOG_0005_FUNCTION_BODY_MARKERS: dict[str, tuple[str, ...]] = {
    "p5_reject_truncate": ("p5_cutover_truncate_forbidden", "55000", "tg_table_schema", "tg_table_name"),
    "p5_install_table_changelog_triggers": (
        "p5_cutover_changelog_v1",
        "p5_chg_trg_",
        "referencing new table",
        "referencing old table",
        "p5_reject_truncate",
    ),
    "p5_install_cutover_changelog_triggers": ("p5_install_table_changelog_triggers", "pg_class", "pg_namespace"),
}


def _parse_autovacuum_scale_factor(reloptions: Sequence[str] | None) -> float | None:
    for item in reloptions or ():
        s = str(item).strip()
        if s.lower().startswith("autovacuum_vacuum_scale_factor="):
            try:
                return float(s.split("=", 1)[1].strip())
            except ValueError:
                return None
    return None


def verify_pre_unfreeze_required_migrations(
    pg_dsn: str,
    *,
    migrations_dir: Path | None = None,
    domains: Sequence[str] = common.CUTOVER_DOMAIN_ORDER,
) -> dict[str, Any]:
    """SA #3 (12/28) + CR r7 A2 (12/31): Pre-unfreeze gate requiring REAL PG objects for BOTH 0004 and 0005.

    Verifies:
      1. Both migration SQL files exist in the checkout (no arbitrary 64-hex SHA accepted when missing).
      2. 0004: ledger SHA matches AND all 6 tuned tables actually carry `autovacuum_vacuum_scale_factor = 0.02`
         in `pg_class.reloptions` (catches `baseline`-only ledger rows where ALTER TABLE never ran).
      3. 0005: `sv_compat.p5_cutover_changelog_v1` exists, ALL 3 installer/guard functions have real non-stub
         definitions matching expected PL/pgSQL logic, AND every non-excluded table across the 6 cutover schemas
         has all 4 enabled (`tgenabled <> 'D'`) `p5_chg_trg_%` triggers (`tables_without_triggers == []`).
    Runs inside a strictly read-only PG session.
    """
    if psycopg is None:
        raise RuntimeError("psycopg is required for pre-unfreeze migration verification")
    root = migrations_dir or MIGRATIONS_DIR
    expected_shas: dict[str, str | None] = {}
    missing_repo_files: list[str] = []
    for rel in PRE_UNFREEZE_REQUIRED_MIGRATIONS:
        p = root / rel
        if p.is_file():
            expected_shas[rel] = hashlib.sha256(p.read_bytes()).hexdigest()
        else:
            expected_shas[rel] = None
            missing_repo_files.append(rel)

    target_domains = [str(d).strip().lower() for d in domains if str(d).strip()]
    ledger_name = ".".join(infra_probe.MIGRATION_LEDGER)
    autovacuum_missing: list[str] = []
    tables_without_triggers: list[str] = []
    checked_domain_table_count = 0
    bad_0005_functions: list[str] = []
    changelog_table_exists = False

    with psycopg.connect(pg_dsn, options="-c default_transaction_read_only=on") as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s) IS NOT NULL", (ledger_name,))
            if not bool(cur.fetchone()[0]):
                return {
                    "ok": False,
                    "required": list(PRE_UNFREEZE_REQUIRED_MIGRATIONS),
                    "missing": list(PRE_UNFREEZE_REQUIRED_MIGRATIONS),
                    "mismatched": [],
                    "missing_repo_files": missing_repo_files,
                    "error": f"migration_ledger_missing:{ledger_name}",
                }
            cur.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = %s AND table_name = %s",
                infra_probe.MIGRATION_LEDGER,
            )
            cols = {str(r[0]) for r in cur.fetchall()}
            sha_col = next((c for c in ("sha256", "file_sha256", "checksum") if c in cols), None)
            name_col = next((c for c in ("sql_path", "filename", "migration_file", "file_name", "name") if c in cols), None)
            if "status" not in cols or not sha_col or not name_col:
                return {
                    "ok": False,
                    "required": list(PRE_UNFREEZE_REQUIRED_MIGRATIONS),
                    "missing": list(PRE_UNFREEZE_REQUIRED_MIGRATIONS),
                    "mismatched": [],
                    "missing_repo_files": missing_repo_files,
                    "error": "migration_ledger_schema_incomplete",
                }
            cur.execute(
                f"SELECT {common.qident(name_col)}::text, {common.qident(sha_col)}::text "
                f"FROM {ledger_name} WHERE COALESCE(status, '') IN ('applied', 'baseline')"
            )
            applied_rows = [(str(n), str(s).lower().removeprefix("sha256:")) for n, s in cur.fetchall()]

            # CR r7 A2 (0004): Verify actual reloptions `autovacuum_vacuum_scale_factor = 0.02` on all 6 tables.
            for schema_name, tbl_name in RETENTION_AUTOVACUUM_0004_TABLES:
                cur.execute(
                    """
                    SELECT c.reloptions
                      FROM pg_class c
                      JOIN pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = %s AND c.relname = %s AND c.relkind IN ('r', 'p')
                    """,
                    (schema_name, tbl_name),
                )
                row = cur.fetchone()
                if row is None:
                    autovacuum_missing.append(f"{schema_name}.{tbl_name}:table_missing")
                else:
                    scale = _parse_autovacuum_scale_factor(row[0])
                    if scale is None or abs(scale - RETENTION_AUTOVACUUM_0004_SCALE_FACTOR) > 1e-9:
                        autovacuum_missing.append(f"{schema_name}.{tbl_name}:scale_factor={scale!r}")

            # CR r7 A2 (0005): Verify changelog table, real function definitions, and active 4-trigger coverage.
            cur.execute("SELECT to_regclass('sv_compat.p5_cutover_changelog_v1') IS NOT NULL")
            changelog_table_exists = bool(cur.fetchone()[0])

            for fn_name, markers in CHANGELOG_0005_FUNCTION_BODY_MARKERS.items():
                cur.execute(
                    """
                    SELECT pg_get_functiondef(p.oid)
                      FROM pg_proc p
                      JOIN pg_namespace n ON n.oid = p.pronamespace
                     WHERE n.nspname = 'sv_compat' AND p.proname = %s
                     ORDER BY p.oid LIMIT 1
                    """,
                    (fn_name,),
                )
                fn_row = cur.fetchone()
                if fn_row is None or not fn_row[0]:
                    bad_0005_functions.append(f"{fn_name}:missing")
                    continue
                fn_def_norm = " ".join(str(fn_row[0]).lower().split())
                missing_markers = [m for m in markers if m not in fn_def_norm]
                if missing_markers:
                    bad_0005_functions.append(f"{fn_name}:body_mismatch:{','.join(missing_markers)}")

            # Exact same query as p5_infra_prereqs_probe.py:274 (`tables_without_triggers`),
            # requiring 4 enabled (`tgenabled <> 'D'`) `p5_chg_trg_%` triggers on every non-excluded table.
            cur.execute(
                """
                SELECT n.nspname, c.relname, COUNT(t.oid) AS active_trgs
                  FROM pg_class c
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                  LEFT JOIN pg_trigger t
                    ON t.tgrelid = c.oid
                   AND NOT t.tgisinternal
                   AND t.tgname LIKE 'p5_chg_trg_%%'
                   AND t.tgenabled <> 'D'
                 WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition AND n.nspname = ANY(%s)
                 GROUP BY 1, 2
                 ORDER BY 1, 2
                """,
                (target_domains,),
            )
            for dom, tbl, active_trgs in cur.fetchall():
                if common.is_excluded_backfill_table(str(tbl)):
                    continue
                checked_domain_table_count += 1
                if int(active_trgs or 0) < 4:
                    tables_without_triggers.append(f"{dom}.{tbl}")

    changelog_0005_live_ok = (
        changelog_table_exists
        and not bad_0005_functions
        and checked_domain_table_count > 0
        and not tables_without_triggers
    )

    missing: list[str] = []
    mismatched: list[str] = []
    for rel, exp_sha in expected_shas.items():
        if exp_sha is None:
            # CR r7 A2: Never accept arbitrary 64-hex SHA when migration SQL file is absent from repo.
            missing.append(rel)
            continue
        base = Path(rel).name
        matches = [s for n, s in applied_rows if n == rel or n.endswith("/" + rel) or Path(n).name == base]
        if matches:
            if exp_sha not in matches:
                mismatched.append(rel)
        elif rel == "sv_compat/0005_p5_cutover_changelog_triggers.sql" and changelog_0005_live_ok:
            continue
        else:
            missing.append(rel)

    if autovacuum_missing and "sv_compat/0004_retention_autovacuum_tuning.sql" not in mismatched:
        mismatched.append("sv_compat/0004_retention_autovacuum_tuning.sql")
    if not changelog_0005_live_ok and "sv_compat/0005_p5_cutover_changelog_triggers.sql" not in missing and "sv_compat/0005_p5_cutover_changelog_triggers.sql" not in mismatched:
        mismatched.append("sv_compat/0005_p5_cutover_changelog_triggers.sql")

    ok = (
        not missing
        and not mismatched
        and not missing_repo_files
        and not autovacuum_missing
        and changelog_0005_live_ok
    )
    return {
        "ok": ok,
        "required": list(PRE_UNFREEZE_REQUIRED_MIGRATIONS),
        "missing": missing,
        "mismatched": mismatched,
        "missing_repo_files": missing_repo_files,
        "autovacuum_tuning_missing": autovacuum_missing,
        "changelog_0005_live_objects": changelog_0005_live_ok,
        "changelog_0005_table_exists": changelog_table_exists,
        "changelog_0005_bad_functions": bad_0005_functions,
        "checked_domain_table_count": checked_domain_table_count,
        "tables_without_triggers": tables_without_triggers,
    }
REQUIRED_HEALTH_CHECKS: tuple[str, ...] = (
    "pg_server_settings",
    "role_logins",
    "migration_manifest_sha",
    "catalog_and_indexes",
    "sv_compat_functions_and_triggers",
    "permission_matrix",
    "cloudsql_backup_and_pitr",
    "connection_headroom",
    "autovacuum_enabled",
)
MAX_CONNECTION_UTILIZATION_RATIO = 0.50


def compute_migration_manifest_sha256(migrations_dir: Path | None = None) -> tuple[str, list[dict[str, str]]]:
    """Compute deterministic SHA-256 manifest over all `*.sql` files under `pg_migrations/`."""
    root = migrations_dir or MIGRATIONS_DIR
    if not root.is_dir():
        raise FileNotFoundError(f"Migrations directory missing: {root}")
    sql_files = sorted(p for p in root.rglob("*.sql") if p.is_file())
    if not sql_files:
        raise ValueError(f"No migration SQL files found under {root}")
    entries: list[dict[str, str]] = []
    h_all = hashlib.sha256()
    for p in sql_files:
        rel = p.relative_to(root).as_posix()
        fsha = hashlib.sha256(p.read_bytes()).hexdigest()
        entries.append({"file": rel, "sha256": fsha})
        h_all.update(f"{rel}:{fsha}\n".encode("utf-8"))
    return f"sha256:{h_all.hexdigest()}", entries


def probe_cloudsql_backup_and_pitr_ro(
    *,
    instance: str = "stockvision-pg-formal",
    cmd_runner: Callable[[Sequence[str]], tuple[int, str, str]] = infra_probe._run_ro_command,
) -> dict[str, Any]:
    """Read-only `gcloud sql instances describe` check for automated backup & PITR enabled."""
    try:
        rc, out, err = cmd_runner(["gcloud", "sql", "instances", "describe", instance, "--format=json"])
    except Exception as exc:
        return {
            "ok": False,
            "error": common.sanitize_text(f"{type(exc).__name__}: {exc}")[:160],
        }
    if rc != 0:
        return {
            "ok": False,
            "error": common.sanitize_text(err or out)[:180],
        }
    try:
        doc = json.loads(out or "{}")
    except Exception as exc:
        return {"ok": False, "error": f"invalid_json:{type(exc).__name__}"}
    if not isinstance(doc, dict):
        return {"ok": False, "error": "invalid_instance_payload"}
    bcfg = (doc.get("settings") or {}).get("backupConfiguration")
    if not isinstance(bcfg, dict):
        return {"ok": False, "error": "backupConfiguration_missing"}
    backup_enabled = bcfg.get("enabled") is True
    pitr_enabled = bcfg.get("pointInTimeRecoveryEnabled") is True
    return {
        "ok": backup_enabled and pitr_enabled,
        "backup_enabled": backup_enabled,
        "pitr_enabled": pitr_enabled,
    }


def _default_role_login_test(role: str, role_dsns: Mapping[str, str] | None) -> tuple[bool, str]:
    if psycopg is None:
        return False, "psycopg_missing"
    dsn = (
        (role_dsns or {}).get(role)
        or os.environ.get(f"CLOUDSQL_ROLE_DSN_{role.upper()}")
        or ""
    ).strip()
    if not dsn:
        return False, f"role_dsn_missing:{role}"
    try:
        with psycopg.connect(dsn, options="-c default_transaction_read_only=on") as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT {LOGIN_ACTS_AS_ROLE_SQL} FROM pg_roles l, pg_roles g "
                    "WHERE l.rolname = current_user AND g.rolname = %s",
                    (role,),
                )
                row = cur.fetchone()
                if not row or not row[0]:
                    return False, "login_is_not_a_member_of_the_role"
        return True, "ok"
    except Exception as exc:
        # libpq repeats a malformed DSN, password included, in its message.
        return False, f"{type(exc).__name__}:{getattr(exc, 'sqlstate', None) or 'no_sqlstate'}"


def _check_pg_read_only(
    *,
    pg_dsn: str,
    domains: Sequence[str],
    expected_collation: str | None = None,
    migrations_dir: Path | None = None,
    schema_manifest_dir: Path | None = None,
    grants_matrix_path: Path | None = None,
    role_dsns: Mapping[str, str] | None = None,
    role_login_fn: Callable[[str], tuple[bool, str]] | None = None,
    catalog_compare_fn: Callable[[str, Sequence[str], Path | None], dict[str, Any]] | None = None,
    require_cutover_migrations: bool = False,
) -> dict[str, dict[str, Any]]:
    """Run all 8 PG-side read-only health checks inside a strictly read-only PG session."""
    if psycopg is None:
        raise RuntimeError("psycopg is required for live PG read-only health check")

    checks: dict[str, dict[str, Any]] = {}
    # autocommit: one failing check must not turn every later one into "transaction is aborted".
    with psycopg.connect(pg_dsn, options="-c default_transaction_read_only=on", autocommit=True) as conn:
        with conn.cursor() as cur:
            # 1. Version, UTF8 encoding, UTC timezone, collation
            try:
                cur.execute("SHOW server_version_num")
                ver_num = int(cur.fetchone()[0])
                cur.execute("SHOW server_version")
                ver_str = str(cur.fetchone()[0])
                cur.execute("SHOW server_encoding")
                enc = str(cur.fetchone()[0]).strip().upper()
                cur.execute("SHOW TimeZone")
                tz = str(cur.fetchone()[0]).strip()
                cur.execute("SELECT datcollate, datctype FROM pg_database WHERE datname = current_database()")
                col_row = cur.fetchone()
                datcollate = str(col_row[0]) if col_row and col_row[0] else ""
                datctype = str(col_row[1]) if col_row and col_row[1] else ""
                ver_ok = ver_num >= 160000
                enc_ok = enc == "UTF8"
                tz_ok = tz in ("UTC", "Etc/UTC")
                collate_ok = bool(datcollate) and (
                    expected_collation is None or datcollate == expected_collation
                )
                checks["pg_server_settings"] = {
                    "ok": ver_ok and enc_ok and tz_ok and collate_ok,
                    "server_version": ver_str,
                    "server_version_num": ver_num,
                    "server_encoding": enc,
                    "timezone": tz,
                    "datcollate": datcollate,
                    "datctype": datctype,
                    "expected_collation": expected_collation,
                }
            except Exception as exc:
                checks["pg_server_settings"] = {"ok": False, "error": common.sanitize_text(str(exc))[:160]}

            # 2. Every role can log in
            try:
                cur.execute(
                    f"SELECT g.rolname, EXISTS (SELECT 1 FROM pg_roles l WHERE {LOGIN_ACTS_AS_ROLE_SQL}) "
                    "FROM pg_roles g WHERE g.rolname = ANY(%s)",
                    (list(APP_ROLES),),
                )
                catalog_roles = {str(r[0]): bool(r[1]) for r in cur.fetchall()}
                per_role: dict[str, Any] = {}
                all_roles_ok = True
                for role in DORMANT_ROLES:
                    dormant_ok = catalog_roles.get(role) is False
                    all_roles_ok = all_roles_ok and dormant_ok
                    per_role[role] = {"dormant": True, "cannot_log_in": dormant_ok}
                for role in LOGIN_GROUPS:
                    cat_ok = catalog_roles.get(role) is True
                    if role_login_fn is not None:
                        login_ok, detail = role_login_fn(role)
                    else:
                        login_ok, detail = _default_role_login_test(role, role_dsns)
                    r_ok = bool(cat_ok and login_ok)
                    if not r_ok:
                        all_roles_ok = False
                    per_role[role] = {"has_login": cat_ok, "login_ok": bool(login_ok), "detail": common.sanitize_text(str(detail))[:120]}
                checks["role_logins"] = {"ok": all_roles_ok, "roles": per_role}
            except Exception as exc:
                checks["role_logins"] = {"ok": False, "error": common.sanitize_text(str(exc))[:160]}

            # 3. Migration manifest SHA-256 & ledger completeness
            try:
                manifest_sha, manifest_files = compute_migration_manifest_sha256(migrations_dir)
                ledger_name = ".".join(infra_probe.MIGRATION_LEDGER)
                cur.execute("SELECT to_regclass(%s) IS NOT NULL", (ledger_name,))
                has_ledger = bool(cur.fetchone()[0])
                if not has_ledger:
                    checks["migration_manifest_sha"] = {
                        "ok": False,
                        "manifest_sha256": manifest_sha,
                        "error": f"migration_ledger_missing:{ledger_name}",
                    }
                else:
                    cur.execute(
                        "SELECT column_name FROM information_schema.columns "
                        "WHERE table_schema = %s AND table_name = %s",
                        infra_probe.MIGRATION_LEDGER,
                    )
                    ledger_cols = {str(r[0]) for r in cur.fetchall()}
                    if "status" not in ledger_cols:
                        checks["migration_manifest_sha"] = {
                            "ok": False,
                            "manifest_sha256": manifest_sha,
                            "error": "migration_ledger_missing_status_column",
                        }
                    else:
                        cur.execute(
                            f"SELECT COUNT(*), COUNT(*) FILTER (WHERE COALESCE(status, '') NOT IN ('applied', 'baseline')) "
                            f"FROM {ledger_name}"
                        )
                        applied_cnt, dirty_cnt = cur.fetchone()
                        applied_cnt, dirty_cnt = int(applied_cnt or 0), int(dirty_cnt or 0)
                        sha_col = next((c for c in ("sha256", "file_sha256", "checksum") if c in ledger_cols), None)
                        name_col = next((c for c in ("sql_path", "filename", "migration_file", "file_name", "name") if c in ledger_cols), None)
                        missing_files: list[str] = []
                        mismatched_files: list[str] = []
                        without_ledger_row: dict[str, str] = {}
                        if sha_col and name_col:
                            cur.execute(
                                f"SELECT {common.qident(name_col)}::text, {common.qident(sha_col)}::text "
                                f"FROM {ledger_name} WHERE COALESCE(status, '') IN ('applied', 'baseline')"
                            )
                            applied_rows = [(str(n), str(s).lower().removeprefix("sha256:")) for n, s in cur.fetchall()]
                            for mf in manifest_files:
                                rel = mf["file"]
                                base = Path(rel).name
                                matches = [s for n, s in applied_rows if n == rel or n.endswith("/" + rel) or Path(n).name == base]
                                if not matches and not require_cutover_migrations and rel in MIGRATIONS_WITHOUT_LEDGER_ROW:
                                    without_ledger_row[rel] = MIGRATIONS_WITHOUT_LEDGER_ROW[rel]
                                elif not matches:
                                    missing_files.append(rel)
                                elif mf["sha256"] not in matches:
                                    mismatched_files.append(rel)
                        else:
                            missing_files = ["ledger_missing_name_or_sha_column"]
                        mig_ok = applied_cnt > 0 and dirty_cnt == 0 and not missing_files and not mismatched_files
                        checks["migration_manifest_sha"] = {
                            "ok": mig_ok,
                            "manifest_sha256": manifest_sha,
                            "expected_files_count": len(manifest_files),
                            "applied_count": applied_cnt,
                            "dirty_count": dirty_cnt,
                            "missing_files": missing_files,
                            "files_without_ledger_row": without_ledger_row,
                            "mismatched_files": mismatched_files,
                        }
            except Exception as exc:
                checks["migration_manifest_sha"] = {"ok": False, "error": common.sanitize_text(str(exc))[:160]}

            # 4. Tables, columns, constraints, indexes (all valid) match manifest
            try:
                cur.execute(
                    """
                    SELECT n.nspname, c.relname, i.indisvalid, i.indisready
                      FROM pg_index i
                      JOIN pg_class c ON c.oid = i.indexrelid
                      JOIN pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = ANY(%s)
                       AND (NOT i.indisvalid OR NOT i.indisready)
                     ORDER BY 1, 2
                    """,
                    (list(domains),),
                )
                invalid_indexes = [f"{s}.{idx}" for s, idx, _, _ in cur.fetchall()]
                if catalog_compare_fn is not None:
                    cmp_res = catalog_compare_fn(pg_dsn, domains, schema_manifest_dir)
                else:
                    cmp_res = _compare_catalog_against_manifest(pg_dsn, domains, schema_manifest_dir)
                cmp_ok = bool(cmp_res.get("ok"))
                checks["catalog_and_indexes"] = {
                    "ok": cmp_ok and len(invalid_indexes) == 0,
                    "invalid_indexes": invalid_indexes,
                    "manifest_compare": cmp_res,
                }
            except Exception as exc:
                checks["catalog_and_indexes"] = {"ok": False, "error": common.sanitize_text(str(exc))[:160]}

            # 5. sv_compat functions & triggers enabled
            try:
                cur.execute("SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = 'sv_compat')")
                has_sv_compat = bool(cur.fetchone()[0])
                sv_compat_funcs: list[str] = []
                if has_sv_compat:
                    cur.execute(
                        """
                        SELECT p.proname
                          FROM pg_proc p
                          JOIN pg_namespace n ON n.oid = p.pronamespace
                         WHERE n.nspname = 'sv_compat'
                         ORDER BY p.proname
                        """
                    )
                    sv_compat_funcs = sorted({str(r[0]) for r in cur.fetchall()})
                cur.execute(
                    """
                    SELECT n.nspname, c.relname, t.tgname, t.tgenabled::text
                      FROM pg_trigger t
                      JOIN pg_class c ON c.oid = t.tgrelid
                      JOIN pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = ANY(%s)
                       AND NOT t.tgisinternal
                       AND t.tgenabled = 'D'
                     ORDER BY 1, 2, 3
                    """,
                    (list(domains),),
                )
                disabled_triggers = [f"{s}.{tbl}.{tg}" for s, tbl, tg, _ in cur.fetchall()]
                cur.execute(
                    """
                    SELECT n.nspname, c.relname
                      FROM pg_class c
                      JOIN pg_namespace n ON n.oid = c.relnamespace
                      LEFT JOIN pg_trigger t
                        ON t.tgrelid = c.oid AND t.tgname LIKE 'p5_chg_trg_%%' AND t.tgenabled <> 'D'
                     WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition AND n.nspname = ANY(%s)
                     GROUP BY 1, 2
                    HAVING COUNT(t.oid) < 4
                     ORDER BY 1, 2
                    """,
                    (list(domains),),
                )
                untracked_tables = [f"{s}.{t}" for s, t in cur.fetchall() if not common.is_excluded_backfill_table(str(t))]
                has_chg_fn = any("changelog" in fn for fn in sv_compat_funcs)
                checks["sv_compat_functions_and_triggers"] = {
                    "ok": has_sv_compat and bool(sv_compat_funcs) and has_chg_fn and not disabled_triggers and not untracked_tables,
                    "sv_compat_exists": has_sv_compat,
                    "sv_compat_function_count": len(sv_compat_funcs),
                    "has_changelog_function": has_chg_fn,
                    "disabled_triggers": disabled_triggers,
                    "untracked_tables": untracked_tables,
                }
            except Exception as exc:
                checks["sv_compat_functions_and_triggers"] = {"ok": False, "error": common.sanitize_text(str(exc))[:160]}

            # 6. Permission matrix
            try:
                perm_violations: list[str] = []
                cur.execute(
                    "SELECT rolname, rolsuper, rolcreatedb, rolcreaterole, rolconfig FROM pg_roles WHERE rolname = ANY(%s)",
                    (list(APP_ROLES),),
                )
                role_meta = {str(r[0]): (bool(r[1]), bool(r[2]), bool(r[3]), list(r[4] or ())) for r in cur.fetchall()}
                for role in APP_ROLES:
                    if role not in role_meta:
                        perm_violations.append(f"role_missing:{role}")
                        continue
                    r_sup, r_cdb, r_cr, _cfg = role_meta[role]
                    if r_sup or r_cdb or r_cr:
                        perm_violations.append(f"role_excess_attr:{role}")
                    cur.execute(
                        "SELECT COUNT(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                        "WHERE n.nspname = ANY(%s) AND pg_get_userbyid(c.relowner) = %s",
                        (list(domains), role),
                    )
                    if int(cur.fetchone()[0] or 0) > 0:
                        perm_violations.append(f"role_owns_tables:{role}")

                # A role's settings do not follow SET ROLE, so every login behind sv_readonly needs its own.
                cur.execute(
                    f"SELECT COUNT(*) FROM pg_roles g JOIN pg_roles l ON {LOGIN_ACTS_AS_ROLE_SQL} "
                    "WHERE g.rolname = 'sv_readonly' AND NOT COALESCE('default_transaction_read_only=on' = ANY(l.rolconfig), false)"
                )
                if int(cur.fetchone()[0]) > 0:
                    perm_violations.append("sv_readonly_not_default_read_only")
                perm_violations.extend(_grant_matrix_violations(cur, domains, grants_matrix_path or GRANTS_MATRIX_PATH))

                for dom in domains:
                    cur.execute("SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = %s)", (dom,))
                    if not cur.fetchone()[0]:
                        perm_violations.append(f"schema_missing:{dom}")
                        continue
                    cur.execute("SELECT has_schema_privilege('public', %s, 'CREATE')", (dom,))
                    if bool(cur.fetchone()[0]):
                        perm_violations.append(f"public_can_create:{dom}")
                checks["permission_matrix"] = {
                    "ok": len(perm_violations) == 0,
                    "violation_count": len(perm_violations),
                    "violations": perm_violations[:30],
                }
            except Exception as exc:
                checks["permission_matrix"] = {"ok": False, "error": common.sanitize_text(str(exc))[:160]}

            # 8. Connection count < 50% of max_connections
            try:
                cur.execute("SHOW max_connections")
                max_conn = int(cur.fetchone()[0])
                cur.execute("SELECT COUNT(*) FROM pg_stat_activity")
                active_conn = int(cur.fetchone()[0])
                ratio = round(active_conn / float(max_conn), 4) if max_conn > 0 else 1.0
                checks["connection_headroom"] = {
                    "ok": max_conn > 0 and (active_conn / float(max_conn)) < MAX_CONNECTION_UTILIZATION_RATIO,
                    "active_connections": active_conn,
                    "max_connections": max_conn,
                    "utilization_ratio": ratio,
                    "max_allowed_ratio": MAX_CONNECTION_UTILIZATION_RATIO,
                }
            except Exception as exc:
                checks["connection_headroom"] = {"ok": False, "error": common.sanitize_text(str(exc))[:160]}

            # 9. Autovacuum enabled
            try:
                cur.execute("SHOW autovacuum")
                av = str(cur.fetchone()[0]).strip().lower()
                checks["autovacuum_enabled"] = {"ok": av == "on", "autovacuum": av}
            except Exception as exc:
                checks["autovacuum_enabled"] = {"ok": False, "error": common.sanitize_text(str(exc))[:160]}

    return checks


def _grant_matrix_violations(cur: Any, domains: Sequence[str], matrix_path: Path) -> list[str]:
    """Table and view privileges must equal the W4 matrix (Card #990) exactly; PUBLIC must have none."""
    roles = json.loads(matrix_path.read_text(encoding="utf-8"))["roles"]
    expected = {
        (role, dom, table, priv)
        for role, spec in roles.items()
        for dom in domains
        for table, meta in (spec["schemas"].get(dom) or {}).items()
        for priv in meta["privileges"]
    }
    cur.execute(
        """
        SELECT CASE WHEN acl.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(acl.grantee) END,
               n.nspname, c.relname, acl.privilege_type
          FROM pg_class c
          JOIN pg_namespace n ON n.oid = c.relnamespace
          CROSS JOIN LATERAL aclexplode(c.relacl) AS acl
         WHERE n.nspname = ANY(%s) AND c.relkind IN ('r', 'p', 'v', 'm')
           AND (acl.grantee = 0 OR pg_get_userbyid(acl.grantee) = ANY(%s))
        """,
        (list(domains), sorted(set(roles) | set(APP_ROLES))),
    )
    actual = {(str(a), str(b), str(c), str(d)) for a, b, c, d in cur.fetchall()}
    out = [f"grant_missing:{r}:{s}.{t}:{p}" for r, s, t, p in sorted(expected - actual)]
    out += [f"grant_unexpected:{r}:{s}.{t}:{p}" for r, s, t, p in sorted(actual - expected)]
    for role, spec in sorted(roles.items()):
        for dom in domains:
            cur.execute(
                "SELECT has_schema_privilege(%s, %s, 'USAGE') AND NOT has_schema_privilege('public', %s, 'USAGE')",
                (role, dom, dom),
            )
            if bool(cur.fetchone()[0]) != (dom in spec["allowed_schemas"]):
                out.append(f"schema_usage_differs:{role}:{dom}")
    return out


def _compare_catalog_against_manifest(
    pg_dsn: str,
    domains: Sequence[str],
    schema_manifest_dir: Path | None,
) -> dict[str, Any]:
    if schema_manifest_dir is None or not schema_manifest_dir.is_dir():
        return {"ok": False, "error": "schema_manifest_dir_missing"}
    per_domain: dict[str, Any] = {}
    all_ok = True
    for dom in domains:
        cand = schema_manifest_dir / f"{dom}.json"  # p5_export_import writes <work-dir>/logical_fresh/<domain>.json
        if not cand.is_file():
            per_domain[dom] = {"ok": False, "error": f"manifest_missing:{dom}"}
            all_ok = False
            continue
        logical = json.loads(cand.read_text(encoding="utf-8"))
        with psycopg.connect(pg_dsn, options="-c default_transaction_read_only=on") as conn:
            pg_cat = catalog_diff.inspect_pg_domain_catalog(conn, dom)
        # The changelog triggers are ours, not part of the D1 schema; check 5 covers them.
        pg_cat["triggers"] = [
            t for t in pg_cat["triggers"] if not str(t["name"]).startswith(common.CHANGELOG_TRIGGER_PREFIX)
        ]
        res = catalog_diff.diff_pg_catalog_against_logical(pg_cat, logical, check_triggers=True)
        diff_cnt = int(res["diff_count"])
        dom_ok = diff_cnt == 0
        if not dom_ok:
            all_ok = False
        per_domain[dom] = {"ok": dom_ok, "diff_count": diff_cnt}
    return {"ok": all_ok, "domains": per_domain}


def resolve_prior_trading_date(read_holiday: Callable[[str], str | None], today: dt.date | None = None) -> str:
    """Last Taiwan trading day before today; KV `holiday:*` is read for every weekday and a read error stops here."""
    ref = today or (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=8)).date()
    days = common.trading_days_in_window(
        (ref - dt.timedelta(days=21)).isoformat(), (ref - dt.timedelta(days=1)).isoformat(), read_holiday=read_holiday
    )
    if not days:
        raise ValueError("REFUSED: no trading day found in the last 21 days")
    return days[-1]


def run_prior_day_health_check(
    *,
    target: str = "formal",
    trading_date: str | None = None,
    domains: Sequence[str] = common.CUTOVER_DOMAIN_ORDER,
    instance: str = "stockvision-pg-formal",
    pg_dsn: str | None = None,
    expected_collation: str | None = None,
    migrations_dir: Path | None = None,
    schema_manifest_dir: Path | None = None,
    grants_matrix_path: Path | None = None,
    role_dsns: Mapping[str, str] | None = None,
    role_login_fn: Callable[[str], tuple[bool, str]] | None = None,
    catalog_compare_fn: Callable[[str, Sequence[str], Path | None], dict[str, Any]] | None = None,
    cloudsql_cmd_runner: Callable[[Sequence[str]], tuple[int, str, str]] = infra_probe._run_ro_command,
    pg_checks_fn: Callable[[], dict[str, dict[str, Any]]] | None = None,
    raw_out_path: Path | None = None,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """Run all 9 read-only formal DB health checks and emit `prior_day_receipt.json` (fail-closed -> NO_GO)."""
    if target not in ("formal", "trial"):
        raise ValueError(f"target must be 'formal' or 'trial', got {target!r}")
    started_at = common.utc_now_iso()
    eff_trading_date = str(trading_date or "").strip()
    if not eff_trading_date:
        raise ValueError("trading_date is required; use resolve_prior_trading_date (KV holidays)")
    if target == "formal" and set(domains) != set(common.CUTOVER_DOMAIN_ORDER):
        raise ValueError("REFUSED: a formal health receipt must cover all 6 cutover domains")

    checks: dict[str, dict[str, Any]] = {}
    if pg_checks_fn is not None:
        try:
            checks.update(pg_checks_fn())
        except Exception as exc:
            checks["pg_probe_error"] = {"ok": False, "error": common.sanitize_text(str(exc))[:160]}
    elif pg_dsn:
        try:
            checks.update(
                _check_pg_read_only(
                    pg_dsn=pg_dsn,
                    domains=domains,
                    expected_collation=expected_collation,
                    migrations_dir=migrations_dir,
                    schema_manifest_dir=schema_manifest_dir,
                    grants_matrix_path=grants_matrix_path,
                    role_dsns=role_dsns,
                    role_login_fn=role_login_fn,
                    catalog_compare_fn=catalog_compare_fn,
                )
            )
        except Exception as exc:
            checks["pg_connection_error"] = {"ok": False, "error": common.sanitize_text(str(exc))[:160]}
    else:
        for name in REQUIRED_HEALTH_CHECKS:
            if name != "cloudsql_backup_and_pitr":
                checks[name] = {"ok": False, "error": "pg_dsn_not_provided"}

    checks["cloudsql_backup_and_pitr"] = probe_cloudsql_backup_and_pitr_ro(
        instance=instance,
        cmd_runner=cloudsql_cmd_runner,
    )

    failed_checks: list[str] = []
    for req_name in REQUIRED_HEALTH_CHECKS:
        item = checks.get(req_name)
        if not isinstance(item, Mapping) or item.get("ok") is not True:
            if req_name not in checks:
                checks[req_name] = {"ok": False, "error": "check_missing_or_unreadable"}
            failed_checks.append(req_name)

    raw_bytes = (json.dumps({"trading_date": eff_trading_date, "checks": checks}, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")
    raw_sha = f"sha256:{hashlib.sha256(raw_bytes).hexdigest()}"
    common.assert_receipt_clean(raw_bytes.decode("utf-8"))
    if raw_out_path is not None:
        raw_out_path.parent.mkdir(parents=True, exist_ok=True)
        raw_out_path.write_bytes(raw_bytes)
    elif out_path is not None and out_path.name.endswith("_receipt.json"):
        paired_raw = out_path.with_name(out_path.name.replace("_receipt.json", "_raw.json"))
        paired_raw.parent.mkdir(parents=True, exist_ok=True)
        paired_raw.write_bytes(raw_bytes)

    finished_at = common.utc_now_iso()
    failures = len(failed_checks)
    verdict = "GO" if failures == 0 else "NO_GO"
    receipt: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "git_sha": common.git_head_sha(),
        "started_at": started_at,
        "finished_at": finished_at,
        "target": target,
        "raw_output_sha256": raw_sha,
        "trading_date": eff_trading_date,
        "domains": list(domains),
        "required_checks": list(REQUIRED_HEALTH_CHECKS),
        "checks": checks,
        "failed_checks": failed_checks,
        "failures": failures,
        "verdict": verdict,
    }
    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    return receipt


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Card #958 (SA #3): Strictly read-only formal Cloud SQL health check producing prior_day_receipt.json."
    )
    p.add_argument("--target", choices=("formal", "trial"), default="formal")
    p.add_argument("--trading-date", default=None, help="Prior trading day YYYY-MM-DD (formal: derived from the KV holiday calendar)")
    p.add_argument("--domains", default=",".join(common.CUTOVER_DOMAIN_ORDER))
    p.add_argument("--instance", default="stockvision-pg-formal")
    p.add_argument("--formal-proxy-port", type=int, default=None)
    p.add_argument("--formal-db", default=None)
    p.add_argument("--pg-dsn", default=None, help="Local/trial PG16 DSN (rejected when --target formal)")
    p.add_argument("--expected-collation", default=None)
    p.add_argument("--migrations-dir", type=Path, default=None)
    p.add_argument("--schema-manifest-dir", type=Path, default=None, help="`<work-dir>/logical_fresh` of p5_export_import, holding `<domain>.json`")
    p.add_argument("--raw-out", type=Path, default=None, help="Output path for prior_day_raw.json")
    p.add_argument("--out", type=Path, default=None, help="Output path for prior_day_receipt.json")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    domains = [d.strip() for d in args.domains.split(",") if d.strip()]
    try:
        pg_dsn = args.pg_dsn
        if args.target == "formal" and (pg_dsn or args.formal_proxy_port is None):
            raise ValueError("REFUSED: a formal prior-day health receipt must read the formal DB through --formal-proxy-port")
        if args.target == "formal" and args.formal_db not in (None, common.PROD_FORMAL_DB_NAME):
            raise ValueError("REFUSED: a formal prior-day health receipt must read the formal DB")
        if pg_dsn is None and args.formal_proxy_port is not None:
            import p5_export_import as exp_imp

            db_name = args.formal_db or (
                common.PROD_FORMAL_DB_NAME if args.target == "formal" else common.TRIAL_FORMAL_DB_NAME
            )
            pg_dsn = exp_imp._build_formal_proxy_dsn(args.formal_proxy_port, db_name)
        elif pg_dsn is None:
            pg_dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN")

        trading_date = args.trading_date
        if args.target == "formal":
            import pg_native_routing_switch as switch_mod

            trading_date = resolve_prior_trading_date(switch_mod._build_kv_get_put("prod", None)[0])
            if args.trading_date not in (None, trading_date):
                raise ValueError(f"REFUSED: --trading-date is not the previous trading day ({trading_date})")

        receipt = run_prior_day_health_check(
            target=args.target,
            trading_date=trading_date,
            domains=domains,
            instance=args.instance,
            pg_dsn=pg_dsn,
            expected_collation=args.expected_collation,
            migrations_dir=args.migrations_dir,
            schema_manifest_dir=args.schema_manifest_dir,
            raw_out_path=args.raw_out,
            out_path=args.out,
        )
        print(json.dumps(receipt, indent=2, ensure_ascii=False))
        return 0 if receipt["verdict"] == "GO" else 2
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
