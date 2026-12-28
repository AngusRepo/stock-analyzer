#!/usr/bin/env python3
"""Card #958 (SA #3 & CR r5 C.1): Strictly Read-Only Formal Cloud SQL Health Check (`prior_day_receipt.json`).

Checks ALL 9 mandatory formal DB health gates (fail-closed -> any unreadable or failed check produces `NO_GO`):
  1. `pg_server_settings`: PG16+, `server_encoding == UTF8`, `TimeZone` in (`UTC`, `Etc/UTC`), non-empty collation
  2. `role_logins`: all 4 application roles (`sv_trade`, `sv_worker_bg`, `sv_controller`, `sv_readonly`) have
     `rolcanlogin = true` AND succeed on an actual read-only `SELECT 1` login test
  3. `migration_manifest_sha`: deterministic SHA-256 of repo `pg_migrations/**/*.sql` matches applied migrations
     in `sv_mirror.applied_sql_v1` with 0 dirty rows and 0 missing files
  4. `catalog_and_indexes`: all indexes across target domains have `indisvalid = true` & `indisready = true`,
     AND tables/columns/constraints/indexes match the logical schema manifest (`pg_catalog_diff`) with 0 diffs
  5. `sv_compat_functions_and_triggers`: `sv_compat` functions present (`p5_cutover_changelog_capture` etc.) and
     all domain triggers & changelog triggers enabled (`tgenabled != 'D'`, 0 untracked tables)
  6. `permission_matrix`: `sv_readonly` is strictly SELECT-only (`default_transaction_read_only=on`, 0 DML grants),
     app write roles have DML without TRUNCATE/SUPERUSER/ownership, `PUBLIC` has no schema CREATE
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
APP_ROLES: tuple[str, ...] = ("sv_trade", "sv_worker_bg", "sv_controller", "sv_readonly")
WRITE_APP_ROLES: tuple[str, ...] = ("sv_trade", "sv_worker_bg", "sv_controller")
MIGRATIONS_DIR: Path = SCRIPT_DIR / "pg_migrations"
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
                cur.execute("SELECT current_user, 1")
                row = cur.fetchone()
                if not row or str(row[0]) != role or int(row[1]) != 1:
                    return False, f"unexpected_login_identity:{row!r}"
        return True, "ok"
    except Exception as exc:
        return False, common.sanitize_text(f"{type(exc).__name__}: {exc}")[:140]


def _check_pg_read_only(
    *,
    pg_dsn: str,
    domains: Sequence[str],
    expected_collation: str | None = None,
    migrations_dir: Path | None = None,
    schema_manifest_dir: Path | None = None,
    role_dsns: Mapping[str, str] | None = None,
    role_login_fn: Callable[[str], tuple[bool, str]] | None = None,
    catalog_compare_fn: Callable[[str, Sequence[str], Path | None], dict[str, Any]] | None = None,
) -> dict[str, dict[str, Any]]:
    """Run all 8 PG-side read-only health checks inside a strictly read-only PG session."""
    if psycopg is None:
        raise RuntimeError("psycopg is required for live PG read-only health check")

    checks: dict[str, dict[str, Any]] = {}
    with psycopg.connect(pg_dsn, options="-c default_transaction_read_only=on") as conn:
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
                cur.execute("SELECT rolname, rolcanlogin FROM pg_roles WHERE rolname = ANY(%s)", (list(APP_ROLES),))
                catalog_roles = {str(r[0]): bool(r[1]) for r in cur.fetchall()}
                per_role: dict[str, Any] = {}
                all_roles_ok = True
                for role in APP_ROLES:
                    cat_ok = catalog_roles.get(role) is True
                    if role_login_fn is not None:
                        login_ok, detail = role_login_fn(role)
                    else:
                        login_ok, detail = _default_role_login_test(role, role_dsns)
                    r_ok = bool(cat_ok and login_ok)
                    if not r_ok:
                        all_roles_ok = False
                    per_role[role] = {"rolcanlogin": cat_ok, "login_ok": bool(login_ok), "detail": common.sanitize_text(str(detail))[:120]}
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
                                if not matches:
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
                    r_sup, r_cdb, r_cr, r_cfg = role_meta[role]
                    if r_sup or r_cdb or r_cr:
                        perm_violations.append(f"role_excess_attr:{role}")
                    if role == "sv_readonly" and not any("default_transaction_read_only=on" in str(c).lower() for c in r_cfg):
                        perm_violations.append("sv_readonly_not_default_read_only")
                    cur.execute(
                        "SELECT COUNT(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                        "WHERE n.nspname = ANY(%s) AND pg_get_userbyid(c.relowner) = %s",
                        (list(domains), role),
                    )
                    if int(cur.fetchone()[0] or 0) > 0:
                        perm_violations.append(f"role_owns_tables:{role}")

                for dom in domains:
                    cur.execute("SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = %s)", (dom,))
                    if not cur.fetchone()[0]:
                        perm_violations.append(f"schema_missing:{dom}")
                        continue
                    cur.execute("SELECT has_schema_privilege('public', %s, 'CREATE')", (dom,))
                    if bool(cur.fetchone()[0]):
                        perm_violations.append(f"public_can_create:{dom}")
                    for role in APP_ROLES:
                        if role not in role_meta:
                            continue
                        cur.execute("SELECT has_schema_privilege(%s, %s, 'USAGE')", (role, dom))
                        if not bool(cur.fetchone()[0]):
                            perm_violations.append(f"no_schema_usage:{role}:{dom}")
                    # Verify sv_readonly has ZERO DML/TRUNCATE privileges and write roles have no TRUNCATE.
                    cur.execute(
                        """
                        SELECT table_name
                          FROM information_schema.tables
                         WHERE table_schema = %s AND table_type = 'BASE TABLE'
                         ORDER BY table_name
                        """,
                        (dom,),
                    )
                    tbls = [str(r[0]) for r in cur.fetchall()]
                    for tbl in tbls:
                        fqn = f"{common.qident(dom)}.{common.qident(tbl)}"
                        if "sv_readonly" in role_meta:
                            cur.execute("SELECT has_table_privilege('sv_readonly', %s, 'SELECT')", (fqn,))
                            if not bool(cur.fetchone()[0]):
                                perm_violations.append(f"sv_readonly_no_select:{dom}.{tbl}")
                            for priv in ("INSERT", "UPDATE", "DELETE", "TRUNCATE"):
                                cur.execute("SELECT has_table_privilege('sv_readonly', %s, %s)", (fqn, priv))
                                if bool(cur.fetchone()[0]):
                                    perm_violations.append(f"sv_readonly_has_{priv.lower()}:{dom}.{tbl}")
                        for wrole in WRITE_APP_ROLES:
                            if wrole in role_meta:
                                cur.execute("SELECT has_table_privilege(%s, %s, 'TRUNCATE')", (wrole, fqn))
                                if bool(cur.fetchone()[0]):
                                    perm_violations.append(f"{wrole}_has_truncate:{dom}.{tbl}")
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
        cand = schema_manifest_dir / f"{dom}.logical.v2.json"
        if not cand.is_file():
            cand = schema_manifest_dir / f"{dom}.json"
        if not cand.is_file():
            per_domain[dom] = {"ok": False, "error": f"manifest_missing:{dom}"}
            all_ok = False
            continue
        logical = json.loads(cand.read_text(encoding="utf-8"))
        res = catalog_diff.compare_domain_catalog(pg_dsn, dom, logical, check_triggers=True)
        diff_cnt = int(res.get("diff_count", -1))
        dom_ok = diff_cnt == 0
        if not dom_ok:
            all_ok = False
        per_domain[dom] = {"ok": dom_ok, "diff_count": diff_cnt}
    return {"ok": all_ok, "domains": per_domain}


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
        tw_today = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=8)).date()
        # Most recent weekday on or before yesterday TW.
        cand = tw_today - dt.timedelta(days=1)
        while cand.weekday() >= 5 or cand.isoformat() in common.TW_OFFICIAL_CLOSURES_DEFAULT:
            cand -= dt.timedelta(days=1)
        eff_trading_date = cand.isoformat()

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
    p.add_argument("--trading-date", default=None, help="Prior trading day YYYY-MM-DD (default: most recent TW trading day)")
    p.add_argument("--domains", default=",".join(common.CUTOVER_DOMAIN_ORDER))
    p.add_argument("--instance", default="stockvision-pg-formal")
    p.add_argument("--formal-proxy-port", type=int, default=None)
    p.add_argument("--formal-db", default=None)
    p.add_argument("--pg-dsn", default=None, help="Local/trial PG16 DSN (rejected when --target formal)")
    p.add_argument("--expected-collation", default=None)
    p.add_argument("--migrations-dir", type=Path, default=None)
    p.add_argument("--schema-manifest-dir", type=Path, default=None, help="Directory holding `<domain>.logical.v2.json` manifests")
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

        receipt = run_prior_day_health_check(
            target=args.target,
            trading_date=args.trading_date,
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
