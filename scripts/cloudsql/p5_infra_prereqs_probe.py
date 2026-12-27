#!/usr/bin/env python3
"""Card #958 (SPEC §8.2 #7 & #8): M1-c Read-Only Infrastructure Prerequisites Probe &
Daily Changelog Health Check.

Strictly READ-ONLY — performs ZERO mutations against Cloud SQL, Cloudflare Workers/Hyperdrive,
Cloudflare KV, or GCP Cloud Run.

Produces the machine-checkable `infra_prereqs_receipt.json` (`stockvision-p5-infra-prereqs-v1`)
carrying the mandatory SPEC §8.2 #7 provenance envelope:
  - `git_sha`
  - `started_at`
  - `finished_at`
  - `target` (`"formal"` | `"trial"`)
  - `raw_output_sha256` (SHA-256 of the sanitized raw probe output transcript)

Also provides `--changelog-health` (SPEC §8.2 #8) to inspect `sv_compat.p5_cutover_changelog_v1`
row count, expanded key count, relation size, and trigger coverage across all 6 cutover domains.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import tomllib
import urllib.request
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import p5_common as common  # noqa: E402

try:
    import psycopg
except ImportError:  # pragma: no cover
    psycopg = None  # type: ignore[assignment]

SCHEMA_VERSION = "stockvision-p5-infra-prereqs-v1"
CHANGELOG_HEALTH_SCHEMA_VERSION = "stockvision-p5-changelog-health-v1"
REQUIRED_W4_ROLES: tuple[str, ...] = ("sv_trade", "sv_controller", "sv_readonly")
DEFAULT_CHANGELOG_WARN_BYTES = 512 * 1024 * 1024  # 512 MiB
DEFAULT_CHANGELOG_WARN_ROWS = 500_000


def _run_ro_command(cmd: Sequence[str], *, timeout: int = 60) -> tuple[int, str, str]:
    res = subprocess.run(
        list(cmd),
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    return res.returncode, res.stdout or "", res.stderr or ""


def probe_cloudsql_instance_ro(
    *,
    instance: str = "stockvision-pg-formal",
    required_deny_dates: Sequence[str] = common.CUTOVER_DENY_DATES,
    cmd_runner: Callable[[Sequence[str]], tuple[int, str, str]] = _run_ro_command,
) -> dict[str, Any]:
    """Read-only `gcloud sql instances describe` check for RUNNABLE state & deny period coverage."""
    rc, out, err = cmd_runner(
        ["gcloud", "sql", "instances", "describe", instance, "--format=json"]
    )
    if rc != 0:
        return {
            "cloudsql_instance_ready": False,
            "cloudsql_deny_period_ok": False,
            "state": "UNREADABLE",
            "error": common.sanitize_text(err or out)[:200],
            "raw": common.sanitize_text(err or out)[:500],
        }
    try:
        doc = json.loads(out or "{}")
    except Exception as exc:
        return {
            "cloudsql_instance_ready": False,
            "cloudsql_deny_period_ok": False,
            "state": "INVALID_JSON",
            "error": f"invalid_json:{type(exc).__name__}",
            "raw": "",
        }
    state = str(doc.get("state") or "UNKNOWN").upper()
    deny_periods = (doc.get("settings") or {}).get("denyMaintenancePeriods") or []
    deny_check = common.check_deny_period_coverage(deny_periods, required_dates=required_deny_dates)
    return {
        "cloudsql_instance_ready": state == "RUNNABLE",
        "cloudsql_deny_period_ok": bool(deny_check["ok"]),
        "state": state,
        "uncovered_deny_dates": deny_check["uncovered_dates"],
        "raw": json.dumps({"state": state, "deny_check": deny_check}, sort_keys=True),
    }


def probe_controller_strict_env_ro(
    *,
    service_name: str = "stockvision-controller",
    region: str = "asia-east1",
    cmd_runner: Callable[[Sequence[str]], tuple[int, str, str]] = _run_ro_command,
) -> dict[str, Any]:
    """Read-only `gcloud run services describe` check for `DB_ROUTING_STRICT=true`."""
    rc, out, err = cmd_runner(
        [
            "gcloud",
            "run",
            "services",
            "describe",
            service_name,
            f"--region={region}",
            "--format=json",
        ]
    )
    if rc != 0:
        return {
            "controller_strict_env_enabled": False,
            "env_value": None,
            "error": common.sanitize_text(err or out)[:200],
            "raw": common.sanitize_text(err or out)[:500],
        }
    try:
        doc = json.loads(out or "{}")
    except Exception as exc:
        return {
            "controller_strict_env_enabled": False,
            "env_value": None,
            "error": f"invalid_json:{type(exc).__name__}",
            "raw": "",
        }
    containers = (((doc.get("spec") or {}).get("template") or {}).get("spec") or {}).get("containers") or []
    env_val: str | None = None
    for cont in containers:
        for env_entry in (cont.get("env") or []):
            if str(env_entry.get("name") or "") == "DB_ROUTING_STRICT":
                env_val = str(env_entry.get("value") or "").strip().lower()
                break
    ok = env_val == "true"
    return {
        "controller_strict_env_enabled": ok,
        "env_value": env_val,
        "raw": json.dumps({"service": service_name, "DB_ROUTING_STRICT": env_val}, sort_keys=True),
    }


def _check_wrangler_hyperdrive_binding(wrangler_path: Path) -> tuple[bool, list[str]]:
    if not wrangler_path.is_file():
        return False, []
    cfg = tomllib.loads(wrangler_path.read_text(encoding="utf-8"))
    hd = cfg.get("hyperdrive") or []
    bindings: list[str] = []
    if isinstance(hd, list):
        for item in hd:
            if isinstance(item, dict) and str(item.get("binding") or "").strip() and str(item.get("id") or "").strip():
                bindings.append(str(item["binding"]).strip())
    return len(bindings) > 0, bindings


def probe_hyperdrive_bindings_ro(
    *,
    main_wrangler_toml: Path | None = None,
    monitoring_wrangler_toml: Path | None = None,
    account_id: str | None = None,
    api_token: str | None = None,
    opener: Callable[..., Any] | None = None,
    require_live_cf_api: bool = True,
) -> dict[str, Any]:
    """Read-only check that Main Worker & Monitoring Worker have Hyperdrive bindings and live CF Hyperdrive exists."""
    main_toml = main_wrangler_toml or (common.REPO_ROOT / "worker" / "wrangler.toml")
    mon_toml = monitoring_wrangler_toml or (common.REPO_ROOT / "monitoring-worker" / "wrangler.toml")

    main_ok, main_bindings = _check_wrangler_hyperdrive_binding(main_toml)
    mon_ok, mon_bindings = _check_wrangler_hyperdrive_binding(mon_toml)

    live_config_count: int | None = None
    live_api_ok = not require_live_cf_api
    api_error: str | None = None

    if require_live_cf_api:
        acct = (account_id or os.environ.get("CLOUDFLARE_ACCOUNT_ID") or "").strip()
        tok = (api_token or os.environ.get("CLOUDFLARE_API_TOKEN") or "").strip()
        if not acct or not tok:
            api_error = "missing CLOUDFLARE_ACCOUNT_ID or CLOUDFLARE_API_TOKEN"
        else:
            url = f"https://api.cloudflare.com/client/v4/accounts/{acct}/hyperdrive/configs"
            req = urllib.request.Request(
                url,
                method="GET",
                headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
            )
            fn = opener or urllib.request.urlopen
            try:
                with fn(req, timeout=30) as resp:
                    payload = json.loads(resp.read().decode("utf-8"))
                if isinstance(payload, dict) and payload.get("success") is True and isinstance(payload.get("result"), list):
                    live_config_count = len(payload["result"])
                    live_api_ok = live_config_count > 0
                else:
                    api_error = "hyperdrive_api_unsuccessful"
            except Exception as exc:
                api_error = common.sanitize_text(str(exc), (tok, acct))[:160]

    return {
        "main_worker_hyperdrive_bound": bool(main_ok and live_api_ok),
        "monitoring_worker_hyperdrive_bound": bool(mon_ok and live_api_ok),
        "main_worker_bindings": main_bindings,
        "monitoring_worker_bindings": mon_bindings,
        "live_hyperdrive_config_count": live_config_count,
        "live_api_ok": live_api_ok,
        "error": api_error,
        "raw": json.dumps(
            {
                "main_ok": main_ok,
                "mon_ok": mon_ok,
                "main_bindings": main_bindings,
                "mon_bindings": mon_bindings,
                "live_config_count": live_config_count,
                "live_api_ok": live_api_ok,
            },
            sort_keys=True,
        ),
    }


def probe_pg_roles_migrations_and_changelog_ro(
    *,
    pg_dsn: str,
    domains: Sequence[str] = common.CUTOVER_DOMAIN_ORDER,
    required_roles: Sequence[str] = REQUIRED_W4_ROLES,
    warn_bytes: int = DEFAULT_CHANGELOG_WARN_BYTES,
    warn_rows: int = DEFAULT_CHANGELOG_WARN_ROWS,
) -> dict[str, Any]:
    """Read-only PG inspection of W4 roles/grants, migration ledger cleanliness, and changelog table health (§8.2 #8)."""
    if psycopg is None:
        raise RuntimeError("psycopg is required for live PG read-only probe")
    with psycopg.connect(pg_dsn, options="-c default_transaction_read_only=on") as conn:
        with conn.cursor() as cur:
            # 1. Roles & schema USAGE/SELECT grants check
            cur.execute("SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)", (list(required_roles),))
            present_roles = {str(r[0]) for r in cur.fetchall()}
            missing_roles = [r for r in required_roles if r not in present_roles]
            missing_schema_usage: list[str] = []
            for role in present_roles:
                for dom in domains:
                    cur.execute("SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = %s)", (dom,))
                    if not cur.fetchone()[0]:
                        missing_schema_usage.append(f"{role}:{dom}:schema_missing")
                        continue
                    cur.execute("SELECT has_schema_privilege(%s, %s, 'USAGE')", (role, dom))
                    if not cur.fetchone()[0]:
                        missing_schema_usage.append(f"{role}:{dom}:no_usage")
            role_grants_ok = len(missing_roles) == 0 and len(missing_schema_usage) == 0

            # 2. Migration ledger cleanliness check (`sv_compat.pg_migrations` or `sv_compat.schema_migrations`)
            cur.execute(
                """
                SELECT table_name
                  FROM information_schema.tables
                 WHERE table_schema = 'sv_compat'
                   AND table_name IN ('pg_migrations', 'schema_migrations', 'pg_migrate_ledger')
                 ORDER BY table_name
                """
            )
            ledger_tables = [str(r[0]) for r in cur.fetchall()]
            dirty_migrations = 0
            migrations_applied = 0
            if ledger_tables:
                ltbl = ledger_tables[0]
                cur.execute(
                    "SELECT column_name FROM information_schema.columns WHERE table_schema = 'sv_compat' AND table_name = %s",
                    (ltbl,),
                )
                lcols = {str(r[0]) for r in cur.fetchall()}
                cur.execute(f"SELECT COUNT(*) FROM sv_compat.{common.qident(ltbl)}")
                migrations_applied = int(cur.fetchone()[0])
                if "status" in lcols:
                    cur.execute(
                        f"SELECT COUNT(*) FROM sv_compat.{common.qident(ltbl)} "
                        "WHERE lower(COALESCE(status, '')) NOT IN ('applied', 'ok', 'success', 'baseline')"
                    )
                    dirty_migrations = int(cur.fetchone()[0])

            # 3. Changelog table health & size (SPEC §8.2 #8 daily check)
            cur.execute("SELECT to_regclass('sv_compat.p5_cutover_changelog_v1') IS NOT NULL")
            chg_exists = bool(cur.fetchone()[0])
            chg_rows = 0
            chg_expanded_keys = 0
            chg_bytes = 0
            chg_triggers = 0
            if chg_exists:
                cur.execute(
                    "SELECT COUNT(*), COALESCE(SUM(array_length(pk_rows, 1)), 0) FROM sv_compat.p5_cutover_changelog_v1"
                )
                r_cnt, k_cnt = cur.fetchone()
                chg_rows = int(r_cnt or 0)
                chg_expanded_keys = int(k_cnt or 0)
                cur.execute("SELECT pg_total_relation_size('sv_compat.p5_cutover_changelog_v1')")
                chg_bytes = int(cur.fetchone()[0] or 0)
                cur.execute(
                    """
                    SELECT COUNT(*)
                      FROM pg_trigger t
                      JOIN pg_class c ON c.oid = t.tgrelid
                      JOIN pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = ANY(%s)
                       AND NOT t.tgisinternal
                       AND t.tgname LIKE 'p5_chg_trg_%%'
                    """,
                    (list(domains),),
                )
                chg_triggers = int(cur.fetchone()[0] or 0)

            pg_migrations_clean = dirty_migrations == 0 and chg_exists and chg_triggers > 0
            chg_alert = (not chg_exists) or chg_triggers == 0 or chg_bytes > warn_bytes or chg_rows > warn_rows

    summary = {
        "role_grants_verified": role_grants_ok,
        "missing_roles": missing_roles,
        "missing_schema_usage": missing_schema_usage,
        "pg_migrations_clean": pg_migrations_clean,
        "ledger_tables_found": ledger_tables,
        "migrations_applied": migrations_applied,
        "dirty_migrations": dirty_migrations,
        "changelog_table_stats": {
            "exists": chg_exists,
            "row_count": chg_rows,
            "expanded_key_count": chg_expanded_keys,
            "total_bytes": chg_bytes,
            "trigger_count": chg_triggers,
            "alert_required": chg_alert,
            "warn_bytes": warn_bytes,
            "warn_rows": warn_rows,
        },
    }
    return {
        **summary,
        "raw": json.dumps(summary, sort_keys=True),
    }


def run_infra_prereqs_probe(
    *,
    target: str = "trial",
    domains: Sequence[str] = common.CUTOVER_DOMAIN_ORDER,
    instance: str = "stockvision-pg-formal",
    controller_service: str = "stockvision-controller",
    region: str = "asia-east1",
    pg_dsn: str | None = None,
    kv_get: Callable[[str], str | None] | None = None,
    cloudsql_probe_fn: Callable[[], dict[str, Any]] | None = None,
    controller_probe_fn: Callable[[], dict[str, Any]] | None = None,
    hyperdrive_probe_fn: Callable[[], dict[str, Any]] | None = None,
    pg_probe_fn: Callable[[], dict[str, Any]] | None = None,
    raw_out_path: Path | None = None,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """Run all read-only infra prereq probes and emit a SPEC §8.2 #7 compliant receipt."""
    if target not in ("formal", "trial"):
        raise ValueError(f"target must be 'formal' or 'trial', got {target!r}")

    started_at = common.utc_now_iso()

    csql = (
        cloudsql_probe_fn()
        if cloudsql_probe_fn is not None
        else probe_cloudsql_instance_ro(instance=instance)
    )
    ctrl = (
        controller_probe_fn()
        if controller_probe_fn is not None
        else probe_controller_strict_env_ro(service_name=controller_service, region=region)
    )
    hd = (
        hyperdrive_probe_fn()
        if hyperdrive_probe_fn is not None
        else probe_hyperdrive_bindings_ro()
    )
    if pg_probe_fn is not None:
        pg_info = pg_probe_fn()
    elif pg_dsn:
        pg_info = probe_pg_roles_migrations_and_changelog_ro(pg_dsn=pg_dsn, domains=domains)
    else:
        pg_info = {
            "role_grants_verified": False,
            "pg_migrations_clean": False,
            "changelog_table_stats": {"exists": False, "row_count": 0, "total_bytes": 0, "alert_required": True},
            "error": "pg_dsn_not_provided",
            "raw": "pg_dsn_not_provided",
        }

    kv_strict_val: str | None = None
    kv_domain_modes: dict[str, str | None] = {}
    if kv_get is not None:
        kv_strict_val = kv_get(common.ROUTING_STRICT_KEY)
        for d in domains:
            raw_v = kv_get(f"{common.ROUTING_KEY_PREFIX}{d}")
            try:
                kv_domain_modes[d] = str(json.loads(raw_v).get("mode")) if raw_v else None
            except Exception:
                kv_domain_modes[d] = None

    raw_transcript_obj = {
        "cloudsql": common.sanitize_text(str(csql.get("raw") or "")),
        "controller": common.sanitize_text(str(ctrl.get("raw") or "")),
        "hyperdrive": common.sanitize_text(str(hd.get("raw") or "")),
        "pg": common.sanitize_text(str(pg_info.get("raw") or "")),
        "kv_strict": kv_strict_val,
        "kv_domain_modes": kv_domain_modes,
    }
    raw_transcript_bytes = (
        json.dumps(raw_transcript_obj, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    ).encode("utf-8")
    raw_sha = f"sha256:{hashlib.sha256(raw_transcript_bytes).hexdigest()}"

    if raw_out_path is not None:
        common.assert_receipt_clean(raw_transcript_bytes.decode("utf-8"))
        raw_out_path.parent.mkdir(parents=True, exist_ok=True)
        raw_out_path.write_bytes(raw_transcript_bytes)

    finished_at = common.utc_now_iso()

    role_grants_ok = bool(pg_info.get("role_grants_verified"))
    controller_strict_ok = bool(ctrl.get("controller_strict_env_enabled"))
    main_hd_ok = bool(hd.get("main_worker_hyperdrive_bound"))
    mon_hd_ok = bool(hd.get("monitoring_worker_hyperdrive_bound"))
    pg_mig_ok = bool(pg_info.get("pg_migrations_clean"))
    csql_ready = bool(csql.get("cloudsql_instance_ready"))
    csql_deny_ok = bool(csql.get("cloudsql_deny_period_ok"))

    all_ok = all(
        (
            role_grants_ok,
            controller_strict_ok,
            main_hd_ok,
            mon_hd_ok,
            pg_mig_ok,
            csql_ready,
            csql_deny_ok,
        )
    )

    receipt: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "git_sha": common.git_head_sha(),
        "started_at": started_at,
        "finished_at": finished_at,
        "target": target,
        "raw_output_sha256": raw_sha,
        "domains": list(domains),
        "cloudsql_instance_ready": csql_ready,
        "cloudsql_deny_period_ok": csql_deny_ok,
        "role_grants_verified": role_grants_ok,
        "controller_strict_env_enabled": controller_strict_ok,
        "main_worker_hyperdrive_bound": main_hd_ok,
        "monitoring_worker_hyperdrive_bound": mon_hd_ok,
        "pg_migrations_clean": pg_mig_ok,
        "kv_strict_value": kv_strict_val,
        "kv_domain_modes": kv_domain_modes,
        "changelog_table_stats": pg_info.get("changelog_table_stats") or {},
        "ok": all_ok,
        "status": "INFRA_PREREQS_OK" if all_ok else "INFRA_PREREQS_FAIL",
    }
    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    return receipt


def check_changelog_health(
    *,
    pg_dsn: str,
    domains: Sequence[str] = common.CUTOVER_DOMAIN_ORDER,
    warn_bytes: int = DEFAULT_CHANGELOG_WARN_BYTES,
    warn_rows: int = DEFAULT_CHANGELOG_WARN_ROWS,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """SPEC §8.2 #8: Daily read-only check of changelog table row count, size & trigger presence."""
    started_at = common.utc_now_iso()
    info = probe_pg_roles_migrations_and_changelog_ro(
        pg_dsn=pg_dsn, domains=domains, warn_bytes=warn_bytes, warn_rows=warn_rows
    )
    stats = info["changelog_table_stats"]
    report = {
        "schema_version": CHANGELOG_HEALTH_SCHEMA_VERSION,
        "git_sha": common.git_head_sha(),
        "started_at": started_at,
        "finished_at": common.utc_now_iso(),
        "domains": list(domains),
        **stats,
        "status": "ALERT" if stats.get("alert_required") else "OK",
    }
    common.assert_receipt_clean(report)
    if out_path is not None:
        common.atomic_write_json(out_path, report)
    return report


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="M1-c Read-Only Infra Prerequisites Probe (SPEC §8.2 #7) & Daily Changelog Health Check (§8.2 #8)."
    )
    p.add_argument("--target", choices=("formal", "trial"), default="trial")
    p.add_argument("--domains", default=",".join(common.CUTOVER_DOMAIN_ORDER))
    p.add_argument("--instance", default="stockvision-pg-formal")
    p.add_argument("--controller-service", default="stockvision-controller")
    p.add_argument("--region", default="asia-east1")
    p.add_argument("--formal-proxy-port", type=int, default=None)
    p.add_argument("--formal-db", default=None)
    p.add_argument("--pg-dsn", default=None, help="Local test PG16 DSN (or CLOUDSQL_TEST_PG_DSN)")
    p.add_argument("--changelog-health", action="store_true", help="Run §8.2 #8 daily changelog table row/size check only")
    p.add_argument("--warn-bytes", type=int, default=DEFAULT_CHANGELOG_WARN_BYTES)
    p.add_argument("--warn-rows", type=int, default=DEFAULT_CHANGELOG_WARN_ROWS)
    p.add_argument("--raw-out", type=Path, default=None, help="Write sanitized raw probe output transcript")
    p.add_argument("--out", type=Path, default=None, help="Write infra_prereqs_receipt.json")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    domains = [d.strip() for d in args.domains.split(",") if d.strip()]
    try:
        pg_dsn = args.pg_dsn
        if pg_dsn is None and args.formal_proxy_port is not None:
            import p5_export_import as exp_imp

            db_name = args.formal_db or (
                common.PROD_FORMAL_DB_NAME if args.target == "formal" else common.TRIAL_FORMAL_DB_NAME
            )
            pg_dsn = exp_imp._build_formal_proxy_dsn(args.formal_proxy_port, db_name)
        elif pg_dsn is None:
            pg_dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN")

        if args.changelog_health:
            if not pg_dsn:
                raise ValueError("--formal-proxy-port or --pg-dsn is required for --changelog-health")
            rep = check_changelog_health(
                pg_dsn=pg_dsn,
                domains=domains,
                warn_bytes=args.warn_bytes,
                warn_rows=args.warn_rows,
                out_path=args.out,
            )
            print(json.dumps(rep, indent=2, ensure_ascii=False))
            return 0 if rep["status"] == "OK" else 2

        kv_get: Callable[[str], str | None] | None = None
        if os.environ.get("CLOUDFLARE_ACCOUNT_ID") and os.environ.get("CLOUDFLARE_KV_NAMESPACE_ID") and os.environ.get("CLOUDFLARE_API_TOKEN"):
            import pg_native_routing_switch as switch_mod

            kv_get, _ = switch_mod._build_kv_get_put("prod", None)

        receipt = run_infra_prereqs_probe(
            target=args.target,
            domains=domains,
            instance=args.instance,
            controller_service=args.controller_service,
            region=args.region,
            pg_dsn=pg_dsn,
            kv_get=kv_get,
            raw_out_path=args.raw_out,
            out_path=args.out,
        )
        print(json.dumps(receipt, indent=2, ensure_ascii=False))
        return 0 if receipt["ok"] else 2
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
