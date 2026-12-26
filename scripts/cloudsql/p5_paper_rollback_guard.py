#!/usr/bin/env python3
"""Card #965 / Card #953 P5: Paper Cloud SQL-to-D1 Rollback Guard.

Enforces the mandatory pre-switch safety steps from Card #965 SPEC §7(3)
(2026-12-26 01:09 TW SA correction):

  Before flipping `db:routing:v1:paper` from Cloud SQL back to D1 during a P5 rollback:
    1. Stop paper writes (maintenance / drain window).
    2. Mark today's row in `paper.paper_kv_outage_snapshots_v1` as invalidated
       (`invalidated_at` non-null, `invalidated_reason = 'p5_rollback_to_d1'`).
    3. Revoke Worker Cloud SQL write privileges (`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`)
       on schema `paper` tables from Worker roles (`sv_trade`, `sv_worker_bg`).
    4. Verify steps 2 & 3 via `verify_rollback_preconditions(...)` BEFORE editing KV.

If step 2 or step 3 is skipped, a subsequent Cloudflare KV outage could cause a cold-start
Worker to read the stale Cloud SQL snapshot and execute sells against stale Cloud SQL holdings.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
DEFAULT_WORKER_ROLES: tuple[str, ...] = ("sv_trade", "sv_worker_bg")
WRITE_PRIVILEGES: frozenset[str] = frozenset({"INSERT", "UPDATE", "DELETE", "TRUNCATE"})
SAFE_ROLE_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


def validate_trade_date(trade_date: str) -> str:
    clean = str(trade_date or "").strip()
    if not DATE_RE.fullmatch(clean):
        raise ValueError(f"invalid_trade_date:{clean!r}")
    return clean


def validate_worker_roles(worker_roles: tuple[str, ...] | list[str]) -> tuple[str, ...]:
    if not worker_roles:
        raise ValueError("worker_roles_empty")
    out: list[str] = []
    for role in worker_roles:
        clean = str(role or "").strip()
        if not SAFE_ROLE_RE.fullmatch(clean):
            raise ValueError(f"invalid_worker_role:{clean!r}")
        if clean not in out:
            out.append(clean)
    return tuple(out)


def build_invalidation_sql(trade_date: str, reason: str = "p5_rollback_to_d1") -> tuple[str, list[str]]:
    """Return parameterized PostgreSQL statement to invalidate today's KV-outage snapshot."""
    clean_date = validate_trade_date(trade_date)
    clean_reason = str(reason or "p5_rollback_to_d1").strip() or "p5_rollback_to_d1"
    sql = (
        "UPDATE paper.paper_kv_outage_snapshots_v1 "
        "SET invalidated_at = COALESCE(invalidated_at, to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"')), "
        "invalidated_reason = COALESCE(invalidated_reason, %s), "
        "updated_at = to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') "
        "WHERE trade_date = %s "
        "RETURNING trade_date, invalidated_at, invalidated_reason"
    )
    return sql, [clean_reason, clean_date]


def build_revoke_worker_write_sql(
    worker_roles: tuple[str, ...] | list[str] = DEFAULT_WORKER_ROLES,
) -> list[str]:
    """Return PostgreSQL DDL statements revoking Worker write privileges on schema paper."""
    roles = validate_worker_roles(worker_roles)
    role_csv = ", ".join(roles)
    return [
        f"REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA paper FROM {role_csv};",
        f"REVOKE USAGE, UPDATE ON ALL SEQUENCES IN SCHEMA paper FROM {role_csv};",
    ]


def build_verification_queries(
    trade_date: str,
    worker_roles: tuple[str, ...] | list[str] = DEFAULT_WORKER_ROLES,
) -> dict[str, Any]:
    """Return read-only PostgreSQL verification queries for M1-c rollback readback."""
    clean_date = validate_trade_date(trade_date)
    roles = validate_worker_roles(worker_roles)
    return {
        "snapshot_query": {
            "sql": (
                "SELECT trade_date, invalidated_at, invalidated_reason "
                "FROM paper.paper_kv_outage_snapshots_v1 "
                "WHERE trade_date >= %s ORDER BY trade_date DESC"
            ),
            "params": [clean_date],
        },
        "privilege_query": {
            "sql": (
                "SELECT grantee, table_schema, table_name, privilege_type "
                "FROM information_schema.role_table_grants "
                "WHERE table_schema = 'paper' "
                "AND grantee = ANY(%s::text[]) "
                "AND privilege_type IN ('INSERT', 'UPDATE', 'DELETE', 'TRUNCATE') "
                "ORDER BY grantee, table_name, privilege_type"
            ),
            "params": [list(roles)],
        },
    }


def verify_rollback_preconditions(
    *,
    trade_date: str,
    snapshot_rows: list[dict[str, Any]],
    role_privileges: list[dict[str, Any]],
    worker_roles: tuple[str, ...] | list[str] = DEFAULT_WORKER_ROLES,
    writes_stopped_confirmed: bool = False,
) -> dict[str, Any]:
    """Fail-closed pre-switch check before flipping `db:routing:v1:paper` back to D1.

    Returns `{ok, errors, trade_date, checked_roles, invalidated_snapshot_dates}`.
    """
    clean_date = validate_trade_date(trade_date)
    roles = set(validate_worker_roles(worker_roles))
    errors: list[str] = []
    invalidated_dates: list[str] = []

    if not writes_stopped_confirmed:
        errors.append("writes_not_stopped: confirm paper writes are stopped before rollback")

    for row in snapshot_rows:
        row_date = str(row.get("trade_date") or "").strip()
        inv_at = row.get("invalidated_at")
        if row_date >= clean_date:
            if inv_at is None or str(inv_at).strip() == "":
                errors.append(
                    f"active_cloudsql_snapshot_not_invalidated:{row_date}: "
                    "must invalidate paper.paper_kv_outage_snapshots_v1 before switching KV routing to D1"
                )
            else:
                invalidated_dates.append(row_date)

    for priv in role_privileges:
        grantee = str(priv.get("grantee") or "").strip()
        schema = str(priv.get("table_schema") or "").strip()
        table = str(priv.get("table_name") or "").strip()
        ptype = str(priv.get("privilege_type") or "").strip().upper()
        if schema == "paper" and grantee in roles and ptype in WRITE_PRIVILEGES:
            errors.append(
                f"worker_cloudsql_write_privilege_remaining:{grantee}:{schema}.{table}:{ptype}"
            )

    return {
        "ok": len(errors) == 0,
        "errors": errors,
        "trade_date": clean_date,
        "checked_roles": sorted(roles),
        "invalidated_snapshot_dates": sorted(set(invalidated_dates)),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Card #965 / P5 Paper Cloud SQL rollback pre-switch guard")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_plan = sub.add_parser("plan", help="Print rollback SQL and verification queries (zero cloud calls)")
    p_plan.add_argument("--trade-date", required=True, help="TW trade date YYYY-MM-DD")
    p_plan.add_argument("--reason", default="p5_rollback_to_d1")

    p_check = sub.add_parser("check-json", help="Validate readback JSON before switching KV routing to D1")
    p_check.add_argument("--input", required=True, help="Path to readback JSON file")

    args = parser.parse_args(argv)
    if args.cmd == "plan":
        inv_sql, inv_params = build_invalidation_sql(args.trade_date, args.reason)
        out = {
            "step_1": "Stop paper writes and verify active queue/cron drain",
            "step_2_invalidate_snapshot": {"sql": inv_sql, "params": inv_params},
            "step_3_revoke_worker_writes": build_revoke_worker_write_sql(),
            "step_4_verify_readback": build_verification_queries(args.trade_date),
            "step_5": "ONLY after step_4 verify_rollback_preconditions returns ok=true, flip db:routing:v1:paper back to d1_only",
        }
        print(json.dumps(out, indent=2, ensure_ascii=False))
        return 0

    data = json.loads(Path(args.input).read_text(encoding="utf-8"))
    res = verify_rollback_preconditions(
        trade_date=data["trade_date"],
        snapshot_rows=list(data.get("snapshot_rows") or []),
        role_privileges=list(data.get("role_privileges") or []),
        worker_roles=list(data.get("worker_roles") or DEFAULT_WORKER_ROLES),
        writes_stopped_confirmed=bool(data.get("writes_stopped_confirmed", False)),
    )
    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0 if res["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
