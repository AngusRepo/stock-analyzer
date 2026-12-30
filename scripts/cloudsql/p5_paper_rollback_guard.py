#!/usr/bin/env python3
"""Card #965 / Card #953 P5: Paper Cloud SQL-to-D1 Rollback Guard.

Enforces the mandatory pre-switch safety steps from Card #965 SPEC §7(3)
(2026-12-26 01:09 TW SA correction) and CR r1 #7 hardening:

  Before flipping `db:routing:v1:paper` from Cloud SQL back to D1 during a P5 rollback:
    1. Stop paper writes (maintenance / drain window).
    2. Mark today's row in `paper.paper_kv_outage_snapshots_v1` as invalidated
       (`invalidated_at` non-null, `invalidated_reason = 'p5_rollback_to_d1'`).
    3. Revoke Worker Cloud SQL write privileges (`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`)
       on schema `paper` tables from canonical Worker roles (`sv_trade`, `sv_worker_bg`),
       including any privileges inherited through group roles or PUBLIC.
    4. Verify steps 2 & 3 via `verify_rollback_preconditions(...)` (using PostgreSQL
       `has_table_privilege` across recursive role memberships) BEFORE editing KV.

Hardening invariants (CR r1 #7):
  - Missing required fields (`trade_date`, `writes_stopped_confirmed`, `snapshot_rows`,
    `role_privileges`) are strictly rejected (never defaulted to empty/false).
  - `writes_stopped_confirmed` MUST be strict Python `bool` `True` (rejects `"false"`,
    `"true"`, `1`, `0`, `None`).
  - Canonical Worker roles (`sv_trade`, `sv_worker_bg`) are immutable; any attempt to
    override or omit them in input JSON or API arguments fails closed.
  - Privilege verification uses PostgreSQL `has_table_privilege(...)` across recursive
    `pg_auth_members` role membership so group-inherited and PUBLIC privileges are caught,
    and requires explicit `has_privilege: false` proof rows for every canonical role and
    write privilege on `paper.paper_kv_outage_snapshots_v1` (empty `[]` fails closed).
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

TW_TZ = dt.timezone(dt.timedelta(hours=8))


def current_tw_date() -> str:
    return dt.datetime.now(TW_TZ).strftime("%Y-%m-%d")

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
CANONICAL_WORKER_ROLES: tuple[str, ...] = ("sv_trade", "sv_worker_bg")
DEFAULT_WORKER_ROLES: tuple[str, ...] = CANONICAL_WORKER_ROLES
WRITE_PRIVILEGES: tuple[str, ...] = ("INSERT", "UPDATE", "DELETE", "TRUNCATE")
WRITE_PRIVILEGE_SET: frozenset[str] = frozenset(WRITE_PRIVILEGES)
SNAPSHOT_TABLE_NAME = "paper_kv_outage_snapshots_v1"
SAFE_ROLE_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
REQUIRED_PAYLOAD_FIELDS: tuple[str, ...] = (
    "trade_date",
    "writes_stopped_confirmed",
    "snapshot_rows",
    "role_privileges",
)


def validate_trade_date(trade_date: Any) -> str:
    if not isinstance(trade_date, str):
        raise ValueError(f"invalid_trade_date:{trade_date!r}")
    clean = trade_date.strip()
    if not DATE_RE.fullmatch(clean):
        raise ValueError(f"invalid_trade_date:{clean!r}")
    return clean


def validate_worker_roles(worker_roles: tuple[str, ...] | list[str]) -> tuple[str, ...]:
    if not isinstance(worker_roles, (tuple, list)) or not worker_roles:
        raise ValueError("worker_roles_empty")
    out: list[str] = []
    for role in worker_roles:
        if not isinstance(role, str):
            raise ValueError(f"invalid_worker_role:{role!r}")
        clean = role.strip()
        if not SAFE_ROLE_RE.fullmatch(clean):
            raise ValueError(f"invalid_worker_role:{clean!r}")
        if clean not in out:
            out.append(clean)
    if set(out) != set(CANONICAL_WORKER_ROLES):
        raise ValueError(
            f"worker_roles_override_forbidden:expected={sorted(CANONICAL_WORKER_ROLES)}:got={sorted(out)}"
        )
    return CANONICAL_WORKER_ROLES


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
    worker_roles: tuple[str, ...] | list[str] = CANONICAL_WORKER_ROLES,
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
    worker_roles: tuple[str, ...] | list[str] = CANONICAL_WORKER_ROLES,
) -> dict[str, Any]:
    """Return read-only PostgreSQL 16 verification queries for M1-c rollback readback.

    Uses PostgreSQL `has_table_privilege(member_oid, table_oid, priv)` across recursive
    `pg_auth_members` role membership so direct grants, PUBLIC grants, and group-inherited
    privileges are all detected regardless of which account executes the query.
    """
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
                "WITH RECURSIVE role_tree AS ("
                "  SELECT oid AS root_oid, rolname AS root_rolname, oid AS member_oid "
                "    FROM pg_roles "
                "   WHERE rolname = ANY(%s::text[]) "
                "  UNION "
                "  SELECT rt.root_oid, rt.root_rolname, am.roleid AS member_oid "
                "    FROM role_tree rt "
                "    JOIN pg_auth_members am ON am.member = rt.member_oid"
                ") "
                "SELECT r.rolname AS grantee, "
                "       n.nspname AS table_schema, "
                "       c.relname AS table_name, "
                "       p.priv AS privilege_type, "
                "       BOOL_OR(has_table_privilege(rt.member_oid, c.oid, p.priv)) AS has_privilege "
                "  FROM pg_roles r "
                "  JOIN role_tree rt ON rt.root_oid = r.oid "
                "  CROSS JOIN pg_class c "
                "  JOIN pg_namespace n ON n.oid = c.relnamespace "
                "  CROSS JOIN (VALUES ('INSERT'), ('UPDATE'), ('DELETE'), ('TRUNCATE')) AS p(priv) "
                " WHERE r.rolname = ANY(%s::text[]) "
                "   AND n.nspname = 'paper' "
                "   AND c.relkind IN ('r', 'p') "
                " GROUP BY r.rolname, n.nspname, c.relname, p.priv "
                " ORDER BY r.rolname, c.relname, p.priv"
            ),
            "params": [list(roles), list(roles)],
        },
    }


def verify_rollback_preconditions(
    *,
    trade_date: Any,
    snapshot_rows: Any,
    role_privileges: Any,
    worker_roles: Any = CANONICAL_WORKER_ROLES,
    writes_stopped_confirmed: Any = False,
    no_snapshot_row_for_today_verified: Any = False,
    today_tw: str | None = None,
) -> dict[str, Any]:
    """Fail-closed pre-switch check before flipping `db:routing:v1:paper` back to D1.

    Hardening (CR r1 #7 + CR r2 Suggestion 4):
      - `trade_date` MUST equal today's Taiwan calendar date (`today_tw`, default current UTC+8 date)
        so future dates or stale dates cannot bypass today's snapshot invalidation check.
      - `snapshot_rows` being empty `[]` (or omitting today's row) fails closed UNLESS strict boolean
        `no_snapshot_row_for_today_verified is True` explicitly attests today has 0 rows in Cloud SQL.
    """
    errors: list[str] = []
    invalidated_dates: list[str] = []

    try:
        clean_date = validate_trade_date(trade_date)
    except ValueError as exc:
        clean_date = ""
        errors.append(str(exc))

    try:
        effective_today = validate_trade_date(today_tw) if today_tw is not None else current_tw_date()
    except ValueError as exc:
        effective_today = current_tw_date()
        errors.append(f"invalid_today_tw:{exc}")

    if clean_date and clean_date != effective_today:
        errors.append(
            f"trade_date_not_today:expected={effective_today}:got={clean_date}: "
            "rollback guard requires today's TW trade_date (future/past dates forbidden)"
        )

    try:
        roles = set(validate_worker_roles(worker_roles))
    except ValueError as exc:
        roles = set(CANONICAL_WORKER_ROLES)
        errors.append(str(exc))

    # Strict Python bool check: rejects "false", "true", 1, 0, None, False.
    if type(writes_stopped_confirmed) is not bool or writes_stopped_confirmed is not True:
        errors.append(
            "writes_not_stopped: writes_stopped_confirmed must be strict boolean true before rollback"
        )

    no_row_verified = type(no_snapshot_row_for_today_verified) is bool and no_snapshot_row_for_today_verified is True
    today_row_seen = False

    if not isinstance(snapshot_rows, list):
        errors.append("invalid_snapshot_rows: snapshot_rows must be a JSON array")
    else:
        for idx, row in enumerate(snapshot_rows):
            if not isinstance(row, dict):
                errors.append(f"invalid_snapshot_row:{idx}: expected object")
                continue
            row_date = str(row.get("trade_date") or "").strip()
            inv_at = row.get("invalidated_at")
            if clean_date and row_date == clean_date:
                today_row_seen = True
            if clean_date and row_date >= clean_date:
                if inv_at is None or not isinstance(inv_at, str) or inv_at.strip() == "":
                    errors.append(
                        f"active_cloudsql_snapshot_not_invalidated:{row_date}: "
                        "must invalidate paper.paper_kv_outage_snapshots_v1 before switching KV routing to D1"
                    )
                else:
                    invalidated_dates.append(row_date)

        if clean_date and not today_row_seen and not no_row_verified:
            errors.append(
                f"missing_today_snapshot_proof:{clean_date}: "
                "snapshot_rows omits today's row (or is empty []); must include today's invalidated row "
                "or set strict boolean no_snapshot_row_for_today_verified=true after live Cloud SQL readback"
            )

    # Track explicit `has_privilege is False` proofs for every canonical role x write privilege
    # on `paper.paper_kv_outage_snapshots_v1` so empty / partial / unrelated-role readbacks fail closed.
    verified_revoked_proofs: set[tuple[str, str]] = set()

    if not isinstance(role_privileges, list):
        errors.append("invalid_role_privileges: role_privileges must be a JSON array")
    else:
        for idx, priv in enumerate(role_privileges):
            if not isinstance(priv, dict):
                errors.append(f"invalid_role_privilege_row:{idx}: expected object")
                continue
            grantee = str(priv.get("grantee") or "").strip()
            schema = str(priv.get("table_schema") or "").strip()
            table = str(priv.get("table_name") or "").strip()
            ptype = str(priv.get("privilege_type") or "").strip().upper()
            if schema != "paper" or grantee not in roles or ptype not in WRITE_PRIVILEGE_SET:
                continue
            has_priv = priv.get("has_privilege", True)
            if type(has_priv) is not bool:
                errors.append(
                    f"invalid_has_privilege_type:{grantee}:{schema}.{table}:{ptype}: expected boolean"
                )
                continue
            if has_priv is True:
                errors.append(
                    f"worker_cloudsql_write_privilege_remaining:{grantee}:{schema}.{table}:{ptype}"
                )
            elif table == SNAPSHOT_TABLE_NAME:
                verified_revoked_proofs.add((grantee, ptype))

        for role in CANONICAL_WORKER_ROLES:
            for ptype in WRITE_PRIVILEGES:
                if (role, ptype) not in verified_revoked_proofs:
                    errors.append(
                        f"missing_role_privilege_proof:{role}:paper.{SNAPSHOT_TABLE_NAME}:{ptype}"
                    )

    return {
        "ok": len(errors) == 0,
        "errors": errors,
        "trade_date": clean_date,
        "checked_roles": sorted(CANONICAL_WORKER_ROLES),
        "invalidated_snapshot_dates": sorted(set(invalidated_dates)),
    }


def verify_rollback_preconditions_from_payload(
    data: Any,
    *,
    today_tw: str | None = None,
) -> dict[str, Any]:
    """Validate a raw JSON readback object fail-closed (no defaulting of omitted fields)."""
    if not isinstance(data, dict):
        return {
            "ok": False,
            "errors": ["invalid_readback_payload: expected JSON object"],
            "trade_date": "",
            "checked_roles": sorted(CANONICAL_WORKER_ROLES),
            "invalidated_snapshot_dates": [],
        }

    missing = [field for field in REQUIRED_PAYLOAD_FIELDS if field not in data]
    if missing:
        return {
            "ok": False,
            "errors": [f"missing_required_field:{field}" for field in missing],
            "trade_date": str(data.get("trade_date") or ""),
            "checked_roles": sorted(CANONICAL_WORKER_ROLES),
            "invalidated_snapshot_dates": [],
        }

    worker_roles = data["worker_roles"] if "worker_roles" in data else CANONICAL_WORKER_ROLES
    return verify_rollback_preconditions(
        trade_date=data["trade_date"],
        snapshot_rows=data["snapshot_rows"],
        role_privileges=data["role_privileges"],
        worker_roles=worker_roles,
        writes_stopped_confirmed=data["writes_stopped_confirmed"],
        no_snapshot_row_for_today_verified=data.get("no_snapshot_row_for_today_verified", False),
        today_tw=today_tw,
    )


def verify_rollback_preconditions_live(
    pg_dsn: str,
    trade_date: str,
    *,
    writes_stopped_confirmed: Any = False,
    today_tw: str | None = None,
) -> dict[str, Any]:
    """Run live read-only PostgreSQL 16 verification queries and evaluate rollback guard."""
    import psycopg  # local import so pure offline checks work without psycopg installed

    clean_date = validate_trade_date(trade_date)
    queries = build_verification_queries(clean_date, CANONICAL_WORKER_ROLES)

    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                queries["snapshot_query"]["sql"],
                queries["snapshot_query"]["params"],
            )
            snapshot_rows = [
                {
                    "trade_date": row[0],
                    "invalidated_at": row[1],
                    "invalidated_reason": row[2],
                }
                for row in cur.fetchall()
            ]
            cur.execute(
                queries["privilege_query"]["sql"],
                queries["privilege_query"]["params"],
            )
            role_privileges = [
                {
                    "grantee": row[0],
                    "table_schema": row[1],
                    "table_name": row[2],
                    "privilege_type": row[3],
                    "has_privilege": bool(row[4]),
                }
                for row in cur.fetchall()
            ]

    today_row_present = any(r["trade_date"] == clean_date for r in snapshot_rows)
    return verify_rollback_preconditions(
        trade_date=clean_date,
        snapshot_rows=snapshot_rows,
        role_privileges=role_privileges,
        worker_roles=CANONICAL_WORKER_ROLES,
        writes_stopped_confirmed=writes_stopped_confirmed,
        no_snapshot_row_for_today_verified=not today_row_present,
        today_tw=today_tw,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Card #965 / P5 Paper Cloud SQL rollback pre-switch guard")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_plan = sub.add_parser("plan", help="Print rollback SQL and verification queries (zero cloud calls)")
    p_plan.add_argument("--trade-date", required=True, help="TW trade date YYYY-MM-DD")
    p_plan.add_argument("--reason", default="p5_rollback_to_d1")

    p_check = sub.add_parser("check-json", help="Validate readback JSON before switching KV routing to D1")
    p_check.add_argument("--input", required=True, help="Path to readback JSON file")

    p_live = sub.add_parser("check-live", help="Run live read-only PG 16 verification before switching KV routing to D1")
    p_live.add_argument("--trade-date", required=True, help="TW trade date YYYY-MM-DD")
    p_live.add_argument("--writes-stopped-confirmed", action="store_true", default=False)
    p_live.add_argument("--pg-dsn-env", default="PG_DSN", help="Env var holding PostgreSQL DSN (never pass DSN in argv)")

    args = parser.parse_args(argv)
    if args.cmd == "plan":
        inv_sql, inv_params = build_invalidation_sql(args.trade_date, args.reason)
        out = {
            "step_1": "Stop paper writes and verify active queue/cron drain",
            "step_2_invalidate_snapshot": {"sql": inv_sql, "params": inv_params},
            "step_3_revoke_worker_writes": build_revoke_worker_write_sql(),
            "step_4_verify_readback": build_verification_queries(args.trade_date),
            "step_5": (
                "ONLY after step_4 verify_rollback_preconditions returns ok=true, run "
                "scripts/cloudsql/pg_native_routing_switch.py switch --domain paper --mode d1_only "
                "--trade-date YYYY-MM-DD --rollback-readback-json <readback.json> --execute"
            ),
        }
        print(json.dumps(out, indent=2, ensure_ascii=False))
        return 0

    if args.cmd == "check-live":
        dsn = os.environ.get(args.pg_dsn_env, "").strip()
        if not dsn:
            print(json.dumps({"ok": False, "errors": [f"pg_dsn_env_missing:{args.pg_dsn_env}"]}, indent=2))
            return 1
        res = verify_rollback_preconditions_live(
            dsn,
            args.trade_date,
            writes_stopped_confirmed=bool(args.writes_stopped_confirmed),
        )
        print(json.dumps(res, indent=2, ensure_ascii=False))
        return 0 if res["ok"] else 1

    try:
        data = json.loads(Path(args.input).read_text(encoding="utf-8"))
    except Exception:
        print(json.dumps({"ok": False, "errors": ["invalid_readback_json"]}, indent=2))
        return 1
    res = verify_rollback_preconditions_from_payload(data)
    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0 if res["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
