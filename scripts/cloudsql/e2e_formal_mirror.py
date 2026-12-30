#!/usr/bin/env python3
"""Card #972: Formal Cloud SQL Stage 1 Mirror Write E2E Probe (`e2e_formal_mirror.py`).

Source SPEC: `output/cloudsql-admin-tool-20261226/SPEC.md` §3.

Design & PG16 Schema-Name Note:
  - PostgreSQL 16 unconditionally reserves the `pg_*` schema prefix for system schemas
    and rejects `CREATE SCHEMA pg_mirror_e2e` with SQLSTATE `42939` (ReservedName) — the
    exact same PG16 rule documented in `pg_mirror_schema.sql` (`pg_mirror` -> `sv_mirror`).
  - Therefore this probe creates and cleans up the dedicated isolated schema `sv_mirror_e2e`
    (never touching `learning` or `sv_mirror`, so 12/30 `--initial-activation` stays 0-flush clean!).
  - Creates `sv_mirror_e2e` at start, drops it (`DROP SCHEMA IF EXISTS sv_mirror_e2e CASCADE`)
    at end AND in `finally` on ANY mid-run failure, and reads back `information_schema.schemata`
    confirming 0 residue.
  - Imports and executes the REAL production `ml-controller/pg_mirror/apply.py` (`apply_flush`)
    and `ml-controller/pg_mirror/translate.py` (`translate_flush_entries`) against synthetic
    dummy rows (`SYNTH_001`.., dummy integers; ZERO real stock tickers or real money amounts!).
  - Every write connection runs `SET ROLE sv_controller` and verifies `current_user == 'sv_controller'`
    before `apply_flush` runs, proving least-privilege `sv_controller` is sufficient.
  - Measures per-write `p50_ms` and `p95_ms` latency, proves idempotent replay (sending the exact
    same `flush_id` twice writes once), proves mid-batch atomicity (1 failing CHECK row rolls back
    both the preceding INSERT and `applied_flush_v1`), and compares `SELECT count(*)` across EVERY
    table in `learning` (and `sv_mirror`) before & after confirming 0 changes.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import sys
import time
from typing import Any, Callable, Sequence
import uuid

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(SCRIPT_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import formal_pg_conn as fpc  # noqa: E402

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_REFUSED = 2

# PG16 forbids `pg_*` user schema names (SQLSTATE 42939 ReservedName); aligned with `sv_mirror` / `sv_compat`.
# Hardcoded (no --schema CLI override) so a typo can NEVER DROP SCHEMA ... CASCADE a real schema (CR r1 F4).
E2E_SCHEMA = "sv_mirror_e2e"
DEFAULT_E2E_SCHEMA = E2E_SCHEMA
FORBIDDEN_E2E_SCHEMAS: frozenset[str] = frozenset(
    {
        "learning",
        "sv_mirror",
        "sv_compat",
        "market",
        "core",
        "ops",
        "paper",
        "research",
        "execution",
        "public",
        "pg_catalog",
        "information_schema",
    }
)
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Synthetic probe table DDL (both SQLite for pg_mirror.translate catalog and PG16 for sv_mirror_e2e)
_SYNTH_SQLITE_DDL = """
CREATE TABLE e2e_mirror_probe (
  id INTEGER PRIMARY KEY,
  tag TEXT NOT NULL,
  seq_no INTEGER NOT NULL DEFAULT 0 CHECK (seq_no >= 0),
  score REAL
);
"""


class E2EMirrorError(RuntimeError):
    """Fail-closed E2E mirror verification error (carries partial receipt so metrics are never lost)."""

    def __init__(
        self,
        message: str,
        *,
        exit_code: int = EXIT_ERROR,
        receipt: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.exit_code = exit_code
        self.receipt = receipt


def _q_role_ident(role_name: str) -> str:
    """Safely double-quote a PG role name (supports standard identifiers; rejects quotes/NUL/semicolons)."""
    if not role_name or len(role_name) > 128 or any(ch in role_name for ch in ('"', "'", ";", "\x00", "\n", "\r")):
        raise E2EMirrorError("REFUSED: unsafe PostgreSQL role identifier", exit_code=EXIT_REFUSED)
    return f'"{role_name}"'


def _utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _validate_e2e_schema(schema_name: str) -> str:
    s = (schema_name or "").strip()
    if not _SAFE_IDENT_RE.fullmatch(s):
        raise E2EMirrorError(f"REFUSED: unsafe E2E schema name {s!r}", exit_code=EXIT_REFUSED)
    low = s.lower()
    if low.startswith("pg_"):
        raise E2EMirrorError(
            f"REFUSED: PostgreSQL 16 reserves 'pg_' schema prefix (SQLSTATE 42939); use {DEFAULT_E2E_SCHEMA!r}",
            exit_code=EXIT_REFUSED,
        )
    if low in FORBIDDEN_E2E_SCHEMAS:
        raise E2EMirrorError(
            f"REFUSED: E2E probe must NEVER target production/system schema {s!r}",
            exit_code=EXIT_REFUSED,
        )
    return s


def _percentile(values: Sequence[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(float(v) for v in values)
    if len(ordered) == 1:
        return round(ordered[0], 3)
    k = (len(ordered) - 1) * (pct / 100.0)
    lo = math.floor(k)
    hi = math.ceil(k)
    if lo == hi:
        return round(ordered[lo], 3)
    return round(ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo), 3)


def _snapshot_schema_counts(conn: Any, schema_name: str) -> dict[str, int]:
    """Return exact `{table_name: count}` for every table in `schema_name` (empty dict if schema absent)."""
    counts: dict[str, int] = {}
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", (schema_name,))
        if cur.fetchone() is None:
            return counts
        cur.execute(
            """
            SELECT c.relname
              FROM pg_class c
              JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = %s AND c.relkind IN ('r', 'p')
             ORDER BY c.relname
            """,
            (schema_name,),
        )
        tables = [str(r[0]) for r in cur.fetchall()]
        for tbl in tables:
            if not _SAFE_IDENT_RE.fullmatch(tbl):
                continue
            cur.execute(f'SELECT COUNT(*) FROM "{schema_name}"."{tbl}"')
            counts[tbl] = int(cur.fetchone()[0])
    return counts


def _drop_and_verify_zero_residue(pg_spec: fpc.PgConnSpec, schema_name: str) -> int:
    """Drop isolated E2E schema CASCADE and read back information_schema.schemata count (must be 0)."""
    conn = pg_spec.open_connection(autocommit=True)
    try:
        with conn.cursor() as cur:
            cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
            cur.execute(
                "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = %s",
                (schema_name,),
            )
            return int(cur.fetchone()[0])
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _snapshot_role_memberships(cur: Any, target_role: str = "sv_controller") -> list[dict[str, Any]]:
    """Snapshot ALL pg_auth_members rows for `(roleid=target_role, member=CURRENT_USER)` sorted by grantor."""
    cur.execute(
        """
        SELECT g.rolname AS grantor,
               m.admin_option,
               m.inherit_option,
               m.set_option
          FROM pg_auth_members m
          JOIN pg_roles r ON r.oid = m.roleid
          JOIN pg_roles mem ON mem.oid = m.member
          JOIN pg_roles g ON g.oid = m.grantor
         WHERE r.rolname = %s
           AND mem.rolname = current_user
         ORDER BY g.rolname, m.admin_option, m.inherit_option, m.set_option
        """,
        (target_role,),
    )
    return [
        {
            "grantor": str(grantor),
            "admin_option": bool(admin_opt),
            "inherit_option": bool(inherit_opt),
            "set_option": bool(set_opt),
        }
        for grantor, admin_opt, inherit_opt, set_opt in cur.fetchall()
    ]


def _compute_membership_diff(
    before_rows: Sequence[dict[str, Any]],
    after_rows: Sequence[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Compute exact grantor-keyed diff between pre-grant and post-grant pg_auth_members snapshots."""
    before_by_grantor = {r["grantor"]: dict(r) for r in before_rows}
    after_by_grantor = {r["grantor"]: dict(r) for r in after_rows}
    diffs: list[dict[str, Any]] = []
    for grantor in sorted(after_by_grantor):
        after_r = after_by_grantor[grantor]
        if grantor not in before_by_grantor:
            diffs.append({"kind": "added", "grantor": grantor, "after": after_r})
        elif before_by_grantor[grantor] != after_r:
            diffs.append(
                {
                    "kind": "modified",
                    "grantor": grantor,
                    "before": before_by_grantor[grantor],
                    "after": after_r,
                }
            )
    return diffs


def _format_membership_rows(rows: Sequence[dict[str, Any]]) -> str:
    if not rows:
        return "[]"
    parts = [
        f"(grantor={r['grantor']}, admin={r['admin_option']}, inherit={r['inherit_option']}, set={r['set_option']})"
        for r in rows
    ]
    return "[" + ", ".join(parts) + "]"


def _is_unexpected_revoke_notice(severity: str, message: str) -> bool:
    sev = (severity or "").strip().upper()
    msg_low = (message or "").strip().lower()
    if sev in ("WARNING", "ERROR", "FATAL", "PANIC"):
        return True
    if any(
        needle in msg_low
        for needle in (
            "not been granted",
            "no privileges could be revoked",
            "not a member",
            "cannot be revoked",
        )
    ):
        return True
    return False


def _attach_notice_collector(conn: Any) -> tuple[list[dict[str, str]], Callable[[Any], None]]:
    """Attach a psycopg3 notice handler capturing PG NOTICE/WARNING messages during REVOKE."""
    captured: list[dict[str, str]] = []

    def _handler(diag: Any) -> None:
        sev = str(getattr(diag, "severity_nonlocalized", None) or getattr(diag, "severity", "") or "").strip()
        msg = str(getattr(diag, "message_primary", None) or str(diag) or "").strip()
        if sev or msg:
            captured.append({"severity": sev or "NOTICE", "message": msg})

    if hasattr(conn, "add_notice_handler"):
        conn.add_notice_handler(_handler)
    return captured, _handler


def _detach_notice_collector(conn: Any, handler: Callable[[Any], None]) -> None:
    if hasattr(conn, "remove_notice_handler"):
        try:
            conn.remove_notice_handler(handler)
        except Exception:
            pass


def _is_current_user_superuser(cur: Any) -> bool:
    cur.execute("SELECT rolsuper FROM pg_roles WHERE rolname = current_user")
    srow = cur.fetchone()
    return bool(srow[0]) if srow else False


def _check_current_user_set_role(cur: Any, target_role: str = "sv_controller") -> tuple[bool, bool]:
    """Return `(is_superuser, has_set_option)` for CURRENT_USER on `target_role` via pg_auth_members (CR r1 F1)."""
    is_super = _is_current_user_superuser(cur)
    rows = _snapshot_role_memberships(cur, target_role=target_role)
    has_set = any(r["set_option"] for r in rows)
    return is_super, has_set


def _build_restore_statements(
    diff_entries: Sequence[dict[str, Any]],
    *,
    target_role: str = "sv_controller",
    include_grantor: bool = True,
) -> list[str]:
    """Build exact SQL statements to revert ONLY the temp-grant diff (optionally with GRANTED BY <grantor>)."""
    q_target = _q_role_ident(target_role)
    stmts: list[str] = []
    for entry in diff_entries:
        by_clause = f" GRANTED BY {_q_role_ident(str(entry['grantor']))}" if include_grantor else ""
        if entry["kind"] == "added":
            stmts.append(f"REVOKE {q_target} FROM CURRENT_USER{by_clause}")
        elif entry["kind"] == "modified":
            before = entry["before"]
            after = entry["after"]
            for opt_key, sql_opt in (
                ("set_option", "SET"),
                ("inherit_option", "INHERIT"),
                ("admin_option", "ADMIN"),
            ):
                b_val = bool(before[opt_key])
                a_val = bool(after[opt_key])
                if b_val == a_val:
                    continue
                if (not b_val) and a_val:
                    stmts.append(f"REVOKE {sql_opt} OPTION FOR {q_target} FROM CURRENT_USER{by_clause}")
                else:
                    stmts.append(f"GRANT {q_target} TO CURRENT_USER WITH {sql_opt} TRUE{by_clause}")
    return stmts


def _revert_memberships_atomic(
    conn: Any,
    notices: list[dict[str, str]],
    *,
    diff_entries: Sequence[dict[str, Any]],
    expected_rows: Sequence[dict[str, Any]],
    target_role: str = "sv_controller",
) -> dict[str, Any]:
    """Try each REVOKE form in its own transaction; COMMIT only when rows match `expected_rows` exactly.

    1. default_grantor (no GRANTED BY): PG picks the same default grantor it picked for our GRANT
       (handles Cloud SQL postgres -> cloudsqladmin / cloudsqlsuperuser seamlessly).
    2. recorded_grantor (GRANTED BY <recorded grantor>): explicit fallback when default grantor differs.
    """
    default = _build_restore_statements(diff_entries, target_role=target_role, include_grantor=False)
    explicit = _build_restore_statements(diff_entries, target_role=target_role, include_grantor=True)
    expected = [dict(r) for r in expected_rows]
    attempts: list[dict[str, Any]] = []
    for form, stmts in (("default_grantor", default), ("recorded_grantor", explicit)):
        notices.clear()
        att: dict[str, Any] = {"form": form, "statements": stmts, "sqlstate": None, "warnings": []}
        ok = False
        try:
            with conn.cursor() as cur:
                cur.execute("BEGIN")
                for stmt in stmts:
                    cur.execute(stmt)
                rows = _snapshot_role_memberships(cur, target_role=target_role)
                att["warnings"] = [
                    n for n in notices if _is_unexpected_revoke_notice(n.get("severity", ""), n.get("message", ""))
                ]
                ok = rows == expected and not att["warnings"]
                cur.execute("COMMIT" if ok else "ROLLBACK")
        except Exception as exc:
            if getattr(exc, "sqlstate", None) is None:
                raise  # connection lost: outcome unknown, caller reports it
            att["sqlstate"] = str(exc.sqlstate)
            conn.execute("ROLLBACK")
        att["ok"] = ok
        attempts.append(att)
        if ok:
            break
    with conn.cursor() as cur:
        final_rows = _snapshot_role_memberships(cur, target_role=target_role)
    return {
        "ok": bool(attempts and attempts[-1]["ok"]) and final_rows == expected,
        "attempts": attempts,
        "rows": final_rows,
    }


def _restore_role_memberships_and_verify(
    pg_spec: fpc.PgConnSpec,
    *,
    before_rows: Sequence[dict[str, Any]],
    grant_diff: Sequence[dict[str, Any]],
    target_role: str = "sv_controller",
) -> dict[str, Any]:
    """Revoke/restore temp role membership atomically, capture warnings/SQLSTATEs, and verify row-for-row match."""
    conn = pg_spec.open_connection(autocommit=True)
    notices, handler = _attach_notice_collector(conn)
    attempts: list[dict[str, Any]] = []
    stmts: list[str] = []
    try:
        res = _revert_memberships_atomic(
            conn,
            notices,
            diff_entries=grant_diff,
            expected_rows=before_rows,
            target_role=target_role,
        )
        after_revoke_rows = res["rows"]
        attempts = res["attempts"]
        stmts = attempts[-1]["statements"] if attempts else []
        notices[:] = (
            []
            if res["ok"]
            else [
                *[w for a in attempts for w in a.get("warnings", [])],
                *[
                    {"severity": "ERROR", "message": f"{a['form']} sqlstate={a['sqlstate']}"}
                    for a in attempts
                    if a.get("sqlstate")
                ],
            ]
        )
    finally:
        _detach_notice_collector(conn, handler)
        try:
            conn.close()
        except Exception:
            pass

    unexpected_warnings = [
        n for n in notices if _is_unexpected_revoke_notice(n.get("severity", ""), n.get("message", ""))
    ]
    before_norm = [dict(r) for r in before_rows]
    exact_match = after_revoke_rows == before_norm
    ok = exact_match and len(unexpected_warnings) == 0

    return {
        "ok": ok,
        "exact_match": exact_match,
        "statements_executed": stmts,
        "attempts": attempts,
        "before_rows": before_norm,
        "after_revoke_rows": after_revoke_rows,
        "revoke_warnings": unexpected_warnings,
    }


def _setup_e2e_schema(
    pg_spec: fpc.PgConnSpec,
    schema_name: str,
    *,
    allow_temp_set_role_grant: bool = True,
) -> dict[str, Any]:
    """Create isolated E2E schema + synthetic probe table + mirror control tables, granting DML-only to sv_controller.

    Returns a temp-role audit dict containing pre-grant `before_rows`, `after_grant_rows`, `grant_diff`,
    and `granted_temp_set_role` so `finally` can revert the exact delta using the actual grantor (Card #972 r3).
    """
    granted_temp_set_role = False
    before_rows: list[dict[str, Any]] = []
    after_grant_rows: list[dict[str, Any]] = []
    grant_diff: list[dict[str, Any]] = []

    conn = pg_spec.open_connection(autocommit=False)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'sv_controller'")
            if cur.fetchone() is None:
                raise E2EMirrorError(
                    "REFUSED: role sv_controller does not exist (apply roles.sql & grants_stage1.sql first)",
                    exit_code=EXIT_REFUSED,
                )
            # Card #972 r3: Snapshot ALL pg_auth_members rows for (sv_controller, CURRENT_USER) BEFORE granting.
            is_super = _is_current_user_superuser(cur)
            before_rows = _snapshot_role_memberships(cur, target_role="sv_controller")
            has_set_before = any(r["set_option"] for r in before_rows)
            preexisting_set_option = (not is_super) and has_set_before
            after_grant_rows = [dict(r) for r in before_rows]

            if (not is_super) and (not has_set_before) and allow_temp_set_role_grant:
                cur.execute('GRANT "sv_controller" TO CURRENT_USER WITH INHERIT FALSE, SET TRUE')
                after_grant_rows = _snapshot_role_memberships(cur, target_role="sv_controller")
                grant_diff = _compute_membership_diff(before_rows, after_grant_rows)
                if not grant_diff:
                    raise E2EMirrorError(
                        "E2E_TEMP_SET_ROLE_GRANT_NO_DIFF: GRANT sv_controller produced no pg_auth_members diff",
                        exit_code=EXIT_ERROR,
                    )
                granted_temp_set_role = True

            cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
            cur.execute(f'CREATE SCHEMA "{schema_name}"')
            cur.execute(
                f"""
                CREATE TABLE "{schema_name}".applied_flush_v1 (
                  flush_id TEXT PRIMARY KEY,
                  source TEXT NOT NULL,
                  entry_count INTEGER NOT NULL CHECK (entry_count >= 0),
                  d1_changes INTEGER NOT NULL DEFAULT 0 CHECK (d1_changes >= 0),
                  pg_changes INTEGER NOT NULL DEFAULT 0 CHECK (pg_changes >= 0),
                  mismatch_count INTEGER NOT NULL DEFAULT 0 CHECK (mismatch_count >= 0),
                  applied_at TEXT NOT NULL
                );
                CREATE TABLE "{schema_name}".reconcile_queue_v1 (
                  id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                  table_name TEXT NOT NULL,
                  key_json TEXT,
                  reason TEXT NOT NULL,
                  enqueued_at TEXT NOT NULL,
                  state TEXT NOT NULL DEFAULT 'pending'
                    CHECK (state IN ('pending', 'reconciled', 'ignored', 'needs_weekend_reload'))
                );
                CREATE TABLE "{schema_name}".e2e_mirror_probe (
                  id BIGINT PRIMARY KEY,
                  tag TEXT NOT NULL,
                  seq_no BIGINT NOT NULL DEFAULT 0 CHECK (seq_no >= 0),
                  score DOUBLE PRECISION
                );
                """
            )
            # Mirror Stage 1 least-privilege grants for sv_controller (NO CREATE, NO TRUNCATE, NO ownership)
            cur.execute(f'REVOKE ALL ON SCHEMA "{schema_name}" FROM PUBLIC')
            cur.execute(f'REVOKE ALL ON SCHEMA "{schema_name}" FROM sv_controller')
            cur.execute(f'GRANT USAGE ON SCHEMA "{schema_name}" TO sv_controller')
            cur.execute(f'REVOKE ALL ON ALL TABLES IN SCHEMA "{schema_name}" FROM PUBLIC')
            cur.execute(f'REVOKE ALL ON ALL TABLES IN SCHEMA "{schema_name}" FROM sv_controller')
            cur.execute(
                f'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA "{schema_name}" TO sv_controller'
            )
            cur.execute(f'REVOKE ALL ON ALL SEQUENCES IN SCHEMA "{schema_name}" FROM PUBLIC')
            cur.execute(f'REVOKE ALL ON ALL SEQUENCES IN SCHEMA "{schema_name}" FROM sv_controller')
            cur.execute(
                f'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA "{schema_name}" TO sv_controller'
            )
        conn.commit()
        return {
            "granted_temp_set_role": granted_temp_set_role,
            "preexisting_set_option": preexisting_set_option,
            "before_rows": before_rows,
            "after_grant_rows": after_grant_rows,
            "grant_diff": grant_diff,
        }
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


def cmd_cleanup_temp_role(
    pg_spec: fpc.PgConnSpec,
    *,
    execute: bool = False,
    target_role: str = "sv_controller",
) -> dict[str, Any]:
    """Inspect (default dry-run) or revoke (--execute) residual temp `SET ROLE sv_controller` grant (Card #972 r3/r4).

    Classifies rows by option flags only (not grantor, so Cloud SQL `cloudsqladmin` / `cloudsqlsuperuser`
    grantors are handled cleanly): expected pre-existing rows (`set_option=false`) vs unambiguous e2e
    residual grants (`set_option=true`, `inherit_option=false`, at most 1 row).
    Fails closed without modifying DB if ANY row is ambiguous (`inherit_option=true` or multiple `set_option=true`).
    On `--execute`, tries default-grantor REVOKE first and recorded-grantor REVOKE second, each in its own
    transaction, committing ONLY on exact row-for-row match with 0 warnings (ROLLBACK otherwise).
    """
    conn = pg_spec.open_connection(autocommit=True)
    notices, handler = _attach_notice_collector(conn)
    attempts: list[dict[str, Any]] = []
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT current_user")
            current_role = str(cur.fetchone()[0])

            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (target_role,))
            if cur.fetchone() is None:
                raise E2EMirrorError(
                    f"REFUSED: target role {target_role!r} does not exist",
                    exit_code=EXIT_REFUSED,
                )

            before_rows = _snapshot_role_memberships(cur, target_role=target_role)

        expected_preexisting: list[dict[str, Any]] = []
        residual_candidates: list[dict[str, Any]] = []
        ambiguous_rows: list[dict[str, Any]] = []

        for row in before_rows:
            if not row["set_option"]:
                expected_preexisting.append(dict(row))
                continue

            reasons: list[str] = []
            if row["inherit_option"]:
                reasons.append("unexpected_inherit_option_true")
            if reasons:
                ambiguous_rows.append({**row, "reasons": reasons})
                continue

            if (not row["admin_option"]) and (not row["inherit_option"]) and row["set_option"]:
                residual_candidates.append(
                    {
                        "kind": "added",
                        "grantor": row["grantor"],
                        "row": dict(row),
                        "action": "revoke_row",
                    }
                )
            elif row["admin_option"] and (not row["inherit_option"]) and row["set_option"]:
                residual_candidates.append(
                    {
                        "kind": "modified",
                        "grantor": row["grantor"],
                        "before": {
                            "grantor": row["grantor"],
                            "admin_option": True,
                            "inherit_option": False,
                            "set_option": False,
                        },
                        "after": dict(row),
                        "row": dict(row),
                        "action": "revoke_set_option_only",
                    }
                )
            else:  # pragma: no cover
                ambiguous_rows.append({**row, "reasons": ["unclassified_options"]})

        if len(residual_candidates) > 1:
            for cand in residual_candidates:
                ambiguous_rows.append({**cand["row"], "reasons": ["multiple_set_option_rows_ambiguous"]})

        if ambiguous_rows:
            rec = {
                "command": "cleanup-temp-role",
                "status": "CLEANUP_AMBIGUOUS",
                "executed": False,
                "target_role": target_role,
                "member_role": current_role,
                "before_rows": before_rows,
                "expected_preexisting_rows": expected_preexisting,
                "ambiguous_rows": ambiguous_rows,
                "planned_statements": [],
                "checked_at": _utc_now_iso(),
            }
            raise E2EMirrorError(
                f"CLEANUP_TEMP_ROLE_AMBIGUOUS: refusing to modify pg_auth_members for "
                f"({target_role}, {current_role}); rows={_format_membership_rows(before_rows)}",
                exit_code=EXIT_REFUSED,
                receipt=rec,
            )

        if not residual_candidates:
            return {
                "command": "cleanup-temp-role",
                "status": "CLEANUP_NOOP",
                "executed": False,
                "target_role": target_role,
                "member_role": current_role,
                "before_rows": before_rows,
                "expected_preexisting_rows": expected_preexisting,
                "planned_statements": [],
                "after_rows": before_rows,
                "revoke_warnings": [],
                "checked_at": _utc_now_iso(),
            }

        target_cand = residual_candidates[0]
        planned_stmts = _build_restore_statements([target_cand], target_role=target_role)
        expected_after = list(expected_preexisting)
        if target_cand["kind"] == "modified":
            expected_after.append(dict(target_cand["before"]))
        expected_after.sort(
            key=lambda r: (r["grantor"], r["admin_option"], r["inherit_option"], r["set_option"])
        )

        if not execute:
            return {
                "command": "cleanup-temp-role",
                "status": "CLEANUP_DRY_RUN",
                "executed": False,
                "target_role": target_role,
                "member_role": current_role,
                "before_rows": before_rows,
                "expected_preexisting_rows": expected_preexisting,
                "residual_row": target_cand["row"],
                "planned_action": target_cand["action"],
                "planned_statements": planned_stmts,
                "expected_after_rows": expected_after,
                "checked_at": _utc_now_iso(),
            }

        res = _revert_memberships_atomic(
            conn,
            notices,
            diff_entries=[target_cand],
            expected_rows=expected_after,
            target_role=target_role,
        )
        after_rows = res["rows"]
        attempts = res["attempts"]
        planned_stmts = attempts[-1]["statements"] if attempts else planned_stmts
        notices[:] = (
            []
            if res["ok"]
            else [
                *[w for a in attempts for w in a.get("warnings", [])],
                *[
                    {"severity": "ERROR", "message": f"{a['form']} sqlstate={a['sqlstate']}"}
                    for a in attempts
                    if a.get("sqlstate")
                ],
            ]
        )
    finally:
        _detach_notice_collector(conn, handler)
        try:
            conn.close()
        except Exception:
            pass

    unexpected_warnings = [
        n for n in notices if _is_unexpected_revoke_notice(n.get("severity", ""), n.get("message", ""))
    ]
    exact_match = after_rows == expected_after
    if not exact_match or unexpected_warnings:
        rec = {
            "command": "cleanup-temp-role",
            "status": "CLEANUP_FAIL",
            "executed": True,
            "target_role": target_role,
            "member_role": current_role,
            "before_rows": before_rows,
            "expected_after_rows": expected_after,
            "after_rows": after_rows,
            "executed_statements": planned_stmts,
            "attempts": attempts,
            "revoke_warnings": unexpected_warnings,
            "checked_at": _utc_now_iso(),
        }
        warn_s = "; ".join(f"{w['severity']}: {w['message']}" for w in unexpected_warnings)
        raise E2EMirrorError(
            f"CLEANUP_TEMP_ROLE_FAILED: expected={_format_membership_rows(expected_after)} "
            f"actual={_format_membership_rows(after_rows)}"
            + (f" warnings=[{warn_s}]" if warn_s else ""),
            exit_code=EXIT_ERROR,
            receipt=rec,
        )

    return {
        "command": "cleanup-temp-role",
        "status": "CLEANUP_OK",
        "executed": True,
        "target_role": target_role,
        "member_role": current_role,
        "before_rows": before_rows,
        "expected_preexisting_rows": expected_preexisting,
        "cleaned_row": target_cand["row"],
        "action": target_cand["action"],
        "executed_statements": planned_stmts,
        "attempts": attempts,
        "after_rows": after_rows,
        "revoke_warnings": [],
        "checked_at": _utc_now_iso(),
    }


def _load_real_pg_mirror() -> tuple[Any, Any]:
    """Import REAL production ml-controller/pg_mirror/apply.py and translate.py."""
    from pg_mirror import apply as pg_apply  # type: ignore[import-not-found]
    from pg_mirror import translate as pg_translate  # type: ignore[import-not-found]

    return pg_apply, pg_translate


def run_e2e_probe(
    pg_spec: fpc.PgConnSpec,
    *,
    iterations: int = 10,
    on_before_cleanup: Callable[[], None] | None = None,
    allow_temp_set_role_grant: bool = True,
) -> dict[str, Any]:
    """Execute full E2E mirror write test using real pg_mirror.apply.apply_flush under SET ROLE sv_controller."""
    e2e_schema = _validate_e2e_schema(E2E_SCHEMA)
    if iterations < 1 or iterations > 200:
        raise E2EMirrorError(
            f"REFUSED: --iterations must be between 1 and 200 (got {iterations})",
            exit_code=EXIT_REFUSED,
        )

    pg_apply, pg_translate = _load_real_pg_mirror()
    sconn = sqlite3.connect(":memory:")
    try:
        sconn.executescript(_SYNTH_SQLITE_DDL)
        base_catalog = pg_translate.load_learning_schema_from_sqlite(sconn)
    finally:
        sconn.close()
    e2e_catalog = pg_translate.LearningSchemaCatalog(
        tables=base_catalog.tables,
        type_overrides=base_catalog.type_overrides,
        domain=e2e_schema,
    )

    # Snapshot learning & sv_mirror row counts BEFORE creating or touching anything
    admin_snap = pg_spec.open_connection(autocommit=True)
    try:
        learning_before = _snapshot_schema_counts(admin_snap, "learning")
        sv_mirror_before = _snapshot_schema_counts(admin_snap, "sv_mirror")
    finally:
        try:
            admin_snap.close()
        except Exception:
            pass

    def _sv_controller_conn_factory() -> Any:
        conn = pg_spec.open_connection(autocommit=False)
        try:
            with conn.cursor() as cur:
                cur.execute("SET ROLE sv_controller")
                from pg_mirror import connect as pg_mirror_connect  # type: ignore[import-not-found]

                pg_mirror_connect.apply_role_session_settings(cur, "sv_controller")
                cur.execute("SELECT current_user")
                cur_user = str((cur.fetchone() or [""])[0])
                if cur_user != "sv_controller":
                    raise E2EMirrorError(f"REFUSED: SET ROLE sv_controller failed (current_user={cur_user!r})")
            conn.commit()
            return conn
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            raise

    def _entries_translator(entries: Sequence[dict[str, Any]]) -> Sequence[Any]:
        return pg_translate.translate_flush_entries(entries, schema=e2e_catalog, target_schema=e2e_schema)

    orig_mirror_schema = pg_apply.MIRROR_SCHEMA
    run_tag = uuid.uuid4().hex[:8]
    latencies_ms: list[float] = []
    cleanup_remaining: int | None = None
    granted_temp_set_role = False
    temp_set_role_revoked: bool | None = None
    setup_audit: dict[str, Any] = {
        "granted_temp_set_role": False,
        "preexisting_set_option": False,
        "before_rows": [],
        "after_grant_rows": [],
        "grant_diff": [],
    }
    revoke_audit: dict[str, Any] | None = None
    probe_error: Exception | None = None
    cleanup_errors: list[str] = []

    # Build receipt progressively so measured latency & completed phases are ALWAYS preserved even on revoke failure!
    receipt: dict[str, Any] = {
        "command": "e2e_formal_mirror",
        "status": "E2E_RUNNING",
        "target_mode": pg_spec.mode,
        "e2e_schema": e2e_schema,
        "schema_name_note": "PG16 reserves pg_* prefix (SQLSTATE 42939); isolated schema sv_mirror_e2e used and dropped",
        "executed_as_role": "sv_controller",
        "apply_module": "ml-controller/pg_mirror/apply.py",
        "checked_at": _utc_now_iso(),
        "latency_ms": None,
        "idempotency": None,
        "atomicity": None,
        "temp_role_audit": None,
        "cleanup": None,
        "isolation": None,
    }

    try:
        setup_audit = _setup_e2e_schema(
            pg_spec,
            e2e_schema,
            allow_temp_set_role_grant=allow_temp_set_role_grant,
        )
        granted_temp_set_role = bool(setup_audit["granted_temp_set_role"])
        pg_apply.MIRROR_SCHEMA = e2e_schema
        breaker = pg_apply.MirrorCircuitBreaker(failure_threshold=20, cooldown_seconds=60.0)

        # 1. Measure N synthetic write batches via REAL pg_mirror.apply.apply_flush under SET ROLE sv_controller
        for i in range(1, iterations + 1):
            flush_id = f"e2e-lat-{run_tag}-{i:03d}"
            payload = {
                "flush_id": flush_id,
                "source": "e2e_formal_mirror",
                "entries": [
                    {
                        "seq": 1,
                        "sql": "INSERT INTO e2e_mirror_probe (id, tag, seq_no, score) VALUES (?, ?, ?, ?)",
                        "params": [i, f"SYNTH_{i:03d}", i, round(0.1 * i, 3)],
                        "d1_meta": {"changes": 1},
                    }
                ],
            }
            t0 = time.perf_counter()
            res = pg_apply.apply_flush(
                payload,
                conn_factory=_sv_controller_conn_factory,
                entries_translator=_entries_translator,
                breaker=breaker,
                write_outbox_on_failure=False,
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            latencies_ms.append(elapsed_ms)
            if res.status != "applied" or res.pg_changes != 1:
                raise E2EMirrorError(
                    f"E2E latency batch #{i} failed: status={res.status!r} "
                    f"error_class={res.error_class!r} pg_changes={res.pg_changes}"
                )

        receipt["latency_ms"] = {
            "iterations": iterations,
            "p50_ms": _percentile(latencies_ms, 50.0),
            "p95_ms": _percentile(latencies_ms, 95.0),
            "min_ms": round(min(latencies_ms), 3),
            "max_ms": round(max(latencies_ms), 3),
        }

        # 2. Idempotent replay test: non-idempotent increment sent TWICE with identical flush_id writes ONCE
        idem_flush_id = f"e2e-idem-{run_tag}"
        idem_payload = {
            "flush_id": idem_flush_id,
            "source": "e2e_formal_mirror",
            "entries": [
                {
                    "seq": 1,
                    "sql": "UPDATE e2e_mirror_probe SET seq_no = seq_no + 1 WHERE id = ?",
                    "params": [1],
                    "d1_meta": {"changes": 1},
                }
            ],
        }
        idem_first = pg_apply.apply_flush(
            idem_payload,
            conn_factory=_sv_controller_conn_factory,
            entries_translator=_entries_translator,
            breaker=breaker,
            write_outbox_on_failure=False,
        )
        idem_second = pg_apply.apply_flush(
            idem_payload,
            conn_factory=_sv_controller_conn_factory,
            entries_translator=_entries_translator,
            breaker=breaker,
            write_outbox_on_failure=False,
        )
        if idem_first.status != "applied" or idem_second.status != "duplicate":
            raise E2EMirrorError(
                f"E2E idempotency failed: first={idem_first.status!r} second={idem_second.status!r}"
            )
        with _sv_controller_conn_factory() as vconn:
            with vconn.cursor() as vcur:
                vcur.execute(f'SELECT seq_no FROM "{e2e_schema}".e2e_mirror_probe WHERE id = 1')
                seq_after_replay = int(vcur.fetchone()[0])
                if seq_after_replay != 2:
                    raise E2EMirrorError(
                        f"E2E idempotency value mismatch: expected seq_no=2 (1+1 once), got {seq_after_replay}"
                    )
        receipt["idempotency"] = {
            "first_status": idem_first.status,
            "second_status": idem_second.status,
            "seq_after_double_send": seq_after_replay,
            "ok": True,
        }

        # 3. Atomicity test: 1 valid INSERT + 1 CHECK-violating INSERT (seq_no = -1) -> entire batch rolls back!
        atomic_flush_id = f"e2e-atomic-{run_tag}"
        atomic_row_id = 90001
        atomic_payload = {
            "flush_id": atomic_flush_id,
            "source": "e2e_formal_mirror",
            "entries": [
                {
                    "seq": 1,
                    "sql": "INSERT INTO e2e_mirror_probe (id, tag, seq_no, score) VALUES (?, ?, ?, ?)",
                    "params": [atomic_row_id, "SYNTH_ROLLBACK_A", 10, 0.5],
                    "d1_meta": {"changes": 1},
                },
                {
                    "seq": 2,
                    "sql": "INSERT INTO e2e_mirror_probe (id, tag, seq_no, score) VALUES (?, ?, ?, ?)",
                    "params": [atomic_row_id + 1, "SYNTH_ROLLBACK_B", -1, 0.5],
                    "d1_meta": {"changes": 1},
                },
            ],
        }
        atomic_res = pg_apply.apply_flush(
            atomic_payload,
            conn_factory=_sv_controller_conn_factory,
            entries_translator=_entries_translator,
            breaker=breaker,
            write_outbox_on_failure=False,
        )
        if atomic_res.status != "failed" or atomic_res.error_class != "pg_23514":
            raise E2EMirrorError(
                f"E2E atomicity test expected status='failed'/error_class='pg_23514', "
                f"got status={atomic_res.status!r}/error_class={atomic_res.error_class!r}"
            )
        with _sv_controller_conn_factory() as vconn:
            with vconn.cursor() as vcur:
                vcur.execute(
                    f'SELECT COUNT(*) FROM "{e2e_schema}".e2e_mirror_probe WHERE id IN (%s, %s)',
                    (atomic_row_id, atomic_row_id + 1),
                )
                rolled_back_rows = int(vcur.fetchone()[0])
                vcur.execute(
                    f'SELECT COUNT(*) FROM "{e2e_schema}".applied_flush_v1 WHERE flush_id = %s',
                    (atomic_flush_id,),
                )
                rolled_back_flushes = int(vcur.fetchone()[0])
                if rolled_back_rows != 0 or rolled_back_flushes != 0:
                    raise E2EMirrorError(
                        f"E2E atomicity rollback incomplete: rows={rolled_back_rows} flushes={rolled_back_flushes}"
                    )
        receipt["atomicity"] = {
            "status": atomic_res.status,
            "error_class": atomic_res.error_class,
            "rolled_back_rows_remaining": rolled_back_rows,
            "rolled_back_flushes_remaining": rolled_back_flushes,
            "ok": True,
        }

        # Optional test hook to simulate a mid-run crash and prove finally cleanup still removes schema!
        if on_before_cleanup is not None:
            on_before_cleanup()

    except Exception as exc:
        probe_error = exc
    finally:
        pg_apply.MIRROR_SCHEMA = orig_mirror_schema
        if receipt["latency_ms"] is None and latencies_ms:
            receipt["latency_ms"] = {
                "iterations": len(latencies_ms),
                "p50_ms": _percentile(latencies_ms, 50.0),
                "p95_ms": _percentile(latencies_ms, 95.0),
                "min_ms": round(min(latencies_ms), 3),
                "max_ms": round(max(latencies_ms), 3),
            }

        try:
            cleanup_remaining = _drop_and_verify_zero_residue(pg_spec, e2e_schema)
            if cleanup_remaining != 0:
                cleanup_errors.append(
                    f"E2E_CLEANUP_RESIDUE: schema {e2e_schema!r} still present in information_schema.schemata ({cleanup_remaining})"
                )
        except Exception as cleanup_exc:
            safe_ce = fpc.format_safe_pg_error(cleanup_exc, dsn=pg_spec.dsn, secrets=pg_spec.secrets)
            cleanup_errors.append(f"E2E_CLEANUP_FAILED: {safe_ce}")

        if granted_temp_set_role:
            try:
                revoke_audit = _restore_role_memberships_and_verify(
                    pg_spec,
                    before_rows=setup_audit["before_rows"],
                    grant_diff=setup_audit["grant_diff"],
                    target_role="sv_controller",
                )
                temp_set_role_revoked = bool(revoke_audit["ok"])
                if not revoke_audit["ok"]:
                    warn_s = "; ".join(
                        f"{w['severity']}: {w['message']}" for w in revoke_audit["revoke_warnings"]
                    )
                    detail = (
                        f"expected={_format_membership_rows(revoke_audit['before_rows'])} "
                        f"actual={_format_membership_rows(revoke_audit['after_revoke_rows'])}"
                    )
                    if warn_s:
                        detail += f" warnings=[{warn_s}]"
                    cleanup_errors.append(f"E2E_TEMP_SET_ROLE_REVOKE_FAILED: {detail}")
            except Exception as rev_exc:
                temp_set_role_revoked = False
                safe_re = fpc.format_safe_pg_error(rev_exc, dsn=pg_spec.dsn, secrets=pg_spec.secrets)
                cleanup_errors.append(f"E2E_TEMP_SET_ROLE_REVOKE_FAILED: {safe_re}")

        receipt["temp_role_audit"] = {
            "granted_temp_set_role": granted_temp_set_role,
            "preexisting_set_option": bool(setup_audit.get("preexisting_set_option", False)),
            "before_rows": setup_audit["before_rows"],
            "after_grant_rows": setup_audit["after_grant_rows"],
            "grant_diff": setup_audit["grant_diff"],
            "after_revoke_rows": revoke_audit["after_revoke_rows"] if revoke_audit is not None else None,
            "revoke_attempts": revoke_audit["attempts"] if revoke_audit is not None else [],
            "revoke_warnings": revoke_audit["revoke_warnings"] if revoke_audit is not None else [],
        }
        receipt["cleanup"] = {
            "schema_dropped": cleanup_remaining == 0,
            "schemata_readback_count": cleanup_remaining,
            "temp_set_role_granted": granted_temp_set_role,
            "temp_set_role_revoked": temp_set_role_revoked if granted_temp_set_role else None,
            "cleanup_errors": list(cleanup_errors),
        }

    # Snapshot learning & sv_mirror row counts AFTER cleanup (best-effort on failure so receipt stays informative)
    isolation_errors: list[str] = []
    try:
        admin_after = pg_spec.open_connection(autocommit=True)
        try:
            learning_after = _snapshot_schema_counts(admin_after, "learning")
            sv_mirror_after = _snapshot_schema_counts(admin_after, "sv_mirror")
        finally:
            try:
                admin_after.close()
            except Exception:
                pass
        learning_unchanged = learning_before == learning_after
        mirror_unchanged = sv_mirror_before == sv_mirror_after
        receipt["isolation"] = {
            "learning_tables_checked": len(learning_before),
            "learning_counts_unchanged": learning_unchanged,
            "sv_mirror_tables_checked": len(sv_mirror_before),
            "sv_mirror_counts_unchanged": mirror_unchanged,
        }
        if not learning_unchanged:
            isolation_errors.append(
                "E2E_ISOLATION_VIOLATION: learning schema table row counts changed during E2E probe"
            )
        if not mirror_unchanged:
            isolation_errors.append(
                "E2E_ISOLATION_VIOLATION: sv_mirror schema table row counts changed during E2E probe"
            )
    except Exception as iso_exc:
        if probe_error is None and not cleanup_errors:
            safe_ie = fpc.format_safe_pg_error(iso_exc, dsn=pg_spec.dsn, secrets=pg_spec.secrets)
            isolation_errors.append(f"E2E_ISOLATION_READBACK_FAILED: {safe_ie}")

    all_post_errors = cleanup_errors + isolation_errors
    # CR r1 F5 + Card #972 r3: ALWAYS preserve full JSON receipt with latency/passed phases even on failure!
    if probe_error is not None and all_post_errors:
        primary_msg = fpc.format_safe_pg_error(probe_error, dsn=pg_spec.dsn, secrets=pg_spec.secrets)
        combined = f"primary_error={primary_msg} | cleanup_errors={'; '.join(all_post_errors)}"
        receipt["status"] = "E2E_FAIL"
        receipt["error"] = combined
        raise E2EMirrorError(combined, exit_code=EXIT_ERROR, receipt=receipt) from None
    if probe_error is not None:
        primary_msg = fpc.format_safe_pg_error(probe_error, dsn=pg_spec.dsn, secrets=pg_spec.secrets)
        receipt["status"] = "E2E_FAIL"
        receipt["error"] = primary_msg
        if isinstance(probe_error, E2EMirrorError):
            raise E2EMirrorError(primary_msg, exit_code=probe_error.exit_code, receipt=receipt) from None
        raise E2EMirrorError(primary_msg, exit_code=EXIT_ERROR, receipt=receipt) from None
    if all_post_errors:
        combined = "; ".join(all_post_errors)
        receipt["status"] = "E2E_FAIL"
        receipt["error"] = combined
        raise E2EMirrorError(combined, exit_code=EXIT_ERROR, receipt=receipt)

    receipt["status"] = "E2E_OK"
    return receipt


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Card #972: Formal Cloud SQL Stage 1 mirror write E2E test (hardcoded isolated sv_mirror_e2e schema). "
            "Use `cleanup-temp-role` subcommand to inspect (default dry-run) or revoke (--execute) a residual temp role grant."
        )
    )
    fpc.add_formal_target_args(parser)
    parser.add_argument("--iterations", type=int, default=10, help="Number of synthetic write batches for p50/p95 (default: 10).")
    parser.add_argument("--execute", action="store_true", help="Required to run E2E writes against --formal-target.")
    parser.add_argument("--out", type=Path, default=None, help="Optional output path for JSON receipt.")
    return parser


def build_cleanup_temp_role_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="e2e_formal_mirror.py cleanup-temp-role",
        description="Inspect (default dry-run) or revoke (--execute) residual temp SET ROLE sv_controller grant.",
    )
    fpc.add_formal_target_args(parser)
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Execute the planned REVOKE (default is read-only dry-run).",
    )
    parser.add_argument("--out", type=Path, default=None, help="Optional output path for JSON receipt.")
    return parser


def _write_receipt_file(out_path: Path, redacted: Any) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_suffix(out_path.suffix + f".tmp.{os.getpid()}")
    tmp.write_text(json.dumps(redacted, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, out_path)


def main(argv: list[str] | None = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    is_cleanup_cmd = bool(raw_argv and raw_argv[0] == "cleanup-temp-role")
    if is_cleanup_cmd:
        args = build_cleanup_temp_role_parser().parse_args(raw_argv[1:])
    else:
        args = build_parser().parse_args(raw_argv)

    if args.out is not None and args.out.exists():
        args.out.unlink()

    dsn_for_redact = ""
    secrets: list[str] = []
    pg_spec: fpc.PgConnSpec | None = None

    try:
        if (not is_cleanup_cmd) and args.formal_target and not args.execute:
            # Validate mutual exclusion and target args BEFORE refusing missing --execute
            fpc.assert_formal_target_args(args.formal_instance, args.formal_db, args.formal_proxy_port)
            fpc.assert_formal_env_clean()
            raise E2EMirrorError("REFUSED: --formal-target E2E write probe requires --execute", exit_code=EXIT_REFUSED)

        pg_spec = fpc.resolve_cli_pg_target(
            args,
            require_connection=True,
            require_local_test_dsn=True,
        )
        assert pg_spec is not None
        dsn_for_redact = pg_spec.dsn
        secrets.extend(pg_spec.secrets)

        if is_cleanup_cmd:
            receipt = cmd_cleanup_temp_role(pg_spec, execute=args.execute)
        else:
            receipt = run_e2e_probe(
                pg_spec,
                iterations=args.iterations,
            )
    except E2EMirrorError as exc:
        msg = fpc.sanitize_error_text(str(exc), dsn=dsn_for_redact, secrets=secrets)
        # Card #972 r3: ALWAYS write partial JSON receipt (preserving latency & completed phases!) even on failure!
        if exc.receipt is not None:
            redacted_fail = fpc.redact_json_obj(exc.receipt, dsn=dsn_for_redact, secrets=secrets)
            if args.out is not None:
                _write_receipt_file(args.out, redacted_fail)
            print(json.dumps(redacted_fail, indent=2, ensure_ascii=False))
        sys.stderr.write(f"E2E_FORMAL_MIRROR_FAILED: {msg}\n")
        return exc.exit_code
    except RuntimeError as exc:
        msg = fpc.sanitize_error_text(str(exc), dsn=dsn_for_redact, secrets=secrets)
        sys.stderr.write(f"E2E_FORMAL_MIRROR_FAILED: {msg}\n")
        return EXIT_REFUSED
    except Exception as exc:
        msg = fpc.format_safe_pg_error(exc, dsn=dsn_for_redact, secrets=secrets)
        sys.stderr.write(f"E2E_FORMAL_MIRROR_FAILED: {msg}\n")
        return EXIT_ERROR
    finally:
        pg_spec = None

    redacted = fpc.redact_json_obj(receipt, dsn=dsn_for_redact, secrets=secrets)
    if args.out is not None:
        _write_receipt_file(args.out, redacted)
    print(json.dumps(redacted, indent=2, ensure_ascii=False))
    if (not is_cleanup_cmd) and isinstance(redacted, dict):
        tra = redacted.get("temp_role_audit")
        if isinstance(tra, dict) and tra.get("preexisting_set_option"):
            sys.stderr.write(
                "WARNING: preexisting SET ROLE sv_controller grant detected (granted_temp_set_role=false); "
                "run cleanup-temp-role first if residual.\n"
            )
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
