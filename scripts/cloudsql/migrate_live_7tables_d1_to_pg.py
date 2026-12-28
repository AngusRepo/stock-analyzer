#!/usr/bin/env python3
"""LOCAL VERIFICATION TOOL ONLY — NOT FOR FORMAL PRODUCTION CUTOVER (Card #980 / SA #4).

⚠️ DO NOT USE THIS SCRIPT FOR FORMAL PRODUCTION DATA MIGRATION.
Formal 1/9 production cutover for these 7 tables runs together with all other `execution`
tables through Card #958's unified export/import/parity pipeline. This script exists solely
as an offline/local PG16 parity verification tool and UNCONDITIONALLY REFUSES connecting to
any formal/production PostgreSQL database (requires local host + database name containing
'test' + sentinel table `public._sv_parity_test_db_marker`, with no override).

Local verification flow across all 7 live control/ledger/intake/lease tables:
  1. Fail-closed submission-paused precondition (verifies D1 live_submission_control_v1
     full hash chain AND confirms latest action == 'pause', plus live_intake_lease_v1 idle).
  2. Atomic single-transaction insert into local test PostgreSQL `execution.*` while preserving
     ALL PG triggers (never drops/disables triggers, never TRUNCATEs; verifies genesis seed row
     and replays chained rows in strict sequence order).
  3. Readback verification BEFORE commit across all 7 tables comparing BOTH
     exact row count AND canonical content SHA-256 (fails closed on ANY mismatch before
     reporting ready_to_resume=True). Defaults to preview (rolls back unless --apply is passed).
  4. Zero leakage of amounts, account numbers, SQL, bound params, or DSNs in reports/logs.
"""
from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import math
import os
import sqlite3
import sys
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
if str(REPO_ROOT / "ml-controller") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "ml-controller"))

import pg_catalog_diff as pcd  # noqa: E402

D1QueryFn = Callable[[str, list[Any] | None], list[dict[str, Any]]]

GENESIS_SHA256 = "0" * 64
CONTROL_HASH_COLUMNS: tuple[str, ...] = (
    "sequence",
    "action",
    "request_id",
    "actor",
    "reason",
    "approval_scope",
    "approval_expires_at",
    "gate_receipt_sha256",
    "created_at",
    "previous_sha256",
)


@dataclasses.dataclass(frozen=True)
class TableSpec:
    name: str
    columns: tuple[str, ...]
    pk_columns: tuple[str, ...]
    int_columns: frozenset[str] = frozenset()
    float_columns: frozenset[str] = frozenset()


LIVE_7_TABLES: tuple[TableSpec, ...] = (
    TableSpec(
        name="live_submission_control_v1",
        columns=(
            "sequence",
            "action",
            "request_id",
            "actor",
            "reason",
            "approval_scope",
            "approval_expires_at",
            "gate_receipt_sha256",
            "created_at",
            "previous_sha256",
            "row_sha256",
        ),
        pk_columns=("sequence",),
        int_columns=frozenset({"sequence"}),
    ),
    TableSpec(
        name="live_account_observations_v1",
        columns=("account_scope", "request_id", "observed_at", "sha256", "payload_json"),
        pk_columns=("account_scope", "request_id"),
    ),
    TableSpec(
        name="live_cash_flows_v1",
        columns=(
            "flow_id",
            "account_scope",
            "flow_date",
            "kind",
            "amount",
            "source",
            "evidence_sha256",
            "recorded_at",
        ),
        pk_columns=("flow_id",),
        float_columns=frozenset({"amount"}),
    ),
    TableSpec(
        name="live_daily_snapshots_v1",
        columns=(
            "account_scope",
            "business_date",
            "observation_sha256",
            "cash",
            "unsettled_net",
            "positions_value",
            "nav",
            "net_external_flow",
            "return_index",
            "peak_return_index",
            "drawdown",
            "marks_json",
            "payload_sha256",
            "created_at",
        ),
        pk_columns=("account_scope", "business_date"),
        float_columns=frozenset(
            {
                "cash",
                "unsettled_net",
                "positions_value",
                "nav",
                "net_external_flow",
                "return_index",
                "peak_return_index",
                "drawdown",
            }
        ),
    ),
    TableSpec(
        name="live_intake_orders_v1",
        columns=(
            "paper_order_ref",
            "trade_date",
            "symbol",
            "side",
            "paper_shares",
            "live_shares",
            "idempotency_key",
            "conversion_json",
            "conversion_sha256",
            "status",
            "status_reason",
            "sent_on",
            "writer",
            "created_at",
            "updated_at",
        ),
        pk_columns=("paper_order_ref",),
        int_columns=frozenset({"paper_shares", "live_shares"}),
    ),
    TableSpec(
        name="live_intake_alert_state_v1",
        columns=("alert", "alert_day", "reason", "token", "writer", "updated_at"),
        pk_columns=("alert", "alert_day", "reason"),
    ),
    TableSpec(
        name="live_intake_lease_v1",
        columns=(
            "lease_key",
            "holder_id",
            "state",
            "acquired_at",
            "expires_at",
            "expired_takeover",
            "last_success_at",
            "last_status",
            "writer",
            "updated_at",
        ),
        pk_columns=("lease_key",),
        int_columns=frozenset({"expired_takeover"}),
    ),
)

# Fixed lexicographic lock order to avoid deadlocks with runtime writers.
_CUTOVER_LOCK_KEYS: tuple[str, ...] = (
    "execution:live_intake_alert_state:v1",
    "execution:live_intake_lease:v1",
    "execution:live_ledger_and_nav:v1",
    "execution:live_submission_control:v1",
)
CUTOVER_PG_LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '5s'"


class CutoverPreconditionError(RuntimeError):
    """Fail-closed precondition violation before copying rows."""


class CutoverVerificationError(RuntimeError):
    """Fail-closed post-copy row-count or content SHA-256 verification failure."""


def _control_row_sha256(row: Mapping[str, Any]) -> str:
    body = {k: row.get(k) for k in CONTROL_HASH_COLUMNS}
    return hashlib.sha256(
        json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _normalize_cell(spec: TableSpec, col: str, value: Any) -> Any:
    if value is None:
        return None
    if col in spec.int_columns:
        num = int(value)
        if num != value:  # 不可以把 10.7 股默默搬成 10 股
            raise CutoverVerificationError(f"non_integer_value:{spec.name}:{col}")
        return num
    if col in spec.float_columns:
        num = float(value)
        if not math.isfinite(num):
            raise CutoverVerificationError(f"non_finite_float:{spec.name}:{col}")
        return 0.0 if num == 0.0 else num
    return str(value)


def normalize_table_rows(spec: TableSpec, rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    normalized: list[dict[str, Any]] = []
    for raw in rows:
        item = {col: _normalize_cell(spec, col, raw.get(col)) for col in spec.columns}
        normalized.append(item)
    normalized.sort(key=lambda r: tuple(r[pk] for pk in spec.pk_columns))
    return normalized


def compute_table_content_sha256(spec: TableSpec, rows: Sequence[Mapping[str, Any]]) -> str:
    """Deterministic SHA-256 over PK-sorted canonical JSON rows."""
    normalized = normalize_table_rows(spec, rows)
    h = hashlib.sha256()
    for row in normalized:
        tuple_vals = [row[col] for col in spec.columns]
        line = json.dumps(tuple_vals, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        h.update(line.encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()


def verify_control_chain_paused(rows: Sequence[Mapping[str, Any]], *, label: str) -> dict[str, Any]:
    """Fail-closed check: control chain MUST be non-empty, hash-valid, and paused."""
    ordered = sorted((dict(r) for r in rows), key=lambda r: int(r["sequence"]))
    if not ordered:
        raise CutoverPreconditionError(f"{label}:live_submission_control_empty")
    prev = GENESIS_SHA256
    for idx, row in enumerate(ordered, start=1):
        seq = int(row["sequence"])
        if seq != idx or row.get("previous_sha256") != prev or row.get("row_sha256") != _control_row_sha256(row):
            raise CutoverPreconditionError(f"{label}:live_submission_control_chain_invalid")
        prev = str(row["row_sha256"])
    if ordered[0].get("action") != "pause":
        raise CutoverPreconditionError(f"{label}:live_submission_control_seed_invalid")
    latest = ordered[-1]
    if latest.get("action") != "pause":
        raise CutoverPreconditionError(
            f"{label}:submission_must_be_paused_before_cutover:latest_action={latest.get('action')}"
        )
    return {
        "chain_length": len(ordered),
        "latest_sequence": int(latest["sequence"]),
        "latest_action": str(latest["action"]),
        "latest_sha256": str(latest["row_sha256"]),
    }


def _fetch_d1_table(d1_query_fn: D1QueryFn, spec: TableSpec) -> list[dict[str, Any]]:
    cols = ", ".join(spec.columns)
    order_by = ", ".join(spec.pk_columns)
    raw = d1_query_fn(f"SELECT {cols} FROM {spec.name} ORDER BY {order_by}", [])
    return normalize_table_rows(spec, raw)


def _fetch_pg_table(cur: Any, spec: TableSpec) -> list[dict[str, Any]]:
    cols = ", ".join(f'"{c}"' for c in spec.columns)
    order_by = ", ".join(f'"{c}"' for c in spec.pk_columns)
    cur.execute(f'SELECT {cols} FROM "execution"."{spec.name}" ORDER BY {order_by}')
    raw = [dict(zip(spec.columns, row)) for row in cur.fetchall()]
    return normalize_table_rows(spec, raw)


_ALLOWED_LOCAL_PG_HOSTS: frozenset[str] = frozenset({"", "localhost", "127.0.0.1", "::1"})


def assert_local_test_pg_connection(pg_conn: Any) -> None:
    """SA #4 hard guard (NO override): unconditionally refuse formal/production PG connections.

    Blocks both direct remote hosts AND local Cloud SQL Auth Proxy tunnels pointed at a
    formal database by requiring ALL THREE:
      1. Localhost / Unix-socket host (when connection info exposes host).
      2. `current_database()` contains 'test' (case-insensitive).
      3. Sentinel table `public._sv_parity_test_db_marker` exists on the target DB.
    """
    info = getattr(pg_conn, "info", None)
    if info is not None:
        raw_host = str(getattr(info, "host", "") or "").strip()
        if raw_host and raw_host.lower() not in _ALLOWED_LOCAL_PG_HOSTS and not raw_host.startswith("/"):
            raise CutoverPreconditionError("formal_pg_connection_refused:non_local_host")
        raw_db = str(getattr(info, "dbname", "") or "").strip()
        if raw_db and "test" not in raw_db.lower():
            raise CutoverPreconditionError("formal_pg_connection_refused:non_test_database")

    with pg_conn.cursor() as cur:
        cur.execute("SELECT current_database(), to_regclass('public._sv_parity_test_db_marker')")
        row = cur.fetchone()
    try:
        pg_conn.rollback()
    except Exception:
        pass
    db_name = str(row[0] or "").strip() if row else ""
    marker = row[1] if row and len(row) > 1 else None
    if "test" not in db_name.lower():
        raise CutoverPreconditionError("formal_pg_connection_refused:non_test_database")
    if not marker:
        raise CutoverPreconditionError("formal_pg_connection_refused:missing_local_test_db_marker")


def migrate_and_verify_live_7tables(
    *,
    d1_query_fn: D1QueryFn,
    pg_conn: Any,
    require_lease_idle: bool = True,
    post_copy_hook: Callable[[Any], None] | None = None,
    apply: bool = True,
) -> dict[str, Any]:
    """Copy all 7 live tables from local D1/SQLite export to a local test PG `execution.*` DB and verify parity.

    LOCAL VERIFICATION ONLY (SA #4): refuses any formal/production PostgreSQL connection before
    touching any table. Formal cutover runs via Card #958.

    Args:
        d1_query_fn: Read-only query function `(sql, params) -> list[dict]` on execution D1/SQLite.
        pg_conn: Live psycopg 3 connection to a local test PG16 database (with `_sv_parity_test_db_marker`).
        require_lease_idle: If True (default), refuse cutover while `live_intake_lease_v1` is `active`.
        post_copy_hook: Optional test hook executed after the copy and before readback verification
            (used in negative tests to inject row-count or content tampering and prove fail-closed).
    """
    # 0. SA #4: Unconditionally refuse formal/production PG connections BEFORE any read/write.
    assert_local_test_pg_connection(pg_conn)

    # 1. Read all 7 tables from D1 source and enforce pause/idle preconditions BEFORE any PG write.
    d1_rows_by_table: dict[str, list[dict[str, Any]]] = {}
    d1_sha_by_table: dict[str, str] = {}
    for spec in LIVE_7_TABLES:
        rows = _fetch_d1_table(d1_query_fn, spec)
        d1_rows_by_table[spec.name] = rows
        d1_sha_by_table[spec.name] = compute_table_content_sha256(spec, rows)

    d1_control_summary = verify_control_chain_paused(
        d1_rows_by_table["live_submission_control_v1"],
        label="d1_source",
    )

    if require_lease_idle:
        lease_rows = d1_rows_by_table["live_intake_lease_v1"]
        for lr in lease_rows:
            if str(lr.get("state") or "") != "idle":
                raise CutoverPreconditionError(
                    f"d1_source:live_intake_lease_must_be_idle:state={lr.get('state')}"
                )

    # 2. Single-transaction atomic copy into PG `execution.*` (preserving all triggers!).
    try:
        with pg_conn.cursor() as cur:
            cur.execute(CUTOVER_PG_LOCK_TIMEOUT_SQL)
            for lock_key in _CUTOVER_LOCK_KEYS:
                cur.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                    (lock_key,),
                )

            for spec in LIVE_7_TABLES:
                existing_pg = _fetch_pg_table(cur, spec)
                src_rows = d1_rows_by_table[spec.name]

                if spec.name == "live_submission_control_v1":
                    # Migration 0005 seeds sequence=1; allow identical genesis seed row and append seq>=2.
                    if existing_pg:
                        if len(existing_pg) > len(src_rows):
                            raise CutoverPreconditionError(
                                f"pg_target_not_empty:{spec.name}:pg_rows={len(existing_pg)}"
                            )
                        for idx, pg_r in enumerate(existing_pg):
                            if pg_r != src_rows[idx]:
                                raise CutoverPreconditionError(
                                    f"pg_target_seed_mismatch:{spec.name}:sequence={pg_r.get('sequence')}"
                                )
                        rows_to_insert = src_rows[len(existing_pg) :]
                    else:
                        rows_to_insert = src_rows
                else:
                    # 重跑：內容已經一模一樣就不再寫；不一樣才停下。
                    if existing_pg and existing_pg != src_rows:
                        raise CutoverPreconditionError(
                            f"pg_target_not_empty:{spec.name}:pg_rows={len(existing_pg)}"
                        )
                    rows_to_insert = [] if existing_pg else src_rows

                if rows_to_insert:
                    col_list = ", ".join(f'"{c}"' for c in spec.columns)
                    placeholders = ", ".join("%s" for _ in spec.columns)
                    insert_sql = f'INSERT INTO "execution"."{spec.name}" ({col_list}) VALUES ({placeholders})'
                    for row in rows_to_insert:
                        cur.execute(insert_sql, tuple(row[c] for c in spec.columns))

        if post_copy_hook is not None:
            post_copy_hook(pg_conn)

        # 3. 提交前先讀回比對；不對就整批退掉，才能重跑。Readback verification across all 7 tables (row count + SHA-256).
        table_reports: list[dict[str, Any]] = []
        mismatches: list[str] = []
        pg_control_rows: list[dict[str, Any]] = []
        with pg_conn.cursor() as cur:
            for spec in LIVE_7_TABLES:
                pg_rows = _fetch_pg_table(cur, spec)
                if spec.name == "live_submission_control_v1":
                    pg_control_rows = pg_rows
                pg_sha = compute_table_content_sha256(spec, pg_rows)
                d1_rows = d1_rows_by_table[spec.name]
                d1_sha = d1_sha_by_table[spec.name]
                count_ok = len(d1_rows) == len(pg_rows)
                sha_ok = d1_sha == pg_sha
                matched = count_ok and sha_ok
                if not matched:
                    mismatches.append(
                        f"{spec.name}:count({len(d1_rows)}!={len(pg_rows)})"
                        if not count_ok
                        else f"{spec.name}:sha256_mismatch"
                    )
                table_reports.append(
                    {
                        "table": spec.name,
                        "d1_rows": len(d1_rows),
                        "pg_rows": len(pg_rows),
                        "d1_sha256": d1_sha,
                        "pg_sha256": pg_sha,
                        "count_matched": count_ok,
                        "sha256_matched": sha_ok,
                        "matched": matched,
                    }
                )

        if mismatches:
            raise CutoverVerificationError(f"backfill_parity_mismatch:{','.join(mismatches)}")

        pg_control_summary = verify_control_chain_paused(pg_control_rows, label="pg_readback")
        if pg_control_summary != d1_control_summary:
            raise CutoverVerificationError("backfill_control_chain_summary_mismatch")

        if apply:
            pg_conn.commit()
        else:
            pg_conn.rollback()
    except Exception:
        try:
            pg_conn.rollback()
        except Exception:
            pass
        raise


    return {
        "schema_version": "live-7tables-cutover-verification-v1",
        "status": "VERIFIED_READY_FOR_CUTOVER" if apply else "DRY_RUN_VERIFIED_NOTHING_WRITTEN",
        "applied": apply,
        "ready_to_resume": apply,
        "submission_paused_verified": True,
        "table_count": len(table_reports),
        "d1_control": d1_control_summary,
        "pg_control": pg_control_summary,
        "tables": table_reports,
    }


def make_sqlite_query_fn(sqlite_conn: sqlite3.Connection) -> D1QueryFn:
    sqlite_conn.row_factory = sqlite3.Row

    def _query(sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        cur = sqlite_conn.execute(sql, list(params or []))
        return [dict(r) for r in cur.fetchall()]

    return _query


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "LOCAL VERIFICATION ONLY (Card #980 / SA #4): Copy & verify 7 live execution tables "
            "into a local test PG16 DB. Refuses formal/prod DBs; formal 1/9 cutover uses Card #958."
        )
    )
    parser.add_argument("--sqlite-path", required=True, help="Source SQLite export of execution D1")
    parser.add_argument(
        "--pg-dsn-env",
        default="CLOUDSQL_TEST_PG_DSN",
        help="Environment variable holding local PG16 test DSN (default: CLOUDSQL_TEST_PG_DSN)",
    )
    parser.add_argument(
        "--allow-active-lease",
        action="store_true",
        help="Skip live_intake_lease_v1 idle check (default: require idle)",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write to PG (default: preview, copy + verify inside one transaction, then roll back)",
    )
    args = parser.parse_args(argv)

    dsn = os.environ.get(args.pg_dsn_env, "").strip()
    if not dsn:
        raise SystemExit(f"FAIL-CLOSED: {args.pg_dsn_env} is not set")
    pcd.assert_safe_local_test_dsn(dsn)

    import psycopg  # type: ignore[import-not-found]

    sqlite_conn = sqlite3.connect(args.sqlite_path)
    try:
        with psycopg.connect(dsn, autocommit=False) as pg_conn:
            report = migrate_and_verify_live_7tables(
                d1_query_fn=make_sqlite_query_fn(sqlite_conn),
                pg_conn=pg_conn,
                require_lease_idle=not args.allow_active_lease,
                apply=args.apply,
            )
    finally:
        sqlite_conn.close()

    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
