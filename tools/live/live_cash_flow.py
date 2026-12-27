#!/usr/bin/env python3
"""Card #963 W2 / CR r1 F3: Live cash-flow & cash-dividend CLI (dry-run by default; --apply writes).

Operator: M1-c (every write requires Wei go).
Fields follow docs/live/LIVE_LEDGER_RUNBOOK.md §2:
  - flow_id         (1..128 chars, unique; idempotent on exact match, conflict on mismatch)
  - account_scope   (live:sinopac:<64-hex>)
  - flow_date       (YYYY-MM-DD, actual broker posting date; already-closed dates rejected for deposit/withdrawal)
  - kind            (deposit | withdrawal | cash_dividend)
  - amount          (whole-NT$ integer; >0 for deposit/cash_dividend, <0 for withdrawal)
  - source          (wei_manual | broker_statement)
  - evidence_sha256 (64-hex SHA-256 of broker statement / transfer receipt; or --evidence-file)

Backends (explicit --target required unless --sqlite-path is provided):
  - --target d1: execution D1 (via DomainD1Client(D1DataDomain.EXECUTION)); never auto-switches to PG
  - --target pg: PostgreSQL 16 with W5 pg_advisory_xact_lock keyed on account_scope and 5s lock_timeout
    (reads --pg-dsn or CLOUDSQL_EXECUTION_PG_DSN)
  - --sqlite-path <path>: local SQLite file (offline tests / dry-run rehearsals)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sqlite3
import sys
from pathlib import Path
from typing import Any, Sequence

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

from services.live_ledger import (  # noqa: E402
    CASH_FLOW_KINDS,
    LIVE_LEDGER_LOCK_TIMEOUT,
    LiveLedger,
    PgLiveLedger,
    _SHA256,
    _iso_day,
    _scope,
    next_tw_trading_day,
)


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _validate_inputs(
    *,
    flow_id: str,
    account_scope: str,
    flow_date: str,
    kind: str,
    amount: str | int | float,
    source: str,
    evidence_sha256: str,
) -> dict[str, Any]:
    clean_id = str(flow_id or "").strip()
    if not clean_id or len(clean_id) > 128:
        raise ValueError("live_cash_flow_id_invalid")
    scope = _scope(account_scope)
    clean_date = _iso_day(flow_date, "flow_date")
    clean_kind = str(kind or "").strip()
    if clean_kind not in CASH_FLOW_KINDS:
        raise ValueError("live_cash_flow_sign_invalid")
    if isinstance(amount, bool):
        raise ValueError("live_cash_flow_amount_not_whole_twd")
    if isinstance(amount, str):
        raw_amount = amount.strip()
        if not re.fullmatch(r"[+-]?\d+", raw_amount):
            raise ValueError("live_cash_flow_amount_not_whole_twd")
        parsed_amount = float(int(raw_amount))
    else:
        parsed_amount = float(amount)
        if not parsed_amount.is_integer():
            raise ValueError("live_cash_flow_amount_not_whole_twd")
    valid_sign = (
        (clean_kind == "deposit" and parsed_amount > 0)
        or (clean_kind == "withdrawal" and parsed_amount < 0)
        or (clean_kind in {"cash_dividend", "commission_rebate"} and parsed_amount > 0)
    )
    if not valid_sign:
        raise ValueError("live_cash_flow_sign_invalid")
    clean_source = str(source or "").strip()
    clean_sha = str(evidence_sha256 or "").strip().lower()
    if clean_source not in {"wei_manual", "broker_statement"} or not _SHA256.fullmatch(clean_sha):
        raise ValueError("live_cash_flow_evidence_invalid")
    return {
        "flow_id": clean_id,
        "account_scope": scope,
        "flow_date": clean_date,
        "kind": clean_kind,
        "amount": int(parsed_amount),
        "source": clean_source,
        "evidence_sha256": clean_sha,
    }


def _is_pg_cutover_active() -> bool:
    return str(os.environ.get("EXECUTION_PG_CUTOVER_ACTIVE") or "").strip().lower() in {"1", "true", "yes"}


def _open_ledger(
    *,
    target: str | None = None,
    sqlite_path: str | None = None,
    pg_dsn: str | None = None,
    pg_schema: str | None = "execution",
) -> tuple[Any, Any]:
    if sqlite_path:
        if target and target != "sqlite":
            raise ValueError("live_cash_flow_target_conflict")
        conn = sqlite3.connect(sqlite_path)
        conn.row_factory = sqlite3.Row

        def query(sql: str, params: list[Any], timeout: float) -> list[dict[str, Any]]:
            return [dict(row) for row in conn.execute(sql, params).fetchall()]

        def execute(sql: str, params: list[Any], timeout: float) -> dict[str, Any]:
            conn.execute(sql, params)
            conn.commit()
            return {"ok": True}

        return LiveLedger(query=query, execute=execute), conn

    resolved_target = str(target or "").strip().lower()
    if resolved_target not in {"d1", "pg"}:
        raise ValueError("live_cash_flow_target_required")

    if resolved_target == "pg":
        # SA G1 ruling: refuse --target pg by default before execution cutover (1/9-1/10)
        # so an operator cannot accidentally write to unread PG before cutover.
        if not _is_pg_cutover_active():
            raise ValueError("live_cash_flow_pg_cutover_not_active")
        resolved_dsn = (pg_dsn or os.environ.get("CLOUDSQL_EXECUTION_PG_DSN") or "").strip()
        if not resolved_dsn:
            raise ValueError("live_cash_flow_pg_dsn_required")
        import psycopg

        return (
            PgLiveLedger(
                connect=lambda: psycopg.connect(resolved_dsn),
                schema=pg_schema,
                lock_timeout=LIVE_LEDGER_LOCK_TIMEOUT,
            ),
            None,
        )

    # Explicit --target d1: NEVER implicitly switch to PG even when CLOUDSQL_EXECUTION_PG_DSN is set.
    return LiveLedger(), None


def _next_open_date_hint(latest_closed_date: str | None, is_holiday: Any = None) -> dict[str, Any]:
    if not latest_closed_date:
        return {}
    holiday_fn = is_holiday
    if holiday_fn is None:
        def holiday_fn(_day: str) -> bool:
            return False
    next_day = next_tw_trading_day(latest_closed_date, holiday_fn)
    return {
        "latest_closed_date": latest_closed_date,
        "next_open_trading_date": next_day,
        "hint": f"Use --flow-date {next_day} (next unclosed trading date after {latest_closed_date})",
    }


def _dry_run_check(ledger: Any, validated: dict[str, Any], *, is_holiday: Any = None) -> dict[str, Any]:
    scope = validated["account_scope"]
    flow_date = validated["flow_date"]
    latest = ledger.previous_snapshot(scope, "9999-12-31")
    latest_closed_date = str(latest["business_date"]) if latest is not None else None
    existing = ledger._flow(validated["flow_id"]) if hasattr(ledger, "_flow") else None

    if existing is not None:
        mismatch = any(
            (float(existing[k]) != float(v) if k == "amount" else existing[k] != v)
            for k, v in validated.items()
        )
        if mismatch:
            return {
                "ok": False,
                "mode": "dry_run",
                "applied": False,
                "reason": "live_cash_flow_conflict",
                "latest_closed_date": latest_closed_date,
                "payload": validated,
            }
        return {
            "ok": True,
            "mode": "dry_run",
            "applied": False,
            "idempotent_existing": True,
            "latest_closed_date": latest_closed_date,
            "payload": validated,
        }

    # CR r2 R5: Reject ALL kinds (deposit, withdrawal, cash_dividend, commission_rebate)
    # for any flow_date <= latest_closed_date and print the next open trading date to use.
    if latest_closed_date is not None and latest_closed_date >= flow_date:
        return {
            "ok": False,
            "mode": "dry_run",
            "applied": False,
            "reason": "live_cash_flow_date_already_closed",
            **_next_open_date_hint(latest_closed_date, is_holiday=is_holiday),
            "payload": validated,
        }

    return {
        "ok": True,
        "mode": "dry_run",
        "applied": False,
        "idempotent_existing": False,
        "latest_closed_date": latest_closed_date,
        "payload": validated,
    }


def run_cli(
    argv: Sequence[str] | None = None,
    *,
    ledger: Any = None,
    is_holiday: Any = None,
) -> tuple[int, dict[str, Any]]:
    parser = argparse.ArgumentParser(
        description="Record a cash flow / cash dividend / commission rebate into live_cash_flows_v1 (dry-run by default; --apply writes)."
    )
    parser.add_argument("--flow-id", required=True, help="Unique flow ID (1..128 chars)")
    parser.add_argument("--account-scope", required=True, help="live:sinopac:<64-hex>")
    parser.add_argument("--flow-date", required=True, help="Unclosed posting date (YYYY-MM-DD)")
    parser.add_argument("--kind", required=True, choices=["deposit", "withdrawal", "cash_dividend", "commission_rebate"])
    parser.add_argument("--amount", required=True, help="Whole NT$ integer (>0 deposit/cash_dividend/commission_rebate, <0 withdrawal)")
    parser.add_argument("--source", required=True, choices=["wei_manual", "broker_statement"])
    parser.add_argument("--evidence-sha256", default="", help="64-hex SHA-256 of receipt/statement")
    parser.add_argument("--evidence-file", default="", help="Optional local file to hash as evidence_sha256")
    parser.add_argument("--apply", action="store_true", help="Write to ledger (default is dry-run check only)")
    parser.add_argument(
        "--target",
        choices=["d1", "pg"],
        default="",
        help="Explicit backend target (d1 or pg); required unless --sqlite-path is set",
    )
    parser.add_argument("--sqlite-path", default="", help="Optional local SQLite DB path (offline testing)")
    parser.add_argument("--pg-dsn", default="", help="Optional PostgreSQL DSN (requires --target pg)")
    parser.add_argument("--pg-schema", default="execution", help="PostgreSQL schema name (default: execution)")
    args = parser.parse_args(list(argv) if argv is not None else None)

    evidence_sha = str(args.evidence_sha256 or "").strip().lower()
    if args.evidence_file:
        evidence_path = Path(args.evidence_file)
        if not evidence_path.is_file():
            return 2, {"ok": False, "mode": "apply" if args.apply else "dry_run", "applied": False, "reason": "evidence_file_not_found"}
        computed = _sha256_file(evidence_path)
        if evidence_sha and evidence_sha != computed:
            return 2, {"ok": False, "mode": "apply" if args.apply else "dry_run", "applied": False, "reason": "evidence_sha256_mismatch"}
        evidence_sha = computed

    try:
        validated = _validate_inputs(
            flow_id=args.flow_id,
            account_scope=args.account_scope,
            flow_date=args.flow_date,
            kind=args.kind,
            amount=args.amount,
            source=args.source,
            evidence_sha256=evidence_sha,
        )
    except ValueError as exc:
        return 2, {
            "ok": False,
            "mode": "apply" if args.apply else "dry_run",
            "applied": False,
            "reason": str(exc),
        }

    close_conn = None
    try:
        active_ledger = ledger
        if active_ledger is None:
            active_ledger, close_conn = _open_ledger(
                target=args.target or None,
                sqlite_path=args.sqlite_path or None,
                pg_dsn=args.pg_dsn or None,
                pg_schema=args.pg_schema or None,
            )

        if not args.apply:
            result = _dry_run_check(active_ledger, validated, is_holiday=is_holiday)
            return (0 if result["ok"] else 1), result

        saved = active_ledger.record_cash_flow(
            flow_id=validated["flow_id"],
            account_scope=validated["account_scope"],
            flow_date=validated["flow_date"],
            kind=validated["kind"],
            amount=float(validated["amount"]),
            source=validated["source"],
            evidence_sha256=validated["evidence_sha256"],
        )
        return 0, {
            "ok": True,
            "mode": "apply",
            "applied": True,
            "record": saved,
        }
    except (ValueError, TimeoutError, RuntimeError) as exc:
        reason = str(exc)
        extra: dict[str, Any] = {}
        if reason == "live_cash_flow_date_already_closed" and active_ledger is not None:
            try:
                latest = active_ledger.previous_snapshot(validated["account_scope"], "9999-12-31")
                latest_closed_date = str(latest["business_date"]) if latest is not None else None
                extra = _next_open_date_hint(latest_closed_date, is_holiday=is_holiday)
            except Exception:
                pass
        return 1, {
            "ok": False,
            "mode": "apply" if args.apply else "dry_run",
            "applied": False,
            "reason": reason,
            **extra,
        }
    finally:
        if close_conn is not None:
            close_conn.close()


def main(argv: Sequence[str] | None = None) -> int:
    code, payload = run_cli(argv)
    print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
