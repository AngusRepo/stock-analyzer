#!/usr/bin/env python3
"""Card #963 CR r2 R3 + SA Ruling #1: M1-c manual confirmation CLI for ex-rights / stock dividend /
capital reduction / cash capital increase events (dry-run by default; --apply writes).

Operator: M1-c (every write requires Wei's verbatim approval text & evidence SHA-256).
Zero new D1 migrations: append-only records are stored in `broker_execution_events`
(`event_type='RECOVERY'`, `source='live_corporate_action_confirmation'`, `event_status='confirmed'`),
and PG writes acquire the shared `pg_advisory_xact_lock(account_scope)` with `5s` lock_timeout.

Backends (explicit --target required unless --sqlite-path is provided):
  - --target d1: execution D1 (via DomainD1Client(D1DataDomain.EXECUTION)); never auto-switches to PG
  - --target pg: PostgreSQL 16 with W5 pg_advisory_xact_lock(account_scope) + 5s lock_timeout
  - --sqlite-path <path>: local SQLite file (offline testing / dry-run rehearsals)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
from pathlib import Path
from typing import Any, Sequence

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

from services.live_ledger import (  # noqa: E402
    CORPORATE_ACTION_CONFIRMATION_TYPES,
    LIVE_LEDGER_LOCK_TIMEOUT,
    LiveLedger,
    PgLiveLedger,
    next_tw_trading_day,
    validate_corporate_action_confirmation,
)


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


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
            raise ValueError("live_corporate_action_confirm_target_conflict")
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
        raise ValueError("live_corporate_action_confirm_target_required")

    if resolved_target == "pg":
        # SA G1 ruling: refuse --target pg by default before execution cutover (1/9-1/10).
        if not _is_pg_cutover_active():
            raise ValueError("live_corporate_action_confirm_pg_cutover_not_active")
        resolved_dsn = (pg_dsn or os.environ.get("CLOUDSQL_EXECUTION_PG_DSN") or "").strip()
        if not resolved_dsn:
            raise ValueError("live_corporate_action_confirm_pg_dsn_required")
        import psycopg

        return (
            PgLiveLedger(
                connect=lambda: psycopg.connect(resolved_dsn),
                schema=pg_schema,
                lock_timeout=LIVE_LEDGER_LOCK_TIMEOUT,
            ),
            None,
        )

    return LiveLedger(), None


def _dry_run_check(ledger: Any, validated: dict[str, Any], *, is_holiday: Any = None) -> dict[str, Any]:
    scope = validated["account_scope"]
    day = validated["business_date"]
    latest = ledger.previous_snapshot(scope, "9999-12-31")
    latest_closed_date = str(latest["business_date"]) if latest is not None else None
    existing = ledger.get_corporate_action_confirmation(validated["confirmation_id"])

    if existing is not None:
        mismatch = any(existing.get(k) != v for k, v in validated.items())
        if mismatch:
            return {
                "ok": False,
                "mode": "dry_run",
                "applied": False,
                "reason": "live_corporate_action_confirmation_conflict",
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

    if latest_closed_date is not None and latest_closed_date >= day:
        next_day = next_tw_trading_day(latest_closed_date, is_holiday or (lambda _d: False))
        return {
            "ok": False,
            "mode": "dry_run",
            "applied": False,
            "reason": "live_corporate_action_confirmation_date_already_closed",
            "latest_closed_date": latest_closed_date,
            "next_open_trading_date": next_day,
            "hint": f"Use --business-date {next_day} (next unclosed trading date after {latest_closed_date})",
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
        description=(
            "Record an append-only M1-c manual confirmation for ex-rights / stock dividend / "
            "capital reduction / cash capital increase (dry-run by default; --apply writes)."
        )
    )
    parser.add_argument("--confirmation-id", required=True, help="Unique confirmation ID (1..128 chars)")
    parser.add_argument("--account-scope", required=True, help="live:sinopac:<64-hex>")
    parser.add_argument("--business-date", required=True, help="Unclosed trading date (YYYY-MM-DD)")
    parser.add_argument("--symbol", required=True, help="TW stock symbol (e.g. 2330)")
    parser.add_argument(
        "--event-type",
        required=True,
        choices=sorted(CORPORATE_ACTION_CONFIRMATION_TYPES),
        help="Corporate action type",
    )
    parser.add_argument(
        "--wei-approval-text",
        required=True,
        help="Wei's verbatim approval text (required by SA Ruling #1)",
    )
    parser.add_argument("--evidence-sha256", default="", help="64-hex SHA-256 of broker notice / evidence")
    parser.add_argument("--evidence-file", default="", help="Optional local file to hash as evidence_sha256")
    parser.add_argument("--actor", default="m1-c", help="Operator identity (default: m1-c)")
    parser.add_argument("--apply", action="store_true", help="Write append-only confirmation (default: dry-run)")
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
            return 2, {
                "ok": False,
                "mode": "apply" if args.apply else "dry_run",
                "applied": False,
                "reason": "evidence_file_not_found",
            }
        computed = _sha256_file(evidence_path)
        if evidence_sha and evidence_sha != computed:
            return 2, {
                "ok": False,
                "mode": "apply" if args.apply else "dry_run",
                "applied": False,
                "reason": "evidence_sha256_mismatch",
            }
        evidence_sha = computed

    try:
        validated = validate_corporate_action_confirmation(
            confirmation_id=args.confirmation_id,
            account_scope=args.account_scope,
            business_date=args.business_date,
            symbol=args.symbol,
            event_type=args.event_type,
            wei_approval_text=args.wei_approval_text,
            evidence_sha256=evidence_sha,
            actor=args.actor,
        )
    except ValueError as exc:
        return 2, {
            "ok": False,
            "mode": "apply" if args.apply else "dry_run",
            "applied": False,
            "reason": str(exc),
        }

    close_conn = None
    active_ledger = ledger
    try:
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

        saved = active_ledger.record_corporate_action_confirmation(**validated)
        return 0, {
            "ok": True,
            "mode": "apply",
            "applied": True,
            "record": saved,
        }
    except (ValueError, TimeoutError, RuntimeError) as exc:
        reason = str(exc)
        extra: dict[str, Any] = {}
        if reason == "live_corporate_action_confirmation_date_already_closed" and active_ledger is not None:
            try:
                latest = active_ledger.previous_snapshot(validated["account_scope"], "9999-12-31")
                latest_closed = str(latest["business_date"]) if latest is not None else None
                if latest_closed:
                    next_day = next_tw_trading_day(latest_closed, is_holiday or (lambda _d: False))
                    extra = {
                        "latest_closed_date": latest_closed,
                        "next_open_trading_date": next_day,
                        "hint": f"Use --business-date {next_day} (next unclosed trading date after {latest_closed})",
                    }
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
