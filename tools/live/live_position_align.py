#!/usr/bin/env python3
"""PR #913 r5 (SA 12/26): Live position alignment CLI (dry-run by default; --apply writes).

Operator: M1-c (every write requires Wei's verbatim approval text & evidence SHA-256).
Shared by PR #917 (pre-resume alignment gate) and PR #916 (daily close reconciliation F1).

Supported kinds:
  - manual_sell        Wei emergency manual sell (--expected-delta-shares < 0,
                       --net-proceeds-twd REQUIRED from broker statement)
  - stock_dividend     Stock dividend / bonus shares (--expected-delta-shares > 0)
  - capital_reduction  Capital reduction (--expected-delta-shares < 0; optional
                       --net-proceeds-twd for cash-return capital reduction)
  - reconciliation     Shares already match; only settles unclosed prior-day legs
                       (--expected-delta-shares 0, no proceeds)

Mistyped --net-proceeds-twd: rerun with --supersedes-alignment-id <old alignment_id>,
--expected-delta-shares 0 and the correct amount (append-only; the old row stays).

Zero new D1 migrations: append-only records are stored in `broker_execution_events`
(`event_type='RECOVERY'`, `source='broker_holdings_alignment'`, `event_status='aligned'`)
via `services.live_position_alignment.align_ledger_with_broker`.

Backends (explicit --target required unless --sqlite-path is provided):
  - --target d1: execution D1 (via DomainD1Client(D1DataDomain.EXECUTION)); never auto-switches to PG
  - --target pg: PostgreSQL 16 (reads --pg-dsn or CLOUDSQL_EXECUTION_PG_DSN)
  - --sqlite-path <path>: local SQLite file (offline testing / dry-run rehearsals)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import sqlite3
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence
from zoneinfo import ZoneInfo

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

from services.live_position_alignment import (  # noqa: E402
    ALIGNMENT_EVENT_SOURCE,
    ALIGNMENT_EVENT_STATUS,
    ALIGNMENT_EVENT_TYPE,
    _alignment_event_id,
    _find_alignment_by_evidence,
    align_ledger_with_broker,
    check_broker_ledger_alignment,
    find_latest_superseding_alignment_id,
    compute_all_system_position_ledgers,
    normalize_broker_holdings,
)

TW = ZoneInfo("Asia/Taipei")
CLI_ALIGNMENT_KINDS = ("manual_sell", "stock_dividend", "capital_reduction", "reconciliation")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_SYMBOL_RE = re.compile(r"^[0-9A-Z]{4,6}$")
_ISO_DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_PG_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _parse_int_strict(raw: str | int, *, field: str) -> int:
    if isinstance(raw, bool):
        raise ValueError(f"invalid_int:{field}")
    if isinstance(raw, int):
        return raw
    text = str(raw or "").strip()
    if not re.fullmatch(r"[+-]?\d+", text):
        raise ValueError(f"invalid_int:{field}")
    return int(text)


def _parse_optional_proceeds(raw: str | float | int | None) -> float | None:
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return None
    if isinstance(raw, bool):
        raise ValueError("alignment_net_proceeds_invalid")
    try:
        val = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("alignment_net_proceeds_invalid") from exc
    if not math.isfinite(val) or val < 0:
        raise ValueError("alignment_net_proceeds_invalid")
    return val


def _validate_inputs(
    *,
    kind: str,
    symbol: str,
    expected_delta_shares: str | int,
    wei_approval_text: str,
    evidence_sha256: str,
    net_proceeds_twd: str | float | int | None,
    business_date: str | None,
    request_id: str | None,
    actor: str,
    reason: str | None,
    supersedes_alignment_id: str | None = None,
    today_tw: str | None = None,
) -> dict[str, Any]:
    clean_kind = str(kind or "").strip().lower()
    if clean_kind not in CLI_ALIGNMENT_KINDS:
        raise ValueError(f"alignment_kind_invalid:{clean_kind}")
    clean_symbol = str(symbol or "").strip().upper()
    if not _SYMBOL_RE.fullmatch(clean_symbol):
        raise ValueError("alignment_symbol_invalid")
    delta = _parse_int_strict(expected_delta_shares, field="expected_delta_shares")
    supersedes = str(supersedes_alignment_id or "").strip() or None
    if supersedes is not None and (clean_kind not in {"manual_sell", "capital_reduction"} or delta != 0):
        raise ValueError("alignment_supersedes_requires_zero_delta")
    if clean_kind == "reconciliation" and delta != 0:
        raise ValueError("alignment_delta_sign_invalid:reconciliation_requires_zero_delta")
    if supersedes is None and clean_kind in {"manual_sell", "capital_reduction"} and delta >= 0:
        raise ValueError(f"alignment_delta_sign_invalid:{clean_kind}_requires_negative_delta")
    if clean_kind == "stock_dividend" and delta <= 0:
        raise ValueError("alignment_delta_sign_invalid:stock_dividend_requires_positive_delta")

    clean_approval = str(wei_approval_text or "").strip()
    if not clean_approval or len(clean_approval) > 1000:
        raise ValueError("alignment_wei_approval_text_required")
    clean_sha = str(evidence_sha256 or "").strip().lower()
    if not _SHA256_RE.fullmatch(clean_sha):
        raise ValueError("alignment_evidence_sha256_invalid")

    proceeds = _parse_optional_proceeds(net_proceeds_twd)
    if clean_kind == "manual_sell" and (proceeds is None or proceeds <= 0):
        raise ValueError("alignment_manual_sell_net_proceeds_required")
    if supersedes is not None and (proceeds is None or proceeds <= 0):
        raise ValueError("alignment_supersedes_requires_proceeds")
    if clean_kind == "reconciliation" and proceeds is not None:
        raise ValueError("alignment_reconciliation_rejects_net_proceeds")

    resolved_today = str(today_tw or "").strip() or datetime.now(TW).date().isoformat()
    clean_day = str(business_date or "").strip() or resolved_today
    if not _ISO_DAY_RE.fullmatch(clean_day):
        raise ValueError("alignment_business_date_invalid")
    try:
        parsed_day = date.fromisoformat(clean_day)
    except ValueError as exc:
        raise ValueError("alignment_business_date_invalid") from exc
    if parsed_day.isoformat() > resolved_today:
        raise ValueError("alignment_business_date_in_future")

    clean_actor = str(actor or "").strip()
    if not clean_actor or len(clean_actor) > 160:
        raise ValueError("alignment_actor_invalid")

    clean_req_id = str(request_id or "").strip() or (
        f"align-{clean_kind}-{clean_symbol}-{clean_sha[:24]}"
        + (f"-fix-{hashlib.sha256(f'{supersedes}:{proceeds}'.encode()).hexdigest()[:12]}" if supersedes else "")
    )
    if len(clean_req_id) > 128:
        raise ValueError("alignment_request_id_invalid")

    clean_reason = str(reason or "").strip() or f"{clean_kind}:{clean_symbol}:delta={delta}"
    if len(clean_reason) > 500:
        raise ValueError("alignment_reason_invalid")

    return {
        "alignment_kind": clean_kind,
        "symbol": clean_symbol,
        "expected_delta_shares": delta,
        "net_proceeds_twd": proceeds,
        "business_date": clean_day,
        "request_id": clean_req_id,
        "actor": clean_actor,
        "reason": clean_reason,
        "evidence_sha256": clean_sha,
        "supersedes_alignment_id": supersedes,
        "wei_approval": {
            "approved_by": "Wei",
            "verbatim_text": clean_approval,
        },
    }


def _is_pg_cutover_active() -> bool:
    return str(os.environ.get("EXECUTION_PG_CUTOVER_ACTIVE") or "").strip().lower() in {"1", "true", "yes"}


def _open_backend(
    *,
    target: str | None = None,
    sqlite_path: str | None = None,
    pg_dsn: str | None = None,
    pg_schema: str = "execution",
) -> tuple[Callable[[str, list[Any] | None, float], list[dict[str, Any]]], Callable[[str, list[Any] | None, float], dict[str, Any]], Callable[[], None]]:
    if sqlite_path:
        if target and target != "sqlite":
            raise ValueError("live_position_align_target_conflict")
        conn = sqlite3.connect(sqlite_path)
        conn.row_factory = sqlite3.Row

        def query(sql: str, params: list[Any] | None, timeout: float) -> list[dict[str, Any]]:
            return [dict(row) for row in conn.execute(sql, params or []).fetchall()]

        def execute(sql: str, params: list[Any] | None, timeout: float) -> dict[str, Any]:
            conn.execute(sql, params or [])
            conn.commit()
            return {"ok": True}

        return query, execute, conn.close

    resolved_target = str(target or "").strip().lower()
    if resolved_target not in {"d1", "pg"}:
        raise ValueError("live_position_align_target_required")

    if resolved_target == "pg":
        # SA G1 ruling: refuse --target pg by default before execution cutover (1/9-1/10).
        if not _is_pg_cutover_active():
            raise ValueError("live_position_align_pg_cutover_not_active")
        resolved_dsn = (pg_dsn or os.environ.get("CLOUDSQL_EXECUTION_PG_DSN") or "").strip()
        if not resolved_dsn:
            raise ValueError("live_position_align_pg_dsn_required")
        if not _PG_IDENT_RE.fullmatch(pg_schema):
            raise ValueError("live_position_align_pg_schema_invalid")
        import psycopg
        from psycopg.rows import dict_row

        conn = psycopg.connect(resolved_dsn, row_factory=dict_row)
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_schema}, public")
            cur.execute("SET lock_timeout = '5s'")
        conn.commit()

        def _pg_sql(sql: str) -> str:
            return sql.replace("?", "%s")

        def query(sql: str, params: list[Any] | None, timeout: float) -> list[dict[str, Any]]:
            with conn.cursor() as cur:
                cur.execute(_pg_sql(sql), params or [])
                return [dict(r) for r in cur.fetchall()]

        def execute(sql: str, params: list[Any] | None, timeout: float) -> dict[str, Any]:
            with conn.cursor() as cur:
                cur.execute(_pg_sql(sql), params or [])
            conn.commit()
            return {"ok": True}

        return query, execute, conn.close

    # Explicit --target d1: NEVER implicitly switch to PG.
    from services.d1_domain_client import D1DataDomain, DomainD1Client

    client = DomainD1Client(D1DataDomain.EXECUTION, require_specific=True)
    return client.query, client.execute, (lambda: None)


def _resolve_broker_holdings(
    *,
    query_fn: Callable[[str, list[Any] | None, float], list[dict[str, Any]]],
    symbol: str,
    today: str,
    broker_holdings_json: str,
    broker_holdings_file: str,
    broker_shares: str | None,
) -> dict[str, int]:
    provided = sum(bool(x) for x in (broker_holdings_json, broker_holdings_file, broker_shares is not None))
    if provided != 1:
        raise ValueError("alignment_broker_holdings_source_required")
    if broker_holdings_file:
        path = Path(broker_holdings_file)
        if not path.is_file():
            raise ValueError("broker_holdings_file_not_found")
        raw = json.loads(path.read_text(encoding="utf-8"))
        return normalize_broker_holdings(raw)
    if broker_holdings_json:
        raw = json.loads(broker_holdings_json)
        return normalize_broker_holdings(raw)
    shares_val = _parse_int_strict(broker_shares or "", field="broker_shares")
    if shares_val < 0:
        raise ValueError("invalid_non_negative_int:broker_shares")
    ledgers = compute_all_system_position_ledgers(query_fn, today=today)
    holdings = {
        sym: int(rec["ledger_shares"])
        for sym, rec in ledgers.items()
        if int(rec["ledger_shares"]) > 0
    }
    if shares_val > 0:
        holdings[symbol] = shares_val
    else:
        holdings.pop(symbol, None)
    return holdings


def _dry_run_check(
    query_fn: Callable[[str, list[Any] | None, float], list[dict[str, Any]]],
    validated: Mapping[str, Any],
    broker_holdings: Mapping[str, int],
    *,
    allow_adopt_unbought: bool = False,
) -> dict[str, Any]:
    symbol = validated["symbol"]
    expected_delta = int(validated["expected_delta_shares"])
    alignment_id = validated["request_id"]
    evidence_sha = validated["evidence_sha256"]
    today = validated["business_date"]
    event_id = _alignment_event_id(alignment_id)

    def _matches(saved: Mapping[str, Any]) -> bool:
        return (
            saved.get("broker_holdings") == dict(broker_holdings)
            and saved.get("actor") == validated["actor"]
            and saved.get("alignment_kind") == validated["alignment_kind"]
            and (validated["net_proceeds_twd"] is None or saved.get("net_proceeds_twd") == validated["net_proceeds_twd"])
            and (
                validated.get("supersedes_alignment_id") is None
                or saved.get("supersedes_alignment_id") == validated.get("supersedes_alignment_id")
            )
        )

    existing = query_fn(
        "SELECT event_id, payload_json FROM broker_execution_events WHERE event_id = ? LIMIT 1",
        [event_id],
        5.0,
    )
    if existing:
        try:
            saved = json.loads(str(existing[0].get("payload_json") or "{}"))
        except (TypeError, ValueError):
            saved = {}
        if not _matches(saved):
            return {
                "ok": False,
                "mode": "dry_run",
                "applied": False,
                "reason": "alignment_request_id_conflict",
                "alignment_id": alignment_id,
                "payload": dict(validated),
            }
        return {
            "ok": True,
            "mode": "dry_run",
            "applied": False,
            "idempotent_existing": True,
            "alignment_id": alignment_id,
            "event_id": event_id,
            "payload": dict(validated),
        }

    if validated.get("supersedes_alignment_id"):
        latest_active = find_latest_superseding_alignment_id(
            query_fn,
            str(validated["supersedes_alignment_id"]),
            exclude_alignment_id=alignment_id,
        )
        if latest_active is not None:
            return {
                "ok": False,
                "mode": "dry_run",
                "applied": False,
                "reason": f"alignment_supersedes_target_already_superseded:latest={latest_active}",
                "latest_alignment_id": latest_active,
                "alignment_id": alignment_id,
                "payload": dict(validated),
            }

    ev_match = (
        None
        if validated.get("supersedes_alignment_id")
        else _find_alignment_by_evidence(query_fn, evidence_sha, symbols=[symbol])
    )
    if ev_match is not None:
        saved_event_id, saved = ev_match
        if not _matches(saved):
            return {
                "ok": False,
                "mode": "dry_run",
                "applied": False,
                "reason": "alignment_evidence_sha256_conflict",
                "alignment_id": str(saved.get("alignment_id") or alignment_id),
                "event_id": saved_event_id,
                "payload": dict(validated),
            }
        return {
            "ok": True,
            "mode": "dry_run",
            "applied": False,
            "idempotent_existing": True,
            "alignment_id": str(saved.get("alignment_id") or alignment_id),
            "event_id": saved_event_id,
            "payload": dict(validated),
        }

    before = check_broker_ledger_alignment(query_fn, broker_holdings, today=today)
    if before["unexpected_broker_symbols"] and not allow_adopt_unbought:
        return {
            "ok": False,
            "mode": "dry_run",
            "applied": False,
            "reason": "unexpected_broker_holdings_without_system_buy",
            "unexpected_broker_symbols": list(before["unexpected_broker_symbols"]),
            "payload": dict(validated),
        }

    ledger_shares = int(before["ledger_holdings"].get(symbol, 0))
    broker_shares = int(broker_holdings.get(symbol, 0))
    actual_diff = broker_shares - ledger_shares
    if actual_diff != expected_delta:
        return {
            "ok": False,
            "mode": "dry_run",
            "applied": False,
            "reason": "alignment_share_diff_mismatch",
            "symbol": symbol,
            "expected_delta_shares": expected_delta,
            "actual_diff_shares": actual_diff,
            "ledger_shares": ledger_shares,
            "broker_shares": broker_shares,
            "payload": dict(validated),
        }

    other_mismatches = [m["symbol"] for m in before["mismatches"] if m["symbol"] != symbol]
    if other_mismatches:
        return {
            "ok": False,
            "mode": "dry_run",
            "applied": False,
            "reason": "alignment_unexpected_other_symbol_mismatch",
            "unexpected_symbols": sorted(other_mismatches),
            "payload": dict(validated),
        }

    return {
        "ok": True,
        "mode": "dry_run",
        "applied": False,
        "idempotent_existing": False,
        "alignment_id": alignment_id,
        "symbol": symbol,
        "ledger_shares_before": ledger_shares,
        "broker_shares": broker_shares,
        "delta_shares": actual_diff,
        "prior_day_legs_to_resolve": len(before["unreconciled_prior_day_legs"]),
        "untrustworthy_symbols_to_resolve": list(before["untrustworthy_symbols"]),
        "payload": dict(validated),
    }


def run_cli(
    argv: Sequence[str] | None = None,
    *,
    query_fn: Callable[[str, list[Any] | None, float], list[dict[str, Any]]] | None = None,
    execute_fn: Callable[[str, list[Any] | None, float], dict[str, Any]] | None = None,
    now: datetime | None = None,
) -> tuple[int, dict[str, Any]]:
    parser = argparse.ArgumentParser(
        description=(
            "Align system execution ledger with actual broker holdings for manual emergency sell, "
            "stock dividend, or capital reduction (dry-run by default; --apply writes)."
        )
    )
    parser.add_argument(
        "--kind",
        required=True,
        choices=CLI_ALIGNMENT_KINDS,
        help="Alignment kind: manual_sell | stock_dividend | capital_reduction | reconciliation",
    )
    parser.add_argument("--symbol", required=True, help="TW stock symbol (e.g. 2330)")
    parser.add_argument(
        "--expected-delta-shares",
        required=True,
        help="Exact expected share diff (broker - ledger): negative for manual_sell/capital_reduction, positive for stock_dividend",
    )
    parser.add_argument(
        "--broker-holdings",
        default="",
        help='Actual broker holdings JSON map (e.g. \'{"2330": 0}\') or live-account-observation-v1 JSON',
    )
    parser.add_argument(
        "--broker-holdings-file",
        default="",
        help="Path to JSON file containing broker holdings map or live-account-observation-v1",
    )
    parser.add_argument(
        "--broker-shares",
        default=None,
        help="Actual broker share count for --symbol (all other symbols assumed unchanged at ledger)",
    )
    parser.add_argument(
        "--net-proceeds-twd",
        default=None,
        help="Actual net cash proceeds in TWD from broker statement (REQUIRED for --kind manual_sell)",
    )
    parser.add_argument(
        "--wei-approval-text",
        required=True,
        help="Wei's verbatim approval text",
    )
    parser.add_argument("--evidence-sha256", default="", help="64-hex SHA-256 of broker statement / notice")
    parser.add_argument("--evidence-file", default="", help="Optional local file to hash as evidence_sha256")
    parser.add_argument("--business-date", default="", help="Trading date YYYY-MM-DD (default: today TW)")
    parser.add_argument("--account-scope", default="", help="Optional live:sinopac:<64-hex> scope (enables closed-day guard & PG advisory lock)")
    parser.add_argument("--supersedes-alignment-id", default="", help="Correct the net proceeds of this earlier alignment (delta must be 0)")
    parser.add_argument("--request-id", default="", help="Optional unique alignment ID (1..128 chars)")
    parser.add_argument("--actor", default="m1-c", help="Operator identity (default: m1-c)")
    parser.add_argument("--reason", default="", help="Optional human reason string")
    parser.add_argument("--allow-adopt-unbought", action="store_true", help="Allow adopting shares with no prior system buy")
    parser.add_argument("--apply", action="store_true", help="Write append-only alignment event (default: dry-run)")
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

    mode = "apply" if args.apply else "dry_run"
    evidence_sha = str(args.evidence_sha256 or "").strip().lower()
    if args.evidence_file:
        evidence_path = Path(args.evidence_file)
        if not evidence_path.is_file():
            return 2, {"ok": False, "mode": mode, "applied": False, "reason": "evidence_file_not_found"}
        computed = _sha256_file(evidence_path)
        if evidence_sha and evidence_sha != computed:
            return 2, {"ok": False, "mode": mode, "applied": False, "reason": "evidence_sha256_mismatch"}
        evidence_sha = computed

    today_tw = (now or datetime.now(timezone.utc)).astimezone(TW).date().isoformat()
    try:
        validated = _validate_inputs(
            kind=args.kind,
            symbol=args.symbol,
            expected_delta_shares=args.expected_delta_shares,
            wei_approval_text=args.wei_approval_text,
            evidence_sha256=evidence_sha,
            net_proceeds_twd=args.net_proceeds_twd,
            business_date=args.business_date or None,
            request_id=args.request_id or None,
            actor=args.actor,
            reason=args.reason or None,
            supersedes_alignment_id=args.supersedes_alignment_id or None,
            today_tw=today_tw,
        )
    except ValueError as exc:
        return 2, {"ok": False, "mode": mode, "applied": False, "reason": str(exc)}

    close_fn: Callable[[], None] = lambda: None
    try:
        if query_fn is not None and execute_fn is not None:
            q_fn, x_fn = query_fn, execute_fn
        else:
            q_fn, x_fn, close_fn = _open_backend(
                target=args.target or None,
                sqlite_path=args.sqlite_path or None,
                pg_dsn=args.pg_dsn or None,
                pg_schema=args.pg_schema or "execution",
            )

        broker_holdings = _resolve_broker_holdings(
            query_fn=q_fn,
            symbol=validated["symbol"],
            today=validated["business_date"],
            broker_holdings_json=args.broker_holdings,
            broker_holdings_file=args.broker_holdings_file,
            broker_shares=args.broker_shares,
        )

        if not args.apply:
            result = _dry_run_check(
                q_fn,
                validated,
                broker_holdings,
                allow_adopt_unbought=bool(args.allow_adopt_unbought),
            )
            return (0 if result["ok"] else 1), result

        clean_scope = str(args.account_scope or "").strip() or None
        if not clean_scope and query_fn is None and not args.sqlite_path:
            # Without the scope the closed-day guard is off and the proceeds could land on a closed day.
            return 2, {"ok": False, "mode": mode, "applied": False, "reason": "live_position_align_account_scope_required"}
        if clean_scope and not clean_scope.startswith("live:sinopac:"):
            return 2, {"ok": False, "mode": mode, "applied": False, "reason": "live_ledger_scope_invalid"}

        if args.target == "pg" and clean_scope and query_fn is None and execute_fn is None:
            from services.live_ledger import LIVE_LEDGER_LOCK_TIMEOUT, PgLiveLedger
            import psycopg

            if not _is_pg_cutover_active():
                return 1, {"ok": False, "mode": mode, "applied": False, "reason": "live_position_align_pg_cutover_not_active"}
            resolved_dsn = (args.pg_dsn or os.environ.get("CLOUDSQL_EXECUTION_PG_DSN") or "").strip()
            if not resolved_dsn:
                return 1, {"ok": False, "mode": mode, "applied": False, "reason": "live_position_align_pg_dsn_required"}
            pg_ledger = PgLiveLedger(
                connect=lambda: psycopg.connect(resolved_dsn),
                schema=args.pg_schema or "execution",
                lock_timeout=LIVE_LEDGER_LOCK_TIMEOUT,
            )
            res = pg_ledger.record_position_alignment(
                account_scope=clean_scope,
                business_date=validated["business_date"],
                broker_holdings=broker_holdings,
                actor=validated["actor"],
                reason=validated["reason"],
                request_id=validated["request_id"],
                evidence_sha256=validated["evidence_sha256"],
                wei_approval=validated["wei_approval"],
                allow_adopt_unbought=bool(args.allow_adopt_unbought),
                alignment_kind=validated["alignment_kind"],
                net_proceeds_twd=validated["net_proceeds_twd"],
                expected_deltas={validated["symbol"]: validated["expected_delta_shares"]},
                resolve_prior_day_legs=True,
                supersedes_alignment_id=validated["supersedes_alignment_id"],
            )
        else:
            res = align_ledger_with_broker(
                q_fn,
                x_fn,
                broker_holdings,
                actor=validated["actor"],
                reason=validated["reason"],
                request_id=validated["request_id"],
                evidence_sha256=validated["evidence_sha256"],
                wei_approval=validated["wei_approval"],
                allow_adopt_unbought=bool(args.allow_adopt_unbought),
                alignment_kind=validated["alignment_kind"],
                net_proceeds_twd=validated["net_proceeds_twd"],
                business_date=validated["business_date"],
                account_scope=clean_scope,
                enforce_unclosed_snapshot=bool(clean_scope),
                expected_deltas={validated["symbol"]: validated["expected_delta_shares"]},
                resolve_prior_day_legs=True,
                supersedes_alignment_id=validated["supersedes_alignment_id"],
                today=validated["business_date"],
                now=now or datetime.now(timezone.utc),
            )
        status = str(res.get("status") or "")
        if status == "aligned":
            return 0, {
                "ok": True,
                "mode": "apply",
                "applied": True,
                "idempotent_replay": False,
                "alignment_id": res["alignment_id"],
                "event_id": res["event_id"],
                "evidence_sha256": res["evidence_sha256"],
                "alignment_kind": res["alignment_kind"],
                "net_proceeds_twd": res["net_proceeds_twd"],
                "business_date": res["business_date"],
                "adjustments": res["adjustments"],
                "resolved_prior_day_legs": res["resolved_prior_day_legs"],
                "resolved_overfilled_legs": res["resolved_overfilled_legs"],
                "can_resume_buys": bool(res["after"]["can_resume_buys"]),
            }
        if status == "idempotent_replay":
            return 0, {
                "ok": True,
                "mode": "apply",
                "applied": False,
                "idempotent_replay": True,
                "alignment_id": res["alignment_id"],
                "event_id": res["event_id"],
                "evidence_sha256": res["evidence_sha256"],
                "alignment_kind": res.get("alignment_kind"),
                "net_proceeds_twd": res.get("net_proceeds_twd"),
                "business_date": res.get("business_date"),
                "adjustments": res["adjustments"],
                "can_resume_buys": bool(res["after"]["can_resume_buys"]),
            }
        return 1, {
            "ok": False,
            "mode": "apply",
            "applied": False,
            "reason": str(res.get("reason") or f"alignment_failed:{status}"),
            "status": status,
            "alignment_id": res.get("alignment_id"),
            **{
                k: res[k]
                for k in (
                    "symbol",
                    "expected_delta_shares",
                    "actual_diff_shares",
                    "ledger_shares",
                    "broker_shares",
                    "unexpected_symbols",
                    "unexpected_broker_symbols",
                )
                if k in res
            },
        }
    except (ValueError, json.JSONDecodeError, TimeoutError, RuntimeError) as exc:
        return 1, {"ok": False, "mode": mode, "applied": False, "reason": str(exc)}
    finally:
        close_fn()


def main(argv: Sequence[str] | None = None) -> int:
    code, payload = run_cli(argv)
    print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
