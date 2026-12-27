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
  - missed_fill        Broker filled an order whose callback was missed
                       (--broker-order-id, --shares, --price, --filled-at,
                        --evidence / --evidence-note REQUIRED; optional --fee / --tax / --net-proceeds)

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
    MISSED_FILL_MANUAL_SOURCE,
    _alignment_event_id,
    _find_alignment_by_evidence,
    _parse_strict_filled_at,
    align_ledger_with_broker,
    check_broker_ledger_alignment,
    compute_all_system_position_ledgers,
    dry_run_missed_fill,
    find_latest_superseding_alignment_id,
    lookup_leg_symbol_by_broker_order_id,
    normalize_broker_holdings,
    record_missed_fill,
)

TW = ZoneInfo("Asia/Taipei")
CLI_ALIGNMENT_KINDS = ("manual_sell", "stock_dividend", "capital_reduction", "reconciliation", "missed_fill")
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


def _parse_optional_non_neg_float(raw: str | float | int | None, *, err: str) -> float | None:
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return None
    if isinstance(raw, bool):
        raise ValueError(err)
    try:
        val = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(err) from exc
    if not math.isfinite(val) or val < 0:
        raise ValueError(err)
    return val


def _validate_missed_fill_inputs(
    *,
    broker_order_id: str,
    shares: str | int | None,
    price: str | float | int | None,
    filled_at: str,
    evidence_sha256: str,
    evidence_note: str,
    wei_approval_text: str,
    symbol: str,
    side: str,
    trade_date: str,
    expected_delta_shares: str | int | None,
    fee_twd: str | float | int | None,
    tax_twd: str | float | int | None,
    net_proceeds_twd: str | float | int | None,
    fill_seq: str,
    business_date: str | None,
    request_id: str | None,
    actor: str,
    today_tw: str | None = None,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    clean_boid = str(broker_order_id or "").strip()
    if not clean_boid or len(clean_boid) > 128:
        raise ValueError("missed_fill_broker_order_id_required")
    if shares is None or (isinstance(shares, str) and not shares.strip()):
        raise ValueError("missed_fill_shares_invalid")
    parsed_shares = _parse_int_strict(shares, field="shares")
    if parsed_shares <= 0:
        raise ValueError("missed_fill_shares_invalid")
    parsed_price = _parse_optional_non_neg_float(price, err="missed_fill_price_invalid")
    if parsed_price is None or parsed_price <= 0:
        raise ValueError("missed_fill_price_invalid")
    current = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    normalized_filled_at = _parse_strict_filled_at(filled_at, now_utc=current)

    clean_sha = str(evidence_sha256 or "").strip().lower() or None
    if clean_sha is not None and not _SHA256_RE.fullmatch(clean_sha):
        raise ValueError("alignment_evidence_sha256_invalid")
    clean_note = str(evidence_note or "").strip() or None
    if clean_note is not None and len(clean_note) > 1000:
        raise ValueError("missed_fill_evidence_note_too_long")
    if not clean_sha and not clean_note:
        raise ValueError("missed_fill_evidence_required")

    clean_approval = str(wei_approval_text or "").strip() or None
    if clean_approval is not None and len(clean_approval) > 1000:
        raise ValueError("alignment_wei_approval_text_required")

    clean_symbol = str(symbol or "").strip().upper() or None
    if clean_symbol is not None and not _SYMBOL_RE.fullmatch(clean_symbol):
        raise ValueError("alignment_symbol_invalid")
    clean_side = str(side or "").strip().lower() or None
    if clean_side is not None and clean_side not in {"buy", "sell"}:
        raise ValueError("missed_fill_side_invalid")
    clean_trade_date = str(trade_date or "").strip() or None
    if clean_trade_date is not None and not _ISO_DAY_RE.fullmatch(clean_trade_date):
        raise ValueError("missed_fill_trade_date_invalid")

    parsed_expected_delta: int | None = None
    if expected_delta_shares is not None and str(expected_delta_shares).strip():
        parsed_expected_delta = _parse_int_strict(expected_delta_shares, field="expected_delta_shares")
        if abs(parsed_expected_delta) != parsed_shares:
            raise ValueError("missed_fill_expected_delta_shares_mismatch")

    parsed_fee = _parse_optional_non_neg_float(fee_twd, err="missed_fill_fee_invalid")
    parsed_tax = _parse_optional_non_neg_float(tax_twd, err="missed_fill_tax_invalid")
    parsed_net = _parse_optional_proceeds(net_proceeds_twd)
    if parsed_net is not None and parsed_net <= 0:
        raise ValueError("missed_fill_net_proceeds_invalid")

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
    clean_fill_seq = str(fill_seq or "").strip() or None
    if clean_fill_seq is not None and len(clean_fill_seq) > 128:
        raise ValueError("missed_fill_seq_invalid")

    seq_part = clean_fill_seq or ""
    req_hash = hashlib.sha256(f"{normalized_filled_at}:{parsed_shares}:{parsed_price:.6f}:{seq_part}".encode()).hexdigest()[:16]
    clean_req_id = str(request_id or "").strip() or f"mf-{clean_boid}-{req_hash}"
    if len(clean_req_id) > 128:
        raise ValueError("alignment_request_id_invalid")

    return {
        "alignment_kind": "missed_fill",
        "broker_order_id": clean_boid,
        "shares": parsed_shares,
        "price": parsed_price,
        "filled_at": normalized_filled_at,
        "symbol": clean_symbol,
        "side": clean_side,
        "trade_date": clean_trade_date,
        "expected_delta_shares": parsed_expected_delta,
        "fee_twd": parsed_fee,
        "tax_twd": parsed_tax,
        "net_proceeds_twd": parsed_net,
        "fill_seq": clean_fill_seq,
        "business_date": clean_day,
        "request_id": clean_req_id,
        "actor": clean_actor,
        "evidence_sha256": clean_sha,
        "evidence_note": clean_note,
        "wei_approval": ({"approved_by": "Wei", "verbatim_text": clean_approval} if clean_approval else None),
    }


def _load_companion_fills(raw_path: str) -> list[dict[str, Any]]:
    """Other missed fills of the same symbol, recorded together with the main one (board + odd legs, several prices)."""
    if not str(raw_path or "").strip():
        return []
    try:
        rows = json.loads(Path(raw_path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError("missed_fill_also_fills_file_invalid") from exc
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ValueError("missed_fill_also_fills_file_invalid")
    return rows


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
        help="Alignment kind: manual_sell | stock_dividend | capital_reduction | reconciliation | missed_fill",
    )
    parser.add_argument("--symbol", default="", help="TW stock symbol (e.g. 2330; optional for --kind missed_fill, validated if provided)")
    parser.add_argument(
        "--expected-delta-shares",
        default=None,
        help="Exact expected share diff (broker - ledger): required for manual_sell/stock_dividend/capital_reduction/reconciliation",
    )
    parser.add_argument("--broker-order-id", default="", help="Broker order ID (REQUIRED for --kind missed_fill)")
    parser.add_argument("--shares", default=None, help="Filled shares > 0 (REQUIRED for --kind missed_fill)")
    parser.add_argument("--price", default=None, help="Exact broker fill price > 0 (REQUIRED for --kind missed_fill)")
    parser.add_argument("--filled-at", default="", help="ISO-8601 fill timestamp (REQUIRED for --kind missed_fill)")
    parser.add_argument("--fill-seq", default="", help="Optional broker fill/exchange sequence ID for --kind missed_fill")
    parser.add_argument("--side", default="", help="Optional side (buy|sell) cross-check for --kind missed_fill")
    parser.add_argument("--trade-date", default="", help="Optional original trade date YYYY-MM-DD cross-check for --kind missed_fill")
    parser.add_argument(
        "--client-tag",
        default="",
        help="For --kind missed_fill when the submit ack was lost and the leg has no broker order ID yet: the 6-char "
        "client tag sent to the broker (needs --symbol, --side, --trade-date)",
    )
    parser.add_argument(
        "--also-fills-file",
        default="",
        help="For --kind missed_fill: JSON list of the OTHER missed fills of the same symbol "
        "(broker_order_id, shares, price, filled_at, optional fill_seq/fee/tax/client_tag/side/trade_date). "
        "Needed when one fill alone cannot explain the broker holdings (board + odd legs, several prices)",
    )
    parser.add_argument("--fee", default=None, help="Optional exact broker commission in TWD for --kind missed_fill")
    parser.add_argument("--tax", default=None, help="Optional exact broker transaction tax in TWD for --kind missed_fill")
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
        "--net-proceeds",
        dest="net_proceeds_twd",
        default=None,
        help="Actual net cash proceeds in TWD from broker statement (REQUIRED for --kind manual_sell; optional for --kind missed_fill)",
    )
    parser.add_argument(
        "--wei-approval-text",
        default="",
        help="Wei's verbatim approval text (REQUIRED for manual_sell/stock_dividend/capital_reduction/reconciliation)",
    )
    parser.add_argument("--evidence-sha256", default="", help="64-hex SHA-256 of broker statement / notice")
    parser.add_argument(
        "--evidence-file",
        "--evidence",
        dest="evidence_file",
        default="",
        help="Optional local evidence file to hash as evidence_sha256",
    )
    parser.add_argument("--evidence-note", default="", help="Evidence explanation / broker fill statement note (for --kind missed_fill)")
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

    now_utc = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    today_tw = now_utc.astimezone(TW).date().isoformat()
    is_missed_fill = str(args.kind or "").strip().lower() == "missed_fill"
    try:
        if is_missed_fill:
            validated = _validate_missed_fill_inputs(
                broker_order_id=args.broker_order_id,
                shares=args.shares,
                price=args.price,
                filled_at=args.filled_at,
                evidence_sha256=evidence_sha,
                evidence_note=args.evidence_note,
                wei_approval_text=args.wei_approval_text,
                symbol=args.symbol,
                side=args.side,
                trade_date=args.trade_date,
                expected_delta_shares=args.expected_delta_shares,
                fee_twd=args.fee,
                tax_twd=args.tax,
                net_proceeds_twd=args.net_proceeds_twd,
                fill_seq=args.fill_seq,
                business_date=args.business_date or None,
                request_id=args.request_id or None,
                actor=args.actor,
                today_tw=today_tw,
                now_utc=now_utc,
            )
        else:
            if not str(args.symbol or "").strip():
                raise ValueError("alignment_symbol_invalid")
            if args.expected_delta_shares is None or not str(args.expected_delta_shares).strip():
                raise ValueError("invalid_int:expected_delta_shares")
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

        resolve_symbol = str(validated.get("symbol") or "").strip().upper()
        if is_missed_fill and not resolve_symbol and args.broker_shares is not None:
            resolved_sym = lookup_leg_symbol_by_broker_order_id(q_fn, validated["broker_order_id"])
            if not resolved_sym:
                return 1, {
                    "ok": False,
                    "mode": mode,
                    "applied": False,
                    "reason": "missed_fill_broker_order_id_not_found",
                    "broker_order_id": validated["broker_order_id"],
                }
            resolve_symbol = resolved_sym

        broker_holdings = _resolve_broker_holdings(
            query_fn=q_fn,
            symbol=resolve_symbol,
            today=validated["business_date"],
            broker_holdings_json=args.broker_holdings,
            broker_holdings_file=args.broker_holdings_file,
            broker_shares=args.broker_shares,
        )

        if is_missed_fill:
            clean_scope = str(args.account_scope or "").strip() or None
            if clean_scope and not clean_scope.startswith("live:sinopac:"):
                return 2, {"ok": False, "mode": mode, "applied": False, "reason": "live_ledger_scope_invalid"}
            shared = {
                "actor": validated["actor"],
                "evidence_sha256": validated["evidence_sha256"],
                "evidence_note": validated["evidence_note"],
                "wei_approval": validated["wei_approval"],
                "business_date": validated["business_date"],
                "account_scope": clean_scope,
            }
            per_fill_keys = (
                "broker_order_id", "shares", "price", "filled_at", "request_id", "fill_seq", "symbol", "side",
                "trade_date", "fee_twd", "tax_twd", "net_proceeds_twd",
            )
            fills = [{**{k: validated[k] for k in per_fill_keys}, "client_tag": args.client_tag or None}]
            for row in _load_companion_fills(args.also_fills_file):
                also = _validate_missed_fill_inputs(
                    broker_order_id=row.get("broker_order_id"),
                    shares=row.get("shares"),
                    price=row.get("price"),
                    filled_at=row.get("filled_at"),
                    evidence_sha256=evidence_sha,
                    evidence_note=args.evidence_note,
                    wei_approval_text=args.wei_approval_text,
                    symbol=row.get("symbol") or validated["symbol"],
                    side=row.get("side"),
                    trade_date=row.get("trade_date"),
                    expected_delta_shares=None,
                    fee_twd=row.get("fee"),
                    tax_twd=row.get("tax"),
                    net_proceeds_twd=row.get("net_proceeds"),
                    fill_seq=row.get("fill_seq"),
                    business_date=validated["business_date"],
                    request_id=row.get("request_id"),
                    actor=args.actor,
                    today_tw=today_tw,
                    now_utc=now_utc,
                )
                fills.append({**{k: also[k] for k in per_fill_keys}, "client_tag": row.get("client_tag")})

            # Check every fill first (zero writes). Alone a fill may not explain the holdings; together they must.
            checks = [
                dry_run_missed_fill(q_fn, payload=fill, now_utc=now_utc, enforce_unclosed_snapshot=bool(clean_scope),
                                    broker_holdings=None, **fill, **shared)
                for fill in fills
            ]
            bad = next((c for c in checks if not c["ok"]), None)
            if bad is not None:
                return 1, {**bad, "mode": mode}
            new_checks = [c for c in checks if not c["idempotent_existing"]]
            for leg_id in {c["leg_id"] for c in new_checks}:
                same_leg = [c for c in new_checks if c["leg_id"] == leg_id]
                if sum(c["pending_shares"] for c in same_leg) > same_leg[0]["remaining_unfilled_shares"]:
                    return 1, {"ok": False, "mode": mode, "applied": False, "reason": "missed_fill_exceeds_requested_shares",
                               "broker_order_id": same_leg[0]["broker_order_id"]}
            if len({f["request_id"] for f in fills}) != len(fills):
                return 2, {"ok": False, "mode": mode, "applied": False, "reason": "missed_fill_duplicate_fill_in_request"}
            pending = [
                {"symbol": c["symbol"], "side": c["side"], "shares": c["pending_shares"]} for c in checks
            ]
            result = dry_run_missed_fill(
                q_fn, payload=validated, now_utc=now_utc, enforce_unclosed_snapshot=bool(clean_scope),
                broker_holdings=broker_holdings, companion_fills=pending[1:], **fills[0], **shared,
            )
            if not result["ok"] or not args.apply:
                return (0 if result["ok"] else 1), {**result, "mode": mode}
            if not clean_scope and query_fn is None and not args.sqlite_path:
                return 2, {"ok": False, "mode": mode, "applied": False, "reason": "live_position_align_account_scope_required"}
            pg_ledger = None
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
                    now=lambda: now_utc.astimezone(TW),
                )
            results = []
            for idx, fill in enumerate(fills):
                common = {**fill, **shared, "broker_holdings": broker_holdings,
                          "companion_fills": pending[idx + 1:], "finalize_partial": True}
                if pg_ledger is not None:
                    res = pg_ledger.record_missed_fill(**common)
                else:
                    res = record_missed_fill(
                        q_fn, x_fn, source=MISSED_FILL_MANUAL_SOURCE,
                        enforce_unclosed_snapshot=bool(clean_scope), now=now_utc, **common,
                    )
                results.append(res)
                if not res.get("ok"):
                    break
            if len(fills) > 1 and all(r.get("ok") for r in results):
                applied = any(r["status"] == "backfilled" or r.get("healed") for r in results)
                return 0, {
                    "ok": True,
                    "mode": "apply",
                    "applied": applied,
                    "idempotent_replay": not applied,
                    "alignment_kind": "missed_fill",
                    "symbol": res["symbol"],
                    "fills": [
                        {k: r.get(k) for k in ("broker_order_id", "request_id", "status", "leg_filled_shares", "leg_status")}
                        for r in results
                    ],
                    "can_resume_buys": bool((res.get("after") or {}).get("can_resume_buys")),
                }
            status = str(res.get("status") or "")
            if status in {"backfilled", "idempotent_replay"}:
                return 0, {
                    "ok": True,
                    "mode": "apply",
                    "applied": status == "backfilled" or bool(res.get("healed")),
                    "idempotent_replay": status == "idempotent_replay",
                    "alignment_kind": "missed_fill",
                    "alignment_id": res["request_id"],
                    "request_id": res["request_id"],
                    "event_id": res["event_id"],
                    "leg_id": res["leg_id"],
                    "intent_id": res["intent_id"],
                    "broker_order_id": res["broker_order_id"],
                    "symbol": res["symbol"],
                    "side": res["side"],
                    "trade_date": res["trade_date"],
                    "business_date": res["business_date"],
                    "filled_shares_added": res["filled_shares_added"],
                    "leg_filled_shares": res["leg_filled_shares"],
                    "leg_average_fill_price": res["leg_average_fill_price"],
                    "leg_status": res["leg_status"],
                    "price": res["price"],
                    "filled_at": res["filled_at"],
                    "fee_twd": res.get("fee_twd"),
                    "tax_twd": res.get("tax_twd"),
                    "net_proceeds_twd": res.get("net_proceeds_twd"),
                    "evidence_sha256": res.get("evidence_sha256"),
                    "evidence_note": res.get("evidence_note"),
                    "can_resume_buys": bool((res.get("after") or {}).get("can_resume_buys")),
                }
            return 1, {
                "ok": False,
                "mode": "apply",
                "applied": False,
                "reason": str(res.get("reason") or f"missed_fill_failed:{status}"),
                "status": status,
                "broker_order_id": res.get("broker_order_id"),
                **{
                    k: res[k]
                    for k in (
                        "symbol",
                        "side",
                        "requested_shares",
                        "existing_filled_shares",
                        "attempted_shares",
                        "projected_ledger_shares",
                        "broker_shares",
                    )
                    if k in res
                },
            }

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
