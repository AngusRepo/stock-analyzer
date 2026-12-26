"""Card #963 W1/W3/W4: Daily post-close Live NAV snapshot runner, reconciliation alerting, and status readout.

Orchestrates:
- W1: Post-close daily NAV snapshot triggered after trading:live_config.session.continuous_close
  (never hardcoded; rejects observed_at / trigger time before close per PR #912 F3).
  Returns `not_started` (no write, no alert) when Live is not active (`mode='paper'` without
  trial) or has zero live orders and zero prior snapshots.
  Idempotent same-day rerun (error on mismatch, never overwrite).
  Retries every 30m until 21:00 TW; emits Discord alert listing missing quote symbol(s) or
  failed check when still failing at/after 21:00 TW (or immediately on W3 reconciliation mismatch).
- W3: Cash reconciliation (`today_cash` vs `prev_cash + fills + settlement + recorded_cashflows`)
  with integer fee/tax rounding tolerance only and separate dividend / ex-rights reasons.
- W4: Read-only drawdown pause status for existing `/bot` and Home status surfaces.
"""

from __future__ import annotations

import inspect
import json
import logging
import os
import re
from datetime import datetime, time, timezone
from typing import Any, Callable, Iterable, Mapping
from zoneinfo import ZoneInfo

try:
    import httpx
except ModuleNotFoundError:  # allow pure offline unit tests without httpx
    httpx = None

from services.live_config import LiveConfigInvalid, session_close_at, validate_live_config
from services.live_ledger import (
    LiveLedger,
    STATUS_CHECK_TIMEOUT_SECONDS,
    TW,
    _run_with_timeout,
    build_daily_snapshot,
    corporate_action_confirmations_digest,
    evaluate_live_drawdown_pause,
    filter_position_alignments_for_window,
    missed_fills_digest,
    position_alignments_digest,
    reconcile_live_cash,
    reconcile_live_day_one,
    verify_observation_sha256,
    verify_snapshot_row,
)
from services.live_position_alignment import (
    MISSED_FILL_SOURCES,
    check_broker_ledger_alignment,
    list_broker_ledger_alignments,
)
from services.live_trial import is_trial_enabled

logger = logging.getLogger(__name__)

ALERT_DEADLINE_TW = time(21, 0)
ALERT_HTTP_TIMEOUT_SECONDS = 3.0
DAILY_SNAPSHOT_ALERT_KEY = "live_daily_snapshot_failed"
CASH_RECONCILIATION_ALERT_KEY = "live_cash_reconciliation_failed"
HOLDINGS_ALIGNMENT_ALERT_KEY = "live_holdings_alignment_failed"
_DEFAULT_ALERT_STORE_SENTINEL = object()


class CorporateActionsUnavailable(RuntimeError):
    """Raised when the canonical corporate actions data source cannot be read or validated."""


def _default_kv_json(key: str) -> Any:
    from services import kv_client

    return kv_client.get_json(key, default=None, timeout=3.0, strict=True)


def _default_holiday(key: str) -> Any:
    from services import kv_client

    return kv_client.get(key, timeout=3.0, strict=True)


def _is_holiday_from_reader(read_holiday: Callable[[str], Any]) -> Callable[[str], bool]:
    def check(day: str) -> bool:
        return bool(read_holiday(f"holiday:{day}"))

    return check


def _is_trading_day(business_date: str, is_holiday: Callable[[str], bool]) -> bool:
    parsed = datetime.fromisoformat(f"{business_date}T12:00:00+08:00")
    if parsed.weekday() >= 5:
        return False
    return not bool(is_holiday(business_date))


def _default_has_live_orders(query_fn: Callable | None = None) -> bool:
    if query_fn is None:
        from services.d1_domain_client import D1DataDomain, DomainD1Client

        query_fn = DomainD1Client(D1DataDomain.EXECUTION, require_specific=True).query
    intents = query_fn(
        "SELECT 1 AS present FROM broker_execution_intents "
        "WHERE status NOT IN ('BLOCKED','REJECTED') LIMIT 1",
        [],
        5.0,
    )
    if intents:
        return True
    intake = query_fn(
        "SELECT 1 AS present FROM live_intake_orders_v1 "
        "WHERE status IN ('RELAYED','UNKNOWN') LIMIT 1",
        [],
        5.0,
    )
    return bool(intake)


def _extract_day_trade_flag(row: Mapping[str, Any]) -> bool:
    if "is_day_trade" in row and row["is_day_trade"] is not None:
        return bool(row["is_day_trade"])
    raw_intent = row.get("intent_json")
    if isinstance(raw_intent, str) and raw_intent.strip():
        try:
            parsed = json.loads(raw_intent)
            if isinstance(parsed, Mapping):
                for key in ("is_day_trade", "isDayTrade", "day_trade", "dayTrade"):
                    if key in parsed and parsed[key] is not None:
                        return bool(parsed[key])
        except Exception:
            pass
    return False


def _default_day_fills(
    business_date: str,
    query_fn: Callable | None = None,
    *,
    after_date: str | None = None,
) -> list[dict[str, Any]]:
    """Load filled broker legs across (after_date, business_date] (or <= business_date on Day 1).

    Matches the exact window used for external cash flows and cash dividends (CR r1 F2) so
    missing 1 or more close days never deadlocks future cash reconciliation.
    """
    if query_fn is None:
        from services.d1_domain_client import D1DataDomain, DomainD1Client

        query_fn = DomainD1Client(D1DataDomain.EXECUTION, require_specific=True).query
    if after_date is not None:
        rows = query_fn(
            "SELECT l.leg_id, i.symbol, i.side, i.trade_date, i.intent_json, l.lot_type, l.filled_shares, l.average_fill_price "
            "FROM broker_execution_legs l "
            "JOIN broker_execution_intents i ON i.intent_id = l.intent_id "
            "WHERE i.trade_date > ? AND i.trade_date <= ? AND COALESCE(l.filled_shares, 0) > 0 "
            "ORDER BY i.trade_date, l.leg_id",
            [after_date, business_date],
            5.0,
        )
    else:
        rows = query_fn(
            "SELECT l.leg_id, i.symbol, i.side, i.trade_date, i.intent_json, l.lot_type, l.filled_shares, l.average_fill_price "
            "FROM broker_execution_legs l "
            "JOIN broker_execution_intents i ON i.intent_id = l.intent_id "
            "WHERE i.trade_date <= ? AND COALESCE(l.filled_shares, 0) > 0 "
            "ORDER BY i.trade_date, l.leg_id",
            [business_date],
            5.0,
        )
    explicit_costs_by_leg: dict[str, dict[str, Any]] = {}
    leg_ids = [str(r.get("leg_id") or "").strip() for r in rows if str(r.get("leg_id") or "").strip()]
    if leg_ids:
        try:
            placeholders = ",".join("?" for _ in leg_ids)
            ev_rows = query_fn(
                f"SELECT leg_id, payload_json, source FROM broker_execution_events "
                f"WHERE leg_id IN ({placeholders}) AND event_type = 'DEAL_CALLBACK' "
                f"ORDER BY event_time ASC, received_at ASC, event_id ASC",
                leg_ids,
                5.0,
            )
            for ev in ev_rows:
                lid = str(ev.get("leg_id") or "").strip()
                if not lid or str(ev.get("source") or "") not in MISSED_FILL_SOURCES:
                    continue
                try:
                    payload = json.loads(str(ev.get("payload_json") or "{}"))
                except (TypeError, ValueError):
                    continue
                if not isinstance(payload, Mapping):
                    continue
                shares = int(payload.get("filled_shares") or payload.get("quantity") or 0)
                if shares <= 0:
                    continue
                acc = explicit_costs_by_leg.setdefault(
                    lid,
                    {"shares": 0, "fee_shares": 0, "fee_twd": 0.0, "tax_shares": 0, "tax_twd": 0.0, "net_shares": 0, "net_proceeds_twd": 0.0},
                )
                acc["shares"] += shares
                if payload.get("fee_twd") is not None:
                    acc["fee_shares"] += shares
                    acc["fee_twd"] += float(payload["fee_twd"])
                if payload.get("tax_twd") is not None:
                    acc["tax_shares"] += shares
                    acc["tax_twd"] += float(payload["tax_twd"])
                if payload.get("net_proceeds_twd") is not None:
                    acc["net_shares"] += shares
                    acc["net_proceeds_twd"] += float(payload["net_proceeds_twd"])
        except Exception:
            explicit_costs_by_leg = {}
    out: list[dict[str, Any]] = []
    for raw in rows:
        item = dict(raw)
        item["is_day_trade"] = _extract_day_trade_flag(item)
        lid = str(item.get("leg_id") or "").strip()
        leg_filled = int(item.get("filled_shares") or 0)
        acc = explicit_costs_by_leg.get(lid)
        if acc and leg_filled > 0:
            if acc["fee_shares"] == leg_filled:
                item["fee_twd"] = acc["fee_twd"]
            if acc["tax_shares"] == leg_filled:
                item["tax_twd"] = acc["tax_twd"]
            if acc["net_shares"] == leg_filled and "fee_twd" not in item and "tax_twd" not in item:
                item["net_proceeds_twd"] = acc["net_proceeds_twd"]
        out.append(item)
    return out


def _load_corporate_actions_with_coverage(
    business_date: str,
    held_symbols: Iterable[str],
    *,
    kv_json: Callable[[str], Any] = _default_kv_json,
    after_date: str | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Read canonical corporate actions & covered_symbols from market:corporate_actions:v1:<business_date>.

    - Raises CorporateActionsUnavailable if the KV key is missing, unreadable, or malformed;
      NEVER silently treats read failure as an empty event list (CR r1 F3).
    - Checks `covered_symbols` (CR r2 R5 Hole 2): returns any held symbols missing from
      `covered_symbols` so uncovered symbols are NEVER silently treated as "no events".
    """
    key = f"market:corporate_actions:v1:{business_date}"
    try:
        snapshot = kv_json(key)
    except Exception as exc:
        raise CorporateActionsUnavailable(f"live_ledger_corporate_actions_unavailable:{type(exc).__name__}") from exc
    if not isinstance(snapshot, Mapping) or not isinstance(snapshot.get("actions"), list):
        raise CorporateActionsUnavailable("live_ledger_corporate_actions_unavailable")

    held_set = {str(s).strip() for s in held_symbols if str(s).strip()}
    if not held_set:
        return [], []

    raw_covered = snapshot.get("covered_symbols")
    if isinstance(raw_covered, list):
        covered_set = {str(s).strip() for s in raw_covered if str(s).strip()}
        uncovered_symbols = sorted(held_set - covered_set)
    else:
        uncovered_symbols = sorted(held_set)

    def _in_window(raw_day: Any) -> str | None:
        day_str = str(raw_day or "").strip()
        if not day_str:
            return None
        if after_date is not None:
            return day_str if (after_date < day_str <= business_date) else None
        return day_str if day_str == business_date else None

    events: list[dict[str, Any]] = []
    for action in snapshot.get("actions") or []:
        if not isinstance(action, Mapping):
            continue
        symbol = str(action.get("symbol") or "").strip()
        if symbol not in held_set:
            continue
        kind = str(action.get("kind") or "").strip().lower()
        ex_hit = _in_window(action.get("ex_date"))
        pay_hit = _in_window(action.get("payable_date"))
        if kind == "cash":
            if pay_hit:
                events.append({"symbol": symbol, "event_type": "cash_dividend", "date": pay_hit})
            if ex_hit and ex_hit != pay_hit:
                events.append({"symbol": symbol, "event_type": "ex_dividend", "date": ex_hit})
        elif kind == "stock":
            hit = pay_hit or ex_hit
            if hit:
                events.append({"symbol": symbol, "event_type": "stock_dividend", "date": hit})
        elif kind in {"capital_reduction", "reduction", "reverse_split"}:
            hit = ex_hit or pay_hit
            if hit:
                events.append({"symbol": symbol, "event_type": "capital_reduction", "date": hit})
        elif kind in {"cash_capital_increase", "subscription", "rights_issue"}:
            hit = ex_hit or pay_hit
            if hit:
                events.append({"symbol": symbol, "event_type": "cash_capital_increase" if kind == "cash_capital_increase" else "rights_issue", "date": hit})
        elif kind == "exchange":
            hit = ex_hit or pay_hit
            if hit:
                events.append({"symbol": symbol, "event_type": "ex_rights", "date": hit})
        elif kind:
            hit = pay_hit or ex_hit
            if hit:
                events.append({"symbol": symbol, "event_type": kind, "date": hit})
    return events, uncovered_symbols


def _default_corporate_actions_loader(
    business_date: str,
    held_symbols: Iterable[str],
    *,
    kv_json: Callable[[str], Any] = _default_kv_json,
    after_date: str | None = None,
) -> list[dict[str, Any]]:
    events, _uncovered = _load_corporate_actions_with_coverage(
        business_date, held_symbols, kv_json=kv_json, after_date=after_date
    )
    return events


def _invoke_fills_loader(
    loader: Callable[..., Iterable[Mapping[str, Any]]],
    business_date: str,
    after_date: str | None,
) -> list[dict[str, Any]]:
    try:
        sig = inspect.signature(loader)
    except (TypeError, ValueError):
        return [dict(r) for r in loader(business_date)]
    params = sig.parameters
    if "after_date" in params:
        return [dict(r) for r in loader(business_date, after_date=after_date)]
    if "after" in params:
        return [dict(r) for r in loader(business_date, after=after_date)]
    positional = [
        p for p in params.values()
        if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    if len(positional) >= 2:
        return [dict(r) for r in loader(business_date, after_date)]
    return [dict(r) for r in loader(business_date)]


def _default_alert_store():
    from services.live_intake import D1IntakeRepository

    return D1IntakeRepository()


def build_live_ledger_alert_payload(
    *,
    kind: str,
    business_date: str,
    reason: str,
    at: datetime,
    missing_symbols: Iterable[str] = (),
    corporate_actions: Iterable[Mapping[str, Any]] = (),
    holdings_mismatches: Iterable[Mapping[str, Any]] = (),
    unreconciled_prior_day_legs: Iterable[Mapping[str, Any]] = (),
    uncovered_symbols: Iterable[str] = (),
) -> dict[str, Any]:
    """Build a safe Discord webhook embed (zero account IDs, zero raw balances)."""
    tw_stamp = at.astimezone(TW).strftime("%Y-%m-%d %H:%M:%S TW")
    safe_reason = re.sub(r"[^A-Za-z0-9_.,:-]", "_", str(reason or "live_ledger_error"))[:140]
    safe_day = re.sub(r"[^0-9-]", "", str(business_date or ""))[:10]
    symbols = sorted({re.sub(r"[^A-Za-z0-9]", "", str(s))[:16] for s in missing_symbols if str(s).strip()})
    uncovered = sorted({re.sub(r"[^A-Za-z0-9]", "", str(s))[:16] for s in uncovered_symbols if str(s).strip()})
    ca_items = [
        f"{re.sub(r'[^A-Za-z0-9]', '', str(ev.get('symbol') or ''))[:16]}:{re.sub(r'[^A-Za-z0-9_]', '', str(ev.get('event_type') or ''))[:32]}"
        for ev in corporate_actions
        if isinstance(ev, Mapping)
    ]
    holding_items = [
        f"{re.sub(r'[^A-Za-z0-9]', '', str(m.get('symbol') or ''))[:16]} "
        f"(帳本={int(m.get('ledger_shares') or 0)} 股, 券商={int(m.get('broker_shares') or 0)} 股, 差={int(m.get('diff_shares') or 0):+d} 股)"
        for m in holdings_mismatches
        if isinstance(m, Mapping) and str(m.get("symbol") or "").strip()
    ]
    prior_leg_items = [
        f"{re.sub(r'[^A-Za-z0-9_:-]', '', str(leg.get('leg_id') or ''))[:48]} "
        f"({re.sub(r'[^A-Za-z0-9]', '', str(leg.get('symbol') or ''))[:16]} "
        f"{re.sub(r'[^a-z]', '', str(leg.get('side') or '').lower())[:8]} "
        f"trade_date={re.sub(r'[^0-9-]', '', str(leg.get('trade_date') or ''))[:10]} "
        f"status={re.sub(r'[^A-Z_]', '', str(leg.get('status') or '').upper())[:24]})"
        for leg in unreconciled_prior_day_legs
        if isinstance(leg, Mapping) and str(leg.get("leg_id") or leg.get("symbol") or "").strip()
    ]

    lines = [
        f"**交易日：** `{safe_day}`",
        f"**失敗檢查 / 原因：** `{safe_reason}`",
        f"**時間：** {tw_stamp}",
    ]
    if symbols:
        lines.append(f"**缺報價標的：** `{', '.join(symbols)}`")
    if holding_items:
        lines.append(f"**持股差異標的：** `{'; '.join(holding_items)}`")
    if prior_leg_items:
        lines.append(f"**前一日未結委託 leg：** `{'; '.join(prior_leg_items)}`")
    if uncovered:
        lines.append(f"**公司行為資料未涵蓋標的：** `{', '.join(uncovered)}`")
    if ca_items:
        lines.append(f"**股利 / 除權息事件（未算作出入金）：** `{', '.join(ca_items)}`")

    if kind == "holdings":
        if safe_reason == "live_ledger_unreconciled_prior_day_legs":
            title = "⚠️ 實盤每日帳本偵測到前一日未結委託 leg — 當日不關帳、已暫停新買單"
            lines.append("系統帳本仍有前一日未結委託 leg（非股數差異），請 M1-c 取得 Wei 核准後執行 `tools/live/live_position_align.py --kind reconciliation --expected-delta-shares 0 --apply`（若查證為漏收成交請改用 `--kind missed_fill --broker-order-id <編號> --shares <股數> --price <價格> --filled-at <時間> --apply`）結清前一日 leg，再重試關帳。賣單與停損不受影響。")
        else:
            title = "⚠️ 實盤每日帳本持股對帳不符 — 當日不關帳、已暫停新買單"
            lines.append("系統帳本持股與券商實際持股不一致（可能為成交回報漏收、緊急手動賣出、配股或減資），當日暫不關帳並將於 30 分鐘後重試；若確認為漏收成交請執行 `tools/live/live_position_align.py --kind missed_fill --broker-order-id <編號> --shares <股數> --price <價格> --filled-at <時間> --apply`；若為手動賣出／配股／減資請執行對應 `--kind` 完成對齊（手動賣出須填 `--kind manual_sell --net-proceeds-twd <實收淨額>`）。賣單與停損不受影響。")
        color = 0xED4245
    elif kind == "reconciliation":
        if safe_reason == "live_ledger_manual_sell_proceeds_required":
            title = "⚠️ 實盤每日帳本手動賣出金額待補 — 當日不關帳"
            lines.append("偵測到手動賣出持股對齊紀錄缺少實收淨額（`net_proceeds_twd`），系統絕不關閉現金對帳。請 M1-c 依券商對帳單實收淨額執行 `tools/live/live_position_align.py --kind manual_sell --net-proceeds-twd <實收淨額> --apply` 補齊後再重試關帳。")
            color = 0xED4245
        elif safe_reason == "live_ledger_corporate_action_pending_manual_confirmation":
            title = "⚠️ 實盤每日帳本除權／配股／減資／現增 — 待人工確認"
            lines.append("偵測到配股、除權、減資或現金增資事件，系統不會自動猜測數字亦不關帳。請 M1-c 取得 Wei 核准原文後執行 `tools/live/live_corporate_action_confirm.py --apply`（若伴隨股數變動亦須先執行 `tools/live/live_position_align.py --apply`）寫入確認紀錄，再重試關帳。")
            color = 0xF0B232
        else:
            title = "⚠️ 實盤每日帳本現金對帳不符 — 當日不關帳"
            lines.append("券商現金與「昨日現金＋今日成交＋已記錄手動賣出實收＋交割＋已記錄出入金＋股利＋手續費月退」超過整數手續費／稅捨入容許差額，當日尚未關帳，請核對後再補記或處理。")
            color = 0xED4245
    else:
        title = "⚠️ 實盤每日淨值快照失敗 — 已達 21:00 重試上限"
        lines.append("盤後每 30 分鐘重試至 21:00 仍未成功寫入 `live_daily_snapshots_v1`，請人工檢查上述缺報價標的或失敗檢查。")
        color = 0xF0B232

    return {
        "embeds": [
            {
                "title": title,
                "description": "\n".join(lines),
                "color": color,
                "footer": {"text": "StockVision · Live Ledger (Card #963)"},
            }
        ]
    }


def _send_discord_webhook(
    payload: dict[str, Any],
    *,
    env: Mapping[str, str] | None = None,
    business_date: str = "",
    reason: str = "",
) -> bool:
    values = env if env is not None else os.environ
    safe_day = re.sub(r"[^0-9-]", "", str(business_date or ""))[:10]
    safe_reason = re.sub(r"[^A-Za-z0-9_.:-]", "_", str(reason or "live_ledger_error"))[:140]
    webhook_url = str(values.get("DISCORD_WEBHOOK_URL") or "").strip()
    if not webhook_url or httpx is None:
        logger.error(
            "[LiveLedgerRunner] Discord alert not sent: webhook unavailable (business_date=%s, reason=%s)",
            safe_day,
            safe_reason,
        )
        return False
    try:
        resp = httpx.post(webhook_url, json=payload, timeout=ALERT_HTTP_TIMEOUT_SECONDS)
        if 200 <= int(resp.status_code) < 300:
            return True
        logger.error(
            "[LiveLedgerRunner] Discord alert send failed (business_date=%s, reason=%s, status=%s)",
            safe_day,
            safe_reason,
            int(resp.status_code),
        )
        return False
    except Exception as exc:
        logger.error(
            "[LiveLedgerRunner] Discord alert send failed (business_date=%s, reason=%s, error=%s)",
            safe_day,
            safe_reason,
            exc.__class__.__name__,
        )
        return False


def _rollback_alert_dedup(alert_store: Any, alert_key: str, business_date: str, reason: str) -> None:
    if alert_store is None:
        return
    try:
        clear_reason = getattr(alert_store, "clear_alert_reason", None)
        if callable(clear_reason):
            clear_reason(alert_key[:100], business_date, reason[:300])
        else:
            alert_store.clear_alert(alert_key[:100])
    except Exception:
        pass


def _emit_deduped_alert(
    *,
    alert_store: Any,
    alert_key: str,
    business_date: str,
    reason: str,
    payload: dict[str, Any],
    alert_sender: Callable[[dict[str, Any]], Any] | None,
    env: Mapping[str, str],
) -> bool:
    safe_day = re.sub(r"[^0-9-]", "", str(business_date or ""))[:10]
    safe_reason = re.sub(r"[^A-Za-z0-9_.:-]", "_", str(reason or "live_ledger_error"))[:140]
    fresh = True
    registered = False
    if alert_store is not None:
        try:
            fresh = bool(alert_store.raise_alert(alert_key[:100], business_date, reason[:300]))
            registered = fresh
        except Exception as exc:
            logger.error(
                "[LiveLedgerRunner] alert_store.raise_alert failed (business_date=%s, reason=%s, error=%s)",
                safe_day,
                safe_reason,
                exc.__class__.__name__,
            )
            fresh = True
    if not fresh:
        return False
    sent = False
    try:
        if alert_sender is not None:
            result = alert_sender(payload)
            sent = True if result is None else bool(result)
            if not sent:
                logger.error(
                    "[LiveLedgerRunner] alert_sender returned false (business_date=%s, reason=%s)",
                    safe_day,
                    safe_reason,
                )
        else:
            sent = _send_discord_webhook(payload, env=env, business_date=safe_day, reason=safe_reason)
    except Exception as exc:
        logger.error(
            "[LiveLedgerRunner] alert_sender raised error (business_date=%s, reason=%s, error=%s)",
            safe_day,
            safe_reason,
            exc.__class__.__name__,
        )
        sent = False
    if not sent and registered:
        # CR r1 F4: rollback dedup registration on send failure so the next 30m pass retries.
        _rollback_alert_dedup(alert_store, alert_key, business_date, reason)
    return sent


def _clear_alert(alert_store: Any, alert_key: str) -> None:
    if alert_store is None:
        return
    try:
        alert_store.clear_alert(alert_key[:100])
    except Exception:
        pass


def _missing_mark_symbols(
    observation: Mapping[str, Any],
    marks: Mapping[str, Mapping[str, Any]],
    business_date: str,
) -> list[str]:
    missing: list[str] = []
    for pos in observation.get("positions") or []:
        shares = int(pos.get("shares") or 0)
        if shares <= 0:
            continue
        symbol = str(pos.get("symbol") or "").strip()
        if not symbol:
            continue
        mark = marks.get(symbol)
        price = mark.get("price") if isinstance(mark, Mapping) else None
        ok = (
            isinstance(mark, Mapping)
            and str(mark.get("date") or "") == business_date
            and bool(str(mark.get("source") or "").strip())
            and not isinstance(price, bool)
            and isinstance(price, (int, float))
            and float(price) > 0
        )
        if not ok:
            missing.append(symbol)
    return sorted(set(missing))


def _parse_utc_ts(raw: Any) -> datetime | None:
    text = str(raw or "").strip()
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _recent_broker_alignments(
    query_fn: Callable[[str, list[Any] | None, float], list[dict[str, Any]]],
    *,
    account_scope: str | None = None,
    previous_snapshot: Mapping[str, Any] | None,
    business_date: str,
    now_utc: datetime,
) -> list[dict[str, Any]]:
    """Return broker_holdings_alignment records in (previous_snapshot, business_date] (shared with F3 digest)."""
    rows = list_broker_ledger_alignments(query_fn, limit=200, timeout=5.0)
    prev_created = previous_snapshot.get("created_at") if isinstance(previous_snapshot, Mapping) else None
    prev_date = str(previous_snapshot.get("business_date") or "").strip() if isinstance(previous_snapshot, Mapping) else ""
    return filter_position_alignments_for_window(
        rows,
        account_scope=account_scope,
        business_date=business_date,
        after_date=prev_date or None,
        previous_created_at=prev_created,
        now_utc=now_utc,
    )


def run_live_daily_snapshot(
    *,
    business_date: str | None = None,
    now: datetime | None = None,
    env: Mapping[str, str] | None = None,
    kv_json: Callable[[str], Any] = _default_kv_json,
    read_holiday: Callable[[str], Any] = _default_holiday,
    ledger: Any = None,
    has_live_orders: Callable[[], bool] | None = None,
    market: Any = None,
    observation: Mapping[str, Any] | None = None,
    marks: Mapping[str, Mapping[str, Any]] | None = None,
    fills_loader: Callable[..., Iterable[Mapping[str, Any]]] | None = None,
    corporate_actions_loader: Callable[[str, Iterable[str]], Iterable[Mapping[str, Any]]] | None = None,
    execution_query: Callable[[str, list[Any] | None, float], list[dict[str, Any]]] | None = None,
    alignment_checker: Callable[[Mapping[str, Any], str], Mapping[str, Any]] | None = None,
    alert_store: Any = _DEFAULT_ALERT_STORE_SENTINEL,
    alert_sender: Callable[[dict[str, Any]], Any] | None = None,
    skip_if_closed: bool | None = None,
    alert_deadline_tw: time = ALERT_DEADLINE_TW,
    force_alert: bool = False,
) -> dict[str, Any]:
    """Execute one post-close daily Live NAV snapshot pass (W1 + W2 + W3)."""
    values = env if env is not None else os.environ
    current = (now or datetime.now(timezone.utc))
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    now_tw = current.astimezone(TW)
    day = business_date or now_tw.date().isoformat()

    # CR r1 F4: production route defaults to persistent _default_alert_store() for daily dedup.
    resolved_alert_store = alert_store
    if resolved_alert_store is _DEFAULT_ALERT_STORE_SENTINEL:
        try:
            resolved_alert_store = _default_alert_store()
        except Exception as exc:
            logger.error(
                "[LiveLedgerRunner] default alert_store init failed (business_date=%s, error=%s)",
                day,
                exc.__class__.__name__,
            )
            resolved_alert_store = None

    is_holiday = _is_holiday_from_reader(read_holiday)
    past_deadline = force_alert or (now_tw.date().isoformat() > day) or (now_tw.time() >= alert_deadline_tw)

    def _fail(
        reason: str,
        *,
        kind: str = "snapshot",
        missing_symbols: Iterable[str] = (),
        corporate_actions: Iterable[Mapping[str, Any]] = (),
        holdings_mismatches: Iterable[Mapping[str, Any]] = (),
        unreconciled_prior_day_legs: Iterable[Mapping[str, Any]] = (),
        uncovered_symbols: Iterable[str] = (),
        extra: Mapping[str, Any] | None = None,
        immediate_alert: bool = False,
    ) -> dict[str, Any]:
        should_alert = immediate_alert or past_deadline
        alerted = False
        if should_alert:
            payload = build_live_ledger_alert_payload(
                kind=kind,
                business_date=day,
                reason=reason,
                at=current,
                missing_symbols=missing_symbols,
                corporate_actions=corporate_actions,
                holdings_mismatches=holdings_mismatches,
                unreconciled_prior_day_legs=unreconciled_prior_day_legs,
                uncovered_symbols=uncovered_symbols,
            )
            if kind == "holdings":
                key = HOLDINGS_ALIGNMENT_ALERT_KEY
            elif kind == "reconciliation":
                key = CASH_RECONCILIATION_ALERT_KEY
            else:
                key = DAILY_SNAPSHOT_ALERT_KEY
            alerted = _emit_deduped_alert(
                alert_store=resolved_alert_store,
                alert_key=key,
                business_date=day,
                reason=reason,
                payload=payload,
                alert_sender=alert_sender,
                env=values,
            )
        status_value = (
            "reconciliation_failed"
            if kind in {"reconciliation", "holdings"}
            else ("failed_alerted" if should_alert else "retry_pending")
        )
        out: dict[str, Any] = {
            "status": status_value,
            "business_date": day,
            "reason": reason,
            "missing_symbols": sorted(set(str(s) for s in missing_symbols if str(s).strip())),
            "alerted": alerted,
            "retry_until_tw": alert_deadline_tw.strftime("%H:%M"),
        }
        if extra:
            out.update(extra)
        return out

    # 1. Read & validate trading:live_config (single owner of session close time and mode).
    try:
        raw_live_config = kv_json("trading:live_config")
    except Exception as exc:
        return _fail(f"live_config_read_failed:{type(exc).__name__}")
    if raw_live_config is None:
        return _fail("live_config_unavailable")
    try:
        live_config = validate_live_config(raw_live_config)
    except LiveConfigInvalid as exc:
        return _fail(str(exc))

    # 2. Check activation: mode='paper' (without trial) OR zero live orders/ledger => not_started (no write, no alert).
    trial_enabled = is_trial_enabled(values)
    if live_config["mode"] == "live" and trial_enabled:
        return _fail("live_trial_conflicts_with_formal_mode")
    live_active = (live_config["mode"] == "live") or trial_enabled
    if not live_active:
        return {"status": "not_started", "reason": "live_config_mode_paper", "business_date": day, "alerted": False}

    # Resolve ledger before checking orders/snapshots.
    try:
        active_ledger = ledger if ledger is not None else LiveLedger()
    except Exception as exc:
        return _fail(f"live_ledger_unavailable:{type(exc).__name__}")

    try:
        has_orders = bool(has_live_orders()) if has_live_orders is not None else _default_has_live_orders()
        has_snapshots = bool(active_ledger.has_any_snapshot())
    except Exception as exc:
        return _fail(f"live_orders_check_failed:{type(exc).__name__}")
    if not has_orders and not has_snapshots:
        return {"status": "not_started", "reason": "no_live_orders_yet", "business_date": day, "alerted": False}

    # 3. Trading-day check (holiday KV + weekday).
    try:
        if not _is_trading_day(day, is_holiday):
            return {"status": "skipped", "reason": "non_trading_day", "business_date": day, "alerted": False}
    except Exception as exc:
        return _fail(f"trading_calendar_unavailable:{type(exc).__name__}")

    # 4. Session close time from trading:live_config.session (never hardcoded).
    day_ref = datetime.fromisoformat(f"{day}T12:00:00+08:00")
    close_at = session_close_at(live_config, day_ref)
    if now_tw < close_at:
        return {
            "status": "rejected",
            "business_date": day,
            "reason": "live_ledger_observation_before_session_close",
            "session_close_tw": live_config["session"]["continuous_close"],
            "alerted": False,
        }

    # 5. Scheduled retry shortcut: if caller did not pass an explicit observation and day is already closed,
    #    verify existing row integrity and return idempotently without re-hitting broker.
    auto_skip_closed = (observation is None) if skip_if_closed is None else bool(skip_if_closed)
    if auto_skip_closed:
        try:
            existing_scope = active_ledger.latest_account_scope()
            if existing_scope:
                existing_row = active_ledger.snapshot_for_date(existing_scope, day)
                if existing_row is not None:
                    prev_for_verify = active_ledger.previous_snapshot(existing_scope, day)
                    ok, verify_err = verify_snapshot_row(existing_row, prev_for_verify)
                    if not ok:
                        return _fail(verify_err or "live_snapshot_integrity_failed", immediate_alert=True)
                    return {
                        "status": "already_closed",
                        "idempotent": True,
                        "business_date": day,
                        "payload_sha256": existing_row["payload_sha256"],
                        "drawdown": existing_row["drawdown"],
                        "alerted": False,
                    }
        except Exception as exc:
            return _fail(f"live_ledger_read_failed:{type(exc).__name__}")

    # 6. Read trading:config fees & broker observation + marks.
    try:
        trading_config = kv_json("trading:config")
        fees = trading_config.get("fees") if isinstance(trading_config, Mapping) else None
    except Exception as exc:
        return _fail(f"trading_config_read_failed:{type(exc).__name__}")

    if observation is None:
        try:
            if market is None:
                from services.live_market import GatewayLiveMarket

                risk_config = kv_json("trading:risk_config")
                market = GatewayLiveMarket(
                    live_config=live_config,
                    trading_config=trading_config,
                    risk_config=risk_config,
                    trading_day_confirmed=True,
                    env=values,
                )
            observation, marks = market.account(day)
        except Exception as exc:
            return _fail(f"live_account_observation_unavailable:{type(exc).__name__}:{exc}")
    else:
        marks = marks if marks is not None else {}

    # 7. Verify observation integrity & post-close timestamp before proceeding (PR #912 F3).
    try:
        verify_observation_sha256(observation)
    except ValueError as exc:
        return _fail(str(exc))

    observed_raw = str(observation.get("observed_at") or "")
    try:
        observed_dt = datetime.fromisoformat(observed_raw)
    except ValueError:
        return _fail("live_ledger_observation_not_on_business_date")
    if observed_dt.tzinfo is None or observed_dt.astimezone(TW).date().isoformat() != day:
        return _fail("live_ledger_observation_not_on_business_date")
    if observed_dt.astimezone(TW) < close_at:
        return {
            "status": "rejected",
            "business_date": day,
            "reason": "live_ledger_observation_before_session_close",
            "session_close_tw": live_config["session"]["continuous_close"],
            "alerted": False,
        }

    # Check missing marks explicitly so Discord alert lists exact missing symbol(s).
    missing_syms = _missing_mark_symbols(observation, marks, day)
    if missing_syms:
        return _fail(
            f"live_ledger_mark_missing:{','.join(missing_syms)}",
            missing_symbols=missing_syms,
        )

    account_scope = str(observation["account_scope"])
    try:
        existing_same_day = active_ledger.snapshot_for_date(account_scope, day)
        previous = active_ledger.previous_snapshot(account_scope, day)
        prev_date = str(previous["business_date"]) if previous is not None else None
        net_flow = active_ledger.net_flow(account_scope, day, after=prev_date)
        div_fn = getattr(active_ledger, "cash_dividends_total", None)
        cash_dividends = float(div_fn(account_scope, day, after=prev_date)) if callable(div_fn) else 0.0
        rebate_fn = getattr(active_ledger, "commission_rebates_total", None)
        commission_rebates = float(rebate_fn(account_scope, day, after=prev_date)) if callable(rebate_fn) else 0.0
        confirm_fn = getattr(active_ledger, "list_corporate_action_confirmations", None)
        corp_confirmations = (
            list(confirm_fn(account_scope, day, after=prev_date))
            if callable(confirm_fn)
            else []
        )
        missed_fn = getattr(active_ledger, "list_missed_fills", None)
        manual_missed_fills = (
            list(missed_fn(account_scope, day, after=prev_date))
            if callable(missed_fn)
            else []
        )
    except Exception as exc:
        return _fail(f"live_ledger_read_failed:{type(exc).__name__}")

    # 8a. CR r2 W1 + W2 + SA #3: Reconcile BOTH Holdings AND Cash before closing.
    # Reuse shared live_position_alignment.check_broker_ledger_alignment (PR #913 r4).
    exec_query = execution_query
    if exec_query is None:
        ledger_query = getattr(active_ledger, "_query", None)
        if callable(ledger_query):
            exec_query = ledger_query
        else:
            from services.d1_domain_client import D1DataDomain, DomainD1Client

            exec_query = DomainD1Client(D1DataDomain.EXECUTION, require_specific=True).query

    try:
        holdings_alignment = (
            dict(alignment_checker(observation, day))
            if alignment_checker is not None
            else check_broker_ledger_alignment(exec_query, observation, today=day, now=current)
        )
    except Exception as exc:
        return _fail(f"live_ledger_holdings_check_failed:{type(exc).__name__}")

    if not holdings_alignment.get("aligned"):
        mismatches = list(holdings_alignment.get("mismatches") or [])
        prior_day_legs = list(holdings_alignment.get("unreconciled_prior_day_legs") or [])
        if not mismatches and prior_day_legs:
            return _fail(
                "live_ledger_unreconciled_prior_day_legs",
                kind="holdings",
                holdings_mismatches=mismatches,
                unreconciled_prior_day_legs=prior_day_legs,
                extra={
                    "holdings_alignment": holdings_alignment,
                    "holdings_mismatches": mismatches,
                    "unreconciled_prior_day_legs": prior_day_legs,
                    "alignment_tool": "tools/live/live_position_align.py",
                },
                immediate_alert=True,
            )
        return _fail(
            "live_ledger_holdings_mismatch",
            kind="holdings",
            holdings_mismatches=mismatches,
            unreconciled_prior_day_legs=prior_day_legs,
            extra={
                "holdings_alignment": holdings_alignment,
                "holdings_mismatches": mismatches,
                "unreconciled_prior_day_legs": prior_day_legs,
                "alignment_tool": "tools/live/live_position_align.py",
            },
            immediate_alert=True,
        )

    broker_alignments: list[dict[str, Any]] = []
    if alignment_checker is None:
        try:
            broker_alignments = _recent_broker_alignments(
                exec_query,
                account_scope=account_scope,
                previous_snapshot=previous,
                business_date=day,
                now_utc=current.astimezone(timezone.utc),
            )
        except Exception:
            broker_alignments = []

    # 8b. W3 + CR r1 F2/F3/F6 + CR r2 R2/R3/R5/R6/W1 Cash & Day-1 Reconciliation.
    recon_result: dict[str, Any] | None = None
    try:
        today_fills = (
            _invoke_fills_loader(fills_loader, day, prev_date)
            if fills_loader is not None
            else _default_day_fills(day, query_fn=exec_query, after_date=prev_date)
        )
    except Exception as exc:
        return _fail(f"live_ledger_fills_read_failed:{type(exc).__name__}")

    held_symbols = sorted(
        {str(p.get("symbol") or "").strip() for p in observation.get("positions") or [] if int(p.get("shares") or 0) > 0}
        | {str(f.get("symbol") or "").strip() for f in today_fills if str(f.get("symbol") or "").strip()}
    )
    uncovered_symbols: list[str] = []
    try:
        if corporate_actions_loader is not None:
            corp_actions = list(corporate_actions_loader(day, held_symbols))
        else:
            corp_actions, uncovered_symbols = _load_corporate_actions_with_coverage(
                day,
                held_symbols,
                kv_json=kv_json,
                after_date=prev_date,
            )
    except CorporateActionsUnavailable as exc:
        return _fail(str(exc))
    except Exception as exc:
        return _fail(f"live_ledger_corporate_actions_unavailable:{type(exc).__name__}")

    day_trade_eligible = bool(live_config.get("day_trade_eligible_account") is True)
    try:
        if previous is not None:
            recon_result = reconcile_live_cash(
                previous_snapshot=previous,
                observation=observation,
                business_date=day,
                recorded_cashflows=net_flow,
                recorded_cash_dividends=cash_dividends,
                recorded_commission_rebates=commission_rebates,
                today_fills=today_fills,
                fees=fees,
                corporate_actions=corp_actions,
                corporate_action_confirmations=corp_confirmations,
                uncovered_corporate_action_symbols=uncovered_symbols,
                broker_alignments=broker_alignments,
                day_trade_eligible_account=day_trade_eligible,
            )
        else:
            recon_result = reconcile_live_day_one(
                observation=observation,
                business_date=day,
                today_fills=today_fills,
                fees=fees,
                corporate_actions=corp_actions,
                is_holiday=is_holiday,
                corporate_action_confirmations=corp_confirmations,
                uncovered_corporate_action_symbols=uncovered_symbols,
                recorded_cash_dividends=cash_dividends,
                recorded_commission_rebates=commission_rebates,
                day_trade_eligible_account=day_trade_eligible,
            )
    except Exception as exc:
        return _fail(f"live_ledger_reconciliation_error:{exc}")

    if not recon_result["matched"]:
        # Day-1 unsettled pending waits for broker settlement list updates (30m retry until 21:00 TW);
        # Day 2+ reconciliation mismatch or corporate action alerts immediately (deduped once/day).
        immediate = (previous is not None) or bool(recon_result.get("corporate_action_events"))
        return _fail(
            str(recon_result["reason"] or "live_ledger_cash_reconciliation_mismatch"),
            kind="reconciliation",
            corporate_actions=recon_result.get("corporate_action_events") or (),
            uncovered_symbols=recon_result.get("uncovered_corporate_action_symbols") or (),
            extra={"reconciliation": recon_result, "holdings_alignment": holdings_alignment},
            immediate_alert=immediate,
        )

    # 9. Build & append immutable daily snapshot (idempotent on exact payload_sha256; errors on mismatch).
    # CR r3 F3: pass all 5 concurrent-write invariants so append_snapshot aborts if any landed mid-flight.
    try:
        snapshot = build_daily_snapshot(
            observation=observation,
            business_date=day,
            marks=marks,
            net_external_flow=net_flow,
            previous=previous,
            session_close=live_config["session"],
        )
        append_kwargs: dict[str, Any] = {}
        try:
            append_params = inspect.signature(active_ledger.append_snapshot).parameters
        except (TypeError, ValueError):
            append_params = {}
        if "expected_cash_dividends" in append_params:
            append_kwargs["expected_cash_dividends"] = cash_dividends
        if "expected_commission_rebates" in append_params:
            append_kwargs["expected_commission_rebates"] = commission_rebates
        if "expected_corporate_action_confirmations_digest" in append_params:
            append_kwargs["expected_corporate_action_confirmations_digest"] = corporate_action_confirmations_digest(
                corp_confirmations
            )
        if "expected_position_alignments_digest" in append_params:
            append_kwargs["expected_position_alignments_digest"] = position_alignments_digest(
                broker_alignments
            )
        if "expected_missed_fills_digest" in append_params:
            append_kwargs["expected_missed_fills_digest"] = missed_fills_digest(
                manual_missed_fills
            )
        saved = active_ledger.append_snapshot(snapshot, **append_kwargs)
    except Exception as exc:
        reason = str(exc) or f"live_snapshot_write_failed:{type(exc).__name__}"
        return _fail(reason, immediate_alert=(reason == "live_snapshot_conflict"))

    _clear_alert(resolved_alert_store, DAILY_SNAPSHOT_ALERT_KEY)
    _clear_alert(resolved_alert_store, CASH_RECONCILIATION_ALERT_KEY)
    _clear_alert(resolved_alert_store, HOLDINGS_ALIGNMENT_ALERT_KEY)

    return {
        "status": "ok",
        "business_date": day,
        "idempotent": existing_same_day is not None,
        "payload_sha256": saved["payload_sha256"],
        "return_index": saved["return_index"],
        "peak_return_index": saved["peak_return_index"],
        "drawdown": saved["drawdown"],
        "net_external_flow": saved["net_external_flow"],
        "holdings_alignment": holdings_alignment,
        "reconciliation": recon_result,
        "alerted": False,
    }


def _unavailable_status(reason: str, *, live_active: bool | None = None) -> dict[str, Any]:
    return {
        "status": "unavailable",
        "enabled": False,
        "buy_paused": False,
        "reason": reason,
        "latest_business_date": None,
        "expected_previous_trading_date": None,
        "daily_return": None,
        "drawdown": None,
        "live_active": live_active,
    }


def get_live_ledger_status(
    *,
    now: datetime | None = None,
    env: Mapping[str, str] | None = None,
    kv_json: Callable[[str], Any] | None = None,
    read_holiday: Callable[[str], Any] | None = None,
    ledger: Any = None,
    total_timeout_seconds: float = STATUS_CHECK_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Read-only drawdown buy-pause & latest snapshot status for /bot and Home (zero secrets/amounts).

    CR r2 R4 + SA #2: Strictly bounded by `total_timeout_seconds` (default 1.0s) using
    `LiveLedger(fast_fail=True, read_timeout=...)` so GET /finlab/execution/submission-state
    NEVER stalls even when D1 is busy or pause.enabled=false.
    """
    values = env if env is not None else os.environ
    current = (now or datetime.now(timezone.utc))
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    today = current.astimezone(TW).date().isoformat()
    budget = max(0.05, float(total_timeout_seconds))

    def _fast_kv_json(key: str) -> Any:
        if kv_json is not None:
            return kv_json(key)
        from services import kv_client

        return kv_client.get_json(key, default=None, timeout=min(1.0, budget), strict=True)

    def _fast_holiday(key: str) -> Any:
        if read_holiday is not None:
            return read_holiday(key)
        from services import kv_client

        return kv_client.get(key, timeout=min(1.0, budget), strict=True)

    is_holiday = _is_holiday_from_reader(_fast_holiday)

    def _inner() -> dict[str, Any]:
        try:
            raw_cfg = _fast_kv_json("trading:live_config")
            if raw_cfg is None:
                return _unavailable_status("live_config_unavailable", live_active=None)
            live_config = validate_live_config(raw_cfg)
        except Exception as exc:
            reason = str(exc) if isinstance(exc, LiveConfigInvalid) else "live_config_unavailable"
            return _unavailable_status(reason, live_active=None)

        live_active = (live_config["mode"] == "live") or is_trial_enabled(values)
        pause_enabled = bool(live_config["pause"]["enabled"])
        active_ledger = ledger
        if active_ledger is None:
            try:
                active_ledger = LiveLedger(fast_fail=True, read_timeout=min(1.0, budget))
            except Exception:
                active_ledger = None

        if not pause_enabled:
            latest_date: str | None = None
            drawdown: float | None = None
            if active_ledger is not None:
                try:
                    scope = active_ledger.latest_account_scope()
                    if scope:
                        rows = active_ledger.latest_two_snapshots(scope)
                        if rows:
                            latest_date = str(rows[0].get("business_date") or "") or None
                            drawdown = float(rows[0]["drawdown"])
                except Exception:
                    return _unavailable_status("live_ledger_status_unavailable", live_active=live_active)
            return {
                "status": "ok",
                "enabled": False,
                "buy_paused": False,
                "reason": None,
                "latest_business_date": latest_date,
                "expected_previous_trading_date": None,
                "daily_return": None,
                "drawdown": drawdown,
                "live_active": live_active,
            }

        eval_result = evaluate_live_drawdown_pause(
            live_config=live_config,
            ledger=active_ledger,
            today=today,
            side="buy",
            is_holiday=is_holiday,
        )
        unreadable_reasons = {
            "live_pause_ledger_timeout",
            "live_pause_ledger_unreadable",
            "live_pause_calendar_unavailable",
        }
        status_val = "unavailable" if eval_result.get("reason") in unreadable_reasons else "ok"
        return {
            "status": status_val,
            "enabled": True,
            "buy_paused": bool(eval_result["buy_paused"]),
            "reason": eval_result["reason"],
            "latest_business_date": eval_result["latest_business_date"],
            "expected_previous_trading_date": eval_result["expected_previous_trading_date"],
            "daily_return": eval_result["daily_return"],
            "drawdown": eval_result["drawdown"],
            "live_active": live_active,
        }

    try:
        return _run_with_timeout(_inner, budget)
    except TimeoutError:
        return _unavailable_status("live_ledger_status_timeout", live_active=None)
    except Exception:
        return _unavailable_status("live_ledger_status_unavailable", live_active=None)
