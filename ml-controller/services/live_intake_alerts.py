"""Card #964 (W3 + CR r1 F4): Forward live-intake summary["warnings"] to Discord and ops log.

Invariants (SPEC W3 + CR r1 F4):
- Every warning in summary["warnings"] is forwarded to Discord + ops ``system_logs``.
- Deduplicated once per day per (event, reason, order_id | symbol) via execution D1
  ``live_intake_alert_state_v1`` with a safe in-memory fallback when DB is unavailable,
  so two different stocks/orders failing with the same reason BOTH emit.
- If >5 alerts are pending in a single pass, batch them into 1 combined Discord alert
  listing each item (symbol, shares, reason — zero accounts/amounts).
- On send failure (or unset webhook), write ``logger.error`` (date + reason code) and
  rollback/clear the dedup registration so the next pass retries.
- Payload carries ONLY symbol, shares (when present), and reason (plus event / date /
  timestamp). NEVER includes account numbers, cash/NAV/notional amounts, prices,
  authorization hashes, or secrets.
- Alert delivery errors never raise and never block intake reconciliation or exits.
"""

from __future__ import annotations

import json
import logging
import os
import re
import threading
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Mapping
from zoneinfo import ZoneInfo

try:
    import httpx
except ModuleNotFoundError:  # allow pure domain tests without HTTP deps
    httpx = None

logger = logging.getLogger(__name__)

TW = ZoneInfo("Asia/Taipei")
ALERT_HTTP_TIMEOUT_SECONDS = 2.0
DISCORD_WARNING_ALERT_KEY = "live_intake_discord_warning"
DISCORD_PENDING_ALERT_KEY = "live_intake_discord_pending"
BATCH_ALERT_THRESHOLD = 5

_SAFE_TOKEN_RE = re.compile(r"[^A-Za-z0-9_.:/-]")
_SAFE_SYMBOL_RE = re.compile(r"^[A-Za-z0-9]{1,12}$")

_FALLBACK_LOCK = threading.Lock()
_FALLBACK_SENT: set[tuple[str, str]] = set()
_FALLBACK_PENDING: dict[tuple[str, str], dict[str, Any]] = {}


def reset_fallback_warning_dedupe() -> None:
    """Test helper: clear process-local fallback dedupe and pending retry caches."""
    with _FALLBACK_LOCK:
        _FALLBACK_SENT.clear()
        _FALLBACK_PENDING.clear()


def compute_order_telemetry(
    *,
    paper_fill_dt: datetime | None,
    submit_moment: datetime,
    paper_price: float | None,
    live_limit_price: float,
) -> dict[str, Any]:
    """Card #964 W2: compute per-order paper-fill-time, live-submit-time, lag_seconds, and price_diff."""
    lag_seconds = round((submit_moment - paper_fill_dt).total_seconds(), 3) if paper_fill_dt is not None else None
    price_diff = round(float(live_limit_price) - paper_price, 4) if paper_price is not None else None
    price_diff_bps = (
        round(((float(live_limit_price) - paper_price) / paper_price) * 10000.0, 2)
        if paper_price is not None and paper_price > 0
        else None
    )
    return {
        "paper_fill_time": paper_fill_dt.isoformat() if paper_fill_dt is not None else None,
        "live_submit_time": submit_moment.isoformat(),
        "lag_seconds": lag_seconds,
        "paper_price": paper_price,
        "price_diff": price_diff,
        "price_diff_bps": price_diff_bps,
    }


def _safe_token(value: Any, limit: int = 120) -> str | None:
    if value is None:
        return None
    cleaned = _SAFE_TOKEN_RE.sub("_", str(value).strip())[:limit]
    return cleaned or None


def sanitize_warning_record(warning: Mapping[str, Any], *, repository: Any | None = None) -> dict[str, Any]:
    """Extract ONLY symbol, shares, event, and reason — zero account/amount/hash fields."""
    event = _safe_token(warning.get("event"), 80) or "live_intake_warning"
    raw_reason = warning.get("reason") or warning.get("cause") or event
    reason = _safe_token(raw_reason, 160) or event

    raw_symbol = str(warning.get("symbol") or "").strip().upper()
    raw_shares = warning.get("shares")
    if (not raw_symbol or raw_shares is None) and repository is not None and warning.get("paper_order_ref"):
        try:
            row = repository.get(str(warning["paper_order_ref"]))
        except Exception:
            row = None
        if isinstance(row, Mapping):
            if not raw_symbol and row.get("symbol"):
                raw_symbol = str(row["symbol"]).strip().upper()
            if raw_shares is None and row.get("live_shares") is not None:
                raw_shares = int(row["live_shares"] or row.get("paper_shares") or 0)

    symbol = raw_symbol if _SAFE_SYMBOL_RE.fullmatch(raw_symbol) else None
    shares: int | None = None
    if not isinstance(raw_shares, bool) and isinstance(raw_shares, int) and raw_shares >= 0:
        shares = raw_shares

    return {
        "event": event,
        "reason": reason,
        "symbol": symbol,
        "shares": shares,
    }


def _warning_dedupe_reason(raw: Mapping[str, Any], record: Mapping[str, Any]) -> str:
    """F4: Include order identifier (paper_order_ref / order_id), falling back to symbol, then reason only."""
    order_id = _safe_token(raw.get("paper_order_ref") or raw.get("order_id"), 120)
    base = f"{record['event']}:{record['reason']}"
    if order_id:
        return f"{base}:{order_id}"[:300]
    if record.get("symbol"):
        return f"{base}:{record['symbol']}"[:300]
    return base[:300]


REASON_ZH_LABELS: dict[str, str] = {
    "live_trial_conflicts_with_formal_mode": "試單開關與正式實盤模式衝突（買賣皆停）",
    "trial_authorization_not_started": "試單尚未到開始日（買停、賣照送）",
    "trial_authorization_expired": "試單授權已到期（買停、賣照送）",
    "live_trial_disabled": "試單開關未啟用（進入降級只賣）",
    "trial_authorization_changed_since_resume": "試單授權已更換但尚未重開（進入降級只賣）",
    "trial_release_sha_mismatch": "部署版本 SHA 與試單授權不符（進入降級只賣）",
    "trial_authorization_read_failed": "試單授權無法讀取（進入降級只賣）",
    "trial_authorization_missing": "試單授權遺失（進入降級只賣）",
    "exit_waits_for_open_buy_at_close": "收盤時賣單仍在等待在途買單成交（視為未送出，順延隔日）",
    "same_day_retry_not_sent_before_close": "當日補送／換 key 重送賣單於收盤前尚未送出",
    "partial_leg_remainder_same_day_retry": "多筆賣單部分未送出，已排入當日換 key 補送",
    "pass_time_budget_exceeded_unsent_remaining": "單輪 45 秒時間上限已到且尚有未送出委託",
    "partial_trim_next_day_retry_scheduled": "減碼昨天沒賣完，今天補賣一次",
    "partial_trim_retry_skipped_new_plan": "今天的新計畫已有這一檔，不補賣昨天的減碼",
    "partial_trim_retry_unfilled_stopping": "補賣也沒成交，到此為止，不再補",
    "partial_trim_retry_window_expired": "補賣當天沒送出，已過期，不再補",
    "partial_trim_retry_zero_sellable_shares": "沒有可以補賣的股數",
    "partial_trim_retry_gateway_blocked": "補賣被下單閘道擋下，不再補",
    "prior_day_fill_uncertain_broker_below_ledger": "券商持股比帳本少，昨天可能已成交，不補賣",
    "prior_day_fill_uncertain_broker_above_ledger": "券商持股比帳本多，昨天買單可能已成交（停買、賣照送）",
    "past_trading_day_fill_uncertain_holdings_changed": "昨日委託無終局且券商持股已變動，疑有漏收成交（不寫成交 0、停買、賣照送）",
    "past_trading_day_fill_uncertain_holdings_unavailable": "昨日委託無終局且無法讀取券商持股（不猜成交 0、停買、賣照送）",
    "past_trading_day_fill_uncertain_query_failed": "開盤前查詢券商歷史成交失敗（不猜成交 0、停買、賣照送）",
    "broker_fill_history_query_timeout": "開盤前查詢券商歷史成交逾時（不猜成交 0、維持停買）",
    "broker_fill_history_query_failed": "開盤前查詢券商歷史成交失敗（不猜成交 0、維持停買）",
    "broker_fill_history_empty_or_unmatched": "開盤前查無對應券商委託編號之成交紀錄（維持停買，請人工補登）",
    "missed_fill_auto_backfill_rejected": "開盤前自動補登成交驗證未通過（維持停買，請人工補登）",
    "missed_fill_auto_backfill_error": "自動補登執行失敗（維持停買、賣單照送，請人工確認）",
    "missed_fill_fill_seq_mismatch": "券商歷史成交序號與即時回報不一致（不寫帳、維持停買，請人工補登）",
    "broker_fill_conversion_unreadable": "券商成交欄位無法解析或缺失（不猜測、不寫帳、維持停買）",
    "auto_backfill_startup_hook_missing": "自動補登已啟用但閘道必要介面未接齊（停買、賣單照送）",
    "auto_backfill_live_config_unreadable": "無法讀取 trading:live_config 開關設定（不自動補登、停買、賣單照送）",
    "prior_day_leg_unreconciled": "昨天的委託還沒結清，不補賣",
    "prior_day_leg": "昨天的委託結果查不清楚，不補賣",
    "prior_trading_day_sells_unavailable": "讀不到昨天的賣單，這次不補賣",
    "another_sell_already_sent_today": "今天已有這一檔的賣單，不補賣",
    "trim_retry_check_failed": "檢查補賣時出錯，這一檔沒有補賣",
    "trim_retry_insert_failed": "補賣寫入失敗，沒有送出",
    "deferred_quote_unavailable": "目前沒有報價，賣單先等著",
    "ledger_untrustworthy": "帳本不可信，不補賣",
}


def reason_zh_label(reason: str | None) -> str | None:
    if not reason:
        return None
    key = str(reason).strip()
    if key in REASON_ZH_LABELS:
        return REASON_ZH_LABELS[key]
    for prefix, label in REASON_ZH_LABELS.items():
        if key.startswith(prefix):
            return label
    return None


def build_intake_warning_discord_payload(
    record: Mapping[str, Any],
    *,
    trading_date: str,
    at: datetime,
) -> dict[str, Any]:
    """Build a Discord embed payload with symbol, shares, and reason ONLY (zero account/amount)."""
    tw_stamp = at.astimezone(TW).strftime("%Y-%m-%d %H:%M:%S TW")
    safe_day = re.sub(r"[^0-9-]", "", str(trading_date or ""))[:10] or at.astimezone(TW).date().isoformat()
    zh = reason_zh_label(record.get("reason"))
    lines = [
        f"**原因：** `{record['reason']}`" + (f"（{zh}）" if zh else ""),
        f"**事件：** `{record['event']}`",
    ]
    if record.get("symbol"):
        lines.append(f"**標的：** `{record['symbol']}`")
    if record.get("shares") is not None:
        lines.append(f"**股數：** `{record['shares']}`")
    lines.extend([
        f"**交易日：** `{safe_day}`",
        f"**時間：** {tw_stamp}",
    ])
    return {
        "embeds": [
            {
                "title": "⚠️ Live Intake 告警",
                "description": "\n".join(lines),
                "color": 0xF0B232,
                "footer": {"text": "StockVision · Live Intake Warnings (W3)"},
            }
        ]
    }


def build_batched_intake_warnings_discord_payload(
    records: list[Mapping[str, Any]],
    *,
    trading_date: str,
    at: datetime,
) -> dict[str, Any]:
    """F4: Combined Discord alert when >5 alerts are pending in a single pass (symbol, shares, reason only)."""
    tw_stamp = at.astimezone(TW).strftime("%Y-%m-%d %H:%M:%S TW")
    safe_day = re.sub(r"[^0-9-]", "", str(trading_date or ""))[:10] or at.astimezone(TW).date().isoformat()
    lines = [
        f"**交易日：** `{safe_day}` | **共 {len(records)} 筆告警**",
        f"**時間：** {tw_stamp}",
        "",
    ]
    for idx, rec in enumerate(records, start=1):
        parts: list[str] = []
        if rec.get("symbol"):
            parts.append(f"標的 `{rec['symbol']}`")
        if rec.get("shares") is not None:
            parts.append(f"股數 `{rec['shares']}`")
        zh = reason_zh_label(rec.get("reason"))
        parts.append(f"原因 `{rec['reason']}`" + (f"（{zh}）" if zh else ""))
        lines.append(f"{idx}. " + " / ".join(parts))
    return {
        "embeds": [
            {
                "title": f"⚠️ Live Intake 批次告警（{len(records)} 筆）",
                "description": "\n".join(lines)[:4000],
                "color": 0xF0B232,
                "footer": {"text": "StockVision · Live Intake Warnings (W3 Batch)"},
            }
        ]
    }


def _default_discord_sender(payload: dict[str, Any], *, env: Mapping[str, str], trading_date: str) -> tuple[bool, str | None]:
    webhook_url = str(env.get("DISCORD_WEBHOOK_URL") or "").strip()
    if not webhook_url:
        logger.error("[LiveIntakeAlerts] date=%s reason=discord_webhook_unconfigured", trading_date)
        return False, "discord_webhook_unconfigured"
    if httpx is None:
        logger.error("[LiveIntakeAlerts] date=%s reason=discord_http_client_unavailable", trading_date)
        return False, "discord_http_client_unavailable"
    try:
        resp = httpx.post(webhook_url, json=payload, timeout=ALERT_HTTP_TIMEOUT_SECONDS)
        if 200 <= int(resp.status_code) < 300:
            return True, None
        reason = f"discord_http_{int(resp.status_code)}"
        logger.error("[LiveIntakeAlerts] date=%s reason=%s", trading_date, reason)
        return False, reason
    except Exception as exc:
        reason = f"discord_send_failed_{exc.__class__.__name__}"
        logger.error("[LiveIntakeAlerts] date=%s reason=%s", trading_date, reason)
        return False, reason


def _default_ops_log_writer(level: str, cron_name: str, message: str, meta: Mapping[str, Any]) -> bool:
    try:
        from services.d1_domain_client import D1DataDomain, DomainD1Client

        client = DomainD1Client(D1DataDomain.OPS, require_specific=True)
        client.execute(
            "INSERT INTO system_logs (level, cron_name, message, meta) VALUES (?, ?, ?, ?)",
            [level, cron_name, message[:500], json.dumps(dict(meta), ensure_ascii=False, sort_keys=True)[:1000]],
            3.0,
        )
        return True
    except Exception as exc:
        logger.warning("[LiveIntakeAlerts] ops system_logs write failed: %s", exc.__class__.__name__)
        return False


def _claim_daily_reason(repository: Any | None, today: str, dedupe_reason: str) -> str | None:
    """Return claim backend ('db' or 'memory') when newly claimed, or None if already deduped."""
    if repository is not None and hasattr(repository, "raise_alert"):
        try:
            return "db" if bool(repository.raise_alert(DISCORD_WARNING_ALERT_KEY, today, dedupe_reason[:300])) else None
        except Exception as exc:
            logger.warning("[LiveIntakeAlerts] alert_state dedupe unavailable: %s", exc.__class__.__name__)
    key = (today, dedupe_reason[:300])
    with _FALLBACK_LOCK:
        if key in _FALLBACK_SENT:
            return None
        _FALLBACK_SENT.add(key)
        return "memory"


def _release_daily_reason(repository: Any | None, today: str, dedupe_reason: str, backend: str) -> None:
    """F4: Rollback dedup registration after a failed Discord send so the next pass retries."""
    clipped = dedupe_reason[:300]
    with _FALLBACK_LOCK:
        _FALLBACK_SENT.discard((today, clipped))
    if backend == "db" and repository is not None:
        if hasattr(repository, "clear_alert_reason"):
            try:
                repository.clear_alert_reason(DISCORD_WARNING_ALERT_KEY, today, clipped)
                return
            except Exception as exc:
                logger.warning("[LiveIntakeAlerts] alert_state rollback failed: %s", exc.__class__.__name__)
        elif hasattr(repository, "clear_alert"):
            try:
                repository.clear_alert(DISCORD_WARNING_ALERT_KEY)
            except Exception as exc:
                logger.warning("[LiveIntakeAlerts] alert_state clear failed: %s", exc.__class__.__name__)


def _send_discord(
    payload: dict[str, Any],
    *,
    today: str,
    values: Mapping[str, str],
    discord_sender: Callable[[dict[str, Any]], Any] | None,
) -> bool:
    if discord_sender is not None:
        try:
            res = discord_sender(payload)
            if res is None or bool(res):
                return True
            logger.error("[LiveIntakeAlerts] date=%s reason=discord_sender_returned_false", today)
            return False
        except Exception as exc:
            logger.error("[LiveIntakeAlerts] date=%s reason=discord_sender_error_%s", today, exc.__class__.__name__)
            return False
    ok, _ = _default_discord_sender(payload, env=values, trading_date=today)
    return ok


def _encode_pending_alert(record: Mapping[str, Any], order_id: str | None) -> str:
    """Compact JSON <= 300 chars storing only sanitized fields (zero accounts/amounts/secrets)."""
    payload: dict[str, Any] = {
        "e": str(record.get("event") or "live_intake_warning")[:60],
        "r": str(record.get("reason") or "warning")[:120],
    }
    if record.get("symbol"):
        payload["s"] = str(record["symbol"])[:12]
    if record.get("shares") is not None:
        payload["n"] = int(record["shares"])
    if order_id:
        payload["o"] = str(order_id)[:60]
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    if len(encoded) > 300:
        payload["r"] = payload["r"][:max(16, 120 - (len(encoded) - 300))]
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return encoded[:300]


def _decode_pending_alert(raw_text: str) -> dict[str, Any] | None:
    try:
        obj = json.loads(raw_text)
    except (TypeError, ValueError):
        return None
    if not isinstance(obj, Mapping):
        return None
    warning: dict[str, Any] = {
        "event": obj.get("e") or "live_intake_warning",
        "reason": obj.get("r") or obj.get("e") or "warning",
        "ops_log": True,
        "_is_retry": True,
        "_pending_encoded": raw_text,
    }
    if obj.get("s"):
        warning["symbol"] = obj["s"]
    if obj.get("n") is not None:
        warning["shares"] = obj["n"]
    if obj.get("o"):
        warning["paper_order_ref"] = obj["o"]
    return warning


def _load_pending_alerts(repository: Any | None, today: str) -> list[dict[str, Any]]:
    loaded: list[dict[str, Any]] = []
    seen_encoded: set[str] = set()
    if repository is not None and hasattr(repository, "list_alerts"):
        try:
            for encoded in repository.list_alerts(DISCORD_PENDING_ALERT_KEY, today):
                if encoded in seen_encoded:
                    continue
                decoded = _decode_pending_alert(encoded)
                if decoded is not None:
                    seen_encoded.add(encoded)
                    loaded.append(decoded)
        except Exception as exc:
            logger.warning("[LiveIntakeAlerts] list pending alerts failed: %s", exc.__class__.__name__)
    with _FALLBACK_LOCK:
        for (day, _dedupe), entry in list(_FALLBACK_PENDING.items()):
            if day != today:
                continue
            enc = str(entry.get("_pending_encoded") or "")
            if enc and enc in seen_encoded:
                continue
            if enc:
                seen_encoded.add(enc)
            loaded.append(dict(entry))
    return loaded


def _save_pending_alert(
    repository: Any | None,
    today: str,
    dedupe_reason: str,
    record: Mapping[str, Any],
    order_id: str | None,
) -> str:
    encoded = _encode_pending_alert(record, order_id)
    saved_in_db = False
    if repository is not None and hasattr(repository, "raise_alert") and hasattr(repository, "list_alerts"):
        try:
            repository.raise_alert(DISCORD_PENDING_ALERT_KEY, today, encoded)
            saved_in_db = True
        except Exception as exc:
            logger.warning("[LiveIntakeAlerts] persist pending alert failed: %s", exc.__class__.__name__)
    if not saved_in_db:
        entry = _decode_pending_alert(encoded) or {
            "event": record.get("event"),
            "reason": record.get("reason"),
            "symbol": record.get("symbol"),
            "shares": record.get("shares"),
            "paper_order_ref": order_id,
            "ops_log": True,
            "_is_retry": True,
            "_pending_encoded": encoded,
        }
        with _FALLBACK_LOCK:
            _FALLBACK_PENDING[(today, dedupe_reason[:300])] = entry
    return encoded


def _clear_pending_alert(
    repository: Any | None,
    today: str,
    dedupe_reason: str,
    pending_encoded: str | None,
) -> None:
    with _FALLBACK_LOCK:
        _FALLBACK_PENDING.pop((today, dedupe_reason[:300]), None)
    if pending_encoded and repository is not None and hasattr(repository, "clear_alert_reason"):
        try:
            repository.clear_alert_reason(DISCORD_PENDING_ALERT_KEY, today, pending_encoded)
        except Exception as exc:
            logger.warning("[LiveIntakeAlerts] clear pending alert failed: %s", exc.__class__.__name__)


def dispatch_intake_warnings(
    warnings: Iterable[Mapping[str, Any]],
    *,
    today: str,
    now: datetime | None = None,
    repository: Any | None = None,
    env: Mapping[str, str] | None = None,
    discord_sender: Callable[[dict[str, Any]], Any] | None = None,
    ops_log_writer: Callable[[str, str, str, Mapping[str, Any]], Any] | None = None,
) -> dict[str, int]:
    """Forward summary["warnings"] (plus any previously failed pending alerts) to Discord and ops log.

    R2 invariant:
    - Pending failed alerts from earlier passes are loaded and merged (deduped by dedupe_reason).
    - Marked delivered ONLY upon actual Discord send success.
    - On Discord send failure, BOTH downstream dedup AND upstream _emit_once are rolled back,
      and the sanitized record is persisted in live_intake_alert_state_v1 (plus fallback cache)
      so the next pass retries even for one-shot order transitions (e.g. gateway-blocked sells).
    """
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    values = env if env is not None else os.environ
    sent_discord = 0
    written_ops = 0
    skipped_dedupe = 0

    incoming = [w for w in (warnings or ()) if isinstance(w, Mapping)]
    prior_pending = _load_pending_alerts(repository, today)
    if not incoming and not prior_pending:
        return {"discord_sent": 0, "ops_logged": 0, "deduped": 0}

    # Merge incoming + prior pending, deduplicating within this pass by dedupe_reason while
    # preserving any _pending_encoded token (for cleanup on success) and upstream _alert_key.
    merged: list[tuple[Mapping[str, Any], dict[str, Any], str, str | None, str | None, bool]] = []
    by_dedupe: dict[str, int] = {}
    for raw in (*incoming, *prior_pending):
        if raw.get("ops_log") is False:
            skipped_dedupe += 1
            continue
        record = sanitize_warning_record(raw, repository=repository)
        dedupe_reason = _warning_dedupe_reason(raw, record)
        order_id = _safe_token(raw.get("paper_order_ref") or raw.get("order_id"), 120)
        pending_enc = str(raw.get("_pending_encoded") or "") or None
        is_retry = bool(raw.get("_is_retry"))
        if dedupe_reason in by_dedupe:
            idx = by_dedupe[dedupe_reason]
            old_raw, old_rec, old_dr, old_oid, old_enc, old_retry = merged[idx]
            if not is_retry:
                skipped_dedupe += 1
            merged[idx] = (
                old_raw,
                old_rec,
                old_dr,
                old_oid or order_id,
                old_enc or pending_enc,
                old_retry and is_retry,
            )
            continue
        by_dedupe[dedupe_reason] = len(merged)
        merged.append((raw, record, dedupe_reason, order_id, pending_enc, is_retry))

    pending: list[tuple[Mapping[str, Any], dict[str, Any], str, str, str | None, str | None]] = []
    for raw, record, dedupe_reason, order_id, pending_enc, is_retry in merged:
        backend = _claim_daily_reason(repository, today, dedupe_reason)
        if backend is None:
            _clear_pending_alert(repository, today, dedupe_reason, pending_enc)
            skipped_dedupe += 1
            continue

        if not is_retry:
            msg_parts = [f"event={record['event']}", f"reason={record['reason']}"]
            if record["symbol"]:
                msg_parts.append(f"symbol={record['symbol']}")
            if record["shares"] is not None:
                msg_parts.append(f"shares={record['shares']}")
            ops_message = "live_intake_warning " + " ".join(msg_parts)
            ops_meta = {k: v for k, v in record.items() if v is not None}
            ops_meta["day"] = today

            try:
                if ops_log_writer is not None:
                    res = ops_log_writer("warn", "live-intake", ops_message, ops_meta)
                    if res is None or bool(res):
                        written_ops += 1
                else:
                    if _default_ops_log_writer("warn", "live-intake", ops_message, ops_meta):
                        written_ops += 1
            except Exception as exc:
                logger.warning("[LiveIntakeAlerts] ops writer error: %s", exc.__class__.__name__)

        pending.append((raw, record, dedupe_reason, backend, order_id, pending_enc))

    def _on_send_success(dedupe_reason: str, pending_enc: str | None) -> None:
        _clear_pending_alert(repository, today, dedupe_reason, pending_enc)

    def _on_send_failure(
        raw: Mapping[str, Any],
        record: Mapping[str, Any],
        dedupe_reason: str,
        backend: str,
        order_id: str | None,
    ) -> None:
        _ = raw
        _release_daily_reason(repository, today, dedupe_reason, backend)
        _save_pending_alert(repository, today, dedupe_reason, record, order_id)

    if len(pending) > BATCH_ALERT_THRESHOLD:
        payload = build_batched_intake_warnings_discord_payload(
            [rec for _, rec, _, _, _, _ in pending],
            trading_date=today,
            at=current,
        )
        if _send_discord(payload, today=today, values=values, discord_sender=discord_sender):
            sent_discord += 1
            for _, _, dedupe_reason, _, _, pending_enc in pending:
                _on_send_success(dedupe_reason, pending_enc)
        else:
            for raw, record, dedupe_reason, backend, order_id, _ in pending:
                _on_send_failure(raw, record, dedupe_reason, backend, order_id)
    else:
        for raw, record, dedupe_reason, backend, order_id, pending_enc in pending:
            payload = build_intake_warning_discord_payload(record, trading_date=today, at=current)
            if _send_discord(payload, today=today, values=values, discord_sender=discord_sender):
                sent_discord += 1
                _on_send_success(dedupe_reason, pending_enc)
            else:
                _on_send_failure(raw, record, dedupe_reason, backend, order_id)

    return {
        "discord_sent": sent_discord,
        "ops_logged": written_ops,
        "deduped": skipped_dedupe,
    }
