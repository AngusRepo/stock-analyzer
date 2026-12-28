"""R17: durable Live submission control (Wei D-7 / D-8).

Append-only, hash-chained rows in execution D1 ``live_submission_control_v1``:
- pause: one click, no approval. Stops every new Live order, buy and sell.
  Submitted broker orders keep reconciling; positions are left to Wei.
- resume: a separate command. It must carry Wei's approval scope, the approval
  expiry and the R4-gate receipt sha, each equal to the value deployed with
  Wei's go (env/Secret), and the approval must not have expired.
Live is open only while the newest row is a still-valid resume. An empty,
broken or unreadable chain, or any env/approval drift, reads as paused.

CR r1 F2:
- Order submission checks use 1 attempt and a strict 1.5s wall-clock cap (no
  D1 overload retry storm), failing closed immediately on timeout or 429.
- Admin UI reads, pause, and resume retain normal D1 retries.

Wei 12/25 AQ (Card #160):
- When an unreadable control record blocks orders, immediately emit a Discord
  alert reporting blocked buy/sell counts (zero account numbers, zero amounts),
  deduplicated once per 10 minutes per trading day per reason.
"""

from __future__ import annotations

import contextvars
import hashlib
import hmac
import inspect
import json
import logging
import os
import re
import threading
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

try:
    import httpx
except ModuleNotFoundError:  # allow pure domain tests without HTTP deps
    httpx = None


logger = logging.getLogger(__name__)

from services.live_trial import (
    DEGRADED_SELL_ONLY_REASONS,
    TrialAuthorizationError,
    check_trial_approved_at,
    check_trial_window,
    inspect_trial_authorization_status,
    is_sha256_hex,
    is_trial_enabled,
    is_trial_scope,
    load_trial_authorization,
    parse_aware_timestamp,
    trial_approval_scope,
    trial_authorization_confirmation_code,
    try_trial_authorization_sha256,
)
from services.pg_native_routing import (
    DomainRoutingConfigError,
    DualSql,
    FlowRoutingContext,
    PgExecutionError,
    PgTransportUnavailableError,
    active_routing_engine,
    current_flow_routing,
    routed_pg_transaction,
)


# Card #980: Serialize live_submission_control_v1 writes (exclusive lock) vs fast-fail order-path
# reads (shared lock, capped at SUBMIT_READ_TIMEOUT_SECONDS = 1.5s) and resume request_id claims.
LIVE_SUBMISSION_CONTROL_PG_LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '5s'"
LIVE_SUBMISSION_CONTROL_PG_LOCK_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('execution:live_submission_control:v1', 0))"
)
LIVE_SUBMISSION_CONTROL_PG_SHARED_LOCK_SQL = (
    "SELECT pg_advisory_xact_lock_shared(hashtextextended('execution:live_submission_control:v1', 0))"
)
LIVE_INTAKE_ALERT_STATE_PG_LOCK_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('execution:live_intake_alert_state:v1', 0))"
)

_CTRL_SQL_READ_CHAIN = DualSql(
    statement_id="exec.live_submission_control.read_chain",
    d1_sql=(
        "SELECT sequence,action,request_id,actor,reason,approval_scope,approval_expires_at,"
        "gate_receipt_sha256,created_at,previous_sha256,row_sha256 "
        "FROM live_submission_control_v1 ORDER BY sequence"
    ),
    pg_sql=(
        "SELECT sequence, action, request_id, actor, reason, approval_scope, approval_expires_at, "
        "gate_receipt_sha256, created_at, previous_sha256, row_sha256 "
        "FROM execution.live_submission_control_v1 ORDER BY sequence"
    ),
)

_CTRL_SQL_APPEND = DualSql(
    statement_id="exec.live_submission_control.append",
    d1_sql=(
        "INSERT INTO live_submission_control_v1 (sequence,action,request_id,actor,reason,approval_scope,"
        "approval_expires_at,gate_receipt_sha256,created_at,previous_sha256,row_sha256) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?)"
    ),
    pg_sql=(
        "INSERT INTO execution.live_submission_control_v1 "
        "(sequence, action, request_id, actor, reason, approval_scope, "
        "approval_expires_at, gate_receipt_sha256, created_at, previous_sha256, row_sha256) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)"
    ),
)

_CTRL_SQL_REQUEST_ID_EXISTS = DualSql(
    statement_id="exec.live_submission_control.request_id_exists",
    d1_sql="SELECT 1 AS hit FROM live_submission_control_v1 WHERE request_id = ? LIMIT 1",
    pg_sql="SELECT 1 AS hit FROM execution.live_submission_control_v1 WHERE request_id = $1 LIMIT 1",
)

_CTRL_SQL_CLAIM_REQUEST_ID = DualSql(
    statement_id="exec.live_intake_alert_state.claim_resume_request_id",
    d1_sql=(
        "INSERT INTO live_intake_alert_state_v1 "
        "(alert, alert_day, reason, token, writer, updated_at) "
        "VALUES (?, ?, ?, ?, 'live_intake', ?) "
        "ON CONFLICT(alert, alert_day, reason) DO NOTHING"
    ),
    pg_sql=(
        "INSERT INTO execution.live_intake_alert_state_v1 "
        "(alert, alert_day, reason, token, writer, updated_at) "
        "VALUES ($1, $2, $3, $4, 'live_intake', $5) "
        "ON CONFLICT (alert, alert_day, reason) DO NOTHING"
    ),
)

_CTRL_SQL_READ_CLAIM_TOKEN = DualSql(
    statement_id="exec.live_intake_alert_state.read_resume_claim_token",
    d1_sql=(
        "SELECT token FROM live_intake_alert_state_v1 "
        "WHERE alert = ? AND alert_day = ? AND reason = ? LIMIT 1"
    ),
    pg_sql=(
        "SELECT token FROM execution.live_intake_alert_state_v1 "
        "WHERE alert = $1 AND alert_day = $2 AND reason = $3 LIMIT 1"
    ),
)

EXECUTION_SUBMISSION_CONTROL_DUAL_SQLS: tuple[DualSql, ...] = (
    _CTRL_SQL_READ_CHAIN,
    _CTRL_SQL_APPEND,
    _CTRL_SQL_REQUEST_ID_EXISTS,
    _CTRL_SQL_CLAIM_REQUEST_ID,
    _CTRL_SQL_READ_CLAIM_TOKEN,
)


GENESIS_SHA256 = "0" * 64
POLICY = "stop_new_live_orders_preserve_broker_lifecycle_v1"
COLUMNS = (
    "sequence", "action", "request_id", "actor", "reason", "approval_scope",
    "approval_expires_at", "gate_receipt_sha256", "created_at", "previous_sha256",
)
# Public receipt fields: the chain position, never the approval values.
RECEIPT_FIELDS = ("sequence", "action", "request_id", "actor", "created_at", "previous_sha256")
PAUSED = "live_submission_paused"
OPEN = "live_submission_open"
_SHA256 = re.compile(r"[0-9a-f]{64}")

DEFAULT_READ_TIMEOUT_SECONDS = 5.0
UI_STATUS_READ_TIMEOUT_SECONDS = 3.0  # Bounded read for 20s UI polling (below Worker 5s abort; ZERO broker calls)
UI_STATUS_MAX_ATTEMPTS = 1  # Avoid D1 429 Retry-After sleeps piling up across 20s polls
BROKER_CHECK_TIMEOUT_SECONDS = 8.0  # F2: on-demand read-only broker check (strictly below Worker 10s/15s timeouts)
SUBMIT_READ_TIMEOUT_SECONDS = 1.5  # F2: 1 attempt, 1-2s total cap on order submission path
ALERT_DEDUPE_WINDOW_SECONDS = 600.0  # Wei 12/25 AQ: once per 10 minutes per trading day per reason per side
ALERT_HTTP_TIMEOUT_SECONDS = 2.0  # Hard total wall-clock timeout cap (not per-phase)
ALERT_CLOSE_FLUSH_TIMEOUT_SECONDS = 1.5  # Bounded gateway close() flush wait (1-2s max)
ALERT_DISPATCH_QUEUE_MAXSIZE = 2048
UNREADABLE_CONTROL_PREFIX = "live_submission_control_"
RESUME_REQUEST_ID_ALERT_KEY = "live_resume_request_id"
RESUME_REQUEST_ID_SENTINEL_DAY = "1970-01-01"
ALIGNMENT_TOOL_PATH = "tools/live/live_position_align.py"
TW = ZoneInfo("Asia/Taipei")


class SubmissionControlConflict(ValueError):
    """The command is not valid for the current control state or approval."""

    def __init__(self, message: str, *, details: Mapping[str, Any] | None = None) -> None:
        super().__init__(message)
        self.details: dict[str, Any] | None = dict(details) if details else None


def _fetch_cloud_run_id_token(audience: str, *, timeout: float = 2.0) -> str:
    """Fetch GCP Cloud Run IAM identity token without importing controller-only relay modules."""
    if httpx is None:
        raise RuntimeError("broker_http_client_unavailable")
    meta_url = (
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity"
        f"?audience={audience}&format=full"
    )
    resp = httpx.get(meta_url, headers={"Metadata-Flavor": "Google"}, timeout=timeout)
    if int(getattr(resp, "status_code", 0) or 0) != 200 or not str(resp.text or "").strip():
        raise RuntimeError(f"gateway_identity_token_http_{getattr(resp, 'status_code', 0)}")
    return str(resp.text).strip()


def _default_read_broker_state(
    env: Mapping[str, str],
    *,
    timeout: float = BROKER_CHECK_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Read-only, ZERO-DB-WRITE broker holdings/open-orders fetch from the private execution gateway.

    CR r3 F1 & F2:
    - Sends ``persist=False`` so checking broker readiness NEVER writes to ``live_account_observations_v1``.
    - Requires ``open_orders`` key to be a list (NEVER defaults missing/None ``open_orders`` to ``[]``).
    - Fails closed (raises) if gateway config is incomplete, HTTP != 200, checksum mismatches, or
      ``open_orders`` is absent.
    """
    if httpx is None:
        raise RuntimeError("broker_http_client_unavailable")
    from urllib.parse import urlparse
    from services.live_position_alignment import normalize_broker_holdings

    raw_url = str(env.get("EXECUTION_GATEWAY_URL") or "").strip().rstrip("/")
    parsed = urlparse(raw_url)
    url = raw_url if parsed.scheme == "https" and bool(parsed.netloc) and not parsed.username and not parsed.password else ""
    token = str(env.get("EXECUTION_GATEWAY_SERVICE_TOKEN") or "").strip()
    audience = str(env.get("EXECUTION_GATEWAY_IAM_AUDIENCE") or url).strip()
    if not url or not token:
        raise RuntimeError("execution_gateway_config_incomplete")
    id_token = _fetch_cloud_run_id_token(audience, timeout=min(timeout, 2.0))
    headers = {
        "X-Serverless-Authorization": f"Bearer {id_token}",
        "Authorization": f"Bearer {token}",
    }
    request_id = f"trial-readiness-{uuid.uuid4().hex}"
    response = httpx.post(
        f"{url}/v1/account/observations",
        headers=headers,
        json={"request_id": request_id, "persist": False},
        timeout=timeout,
    )
    if int(getattr(response, "status_code", 0) or 0) != 200:
        raise RuntimeError(f"execution_gateway_http_{getattr(response, 'status_code', 0)}")
    obs = response.json()
    if not isinstance(obs, Mapping):
        raise RuntimeError("live_account_observation_invalid")
    payload = {k: v for k, v in obs.items() if k != "sha256"}
    expected_sha = hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    ).hexdigest()
    if obs.get("request_id") != request_id or obs.get("sha256") != expected_sha:
        raise RuntimeError("live_account_observation_unverified")
    if "open_orders" not in obs or not isinstance(obs.get("open_orders"), list):
        raise RuntimeError("broker_open_orders_missing")
    holdings = normalize_broker_holdings(obs)
    return {"holdings": holdings, "open_orders": list(obs["open_orders"])}


def _default_read_gateway_trial_status(
    env: Mapping[str, str],
    *,
    timeout: float = 5.0,
) -> dict[str, Any]:
    """CR r3 F4: Read-only probe of gateway /v1/control/submission-state from controller (zero secrets/auth values)."""
    if httpx is None:
        raise RuntimeError("broker_http_client_unavailable")
    from urllib.parse import urlparse

    raw_url = str(env.get("EXECUTION_GATEWAY_URL") or "").strip().rstrip("/")
    parsed = urlparse(raw_url)
    url = raw_url if parsed.scheme == "https" and bool(parsed.netloc) and not parsed.username and not parsed.password else ""
    token = str(env.get("EXECUTION_GATEWAY_SERVICE_TOKEN") or "").strip()
    audience = str(env.get("EXECUTION_GATEWAY_IAM_AUDIENCE") or url).strip()
    if not url or not token:
        raise RuntimeError("execution_gateway_config_incomplete")
    id_token = _fetch_cloud_run_id_token(audience, timeout=min(timeout, 2.0))
    headers = {
        "X-Serverless-Authorization": f"Bearer {id_token}",
        "Authorization": f"Bearer {token}",
    }
    response = httpx.get(
        f"{url}/v1/control/submission-state",
        headers=headers,
        timeout=timeout,
    )
    if int(getattr(response, "status_code", 0) or 0) != 200:
        raise RuntimeError(f"execution_gateway_http_{getattr(response, 'status_code', 0)}")
    payload = response.json()
    if not isinstance(payload, Mapping):
        raise RuntimeError("execution_gateway_status_invalid")
    ta = payload.get("trial_authorization")
    if isinstance(ta, Mapping):
        safe_ta = {
            "trial_enabled": bool(ta.get("trial_enabled")),
            "valid": bool(ta.get("valid")),
            "reason": ta.get("reason"),
            "release_sha_match": bool(ta.get("release_sha_match")),
            "confirmation_code": ta.get("confirmation_code"),
        }
    else:
        safe_ta = {
            "trial_enabled": payload.get("live_trial_enabled") is True,
            "valid": False,
            "reason": "gateway_trial_status_missing",
            "release_sha_match": False,
            "confirmation_code": None,
        }
    return {
        **safe_ta,
        "finlab_live_submit_enabled": payload.get("finlab_live_submit_enabled") is True,
        "live_trial_enabled": payload.get("live_trial_enabled") is True,
    }


def row_sha256(row: Mapping[str, Any]) -> str:
    body = {key: row.get(key) for key in COLUMNS}
    return hashlib.sha256(
        json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def unreadable_control_reason(closed_reason: str | None) -> str | None:
    """Return the normalized unreadable-control reason code, or None for normal pause/approval states."""
    if not closed_reason:
        return None
    text = str(closed_reason).strip()
    if text.startswith(f"{PAUSED}:"):
        text = text.split(":", 1)[1]
    return text if text.startswith(UNREADABLE_CONTROL_PREFIX) else None


def _counts_for_block(*, buy_count: int = 0, sell_count: int = 0, side: str | None = None) -> tuple[int, int]:
    buys = max(0, int(buy_count))
    sells = max(0, int(sell_count))
    if buys == 0 and sells == 0 and side:
        lowered = str(side).strip().lower()
        if lowered == "buy":
            buys = 1
        elif lowered == "sell":
            sells = 1
    return buys, sells


def build_unreadable_control_alert_payload(
    *,
    reason: str,
    buy_count: int,
    sell_count: int,
    trading_date: str,
    at: datetime,
) -> dict[str, Any]:
    """Build a Discord embed payload with buy/sell counts only (never account numbers or amounts)."""
    tw_stamp = at.astimezone(TW).strftime("%Y-%m-%d %H:%M:%S TW")
    buys = max(0, int(buy_count))
    sells = max(0, int(sell_count))
    safe_reason = re.sub(r"[^A-Za-z0-9_.:-]", "_", str(reason or "live_submission_control_unavailable"))[:120]
    safe_day = re.sub(r"[^0-9-]", "", str(trading_date or ""))[:10] or at.astimezone(TW).date().isoformat()
    description = "\n".join([
        f"**原因：** `{safe_reason}`",
        f"**交易日：** `{safe_day}`",
        f"**擋下委託：** 買單 `{buys}` 筆、賣單 `{sells}` 筆",
        f"**時間：** {tw_stamp}",
        "控制紀錄無法讀取，依 Fail-Closed 規則買賣皆停（同交易日同原因 10 分鐘內不重複告警）。",
    ])
    return {
        "embeds": [
            {
                "title": "⚠️ Live 委託控制紀錄讀取失敗 — 已停止買賣送單",
                "description": description,
                "color": 0xED4245,
                "footer": {"text": "StockVision · Live Submission Control (R17)"},
            }
        ]
    }


def build_trial_degraded_sell_alert_payload(
    *,
    reason: str,
    side: str | None,
    trading_date: str,
    at: datetime,
) -> dict[str, Any]:
    """Build a Discord embed payload for Wei 12/25 AQ trial degraded sell-only mode (no account/amounts)."""
    tw_stamp = at.astimezone(TW).strftime("%Y-%m-%d %H:%M:%S TW")
    safe_reason = re.sub(r"[^A-Za-z0-9_.:-]", "_", str(reason or "trial_authorization_read_failed"))[:120]
    safe_day = re.sub(r"[^0-9-]", "", str(trading_date or ""))[:10] or at.astimezone(TW).date().isoformat()
    safe_side = str(side or "unknown").strip().lower()
    description = "\n".join([
        f"**原因：** `{safe_reason}`",
        f"**交易日：** `{safe_day}`",
        f"**觸發委託方向：** `{safe_side}`",
        f"**時間：** {tw_stamp}",
        "試單授權異常、已更換尚未重開、換版 SHA 不符或試單開關未設（控制紀錄可讀且未停止）：已停止新買單（0 筆買單），既有試單持股賣單／停損照常送出（同交易日同原因每日一次）。",
    ])
    return {
        "embeds": [
            {
                "title": "⚠️ 實盤試單進入降級只賣模式 — 買單已停、賣單／停損照送",
                "description": description,
                "color": 0xF0B232,
                "footer": {"text": "StockVision · Live Trial Switch (832-TR)"},
            }
        ]
    }


def build_trial_opened_alert_payload(
    *,
    actor: str,
    at: datetime,
) -> dict[str, Any]:
    """Build a Discord embed payload when trial submission is opened (timestamp + actor only; zero secrets/amounts/hashes)."""
    tw_stamp = at.astimezone(TW).strftime("%Y-%m-%d %H:%M:%S TW")
    safe_actor = re.sub(r"[^A-Za-z0-9_.:@-]", "_", str(actor or "unknown").strip())[:80] or "unknown"
    description = "\n".join([
        f"**操作人：** `{safe_actor}`",
        f"**時間：** {tw_stamp}",
        "實盤試單已開啟。若非本人操作，請立即按下「一鍵退回紙上」停止送單。",
    ])
    return {
        "embeds": [
            {
                "title": "🔔 實盤試單已開啟",
                "description": description,
                "color": 0x5865F2,
                "footer": {"text": "StockVision · Live Trial Switch (832-TR)"},
            }
        ]
    }


PAUSE_WRITE_FAILED_REASON = "pause_write_failed"
PAUSE_REMINDER_MAX_ATTEMPTS = 3
PAUSE_REMINDER_RETRY_SECONDS = 60.0


def build_pause_unconfirmed_alert_payload(
    *,
    reason: str,
    at: datetime,
) -> dict[str, Any]:
    """SA #1 (12/28): Discord alert when one-click stop could not be persisted (e.g. KV outage)."""
    tw_stamp = at.astimezone(TW).strftime("%Y-%m-%d %H:%M:%S TW")
    safe_reason = re.sub(r"[^A-Za-z0-9_.:-]", "_", str(reason or "pause_routing_unavailable"))[:120]
    if safe_reason == PAUSE_WRITE_FAILED_REASON:
        # KV 讀得到時下單檢查照常放行，不可以說「系統自動 0 單」。
        title = "🚨 實盤一鍵停止沒有停成 — 系統可能還在送單，請立刻再按一次停止"
        advice = "停止紀錄寫不進資料庫，但設定讀得到，**系統可能還在送單，請立刻再按一次停止**。"
    else:
        title = "⚠️ 實盤一鍵停止沒有停成 — KV 恢復後請再按一次停止"
        advice = "KV 設定讀不到期間系統自動 0 單（不送任何買賣委託），但 **KV 一恢復就會繼續送單，務必再按一次停止**。"
    description = "\n".join([
        f"**原因：** `{safe_reason}`",
        f"**時間：** {tw_stamp}",
        "剛剛按下的一鍵停止**沒有停成**（尚未寫入正式停止紀錄）。",
        advice,
    ])
    return {
        "embeds": [
            {
                "title": title,
                "description": description,
                "color": 0xED4245,
                "footer": {"text": "StockVision · Live Submission Control (R17 / SA #1)"},
            }
        ]
    }


def build_pause_retry_reminder_alert_payload(
    *,
    failed_at: datetime,
    reason: str,
    at: datetime,
) -> dict[str, Any]:
    """SA #1 (12/28): Discord reminder after KV recovers when a prior stop failed and state is not durably paused."""
    failed_tw = failed_at.astimezone(TW).strftime("%Y-%m-%d %H:%M:%S TW")
    recovered_tw = at.astimezone(TW).strftime("%Y-%m-%d %H:%M:%S TW")
    safe_reason = re.sub(r"[^A-Za-z0-9_.:-]", "_", str(reason or "pause_routing_unavailable"))[:120]
    lead = "先前停止寫入失敗" if safe_reason == PAUSE_WRITE_FAILED_REASON else "KV 已恢復"
    description = "\n".join([
        f"**先前失敗時間：** {failed_tw}",
        f"**先前失敗原因：** `{safe_reason}`",
        f"**檢查時間：** {recovered_tw}",
        "KV 設定可讀，但資料庫沒有停止紀錄，**系統可能正在送單，請立即至頁面再按一次停止**。",
    ])
    return {
        "embeds": [
            {
                "title": f"🔔 {lead} — 請立即再按一次停止（先前停止沒有停成）",
                "description": description,
                "color": 0xF0B232,
                "footer": {"text": "StockVision · Live Submission Control (R17 / SA #1)"},
            }
        ]
    }


def _send_discord_webhook(
    payload: dict[str, Any],
    *,
    env: Mapping[str, str] | None = None,
    total_timeout_seconds: float = ALERT_HTTP_TIMEOUT_SECONDS,
    reason: str | None = None,
    trading_date: str | None = None,
    buy_count: int = 0,
    sell_count: int = 0,
) -> bool:
    values = env if env is not None else os.environ
    webhook_url = str(values.get("DISCORD_WEBHOOK_URL") or "").strip()
    safe_reason = str(reason or "unknown")
    safe_day = str(trading_date or "unknown")
    buys = max(0, int(buy_count))
    sells = max(0, int(sell_count))
    if not webhook_url:
        logger.error(
            "[LiveSubmissionControl] Discord alert not sent: DISCORD_WEBHOOK_URL is not configured "
            "(reason=%s, trading_date=%s, buys=%d, sells=%d)",
            safe_reason,
            safe_day,
            buys,
            sells,
        )
        return False
    if httpx is None:
        logger.error(
            "[LiveSubmissionControl] Discord alert not sent: httpx is unavailable "
            "(reason=%s, trading_date=%s, buys=%d, sells=%d)",
            safe_reason,
            safe_day,
            buys,
            sells,
        )
        return False

    cap = max(0.05, float(total_timeout_seconds))
    deadline = time.monotonic() + cap
    done = threading.Event()
    cancelled = threading.Event()
    outcome: dict[str, Any] = {"ok": False, "status_code": None, "error": None}

    def _run() -> None:
        try:
            if hasattr(httpx, "Client"):
                timeout = httpx.Timeout(connect=cap, read=cap, write=cap, pool=cap)
                with httpx.Client(timeout=timeout) as client:
                    with client.stream("POST", webhook_url, json=payload) as resp:
                        if cancelled.is_set() or time.monotonic() >= deadline:
                            outcome["error"] = "TimeoutError"
                            return
                        status_code = int(resp.status_code)
                        outcome["status_code"] = status_code
                        for _chunk in resp.iter_bytes():
                            if cancelled.is_set() or time.monotonic() >= deadline:
                                outcome["error"] = "TimeoutError"
                                return
                        outcome["ok"] = 200 <= status_code < 300
            else:
                resp = httpx.post(webhook_url, json=payload, timeout=cap)
                if cancelled.is_set() or time.monotonic() >= deadline:
                    outcome["error"] = "TimeoutError"
                    return
                status_code = int(resp.status_code)
                outcome["status_code"] = status_code
                outcome["ok"] = 200 <= status_code < 300
        except Exception as exc:
            outcome["error"] = exc.__class__.__name__
        finally:
            done.set()

    worker = threading.Thread(
        target=contextvars.copy_context().run,
        args=(_run,),
        name="discord-alert-http",
        daemon=True,
    )
    worker.start()
    remaining = max(0.0, deadline - time.monotonic())
    if not done.wait(timeout=remaining):
        cancelled.set()
        logger.error(
            "[LiveSubmissionControl] Discord alert timed out after %.2fs "
            "(reason=%s, trading_date=%s, buys=%d, sells=%d)",
            cap,
            safe_reason,
            safe_day,
            buys,
            sells,
        )
        return False
    if outcome["ok"]:
        return True
    if outcome["error"] is not None:
        logger.error(
            "[LiveSubmissionControl] Discord alert send failed: %s "
            "(reason=%s, trading_date=%s, buys=%d, sells=%d)",
            outcome["error"],
            safe_reason,
            safe_day,
            buys,
            sells,
        )
        return False
    logger.error(
        "[LiveSubmissionControl] Discord webhook returned HTTP %s "
        "(reason=%s, trading_date=%s, buys=%d, sells=%d)",
        outcome["status_code"],
        safe_reason,
        safe_day,
        buys,
        sells,
    )
    return False


class AsyncSubmissionControlAlertDispatcher:
    """Dedicated background thread dispatcher for non-blocking gateway Discord alerts.

    CR r3 F1:
    - Gateway order submission paths (`submit_leg` / `run_finlab_live_submit`) only
      enqueue alerts without waiting on Discord HTTP while holding locks.
    - Single FIFO worker preserves dedup ordering, count accumulation, and failure
      restoration semantics inside `SubmissionControlAlerter`.
    - `close(timeout=...)` drains remaining queued alerts with a bounded 1-2s cap.
    """

    def __init__(
        self,
        *,
        max_queue: int = ALERT_DISPATCH_QUEUE_MAXSIZE,
        flush_timeout_seconds: float = ALERT_CLOSE_FLUSH_TIMEOUT_SECONDS,
    ) -> None:
        self._max_queue = max(16, int(max_queue))
        self._flush_timeout_seconds = max(0.1, min(float(flush_timeout_seconds), 2.0))
        self._cond = threading.Condition()
        self._pending: deque[Callable[[], Any]] = deque()
        self._thread: threading.Thread | None = None
        self._closed = False
        self._close_deadline: float | None = None
        self._dropped = 0

    def _ensure_worker_locked(self) -> None:
        if self._thread is None or not self._thread.is_alive():
            self._thread = threading.Thread(
                target=contextvars.copy_context().run,
                args=(self._worker_loop,),
                name="submission-control-alerter",
                daemon=True,
            )
            self._thread.start()

    def _worker_loop(self) -> None:
        while True:
            with self._cond:
                while not self._pending and not self._closed:
                    self._cond.wait(timeout=0.5)
                if not self._pending and self._closed:
                    return
                if self._closed and self._close_deadline is not None and time.monotonic() >= self._close_deadline:
                    return
                task = self._pending.popleft()
            try:
                task()
            except Exception:
                logger.exception("[LiveSubmissionControl] async alert dispatch task failed")

    def enqueue(self, task: Callable[[], Any]) -> bool:
        with self._cond:
            if self._closed:
                return False
            if len(self._pending) >= self._max_queue:
                self._dropped += 1
                return False
            self._ensure_worker_locked()
            self._pending.append(task)
            self._cond.notify()
            return True

    def flush(self, timeout: float | None = None) -> bool:
        wait_seconds = self._flush_timeout_seconds if timeout is None else max(0.0, float(timeout))
        done = threading.Event()
        with self._cond:
            if self._thread is None or not self._thread.is_alive():
                return len(self._pending) == 0
            self._pending.append(done.set)
            self._cond.notify()
        return done.wait(timeout=wait_seconds)

    def close(self, timeout: float | None = None) -> bool:
        wait_seconds = self._flush_timeout_seconds if timeout is None else max(0.0, min(float(timeout), 2.0))
        deadline = time.monotonic() + wait_seconds
        with self._cond:
            self._closed = True
            self._close_deadline = deadline
            thread = self._thread
            self._cond.notify_all()
        if thread is None:
            return True
        remaining = max(0.0, deadline - time.monotonic())
        thread.join(timeout=remaining)
        return not thread.is_alive()

    def pending_count(self) -> int:
        with self._cond:
            return len(self._pending)

    def worker_alive(self) -> bool:
        with self._cond:
            return bool(self._thread and self._thread.is_alive())


class SubmissionControlAlerter:
    """Thread-safe 10-minute-per-trading-day-per-reason Discord alert deduper (Wei 12/25 AQ).

    CR r2 F2:
    - Separate buy and sell 10-minute dedup windows so the first blocked sell
      emits immediately even if a blocked buy emitted <10 minutes earlier.
    - Accumulate suppressed buy/sell counts during the dedup window so the next
      emitted alert includes the full accumulated totals.
    - On send failure, restore dedup timestamps and preserve accumulated counts.
    """

    def __init__(
        self,
        *,
        sender: Callable[[dict[str, Any]], Any] | None = None,
        now: Callable[[], datetime] | None = None,
        env: Mapping[str, str] | None = None,
        dedupe_window_seconds: float = ALERT_DEDUPE_WINDOW_SECONDS,
    ) -> None:
        self._sender = sender
        self._now = now or (lambda: datetime.now(timezone.utc))
        self._env = env
        self._dedupe_window_seconds = float(dedupe_window_seconds)
        self._lock = threading.Lock()
        self._last_sent: dict[tuple[str, str, str], datetime] = {}
        self._pending_counts: dict[tuple[str, str], tuple[int, int]] = {}
        self._trial_degraded_sent_days: set[tuple[str, str]] = set()
        self._trial_degraded_failed_orders: set[tuple[str, str, str]] = set()
        self._trial_degraded_in_flight: set[tuple[str, str]] = set()

    def reset(self) -> None:
        with self._lock:
            self._last_sent.clear()
            self._pending_counts.clear()
            self._trial_degraded_sent_days.clear()
            self._trial_degraded_failed_orders.clear()
            self._trial_degraded_in_flight.clear()

    def _window_elapsed(self, key: tuple[str, str, str], current: datetime) -> bool:
        previous = self._last_sent.get(key)
        return previous is None or (current - previous).total_seconds() >= self._dedupe_window_seconds

    def notify_unreadable_blocked(
        self,
        *,
        reason: str,
        buy_count: int = 0,
        sell_count: int = 0,
        side: str | None = None,
        trading_date: str | None = None,
        now: datetime | None = None,
        env: Mapping[str, str] | None = None,
    ) -> bool:
        normalized_reason = unreadable_control_reason(reason)
        if normalized_reason is None:
            return False
        buys, sells = _counts_for_block(buy_count=buy_count, sell_count=sell_count, side=side)
        current = now if now is not None else self._now()
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        day = str(trading_date or "").strip() or current.astimezone(TW).date().isoformat()
        reason_key = (day, normalized_reason)
        buy_key = (day, normalized_reason, "buy")
        sell_key = (day, normalized_reason, "sell")
        other_key = (day, normalized_reason, "other")

        with self._lock:
            prev_buys, prev_sells = self._pending_counts.get(reason_key, (0, 0))
            total_buys = prev_buys + buys
            total_sells = prev_sells + sells
            self._pending_counts[reason_key] = (total_buys, total_sells)

            channels_to_reserve: list[tuple[str, str, str]] = []
            if buys > 0 and self._window_elapsed(buy_key, current):
                channels_to_reserve.append(buy_key)
            if sells > 0 and self._window_elapsed(sell_key, current):
                channels_to_reserve.append(sell_key)
            if buys == 0 and sells == 0 and self._window_elapsed(other_key, current):
                channels_to_reserve.append(other_key)

            if not channels_to_reserve:
                suppressed_buys, suppressed_sells = total_buys, total_sells
                should_emit = False
            else:
                # Atomically drain accumulated counts and reserve dedup slots before I/O.
                emit_buys, emit_sells = self._pending_counts.pop(reason_key, (0, 0))
                previous_stamps = {key: self._last_sent.get(key) for key in channels_to_reserve}
                for key in channels_to_reserve:
                    self._last_sent[key] = current
                should_emit = True

        if not should_emit:
            logger.warning(
                "[LiveSubmissionControl] Discord alert suppressed by 10m dedup window "
                "(reason=%s, trading_date=%s, suppressed_buys=%d, suppressed_sells=%d)",
                normalized_reason,
                day,
                suppressed_buys,
                suppressed_sells,
            )
            return False

        payload = build_unreadable_control_alert_payload(
            reason=normalized_reason,
            buy_count=emit_buys,
            sell_count=emit_sells,
            trading_date=day,
            at=current,
        )
        try:
            if self._sender is not None:
                outcome = self._sender(payload)
                sent = True if outcome is None else bool(outcome)
                if not sent:
                    logger.error(
                        "[LiveSubmissionControl] Discord alert sender returned false (reason=%s, trading_date=%s, buys=%d, sells=%d)",
                        normalized_reason,
                        day,
                        emit_buys,
                        emit_sells,
                    )
            else:
                sent = _send_discord_webhook(
                    payload,
                    env=env if env is not None else self._env,
                    reason=normalized_reason,
                    trading_date=day,
                    buy_count=emit_buys,
                    sell_count=emit_sells,
                )
        except Exception as exc:
            logger.error(
                "[LiveSubmissionControl] Discord alert sender failed: %s (reason=%s, trading_date=%s, buys=%d, sells=%d)",
                exc.__class__.__name__,
                normalized_reason,
                day,
                emit_buys,
                emit_sells,
            )
            sent = False

        if not sent:
            with self._lock:
                cur_buys, cur_sells = self._pending_counts.get(reason_key, (0, 0))
                self._pending_counts[reason_key] = (cur_buys + emit_buys, cur_sells + emit_sells)
                for key, previous in previous_stamps.items():
                    if self._last_sent.get(key) == current:
                        if previous is None:
                            self._last_sent.pop(key, None)
                        else:
                            self._last_sent[key] = previous
        return sent

    def notify_trial_degraded_sell(
        self,
        *,
        reason: str,
        side: str | None = None,
        trading_date: str | None = None,
        now: datetime | None = None,
        env: Mapping[str, str] | None = None,
        order_key: str | None = None,
    ) -> bool:
        """Emit a daily-once-per-reason Discord alert for degraded sell-only mode (Wei 12/25 & 12/26 AQ).

        CR r2 F1:
        - Must only be invoked AFTER order submission finishes (never before submit).
        - On send failure/timeout: logs one logger.error line (no account, amount, symbol, or secrets),
          does NOT retry again for the same order_key, and leaves retry for the next pass/order.
        """
        normalized = str(reason or "").strip()
        if normalized.startswith(f"{PAUSED}:"):
            normalized = normalized.split(":", 1)[1]
        if normalized not in DEGRADED_SELL_ONLY_REASONS:
            return False
        current = now if now is not None else self._now()
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        day = str(trading_date or "").strip() or current.astimezone(TW).date().isoformat()
        daily_key = (day, normalized)
        normalized_order = str(order_key or "").strip()
        attempt_key = (day, normalized, normalized_order) if normalized_order else None

        with self._lock:
            if daily_key in self._trial_degraded_sent_days:
                return False
            if attempt_key is not None and attempt_key in self._trial_degraded_failed_orders:
                return False
            if daily_key in self._trial_degraded_in_flight:
                return False
            self._trial_degraded_in_flight.add(daily_key)

        payload = build_trial_degraded_sell_alert_payload(
            reason=normalized,
            side=side,
            trading_date=day,
            at=current,
        )
        sent = False
        try:
            if self._sender is not None:
                outcome = self._sender(payload)
                sent = True if outcome is None else bool(outcome)
                if not sent:
                    logger.error(
                        "[LiveSubmissionControl] trial degraded Discord alert sender returned false (reason=%s, trading_date=%s)",
                        normalized,
                        day,
                    )
            else:
                sent = _send_discord_webhook(payload, env=env if env is not None else self._env)
        except Exception as exc:
            logger.error(
                "[LiveSubmissionControl] trial degraded Discord alert send failed (reason=%s, trading_date=%s, error=%s)",
                normalized,
                day,
                exc.__class__.__name__,
            )
            sent = False
        finally:
            with self._lock:
                self._trial_degraded_in_flight.discard(daily_key)
                if sent:
                    self._trial_degraded_sent_days.add(daily_key)
                elif attempt_key is not None:
                    if len(self._trial_degraded_failed_orders) >= 4096:
                        self._trial_degraded_failed_orders.clear()
                    self._trial_degraded_failed_orders.add(attempt_key)
        return sent

    def notify_trial_opened(
        self,
        *,
        actor: str,
        now: datetime | None = None,
        env: Mapping[str, str] | None = None,
    ) -> bool:
        """Emit a Discord notification when trial is newly opened (timestamp + actor only; zero secrets/amounts/hashes)."""
        current = now if now is not None else self._now()
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        day = current.astimezone(TW).date().isoformat()
        payload = build_trial_opened_alert_payload(actor=actor, at=current)
        try:
            if self._sender is not None:
                outcome = self._sender(payload)
                sent = True if outcome is None else bool(outcome)
                if not sent:
                    logger.error(
                        "[LiveSubmissionControl] trial opened Discord notification sender returned false (trading_date=%s)",
                        day,
                    )
                return sent
            return _send_discord_webhook(
                payload,
                env=env if env is not None else self._env,
                reason="trial_opened",
                trading_date=day,
            )
        except Exception as exc:
            logger.error(
                "[LiveSubmissionControl] trial opened Discord notification failed (trading_date=%s, error=%s)",
                day,
                exc.__class__.__name__,
            )
            return False


_DEFAULT_ALERTER = SubmissionControlAlerter()


class PendingPauseRetryTracker:
    """SA #1 (12/28): 停止沒有停成時立刻告警，並在 KV 恢復後提醒再按一次，直到確認停成。

    標記同時放記憶體和 GCS；多台 instance 用 GCS generation 搶，同一次提醒只有一台會發。
    """

    def __init__(
        self,
        *,
        now: Callable[[], datetime] | None = None,
        env: Mapping[str, str] | None = None,
        sender: Callable[[dict[str, Any]], Any] | None = None,
        store: Any = None,
    ) -> None:
        self._now = now or (lambda: datetime.now(timezone.utc))
        self._env = env
        self._sender = sender
        self._store = store  # controller 啟動時接上 GCS；gateway 沒有停止入口，不需要
        self._lock = threading.Lock()
        self._pending: dict[str, Any] | None = None

    def _dispatch(
        self,
        payload: dict[str, Any],
        *,
        reason: str,
        day: str,
        env: Mapping[str, str] | None = None,
        sender: Callable[[dict[str, Any]], Any] | None = None,
    ) -> bool:
        target_sender = sender if sender is not None else self._sender
        try:
            if target_sender is not None:
                outcome = target_sender(payload)
                return True if outcome is None else bool(outcome)
            return _send_discord_webhook(
                payload,
                env=env if env is not None else self._env,
                reason=reason,
                trading_date=day,
            )
        except Exception as exc:
            logger.error(
                "[LiveSubmissionControl] pause retry Discord alert failed (reason=%s, trading_date=%s, error=%s)",
                reason,
                day,
                exc.__class__.__name__,
            )
            return False

    def use_store(self, store: Any) -> None:
        self._store = store

    def _aware_now(self, now: datetime | None) -> datetime:
        current = now if now is not None else self._now()
        return current.replace(tzinfo=timezone.utc) if current.tzinfo is None else current

    def _save(self, doc: Mapping[str, Any], *, generation: int | None = None) -> str:
        """回 ok / lost（別台先改了）/ error（GCS 不能用，退回只靠記憶體）。"""
        if self._store is None:
            return "ok"
        try:
            self._store.save(doc, generation=generation)
            return "ok"
        except Exception as exc:
            if exc.__class__.__name__ == "PreconditionFailed":
                return "lost"
            logger.error("[LiveSubmissionControl] pause pending marker write failed (%s)", exc.__class__.__name__)
            return "error"

    def _load(self) -> tuple[dict[str, Any] | None, int | None]:
        """合併記憶體和 GCS，以時間較新的為準。generation=None 代表 GCS 讀不到。"""
        with self._lock:
            local = dict(self._pending) if self._pending is not None else None
        if self._store is None:
            return local, None
        try:
            stored, generation = self._store.load()
        except Exception as exc:
            logger.error("[LiveSubmissionControl] pause pending marker read failed (%s)", exc.__class__.__name__)
            return local, None
        if stored is None:
            return local, generation
        if local is not None and (
            str(local["failed_at"]) > str(stored.get("at") or "")
            # GCS 寫不進去時，提醒次數以記憶體為準，才不會重複發。
            or (stored.get("pending") is True and stored.get("failed_at") == local["failed_at"]
                and (int(local["attempts"]) > int(stored.get("attempts") or 0) or local["reminded"] is True))
        ):
            return local, generation
        return (stored if stored.get("pending") is True else None), generation

    def record_failure(
        self,
        *,
        reason: str,
        now: datetime | None = None,
        env: Mapping[str, str] | None = None,
        sender: Callable[[dict[str, Any]], Any] | None = None,
    ) -> bool:
        current = self._aware_now(now)
        safe_reason = str(reason or "pause_routing_unavailable").strip() or "pause_routing_unavailable"
        stamp = current.astimezone(timezone.utc).isoformat(timespec="microseconds")
        doc = {"pending": True, "at": stamp, "failed_at": stamp, "reason": safe_reason,
               "attempts": 0, "last_attempt_at": None, "reminded": False}
        with self._lock:
            self._pending = dict(doc)
        self._save(doc)
        payload = build_pause_unconfirmed_alert_payload(reason=safe_reason, at=current)
        day = current.astimezone(TW).date().isoformat()
        return self._dispatch(payload, reason=safe_reason, day=day, env=env, sender=sender)

    def clear(self) -> None:
        with self._lock:
            self._pending = None
        stamp = self._aware_now(None).astimezone(timezone.utc).isoformat(timespec="microseconds")
        self._save({"pending": False, "at": stamp})

    def is_pending(self) -> bool:
        return self._load()[0] is not None

    def on_routing_recovered(
        self,
        *,
        state_payload: Mapping[str, Any],
        now: datetime | None = None,
        env: Mapping[str, str] | None = None,
        sender: Callable[[dict[str, Any]], Any] | None = None,
    ) -> bool:
        """Called ONLY when KV routing read succeeded. Returns True while UI should remind Wei to stop again."""
        doc, generation = self._load()
        if doc is None:
            with self._lock:
                self._pending = None
            return False
        receipt = state_payload.get("receipt") if isinstance(state_payload.get("receipt"), Mapping) else None
        if (
            state_payload.get("status") == PAUSED
            and state_payload.get("durable_pause") is True
            and receipt is not None
            and receipt.get("action") == "pause"
            and bool(receipt.get("sha256"))
        ):
            self.clear()
            return False

        current = self._aware_now(now)
        attempts = int(doc.get("attempts") or 0)
        last = _parse_time(doc.get("last_attempt_at"))
        if (
            doc.get("reminded") is True
            or attempts >= PAUSE_REMINDER_MAX_ATTEMPTS
            or (last is not None and (current - last).total_seconds() < PAUSE_REMINDER_RETRY_SECONDS)
        ):
            return True

        # 先登記再送：同一台的多個請求用 lock 擋，別台用 GCS generation 擋。
        claim = {**doc, "attempts": attempts + 1,
                 "last_attempt_at": current.astimezone(timezone.utc).isoformat(timespec="microseconds")}
        with self._lock:
            if self._pending is not None and int(self._pending.get("attempts") or 0) > attempts:
                return True
            self._pending = dict(claim)
        if generation is not None and self._save(claim, generation=generation) == "lost":
            return True
        reason = str(doc["reason"])
        payload = build_pause_retry_reminder_alert_payload(
            failed_at=_parse_time(doc["failed_at"]) or current,
            reason=reason,
            at=current,
        )
        day = current.astimezone(TW).date().isoformat()
        if self._dispatch(payload, reason="pause_retry_reminder_after_kv_recovery", day=day, env=env, sender=sender):
            done = {**claim, "reminded": True}
            with self._lock:
                still_mine = self._pending is not None and self._pending.get("failed_at") == doc["failed_at"]
                if still_mine:
                    self._pending = dict(done)
            if still_mine and generation is not None:
                self._save(done)
        return True


_DEFAULT_PAUSE_RETRY_TRACKER = PendingPauseRetryTracker()


def record_unconfirmed_pause_failure(
    *,
    reason: str = "pause_routing_unavailable",
    now: datetime | None = None,
    env: Mapping[str, str] | None = None,
    sender: Callable[[dict[str, Any]], Any] | None = None,
    tracker: PendingPauseRetryTracker | None = None,
) -> bool:
    target = tracker if tracker is not None else _DEFAULT_PAUSE_RETRY_TRACKER
    return target.record_failure(reason=reason, now=now, env=env, sender=sender)


def clear_pending_pause_retry(*, tracker: PendingPauseRetryTracker | None = None) -> None:
    target = tracker if tracker is not None else _DEFAULT_PAUSE_RETRY_TRACKER
    target.clear()


def check_pending_pause_retry_on_recovery(
    *,
    state_payload: Mapping[str, Any],
    now: datetime | None = None,
    env: Mapping[str, str] | None = None,
    sender: Callable[[dict[str, Any]], Any] | None = None,
    tracker: PendingPauseRetryTracker | None = None,
) -> bool:
    target = tracker if tracker is not None else _DEFAULT_PAUSE_RETRY_TRACKER
    return target.on_routing_recovered(state_payload=state_payload, now=now, env=env, sender=sender)


def remind_pending_pause_retry(*, env: Mapping[str, str] | None = None) -> bool:
    """每分鐘的實盤送單輪詢也會檢查，不必等 Wei 打開頁面。KV 已確認可讀才呼叫；絕不丟例外。"""
    try:
        if not _DEFAULT_PAUSE_RETRY_TRACKER.is_pending():
            return False
        state = D1SubmissionControl(env=env).state(fast_fail=True)
        return _DEFAULT_PAUSE_RETRY_TRACKER.on_routing_recovered(state_payload=state, env=env)
    except Exception as exc:
        logger.error("[LiveSubmissionControl] pause retry reminder check failed (%s)", exc.__class__.__name__)
        return False


def reset_pending_pause_retry_for_tests() -> None:
    _DEFAULT_PAUSE_RETRY_TRACKER.clear()


def notify_trial_degraded_sell(
    *,
    reason: str | None,
    side: str | None = None,
    trading_date: str | None = None,
    now: datetime | None = None,
    env: Mapping[str, str] | None = None,
    alerter: SubmissionControlAlerter | None = None,
    order_key: str | None = None,
) -> bool:
    if not reason:
        return False
    target = alerter if alerter is not None else _DEFAULT_ALERTER
    return target.notify_trial_degraded_sell(
        reason=reason,
        side=side,
        trading_date=trading_date,
        now=now,
        env=env,
        order_key=order_key,
    )


def notify_control_unreadable_blocked(
    *,
    reason: str | None,
    buy_count: int = 0,
    sell_count: int = 0,
    side: str | None = None,
    trading_date: str | None = None,
    now: datetime | None = None,
    env: Mapping[str, str] | None = None,
    alerter: SubmissionControlAlerter | None = None,
) -> bool:
    if not reason:
        return False
    target = alerter if alerter is not None else _DEFAULT_ALERTER
    return target.notify_unreadable_blocked(
        reason=reason,
        buy_count=buy_count,
        sell_count=sell_count,
        side=side,
        trading_date=trading_date,
        now=now,
        env=env,
    )


def _accepts_kwarg(fn: Callable[..., Any], name: str) -> bool:
    try:
        params = inspect.signature(fn).parameters.values()
    except (TypeError, ValueError):
        return False
    return any(
        param.kind == inspect.Parameter.VAR_KEYWORD or param.name == name
        for param in params
    )


def _parse_time(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text[:-1] + "+00:00" if text.endswith("Z") else text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def order_path_read_timeout(env: Mapping[str, str]) -> float:
    """Bound for the per-leg chain read on the order path, inside the relay POST budget.

    A slow or failed read is a closed lock, never a late open one.
    """
    try:
        value = float(env.get("LIVE_EXECUTION_CONTROL_READ_TIMEOUT_SECONDS") or 1.0)
    except ValueError:
        value = 1.0
    return max(0.25, min(value, 2.0))


def _text(value: Any, limit: int) -> str:
    text = str(value or "").strip()
    if not text or len(text) > limit:
        raise SubmissionControlConflict("live_submission_control_field_invalid")
    return text


class D1SubmissionControl:
    def __init__(
        self,
        *,
        query: Callable | None = None,
        execute: Callable | None = None,
        env: Mapping[str, str] | None = None,
        now: Callable[[], datetime] | None = None,
        alerter: SubmissionControlAlerter | None = None,
        alert_sender: Callable[[dict[str, Any]], Any] | None = None,
        submit_timeout_seconds: float | None = None,
        read_timeout: float | None = None,
        trial_authorization_loader: Callable[[], Any] | None = None,
        service: str | None = None,
        broker_state_reader: Callable[[], Mapping[str, Any] | None] | None = None,
        gateway_status_reader: Callable[[], Mapping[str, Any] | None] | None = None,
        routing: FlowRoutingContext | None = None,
    ):
        if (query is None) != (execute is None):
            raise ValueError("both_submission_control_transports_required")
        if env is None:
            env = os.environ
        self._routing = routing if routing is not None else current_flow_routing()
        if query is None and self._routing is not None and self._routing.get_engine("execution") == "d1":
            from services.d1_domain_client import D1DataDomain, DomainD1Client

            client = DomainD1Client(D1DataDomain.EXECUTION, require_specific=True)
            query, execute = client.query, client.execute
        self._query, self._execute, self._env = query, execute, env
        self._now = now or (lambda: datetime.now(timezone.utc))
        self._query_accepts_max_attempts = _accepts_kwarg(query, "max_attempts") if query is not None else False
        self._read_timeout = float(read_timeout) if read_timeout is not None else DEFAULT_READ_TIMEOUT_SECONDS
        if submit_timeout_seconds is not None:
            self._submit_timeout_seconds = max(0.1, min(float(submit_timeout_seconds), 2.0))
        elif read_timeout is not None:
            self._submit_timeout_seconds = max(0.25, min(float(read_timeout), 2.0))
        else:
            self._submit_timeout_seconds = SUBMIT_READ_TIMEOUT_SECONDS
        if alert_sender is not None:
            self._alerter = SubmissionControlAlerter(sender=alert_sender, now=self._now, env=self._env)
        elif alerter is not None:
            self._alerter = alerter
        else:
            self._alerter = _DEFAULT_ALERTER
        self._trial_authorization_loader = trial_authorization_loader
        self._service = service
        self._broker_state_reader = broker_state_reader
        self._gateway_status_reader = gateway_status_reader

    def _d1_transports(self) -> tuple[Callable, Callable]:
        if self._query is None or self._execute is None:
            from services.d1_domain_client import D1DataDomain, DomainD1Client

            client = DomainD1Client(D1DataDomain.EXECUTION, require_specific=True)
            self._query, self._execute = client.query, client.execute
            self._query_accepts_max_attempts = _accepts_kwarg(self._query, "max_attempts")
        return self._query, self._execute

    @staticmethod
    def _validate_chain_rows(raw_rows: list[Mapping[str, Any]]) -> list[dict[str, Any]]:
        rows = [dict(row) for row in raw_rows]
        if not rows:
            raise RuntimeError("live_submission_control_empty")
        previous = GENESIS_SHA256
        for index, row in enumerate(rows, start=1):
            if (int(row["sequence"]) != index or row["previous_sha256"] != previous
                    or row["row_sha256"] != row_sha256(row)):
                raise RuntimeError("live_submission_control_chain_invalid")
            previous = row["row_sha256"]
        if rows[0]["action"] != "pause":
            raise RuntimeError("live_submission_control_seed_invalid")
        return rows

    # ---- reads -------------------------------------------------------------
    def _read_pg_chain_rows(self, eff_timeout: float) -> list[dict[str, Any]]:
        """在另一個 thread 讀，連線、等鎖、查詢合計不超過 eff_timeout（伺服器端逾時擋不住斷網）。"""
        box: dict[str, Any] = {}
        done = threading.Event()

        def _read() -> None:
            try:
                with routed_pg_transaction(
                    "execution",
                    routing=self._routing,
                    timeout=eff_timeout,
                    lock_timeout=max(0.05, eff_timeout * 0.85),
                ) as tx:
                    tx.query(
                        LIVE_SUBMISSION_CONTROL_PG_SHARED_LOCK_SQL,
                        (),
                        statement_id="exec.live_submission_control.shared_lock",
                    )
                    rows = tx.query(
                        _CTRL_SQL_READ_CHAIN.pg_sql,
                        (),
                        statement_id=_CTRL_SQL_READ_CHAIN.statement_id,
                    )
                box["rows"] = rows
            except BaseException as exc:  # noqa: BLE001 - re-raised on the caller thread
                box["error"] = exc
            finally:
                done.set()

        threading.Thread(
            target=contextvars.copy_context().run,
            args=(_read,),
            name="live-control-pg-read",
            daemon=True,
        ).start()
        if not done.wait(eff_timeout):
            raise TimeoutError("live_submission_control_timeout")
        if "error" in box:
            raise box["error"]
        return box["rows"]

    def _chain(
        self,
        *,
        timeout: float = DEFAULT_READ_TIMEOUT_SECONDS,
        max_attempts: int | None = None,
    ) -> list[dict[str, Any]]:
        started = time.monotonic()
        engine = active_routing_engine("execution", routing=self._routing)
        if engine == "pg":
            # 1 attempt on PG; cap fast-fail reads at timeout (<= 1.5s on order path)
            # and acquire shared advisory lock so concurrent stop/pause commits are observed.
            eff_timeout = max(0.05, float(timeout))
            return self._validate_chain_rows(self._read_pg_chain_rows(eff_timeout))

        d1_read, _ = self._d1_transports()
        sql = _CTRL_SQL_READ_CHAIN.d1_sql
        if max_attempts is not None and self._query_accepts_max_attempts:
            raw_rows = d1_read(sql, [], timeout, max_attempts=max_attempts)
        else:
            raw_rows = d1_read(sql, [], timeout)
        if max_attempts is not None and (time.monotonic() - started) > timeout:
            raise TimeoutError("live_submission_control_timeout")
        return self._validate_chain_rows(raw_rows)

    def _approval(self) -> dict[str, str]:
        return {
            "approval_scope": str(self._env.get("LIVE_TRADING_APPROVAL_SCOPE") or "").strip(),
            "approval_expires_at": str(self._env.get("LIVE_TRADING_APPROVAL_EXPIRES_AT") or "").strip(),
            "gate_receipt_sha256": str(self._env.get("LIVE_GATE_RECEIPT_SHA256") or "").strip().lower(),
        }

    @staticmethod
    def _all_trial_hashes_in_chain(rows: list[dict[str, Any]]) -> set[str]:
        """Every trial authorization sha256 ever recorded in a trial resume row (F4)."""
        hashes: set[str] = set()
        for row in rows:
            if row["action"] == "resume" and is_trial_scope(row.get("approval_scope")):
                sha = str(row.get("gate_receipt_sha256") or "").strip().lower()
                if sha:
                    hashes.add(sha)
        return hashes

    def _is_trial_receipt_conflict(self, receipt_sha: str, rows: list[dict[str, Any]] | None = None) -> bool:
        """F4: True if receipt_sha equals the current trial auth hash or any historical trial hash."""
        candidate = str(receipt_sha or "").strip().lower()
        if not candidate:
            return False
        current_trial_sha = try_trial_authorization_sha256(
            self._env,
            loader=self._trial_authorization_loader,
        )
        if current_trial_sha is not None and candidate == current_trial_sha:
            return True
        if rows is not None and candidate in self._all_trial_hashes_in_chain(rows):
            return True
        return False

    def _resume_invalid_reason(
        self,
        row: Mapping[str, Any],
        rows: list[dict[str, Any]] | None = None,
    ) -> str | None:
        """None when the formal resume row still authorizes Live; otherwise why it does not."""
        if is_trial_enabled(self._env):
            return "live_formal_resume_blocked_while_trial_enabled"
        approval = self._approval()
        if not all(approval.values()):
            return "live_approval_env_missing"
        if is_trial_scope(approval["approval_scope"]):
            return "live_approval_env_invalid"
        if not _SHA256.fullmatch(approval["gate_receipt_sha256"]):
            return "live_approval_env_invalid"
        if self._is_trial_receipt_conflict(approval["gate_receipt_sha256"], rows):
            return "live_formal_receipt_conflicts_with_trial_authorization"
        if any(row.get(key) != value for key, value in approval.items()):
            return "live_approval_changed_since_resume"
        if self._is_trial_receipt_conflict(str(row.get("gate_receipt_sha256") or ""), rows):
            return "live_formal_receipt_conflicts_with_trial_authorization"
        expires = _parse_time(row.get("approval_expires_at"))
        if expires is None or self._now() >= expires:
            return "live_approval_expired"
        return None

    @staticmethod
    def _revoked_trial_hashes(rows: list[dict[str, Any]]) -> set[str]:
        """Trial authorization hashes used in any resume row that was later paused."""
        revoked: set[str] = set()
        seen_since_pause: set[str] = set()
        for row in rows:
            if row["action"] == "pause":
                revoked.update(seen_since_pause)
                seen_since_pause.clear()
            elif row["action"] == "resume" and is_trial_scope(row.get("approval_scope")):
                sha = str(row.get("gate_receipt_sha256") or "").strip().lower()
                if sha:
                    seen_since_pause.add(sha)
        return revoked

    def _trial_revoked_by_pause(
        self,
        auth: Mapping[str, Any],
        auth_sha: str,
        rows: list[dict[str, Any]],
    ) -> bool:
        """SPEC 附錄：試單 Rule 5 & F2: once paused, reopening requires a new authorization
        approved strictly after the pause and never in the future."""
        pauses = [row["created_at"] for row in rows if row["action"] == "pause"]
        if not pauses:
            return True
        last_pause = _parse_time(pauses[-1])
        approved_at = parse_aware_timestamp(auth.get("wei_approved_at"))
        now_utc = self._now()
        if now_utc.tzinfo is None:
            now_utc = now_utc.replace(tzinfo=timezone.utc)
        if last_pause is None or approved_at is None or approved_at <= last_pause or approved_at > now_utc.astimezone(timezone.utc):
            return True
        return auth_sha in self._revoked_trial_hashes(rows)

    def _trial_resume_state(
        self,
        row: Mapping[str, Any],
        rows: list[dict[str, Any]],
    ) -> tuple[str | None, str | None, str | None]:
        """Return (invalid_reason, trial_phase, phase_reason) for a trial resume row.

        Wei 12/25 AQ + Wei 12/26 AQ (CR r2 F2):
        When all 3 conditions hold:
          (a) control chain is readable,
          (b) latest row is a valid trial resume (evaluated using its stored resume-time binding),
          (c) that resume-time authorization hash was never revoked by a pause,
        then any auth/switch/SHA error (missing/unreadable/broken field/replaced auth/unset
        LIVE_TRIAL_ENABLED/release SHA mismatch) transitions to ``degraded_sell_only``
        (0 buys, sells proceed normally, daily-once alert strictly AFTER submit).
        """
        row_sha = str(row.get("gate_receipt_sha256") or "").strip().lower()
        if not is_sha256_hex(row_sha) or row.get("approval_scope") != trial_approval_scope(row_sha):
            return "live_trial_resume_row_invalid", None, None
        if row_sha in self._revoked_trial_hashes(rows):
            return "live_trial_authorization_revoked_by_pause", None, None

        if not is_trial_enabled(self._env):
            return None, "degraded_sell_only", "live_trial_disabled"

        now = self._now()
        try:
            auth, auth_sha = load_trial_authorization(
                self._env,
                loader=self._trial_authorization_loader,
                service=self._service,
                now=now,
            )
        except TrialAuthorizationError as exc:
            if exc.reason == "trial_release_sha_mismatch" and exc.auth is not None and exc.auth_sha is not None:
                if exc.auth_sha != row_sha:
                    return None, "degraded_sell_only", "trial_authorization_changed_since_resume"
                if self._trial_revoked_by_pause(exc.auth, exc.auth_sha, rows):
                    return "live_trial_authorization_revoked_by_pause", None, None
                return None, "degraded_sell_only", "trial_release_sha_mismatch"
            if exc.reason in DEGRADED_SELL_ONLY_REASONS:
                return None, "degraded_sell_only", exc.reason
            return exc.reason, None, None

        expected_scope = trial_approval_scope(auth_sha)
        if row.get("approval_scope") != expected_scope or row_sha != auth_sha:
            # Replaced with another valid new authorization before re-opening:
            # active trial resume is evaluated against resume-time stored row_sha (already verified unrevoked above).
            return None, "degraded_sell_only", "trial_authorization_changed_since_resume"
        if self._trial_revoked_by_pause(auth, auth_sha, rows):
            return "live_trial_authorization_revoked_by_pause", None, None
        window_buy = check_trial_window(auth, now=now, side="buy")
        if window_buy == "trial_authorization_not_started":
            return None, "not_started_sell_only", "trial_authorization_not_started"
        if window_buy == "trial_authorization_expired":
            return None, "expired_sell_only", "trial_authorization_expired"
        return None, "active", None

    def _state_from_rows(self, rows: list[dict[str, Any]]) -> dict[str, Any]:
        latest = rows[-1]
        receipt = self._receipt(latest)
        # D-7: an order that became sendable before the latest pause is never sent, even
        # after a resume, so readers need when that pause was written.
        pauses = [row["created_at"] for row in rows if row["action"] == "pause"]
        base = {"receipt": receipt, "policy": POLICY, "last_pause_at": pauses[-1] if pauses else None}
        if latest["action"] == "pause":
            return {**base, "status": PAUSED, "reason": "paused", "durable_pause": True}
        # A resume that no longer authorizes Live reads as paused, but it is not a
        # durable pause: restoring the env would reopen Live, so the UI keeps the
        # one-click pause available until a pause row is written.
        if is_trial_scope(latest.get("approval_scope")):
            invalid, trial_phase, phase_reason = self._trial_resume_state(latest, rows)
            if invalid:
                return {**base, "status": PAUSED, "reason": invalid, "durable_pause": False}
            return {
                **base,
                "status": OPEN,
                "reason": phase_reason,
                "durable_pause": False,
                "authorization_kind": "trial",
                "trial_phase": trial_phase,
            }
        invalid = self._resume_invalid_reason(latest, rows)
        if invalid:
            return {**base, "status": PAUSED, "reason": invalid, "durable_pause": False}
        return {**base, "status": OPEN, "reason": None, "durable_pause": False, "authorization_kind": "formal"}

    def _read_chain_safe(
        self,
        *,
        fast_fail: bool = False,
        timeout: float | None = None,
        max_attempts: int | None = None,
    ) -> tuple[list[dict[str, Any]] | None, str | None]:
        try:
            if fast_fail:
                effective_timeout = self._submit_timeout_seconds if timeout is None else float(timeout)
                effective_attempts = 1 if max_attempts is None else int(max_attempts)
                rows = self._chain(timeout=effective_timeout, max_attempts=effective_attempts)
            else:
                effective_timeout = self._read_timeout if timeout is None else float(timeout)
                rows = self._chain(timeout=effective_timeout, max_attempts=max_attempts)
            return rows, None
        except DomainRoutingConfigError:
            return None, "live_submission_control_routing_unavailable"
        except PgTransportUnavailableError:
            return None, "live_submission_control_pg_unavailable"
        except PgExecutionError as exc:
            if exc.sqlstate == "55P03":
                return None, "live_submission_control_lock_timeout"
            if exc.sqlstate == "57014" or exc.code == "timeout":
                return None, "live_submission_control_timeout"
            return None, "live_submission_control_pg_unavailable"
        except Exception as exc:
            text = str(exc)
            reason = text if text.startswith(UNREADABLE_CONTROL_PREFIX) else "live_submission_control_unavailable"
            return None, reason

    def state(
        self,
        *,
        fast_fail: bool = False,
        timeout: float | None = None,
        max_attempts: int | None = None,
    ) -> dict[str, Any]:
        """Fail-closed readback; never raises.

        ``fast_fail=True`` (used on order submission paths) caps the read to 1
        attempt and ``self._submit_timeout_seconds`` (1-2s) with zero retries.
        Callers (such as 20s UI polling routes) may also pass explicit bounded
        ``timeout`` and ``max_attempts``.
        """
        rows, err = self._read_chain_safe(fast_fail=fast_fail, timeout=timeout, max_attempts=max_attempts)
        if rows is None:
            return {"status": PAUSED, "reason": err, "receipt": None, "durable_pause": False, "policy": POLICY}
        return self._state_from_rows(rows)

    def active_trial_binding(self, *, fast_fail: bool = True) -> dict[str, Any] | None:
        """Internal-only binding for the active unpaused trial resume row (never exposed via HTTP state()).

        Used by controller/gateway order-path verification for Wei 12/25 AQ degraded sell-only
        wind-down so approval scope and authorization hash never leak through public state endpoints.
        """
        try:
            if fast_fail:
                rows = self._chain(timeout=self._submit_timeout_seconds, max_attempts=1)
            else:
                rows = self._chain(timeout=self._read_timeout)
        except Exception:
            return None
        latest = rows[-1]
        if latest["action"] != "resume" or not is_trial_scope(latest.get("approval_scope")):
            return None
        invalid, trial_phase, phase_reason = self._trial_resume_state(latest, rows)
        if invalid is not None:
            return None
        return {
            "status": OPEN,
            "authorization_kind": "trial",
            "trial_phase": trial_phase,
            "reason": phase_reason,
            "trial_approval_scope": latest.get("approval_scope"),
            "trial_authorization_sha256": latest.get("gate_receipt_sha256"),
        }

    def closed_reason_for_side(
        self,
        side: str | None = None,
        *,
        trading_date: str | None = None,
        expected_kind: str | None = None,
    ) -> str | None:
        """Pure fail-closed admission check with ZERO network I/O (CR r2 F1).

        During trial wind-down (after end_date) or degraded sell-only (Wei 12/25 & 12/26 AQ),
        sells remain allowed while buys fail closed. Callers emit degraded alerts strictly AFTER
        order submission finishes. When ``expected_kind`` ('formal' or 'trial') is given, a stale
        resume row of the other authorization kind is refused for both buys and sells.
        """
        _ = trading_date  # accepted for signature compatibility; pure check performs no alert I/O
        state = self.state(fast_fail=True)
        if state["status"] != OPEN:
            return f"live_submission_paused:{state['reason']}"
        if expected_kind is not None:
            actual_kind = str(state.get("authorization_kind") or "").strip() or "formal"
            if actual_kind != expected_kind:
                return "live_submission_paused:live_trial_formal_authorization_mismatch"
        phase = state.get("trial_phase")
        lowered_side = str(side or "").lower()
        if phase == "not_started_sell_only" and lowered_side != "sell":
            return "live_submission_paused:trial_authorization_not_started"
        if phase == "expired_sell_only" and lowered_side != "sell":
            return "live_submission_paused:trial_authorization_expired"
        if phase == "degraded_sell_only" and lowered_side != "sell":
            degraded = str(state.get("reason") or "trial_authorization_read_failed")
            return f"live_submission_paused:{degraded}"
        return None

    def closed_reason(
        self,
        *,
        side: str | None = None,
        trading_date: str | None = None,
        expected_kind: str | None = None,
    ) -> str | None:
        """None only when new Live orders may be submitted (strict 1-attempt, 1-2s cap)."""
        return self.closed_reason_for_side(side, trading_date=trading_date, expected_kind=expected_kind)

    def notify_trial_degraded_sell(
        self,
        reason: str | None,
        *,
        side: str | None = None,
        trading_date: str | None = None,
        order_key: str | None = None,
    ) -> bool:
        """Emit a daily-once-per-reason Discord alert for degraded sell-only mode (call strictly AFTER submit)."""
        if not reason:
            return False
        return self._alerter.notify_trial_degraded_sell(
            reason=str(reason),
            side=side,
            trading_date=trading_date,
            now=self._now(),
            env=self._env,
            order_key=order_key,
        )

    def notify_blocked_if_unreadable(
        self,
        closed_reason: str | None,
        *,
        buy_count: int = 0,
        sell_count: int = 0,
        side: str | None = None,
        trading_date: str | None = None,
        now: datetime | None = None,
    ) -> bool:
        """Emit a deduplicated Discord alert when an unreadable control record blocked orders."""
        if unreadable_control_reason(closed_reason) is None:
            return False
        return self._alerter.notify_unreadable_blocked(
            reason=str(closed_reason),
            buy_count=buy_count,
            sell_count=sell_count,
            side=side,
            trading_date=trading_date,
            now=now if now is not None else self._now(),
            env=self._env,
        )

    # ---- writes ------------------------------------------------------------
    def _build_append_row(self, rows: list[dict[str, Any]], fields: dict[str, Any]) -> dict[str, Any]:
        row = {
            "sequence": len(rows) + 1,
            "previous_sha256": rows[-1]["row_sha256"],
            "created_at": self._now().astimezone(timezone.utc).isoformat(),
            "approval_scope": None, "approval_expires_at": None, "gate_receipt_sha256": None,
            **fields,
        }
        row["row_sha256"] = row_sha256(row)
        return row

    def _append(self, rows: list[dict[str, Any]], fields: dict[str, Any]) -> None:
        row = self._build_append_row(rows, fields)
        _, d1_execute = self._d1_transports()
        d1_execute(
            _CTRL_SQL_APPEND.d1_sql,
            [row[key] for key in (*COLUMNS, "row_sha256")], 5.0,
        )

    @staticmethod
    def _replay(rows: list[dict[str, Any]], request_id: str, action: str) -> dict[str, Any] | None:
        for row in rows:
            if row["request_id"] == request_id:
                if row["action"] != action:
                    raise SubmissionControlConflict("live_submission_request_id_reused")
                if row is not rows[-1] and any(later["action"] != action for later in rows[row["sequence"]:]):
                    # A later command reversed this one; replaying it must not
                    # report a state the chain no longer holds.
                    raise SubmissionControlConflict("live_submission_request_superseded")
                return row
        return None

    @staticmethod
    def _receipt(row: Mapping[str, Any]) -> dict[str, Any]:
        """The chain position only: approval scope, expiry and gate receipt values never leave."""
        return {**{key: row.get(key) for key in RECEIPT_FIELDS}, "sha256": row["row_sha256"]}

    def pause(self, *, request_id: str, actor: str, reason: str) -> dict[str, Any]:
        request_id, actor, reason = _text(request_id, 128), _text(actor, 160), _text(reason, 500)
        if active_routing_engine("execution", routing=self._routing) == "pg":
            with routed_pg_transaction("execution", routing=self._routing, timeout=5.0, lock_timeout=5.0) as tx:
                tx.execute(LIVE_SUBMISSION_CONTROL_PG_LOCK_TIMEOUT_SQL, (), statement_id="exec.live_submission_control.lock_timeout")
                tx.query(LIVE_SUBMISSION_CONTROL_PG_LOCK_SQL, (), statement_id="exec.live_submission_control.lock")
                rows = self._validate_chain_rows(
                    tx.query(_CTRL_SQL_READ_CHAIN.pg_sql, (), statement_id=_CTRL_SQL_READ_CHAIN.statement_id)
                )
                row = self._replay(rows, request_id, "pause")
                if row is None:
                    new_row = self._build_append_row(
                        rows,
                        {"action": "pause", "request_id": request_id, "actor": actor, "reason": reason},
                    )
                    tx.execute(
                        _CTRL_SQL_APPEND.pg_sql,
                        [new_row[key] for key in (*COLUMNS, "row_sha256")],
                        statement_id=_CTRL_SQL_APPEND.statement_id,
                    )
                    rows_after = self._validate_chain_rows(
                        tx.query(_CTRL_SQL_READ_CHAIN.pg_sql, (), statement_id=_CTRL_SQL_READ_CHAIN.statement_id)
                    )
                    row = self._replay(rows_after, request_id, "pause")
                if row is None:
                    raise RuntimeError("paper_return_not_persisted")
                return {"status": PAUSED, "receipt": self._receipt(row), "policy": POLICY,
                        "existing_orders_and_positions": "preserved", "reconciliation": "continues"}

        for _ in range(2):
            rows = self._chain()
            row = self._replay(rows, request_id, "pause")
            if row is None:
                try:
                    self._append(rows, {"action": "pause", "request_id": request_id,
                                        "actor": actor, "reason": reason})
                except Exception:
                    continue  # A concurrent write moved the chain; re-read and retry once.
                row = self._replay(self._chain(), request_id, "pause")
            if row is not None:
                return {"status": PAUSED, "receipt": self._receipt(row), "policy": POLICY,
                        "existing_orders_and_positions": "preserved", "reconciliation": "continues"}
        raise RuntimeError("paper_return_not_persisted")

    def resume(self, *, request_id: str, actor: str, reason: str, approval_scope: str,
               approval_expires_at: str, gate_receipt_sha256: str) -> dict[str, Any]:
        request_id, actor, reason = _text(request_id, 128), _text(actor, 160), _text(reason, 500)
        if is_trial_enabled(self._env):
            raise SubmissionControlConflict("live_resume_blocked_while_trial_enabled")
        requested = {
            "approval_scope": str(approval_scope or "").strip(),
            "approval_expires_at": str(approval_expires_at or "").strip(),
            "gate_receipt_sha256": str(gate_receipt_sha256 or "").strip().lower(),
        }
        if is_trial_scope(requested["approval_scope"]):
            raise SubmissionControlConflict("live_resume_trial_scope_not_allowed_for_formal")
        if not _SHA256.fullmatch(requested["gate_receipt_sha256"]):
            raise SubmissionControlConflict("live_resume_gate_receipt_invalid")
        approval = self._approval()
        if not all(approval.values()):
            raise SubmissionControlConflict("live_approval_env_missing")
        if is_trial_scope(approval["approval_scope"]) or not _SHA256.fullmatch(approval["gate_receipt_sha256"]):
            raise SubmissionControlConflict("live_approval_env_invalid")
        if requested != approval:
            raise SubmissionControlConflict("live_resume_approval_mismatch")
        if self._is_trial_receipt_conflict(requested["gate_receipt_sha256"]):
            raise SubmissionControlConflict("live_formal_receipt_conflicts_with_trial_authorization")
        expires = _parse_time(requested["approval_expires_at"])
        if expires is None or self._now() >= expires:
            raise SubmissionControlConflict("live_approval_expired")
        if active_routing_engine("execution", routing=self._routing) == "pg":
            with routed_pg_transaction("execution", routing=self._routing, timeout=5.0, lock_timeout=5.0) as tx:
                tx.execute(LIVE_SUBMISSION_CONTROL_PG_LOCK_TIMEOUT_SQL, (), statement_id="exec.live_submission_control.lock_timeout")
                tx.query(LIVE_SUBMISSION_CONTROL_PG_LOCK_SQL, (), statement_id="exec.live_submission_control.lock")
                rows = self._validate_chain_rows(
                    tx.query(_CTRL_SQL_READ_CHAIN.pg_sql, (), statement_id=_CTRL_SQL_READ_CHAIN.statement_id)
                )
                if self._is_trial_receipt_conflict(requested["gate_receipt_sha256"], rows):
                    raise SubmissionControlConflict("live_formal_receipt_conflicts_with_trial_authorization")
                row = self._replay(rows, request_id, "resume")
                if row is None:
                    if rows[-1]["action"] != "pause":
                        raise SubmissionControlConflict("live_submission_not_paused")
                    new_row = self._build_append_row(
                        rows,
                        {"action": "resume", "request_id": request_id, "actor": actor, "reason": reason, **requested},
                    )
                    tx.execute(
                        _CTRL_SQL_APPEND.pg_sql,
                        [new_row[key] for key in (*COLUMNS, "row_sha256")],
                        statement_id=_CTRL_SQL_APPEND.statement_id,
                    )
                    rows_after = self._validate_chain_rows(
                        tx.query(_CTRL_SQL_READ_CHAIN.pg_sql, (), statement_id=_CTRL_SQL_READ_CHAIN.statement_id)
                    )
                    row = self._replay(rows_after, request_id, "resume")
                    if row is None:
                        raise RuntimeError("live_resume_not_persisted")
            return {**self.state(), "resume_receipt": self._receipt(row)}

        rows = self._chain()
        if self._is_trial_receipt_conflict(requested["gate_receipt_sha256"], rows):
            raise SubmissionControlConflict("live_formal_receipt_conflicts_with_trial_authorization")
        row = self._replay(rows, request_id, "resume")
        if row is None:
            if rows[-1]["action"] != "pause":
                raise SubmissionControlConflict("live_submission_not_paused")
            self._append(rows, {"action": "resume", "request_id": request_id, "actor": actor,
                                "reason": reason, **requested})
            row = self._replay(self._chain(), request_id, "resume")
            if row is None:
                raise RuntimeError("live_resume_not_persisted")
        return {**self.state(), "resume_receipt": self._receipt(row)}

    def resume_trial(
        self,
        *,
        request_id: str,
        actor: str,
        reason: str,
        trial_authorization_sha256: str,
    ) -> dict[str, Any]:
        """Open trial submission using the separate Trial Authorization (never formal receipt).

        SPEC 附錄：試單 Rule 5: once one-click pause has been triggered, reopening requires a
        brand-new Trial Authorization approved strictly after the pause timestamp and never
        previously revoked by a pause.
        """
        request_id, actor, reason = _text(request_id, 128), _text(actor, 160), _text(reason, 500)
        if not is_trial_enabled(self._env):
            raise SubmissionControlConflict("live_trial_disabled")
        requested_sha = str(trial_authorization_sha256 or "").strip().lower()
        if not is_sha256_hex(requested_sha):
            raise SubmissionControlConflict("live_trial_resume_authorization_invalid")
        now = self._now()
        try:
            auth, auth_sha = load_trial_authorization(
                self._env,
                loader=self._trial_authorization_loader,
                service=self._service,
                now=now,
            )
        except TrialAuthorizationError as exc:
            raise SubmissionControlConflict(exc.reason) from None
        approved_err = check_trial_approved_at(auth, now=now)
        if approved_err:
            raise SubmissionControlConflict(approved_err)
        if requested_sha != auth_sha:
            raise SubmissionControlConflict("live_trial_resume_authorization_mismatch")
        if check_trial_window(auth, now=now, side="buy") == "trial_authorization_expired":
            raise SubmissionControlConflict("trial_authorization_expired")
        newly_opened = False
        if active_routing_engine("execution", routing=self._routing) == "pg":
            with routed_pg_transaction("execution", routing=self._routing, timeout=5.0, lock_timeout=5.0) as tx:
                tx.execute(LIVE_SUBMISSION_CONTROL_PG_LOCK_TIMEOUT_SQL, (), statement_id="exec.live_submission_control.lock_timeout")
                tx.query(LIVE_SUBMISSION_CONTROL_PG_LOCK_SQL, (), statement_id="exec.live_submission_control.lock")
                rows = self._validate_chain_rows(
                    tx.query(_CTRL_SQL_READ_CHAIN.pg_sql, (), statement_id=_CTRL_SQL_READ_CHAIN.statement_id)
                )
                row = self._replay(rows, request_id, "resume")
                if row is None:
                    if rows[-1]["action"] != "pause":
                        raise SubmissionControlConflict("live_submission_not_paused")
                    if self._trial_revoked_by_pause(auth, auth_sha, rows):
                        raise SubmissionControlConflict("live_trial_authorization_revoked_by_pause")
                    new_row = self._build_append_row(
                        rows,
                        {
                            "action": "resume",
                            "request_id": request_id,
                            "actor": actor,
                            "reason": reason,
                            "approval_scope": trial_approval_scope(auth_sha),
                            "approval_expires_at": f"{auth['end_date']}T23:59:59+08:00",
                            "gate_receipt_sha256": auth_sha,
                        },
                    )
                    tx.execute(
                        _CTRL_SQL_APPEND.pg_sql,
                        [new_row[key] for key in (*COLUMNS, "row_sha256")],
                        statement_id=_CTRL_SQL_APPEND.statement_id,
                    )
                    rows_after = self._validate_chain_rows(
                        tx.query(_CTRL_SQL_READ_CHAIN.pg_sql, (), statement_id=_CTRL_SQL_READ_CHAIN.statement_id)
                    )
                    row = self._replay(rows_after, request_id, "resume")
                    if row is None:
                        raise RuntimeError("live_resume_not_persisted")
                    newly_opened = True
            result = {**self.state(), "resume_receipt": self._receipt(row)}
            if newly_opened:
                self._alerter.notify_trial_opened(actor=actor, now=now, env=self._env)
            return result

        rows = self._chain()
        row = self._replay(rows, request_id, "resume")
        if row is None:
            if rows[-1]["action"] != "pause":
                raise SubmissionControlConflict("live_submission_not_paused")
            if self._trial_revoked_by_pause(auth, auth_sha, rows):
                raise SubmissionControlConflict("live_trial_authorization_revoked_by_pause")
            self._append(
                rows,
                {
                    "action": "resume",
                    "request_id": request_id,
                    "actor": actor,
                    "reason": reason,
                    "approval_scope": trial_approval_scope(auth_sha),
                    "approval_expires_at": f"{auth['end_date']}T23:59:59+08:00",
                    "gate_receipt_sha256": auth_sha,
                },
            )
            row = self._replay(self._chain(), request_id, "resume")
            if row is None:
                raise RuntimeError("live_resume_not_persisted")
            newly_opened = True
        result = {**self.state(), "resume_receipt": self._receipt(row)}
        if newly_opened:
            self._alerter.notify_trial_opened(actor=actor, now=now, env=self._env)
        return result

    @staticmethod
    def _has_prior_trial_resume(rows: list[dict[str, Any]]) -> bool:
        return any(
            row["action"] == "resume" and is_trial_scope(row.get("approval_scope"))
            for row in rows
        )

    def claim_resume_request_id(self, request_id: str, *, kind: str = "trial") -> None:
        """CR r3 F3 + SA Ruling: Record every seen resume request_id atomically (0 extra migrations).

        Persists into existing execution DB ``live_intake_alert_state_v1`` BEFORE business checks
        (so even rejected attempts such as holdings > 0 or approval mismatch cannot be replayed).
        Any second attempt with the same ``request_id`` raises ``SubmissionControlConflict`` (409).
        """
        clean_id = _text(request_id, 128)
        _ = kind
        claim_token = uuid.uuid4().hex
        now_iso = self._now().astimezone(timezone.utc).isoformat()
        try:
            engine = active_routing_engine("execution", routing=self._routing)
        except Exception as exc:
            raise SubmissionControlConflict("live_resume_request_id_store_unavailable") from exc

        if engine == "pg":
            try:
                with routed_pg_transaction("execution", routing=self._routing, timeout=5.0, lock_timeout=5.0) as tx:
                    tx.execute(LIVE_SUBMISSION_CONTROL_PG_LOCK_TIMEOUT_SQL, (), statement_id="exec.live_intake_alert_state.lock_timeout")
                    tx.query(LIVE_INTAKE_ALERT_STATE_PG_LOCK_SQL, (), statement_id="exec.live_intake_alert_state.lock")
                    existing_chain = tx.query(
                        _CTRL_SQL_REQUEST_ID_EXISTS.pg_sql,
                        [clean_id],
                        statement_id=_CTRL_SQL_REQUEST_ID_EXISTS.statement_id,
                    )
                    if existing_chain:
                        raise SubmissionControlConflict("live_resume_request_id_replayed")
                    tx.execute(
                        _CTRL_SQL_CLAIM_REQUEST_ID.pg_sql,
                        [RESUME_REQUEST_ID_ALERT_KEY, RESUME_REQUEST_ID_SENTINEL_DAY, clean_id, claim_token, now_iso],
                        statement_id=_CTRL_SQL_CLAIM_REQUEST_ID.statement_id,
                    )
                    rows = tx.query(
                        _CTRL_SQL_READ_CLAIM_TOKEN.pg_sql,
                        [RESUME_REQUEST_ID_ALERT_KEY, RESUME_REQUEST_ID_SENTINEL_DAY, clean_id],
                        statement_id=_CTRL_SQL_READ_CLAIM_TOKEN.statement_id,
                    )
            except SubmissionControlConflict:
                raise
            except Exception as exc:
                raise SubmissionControlConflict("live_resume_request_id_store_unavailable") from exc
            if not rows or str(rows[0].get("token") or "") != claim_token:
                raise SubmissionControlConflict("live_resume_request_id_replayed")
            return

        d1_read, d1_execute = self._d1_transports()
        # Also reject any request_id already recorded in the durable control chain.
        try:
            existing_chain = d1_read(
                _CTRL_SQL_REQUEST_ID_EXISTS.d1_sql,
                [clean_id],
                5.0,
            )
            if existing_chain:
                raise SubmissionControlConflict("live_resume_request_id_replayed")
        except SubmissionControlConflict:
            raise
        except Exception as exc:
            raise SubmissionControlConflict("live_resume_request_id_store_unavailable") from exc

        try:
            d1_execute(
                _CTRL_SQL_CLAIM_REQUEST_ID.d1_sql,
                [RESUME_REQUEST_ID_ALERT_KEY, RESUME_REQUEST_ID_SENTINEL_DAY, clean_id, claim_token, now_iso],
                5.0,
            )
            rows = d1_read(
                _CTRL_SQL_READ_CLAIM_TOKEN.d1_sql,
                [RESUME_REQUEST_ID_ALERT_KEY, RESUME_REQUEST_ID_SENTINEL_DAY, clean_id],
                5.0,
            )
        except Exception as exc:
            # CR r4 Suggestion #3: fail-closed even when live_intake_alert_state_v1 is absent;
            # never fall back to process-local memory for HMAC replay protection.
            raise SubmissionControlConflict("live_resume_request_id_store_unavailable") from exc

        if not rows or str(rows[0].get("token") or "") != claim_token:
            raise SubmissionControlConflict("live_resume_request_id_replayed")

    def check_trial_broker_readiness(
        self,
        rows: list[dict[str, Any]],
        *,
        now: datetime | None = None,
        timeout: float = BROKER_CHECK_TIMEOUT_SECONDS,
    ) -> dict[str, Any]:
        """SA Rulings #2 & #3 + CR r3 F1/F2:
        - Requires BOTH broker holdings AND broker ``open_orders`` (missing/None ``open_orders``
          ALWAYS fails closed; NEVER defaults to ``[]``).
        - First trial start (no prior trial resume): BOTH ``holdings == []`` AND ``open_orders == []``.
        - Resume after pause (prior trial resume exists): MUST pass shared
          ``live_position_alignment.check_broker_ledger_alignment`` (both holdings & open orders).
        - Uses ``persist=False`` so readiness checks perform ZERO writes to ``live_account_observations_v1``.
        """
        from services.live_position_alignment import (
            check_broker_ledger_alignment,
            normalize_broker_holdings,
        )

        current = now or self._now()
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        today_tw = current.astimezone(TW).date().isoformat()
        has_prior = self._has_prior_trial_resume(rows)
        mode = "resume_after_pause" if has_prior else "first_start"

        try:
            raw_state = (
                self._broker_state_reader()
                if self._broker_state_reader is not None
                else _default_read_broker_state(self._env, timeout=timeout)
            )
            if not isinstance(raw_state, Mapping):
                raise RuntimeError("broker_state_empty")
            raw_holdings = raw_state["holdings"] if "holdings" in raw_state else raw_state
            holdings = normalize_broker_holdings(raw_holdings)
            if "open_orders" not in raw_state or raw_state.get("open_orders") is None or not isinstance(raw_state.get("open_orders"), list):
                return {
                    "ok": False,
                    "mode": mode,
                    "reason": "broker_open_orders_unreadable",
                    "holdings_count": len(holdings),
                    "open_orders_count": None,
                    "aligned": False,
                    "can_resume_buys": False,
                    "mismatches": [],
                    "open_order_mismatches": [],
                    "alignment_tool": ALIGNMENT_TOOL_PATH,
                }
            open_orders = list(raw_state["open_orders"])
        except Exception as exc:
            err_reason = (
                "broker_open_orders_unreadable"
                if "open_orders" in str(exc)
                else "broker_holdings_unreadable"
            )
            return {
                "ok": False,
                "mode": mode,
                "reason": err_reason,
                "holdings_count": None,
                "open_orders_count": None,
                "aligned": False,
                "can_resume_buys": False,
                "mismatches": [],
                "open_order_mismatches": [],
                "alignment_tool": ALIGNMENT_TOOL_PATH,
            }

        holdings_count = len(holdings)
        open_orders_count = len(open_orders)
        if not has_prior:
            if holdings_count > 0:
                return {
                    "ok": False,
                    "mode": mode,
                    "reason": "first_trial_start_requires_zero_broker_holdings",
                    "holdings_count": holdings_count,
                    "open_orders_count": open_orders_count,
                    "aligned": False,
                    "can_resume_buys": False,
                    "mismatches": [],
                    "open_order_mismatches": [],
                    "alignment_tool": ALIGNMENT_TOOL_PATH,
                }
            if open_orders_count > 0:
                return {
                    "ok": False,
                    "mode": mode,
                    "reason": "first_trial_start_requires_zero_broker_open_orders",
                    "holdings_count": holdings_count,
                    "open_orders_count": open_orders_count,
                    "aligned": False,
                    "can_resume_buys": False,
                    "mismatches": [],
                    "open_order_mismatches": [],
                    "alignment_tool": ALIGNMENT_TOOL_PATH,
                }
            return {
                "ok": True,
                "mode": mode,
                "reason": None,
                "holdings_count": 0,
                "open_orders_count": 0,
                "aligned": True,
                "can_resume_buys": True,
                "mismatches": [],
                "open_order_mismatches": [],
                "alignment_tool": ALIGNMENT_TOOL_PATH,
            }

        try:
            align_query = (
                self._d1_transports()[0]
                if active_routing_engine("execution", routing=self._routing) == "d1"
                else (lambda _sql, _p=None, _t=5.0: [])
            )
            alignment = check_broker_ledger_alignment(
                align_query,
                holdings,
                broker_open_orders=open_orders,
                today=today_tw,
                now=current,
                timeout=min(timeout, 5.0),
                routing=self._routing,
            )
        except Exception:
            return {
                "ok": False,
                "mode": mode,
                "reason": "broker_ledger_alignment_check_failed",
                "holdings_count": holdings_count,
                "open_orders_count": open_orders_count,
                "aligned": False,
                "can_resume_buys": False,
                "mismatches": [],
                "open_order_mismatches": [],
                "alignment_tool": ALIGNMENT_TOOL_PATH,
            }

        aligned = bool(alignment.get("aligned"))
        can_resume = bool(alignment.get("can_resume_buys"))
        if not aligned or not can_resume:
            return {
                "ok": False,
                "mode": mode,
                "reason": "broker_ledger_alignment_required_before_resume",
                "holdings_count": holdings_count,
                "open_orders_count": open_orders_count,
                "aligned": aligned,
                "can_resume_buys": can_resume,
                "mismatches": list(alignment.get("mismatches") or []),
                "open_order_mismatches": list(alignment.get("open_order_mismatches") or []),
                "unexpected_broker_symbols": list(alignment.get("unexpected_broker_symbols") or []),
                "untrustworthy_symbols": list(alignment.get("untrustworthy_symbols") or []),
                "unreconciled_prior_day_legs": list(alignment.get("unreconciled_prior_day_legs") or []),
                "alignment_tool": ALIGNMENT_TOOL_PATH,
            }
        return {
            "ok": True,
            "mode": mode,
            "reason": None,
            "holdings_count": holdings_count,
            "open_orders_count": open_orders_count,
            "aligned": True,
            "can_resume_buys": True,
            "mismatches": [],
            "open_order_mismatches": [],
            "alignment_tool": ALIGNMENT_TOOL_PATH,
        }

    def _ui_broker_readiness_summary(self, readiness: Mapping[str, Any]) -> dict[str, Any]:
        """Safe UI-facing summary (counts & booleans only — zero symbols/shares/amounts)."""
        reason = readiness.get("reason")
        if readiness.get("ok"):
            message = "券商持股與未完成委託檢查通過"
        elif reason == "first_trial_start_requires_zero_broker_holdings":
            message = f"首次試單前券商既有持股必須為 0 檔（目前 {readiness.get('holdings_count')} 檔）"
        elif reason == "first_trial_start_requires_zero_broker_open_orders":
            message = f"首次試單前券商未完成委託必須為 0 筆（目前 {readiness.get('open_orders_count')} 筆）"
        elif reason == "broker_ledger_alignment_required_before_resume":
            message = (
                "暫停後重開前須先完成券商與系統帳本對齊（目前持股或未完成委託不一致，"
                f"請先執行 {ALIGNMENT_TOOL_PATH}）"
            )
        elif reason == "broker_open_orders_unreadable":
            message = "券商讀不到：無法取得券商未完成委託列表（請確認 Execution Gateway 與券商連線）"
        else:
            message = "券商讀不到：無法連線至券商或查詢逾時（請確認 Execution Gateway 與券商連線）"
        return {
            "ok": bool(readiness.get("ok")),
            "mode": readiness.get("mode"),
            "reason": reason,
            "holdings_count": readiness.get("holdings_count"),
            "open_orders_count": readiness.get("open_orders_count"),
            "aligned": bool(readiness.get("aligned")),
            "can_resume_buys": bool(readiness.get("can_resume_buys")),
            "mismatch_count": len(readiness.get("mismatches") or []),
            "open_order_mismatch_count": len(readiness.get("open_order_mismatches") or []),
            "unreconciled_prior_day_leg_count": len(readiness.get("unreconciled_prior_day_legs") or []),
            "alignment_tool": ALIGNMENT_TOOL_PATH,
            "message": message,
        }

    def trial_broker_check(
        self,
        *,
        timeout: float = BROKER_CHECK_TIMEOUT_SECONDS,
    ) -> dict[str, Any]:
        """CR r3 F2: Dedicated read-only, ZERO-DB-WRITE broker readiness check endpoint backend."""
        now = self._now()
        rows, err = self._read_chain_safe(timeout=min(timeout, DEFAULT_READ_TIMEOUT_SECONDS), max_attempts=1)
        if rows is None:
            return {
                "status": "error",
                "ok": False,
                "mode": None,
                "reason": err or "live_submission_control_unavailable",
                "holdings_count": None,
                "open_orders_count": None,
                "aligned": False,
                "can_resume_buys": False,
                "mismatch_count": 0,
                "open_order_mismatch_count": 0,
                "unreconciled_prior_day_leg_count": 0,
                "alignment_tool": ALIGNMENT_TOOL_PATH,
                "message": "控制紀錄無法讀取，無法執行券商檢查",
            }
        readiness = self.check_trial_broker_readiness(rows, now=now, timeout=timeout)
        summary = self._ui_broker_readiness_summary(readiness)
        return {
            "status": "ok" if summary["ok"] else "blocked",
            **summary,
        }

    def trial_preflight_status(
        self,
        *,
        timeout: float = BROKER_CHECK_TIMEOUT_SECONDS,
    ) -> dict[str, Any]:
        """CR r3 F4: Single read-only controller endpoint for Mac/CLI preflight (zero secrets/auth values/DB writes)."""
        now = self._now()
        rows, err = self._read_chain_safe(timeout=min(timeout, DEFAULT_READ_TIMEOUT_SECONDS), max_attempts=1)
        if rows is None:
            ctrl_ui = self.trial_authorization_ui_status(rows=None, control_read_error=err, already_open=False)
            control_chain_status: dict[str, Any] = {
                "chain_valid": False,
                "reason": err or "live_submission_control_unavailable",
                "chain_length": 0,
                "latest_sequence": None,
                "latest_action": None,
                "latest_created_at": None,
                "has_prior_trial_resume": False,
            }
            broker_summary: dict[str, Any] = {
                "ok": False,
                "mode": None,
                "reason": err or "live_submission_control_unavailable",
                "holdings_count": None,
                "open_orders_count": None,
                "aligned": False,
                "can_resume_buys": False,
                "mismatch_count": 0,
                "open_order_mismatch_count": 0,
                "unreconciled_prior_day_leg_count": 0,
                "alignment_tool": ALIGNMENT_TOOL_PATH,
                "message": "控制紀錄無法讀取",
            }
        else:
            base = self._state_from_rows(rows)
            ctrl_ui = self.trial_authorization_ui_status(rows=rows, already_open=(base.get("status") == OPEN))
            latest = rows[-1]
            control_chain_status = {
                "chain_valid": True,
                "reason": None,
                "chain_length": len(rows),
                "latest_sequence": latest.get("sequence"),
                "latest_action": latest.get("action"),
                "latest_created_at": latest.get("created_at"),
                "has_prior_trial_resume": self._has_prior_trial_resume(rows),
            }
            readiness = self.check_trial_broker_readiness(rows, now=now, timeout=timeout)
            broker_summary = self._ui_broker_readiness_summary(readiness)

        gateway_trial_status: dict[str, Any] | None = None
        try:
            raw_gw = (
                self._gateway_status_reader()
                if self._gateway_status_reader is not None
                else _default_read_gateway_trial_status(self._env, timeout=min(timeout, 5.0))
            )
            if isinstance(raw_gw, Mapping):
                gateway_trial_status = {
                    "trial_enabled": bool(raw_gw.get("trial_enabled")),
                    "valid": bool(raw_gw.get("valid")),
                    "reason": raw_gw.get("reason"),
                    "release_sha_match": bool(raw_gw.get("release_sha_match")),
                    "confirmation_code": raw_gw.get("confirmation_code"),
                    "finlab_live_submit_enabled": raw_gw.get("finlab_live_submit_enabled") is True,
                }
        except Exception:
            gateway_trial_status = None

        return {
            "schema_version": "live-trial-preflight-status-v1",
            "controller_trial_status": ctrl_ui,
            "gateway_trial_status": gateway_trial_status,
            "broker_readiness": broker_summary,
            "control_chain_status": control_chain_status,
            "switches": {
                "LIVE_INTAKE_ENABLED": str(self._env.get("LIVE_INTAKE_ENABLED") or "").strip().lower() in {"1", "true", "yes", "enabled", "on"},
                "LIVE_TRIAL_ENABLED": is_trial_enabled(self._env),
                "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED": str(self._env.get("EXECUTION_GATEWAY_LIVE_RELAY_ENABLED") or "").strip().lower() in {"1", "true", "yes", "enabled", "on"},
                "LIVE_TRIAL_RESUME_WORKER_SECRET_PRESENT": bool(str(self._env.get("LIVE_TRIAL_RESUME_WORKER_SECRET") or "").strip()),
            },
        }

    def trial_authorization_ui_status(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        control_read_error: str | None = None,
        already_open: bool | None = None,
    ) -> dict[str, Any]:
        """Card #964 (W4 + CR r3 F2): Fast, broker-free UI readiness summary for '/bot' status polling.

        NEVER calls the broker or execution gateway (0 broker calls, 0 observation DB writes).
        Broker holdings/open-orders readiness is checked on-demand via ``trial_broker_check()``
        when Wei clicks '開始試單' and re-verified inside ``resume_trial_deployed()``.
        """
        _ = already_open
        now = self._now()
        status = inspect_trial_authorization_status(
            self._env,
            loader=self._trial_authorization_loader,
            service=self._service,
            now=now,
        )
        if not status.get("valid"):
            return status
        try:
            auth, auth_sha = load_trial_authorization(
                self._env,
                loader=self._trial_authorization_loader,
                service=self._service,
                now=now,
            )
            if rows is None:
                if control_read_error is not None:
                    raise RuntimeError(control_read_error)
                rows = self._chain(
                    timeout=UI_STATUS_READ_TIMEOUT_SECONDS,
                    max_attempts=UI_STATUS_MAX_ATTEMPTS,
                )
        except Exception:
            return {
                "trial_enabled": bool(status.get("trial_enabled")),
                "valid": False,
                "release_sha_match": bool(status.get("release_sha_match")),
                "missing_fields": ["控制紀錄無法讀取"],
                "reason": "live_submission_control_unavailable",
                "confirmation_code": None,
                "summary": None,
            }
        if rows[-1]["action"] == "pause" and self._trial_revoked_by_pause(auth, auth_sha, rows):
            return {
                "trial_enabled": True,
                "valid": False,
                "release_sha_match": True,
                "missing_fields": ["需由 Wei 簽發新試單授權（停止後舊授權已撤銷）"],
                "reason": "live_trial_authorization_revoked_by_pause",
                "confirmation_code": None,
                "summary": None,
            }
        return status

    def state_with_trial_ui_status(
        self,
        *,
        timeout: float = UI_STATUS_READ_TIMEOUT_SECONDS,
        max_attempts: int = UI_STATUS_MAX_ATTEMPTS,
    ) -> dict[str, Any]:
        """Single-D1-read UI status combining submission state and trial authorization (ZERO broker calls)."""
        rows, err = self._read_chain_safe(timeout=timeout, max_attempts=max_attempts)
        if rows is None:
            base = {"status": PAUSED, "reason": err, "receipt": None, "durable_pause": False, "policy": POLICY}
            trial_ui = self.trial_authorization_ui_status(rows=None, control_read_error=err, already_open=False)
            return {**base, "trial_authorization": trial_ui}
        base = self._state_from_rows(rows)
        trial_ui = self.trial_authorization_ui_status(
            rows=rows,
            already_open=(base.get("status") == OPEN),
        )
        return {**base, "trial_authorization": trial_ui}

    def resume_trial_deployed(
        self,
        *,
        request_id: str,
        actor: str,
        reason: str,
        confirmation_code: str,
    ) -> dict[str, Any]:
        """Card #964 (W4 + CR r1 F5 + SA #2/#3 + CR r3 F1/F2): Wei admin UI trial start bound to displayed confirmation_code.

        Enforces:
        - First trial start requires broker holdings == 0 AND open_orders == 0 (fail-closed if unreadable).
        - Resume after pause requires shared ``check_broker_ledger_alignment`` (both holdings & open orders).
        - Uses ``persist=False`` read-only broker check with bounded 8s timeout (strictly < Worker 15s timeout).
        """
        if not is_trial_enabled(self._env):
            raise SubmissionControlConflict("live_trial_disabled")
        provided_code = str(confirmation_code or "").strip()
        if not provided_code:
            raise SubmissionControlConflict("trial_authorization_confirmation_code_required")
        now = self._now()
        try:
            auth, auth_sha = load_trial_authorization(
                self._env,
                loader=self._trial_authorization_loader,
                service=self._service,
                now=now,
            )
        except TrialAuthorizationError as exc:
            raise SubmissionControlConflict(exc.reason) from None
        expected_code = trial_authorization_confirmation_code(auth)
        if not hmac.compare_digest(provided_code.encode("utf-8"), expected_code.encode("utf-8")):
            raise SubmissionControlConflict("trial_authorization_confirmation_code_mismatch")

        rows = self._chain()
        existing = self._replay(rows, _text(request_id, 128), "resume")
        if existing is None:
            if rows[-1]["action"] != "pause":
                raise SubmissionControlConflict("live_submission_not_paused")
            if self._trial_revoked_by_pause(auth, auth_sha, rows):
                raise SubmissionControlConflict("live_trial_authorization_revoked_by_pause")
            readiness = self.check_trial_broker_readiness(rows, now=now, timeout=BROKER_CHECK_TIMEOUT_SECONDS)
            if not readiness.get("ok"):
                err_details: dict[str, Any] = {
                    "mode": readiness.get("mode"),
                    "broker_holdings_count": readiness.get("holdings_count"),
                    "broker_open_orders_count": readiness.get("open_orders_count"),
                    "aligned": bool(readiness.get("aligned")),
                    "mismatches": list(readiness.get("mismatches") or []),
                    "open_order_mismatches": list(readiness.get("open_order_mismatches") or []),
                    "alignment_tool": ALIGNMENT_TOOL_PATH,
                }
                if readiness.get("unexpected_broker_symbols"):
                    err_details["unexpected_broker_symbols"] = list(readiness["unexpected_broker_symbols"])
                if readiness.get("untrustworthy_symbols"):
                    err_details["untrustworthy_symbols"] = list(readiness["untrustworthy_symbols"])
                if readiness.get("unreconciled_prior_day_legs"):
                    err_details["unreconciled_prior_day_legs"] = list(readiness["unreconciled_prior_day_legs"])
                raise SubmissionControlConflict(
                    str(readiness.get("reason") or "broker_holdings_unreadable"),
                    details=err_details,
                )

        return self.resume_trial(
            request_id=request_id,
            actor=actor,
            reason=reason,
            trial_authorization_sha256=auth_sha,
        )
