"""
shioaji-proxy — 永豐即時報價 REST Proxy（Cloud Run 部署）

功能：
  - Shioaji SDK 連線永豐，訂閱即時報價
  - 暴露 REST API 給 Cloudflare Worker 呼叫
  - 只做報價查詢，不做下單（無 activate_ca）

Endpoints：
  GET /health              → 連線狀態
  GET /quote/{symbol}      → 單支即時報價
  POST /quotes             → 批次即時報價（body: {"symbols": ["2330","2317"]})
  GET /snapshot/{symbol}   → 最新快照（成交價/量/漲跌）

部署：
  Cloud Run, min-instances=0, 盤中自動啟動
  成本：~$5/月（在 $300 免費額度內）
"""
import hmac
import os
import re
import time
import threading
import math
import json
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeoutError
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone, timedelta
from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException
import sys
from pydantic import BaseModel

# ── 環境變數 ────────────────────────────────────────────────────────────────
API_KEY    = os.environ.get("SHIOAJI_API_KEY", "")
SECRET_KEY = os.environ.get("SHIOAJI_SECRET_KEY", "")
PERSON_ID  = os.environ.get("SHIOAJI_PERSON_ID", "")
ACCOUNT_ID = os.environ.get("SHIOAJI_ACCOUNT_ID", "")
SERVICE_TOKEN = os.environ.get("PROXY_SERVICE_TOKEN", "").strip()  # Worker 驗證用
HEALTH_READ_TOKEN = os.environ.get("PROXY_HEALTH_READ_TOKEN", "").strip()  # 僅限 /health 唯讀監控用
ENVIRONMENT = os.environ.get("ENVIRONMENT", "development").strip().lower()
IS_CLOUD_RUNTIME = bool(
    os.environ.get("K_SERVICE")
    or os.environ.get("K_REVISION")
    or os.environ.get("CLOUD_RUN_JOB")
)
STOP_BREACH_WEBHOOK_URL = os.environ.get("STOP_BREACH_WEBHOOK_URL", "").strip()
STOP_BREACH_WEBHOOK_TOKEN = os.environ.get("STOP_BREACH_WEBHOOK_TOKEN", "").strip()


def _validate_token_separation() -> None:
    if SERVICE_TOKEN and HEALTH_READ_TOKEN and hmac.compare_digest(
        SERVICE_TOKEN.encode("utf-8"),
        HEALTH_READ_TOKEN.encode("utf-8"),
    ):
        if ENVIRONMENT == "production" or IS_CLOUD_RUNTIME:
            raise RuntimeError("PROXY_HEALTH_READ_TOKEN must not equal PROXY_SERVICE_TOKEN")
        print(
            "[Auth] WARNING: PROXY_HEALTH_READ_TOKEN equals PROXY_SERVICE_TOKEN (dev mode only)",
            flush=True,
        )


_validate_token_separation()

# KBAR-NOTRADE-1208: Cloud Run stdout is a pipe, so print() was block-buffered and log times were
# flush times (the 12/07 restart looked like 53 s; stderr shows the Tick subscribe ~0.7 s after start).
try:
    sys.stdout.reconfigure(line_buffering=True)
except Exception:
    pass
_PROCESS_STARTED_MONOTONIC = time.monotonic()


def log_phase(phase: str, **fields) -> None:
    """Startup / shutdown phase timing, seconds since process start."""
    extra = " ".join(f"{k}={v}" for k, v in fields.items())
    print(f"[Phase] {phase} t+{time.monotonic() - _PROCESS_STARTED_MONOTONIC:.3f}s {extra}".rstrip(), flush=True)


# ── 全域狀態 ────────────────────────────────────────────────────────────────
api = None
connected = False
last_ticks: dict[str, dict] = {}   # symbol → latest board-lot tick data
# KBAR-NOTRADE-1208: latest real (non-simtrade) board-lot trade tick per symbol; the volume accounting reads this.
last_trade_ticks: dict[str, dict] = {}
simtrade_ticks_excluded: dict[str, int] = {}
# board#816: odd-lot ticks are stored strictly apart from board-lot ticks so odd-lot orderbook
# verification compares against odd-lot trades only and never pollutes board-lot kbars/quotes/stop latches.
last_odd_ticks: dict[str, dict] = {}
last_odd_trade_ticks: dict[str, dict] = {}
simtrade_odd_ticks_excluded: dict[str, int] = {}
last_bidasks: dict[str, dict] = {}
last_odd_bidasks: dict[str, dict] = {}
# BIDASK-SIMTRADE-1215 (board#648): liveness stores keep every BidAsk callback (including
# simtrade) for heartbeat, watchdog, subscription confirmation and /health; last_bidasks and
# last_odd_bidasks keep non-simtrade BidAsk only for price and orderbook readers.
bidask_events: dict[str, dict] = {}
odd_bidask_events: dict[str, dict] = {}
simtrade_bidasks_excluded: dict[str, int] = {}
minute_bars: dict[str, deque] = defaultdict(lambda: deque(maxlen=360))
bidask_stats: dict[str, dict] = {}
odd_bidask_stats: dict[str, dict] = {}
subscribed: set[str] = set()
# When each board-lot Tick subscription last succeeded (TW ISO time). Streaming minute bars
# only cover ticks after this moment, so a value after 09:00:00 means the opening auction was missed.
tick_subscribed_at: dict[str, str] = {}
TW_TZ = timezone(timedelta(hours=8))
# KBAR-NOTRADE-1208: broker session epoch and generation of each board-lot Tick subscription.
# The generation changes on every new Tick subscribe, reconnect (epoch) and process restart (instance id).
PROCESS_INSTANCE_ID = uuid.uuid4().hex[:12]
PROCESS_STARTED_AT = datetime.now(TW_TZ).isoformat(timespec="milliseconds")
tick_subscription_epoch: dict[str, int] = {}
tick_subscription_generation: dict[str, str] = {}
_tick_subscribe_seq = 0
# KBAR-NOTRADE-1208: bars restored from the bar store after a restart, per symbol (today only).
restored_bar_meta: dict[str, dict] = {}
bidask_subscribed: set[str] = set()
odd_bidask_subscribed: set[str] = set()
odd_tick_subscribed: set[str] = set()
watched_orderbook_symbols: dict[str, float] = {}
watched_odd_orderbook_symbols: dict[str, float] = {}
# board#1025: per-(lot_type, symbol) lifecycle tracking for auto-unsubscribe, concurrent-read protection, and temporary watches.
_watch_expired_at: dict[tuple[str, str], float] = {}
_symbol_last_read_at: dict[tuple[str, str], float] = {}
_symbol_activity_seq: dict[tuple[str, str], int] = {}
_temporary_watch_symbols: set[tuple[str, str]] = set()
# board#1041: holdings synced from Worker with 15-minute TTL (symbol -> expires_at).
# Never logged or exposed by symbol; protects both board_lot and odd_lot streams.
_protected_holdings: dict[str, float] = {}
_watch_cap_alert_sent_at = 0.0
_watch_cap_alert_inflight = False
_watch_cap_alert_pending = 0
_watch_cap_alert_last: dict | None = None
_watch_cap_eviction_count = 0
_unsubscribed_today: dict[str, str] = {}
# (lot_type, "tick"|"bidask", symbol) the broker already stopped: callbacks still queued behind _state_lock are dropped,
# otherwise they refill the cleared caches and the watchdog believes the stream is alive. Cleared before every subscribe.
_unsubscribed_streams: set[tuple[str, str, str]] = set()
_unsubscribe_failed_at: dict[tuple[str, str], float] = {}
UNSUBSCRIBE_RETRY_COOLDOWN_SECONDS = 60.0
_unsubscribe_success_count = 0
_unsubscribe_failure_count = 0
_last_unsubscribe_at: str | None = None
_subscription_warn_alert_date: str | None = None
_subscription_warn_alert_inflight = False
_subscription_warn_alert_count = 0
_subscription_cap_eviction_count = 0
_subscription_capacity_error_count = 0
_last_subscription_alert_at: str | None = None
_last_subscription_alert_type: str | None = None
_last_subscription_alert_delivered: bool | None = None
_last_subscription_alert_error: str | None = None
# alert_type -> what nobody has been told yet; removed only after a 2xx. Exposed (no symbols) on authenticated /health.
_undelivered_alerts: dict[str, dict] = {}
ALERT_RETRY_SECONDS = 60.0
ALERT_UNCONFIGURED_RETRY_SECONDS = 600.0  # no webhook in this process: only a redeploy fixes it
_cap_alert_sent_at = 0.0
_cap_alert_inflight = False
_cap_alert_pending = 0  # rejections not yet covered by a delivered alert
_cap_alert_last: tuple[str, dict] | None = None
CAP_ALERT_INTERVAL_SECONDS = 600.0
# (lot_type, symbol) -> when the 200 cap last pushed it out. Such a symbol may not push out one that is still in
# use, otherwise 101 polled symbols over 100 slots evict each other on every read and every 1m bar is lost.
_cap_evicted_at: dict[tuple[str, str], float] = {}
CAP_EVICTED_COOLDOWN_SECONDS = 1800.0
CAP_EVICTED_VICTIM_IDLE_SECONDS = 600.0
CAP_EVICTION_MAX_ATTEMPTS = 3
UNSUBSCRIBE_MAX_PER_ROUND = 2
UNWATCH_MAX_SYMBOLS = 5


class SubscriptionCapacityError(RuntimeError):
    """Raised when stream_subscription_limit() (200) is full and no non-protected symbol can be evicted."""

    def __init__(
        self,
        *,
        symbol: str,
        lot_type: str,
        total: int,
        needed: int,
        limit: int,
        reason: str,
    ) -> None:
        self.symbol = symbol
        self.lot_type = lot_type
        self.total = total
        self.needed = needed
        self.limit = limit
        self.reason = reason
        super().__init__(
            f"subscription_limit_exceeded: lot_type={lot_type} "
            f"total={total}/{limit} needed={needed} reason={reason}"
        )
subscription_recovery: dict[str, dict] = {}
orderbook_watch_rejections: dict[str, dict] = {}
stop_watches: dict[str, dict] = {}
stop_breaches: dict[str, dict] = {}
# Display-only market tickers (TAIEX / OTC index / TXF near month). Kept apart from
# last_ticks so they never feed execution quotes, heartbeat, minute bars or stop latches.
market_ticks: dict[str, dict] = {}
market_subscriptions: dict[str, dict] = {}
_market_subscribe_thread: threading.Thread | None = None
_market_tickers_disabled_reason: str | None = None  # process-lifetime circuit breaker
_market_last_skip_reason: str | None = None
_market_last_skip_at: str | None = None
_state_lock = threading.RLock()
_session_call_lock = threading.Lock()
_broker_query_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="shioaji-broker-query")
_broker_query_capacity = threading.BoundedSemaphore(1)
_streaming_control_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="shioaji-streaming-control")
_streaming_control_capacity = threading.BoundedSemaphore(1)
_watchdog_stop = threading.Event()
_watchdog_thread: threading.Thread | None = None
_session_epoch = 0
_process_poisoned = False
_process_poison_reason: str | None = None
_process_poisoned_at: str | None = None
_process_exit_scheduled = False
_broker_query_timeout_count = 0
_streaming_control_timeout_count = 0
_streaming_control_inflight = False
_last_streaming_control_timeout_label: str | None = None
_last_streaming_control_timeout_at: str | None = None
_last_reconnect_attempt_at = 0.0
_reconnect_count = 0
_last_reconnect_reason: str | None = None
_last_reconnect_at: str | None = None
_quote_session_up = False
_quote_session_event_code: int | None = None
_quote_session_event_at: str | None = None
_quote_session_event: str | None = None
# F4: Rolling price buffer for momentum confirmation (30 entries ≈ 30 min at 1 tick/min)
_price_buffer: dict[str, deque] = defaultdict(lambda: deque(maxlen=30))
_stop_breach_dispatch_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="stop-breach-dispatch")

TW_SESSION_OPEN_MINUTE = 9 * 60
TW_SESSION_CLOSE_MINUTE = 13 * 60 + 30


def get_tw_now() -> datetime:
    return datetime.now(TW_TZ)


def _regular_session_wall_clock(value: datetime) -> bool:
    minute = value.hour * 60 + value.minute
    return TW_SESSION_OPEN_MINUTE <= minute < TW_SESSION_CLOSE_MINUTE


def _epoch_kbar_datetime(value) -> datetime | None:
    try:
        raw = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(raw) or raw <= 0:
        return None
    magnitude = abs(raw)
    if magnitude >= 1e17:
        seconds = raw / 1_000_000_000
    elif magnitude >= 1e14:
        seconds = raw / 1_000_000
    elif magnitude >= 1e11:
        seconds = raw / 1_000
    else:
        seconds = raw
    try:
        return datetime.fromtimestamp(seconds, timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def _normalize_kbar_datetime(value) -> datetime | None:
    if hasattr(value, "to_pydatetime"):
        value = value.to_pydatetime()
    if not isinstance(value, datetime):
        text = str(value).strip()
        if not text:
            return None
        epoch_dt = _epoch_kbar_datetime(text)
        if epoch_dt is not None:
            value = epoch_dt
        else:
            try:
                value = datetime.fromisoformat(text.replace("Z", "+00:00"))
            except ValueError:
                return None
    dt = value
    if dt.tzinfo is None:
        return dt.replace(tzinfo=TW_TZ)
    tw_dt = dt.astimezone(TW_TZ)
    if _regular_session_wall_clock(dt) and not _regular_session_wall_clock(tw_dt):
        return dt.replace(tzinfo=None).replace(tzinfo=TW_TZ)
    return tw_dt


def orderbook_max_age_ms() -> int:
    try:
        value = int(os.environ.get("SHIOAJI_ORDERBOOK_MAX_AGE_MS", "1500"))
    except ValueError:
        return 1500
    return max(500, min(value, 60_000))


def odd_lot_book_max_age_ms(override: int | None = None) -> int:
    """board#816 Rule ③: single-symbol odd-lot book max age (ms), configurable (default 600s)."""
    if override is not None:
        try:
            value = int(override)
        except (TypeError, ValueError):
            value = 600_000
    else:
        try:
            value = int(os.environ.get("SHIOAJI_ODD_LOT_BOOK_MAX_AGE_MS", "600000"))
        except ValueError:
            value = 600_000
    return max(500, min(value, 1_800_000))


def odd_lot_connection_alive_max_age_ms(override: int | None = None) -> int:
    """board#816 Rule ②: odd-lot stream connection-alive window (ms), configurable (default 60s)."""
    if override is not None:
        try:
            value = int(override)
        except (TypeError, ValueError):
            value = 60_000
    else:
        try:
            value = int(os.environ.get("SHIOAJI_ODD_LOT_CONNECTION_ALIVE_MAX_AGE_MS", "60000"))
        except ValueError:
            value = 60_000
    return max(5_000, min(value, 300_000))


ODD_LOT_SHORT_SOURCE_AGE_MS = 10_000
_TW_TICK_BANDS = (
    (0.0, 10.0, 0.01),
    (10.0, 50.0, 0.05),
    (50.0, 100.0, 0.1),
    (100.0, 500.0, 0.5),
    (500.0, 1000.0, 1.0),
    (1000.0, float("inf"), 5.0),
)


def odd_lot_stale_board_price_max_ticks(override: int | None = None) -> int:
    """board#816 SPEC Supplement #2: max Taiwan stock ticks a fresh board-lot trade may lie
    outside a stale (>10s) odd-lot [bid1, ask1] before execution is blocked. Default 5 ticks
    (calibrated via 12/23-12/24 M1-c replay), configurable in [1, 20]."""
    if override is not None:
        try:
            value = int(override)
        except (TypeError, ValueError):
            value = 5
    else:
        try:
            value = int(os.environ.get("SHIOAJI_ODD_LOT_STALE_BOARD_PRICE_MAX_TICKS", "5"))
        except ValueError:
            value = 5
    return max(1, min(value, 20))


def _tw_price_tick_distance(price_a: float, price_b: float) -> float:
    """Exact tick distance between two positive TW stock prices across Taiwan tick ladder bands."""
    if not (math.isfinite(price_a) and math.isfinite(price_b) and price_a > 0 and price_b > 0):
        return 0.0
    if price_a == price_b:
        return 0.0
    lo, hi = (price_a, price_b) if price_a < price_b else (price_b, price_a)
    ticks = 0.0
    for band_lo, band_hi, step in _TW_TICK_BANDS:
        seg_lo = max(lo, band_lo)
        seg_hi = min(hi, band_hi)
        if seg_hi > seg_lo:
            ticks += (seg_hi - seg_lo) / step
    return ticks


def _odd_lot_book_board_deviation_ticks(board_price: float, bid1: float, ask1: float) -> float:
    """Tick distance from board_price to the nearest edge of [bid1, ask1] (0 when inside)."""
    if bid1 <= board_price <= ask1:
        return 0.0
    if board_price < bid1:
        return _tw_price_tick_distance(board_price, bid1)
    return _tw_price_tick_distance(ask1, board_price)


def _same_session_trade_tick(
    store: dict[str, dict],
    symbol: str,
) -> tuple[float | None, datetime | None, int | None]:
    """Return latest valid same-session, same-TW-day trade tick (price, source_time, age_ms)."""
    now = get_tw_now()
    tick = store.get(symbol) or {}
    if tick.get("session_epoch") != _session_epoch:
        return None, None, None
    tick_source = parse_quote_time(tick.get("timestamp"))
    received_age = tick_age_ms(tick)
    if (
        received_age is None
        or tick_source is None
        or tick_source.date() != now.date()
    ):
        return None, None, None
    source_age_ms = (now - tick_source).total_seconds() * 1000
    if source_age_ms < 0:
        return None, None, None
    try:
        price = float(tick.get("price"))
    except (TypeError, ValueError):
        return None, None, None
    if not math.isfinite(price) or price <= 0:
        return None, None, None
    return price, tick_source, int(max(received_age, source_age_ms))


def _fresh_trade_tick(
    store: dict[str, dict],
    symbol: str,
    max_age_ms: int = 10_000,
) -> tuple[float | None, datetime | None]:
    """Return latest valid same-session, same-TW-day trade tick price/source within max_age_ms."""
    price, tick_source, age_ms = _same_session_trade_tick(store, symbol)
    if price is None or tick_source is None or age_ms is None or age_ms > max_age_ms:
        return None, None
    return price, tick_source


def _eligible_odd_lot_board_trade_tick(
    symbol: str,
    book_source_time: datetime | None,
    *,
    short_window_ms: int = ODD_LOT_SHORT_SOURCE_AGE_MS,
) -> tuple[float | None, datetime | None, int | None]:
    """board#816 SPEC Supplements #1/#2/#4:
    A same-day, same-session board-lot trade tick applies to odd-lot reference pricing and
    stale-book deviation checks whenever:
      1. it is within short_window_ms (10s), OR
      2. it is strictly newer than the odd-lot book's source timestamp (tick_source > book_source_time).
    When the odd-lot book is newer than a >10s board-lot trade, return (None, None, None) so the
    fresher odd-lot book is not overridden by an older trade."""
    price, tick_source, age_ms = _same_session_trade_tick(last_trade_ticks, symbol)
    if price is None or tick_source is None or age_ms is None:
        return None, None, None
    if age_ms <= short_window_ms:
        return price, tick_source, age_ms
    if book_source_time is not None and tick_source > book_source_time:
        return price, tick_source, age_ms
    return None, None, None


def static_book_max_source_age_ms(lot_type: str = "board_lot", odd_lot_max_age_ms: int | None = None) -> int:
    return odd_lot_book_max_age_ms(odd_lot_max_age_ms) if normalize_lot_type(lot_type) == "odd_lot" else 3_000


def orderbook_refresh_wait_seconds() -> float:
    try:
        value = float(os.environ.get("SHIOAJI_ORDERBOOK_REFRESH_WAIT_SECONDS", "2.0"))
    except ValueError:
        return 2.0
    return max(0.1, min(value, 3.0))


def parse_quote_time(value) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        text = str(value).strip()
        if not text:
            return None
        try:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=TW_TZ)
    return dt.astimezone(TW_TZ)


def orderbook_source_time(depth: dict | None) -> datetime | None:
    if not depth:
        return None
    return parse_quote_time(depth.get("timestamp") or depth.get("source_time") or depth.get("updated_at"))


def orderbook_symbol_confirmation_time(depth: dict | None) -> datetime | None:
    if not depth:
        return None
    return parse_quote_time(depth.get("confirmed_at") or depth.get("updated_at") or depth.get("timestamp"))


def quote_stream_heartbeat_age_ms() -> int | None:
    """Age of the newest actual market callback across board-lot and odd-lot streams, excluding ACKs."""
    now = get_tw_now()
    with _state_lock:
        events = [
            *last_ticks.values(),
            *last_odd_ticks.values(),
            *bidask_events.values(),
            *odd_bidask_events.values(),
            *last_bidasks.values(),
            *last_odd_bidasks.values(),
        ]
        times = [(parse_quote_time(item.get("updated_at")), parse_quote_time(item.get("timestamp")))
                 for item in events if item.get("session_epoch") == _session_epoch]
    ages = [(now - received).total_seconds() * 1000 for received, source in times
            if received is not None and source is not None
            and -5_000 <= (received - source).total_seconds() * 1000 <= 10_000]
    fresh_ages = [age for age in ages if age >= 0]
    return int(min(fresh_ages)) if fresh_ages else None


def odd_lot_connection_is_alive(
    heartbeat_age_ms: int | None = None,
    max_age_ms: int | None = None,
) -> bool:
    """board#816 Rule ②: stream alive when quote session is up and any subscribed odd-lot/board-lot
    book or tick callback arrived within odd_lot_connection_alive_max_age_ms()."""
    if not connected or not _quote_session_up or _process_poisoned:
        return False
    hb = quote_stream_heartbeat_age_ms() if heartbeat_age_ms is None else heartbeat_age_ms
    limit = odd_lot_connection_alive_max_age_ms(max_age_ms)
    return hb is not None and 0 <= hb <= limit


def orderbook_effective_confirmation(
    depth: dict | None,
    symbol: str | None = None,
    lot_type: str = "board_lot",
    *,
    odd_lot_max_age_ms: int | None = None,
    odd_lot_connection_alive_ms: int | None = None,
    odd_lot_stale_board_max_ticks: int | None = None,
) -> tuple[datetime | None, str]:
    direct = orderbook_symbol_confirmation_time(depth)
    now = get_tw_now()
    if not depth or not symbol:
        return direct, "stale_symbol_event" if direct else "unconfirmed"

    lot_type = normalize_lot_type(lot_type)
    odd_lot = lot_type == "odd_lot"
    subscription_store = odd_bidask_subscribed if odd_lot else bidask_subscribed
    bid_prices = list(depth.get("bid_prices") or [])
    ask_prices = list(depth.get("ask_prices") or [])
    try:
        session_epoch = int(depth.get("session_epoch") or 0)
    except (TypeError, ValueError):
        session_epoch = 0
    if symbol not in subscription_store or session_epoch != _session_epoch or not _quote_session_up:
        return None, "stale_symbol_event" if direct else "unconfirmed"

    direct_age_ms = (now - direct).total_seconds() * 1000 if direct is not None else None
    source_time = orderbook_source_time(depth)
    source_age_ms = (now - source_time).total_seconds() * 1000 if source_time is not None else None
    max_source_age_ms = static_book_max_source_age_ms(lot_type, odd_lot_max_age_ms)
    if (direct_age_ms is None or direct_age_ms < 0 or source_age_ms is None or source_age_ms < 0
            or source_time.date() != now.date()):
        return None, "stale_symbol_event" if direct else "unconfirmed"
    if odd_lot and (source_age_ms > max_source_age_ms or direct_age_ms > max_source_age_ms):
        return None, "odd_lot_book_max_age_exceeded"
    # board#816 SPEC Supplements #2 & #4: when an odd-lot book is older than 10s and an eligible
    # board-lot trade price (within 10s OR same-day, same-session, newer than the odd-lot book)
    # lies outside [odd_bid1, odd_ask1] by strictly more than X Taiwan stock ticks, reject execution
    # on the stale book (caller uses 503 board_trade_price read-only to evaluate stop-loss / P9).
    if odd_lot and source_age_ms > ODD_LOT_SHORT_SOURCE_AGE_MS and bid_prices and ask_prices:
        board_price, _, _ = _eligible_odd_lot_board_trade_tick(symbol, source_time)
        if board_price is not None:
            max_ticks = odd_lot_stale_board_price_max_ticks(odd_lot_stale_board_max_ticks)
            if _odd_lot_book_board_deviation_ticks(board_price, float(bid_prices[0]), float(ask_prices[0])) > max_ticks + 1e-9:
                return None, "stale_odd_lot_book_deviates_from_board_price"
    if direct_age_ms <= orderbook_max_age_ms() and source_age_ms <= max_source_age_ms:
        return direct, "symbol_event"
    if not bid_prices or not ask_prices:
        return direct, "stale_symbol_event" if direct else "unconfirmed"
    heartbeat_age_ms = quote_stream_heartbeat_age_ms()
    heartbeat_limit_ms = odd_lot_connection_alive_max_age_ms(odd_lot_connection_alive_ms) if odd_lot else 10_000
    if heartbeat_age_ms is None or heartbeat_age_ms > heartbeat_limit_ms:
        return None, "stream_heartbeat_stale"
    # board#816 Rule ①: odd-lot books compare strictly against odd-lot trade ticks, never board-lot ticks.
    trade_tick_store = last_odd_trade_ticks if odd_lot else last_trade_ticks
    tick_max_age_ms = max_source_age_ms if odd_lot else 10_000
    tick = trade_tick_store.get(symbol) or {}
    tick_time = parse_quote_time(tick.get("updated_at"))
    if (tick.get("session_epoch") == _session_epoch and tick_time is not None
            and tick_time > direct and 0 <= (now - tick_time).total_seconds() * 1000 <= tick_max_age_ms):
        try:
            trade_price = float(tick.get("price"))
        except (TypeError, ValueError):
            trade_price = 0
        if trade_price > 0 and (trade_price < bid_prices[0] or trade_price > ask_prices[0]):
            return None, "stream_book_price_disagrees_with_tick"
    return now, "quote_session_static_book"


def orderbook_age_ms(
    depth: dict | None,
    symbol: str | None = None,
    lot_type: str = "board_lot",
    *,
    odd_lot_max_age_ms: int | None = None,
    odd_lot_connection_alive_ms: int | None = None,
    odd_lot_stale_board_max_ticks: int | None = None,
) -> int | None:
    confirmation_time, _ = orderbook_effective_confirmation(
        depth,
        symbol,
        lot_type,
        odd_lot_max_age_ms=odd_lot_max_age_ms,
        odd_lot_connection_alive_ms=odd_lot_connection_alive_ms,
        odd_lot_stale_board_max_ticks=odd_lot_stale_board_max_ticks,
    )
    if confirmation_time is None:
        return None
    return int(max(0, (get_tw_now() - confirmation_time).total_seconds() * 1000))


def orderbook_symbol_confirmation_age_ms(depth: dict | None) -> int | None:
    confirmation_time = orderbook_symbol_confirmation_time(depth)
    if confirmation_time is None:
        return None
    return int(max(0, (get_tw_now() - confirmation_time).total_seconds() * 1000))


def orderbook_source_age_ms(depth: dict | None) -> int | None:
    source_time = orderbook_source_time(depth)
    if source_time is None:
        return None
    return int(max(0, (get_tw_now() - source_time).total_seconds() * 1000))


def orderbook_is_fresh(
    depth: dict | None,
    symbol: str | None = None,
    lot_type: str = "board_lot",
    *,
    odd_lot_max_age_ms: int | None = None,
    odd_lot_connection_alive_ms: int | None = None,
    odd_lot_stale_board_max_ticks: int | None = None,
) -> bool:
    age = orderbook_age_ms(
        depth,
        symbol,
        lot_type,
        odd_lot_max_age_ms=odd_lot_max_age_ms,
        odd_lot_connection_alive_ms=odd_lot_connection_alive_ms,
        odd_lot_stale_board_max_ticks=odd_lot_stale_board_max_ticks,
    )
    return age is not None and age <= orderbook_max_age_ms()


def is_market_hours() -> bool:
    now = get_tw_now()
    if now.weekday() >= 5:  # 週六日
        return False
    hour_min = now.hour * 100 + now.minute
    return 855 <= hour_min <= 1335  # 08:55 ~ 13:35（含盤前盤後緩衝）


# ── Shioaji 連線管理 ────────────────────────────────────────────────────────
def _env_float(name: str, default: float, minimum: float, maximum: float) -> float:
    try:
        value = float(os.environ.get(name, str(default)))
    except ValueError:
        return default
    return max(minimum, min(value, maximum))


def _env_int(name: str, default: int, minimum: int, maximum: int) -> int:
    try:
        value = int(os.environ.get(name, str(default)))
    except ValueError:
        return default
    return max(minimum, min(value, maximum))


def session_call_lock_timeout_seconds() -> float:
    return _env_float("SHIOAJI_SESSION_CALL_LOCK_TIMEOUT_SECONDS", 0.25, 0.05, 2.0)


def broker_query_timeout_seconds() -> float:
    return _env_float("SHIOAJI_BROKER_QUERY_TIMEOUT_SECONDS", 2.0, 0.25, 5.0)


def streaming_control_timeout_seconds() -> float:
    return _env_float("SHIOAJI_STREAMING_CONTROL_TIMEOUT_SECONDS", 12.0, 0.25, 30.0)


def tick_max_age_ms() -> int:
    return _env_int("SHIOAJI_TICK_MAX_AGE_MS", 1500, 500, 60_000)


def tick_age_ms(tick: dict | None) -> int | None:
    if not tick:
        return None
    received_at = parse_quote_time(tick.get("updated_at"))
    if received_at is None:
        return None
    return int(max(0, (get_tw_now() - received_at).total_seconds() * 1000))


def tick_is_fresh(tick: dict | None) -> bool:
    age = tick_age_ms(tick)
    return age is not None and age <= tick_max_age_ms()


def _tick_event_datetime(value) -> datetime:
    dt = parse_quote_time(value)
    return dt if dt is not None else get_tw_now()


def record_stock_tick(symbol: str, tick: dict) -> None:
    """Caller holds _state_lock.
    Board-lot ticks:
      last_ticks keeps every callback for stream liveness only (quote_stream_heartbeat_age_ms,
      _last_symbol_callback, /health cached_ticks).
      last_trade_ticks keeps real (non-simtrade) board-lot trade ticks only and feeds board-lot
      price readers (get_snapshot /quote /quotes /snapshots, board-lot _orderbook_payload,
      board-lot orderbook_effective_confirmation, /trend, /market-risk, /display-quotes, minute
      bars, and volume accounting).
    Odd-lot ticks (board#816):
      last_odd_ticks keeps every odd-lot tick callback for stream liveness only.
      last_odd_trade_ticks keeps real (non-simtrade) odd-lot trade ticks only and feeds odd-lot
      orderbook comparison and odd-lot orderbook last price without touching board-lot stores."""
    odd_lot = bool(tick.get("intraday_odd")) or normalize_lot_type(tick.get("lot_type")) == "odd_lot"
    if ("odd_lot" if odd_lot else "board_lot", "tick", symbol) in _unsubscribed_streams:
        return
    if odd_lot:
        last_odd_ticks[symbol] = tick
        if tick.get("simtrade"):
            simtrade_odd_ticks_excluded[symbol] = simtrade_odd_ticks_excluded.get(symbol, 0) + 1
            return
        last_odd_trade_ticks[symbol] = tick
        return
    last_ticks[symbol] = tick
    if tick.get("simtrade"):
        simtrade_ticks_excluded[symbol] = simtrade_ticks_excluded.get(symbol, 0) + 1
        return
    last_trade_ticks[symbol] = tick
    update_minute_bar(symbol, tick)


def update_minute_bar(symbol: str, tick: dict) -> None:
    price = tick.get("price")
    if price is None or tick.get("simtrade"):
        return
    event_time = _tick_event_datetime(tick.get("timestamp"))
    if not _regular_session_wall_clock(event_time):
        return
    bucket = event_time.replace(second=0, microsecond=0)
    volume = int(tick.get("volume") or 0)
    bars = minute_bars[symbol]
    if bars and bars[-1]["ts"] == bucket.isoformat():
        bar = bars[-1]
        bar["high"] = max(float(bar["high"]), float(price))
        bar["low"] = min(float(bar["low"]), float(price))
        bar["close"] = float(price)
        bar["volume"] = int(bar.get("volume") or 0) + volume
        bar["last_event_at"] = tick.get("updated_at")
        bar["session_epoch"] = tick.get("session_epoch")
        return
    completed_previous = bool(bars)
    bars.append({
        "ts": bucket.isoformat(),
        "open": float(price),
        "high": float(price),
        "low": float(price),
        "close": float(price),
        "volume": volume,
        "last_event_at": tick.get("updated_at"),
        "session_epoch": tick.get("session_epoch"),
        "source": "streaming_tick_accumulator",
    })
    if completed_previous:
        mark_bar_store_dirty(symbol)


def _int_or_none(value) -> int | None:
    try:
        return None if value is None else int(value)
    except (TypeError, ValueError):
        return None


def stream_live_max_age_seconds() -> float:
    return _env_float("SHIOAJI_STREAM_LIVE_MAX_AGE_SECONDS", 60.0, 5.0, 600.0)


def _aware_iso(value) -> str | None:
    """Shioaji tick datetimes are naive TW local time; expose them with +08:00."""
    dt = parse_quote_time(value)
    return dt.isoformat() if dt is not None else None


def record_stock_bidask(symbol: str, depth: dict, lot_type: str = "board_lot") -> None:
    """Caller holds _state_lock.
    bidask_events / odd_bidask_events keep every BidAsk callback (including simtrade) for stream
    liveness only (quote_stream_heartbeat_age_ms, _last_symbol_callback, _watchdog_once,
    _market_subscription_block_reason, orderbook_health_summary).
    last_bidasks / last_odd_bidasks keep non-simtrade BidAsk only and feed every price and
    orderbook reader (_orderbook_payload, /orderbooks, _wait_for_fresh_orderbook)."""
    normalized_lot_type = normalize_lot_type(lot_type)
    if (normalized_lot_type, "bidask", symbol) in _unsubscribed_streams:
        return
    _bidask_liveness_store(normalized_lot_type)[symbol] = depth
    if depth.get("simtrade"):
        key = f"{normalized_lot_type}:{symbol}"
        simtrade_bidasks_excluded[key] = simtrade_bidasks_excluded.get(key, 0) + 1
        return
    _depth_store(normalized_lot_type)[symbol] = depth


def _last_symbol_callback(symbol: str) -> tuple[datetime | None, int | None]:
    """Latest Tick or board-lot BidAsk receive time for the symbol and its epoch (caller holds _state_lock)."""
    best: tuple[datetime | None, int | None] = (None, None)
    for entry in (last_ticks.get(symbol), bidask_events.get(symbol), last_bidasks.get(symbol)):
        if not entry:
            continue
        received = parse_quote_time(entry.get("updated_at"))
        if received is not None and (best[0] is None or received > best[0]):
            best = (received, _int_or_none(entry.get("session_epoch")))
    return best


def streaming_kbars_snapshot(symbol: str, start: str, end: str, limit: int) -> tuple[list[dict], dict]:
    """Completed bars plus Tick-stream continuity evidence, read under one lock.

    `pending_volume` is the volume of in-range bars not yet completed, so a reader can check
    sum(completed volume) + pending_volume == last_tick_total_volume against the same snapshot.
    """
    now = get_tw_now()
    now_bucket = now.replace(second=0, microsecond=0)
    with _state_lock:
        rows = [dict(row) for row in minute_bars.get(symbol, ())]
        last_tick = dict(last_trade_ticks.get(symbol) or {})
        last_callback_at, last_callback_epoch = _last_symbol_callback(symbol)
        simtrade_excluded = simtrade_ticks_excluded.get(symbol, 0)
        continuity = {
            "snapshot_at": now.isoformat(timespec="milliseconds"),
            # Bars starting at/after this minute are in-progress (counted in pending_volume, not returned).
            "completed_before": now_bucket.isoformat(),
            "subscribed_at": tick_subscribed_at.get(symbol),
            "subscription_epoch": tick_subscription_epoch.get(symbol),
            "subscription_generation": tick_subscription_generation.get(symbol),
            "session_epoch": _session_epoch,
            "process_instance": PROCESS_INSTANCE_ID,
            # Per-symbol: the Tick subscription exists and this symbol had a Tick or board-lot BidAsk
            # callback in the current epoch within stream_live_max_age_seconds().
            "stream_live": bool(
                connected and _quote_session_up and not _process_poisoned and symbol in subscribed
                and last_callback_at is not None and last_callback_epoch == _session_epoch
                and (now - last_callback_at).total_seconds() <= stream_live_max_age_seconds()
            ),
            # Receive time of the latest Tick/board-lot BidAsk callback for this symbol: proof the stream
            # was still delivering after a given minute even when nothing traded.
            "last_callback_at": last_callback_at.isoformat(timespec="milliseconds") if last_callback_at else None,
            "last_callback_epoch": last_callback_epoch,
            "last_tick_total_volume": _int_or_none(last_tick.get("total_volume")),
            "last_tick_ts": _aware_iso(last_tick.get("timestamp")),
            "last_tick_epoch": _int_or_none(last_tick.get("session_epoch")),
            "simtrade_ticks_excluded": simtrade_excluded,
            # Bars restored from the bar store after a restart (rows carry "restored": true).
            "restored": (dict(restored_bar_meta[symbol])
                         if start <= str((restored_bar_meta.get(symbol) or {}).get("trade_date") or "") <= end
                         else None),
        }
    completed = []
    pending_volume = 0
    pending_bars = 0
    for row in rows:
        dt = parse_quote_time(row.get("ts"))
        if dt is None:
            continue
        trade_date = dt.date().isoformat()
        if not start <= trade_date <= end:
            continue
        if dt >= now_bucket:
            pending_volume += int(row.get("volume") or 0)
            pending_bars += 1
            continue
        completed.append({**row, "completed": True})
    capped = completed[-max(1, min(int(limit), 5000)):]
    continuity["pending_volume"] = pending_volume
    continuity["pending_bars"] = pending_bars
    continuity["truncated_bars"] = len(completed) - len(capped)
    return capped, continuity


def completed_streaming_bars(symbol: str, start: str, end: str, limit: int) -> list[dict]:
    return streaming_kbars_snapshot(symbol, start, end, limit)[0]


# ── KBAR-NOTRADE-1208: streaming bar store (one object per symbol per day) ───────
# Off unless PROXY_BAR_STORE_BUCKET is set. Writes run on one background thread (coalesced per
# symbol) and never block the tick handler; failures are logged and ignored. Reads happen once per
# symbol per day per process, right before its Tick subscription, and fall back to an empty cache.
BAR_STORE_SCHEMA = "proxy-streaming-bars-v1"


def bar_store_bucket() -> str:
    return os.environ.get("PROXY_BAR_STORE_BUCKET", "").strip()


def bar_store_prefix() -> str:
    return os.environ.get("PROXY_BAR_STORE_PREFIX", "proxy-streaming-bars").strip().strip("/")


def bar_store_object_name(trade_date: str, symbol: str) -> str:
    return f"{bar_store_prefix()}/{trade_date}/{symbol}.json"


class GcsJsonBarStore:
    """Minimal GCS JSON API client using the Cloud Run metadata token (no extra dependency)."""

    _METADATA_TOKEN_URL = (
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"
    )

    def __init__(self, bucket: str, timeout: float = 3.0):
        self.bucket = bucket
        self.timeout = timeout
        self._token: str | None = None
        self._token_expires = 0.0

    def _auth(self) -> str:
        if self._token is None or time.time() >= self._token_expires:
            req = urllib.request.Request(self._METADATA_TOKEN_URL, headers={"Metadata-Flavor": "Google"})
            with urllib.request.urlopen(req, timeout=self.timeout) as res:
                payload = json.loads(res.read().decode("utf-8"))
            self._token = str(payload["access_token"])
            self._token_expires = time.time() + max(60.0, float(payload.get("expires_in") or 300) - 60.0)
        return self._token

    def write(self, name: str, text: str, if_generation_match: int | None = None) -> int | None:
        """Upload; returns the new object generation. if_generation_match=0 means create-only."""
        from urllib.parse import quote
        import urllib.error
        url = (f"https://storage.googleapis.com/upload/storage/v1/b/{quote(self.bucket, safe='')}/o"
               f"?uploadType=media&name={quote(name, safe='')}")
        if if_generation_match is not None:
            url += f"&ifGenerationMatch={int(if_generation_match)}"
        req = urllib.request.Request(url, data=text.encode("utf-8"), method="POST", headers={
            "Authorization": f"Bearer {self._auth()}", "Content-Type": "application/json",
        })
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as res:
                meta = json.loads(res.read().decode("utf-8") or "{}")
        except urllib.error.HTTPError as exc:
            if exc.code == 412:
                raise BarStorePreconditionFailed(name) from exc
            raise
        return _int_or_none(meta.get("generation"))

    def read(self, name: str) -> tuple[str | None, int | None]:
        """Returns (text, generation), or (None, None) when the object does not exist."""
        from urllib.parse import quote
        import urllib.error
        url = (f"https://storage.googleapis.com/storage/v1/b/{quote(self.bucket, safe='')}/o/"
               f"{quote(name, safe='')}?alt=media")
        req = urllib.request.Request(url, headers={"Authorization": f"Bearer {self._auth()}"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as res:
                return res.read().decode("utf-8"), _int_or_none(res.headers.get("x-goog-generation"))
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None, None
            raise


class BarStorePreconditionFailed(Exception):
    """Another writer (a newer instance) changed the object since this process last wrote or read it."""


class _BarStoreRetryConflict(Exception):
    """Retry after a 412 precondition check hit another 412 race; re-queue symbol as dirty."""


_bar_store_client = None  # tests inject a fake with write(name, text) / read(name)
_bar_store_lock = threading.Lock()
_bar_store_dirty: set[str] = set()
_bar_store_wakeup = threading.Event()
_bar_store_thread: threading.Thread | None = None
bar_store_stats: dict[str, object] = {"writes": 0, "write_failures": 0, "last_write_error": None,
                                      "restores": 0, "read_failures": 0, "last_read_error": None,
                                      "superseded_skips": 0, "precondition_retries": 0}
# Object generation this process last wrote or read, per object name (for GCS ifGenerationMatch).
_bar_store_generations: dict[str, int] = {}
# Object names proven to be owned by a newer instance during normal runtime; skipped without network I/O.
_bar_store_superseded: set[str] = set()


def bar_store_client():
    global _bar_store_client
    bucket = bar_store_bucket()
    if not bucket:
        return None
    if _bar_store_client is None:
        _bar_store_client = GcsJsonBarStore(bucket)
    return _bar_store_client


def mark_bar_store_dirty(symbol: str) -> None:
    """Called from the tick handler: O(1), no I/O."""
    global _bar_store_thread
    if not bar_store_bucket():
        return
    with _bar_store_lock:
        _bar_store_dirty.add(symbol)
        if _bar_store_thread is None or not _bar_store_thread.is_alive():
            _bar_store_thread = threading.Thread(target=_bar_store_writer_loop, name="bar-store-writer", daemon=True)
            _bar_store_thread.start()
    _bar_store_wakeup.set()


def bar_store_payload(symbol: str) -> dict | None:
    """Today's completed bars plus the cumulative volume they should add up to, read under one lock."""
    now = get_tw_now()
    now_bucket = now.replace(second=0, microsecond=0)
    trade_date = now.date().isoformat()
    with _state_lock:
        rows = [dict(row) for row in minute_bars.get(symbol, ())]
        last_tick = dict(last_trade_ticks.get(symbol) or {})
        restored = dict(restored_bar_meta.get(symbol) or {})
        subscribed_at = tick_subscribed_at.get(symbol)
        generation = tick_subscription_generation.get(symbol)
        epoch = _session_epoch
    completed, in_progress_volume = [], 0
    for row in rows:
        dt = parse_quote_time(row.get("ts"))
        if dt is None or dt.date().isoformat() != trade_date:
            continue
        if dt >= now_bucket:
            in_progress_volume += int(row.get("volume") or 0)
        else:
            completed.append(row)
    if not completed:
        return None
    tick_dt = parse_quote_time(last_tick.get("timestamp"))
    total = _int_or_none(last_tick.get("total_volume"))
    if tick_dt is not None and tick_dt.date().isoformat() == trade_date and total is not None:
        total_through = total - in_progress_volume
    else:
        total_through = _int_or_none(restored.get("total_volume_through"))
    return {
        "schema": BAR_STORE_SCHEMA,
        "symbol": symbol,
        "trade_date": trade_date,
        "written_at": now.isoformat(timespec="milliseconds"),
        "completed_before": now_bucket.isoformat(),
        "bars": completed,
        # Exchange cumulative volume through the last completed bar (the in-progress minute excluded).
        "total_volume_through": total_through,
        "process_instance": PROCESS_INSTANCE_ID,
        "process_started_at": PROCESS_STARTED_AT,
        "session_epoch": epoch,
        "subscription_generation": generation,
        "subscribed_at": subscribed_at,
        # First subscription of the restore chain: a restored process keeps its predecessor's start.
        "origin_subscribed_at": restored.get("origin_subscribed_at") or subscribed_at,
    }


BAR_STORE_SYMBOLS_KEY = "_symbols"
BAR_STORE_RESTORE_FROM_MINUTE = 9 * 60 + 1  # before 09:01 there is nothing of today's session to restore


def _bar_store_record_failure(kind: str, label: str, exc: Exception) -> None:
    del label  # Never log stock symbols or object filenames carrying symbols (board#1041)
    with _bar_store_lock:
        bar_store_stats[f"{kind}_failures"] = int(bar_store_stats[f"{kind}_failures"]) + 1
        bar_store_stats[f"last_{kind}_error"] = type(exc).__name__
    print(f"[BarStore] {kind} failed: error={type(exc).__name__}", flush=True)


def _bar_store_owner_decision(text: str | None) -> str:
    """Classify the current bar-store object owner on 412:
    'absent' (retry with gen 0), 'self' (same instance), 'older' (safe to take over),
    or 'newer' (newer instance, missing process_started_at, or unparseable -> skip)."""
    if not text:
        return "absent"
    try:
        existing = json.loads(text)
    except Exception:
        return "newer"
    if not isinstance(existing, dict):
        return "newer"
    owner_instance = str(existing.get("process_instance") or "").strip()
    if owner_instance and owner_instance == PROCESS_INSTANCE_ID:
        return "self"
    owner_started_at = parse_quote_time(existing.get("process_started_at"))
    self_started_at = parse_quote_time(PROCESS_STARTED_AT)
    if owner_started_at is None or self_started_at is None:
        return "newer"
    if owner_started_at < self_started_at:
        return "older"
    if owner_started_at == self_started_at and owner_instance and owner_instance < PROCESS_INSTANCE_ID:
        return "older"
    return "newer"


def _bar_store_write(name: str, payload: dict, timeout: float | None = None, guarded: bool = False) -> None:
    """Write payload with GCS ifGenerationMatch precondition (0 = only if absent).
    On 412, read back under the same timeout: retry once if absent, owned by self, or owned by an
    older instance; otherwise treat as superseded by a newer instance."""
    client = bar_store_client()
    text = json.dumps(payload, separators=(",", ":"))
    with _bar_store_lock:
        precondition = _bar_store_generations.get(name, 0)
    previous = getattr(client, "timeout", None)
    if timeout is not None and previous is not None:
        client.timeout = max(0.2, min(previous, timeout))
    try:
        try:
            generation = client.write(name, text, if_generation_match=precondition)
        except BarStorePreconditionFailed:
            existing_text, existing_gen = client.read(name)
            decision = _bar_store_owner_decision(existing_text)
            if decision == "newer":
                if not guarded:
                    with _bar_store_lock:
                        _bar_store_superseded.add(name)
                raise
            retry_precondition = 0 if decision == "absent" else (existing_gen if existing_gen is not None else 0)
            if existing_gen is not None:
                with _bar_store_lock:
                    _bar_store_generations[name] = existing_gen
            try:
                generation = client.write(name, text, if_generation_match=retry_precondition)
            except BarStorePreconditionFailed as retry_exc:
                raise _BarStoreRetryConflict(name) from retry_exc
    finally:
        if timeout is not None and previous is not None:
            client.timeout = previous
    if generation is not None:
        with _bar_store_lock:
            _bar_store_generations[name] = generation


def watch_list_payload() -> dict | None:
    """Current board/odd-lot watch entries with their absolute expiry (epoch seconds), not the day's subscriptions."""
    now = time.time()
    with _state_lock:
        watch = {
            "board_lot": {
                sym: exp for sym, exp in watched_orderbook_symbols.items()
                if exp > now and ("board_lot", sym) not in _temporary_watch_symbols
            },
            "odd_lot": {
                sym: exp for sym, exp in watched_odd_orderbook_symbols.items()
                if exp > now and ("odd_lot", sym) not in _temporary_watch_symbols
            },
        }
    if not watch["board_lot"] and not watch["odd_lot"]:
        return None
    return {
        "schema": BAR_STORE_SCHEMA,
        "trade_date": get_tw_now().date().isoformat(),
        "written_at": get_tw_now().isoformat(timespec="milliseconds"),
        "process_instance": PROCESS_INSTANCE_ID,
        "process_started_at": PROCESS_STARTED_AT,
        "watch": watch,
    }


def persist_symbol_bars(symbol: str, timeout: float | None = None, guarded: bool = False) -> bool:
    client = bar_store_client()
    if client is None:
        return False
    key = BAR_STORE_SYMBOLS_KEY if symbol == BAR_STORE_SYMBOLS_KEY else symbol
    name = bar_store_object_name(get_tw_now().date().isoformat(), key)
    with _bar_store_lock:
        if name in _bar_store_superseded:
            return False
    try:
        if symbol == BAR_STORE_SYMBOLS_KEY:
            payload = watch_list_payload()
            if payload is None:
                return False
            name = bar_store_object_name(payload["trade_date"], BAR_STORE_SYMBOLS_KEY)
        else:
            payload = bar_store_payload(symbol)
            if payload is None:
                return False
            name = bar_store_object_name(payload["trade_date"], symbol)
        with _bar_store_lock:
            if name in _bar_store_superseded:
                return False
        _bar_store_write(name, payload, timeout, guarded)
        with _bar_store_lock:
            bar_store_stats["writes"] = int(bar_store_stats["writes"]) + 1
        return True
    except BarStorePreconditionFailed:
        with _bar_store_lock:
            bar_store_stats["superseded_skips"] = int(bar_store_stats["superseded_skips"]) + 1
        print("[BarStore] skip: object owned by a newer instance", flush=True)
        return False
    except _BarStoreRetryConflict:
        with _bar_store_lock:
            bar_store_stats["precondition_retries"] = int(bar_store_stats["precondition_retries"]) + 1
            _bar_store_dirty.add(symbol)
        print("[BarStore] retry conflict, re-queued", flush=True)
        return False
    except Exception as exc:  # never let persistence break streaming
        _bar_store_record_failure("write", symbol, exc)
        with _bar_store_lock:
            _bar_store_dirty.add(symbol)
        return False


def flush_bar_store_once() -> int:
    with _bar_store_lock:
        symbols = sorted(_bar_store_dirty)
        _bar_store_dirty.clear()
    return sum(1 for symbol in symbols if persist_symbol_bars(symbol))


def flush_bar_store_for_shutdown(total_timeout: float = 5.0, request_timeout: float = 2.0) -> dict:
    """SIGTERM (Cloud Run allows 10 s; runs after logout): write every symbol with today's bars, synchronously,
    within total_timeout, each request capped at request_timeout, guarded against overwriting a newer instance."""
    if bar_store_client() is None:
        return {"enabled": False}
    deadline = time.monotonic() + max(0.5, total_timeout)
    trade_date = get_tw_now().date().isoformat()
    with _state_lock:
        symbols = sorted(sym for sym in list(minute_bars) if _has_bars_on(sym, trade_date))
    with _bar_store_lock:
        _bar_store_dirty.clear()
    written, skipped = 0, []
    for symbol in [*symbols, BAR_STORE_SYMBOLS_KEY]:
        remaining = deadline - time.monotonic()
        if remaining <= 0.2:
            skipped.append(symbol)
            continue
        if persist_symbol_bars(symbol, timeout=min(request_timeout, remaining), guarded=True):
            written += 1
    result = {"enabled": True, "written": written, "symbols": len(symbols) + 1, "skipped": skipped}
    log_phase("shutdown_bar_store_flush", **{k: v for k, v in result.items() if k != "enabled"})
    return result


def _bar_store_writer_loop() -> None:
    while True:
        _bar_store_wakeup.wait(timeout=30)
        _bar_store_wakeup.clear()
        flush_bar_store_once()


def _has_bars_on(symbol: str, trade_date: str) -> bool:
    for row in minute_bars.get(symbol, ()):
        dt = parse_quote_time(row.get("ts"))
        if dt is not None and dt.date().isoformat() == trade_date:
            return True
    return False


def restore_symbol_bars_async(symbol: str) -> bool:
    """Restore on a daemon thread after the Tick subscription; skipped before 09:01 or when the store is off."""
    now = get_tw_now()
    if bar_store_client() is None or now.hour * 60 + now.minute < BAR_STORE_RESTORE_FROM_MINUTE:
        return False
    threading.Thread(target=restore_symbol_bars, args=(symbol,), name=f"bar-store-restore-{symbol}", daemon=True).start()
    return True


def restore_symbol_bars(symbol: str) -> bool:
    """Merge today's persisted bars that precede every in-memory bar. Any failure keeps today's behavior."""
    client = bar_store_client()
    if client is None:
        return False
    trade_date = get_tw_now().date().isoformat()
    with _state_lock:
        if _unsubscribed_today.get(symbol) == trade_date:
            return False
        meta = restored_bar_meta.get(symbol)
        if meta and meta.get("trade_date") == trade_date:
            return False
        # Same-process resubscribe (reconnect): memory already holds the earlier minutes; no GCS read.
        sub_dt = parse_quote_time(tick_subscribed_at.get(symbol)) or get_tw_now()
        sub_minute = sub_dt.replace(second=0, microsecond=0)
        if any((dt := parse_quote_time(r.get("ts"))) is not None and dt.date().isoformat() == trade_date
               and dt < sub_minute for r in minute_bars.get(symbol, ())):
            return False
    try:
        name = bar_store_object_name(trade_date, symbol)
        text, generation = client.read(name)
        if generation is not None:
            with _bar_store_lock:
                _bar_store_generations[name] = generation
        if not text:
            return False
        payload = json.loads(text)
        if payload.get("schema") != BAR_STORE_SCHEMA or payload.get("trade_date") != trade_date \
                or payload.get("symbol") != symbol:
            raise ValueError("bar_store_payload_mismatch")
        restored_until = parse_quote_time(payload.get("completed_before"))
        if restored_until is None:
            raise ValueError("bar_store_payload_no_boundary")
        rows = []
        for row in payload.get("bars") or []:
            dt = parse_quote_time(row.get("ts"))
            if dt is None or dt.date().isoformat() != trade_date or dt >= restored_until:
                continue
            rows.append({**row, "source": "streaming_bar_store_restored", "restored": True})
        if not rows:
            return False
    except Exception as exc:
        _bar_store_record_failure("read", symbol, exc)
        return False
    with _state_lock:
        if restored_bar_meta.get(symbol, {}).get("trade_date") == trade_date:
            return False
        existing = list(minute_bars.get(symbol, ()))
        today_live = [r for r in existing if (parse_quote_time(r.get("ts")) or restored_until).date().isoformat() == trade_date]
        first_live = min((parse_quote_time(r.get("ts")) for r in today_live), default=None)
        # Only minutes strictly before the first bar this process built: restored and live never share a minute.
        boundary = min(restored_until, first_live) if first_live is not None else restored_until
        keep = [r for r in rows if parse_quote_time(r.get("ts")) < boundary]
        if not keep:
            return False
        others = [r for r in existing if r not in today_live]
        merged = others + sorted(keep, key=lambda r: r["ts"]) + today_live
        bars = minute_bars[symbol]
        bars.clear()
        bars.extend(merged)
        restored_bar_meta[symbol] = {
            "trade_date": trade_date,
            "restored_until": boundary.isoformat(),
            "bars": len(keep),
            # Exchange volume through restored_until, valid only when nothing was cut at the boundary.
            "total_volume_through": (_int_or_none(payload.get("total_volume_through"))
                                     if boundary == restored_until else None),
            "origin_subscribed_at": payload.get("origin_subscribed_at"),
            "source_process_instance": payload.get("process_instance"),
            "source_session_epoch": _int_or_none(payload.get("session_epoch")),
        }
    with _bar_store_lock:
        bar_store_stats["restores"] = int(bar_store_stats["restores"]) + 1
    print(f"[BarStore] restored {len(keep)} bars until {boundary.isoformat()}", flush=True)
    return True


def resubscribe_from_bar_store(trade_date: str | None = None) -> list[str]:
    """After a restart, re-watch the previous instance's still-valid watch entries at their original expiry and
    subscribe them at once, without waiting for the Worker to ask again. Daemon thread; failures keep today's behavior."""
    client = bar_store_client()
    if client is None:
        return []
    trade_date = trade_date or get_tw_now().date().isoformat()
    name = bar_store_object_name(trade_date, BAR_STORE_SYMBOLS_KEY)
    try:
        text, generation = client.read(name)
        payload = json.loads(text) if text else {}
        if generation is not None:
            with _bar_store_lock:
                _bar_store_generations[name] = generation
    except Exception as exc:
        _bar_store_record_failure("read", BAR_STORE_SYMBOLS_KEY, exc)
        return []
    now = time.time()
    resumed: list[str] = []
    for lot_type in ("board_lot", "odd_lot"):
        for symbol, expires_at in sorted(((payload.get("watch") or {}).get(lot_type) or {}).items()):
            remaining = float(expires_at or 0) - now
            if remaining <= 0:
                continue
            symbol = str(symbol).upper()
            # ttl = remaining keeps the original expiry (watch_orderbook_symbols takes max(existing, now + ttl)).
            if symbol in watch_orderbook_symbols([symbol], ttl_seconds=remaining, lot_type=lot_type):
                resumed.append(f"{lot_type}:{symbol}")
                recover_orderbook_symbol_async(symbol, "bar_store_resubscribe", lot_type)
    if resumed:
        log_phase("bar_store_resubscribe", entries=len(resumed))
    return resumed


def market_risk_proxy_symbol() -> str:
    return os.environ.get("SHIOAJI_MARKET_RISK_SYMBOL", "0050").strip().upper() or "0050"


def _terminate_poisoned_process() -> None:
    os._exit(70)


def poison_process(reason: str, *, exit_delay_seconds: float = 0.25) -> None:
    """Fail the whole broker owner after an uninterruptible SDK call times out.

    Python cannot safely cancel a running Shioaji SDK thread. Keeping the
    process alive would leave the single broker session lock/executor occupied
    forever, so Cloud Run must replace the poisoned instance.
    """
    global connected, _process_poisoned, _process_poison_reason
    global _process_poisoned_at, _process_exit_scheduled
    with _state_lock:
        if _process_poisoned:
            return
        _process_poisoned = True
        _process_poison_reason = reason
        _process_poisoned_at = get_tw_now().isoformat()
        connected = False
        if _process_exit_scheduled:
            return
        _process_exit_scheduled = True
    print(f"[Shioaji] Process poisoned; requesting replacement: {reason}", flush=True)
    timer = threading.Timer(max(0.0, exit_delay_seconds), _terminate_poisoned_process)
    timer.daemon = True
    timer.start()


def run_broker_query(callable_, label: str):
    """Run one blocking request-type SDK call with bounded queueing and fail-fast timeout."""
    global _broker_query_timeout_count
    if _process_poisoned:
        print(f"[Shioaji] Broker process poisoned; reject: {label}")
        return None
    if not _broker_query_capacity.acquire(blocking=False):
        print(f"[Shioaji] Broker query busy; reject: {label}")
        return None

    def invoke():
        if not _session_call_lock.acquire(timeout=session_call_lock_timeout_seconds()):
            return None
        try:
            return callable_()
        finally:
            _session_call_lock.release()

    future = _broker_query_executor.submit(invoke)
    future.add_done_callback(lambda _future: _broker_query_capacity.release())
    try:
        return future.result(timeout=broker_query_timeout_seconds())
    except FutureTimeoutError:
        _broker_query_timeout_count += 1
        future.cancel()
        print(f"[Shioaji] Broker query timeout: {label}", flush=True)
        poison_process(f"broker_query_timeout:{label}")
        return None


def streaming_control_busy() -> bool:
    with _state_lock:
        return _streaming_control_inflight


def run_streaming_control(callable_, label: str):
    """Serialize streaming subscribe operations without poisoning the broker owner.

    Shioaji subscribe can legitimately take longer than request-style snapshot
    calls while the quote channel is warming. A timed-out subscribe remains the
    owner of this lane until it actually returns; watchdog recovery must not
    start another session operation meanwhile.
    """
    global _streaming_control_inflight, _streaming_control_timeout_count
    global _last_streaming_control_timeout_label, _last_streaming_control_timeout_at
    if _process_poisoned:
        return None
    if not _streaming_control_capacity.acquire(blocking=False):
        print(f"[Shioaji] Streaming control busy; defer: {label}")
        return None

    with _state_lock:
        _streaming_control_inflight = True

    def invoke():
        if not _session_call_lock.acquire(timeout=session_call_lock_timeout_seconds()):
            return None
        try:
            return callable_()
        finally:
            _session_call_lock.release()

    def release_lane(_future) -> None:
        global _streaming_control_inflight
        with _state_lock:
            _streaming_control_inflight = False
        _streaming_control_capacity.release()

    future = _streaming_control_executor.submit(invoke)
    future.add_done_callback(release_lane)
    try:
        return future.result(timeout=streaming_control_timeout_seconds())
    except FutureTimeoutError:
        with _state_lock:
            _streaming_control_timeout_count += 1
            _last_streaming_control_timeout_label = label
            _last_streaming_control_timeout_at = get_tw_now().isoformat()
        print(f"[Shioaji] Streaming control still pending after timeout: {label}", flush=True)
        return None


def normalize_lot_type(value: str | None) -> str:
    return "odd_lot" if str(value or "").strip().lower() in {"odd", "odd_lot", "intraday_odd"} else "board_lot"


def _depth_store(lot_type: str) -> dict[str, dict]:
    return last_odd_bidasks if normalize_lot_type(lot_type) == "odd_lot" else last_bidasks


def _bidask_liveness_store(lot_type: str) -> dict[str, dict]:
    return odd_bidask_events if normalize_lot_type(lot_type) == "odd_lot" else bidask_events


def _liveness_bidask_entry(symbol: str, lot_type: str = "board_lot") -> dict | None:
    normalized_lot_type = normalize_lot_type(lot_type)
    return _bidask_liveness_store(normalized_lot_type).get(symbol) or _depth_store(normalized_lot_type).get(symbol)


def simtrade_bidask_excluded_count(symbol: str, lot_type: str = "board_lot") -> int:
    key = f"{normalize_lot_type(lot_type)}:{symbol.upper().strip()}"
    return int(simtrade_bidasks_excluded.get(key, 0))


def simtrade_active(symbol: str, lot_type: str = "board_lot") -> bool:
    """True when the latest BidAsk event for this symbol/lot in the current epoch is simtrade."""
    normalized_symbol = symbol.upper().strip()
    entry = _bidask_liveness_store(lot_type).get(normalized_symbol)
    return bool(entry and entry.get("simtrade") and entry.get("session_epoch") == _session_epoch)


def simtrade_only(symbol: str, lot_type: str = "board_lot") -> bool:
    """True when this symbol/lot has liveness BidAsk event(s) in this epoch but no non-simtrade depth."""
    normalized_symbol = symbol.upper().strip()
    liveness = _bidask_liveness_store(lot_type).get(normalized_symbol)
    price_depth = _depth_store(lot_type).get(normalized_symbol)
    return bool(
        liveness
        and liveness.get("session_epoch") == _session_epoch
        and (not price_depth or price_depth.get("session_epoch") != _session_epoch)
    )


def simtrade_bidask_health_fields() -> dict:
    with _state_lock:
        board_total = sum(v for k, v in simtrade_bidasks_excluded.items() if k.startswith("board_lot:"))
        odd_total = sum(v for k, v in simtrade_bidasks_excluded.items() if k.startswith("odd_lot:"))
        excluded_symbols = {
            k.split(":", 1)[1]
            for k, v in simtrade_bidasks_excluded.items()
            if v > 0 and ":" in k
        }
        active_symbols: set[str] = set()
        for store in (bidask_events, odd_bidask_events):
            for sym, entry in store.items():
                if entry.get("simtrade") and entry.get("session_epoch") == _session_epoch:
                    active_symbols.add(sym)
    return {
        "simtrade_bidasks_excluded_total": {"board_lot": board_total, "odd_lot": odd_total},
        "simtrade_bidask_symbols": len(excluded_symbols),
        "simtrade_active_symbols": len(active_symbols),
    }


def _stats_store(lot_type: str) -> dict[str, dict]:
    return odd_bidask_stats if normalize_lot_type(lot_type) == "odd_lot" else bidask_stats


def watchdog_enabled() -> bool:
    return os.environ.get("SHIOAJI_WATCHDOG_ENABLED", "1").strip().lower() not in {"0", "false", "no", "off"}


def watchdog_interval_seconds() -> float:
    return _env_float("SHIOAJI_WATCHDOG_INTERVAL_SECONDS", 2.0, 0.5, 30.0)


def orderbook_watch_ttl_seconds() -> float:
    return _env_float("SHIOAJI_ORDERBOOK_WATCH_TTL_SECONDS", 3600.0, 60.0, 8 * 3600.0)


def orderbook_watch_capacity(lot_type: str = "board_lot") -> int:
    normalized_lot_type = normalize_lot_type(lot_type)
    env_name = (
        "SHIOAJI_MAX_ODD_LOT_ORDERBOOK_WATCH_SYMBOLS"
        if normalized_lot_type == "odd_lot"
        else "SHIOAJI_MAX_ORDERBOOK_WATCH_SYMBOLS"
    )
    default = 40 if normalized_lot_type == "odd_lot" else 80
    return _env_int(env_name, default, 1, 200)


def orderbook_recovery_cooldown_seconds() -> float:
    return _env_float("SHIOAJI_ORDERBOOK_RECOVERY_COOLDOWN_SECONDS", 8.0, 1.0, 120.0)


def orderbook_symbol_recovery_after_ms() -> int:
    return _env_int("SHIOAJI_ORDERBOOK_SYMBOL_RECOVERY_AFTER_MS", 120_000, 10_000, 600_000)


def reconnect_cooldown_seconds() -> float:
    return _env_float("SHIOAJI_RECONNECT_COOLDOWN_SECONDS", 60.0, 10.0, 600.0)


def reconnect_after_consecutive_failures() -> int:
    return _env_int("SHIOAJI_RECONNECT_AFTER_CONSECUTIVE_ORDERBOOK_FAILURES", 4, 2, 20)


def reconnect_after_global_stale_seconds() -> float:
    return _env_float("SHIOAJI_RECONNECT_AFTER_GLOBAL_STALE_SECONDS", 45.0, 10.0, 300.0)


def quote_session_reconnect_grace_seconds() -> float:
    return _env_float("SHIOAJI_QUOTE_SESSION_RECONNECT_GRACE_SECONDS", 15.0, 5.0, 120.0)


def static_watchlist_symbols() -> list[str]:
    raw = os.environ.get("SHIOAJI_ORDERBOOK_WATCHLIST", "")
    symbols = []
    for item in raw.replace(";", ",").split(","):
        symbol = item.strip().upper()
        if symbol and symbol not in symbols:
            symbols.append(symbol)
    return symbols


def unsubscribe_idle_minutes() -> int:
    return _env_int("SHIOAJI_UNSUBSCRIBE_IDLE_MINUTES", 30, 10, 240)


def unsubscribe_idle_seconds() -> float:
    return float(unsubscribe_idle_minutes()) * 60.0


def subscription_counts() -> dict[str, int]:
    with _state_lock:
        return {
            "subscribed_count": len(subscribed),
            "bidask_subscribed_count": len(bidask_subscribed),
            "odd_bidask_subscribed_count": len(odd_bidask_subscribed),
            "odd_tick_subscribed_count": len(odd_tick_subscribed),
        }


def _is_market_ticker_symbol(symbol: str) -> bool:
    normalized = str(symbol or "").strip().upper()
    if not normalized:
        return False
    if normalized in {key.upper() for key in MARKET_TICKER_KEYS}:
        return True
    if normalized in _MARKET_INDEX_CODES:
        return True
    if normalized.startswith("TXF"):
        return True
    return False


def protected_holdings_ttl_seconds() -> float:
    return _env_float("SHIOAJI_PROTECTED_HOLDINGS_TTL_SECONDS", 900.0, 60.0, 7200.0)


def _prune_protected_holdings_locked(now: float) -> None:
    """Caller holds _state_lock."""
    for sym, exp in list(_protected_holdings.items()):
        if exp < now:
            _protected_holdings.pop(sym, None)


def _is_protected_holding_locked(symbol: str, *, now: float | None = None) -> bool:
    """Caller holds _state_lock."""
    normalized = str(symbol or "").strip().upper()
    if not normalized:
        return False
    current = time.time() if now is None else now
    _prune_protected_holdings_locked(current)
    exp = _protected_holdings.get(normalized)
    return exp is not None and exp >= current


def protected_holdings_count(*, now: float | None = None) -> int:
    current = time.time() if now is None else now
    with _state_lock:
        _prune_protected_holdings_locked(current)
        return len(_protected_holdings)


def set_protected_holdings(symbols: list[str], ttl_seconds: float | None = None) -> tuple[int, float]:
    """Replace the protected-holdings set atomically with a TTL (default 15m). Never logs symbols."""
    effective_ttl = (
        max(60.0, min(float(ttl_seconds), 7200.0))
        if ttl_seconds is not None and math.isfinite(float(ttl_seconds))
        else protected_holdings_ttl_seconds()
    )
    now = time.time()
    expires_at = now + effective_ttl
    clean: dict[str, float] = {}
    for sym in symbols:
        normalized = str(sym or "").strip().upper()
        if normalized:
            clean[normalized] = expires_at
    with _state_lock:
        _protected_holdings.clear()
        _protected_holdings.update(clean)
        count = len(_protected_holdings)
    print(
        f"[Shioaji] Protected holdings updated: count={count} ttl_seconds={int(effective_ttl)}",
        flush=True,
    )
    return count, effective_ttl


def _protected_reason(symbol: str, lot_type: str = "board_lot", *, now: float | None = None) -> str | None:
    """Return protection reason if symbol must never be unsubscribed, else None (caller holds _state_lock)."""
    normalized = str(symbol or "").strip().upper()
    if not normalized:
        return "invalid_symbol"
    if _is_market_ticker_symbol(normalized):
        return "market_ticker"
    if normalized == market_risk_proxy_symbol():
        return "market_risk_symbol"
    if normalized in static_watchlist_symbols():
        return "static_watchlist"
    current = time.time() if now is None else now
    if _is_protected_holding_locked(normalized, now=current):
        return "protected_holding"
    if _active_stop_watch(normalized, now=current) is not None:
        return "active_stop_watch"
    # SA #1 (board#1025): odd-lot orderbook reference price depends on board-lot tick;
    # keep board-lot protected while the same symbol has an active odd-lot watch.
    if normalize_lot_type(lot_type) == "board_lot":
        odd_exp = watched_odd_orderbook_symbols.get(normalized)
        if odd_exp is not None and odd_exp >= current:
            return "active_odd_lot_watch"
    return None


INTRADAY_UNSUBSCRIBE_THRESHOLD_RATIO = 0.80
SUBSCRIPTION_WARN_THRESHOLD_RATIO = 0.90


def _is_intraday_session(value: datetime | None = None) -> bool:
    """True during TW regular trading session (weekdays 09:00 <= t < 13:30)."""
    now = get_tw_now() if value is None else value
    if now.weekday() >= 5:
        return False
    return _regular_session_wall_clock(now)


def _total_subscription_count_locked() -> int:
    """Caller holds _state_lock. Total stock stream subscriptions counted against the 200 cap."""
    return len(subscribed) + len(bidask_subscribed) + len(odd_bidask_subscribed) + len(odd_tick_subscribed)


def intraday_unsubscribe_threshold() -> int:
    """80% of stream_subscription_limit() (160 when limit is 200)."""
    return int(stream_subscription_limit() * INTRADAY_UNSUBSCRIBE_THRESHOLD_RATIO)


def subscription_warn_threshold() -> int:
    """90% of stream_subscription_limit() (180 when limit is 200)."""
    limit = stream_subscription_limit()
    default = max(1, int(limit * SUBSCRIPTION_WARN_THRESHOLD_RATIO))
    return _env_int("SHIOAJI_SUBSCRIPTION_WARN_THRESHOLD", default, 1, limit)


def _discord_webhook_url() -> str:
    return os.environ.get("DISCORD_WEBHOOK_URL", "").strip()


def _post_discord_webhook(url: str, alert_type: str, message: str, *, severity: str = "warning") -> bool:
    """POST operational alert to Discord webhook. Returns True iff 2xx. Never logs url."""
    color = 0xED4245 if severity == "critical" else 0xFEE75C
    payload = {
        "content": f"[{severity.upper()}] shioaji-proxy {alert_type}: {message}",
        "embeds": [
            {
                "title": f"shioaji-proxy {alert_type}",
                "description": message[:4000],
                "color": color,
            }
        ],
    }
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "User-Agent": "StockVision-ShioajiProxy/1.0",
        },
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=5.0) as response:
        status = int(getattr(response, "status", 0) or 0)
        return 200 <= status < 300


def _start_alert_thread(target) -> None:
    """Alerts leave on their own thread: a slow Discord must never hold a quote request or the watchdog."""
    threading.Thread(target=target, name="shioaji-operational-alert", daemon=True).start()


def _try_start_alert_thread(target) -> bool:
    """A process out of threads must not turn a finished subscribe or a rejection into another error."""
    try:
        _start_alert_thread(target)
        return True
    except Exception as exc:
        print(f"[Shioaji][ALERT] alert thread failed: {type(exc).__name__}", flush=True)
        return False


def _alert_retry_wait_locked(alert_type: str) -> bool:
    """Caller holds _state_lock. True while the last failed delivery of this type is too recent to try again."""
    entry = _undelivered_alerts.get(alert_type)
    return bool(entry and time.time() < entry["retry_at"])


def undelivered_alerts_summary() -> list[dict]:
    with _state_lock:
        return [
            {"type": alert_type, **{k: v for k, v in entry.items() if k != "retry_at"}}
            for alert_type, entry in sorted(_undelivered_alerts.items())
        ]


def _emit_operational_alert(alert_type: str, message: str, *, severity: str = "warning") -> bool:
    """Emit structured operational alert (stdout Cloud Logging + Discord webhook if configured).
    Returns True iff Discord answered 2xx. Without DISCORD_WEBHOOK_URL nobody is told, so that is a failure too:
    ERROR log plus undelivered_alerts on authenticated /health, for the Worker to forward.
    Never logs the webhook URL or secrets."""
    global _last_subscription_alert_at, _last_subscription_alert_type
    global _last_subscription_alert_delivered, _last_subscription_alert_error
    print(f"[Shioaji][ALERT] type={alert_type} severity={severity} {message}", flush=True)
    url = _discord_webhook_url()
    delivered = False
    error: str | None = "discord_webhook_unconfigured"
    if url:
        error = None
        if not url.startswith("https://"):
            delivered = False
            error = "discord_webhook_url_must_be_https"
            print(
                f"[Shioaji][ALERT] discord delivery failed type={alert_type} error={error}",
                flush=True,
            )
        else:
            try:
                delivered = bool(_post_discord_webhook(url, alert_type, message, severity=severity))
                if not delivered:
                    error = "discord_webhook_non_2xx"
                    print(
                        f"[Shioaji][ALERT] discord delivery failed type={alert_type} error={error}",
                        flush=True,
                    )
            except urllib.error.HTTPError as exc:
                delivered = False
                error = f"http_{exc.code}"
                print(
                    f"[Shioaji][ALERT] discord delivery failed type={alert_type} error={error}",
                    flush=True,
                )
            except Exception as exc:
                delivered = False
                error = type(exc).__name__
                print(
                    f"[Shioaji][ALERT] discord delivery failed type={alert_type} error={error}",
                    flush=True,
                )
    with _state_lock:
        _last_subscription_alert_at = get_tw_now().isoformat(timespec="milliseconds")
        _last_subscription_alert_type = alert_type
        _last_subscription_alert_delivered = delivered
        _last_subscription_alert_error = error
        if delivered:
            _undelivered_alerts.pop(alert_type, None)
        else:
            entry = _undelivered_alerts.setdefault(
                alert_type, {"first_failed_at": _last_subscription_alert_at, "attempts": 0}
            )
            entry.update(
                severity=severity,
                message=message,
                error=error,
                last_failed_at=_last_subscription_alert_at,
                attempts=entry["attempts"] + 1,
                retry_at=time.time() + (ALERT_RETRY_SECONDS if url else ALERT_UNCONFIGURED_RETRY_SECONDS),
            )
    if not delivered:
        # One JSON line: Cloud Logging takes its severity from the "severity" field.
        print(json.dumps({
            "severity": "ERROR",
            "message": f"[Shioaji][ALERT] undelivered type={alert_type} error={error} {message}",
        }), flush=True)
    return delivered


def _maybe_emit_subscription_warn_alert() -> bool:
    """SA #3 (12/29): Emit a once-per-TW-day alert when total subscriptions reach 180.
    Dedup-after-send: today's dedup marker is only recorded after alert delivery returns True."""
    global _subscription_warn_alert_date, _subscription_warn_alert_inflight, _subscription_warn_alert_count
    limit = stream_subscription_limit()
    threshold = subscription_warn_threshold()
    with _state_lock:
        total = _total_subscription_count_locked()
        if total < threshold:
            return False
        today = get_tw_now().date().isoformat()
        if _subscription_warn_alert_date == today or _subscription_warn_alert_inflight:
            return False
        if _alert_retry_wait_locked("subscription_high_water"):
            return False
        counts = {
            "subscribed_count": len(subscribed),
            "bidask_subscribed_count": len(bidask_subscribed),
            "odd_bidask_subscribed_count": len(odd_bidask_subscribed),
            "odd_tick_subscribed_count": len(odd_tick_subscribed),
        }
        _subscription_warn_alert_inflight = True

    delivered = False
    try:
        message = (
            f"total={total}/{limit} threshold={threshold} date={today} "
            f"board_tick={counts['subscribed_count']} board_bidask={counts['bidask_subscribed_count']} "
            f"odd_tick={counts['odd_tick_subscribed_count']} odd_bidask={counts['odd_bidask_subscribed_count']}"
        )
        delivered = _emit_operational_alert(
            "subscription_high_water",
            message,
            severity="warning",
        )
    finally:
        with _state_lock:
            _subscription_warn_alert_inflight = False
            if delivered:
                _subscription_warn_alert_date = today
                _subscription_warn_alert_count += 1
    return delivered


def _schedule_subscription_warn_alert() -> None:
    with _state_lock:
        if (
            _subscription_warn_alert_inflight
            or _total_subscription_count_locked() < subscription_warn_threshold()
            or _subscription_warn_alert_date == get_tw_now().date().isoformat()
            or _alert_retry_wait_locked("subscription_high_water")
        ):
            return
    _try_start_alert_thread(_maybe_emit_subscription_warn_alert)


def _streams_needed_for_symbol_locked(symbol: str, lot_type: str = "board_lot") -> int:
    """Caller holds _state_lock. Number of additional stream slots needed to subscribe (symbol, lot_type)."""
    normalized_lot = normalize_lot_type(lot_type)
    if normalized_lot == "odd_lot":
        return int(symbol not in odd_tick_subscribed) + int(symbol not in odd_bidask_subscribed)
    return int(symbol not in subscribed) + int(symbol not in bidask_subscribed)


def _cap_eviction_candidates_locked(
    *,
    exclude_symbol: str,
    exclude_lot_type: str,
    now: float | None = None,
) -> list[tuple[str, str, int]]:
    """Caller holds _state_lock. Non-protected subscribed (symbol, lot_type, streams_held)
    ordered least-recently-read first for SA #2 200-cap eviction."""
    current = time.time() if now is None else now
    norm_excl_lot = normalize_lot_type(exclude_lot_type)
    norm_excl_sym = str(exclude_symbol or "").strip().upper()
    requester = (norm_excl_lot, norm_excl_sym)
    requester_was_evicted = (
        current - _cap_evicted_at.get(requester, 0.0) < CAP_EVICTED_COOLDOWN_SECONDS
        and _protected_reason(norm_excl_sym, norm_excl_lot, now=current) is None
    )
    rows: list[tuple[int, float, int, str, str, int]] = []
    for cand_lot, sub_sets in (
        ("board_lot", (subscribed, bidask_subscribed)),
        ("odd_lot", (odd_tick_subscribed, odd_bidask_subscribed)),
    ):
        active_syms = set().union(*sub_sets)
        lot_priority = 0 if cand_lot == "odd_lot" else 1
        for cand_sym in sorted(active_syms):
            if cand_sym == norm_excl_sym and cand_lot == norm_excl_lot:
                continue
            if norm_excl_lot == "odd_lot" and cand_lot == "board_lot" and cand_sym == norm_excl_sym:
                continue
            if _protected_reason(cand_sym, cand_lot, now=current) is not None:
                continue
            streams_held = int(cand_sym in sub_sets[0]) + int(cand_sym in sub_sets[1])
            if streams_held <= 0:
                continue
            pair = (cand_lot, cand_sym)
            if current - _unsubscribe_failed_at.get(pair, 0.0) < UNSUBSCRIBE_RETRY_COOLDOWN_SECONDS:
                continue
            last_read = _symbol_last_read_at.get(pair, 0.0)
            if cand_lot == "board_lot" and (
                cand_sym in odd_tick_subscribed
                or cand_sym in odd_bidask_subscribed
                or cand_sym in watched_odd_orderbook_symbols
            ):
                last_read = max(last_read, _symbol_last_read_at.get(("odd_lot", cand_sym), 0.0))
            if requester_was_evicted and current - last_read < CAP_EVICTED_VICTIM_IDLE_SECONDS:
                continue
            # board#1041: evict temporary watches before normal watches, least-recently-read first.
            temp_rank = 0 if pair in _temporary_watch_symbols else 1
            rows.append((temp_rank, last_read, lot_priority, cand_sym, cand_lot, streams_held))
    rows.sort(key=lambda item: (item[0], item[1], item[2], item[3]))
    return [(sym, lt, streams) for _, _, _, sym, lt, streams in rows]


def _check_subscription_cap_admission(
    symbol: str,
    lot_type: str = "board_lot",
    *,
    allow_cap_eviction: bool = True,
    extra_deficit: int = 0,
) -> dict | None:
    """Return cap-exhaustion error dict if subscribing (symbol, lot_type) cannot fit within
    stream_subscription_limit() even after SA #2 eviction; otherwise None."""
    normalized = str(symbol or "").strip().upper()
    normalized_lot = normalize_lot_type(lot_type)
    if not normalized or not api or not connected or not _quote_session_up or _process_poisoned:
        return None
    if not is_market_hours():
        return None
    with _state_lock:
        if _is_symbol_subscribed_locked(normalized, normalized_lot):
            return None  # a live (even half-subscribed) symbol is always readable
        needed = _streams_needed_for_symbol_locked(normalized, normalized_lot)
        if needed <= 0:
            return None
        total = _total_subscription_count_locked()
        limit = stream_subscription_limit()
        deficit = (total + needed + max(0, int(extra_deficit))) - limit
        if deficit <= 0:
            return None
        if allow_cap_eviction:
            candidates = _cap_eviction_candidates_locked(
                exclude_symbol=normalized,
                exclude_lot_type=normalized_lot,
            )
            if sum(streams for _, _, streams in candidates) >= deficit:
                return None
        return {
            "reason": (
                "subscription_cap_no_evictable_symbol"
                if allow_cap_eviction
                else "subscription_cap_eviction_disallowed"
            ),
            "total": total,
            "needed": needed,
            "limit": limit,
        }


def _schedule_subscription_cap_alert() -> None:
    """Send one alert for every rejection since the last delivered one: at most one per CAP_ALERT_INTERVAL_SECONDS.
    Also called by the watchdog, so a failed or held-back alert still leaves when no further rejection comes."""
    global _cap_alert_inflight
    now = time.time()
    with _state_lock:
        if (
            _cap_alert_inflight
            or _cap_alert_pending <= 0
            or _cap_alert_last is None
            or now - _cap_alert_sent_at < CAP_ALERT_INTERVAL_SECONDS
            or _alert_retry_wait_locked("subscription_cap_exhausted")
        ):
            return
        _cap_alert_inflight = True
        covered = _cap_alert_pending
        lot_type, cap_err = _cap_alert_last
    message = (
        f"lot_type={lot_type} total={cap_err['total']}/{cap_err['limit']} "
        f"needed={cap_err['needed']} reason={cap_err['reason']} rejections_since_last={covered}"
    )

    def deliver() -> None:
        global _cap_alert_sent_at, _cap_alert_inflight, _cap_alert_pending
        delivered = False
        try:
            delivered = _emit_operational_alert("subscription_cap_exhausted", message, severity="critical")
        finally:
            with _state_lock:
                _cap_alert_inflight = False
                if delivered:
                    _cap_alert_sent_at = now
                    _cap_alert_pending -= covered

    if not _try_start_alert_thread(deliver):
        with _state_lock:
            _cap_alert_inflight = False


def _record_and_alert_subscription_cap_error(
    symbol: str,
    lot_type: str,
    cap_err: dict,
) -> SubscriptionCapacityError:
    """Record 200-cap failure, alert in the background, and return explicit error. Every rejection is counted."""
    global _subscription_capacity_error_count, _cap_alert_pending, _cap_alert_last
    normalized = str(symbol or "").strip().upper()
    normalized_lot = normalize_lot_type(lot_type)
    with _state_lock:
        _cap_alert_pending += 1
        _cap_alert_last = (normalized_lot, dict(cap_err))
        _subscription_capacity_error_count += 1
        orderbook_watch_rejections[f"{normalized_lot}:{normalized}"] = {
            "symbol": normalized,
            "lot_type": normalized_lot,
            "reason": "subscription_limit_exceeded",
            "detail": cap_err["reason"],
            "limit": cap_err["limit"],
            "total_subscriptions": cap_err["total"],
            "needed_streams": cap_err["needed"],
            "rejected_at": get_tw_now().isoformat(),
        }
    _schedule_subscription_cap_alert()
    return SubscriptionCapacityError(
        symbol=normalized,
        lot_type=normalized_lot,
        total=int(cap_err["total"]),
        needed=int(cap_err["needed"]),
        limit=int(cap_err["limit"]),
        reason=str(cap_err["reason"]),
    )


def _is_symbol_subscribed_locked(symbol: str, lot_type: str = "board_lot") -> bool:
    normalized_lot = normalize_lot_type(lot_type)
    if normalized_lot == "odd_lot":
        return symbol in odd_tick_subscribed or symbol in odd_bidask_subscribed
    return symbol in subscribed or symbol in bidask_subscribed


def _record_symbol_read(symbol: str, lot_type: str = "board_lot", *, promote_temporary: bool = True) -> None:
    """Record client read activity for idle-unsubscribe timing, concurrent-access safety, and temporary promotion."""
    normalized = str(symbol or "").strip().upper()
    if not normalized:
        return
    normalized_lot = normalize_lot_type(lot_type)
    key = (normalized_lot, normalized)
    now = time.time()
    watch_store = watched_odd_orderbook_symbols if normalized_lot == "odd_lot" else watched_orderbook_symbols
    with _state_lock:
        _symbol_last_read_at[key] = now
        _symbol_activity_seq[key] = _symbol_activity_seq.get(key, 0) + 1
        if promote_temporary and key in _temporary_watch_symbols:
            _temporary_watch_symbols.discard(key)
            if normalized in watch_store and watch_store[normalized] > now:
                mark_bar_store_dirty(BAR_STORE_SYMBOLS_KEY)


def _schedule_watch_cap_alert() -> None:
    """Emit operational alert when watch_orderbook_symbols hits capacity with no evictable entry (zero symbols)."""
    global _watch_cap_alert_inflight
    now = time.time()
    with _state_lock:
        if (
            _watch_cap_alert_inflight
            or _watch_cap_alert_pending <= 0
            or _watch_cap_alert_last is None
            or now - _watch_cap_alert_sent_at < CAP_ALERT_INTERVAL_SECONDS
            or _alert_retry_wait_locked("watch_capacity_exhausted")
        ):
            return
        _watch_cap_alert_inflight = True
        covered = _watch_cap_alert_pending
        info = dict(_watch_cap_alert_last)
    message = (
        f"lot_type={info['lot_type']} reason={info.get('reason', 'watch_capacity_exhausted')} "
        f"watch_count={info['watch_count']}/{info['capacity']} "
        f"protected_holdings={info['protected_holdings_count']} "
        f"admitted_holding={int(bool(info.get('admitted_holding')))} events_since_last={covered}"
    )

    def deliver() -> None:
        global _watch_cap_alert_sent_at, _watch_cap_alert_inflight, _watch_cap_alert_pending
        delivered = False
        try:
            delivered = _emit_operational_alert("watch_capacity_exhausted", message, severity="warning")
        finally:
            with _state_lock:
                _watch_cap_alert_inflight = False
                if delivered:
                    _watch_cap_alert_sent_at = now
                    _watch_cap_alert_pending -= covered

    if not _try_start_alert_thread(deliver):
        with _state_lock:
            _watch_cap_alert_inflight = False


def watch_orderbook_symbols(
    symbols: list[str],
    ttl_seconds: float | None = None,
    lot_type: str = "board_lot",
    *,
    temporary: bool = False,
    preserve_temporary: bool = False,
) -> list[str]:
    global _watch_cap_alert_pending, _watch_cap_alert_last, _watch_cap_eviction_count
    now = time.time()
    ttl = ttl_seconds if ttl_seconds is not None else orderbook_watch_ttl_seconds()
    clean: list[str] = []
    lot_type = normalize_lot_type(lot_type)
    watch_store = watched_odd_orderbook_symbols if lot_type == "odd_lot" else watched_orderbook_symbols
    capacity = orderbook_watch_capacity(lot_type)
    should_schedule_watch_alert = False
    with _state_lock:
        expired = [(symbol, expires_at) for symbol, expires_at in watch_store.items() if expires_at < now]
        for symbol, expires_at in expired:
            watch_store.pop(symbol, None)
            subscription_recovery.pop(f"{lot_type}:{symbol}", None)
            _temporary_watch_symbols.discard((lot_type, symbol))
            _watch_expired_at[(lot_type, symbol)] = expires_at
        for symbol in symbols:
            normalized = str(symbol).strip().upper()
            if not normalized or normalized in clean:
                continue
            incoming_protected = _protected_reason(normalized, lot_type, now=now) is not None
            if normalized not in watch_store and len(watch_store) >= capacity:
                # board#1041: evict least-recently-read non-protected symbol (temporary watches first).
                evict_candidates = []
                for existing_sym in sorted(watch_store.keys()):
                    if existing_sym == normalized or existing_sym in clean:
                        continue
                    if _protected_reason(existing_sym, lot_type, now=now) is not None:
                        continue
                    existing_pair = (lot_type, existing_sym)
                    temp_rank = 0 if existing_pair in _temporary_watch_symbols else 1
                    last_read = _symbol_last_read_at.get(existing_pair, 0.0)
                    evict_candidates.append((temp_rank, last_read, existing_sym))
                if evict_candidates:
                    evict_candidates.sort(key=lambda item: (item[0], item[1], item[2]))
                    victim = evict_candidates[0][2]
                    victim_pair = (lot_type, victim)
                    victim_was_temp = victim_pair in _temporary_watch_symbols
                    watch_store.pop(victim, None)
                    subscription_recovery.pop(f"{lot_type}:{victim}", None)
                    _temporary_watch_symbols.discard(victim_pair)
                    _watch_expired_at[victim_pair] = now
                    _watch_cap_eviction_count += 1
                    if not victim_was_temp:
                        mark_bar_store_dirty(BAR_STORE_SYMBOLS_KEY)
                else:
                    # No evictable entry: distinguish "every slot protected" vs "single batch exceeded watch capacity".
                    _prune_protected_holdings_locked(now)
                    unprotected_in_batch = sum(
                        1
                        for existing_sym in watch_store.keys()
                        if existing_sym in clean and _protected_reason(existing_sym, lot_type, now=now) is None
                    )
                    exhausted_reason = (
                        "batch_exceeds_watch_capacity"
                        if unprotected_in_batch > 0
                        else "all_watch_slots_protected"
                    )
                    _watch_cap_alert_pending += 1
                    _watch_cap_alert_last = {
                        "lot_type": lot_type,
                        "reason": exhausted_reason,
                        "watch_count": len(watch_store),
                        "capacity": capacity,
                        "protected_holdings_count": len(_protected_holdings),
                        "admitted_holding": incoming_protected,
                    }
                    should_schedule_watch_alert = True
                    if not incoming_protected:
                        key = f"{lot_type}:{normalized}"
                        orderbook_watch_rejections[key] = {
                            "symbol": normalized,
                            "lot_type": lot_type,
                            "reason": "watch_capacity_exceeded",
                            "capacity": capacity,
                            "watch_count": len(watch_store),
                            "rejected_at": get_tw_now().isoformat(),
                        }
                        print(
                            f"[Shioaji] Orderbook watch rejected: lot={lot_type} "
                            f"watch_count={len(watch_store)} capacity={capacity}",
                            flush=True,
                        )
                        continue
            clean.append(normalized)
            pair = (lot_type, normalized)
            was_watched = normalized in watch_store
            was_temporary = pair in _temporary_watch_symbols
            was_subscribed = _is_symbol_subscribed_locked(normalized, lot_type)
            is_protected = incoming_protected
            if preserve_temporary:
                is_temp = was_temporary
                if not was_watched and not is_temp:
                    mark_bar_store_dirty(BAR_STORE_SYMBOLS_KEY)
            elif temporary:
                if was_temporary:
                    is_temp = True
                elif not was_watched and not was_subscribed and not is_protected:
                    _temporary_watch_symbols.add(pair)
                    is_temp = True
                else:
                    is_temp = False
                if not was_watched and not is_temp:
                    mark_bar_store_dirty(BAR_STORE_SYMBOLS_KEY)
            else:
                if was_temporary:
                    _temporary_watch_symbols.discard(pair)
                    mark_bar_store_dirty(BAR_STORE_SYMBOLS_KEY)
                elif not was_watched:
                    mark_bar_store_dirty(BAR_STORE_SYMBOLS_KEY)  # persist the watch list (no I/O here)
            watch_store[normalized] = max(
                watch_store.get(normalized, 0),
                now + ttl,
            )
            _watch_expired_at.pop(pair, None)
            if not preserve_temporary:
                _symbol_last_read_at[pair] = now
                _symbol_activity_seq[pair] = _symbol_activity_seq.get(pair, 0) + 1
            orderbook_watch_rejections.pop(f"{lot_type}:{normalized}", None)
    if should_schedule_watch_alert:
        _schedule_watch_cap_alert()
    return clean


def active_orderbook_watch_symbols(lot_type: str = "board_lot") -> list[str]:
    now = time.time()
    normalized_lot = normalize_lot_type(lot_type)
    odd_lot = normalized_lot == "odd_lot"
    static_symbols = [] if odd_lot else static_watchlist_symbols()
    watch_store = watched_odd_orderbook_symbols if odd_lot else watched_orderbook_symbols
    with _state_lock:
        capacity = orderbook_watch_capacity(lot_type)
        for symbol in static_symbols:
            if symbol not in watch_store and len(watch_store) >= capacity:
                continue
            watch_store[symbol] = max(
                watch_store.get(symbol, 0),
                now + max(orderbook_watch_ttl_seconds(), 3600.0),
            )
            _temporary_watch_symbols.discard((normalized_lot, symbol))
            _watch_expired_at.pop((normalized_lot, symbol), None)
        expired = [
            (symbol, expires_at) for symbol, expires_at in watch_store.items()
            if expires_at < now and symbol not in static_symbols
        ]
        for symbol, expires_at in expired:
            watch_store.pop(symbol, None)
            subscription_recovery.pop(f"{normalized_lot}:{symbol}", None)
            _temporary_watch_symbols.discard((normalized_lot, symbol))
            _watch_expired_at[(normalized_lot, symbol)] = expires_at
        return sorted(watch_store)


def _parse_iso_age_seconds(value: str | None) -> float | None:
    dt = parse_quote_time(value)
    if dt is None:
        return None
    return max(0.0, (get_tw_now() - dt).total_seconds())


def latest_bidask_event_age_seconds(symbols: list[str]) -> float | None:
    ages: list[float] = []
    with _state_lock:
        for symbol in symbols:
            stat = bidask_stats.get(symbol) or {}
            age = _parse_iso_age_seconds(stat.get("last_event_at"))
            if age is not None:
                ages.append(age)
    return min(ages) if ages else None


def orderbook_health_summary(symbols: list[str] | None = None, lot_type: str = "board_lot") -> dict:
    lot_type = normalize_lot_type(lot_type)
    target_symbols = symbols if symbols is not None else active_orderbook_watch_symbols(lot_type)
    stats_store = _stats_store(lot_type)
    fresh = 0
    stale = 0
    waiting = 0
    samples: list[dict] = []
    market_hours = is_market_hours()
    with _state_lock:
        for symbol in target_symbols:
            depth = _liveness_bidask_entry(symbol, lot_type)
            stat = stats_store.get(symbol) or {}
            if depth and orderbook_is_fresh(depth, symbol, lot_type):
                fresh += 1
                status = "fresh"
            elif depth and market_hours:
                stale += 1
                status = "stale"
            elif not depth and market_hours:
                waiting += 1
                status = "waiting_callback"
            elif depth:
                status = "market_closed_cached"
            else:
                status = "market_closed"
            if len(samples) < 12:
                confirmation_time, confirmation_mode = orderbook_effective_confirmation(depth, symbol, lot_type)
                samples.append({
                    "symbol": symbol,
                    "status": status,
                    "quote_age_ms": orderbook_age_ms(depth, symbol, lot_type),
                    "symbol_confirmation_age_ms": orderbook_symbol_confirmation_age_ms(depth),
                    "source_age_ms": orderbook_source_age_ms(depth),
                    "confirmed_at": confirmation_time.isoformat() if confirmation_time else None,
                    "symbol_confirmed_at": (depth or {}).get("confirmed_at") or (depth or {}).get("updated_at"),
                    "confirmation_mode": confirmation_mode,
                    "bidask_event_count": int(stat.get("event_count") or 0),
                    "last_bidask_event_at": stat.get("last_event_at"),
                    "bid_levels": len((depth or {}).get("bid_prices") or []),
                    "ask_levels": len((depth or {}).get("ask_prices") or []),
                })
    return {
        "lot_type": lot_type,
        "watch_count": len(target_symbols),
        "watch_capacity": orderbook_watch_capacity(lot_type),
        "watch_capacity_remaining": max(0, orderbook_watch_capacity(lot_type) - len(target_symbols)),
        "market_hours": market_hours,
        "fresh_bidasks": fresh,
        "stale_bidasks": stale,
        "waiting_bidasks": waiting,
        "deferred_bidasks": 0 if market_hours else len(target_symbols),
        "recent_rejections": [
            dict(value)
            for key, value in orderbook_watch_rejections.items()
            if key.startswith(f"{lot_type}:")
        ][-12:],
        "samples": samples,
    }


def normalize_stock_tick(tick, callback_epoch: int) -> dict:
    """Normalize TickSTKv1 without assuming legacy bid/ask fields exist."""
    tick_datetime = getattr(tick, "datetime", None)
    intraday_odd = bool(getattr(tick, "intraday_odd", False))
    return {
        "symbol": tick.code,
        "price": tick.close,
        "volume": tick.volume,
        "total_volume": tick.total_volume,
        "bid": getattr(tick, "bid_price", None),
        "ask": getattr(tick, "ask_price", None),
        "open": getattr(tick, "open", None),
        "high": getattr(tick, "high", None),
        "low": getattr(tick, "low", None),
        "price_chg": getattr(tick, "price_chg", None),
        "change_rate": getattr(tick, "pct_chg", None),
        # Trial-match (試撮) ticks: pre-open, closing auction and price-stabilization trial matching.
        "simtrade": bool(getattr(tick, "simtrade", False)),
        "intraday_odd": intraday_odd,
        "lot_type": "odd_lot" if intraday_odd else "board_lot",
        "timestamp": tick_datetime.isoformat() if tick_datetime is not None else None,
        "updated_at": datetime.now(TW_TZ).isoformat(),
        "session_epoch": callback_epoch,
    }


MARKET_TICKER_KEYS = ("taiex", "otc", "txf")
# shioaji 1.8.0 index contracts: TSE weighted index IX0001, OTC index IX0043.
_MARKET_INDEX_CODES = {"IX0001": "taiex", "IX0043": "otc"}
# Index subscriptions only support QuoteType.Quote (QuoteIdxV1 via on_quote_idx_v1);
# TXF near month uses Tick (TickFOPv1 via on_tick_fop_v1). TXFR1 resolves to the live month.
_MARKET_CONTRACT_LOOKUP = {"taiex": ("TSE", "IX0001"), "otc": ("OTC", "IX0043")}
_MARKET_CALLBACK_KEYS = {"on_quote_idx_v1": ("taiex", "otc"), "on_tick_fop_v1": ("txf",)}


# Total stream subscription cap (tick + board bidask + odd bidask). Market tickers keep
# this headroom free so stock subscriptions always win.
MARKET_SUBSCRIPTION_HEADROOM = 10


def market_tickers_enabled() -> bool:
    # Opt-in: off unless the env is explicitly set (M1-c turns it on after the deploy is verified).
    return os.environ.get("SHIOAJI_MARKET_TICKERS_ENABLED", "0").strip().lower() in {"1", "true", "yes", "on"}


def stream_subscription_limit() -> int:
    return _env_int("SHIOAJI_STREAM_SUBSCRIPTION_LIMIT", 200, 10, 200)


def market_display_max_age_seconds() -> int:
    return _env_int("SHIOAJI_MARKET_DISPLAY_MAX_AGE_SECONDS", 900, 90, 3600)


def market_key_for_tick(tick) -> str | None:
    """Map an index quote / TXF tick to its display key; stock codes never match."""
    code = str(getattr(tick, "code", "") or "").strip().upper()
    key = _MARKET_INDEX_CODES.get(code)
    if key:
        return key
    if code.startswith("TXF"):
        return "txf"
    return None


def _market_float(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError, ArithmeticError):
        return None
    return number if math.isfinite(number) else None


def normalize_market_tick(key: str, tick, callback_epoch: int, source: str) -> dict | None:
    price = _market_float(getattr(tick, "close", None))
    if price is None or price <= 0:
        return None
    price_chg = _market_float(getattr(tick, "price_chg", None))
    change_rate = _market_float(getattr(tick, "pct_chg", None))
    if price_chg is None:
        # QuoteIdxV1 has close/reference but no price_chg or pct_chg.
        reference = _market_float(getattr(tick, "reference", None))
        if reference is not None and reference > 0:
            price_chg = price - reference
    if change_rate is None and price_chg is not None and price - price_chg > 0:
        change_rate = price_chg / (price - price_chg) * 100
    tick_datetime = getattr(tick, "datetime", None)
    return {
        "key": key,
        "code": str(getattr(tick, "code", "") or ""),
        "price": price,
        "price_chg": round(price_chg, 4) if price_chg is not None else None,
        "change_rate": round(change_rate, 4) if change_rate is not None else None,
        "timestamp": tick_datetime.isoformat() if tick_datetime is not None else None,
        "updated_at": datetime.now(TW_TZ).isoformat(),
        "session_epoch": callback_epoch,
        "source": source,
    }


def record_market_tick(key: str, tick, callback_epoch: int, source: str) -> bool:
    """Write one display-only market tick; never touches execution caches."""
    try:
        entry = normalize_market_tick(key, tick, callback_epoch, source)
    except Exception as exc:
        print(f"[Shioaji] Market tick ignored key={key} source={source}: {exc}")
        return False
    if entry is None:
        return False
    with _state_lock:
        if callback_epoch != _session_epoch or _process_poisoned:
            return False
        market_ticks[key] = entry
    return True


def register_market_callbacks(current_api, callback_epoch: int) -> list[str]:
    """Register index quote (on_quote_idx_v1) and FOP tick (on_tick_fop_v1) callbacks.

    Each registration is independent and failure-tolerant: a missing decorator or
    an SDK error is logged and skipped so stock callbacks and login are untouched.
    """
    registered: list[str] = []
    if not market_tickers_enabled():
        return registered

    def market_callback(source: str, allowed: tuple[str, ...]):
        def callback(*args):
            if not args:
                return
            tick = args[-1]  # accept (exchange, tick) as well as (tick,)
            key = market_key_for_tick(tick)
            if key in allowed:
                record_market_tick(key, tick, callback_epoch, source)
        return callback

    for name, allowed in _MARKET_CALLBACK_KEYS.items():
        decorator = getattr(current_api, name, None)
        if not callable(decorator):
            continue
        try:
            decorator()(market_callback(name, allowed))
            registered.append(name)
        except Exception as exc:
            print(f"[Shioaji] Market callback registration skipped: {name} error={exc}")
    return registered


def _contract_from_group(group, *names: str):
    for name in names:
        for lookup in (
            lambda: group[name],
            lambda: group.get(name),
            lambda: getattr(group, name),
        ):
            try:
                contract = lookup()
            except Exception:
                contract = None
            if contract is not None and not isinstance(contract, (str, bytes, int, float)):
                return contract
    return None


def _txf_near_month_contract(futures):
    try:
        group = getattr(futures, "TXF")
    except Exception:
        return None
    if group is None:
        return None
    contract = _contract_from_group(group, "TXFR1")
    if contract is not None:
        return contract
    # Fallback: earliest delivery that has not expired, skipping continuous R1/R2 aliases.
    today = get_tw_now().date().isoformat()
    candidates = []
    try:
        for item in group:
            code = str(getattr(item, "code", "") or "")
            delivery = str(getattr(item, "delivery_date", "") or "").replace("/", "-")
            if not code or code.endswith(("R1", "R2")) or not delivery or delivery < today:
                continue
            candidates.append((delivery, code, item))
    except Exception:
        return None
    return min(candidates, key=lambda row: (row[0], row[1]))[2] if candidates else None


def resolve_market_contract(current_api, key: str):
    contracts = current_api.Contracts
    if key in _MARKET_CONTRACT_LOOKUP:
        exchange, code = _MARKET_CONTRACT_LOOKUP[key]
        try:
            group = getattr(contracts.Indexs, exchange)
        except Exception:
            group = None
        contract = _contract_from_group(group, code) if group is not None else None
        return contract if contract is not None else _contract_from_group(contracts.Indexs, code)
    if key == "txf":
        return _txf_near_month_contract(contracts.Futures)
    return None


def _market_subscription_block_reason() -> str | None:
    """Why market tickers must not take the streaming lane now (None = clear).

    Stock / order-book work always wins: every active watch symbol must already
    have a confirmed depth in this epoch, and no recovery may be inflight or in
    backoff, before a display-only subscribe is allowed.
    """
    now = time.time()
    with _state_lock:
        if _process_poisoned:
            return "process_poisoned"
        if _streaming_control_inflight:
            return "streaming_lane_busy"
        if market_risk_proxy_symbol() not in subscribed:
            return "stock_path_warming"
        for recovery_key, state in subscription_recovery.items():
            if bool(state.get("inflight")) or now < float(state.get("next_attempt_at") or 0.0):
                return f"orderbook_recovery_pending:{recovery_key}"
        for lot_type in ("board_lot", "odd_lot"):
            for symbol in active_orderbook_watch_symbols(lot_type):
                depth = _liveness_bidask_entry(symbol, lot_type) or {}
                if not (depth.get("bid_prices") and depth.get("ask_prices")
                        and depth.get("session_epoch") == _session_epoch):
                    return f"orderbook_unconfirmed:{lot_type}:{symbol}"
        used = len(subscribed) + len(bidask_subscribed) + len(odd_bidask_subscribed) + len(odd_tick_subscribed)
        budget = stream_subscription_limit() - MARKET_SUBSCRIPTION_HEADROOM
        if used + len(MARKET_TICKER_KEYS) > budget:
            return f"subscription_budget:{used}+{len(MARKET_TICKER_KEYS)}>{budget}"
    return None


def _note_market_skip(reason: str) -> None:
    global _market_last_skip_reason, _market_last_skip_at
    with _state_lock:
        changed = reason != _market_last_skip_reason
        _market_last_skip_reason = reason
        _market_last_skip_at = get_tw_now().isoformat()
    if changed:
        print(f"[Shioaji] Market ticker subscribe skipped (display only): {reason}")


def _subscribe_market_contract(key: str, epoch: int) -> dict:
    import shioaji as sj
    current_api = api
    if not current_api or not connected or _process_poisoned or epoch != _session_epoch:
        return {"ok": False, "error": "session_changed"}
    contract = resolve_market_contract(current_api, key)
    if contract is None:
        return {"ok": False, "error": "contract_not_found"}
    quote_type = sj.constant.QuoteType.Tick if key == "txf" else sj.constant.QuoteType.Quote
    try:
        current_api.quote.subscribe(
            contract,
            quote_type=quote_type,
            version=sj.constant.QuoteVersion.v1,
        )
    except Exception as exc:
        return {"ok": False, "error": f"{quote_type}:{str(exc)[:200]}"}
    code = str(getattr(contract, "code", "") or "")
    with _state_lock:
        if epoch == _session_epoch:
            state = market_subscriptions.setdefault(key, {})
            state.update({"epoch": epoch, "code": code, "quote_type": str(quote_type), "last_error": None})
    print(f"[Shioaji] Market ticker subscribed: {key} code={code} type={quote_type}")
    return {"ok": True, "error": None}


def ensure_market_ticker_subscriptions() -> list[str]:
    """Idempotently subscribe TAIEX / OTC / TXF display tickers once per session epoch.

    Runs through run_streaming_control (never run_broker_query), so a slow or
    failing subscribe can only time out and back off; it never poisons the
    process, and it is skipped whenever the stock path holds or needs the lane.
    A streaming-control timeout trips a process-lifetime breaker so a hung SDK
    subscribe can hold the lane at most once. Call via
    schedule_market_ticker_subscriptions() so the watchdog never waits on it.
    """
    global _market_tickers_disabled_reason
    if not market_tickers_enabled() or _market_tickers_disabled_reason:
        return []
    if not api or not connected or not _quote_session_up or _process_poisoned:
        return []
    if not is_market_hours():
        return []
    subscribed_now: list[str] = []
    for key in MARKET_TICKER_KEYS:
        now = time.time()
        with _state_lock:
            epoch = _session_epoch
            state = market_subscriptions.setdefault(key, {})
            if state.get("epoch") == epoch:
                continue
            if state.get("attempt_epoch") != epoch:
                state.update({"attempt_epoch": epoch, "attempts": 0, "next_attempt_at": 0.0})
            if now < float(state.get("next_attempt_at") or 0.0):
                continue
        block_reason = _market_subscription_block_reason()
        if block_reason:
            _note_market_skip(block_reason)
            break
        timeouts_before = _streaming_control_timeout_count
        try:
            result = run_streaming_control(
                lambda key=key, epoch=epoch: _subscribe_market_contract(key, epoch),
                f"market_subscribe:{key}",
            )
        except Exception as exc:
            result = {"ok": False, "error": str(exc)[:240]}
        if result is None:
            if _streaming_control_timeout_count > timeouts_before:
                with _state_lock:
                    _market_tickers_disabled_reason = f"streaming_control_timeout:{key}"
                print(f"[Shioaji] Market tickers disabled for this process after subscribe timeout: {key}")
                break
            result = {"ok": False, "error": "streaming_control_busy"}
        with _state_lock:
            state = market_subscriptions.setdefault(key, {})
            if result.get("ok"):
                subscribed_now.append(key)
                continue
            attempts = int(state.get("attempts") or 0) + 1
            state["attempts"] = attempts
            state["last_error"] = result.get("error")
            state["next_attempt_at"] = time.time() + min(600.0, 60.0 * (2 ** (attempts - 1)))
        print(f"[Shioaji] Market ticker subscribe failed (display only): {key} attempts={attempts} error={result.get('error')}")
    return subscribed_now


def _market_keys_due() -> bool:
    now = time.time()
    with _state_lock:
        for key in MARKET_TICKER_KEYS:
            state = market_subscriptions.get(key) or {}
            if state.get("epoch") == _session_epoch:
                continue
            if state.get("attempt_epoch") == _session_epoch and now < float(state.get("next_attempt_at") or 0.0):
                continue
            return True
    return False


def schedule_market_ticker_subscriptions() -> bool:
    """Non-blocking watchdog hook: start one background subscribe pass when clear."""
    global _market_subscribe_thread
    if not market_tickers_enabled() or _market_tickers_disabled_reason:
        return False
    if not api or not connected or not _quote_session_up or _process_poisoned or not is_market_hours():
        return False
    if not _market_keys_due():
        return False
    block_reason = _market_subscription_block_reason()
    if block_reason:
        _note_market_skip(block_reason)
        return False
    with _state_lock:
        if _market_subscribe_thread and _market_subscribe_thread.is_alive():
            return False
        thread = threading.Thread(
            target=ensure_market_ticker_subscriptions,
            name="shioaji-market-ticker-subscribe",
            daemon=True,
        )
        _market_subscribe_thread = thread
    thread.start()
    return True


def market_display_snapshot(now: datetime | None = None) -> dict:
    """Read-only market ticker projection; None when missing, stale or from an old session."""
    now = now or get_tw_now()
    max_age = market_display_max_age_seconds()
    result: dict[str, dict | None] = {key: None for key in MARKET_TICKER_KEYS}
    with _state_lock:
        if not connected or _process_poisoned:
            return result
        for key in MARKET_TICKER_KEYS:
            entry = market_ticks.get(key)
            if not entry or entry.get("session_epoch") != _session_epoch:
                continue
            source_time = parse_quote_time(entry.get("timestamp"))
            if source_time is None:
                continue
            age = (now - source_time).total_seconds()
            if age < -5 or age > max_age:
                continue
            result[key] = {
                "code": entry.get("code"),
                "price": entry.get("price"),
                "price_chg": entry.get("price_chg"),
                "change_rate": entry.get("change_rate"),
                "source_time": source_time.isoformat(),
            }
    return result


def market_ticker_health_summary() -> dict:
    with _state_lock:
        tickers = {
            key: {
                "subscribed": (market_subscriptions.get(key) or {}).get("epoch") == _session_epoch,
                "code": (market_subscriptions.get(key) or {}).get("code"),
                "attempts": int((market_subscriptions.get(key) or {}).get("attempts") or 0),
                "last_error": (market_subscriptions.get(key) or {}).get("last_error"),
                "last_tick_at": (market_ticks.get(key) or {}).get("updated_at"),
            }
            for key in MARKET_TICKER_KEYS
        }
        return {
            "enabled": market_tickers_enabled(),
            "disabled_reason": _market_tickers_disabled_reason,
            "last_skip_reason": _market_last_skip_reason,
            "last_skip_at": _market_last_skip_at,
            "subscription_count": len(subscribed) + len(bidask_subscribed) + len(odd_bidask_subscribed) + len(odd_tick_subscribed),
            "subscription_limit": stream_subscription_limit(),
            "tickers": tickers,
        }


def _active_stop_watch(symbol: str, now: float | None = None) -> dict | None:
    current = time.time() if now is None else now
    watch = stop_watches.get(symbol)
    if not watch:
        return None
    if float(watch.get("expires_at_epoch") or 0) <= current:
        stop_watches.pop(symbol, None)
        return None
    return watch


def _stop_breach_webhook_status() -> str:
    if not STOP_BREACH_WEBHOOK_URL:
        return "disabled"
    if not STOP_BREACH_WEBHOOK_TOKEN:
        return "token_missing"
    return "configured"


def _dispatch_stop_breach(payload: dict) -> None:
    if not STOP_BREACH_WEBHOOK_URL:
        return
    if not STOP_BREACH_WEBHOOK_TOKEN:
        with _state_lock:
            current = stop_breaches.get(str(payload.get("intent_key") or ""))
            if current:
                current["webhook_error"] = "stop_breach_webhook_token_missing"
        print("[StopBreach] stop_breach_webhook_token_missing", flush=True)
        return
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {STOP_BREACH_WEBHOOK_TOKEN}",
    }
    request = urllib.request.Request(
        STOP_BREACH_WEBHOOK_URL,
        data=body,
        headers=headers,
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=2.0) as response:
            if int(response.status) < 200 or int(response.status) >= 300:
                raise RuntimeError(f"stop_breach_webhook_http_{response.status}")
        with _state_lock:
            current = stop_breaches.get(str(payload.get("intent_key") or ""))
            if current:
                current["webhook_delivered_at"] = get_tw_now().isoformat()
                current["webhook_error"] = None
    except Exception as exc:
        with _state_lock:
            current = stop_breaches.get(str(payload.get("intent_key") or ""))
            if current:
                current["webhook_error"] = str(exc)[:240]
        print(f"[StopBreach] webhook failed epoch={payload.get('session_epoch')} error={type(exc).__name__}")


def _latch_stop_breach(symbol: str, tick: dict) -> dict | None:
    if tick.get("simtrade"):
        return None
    watch = _active_stop_watch(symbol)
    if not watch:
        return None
    trigger_price = float(tick.get("price") or 0)
    stop_price = float(watch.get("stop_price") or 0)
    if trigger_price <= 0 or stop_price <= 0 or trigger_price > stop_price:
        return None
    intent_key = str(watch.get("intent_key") or "").strip()
    if not intent_key or intent_key in stop_breaches:
        return None
    payload = {
        "schema_version": "paper-stop-breach-v1",
        "intent_key": intent_key,
        "account_id": int(watch.get("account_id") or 1),
        "symbol": symbol,
        "entry_date": watch.get("entry_date"),
        "requested_shares": int(watch.get("requested_shares") or 0),
        "stop_price": stop_price,
        "stop_version": str(watch.get("stop_version") or ""),
        "trigger_price": trigger_price,
        "trigger_time": tick.get("timestamp"),
        "received_at": tick.get("updated_at") or get_tw_now().isoformat(),
        "session_epoch": int(tick.get("session_epoch") or _session_epoch),
        "source": "shioaji_tick_callback",
        "webhook_delivered_at": None,
        "webhook_error": None,
    }
    stop_breaches[intent_key] = payload
    print(f"[StopBreach] latched epoch={payload['session_epoch']}")
    try:
        _stop_breach_dispatch_executor.submit(_dispatch_stop_breach, dict(payload))
    except Exception as exc:
        payload["webhook_error"] = str(exc)[:240]
    return payload


def _handle_quote_session_event(
    resp_code: int,
    event_code: int,
    info: str,
    event: str,
    callback_epoch: int,
) -> None:
    global _quote_session_up, _quote_session_event_code, _quote_session_event_at, _quote_session_event
    now = get_tw_now().isoformat()
    with _state_lock:
        if callback_epoch != _session_epoch or _process_poisoned:
            return
        _quote_session_event_code = int(event_code)
        _quote_session_event_at = now
        _quote_session_event = str(event)
        if int(event_code) in {0, 13}:
            _quote_session_up = True
        elif int(event_code) in {1, 2, 12}:
            _quote_session_up = False
    print(
        f"[Shioaji] Quote session event resp={resp_code} code={event_code} "
        f"up={int(_quote_session_up)} info={info} event={event}"
    )
    if int(event_code) == 13:
        for symbol in active_orderbook_watch_symbols():
            recover_orderbook_symbol_async(symbol, "quote_session_reconnected")
        for symbol in active_orderbook_watch_symbols("odd_lot"):
            recover_orderbook_symbol_async(symbol, "quote_session_reconnected", "odd_lot")


def init_shioaji():
    global api, connected, _session_epoch, _quote_session_up
    if _process_poisoned:
        print("[Shioaji] Refusing init in poisoned process")
        return
    if not API_KEY or not SECRET_KEY:
        print("[Shioaji] Missing API_KEY or SECRET_KEY, skipping init")
        return

    try:
        log_phase("shioaji_import_start")
        import shioaji as sj
        # simulation=True：模擬環境（行情報價可用，不需要「正式環境」權限）
        api = sj.Shioaji(simulation=True)
        log_phase("shioaji_login_start")
        accounts = api.login(
            api_key=API_KEY,
            secret_key=SECRET_KEY,
        )
        with _state_lock:
            _session_epoch += 1
            callback_epoch = _session_epoch
            connected = True
            _quote_session_up = True
        print(f"[Shioaji] Connected. Accounts: {len(accounts)} epoch={callback_epoch}")
        log_phase("shioaji_login_done", epoch=callback_epoch)

        @api.on_event
        def on_quote_session_event(resp_code, event_code, info, event):
            _handle_quote_session_event(resp_code, event_code, info, event, callback_epoch)

        # 設定 tick callback
        @api.on_tick_stk_v1()
        def on_tick(exchange, tick):
            symbol = tick.code
            with _state_lock:
                if callback_epoch != _session_epoch or _process_poisoned:
                    return
                normalized_tick = normalize_stock_tick(tick, callback_epoch)
                tick_lot = "odd_lot" if normalized_tick.get("intraday_odd") else "board_lot"
                if (tick_lot, "tick", symbol) in _unsubscribed_streams:
                    return
                record_stock_tick(symbol, normalized_tick)
                if not normalized_tick.get("intraday_odd"):
                    # F4: Append to rolling buffer (deduped to ~1 entry per minute); real board-lot trades only
                    if not normalized_tick.get("simtrade"):
                        buf = _price_buffer[symbol]
                        now_ts = time.time()
                        if not buf or now_ts - buf[-1][0] >= 30:  # at most 1 entry per 30 sec
                            buf.append((now_ts, normalized_tick["price"]))
                    _latch_stop_breach(symbol, normalized_tick)

        @api.on_bidask_stk_v1()
        def on_bidask(exchange, bidask):
            """Record BidAsk into liveness store (all callbacks) and price store (non-simtrade only).
            bidask_events / odd_bidask_events feed liveness readers (heartbeat, watchdog, health);
            last_bidasks / last_odd_bidasks feed price and orderbook readers."""
            symbol = bidask.code
            intraday_odd = bool(getattr(bidask, "intraday_odd", False))
            lot_type = "odd_lot" if intraday_odd else "board_lot"
            stats_store = _stats_store(lot_type)

            def to_float_list(values):
                return [float(v) for v in list(values or [])]

            def to_int_list(values):
                return [int(v) for v in list(values or [])]

            bid_prices = to_float_list(getattr(bidask, "bid_price", []))
            bid_volumes = to_int_list(getattr(bidask, "bid_volume", []))
            ask_prices = to_float_list(getattr(bidask, "ask_price", []))
            ask_volumes = to_int_list(getattr(bidask, "ask_volume", []))
            bid1 = bid_prices[0] if bid_prices else None
            ask1 = ask_prices[0] if ask_prices else None
            mid = (bid1 + ask1) / 2 if bid1 and ask1 else None
            received_at = datetime.now(TW_TZ).isoformat()

            with _state_lock:
                if callback_epoch != _session_epoch or _process_poisoned:
                    return
                if (lot_type, "bidask", symbol) in _unsubscribed_streams:
                    return
                entry = {
                    "symbol": symbol,
                    "bid_prices": bid_prices,
                    "bid_volumes": bid_volumes,
                    "ask_prices": ask_prices,
                    "ask_volumes": ask_volumes,
                    "price": mid,
                    "timestamp": bidask.datetime.isoformat() if hasattr(bidask, "datetime") else None,
                    "updated_at": received_at,
                    "confirmed_at": received_at,
                    "simtrade": bool(getattr(bidask, "simtrade", False)),
                    "intraday_odd": intraday_odd,
                    "lot_type": lot_type,
                    "session_epoch": callback_epoch,
                }
                record_stock_bidask(symbol, entry, lot_type)
                stat = stats_store.setdefault(symbol, {"event_count": 0})
                stat["event_count"] = int(stat.get("event_count") or 0) + 1
                stat["last_event_at"] = received_at
                stat["last_source_time"] = entry["timestamp"]
                stat["bid_levels"] = len(bid_prices)
                stat["ask_levels"] = len(ask_prices)
                _confirm_orderbook_recovery(symbol, entry, lot_type)

        register_market_callbacks(api, callback_epoch)

    except Exception as e:
        print(f"[Shioaji] Init failed: {e}")
        connected = False
        _quote_session_up = False


def shutdown_shioaji():
    global api, connected, _quote_session_up
    if api and connected:
        try:
            api.logout()
            print("[Shioaji] Logged out")
        except Exception as e:
            print(f"[Shioaji] Logout error: {e}")
    connected = False
    _quote_session_up = False


def subscribe_symbol(
    symbol: str,
    *,
    force_bidask: bool = False,
    lot_type: str = "board_lot",
    allow_cap_eviction: bool | None = None,
):
    """Subscribe without holding callback-state locks across broker SDK calls.

    SA #2 (12/29): when at stream_subscription_limit() (200) and a non-temporary
    (holding/candidate/ordering) symbol needs to subscribe, evict the single
    least-recently-read non-protected symbol to make room; if no evictable symbol
    exists, emit an operational/Discord alert and raise SubscriptionCapacityError.
    SA #3 (12/29): emit a once-per-day alert (dedup-after-send) when total >= 180.
    """
    global api
    symbol = symbol.upper().strip()
    lot_type = normalize_lot_type(lot_type)
    odd_lot = lot_type == "odd_lot"
    if not symbol or not api or not connected or not _quote_session_up or _process_poisoned:
        return False
    if not is_market_hours():
        print(f"[Shioaji] Subscription deferred outside market hours: lot={lot_type}")
        return False

    pair = (lot_type, symbol)

    def subscribe_operation():
        global _tick_subscribe_seq, _subscription_cap_eviction_count
        import shioaji as sj
        current_api = api
        subscribe_epoch = _session_epoch  # the broker session this Tick subscription is made on
        if not current_api or not connected or _process_poisoned:
            return {"ok": False}
        contract = current_api.Contracts.Stocks.get(symbol)
        if not contract:
            print(f"[Shioaji] Contract not found: lot={lot_type}")
            return {"ok": False}

        with _state_lock:
            needed_streams = _streams_needed_for_symbol_locked(symbol, lot_type)
            limit = stream_subscription_limit()
            total_before = _total_subscription_count_locked()
            can_evict = (
                (pair not in _temporary_watch_symbols)
                if allow_cap_eviction is None
                else bool(allow_cap_eviction)
            )

        if needed_streams > 0 and total_before + needed_streams > limit:
            if not can_evict:
                return {
                    "ok": False,
                    "capacity_error": {
                        "reason": "subscription_cap_eviction_disallowed",
                        "total": total_before,
                        "needed": needed_streams,
                        "limit": limit,
                    },
                }
            attempted: set[tuple[str, str]] = set()
            evicted_count = 0
            while True:
                with _state_lock:
                    needed_now = _streams_needed_for_symbol_locked(symbol, lot_type)
                    total_now = _total_subscription_count_locked()
                    deficit = (total_now + needed_now) - limit
                    if deficit <= 0:
                        break
                    candidates = [
                        item
                        for item in _cap_eviction_candidates_locked(
                            exclude_symbol=symbol,
                            exclude_lot_type=lot_type,
                        )
                        if (item[1], item[0]) not in attempted
                    ]
                    if len(attempted) >= CAP_EVICTION_MAX_ATTEMPTS:
                        break
                    if not candidates or sum(streams for _, _, streams in candidates) < deficit:
                        break
                    # Prefer the single least-recently-read non-protected symbol that satisfies deficit.
                    chosen = next(
                        (item for item in candidates if item[2] >= deficit),
                        candidates[0],
                    )
                    victim_sym, victim_lot, _victim_streams = chosen
                attempted.add((victim_lot, victim_sym))
                evict_res = _unsubscribe_symbol_on_lane(
                    victim_sym,
                    victim_lot,
                    check_still_eligible=lambda s=victim_sym, lt=victim_lot: _protected_reason(s, lt) is None,
                    evict_watch=True,
                    log_symbol=False,
                )
                with _state_lock:
                    if evict_res.get("ok"):
                        evicted_count += 1
                        _subscription_cap_eviction_count += 1
                        _cap_evicted_at[(victim_lot, victim_sym)] = time.time()
                    else:
                        _unsubscribe_failed_at[(victim_lot, victim_sym)] = time.time()

            with _state_lock:
                needed_after = _streams_needed_for_symbol_locked(symbol, lot_type)
                total_after = _total_subscription_count_locked()
            if needed_after > 0 and total_after + needed_after > limit:
                return {
                    "ok": False,
                    "capacity_error": {
                        "reason": "subscription_cap_no_evictable_symbol",
                        "total": total_after,
                        "needed": needed_after,
                        "limit": limit,
                    },
                }
            if evicted_count > 0:
                print(
                    f"[Shioaji] Subscription cap eviction: evicted={evicted_count} "
                    f"total_before={total_before} total_after={total_after} limit={limit}",
                    flush=True,
                )

        if not odd_lot:
            with _state_lock:
                tick_needed = symbol not in subscribed
            if tick_needed:
                with _state_lock:
                    _unsubscribed_streams.discard((lot_type, "tick", symbol))
                current_api.quote.subscribe(
                    contract,
                    quote_type=sj.constant.QuoteType.Tick,
                    version=sj.constant.QuoteVersion.v1,
                )
                with _state_lock:
                    subscribed.add(symbol)
                    tick_subscribed_at[symbol] = get_tw_now().isoformat(timespec="milliseconds")
                    _tick_subscribe_seq += 1
                    tick_subscription_epoch[symbol] = subscribe_epoch
                    tick_subscription_generation[symbol] = (
                        f"{PROCESS_INSTANCE_ID}:{subscribe_epoch}:{_tick_subscribe_seq}"
                    )
                if _tick_subscribe_seq == 1:
                    log_phase("first_tick_subscribed")
                # KBAR-NOTRADE-1208: GCS I/O runs on its own thread, never on this subscribe path.
                restore_symbol_bars_async(symbol)
        else:
            # board#816 Rule ① + S2: subscribe odd-lot trades (intraday_odd=True) into a dedicated store
            # so odd-lot books compare against odd-lot ticks only (never board-lot ticks).
            # Wrap independently from BidAsk so a Tick subscribe error logs a warning without blocking BidAsk.
            with _state_lock:
                odd_tick_needed = symbol not in odd_tick_subscribed
            if odd_tick_needed:
                with _state_lock:
                    _unsubscribed_streams.discard((lot_type, "tick", symbol))
                try:
                    current_api.quote.subscribe(
                        contract,
                        quote_type=sj.constant.QuoteType.Tick,
                        version=sj.constant.QuoteVersion.v1,
                        intraday_odd=True,
                    )
                    with _state_lock:
                        odd_tick_subscribed.add(symbol)
                    print("[Shioaji] Odd-lot Tick subscribed")
                except Exception as exc:
                    print(f"[Shioaji] Odd-lot Tick subscribe warning (continuing with BidAsk): error={type(exc).__name__}")

        subscription_store = odd_bidask_subscribed if odd_lot else bidask_subscribed
        with _state_lock:
            already_subscribed = symbol in subscription_store
        if force_bidask and already_subscribed:
            try:
                current_api.quote.unsubscribe(
                    contract,
                    quote_type=sj.constant.QuoteType.BidAsk,
                    version=sj.constant.QuoteVersion.v1,
                    intraday_odd=odd_lot,
                )
            except Exception as exc:
                print(f"[Shioaji] BidAsk unsubscribe failed: lot={lot_type} error={type(exc).__name__}")
            with _state_lock:
                subscription_store.discard(symbol)
            already_subscribed = False

        if not already_subscribed:
            with _state_lock:
                _unsubscribed_streams.discard((lot_type, "bidask", symbol))
            try:
                current_api.quote.subscribe(
                    contract,
                    quote_type=sj.constant.QuoteType.BidAsk,
                    version=sj.constant.QuoteVersion.v1,
                    intraday_odd=odd_lot,
                )
                with _state_lock:
                    subscription_store.add(symbol)
                print(f"[Shioaji] BidAsk subscribed: lot={lot_type}")
            except Exception as exc:
                print(f"[Shioaji] BidAsk subscribe failed: lot={lot_type} error={type(exc).__name__}")
                return {"ok": False}
        return {"ok": True}

    try:
        result = run_streaming_control(
            subscribe_operation,
            f"subscribe:{lot_type}:force={int(force_bidask)}",
        )
    except Exception as exc:
        print(f"[Shioaji] Subscribe failed: lot={lot_type} error={type(exc).__name__}")
        return False

    if isinstance(result, dict) and result.get("capacity_error"):
        raise _record_and_alert_subscription_cap_error(symbol, lot_type, result["capacity_error"])

    ok = bool(result.get("ok")) if isinstance(result, dict) else bool(result)
    _schedule_subscription_warn_alert()
    return ok


def _unsubscribe_symbol_on_lane(
    symbol: str,
    lot_type: str = "board_lot",
    *,
    check_still_eligible=None,
    evict_watch: bool = False,
    log_symbol: bool = True,
) -> dict:
    """Unsubscribe Tick + BidAsk while caller ALREADY owns the run_streaming_control lane.
    Caller must NOT hold _state_lock."""
    global _unsubscribe_success_count, _unsubscribe_failure_count, _last_unsubscribe_at
    symbol = str(symbol or "").strip().upper()
    lot_type = normalize_lot_type(lot_type)
    odd_lot = lot_type == "odd_lot"
    pair = (lot_type, symbol)

    def _resubscribe_after_concurrent_access(current_api, sj, contract, *, resub_tick: bool, resub_bidask: bool) -> None:
        global _tick_subscribe_seq
        subscribe_epoch = _session_epoch
        with _state_lock:
            if resub_tick:
                _unsubscribed_streams.discard((lot_type, "tick", symbol))
            if resub_bidask:
                _unsubscribed_streams.discard((lot_type, "bidask", symbol))
        if resub_tick:
            try:
                if odd_lot:
                    current_api.quote.subscribe(
                        contract,
                        quote_type=sj.constant.QuoteType.Tick,
                        version=sj.constant.QuoteVersion.v1,
                        intraday_odd=True,
                    )
                    with _state_lock:
                        odd_tick_subscribed.add(symbol)
                else:
                    current_api.quote.subscribe(
                        contract,
                        quote_type=sj.constant.QuoteType.Tick,
                        version=sj.constant.QuoteVersion.v1,
                    )
                    with _state_lock:
                        subscribed.add(symbol)
                        tick_subscribed_at[symbol] = get_tw_now().isoformat(timespec="milliseconds")
                        _tick_subscribe_seq += 1
                        tick_subscription_epoch[symbol] = subscribe_epoch
                        tick_subscription_generation[symbol] = (
                            f"{PROCESS_INSTANCE_ID}:{subscribe_epoch}:{_tick_subscribe_seq}"
                        )
            except Exception as exc:
                print(f"[Shioaji] Concurrent-access resubscribe Tick failed: lot={lot_type} error={type(exc).__name__}", flush=True)
        if resub_bidask:
            try:
                current_api.quote.subscribe(
                    contract,
                    quote_type=sj.constant.QuoteType.BidAsk,
                    version=sj.constant.QuoteVersion.v1,
                    intraday_odd=odd_lot,
                )
                with _state_lock:
                    (odd_bidask_subscribed if odd_lot else bidask_subscribed).add(symbol)
            except Exception as exc:
                print(f"[Shioaji] Concurrent-access resubscribe BidAsk failed: lot={lot_type} error={type(exc).__name__}", flush=True)

    import shioaji as sj
    current_api = api
    if not current_api or not connected or not _quote_session_up or _process_poisoned:
        return {"ok": False, "failed": False}

    with _state_lock:
        seq_before = _symbol_activity_seq.get(pair, 0)
        if check_still_eligible is not None and not check_still_eligible():
            return {"ok": False, "aborted": True}
        bidask_store = odd_bidask_subscribed if odd_lot else bidask_subscribed
        tick_store = odd_tick_subscribed if odd_lot else subscribed
        need_bidask = symbol in bidask_store
        need_tick = symbol in tick_store
        if not need_bidask and not need_tick:
            return {"ok": False, "noop": True}

    contract = current_api.Contracts.Stocks.get(symbol)
    if not contract:
        with _state_lock:
            _unsubscribe_failure_count += 1
        print(f"[Shioaji] Unsubscribe failed (contract not found): lot={lot_type}", flush=True)
        return {"ok": False, "failed": True}

    unsubscribed_bidask = False
    if need_bidask:
        try:
            current_api.quote.unsubscribe(
                contract,
                quote_type=sj.constant.QuoteType.BidAsk,
                version=sj.constant.QuoteVersion.v1,
                intraday_odd=odd_lot,
            )
        except Exception as exc:
            with _state_lock:
                _unsubscribe_failure_count += 1
            print(f"[Shioaji] Unsubscribe failed: lot={lot_type} stream=BidAsk error={type(exc).__name__}", flush=True)
            return {"ok": False, "failed": True}
        # Also when the caller already gave up waiting: this lane is still exclusive and the broker did stop
        # the stream. Keeping it in the set would serve a frozen book as live and never resubscribe it.
        with _state_lock:
            _unsubscribed_streams.add((lot_type, "bidask", symbol))
            (odd_bidask_subscribed if odd_lot else bidask_subscribed).discard(symbol)
            _bidask_liveness_store(lot_type).pop(symbol, None)
            _depth_store(lot_type).pop(symbol, None)
            _stats_store(lot_type).pop(symbol, None)
            concurrent = (
                _symbol_activity_seq.get(pair, 0) != seq_before
                or (check_still_eligible is not None and not check_still_eligible())
            )
        unsubscribed_bidask = True
        if concurrent:
            _resubscribe_after_concurrent_access(current_api, sj, contract, resub_tick=False, resub_bidask=True)
            return {"ok": False, "aborted": True}

    if need_tick:
        try:
            current_api.quote.unsubscribe(
                contract,
                quote_type=sj.constant.QuoteType.Tick,
                version=sj.constant.QuoteVersion.v1,
                intraday_odd=odd_lot,
            )
        except Exception as exc:
            with _state_lock:
                _unsubscribe_failure_count += 1
            print(f"[Shioaji] Unsubscribe failed: lot={lot_type} stream=Tick error={type(exc).__name__}", flush=True)
            return {"ok": False, "failed": True}
        with _state_lock:
            _unsubscribed_streams.add((lot_type, "tick", symbol))
            if odd_lot:
                odd_tick_subscribed.discard(symbol)
                last_odd_ticks.pop(symbol, None)
                last_odd_trade_ticks.pop(symbol, None)
            else:
                subscribed.discard(symbol)
                tick_subscribed_at.pop(symbol, None)
                tick_subscription_epoch.pop(symbol, None)
                tick_subscription_generation.pop(symbol, None)
                restored_bar_meta.pop(symbol, None)
                minute_bars.pop(symbol, None)
                last_ticks.pop(symbol, None)
                last_trade_ticks.pop(symbol, None)
                _price_buffer.pop(symbol, None)
                _unsubscribed_today[symbol] = get_tw_now().date().isoformat()
            concurrent = (
                _symbol_activity_seq.get(pair, 0) != seq_before
                or (check_still_eligible is not None and not check_still_eligible())
            )
        if concurrent:
            _resubscribe_after_concurrent_access(
                current_api,
                sj,
                contract,
                resub_tick=True,
                resub_bidask=unsubscribed_bidask,
            )
            return {"ok": False, "aborted": True}

    with _state_lock:
        if evict_watch and (
            _symbol_activity_seq.get(pair, 0) != seq_before
            or (check_still_eligible is not None and not check_still_eligible())
        ):
            late_concurrent = True
        else:
            late_concurrent = False
            if evict_watch:
                watch_store = watched_odd_orderbook_symbols if odd_lot else watched_orderbook_symbols
                was_watched = watch_store.pop(symbol, None) is not None
                was_temp = pair in _temporary_watch_symbols
                _temporary_watch_symbols.discard(pair)
                if was_watched and not was_temp:
                    mark_bar_store_dirty(BAR_STORE_SYMBOLS_KEY)
            _unsubscribe_success_count += 1
            _last_unsubscribe_at = get_tw_now().isoformat(timespec="milliseconds")
            _watch_expired_at.pop(pair, None)
            _symbol_last_read_at.pop(pair, None)
            subscription_recovery.pop(f"{lot_type}:{symbol}", None)
            _unsubscribe_failed_at.pop(pair, None)
    if late_concurrent:
        _resubscribe_after_concurrent_access(
            current_api,
            sj,
            contract,
            resub_tick=need_tick,
            resub_bidask=unsubscribed_bidask,
        )
        return {"ok": False, "aborted": True}
    if log_symbol:
        print(f"[Shioaji] Unsubscribed: lot={lot_type}", flush=True)
    return {"ok": True}


def _unsubscribe_symbol_impl(
    symbol: str,
    lot_type: str = "board_lot",
    *,
    check_still_eligible=None,
    aborted_out: list[bool] | None = None,
    evict_watch: bool = False,
    log_symbol: bool = True,
) -> bool:
    """Unsubscribe Tick + BidAsk via run_streaming_control without holding _state_lock during broker calls."""
    global _unsubscribe_failure_count
    symbol = str(symbol or "").strip().upper()
    lot_type = normalize_lot_type(lot_type)
    if not symbol or not api or not connected or not _quote_session_up or _process_poisoned:
        return False

    timeouts_before = _streaming_control_timeout_count
    try:
        result = run_streaming_control(
            lambda: _unsubscribe_symbol_on_lane(
                symbol,
                lot_type,
                check_still_eligible=check_still_eligible,
                evict_watch=evict_watch,
                log_symbol=log_symbol,
            ),
            f"unsubscribe:{lot_type}",
        )
    except Exception as exc:
        with _state_lock:
            _unsubscribe_failure_count += 1
        print(f"[Shioaji] Unsubscribe failed: lot={lot_type} error={type(exc).__name__}", flush=True)
        return False
    if result is None:
        if _streaming_control_timeout_count > timeouts_before:
            with _state_lock:
                _unsubscribe_failure_count += 1
            print(f"[Shioaji] Unsubscribe timeout: lot={lot_type}", flush=True)
        return False
    if result.get("aborted") and aborted_out is not None:
        aborted_out.append(True)
    return bool(result.get("ok"))


def unsubscribe_symbol(symbol: str, lot_type: str = "board_lot") -> bool:
    """Unsubscribe a symbol's Tick + BidAsk streams for the given lot_type via run_streaming_control."""
    return _unsubscribe_symbol_impl(symbol, lot_type)


def _effective_idle_since_locked(symbol: str, lot_type: str) -> float:
    """Caller holds _state_lock. Effective last-activity timestamp for idle/LRU ordering.
    For board_lot, also respects odd_lot activity while odd_lot is still subscribed or watched (SA #1)."""
    normalized_lot = normalize_lot_type(lot_type)
    pair = (normalized_lot, symbol)
    idle_since = max(_watch_expired_at.get(pair, 0.0), _symbol_last_read_at.get(pair, 0.0))
    if normalized_lot == "board_lot" and (
        symbol in odd_tick_subscribed
        or symbol in odd_bidask_subscribed
        or symbol in watched_odd_orderbook_symbols
    ):
        odd_pair = ("odd_lot", symbol)
        idle_since = max(
            idle_since,
            _watch_expired_at.get(odd_pair, 0.0),
            _symbol_last_read_at.get(odd_pair, 0.0),
        )
    return idle_since


def _auto_unsubscribe_eligible_locked(
    symbol: str,
    lot_type: str,
    now: float | None = None,
) -> bool:
    """Caller holds _state_lock. True iff (symbol, lot_type) may be auto-unsubscribed right now.
    Same bar intraday and post-close: the 160 threshold decides when to cancel, never lowers who may be cancelled,
    so a watched or recently read holding/candidate is kept even when the total stays at or above the threshold."""
    current = time.time() if now is None else now
    normalized_lot = normalize_lot_type(lot_type)
    if _protected_reason(symbol, normalized_lot, now=current) is not None:
        return False
    watch_store = watched_odd_orderbook_symbols if normalized_lot == "odd_lot" else watched_orderbook_symbols
    if symbol in watch_store and watch_store[symbol] >= current:
        return False
    pair = (normalized_lot, symbol)
    expired_at = _watch_expired_at.get(pair)
    if expired_at is None:
        return False
    idle_since = _effective_idle_since_locked(symbol, normalized_lot)
    return (current - idle_since) > unsubscribe_idle_seconds()


def _auto_unsubscribe_candidates(
    now: float | None = None,
    *,
    intraday: bool | None = None,
) -> list[tuple[str, str]]:
    """Return auto-unsubscribe candidates (symbol, lot_type) ordered by least-recently-read / longest-idle first."""
    current = time.time() if now is None else now
    is_intraday = _is_intraday_session() if intraday is None else bool(intraday)
    candidates: list[tuple[float, int, str, str]] = []
    with _state_lock:
        for lot_type, watch_store, sub_sets in (
            ("board_lot", watched_orderbook_symbols, (subscribed, bidask_subscribed)),
            ("odd_lot", watched_odd_orderbook_symbols, (odd_tick_subscribed, odd_bidask_subscribed)),
        ):
            static_symbols = [] if lot_type == "odd_lot" else static_watchlist_symbols()
            for sym, exp in list(watch_store.items()):
                if exp < current and sym not in static_symbols:
                    watch_store.pop(sym, None)
                    subscription_recovery.pop(f"{lot_type}:{sym}", None)
                    _temporary_watch_symbols.discard((lot_type, sym))
                    _watch_expired_at[(lot_type, sym)] = exp

        if is_intraday and _total_subscription_count_locked() < intraday_unsubscribe_threshold():
            return []

        for lot_type, watch_store, sub_sets in (
            ("board_lot", watched_orderbook_symbols, (subscribed, bidask_subscribed)),
            ("odd_lot", watched_odd_orderbook_symbols, (odd_tick_subscribed, odd_bidask_subscribed)),
        ):
            active_subscribed = set().union(*sub_sets)
            lot_priority = 0 if lot_type == "odd_lot" else 1
            for sym in sorted(active_subscribed):
                pair = (lot_type, sym)
                if sym not in watch_store and pair not in _watch_expired_at:
                    _watch_expired_at[pair] = current
                    continue
                if not _auto_unsubscribe_eligible_locked(sym, lot_type, now=current):
                    continue
                # A symbol the broker keeps rejecting must not hold one of the two slots every round.
                if current - _unsubscribe_failed_at.get(pair, 0.0) < UNSUBSCRIBE_RETRY_COOLDOWN_SECONDS:
                    continue
                if is_intraday:
                    sort_ts = _symbol_last_read_at.get(pair, 0.0)
                    if lot_type == "board_lot" and (
                        sym in odd_tick_subscribed
                        or sym in odd_bidask_subscribed
                        or sym in watched_odd_orderbook_symbols
                    ):
                        sort_ts = max(sort_ts, _symbol_last_read_at.get(("odd_lot", sym), 0.0))
                else:
                    sort_ts = _effective_idle_since_locked(sym, lot_type)
                candidates.append((sort_ts, lot_priority, sym, lot_type))
    candidates.sort(key=lambda item: (item[0], item[1], item[2]))
    return [(sym, lot_type) for _, _, sym, lot_type in candidates]


def _auto_unsubscribe_once() -> list[tuple[str, str]]:
    """Watchdog hook:
    - Intraday (09:00-13:30): only when total subscriptions >= 80% of cap (160), evict
      least-recently-read expired + idle symbols (same 60+30 min rule) until total < 160 (max UNSUBSCRIBE_MAX_PER_ROUND per tick).
      Emits a single log record with counts only (no stock ticker symbols).
    - Post-close: unsubscribe expired + idle symbols (60+30 min rule, max UNSUBSCRIBE_MAX_PER_ROUND per tick).
    """
    if not api or not connected or not _quote_session_up or _process_poisoned:
        return []
    if streaming_control_busy():
        return []
    intraday = _is_intraday_session()
    threshold = intraday_unsubscribe_threshold()
    total_before = 0
    if intraday:
        with _state_lock:
            total_before = _total_subscription_count_locked()
        if total_before < threshold:
            return []
    candidates = _auto_unsubscribe_candidates(intraday=intraday)
    if not candidates:
        return []
    unsubscribed: list[tuple[str, str]] = []
    attempts = 0
    for sym, lot_type in candidates:
        if attempts >= UNSUBSCRIBE_MAX_PER_ROUND:
            break
        if intraday:
            with _state_lock:
                if _total_subscription_count_locked() < threshold:
                    break
        if not api or not connected or not _quote_session_up or _process_poisoned or streaming_control_busy():
            break
        attempts += 1
        ok = _unsubscribe_symbol_impl(
            sym,
            lot_type,
            check_still_eligible=lambda s=sym, lt=lot_type: _auto_unsubscribe_eligible_locked(s, lt),
            evict_watch=intraday,
            log_symbol=not intraday,
        )
        if ok:
            unsubscribed.append((sym, lot_type))
        else:
            with _state_lock:
                _unsubscribe_failed_at[(lot_type, sym)] = time.time()
    if intraday and unsubscribed:
        with _state_lock:
            total_after = _total_subscription_count_locked()
        print(
            f"[Shioaji] Intraday auto-unsubscribe: count={len(unsubscribed)} "
            f"total_before={total_before} total_after={total_after} threshold={threshold}",
            flush=True,
        )
    return unsubscribed


def _mark_orderbook_recovery(symbol: str, reason: str, lot_type: str = "board_lot") -> tuple[int, bool]:
    now = time.time()
    recovery_key = f"{normalize_lot_type(lot_type)}:{symbol}"
    with _state_lock:
        state = subscription_recovery.setdefault(recovery_key, {
            "consecutive_failures": 0,
            "last_attempt_at": 0.0,
            "next_attempt_at": 0.0,
            "last_reason": None,
            "inflight": False,
            "last_confirmed_at": None,
        })
        if bool(state.get("inflight")) or now < float(state.get("next_attempt_at") or 0.0):
            return int(state.get("consecutive_failures") or 0), False
        state["consecutive_failures"] = int(state.get("consecutive_failures") or 0) + 1
        state["last_reason"] = reason
        state["last_attempt_at"] = now
        backoff_seconds = min(
            120.0,
            orderbook_recovery_cooldown_seconds() * (2 ** max(0, int(state["consecutive_failures"]) - 1)),
        )
        state["next_attempt_at"] = now + backoff_seconds
        state["inflight"] = True
        return int(state["consecutive_failures"]), True


def _finish_orderbook_recovery(symbol: str, lot_type: str = "board_lot") -> None:
    recovery_key = f"{normalize_lot_type(lot_type)}:{symbol}"
    with _state_lock:
        state = subscription_recovery.get(recovery_key)
        if state:
            state["inflight"] = False
            if not is_market_hours():
                state["consecutive_failures"] = 0
                state["next_attempt_at"] = 0.0
                state["last_reason"] = "deferred_until_market_open"


def _confirm_orderbook_recovery(symbol: str, depth: dict, lot_type: str = "board_lot") -> None:
    bid_prices = list(depth.get("bid_prices") or [])
    ask_prices = list(depth.get("ask_prices") or [])
    if not bid_prices or not ask_prices:
        return
    recovery_key = f"{normalize_lot_type(lot_type)}:{symbol}"
    with _state_lock:
        state = subscription_recovery.setdefault(recovery_key, {})
        state["consecutive_failures"] = 0
        state["next_attempt_at"] = 0.0
        state["last_reason"] = None
        state["last_confirmed_at"] = depth.get("confirmed_at") or depth.get("updated_at")


def reset_shioaji_connection(reason: str) -> bool:
    global api, connected, _quote_session_up, _last_reconnect_attempt_at, _reconnect_count, _last_reconnect_reason, _last_reconnect_at
    if _process_poisoned:
        return False
    if streaming_control_busy():
        print(f"[Shioaji] Reconnect deferred while streaming control is active: {reason}")
        return False
    now = time.time()
    with _state_lock:
        if now - _last_reconnect_attempt_at < reconnect_cooldown_seconds():
            return False
        _last_reconnect_attempt_at = now
        old_api = api
        api = None
        connected = False
        _quote_session_up = False
        subscribed.clear()
        tick_subscribed_at.clear()
        tick_subscription_epoch.clear()
        tick_subscription_generation.clear()
        restored_bar_meta.clear()
        bidask_subscribed.clear()
        odd_bidask_subscribed.clear()
        odd_tick_subscribed.clear()
        last_ticks.clear()
        last_trade_ticks.clear()
        last_odd_ticks.clear()
        last_odd_trade_ticks.clear()
        simtrade_odd_ticks_excluded.clear()
        last_bidasks.clear()
        last_odd_bidasks.clear()
        bidask_events.clear()
        odd_bidask_events.clear()
        bidask_stats.clear()
        odd_bidask_stats.clear()
        subscription_recovery.clear()
        _watch_expired_at.clear()
        _unsubscribed_streams.clear()
        _unsubscribe_failed_at.clear()
        _price_buffer.clear()

    if old_api:
        try:
            old_api.logout()
        except Exception as e:
            print(f"[Shioaji] Logout during reconnect failed: {e}")

    print(f"[Shioaji] Reconnecting realtime channel: {reason}")
    init_shioaji()
    with _state_lock:
        if connected:
            _reconnect_count += 1
            _last_reconnect_reason = reason
            _last_reconnect_at = get_tw_now().isoformat()
    watch_orderbook_symbols([market_risk_proxy_symbol()], ttl_seconds=86_400)
    for symbol in active_orderbook_watch_symbols():
        recover_orderbook_symbol_async(symbol, "post_reconnect_warmup")
    for symbol in active_orderbook_watch_symbols("odd_lot"):
        recover_orderbook_symbol_async(symbol, "post_reconnect_warmup", "odd_lot")
    return connected


def _execute_orderbook_recovery(symbol: str, reason: str, lot_type: str, failures: int) -> None:
    try:
        if failures >= reconnect_after_consecutive_failures():
            print(
                f"[Shioaji] Symbol refresh remains stale; keep session and retry symbol only: "
                f"lot_type={lot_type} failures={failures} reason={reason}"
            )
        subscribe_symbol(symbol, force_bidask=True, lot_type=lot_type)
    except SubscriptionCapacityError as exc:
        print(
            f"[Shioaji] Orderbook recovery blocked by subscription cap: "
            f"{exc}",
            flush=True,
        )
    finally:
        _finish_orderbook_recovery(symbol, lot_type)


def recover_orderbook_symbol(symbol: str, reason: str, lot_type: str = "board_lot") -> None:
    symbol = symbol.upper().strip()
    lot_type = normalize_lot_type(lot_type)
    if not symbol or not _quote_session_up:
        return
    if symbol not in watch_orderbook_symbols([symbol], lot_type=lot_type, preserve_temporary=True):
        return
    if streaming_control_busy():
        return
    failures, should_attempt = _mark_orderbook_recovery(symbol, reason, lot_type)
    if not should_attempt:
        return
    _execute_orderbook_recovery(symbol, reason, lot_type, failures)


def recover_orderbook_symbol_async(symbol: str, reason: str, lot_type: str = "board_lot") -> None:
    symbol = symbol.upper().strip()
    lot_type = normalize_lot_type(lot_type)
    if not symbol or not _quote_session_up:
        return
    if symbol not in watch_orderbook_symbols([symbol], lot_type=lot_type, preserve_temporary=True):
        return
    if streaming_control_busy():
        return
    failures, should_attempt = _mark_orderbook_recovery(symbol, reason, lot_type)
    if not should_attempt:
        return
    thread = threading.Thread(
        target=_execute_orderbook_recovery,
        args=(symbol, reason, lot_type, failures),
        name=f"shioaji-recover-{normalize_lot_type(lot_type)}-{symbol}",
        daemon=True,
    )
    try:
        thread.start()
    except Exception:
        _finish_orderbook_recovery(symbol, lot_type)
        raise


def _watchdog_once() -> None:
    board_symbols = active_orderbook_watch_symbols()
    odd_symbols = active_orderbook_watch_symbols("odd_lot")
    symbols = board_symbols + odd_symbols
    if not symbols:
        _auto_unsubscribe_once()
        _schedule_subscription_warn_alert()
        _schedule_subscription_cap_alert()
        _schedule_watch_cap_alert()
        return
    if not connected:
        reset_shioaji_connection("watchdog_disconnected")
        return
    if not _quote_session_up:
        event_age = _parse_iso_age_seconds(_quote_session_event_at)
        if event_age is not None and event_age > quote_session_reconnect_grace_seconds():
            reset_shioaji_connection(f"watchdog_quote_session_down:{event_age:.1f}s")
        return

    heartbeat_age_ms = quote_stream_heartbeat_age_ms()
    if heartbeat_age_ms is not None and heartbeat_age_ms > reconnect_after_global_stale_seconds() * 1000:
        reset_shioaji_connection(f"watchdog_global_market_stream_stale:{heartbeat_age_ms / 1000:.1f}s")
        return

    for lot_type, target_symbols in (("board_lot", board_symbols), ("odd_lot", odd_symbols)):
        for symbol in target_symbols:
            depth = _liveness_bidask_entry(symbol, lot_type)
            bid_prices = list((depth or {}).get("bid_prices") or [])
            ask_prices = list((depth or {}).get("ask_prices") or [])
            if (
                depth
                and bid_prices
                and ask_prices
                and depth.get("session_epoch") == _session_epoch
            ):
                # BidAsk is event driven. An unchanged book does not need a new
                # callback, and forced unsubscribe/subscribe breaks continuity.
                continue
            reason = "watchdog_waiting_callback" if not depth else "watchdog_subscription_unconfirmed"
            recover_orderbook_symbol(symbol, reason, lot_type)

    _auto_unsubscribe_once()
    _schedule_subscription_warn_alert()
    _schedule_subscription_cap_alert()
    _schedule_watch_cap_alert()


def _watchdog_loop() -> None:
    while not _watchdog_stop.wait(watchdog_interval_seconds()):
        if not is_market_hours():
            try:
                _auto_unsubscribe_once()
            except Exception as e:
                print(f"[Shioaji] Post-close auto-unsubscribe failed: {e}")
            continue
        try:
            _watchdog_once()
        except Exception as e:
            print(f"[Shioaji] Watchdog failed: {e}")
        try:
            schedule_market_ticker_subscriptions()
        except Exception as e:
            print(f"[Shioaji] Market ticker subscribe skipped: {e}")


def start_watchdog() -> None:
    global _watchdog_thread
    if not watchdog_enabled():
        return
    with _state_lock:
        if _watchdog_thread and _watchdog_thread.is_alive():
            return
        _watchdog_stop.clear()
        _watchdog_thread = threading.Thread(target=_watchdog_loop, name="shioaji-orderbook-watchdog", daemon=True)
        _watchdog_thread.start()
        print("[Shioaji] Orderbook watchdog started")


def stop_watchdog() -> None:
    global _watchdog_thread
    _watchdog_stop.set()
    thread = _watchdog_thread
    if thread and thread.is_alive():
        thread.join(timeout=3)
    _watchdog_thread = None


def get_snapshot(symbol: str) -> dict | None:
    """Return a fresh streaming tick snapshot without request-time SDK I/O."""
    if not connected or _process_poisoned:
        return None
    with _state_lock:
        tick = dict(last_trade_ticks.get(symbol) or {})
    if not tick_is_fresh(tick):
        return None
    price = tick.get("price")
    return {
        **tick,
        "symbol": symbol,
        "price": price,
        "last": price,
        "close": price,
        "source": "streaming_tick_cache",
        "source_time": tick.get("timestamp"),
        "received_at": tick.get("updated_at"),
        "quote_age_ms": tick_age_ms(tick),
        "max_quote_age_ms": tick_max_age_ms(),
        "session_epoch": tick.get("session_epoch"),
    }


def _iso_kbar_ts(value) -> str:
    dt = _normalize_kbar_datetime(value)
    if dt is not None:
        return dt.isoformat()
    return str(value)


# ── FastAPI App ─────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: connect to Shioaji
    log_phase("lifespan_start")
    init_shioaji()
    log_phase("init_shioaji_done", connected=connected)
    watch_orderbook_symbols([market_risk_proxy_symbol()], ttl_seconds=86_400)
    static_symbols = active_orderbook_watch_symbols()
    start_watchdog()
    for symbol in static_symbols:
        recover_orderbook_symbol_async(symbol, "startup_warmup")
    # KBAR-NOTRADE-1208: re-subscribe the previous instance's symbols at once (background; no-op when off).
    if bar_store_client() is not None and is_market_hours():
        threading.Thread(target=resubscribe_from_bar_store, name="bar-store-resubscribe", daemon=True).start()
    log_phase("lifespan_ready")
    yield
    # Shutdown (SIGTERM; Cloud Run allows 10 s): log out first so the broker session is released before any GCS I/O,
    # then flush bars within at most 5 s, ending by 8.5 s after SIGTERM even when logout was slow.
    log_phase("shutdown_start")
    shutdown_started = time.monotonic()
    stop_watchdog()
    shutdown_shioaji()
    try:
        flush_bar_store_for_shutdown(round(min(5.0, 8.5 - (time.monotonic() - shutdown_started)), 1))
    except Exception as exc:
        print(f"[BarStore] shutdown flush failed: {type(exc).__name__}: {str(exc)[:120]}", flush=True)
    log_phase("shutdown_done")


_EXPOSE_API_DOCS = ENVIRONMENT != "production" and not IS_CLOUD_RUNTIME
app = FastAPI(
    title="Shioaji Quote Proxy",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs" if _EXPOSE_API_DOCS else None,
    redoc_url="/redoc" if _EXPOSE_API_DOCS else None,
    openapi_url="/openapi.json" if _EXPOSE_API_DOCS else None,
)


# ── Auth Middleware ──────────────────────────────────────────────────────────
def _token_matches(authorization: str | None, expected: str) -> bool:
    if not expected or not isinstance(authorization, str) or not authorization.startswith("Bearer "):
        return False
    presented = authorization[7:].strip()
    if not presented:
        return False
    return hmac.compare_digest(
        presented.encode("utf-8"),
        expected.encode("utf-8"),
    )


def verify_token(authorization: str | None):
    if not SERVICE_TOKEN:
        if ENVIRONMENT == "production" or IS_CLOUD_RUNTIME:
            raise HTTPException(500, "PROXY_SERVICE_TOKEN not configured")
        return  # 未設定 token → 不驗證（開發模式）
    if not isinstance(authorization, str) or not authorization.startswith("Bearer "):
        raise HTTPException(401, "Unauthorized")
    if not _token_matches(authorization, SERVICE_TOKEN):
        raise HTTPException(401, "Invalid token")


def require_service_token(authorization: str | None = Header(default=None)) -> None:
    verify_token(authorization)


def _is_authorized_health_request(authorization: str | None) -> bool:
    if not SERVICE_TOKEN and not HEALTH_READ_TOKEN:
        return ENVIRONMENT != "production" and not IS_CLOUD_RUNTIME
    service_ok = _token_matches(authorization, SERVICE_TOKEN)
    read_ok = _token_matches(authorization, HEALTH_READ_TOKEN)
    return service_ok or read_ok


protected_router = APIRouter(dependencies=[Depends(require_service_token)])


# ── Endpoints ───────────────────────────────────────────────────────────────
def orderbook_recovery_health_summary() -> dict:
    now = time.time()
    market_hours = is_market_hours()
    with _state_lock:
        rows = [
            {
                "key": key,
                "consecutive_failures": int(state.get("consecutive_failures") or 0),
                "inflight": bool(state.get("inflight")),
                "retry_in_ms": max(0, int((float(state.get("next_attempt_at") or 0.0) - now) * 1000)),
                "last_reason": state.get("last_reason"),
                "last_confirmed_at": state.get("last_confirmed_at"),
            }
            for key, state in subscription_recovery.items()
        ]
    active = [row for row in rows if market_hours and (row["inflight"] or row["consecutive_failures"] > 0)]
    return {
        "tracked_symbols": len(rows),
        "market_hours": market_hours,
        "status": "active" if market_hours else "deferred_until_market_open",
        "active_recoveries": sum(1 for row in active if row["inflight"]),
        "backoff_symbols": sum(1 for row in active if row["retry_in_ms"] > 0),
        "samples": active[:12],
    }


@app.get("/health")
def health(authorization: str | None = Header(default=None)):
    status_value = (
        "poisoned" if _process_poisoned
        else "disconnected" if not connected
        else "reconnecting" if not _quote_session_up
        else "ok"
    )
    if not _is_authorized_health_request(authorization):
        return {
            "status": status_value,
            "service": "shioaji-proxy",
            "ok": status_value == "ok",
        }
    orderbook_health = orderbook_health_summary()
    market_hours = is_market_hours()
    watchdog_alive = bool(_watchdog_thread and _watchdog_thread.is_alive())
    subscription_healthy = bool(
        connected
        and _quote_session_up
        and not _process_poisoned
        and watchdog_alive
        and (
            not market_hours
            or (len(subscribed) > 0 and len(bidask_subscribed) > 0)
        )
    )
    execution_ready = bool(
        subscription_healthy
        and _session_epoch > 0
        and (
            not market_hours
            or (len(last_ticks) > 0 and int(orderbook_health.get("fresh_bidasks") or 0) > 0)
        )
    )
    return {
        "status": status_value,
        "service": "shioaji-proxy",
        "ok": status_value == "ok",
        "connected": connected,
        "quote_session_up": _quote_session_up,
        "quote_session_event_code": _quote_session_event_code,
        "quote_session_event_at": _quote_session_event_at,
        "quote_session_event": _quote_session_event,
        "process_poisoned": _process_poisoned,
        "process_poison_reason": _process_poison_reason,
        "process_poisoned_at": _process_poisoned_at,
        "broker_query_timeout_count": _broker_query_timeout_count,
        "streaming_control_busy": streaming_control_busy(),
        "streaming_control_timeout_count": _streaming_control_timeout_count,
        "last_streaming_control_timeout_label": _last_streaming_control_timeout_label,
        "last_streaming_control_timeout_at": _last_streaming_control_timeout_at,
        "session_epoch": _session_epoch,
        "bar_store": {"enabled": bool(bar_store_bucket()), **bar_store_stats},
        "subscribed_count": len(subscribed),
        "bidask_subscribed_count": len(bidask_subscribed),
        "odd_bidask_subscribed_count": len(odd_bidask_subscribed),
        "odd_tick_subscribed_count": len(odd_tick_subscribed),
        "unsubscribe_success_count": _unsubscribe_success_count,
        "unsubscribe_failure_count": _unsubscribe_failure_count,
        "last_unsubscribe_at": _last_unsubscribe_at,
        "stream_subscription_limit": stream_subscription_limit(),
        "subscription_warn_threshold": subscription_warn_threshold(),
        "subscription_warn_alert_date": _subscription_warn_alert_date,
        "subscription_warn_alert_count": _subscription_warn_alert_count,
        "subscription_cap_eviction_count": _subscription_cap_eviction_count,
        "watch_cap_eviction_count": _watch_cap_eviction_count,
        "subscription_capacity_error_count": _subscription_capacity_error_count,
        "protected_holdings_count": protected_holdings_count(),
        "last_subscription_alert_at": _last_subscription_alert_at,
        "last_subscription_alert_type": _last_subscription_alert_type,
        "discord_alert_configured": bool(_discord_webhook_url()),
        "total_subscription_count": sum(subscription_counts().values()),
        "undelivered_alerts": undelivered_alerts_summary(),
        "cached_ticks": len(last_ticks),
        "cached_odd_ticks": len(last_odd_ticks),
        "cached_bidasks": len(last_bidasks),
        "cached_odd_bidasks": len(last_odd_bidasks),
        "bidask_event_symbols": len(bidask_stats),
        **simtrade_bidask_health_fields(),
        "auth_configured": bool(SERVICE_TOKEN),
        "health_read_token_configured": bool(HEALTH_READ_TOKEN),
        "stop_breach_webhook": _stop_breach_webhook_status(),
        "market_hours": market_hours,
        "watchdog_enabled": watchdog_enabled(),
        "watchdog_alive": watchdog_alive,
        "orderbook_watch": orderbook_health,
        "orderbook_recovery": orderbook_recovery_health_summary(),
        "market_tickers": market_ticker_health_summary(),
        "subscription_healthy": subscription_healthy,
        "execution_ready": execution_ready,
        "reconnect_count": _reconnect_count,
        "last_reconnect_at": _last_reconnect_at,
        "last_reconnect_reason": _last_reconnect_reason,
        "tw_time": get_tw_now().isoformat(),
        # Baked in at build time (shioaji-proxy/Dockerfile); exposed only on authenticated /health.
        "provenance": {
            "sourceSha": os.environ.get("STOCKVISION_SOURCE_SHA", ""),
            "schema": "v1",
        },
    }


def _quote_miss_diagnostics(symbol: str) -> dict:
    with _state_lock:
        tick = dict(last_trade_ticks.get(symbol) or {}) or None
        raw_tick = last_ticks.get(symbol)
    simtrade_only = bool(raw_tick and (tick is None or raw_tick.get("simtrade")))
    return {
        "status": "stale_tick" if tick else "no_tick",
        "quote_age_ms": tick_age_ms(tick),
        "max_quote_age_ms": tick_max_age_ms(),
        "session_epoch": _session_epoch,
        "simtrade_only": simtrade_only,
    }


@protected_router.get("/quote/{symbol}")
def quote(symbol: str, authorization: str | None = Header(default=None)):
    """單支 execution 報價；只讀 streaming tick cache。"""
    verify_token(authorization)
    symbol = symbol.upper().strip()
    _record_symbol_read(symbol, "board_lot")
    snap = get_snapshot(symbol)
    if snap:
        return {"status": "ok", "source": "streaming_tick_cache", "data": snap}

    cap_err = _check_subscription_cap_admission(symbol, "board_lot", allow_cap_eviction=True)
    if cap_err is not None:
        _record_and_alert_subscription_cap_error(symbol, "board_lot", cap_err)
        raise HTTPException(429, {
            "status": "subscription_limit_exceeded",
            "error": cap_err["reason"],
            "symbol": symbol,
            "total_subscriptions": cap_err["total"],
            "limit": cap_err["limit"],
            "session_epoch": _session_epoch,
            "process_poisoned": _process_poisoned,
        })

    watch_orderbook_symbols([symbol])
    recover_orderbook_symbol_async(symbol, "quote_cache_miss")
    diag = _quote_miss_diagnostics(symbol)
    raise HTTPException(503, {
        **diag,
        "symbol": symbol,
        "process_poisoned": _process_poisoned,
    })


class BatchRequest(BaseModel):
    symbols: list[str]
    lot_type: str = "board_lot"
    temporary: bool = False
    odd_lot_book_max_age_ms: int | None = None
    odd_lot_connection_alive_max_age_ms: int | None = None
    odd_lot_stale_board_price_max_ticks: int | None = None


class UnwatchRequest(BaseModel):
    symbols: list[str]
    lot_type: str = "board_lot"

class StopWatchItem(BaseModel):
    intent_key: str
    account_id: int = 1
    symbol: str
    entry_date: str | None = None
    requested_shares: int
    stop_price: float
    stop_version: str


class StopWatchRequest(BaseModel):
    watches: list[StopWatchItem]
    ttl_seconds: int = 180


class StopBreachRequest(BaseModel):
    intent_keys: list[str] | None = None



@protected_router.post("/quotes")
def batch_quotes(req: BatchRequest, authorization: str | None = Header(default=None)):
    """批次 execution 報價；只讀 streaming tick cache。"""
    verify_token(authorization)
    results: dict[str, dict] = {}
    errors: dict[str, dict] = {}

    reserved_deficit = 0
    reserved_symbols: set[str] = set()
    for symbol in req.symbols:
        symbol = symbol.upper().strip()
        _record_symbol_read(symbol, "board_lot")
        snap = get_snapshot(symbol)
        if snap:
            results[symbol] = snap
        else:
            if symbol not in reserved_symbols:
                cap_err = _check_subscription_cap_admission(
                    symbol,
                    "board_lot",
                    allow_cap_eviction=True,
                    extra_deficit=reserved_deficit,
                )
                if cap_err is not None:
                    _record_and_alert_subscription_cap_error(symbol, "board_lot", cap_err)
                    errors[symbol] = {
                        "status": "subscription_limit_exceeded",
                        "error": cap_err["reason"],
                        "total_subscriptions": cap_err["total"],
                        "limit": cap_err["limit"],
                        "session_epoch": _session_epoch,
                    }
                    continue
                with _state_lock:
                    reserved_deficit += _streams_needed_for_symbol_locked(symbol, "board_lot")
                reserved_symbols.add(symbol)
            watch_orderbook_symbols([symbol])
            recover_orderbook_symbol_async(symbol, "batch_quote_cache_miss")
            errors[symbol] = _quote_miss_diagnostics(symbol)

    return {
        "status": "ok" if not errors else "partial" if results else "empty",
        "count": len(results),
        "error_count": len(errors),
        "data": results,
        "errors": errors,
        "source": "streaming_tick_cache",
        "session_epoch": _session_epoch,
    }


@protected_router.post("/display-quotes")
def display_quotes(req: BatchRequest, authorization: str | None = Header(default=None)):
    """Display only: no SDK calls, subscriptions, recovery or executable order book."""
    verify_token(authorization)
    symbols = list(dict.fromkeys(req.symbols))
    if len(symbols) > 20:
        raise HTTPException(400, "display_symbol_limit")
    for symbol in symbols:
        _record_symbol_read(symbol, "board_lot")
    data = {}
    now = get_tw_now()
    with _state_lock:
        if connected and not _process_poisoned:
            for symbol in symbols:
                tick = last_trade_ticks.get(symbol) or {}
                source_time = parse_quote_time(tick.get("timestamp"))
                if (source_time is None or tick.get("session_epoch") != _session_epoch
                        or not 0 <= (now - source_time).total_seconds() <= 90):
                    continue
                data[symbol] = {key: tick.get(key) for key in
                                ("price", "price_chg", "change_rate", "timestamp")}
                data[symbol]["source_time"] = source_time.isoformat()
    return {
        "data": data,
        "market": market_display_snapshot(now) if market_tickers_enabled() else None,
        "source": "streaming_display_cache",
        "executable": False,
    }


@protected_router.post("/snapshots")
def batch_snapshots(req: BatchRequest, authorization: str | None = Header(default=None)):
    """相容 alias；execution snapshot 同樣只讀 streaming tick cache。"""
    return batch_quotes(req, authorization)

@protected_router.post("/execution/stop-watches")
def register_stop_watches(req: StopWatchRequest, authorization: str | None = Header(default=None)):
    """Register position stops evaluated synchronously inside the Tick callback.

    2026-12-13 盤點：repo 內沒有註冊者，Worker 不呼叫；依 board#545 Q2 採 A 保留並加上試撮過濾。
    """
    verify_token(authorization)
    now = time.time()
    ttl_seconds = max(30, min(int(req.ttl_seconds), 900))
    registered: list[str] = []
    capacity_errors: dict[str, dict] = {}
    reserved_deficit = 0
    reserved_symbols: set[str] = set()
    for item in req.watches:
        symbol = item.symbol.upper().strip()
        intent_key = item.intent_key.strip()
        if not symbol or not intent_key or item.stop_price <= 0 or item.requested_shares <= 0:
            continue
        if symbol not in reserved_symbols:
            cap_err = _check_subscription_cap_admission(
                symbol,
                "board_lot",
                allow_cap_eviction=True,
                extra_deficit=reserved_deficit,
            )
            if cap_err is not None:
                _record_and_alert_subscription_cap_error(symbol, "board_lot", cap_err)
                capacity_errors[symbol] = {
                    "status": "subscription_limit_exceeded",
                    "reason": cap_err["reason"],
                    "total_subscriptions": cap_err["total"],
                    "limit": cap_err["limit"],
                }
                continue
            with _state_lock:
                reserved_deficit += _streams_needed_for_symbol_locked(symbol, "board_lot")
            reserved_symbols.add(symbol)
        with _state_lock:
            stop_watches[symbol] = {
                "intent_key": intent_key,
                "account_id": item.account_id,
                "symbol": symbol,
                "entry_date": item.entry_date,
                "requested_shares": item.requested_shares,
                "stop_price": item.stop_price,
                "stop_version": item.stop_version,
                "expires_at_epoch": now + ttl_seconds,
                "registered_at": get_tw_now().isoformat(),
                "session_epoch": _session_epoch,
            }
            registered.append(symbol)
            watch_orderbook_symbols([symbol], ttl_seconds=ttl_seconds)
    if capacity_errors and not registered:
        raise HTTPException(429, {
            "status": "error",
            "error": "subscription_limit_exceeded",
            "capacity_errors": capacity_errors,
            "session_epoch": _session_epoch,
            "tw_time": get_tw_now().isoformat(),
        })
    for symbol in registered:
        recover_orderbook_symbol_async(symbol, "position_stop_watch")
    response = {
        "status": "partial" if capacity_errors else "ok",
        "registered": len(registered),
        "symbols": registered,
        "ttl_seconds": ttl_seconds,
        "session_epoch": _session_epoch,
        "tw_time": get_tw_now().isoformat(),
    }
    if capacity_errors:
        response["capacity_errors"] = capacity_errors
    return response


@protected_router.post("/execution/stop-breaches")
def read_stop_breaches(req: StopBreachRequest, authorization: str | None = Header(default=None)):
    """Return latched breaches without consuming them; Worker D1 is the durable owner."""
    verify_token(authorization)
    keys = {key.strip() for key in (req.intent_keys or []) if key.strip()}
    with _state_lock:
        data = [
            dict(payload)
            for key, payload in stop_breaches.items()
            if not keys or key in keys
        ]
    return {
        "status": "ok",
        "count": len(data),
        "data": data,
        "session_epoch": _session_epoch,
        "tw_time": get_tw_now().isoformat(),
    }



@protected_router.get("/snapshot/{symbol}")
def snapshot_endpoint(symbol: str, authorization: str | None = Header(default=None)):
    """強制用 snapshot API 取最新值（繞過 tick cache）"""
    verify_token(authorization)
    symbol = symbol.upper().strip()
    _record_symbol_read(symbol, "board_lot")
    snap = get_snapshot(symbol)
    if snap:
        return {"status": "ok", "data": snap}
    raise HTTPException(404, f"No snapshot for {symbol}")


@protected_router.get("/kbars/{symbol}")
def kbars_endpoint(
    symbol: str,
    start: str | None = None,
    end: str | None = None,
    limit: int = 3000,
    authorization: str | None = Header(default=None),
):
    """Completed 1-minute bars from streaming cache during execution hours."""
    verify_token(authorization)
    symbol = symbol.upper().strip()
    _record_symbol_read(symbol, "board_lot")
    end_date = end or get_tw_now().date().isoformat()
    start_date = start or (get_tw_now() - timedelta(days=7)).date().isoformat()
    today = get_tw_now().date().isoformat()
    if start_date == today and end_date == today:
        rows, continuity = streaming_kbars_snapshot(symbol, start_date, end_date, limit)
        if not rows:
            watch_orderbook_symbols([symbol])
            recover_orderbook_symbol_async(symbol, "streaming_bar_cache_miss")
        subscribed_at = continuity["subscribed_at"]
        return {
            "status": "ok" if rows else "empty",
            "symbol": symbol,
            "start": start_date,
            "end": end_date,
            "count": len(rows),
            "data": rows,
            "source": "streaming_tick_accumulator",
            "completed_only": True,
            "subscribed_at": subscribed_at,
            "session_epoch": continuity["session_epoch"],
            # KBAR-NOTRADE-1208 (optional): evidence that the Tick stream was continuous, so a
            # minute without a bar can be read as a minute without trades.
            "tick_continuity": continuity,
        }
    raise HTTPException(503, {
        "status": "research_service_required",
        "message": "Historical kbars are isolated from the execution broker session",
        "symbol": symbol,
        "start": start_date,
        "end": end_date,
        "session_epoch": _session_epoch,
    })


# ── F4: Trend endpoint（買入二次確認用）────────────────────────────────────
@protected_router.get("/trend/{symbol}")
def trend(symbol: str, minutes: int = 5, authorization: str | None = Header(default=None)):
    """回傳近 N 分鐘價格趨勢（slope + prices），用於買入二次確認。"""
    verify_token(authorization)
    symbol = symbol.upper().strip()
    _record_symbol_read(symbol, "board_lot")
    buf = _price_buffer.get(symbol, deque())
    cutoff = time.time() - minutes * 60
    recent = [(ts, px) for ts, px in buf if ts >= cutoff]

    if len(recent) >= 2:
        slope_5min = (recent[-1][1] - recent[0][1]) / recent[0][1]  # 5 min return
    elif symbol in last_trade_ticks:
        # 沒有 rolling buffer 但有真成交 tick → 用 snapshot fallback
        snap = get_snapshot(symbol)
        slope_5min = snap["change_rate"] / 100 if snap and snap.get("change_rate") is not None else 0
    else:
        slope_5min = 0

    return {
        "symbol": symbol,
        "slope_5min": round(slope_5min, 6),
        "prices": [px for _, px in recent],
        "count": len(recent),
        "minutes": minutes,
    }


# ── Market Risk：盤中即時大盤風險 ──────────────────────────────────────────
# 用加權指數 snapshot 計算即時風險等級
# Worker intraday-check 觸價前讀此 endpoint
_market_risk_cache: dict = {}
_market_risk_ts: float = 0

@protected_router.get("/market-risk")
def market_risk(authorization: str | None = Header(default=None)):
    """
    Execution-safe market risk. Reads a subscribed ETF proxy tick only and
    never performs a request-time Shioaji SDK call.
    """
    verify_token(authorization)
    global _market_risk_cache, _market_risk_ts

    symbol = market_risk_proxy_symbol()
    with _state_lock:
        tick = dict(last_trade_ticks.get(symbol) or {})
    if not connected or _process_poisoned or not tick_is_fresh(tick):
        watch_orderbook_symbols([symbol], ttl_seconds=86_400)
        recover_orderbook_symbol_async(symbol, "market_risk_cache_miss")
        return {
            "status": "error",
            "message": "market_risk_stream_unavailable",
            "risk_level": "unknown",
            "source": "streaming_tick_cache",
            "proxy_symbol": symbol,
            "quote_age_ms": tick_age_ms(tick),
            "session_epoch": _session_epoch,
        }

    close = float(tick.get("price") or 0)
    change_rate = float(tick.get("change_rate") or 0)
    total_volume = int(tick.get("total_volume") or 0)
    risk_level = "low"
    risk_reasons = []
    if change_rate <= -2.0:
        risk_level = "high"
        risk_reasons.append(f"市場代理跌 {change_rate:.1f}%（急跌）")
    elif change_rate <= -1.0:
        risk_level = "medium"
        risk_reasons.append(f"市場代理跌 {change_rate:.1f}%")

    result = {
        "status": "ok",
        "risk_level": risk_level,
        "index_price": close,
        "change_rate": round(change_rate, 2),
        "total_volume": total_volume,
        "risk_reasons": risk_reasons,
        "updated_at": tick.get("updated_at"),
        "source_time": tick.get("timestamp"),
        "quote_age_ms": tick_age_ms(tick),
        "source": "streaming_tick_cache",
        "proxy_symbol": symbol,
        "session_epoch": tick.get("session_epoch"),
    }
    _market_risk_cache = result
    _market_risk_ts = time.time()
    return result


# ── 五檔報價 + Orderbook Features ─────────────────────────────────────────
def _orderbook_diagnostic(
    symbol: str,
    status: str,
    depth: dict | None = None,
    message: str | None = None,
    lot_type: str = "board_lot",
    *,
    odd_lot_max_age_ms: int | None = None,
    odd_lot_connection_alive_ms: int | None = None,
    odd_lot_stale_board_max_ticks: int | None = None,
) -> dict:
    lot_type = normalize_lot_type(lot_type)
    stat = _stats_store(lot_type).get(symbol, {})
    subscription_store = odd_bidask_subscribed if lot_type == "odd_lot" else bidask_subscribed
    liveness = _bidask_liveness_store(lot_type).get(symbol)
    source_time = orderbook_source_time(depth)
    confirmation_time, confirmation_mode = orderbook_effective_confirmation(
        depth,
        symbol,
        lot_type,
        odd_lot_max_age_ms=odd_lot_max_age_ms,
        odd_lot_connection_alive_ms=odd_lot_connection_alive_ms,
        odd_lot_stale_board_max_ticks=odd_lot_stale_board_max_ticks,
    )
    liveness_updated_at = liveness.get("updated_at") if liveness else None
    heartbeat_age_ms = quote_stream_heartbeat_age_ms()
    conn_alive_limit_ms = odd_lot_connection_alive_max_age_ms(odd_lot_connection_alive_ms)
    odd_book_limit_ms = odd_lot_book_max_age_ms(odd_lot_max_age_ms)
    stale_board_max_ticks = odd_lot_stale_board_price_max_ticks(odd_lot_stale_board_max_ticks)
    if lot_type == "odd_lot":
        # board#816 SPEC Supplement #3: EVERY odd-lot 503 (deviates >X ticks, >600s, connection dead,
        # one-sided book, waiting callback) carries same-day same-session board_trade_price + timestamp
        # + age so Worker can still evaluate stop-loss / TP / P9 / NAV read-only without filling.
        board_tick_price, board_tick_source, board_tick_age_ms = _same_session_trade_tick(last_trade_ticks, symbol)
    else:
        board_tick_price, board_tick_source = _fresh_trade_tick(last_trade_ticks, symbol, max_age_ms=10_000)
        board_tick_age_ms = (
            int(max(0, (get_tw_now() - board_tick_source).total_seconds() * 1000))
            if board_tick_source is not None
            else None
        )
    return {
        "status": status,
        "symbol": symbol,
        "lot_type": lot_type,
        "depth_available": False,
        "message": message,
        "source_time": source_time.isoformat() if source_time else None,
        "received_at": depth.get("updated_at") if depth else liveness_updated_at,
        "liveness_updated_at": liveness_updated_at,
        "confirmed_at": confirmation_time.isoformat() if confirmation_time else None,
        "symbol_confirmed_at": (depth or {}).get("confirmed_at") or (depth or {}).get("updated_at"),
        "confirmation_mode": confirmation_mode,
        "stream_heartbeat_age_ms": heartbeat_age_ms,
        "stream_activity_age_ms": heartbeat_age_ms,
        "odd_lot_connection_alive": odd_lot_connection_is_alive(heartbeat_age_ms, conn_alive_limit_ms),
        "odd_lot_connection_alive_max_age_ms": conn_alive_limit_ms,
        "odd_lot_book_max_age_ms": odd_book_limit_ms,
        "odd_lot_stale_board_price_max_ticks": stale_board_max_ticks,
        "board_trade_price": board_tick_price,
        "board_trade_source_time": board_tick_source.isoformat() if board_tick_source else None,
        "board_trade_age_ms": board_tick_age_ms,
        "quote_age_ms": orderbook_age_ms(
            depth,
            symbol,
            lot_type,
            odd_lot_max_age_ms=odd_lot_max_age_ms,
            odd_lot_connection_alive_ms=odd_lot_connection_alive_ms,
            odd_lot_stale_board_max_ticks=odd_lot_stale_board_max_ticks,
        ),
        "symbol_confirmation_age_ms": orderbook_symbol_confirmation_age_ms(depth),
        "source_age_ms": orderbook_source_age_ms(depth),
        "static_source_max_age_ms": static_book_max_source_age_ms(lot_type, odd_lot_max_age_ms),
        "max_quote_age_ms": orderbook_max_age_ms(),
        "refresh_wait_seconds": orderbook_refresh_wait_seconds(),
        "subscribed": symbol in subscribed,
        "odd_tick_subscribed": symbol in odd_tick_subscribed,
        "bidask_subscribed": symbol in subscription_store,
        "bid_levels": len((depth or {}).get("bid_prices") or []),
        "ask_levels": len((depth or {}).get("ask_prices") or []),
        "bidask_event_count": int(stat.get("event_count") or 0),
        "last_bidask_event_at": stat.get("last_event_at"),
        "last_bidask_source_time": stat.get("last_source_time"),
        "simtrade_active": simtrade_active(symbol, lot_type),
        "simtrade_only": simtrade_only(symbol, lot_type),
        "simtrade_bidasks_excluded": simtrade_bidask_excluded_count(symbol, lot_type),
        "session_epoch": _session_epoch,
        "process_poisoned": _process_poisoned,
    }


def _wait_for_fresh_orderbook(
    symbol: str,
    lot_type: str,
    *,
    odd_lot_max_age_ms: int | None = None,
    odd_lot_connection_alive_ms: int | None = None,
    odd_lot_stale_board_max_ticks: int | None = None,
) -> dict | None:
    deadline = time.monotonic() + orderbook_refresh_wait_seconds()
    depth_store = _depth_store(lot_type)
    while time.monotonic() < deadline:
        with _state_lock:
            if simtrade_active(symbol, lot_type) or simtrade_only(symbol, lot_type):
                return None
            depth = dict(depth_store.get(symbol) or {})
        if depth and orderbook_is_fresh(
            depth,
            symbol,
            lot_type,
            odd_lot_max_age_ms=odd_lot_max_age_ms,
            odd_lot_connection_alive_ms=odd_lot_connection_alive_ms,
            odd_lot_stale_board_max_ticks=odd_lot_stale_board_max_ticks,
        ):
            return depth
        time.sleep(0.05)
    with _state_lock:
        depth = dict(depth_store.get(symbol) or {})
    return depth or None


def _orderbook_payload(
    symbol: str,
    *,
    refresh: bool = True,
    lot_type: str = "board_lot",
    temporary: bool = False,
    odd_lot_max_age_ms: int | None = None,
    odd_lot_connection_alive_ms: int | None = None,
    odd_lot_stale_board_max_ticks: int | None = None,
) -> tuple[int, dict]:
    symbol = symbol.upper().strip()
    lot_type = normalize_lot_type(lot_type)
    depth_store = _depth_store(lot_type)
    stats_store = _stats_store(lot_type)
    diag_kw = {
        "odd_lot_max_age_ms": odd_lot_max_age_ms,
        "odd_lot_connection_alive_ms": odd_lot_connection_alive_ms,
        "odd_lot_stale_board_max_ticks": odd_lot_stale_board_max_ticks,
    }
    try:
        if not api or not connected:
            return 503, _orderbook_diagnostic(symbol, "proxy_disconnected", message="Shioaji not connected", lot_type=lot_type, **diag_kw)

        cap_err = _check_subscription_cap_admission(symbol, lot_type, allow_cap_eviction=not temporary)
        if cap_err is not None:
            _record_and_alert_subscription_cap_error(symbol, lot_type, cap_err)
            return 429, _orderbook_diagnostic(
                symbol,
                "subscription_limit_exceeded",
                message=(
                    f"Stream subscription limit reached ({cap_err['total']}/{cap_err['limit']}): "
                    f"{cap_err['reason']}"
                ),
                lot_type=lot_type,
                **diag_kw,
            )

        accepted = (
            watch_orderbook_symbols([symbol], lot_type=lot_type, temporary=True)
            if temporary
            else watch_orderbook_symbols([symbol], lot_type=lot_type)
        )
        if symbol not in accepted:
            return 429, _orderbook_diagnostic(
                symbol,
                "watch_capacity_exceeded",
                message=f"Orderbook watch capacity is {orderbook_watch_capacity(lot_type)}",
                lot_type=lot_type,
                **diag_kw,
            )
        is_simtrade_only = simtrade_only(symbol, lot_type)
        if is_simtrade_only:
            return 503, _orderbook_diagnostic(
                symbol,
                "simtrade_only",
                depth=None,
                message="Only simtrade BidAsk callbacks have arrived in this session",
                lot_type=lot_type,
                **diag_kw,
            )
        if simtrade_active(symbol, lot_type):
            return 503, _orderbook_diagnostic(
                symbol,
                "simtrade_active",
                depth=None,
                message="Latest BidAsk callback is simtrade (auction/stabilization)",
                lot_type=lot_type,
                **diag_kw,
            )
        depth = depth_store.get(symbol)
        complete_session_book = bool(depth and depth.get("bid_prices") and depth.get("ask_prices")
                                     and depth.get("session_epoch") == _session_epoch)
        if refresh and not complete_session_book and (not depth or not orderbook_is_fresh(depth, symbol, lot_type, **diag_kw)):
            recover_orderbook_symbol_async(
                symbol,
                "request_waiting_callback" if not depth else "request_stale_depth",
                lot_type,
            )
            depth = _wait_for_fresh_orderbook(symbol, lot_type, **diag_kw)
            if simtrade_only(symbol, lot_type):
                return 503, _orderbook_diagnostic(
                    symbol,
                    "simtrade_only",
                    depth=None,
                    message="Only simtrade BidAsk callbacks have arrived in this session",
                    lot_type=lot_type,
                    **diag_kw,
                )
            if simtrade_active(symbol, lot_type):
                return 503, _orderbook_diagnostic(
                    symbol,
                    "simtrade_active",
                    depth=None,
                    message="Latest BidAsk callback is simtrade (auction/stabilization)",
                    lot_type=lot_type,
                    **diag_kw,
                )

        if not depth:
            with _state_lock:
                cap_rej = dict(orderbook_watch_rejections.get(f"{lot_type}:{symbol}") or {})
            if cap_rej.get("reason") == "subscription_limit_exceeded":
                return 429, _orderbook_diagnostic(
                    symbol,
                    "subscription_limit_exceeded",
                    message=(
                        f"Stream subscription limit reached "
                        f"({cap_rej.get('total_subscriptions')}/{cap_rej.get('limit')}): "
                        f"{cap_rej.get('detail')}"
                    ),
                    lot_type=lot_type,
                    **diag_kw,
                )
            return 503, _orderbook_diagnostic(
                symbol,
                "waiting_callback",
                message="BidAsk subscribed but no depth callback has reached cache yet",
                lot_type=lot_type,
                **diag_kw,
            )

        if not orderbook_is_fresh(depth, symbol, lot_type, **diag_kw):
            # board#816 S1: when an odd-lot book exceeds the single-symbol max age (600s),
            # trigger a rate-limited re-subscribe attempt so a dropped subscription can self-heal.
            _, stale_mode = orderbook_effective_confirmation(depth, symbol, lot_type, **diag_kw)
            if lot_type == "odd_lot" and stale_mode == "odd_lot_book_max_age_exceeded":
                recover_orderbook_symbol_async(symbol, "odd_lot_book_max_age_exceeded", lot_type)
            return 503, _orderbook_diagnostic(symbol, "stale_depth", depth=depth, lot_type=lot_type, **diag_kw)

        bid_prices = list(depth.get("bid_prices") or [])[:5]
        bid_volumes = list(depth.get("bid_volumes") or [])[:5]
        ask_prices = list(depth.get("ask_prices") or [])[:5]
        ask_volumes = list(depth.get("ask_volumes") or [])[:5]

        if len(bid_prices) == 0 and len(ask_prices) == 0:
            if refresh:
                recover_orderbook_symbol_async(symbol, "request_empty_depth", lot_type)
            return 503, _orderbook_diagnostic(symbol, "empty_depth", depth=depth, lot_type=lot_type, **diag_kw)
        if len(bid_prices) == 0 or len(ask_prices) == 0:
            if refresh:
                recover_orderbook_symbol_async(symbol, "request_no_depth", lot_type)
            return 503, _orderbook_diagnostic(
                symbol,
                "no_depth",
                depth=depth,
                message="BidAsk depth is missing bid or ask side",
                lot_type=lot_type,
                **diag_kw,
            )

        total_bid_vol = sum(bid_volumes) if bid_volumes else 0
        total_ask_vol = sum(ask_volumes) if ask_volumes else 0
        total_vol = total_bid_vol + total_ask_vol
        imbalance = (total_bid_vol - total_ask_vol) / total_vol if total_vol > 0 else 0
        bid1 = bid_prices[0] if bid_prices else 0
        ask1 = ask_prices[0] if ask_prices else 0
        mid = (bid1 + ask1) / 2 if bid1 and ask1 else depth.get("price") or 0
        spread_pct = ((ask1 - bid1) / mid * 100) if mid > 0 and bid1 and ask1 else 0
        bid_concentration = (bid_volumes[0] / total_bid_vol) if total_bid_vol > 0 and bid_volumes else 0
        source_time = orderbook_source_time(depth)
        confirmation_time, confirmation_mode = orderbook_effective_confirmation(depth, symbol, lot_type, **diag_kw)
        # board#816 SPEC Supplements #1 & #4: for odd-lot, stop-loss/TP/P9/NAV reference price uses
        # eligible board-lot trade price FIRST (within 10s OR same-day, same-session, newer than the
        # odd-lot book), then 10s odd-lot trade price, then book midpoint.
        # Odd-lot tick comparison remains strictly isolated in orderbook_effective_confirmation().
        if lot_type == "odd_lot":
            board_tick_price, board_tick_source, board_tick_age_ms = _eligible_odd_lot_board_trade_tick(symbol, source_time)
            odd_tick_price, odd_tick_source = _fresh_trade_tick(last_odd_trade_ticks, symbol, max_age_ms=10_000)
            if board_tick_price is not None:
                last_price = board_tick_price
                use_tick_price = True
                tick_source = board_tick_source
                reference_price_source = "board_lot_tick"
            elif odd_tick_price is not None:
                last_price = odd_tick_price
                use_tick_price = True
                tick_source = odd_tick_source
                reference_price_source = "odd_lot_tick"
            else:
                last_price = depth.get("price")
                use_tick_price = False
                tick_source = None
                reference_price_source = "odd_lot_bidask_mid"
        else:
            board_tick_price, board_tick_source = _fresh_trade_tick(last_trade_ticks, symbol, max_age_ms=10_000)
            board_tick_age_ms = (
                int(max(0, (get_tw_now() - board_tick_source).total_seconds() * 1000))
                if board_tick_source is not None
                else None
            )
            use_tick_price = board_tick_price is not None
            last_price = board_tick_price if use_tick_price else depth.get("price")
            tick_source = board_tick_source if use_tick_price else None
            reference_price_source = "board_lot_tick" if use_tick_price else "board_lot_bidask_mid"
        stat = stats_store.get(symbol, {})
        heartbeat_age_ms = quote_stream_heartbeat_age_ms()
        conn_alive_limit_ms = odd_lot_connection_alive_max_age_ms(odd_lot_connection_alive_ms)
        odd_book_limit_ms = odd_lot_book_max_age_ms(odd_lot_max_age_ms)
        stale_board_max_ticks = odd_lot_stale_board_price_max_ticks(odd_lot_stale_board_max_ticks)

        return 200, {
            "status": "ok",
            "symbol": symbol,
            "lot_type": lot_type,
            "depth_available": len(bid_prices) >= 5 and len(ask_prices) >= 5,
            "price": last_price,
            "price_source": "streaming_tick" if use_tick_price else "streaming_bidask_mid",
            "reference_price_source": reference_price_source,
            "board_trade_price": board_tick_price,
            "board_trade_source_time": board_tick_source.isoformat() if board_tick_source else None,
            "board_trade_age_ms": board_tick_age_ms,
            "last_trade_source_time": tick_source.isoformat() if use_tick_price and tick_source else None,
            "bid_prices": bid_prices,
            "bid_volumes": bid_volumes,
            "ask_prices": ask_prices,
            "ask_volumes": ask_volumes,
            "features": {
                "bid_ask_imbalance": round(imbalance, 4),
                "spread_pct": round(spread_pct, 4),
                "bid_concentration": round(bid_concentration, 4),
            },
            "source_time": source_time.isoformat() if source_time else None,
            "received_at": depth.get("updated_at"),
            "confirmed_at": confirmation_time.isoformat() if confirmation_time else None,
            "symbol_confirmed_at": depth.get("confirmed_at") or depth.get("updated_at"),
            "confirmation_mode": confirmation_mode,
            "session_epoch": depth.get("session_epoch"),
            "stream_heartbeat_age_ms": heartbeat_age_ms,
            "stream_activity_age_ms": heartbeat_age_ms,
            "odd_lot_connection_alive": odd_lot_connection_is_alive(heartbeat_age_ms, conn_alive_limit_ms),
            "odd_lot_connection_alive_max_age_ms": conn_alive_limit_ms,
            "odd_lot_book_max_age_ms": odd_book_limit_ms,
            "odd_lot_stale_board_price_max_ticks": stale_board_max_ticks,
            "odd_tick_subscribed": symbol in odd_tick_subscribed,
            "quote_age_ms": orderbook_age_ms(depth, symbol, lot_type, **diag_kw),
            "symbol_confirmation_age_ms": orderbook_symbol_confirmation_age_ms(depth),
            "source_age_ms": orderbook_source_age_ms(depth),
            "static_source_max_age_ms": static_book_max_source_age_ms(lot_type, odd_lot_max_age_ms),
            "max_quote_age_ms": orderbook_max_age_ms(),
            "updated_at": depth.get("updated_at"),
            "bidask_event_count": int(stat.get("event_count") or 0),
            "last_bidask_event_at": stat.get("last_event_at"),
            "simtrade_bidasks_excluded": simtrade_bidask_excluded_count(symbol, lot_type),
        }

    except Exception as e:
        print(f"[Orderbook] failed: lot={lot_type} error={type(e).__name__}")
        return 500, _orderbook_diagnostic(symbol, "error", message=str(e), lot_type=lot_type, **diag_kw)


@protected_router.get("/orderbook/{symbol}")
def orderbook(
    symbol: str,
    lot_type: str = "board_lot",
    temporary: bool = False,
    odd_lot_book_max_age_ms: int | None = None,
    odd_lot_connection_alive_max_age_ms: int | None = None,
    odd_lot_stale_board_price_max_ticks: int | None = None,
    authorization: str | None = Header(default=None),
):
    """Return latest streaming BidAsk L5 depth and derived orderbook features."""
    verify_token(authorization)
    extra_kw = {"temporary": True} if temporary else {}
    status_code, payload = _orderbook_payload(
        symbol,
        lot_type=lot_type,
        odd_lot_max_age_ms=odd_lot_book_max_age_ms,
        odd_lot_connection_alive_ms=odd_lot_connection_alive_max_age_ms,
        odd_lot_stale_board_max_ticks=odd_lot_stale_board_price_max_ticks,
        **extra_kw,
    )
    if status_code != 200:
        raise HTTPException(status_code, payload)
    return payload


@protected_router.post("/orderbooks")
def batch_orderbooks(req: BatchRequest, authorization: str | None = Header(default=None)):
    """Batch orderbook endpoint used by Worker execution and S12 realtime checks."""
    verify_token(authorization)
    data: dict[str, dict] = {}
    errors: dict[str, dict] = {}
    clean_symbols = []
    for symbol in req.symbols:
        normalized = symbol.upper().strip()
        if normalized and normalized not in clean_symbols:
            clean_symbols.append(normalized)

    lot_type = normalize_lot_type(req.lot_type)
    override_kw = {}
    if req.odd_lot_book_max_age_ms is not None:
        override_kw["odd_lot_max_age_ms"] = req.odd_lot_book_max_age_ms
    if req.odd_lot_connection_alive_max_age_ms is not None:
        override_kw["odd_lot_connection_alive_ms"] = req.odd_lot_connection_alive_max_age_ms
    if req.odd_lot_stale_board_price_max_ticks is not None:
        override_kw["odd_lot_stale_board_max_ticks"] = req.odd_lot_stale_board_price_max_ticks
    cap_admitted_symbols: list[str] = []
    reserved_deficit = 0
    for symbol in clean_symbols:
        cap_err = _check_subscription_cap_admission(
            symbol,
            lot_type,
            allow_cap_eviction=not req.temporary,
            extra_deficit=reserved_deficit,
        )
        if cap_err is not None:
            _record_and_alert_subscription_cap_error(symbol, lot_type, cap_err)
            errors[symbol] = _orderbook_diagnostic(
                symbol,
                "subscription_limit_exceeded",
                message=(
                    f"Stream subscription limit reached ({cap_err['total']}/{cap_err['limit']}): "
                    f"{cap_err['reason']}"
                ),
                lot_type=lot_type,
                **override_kw,
            )
            continue
        with _state_lock:
            reserved_deficit += _streams_needed_for_symbol_locked(symbol, lot_type)
        cap_admitted_symbols.append(symbol)
    if req.temporary:
        accepted_symbols = watch_orderbook_symbols(cap_admitted_symbols, lot_type=lot_type, temporary=True)
    else:
        accepted_symbols = watch_orderbook_symbols(cap_admitted_symbols, lot_type=lot_type)
    rejected_symbols = [symbol for symbol in cap_admitted_symbols if symbol not in accepted_symbols]
    for symbol in rejected_symbols:
        errors[symbol] = _orderbook_diagnostic(
            symbol,
            "watch_capacity_exceeded",
            message=f"Orderbook watch capacity is {orderbook_watch_capacity(lot_type)}",
            lot_type=lot_type,
            **override_kw,
        )
    depth_store = _depth_store(lot_type)
    refresh_symbols: list[str] = []
    with _state_lock:
        for symbol in accepted_symbols:
            if simtrade_active(symbol, lot_type) or simtrade_only(symbol, lot_type):
                continue
            depth = dict(depth_store.get(symbol) or {})
            if not depth or not orderbook_is_fresh(depth, symbol, lot_type, **override_kw):
                if not (depth.get("bid_prices") and depth.get("ask_prices")
                        and depth.get("session_epoch") == _session_epoch):
                    refresh_symbols.append(symbol)

    for symbol in refresh_symbols:
        recover_orderbook_symbol_async(
            symbol,
            "request_waiting_callback" if not depth_store.get(symbol) else "request_stale_depth",
            lot_type,
        )

    if refresh_symbols:
        deadline = time.monotonic() + orderbook_refresh_wait_seconds()
        while time.monotonic() < deadline:
            with _state_lock:
                pending = [
                    symbol for symbol in refresh_symbols
                    if not orderbook_is_fresh(depth_store.get(symbol), symbol, lot_type, **override_kw)
                ]
            if not pending:
                break
            time.sleep(0.05)

    payload_extra_kw = {"temporary": True} if req.temporary else {}
    for symbol in accepted_symbols:
        status_code, payload = _orderbook_payload(symbol, refresh=False, lot_type=lot_type, **override_kw, **payload_extra_kw)
        if status_code == 200:
            data[symbol] = payload
        else:
            errors[symbol] = payload

    payload = {
        "status": "ok" if not errors else "partial" if data else "empty",
        "count": len(data),
        "error_count": len(errors),
        "data": data,
        "errors": errors,
        "lot_type": lot_type,
        "max_quote_age_ms": orderbook_max_age_ms(),
        "odd_lot_book_max_age_ms": odd_lot_book_max_age_ms(req.odd_lot_book_max_age_ms),
        "odd_lot_connection_alive_max_age_ms": odd_lot_connection_alive_max_age_ms(req.odd_lot_connection_alive_max_age_ms),
        "odd_lot_stale_board_price_max_ticks": odd_lot_stale_board_price_max_ticks(req.odd_lot_stale_board_price_max_ticks),
        "refresh_wait_seconds": orderbook_refresh_wait_seconds(),
        "orderbook_watch": orderbook_health_summary(accepted_symbols, lot_type),
        "tw_time": get_tw_now().isoformat(),
    }
    if clean_symbols and not data:
        # Keep 503: the Worker reads per-symbol errors only from 503 and otherwise re-reads every symbol one by one.
        raise HTTPException(503, payload)
    return payload


# ── TWSE/TPEX Chips Proxy（CF Workers IP 被擋，透過 GCP proxy）────────────────

@protected_router.post("/orderbook/watchlist")
def orderbook_watchlist(req: BatchRequest, authorization: str | None = Header(default=None)):
    """Prewarm BidAsk subscriptions for symbols that may need executable quotes."""
    verify_token(authorization)
    lot_type = normalize_lot_type(req.lot_type)
    clean_symbols: list[str] = []
    for raw_symbol in req.symbols:
        normalized = str(raw_symbol or "").strip().upper()
        if normalized and normalized not in clean_symbols:
            clean_symbols.append(normalized)
    eligible_symbols: list[str] = []
    rejected: dict[str, dict] = {}
    reserved_deficit = 0
    for symbol in clean_symbols:
        cap_err = _check_subscription_cap_admission(
            symbol,
            lot_type,
            allow_cap_eviction=not req.temporary,
            extra_deficit=reserved_deficit,
        )
        if cap_err is not None:
            _record_and_alert_subscription_cap_error(symbol, lot_type, cap_err)
            rejected[symbol] = {
                "status": "subscription_limit_exceeded",
                "reason": cap_err["reason"],
                "total_subscriptions": cap_err["total"],
                "limit": cap_err["limit"],
            }
            continue
        with _state_lock:
            reserved_deficit += _streams_needed_for_symbol_locked(symbol, lot_type)
        eligible_symbols.append(symbol)
    if req.temporary:
        symbols = watch_orderbook_symbols(eligible_symbols, lot_type=lot_type, temporary=True)
    else:
        symbols = watch_orderbook_symbols(eligible_symbols, lot_type=lot_type)
    if rejected and not symbols:
        raise HTTPException(429, {
            "status": "error",
            "error": "subscription_limit_exceeded",
            "rejected": rejected,
            "lot_type": lot_type,
            "tw_time": get_tw_now().isoformat(),
        })
    subscription_store = odd_bidask_subscribed if lot_type == "odd_lot" else bidask_subscribed
    for symbol in symbols:
        if symbol not in subscription_store:
            recover_orderbook_symbol_async(symbol, "watchlist_prewarm", lot_type)
    with _state_lock:
        temporary_symbols = [symbol for symbol in symbols if (lot_type, symbol) in _temporary_watch_symbols]
    response = {
        "status": "partial" if rejected else "ok",
        "count": len(symbols),
        "symbols": symbols,
        "lot_type": lot_type,
        "temporary": bool(req.temporary),
        "temporary_symbols": temporary_symbols,
        "orderbook_watch": orderbook_health_summary(symbols, lot_type),
        "watch_ttl_seconds": orderbook_watch_ttl_seconds(),
        "tw_time": get_tw_now().isoformat(),
    }
    if rejected:
        response["rejected"] = rejected
    return response


class ProtectedHoldingsRequest(BaseModel):
    symbols: list[str]
    ttl_seconds: float | None = None


@protected_router.post("/orderbook/protected-holdings")
def orderbook_protected_holdings(
    req: ProtectedHoldingsRequest,
    authorization: str | None = Header(default=None),
):
    """Sync current open holding symbols from Worker with TTL (default 15m). Never logs symbols."""
    verify_token(authorization)
    count, effective_ttl = set_protected_holdings(req.symbols, req.ttl_seconds)
    return {
        "status": "ok",
        "protected_holdings_count": count,
        "ttl_seconds": effective_ttl,
        "tw_time": get_tw_now().isoformat(),
    }


@protected_router.post("/orderbook/unwatch")
def orderbook_unwatch(req: UnwatchRequest, authorization: str | None = Header(default=None)):
    """Manually remove and unsubscribe expired or temporary watches (max 5 symbols per call)."""
    verify_token(authorization)
    lot_type = normalize_lot_type(req.lot_type)
    clean_symbols: list[str] = []
    for symbol in req.symbols:
        normalized = str(symbol or "").strip().upper()
        if normalized and normalized not in clean_symbols:
            clean_symbols.append(normalized)
    if len(clean_symbols) > UNWATCH_MAX_SYMBOLS:
        raise HTTPException(400, "unwatch_symbol_limit")

    counts_before = subscription_counts()
    watch_store = watched_odd_orderbook_symbols if lot_type == "odd_lot" else watched_orderbook_symbols
    unwatched: list[str] = []
    rejected: dict[str, dict] = {}
    now = time.time()

    with _state_lock:
        static_symbols = [] if lot_type == "odd_lot" else static_watchlist_symbols()
        for sym, exp in list(watch_store.items()):
            if exp < now and sym not in static_symbols:
                watch_store.pop(sym, None)
                subscription_recovery.pop(f"{lot_type}:{sym}", None)
                _temporary_watch_symbols.discard((lot_type, sym))
                _watch_expired_at[(lot_type, sym)] = exp

    idle_window = unsubscribe_idle_seconds()

    for symbol in clean_symbols:
        pair = (lot_type, symbol)
        with _state_lock:
            now = time.time()
            prot = _protected_reason(symbol, lot_type, now=now)
            if prot is not None:
                rejected[symbol] = {"reason": f"protected:{prot}"}
                continue
            is_active_watch = symbol in watch_store and watch_store[symbol] >= now
            is_temporary = pair in _temporary_watch_symbols
            if is_active_watch and not is_temporary:
                rejected[symbol] = {"reason": "active_non_temporary_watch"}
                continue
            # board#1041 Comment #2: even after watch TTL expiry, never unwatch a non-temporary
            # symbol that was read within the idle window (default 30 min).
            last_read = _symbol_last_read_at.get(pair, 0.0)
            if not is_temporary and last_read > 0 and (now - last_read) < idle_window:
                rejected[symbol] = {"reason": "recently_read"}
                continue
            is_subscribed = _is_symbol_subscribed_locked(symbol, lot_type)
            if not is_subscribed:
                watch_store.pop(symbol, None)
                _temporary_watch_symbols.discard(pair)
                _watch_expired_at.pop(pair, None)
                _symbol_last_read_at.pop(pair, None)
                subscription_recovery.pop(f"{lot_type}:{symbol}", None)
                unwatched.append(symbol)
                continue

        def _manual_still_eligible(sym=symbol, lt=lot_type, ws=watch_store) -> bool:
            t = time.time()
            if _protected_reason(sym, lt, now=t) is not None:
                return False
            is_temp_now = (lt, sym) in _temporary_watch_symbols
            if sym in ws and ws[sym] >= t and not is_temp_now:
                return False
            lr = _symbol_last_read_at.get((lt, sym), 0.0)
            if not is_temp_now and lr > 0 and (t - lr) < idle_window:
                return False
            return True

        aborted: list[bool] = []
        ok = _unsubscribe_symbol_impl(
            symbol,
            lot_type,
            check_still_eligible=_manual_still_eligible,
            aborted_out=aborted,
        )
        if ok:
            with _state_lock:
                # A normal watch that arrived after the broker lane finished stays; the watchdog resubscribes it.
                still_eligible = _manual_still_eligible()
                if still_eligible:
                    watch_store.pop(symbol, None)
                    _temporary_watch_symbols.discard(pair)
                    _watch_expired_at.pop(pair, None)
                    _symbol_last_read_at.pop(pair, None)
                    subscription_recovery.pop(f"{lot_type}:{symbol}", None)
            if still_eligible:
                unwatched.append(symbol)
            else:
                rejected[symbol] = {"reason": "concurrent_access"}
        else:
            rejected[symbol] = {
                "reason": "concurrent_access" if aborted else "unsubscribe_failed",
            }

    counts_after = subscription_counts()
    status = "ok" if not rejected else ("partial" if unwatched else "rejected")
    return {
        "status": status,
        "lot_type": lot_type,
        "unwatched": unwatched,
        "rejected": rejected,
        "counts_before": counts_before,
        "counts_after": counts_after,
        "tw_time": get_tw_now().isoformat(),
    }


_CHIPS_DATE_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")  # ASCII only: \d also matches fullwidth digits


class ChipsRequest(BaseModel):
    date: str  # YYYY-MM-DD


def _validated_chips_date(value: str) -> str:
    """The date goes into upstream URLs: accept only a real YYYY-MM-DD calendar date."""
    if not isinstance(value, str) or not _CHIPS_DATE_RE.fullmatch(value):
        raise HTTPException(422, "date must be YYYY-MM-DD")
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        raise HTTPException(422, "date must be a valid calendar date")
    return value


@protected_router.post("/twse-chips")
async def twse_chips(req: ChipsRequest, authorization: str | None = Header(default=None)):
    """Proxy TWSE institutional trading data (T86) for CF Workers"""
    verify_token(authorization)
    _validated_chips_date(req.date)
    import httpx, re
    d = req.date.replace("-", "")
    chips = []
    margins = []

    # 三大法人買賣超 (T86)
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            url = f"https://www.twse.com.tw/rwd/zh/fund/T86?date={d}&selectType=ALL&response=json"
            r = await client.get(url, headers={"User-Agent": "Mozilla/5.0"})
            data = r.json()
            if data.get("stat") == "OK" and data.get("data"):
                parse = lambda s: int(re.sub(r"[,\s]", "", str(s)) or "0") if s else 0
                for row in data["data"]:
                    sym = str(row[0]).strip()
                    if not re.match(r"^\d{4,6}$", sym):
                        continue
                    chips.append({
                        "symbol": sym,
                        "foreign_buy": parse(row[2]), "foreign_sell": parse(row[3]), "foreign_net": parse(row[4]),
                        "trust_buy": parse(row[8]), "trust_sell": parse(row[9]), "trust_net": parse(row[10]),
                        "dealer_buy": parse(row[12]), "dealer_sell": parse(row[13]), "dealer_net": parse(row[11]),
                    })
    except Exception as e:
        print(f"[TWSE-Chips] T86 failed: {e}")

    # 融資融券 (MI_MARGN)
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            url = f"https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN?date={d}&selectType=ALL&response=json"
            r = await client.get(url, headers={"User-Agent": "Mozilla/5.0"})
            data = r.json()
            tables = data.get("tables", [])
            if data.get("stat") == "OK" and len(tables) > 1 and tables[1].get("data"):
                parse = lambda s: int(re.sub(r"[,\s]", "", str(s)) or "0") if s else 0
                for row in tables[1]["data"]:
                    sym = str(row[0]).strip()
                    if not re.match(r"^\d{4,6}$", sym):
                        continue
                    margins.append({
                        "symbol": sym,
                        "margin_buy": parse(row[2]), "margin_sell": parse(row[3]),
                        "margin_balance": parse(row[6]),
                        "short_buy": parse(row[8]), "short_sell": parse(row[9]),
                        "short_balance": parse(row[12]),
                    })
    except Exception as e:
        print(f"[TWSE-Chips] MI_MARGN failed: {e}")

    return {"chips": chips, "margins": margins, "date": req.date}


@protected_router.post("/tpex-chips")
async def tpex_chips(req: ChipsRequest, authorization: str | None = Header(default=None)):
    """Proxy TPEX institutional trading data for CF Workers (TPEX blocks CF IPs)"""
    verify_token(authorization)
    _validated_chips_date(req.date)
    import httpx
    parts = req.date.split("-")
    roc_year = int(parts[0]) - 1911
    roc_date = f"{roc_year}/{parts[1]}/{parts[2]}"

    chips = []
    margins = []

    # 1. 三大法人買賣超
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            url = f"https://www.tpex.org.tw/web/stock/3insti/daily_trade/3itrade_hedge_result.php?l=zh-tw&d={roc_date}&se=EW&t=D&o=json"
            r = await client.get(url, headers={"User-Agent": "Mozilla/5.0"})
            data = r.json()
            rows = data.get("tables", [{}])[0].get("data", [])
            import re
            parse = lambda s: int(re.sub(r"[,\s]", "", str(s)) or "0") if s else 0
            for row in rows:
                sym = str(row[0]).strip()
                if not re.match(r"^\d{4}$", sym):
                    continue
                chips.append({
                    "symbol": sym,
                    "foreign_buy": parse(row[2]), "foreign_sell": parse(row[3]), "foreign_net": parse(row[4]),
                    "trust_buy": parse(row[11]), "trust_sell": parse(row[12]), "trust_net": parse(row[13]),
                    "dealer_buy": parse(row[14]) + parse(row[17]),
                    "dealer_sell": parse(row[15]) + parse(row[18]),
                    "dealer_net": parse(row[20]),
                })
    except Exception as e:
        print(f"[TPEX-Chips] 3insti failed: {e}")

    # 2. 融資融券
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            url = f"https://www.tpex.org.tw/web/stock/margin_trading/margin_balance/margin_bal_result.php?l=zh-tw&d={roc_date}&o=json"
            r = await client.get(url, headers={"User-Agent": "Mozilla/5.0"})
            data = r.json()
            rows = data.get("tables", [{}])[0].get("data", [])
            import re
            parse = lambda s: int(re.sub(r"[,\s]", "", str(s)) or "0") if s else 0
            for row in rows:
                sym = str(row[0]).strip()
                if not re.match(r"^\d{4}$", sym):
                    continue
                margins.append({
                    "symbol": sym,
                    "margin_buy": parse(row[2]), "margin_sell": parse(row[3]),
                    "margin_balance": parse(row[4]),
                    "short_buy": parse(row[8]), "short_sell": parse(row[9]),
                    "short_balance": parse(row[10]),
                })
    except Exception as e:
        print(f"[TPEX-Chips] margin failed: {e}")

    return {"chips": chips, "margins": margins, "date": req.date}


app.include_router(protected_router)


# ── Entry Point ─────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8080))
    uvicorn.run(app, host="0.0.0.0", port=port)
