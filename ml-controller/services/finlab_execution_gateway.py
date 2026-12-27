"""Persistent single-owner Shioaji execution gateway.

The gateway is inert unless live execution is explicitly enabled and the
Cloud Run single-instance/continuous-CPU runtime has been separately confirmed.
"""

from __future__ import annotations

import logging
import math
import os
import queue
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

from services.broker_execution_contract import parse_time
from services.broker_execution_repository import BrokerExecutionRepository
from services.live_config import is_auto_backfill_missed_fills_enabled
from services.live_gateway_backfill_adapter import (
    AutoBackfillReadinessError,
    BrokerFillConversionError,
    REQUIRED_AUTO_BACKFILL_HOOKS,
    is_mapping_like,
    mapping_like_to_dict,
    omitted_broker_event_payload,
    sanitize_alert_record,
    sanitize_sensitive_text,
)
from services.live_intake_alerts import reason_zh_label
from services.live_position_alignment import (
    MISSED_FILL_AUTO_SOURCE,
    PAST_DAY_FILL_UNCERTAIN_HOLDINGS_CHANGED_REASON,
    PAST_DAY_FILL_UNCERTAIN_HOLDINGS_UNAVAILABLE_REASON,
    PAST_DAY_FILL_UNCERTAIN_QUERY_FAILED_REASON,
    assess_prior_day_leg_fill_uncertainty,
    normalize_broker_holdings,
    plan_order_backfill,
    record_missed_fill,
)
from services.execution_submission_control import (
    ALERT_CLOSE_FLUSH_TIMEOUT_SECONDS,
    AsyncSubmissionControlAlertDispatcher,
    D1SubmissionControl,
    _accepts_kwarg,
    notify_control_unreadable_blocked,
    order_path_read_timeout,
    unreadable_control_reason,
)


logger = logging.getLogger(__name__)


class BrokerOrderRejected(RuntimeError):
    """The broker explicitly rejected the order before acknowledgement."""


class LiveSubmissionBlocked(BrokerOrderRejected):
    """No broker call was made because submission admission is closed or unavailable."""


def _truthy(value: Any) -> bool:
    return str(value or "").strip().lower() in {"1", "true", "yes", "enabled", "on"}


def _field(value: Any, name: str, default: Any = None) -> Any:
    if is_mapping_like(value):
        return value.get(name, default)
    return getattr(value, name, default)


def _lot_type(value: Any) -> str:
    return str(getattr(value, "value", value) or "")


def _raw_payload(value: Any, *, event_type: str | None = None) -> dict[str, Any]:
    if is_mapping_like(value):
        try:
            return mapping_like_to_dict(value)
        except Exception:
            pass
    if hasattr(value, "dict"):
        try:
            dumped = value.dict()
            if is_mapping_like(dumped):
                return mapping_like_to_dict(dumped)
        except Exception:
            pass
    if hasattr(value, "model_dump"):
        try:
            dumped = value.model_dump()
            if is_mapping_like(dumped):
                return mapping_like_to_dict(dumped)
        except Exception:
            pass
    # Fail closed on unparseable objects: NEVER persist raw str()/repr() that may contain PII.
    return omitted_broker_event_payload(event_type or type(value).__name__)


_TW = ZoneInfo("Asia/Taipei")
# Login skips the contract download (finlab fetch_contract=False) and a persistent gateway stays
# logged in across days, so reads download the table when it lacks a code or is not today's,
# at most this often: a download holds the broker lock (broker plumbing, not a trading number).
_CONTRACT_REFRESH_INTERVAL = timedelta(minutes=30)
_CONTRACT_DOWNLOAD_TIMEOUT_MS = 10_000
_SNAPSHOT_TIMEOUT_MS = 3_000  # inside the broker lock; the controller waits 5 s


def _finite_positive(value: Any) -> bool:
    return not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value) and value > 0


def _contract_day(value: Any) -> Any:
    """Contract update_date as a date: a date object, or 'YYYY/MM/DD' / 'YYYY-MM-DD' text."""
    if isinstance(value, datetime):
        return value.date()
    if hasattr(value, "isoformat") and hasattr(value, "year"):
        return value
    try:
        return datetime.strptime(str(value).replace("-", "/"), "%Y/%m/%d").date()
    except ValueError:
        return None


class PersistentFinlabExecutionGateway:
    def __init__(
        self,
        repository: BrokerExecutionRepository,
        *,
        env: Mapping[str, str] | None = None,
        account_factory: Callable[[], Any] | None = None,
        submission_control: Any | None = None,
        now: Callable[[], datetime] | None = None,
        clock: Callable[[], datetime] | None = None,
        fill_history_query: Callable[..., Any] | None = None,
        intraday_trades_query: Callable[..., Any] | None = None,
        holdings_query: Callable[..., Any] | None = None,
        alert_callback: Callable[[Mapping[str, Any]], Any] | None = None,
        live_config_loader: Callable[[], Mapping[str, Any] | None] | None = None,
    ) -> None:
        self.repository = repository
        self.env = env or os.environ
        self.account_factory = account_factory
        # R17: every leg re-reads the durable pause/resume chain under the broker lock.
        self.submission_control = submission_control if submission_control is not None else D1SubmissionControl(
            env=self.env, read_timeout=order_path_read_timeout(self.env), service="gateway")
        self._now = now or clock or (lambda: datetime.now(timezone.utc))
        self._account: Any | None = None
        self._clock = clock or self._now
        self._fill_history_query = fill_history_query
        self._intraday_trades_query = intraday_trades_query
        self._holdings_query = holdings_query
        self._alert_callback = alert_callback
        self._live_config_loader = live_config_loader
        self._auto_backfill_enabled: bool | None = None
        self._auto_backfill_buy_halt_reason: str | None = None
        self._auto_backfill_startup_error: str | None = None
        self._auto_backfill_missing_hooks: list[str] = []
        self._contracts_refreshed_at: datetime | None = None
        self._lock = threading.RLock()
        self._started = False
        self._connected = False
        self._unhealthy_reason: str | None = None
        self._unverified_fill_order_ids: set[str] = set()
        self._last_eod_reconcile_date: str | None = None
        self._last_premarket_reconcile_date: str | None = None
        self._stop = threading.Event()
        self._callback_overflow = 0
        size = max(100, int(self.env.get("LIVE_EXECUTION_CALLBACK_QUEUE_SIZE") or 2000))
        self._events: queue.Queue[tuple[str, dict[str, Any], str]] = queue.Queue(maxsize=size)
        self._event_thread: threading.Thread | None = None
        self._reconcile_thread: threading.Thread | None = None
        self._alert_dispatcher = AsyncSubmissionControlAlertDispatcher(
            flush_timeout_seconds=ALERT_CLOSE_FLUSH_TIMEOUT_SECONDS,
        )

    def _runtime_guard(self) -> None:
        if str(self.env.get("LIVE_EXECUTION_GATEWAY_MODE") or "") != "persistent_singleton":
            raise RuntimeError("persistent_execution_gateway_mode_required")
        if not _truthy(self.env.get("LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED")):
            raise RuntimeError("single_instance_execution_runtime_not_confirmed")
        if not _truthy(self.env.get("LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED")):
            raise RuntimeError("continuous_cpu_execution_runtime_not_confirmed")

    def _load_account_factory(self) -> Callable[[], Any]:
        if self.account_factory is not None:
            return self.account_factory
        from finlab.online.brokers.sinopac import SinopacAccount

        return SinopacAccount

    def _enqueue(self, event_type: str, payload: dict[str, Any], source: str) -> None:
        try:
            self._events.put_nowait((event_type, payload, source))
        except queue.Full:
            self._callback_overflow += 1
            self._unhealthy_reason = "broker_callback_queue_overflow"
            logger.critical("[ExecutionGateway] broker callback queue overflow")

    def _on_order_update(self, update: Any) -> None:
        raw = _raw_payload(_field(update, "org_event", update), event_type="ORDER_CALLBACK")
        operation = _field(raw, "operation", {})
        operation = operation if isinstance(operation, Mapping) else {}
        order = _field(raw, "order", {})
        order = order if isinstance(order, Mapping) else {}
        status = _field(raw, "status", {})
        status = status if isinstance(status, Mapping) else {}
        broker_order_id = str(
            order.get("id")
            or _field(update, "order_id", "")
            or status.get("id")
            or ""
        )
        payload = {
            "broker_order_id": broker_order_id,
            "event_id": str(raw.get("event_id") or ""),
            "client_tag": str(order.get("custom_field") or raw.get("custom_field") or ""),
            "status": str(_field(update, "status", status.get("status") or "acknowledged")),
            "operation": str(operation.get("op_type") or ""),
            "success": str(operation.get("op_code") or "00") in {"0", "00"},
            "event_time": str(status.get("exchange_ts") or _field(update, "time", datetime.now(timezone.utc).isoformat())),
            "exchange_sequence": str(order.get("seqno") or order.get("ordno") or ""),
            "raw": raw,
        }
        self._enqueue("ORDER_CALLBACK", payload, "shioaji_order_callback")

    def _on_fill(self, fill: Any) -> None:
        raw = _raw_payload(_field(fill, "org_event", fill), event_type="DEAL_CALLBACK")
        broker_order_id = str(raw.get("trade_id") or raw.get("id") or _field(fill, "order_id", ""))
        order_lot = _lot_type(raw.get("order_lot"))
        if order_lot not in {"Common", "IntradayOdd", "Odd", "Fixing"}:
            self._unverified_fill_order_ids.add(broker_order_id)
            self._unhealthy_reason = "broker_fill_lot_type_unrecognized"
            self._enqueue("RECOVERY", {
                "broker_order_id": broker_order_id,
                "event_id": str(raw.get("event_id") or ""),
                "client_tag": str(raw.get("custom_field") or ""),
                "status": "unverified_deal_lot_type",
                "event_time": str(raw.get("ts") or datetime.now(timezone.utc).isoformat()),
                "raw": raw,
            }, "shioaji_deal_callback")
            return
        multiplier = 1 if "Odd" in order_lot else 1000
        quantity = int(float(raw.get("quantity") or _field(fill, "quantity", 0) or 0))
        payload = {
            "broker_order_id": broker_order_id,
            "event_id": str(raw.get("event_id") or ""),
            "client_tag": str(raw.get("custom_field") or ""),
            "status": "deal",
            "quantity": quantity,
            "filled_shares": quantity * multiplier,
            "price": float(raw.get("price") or _field(fill, "price", 0) or 0),
            "event_time": str(raw.get("ts") or _field(fill, "time", datetime.now(timezone.utc).isoformat())),
            "exchange_sequence": str(
                raw.get("exchange_seq")
                or raw.get("exchange_seqno")
                or raw.get("trade_seqno")
                or raw.get("seqno")
                or raw.get("ordno")
                or ""
            ),
            "raw": raw,
        }
        self._enqueue("DEAL_CALLBACK", payload, "shioaji_deal_callback")

    def _on_connection(self, state: Any, message: str = "") -> None:
        state_text = str(getattr(state, "value", state)).lower()
        self._connected = state_text in {"connected", "connectionstate.connected", "0"}
        if not self._connected:
            self._unhealthy_reason = f"broker_connection:{state_text}"
        self._enqueue(
            "CONNECTION_STATE",
            {
                "status": state_text,
                "event_time": datetime.now(timezone.utc).isoformat(),
                "message": sanitize_sensitive_text(str(message), env=self.env),
            },
            "shioaji_connection_callback",
        )

    def _event_loop(self) -> None:
        while not self._stop.is_set():
            try:
                event_type, payload, source = self._events.get(timeout=0.5)
            except queue.Empty:
                continue
            persisted = False
            try:
                for attempt in range(3):
                    try:
                        self.repository.record_broker_event(event_type, payload, source=source)
                        persisted = True
                        break
                    except Exception:
                        if attempt < 2:
                            logger.warning(
                                "[ExecutionGateway] callback persistence failed (attempt %d/3), retrying",
                                attempt + 1,
                                exc_info=True,
                            )
                            self._stop.wait(0.05 * (attempt + 1))
                        else:
                            self._unhealthy_reason = "broker_event_persistence_failed"
                            logger.exception("[ExecutionGateway] callback persistence failed after 3 attempts")
                if not persisted and self._account is not None and not self._stop.is_set():
                    # CR r3 F3: trigger idempotent reconcile so failed fill write never drops fills
                    # and gateway recovers healthy once D1 write succeeds.
                    try:
                        self.reconcile_once()
                    except Exception:
                        logger.exception("[ExecutionGateway] post-persistence-failure reconcile failed")
            finally:
                self._events.task_done()

    def _reconcile_loop(self) -> None:
        interval = max(10.0, float(self.env.get("LIVE_EXECUTION_RECONCILE_SECONDS") or 30))
        while not self._stop.wait(interval):
            try:
                if not self._connected or (self._unhealthy_reason or "").startswith("broker_connection:"):
                    self._recover_connection()
                elif (
                    self.repository.recoverable_legs()
                    or self._unhealthy_reason in {
                        "broker_fill_lot_type_unrecognized",
                        "broker_trade_cache_degraded",
                        "broker_event_persistence_failed",
                        "broker_reconciliation_failed",
                    }
                    or self._trade_cache_degraded()
                ):
                    # Callback-first. Poll ambiguous SUBMITTING/UNKNOWN or failed-persistence recovery.
                    self.reconcile_once()
                # CR r4 F3: run prior-day reconciliation once before market open (or first cycle of
                # the day after restart) AND EOD reconciliation after 13:35 TW close covering today
                # plus all prior unclosed legs.
                now_tw = self._clock().astimezone(_TW)
                today = now_tw.date().isoformat()
                self._retry_unreadable_live_config()
                if (
                    self._account is not None
                    and self._connected
                    and now_tw.weekday() < 5
                    and self._last_premarket_reconcile_date != today
                ):
                    self.reconcile_unclosed_legs_after_close(trade_date=today, include_today=False)
                    self._last_premarket_reconcile_date = today
                if (
                    self._account is not None
                    and self._connected
                    and now_tw.weekday() < 5
                    and now_tw.strftime("%H:%M") >= "13:35"
                    and self._last_eod_reconcile_date != today
                ):
                    self.reconcile_unclosed_legs_after_close(trade_date=today, include_today=True)
                    self._last_eod_reconcile_date = today
            except Exception:
                self._unhealthy_reason = "broker_reconciliation_failed"
                logger.exception("[ExecutionGateway] reconciliation failed")

    def _connect_account(self) -> Any:
        account = self._load_account_factory()()
        account.on_order_update(self._on_order_update)
        account.on_fill(self._on_fill)
        account.on_connection(self._on_connection)
        account.connect_realtime()
        return account

    def _recover_connection(self) -> None:
        with self._lock:
            previous = self._account
            if previous is not None:
                try:
                    previous.disconnect_realtime()
                except Exception:
                    logger.warning("[ExecutionGateway] disconnect during recovery failed", exc_info=True)
                try:
                    previous.api.logout()
                except Exception:
                    logger.warning("[ExecutionGateway] logout during recovery failed", exc_info=True)
            self._account = self._connect_account()
            self._connected = True
            self._unhealthy_reason = None
            self.reconcile_once()

    def _retry_unreadable_live_config(self) -> None:
        """One failed config read must not stop buys until 13:35: once it reads again, rerun the pre-open pass,
        which re-evaluates the toggle and lifts or keeps the halt. Runs without the broker lock, no alert."""
        if self._auto_backfill_startup_error != "auto_backfill_live_config_unreadable" or self._live_config_loader is None:
            return
        try:
            readable = is_auto_backfill_missed_fills_enabled(self._live_config_loader()) is not None
        except Exception:
            readable = False
        if readable:
            self._last_premarket_reconcile_date = None

    def verify_auto_backfill_readiness(
        self,
        *,
        raise_on_error: bool = False,
        alert_callback: Callable[[Mapping[str, Any]], Any] | None = None,
    ) -> dict[str, Any]:
        """Card #987 Req 3 & 4: Evaluate `trading:live_config.auto_backfill_missed_fills_enabled`
        and fail closed when config is unreadable or any of the 4 required hooks is missing.

        Fail-closed semantics:
        - Config unreadable / missing / invalid: DO NOT auto-backfill; halt buys, keep sells running, emit alert.
        - Toggle OFF (default): no auto-backfill, no startup hook error (legacy PR #941 behavior).
        - Toggle ON + any of the 4 hooks missing/non-callable: flag error, halt buys, keep sells running,
          emit alert (or critical sanitized log if alerter itself is missing). NEVER silently skip!
        """
        with self._lock:
            if self._live_config_loader is None:
                return {
                    "ok": True,
                    "enabled": self._fill_history_query is not None,
                    "legacy": True,
                    "reason": None,
                    "missing_hooks": [],
                    "buy_halted": self._auto_backfill_buy_halt_reason is not None,
                    "sells_allowed": True,
                    "alerts": [],
                }

            alerts: list[dict[str, Any]] = []
            try:
                raw_config = self._live_config_loader()
                enabled = is_auto_backfill_missed_fills_enabled(raw_config)
            except Exception as exc:
                logger.error(
                    "[ExecutionGateway] live_config read failed during auto-backfill check: %s",
                    sanitize_sensitive_text(type(exc).__name__, env=self.env),
                )
                enabled = None

            if enabled is None:
                reason = "auto_backfill_live_config_unreadable"
                self._auto_backfill_enabled = None
                self._auto_backfill_startup_error = reason
                self._auto_backfill_missing_hooks = []
                self._auto_backfill_buy_halt_reason = reason
                self._emit_gateway_alert(
                    alerts,
                    event="auto_backfill_live_config_unreadable",
                    reason=reason,
                    alert_callback=alert_callback,
                )
                if raise_on_error:
                    raise AutoBackfillReadinessError(reason)
                return {
                    "ok": False,
                    "enabled": None,
                    "legacy": False,
                    "reason": reason,
                    "missing_hooks": [],
                    "buy_halted": True,
                    "sells_allowed": True,
                    "alerts": alerts,
                }

            if enabled is False:
                self._auto_backfill_enabled = False
                self._auto_backfill_startup_error = None
                self._auto_backfill_missing_hooks = []
                if (self._auto_backfill_buy_halt_reason or "").startswith("auto_backfill_"):
                    self._auto_backfill_buy_halt_reason = None
                return {
                    "ok": True,
                    "enabled": False,
                    "legacy": False,
                    "reason": None,
                    "missing_hooks": [],
                    "buy_halted": self._auto_backfill_buy_halt_reason is not None,
                    "sells_allowed": True,
                    "alerts": [],
                }

            self._auto_backfill_enabled = True
            active_alerter = alert_callback if alert_callback is not None else self._alert_callback
            hook_map = {
                "fill_history_query": self._fill_history_query,
                "intraday_trades_query": self._intraday_trades_query,
                "holdings_query": self._holdings_query,
                "alert_callback": active_alerter,
            }
            missing = [name for name in REQUIRED_AUTO_BACKFILL_HOOKS if not callable(hook_map[name])]
            can_deliver = getattr(active_alerter, "delivery_configured", None)
            if callable(can_deliver) and not can_deliver():
                missing.append("alert_callback")
                active_alerter = None
            if missing:
                reason = f"auto_backfill_startup_hook_missing:{','.join(missing)}"
                self._auto_backfill_missing_hooks = list(missing)
                self._auto_backfill_startup_error = reason
                self._auto_backfill_buy_halt_reason = reason
                if callable(active_alerter):
                    self._emit_gateway_alert(
                        alerts,
                        event="auto_backfill_startup_check_failed",
                        reason="auto_backfill_startup_hook_missing",
                        extra={"missing_hooks": list(missing), "detail": reason},
                        alert_callback=alert_callback,
                    )
                else:
                    logger.critical(
                        "[ExecutionGateway] auto_backfill startup check failed missing_hooks=%s (buy_halted=True, sells_allowed=True)",
                        ",".join(missing),
                    )
                if raise_on_error:
                    raise AutoBackfillReadinessError(reason, missing_hooks=missing)
                return {
                    "ok": False,
                    "enabled": True,
                    "legacy": False,
                    "reason": reason,
                    "missing_hooks": list(missing),
                    "buy_halted": True,
                    "sells_allowed": True,
                    "alerts": alerts,
                }

            self._auto_backfill_missing_hooks = []
            self._auto_backfill_startup_error = None
            if (self._auto_backfill_buy_halt_reason or "").startswith("auto_backfill_"):
                self._auto_backfill_buy_halt_reason = None
            return {
                "ok": True,
                "enabled": True,
                "legacy": False,
                "reason": None,
                "missing_hooks": [],
                "buy_halted": self._auto_backfill_buy_halt_reason is not None,
                "sells_allowed": True,
                "alerts": [],
            }

    def ensure_started(self) -> None:
        self._runtime_guard()
        with self._lock:
            if self._started:
                if self._unhealthy_reason:
                    raise RuntimeError(self._unhealthy_reason)
                return
            account = self._connect_account()
            self._account = account
            self._connected = True
            self._stop.clear()
            self._event_thread = threading.Thread(target=self._event_loop, name="broker-event-writer", daemon=True)
            self._event_thread.start()
            self._reconcile_thread = threading.Thread(target=self._reconcile_loop, name="broker-reconciler", daemon=True)
            self._reconcile_thread.start()
            self._started = True
            # Card #987 Req 3 & 4: evaluate auto-backfill toggle & startup hook wiring BEFORE reconcile.
            # On missing hook or unreadable config: buys are halted, sells stay running, alert/error emitted.
            startup_readiness = self.verify_auto_backfill_readiness(raise_on_error=False)
            self.reconcile_once()
            # CR r4 F3: on startup/restart, immediately finalize any prior-day unclosed legs
            # (e.g. if gateway was offline from 13:35 through midnight).
            try:
                now_tw = self._clock().astimezone(_TW)
                today = now_tw.date().isoformat()
                if callable(getattr(self.repository, "unclosed_legs_for_date", None)):
                    self.reconcile_unclosed_legs_after_close(
                        trade_date=today,
                        include_today=False,
                        _readiness=startup_readiness,
                    )
                    self._last_premarket_reconcile_date = today
            except Exception as exc:
                logger.error(
                    "[ExecutionGateway] startup prior-day reconciliation failed: %s",
                    sanitize_sensitive_text(f"{type(exc).__name__}:{exc}", env=self.env),
                )

    def health(self) -> dict[str, Any]:
        return {
            "started": self._started,
            "connected": self._connected,
            "healthy": self._started and self._connected and self._unhealthy_reason is None,
            "unhealthy_reason": self._unhealthy_reason,
            "buy_halted": self._auto_backfill_buy_halt_reason is not None,
            "buy_halt_reason": self._auto_backfill_buy_halt_reason,
            "auto_backfill_enabled": self._auto_backfill_enabled,
            "auto_backfill_startup_error": self._auto_backfill_startup_error,
            "auto_backfill_missing_hooks": list(self._auto_backfill_missing_hooks),
            "callback_queue_depth": self._events.qsize(),
            "callback_queue_overflow": self._callback_overflow,
            "event_writer_alive": bool(self._event_thread and self._event_thread.is_alive()),
            "reconciler_alive": bool(self._reconcile_thread and self._reconcile_thread.is_alive()),
        }

    def _trade_cache_degraded(self) -> bool:
        with self._lock:
            if self._account is None:
                return False
            check = getattr(self._account.api, "trade_cache_health", None)
            if not callable(check):
                return False
            health = check(self._account.api.stock_account)
            return str(getattr(getattr(health, "state", None), "value", getattr(health, "state", ""))).lower() == "degraded"

    def _place_direct(self, *, symbol: str, side: str, quantity: int, price: float, odd_lot: bool, exchange: str, client_tag: str) -> str:
        if self._account is None:
            raise RuntimeError("execution_gateway_not_started")
        api = self._account.api
        import shioaji as sj

        contract = sj.Stock(
            security_type=sj.SecurityType.Stock,
            code=symbol,
            exchange=sj.Exchange.TSE if exchange == "TSE" else sj.Exchange.OTC,
        )
        order = api.Order(
            price=float(price),
            quantity=int(quantity),
            action=sj.Action.Buy if side == "buy" else sj.Action.Sell,
            price_type=sj.StockPriceType.LMT,
            order_type=sj.OrderType.ROD,
            order_cond="Cash",
            account=api.stock_account,
            order_lot=sj.StockOrderLot.IntradayOdd if odd_lot else sj.StockOrderLot.Common,
            custom_field=client_tag,
        )
        trade = api.place_order(contract, order)
        status = _field(trade, "status", {})
        status_name = str(getattr(_field(status, "status", ""), "value", _field(status, "status", ""))).lower()
        status_code = str(_field(status, "status_code", "") or "")
        if status_name in {"failed", "rejected", "inactive"} or status_code not in {"", "0", "00"}:
            raise BrokerOrderRejected("broker_order_rejected")
        return str(_field(status, "id", "") or _field(_field(trade, "order", {}), "id", ""))

    def _dispatch_unreadable_block_alert(
        self,
        reason: str,
        *,
        side: str | None = None,
        buy_count: int = 0,
        sell_count: int = 0,
        trading_date: str | None = None,
        occurred_at: datetime | None = None,
    ) -> None:
        notifier = getattr(self.submission_control, "notify_blocked_if_unreadable", None)
        if callable(notifier):
            try:
                notifier(
                    reason,
                    buy_count=buy_count,
                    sell_count=sell_count,
                    side=side,
                    trading_date=trading_date,
                    now=occurred_at,
                )
            except TypeError:
                notifier(
                    reason,
                    buy_count=buy_count,
                    sell_count=sell_count,
                    side=side,
                    trading_date=trading_date,
                )
        else:
            notify_control_unreadable_blocked(
                reason=reason,
                buy_count=buy_count,
                sell_count=sell_count,
                side=side,
                trading_date=trading_date,
                now=occurred_at if occurred_at is not None else self._now(),
                env=self.env,
            )

    def _notify_unreadable_block(
        self,
        reason: str,
        *,
        side: str | None = None,
        buy_count: int = 0,
        sell_count: int = 0,
        trading_date: str | None = None,
    ) -> None:
        if unreadable_control_reason(reason) is None:
            return
        occurred_at = self._now()
        enqueued = self._alert_dispatcher.enqueue(
            lambda: self._dispatch_unreadable_block_alert(
                reason,
                side=side,
                buy_count=buy_count,
                sell_count=sell_count,
                trading_date=trading_date,
                occurred_at=occurred_at,
            )
        )
        if not enqueued:
            logger.warning(
                "[ExecutionGateway] async alert queue unavailable or full (reason=%s, side=%s, buys=%d, sells=%d)",
                unreadable_control_reason(reason),
                side or "unknown",
                max(0, int(buy_count)),
                max(0, int(sell_count)),
            )

    def flush_alerts(self, timeout: float = ALERT_CLOSE_FLUSH_TIMEOUT_SECONDS) -> bool:
        """Wait up to ``timeout`` seconds for queued unreadable-control alerts to finish dispatching."""
        return self._alert_dispatcher.flush(timeout=timeout)

    def assert_live_submission_allowed(
        self,
        *,
        side: str | None = None,
        buy_count: int = 0,
        sell_count: int = 0,
        trading_date: str | None = None,
        expected_kind: str | None = None,
    ) -> None:
        try:
            if side is not None and hasattr(self.submission_control, "closed_reason_for_side"):
                fn = self.submission_control.closed_reason_for_side
                kwargs: dict[str, Any] = {}
                if _accepts_kwarg(fn, "trading_date"):
                    kwargs["trading_date"] = trading_date
                if expected_kind is not None and _accepts_kwarg(fn, "expected_kind"):
                    kwargs["expected_kind"] = expected_kind
                reason = fn(side, **kwargs)
            else:
                fn = self.submission_control.closed_reason
                kwargs = {}
                if expected_kind is not None and _accepts_kwarg(fn, "expected_kind"):
                    kwargs["expected_kind"] = expected_kind
                reason = fn(**kwargs)
        except Exception as exc:
            self._notify_unreadable_block(
                "live_submission_control_unavailable",
                side=side,
                buy_count=buy_count,
                sell_count=sell_count,
                trading_date=trading_date,
            )
            raise LiveSubmissionBlocked("live_submission_control_unavailable") from exc
        if reason is not None:
            self._notify_unreadable_block(
                str(reason),
                side=side,
                buy_count=buy_count,
                sell_count=sell_count,
                trading_date=trading_date,
            )
            raise LiveSubmissionBlocked(str(reason))
        # Card #987 Req 3 & 4: fail-closed buy halt keeps sells/stop-losses running.
        if self._auto_backfill_buy_halt_reason is not None and str(side or "").strip().lower() != "sell":
            if self._auto_backfill_startup_error is not None:
                raise LiveSubmissionBlocked(f"live_buy_halted:{self._auto_backfill_startup_error}")
            # For prior-day uncertain-leg halts, verify against live DB whether any prior-day
            # non-terminal leg still exists: if M1-c/Wei already resolved it via manual backfill
            # or alignment, auto-lift the stale in-memory halt; on DB read failure, fail closed!
            unclosed_reader = getattr(self.repository, "unclosed_legs_for_date", None)
            still_halted = True
            if callable(unclosed_reader):
                try:
                    day = str(trading_date or self._clock().astimezone(_TW).date().isoformat())
                    try:
                        raw_unclosed = list(unclosed_reader(day, include_today=False, include_reserved=False) or [])
                    except TypeError:
                        raw_unclosed = list(unclosed_reader(day) or [])
                    remaining_prior = [
                        lg for lg in raw_unclosed
                        if str(lg.get("trade_date") or "") < day
                        and str(lg.get("status") or "").upper()
                        in {"SUBMITTING", "UNKNOWN", "ACKNOWLEDGED", "PARTIALLY_FILLED"}
                    ]
                    if not remaining_prior:
                        self._auto_backfill_buy_halt_reason = None
                        still_halted = False
                except Exception:
                    still_halted = True
            if still_halted:
                raise LiveSubmissionBlocked(f"live_buy_halted:{self._auto_backfill_buy_halt_reason}")

    def submit_leg(
        self,
        *,
        symbol: str,
        side: str,
        quantity: int,
        price: float,
        odd_lot: bool,
        exchange: str,
        client_tag: str,
        expires_at: datetime | str,
        now: datetime | Callable[[], datetime] | None = None,
        trading_date: str | None = None,
        expected_kind: str | None = None,
    ) -> str:
        if not re.fullmatch(r"[A-Za-z0-9]{6}", client_tag):
            raise RuntimeError("broker_client_tag_invalid")
        with self._lock:
            self.assert_live_submission_allowed(
                side=side, trading_date=trading_date, expected_kind=expected_kind
            )
            slow_path = not self._started  # broker login has no time bound
            self.ensure_started()
            if self._trade_cache_degraded():
                self.reconcile_once()
                slow_path = True
            if slow_path:
                # A pause acknowledged during login or reconciliation must still stop this leg.
                self.assert_live_submission_allowed(
                    side=side, trading_date=trading_date, expected_kind=expected_kind
                )
            health = self.health()
            if not health["healthy"]:
                raise RuntimeError(str(health["unhealthy_reason"] or "execution_gateway_unhealthy"))
            # F2: Re-check order expiry AFTER reading control state (and login/reconcile) and BEFORE place_order.
            deadline = parse_time(expires_at) if isinstance(expires_at, str) else expires_at
            current_time = now() if callable(now) else (now if now is not None else self._now())
            if deadline is None or deadline.tzinfo is None or current_time >= deadline:
                raise LiveSubmissionBlocked("execution_packet_expired_before_place_order")
            order_id = self._place_direct(
                symbol=symbol,
                side=side,
                quantity=quantity,
                price=price,
                odd_lot=odd_lot,
                exchange=exchange,
                client_tag=client_tag,
            )
            if not order_id.strip():
                raise RuntimeError("broker_order_id_empty")
            return order_id

    def revalidate_broker_truth(self, *, symbol: str) -> dict[str, Any]:
        """Read cash/position/account directly from the active broker session."""
        self.ensure_started()
        with self._lock:
            if self._account is None:
                raise RuntimeError("execution_gateway_not_started")
            import shioaji as sj

            api = self._account.api
            cash = float(self._account.get_cash())
            positions = list(api.list_positions(api.stock_account, unit=sj.Unit.Share) or [])
            position_shares = 0
            held_totals: dict[str, int] = {}
            for position in positions:
                code = str(_field(position, "code", "") or _field(position, "stock_id", ""))
                qty = int(float(_field(position, "quantity", 0) or 0))
                if code:
                    held_totals[code] = held_totals.get(code, 0) + qty
                if code == symbol:
                    position_shares += qty
            held_symbols = sorted(code for code, qty in held_totals.items() if qty > 0)
            actual_account_id = str(_field(api.stock_account, "account_id", "") or "")
            expected_account_id = str(self.env.get("SHIOAJI_ACCOUNT_ID") or "")
            return {
                "status": "ready",
                "observed_at": datetime.now(timezone.utc).isoformat(),
                "available_cash": cash,
                "position_shares": position_shares,
                "held_symbols": held_symbols,
                "account_match": bool(actual_account_id and expected_account_id and actual_account_id == expected_account_id),
            }

    def _read_admitted(self, symbols: list[str]) -> None:
        if not _truthy(self.env.get("LIVE_EXECUTION_SHADOW_BROKER_READ_ENABLED")):
            raise RuntimeError("live_account_broker_read_disabled")
        if not 1 <= len(symbols) <= 50 or any(not re.fullmatch(r"[0-9A-Z]{4,6}", s or "") for s in symbols):
            raise ValueError("broker_read_symbols_invalid")

    def _contract(self, symbol: str, now: datetime, *, current: bool) -> Any:
        """The broker's contract for symbol; current=True also needs today's (Taipei) table.
        Call under the broker lock."""
        api = self._account.api
        contract = api.Contracts.Stocks.get(symbol)
        stale = contract is None or (
            current and _contract_day(_field(contract, "update_date")) != now.astimezone(_TW).date())
        last = self._contracts_refreshed_at
        if stale and (last is None or now - last >= _CONTRACT_REFRESH_INTERVAL):
            self._contracts_refreshed_at = now  # a failed download is throttled too
            try:
                api.fetch_contracts(contract_download=True, contracts_timeout=_CONTRACT_DOWNLOAD_TIMEOUT_MS)
            except Exception as exc:
                raise RuntimeError(f"broker_contract_refresh_failed:{type(exc).__name__}") from None
            contract = api.Contracts.Stocks.get(symbol)
        if contract is None:
            raise ValueError("broker_contract_missing")
        return contract

    def broker_truth(self, *, symbol: str) -> dict[str, Any]:
        """Read-only broker truth for one Live packet: today's exchange and price band from the
        broker's own contract table, plus cash and position. Same read admission as observations."""
        self._read_admitted([symbol])
        self.ensure_started()
        now = self._clock()
        today = now.astimezone(_TW).date()
        with self._lock:
            if self._account is None:
                raise RuntimeError("execution_gateway_not_started")
            contract = self._contract(symbol, now, current=True)
            exchange = str(getattr(_field(contract, "exchange"), "value", _field(contract, "exchange")) or "")
            band = {name: _field(contract, source) for name, source in (
                ("reference_price", "reference"), ("limit_up", "limit_up"), ("limit_down", "limit_down"))}
            updated, suspended = _field(contract, "update_date"), _field(contract, "trading_suspended")
            account = self.revalidate_broker_truth(symbol=symbol)
        if account.get("account_match") is not True:
            raise ValueError("live_account_identity_mismatch")
        # A band from an earlier day is not today's, even after a refresh.
        if _contract_day(updated) != today or suspended is True:
            raise ValueError("broker_truth_contract_not_current")
        if (exchange not in {"TSE", "OTC"} or not all(_finite_positive(v) for v in band.values())
                or not band["limit_down"] <= band["reference_price"] <= band["limit_up"]):
            raise ValueError("broker_truth_contract_invalid")
        return {"status": "ready", "observed_at": account["observed_at"], "exchange": exchange,
                **{k: float(v) for k, v in band.items()},
                "available_cash": float(account["available_cash"]), "position_shares": int(account["position_shares"])}

    def marks(self, *, symbols: list[str]) -> dict[str, Any]:
        """Read-only marks for valuing Live holdings: the last trade and its Taiwan date, or, for a
        holding with no trade yet today, today's reference price from the broker's contract table
        (Wei 10/30 Q1; an earlier day's table or a suspended contract gives no mark)."""
        self._read_admitted(symbols)
        self.ensure_started()
        with self._lock:
            if self._account is None:
                raise RuntimeError("execution_gateway_not_started")
            now = self._clock()
            contracts = [self._contract(s, now, current=False) for s in symbols]
            snapshots = list(self._account.api.snapshots(contracts, timeout=_SNAPSHOT_TIMEOUT_MS) or [])
        today = now.astimezone(_TW).date()
        marks, untraded = self._snapshot_marks(symbols, snapshots, today.isoformat())
        for symbol in sorted(untraded):  # only a snapshot that shows no trade today; a missing one gives nothing
            with self._lock:
                try:
                    contract = self._contract(symbol, now, current=True)
                except Exception:
                    continue  # no current table: no mark, so the controller has no NAV and buys nothing
                reference, updated = _field(contract, "reference"), _field(contract, "update_date")
                suspended = _field(contract, "trading_suspended")
            if _contract_day(updated) == today and suspended is not True and _finite_positive(reference):
                marks[symbol] = {"price": float(reference), "date": today.isoformat(), "source": "contract_reference"}
        return {"status": "ready", "marks": marks}

    @staticmethod
    def _snapshot_marks(symbols: list[str], snapshots: list[Any], today: str) -> tuple[dict[str, Any], set[str]]:
        """Dated last trades, and the codes whose snapshot shows no trade today (zero volume, or
        a last trade from an earlier day)."""
        marks: dict[str, Any] = {}
        untraded: set[str] = set()
        for snapshot in snapshots:
            code, close, ts = _field(snapshot, "code"), _field(snapshot, "close"), _field(snapshot, "ts")
            volume = _field(snapshot, "total_volume")
            if code not in symbols or isinstance(volume, bool) or not isinstance(volume, int):
                continue
            if volume == 0:
                untraded.add(code)  # no trade yet: close would be an earlier day's price
                continue
            if volume < 0 or not _finite_positive(close) or isinstance(ts, bool) or not isinstance(ts, int):
                continue
            # ts is nanoseconds; Taiwan session hours fall on the same calendar date whether it
            # encodes UTC or Taiwan wall time, so only the date is used (sessions end 13:30).
            day = datetime.fromtimestamp(ts / 1e9, timezone.utc).date().isoformat()
            marks[code] = {"price": float(close), "source": "snapshot_last_trade", "date": day}
            if day < today:
                untraded.add(code)
        return marks, untraded - {code for code, mark in marks.items() if mark["date"] == today}

    def capture_account_observation(
        self,
        *,
        request_id: str,
        repository: Any = None,
        persist: bool = True,
    ) -> dict[str, Any]:
        # Read admission is independent of order admission. A return to Paper
        # must retain broker reconciliation without granting submission rights.
        # When persist=False (CR r3 F2), performs a read-only broker check with ZERO DB writes.
        if not _truthy(self.env.get("LIVE_EXECUTION_SHADOW_BROKER_READ_ENABLED")):
            raise RuntimeError("live_account_broker_read_disabled")
        if not request_id.strip() or len(request_id) > 128:
            raise ValueError("live_account_request_id_invalid")
        from services.live_account_snapshot import LiveAccountObservations, capture_observation
        import shioaji as sj

        self.ensure_started()
        with self._lock:
            if self._account is None:
                raise RuntimeError("execution_gateway_not_started")
            target_repo = None if not persist else (repository if repository is not None else LiveAccountObservations())
            return capture_observation(
                self._account,
                expected_account_id=str(self.env.get("SHIOAJI_ACCOUNT_ID") or ""),
                request_id=request_id,
                repository=target_repo,
                share_unit=sj.Unit.Share,
                persist=persist,
            )

    def reconcile_once(self) -> dict[str, Any]:
        if self._account is None:
            return {"status": "not_started", "trade_count": 0, "seen_broker_order_ids": [], "seen_client_tags": []}
        with self._lock:
            if callable(self._intraday_trades_query):
                trades = list(self._intraday_trades_query(self._account) or [])
            elif self._auto_backfill_enabled is True:
                return {
                    "status": "hook_missing",
                    "reason": "auto_backfill_startup_hook_missing:intraday_trades_query",
                    "trade_count": 0,
                    "seen_broker_order_ids": [],
                    "seen_client_tags": [],
                }
            else:
                api = self._account.api
                api.update_status(api.stock_account, timeout=2000)
                trades = list(api.list_trades() or [])
            unknown_lot = False
            seen_order_ids: set[str] = set()
            seen_client_tags: set[str] = set()
            for trade in trades:
                status = _field(trade, "status", {})
                order = _field(trade, "order", {})
                broker_order_id = str(_field(status, "id", "") or _field(order, "id", "")).strip()
                client_tag = str(_field(order, "custom_field", "") or "").strip()
                if broker_order_id:
                    seen_order_ids.add(broker_order_id)
                if client_tag:
                    seen_client_tags.add(client_tag)
                order_lot = _lot_type(_field(order, "order_lot", ""))
                if order_lot not in {"Common", "IntradayOdd", "Odd", "Fixing"}:
                    unknown_lot = True
                    continue
                self._unverified_fill_order_ids.discard(broker_order_id)
                multiplier = 1 if "Odd" in order_lot else 1000
                deal_quantity = int(_field(status, "deal_quantity", 0) or 0)
                deals = list(_field(status, "deals", []) or [])
                total_value = 0.0
                total_quantity = 0
                for deal in deals:
                    qty = int(_field(deal, "quantity", 0) or 0) * multiplier
                    total_quantity += qty
                    total_value += float(_field(deal, "price", 0) or 0) * qty
                raw_modified = str(_field(status, "modified_time", "") or "").strip()
                payload = {
                    "broker_order_id": broker_order_id,
                    "client_tag": client_tag,
                    "status": str(_field(status, "status", "")),
                    "filled_shares": max(deal_quantity * multiplier, total_quantity),
                    "average_fill_price": total_value / total_quantity if total_quantity > 0 else None,
                    "modified_time": raw_modified,
                    "event_time": raw_modified or datetime.now(timezone.utc).isoformat(),
                    "event_time_synthetic": not bool(raw_modified),
                    "exchange_sequence": str(_field(order, "ordno", "") or _field(order, "seqno", "")),
                }
                self.repository.record_broker_event("STATUS_RECONCILIATION", payload, source="shioaji_update_status")
            if unknown_lot or self._unverified_fill_order_ids:
                self._unhealthy_reason = "broker_fill_lot_type_unrecognized"
            elif self._trade_cache_degraded():
                self._unhealthy_reason = "broker_trade_cache_degraded"
            elif self._unhealthy_reason and (
                self._unhealthy_reason.startswith("broker_connection:")
                or self._unhealthy_reason == "broker_reconciliation_failed"
                or self._unhealthy_reason == "broker_event_persistence_failed"
                or self._unhealthy_reason == "broker_fill_lot_type_unrecognized"
                or self._unhealthy_reason == "broker_trade_cache_degraded"
            ):
                self._unhealthy_reason = None
            self._connected = True
            return {
                "status": "ok",
                "trade_count": len(trades),
                "seen_broker_order_ids": sorted(seen_order_ids),
                "seen_client_tags": sorted(seen_client_tags),
            }

    def _read_broker_holdings_map(
        self,
        broker_holdings: Mapping[str, Any] | list[Mapping[str, Any]] | None = None,
    ) -> tuple[dict[str, int] | None, str | None]:
        """Read normalized `{symbol: shares}` from explicit input or active broker `list_positions`.

        Fail-closed: returns `(None, error_reason)` if holdings cannot be read or are malformed.
        """
        if broker_holdings is not None:
            try:
                return normalize_broker_holdings(broker_holdings), None
            except Exception as exc:
                return None, f"broker_holdings_invalid:{type(exc).__name__}"
        if self._account is None:
            return None, "execution_gateway_not_started"
        if callable(self._holdings_query):
            try:
                raw_holdings = self._holdings_query(self._account)
                if raw_holdings is None:
                    return None, "broker_positions_empty_none"
                return normalize_broker_holdings(raw_holdings), None
            except Exception as exc:
                return None, sanitize_sensitive_text(
                    f"broker_positions_query_failed:{type(exc).__name__}", env=self.env
                )
        if self._auto_backfill_enabled is True:
            return None, "auto_backfill_startup_hook_missing:holdings_query"
        api = getattr(self._account, "api", None)
        list_positions = getattr(api, "list_positions", None)
        if not callable(list_positions):
            return None, "broker_positions_unavailable"
        try:
            stock_account = getattr(api, "stock_account", None)
            try:
                import shioaji as sj

                share_unit = sj.Unit.Share
            except Exception:
                share_unit = None
            try:
                raw_positions = (
                    list_positions(stock_account, unit=share_unit)
                    if share_unit is not None
                    else list_positions(stock_account)
                )
            except TypeError:
                raw_positions = list_positions(stock_account)
            if raw_positions is None:
                return None, "broker_positions_empty_none"
            totals: dict[str, int] = {}
            for pos in raw_positions:
                code = str(_field(pos, "code", "") or _field(pos, "symbol", "") or _field(pos, "stock_id", "")).strip()
                raw_qty = _field(pos, "shares", None)
                if raw_qty is None:
                    raw_qty = _field(pos, "quantity", None)
                if not code or raw_qty is None or isinstance(raw_qty, bool):
                    return None, "broker_positions_malformed"
                qty_f = float(raw_qty)
                if not math.isfinite(qty_f) or qty_f < 0 or not qty_f.is_integer():
                    return None, "broker_positions_malformed"
                qty = int(qty_f)
                if qty > 0:
                    totals[code] = totals.get(code, 0) + qty
            return totals, None
        except Exception as exc:
            return None, sanitize_sensitive_text(
                f"broker_positions_query_failed:{type(exc).__name__}", env=self.env
            )

    def _emit_gateway_alert(
        self,
        alerts: list[dict[str, Any]],
        *,
        event: str,
        reason: str,
        symbol: str | None = None,
        shares: int | None = None,
        extra: Mapping[str, Any] | None = None,
        alert_callback: Callable[[Mapping[str, Any]], Any] | None = None,
    ) -> dict[str, Any]:
        raw_record: dict[str, Any] = {
            "event": event,
            "reason": reason,
            "zh_label": reason_zh_label(reason),
            "symbol": symbol,
            "shares": shares,
            **(dict(extra) if isinstance(extra, Mapping) else {}),
        }
        record = sanitize_alert_record(raw_record, env=self.env)
        alerts.append(record)
        logger.warning(
            "[ExecutionGateway] alert event=%s reason=%s symbol=%s shares=%s",
            record.get("event") or "-",
            record.get("reason") or "-",
            record.get("symbol") or "-",
            record.get("shares") if record.get("shares") is not None else "-",
        )
        cb = alert_callback or self._alert_callback
        if callable(cb):
            try:
                cb(record)
            except Exception as exc:
                logger.error(
                    "[ExecutionGateway] alert_callback failed: %s",
                    sanitize_sensitive_text(type(exc).__name__, env=self.env),
                )
        return record

    def _mark_leg_uncertain(
        self,
        leg: Mapping[str, Any],
        *,
        reason: str,
        now_iso: str,
        details: Mapping[str, Any],
    ) -> dict[str, Any]:
        leg_id = str(leg.get("leg_id") or "")
        marker = getattr(self.repository, "mark_leg_fill_uncertain", None)
        if callable(marker):
            updated = marker(leg_id, reason, {"event_time": now_iso, **dict(details)})
            if isinstance(updated, Mapping):
                return dict(updated)
        mark_unknown = getattr(self.repository, "mark_submit_unknown", None)
        if callable(mark_unknown):
            mark_unknown(leg_id, reason, {"event_time": now_iso, **dict(details)})
        return {**dict(leg), "status": "UNKNOWN", "last_error": reason}

    @staticmethod
    def _invoke_fill_history_query(
        query_fn: Callable[..., Any],
        *,
        broker_order_ids: list[str],
        trade_dates: list[str],
    ) -> Any:
        trade_date_arg: Any = trade_dates[0] if len(trade_dates) == 1 else list(trade_dates)
        if _accepts_kwarg(query_fn, "broker_order_ids") and _accepts_kwarg(query_fn, "trade_date"):
            return query_fn(broker_order_ids=list(broker_order_ids), trade_date=trade_date_arg)
        if _accepts_kwarg(query_fn, "broker_order_ids"):
            return query_fn(broker_order_ids=list(broker_order_ids))
        return query_fn(list(broker_order_ids), trade_date_arg)

    def _resolve_hashed_account_scope(self, explicit_scope: str | None) -> str | None:
        if explicit_scope:
            return explicit_scope
        if self._account is None:
            return None
        api = getattr(self._account, "api", None)
        stock_account = getattr(api, "stock_account", None)
        expected_id = str(self.env.get("SHIOAJI_ACCOUNT_ID") or "").strip()
        broker_id = str(_field(stock_account, "broker_id", "") or "").strip()
        if not expected_id or not broker_id:
            return None
        from services.live_account_snapshot import account_scope as compute_account_scope

        return compute_account_scope(stock_account, expected_id)

    def reconcile_prior_day_fills_before_open(
        self,
        *,
        trade_date: str | None = None,
        query_broker_fills: Callable[..., Any] | None = None,
        broker_holdings: Mapping[str, Any] | list[Mapping[str, Any]] | None = None,
        account_scope: str | None = None,
        alert_callback: Callable[[Mapping[str, Any]], Any] | None = None,
        _readiness: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Card #985 Req 2 + Card #987: Pre-open automatic broker fill-history query & idempotent backfill.

        Strict matching & fail-closed rules:
        - Respects `trading:live_config.auto_backfill_missed_fills_enabled` when `live_config_loader`
          is wired: OFF -> legacy behavior (no auto-backfill), unreadable -> halt buys + alert,
          ON with any missing hook -> halt buys + alert (sells stay running).
        - Queries broker fill history ONLY via injectable `query_broker_fills` (or configured
          `self._fill_history_query`); never dials Shioaji without an explicit live adapter.
        - Matches strictly by `broker_order_id` (plus symbol, side, account_scope, positive
          `filled_shares <= remaining_unfilled`, positive `price`, valid `filled_at`).
        - Uses exact broker-reported `price`, `shares`, `filled_at`, and optional exact `fee`/`tax`
          (never estimates price or shares).
        - On timeout, exception, conversion failure, empty return, or unmatched uncertain leg:
          NEVER guesses `filled=0`; marks/preserves leg as `UNKNOWN`, halts buys, keeps sells
          running, and emits sanitized alert.
        """
        day = str(trade_date or self._clock().astimezone(_TW).date().isoformat())
        with self._lock:
            now_utc = self._now().astimezone(timezone.utc)
            now_iso = now_utc.isoformat()
            readiness: Mapping[str, Any] | None = _readiness
            if query_broker_fills is None and self._live_config_loader is not None:
                if readiness is None:
                    readiness = self.verify_auto_backfill_readiness(
                        raise_on_error=False,
                        alert_callback=alert_callback,
                    )
                if readiness.get("enabled") is None:
                    return {
                        "status": "config_unreadable",
                        "reason": str(readiness.get("reason") or "auto_backfill_live_config_unreadable"),
                        "trade_date": day,
                        "checked_legs": 0,
                        "backfilled_legs": [],
                        "uncertain_legs": [],
                        "rejected_fills": [],
                        "alerts": list(readiness.get("alerts") or []),
                        "buys_halted": True,
                    }
                if readiness.get("enabled") is True and not readiness.get("ok"):
                    return {
                        "status": "startup_check_failed",
                        "reason": str(readiness.get("reason") or "auto_backfill_startup_hook_missing"),
                        "missing_hooks": list(readiness.get("missing_hooks") or []),
                        "trade_date": day,
                        "checked_legs": 0,
                        "backfilled_legs": [],
                        "uncertain_legs": [],
                        "rejected_fills": [],
                        "alerts": list(readiness.get("alerts") or []),
                        "buys_halted": True,
                    }
            unclosed_reader = getattr(self.repository, "unclosed_legs_for_date", None)
            if not callable(unclosed_reader):
                return {
                    "status": "ok",
                    "trade_date": day,
                    "checked_legs": 0,
                    "backfilled_legs": [],
                    "uncertain_legs": [],
                    "rejected_fills": [],
                    "alerts": [],
                    "buys_halted": False,
                }
            try:
                raw_unclosed = list(unclosed_reader(day, include_today=False, include_reserved=False) or [])
            except TypeError:
                raw_unclosed = [
                    lg for lg in (unclosed_reader(day) or [])
                    if str(lg.get("trade_date") or "") < day
                    and str(lg.get("status") or "").upper() in {"SUBMITTING", "UNKNOWN", "ACKNOWLEDGED", "PARTIALLY_FILLED"}
                ]
            prior_legs = [
                dict(lg)
                for lg in raw_unclosed
                if str(lg.get("trade_date") or "") < day
                and str(lg.get("status") or "").upper() in {"SUBMITTING", "UNKNOWN", "ACKNOWLEDGED", "PARTIALLY_FILLED"}
            ]
            if not prior_legs:
                if self._auto_backfill_startup_error is None:
                    self._auto_backfill_buy_halt_reason = None
                return {
                    "status": "ok",
                    "trade_date": day,
                    "checked_legs": 0,
                    "backfilled_legs": [],
                    "uncertain_legs": [],
                    "rejected_fills": [],
                    "alerts": [],
                    "buys_halted": self._auto_backfill_buy_halt_reason is not None,
                }

            holdings_map, holdings_err = self._read_broker_holdings_map(broker_holdings)
            all_ledgers_fn = getattr(self.repository, "all_system_position_ledgers", None)
            all_ledgers = (
                dict(all_ledgers_fn(today=day, now=now_utc))
                if callable(all_ledgers_fn)
                else {}
            )

            symbol_unfilled_by_side: dict[tuple[str, str], int] = {}
            for lg in prior_legs:
                sym = str(lg.get("symbol") or "").strip().upper()
                side = str(lg.get("side") or "").strip().lower()
                rem = max(0, int(lg.get("requested_shares") or 0) - int(lg.get("filled_shares") or 0))
                if sym and side in {"buy", "sell"} and rem > 0:
                    symbol_unfilled_by_side[(sym, side)] = symbol_unfilled_by_side.get((sym, side), 0) + rem

            alerts: list[dict[str, Any]] = []
            uncertain_legs: list[dict[str, Any]] = []
            backfilled_legs: list[dict[str, Any]] = []
            rejected_fills: list[dict[str, Any]] = []

            # Assess every prior-day leg with the shared holdings-vs-ledger uncertainty helper.
            legs_by_boid: dict[str, dict[str, Any]] = {}
            uncertain_by_leg_id: dict[str, dict[str, Any]] = {}
            trade_dates: set[str] = set()
            for lg in prior_legs:
                sym = str(lg.get("symbol") or "").strip().upper()
                side = str(lg.get("side") or "").strip().lower()
                req = int(lg.get("requested_shares") or 0)
                filled = int(lg.get("filled_shares") or 0)
                boid = str(lg.get("broker_order_id") or "").strip()
                ledger_shares = int((all_ledgers.get(sym) or {}).get("ledger_shares") or 0)
                broker_shares = holdings_map.get(sym, 0) if holdings_map is not None else None
                assessment = assess_prior_day_leg_fill_uncertainty(
                    side=side,
                    requested_shares=req,
                    recorded_filled_shares=filled,
                    ledger_shares=ledger_shares,
                    broker_shares=broker_shares,
                    symbol_unfilled_shares=symbol_unfilled_by_side.get((sym, side)),
                )
                if assessment["uncertain"]:
                    uncertain_by_leg_id[str(lg["leg_id"])] = {
                        "leg": lg,
                        "assessment": assessment,
                        "ledger_shares": ledger_shares,
                        "broker_shares": broker_shares,
                    }
                if boid and req > filled:
                    legs_by_boid[boid] = lg
                    if lg.get("trade_date"):
                        trade_dates.add(str(lg["trade_date"]))

            toggle_off = (
                query_broker_fills is None
                and readiness is not None
                and readiness.get("enabled") is False
            )
            fill_query = (
                None
                if toggle_off
                else (query_broker_fills if query_broker_fills is not None else self._fill_history_query)
            )
            if not legs_by_boid or fill_query is None:
                for leg_id, info in uncertain_by_leg_id.items():
                    lg = info["leg"]
                    assessment = info["assessment"]
                    g_reason = str(assessment["gateway_reason"] or PAST_DAY_FILL_UNCERTAIN_HOLDINGS_CHANGED_REASON)
                    self._mark_leg_uncertain(
                        lg,
                        reason=g_reason,
                        now_iso=now_iso,
                        details={
                            "ledger_shares": info["ledger_shares"],
                            "broker_shares": info["broker_shares"],
                            "holdings_error": holdings_err,
                            "assessment": assessment,
                        },
                    )
                    uncertain_legs.append({
                        "leg_id": leg_id,
                        "broker_order_id": lg.get("broker_order_id"),
                        "symbol": lg.get("symbol"),
                        "side": lg.get("side"),
                        "trade_date": lg.get("trade_date"),
                        "requested_shares": int(lg.get("requested_shares") or 0),
                        "filled_shares": int(lg.get("filled_shares") or 0),
                        "ledger_shares": info["ledger_shares"],
                        "broker_shares": info["broker_shares"],
                        "reason": g_reason,
                    })
                    self._emit_gateway_alert(
                        alerts,
                        event="prior_day_fill_uncertain",
                        reason=g_reason,
                        symbol=str(lg.get("symbol") or "") or None,
                        shares=assessment.get("suspected_missed_shares") or assessment.get("unfilled_shares"),
                        extra={"leg_id": leg_id, "broker_order_id": lg.get("broker_order_id")},
                        alert_callback=alert_callback,
                    )
                if uncertain_legs:
                    self._auto_backfill_buy_halt_reason = str(uncertain_legs[0]["reason"])
                elif self._auto_backfill_startup_error is None:
                    self._auto_backfill_buy_halt_reason = None
                return {
                    "status": "uncertain" if uncertain_legs else "ok",
                    "trade_date": day,
                    "checked_legs": len(prior_legs),
                    "backfilled_legs": [],
                    "uncertain_legs": uncertain_legs,
                    "rejected_fills": [],
                    "alerts": alerts,
                    "buys_halted": bool(uncertain_legs),
                }

            try:
                resolved_scope = self._resolve_hashed_account_scope(account_scope)
            except Exception as exc:
                safe_err = sanitize_sensitive_text(f"{type(exc).__name__}:{exc}", env=self.env)
                for lg in prior_legs:
                    leg_id = str(lg["leg_id"])
                    if leg_id in uncertain_by_leg_id or str(lg.get("broker_order_id") or "").strip() in legs_by_boid:
                        self._mark_leg_uncertain(
                            lg,
                            reason=PAST_DAY_FILL_UNCERTAIN_QUERY_FAILED_REASON,
                            now_iso=now_iso,
                            details={"query_error": safe_err},
                        )
                        uncertain_legs.append({
                            "leg_id": leg_id,
                            "broker_order_id": lg.get("broker_order_id"),
                            "symbol": lg.get("symbol"),
                            "side": lg.get("side"),
                            "trade_date": lg.get("trade_date"),
                            "reason": "broker_fill_history_query_failed",
                        })
                        self._emit_gateway_alert(
                            alerts,
                            event="broker_fill_history_query_failed",
                            reason="broker_fill_history_query_failed",
                            symbol=str(lg.get("symbol") or "") or None,
                            shares=max(0, int(lg.get("requested_shares") or 0) - int(lg.get("filled_shares") or 0)),
                            extra={"leg_id": leg_id, "broker_order_id": lg.get("broker_order_id"), "error_type": type(exc).__name__},
                            alert_callback=alert_callback,
                        )
                self._auto_backfill_buy_halt_reason = f"broker_fill_history_query_failed:{type(exc).__name__}"
                return {
                    "status": "query_failed",
                    "reason": self._auto_backfill_buy_halt_reason,
                    "trade_date": day,
                    "checked_legs": len(prior_legs),
                    "backfilled_legs": [],
                    "uncertain_legs": uncertain_legs,
                    "rejected_fills": [],
                    "alerts": alerts,
                    "buys_halted": True,
                }

            # Query broker fill history (fail-closed on timeout, conversion error, or exception: NEVER guess filled=0!).
            try:
                raw_fills = self._invoke_fill_history_query(
                    fill_query,
                    broker_order_ids=sorted(legs_by_boid.keys()),
                    trade_dates=sorted(trade_dates) or [day],
                )
            except TimeoutError as exc:
                safe_err = sanitize_sensitive_text(f"TimeoutError:{exc}", env=self.env)
                for lg in prior_legs:
                    leg_id = str(lg["leg_id"])
                    if leg_id in uncertain_by_leg_id or str(lg.get("broker_order_id") or "").strip() in legs_by_boid:
                        self._mark_leg_uncertain(
                            lg,
                            reason=PAST_DAY_FILL_UNCERTAIN_QUERY_FAILED_REASON,
                            now_iso=now_iso,
                            details={"query_error": safe_err},
                        )
                        uncertain_legs.append({
                            "leg_id": leg_id,
                            "broker_order_id": lg.get("broker_order_id"),
                            "symbol": lg.get("symbol"),
                            "side": lg.get("side"),
                            "trade_date": lg.get("trade_date"),
                            "reason": "broker_fill_history_query_timeout",
                        })
                        self._emit_gateway_alert(
                            alerts,
                            event="broker_fill_history_query_failed",
                            reason="broker_fill_history_query_timeout",
                            symbol=str(lg.get("symbol") or "") or None,
                            shares=max(0, int(lg.get("requested_shares") or 0) - int(lg.get("filled_shares") or 0)),
                            extra={"leg_id": leg_id, "broker_order_id": lg.get("broker_order_id")},
                            alert_callback=alert_callback,
                        )
                self._auto_backfill_buy_halt_reason = "broker_fill_history_query_timeout"
                return {
                    "status": "query_failed",
                    "reason": "broker_fill_history_query_timeout",
                    "trade_date": day,
                    "checked_legs": len(prior_legs),
                    "backfilled_legs": [],
                    "uncertain_legs": uncertain_legs,
                    "rejected_fills": [],
                    "alerts": alerts,
                    "buys_halted": True,
                }
            except BrokerFillConversionError as exc:
                safe_reason = sanitize_sensitive_text(exc.reason, env=self.env)
                for lg in prior_legs:
                    leg_id = str(lg["leg_id"])
                    if leg_id in uncertain_by_leg_id or str(lg.get("broker_order_id") or "").strip() in legs_by_boid:
                        self._mark_leg_uncertain(
                            lg,
                            reason=PAST_DAY_FILL_UNCERTAIN_QUERY_FAILED_REASON,
                            now_iso=now_iso,
                            details={"conversion_error": safe_reason},
                        )
                        uncertain_legs.append({
                            "leg_id": leg_id,
                            "broker_order_id": lg.get("broker_order_id"),
                            "symbol": lg.get("symbol"),
                            "side": lg.get("side"),
                            "trade_date": lg.get("trade_date"),
                            "reason": safe_reason,
                        })
                        self._emit_gateway_alert(
                            alerts,
                            event="broker_fill_conversion_unreadable",
                            reason="broker_fill_conversion_unreadable",
                            symbol=str(lg.get("symbol") or "") or None,
                            shares=max(0, int(lg.get("requested_shares") or 0) - int(lg.get("filled_shares") or 0)),
                            extra={"leg_id": leg_id, "broker_order_id": lg.get("broker_order_id"), "detail": safe_reason},
                            alert_callback=alert_callback,
                        )
                self._auto_backfill_buy_halt_reason = safe_reason
                return {
                    "status": "unreadable",
                    "reason": safe_reason,
                    "trade_date": day,
                    "checked_legs": len(prior_legs),
                    "backfilled_legs": [],
                    "uncertain_legs": uncertain_legs,
                    "rejected_fills": [],
                    "alerts": alerts,
                    "buys_halted": True,
                }
            except Exception as exc:
                safe_err = sanitize_sensitive_text(f"{type(exc).__name__}:{exc}", env=self.env)
                for lg in prior_legs:
                    leg_id = str(lg["leg_id"])
                    if leg_id in uncertain_by_leg_id or str(lg.get("broker_order_id") or "").strip() in legs_by_boid:
                        self._mark_leg_uncertain(
                            lg,
                            reason=PAST_DAY_FILL_UNCERTAIN_QUERY_FAILED_REASON,
                            now_iso=now_iso,
                            details={"query_error": safe_err},
                        )
                        uncertain_legs.append({
                            "leg_id": leg_id,
                            "broker_order_id": lg.get("broker_order_id"),
                            "symbol": lg.get("symbol"),
                            "side": lg.get("side"),
                            "trade_date": lg.get("trade_date"),
                            "reason": "broker_fill_history_query_failed",
                        })
                        self._emit_gateway_alert(
                            alerts,
                            event="broker_fill_history_query_failed",
                            reason="broker_fill_history_query_failed",
                            symbol=str(lg.get("symbol") or "") or None,
                            shares=max(0, int(lg.get("requested_shares") or 0) - int(lg.get("filled_shares") or 0)),
                            extra={"leg_id": leg_id, "broker_order_id": lg.get("broker_order_id"), "error_type": type(exc).__name__},
                            alert_callback=alert_callback,
                        )
                self._auto_backfill_buy_halt_reason = f"broker_fill_history_query_failed:{type(exc).__name__}"
                return {
                    "status": "query_failed",
                    "reason": f"broker_fill_history_query_failed:{type(exc).__name__}",
                    "trade_date": day,
                    "checked_legs": len(prior_legs),
                    "backfilled_legs": [],
                    "uncertain_legs": uncertain_legs,
                    "rejected_fills": [],
                    "alerts": alerts,
                    "buys_halted": True,
                }

            fills_list = list(raw_fills) if raw_fills is not None else []
            # Group valid broker fill records strictly by broker_order_id.
            fills_by_boid: dict[str, list[dict[str, Any]]] = {}
            for raw_item in fills_list:
                if not isinstance(raw_item, Mapping):
                    rejected_fills.append({"reason": "missed_fill_record_malformed"})
                    continue
                item = dict(raw_item)
                f_boid = str(item.get("broker_order_id") or "").strip()
                if not f_boid or f_boid not in legs_by_boid:
                    rejected_fills.append({
                        "broker_order_id": f_boid or None,
                        "reason": "missed_fill_broker_order_id_not_found",
                    })
                    continue
                fills_by_boid.setdefault(f_boid, []).append(item)

            repo_query = getattr(self.repository, "_query", None)
            repo_execute = getattr(self.repository, "_execute", None)
            if not callable(repo_query) or not callable(repo_execute):
                raise RuntimeError("broker_repository_missing_sql_transports")

            matched_leg_ids: set[str] = set()

            def _reject(boid: str, detail: str) -> None:
                lg = legs_by_boid[boid]
                safe_detail = sanitize_sensitive_text(detail, env=self.env)
                rejected_fills.append({"broker_order_id": boid, "leg_id": str(lg["leg_id"]), "reason": safe_detail})
                self._mark_leg_uncertain(
                    lg,
                    reason=PAST_DAY_FILL_UNCERTAIN_HOLDINGS_CHANGED_REASON,
                    now_iso=now_iso,
                    details={"auto_backfill_rejected": safe_detail},
                )
                uncertain_legs.append({
                    "leg_id": str(lg["leg_id"]),
                    "broker_order_id": boid,
                    "symbol": lg.get("symbol"),
                    "side": lg.get("side"),
                    "trade_date": lg.get("trade_date"),
                    "reason": safe_detail,
                })
                self._emit_gateway_alert(
                    alerts,
                    event="missed_fill_auto_backfill_rejected",
                    reason="missed_fill_auto_backfill_rejected",
                    symbol=str(lg.get("symbol") or "") or None,
                    shares=max(0, int(lg.get("requested_shares") or 0) - int(lg.get("filled_shares") or 0)),
                    extra={"leg_id": str(lg["leg_id"]), "broker_order_id": boid, "detail": safe_detail},
                    alert_callback=alert_callback,
                )

            # Validate every order first. A symbol is written only when ALL its orders together explain the
            # broker holdings (board + odd legs are separate orders), so a rejection never leaves a partial write.
            plans_by_symbol: dict[str, dict[str, dict[str, Any]]] = {}
            for boid, records in fills_by_boid.items():
                plan, order_err = plan_order_backfill(
                    repo_query,
                    leg=legs_by_boid[boid],
                    records=records,
                    source=MISSED_FILL_AUTO_SOURCE,
                    account_scope=resolved_scope,
                    now=now_utc,
                )
                if order_err is not None:
                    _reject(boid, order_err)
                    continue
                sym = str(legs_by_boid[boid].get("symbol") or "").strip().upper()
                plans_by_symbol.setdefault(sym, {})[boid] = plan

            for sym, plans in plans_by_symbol.items():
                # Without holdings nothing proves the fill list is complete, and the write would close the leg.
                if holdings_map is None:
                    for boid in plans:
                        _reject(boid, "missed_fill_broker_holdings_unavailable")
                    continue
                delta = sum(
                    p["added_shares"] * (1 if str(legs_by_boid[b].get("side") or "").lower() == "buy" else -1)
                    for b, p in plans.items()
                )
                ledger_shares = int((all_ledgers.get(sym) or {}).get("ledger_shares") or 0)
                if ledger_shares + delta != holdings_map.get(sym, 0):
                    for boid in plans:
                        _reject(boid, "missed_fill_post_backfill_holdings_mismatch")
                    continue
                for boid, plan in plans.items():
                    lg = legs_by_boid[boid]
                    last_res: dict[str, Any] = {}
                    err: str | None = None
                    for tr in plan["tranches"]:
                        try:
                            last_res = record_missed_fill(
                                repo_query,
                                repo_execute,
                                broker_order_id=boid,
                                shares=tr["shares"],
                                price=tr["price"],
                                filled_at=tr["filled_at"],
                                actor="execution_gateway_preopen",
                                source=MISSED_FILL_AUTO_SOURCE,
                                fill_seq=tr["fill_seq"],
                                symbol=sym,
                                side=str(lg.get("side") or ""),
                                trade_date=str(lg.get("trade_date") or ""),
                                fee_twd=tr["fee_twd"],
                                tax_twd=tr["tax_twd"],
                                business_date=day,
                                account_scope=tr["account_scope"],
                                enforce_unclosed_snapshot=bool(tr["account_scope"]),
                                order_total_known=True,
                                now=now_utc,
                            )
                        except ValueError as exc:
                            last_res = {"ok": False, "reason": str(exc)}
                        if not last_res.get("ok"):
                            err = str(last_res.get("reason") or "missed_fill_auto_backfill_rejected")
                            break
                    if err is not None:
                        _reject(boid, err)
                        continue
                    if not last_res:
                        continue  # broker reports nothing beyond what we already have
                    matched_leg_ids.add(str(lg["leg_id"]))
                    backfilled_legs.append({
                        "leg_id": str(lg["leg_id"]),
                        "broker_order_id": boid,
                        "symbol": sym,
                        "side": str(lg.get("side") or "").strip().lower(),
                        "trade_date": str(lg.get("trade_date") or ""),
                        "filled_shares": last_res.get("leg_filled_shares"),
                        "average_fill_price": last_res.get("leg_average_fill_price"),
                        "status": last_res.get("leg_status"),
                        "replayed": bool(last_res.get("replayed")),
                        "source": MISSED_FILL_AUTO_SOURCE,
                    })

            # Any uncertain leg that was NOT matched by broker fill history stays UNKNOWN + halted + alerted!
            for leg_id, info in uncertain_by_leg_id.items():
                if leg_id in matched_leg_ids or any(u["leg_id"] == leg_id for u in uncertain_legs):
                    continue
                lg = info["leg"]
                assessment = info["assessment"]
                g_reason = str(assessment["gateway_reason"] or PAST_DAY_FILL_UNCERTAIN_HOLDINGS_CHANGED_REASON)
                self._mark_leg_uncertain(
                    lg,
                    reason=g_reason,
                    now_iso=now_iso,
                    details={
                        "ledger_shares": info["ledger_shares"],
                        "broker_shares": info["broker_shares"],
                        "fill_history_returned": len(fills_list),
                        "holdings_error": holdings_err,
                    },
                )
                uncertain_legs.append({
                    "leg_id": leg_id,
                    "broker_order_id": lg.get("broker_order_id"),
                    "symbol": lg.get("symbol"),
                    "side": lg.get("side"),
                    "trade_date": lg.get("trade_date"),
                    "requested_shares": int(lg.get("requested_shares") or 0),
                    "filled_shares": int(lg.get("filled_shares") or 0),
                    "ledger_shares": info["ledger_shares"],
                    "broker_shares": info["broker_shares"],
                    "reason": "broker_fill_history_empty_or_unmatched",
                })
                self._emit_gateway_alert(
                    alerts,
                    event="broker_fill_history_empty_or_unmatched",
                    reason="broker_fill_history_empty_or_unmatched",
                    symbol=str(lg.get("symbol") or "") or None,
                    shares=assessment.get("suspected_missed_shares") or assessment.get("unfilled_shares"),
                    extra={"leg_id": leg_id, "broker_order_id": lg.get("broker_order_id")},
                    alert_callback=alert_callback,
                )

            if uncertain_legs:
                self._auto_backfill_buy_halt_reason = str(uncertain_legs[0]["reason"])
            elif self._auto_backfill_startup_error is None:
                self._auto_backfill_buy_halt_reason = None

            return {
                "status": "uncertain" if uncertain_legs else "ok",
                "trade_date": day,
                "checked_legs": len(prior_legs),
                "backfilled_legs": backfilled_legs,
                "uncertain_legs": uncertain_legs,
                "rejected_fills": rejected_fills,
                "alerts": alerts,
                "buys_halted": bool(uncertain_legs),
            }

    def _run_auto_backfill_safely(
        self,
        *,
        trade_date: str,
        query_broker_fills: Callable[..., Any],
        broker_holdings: Mapping[str, Any] | list[Mapping[str, Any]] | None,
        account_scope: str | None,
        alert_callback: Callable[[Mapping[str, Any]], Any] | None,
        _readiness: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        try:
            return self.reconcile_prior_day_fills_before_open(
                trade_date=trade_date,
                query_broker_fills=query_broker_fills,
                broker_holdings=broker_holdings,
                account_scope=account_scope,
                alert_callback=alert_callback,
                _readiness=_readiness,
            )
        except Exception as exc:
            # Any failure here halts buys and alerts; it must not reach the loop, which would
            # mark the whole gateway unhealthy and stop sells too.
            reason = f"missed_fill_auto_backfill_error:{type(exc).__name__}"
            logger.error("[ExecutionGateway] %s", reason)
            self._auto_backfill_buy_halt_reason = reason
            backfill_alerts: list[dict[str, Any]] = []
            self._emit_gateway_alert(
                backfill_alerts,
                event="missed_fill_auto_backfill_error",
                reason=reason,
                alert_callback=alert_callback,
            )
            return {
                "status": "query_failed",
                "reason": reason,
                "trade_date": trade_date,
                "checked_legs": 0,
                "backfilled_legs": [],
                "uncertain_legs": [],
                "rejected_fills": [],
                "alerts": backfill_alerts,
                "buys_halted": True,
            }

    def reconcile_unclosed_legs_after_close(
        self,
        *,
        trade_date: str | None = None,
        include_today: bool = True,
        broker_holdings: Mapping[str, Any] | list[Mapping[str, Any]] | None = None,
        query_broker_fills: Callable[..., Any] | None = None,
        account_scope: str | None = None,
        alert_callback: Callable[[Mapping[str, Any]], Any] | None = None,
        _readiness: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """CR r3 F2 + CR r4 F3 + Card #985 + Card #987: finalize unclosed ROD legs for today AND all prior trading days
        (or strictly prior trading days when include_today=False for pre-market / startup reconcile).
        """
        day = str(trade_date or self._clock().astimezone(_TW).date().isoformat())
        with self._lock:
            reconcile_summary = (
                self.reconcile_once()
                if self._account is not None
                else {"status": "not_started", "trade_count": 0, "seen_broker_order_ids": [], "seen_client_tags": []}
            )
            auto_backfill_summary: dict[str, Any] | None = None
            if query_broker_fills is not None:
                auto_backfill_summary = self.reconcile_prior_day_fills_before_open(
                    trade_date=day,
                    query_broker_fills=query_broker_fills,
                    broker_holdings=broker_holdings,
                    account_scope=account_scope,
                    alert_callback=alert_callback,
                )
            elif self._live_config_loader is not None:
                readiness = (
                    _readiness
                    if _readiness is not None
                    else self.verify_auto_backfill_readiness(raise_on_error=False, alert_callback=alert_callback)
                )
                if readiness.get("enabled") is None:
                    auto_backfill_summary = {
                        "status": "config_unreadable",
                        "reason": str(readiness.get("reason") or "auto_backfill_live_config_unreadable"),
                        "trade_date": day,
                        "checked_legs": 0,
                        "backfilled_legs": [],
                        "uncertain_legs": [],
                        "rejected_fills": [],
                        "alerts": list(readiness.get("alerts") or []),
                        "buys_halted": True,
                    }
                elif readiness.get("enabled") is True and not readiness.get("ok"):
                    auto_backfill_summary = {
                        "status": "startup_check_failed",
                        "reason": str(readiness.get("reason") or "auto_backfill_startup_hook_missing"),
                        "missing_hooks": list(readiness.get("missing_hooks") or []),
                        "trade_date": day,
                        "checked_legs": 0,
                        "backfilled_legs": [],
                        "uncertain_legs": [],
                        "rejected_fills": [],
                        "alerts": list(readiness.get("alerts") or []),
                        "buys_halted": True,
                    }
                elif readiness.get("enabled") is True and readiness.get("ok") and self._fill_history_query is not None:
                    auto_backfill_summary = self._run_auto_backfill_safely(
                        trade_date=day,
                        query_broker_fills=self._fill_history_query,
                        broker_holdings=broker_holdings,
                        account_scope=account_scope,
                        alert_callback=alert_callback,
                        _readiness=readiness,
                    )
            elif self._fill_history_query is not None:
                auto_backfill_summary = self.reconcile_prior_day_fills_before_open(
                    trade_date=day,
                    query_broker_fills=self._fill_history_query,
                    broker_holdings=broker_holdings,
                    account_scope=account_scope,
                    alert_callback=alert_callback,
                )
            broker_list_succeeded = reconcile_summary.get("status") == "ok"
            seen_order_ids = set(reconcile_summary.get("seen_broker_order_ids") or [])
            seen_client_tags = set(reconcile_summary.get("seen_client_tags") or [])
            unclosed_reader = getattr(self.repository, "unclosed_legs_for_date", None)
            if not callable(unclosed_reader):
                return {
                    "status": "ok",
                    "trade_date": day,
                    "reconcile": reconcile_summary,
                    "auto_backfill": auto_backfill_summary,
                    "finalized_legs": [],
                    "unresolved_legs": [],
                    "uncertain_legs": [],
                    "alerts": list((auto_backfill_summary or {}).get("alerts") or []),
                }
            try:
                unclosed = list(unclosed_reader(day, include_today=include_today, include_reserved=True) or [])
            except TypeError:
                unclosed = list(unclosed_reader(day) or [])

            now_utc = self._now().astimezone(timezone.utc)
            now_iso = now_utc.isoformat()

            # Read broker holdings & system ledgers ONCE if any prior-day non-RESERVED leg exists.
            has_prior_non_reserved = any(
                str(lg.get("trade_date") or day) < day
                and str(lg.get("status") or "").upper() in {"SUBMITTING", "UNKNOWN", "ACKNOWLEDGED", "PARTIALLY_FILLED"}
                for lg in unclosed
            )
            holdings_map: dict[str, int] | None = None
            holdings_err: str | None = None
            all_ledgers: dict[str, dict[str, Any]] = {}
            symbol_unfilled_by_side: dict[tuple[str, str], int] = {}
            has_unseen_same_day = any(
                str(lg.get("trade_date") or day) == day
                and str(lg.get("status") or "").upper() in {"ACKNOWLEDGED", "PARTIALLY_FILLED"}
                and str(lg.get("broker_order_id") or "").strip() not in seen_order_ids
                for lg in unclosed
            )
            if has_prior_non_reserved or has_unseen_same_day:
                holdings_map, holdings_err = self._read_broker_holdings_map(broker_holdings)
                all_ledgers_fn = getattr(self.repository, "all_system_position_ledgers", None)
                if callable(all_ledgers_fn):
                    all_ledgers = dict(all_ledgers_fn(today=day, now=now_utc))
                for lg in unclosed:
                    if str(lg.get("trade_date") or day) <= day and str(lg.get("status") or "").upper() in {
                        "SUBMITTING", "UNKNOWN", "ACKNOWLEDGED", "PARTIALLY_FILLED"
                    }:
                        s_sym = str(lg.get("symbol") or "").strip().upper()
                        s_side = str(lg.get("side") or "").strip().lower()
                        s_rem = max(0, int(lg.get("requested_shares") or 0) - int(lg.get("filled_shares") or 0))
                        if s_sym and s_side in {"buy", "sell"} and s_rem > 0:
                            symbol_unfilled_by_side[(s_sym, s_side)] = symbol_unfilled_by_side.get((s_sym, s_side), 0) + s_rem

            finalized: list[dict[str, Any]] = []
            unresolved: list[dict[str, Any]] = []
            uncertain: list[dict[str, Any]] = []
            alerts: list[dict[str, Any]] = list((auto_backfill_summary or {}).get("alerts") or [])
            already_alerted_leg_ids = {
                str(u.get("leg_id") or "") for u in ((auto_backfill_summary or {}).get("uncertain_legs") or [])
            }

            for leg in unclosed:
                status = str(leg.get("status") or "").upper()
                leg_id = str(leg.get("leg_id") or "")
                leg_date = str(leg.get("trade_date") or day)
                is_past_trading_day = bool(leg_date and leg_date < day)
                broker_order_id = str(leg.get("broker_order_id") or "").strip()
                client_tag = str(leg.get("client_tag") or "").strip()
                requested = int(leg.get("requested_shares") or 0)
                filled = int(leg.get("filled_shares") or 0)
                leg_symbol = str(leg.get("symbol") or "").strip().upper()
                leg_side = str(leg.get("side") or "").strip().lower()

                if status == "RESERVED":
                    if broker_order_id or filled > 0:
                        continue
                    # Only finalize unsubmitted RESERVED legs that are past their trading day
                    # or (at EOD) already expired / after close on trade_date.
                    if not is_past_trading_day and not include_today:
                        continue
                    reason_text = (
                        "past_trading_day_unsubmitted_reserved_lapsed"
                        if is_past_trading_day
                        else "eod_unsubmitted_reserved_lapsed"
                    )
                    payload = {
                        "leg_id": leg_id,
                        "broker_order_id": "",
                        "client_tag": client_tag,
                        "status": "Cancelled",
                        "filled_shares": 0,
                        "average_fill_price": leg.get("average_fill_price"),
                        "event_time": now_iso,
                        "exchange_sequence": f"eod-close:{day}:{leg_id}",
                        "resolution_reason": reason_text,
                    }
                    result = self.repository.record_broker_event(
                        "STATUS_RECONCILIATION", payload, source="eod_close_reconcile"
                    )
                    updated_leg = result.get("leg") if isinstance(result, Mapping) else None
                    finalized.append({
                        "leg_id": leg_id,
                        "symbol": leg.get("symbol"),
                        "side": leg.get("side"),
                        "trade_date": leg_date,
                        "filled_shares": int((updated_leg or {}).get("filled_shares", 0) or 0),
                        "average_fill_price": (updated_leg or {}).get("average_fill_price", leg.get("average_fill_price")),
                        "status": str((updated_leg or {}).get("status") or "CANCELLED"),
                        "resolution_reason": reason_text,
                    })
                    continue

                # Card #985 Req 1: Before closing ANY prior-day non-terminal leg with unfilled shares,
                # check broker holdings vs system ledger via shared assess_prior_day_leg_fill_uncertainty.
                # Same day it applies too when the broker list did not contain the order (nobody confirmed "0 filled").
                unseen_same_day = (
                    not is_past_trading_day
                    and status in {"ACKNOWLEDGED", "PARTIALLY_FILLED"}
                    and broker_order_id not in seen_order_ids
                    and holdings_map is not None
                )
                if unseen_same_day or (
                    is_past_trading_day and status in {"SUBMITTING", "UNKNOWN", "ACKNOWLEDGED", "PARTIALLY_FILLED"}
                ):
                    if not (requested > 0 and filled >= requested):
                        ledger_shares = int((all_ledgers.get(leg_symbol) or {}).get("ledger_shares") or 0)
                        broker_shares = holdings_map.get(leg_symbol, 0) if holdings_map is not None else None
                        assessment = assess_prior_day_leg_fill_uncertainty(
                            side=leg_side,
                            requested_shares=requested,
                            recorded_filled_shares=filled,
                            ledger_shares=ledger_shares,
                            broker_shares=broker_shares,
                            symbol_unfilled_shares=symbol_unfilled_by_side.get((leg_symbol, leg_side)),
                        )
                        # The broker fill query failed / unreadable / disabled-on-error in this pass:
                        # nobody confirmed "0 filled", so do not close it.
                        query_failed = (
                            (auto_backfill_summary or {}).get("status")
                            in {"query_failed", "unreadable", "config_unreadable", "startup_check_failed"}
                            and bool(broker_order_id)
                        )
                        if assessment["uncertain"] or query_failed:
                            g_reason = str(assessment["gateway_reason"] or PAST_DAY_FILL_UNCERTAIN_HOLDINGS_CHANGED_REASON)
                            # Preserve query-failed reason if auto-backfill just marked it failed.
                            if str(leg.get("last_error") or "") == PAST_DAY_FILL_UNCERTAIN_QUERY_FAILED_REASON:
                                g_reason = PAST_DAY_FILL_UNCERTAIN_QUERY_FAILED_REASON
                            self._mark_leg_uncertain(
                                leg,
                                reason=g_reason,
                                now_iso=now_iso,
                                details={
                                    "ledger_shares": ledger_shares,
                                    "broker_shares": broker_shares,
                                    "holdings_error": holdings_err,
                                    "assessment": assessment,
                                },
                            )
                            uncertain_entry = {
                                "leg_id": leg_id,
                                "broker_order_id": broker_order_id or None,
                                "symbol": leg_symbol,
                                "side": leg_side,
                                "trade_date": leg_date,
                                "status": "UNKNOWN",
                                "requested_shares": requested,
                                "filled_shares": filled,
                                "ledger_shares": ledger_shares,
                                "broker_shares": broker_shares,
                                "holdings_diff": assessment.get("holdings_diff"),
                                "suspected_missed_shares": assessment.get("suspected_missed_shares"),
                                "reason": g_reason,
                                "intake_reason": assessment.get("reason"),
                                "zh_label": reason_zh_label(g_reason),
                            }
                            unresolved.append(uncertain_entry)
                            uncertain.append(uncertain_entry)
                            if leg_id not in already_alerted_leg_ids:
                                self._emit_gateway_alert(
                                    alerts,
                                    event="prior_day_fill_uncertain",
                                    reason=g_reason,
                                    symbol=leg_symbol or None,
                                    shares=assessment.get("suspected_missed_shares") or assessment.get("unfilled_shares"),
                                    extra={
                                        "leg_id": leg_id,
                                        "broker_order_id": broker_order_id or None,
                                        "ledger_shares": ledger_shares,
                                        "broker_shares": broker_shares,
                                    },
                                    alert_callback=alert_callback,
                                )
                            continue

                if status in {"SUBMITTING", "UNKNOWN"}:
                    absent_from_broker = (
                        broker_list_succeeded
                        and (not broker_order_id or broker_order_id not in seen_order_ids)
                        and (not client_tag or client_tag not in seen_client_tags)
                    )
                    if is_past_trading_day and absent_from_broker:
                        terminal_broker_status = "Filled" if (requested > 0 and filled >= requested) else "Cancelled"
                        reason_text = "past_trading_day_absent_at_broker_order_list"
                        payload = {
                            "leg_id": leg_id,
                            "broker_order_id": broker_order_id,
                            "client_tag": client_tag,
                            "status": terminal_broker_status,
                            "filled_shares": filled,
                            "average_fill_price": leg.get("average_fill_price"),
                            "event_time": now_iso,
                            "exchange_sequence": f"eod-close:{day}:{leg_id}",
                            "resolution_reason": reason_text,
                        }
                        result = self.repository.record_broker_event(
                            "STATUS_RECONCILIATION", payload, source="eod_close_reconcile"
                        )
                        updated_leg = result.get("leg") if isinstance(result, Mapping) else None
                        finalized.append({
                            "leg_id": leg_id,
                            "symbol": leg.get("symbol"),
                            "side": leg.get("side"),
                            "trade_date": leg_date,
                            "filled_shares": int((updated_leg or {}).get("filled_shares", filled) or 0),
                            "average_fill_price": (updated_leg or {}).get("average_fill_price", leg.get("average_fill_price")),
                            "status": str((updated_leg or {}).get("status") or terminal_broker_status.upper()),
                            "resolution_reason": reason_text,
                        })
                        continue
                    unresolved.append({
                        "leg_id": leg_id,
                        "symbol": leg.get("symbol"),
                        "side": leg.get("side"),
                        "trade_date": leg_date,
                        "status": status,
                        "requested_shares": requested,
                    })
                    continue

                if status not in {"ACKNOWLEDGED", "PARTIALLY_FILLED"}:
                    continue
                terminal_broker_status = "Filled" if (requested > 0 and filled >= requested) else "Cancelled"
                reason_text = (
                    "past_trading_day_rod_lapsed"
                    if is_past_trading_day
                    else "eod_close_rod_lapsed"
                )
                payload = {
                    "leg_id": leg_id,
                    "broker_order_id": broker_order_id,
                    "client_tag": client_tag,
                    "status": terminal_broker_status,
                    "filled_shares": filled,
                    "average_fill_price": leg.get("average_fill_price"),
                    "event_time": now_iso,
                    "exchange_sequence": f"eod-close:{day}:{leg_id}",
                    "resolution_reason": reason_text,
                }
                result = self.repository.record_broker_event(
                    "STATUS_RECONCILIATION", payload, source="eod_close_reconcile"
                )
                updated_leg = result.get("leg") if isinstance(result, Mapping) else None
                finalized.append({
                    "leg_id": leg_id,
                    "symbol": leg.get("symbol"),
                    "side": leg.get("side"),
                    "trade_date": leg_date,
                    "filled_shares": int((updated_leg or {}).get("filled_shares", filled) or 0),
                    "average_fill_price": (updated_leg or {}).get("average_fill_price", leg.get("average_fill_price")),
                    "status": str((updated_leg or {}).get("status") or terminal_broker_status.upper()),
                    "resolution_reason": reason_text,
                })
            if uncertain and self._auto_backfill_startup_error is None:
                self._auto_backfill_buy_halt_reason = str(uncertain[0].get("reason") or "prior_day_fill_uncertain")
            return {
                "status": "ok",
                "trade_date": day,
                "reconcile": reconcile_summary,
                "auto_backfill": auto_backfill_summary,
                "finalized_legs": finalized,
                "unresolved_legs": unresolved,
                "uncertain_legs": uncertain,
                "alerts": alerts,
                "buys_halted": bool(uncertain) or bool(self._auto_backfill_buy_halt_reason),
            }

    def close(self) -> None:
        self._stop.set()
        with self._lock:
            if self._account is not None:
                try:
                    self._account.disconnect_realtime()
                except Exception:
                    logger.exception("[ExecutionGateway] disconnect realtime failed")
                try:
                    self._account.api.logout()
                except Exception:
                    logger.exception("[ExecutionGateway] logout failed")
            self._account = None
            self._started = False
            self._connected = False
        self._alert_dispatcher.close(timeout=ALERT_CLOSE_FLUSH_TIMEOUT_SECONDS)
