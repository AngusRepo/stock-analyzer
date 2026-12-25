"""Last-moment authoritative Market Data Hub revalidation before broker submit."""

from __future__ import annotations

import math
import os
from datetime import datetime, timezone
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

try:
    import httpx
except ModuleNotFoundError:  # pragma: no cover
    httpx = None

from services.broker_execution_contract import (
    EXECUTION_QUOTE_MAX_AGE_BOUNDS_MS,
    ODD_LOT_CONNECTION_ALIVE_MAX_AGE_MS_DEFAULT,
    ODD_LOT_SHORT_SOURCE_AGE_MS,
    ODD_LOT_STALE_BOARD_PRICE_MAX_TICKS_DEFAULT,
    STREAM_HEARTBEAT_MAX_AGE_MS,
    limit_price,
    order_legs,
    parse_time,
    resolve_execution_quote_max_age_ms,
)


PostFn = Callable[..., Any]
TW_TZ = ZoneInfo("Asia/Taipei")
_TW_TICK_BANDS = (
    (0.0, 10.0, 0.01),
    (10.0, 50.0, 0.05),
    (50.0, 100.0, 0.1),
    (100.0, 500.0, 0.5),
    (500.0, 1000.0, 1.0),
    (1000.0, float("inf"), 5.0),
)


def _tw_price_tick_distance(price_a: float, price_b: float) -> float:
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
    if bid1 <= board_price <= ask1:
        return 0.0
    if board_price < bid1:
        return _tw_price_tick_distance(board_price, bid1)
    return _tw_price_tick_distance(ask1, board_price)


def _finite_number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _strict_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _resolve_symbol_event_source_max_age_ms(
    current_lot: str,
    quote_limits: Mapping[str, int | None],
    observation: Mapping[str, Any],
    book_max_age_ms: int,
) -> int | None:
    key = "l5_odd_lot" if current_lot == "odd_lot" else "l5_board"
    signed_limit = quote_limits.get(key)
    if signed_limit is not None:
        return signed_limit
    # Pre-PR-B transition packets omit top-level execution_quote_max_age_ms; accept
    # shioaji-proxy's bounded static_source_max_age_ms rather than inventing a gateway default.
    proxy_limit = _strict_int(observation.get("static_source_max_age_ms"))
    if proxy_limit is None:
        return None
    low, high = EXECUTION_QUOTE_MAX_AGE_BOUNDS_MS[key]
    if not (low <= proxy_limit <= high) or proxy_limit < book_max_age_ms:
        return None
    return proxy_limit


def _resolve_odd_lot_connection_alive_max_age_ms(
    quote_limits: Mapping[str, int | None],
    observation: Mapping[str, Any],
) -> int:
    signed = quote_limits.get("odd_lot_connection_alive")
    if signed is not None:
        return signed
    proxy_limit = _strict_int(observation.get("odd_lot_connection_alive_max_age_ms"))
    low, high = EXECUTION_QUOTE_MAX_AGE_BOUNDS_MS["odd_lot_connection_alive"]
    if proxy_limit is not None and low <= proxy_limit <= high:
        return proxy_limit
    return ODD_LOT_CONNECTION_ALIVE_MAX_AGE_MS_DEFAULT


def _resolve_odd_lot_stale_board_price_max_ticks(
    quote_limits: Mapping[str, int | None],
    observation: Mapping[str, Any],
) -> int:
    signed = quote_limits.get("odd_lot_stale_board_price_max_ticks")
    if signed is not None:
        return signed
    proxy_limit = _strict_int(observation.get("odd_lot_stale_board_price_max_ticks"))
    low, high = EXECUTION_QUOTE_MAX_AGE_BOUNDS_MS["odd_lot_stale_board_price_max_ticks"]
    if proxy_limit is not None and low <= proxy_limit <= high:
        return proxy_limit
    return ODD_LOT_STALE_BOARD_PRICE_MAX_TICKS_DEFAULT


def revalidate_authoritative_snapshots(
    packet: Mapping[str, Any],
    *,
    env: Mapping[str, str] | None = None,
    post_fn: PostFn | None = None,
    max_snapshot_age_ms: int | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Revalidate authoritative Market Data Hub books.

    Accepts signed `execution_quote_max_age_ms` / per-snapshot `max_age_ms` (board#236)
    and/or an explicit `max_snapshot_age_ms` ceiling from validated `trading:live_config`
    freshness (board#211). When both are present, the stricter book ceiling applies.
    """
    values = env if env is not None else os.environ
    if max_snapshot_age_ms is not None and (
        isinstance(max_snapshot_age_ms, bool) or not isinstance(max_snapshot_age_ms, int) or max_snapshot_age_ms <= 0
    ):
        return {"errors": ["authoritative_hub_snapshot_age_limit_unavailable"], "observations": {}}
    base_url = str(values.get("SHIOAJI_PROXY_URL") or "").strip().rstrip("/")
    token = str(values.get("PROXY_SERVICE_TOKEN") or "").strip()
    if not base_url or not token:
        return {"errors": ["authoritative_hub_config_unavailable"], "observations": {}}
    if post_fn is None:
        if httpx is None:
            return {"errors": ["authoritative_hub_http_client_unavailable"], "observations": {}}
        post_fn = httpx.post

    quote_limits, limit_errors = resolve_execution_quote_max_age_ms(packet, env=values)
    if quote_limits is not None and quote_limits.get("book") is not None:
        book_limit = int(quote_limits["book"])
        max_age_ms = min(book_limit, max_snapshot_age_ms) if max_snapshot_age_ms is not None else book_limit
    elif max_snapshot_age_ms is not None and limit_errors == ["execution_quote_max_age_unavailable"]:
        max_age_ms = max_snapshot_age_ms
        quote_limits = {"book": max_age_ms, "l5_board": None, "l5_odd_lot": None}
    else:
        return {"errors": sorted(set(limit_errors or ["execution_quote_max_age_unavailable"])), "observations": {}}

    intent = packet.get("intent") if isinstance(packet.get("intent"), Mapping) else {}
    symbol = str(intent.get("symbol") or "").strip()
    side = str(intent.get("side") or "").lower()
    price = limit_price(intent)
    timeout = max(0.1, float(values.get("LIVE_EXECUTION_HUB_TIMEOUT_SECONDS") or 0.75))
    lot_types = []
    for leg in order_legs(intent):
        current = str(leg.get("lotType") or leg.get("lot_type") or "")
        if current and current not in lot_types:
            lot_types.append(current)

    errors: list[str] = []
    observations: dict[str, Any] = {}
    packet_snapshots = packet.get("execution_snapshots") if isinstance(packet.get("execution_snapshots"), Mapping) else {}
    for current_lot in lot_types:
        try:
            body_json: dict[str, Any] = {"symbols": [symbol], "lot_type": current_lot}
            if current_lot == "odd_lot":
                if quote_limits.get("l5_odd_lot") is not None:
                    body_json["odd_lot_book_max_age_ms"] = int(quote_limits["l5_odd_lot"])  # type: ignore[arg-type]
                if quote_limits.get("odd_lot_connection_alive") is not None:
                    body_json["odd_lot_connection_alive_max_age_ms"] = int(quote_limits["odd_lot_connection_alive"])  # type: ignore[arg-type]
                if quote_limits.get("odd_lot_stale_board_price_max_ticks") is not None:
                    body_json["odd_lot_stale_board_price_max_ticks"] = int(quote_limits["odd_lot_stale_board_price_max_ticks"])  # type: ignore[arg-type]
            response = post_fn(
                f"{base_url}/orderbooks",
                headers={"Authorization": f"Bearer {token}"},
                json=body_json,
                timeout=timeout,
            )
            status_code = int(getattr(response, "status_code", 0) or 0)
            if status_code != 200:
                errors.append(f"authoritative_hub_http_{status_code}:{current_lot}")
                continue
            payload = response.json()
        except Exception as exc:
            errors.append(f"authoritative_hub_request_failed:{current_lot}:{exc.__class__.__name__}")
            continue
        eval_now = now.astimezone(timezone.utc) if now is not None else datetime.now(timezone.utc)
        eval_tw_date = eval_now.astimezone(TW_TZ).date()
        data = payload.get("data") if isinstance(payload, Mapping) else {}
        observation = data.get(symbol) if isinstance(data, Mapping) else None
        if not isinstance(observation, Mapping):
            errors.append(f"authoritative_hub_book_missing:{current_lot}")
            continue
        age_ms = _finite_number(observation.get("quote_age_ms"))
        raw_heartbeat = observation.get("stream_heartbeat_age_ms")
        heartbeat_age_ms = _finite_number(raw_heartbeat)
        bid_prices = observation.get("bid_prices") or []
        ask_prices = observation.get("ask_prices") or []
        bid = float(bid_prices[0]) if bid_prices else 0.0
        ask = float(ask_prices[0]) if ask_prices else 0.0
        normalized = {
            "lot_type": current_lot,
            "bid": bid,
            "ask": ask,
            "age_ms": age_ms,
            "source_time": observation.get("source_time"),
            "received_at": observation.get("received_at"),
            "confirmed_at": observation.get("confirmed_at"),
            "confirmation_mode": observation.get("confirmation_mode"),
            "stream_heartbeat_age_ms": raw_heartbeat,
            "session_epoch": observation.get("session_epoch"),
            "bid_prices": bid_prices[:5],
            "ask_prices": ask_prices[:5],
            "bid_volumes": (observation.get("bid_volumes") or [])[:5],
            "ask_volumes": (observation.get("ask_volumes") or [])[:5],
        }
        observations[current_lot] = normalized
        if observation.get("lot_type") != current_lot:
            errors.append(f"authoritative_hub_lot_type_mismatch:{current_lot}")
        if age_ms is None or age_ms < 0 or age_ms > max_age_ms:
            errors.append(f"authoritative_hub_book_stale:{current_lot}")

        confirmation_mode = observation.get("confirmation_mode")
        static_book = confirmation_mode == "quote_session_static_book"
        symbol_event = confirmation_mode == "symbol_event"
        confirmed_book = static_book or symbol_event
        is_odd_lot = current_lot == "odd_lot"

        if is_odd_lot and confirmed_book and observation.get("odd_lot_connection_alive") is False:
            errors.append(f"authoritative_hub_odd_lot_connection_dead:{current_lot}")

        parsed_time = parse_time(observation.get("source_time"))
        source_age_ms: float | None = None
        if parsed_time is None:
            errors.append(f"authoritative_hub_source_time_invalid:{current_lot}")
        else:
            source_age_ms = (eval_now - parsed_time).total_seconds() * 1000
            if is_odd_lot and confirmed_book:
                # board#816 Rules ③ & ④ + F2 parity: single-symbol odd-lot book age is bounded
                # by signed l5_odd_lot (or bounded pre-PR-B proxy cap) in BOTH static and symbol_event modes.
                source_max_age_ms = _resolve_symbol_event_source_max_age_ms(
                    current_lot, quote_limits, observation, max_age_ms
                )
                if source_max_age_ms is None:
                    errors.append(f"authoritative_hub_source_max_age_unavailable:{current_lot}")
                elif (
                    source_age_ms < 0
                    or source_age_ms > source_max_age_ms
                    or parsed_time.astimezone(TW_TZ).date() != eval_tw_date
                ):
                    errors.append(f"authoritative_hub_source_time_stale:{current_lot}")
                # board#816 SPEC Supplements #2 & #4 defense-in-depth parity with proxy & Worker:
                # reject stale (>10s) odd-lot book if an eligible board-lot trade (within 10s OR
                # same-TW-day and strictly newer than the odd-lot book) deviates > X ticks outside [bid1, ask1].
                board_trade_price = _finite_number(observation.get("board_trade_price"))
                raw_board_trade_time = observation.get("board_trade_source_time")
                board_trade_eligible = True
                if raw_board_trade_time is not None:
                    board_trade_time = parse_time(raw_board_trade_time)
                    if board_trade_time is None:
                        board_trade_eligible = False
                    else:
                        board_trade_age_ms = (eval_now - board_trade_time).total_seconds() * 1000
                        board_trade_eligible = (
                            board_trade_time.astimezone(TW_TZ).date() == parsed_time.astimezone(TW_TZ).date()
                            and board_trade_age_ms >= -5_000
                            and (
                                board_trade_age_ms <= ODD_LOT_SHORT_SOURCE_AGE_MS
                                or board_trade_time > parsed_time
                            )
                        )
                if (
                    source_age_ms > ODD_LOT_SHORT_SOURCE_AGE_MS
                    and board_trade_eligible
                    and board_trade_price is not None
                    and board_trade_price > 0
                    and bid > 0
                    and ask > 0
                ):
                    max_ticks = _resolve_odd_lot_stale_board_price_max_ticks(quote_limits, observation)
                    if _odd_lot_book_board_deviation_ticks(board_trade_price, bid, ask) > max_ticks + 1e-9:
                        errors.append(f"authoritative_hub_stale_odd_lot_board_price_deviation:{current_lot}")
            elif static_book:
                # Board-lot static book rules remain 100% unchanged (#710).
                if source_age_ms < 0 or parsed_time.astimezone(TW_TZ).date() != eval_tw_date:
                    errors.append(f"authoritative_hub_source_time_stale:{current_lot}")
            elif symbol_event:
                source_max_age_ms = _resolve_symbol_event_source_max_age_ms(
                    current_lot, quote_limits, observation, max_age_ms
                )
                if source_max_age_ms is None:
                    errors.append(f"authoritative_hub_source_max_age_unavailable:{current_lot}")
                elif (
                    source_age_ms < 0
                    or source_age_ms > source_max_age_ms
                    or parsed_time.astimezone(TW_TZ).date() != eval_tw_date
                ):
                    errors.append(f"authoritative_hub_source_time_stale:{current_lot}")
            else:
                if source_age_ms < 0 or source_age_ms > max_age_ms:
                    errors.append(f"authoritative_hub_source_time_stale:{current_lot}")

        if is_odd_lot and confirmed_book:
            require_hb = static_book or (source_age_ms is not None and source_age_ms > ODD_LOT_SHORT_SOURCE_AGE_MS)
            if require_hb:
                hb_max_age_ms = _resolve_odd_lot_connection_alive_max_age_ms(quote_limits, observation)
                if raw_heartbeat is None:
                    errors.append(f"authoritative_hub_stream_heartbeat_missing:{current_lot}")
                elif heartbeat_age_ms is None or heartbeat_age_ms < 0:
                    errors.append(f"authoritative_hub_stream_heartbeat_invalid:{current_lot}")
                elif heartbeat_age_ms > hb_max_age_ms:
                    errors.append(f"authoritative_hub_stream_heartbeat_stale:{current_lot}")
        elif static_book:
            if raw_heartbeat is None:
                errors.append(f"authoritative_hub_stream_heartbeat_missing:{current_lot}")
            elif heartbeat_age_ms is None or heartbeat_age_ms < 0:
                errors.append(f"authoritative_hub_stream_heartbeat_invalid:{current_lot}")
            elif heartbeat_age_ms > STREAM_HEARTBEAT_MAX_AGE_MS:
                errors.append(f"authoritative_hub_stream_heartbeat_stale:{current_lot}")

        if confirmed_book:
            confirmed_time = parse_time(observation.get("confirmed_at"))
            if confirmed_time is None:
                errors.append(f"authoritative_hub_confirmation_invalid:{current_lot}")
            else:
                confirmed_age_ms = (eval_now - confirmed_time).total_seconds() * 1000
                if (
                    confirmed_age_ms < 0
                    or confirmed_age_ms > max_age_ms
                    or parsed_time is None
                    or confirmed_time < parsed_time
                    or confirmed_time.astimezone(TW_TZ).date() != eval_tw_date
                    or parsed_time.astimezone(TW_TZ).date() != confirmed_time.astimezone(TW_TZ).date()
                ):
                    errors.append(f"authoritative_hub_confirmation_stale:{current_lot}")
        elif observation.get("received_at") is not None:
            received_time = parse_time(observation.get("received_at"))
            if received_time is None:
                errors.append(f"authoritative_hub_received_time_invalid:{current_lot}")
            else:
                received_age_ms = (eval_now - received_time).total_seconds() * 1000
                if received_age_ms < 0 or received_age_ms > max_age_ms:
                    errors.append(f"authoritative_hub_book_stale:{current_lot}")

        current_epoch = _strict_int(observation.get("session_epoch"))
        if current_epoch is None or current_epoch <= 0:
            current_epoch = None
            errors.append(f"authoritative_hub_session_epoch_invalid:{current_lot}")
        packet_snapshot = packet_snapshots.get(current_lot) if isinstance(packet_snapshots, Mapping) else None
        packet_epoch = _strict_int(packet_snapshot.get("session_epoch")) if isinstance(packet_snapshot, Mapping) else None
        if packet_epoch is not None and current_epoch is not None and packet_epoch != current_epoch:
            errors.append(f"authoritative_hub_session_epoch_changed:{current_lot}")
        if bid <= 0 or ask <= 0 or bid > ask:
            errors.append(f"authoritative_hub_book_invalid:{current_lot}")
        elif side == "buy" and ask > price:
            errors.append(f"authoritative_hub_ask_above_limit:{current_lot}")
        elif side == "sell" and bid < price:
            errors.append(f"authoritative_hub_bid_below_limit:{current_lot}")
    return {"errors": sorted(set(errors)), "observations": observations}
