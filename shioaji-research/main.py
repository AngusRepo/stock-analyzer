from __future__ import annotations

import hmac
import math
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeoutError
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException
from pydantic import BaseModel, Field


API_KEY = os.environ.get("SHIOAJI_API_KEY", "")
SECRET_KEY = os.environ.get("SHIOAJI_SECRET_KEY", "")
SERVICE_TOKEN = os.environ.get("PROXY_SERVICE_TOKEN", "")
ENVIRONMENT = os.environ.get("ENVIRONMENT", "development").strip().lower()
IS_CLOUD_RUNTIME = bool(
    os.environ.get("K_SERVICE")
    or os.environ.get("K_REVISION")
    or os.environ.get("CLOUD_RUN_JOB")
)
TW_TZ = timezone(timedelta(hours=8))

api = None
connected = False
_query_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="shioaji-research")
_query_capacity = threading.BoundedSemaphore(1)
_usage_lock = threading.Lock()
_usage_cache: dict | None = None
_usage_cache_at = 0.0
_session_lock = threading.Lock()
_last_reconnect_at = -math.inf
# Re-logins that did not bring back a working session, in a row. Each one doubles the
# cooldown, so a key that logs in but answers every query with an auth error cannot
# re-login every 30 s per instance (research and the proxy share the key).
_reconnect_failures = 0
_relogin_unverified = False
_logout_failures = 0
_last_logout_failure: str | None = None
_SESSION_ERROR_MARKERS = (
    "sessionnotestablished", "session down", "not established", "not authenticated", "shioaji_research_disconnected",
)
# SDK 1.8 reports a logged-out or expired session as AuthError / TokenError.
_SESSION_ERROR_TYPES = ("ShioajiConnectionError", "AuthError", "TokenError")


def reconnect_cooldown_seconds() -> float:
    try:
        value = float(os.environ.get("SHIOAJI_RESEARCH_RECONNECT_COOLDOWN_SECONDS", "30"))
    except ValueError:
        return 30.0
    return max(5.0, min(value, 600.0))


def _effective_reconnect_cooldown() -> float:
    base = reconnect_cooldown_seconds()
    return min(base * 2 ** min(_reconnect_failures, 10), max(base, 600.0))


def _note_relogin_outcome(*, working: bool) -> None:
    global _reconnect_failures, _relogin_unverified
    if working:
        _reconnect_failures = 0
    elif _relogin_unverified:
        _reconnect_failures += 1
        print(
            f"[shioaji-research] session still dead after re-login "
            f"(failures={_reconnect_failures}, next cooldown={_effective_reconnect_cooldown():.0f}s)",
            flush=True,
        )
    _relogin_unverified = False


def _is_session_error(exc: BaseException) -> bool:
    # A broker-side reset leaves the SDK client logged out; every call then raises
    # ShioajiConnectionError(SessionNotEstablished) until a new login (11/06, 11/30).
    if type(exc).__name__ in _SESSION_ERROR_TYPES:
        return True
    text = str(exc).lower()
    return any(marker in text for marker in _SESSION_ERROR_MARKERS)


def _reconnect_session() -> bool:
    """Log in again at most once per cooldown (measured from the end of the last attempt).

    A login already in progress answers False at once, so a hung broker login never
    queues every request behind it; those callers get a fast 503 instead.
    """
    global _last_reconnect_at, _usage_cache, _reconnect_failures, _relogin_unverified
    if not _session_lock.acquire(blocking=False):
        return False
    attempted = False
    try:
        if time.monotonic() - _last_reconnect_at < _effective_reconnect_cooldown():
            return connected
        attempted = True
        shutdown_shioaji()
        with _usage_lock:
            _usage_cache = None
        try:
            init_shioaji()
        except Exception as exc:  # noqa: BLE001 - a failed login is reported as 503 by the caller.
            _reconnect_failures += 1
            print(
                f"[shioaji-research] reconnect login failed: {type(exc).__name__}: {exc} "
                f"(failures={_reconnect_failures}, next cooldown={_effective_reconnect_cooldown():.0f}s)",
                flush=True,
            )
            shutdown_shioaji()
            return False
        # Counted as a failure only if the retried call still finds a dead session.
        _relogin_unverified = connected
        print(f"[shioaji-research] session reconnected (connected={connected})", flush=True)
        return connected
    finally:
        if attempted:
            _last_reconnect_at = time.monotonic()
        _session_lock.release()


def _require_usage(*, force: bool = False) -> dict:
    """Usage for an explicit probe; a missing session is a session error so it can recover."""
    usage = _usage_status(force=force)
    if usage is None:
        raise RuntimeError("shioaji_research_disconnected")
    return usage


def _with_session_recovery(operation):
    """Run a broker call; on a dead session reconnect once and retry, else answer 503."""
    try:
        result = operation()
    except HTTPException:
        raise
    except Exception as exc:
        if not _is_session_error(exc):
            raise
        first = exc
    else:
        _note_relogin_outcome(working=True)
        return result
    if not _reconnect_session():
        raise HTTPException(503, f"shioaji_research_session_unavailable:{type(first).__name__}") from first
    try:
        result = operation()
    except HTTPException:
        raise
    except Exception as exc:
        if _is_session_error(exc):
            _note_relogin_outcome(working=False)
            raise HTTPException(503, f"shioaji_research_session_unavailable:{type(exc).__name__}") from exc
        raise
    _note_relogin_outcome(working=True)
    return result


def _usage_status(*, force: bool = False) -> dict | None:
    global _usage_cache, _usage_cache_at
    client = api
    if client is None or not connected or not hasattr(client, "usage"):
        return None
    now = time.monotonic()
    with _usage_lock:
        if not force and _usage_cache is not None and now - _usage_cache_at < 30.0:
            return dict(_usage_cache)
        usage = client.usage()
        payload = {
            "connections": int(getattr(usage, "connections", 0) or 0),
            "bytes": int(getattr(usage, "bytes", 0) or 0),
            "limit_bytes": int(getattr(usage, "limit_bytes", 0) or 0),
            "remaining_bytes": int(getattr(usage, "remaining_bytes", 0) or 0),
        }
        _usage_cache = payload
        _usage_cache_at = now
        return dict(payload)


def _bandwidth_exhausted(usage: dict | None) -> bool:
    return bool(usage and usage.get("limit_bytes", 0) > 0 and usage.get("remaining_bytes", 0) <= 0)


def _raise_bandwidth_exhausted(usage: dict) -> None:
    raise HTTPException(
        429,
        "shioaji_research_bandwidth_exhausted:"
        f"bytes={usage['bytes']}:limit_bytes={usage['limit_bytes']}:"
        f"remaining_bytes={usage['remaining_bytes']}",
        headers={"Retry-After": "3600"},
    )


def _raise_if_usage_limit(exc: BaseException) -> None:
    # SDK 1.8 raises MarketDataQueryUsageLimitError where 1.5 returned an empty
    # payload; keep the 429 bandwidth_exhausted contract the Worker circuit reads.
    if type(exc).__name__ != "MarketDataQueryUsageLimitError":
        return
    try:
        usage = _usage_status(force=True)
    except Exception:  # noqa: BLE001 - the SDK already said the quota is spent.
        usage = None
    _raise_bandwidth_exhausted(usage or {"bytes": 0, "limit_bytes": 0, "remaining_bytes": 0})


def query_timeout_seconds() -> float:
    try:
        value = float(os.environ.get("SHIOAJI_RESEARCH_QUERY_TIMEOUT_SECONDS", "45"))
    except ValueError:
        return 45.0
    return max(5.0, min(value, 90.0))


def verify_token(authorization: str | None) -> None:
    if not SERVICE_TOKEN:
        raise HTTPException(503, "Service authentication is not configured")
    if not isinstance(authorization, str) or not authorization.startswith("Bearer "):
        raise HTTPException(401, "Unauthorized")
    if not hmac.compare_digest(
        authorization[7:].strip().encode("utf-8"),
        SERVICE_TOKEN.encode("utf-8"),
    ):
        raise HTTPException(401, "Invalid token")


def require_service_token(authorization: str | None = Header(default=None)) -> None:
    verify_token(authorization)


def _is_authorized_health_request(authorization: str | None) -> bool:
    if not SERVICE_TOKEN:
        return ENVIRONMENT != "production" and not IS_CLOUD_RUNTIME
    if not isinstance(authorization, str) or not authorization.startswith("Bearer "):
        return False
    return hmac.compare_digest(
        authorization[7:].strip().encode("utf-8"),
        SERVICE_TOKEN.encode("utf-8"),
    )


def init_shioaji() -> None:
    global api, connected
    if not API_KEY or not SECRET_KEY:
        return
    import shioaji as sj

    client = sj.Shioaji(simulation=True)
    try:
        # Research never places orders; SDK 1.8 subscribes to trade reports by default.
        client.login(api_key=API_KEY, secret_key=SECRET_KEY, subscribe_trade=False)
    except Exception:
        # A login can fail after the broker session opened; never leak that connection.
        _logout_quietly(client, "login_failed")
        raise
    api = client
    connected = True


def _logout_quietly(client, reason: str) -> None:
    """Log out without raising; a failure may leave a broker session open, so count it."""
    global _logout_failures, _last_logout_failure
    try:
        client.logout()
    except Exception as exc:  # noqa: BLE001 - e.g. "concurrent API call(s) still in progress".
        _logout_failures += 1
        _last_logout_failure = f"{reason}:{type(exc).__name__}"  # /health is unauthenticated: no message text
        print(
            f"[shioaji-research] WARNING logout failed ({reason}); the old broker session may stay open: "
            f"{type(exc).__name__}: {exc} (logout_failures={_logout_failures})",
            flush=True,
        )


def shutdown_shioaji() -> None:
    global api, connected
    client = api
    api = None
    connected = False
    if client is not None:
        _logout_quietly(client, "shutdown")


def _normalize_datetime(value: object) -> datetime | None:
    if hasattr(value, "to_pydatetime"):
        value = value.to_pydatetime()
    if isinstance(value, datetime):
        parsed = value
    else:
        try:
            raw = float(value)
        except (TypeError, ValueError, OverflowError):
            raw = math.nan
        if math.isfinite(raw) and raw > 0:
            magnitude = abs(raw)
            divisor = 1_000_000_000 if magnitude >= 1e17 else 1_000_000 if magnitude >= 1e14 else 1_000 if magnitude >= 1e11 else 1
            try:
                # Taiwan kbar/tick ts is Taipei wall-clock time encoded as a UTC epoch (kbars: bar end).
                # Never guess from the session window: the 13:30 closing-auction bar sits outside it.
                return datetime.fromtimestamp(raw / divisor, timezone.utc).replace(tzinfo=TW_TZ)
            except (OverflowError, OSError, ValueError):
                return None
        else:
            text = str(value).strip()
            if not text:
                return None
            try:
                parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
            except ValueError:
                return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=TW_TZ)
    # Only an aware datetime (pandas/SDK object) can still carry the wall-clock-as-UTC skew.
    tw_value = parsed.astimezone(TW_TZ)
    raw_minute = parsed.hour * 60 + parsed.minute
    tw_minute = tw_value.hour * 60 + tw_value.minute
    # Inclusive of 13:30: the closing-auction bar ends at 13:30, and nothing trades at 21:30 Taipei.
    in_raw_session = 9 * 60 <= raw_minute <= 13 * 60 + 30
    in_tw_session = 9 * 60 <= tw_minute < 13 * 60 + 30
    if in_raw_session and not in_tw_session:
        return parsed.replace(tzinfo=None).replace(tzinfo=TW_TZ)
    return tw_value


def _series_value(payload: object, *names: str):
    for name in names:
        if isinstance(payload, dict) and name in payload:
            return payload[name]
        value = getattr(payload, name, None)
        if value is not None:
            return value
    return None


def _float_at(values: object, index: int) -> float | None:
    try:
        value = float(values[index])
    except (IndexError, KeyError, TypeError, ValueError, OverflowError):
        return None
    return value if math.isfinite(value) else None


def _stock_contract(client, symbol: str):
    import shioaji as sj

    # SDK 1.8: api.contracts is a ContractsApi (no .stocks); get() answers None for an unknown code.
    contract = client.contracts.get(symbol, security_type=sj.SecurityType.Stock)
    if contract is None:
        raise LookupError(f"stock_contract_not_found:{symbol}")
    return contract


def _query_kbars(symbol: str, start: str, end: str):
    client = api
    if client is None or not connected:
        raise RuntimeError("shioaji_research_disconnected")
    contract = _stock_contract(client, symbol)
    return client.kbars(contract, start=start, end=end)


def _query_warmup_ticks(symbol: str, date: str):
    client = api
    if client is None or not connected:
        raise RuntimeError("shioaji_research_disconnected")
    contract = _stock_contract(client, symbol)
    import shioaji as sj

    return client.ticks(
        contract, date=date, query_type=sj.TicksQueryType.RangeTime,
        time_start="09:00:00", time_end="13:25:00",
        timeout=int(query_timeout_seconds() * 1000),
    )


def _validate_warmup_blocks(blocks: int) -> int:
    if isinstance(blocks, bool) or not isinstance(blocks, int) or blocks < 1 or blocks > 4:
        raise HTTPException(400, "atr_warmup_blocks_must_be_1_to_4")
    return blocks


def warmup_bars_from_ticks(payload: object, date: str, blocks: int = 1) -> list[dict]:
    """Rebuild only the previous continuous-session tail from a complete tick query.

    A missing Kbar alone is never evidence of no trades. The successful range
    query supplies that evidence; seed prices come only from earlier real ticks.
    Returned timestamps retain the SDK's minute-end convention.
    """
    blocks = _validate_warmup_blocks(blocks)
    times = _series_value(payload, "ts", "Time", "time")
    prices = _series_value(payload, "close", "Close")
    volumes = _series_value(payload, "volume", "Volume")
    simulated = _series_value(payload, "simtrade", "SimTrade")
    if any(values is None for values in (times, prices, volumes)):
        raise HTTPException(502, "atr_warmup_ticks_missing_fields")
    if len(times) != len(prices) or len(times) != len(volumes) or (simulated is not None and len(simulated) != len(times)):
        raise HTTPException(502, "atr_warmup_ticks_length_mismatch")
    session_open = datetime.fromisoformat(date + "T09:00:00").replace(tzinfo=TW_TZ)
    tail_end = session_open.replace(hour=13, minute=25)
    tail_start = tail_end - timedelta(minutes=5 * blocks + 1)
    trades = []
    for index in range(len(times)):
        timestamp = _normalize_datetime(times[index])
        price, volume = _float_at(prices, index), _float_at(volumes, index)
        if timestamp is None or price is None or price <= 0 or volume is None or volume < 0:
            raise HTTPException(502, "atr_warmup_ticks_invalid_trade")
        if simulated is not None:
            flag = _float_at(simulated, index)
            if flag not in (0, 1):
                raise HTTPException(502, "atr_warmup_ticks_invalid_simtrade")
            if flag == 1:
                continue
        if session_open <= timestamp < tail_end and volume > 0:
            trades.append((timestamp, index, price, volume))
    trades.sort(key=lambda trade: (trade[0], trade[1]))
    buckets: dict[datetime, dict] = {}
    previous_close = None
    for timestamp, _, price, volume in trades:
        minute = timestamp.replace(second=0, microsecond=0)
        if minute < tail_start:
            previous_close = price
            continue
        bar = buckets.get(minute)
        if bar is None:
            buckets[minute] = {"open": price, "high": price, "low": price, "close": price, "volume": volume}
        else:
            bar["high"], bar["low"] = max(bar["high"], price), min(bar["low"], price)
            bar["close"], bar["volume"] = price, bar["volume"] + volume
    rows = []
    minute = tail_start
    while minute < tail_end:
        bar = buckets.get(minute)
        if bar is None:
            if previous_close is None:
                raise HTTPException(502, "atr_warmup_ticks_seed_missing")
            bar = {"open": previous_close, "high": previous_close, "low": previous_close, "close": previous_close, "volume": 0.0}
        previous_close = bar["close"]
        rows.append({"ts": (minute + timedelta(minutes=1)).isoformat(), **bar})
        minute += timedelta(minutes=1)
    return rows


def get_atr_warmup(symbol: str, date: str, blocks: int = 1) -> list[dict]:
    blocks = _validate_warmup_blocks(blocks)
    return _with_session_recovery(lambda: _get_atr_warmup_once(symbol, date, blocks=blocks))


def _get_atr_warmup_once(symbol: str, date: str, blocks: int = 1) -> list[dict]:
    usage = _usage_status()
    if _bandwidth_exhausted(usage):
        _raise_bandwidth_exhausted(usage)
    if not _query_capacity.acquire(blocking=False):
        raise HTTPException(429, "Research query already in progress")
    future = None
    release_here = True
    try:
        future = _query_executor.submit(_query_warmup_ticks, symbol, date)
        try:
            payload = future.result(timeout=query_timeout_seconds())
        except FutureTimeoutError as exc:
            # SDK calls cannot be cancelled once running. Keep the capacity
            # claim until the query exits, rather than queueing more broker calls.
            if not future.cancel():
                release_here = False
                future.add_done_callback(lambda _: _query_capacity.release())
            raise HTTPException(504, f"atr_warmup_ticks_timeout:{symbol}") from exc
        except Exception as exc:
            _raise_if_usage_limit(exc)
            raise
        if blocks == 1:
            return warmup_bars_from_ticks(payload, date)
        return warmup_bars_from_ticks(payload, date, blocks=blocks)
    finally:
        if release_here:
            _query_capacity.release()


def get_kbars(symbol: str, start: str, end: str, limit: int = 5000) -> list[dict]:
    return _with_session_recovery(lambda: _get_kbars_once(symbol, start, end, limit))


def _get_kbars_once(symbol: str, start: str, end: str, limit: int = 5000) -> list[dict]:
    usage = _usage_status()
    if _bandwidth_exhausted(usage):
        _raise_bandwidth_exhausted(usage)
    if not _query_capacity.acquire(blocking=False):
        raise HTTPException(429, "Research query already in progress")
    try:
        future = _query_executor.submit(_query_kbars, symbol, start, end)
        try:
            payload = future.result(timeout=query_timeout_seconds())
        except FutureTimeoutError as exc:
            future.cancel()
            raise HTTPException(504, f"Historical kbar query timed out: {symbol}") from exc
        except Exception as exc:
            _raise_if_usage_limit(exc)
            raise
    finally:
        _query_capacity.release()

    timestamps = _series_value(payload, "ts", "Time", "time")
    opens = _series_value(payload, "Open", "open")
    highs = _series_value(payload, "High", "high")
    lows = _series_value(payload, "Low", "low")
    closes = _series_value(payload, "Close", "close")
    volumes = _series_value(payload, "Volume", "volume")
    if any(values is None for values in (timestamps, opens, highs, lows, closes)):
        raise HTTPException(502, "Historical kbar payload is missing OHLC fields")

    count = min(len(timestamps), len(opens), len(highs), len(lows), len(closes), max(1, min(limit, 5000)))
    rows: list[dict] = []
    for index in range(count):
        timestamp = _normalize_datetime(timestamps[index])
        open_px = _float_at(opens, index)
        high_px = _float_at(highs, index)
        low_px = _float_at(lows, index)
        close_px = _float_at(closes, index)
        if timestamp is None or any(value is None for value in (open_px, high_px, low_px, close_px)):
            continue
        rows.append({
            "ts": timestamp.isoformat(),
            "open": open_px,
            "high": high_px,
            "low": low_px,
            "close": close_px,
            "volume": _float_at(volumes, index) if volumes is not None else 0.0,
        })
    if not rows:
        usage = _usage_status(force=True)
        if _bandwidth_exhausted(usage):
            _raise_bandwidth_exhausted(usage)
    return rows


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_shioaji()
    yield
    shutdown_shioaji()


app = FastAPI(
    title="StockVision Shioaji Research",
    version="1.0.0",
    lifespan=lifespan,
    docs_url=None if ENVIRONMENT == "production" or IS_CLOUD_RUNTIME else "/docs",
    redoc_url=None if ENVIRONMENT == "production" or IS_CLOUD_RUNTIME else "/redoc",
    openapi_url=None if ENVIRONMENT == "production" or IS_CLOUD_RUNTIME else "/openapi.json",
)


protected_router = APIRouter(dependencies=[Depends(require_service_token)])


@app.get("/health")
def health(authorization: str | None = Header(default=None)):
    if not _is_authorized_health_request(authorization):
        return {
            "status": "ok" if connected else "disconnected",
            "service": "shioaji-research",
            "connected": connected,
        }
    try:
        usage = _usage_status()
    except Exception:
        usage = None
    return {
        "status": "degraded" if _bandwidth_exhausted(usage) else "ok" if connected else "disconnected",
        "service": "shioaji-research",
        "connected": connected,
        "owner": "historical_market_research",
        "market_data_available": connected and not _bandwidth_exhausted(usage),
        "usage": usage,
        "reconnect_failures": _reconnect_failures,
        "reconnect_cooldown_seconds": _effective_reconnect_cooldown(),
        "logout_failures": _logout_failures,
        "last_logout_failure": _last_logout_failure,
        # Baked in at build time (shioaji-research/Dockerfile); exposed only on authenticated /health.
        "provenance": {
            "sourceSha": os.environ.get("STOCKVISION_SOURCE_SHA", ""),
            "schema": "v1",
        },
    }


@protected_router.get("/usage")
def usage_endpoint(authorization: str | None = Header(default=None)):
    verify_token(authorization)
    # The manual research-recovery task probes /usage first, so it must heal a dead session too.
    usage = _with_session_recovery(lambda: _require_usage(force=True))
    return {
        "status": "exhausted" if _bandwidth_exhausted(usage) else "ok",
        **usage,
    }


class KbarsBatchRequest(BaseModel):
    symbols: list[str] = Field(min_length=1, max_length=64)
    start: str
    end: str
    limit: int = Field(default=5000, ge=1, le=5000)


@protected_router.get("/kbars/{symbol}")
def kbars_endpoint(
    symbol: str,
    start: str,
    end: str,
    limit: int = 5000,
    authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    normalized_symbol = symbol.upper().strip()
    if not re.fullmatch(r"[0-9A-Z]{2,10}", normalized_symbol):
        raise HTTPException(400, "invalid Taiwan security symbol")
    try:
        start_date = datetime.fromisoformat(start).date()
        end_date = datetime.fromisoformat(end).date()
    except ValueError as exc:
        raise HTTPException(400, "start and end must be ISO dates") from exc
    if end_date < start_date or (end_date - start_date).days > 14:
        raise HTTPException(400, "historical kbar range must be between 0 and 14 days")
    rows = get_kbars(normalized_symbol, start_date.isoformat(), end_date.isoformat(), limit)
    return {
        "status": "ok",
        "symbol": normalized_symbol,
        "start": start_date.isoformat(),
        "end": end_date.isoformat(),
        "count": len(rows),
        "data": rows,
    }


@protected_router.get("/atr-warmup/{symbol}")
def atr_warmup_endpoint(
    symbol: str,
    date: str,
    blocks: int = 1,
    authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    normalized_symbol = symbol.upper().strip()
    if not re.fullmatch(r"[0-9A-Z]{2,10}", normalized_symbol):
        raise HTTPException(400, "invalid Taiwan security symbol")
    try:
        trade_date = datetime.fromisoformat(date).date()
    except ValueError as exc:
        raise HTTPException(400, "date must be an ISO date") from exc
    if trade_date >= datetime.now(TW_TZ).date():
        raise HTTPException(400, "atr_warmup_requires_previous_session")
    blocks = _validate_warmup_blocks(blocks)
    rows = get_atr_warmup(normalized_symbol, trade_date.isoformat()) if blocks == 1 else get_atr_warmup(
        normalized_symbol, trade_date.isoformat(), blocks=blocks
    )
    body = {
        "status": "ok",
        "symbol": normalized_symbol,
        "date": trade_date.isoformat(),
        "source": "shioaji_ticks_atr_warmup_v1",
        "completed_only": True,
        "count": len(rows),
        "data": rows,
    }
    if blocks > 1:
        body["blocks"] = blocks
    return body


@protected_router.post("/kbars/batch")
def kbars_batch_endpoint(
    request: KbarsBatchRequest,
    authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    try:
        start_date = datetime.fromisoformat(request.start).date()
        end_date = datetime.fromisoformat(request.end).date()
    except ValueError as exc:
        raise HTTPException(400, "start and end must be ISO dates") from exc
    if end_date < start_date or (end_date - start_date).days > 14:
        raise HTTPException(400, "historical kbar range must be between 0 and 14 days")

    symbols: list[str] = []
    seen: set[str] = set()
    for raw_symbol in request.symbols:
        symbol = str(raw_symbol or "").upper().strip()
        if not re.fullmatch(r"[0-9A-Z]{2,10}", symbol):
            raise HTTPException(400, f"invalid Taiwan security symbol: {symbol}")
        if symbol not in seen:
            seen.add(symbol)
            symbols.append(symbol)

    results: list[dict] = []
    success_count = 0
    terminal_error: str | None = None
    for symbol in symbols:
        if terminal_error:
            results.append({
                "symbol": symbol, "status": "error", "count": 0,
                "data": [], "detail": terminal_error,
            })
            continue
        try:
            rows = get_kbars(
                symbol, start_date.isoformat(), end_date.isoformat(), request.limit,
            )
            success_count += 1
            results.append({"symbol": symbol, "status": "ok", "count": len(rows), "data": rows})
        except HTTPException as exc:
            detail = str(exc.detail)
            results.append({
                "symbol": symbol, "status": "error", "count": 0,
                "data": [], "detail": detail,
            })
            if exc.status_code in {401, 403} or "bandwidth_exhausted" in detail:
                terminal_error = detail
        except Exception as exc:  # noqa: BLE001 - preserve per-symbol failure evidence.
            results.append({
                "symbol": symbol, "status": "error", "count": 0,
                "data": [], "detail": f"{type(exc).__name__}:{exc}",
            })

    return {
        "status": "ok" if success_count == len(symbols) else "partial",
        "start": start_date.isoformat(),
        "end": end_date.isoformat(),
        "requested": len(symbols),
        "succeeded": success_count,
        "failed": len(symbols) - success_count,
        "results": results,
    }


app.include_router(protected_router)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))
