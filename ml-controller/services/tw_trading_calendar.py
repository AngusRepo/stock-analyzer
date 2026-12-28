"""TW trading days, same rule as Worker paperMarketData.getPrevTradingDay / dateUtils.

Weekends are closed; a truthy (non-empty) `holiday:YYYY-MM-DD` KV value is a
closure. Reads are strict: a transient KV failure (transport, 429, 5xx) is retried with
backoff, and anything still failing raises instead of being read as "open", so a caller
cannot act on an unobserved calendar.
"""
from __future__ import annotations
import time
from datetime import date, timedelta

MAX_LOOKBACK_DAYS = 14
# Waits between attempts: 4 reads over ~3.5 s before failing closed.
HOLIDAY_READ_BACKOFF_SECONDS = (0.5, 1.0, 2.0)


def _transient_kv_failure(error) -> bool:
    message = str(error)
    if message == 'kv_read_transport_failed':
        return True
    if message.startswith('kv_read_http_failed:'):
        status = message.rsplit(':', 1)[-1]
        return status == '429' or status.startswith('5')
    return False


def strict_kv_holiday(key, *, read=None, sleep=None):
    if read is None:
        from services import kv_client
        read = lambda k: kv_client.get(k, strict=True)
    for wait in (*HOLIDAY_READ_BACKOFF_SECONDS, None):
        try:
            return read(key)
        except RuntimeError as error:
            if not _transient_kv_failure(error):
                raise
            if wait is None:
                raise RuntimeError(f'tw_trading_calendar_holiday_read_failed:{key}:{error}') from None
            (sleep or time.sleep)(wait)


def memoized_reader(read_holiday=None):
    """Each key is read once (successful reads only); a failure is not cached."""
    seen = {}
    def read(key):
        if key not in seen:
            seen[key] = (read_holiday or strict_kv_holiday)(key)
        return seen[key]
    return read


def prefetch_holidays(start: str, end: str, read_holiday, *, workers: int = 8) -> None:
    """Read every weekday's `holiday:` key in [start, end] at once (parallel) into a memoized reader.
    Any read that still fails after its retries raises (fail closed)."""
    from concurrent.futures import ThreadPoolExecutor
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    keys = ['holiday:' + (first + timedelta(days=i)).isoformat()
            for i in range((last - first).days + 1) if (first + timedelta(days=i)).weekday() < 5]
    if keys:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            list(executor.map(read_holiday, keys))


def _closed(day, read_holiday):
    if day.weekday() >= 5:
        return True
    value = (read_holiday or strict_kv_holiday)('holiday:' + day.isoformat())
    if value is not None and not isinstance(value, str):
        raise ValueError('tw_trading_calendar_holiday_value_invalid')
    return bool(value)


def is_trading_day(day: str, *, read_holiday=None) -> bool:
    return not _closed(date.fromisoformat(day), read_holiday)


def previous_trading_day(day: str, *, read_holiday=None) -> str:
    current = date.fromisoformat(day)
    for offset in range(1, MAX_LOOKBACK_DAYS + 1):
        candidate = current - timedelta(days=offset)
        if not _closed(candidate, read_holiday):
            return candidate.isoformat()
    raise ValueError('tw_trading_calendar_previous_day_missing')


def next_trading_day(day: str, *, read_holiday=None) -> str:
    """First trading day strictly after `day`."""
    current = date.fromisoformat(day)
    for offset in range(1, MAX_LOOKBACK_DAYS + 1):
        candidate = current + timedelta(days=offset)
        if not _closed(candidate, read_holiday):
            return candidate.isoformat()
    raise ValueError('tw_trading_calendar_next_day_missing')
