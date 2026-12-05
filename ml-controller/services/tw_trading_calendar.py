"""TW trading days, same rule as Worker paperMarketData.getPrevTradingDay / dateUtils.

Weekends are closed; a truthy (non-empty) `holiday:YYYY-MM-DD` KV value is a
closure. Reads are strict: a KV transport or HTTP failure raises instead of
being read as "open", so a caller cannot act on an unobserved calendar.
"""
from __future__ import annotations
from datetime import date, timedelta

MAX_LOOKBACK_DAYS = 14


def strict_kv_holiday(key):
    from services import kv_client
    return kv_client.get(key, strict=True)


def memoized_reader(read_holiday=None):
    """Each key is read once (successful reads only); a failure is not cached."""
    seen = {}
    def read(key):
        if key not in seen:
            seen[key] = (read_holiday or strict_kv_holiday)(key)
        return seen[key]
    return read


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
