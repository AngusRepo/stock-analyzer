"""Daily news sentiment on Taiwan trading days: one rule for serving and for the training snapshot.

payload_builder._bulk_load_sentiment (evening payload) and dataset_snapshot_exporter (Active-8
training snapshot) both read through `sentiment_group_sql` + `fold_sentiment_groups`, so the same
news row always lands in the same bucket with the same visibility.

Rule. A row is known at max(published_at, created_at) (created_at = first ingest). It belongs to the
TW date of that time when the date is a trading day and the time is at or before the evening cutoff
(chip_pit.RULE_CUTOFF_TW, 21:45 TW = the payload freeze); otherwise to the next trading day. So every
row in bucket D has published_at <= cutoff(D) and created_at <= cutoff(D), the bucket does not depend
on when it is read, and a late-ingested row moves forward instead of rewriting a past day.
Rows ingested more than NEWS_MAX_INGEST_LAG_DAYS after publication and `:backfill` rows (manual
backfill, worker twNewsIngest.ts) are never counted. Calendar: weekend + `holiday:` KV, strict.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

NEWS_BACKFILL_SOURCE_SUFFIX = ":backfill"
NEWS_BACKFILL_LIKE = "%" + NEWS_BACKFILL_SOURCE_SUFFIX
# A 9-day closure plus the ingest window stays inside it; older first ingests are backfill-like
# (e.g. a feed replaying its archive) and would pile into one bucket.
NEWS_MAX_INGEST_LAG_DAYS = 14
# Reads before `start` that can still fold into `start` (the longest closure the calendar resolves).
SENTIMENT_FOLD_LOOKBACK_DAYS = 15

_KNOWN_AT = "MAX(julianday(published_at), julianday(created_at))"
_KNOWN_TW_DATE = f"date({_KNOWN_AT}, '+8 hours')"


def sentiment_group_sql(stock_placeholders: str | None = None) -> str:
    """Per (stock, TW date of the known time, after cutoff) score sums.

    Binds: cutoff TW time ('21:45:00'), [stock ids...], tw_lo, tw_hi (text seek bounds on
    published_at), cutoff UTC (published_at), cutoff UTC (created_at), tw_lo, tw_hi (known TW date
    range), backfill LIKE pattern. See `sentiment_group_binds`. The published_at text range seeks idx_news_stock_date (with stock ids) or
    idx_news_published_id; the julianday()/date() predicates are the exact filters.
    """
    scope = f"stock_id IN ({stock_placeholders}) AND " if stock_placeholders else ""
    return (
        f"SELECT stock_id, {_KNOWN_TW_DATE} AS tw_date, "
        f"CASE WHEN time({_KNOWN_AT}, '+8 hours') > ? THEN 1 ELSE 0 END AS after_cutoff, "
        "SUM(CASE sentiment WHEN 'positive' THEN 1 WHEN 'negative' THEN -1 ELSE 0 END) AS score_sum, "
        "COUNT(*) AS n "
        f"FROM news WHERE {scope}"
        f"published_at >= date(?, '-{NEWS_MAX_INGEST_LAG_DAYS + 2} days') AND published_at < date(?, '+2 days') "
        "AND julianday(published_at) <= julianday(?) AND julianday(created_at) <= julianday(?) "
        f"AND julianday(created_at) - julianday(published_at) <= {NEWS_MAX_INGEST_LAG_DAYS} "
        f"AND {_KNOWN_TW_DATE} >= ? AND {_KNOWN_TW_DATE} <= ? "
        "AND COALESCE(source, '') NOT LIKE ? "
        "GROUP BY stock_id, tw_date, after_cutoff "
        "ORDER BY stock_id, tw_date, after_cutoff"
    )


def cutoff_tw_time() -> str:
    from services.chip_pit import RULE_CUTOFF_TW
    return RULE_CUTOFF_TW + ":00"


def sentiment_cutoff_utc(day: str) -> str:
    """The evening payload freeze of `day` (chip_pit.RULE_CUTOFF_TW, Taiwan time) in UTC ISO."""
    from services.chip_pit import rule_cutoff
    return rule_cutoff(day).strftime("%Y-%m-%dT%H:%M:%SZ")


def sentiment_group_binds(tw_lo: str, tw_hi: str, cutoff_utc: str, stock_ids=()) -> list:
    """Binds for `sentiment_group_sql`: known TW dates [tw_lo, tw_hi], nothing after `cutoff_utc`."""
    return [cutoff_tw_time(), *stock_ids, tw_lo, tw_hi, cutoff_utc, cutoff_utc, tw_lo, tw_hi,
            NEWS_BACKFILL_LIKE]


def fold_sentiment_groups(rows, *, start: str, end: str, read_holiday=None) -> dict[int, list[dict]]:
    """Fold `sentiment_group_sql` rows into {stock_id: [{date, score}]} for buckets in [start, end]."""
    from services.tw_trading_calendar import is_trading_day, memoized_reader, next_trading_day
    reader = read_holiday or memoized_reader()
    tw_dates = sorted({str(r["tw_date"]) for r in rows if r.get("tw_date")})
    # Warm the holiday cache in parallel (one KV read per weekday); the bucket walk is then local.
    weekdays = [d for d in tw_dates if date.fromisoformat(d).weekday() < 5]
    if weekdays:
        with ThreadPoolExecutor(max_workers=8) as executor:
            list(executor.map(lambda d: reader("holiday:" + d), weekdays))
    bucket_of: dict[tuple[str, int], str] = {}
    sums: dict[int, dict[str, list[float]]] = {}
    for r in rows:
        if not r.get("tw_date"):
            continue
        key = (str(r["tw_date"]), int(r["after_cutoff"] or 0))
        if key not in bucket_of:
            day, late = key
            bucket_of[key] = (day if not late and is_trading_day(day, read_holiday=reader)
                              else next_trading_day(day, read_holiday=reader))
        bucket = bucket_of[key]
        if bucket < start or bucket > end:
            continue
        acc = sums.setdefault(int(r["stock_id"]), {}).setdefault(bucket, [0.0, 0.0])
        acc[0] += float(r["score_sum"] or 0)
        acc[1] += float(r["n"] or 0)
    return {sid: [{"date": day, "score": total / count} for day, (total, count) in sorted(by_day.items()) if count > 0]
            for sid, by_day in sums.items()}


def fold_read_start(start: str) -> str:
    return (date.fromisoformat(start) - timedelta(days=SENTIMENT_FOLD_LOOKBACK_DAYS)).isoformat()
