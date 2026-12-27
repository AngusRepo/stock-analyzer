"""Daily news sentiment on Taiwan trading days: one rule for serving and for the training snapshot.

payload_builder._bulk_load_sentiment (evening payload) and dataset_snapshot_exporter (Active-8
training snapshot) both read through `sentiment_group_sql` + `fold_sentiment_groups`, so the same
news row always lands in the same bucket with the same visibility.

Rule. A row is known at max(published_at, created_at) (created_at = first ingest). It belongs to the
TW date of that time when the date is a trading day and the time is at or before the evening cutoff
(chip_pit.RULE_CUTOFF_TW, 21:45 TW = the payload freeze); otherwise to the next trading day. So every
row in bucket D has published_at <= cutoff(D) and created_at <= cutoff(D), the bucket does not depend
on when it is read, and a late-ingested row moves forward instead of rewriting a past day.
Rows ingested more than NEWS_MAX_INGEST_LAG_DAYS after publication and `:backfill` rows
are never counted. Calendar: weekend + `holiday:` KV, strict.
"""
from __future__ import annotations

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
    from services.tw_trading_calendar import is_trading_day, memoized_reader, next_trading_day, prefetch_holidays
    reader = read_holiday or memoized_reader()
    tw_dates = sorted({str(r["tw_date"]) for r in rows if r.get("tw_date")})
    # Read the range's holidays up front (parallel; each read retried, fail closed); the bucket walk
    # is then local except the few days a late row rolls forward past the last date.
    if tw_dates:
        prefetch_holidays(tw_dates[0], tw_dates[-1], reader)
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


# ── Card #955 Closure Item A (P2 market+core): PG-native SQL builder (additive; D1 unchanged) ──

def sentiment_group_pg_sql(stock_count: int = 0) -> str:
    """PG-native equivalent of `sentiment_group_sql` on `market.news`.

    Preserves the exact bind order of `sentiment_group_binds(tw_lo, tw_hi, cutoff_utc, stock_ids)`:
      $1: cutoff_tw_time ('21:45:00')
      [$2..$(N+1): stock_ids]
      $(N+2): tw_lo (text seek lower bound)
      $(N+3): tw_hi (text seek upper bound)
      $(N+4): cutoff_utc (published_at upper bound)
      $(N+5): cutoff_utc (created_at upper bound)
      $(N+6): tw_lo (known TW date lower bound)
      $(N+7): tw_hi (known TW date upper bound)
      $(N+8): NEWS_BACKFILL_LIKE (case-insensitive SQLite LIKE -> PG ILIKE)

    NULL semantics match SQLite scalar `MAX(julianday(published_at), julianday(created_at))`
    because the `<=` filters drop rows whose timestamps do not parse (never PG `GREATEST`, which
    ignores NULL). `OFFSET 0` and `MATERIALIZED` keep each timestamp parsed once per row: the
    sv_compat functions are plpgsql and PG re-runs them at every reference otherwise.
    """
    if not isinstance(stock_count, int) or isinstance(stock_count, bool) or stock_count < 0:
        raise ValueError(f"news_sentiment_invalid_stock_count:{stock_count}")
    if stock_count > 0:
        placeholders = ", ".join(f"${i}" for i in range(2, 2 + stock_count))
        scope = f"stock_id IN ({placeholders}) AND "
    else:
        scope = ""
    lo_seek = f"${2 + stock_count}"
    hi_seek = f"${3 + stock_count}"
    cut_pub = f"${4 + stock_count}"
    cut_crt = f"${5 + stock_count}"
    lo_tw = f"${6 + stock_count}"
    hi_tw = f"${7 + stock_count}"
    backfill_like = f"${8 + stock_count}"
    return (
        "WITH ranged AS MATERIALIZED ("
        "  SELECT stock_id, sentiment, published_at, created_at, pub_jd, crt_jd "
        "    FROM market.news "
        "   CROSS JOIN LATERAL ("
        "     SELECT sv_compat.julianday(published_at) AS pub_jd, "
        "            sv_compat.julianday(created_at) AS crt_jd OFFSET 0"
        "   ) AS jd "
        f"   WHERE {scope}"
        f"published_at >= substr(sv_compat.sqlite_datetime({lo_seek}, '-{NEWS_MAX_INGEST_LAG_DAYS + 2} days'), 1, 10) "
        f"     AND published_at < substr(sv_compat.sqlite_datetime({hi_seek}, '+2 days'), 1, 10) "
        f"     AND pub_jd <= sv_compat.julianday({cut_pub}) "
        f"     AND crt_jd <= sv_compat.julianday({cut_crt}) "
        f"     AND crt_jd - pub_jd <= {NEWS_MAX_INGEST_LAG_DAYS} "
        f"     AND COALESCE(source, '') NOT ILIKE {backfill_like}"
        "), scoped AS MATERIALIZED ("
        "  SELECT stock_id, sentiment, "
        "         sv_compat.sqlite_datetime("
        "           CASE WHEN pub_jd >= crt_jd THEN published_at ELSE created_at END, '+8 hours'"
        "         ) AS known_tw_dt "
        "    FROM ranged"
        "), bucketed AS ("
        "  SELECT stock_id, "
        "         substr(known_tw_dt, 1, 10) AS tw_date, "
        "         CASE WHEN substr(known_tw_dt, 12, 8) > $1 THEN 1 ELSE 0 END AS after_cutoff, "
        "         sentiment "
        "    FROM scoped "
        f"   WHERE substr(known_tw_dt, 1, 10) >= {lo_tw} "
        f"     AND substr(known_tw_dt, 1, 10) <= {hi_tw}"
        ") "
        "SELECT stock_id, tw_date, after_cutoff, "
        "       SUM(CASE sentiment WHEN 'positive' THEN 1 WHEN 'negative' THEN -1 ELSE 0 END)::BIGINT AS score_sum, "
        "       COUNT(*)::BIGINT AS n "
        "  FROM bucketed "
        " GROUP BY stock_id, tw_date, after_cutoff "
        " ORDER BY stock_id ASC, tw_date ASC, after_cutoff ASC"
    )
