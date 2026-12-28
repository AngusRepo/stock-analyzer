"""News sentiment buckets: serving (payload_builder) and the training snapshot (exporter) agree row for row."""
import sqlite3
import threading
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from services import dataset_snapshot_exporter as exporter
from services import payload_builder
from services.news_sentiment_buckets import (
    NEWS_MAX_INGEST_LAG_DAYS, sentiment_cutoff_utc, sentiment_group_binds, sentiment_group_sql,
)
from services.payload_builder import _bulk_load_sentiment

MARKET_MIGRATIONS = Path(__file__).resolve().parents[2] / "worker" / "domain-migrations" / "market"
# 2026-12-07 (Mon) is marked closed for the test; 12-05/06 are a weekend.
HOLIDAYS = {"holiday:2026-12-07": "test closure"}


def _market_db():
    db = sqlite3.connect(":memory:", check_same_thread=False)
    db.row_factory = sqlite3.Row
    for path in sorted(MARKET_MIGRATIONS.glob("*.sql")):
        db.executescript(path.read_text())
    return db


class SqliteClient:
    def __init__(self, db):
        self.db, self.sql, self.lock = db, [], threading.Lock()

    def query(self, sql, params, timeout=None):
        with self.lock:
            self.sql.append((sql, list(params)))
            return [dict(row) for row in self.db.execute(sql, params).fetchall()]


def _reader(seen=None):
    def read(key):
        if seen is not None:
            seen.append(key)
        return HOLIDAYS.get(key)
    return read


OFFICIAL_TWSE_SOURCE = (
    "金融監督管理委員會證券期貨局 2026 上市公司每日重大訊息"
    "（data.gov.tw 18415；政府資料開放授權條款 https://data.gov.tw/license）"
)


def _add(db, stock, title, published_at, sentiment, created_at, source=OFFICIAL_TWSE_SOURCE):
    db.execute(
        "INSERT INTO news (stock_id, title, url, source, sentiment, published_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
        (stock, title, f"urn:stockvision:twse-t187ap04:{stock}:{title}", source, sentiment, published_at, created_at),
    )


def _serve(monkeypatch, db, as_of, stock_ids=(2330,), **kwargs):
    client = SqliteClient(db)
    monkeypatch.setattr(payload_builder, "MARKET_D1_CLIENT", client)
    seen = []
    out = _bulk_load_sentiment(list(stock_ids), as_of_date=as_of, read_holiday=_reader(seen), **kwargs)
    return out, client, seen


def _export(monkeypatch, db, start, end, chunk_days=2):
    client = SqliteClient(db)
    monkeypatch.setattr(exporter, "MARKET_D1_CLIENT", client)
    frame, queries = exporter._query_sentiment_scores(start, end, chunk_days, read_holiday=_reader())
    rows = {} if frame.is_empty() else {(r["stock_id"], r["date"]): r["score"] for r in frame.to_dicts()}
    return rows, client, queries


def _utc(tw: str) -> str:
    """Taiwan wall time -> stored published_at (ISO UTC)."""
    return (datetime.fromisoformat(tw) - timedelta(hours=8)).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def _created(tw: str) -> str:
    """Taiwan wall time -> stored created_at (D1 datetime('now') form, UTC)."""
    return (datetime.fromisoformat(tw) - timedelta(hours=8)).strftime("%Y-%m-%d %H:%M:%S")


def _boundary_db():
    """One stock, one row per case; titles name the expected bucket."""
    db = _market_db()
    cases = [
        # (title, published TW, created TW, sentiment)
        ("thu-1", "2026-12-03 10:00:00", "2026-12-03 10:05:00", "positive"),   # trading day before cutoff
        ("thu-2", "2026-12-03 21:45:00", "2026-12-03 21:45:00", "positive"),   # exactly at the cutoff: same day
        ("fri-1", "2026-12-03 21:45:01", "2026-12-03 21:46:00", "negative"),   # just after: next trading day
        ("fri-2", "2026-12-04 01:00:00", "2026-12-04 01:01:00", "negative"),   # UTC Thu 17:00, TW Fri
        ("fri-3", "2026-12-03 10:00:00", "2026-12-04 06:25:00", "negative"),   # ingested late: counts when known
        ("tue-1", "2026-12-04 21:50:00", "2026-12-04 21:51:00", "positive"),   # Fri after cutoff -> weekend, holiday -> Tue
        ("tue-2", "2026-12-05 11:00:00", "2026-12-06 06:25:00", "positive"),   # weekend
        ("tue-3", "2026-12-07 09:00:00", "2026-12-07 09:05:00", "negative"),   # KV holiday Monday
        ("tue-4", "2026-12-08 21:44:59", "2026-12-08 21:45:00", "positive"),   # Tue right before the cutoff
        ("wed-1", "2026-12-08 21:44:59", "2026-12-08 21:45:01", "negative"),   # published before, ingested after
    ]
    for title, published, created, sentiment in cases:
        _add(db, 2330, title, _utc(published), sentiment, _created(created))
    # Never counted: backfilled rows (negative on 12-03 would shift 1.0 -> 0.33; 12-02 would create a new bucket),
    # and a row first ingested more than the lag limit after publication.
    _add(db, 2330, "backfill-thu", _utc("2026-12-03 09:00:00"), "negative", _created("2026-12-03 09:30:00"),
         source=f"{OFFICIAL_TWSE_SOURCE}:backfill")
    _add(db, 2330, "backfill-wed", _utc("2026-12-02 09:00:00"), "negative", _created("2026-12-02 09:30:00"),
         source=f"{OFFICIAL_TWSE_SOURCE}:backfill")
    # (Within the limit it would land on Fri 12-04 and flip that day's score.)
    late = datetime(2026, 12, 4, 9, 0, 1)
    assert NEWS_MAX_INGEST_LAG_DAYS == 14
    published = late - timedelta(days=14, seconds=1)
    _add(db, 2330, "stale", _utc(published.isoformat(sep=" ")), "positive", _created(late.isoformat(sep=" ")))
    return db


# thu: +1 +1; fri: -1 -1 -1; tue: +1 +1 -1 +1 -> 0.5; wed: -1.
EXPECTED = {"2026-12-03": 1.0, "2026-12-04": -1.0, "2026-12-08": 0.5, "2026-12-09": -1.0}


def test_cutoff_is_the_evening_freeze_in_utc():
    assert sentiment_cutoff_utc("2026-12-04") == "2026-12-04T13:45:00Z"


def test_boundaries_cutoff_holiday_weekend_late_ingest(monkeypatch):
    db = _boundary_db()
    served, _, seen = _serve(monkeypatch, db, "2026-12-09")
    assert {row["date"]: row["score"] for row in served[2330]} == EXPECTED
    # Weekends are closed without a KV read; the holiday Monday is read.
    assert "holiday:2026-12-07" in seen
    assert not any(key.endswith(("2026-12-05", "2026-12-06")) for key in seen)
    exported, _, _ = _export(monkeypatch, db, "2026-12-01", "2026-12-09")
    assert exported == {(2330, day): score for day, score in EXPECTED.items()}


def test_same_row_same_bucket_in_serving_and_snapshot(monkeypatch):
    """For every as_of D, serving equals the snapshot through D: no later row leaks into a bucket."""
    db = _boundary_db()
    exported, _, _ = _export(monkeypatch, db, "2026-12-01", "2026-12-09", chunk_days=1)
    day = date(2026, 12, 1)
    while day <= date(2026, 12, 9):
        as_of = day.isoformat()
        served, _, _ = _serve(monkeypatch, db, as_of)
        assert {(2330, r["date"]): r["score"] for r in served[2330]} == {
            key: score for key, score in exported.items() if key[1] <= as_of}, as_of
        day += timedelta(days=1)


def test_snapshot_reads_before_start_fold_into_start(monkeypatch):
    """A snapshot starting on Tue 12-08 still counts the weekend and holiday rows that fold into it."""
    db = _boundary_db()
    exported, _, _ = _export(monkeypatch, db, "2026-12-08", "2026-12-08")
    assert exported == {(2330, "2026-12-08"): 0.5}


def test_every_requested_stock_is_explicit_and_limit_keeps_latest(monkeypatch):
    db = _market_db()
    for day in range(1, 5):
        _add(db, 2330, f"x{day}", f"2026-12-0{day}T02:00:00.000Z", "positive", f"2026-12-0{day} 02:30:00")
    out, _, _ = _serve(monkeypatch, db, "2026-12-04", stock_ids=(2330, 1101), limit=2)
    assert out[1101] == []
    assert [row["date"] for row in out[2330]] == ["2026-12-03", "2026-12-04"]


@pytest.mark.parametrize("stocks,index", [((2330, 1101), "idx_news_stock_date"), ((), "idx_news_published_id")])
def test_reads_seek_an_index(stocks, index):
    db = _market_db()
    sql = sentiment_group_sql(",".join("?" * len(stocks)) if stocks else None)
    binds = sentiment_group_binds("2026-06-01", "2026-12-04", sentiment_cutoff_utc("2026-12-04"), stocks)
    plan = [row["detail"] for row in db.execute("EXPLAIN QUERY PLAN " + sql, binds).fetchall()]
    assert any(detail.startswith(f"SEARCH news USING INDEX {index}") for detail in plan), plan
    assert not any(detail.startswith("SCAN news") for detail in plan), plan


def test_serving_and_snapshot_issue_the_shared_sql(monkeypatch):
    db = _boundary_db()
    _, served, _ = _serve(monkeypatch, db, "2026-12-09", stock_ids=(2330, 1101))
    assert served.sql[0][0] == sentiment_group_sql("?,?")
    _, exported, queries = _export(monkeypatch, db, "2026-12-01", "2026-12-09")
    assert {sql for sql, _ in exported.sql} == {sentiment_group_sql()} and queries == len(exported.sql)


def test_serving_oldest_bucket_reads_back_then_trims(monkeypatch):
    """as_of - 181 days = Tue 12-08: the oldest served bucket still gets the weekend/holiday rows folding into it."""
    db = _boundary_db()
    as_of = (date(2026, 12, 8) + timedelta(days=181)).isoformat()
    served, client, _ = _serve(monkeypatch, db, as_of)
    assert {row["date"]: row["score"] for row in served[2330]} == {"2026-12-08": 0.5, "2026-12-09": -1.0}
    exported, _, _ = _export(monkeypatch, db, "2026-12-08", "2026-12-09")
    assert exported == {(2330, "2026-12-08"): 0.5, (2330, "2026-12-09"): -1.0}
    # Read from fold_read_start(tw_lo), not tw_lo.
    assert client.sql[0][1][2] == "2026-11-23"


def _flaky(failures, value=None):
    calls = []
    def read(key):
        calls.append(key)
        if len(calls) <= len(failures):
            raise RuntimeError(failures[len(calls) - 1])
        return value
    return read, calls


def test_holiday_read_retries_transient_failures_with_backoff(tw_holiday_calendar):
    strict_kv_holiday = tw_holiday_calendar.real
    read, calls = _flaky(["kv_read_transport_failed", "kv_read_http_failed:503", "kv_read_http_failed:429"], "closed")
    waits = []
    assert strict_kv_holiday("holiday:2026-12-07", read=read, sleep=waits.append) == "closed"
    assert len(calls) == 4 and waits == [0.5, 1.0, 2.0]


def test_holiday_read_fails_closed_after_retries_and_on_non_transient_errors(tw_holiday_calendar):
    strict_kv_holiday = tw_holiday_calendar.real
    read, calls = _flaky(["kv_read_transport_failed"] * 4)
    waits = []
    with pytest.raises(RuntimeError, match="tw_trading_calendar_holiday_read_failed:holiday:2026-12-07"):
        strict_kv_holiday("holiday:2026-12-07", read=read, sleep=waits.append)
    assert len(calls) == 4 and waits == [0.5, 1.0, 2.0]
    read, calls = _flaky(["kv_read_http_failed:403"])
    with pytest.raises(RuntimeError, match="kv_read_http_failed:403"):
        strict_kv_holiday("holiday:2026-12-07", read=read, sleep=waits.append)
    assert len(calls) == 1


def test_fold_prefetches_the_range_and_fails_closed(monkeypatch):
    from services.news_sentiment_buckets import fold_sentiment_groups
    rows = [{"stock_id": 2330, "tw_date": "2026-12-01", "after_cutoff": 0, "score_sum": 1, "n": 1},
            {"stock_id": 2330, "tw_date": "2026-12-09", "after_cutoff": 0, "score_sum": 1, "n": 1}]
    seen = []
    fold_sentiment_groups(rows, start="2026-12-01", end="2026-12-09", read_holiday=_reader(seen))
    # Every weekday of the range is read, including days with no rows; weekends are not.
    assert {"holiday:2026-12-02", "holiday:2026-12-07", "holiday:2026-12-08"} <= set(seen)
    assert not any(key.endswith(("2026-12-05", "2026-12-06")) for key in seen)
    def broken(key):
        raise RuntimeError("tw_trading_calendar_holiday_read_failed:" + key)
    with pytest.raises(RuntimeError, match="tw_trading_calendar_holiday_read_failed"):
        fold_sentiment_groups(rows, start="2026-12-01", end="2026-12-09", read_holiday=broken)


def test_serving_degrades_sentiment_to_empty_when_holiday_kv_fails(monkeypatch, caplog):
    """CR S1: holiday KV read failure in evening payload marks sentiment missing and logs, never raises."""
    db = _boundary_db()
    client = SqliteClient(db)
    monkeypatch.setattr(payload_builder, "MARKET_D1_CLIENT", client)

    def broken(key):
        raise RuntimeError("tw_trading_calendar_holiday_read_failed:" + key)

    with caplog.at_level("WARNING", logger="services.payload_builder"):
        out = _bulk_load_sentiment([2330, 1101], as_of_date="2026-12-09", read_holiday=broken)
    assert out == {2330: [], 1101: []}
    assert any("holiday KV calendar unavailable" in rec.message for rec in caplog.records)
