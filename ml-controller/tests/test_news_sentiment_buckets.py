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


def _add(db, stock, title, published_at, sentiment, created_at, source="鉅亨網"):
    db.execute(
        "INSERT INTO news (stock_id, title, url, source, sentiment, published_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
        (stock, title, f"https://news.cnyes.com/news/id/{title}", source, sentiment, published_at, created_at),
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
    # Never counted: a backfilled row, and a row first ingested more than the lag limit after publication.
    _add(db, 2330, "backfill", _utc("2026-12-03 09:00:00"), "positive", _created("2026-12-03 09:30:00"),
         source="鉅亨網:backfill")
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
