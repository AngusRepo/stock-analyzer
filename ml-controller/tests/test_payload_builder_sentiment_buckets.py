"""_bulk_load_sentiment: Taiwan trading-day buckets, point-in-time at the evening cutoff, indexed read."""
import sqlite3
from pathlib import Path

from services import payload_builder
from services.payload_builder import SENTIMENT_BUCKET_SQL, _bulk_load_sentiment, sentiment_cutoff_utc

MARKET_MIGRATIONS = Path(__file__).resolve().parents[2] / "worker" / "domain-migrations" / "market"
# 2026-12-07 (Mon) is marked closed for the test; 12-05/06 are a weekend.
HOLIDAYS = {"holiday:2026-12-07": "test closure"}


def _market_db():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    for path in sorted(MARKET_MIGRATIONS.glob("*.sql")):
        db.executescript(path.read_text())
    return db


class SqliteClient:
    def __init__(self, db):
        self.db = db
        self.sql = []

    def query(self, sql, params, timeout=None):
        self.sql.append((sql, list(params)))
        return [dict(row) for row in self.db.execute(sql, params).fetchall()]


def _reader(seen):
    def read(key):
        seen.append(key)
        return HOLIDAYS.get(key)
    return read


def _add(db, stock, title, published_at, sentiment, created_at, source="鉅亨網"):
    db.execute(
        "INSERT INTO news (stock_id, title, url, source, sentiment, published_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
        (stock, title, f"https://news.cnyes.com/news/id/{title}", source, sentiment, published_at, created_at),
    )


def _load(monkeypatch, db, as_of, stock_ids=(2330,), **kwargs):
    client = SqliteClient(db)
    monkeypatch.setattr(payload_builder, "MARKET_D1_CLIENT", client)
    seen = []
    out = _bulk_load_sentiment(list(stock_ids), as_of_date=as_of, read_holiday=_reader(seen), **kwargs)
    return out, client, seen


def test_cutoff_is_the_evening_freeze_in_utc():
    assert sentiment_cutoff_utc("2026-12-04") == "2026-12-04T13:45:00Z"


def test_trading_day_buckets(monkeypatch):
    db = _market_db()
    # Thu 12-03 10:00 TW, before the cutoff -> Thu.
    _add(db, 2330, "a", "2026-12-03T02:00:00.000Z", "positive", "2026-12-03 02:10:00")
    # Thu 12-03 22:00 TW, after the 21:45 cutoff -> Fri 12-04.
    _add(db, 2330, "b", "2026-12-03T14:00:00.000Z", "negative", "2026-12-03 14:05:00")
    # Fri 12-04 01:00 TW (UTC Thu 17:00): UTC date() put it on Thu; the TW bucket is Fri.
    _add(db, 2330, "c", "2026-12-03T17:00:00.000Z", "negative", "2026-12-03 17:05:00")
    # Sat 12-05 and Sun 12-06 -> next trading day; Mon 12-07 is closed -> Tue 12-08.
    _add(db, 2330, "d", "2026-12-05T03:00:00.000Z", "positive", "2026-12-05 03:05:00")
    _add(db, 2330, "e", "2026-12-06T03:00:00.000Z", "positive", "2026-12-06 03:05:00")
    _add(db, 2330, "f", "2026-12-07T03:00:00.000Z", "negative", "2026-12-07 03:05:00")
    # Tue 12-08 10:00 TW -> Tue.
    _add(db, 2330, "g", "2026-12-08T02:00:00.000Z", "positive", "2026-12-08 02:05:00")
    out, client, seen = _load(monkeypatch, db, "2026-12-08")
    assert out == {2330: [
        {"date": "2026-12-03", "score": 1.0},
        {"date": "2026-12-04", "score": -1.0},
        {"date": "2026-12-08", "score": 0.5},  # d, e, g positive; f negative -> (1 + 1 - 1 + 1) / 4
    ]}
    # Only weekday dates are looked up in KV (weekends are closed without a read).
    assert all(key[len("holiday:"):] not in ("2026-12-05", "2026-12-06") for key in seen)
    assert "holiday:2026-12-07" in seen


def test_point_in_time_cutoff_and_backfill(monkeypatch):
    db = _market_db()
    # Published before Fri's cutoff but first ingested after it: invisible to Fri, visible to Tue.
    _add(db, 2330, "late-ingest", "2026-12-04T02:00:00.000Z", "positive", "2026-12-04 14:00:00")
    # Ingested before the cutoff: visible.
    _add(db, 2330, "on-time", "2026-12-04T02:30:00.000Z", "negative", "2026-12-04 03:00:00")
    # Published after Fri's cutoff (22:00 TW): belongs to the next trading day, not Fri.
    _add(db, 2330, "after", "2026-12-04T14:00:00.000Z", "positive", "2026-12-04 14:01:00")
    # A backfilled row is never read, even long after its ingest.
    _add(db, 2330, "backfill", "2026-12-04T01:00:00.000Z", "positive", "2026-12-04 01:30:00", source="鉅亨網:backfill")
    fri, _, _ = _load(monkeypatch, db, "2026-12-04")
    assert fri == {2330: [{"date": "2026-12-04", "score": -1.0}]}
    tue, _, _ = _load(monkeypatch, db, "2026-12-08")
    assert tue == {2330: [{"date": "2026-12-04", "score": 0.0}, {"date": "2026-12-08", "score": 1.0}]}


def test_every_requested_stock_is_explicit_and_limit_keeps_latest(monkeypatch):
    db = _market_db()
    for day in range(1, 5):
        _add(db, 2330, f"x{day}", f"2026-12-0{day}T02:00:00.000Z", "positive", f"2026-12-0{day} 02:30:00")
    out, _, _ = _load(monkeypatch, db, "2026-12-04", stock_ids=(2330, 1101), limit=2)
    assert out[1101] == []
    assert [row["date"] for row in out[2330]] == ["2026-12-03", "2026-12-04"]


def test_read_seeks_the_stock_date_index(monkeypatch):
    db = _market_db()
    _add(db, 2330, "a", "2026-12-03T02:00:00.000Z", "positive", "2026-12-03 02:10:00")
    _, client, _ = _load(monkeypatch, db, "2026-12-04", stock_ids=(2330, 1101))
    sql, params = client.sql[0]
    assert sql == SENTIMENT_BUCKET_SQL.format(placeholders="?,?")
    plan = [row["detail"] for row in db.execute("EXPLAIN QUERY PLAN " + sql, params).fetchall()]
    assert any(detail.startswith("SEARCH news USING INDEX idx_news_stock_date") for detail in plan), plan
    assert not any(detail.startswith("SCAN news") for detail in plan), plan
