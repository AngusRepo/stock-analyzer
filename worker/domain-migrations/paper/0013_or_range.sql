-- OR15 opening range latch per account/session/symbol (ENTRY-BARS-1203). The first complete
-- 09:00-09:14 range is latched; later recomputations may only widen it, and every widening or
-- ignored narrower recomputation is appended to revisions_json (capped at 50 entries).
CREATE TABLE IF NOT EXISTS paper_or_range_v1 (
 account_id INTEGER NOT NULL, trade_date TEXT NOT NULL, symbol TEXT NOT NULL,
 or_high REAL NOT NULL CHECK(or_high>0), or_low REAL NOT NULL CHECK(or_low>0 AND or_low<=or_high),
 source TEXT NOT NULL, latched_ms INTEGER NOT NULL,
 revisions_json TEXT NOT NULL DEFAULT '[]', subscribed_at TEXT,
 PRIMARY KEY(account_id,trade_date,symbol)
);
