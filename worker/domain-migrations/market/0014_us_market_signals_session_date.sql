-- US-DATE-ALIGN (Wei B): us_market_signals.date has two meanings. Rows up to 2026-03-26 (the
-- 2026-04-10 backfill) are keyed by the US trading date; rows from 2026-03-28 (usLeading.ts) are
-- keyed by the TW pre-open date and hold the previous US session. A same-date join therefore
-- shifts the pre-2026-03-27 history by one session (look-ahead) against the live rows.
-- These columns record what each row actually holds, so readers join as of the US session:
--   us_session_date  US trading date of the quotes (YYYY-MM-DD, UTC date of the Yahoo bar).
--   available_at     When this system had the values (ISO-8601 UTC): the producer's fetch time,
--                    or created_at for rows written before this column existed.
--   source_times     JSON of the producer's per-symbol observation times (NULL when unknown).
-- Additive and nullable: the old Worker keeps writing (new columns stay NULL) and old readers are
-- unaffected. Order (controller CD has no migration gate): apply 0014, run
-- tools/d1/backfill_us_session_date.py (a prod write; Wei go), then merge/deploy the controller whose
-- payload_builder selects these columns (`no such column` otherwise), and only then the Worker whose
-- usLeading.ts INSERT names them; rerun the backfill after that Worker is live.
-- Size: ~1,000 rows x ~70 B; +~250 rows a year. The index holds ~1,000 short entries.
-- Not applied by this change: apply with the normal market migration flow after review.
-- Rollback: DROP INDEX IF EXISTS idx_us_market_signals_session; the columns stay (unused, NULL-safe).
ALTER TABLE us_market_signals ADD COLUMN us_session_date TEXT;
ALTER TABLE us_market_signals ADD COLUMN available_at TEXT;
ALTER TABLE us_market_signals ADD COLUMN source_times TEXT;
CREATE INDEX IF NOT EXISTS idx_us_market_signals_session
 ON us_market_signals(us_session_date, available_at);
