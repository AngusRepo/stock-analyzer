-- HC-D2 MIG-1 (Board #508): audit-json retention (auditJsonArchive.ts) partial index for
-- paper_execution_events. Without pendingIndexMinBlobBytes, every retention run walked the
-- trade_date index below the 90-day cutoff across up to ~213k rows (from 2026-04-29) and read
-- every row's detail_json even after backlog drain.
-- Same design as learning 0069 and ops 0026 (design D5): index holds only rows whose
-- detail_json still exceeds 1 KB and is not yet an R2 pointer, keyed in page/keyset order
-- (trade_date, id). The WHERE clause repeats archiveableWhere(target, 1024) verbatim (SQLite
-- uses a partial index only then) and omits event_type so PAPER_EXECUTION_EVENT_ARCHIVE_TYPES
-- changes never invalidate the index; ledger types stay unarchived per entry filter.
-- Size (2026-12-04 sample: ~72 archivable + ~1 ledger row/day > 1 KB): ~6.5k hot entries +
-- ~1 ledger entry/day (<1 MB total). Applying reads paper_execution_events once (<=213k rows)
-- and deletes nothing.
-- Locked by src/lib/auditJsonPaperPendingIndex.test.ts.
-- Rollback: DROP INDEX IF EXISTS idx_paper_execution_events_audit_json_pending;
CREATE INDEX IF NOT EXISTS idx_paper_execution_events_audit_json_pending
  ON paper_execution_events(trade_date, id)
  WHERE LENGTH(COALESCE(detail_json, '')) > 1024
    AND COALESCE(detail_json, '') NOT LIKE '%"archived_to_r2":true%';
