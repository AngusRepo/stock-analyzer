-- Card #631 PR-1 (d1-retention-batch): paper migration 0015.
-- 1. paper_retention_releases_v1 with immutable triggers (mirror of ops_retention_releases_v1).
-- 2. P-1 partial indexes for pending_buy_items (watch_points_json, debate_turns_json) and
--    pending_buy_filter_audit (details_json, Wei W-4), matching auditJsonArchive.ts WHERE verbatim.
-- 3. P-2 trade_date index on paper_decision_attribution so candidate scan avoids full table SCAN.

CREATE TABLE IF NOT EXISTS paper_retention_releases_v1 (
  artifact_id TEXT PRIMARY KEY,
  checksum TEXT NOT NULL,
  dataset_id TEXT NOT NULL,
  row_count INTEGER NOT NULL CHECK(row_count > 0 AND row_count <= 250),
  released_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_paper_release_dataset_v1
  ON paper_retention_releases_v1(dataset_id, artifact_id, released_at);
CREATE TRIGGER IF NOT EXISTS paper_retention_releases_v1_immutable_update
  BEFORE UPDATE ON paper_retention_releases_v1 BEGIN SELECT RAISE(ABORT,'retention_release_immutable'); END;
CREATE TRIGGER IF NOT EXISTS paper_retention_releases_v1_immutable_delete
  BEFORE DELETE ON paper_retention_releases_v1 BEGIN SELECT RAISE(ABORT,'retention_release_immutable'); END;
CREATE TRIGGER IF NOT EXISTS paper_retention_releases_v1_immutable_replace
  BEFORE INSERT ON paper_retention_releases_v1 WHEN EXISTS(SELECT 1 FROM paper_retention_releases_v1 WHERE artifact_id=NEW.artifact_id)
  BEGIN SELECT RAISE(ABORT,'retention_release_immutable'); END;

-- P-1: pending_buy_items archiveable JSON rows (>1024 bytes and not yet archived_to_r2 pointer).
CREATE INDEX IF NOT EXISTS idx_pending_buy_items_json_pending
  ON pending_buy_items(created_at, id)
  WHERE (
      LENGTH(COALESCE(watch_points_json, '')) > 1024
      AND COALESCE(watch_points_json, '') NOT LIKE '%"archived_to_r2":true%'
    ) OR (
      LENGTH(COALESCE(debate_turns_json, '')) > 1024
      AND COALESCE(debate_turns_json, '') NOT LIKE '%"archived_to_r2":true%'
    );

-- P-1 (Wei W-4): pending_buy_filter_audit details_json archiveable rows (>1024 bytes, not yet pointer).
CREATE INDEX IF NOT EXISTS idx_pending_buy_filter_audit_json_pending
  ON pending_buy_filter_audit(created_at, id)
  WHERE (
      LENGTH(COALESCE(details_json, '')) > 1024
      AND COALESCE(details_json, '') NOT LIKE '%"archived_to_r2":true%'
    );

-- P-2: paper_decision_attribution trade_date index for bounded hot-window candidate scan.
CREATE INDEX IF NOT EXISTS idx_paper_decision_attribution_trade_date
  ON paper_decision_attribution(trade_date, id);

-- P-2: pending_buy_items created_at index for bounded hot-window candidate scan (guarded by parent run trade_date).
CREATE INDEX IF NOT EXISTS idx_pending_buy_items_created_at
  ON pending_buy_items(created_at, id);
