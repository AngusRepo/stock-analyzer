-- Card #631 PR-1 (d1-retention-batch): core migration 0010.
-- 1. core_retention_releases_v1 with immutable triggers (mirror of ops_retention_releases_v1).
-- 2. C-1 (Wei W-6) partial index for daily_recommendations JSON/text rewrite-scrub covering
--    alpha_context, alpha_allocation, ml_vote_summary, score_components, watch_points, reason.

CREATE TABLE IF NOT EXISTS core_retention_releases_v1 (
  artifact_id TEXT PRIMARY KEY,
  checksum TEXT NOT NULL,
  dataset_id TEXT NOT NULL,
  row_count INTEGER NOT NULL CHECK(row_count > 0 AND row_count <= 250),
  released_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_core_release_dataset_v1
  ON core_retention_releases_v1(dataset_id, artifact_id, released_at);
CREATE TRIGGER IF NOT EXISTS core_retention_releases_v1_immutable_update
  BEFORE UPDATE ON core_retention_releases_v1 BEGIN SELECT RAISE(ABORT,'retention_release_immutable'); END;
CREATE TRIGGER IF NOT EXISTS core_retention_releases_v1_immutable_delete
  BEFORE DELETE ON core_retention_releases_v1 BEGIN SELECT RAISE(ABORT,'retention_release_immutable'); END;
CREATE TRIGGER IF NOT EXISTS core_retention_releases_v1_immutable_replace
  BEFORE INSERT ON core_retention_releases_v1 WHEN EXISTS(SELECT 1 FROM core_retention_releases_v1 WHERE artifact_id=NEW.artifact_id)
  BEGIN SELECT RAISE(ABORT,'retention_release_immutable'); END;

-- C-1 (Wei W-6): matches auditJsonArchive.ts archiveableWhere verbatim for daily_recommendations.
CREATE INDEX IF NOT EXISTS idx_daily_recommendations_json_pending
  ON daily_recommendations(date, id)
  WHERE (
      LENGTH(COALESCE(alpha_context, '')) > 1024
      AND COALESCE(alpha_context, '') NOT LIKE '%"archived_to_r2":true%'
    ) OR (
      LENGTH(COALESCE(alpha_allocation, '')) > 1024
      AND COALESCE(alpha_allocation, '') NOT LIKE '%"archived_to_r2":true%'
    ) OR (
      LENGTH(COALESCE(ml_vote_summary, '')) > 1024
      AND COALESCE(ml_vote_summary, '') NOT LIKE '%"archived_to_r2":true%'
    ) OR (
      LENGTH(COALESCE(score_components, '')) > 1024
      AND COALESCE(score_components, '') NOT LIKE '%"archived_to_r2":true%'
    ) OR (
      LENGTH(COALESCE(watch_points, '')) > 1024
      AND COALESCE(watch_points, '') NOT LIKE '%"archived_to_r2":true%'
    ) OR (
      LENGTH(COALESCE(reason, '')) > 1024
      AND COALESCE(reason, '') NOT LIKE '%"archived_to_r2":true%'
    );
