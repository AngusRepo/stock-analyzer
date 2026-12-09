-- L-3a (Wei 2026-12-03): strategy_decision_log 45-day hot window, old-date writer guard.
-- The hot-window drain records the released-date floor in the same transaction as each exact delete
-- (retentionSourceRelease.ts, learningReleasedDateFloor.ts) as an immutable marker row in
-- learning_retention_releases_v1: dataset_id 'strategy_decision_log:released_floor',
-- artifact_id 'released-floor:strategy_decision_log:YYYY-MM-DD'. No new table: dataDomainRegistry.ts
-- (table ownership) is a native identity input. The 0050 receipt triggers already forbid UPDATE,
-- DELETE and re-INSERT of a marker; the first trigger here rejects a malformed or lower marker, so
-- MAX(artifact_id) of that dataset is the floor and it only rises.
-- Decision rows dated below the floor were released to R2. Inserts (including INSERT ... ON CONFLICT
-- DO UPDATE upserts) and date rewrites below it abort, so a historical rebuild or repair cannot recreate
-- a released key. Plain UPDATEs of other columns (ref-v2 rowid compaction, audit-json scrub) stay
-- allowed: they only touch rows that are still hot, and the drain re-checks every row before it deletes.
-- No marker = no bound (the subquery is NULL), so applying this before the Worker deploy changes nothing.
-- Cost: one idx_learning_release_dataset_v1 seek per inserted decision row.
-- Rollback (Wei go; markers stay, inert):
--   DROP TRIGGER IF EXISTS learning_release_floor_marker_v1;
--   DROP TRIGGER IF EXISTS strategy_decision_log_released_date_insert_v1;
--   DROP TRIGGER IF EXISTS strategy_decision_log_released_date_update_v1;
CREATE TRIGGER IF NOT EXISTS learning_release_floor_marker_v1
 BEFORE INSERT ON learning_retention_releases_v1
 WHEN NEW.dataset_id='strategy_decision_log:released_floor'
  AND (NEW.artifact_id NOT GLOB 'released-floor:strategy_decision_log:[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'
   OR EXISTS(SELECT 1 FROM learning_retention_releases_v1
     WHERE dataset_id='strategy_decision_log:released_floor' AND artifact_id>=NEW.artifact_id))
 BEGIN SELECT RAISE(ABORT,'retention_date_floor_monotonic'); END;
CREATE TRIGGER IF NOT EXISTS strategy_decision_log_released_date_insert_v1
 BEFORE INSERT ON strategy_decision_log
 WHEN NEW.date < (SELECT substr(MAX(artifact_id),38) FROM learning_retention_releases_v1
   WHERE dataset_id='strategy_decision_log:released_floor')
 BEGIN SELECT RAISE(ABORT,'retention_decision_log_released_date'); END;
CREATE TRIGGER IF NOT EXISTS strategy_decision_log_released_date_update_v1
 BEFORE UPDATE OF date ON strategy_decision_log
 WHEN NEW.date < (SELECT substr(MAX(artifact_id),38) FROM learning_retention_releases_v1
   WHERE dataset_id='strategy_decision_log:released_floor')
 BEGIN SELECT RAISE(ABORT,'retention_decision_log_released_date'); END;
