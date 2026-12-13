-- Card #651: D1 caps a LIKE/GLOB pattern at 50 bytes (51 bytes -> "LIKE or GLOB pattern too complex", 7500).
-- The floor-marker GLOBs of 0079 (79 bytes) and 0081 (81 bytes) exceed it, so every floor-marker INSERT
-- (the hot-window drain's last statement) aborts on D1. Recreate both triggers under the same names with
-- the same semantics: the fixed prefix is compared with substr(), only the 10-character date is GLOBbed
-- (42 bytes). length() = prefix + 10, so for text the accepted set is exactly the old GLOB's. A malformed or
-- non-increasing marker still raises retention_date_floor_monotonic. Only difference: a BLOB artifact_id
-- (GLOB read it as text; substr(blob)='text' never compares equal) is now rejected; the Worker binds strings.
-- The old triggers abort every marker INSERT on D1, so prod cannot hold a marker written under them.
-- Marker format (learningReleasedDateFloor.ts): 'released-floor:<dataset>:YYYY-MM-DD'.
--   'released-floor:strategy_decision_log:'   = 37 characters -> artifact_id length 47, date at 38
--   'released-floor:price_horizon_labels_v2:' = 39 characters -> artifact_id length 49, date at 40
-- Rollback (Wei go): re-run the 0079 / 0081 CREATE TRIGGER statements after DROP TRIGGER.
DROP TRIGGER IF EXISTS learning_release_floor_marker_v1;
CREATE TRIGGER learning_release_floor_marker_v1
 BEFORE INSERT ON learning_retention_releases_v1
 WHEN NEW.dataset_id='strategy_decision_log:released_floor'
  AND (NOT (length(NEW.artifact_id)=47
      AND substr(NEW.artifact_id,1,37)='released-floor:strategy_decision_log:'
      AND substr(NEW.artifact_id,38) GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]')
   OR EXISTS(SELECT 1 FROM learning_retention_releases_v1
     WHERE dataset_id='strategy_decision_log:released_floor' AND artifact_id>=NEW.artifact_id))
 BEGIN SELECT RAISE(ABORT,'retention_date_floor_monotonic'); END;

DROP TRIGGER IF EXISTS learning_release_floor_marker_price_horizon_v2;
CREATE TRIGGER learning_release_floor_marker_price_horizon_v2
  BEFORE INSERT ON learning_retention_releases_v1
  WHEN NEW.dataset_id='price_horizon_labels_v2:released_floor'
   AND (NOT (length(NEW.artifact_id)=49
       AND substr(NEW.artifact_id,1,39)='released-floor:price_horizon_labels_v2:'
       AND substr(NEW.artifact_id,40) GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]')
    OR EXISTS(SELECT 1 FROM learning_retention_releases_v1
      WHERE dataset_id='price_horizon_labels_v2:released_floor' AND artifact_id>=NEW.artifact_id))
  BEGIN SELECT RAISE(ABORT,'retention_date_floor_monotonic'); END;
