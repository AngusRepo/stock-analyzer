-- Card #651: D1 caps a LIKE/GLOB pattern at 50 bytes (51 bytes -> "LIKE or GLOB pattern too complex", 7500).
-- 0019 builds the floor-marker GLOB at run time: 'released-floor:' || <dataset> || ':' || <42-byte date
-- class> = 58 + length(<dataset>) bytes, 69-105 bytes for the nine MK-6a datasets, so every market
-- floor-marker INSERT (the C-8 drain's last statement) aborts on D1. Recreate the trigger under the same
-- name: the 'released-floor:<dataset>:' prefix (length(dataset_id)+1 characters, since dataset_id ends in
-- the 15-character ':released_floor') is compared with substr(), only the 10-character date is GLOBbed
-- (42 bytes), and length() = prefix + 10. The dataset filter LIKE and the monotonic check are unchanged;
-- a malformed or non-increasing marker still raises retention_date_floor_monotonic.
-- Two deliberate differences, neither reachable by the writer (raiseMarketReleasedDateFloorStatement only
-- accepts the nine MARKET_RELEASED_FLOOR_DATASETS names and binds a JS string):
-- 1. 0019 spliced the dataset name into the GLOB pattern, so a name holding a GLOB metacharacter (* ? [ ])
--    was matched as a pattern; it is now compared literally. This cuts both ways: 'a*b' or 'x[0-9]' used to
--    accept other names' markers and no longer do; 'x[y' (a broken class) or a literal 'x[0-9]' used to
--    reject their own marker and now accept it. No MK-6a name contains one.
-- 2. A BLOB artifact_id: GLOB read it as text, but substr(blob)='text' never compares equal, so a BLOB
--    marker is now rejected.
-- Rollback (Wei go): re-run the 0019 CREATE TRIGGER market_release_floor_marker_v1 after DROP TRIGGER.
DROP TRIGGER IF EXISTS market_release_floor_marker_v1;
CREATE TRIGGER market_release_floor_marker_v1
  BEFORE INSERT ON market_retention_releases_v1
  WHEN NEW.dataset_id LIKE '%:released_floor'
   AND (NOT (length(NEW.artifact_id)=length(NEW.dataset_id)+11
       AND substr(NEW.artifact_id,1,length(NEW.dataset_id)+1)
         ='released-floor:' || substr(NEW.dataset_id,1,length(NEW.dataset_id)-15) || ':'
       AND substr(NEW.artifact_id,length(NEW.dataset_id)+2) GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]')
    OR EXISTS(SELECT 1 FROM market_retention_releases_v1
      WHERE dataset_id=NEW.dataset_id AND artifact_id>=NEW.artifact_id))
  BEGIN SELECT RAISE(ABORT,'retention_date_floor_monotonic'); END;
