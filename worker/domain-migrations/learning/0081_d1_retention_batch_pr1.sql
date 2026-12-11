-- Card #631 PR-1 (d1-retention-batch): learning migration 0081.
-- 1. L-5: date-leading UNIQUE index + released-date floor triggers on price_horizon_labels_v2.
-- 2. LH: partial index on settled meta_shadow_decisions + cold stats rollup table
--    meta_shadow_cold_stats_v1 (updated atomically in the same batch as exact delete).

CREATE UNIQUE INDEX IF NOT EXISTS idx_price_horizon_labels_v2_price_date
  ON price_horizon_labels_v2(price_date, stock_id, horizon_days);

CREATE TRIGGER IF NOT EXISTS learning_release_floor_marker_price_horizon_v2
  BEFORE INSERT ON learning_retention_releases_v1
  WHEN NEW.dataset_id='price_horizon_labels_v2:released_floor'
   AND (NEW.artifact_id NOT GLOB 'released-floor:price_horizon_labels_v2:[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'
    OR EXISTS(SELECT 1 FROM learning_retention_releases_v1
      WHERE dataset_id='price_horizon_labels_v2:released_floor' AND artifact_id>=NEW.artifact_id))
  BEGIN SELECT RAISE(ABORT,'retention_date_floor_monotonic'); END;

CREATE TRIGGER IF NOT EXISTS price_horizon_labels_v2_released_date_insert_v1
  BEFORE INSERT ON price_horizon_labels_v2
  WHEN NEW.price_date < (SELECT substr(MAX(artifact_id), -10) FROM learning_retention_releases_v1
    WHERE dataset_id='price_horizon_labels_v2:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_price_horizon_labels_v2_released_date'); END;

CREATE TRIGGER IF NOT EXISTS price_horizon_labels_v2_released_date_update_v1
  BEFORE UPDATE OF price_date ON price_horizon_labels_v2
  WHEN NEW.price_date < (SELECT substr(MAX(artifact_id), -10) FROM learning_retention_releases_v1
    WHERE dataset_id='price_horizon_labels_v2:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_price_horizon_labels_v2_released_date'); END;

-- LH: meta_shadow_decisions settled rows partial index (pending rows have counterfactual_reward IS NULL and stay hot).
CREATE INDEX IF NOT EXISTS idx_meta_shadow_decisions_settled_date
  ON meta_shadow_decisions(business_date, decision_id)
  WHERE counterfactual_reward IS NOT NULL;

-- LH: atomic cold aggregate table for meta_shadow_decisions lifetime research track reads.
CREATE TABLE IF NOT EXISTS meta_shadow_cold_stats_v1 (
  policy_id TEXT PRIMARY KEY,
  archived_samples INTEGER NOT NULL DEFAULT 0 CHECK(archived_samples >= 0),
  reward_count INTEGER NOT NULL DEFAULT 0 CHECK(reward_count >= 0),
  reward_sum REAL NOT NULL DEFAULT 0,
  latest_decision_at TEXT,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
