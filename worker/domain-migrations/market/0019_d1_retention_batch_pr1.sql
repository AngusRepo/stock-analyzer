-- Card #631 PR-1 (d1-retention-batch): market migration 0019.
-- 1. MK-6a: date-leading UNIQUE index on canonical_futures_daily for bounded candidate scans.
-- 2. C-8: released-date floor index & monotonic triggers on market_retention_releases_v1 +
--    BEFORE INSERT / BEFORE UPDATE OF date writer-guard triggers on all 8 MK-6a tables
--    (including W-1 sector_flow_stocks and W-2 split floor for tw_business_indicators).
--    No marker = NULL subquery = zero behavioral impact until a dataset drains.

CREATE UNIQUE INDEX IF NOT EXISTS idx_canonical_futures_date_key
  ON canonical_futures_daily(date, symbol, contract_month, session, source);

CREATE INDEX IF NOT EXISTS idx_market_release_dataset_v1
  ON market_retention_releases_v1(dataset_id, artifact_id, released_at);

-- Monotonic floor marker trigger (mirrors learning 0079).
-- Marker format: dataset_id = '<dataset>:released_floor',
-- artifact_id = 'released-floor:<dataset>:YYYY-MM-DD'.
CREATE TRIGGER IF NOT EXISTS market_release_floor_marker_v1
  BEFORE INSERT ON market_retention_releases_v1
  WHEN NEW.dataset_id LIKE '%:released_floor'
   AND (NEW.artifact_id NOT GLOB ('released-floor:' || substr(NEW.dataset_id, 1, length(NEW.dataset_id) - 15) || ':[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]')
    OR EXISTS(SELECT 1 FROM market_retention_releases_v1
      WHERE dataset_id=NEW.dataset_id AND artifact_id>=NEW.artifact_id))
  BEGIN SELECT RAISE(ABORT,'retention_date_floor_monotonic'); END;

CREATE TRIGGER IF NOT EXISTS canonical_broker_rank_daily_released_date_insert_v1
  BEFORE INSERT ON canonical_broker_rank_daily
  WHEN NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='canonical_broker_rank_daily:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;
CREATE TRIGGER IF NOT EXISTS canonical_broker_rank_daily_released_date_update_v1
  BEFORE UPDATE OF date ON canonical_broker_rank_daily
  WHEN NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='canonical_broker_rank_daily:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;

CREATE TRIGGER IF NOT EXISTS stock_theme_features_released_date_insert_v1
  BEFORE INSERT ON stock_theme_features
  WHEN NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='stock_theme_features:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;
CREATE TRIGGER IF NOT EXISTS stock_theme_features_released_date_update_v1
  BEFORE UPDATE OF date ON stock_theme_features
  WHEN NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='stock_theme_features:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;

CREATE TRIGGER IF NOT EXISTS theme_signals_released_date_insert_v1
  BEFORE INSERT ON theme_signals
  WHEN NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='theme_signals:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;
CREATE TRIGGER IF NOT EXISTS theme_signals_released_date_update_v1
  BEFORE UPDATE OF date ON theme_signals
  WHEN NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='theme_signals:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;

CREATE TRIGGER IF NOT EXISTS sector_flow_released_date_insert_v1
  BEFORE INSERT ON sector_flow
  WHEN NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='sector_flow:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;
CREATE TRIGGER IF NOT EXISTS sector_flow_released_date_update_v1
  BEFORE UPDATE OF date ON sector_flow
  WHEN NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='sector_flow:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;

CREATE TRIGGER IF NOT EXISTS sector_flow_stocks_released_date_insert_v1
  BEFORE INSERT ON sector_flow_stocks
  WHEN NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='sector_flow_stocks:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;
CREATE TRIGGER IF NOT EXISTS sector_flow_stocks_released_date_update_v1
  BEFORE UPDATE OF date ON sector_flow_stocks
  WHEN NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='sector_flow_stocks:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;

-- W-2: canonical_regime_context_daily has separate 90-session (default) and 250-session (tw_business_indicators) floors.
CREATE TRIGGER IF NOT EXISTS canonical_regime_context_daily_released_date_insert_v1
  BEFORE INSERT ON canonical_regime_context_daily
  WHEN NEW.dataset <> 'tw_business_indicators'
   AND NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='canonical_regime_context_daily:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;
CREATE TRIGGER IF NOT EXISTS canonical_regime_context_daily_released_date_update_v1
  BEFORE UPDATE OF date ON canonical_regime_context_daily
  WHEN NEW.dataset <> 'tw_business_indicators'
   AND NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='canonical_regime_context_daily:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;
CREATE TRIGGER IF NOT EXISTS canonical_regime_context_biz_released_date_insert_v1
  BEFORE INSERT ON canonical_regime_context_daily
  WHEN NEW.dataset = 'tw_business_indicators'
   AND NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='canonical_regime_context_tw_business_indicators:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;
CREATE TRIGGER IF NOT EXISTS canonical_regime_context_biz_released_date_update_v1
  BEFORE UPDATE OF date ON canonical_regime_context_daily
  WHEN NEW.dataset = 'tw_business_indicators'
   AND NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='canonical_regime_context_tw_business_indicators:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;

CREATE TRIGGER IF NOT EXISTS canonical_institutional_amount_daily_released_date_insert_v1
  BEFORE INSERT ON canonical_institutional_amount_daily
  WHEN NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='canonical_institutional_amount_daily:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;
CREATE TRIGGER IF NOT EXISTS canonical_institutional_amount_daily_released_date_update_v1
  BEFORE UPDATE OF date ON canonical_institutional_amount_daily
  WHEN NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='canonical_institutional_amount_daily:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;

CREATE TRIGGER IF NOT EXISTS canonical_futures_daily_released_date_insert_v1
  BEFORE INSERT ON canonical_futures_daily
  WHEN NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='canonical_futures_daily:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;
CREATE TRIGGER IF NOT EXISTS canonical_futures_daily_released_date_update_v1
  BEFORE UPDATE OF date ON canonical_futures_daily
  WHEN NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1
    WHERE dataset_id='canonical_futures_daily:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_market_released_date'); END;
