-- HC-D2 MIG-1 (Board #508): drop 7 redundant indexes whose column list and order are identical
-- to each table's UNIQUE sqlite_autoindex_*_1, plus 2 strict prefix duplicates of wider indexes
-- (design D3). MARKET_DB stood at 7.81 GB (78.09%, drain zone) on 2026-12-06; these duplicates
-- consume ~0.12-0.21 GB (design D2; ~4.1-4.6M entries) and add one redundant B-tree write per
-- daily upsert across 4 narrow tables (~8.7k rows/night) with zero planner benefit.
-- Equivalent indexes retained:
--   stock_prices(stock_id, date)            -> sqlite_autoindex_stock_prices_1 (0001:13)
--   technical_indicators(stock_id, date)    -> sqlite_autoindex_technical_indicators_1 (0001:42)
--   financials(stock_id, period)            -> sqlite_autoindex_financials_1 (0001:63)
--   chip_data(symbol, date)                 -> sqlite_autoindex_chip_data_1 (0001:161)
--   monthly_revenue(stock_id, date)         -> sqlite_autoindex_monthly_revenue_1 (0002:46)
--   margin_data(stock_id, date)             -> sqlite_autoindex_margin_data_1 (0002:82)
--   shareholding(stock_id, date)            -> sqlite_autoindex_shareholding_1 (0002:96)
--   sector_flow_stocks(date, theme)         -> prefix of idx_sector_flow_stocks_date_theme_class_net(date, theme, classification, net_amount DESC) (0002:503)
--   canonical_institutional_amount_daily(date DESC, market_segment)
--                                           -> prefix of idx_canonical_institutional_amount_daily_date(date DESC, market_segment, investor) (0002:553)
-- Verified zero INDEXED BY pins across repo; locked by src/lib/indexedByContract.test.ts and
-- src/lib/marketDuplicateIndexDrop.test.ts. LEARNING_DB indexes are untouched.
--
-- Rollback (run one statement at a time; each large table rebuild reads ~1M rows):
--   CREATE INDEX IF NOT EXISTS idx_prices_stock_date ON stock_prices(stock_id, date);
--   CREATE INDEX IF NOT EXISTS idx_ti_stock_date ON technical_indicators(stock_id, date);
--   CREATE INDEX IF NOT EXISTS idx_fin_stock_period ON financials(stock_id, period);
--   CREATE INDEX IF NOT EXISTS idx_chip_symbol_date ON chip_data(symbol, date);
--   CREATE INDEX IF NOT EXISTS idx_monthly_revenue_stock_date ON monthly_revenue(stock_id, date);
--   CREATE INDEX IF NOT EXISTS idx_margin_data_stock_date ON margin_data(stock_id, date);
--   CREATE INDEX IF NOT EXISTS idx_shareholding_stock_date ON shareholding(stock_id, date);
--   CREATE INDEX IF NOT EXISTS idx_sfs_date_theme ON sector_flow_stocks(date, theme);
--   CREATE INDEX IF NOT EXISTS idx_canonical_institutional_amount_date ON canonical_institutional_amount_daily(date DESC, market_segment);

-- Group 1: 7 exact duplicates of UNIQUE sqlite_autoindex_*_1.
DROP INDEX IF EXISTS idx_prices_stock_date;
DROP INDEX IF EXISTS idx_ti_stock_date;
DROP INDEX IF EXISTS idx_fin_stock_period;
DROP INDEX IF EXISTS idx_chip_symbol_date;
DROP INDEX IF EXISTS idx_monthly_revenue_stock_date;
DROP INDEX IF EXISTS idx_margin_data_stock_date;
DROP INDEX IF EXISTS idx_shareholding_stock_date;

-- Group 2 (design D3): 2 strict prefix duplicates of wider indexes with identical sort order.
DROP INDEX IF EXISTS idx_sfs_date_theme;
DROP INDEX IF EXISTS idx_canonical_institutional_amount_date;
