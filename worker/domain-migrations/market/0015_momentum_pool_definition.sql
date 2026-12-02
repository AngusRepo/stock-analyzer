-- MOMENTUM-POOL-DEF (Wei 10/29, A2 risk Q3): a momentum-zone percentile compares only snapshots of
-- the same candidate-pool definition. screener_momentum_snapshots mixed pools from 25 names
-- (2026-04) to ~744 (2026-10) in one distribution. momentumZone.ts writes MOMENTUM_POOL_DEFINITION
-- on every snapshot and reads history and the current zone only for that definition.
-- Rows written before this column stay NULL and are never read (zone GREEN until 60 comparable
-- rows) unless tools/d1/backfill_momentum_pool_definition.py labels them (prod write, Wei go).
-- Number 0015: 0011/0012 are taken (0011_shareholding_date_index on main; sa/risk-hmm also holds
-- 0011_momentum_pool_definition and 0012_market_regime_factor_packet_revisions unmerged), 0013 is
-- on main and 0014_us_market_signals_session_date is #387/#388 (release/train-20261203).
-- Order: apply before the Worker that reads pool_definition (readCurrentZone fails `no such
-- column` and P6 fails closed otherwise); tools/deploy_worker_with_provenance.mjs probes it.
-- Additive and nullable: the live Worker keeps writing (column stays NULL) and its reads ignore it.
-- Size: 147 rows on 2026-12-02 (+~250 a year); the index holds that many short entries.
-- Not applied by this change: apply with the normal market migration flow after review.
-- Probe/readback (expect pool_definition in the columns and a SEARCH ... idx_momentum_snapshots_pool_date):
--   SELECT name FROM pragma_table_info('screener_momentum_snapshots') WHERE name='pool_definition';
--   EXPLAIN QUERY PLAN SELECT date, zone FROM screener_momentum_snapshots
--    WHERE pool_definition='screener-v2.final-candidates.v1' ORDER BY date DESC LIMIT 1;
-- Rollback: deploy the previous Worker first, then DROP INDEX IF EXISTS idx_momentum_snapshots_pool_date;
-- the column stays (unused, NULL-safe; DROP COLUMN is possible once no Worker writes it).
ALTER TABLE screener_momentum_snapshots ADD COLUMN pool_definition TEXT;
CREATE INDEX IF NOT EXISTS idx_momentum_snapshots_pool_date
  ON screener_momentum_snapshots(pool_definition, date DESC);
