-- HC-D2 MIG-1 (Board #508): add two targeted OPS_DB indexes to eliminate full-table /
-- all-stage scans in audit-json funnel retention and R33 monthly calibration.
--
-- 1) idx_canonical_run_heads_run_id on canonical_run_heads(run_id):
--    Reader: worker/src/lib/auditJsonArchive.ts:383-416 (screener_funnel_items &
--    canonical_screener_funnel_items EXISTS/NOT EXISTS WHERE h.run_id = ...).
--    Before: canonical_run_heads had only PK(logical_run_key) (<=96 rows), causing a
--    full table scan per checked funnel row.
--    Size & apply cost: <=96 entries (<16 KB), reads <=96 rows on apply.
--
-- 2) idx_screener_funnel_items_final_selection_date on screener_funnel_items(date)
--    WHERE stage='final_selection' (design D1 partial index):
--    Reader: ml-controller/services/r33_calibration_job.py:24-28 (load_l2_pool).
--    Before: SEARCH i USING INDEX idx_screener_funnel_items_date_id (date>? AND date<?)
--    plus USE TEMP B-TREE FOR LAST 2 TERMS OF ORDER BY — scanned all stages (~6,073 rows/day)
--    to keep only final_selection (~655 rows/day, 12/04 sample).
--    Size & apply cost: <=140k entries (~25 B each, <=4 MB vs 70-100 MB for full-table
--    (stage, date, run_id)); +~655 index writes/night. Applying reads screener_funnel_items
--    stage/date columns once (<=1.26M rows; never touches evidence overflow pages).
--
-- Locked by src/lib/opsRunHeadFinalSelectionIndex.test.ts.
-- Rollback:
--   DROP INDEX IF EXISTS idx_canonical_run_heads_run_id;
--   DROP INDEX IF EXISTS idx_screener_funnel_items_final_selection_date;
CREATE INDEX IF NOT EXISTS idx_canonical_run_heads_run_id ON canonical_run_heads(run_id);
CREATE INDEX IF NOT EXISTS idx_screener_funnel_items_final_selection_date
  ON screener_funnel_items(date) WHERE stage='final_selection';
