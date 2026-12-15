-- Card #238 (S12 P6a): Drop retired S12 structure batch tables in ops-db.
-- Wei 2026-12-14 AQ: "現在就做" (remove Worker deploy guard and drop P6a tables in one PR).
-- Evidence (2026-12-14 audit @ 6827ac46):
--   - Zero runtime readers/writers across worker/src, ml-controller, retention, and monitoring.
--   - s12_structure_batch_shards (116 rows) and s12_structure_batch_runs (9 rows) last written 2026-08-04.
--   - Drop child table (s12_structure_batch_shards, FK -> runs) before parent (s12_structure_batch_runs).
-- Rollback: restore DDL + rows from the pre-drop backup rollback.sql (SPEC section 5) before any revert.

DROP TABLE IF EXISTS s12_structure_batch_shards;
DROP TABLE IF EXISTS s12_structure_batch_runs;
