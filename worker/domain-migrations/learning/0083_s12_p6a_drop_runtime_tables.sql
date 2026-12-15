-- Card #238 (S12 P6a): Drop retired S12 runtime tables & triggers in learning-db.
-- Wei 2026-12-14 AQ: "現在就做" (remove Worker deploy guard and drop P6a tables in one PR).
-- Evidence (2026-12-14 audit @ 6827ac46):
--   - Zero runtime readers/writers across worker/src, ml-controller, retention, and monitoring.
--   - s12_calibration_work_v1 has active=0 (all 9 rows committed; last write 2026-11-28).
--   - s12_formal_ev_decisions last written 2026-08-05 (638 rows); remaining 4 tables have 0 rows.
--   - strategy_spec_registry and P6b tables (s12_replay_*, s12_structure_snapshots, etc.) are untouched.
-- Rollback: restore DDL + rows from the pre-drop backup rollback.sql (SPEC section 5) before any revert.

DROP TRIGGER IF EXISTS s12_calibration_work_identity_v1;
DROP TRIGGER IF EXISTS s12_calibration_work_no_delete_v1;
DROP TRIGGER IF EXISTS s12_calibration_work_no_replace_v1;
DROP TRIGGER IF EXISTS s12_calibration_work_rows_immutable_v1;
DROP TRIGGER IF EXISTS s12_calibration_work_rows_no_replace_v1;
DROP TRIGGER IF EXISTS s12_calibration_work_lifecycle_immutable_v1;
DROP TRIGGER IF EXISTS s12_calibration_work_lifecycle_no_replace_v1;

DROP TABLE IF EXISTS s12_calibration_work_rows_v1;
DROP TABLE IF EXISTS s12_calibration_work_lifecycle_v1;
DROP TABLE IF EXISTS s12_calibration_work_censor_v1;
DROP TABLE IF EXISTS s12_calibration_work_current_v1;
DROP TABLE IF EXISTS s12_calibration_work_v1;
DROP TABLE IF EXISTS s12_formal_ev_decisions;
