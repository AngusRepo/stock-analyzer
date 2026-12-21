-- R33 monthly auto-promotion read model (SPEC ML-AUTO-PROMO-IMPL §5 P0 / board#837):
-- One row per cohort (PK-only lookup); GCS write-once receipts under
-- r33/auto_promotion/<cohort>/ own the durable evidence, while this table exposes
-- current promotion/degradation/rollback state for Worker/monitoring queries.
-- Additive CREATE TABLE IF NOT EXISTS only (no rebuild, no secondary index).
CREATE TABLE IF NOT EXISTS r33_auto_promotion_v1 (
  cohort_id TEXT NOT NULL PRIMARY KEY CHECK(length(trim(cohort_id)) > 0),
  status TEXT NOT NULL CHECK(status IN (
    'decided',
    'held',
    'dry_run',
    'applying',
    'applied_unverified',
    'verified',
    'rolling_back',
    'rolled_back',
    'rollback_failed'
  )),
  decision_checksum TEXT CHECK(decision_checksum IS NULL OR length(decision_checksum) = 64),
  packet_checksum TEXT CHECK(packet_checksum IS NULL OR length(packet_checksum) = 64),
  receipt_checksum TEXT CHECK(receipt_checksum IS NULL OR length(receipt_checksum) = 64),
  degradation_status TEXT CHECK(degradation_status IS NULL OR length(trim(degradation_status)) > 0),
  degradation_receipt_checksum TEXT CHECK(degradation_receipt_checksum IS NULL OR length(degradation_receipt_checksum) = 64),
  policy_checksum TEXT CHECK(policy_checksum IS NULL OR length(policy_checksum) = 64),
  hold_reason TEXT CHECK(hold_reason IS NULL OR length(trim(hold_reason)) > 0),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
