-- Paired with worker/domain-migrations/learning/0087_r33_auto_promotion.sql
-- Additive PostgreSQL 16 migration for learning.r33_auto_promotion_v1 (Cloud SQL S1 Q4 contract / board#837).
-- Matches scripts/cloudsql/build_pg_ddl.py output (with IF NOT EXISTS for idempotent additive apply).
CREATE SEQUENCE IF NOT EXISTS "learning"."r33_auto_promotion_v1_legacy_rowid_seq";
CREATE TABLE IF NOT EXISTS "learning"."r33_auto_promotion_v1" (
  "cohort_id" TEXT NOT NULL,
  "status" TEXT NOT NULL,
  "decision_checksum" TEXT,
  "packet_checksum" TEXT,
  "receipt_checksum" TEXT,
  "degradation_status" TEXT,
  "degradation_receipt_checksum" TEXT,
  "policy_checksum" TEXT,
  "hold_reason" TEXT,
  "created_at" TEXT NOT NULL DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  "updated_at" TEXT NOT NULL DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  "legacy_rowid" BIGINT NOT NULL DEFAULT nextval('"learning"."r33_auto_promotion_v1_legacy_rowid_seq"'),
  CONSTRAINT "r33_auto_promotion_v1_pkey" PRIMARY KEY ("cohort_id"),
  CONSTRAINT "r33_auto_promotion_v1_chk1" CHECK (length(trim(cohort_id)) > 0),
  CONSTRAINT "r33_auto_promotion_v1_chk2" CHECK (status IN ( 'decided', 'held', 'dry_run', 'applying', 'applied_unverified', 'verified', 'rolling_back', 'rolled_back', 'rollback_failed' )),
  CONSTRAINT "r33_auto_promotion_v1_chk3" CHECK (decision_checksum IS NULL OR length(decision_checksum) = 64),
  CONSTRAINT "r33_auto_promotion_v1_chk4" CHECK (packet_checksum IS NULL OR length(packet_checksum) = 64),
  CONSTRAINT "r33_auto_promotion_v1_chk5" CHECK (receipt_checksum IS NULL OR length(receipt_checksum) = 64),
  CONSTRAINT "r33_auto_promotion_v1_chk6" CHECK (degradation_status IS NULL OR length(trim(degradation_status)) > 0),
  CONSTRAINT "r33_auto_promotion_v1_chk7" CHECK (degradation_receipt_checksum IS NULL OR length(degradation_receipt_checksum) = 64),
  CONSTRAINT "r33_auto_promotion_v1_chk8" CHECK (policy_checksum IS NULL OR length(policy_checksum) = 64),
  CONSTRAINT "r33_auto_promotion_v1_chk9" CHECK (hold_reason IS NULL OR length(trim(hold_reason)) > 0)
);
ALTER SEQUENCE "learning"."r33_auto_promotion_v1_legacy_rowid_seq" OWNED BY "learning"."r33_auto_promotion_v1"."legacy_rowid";
CREATE UNIQUE INDEX IF NOT EXISTS "r33_auto_promotion_v1_legacy_rowid_uidx" ON "learning"."r33_auto_promotion_v1" ("legacy_rowid");
