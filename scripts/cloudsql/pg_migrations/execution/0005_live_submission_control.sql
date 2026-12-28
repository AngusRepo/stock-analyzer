-- pg-migrate: kind=additive
-- Paired with worker/domain-migrations/execution/0005_live_submission_control.sql
-- R17: append-only Live submission control (one-click pause, Wei-scoped resume).
-- The latest row decides. A missing, broken or unreadable chain means paused.
-- Pausing stops new Live buy and sell orders; submitted broker orders keep
-- reconciling and positions are not touched (Wei D-7). Paper books untouched.

CREATE TABLE IF NOT EXISTS "execution"."live_submission_control_v1" (
  "sequence" BIGINT PRIMARY KEY CHECK ("sequence" >= 1),
  "action" TEXT NOT NULL CHECK ("action" IN ('pause', 'resume')),
  "request_id" TEXT NOT NULL UNIQUE CHECK (char_length("request_id") BETWEEN 1 AND 128),
  "actor" TEXT NOT NULL CHECK (char_length("actor") BETWEEN 1 AND 160),
  "reason" TEXT NOT NULL CHECK (char_length("reason") BETWEEN 1 AND 500),
  "approval_scope" TEXT,
  "approval_expires_at" TEXT,
  "gate_receipt_sha256" TEXT,
  "created_at" TEXT NOT NULL,
  "previous_sha256" TEXT NOT NULL CHECK (char_length("previous_sha256") = 64),
  "row_sha256" TEXT NOT NULL UNIQUE CHECK (char_length("row_sha256") = 64),
  CHECK (
    ("action" = 'pause'
      AND "approval_scope" IS NULL
      AND "approval_expires_at" IS NULL
      AND "gate_receipt_sha256" IS NULL)
    OR ("action" = 'resume'
      AND "approval_scope" IS NOT NULL AND char_length("approval_scope") > 0
      AND "approval_expires_at" IS NOT NULL AND char_length("approval_expires_at") > 0
      AND "gate_receipt_sha256" IS NOT NULL AND char_length("gate_receipt_sha256") = 64)
  )
);

CREATE OR REPLACE FUNCTION "execution"."trg_live_submission_control_v1_immutable"()
RETURNS TRIGGER
LANGUAGE plpgsql
SET search_path = execution, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'live_submission_control_immutable' USING ERRCODE = 'P0001';
END;
$$;

DROP TRIGGER IF EXISTS "live_submission_control_v1_no_update" ON "execution"."live_submission_control_v1";
CREATE TRIGGER "live_submission_control_v1_no_update"
BEFORE UPDATE ON "execution"."live_submission_control_v1"
FOR EACH ROW
EXECUTE FUNCTION "execution"."trg_live_submission_control_v1_immutable"();

DROP TRIGGER IF EXISTS "live_submission_control_v1_no_delete" ON "execution"."live_submission_control_v1";
CREATE TRIGGER "live_submission_control_v1_no_delete"
BEFORE DELETE ON "execution"."live_submission_control_v1"
FOR EACH ROW
EXECUTE FUNCTION "execution"."trg_live_submission_control_v1_immutable"();

CREATE OR REPLACE FUNCTION "execution"."trg_live_submission_control_v1_append_only"()
RETURNS TRIGGER
LANGUAGE plpgsql
SET search_path = execution, pg_temp
AS $$
DECLARE
  v_max_seq BIGINT;
  v_prev_sha TEXT;
BEGIN
  SELECT MAX("sequence") INTO v_max_seq FROM "execution"."live_submission_control_v1";
  SELECT "row_sha256" INTO v_prev_sha
    FROM "execution"."live_submission_control_v1"
    ORDER BY "sequence" DESC
    LIMIT 1;

  IF NEW."sequence" IS DISTINCT FROM COALESCE(v_max_seq, 0) + 1
     OR NEW."previous_sha256" IS DISTINCT FROM COALESCE(
          v_prev_sha,
          '0000000000000000000000000000000000000000000000000000000000000000'
        )
  THEN
    RAISE EXCEPTION 'live_submission_control_chain_conflict' USING ERRCODE = 'P0001';
  END IF;
  RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS "live_submission_control_v1_append_only" ON "execution"."live_submission_control_v1";
CREATE TRIGGER "live_submission_control_v1_append_only"
BEFORE INSERT ON "execution"."live_submission_control_v1"
FOR EACH ROW
EXECUTE FUNCTION "execution"."trg_live_submission_control_v1_append_only"();

-- Live starts paused. row_sha256 = sha256(canonical JSON of every other column).
INSERT INTO "execution"."live_submission_control_v1"
  ("sequence", "action", "request_id", "actor", "reason", "approval_scope", "approval_expires_at",
   "gate_receipt_sha256", "created_at", "previous_sha256", "row_sha256")
SELECT 1, 'pause', 'initial_seed', 'migration:0005', 'live_submission_closed_until_r4_gate_resume',
  NULL, NULL, NULL, '1970-01-01T00:00:00+00:00',
  '0000000000000000000000000000000000000000000000000000000000000000',
  'e68bdd3b291c7771b50e3e2c9892002d0ef4fb98c9c69f1b67b012a90e1ec9dd'
WHERE NOT EXISTS (SELECT 1 FROM "execution"."live_submission_control_v1");

-- PG 的 TRUNCATE 不會觸發逐列 DELETE trigger，要另外擋。
DROP TRIGGER IF EXISTS "live_submission_control_v1_no_truncate" ON "execution"."live_submission_control_v1";
CREATE TRIGGER "live_submission_control_v1_no_truncate"
BEFORE TRUNCATE ON "execution"."live_submission_control_v1"
FOR EACH STATEMENT
EXECUTE FUNCTION "execution"."trg_live_submission_control_v1_immutable"();
