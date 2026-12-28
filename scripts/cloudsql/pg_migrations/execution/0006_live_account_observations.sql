-- pg-migrate: kind=additive
-- Paired with worker/domain-migrations/execution/0006_live_account_observations.sql
-- Live account source observations; never reuse Paper cash, positions or NAV.

CREATE TABLE IF NOT EXISTS "execution"."live_account_observations_v1" (
  "account_scope" TEXT NOT NULL CHECK ("account_scope" LIKE 'live:sinopac:%'),
  "request_id" TEXT NOT NULL,
  "observed_at" TEXT NOT NULL,
  "sha256" TEXT NOT NULL,
  "payload_json" TEXT NOT NULL,
  PRIMARY KEY ("account_scope", "request_id")
);

CREATE INDEX IF NOT EXISTS "idx_live_account_observations_time"
  ON "execution"."live_account_observations_v1" ("account_scope", "observed_at");

CREATE INDEX IF NOT EXISTS "idx_live_account_observations_observed_at"
  ON "execution"."live_account_observations_v1" ("observed_at");

CREATE OR REPLACE FUNCTION "execution"."trg_live_account_observations_immutable"()
RETURNS TRIGGER
LANGUAGE plpgsql
SET search_path = execution, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'live_account_observation_immutable' USING ERRCODE = 'P0001';
END;
$$;

DROP TRIGGER IF EXISTS "live_account_observations_no_update" ON "execution"."live_account_observations_v1";
CREATE TRIGGER "live_account_observations_no_update"
BEFORE UPDATE ON "execution"."live_account_observations_v1"
FOR EACH ROW
EXECUTE FUNCTION "execution"."trg_live_account_observations_immutable"();

DROP TRIGGER IF EXISTS "live_account_observations_no_delete" ON "execution"."live_account_observations_v1";
CREATE TRIGGER "live_account_observations_no_delete"
BEFORE DELETE ON "execution"."live_account_observations_v1"
FOR EACH ROW
EXECUTE FUNCTION "execution"."trg_live_account_observations_immutable"();

CREATE OR REPLACE FUNCTION "execution"."trg_live_account_observations_no_replace"()
RETURNS TRIGGER
LANGUAGE plpgsql
SET search_path = execution, pg_temp
AS $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM "execution"."live_account_observations_v1"
    WHERE "account_scope" = NEW."account_scope"
      AND "request_id" = NEW."request_id"
      AND ("sha256" IS DISTINCT FROM NEW."sha256"
           OR "payload_json" IS DISTINCT FROM NEW."payload_json"
           OR "observed_at" IS DISTINCT FROM NEW."observed_at")
  ) THEN
    RAISE EXCEPTION 'live_account_observation_conflict' USING ERRCODE = 'P0001';
  END IF;
  RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS "live_account_observations_no_replace" ON "execution"."live_account_observations_v1";
CREATE TRIGGER "live_account_observations_no_replace"
BEFORE INSERT ON "execution"."live_account_observations_v1"
FOR EACH ROW
EXECUTE FUNCTION "execution"."trg_live_account_observations_no_replace"();

-- PG 的 TRUNCATE 不會觸發逐列 DELETE trigger，要另外擋。
DROP TRIGGER IF EXISTS "live_account_observations_v1_no_truncate" ON "execution"."live_account_observations_v1";
CREATE TRIGGER "live_account_observations_v1_no_truncate"
BEFORE TRUNCATE ON "execution"."live_account_observations_v1"
FOR EACH STATEMENT
EXECUTE FUNCTION "execution"."trg_live_account_observations_immutable"();
