-- pg-migrate: kind=additive
-- Paired with worker/domain-migrations/execution/0008_live_intake_orders.sql
-- R21: one row per Paper order the Live path has seen; conversion immutable, status advances monotonically.

CREATE TABLE IF NOT EXISTS "execution"."live_intake_orders_v1" (
  "paper_order_ref" TEXT PRIMARY KEY CHECK (char_length("paper_order_ref") BETWEEN 1 AND 200),
  "trade_date" TEXT NOT NULL,
  "symbol" TEXT NOT NULL,
  "side" TEXT NOT NULL CHECK ("side" IN ('buy', 'sell')),
  "paper_shares" BIGINT NOT NULL CHECK ("paper_shares" > 0),
  "live_shares" BIGINT NOT NULL CHECK ("live_shares" >= 0),
  "idempotency_key" TEXT UNIQUE,
  "conversion_json" TEXT NOT NULL,
  "conversion_sha256" TEXT NOT NULL CHECK (char_length("conversion_sha256") = 64),
  "status" TEXT NOT NULL CHECK ("status" IN ('RECEIVED', 'SKIPPED', 'BLOCKED', 'DEFERRED', 'RELAYED', 'UNKNOWN')),
  "status_reason" TEXT,
  "sent_on" TEXT,
  "writer" TEXT NOT NULL CHECK ("writer" = 'live_intake'),
  "created_at" TEXT NOT NULL,
  "updated_at" TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS "idx_live_intake_orders_day"
  ON "execution"."live_intake_orders_v1" ("trade_date", "status");

CREATE INDEX IF NOT EXISTS "idx_live_intake_orders_status"
  ON "execution"."live_intake_orders_v1" ("status");

CREATE INDEX IF NOT EXISTS "idx_live_intake_orders_symbol"
  ON "execution"."live_intake_orders_v1" ("symbol");

CREATE INDEX IF NOT EXISTS "idx_live_intake_orders_sent_on"
  ON "execution"."live_intake_orders_v1" ("sent_on");

CREATE OR REPLACE FUNCTION "execution"."trg_live_intake_orders_v1_no_delete"()
RETURNS TRIGGER
LANGUAGE plpgsql
SET search_path = execution, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'live_intake_order_immutable' USING ERRCODE = 'P0001';
END;
$$;

DROP TRIGGER IF EXISTS "live_intake_orders_v1_no_delete" ON "execution"."live_intake_orders_v1";
CREATE TRIGGER "live_intake_orders_v1_no_delete"
BEFORE DELETE ON "execution"."live_intake_orders_v1"
FOR EACH ROW
EXECUTE FUNCTION "execution"."trg_live_intake_orders_v1_no_delete"();

CREATE OR REPLACE FUNCTION "execution"."trg_live_intake_orders_v1_conversion_immutable"()
RETURNS TRIGGER
LANGUAGE plpgsql
SET search_path = execution, pg_temp
AS $$
BEGIN
  IF NEW."paper_order_ref" IS DISTINCT FROM OLD."paper_order_ref"
     OR NEW."trade_date" IS DISTINCT FROM OLD."trade_date"
     OR NEW."symbol" IS DISTINCT FROM OLD."symbol"
     OR NEW."side" IS DISTINCT FROM OLD."side"
     OR NEW."paper_shares" IS DISTINCT FROM OLD."paper_shares"
     OR NEW."live_shares" IS DISTINCT FROM OLD."live_shares"
     OR NEW."conversion_json" IS DISTINCT FROM OLD."conversion_json"
     OR NEW."conversion_sha256" IS DISTINCT FROM OLD."conversion_sha256"
     OR NEW."writer" IS DISTINCT FROM OLD."writer"
     OR NEW."created_at" IS DISTINCT FROM OLD."created_at"
     OR (OLD."idempotency_key" IS NOT NULL
         AND (NEW."idempotency_key" IS NULL OR NEW."idempotency_key" IS DISTINCT FROM OLD."idempotency_key"))
     OR OLD."status" IN ('SKIPPED', 'BLOCKED', 'RELAYED')
     OR (OLD."status" = 'UNKNOWN'
         AND NEW."status" NOT IN ('UNKNOWN', 'RELAYED', 'BLOCKED')
         AND NOT (NEW."status" = 'DEFERRED' AND OLD."side" = 'sell'))
  THEN
    RAISE EXCEPTION 'live_intake_order_immutable' USING ERRCODE = 'P0001';
  END IF;
  RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS "live_intake_orders_v1_conversion_immutable" ON "execution"."live_intake_orders_v1";
CREATE TRIGGER "live_intake_orders_v1_conversion_immutable"
BEFORE UPDATE ON "execution"."live_intake_orders_v1"
FOR EACH ROW
EXECUTE FUNCTION "execution"."trg_live_intake_orders_v1_conversion_immutable"();

-- PG 的 TRUNCATE 不會觸發逐列 DELETE trigger，要另外擋。
DROP TRIGGER IF EXISTS "live_intake_orders_v1_no_truncate" ON "execution"."live_intake_orders_v1";
CREATE TRIGGER "live_intake_orders_v1_no_truncate"
BEFORE TRUNCATE ON "execution"."live_intake_orders_v1"
FOR EACH STATEMENT
EXECUTE FUNCTION "execution"."trg_live_intake_orders_v1_no_delete"();
