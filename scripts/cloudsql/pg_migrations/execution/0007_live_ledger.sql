-- pg-migrate: kind=additive
-- Paired with worker/domain-migrations/execution/0007_live_ledger.sql
-- R18 / NEW-H1g: Live ledger, separate from every Paper table.

CREATE TABLE IF NOT EXISTS "execution"."live_cash_flows_v1" (
  "flow_id" TEXT PRIMARY KEY CHECK (char_length("flow_id") BETWEEN 1 AND 128),
  "account_scope" TEXT NOT NULL CHECK ("account_scope" LIKE 'live:sinopac:%'),
  "flow_date" TEXT NOT NULL CHECK ("flow_date" ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'),
  "kind" TEXT NOT NULL CHECK ("kind" IN ('deposit', 'withdrawal', 'cash_dividend', 'commission_rebate')),
  "amount" DOUBLE PRECISION NOT NULL CHECK ("amount" = TRUNC("amount")),
  "source" TEXT NOT NULL CHECK ("source" IN ('wei_manual', 'broker_statement')),
  "evidence_sha256" TEXT NOT NULL CHECK (char_length("evidence_sha256") = 64),
  "recorded_at" TEXT NOT NULL,
  CHECK (
    ("kind" = 'deposit' AND "amount" > 0)
    OR ("kind" = 'withdrawal' AND "amount" < 0)
    OR ("kind" IN ('cash_dividend', 'commission_rebate') AND "amount" > 0)
  )
);

CREATE INDEX IF NOT EXISTS "idx_live_cash_flows_date"
  ON "execution"."live_cash_flows_v1" ("account_scope", "flow_date");

CREATE OR REPLACE FUNCTION "execution"."trg_live_cash_flows_v1_immutable"()
RETURNS TRIGGER
LANGUAGE plpgsql
SET search_path = execution, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'live_cash_flow_immutable' USING ERRCODE = 'P0001';
END;
$$;

DROP TRIGGER IF EXISTS "live_cash_flows_v1_no_update" ON "execution"."live_cash_flows_v1";
CREATE TRIGGER "live_cash_flows_v1_no_update"
BEFORE UPDATE ON "execution"."live_cash_flows_v1"
FOR EACH ROW
EXECUTE FUNCTION "execution"."trg_live_cash_flows_v1_immutable"();

DROP TRIGGER IF EXISTS "live_cash_flows_v1_no_delete" ON "execution"."live_cash_flows_v1";
CREATE TRIGGER "live_cash_flows_v1_no_delete"
BEFORE DELETE ON "execution"."live_cash_flows_v1"
FOR EACH ROW
EXECUTE FUNCTION "execution"."trg_live_cash_flows_v1_immutable"();

CREATE TABLE IF NOT EXISTS "execution"."live_daily_snapshots_v1" (
  "account_scope" TEXT NOT NULL CHECK ("account_scope" LIKE 'live:sinopac:%'),
  "business_date" TEXT NOT NULL CHECK ("business_date" ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'),
  "observation_sha256" TEXT NOT NULL CHECK (char_length("observation_sha256") = 64),
  "cash" DOUBLE PRECISION NOT NULL,
  "unsettled_net" DOUBLE PRECISION NOT NULL,
  "positions_value" DOUBLE PRECISION NOT NULL CHECK ("positions_value" >= 0),
  "nav" DOUBLE PRECISION NOT NULL CHECK ("nav" >= 0),
  "net_external_flow" DOUBLE PRECISION NOT NULL,
  "return_index" DOUBLE PRECISION NOT NULL CHECK ("return_index" > 0),
  "peak_return_index" DOUBLE PRECISION NOT NULL CHECK ("peak_return_index" >= "return_index"),
  "drawdown" DOUBLE PRECISION NOT NULL CHECK ("drawdown" <= 0),
  "marks_json" TEXT NOT NULL,
  "payload_sha256" TEXT NOT NULL CHECK (char_length("payload_sha256") = 64),
  "created_at" TEXT NOT NULL,
  PRIMARY KEY ("account_scope", "business_date")
);

CREATE OR REPLACE FUNCTION "execution"."trg_live_daily_snapshots_v1_immutable"()
RETURNS TRIGGER
LANGUAGE plpgsql
SET search_path = execution, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION 'live_daily_snapshot_immutable' USING ERRCODE = 'P0001';
END;
$$;

DROP TRIGGER IF EXISTS "live_daily_snapshots_v1_no_update" ON "execution"."live_daily_snapshots_v1";
CREATE TRIGGER "live_daily_snapshots_v1_no_update"
BEFORE UPDATE ON "execution"."live_daily_snapshots_v1"
FOR EACH ROW
EXECUTE FUNCTION "execution"."trg_live_daily_snapshots_v1_immutable"();

DROP TRIGGER IF EXISTS "live_daily_snapshots_v1_no_delete" ON "execution"."live_daily_snapshots_v1";
CREATE TRIGGER "live_daily_snapshots_v1_no_delete"
BEFORE DELETE ON "execution"."live_daily_snapshots_v1"
FOR EACH ROW
EXECUTE FUNCTION "execution"."trg_live_daily_snapshots_v1_immutable"();

-- PG 的 TRUNCATE 不會觸發逐列 DELETE trigger，要另外擋。
DROP TRIGGER IF EXISTS "live_cash_flows_v1_no_truncate" ON "execution"."live_cash_flows_v1";
CREATE TRIGGER "live_cash_flows_v1_no_truncate"
BEFORE TRUNCATE ON "execution"."live_cash_flows_v1"
FOR EACH STATEMENT
EXECUTE FUNCTION "execution"."trg_live_cash_flows_v1_immutable"();

-- PG 的 TRUNCATE 不會觸發逐列 DELETE trigger，要另外擋。
DROP TRIGGER IF EXISTS "live_daily_snapshots_v1_no_truncate" ON "execution"."live_daily_snapshots_v1";
CREATE TRIGGER "live_daily_snapshots_v1_no_truncate"
BEFORE TRUNCATE ON "execution"."live_daily_snapshots_v1"
FOR EACH STATEMENT
EXECUTE FUNCTION "execution"."trg_live_daily_snapshots_v1_immutable"();
