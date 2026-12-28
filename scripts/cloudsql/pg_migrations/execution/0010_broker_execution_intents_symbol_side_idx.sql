-- pg-migrate: kind=additive
-- Paired with worker/domain-migrations/execution/0010_broker_execution_intents_symbol_side_idx.sql
-- Per-symbol system execution ledger lookup index on execution.broker_execution_intents.

CREATE INDEX IF NOT EXISTS "idx_broker_execution_intents_symbol_side"
  ON "execution"."broker_execution_intents" ("symbol", "side");
