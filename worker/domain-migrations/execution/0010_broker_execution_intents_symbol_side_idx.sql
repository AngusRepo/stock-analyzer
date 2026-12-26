-- PR #913 r5 (SA 12/26): Add (symbol, side) index on broker_execution_intents so
-- per-symbol system execution ledger queries (WHERE i.symbol = ?) use an index seek
-- instead of a full-table SCAN on broker_execution_intents.
CREATE INDEX IF NOT EXISTS idx_broker_execution_intents_symbol_side
ON broker_execution_intents(symbol, side);
