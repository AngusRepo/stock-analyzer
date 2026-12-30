-- pg-migrate: kind=destructive
-- pg-migrate: tx=on
-- Card #756 (PR-C): paired PostgreSQL 16 DROP migration for paper/0018_drop_debate_memory.sql.
-- Apply order per Cloud SQL Q4 contract (destructive): D1 first, then PG.
DROP INDEX IF EXISTS "paper"."idx_debate_memory_sym_date";
DROP INDEX IF EXISTS "paper"."idx_debate_memory_date";
DROP TABLE IF EXISTS "paper"."debate_memory";
