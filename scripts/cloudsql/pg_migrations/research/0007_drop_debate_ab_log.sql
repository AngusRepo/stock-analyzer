-- pg-migrate: kind=destructive
-- pg-migrate: tx=on
-- Card #756 (PR-C): paired PostgreSQL 16 DROP migration for research/0007_drop_debate_ab_log.sql.
-- Apply order per Cloud SQL Q4 contract (destructive): D1 first, then PG.
DROP INDEX IF EXISTS "research"."idx_debate_ab_date";
DROP INDEX IF EXISTS "research"."idx_debate_ab_model";
DROP INDEX IF EXISTS "research"."idx_debate_ab_symbol";
DROP TABLE IF EXISTS "research"."debate_ab_log";
