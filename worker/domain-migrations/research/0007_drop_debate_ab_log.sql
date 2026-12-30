-- Card #756 (PR-C): drop retired LLM debate A/B log table in research domain.
-- Explicit DROP INDEX before DROP TABLE prevents earlier 0002_runtime_owned_tables.sql
-- from classifying as partial under scripts/d1/migrations.py.
DROP INDEX IF EXISTS idx_debate_ab_date;
DROP INDEX IF EXISTS idx_debate_ab_model;
DROP INDEX IF EXISTS idx_debate_ab_symbol;
DROP TABLE IF EXISTS debate_ab_log;
