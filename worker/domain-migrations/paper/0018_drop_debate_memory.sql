-- Card #756 (PR-C): drop retired LLM debate memory table in paper domain.
-- Explicit DROP INDEX before DROP TABLE prevents earlier 0002_runtime_owned_tables.sql
-- from classifying as partial under scripts/d1/migrations.py.
DROP INDEX IF EXISTS idx_debate_memory_sym_date;
DROP INDEX IF EXISTS idx_debate_memory_date;
DROP TABLE IF EXISTS debate_memory;
