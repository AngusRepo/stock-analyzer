-- Card #756 (PR-C): drop retired LLM debate tables in legacy stockvision-db.
-- Explicit DROP TRIGGER / DROP INDEX before DROP TABLE keeps scripts/d1/migrations.py
-- verification clean and avoids partial classification on prior migrations.
DROP TRIGGER IF EXISTS trg_dd_epoch_research_debate_ab_log_insert;
DROP TRIGGER IF EXISTS trg_dd_epoch_research_debate_ab_log_update;
DROP TRIGGER IF EXISTS trg_dd_epoch_research_debate_ab_log_delete;
DROP INDEX IF EXISTS idx_debate_ab_date;
DROP INDEX IF EXISTS idx_debate_ab_model;
DROP INDEX IF EXISTS idx_debate_ab_symbol;
DROP TABLE IF EXISTS debate_ab_log;
DROP INDEX IF EXISTS idx_debate_memory_sym_date;
DROP INDEX IF EXISTS idx_debate_memory_date;
DROP TABLE IF EXISTS debate_memory;
