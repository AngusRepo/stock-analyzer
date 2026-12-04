-- refreshOfficialTradingRestrictions (tradingRestrictions.ts reconcileStatements and the
-- oldest-open-halt read) filters canonical_trading_restrictions on source + active. The only
-- usable index was idx_canonical_trading_restrictions_active(active, ...), so every statement
-- walked all active rows, almost all finlab.trading_attention (prod 2026-12-03: 7,525 active,
-- 7,521 FinLab; rows_read 7,525 for one official source's open rows). A refresh issues ~7
-- such statements (6 source closes + the halt lookup) twice per evening: ~105k rows_read/day.
-- With this index each seeks to its own source's active rows (official sources: 0-~100 each).
-- Size: ~11.8k rows x ~45 B (source text + active + source_date + rowid) = ~0.5 MB.
-- Write cost: one extra index entry per canonical_trading_restrictions insert/update of these columns.
-- Number 0017: 0012, 0015, 0016 are taken or reserved on unmerged branches; prod has applied up to 0014.
-- Not applied by this change: apply with the normal market migration flow before the Worker.
-- Rollback: DROP INDEX IF EXISTS idx_canonical_trading_restrictions_source_active;
CREATE INDEX IF NOT EXISTS idx_canonical_trading_restrictions_source_active
  ON canonical_trading_restrictions(source, active, source_date);
