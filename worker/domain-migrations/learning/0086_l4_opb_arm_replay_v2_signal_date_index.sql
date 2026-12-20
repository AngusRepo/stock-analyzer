-- Board #782 ([cloudsql-migration] learning q4 OPB replay SCAN):
-- l4_opb_arm_replay_v2 only had indexes starting with context_identity
-- (PK(context_identity, signal_date, arm_digest, session_offset) and
-- idx_l4_opb_arm_replay_v2_known(context_identity, known_date)).
-- Finding the latest context_identity by signal_date (e.g. learning benchmark q4_opb_replay
-- or single-DB latest-context lookups) therefore had to SCAN the full covering PK index
-- and sort in a temp B-tree (6,193 rows_read on 2,051 rows on 2026-12-19, growing ~6x/week).
--
-- Covering index on (signal_date, context_identity) (ASC keeps right-edge append fills compact
-- ~40% smaller than DESC while both SQLite and PostgreSQL seek MAX(signal_date) in O(1) via
-- backward index-only lookup) lets:
--   WHERE signal_date = (SELECT MAX(signal_date) FROM l4_opb_arm_replay_v2)
--   ORDER BY context_identity ASC LIMIT 1
-- resolve latest_ctx via two O(1) covering-index SEARCH seeks (zero SCAN, zero TEMP B-TREE),
-- while outer reads stay on PK (context_identity, signal_date, arm_digest, session_offset).
-- Pure additive index (no table rebuild, no trigger recreation).
-- Rollback: DROP INDEX IF EXISTS idx_l4_opb_arm_replay_v2_signal_date;
CREATE INDEX IF NOT EXISTS idx_l4_opb_arm_replay_v2_signal_date
  ON l4_opb_arm_replay_v2(signal_date, context_identity);
