-- Cloud SQL Stage 1 (S1-4, board#788 / #581): learning dual-write outbox in ops D1.
-- Accessed exclusively via databaseForDataDomain(env, 'ops') (never databaseForTable)
-- to avoid mutating native-identity input worker/src/lib/dataDomainRegistry.ts.
-- SPEC §3.6 + SECURITY_REVIEW §10-7 + SA F9/F10:
--   - payload_mac (HMAC-SHA256) authenticates replayable payloads.
--   - state includes 'dirty_recorded' (S1-3 inflight/spool handoff, F9) and
--     'quarantined_unknown_table' (catch-up isolation for unknown tables, F10).

CREATE TABLE IF NOT EXISTS pg_mirror_outbox_v1 (
  flush_id TEXT PRIMARY KEY,
  domain TEXT NOT NULL CHECK (domain = 'learning'),
  source TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('payload', 'table_dirty', 'key_dirty')),
  tables_json TEXT NOT NULL,
  keys_json TEXT,
  entry_count INTEGER NOT NULL,
  payload_parts INTEGER NOT NULL DEFAULT 0,
  payload_mac TEXT,
  error_class TEXT NOT NULL,
  state TEXT NOT NULL DEFAULT 'pending' CHECK (
    state IN (
      'pending',
      'applied',
      'reconciled',
      'poison',
      'dirty_recorded',
      'quarantined_unknown_table'
    )
  ),
  attempts INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  last_attempt_at TEXT,
  resolved_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_pg_mirror_outbox_v1_state_created
  ON pg_mirror_outbox_v1(state, created_at);

CREATE TABLE IF NOT EXISTS pg_mirror_outbox_parts_v1 (
  flush_id TEXT NOT NULL,
  part_no INTEGER NOT NULL,
  payload_text TEXT NOT NULL,
  PRIMARY KEY (flush_id, part_no)
);
