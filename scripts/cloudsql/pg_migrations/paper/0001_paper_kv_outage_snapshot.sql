-- Card #965: Cloud SQL-only Paper KV outage exit fallback snapshot table.
-- Source SPEC: output/kv-outage-exit-fallback-20261225/SPEC.md §2, §4, §7 (2026-12-26 01:09 TW correction).
--
-- Invariants:
--   1. Cloud SQL ONLY — zero D1 tables and zero D1 migrations.
--   2. Written ONLY when db:routing:v1:paper is Cloud SQL (pg) AND after today is confirmed open.
--   3. At most 1 row per trading day (PRIMARY KEY trade_date); updated only when payload_sha256 changes.
--   4. Supports:
--        - P5 rollback invalidation (invalidated_at, invalidated_reason),
--        - daily alert dedup via conditional UPDATE (outage_alerted_at, stale_alerted_at, recovered_alerted_at),
--        - KV-outage intraday DB lease (lease_owner, lease_expires_at, 120s TTL),
--        - pending cooldown / stop-day-freeze KV backfill queue (pending_cooldowns_json).
--
-- Permissions (applied by M1-c as admin when granting Worker PG access in Stage 2 / new-grant):
--   GRANT USAGE ON SCHEMA paper TO sv_trade;
--   GRANT SELECT, INSERT, UPDATE ON TABLE paper.paper_kv_outage_snapshots_v1 TO sv_trade;
--   (On P5 rollback to D1, invalidate today's row and REVOKE INSERT, UPDATE, DELETE on paper tables
--    from sv_trade / sv_worker_bg BEFORE switching db:routing:v1:paper back to D1.)

CREATE TABLE IF NOT EXISTS paper.paper_kv_outage_snapshots_v1 (
  trade_date TEXT PRIMARY KEY CHECK (trade_date ~ '^\d{4}-\d{2}-\d{2}$'),
  payload_json TEXT NOT NULL,
  payload_sha256 TEXT NOT NULL CHECK (payload_sha256 ~ '^[0-9a-f]{64}$'),
  captured_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  invalidated_at TEXT,
  invalidated_reason TEXT,
  paused_at TEXT,
  paused_reason TEXT,
  outage_alerted_at TEXT,
  stale_alerted_at TEXT,
  recovered_alerted_at TEXT,
  lease_owner TEXT,
  lease_expires_at TEXT,
  pending_cooldowns_json TEXT NOT NULL DEFAULT '[]'
);

CREATE INDEX IF NOT EXISTS idx_paper_kv_outage_snapshots_pending_cooldowns
  ON paper.paper_kv_outage_snapshots_v1 (trade_date)
  WHERE pending_cooldowns_json <> '[]';
