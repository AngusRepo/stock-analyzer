-- pg-migrate: kind=additive
-- Paired with worker/domain-migrations/execution/0011_live_intake_lease.sql
-- Card #964 (W1) / Card #980: Execution-DB distributed singleton lease for POST /live/intake/run.
-- Single-row singleton guard enforced by PRIMARY KEY + CHECK (lease_key = 'live_intake_runner').

CREATE TABLE IF NOT EXISTS "execution"."live_intake_lease_v1" (
  "lease_key" TEXT PRIMARY KEY CHECK ("lease_key" = 'live_intake_runner'),
  "holder_id" TEXT NOT NULL CHECK (char_length("holder_id") BETWEEN 1 AND 128),
  "state" TEXT NOT NULL CHECK ("state" IN ('active', 'idle')),
  "acquired_at" TEXT NOT NULL,
  "expires_at" TEXT NOT NULL,
  "expired_takeover" INTEGER NOT NULL DEFAULT 0 CHECK ("expired_takeover" IN (0, 1)),
  "last_success_at" TEXT,
  "last_status" TEXT,
  "writer" TEXT NOT NULL CHECK ("writer" = 'live_intake'),
  "updated_at" TEXT NOT NULL
);
