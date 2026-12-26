-- Card #964 (W1): Execution-DB distributed lease for POST /live/intake/run.
-- Coordinates overlapping passes across Cloud Run instances without in-process memory.
-- Lease TTL is 90 seconds; an expired active lease is taken over in reconcile-only mode
-- (0 new orders), resuming normal submission on the following pass.
CREATE TABLE IF NOT EXISTS live_intake_lease_v1 (
  lease_key TEXT PRIMARY KEY CHECK(lease_key = 'live_intake_runner'),
  holder_id TEXT NOT NULL CHECK(length(holder_id) BETWEEN 1 AND 128),
  state TEXT NOT NULL CHECK(state IN ('active','idle')),
  acquired_at TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  expired_takeover INTEGER NOT NULL DEFAULT 0 CHECK(expired_takeover IN (0, 1)),
  last_success_at TEXT,
  last_status TEXT,
  writer TEXT NOT NULL CHECK(writer = 'live_intake'),
  updated_at TEXT NOT NULL
);
