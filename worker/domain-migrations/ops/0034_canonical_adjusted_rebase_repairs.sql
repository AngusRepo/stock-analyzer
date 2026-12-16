-- Card #672 (#239 B): daily batched canonical adjusted-price rebase repair ledger.
-- Tracks multi-day <=50k/day vendor rebase batches, pinned anchor dates across runs,
-- k-break dates for downstream price-horizon label recomputation, and completion markers.
-- Read/written directly via databaseForDataDomain(env, 'ops') so dataDomainRegistry.ts
-- (native bundle input) stays reuse; register in dataDomainRegistry.ts at the next re-pin.

CREATE TABLE IF NOT EXISTS canonical_adjusted_rebase_repairs_v1 (
  run_id TEXT PRIMARY KEY,
  event_id TEXT NOT NULL,
  business_date TEXT NOT NULL,
  window_start TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('planned','applied','write_failed')),
  rebased_total INTEGER NOT NULL,
  repaired_count INTEGER NOT NULL,
  remaining_count INTEGER NOT NULL,
  repair_statements INTEGER NOT NULL,
  remaining_statements_estimate INTEGER NOT NULL,
  anchor_dates_json TEXT NOT NULL,
  kbreak_dates_json TEXT NOT NULL,
  repaired_symbols_json TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  applied_at TEXT,
  event_closed_at TEXT,
  labels_done_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_canonical_rebase_repairs_labels_pending
  ON canonical_adjusted_rebase_repairs_v1 (business_date)
  WHERE labels_done_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_canonical_rebase_repairs_event_open
  ON canonical_adjusted_rebase_repairs_v1 (event_id)
  WHERE event_closed_at IS NULL;
