-- Board #38 (#37/#38/#39 SA finalized): daily official institutional chip reconcile ledger.
-- Tracks zero-trade official_absent symbols, suspended/not_traded masks, per-symbol exclusions after
-- 3x FinLab retry exhaustion, unreconciled official-fetch outages, and canonical/official symbol-set hashes.

CREATE TABLE IF NOT EXISTS chip_institutional_reconcile_v1 (
  business_date TEXT PRIMARY KEY,
  status TEXT NOT NULL CHECK(status IN ('ok', 'retrying', 'partial_excluded', 'unreconciled')),
  attempt INTEGER NOT NULL DEFAULT 1,
  traded_count INTEGER NOT NULL DEFAULT 0,
  ok_count INTEGER NOT NULL DEFAULT 0,
  no_institutional_trade_count INTEGER NOT NULL DEFAULT 0,
  not_traded_count INTEGER NOT NULL DEFAULT 0,
  dropped_count INTEGER NOT NULL DEFAULT 0,
  extra_count INTEGER NOT NULL DEFAULT 0,
  value_mismatch_count INTEGER NOT NULL DEFAULT 0,
  official_absent_symbols_json TEXT NOT NULL DEFAULT '[]',
  excluded_symbols_json TEXT NOT NULL DEFAULT '[]',
  dropped_symbols_json TEXT NOT NULL DEFAULT '[]',
  extra_symbols_json TEXT NOT NULL DEFAULT '[]',
  value_mismatch_symbols_json TEXT NOT NULL DEFAULT '[]',
  official_sha256 TEXT NOT NULL DEFAULT '',
  canonical_sha256 TEXT NOT NULL DEFAULT '',
  detail_json TEXT NOT NULL DEFAULT '{}',
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
