-- MK-3 (D1-CAP-V2) lineage normalization. Every FinLab canonical row carried its own copy of the
-- materializer lineage (380-1,312 B a row) although one dataset has a single lineage per run
-- (audits/d1-growth-breakdown-20261125/REPORT.md section 3: ~21.5 MB a night, prod 2026-11-24).
-- canonical_lineage_runs holds one copy per distinct lineage, keyed by
-- lineage_id = sha256(lineage_json)[:24] (content addressed, so replays and retries are idempotent).
-- New writes from the materializer (ml-controller/services/finlab_canonical_materializer.py,
-- LINEAGE_REF_TABLES) store lineage_json='{}' plus lineage_id. lineage_json stays NOT NULL in
-- prod, so '{}' is the shortest valid value. Readers resolve with
--   CASE WHEN t.lineage_id IS NOT NULL AND t.lineage_json='{}' THEN l.lineage_json ELSE t.lineage_json END
-- (canonical_lineage_select_sql), so a later writer that sets lineage_json itself (twseApi.ts,
-- finlab_macro_context_snapshot.py) still wins over a stale lineage_id.
-- Scope: canonical_market_daily is NOT touched (priceHorizonProjection.ts reads it as a native
-- identity input). Historical rows are not rewritten (MK-5); they keep lineage_id NULL.
-- Size: ALTER ADD COLUMN is schema-only (no row rewrite). canonical_lineage_runs grows by about one
-- row (~0.4-1.3 KB) per dataset lane per run, i.e. tens of KB a night. It must never be put under
-- a retention policy: archived canonical rows keep only lineage_id.
-- Ownership: market. Only the controller/Modal writer touches it; the dataDomainRegistry.ts entry
-- (a native bundle input) is deferred to the next re-pin (dataDomainRegistry.test.ts lists it).
-- Number 0016: 0014_us_market_signals_session_date (applies 12/3) and
-- 0015_momentum_pool_definition (branch fix/momentum-pool-def, 79781f78) are taken.
-- Order: apply this file BEFORE the controller/Modal release that writes lineage_id. The writer
-- probes these objects before each apply and keeps inline lineage_json while they are missing.
-- Not applied by this change: apply with the normal market migration flow after review.
-- Rollback: deploy the previous writer first; the columns and table stay (unused, NULL-safe).
-- Rows already written with lineage_id need canonical_lineage_runs kept to resolve their lineage.
CREATE TABLE IF NOT EXISTS canonical_lineage_runs (
  lineage_id   TEXT PRIMARY KEY,
  lineage_json TEXT NOT NULL,
  created_at   TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
ALTER TABLE canonical_regime_context_daily ADD COLUMN lineage_id TEXT;
ALTER TABLE canonical_broker_rank_daily ADD COLUMN lineage_id TEXT;
ALTER TABLE canonical_chip_daily ADD COLUMN lineage_id TEXT;
ALTER TABLE canonical_broker_flow_daily ADD COLUMN lineage_id TEXT;
ALTER TABLE canonical_fundamental_features ADD COLUMN lineage_id TEXT;
