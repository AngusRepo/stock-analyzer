-- ============================================================================
-- Card #895 (PR-A, #773 follow-up): Point-in-Time Historical Industry Table
-- Cloud SQL PostgreSQL 16 DDL (`market` schema ONLY — NO D1 table / NO D1 fallback)
-- Source spec: output/industry-pit-history-773-20261222/SPEC.md §4
--
-- Design notes:
--   - Single-transaction full replace (~3,200 rows; no incremental merge logic).
--   - Primary key only on `industry_pit_history_v1` (SPEC §4: full-market as-of
--     scan reads ~3,200 rows, no secondary indexes required).
--   - Partial unique index on `industry_pit_runs_v1(is_current)` guarantees
--     at most one active run at all times.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS market;

CREATE TABLE IF NOT EXISTS market.industry_pit_runs_v1 (
    run_id TEXT PRIMARY KEY,
    source_sha256 TEXT NOT NULL,
    result_sha256 TEXT NOT NULL,
    total_rows INTEGER NOT NULL,
    symbol_count INTEGER NOT NULL,
    snapshot_inferred_rows INTEGER NOT NULL,
    official_change_rows INTEGER NOT NULL,
    unknown_rows INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    is_current BOOLEAN NOT NULL DEFAULT FALSE,
    CONSTRAINT chk_industry_pit_runs_v1_nonneg
        CHECK (
            total_rows >= 0
            AND symbol_count >= 0
            AND snapshot_inferred_rows >= 0
            AND official_change_rows >= 0
            AND unknown_rows >= 0
        ),
    CONSTRAINT chk_industry_pit_runs_v1_row_sum
        CHECK (total_rows = snapshot_inferred_rows + official_change_rows + unknown_rows),
    CONSTRAINT chk_industry_pit_runs_v1_sha_len
        CHECK (length(source_sha256) = 64 AND length(result_sha256) = 64)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_industry_pit_runs_v1_single_current
    ON market.industry_pit_runs_v1 (is_current)
    WHERE is_current IS TRUE;

CREATE TABLE IF NOT EXISTS market.industry_pit_history_v1 (
    symbol TEXT NOT NULL,
    effective_from DATE NOT NULL,
    effective_to DATE NULL,
    industry TEXT NULL,
    basis TEXT NOT NULL,
    is_delisted_inferred BOOLEAN NOT NULL DEFAULT FALSE,
    announced_on DATE NULL,
    source_url TEXT NULL,
    run_id TEXT NOT NULL REFERENCES market.industry_pit_runs_v1 (run_id),
    PRIMARY KEY (symbol, effective_from),
    CONSTRAINT chk_industry_pit_history_v1_basis
        CHECK (basis IN ('snapshot_inferred', 'official_change', 'unknown')),
    CONSTRAINT chk_industry_pit_history_v1_interval
        CHECK (effective_to IS NULL OR effective_to > effective_from),
    CONSTRAINT chk_industry_pit_history_v1_unknown_null
        CHECK ((basis = 'unknown') = (industry IS NULL)),
    CONSTRAINT chk_industry_pit_history_v1_nonempty_industry
        CHECK (industry IS NULL OR btrim(industry) <> ''),
    CONSTRAINT chk_industry_pit_history_v1_announced_le_effective
        CHECK (announced_on IS NULL OR announced_on <= effective_from),
    CONSTRAINT chk_industry_pit_history_v1_delisted_basis
        CHECK (NOT is_delisted_inferred OR basis = 'snapshot_inferred')
);
