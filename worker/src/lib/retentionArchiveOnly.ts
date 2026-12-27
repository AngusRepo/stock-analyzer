import { recentMarketRowsArchiveDateBound, recentMarketRowsArchiveScan, recentMarketRowsScan } from './retentionMarketScan'
import { recentMarketRows, fundamentalAnchorEligibility, fundamentalAnchorScanEligibility, EXECUTION_EVENT_ELIGIBILITY, EXECUTION_LEG_ELIGIBILITY, EXECUTION_INTENT_ELIGIBILITY } from './retentionSourceProtection'
import type { Bindings } from '../types'
import type { RetentionClass } from './evidenceArtifactContract'
import { writeEvidenceArtifact } from './artifactLifecycle'
import { databaseForDataDomain, type DataDomain } from './dataDomainRegistry'
import { optionalLegacyDatabase, requireLegacyDatabase } from './legacyDatabase'
import {
  beginRetentionRun,
  checkpointRetentionItem,
  finishRetentionRun,
  loadRetentionCursor,
} from './retentionRunLedger'

export const RETENTION_ARCHIVE_ONLY_DEFAULT_POLICY_IDS = [
  'canonical_market_hot_v1',
  'execution_ledger_v1',
  'learning_lineage_v1',
  'legacy_hot_r2_v1',
  'market_sessions_hot_v1',
  'oof_lineage_cold_archive_v2',
  'price_horizon_ops_v1',
  'price_horizon_rejections_v1',
  'research_runs_v1',
] as const

export const RETENTION_ARCHIVE_ONLY_POLICY_IDS = [
  ...RETENTION_ARCHIVE_ONLY_DEFAULT_POLICY_IDS,
  'paper_process_hot_v1',
  'ops_funnel_hot_v1',
  'market_short_hot_v1',
] as const

export type RetentionArchiveOnlyPolicyId = typeof RETENTION_ARCHIVE_ONLY_POLICY_IDS[number]
export type ArchiveSourceDomain = DataDomain | 'legacy'

/** Query value that runs the one-time archive of the frozen legacy source to cycle_complete. */
export const LEGACY_FINAL_ARCHIVE_CONFIRM_PHRASE = 'ARCHIVE-FROZEN-LEGACY-TO-CYCLE-COMPLETE'
const LEGACY_FINAL_ARCHIVE_CUTOFF = '9999-12-31'

export type RetentionArchiveSource = {
  datasetId: string
  sourceDomain: ArchiveSourceDomain
  fromSql: string
  selectSql: string
  dateExpression: string
  keyExpression: string
  eligibilitySql: string
  scanEligibilitySql?: string
  /**
   * Archive-only page predicate: `eligibilitySql` over date < min(cutoff,
   * `dateBoundSql`) must select exactly the rows of the source eligibilitySql.
   */
  archiveScan?: { eligibilitySql: string; dateBoundSql: string }
  deleteTable?: string
  deleteKeyColumn?: string
  /**
   * Hot drain only (set by a drain gate): two-stage candidate page, see
   * buildBoundedRetentionSelect. Columns follow the date column in a UNIQUE index.
   */
  candidateDayOrder?: readonly string[]
  /** Hot drain only: optional index pin (design.md §0.4: paper has no sqlite_stat1). */
  indexHint?: string
  /** Hot drain only: raise the released-date floor with each committed delete. */
  releasedDateFloor?: boolean
  /**
   * F2 (Card #631 PR-1): skip this source during the ENABLED `retention-archive-only` job
   * so deploy-night archive-only passes neither scan nor write R2/ops ledger for new PR-1 tables.
   * Hot-window drain handles archive -> verify -> delete once the per-dataset gate is activated.
   */
  drainOnly?: boolean
}

export type R2PolicyConfig = {
  store: 'r2'
  retentionClass: RetentionClass
  sources: readonly RetentionArchiveSource[]
}

type GcsPreflightConfig = {
  store: 'gcs'
  sources: ReadonlyArray<{
    datasetId: 'active8_oof_predictions' | 'allocator_ev_oof_snapshots' | 'l4_oof_predictions'
    dateColumn: 'prediction_date' | 'snapshot_date'
  }>
}

type PolicyConfig = R2PolicyConfig | GcsPreflightConfig

function tableSource(
  sourceDomain: ArchiveSourceDomain,
  table: string,
  dateColumn: string,
  eligibilitySql = '1=1',
): RetentionArchiveSource {
  return {
    datasetId: table,
    sourceDomain,
    fromSql: table,
    selectSql: `${table}.*`,
    dateExpression: `${table}.${dateColumn}`,
    keyExpression: `${table}.rowid`,
    eligibilitySql,
    deleteTable: table,
    deleteKeyColumn: 'rowid',
  }
}


function archiveOnlyTableSource(
  sourceDomain: ArchiveSourceDomain,
  table: string,
  dateColumn: string,
  eligibilitySql = '1=1',
): RetentionArchiveSource {
  return {
    ...tableSource(sourceDomain, table, dateColumn, eligibilitySql),
    deleteTable: undefined,
    deleteKeyColumn: undefined,
  }
}

function archiveOnlyAliasedTableSource(
  sourceDomain: ArchiveSourceDomain,
  datasetId: string,
  table: string,
  dateColumn: string,
  eligibilitySql = '1=1',
): RetentionArchiveSource {
  return {
    ...archiveOnlyTableSource(sourceDomain, table, dateColumn, eligibilitySql),
    datasetId,
  }
}
function marketSource(table: string, key: string): RetentionArchiveSource {
  return {
    ...tableSource('market', table, 'date', recentMarketRows(table, key)),
    scanEligibilitySql: recentMarketRowsScan(table, key),
    archiveScan: {
      eligibilitySql: recentMarketRowsArchiveScan(table, key),
      dateBoundSql: recentMarketRowsArchiveDateBound(table, key),
    },
  }
}

const POLICY_CONFIGS: Record<RetentionArchiveOnlyPolicyId, PolicyConfig> = {
  canonical_market_hot_v1: {
    store: 'r2',
    retentionClass: 'ten_year_cold_archive',
    sources: [
      marketSource('stock_prices', 'stock_id'),
      marketSource('technical_indicators', 'stock_id'),
      marketSource('chip_data', 'symbol'),
      marketSource('margin_data', 'stock_id'),
      {
        ...tableSource('market', 'canonical_fundamental_features', 'available_date', fundamentalAnchorEligibility('0000-01-01')),
        scanEligibilitySql: fundamentalAnchorScanEligibility('0000-01-01'),
      },
    ],
  },
  execution_ledger_v1: {
    store: 'r2',
    retentionClass: 'ten_year_cold_archive',
    sources: [
      // Child-first order preserves D1 foreign keys; unresolved executions stay hot.
      tableSource('execution', 'broker_execution_events', 'event_time', EXECUTION_EVENT_ELIGIBILITY),
      tableSource('execution', 'broker_execution_legs', 'created_at', EXECUTION_LEG_ELIGIBILITY),
      tableSource('execution', 'broker_execution_intents', 'trade_date', EXECUTION_INTENT_ELIGIBILITY),
    ],
  },
  learning_lineage_v1: {
    store: 'r2',
    retentionClass: 'ten_year_cold_archive',
    sources: [
      tableSource('learning', 'predictions', 'prediction_date'),
      archiveOnlyTableSource('learning', 'strategy_decision_log', 'date'),
      archiveOnlyTableSource('learning', 's12_replay_trade_outcomes', 'trade_date'),
      archiveOnlyTableSource('learning', 's12_structure_snapshots', 'trade_date'),
      archiveOnlyTableSource('learning', 'dataset_snapshots', 'business_date'),
      archiveOnlyTableSource('learning', 'selection_reference_snapshots_v1', 'signal_date'),
      // Archive-only: deleting cells would leave strategy_label_matrix_runs_v4.summary_* overcounted;
      // a delete path must clear summary_version for the touched runs (strategyLabelMatrixWriters.test.ts).
      archiveOnlyTableSource('learning', 'strategy_label_matrix_v4', 'signal_date'),
      archiveOnlyTableSource('learning', 'canonical_selection_labels_v4', 'signal_date'),
      archiveOnlyTableSource('learning', 'canonical_selection_outcomes_v1', 'signal_date'),
      archiveOnlyTableSource('learning', 'price_horizon_labels_v1', 'price_date'),
      archiveOnlyTableSource('learning', 'price_horizon_labels_v2', 'price_date'),
      { ...archiveOnlyTableSource('learning', 'pit_factor_shadow_daily_v1', 'signal_date'), drainOnly: true },
      { ...archiveOnlyTableSource('learning', 'persona_opinions', 'date'), drainOnly: true },
      { ...archiveOnlyTableSource('learning', 'strategy_candidate_contexts', 'date'), drainOnly: true },
      { ...archiveOnlyTableSource('learning', 'meta_shadow_decisions', 'business_date'), drainOnly: true },
    ],
  },
  legacy_hot_r2_v1: {
    store: 'r2',
    retentionClass: 'ten_year_cold_archive',
    sources: [
      {
        datasetId: 'obsolete_screener_items',
        sourceDomain: 'legacy',
        fromSql: 'screener_funnel_items i',
        selectSql: 'i.*',
        dateExpression: 'i.date',
        keyExpression: 'i.rowid',
        // canonical_run_heads has no run_id index; a correlated NOT EXISTS
        // re-scans it for every item. NOT IN builds the head set once (both
        // run_id columns are NOT NULL, so the result is the same).
        eligibilitySql: `i.run_id NOT IN (SELECT h.run_id FROM canonical_run_heads h)
          AND i.run_id <> COALESCE((
            SELECT latest.run_id FROM screener_funnel_runs latest
             WHERE latest.date=i.date AND latest.status='success'
             ORDER BY latest.created_at DESC LIMIT 1
          ), '')`,
      },
      {
        datasetId: 'superseded_pending_items',
        sourceDomain: 'legacy',
        fromSql: 'pending_buy_items i JOIN pending_buy_runs r ON r.id=i.run_id',
        selectSql: 'i.*, r.trade_date AS source_trade_date, r.status AS source_run_status',
        dateExpression: 'r.trade_date',
        keyExpression: 'i.rowid',
        eligibilitySql: `r.status='superseded'`,
      },
      {
        datasetId: 'superseded_pending_events',
        sourceDomain: 'legacy',
        fromSql: 'paper_execution_events e JOIN pending_buy_runs r ON r.id=e.pending_run_id',
        selectSql: 'e.*, r.status AS source_run_status',
        dateExpression: 'e.trade_date',
        keyExpression: 'e.rowid',
        eligibilitySql: `r.status='superseded'
          AND e.event_type IN ('pending_buy','debate','snapshot_audit','finlab_preview','finlab_execution_preview')`,
      },
      {
        datasetId: 'null_date_predictions',
        sourceDomain: 'legacy',
        fromSql: 'predictions p',
        selectSql: 'p.*',
        dateExpression: `substr(p.generated_at, 1, 10)`,
        keyExpression: 'p.rowid',
        eligibilitySql: 'p.prediction_date IS NULL',
      },
      tableSource('legacy', 'dataset_snapshots', 'business_date',
        `dataset_snapshots.kind='intraday_check_run_report'
          AND dataset_snapshots.status='ready'
          AND dataset_snapshots.r2_key IS NOT NULL`),
      tableSource('legacy', 'state_space_shadow_results', 'run_date'),
      tableSource('legacy', 'allocator_ev_snapshot_runs', 'updated_at',
        `allocator_ev_snapshot_runs.status IN ('writing','failed')`),
    ],
  },
  market_sessions_hot_v1: {
    store: 'r2',
    retentionClass: 'ten_year_cold_archive',
    sources: [tableSource('market', 'market_trading_sessions', 'session_date')],
  },
  oof_lineage_cold_archive_v2: {
    store: 'gcs',
    sources: [
      { datasetId: 'active8_oof_predictions', dateColumn: 'prediction_date' },
      { datasetId: 'allocator_ev_oof_snapshots', dateColumn: 'snapshot_date' },
      { datasetId: 'l4_oof_predictions', dateColumn: 'prediction_date' },
    ],
  },
  price_horizon_ops_v1: {
    store: 'r2',
    retentionClass: 'ten_year_cold_archive',
    sources: [tableSource('ops', 'price_horizon_projection_runs', 'outcome_as_of_date')],
  },
  price_horizon_rejections_v1: {
    store: 'r2',
    retentionClass: 'ten_year_cold_archive',
    sources: [tableSource('learning', 'price_horizon_label_rejections_v1', 'price_date')],
  },
  research_runs_v1: {
    store: 'r2',
    retentionClass: 'ten_year_cold_archive',
    sources: [
      tableSource('research', 'backtest_results', 'run_date'),
      tableSource('research', 'monte_carlo_results', 'run_date'),
      tableSource('research', 'pbo_results', 'run_date'),
      tableSource('research', 'pbo_attempt_receipts', 'run_date'),
      // 4 child FK tables (strategy_mining_candidates, strategy_similarity_matrix,
      // strategy_backtest_results, strategy_promotion_ledger) reference strategy_mining_runs;
      // keep archive-only until child-first deletion lands in #581 (HC-15).
      archiveOnlyTableSource('research', 'strategy_mining_runs', 'run_date'),
      tableSource('research', 'analysis_runs', 'created_at'),
    ],
  },
  // Card #631 PR-1: all new policy sources stay archive-only here; hot-window drain overlays
  // deleteTable only when the corresponding ops data_retention_dataset_gates row is active.
  paper_process_hot_v1: {
    store: 'r2',
    retentionClass: 'ten_year_cold_archive',
    sources: [
      // Child-first FK order: pending_buy_filter_audit -> pending_buy_items -> pending_buy_runs.
      { ...archiveOnlyTableSource('paper', 'pending_buy_filter_audit', 'trade_date'), drainOnly: true },
      { ...archiveOnlyTableSource('paper', 'pending_buy_items', 'created_at'), drainOnly: true },
      { ...archiveOnlyTableSource('paper', 'pending_buy_runs', 'trade_date'), drainOnly: true },
      { ...archiveOnlyTableSource('paper', 'paper_execution_events', 'trade_date'), drainOnly: true },
      { ...archiveOnlyTableSource('paper', 'paper_decision_attribution', 'trade_date'), drainOnly: true },
      { ...archiveOnlyTableSource('paper', 'exit_shadow_log', 'date'), drainOnly: true },
    ],
  },
  ops_funnel_hot_v1: {
    store: 'r2',
    retentionClass: 'ten_year_cold_archive',
    sources: [
      { ...archiveOnlyTableSource('ops', 'screener_funnel_items', 'date'), drainOnly: true },
    ],
  },
  market_short_hot_v1: {
    store: 'r2',
    retentionClass: 'ten_year_cold_archive',
    sources: [
      { ...archiveOnlyTableSource('market', 'canonical_broker_rank_daily', 'date'), drainOnly: true },
      { ...archiveOnlyTableSource('market', 'stock_theme_features', 'date'), drainOnly: true },
      { ...archiveOnlyTableSource('market', 'theme_signals', 'date'), drainOnly: true },
      { ...archiveOnlyTableSource('market', 'sector_flow', 'date'), drainOnly: true },
      { ...archiveOnlyTableSource('market', 'sector_flow_stocks', 'date'), drainOnly: true },
      { ...archiveOnlyTableSource('market', 'canonical_regime_context_daily', 'date'), drainOnly: true },
      { ...archiveOnlyAliasedTableSource('market', 'canonical_regime_context_tw_business_indicators', 'canonical_regime_context_daily', 'date'), drainOnly: true },
      { ...archiveOnlyTableSource('market', 'canonical_institutional_amount_daily', 'date'), drainOnly: true },
      { ...archiveOnlyTableSource('market', 'canonical_futures_daily', 'date'), drainOnly: true },
    ],
  },
}

export function retentionArchiveOnlyPolicyConfig(policyId: RetentionArchiveOnlyPolicyId): PolicyConfig {
  return POLICY_CONFIGS[policyId]
}

export function retentionR2PolicyConfig(policyId: RetentionArchiveOnlyPolicyId): R2PolicyConfig | null {
  const config = POLICY_CONFIGS[policyId]
  return config.store === 'r2' ? config : null
}


export function retentionSourceAtCutoff(source: RetentionArchiveSource, cutoffDate: string): RetentionArchiveSource {
  if (source.datasetId === 'canonical_fundamental_features') {
    return {
      ...source,
      eligibilitySql: fundamentalAnchorEligibility(cutoffDate),
      scanEligibilitySql: fundamentalAnchorScanEligibility(cutoffDate),
    }
  }
  if (source.sourceDomain === 'paper' && source.datasetId === 'pending_buy_items') {
    if (!/^\d{4}-\d{2}-\d{2}$/.test(cutoffDate)) throw new Error('retention_cutoff_invalid')
    return {
      ...source,
      eligibilitySql: `EXISTS (SELECT 1 FROM pending_buy_runs r WHERE r.id = pending_buy_items.run_id AND r.trade_date < '${cutoffDate}')`,
    }
  }
  return source
}


function normalizeBusinessDate(value?: string | null): string {
  const trimmed = String(value ?? '').trim()
  if (/^\d{4}-\d{2}-\d{2}$/.test(trimmed)) return trimmed
  return new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
}

function dateOffset(date: string, days: number): string {
  const base = new Date(`${date}T00:00:00.000Z`)
  return new Date(base.getTime() + days * 86_400_000).toISOString().slice(0, 10)
}

function cleanPart(value: unknown): string {
  return String(value ?? '').replace(/[^A-Za-z0-9_.=-]+/g, '_').slice(0, 140)
}

function sourceDatabase(env: Bindings, domain: ArchiveSourceDomain): D1Database {
  return domain === 'legacy'
    ? requireLegacyDatabase(env, 'retention_archive_legacy_source')
    : databaseForDataDomain(env, domain)
}

export function retentionSourceDatabase(
  env: Bindings,
  domain: ArchiveSourceDomain,
): D1Database {
  return sourceDatabase(env, domain)
}

type ArchiveCursor = { cursor_date: string | null; cursor_key: string | null }

function hasCursor(cursor: ArchiveCursor | null): cursor is { cursor_date: string; cursor_key: string } {
  return Boolean(cursor?.cursor_date) && cursor?.cursor_key != null
}

// Legacy cursors may sit on substr(date) archive dates. The raw date is never
// below its own 10-character prefix, so `raw >= cursor_date` is implied by the
// cursor and lets the date index start at the cursor instead of the table head.
// Market sources archive on their raw YYYY-MM-DD date column, so the same bound
// is implied there too; without it every market page walked its date index
// from the oldest row (7d to 2026-11-24: chip_data 4.19M rows per page).
function boundsLegacyCursor(source: RetentionArchiveSource, cursor: ArchiveCursor | null): boolean {
  return (source.sourceDomain === 'legacy' || source.archiveScan != null) && hasCursor(cursor)
}

export function buildRetentionArchiveOnlyQuery(
  source: RetentionArchiveSource,
  cursor: ArchiveCursor | null,
): string {
  const cursorPredicate = hasCursor(cursor)
    ? 'AND (__archive_date, __cursor_key) > (?, ?)'
    : ''
  const legacyCursorBound = boundsLegacyCursor(source, cursor)
    ? `AND ${source.dateExpression} >= ?`
    : ''
  // These source columns contain canonical YYYY-MM-DD business dates. Keep
  // their date index usable for both the cutoff and the acknowledged cursor.
  // Timestamp sources retain day-level ordering and the original cursor meaning.
  const indexedDates: Readonly<Record<string, string>> = {
    predictions: 'predictions.prediction_date',
    stock_prices: 'stock_prices.date',
    technical_indicators: 'technical_indicators.date',
    chip_data: 'chip_data.date',
    margin_data: 'margin_data.date',
    canonical_fundamental_features: 'canonical_fundamental_features.available_date',
    strategy_decision_log: 'strategy_decision_log.date',
    strategy_label_matrix_v4: 'strategy_label_matrix_v4.signal_date',
    price_horizon_labels_v1: 'price_horizon_labels_v1.price_date',
    price_horizon_labels_v2: 'price_horizon_labels_v2.price_date',
    price_horizon_label_rejections_v1: 'price_horizon_label_rejections_v1.price_date',
    pit_factor_shadow_daily_v1: 'pit_factor_shadow_daily_v1.signal_date',
    persona_opinions: 'persona_opinions.date',
    strategy_candidate_contexts: 'strategy_candidate_contexts.date',
    meta_shadow_decisions: 'meta_shadow_decisions.business_date',
    s12_replay_trade_outcomes: 's12_replay_trade_outcomes.trade_date',
    s12_structure_snapshots: 's12_structure_snapshots.trade_date',
    selection_reference_snapshots_v1: 'selection_reference_snapshots_v1.signal_date',
    canonical_selection_outcomes_v1: 'canonical_selection_outcomes_v1.signal_date',
    obsolete_screener_items: 'i.date',
    pending_buy_filter_audit: 'pending_buy_filter_audit.trade_date',
    pending_buy_runs: 'pending_buy_runs.trade_date',
    paper_execution_events: 'paper_execution_events.trade_date',
    paper_decision_attribution: 'paper_decision_attribution.trade_date',
    exit_shadow_log: 'exit_shadow_log.date',
    screener_funnel_items: 'screener_funnel_items.date',
    canonical_broker_rank_daily: 'canonical_broker_rank_daily.date',
    stock_theme_features: 'stock_theme_features.date',
    theme_signals: 'theme_signals.date',
    sector_flow: 'sector_flow.date',
    sector_flow_stocks: 'sector_flow_stocks.date',
    canonical_regime_context_daily: 'canonical_regime_context_daily.date',
    canonical_regime_context_tw_business_indicators: 'canonical_regime_context_daily.date',
    canonical_institutional_amount_daily: 'canonical_institutional_amount_daily.date',
    canonical_futures_daily: 'canonical_futures_daily.date',
  }
  const archiveDate = indexedDates[source.datasetId] === source.dateExpression
    ? source.dateExpression : `substr(${source.dateExpression}, 1, 10)`
  // One upper bound, so the date index range ends at the tighter of the two.
  const upperBound = source.archiveScan ? `min(?, ${source.archiveScan.dateBoundSql})` : '?'
  return `
    SELECT * FROM (
      SELECT ${source.keyExpression} AS __cursor_key,
             ${archiveDate} AS __archive_date,
             ${source.selectSql}
        FROM ${source.fromSql}
       WHERE ${source.dateExpression} IS NOT NULL
         AND ${source.dateExpression} < ${upperBound}
         ${legacyCursorBound}
         AND (${source.archiveScan?.eligibilitySql ?? source.scanEligibilitySql ?? source.eligibilitySql})
    ) archive_rows
   WHERE __archive_date IS NOT NULL
     ${cursorPredicate}
   ORDER BY __archive_date ASC, __cursor_key ASC
   LIMIT ?
  `
}

export function retentionArchiveOnlyBinds(
  source: RetentionArchiveSource,
  cutoffDate: string,
  cursor: ArchiveCursor | null,
  limit: number,
): unknown[] {
  if (!hasCursor(cursor)) return [cutoffDate, limit]
  return boundsLegacyCursor(source, cursor)
    ? [cutoffDate, cursor.cursor_date, cursor.cursor_date, cursor.cursor_key, limit]
    : [cutoffDate, cursor.cursor_date, cursor.cursor_key, limit]
}

export function isRetryableRetentionArchiveD1Error(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error ?? '')
  return /D1 DB is overloaded|Requests queued for too long|SQLITE_BUSY|database is locked/i.test(message)
}

async function loadRows(
  db: D1Database,
  source: RetentionArchiveSource,
  cutoffDate: string,
  limit: number,
  cursor: ArchiveCursor | null,
): Promise<Record<string, unknown>[]> {
  const pg = pgExecutorForDatabase(db)
  if (pg) {
    const domain = resolvePgRetentionDomain(source)
    const tableName = resolvePgRetentionTableName(source)
    if (!tableName) throw new Error(`retention_archive_pg_table_invalid:${source.datasetId}`)
    const colRes = await pg.query<{ name: string }>(
      ({
        pgSql: `SELECT column_name AS name
  FROM information_schema.columns
 WHERE table_schema = $1
   AND table_name = $2
   AND column_name <> 'legacy_rowid'
 ORDER BY ordinal_position ASC`,
      }).pgSql,
      [domain, tableName],
    )
    const columns = colRes.rows.map((r) => r.name)
    const pgSql = buildRetentionArchiveOnlyQueryPg(source, cursor, columns)
    const binds = retentionArchiveOnlyBinds(source, cutoffDate, cursor, limit)
    const res = await pg.query<Record<string, unknown>>(pgSql, binds)
    return res.rows
  }
  const maxAttempts = 4
  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    try {
      const result = await db.prepare(buildRetentionArchiveOnlyQuery(source, cursor))
        .bind(...retentionArchiveOnlyBinds(source, cutoffDate, cursor, limit))
        .all<Record<string, unknown>>()
      return result.results ?? []
    } catch (error) {
      if (!isRetryableRetentionArchiveD1Error(error) || attempt === maxAttempts) throw error
      const delayMs = 250 * (2 ** (attempt - 1))
      console.warn(`[RetentionArchiveOnly] transient D1 load failure dataset=${source.datasetId} attempt=${attempt}/${maxAttempts}; retry_ms=${delayMs}`)
      await new Promise((resolve) => setTimeout(resolve, delayMs))
    }
  }
  return []
}

// The domains owning every legacy source table (screener funnel and run heads:
// ops; pending buys and execution events: paper; the rest: learning).
const LEGACY_SOURCE_DOMAINS = ['ops', 'paper', 'learning'] as const

// Every legacy source domain is in writer cutover: the writer-epoch triggers
// abort writes, so legacy rows and the eligibility computed from them are
// frozen. A missing domain row or a failed read keeps the old cursor meaning.
async function legacyWritersCutOver(db: D1Database): Promise<boolean> {
  try {
    const row = await db.prepare(`
      SELECT COUNT(*) AS cutover
        FROM data_domain_writer_epochs
       WHERE domain IN (${LEGACY_SOURCE_DOMAINS.map(() => '?').join(', ')})
         AND writer_state='cutover'
    `).bind(...LEGACY_SOURCE_DOMAINS).first<{ cutover?: number }>()
    return Number(row?.cutover ?? 0) === LEGACY_SOURCE_DOMAINS.length
  } catch {
    return false
  }
}

// A page shorter than the limit has judged every row below the cutoff. On a
// frozen source those verdicts are final, so park the cursor at the cutoff
// (rowids are positive) and later runs read only rows that newly cross it.
// Without this, a source with nothing left to archive re-reads its whole
// ineligible history on every run.
function frozenSourceWatermark(cursor: ArchiveCursor | null, cutoffDate: string): { cursor_date: string; cursor_key: string } {
  if (hasCursor(cursor) && cursor.cursor_date >= cutoffDate) return cursor
  return { cursor_date: cutoffDate, cursor_key: '0' }
}

type PolicyRow = {
  policy_id: string
  hot_retention_days: number
  cold_retention_days: number | null
  archive_store: string
  hard_reference_protected: number
  status: string
}

async function loadPolicy(opsDb: D1Database, policyId: RetentionArchiveOnlyPolicyId): Promise<PolicyRow> {
  const pg = pgExecutorForDatabase(opsDb)
  const row = pg
    ? ((await pg.query<PolicyRow>(RETENTION_ARCHIVE_ONLY_PG_SQL.loadPolicy.pgSql, [policyId])).rows[0] ?? null)
    : await opsDb.prepare(`
    SELECT policy_id, hot_retention_days, cold_retention_days, archive_store,
           hard_reference_protected, status
      FROM data_retention_policies
     WHERE policy_id=?
  `).bind(policyId).first<PolicyRow>()
  if (!row) throw new Error(`retention_policy_missing:${policyId}`)
  if (row.status !== 'active') throw new Error(`retention_policy_not_active:${policyId}:${row.status}`)
  if (row.archive_store !== POLICY_CONFIGS[policyId].store) {
    throw new Error(`retention_archive_store_mismatch:${policyId}:${row.archive_store}`)
  }
  if (Number(row.hard_reference_protected) !== 1) {
    throw new Error(`retention_hard_reference_policy_missing:${policyId}`)
  }
  return row
}

type ArchivePolicyResult = {
  policy_id: RetentionArchiveOnlyPolicyId
  status: 'success' | 'error'
  store: 'r2' | 'gcs'
  scanned_rows: number
  archived_rows: number
  deleted_rows: 0
  archived_bytes: number
  backlog_remaining: boolean
  error?: string
}

async function runR2Policy(
  env: Bindings,
  opsDb: D1Database,
  policyId: RetentionArchiveOnlyPolicyId,
  policy: PolicyRow,
  config: R2PolicyConfig,
  businessDate: string,
  limit: number,
  legacyFinalArchive = false,
): Promise<ArchivePolicyResult> {
  if (!env.ARTIFACTS) throw new Error('retention_archive_r2_binding_missing')
  const runId = `retention-archive-only:${policyId}:${businessDate}:${Date.now().toString(36)}`
  const cutoffDate = dateOffset(businessDate, -Number(policy.hot_retention_days))
  let scannedRows = 0
  let archivedRows = 0
  let archivedBytes = 0
  let backlogRemaining = false
  const errors: string[] = []
  let legacyFrozen: Promise<boolean> | null = null
  await beginRetentionRun(opsDb, { runId, policyId, businessDate })

  for (const configured of config.sources) {
    if (configured.drainOnly) continue
    const cursor = await loadRetentionCursor(opsDb, policyId, configured.datasetId)
    let sourceCutoff = cutoffDate
    let finalArchive = false
    let frozen = false
    try {
      if (configured.sourceDomain === 'legacy') {
        // Read the cutover state before the rows: once cut over, no write can
        // change a row this page judges.
        const legacyDb = optionalLegacyDatabase(env)
        frozen = legacyDb != null && await (legacyFrozen ??= legacyWritersCutOver(legacyDb))
        // Legacy rows exist only in the legacy DB, so a skip never touches the
        // cursor: deletion readiness requires every legacy dataset to reach
        // cycle_complete, which only the one-time final archive sets. Once it
        // has, the reset cursor would make any run rescan the table from its
        // head, so cycle_complete is final on its own: a failed cutover read
        // (frozen=false) must not reopen it. A rollback that reopens legacy
        // writers re-arms the cursor by hand.
        const finalComplete = cursor?.status === 'cycle_complete'
        const reason = !legacyDb ? 'legacy_db_binding_retired'
          : finalComplete ? 'legacy_final_archive_complete'
          : legacyFinalArchive && !frozen ? 'legacy_final_archive_requires_frozen_source'
          : null
        if (reason === 'legacy_final_archive_requires_frozen_source') throw new Error(reason)
        if (reason) {
          await checkpointRetentionItem(opsDb, {
            runId, policyId, datasetId: configured.datasetId, status: 'skipped', deletedRows: 0,
            backlogRemaining: false, preserveCursor: true,
            evidence: { archive_only: true, archive_store: 'r2', cutoff_date: cutoffDate, reason,
              legacy_final_archive_complete: finalComplete },
          })
          continue
        }
        // The frozen source gets no new rows, so the final archive ignores the hot window.
        finalArchive = legacyFinalArchive
        if (finalArchive) sourceCutoff = LEGACY_FINAL_ARCHIVE_CUTOFF
      }
      const source = retentionSourceAtCutoff(configured, sourceCutoff)
      const srcDb = sourceDatabase(env, source.sourceDomain)
      if (retentionSourceRequiresGateway(source.sourceDomain, srcDb)) {
        console.warn('retention_archive_only_skipped_gateway_required', policyId, source.datasetId, RETENTION_EXECUTION_REQUIRES_GATEWAY)
        backlogRemaining = true
        await checkpointRetentionItem(opsDb, {
          runId, policyId, datasetId: source.datasetId, status: 'skipped', deletedRows: 0,
          backlogRemaining: true, preserveCursor: true,
          evidence: { archive_only: true, archive_store: 'r2', cutoff_date: sourceCutoff, reason: RETENTION_EXECUTION_REQUIRES_GATEWAY },
        })
        continue
      }
      const ownerFields = source.sourceDomain === 'legacy'
        ? { source_engine: 'd1' as const, routing_revision: 'legacy:d1' }
        : retentionReceiptOwnerFields(await readRetentionOwnerAtRoundStart(env, source.sourceDomain, srcDb))
      const rows = await loadRows(srcDb, source, sourceCutoff, limit, cursor)
      scannedRows += rows.length
      const watermark = frozen && !finalArchive && rows.length < limit
        ? frozenSourceWatermark(cursor, cutoffDate)
        : null
      if (!rows.length) {
        await checkpointRetentionItem(opsDb, {
          runId, policyId, datasetId: source.datasetId, status: 'skipped', deletedRows: 0,
          cursorDate: watermark?.cursor_date ?? cursor?.cursor_date ?? null,
          cursorKey: watermark?.cursor_key ?? cursor?.cursor_key ?? null,
          backlogRemaining: false,
          cycleComplete: finalArchive,
          evidence: {
            archive_only: true, archive_store: 'r2', cutoff_date: sourceCutoff, reason: 'no_new_eligible_rows',
            ...ownerFields,
            ...(watermark ? { frozen_source_watermark: true } : {}),
            ...(finalArchive ? { legacy_final_archive: true } : {}),
          },
        })
        continue
      }

      const first = rows[0]
      const last = rows[rows.length - 1]
      const artifact = await writeEvidenceArtifact(env, {
        domain: `retention_${policyId}_${source.datasetId}`,
        businessDate,
        producerRunId: `${runId}:${cleanPart(first.__archive_date)}:${cleanPart(first.__cursor_key)}-${cleanPart(last.__cursor_key)}`,
        retentionClass: config.retentionClass,
        schemaVersion: 'd1-retention-archive-only-v1',
        rowCount: rows.length,
        payload: {
          schema_version: 'd1-retention-archive-only-v1',
          policy_id: policyId,
          dataset_id: source.datasetId,
          source_domain: source.sourceDomain,
          archive_store: 'r2',
          archive_only: true,
          hard_reference_protected: true,
          deleted_rows: 0,
          hot_retention_days: Number(policy.hot_retention_days),
          cold_retention_days: policy.cold_retention_days == null ? null : Number(policy.cold_retention_days),
          cutoff_date: sourceCutoff,
          coverage_start: first.__archive_date,
          coverage_end: last.__archive_date,
          rows,
        },
        metadata: {
          policy_id: policyId,
          dataset_id: source.datasetId,
          source_domain: source.sourceDomain,
          archive_only: true,
          deleted_rows: 0,
          hard_reference_protected: true,
          manual_delete_approval_required: true,
        },
      })
      archivedRows += rows.length
      archivedBytes += Number(artifact.byte_size)
      const sourceBacklog = rows.length >= limit
      backlogRemaining ||= sourceBacklog
      await checkpointRetentionItem(opsDb, {
        runId, policyId, datasetId: source.datasetId, status: 'success',
        scannedRows: rows.length, archivedRows: rows.length, deletedRows: 0,
        archivedBytes: artifact.byte_size,
        cursorDate: watermark?.cursor_date ?? (String(last.__archive_date ?? '') || null),
        cursorKey: watermark?.cursor_key ?? (String(last.__cursor_key ?? '') || null),
        backlogRemaining: sourceBacklog,
        cycleComplete: finalArchive && !sourceBacklog,
        evidence: {
          archive_only: true,
          archive_store: 'r2',
          ...ownerFields,
          ...(watermark ? { frozen_source_watermark: true } : {}),
          artifact_id: artifact.artifact_id,
          r2_key: artifact.r2_key,
          checksum: artifact.checksum,
          checksum_verified_at: artifact.checksum_verified_at,
          deleted_rows: 0,
          cutoff_date: sourceCutoff,
          ...(finalArchive ? { legacy_final_archive: true } : {}),
        },
      })
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      errors.push(`${configured.datasetId}:${message}`)
      backlogRemaining = true
      await checkpointRetentionItem(opsDb, {
        runId, policyId, datasetId: configured.datasetId, status: 'error', deletedRows: 0,
        cursorDate: cursor?.cursor_date ?? null, cursorKey: cursor?.cursor_key ?? null,
        // A legacy dataset's cursor (and its cycle_complete) is the deletion-readiness evidence.
        preserveCursor: configured.sourceDomain === 'legacy',
        backlogRemaining: true, error: message,
        evidence: { archive_only: true, archive_store: 'r2', deleted_rows: 0 },
      })
    }
  }

  await finishRetentionRun(opsDb, {
    runId,
    status: errors.length ? 'error' : 'success',
    scannedRows,
    archivedRows,
    deletedRows: 0,
    archivedBytes,
    error: errors.join('; ') || null,
  })
  return {
    policy_id: policyId,
    status: errors.length ? 'error' : 'success',
    store: 'r2',
    scanned_rows: scannedRows,
    archived_rows: archivedRows,
    deleted_rows: 0,
    archived_bytes: archivedBytes,
    backlog_remaining: backlogRemaining,
    ...(errors.length ? { error: errors.join('; ') } : {}),
  }
}

async function runGcsPreflightPolicy(
  env: Bindings,
  opsDb: D1Database,
  policyId: RetentionArchiveOnlyPolicyId,
  policy: PolicyRow,
  config: GcsPreflightConfig,
  businessDate: string,
): Promise<ArchivePolicyResult> {
  const runId = `retention-archive-only:${policyId}:${businessDate}:${Date.now().toString(36)}`
  const cutoffDate = dateOffset(businessDate, -Number(policy.hot_retention_days))
  const learningDb = databaseForDataDomain(env, 'learning')
  const learningPg = pgExecutorForDatabase(learningDb)
  const ownerFields = retentionReceiptOwnerFields(await readRetentionOwnerAtRoundStart(env, 'learning', learningDb))
  const errors: string[] = []
  let scannedRows = 0
  await beginRetentionRun(opsDb, { runId, policyId, businessDate })
  for (const source of config.sources) {
    const countRow = learningPg
      ? ((await learningPg.query<{ cold_rows?: number }>(
        buildGcsPreflightColdRowCountPgSql(source.datasetId, source.dateColumn),
        [cutoffDate],
      )).rows[0] ?? null)
      : await learningDb.prepare(`
      SELECT COUNT(*) AS cold_rows
        FROM ${source.datasetId}
       WHERE ${source.dateColumn} < ?
    `).bind(cutoffDate).first<{ cold_rows?: number }>()
    const coldRows = Math.max(0, Number(countRow?.cold_rows ?? 0))
    scannedRows += coldRows
    if (coldRows > 0) {
      const message = `gcs_archive_payload_approval_required:cold_rows=${coldRows}`
      errors.push(`${source.datasetId}:${message}`)
      await checkpointRetentionItem(opsDb, {
        runId, policyId, datasetId: source.datasetId, status: 'error', scannedRows: coldRows,
        deletedRows: 0, backlogRemaining: true, error: message,
        evidence: { archive_only: true, archive_store: 'gcs', deleted_rows: 0, cutoff_date: cutoffDate, ...ownerFields },
      })
    } else {
      await checkpointRetentionItem(opsDb, {
        runId, policyId, datasetId: source.datasetId, status: 'skipped', deletedRows: 0,
        backlogRemaining: false,
        evidence: {
          archive_only: true,
          archive_store: 'gcs',
          deleted_rows: 0,
          cutoff_date: cutoffDate,
          ...ownerFields,
          reason: 'no_eligible_cold_rows_no_payload_transfer',
        },
      })
    }
  }
  await finishRetentionRun(opsDb, {
    runId, status: errors.length ? 'error' : 'success', scannedRows,
    archivedRows: 0, deletedRows: 0, archivedBytes: 0, error: errors.join('; ') || null,
  })
  return {
    policy_id: policyId,
    status: errors.length ? 'error' : 'success',
    store: 'gcs',
    scanned_rows: scannedRows,
    archived_rows: 0,
    deleted_rows: 0,
    archived_bytes: 0,
    backlog_remaining: errors.length > 0,
    ...(errors.length ? { error: errors.join('; ') } : {}),
  }
}

export async function runRetentionArchiveOnly(
  env: Bindings,
  options: {
    businessDate?: string | null
    policyIds?: readonly RetentionArchiveOnlyPolicyId[]
    limitPerDataset?: number
    /** One-time archive of the frozen legacy source to cycle_complete (Wei go; see LEGACY_FINAL_ARCHIVE_CONFIRM_PHRASE). */
    legacyFinalArchive?: boolean
  } = {},
) {
  const businessDate = normalizeBusinessDate(options.businessDate)
  const limit = Math.max(1, Math.min(Math.floor(options.limitPerDataset ?? 100), 250))
  const policyIds = [...new Set(options.policyIds ?? RETENTION_ARCHIVE_ONLY_DEFAULT_POLICY_IDS)]
  const opsDb = databaseForDataDomain(env, 'ops')
  const results: ArchivePolicyResult[] = []
  for (const policyId of policyIds) {
    if (!RETENTION_ARCHIVE_ONLY_POLICY_IDS.includes(policyId)) {
      throw new Error(`retention_archive_only_policy_not_allowed:${policyId}`)
    }
    const policy = await loadPolicy(opsDb, policyId)
    const config = POLICY_CONFIGS[policyId]
    results.push(config.store === 'r2'
      ? await runR2Policy(env, opsDb, policyId, policy, config, businessDate, limit, options.legacyFinalArchive === true)
      : await runGcsPreflightPolicy(env, opsDb, policyId, policy, config, businessDate))
  }
  const failed = results.filter((result) => result.status === 'error')
  return {
    schema_version: 'retention-archive-only-run-v1' as const,
    status: failed.length ? 'error' as const : 'success' as const,
    business_date: businessDate,
    archive_only: true,
    deleted_rows: 0 as const,
    policy_count: results.length,
    successful_policies: results.length - failed.length,
    failed_policies: failed.map((result) => result.policy_id),
    scanned_rows: results.reduce((sum, result) => sum + result.scanned_rows, 0),
    archived_rows: results.reduce((sum, result) => sum + result.archived_rows, 0),
    archived_bytes: results.reduce((sum, result) => sum + result.archived_bytes, 0),
    backlog_remaining: results.some((result) => result.backlog_remaining),
    policies: results,
  }
}

export function summarizeRetentionArchiveOnly(result: Awaited<ReturnType<typeof runRetentionArchiveOnly>>): string {
  return [
    `retention_archive_only status=${result.status}`,
    `date=${result.business_date}`,
    `policies=${result.successful_policies}/${result.policy_count}`,
    `scanned=${result.scanned_rows}`,
    `archived=${result.archived_rows}`,
    `deleted=${result.deleted_rows}`,
    `bytes=${result.archived_bytes}`,
    `backlog_remaining=${result.backlog_remaining}`,
    `failed=${result.failed_policies.join(',') || 'none'}`,
  ].join(' ')
}

// Card #798 PR-B (SPEC v2 §3 G2): PG-native archive-only SQL builders reusing PR #927's
// single canonical `PG_RETENTION_KEY_COLUMN_BY_TABLE` & `resolvePgCandidateScan` in
// `retentionExactRows.ts` (PR #934's duplicate key map & market/fundamental builders removed).
import { pgExecutorForDatabase } from './pgD1Adapter'
import {
  qualifySimplePgTableRef,
  resolvePgCandidateScan,
  resolvePgRetentionDomain,
  resolvePgRetentionKeyColumn,
  resolvePgRetentionTableName,
} from './retentionExactRows'
import {
  readRetentionOwnerAtRoundStart,
  RETENTION_EXECUTION_REQUIRES_GATEWAY,
  retentionReceiptOwnerFields,
  retentionSourceRequiresGateway,
} from './retentionOwnerGuard'
const PG_ARCHIVE_IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/

const PG_INDEXED_ARCHIVE_DATES: Readonly<Record<string, string>> = {
  predictions: 'predictions.prediction_date',
  stock_prices: 'stock_prices.date',
  technical_indicators: 'technical_indicators.date',
  chip_data: 'chip_data.date',
  margin_data: 'margin_data.date',
  canonical_fundamental_features: 'canonical_fundamental_features.available_date',
  strategy_decision_log: 'strategy_decision_log.date',
  strategy_label_matrix_v4: 'strategy_label_matrix_v4.signal_date',
  price_horizon_labels_v1: 'price_horizon_labels_v1.price_date',
  price_horizon_labels_v2: 'price_horizon_labels_v2.price_date',
  price_horizon_label_rejections_v1: 'price_horizon_label_rejections_v1.price_date',
  pit_factor_shadow_daily_v1: 'pit_factor_shadow_daily_v1.signal_date',
  persona_opinions: 'persona_opinions.date',
  strategy_candidate_contexts: 'strategy_candidate_contexts.date',
  meta_shadow_decisions: 'meta_shadow_decisions.business_date',
  s12_replay_trade_outcomes: 's12_replay_trade_outcomes.trade_date',
  s12_structure_snapshots: 's12_structure_snapshots.trade_date',
  selection_reference_snapshots_v1: 'selection_reference_snapshots_v1.signal_date',
  canonical_selection_outcomes_v1: 'canonical_selection_outcomes_v1.signal_date',
  pending_buy_filter_audit: 'pending_buy_filter_audit.trade_date',
  pending_buy_runs: 'pending_buy_runs.trade_date',
  paper_execution_events: 'paper_execution_events.trade_date',
  paper_decision_attribution: 'paper_decision_attribution.trade_date',
  exit_shadow_log: 'exit_shadow_log.date',
  screener_funnel_items: 'screener_funnel_items.date',
  canonical_broker_rank_daily: 'canonical_broker_rank_daily.date',
  stock_theme_features: 'stock_theme_features.date',
  theme_signals: 'theme_signals.date',
  sector_flow: 'sector_flow.date',
  sector_flow_stocks: 'sector_flow_stocks.date',
  canonical_regime_context_daily: 'canonical_regime_context_daily.date',
  canonical_regime_context_tw_business_indicators: 'canonical_regime_context_daily.date',
  canonical_institutional_amount_daily: 'canonical_institutional_amount_daily.date',
  canonical_futures_daily: 'canonical_futures_daily.date',
}

export function buildRetentionArchiveOnlyQueryPg(
  source: RetentionArchiveSource,
  cursor: ArchiveCursor | null,
  columns: readonly string[],
): string {
  if (!columns.length || columns.some((c) => !PG_ARCHIVE_IDENT_RE.test(c))) {
    throw new Error('retention_archive_pg_columns_invalid')
  }
  const domain = resolvePgRetentionDomain(source)
  const tableName = resolvePgRetentionTableName(source)
  if (!tableName || !PG_ARCHIVE_IDENT_RE.test(tableName)) {
    throw new Error(`retention_archive_pg_table_invalid:${source.datasetId}`)
  }
  const keyCol = resolvePgRetentionKeyColumn(source)
  const qualifiedTable = `${domain}."${tableName}"`
  const pgDateExpr = qualifySimplePgTableRef(source.dateExpression, tableName, domain)
  const pgKeyExpr = `${qualifiedTable}."${keyCol}"`
  const scan = resolvePgCandidateScan(source, domain, undefined, '$1')
  const archiveDate = PG_INDEXED_ARCHIVE_DATES[source.datasetId] === source.dateExpression
    ? pgDateExpr
    : `substr(${pgDateExpr}, 1, 10)`
  const innerSelectCols = columns.map((c) => `${qualifiedTable}."${c}"`).join(', ')
  const outerSelectCols = columns.map((c) => `archive_rows."${c}"`).join(', ')
  const hasCur = hasCursor(cursor)
  const hasLowerBound = boundsLegacyCursor(source, cursor)
  let nextParam = 2
  const lowerBoundClause = hasLowerBound ? `AND ${pgDateExpr} >= $${nextParam++}` : ''
  const cursorPredicate = hasCur
    ? `AND (archive_rows.__archive_date, archive_rows.__cursor_key) > ($${nextParam++}::text, $${nextParam++}::bigint)`
    : ''
  const limitParam = `$${nextParam}`
  return ({
    pgSql: `SELECT archive_rows.__cursor_key, archive_rows.__archive_date, ${outerSelectCols}
  FROM (
    SELECT ${pgKeyExpr} AS __cursor_key,
           ${archiveDate} AS __archive_date,
           ${innerSelectCols}
      FROM ${qualifiedTable}
     WHERE ${pgDateExpr} IS NOT NULL
       AND ${pgDateExpr} < ${scan.upperBound}
       ${lowerBoundClause}
       AND (${scan.eligibilitySql})
  ) AS archive_rows
 WHERE archive_rows.__archive_date IS NOT NULL
   ${cursorPredicate}
 ORDER BY archive_rows.__archive_date ASC, archive_rows.__cursor_key ASC
 LIMIT ${limitParam}`,
  }).pgSql
}

const PG_GCS_PREFLIGHT_ALLOWLIST: Readonly<Record<string, string>> = {
  active8_oof_predictions: 'prediction_date',
  allocator_ev_oof_snapshots: 'snapshot_date',
  l4_oof_predictions: 'prediction_date',
}

export function buildGcsPreflightColdRowCountPgSql(
  datasetId: 'active8_oof_predictions' | 'allocator_ev_oof_snapshots' | 'l4_oof_predictions',
  dateColumn: 'prediction_date' | 'snapshot_date',
): string {
  if (PG_GCS_PREFLIGHT_ALLOWLIST[datasetId] !== dateColumn) {
    throw new Error(`retention_gcs_preflight_pg_source_invalid:${datasetId}:${dateColumn}`)
  }
  return ({
    pgSql: `SELECT COUNT(*) AS cold_rows
  FROM learning.${datasetId}
 WHERE ${dateColumn} < $1`,
  }).pgSql
}

export const RETENTION_ARCHIVE_ONLY_PG_SQL = {
  loadPolicy: {
    statementKey: 'ops:read:00f257c7eab916f4',
    pgSql: `SELECT policy_id, hot_retention_days, cold_retention_days, archive_store,
       hard_reference_protected, status
  FROM ops.data_retention_policies
 WHERE policy_id = $1`,
  },
} as const
