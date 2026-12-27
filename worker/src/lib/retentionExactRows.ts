/** Compare archived values and delete the entire batch in one SQLite statement. */
import type { RetentionArchiveSource } from './retentionArchiveOnly'

function identifier(value: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(value)) throw new Error('retention_identifier_invalid')
  return `"${value}"`
}

export function buildExactRetentionDelete(
  source: RetentionArchiveSource,
  rows: Record<string, unknown>[],
): { sql: string; rowsJson: string } {
  if (!source.deleteTable || source.deleteKeyColumn !== 'rowid' || !rows.length || rows.length > 250) {
    throw new Error('retention_exact_delete_contract_invalid')
  }
  const table = identifier(source.deleteTable)
  const columns = Object.keys(rows[0]).filter((key) => key !== '__cursor_key' && key !== '__archive_date').sort()
  if (!columns.length) throw new Error('retention_exact_delete_empty_columns')
  const keys = new Set<number>()
  for (const row of rows) {
    if (!Number.isSafeInteger(row.__cursor_key) || keys.has(row.__cursor_key as number)) {
      throw new Error('retention_exact_delete_row_identity_invalid')
    }
    keys.add(row.__cursor_key as number)
    if (typeof row.__archive_date !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(row.__archive_date))
      throw new Error('retention_exact_delete_date_invalid')
    const currentColumns = Object.keys(row).filter((key) => key !== '__cursor_key' && key !== '__archive_date').sort()
    if (JSON.stringify(columns) !== JSON.stringify(currentColumns)) throw new Error('retention_exact_delete_schema_changed')
    for (const key of columns) {
      const value = row[key]
      if (!(value === null || typeof value === 'string' || (typeof value === 'number' && Number.isFinite(value) && (!Number.isInteger(value) || Number.isSafeInteger(value))))) {
        throw new Error('retention_exact_delete_value_unsupported')
      }
    }
  }
  const matches = columns.map((column) => `${table}.${identifier(column)} IS json_extract(expected.value, '$.${column}')`).join(' AND ')
  // The count guard is inside the same statement: any concurrent edit, deletion,
  // eligibility change or rowid reuse prevents ALL rows in this batch deleting.
  const sql = `WITH expected AS MATERIALIZED (SELECT value FROM json_each(?)),
    matched AS MATERIALIZED (
      SELECT ${table}.rowid AS row_key FROM ${table} JOIN expected
        ON ${table}.rowid=json_extract(expected.value, '$.__cursor_key')
       WHERE ${matches}
         AND ${source.dateExpression} < ?
         AND (${source.eligibilitySql})
    )
    DELETE FROM ${table}
     WHERE rowid IN (SELECT row_key FROM matched)
       AND (SELECT COUNT(*) FROM matched)=(SELECT COUNT(*) FROM expected)
    RETURNING rowid AS deleted_key`
  const rowsJson = JSON.stringify(rows)
  if (new TextEncoder().encode(rowsJson).length > 1_900_000) throw new Error('retention_exact_delete_binding_too_large')
  return { sql, rowsJson }
}


export const RETENTION_CHUNK_MAX_BYTES = 1024 * 1024

/**
 * Candidate/backlog scan predicate with ONE `?` for the cutoff. Market sources
 * use their archive-only form (same rows, see `archiveScan`): the date range
 * ends at min(cutoff, global 500th date), so an empty scan reads ~500 index
 * entries instead of every symbol's anchor (prod 11/30: chip_data 4.24M rows
 * per probe, twice per nightly preflight per market table).
 */
export function retentionCandidateScan(source: RetentionArchiveSource): { eligibilitySql: string; upperBound: string } {
  return source.archiveScan
    ? { eligibilitySql: source.archiveScan.eligibilitySql, upperBound: `min(?, ${source.archiveScan.dateBoundSql})` }
    : { eligibilitySql: source.scanEligibilitySql ?? source.eligibilitySql, upperBound: '?' }
}

/**
 * Backlog probe after a candidate page; binds cutoff, then (date, date, key) of the page's last row.
 * A two-stage source (candidateDayOrder) picks a day's rows in index order, not rowid order, so its
 * probe binds cutoff, then the JSON array of the page's rowids, and asks for any other eligible row;
 * it stops at the first index entry outside the page (at most limit + 1 entries).
 */
export function buildRetentionBacklogProbe(source: RetentionArchiveSource, afterCursor: boolean): string {
  const scan = retentionCandidateScan(source)
  const indexClause = source.indexHint ? ` INDEXED BY ${identifier(source.indexHint)}` : ''
  if (source.candidateDayOrder?.length && afterCursor)
    return `SELECT 1 FROM ${source.fromSql}${indexClause} WHERE (${scan.eligibilitySql})
    AND ${source.dateExpression}<${scan.upperBound}
    AND ${source.keyExpression} NOT IN (SELECT value FROM json_each(?)) LIMIT 1`
  const after = afterCursor
    ? `AND (${source.dateExpression}>? OR (${source.dateExpression}=? AND ${source.keyExpression}>?))` : ''
  return `SELECT 1 FROM ${source.fromSql}${indexClause} WHERE (${scan.eligibilitySql})
    AND ${source.dateExpression}<${scan.upperBound} ${after} LIMIT 1`
}

export function buildBoundedRetentionSelect(source: RetentionArchiveSource, columns: string[]): string {
  if (!source.deleteTable || source.deleteKeyColumn !== 'rowid' || !columns.length)
    throw new Error('retention_bounded_select_contract_invalid')
  const table = identifier(source.deleteTable)
  const indexClause = source.indexHint ? ` INDEXED BY ${identifier(source.indexHint)}` : ''
  const scan = retentionCandidateScan(source)
  // D1 caps SQL functions at 32 arguments; wide prediction tables exceed that.
  // Sum JSON scalar lengths instead of constructing one 76-argument json_object.
  const fields = columns.map(column => {
    const keyBytes = new TextEncoder().encode(JSON.stringify(column)).length + 2
    return `(length(CAST(json_quote(${table}.${identifier(column)}) AS BLOB))+${keyBytes})`
  }).join('+')
  const order = source.candidateDayOrder ?? []
  if (order.length) {
    if (source.archiveScan || source.scanEligibilitySql !== undefined)
      throw new Error('retention_two_stage_select_contract_invalid')
    // Two-stage page (L-3a): ORDER BY date,rowid over a (date, ...) index sorts the whole oldest day
    // (~22k decision_log entries) for every 250-row chunk. Stage 1 seeks the oldest eligible date;
    // stage 2 walks that day in the UNIQUE (date, ...order) index order and stops at the limit.
    // Rows leave the hot table once deleted, so the next chunk starts at the remaining head again.
    // Output stays in (date, rowid) order: the exact recheck compares in that order.
    const keys = order.map((column, i) => `${table}.${identifier(column)} AS __o${i}`).join(',')
    const keyOrder = order.map((_, i) => `__o${i}`).join(',')
    return `WITH day AS MATERIALIZED (
    SELECT ${source.dateExpression} AS d FROM ${table}${indexClause}
     WHERE (${scan.eligibilitySql}) AND ${source.dateExpression} < ?
     ORDER BY ${source.dateExpression} LIMIT 1
  ), candidates AS MATERIALIZED (
    SELECT rowid AS row_key, ${source.dateExpression} AS source_date, substr(${source.dateExpression},1,10) AS archive_date,
           ${keys}, (${fields}) + 256 AS row_bytes
      FROM ${table}${indexClause} WHERE (${scan.eligibilitySql}) AND ${source.dateExpression}=(SELECT d FROM day)
     ORDER BY ${keyOrder} LIMIT ?
  ), budgeted AS MATERIALIZED (
    SELECT *,SUM(row_bytes) OVER (ORDER BY ${keyOrder}) AS total_bytes FROM candidates
  )
  SELECT ${table}.rowid AS __cursor_key,budgeted.archive_date AS __archive_date,${table}.*
    FROM budgeted JOIN ${table} ON ${table}.rowid=budgeted.row_key
   WHERE budgeted.total_bytes<=? ORDER BY budgeted.source_date,budgeted.row_key`
  }
  return `WITH candidates AS MATERIALIZED (
    SELECT rowid AS row_key, ${source.dateExpression} AS source_date, substr(${source.dateExpression},1,10) AS archive_date,
           (${fields}) + 256 AS row_bytes
      FROM ${table}${indexClause} WHERE (${scan.eligibilitySql}) AND ${source.dateExpression} < ${scan.upperBound}
     ORDER BY source_date,row_key LIMIT ?
  ), budgeted AS MATERIALIZED (
    SELECT *,SUM(row_bytes) OVER (ORDER BY source_date,row_key) AS total_bytes FROM candidates
  )
  SELECT ${table}.rowid AS __cursor_key,budgeted.archive_date AS __archive_date,${table}.*
    FROM budgeted JOIN ${table} ON ${table}.rowid=budgeted.row_key
   WHERE budgeted.total_bytes<=? ORDER BY budgeted.source_date,budgeted.row_key`
}

// Card #957 (P4 paper Batch 2) + Card #798 PR-B: Single canonical PG-native retention key map,
// eligibility resolver, candidate scan, and exact-delete builders (reused by retentionSourceRelease,
// retentionHotWindowDrain, and retentionArchiveOnly — replaces PR #934's duplicate builder/map).
import {
  recentMarketRowsArchiveDateBound,
  recentMarketRowsArchiveDateBoundPg,
  recentMarketRowsArchiveScan,
  recentMarketRowsArchiveScanPg,
  recentMarketRowsScan,
  recentMarketRowsScanPg,
} from './retentionMarketScan'
import {
  DATASET_SNAPSHOT_ELIGIBILITY_PG,
  EXECUTION_EVENT_ELIGIBILITY,
  EXECUTION_EVENT_ELIGIBILITY_PG,
  EXECUTION_INTENT_ELIGIBILITY,
  EXECUTION_INTENT_ELIGIBILITY_PG,
  EXECUTION_LEG_ELIGIBILITY,
  EXECUTION_LEG_ELIGIBILITY_PG,
  EXIT_SHADOW_LOG_ELIGIBILITY_PG,
  PENDING_BUY_RUNS_ELIGIBILITY_PG,
  STRATEGY_CANDIDATE_CONTEXTS_ELIGIBILITY_PG,
  fundamentalAnchorEligibility,
  fundamentalAnchorEligibilityPg,
  fundamentalAnchorScanEligibility,
  fundamentalAnchorScanEligibilityPg,
  pendingBuyItemsEligibilityPg,
  recentMarketRows,
  recentMarketRowsPg,
} from './retentionSourceProtection'

export const RETENTION_EXACT_DELETE_LOCK_TIMEOUT_PG_SQL = ({
  pgSql: "SET LOCAL lock_timeout = '5s'",
}).pgSql

export const RETENTION_EXACT_DELETE_ADVISORY_LOCK_PG_SQL = ({
  pgSql: "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))",
}).pgSql

const PG_ALLOWED_DOMAINS = new Set(['core', 'market', 'learning', 'ops', 'execution', 'paper', 'research'])

// Exact PG row-key column (`id` for INTEGER PRIMARY KEY / rowid-alias tables, `legacy_rowid` otherwise)
// for all 48 non-legacy production retention sources (single canonical owner; PR #934 duplicate removed).
export const PG_RETENTION_KEY_COLUMN_BY_TABLE: Readonly<Record<string, 'id' | 'legacy_rowid'>> = {
  // market
  stock_prices: 'id',
  technical_indicators: 'id',
  chip_data: 'id',
  margin_data: 'id',
  sector_flow: 'id',
  sector_flow_stocks: 'id',
  stock_theme_features: 'id',
  theme_signals: 'id',
  canonical_broker_rank_daily: 'legacy_rowid',
  canonical_fundamental_features: 'legacy_rowid',
  canonical_futures_daily: 'legacy_rowid',
  canonical_institutional_amount_daily: 'legacy_rowid',
  canonical_regime_context_daily: 'legacy_rowid',
  market_trading_sessions: 'legacy_rowid',
  // learning
  predictions: 'id',
  s12_replay_trade_outcomes: 'id',
  s12_structure_snapshots: 'id',
  canonical_selection_labels_v4: 'legacy_rowid',
  canonical_selection_outcomes_v1: 'legacy_rowid',
  dataset_snapshots: 'legacy_rowid',
  meta_shadow_decisions: 'legacy_rowid',
  persona_opinions: 'legacy_rowid',
  pit_factor_shadow_daily_v1: 'legacy_rowid',
  price_horizon_label_rejections_v1: 'legacy_rowid',
  price_horizon_labels_v1: 'legacy_rowid',
  price_horizon_labels_v2: 'legacy_rowid',
  selection_reference_snapshots_v1: 'legacy_rowid',
  strategy_candidate_contexts: 'legacy_rowid',
  strategy_decision_log: 'legacy_rowid',
  strategy_label_matrix_v4: 'legacy_rowid',
  // ops
  screener_funnel_items: 'id',
  price_horizon_projection_runs: 'legacy_rowid',
  // execution
  broker_execution_events: 'legacy_rowid',
  broker_execution_legs: 'legacy_rowid',
  broker_execution_intents: 'legacy_rowid',
  // paper
  exit_shadow_log: 'id',
  paper_decision_attribution: 'id',
  paper_execution_events: 'id',
  pending_buy_filter_audit: 'id',
  pending_buy_items: 'id',
  pending_buy_runs: 'id',
  // research
  backtest_results: 'id',
  monte_carlo_results: 'id',
  pbo_results: 'id',
  analysis_runs: 'legacy_rowid',
  pbo_attempt_receipts: 'legacy_rowid',
  strategy_mining_runs: 'legacy_rowid',
  // core
  daily_recommendations: 'id',
}

const MARKET_ANCHOR_KEY_BY_TABLE: Readonly<Record<string, 'stock_id' | 'symbol'>> = {
  stock_prices: 'stock_id',
  technical_indicators: 'stock_id',
  chip_data: 'symbol',
  margin_data: 'stock_id',
}

const NON_TRIVIAL_D1_PREDICATE_RE = /\b(?:SELECT|EXISTS|FROM|JOIN|WITH|INDEXED\s+BY)\b|(?<!legacy_)\browid\b|\+[A-Za-z_][A-Za-z0-9_]*\./i
const FORBIDDEN_PG_PREDICATE_RE = /\bINDEXED\s+BY\b|(?<!legacy_)\browid\b|\+[A-Za-z_][A-Za-z0-9_]*\./i

export interface PgRetentionSourceOptions {
  /** PG schema name matching `source.sourceDomain`. */
  pgDomain?: string
  /** PG row-key column replacing SQLite `rowid` (`id` for rowid-alias tables, `legacy_rowid` otherwise). */
  pgKeyColumn?: 'id' | 'legacy_rowid'
  /** Optional PG-qualified FROM clause override (for multi-table archive sources). */
  pgFromSql?: string
  /** Optional PG-qualified date expression override. */
  pgDateExpression?: string
  /** Optional PG-qualified key expression override. */
  pgKeyExpression?: string
  /** Optional PG-qualified eligibility predicate override. */
  pgEligibilitySql?: string
  /** Optional PG-qualified scan eligibility predicate override. */
  pgScanEligibilitySql?: string
  /** Optional PG-qualified archive scan override (`dateBoundSql` returns NULL when protected). */
  pgArchiveScan?: { eligibilitySql: string; dateBoundSql: string }
}

export function resolvePgRetentionDomain(source: RetentionArchiveSource, opts?: PgRetentionSourceOptions): string {
  const dom = opts?.pgDomain ?? source.sourceDomain
  if (!PG_ALLOWED_DOMAINS.has(dom)) throw new Error('retention_pg_domain_invalid')
  return dom
}

export function resolvePgRetentionTableName(source: RetentionArchiveSource): string | undefined {
  if (source.deleteTable) return source.deleteTable
  return /^[A-Za-z_][A-Za-z0-9_]*$/.test(source.fromSql) ? source.fromSql : undefined
}

export function resolvePgRetentionKeyColumn(source: RetentionArchiveSource, opts?: PgRetentionSourceOptions): 'id' | 'legacy_rowid' {
  const tableName = resolvePgRetentionTableName(source)
  const inferred = tableName ? PG_RETENTION_KEY_COLUMN_BY_TABLE[tableName] : undefined
  const col = opts?.pgKeyColumn ?? inferred
  if (col !== 'id' && col !== 'legacy_rowid') throw new Error('retention_pg_key_column_invalid')
  return col
}

export function qualifySimplePgTableRef(expr: string, tableName: string, domain: string): string {
  const qualified = `${domain}.${identifier(tableName)}`
  const quoted = identifier(tableName)
  return expr
    .replace(new RegExp(`(?<![A-Za-z0-9_.])"${tableName}"\\.`, 'g'), `${qualified}.`)
    .replace(new RegExp(`(?<![A-Za-z0-9_.])${tableName}\\.`, 'g'), `${qualified}.`)
    .replace(new RegExp(`^${tableName}$`), qualified)
    .replace(new RegExp(`^${quoted}$`), qualified)
}

function parseRecentMarketCount(sql: string): number {
  const m = sql.match(/\bOFFSET\s+(\d+)\b/i)
  return m ? Number(m[1]) + 1 : 500
}

function resolveKnownPgEligibility(
  _source: RetentionArchiveSource,
  domain: string,
  tableName: string | undefined,
  rawPredicate: string,
  kind: 'eligibility' | 'scan',
): string | null {
  if (domain === 'market' && tableName && tableName in MARKET_ANCHOR_KEY_BY_TABLE) {
    const key = MARKET_ANCHOR_KEY_BY_TABLE[tableName]
    const count = parseRecentMarketCount(rawPredicate)
    if (kind === 'eligibility' && rawPredicate === recentMarketRows(tableName, key, count)) {
      return recentMarketRowsPg(tableName, key, count)
    }
    if (kind === 'scan' && rawPredicate === recentMarketRowsScan(tableName, key, count)) {
      return recentMarketRowsScanPg(tableName, key, count)
    }
  }
  if (domain === 'market' && tableName === 'canonical_fundamental_features') {
    const m = rawPredicate.match(/^canonical_fundamental_features\.as_of_date\s*<\s*'(\d{4}-\d{2}-\d{2})'/)
    if (m) {
      const cutoff = m[1]
      if (kind === 'eligibility' && rawPredicate === fundamentalAnchorEligibility(cutoff)) {
        return fundamentalAnchorEligibilityPg(cutoff)
      }
      if (kind === 'scan' && rawPredicate === fundamentalAnchorScanEligibility(cutoff)) {
        return fundamentalAnchorScanEligibilityPg(cutoff)
      }
    }
  }
  if (domain === 'execution' && tableName === 'broker_execution_events' && rawPredicate === EXECUTION_EVENT_ELIGIBILITY) {
    return EXECUTION_EVENT_ELIGIBILITY_PG
  }
  if (domain === 'execution' && tableName === 'broker_execution_legs' && rawPredicate === EXECUTION_LEG_ELIGIBILITY) {
    return EXECUTION_LEG_ELIGIBILITY_PG
  }
  if (domain === 'execution' && tableName === 'broker_execution_intents' && rawPredicate === EXECUTION_INTENT_ELIGIBILITY) {
    return EXECUTION_INTENT_ELIGIBILITY_PG
  }
  if (domain === 'paper' && tableName === 'pending_buy_items') {
    const m = rawPredicate.match(
      /^EXISTS \(SELECT 1 FROM pending_buy_runs r WHERE r\.id = pending_buy_items\.run_id AND r\.trade_date < '(\d{4}-\d{2}-\d{2})'\)$/,
    )
    if (m) {
      return pendingBuyItemsEligibilityPg(m[1])
    }
  }
  if (domain === 'learning' && tableName === 'dataset_snapshots' && rawPredicate.includes('+dataset_snapshots.access_tier')) {
    return DATASET_SNAPSHOT_ELIGIBILITY_PG
  }
  if (domain === 'learning' && tableName === 'strategy_candidate_contexts' && rawPredicate.includes('strategy_decision_log')) {
    return STRATEGY_CANDIDATE_CONTEXTS_ELIGIBILITY_PG
  }
  if (domain === 'paper' && tableName === 'pending_buy_runs' && rawPredicate.includes('pending_buy_items') && rawPredicate.includes('pending_buy_filter_audit')) {
    return PENDING_BUY_RUNS_ELIGIBILITY_PG
  }
  if (domain === 'paper' && tableName === 'exit_shadow_log' && rawPredicate.includes('paper_positions')) {
    return EXIT_SHADOW_LOG_ELIGIBILITY_PG
  }
  return null
}

function resolveKnownPgArchiveScan(
  domain: string,
  tableName: string | undefined,
  archiveScan: { eligibilitySql: string; dateBoundSql: string },
): { eligibilitySql: string; dateBoundSql: string } | null {
  if (domain === 'market' && tableName && tableName in MARKET_ANCHOR_KEY_BY_TABLE) {
    const key = MARKET_ANCHOR_KEY_BY_TABLE[tableName]
    const count = parseRecentMarketCount(archiveScan.eligibilitySql)
    if (
      archiveScan.eligibilitySql === recentMarketRowsArchiveScan(tableName, key, count)
      && archiveScan.dateBoundSql === recentMarketRowsArchiveDateBound(tableName, key, count)
    ) {
      return {
        eligibilitySql: recentMarketRowsArchiveScanPg(tableName, key, count),
        dateBoundSql: recentMarketRowsArchiveDateBoundPg(tableName, key, count),
      }
    }
  }
  return null
}

export function resolvePgEligibilityPredicate(
  source: RetentionArchiveSource,
  domain: string,
  tableName: string | undefined,
  explicitPg: string | undefined,
  rawD1: string,
  kind: 'eligibility' | 'scan',
): string {
  if (explicitPg !== undefined) {
    if (FORBIDDEN_PG_PREDICATE_RE.test(explicitPg)) throw new Error('retention_pg_condition_invalid')
    return explicitPg
  }
  const known = resolveKnownPgEligibility(source, domain, tableName, rawD1, kind)
  if (known !== null) return known
  if (NON_TRIVIAL_D1_PREDICATE_RE.test(rawD1)) {
    throw new Error('retention_pg_condition_required')
  }
  return tableName ? qualifySimplePgTableRef(rawD1, tableName, domain) : rawD1
}

export function resolvePgCandidateScan(
  source: RetentionArchiveSource,
  domain: string,
  opts?: PgRetentionSourceOptions,
  cutoffParam = '$1',
): { eligibilitySql: string; upperBound: string } {
  const tableName = resolvePgRetentionTableName(source)
  if (opts?.pgArchiveScan || source.archiveScan) {
    let archiveScan = opts?.pgArchiveScan ?? null
    if (!archiveScan && source.archiveScan) {
      archiveScan = resolveKnownPgArchiveScan(domain, tableName, source.archiveScan)
      if (!archiveScan) {
        throw new Error('retention_pg_condition_required')
      }
    }
    if (
      FORBIDDEN_PG_PREDICATE_RE.test(archiveScan!.eligibilitySql)
      || FORBIDDEN_PG_PREDICATE_RE.test(archiveScan!.dateBoundSql)
    ) {
      throw new Error('retention_pg_condition_invalid')
    }
    // SQLite min(?, bound) propagates NULL (if bound is NULL, nothing is archivable).
    // PostgreSQL LEAST() ignores NULLs, so explicit NULL-propagation preserves exact parity.
    return {
      eligibilitySql: archiveScan!.eligibilitySql,
      upperBound: `CASE WHEN ${cutoffParam}::text IS NULL OR (${archiveScan!.dateBoundSql}) IS NULL THEN NULL ELSE LEAST(${cutoffParam}::text, (${archiveScan!.dateBoundSql})) END`,
    }
  }
  if (opts?.pgScanEligibilitySql !== undefined) {
    if (FORBIDDEN_PG_PREDICATE_RE.test(opts.pgScanEligibilitySql)) throw new Error('retention_pg_condition_invalid')
    return { eligibilitySql: opts.pgScanEligibilitySql, upperBound: cutoffParam }
  }
  if (opts?.pgEligibilitySql !== undefined) {
    if (FORBIDDEN_PG_PREDICATE_RE.test(opts.pgEligibilitySql)) throw new Error('retention_pg_condition_invalid')
    return { eligibilitySql: opts.pgEligibilitySql, upperBound: cutoffParam }
  }
  if (source.scanEligibilitySql !== undefined) {
    const elig = resolvePgEligibilityPredicate(source, domain, tableName, undefined, source.scanEligibilitySql, 'scan')
    return { eligibilitySql: elig, upperBound: cutoffParam }
  }
  const elig = resolvePgEligibilityPredicate(source, domain, tableName, undefined, source.eligibilitySql, 'eligibility')
  return { eligibilitySql: elig, upperBound: cutoffParam }
}

export function buildExactRetentionDeleteRowLockPg(
  domain: string,
  deleteTable: string,
  keyCol: 'id' | 'legacy_rowid',
): string {
  if (!PG_ALLOWED_DOMAINS.has(domain)) throw new Error('retention_pg_domain_invalid')
  if (keyCol !== 'id' && keyCol !== 'legacy_rowid') throw new Error('retention_pg_key_column_invalid')
  const keyIdent = identifier(keyCol)
  const qualifiedTable = `${domain}.${identifier(deleteTable)}`
  return ({
    pgSql: `SELECT ${keyIdent} FROM ${qualifiedTable} WHERE ${keyIdent} IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY ${keyIdent} ASC FOR UPDATE`,
  }).pgSql
}

export function buildExactRetentionDeletePg(
  source: RetentionArchiveSource,
  rows: Record<string, unknown>[],
  opts?: PgRetentionSourceOptions,
): {
  sql: string
  rowsJson: string
  lockTimeoutSql: string
  advisoryLockSql: string
  rowLockSql: string
  lockParams: [string, string]
} {
  if (!source.deleteTable || source.deleteKeyColumn !== 'rowid' || !rows.length || rows.length > 250) {
    throw new Error('retention_exact_delete_contract_invalid')
  }
  const domain = resolvePgRetentionDomain(source, opts)
  const keyCol = resolvePgRetentionKeyColumn(source, opts)
  const keyIdent = identifier(keyCol)
  const qualifiedTable = `${domain}.${identifier(source.deleteTable)}`
  const columns = Object.keys(rows[0]).filter((key) => key !== '__cursor_key' && key !== '__archive_date').sort()
  if (!columns.length) throw new Error('retention_exact_delete_empty_columns')
  const keys = new Set<number>()
  for (const row of rows) {
    if (!Number.isSafeInteger(row.__cursor_key) || keys.has(row.__cursor_key as number)) {
      throw new Error('retention_exact_delete_row_identity_invalid')
    }
    keys.add(row.__cursor_key as number)
    if (typeof row.__archive_date !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(row.__archive_date))
      throw new Error('retention_exact_delete_date_invalid')
    const currentColumns = Object.keys(row).filter((key) => key !== '__cursor_key' && key !== '__archive_date').sort()
    if (JSON.stringify(columns) !== JSON.stringify(currentColumns)) throw new Error('retention_exact_delete_schema_changed')
    for (const key of columns) {
      const value = row[key]
      if (!(value === null || typeof value === 'string' || (typeof value === 'number' && Number.isFinite(value) && (!Number.isInteger(value) || Number.isSafeInteger(value))))) {
        throw new Error('retention_exact_delete_value_unsupported')
      }
    }
  }
  const pgDateExpr = opts?.pgDateExpression ?? qualifySimplePgTableRef(source.dateExpression, source.deleteTable, domain)
  const pgEligibility = resolvePgEligibilityPredicate(
    source,
    domain,
    source.deleteTable,
    opts?.pgEligibilitySql,
    source.eligibilitySql,
    'eligibility',
  )
  const matches = columns
    .map((column) => `COALESCE(to_jsonb(${qualifiedTable}.${identifier(column)}), 'null'::jsonb) IS NOT DISTINCT FROM COALESCE(expected.value -> '${column}', 'null'::jsonb)`)
    .join(' AND ')
  const rowLockSql = buildExactRetentionDeleteRowLockPg(domain, source.deleteTable, keyCol)
  const sql = ({
    pgSql: `WITH expected AS MATERIALIZED (SELECT value FROM jsonb_array_elements($1::text::jsonb) AS j(value)),
    matched AS MATERIALIZED (
      SELECT ${qualifiedTable}.${keyIdent} AS row_key FROM ${qualifiedTable} JOIN expected
        ON ${qualifiedTable}.${keyIdent} = (expected.value ->> '__cursor_key')::bigint
       WHERE ${matches}
         AND ${pgDateExpr} < $2
         AND (${pgEligibility})
    )
    DELETE FROM __PG_TARGET__
     WHERE ${keyIdent} IN (SELECT row_key FROM matched)
       AND (SELECT COUNT(*) FROM matched) = (SELECT COUNT(*) FROM expected)
    RETURNING ${keyIdent} AS deleted_key`,
  }).pgSql.replace('__PG_TARGET__', qualifiedTable)
  const rowsJson = JSON.stringify(rows)
  if (new TextEncoder().encode(rowsJson).length > 1_900_000) throw new Error('retention_exact_delete_binding_too_large')
  return {
    sql,
    rowsJson,
    lockTimeoutSql: RETENTION_EXACT_DELETE_LOCK_TIMEOUT_PG_SQL,
    advisoryLockSql: RETENTION_EXACT_DELETE_ADVISORY_LOCK_PG_SQL,
    rowLockSql,
    lockParams: [domain, source.deleteTable],
  }
}

export function buildRetentionBacklogProbePg(
  source: RetentionArchiveSource,
  afterCursor: boolean,
  opts?: PgRetentionSourceOptions,
): string {
  const domain = resolvePgRetentionDomain(source, opts)
  const keyCol = resolvePgRetentionKeyColumn(source, opts)
  const tableName = resolvePgRetentionTableName(source)
  const scan = resolvePgCandidateScan(source, domain, opts)
  const pgFromSql = opts?.pgFromSql ?? (tableName ? qualifySimplePgTableRef(source.fromSql, tableName, domain) : `${domain}.${source.fromSql}`)
  const pgDateExpr = opts?.pgDateExpression ?? (tableName ? qualifySimplePgTableRef(source.dateExpression, tableName, domain) : source.dateExpression)
  const pgKeyExpr = opts?.pgKeyExpression ?? (
    tableName
      ? `${domain}.${identifier(tableName)}.${identifier(keyCol)}`
      : source.keyExpression.replace(/\.rowid\b/g, `.${identifier(keyCol)}`)
  )
  if (source.candidateDayOrder?.length && afterCursor) {
    return ({
      pgSql: `SELECT 1 AS "1" FROM ${pgFromSql} WHERE (${scan.eligibilitySql})
    AND ${pgDateExpr} < ${scan.upperBound}
    AND ${pgKeyExpr} NOT IN (SELECT (j.value)::bigint FROM jsonb_array_elements_text($2::text::jsonb) AS j(value)) LIMIT 1`,
    }).pgSql
  }
  const after = afterCursor
    ? `AND (${pgDateExpr} > $2 OR (${pgDateExpr} = $3 AND ${pgKeyExpr} > $4))`
    : ''
  return ({
    pgSql: `SELECT 1 AS "1" FROM ${pgFromSql} WHERE (${scan.eligibilitySql})
    AND ${pgDateExpr} < ${scan.upperBound} ${after} LIMIT 1`,
  }).pgSql
}

export function buildBoundedRetentionSelectPg(
  source: RetentionArchiveSource,
  columns: string[],
  opts?: PgRetentionSourceOptions,
): string {
  if (!source.deleteTable || source.deleteKeyColumn !== 'rowid' || !columns.length) {
    throw new Error('retention_bounded_select_contract_invalid')
  }
  const domain = resolvePgRetentionDomain(source, opts)
  const keyCol = resolvePgRetentionKeyColumn(source, opts)
  const keyIdent = identifier(keyCol)
  const qualifiedTable = `${domain}.${identifier(source.deleteTable)}`
  const scan = resolvePgCandidateScan(source, domain, opts)
  const pgDateExpr = opts?.pgDateExpression ?? qualifySimplePgTableRef(source.dateExpression, source.deleteTable, domain)
  const fields = columns.map((column) => {
    const keyBytes = new TextEncoder().encode(JSON.stringify(column)).length + 2
    return `(octet_length(COALESCE(to_jsonb(${qualifiedTable}.${identifier(column)}), 'null'::jsonb)::text) + ${keyBytes})`
  }).join(' + ')
  const colSelectList = columns.map((column) => `${qualifiedTable}.${identifier(column)}`).join(', ')
  const order = source.candidateDayOrder ?? []
  if (order.length) {
    if (source.archiveScan || source.scanEligibilitySql !== undefined)
      throw new Error('retention_two_stage_select_contract_invalid')
    const keys = order.map((column, i) => `${qualifiedTable}.${identifier(column)} AS __o${i}`).join(', ')
    const keyOrder = order.map((_, i) => `__o${i} ASC NULLS FIRST`).join(', ')
    return ({
      pgSql: `WITH day AS MATERIALIZED (
    SELECT ${pgDateExpr} AS d FROM ${qualifiedTable}
     WHERE (${scan.eligibilitySql}) AND ${pgDateExpr} < $1
     ORDER BY ${pgDateExpr} ASC LIMIT 1
  ), candidates AS MATERIALIZED (
    SELECT ${keyIdent} AS row_key, ${pgDateExpr} AS source_date, substr(${pgDateExpr}, 1, 10) AS archive_date,
           ${keys}, ((${fields}) + 256)::bigint AS row_bytes
      FROM ${qualifiedTable} WHERE (${scan.eligibilitySql}) AND ${pgDateExpr} = (SELECT d FROM day)
     ORDER BY ${keyOrder} LIMIT $2
  ), budgeted AS MATERIALIZED (
    SELECT *, (SUM(row_bytes) OVER (ORDER BY ${keyOrder}))::bigint AS total_bytes FROM candidates
  )
  SELECT ${qualifiedTable}.${keyIdent} AS __cursor_key, budgeted.archive_date AS __archive_date, ${colSelectList}
    FROM budgeted JOIN ${qualifiedTable} ON ${qualifiedTable}.${keyIdent} = budgeted.row_key
   WHERE budgeted.total_bytes <= $3 ORDER BY budgeted.source_date ASC, budgeted.row_key ASC`,
    }).pgSql
  }
  return ({
    pgSql: `WITH candidates AS MATERIALIZED (
    SELECT ${keyIdent} AS row_key, ${pgDateExpr} AS source_date, substr(${pgDateExpr}, 1, 10) AS archive_date,
           ((${fields}) + 256)::bigint AS row_bytes
      FROM ${qualifiedTable} WHERE (${scan.eligibilitySql}) AND ${pgDateExpr} < ${scan.upperBound}
     ORDER BY source_date ASC, row_key ASC LIMIT $2
  ), budgeted AS MATERIALIZED (
    SELECT *, (SUM(row_bytes) OVER (ORDER BY source_date ASC, row_key ASC))::bigint AS total_bytes FROM candidates
  )
  SELECT ${qualifiedTable}.${keyIdent} AS __cursor_key, budgeted.archive_date AS __archive_date, ${colSelectList}
    FROM budgeted JOIN ${qualifiedTable} ON ${qualifiedTable}.${keyIdent} = budgeted.row_key
   WHERE budgeted.total_bytes <= $3 ORDER BY budgeted.source_date ASC, budgeted.row_key ASC`,
  }).pgSql
}
