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

// Card #957 (P4 paper Batch 2): PG-native SQL lock contract & builders (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4):
// PG transactions executing `buildExactRetentionDeletePg` inspect multi-row counts (`COUNT(*)`)
// and cross-row eligibility anchors (`eligibilitySql`). They MUST first execute
// `RETENTION_EXACT_DELETE_LOCK_TIMEOUT_PG_SQL` and `RETENTION_EXACT_DELETE_ADVISORY_LOCK_PG_SQL`
// (parameterized on `(sourceDomain, deleteTable)`) as standalone first statements inside the
// same PG transaction so concurrent retention drains on the same `(domain, table)` serialize cleanly.
export const RETENTION_EXACT_DELETE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const RETENTION_EXACT_DELETE_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))"

const PG_ALLOWED_DOMAINS = new Set(['core', 'market', 'learning', 'ops', 'execution', 'paper', 'research'])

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

function resolvePgDomain(source: RetentionArchiveSource, opts?: PgRetentionSourceOptions): string {
  const dom = opts?.pgDomain ?? source.sourceDomain
  if (!PG_ALLOWED_DOMAINS.has(dom)) throw new Error('retention_pg_domain_invalid')
  return dom
}

function resolvePgKeyColumn(opts?: PgRetentionSourceOptions): 'id' | 'legacy_rowid' {
  const col = opts?.pgKeyColumn ?? 'id'
  if (col !== 'id' && col !== 'legacy_rowid') throw new Error('retention_pg_key_column_invalid')
  return col
}

function qualifySimpleTableRef(expr: string, tableName: string, domain: string): string {
  const qualified = `${domain}.${identifier(tableName)}`
  const quoted = identifier(tableName)
  return expr
    .replace(new RegExp(`(?<![A-Za-z0-9_.])"${tableName}"\\.`, 'g'), `${qualified}.`)
    .replace(new RegExp(`(?<![A-Za-z0-9_.])${tableName}\\.`, 'g'), `${qualified}.`)
    .replace(new RegExp(`^${tableName}$`), qualified)
    .replace(new RegExp(`^${quoted}$`), qualified)
}

function resolvePgCandidateScan(
  source: RetentionArchiveSource,
  domain: string,
  opts?: PgRetentionSourceOptions,
): { eligibilitySql: string; upperBound: string } {
  const archiveScan = opts?.pgArchiveScan ?? source.archiveScan
  if (archiveScan) {
    // SQLite min(?, bound) propagates NULL (if bound is NULL, nothing is archivable).
    // PostgreSQL LEAST() ignores NULLs, so explicit NULL-propagation preserves exact parity.
    return {
      eligibilitySql: archiveScan.eligibilitySql,
      upperBound: `CASE WHEN $1::text IS NULL OR (${archiveScan.dateBoundSql}) IS NULL THEN NULL ELSE LEAST($1::text, (${archiveScan.dateBoundSql})) END`,
    }
  }
  const rawElig = opts?.pgScanEligibilitySql ?? opts?.pgEligibilitySql ?? source.scanEligibilitySql ?? source.eligibilitySql
  const elig = source.deleteTable && !opts?.pgScanEligibilitySql && !opts?.pgEligibilitySql
    ? qualifySimpleTableRef(rawElig, source.deleteTable, domain)
    : rawElig
  return { eligibilitySql: elig, upperBound: '$1' }
}

export function buildExactRetentionDeletePg(
  source: RetentionArchiveSource,
  rows: Record<string, unknown>[],
  opts?: PgRetentionSourceOptions,
): { sql: string; rowsJson: string; lockTimeoutSql: string; advisoryLockSql: string; lockParams: [string, string] } {
  if (!source.deleteTable || source.deleteKeyColumn !== 'rowid' || !rows.length || rows.length > 250) {
    throw new Error('retention_exact_delete_contract_invalid')
  }
  const domain = resolvePgDomain(source, opts)
  const keyCol = resolvePgKeyColumn(opts)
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
  const pgDateExpr = opts?.pgDateExpression ?? qualifySimpleTableRef(source.dateExpression, source.deleteTable, domain)
  const pgEligibility = opts?.pgEligibilitySql ?? qualifySimpleTableRef(source.eligibilitySql, source.deleteTable, domain)
  const matches = columns
    .map((column) => `COALESCE(to_jsonb(${qualifiedTable}.${identifier(column)}), 'null'::jsonb) IS NOT DISTINCT FROM COALESCE(expected.value -> '${column}', 'null'::jsonb)`)
    .join(' AND ')
  const sql = ({
    pgSql: `WITH expected AS MATERIALIZED (SELECT value FROM jsonb_array_elements($1::jsonb) AS j(value)),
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
    lockParams: [domain, source.deleteTable],
  }
}

export function buildRetentionBacklogProbePg(
  source: RetentionArchiveSource,
  afterCursor: boolean,
  opts?: PgRetentionSourceOptions,
): string {
  const domain = resolvePgDomain(source, opts)
  const keyCol = resolvePgKeyColumn(opts)
  const scan = resolvePgCandidateScan(source, domain, opts)
  const pgFromSql = opts?.pgFromSql ?? (source.deleteTable ? qualifySimpleTableRef(source.fromSql, source.deleteTable, domain) : `${domain}.${source.fromSql}`)
  const pgDateExpr = opts?.pgDateExpression ?? (source.deleteTable ? qualifySimpleTableRef(source.dateExpression, source.deleteTable, domain) : source.dateExpression)
  const pgKeyExpr = opts?.pgKeyExpression ?? (
    source.deleteTable
      ? `${domain}.${identifier(source.deleteTable)}.${identifier(keyCol)}`
      : source.keyExpression.replace(/\.rowid\b/g, `.${identifier(keyCol)}`)
  )
  if (source.candidateDayOrder?.length && afterCursor) {
    return ({
      pgSql: `SELECT 1 AS "1" FROM ${pgFromSql} WHERE (${scan.eligibilitySql})
    AND ${pgDateExpr} < ${scan.upperBound}
    AND ${pgKeyExpr} NOT IN (SELECT (j.value)::bigint FROM jsonb_array_elements_text($2::jsonb) AS j(value)) LIMIT 1`,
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
  const domain = resolvePgDomain(source, opts)
  const keyCol = resolvePgKeyColumn(opts)
  const keyIdent = identifier(keyCol)
  const qualifiedTable = `${domain}.${identifier(source.deleteTable)}`
  const scan = resolvePgCandidateScan(source, domain, opts)
  const pgDateExpr = opts?.pgDateExpression ?? qualifySimpleTableRef(source.dateExpression, source.deleteTable, domain)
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
