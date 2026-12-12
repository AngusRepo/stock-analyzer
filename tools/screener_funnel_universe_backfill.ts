/**
 * One-off backfill (FUNNEL-BACKFILL-16191): re-insert the `universe` rows of
 * OPS_DB.screener_funnel_items that the pre-1b 5000-row persistence cap dropped,
 * sourced from each canonical run's untruncated R2 `screener_funnel` artifact
 * (index + leading chunk; the universe block is pushed first, so chunk 0 holds it).
 *
 * Default mode is DRY-RUN: read-only SELECT / EXPLAIN against stockvision-ops-db
 * and read-only R2 object gets. It prints per-day planned rows, totals, an
 * estimated D1 size / rows_written, and a plan checksum.
 *
 * Only symbols with no `universe` row for that run are inserted. Every INSERT is
 * guarded by NOT EXISTS on (run_id, symbol, stage) (idx_screener_funnel_items_run_symbol_stage),
 * so a re-run never duplicates rows.
 *
 * Writing is a production D1 write. It needs Wei go, a single executor, and BOTH
 *   --execute --confirm-plan <plan_checksum printed by a fresh dry-run>
 * The executor re-plans from scratch and refuses if the checksum differs. Writes are
 * batched and refused inside the ops-db write windows (Asia/Taipei):
 *   01:00-07:00  audit-json-retention archive cron rewrites screener_funnel_items
 *   21:45-23:25  post-market evening chain (screener writes screener_funnel_items)
 * The window is re-checked before every batch. RESUMING AFTER AN INTERRUPTION: rows already
 * inserted drop out of the plan, so the old checksum no longer matches. First re-run the
 * dry-run, review it, then pass its NEW plan_checksum to --confirm-plan; the old one is refused.
 * Execute also refuses unless every run's existing universe rows match the artifact exactly
 * (existing_row_parity.exact == checked). Inserted rows carry created_at = the run's
 * screener_funnel_runs.created_at so per-symbol timelines (ORDER BY created_at) keep
 * universe ahead of the later stages.
 *
 * Usage (from repo root):
 *   worker/node_modules/.bin/tsx tools/screener_funnel_universe_backfill.ts \
 *     --from 2026-09-01 --to 2026-11-30 --out-dir <dir>
 *   ... --execute --confirm-plan sha256:<hex>        (prod write; Wei go required)
 */
import { execFileSync } from 'node:child_process'
import { appendFileSync, mkdirSync, writeFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import {
  ARTIFACT_BUCKET,
  FUNNEL_ARTIFACT_SCHEMA,
  FUNNEL_INDEX_SCHEMA,
  OPS_DB,
  readUniverseBlock,
  sha256Hex,
  sqlString,
  type ArtifactFunnelItem,
} from './screener_l05_receipt_backfill'

export const UNIVERSE_STAGE = 'universe'
export const INSERT_COLUMNS = [
  'run_id', 'date', 'symbol', 'name', 'stage', 'decision', 'reason_code',
  'score_before', 'score_after', 'rank', 'evidence', 'created_at',
] as const
const SQLITE_DATETIME = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/
export const DEFAULT_BATCH_MAX_ROWS = 100
// D1 caps one SQL statement at 100 KB; stay well under it.
export const DEFAULT_BATCH_MAX_BYTES = 90_000
// [start, end) minutes after midnight, Asia/Taipei.
export const BLOCKED_WRITE_WINDOWS: ReadonlyArray<{ label: string; start: number; end: number }> = [
  { label: 'audit_json_archive_01:00-07:00', start: 60, end: 420 },
  { label: 'evening_chain_21:45-23:25', start: 21 * 60 + 45, end: 23 * 60 + 25 },
]
// Audit JSON archive / lifecycle thresholds on screener_funnel_items.evidence.
const AUDIT_ARCHIVE_MIN_BYTES = 1024
const LIFECYCLE_MIN_BYTES = 64
const LIFECYCLE_AGE_DAYS = 90

// ---------------------------------------------------------------------------
// Pure compute (unit tested in screener_funnel_universe_backfill.test.ts)
// ---------------------------------------------------------------------------

export interface UniverseRow {
  run_id: string
  date: string
  symbol: string
  name: string | null
  stage: typeof UNIVERSE_STAGE
  decision: string
  reason_code: string
  score_before: number | null
  score_after: number | null
  rank: number | null
  evidence: string
  /** screener_funnel_runs.created_at of the run, not the backfill wall clock. */
  created_at: string
}

function finiteOrNull(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null
}

/** Mirror of writeScreenerFunnel's INSERT binding for one artifact item. */
export function toUniverseRow(
  item: ArtifactFunnelItem & Record<string, unknown>,
  runId: string,
  date: string,
  runCreatedAt: string,
): UniverseRow {
  if (!SQLITE_DATETIME.test(runCreatedAt)) throw new Error(`run_created_at_invalid:${runId}`)
  const symbol = String(item.symbol ?? '').trim()
  const decision = typeof item.decision === 'string' ? item.decision : ''
  const reasonCode = typeof item.reasonCode === 'string' ? item.reasonCode : ''
  if (item.stage !== UNIVERSE_STAGE || !symbol || !decision || !reasonCode) {
    throw new Error(`artifact_universe_item_invalid:${symbol || '?'}`)
  }
  const name = typeof item.name === 'string' ? item.name : null
  return {
    run_id: runId,
    date,
    symbol,
    name,
    stage: UNIVERSE_STAGE,
    decision,
    reason_code: reasonCode,
    score_before: finiteOrNull(item.scoreBefore),
    score_after: finiteOrNull(item.scoreAfter),
    rank: finiteOrNull(item.rank),
    evidence: JSON.stringify(item.evidence ?? {}),
    created_at: runCreatedAt,
  }
}

export interface UniversePlan {
  artifactUniverse: UniverseRow[]
  missing: UniverseRow[]
  presentInD1: number
  d1SymbolsNotInArtifact: string[]
  duplicateArtifactSymbols: string[]
}

/** Rows to insert: artifact universe items whose symbol has no universe row in D1 for this run. */
export function planUniverseBackfill(
  artifactItems: readonly ArtifactFunnelItem[],
  d1UniverseSymbols: ReadonlySet<string>,
  runId: string,
  date: string,
  runCreatedAt: string,
): UniversePlan {
  const artifactUniverse: UniverseRow[] = []
  const seen = new Set<string>()
  const duplicates = new Set<string>()
  for (const item of artifactItems) {
    if (item?.stage !== UNIVERSE_STAGE) continue
    const row = toUniverseRow(item as ArtifactFunnelItem & Record<string, unknown>, runId, date, runCreatedAt)
    if (seen.has(row.symbol)) duplicates.add(row.symbol)
    seen.add(row.symbol)
    artifactUniverse.push(row)
  }
  const missing = duplicates.size ? [] : artifactUniverse.filter((row) => !d1UniverseSymbols.has(row.symbol))
  return {
    artifactUniverse,
    missing,
    presentInD1: artifactUniverse.length - artifactUniverse.filter((row) => !d1UniverseSymbols.has(row.symbol)).length,
    d1SymbolsNotInArtifact: [...d1UniverseSymbols].filter((symbol) => !seen.has(symbol)).sort(),
    duplicateArtifactSymbols: [...duplicates].sort(),
  }
}

function sqlValue(value: string | number | null): string {
  if (value === null) return 'NULL'
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new Error('non_finite_numeric_value')
    return String(value)
  }
  return sqlString(value)
}

export function rowValuesSql(row: UniverseRow): string {
  return `(${INSERT_COLUMNS.map((column) => sqlValue(row[column])).join(', ')})`
}

/**
 * Idempotent multi-row INSERT: a row is skipped when (run_id, symbol, stage) already
 * exists, which the run_symbol_stage index answers by SEARCH.
 */
export function insertBatchSql(rows: readonly UniverseRow[]): string {
  if (!rows.length) throw new Error('empty_batch')
  const columns = INSERT_COLUMNS.join(', ')
  const select = INSERT_COLUMNS.map((column, index) => `v.column${index + 1}`).join(', ')
  return [
    `INSERT INTO screener_funnel_items (${columns})`,
    `SELECT ${select}`,
    `  FROM (VALUES ${rows.map(rowValuesSql).join(',\n    ')}) AS v`,
    ' WHERE v.column5 = \'universe\' AND NOT EXISTS (',
    '   SELECT 1 FROM screener_funnel_items i',
    '    WHERE i.run_id = v.column1 AND i.symbol = v.column3 AND i.stage = v.column5)',
  ].join('\n')
}

/**
 * Q-8 (Card #631 PR-1 O-1): skip rows dated strictly below a released-date floor so
 * historical universe backfills cannot recreate rows already drained by ops_funnel_hot_v1.
 */
export function filterRowsAboveReleasedFloor(
  rows: readonly UniverseRow[],
  releasedDateFloor: string | null | undefined,
): { kept: UniverseRow[]; skippedBelowFloor: number } {
  if (!releasedDateFloor) return { kept: [...rows], skippedBelowFloor: 0 }
  if (!/^\d{4}-\d{2}-\d{2}$/.test(releasedDateFloor)) {
    throw new Error(`invalid_released_date_floor:${releasedDateFloor}`)
  }
  const kept = rows.filter((row) => row.date >= releasedDateFloor)
  return { kept, skippedBelowFloor: rows.length - kept.length }
}

/** Split rows into INSERT statements bounded by row count and SQL byte size. */
export function buildInsertBatches(
  rows: readonly UniverseRow[],
  maxRows = DEFAULT_BATCH_MAX_ROWS,
  maxBytes = DEFAULT_BATCH_MAX_BYTES,
  releasedDateFloor?: string | null,
): { sql: string; rows: UniverseRow[] }[] {
  const { kept } = filterRowsAboveReleasedFloor(rows, releasedDateFloor)
  const batches: { sql: string; rows: UniverseRow[] }[] = []
  let current: UniverseRow[] = []
  const flush = () => {
    if (current.length) batches.push({ sql: insertBatchSql(current), rows: current })
    current = []
  }
  for (const row of kept) {
    const single = insertBatchSql([row])
    if (Buffer.byteLength(single, 'utf8') > maxBytes) throw new Error(`row_exceeds_statement_limit:${row.run_id}:${row.symbol}`)
    if (current.length >= maxRows || Buffer.byteLength(insertBatchSql([...current, row]), 'utf8') > maxBytes) flush()
    current.push(row)
  }
  flush()
  return batches
}

/** Exact undo: these symbols had no universe row for the run before the backfill. */
export function rollbackDeleteSql(runId: string, symbols: readonly string[]): string {
  return `DELETE FROM screener_funnel_items WHERE run_id = ${sqlString(runId)} AND stage = 'universe' AND symbol IN (${symbols.map(sqlString).join(', ')});`
}

export interface RowSizeEstimate { tableBytes: number; indexBytes: number; indexEntries: number; auditArchiveEligible: boolean }

/** Rough SQLite footprint of one inserted row and its index entries (record header + varints ~ 24 B). */
export function estimateRowSize(row: UniverseRow): RowSizeEstimate {
  const text = (value: string | null) => (value == null ? 0 : Buffer.byteLength(value, 'utf8'))
  const createdAt = 19
  const rowid = 8
  const tableBytes = 24 + rowid + text(row.run_id) + text(row.date) + text(row.symbol) + text(row.name)
    + text(row.stage) + text(row.decision) + text(row.reason_code) + text(row.evidence) + createdAt
    + (row.score_before == null ? 0 : 8) + (row.score_after == null ? 0 : 8) + (row.rank == null ? 0 : 8)
  const auditArchiveEligible = text(row.evidence) > AUDIT_ARCHIVE_MIN_BYTES
  const indexKeys = [
    text(row.run_id) + text(row.stage) + text(row.decision), // idx_..._run
    text(row.symbol) + text(row.date), // idx_..._symbol
    text(row.date) + rowid, // idx_..._date_id
    text(row.run_id) + text(row.symbol) + text(row.stage) + createdAt, // idx_..._run_symbol_stage
    ...(auditArchiveEligible ? [text(row.date) + rowid] : []), // partial idx_..._audit_json_pending
  ]
  return {
    tableBytes,
    indexBytes: indexKeys.reduce((sum, key) => sum + key + rowid + 8, 0),
    indexEntries: indexKeys.length,
    auditArchiveEligible,
  }
}

/** Checksum binding the reviewed dry-run plan to the executed one: every written column. */
export function planChecksum(rows: readonly UniverseRow[]): string {
  const lines = rows.map((row) => JSON.stringify(INSERT_COLUMNS.map((column) => row[column])))
  return `sha256:${sha256Hex(lines.join('\n'))}`
}

/** Dates whose existing D1 universe rows do not all match the artifact (exact != checked). */
export function parityMismatchDates(records: readonly Record<string, unknown>[]): string[] {
  return records.filter((record) => {
    const parity = record.existing_row_parity as { checked?: unknown; exact?: unknown } | undefined
    return !parity || !Number.isInteger(parity.checked) || parity.exact !== parity.checked
  }).map((record) => String(record.date))
}

/** Taipei wall-clock minutes; null when writing is allowed, else the window label. */
export function blockedWriteWindow(now: Date): string | null {
  const parts = new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Asia/Taipei', hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
  }).formatToParts(now)
  const hour = Number(parts.find((part) => part.type === 'hour')?.value)
  const minute = Number(parts.find((part) => part.type === 'minute')?.value)
  const minutes = hour * 60 + minute
  return BLOCKED_WRITE_WINDOWS.find((window) => minutes >= window.start && minutes < window.end)?.label ?? null
}

export function isoDateOffset(date: string, days: number): string {
  const base = new Date(`${date}T00:00:00Z`)
  base.setUTCDate(base.getUTCDate() + days)
  return base.toISOString().slice(0, 10)
}

// ---------------------------------------------------------------------------
// I/O (read-only unless --execute --confirm-plan)
// ---------------------------------------------------------------------------

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const WORKER_DIR = join(REPO_ROOT, 'worker')
const WRANGLER_JS = join(WORKER_DIR, 'node_modules', 'wrangler', 'bin', 'wrangler.js')
const READ_ONLY_SQL = /^\s*(EXPLAIN\s+QUERY\s+PLAN\s+)?(SELECT|WITH)\b/i
const WRITE_KEYWORDS = /\b(INSERT|UPDATE|DELETE|REPLACE|DROP|ALTER|CREATE|VACUUM|ATTACH|PRAGMA)\b/i

interface D1Result { results: any[]; meta: { rows_read?: number; rows_written?: number; changes?: number } }

function wranglerD1(sql: string): D1Result {
  let out: string
  try {
    out = execFileSync(process.execPath, [
      WRANGLER_JS, 'd1', 'execute', OPS_DB, '--remote', '--json', '--command', sql,
    ], { cwd: WORKER_DIR, maxBuffer: 512 * 1024 * 1024, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] })
  } catch (error: any) {
    // Never echo the command line (it carries the SQL) or any credential-bearing stderr.
    throw new Error(`d1_execute_failed:exit=${error?.status ?? '?'}`)
  }
  const parsed = JSON.parse(out)
  const first = Array.isArray(parsed) ? parsed[0] : parsed
  if (!first?.success) throw new Error('d1_query_failed')
  return { results: first.results ?? [], meta: first.meta ?? {} }
}

function d1Read(sql: string): D1Result {
  if (!READ_ONLY_SQL.test(sql) || WRITE_KEYWORDS.test(sql.replace(/'(?:[^']|'')*'/g, "''"))) {
    throw new Error(`refusing_non_readonly_sql:${sql.slice(0, 60)}`)
  }
  const result = wranglerD1(sql)
  if (Number(result.meta.rows_written ?? 0) !== 0) throw new Error('unexpected_rows_written')
  return result
}

const explained = new Map<string, string[]>()
function readOnly(name: string, sql: string): D1Result {
  if (!explained.has(name)) {
    const details = d1Read(`EXPLAIN QUERY PLAN ${sql}`).results.map((row) => String(row.detail ?? ''))
    const scans = details.filter((detail) => /^SCAN\b/.test(detail.trim()) && !/^SCAN CONSTANT ROW/.test(detail.trim()))
    if (scans.length) throw new Error(`explain_scan_refused:${name}:${scans.join(' | ')}`)
    explained.set(name, details)
  }
  return d1Read(sql)
}

/** EXPLAIN QUERY PLAN of the real INSERT shape: plans only, writes nothing. */
function explainInsertTemplate(sample: UniverseRow): string[] {
  const sql = `EXPLAIN QUERY PLAN ${insertBatchSql([sample])}`
  if (!/^EXPLAIN QUERY PLAN INSERT INTO screener_funnel_items /.test(sql)) throw new Error('explain_insert_template_invalid')
  const result = wranglerD1(sql)
  if (Number(result.meta.rows_written ?? 0) !== 0 || Number(result.meta.changes ?? 0) !== 0) {
    throw new Error('explain_insert_template_changed_rows')
  }
  const details = result.results.map((row) => String(row.detail ?? ''))
  if (details.some((detail) => /^SCAN (i|screener_funnel_items)\b/.test(detail.trim()))) {
    throw new Error(`explain_insert_scan_refused:${details.join(' | ')}`)
  }
  if (!details.some((detail) => detail.includes('idx_screener_funnel_items_run_symbol_stage'))) {
    throw new Error(`explain_insert_index_unused:${details.join(' | ')}`)
  }
  return details
}

function r2Get(key: string): Buffer {
  try {
    return execFileSync(process.execPath, [
      WRANGLER_JS, 'r2', 'object', 'get', `${ARTIFACT_BUCKET}/${key}`, '--remote', '--pipe',
    ], { cwd: WORKER_DIR, maxBuffer: 1024 * 1024 * 1024, stdio: ['ignore', 'pipe', 'pipe'] })
  } catch (error: any) {
    throw new Error(`r2_get_failed:exit=${error?.status ?? '?'}`) // no bucket / key in the message
  }
}

function sleepMs(ms: number): void {
  if (ms > 0) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms)
}

const SQL = {
  canonicalRuns: (from: string, to: string) => `
    SELECT r.run_id, r.date, r.status, r.universe_count, r.created_at,
           json_extract(r.metadata, '$.l0DropReasonConservation.source_universe') AS source_universe
      FROM screener_funnel_runs r
      JOIN canonical_run_heads h
        ON h.run_id = r.run_id
       AND h.logical_run_key = 'screener:' || r.date || ':TW:production:market_screener'
     WHERE r.date >= ${sqlString(from)} AND r.date <= ${sqlString(to)}
     ORDER BY r.date`,
  pipelineRun: (runId: string) => `
    SELECT artifact_id FROM pipeline_runs WHERE run_id = ${sqlString(runId)}`,
  artifacts: (runId: string) => `
    SELECT artifact_id, r2_key, checksum, status, payload_deleted_at, schema_version, business_date
      FROM run_artifacts
     WHERE producer_run_id = ${sqlString(runId)} AND domain = 'screener_funnel'`,
  universeRows: (runId: string) => `
    SELECT symbol, decision, reason_code, length(CAST(evidence AS BLOB)) AS evidence_bytes
      FROM screener_funnel_items
     WHERE run_id = ${sqlString(runId)} AND stage = 'universe'`,
  indexes: `SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'screener_funnel_items' ORDER BY name`,
}

function flagValue(argv: string[], name: string): string | undefined {
  const index = argv.indexOf(name)
  return index >= 0 ? argv[index + 1] : undefined
}

interface RunPlan {
  run_id: string
  date: string
  rows: UniverseRow[]
  record: Record<string, unknown>
}

function planRun(run: any, today: string): RunPlan {
  const record: Record<string, unknown> = { date: run.date, run_id: run.run_id }
  if (run.status !== 'success') throw new Error(`canonical_run_not_success:${run.status}`)
  const pipelineArtifactId = readOnly('pipeline_run', SQL.pipelineRun(run.run_id)).results[0]?.artifact_id ?? null
  const candidates = readOnly('run_artifacts', SQL.artifacts(run.run_id)).results.filter((row) =>
    (row.schema_version === FUNNEL_ARTIFACT_SCHEMA || row.schema_version === FUNNEL_INDEX_SCHEMA)
    && row.business_date === run.date && !row.payload_deleted_at && row.status === 'ready')
  const artifact = candidates.find((row) => row.artifact_id === pipelineArtifactId)
    ?? (candidates.length === 1 ? candidates[0] : null)
  if (!artifact) throw new Error(`artifact_unresolved:candidates=${candidates.length}`)
  record.artifact_id = artifact.artifact_id
  const body = r2Get(artifact.r2_key)
  if (`sha256:${sha256Hex(body)}` !== artifact.checksum) throw new Error('artifact_checksum_mismatch')
  const envelope = JSON.parse(body.toString('utf8'))
  if (envelope?.schema_version !== artifact.schema_version) throw new Error('artifact_schema_mismatch')
  const block = readUniverseBlock(envelope, run.date, (key, expected) => {
    const child = r2Get(key)
    if (`sha256:${sha256Hex(child)}` !== expected) throw new Error('artifact_chunk_checksum_mismatch')
    return { json: JSON.parse(child.toString('utf8')), bytes: child.length }
  })
  if (!block.universe_block_complete) throw new Error('artifact_universe_block_incomplete')
  record.r2_objects_read = 1 + block.objects_read
  record.r2_bytes_read = body.length + block.bytes_read

  const d1Rows = readOnly('universe_rows', SQL.universeRows(run.run_id)).results
  const d1Symbols = new Set(d1Rows.map((row) => String(row.symbol).trim()))
  if (d1Symbols.size !== d1Rows.length) throw new Error('d1_duplicate_universe_rows')
  const plan = planUniverseBackfill(block.items, d1Symbols, run.run_id, run.date, String(run.created_at ?? ''))
  if (plan.duplicateArtifactSymbols.length) throw new Error(`artifact_duplicate_universe_symbols:${plan.duplicateArtifactSymbols.length}`)
  if (plan.d1SymbolsNotInArtifact.length) throw new Error(`d1_universe_symbols_not_in_artifact:${plan.d1SymbolsNotInArtifact.length}`)
  const universePass = plan.artifactUniverse.filter((row) => row.decision === 'pass').length
  if (universePass !== Number(run.universe_count)) throw new Error(`artifact_universe_pass_mismatch:${universePass}/${run.universe_count}`)
  if (run.source_universe != null && plan.artifactUniverse.length !== Number(run.source_universe)) {
    throw new Error(`artifact_source_universe_mismatch:${plan.artifactUniverse.length}/${run.source_universe}`)
  }
  // Parity of rows the worker already wrote vs. what this tool would write for them.
  const byArtifact = new Map(plan.artifactUniverse.map((row) => [row.symbol, row]))
  let parityExact = 0
  for (const row of d1Rows) {
    const expected = byArtifact.get(String(row.symbol).trim())!
    if (expected.decision === row.decision && expected.reason_code === row.reason_code
      && Buffer.byteLength(expected.evidence, 'utf8') === Number(row.evidence_bytes)) parityExact += 1
  }
  const sizes = plan.missing.map(estimateRowSize)
  const lifecycleAged = run.date < isoDateOffset(today, -LIFECYCLE_AGE_DAYS)
  Object.assign(record, {
    artifact_universe: plan.artifactUniverse.length,
    d1_universe_before: d1Rows.length,
    planned_rows: plan.missing.length,
    d1_universe_after: d1Rows.length + plan.missing.length,
    existing_row_parity: { checked: d1Rows.length, exact: parityExact },
    evidence_bytes: plan.missing.reduce((sum, row) => sum + Buffer.byteLength(row.evidence, 'utf8'), 0),
    est_table_bytes: sizes.reduce((sum, size) => sum + size.tableBytes, 0),
    est_index_bytes: sizes.reduce((sum, size) => sum + size.indexBytes, 0),
    est_rows_written: sizes.reduce((sum, size) => sum + 1 + size.indexEntries, 0),
    audit_archive_eligible_rows: sizes.filter((size) => size.auditArchiveEligible).length,
    lifecycle_backlog_rows: lifecycleAged
      ? plan.missing.filter((row) => Buffer.byteLength(row.evidence, 'utf8') > LIFECYCLE_MIN_BYTES).length
      : 0,
  })
  return { run_id: run.run_id, date: run.date, rows: plan.missing, record }
}

function executeRun(
  plan: RunPlan,
  outDir: string,
  pauseMs: number,
  totals: Record<string, number>,
  releasedDateFloor: string | null = null,
): void {
  const { kept } = filterRowsAboveReleasedFloor(plan.rows, releasedDateFloor)
  if (!kept.length) return
  const symbols = kept.map((row) => row.symbol)
  // Rollback first: these symbols had no universe row before, so deleting them restores the run exactly.
  for (let i = 0; i < symbols.length; i += 200) {
    appendFileSync(join(outDir, 'rollback_delete.sql'), `${rollbackDeleteSql(plan.run_id, symbols.slice(i, i + 200))}\n`)
  }
  let changes = 0
  for (const batch of buildInsertBatches(kept, undefined, undefined, releasedDateFloor)) {
    const blocked = blockedWriteWindow(new Date())
    if (blocked) throw new Error(`write_window_blocked:${blocked}`)
    const result = wranglerD1(batch.sql)
    changes += Number(result.meta.changes ?? 0)
    totals.rows_written_reported = (totals.rows_written_reported ?? 0) + Number(result.meta.rows_written ?? 0)
    sleepMs(pauseMs)
  }
  const after = readOnly('universe_rows', SQL.universeRows(plan.run_id)).results.length
  plan.record.executed_inserts = changes
  plan.record.d1_universe_verified_after = after
  if (after !== plan.record.d1_universe_after) throw new Error(`post_write_count_mismatch:${after}/${plan.record.d1_universe_after}`)
  totals.executed_inserts = (totals.executed_inserts ?? 0) + changes
}

function taipeiToday(): string {
  return new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Taipei' }).format(new Date())
}

async function main(argv: string[]): Promise<void> {
  if (argv.includes('--help')) {
    console.log(readmeText())
    return
  }
  const execute = argv.includes('--execute')
  const confirmPlan = flagValue(argv, '--confirm-plan')
  if (execute !== Boolean(confirmPlan)) throw new Error('--execute and --confirm-plan <sha256:...> must be given together')
  const from = flagValue(argv, '--from') ?? '2026-09-01'
  const to = flagValue(argv, '--to') ?? '2026-11-30'
  const explicitFloor = flagValue(argv, '--released-date-floor') ?? null
  let releasedDateFloor: string | null = explicitFloor && /^\d{4}-\d{2}-\d{2}$/.test(explicitFloor) ? explicitFloor : null
  if (!releasedDateFloor) {
    try {
      const floorRow = d1Read(
        `SELECT MAX(json_extract(i.evidence_json, '$.cutoff_date')) AS floor_date
           FROM data_retention_runs r
           JOIN data_retention_run_items i
             ON i.run_id = r.run_id
            AND i.dataset_id = 'hot-drain:screener_funnel_items'
          WHERE r.policy_id = 'ops_funnel_hot_v1'
            AND r.deleted_rows > 0
            AND i.deleted_rows > 0`,
      ).results[0] as { floor_date?: string | null } | undefined
      const detected = String(floorRow?.floor_date ?? '').trim()
      if (/^\d{4}-\d{2}-\d{2}$/.test(detected)) releasedDateFloor = detected
    } catch {
      releasedDateFloor = null
    }
  }
  const pauseMs = Math.max(0, Number(flagValue(argv, '--batch-pause-ms') ?? 250))
  const outDir = resolve(flagValue(argv, '--out-dir') ?? join(REPO_ROOT, 'output', 'screener_funnel_universe_backfill'))
  mkdirSync(outDir, { recursive: true })
  if (execute) {
    const blocked = blockedWriteWindow(new Date())
    if (blocked) throw new Error(`write_window_blocked:${blocked}`)
  }

  const started = Date.now()
  const today = taipeiToday()
  const runs = readOnly('canonical_runs', SQL.canonicalRuns(from, to)).results
  const indexes = d1Read(SQL.indexes).results.map((row) => String(row.name))
  const plans: RunPlan[] = []
  const failures: Record<string, unknown>[] = []
  for (const run of runs) {
    try {
      const plan = planRun(run, today)
      const filtered = filterRowsAboveReleasedFloor(plan.rows, releasedDateFloor)
      plan.rows = filtered.kept
      plan.record.skipped_below_released_floor = filtered.skippedBelowFloor
      plan.record.released_date_floor = releasedDateFloor
      plans.push(plan)
      console.error(`[universe-backfill] ${run.date} planned=${plan.rows.length} skipped_floor=${filtered.skippedBelowFloor} d1_before=${plan.record.d1_universe_before} artifact=${plan.record.artifact_universe}`)
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      failures.push({ date: run.date, run_id: run.run_id, error: message })
      console.error(`[universe-backfill] ${run.date} error=${message}`)
      if (message.startsWith('explain_scan_refused')) break
    }
  }
  const allRows = plans.flatMap((plan) => plan.rows)
  const checksum = planChecksum(allRows)
  const sumOf = (key: string) => plans.reduce((sum, plan) => sum + Number(plan.record[key] ?? 0), 0)
  const insertExplain = allRows.length ? explainInsertTemplate(allRows[0]) : []
  const batches = plans.reduce((sum, plan) => sum + (plan.rows.length ? buildInsertBatches(plan.rows).length : 0), 0)
  const totals: Record<string, number> = {
    canonical_runs: runs.length,
    runs_planned: plans.length,
    runs_failed: failures.length,
    days_with_rows: plans.filter((plan) => plan.rows.length > 0).length,
    planned_rows: allRows.length,
    insert_statements: batches,
    evidence_bytes: sumOf('evidence_bytes'),
    est_table_bytes: sumOf('est_table_bytes'),
    est_index_bytes: sumOf('est_index_bytes'),
    est_d1_bytes: sumOf('est_table_bytes') + sumOf('est_index_bytes'),
    est_rows_written: sumOf('est_rows_written'),
    audit_archive_eligible_rows: sumOf('audit_archive_eligible_rows'),
    lifecycle_backlog_rows: sumOf('lifecycle_backlog_rows'),
    r2_objects_read: sumOf('r2_objects_read'),
    r2_bytes_read: sumOf('r2_bytes_read'),
  }

  const parityMismatch = parityMismatchDates(plans.map((plan) => plan.record))
  totals.parity_mismatch_runs = parityMismatch.length

  if (execute) {
    if (failures.length) throw new Error(`execute_refused_plan_has_failures:${failures.length}`)
    // Existing rows must equal what this tool derives from the artifact, or the artifact is not the run's source.
    if (parityMismatch.length) throw new Error(`execute_refused_existing_row_parity:${parityMismatch.join(',')}`)
    if (checksum !== confirmPlan) throw new Error(`execute_refused_plan_checksum_changed:${checksum}`)
    for (const plan of plans) {
      if (!plan.rows.length) continue
      executeRun(plan, outDir, pauseMs, totals, releasedDateFloor)
      console.error(`[universe-backfill] ${plan.date} inserted=${plan.record.executed_inserts}`)
    }
  }

  const summary = {
    schema_version: 'screener-funnel-universe-backfill-plan-v1',
    mode: execute ? 'execute' : 'dry_run',
    generated_at: new Date().toISOString(),
    window: { from, to },
    plan_checksum: checksum,
    blocked_write_windows_taipei: BLOCKED_WRITE_WINDOWS.map((window) => window.label),
    totals: { ...totals, wall_ms: Date.now() - started },
    screener_funnel_items_indexes: indexes,
    explain_plans: { ...Object.fromEntries(explained), insert_template: insertExplain },
    per_day: plans.map((plan) => plan.record),
    failures,
  }
  writeFileSync(join(outDir, execute ? 'execute_summary.json' : 'plan_summary.json'), `${JSON.stringify(summary, null, 2)}\n`)
  console.log(JSON.stringify({
    mode: summary.mode,
    plan_checksum: checksum,
    totals: summary.totals,
    per_day: plans.map((plan) => ({ date: plan.date, planned_rows: plan.rows.length })),
    failures,
  }, null, 2))
}

function readmeText(): string {
  return `screener_funnel_universe_backfill (FUNNEL-BACKFILL-16191)

Dry-run (default): read-only ops-db SELECT/EXPLAIN (SCAN plans refused) + R2 object
gets of each canonical run's screener_funnel artifact (index + leading chunk).
Writes plan_summary.json to --out-dir and prints per-day planned rows + plan_checksum.

Execute: --execute --confirm-plan <plan_checksum from a fresh dry-run>. Production
D1 write: Wei go + single executor. Batched idempotent INSERT ... WHERE NOT EXISTS,
refused inside 01:00-07:00 and 21:45-23:25 Asia/Taipei (re-checked per batch).
rollback_delete.sql is written to --out-dir before each run's inserts.
`
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  main(process.argv.slice(2)).catch((error) => {
    console.error(error instanceof Error ? error.message : error)
    process.exitCode = 1
  })
}
