import { paperExecutionNow } from './paperExecutionScope'
import type { Bindings } from '../types'
import { databaseForDataDomain, shadowDatabaseForDataDomain } from './dataDomainRegistry'
import {
  SELECTION_REFERENCE_CONTRACT_VERSION,
  SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS,
} from './selectionReferenceEvidence'
import { loadCoreStockIdentitiesByIds, type CoreStockIdentity } from './stockIdentityMarketBridge'
import { verifiedCanonicalSessions } from './canonicalSessionIntegrity'
import { isTwEquityLimitDownClose } from './twEquityMarketContract'

// Label semantics are unchanged: retain valid historic evidence. Recompute only
// horizons whose entry/exit identity differs after source-calendar restoration.
export const PRICE_HORIZON_PROJECTION_VERSION = 'price_horizon_v4_finlab_canonical_adjusted_price_lineage'
export const STRATEGY_MULTI_HORIZON_PROJECTION_VERSION = 'strategy_multi_horizon_price_v2_finlab_canonical_adjusted_price_lineage'
export const STRATEGY_EVIDENCE_HORIZON_DAYS = [3, 5, 10] as const
export const PRICE_HORIZON_SOURCE = 'canonical_market_daily:finlab_adjusted_price_lineage'
const MIN_SESSION_SAMPLE_SIZE = 100
export const DEFAULT_LOOKBACK_DAYS = 120
export const REBASE_STALE_V1_MAX_DATES = 10
export const REBASE_STALE_V2_MAX_DATES_PER_HORIZON = 8
const DEFAULT_MAX_SIGNAL_DATES = 60
const DEFAULT_MAX_PROCESS_DATES = 8
const RECENT_PRIORITY_SIGNAL_DATES = 2
const INCOMPLETE_RETRY_DAYS = 7
const UPSERT_ROWS_PER_STATEMENT = 8
const D1_BATCH_STATEMENTS = 20

type PriceRow = {
  stock_id: number
  open: number | null
  close: number | null
  adj_close: number | null
}

type CanonicalPriceRow = Omit<PriceRow, 'stock_id'> & {
  stock_id: string
  source: string
  lineage_json: string
}

export type PriceHorizonLabel = {
  stockId: number
  priceDate: string
  entryDate: string
  entryRawOpen: number
  entryAdjustmentFactor: number
  exitDate: string
  exitRawClose: number
  exitAdjustmentFactor: number
}

export type PriceHorizonRejection = {
  stockId: number
  priceDate: string
  entryDate: string
  exitDate: string
  reason: string
}

export type RebaseRepairLedgerEntry = {
  runId: string
  kbreakDates: string[]
  markedAt: string
  markedAtMs: number
}

export type RebaseStaleLedgerProgress = Record<string, { stale: number; processed: number }>

export type RebaseStaleOptions = {
  ledgers: RebaseRepairLedgerEntry[]
  maxStaleDates?: number
}

export type PriceHorizonProjectionResult = {
  runId: string
  eligibleSignalDates: number
  processedSignalDates: number
  skippedCompleteDates: number
  deferredSignalDates: number
  candidateCount: number
  materializedCount: number
  rejectedCount: number
  breadthMaterializedCount: number
  status: 'success' | 'complete_with_rejections'
  summary: string
  processedHorizonKeys?: Array<{ signalDate: string; horizonDays: number }>
  rebaseStaleProcessed?: number
  rebaseStaleByLedger?: RebaseStaleLedgerProgress
}

export type StrategyMultiHorizonProjectionResult = {
  horizons: number[]
  eligibleSignalDates: number
  processedSignalDates: number
  skippedCompleteDates: number
  deferredSignalDates: number
  candidateCount: number
  materializedCount: number
  rejectedCount: number
  status: 'success' | 'complete_with_rejections'
  summary: string
  processedHorizonKeys?: Array<{ signalDate: string; horizonDays: number }>
  rebaseStaleProcessed?: number
  rebaseStaleByLedger?: RebaseStaleLedgerProgress
}

type ObservedSession = { session_date: string; sample_size: number }

export type PriceHorizonRow = {
  signal_date: string
  entry_date: string
  exit_date: string
}

export type PriceHorizonProjectionStatusRow = PriceHorizonRow & {
  status: string
  projection_version: string
  updated_at: string
}

function parseSqliteTimestampMs(value: string): number {
  const trimmed = String(value ?? '').trim()
  if (!trimmed) return Number.NaN
  const normalized = trimmed.includes('T')
    ? trimmed
    : `${trimmed.replace(' ', 'T')}Z`
  return Date.parse(normalized)
}

export function isStatusStaleForRebaseLedger(
  status: Pick<PriceHorizonProjectionStatusRow, 'status' | 'entry_date' | 'exit_date' | 'updated_at'>,
  ledger: RebaseRepairLedgerEntry,
): boolean {
  if (status.status !== 'success') return false
  const updatedMs = parseSqliteTimestampMs(status.updated_at)
  if (!Number.isFinite(updatedMs) || !Number.isFinite(ledger.markedAtMs)) return false
  if (!(updatedMs < ledger.markedAtMs)) return false
  return ledger.kbreakDates.some((b) => status.entry_date < b && b <= status.exit_date)
}

export async function loadPendingRebaseRepairLedgers(
  opsDb: D1Database,
  businessDate: string,
): Promise<RebaseRepairLedgerEntry[]> {
  try {
    const { results } = await opsDb.prepare(`
      SELECT run_id, kbreak_dates_json, COALESCE(applied_at, created_at) AS marked_at
        FROM canonical_adjusted_rebase_repairs_v1
       WHERE labels_done_at IS NULL AND business_date <= ?
       ORDER BY business_date ASC, run_id ASC
    `).bind(businessDate).all<{
      run_id: string
      kbreak_dates_json: string
      marked_at: string
    }>()
    return (results ?? []).map((row) => {
      let kbreakDates: string[] = []
      try {
        const parsed = JSON.parse(String(row.kbreak_dates_json ?? '[]'))
        if (Array.isArray(parsed)) {
          kbreakDates = [...new Set(parsed.map((item) => String(item ?? '').trim()).filter((d) => /^\d{4}-\d{2}-\d{2}$/.test(d)))].sort()
        }
      } catch {
        kbreakDates = []
      }
      const markedAt = String(row.marked_at ?? '')
      return {
        runId: String(row.run_id),
        kbreakDates,
        markedAt,
        markedAtMs: parseSqliteTimestampMs(markedAt),
      }
    })
  } catch (error) {
    if (/no such table.*canonical_adjusted_rebase_repairs_v1/i.test(String(error))) {
      return []
    }
    throw error
  }
}

export async function markCompletedRebaseRepairLedgers(
  opsDb: D1Database,
  ledgers: RebaseRepairLedgerEntry[],
  progressList: Array<RebaseStaleLedgerProgress | undefined>,
): Promise<number> {
  if (!ledgers.length) return 0
  let completed = 0
  for (const ledger of ledgers) {
    let staleTotal = 0
    let processedTotal = 0
    for (const progress of progressList) {
      const entry = progress?.[ledger.runId]
      if (!entry) continue
      staleTotal += entry.stale
      processedTotal += entry.processed
    }
    if (staleTotal === processedTotal) {
      await opsDb.prepare(`
        UPDATE canonical_adjusted_rebase_repairs_v1
           SET labels_done_at = CURRENT_TIMESTAMP
         WHERE run_id = ? AND labels_done_at IS NULL
      `).bind(ledger.runId).run()
      completed += 1
    }
  }
  return completed
}

export function planPriceHorizonWork(
  horizons: PriceHorizonRow[],
  statuses: PriceHorizonProjectionStatusRow[],
  options: {
    force?: boolean
    maxProcessDates?: number
    nowMs?: number
    projectionVersion?: string
    rebaseStale?: RebaseStaleOptions
  } = {},
): {
  work: PriceHorizonRow[]
  skippedCompleteDates: number
  deferredSignalDates: number
  staleSignalDates: string[]
  staleLedgerRunsBySignalDate: Record<string, string[]>
  staleCountsByLedger: Record<string, number>
} {
  const force = options.force === true
  const maxProcessDates = Math.max(1, Math.floor(options.maxProcessDates ?? DEFAULT_MAX_PROCESS_DATES))
  const retryAfterMs = INCOMPLETE_RETRY_DAYS * 86400_000
  const nowMs = options.nowMs ?? paperExecutionNow()
  const projectionVersion = options.projectionVersion ?? PRICE_HORIZON_PROJECTION_VERSION
  const ledgers = options.rebaseStale?.ledgers ?? []
  const maxStaleDates = Math.max(0, Math.floor(options.rebaseStale?.maxStaleDates ?? REBASE_STALE_V1_MAX_DATES))
  const statusByDate = new Map(statuses.map((row) => [row.signal_date, row]))
  const pending: PriceHorizonRow[] = []
  const stalePending: PriceHorizonRow[] = []
  const staleLedgerRunsBySignalDate: Record<string, string[]> = {}
  const staleCountsByLedger: Record<string, number> = {}
  for (const ledger of ledgers) staleCountsByLedger[ledger.runId] = 0
  let skippedCompleteDates = 0
  let retryDeferredDates = 0

  for (const horizon of horizons) {
    const status = statusByDate.get(horizon.signal_date)
    const sameContract = status
      && status.entry_date === horizon.entry_date
      && status.exit_date === horizon.exit_date
      && status.projection_version === projectionVersion
    if (!force && sameContract && status.status === 'success') {
      const matchedRuns = ledgers
        .filter((ledger) => isStatusStaleForRebaseLedger(status, ledger))
        .map((ledger) => ledger.runId)
      if (matchedRuns.length > 0) {
        stalePending.push(horizon)
        staleLedgerRunsBySignalDate[horizon.signal_date] = matchedRuns
        for (const runId of matchedRuns) {
          staleCountsByLedger[runId] = (staleCountsByLedger[runId] ?? 0) + 1
        }
        continue
      }
      skippedCompleteDates += 1
      continue
    }
    if (!force && sameContract && status.status === 'incomplete') {
      const updatedAt = parseSqliteTimestampMs(status.updated_at)
      if (Number.isFinite(updatedAt) && nowMs - updatedAt < retryAfterMs) {
        retryDeferredDates += 1
        continue
      }
    }
    pending.push(horizon)
  }

  const ascending = [...pending].sort((left, right) => left.signal_date.localeCompare(right.signal_date))
  const recentCount = Math.min(RECENT_PRIORITY_SIGNAL_DATES, maxProcessDates, ascending.length)
  const recent = recentCount > 0 ? ascending.slice(-recentCount).reverse() : []
  const recentDates = new Set(recent.map((row) => row.signal_date))
  const backlog = ascending
    .filter((row) => !recentDates.has(row.signal_date))
    .slice(0, Math.max(0, maxProcessDates - recent.length))
  const staleAscending = [...stalePending].sort((left, right) => left.signal_date.localeCompare(right.signal_date))
  const staleWork = staleAscending.slice(0, maxStaleDates)
  const work = [...recent, ...staleWork, ...backlog]
  return {
    work,
    skippedCompleteDates,
    deferredSignalDates: retryDeferredDates + (pending.length - recent.length - backlog.length) + (stalePending.length - staleWork.length),
    staleSignalDates: staleWork.map((row) => row.signal_date),
    staleLedgerRunsBySignalDate,
    staleCountsByLedger,
  }
}

async function materializeMissingMarketBreadth(
  db: D1Database,
  sessions: ObservedSession[],
  limit: number,
): Promise<number> {
  if (sessions.length < 2) return 0
  const firstDate = sessions[0].session_date
  const lastDate = sessions[sessions.length - 1].session_date
  const { results: completeRows } = await db.prepare(`
    SELECT date
      FROM market_breadth
     WHERE date >= ? AND date <= ?
       AND sample_size IS NOT NULL
       AND limit_down_count IS NOT NULL
  `).bind(firstDate, lastDate).all<{ date: string }>()
  const complete = new Set((completeRows ?? []).map((row) => row.date))
  const missing = new Set(
    sessions
      .slice(1)
      .filter((row) => !complete.has(row.session_date))
      .slice(0, Math.max(1, limit))
      .map((row) => row.session_date),
  )
  let materialized = 0
  for (let index = 1; index < sessions.length; index += 1) {
    const row = sessions[index]
    if (!missing.has(row.session_date)) continue
    const previousDate = sessions[index - 1]?.session_date
    if (!previousDate) continue
    // Limit-down needs the tick-ceil band of the previous close, so count per row here.
    const { results: pairs } = await db.prepare(`
      SELECT cur.close AS close, prev.close AS prev_close
      FROM stock_prices cur INDEXED BY idx_prices_date_stock
      JOIN stock_prices prev
        ON prev.stock_id = cur.stock_id AND prev.date = ?
     WHERE cur.date = ? AND cur.close > 0 AND prev.close > 0
    `).bind(previousDate, row.session_date).all<{ close: number; prev_close: number }>()
    const sampleSize = pairs?.length ?? 0
    if (sampleSize < MIN_SESSION_SAMPLE_SIZE) continue
    let advanceCount = 0
    let declineCount = 0
    let unchangedCount = 0
    let limitDownCount = 0
    for (const pair of pairs ?? []) {
      const close = Number(pair.close)
      const previous = Number(pair.prev_close)
      if (close > previous) advanceCount += 1
      else if (close < previous) declineCount += 1
      else unchangedCount += 1
      if (isTwEquityLimitDownClose(close, previous)) limitDownCount += 1
    }
    await db.prepare(`
      INSERT INTO market_breadth (
        date, advance_count, decline_count, unchanged_count, advance_ratio,
        sample_size, limit_down_count
      ) VALUES (?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(date) DO UPDATE SET
        advance_count=excluded.advance_count,
        decline_count=excluded.decline_count,
        unchanged_count=excluded.unchanged_count,
        advance_ratio=excluded.advance_ratio,
        sample_size=excluded.sample_size,
        limit_down_count=excluded.limit_down_count
    `).bind(
      row.session_date,
      advanceCount,
      declineCount,
      unchangedCount,
      sampleSize > 0 ? advanceCount / sampleSize : null,
      sampleSize,
      limitDownCount,
    ).run()
    materialized += 1
  }
  return materialized
}

function isoDate(value: string, name: string): string {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) throw new Error(`invalid_${name}:${value}`)
  return value
}

function shiftDate(value: string, days: number): string {
  const date = new Date(`${value}T00:00:00.000Z`)
  date.setUTCDate(date.getUTCDate() + days)
  return date.toISOString().slice(0, 10)
}

function positive(value: unknown): number | null {
  const number = Number(value)
  return Number.isFinite(number) && number > 0 ? number : null
}

function adjustmentFactor(row: PriceRow | undefined): number | null {
  const close = positive(row?.close)
  const adjustedClose = positive(row?.adj_close)
  if (!close || !adjustedClose) return null
  return adjustedClose / close
}

export function buildPriceHorizonObservations(
  candidateStockIds: number[],
  priceDate: string,
  entryDate: string,
  exitDate: string,
  entryRows: PriceRow[],
  exitRows: PriceRow[],
): { labels: PriceHorizonLabel[]; rejections: PriceHorizonRejection[] } {
  const entryByStock = new Map(entryRows.map((row) => [Number(row.stock_id), row]))
  const exitByStock = new Map(exitRows.map((row) => [Number(row.stock_id), row]))
  const labels: PriceHorizonLabel[] = []
  const rejections: PriceHorizonRejection[] = []

  for (const stockId of [...new Set(candidateStockIds.map(Number))].sort((a, b) => a - b)) {
    const entry = entryByStock.get(stockId)
    const exit = exitByStock.get(stockId)
    const entryOpen = positive(entry?.open)
    const exitClose = positive(exit?.close)
    const entryFactor = adjustmentFactor(entry)
    const exitFactor = adjustmentFactor(exit)
    let reason = ''
    if (!entry) reason = 'entry_price_row_missing'
    else if (!exit) reason = 'exit_price_row_missing'
    else if (!entryOpen) reason = 'entry_open_invalid'
    else if (!exitClose) reason = 'exit_close_invalid'
    else if (!entryFactor) reason = 'entry_adjustment_factor_invalid'
    else if (!exitFactor) reason = 'exit_adjustment_factor_invalid'

    if (reason) {
      rejections.push({ stockId, priceDate, entryDate, exitDate, reason })
      continue
    }
    labels.push({
      stockId,
      priceDate,
      entryDate,
      entryRawOpen: entryOpen!,
      entryAdjustmentFactor: entryFactor!,
      exitDate,
      exitRawClose: exitClose!,
      exitAdjustmentFactor: exitFactor!,
    })
  }
  return { labels, rejections }
}

function chunks<T>(rows: T[], size: number): T[][] {
  const output: T[][] = []
  for (let index = 0; index < rows.length; index += size) output.push(rows.slice(index, index + size))
  return output
}

async function executeStatementBatches(
  db: D1Database,
  statements: D1PreparedStatement[],
): Promise<void> {
  for (const group of chunks(statements, D1_BATCH_STATEMENTS)) {
    if (group.length) await db.batch(group)
  }
}

export const PRICE_HORIZON_STATUS_DATE_CHUNK_SIZE = 40

export async function loadProjectionStatuses(
  db: D1Database,
  horizons: PriceHorizonRow[],
): Promise<PriceHorizonProjectionStatusRow[]> {
  if (!horizons.length) return []
  const dates = [...new Set(horizons.map((row) => row.signal_date))]
  const rows: PriceHorizonProjectionStatusRow[] = []
  for (const dateChunk of chunks(dates, PRICE_HORIZON_STATUS_DATE_CHUNK_SIZE)) {
    const placeholders = dateChunk.map(() => '?').join(',')
    const { results } = await db.prepare(`
      SELECT signal_date, entry_date, exit_date, status, projection_version, updated_at
        FROM price_horizon_projection_status
       WHERE signal_date IN (${placeholders})
    `).bind(...dateChunk).all<PriceHorizonProjectionStatusRow>()
    rows.push(...(results ?? []))
  }
  return rows
}

async function loadPriceRows(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  date: string,
  identities: Map<number, CoreStockIdentity>,
): Promise<PriceRow[]> {
  const { results } = await databaseForDataDomain(env, 'market').prepare(`
    SELECT stock_id, open, close, adj_close, source, lineage_json
      FROM canonical_market_daily
     WHERE date = ?
       AND source IN ('finlab.price', 'finlab.rotc_price')
       AND open IS NOT NULL
       AND close IS NOT NULL
       AND adj_close IS NOT NULL
  `).bind(date).all<CanonicalPriceRow>()
  const canonicalRows = results ?? []
  const identityBySymbol = new Map([...identities.values()].map((row) => [row.symbol, row]))
  return canonicalRows.flatMap((row) => {
    const identity = identityBySymbol.get(String(row.stock_id))
    if (!identity) return []
    return [{
      stock_id: identity.id,
      open: row.open,
      close: row.close,
      adj_close: row.adj_close,
    }]
  })
}

/**
 * Archived (past the predictions hot window) ensemble stock ids per prediction_date. Callers pass
 * retentionPredictionsReader.readArchivedEnsembleStockDates; it is injected, not imported, so the
 * native Paper bundle that includes this module does not pull in the retention reader.
 */
export type ArchivedEnsembleStockDates = (startDate: string, endDate: string) => Promise<Map<string, Set<number>>>

type CandidateIdentityCoverage = {
  stockIds: number[]
  referenceRows: number
  identifiedReferenceRows: number
}

export async function loadCandidateSignalDates(
  db: D1Database,
  startDate: string,
  endDate: string,
  archivedEnsemble?: ArchivedEnsembleStockDates,
): Promise<Set<string>> {
  const result = await db.prepare(`
    SELECT DISTINCT signal_date
      FROM (
        SELECT signal_date
          FROM selection_reference_snapshots_v1
         WHERE signal_date >= ? AND signal_date <= ? AND hard_gate_passed=1
        UNION ALL
        SELECT snapshot_date AS signal_date
          FROM allocator_ev_feature_snapshots
         WHERE snapshot_date >= ? AND snapshot_date <= ?
        UNION ALL
        SELECT snapshot_date AS signal_date
          FROM allocator_ev_oof_snapshots
         WHERE snapshot_date >= ? AND snapshot_date <= ?
        UNION ALL
        SELECT prediction_date AS signal_date
          FROM predictions
         WHERE prediction_date >= ? AND prediction_date <= ? AND model_name='ensemble'
      )
  `).bind(startDate, endDate, startDate, endDate, startDate, endDate, startDate, endDate).all<{ signal_date: string }>()
  // Production D1 accepts at most five compound SELECT terms. Keep retained
  // label dates in a second bounded query rather than dropping their coverage.
  const retained = await db.prepare(`
    SELECT DISTINCT price_date AS signal_date FROM price_horizon_labels_v1
     WHERE price_date >= ? AND price_date <= ?
    UNION
    SELECT DISTINCT price_date AS signal_date FROM price_horizon_labels_v2
     WHERE price_date >= ? AND price_date <= ?
  `).bind(startDate, endDate, startDate, endDate).all<{ signal_date: string }>()
  // Ensemble prediction dates past the 120-day hot window come from the archive manifests.
  const archived = archivedEnsemble ? [...(await archivedEnsemble(startDate, endDate)).keys()] : []
  return new Set([...(result.results ?? []), ...(retained.results ?? [])]
    .map((row) => String(row.signal_date ?? '').slice(0, 10)).filter(Boolean).concat(archived))
}

export async function loadCandidateStockIds(db: D1Database, signalDate: string, horizonDays?: number,
  archivedEnsemble?: ArchivedEnsembleStockDates): Promise<CandidateIdentityCoverage> {
  const reference = await db.prepare(`
    SELECT COUNT(DISTINCT symbol) reference_rows,
           COUNT(DISTINCT CASE WHEN stock_id IS NOT NULL THEN symbol END) identified_reference_rows
      FROM selection_reference_snapshots_v1
     WHERE signal_date=? AND hard_gate_passed=1 AND feature_contract_version IN (?, ?)
  `).bind(
    signalDate, ...SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS,
  ).first<{
    reference_rows: number
    identified_reference_rows: number
  }>()
  const { results } = await db.prepare(`
    SELECT DISTINCT stock_id
      FROM (
        SELECT stock_id
          FROM selection_reference_snapshots_v1
         WHERE signal_date = ? AND hard_gate_passed = 1 AND feature_contract_version IN (?, ?)
        UNION ALL
        SELECT stock_id
          FROM allocator_ev_feature_snapshots
         WHERE snapshot_date = ?
        UNION ALL
        SELECT stock_id
          FROM allocator_ev_oof_snapshots
         WHERE snapshot_date = ?
        UNION ALL
        SELECT stock_id
          FROM predictions
         WHERE prediction_date = ? AND model_name = 'ensemble'
      )
     WHERE stock_id IS NOT NULL
     ORDER BY stock_id
  `).bind(
    signalDate, ...SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS,
    signalDate, signalDate, signalDate,
  ).all<{ stock_id: number }>()
  // Established labels survive hot-reference retention or membership changes.
  // A horizon repair must validate those identities too, otherwise an old
  // wrong label can remain behind while the date is marked successful.
  const existing = horizonDays == null
    ? await db.prepare('SELECT stock_id FROM price_horizon_labels_v1 WHERE price_date=?').bind(signalDate).all<{ stock_id: number }>()
    : await db.prepare('SELECT stock_id FROM price_horizon_labels_v2 WHERE price_date=? AND horizon_days=?').bind(signalDate, horizonDays).all<{ stock_id: number }>()
  // An old signal date (forced mature-evidence recovery) keeps its archived ensemble candidates.
  const archived = archivedEnsemble ? [...((await archivedEnsemble(signalDate, signalDate)).get(signalDate) ?? [])]
    .map((stock_id) => ({ stock_id })) : []
  return {
    stockIds: [...new Set([...(results ?? []), ...(existing.results ?? []), ...archived].map((row) => Number(row.stock_id))
      .filter((value) => Number.isInteger(value) && value > 0))].sort((a, b) => a - b),
    referenceRows: Number(reference?.reference_rows ?? 0),
    identifiedReferenceRows: Number(reference?.identified_reference_rows ?? 0),
  }
}

async function upsertLabels(db: D1Database, rows: PriceHorizonLabel[]): Promise<void> {
  const statements = chunks(rows, UPSERT_ROWS_PER_STATEMENT).map((group) => {
    const values = group.map(() => '(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)').join(', ')
    const params = group.flatMap((row) => [
      row.stockId, row.priceDate, row.entryDate, row.entryRawOpen, row.entryAdjustmentFactor,
      row.exitDate, row.exitRawClose, row.exitAdjustmentFactor, row.exitDate,
      PRICE_HORIZON_SOURCE, PRICE_HORIZON_PROJECTION_VERSION,
    ])
    return db.prepare(`
      INSERT INTO price_horizon_labels_v1 (
        stock_id, price_date, entry_date, entry_raw_open, entry_adjustment_factor,
        exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date,
        source, projection_version
      ) VALUES ${values}
      ON CONFLICT(stock_id, price_date) DO UPDATE SET
        entry_date=excluded.entry_date,
        entry_raw_open=excluded.entry_raw_open,
        entry_adjustment_factor=excluded.entry_adjustment_factor,
        exit_date=excluded.exit_date,
        exit_raw_close=excluded.exit_raw_close,
        exit_adjustment_factor=excluded.exit_adjustment_factor,
        outcome_known_date=excluded.outcome_known_date,
        source=excluded.source,
        projection_version=excluded.projection_version,
        materialized_at=CURRENT_TIMESTAMP
    `).bind(...params)
  })
  await executeStatementBatches(db, statements)
}

async function upsertRejections(db: D1Database, rows: PriceHorizonRejection[]): Promise<void> {
  const statements = chunks(rows, UPSERT_ROWS_PER_STATEMENT).map((group) => {
    const values = group.map(() => '(?, ?, ?, ?, ?, ?, ?)').join(', ')
    const params = group.flatMap((row) => [
      row.stockId, row.priceDate, row.entryDate, row.exitDate, row.reason,
      PRICE_HORIZON_SOURCE, PRICE_HORIZON_PROJECTION_VERSION,
    ])
    return db.prepare(`
      INSERT INTO price_horizon_label_rejections_v1 (
        stock_id, price_date, entry_date, exit_date, rejection_reason, source, projection_version
      ) VALUES ${values}
      ON CONFLICT(stock_id, price_date) DO UPDATE SET
        entry_date=excluded.entry_date,
        exit_date=excluded.exit_date,
        rejection_reason=excluded.rejection_reason,
        source=excluded.source,
        projection_version=excluded.projection_version,
        updated_at=CURRENT_TIMESTAMP
    `).bind(...params)
  })
  await executeStatementBatches(db, statements)
}

async function deleteResolvedRejections(db: D1Database, priceDate: string, stockIds: number[]): Promise<void> {
  const statements = chunks(stockIds, 80).map((group) => {
    const placeholders = group.map(() => '?').join(',')
    return db.prepare(`
      DELETE FROM price_horizon_label_rejections_v1
       WHERE price_date = ? AND stock_id IN (${placeholders})
    `).bind(priceDate, ...group)
  })
  await executeStatementBatches(db, statements)
}

async function deleteRejectedLabels(db: D1Database, priceDate: string, stockIds: number[]): Promise<void> {
  const statements = chunks(stockIds, 80).map((group) => {
    const placeholders = group.map(() => '?').join(',')
    return db.prepare(`
      DELETE FROM price_horizon_labels_v1
       WHERE price_date = ? AND stock_id IN (${placeholders})
    `).bind(priceDate, ...group)
  })
  await executeStatementBatches(db, statements)
}

/**
 * Signal/entry/exit sessions; binds start, end, outcome-as-of, limit. session_date is the
 * table's PRIMARY KEY, so the former `SELECT DISTINCT` CTE was a no-op that hid the index:
 * prod 2026-11-30: 1.84M rows read per call vs 6.5K for the same 361 rows.
 */
export function priceHorizonSessionsSql(exitOffset: number): string {
  if (!Number.isSafeInteger(exitOffset) || exitOffset < 0) throw new Error('price_horizon_exit_offset_invalid')
  return `
      WITH horizons AS (
        SELECT s.session_date AS signal_date,
               (SELECT e.session_date FROM finlab_source_sessions_v1 e
                 WHERE e.session_date > s.session_date ORDER BY e.session_date LIMIT 1) AS entry_date,
               (SELECT x.session_date FROM finlab_source_sessions_v1 x
                 WHERE x.session_date > s.session_date ORDER BY x.session_date LIMIT 1 OFFSET ${exitOffset}) AS exit_date
          FROM finlab_source_sessions_v1 s
         WHERE s.session_date >= ? AND s.session_date <= ?
      )
      SELECT signal_date, entry_date, exit_date
        FROM horizons
       WHERE entry_date IS NOT NULL AND exit_date IS NOT NULL AND exit_date <= ?
       ORDER BY signal_date DESC
       LIMIT ?
    `
}

export async function materializePriceHorizonLabels(
  env: Bindings,
  options: {
    startDate?: string
    endDate?: string
    outcomeAsOfDate?: string
    maxSignalDates?: number
    maxProcessDates?: number
    force?: boolean
    /** Candidate dates/ids older than the predictions hot window (see ArchivedEnsembleStockDates). */
    archivedEnsemble?: ArchivedEnsembleStockDates
    rebaseStale?: RebaseStaleOptions
  } = {},
): Promise<PriceHorizonProjectionResult> {
  const today = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
  const outcomeAsOfDate = isoDate(options.outcomeAsOfDate ?? today, 'outcome_as_of_date')
  const endDate = isoDate(options.endDate ?? outcomeAsOfDate, 'end_date')
  const startDate = isoDate(options.startDate ?? shiftDate(endDate, -DEFAULT_LOOKBACK_DAYS), 'start_date')
  if (startDate > endDate || endDate > outcomeAsOfDate) throw new Error('invalid_price_horizon_date_range')
  const maxSignalDates = Math.max(1, Math.min(Number(options.maxSignalDates ?? DEFAULT_MAX_SIGNAL_DATES), 260))
  const maxProcessDates = Math.max(1, Math.min(Number(options.maxProcessDates ?? DEFAULT_MAX_PROCESS_DATES), 40))
  const runId = `price-horizon-${startDate}-${endDate}-${paperExecutionNow().toString(36)}`
  const marketDb = databaseForDataDomain(env, 'market')
  const learningDb = databaseForDataDomain(env, 'learning')
  const opsDb = databaseForDataDomain(env, 'ops')

  await opsDb.prepare(`
    UPDATE price_horizon_projection_runs
       SET status='error', last_error='stale_projection_run_superseded', completed_at=CURRENT_TIMESTAMP
     WHERE status='running' AND started_at < datetime('now', '-15 minutes')
  `).run()
  await opsDb.prepare(`
    INSERT INTO price_horizon_projection_runs (
      run_id, start_date, end_date, outcome_as_of_date, status
    ) VALUES (?, ?, ?, ?, 'running')
  `).bind(runId, startDate, endDate, outcomeAsOfDate).run()

  try {
    const sessionStart = shiftDate(startDate, -14)
    // Validate even cached/successful labels: the old calendar could omit an
    // entire trading date and still report a successful projection.
    const verifiedSessions = await verifiedCanonicalSessions(marketDb, sessionStart, outcomeAsOfDate)
    const observedSessions = verifiedSessions.map(row => ({ session_date: row.session_date, sample_size: row.price_count }))
    for (const group of chunks(observedSessions ?? [], 20)) {
      const statements = group.map((row) => marketDb.prepare(`
        INSERT INTO market_trading_sessions (session_date, source, sample_size)
        VALUES (?, ?, ?)
        ON CONFLICT(session_date) DO UPDATE SET
          source=excluded.source,
          sample_size=excluded.sample_size,
          materialized_at=CURRENT_TIMESTAMP
      `).bind(row.session_date, PRICE_HORIZON_SOURCE, Number(row.sample_size)))
      if (statements.length) await marketDb.batch(statements)
    }
    const breadthMaterializedCount = await materializeMissingMarketBreadth(
      marketDb,
      observedSessions ?? [],
      maxSignalDates,
    )

    const { results: horizonRows } = await marketDb.prepare(priceHorizonSessionsSql(4)).bind(startDate, endDate, outcomeAsOfDate, maxSignalDates).all<{
      signal_date: string
      entry_date: string
      exit_date: string
    }>()

    const candidateSignalDates = await loadCandidateSignalDates(learningDb, startDate, endDate, options.archivedEnsemble)
    const horizons = (horizonRows ?? []).filter((row) => candidateSignalDates.has(row.signal_date))
    const existingStatuses = await loadProjectionStatuses(opsDb, horizons)
    const plan = planPriceHorizonWork(horizons, existingStatuses, {
      force: options.force,
      maxProcessDates,
      rebaseStale: options.rebaseStale
        ? { ledgers: options.rebaseStale.ledgers, maxStaleDates: options.rebaseStale.maxStaleDates ?? REBASE_STALE_V1_MAX_DATES }
        : undefined,
    })
    let processedSignalDates = 0
    const skippedCompleteDates = plan.skippedCompleteDates
    const deferredSignalDates = plan.deferredSignalDates
    let candidateCount = 0
    let materializedCount = 0
    let rejectedCount = 0
    let rebaseStaleProcessed = 0
    const rebaseStaleByLedger: RebaseStaleLedgerProgress = {}
    for (const [runId, stale] of Object.entries(plan.staleCountsByLedger)) {
      rebaseStaleByLedger[runId] = { stale, processed: 0 }
    }
    const processedHorizonKeys: Array<{ signalDate: string; horizonDays: number }> = []

    for (const horizon of plan.work) {
      const candidateCoverage = await loadCandidateStockIds(learningDb, horizon.signal_date, undefined, options.archivedEnsemble)
      const candidates = candidateCoverage.stockIds
      if (
        candidateCoverage.referenceRows > 0
        && candidateCoverage.identifiedReferenceRows !== candidateCoverage.referenceRows
      ) {
        throw new Error(
          `price_horizon_reference_identity_incomplete:${horizon.signal_date}:${candidateCoverage.identifiedReferenceRows}/${candidateCoverage.referenceRows}`,
        )
      }
      if (candidates.length === 0) {
        throw new Error(`price_horizon_candidate_identity_empty:${horizon.signal_date}`)
      }

      const identities = await loadCoreStockIdentitiesByIds(env, candidates)
      const [entryRows, exitRows] = await Promise.all([
        loadPriceRows(env, horizon.entry_date, identities),
        loadPriceRows(env, horizon.exit_date, identities),
      ])
      const observations = buildPriceHorizonObservations(
        candidates,
        horizon.signal_date,
        horizon.entry_date,
        horizon.exit_date,
        entryRows,
        exitRows,
      )
      await upsertLabels(learningDb, observations.labels)
      await upsertRejections(learningDb, observations.rejections)
      await deleteResolvedRejections(
        learningDb,
        horizon.signal_date,
        observations.labels.map((row) => row.stockId),
      )
      await deleteRejectedLabels(
        learningDb,
        horizon.signal_date,
        observations.rejections.map((row) => row.stockId),
      )
      // Explicit rejections are terminal unavailable outcomes, not missing projection work.
      const status = 'success'
      await opsDb.prepare(`
        INSERT INTO price_horizon_projection_status (
          signal_date, entry_date, exit_date, candidate_count, materialized_count,
          rejected_count, status, source, projection_version
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(signal_date) DO UPDATE SET
          entry_date=excluded.entry_date,
          exit_date=excluded.exit_date,
          candidate_count=excluded.candidate_count,
          materialized_count=excluded.materialized_count,
          rejected_count=excluded.rejected_count,
          status=excluded.status,
          source=excluded.source,
          projection_version=excluded.projection_version,
          updated_at=CURRENT_TIMESTAMP
      `).bind(
        horizon.signal_date, horizon.entry_date, horizon.exit_date, candidates.length,
        observations.labels.length, observations.rejections.length, status,
        PRICE_HORIZON_SOURCE, PRICE_HORIZON_PROJECTION_VERSION,
      ).run()
      processedSignalDates += 1
      processedHorizonKeys.push({ signalDate: horizon.signal_date, horizonDays: 5 })
      const matchedStaleRuns = plan.staleLedgerRunsBySignalDate[horizon.signal_date]
      if (matchedStaleRuns?.length) {
        rebaseStaleProcessed += 1
        for (const ledgerRunId of matchedStaleRuns) {
          if (rebaseStaleByLedger[ledgerRunId]) rebaseStaleByLedger[ledgerRunId].processed += 1
        }
      }
      candidateCount += candidates.length
      materializedCount += observations.labels.length
      rejectedCount += observations.rejections.length
    }

    const status = rejectedCount > 0 ? 'complete_with_rejections' : 'success'
    await opsDb.prepare(`
      UPDATE price_horizon_projection_runs
         SET eligible_signal_dates=?, processed_signal_dates=?, skipped_complete_dates=?,
             candidate_count=?, materialized_count=?, rejected_count=?, status=?,
             completed_at=CURRENT_TIMESTAMP
       WHERE run_id=?
    `).bind(
      horizons.length, processedSignalDates, skippedCompleteDates,
      candidateCount, materializedCount, rejectedCount, status, runId,
    ).run()
    const summary = [
      `price_horizon_projection run_id=${runId}`,
      `eligible_dates=${horizons.length}`,
      `processed_dates=${processedSignalDates}`,
      `skipped_complete_dates=${skippedCompleteDates}`,
      `deferred_dates=${deferredSignalDates}`,
      `candidates=${candidateCount}`,
      `materialized=${materializedCount}`,
      `rejected=${rejectedCount}`,
      `breadth_materialized=${breadthMaterializedCount}`,
      `status=${status}`,
    ].join(' ')
    return {
      runId,
      eligibleSignalDates: horizons.length,
      processedSignalDates,
      skippedCompleteDates,
      deferredSignalDates,
      candidateCount,
      materializedCount,
      rejectedCount,
      breadthMaterializedCount,
      status,
      summary,
      processedHorizonKeys,
      rebaseStaleProcessed,
      rebaseStaleByLedger,
    }
  } catch (error) {
    await opsDb.prepare(`
      UPDATE price_horizon_projection_runs
         SET status='error', last_error=?, completed_at=CURRENT_TIMESTAMP
       WHERE run_id=?
    `).bind(String(error), runId).run().catch(() => undefined)
    throw error
  }
}

async function upsertMultiHorizonLabels(
  db: D1Database,
  horizonDays: number,
  rows: PriceHorizonLabel[],
): Promise<void> {
  const statements = chunks(rows, UPSERT_ROWS_PER_STATEMENT).map((group) => {
    const values = group.map(() => '(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)').join(', ')
    const params = group.flatMap((row) => [
      row.stockId, row.priceDate, horizonDays, row.entryDate, row.entryRawOpen,
      row.entryAdjustmentFactor, row.exitDate, row.exitRawClose, row.exitAdjustmentFactor,
      row.exitDate, PRICE_HORIZON_SOURCE, STRATEGY_MULTI_HORIZON_PROJECTION_VERSION,
    ])
    return db.prepare(`
      INSERT INTO price_horizon_labels_v2 (
        stock_id, price_date, horizon_days, entry_date, entry_raw_open,
        entry_adjustment_factor, exit_date, exit_raw_close, exit_adjustment_factor,
        outcome_known_date, source, projection_version
      ) VALUES ${values}
      ON CONFLICT(stock_id, price_date, horizon_days) DO UPDATE SET
        entry_date=excluded.entry_date,
        entry_raw_open=excluded.entry_raw_open,
        entry_adjustment_factor=excluded.entry_adjustment_factor,
        exit_date=excluded.exit_date,
        exit_raw_close=excluded.exit_raw_close,
        exit_adjustment_factor=excluded.exit_adjustment_factor,
        outcome_known_date=excluded.outcome_known_date,
        source=excluded.source,
        projection_version=excluded.projection_version,
        materialized_at=CURRENT_TIMESTAMP
    `).bind(...params)
  })
  await executeStatementBatches(db, statements)
}

async function upsertMultiHorizonRejections(
  db: D1Database,
  horizonDays: number,
  rows: PriceHorizonRejection[],
): Promise<void> {
  const statements = chunks(rows, UPSERT_ROWS_PER_STATEMENT).map((group) => {
    const values = group.map(() => '(?, ?, ?, ?, ?, ?, ?, ?)').join(', ')
    const params = group.flatMap((row) => [
      row.stockId, row.priceDate, horizonDays, row.entryDate, row.exitDate,
      row.reason, PRICE_HORIZON_SOURCE, STRATEGY_MULTI_HORIZON_PROJECTION_VERSION,
    ])
    return db.prepare(`
      INSERT INTO price_horizon_label_rejections_v2 (
        stock_id, price_date, horizon_days, entry_date, exit_date,
        rejection_reason, source, projection_version
      ) VALUES ${values}
      ON CONFLICT(stock_id, price_date, horizon_days) DO UPDATE SET
        entry_date=excluded.entry_date,
        exit_date=excluded.exit_date,
        rejection_reason=excluded.rejection_reason,
        source=excluded.source,
        projection_version=excluded.projection_version,
        updated_at=CURRENT_TIMESTAMP
    `).bind(...params)
  })
  await executeStatementBatches(db, statements)
}

export async function deleteResolvedMultiHorizonRejections(
  db: D1Database, horizonDays: number, signalDate: string, stockIds: number[],
): Promise<void> {
  // Same exact identities; <=92 binds instead of one remote statement per stock.
  const statements = chunks(stockIds, 90).map(ids => db.prepare(`
    DELETE FROM price_horizon_label_rejections_v2
     WHERE price_date=? AND horizon_days=? AND stock_id IN (${ids.map(() => '?').join(',')})
  `).bind(signalDate, horizonDays, ...ids))
  await executeStatementBatches(db, statements)
}

export async function deleteRejectedMultiHorizonLabels(
  db: D1Database, horizonDays: number, rows: PriceHorizonRejection[],
): Promise<void> {
  await executeStatementBatches(db, rows.map(row => db.prepare(`
    DELETE FROM price_horizon_labels_v2 WHERE stock_id=? AND price_date=? AND horizon_days=?
  `).bind(row.stockId, row.priceDate, horizonDays)))
}

export async function materializeStrategyMultiHorizonPriceLabels(
  env: Bindings,
  options: {
    startDate?: string
    endDate?: string
    outcomeAsOfDate?: string
    maxSignalDates?: number
    maxProcessDates?: number
    force?: boolean
    /** Candidate dates/ids older than the predictions hot window (see ArchivedEnsembleStockDates). */
    archivedEnsemble?: ArchivedEnsembleStockDates
    rebaseStale?: RebaseStaleOptions
  } = {},
): Promise<StrategyMultiHorizonProjectionResult> {
  const today = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
  const outcomeAsOfDate = isoDate(options.outcomeAsOfDate ?? today, 'outcome_as_of_date')
  const endDate = isoDate(options.endDate ?? outcomeAsOfDate, 'end_date')
  const startDate = isoDate(options.startDate ?? shiftDate(endDate, -DEFAULT_LOOKBACK_DAYS), 'start_date')
  if (startDate > endDate || endDate > outcomeAsOfDate) throw new Error('invalid_multi_horizon_date_range')
  const maxSignalDates = Math.max(1, Math.min(Number(options.maxSignalDates ?? DEFAULT_MAX_SIGNAL_DATES), 260))
  const maxProcessDates = Math.max(1, Math.min(Number(options.maxProcessDates ?? DEFAULT_MAX_PROCESS_DATES), 40))
  const marketDb = databaseForDataDomain(env, 'market')
  const sourceLearningDb = databaseForDataDomain(env, 'learning')
  const targetLearningDb = shadowDatabaseForDataDomain(env, 'learning') ?? sourceLearningDb
  const sourceOpsDb = databaseForDataDomain(env, 'ops')
  const targetOpsDb = shadowDatabaseForDataDomain(env, 'ops') ?? sourceOpsDb
  const candidateSignalDates = await loadCandidateSignalDates(sourceLearningDb, startDate, endDate, options.archivedEnsemble)
  await verifiedCanonicalSessions(marketDb, startDate, outcomeAsOfDate)
  let eligibleSignalDates = 0
  let processedSignalDates = 0
  let skippedCompleteDates = 0
  let deferredSignalDates = 0
  let candidateCount = 0
  let materializedCount = 0
  let rejectedCount = 0
  let rebaseStaleProcessed = 0
  const rebaseStaleByLedger: RebaseStaleLedgerProgress = {}
  for (const ledger of options.rebaseStale?.ledgers ?? []) {
    rebaseStaleByLedger[ledger.runId] = { stale: 0, processed: 0 }
  }
  const processedHorizonKeys: Array<{ signalDate: string; horizonDays: number }> = []

  for (const horizonDays of STRATEGY_EVIDENCE_HORIZON_DAYS) {
    const exitOffset = horizonDays - 1
    const horizonResult = await marketDb.prepare(priceHorizonSessionsSql(exitOffset)).bind(startDate, endDate, outcomeAsOfDate, maxSignalDates).all<PriceHorizonRow>()
    const horizons = (horizonResult.results ?? []).filter((row) => candidateSignalDates.has(row.signal_date))
    eligibleSignalDates += horizons.length
    const statusResult = horizons.length
      ? await targetOpsDb.prepare(`
          SELECT signal_date, entry_date, exit_date, status, projection_version, updated_at
            FROM price_horizon_projection_status_v2
           WHERE horizon_days=? AND signal_date >= ? AND signal_date <= ?
        `).bind(horizonDays, startDate, endDate).all<PriceHorizonProjectionStatusRow>()
      : { results: [] as PriceHorizonProjectionStatusRow[] }
    const plan = planPriceHorizonWork(horizons, statusResult.results ?? [], {
      force: options.force,
      maxProcessDates,
      projectionVersion: STRATEGY_MULTI_HORIZON_PROJECTION_VERSION,
      rebaseStale: options.rebaseStale
        ? {
            ledgers: options.rebaseStale.ledgers,
            maxStaleDates: options.rebaseStale.maxStaleDates ?? REBASE_STALE_V2_MAX_DATES_PER_HORIZON,
          }
        : undefined,
    })
    for (const [ledgerRunId, stale] of Object.entries(plan.staleCountsByLedger)) {
      const current = rebaseStaleByLedger[ledgerRunId] ?? { stale: 0, processed: 0 }
      current.stale += stale
      rebaseStaleByLedger[ledgerRunId] = current
    }
    skippedCompleteDates += plan.skippedCompleteDates
    deferredSignalDates += plan.deferredSignalDates
    for (const horizon of plan.work) {
      const coverage = await loadCandidateStockIds(sourceLearningDb, horizon.signal_date, horizonDays, options.archivedEnsemble)
      if (coverage.referenceRows > 0 && coverage.identifiedReferenceRows !== coverage.referenceRows) {
        throw new Error(`multi_horizon_reference_identity_incomplete:${horizonDays}:${horizon.signal_date}`)
      }
      if (!coverage.stockIds.length) throw new Error(`multi_horizon_candidate_identity_empty:${horizonDays}:${horizon.signal_date}`)
      const identities = await loadCoreStockIdentitiesByIds(env, coverage.stockIds)
      const [entryRows, exitRows] = await Promise.all([
        loadPriceRows(env, horizon.entry_date, identities),
        loadPriceRows(env, horizon.exit_date, identities),
      ])
      const observations = buildPriceHorizonObservations(
        coverage.stockIds, horizon.signal_date, horizon.entry_date, horizon.exit_date,
        entryRows, exitRows,
      )
      await upsertMultiHorizonLabels(targetLearningDb, horizonDays, observations.labels)
      await upsertMultiHorizonRejections(targetLearningDb, horizonDays, observations.rejections)
      // A newly invalid exit/entry must retire the formerly valid label, as v1
      // already does. Never leave a label and terminal rejection for one key.
      await deleteRejectedMultiHorizonLabels(targetLearningDb, horizonDays, observations.rejections)
      await deleteResolvedMultiHorizonRejections(targetLearningDb, horizonDays, horizon.signal_date,
        observations.labels.map(row => row.stockId))
      await targetOpsDb.prepare(`
        INSERT INTO price_horizon_projection_status_v2 (
          signal_date, horizon_days, entry_date, exit_date, candidate_count,
          materialized_count, rejected_count, status, source, projection_version
        ) VALUES (?, ?, ?, ?, ?, ?, ?, 'success', ?, ?)
        ON CONFLICT(signal_date, horizon_days) DO UPDATE SET
          entry_date=excluded.entry_date, exit_date=excluded.exit_date,
          candidate_count=excluded.candidate_count, materialized_count=excluded.materialized_count,
          rejected_count=excluded.rejected_count, status=excluded.status,
          source=excluded.source, projection_version=excluded.projection_version,
          updated_at=CURRENT_TIMESTAMP
      `).bind(
        horizon.signal_date, horizonDays, horizon.entry_date, horizon.exit_date,
        coverage.stockIds.length, observations.labels.length, observations.rejections.length,
        PRICE_HORIZON_SOURCE, STRATEGY_MULTI_HORIZON_PROJECTION_VERSION,
      ).run()
      processedSignalDates += 1
      processedHorizonKeys.push({ signalDate: horizon.signal_date, horizonDays })
      const matchedStaleRuns = plan.staleLedgerRunsBySignalDate[horizon.signal_date]
      if (matchedStaleRuns?.length) {
        rebaseStaleProcessed += 1
        for (const ledgerRunId of matchedStaleRuns) {
          if (rebaseStaleByLedger[ledgerRunId]) rebaseStaleByLedger[ledgerRunId].processed += 1
        }
      }
      candidateCount += coverage.stockIds.length
      materializedCount += observations.labels.length
      rejectedCount += observations.rejections.length
    }
  }
  const status = rejectedCount > 0 ? 'complete_with_rejections' : 'success'
  const summary = `strategy_multi_horizon horizons=3,5,10 eligible=${eligibleSignalDates} processed=${processedSignalDates} skipped=${skippedCompleteDates} deferred=${deferredSignalDates} candidates=${candidateCount} materialized=${materializedCount} rejected=${rejectedCount} status=${status}`
  return { horizons: [...STRATEGY_EVIDENCE_HORIZON_DAYS], eligibleSignalDates, processedSignalDates,
    skippedCompleteDates, deferredSignalDates, candidateCount, materializedCount, rejectedCount, status, summary,
    processedHorizonKeys, rebaseStaleProcessed, rebaseStaleByLedger }
}

// ── Card #954 (P1 learning Batch 4): PG-native SQL (additive; D1 unchanged) ──

const PG_NOW_UTC_EXPR = "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

export const LOAD_PENDING_REBASE_REPAIR_LEDGERS_PG_SQL = `
SELECT run_id, kbreak_dates_json, COALESCE(applied_at, created_at) AS marked_at
  FROM ops.canonical_adjusted_rebase_repairs_v1
 WHERE labels_done_at IS NULL
   AND business_date <= $1
 ORDER BY business_date ASC, run_id ASC
`.trim()

export const MARK_COMPLETED_REBASE_REPAIR_LEDGER_PG_SQL = `
UPDATE ops.canonical_adjusted_rebase_repairs_v1
   SET labels_done_at = ${PG_NOW_UTC_EXPR}
 WHERE run_id = $1
   AND labels_done_at IS NULL
`.trim()

export const LOAD_COMPLETE_MARKET_BREADTH_DATES_PG_SQL = `
SELECT date
  FROM market.market_breadth
 WHERE date >= $1
   AND date <= $2
   AND sample_size IS NOT NULL
   AND limit_down_count IS NOT NULL
`.trim()

export const LOAD_MARKET_BREADTH_PRICE_PAIRS_PG_SQL = `
SELECT cur.close AS close, prev.close AS prev_close
  FROM market.stock_prices cur
  JOIN market.stock_prices prev
    ON prev.stock_id = cur.stock_id
   AND prev.date = $1
 WHERE cur.date = $2
   AND cur.close > 0
   AND prev.close > 0
`.trim()

export const UPSERT_MARKET_BREADTH_PG_SQL = `
INSERT INTO market.market_breadth (
  date, advance_count, decline_count, unchanged_count, advance_ratio,
  sample_size, limit_down_count
) VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (date) DO UPDATE SET
  advance_count = EXCLUDED.advance_count,
  decline_count = EXCLUDED.decline_count,
  unchanged_count = EXCLUDED.unchanged_count,
  advance_ratio = EXCLUDED.advance_ratio,
  sample_size = EXCLUDED.sample_size,
  limit_down_count = EXCLUDED.limit_down_count
`.trim()

export function buildLoadProjectionStatusesPgSql(dateCount: number): string {
  if (!Number.isInteger(dateCount) || dateCount < 1) {
    throw new Error(`price_horizon_invalid_date_count:${dateCount}`)
  }
  const placeholders = Array.from({ length: dateCount }, (_, i) => `$${i + 1}`).join(',')
  return `
SELECT signal_date, entry_date, exit_date, status, projection_version, updated_at
  FROM ops.price_horizon_projection_status
 WHERE signal_date IN (${placeholders})
`.trim()
}

// The projection keeps the LAST row per stock when both sources have the date.
// D1 returns idx_canonical_market_date_stock order: stock_id, then rowid.
export const LOAD_CANONICAL_PRICE_ROWS_PG_SQL = `
SELECT stock_id, open, close, adj_close, source, lineage_json
  FROM market.canonical_market_daily
 WHERE date = $1
   AND source IN ('finlab.price', 'finlab.rotc_price')
   AND open IS NOT NULL
   AND close IS NOT NULL
   AND adj_close IS NOT NULL
 ORDER BY stock_id ASC, legacy_rowid ASC
`.trim()

export const LOAD_CANDIDATE_SIGNAL_DATES_PRIMARY_PG_SQL = `
SELECT DISTINCT signal_date
  FROM (
    SELECT signal_date
      FROM learning.selection_reference_snapshots_v1
     WHERE signal_date >= $1 AND signal_date <= $2 AND hard_gate_passed = 1
    UNION ALL
    SELECT snapshot_date AS signal_date
      FROM learning.allocator_ev_feature_snapshots
     WHERE snapshot_date >= $3 AND snapshot_date <= $4
    UNION ALL
    SELECT snapshot_date AS signal_date
      FROM learning.allocator_ev_oof_snapshots
     WHERE snapshot_date >= $5 AND snapshot_date <= $6
    UNION ALL
    SELECT prediction_date AS signal_date
      FROM learning.predictions
     WHERE prediction_date >= $7 AND prediction_date <= $8 AND model_name = 'ensemble'
  ) AS combined
`.trim()

export const LOAD_CANDIDATE_SIGNAL_DATES_RETAINED_PG_SQL = `
SELECT DISTINCT price_date AS signal_date
  FROM learning.price_horizon_labels_v1
 WHERE price_date >= $1 AND price_date <= $2
UNION
SELECT DISTINCT price_date AS signal_date
  FROM learning.price_horizon_labels_v2
 WHERE price_date >= $3 AND price_date <= $4
`.trim()

export const LOAD_CANDIDATE_REFERENCE_COVERAGE_PG_SQL = `
SELECT COUNT(DISTINCT symbol) AS reference_rows,
       COUNT(DISTINCT CASE WHEN stock_id IS NOT NULL THEN symbol END) AS identified_reference_rows
  FROM learning.selection_reference_snapshots_v1
 WHERE signal_date = $1
   AND hard_gate_passed = 1
   AND feature_contract_version IN ($2, $3)
`.trim()

export const LOAD_CANDIDATE_STOCK_IDS_PG_SQL = `
SELECT DISTINCT stock_id
  FROM (
    SELECT stock_id
      FROM learning.selection_reference_snapshots_v1
     WHERE signal_date = $1 AND hard_gate_passed = 1 AND feature_contract_version IN ($2, $3)
    UNION ALL
    SELECT stock_id
      FROM learning.allocator_ev_feature_snapshots
     WHERE snapshot_date = $4
    UNION ALL
    SELECT stock_id
      FROM learning.allocator_ev_oof_snapshots
     WHERE snapshot_date = $5
    UNION ALL
    SELECT stock_id
      FROM learning.predictions
     WHERE prediction_date = $6 AND model_name = 'ensemble'
  ) AS combined
 WHERE stock_id IS NOT NULL
 ORDER BY stock_id ASC NULLS FIRST
`.trim()

export const LOAD_EXISTING_PRICE_HORIZON_LABELS_V1_STOCK_IDS_PG_SQL = `
SELECT stock_id
  FROM learning.price_horizon_labels_v1
 WHERE price_date = $1
`.trim()

export const LOAD_EXISTING_PRICE_HORIZON_LABELS_V2_STOCK_IDS_PG_SQL = `
SELECT stock_id
  FROM learning.price_horizon_labels_v2
 WHERE price_date = $1
   AND horizon_days = $2
`.trim()

export function buildUpsertPriceHorizonLabelsV1PgSql(rowCount: number): string {
  if (!Number.isInteger(rowCount) || rowCount < 1) {
    throw new Error(`price_horizon_invalid_row_count:${rowCount}`)
  }
  const values = Array.from({ length: rowCount }, (_, r) => {
    const base = r * 11
    return `(${Array.from({ length: 11 }, (_, c) => `$${base + c + 1}`).join(', ')})`
  }).join(', ')
  return `
INSERT INTO learning.price_horizon_labels_v1 (
  stock_id, price_date, entry_date, entry_raw_open, entry_adjustment_factor,
  exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date,
  source, projection_version
) VALUES ${values}
ON CONFLICT (stock_id, price_date) DO UPDATE SET
  entry_date = EXCLUDED.entry_date,
  entry_raw_open = EXCLUDED.entry_raw_open,
  entry_adjustment_factor = EXCLUDED.entry_adjustment_factor,
  exit_date = EXCLUDED.exit_date,
  exit_raw_close = EXCLUDED.exit_raw_close,
  exit_adjustment_factor = EXCLUDED.exit_adjustment_factor,
  outcome_known_date = EXCLUDED.outcome_known_date,
  source = EXCLUDED.source,
  projection_version = EXCLUDED.projection_version,
  materialized_at = ${PG_NOW_UTC_EXPR}
`.trim()
}

export function buildUpsertPriceHorizonRejectionsV1PgSql(rowCount: number): string {
  if (!Number.isInteger(rowCount) || rowCount < 1) {
    throw new Error(`price_horizon_invalid_row_count:${rowCount}`)
  }
  const values = Array.from({ length: rowCount }, (_, r) => {
    const base = r * 7
    return `(${Array.from({ length: 7 }, (_, c) => `$${base + c + 1}`).join(', ')})`
  }).join(', ')
  return `
INSERT INTO learning.price_horizon_label_rejections_v1 (
  stock_id, price_date, entry_date, exit_date, rejection_reason, source, projection_version
) VALUES ${values}
ON CONFLICT (stock_id, price_date) DO UPDATE SET
  entry_date = EXCLUDED.entry_date,
  exit_date = EXCLUDED.exit_date,
  rejection_reason = EXCLUDED.rejection_reason,
  source = EXCLUDED.source,
  projection_version = EXCLUDED.projection_version,
  updated_at = ${PG_NOW_UTC_EXPR}
`.trim()
}

export function buildDeleteResolvedRejectionsV1PgSql(stockIdCount: number): string {
  if (!Number.isInteger(stockIdCount) || stockIdCount < 1) {
    throw new Error(`price_horizon_invalid_stock_id_count:${stockIdCount}`)
  }
  const placeholders = Array.from({ length: stockIdCount }, (_, i) => `$${i + 2}`).join(',')
  return `DELETE FROM learning.price_horizon_label_rejections_v1 WHERE price_date = $1 AND stock_id IN (${placeholders})`
}

export function buildDeleteRejectedLabelsV1PgSql(stockIdCount: number): string {
  if (!Number.isInteger(stockIdCount) || stockIdCount < 1) {
    throw new Error(`price_horizon_invalid_stock_id_count:${stockIdCount}`)
  }
  const placeholders = Array.from({ length: stockIdCount }, (_, i) => `$${i + 2}`).join(',')
  return `DELETE FROM learning.price_horizon_labels_v1 WHERE price_date = $1 AND stock_id IN (${placeholders})`
}

export function buildPriceHorizonSessionsPgSql(exitOffset: number): string {
  if (!Number.isSafeInteger(exitOffset) || exitOffset < 0) {
    throw new Error('price_horizon_exit_offset_invalid')
  }
  return `
WITH horizons AS (
  SELECT s.session_date AS signal_date,
         (SELECT e.session_date FROM market.finlab_source_sessions_v1 e
           WHERE e.session_date > s.session_date ORDER BY e.session_date ASC LIMIT 1) AS entry_date,
         (SELECT x.session_date FROM market.finlab_source_sessions_v1 x
           WHERE x.session_date > s.session_date ORDER BY x.session_date ASC LIMIT 1 OFFSET ${exitOffset}) AS exit_date
    FROM market.finlab_source_sessions_v1 s
   WHERE s.session_date >= $1 AND s.session_date <= $2
)
SELECT signal_date, entry_date, exit_date
  FROM horizons
 WHERE entry_date IS NOT NULL AND exit_date IS NOT NULL AND exit_date <= $3
 ORDER BY signal_date DESC
 LIMIT $4
`.trim()
}

export const SUPERSEDE_STALE_PRICE_HORIZON_RUNS_PG_SQL = `
UPDATE ops.price_horizon_projection_runs
   SET status = 'error',
       last_error = 'stale_projection_run_superseded',
       completed_at = ${PG_NOW_UTC_EXPR}
 WHERE status = 'running'
   AND started_at < to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '15 minutes', 'YYYY-MM-DD HH24:MI:SS')
`.trim()

export const INSERT_PRICE_HORIZON_PROJECTION_RUN_PG_SQL = `
INSERT INTO ops.price_horizon_projection_runs (
  run_id, start_date, end_date, outcome_as_of_date, status
) VALUES ($1, $2, $3, $4, 'running')
`.trim()

export const UPSERT_MARKET_TRADING_SESSION_PG_SQL = `
INSERT INTO market.market_trading_sessions (session_date, source, sample_size)
VALUES ($1, $2, $3)
ON CONFLICT (session_date) DO UPDATE SET
  source = EXCLUDED.source,
  sample_size = EXCLUDED.sample_size,
  materialized_at = ${PG_NOW_UTC_EXPR}
`.trim()

export const UPSERT_PRICE_HORIZON_PROJECTION_STATUS_V1_PG_SQL = `
INSERT INTO ops.price_horizon_projection_status (
  signal_date, entry_date, exit_date, candidate_count, materialized_count,
  rejected_count, status, source, projection_version
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (signal_date) DO UPDATE SET
  entry_date = EXCLUDED.entry_date,
  exit_date = EXCLUDED.exit_date,
  candidate_count = EXCLUDED.candidate_count,
  materialized_count = EXCLUDED.materialized_count,
  rejected_count = EXCLUDED.rejected_count,
  status = EXCLUDED.status,
  source = EXCLUDED.source,
  projection_version = EXCLUDED.projection_version,
  updated_at = ${PG_NOW_UTC_EXPR}
`.trim()

export const COMPLETE_PRICE_HORIZON_PROJECTION_RUN_PG_SQL = `
UPDATE ops.price_horizon_projection_runs
   SET eligible_signal_dates = $1,
       processed_signal_dates = $2,
       skipped_complete_dates = $3,
       candidate_count = $4,
       materialized_count = $5,
       rejected_count = $6,
       status = $7,
       completed_at = ${PG_NOW_UTC_EXPR}
 WHERE run_id = $8
`.trim()

export const FAIL_PRICE_HORIZON_PROJECTION_RUN_PG_SQL = `
UPDATE ops.price_horizon_projection_runs
   SET status = 'error',
       last_error = $1,
       completed_at = ${PG_NOW_UTC_EXPR}
 WHERE run_id = $2
`.trim()

export function buildUpsertMultiHorizonLabelsV2PgSql(rowCount: number): string {
  if (!Number.isInteger(rowCount) || rowCount < 1) {
    throw new Error(`price_horizon_invalid_row_count:${rowCount}`)
  }
  const values = Array.from({ length: rowCount }, (_, r) => {
    const base = r * 12
    return `(${Array.from({ length: 12 }, (_, c) => `$${base + c + 1}`).join(', ')})`
  }).join(', ')
  return `
INSERT INTO learning.price_horizon_labels_v2 (
  stock_id, price_date, horizon_days, entry_date, entry_raw_open,
  entry_adjustment_factor, exit_date, exit_raw_close, exit_adjustment_factor,
  outcome_known_date, source, projection_version
) VALUES ${values}
ON CONFLICT (stock_id, price_date, horizon_days) DO UPDATE SET
  entry_date = EXCLUDED.entry_date,
  entry_raw_open = EXCLUDED.entry_raw_open,
  entry_adjustment_factor = EXCLUDED.entry_adjustment_factor,
  exit_date = EXCLUDED.exit_date,
  exit_raw_close = EXCLUDED.exit_raw_close,
  exit_adjustment_factor = EXCLUDED.exit_adjustment_factor,
  outcome_known_date = EXCLUDED.outcome_known_date,
  source = EXCLUDED.source,
  projection_version = EXCLUDED.projection_version,
  materialized_at = ${PG_NOW_UTC_EXPR}
`.trim()
}

export function buildUpsertMultiHorizonRejectionsV2PgSql(rowCount: number): string {
  if (!Number.isInteger(rowCount) || rowCount < 1) {
    throw new Error(`price_horizon_invalid_row_count:${rowCount}`)
  }
  const values = Array.from({ length: rowCount }, (_, r) => {
    const base = r * 8
    return `(${Array.from({ length: 8 }, (_, c) => `$${base + c + 1}`).join(', ')})`
  }).join(', ')
  return `
INSERT INTO learning.price_horizon_label_rejections_v2 (
  stock_id, price_date, horizon_days, entry_date, exit_date,
  rejection_reason, source, projection_version
) VALUES ${values}
ON CONFLICT (stock_id, price_date, horizon_days) DO UPDATE SET
  entry_date = EXCLUDED.entry_date,
  exit_date = EXCLUDED.exit_date,
  rejection_reason = EXCLUDED.rejection_reason,
  source = EXCLUDED.source,
  projection_version = EXCLUDED.projection_version,
  updated_at = ${PG_NOW_UTC_EXPR}
`.trim()
}

export function buildDeleteResolvedMultiHorizonRejectionsV2PgSql(stockIdCount: number): string {
  if (!Number.isInteger(stockIdCount) || stockIdCount < 1) {
    throw new Error(`price_horizon_invalid_stock_id_count:${stockIdCount}`)
  }
  const placeholders = Array.from({ length: stockIdCount }, (_, i) => `$${i + 3}`).join(',')
  return `DELETE FROM learning.price_horizon_label_rejections_v2 WHERE price_date = $1 AND horizon_days = $2 AND stock_id IN (${placeholders})`
}

export const DELETE_REJECTED_MULTI_HORIZON_LABEL_V2_PG_SQL = `
DELETE FROM learning.price_horizon_labels_v2
 WHERE stock_id = $1
   AND price_date = $2
   AND horizon_days = $3
`.trim()

export const LOAD_MULTI_HORIZON_PROJECTION_STATUS_V2_PG_SQL = `
SELECT signal_date, entry_date, exit_date, status, projection_version, updated_at
  FROM ops.price_horizon_projection_status_v2
 WHERE horizon_days = $1
   AND signal_date >= $2
   AND signal_date <= $3
`.trim()

export const UPSERT_MULTI_HORIZON_PROJECTION_STATUS_V2_PG_SQL = `
INSERT INTO ops.price_horizon_projection_status_v2 (
  signal_date, horizon_days, entry_date, exit_date, candidate_count,
  materialized_count, rejected_count, status, source, projection_version
) VALUES ($1, $2, $3, $4, $5, $6, $7, 'success', $8, $9)
ON CONFLICT (signal_date, horizon_days) DO UPDATE SET
  entry_date = EXCLUDED.entry_date,
  exit_date = EXCLUDED.exit_date,
  candidate_count = EXCLUDED.candidate_count,
  materialized_count = EXCLUDED.materialized_count,
  rejected_count = EXCLUDED.rejected_count,
  status = EXCLUDED.status,
  source = EXCLUDED.source,
  projection_version = EXCLUDED.projection_version,
  updated_at = ${PG_NOW_UTC_EXPR}
`.trim()
