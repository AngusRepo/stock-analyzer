import {
  SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS,
} from './selectionReferenceEvidence'
import {
  createLearningReadPacer,
  type LearningReadPacer,
  type LearningReadPacingOptions,
} from './learningReadPacing'
import { PRICE_HORIZON_PROJECTION_VERSION } from './priceHorizonProjection'

export type CanonicalSelectionLabelsPacingOptions = Omit<
  LearningReadPacingOptions,
  'stage' | 'pagePauseMs' | 'assertLease'
>

export const CANONICAL_SELECTION_LABEL_SCHEMA_VERSION = 'canonical-strategy-selection-label-v4'
export const CANONICAL_SELECTION_ADJUSTMENT_SOURCE =
  'price_horizon_labels_v1:finlab_canonical_adjusted_price_lineage_v4'
export const CANONICAL_SELECTION_ROUNDTRIP_COST_BPS = 18
export const CANONICAL_SELECTION_HORIZON_DAYS = 5

interface ReferenceRow {
  signal_date: string
  symbol: string
  producer_run_id: string
  stock_id: number
  market_segment: string | null
  sector: string | null
  feature_contract_version: string
}

interface PriceHorizonEvidenceRow {
  stock_id: number
  price_date: string
  entry_date: string
  entry_raw_open: number | string
  entry_adjustment_factor: number | string
  exit_date: string
  exit_raw_close: number | string
  exit_adjustment_factor: number | string
  outcome_known_date: string
}

interface PriceHorizonRejectionRow {
  stock_id: number
  price_date: string
  entry_date: string
  exit_date: string
  rejection_reason: string
}

interface PendingLabel {
  reference: ReferenceRow
  entryDate: string
  exitDate: string
  entryRawOpen: number
  exitRawClose: number
  entryFactor: number
  exitFactor: number
  grossReturn: number
  absoluteReturnNet: number
}

interface MaterializedLabel extends PendingLabel {
  benchmarkReturnNet: number
  benchmarkScope: 'sector' | 'market_segment' | 'market'
  residualReturnNet: number
  crossSectionRank: number
}

export interface CanonicalSelectionLabelMaterializationResult {
  run_id: string
  as_of_date: string
  reference_rows: number
  mature_rows: number
  pending_rows: number
  unavailable_rows: number
  persisted_rows: number
}

function finite(value: unknown): number | null {
  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : null
}

function clean(value: unknown): string {
  return String(value ?? '').trim()
}

function mean(values: number[]): number {
  return values.reduce((sum, value) => sum + value, 0) / values.length
}

function rankByDate(rows: PendingLabel[], benchmarks: Map<PendingLabel, { value: number; scope: MaterializedLabel['benchmarkScope'] }>): MaterializedLabel[] {
  const byDate = new Map<string, PendingLabel[]>()
  for (const row of rows) {
    const bucket = byDate.get(row.reference.signal_date) ?? []
    bucket.push(row)
    byDate.set(row.reference.signal_date, bucket)
  }
  const output: MaterializedLabel[] = []
  for (const dateRows of byDate.values()) {
    const residuals = dateRows.map((row) => row.absoluteReturnNet - (benchmarks.get(row)?.value ?? 0))
    const sorted = [...residuals].sort((left, right) => left - right)
    for (let index = 0; index < dateRows.length; index++) {
      const row = dateRows[index]
      const benchmark = benchmarks.get(row)!
      const residual = residuals[index]
      const lower = sorted.findIndex((value) => value >= residual)
      const upper = sorted.length - 1 - [...sorted].reverse().findIndex((value) => value <= residual)
      const rankIndex = (lower + upper) / 2
      output.push({
        ...row,
        benchmarkReturnNet: benchmark.value,
        benchmarkScope: benchmark.scope,
        residualReturnNet: residual,
        crossSectionRank: sorted.length === 1 ? 0.5 : rankIndex / (sorted.length - 1),
      })
    }
  }
  return output
}

function neutralize(rows: PendingLabel[]): MaterializedLabel[] {
  const benchmarks = new Map<PendingLabel, { value: number; scope: MaterializedLabel['benchmarkScope'] }>()
  const byDate = new Map<string, PendingLabel[]>()
  for (const row of rows) {
    const bucket = byDate.get(row.reference.signal_date) ?? []
    bucket.push(row)
    byDate.set(row.reference.signal_date, bucket)
  }
  for (const dateRows of byDate.values()) {
    const marketMean = mean(dateRows.map((row) => row.absoluteReturnNet))
    const sector = new Map<string, PendingLabel[]>()
    const segment = new Map<string, PendingLabel[]>()
    for (const row of dateRows) {
      const sectorKey = clean(row.reference.sector)
      const segmentKey = clean(row.reference.market_segment)
      if (sectorKey) sector.set(sectorKey, [...(sector.get(sectorKey) ?? []), row])
      if (segmentKey) segment.set(segmentKey, [...(segment.get(segmentKey) ?? []), row])
    }
    for (const row of dateRows) {
      const sectorRows = sector.get(clean(row.reference.sector)) ?? []
      const segmentRows = segment.get(clean(row.reference.market_segment)) ?? []
      if (sectorRows.length >= 5) {
        benchmarks.set(row, { value: mean(sectorRows.map((item) => item.absoluteReturnNet)), scope: 'sector' })
      } else if (segmentRows.length >= 5) {
        benchmarks.set(row, { value: mean(segmentRows.map((item) => item.absoluteReturnNet)), scope: 'market_segment' })
      } else {
        benchmarks.set(row, { value: marketMean, scope: 'market' })
      }
    }
  }
  return rankByDate(rows, benchmarks)
}

// Cohorts that need a recompute. A reference row without a label is settled
// when materialize would only rewrite the same rejection: no horizon label, a
// horizon rejection past asOfDate (otherwise it is pending), and the identical
// reason code already recorded. Before this, every rejected row kept its whole
// cohort dirty, so ~30k finished labels were rewritten each night (2026-12-04).
// A rejected row that later gains a horizon label or a new reason is dirty again.
// The l-is-present clauses are guarded by l.signal_date IS NOT NULL: with l NULL,
// `l.adjustment_source IS NOT ?` is true and would mark every such row dirty.
// A label also compares its copied sector/market_segment with the reference: a
// staged republish can rewrite r.sector, and the benchmark groups by it. The old
// nightly rewrite of rejected cohorts used to repair that by accident.
export const CANONICAL_DIRTY_COHORTS_SQL = `
    SELECT DISTINCT r.signal_date, r.producer_run_id
      FROM selection_reference_snapshots_v1 r
      LEFT JOIN canonical_selection_labels_v4 l
        ON l.signal_date=r.signal_date AND l.symbol=r.symbol
       AND l.producer_run_id=r.producer_run_id
       AND l.label_schema_version='canonical-strategy-selection-label-v4'
      LEFT JOIN price_horizon_labels_v1 h
        ON h.price_date=r.signal_date AND h.stock_id=r.stock_id
     WHERE r.signal_date<=? AND r.feature_contract_version IN (?, ?)
       AND ((l.signal_date IS NULL AND NOT (h.stock_id IS NULL AND EXISTS (
               SELECT 1 FROM price_horizon_label_rejections_v1 hr
                 JOIN canonical_selection_label_rejections_v4 cr
                   ON cr.signal_date=r.signal_date AND cr.symbol=r.symbol
                  AND cr.producer_run_id=r.producer_run_id
                  AND cr.reason_code='price_horizon_' || COALESCE(NULLIF(TRIM(hr.rejection_reason), ''), 'unavailable')
                WHERE hr.stock_id=r.stock_id AND hr.price_date=r.signal_date
                  AND hr.projection_version=? AND hr.exit_date<=?)))
         OR (l.signal_date IS NOT NULL AND (l.adjustment_source IS NOT ?
           OR l.reference_contract_version IS NOT r.feature_contract_version
           OR l.sector IS NOT r.sector OR l.market_segment IS NOT r.market_segment
           OR l.transaction_cost_bps IS NOT ?
           OR l.entry_date IS NOT h.entry_date OR l.exit_date IS NOT h.exit_date
           OR l.outcome_known_date IS NOT h.outcome_known_date
           OR l.entry_raw_open IS NOT h.entry_raw_open OR l.exit_raw_close IS NOT h.exit_raw_close
           OR l.entry_adjustment_factor IS NOT h.entry_adjustment_factor
           OR l.exit_adjustment_factor IS NOT h.exit_adjustment_factor)))
`

export async function listCanonicalReferences(
  db: D1Database,
  asOfDate: string,
  startDate?: string,
  endDate?: string,
  canonicalRunIds?: Record<string, string>,
  costBps = CANONICAL_SELECTION_ROUNDTRIP_COST_BPS,
  pacingOptions: {
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    pacing?: CanonicalSelectionLabelsPacingOptions
    pacer?: LearningReadPacer
  } = {},
): Promise<ReferenceRow[]> {
  const ownsPacer = !pacingOptions.pacer
  const pacer = pacingOptions.pacer ?? createLearningReadPacer({
    ...pacingOptions.pacing,
    stage: 'selection_labels',
    pagePauseMs: pacingOptions.pagePauseMs,
    assertLease: pacingOptions.assertLease,
  })
  let completed = false
  try {
    // Recompute the whole canonical date cohort whenever any source label
    // changes. Filtering only missing rows leaves stale returns behind and
    // computes sector benchmarks/ranks on a partial cross-section.
    const dirty = await pacer.runPage(() => db.prepare(CANONICAL_DIRTY_COHORTS_SQL)
      .bind(asOfDate, ...SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS,
        PRICE_HORIZON_PROJECTION_VERSION, asOfDate, CANONICAL_SELECTION_ADJUSTMENT_SOURCE, costBps)
      .all<{signal_date: string; producer_run_id: string}>())
    const dirtyGroups = (dirty.results ?? []).filter(row =>
      (!startDate || row.signal_date >= startDate) && (!endDate || row.signal_date <= endDate)
        && (!canonicalRunIds || canonicalRunIds[row.signal_date] === row.producer_run_id))
    if (!dirtyGroups.length) {
      completed = true
      return []
    }
    // Page one dirty cohort at a time on the (signal_date, symbol, producer_run_id)
    // primary key. A cursor over every date scanned the whole table per 500-row page
    // (3.4M rows on 2026-11-04) and back-to-back pages overloaded learning-db's 10 s
    // window. Known heads already filtered dirtyGroups above, so only the
    // heads-table path still needs a canonical clause.
    const groups = [...new Map(dirtyGroups.map((group) => [`${group.signal_date}|${group.producer_run_id}`, group])).values()]
      .sort((a, b) => compareText(a.signal_date, b.signal_date) || compareText(a.producer_run_id, b.producer_run_id))
    const rows: ReferenceRow[] = []
    for (const group of groups) {
      let cursorSymbol: string | null = null
      for (;;) {
        const clauses = [
          "r.feature_contract_version IN (?, ?)",
          "r.signal_date = ?",
          "r.producer_run_id = ?",
        ]
        const binds: unknown[] = [
          ...SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS,
          group.signal_date,
          group.producer_run_id,
        ]
        if (cursorSymbol !== null) {
          clauses.push("r.symbol > ?")
          binds.push(cursorSymbol)
        }
        if (!canonicalRunIds) {
          clauses.push("EXISTS (SELECT 1 FROM canonical_run_heads h WHERE h.logical_run_key = 'screener:' || r.signal_date || ':TW:production:market_screener' AND h.run_id = r.producer_run_id)")
        }
        const page = await pacer.runPage(() => db.prepare(`
          SELECT r.signal_date, r.symbol, r.producer_run_id, r.stock_id, r.market_segment, r.sector, r.feature_contract_version
            FROM selection_reference_snapshots_v1 r
           WHERE ${clauses.join(' AND ')}
           ORDER BY r.symbol
           LIMIT 500
        `).bind(...binds).all<ReferenceRow>())
        const pageRows = page.results ?? []
        rows.push(...pageRows)
        if (pageRows.length < 500) break
        cursorSymbol = pageRows.at(-1)!.symbol
      }
    }
    completed = true
    return rows.sort((a, b) => compareText(a.signal_date, b.signal_date) || compareText(a.symbol, b.symbol))
  } finally {
    if (ownsPacer) pacer.finish(completed ? 'ok' : 'error')
  }
}

// Binary order, matching SQLite's ORDER BY on TEXT.
function compareText(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0
}

const REFERENCE_GROUP_PAUSE_MS = 250
const REFERENCE_OVERLOAD_RETRY_DELAY_MS = 12_000
const REFERENCE_OVERLOAD_MAX_ATTEMPTS = 3

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

export async function withReferenceOverloadRetry<T>(run: () => Promise<T>): Promise<T> {
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await run()
    } catch (error) {
      const overloaded = /D1 DB is overloaded/i.test(error instanceof Error ? error.message : String(error))
      if (!overloaded || attempt >= REFERENCE_OVERLOAD_MAX_ATTEMPTS) throw error
      await sleep(REFERENCE_OVERLOAD_RETRY_DELAY_MS)
    }
  }
}

async function loadPriceHorizonEvidence(
  db: D1Database,
  references: ReferenceRow[],
  pacer: LearningReadPacer,
): Promise<{
  labels: Map<string, PriceHorizonEvidenceRow>
  rejections: Map<string, PriceHorizonRejectionRow>
}> {
  const labels = new Map<string, PriceHorizonEvidenceRow>()
  const rejections = new Map<string, PriceHorizonRejectionRow>()
  const stockIds = [...new Set(references.map((row) => Number(row.stock_id)).filter((id) => Number.isInteger(id) && id > 0))]
  const signalDates = references.map((row) => row.signal_date).sort()
  const minDate = signalDates[0]
  const maxDate = signalDates[signalDates.length - 1]
  for (let offset = 0; offset < stockIds.length; offset += 80) {
    const chunk = stockIds.slice(offset, offset + 80)
    const placeholders = chunk.map(() => '?').join(',')
    const labelResult = await pacer.runPage(() => db.prepare(`
      SELECT stock_id, price_date, entry_date, entry_raw_open, entry_adjustment_factor,
             exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date
        FROM price_horizon_labels_v1
       WHERE stock_id IN (${placeholders})
         AND price_date >= ? AND price_date <= ?
         AND projection_version=?
    `).bind(...chunk, minDate, maxDate, PRICE_HORIZON_PROJECTION_VERSION).all<PriceHorizonEvidenceRow>())
    const rejectionResult = await pacer.runPage(() => db.prepare(`
      SELECT stock_id, price_date, entry_date, exit_date, rejection_reason
        FROM price_horizon_label_rejections_v1
       WHERE stock_id IN (${placeholders})
         AND price_date >= ? AND price_date <= ?
         AND projection_version=?
    `).bind(...chunk, minDate, maxDate, PRICE_HORIZON_PROJECTION_VERSION).all<PriceHorizonRejectionRow>())
    for (const row of labelResult.results ?? []) {
      labels.set(`${row.stock_id}|${row.price_date}`, row)
    }
    for (const row of rejectionResult.results ?? []) {
      rejections.set(`${row.stock_id}|${row.price_date}`, row)
    }
  }
  return { labels, rejections }
}
export async function materializeCanonicalSelectionLabelsV4(
  db: D1Database,
  options: {
    asOfDate: string
    startDate?: string
    endDate?: string
    transactionCostBps?: number
    canonicalRunIds?: Record<string, string>
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    pacing?: CanonicalSelectionLabelsPacingOptions
    pacer?: LearningReadPacer
  },
): Promise<CanonicalSelectionLabelMaterializationResult> {
  const costBps = Number.isFinite(options.transactionCostBps)
    ? Math.max(0, Number(options.transactionCostBps))
    : CANONICAL_SELECTION_ROUNDTRIP_COST_BPS
  const runId = `selection-label-v4-${options.asOfDate}-${options.startDate ?? 'all'}-${options.endDate ?? 'all'}`
  const ownsPacer = !options.pacer
  const pacer = options.pacer ?? createLearningReadPacer({
    ...options.pacing,
    stage: 'selection_labels',
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
  })
  let completed = false
  try {
    const references = await listCanonicalReferences(
      db,
      options.asOfDate,
      options.startDate,
      options.endDate,
      options.canonicalRunIds,
      costBps,
      { pacer },
    )
    const horizonEvidence = references.length
      ? await loadPriceHorizonEvidence(db, references, pacer)
      : { labels: new Map<string, PriceHorizonEvidenceRow>(), rejections: new Map<string, PriceHorizonRejectionRow>() }
    const mature: PendingLabel[] = []
    const rejections: Array<{ reference: ReferenceRow; reason: string }> = []
    let pending = 0

    for (const reference of references) {
      const key = `${reference.stock_id}|${reference.signal_date}`
      const horizon = horizonEvidence.labels.get(key)
      const rejection = horizonEvidence.rejections.get(key)
      if (!horizon) {
        if (rejection && rejection.exit_date <= options.asOfDate) {
          rejections.push({ reference, reason: `price_horizon_${clean(rejection.rejection_reason) || 'unavailable'}` })
        } else {
          pending++
        }
        continue
      }
      if (horizon.outcome_known_date > options.asOfDate) { pending++; continue }
      const entryOpen = finite(horizon.entry_raw_open)
      const entryFactor = finite(horizon.entry_adjustment_factor)
      const exitClose = finite(horizon.exit_raw_close)
      const exitFactor = finite(horizon.exit_adjustment_factor)
      if (
        entryOpen == null || entryOpen <= 0 || entryFactor == null || entryFactor <= 0
        || exitClose == null || exitClose <= 0 || exitFactor == null || exitFactor <= 0
      ) {
        rejections.push({ reference, reason: 'price_horizon_materialized_values_invalid' })
        continue
      }
      const grossReturn = (exitClose * exitFactor) / (entryOpen * entryFactor) - 1
      mature.push({
        reference,
        entryDate: horizon.entry_date,
        exitDate: horizon.exit_date,
        entryRawOpen: entryOpen,
        exitRawClose: exitClose,
        entryFactor,
        exitFactor,
        grossReturn,
        absoluteReturnNet: grossReturn - costBps / 10_000,
      })
    }
    const labels = neutralize(mature)
    await options.assertLease?.()
    const labelStatements = labels.map((row) => db.prepare(`
      INSERT INTO canonical_selection_labels_v4 (
        signal_date, symbol, label_schema_version, producer_run_id,
        market_segment, sector, entry_date, exit_date, outcome_known_date,
        entry_raw_open, exit_raw_close, entry_adjustment_factor, exit_adjustment_factor,
        gross_return, transaction_cost_bps, absolute_return_net,
        benchmark_return_net, benchmark_scope, residual_return_net, cross_section_rank,
        adjustment_source, reference_contract_version
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(signal_date, symbol, producer_run_id, label_schema_version) DO UPDATE SET
        market_segment=excluded.market_segment,
        sector=excluded.sector,
        entry_date=excluded.entry_date,
        exit_date=excluded.exit_date,
        outcome_known_date=excluded.outcome_known_date,
        entry_raw_open=excluded.entry_raw_open,
        exit_raw_close=excluded.exit_raw_close,
        entry_adjustment_factor=excluded.entry_adjustment_factor,
        exit_adjustment_factor=excluded.exit_adjustment_factor,
        gross_return=excluded.gross_return,
        transaction_cost_bps=excluded.transaction_cost_bps,
        absolute_return_net=excluded.absolute_return_net,
        benchmark_return_net=excluded.benchmark_return_net,
        benchmark_scope=excluded.benchmark_scope,
        residual_return_net=excluded.residual_return_net,
        cross_section_rank=excluded.cross_section_rank,
        adjustment_source=excluded.adjustment_source,
        reference_contract_version=excluded.reference_contract_version
    `).bind(
      row.reference.signal_date, row.reference.symbol, CANONICAL_SELECTION_LABEL_SCHEMA_VERSION,
      row.reference.producer_run_id, row.reference.market_segment, row.reference.sector,
      row.entryDate, row.exitDate, row.exitDate, row.entryRawOpen, row.exitRawClose,
      row.entryFactor, row.exitFactor, row.grossReturn, costBps, row.absoluteReturnNet,
      row.benchmarkReturnNet, row.benchmarkScope, row.residualReturnNet, row.crossSectionRank,
      CANONICAL_SELECTION_ADJUSTMENT_SOURCE, row.reference.feature_contract_version,
    ))
    for (let offset = 0; offset < labelStatements.length; offset += 200) {
      const chunk = labelStatements.slice(offset, offset + 200)
      await pacer.runPage(() => db.batch(chunk))
    }
    const resolvedRejectionDeletes = labels.map((row) => db.prepare(`
      DELETE FROM canonical_selection_label_rejections_v4
       WHERE signal_date=? AND symbol=? AND producer_run_id=?
    `).bind(row.reference.signal_date, row.reference.symbol, row.reference.producer_run_id))
    for (let offset = 0; offset < resolvedRejectionDeletes.length; offset += 200) {
      const chunk = resolvedRejectionDeletes.slice(offset, offset + 200)
      await pacer.runPage(() => db.batch(chunk))
    }
    const rejectedLabelDeletes = rejections.map(({ reference }) => db.prepare(`
      DELETE FROM canonical_selection_labels_v4
       WHERE signal_date=? AND symbol=? AND producer_run_id=?
    `).bind(reference.signal_date, reference.symbol, reference.producer_run_id))
    for (let offset = 0; offset < rejectedLabelDeletes.length; offset += 200) {
      const chunk = rejectedLabelDeletes.slice(offset, offset + 200)
      await pacer.runPage(() => db.batch(chunk))
    }
    const rejectionDeletes = rejections.map(({ reference }) => db.prepare(`
      DELETE FROM canonical_selection_label_rejections_v4
       WHERE signal_date=? AND symbol=? AND producer_run_id=?
    `).bind(reference.signal_date, reference.symbol, reference.producer_run_id))
    for (let offset = 0; offset < rejectionDeletes.length; offset += 200) {
      const chunk = rejectionDeletes.slice(offset, offset + 200)
      await pacer.runPage(() => db.batch(chunk))
    }
    const rejectionStatements = rejections.map(({ reference, reason }) => db.prepare(`
      INSERT INTO canonical_selection_label_rejections_v4 (
        signal_date, symbol, producer_run_id, reason_code, as_of_date
      ) VALUES (?, ?, ?, ?, ?)
      ON CONFLICT(signal_date, symbol, producer_run_id, reason_code) DO UPDATE SET
        as_of_date=excluded.as_of_date
    `).bind(reference.signal_date, reference.symbol, reference.producer_run_id, reason, options.asOfDate))
    for (let offset = 0; offset < rejectionStatements.length; offset += 200) {
      const chunk = rejectionStatements.slice(offset, offset + 200)
      await pacer.runPage(() => db.batch(chunk))
    }

    await pacer.runPage(() => db.prepare(`
      INSERT INTO canonical_selection_label_runs_v4 (
        run_id, as_of_date, status, reference_rows, mature_rows, pending_rows, unavailable_rows, error_code
      ) VALUES (?, ?, 'ready', ?, ?, ?, ?, NULL)
      ON CONFLICT(run_id) DO UPDATE SET
        status='ready', reference_rows=excluded.reference_rows, mature_rows=excluded.mature_rows,
        pending_rows=excluded.pending_rows, unavailable_rows=excluded.unavailable_rows, error_code=NULL
    `).bind(runId, options.asOfDate, references.length, labels.length, pending, rejections.length).run())
    completed = true
    return {
      run_id: runId,
      as_of_date: options.asOfDate,
      reference_rows: references.length,
      mature_rows: labels.length,
      pending_rows: pending,
      unavailable_rows: rejections.length,
      persisted_rows: labels.length,
    }
  } finally {
    if (ownsPacer) pacer.finish(completed ? 'ok' : 'error')
  }
}

// ── Card #954 (P1 learning Batch 5): PG-native SQL (additive; D1 unchanged) ──

export const CANONICAL_DIRTY_COHORTS_PG_SQL = `
SELECT DISTINCT r.signal_date, r.producer_run_id
  FROM learning.selection_reference_snapshots_v1 r
  LEFT JOIN learning.canonical_selection_labels_v4 l
    ON l.signal_date = r.signal_date
   AND l.symbol = r.symbol
   AND l.producer_run_id = r.producer_run_id
   AND l.label_schema_version = 'canonical-strategy-selection-label-v4'
  LEFT JOIN learning.price_horizon_labels_v1 h
    ON h.price_date = r.signal_date
   AND h.stock_id = r.stock_id
 WHERE r.signal_date <= $1
   AND r.feature_contract_version IN ($2, $3)
   AND ((l.signal_date IS NULL AND NOT (h.stock_id IS NULL AND EXISTS (
           SELECT 1
             FROM learning.price_horizon_label_rejections_v1 hr
             JOIN learning.canonical_selection_label_rejections_v4 cr
               ON cr.signal_date = r.signal_date
              AND cr.symbol = r.symbol
              AND cr.producer_run_id = r.producer_run_id
              AND cr.reason_code = 'price_horizon_' || COALESCE(NULLIF(TRIM(hr.rejection_reason), ''), 'unavailable')
            WHERE hr.stock_id = r.stock_id
              AND hr.price_date = r.signal_date
              AND hr.projection_version = $4
              AND hr.exit_date <= $5)))
     OR (l.signal_date IS NOT NULL AND (l.adjustment_source IS DISTINCT FROM $6
       OR l.reference_contract_version IS DISTINCT FROM r.feature_contract_version
       OR l.sector IS DISTINCT FROM r.sector
       OR l.market_segment IS DISTINCT FROM r.market_segment
       OR l.transaction_cost_bps IS DISTINCT FROM $7
       OR l.entry_date IS DISTINCT FROM h.entry_date
       OR l.exit_date IS DISTINCT FROM h.exit_date
       OR l.outcome_known_date IS DISTINCT FROM h.outcome_known_date
       OR l.entry_raw_open IS DISTINCT FROM h.entry_raw_open
       OR l.exit_raw_close IS DISTINCT FROM h.exit_raw_close
       OR l.entry_adjustment_factor IS DISTINCT FROM h.entry_adjustment_factor
       OR l.exit_adjustment_factor IS DISTINCT FROM h.exit_adjustment_factor)))
`.trim()

export function buildCanonicalListReferencesPagePgSql(options: {
  hasCursor: boolean
  includeCanonicalHeads: boolean
}): string {
  const clauses = [
    'r.feature_contract_version IN ($1, $2)',
    'r.signal_date = $3',
    'r.producer_run_id = $4',
  ]
  if (options.hasCursor) clauses.push('r.symbol > $5')
  if (options.includeCanonicalHeads) {
    clauses.push(
      "EXISTS (SELECT 1 FROM ops.canonical_run_heads h WHERE h.logical_run_key = 'screener:' || r.signal_date || ':TW:production:market_screener' AND h.run_id = r.producer_run_id)",
    )
  }
  return `
SELECT r.signal_date, r.symbol, r.producer_run_id, r.stock_id,
       r.market_segment, r.sector, r.feature_contract_version
  FROM learning.selection_reference_snapshots_v1 r
 WHERE ${clauses.join(' AND ')}
 ORDER BY r.symbol ASC
 LIMIT 500
`.trim()
}

export function buildCanonicalLoadPriceLabelsPgSql(stockIdCount: number): string {
  const n = Math.floor(stockIdCount)
  if (!Number.isInteger(n) || n <= 0) throw new Error(`invalid_stock_id_count:${stockIdCount}`)
  const ph = Array.from({ length: n }, (_, i) => `$${i + 1}`).join(', ')
  return `
SELECT stock_id, price_date, entry_date, entry_raw_open, entry_adjustment_factor,
       exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date
  FROM learning.price_horizon_labels_v1
 WHERE stock_id IN (${ph})
   AND price_date >= $${n + 1}
   AND price_date <= $${n + 2}
   AND projection_version = $${n + 3}
`.trim()
}

export function buildCanonicalLoadPriceRejectionsPgSql(stockIdCount: number): string {
  const n = Math.floor(stockIdCount)
  if (!Number.isInteger(n) || n <= 0) throw new Error(`invalid_stock_id_count:${stockIdCount}`)
  const ph = Array.from({ length: n }, (_, i) => `$${i + 1}`).join(', ')
  return `
SELECT stock_id, price_date, entry_date, exit_date, rejection_reason
  FROM learning.price_horizon_label_rejections_v1
 WHERE stock_id IN (${ph})
   AND price_date >= $${n + 1}
   AND price_date <= $${n + 2}
   AND projection_version = $${n + 3}
`.trim()
}

export const CANONICAL_SELECTION_LABELS_UPSERT_PG_SQL = `
INSERT INTO learning.canonical_selection_labels_v4 (
  signal_date, symbol, label_schema_version, producer_run_id,
  market_segment, sector, entry_date, exit_date, outcome_known_date,
  entry_raw_open, exit_raw_close, entry_adjustment_factor, exit_adjustment_factor,
  gross_return, transaction_cost_bps, absolute_return_net,
  benchmark_return_net, benchmark_scope, residual_return_net, cross_section_rank,
  adjustment_source, reference_contract_version
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22)
ON CONFLICT (signal_date, symbol, producer_run_id, label_schema_version) DO UPDATE SET
  market_segment = EXCLUDED.market_segment,
  sector = EXCLUDED.sector,
  entry_date = EXCLUDED.entry_date,
  exit_date = EXCLUDED.exit_date,
  outcome_known_date = EXCLUDED.outcome_known_date,
  entry_raw_open = EXCLUDED.entry_raw_open,
  exit_raw_close = EXCLUDED.exit_raw_close,
  entry_adjustment_factor = EXCLUDED.entry_adjustment_factor,
  exit_adjustment_factor = EXCLUDED.exit_adjustment_factor,
  gross_return = EXCLUDED.gross_return,
  transaction_cost_bps = EXCLUDED.transaction_cost_bps,
  absolute_return_net = EXCLUDED.absolute_return_net,
  benchmark_return_net = EXCLUDED.benchmark_return_net,
  benchmark_scope = EXCLUDED.benchmark_scope,
  residual_return_net = EXCLUDED.residual_return_net,
  cross_section_rank = EXCLUDED.cross_section_rank,
  adjustment_source = EXCLUDED.adjustment_source,
  reference_contract_version = EXCLUDED.reference_contract_version
`.trim()

export const CANONICAL_SELECTION_REJECTION_DELETE_PG_SQL = `
DELETE FROM learning.canonical_selection_label_rejections_v4
 WHERE signal_date = $1
   AND symbol = $2
   AND producer_run_id = $3
`.trim()

export const CANONICAL_SELECTION_LABEL_DELETE_PG_SQL = `
DELETE FROM learning.canonical_selection_labels_v4
 WHERE signal_date = $1
   AND symbol = $2
   AND producer_run_id = $3
`.trim()

export const CANONICAL_SELECTION_REJECTION_UPSERT_PG_SQL = `
INSERT INTO learning.canonical_selection_label_rejections_v4 (
  signal_date, symbol, producer_run_id, reason_code, as_of_date
) VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (signal_date, symbol, producer_run_id, reason_code) DO UPDATE SET
  as_of_date = EXCLUDED.as_of_date
`.trim()

export const CANONICAL_SELECTION_LABEL_RUN_UPSERT_PG_SQL = `
INSERT INTO learning.canonical_selection_label_runs_v4 (
  run_id, as_of_date, status, reference_rows, mature_rows, pending_rows, unavailable_rows, error_code
) VALUES ($1, $2, 'ready', $3, $4, $5, $6, NULL)
ON CONFLICT (run_id) DO UPDATE SET
  status = 'ready',
  reference_rows = EXCLUDED.reference_rows,
  mature_rows = EXCLUDED.mature_rows,
  pending_rows = EXCLUDED.pending_rows,
  unavailable_rows = EXCLUDED.unavailable_rows,
  error_code = NULL
`.trim()
