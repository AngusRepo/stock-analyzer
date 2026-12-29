import type { Bindings } from '../types'
import { databaseForDataDomain, shadowDatabaseForDataDomain } from './dataDomainRegistry'
import { markRowImageStatement } from './learningMirrorRecorder'
import {
  PRICE_HORIZON_V2_FLOOR_DATASET,
  loadReleasedDateFloorState,
} from './learningReleasedDateFloor'
import {
  STRATEGY_EVIDENCE_HORIZON_DAYS,
  STRATEGY_MULTI_HORIZON_PROJECTION_VERSION,
} from './priceHorizonProjection'
import { SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS } from './selectionReferenceEvidence'
import {
  outcomeHorizonTargetDbLabel,
  writeOutcomeHorizonCountsSnapshot,
} from './strategyEvidenceProfilesRead'

export const STRATEGY_MULTI_HORIZON_OUTCOME_SCHEMA_VERSION = 'canonical-strategy-selection-outcome-v1'
export const STRATEGY_MULTI_HORIZON_ROUNDTRIP_COST_BPS = 18
const DEFAULT_OUTCOME_LOOKBACK_DAYS = 120
const OUTCOME_ROWS_PER_STATEMENT = 100
const OUTCOME_BATCH_STATEMENTS = 20
const OUTCOME_RETIRE_BATCH_STATEMENTS = 100
const EXISTING_OUTCOME_DATES_PER_QUERY = 10
const OUTCOME_ADJUSTMENT_SOURCE = 'price_horizon_labels_v2:finlab_primary_canonical_mirror'
// Stored columns in the order outcomeValues() produces them.
const STORED_OUTCOME_COLUMNS = ['market_segment', 'sector', 'entry_date', 'exit_date', 'outcome_known_date',
  'gross_return', 'transaction_cost_bps', 'absolute_return_net', 'benchmark_return_net', 'benchmark_scope',
  'residual_return_net', 'cross_section_rank', 'adjustment_source', 'reference_contract_version'] as const

type ReferenceRow = {
  signal_date: string
  symbol: string
  producer_run_id: string
  stock_id: number
  market_segment: string | null
  sector: string | null
  feature_contract_version: string
}

type PriceOutcomeRow = {
  stock_id: number
  price_date: string
  horizon_days: number
  entry_date: string
  entry_raw_open: number | string
  entry_adjustment_factor: number | string
  exit_date: string
  exit_raw_close: number | string
  exit_adjustment_factor: number | string
  outcome_known_date: string
}

type PendingOutcome = {
  reference: ReferenceRow
  horizonDays: number
  entryDate: string
  exitDate: string
  grossReturn: number
  absoluteReturnNet: number
}

type MaterializedOutcome = PendingOutcome & {
  benchmarkReturnNet: number
  benchmarkScope: 'sector' | 'market_segment' | 'market'
  residualReturnNet: number
  crossSectionRank: number
}

export type StrategyMultiHorizonOutcomeResult = {
  asOfDate: string
  referenceRows: number
  horizons: Array<{
    horizonDays: number
    matureRows: number
    pendingRows: number
    unavailableRows: number
    persistedRows: number
    writtenRows: number
    retiredRows: number
  }>
  summary: string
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

function dateOnly(value: string, name: string): string {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) throw new Error(`invalid_${name}:${value}`)
  return value
}

function shiftDate(value: string, days: number): string {
  const date = new Date(`${value}T00:00:00.000Z`)
  date.setUTCDate(date.getUTCDate() + days)
  return date.toISOString().slice(0, 10)
}

function chunks<T>(rows: T[], size: number): T[][] {
  const output: T[][] = []
  for (let offset = 0; offset < rows.length; offset += size) {
    output.push(rows.slice(offset, offset + size))
  }
  return output
}

function neutralize(rows: PendingOutcome[]): MaterializedOutcome[] {
  const output: MaterializedOutcome[] = []
  const byDate = new Map<string, PendingOutcome[]>()
  for (const row of rows) byDate.set(row.reference.signal_date, [...(byDate.get(row.reference.signal_date) ?? []), row])
  for (const dateRows of byDate.values()) {
    const marketMean = mean(dateRows.map((row) => row.absoluteReturnNet))
    const sectorRows = new Map<string, PendingOutcome[]>()
    const segmentRows = new Map<string, PendingOutcome[]>()
    for (const row of dateRows) {
      const sector = clean(row.reference.sector)
      const segment = clean(row.reference.market_segment)
      if (sector) sectorRows.set(sector, [...(sectorRows.get(sector) ?? []), row])
      if (segment) segmentRows.set(segment, [...(segmentRows.get(segment) ?? []), row])
    }
    const benchmarkByRow = new Map<PendingOutcome, { value: number; scope: MaterializedOutcome['benchmarkScope'] }>()
    for (const row of dateRows) {
      const sector = sectorRows.get(clean(row.reference.sector)) ?? []
      const segment = segmentRows.get(clean(row.reference.market_segment)) ?? []
      if (sector.length >= 5) benchmarkByRow.set(row, { value: mean(sector.map((item) => item.absoluteReturnNet)), scope: 'sector' })
      else if (segment.length >= 5) benchmarkByRow.set(row, { value: mean(segment.map((item) => item.absoluteReturnNet)), scope: 'market_segment' })
      else benchmarkByRow.set(row, { value: marketMean, scope: 'market' })
    }
    const residuals = dateRows.map((row) => row.absoluteReturnNet - benchmarkByRow.get(row)!.value)
    const sorted = [...residuals].sort((left, right) => left - right)
    for (let index = 0; index < dateRows.length; index += 1) {
      const row = dateRows[index]
      const benchmark = benchmarkByRow.get(row)!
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

async function canonicalRunIds(
  opsDb: D1Database,
  startDate: string | undefined,
  endDate: string,
): Promise<Set<string>> {
  const clauses = ["logical_run_key LIKE 'screener:%:TW:production:market_screener'"]
  const binds: unknown[] = []
  if (startDate) { clauses.push("substr(logical_run_key,10,10) >= ?"); binds.push(startDate) }
  clauses.push("substr(logical_run_key,10,10) <= ?")
  binds.push(endDate)
  const result = await opsDb.prepare(`
    SELECT run_id FROM canonical_run_heads WHERE ${clauses.join(' AND ')}
  `).bind(...binds).all<{ run_id: string }>()
  return new Set((result.results ?? []).map((row) => row.run_id))
}

export async function listReferences(
  learningDb: D1Database,
  canonicalIds: Set<string>,
  startDate: string | undefined,
  endDate: string,
): Promise<ReferenceRow[]> {
  const output: ReferenceRow[] = []
  let cursorDate = ''
  let cursorSymbol = ''
  let cursorProducer = ''
  for (;;) {
    const clauses = [
      'signal_date <= ?',
      'hard_gate_passed=1',
      `feature_contract_version IN (${SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS.map(() => '?').join(',')})`,
      '(signal_date, symbol, producer_run_id) > (?, ?, ?)',
    ]
    const binds: unknown[] = [endDate, ...SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS,
      cursorDate, cursorSymbol, cursorProducer]
    if (startDate) { clauses.push('signal_date >= ?'); binds.push(startDate) }
    const page = await learningDb.prepare(`
      SELECT signal_date, symbol, producer_run_id, stock_id, market_segment, sector, feature_contract_version
        FROM selection_reference_snapshots_v1
       WHERE ${clauses.join(' AND ')}
       ORDER BY signal_date, symbol, producer_run_id
       LIMIT 500
    `).bind(...binds).all<ReferenceRow>()
    const rows = page.results ?? []
    output.push(...rows.filter((row) => canonicalIds.has(row.producer_run_id)))
    if (rows.length < 500) break
    cursorDate = rows.at(-1)!.signal_date
    cursorSymbol = rows.at(-1)!.symbol
    cursorProducer = rows.at(-1)!.producer_run_id
  }
  return output
}

async function loadPriceOutcomes(
  learningDb: D1Database,
  references: ReferenceRow[],
  horizonDays: number,
): Promise<Map<string, PriceOutcomeRow>> {
  const output = new Map<string, PriceOutcomeRow>()
  if (!references.length) return output
  const stockIds = [...new Set(references.map((row) => Number(row.stock_id)).filter((value) => Number.isInteger(value) && value > 0))]
  const dates = references.map((row) => row.signal_date).sort()
  for (let offset = 0; offset < stockIds.length; offset += 80) {
    const ids = stockIds.slice(offset, offset + 80)
    const result = await learningDb.prepare(`
      SELECT stock_id, price_date, horizon_days, entry_date, entry_raw_open,
             entry_adjustment_factor, exit_date, exit_raw_close,
             exit_adjustment_factor, outcome_known_date
        FROM price_horizon_labels_v2
       WHERE horizon_days=? AND stock_id IN (${ids.map(() => '?').join(',')})
         AND price_date >= ? AND price_date <= ? AND projection_version=?
    `).bind(
      horizonDays, ...ids, dates[0], dates.at(-1), STRATEGY_MULTI_HORIZON_PROJECTION_VERSION,
    ).all<PriceOutcomeRow>()
    for (const row of result.results ?? []) output.set(`${row.stock_id}|${row.price_date}`, row)
  }
  return output
}

function outcomeValues(row: MaterializedOutcome, costBps: number): unknown[] {
  return [row.reference.market_segment, row.reference.sector, row.entryDate, row.exitDate, row.exitDate,
    row.grossReturn, costBps, row.absoluteReturnNet, row.benchmarkReturnNet, row.benchmarkScope,
    row.residualReturnNet, row.crossSectionRank, OUTCOME_ADJUSTMENT_SOURCE, row.reference.feature_contract_version]
}

// A refresh recomputes the whole 120-day window, but stored rows only change
// when a cohort matures or its inputs move. Rewriting every row cost ~2 minutes
// of D1 writes per run (122,528 rows on 2026-10-29); unchanged rows are kept.
export async function unchangedOutcomes(
  learningDb: D1Database,
  rows: MaterializedOutcome[],
  horizonDays: number,
  costBps: number,
): Promise<Set<MaterializedOutcome>> {
  const key = (signalDate: unknown, symbol: unknown, producerRunId: unknown) => JSON.stringify([signalDate, symbol, producerRunId])
  const expected = new Map(rows.map((row) => [key(row.reference.signal_date, row.reference.symbol, row.reference.producer_run_id), row]))
  const unchanged = new Set<MaterializedOutcome>()
  const dates = [...new Set(rows.map((row) => row.reference.signal_date))].sort()
  for (const group of chunks(dates, EXISTING_OUTCOME_DATES_PER_QUERY)) {
    const result = await learningDb.prepare(`
      SELECT signal_date, symbol, producer_run_id, ${STORED_OUTCOME_COLUMNS.join(', ')}
        FROM canonical_selection_outcomes_v1
       WHERE signal_date IN (${group.map(() => '?').join(',')})
         AND horizon_days=? AND label_schema_version=?
    `).bind(...group, horizonDays, STRATEGY_MULTI_HORIZON_OUTCOME_SCHEMA_VERSION).all<Record<string, unknown>>()
    for (const stored of result.results ?? []) {
      const row = expected.get(key(stored.signal_date, stored.symbol, stored.producer_run_id))
      if (row && outcomeValues(row, costBps).every((value, index) =>
        (value ?? null) === (stored[STORED_OUTCOME_COLUMNS[index]] ?? null))) unchanged.add(row)
    }
  }
  return unchanged
}

export async function persistOutcomes(
  learningDb: D1Database,
  rows: MaterializedOutcome[],
  costBps: number,
): Promise<number> {
  if (!rows.length) return 0
  // Bind each group as one JSON value. D1's 100-parameter limit previously
  // forced five rows per statement, making the 120-day refresh timeout-prone.
  const statements = chunks(rows, OUTCOME_ROWS_PER_STATEMENT).map((group) => {
    const payload = group.map((row) => [
      row.reference.signal_date, row.reference.symbol, row.reference.producer_run_id,
      row.horizonDays, STRATEGY_MULTI_HORIZON_OUTCOME_SCHEMA_VERSION, ...outcomeValues(row, costBps),
    ])
    const values = Array.from({ length: 19 }, (_, index) => `json_extract(value, '$[${index}]')`).join(', ')
    return learningDb.prepare(`
      INSERT INTO canonical_selection_outcomes_v1 (
        signal_date, symbol, producer_run_id, horizon_days, label_schema_version,
        market_segment, sector, entry_date, exit_date, outcome_known_date,
        gross_return, transaction_cost_bps, absolute_return_net,
        benchmark_return_net, benchmark_scope, residual_return_net, cross_section_rank,
        adjustment_source, reference_contract_version
      ) SELECT ${values} FROM json_each(?) WHERE 1
      ON CONFLICT(signal_date, symbol, producer_run_id, horizon_days, label_schema_version) DO UPDATE SET
        market_segment=excluded.market_segment, sector=excluded.sector,
        entry_date=excluded.entry_date, exit_date=excluded.exit_date,
        outcome_known_date=excluded.outcome_known_date, gross_return=excluded.gross_return,
        transaction_cost_bps=excluded.transaction_cost_bps,
        absolute_return_net=excluded.absolute_return_net,
        benchmark_return_net=excluded.benchmark_return_net,
        benchmark_scope=excluded.benchmark_scope,
        residual_return_net=excluded.residual_return_net,
        cross_section_rank=excluded.cross_section_rank,
        adjustment_source=excluded.adjustment_source,
        reference_contract_version=excluded.reference_contract_version,
        created_at=CURRENT_TIMESTAMP
    `).bind(JSON.stringify(payload))
  })
  for (let offset = 0; offset < statements.length; offset += OUTCOME_BATCH_STATEMENTS) {
    await learningDb.batch(statements.slice(offset, offset + OUTCOME_BATCH_STATEMENTS))
  }
  return rows.length
}

export async function retireRejectedOutcomes(
  db: D1Database, references: ReferenceRow[], horizonDays: number, asOfDate: string,
): Promise<number> {
  // Missing/pending inputs are not terminal. Retire only an exact canonical
  // identity whose price projector explicitly rejected an already-known exit.
  // L-5 (Card #631 PR-1, Q-11): once price_horizon_labels_v2 has been drained below a
  // released-date floor, NOT EXISTS(price_horizon_labels_v2) is no longer proof that no
  // label existed. Skip dates below the floor AND enforce PRICE_HORIZON_V2_DATE_HOT_SQL
  // inside the DELETE statement so a concurrent L-5 drain cannot race.
  // Six exact identity predicates use 84 binds (14 per row, under D1 limit 100).
  const floorState = await loadReleasedDateFloorState(db, PRICE_HORIZON_V2_FLOOR_DATASET)
  const hotReferences = floorState.floor
    ? references.filter((row) => row.signal_date >= floorState.floor!)
    : references
  if (!hotReferences.length) return 0
  // Compare column `signal_date` directly against the released-date floor (0 extra binds).
  const floorPredicate = floorState.receiptsTable
    ? `\n       AND COALESCE((SELECT substr(MAX(artifact_id), -10) FROM learning_retention_releases_v1 WHERE dataset_id='${PRICE_HORIZON_V2_FLOOR_DATASET}:released_floor'), '') <= signal_date`
    : ''
  const statements = chunks(hotReferences, 6).map(group => {
    const predicate = `(signal_date=? AND symbol=? AND producer_run_id=? AND horizon_days=? AND label_schema_version=?${floorPredicate}
       AND EXISTS (SELECT 1 FROM price_horizon_label_rejections_v2 r
         WHERE r.stock_id=? AND r.price_date=? AND r.horizon_days=? AND r.projection_version=?
           AND r.exit_date IS NOT NULL AND r.exit_date<=?)
       AND NOT EXISTS (SELECT 1 FROM price_horizon_labels_v2 p
         WHERE p.stock_id=? AND p.price_date=? AND p.horizon_days=? AND p.projection_version=?))`
    return markRowImageStatement(
      db.prepare(`DELETE FROM canonical_selection_outcomes_v1 WHERE ${group.map(() => predicate).join(' OR ')}`)
        .bind(...group.flatMap(row => [
          row.signal_date, row.symbol, row.producer_run_id, horizonDays,
          STRATEGY_MULTI_HORIZON_OUTCOME_SCHEMA_VERSION,
          row.stock_id, row.signal_date, horizonDays,
          STRATEGY_MULTI_HORIZON_PROJECTION_VERSION, asOfDate, row.stock_id, row.signal_date, horizonDays,
          STRATEGY_MULTI_HORIZON_PROJECTION_VERSION,
        ])),
      {
        op: 'delete',
        table: 'canonical_selection_outcomes_v1',
        pk: ['signal_date', 'symbol', 'producer_run_id', 'horizon_days', 'label_schema_version'],
        columns: [],
      },
    )
  })
  let retired = 0
  for (const group of chunks(statements, OUTCOME_RETIRE_BATCH_STATEMENTS)) {
    const results = await db.batch(group)
    retired += results.reduce((sum, result) => sum + Number(result.meta?.changes ?? 0), 0)
  }
  return retired
}

export async function materializeStrategyMultiHorizonOutcomes(
  env: Bindings,
  options: { asOfDate: string; startDate?: string; endDate?: string; transactionCostBps?: number },
): Promise<StrategyMultiHorizonOutcomeResult> {
  const sourceLearningDb = databaseForDataDomain(env, 'learning')
  const targetLearningDb = shadowDatabaseForDataDomain(env, 'learning') ?? sourceLearningDb
  const opsDb = databaseForDataDomain(env, 'ops')
  const asOfDate = dateOnly(options.asOfDate, 'strategy_outcome_as_of_date')
  const endDate = dateOnly(options.endDate ?? asOfDate, 'strategy_outcome_end_date')
  const startDate = dateOnly(
    options.startDate ?? shiftDate(endDate, -DEFAULT_OUTCOME_LOOKBACK_DAYS),
    'strategy_outcome_start_date',
  )
  if (startDate > endDate || endDate > asOfDate) throw new Error('invalid_strategy_outcome_date_range')
  const costBps = Number.isFinite(options.transactionCostBps)
    ? Math.max(0, Number(options.transactionCostBps))
    : STRATEGY_MULTI_HORIZON_ROUNDTRIP_COST_BPS
  const heads = await canonicalRunIds(opsDb, startDate, endDate)
  const references = await listReferences(sourceLearningDb, heads, startDate, endDate)
  const results: StrategyMultiHorizonOutcomeResult['horizons'] = []
  for (const horizonDays of STRATEGY_EVIDENCE_HORIZON_DAYS) {
    const priceOutcomes = await loadPriceOutcomes(targetLearningDb, references, horizonDays)
    const pending: PendingOutcome[] = []
    let pendingRows = 0
    let unavailableRows = 0
    const missing: ReferenceRow[] = []
    for (const reference of references) {
      const price = priceOutcomes.get(`${reference.stock_id}|${reference.signal_date}`)
      if (!price) { unavailableRows += 1; missing.push(reference); continue }
      if (price.outcome_known_date > asOfDate) { pendingRows += 1; continue }
      const entryOpen = finite(price.entry_raw_open)
      const entryFactor = finite(price.entry_adjustment_factor)
      const exitClose = finite(price.exit_raw_close)
      const exitFactor = finite(price.exit_adjustment_factor)
      if (entryOpen === null || entryFactor === null || exitClose === null || exitFactor === null
        || Math.min(entryOpen, entryFactor, exitClose, exitFactor) <= 0) { unavailableRows += 1; continue }
      const grossReturn = (exitClose * exitFactor) / (entryOpen * entryFactor) - 1
      pending.push({ reference, horizonDays, entryDate: price.entry_date, exitDate: price.exit_date,
        grossReturn, absoluteReturnNet: grossReturn - costBps / 10_000 })
    }
    const outcomes = neutralize(pending)
    const retiredRows = await retireRejectedOutcomes(targetLearningDb, missing, horizonDays, asOfDate)
    const unchanged = await unchangedOutcomes(targetLearningDb, outcomes, horizonDays, costBps)
    const writtenRows = await persistOutcomes(targetLearningDb, outcomes.filter((row) => !unchanged.has(row)), costBps)
    results.push({ horizonDays, matureRows: outcomes.length, pendingRows, unavailableRows,
      persistedRows: writtenRows + unchanged.size, writtenRows, retiredRows })
  }
  try {
    await writeOutcomeHorizonCountsSnapshot(env.KV, targetLearningDb, {
      asOfDate,
      targetDb: outcomeHorizonTargetDbLabel(env),
    })
  } catch (error) {
    console.warn('[strategy-multi-horizon-outcomes] horizon counts snapshot write failed', error)
  }
  const summary = results.map((row) => `${row.horizonDays}d=${row.persistedRows}/${row.matureRows},written=${row.writtenRows},pending=${row.pendingRows},unavailable=${row.unavailableRows},retired=${row.retiredRows}`).join(' ')
  return { asOfDate, referenceRows: references.length, horizons: results,
    summary: `strategy_multi_horizon_outcomes window=${startDate}..${endDate} references=${references.length} ${summary}` }
}

// ── Card #954 (P1 learning Batch 5): PG-native SQL & locks (additive; D1 unchanged) ──
//
// Shared writers on `learning.canonical_selection_outcomes_v1`:
//   - worker/src/lib/strategyMultiHorizonOutcomes.ts (954-b5):
//     MULTI_HORIZON_PERSIST_OUTCOMES_PG_SQL, buildMultiHorizonRetireRejectedOutcomesPgSql
//   - ml-controller/services/retention_archive.py (retention cold archive/restore)
//   - worker/src/lib/retentionExactRows.ts (retention hot-window drain)
//
// Transaction lock sequence (READ COMMITTED):
//   1. MULTI_HORIZON_OUTCOMES_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. MULTI_HORIZON_OUTCOMES_ADVISORY_LOCK_PG_SQL
//      (`learning:canonical_selection_outcomes:<horizon_days>:<label_schema_version>`)
//   3. For `retireRejectedOutcomes`:
//      - MULTI_HORIZON_OUTCOMES_ROW_LOCK_DELETE_PG_SQL (`FOR UPDATE` on target outcome row)
//      - MULTI_HORIZON_OUTCOMES_GUARD_LOCK_REJECTIONS_SHARE_PG_SQL (`FOR SHARE`)
//      - buildMultiHorizonRetireRejectedOutcomesPgSql()
//   4. For `persistOutcomes`:
//      - MULTI_HORIZON_PERSIST_OUTCOMES_PG_SQL

const PG_NOW_UTC_EXPR = "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

export const MULTI_HORIZON_OUTCOMES_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const MULTI_HORIZON_OUTCOMES_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:canonical_selection_outcomes:' || $1::text || ':' || $2::text, 0))"

export const MULTI_HORIZON_OUTCOMES_ROW_LOCK_DELETE_PG_SQL = `
SELECT signal_date, symbol, producer_run_id, horizon_days, label_schema_version
  FROM learning.canonical_selection_outcomes_v1
 WHERE signal_date = $1
   AND symbol = $2
   AND producer_run_id = $3
   AND horizon_days = $4
   AND label_schema_version = $5
 ORDER BY signal_date ASC, symbol ASC, producer_run_id ASC, horizon_days ASC, label_schema_version ASC
   FOR UPDATE
`.trim()

export const MULTI_HORIZON_OUTCOMES_GUARD_LOCK_REJECTIONS_SHARE_PG_SQL = `
SELECT stock_id, price_date, horizon_days, projection_version
  FROM learning.price_horizon_label_rejections_v2
 WHERE stock_id = $1
   AND price_date = $2
   AND horizon_days = $3
   AND projection_version = $4
 ORDER BY stock_id ASC, price_date ASC, horizon_days ASC, projection_version ASC
   FOR SHARE
`.trim()

export function buildMultiHorizonCanonicalRunIdsPgSql(hasStartDate: boolean): string {
  const clauses = ["logical_run_key ILIKE 'screener:%:TW:production:market_screener'"]
  let idx = 0
  if (hasStartDate) clauses.push(`substr(logical_run_key, 10, 10) >= $${++idx}`)
  clauses.push(`substr(logical_run_key, 10, 10) <= $${++idx}`)
  return `SELECT run_id FROM ops.canonical_run_heads WHERE ${clauses.join(' AND ')}`
}

export function buildMultiHorizonListReferencesPgSql(
  contractVersionCount: number,
  hasStartDate: boolean,
): string {
  const n = Math.floor(contractVersionCount)
  if (!Number.isInteger(n) || n <= 0) throw new Error(`invalid_contract_version_count:${contractVersionCount}`)
  let idx = 1
  const verPh = Array.from({ length: n }, () => `$${++idx}`).join(', ')
  const c1 = `$${++idx}`, c2 = `$${++idx}`, c3 = `$${++idx}`
  const clauses = [
    'signal_date <= $1',
    'hard_gate_passed = 1',
    `feature_contract_version IN (${verPh})`,
    `(signal_date, symbol, producer_run_id) > (${c1}, ${c2}, ${c3})`,
  ]
  if (hasStartDate) clauses.push(`signal_date >= $${++idx}`)
  return `
SELECT signal_date, symbol, producer_run_id, stock_id, market_segment, sector, feature_contract_version
  FROM learning.selection_reference_snapshots_v1
 WHERE ${clauses.join(' AND ')}
 ORDER BY signal_date ASC, symbol ASC, producer_run_id ASC
 LIMIT 500
`.trim()
}

export function buildMultiHorizonLoadPriceOutcomesPgSql(stockIdCount: number): string {
  const n = Math.floor(stockIdCount)
  if (!Number.isInteger(n) || n <= 0) throw new Error(`invalid_stock_id_count:${stockIdCount}`)
  const idPh = Array.from({ length: n }, (_, i) => `$${i + 2}`).join(', ')
  const pMin = `$${n + 2}`
  const pMax = `$${n + 3}`
  const pVer = `$${n + 4}`
  return `
SELECT stock_id, price_date, horizon_days, entry_date, entry_raw_open,
       entry_adjustment_factor, exit_date, exit_raw_close,
       exit_adjustment_factor, outcome_known_date
  FROM learning.price_horizon_labels_v2
 WHERE horizon_days = $1
   AND stock_id IN (${idPh})
   AND price_date >= ${pMin}
   AND price_date <= ${pMax}
   AND projection_version = ${pVer}
`.trim()
}

export function buildMultiHorizonUnchangedOutcomesPgSql(dateCount: number): string {
  const n = Math.floor(dateCount)
  if (!Number.isInteger(n) || n <= 0) throw new Error(`invalid_date_count:${dateCount}`)
  const datePh = Array.from({ length: n }, (_, i) => `$${i + 1}`).join(', ')
  const pHorizon = `$${n + 1}`
  const pSchema = `$${n + 2}`
  return `
SELECT signal_date, symbol, producer_run_id, ${STORED_OUTCOME_COLUMNS.join(', ')}
  FROM learning.canonical_selection_outcomes_v1
 WHERE signal_date IN (${datePh})
   AND horizon_days = ${pHorizon}
   AND label_schema_version = ${pSchema}
`.trim()
}

export const MULTI_HORIZON_PERSIST_OUTCOMES_PG_SQL = `
INSERT INTO learning.canonical_selection_outcomes_v1 (
  signal_date, symbol, producer_run_id, horizon_days, label_schema_version,
  market_segment, sector, entry_date, exit_date, outcome_known_date,
  gross_return, transaction_cost_bps, absolute_return_net,
  benchmark_return_net, benchmark_scope, residual_return_net, cross_section_rank,
  adjustment_source, reference_contract_version
)
SELECT (elem.value ->> 0)::text,
       (elem.value ->> 1)::text,
       (elem.value ->> 2)::text,
       (elem.value ->> 3)::bigint,
       (elem.value ->> 4)::text,
       (elem.value ->> 5)::text,
       (elem.value ->> 6)::text,
       (elem.value ->> 7)::text,
       (elem.value ->> 8)::text,
       (elem.value ->> 9)::text,
       (elem.value ->> 10)::double precision,
       (elem.value ->> 11)::double precision,
       (elem.value ->> 12)::double precision,
       (elem.value ->> 13)::double precision,
       (elem.value ->> 14)::text,
       (elem.value ->> 15)::double precision,
       (elem.value ->> 16)::double precision,
       (elem.value ->> 17)::text,
       (elem.value ->> 18)::text
  FROM jsonb_array_elements($1::text::jsonb) AS elem(value)
ON CONFLICT (signal_date, symbol, producer_run_id, horizon_days, label_schema_version) DO UPDATE SET
  market_segment = EXCLUDED.market_segment,
  sector = EXCLUDED.sector,
  entry_date = EXCLUDED.entry_date,
  exit_date = EXCLUDED.exit_date,
  outcome_known_date = EXCLUDED.outcome_known_date,
  gross_return = EXCLUDED.gross_return,
  transaction_cost_bps = EXCLUDED.transaction_cost_bps,
  absolute_return_net = EXCLUDED.absolute_return_net,
  benchmark_return_net = EXCLUDED.benchmark_return_net,
  benchmark_scope = EXCLUDED.benchmark_scope,
  residual_return_net = EXCLUDED.residual_return_net,
  cross_section_rank = EXCLUDED.cross_section_rank,
  adjustment_source = EXCLUDED.adjustment_source,
  reference_contract_version = EXCLUDED.reference_contract_version,
  created_at = ${PG_NOW_UTC_EXPR}
`.trim()

export function buildMultiHorizonRetireRejectedOutcomesPgSql(
  rowCount: number,
  hasReceiptsTable: boolean,
): string {
  const n = Math.floor(rowCount)
  if (!Number.isInteger(n) || n <= 0) throw new Error(`invalid_retire_row_count:${rowCount}`)
  const floorPredicate = hasReceiptsTable
    ? `\n   AND COALESCE((SELECT RIGHT(MAX(artifact_id), 10) FROM learning.learning_retention_releases_v1 WHERE dataset_id = '${PRICE_HORIZON_V2_FLOOR_DATASET}:released_floor'), '') <= signal_date`
    : ''
  let idx = 0
  const clauses = Array.from({ length: n }, () => {
    const p1 = `$${++idx}`, p2 = `$${++idx}`, p3 = `$${++idx}`, p4 = `$${++idx}`, p5 = `$${++idx}`
    const p6 = `$${++idx}`, p7 = `$${++idx}`, p8 = `$${++idx}`, p9 = `$${++idx}`, p10 = `$${++idx}`
    const p11 = `$${++idx}`, p12 = `$${++idx}`, p13 = `$${++idx}`, p14 = `$${++idx}`
    return `(signal_date = ${p1} AND symbol = ${p2} AND producer_run_id = ${p3} AND horizon_days = ${p4} AND label_schema_version = ${p5}${floorPredicate}
   AND EXISTS (SELECT 1 FROM learning.price_horizon_label_rejections_v2 r
     WHERE r.stock_id = ${p6} AND r.price_date = ${p7} AND r.horizon_days = ${p8} AND r.projection_version = ${p9}
       AND r.exit_date IS NOT NULL AND r.exit_date <= ${p10})
   AND NOT EXISTS (SELECT 1 FROM learning.price_horizon_labels_v2 p
     WHERE p.stock_id = ${p11} AND p.price_date = ${p12} AND p.horizon_days = ${p13} AND p.projection_version = ${p14}))`
  })
  return `DELETE FROM learning.canonical_selection_outcomes_v1 WHERE ${clauses.join(' OR ')}`
}
