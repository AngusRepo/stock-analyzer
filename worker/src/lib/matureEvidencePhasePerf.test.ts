import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  CANONICAL_DIRTY_COHORTS_SQL,
  CANONICAL_SELECTION_ADJUSTMENT_SOURCE,
  CANONICAL_SELECTION_ROUNDTRIP_COST_BPS,
  listCanonicalReferences,
  materializeCanonicalSelectionLabelsV4,
} from './canonicalSelectionLabels'
import {
  emptyIndicatorFinalizeProgress,
  markIndicatorFinalizeStageFinished,
  markIndicatorFinalizeStageStarted,
  mergeIndicatorFinalizeProgress,
  parseIndicatorFinalizeProgress,
} from './indicatorFinalizeStages'
import { adaptiveCoveragePagePauseMs, inspectMatureSelectionEvidenceGaps } from './matureSelectionEvidenceRecovery'
import { PRICE_HORIZON_PROJECTION_VERSION } from './priceHorizonProjection'
import { SELECTION_REFERENCE_CONTRACT_VERSION, SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS } from './selectionReferenceEvidence'
import { STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE, listStrategyRewardSourceRows } from './strategyLearning'
import { loadStrategyMarginalEdgeSource } from './strategyMarginalEdgeV4'
import { StrategyOutcomeStream } from './strategyOutcomeStream'
import { STRATEGY_FORMAL_LABELER_VERSION, STRATEGY_FORMAL_LABELER_VERSIONS } from './strategySpec'
import { matureEvidencePhaseTimeDetails } from './updateOrchestrator'

const read = (path: string) => readFileSync(new URL(path, import.meta.url), 'utf8')
const REF = SELECTION_REFERENCE_CONTRACT_VERSION
const LAB = STRATEGY_FORMAL_LABELER_VERSION
const AS_OF = '2026-12-04'
const day = (n: number) => new Date(Date.UTC(2026, 9, 1 + n)).toISOString().slice(0, 10)
const plus = (date: string, days: number) => new Date(Date.parse(`${date}T00:00:00Z`) + days * 86_400_000).toISOString().slice(0, 10)

/** Real SQLite under the production learning schema; only the D1 call surface is adapted. */
function d1(db: DatabaseSync, onQuery?: (sql: string) => void): D1Database {
  return {
    prepare(sql: string) {
      let params: unknown[] = []
      const statement = {
        bind(...values: unknown[]) { params = values; return statement },
        async all() { onQuery?.(sql); return { success: true, results: db.prepare(sql).all(...(params as never[])), meta: {} } },
        async first(column?: string) {
          const row = db.prepare(sql).get(...(params as never[])) as Record<string, unknown> | undefined
          return row ? (column ? row[column] : row) : null
        },
        async run() { return { success: true, meta: { changes: Number(db.prepare(sql).run(...(params as never[])).changes) } } },
      }
      return statement
    },
    async batch(statements: Array<{ run(): Promise<unknown> }>) {
      const out = []
      for (const statement of statements) out.push(await statement.run())
      return out
    },
  } as unknown as D1Database
}

function learningDb(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  db.exec(read('../../domain-schemas/learning.sql'))
  return db
}

const insertReference = (db: DatabaseSync) => db.prepare(`INSERT INTO selection_reference_snapshots_v1(signal_date,symbol,producer_run_id,
  stock_id,market_segment,sector,hard_gate_passed,hard_gate_reason,feature_available,strategy_labeled,strategy_selected,selection_stage,
  strategy_registry_checksum,feature_contract_version,strategy_labeler_version) VALUES (?,?,?,?,?,?,1,'ok',1,1,0,'scored','chk',?,?)`)

// ---------------------------------------------------------------- canonical dirty cohorts

const COHORT = '2026-11-20'
const RUN = 'run-1120'
const HEADS = { [COHORT]: RUN }
const REJECTED_STOCK = 6

/** One cohort: stocks 1-5 have a horizon label, stock 6 only a horizon rejection; then one materialize. */
async function settledCohort(): Promise<DatabaseSync> {
  const db = learningDb()
  const reference = insertReference(db)
  const horizon = db.prepare(`INSERT INTO price_horizon_labels_v1(stock_id,price_date,entry_date,entry_raw_open,entry_adjustment_factor,
    exit_date,exit_raw_close,exit_adjustment_factor,outcome_known_date,source,projection_version) VALUES (?,?,?,?,1,?,?,1,?,'test',?)`)
  for (let stock = 1; stock <= 6; stock++) {
    reference.run(COHORT, `S${stock}`, RUN, stock, 'TSE', 'sec', REF, LAB)
    if (stock !== REJECTED_STOCK) {
      horizon.run(stock, COHORT, plus(COHORT, 1), 10, plus(COHORT, 7), 10 + stock / 10, plus(COHORT, 7), PRICE_HORIZON_PROJECTION_VERSION)
    }
  }
  db.prepare(`INSERT INTO price_horizon_label_rejections_v1(stock_id,price_date,entry_date,exit_date,rejection_reason,source,projection_version)
    VALUES (?,?,?,?,'exit_price_row_missing','test',?)`)
    .run(REJECTED_STOCK, COHORT, plus(COHORT, 1), plus(COHORT, 7), PRICE_HORIZON_PROJECTION_VERSION)
  const first = await materializeCanonicalSelectionLabelsV4(d1(db), { asOfDate: AS_OF, canonicalRunIds: HEADS })
  assert.equal(first.mature_rows, 5)
  assert.equal(first.unavailable_rows, 1)
  return db
}

const dirtySymbols = async (db: DatabaseSync, asOfDate = AS_OF) =>
  (await listCanonicalReferences(d1(db), asOfDate, undefined, undefined, HEADS)).map((row) => row.symbol)
const labelSnapshot = (db: DatabaseSync) => db.prepare(`SELECT signal_date,symbol,producer_run_id,market_segment,sector,absolute_return_net,
  benchmark_return_net,residual_return_net,cross_section_rank,benchmark_scope FROM canonical_selection_labels_v4 ORDER BY symbol`).all()
const ALL = ['S1', 'S2', 'S3', 'S4', 'S5', 'S6']

test('a finished cohort with a recorded rejection is no longer dirty, and a rerun rewrites nothing', async () => {
  const db = await settledCohort()
  try {
    // The former condition (`l.signal_date IS NULL OR ...`) kept this cohort dirty forever.
    const former = CANONICAL_DIRTY_COHORTS_SQL.slice(0, CANONICAL_DIRTY_COHORTS_SQL.indexOf('AND ((l.signal_date IS NULL'))
      + 'AND (l.signal_date IS NULL OR l.adjustment_source IS NOT ?)'
    assert.equal(db.prepare(former).all(AS_OF, ...SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS,
      CANONICAL_SELECTION_ADJUSTMENT_SOURCE).length, 1)
    assert.deepEqual(await dirtySymbols(db), [])
    const before = labelSnapshot(db)
    const rerun = await materializeCanonicalSelectionLabelsV4(d1(db), { asOfDate: AS_OF, canonicalRunIds: HEADS })
    assert.deepEqual([rerun.reference_rows, rerun.persisted_rows], [0, 0])
    assert.deepEqual(labelSnapshot(db), before, 'labels unchanged')
    assert.deepEqual(db.prepare('SELECT symbol,reason_code FROM canonical_selection_label_rejections_v4').all()
      .map((row) => [row.symbol, row.reason_code]), [['S6', 'price_horizon_exit_price_row_missing']])
  } finally { db.close() }
})

test('a rejected row that gains a horizon label, or whose rejection changes, makes its cohort dirty again', async () => {
  const cases: Array<[string, (db: DatabaseSync) => void, string?]> = [
    ['gains a horizon label', (db) => db.prepare(`INSERT INTO price_horizon_labels_v1(stock_id,price_date,entry_date,entry_raw_open,
      entry_adjustment_factor,exit_date,exit_raw_close,exit_adjustment_factor,outcome_known_date,source,projection_version)
      VALUES (?,?,?,10,1,?,11,1,?,'test',?)`).run(REJECTED_STOCK, COHORT, plus(COHORT, 1), plus(COHORT, 7), plus(COHORT, 7),
      PRICE_HORIZON_PROJECTION_VERSION)],
    ['rejection reason changes', (db) => db.exec("UPDATE price_horizon_label_rejections_v1 SET rejection_reason='entry_price_row_missing'")],
    ['rejection from another projection', (db) => db.exec("UPDATE price_horizon_label_rejections_v1 SET projection_version='older'")],
    ['recorded rejection missing', (db) => db.exec('DELETE FROM canonical_selection_label_rejections_v4')],
    ['rejection not yet past its exit (pending)', () => {}, plus(COHORT, 6)],
    ['a label drifts from its horizon', (db) => db.exec("UPDATE canonical_selection_labels_v4 SET exit_raw_close=99 WHERE symbol='S2'")],
    ['a label has another adjustment source', (db) => db.exec("UPDATE canonical_selection_labels_v4 SET adjustment_source='x' WHERE symbol='S3'")],
  ]
  for (const [name, mutate, asOfDate] of cases) {
    const db = await settledCohort()
    try {
      mutate(db)
      assert.deepEqual(await dirtySymbols(db, asOfDate), ALL, name)
    } finally { db.close() }
  }
  // After the row gains its label, the rerun recomputes the whole cohort and clears the rejection.
  const db = await settledCohort()
  try {
    cases[0][1](db)
    const rerun = await materializeCanonicalSelectionLabelsV4(d1(db), { asOfDate: AS_OF, canonicalRunIds: HEADS })
    assert.deepEqual([rerun.reference_rows, rerun.mature_rows, rerun.unavailable_rows], [6, 6, 0])
    assert.equal((db.prepare('SELECT COUNT(*) n FROM canonical_selection_label_rejections_v4').get() as { n: number }).n, 0)
    assert.deepEqual(await dirtySymbols(db), [])
  } finally { db.close() }
})

/** Labels a fresh DB computes from the same sources: the expected result of any recompute. */
async function fromScratchLabels(src: DatabaseSync): Promise<unknown[]> {
  const db = learningDb()
  try {
    for (const table of ['selection_reference_snapshots_v1', 'price_horizon_labels_v1', 'price_horizon_label_rejections_v1']) {
      for (const row of src.prepare(`SELECT * FROM ${table}`).all() as Record<string, unknown>[]) {
        const columns = Object.keys(row)
        db.prepare(`INSERT INTO ${table}(${columns.join(',')}) VALUES (${columns.map(() => '?').join(',')})`)
          .run(...(Object.values(row) as never[]))
      }
    }
    await materializeCanonicalSelectionLabelsV4(d1(db), { asOfDate: AS_OF, canonicalRunIds: HEADS })
    return labelSnapshot(db)
  } finally { db.close() }
}

test('a republished reference sector or market segment makes the cohort dirty, and the rerun matches a from-scratch recompute', async () => {
  const cases: Array<[string, string]> = [
    ['sector', "UPDATE selection_reference_snapshots_v1 SET sector='other' WHERE symbol='S1'"],
    ['market segment', "UPDATE selection_reference_snapshots_v1 SET market_segment='OTC' WHERE symbol IN ('S1','S2')"],
    ['rejected row sector', "UPDATE selection_reference_snapshots_v1 SET sector='other' WHERE symbol='S6'"],
  ]
  for (const [name, mutation] of cases) {
    const db = await settledCohort()
    try {
      const before = labelSnapshot(db)
      db.exec(mutation)
      const expectDirty = name !== 'rejected row sector' // a rejected row has no label and joins no benchmark
      assert.deepEqual(await dirtySymbols(db), expectDirty ? ALL : [], name)
      await materializeCanonicalSelectionLabelsV4(d1(db), { asOfDate: AS_OF, canonicalRunIds: HEADS })
      const after = labelSnapshot(db)
      assert.deepEqual(after, await fromScratchLabels(db), name)
      if (expectDirty) assert.notDeepEqual(after, before, `${name}: the label moved`)
      assert.deepEqual(db.prepare('SELECT l.symbol FROM canonical_selection_labels_v4 l JOIN selection_reference_snapshots_v1 r'
        + ' ON r.signal_date=l.signal_date AND r.symbol=l.symbol AND r.producer_run_id=l.producer_run_id'
        + ' WHERE l.sector IS NOT r.sector OR l.market_segment IS NOT r.market_segment').all(), [], `${name}: labels carry the reference`)
      assert.deepEqual(await dirtySymbols(db), [], `${name}: settled again`)
    } finally { db.close() }
  }
})

test('the dirty-cohort query searches every large table by index (no SCAN)', async () => {
  const db = await settledCohort()
  try {
    const plan = db.prepare('EXPLAIN QUERY PLAN ' + CANONICAL_DIRTY_COHORTS_SQL)
      .all(AS_OF, ...SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS, PRICE_HORIZON_PROJECTION_VERSION, AS_OF,
        CANONICAL_SELECTION_ADJUSTMENT_SOURCE, CANONICAL_SELECTION_ROUNDTRIP_COST_BPS)
      .map((row) => String((row as { detail: string }).detail))
    const text = plan.join(' | ')
    assert.doesNotMatch(text, /\bSCAN\b/, text)
    for (const alias of ['r', 'l', 'h', 'hr', 'cr']) assert.match(text, new RegExp(`SEARCH ${alias} USING`), text)
    assert.match(text, /SEARCH cr USING COVERING INDEX sqlite_autoindex_canonical_selection_label_rejections_v4_1/, text)
  } finally { db.close() }
})

// ---------------------------------------------------------------- reward source and marginal-edge paging

/** Four dated cohorts of R symbols x 3 strategies, all mature by AS_OF, each with a ready matrix run. */
function seedMatrix(R: number): { db: DatabaseSync; heads: Record<string, string> } {
  const db = learningDb()
  const heads: Record<string, string> = {}
  const reference = insertReference(db)
  const cell = db.prepare(`INSERT INTO strategy_label_matrix_v4(signal_date,symbol,producer_run_id,strategy_id,strategy_version,strategy_status,
    alpha_bucket,family_id,production_owner,strategy_hit,weak_label,affinity,position_weight,overlap,labeler_version,strategy_registry_checksum,
    reference_contract_version,evaluable) VALUES (?,?,?,?,'v1','active','trend','fam',1,?,0.1,0.2,0.3,0,?,'chk',?,1)`)
  const label = db.prepare(`INSERT INTO canonical_selection_labels_v4(signal_date,symbol,producer_run_id,entry_date,exit_date,outcome_known_date,
    entry_raw_open,exit_raw_close,entry_adjustment_factor,exit_adjustment_factor,gross_return,transaction_cost_bps,absolute_return_net,
    benchmark_return_net,benchmark_scope,residual_return_net,cross_section_rank,adjustment_source,reference_contract_version)
    VALUES (?,?,?,date(?,'+1 day'),date(?,'+6 days'),date(?,'+6 days'),10,11,1,1,0.1,18,?,0.01,'sector',?,0.5,'adj',?)`)
  const run = db.prepare(`INSERT INTO strategy_label_matrix_runs_v4(producer_run_id,signal_date,status,reference_candidate_count,strategy_count,
    expected_cell_count,persisted_cell_count,strategy_registry_checksum,labeler_version,reference_contract_version) VALUES (?,?,'ready',?,3,?,?,'chk',?,?)`)
  const spec = db.prepare(`INSERT INTO strategy_spec_registry(strategy_id,version,name,status,alpha_bucket,thesis) VALUES (?,'v1',?,'active','trend','t')`)
  for (let s = 0; s < 3; s++) spec.run(`strat_${s}`, `strat_${s}`)
  for (let n = 0; n < 4; n++) {
    const date = day(n)
    const producer = `run-${n}`
    heads[date] = producer
    run.run(producer, date, R, R * 3, R * 3, LAB, REF)
    for (let k = 0; k < R; k++) {
      // Mixed-case symbols: the keyset order is binary, as in D1.
      const symbol = (k % 2 ? 'a' : 'B') + String(1000 + k)
      reference.run(date, symbol, producer, 1 + k, k % 3 ? 'OTC' : 'TSE', `sec${k % 4}`, REF, LAB)
      label.run(date, symbol, producer, date, date, date, (k % 13) / 100 - 0.05, (k % 7) / 100 - 0.03, REF)
      for (let s = 0; s < 3; s++) cell.run(date, symbol, producer, `strat_${s}`, (k * 7 + s * 3 + n) % 4 === 0 ? 1 : 0, LAB, REF)
    }
  }
  return { db, heads }
}

test('reward source rows are identical at the finalizer page size, in fewer pages', async () => {
  const { db, heads } = seedMatrix(1400) // ~1050 hits a date: two 1000-row pages, one 5000-row page
  try {
    const read = async (limit?: number) => {
      let pages = 0
      const rows = await listStrategyRewardSourceRows(d1(db, (sql) => { if (/FROM strategy_label_matrix_v4 m/.test(sql)) pages++ }),
        { endDate: AS_OF, canonicalRunIds: heads, pagePauseMs: 0, ...(limit ? { limit } : {}) })
      return { rows, pages }
    }
    const before = await read()
    const after = await read(STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE)
    assert.equal(STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE, 5000)
    assert.ok(before.rows.length > 4000, `${before.rows.length}`)
    assert.deepEqual(after.rows, before.rows, 'same rows, same order')
    assert.equal(before.pages, 8)
    assert.equal(after.pages, 4)
  } finally { db.close() }
})

test('marginal-edge source read one date per query keeps the cells and fingerprint of the paged read', async () => {
  const { db, heads } = seedMatrix(300)
  try {
    const startDate = plus(AS_OF, -540)
    const load = async (options: { dateRowBound?: number; pagePauseMs?: number }) => {
      const result = await loadStrategyMarginalEdgeSource(d1(db), AS_OF, startDate, heads, { pagePauseMs: 0, ...options })
      return { cells: result.source.cells, queries: result.queries, fingerprint: result.source.finish(), rows: result.source.sourceRows }
    }
    const perDate = await load({})
    const formerPages = await load({ dateRowBound: 5000 })
    const tinyPages = await load({ dateRowBound: 7 })
    assert.equal(perDate.rows, 4 * 300 * 3)
    assert.equal(perDate.queries, 4, 'one query per signal date')
    assert.ok(tinyPages.queries > 400, 'a date above the bound keeps paging')
    for (const other of [formerPages, tinyPages]) {
      assert.equal(other.fingerprint, perDate.fingerprint)
      assert.equal(other.rows, perDate.rows)
      assert.deepEqual(other.cells, perDate.cells)
    }
    // Independent reference: every row in (signal_date, symbol, strategy, version) order, hashed in one stream.
    const placeholders = STRATEGY_FORMAL_LABELER_VERSIONS.map(() => '?').join(',')
    const all = db.prepare(`
      SELECT m.signal_date, m.symbol, m.strategy_id, m.strategy_version, m.family_id, m.production_owner, m.strategy_hit,
             l.absolute_return_net, l.residual_return_net
        FROM strategy_label_matrix_v4 m
        JOIN strategy_label_matrix_runs_v4 mr ON mr.producer_run_id=m.producer_run_id AND mr.signal_date=m.signal_date
         AND mr.status='ready' AND mr.labeler_version IN (${placeholders}) AND m.labeler_version=mr.labeler_version
        JOIN canonical_selection_labels_v4 l ON l.signal_date=m.signal_date AND l.symbol=m.symbol AND l.producer_run_id=m.producer_run_id
       ORDER BY m.signal_date, m.symbol, m.strategy_id, m.strategy_version
    `).all(...STRATEGY_FORMAL_LABELER_VERSIONS) as never[]
    const reference = new StrategyOutcomeStream()
    reference.append(all)
    assert.equal(reference.finish(), perDate.fingerprint)
    // The pause now falls between dates.
    const started = Date.now()
    await loadStrategyMarginalEdgeSource(d1(db), AS_OF, startDate, heads, { pagePauseMs: 25 })
    assert.ok(Date.now() - started >= 3 * 25 - 5, 'pauses between the four date queries')
  } finally { db.close() }
})

// ---------------------------------------------------------------- recover coverage pause

test('the coverage pause follows the previous page cost within [1 s, 10 s]', () => {
  assert.equal(adaptiveCoveragePagePauseMs({ durationMs: 160, rowsRead: 33_000 }), 1_000, '2026-12-04 page: the floor')
  assert.equal(adaptiveCoveragePagePauseMs({ durationMs: 3_200, rowsRead: 1_000_000 }), 9_600, '2026-11-06 page: about the old 10 s')
  assert.equal(adaptiveCoveragePagePauseMs({ durationMs: 200, rowsRead: 1_000_000 }), 9_600, 'rows_read alone sets a heavy page')
  assert.equal(adaptiveCoveragePagePauseMs({ durationMs: 13_000, rowsRead: 10 }), 10_000, 'an overload retry inside a page: the ceiling')
  assert.equal(adaptiveCoveragePagePauseMs({ durationMs: 50, rowsRead: null }), 10_000, 'unknown rows_read: the ceiling')
})

const VERIFIED_KEY = 'mature-selection-evidence:verified-heads:v1'
const COVERAGE_HEADS = Array.from({ length: 10 }, (_, index) => ({
  signal_date: `2026-07-${String(index + 10).padStart(2, '0')}`, run_id: `screener-${index}`,
}))

function coverageEnv(rowsRead: number, kvOptions: { failGet?: boolean } = {}) {
  const store = new Map<string, string>()
  const db = {
    prepare(sql: string) {
      const normalized = sql.replace(/\s+/g, ' ')
      let args: unknown[] = []
      const statement = {
        bind: (...values: unknown[]) => { args = values; return statement },
        first: async () => normalized.includes('FROM market_trading_sessions') ? { session_date: '2026-07-29' } : { signal_date: '2026-07-19' },
        all: async () => {
          if (!normalized.includes('WITH target_heads')) return { results: COVERAGE_HEADS }
          const pairs = Array.from({ length: (args.length - 10) / 2 }, (_, i) => [String(args[i * 2]), String(args[i * 2 + 1])])
          return {
            results: pairs.map(([date, run]) => ({
              signal_date: date, producer_run_id: run, reference_rows: 100, identity_rows: 100, matrix_rows: 30, expected_matrix_rows: 30,
              persisted_matrix_rows: 30, horizon_rows: 100, horizon_unavailable_rows: 0,
              // One head stays a gap, so later inspections page it plus the recheck page.
              label_rows: date === '2026-07-10' ? 99 : 100, label_unavailable_rows: 0,
            })),
            meta: { rows_read: rowsRead },
          }
        },
      }
      return statement
    },
  }
  const kv = {
    get: async (key: string, type?: string) => {
      if (kvOptions.failGet) throw new Error('kv get down')
      const value = store.get(key)
      return value == null ? null : type === 'json' ? JSON.parse(value) : value
    },
    put: async (key: string, value: string) => { store.set(key, value) },
  }
  return { env: { DB: db, KV: kv, MULTI_D1_ACTIVE_DOMAINS: '' } as any, store }
}

test('marked inspections pause adaptively; a full rescan keeps the 10 s pause', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const inspect = async (env: any) => {
    const pauses: number[] = []
    const result = await inspectMatureSelectionEvidenceGaps(env, '2026-07-30', {
      onPagePause: (ms) => { pauses.push(ms); setImmediate(() => t.mock.timers.tick(ms)) },
    })
    return { pauses, scanned: result.scannedDates }
  }
  const light = coverageEnv(33_000)
  assert.deepEqual(await inspect(light.env), { pauses: [10_000], scanned: 10 }, 'no markers yet: full rescan')
  assert.deepEqual(await inspect(light.env), { pauses: [1_000], scanned: 9 }, 'markers: one gap plus the recheck page, adaptive')

  const heavy = coverageEnv(1_000_000)
  await inspect(heavy.env)
  assert.deepEqual((await inspect(heavy.env)).pauses, [9_600], 'a heavy page still earns a long pause')

  const unreadable = coverageEnv(33_000, { failGet: true })
  assert.deepEqual((await inspect(unreadable.env)).pauses, [10_000], 'markers unreadable: full rescan')

  const bumped = coverageEnv(33_000)
  await inspect(bumped.env)
  const stored = JSON.parse(bumped.store.get(VERIFIED_KEY)!)
  bumped.store.set(VERIFIED_KEY, JSON.stringify({ ...stored, contract: 'older-contract' }))
  assert.deepEqual(await inspect(bumped.env), { pauses: [10_000], scanned: 10 }, 'contract bump: full rescan')

  const overridden: number[] = []
  await inspectMatureSelectionEvidenceGaps(light.env, '2026-07-30', {
    pagePauseMs: 0, onPagePause: (ms) => { overridden.push(ms); setImmediate(() => t.mock.timers.tick(ms)) },
  })
  assert.deepEqual(overridden, [0], 'the fixed test override still applies')
})

// ---------------------------------------------------------------- per-stage start/finish

test('finalize progress records each stage start and finish beside the unchanged done strings', () => {
  const progress = emptyIndicatorFinalizeProgress('2026-12-04T14:00:00.000Z')
  markIndicatorFinalizeStageStarted(progress, 'reward_ledger', '2026-12-04T14:10:00.000Z')
  assert.deepEqual(progress.current, { stage: 'reward_ledger', started_at: '2026-12-04T14:10:00.000Z' })
  assert.equal(progress.mature_started_at, '2026-12-04T14:10:00.000Z')
  assert.deepEqual(progress.stage_times?.reward_ledger, { started_at: '2026-12-04T14:10:00.000Z', finished_at: null })
  markIndicatorFinalizeStageFinished(progress, 'reward_ledger', 'reward_source=100 reward_rows=100', '2026-12-04T14:14:00.000Z')
  assert.equal(progress.done.reward_ledger, 'reward_source=100 reward_rows=100', 'done stays a plain summary string')
  assert.equal(progress.current, null)
  assert.deepEqual(progress.stage_times?.reward_ledger,
    { started_at: '2026-12-04T14:10:00.000Z', finished_at: '2026-12-04T14:14:00.000Z' })

  // Round trip through KV JSON; malformed entries are dropped.
  const parsed = parseIndicatorFinalizeProgress(JSON.parse(JSON.stringify({
    ...progress, stage_times: { ...progress.stage_times, bogus: { started_at: 'x' }, pre: 7 },
  })))!
  assert.deepEqual(parsed.stage_times, progress.stage_times)
  assert.deepEqual(parsed.done, progress.done)
  // Records written before the field still parse.
  const legacy = parseIndicatorFinalizeProgress({ done: { pre: 'r' }, current: null, mature_started_at: null, updated_at: 'x' })!
  assert.deepEqual(legacy.done, { pre: 'r' })
  assert.deepEqual(legacy.stage_times, {})

  // Merge keeps the later run of a stage, and the finished entry of the same run.
  const stored = { ...emptyIndicatorFinalizeProgress('a'), stage_times: {
    pre: { started_at: '2026-12-04T14:00:00.000Z', finished_at: '2026-12-04T14:05:00.000Z' },
    canonical_selection_labels: { started_at: '2026-12-04T14:10:00.000Z', finished_at: null },
  } }
  const carried = { ...emptyIndicatorFinalizeProgress('b'), stage_times: {
    pre: { started_at: '2026-12-04T14:00:00.000Z', finished_at: null },
    canonical_selection_labels: { started_at: '2026-12-04T14:10:00.000Z', finished_at: '2026-12-04T14:14:00.000Z' },
    reward_ledger: { started_at: '2026-12-04T14:15:00.000Z', finished_at: null },
  } }
  assert.deepEqual(mergeIndicatorFinalizeProgress(stored, carried).stage_times, {
    pre: { started_at: '2026-12-04T14:00:00.000Z', finished_at: '2026-12-04T14:05:00.000Z' },
    canonical_selection_labels: { started_at: '2026-12-04T14:10:00.000Z', finished_at: '2026-12-04T14:14:00.000Z' },
    reward_ledger: { started_at: '2026-12-04T14:15:00.000Z', finished_at: null },
  })
  const retried = { ...emptyIndicatorFinalizeProgress('c'), stage_times: {
    canonical_selection_labels: { started_at: '2026-12-04T14:30:00.000Z', finished_at: null },
  } }
  assert.deepEqual(mergeIndicatorFinalizeProgress(stored, retried).stage_times?.canonical_selection_labels,
    { started_at: '2026-12-04T14:30:00.000Z', finished_at: null }, 'a retry is the latest run')
})

test('the mature-evidence success entry lists each phase start, finish and wall time', () => {
  assert.deepEqual(matureEvidencePhaseTimeDetails({
    reward_ledger: { started_at: '2026-12-04T14:20:00.000Z', finished_at: '2026-12-04T14:22:30.000Z' },
    recover_mature_selection: { started_at: '2026-12-04T14:01:00.000Z', finished_at: null },
  }), [
    'phase=recover_mature_selection started_at=2026-12-04T14:01:00.000Z finished_at=unknown',
    'phase=reward_ledger started_at=2026-12-04T14:20:00.000Z finished_at=2026-12-04T14:22:30.000Z wall_ms=150000',
  ])
  const source = read('./updateOrchestrator.ts')
  assert.match(source, /markIndicatorFinalizeStageStarted\(progress, stage, new Date\(\)\.toISOString\(\)\)/)
  assert.match(source, /markIndicatorFinalizeStageFinished\(progress, stage, summary, new Date\(\)\.toISOString\(\)\)/)
  assert.match(source, /details: matureEvidencePhaseTimeDetails\(phaseTimes\)/)
  assert.match(source, /phase: stage, finished, startedAt: progress\.mature_started_at, phaseTimes,/)
})
