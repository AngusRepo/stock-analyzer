import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  LEARNING_READ_OVERLOAD_MAX_RETRIES,
  LEARNING_READ_OVERLOAD_RETRY_DELAY_MS,
  LEARNING_READ_PAUSE_MAX_MS,
  LEARNING_READ_PAUSE_MIN_MS,
  LEARNING_READ_PAUSE_MULTIPLIER,
  computeLearningReadPauseMs,
  createLearningReadPacer,
  isLearningReadRetryableError,
} from './learningReadPacing'
import { SELECTION_REFERENCE_CONTRACT_VERSION } from './selectionReferenceEvidence'
import {
  STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE,
  listStrategyRewardSourceRows,
  refreshStrategyRewardLedger,
  runStrategyLearningFinalizerStage,
} from './strategyLearning'
import {
  isStrategyLearningDeferredFailure,
  isTransientD1Overload,
  type StrategyLearningRecoveryRow,
} from './strategyLearningRecoveryWatchdog'
import {
  isStrategyLearningLeaseLost,
  isStrategyLearningTerminalFailure,
} from './strategyLearningRunState'
import {
  loadStrategyMarginalEdgeSource,
  refreshStrategyMarginalEdgeV4,
} from './strategyMarginalEdgeV4'
import { StrategyOutcomeStream } from './strategyOutcomeStream'
import { STRATEGY_FORMAL_LABELER_VERSION, STRATEGY_FORMAL_LABELER_VERSIONS } from './strategySpec'

const read = (path: string) => readFileSync(new URL(path, import.meta.url), 'utf8')
const REF = SELECTION_REFERENCE_CONTRACT_VERSION
const LAB = STRATEGY_FORMAL_LABELER_VERSION
const AS_OF = '2026-12-22'
const day = (n: number) => new Date(Date.UTC(2026, 9, 1 + n)).toISOString().slice(0, 10)
const plus = (date: string, days: number) => new Date(Date.parse(`${date}T00:00:00Z`) + days * 86_400_000).toISOString().slice(0, 10)

type QueryHookContext = {
  sql: string
  params: unknown[]
  kind: 'all' | 'first' | 'run'
}

type MockD1Hooks = {
  onQuery?: (ctx: QueryHookContext) => { durationMs?: number; error?: Error } | undefined | void
  onWrite?: (sql: string) => void
}

function d1(db: DatabaseSync, hooks: MockD1Hooks = {}): D1Database {
  const isWriteSql = (sql: string) => /^\s*(?:INSERT|UPDATE|DELETE|REPLACE|CREATE|DROP|ALTER)\b/i.test(sql)
  return {
    prepare(sql: string) {
      let params: unknown[] = []
      const statement = {
        bind(...values: unknown[]) {
          params = values
          return statement
        },
        async all() {
          if (isWriteSql(sql)) hooks.onWrite?.(sql)
          const effect = hooks.onQuery?.({ sql, params, kind: 'all' }) || undefined
          if (effect?.error) throw effect.error
          const results = db.prepare(sql).all(...(params as never[]))
          return {
            success: true,
            results,
            meta: effect?.durationMs !== undefined ? { duration: effect.durationMs } : {},
          }
        },
        async first(column?: string) {
          if (isWriteSql(sql)) hooks.onWrite?.(sql)
          const effect = hooks.onQuery?.({ sql, params, kind: 'first' }) || undefined
          if (effect?.error) throw effect.error
          const row = db.prepare(sql).get(...(params as never[])) as Record<string, unknown> | undefined
          return row ? (column ? row[column] : row) : null
        },
        async run() {
          if (isWriteSql(sql)) hooks.onWrite?.(sql)
          const effect = hooks.onQuery?.({ sql, params, kind: 'run' }) || undefined
          if (effect?.error) throw effect.error
          return { success: true, meta: { changes: Number(db.prepare(sql).run(...(params as never[])).changes) } }
        },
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

/** Five dated cohorts of R symbols x 3 strategies, all mature by AS_OF, with ready matrix runs. */
function seedLearningFixture(dates = 5, symbolsPerDate = 20): { db: DatabaseSync; heads: Record<string, string>; signalDates: string[] } {
  const db = new DatabaseSync(':memory:')
  db.exec(read('../../domain-schemas/learning.sql'))
  db.exec("INSERT OR IGNORE INTO strategy_replacement_authority_v1 (singleton_id, owner, reason) VALUES (1, 'original_paired_daily_nav', 'paper_nav_governance_cutover')")
  const heads: Record<string, string> = {}
  const signalDates: string[] = []
  const reference = db.prepare(`INSERT INTO selection_reference_snapshots_v1(signal_date,symbol,producer_run_id,
    stock_id,market_segment,sector,hard_gate_passed,hard_gate_reason,feature_available,strategy_labeled,strategy_selected,selection_stage,
    strategy_registry_checksum,feature_contract_version,strategy_labeler_version) VALUES (?,?,?,?,?,?,1,'ok',1,1,0,'scored','chk',?,?)`)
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
  for (let n = 0; n < dates; n++) {
    const date = day(n)
    signalDates.push(date)
    const producer = `run-${n}`
    heads[date] = producer
    run.run(producer, date, symbolsPerDate, symbolsPerDate * 3, symbolsPerDate * 3, LAB, REF)
    for (let k = 0; k < symbolsPerDate; k++) {
      const symbol = (k % 2 ? 'a' : 'B') + String(1000 + k)
      reference.run(date, symbol, producer, 1 + k, k % 3 ? 'OTC' : 'TSE', `sec${k % 4}`, REF, LAB)
      label.run(date, symbol, producer, date, date, date, (k % 13) / 100 - 0.05, (k % 7) / 100 - 0.03, REF)
      for (let s = 0; s < 3; s++) {
        cell.run(date, symbol, producer, `strat_${s}`, (k * 7 + s * 3 + n) % 3 === 0 ? 1 : 0, LAB, REF)
      }
    }
  }
  return { db, heads, signalDates }
}

// ---------------------------------------------------------------- cost-based pause formula

test('computeLearningReadPauseMs follows cost = max(actual, meta) * 2 clamped to [200, 5000] ms', () => {
  assert.equal(LEARNING_READ_PAUSE_MULTIPLIER, 2)
  assert.equal(LEARNING_READ_PAUSE_MIN_MS, 200)
  assert.equal(LEARNING_READ_PAUSE_MAX_MS, 5_000)
  assert.equal(LEARNING_READ_OVERLOAD_RETRY_DELAY_MS, 12_000)
  assert.equal(LEARNING_READ_OVERLOAD_MAX_RETRIES, 3)

  // Exact SPEC §4 checkpoints: cost 100 / 424 / 5,000 ms -> 200 / 848 / 5,000 ms
  assert.equal(computeLearningReadPauseMs(100), 200)
  assert.equal(computeLearningReadPauseMs(424), 848)
  assert.equal(computeLearningReadPauseMs(5_000), 5_000)

  // Bounds and max(actual, meta.duration)
  assert.equal(computeLearningReadPauseMs(0, 0), 200)
  assert.equal(computeLearningReadPauseMs(10, 424), 848)
  assert.equal(computeLearningReadPauseMs(424, 10), 848)
  assert.equal(computeLearningReadPauseMs(2_500, 100), 5_000)
  assert.equal(computeLearningReadPauseMs(100, 5_000), 5_000)
  assert.equal(computeLearningReadPauseMs(NaN, undefined), 200)
})

test('isLearningReadRetryableError delegates to isD1CapacityError (retryable vs deterministic SQL)', () => {
  assert.equal(isLearningReadRetryableError(new Error('D1_ERROR: D1 DB is overloaded')), true)
  assert.equal(isLearningReadRetryableError(new Error('Requests queued for too long')), true)
  assert.equal(isLearningReadRetryableError(new Error('D1_ERROR: SQLITE_BUSY')), true)
  assert.equal(isLearningReadRetryableError(new Error('Network connection lost')), true)
  assert.equal(isLearningReadRetryableError(new Error('D1_ERROR: UNIQUE constraint failed: x.id')), false)
  assert.equal(isLearningReadRetryableError(new Error('D1_ERROR: no such column: foo')), false)
  assert.equal(isLearningReadRetryableError(new Error('strategy_learning_lease_lost:2026-12-22:r1:o1')), false)
})

test('pacer uses cost-based pauses, excludes retry waits from cost, and logs stage summary', async () => {
  let clock = 1_000
  const sleeps: number[] = []
  const observedPauses: Array<{ pauseMs: number; costMs: number }> = []
  const logs: string[] = []
  const pacer = createLearningReadPacer({
    stage: 'marginal_edge',
    now: () => clock,
    sleep: async (ms) => {
      sleeps.push(ms)
      clock += ms
    },
    onPause: (pauseMs, costMs) => observedPauses.push({ pauseMs, costMs }),
    log: (line) => logs.push(line),
  })

  // Page 1: actual=50ms, meta.duration=100ms -> cost=100 -> next pause=200ms
  await pacer.runPage(async () => {
    clock += 50
    return { results: [], meta: { duration: 100 } }
  })
  // Page 2: fails once with overload (12,000ms wait MUST NOT inflate cost), succeeds in 424ms -> next pause=848ms
  let p2Attempts = 0
  await pacer.runPage(async () => {
    p2Attempts += 1
    if (p2Attempts === 1) {
      clock += 30
      throw new Error('D1_ERROR: D1 DB is overloaded')
    }
    clock += 424
    return { results: [], meta: { duration: 200 } }
  })
  // Page 3: actual=10ms, meta.duration=5000ms -> cost=5000 -> next pause=5000ms
  await pacer.runPage(async () => {
    clock += 10
    return { results: [], meta: { duration: 5_000 } }
  })
  // Page 4: succeeds (no pause after last page)
  await pacer.runPage(async () => {
    clock += 5
    return { results: [], meta: { duration: 5 } }
  })

  const summary = pacer.finish('ok')
  assert.deepEqual(observedPauses, [
    { pauseMs: 200, costMs: 100 },
    { pauseMs: 848, costMs: 424 },
    { pauseMs: 5_000, costMs: 5_000 },
  ])
  assert.deepEqual(sleeps, [200, 12_000, 848, 5_000])
  assert.equal(summary.queries, 4)
  assert.equal(summary.retries, 1)
  assert.equal(summary.totalPauseMs, 200 + 848 + 5_000)
  assert.equal(logs.length, 1)
  assert.match(logs[0], /stage=marginal_edge status=ok queries=4 retries=1 total_pause_ms=6048 total_duration_ms=\d+/)
})

// ---------------------------------------------------------------- marginal_edge integration tests

test('marginal_edge: equivalence, cost-based pauses, and single-page overload retry (no restart from day 1)', async () => {
  const { db, heads, signalDates } = seedLearningFixture(5, 25)
  try {
    const startDate = plus(AS_OF, -540)
    // Clean reference run (explicit pagePauseMs: 0)
    const clean = await loadStrategyMarginalEdgeSource(d1(db), AS_OF, startDate, heads, {
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })
    const cleanFingerprint = clean.source.finish()

    // Independent SQLite reference
    const placeholders = STRATEGY_FORMAL_LABELER_VERSIONS.map(() => '?').join(',')
    const sqlRef = db.prepare(`
      SELECT m.signal_date, m.symbol, m.strategy_id, m.strategy_version, m.family_id, m.production_owner, m.strategy_hit,
             l.absolute_return_net, l.residual_return_net
        FROM strategy_label_matrix_v4 m
        JOIN strategy_label_matrix_runs_v4 mr ON mr.producer_run_id=m.producer_run_id AND mr.signal_date=m.signal_date
         AND mr.status='ready' AND mr.labeler_version IN (${placeholders}) AND m.labeler_version=mr.labeler_version
        JOIN canonical_selection_labels_v4 l ON l.signal_date=m.signal_date AND l.symbol=m.symbol AND l.producer_run_id=m.producer_run_id
       ORDER BY m.signal_date, m.symbol, m.strategy_id, m.strategy_version
    `).all(...STRATEGY_FORMAL_LABELER_VERSIONS) as never[]
    const refStream = new StrategyOutcomeStream()
    refStream.append(sqlRef)
    assert.equal(cleanFingerprint, refStream.finish())

    // Inject overload once on date #3 (index 2) + varying meta.duration for cost-based pacing
    const durationsByDate = new Map<string, number>([
      [signalDates[0], 100],
      [signalDates[1], 424],
      [signalDates[2], 5_000],
      [signalDates[3], 300],
      [signalDates[4], 100],
    ])
    const queriedDates: string[] = []
    let date3Fails = 0
    let clock = 10_000
    const sleeps: number[] = []
    const pauses: number[] = []
    const logs: string[] = []

    const retried = await loadStrategyMarginalEdgeSource(
      d1(db, {
        onQuery: ({ sql, params }) => {
          if (!/FROM strategy_label_matrix_v4 m/.test(sql)) return
          const date = String(params[0])
          queriedDates.push(date)
          if (date === signalDates[2] && date3Fails === 0) {
            date3Fails += 1
            return { error: new Error('D1_ERROR: D1 DB is overloaded') }
          }
          return { durationMs: durationsByDate.get(date) ?? 100 }
        },
      }),
      AS_OF,
      startDate,
      heads,
      {
        pacing: {
          now: () => clock,
          sleep: async (ms) => {
            sleeps.push(ms)
            clock += ms
          },
          onPause: (ms) => pauses.push(ms),
          log: (line) => logs.push(line),
        },
      },
    )

    // Exact same-page retry: dates 0, 1 queried once; date 2 queried twice; dates 3, 4 once
    assert.deepEqual(queriedDates, [
      signalDates[0],
      signalDates[1],
      signalDates[2],
      signalDates[2],
      signalDates[3],
      signalDates[4],
    ])
    assert.deepEqual(pauses, [200, 848, 5_000, 600])
    assert.deepEqual(sleeps, [200, 848, 12_000, 5_000, 600])
    assert.equal(retried.queries, 5)
    assert.equal(retried.pacing.retries, 1)
    assert.equal(retried.source.finish(), cleanFingerprint, 'fingerprint must match clean run')
    assert.deepEqual(retried.source.cells, clean.source.cells, 'cells, columns, and order must match clean run')
    assert.equal(logs.length, 1)
    assert.match(logs[0], /stage=marginal_edge status=ok queries=5 retries=1/)
  } finally {
    db.close()
  }
})

// ---------------------------------------------------------------- reward_ledger integration tests

test('reward_ledger: equivalence, cost-based pauses, and single-page overload retry (no restart from day 1)', async () => {
  const { db, heads, signalDates } = seedLearningFixture(5, 25)
  try {
    // Clean reference run
    const clean = await listStrategyRewardSourceRows(d1(db), {
      endDate: AS_OF,
      canonicalRunIds: heads,
      limit: STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE,
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })
    assert.ok(clean.length > 0)

    const durationsByDate = new Map<string, number>([
      [signalDates[0], 100],
      [signalDates[1], 424],
      [signalDates[2], 5_000],
      [signalDates[3], 300],
      [signalDates[4], 100],
    ])
    const queriedDates: string[] = []
    let date3Fails = 0
    let clock = 20_000
    const sleeps: number[] = []
    const pauses: number[] = []
    const logs: string[] = []

    const retried = await listStrategyRewardSourceRows(
      d1(db, {
        onQuery: ({ sql, params }) => {
          if (!/FROM strategy_label_matrix_v4 m/.test(sql)) return
          // Last 3 params for single-date pass are [signalDate, signalDate, pageSize]
          const date = String(params[params.length - 2])
          queriedDates.push(date)
          if (date === signalDates[2] && date3Fails === 0) {
            date3Fails += 1
            return { error: new Error('D1_ERROR: D1 DB is overloaded') }
          }
          return { durationMs: durationsByDate.get(date) ?? 100 }
        },
      }),
      {
        endDate: AS_OF,
        canonicalRunIds: heads,
        limit: STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE,
        pacing: {
          now: () => clock,
          sleep: async (ms) => {
            sleeps.push(ms)
            clock += ms
          },
          onPause: (ms) => pauses.push(ms),
          log: (line) => logs.push(line),
        },
      },
    )

    assert.deepEqual(queriedDates, [
      signalDates[0],
      signalDates[1],
      signalDates[2],
      signalDates[2],
      signalDates[3],
      signalDates[4],
    ])
    assert.deepEqual(pauses, [200, 848, 5_000, 600])
    assert.deepEqual(sleeps, [200, 848, 12_000, 5_000, 600])
    assert.deepEqual(retried, clean, 'reward rows, columns, and order must match clean run')
    assert.equal(logs.length, 1)
    assert.match(logs[0], /stage=reward_ledger status=ok queries=5 retries=1/)
  } finally {
    db.close()
  }
})

// ---------------------------------------------------------------- max retries exhausted & watchdog compatibility

test('exhausted overload retries throw original error and stay watchdog-recognized for both stages', async () => {
  const { db, heads } = seedLearningFixture(3, 10)
  try {
    const startDate = plus(AS_OF, -540)
    for (const stage of ['marginal_edge', 'reward_ledger'] as const) {
      const original = new Error('D1_ERROR: D1 DB is overloaded: test-origin')
      let attempts = 0
      const retrySleeps: number[] = []
      const failingDb = d1(db, {
        onQuery: ({ sql }) => {
          if (/FROM strategy_label_matrix_v4 m/.test(sql)) {
            attempts += 1
            return { error: original }
          }
        },
      })

      let caughtRaw: unknown
      try {
        if (stage === 'marginal_edge') {
          await loadStrategyMarginalEdgeSource(failingDb, AS_OF, startDate, heads, {
            pagePauseMs: 0,
            pacing: {
              sleep: async (ms) => { retrySleeps.push(ms) },
              log: () => {},
            },
          })
        } else {
          await listStrategyRewardSourceRows(failingDb, {
            endDate: AS_OF,
            canonicalRunIds: heads,
            limit: STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE,
            pagePauseMs: 0,
            pacing: {
              sleep: async (ms) => { retrySleeps.push(ms) },
              log: () => {},
            },
          })
        }
      } catch (err) {
        caughtRaw = err
      }
      assert.strictEqual(caughtRaw, original, `${stage}: must throw exact original error object`)
      assert.equal(attempts, 1 + LEARNING_READ_OVERLOAD_MAX_RETRIES, `${stage}: 1 initial + 3 retries`)
      assert.deepEqual(retrySleeps, [12_000, 12_000, 12_000], `${stage}: 3 waits of 12,000 ms`)

      // Verify finalizer wrapping + watchdog recognition
      let stageError: unknown
      try {
        await runStrategyLearningFinalizerStage(stage, async () => { throw caughtRaw })
      } catch (err) {
        stageError = err
      }
      const msg = stageError instanceof Error ? stageError.message : String(stageError)
      assert.equal(msg, `strategy_learning_finalizer_stage_failed:${stage}:${original.message}`)
      const deferredRow = {
        status: 'queued',
        last_error: msg,
      } as StrategyLearningRecoveryRow
      assert.equal(isStrategyLearningDeferredFailure(deferredRow), true, `${stage}: watchdog must recognize deferred failure`)
      assert.equal(isTransientD1Overload(stageError), true, `${stage}: watchdog must classify as transient D1 overload`)
      assert.equal(isStrategyLearningTerminalFailure(stageError), false, `${stage}: must not be terminal failure`)
    }
  } finally {
    db.close()
  }
})

// ---------------------------------------------------------------- non-overload errors do not retry

test('non-overload errors (SQL / constraint) fail immediately with zero retries for both stages', async () => {
  const { db, heads } = seedLearningFixture(3, 10)
  try {
    const startDate = plus(AS_OF, -540)
    for (const stage of ['marginal_edge', 'reward_ledger'] as const) {
      for (const message of ['D1_ERROR: UNIQUE constraint failed: t.id', 'D1_ERROR: no such column: broken']) {
        const sqlError = new Error(message)
        let attempts = 0
        const sleeps: number[] = []
        const brokenDb = d1(db, {
          onQuery: ({ sql }) => {
            if (/FROM strategy_label_matrix_v4 m/.test(sql)) {
              attempts += 1
              return { error: sqlError }
            }
          },
        })
        await assert.rejects(
          () => stage === 'marginal_edge'
            ? loadStrategyMarginalEdgeSource(brokenDb, AS_OF, startDate, heads, {
                pagePauseMs: 0,
                pacing: { sleep: async (ms) => { sleeps.push(ms) }, log: () => {} },
              })
            : listStrategyRewardSourceRows(brokenDb, {
                endDate: AS_OF,
                canonicalRunIds: heads,
                pagePauseMs: 0,
                pacing: { sleep: async (ms) => { sleeps.push(ms) }, log: () => {} },
              }),
          (err: unknown) => err === sqlError,
        )
        assert.equal(attempts, 1, `${stage} (${message}): must not retry`)
        assert.deepEqual(sleeps, [], `${stage} (${message}): must not sleep`)
      }
    }
  } finally {
    db.close()
  }
})

// ---------------------------------------------------------------- lease loss during retry wait stops with 0 reads/writes after

test('lease lost during retry wait stops immediately with 0 reads and 0 writes after loss', async () => {
  const { db, heads, signalDates } = seedLearningFixture(4, 10)
  try {
    for (const stage of ['marginal_edge', 'reward_ledger'] as const) {
      let leaseActive = true
      let readsAfterLoss = 0
      let writesAfterLoss = 0
      let totalMatrixReads = 0
      let retrySleeps = 0
      const leaseError = new Error('strategy_learning_lease_lost:2026-12-22:run-1:owner-1')

      const fencedDb = d1(db, {
        onQuery: ({ sql }) => {
          if (!leaseActive) readsAfterLoss += 1
          if (/FROM strategy_label_matrix_v4 m/.test(sql)) {
            totalMatrixReads += 1
            if (totalMatrixReads === 2) {
              return { error: new Error('D1_ERROR: D1 DB is overloaded') }
            }
          }
        },
        onWrite: () => {
          if (!leaseActive) writesAfterLoss += 1
        },
      })

      const assertLease = async () => {
        if (!leaseActive) throw leaseError
      }

      const pacing = {
        sleep: async (ms: number) => {
          if (ms === LEARNING_READ_OVERLOAD_RETRY_DELAY_MS) {
            retrySleeps += 1
            // Lease expires while waiting out the 12s D1 window.
            leaseActive = false
          }
        },
        log: () => {},
      }

      let telemetryErrors = 0
      let checkpointCalls = 0
      await assert.rejects(
        () => runStrategyLearningFinalizerStage<unknown>(
          stage,
          () => stage === 'marginal_edge'
            ? refreshStrategyMarginalEdgeV4(fencedDb, AS_OF, {
                canonicalRunIds: heads,
                pagePauseMs: 0,
                assertLease,
                pacing,
              })
            : refreshStrategyRewardLedger(fencedDb, {
                endDate: AS_OF,
                dryRun: false,
                canonicalRunIds: heads,
                limit: STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE,
                pagePauseMs: 0,
                assertLease,
                pacing,
              }),
          {
            assertLease: async () => assertLease(),
            onStageComplete: async () => { checkpointCalls += 1 },
            onStageTransition: async (_s, status) => { if (status === 'error') telemetryErrors += 1 },
          },
        ),
        (err: unknown) => isStrategyLearningLeaseLost(err),
      )

      assert.equal(retrySleeps, 1, `${stage}: waited once before noticing lease loss`)
      assert.equal(totalMatrixReads, 2, `${stage}: stopped right after page 2 overload, did not retry page 2 or read dates ${signalDates[2]}+`)
      assert.equal(readsAfterLoss, 0, `${stage}: 0 reads after lease loss`)
      assert.equal(writesAfterLoss, 0, `${stage}: 0 writes after lease loss`)
      assert.equal(checkpointCalls, 0, `${stage}: must not checkpoint after lease loss`)
      assert.equal(telemetryErrors, 0, `${stage}: must not emit stage error telemetry on lease loss`)
    }
  } finally {
    db.close()
  }
})

test('lease lost before retry wait skips the 12s sleep and performs 0 reads/writes after', async () => {
  const { db, heads } = seedLearningFixture(3, 10)
  try {
    const startDate = plus(AS_OF, -540)
    let leaseActive = true
    let readsAfterLoss = 0
    const sleeps: number[] = []
    const fencedDb = d1(db, {
      onQuery: ({ sql }) => {
        if (!leaseActive) readsAfterLoss += 1
        if (/FROM strategy_label_matrix_v4 m/.test(sql)) {
          leaseActive = false
          return { error: new Error('D1_ERROR: D1 DB is overloaded') }
        }
      },
    })
    await assert.rejects(
      () => loadStrategyMarginalEdgeSource(fencedDb, AS_OF, startDate, heads, {
        pagePauseMs: 0,
        assertLease: async () => {
          if (!leaseActive) throw new Error('strategy_learning_lease_lost:2026-12-22:run-1:owner-1')
        },
        pacing: {
          sleep: async (ms) => { sleeps.push(ms) },
          log: () => {},
        },
      }),
      (err: unknown) => isStrategyLearningLeaseLost(err),
    )
    assert.deepEqual(sleeps, [], 'must not sleep 12s when lease is already lost before retry')
    assert.equal(readsAfterLoss, 0, '0 reads after lease loss')
  } finally {
    db.close()
  }
})

test('lease lost after reading blocks DB writes in refreshStrategyMarginalEdgeV4 and refreshStrategyRewardLedger', async () => {
  const { db, heads } = seedLearningFixture(2, 5)
  try {
    for (const stage of ['marginal_edge', 'reward_ledger'] as const) {
      let leaseActive = true
      let writes = 0
      let matrixReads = 0
      const fencedDb = d1(db, {
        onQuery: ({ sql }) => {
          if (/FROM strategy_label_matrix_v4 m/.test(sql)) {
            matrixReads += 1
            if (matrixReads === 2) leaseActive = false
          }
        },
        onWrite: (sql) => {
          if (!/CREATE TABLE|CREATE INDEX/i.test(sql)) writes += 1
        },
      })
      const assertLease = async () => {
        if (!leaseActive) throw new Error('strategy_learning_lease_lost:2026-12-22:run-1:owner-1')
      }
      await assert.rejects(
        () => stage === 'marginal_edge'
          ? refreshStrategyMarginalEdgeV4(fencedDb, AS_OF, {
              canonicalRunIds: heads,
              pagePauseMs: 0,
              assertLease,
              pacing: { log: () => {} },
            })
          : refreshStrategyRewardLedger(fencedDb, {
              endDate: AS_OF,
              dryRun: false,
              canonicalRunIds: heads,
              limit: STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE,
              pagePauseMs: 0,
              assertLease,
              pacing: { log: () => {} },
            }),
        (err: unknown) => isStrategyLearningLeaseLost(err),
      )
      assert.equal(writes, 0, `${stage}: 0 data writes allowed once lease is lost before persistence`)
    }
  } finally {
    db.close()
  }
})
