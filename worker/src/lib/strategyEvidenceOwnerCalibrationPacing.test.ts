import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import type { Bindings } from '../types'
import {
  LEARNING_READ_OVERLOAD_MAX_RETRIES,
  LEARNING_READ_OVERLOAD_RETRY_DELAY_MS,
  computeLearningReadPauseMs,
} from './learningReadPacing'
import { isPipelineStageLeaseLost } from './pipelineStageLease'
import { SELECTION_REFERENCE_CONTRACT_VERSION } from './selectionReferenceEvidence'
import {
  loadDateReturns,
  refreshStrategyEvidenceOwnerCalibration,
  type StrategyEvidenceCalibrationProfile,
  type StrategyEvidenceDateReturn,
} from './strategyEvidenceOwnerCalibration'
import { listStrategyEvidenceProfiles } from './strategyEvidenceProfile'
import { listStrategySpecsForLearning, seedDefaultStrategySpecRegistry } from './strategyLearning'
import { STRATEGY_FORMAL_LABELER_VERSION } from './strategySpec'

const read = (path: string) => readFileSync(new URL(path, import.meta.url), 'utf8')
const REF = SELECTION_REFERENCE_CONTRACT_VERSION
const LAB = STRATEGY_FORMAL_LABELER_VERSION
const CUTOFF = '2026-12-22'
const day = (n: number) => new Date(Date.UTC(2026, 10, 1 + n)).toISOString().slice(0, 10)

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

function isMetricCteSql(sql: string): boolean {
  return /FROM metric_revisions/i.test(sql)
}

function isStrategyDateReturnSql(sql: string): boolean {
  return /FROM strategy_label_matrix_v4 m INDEXED BY idx_strategy_label_matrix_v4_profile_evidence/i.test(sql)
}

function metricValueFor(metricName: string, scoreBias: number, horizon: number): number {
  switch (metricName) {
    case 'false_breakout_rate': return 0.5 - scoreBias * 4
    case 'tail_loss_cvar95': return -0.10 + scoreBias * 2
    case 'max_drawdown':
    case 'maximum_adverse_excursion': return -0.04 + scoreBias
    case 'time_to_reversion': return Math.max(0.5, horizon * (0.5 - scoreBias * 5))
    case 'downside_capture': return 0.5 - scoreBias * 5
    default: return scoreBias
  }
}

async function seedFixture(): Promise<{
  learning: DatabaseSync
  ops: DatabaseSync
  heads: Record<string, string>
  profiles: StrategyEvidenceCalibrationProfile[]
  activeIds: string[]
}> {
  const learning = new DatabaseSync(':memory:')
  learning.exec(read('../../domain-schemas/learning.sql'))
  learning.exec("INSERT OR IGNORE INTO strategy_replacement_authority_v1 (singleton_id, owner, reason) VALUES (1, 'original_paired_daily_nav', 'paper_nav_governance_cutover')")

  const ops = new DatabaseSync(':memory:')
  ops.exec(read('../../domain-schemas/ops.sql'))

  const rawLearningD1 = d1(learning)
  await seedDefaultStrategySpecRegistry(rawLearningD1)
  const { specs } = await listStrategySpecsForLearning(rawLearningD1, { asOfDate: CUTOFF })
  const profiles: StrategyEvidenceCalibrationProfile[] = listStrategyEvidenceProfiles(
    specs.filter((spec) => spec.status !== 'retired'),
    { availableOutcomeHorizonDays: [3, 5, 10] },
  ).filter((profile) => profile.strategy_status === 'active' || profile.strategy_status === 'shadow')
  const activeProfiles = profiles.filter((p) => p.strategy_status === 'active')
  assert.ok(activeProfiles.length >= 4, 'default registry must have at least 4 active strategies')
  const activeIds = activeProfiles.map((p) => p.strategy_id)

  const insertRunHead = ops.prepare(`
    INSERT INTO canonical_run_heads (logical_run_key, run_id, promoted_at)
    VALUES (?, ?, ?)
  `)
  const insertRef = learning.prepare(`
    INSERT INTO selection_reference_snapshots_v1 (
      signal_date, symbol, producer_run_id, stock_id, market_segment, sector,
      hard_gate_passed, hard_gate_reason, feature_available, strategy_labeled,
      strategy_selected, selection_stage, strategy_matrix_status,
      strategy_registry_checksum, feature_contract_version, strategy_labeler_version
    ) VALUES (?, ?, ?, ?, 'TSE', 'tech', 1, 'ok', 1, 1, 0, 'scored', 'ready', 'chk', ?, ?)
  `)
  const insertMatrixRun = learning.prepare(`
    INSERT INTO strategy_label_matrix_runs_v4 (
      producer_run_id, signal_date, status, reference_candidate_count, strategy_count,
      expected_cell_count, persisted_cell_count, strategy_registry_checksum,
      labeler_version, reference_contract_version
    ) VALUES (?, ?, 'ready', ?, ?, ?, ?, 'chk', ?, ?)
  `)
  const insertCell = learning.prepare(`
    INSERT INTO strategy_label_matrix_v4 (
      signal_date, symbol, producer_run_id, strategy_id, strategy_version, strategy_status,
      alpha_bucket, family_id, production_owner, strategy_hit, weak_label, affinity,
      position_weight, overlap, labeler_version, strategy_registry_checksum,
      reference_contract_version, evaluable
    ) VALUES (?, ?, ?, ?, ?, ?, 'breakout_vol_expansion', 'VOLATILITY_CONTRACTION_BREAKOUT', 1, 1, 0.1, 0.2, 0.25, 0, ?, 'chk', ?, 1)
  `)
  const insertOutcome = learning.prepare(`
    INSERT INTO canonical_selection_outcomes_v1 (
      signal_date, symbol, producer_run_id, horizon_days, entry_date, exit_date,
      outcome_known_date, gross_return, transaction_cost_bps, absolute_return_net,
      benchmark_return_net, benchmark_scope, residual_return_net, cross_section_rank,
      adjustment_source, reference_contract_version
    ) VALUES (?, ?, ?, ?, ?, ?, ?, 0.05, 18, ?, 0.01, 'sector', ?, 0.5, 'adj', ?)
  `)
  const insertMetricRun = learning.prepare(`
    INSERT INTO strategy_evidence_metric_snapshot_runs_v2 (
      snapshot_run_id, outcome_as_of_date, definition_version, source_mode,
      publication_scope, materialization_source, status, profile_count,
      observation_count, metric_row_count, ready_row_count, payload_checksum, created_at
    ) VALUES (?, ?, 'strategy-evidence-metrics-v4', 'authority_bridge', ?, 'learning_target_join',
      'ready', ?, 100, ?, ?, ?, ?)
  `)
  const insertMetricRow = learning.prepare(`
    INSERT INTO strategy_evidence_metric_snapshot_rows_v2 (snapshot_run_id, row_index, row_json)
    VALUES (?, ?, ?)
  `)

  const heads: Record<string, string> = {}
  const totalDates = 10
  for (let d = 0; d < totalDates; d++) {
    const date = day(d)
    const runId = `run-${d}`
    heads[date] = runId
    insertRunHead.run(`screener:${date}:TW:production:market_screener`, runId, `${date} 10:00:00`)

    // Seed metric snapshot on date (created well before CUTOFF)
    const snapId = `snap-${date}`
    const metricRows = profiles.flatMap((profile, idx) => {
      const bias = 0.03 - (idx / Math.max(1, profiles.length - 1)) * 0.06
      return profile.required_metrics.map((metricName) => ({
        strategy_id: profile.strategy_id,
        strategy_version: profile.strategy_version,
        strategy_status: profile.strategy_status,
        alpha_bucket: 'breakout_vol_expansion',
        primary_horizon_days: profile.primary_horizon_days,
        metric_name: metricName,
        metric_value: metricValueFor(metricName, bias, profile.primary_horizon_days),
        metric_status: 'ready',
        sample_count: 50,
        mature_dates: 10,
        date_start: day(0),
        date_end: date,
        outcome_as_of_date: date,
        definition_version: 'strategy-evidence-metrics-v4',
        evidence_json: '{}',
      }))
    })
    insertMetricRun.run(
      snapId, date, `canonical:${runId}`, profiles.length,
      metricRows.length, metricRows.length, String(d).padStart(64, '0'), `${date} 06:00:00`,
    )
    metricRows.forEach((row, idx) => {
      insertMetricRow.run(snapId, idx, JSON.stringify(row))
    })

    // Seed one distinct symbol per active profile so each active strategy gets deterministic AVG(residual_return_net)
    insertMatrixRun.run(
      runId, date, activeProfiles.length, activeProfiles.length,
      activeProfiles.length, activeProfiles.length, LAB, REF,
    )
    activeProfiles.forEach((profile, idx) => {
      const symbol = String(2000 + idx)
      const knownDate = day(d + profile.primary_horizon_days)
      const resid = 0.04 - (idx / Math.max(1, activeProfiles.length - 1)) * 0.08 + (d % 3) * 0.001
      insertRef.run(date, symbol, runId, idx + 1, REF, LAB)
      insertOutcome.run(
        date, symbol, runId, profile.primary_horizon_days,
        day(d + 1), knownDate, knownDate, resid + 0.01, resid, REF,
      )
      insertCell.run(
        date, symbol, runId, profile.strategy_id, profile.strategy_version,
        profile.strategy_status, LAB, REF,
      )
    })
  }

  return { learning, ops, heads, profiles, activeIds }
}

function makeEnv(learning: D1Database, ops: D1Database): Bindings {
  return {
    DB: learning,
    LEARNING_DB: learning,
    OPS_DB: ops,
    MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
  } as unknown as Bindings
}

// ---------------------------------------------------------------- equivalence + cost-based pauses + leading metric CTE

test('owner_calibration: equivalence, leading metric CTE feeds pause before strategy #1, cost-based pauses, and summary log', async () => {
  const cleanFx = await seedFixture()
  const pacedFx = await seedFixture()
  try {
    const activeIds = cleanFx.activeIds

    // 1. Clean unpaced reference run (pagePauseMs: 0)
    const clean = await refreshStrategyEvidenceOwnerCalibration(
      makeEnv(d1(cleanFx.learning), d1(cleanFx.ops)),
      {
        knowledgeCutoffDate: CUTOFF,
        allowPromotion: true,
        pagePauseMs: 0,
        pacing: { log: () => {} },
      },
    )
    assert.equal(clean.result.status, 'promoted')
    assert.ok(clean.result.dateCount >= 8)
    assert.equal(clean.result.artifacts.length, cleanFx.profiles.length)

    const cleanDirectReturns = await loadDateReturns(
      d1(cleanFx.learning),
      cleanFx.profiles,
      CUTOFF,
      cleanFx.heads,
      { pagePauseMs: 0, pacing: { log: () => {} } },
    )
    assert.ok(cleanDirectReturns.length > 0)

    // 2. Paced run with varying D1 meta.duration on metric CTE and each active strategy
    const sampleCosts = [100, 1_265, 4_000, 300, 750, 2_500, 50]
    const durationByStrategy = new Map<string, number>(
      activeIds.map((sid, idx) => [sid, sampleCosts[idx % sampleCosts.length]]),
    )
    const queriedSteps: string[] = []
    let clock = 5_000
    const sleeps: number[] = []
    const observedPauses: Array<{ pauseMs: number; costMs: number }> = []
    const logs: string[] = []

    const paced = await refreshStrategyEvidenceOwnerCalibration(
      makeEnv(
        d1(pacedFx.learning, {
          onQuery: ({ sql, params }) => {
            if (isMetricCteSql(sql)) {
              queriedSteps.push('METRIC_CTE')
              return { durationMs: 1_100 } // 1100 * 2 = 2200 ms before strategy #1
            }
            if (isStrategyDateReturnSql(sql)) {
              const sid = String(params[0])
              queriedSteps.push(sid)
              return { durationMs: durationByStrategy.get(sid) ?? 100 }
            }
          },
        }),
        d1(pacedFx.ops),
      ),
      {
        knowledgeCutoffDate: CUTOFF,
        allowPromotion: true,
        pacing: {
          now: () => clock,
          sleep: async (ms) => {
            sleeps.push(ms)
            clock += ms
          },
          onPause: (pauseMs, costMs) => observedPauses.push({ pauseMs, costMs }),
          log: (line) => logs.push(line),
        },
      },
    )

    // Metric CTE runs first, then each active strategy once (no shadow/retired)
    assert.deepEqual(queriedSteps, ['METRIC_CTE', ...activeIds])

    // Leading metric CTE (1100 ms) feeds the first pause (2200 ms) before strategy #1,
    // then each strategy feeds the pause before the next strategy (none after the last)
    const expectedCosts = [1_100, ...activeIds.slice(0, -1).map((sid) => durationByStrategy.get(sid)!)]
    const expectedPauses = expectedCosts.map((costMs) => ({
      pauseMs: computeLearningReadPauseMs(costMs),
      costMs,
    }))
    const expectedTotalPauseMs = expectedPauses.reduce((sum, item) => sum + item.pauseMs, 0)
    assert.deepEqual(observedPauses, expectedPauses)
    assert.deepEqual(sleeps, expectedPauses.map((p) => p.pauseMs))
    // Explicitly verify SPEC checkpoints: 1100->2200, 100->200, 1265->2530, 4000->5000
    assert.equal(observedPauses[0].pauseMs, 2_200)
    assert.equal(observedPauses[1].pauseMs, 200)
    assert.equal(observedPauses[2].pauseMs, 2_530)
    assert.equal(observedPauses[3].pauseMs, 5_000)

    // Exact equivalence: runId, artifactChecksum, artifacts, and all result fields identical
    assert.equal(paced.runId, clean.runId)
    assert.equal(paced.result.artifactChecksum, clean.result.artifactChecksum)
    assert.deepEqual(paced.result, clean.result)

    // Direct loadDateReturns equivalence (row-by-row, column-by-column, order)
    const directPauses: number[] = []
    const pacedDirectReturns: StrategyEvidenceDateReturn[] = await loadDateReturns(
      d1(pacedFx.learning, {
        onQuery: ({ sql, params }) => {
          if (isStrategyDateReturnSql(sql)) return { durationMs: durationByStrategy.get(String(params[0])) ?? 100 }
        },
      }),
      pacedFx.profiles,
      CUTOFF,
      pacedFx.heads,
      {
        pacing: {
          now: () => clock,
          sleep: async (ms) => { clock += ms },
          onPause: (ms) => directPauses.push(ms),
          log: () => {},
        },
      },
    )
    assert.deepEqual(
      directPauses,
      activeIds.slice(0, -1).map((sid) => computeLearningReadPauseMs(durationByStrategy.get(sid)!)),
    )
    assert.deepEqual(pacedDirectReturns, cleanDirectReturns)

    // Exactly 1 summary log line in LearningReadPacing format
    assert.equal(logs.length, 1)
    assert.match(
      logs[0],
      new RegExp(
        `^\\[LearningReadPacing\\] stage=owner_calibration status=ok queries=${1 + activeIds.length} retries=0 total_pause_ms=${expectedTotalPauseMs} total_duration_ms=\\d+$`,
      ),
    )
  } finally {
    cleanFx.learning.close()
    cleanFx.ops.close()
    pacedFx.learning.close()
    pacedFx.ops.close()
  }
})

// ---------------------------------------------------------------- single-strategy overload retry (no restart from #1)

test('owner_calibration: strategy N overload retries ONLY strategy N after 12s (strategies 1..N-1 not re-read), output identical', async () => {
  const cleanFx = await seedFixture()
  const retryFx = await seedFixture()
  const cteRetryFx = await seedFixture()
  try {
    const activeIds = cleanFx.activeIds
    const targetIdx = 2 // Strategy #3
    const targetId = activeIds[targetIdx]

    const clean = await refreshStrategyEvidenceOwnerCalibration(
      makeEnv(d1(cleanFx.learning), d1(cleanFx.ops)),
      { knowledgeCutoffDate: CUTOFF, allowPromotion: true, pagePauseMs: 0, pacing: { log: () => {} } },
    )

    // Case A: Strategy N throws D1 overload once -> retries ONLY strategy N after 12s
    const queriedSteps: string[] = []
    let targetFails = 0
    let clock = 10_000
    const sleeps: number[] = []
    const observedPauses: number[] = []
    const logs: string[] = []

    const retried = await refreshStrategyEvidenceOwnerCalibration(
      makeEnv(
        d1(retryFx.learning, {
          onQuery: ({ sql, params }) => {
            if (isMetricCteSql(sql)) {
              queriedSteps.push('METRIC_CTE')
              return { durationMs: 500 }
            }
            if (isStrategyDateReturnSql(sql)) {
              const sid = String(params[0])
              queriedSteps.push(sid)
              if (sid === targetId && targetFails === 0) {
                targetFails += 1
                return { error: new Error('D1_ERROR: D1 DB is overloaded') }
              }
              return { durationMs: 400 }
            }
          },
        }),
        d1(retryFx.ops),
      ),
      {
        knowledgeCutoffDate: CUTOFF,
        allowPromotion: true,
        pacing: {
          now: () => clock,
          sleep: async (ms) => {
            sleeps.push(ms)
            clock += ms
          },
          onPause: (ms) => observedPauses.push(ms),
          log: (line) => logs.push(line),
        },
      },
    )

    // METRIC_CTE and strategies 0..targetIdx-1 are NOT re-read; ONLY strategy targetIdx is retried
    const expectedSteps = [
      'METRIC_CTE',
      ...activeIds.slice(0, targetIdx),
      targetId,
      targetId,
      ...activeIds.slice(targetIdx + 1),
    ]
    assert.deepEqual(queriedSteps, expectedSteps)
    // 12,000ms retry wait occurs between the two targetId attempts and does NOT inflate targetId's pause cost
    const expectedPauses = [1_000, ...Array(activeIds.length - 1).fill(800)]
    assert.deepEqual(observedPauses, expectedPauses)
    const expectedSleeps = [
      ...expectedPauses.slice(0, targetIdx + 1),
      LEARNING_READ_OVERLOAD_RETRY_DELAY_MS,
      ...expectedPauses.slice(targetIdx + 1),
    ]
    assert.deepEqual(sleeps, expectedSleeps)
    assert.equal(retried.runId, clean.runId)
    assert.equal(retried.result.artifactChecksum, clean.result.artifactChecksum)
    assert.deepEqual(retried.result, clean.result)
    assert.equal(logs.length, 1)
    assert.match(logs[0], new RegExp(`stage=owner_calibration status=ok queries=${1 + activeIds.length} retries=1`))

    // Case B: Leading METRIC_CTE throws D1 overload once -> retries ONLY METRIC_CTE after 12s, output identical
    const cteSteps: string[] = []
    let cteFails = 0
    const cteSleeps: number[] = []
    const cteRetried = await refreshStrategyEvidenceOwnerCalibration(
      makeEnv(
        d1(cteRetryFx.learning, {
          onQuery: ({ sql, params }) => {
            if (isMetricCteSql(sql)) {
              cteSteps.push('METRIC_CTE')
              if (cteFails === 0) {
                cteFails += 1
                return { error: new Error('D1_ERROR: D1 DB is overloaded') }
              }
              return { durationMs: 600 }
            }
            if (isStrategyDateReturnSql(sql)) {
              cteSteps.push(String(params[0]))
              return { durationMs: 250 }
            }
          },
        }),
        d1(cteRetryFx.ops),
      ),
      {
        knowledgeCutoffDate: CUTOFF,
        allowPromotion: true,
        pacing: {
          now: () => clock,
          sleep: async (ms) => {
            cteSleeps.push(ms)
            clock += ms
          },
          log: () => {},
        },
      },
    )
    assert.deepEqual(cteSteps, ['METRIC_CTE', 'METRIC_CTE', ...activeIds])
    assert.deepEqual(cteSleeps, [
      LEARNING_READ_OVERLOAD_RETRY_DELAY_MS,
      1_200,
      ...Array(activeIds.length - 1).fill(500),
    ])
    assert.equal(cteRetried.runId, clean.runId)
    assert.equal(cteRetried.result.artifactChecksum, clean.result.artifactChecksum)
  } finally {
    cleanFx.learning.close()
    cleanFx.ops.close()
    retryFx.learning.close()
    retryFx.ops.close()
    cteRetryFx.learning.close()
    cteRetryFx.ops.close()
  }
})

// ---------------------------------------------------------------- exhausted overload retries throw original error

test('owner_calibration: consecutive overloads exceeding max retries rethrow original error preserving D1 DB is overloaded', async () => {
  const fx = await seedFixture()
  try {
    const targetId = fx.activeIds[1]
    const original = new Error('D1_ERROR: D1 DB is overloaded: test-exhausted')
    const queriedSteps: string[] = []
    const retrySleeps: number[] = []
    const logs: string[] = []

    let caught: unknown
    try {
      await refreshStrategyEvidenceOwnerCalibration(
        makeEnv(
          d1(fx.learning, {
            onQuery: ({ sql, params }) => {
              if (isMetricCteSql(sql)) {
                queriedSteps.push('METRIC_CTE')
                return { durationMs: 200 }
              }
              if (isStrategyDateReturnSql(sql)) {
                const sid = String(params[0])
                queriedSteps.push(sid)
                if (sid === targetId) return { error: original }
                return { durationMs: 200 }
              }
            },
          }),
          d1(fx.ops),
        ),
        {
          knowledgeCutoffDate: CUTOFF,
          allowPromotion: true,
          pagePauseMs: 0,
          pacing: {
            sleep: async (ms) => { retrySleeps.push(ms) },
            log: (line) => logs.push(line),
          },
        },
      )
    } catch (error) {
      caught = error
    }

    assert.strictEqual(caught, original, 'must rethrow exact original error object')
    assert.match((caught as Error).message, /D1 DB is overloaded/)
    // Simulated pipeline_stage_runs.last_error format from postMarketChain.ts:1014
    const chainError = `post_verify_chain_failed:strategy-evidence-current:${(caught as Error).message}`
    assert.match(chainError, /D1 DB is overloaded/)

    assert.deepEqual(queriedSteps, [
      'METRIC_CTE',
      fx.activeIds[0],
      targetId,
      targetId,
      targetId,
      targetId,
    ])
    assert.equal(retrySleeps.length, LEARNING_READ_OVERLOAD_MAX_RETRIES)
    assert.deepEqual(retrySleeps, [12_000, 12_000, 12_000])
    assert.equal(logs.length, 1)
    assert.match(logs[0], /stage=owner_calibration status=error queries=3 retries=3/)

    // Zero calibration rows written
    const runs = Number((fx.learning.prepare('SELECT COUNT(*) n FROM strategy_evidence_owner_calibration_runs_v1').get() as { n: number }).n)
    const artifacts = Number((fx.learning.prepare('SELECT COUNT(*) n FROM strategy_evidence_owner_calibration_artifacts_v1').get() as { n: number }).n)
    assert.equal(runs, 0)
    assert.equal(artifacts, 0)
  } finally {
    fx.learning.close()
    fx.ops.close()
  }
})

// ---------------------------------------------------------------- non-overload errors do not retry

test('owner_calibration: non-overload errors fail immediately with 0 retries and 0 sleeps', async () => {
  for (const message of ['D1_ERROR: UNIQUE constraint failed: x.id', 'D1_ERROR: no such column: broken']) {
    const fx = await seedFixture()
    try {
      const targetId = fx.activeIds[1]
      const sqlError = new Error(message)
      let targetAttempts = 0
      const sleeps: number[] = []
      await assert.rejects(
        () => refreshStrategyEvidenceOwnerCalibration(
          makeEnv(
            d1(fx.learning, {
              onQuery: ({ sql, params }) => {
                if (isStrategyDateReturnSql(sql) && String(params[0]) === targetId) {
                  targetAttempts += 1
                  return { error: sqlError }
                }
              },
            }),
            d1(fx.ops),
          ),
          {
            knowledgeCutoffDate: CUTOFF,
            allowPromotion: true,
            pagePauseMs: 0,
            pacing: {
              sleep: async (ms) => { sleeps.push(ms) },
              log: () => {},
            },
          },
        ),
        (err: unknown) => err === sqlError,
      )
      assert.equal(targetAttempts, 1, `${message}: must not retry`)
      assert.deepEqual(sleeps, [], `${message}: must not sleep`)
    } finally {
      fx.learning.close()
      fx.ops.close()
    }
  }
})

// ---------------------------------------------------------------- lease loss stops immediately with 0 subsequent reads/writes

test('owner_calibration: lease lost during retry wait stops immediately with 0 reads and 0 writes after loss', async () => {
  const fx = await seedFixture()
  try {
    const targetId = fx.activeIds[1]
    let leaseActive = true
    let readsAfterLoss = 0
    let writesAfterLoss = 0
    let retrySleeps = 0
    const queriedStrategies: string[] = []
    const logs: string[] = []
    const leaseError = new Error('pipeline_stage_lease_lost:2026-12-22:post_verify_chain:run-1:owner-1')

    const onQuery = ({ sql, params }: QueryHookContext) => {
      if (!leaseActive) readsAfterLoss += 1
      if (isStrategyDateReturnSql(sql)) {
        const sid = String(params[0])
        queriedStrategies.push(sid)
        if (sid === targetId) {
          return { error: new Error('D1_ERROR: D1 DB is overloaded') }
        }
      }
    }
    const onWrite = () => {
      if (!leaseActive) writesAfterLoss += 1
    }

    await assert.rejects(
      () => refreshStrategyEvidenceOwnerCalibration(
        makeEnv(
          d1(fx.learning, { onQuery, onWrite }),
          d1(fx.ops, { onQuery, onWrite }),
        ),
        {
          knowledgeCutoffDate: CUTOFF,
          allowPromotion: true,
          pagePauseMs: 0,
          assertLease: async () => {
            if (!leaseActive) throw leaseError
          },
          pacing: {
            sleep: async (ms) => {
              if (ms === LEARNING_READ_OVERLOAD_RETRY_DELAY_MS) {
                retrySleeps += 1
                // Lease expires while waiting out the 12s D1 overload window
                leaseActive = false
              }
            },
            log: (line) => logs.push(line),
          },
        },
      ),
      (err: unknown) => err === leaseError && isPipelineStageLeaseLost(err),
    )

    assert.equal(retrySleeps, 1, 'waited once before noticing lease loss')
    assert.deepEqual(
      queriedStrategies,
      [fx.activeIds[0], targetId],
      'must not retry targetId or read subsequent strategies after lease loss',
    )
    assert.equal(readsAfterLoss, 0, '0 reads allowed after lease loss')
    assert.equal(writesAfterLoss, 0, '0 writes allowed after lease loss')
    assert.equal(logs.length, 1)
    assert.match(logs[0], /stage=owner_calibration status=error/)
  } finally {
    fx.learning.close()
    fx.ops.close()
  }
})

test('owner_calibration: lease lost before retry wait skips 12s sleep and performs 0 reads/writes after', async () => {
  const fx = await seedFixture()
  try {
    const targetId = fx.activeIds[1]
    let leaseActive = true
    let readsAfterLoss = 0
    let writesAfterLoss = 0
    const sleeps: number[] = []
    const leaseError = new Error('pipeline_stage_lease_lost:2026-12-22:post_verify_chain:run-1:owner-1')

    await assert.rejects(
      () => refreshStrategyEvidenceOwnerCalibration(
        makeEnv(
          d1(fx.learning, {
            onQuery: ({ sql, params }) => {
              if (!leaseActive) readsAfterLoss += 1
              if (isStrategyDateReturnSql(sql) && String(params[0]) === targetId) {
                leaseActive = false
                return { error: new Error('D1_ERROR: D1 DB is overloaded') }
              }
            },
            onWrite: () => { if (!leaseActive) writesAfterLoss += 1 },
          }),
          d1(fx.ops, {
            onQuery: () => { if (!leaseActive) readsAfterLoss += 1 },
            onWrite: () => { if (!leaseActive) writesAfterLoss += 1 },
          }),
        ),
        {
          knowledgeCutoffDate: CUTOFF,
          allowPromotion: true,
          pagePauseMs: 0,
          assertLease: async () => {
            if (!leaseActive) throw leaseError
          },
          pacing: {
            sleep: async (ms) => { sleeps.push(ms) },
            log: () => {},
          },
        },
      ),
      (err: unknown) => err === leaseError,
    )

    assert.deepEqual(sleeps, [], 'must not sleep 12s when lease is already lost before retry')
    assert.equal(readsAfterLoss, 0)
    assert.equal(writesAfterLoss, 0)
  } finally {
    fx.learning.close()
    fx.ops.close()
  }
})

test('owner_calibration: lease lost after reading blocks DB writes in refreshStrategyEvidenceOwnerCalibration', async () => {
  const fx = await seedFixture()
  try {
    const lastActiveId = fx.activeIds.at(-1)!
    let leaseActive = true
    let writesAfterLoss = 0
    const leaseError = new Error('pipeline_stage_lease_lost:2026-12-22:post_verify_chain:run-1:owner-1')

    await assert.rejects(
      () => refreshStrategyEvidenceOwnerCalibration(
        makeEnv(
          d1(fx.learning, {
            onQuery: ({ sql, params }) => {
              if (isStrategyDateReturnSql(sql) && String(params[0]) === lastActiveId) {
                leaseActive = false
              }
            },
            onWrite: (sql) => {
              if (!leaseActive && !/CREATE TABLE|CREATE INDEX/i.test(sql)) writesAfterLoss += 1
            },
          }),
          d1(fx.ops),
        ),
        {
          knowledgeCutoffDate: CUTOFF,
          allowPromotion: true,
          pagePauseMs: 0,
          assertLease: async () => {
            if (!leaseActive) throw leaseError
          },
          pacing: { log: () => {} },
        },
      ),
      (err: unknown) => err === leaseError,
    )

    assert.equal(writesAfterLoss, 0, '0 writes allowed once lease is lost before persistence')
    const runs = Number((fx.learning.prepare('SELECT COUNT(*) n FROM strategy_evidence_owner_calibration_runs_v1').get() as { n: number }).n)
    assert.equal(runs, 0)
  } finally {
    fx.learning.close()
    fx.ops.close()
  }
})

// ---------------------------------------------------------------- caller wiring contract

test('postMarketChain passes post-verify assertLease while adminTriggerWorkerDomainTasks omits it', () => {
  const postMarketChain = read('./postMarketChain.ts')
  const postMatch = postMarketChain.match(
    /refreshStrategyEvidenceOwnerCalibration\s*\(\s*env\s*,\s*\{[\s\S]*?\}\s*\)/,
  )
  assert.ok(postMatch, 'postMarketChain.ts must call refreshStrategyEvidenceOwnerCalibration')
  assert.match(
    postMatch[0],
    /assertLease:\s*\(\)\s*=>\s*assertChainStageAuthority\(\s*ctx\s*,/,
    'postMarketChain.ts must forward post-verify stage lease assertion as assertLease',
  )

  const adminTasks = read('./adminTriggerWorkerDomainTasks.ts')
  const adminMatch = adminTasks.match(
    /refreshStrategyEvidenceOwnerCalibration\s*\(\s*c\.env\s*,\s*\{[\s\S]*?\}\s*\)/,
  )
  assert.ok(adminMatch, 'adminTriggerWorkerDomainTasks.ts must call refreshStrategyEvidenceOwnerCalibration')
  assert.doesNotMatch(
    adminMatch[0],
    /assertLease/,
    'adminTriggerWorkerDomainTasks.ts must not pass assertLease when there is no post-verify lease',
  )
})
