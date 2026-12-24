// board#580 Parts A–C: P7 evening precompute + today-free KV cache + transient retry (2/5/10s) + fail-closed.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import {
  checkP7Streak,
  isP7TransientError,
  p7CacheKey,
  precomputeP7Cache,
  P7_CACHE_KEY,
  P7_POOL_COVERAGE_SQL,
  P7_R33_COHORT_SQL,
  P7_TRANSIENT_BACKOFF_MS,
  P7_VERIFIED_PROBE_SQL,
} from './riskChecks/p7Streak'
import { DEFAULT_TRADING_CONFIG, P7_COHORT_POLICY_DEFAULTS } from './tradingConfig'
import { P7_ARTIFACT_A, P7_WEEKS, seedP7Cohort } from './p7R33Fixture.testSupport'

const deps = {
  defaults: { halt: false, maxPositionPct: 0.08, buyConfThreshold: 0.6, sellConfThreshold: 0.65 },
  effectiveBuy: 0.6,
  effectiveSell: 0.65,
}

type Fixture = ReturnType<typeof l4NativeFixture>

function fixture(artifact: string | null = P7_ARTIFACT_A) {
  const f = l4NativeFixture()
  f.sqls.learning.exec(
    'CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)',
  )
  if (artifact) {
    f.sqls.learning
      .prepare("INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,'cohort','checksum','base')")
      .run(artifact)
  }
  return f
}

function seedWeeks(f: Fixture, excesses: number[], verifiedAt = '2026-09-11 06:21:00') {
  P7_WEEKS.slice(P7_WEEKS.length - excesses.length).forEach(([date, end], i) =>
    seedP7Cohort(f.sqls.learning, { date, end, excess: excesses[i], verifiedAt }),
  )
}

function countedDb(f: Fixture) {
  const db = f.env.LEARNING_DB
  const counts = { pointer: 0, probe: 0, cohorts: 0, coverage: 0 }
  const wrapped = {
    ...db,
    prepare(sql: string) {
      if (sql.includes('active8_ensemble_pointer_v1')) counts.pointer += 1
      if (sql === P7_VERIFIED_PROBE_SQL) counts.probe += 1
      if (sql === P7_R33_COHORT_SQL) counts.cohorts += 1
      if (sql === P7_POOL_COVERAGE_SQL) counts.coverage += 1
      return db.prepare(sql)
    },
  } as unknown as D1Database
  return { db: wrapped, counts }
}

test('(a) evening precompute writes today-free KV; next-morning premarket hits KV with 0 cohort SQL and recomputes staleness in memory', async () => {
  const f = fixture()
  try {
    // Evening verification completes at 2026-09-11 14:21 TW (= 06:21 UTC)
    seedWeeks(f, [-0.01, -0.01, -0.01, -0.01, 0.02], '2026-09-11 06:21:00')
    const { db, counts } = countedDb(f)

    // Evening post-verify precomputation runs right after verify completes (even within settle window)
    f.ports.nowMs = Date.parse('2026-09-11T14:25:00+08:00')
    const pre = await withPaperExecutionScope(f.ports, () =>
      precomputeP7Cache(db, DEFAULT_TRADING_CONFIG, f.env.KV),
    )
    assert.equal(pre.result?.status, 'cached')
    assert.equal(pre.result?.fired, true)
    assert.equal(counts.cohorts, 1)
    assert.ok(counts.coverage >= 5)

    // Verify KV key has NO today date prefix
    const stored = JSON.parse(f.kvs.get(P7_CACHE_KEY)!)
    const expectedKey = p7CacheKey('2026-09-11 06:21:00', P7_ARTIFACT_A, P7_COHORT_POLICY_DEFAULTS)
    assert.equal(stored.key, expectedKey)
    assert.ok(!stored.key.startsWith('2026-09-11|') && !stored.key.startsWith('2026-09-14|'))

    // Idempotent second evening precompute hits KV with 0 cohort queries
    const preAgain = await withPaperExecutionScope(f.ports, () =>
      precomputeP7Cache(db, DEFAULT_TRADING_CONFIG, f.env.KV),
    )
    assert.equal(preAgain.result?.status, 'already_cached')
    assert.equal(counts.cohorts, 1)

    // Next trading morning (2026-09-14 07:33 TW): premarket ONLY runs pointer + probe + KV read + in-memory staleness
    counts.pointer = 0
    counts.probe = 0
    counts.cohorts = 0
    counts.coverage = 0
    f.ports.nowMs = Date.parse('2026-09-14T07:33:00+08:00')
    const morning = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(db, DEFAULT_TRADING_CONFIG, deps, f.env.KV),
      )
    ).result!
    assert.equal(morning.halt, false)
    assert.ok(Math.abs(morning.maxPositionPct - 0.08 * DEFAULT_TRADING_CONFIG.circuit.layer7ScaleRatio) < 1e-12)
    assert.equal(counts.pointer, 1)
    assert.equal(counts.probe, 1)
    assert.equal(counts.cohorts, 0, 'premarket KV hit must NOT execute P7_R33_COHORT_SQL')
    assert.equal(counts.coverage, 0, 'premarket KV hit must NOT execute P7_POOL_COVERAGE_SQL')

    // Advance 11 trading sessions after 2026-09-11 (-> 2026-09-28): in-memory staleness overrides cached fired result with 0 cohort SQL
    f.ports.nowMs = Date.parse('2026-09-28T07:33:00+08:00')
    const stale = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(db, DEFAULT_TRADING_CONFIG, deps, f.env.KV),
      )
    ).result!
    assert.equal(stale.halt, false)
    assert.equal(stale.maxPositionPct, deps.defaults.maxPositionPct)
    assert.deepEqual(stale.evidenceNotes, ['p7_evidence_stale last_verified=2026-09-11 06:21:00 sessions>10'])
    assert.equal(counts.cohorts, 0)

    // Add 1 holiday inside window -> age becomes 10 sessions -> fresh again -> still KV hit, 0 cohort SQL!
    f.kvs.set('holiday:2026-09-21', '1')
    const freshWithHoliday = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(db, DEFAULT_TRADING_CONFIG, deps, f.env.KV),
      )
    ).result!
    assert.equal(freshWithHoliday.halt, false)
    assert.ok(Math.abs(freshWithHoliday.maxPositionPct - 0.024) < 1e-12)
    assert.equal(counts.cohorts, 0)

    // KV miss fallback (Task 1.3): deleting KV falls back to live cohort compute cleanly
    f.kvs.delete(P7_CACHE_KEY)
    f.ports.nowMs = Date.parse('2026-09-14T07:33:00+08:00')
    const fallback = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(db, DEFAULT_TRADING_CONFIG, deps, f.env.KV),
      )
    ).result!
    assert.equal(fallback.halt, false)
    assert.ok(Math.abs(fallback.maxPositionPct - 0.024) < 1e-12)
    assert.equal(counts.cohorts, 1, 'KV miss must fall back to live cohort compute')
    assert.ok(f.kvs.has(P7_CACHE_KEY), 'live compute after settle window repopulates KV')
  } finally {
    f.close()
  }
})

test('(b) transient D1 overloaded fails twice then succeeds on 3rd attempt without halting', async () => {
  const f = fixture()
  try {
    seedWeeks(f, [0.02, 0.02, 0.02, 0.02, 0.02], '2026-09-11 06:21:00')
    f.ports.nowMs = Date.parse('2026-09-14T07:33:00+08:00')

    const realDb = f.env.LEARNING_DB
    let cohortAttempts = 0
    const flakyDb = {
      ...realDb,
      prepare(sql: string) {
        const stmt = realDb.prepare(sql)
        if (sql !== P7_R33_COHORT_SQL) return stmt
        return {
          bind(...args: unknown[]) {
            const bound = stmt.bind(...args)
            return {
              ...bound,
              async all() {
                cohortAttempts += 1
                if (cohortAttempts === 1) {
                  throw new Error('D1_ERROR: D1 DB is overloaded. Too many resources consumed within a 10 second window.')
                }
                if (cohortAttempts === 2) {
                  throw new Error('Too many resources consumed within a 10 second window.')
                }
                return bound.all()
              },
            }
          },
        }
      },
    } as unknown as D1Database

    const delays: number[] = []
    const res = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(flakyDb, DEFAULT_TRADING_CONFIG, deps, f.env.KV, {
          sleep: async (ms) => {
            delays.push(ms)
          },
        }),
      )
    ).result!

    assert.equal(res.halt, false)
    assert.equal(res.maxPositionPct, deps.defaults.maxPositionPct)
    assert.equal(cohortAttempts, 3)
    assert.deepEqual(delays, [2_000, 5_000])
    assert.ok(res.evidenceNotes?.some((n) => /^p7_retry n=1 reason=D1_ERROR: D1 DB is overloaded/.test(n)), String(res.evidenceNotes))
    assert.ok(res.evidenceNotes?.some((n) => /^p7_retry n=2 reason=Too many resources/.test(n)), String(res.evidenceNotes))
  } finally {
    f.close()
  }
})

test('(c) transient D1 overloaded exhausting all 3 retries (2/5/10s) maintains fail-closed halt', async () => {
  const f = fixture()
  try {
    f.ports.nowMs = Date.parse('2026-09-14T07:33:00+08:00')
    let calls = 0
    const overloadedDb = {
      prepare() {
        return {
          bind() {
            return this
          },
          async first() {
            calls += 1
            throw new Error('D1_ERROR: D1 DB is overloaded. Too many resources consumed within a 10 second window.')
          },
          async all() {
            calls += 1
            throw new Error('D1_ERROR: D1 DB is overloaded. Too many resources consumed within a 10 second window.')
          },
        }
      },
    } as unknown as D1Database

    const delays: number[] = []
    const res = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(overloadedDb, DEFAULT_TRADING_CONFIG, deps, f.env.KV, {
          sleep: async (ms) => {
            delays.push(ms)
          },
        }),
      )
    ).result!

    assert.equal(res.halt, true)
    assert.equal(res.maxPositionPct, 0)
    assert.equal(res.buyConfThreshold, 1)
    assert.equal(res.sellConfThreshold, 1)
    assert.match(res.reason ?? '', /P7 risk check unavailable:.*D1 DB is overloaded/)
    assert.equal(calls, 4, '1 initial attempt + 3 retries')
    assert.deepEqual(delays, [...P7_TRANSIENT_BACKOFF_MS])
    assert.deepEqual(delays, [2_000, 5_000, 10_000])
    assert.equal(res.evidenceNotes?.filter((n) => n.startsWith('p7_retry ')).length, 3)

    // Premarket deadline bound: at 08:44:55 (5s before 08:45 cutoff), only the 2s retry fits; 5s retry is skipped.
    calls = 0
    const nearDeadlineDelays: number[] = []
    f.ports.nowMs = Date.parse('2026-09-14T08:44:55+08:00')
    const bounded = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(overloadedDb, DEFAULT_TRADING_CONFIG, deps, f.env.KV, {
          sleep: async (ms) => {
            nearDeadlineDelays.push(ms)
          },
        }),
      )
    ).result!
    assert.equal(bounded.halt, true)
    assert.deepEqual(nearDeadlineDelays, [2_000], 'must stop retrying before crossing 08:45 premarket cutoff')
    assert.equal(calls, 2)
  } finally {
    f.close()
  }
})

test('(d) non-transient errors do not retry and immediately fail closed', async () => {
  const f = fixture()
  try {
    f.ports.nowMs = Date.parse('2026-09-14T07:33:00+08:00')
    for (const errMsg of [
      'SQLITE_ERROR: no such table: predictions',
      'no such index: idx_pred_model_verified_date',
      'd1 down',
    ]) {
      let calls = 0
      const delays: number[] = []
      const brokenDb = {
        prepare() {
          return {
            bind() {
              return this
            },
            async first() {
              calls += 1
              throw new Error(errMsg)
            },
            async all() {
              calls += 1
              throw new Error(errMsg)
            },
          }
        },
      } as unknown as D1Database

      const res = (
        await withPaperExecutionScope(f.ports, () =>
          checkP7Streak(brokenDb, DEFAULT_TRADING_CONFIG, deps, f.env.KV, {
            sleep: async (ms) => {
              delays.push(ms)
            },
          }),
        )
      ).result!

      assert.equal(res.halt, true, errMsg)
      assert.equal(calls, 1, `must not retry non-transient error: ${errMsg}`)
      assert.deepEqual(delays, [], `must not sleep on non-transient error: ${errMsg}`)
      assert.equal(res.evidenceNotes, undefined)
    }

    // Classifier unit coverage
    assert.equal(isP7TransientError(new Error('D1_ERROR: D1 DB is overloaded')), true)
    assert.equal(isP7TransientError(new Error('Too many resources consumed within a 10 second window')), true)
    assert.equal(isP7TransientError(new Error('Network connection lost.')), true)
    assert.equal(isP7TransientError(new DOMException('aborted', 'TimeoutError')), true)
    assert.equal(isP7TransientError(new Error('request timed out')), true)
    assert.equal(isP7TransientError(new Error('SQLITE_ERROR: no such table: predictions')), false)
    assert.equal(isP7TransientError(new Error('p7_policy_invalid:circuit.layer7.cohorts')), false)
  } finally {
    f.close()
  }
})

test('(e) EXPLAIN QUERY PLAN for probe, cohort, and coverage SQL never scans physical predictions table', () => {
  const f = fixture()
  try {
    const explain = (sql: string, binds: string[] = []) =>
      (f.sqls.learning.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...binds) as Array<{ detail: string }>).map((r) => r.detail)

    const probePlan = explain(P7_VERIFIED_PROBE_SQL)
    assert.ok(
      probePlan.some((d) => /SEARCH predictions USING COVERING INDEX idx_pred_model_verified_date/.test(d)),
      probePlan.join('\n'),
    )
    assert.ok(!probePlan.some((d) => /\bSCAN predictions\b/.test(d)), probePlan.join('\n'))

    const cohortPlan = explain(P7_R33_COHORT_SQL, [
      '2026-07-01',
      '2026-09-11T06:21:00Z',
      '2026-09-11T06:21:00Z',
      '2026-09-11',
      '2026-09-11',
    ])
    assert.ok(
      cohortPlan.some((d) => /SEARCH predictions USING INDEX idx_pred_model_verified_date/.test(d)),
      cohortPlan.join('\n'),
    )
    assert.ok(!cohortPlan.some((d) => /\bSCAN predictions\b/.test(d)), cohortPlan.join('\n'))

    const coveragePlan = explain(P7_POOL_COVERAGE_SQL, ['2026-08-31', '2026-09-11T06:21:00Z'])
    assert.ok(
      coveragePlan.some((d) => /SEARCH predictions USING INDEX idx_pred_date_model_stock/.test(d)),
      coveragePlan.join('\n'),
    )
    assert.ok(!coveragePlan.some((d) => /\bSCAN predictions\b/.test(d)), coveragePlan.join('\n'))
  } finally {
    f.close()
  }
})

test('(f) post-verify evening chain wires paced P7 precompute best-effort before strategy-learning without adding a scheduler job', () => {
  const src = readFileSync(new URL('./postMarketChain.ts', import.meta.url), 'utf8')
  const pacingSrc = readFileSync(new URL('./p7PrecomputePacing.ts', import.meta.url), 'utf8')
  assert.match(pacingSrc, /import \{\s*precomputeP7Cache,[\s\S]*?\} from '\.\/riskChecks\/p7Streak'/)
  assert.match(src, /runPacedP7CachePrecompute\(databaseForDataDomain\(env, 'learning'\), cfg, env\.KV,/)
  const p7Idx = src.indexOf('runPacedP7CachePrecompute(')
  const slIdx = src.indexOf("'strategy-learning', env => enqueueStrategyLearningClosureTask")
  assert.ok(p7Idx > 0 && slIdx > 0 && p7Idx < slIdx, 'P7 precompute must run before strategy-learning enqueue')
})
