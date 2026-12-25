// board#596: P7 falls back to the last KV cache on exhausted transient D1 errors;
// fail-closed only when cache is missing/unreadable/malformed or on non-transient errors.
import assert from 'node:assert/strict'
import test from 'node:test'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { withPaperExecutionScope } from './paperExecutionScope'
import { P7_ARTIFACT_A, P7_WEEKS, seedP7Cohort } from './p7R33Fixture.testSupport'
import { writeAuditEntry } from './riskAudit'
import { runPortfolioChecks } from './riskChain'
import { withR33LossGuard } from './r33LossGuard.testSupport'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'
import {
  checkP7Streak,
  p7CacheKey,
  p7PolicySegment,
  precomputeP7Cache,
  P7_CACHE_KEY,
  P7_TRANSIENT_BACKOFF_MS,
} from './riskChecks/p7Streak'
import { DEFAULT_TRADING_CONFIG, resolveP7CohortPolicy, type TradingConfig } from './tradingConfig'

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

function failingDb(makeError: () => unknown) {
  let calls = 0
  const db = {
    prepare() {
      return {
        bind() {
          return this
        },
        async first() {
          calls += 1
          throw makeError()
        },
        async all() {
          calls += 1
          throw makeError()
        },
      }
    },
  } as unknown as D1Database
  return { db, getCalls: () => calls }
}

async function seedPrecomputedCache(f: Fixture, excesses: number[]) {
  seedWeeks(f, excesses, '2026-09-11 06:21:00')
  f.ports.nowMs = Date.parse('2026-09-11T14:25:00+08:00')
  const pre = (
    await withPaperExecutionScope(f.ports, () =>
      precomputeP7Cache(f.env.LEARNING_DB, DEFAULT_TRADING_CONFIG, f.env.KV),
    )
  ).result!
  assert.equal(pre.status, 'cached')
  const stored = JSON.parse(f.kvs.get(P7_CACHE_KEY)!) as { key: string; evaluation: { fired: boolean; notes: string[] } }
  return stored
}

test('2.1 transient error + cached fired=false does not halt, keeps default maxPositionPct, and records p7_fallback_cache + warn', async () => {
  const f = fixture()
  try {
    const stored = await seedPrecomputedCache(f, [0.02, 0.02, 0.02, 0.02, 0.02])
    assert.equal(stored.evaluation.fired, false)

    f.ports.nowMs = Date.parse('2026-09-14T07:33:00+08:00')
    const overloadedMsg = 'D1_ERROR: D1 DB is overloaded. Too many resources consumed within a 10 second window.'
    const { db, getCalls } = failingDb(() => new Error(overloadedMsg))
    const delays: number[] = []
    const warns: string[] = []
    const origWarn = console.warn
    console.warn = (...args: unknown[]) => {
      warns.push(args.map(String).join(' '))
    }
    let res
    try {
      res = (
        await withPaperExecutionScope(f.ports, () =>
          checkP7Streak(db, DEFAULT_TRADING_CONFIG, deps, f.env.KV, {
            sleep: async (ms) => {
              delays.push(ms)
            },
          }),
        )
      ).result!
    } finally {
      console.warn = origWarn
    }

    assert.equal(getCalls(), 4, 'must exhaust initial + 3 retries before falling back')
    assert.deepEqual(delays, [...P7_TRANSIENT_BACKOFF_MS])
    assert.equal(res.halt, false)
    assert.equal(res.maxPositionPct, deps.defaults.maxPositionPct)
    assert.equal(res.buyConfThreshold, deps.defaults.buyConfThreshold)
    assert.equal(res.sellConfThreshold, deps.defaults.sellConfThreshold)
    assert.equal(res.reason, undefined)
    assert.ok(
      res.evidenceNotes?.includes(`p7_fallback_cache key=${stored.key} error=${overloadedMsg}`),
      JSON.stringify(res.evidenceNotes),
    )
    assert.equal(res.evidenceNotes?.filter((n) => n.startsWith('p7_retry ')).length, 3)
    assert.ok(
      warns.some((w) => w.includes(`using fallback cache key=${stored.key} error=${overloadedMsg}`)),
      JSON.stringify(warns),
    )

    // Also covers TimeoutError DOMException and premarket deadline-bounded skip (08:44:55 -> only 2s retry runs).
    const timeoutDb = failingDb(() => new DOMException('aborted', 'TimeoutError'))
    const boundedDelays: number[] = []
    f.ports.nowMs = Date.parse('2026-09-14T08:44:55+08:00')
    const timeoutRes = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(timeoutDb.db, DEFAULT_TRADING_CONFIG, deps, f.env.KV, {
          sleep: async (ms) => {
            boundedDelays.push(ms)
          },
        }),
      )
    ).result!
    assert.equal(timeoutRes.halt, false)
    assert.equal(timeoutRes.maxPositionPct, deps.defaults.maxPositionPct)
    assert.deepEqual(boundedDelays, [2_000])
    assert.ok(
      timeoutRes.evidenceNotes?.includes(`p7_fallback_cache key=${stored.key} error=TimeoutError: aborted`),
      JSON.stringify(timeoutRes.evidenceNotes),
    )
  } finally {
    f.close()
  }
})

test('2.2 transient error + cached fired=true scales new-buy cap without halting and records p7_fallback_cache', async () => {
  const f = fixture()
  try {
    const stored = await seedPrecomputedCache(f, [-0.01, -0.01, -0.01, -0.01, 0.02])
    assert.equal(stored.evaluation.fired, true)

    f.ports.nowMs = Date.parse('2026-09-14T07:33:00+08:00')
    const { db, getCalls } = failingDb(() => new Error('Network connection lost.'))
    const delays: number[] = []
    const res = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(db, DEFAULT_TRADING_CONFIG, deps, f.env.KV, {
          sleep: async (ms) => {
            delays.push(ms)
          },
        }),
      )
    ).result!

    assert.equal(getCalls(), 4)
    assert.deepEqual(delays, [...P7_TRANSIENT_BACKOFF_MS])
    assert.equal(res.halt, false)
    assert.ok(
      Math.abs(res.maxPositionPct - deps.defaults.maxPositionPct * DEFAULT_TRADING_CONFIG.circuit.layer7ScaleRatio) < 1e-12,
      `expected scaled maxPositionPct, got ${res.maxPositionPct}`,
    )
    assert.match(res.reason ?? '', /R33 5 個不重疊批次中 4 批/)
    assert.ok(
      res.evidenceNotes?.includes(`p7_fallback_cache key=${stored.key} error=Network connection lost.`),
      JSON.stringify(res.evidenceNotes),
    )
  } finally {
    f.close()
  }
})

test('2.3 transient error + missing/unreadable/corrupt/malformed cache stays fail-closed', async () => {
  const f = fixture()
  try {
    f.ports.nowMs = Date.parse('2026-09-14T07:33:00+08:00')
    const noSleep = { sleep: async () => {} }
    const assertHalted = (res: Awaited<ReturnType<typeof checkP7Streak>>, label: string) => {
      assert.equal(res.halt, true, `${label}: must halt`)
      assert.equal(res.maxPositionPct, 0, `${label}: maxPositionPct must be 0`)
      assert.equal(res.buyConfThreshold, 1, `${label}: buyConfThreshold must be 1`)
      assert.equal(res.sellConfThreshold, 1, `${label}: sellConfThreshold must be 1`)
      assert.ok(
        !(res.evidenceNotes ?? []).some((n) => n.startsWith('p7_fallback_cache')),
        `${label}: must not emit p7_fallback_cache`,
      )
    }

    // (a) kv undefined
    const noKvRes = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(failingDb(() => new Error('D1 DB is overloaded')).db, DEFAULT_TRADING_CONFIG, deps, undefined, noSleep),
      )
    ).result!
    assertHalted(noKvRes, 'kv undefined')

    // (b) KV key absent
    f.kvs.delete(P7_CACHE_KEY)
    const missingRes = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(failingDb(() => new Error('D1 DB is overloaded')).db, DEFAULT_TRADING_CONFIG, deps, f.env.KV, noSleep),
      )
    ).result!
    assertHalted(missingRes, 'kv missing')
    assert.equal(missingRes.evidenceNotes?.filter((n) => n.startsWith('p7_retry ')).length, 3)

    // (c) KV get throws
    const brokenKv = {
      async get() {
        throw new Error('KV read error')
      },
      async put() {},
      async delete() {},
    } as unknown as KVNamespace
    const kvThrowRes = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(failingDb(() => new Error('D1 DB is overloaded')).db, DEFAULT_TRADING_CONFIG, deps, brokenKv, noSleep),
      )
    ).result!
    assertHalted(kvThrowRes, 'kv throws')

    // (d) Corrupt non-JSON and malformed JSON structures
    const badValues: Array<[string, string]> = [
      ['invalid json', '{not-valid-json'],
      ['json null', 'null'],
      ['json primitive', '"oops"'],
      ['json array', '[]'],
      ['empty object', '{}'],
      ['empty key', JSON.stringify({ key: '   ', evaluation: { fired: false, notes: [] } })],
      ['null evaluation', JSON.stringify({ key: 'k', evaluation: null })],
      ['non-boolean fired', JSON.stringify({ key: 'k', evaluation: { fired: 'false', notes: [] } })],
      ['non-array notes', JSON.stringify({ key: 'k', evaluation: { fired: false, notes: 'bad' } })],
      ['non-string note item', JSON.stringify({ key: 'k', evaluation: { fired: false, notes: [123] } })],
      ['negative count invalid', JSON.stringify({ key: 'k', evaluation: { fired: true, notes: ['ok'], negative: -1 } })],
      ['excesses invalid', JSON.stringify({ key: 'k', evaluation: { fired: true, notes: ['ok'], excesses: ['bad'] } })],
    ]
    for (const [label, raw] of badValues) {
      f.kvs.set(P7_CACHE_KEY, raw)
      const res = (
        await withPaperExecutionScope(f.ports, () =>
          checkP7Streak(failingDb(() => new Error('D1 DB is overloaded')).db, DEFAULT_TRADING_CONFIG, deps, f.env.KV, noSleep),
        )
      ).result!
      assertHalted(res, label)
    }
  } finally {
    f.close()
  }
})

test('2.4 non-transient errors stay fail-closed even when a valid cache exists in KV', async () => {
  const f = fixture()
  try {
    await seedPrecomputedCache(f, [0.02, 0.02, 0.02, 0.02, 0.02])
    assert.ok(f.kvs.has(P7_CACHE_KEY))

    f.ports.nowMs = Date.parse('2026-09-14T07:33:00+08:00')
    const noSleep = { sleep: async () => {} }

    for (const errMsg of [
      'SQLITE_ERROR: syntax error near "FROM"',
      'SQLITE_ERROR: no such table: predictions',
      'no such index: idx_pred_model_verified_date',
      'd1 down',
    ]) {
      const { db, getCalls } = failingDb(() => new Error(errMsg))
      const res = (
        await withPaperExecutionScope(f.ports, () =>
          checkP7Streak(db, DEFAULT_TRADING_CONFIG, deps, f.env.KV, noSleep),
        )
      ).result!
      assert.equal(res.halt, true, `${errMsg}: must halt`)
      assert.equal(res.maxPositionPct, 0, errMsg)
      assert.equal(res.buyConfThreshold, 1, errMsg)
      assert.equal(res.sellConfThreshold, 1, errMsg)
      assert.equal(getCalls(), 1, `${errMsg}: non-transient must not retry`)
      assert.equal(res.evidenceNotes, undefined, `${errMsg}: must not use fallback cache`)
    }

    // Invalid scale config + valid KV cache -> fail-closed
    const badScaleCfg: TradingConfig = {
      ...DEFAULT_TRADING_CONFIG,
      circuit: { ...DEFAULT_TRADING_CONFIG.circuit, layer7ScaleRatio: 1.5 },
    }
    const scaleRes = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(f.env.LEARNING_DB, badScaleCfg, deps, f.env.KV, noSleep),
      )
    ).result!
    assert.equal(scaleRes.halt, true)
    assert.match(scaleRes.reason ?? '', /p7_scale_invalid/)
    assert.equal(scaleRes.evidenceNotes, undefined)

    // Invalid policy config + valid KV cache -> fail-closed
    const badPolicyCfg: TradingConfig = {
      ...DEFAULT_TRADING_CONFIG,
      circuit: {
        ...DEFAULT_TRADING_CONFIG.circuit,
        layer7: { ...DEFAULT_TRADING_CONFIG.circuit.layer7, cohorts: 0 },
      },
    }
    const policyRes = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(f.env.LEARNING_DB, badPolicyCfg, deps, f.env.KV, noSleep),
      )
    ).result!
    assert.equal(policyRes.halt, true)
    assert.match(policyRes.reason ?? '', /p7_policy_invalid/)
    assert.equal(policyRes.evidenceNotes, undefined)
  } finally {
    f.close()
  }
})

test('2.5 normal cache-hit and live-recompute paths remain field-for-field identical to origin/main', async () => {
  // Neutral (fired=false)
  const fNeutral = fixture()
  try {
    const stored = await seedPrecomputedCache(fNeutral, [0.02, 0.02, 0.02, 0.02, 0.02])
    fNeutral.ports.nowMs = Date.parse('2026-09-14T07:33:00+08:00')

    const cacheHit = (
      await withPaperExecutionScope(fNeutral.ports, () =>
        checkP7Streak(fNeutral.env.LEARNING_DB, DEFAULT_TRADING_CONFIG, deps, fNeutral.env.KV),
      )
    ).result!

    fNeutral.kvs.delete(P7_CACHE_KEY)
    const recompute = (
      await withPaperExecutionScope(fNeutral.ports, () =>
        checkP7Streak(fNeutral.env.LEARNING_DB, DEFAULT_TRADING_CONFIG, deps, fNeutral.env.KV),
      )
    ).result!

    const expectedNeutral = {
      halt: false,
      maxPositionPct: 0.08,
      buyConfThreshold: 0.6,
      sellConfThreshold: 0.65,
      evidenceNotes: stored.evaluation.notes,
    }
    assert.deepEqual(cacheHit, expectedNeutral)
    assert.deepEqual(recompute, expectedNeutral)
  } finally {
    fNeutral.close()
  }

  // Fired (fired=true)
  const fFired = fixture()
  try {
    const stored = await seedPrecomputedCache(fFired, [-0.01, -0.01, -0.01, -0.01, 0.02])
    fFired.ports.nowMs = Date.parse('2026-09-14T07:33:00+08:00')

    const cacheHit = (
      await withPaperExecutionScope(fFired.ports, () =>
        checkP7Streak(fFired.env.LEARNING_DB, DEFAULT_TRADING_CONFIG, deps, fFired.env.KV),
      )
    ).result!

    fFired.kvs.delete(P7_CACHE_KEY)
    const recompute = (
      await withPaperExecutionScope(fFired.ports, () =>
        checkP7Streak(fFired.env.LEARNING_DB, DEFAULT_TRADING_CONFIG, deps, fFired.env.KV),
      )
    ).result!

    const expectedFired = {
      halt: false,
      maxPositionPct: 0.08 * DEFAULT_TRADING_CONFIG.circuit.layer7ScaleRatio,
      buyConfThreshold: 0.6,
      sellConfThreshold: 0.65,
      evidenceNotes: stored.evaluation.notes,
      reason:
        'R33 5 個不重疊批次中 4 批 Ê>成本選股的實現超額低於池平均 0（excess=0.020000,-0.010000,-0.010000,-0.010000,-0.010000；新買單檔上限 × 0.3）',
    }
    assert.deepEqual(cacheHit, expectedFired)
    assert.deepEqual(recompute, expectedFired)
  } finally {
    fFired.close()
  }
})

test('1.2 risk_audit_log riskState persists [P7] p7_fallback_cache marker on both fired=false and fired=true', async () => {
  for (const scenario of [
    { name: 'fired=false', excesses: [0.02, 0.02, 0.02, 0.02, 0.02], expectedScale: 1 },
    {
      name: 'fired=true',
      excesses: [-0.01, -0.01, -0.01, -0.01, 0.02],
      expectedScale: DEFAULT_TRADING_CONFIG.circuit.layer7ScaleRatio,
    },
  ]) {
    const f = fixture()
    try {
      f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
      f.kvs.set(
        'ml:adaptive_params',
        JSON.stringify({
          ...DEFAULT_ADAPTIVE_PARAMS,
          recent_accuracy_30d: 0.6,
          computed_at: '2026-09-11T14:40:00+08:00',
          provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
        }),
      )
      f.sqls.core.exec(
        "INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-09-11',30000,10,'green'),('2026-09-10',30000,10,'green')",
      )
      f.sqls.market.exec("INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-09-11',0.6,60)")
      f.sqls.market.exec(
        "INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('2026-09-11','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','2026-09-11T14:00:00Z')",
      )
      f.kvs.set(
        'market_regime_state',
        JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: '2026-09-11', computedAt: '2026-09-11T14:00:00Z' })),
      )
      f.seedRiskQuality('2026-09-11', 10)
      const regimeState = JSON.parse(f.kvs.get('market_regime_state')!)
      regimeState.regime_evidence.hmm_provenance = fixtureProvenance('2026-09-11', fixtureQuality('2026-09-11', 10).checksum)
      f.kvs.set('market_regime_state', JSON.stringify(regimeState))
      f.sqls.paper.exec(`CREATE TABLE IF NOT EXISTS risk_audit_log(
        trigger_event TEXT,account_id INTEGER,symbol TEXT,side TEXT,decision TEXT,halt INTEGER,
        triggered_count INTEGER,severity TEXT,max_position_pct REAL,buy_conf_threshold REAL,
        sell_conf_threshold REAL,risk_state_json TEXT,order_validation_json TEXT,config_version TEXT)`)

      const stored = await seedPrecomputedCache(f, scenario.excesses)

      // 1s before 08:45 premarket cutoff so withP7TransientRetry skips the 2s sleep without waiting wall-clock time.
      f.ports.nowMs = Date.parse('2026-09-14T08:44:59+08:00')
      const overloadedMsg = 'D1_ERROR: D1 DB is overloaded'
      const overloadedLearning = failingDb(() => new Error(overloadedMsg)).db

      const state = (
        await withPaperExecutionScope(f.ports, async () => {
          const aggregated = await runPortfolioChecks(
            {
              paper: f.env.PAPER_DB,
              core: f.env.CORE_DB,
              market: f.env.MARKET_DB,
              learning: overloadedLearning,
            },
            // #538 requires circuit.lossGuard in paper scope (P5 fails closed without it); use the live R33 policy.
            withR33LossGuard(DEFAULT_TRADING_CONFIG),
            f.env.KV,
            deps,
          )
          const { createFrozenFlowRouting } = await import('./pgNativeRouting')
          await writeAuditEntry(f.env.PAPER_DB, {
            triggerEvent: 'morning_setup',
            decision: aggregated.halt ? 'halt' : 'executed',
            riskState: aggregated,
          }, createFrozenFlowRouting({ execution: 'd1' }))
          return aggregated
        })
      ).result!

      assert.equal(state.halt, false, scenario.name)
      assert.ok(Math.abs((state.newBuyNameScale ?? 0) - scenario.expectedScale) < 1e-12, scenario.name)

      const row = f.sqls.paper.prepare('SELECT halt, risk_state_json FROM risk_audit_log').get() as {
        halt: number
        risk_state_json: string
      }
      assert.equal(row.halt, 0, scenario.name)
      const persisted = JSON.parse(row.risk_state_json) as {
        halt: boolean
        newBuyNameScale: number
        evidenceNotes?: string[]
      }
      assert.equal(persisted.halt, false, scenario.name)
      assert.ok(Math.abs(persisted.newBuyNameScale - scenario.expectedScale) < 1e-12, scenario.name)
      assert.ok(
        persisted.evidenceNotes?.includes(`[P7] p7_fallback_cache key=${stored.key} error=${overloadedMsg}`),
        `${scenario.name}: ${JSON.stringify(persisted.evidenceNotes)}`,
      )
    } finally {
      f.close()
    }
  }
})

test('Card #629 PR-2 (#596 N1): fallback cache requires matching policy segment, ignores changed policy (fail-closed), and still reuses across newest/artifact changes', async () => {
  const f = fixture()
  try {
    const stored = await seedPrecomputedCache(f, [-0.01, -0.01, -0.01, -0.01, 0.02])
    assert.equal(stored.evaluation.fired, true)
    assert.ok(p7PolicySegment(stored.key).includes('cohorts=5'))

    f.ports.nowMs = Date.parse('2026-09-14T07:33:00+08:00')
    const noSleep = { sleep: async () => {} }
    const overloadedMsg = 'D1_ERROR: D1 DB is overloaded'

    // 1. Policy changed (cohorts 5 -> 4) -> MUST NOT reuse cache, must match no-cache fail-closed result.
    const changedPolicyCfg: TradingConfig = {
      ...DEFAULT_TRADING_CONFIG,
      circuit: {
        ...DEFAULT_TRADING_CONFIG.circuit,
        layer7: { ...DEFAULT_TRADING_CONFIG.circuit.layer7, cohorts: 4 },
      },
    }
    const warns: string[] = []
    const origWarn = console.warn
    console.warn = (...args: unknown[]) => { warns.push(args.map(String).join(' ')) }
    let mismatchRes
    try {
      mismatchRes = (
        await withPaperExecutionScope(f.ports, () =>
          checkP7Streak(failingDb(() => new Error(overloadedMsg)).db, changedPolicyCfg, deps, f.env.KV, noSleep),
        )
      ).result!
    } finally {
      console.warn = origWarn
    }

    // Compare directly against empty-cache fail-closed outcome with the same changed policy.
    const savedRaw = f.kvs.get(P7_CACHE_KEY)!
    f.kvs.delete(P7_CACHE_KEY)
    const noCacheRes = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(failingDb(() => new Error(overloadedMsg)).db, changedPolicyCfg, deps, f.env.KV, noSleep),
      )
    ).result!
    assert.deepEqual(mismatchRes, noCacheRes, 'policy mismatch must yield identical fail-closed result to missing cache')
    assert.equal(mismatchRes.halt, true)
    assert.equal(mismatchRes.maxPositionPct, 0)
    assert.ok(!(mismatchRes.evidenceNotes ?? []).some((n) => n.startsWith('p7_fallback_cache')))
    assert.ok(warns.some((w) => w.includes('fallback cache policy mismatch')))

    // 2. Same policy segment -> reuses fallback cache (existing behavior).
    f.kvs.set(P7_CACHE_KEY, savedRaw)
    const samePolicyRes = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(failingDb(() => new Error(overloadedMsg)).db, DEFAULT_TRADING_CONFIG, deps, f.env.KV, noSleep),
      )
    ).result!
    assert.equal(samePolicyRes.halt, false)
    assert.ok(samePolicyRes.evidenceNotes?.some((n) => n.startsWith(`p7_fallback_cache key=${stored.key}`)))

    // 3. Different newest + different artifact, SAME policy segment -> still reuses fallback cache.
    const defaultPolicy = resolveP7CohortPolicy(DEFAULT_TRADING_CONFIG.circuit).policy!
    const shiftedKey = p7CacheKey('2026-08-01 06:00:00', 'r33-roster:older-artifact-9999', defaultPolicy)
    assert.notEqual(shiftedKey, stored.key)
    assert.equal(p7PolicySegment(shiftedKey), p7PolicySegment(stored.key))
    f.kvs.set(P7_CACHE_KEY, JSON.stringify({ key: shiftedKey, evaluation: stored.evaluation }))
    const shiftedRes = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(failingDb(() => new Error(overloadedMsg)).db, DEFAULT_TRADING_CONFIG, deps, f.env.KV, noSleep),
      )
    ).result!
    assert.equal(shiftedRes.halt, false)
    assert.ok(shiftedRes.evidenceNotes?.some((n) => n.startsWith(`p7_fallback_cache key=${shiftedKey}`)))

    // 4. Key without policy segment (<3 '|'-delimited parts) -> rejected fail-closed.
    f.kvs.set(P7_CACHE_KEY, JSON.stringify({ key: '2026-08-01|r33-roster:only2', evaluation: stored.evaluation }))
    const shortKeyRes = (
      await withPaperExecutionScope(f.ports, () =>
        checkP7Streak(failingDb(() => new Error(overloadedMsg)).db, DEFAULT_TRADING_CONFIG, deps, f.env.KV, noSleep),
      )
    ).result!
    assert.equal(shortKeyRes.halt, true)
    assert.ok(!(shortKeyRes.evidenceNotes ?? []).some((n) => n.startsWith('p7_fallback_cache')))
  } finally {
    f.close()
  }
})
