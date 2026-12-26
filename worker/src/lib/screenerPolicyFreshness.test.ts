import assert from 'node:assert/strict'
import test from 'node:test'
import type { Bindings } from '../types'
import {
  DEFAULT_ADAPTIVE_PARAMS,
  adaptiveParamsFreshness,
  describeAdaptiveFreshness,
  invalidateAdaptiveCache,
  resolveAdaptiveParamsForRegime,
  type AdaptiveParams,
} from './adaptiveConfig'
import { resolveMarketScreenerPolicy, runBottomUpScreener } from './marketScreener'
import { MARKET_REGIME_STATE_KEY, buildMarketRegimeState } from './marketRegimeState'
import { withPaperExecutionScope } from './paperExecutionScope'
import { fixtureProvenance } from './riskProtocol.testSupport'
import { resolveScreenerPolicy } from './screenerPolicy'
import { withSwingExit } from './swingExitConfig.testSupport'
import { DEFAULT_TRADING_CONFIG, type TradingConfig } from './tradingConfig'

// Taipei 2026-12-25 14:30 (+08:00)
const NOW_MS = Date.parse('2026-12-25T06:30:00Z')

function buildConfig(maxAgeDays?: number): TradingConfig {
  const base: TradingConfig = {
    ...DEFAULT_TRADING_CONFIG,
    screener: {
      ...DEFAULT_TRADING_CONFIG.screener,
      candidatePoolSize: 120,
      coarseMlQueueSize: 80,
      mlShortlistSize: 35,
    } as typeof DEFAULT_TRADING_CONFIG.screener,
    L2_formula: {
      ...DEFAULT_TRADING_CONFIG.L2_formula,
    },
  }
  if (maxAgeDays !== undefined) {
    base.L2_formula.adaptive_params_max_age_days = maxAgeDays
  } else {
    delete base.L2_formula.adaptive_params_max_age_days
  }
  return base
}

function buildAdaptive(computedAt: string): AdaptiveParams {
  return {
    ...DEFAULT_ADAPTIVE_PARAMS,
    computed_at: computedAt,
    screener: {
      candidate_pool_delta: 20,
      coarse_ml_queue_delta: 15,
      ml_shortlist_delta: 5,
    },
    provenance: {
      ...DEFAULT_ADAPTIVE_PARAMS.provenance,
      source: 'ml-controller',
      fallback: false,
      computed_at: computedAt,
    },
  }
}

test('fresh adaptive screener delta produces identical output to resolveScreenerPolicy', () => {
  const cfg = buildConfig()
  const adaptive = buildAdaptive('2026-12-24T14:40:00+08:00') // age 1 day
  const expected = resolveScreenerPolicy(cfg, adaptive)

  const resolved = resolveMarketScreenerPolicy(cfg, adaptive, NOW_MS)

  assert.equal(resolved.adaptiveApplied, true)
  assert.equal(resolved.freshness.status, 'fresh')
  assert.equal(resolved.freshness.age_days, 1)
  assert.equal(resolved.freshness.max_age_days, 7)
  assert.deepEqual(resolved.policy, expected)
  assert.equal(resolved.policy.sizing.candidatePoolSize, 140)
  assert.equal(resolved.policy.sizing.coarseMlQueueSize, 95)
  assert.equal(resolved.policy.sizing.mlShortlistSize, 40)
  assert.ok(resolved.logLine.includes(describeAdaptiveFreshness(resolved.freshness)))
  assert.ok(resolved.logLine.includes('pool=140 coarse=95 shortlist=40'))
})

test('day 7 boundary is still fresh; day 8 is stale and falls back to baseline', () => {
  const cfg = buildConfig()
  const baseline = resolveScreenerPolicy(cfg, null)
  const zeroDeltas = resolveScreenerPolicy(cfg, {
    ...DEFAULT_ADAPTIVE_PARAMS,
    screener: {
      candidate_pool_delta: 0,
      coarse_ml_queue_delta: 0,
      ml_shortlist_delta: 0,
    },
  })
  assert.deepEqual(baseline, zeroDeltas)

  const day7Adaptive = buildAdaptive('2026-12-18T14:40:00+08:00') // age == 7
  const day7 = resolveMarketScreenerPolicy(cfg, day7Adaptive, NOW_MS)
  assert.equal(day7.freshness.status, 'fresh')
  assert.equal(day7.freshness.age_days, 7)
  assert.equal(day7.adaptiveApplied, true)
  assert.deepEqual(day7.policy, resolveScreenerPolicy(cfg, day7Adaptive))
  assert.equal(day7.policy.sizing.candidatePoolSize, 140)
  assert.equal(day7.policy.sizing.coarseMlQueueSize, 95)
  assert.equal(day7.policy.sizing.mlShortlistSize, 40)

  const day8Adaptive = buildAdaptive('2026-12-17T14:40:00+08:00') // age == 8
  const day8 = resolveMarketScreenerPolicy(cfg, day8Adaptive, NOW_MS)
  assert.equal(day8.freshness.status, 'stale')
  assert.equal(day8.freshness.age_days, 8)
  assert.equal(day8.adaptiveApplied, false)
  assert.deepEqual(day8.policy, baseline)
  assert.equal(day8.policy.sizing.candidatePoolSize, 120)
  assert.equal(day8.policy.sizing.coarseMlQueueSize, 80)
  assert.equal(day8.policy.sizing.mlShortlistSize, 35)
  assert.ok(day8.logLine.includes(describeAdaptiveFreshness(day8.freshness)))
})

test('stale, undated, invalid date, null/undefined, and lookahead all fail closed to baseline', () => {
  const cfg = buildConfig()
  const baseline = resolveScreenerPolicy(cfg, null)

  const cases: Array<{ name: string; adaptive: AdaptiveParams | null | undefined; expectedStatus: 'stale' | 'undated' | 'lookahead' }> = [
    { name: 'stale (30d old)', adaptive: buildAdaptive('2026-11-25T14:40:00+08:00'), expectedStatus: 'stale' },
    { name: 'missing computed_at (empty)', adaptive: buildAdaptive(''), expectedStatus: 'undated' },
    { name: 'invalid computed_at', adaptive: buildAdaptive('not-a-timestamp'), expectedStatus: 'undated' },
    { name: 'null adaptive', adaptive: null, expectedStatus: 'undated' },
    { name: 'undefined adaptive', adaptive: undefined, expectedStatus: 'undated' },
    { name: 'lookahead (future date)', adaptive: buildAdaptive('2026-12-26T09:00:00+08:00'), expectedStatus: 'lookahead' },
  ]

  for (const tc of cases) {
    const resolved = resolveMarketScreenerPolicy(cfg, tc.adaptive, NOW_MS)
    assert.equal(resolved.freshness.status, tc.expectedStatus, `${tc.name} status`)
    assert.equal(resolved.adaptiveApplied, false, `${tc.name} must not apply delta`)
    assert.deepEqual(resolved.policy, baseline, `${tc.name} must equal baseline`)
    assert.ok(
      resolved.logLine.includes(describeAdaptiveFreshness(resolved.freshness)),
      `${tc.name} logLine must include describeAdaptiveFreshness`,
    )
  }
})

test('reuses L2_formula.adaptive_params_max_age_days with full parity to adaptiveParamsFreshness and regime overrides', () => {
  const cfg = buildConfig(3)
  const baseline = resolveScreenerPolicy(cfg, null)

  const rawWithOverride: AdaptiveParams = {
    ...buildAdaptive('2026-12-22T14:40:00+08:00'), // age 3 -> fresh for maxAge=3
    regime_overrides: {
      bull: {
        screener: {
          candidate_pool_delta: -15,
          coarse_ml_queue_delta: -10,
          ml_shortlist_delta: -5,
        },
      },
    },
  }
  const freshRegime = resolveAdaptiveParamsForRegime(rawWithOverride, 'bull')
  const freshExpectedFreshness = adaptiveParamsFreshness(freshRegime, cfg.L2_formula.adaptive_params_max_age_days, NOW_MS)
  const freshResolved = resolveMarketScreenerPolicy(cfg, freshRegime, NOW_MS)
  assert.deepEqual(freshResolved.freshness, freshExpectedFreshness)
  assert.equal(freshResolved.adaptiveApplied, true)
  assert.deepEqual(freshResolved.policy, resolveScreenerPolicy(cfg, freshRegime))
  assert.equal(freshResolved.policy.sizing.candidatePoolSize, 105)
  assert.equal(freshResolved.policy.sizing.coarseMlQueueSize, 70)
  assert.equal(freshResolved.policy.sizing.mlShortlistSize, 30)

  const staleRegime = resolveAdaptiveParamsForRegime(
    { ...rawWithOverride, computed_at: '2026-12-21T14:40:00+08:00' }, // age 4 -> stale for maxAge=3
    'bull',
  )
  const staleExpectedFreshness = adaptiveParamsFreshness(staleRegime, cfg.L2_formula.adaptive_params_max_age_days, NOW_MS)
  const staleResolved = resolveMarketScreenerPolicy(cfg, staleRegime, NOW_MS)
  assert.deepEqual(staleResolved.freshness, staleExpectedFreshness)
  assert.equal(staleResolved.freshness.status, 'stale')
  assert.equal(staleResolved.adaptiveApplied, false)
  assert.deepEqual(staleResolved.policy, baseline)
})

test('runBottomUpScreener logs describeAdaptiveFreshness once via console.log (fresh) or console.warn (stale)', async () => {
  class FakeKV {
    store = new Map<string, string>()
    async get(key: string, mode?: string) {
      const raw = this.store.get(key)
      if (raw == null) return null
      return mode === 'json' ? JSON.parse(raw) : raw
    }
    async put(key: string, value: string) { this.store.set(key, value) }
    async delete(key: string) { this.store.delete(key) }
    async list() { return { keys: [], list_complete: true } }
  }

  const runWithComputedAt = async (computedAt: string) => {
    invalidateAdaptiveCache()
    const kv = new FakeKV()
    kv.store.set(
      'trading:config',
      JSON.stringify(withSwingExit<{
        exit?: unknown
        position: { maxPositions: number }
        screener: { candidatePoolSize: number; coarseMlQueueSize: number; mlShortlistSize: number }
      }>({
        position: { maxPositions: 5 },
        screener: { candidatePoolSize: 120, coarseMlQueueSize: 80, mlShortlistSize: 35 },
      })),
    )
    kv.store.set(
      MARKET_REGIME_STATE_KEY,
      JSON.stringify(buildMarketRegimeState({
        label: 'bull_market',
        runDate: '2026-12-25',
        computedAt: '2026-12-25T06:00:00.000Z',
        params: { regime_evidence: { hmm_provenance: fixtureProvenance('2026-12-25') } },
      })),
    )
    kv.store.set('ml:adaptive_params', JSON.stringify(buildAdaptive(computedAt)))

    const logs: string[] = []
    const warns: string[] = []
    const origLog = console.log
    const origWarn = console.warn
    const origFetch = globalThis.fetch
    console.log = (...args: unknown[]) => { logs.push(args.map(String).join(' ')) }
    console.warn = (...args: unknown[]) => { warns.push(args.map(String).join(' ')) }
    globalThis.fetch = (async () => { throw new Error('offline_test_no_fetch') }) as typeof fetch
    const env = { KV: kv } as unknown as Bindings
    try {
      try {
        await withPaperExecutionScope({
          environment: env,
          accountId: 1,
          nowMs: NOW_MS,
          databases: {},
          fetchFrozen: async () => new Response(null, { status: 500 }),
        }, async () => {
          await runBottomUpScreener(env, '2026-12-25')
        })
      } catch {
        // Expected: empty test env stops at D1 market data load right after policy resolution.
      }
    } finally {
      console.log = origLog
      console.warn = origWarn
      globalThis.fetch = origFetch
    }
    return { logs, warns }
  }

  const freshRun = await runWithComputedAt('2026-12-24T14:40:00+08:00')
  const freshLines = freshRun.logs.filter((l) => l.includes('adaptive screener delta'))
  assert.equal(freshLines.length, 1, 'fresh run must emit exactly one freshness log line via console.log')
  assert.equal(
    freshRun.warns.filter((l) => l.includes('adaptive screener delta')).length,
    0,
    'fresh run must not warn',
  )
  assert.ok(freshLines[0].includes('fresh computed=2026-12-24 as_of=2026-12-25 age_days=1 max_age_days=7'))
  assert.ok(freshLines[0].includes('pool=140 coarse=95 shortlist=40'))

  const staleRun = await runWithComputedAt('2026-12-17T14:40:00+08:00')
  const staleWarnLines = staleRun.warns.filter((l) => l.includes('adaptive screener delta'))
  assert.equal(staleWarnLines.length, 1, 'stale run must emit exactly one freshness warning line via console.warn')
  assert.equal(
    staleRun.logs.filter((l) => l.includes('adaptive screener delta')).length,
    0,
    'stale run must not also console.log',
  )
  assert.ok(staleWarnLines[0].includes('stale computed=2026-12-17 as_of=2026-12-25 age_days=8 max_age_days=7'))
  assert.ok(staleWarnLines[0].includes('pool=120 coarse=80 shortlist=35'))
})
