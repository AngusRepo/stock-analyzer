import { readFileSync } from 'node:fs'
import test from 'node:test'
import assert from 'node:assert/strict'

import { compareFiniteDesc } from './finiteDescCompare'
import { compareScreenerCandidateScoreDesc } from './marketScreener'
import {
  buildStrategyCandidatePools,
  mergeStrategyCandidatePools,
  resolveStrategyCapacityBudget,
  type StrategyCandidatePoolCandidate,
  type StrategyPool,
  type StrategyPoolEntry,
} from './strategyCandidatePool'
import { DEFAULT_STRATEGY_SPECS, STRATEGY_SPEC_VERSION, type StrategySpec } from './strategySpec'

test('B7 compareFiniteDesc puts finite scores descending and non-finite scores last', () => {
  const permutations = [
    [{ symbol: 'A', score: Number.NaN }, { symbol: 'B', score: 1 }, { symbol: 'C', score: 2 }],
    [{ symbol: 'B', score: 1 }, { symbol: 'A', score: Number.NaN }, { symbol: 'C', score: 2 }],
    [{ symbol: 'C', score: 2 }, { symbol: 'A', score: Number.NaN }, { symbol: 'B', score: 1 }],
  ]
  for (const input of permutations) {
    const sorted = [...input].sort((a, b) => compareFiniteDesc(a.score, b.score, a.symbol, b.symbol))
    assert.deepEqual(sorted.map((item) => item.symbol), ['C', 'B', 'A'])
    assert.equal(sorted[0].score, 2)
    assert.equal(sorted[1].score, 1)
    assert.ok(Number.isNaN(sorted[2].score))
  }

  // Positive/negative infinity are also non-finite and sort after negative finite scores
  const withInfinities = [
    { symbol: 'INF', score: Number.POSITIVE_INFINITY },
    { symbol: 'NEG_FIN', score: -100 },
    { symbol: 'NINF', score: Number.NEGATIVE_INFINITY },
    { symbol: 'ZERO', score: 0 },
  ]
  const sortedInf = [...withInfinities].sort((a, b) => compareFiniteDesc(a.score, b.score, a.symbol, b.symbol))
  assert.deepEqual(sortedInf.map((item) => item.symbol), ['ZERO', 'NEG_FIN', 'INF', 'NINF'])
})

test('B7 compareFiniteDesc breaks ties deterministically by lexicographical key', () => {
  const tiedFinite = [
    { symbol: '2330', score: 50 },
    { symbol: '1101', score: 50 },
    { symbol: '2317', score: 50 },
  ]
  const sortedFinite = [...tiedFinite].sort((a, b) => compareFiniteDesc(a.score, b.score, a.symbol, b.symbol))
  assert.deepEqual(sortedFinite.map((item) => item.symbol), ['1101', '2317', '2330'])

  const tiedNonFinite = [
    { symbol: '2330', score: Number.NaN },
    { symbol: '1101', score: Number.POSITIVE_INFINITY },
    { symbol: '2317', score: Number.NEGATIVE_INFINITY },
  ]
  const sortedNonFinite = [...tiedNonFinite].sort((a, b) => compareFiniteDesc(a.score, b.score, a.symbol, b.symbol))
  assert.deepEqual(sortedNonFinite.map((item) => item.symbol), ['1101', '2317', '2330'])
})

test('B7 compareFiniteDesc matches legacy b.score - a.score snapshot for distinct finite scores', () => {
  const snapshot = [
    { symbol: '2330', score: 62.4 },
    { symbol: '2454', score: 78.1 },
    { symbol: '2317', score: 45.0 },
    { symbol: '2881', score: -3.5 },
    { symbol: '1101', score: 0.0 },
    { symbol: '3008', score: 78.05 },
  ]
  const legacyOrder = [...snapshot].sort((a, b) => b.score - a.score).map((x) => x.symbol)
  const newOrder = [...snapshot].sort((a, b) => compareFiniteDesc(a.score, b.score, a.symbol, b.symbol)).map((x) => x.symbol)
  assert.deepEqual(newOrder, legacyOrder)
  assert.deepEqual(newOrder, ['2454', '3008', '2330', '2317', '1101', '2881'])
})

test('B7 compareScreenerCandidateScoreDesc orders finite scores desc, tie-breaks by symbol, and puts non-finite last', () => {
  const candidates = [
    { symbol: '9999', score: Number.NaN },
    { symbol: '2330', score: 70 },
    { symbol: '1101', score: 70 },
    { symbol: '8888', score: Number.POSITIVE_INFINITY },
    { symbol: '2454', score: 85 },
    { symbol: '2317', score: 70 },
    { symbol: '7777', score: Number.NEGATIVE_INFINITY },
  ]
  const sorted = [...candidates].sort(compareScreenerCandidateScoreDesc)
  assert.deepEqual(
    sorted.map((item) => item.symbol),
    ['2454', '1101', '2317', '2330', '7777', '8888', '9999'],
  )
})

const BASE_RAW_SIGNALS = {
  close: 100,
  closeAboveMa20Pct: 0.05,
  closeAboveMa60Pct: 0.08,
  volumeExpansion20: 1.6,
  return20d: 0.06,
  foreignTrustNet5d: 500,
  brokerNetAmount5d: 10_000_000,
  brokerCount: 6,
  revenueGrowthYoY: 15,
  monthlyRevenueYoY: 15,
  roe: 12,
  eps: 3,
}

function makePoolCandidate(
  symbol: string,
  overrides: Partial<StrategyCandidatePoolCandidate> = {},
): StrategyCandidatePoolCandidate {
  return {
    symbol,
    name: symbol,
    score: 70,
    industry: 'semiconductor',
    sector: 'semiconductor',
    market_segment: 'listed',
    restricted: false,
    current_price: 100,
    raw_signals: { ...BASE_RAW_SIGNALS },
    ...overrides,
  }
}

test('B7 buildStrategyCandidatePools sorts strict, near-miss, and empty-pool fallback branches deterministically', () => {
  // 1) Strict match branch: tied raw signals in reverse symbol order must tie-break ascending by symbol
  const strictSpec: StrategySpec = {
    id: 'b7_strict_sort_spec_v1',
    version: STRATEGY_SPEC_VERSION,
    name: 'B7 strict sort test',
    status: 'shadow',
    owner: 'strategy',
    alphaBucket: 'trend_following',
    supportedRegimes: ['bull'],
    thesis: 'Verify strict match sort tie-breaking.',
    thresholds: { minCloseAboveMa20Pct: 0.02, minVolumeExpansion20: 1.2, minPrice: 10 },
    candidatePolicy: { poolQuota: 8, costBudget: 8 },
    riskNotes: ['test only'],
    createdBy: 'p5_strategy_governance',
  }
  const strictCandidates = [
    makePoolCandidate('2330'),
    makePoolCandidate('2454', {
      raw_signals: {
        ...BASE_RAW_SIGNALS,
        closeAboveMa20Pct: 0.12,
        return20d: 0.15,
      },
    }),
    makePoolCandidate('2317'),
    makePoolCandidate('1101'),
  ]
  const [strictPool] = buildStrategyCandidatePools(strictCandidates, [strictSpec], { regime: 'bull' })
  assert.equal(strictPool.daily_match_status, 'strict_match')
  assert.deepEqual(
    strictPool.candidates.map((c) => c.candidate.symbol),
    ['2454', '1101', '2317', '2330'],
  )

  // 2) Threshold near-miss branch: no strict matches, 1 near-miss threshold (within 75%-100%), tied candidates
  const nearMissSpec: StrategySpec = {
    ...strictSpec,
    id: 'b7_nearmiss_sort_spec_v1',
    name: 'B7 near-miss sort test',
    thresholds: { minCloseAboveMa20Pct: 0.06, minVolumeExpansion20: 1.2, minPrice: 10 },
  }
  const nearMissCandidates = [
    makePoolCandidate('2330'),
    makePoolCandidate('2317'),
    makePoolCandidate('1101'),
  ]
  const [nearMissPool] = buildStrategyCandidatePools(nearMissCandidates, [nearMissSpec], { regime: 'bull' })
  assert.equal(nearMissPool.daily_match_status, 'shadow_near_match')
  assert.ok(nearMissPool.candidates[0]?.reason.startsWith('adaptive_near_match:'))
  assert.deepEqual(
    nearMissPool.candidates.map((c) => c.candidate.symbol),
    ['1101', '2317', '2330'],
  )

  // 3) Empty-pool ranked near-match branch (non-active spec, strict=0, thresholdNearMisses=0)
  const emptyPoolSpec: StrategySpec = {
    ...strictSpec,
    id: 'b7_emptypool_sort_spec_v1',
    name: 'B7 empty-pool fallback sort test',
    thresholds: { minCloseAboveMa20Pct: 0.5, minVolumeExpansion20: 5.0, minPrice: 10 },
  }
  const [emptyPool] = buildStrategyCandidatePools(nearMissCandidates, [emptyPoolSpec], { regime: 'bull' })
  assert.equal(emptyPool.daily_match_status, 'shadow_near_match')
  assert.equal(emptyPool.candidates[0]?.reason, 'adaptive_empty_pool_ranked_near_match')
  assert.deepEqual(
    emptyPool.candidates.map((c) => c.candidate.symbol),
    ['1101', '2317', '2330'],
  )
})

test('B7 mergeStrategyCandidatePools pushes NaN scores last and tie-breaks by symbol', () => {
  const spec = DEFAULT_STRATEGY_SPECS.find((s) => s.status === 'active') ?? DEFAULT_STRATEGY_SPECS[0]
  const makeEntry = (symbol: string, strategy_score: number, rank: number): StrategyPoolEntry<any> => ({
    strategy_id: spec.id,
    strategy_name: spec.name,
    alpha_bucket: spec.alphaBucket,
    strategy_status: spec.status,
    family_id: spec.familyId!,
    variant_id: spec.variantId!,
    owner_type: spec.ownerType!,
    promotion_status: spec.promotionStatus!,
    quota: 10,
    cost_budget: 10,
    static_quota: 10,
    static_cost_budget: 10,
    evidence_requirements: [],
    max_ml_share: 1,
    static_max_ml_share: 1,
    adaptive_policy: {} as any,
    daily_match_status: 'strict_match',
    regime_weight: 1,
    candidate: {
      symbol,
      name: symbol,
      score: 50,
      industry: `ind_${symbol}`,
      market_segment: 'listed',
      restricted: false,
    },
    raw_score: 50,
    strategy_score,
    rank,
    reason: 'test',
  })

  const pool: StrategyPool<any> = {
    strategy_id: spec.id,
    strategy_name: spec.name,
    alpha_bucket: spec.alphaBucket,
    strategy_status: spec.status,
    family_id: spec.familyId!,
    owner_type: spec.ownerType!,
    promotion_status: spec.promotionStatus!,
    quota: 10,
    cost_budget: 10,
    static_quota: 10,
    static_cost_budget: 10,
    evidence_requirements: [],
    max_ml_share: 1,
    static_max_ml_share: 1,
    adaptive_policy: {} as any,
    regime_scope: ['bull'],
    regime_weight: 1,
    status: 'ready',
    daily_match_status: 'strict_match',
    strict_match_count: 4,
    near_match_count: 0,
    missing_evidence: [],
    candidates: [
      makeEntry('9999', Number.NaN, 1),
      makeEntry('2330', 70, 2),
      makeEntry('1101', 70, 3),
      makeEntry('2454', 85, 4),
    ],
  }

  const selection = mergeStrategyCandidatePools(
    [pool],
    resolveStrategyCapacityBudget({ requestedMode: 'normal' }),
  )

  assert.deepEqual(
    selection.mlQueue.map((c) => c.symbol),
    ['2454', '1101', '2330', '9999'],
  )
})

test('B7 marketScreener and strategyCandidatePool use finite-desc comparators at all 8 candidate sort sites', () => {
  const screener = readFileSync('src/lib/marketScreener.ts', 'utf8')
  const pool = readFileSync('src/lib/strategyCandidatePool.ts', 'utf8')

  // Reject any raw subtraction comparator on .score or .strategy_score (including Number(b.score) - Number(a.score))
  const rawScoreSortPattern = /\.sort\([^)]*\.score\b[^)]*-[^)]*\.score\b/
  const rawStrategyScoreSortPattern = /\.sort\([^)]*\.strategy_score\b[^)]*-[^)]*\.strategy_score\b/
  assert.ok(!rawScoreSortPattern.test(screener), 'marketScreener.ts must not use raw score subtraction in .sort()')
  assert.ok(!rawStrategyScoreSortPattern.test(pool), 'strategyCandidatePool.ts must not use raw strategy_score subtraction in .sort()')

  // Verify exact callsite counts so reverting any single site fails this test
  const screenerSortSites = screener.match(/\.sort\(compareScreenerCandidateScoreDesc\)/g) ?? []
  assert.equal(screenerSortSites.length, 4, `expected 4 compareScreenerCandidateScoreDesc sort sites in marketScreener.ts, found ${screenerSortSites.length}`)

  const poolSortSites = pool.match(/compareFiniteDesc\(/g) ?? []
  assert.equal(poolSortSites.length, 4, `expected 4 compareFiniteDesc sort sites in strategyCandidatePool.ts, found ${poolSortSites.length}`)
})
