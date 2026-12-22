import { readFileSync } from 'node:fs'
import test from 'node:test'
import assert from 'node:assert/strict'

import { compareFiniteDesc } from './finiteDescCompare'
import {
  mergeStrategyCandidatePools,
  resolveStrategyCapacityBudget,
  type StrategyPool,
  type StrategyPoolEntry,
} from './strategyCandidatePool'
import { DEFAULT_STRATEGY_SPECS } from './strategySpec'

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

test('B7 marketScreener and strategyCandidatePool use compareFiniteDesc at all 8 candidate sort sites', () => {
  const screener = readFileSync('src/lib/marketScreener.ts', 'utf8')
  const pool = readFileSync('src/lib/strategyCandidatePool.ts', 'utf8')
  assert.ok(!screener.includes('b.score - a.score'), 'marketScreener.ts must not use raw b.score - a.score')
  assert.ok(!pool.includes('b.strategy_score - a.strategy_score'), 'strategyCandidatePool.ts must not use raw b.strategy_score - a.strategy_score')
  assert.ok(screener.includes('compareFiniteDesc('), 'marketScreener.ts must use compareFiniteDesc')
  assert.ok(pool.includes('compareFiniteDesc('), 'strategyCandidatePool.ts must use compareFiniteDesc')
})
