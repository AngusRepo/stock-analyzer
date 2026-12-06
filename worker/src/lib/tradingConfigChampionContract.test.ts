import assert from 'node:assert'
import { buildChampionTradingConfig, validateTradingConfig } from './tradingConfig'
import { withSwingExit } from './swingExitConfig.testSupport'

// NEW-H1f: trading:config owns maxPositions with no code default, so an empty KV document cannot validate.
assert.deepEqual(validateTradingConfig(withSwingExit(buildChampionTradingConfig(null))), ['position.maxPositions must be a positive integer (trading:config owns it; no default)'])
const champion = buildChampionTradingConfig({ position: { maxPositions: 5 } })

// The swing exit stop and age are KV-only (no Worker default); everything else validates from defaults.
assert.deepEqual(validateTradingConfig(champion),
  ['exit.swingHardStopPct (-1..0) and exit.swingMaxHoldSessions (integer >= 1) are required: the swing exit owner'],
  'default champion trading config lacks only the KV-owned swing exit fields')
assert.deepEqual(validateTradingConfig(withSwingExit(champion)), [], 'default champion trading config must validate cleanly')
assert.equal(
  champion.alphaFramework.allocation.engine,
  'sparse_tangent_inverse_risk',
  'champion allocation engine must be sparse_tangent_inverse_risk',
)
assert.equal(
  champion.alphaFramework.allocation.controller,
  'OnlinePortfolioBandit',
  'champion allocator controller must be OnlinePortfolioBandit',
)
assert.equal(
  champion.alphaFramework.allocation.buySignalCount,
  5,
  'champion allocation must expose up to five buy signals while maxPositions remains the hard cap',
)
assert.equal(
  champion.alphaFramework.allocation.objective,
  'mean_variance_alpha_utility',
  'champion allocation objective must blend alpha and risk in one utility',
)
assert.equal(champion.alphaFramework.allocation.riskAversion, undefined, 'policy v2 owns riskAversion; no allocation default')
assert.equal(champion.alphaFramework.scoring.marketHeatExpectedReturnMax, 0.006)
assert.equal(champion.mlPool.useEnsembleV2, true, 'mlPool.useEnsembleV2 must default on for Modal contract')
assert.equal(champion.mlPool.degradedDampening, 0.1, 'mlPool.degradedDampening must default to Modal contract baseline')

const restored = buildChampionTradingConfig({
  alpha_framework: {
    allocation: {
      buy_signal_count: 5,
      slate_size: 12,
      score_round_decimals: 2,
      weights: {
        bull: {
          trend_following: 0.5,
          breakout_vol_expansion: 0.3,
          mean_reversion: 0.1,
          defensive_accumulation: 0.1,
        },
      },
    },
  },
  mlPool: {
    degradedDampening: 0.2,
  },
  position: { maxPositions: 5 },
})

assert.deepEqual(validateTradingConfig(withSwingExit(restored)), [], 'restored champion config must fill missing nested defaults')
assert.equal(restored.alphaFramework.allocation.buySignalCount, 5)
assert.equal(restored.alphaFramework.allocation.slateSize, 12)
assert.equal(restored.alphaFramework.allocation.scoreRoundDecimals, 2)
assert.equal(restored.alphaFramework.allocation.objective, 'mean_variance_alpha_utility')
assert.equal(restored.alphaFramework.allocation.weights.bull.trend_following, 0.5)
assert.equal(
  restored.alphaFramework.allocation.weights.bear.defensive_accumulation,
  champion.alphaFramework.allocation.weights.bear.defensive_accumulation,
  'missing regime weights must be filled from champion defaults',
)
assert.equal(restored.mlPool.useEnsembleV2, true)
assert.equal(restored.mlPool.degradedDampening, 0.2)

const legacyAllocation = buildChampionTradingConfig({
  alphaFramework: {
    allocation: {
      method: 'sparse_tangent_inverse_risk',
      topK: 3,
      selectionPoolSize: 30,
      slateSize: 10,
      weights: {},
    },
  },
})

assert.equal(
  legacyAllocation.alphaFramework.allocation.buySignalCount,
  5,
  'legacy allocation.topK must not shrink L4 buySignalCount',
)
assert.equal(
  (legacyAllocation.alphaFramework.allocation as any).topK,
  undefined,
  'legacy allocation.topK must not be materialized back into champion config',
)
assert.equal(
  (legacyAllocation.alphaFramework.allocation as any).method,
  undefined,
  'legacy allocation.method must normalize to allocation.engine',
)
