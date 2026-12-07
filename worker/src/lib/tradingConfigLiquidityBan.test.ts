// Overlay A (Wei 11/29): trading:config owns the relative liquidity buy ban
// (alphaFramework.riskOverlay.liquidityPoolMedianRatio), the single owner that replaced the
// absolute liquidityLowVolume. Same default as ml-controller services/alpha_framework.py.
// Wei 11/30: the ratio is optional (absent from the merged config unless trading:config sets it).
// CFG-RETIRE-DEAD-RISKOVERLAY-KNOBS: the retired liquidityLowVolume has no default; it is carried, unread,
// only while trading:config stores it (live grant identity unchanged until the 12/7 cutover removes it).
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DEFAULT_TRADING_CONFIG, LIQUIDITY_POOL_MEDIAN_RATIO_DEFAULT, mergeAlphaFrameworkConfig, validateTradingConfig } from './tradingConfig'
// #364 made the swing exit fields required in trading:config (no default).
import { withSwingExit } from './swingExitConfig.testSupport'

const defaults = DEFAULT_TRADING_CONFIG.alphaFramework.riskOverlay
assert.ok(!('liquidityPoolMedianRatio' in defaults))
assert.equal(LIQUIDITY_POOL_MEDIAN_RATIO_DEFAULT, 1.0)
assert.ok(!('liquidityLowVolume' in defaults))
assert.ok(!('liquidityLowVolume' in mergeAlphaFrameworkConfig({}).riskOverlay))
assert.deepEqual(validateTradingConfig(withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG))), [])

const controller = readFileSync(new URL('../../../ml-controller/services/alpha_framework.py', import.meta.url), 'utf8')
assert.ok(controller.includes('"liquidity_pool_median_ratio": 1.0,'))
assert.ok(!controller.includes('liquidity_low_volume'), 'one owner: the absolute rule is gone from the controller')

// Both spellings merge; unset (or null) stays absent; the deprecated threshold is carried as stored, never read.
assert.equal(mergeAlphaFrameworkConfig({ riskOverlay: { liquidity_pool_median_ratio: 0.8 } }).riskOverlay.liquidityPoolMedianRatio, 0.8)
const legacy = mergeAlphaFrameworkConfig({ riskOverlay: { liquidityLowVolume: 40_000, liquidity_low_volume: 1, liquidityPoolMedianRatio: null } as any })
assert.equal(legacy.riskOverlay.liquidityLowVolume, 40_000)
assert.ok(!('liquidity_low_volume' in legacy.riskOverlay) && !('liquidityPoolMedianRatio' in legacy.riskOverlay))

const errors = (riskOverlay: Record<string, unknown>) => validateTradingConfig({
  ...withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG)),
  alphaFramework: mergeAlphaFrameworkConfig({ riskOverlay }),
} as any).filter(e => e.includes('liquidity'))
for (const bad of [0, -1, 10.5, Number.NaN, Number.POSITIVE_INFINITY, '1', true, null])
  assert.equal(errors({ liquidityPoolMedianRatio: bad }).length, bad === null ? 0 : 1, String(bad))
assert.deepEqual(errors({ liquidityPoolMedianRatio: 10 }), [])
assert.deepEqual(errors({ liquidityPoolMedianRatio: 0.5 }), [])
// A stored retired threshold keeps the live validation (the thin tier is at least it); absent, nothing to check.
assert.deepEqual(errors({ liquidityLowVolume: 50_000, liquidityThinVolume: 50_000 }), [])
assert.equal(errors({ liquidityLowVolume: 50_000, liquidityThinVolume: 49_999 }).length, 1)
assert.deepEqual(errors({ liquidityThinVolume: 49_999 }), [])
assert.equal(errors({ liquidityLowVolume: -1 }).length, 1)
