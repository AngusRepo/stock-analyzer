// Overlay A (Wei 11/29): trading:config owns the relative liquidity buy ban
// (alphaFramework.riskOverlay.liquidityPoolMedianRatio), the single owner that replaced the
// absolute liquidityLowVolume. Same default as ml-controller services/alpha_framework.py.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DEFAULT_TRADING_CONFIG, mergeAlphaFrameworkConfig, validateTradingConfig } from './tradingConfig'

const defaults = DEFAULT_TRADING_CONFIG.alphaFramework.riskOverlay
assert.equal(defaults.liquidityPoolMedianRatio, 1.0)
assert.ok(!('liquidityLowVolume' in defaults))
assert.deepEqual(validateTradingConfig(structuredClone(DEFAULT_TRADING_CONFIG)), [])

const controller = readFileSync(new URL('../../../ml-controller/services/alpha_framework.py', import.meta.url), 'utf8')
assert.ok(controller.includes('"liquidity_pool_median_ratio": 1.0,'))
assert.ok(!controller.includes('liquidity_low_volume'), 'one owner: the absolute rule is gone from the controller')

// Both spellings merge; a stored legacy absolute threshold is dropped, never carried.
assert.equal(mergeAlphaFrameworkConfig({ riskOverlay: { liquidity_pool_median_ratio: 0.8 } }).riskOverlay.liquidityPoolMedianRatio, 0.8)
const legacy = mergeAlphaFrameworkConfig({ riskOverlay: { liquidityLowVolume: 50_000, liquidity_low_volume: 1 } as any })
assert.ok(!('liquidityLowVolume' in legacy.riskOverlay) && !('liquidity_low_volume' in legacy.riskOverlay))
assert.equal(legacy.riskOverlay.liquidityPoolMedianRatio, 1.0)

const errors = (riskOverlay: Record<string, unknown>) => validateTradingConfig({
  ...structuredClone(DEFAULT_TRADING_CONFIG),
  alphaFramework: mergeAlphaFrameworkConfig({ riskOverlay }),
} as any).filter(e => e.includes('liquidity'))
for (const bad of [0, -1, 10.5, Number.NaN, Number.POSITIVE_INFINITY, '1', true, null])
  assert.equal(errors({ liquidityPoolMedianRatio: bad }).length, bad === null ? 0 : 1, String(bad))
assert.deepEqual(errors({ liquidityPoolMedianRatio: 10 }), [])
assert.deepEqual(errors({ liquidityPoolMedianRatio: 0.5 }), [])
// The thin tier no longer depends on the retired threshold.
assert.deepEqual(errors({ liquidityThinVolume: 0 }), [])
assert.equal(errors({ liquidityThinVolume: -1 }).length, 1)
