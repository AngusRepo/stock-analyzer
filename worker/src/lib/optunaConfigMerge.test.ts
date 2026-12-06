import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { L4_OPB_MARKET_PROXY_PATTERN } from './l4PolicySchema'
import {
  COMPOSITE_OPTUNA_CONFIG_SOURCES,
  mergeCompositeOptunaCandidate,
} from './optunaConfigMerge'
import {
  DEFAULT_TRADING_CONFIG,
  EXTREME_VOL_ADMISSION_DEFAULTS,
  LIQUIDITY_POOL_MEDIAN_RATIO_DEFAULT,
  mergeAlphaFrameworkConfig,
} from './tradingConfig'

const sources: Record<string, any> = {
  barrier: {
    upper_mult: 1.7,
    lower_mult: 0.8,
    upper_pct_cap: 0.11,
    lower_pct_cap: 0.06,
    max_days: 12,
  },
  signal: {
    strong_signal_score: 0.88,
    buy_signal_score: 0.66,
    hold_signal_score: 0.44,
    consensus_threshold: 0.72,
  },
  sltp: {
    sl_mult: 1.2,
    tp_mult: 2.4,
    trail_switch_3pct: 0.04,
    trail_switch_8pct: 0.09,
  },
  screener: {
    minPrice: 25,
    maxPrice: 900,
    minAvgVolume: 800,
    minDailyTurnover: 99_000_000,
  },
  conformal: {
    coverage: 0.93,
    min_calibration_size: 120,
    max_residuals: 700,
  },
  risk_params: {
    drawdown_halt: 0.14,
    max_position_pct: 0.18,
    risk_pct: 0.012,
  },
  rrg: {
    leading_bonus: 1.3,
    improving_bonus: 1.1,
    weakening_bonus: 0.2,
    lagging_penalty: -0.7,
  },
  alpha_framework: {
    allocation: {
      weights: {
        bull: { technical: 0.42 },
      },
    },
  },
}

assert.deepEqual(Object.keys(sources), [...COMPOSITE_OPTUNA_CONFIG_SOURCES])

const candidate = mergeCompositeOptunaCandidate(
  structuredClone(DEFAULT_TRADING_CONFIG),
  sources,
  mergeAlphaFrameworkConfig,
)

assert.equal(candidate.config.barrier.upperMult, 1.7)
assert.equal(candidate.config.signal.consensusThreshold, 0.72)
assert.equal(candidate.config.sltp.slMultBase, 1.2)
assert.equal(candidate.config.screener.minPrice, 25)
assert.equal(candidate.config.screener.minAvgVolume, DEFAULT_TRADING_CONFIG.screener.minAvgVolume, 'retired share-volume gate must ignore stale Optuna output')
assert.equal(candidate.config.screener.minDailyTurnover, DEFAULT_TRADING_CONFIG.screener.minDailyTurnover, 'execution-universe capacity floor must not be changed by alpha Optuna')
assert.equal((candidate.config.L2_formula as any).conformal_coverage, 0.93)
assert.equal(candidate.config.circuit.drawdownHalt, 0.14)
assert.equal(candidate.config.position.riskPctPerTrade, 0.012)
assert.equal(candidate.config.rrg.leadingBonus, 1.3)
assert.equal((candidate.config.alphaFramework.allocation.weights.bull as any).technical, 0.42)
assert(candidate.updatedFields.includes('barrier.upperMult'))
assert(candidate.updatedFields.includes('alphaFramework.allocation.weights'))

assert.throws(
  () => mergeCompositeOptunaCandidate(
    structuredClone(DEFAULT_TRADING_CONFIG),
    { ...sources, rrg: undefined },
    mergeAlphaFrameworkConfig,
  ),
  /missing sources: rrg/,
)

// Policy v2 owns allocator params in l4Distribution.constraints; Optuna reports the skip.
{
  const current = structuredClone(DEFAULT_TRADING_CONFIG) as any
  current.l4Distribution = { policy_schema: 'l4-distribution-policy-v2', constraints: { risk_aversion: 2 } }
  const allocation = { riskAversion: 9, alpha_strength: 3, weights: { bull: { technical: 0.42 } } }
  const v2 = mergeCompositeOptunaCandidate(current, { ...sources, alpha_framework: { allocation } }, mergeAlphaFrameworkConfig)
  assert.equal(v2.config.alphaFramework.allocation.riskAversion, DEFAULT_TRADING_CONFIG.alphaFramework.allocation.riskAversion)
  assert.equal((v2.config.alphaFramework.allocation.weights.bull as any).technical, 0.42)
  assert.deepEqual(v2.skippedFields, [
    { field: 'alphaFramework.allocation.riskAversion', reason: 'l4_distribution_owns_allocation_params' },
    { field: 'alphaFramework.allocation.alpha_strength', reason: 'l4_distribution_owns_allocation_params' },
  ])
  assert.deepEqual(candidate.skippedFields, [], 'v1 configs keep writing alphaFramework.allocation')
}

// Wei 11/28: l4Distribution.opb.market_proxy is owned by trading:config and never searched
// by Optuna. No source may write it, whatever its params carry (config/kv/manifest.json
// fields: optuna=false; ml-controller test_l4_opb_v3_replay locks the search spaces).
{
  const current = structuredClone(DEFAULT_TRADING_CONFIG) as any
  current.l4Distribution = { policy_schema: 'l4-distribution-policy-v2', constraints: { risk_aversion: 2 },
    opb: { schema_version: 'l4-opb-selection-arms-v3', market_proxy: '0050', arms: [{ id: 'base' }] } }
  const before = JSON.stringify(current.l4Distribution)
  const hostile = { market_proxy: '00999', marketProxy: '00999', opb: { market_proxy: '00999' },
    l4Distribution: { opb: { market_proxy: '00999' } } }
  const poisoned = Object.fromEntries(Object.entries(sources).map(([k, v]) => [k, { ...v, ...hostile }]))
  poisoned.alpha_framework = { ...sources.alpha_framework, ...hostile,
    alphaFramework: { ...(sources.alpha_framework.alphaFramework ?? {}), ...hostile } }
  const merged = mergeCompositeOptunaCandidate(current, poisoned, mergeAlphaFrameworkConfig)
  assert.equal(JSON.stringify(merged.config.l4Distribution), before, 'Optuna never touches l4Distribution')
  assert.ok(!merged.updatedFields.some(field => /market_?proxy/i.test(field)), merged.updatedFields.join())
  const manifest = JSON.parse(readFileSync(new URL('../../../config/kv/manifest.json', import.meta.url), 'utf8'))
  const field = manifest.keys['trading:config'].fields['l4Distribution.opb.market_proxy']
  assert.equal(field.optuna, false)
  assert.equal(field.owner, 'trading:config')
  assert.equal(new RegExp(field.pattern).source, L4_OPB_MARKET_PROXY_PATTERN.source)
  for (const source of COMPOSITE_OPTUNA_CONFIG_SOURCES) assert.ok(!/market_?proxy/i.test(source))
}

// Plan A (Wei 11/29): the extreme-vol admission parameters are trading:config-owned and never
// searched. Optuna's alpha_framework source keeps the live values and reports the skip.
{
  const current = structuredClone(DEFAULT_TRADING_CONFIG) as any
  const live = { ...current.alphaFramework.riskOverlay }
  const riskOverlay = { highVolThreshold: 0.041, extremeVolAdmissionConfidence: 0.6,
    extreme_vol_admission_min_days: 2, extremeVolAdmissionQuantiles: [0], extremeVolAdmissionEwcBandwidth: 2,
    // S2 (a), Wei 11/29: the threshold E* is measured at is not searched either.
    extremeVolThreshold: 0.2, extreme_vol_threshold: 0.3 }
  const merged = mergeCompositeOptunaCandidate(current, { ...sources, alpha_framework: { riskOverlay } }, mergeAlphaFrameworkConfig)
  const overlay = merged.config.alphaFramework.riskOverlay
  assert.equal(overlay.highVolThreshold, 0.041, 'other overlay fields still merge')
  for (const key of ['extremeVolAdmissionConfidence', 'extremeVolAdmissionMinDays', 'extremeVolAdmissionMinRows',
    'extremeVolAdmissionEwcBandwidth', 'extremeVolAdmissionQuantiles', 'extremeVolThreshold'] as const)
    assert.deepEqual(overlay[key], live[key], key)
  assert.deepEqual(merged.skippedFields.map(f => f.field).sort(), [
    'alphaFramework.riskOverlay.extremeVolAdmissionConfidence',
    'alphaFramework.riskOverlay.extremeVolAdmissionEwcBandwidth',
    'alphaFramework.riskOverlay.extremeVolAdmissionQuantiles',
    'alphaFramework.riskOverlay.extremeVolThreshold',
    'alphaFramework.riskOverlay.extreme_vol_admission_min_days',
    'alphaFramework.riskOverlay.extreme_vol_threshold',
  ])
  assert.ok(merged.skippedFields.every(f => f.reason === 'trading_config_owns_extreme_vol_admission'))
  const manifest = JSON.parse(readFileSync(new URL('../../../config/kv/manifest.json', import.meta.url), 'utf8'))
  const fields = manifest.keys['trading:config'].fields
  for (const key of ['extremeVolAdmissionConfidence', 'extremeVolAdmissionMinDays', 'extremeVolAdmissionMinRows',
    'extremeVolAdmissionEwcBandwidth', 'extremeVolAdmissionQuantiles', 'extremeVolThreshold'] as const) {
    const field = fields[`alphaFramework.riskOverlay.${key}`]
    assert.equal(field.optuna, false, key)
    assert.equal(field.owner, 'trading:config', key)
    assert.deepEqual(field.default, key === 'extremeVolThreshold' ? DEFAULT_TRADING_CONFIG.alphaFramework.riskOverlay.extremeVolThreshold
      : EXTREME_VOL_ADMISSION_DEFAULTS[key], key)
  }
}

// CFG-RETIRE-DEAD-RISKOVERLAY-KNOBS: neither retired knob comes back through an Optuna payload (either spelling).
{
  const current = structuredClone(DEFAULT_TRADING_CONFIG) as any
  const riskOverlay = { highVolThreshold: 0.04, extremeVolSkipConfidenceMin: 0.5, extreme_vol_skip_confidence_min: 0.4,
    liquidityLowVolume: 10, liquidity_low_volume: 20 }
  const merged = mergeCompositeOptunaCandidate(current, { ...sources, alpha_framework: { riskOverlay } }, mergeAlphaFrameworkConfig)
  const overlay = merged.config.alphaFramework.riskOverlay as any
  assert.equal(overlay.highVolThreshold, 0.04)
  for (const key of ['extremeVolSkipConfidenceMin', 'extreme_vol_skip_confidence_min', 'liquidityLowVolume', 'liquidity_low_volume'])
    assert.ok(!(key in overlay), key)
  assert.deepEqual(merged.skippedFields.map(f => f.field).filter(f => /SkipConfidence|skip_confidence/.test(f)).sort(),
    ['alphaFramework.riskOverlay.extremeVolSkipConfidenceMin', 'alphaFramework.riskOverlay.extreme_vol_skip_confidence_min'])
}

// Overlay A (Wei 11/29): the relative liquidity ban is pre-registered (F15-F16) and never searched;
// a legacy absolute threshold in an Optuna payload is dropped too.
{
  const current = structuredClone(DEFAULT_TRADING_CONFIG) as any
  current.alphaFramework.riskOverlay.liquidityPoolMedianRatio = 0.9
  const riskOverlay = { liquidityThinVolume: 300_000, liquidityPoolMedianRatio: 0.2, liquidity_pool_median_ratio: 3,
    liquidityLowVolume: 1_000_000, liquidity_low_volume: 2 }
  const merged = mergeCompositeOptunaCandidate(current, { ...sources, alpha_framework: { riskOverlay } }, mergeAlphaFrameworkConfig)
  const overlay = merged.config.alphaFramework.riskOverlay as any
  assert.equal(overlay.liquidityThinVolume, 300_000, 'the thin tier still merges')
  assert.equal(overlay.liquidityPoolMedianRatio, 0.9, 'the live ratio is kept')
  // The retired absolute threshold is never reintroduced by an Optuna payload.
  assert.ok(!('liquidityLowVolume' in overlay))
  assert.ok(!('liquidity_low_volume' in overlay))
  const skipped = merged.skippedFields.filter(f => f.reason === 'trading_config_owns_liquidity_ban').map(f => f.field).sort()
  assert.deepEqual(skipped, ['alphaFramework.riskOverlay.liquidityLowVolume', 'alphaFramework.riskOverlay.liquidityPoolMedianRatio',
    'alphaFramework.riskOverlay.liquidity_low_volume', 'alphaFramework.riskOverlay.liquidity_pool_median_ratio'])
  const field = JSON.parse(readFileSync(new URL('../../../config/kv/manifest.json', import.meta.url), 'utf8'))
    .keys['trading:config'].fields['alphaFramework.riskOverlay.liquidityPoolMedianRatio']
  assert.equal(field.optuna, false)
  assert.equal(field.owner, 'trading:config')
  assert.equal(field.default, LIQUIDITY_POOL_MEDIAN_RATIO_DEFAULT)
}
