// Plan A (Wei 11/29): trading:config owns the extreme-vol admission gate's parameters, mirrors the
// ml-controller defaults (services/alpha_framework.py), and no longer carries the confidence gate.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DEFAULT_TRADING_CONFIG, mergeAlphaFrameworkConfig, validateTradingConfig } from './tradingConfig'

const defaults = DEFAULT_TRADING_CONFIG.alphaFramework.riskOverlay
assert.equal(defaults.extremeVolAdmissionConfidence, 0.95)
assert.equal(defaults.extremeVolAdmissionMinDays, 20)
assert.equal(defaults.extremeVolAdmissionMinRows, 60)
assert.equal(defaults.extremeVolAdmissionEwcBandwidth, 0.4)
assert.ok(!('extremeVolAdmissionHacLag' in defaults))
assert.deepEqual(defaults.extremeVolAdmissionQuantiles, [0, 0.5, 0.75, 0.9])
assert.ok(!('extremeVolSkipConfidenceMin' in defaults))
assert.deepEqual(validateTradingConfig(structuredClone(DEFAULT_TRADING_CONFIG)), [])

// The controller's defaults are the same numbers (one value, two runtimes).
const controller = readFileSync(new URL('../../../ml-controller/services/alpha_framework.py', import.meta.url), 'utf8')
for (const [snake, value] of [['confidence', '0.95'], ['min_days', '20'], ['min_rows', '60'], ['ewc_bandwidth', '0.4'],
  ['quantiles', '[0.0, 0.5, 0.75, 0.9]']])
  assert.ok(controller.includes(`"extreme_vol_admission_${snake}": ${value},`), snake)

// Both spellings merge; a legacy confidence field is ignored.
const merged = mergeAlphaFrameworkConfig({ riskOverlay: { extreme_vol_admission_min_days: 30,
  extremeVolAdmissionQuantiles: [0, 0.8], extremeVolSkipConfidenceMin: 0.7 } })
assert.equal(merged.riskOverlay.extremeVolAdmissionMinDays, 30)
assert.deepEqual(merged.riskOverlay.extremeVolAdmissionQuantiles, [0, 0.8])
assert.ok(!('extremeVolSkipConfidenceMin' in merged.riskOverlay))
const fresh = mergeAlphaFrameworkConfig({})
fresh.riskOverlay.extremeVolAdmissionQuantiles.push(0.95)
assert.deepEqual(DEFAULT_TRADING_CONFIG.alphaFramework.riskOverlay.extremeVolAdmissionQuantiles, [0, 0.5, 0.75, 0.9],
  'merged config never aliases the default array')

const invalid = (riskOverlay: Record<string, unknown>) => validateTradingConfig({
  ...structuredClone(DEFAULT_TRADING_CONFIG),
  alphaFramework: mergeAlphaFrameworkConfig({ riskOverlay }),
} as any).filter(e => e.includes('extremeVolAdmission'))
assert.equal(invalid({ extremeVolAdmissionConfidence: 0.5 }).length, 1)
assert.equal(invalid({ extremeVolAdmissionConfidence: 1 }).length, 1)
assert.equal(invalid({ extremeVolAdmissionMinDays: 1 }).length, 1)
assert.equal(invalid({ extremeVolAdmissionMinRows: 2.5 }).length, 1)
assert.equal(invalid({ extremeVolAdmissionEwcBandwidth: 0 }).length, 1)
assert.equal(invalid({ extremeVolAdmissionEwcBandwidth: 2.5 }).length, 1)
assert.equal(invalid({ extremeVolAdmissionMinDays: 10_001 }).length, 1)
assert.equal(invalid({ extremeVolAdmissionQuantiles: [0.5, 0.5] }).length, 1)
assert.equal(invalid({ extremeVolAdmissionQuantiles: [] }).length, 1)
assert.equal(invalid({ extremeVolAdmissionQuantiles: [0, 1] }).length, 1)
assert.deepEqual(invalid({ extremeVolAdmissionConfidence: 0.9, extremeVolAdmissionQuantiles: [0, 0.6] }), [])
