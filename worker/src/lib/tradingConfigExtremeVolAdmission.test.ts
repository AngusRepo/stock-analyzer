// Plan A (Wei 11/29): trading:config owns the extreme-vol admission gate's parameters, mirrors the
// ml-controller defaults (services/alpha_framework.py). Wei 11/30: the fields are optional (absent from
// the merged config unless trading:config sets them, so the live grant's config identity is unchanged);
// the retired extremeVolSkipConfidenceMin has no default and is carried, unread, only while trading:config stores it.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DEFAULT_TRADING_CONFIG, EXTREME_VOL_ADMISSION_DEFAULTS, mergeAlphaFrameworkConfig, validateTradingConfig } from './tradingConfig'
// #364 made the swing exit fields required in trading:config (no default).
import { withSwingExit } from './swingExitConfig.testSupport'

const defaults = DEFAULT_TRADING_CONFIG.alphaFramework.riskOverlay
for (const key of ['extremeVolAdmissionConfidence', 'extremeVolAdmissionMinDays', 'extremeVolAdmissionMinRows',
  'extremeVolAdmissionEwcBandwidth', 'extremeVolAdmissionQuantiles', 'extremeVolAdmissionHacLag'])
  assert.ok(!(key in defaults), key)
assert.equal(EXTREME_VOL_ADMISSION_DEFAULTS.extremeVolAdmissionConfidence, 0.95)
assert.equal(EXTREME_VOL_ADMISSION_DEFAULTS.extremeVolAdmissionMinDays, 20)
assert.equal(EXTREME_VOL_ADMISSION_DEFAULTS.extremeVolAdmissionMinRows, 60)
assert.equal(EXTREME_VOL_ADMISSION_DEFAULTS.extremeVolAdmissionEwcBandwidth, 0.4)
assert.deepEqual(EXTREME_VOL_ADMISSION_DEFAULTS.extremeVolAdmissionQuantiles, [0, 0.5, 0.75, 0.9])
assert.ok(!('extremeVolSkipConfidenceMin' in defaults))
assert.deepEqual(validateTradingConfig(withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG))), [])

// The controller's defaults are the same numbers (one value, two runtimes).
const controller = readFileSync(new URL('../../../ml-controller/services/alpha_framework.py', import.meta.url), 'utf8')
for (const [snake, value] of [['confidence', '0.95'], ['min_days', '20'], ['min_rows', '60'], ['ewc_bandwidth', '0.4'],
  ['quantiles', '[0.0, 0.5, 0.75, 0.9]']])
  assert.ok(controller.includes(`"extreme_vol_admission_${snake}": ${value},`), snake)

// Both spellings merge; unset fields stay absent (null is unset); the deprecated field is carried as stored.
const merged = mergeAlphaFrameworkConfig({ riskOverlay: { extreme_vol_admission_min_days: 30,
  extremeVolAdmissionQuantiles: [0, 0.8], extremeVolAdmissionConfidence: null, extremeVolSkipConfidenceMin: 0.6 } as any })
assert.equal(merged.riskOverlay.extremeVolAdmissionMinDays, 30)
assert.deepEqual(merged.riskOverlay.extremeVolAdmissionQuantiles, [0, 0.8])
for (const key of ['extremeVolAdmissionConfidence', 'extremeVolAdmissionMinRows', 'extremeVolAdmissionEwcBandwidth', 'extreme_vol_admission_min_days'])
  assert.ok(!(key in merged.riskOverlay), key)
assert.equal(merged.riskOverlay.extremeVolSkipConfidenceMin, 0.6)
const fresh = mergeAlphaFrameworkConfig({})
assert.ok(!('extremeVolAdmissionQuantiles' in fresh.riskOverlay))
assert.ok(!('extremeVolSkipConfidenceMin' in fresh.riskOverlay))
const stored = [0, 0.8]
mergeAlphaFrameworkConfig({ riskOverlay: { extremeVolAdmissionQuantiles: stored } }).riskOverlay.extremeVolAdmissionQuantiles!.push(0.95)
assert.deepEqual(stored, [0, 0.8], 'merged config never aliases the stored array')

const invalid = (riskOverlay: Record<string, unknown>) => validateTradingConfig({
  ...withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG)),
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
