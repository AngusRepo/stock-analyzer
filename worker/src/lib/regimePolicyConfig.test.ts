// REGIME-STRATEGY (Wei 2026-12-02): trading:config.regimePolicy owns the per-strategy L1 regime scope, the L1
// veto hysteresis N and the five-slot regime exposure tilt. Absent block = the values the code carried before
// the move, so the merged config (and every checksum over it) is unchanged until trading:config sets it.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import {
  DEFAULT_L1_VETO_CONFIRM_SESSIONS,
  DEFAULT_REGIME_EXPOSURE_ADJUSTMENT,
  L1_VETO_CONFIRM_MAX_SESSIONS,
  applyRegimePolicyToSpecs,
  l1VetoConfirmSessions,
  readRegimePolicy,
  validateRegimePolicy,
} from './regimePolicyConfig'
import { confirmL1VetoRegime, L1_VETO_HISTORY_SESSIONS } from './l1RegimeVeto'
import { REGIME_CONFIRMATION_LOOKBACK_SESSIONS } from './marketRiskRuntime'
import { DEFAULT_TRADING_CONFIG, buildChampionTradingConfig, mergeAlphaFrameworkConfig, validateTradingConfig } from './tradingConfig'
import { inferFiveSlotTargetExposureFromContext } from './fiveSlotCapitalAllocator'
import { DEFAULT_STRATEGY_SPECS } from './strategySpec'
import { buildStrategyCandidatePools } from './strategyCandidatePool'
import { COMPOSITE_OPTUNA_CONFIG_SOURCES, mergeCompositeOptunaCandidate } from './optunaConfigMerge'
import { withSwingExit } from './swingExitConfig.testSupport'

// Absent by default: the merged config carries no regimePolicy key.
assert.ok(!('regimePolicy' in DEFAULT_TRADING_CONFIG))
const champion = buildChampionTradingConfig(withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG)) as any)
assert.ok(!('regimePolicy' in champion))
assert.deepEqual(validateTradingConfig(champion), [])
const policy = {
  strategySupportedRegimes: { trend_quality_breakout_fused_v1: ['bull', 'sideways', 'volatile', 'bear'] },
  l1VetoConfirmSessions: 3,
  exposureAdjustment: { bull: 0, sideways: 0, volatile: 0, bear: 0 },
}
const withPolicy = buildChampionTradingConfig({ ...withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG)), regimePolicy: policy } as any)
assert.deepEqual(withPolicy.regimePolicy, policy)
assert.deepEqual(validateTradingConfig(withPolicy), [])

// Validation.
assert.deepEqual(validateRegimePolicy(undefined), [])
assert.deepEqual(validateRegimePolicy({}), [])
for (const bad of [
  null, [], 'x',
  { other: 1 },
  { strategySupportedRegimes: [] },
  { strategySupportedRegimes: { a: [] } },
  { strategySupportedRegimes: { a: ['bull', 'bull'] } },
  { strategySupportedRegimes: { a: ['bull_market'] } },
  { l1VetoConfirmSessions: 0 },
  { l1VetoConfirmSessions: 2.5 },
  { l1VetoConfirmSessions: L1_VETO_CONFIRM_MAX_SESSIONS + 1 },
  { l1VetoConfirmSessions: '3' },
  { exposureAdjustment: { bull: 0.04, sideways: 0, volatile: 0 } },
  { exposureAdjustment: { bull: 0.6, sideways: 0, volatile: 0, bear: 0 } },
  { exposureAdjustment: { bull: Number.NaN, sideways: 0, volatile: 0, bear: 0 } },
  { exposureAdjustment: { bull: 0, sideways: 0, volatile: 0, bear: 0, unknown: 0 } },
]) assert.equal(validateRegimePolicy(bad).length > 0, true, JSON.stringify(bad))
assert.equal(validateTradingConfig({ ...champion, regimePolicy: { l1VetoConfirmSessions: 0 } } as any)
  .filter(e => e.startsWith('regimePolicy')).length, 1)
assert.equal(L1_VETO_CONFIRM_MAX_SESSIONS, REGIME_CONFIRMATION_LOOKBACK_SESSIONS)
assert.ok(L1_VETO_HISTORY_SESSIONS >= L1_VETO_CONFIRM_MAX_SESSIONS)

// Supported regimes: the same array when trading:config sets none; listed ids only otherwise.
const specs = DEFAULT_STRATEGY_SPECS.slice(0, 3)
assert.equal(applyRegimePolicyToSpecs(specs, undefined), specs)
assert.equal(applyRegimePolicyToSpecs(specs, {}), specs)
assert.equal(applyRegimePolicyToSpecs(specs, { strategySupportedRegimes: {} }), specs)
const overridden = applyRegimePolicyToSpecs(specs, { strategySupportedRegimes: { [specs[0].id]: ['bear'] } })
assert.deepEqual(overridden[0].supportedRegimes, ['bear'])
assert.equal(overridden[1], specs[1])
assert.notDeepEqual(specs[0].supportedRegimes, ['bear'], 'the source spec is not mutated')

// The override reaches the L1 hard veto.
{
  const spec = { ...DEFAULT_STRATEGY_SPECS[0], status: 'active' as const, promotionStatus: 'production' as const,
    supportedRegimes: ['bull' as const] }
  const candidate = { symbol: '2330', name: 'TSMC', current_price: 20, market_segment: 'LISTED', eligible_for_ml: true, raw_signals: { close: 20 } }
  const pool = (s: typeof spec[]) => buildStrategyCandidatePools([candidate] as any, s, { regime: 'bear', strategyWeights: { [spec.id]: 1 } })[0]
  assert.equal(pool([spec]).status, 'out_of_regime')
  const kv = applyRegimePolicyToSpecs([spec], { strategySupportedRegimes: { [spec.id]: ['bull', 'bear'] } })
  assert.notEqual(pool(kv).status, 'out_of_regime')
  assert.deepEqual(pool(kv).regime_scope, ['bull', 'bear'])
}

// Hysteresis: N=1 is today's family; N>1 switches after N consecutive sessions; a gap neither confirms nor resets.
assert.equal(DEFAULT_L1_VETO_CONFIRM_SESSIONS, 1)
assert.equal(l1VetoConfirmSessions(undefined), 1)
assert.equal(l1VetoConfirmSessions({ l1VetoConfirmSessions: 5 }), 5)
assert.equal(confirmL1VetoRegime('bear', ['bull', 'bull', 'bull'], 1), 'bear')
assert.equal(confirmL1VetoRegime(null, ['bull'], 1), null)
assert.equal(confirmL1VetoRegime('bear', ['sideways', 'sideways', 'sideways', 'bear'], 3), 'sideways')
assert.equal(confirmL1VetoRegime('bear', ['sideways', 'sideways', 'sideways', 'bear', 'bear'], 3), 'bear')
assert.equal(confirmL1VetoRegime('bear', ['sideways', 'sideways', 'sideways', 'bear', null, 'bear'], 3), 'bear')
assert.equal(confirmL1VetoRegime('bull', ['bear', 'bear', 'bull', 'bull'], 3), 'bull')
assert.equal(confirmL1VetoRegime('bull', ['bear', 'bear', 'bear', 'bull', 'volatile', 'bull'], 3), 'bear')
assert.equal(confirmL1VetoRegime('volatile', null, 3), 'volatile', 'no history: today')
assert.equal(confirmL1VetoRegime('volatile', [], 3), 'volatile')

// Five-slot exposure: no table = the pre-move constants, bit for bit; a table replaces them.
const families = ['bull', 'sideways', 'volatile', 'bear', 'unknown', null]
for (const regimeFamily of families) {
  for (const riskScore of [0, 12.5, 34, 58, 83]) {
    for (const marketOutlookUpsidePct of [null, 0.2, 4]) {
      const base = { marketRiskLevel: 'yellow', riskScore, marketOutlookUpsidePct, regimeFamily }
      assert.equal(
        inferFiveSlotTargetExposureFromContext(base),
        inferFiveSlotTargetExposureFromContext({ ...base, regimeExposureAdjustment: { ...DEFAULT_REGIME_EXPOSURE_ADJUSTMENT } }),
      )
      assert.equal(
        inferFiveSlotTargetExposureFromContext({ ...base, regimeExposureAdjustment: { bull: 0, sideways: 0, volatile: 0, bear: 0 } }),
        inferFiveSlotTargetExposureFromContext({ ...base, regimeFamily: null }),
      )
    }
  }
}
assert.deepEqual({ ...DEFAULT_REGIME_EXPOSURE_ADJUSTMENT }, { bull: 0.04, sideways: -0.01, volatile: -0.04, bear: -0.06 })
assert.equal(inferFiveSlotTargetExposureFromContext({ marketRiskLevel: 'yellow', riskScore: 34, regimeFamily: 'bull' }), 0.688)

// Optuna never writes the block: every composite source keeps the stored regimePolicy.
{
  const current = { ...structuredClone(DEFAULT_TRADING_CONFIG), regimePolicy: structuredClone(policy) } as any
  const hostile = { regimePolicy: { l1VetoConfirmSessions: 9 }, l1VetoConfirmSessions: 9, exposureAdjustment: { bull: 0.5 } }
  const sources = Object.fromEntries(COMPOSITE_OPTUNA_CONFIG_SOURCES.map(source => [source, hostile]))
  const merged = mergeCompositeOptunaCandidate(current, sources, mergeAlphaFrameworkConfig)
  assert.deepEqual(merged.config.regimePolicy, policy)
  assert.ok(!merged.updatedFields.some(field => field.startsWith('regimePolicy')))
}

// The KV reader used by post-market evidence: absent block or key = null; invalid block fails.
test('readRegimePolicy', async () => {
  const kv = (value: unknown) => ({ get: async (key: string) => (key === 'trading:config' ? value : null) }) as any
  assert.equal(await readRegimePolicy(undefined), null)
  assert.equal(await readRegimePolicy(kv(null)), null)
  assert.equal(await readRegimePolicy(kv({ fees: {} })), null)
  assert.deepEqual(await readRegimePolicy(kv({ regimePolicy: policy })), policy)
  await assert.rejects(readRegimePolicy(kv({ regimePolicy: { l1VetoConfirmSessions: 0 } })), /trading_config_regime_policy_invalid/)
})

// Manifest: the three fields are trading:config-owned, hand-changed, defaults equal to the code.
{
  const fields = JSON.parse(readFileSync(new URL('../../../config/kv/manifest.json', import.meta.url), 'utf8'))
    .keys['trading:config'].fields
  const supported = fields['regimePolicy.strategySupportedRegimes']
  const sessions = fields['regimePolicy.l1VetoConfirmSessions']
  const exposure = fields['regimePolicy.exposureAdjustment']
  for (const field of [supported, sessions, exposure]) {
    assert.equal(field.owner, 'trading:config')
    assert.equal(field.optuna, false)
    assert.equal(field.optional, true)
  }
  assert.equal(sessions.default, DEFAULT_L1_VETO_CONFIRM_SESSIONS)
  assert.deepEqual(exposure.default, { ...DEFAULT_REGIME_EXPOSURE_ADJUSTMENT })
}

console.log('regimePolicyConfig: OK')
