// NEW-H1f stage 1: the allocator parameters have one owner each and no code default fills them.
import assert from 'node:assert/strict'
import { test } from 'node:test'
import { DEFAULT_TRADING_CONFIG, buildChampionTradingConfig, validateTradingConfig } from './tradingConfig'
import { buildFiveSlotCapitalPlan } from './fiveSlotCapitalAllocator'

const V2_OWNED = ['alphaStrength', 'riskAversion', 'turnoverPenalty', 'l2Penalty'] as const
const KNOBS = { risk_aversion: 2, alpha_strength: 1, turnover_penalty: 0, l2_penalty: 0 }

function raw(): any {
  const cfg = structuredClone(DEFAULT_TRADING_CONFIG) as any
  cfg.position.maxPositions = 5
  return cfg
}

const v2 = (constraints: Record<string, unknown>) => ({ policy_schema: 'l4-distribution-policy-v2', scope: 'paper',
  artifact: {}, constraints: { return_history_lookback_sessions: 252, cost_objective: 'entry_round_trip_v1', ...constraints },
  opb: { schema_version: 'l4-opb-relative-arms-v2', enabled: true, reward_window_observations: 60,
    reward_half_life_observations: 20, arms: [{ id: 'base' }] } })
const policyErrors = (cfg: any) => validateTradingConfig(cfg).filter(error => /allocator-owned|policy_schema/.test(error))

test('the allocation copies of v2-owned knobs are read back only while raw KV holds them', () => {
  assert.ok(V2_OWNED.every(key => !(key in DEFAULT_TRADING_CONFIG.alphaFramework.allocation)))
  const kept = raw()
  Object.assign(kept.alphaFramework.allocation, { alphaStrength: 1, risk_aversion: 2, turnoverPenalty: 0, l2Penalty: 0 })
  const merged = buildChampionTradingConfig(kept)
  assert.deepEqual(V2_OWNED.map(key => merged.alphaFramework.allocation[key]), [1, 2, 0, 0])
  const removed = buildChampionTradingConfig(raw())
  assert.ok(V2_OWNED.every(key => !(key in removed.alphaFramework.allocation)), 'no default refills a removed key')
  assert.equal(removed.alphaFramework.allocation.controller, DEFAULT_TRADING_CONFIG.alphaFramework.allocation.controller)
  assert.deepEqual(validateTradingConfig(removed).filter(error => /allocation\.(alphaStrength|riskAversion|turnoverPenalty|l2Penalty)/.test(error)), [])
  // A copy still in KV keeps its old range check until stage 2 forbids it.
  const bad = raw()
  bad.alphaFramework.allocation.riskAversion = -1
  assert.ok(validateTradingConfig(buildChampionTradingConfig(bad)).includes('alphaFramework.allocation.riskAversion must be 0-100'))
})

test('position.maxPositions has no default: missing or invalid fails validation', () => {
  assert.deepEqual(validateTradingConfig(buildChampionTradingConfig(raw())).filter(e => e.startsWith('position.maxPositions')), [])
  for (const value of [undefined, 0, 2.5, '5', null]) {
    const cfg = raw()
    if (value === undefined) delete cfg.position.maxPositions
    else cfg.position.maxPositions = value
    const merged = buildChampionTradingConfig(cfg)
    if (value === undefined) assert.equal(merged.position.maxPositions, undefined)
    assert.ok(validateTradingConfig(merged).includes(
      'position.maxPositions must be a positive integer (trading:config owns it; no default)'), String(value))
  }
})

test('policy v1 is retired and v2 owns every objective knob', () => {
  const cfg = buildChampionTradingConfig(raw()) as any
  cfg.l4Distribution = v2(KNOBS)
  assert.deepEqual(policyErrors(cfg), [])
  for (const key of Object.keys(KNOBS)) {
    const missing = buildChampionTradingConfig(raw()) as any
    missing.l4Distribution = v2({ ...KNOBS, [key]: undefined })
    assert.match(policyErrors(missing).join(), /allocator-owned/, key)
  }
  const v1 = buildChampionTradingConfig(raw()) as any
  v1.l4Distribution = { scope: 'paper', artifact: {}, constraints: { exposure_cap: .8, name_cap: .25, min_weight: .03, max_positions: 5 } }
  assert.match(policyErrors(v1).join(), /policy_schema must be l4-distribution-policy-v2 \(v1 is retired\)/)
})

test('the five-slot preview takes the validated count and never a default', () => {
  const input = (maxPositions: unknown) => ({ account: { cash: 1e6, totalPortfolio: 1e6 } as any, marketRiskLevel: 'green',
    config: { maxPositions, maxPctOfPortfolio: .25, maxPctOfCash: .3, dailyBuyLimit: 8e5, minPositionValue: 30000 } as any,
    holdings: [], candidates: [] })
  for (const bad of [undefined, 0, 2.5]) assert.throws(() => buildFiveSlotCapitalPlan(input(bad)), /five_slot_max_positions_invalid/)
  assert.doesNotThrow(() => buildFiveSlotCapitalPlan(input(5)))
})
