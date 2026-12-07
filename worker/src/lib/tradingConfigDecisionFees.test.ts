// L4-COST-0371 (Wei 12/2): L4 decides on the rebated commission once trading:config.fees.commissionDiscountFactor
// is written (the policy-chain fees link, activate_l4_policy prepare-fees); Paper fills keep the full rate.
// The field is optional and has no code default: absent is the full commission, so deploying this code changes no
// decision and the live grant's config identity is unchanged (same pattern as 6ed5029c). ml-controller
// tests/test_l4_decision_cost_consistency.py checks the round trip equals r33_ensemble.round_trip_cost exactly.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { DEFAULT_TRADING_CONFIG, decisionFees, getTradingConfig, invalidateConfigCache, validateTradingConfig } from './tradingConfig'
import { calcCommission } from './paperTradeMath'
import { withSwingExit } from './swingExitConfig.testSupport'

const fees = DEFAULT_TRADING_CONFIG.fees
assert.ok(!('commissionDiscountFactor' in fees), 'the default config carries no factor')

// Absent (or null) is the full commission: the decision costs before the fees link.
const gross = decisionFees(fees)
assert.deepEqual(gross, { buy_cost: .001425, sell_cost: .001425 + .003 })
assert.deepEqual(decisionFees({ ...fees, commissionDiscountFactor: null } as any), gross, 'null is absent')
assert.deepEqual(decisionFees({ ...fees, commissionDiscountFactor: 1 }), gross)

// The fees link's 0.25: buy = commission x factor, sell = buy + tax; round trip 0.37125% at the prod fees.
const net = decisionFees({ ...fees, commissionDiscountFactor: .25 })
assert.equal(net.buy_cost, .001425 * .25)
assert.equal(net.sell_cost, .001425 * .25 + .003)
assert.ok(Math.abs(net.buy_cost + net.sell_cost - .0037125) < 1e-15)
for (const bad of [0, -.25, 1.5, Number.NaN, Number.POSITIVE_INFINITY, '0.25', true])
  assert.throws(() => decisionFees({ ...fees, commissionDiscountFactor: bad as any }), /fees_commission_discount_factor_invalid/)

// Validation: absent or null passes, a stored value must be in (0, 1].
const valid = withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG))
assert.deepEqual(validateTradingConfig(valid), [])
assert.deepEqual(validateTradingConfig({ ...valid, fees: { ...fees, commissionDiscountFactor: .25 } }), [])
for (const bad of [0, 1.01, Number.NaN, '0.25'])
  assert.ok(validateTradingConfig({ ...valid, fees: { ...fees, commissionDiscountFactor: bad as any } })
    .includes('fees.commissionDiscountFactor must be above 0 and at most 1'), String(bad))

// The merged config carries the factor only when KV stores one.
test('merged config has commissionDiscountFactor only when KV sets it', async () => {
  for (const [stored, expected] of [[{ commission: .001425, tax: .003 }, fees],
    [{ commission: .001425, tax: .003, commissionDiscountFactor: .25 }, { ...fees, commissionDiscountFactor: .25 }]] as const) {
    const kv = { get: async () => withSwingExit<{ fees: object; position: object; exit?: unknown }>({ fees: { ...stored }, position: { maxPositions: 5 } }) } as any
    invalidateConfigCache()
    const merged = await getTradingConfig(kv, { bypassCache: true })
    assert.deepEqual(merged.fees, expected)
  }
  invalidateConfigCache()
})

// Paper fills are charged the full commission whatever the decision factor (FEE-REBATE credits the rebate later).
for (const [value, shares] of [[100_000, 1000], [9_800, 100], [1_234_567, 3456]] as const) {
  const full = calcCommission(value, DEFAULT_TRADING_CONFIG, shares)
  assert.equal(calcCommission(value, { ...DEFAULT_TRADING_CONFIG, fees: { ...fees, commissionDiscountFactor: .25 } }, shares), full)
  assert.equal(calcCommission(value, { ...DEFAULT_TRADING_CONFIG, fees: { ...fees, commissionDiscountFactor: 1 } }, shares), full)
}
assert.equal(calcCommission(100_000, DEFAULT_TRADING_CONFIG, 1000), 142)   // floor(100000 x 0.1425%)
assert.equal(calcCommission(9_800, DEFAULT_TRADING_CONFIG, 100), 13)       // odd lot, NT$1 minimum

// The fees link writes FEE_TERMS.discount_factor (prepare-fees refuses any other value).
const strategyAb = readFileSync(new URL('../../../ml-controller/services/strategy_ab.py', import.meta.url), 'utf8')
assert.ok(strategyAb.includes(`FEE_TERMS = {'discount_factor':.25,`))

// The L4 account context sends the decision fees (not the charged rate) to the allocator.
const account = readFileSync(new URL('./l4AccountContext.ts', import.meta.url), 'utf8')
assert.ok(account.includes('fees:decisionFees(cfg.fees)'))
