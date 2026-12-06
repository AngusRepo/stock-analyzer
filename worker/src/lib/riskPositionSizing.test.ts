import assert from 'node:assert/strict'
import { riskNameCap } from './riskPositionSizing'
import { mergeNewBuyNameScale, mergeTotalExposure } from './riskChain'
import type { CircuitBreakerState } from './riskTypes'

// Single-name cap (Wei 12/06: 單檔上限＝maxSingleNamePct/greenTargetExposure × E，E 是唯一降風險 owner):
// min(maxSingleNamePct, min(1, maxSingleNamePct / green) x E); halt 0; P7 (new buys only) multiplies on top.
const near = (actual: number, expected: number, message: string) =>
  assert.ok(Math.abs(actual - expected) < 1e-12, `${message}: ${actual} != ${expected}`)
const cap = (E: unknown, extra: Partial<Parameters<typeof riskNameCap>[0]> = {}) =>
  riskNameCap({ configuredSingleNameCap: 0.25, greenTargetExposure: 0.95, totalExposure: E, halt: false, ...extra })
const share = 0.25 / 0.95
near(cap(0.95), 0.25, 'green E .95 keeps maxSingleNamePct')
near(cap(0.68), share * 0.68, 'yellow E .68')
assert.equal(cap(0.68).toFixed(3), '0.179')
assert.equal(cap(0.45).toFixed(3), '0.118', 'orange E .45')
assert.equal(cap(0.20).toFixed(3), '0.053', 'red E .20')
assert.equal(cap(0), 0, 'black E 0 admits no position')
near(cap(0.475), 0.125, 'green + P5 (E .95 x .5) halves the cap')
near(cap(1), 0.25, 'an E above green never lifts the cap over maxSingleNamePct')
assert.equal(cap(0.95, { halt: true }), 0, 'halt closes new buying')
// The ceiling: never above maxSingleNamePct, never above NAV.
near(cap(0.95, { configuredSingleNameCap: 1.4 }), 0.95, 'a cap above NAV clips to 1; share 1 leaves E')
near(cap(0.5, { greenTargetExposure: 0.2 }), 0.25, 'a green below the cap gives share 1 and the ceiling holds')
// Fail closed: invalid or non-positive inputs.
for (const bad of [0, -0.25, Number.NaN, undefined, null, 'x'])
  assert.equal(cap(0.95, { configuredSingleNameCap: bad }), 0, `invalid maxSingleNamePct fails closed: ${String(bad)}`)
for (const bad of [0, -0.95, Number.NaN, Infinity, undefined, null, 'x'])
  assert.equal(cap(0.95, { greenTargetExposure: bad }), 0, `invalid greenTargetExposure fails closed: ${String(bad)}`)
for (const bad of [-0.2, Number.NaN, Infinity, undefined, null, 'x'])
  assert.equal(cap(bad), 0, `invalid E fails closed: ${String(bad)}`)
// P7 (new buys only): the new-buy sizers pass riskChain newBuyNameScale; it multiplies on the E share.
near(cap(0.95, { newBuyScale: 0.3 }), 0.075, 'P7 alone: 0.25 x 0.3')
near(cap(0.20, { newBuyScale: 0.3 }), share * 0.20 * 0.3, 'red x P7')
assert.equal(cap(0.20, { newBuyScale: 0.3, halt: true }), 0, 'halt still closes new buying under P7')
near(cap(0.45, { newBuyScale: 1.5 }), share * 0.45, 'a scale never raises the cap')
for (const bad of [0, Number.NaN, null, 'x'])
  assert.equal(cap(0.95, { newBuyScale: bad }), 0, `invalid new-buy scale fails closed: ${String(bad)}`)

const layer = (maxPositionPct: number, halt = false): CircuitBreakerState =>
  ({ halt, maxPositionPct, buyConfThreshold: 0.6, sellConfThreshold: 0.6 })

// Total exposure E: market level target x the strictest account scale; P3/P4 never enter it.
const close = (actual: number | null, expected: number, message: string) => assert.ok(actual !== null && Math.abs(actual - expected) < 1e-12, `${message}: ${actual}`)
close(mergeTotalExposure(0.45, [['P3', layer(0.04)], ['P4', layer(0.02)]], 0.08).exposure, 0.45,
  'P3/P4 weakness is already in the level target')
close(mergeTotalExposure(0.45, [['P5', layer(0.04)], ['P6', layer(0.024)]], 0.08).exposure, 0.135,
  'the strictest account layer (P6 RED 0.3) scales E; layers take the minimum, not the product')
close(mergeTotalExposure(0.2, [['P1', layer(0.016)]], 0.08).exposure, 0.04, 'P1 drawdown floor 0.2 reaches E')
// Wei 11/30 "先拿掉 P7，重播後再加": a P7 trigger leaves E where the other layers put it.
const withP7 = mergeTotalExposure(0.2, [['P1', layer(0.016)], ['P7', layer(0.008)]], 0.08)
close(withP7.exposure, 0.04, 'P7 never reaches E')
assert.deepEqual(Object.keys(withP7.inputs), ['P1'])
close(mergeTotalExposure(0.45, [['P7', layer(0)]], 0.08).exposure, 0.45, 'even a P7 at zero leaves E at the market target')
const halted = mergeTotalExposure(0.45, [['P5', layer(0, true)], ['P6', layer(0.056)]], 0.08)
close(halted.exposure, 0.315, 'a fail-closed halt states no scale: it stops buys, it does not zero the de-risk target')
assert.deepEqual(Object.keys(halted.inputs), ['P6'])
// B1: the P1 drawdown halt is the floor of its own scale, so a deeper drawdown never raises E.
const p1Halt = mergeTotalExposure(0.2, [['P1', { ...layer(0, true), haltExposureScale: 0.2 }]], 0.08)
close(p1Halt.exposure, 0.04, 'P1 halt keeps E at target x mddMultFloor')
assert.deepEqual(p1Halt.inputs, { P1: 0.2 })
assert.equal(mergeTotalExposure(null, [['P5', layer(0.04)]], 0.08).exposure, null, 'no market target, no E')
assert.equal(mergeTotalExposure(0.45, [['P6', layer(0.2)]], 0.08).scale, 1, 'a layer cannot raise E above the market target')
assert.throws(() => mergeTotalExposure(0.45, [], 0), /risk_exposure_gauge_baseline_invalid/)
// New-buy scale: only P7, on the circuit gauge; other layers and a halting P7 (halt already closes buys) stay out.
assert.equal(mergeNewBuyNameScale([['P5', layer(0.04)], ['P6', layer(0.024)]], 0.08), 1)
assert.ok(Math.abs(mergeNewBuyNameScale([['P7', layer(0.024)], ['P5', layer(0.04)]], 0.08) - 0.3) < 1e-12)
assert.equal(mergeNewBuyNameScale([['P7', layer(0, true)]], 0.08), 1)
assert.throws(() => mergeNewBuyNameScale([['P7', layer(Number.NaN)]], 0.08), /risk_new_buy_scale_invalid:P7/)

console.log('risk position sizing tests passed')
