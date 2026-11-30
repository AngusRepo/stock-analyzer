import assert from 'node:assert/strict'
import { riskNameCap } from './riskPositionSizing'
import { mergeNewBuyNameScale, mergeTotalExposure } from './riskChain'
import type { CircuitBreakerState } from './riskTypes'

// Single-name cap: the fixed risk_config owner, never converted from the circuit gauge (merge A, Wei 11/30).
assert.equal(riskNameCap(0.25, false), 0.25, 'healthy state keeps maxSingleNamePct')
assert.equal(riskNameCap(0.25, true), 0, 'halt closes new buying')
assert.equal(riskNameCap(0, false), 0, 'a fail-closed (0) KV owner admits no position')
assert.equal(riskNameCap(Number.NaN, false), 0, 'an invalid owner fails closed')
assert.equal(riskNameCap(1.4, false), 1, 'the cap never exceeds NAV')
// P7 (new buys only): the new-buy sizers pass riskChain newBuyNameScale; an invalid scale fails closed.
assert.ok(Math.abs(riskNameCap(0.25, false, 0.3) - 0.075) < 1e-12, 'P7 keeps its pre-merge-A strength: cap x 0.3')
assert.equal(riskNameCap(0.25, false, 1.5), 0.25, 'a scale never raises the cap')
assert.equal(riskNameCap(0.25, false, Number.NaN), 0, 'an invalid new-buy scale fails closed')
assert.equal(riskNameCap(0.25, true, 0.3), 0, 'halt still closes new buying')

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
