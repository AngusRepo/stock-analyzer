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

// Wei 12/07：P7 只縮新買，縮到最小下單額為止，不得變成停買. Prod 12/07: maxSingleNamePct .25, green .95, P7 .3,
// NAV ~949k, minPositionValue 30,000.
{
  const nav = 949_000, min = 30_000
  const floor = { newBuyMinValue: { minPositionValue: min, nav } }
  const red = cap(0.20, { newBuyScale: 0.3, ...floor })
  assert.ok(share * 0.20 * 0.3 * nav < min, 'red x P7 alone is ~15.0k, under the minimum')
  assert.ok(red * nav >= min && red * nav < min + 1e-6, `red x P7 floors at the minimum order: ${red * nav}`)
  assert.ok(red <= cap(0.20), 'the floor never lifts the cap over the cap without P7')
  const orange = cap(0.45, { newBuyScale: 0.3, ...floor })
  near(orange, share * 0.45 * 0.3, 'orange x P7 (~33.7k) is over the minimum and stays as P7 puts it')
  assert.equal(Math.round(orange * nav), 33_714)
  near(cap(0.95, floor), 0.25, 'green without P7: the floor is not read')
  near(cap(0.95, { newBuyScale: 1, ...floor }), 0.25, 'P7 not fired: unchanged')
  assert.equal(cap(0.20, { newBuyScale: 0.3, halt: true, ...floor }), 0, 'halt stays 0')
  assert.equal(cap(0, { newBuyScale: 0.3, ...floor }), 0, 'E 0 stays 0')
  // Wei 12/11 (board#602): E .10 x NAV (~94.9k) >= 30k while raw cap (~25.0k) < 30k -> raise to 30k/NAV (fewer names),
  // and P7 floors at the same 30k/NAV without mutual amplification; when E x NAV < 30k (E .02 -> ~19.0k), return 0.
  const thin = cap(0.10, { newBuyScale: 0.3, ...floor })
  assert.ok(cap(0.10) * nav < min, 'E .10 raw share*E*NAV is ~25.0k, under the minimum')
  assert.ok(thin * nav >= min && thin * nav < min + 1e-6, `E .10 x P7 floors at 30k/NAV: ${thin * nav}`)
  assert.equal(cap(0.10, floor), thin, 'E .10 without/with P7 give the exact same 30k/NAV (no mutual amplification)')
  assert.equal(cap(0.02, floor), 0, 'E .02 (~19.0k < 30k): cannot afford one name -> 0')
  assert.equal(cap(0.02, { newBuyScale: 0.3, ...floor }), 0, 'E .02 + P7: stays 0')
  for (const bad of [{ minPositionValue: 0, nav }, { minPositionValue: min, nav: 0 }, { minPositionValue: Number.NaN, nav },
    { minPositionValue: min, nav: null }])
    near(cap(0.20, { newBuyScale: 0.3, newBuyMinValue: bad }), share * 0.20 * 0.3, `invalid floor inputs leave P7 as is: ${JSON.stringify(bad)}`)
  // share x NAV must reach the minimum exactly, never a rounding step under it.
  for (let i = 0; i < 20_000; i++) {
    const n = 300_000 + i * 97.31
    const c = cap(0.20, { newBuyScale: 0.3, newBuyMinValue: { minPositionValue: min, nav: n } })
    if (cap(0.20) * n >= min && cap(0.20, { newBuyScale: 0.3 }) * n < min) assert.ok(c * n >= min, `NAV ${n}: ${c * n}`)
  }
}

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
