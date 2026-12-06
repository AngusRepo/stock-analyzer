// Wei 12/07：P7 只縮新買，縮到最小下單額為止，不得變成停買. minPositionValue sizes the position: the entry sizer tops a
// budget that reaches it up past the share rounding (minOrderTopUpBudget), and an L4 daily-plan first entry in whole
// lots is held to its authorized total (entryMinPositionGate 'authorized_total').
import assert from 'node:assert/strict'
import { entryMinPositionGate, entrySizingLot, l4EntryTargetShares, minOrderTopUpBudget } from './paperEntryTasks'

const min = 30_000
const topUp = (budget: number, limitPrice: number, askPrice: number, headroom = Infinity) =>
  minOrderTopUpBudget({ budget, minPositionValue: min, limitPrice, askPrice, headroom })

// Whole-lot price 20 (limit 20.05): a 30k budget authorizes 1496 shares x 20.05 = 29,994.8, under the minimum; the
// top-up raises it to ceil(30000 / 20.05) = 1497 shares (30,014.85), one share past the minimum and no further.
{
  const budget = topUp(30_000, 20.05, 20)
  assert.ok(budget > 30_000 && budget - 30_000 < 20.05, String(budget))
  const first = entrySizingLot(budget, 20.05, null)
  assert.deepEqual(first, { shares: 1000, isOddLot: false }, 'the first order stays whole lots; the extra shares go to the odd-lot continuation')
  const authorized = l4EntryTargetShares({ orderShares: first.shares, grossBudget: budget, maxPrice: 20.05 })
  assert.equal(authorized, 1497)
  assert.ok(authorized * 20.05 >= min)
  assert.equal(entryMinPositionGate({ txValue: 1000 * 20, minPositionValue: min, authorizedL4Partial: false, l4TargetContinuation: false,
    l4DailyPlanFirstWholeLot: true, authorizedTotalValue: authorized * 20.05 }), 'authorized_total', 'the 20k first lot passes on the authorized total')
}
// Whole-lot price 20, budget 35k: no top-up (1745 shares already reach the minimum); the 20k first lot passes on the
// authorized total, the same gap that blocked every L4 target between 30k and two lots before.
{
  assert.equal(topUp(35_000, 20.05, 20), 35_000)
  const authorized = l4EntryTargetShares({ orderShares: 1000, grossBudget: 35_000, maxPrice: 20.05 })
  assert.equal(entryMinPositionGate({ txValue: 20_000, minPositionValue: min, authorizedL4Partial: false, l4TargetContinuation: false,
    l4DailyPlanFirstWholeLot: true, authorizedTotalValue: authorized * 20.05 }), 'authorized_total')
}
// The gate stays closed for everything else.
const gate = (over: Partial<Parameters<typeof entryMinPositionGate>[0]>) => entryMinPositionGate({ txValue: 20_000, minPositionValue: min,
  authorizedL4Partial: false, l4TargetContinuation: false, l4DailyPlanFirstWholeLot: true, authorizedTotalValue: 35_000, ...over })
assert.equal(gate({ l4DailyPlanFirstWholeLot: false }), 'below_min', 'a non-L4 (or odd-lot, or continuation-less) first order of 20k is still blocked')
assert.equal(gate({ authorizedTotalValue: 29_994.8 }), 'below_min', 'an authorized total under the minimum is still blocked')
assert.equal(gate({ txValue: 30_000 }), 'pass')
assert.equal(gate({ l4DailyPlanFirstWholeLot: false, authorizedL4Partial: true }), 'pass', 'the partial-fill allowance is unchanged')
assert.equal(gate({ l4DailyPlanFirstWholeLot: false, l4TargetContinuation: true }), 'pass', 'a continuation is unchanged')
// The top-up never passes the account room (cash, E, exposure groups, daily limit, maxSingleNamePct): the buy stays out.
assert.equal(topUp(30_000, 20.05, 20, 30_010), 30_000, 'room for 30,010 cannot hold 1497 shares x 20.05')
assert.equal(topUp(30_000, 20.05, 20, 0), 30_000, 'no room (cash spent or E full): unchanged, so the gate still blocks it')
// A budget under the minimum is E's or the plan's decision, never topped up.
assert.equal(topUp(29_999, 20.05, 20), 29_999)
// Odd-lot price 1500 (limit 1505): 19 shares x 1505 fit 30k, and fills print at or above the 1500 ask, so the top-up
// asks for ceil(30000 / 1500) = 20 shares: 30,100 reserved at the limit, a fill of at least 30,000.
{
  const budget = topUp(30_000, 1505, 1500)
  assert.equal(budget, 20 * 1505)
  const order = entrySizingLot(budget, 1505, null)
  assert.deepEqual(order, { shares: 20, isOddLot: true })
  assert.ok(order.shares * 1500 >= min, 'the odd-lot fill clears the unchanged txValue gate')
  assert.equal(topUp(30_000, 1505, 1500, 30_099), 30_000, 'one share over the room: no top-up, no buy')
  assert.equal(topUp(30_000, 1500, 1500), 30_000, 'an exact 20 x 1500 order needs no top-up')
}
// A share worth more than the room past the minimum (price 50,000: one share alone is over 30k): the budget buys no
// share, nothing is topped up, and the existing below-one-share path skips it.
assert.equal(topUp(30_000, 50_000, 50_000, 49_999), 30_000)
assert.equal(entrySizingLot(30_000, 50_000, null).shares, 0)
// Invalid inputs leave the budget as it is.
for (const [limit, ask] of [[0, 20], [20, 0], [20, 21], [Number.NaN, 20]] as const)
  assert.equal(topUp(30_000, limit, ask), 30_000, `limit ${limit} ask ${ask}`)
// share x limit never floors back to one share short.
for (let i = 0; i < 5_000; i++) {
  const limit = Math.round((10 + i * 0.37) * 100) / 100, ask = Math.round(limit * 0.99 * 100) / 100
  const budget = topUp(min, limit, ask)
  if (budget > min) {
    const lot = entrySizingLot(budget, limit, null)
    const total = lot.isOddLot ? lot.shares : l4EntryTargetShares({ orderShares: lot.shares, grossBudget: budget, maxPrice: limit })
    assert.ok(total * (lot.isOddLot ? ask : limit) >= min, `limit ${limit}: ${total}`)
  }
}

console.log('entry minimum order tests passed')
