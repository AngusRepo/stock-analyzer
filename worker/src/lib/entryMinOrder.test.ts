// Wei 12/07：P7 只縮新買，縮到最小下單額為止，不得變成停買. minPositionValue sizes the position: the entry sizer tops a
// budget that reaches it up past the share rounding (minOrderTopUpBudget), and an L4 daily-plan first entry in whole
// lots is held to its authorized total (entryMinPositionGate 'authorized_total').
import assert from 'node:assert/strict'
import test from 'node:test'
import { readFileSync } from 'node:fs'
import { entryContinuationLot, entryMinPositionGate, entrySizingLot, l4EntryTargetShares, minOrderTopUpBudget } from './paperEntryTasks'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { readL4EntryContinuation, type L4EntryAuthorization } from './l4EntryContinuation'
import { l4TargetExecutionDecision, type L4PortfolioPlan } from './l4PortfolioPlan'
import { sealDailyReview } from './paperDailyPlan'
import { riskNameCap } from './riskPositionSizing'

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

const planId = 'a'.repeat(64)
const l4Plan = (groups?: NonNullable<L4PortfolioPlan['constraints']['exposure_groups']>, weight = .125): L4PortfolioPlan => ({
  schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', account_id: 1, signal_date: '2026-10-13', plan_id: planId, parent_plan_id: null,
  policy_identity: 'b'.repeat(64), model_checksum: 'c'.repeat(64), nav_at_decision: 1_000_000,
  account_anchor: { order_watermark: 0, cash: 1e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
  weights: { '2327': weight }, targets: { '2327': { weight, current_weight: 0, locked: false, expected_return_gross: .03 } },
  constraints: { exposure_cap: .45, name_cap: .125, min_weight: .03, max_positions: 5, ...(groups ? { exposure_groups: groups } : {}) },
  proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
  opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' } })

// minOrderHeadroom: the decision's account room without the plan's name target, capped at maxSingleNamePct.
{
  const base = { plan: l4Plan(), symbol: '2327', holdings: [], nav: 1_000_000, cash: 800_000, dailyRemaining: 800_000, riskExposureCap: .45,
    nameCap: .03, maxPositions: 5, hardVeto: false, feeRate: .001425, minCommission: 20, hardNameCap: .25 }
  const room = (over: Partial<typeof base> & { plan?: L4PortfolioPlan }) => l4TargetExecutionDecision({ ...base, ...over } as any).minOrderHeadroom
  assert.equal(room({}), 250_000, 'maxSingleNamePct x NAV binds')
  assert.equal(room({ riskExposureCap: .1 }), 100_000, 'E room binds')
  assert.equal(room({ holdings: [{ symbol: '9999', shares: 1000, avgCost: 60, lastPrice: 60 }] as any, riskExposureCap: .1 }), 40_000, 'E room net of holdings')
  assert.equal(room({ dailyRemaining: 31_000 }), 31_000, 'daily limit binds')
  assert.ok(Math.abs(room({ cash: 40_000 })! - 40_000 / 1.001425) < 1e-6, 'cash after the commission rate binds')
  assert.equal(room({ cash: 100, feeRate: 0 }), 80, 'cash after the minimum commission binds')
  assert.equal(room({ plan: l4Plan({ g: { symbols: ['2327'], cap: .2, effective_cap: .2, locked_inherited_weight: 0 } }), riskExposureCap: .45 }), 200_000,
    'an exposure group binds')
  assert.equal(room({ hardVeto: true }), 0, 'a blocked decision has no room')
  assert.equal(room({ riskExposureCap: 0 }), 0, 'E 0 blocks')
  for (const bad of [Number.NaN, -0.1]) assert.equal(room({ hardNameCap: bad }), 0, `invalid hardNameCap: ${bad}`)
  assert.equal(l4TargetExecutionDecision({ ...base, hardNameCap: undefined } as any).minOrderHeadroom, undefined, 'omitted without a hard cap')
}

// Review 12/07: the whole-lot top-up raises the authorization over the plan target; a minimum-order authorization
// (its total at most one share over minPositionValue) owns its continuation, so the position reaches the minimum.
// Both ways a budget lands in [30k, rounded under 30k): the P7 floor (RED E .2 x P7 .3 at 1M NAV, plan target 30k)
// and an ordinary plan target of 30,010 without P7.
const cases = [
  { name: 'P7 floor', weight: .125, nameCap: riskNameCap({ configuredSingleNameCap: .25, greenTargetExposure: .95, totalExposure: .2, halt: false,
    newBuyScale: .3, newBuyMinValue: { minPositionValue: min, nav: 1_000_000 } }) },
  { name: 'plan target 30,010', weight: .03001, nameCap: .25 },
]
for (const c0 of cases) test(`${c0.name} + whole-lot top-up: the minimum-order continuation completes the position at or over minPositionValue`, async () => {
  const day = '2026-10-14', f = l4NativeFixture()
  f.ports.nowMs = Date.parse(`${day}T11:20:20+08:00`)
  try {
    f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
    const nav = 1_000_000, plan = l4Plan(undefined, c0.weight)
    plan.execution_review = await sealDailyReview({ plan, tradeDate: day, contextHash: 'd'.repeat(64), nowMs: Date.parse(`${day}T08:00:00+08:00`), restrictions: [] })
    const base = { plan, symbol: '2327', nav, cash: 8e5, dailyRemaining: 8e5, riskExposureCap: .45, nameCap: c0.nameCap, maxPositions: 5, hardVeto: false,
      feeRate: .001425, minCommission: 20, hardNameCap: .25, minPositionValue: min }
    const d0 = l4TargetExecutionDecision({ ...base, holdings: [], continuation: null })
    assert.equal(d0.action, 'buy')
    const limit = 20.05
    assert.ok(d0.budgetCap >= min && Math.floor(d0.budgetCap / limit) * limit < min, `budget ${d0.budgetCap} rounds under the minimum`)
    const budget = minOrderTopUpBudget({ budget: d0.budgetCap, minPositionValue: min, limitPrice: limit, askPrice: 20, headroom: d0.minOrderHeadroom! })
    const first = entrySizingLot(budget, limit, null)
    const requested = l4EntryTargetShares({ orderShares: first.shares, grossBudget: budget, maxPrice: limit })
    assert.deepEqual([first.shares, requested], [1000, 1497])
    assert.ok(requested * limit >= min && requested * limit < min + limit, 'a minimum-order authorization: at most one share over the minimum')
    const auth: L4EntryAuthorization = { schema: 'l4-entry-authorization-v1', id: `${planId}:${plan.execution_review.checksum}:${day}:2327`,
      planId, review: plan.execution_review.checksum, tradeDate: day, symbol: '2327', requestedShares: requested, maxPrice: limit, grossBudget: budget,
      expiresAtMs: Date.parse(`${day}T11:21:00+08:00`) }
    f.sqls.paper.prepare(`INSERT INTO paper_orders (account_id,symbol,side,shares,price,total_cost,note,created_at) VALUES(1,'2327','buy',?,?,?,?,'2026-10-14 03:20:00')`)
      .run(first.shares, limit, first.shares * limit, JSON.stringify({ l4_plan_id: planId, entry_authorization: auth, paper_child_terminal: true }))
    const c = (await withPaperExecutionScope(f.ports, () => readL4EntryContinuation(f.env, day, '2327', planId, plan.execution_review!.checksum))).result!
    const decide = (over: Record<string, unknown>, holdings: any[]) =>
      withPaperExecutionScope(f.ports, async () => l4TargetExecutionDecision({ ...base, ...over, holdings, continuation: c } as any)).then(r => r.result)
    for (const last of [limit, 20]) {
      const holdings = [{ symbol: '2327', shares: 1000, avgCost: limit, lastPrice: last }]
      const d1 = await decide({}, holdings)
      assert.ok(d1.budgetCap <= budget - 1000 * limit + 1e-9, 'never past what the authorization left')
      const lot = entryContinuationLot(d1.budgetCap, limit, c.remainingShares, 8e5, () => 20)
      assert.equal(lot.shares, 497, `last ${last}`)
      // The position reaches the minimum at the limit price, the measure the authorization and the gate use.
      assert.ok((1000 + lot.shares) * limit >= min, `final ${(1000 + lot.shares)} shares`)
      // Without the minimum-order reading the plan target cuts the remainder one share short at last 20.05.
      const targetBound = await decide({ minPositionValue: undefined }, holdings)
      assert.equal(entryContinuationLot(targetBound.budgetCap, limit, c.remainingShares, 8e5, () => 20).shares, last === limit ? 496 : 497)
      // Cash still bounds the continuation.
      assert.ok((await decide({ cash: 5_000 }, holdings)).budgetCap <= 5_000)
    }
  } finally { f.close() }
})

console.log('entry minimum order tests passed')
