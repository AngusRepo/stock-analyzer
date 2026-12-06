import assert from 'node:assert/strict'
import { buildPortfolioDeRiskPlan } from './portfolioDeRisk'

const plan = buildPortfolioDeRiskPlan({
  totalPortfolio: 1_000_000,
  targetExposure: 0.45,
  holdings: [
    { symbol: 'STRONG', shares: 2000, price: 100, weakness: 5 },
    { symbol: 'WEAK', shares: 2000, price: 100, weakness: 80 },
    { symbol: 'MID', shares: 2000, price: 100, weakness: 30 },
    { symbol: 'OTHER', shares: 2000, price: 100, weakness: 10 },
  ],
  minTradeValue: 30_000,
})

assert.equal(plan.currentExposure, 0.8)
assert.equal(plan.required, true)
assert.deepEqual(plan.fullExitSymbols, ['WEAK'])
assert.deepEqual(plan.reductions, {WEAK:2000,MID:1500})
assert.equal(plan.projectedPositionsValue,450000)
assert(plan.projectedPositionsValue <= plan.targetPositionsValue)

const noChurn = buildPortfolioDeRiskPlan({
  totalPortfolio: 1_000_000,
  targetExposure: 0.68,
  holdings: [
    { symbol: 'A', shares: 3000, price: 100, weakness: 10 },
    { symbol: 'B', shares: 3000, price: 100, weakness: 20 },
  ],
  minTradeValue: 30_000,
})
assert.equal(noChurn.required, false)
assert.deepEqual(noChurn.fullExitSymbols, [])

const one = buildPortfolioDeRiskPlan({totalPortfolio:1e6,targetExposure:.2,
  holdings:[{symbol:'2327',shares:2500,price:100,weakness:1}],minTradeValue:30_000})
assert.deepEqual(one.reductions,{'2327':500})
assert.equal(one.projectedPositionsValue,200000)
const black = buildPortfolioDeRiskPlan({totalPortfolio:1e6,targetExposure:0,
  holdings:[{symbol:'2327',shares:193,price:627,weakness:1}],minTradeValue:30_000})
assert.deepEqual(black.reductions,{'2327':193})
assert.deepEqual(black.fullExitSymbols,['2327'])
const rounded = buildPortfolioDeRiskPlan({totalPortfolio:962772.63,targetExposure:.08,
  holdings:[{symbol:'2327',shares:193,price:627,weakness:1}],minTradeValue:30_000})
assert.deepEqual(rounded.reductions,{'2327':71})
assert(rounded.targetPositionsValue-rounded.projectedPositionsValue<627)

// A partial reduction below position.minPositionValue is not sold (Wei 11/30); the next weakest holding takes the
// excess instead, and a full exit is never held back by the minimum.
const small = buildPortfolioDeRiskPlan({totalPortfolio:1e6,targetExposure:.29,minTradeValue:30_000,
  holdings:[{symbol:'WEAK',shares:2000,price:100,weakness:9},{symbol:'MID',shares:1000,price:100,weakness:5}]})
assert.deepEqual(small.reductions,{},'an excess of 10,000 is below the 30,000 minimum: nothing is sold')
assert.equal(small.required,false)
const smallFull = buildPortfolioDeRiskPlan({totalPortfolio:1e6,targetExposure:.2,minTradeValue:30_000,
  holdings:[{symbol:'TINY',shares:100,price:100,weakness:9},{symbol:'BIG',shares:2000,price:100,weakness:1}]})
assert.deepEqual(smallFull.reductions,{TINY:100},'a full exit of a 10,000 holding still sells it')
assert.throws(()=>buildPortfolioDeRiskPlan({totalPortfolio:1e6,targetExposure:.2,minTradeValue:Number.NaN,holdings:[]}),
  /min_trade_value_invalid/)
