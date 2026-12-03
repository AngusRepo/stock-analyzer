import {
  buildSellOrderNote,
  calcRealizedPnlSnapshot,
  estimateSellOrderRealizedPnl,
  REALIZED_PNL_BASIS,
  REALIZED_PNL_FALLBACK_BASIS,
  summarizeSellOrderLosses,
} from './paperOrderAccounting'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const snapshot = calcRealizedPnlSnapshot({
  entryPrice: 100,
  costBasisPerShare: 100.1425,
  exitPrice: 110,
  shares: 1000,
  commission: 156,
  tax: 330,
})

assert(snapshot.gross_pnl === 9858, 'gross pnl should be sell value minus the fee-inclusive cost basis')
assert(snapshot.realized_pnl === 9372, 'realized pnl should subtract sell commission and tax')
assert(snapshot.realized_pnl_pct === 9.36, 'realized pnl pct should use the fee-inclusive cost basis')
assert(snapshot.realized_pnl_basis === REALIZED_PNL_BASIS, 'snapshot should carry the v2 basis marker')

const fallback = calcRealizedPnlSnapshot({ entryPrice: 100, costBasisPerShare: null, exitPrice: 110, shares: 1000, commission: 20, tax: 330 })
assert(fallback.realized_pnl === 9650 && fallback.realized_pnl_basis === REALIZED_PNL_FALLBACK_BASIS,
  'a missing avg_cost should fall back to the entry price and say so')

// Prod 2072 (paper_orders 104-112 buys on 2026-11-27, 114 sell on 2026-11-30): eight odd-lot
// fills, first fill 75.8, price VWAP 75.42; the old note said -937 / -2.54%.
const buys2072: Array<[number, number, number]> = [
  [100, 75.8, 10], [13, 75.6, 1], [15, 75.6, 1], [15, 75.6, 1], [2, 75.6, 1], [20, 75.3, 2], [306, 75.3, 32], [15, 75, 1],
]
let shares2072 = 0
let avg2072 = 0
for (const [shares, price, commission] of buys2072) {
  // Same running average the buy paths write to paper_positions.avg_cost.
  avg2072 = (shares2072 * avg2072 + price * shares + commission) / (shares2072 + shares)
  shares2072 += shares
}
assert(shares2072 === 486, '2072 fixture should hold 486 shares')
const sell2072 = calcRealizedPnlSnapshot({ entryPrice: 75.8, costBasisPerShare: avg2072, exitPrice: 74.2, shares: 486, commission: 51, tax: 108 })
assert(sell2072.realized_pnl === -802, `2072 realized pnl should be -802, got ${sell2072.realized_pnl}`)
assert(sell2072.realized_pnl_pct === -2.18, `2072 realized pct should be -2.18, got ${sell2072.realized_pnl_pct}`)
assert(sell2072.cost_basis === 36703.8, `2072 cost basis should equal the buy orders total_cost, got ${sell2072.cost_basis}`)
assert(sell2072.entry_price === 75.8, 'entry_price stays the first fill for display')

// Prod 2206 (113 buy 938 sh on 2026-11-27, 115-118 sells on 2026-12-01): four child sells.
// Old notes said -2.79 / -2.79 / -3.25 / -3.24 against the first fill without the buy commission.
const avg2206 = 59250.4 / 938
const children2206 = [
  { exitPrice: 61.583333333333336, shares: 60, commission: 5, tax: 11 },
  { exitPrice: 61.583333333333336, shares: 60, commission: 5, tax: 11 },
  { exitPrice: 61.296, shares: 750, commission: 65, tax: 138 },
  { exitPrice: 61.3, shares: 68, commission: 5, tax: 13 },
].map(child => calcRealizedPnlSnapshot({ entryPrice: 63.0771855010661, costBasisPerShare: avg2206, ...child }))
assert(children2206.map(c => c.realized_pnl).join() === '-111,-111,-1606,-145', `2206 child pnl: ${children2206.map(c => c.realized_pnl)}`)
assert(children2206.map(c => c.realized_pnl_pct).join() === '-2.93,-2.93,-3.39,-3.37', `2206 child pct: ${children2206.map(c => c.realized_pnl_pct)}`)
const positionPnl = children2206.reduce((sum, c) => sum + c.realized_pnl, 0)
const positionCost = children2206.reduce((sum, c) => sum + c.cost_basis, 0)
assert(Math.abs(positionCost - 59250.4) < 0.05, 'child cost bases should sum to the position cost')
assert(positionPnl === -1973, 'child sells should sum to the position-level net pnl')
assert(Math.round(positionPnl / positionCost * 10000) / 100 === -3.33, 'position-level pct should be -3.33')

const note = buildSellOrderNote(
  { reason: 'stop-loss', entry_date: '2026-04-27' },
  { entryPrice: 50, costBasisPerShare: 50.07, exitPrice: 47, shares: 1000, commission: 66, tax: 141 },
)
const parsedNote = JSON.parse(note)
assert(parsedNote.realized_pnl_basis === REALIZED_PNL_BASIS && parsedNote.cost_basis_per_share === 50.07, 'note should carry basis marker and cost')
assert(estimateSellOrderRealizedPnl({ price: 47, shares: 1000, commission: 66, tax: 141, note }) === -3277, 'estimated pnl should prefer note metadata')

const summary = summarizeSellOrderLosses([
  { price: 47, shares: 1000, commission: 66, tax: 141, note },
  { price: 110, shares: 1000, commission: 20, tax: 330, note: JSON.stringify({ entry_price: 100 }) },
  { price: 10, shares: 1000, note: 'legacy text without entry price' },
])
assert(summary.losses === 1, 'loss summary should count negative realized pnl')
assert(summary.total === 2, 'loss summary should ignore rows without recoverable entry price')

// A trade that only clears the price move is a loss once the buy commission is in the basis.
const breakEven = calcRealizedPnlSnapshot({ entryPrice: 100, costBasisPerShare: 100.142, exitPrice: 100.5, shares: 1000, commission: 143, tax: 302 })
assert(breakEven.realized_pnl < 0, 'buy commission must be able to turn a thin price gain into a net loss')
