import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import {
  buildSellOrderNote,
  estimateSellOrderRealizedPnl,
  REALIZED_PNL_BASIS,
  REALIZED_PNL_FALLBACK_BASIS,
} from './paperOrderAccounting'
import { REALIZED_PNL_LEGACY_UNVERSIONED } from './realizedPnlBasis'

const AUTH_HEADER = { Authorization: 'Bearer fixture-only' }

function insertOrder(
  sqlite: any,
  row: {
    id: number
    symbol: string
    name: string
    side: 'buy' | 'sell'
    shares: number
    price: number
    commission: number
    tax: number
    note: string | null
    created_at: string
  },
) {
  const totalCost = row.side === 'buy'
    ? row.price * row.shares + row.commission
    : row.price * row.shares - row.commission - row.tax
  sqlite.prepare(`
    INSERT INTO paper_orders(id, account_id, symbol, name, side, shares, price, total_cost, commission, tax, note, created_at)
    VALUES(?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `).run(
    row.id,
    row.symbol,
    row.name,
    row.side,
    row.shares,
    row.price,
    totalCost,
    row.commission,
    row.tax,
    row.note,
    row.created_at,
  )
}

test('GET /orders, /realized, /journal label legacy vs v2 basis without altering realized PnL totals', async () => {
  const { paper } = await import('../routes/paper')
  const f = l4NativeFixture()
  f.env.STOCKVISION_AUTH_TOKEN = 'fixture-only'

  try {
    // 1. entry_price-only sell (id 15, pre-realized_pnl storage)
    const entryOnlySell = {
      id: 15,
      symbol: '2330',
      name: '台積電',
      side: 'sell' as const,
      shares: 100,
      price: 110,
      commission: 16,
      tax: 33,
      note: JSON.stringify({ entry_price: 100, reason: 'take_profit', days_held: 4 }),
      created_at: '2026-04-17 01:30:00',
    }
    // 2. legacy_unversioned sell (id 118, stored realized_pnl without realized_pnl_basis)
    const unversionedSell = {
      id: 118,
      symbol: '2206',
      name: '三陽工業',
      side: 'sell' as const,
      shares: 500,
      price: 70,
      commission: 50,
      tax: 105,
      note: JSON.stringify({ entry_price: 72, realized_pnl: -1155, realized_pnl_pct: -3.21, days_held: 6 }),
      created_at: '2026-12-01 01:14:12',
    }
    // 3. current v2 sell (id 126, position_vwap_net_v2)
    const v2Note = buildSellOrderNote(
      { reason: 'model_rotation', days_held: 3 },
      { entryPrice: 100, costBasisPerShare: 100.15, exitPrice: 105, shares: 1000, commission: 150, tax: 315 },
    )
    const v2Sell = {
      id: 126,
      symbol: '9958',
      name: '世紀鋼',
      side: 'sell' as const,
      shares: 1000,
      price: 105,
      commission: 150,
      tax: 315,
      note: v2Note,
      created_at: '2026-12-04 01:02:00',
    }

    insertOrder(f.sqls.paper, {
      id: 14, symbol: '2330', name: '台積電', side: 'buy', shares: 100, price: 100,
      commission: 14, tax: 0, note: JSON.stringify({ reason: 'entry' }), created_at: '2026-04-13 01:00:00',
    })
    insertOrder(f.sqls.paper, entryOnlySell)
    insertOrder(f.sqls.paper, {
      id: 117, symbol: '2206', name: '三陽工業', side: 'buy', shares: 500, price: 72,
      commission: 51, tax: 0, note: JSON.stringify({ reason: 'entry' }), created_at: '2026-11-25 01:00:00',
    })
    insertOrder(f.sqls.paper, unversionedSell)
    insertOrder(f.sqls.paper, {
      id: 125, symbol: '9958', name: '世紀鋼', side: 'buy', shares: 1000, price: 100,
      commission: 150, tax: 0, note: JSON.stringify({ reason: 'entry' }), created_at: '2026-12-01 01:00:00',
    })
    insertOrder(f.sqls.paper, v2Sell)

    const expectedEntryOnlyPnl = estimateSellOrderRealizedPnl(entryOnlySell)!
    const expectedUnversionedPnl = estimateSellOrderRealizedPnl(unversionedSell)!
    const expectedV2Pnl = estimateSellOrderRealizedPnl(v2Sell)!
    const expectedTotalPnl = expectedEntryOnlyPnl + expectedUnversionedPnl + expectedV2Pnl

    // GET /api/paper/orders
    const ordersRes = await paper.request('/orders?limit=20', { headers: AUTH_HEADER }, f.env)
    assert.equal(ordersRes.status, 200)
    const ordersBody = await ordersRes.json() as any
    const byId = new Map<number, any>(ordersBody.orders.map((o: any) => [Number(o.id), o]))
    assert.equal(byId.get(126).realized_pnl_basis, REALIZED_PNL_BASIS)
    assert.equal(byId.get(126).realized_pnl_legacy, false)
    assert.equal(byId.get(126).realized_pnl, expectedV2Pnl)

    assert.equal(byId.get(118).realized_pnl_basis, REALIZED_PNL_LEGACY_UNVERSIONED)
    assert.equal(byId.get(118).realized_pnl_legacy, true)
    assert.equal(byId.get(118).realized_pnl, expectedUnversionedPnl)

    assert.equal(byId.get(15).realized_pnl_basis, REALIZED_PNL_FALLBACK_BASIS)
    assert.equal(byId.get(15).realized_pnl_legacy, true)
    assert.equal(byId.get(15).realized_pnl, expectedEntryOnlyPnl)

    assert.equal('realized_pnl_legacy' in byId.get(125), false, 'buy orders remain untouched')

    // GET /api/paper/realized
    const realizedRes = await paper.request('/realized', { headers: AUTH_HEADER }, f.env)
    assert.equal(realizedRes.status, 200)
    const realizedBody = await realizedRes.json() as any
    assert.equal(realizedBody.totalRealizedPnl, expectedTotalPnl)
    assert.equal(realizedBody.tradeCount, 3)
    assert.deepEqual(realizedBody.basisBreakdown[REALIZED_PNL_BASIS], { count: 1, pnl: expectedV2Pnl })
    assert.deepEqual(realizedBody.basisBreakdown.legacy, {
      count: 2,
      pnl: expectedEntryOnlyPnl + expectedUnversionedPnl,
      lastOrderId: 118,
      lastAt: '2026-12-01 01:14:12',
    })
    assert.deepEqual(realizedBody.legacyByBasis, {
      [REALIZED_PNL_LEGACY_UNVERSIONED]: { count: 1, pnl: expectedUnversionedPnl },
      [REALIZED_PNL_FALLBACK_BASIS]: { count: 1, pnl: expectedEntryOnlyPnl },
    })
    assert.equal(
      realizedBody.legacyBasisNote,
      'id≤118 的賣單以首筆成交價計成本、未含買進手續費（未回填）',
    )

    // GET /api/paper/journal
    const journalRes = await paper.request('/journal', { headers: AUTH_HEADER }, f.env)
    assert.equal(journalRes.status, 200)
    const journalBody = await journalRes.json() as any
    assert.equal(journalBody.metrics.totalTrades, 3)
    assert.equal(journalBody.metrics.legacyBasisTrades, 2)
    assert.equal(journalBody.metrics.currentBasisTrades, 1)
    assert.equal(
      journalBody.metrics.legacyBasisTrades + journalBody.metrics.currentBasisTrades,
      journalBody.metrics.totalTrades,
    )
  } finally {
    f.close()
  }
})

test('GET /journal counts FIFO-fallback sells as legacyBasisTrades and /realized emits null legacyBasisNote when all v2', async () => {
  const { paper } = await import('../routes/paper')
  const f = l4NativeFixture()
  f.env.STOCKVISION_AUTH_TOKEN = 'fixture-only'

  try {
    // Only v2 sell first -> legacy.count === 0, legacyBasisNote === null
    insertOrder(f.sqls.paper, {
      id: 200, symbol: '2330', name: '台積電', side: 'buy', shares: 100, price: 1000,
      commission: 142, tax: 0, note: null, created_at: '2026-12-05 01:00:00',
    })
    insertOrder(f.sqls.paper, {
      id: 201, symbol: '2330', name: '台積電', side: 'sell', shares: 100, price: 1050,
      commission: 150, tax: 315,
      note: buildSellOrderNote(
        { reason: 'take_profit', days_held: 2 },
        { entryPrice: 1000, costBasisPerShare: 1001.42, exitPrice: 1050, shares: 100, commission: 150, tax: 315 },
      ),
      created_at: '2026-12-07 01:00:00',
    })

    const v2OnlyRealized = await (await paper.request('/realized', { headers: AUTH_HEADER }, f.env)).json() as any
    assert.equal(v2OnlyRealized.basisBreakdown.legacy.count, 0)
    assert.equal(v2OnlyRealized.basisBreakdown.legacy.lastOrderId, null)
    assert.equal(v2OnlyRealized.legacyBasisNote, null)

    // Add a sell with no realized_pnl and no entry_price -> hits FIFO fallback branch in /journal
    insertOrder(f.sqls.paper, {
      id: 10, symbol: '2317', name: '鴻海', side: 'buy', shares: 100, price: 200,
      commission: 28, tax: 0, note: null, created_at: '2026-03-20 01:00:00',
    })
    insertOrder(f.sqls.paper, {
      id: 11, symbol: '2317', name: '鴻海', side: 'sell', shares: 100, price: 210,
      commission: 30, tax: 63, note: JSON.stringify({ reason: 'manual' }), created_at: '2026-03-25 01:00:00',
    })

    const journalBody = await (await paper.request('/journal', { headers: AUTH_HEADER }, f.env)).json() as any
    assert.equal(journalBody.metrics.totalTrades, 2)
    assert.equal(journalBody.metrics.currentBasisTrades, 1)
    assert.equal(journalBody.metrics.legacyBasisTrades, 1)
  } finally {
    f.close()
  }
})
