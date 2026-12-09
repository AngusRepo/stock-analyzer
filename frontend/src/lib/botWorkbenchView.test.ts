import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  buildRealizedPnlHistogram,
  computeCapitalWaterline,
  computePositionPriceRuler,
  groupSplitOrderFills,
  parseIntradayGateBuckets,
} from './botWorkbenchView'

test('computeCapitalWaterline splits position value, cash, and signed unsettled settlement cleanly', () => {
  const positive = computeCapitalWaterline({
    positionValue: 300_000,
    cash: 600_000,
    netUnsettledSettlement: 100_000,
    totalAssets: 1_000_000,
  })
  assert.equal(positive.hasData, true)
  assert.equal(positive.segments.length, 3)
  assert.equal(positive.segments[0].pct, 30)
  assert.equal(positive.segments[1].pct, 60)
  assert.equal(positive.segments[2].label, '未交割應收')
  assert.equal(positive.segments[2].pct, 10)

  const payable = computeCapitalWaterline({
    positionValue: 400_000,
    cash: 500_000,
    netUnsettledSettlement: -100_000,
    totalAssets: 800_000,
  })
  assert.equal(payable.totalBasis, 800_000)
  assert.equal(payable.segments[0].pct, 50)
  assert.equal(payable.segments[1].label, '淨可用現金')
  assert.equal(payable.segments[1].amount, 400_000)
  assert.equal(payable.segments[1].pct, 50)
  assert.equal(payable.segments[2].label, '未交割待付')
  assert.equal(payable.segments[2].signedAmount, -100_000)
  assert.equal(payable.segments[2].pct, 0)

  const empty = computeCapitalWaterline({
    positionValue: 0,
    cash: 0,
    netUnsettledSettlement: 0,
    totalAssets: null,
  })
  assert.equal(empty.hasData, false)
})

test('computePositionPriceRuler normalizes stop/entry/current/target without fabricating missing bounds', () => {
  const full = computePositionPriceRuler({ stop: 90, entry: 100, current: 105, target: 120 })
  assert.ok(full)
  assert.ok(full.stopPct! < full.entryPct)
  assert.ok(full.entryPct < full.currentPct)
  assert.ok(full.currentPct < full.targetPct!)
  assert.ok(Math.abs((full.distToStopPct ?? 0) - ((105 - 90) / 105) * 100) < 1e-6)
  assert.ok(Math.abs((full.distToTargetPct ?? 0) - ((120 - 105) / 105) * 100) < 1e-6)

  const noBounds = computePositionPriceRuler({ stop: null, entry: 100, current: 105, target: null })
  assert.equal(noBounds, null)
})

test('groupSplitOrderFills aggregates split partial fills into 1 collapsible row while keeping single fills untouched', () => {
  const orders = [
    { id: 106, symbol: '2543', name: '皇昌', side: 'buy', shares: 2, price: 80.1, created_at: '2026-12-03 01:16:05' },
    { id: 105, symbol: '2543', name: '皇昌', side: 'buy', shares: 44, price: 80.1, created_at: '2026-12-03 01:16:05' },
    { id: 104, symbol: '2543', name: '皇昌', side: 'buy', shares: 2000, price: 80.2, created_at: '2026-12-03 01:16:02' },
    { id: 103, symbol: '2603', name: '長榮', side: 'buy', shares: 1000, price: 215.0, created_at: '2026-12-02 01:20:00' },
    { id: 102, symbol: '3017', name: '奇鋐', side: 'sell', shares: 500, price: 652.0, created_at: '2026-11-28 02:10:00' },
  ]

  const grouped = groupSplitOrderFills(orders)
  assert.equal(grouped.length, 3)

  const split = grouped[0]
  assert.equal(split.isGrouped, true)
  assert.equal(split.fillCount, 3)
  assert.equal(split.totalShares, 2046)
  assert.ok(Math.abs(split.weightedAvgPrice - (2 * 80.1 + 44 * 80.1 + 2000 * 80.2) / 2046) < 1e-6)
  assert.equal(split.children.length, 3)

  assert.equal(grouped[1].isGrouped, false)
  assert.equal(grouped[1].symbol, '2603')
  assert.equal(grouped[2].isGrouped, false)
  assert.equal(grouped[2].symbol, '3017')
})

test('buildRealizedPnlHistogram bins real closed sell trades and returns empty when none exist', () => {
  const empty = buildRealizedPnlHistogram([{ side: 'buy', shares: 1000, price: 100 }])
  assert.equal(empty.totalClosed, 0)
  assert.equal(empty.winRatePct, null)
  assert.equal(empty.profitFactor, null)

  const hist = buildRealizedPnlHistogram([
    { side: 'sell', shares: 1000, price: 92, realized_pnl: -8000, realized_pnl_pct: -8.0 },
    { side: 'sell', shares: 1000, price: 96, realized_pnl: -4000, realized_pnl_pct: -4.0 },
    { side: 'sell', shares: 1000, price: 102, realized_pnl: 2000, realized_pnl_pct: 2.0 },
    { side: 'sell', shares: 1000, price: 105, realized_pnl: 5000, realized_pnl_pct: 5.0 },
    { side: 'sell', shares: 1000, price: 109, realized_pnl: 9000, realized_pnl_pct: 9.0 },
  ])
  assert.equal(hist.totalClosed, 5)
  assert.equal(hist.winCount, 3)
  assert.equal(hist.lossCount, 2)
  assert.equal(hist.winRatePct, 60)
  assert.ok(Math.abs((hist.profitFactor ?? 0) - 16000 / 12000) < 1e-6)
  assert.deepEqual(hist.bins.map((b) => b.count), [1, 1, 0, 1, 1, 1])
})

test('parseIntradayGateBuckets gracefully returns empty array when Worker returns aggregates only', () => {
  assert.deepEqual(parseIntradayGateBuckets({ total_events: 100, rows: [] }), [])
  const parsed = parseIntradayGateBuckets({
    intraday_buckets: [
      { label: '09:15', filled: 1, deferred: 10, blocked: 2, skipped: 0 },
      { label: '09:30', filled: 0, deferred: 8, blocked: 1, skipped: 1 },
    ],
  })
  assert.equal(parsed.length, 2)
  assert.equal(parsed[0].label, '09:15')
  assert.equal(parsed[0].deferred, 10)
})
