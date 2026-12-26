import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { positionHaltedView } from './positionHaltedView'

test('positionHaltedView returns null for normal tradable holdings', () => {
  assert.equal(positionHaltedView(null), null)
  assert.equal(positionHaltedView({ halted: false, price_source: 'intraday' }), null)
  assert.equal(positionHaltedView({ price_source: 'eod' }), null)
})

test('positionHaltedView renders 停牌 badge and valuation date for halted holdings', () => {
  const view = positionHaltedView({
    halted: true,
    price_source: 'halted_last_close',
    halted_valuation_date: '2026-12-18',
    halted_start_date: '2026-12-21',
    halted_trading_days: 2,
  })
  assert.deepEqual(view, {
    halted: true,
    badgeLabel: '停牌',
    valuationLabel: '停牌估值 · 2026-12-18',
    valuationDate: '2026-12-18',
    startDate: '2026-12-21',
    tradingDays: 2,
  })
})

test('BotDashboard renders halted badge and valuation date using existing StatusBadge without adding new sections', () => {
  const dashboard = readFileSync(new URL('../pages/BotDashboard.tsx', import.meta.url), 'utf8')
  assert.match(dashboard, /positionHaltedView\(p\)/)
  assert.match(dashboard, /<StatusBadge tone="warn" title=\{haltedView\.valuationLabel\}>/)
  assert.match(dashboard, /haltedView\.valuationDate/)
})
