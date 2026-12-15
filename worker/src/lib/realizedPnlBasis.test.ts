import assert from 'node:assert/strict'
import test from 'node:test'
import {
  estimateSellOrderRealizedPnl,
  REALIZED_PNL_BASIS,
  REALIZED_PNL_FALLBACK_BASIS,
} from './paperOrderAccounting'
import {
  isLegacyRealizedPnlBasis,
  REALIZED_PNL_LEGACY_UNVERSIONED,
  sellOrderRealizedPnlBasis,
} from './realizedPnlBasis'

test('sellOrderRealizedPnlBasis Rule 1: returns explicit known basis values and classifies legacy accurately', () => {
  const v2Row = {
    price: 110,
    shares: 1000,
    commission: 157,
    tax: 330,
    note: JSON.stringify({
      entry_price: 100,
      cost_basis_per_share: 100.1425,
      realized_pnl: 9370,
      realized_pnl_basis: REALIZED_PNL_BASIS,
    }),
  }
  const v2Basis = sellOrderRealizedPnlBasis(v2Row)
  assert.equal(v2Basis, REALIZED_PNL_BASIS)
  assert.equal(isLegacyRealizedPnlBasis(v2Basis), false)

  const v1Row = {
    price: 110,
    shares: 1000,
    commission: 157,
    tax: 330,
    note: JSON.stringify({
      entry_price: 100,
      realized_pnl: 9513,
      realized_pnl_basis: REALIZED_PNL_FALLBACK_BASIS,
    }),
  }
  const v1Basis = sellOrderRealizedPnlBasis(v1Row)
  assert.equal(v1Basis, REALIZED_PNL_FALLBACK_BASIS)
  assert.equal(isLegacyRealizedPnlBasis(v1Basis), true)
})

test('sellOrderRealizedPnlBasis Rule 2: stored finite realized_pnl without basis -> legacy_unversioned', () => {
  const row = {
    price: 95,
    shares: 1000,
    commission: 135,
    tax: 285,
    note: JSON.stringify({ entry_price: 100, realized_pnl: -5420, realized_pnl_pct: -5.42 }),
  }
  const basis = sellOrderRealizedPnlBasis(row)
  assert.equal(basis, REALIZED_PNL_LEGACY_UNVERSIONED)
  assert.equal(isLegacyRealizedPnlBasis(basis), true)
  assert.equal(estimateSellOrderRealizedPnl(row), -5420)
})

test('sellOrderRealizedPnlBasis Rule 3: no stored realized_pnl with positive entry_price -> entry_price_sell_fees_v1', () => {
  const row = {
    price: 108,
    shares: 1000,
    commission: 154,
    tax: 324,
    note: JSON.stringify({ entry_price: 100, reason: 'stop_profit' }),
  }
  const basis = sellOrderRealizedPnlBasis(row)
  assert.equal(basis, REALIZED_PNL_FALLBACK_BASIS)
  assert.equal(isLegacyRealizedPnlBasis(basis), true)
  assert.notEqual(estimateSellOrderRealizedPnl(row), null)
})

test('sellOrderRealizedPnlBasis Rule 4: missing pnl and positive entry_price -> null, matching estimateSellOrderRealizedPnl', () => {
  const emptyRows = [
    { price: 100, shares: 1000, note: null },
    { price: 100, shares: 1000, note: '' },
    { price: 100, shares: 1000, note: 'plain text memo' },
    { price: 100, shares: 1000, note: JSON.stringify({ reason: 'manual' }) },
    { price: 100, shares: 1000, note: JSON.stringify({ entry_price: 0 }) },
    { price: 100, shares: 1000, note: JSON.stringify({ entry_price: -50 }) },
  ]
  for (const row of emptyRows) {
    assert.equal(estimateSellOrderRealizedPnl(row), null)
    const basis = sellOrderRealizedPnlBasis(row)
    assert.equal(basis, null)
    assert.equal(isLegacyRealizedPnlBasis(basis), true)
  }
})

test('sellOrderRealizedPnlBasis: unknown basis string warns and classifies as legacy_unversioned (never v2)', (t) => {
  const warnings: unknown[][] = []
  t.mock.method(console, 'warn', (...args: unknown[]) => { warnings.push(args) })
  const row = {
    price: 105,
    shares: 1000,
    note: JSON.stringify({ realized_pnl: 4000, realized_pnl_basis: 'experimental_future_v9' }),
  }
  const basis = sellOrderRealizedPnlBasis(row)
  assert.equal(basis, REALIZED_PNL_LEGACY_UNVERSIONED)
  assert.equal(isLegacyRealizedPnlBasis(basis), true)
  assert.equal(warnings.length, 1)
  assert.match(String(warnings[0][0]), /experimental_future_v9/)
})
