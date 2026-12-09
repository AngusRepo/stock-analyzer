import assert from 'node:assert/strict'
import test from 'node:test'
import { globalEventMetricText } from './globalEventContextView.ts'

test('globalEventMetricText hides percentage when global event context is not ready', () => {
  assert.equal(globalEventMetricText(0.05, false), '—')
  assert.equal(globalEventMetricText(0.874, false), '—')
  assert.equal(globalEventMetricText(null, false), '—')
})

test('globalEventMetricText handles null or non-finite values when ready', () => {
  assert.equal(globalEventMetricText(null, true), '—')
  assert.equal(globalEventMetricText(Number.NaN, true), '—')
  assert.equal(globalEventMetricText(Number.POSITIVE_INFINITY, true), '—')
})

test('globalEventMetricText formats rounded percentages when ready', () => {
  assert.equal(globalEventMetricText(0.05, true), '5%')
  assert.equal(globalEventMetricText(0.874, true), '87%')
  assert.equal(globalEventMetricText(0.875, true), '88%')
  assert.equal(globalEventMetricText(0, true), '0%')
})
