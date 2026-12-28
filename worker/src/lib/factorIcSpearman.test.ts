import { readFileSync } from 'node:fs'
import test from 'node:test'
import assert from 'node:assert/strict'

import { spearmanCorr } from './marketScreener'
import { ranks, spearmanRankCorrelation } from './strategyEvidenceMetrics'

test('B4 spearmanCorr uses tie-aware average ranks and Pearson on ranks', () => {
  const x = [1, 1, 2, 3]
  const y = [1, 2, 3, 4]

  // Hand calculation:
  // ranks(x) = [0.5, 0.5, 2, 3], mean = 1.5, centered = [-1, -1, 0.5, 1.5], sumSq = 4.5
  // ranks(y) = [0, 1, 2, 3],     mean = 1.5, centered = [-1.5, -0.5, 0.5, 1.5], sumSq = 5.0
  // dot = (-1)(-1.5) + (-1)(-0.5) + (0.5)(0.5) + (1.5)(1.5) = 4.5
  // rho = 4.5 / sqrt(4.5 * 5.0) = 3 / sqrt(10) ≈ 0.9486832980505138
  const expected = 3 / Math.sqrt(10)

  assert.deepEqual(ranks(x), [0.5, 0.5, 2, 3])
  assert.deepEqual(ranks(y), [0, 1, 2, 3])

  const actual = spearmanCorr(x, y)
  assert.ok(actual !== null)
  assert.ok(Math.abs(actual - expected) < 1e-12, `expected ${expected}, got ${actual}`)
  assert.equal(actual, spearmanRankCorrelation(x, y))

  // Must NOT equal naive non-tie-aware rankArray (1.0) or no-tie 1 - 6*sumD2/(n(n^2-1)) (0.95)
  assert.ok(Math.abs(actual - 1.0) > 1e-3)
  assert.ok(Math.abs(actual - 0.95) > 1e-3)
})

test('B4 spearmanCorr drops non-finite pairs before ranking', () => {
  const expected = 3 / Math.sqrt(10)
  const actual = spearmanCorr(
    [1, Number.NaN, 1, Number.POSITIVE_INFINITY, 2, 3, 99],
    [1, 100, 2, 200, 3, 4, Number.NEGATIVE_INFINITY],
  )
  assert.ok(actual !== null)
  assert.ok(Math.abs(actual - expected) < 1e-12, `expected ${expected}, got ${actual}`)
})

test('B4 spearmanCorr returns null on constant, mismatched, or too-small finite inputs', () => {
  assert.equal(spearmanCorr([1, 1, 1, 1, 1], [1, 2, 3, 4, 5]), null)
  assert.equal(spearmanCorr([1, 2, 3], [1, 2]), null)
  assert.equal(spearmanCorr([1, 2], [1, 2]), null)
  assert.equal(spearmanCorr([1, 2, 3, Number.NaN, Number.NaN], [1, 2, 3, 4, 5], 5), null)
})

test('B4 calcFactorIC delegates to shared tie-aware Spearman implementation', () => {
  const source = readFileSync('src/lib/marketScreener.ts', 'utf8')
  const start = source.indexOf('export async function calcFactorIC')
  assert.ok(start >= 0)
  const block = source.slice(start)
  assert.ok(!block.includes('function rankArray'), 'legacy non-tie-aware rankArray must be removed')
  assert.ok(!block.includes('6 * sumD2'), 'no-tie Spearman shortcut formula must be removed')
  assert.ok(block.includes('spearmanCorr('), 'calcFactorIC must call shared spearmanCorr')
})
