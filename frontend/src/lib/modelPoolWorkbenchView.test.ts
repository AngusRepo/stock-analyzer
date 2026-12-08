import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  buildCpcvComparisonGeometry,
  shouldCollapseLiveIc,
  withRefreshTimeout,
} from './modelPoolWorkbenchView'

test('shouldCollapseLiveIc collapses only when both sample count and weekly series are empty', () => {
  assert.equal(shouldCollapseLiveIc(0, [null, null, null]), true)
  assert.equal(shouldCollapseLiveIc(null, []), true)
  assert.equal(shouldCollapseLiveIc(undefined, [null]), true)
  assert.equal(shouldCollapseLiveIc(12, [null, null]), false)
  assert.equal(shouldCollapseLiveIc(0, [null, 0.03, null]), false)
  assert.equal(shouldCollapseLiveIc(5, [0.02, -0.01]), false)
})

test('buildCpcvComparisonGeometry computes multi-model polylines, zero line, and fold counts dynamically', () => {
  const geom = buildCpcvComparisonGeometry([
    { id: 'LightGBM', foldIcs: [0.031, 0.024, 0.019, 0.028, 0.035, 0.014, 0.022] },
    { id: 'ExtraTrees', foldIcs: [0.021, -0.012, 0.018, 0.009, -0.008, 0.015, 0.011] },
    { id: 'EmptyModel', foldIcs: [] },
  ])

  assert.equal(geom.series.length, 2)
  assert.equal(geom.maxFolds, 7)
  assert.equal(geom.xTicks.length, 7)
  assert.equal(geom.xTicks[0].label, '折 1')
  assert.equal(geom.xTicks[6].label, '折 7')

  const [lgbm, et] = geom.series
  assert.equal(lgbm.positiveCount, 7)
  assert.equal(et.positiveCount, 5)
  assert.ok(lgbm.points[0].y < geom.zeroY, 'positive fold sits above zero line')
  assert.ok(et.points[1].y > geom.zeroY, 'negative fold sits below zero line')

  const empty = buildCpcvComparisonGeometry([{ id: 'None', foldIcs: [] }])
  assert.equal(empty.series.length, 0)
  assert.equal(empty.maxFolds, 0)
})

test('withRefreshTimeout resolves fast promises and rejects hung promises cleanly', async () => {
  const ok = await withRefreshTimeout(Promise.resolve('fresh'), 500)
  assert.equal(ok, 'fresh')

  await assert.rejects(
    withRefreshTimeout(new Promise(() => undefined), 20),
    /模型池快照刷新逾時/,
  )
})
