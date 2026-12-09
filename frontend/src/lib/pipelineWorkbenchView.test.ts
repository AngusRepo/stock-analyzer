import assert from 'node:assert/strict'
import { test } from 'node:test'
import { abbreviateIdentifier } from './shortHash'
import { funnelBarWidthPct } from './pipelineConvergence'
import { evCalibrationAxis, type EvCalibrationGroup } from './evCalibrationView'
import { buildStrategyBubbleGeometry, computeEvSvgRowCoords } from './pipelineWorkbenchView'

test('abbreviateIdentifier shortens 64-char SHAs and 88-char cohort slugs while preserving short IDs', () => {
  const sha = '824cebe6a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b41707'
  assert.equal(abbreviateIdentifier(sha), '824cebe6…41707')
  const cohort = 'r33-exo131-core4-20261124-walkforward-calibrated-active8-cohort-prod-serving-v5-alpha9999'
  assert.equal(abbreviateIdentifier(cohort, { head: 16, tail: 6 }), 'r33-exo131-core4…ha9999')
  assert.equal(abbreviateIdentifier('short-id'), 'short-id')
  assert.equal(abbreviateIdentifier(''), '—')
  assert.equal(abbreviateIdentifier(null), '—')
})

test('funnelBarWidthPct applies square-root scaling so small tail counts stay clearly visible', () => {
  assert.equal(funnelBarWidthPct(1963, 1963), 100)
  const tail = funnelBarWidthPct(5, 1963)
  assert.ok(tail > 5 && tail < 6, `expected sqrt(5/1963)*100 ≈ 5.05%, got ${tail}`)
  assert.ok(funnelBarWidthPct(0, 1963) >= 0.6)
})

test('buildStrategyBubbleGeometry normalizes hit-rate, alpha, sample radii and active/candidate colors', () => {
  const geom = buildStrategyBubbleGeometry([
    {
      key: 's1:v1',
      id: 's1',
      name: '正式策略一',
      lane: 'active',
      hitRate: 0.58,
      alpha: 0.015,
      samples: 400,
      weight: 0.25,
      unit: 'return_fraction',
    },
    {
      key: 's2:v1',
      id: 's2',
      name: '候選策略二',
      lane: 'candidate',
      hitRate: 0.44,
      alpha: -0.008,
      samples: 100,
      weight: 0,
      unit: 'return_fraction',
    },
    {
      key: 's3:v1',
      id: 's3',
      name: '未成熟策略',
      lane: 'candidate',
      hitRate: null,
      alpha: null,
      samples: 0,
      weight: null,
      unit: 'return_fraction',
    },
  ])

  assert.equal(geom.points.length, 2)
  assert.equal(geom.skippedCount, 1)
  const [p1, p2] = geom.points
  assert.equal(p1.color, 'var(--ok)')
  assert.equal(p2.color, 'var(--primary)')
  assert.ok(p1.r > p2.r, 'larger sample count produces larger bubble radius')
  assert.ok(p1.x > p2.x, 'higher hit rate sits further right')
  assert.ok(p1.y < geom.zeroY && p2.y > geom.zeroY, 'positive alpha sits above zero line; negative sits below')
  assert.ok(geom.xTicks.length >= 2 && geom.yTicks.length >= 2)
})

test('computeEvSvgRowCoords maps predicted, actual, 90% CI bounds, and zero inside padded SVG range', () => {
  const groups: EvCalibrationGroup[] = [
    { group: 1, n: 100, days: 4, predicted_mean: -0.01, predicted_min: -0.02, predicted_max: 0, actual_mean: -0.03, actual_ci90: [-0.05, -0.01] },
    { group: 5, n: 100, days: 4, predicted_mean: 0.01, predicted_min: 0, predicted_max: 0.02, actual_mean: 0.04, actual_ci90: [0.02, 0.06] },
  ]
  const axis = evCalibrationAxis(groups)
  const coords = computeEvSvgRowCoords(groups[1], axis, 360, 8)
  assert.ok(coords.zeroX >= 8 && coords.zeroX <= 352)
  assert.ok(coords.ciStartX != null && coords.ciEndX != null && coords.ciStartX < coords.actualX && coords.actualX < coords.ciEndX)
  assert.ok(coords.predictedX > coords.zeroX && coords.actualX > coords.predictedX)

  const noCi = computeEvSvgRowCoords({ ...groups[0], actual_ci90: null }, axis, 360, 8)
  assert.equal(noCi.ciStartX, null)
  assert.equal(noCi.ciEndX, null)
})
