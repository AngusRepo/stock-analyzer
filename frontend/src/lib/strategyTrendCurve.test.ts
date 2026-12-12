import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import test from 'node:test'
import { buildStrategyTrendGeometry, buildStrategyTrendPoints, formatStrategyRewardMetric, formatStrategyTrendTooltip } from './strategyTrendCurve'

function makeSeries(returns: number[]) {
  return returns.map((date_return, index) => ({
    date: `2026-11-${String(index + 1).padStart(2, '0')}`,
    date_return,
  }))
}

function handHTrancheNavs(returns: number[], horizonDays: number): number[] {
  const H = Math.max(1, Math.round(horizonDays))
  const tranches = new Array<number>(H).fill(1)
  return returns.map((r, i) => {
    tranches[i % H] *= Math.max(0, 1 + r)
    return tranches.reduce((sum, v) => sum + v, 0) / H
  })
}

for (const horizonDays of [1, 3, 5, 10]) {
  test(`buildStrategyTrendPoints computes exact H-tranche overlapping equity curve for H=${horizonDays}`, () => {
    const returns = [0.05, -0.02, 0.04, -0.03, 0.06, -0.01, 0.02, -0.04, 0.03, 0.01, -0.05, 0.02]
    const series = makeSeries(returns)
    const { origin, points, trancheCount } = buildStrategyTrendPoints(series, 'return_fraction', horizonDays)
    const expected = handHTrancheNavs(returns, horizonDays)

    assert.equal(origin, 1)
    assert.equal(trancheCount, horizonDays)
    assert.equal(points.length, returns.length)
    for (let i = 0; i < expected.length; i += 1) {
      assert.ok(
        Math.abs(points[i].equity - expected[i]) < 1e-12,
        `H=${horizonDays} day ${i}: expected ${expected[i]}, got ${points[i].equity}`,
      )
    }

    if (horizonDays === 1) {
      let simple = 1
      for (let i = 0; i < returns.length; i += 1) {
        simple *= 1 + returns[i]
        assert.ok(Math.abs(points[i].equity - simple) < 1e-12, 'H=1 matches standard daily compounding')
      }
    }
  })
}

test('buildStrategyTrendPoints matches H=5 overlapping tranche drawdown and terminal return', () => {
  const returns = [0.05, 0.05, 0.05, 0.05, 0.05, -0.10, -0.10]
  const { origin, points, trancheCount } = buildStrategyTrendPoints(makeSeries(returns), 'return_fraction', 5)
  assert.equal(trancheCount, 5)
  // Day 1: 1 of 5 tranches up +5% -> equity 1.01 (+1.00%); Day 5: all 5 tranches 1.05 -> equity 1.05 (+5.00%).
  assert.ok(Math.abs(points[0].equity - 1.01) < 1e-12)
  assert.ok(Math.abs(points[4].equity - 1.05) < 1e-12)
  // Day 6: tranche 0 goes 1.05 * 0.90 = 0.945 -> mean([0.945, 1.05, 1.05, 1.05, 1.05]) = 1.029
  assert.ok(Math.abs(points[5].equity - 1.029) < 1e-12)
  // Day 7: tranche 1 goes 1.05 * 0.90 = 0.945 -> mean([0.945, 0.945, 1.05, 1.05, 1.05]) = 1.008
  assert.ok(Math.abs(points[6].equity - 1.008) < 1e-12)
  assert.equal(formatStrategyTrendTooltip(points[0].date, points[0].equity, origin, 'return_fraction'), '2026-11-01 累積 +1.00%')
  assert.equal(formatStrategyTrendTooltip(points[4].date, points[4].equity, origin, 'return_fraction'), '2026-11-05 累積 +5.00%')
})

test('buildStrategyTrendPoints falls back to H=5 (matching Worker CANONICAL_SELECTION_HORIZON_DAYS) when horizonDays is missing or non-positive', () => {
  const series = makeSeries([0.1, -0.1])
  const expected = handHTrancheNavs([0.1, -0.1], 5)
  for (const invalid of [undefined, null, Number.NaN, Number.POSITIVE_INFINITY, 0, -5]) {
    const { trancheCount, points } = buildStrategyTrendPoints(series, 'return_fraction', invalid)
    assert.equal(trancheCount, 5)
    assert.equal(points.length, 2)
    assert.ok(Math.abs(points[0].equity - expected[0]) < 1e-12)
    assert.ok(Math.abs(points[1].equity - expected[1]) < 1e-12)
  }
})

test('buildStrategyTrendPoints skips non-finite date_return entries without corrupting equity or advancing tranche slot', () => {
  const mixed = [
    { date: '2026-11-01', date_return: 0.05 },
    { date: '2026-11-02', date_return: Number.NaN },
    { date: '2026-11-03', date_return: Number.POSITIVE_INFINITY },
    { date: '2026-11-04', date_return: -0.02 },
    { date: '2026-11-05', date_return: Number.NEGATIVE_INFINITY },
    { date: '2026-11-06', date_return: 0.04 },
  ]
  const clean = buildStrategyTrendPoints(
    [
      { date: '2026-11-01', date_return: 0.05 },
      { date: '2026-11-04', date_return: -0.02 },
      { date: '2026-11-06', date_return: 0.04 },
    ],
    'return_fraction',
    2,
  )
  const res = buildStrategyTrendPoints(mixed, 'return_fraction', 2)
  assert.deepEqual(res.points, clean.points)
  assert.equal(res.trancheCount, 2)

  const rMult = buildStrategyTrendPoints(mixed, 'r_multiple', 5)
  assert.deepEqual(
    rMult.points.map((p) => p.date),
    ['2026-11-01', '2026-11-04', '2026-11-06'],
  )
  assert.ok(rMult.points.every((p) => Number.isFinite(p.equity)))
})

test('buildStrategyTrendPoints clamps extreme negative return at 0 per tranche', () => {
  const series = makeSeries([-1.5, 0.2])
  const { points } = buildStrategyTrendPoints(series, 'return_fraction', 2)
  assert.ok(Math.abs(points[0].equity - 0.5) < 1e-12)
  assert.ok(Math.abs(points[1].equity - 0.6) < 1e-12)
})

test('r_multiple accumulates additively from origin 0 and formats tooltip in R units', () => {
  const series = makeSeries([1.25, -0.5, 0.75])
  const { origin, points, trancheCount } = buildStrategyTrendPoints(series, 'r_multiple', 5)
  assert.equal(origin, 0)
  assert.equal(trancheCount, 1)
  assert.deepEqual(points.map((p) => p.equity), [1.25, 0.75, 1.5])
  assert.equal(formatStrategyTrendTooltip(points[0].date, points[0].equity, origin, 'r_multiple'), '2026-11-01 累積 +1.250R')
  assert.equal(formatStrategyTrendTooltip(points[1].date, points[1].equity, origin, 'r_multiple'), '2026-11-02 累積 +0.750R')
  assert.equal(formatStrategyTrendTooltip(points[2].date, points[2].equity, origin, 'r_multiple'), '2026-11-03 累積 +1.500R')
  assert.equal(formatStrategyRewardMetric(null, 'r_multiple'), '—')
})

test('StrategyLab wires horizon_days, tooltip formatting, and accurate residual-return footer without deletions', () => {
  const labPath = path.resolve(process.cwd(), 'src/components/strategy/StrategyLab.tsx')
  const apiPath = path.resolve(process.cwd(), 'src/lib/api.ts')
  const source = fs.readFileSync(labPath, 'utf8')
  const apiSource = fs.readFileSync(apiPath, 'utf8')

  assert.ok(apiSource.includes('horizon_days?: number'), 'StrategyLearningResponse types learning.horizon_days')
  assert.ok(source.includes('horizonDays={learning.horizon_days}'), 'StrategyTrendChart reads learning.horizon_days')
  assert.ok(!source.includes('horizonDays={profile?.primary_horizon_days}'), 'must not substitute profile.primary_horizon_days')
  assert.ok(source.includes('buildStrategyTrendPoints(series, unit, horizonDays)'), 'StrategyTrendChart delegates to H-tranche builder')
  assert.ok(
    source.includes('formatStrategyTrendTooltip(point.date, point.equity, origin, unit)'),
    'circle tooltip uses origin and unit rather than hardcoded return_fraction / - 1',
  )
  assert.ok(!source.includes("rewardMetric(point.equity - 1, 'return_fraction')"), 'legacy hardcoded tooltip bug must stay removed')

  const footer = source.slice(source.indexOf('<footer'), source.indexOf('</footer>'))
  assert.ok(footer.includes('產業中性超額報酬 / residual return'), 'footer clarifies residual return')
  assert.ok(footer.includes('雙邊交易成本對消'), 'footer clarifies cost cancellation')
  assert.ok(!footer.includes('扣成本、相對基準'), 'footer must not claim net-of-cost return')
  assert.ok(!footer.includes('已扣除交易成本'), 'footer must not claim 已扣除交易成本')
  for (const existing of [
    '正式・全額',
    '正式・降溫／權重 0',
    '候選／累積中',
    '需修復',
    '關卡（決策／樣本／成熟）',
    '勝率／Alpha／MDD 一律用同一個滾動視窗',
  ]) {
    assert.ok(footer.includes(existing), `footer must retain existing legend: ${existing}`)
  }
})

test('buildStrategyTrendGeometry keeps all dots and origin within [padX, width-padX] x [padY, height-padY]', () => {
  const { origin, points } = buildStrategyTrendPoints(makeSeries([0.02, -0.05, 0.03, 0.04, -0.01]), 'return_fraction', 5)
  const g = buildStrategyTrendGeometry(points, origin)

  assert.equal(g.width, 360)
  assert.equal(g.height, 108)
  assert.equal(g.padX, 6)
  assert.equal(g.padY, 10)
  assert.equal(g.dots.length, points.length)
  assert.ok(g.originY >= g.padY - 1e-9 && g.originY <= g.height - g.padY + 1e-9)
  assert.ok(Math.abs(g.dots[0].x - g.padX) < 1e-9)
  assert.ok(Math.abs(g.dots[g.dots.length - 1].x - (g.width - g.padX)) < 1e-9)
  for (const dot of g.dots) {
    assert.ok(dot.x >= g.padX - 1e-9 && dot.x <= g.width - g.padX + 1e-9, `x=${dot.x} out of padding bounds`)
    assert.ok(dot.y >= g.padY - 1e-9 && dot.y <= g.height - g.padY + 1e-9, `y=${dot.y} out of padding bounds`)
  }
})

test('buildStrategyTrendGeometry closes areaPath to originY with Z when points.length > 1', () => {
  const { origin, points } = buildStrategyTrendPoints(makeSeries([0.03, -0.02, 0.05]), 'return_fraction', 5)
  const g = buildStrategyTrendGeometry(points, origin)
  const lastX = g.dots[g.dots.length - 1].x.toFixed(1)
  const firstX = g.dots[0].x.toFixed(1)
  const originY = g.originY.toFixed(1)

  assert.ok(g.areaPath.endsWith('Z'), `areaPath must close with Z: ${g.areaPath}`)
  assert.ok(
    g.areaPath.endsWith(`L${lastX},${originY} L${firstX},${originY} Z`),
    `areaPath last two segments must land on originY (${originY}): ${g.areaPath}`,
  )
})

test('buildStrategyTrendGeometry omits areaPath and centers single dot horizontally', () => {
  const { origin, points } = buildStrategyTrendPoints(makeSeries([0.02]), 'return_fraction', 5)
  const g = buildStrategyTrendGeometry(points, origin)

  assert.equal(g.areaPath, '')
  assert.equal(g.dots.length, 1)
  assert.equal(g.dots[0].x, g.width / 2)
  assert.equal(g.dots[0].r, 3)
})

test('buildStrategyTrendGeometry emphasizes only the final dot with r=3 and earlier dots with r=1.6', () => {
  const { origin, points } = buildStrategyTrendPoints(makeSeries([0.01, 0.02, -0.01, 0.03]), 'return_fraction', 5)
  const g = buildStrategyTrendGeometry(points, origin)

  for (let i = 0; i < g.dots.length - 1; i += 1) {
    assert.equal(g.dots[i].r, 1.6, `dot ${i} must have r=1.6`)
  }
  assert.equal(g.dots[g.dots.length - 1].r, 3, 'final dot must have r=3')
})

test('buildStrategyTrendGeometry handles flat all-equal values without NaN', () => {
  const points = [
    { date: '2026-11-01', equity: 1 },
    { date: '2026-11-02', equity: 1 },
    { date: '2026-11-03', equity: 1 },
  ]
  const g = buildStrategyTrendGeometry(points, 1)

  assert.ok(Number.isFinite(g.originY))
  assert.ok(!g.path.includes('NaN'), `path must not contain NaN: ${g.path}`)
  assert.ok(!g.areaPath.includes('NaN'), `areaPath must not contain NaN: ${g.areaPath}`)
  for (const dot of g.dots) {
    assert.ok(Number.isFinite(dot.x) && Number.isFinite(dot.y))
    assert.equal(dot.y, g.originY, 'flat curve must lie on horizontal originY line')
  }
})

test('StrategyTrendChart source contract locks buildStrategyTrendGeometry, translucent area, and prototype stroke', () => {
  const labPath = path.resolve(process.cwd(), 'src/components/strategy/StrategyLab.tsx')
  const source = fs.readFileSync(labPath, 'utf8')
  const start = source.indexOf('function StrategyTrendChart(')
  const end = source.indexOf('function registryLearningRow(')
  assert.ok(start >= 0 && end > start, 'StrategyTrendChart block must exist')
  const chartBlock = source.slice(start, end)

  assert.ok(chartBlock.includes('buildStrategyTrendGeometry(points, origin)'), 'StrategyTrendChart must delegate geometry to buildStrategyTrendGeometry(points, origin)')
  assert.ok(chartBlock.includes('g.areaPath'), 'StrategyTrendChart must render g.areaPath')
  assert.ok(chartBlock.includes('<path d={g.areaPath}'), 'StrategyTrendChart must include area <path>')
  assert.ok(chartBlock.includes('fillOpacity={0.14}'), 'StrategyTrendChart area must use fillOpacity={0.14}')
  assert.ok(chartBlock.includes('h-[6.75rem]'), 'StrategyTrendChart must use h-[6.75rem] height')
  assert.ok(chartBlock.includes('strokeWidth={1.8}') && chartBlock.includes('strokeLinejoin="round"'), 'StrategyTrendChart must use 1.8 round stroke')
})
