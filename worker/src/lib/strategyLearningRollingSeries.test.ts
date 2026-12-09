import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { buildStrategyRollingDailySeries, maxDrawdownFromDateReturns } from './strategyLearning'

const source = readFileSync(new URL('./strategyLearning.ts', import.meta.url), 'utf8')

test('rolling daily series keeps only mature reward dates, sorted, rounded', () => {
  const series = buildStrategyRollingDailySeries([
    { date: '2026-11-03', date_return: 0.0123456789, samples: 4, hits: 3 },
    { date: '2026-11-02', date_return: '-0.004', samples: '2', hits: '1' },
    { date: '2026-11-04', date_return: null, samples: 3, hits: 1 },
    { date: '2026-11-05', date_return: 0.01, samples: 0, hits: 0 },
    { date: 'bad', date_return: 0.01, samples: 1, hits: 1 },
  ])
  assert.deepEqual(series, [
    { date: '2026-11-02', date_return: -0.004, samples: 2, hits: 1 },
    { date: '2026-11-03', date_return: 0.012346, samples: 4, hits: 3 },
  ])
})

test('H-tranche compounding the series reproduces the rolling MDD formula across horizons', () => {
  const series = buildStrategyRollingDailySeries([
    { date: '2026-11-02', date_return: 0.02, samples: 1, hits: 1 },
    { date: '2026-11-03', date_return: -0.05, samples: 1, hits: 0 },
    { date: '2026-11-04', date_return: 0.01, samples: 1, hits: 1 },
    { date: '2026-11-05', date_return: -0.04, samples: 1, hits: 0 },
    { date: '2026-11-06', date_return: -0.02, samples: 1, hits: 0 },
    { date: '2026-11-09', date_return: -0.03, samples: 1, hits: 0 },
  ])
  for (const horizonDays of [1, 3, 5, 10]) {
    const tranches = new Array<number>(horizonDays).fill(1)
    let peak = 1
    let mdd = 0
    for (let index = 0; index < series.length; index += 1) {
      tranches[index % horizonDays] *= Math.max(0, 1 + series[index].date_return)
      const nav = tranches.reduce((sum, value) => sum + value, 0) / horizonDays
      peak = Math.max(peak, nav)
      mdd = Math.min(mdd, nav / peak - 1)
    }
    assert.equal(
      Math.round(mdd * 1e6) / 1e6,
      maxDrawdownFromDateReturns(series.map((point) => point.date_return), horizonDays),
      `horizonDays=${horizonDays} series H-tranche curve must match backend MDD`,
    )
  }
})

test('learning summary wires the series, horizon_days, H-tranche MDD, and HAC90 from the same rows', () => {
  assert.match(source, /rolling_daily_series: buildStrategyRollingDailySeries\(rewardRows\.map/)
  assert.match(source, /horizon_days: horizonDays,/)
  assert.match(source, /summarizeDateClusteredReturns\(selectionDateReturns, horizonDays\)/)
  assert.match(source, /rolling_max_drawdown_pct: maxDrawdownFromDateReturns\(selectionDateReturns, horizonDays\)/)
  assert.doesNotMatch(source, /s12ExecutionMetrics|usesS12ExecutionReward/, 'the retired S12 execution reward no longer feeds the series')
  assert.match(source, /rolling_window: \{ sessions: STRATEGY_LEARNING_ROLLING_SESSIONS, start_date: windowStart, end_date: date \}/)
  // The persisted policy hash must not depend on the display series.
  const persist = source.slice(source.indexOf('export async function persistStrategyPolicyState'), source.indexOf('const currentStatement', source.indexOf('export async function persistStrategyPolicyState')))
  assert.doesNotMatch(persist, /rolling_daily_series|learning/)
})
