import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { buildStrategyRollingDailySeries } from './strategyLearning'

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

test('compounding the series reproduces the rolling MDD formula', () => {
  const series = buildStrategyRollingDailySeries([
    { date: '2026-11-02', date_return: 0.02, samples: 1, hits: 1 },
    { date: '2026-11-03', date_return: -0.05, samples: 1, hits: 0 },
    { date: '2026-11-04', date_return: 0.01, samples: 1, hits: 1 },
  ])
  let equity = 1
  let peak = 1
  let mdd = 0
  for (const point of series) {
    equity *= Math.max(0, 1 + point.date_return)
    peak = Math.max(peak, equity)
    mdd = Math.min(mdd, equity / peak - 1)
  }
  assert.equal(Math.round(mdd * 1e6) / 1e6, -0.05)
})

test('learning summary wires the series from the same rows as rolling_* (no new SQL)', () => {
  assert.match(source, /rolling_daily_series: usesS12ExecutionReward\s*\? s12ExecutionMetrics\.rollingSeries\s*: buildStrategyRollingDailySeries\(rewardRows\.map/)
  assert.match(source, /rollingSeries: buildStrategyRollingDailySeries\(rolling\.map/)
  assert.match(source, /rolling_window: \{ sessions: STRATEGY_LEARNING_ROLLING_SESSIONS, start_date: windowStart, end_date: date \}/)
  // The persisted policy hash must not depend on the display series.
  const persist = source.slice(source.indexOf('export async function persistStrategyPolicyState'), source.indexOf('const currentStatement', source.indexOf('export async function persistStrategyPolicyState')))
  assert.doesNotMatch(persist, /rolling_daily_series|learning/)
})
