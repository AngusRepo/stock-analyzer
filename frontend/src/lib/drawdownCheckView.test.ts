import assert from 'node:assert/strict'
import { test } from 'node:test'
import type { DrawdownCheckResponse, OwnTradeRow } from './api'
import { ddText, drawdownGeometry, drawdownVerdict, ownTradeHeadline, ownTradeView, peakNote, reasonText, referenceLines } from './drawdownCheckView'

// 12/03 prod 唯讀：backtest_results id 43、monte_carlo_results id 70、paper_daily_snapshots 最新 12/02。
const refs: DrawdownCheckResponse['references'] = {
  backtest_mdd: { status: 'ok', key: 'backtest_mdd', value: -0.01912398798155117, run_date: '2026-11-29', sample: 6, sample_unit: 'trades',
    detail: { id: 43, strategy: 'replay_mode_b', timerange: '2024-12-31~2026-11-20' } },
  mc_p95: { status: 'ok', key: 'mc_p95', value: -0.24226716925393452, run_date: '2026-11-29', sample: 170, sample_unit: 'nav_sessions',
    detail: { id: 70, source: 'paper', simulations: 1000, method: 'block_bootstrap' } },
}
const drawdown: DrawdownCheckResponse['drawdown'] = {
  as_of: '2026-12-02', current: -0.083773, current_nav: 945032.83, peak_nav: 1031439.73, peak_date: '2026-06-05', sessions_since_peak: 121,
  max_drawdown: -0.083773, max_drawdown_date: '2026-12-02', at_max: true,
  series: [
    { date: '2026-06-05', nav: 1031439.73, peak: 1031439.73, drawdown: 0 },
    { date: '2026-09-01', nav: 990000, peak: 1031439.73, drawdown: -0.0402 },
    { date: '2026-12-02', nav: 945032.83, peak: 1031439.73, drawdown: -0.083773 },
  ],
}

test('verdict sentence: beyond backtest MDD but inside the MC 95% scenario', () => {
  assert.deepEqual(drawdownVerdict(drawdown.current, refs), {
    text: '超過回測最大 −1.9%，但在模擬 95% −24.2% 內', tone: 'warn',
  })
  assert.equal(drawdownVerdict(-0.01, refs).tone, 'ok')
  assert.equal(drawdownVerdict(-0.3, refs).text, '超過回測最大 −1.9%，也超過模擬 95% −24.2%')
  assert.equal(drawdownVerdict(-0.3, refs).tone, 'fail')
  assert.equal(drawdownVerdict(0, refs).text, '在 NAV 新高')
  assert.equal(drawdownVerdict(null, refs).tone, 'na')
})

test('reference lines carry their sample size; a missing one is listed, not drawn', () => {
  const { lines, missing } = referenceLines(refs)
  assert.deepEqual(lines.map((l) => [l.label, l.sample]), [
    ['回測最大 −1.9%', '6 筆交易'],
    ['模擬 95% −24.2%', '170 日 NAV'],
  ])
  assert.deepEqual(missing, [])
  const gone = referenceLines({ ...refs, mc_p95: { status: 'missing', key: 'mc_p95', reason: 'monte_carlo_results_empty' } })
  assert.equal(gone.lines.length, 1)
  assert.deepEqual(gone.missing, ['模擬 95%（還沒有模擬結果）'])
  assert.equal(reasonText('something_new'), '資料不足')
})

test('chart geometry spans the deepest of series and reference lines', () => {
  const { lines } = referenceLines(refs)
  const g = drawdownGeometry(drawdown.series, lines, 600, 200)
  assert.ok(Math.abs(g.yMin - -0.24226716925393452 * 1.1) < 1e-12)
  assert.equal(g.y(0), g.plot.top)
  assert.ok(g.refs[1].y > g.refs[0].y && g.refs[1].y < g.plot.bottom)
  assert.equal(g.last?.x, g.plot.right)
  assert.deepEqual(g.yTicks.map((t) => t.value), [0, -0.05, -0.1, -0.15, -0.2, -0.25])
  assert.equal(g.peak?.date, '2026-06-05')
  assert.equal(ddText(-0.25, 0), '−25%')
})

test('own trades: n < 20 says so and lists both numbers per pair', () => {
  const pending: OwnTradeRow = {
    symbol: '2072', plan_id: 'p1', signal_date: '2026-11-26', entry_date: '2026-11-27', shares: 486, avg_price: 75.4214, still_held: false,
    predicted: { status: 'ok', value: 0.007614907329907692, signal_date: '2026-11-26', plan_id: 'p1' },
    outcome: { status: 'pending', expected_exit_date: '2026-12-03' },
  }
  const matured: OwnTradeRow = { ...pending, outcome: { status: 'matured', actual: -0.0123, gross: 0.004, pool_mean: 0.0163, pool_n: 700, exit_date: '2026-12-03' } }
  const own = { min_sample: 20, matured: 1, total: 5, conclusive: false, rows: [pending, matured], label_semantic: 'five_session_pool_relative_excess' }
  assert.equal(ownTradeHeadline(own), '到期 1／5 筆，滿 20 筆才看')
  const p = ownTradeView(pending)
  assert.equal(p.predicted, '+0.76%')
  assert.deepEqual([p.excess, p.gross, p.note], ['—', '—', '12-03 收盤後'])
  const m = ownTradeView(matured)
  // 超額與個股五日報酬分兩欄；說明只寫池平均（12/6：「實際」被當成個股報酬）。
  assert.deepEqual([m.excess, m.excessValue, m.gross, m.grossValue], ['−1.23%', -0.0123, '+0.40%', 0.004])
  assert.equal(m.note, '池平均 +1.63%')
  const unscored = ownTradeView({ ...pending, outcome: { status: 'pool_unscored', exit_date: '2026-12-01', unscored: 2, pool: 702 } })
  assert.deepEqual([unscored.excess, unscored.gross, unscored.note], ['—', '—', '池有 2 檔未評分，整天不算'])
  assert.equal(ownTradeHeadline({ status: 'unavailable', reason: 'own_trade_calibration_query_failed' }), '自家交易讀取失敗')
  assert.equal(ownTradeView({ ...pending, predicted: { status: 'missing', reason: 'ehat_plan_not_r33', signal_date: null, plan_id: null } }).predicted, '—（進場計畫不是 R33）')
})

test('peak note names the peak and that today is the deepest', () => {
  assert.equal(peakNote(drawdown), '前高 06-05，121 個交易日未創新高；目前最深')
})
