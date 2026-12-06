import assert from 'node:assert/strict'
import test from 'node:test'
import { readFileSync } from 'node:fs'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import {
  EV_CALIBRATION_LABELS_SQL,
  EV_CALIBRATION_MATURITY_SQL,
  EV_CALIBRATION_PLANS_SQL,
  EV_CALIBRATION_R33_PLANS_SQL,
  EV_CALIBRATION_SEMANTIC,
  EV_CALIBRATION_STOCK_IDS_SQL,
  EV_CALIBRATION_TARGETS_SQL,
  buildEvCalibration,
  evaluateCalibrationDay,
  readPipelineEvCalibration,
  t95,
  type EvCalibrationDayInput,
} from './pipelineEvCalibration'

// 兩個真實決策日（11/20、11/25）的固定子集：prod 唯讀讀出的 R33 Ê／score 與 5 日 gross。
const real = JSON.parse(readFileSync(new URL('../../test-fixtures/pipeline-ev-calibration-real-sample.json', import.meta.url), 'utf8')) as { days: EvCalibrationDayInput[] }

const close = (actual: number, expected: number, label: string) => assert.ok(Math.abs(actual - expected) < 1e-12, `${label}: ${actual} vs ${expected}`)

test('real sample: per-day quintiles, pool-relative actuals and day-clustered 90% interval match an independent computation', () => {
  const packet = buildEvCalibration({ asOf: '2026-12-03', days: real.days })
  assert.equal(packet.window.days, 2)
  assert.equal(packet.total_n, 72)
  assert.deepEqual(packet.groups.map((g) => g.n), [16, 14, 14, 14, 14])
  // Python 獨立算出的值（同一份 fixture）。
  const expected = [
    [-0.0032535220016287644, -0.06289333026965345, -0.17383806799102527, 0.048051407451718375],
    [-0.0011362046907095094, -0.04113370291651897, -0.09884191034419695, 0.016574504511159],
    [-0.0011362046907095094, -0.021504845857032624, -0.12740974789491785, 0.0844000561808526],
    [0.003283638923651842, 0.06931537183776289, 0.05088275508161179, 0.08774798859391399],
    [0.011278232984678173, 0.06520126867253558, -0.031828639440690795, 0.16223117678576193],
  ]
  packet.groups.forEach((g, i) => {
    close(g.predicted_mean, expected[i][0], `g${g.group} predicted`)
    close(g.actual_mean, expected[i][1], `g${g.group} actual`)
    close(g.actual_ci90![0], expected[i][2], `g${g.group} lo`)
    close(g.actual_ci90![1], expected[i][3], `g${g.group} hi`)
    assert.equal(g.days, 2)
  })
  // 每天的 pool-relative 超額加總為 0（池平均的定義）。
  for (const day of real.days) {
    const evaluated = evaluateCalibrationDay(day)
    assert.equal(evaluated.status, 'complete')
    if (evaluated.status === 'complete') close(evaluated.members.reduce((s, m) => s + m.actual_excess, 0), 0, day.signal_date)
  }
  // 總 n 72 < 100：照畫，但不下結論。
  assert.equal(packet.sufficient, false)
  assert.equal(packet.verdict, 'insufficient')
  assert.match(packet.conclusion, /樣本不足，不下結論（只有 2 個決策日，滿 20 天才下結論）/)
  // 幅度與同值說明都由資料算出。
  assert.equal(packet.window.ehat_ties.length, 2)
  assert.match(packet.tie_note, /^11\/20 36 檔共 \d+ 種 Ê 值/)
  assert.ok(packet.insufficient_reasons.some((r) => r.includes('總樣本 72')))
})

function day(signal: string, rows: Array<[string, number | null, number | null, number | null]>, semantic = EV_CALIBRATION_SEMANTIC): EvCalibrationDayInput {
  return { signal_date: signal, plan_id: signal, entry_date: null, exit_date: null,
    rows: rows.map(([symbol, ehat, score, gross]) => ({ symbol, ehat, score, semantic: ehat == null ? null : semantic, gross_return: gross })) }
}

test('tied E-hat is ordered by the R33 score it is a monotone function of, never by symbol first', () => {
  const evaluated = evaluateCalibrationDay(day('2026-11-20', [
    ['1101', -0.001, 0.9, 0.01], ['1102', -0.001, 0.1, 0.02], ['1103', -0.001, 0.5, 0.03], ['1104', -0.001, 0.3, 0.04], ['1105', 0.01, 2, 0.05],
  ]))
  assert.equal(evaluated.status, 'complete')
  if (evaluated.status !== 'complete') return
  assert.deepEqual(evaluated.members.map((m) => [m.symbol, m.group]), [['1102', 1], ['1104', 2], ['1103', 3], ['1101', 4], ['1105', 5]])
})

test('a day with an unscored pool name, any pool name missing its label, a non-pool-relative E-hat, or fewer than 5 names is excluded', () => {
  const rows: Array<[string, number | null, number | null, number | null]> = [['A', 0.01, 1, 0.1], ['B', 0, 0.5, 0.05], ['C', -0.01, 0.2, 0], ['D', 0.02, 2, 0.2], ['E', 0.03, 3, 0.3]]
  assert.deepEqual(evaluateCalibrationDay(day('d', [...rows.slice(0, 4), ['E', 0.03, 3, null]])), { status: 'excluded', signal_date: 'd', plan_id: 'd', reason: 'labels_incomplete', missing: 1 })
  assert.equal((evaluateCalibrationDay(day('d', rows, 'five_session_gross_decimal')) as any).reason, 'semantic_mismatch')
  assert.equal((evaluateCalibrationDay(day('d', rows.slice(0, 4))) as any).reason, 'pool_too_small')
  // 與 controller 一致：池內有未評分（Ê null）＝coverage_blocker，整天不給 label，即使它有 5 日結果。
  assert.deepEqual(evaluateCalibrationDay(day('d', [...rows, ['X', null, null, 0.1], ['Y', null, null, null]])),
    { status: 'excluded', signal_date: 'd', plan_id: 'd', reason: 'unscored_in_pool', missing: 2 })
})

test('window keeps the newest 20 complete days and reports excluded days inside the window', () => {
  const days: EvCalibrationDayInput[] = []
  for (let i = 1; i <= 23; i++) {
    const date = `2026-10-${String(i).padStart(2, '0')}`
    const rows: Array<[string, number | null, number | null, number | null]> = Array.from({ length: 10 }, (_, k) => [`S${k}`, k / 1000, k, k / 100])
    if (i === 22) rows[3][3] = null
    days.push(day(date, rows))
  }
  const packet = buildEvCalibration({ asOf: '2026-11-30', days, pendingSignalDates: ['2026-10-24'] })
  assert.equal(packet.window.days, 20)
  assert.equal(packet.window.last_signal_date, '2026-10-23')
  assert.equal(packet.window.first_signal_date, '2026-10-03')
  assert.deepEqual(packet.window.excluded, [{ signal_date: '2026-10-22', reason: 'labels_incomplete', missing: 1 }])
  assert.deepEqual(packet.groups.map((g) => g.n), [40, 40, 40, 40, 40])
  assert.equal(packet.sufficient, true)
  assert.equal(packet.verdict, 'effective')
  assert.doesNotMatch(packet.conclusion, /個決策日/)
})

// 每天的 gross＝slope_d × k／1000（k＝Ê 名次）；slope 逐日不同＝同一天整組一起偏。
const mk = (slopes: number[]) => slopes.map((slope, d) => day(`2026-10-${String(d + 1).padStart(2, '0')}`,
  Array.from({ length: 50 }, (_, k) => [`S${k}`, k / 1000, k, slope * k / 1000] as [string, number, number, number])))
const repeat = (pattern: number[], n = 20) => Array.from({ length: n }, (_, i) => pattern[i % pattern.length])

test('verdict with 20 decision days: reversed order is ineffective, overlapping intervals are inconclusive, no days is insufficient', () => {
  assert.equal(buildEvCalibration({ asOf: '2026-12-01', days: mk(repeat([-1])) }).verdict, 'ineffective')
  const effective = buildEvCalibration({ asOf: '2026-12-01', days: mk(repeat([1, 0.8, 1.2])) })
  assert.equal(effective.verdict, 'effective')
  assert.equal(effective.conclusion, '排序有效；幅度相近。')
  // 實際差距＝預測差距（slope≈1）：幅度相近。
  assert.match(effective.conclusion, /幅度相近/)
  // 平均方向對（slope 平均 +0.1），但有很多天整個反過來：區間重疊。
  const mixed = buildEvCalibration({ asOf: '2026-12-01', days: mk(repeat([1, -0.8, 0.1])) })
  assert.ok(mixed.groups[4].actual_mean > mixed.groups[0].actual_mean)
  assert.equal(mixed.verdict, 'inconclusive')
  assert.match(mixed.conclusion, /區間重疊/)
  const empty = buildEvCalibration({ asOf: '2026-12-01', days: [] })
  assert.equal(empty.verdict, 'insufficient')
  assert.deepEqual(empty.groups, [])
  assert.equal(t95(3), 2.353)
  assert.equal(t95(40), 1.645)
})

test('fewer than 20 decision days: only a preliminary direction, never effective, even with ample n', () => {
  const aligned = buildEvCalibration({ asOf: '2026-12-01', days: mk([10, 8, 12, 9]) })
  assert.equal(aligned.sufficient, true)
  assert.equal(aligned.verdict, 'preliminary_aligned')
  assert.match(aligned.conclusion, /^初步：方向一致（只有 4 個決策日，滿 20 天才下結論）；預測幅度約只有實際的 1\/10。$/)
  // slope≈10：實際差距約是預測差距的 10 倍。
  assert.match(aligned.conclusion, /預測幅度約只有實際的 1\/10/)
  const misaligned = buildEvCalibration({ asOf: '2026-12-01', days: mk([-1, -2]) })
  assert.equal(misaligned.verdict, 'preliminary_misaligned')
  assert.match(misaligned.conclusion, /初步：方向不一致/)
  assert.doesNotMatch(misaligned.conclusion, /幅度/)
  // 邊界：19 天仍是初步，同一組資料滿 20 天才判有效。
  const nineteen = buildEvCalibration({ asOf: '2026-12-01', days: mk(repeat([1, 0.8, 1.2], 19)) })
  assert.equal(nineteen.verdict, 'preliminary_aligned')
  assert.match(nineteen.conclusion, /只有 19 個決策日/)
  assert.equal(buildEvCalibration({ asOf: '2026-12-01', days: mk(repeat([1, 0.8, 1.2], 20)) }).verdict, 'effective')
})

// ─── D1：讀取路徑與 EXPLAIN（node:sqlite 與 D1 同一個查詢規劃器） ──────────────────────────

function seed() {
  const f = l4NativeFixture()
  const symbols = ['1101', '1102', '1103', '1104', '1105', '2330']
  symbols.forEach((symbol, i) => f.sqls.core.prepare('INSERT INTO stocks(id,symbol,name) VALUES(?,?,?)').run(100 + i, symbol, `S${symbol}`))
  // 2330 只在 unscored 的那天進池（Ê null，模擬 r33_unscored）。
  const plan = (id: string, date: string, mode: string, ehatSemantic: string, gross: boolean, unscored = false) => {
    const targets: Record<string, unknown> = {}
    symbols.forEach((symbol, i) => {
      if (symbol === '2330' && !unscored) return
      const ehat = symbol === '2330' ? null : (i - 2) / 1000
      targets[symbol] = { weight: 0, current_weight: 0, locked: false, expected_return_gross: ehat,
        distribution: ehat == null ? null : { expected_return_gross: ehat, expected_return_semantic: ehatSemantic },
        ...(mode.startsWith('r33_') ? { r33: { role: 'pool', score: i, expected_excess: ehat } } : {}) }
    })
    f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json,created_at) VALUES(?,1,?,?,1,?,?,?)')
      .run(id, date, 'p', 's', JSON.stringify({ strategy_mode: mode, targets }), `${date} 23:30:00`)
    if (gross) symbols.forEach((_, i) => f.sqls.learning.prepare(`INSERT INTO price_horizon_labels_v1(stock_id,price_date,entry_date,entry_raw_open,entry_adjustment_factor,exit_date,exit_raw_close,exit_adjustment_factor,outcome_known_date,source,projection_version)
      VALUES(?,?,?,?,1,?,?,1,?,'t','v')`).run(100 + i, date, `${date}x`, 100, `${date}y`, 100 + i, `${date}y`))
  }
  plan('old', '2026-11-18', 'single_b_tabpack_core16_median_v1', 'five_session_gross_decimal', true)
  plan('r1', '2026-11-20', 'r33_roster_isotonic_v1', EV_CALIBRATION_SEMANTIC, true)
  plan('r0', '2026-11-23', 'r33_roster_isotonic_v1', EV_CALIBRATION_SEMANTIC, true, true)
  plan('r2', '2026-11-26', 'r33_roster_isotonic_v1', EV_CALIBRATION_SEMANTIC, false)
  // 同一天被 replan：只取最後建立、已啟用的那份。
  f.sqls.paper.prepare("INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json,created_at) VALUES('r1-early',1,'2026-11-20','p',1,'s','{\"strategy_mode\":\"r33_roster_isotonic_v1\",\"targets\":{}}','2026-11-20 20:00:00')").run()
  for (const [d, e, x] of [['2026-11-18', '2026-11-19', '2026-11-25'], ['2026-11-20', '2026-11-23', '2026-11-27'], ['2026-11-23', '2026-11-24', '2026-11-30']]) {
    f.sqls.ops.prepare("INSERT INTO price_horizon_projection_status(signal_date,entry_date,exit_date,candidate_count,materialized_count,rejected_count,status,source,projection_version) VALUES(?,?,?,6,6,0,'success','t','v')").run(d, e, x)
  }
  return f
}

test('reader: R33 plans only, latest plan per day, unscored-pool day excluded, pending R33 days listed, gross from adjusted prices', async () => {
  const f = seed()
  try {
    const packet = await readPipelineEvCalibration(f.env, '2026-12-03')
    assert.equal(packet.window.days, 1)
    assert.equal(packet.window.last_signal_date, '2026-11-20')
    assert.deepEqual(packet.window.pending_signal_dates, ['2026-11-26'])
    assert.deepEqual(packet.window.excluded, [{ signal_date: '2026-11-23', reason: 'unscored_in_pool', missing: 1 }])
    assert.equal(packet.total_n, 5)
    // gross_i = i/100；池平均 0.02；Ê 與 score 同序 → 第 k 組的實際＝(k−1)/100 − 0.02。
    packet.groups.forEach((g, k) => { close(g.actual_mean, k / 100 - 0.02, `g${g.group}`); close(g.predicted_mean, (k - 2) / 1000, `p${g.group}`); assert.equal(g.actual_ci90, null) })
    assert.equal(packet.verdict, 'insufficient')
  } finally { f.close() }
})

test('every calibration query is an index search on prod-shaped tables (no table SCAN)', () => {
  const f = seed()
  try {
    const plans: Array<[keyof typeof f.sqls, string, unknown[]]> = [
      ['paper', EV_CALIBRATION_PLANS_SQL, ['2026-09-19', '2026-12-03']],
      ['ops', EV_CALIBRATION_MATURITY_SQL, ['["2026-11-20"]']],
      ['paper', EV_CALIBRATION_R33_PLANS_SQL, ['["r2"]', 'r33_']],
      ['paper', EV_CALIBRATION_TARGETS_SQL, ['["r1"]', 'r33_']],
      ['core', EV_CALIBRATION_STOCK_IDS_SQL, ['["1101"]']],
      ['learning', EV_CALIBRATION_LABELS_SQL, ['2026-11-20', '[100,101]']],
    ]
    for (const [domain, sql, args] of plans) {
      const detail = (f.sqls[domain].prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...(args as any[])) as Array<{ detail: string }>).map((r) => r.detail)
      assert.ok(detail.some((d) => /^SEARCH /.test(d)), `${domain}: ${detail.join(' | ')}`)
      assert.ok(detail.every((d) => !/^SCAN /.test(d) || /VIRTUAL TABLE/.test(d)), `${domain}: ${detail.join(' | ')}`)
    }
  } finally { f.close() }
})
