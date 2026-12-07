import assert from 'node:assert/strict'
import test from 'node:test'
import * as fs from 'node:fs'
import { evAxisPct, evExcludedText, evCalibrationAxis, evGroupLabel, evSignedPct, evTickText, evVerdictTone, type EvCalibrationGroup } from './evCalibrationView'

// 12/03 prod 唯讀算出的五組（11/20–11/25 四個決策日）。
const prodGroups: EvCalibrationGroup[] = [
  { group: 1, n: 478, days: 4, predicted_mean: -0.00177, predicted_min: -0.0124, predicted_max: -0.00065, actual_mean: -0.02778, actual_ci90: [-0.05148, -0.00408] },
  { group: 2, n: 477, days: 4, predicted_mean: -0.00114, predicted_min: -0.00114, predicted_max: -0.00113, actual_mean: -0.023, actual_ci90: [-0.04151, -0.00449] },
  { group: 3, n: 477, days: 4, predicted_mean: -0.00114, predicted_min: -0.00114, predicted_max: -0.00113, actual_mean: -0.01263, actual_ci90: [-0.01906, -0.0062] },
  { group: 4, n: 477, days: 4, predicted_mean: -0.0011, predicted_min: -0.00114, predicted_max: 0.0013, actual_mean: 0.01184, actual_ci90: [0.00209, 0.02158] },
  { group: 5, n: 477, days: 4, predicted_mean: 0.00322, predicted_min: 0.0013, predicted_max: 0.0165, actual_mean: 0.05163, actual_ci90: [0.02353, 0.07972] },
]

test('axis covers zero, every mean and every interval end with at most 7 even cells', () => {
  const axis = evCalibrationAxis(prodGroups)
  assert.ok(axis.min <= -0.05148 && axis.max >= 0.07972)
  assert.ok(axis.ticks.includes(0))
  assert.ok(axis.ticks.length >= 3 && axis.ticks.length <= 8, String(axis.ticks))
  for (const g of prodGroups) for (const v of [g.predicted_mean, g.actual_mean, ...(g.actual_ci90 ?? [])]) {
    const pct = evAxisPct(v, axis)
    assert.ok(pct >= 0 && pct <= 100)
  }
  assert.deepEqual(axis.ticks.map(evTickText), ['−6%', '−4%', '−2%', '0', '+2%', '+4%', '+6%', '+8%'])
  // 只有 0 附近的小值也要有寬度，不能除以 0。
  const flat = evCalibrationAxis([{ ...prodGroups[0], predicted_mean: 0, actual_mean: 0, actual_ci90: null }])
  assert.ok(flat.max > flat.min)
  assert.equal(evAxisPct(0, flat), 50)
})

test('labels, signed percents and verdict tones', () => {
  assert.equal(evGroupLabel(5), 'Ê 最高 20%')
  assert.equal(evGroupLabel(1), 'Ê 最低 20%')
  assert.equal(evGroupLabel(3), 'Ê 第 40–60%')
  assert.equal(evSignedPct(0.05163), '+5.16%')
  assert.equal(evSignedPct(-0.02778), '−2.78%')
  assert.equal(evSignedPct(0.00001), '0.00%')
  assert.equal(evSignedPct(null), '—')
  assert.equal(evTickText(0.03), '+3%')
  assert.equal(evTickText(-0.025), '−2.5%')
  assert.equal(evVerdictTone('effective'), 'ok')
  assert.equal(evVerdictTone('ineffective'), 'fail')
  assert.equal(evVerdictTone('insufficient'), 'na')
  assert.equal(evVerdictTone('inconclusive'), 'na')
  assert.equal(evVerdictTone('preliminary_aligned'), 'na')
  assert.equal(evVerdictTone('preliminary_misaligned'), 'na')
  assert.equal(evExcludedText({ reason: 'unscored_in_pool', missing: 2 }), '2 檔未評分')
  assert.equal(evExcludedText({ reason: 'labels_incomplete', missing: 3 }), '3 檔結果未出')
})

test('PipelinePage keeps its section order and adds the calibration panel only in ② (under 明日要買 on wide screens, after 點列明細 when stacked)', () => {
  const page = fs.readFileSync('src/pages/PipelinePage.tsx', 'utf8')
  const order = ['n="①"', 'n="②"', 'title="明日要買"', 'title="點列明細"', 'title="五日 EV 準不準"', 'n="③"']
  let last = -1
  for (const needle of order) {
    const at = page.indexOf(needle)
    assert.ok(at > last, `${needle} out of order`)
    last = at
  }
  assert.equal(page.match(/<EvCalibrationDotPlot /g)?.length, 1)
  // 寬螢幕：校準放左欄第二列（明日要買正下方），點列明細跨兩列維持 sticky。
  assert.ok(page.includes('xl:col-start-1') && page.includes('xl:sticky xl:top-3 xl:row-span-2'))
  assert.ok(page.includes("dashboardV4Api.pipelineEvCalibration("))
  const plot = fs.readFileSync('src/components/pipeline/EvCalibrationDotPlot.tsx', 'utf8')
  // rem 字級：元件內不寫 px 尺寸；沒有只在 tooltip 才看得到的數字（不用 title=）。
  assert.ok(!/\d+px/.test(plot.replace(/size=\{\d+\}/g, '')), 'no px sizes in the dot plot')
  assert.ok(!/\btitle=/.test(plot), 'no tooltip-only information')
  assert.ok(!/truncate|text-ellipsis|line-clamp/.test(plot), 'no truncation')
})
