import assert from 'node:assert/strict'
import test from 'node:test'
import { buildConvergenceSegments, downstreamSteps, dropReasonLabel, funnelSteps, ribbonHeight } from './pipelineConvergence'

// 2026-11-27 prod run (screener-v2-1795822195-a0802d60) as served by view=pipeline after reason_counts.
const layers1127 = () => [
  { layer: 'L0', label: '股票母體與硬性篩選', availability: 'available', input_count: 1958, passed: 845,
    reason_counts: { hard_trading_restriction_block: 10, insufficient_price_history: 16, median_daily_traded_value_below_min: 749, price_out_of_range: 338 } },
  { layer: 'L1', label: '策略候選', availability: 'available', input_count: 845, passed: 594,
    reason_counts: { no_strategy_hit: 223, non_production_strategy_only: 28 } },
  { layer: 'L2', label: 'ML 評估佇列', availability: 'available', input_count: 594, passed: 594, reason_counts: {} },
  { layer: 'L3', label: '正式 ML 證據', availability: 'available', input_count: 594, evaluated: 594, passed: 594, reason_counts: {} },
  { layer: '交易訊號', label: '當日最新交易訊號', availability: 'available', input_count: 594, passed: 4, reason_counts: { HOLD: 590 } },
]

test('layers come from the API; equal adjacent layers merge into one segment', () => {
  const { steps, skipped } = funnelSteps(layers1127())
  const { segments } = buildConvergenceSegments(steps)
  assert.deepEqual(skipped, [])
  // L1 入選＝L2 入列＝L3 評估＝L3 合格（594）：沒刷掉的層併進 L1 那段，刷掉數仍是 L1 的 251。
  assert.deepEqual(segments.map((s) => s.names.join('・')), ['L0 母體', 'L0 通過', 'L1 入選 ML・L2 入列・L3 評估・L3 合格', '訊號 BUY'])
  assert.deepEqual(segments.map((s) => s.count), [1958, 845, 594, 4])
  assert.deepEqual(segments.map((s) => s.drop), [null, 1113, 251, 590])
})

test('every drop carries its reason split only when it adds up', () => {
  const { segments } = buildConvergenceSegments(funnelSteps(layers1127()).steps)
  const l0 = segments[1]
  assert.equal(l0.drop, 1113)
  assert.deepEqual(l0.reasons?.map((r) => [r.label, r.count]), [
    ['成交值不足', 749], ['股價不在範圍', 338], ['價格歷史不足', 16], ['交易限制（處置／全額交割）', 10]])
  const broken = layers1127(); broken[1].reason_counts = { no_strategy_hit: 200 } as any
  const l1 = buildConvergenceSegments(funnelSteps(broken).steps).segments[2]
  assert.equal(l1.drop, 251)
  assert.equal(l1.reasons, null, 'a partial split must read as unknown, not as the full reason list')
})

test('unavailable layers are skipped and listed, never drawn as zero', () => {
  const layers = layers1127()
  Object.assign(layers[3], { availability: 'unavailable', passed: null, evaluated: null })
  Object.assign(layers[4], { availability: 'unavailable', passed: null })
  const { steps, skipped } = funnelSteps(layers)
  assert.deepEqual(skipped, ['L3 正式 ML 證據', '交易訊號'])
  assert(!steps.some((s) => s.count === 0))
})

test('a layer whose population is not the previous segment is a dashed step with its own drop', () => {
  const steps = [
    ...funnelSteps(layers1127()).steps,
    ...downstreamSteps({ l4Pool: 594, l4Selected: 6, batchCount: 4, batchReasonCounts: { already_held: 2, not_in_pending_batch: 0 } }),
  ]
  const { segments } = buildConvergenceSegments(steps)
  const l4 = segments.find((s) => s.key === 'l4')!
  assert.equal(l4.gap, true)
  assert.equal(l4.drop, 588)
  assert.match(l4.gapNote ?? '', /L4 完整候選池（594 檔）/)
  const pending = segments.find((s) => s.key === 'pending')!
  assert.equal(pending.gap, false)
  assert.equal(pending.drop, 2)
  assert.deepEqual(pending.reasons?.map((r) => r.label), ['已持有，不需新買'])
  // L0 母體 → 訊號 BUY are continuous for this run (signal population = L1 seed = L3 evaluated).
  assert.equal(segments.find((s) => s.key === 'signal')!.gap, false)
})

test('signal population differing from L3 qualified is flagged as a population switch', () => {
  const layers = layers1127()
  Object.assign(layers[3], { passed: 251, reason_counts: { low: 343 } })
  const { segments } = buildConvergenceSegments(funnelSteps(layers).steps)
  const signal = segments.find((s) => s.key === 'signal')!
  assert.equal(signal.gap, true)
  assert.equal(signal.drop, 590)
  assert.match(signal.gapNote ?? '', /L1 seed/)
})

test('reason codes are shown in Chinese, unknown codes stay visible', () => {
  assert.equal(dropReasonLabel('HOLD'), '觀望（HOLD）')
  assert.equal(dropReasonLabel('new_code'), '其他：new_code')
})

test('square-root heights keep thousands and single digits in one frame', () => {
  assert.equal(ribbonHeight(1958, 1958, 210), 210)
  assert(ribbonHeight(4, 1958, 210) >= 12)
  assert(ribbonHeight(594, 1958, 210) > ribbonHeight(4, 1958, 210))
})
