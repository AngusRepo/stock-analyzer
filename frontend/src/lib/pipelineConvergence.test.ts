import assert from 'node:assert/strict'
import test from 'node:test'
import { buildConvergenceSegments, downstreamSteps, dropReasonLabel, funnelSteps, l4AllocationBreakdown, funnelBarWidthPct, funnelKeepText } from './pipelineConvergence'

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
  // 舊交易訊號（daily_recommendations）L4 不使用，不在主線。
  assert.deepEqual(segments.map((s) => s.names.join('・')), ['L0 母體', 'L0 通過', 'L1 入選 ML・L2 入列・L3 評估・L3 合格'])
  assert.deepEqual(segments.map((s) => s.count), [1958, 845, 594])
  assert.deepEqual(segments.map((s) => s.drop), [null, 1113, 251])
})

test('the legacy trading signal is a side note, never a step between L3 and L4', () => {
  const { steps, signal } = funnelSteps(layers1127())
  assert(!steps.some((s) => s.key === 'signal'))
  assert.deepEqual(signal, { buy: 4, population: 594 })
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
  const { steps, skipped, signal } = funnelSteps(layers)
  assert.deepEqual(skipped, ['L3 正式 ML 證據', '交易訊號'])
  assert.equal(signal, null)
  assert(!steps.some((s) => s.count === 0))
})

// 2026-11-30 prod：L3 合格 606＝final_selection＝L4 evaluated_candidate_count 606，配置 1 檔（既有持股）。
const plan1130 = () => {
  const targets: Record<string, { weight: number; current_weight: number }> = {}
  const forbidden: string[] = []
  targets['9925'] = { weight: 0.2, current_weight: 0.2 }; forbidden.push('9925')
  targets['2072'] = { weight: 0, current_weight: 0.1 }; forbidden.push('2072')
  for (let i = 0; i < 441; i += 1) { targets[`F${i}`] = { weight: 0, current_weight: 0 }; forbidden.push(`F${i}`) }
  for (let i = 0; i < 163; i += 1) targets[`N${i}`] = { weight: 0, current_weight: 0 }
  return { targets, forbidden_buys: forbidden }
}

test('L4 follows L3 qualified directly and explains the unallocated names from the plan', () => {
  const layers = layers1127()
  Object.assign(layers[1], { passed: 606, reason_counts: { no_strategy_hit: 239 } })
  Object.assign(layers[2], { input_count: 606, passed: 606 })
  Object.assign(layers[3], { input_count: 606, evaluated: 606, passed: 606 })
  Object.assign(layers[4], { input_count: 606, passed: 1, reason_counts: { HOLD: 605 } })
  const plan = plan1130()
  const breakdown = l4AllocationBreakdown(plan)
  assert.deepEqual(breakdown, { reasonCounts: { l4_held_not_kept: 1, l4_forbidden_buy: 441, l4_not_allocated: 163 }, kept: 1, added: 0 })
  const steps = [
    ...funnelSteps(layers).steps,
    ...downstreamSteps({ l4Pool: 606, l4Selected: 1, l4ReasonCounts: breakdown.reasonCounts, batchCount: 0, batchReasonCounts: { already_held: 1, not_in_pending_batch: 0 } }),
  ]
  const { segments } = buildConvergenceSegments(steps)
  const l4 = segments.find((s) => s.key === 'l4')!
  assert.equal(l4.gap, false, 'L4 input is L3 qualified: continuous, not a population switch')
  assert.equal(l4.drop, 605)
  assert.deepEqual(l4.reasons?.map((r) => [r.label, r.count]), [['禁買清單', 441], ['未禁買，最佳化未配置', 163], ['既有持股，L4 未續配', 1]])
  const pending = segments.find((s) => s.key === 'pending')!
  assert.equal(pending.gap, false)
  assert.deepEqual(pending.reasons?.map((r) => r.label), ['已持有，不需新買'])
})

test('a plan without forbidden_buys leaves the L4 reasons unknown instead of guessing', () => {
  const { forbidden_buys: _drop, ...plan } = plan1130()
  assert.equal(l4AllocationBreakdown(plan).reasonCounts, null)
})

test('an L4 pool that differs from L3 qualified is still flagged as a population switch', () => {
  const { segments } = buildConvergenceSegments([
    ...funnelSteps(layers1127()).steps,
    ...downstreamSteps({ l4Pool: 596, l4Selected: 6, batchCount: null, batchReasonCounts: null }),
  ])
  const l4 = segments.find((s) => s.key === 'l4')!
  assert.equal(l4.gap, true)
  assert.equal(l4.drop, 590)
  assert.match(l4.gapNote ?? '', /596 檔/)
})

test('reason codes are shown in Chinese, unknown codes stay visible', () => {
  assert.equal(dropReasonLabel('HOLD'), '觀望（HOLD）')
  assert.equal(dropReasonLabel('disposition_precursor_block'), '處置前兆（連續注意）')
  assert.equal(dropReasonLabel('new_code'), '其他：new_code')
})

test('square-root heights keep thousands and single digits in one frame', () => {
  assert.equal(funnelBarWidthPct(1958, 1958), 100)
  assert.equal(funnelBarWidthPct(0, 1958), 0.6)
  assert(funnelBarWidthPct(4, 1958) >= 0.6)
  assert(funnelBarWidthPct(594, 1958) > funnelBarWidthPct(4, 1958))
  assert.equal(Math.round(funnelBarWidthPct(489, 1956)), 50, 'square-root scale: a quarter of the count is half the bar')
})

// 12/01 審查 #2：母體未知的換母體段不能拿上一段當分母算留 %。
test('keep % is blank when a switched population has no known size', () => {
  const { segments } = buildConvergenceSegments([
    { key: 'l3-pass', name: 'L3 合格', count: 30, input: 594 },
    { key: 'pending', name: '明日待買', count: 8, input: null },
  ] as any)
  const pending = segments.find((s) => s.key === 'pending')!
  assert.equal(pending.gap, true)
  assert.equal(pending.drop, null)
  assert.equal(funnelKeepText(pending, segments[0]), '—')
})

// 12/01 審查 #3：待買批次含 L4 以外的股票（或訊號日不同）時，母體是批次自己：不得出現負減少或 >100%。
test('a pending batch with stocks outside L4 is its own population, never a negative drop', () => {
  for (const batchCount of [12, 10]) {
    const { segments } = buildConvergenceSegments([
      ...funnelSteps(layers1127()).steps,
      ...downstreamSteps({ l4Pool: 251, l4Selected: 10, batchCount, batchReasonCounts: null, batchPopulation: '待買批次（含 L4 以外的股票）', batchOwnPopulation: true }),
    ])
    const pending = segments.find((s) => s.key === 'pending')!
    assert.equal(pending.gap, true, `batch ${batchCount} must be flagged as its own population`)
    assert.equal(pending.drop, 0)
    assert.match(pending.gapNote ?? '', /含 L4 以外的股票/)
    const prev = segments[segments.indexOf(pending) - 1]
    assert.equal(funnelKeepText(pending, prev), '100%')
  }
})

test('a pending batch inside L4 keeps the continuous keep %', () => {
  const { segments } = buildConvergenceSegments([
    ...funnelSteps(layers1127()).steps,
    ...downstreamSteps({ l4Pool: 251, l4Selected: 6, batchCount: 4, batchReasonCounts: { already_held: 1, not_in_pending_batch: 1 } }),
  ])
  const pending = segments.find((s) => s.key === 'pending')!
  assert.equal(pending.gap, false)
  assert.equal(pending.drop, 2)
  assert.equal(funnelKeepText(pending, segments[segments.indexOf(pending) - 1]), '67%')
})

test('Card #231: L4 breakdown splits forbidden buys by reason and non-forbidden by plan decision cost rate (12/21 replay)', () => {
  // 12/21 shape: 638 candidates, buy_cost=0.001425, sell_cost=0.004425 (sum = 0.00585)
  // 339 forbidden: 316 liquidity (307 + 9 overlap), 17 extreme_volatility, 1 risk_history_insufficient, 5 held_no_add (4 kept, 1 unkept)
  // 299 non-forbidden: 3 allocated (added), 36 above cost but unallocated (39 non-forbidden pass cost - 3 added), 260 at or below cost
  const targets: Record<string, { weight: number; current_weight: number; expected_return_gross: number | null }> = {}
  const forbidden: string[] = []
  const reasons: Record<string, string> = {}

  // 4 kept holdings + 1 unkept holding (all 5 in forbidden_buys as held_no_add)
  for (let i = 0; i < 4; i += 1) {
    const s = `H_KEEP_${i}`
    targets[s] = { weight: 0.1, current_weight: 0.1, expected_return_gross: 0.02 }
    forbidden.push(s); reasons[s] = 'held_no_add'
  }
  targets['H_DROP'] = { weight: 0, current_weight: 0.08, expected_return_gross: -0.01 }
  forbidden.push('H_DROP'); reasons['H_DROP'] = 'held_no_add'

  // 316 liquidity (47 of forbidden pass cost, still classified under forbidden reason)
  for (let i = 0; i < 316; i += 1) {
    const s = `LIQ_${i}`
    targets[s] = { weight: 0, current_weight: 0, expected_return_gross: i < 47 ? 0.015 : 0.002 }
    forbidden.push(s); reasons[s] = 'liquidity'
  }
  // 17 extreme_volatility
  for (let i = 0; i < 17; i += 1) {
    const s = `EV_${i}`
    targets[s] = { weight: 0, current_weight: 0, expected_return_gross: 0.003 }
    forbidden.push(s); reasons[s] = 'extreme_volatility'
  }
  // 1 risk_history_insufficient (3718)
  targets['3718'] = { weight: 0, current_weight: 0, expected_return_gross: 0.001 }
  forbidden.push('3718'); reasons['3718'] = 'risk_history_insufficient'

  // 3 newly allocated
  for (let i = 0; i < 3; i += 1) {
    targets[`ADD_${i}`] = { weight: 0.15, current_weight: 0, expected_return_gross: 0.03 }
  }
  // 36 non-forbidden passing cost (> 0.00585) but unallocated
  for (let i = 0; i < 36; i += 1) {
    targets[`ABOVE_${i}`] = { weight: 0, current_weight: 0, expected_return_gross: 0.00586 + i * 0.0001 }
  }
  // 260 non-forbidden <= cost (including exact equality boundary 0.00585)
  for (let i = 0; i < 260; i += 1) {
    targets[`BELOW_${i}`] = { weight: 0, current_weight: 0, expected_return_gross: i === 0 ? 0.00585 : 0.00584 - i * 0.0001 }
  }

  const plan = {
    targets,
    forbidden_buys: forbidden,
    forbidden_buy_reasons: reasons,
    opb: { effective_constraints: { buy_cost: 0.001425, sell_cost: 0.004425 } },
  }
  const breakdown = l4AllocationBreakdown(plan)
  assert.equal(breakdown.kept, 4)
  assert.equal(breakdown.added, 3)
  assert.deepEqual(breakdown.reasonCounts, {
    l4_held_not_kept: 1,
    l4_forbidden_liquidity: 316,
    l4_forbidden_extreme_volatility: 17,
    l4_forbidden_risk_history_insufficient: 1,
    l4_above_cost_unallocated: 36,
    l4_below_cost: 260,
  })
  const totalDrop = Object.values(breakdown.reasonCounts!).reduce((a, b) => a + b, 0)
  assert.equal(totalDrop, 638 - 7)

  const { segments } = buildConvergenceSegments([
    ...funnelSteps(layers1127()).steps,
    ...downstreamSteps({ l4Pool: 638, l4Selected: 7, l4ReasonCounts: breakdown.reasonCounts, batchCount: null, batchReasonCounts: null }),
  ])
  const l4 = segments.find((s) => s.key === 'l4')!
  assert.equal(l4.drop, 631)
  assert.deepEqual(l4.reasons?.map((r) => [r.label, r.count]), [
    ['禁買：流動性不足', 316],
    ['Ê 不足成本', 260],
    ['過成本但未配置', 36],
    ['禁買：極端波動', 17],
    ['禁買：風險歷史不足', 1],
    ['既有持股，L4 未續配', 1],
  ])
})

test('Card #231: custom outbox veto reasons, disposition_precursor, unfillable, cooldown labels and legacy fallbacks', () => {
  const plan = {
    targets: {
      A: { weight: 0, current_weight: 0, expected_return_gross: 0.01 },
      B: { weight: 0, current_weight: 0, expected_return_gross: 0.01 },
      C: { weight: 0, current_weight: 0, expected_return_gross: 0.01 },
      D: { weight: 0, current_weight: 0, expected_return_gross: 0.01 },
      E: { weight: 0, current_weight: 0, expected_return_gross: null },
      F: { weight: 0, current_weight: 0, expected_return_gross: 0.01 },
    },
    forbidden_buys: ['A', 'B', 'C', 'D'],
    forbidden_buy_reasons: {
      A: 'execution_hard_risk_veto',
      B: 'disposition_precursor',
      C: 'post_exit_cooldown',
      D: 'unfillable',
    },
    opb: { effective_constraints: { buy_cost: 0.002, sell_cost: 0.005 } },
  }
  const breakdown = l4AllocationBreakdown(plan)
  assert.deepEqual(breakdown.reasonCounts, {
    l4_forbidden_execution_hard_risk_veto: 1,
    l4_forbidden_disposition_precursor: 1,
    l4_forbidden_post_exit_cooldown: 1,
    l4_forbidden_unfillable: 1,
    l4_not_allocated: 1,            // E has null expected_return_gross
    l4_above_cost_unallocated: 1,   // F: 0.01 > 0.007
  })
  assert.equal(dropReasonLabel('l4_forbidden_execution_hard_risk_veto'), '禁買：execution_hard_risk_veto')
  assert.equal(dropReasonLabel('l4_forbidden_disposition_precursor'), '禁買：處置前兆')
  assert.equal(dropReasonLabel('l4_forbidden_post_exit_cooldown'), '禁買：出場冷卻期')
  assert.equal(dropReasonLabel('l4_forbidden_unfillable'), '禁買：連續買不到')
  assert.equal(dropReasonLabel('l4_below_cost'), 'Ê 不足成本')
  assert.equal(dropReasonLabel('l4_above_cost_unallocated'), '過成本但未配置')

  // Partial/malformed forbidden_buy_reasons falls back to l4_forbidden_buy instead of mixing
  const partialPlan = {
    ...plan,
    forbidden_buy_reasons: { A: 'execution_hard_risk_veto' },
    opb: undefined,
  }
  assert.deepEqual(l4AllocationBreakdown(partialPlan).reasonCounts, {
    l4_forbidden_buy: 4,
    l4_not_allocated: 2,
  })
})

test('Card #231 CR r1 F1: beta_reference_halt, beta_unavailable, halted_holding, and unknown_source render Chinese labels (not veto)', () => {
  assert.equal(dropReasonLabel('l4_forbidden_beta_reference_halt'), '禁買：Beta 參考資料不可用')
  assert.equal(dropReasonLabel('l4_forbidden_halted_holding'), '禁買：停牌持股')
  assert.equal(dropReasonLabel('l4_forbidden_beta_unavailable'), '禁買：個股無法計算 Beta')
  assert.equal(dropReasonLabel('l4_forbidden_unknown_source'), '禁買：來源未標')

  const plan = {
    targets: {
      A: { weight: 0, current_weight: 0, expected_return_gross: 0.02 },
      B: { weight: 0, current_weight: 0, expected_return_gross: 0.02 },
      C: { weight: 0, current_weight: 0, expected_return_gross: 0.02 },
      D: { weight: 0, current_weight: 0, expected_return_gross: 0.02 },
    },
    forbidden_buys: ['A', 'B', 'C', 'D'],
    forbidden_buy_reasons: {
      A: 'beta_reference_halt',
      B: 'beta_unavailable',
      C: 'halted_holding',
      D: 'unknown_source',
    },
    opb: { effective_constraints: { buy_cost: 0.001425, sell_cost: 0.004425 } },
  }
  const breakdown = l4AllocationBreakdown(plan)
  assert.deepEqual(breakdown.reasonCounts, {
    l4_forbidden_beta_reference_halt: 1,
    l4_forbidden_beta_unavailable: 1,
    l4_forbidden_halted_holding: 1,
    l4_forbidden_unknown_source: 1,
  })
  const { segments } = buildConvergenceSegments([
    ...funnelSteps(layers1127()).steps,
    ...downstreamSteps({ l4Pool: 4, l4Selected: 0, l4ReasonCounts: breakdown.reasonCounts, batchCount: null, batchReasonCounts: null }),
  ])
  const l4 = segments.find((s) => s.key === 'l4')!
  assert.deepEqual(l4.reasons?.map((r) => [r.code, r.label, r.count]), [
    ['l4_forbidden_beta_reference_halt', '禁買：Beta 參考資料不可用', 1],
    ['l4_forbidden_beta_unavailable', '禁買：個股無法計算 Beta', 1],
    ['l4_forbidden_halted_holding', '禁買：停牌持股', 1],
    ['l4_forbidden_unknown_source', '禁買：來源未標', 1],
  ])
  assert.equal(l4.reasons?.some((r) => r.label === '禁買：風控否決'), false)
})

test('Card #973 + #231: trading_restriction renders Chinese label 禁買：處置／停牌 in L4 breakdown and convergence segments', () => {
  assert.equal(dropReasonLabel('l4_forbidden_trading_restriction'), '禁買：處置／停牌')

  const plan = {
    targets: {
      A: { weight: 0, current_weight: 0, expected_return_gross: 0.02 },
      B: { weight: 0, current_weight: 0, expected_return_gross: 0.02 },
    },
    forbidden_buys: ['A', 'B'],
    forbidden_buy_reasons: {
      A: 'trading_restriction',
      B: 'held_no_add',
    },
    opb: { effective_constraints: { buy_cost: 0.001425, sell_cost: 0.004425 } },
  }
  const breakdown = l4AllocationBreakdown(plan)
  assert.deepEqual(breakdown.reasonCounts, {
    l4_forbidden_trading_restriction: 1,
    l4_forbidden_held_no_add: 1,
  })
  const { segments } = buildConvergenceSegments([
    ...funnelSteps(layers1127()).steps,
    ...downstreamSteps({ l4Pool: 2, l4Selected: 0, l4ReasonCounts: breakdown.reasonCounts, batchCount: null, batchReasonCounts: null }),
  ])
  const l4 = segments.find((s) => s.key === 'l4')!
  assert.deepEqual(l4.reasons?.map((r) => [r.code, r.label, r.count]), [
    ['l4_forbidden_held_no_add', '禁買：既有持股不加碼', 1],
    ['l4_forbidden_trading_restriction', '禁買：處置／停牌', 1],
  ])
})

test('Card #231: pipelineConvergence.ts never hardcodes fee thresholds', async () => {
  const fs = await import('node:fs')
  const path = await import('node:path')
  const src = fs.readFileSync(path.join(process.cwd(), 'src', 'lib', 'pipelineConvergence.ts'), 'utf8')
  for (const literal of ['0.001425', '0.004425', '0.00585']) {
    assert.equal(src.includes(literal), false, `pipelineConvergence.ts must read cost from plan, not hardcode ${literal}`)
  }
})
